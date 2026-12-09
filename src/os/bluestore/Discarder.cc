// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Discarder.h"

#include <chrono>
#include <sstream>
#include <thread>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "include/ceph_assert.h"
#include "include/types.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "discarder(" << this << " " << name << ") "

using namespace std::literals;

Discarder::Discarder(CephContext* cct, BlockDevice* bdev,
                     const std::string& name,
                     BlockDevice::aio_callback_t cb, void* priv)
  : cct(cct),
    bdev(bdev),
    name(name),
    discard_callback(cb),
    discard_callback_priv(priv)
{
  PerfCountersBuilder b(cct, "discarder-" + name,
                        l_discarder_first, l_discarder_last);
  b.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_discarder_threads, "discard_threads",
                    "Number of discard threads running");
  logger.reset(b.create_perf_counters());
  cct->get_perfcounters_collection()->add(logger.get());

  cct->_conf.add_observer(this);
}

Discarder::~Discarder()
{
  cct->_conf.remove_observer(this);
  ceph_assert(discard_threads.empty());
  cct->get_perfcounters_collection()->remove(logger.get());
}

void Discarder::start()
{
  _discard_update_threads();
}

void Discarder::stop()
{
  if (_discard_started()) {
    dout(10) << __func__ << dendl;
    _discard_update_threads(true);
    dout(10) << __func__ << " stopped" << dendl;
  }
}

void Discarder::_discard_update_threads(bool discard_stop)
{
  std::unique_lock l(discard_lock);

  uint64_t oldcount = discard_threads.size();
  uint64_t newcount = cct->_conf.get_val<uint64_t>("bdev_async_discard_threads");
  if (newcount == 0) {
    //backward compatibility mode to make sure legacy "bdev_async_discard" is
    // taken into account if set.
    newcount = cct->_conf.get_val<bool>("bdev_async_discard") ? 1 : 0;
  }
  if (!cct->_conf.get_val<bool>("bdev_enable_discard") ||
      !bdev->is_discard_supported() || discard_stop) {
    newcount = 0;
  }

  // Increase? Spawn now, it's quick
  if (newcount > oldcount) {
    dout(10) << __func__ << " starting " << (newcount - oldcount) << " additional discard threads" << dendl;
    discard_threads.reserve(newcount);
    for(uint64_t i = oldcount; i < newcount; i++)
    {
      // All threads created with the same name
      discard_threads.emplace_back(new DiscardThread(this));
      discard_threads.back()->create("bstore_discard");
    }
  // Decrease? Signal threads after telling them to stop
  } else if (newcount < oldcount) {
    std::vector<DiscardThread*> discard_threads_to_stop;
    dout(10) << __func__ << " stopping " << (oldcount - newcount) << " existing discard threads" << dendl;

    // Signal the last threads to quit, and stop tracking them
    for(uint64_t i = oldcount; i > newcount; i--) {
      discard_threads[i-1]->stop = true;
      discard_threads_to_stop.push_back(discard_threads[i-1]);
    }
    discard_cond.notify_all();
    discard_threads.resize(newcount);
    l.unlock();
    for (auto t : discard_threads_to_stop) {
      t->join();
      delete t;
    }
  }
  logger->set(l_discarder_threads, discard_threads.size());
}

bool Discarder::_discard_started()
{
  std::unique_lock l(discard_lock);
  return !discard_threads.empty();
}

void Discarder::drain()
{
  dout(10) << __func__ << dendl;
  std::unique_lock l(discard_lock);
  while (!discard_queued.empty() || (discard_running > 0)) {
    need_notify = true;
    discard_cond.wait(l);
  }
}

void Discarder::take_queued(interval_set<uint64_t>& other)
{
  std::unique_lock l(discard_lock);
  discard_queued.swap(other);
}

void Discarder::_discard_thread(DiscardThread* thr)
{
  dout(10) << __func__ << " thread " << thr << " start" << dendl;

  // Thread-local list of processing discards
  interval_set<uint64_t> discard_processing;

  std::unique_lock l(discard_lock);
  discard_cond.notify_all();

  while (true) {
    ceph_assert(discard_processing.empty());
    if (discard_queued.empty()) {
      if (thr->stop)
        break;
      dout(20) << __func__ << " sleep" << dendl;
      if (need_notify) {
        discard_cond.notify_all(); // for the thread trying to drain...
        need_notify = false;
      }
      discard_cond.wait(l);
      dout(20) << __func__ << " wake" << dendl;
    } else {
      // If there are non-stopped discard threads and we have been requested
      // to stop, do so now. Otherwise, we need to proceed because
      // discard_queued is non-empty and at least one thread is needed to
      // drain it.
      if (thr->stop && !discard_threads.empty())
        break;

      if (cct->_conf->bdev_debug_discard_sleep > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(cct->_conf->bdev_debug_discard_sleep));

      // Limit local processing to MAX_LOCAL_DISCARD items.
      // This will allow threads to work in parallel
      //      instead of a single thread taking over the whole discard_queued.
      // It will also allow threads to finish in a timely manner.
      constexpr unsigned MAX_LOCAL_DISCARD = 32;
      unsigned count = 0;
      size_t bytes_discarded = 0;
      for (auto it = discard_queued.begin();
           it != discard_queued.end() && count < MAX_LOCAL_DISCARD;
           ++count) {
        discard_processing.insert(it.get_start(), it.get_len());
        bytes_discarded += it.get_len();
        it = discard_queued.erase(it);
      }
      discard_queue_bytes -= bytes_discarded;
      discard_queue_length = discard_queued.num_intervals();

      // there are multiple active threads -> must use a counter instead of a flag
      discard_running ++;
      l.unlock();
      dout(20) << __func__ << " finishing" << dendl;
      for (auto p = discard_processing.begin(); p != discard_processing.end(); ++p) {
        bdev->discard(p.get_start(), p.get_len());
      }

      discard_callback(discard_callback_priv, static_cast<void*>(&discard_processing));
      discard_processing.clear();
      l.lock();
      discard_running --;
      ceph_assert(discard_running >= 0);
    }
  }

  dout(10) << __func__ << " thread " << thr << " finish" << dendl;
}

// this is private and is expected that the caller checks that discard
// threads are running via _discard_started()
bool Discarder::_queue_discard(interval_set<uint64_t>& to_release)
{
  if (to_release.empty())
    return false;

  auto max_pending = cct->_conf->bdev_async_discard_max_pending;

  std::lock_guard l(discard_lock);

  if (max_pending > 0 && discard_queued.num_intervals() >= max_pending) {
    discard_cond.notify_one();
    return false;
  }

  if(discard_queue_bytes >= cct->_conf->bdev_discard_max_bytes) {
    discard_cond.notify_one();
    return false;
  }

  discard_queued.insert(to_release);

  size_t discarded_bytes = 0;
  for(auto p = to_release.begin(); p != to_release.end(); ++p){
    discarded_bytes += p.get_len();
  }
  discard_queue_bytes += discarded_bytes;

  discard_queue_length = discard_queued.num_intervals();

  discard_cond.notify_one();
  return true;
}

bool Discarder::queue(interval_set<uint64_t>& to_release)
{
  if (!bdev->is_discard_supported() || !cct->_conf->bdev_enable_discard)
    return false;

  if (_discard_started()) {
    return _queue_discard(to_release);
  }
  for (auto p = to_release.begin(); p != to_release.end(); ++p) {
    bdev->discard(p.get_start(), p.get_len());
  }
  return false;
}

void Discarder::collect_alerts(osd_alert_list_t& alerts,
                               const std::string& device_name)
{
  if (bdev->is_discard_supported() && cct->_conf->bdev_enable_discard) {
    size_t current_discarded_bytes = discard_queue_bytes.load();
    uint64_t current_discard_queue_items = discard_queue_length.load();

    size_t discard_bytes_warn_threshold = static_cast<size_t>(0.8 * cct->_conf->bdev_discard_max_bytes);
    uint64_t discard_items_warn_threshold =
      static_cast<uint64_t>(0.8 * cct->_conf->bdev_async_discard_max_pending);

    bool discard_queue_overload =
      (current_discarded_bytes >= discard_bytes_warn_threshold) ||
      (cct->_conf->bdev_async_discard_max_pending > 0 &&
       current_discard_queue_items >= discard_items_warn_threshold);

    if (discard_queue_overload) {
      std::ostringstream ss;
      ss << "Slow discard on " << device_name
         << ", queue: " << current_discard_queue_items
         << " items " << byte_u_t(current_discarded_bytes);
      alerts.emplace(device_name + "_DEVICE_DISCARD_QUEUE", ss.str());
    }
  }
}

std::vector<std::string> Discarder::get_tracked_keys() const noexcept
{
  return {
    "bdev_async_discard_threads"s,
    "bdev_async_discard"s,
    "bdev_enable_discard"s,
  };
}

void Discarder::handle_conf_change(const ConfigProxy& conf,
                                   const std::set<std::string>& changed)
{
  if (changed.count("bdev_async_discard_threads") ||
      changed.count("bdev_async_discard") ||
      changed.count("bdev_enable_discard")) {
    _discard_update_threads();
  }
}
