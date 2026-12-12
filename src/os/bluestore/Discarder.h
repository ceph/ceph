// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <atomic>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "blk/BlockDevice.h"
#include "common/ceph_mutex.h"
#include "common/config_obs.h"
#include "common/perf_counters.h"
#include "common/Thread.h"
#include "include/interval_set.h"

/*
 * class Discarder
 *
 * Async discard queue for one BlockDevice. Released extents are queued,
 * discarded by a pool of threads, and then handed to the owner's "done"
 * callback, which returns them to the allocator.
 *
 * The thread count follows bdev_async_discard_threads,
 * bdev_async_discard and bdev_enable_discard, at runtime too.
 *
 * Ordering: the device must be open while the discarder runs.
 *   bdev->open()  -> start()
 *   stop()        -> bdev->close()
 */
class Discarder : public md_config_obs_t {
public:
  // cb(priv, interval_set<uint64_t>*) is called after a batch of extents
  // was discarded.
  Discarder(CephContext* cct, BlockDevice* bdev, const std::string& name,
            BlockDevice::aio_callback_t cb, void* priv);
  ~Discarder() override;

  void start();
  void stop();

  // Hand released extents to the discarder.
  // true:  queued; cb will be called for them, the caller must not release.
  // false: not queued; the caller releases them. If discard is enabled
  //        but no threads run, they were discarded synchronously first.
  bool queue(interval_set<uint64_t>& to_release);

  // Wait until the queue is empty and no batch is in flight.
  void drain();

  // Take the whole queue out, without discarding it.
  void take_queued(interval_set<uint64_t>& other);

  void collect_alerts(osd_alert_list_t& alerts, const std::string& device_name);

  // md_config_obs_t
  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;

private:
  enum {
    l_discarder_first = 1000,
    l_discarder_threads,
    l_discarder_last,
  };

  CephContext* cct;
  BlockDevice* bdev;
  std::string name;
  BlockDevice::aio_callback_t discard_callback;
  void* discard_callback_priv;
  std::unique_ptr<PerfCounters> logger;

  ceph::mutex discard_lock = ceph::make_mutex("Discarder::discard_lock");
  ceph::condition_variable discard_cond;
  bool need_notify = false;
  int discard_running = 0;
  interval_set<uint64_t> discard_queued;
  std::atomic<size_t> discard_queue_bytes = 0;
  std::atomic<uint64_t> discard_queue_length = 0;

  struct DiscardThread : public Thread {
    Discarder* discarder;
    bool stop = false;
    explicit DiscardThread(Discarder* d) : discarder(d) {}
    void* entry() override {
      discarder->_discard_thread(this);
      return nullptr;
    }
  };
  std::vector<DiscardThread*> discard_threads;

  void _discard_thread(DiscardThread* thr);
  bool _queue_discard(interval_set<uint64_t>& to_release);
  void _discard_update_threads(bool discard_stop = false);
  bool _discard_started();
};
