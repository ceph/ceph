// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/coroutine.hh>
#include <seastar/core/metrics.hh>

#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/discard_queue.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

namespace {

constexpr const char *ALERT_CLASS = "SEASTORE_DEVICE";

/// How long the backlog must stay over its bound before we tell the operator.
/// A write burst can legitimately outrun the drive for a few seconds.
constexpr auto BACKLOG_ALERT_DELAY = std::chrono::minutes(5);

uint64_t get_max_length()
{
  return crimson::common::local_conf().get_val<Option::size_t>(
    "seastore_discard_max_length").value;
}

uint64_t get_max_backlog()
{
  return crimson::common::local_conf().get_val<Option::size_t>(
    "seastore_discard_max_backlog_bytes").value;
}

bool discard_enabled()
{
  return crimson::common::local_conf().get_val<bool>("seastore_enable_discard");
}

} // anonymous namespace

DiscardQueue::DiscardQueue(device_id_t device_id,
                           BlockIODriver &driver,
                           release_fn_t release_fn)
  : device_id(device_id),
    driver(driver),
    release_fn(std::move(release_fn))
{
  register_metrics();
}

DiscardQueue::~DiscardQueue()
{
  ceph_assert(!running);
}

bool DiscardQueue::enqueue(uint64_t offset, uint64_t length, bool hold)
{
  LOG_PREFIX(DiscardQueue::enqueue);
  if (length == 0) {
    return false;
  }
  if (stopping || !discard_enabled() || !driver.is_discard_supported()) {
    return false;
  }

  const uint64_t max_backlog = get_max_backlog();
  if (max_backlog != 0 && backlog_bytes + length > max_backlog) {
    // Refusing is a deliberate degradation, not a failure: the caller
    // releases the space immediately and the reconciliation sweep reclaims
    // it later. Holding more would turn a throughput problem into a capacity
    // problem.
    stat_rejected_bytes += length;
    if (!over_backlog_since) {
      over_backlog_since = seastar::lowres_clock::now();
      WARN("{} discard backlog at 0x{:x} bytes, releasing without discard",
           device_id_printer_t{device_id}, backlog_bytes);
    }
    return false;
  }
  over_backlog_since = std::nullopt;

  if (hold) {
    pending_hold.insert(offset, length);
  } else {
    pending_nohold.insert(offset, length);
  }
  backlog_bytes += length;

  if (!running) {
    running = true;
    std::ignore = seastar::with_gate(gate, [this] { return run(); });
  }
  work_available.signal();
  TRACE("{} poffset=0x{:x}~0x{:x} hold={} backlog=0x{:x}",
        device_id_printer_t{device_id}, offset, length, hold, backlog_bytes);
  return true;
}

seastar::future<> DiscardQueue::run()
{
  LOG_PREFIX(DiscardQueue::run);
  while (!stopping) {
    if (pending_hold.empty() && pending_nohold.empty()) {
      co_await work_available.wait();
      continue;
    }

    const unsigned max_concurrent = std::max<unsigned>(
      1, crimson::common::local_conf().get_val<uint64_t>(
           "seastore_discard_max_concurrent"));
    const uint64_t max_length = get_max_length();

    // Take a batch out of the pending sets up front, so the ranges are
    // unambiguously owned by this iteration and cannot be coalesced with
    // newly freed space while in flight.
    struct item_t {
      uint64_t offset;
      uint64_t length;
      bool hold;
    };
    std::vector<item_t> batch;
    auto take_from = [&](interval_set<uint64_t> &set, bool hold) {
      while (batch.size() < max_concurrent && !set.empty()) {
        auto it = set.begin();
        uint64_t off = it.get_start();
        uint64_t len = std::min<uint64_t>(it.get_len(), max_length);
        set.erase(off, len);
        batch.push_back(item_t{off, len, hold});
      }
    };
    take_from(pending_hold, true);
    take_from(pending_nohold, false);
    if (batch.empty()) {
      continue;
    }

    inflight += batch.size();
    co_await seastar::parallel_for_each(batch, [this](const item_t &item) {
      return issue(item.offset, item.length).then([](bool) {});
    });
    inflight -= batch.size();

    for (const auto &item : batch) {
      ceph_assert(backlog_bytes >= item.length);
      backlog_bytes -= item.length;
      if (item.hold) {
        // Only now is the region safe to hand back: see the ordering
        // invariant in the header. This runs whether the discard succeeded
        // or not -- a failed discard costs capacity, but refusing to return
        // the space would cost it permanently.
        release_fn(item.offset, item.length);
      }
    }
    idle.broadcast();
  }
  running = false;
  idle.broadcast();
  DEBUG("{} discard loop exiting", device_id_printer_t{device_id});
}

seastar::future<bool> DiscardQueue::issue(uint64_t offset, uint64_t length)
{
  LOG_PREFIX(DiscardQueue::issue);
  if (validate_fn && !validate_fn(offset, length)) {
    // seastore_discard_validate_free caught a range that is no longer free.
    // That would be a violation of the ordering invariant and would destroy
    // live data, so refuse rather than proceed.
    ERROR("{} REFUSING discard of poffset=0x{:x}~0x{:x}: range is not free",
          device_id_printer_t{device_id}, offset, length);
    ceph_abort_msg("discard ordering violation");
  }

  co_return co_await driver.discard(offset, length
  ).safe_then([this, length] {
    ++stat_ops;
    stat_bytes += length;
    return seastar::make_ready_future<bool>(true);
  }).handle_error(
    crimson::ct_error::operation_not_supported::handle([this, FNAME] {
      // Latched inside the driver; nothing further to do but stop queueing.
      WARN("{} device does not support discard", device_id_printer_t{device_id});
      return seastar::make_ready_future<bool>(false);
    }),
    crimson::ct_error::input_output_error::handle([this, FNAME, offset, length] {
      ++stat_errors;
      ERROR("{} discard failed poffset=0x{:x}~0x{:x}",
            device_id_printer_t{device_id}, offset, length);
      return seastar::make_ready_future<bool>(false);
    })
  );
}

BlockIODriver::discard_ertr::future<> DiscardQueue::discard_now(
  uint64_t offset, uint64_t length)
{
  return driver.discard(offset, length
  ).safe_then([this, length] {
    ++stat_ops;
    stat_bytes += length;
    return BlockIODriver::discard_ertr::now();
  });
}

seastar::future<> DiscardQueue::drain()
{
  LOG_PREFIX(DiscardQueue::drain);
  if (!running) {
    co_return;
  }
  DEBUG("{} draining 0x{:x} bytes", device_id_printer_t{device_id}, backlog_bytes);
  work_available.signal();
  co_await idle.wait([this] {
    return !running ||
      (pending_hold.empty() && pending_nohold.empty() && inflight == 0);
  });
}

seastar::future<> DiscardQueue::stop()
{
  if (stopping) {
    co_return;
  }
  // Drain first: at umount this is what makes the clean-shutdown flag
  // honest, and so what lets the next mount skip the reconciliation sweep.
  co_await drain();
  stopping = true;
  work_available.broadcast();
  co_await gate.close();
  metrics.clear();
}

bool DiscardQueue::is_backlog_exceeded() const
{
  return over_backlog_since.has_value() &&
    (seastar::lowres_clock::now() - *over_backlog_since) > BACKLOG_ALERT_DELAY;
}

void DiscardQueue::collect_alerts(osd_alert_list_t &alerts) const
{
  auto add = [&alerts](std::string_view msg) {
    std::string &v = alerts[ALERT_CLASS];
    if (!v.empty()) {
      v += "; ";
    }
    v.append(msg);
  };
  if (!driver.is_discard_supported()) {
    add("device does not support discard");
  }
  if (is_backlog_exceeded()) {
    add("discard backlog exceeds limit");
  }
}

void DiscardQueue::register_metrics()
{
  namespace sm = seastar::metrics;
  std::vector<sm::label_instance> labels{
    sm::label_instance("device", std::to_string(device_id))};

  metrics.add_group("seastore_discard", {
    sm::make_counter("discard_ops", [this] { return stat_ops; },
      sm::description("discard requests issued"), labels),
    sm::make_counter("discard_bytes", [this] { return stat_bytes; },
      sm::description("bytes discarded"), labels),
    sm::make_counter("discard_errors", [this] { return stat_errors; },
      sm::description("discard requests that failed"), labels),
    sm::make_counter("discard_rejected_bytes",
      [this] { return stat_rejected_bytes; },
      sm::description("bytes released without discard due to backlog"), labels),
    sm::make_gauge("discard_backlog_bytes", [this] { return backlog_bytes; },
      sm::description("bytes freed but not yet discarded"), labels),
    sm::make_gauge("discard_inflight", [this] { return inflight; },
      sm::description("discard requests in flight"), labels),
    sm::make_counter("sweep_bytes", [this] { return stat_sweep_bytes; },
      sm::description("bytes discarded by the reconciliation sweep"), labels),
  });
}

}
