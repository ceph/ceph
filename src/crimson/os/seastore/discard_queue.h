// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>

#include "include/interval_set.h"
#include "osd/osd_types.h"

#include "crimson/os/seastore/block_io_driver.h"
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {

/**
 * DiscardQueue
 *
 * Issues discards for space SeaStore has freed, one instance per device per
 * shard.
 *
 * Why this exists rather than a direct call: discard is slow (BLKDISCARD is
 * synchronous in the kernel), it must be chunked so that no single request
 * monopolises a syscall thread, and -- for the random-block backend -- it
 * carries an ordering invariant that the rest of SeaStore would otherwise
 * have to reproduce at every call site.
 *
 * @section ordering The ordering invariant
 *
 * For callers that pass hold=true:
 *
 *   A region is enqueued only after the metadata retiring it is durable, and
 *   is returned to the allocator only once its discard has completed or been
 *   abandoned. Therefore no region is ever simultaneously discardable and
 *   reachable.
 *
 * That is what makes it impossible for a discard in flight to land on an
 * extent that has been reallocated and rewritten underneath it -- the extent
 * cannot be reallocated, because it is not in the allocator. It is the same
 * argument BlueStore makes by holding extents out of its allocator between
 * try_discard() and discard_cb(); see BlueStore::_txc_release_alloc().
 *
 * The segmented backend passes hold=false. It does not need the invariant,
 * because BlockSegmentManager::release() has already persisted the segment
 * as EMPTY before enqueueing it: after any restart the segment is known to
 * hold nothing live, so re-discarding it is always safe. Holding a 64 MiB
 * segment out of circulation until its discard finished would be a poor
 * trade.
 *
 * @section backpressure Backpressure
 *
 * Held regions are unusable space, so an unbounded backlog is itself a
 * capacity risk -- the opposite of what this feature is for. Past
 * seastore_discard_max_backlog_bytes, enqueue() refuses, the caller releases
 * the space immediately without discarding it, and the reconciliation sweep
 * reclaims it later. Correctness never depends on the queue keeping up.
 */
class DiscardQueue {
public:
  /// Issue one discard. Returns 0, or a negative errno; -EOPNOTSUPP means
  /// the device cannot discard. Taken as a callback rather than a driver
  /// reference because the two SeaStore backends reach their devices through
  /// unrelated abstractions (BlockIODriver and NVMeIODriver), and because it
  /// makes the queue trivially testable against a mock.
  using discard_fn_t =
    std::function<seastar::future<int>(uint64_t offset, uint64_t length)>;
  using supported_fn_t = std::function<bool()>;
  /// Return a region to the allocator. Invoked only for hold=true regions,
  /// and only once their discard has completed or been abandoned.
  using release_fn_t = std::function<void(uint64_t offset, uint64_t length)>;
  /// Optional debug hook: must return true if the region is still free.
  using validate_fn_t = std::function<bool(uint64_t offset, uint64_t length)>;

  DiscardQueue(device_id_t device_id,
               discard_fn_t discard_fn,
               supported_fn_t supported_fn,
               release_fn_t release_fn);
  ~DiscardQueue();

  void set_validate_fn(validate_fn_t fn) { validate_fn = std::move(fn); }

  /**
   * Offer a freed region for discard.
   *
   * @param hold when true, the region is withheld from the allocator until
   *        the discard resolves, and release_fn is invoked then. When false,
   *        the caller has already made the region reusable.
   * @return true if the queue accepted the region. When hold=true and this
   *         returns false the caller MUST release the region itself; the
   *         queue has not taken responsibility for it.
   */
  bool enqueue(uint64_t offset, uint64_t length, bool hold);

  /// Wait until everything currently queued has been issued and resolved.
  /// Used at umount, before the clean-shutdown flag is persisted.
  seastar::future<> drain();

  seastar::future<> stop();

  uint64_t get_backlog_bytes() const { return backlog_bytes; }

  /// True once the backlog has been over its bound for long enough to be
  /// worth telling the operator about.
  bool is_backlog_exceeded() const;

  void collect_alerts(osd_alert_list_t &alerts) const;

  /// Discard a range directly, bypassing the queue. Used by the mkfs
  /// whole-device discard and by the reconciliation sweep, both of which
  /// want to control their own pacing.
  seastar::future<int> discard_now(uint64_t offset, uint64_t length);

private:
  seastar::future<> run();
  /// Issue one range, chunked to seastore_discard_max_length.
  seastar::future<bool> issue(uint64_t offset, uint64_t length);
  void register_metrics();

  device_id_t device_id;
  discard_fn_t discard_fn;
  supported_fn_t supported_fn;
  release_fn_t release_fn;
  validate_fn_t validate_fn;

  // Regions awaiting discard. Kept separate because only `hold` regions owe
  // a release_fn call. interval_set coalesces adjacent ranges for us, which
  // matters for workloads that free in small pieces.
  interval_set<uint64_t> pending_hold;
  interval_set<uint64_t> pending_nohold;
  uint64_t backlog_bytes = 0;

  seastar::condition_variable work_available;
  /// Signalled whenever a batch completes, so drain() need not poll.
  seastar::condition_variable idle;
  seastar::gate gate;
  bool stopping = false;
  bool running = false;

  // Time at which the backlog first exceeded its bound, so that a brief
  // burst does not raise a health warning.
  std::optional<seastar::lowres_clock::time_point> over_backlog_since;

  // metrics
  uint64_t stat_ops = 0;
  uint64_t stat_bytes = 0;
  uint64_t stat_errors = 0;
  uint64_t stat_rejected_bytes = 0;
  uint64_t stat_sweep_bytes = 0;
  uint64_t inflight = 0;
  seastar::metrics::metric_group metrics;

public:
  /// Accounted separately from the inline path so that a sweep's traffic is
  /// distinguishable from steady-state discard in the field.
  void account_sweep_bytes(uint64_t bytes) { stat_sweep_bytes += bytes; }
};
using DiscardQueueRef = std::unique_ptr<DiscardQueue>;

}
