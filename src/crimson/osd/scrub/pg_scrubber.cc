// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <fmt/ranges.h>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd_operations/scrub_events.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "pg_scrubber.h"

SET_SUBSYS(osd);

namespace crimson::osd::scrub {

void PGScrubber::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg.get_pgid();
}

PGScrubber::PGScrubber(PG &pg) : pg(pg), dpp(pg), machine(*this) {}

void PGScrubber::on_primary_active_clean()
{
  LOG_PREFIX(PGScrubber::on_primary_active_clean);
  DEBUGDPP("", pg);
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  handle_event(events::primary_activate_t{});
}

void PGScrubber::on_replica_activate()
{
  LOG_PREFIX(PGScrubber::on_replica_activate);
  DEBUGDPP("", pg);
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  handle_event(events::replica_activate_t{});
}

void PGScrubber::on_interval_change()
{
  LOG_PREFIX(PGScrubber::on_interval_change);
  DEBUGDPP("", pg);
  /* Once reservations and scheduling are introduced, we'll need an
   * IntervalChange event to drop remote resources (they'll be automatically
   * released on the other side) */
  handle_event(events::reset_t{});
  waiting_for_update = std::nullopt;
  pending_writes.clear();
  ceph_assert(!blocked);
  // m_inflight_writes is not cleared here: each registration is owned by a
  // client request, which is interrupted now, and removes it on its way out.
  m_inflight_writes_cv.broadcast();
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
}

void PGScrubber::on_rep_op_submitted(eversion_t v)
{
  if (v != eversion_t{}) {
    pending_writes.insert(v);
  }
}

void PGScrubber::on_log_update(eversion_t v)
{
  LOG_PREFIX(PGScrubber::on_log_update);
  pending_writes.erase(v);
  if (v > last_applied_durable) {
    last_applied_durable = v;
  }
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  // Wake the waiting scrub scan if all of the following hold:
  //  1. a scrub is waiting for a version to become durable,
  //  2. last_applied_durable has reached that version (the highest-versioned
  //     write committing first may have already advanced it), and
  //  3. there are no in-flight writes with version <= waiting_for_update.
  //
  // We must check condition (3) regardless of whether 'v' itself equals or
  // exceeds waiting_for_update.  In a multi-shard Crimson OSD, transactions
  // can commit out of version order: a later-versioned write (V+N) commits
  // first, advancing last_applied_durable past waiting_for_update(V) and
  // leaving V still in pending_writes.  When V finally commits, 'v < V+N'
  // so the old "v >= *waiting_for_update" guard was false and the scan
  // would never wake.  Checking only last_applied_durable + pending_writes
  // is correct in both orderings.
  if (waiting_for_update &&
      *waiting_for_update <= last_applied_durable) {
    auto it = pending_writes.begin();
    if (it == pending_writes.end() || *it > *waiting_for_update) {
      DEBUGDPP("waiting_for_update: {}, v: {}", pg, *waiting_for_update, v);
      handle_event(await_update_complete_t{});
      waiting_for_update = std::nullopt;
    }
  }
}

void PGScrubber::handle_scrub_requested(bool deep)
{
  LOG_PREFIX(PGScrubber::handle_scrub_requested);
  DEBUGDPP("deep: {}", pg, deep);
  handle_event(events::start_scrub_t{deep});
}

void PGScrubber::handle_scrub_message(Message &_m)
{
  LOG_PREFIX(PGScrubber::handle_scrub_requested);
  switch (_m.get_type()) {
  case MSG_OSD_REP_SCRUB: {
    MOSDRepScrub &m = *static_cast<MOSDRepScrub*>(&_m);
    DEBUGDPP("MOSDRepScrub: {}", pg, m);
    handle_event(events::replica_scan_t{
 m.start, m.end, m.scrub_to, m.deep
      });
    break;
  }
  case MSG_OSD_REP_SCRUBMAP: {
    MOSDRepScrubMap &m = *static_cast<MOSDRepScrubMap*>(&_m);
    DEBUGDPP("MOSDRepScrubMap: {}", pg, m);
    ScrubMap map;
    auto iter = m.get_data().cbegin();
    ::decode(map, iter);
    handle_event(scan_range_complete_t{
	m.from, std::move(map)
      });
    break;
  }
  default:
    DEBUGDPP("invalid message: {}", pg, _m);
    ceph_assert(is_scrub_message(_m));
  }
}

void PGScrubber::handle_op_stats(
  const hobject_t &on_object,
  object_stat_sum_t delta_stats) {
  handle_event(events::op_stats_t{on_object, delta_stats});
}

void write_admission_t::release()
{
  if (!scrubber) {
    return;
  }
  auto &writes = scrubber->m_inflight_writes;
  writes.erase(writes.iterator_to(*this));
  // a chunk might be waiting for this write before fixing its version
  scrubber->m_inflight_writes_cv.broadcast();
  scrubber = nullptr;
}

bool PGScrubber::has_inflight_writes(
  const hobject_t &begin,
  const hobject_t &end) const
{
  auto it = m_inflight_writes.lower_bound(begin);
  return it != m_inflight_writes.end() && it->hoid < end;
}

bool PGScrubber::try_admit_write(
  const hobject_t &hoid,
  write_admission_t &admission)
{
  LOG_PREFIX(PGScrubber::try_admit_write);
  if (blocked && (hoid >= blocked->begin) && (hoid < blocked->end)) {
    DEBUGDPP("blocked: {}, hoid: {}", pg, *blocked, hoid);
    return false;
  }
  // there must be no suspension point between the check above and the
  // registration of the write. See write_admission_t.
  ceph_assert(!admission.is_registered());
  admission.hoid = hoid;
  admission.scrubber = this;
  m_inflight_writes.insert(admission);
  return true;
}

PGScrubber::ifut<> PGScrubber::wait_for_chunk(
  hobject_t hoid,
  write_admission_t &admission)
{
  LOG_PREFIX(PGScrubber::wait_for_chunk);
  // entered only after try_admit_write() failed, i.e. 'blocked' is set
  do {
    co_await interruptor::make_interruptible(blocked->p.get_shared_future());
    DEBUGDPP("hoid: {} woken up, re-checking", pg, hoid);
  } while (!try_admit_write(hoid, admission));
}

PGScrubber::ifut<> PGScrubber::wait_scrub(
  PGScrubber::BlockingEvent::TriggerI&& trigger,
  const hobject_t &hoid,
  bool write_ordered,
  write_admission_t *admission)
{
  if (!write_ordered) {
    // only ops that must be ordered with writes are held back by the
    // scrubber. The scan itself only reads the store, and the scrubber's
    // own object updates take the object lock.
    return seastar::now();
  }
  ceph_assert(admission);
  if (try_admit_write(hoid, *admission)) {
    return seastar::now();
  }
  return trigger.maybe_record_blocking(
    wait_for_chunk(hoid, *admission),
    *this);
}

void PGScrubber::notify_scrub_start(bool deep)
{
  LOG_PREFIX(PGScrubber::notify_scrub_start);
  DEBUGDPP("deep: {}", pg, deep);
  pg.peering_state.state_set(PG_STATE_SCRUBBING);
  if (deep) {
    pg.peering_state.state_set(PG_STATE_DEEP_SCRUB);
  }
  pg.publish_stats_to_osd();
}

void PGScrubber::notify_scrub_end(bool deep)
{
  LOG_PREFIX(PGScrubber::notify_scrub_end);
  DEBUGDPP("deep: {}", pg, deep);
  pg.peering_state.state_clear(PG_STATE_SCRUBBING);
  if (deep) {
    pg.peering_state.state_clear(PG_STATE_DEEP_SCRUB);
  }
  pg.publish_stats_to_osd();
  pg.kick_snap_trim();
}

const std::set<pg_shard_t> &PGScrubber::get_ids_to_scrub() const
{
  return pg.peering_state.get_actingset();
}

chunk_validation_policy_t PGScrubber::get_policy() const
{
  return chunk_validation_policy_t{
    pg.get_primary(),
    crimson::common::local_conf().get_val<Option::size_t>(
      "osd_max_object_size"),
    crimson::common::local_conf().get_val<std::string>(
      "osd_hit_set_namespace"),
    crimson::common::local_conf().get_val<Option::size_t>(
      "osd_deep_scrub_large_omap_object_value_sum_threshold"),
    crimson::common::local_conf().get_val<uint64_t>(
      "osd_deep_scrub_large_omap_object_key_threshold")
  };
}

void PGScrubber::request_range(const hobject_t &start)
{
  LOG_PREFIX(PGScrubber::request_range);
  DEBUGDPP("start: {}", pg, start);
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubFindRange
    >(start, &pg);
}

void PGScrubber::reserve_range(const hobject_t &start, const hobject_t &end)
{
  LOG_PREFIX(PGScrubber::reserve_range);
  DEBUGDPP("start: {}, end: {}", pg, start, end);
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubReserveRange
    >(start, end, &pg);
}

void PGScrubber::release_range()
{
  LOG_PREFIX(PGScrubber::release_range);
  if (!blocked) {
    DEBUGDPP("range not reserved, skipping", pg);
    return;
  }
  DEBUGDPP("blocked: {}, releasing pg background_process_lock (range {} .. {})",
	   pg, *blocked, blocked->begin, blocked->end);
  pg.background_process_lock.unlock();
  blocked->p.set_value();
  blocked = std::nullopt;
  // the reserve op might still be waiting for in-flight writes
  m_inflight_writes_cv.broadcast();
}

void PGScrubber::scan_range(
  pg_shard_t target,
  eversion_t version,
  bool deep,
  const hobject_t &start,
  const hobject_t &end)
{
  LOG_PREFIX(PGScrubber::scan_range);
  DEBUGDPP("target: {}, version: {}, deep: {}, start: {}, end: {}",
	   pg, target, version, deep, start, end);
  if (target == pg.get_pg_whoami()) {
    std::ignore = pg.shard_services.start_operation_may_interrupt<
      interruptor, ScrubScan
      >(&pg, deep, true /* local */, start, end);
  } else {
    std::ignore = pg.shard_services.send_to_osd(
      target.osd,
      crimson::make_message<MOSDRepScrub>(
	spg_t(pg.get_pgid().pgid, target.shard),
	version,
	pg.get_osdmap_epoch(),
	pg.get_osdmap_epoch(),
	start,
	end,
	deep,
	false /* allow preemption -- irrelevant for replicas TODO */,
	64 /* priority, TODO */,
	false /* high_priority TODO */),
      pg.get_osdmap_epoch());
  }
}

bool PGScrubber::await_update(const eversion_t &version)
{
  LOG_PREFIX(PGScrubber::await_update);
  DEBUGDPP("version: {}", pg, version);
  ceph_assert(!waiting_for_update);
  // Use last_applied_durable rather than the pg log tail: log entries are
  // appended to the in-memory pg log before their transaction commits, so
  // the log tail can appear up to date while the write is still in flight.
  //
  // Additionally, check pending_writes: in a multi-shard Crimson OSD,
  // transactions can commit out of version order.  A later-versioned
  // transaction committing first advances last_applied_durable past
  // 'version', but an earlier in-flight write at a version <= 'version'
  // may still be outstanding.  We must wait until all pending writes with
  // version <= 'version' have committed before starting the scan.
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  if (version <= last_applied_durable) {
    auto it = pending_writes.begin();
    if (it == pending_writes.end() || *it > version) {
      return true;
    }
  }
  waiting_for_update = version;
  return false;
}

void PGScrubber::generate_and_submit_chunk_result(
  const hobject_t &begin,
  const hobject_t &end,
  bool deep)
{
  LOG_PREFIX(PGScrubber::generate_and_submit_chunk_result);
  DEBUGDPP("begin: {}, end: {}, deep: {}", pg, begin, end, deep);
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubScan
    >(&pg, deep, false /* local */, begin, end);
}

#define LOG_SCRUB_ERROR(MSG, ...) {					\
    auto errorstr = fmt::format(MSG, __VA_ARGS__);			\
    ERRORDPP("{}", pg, errorstr);					\
    pg.get_clog_error() << "pg " << pg.get_pgid() << ": " << errorstr;	\
  }

void PGScrubber::emit_chunk_result(
  const request_range_result_t &range,
  chunk_result_t &&result)
{
  LOG_PREFIX(PGScrubber::emit_chunk_result);
  if (result.has_errors()) {
    LOG_SCRUB_ERROR(
      "Scrub errors found. range: {}, result: {}",
      range, result);
  } else {
    DEBUGDPP("Chunk complete. range: {}", pg, range);
  }
}

void PGScrubber::emit_scrub_result(
  bool deep,
  object_stat_sum_t in_stats)
{
  LOG_PREFIX(PGScrubber::emit_scrub_result);
  DEBUGDPP("", pg);
  pg.peering_state.update_stats(
    [this, FNAME, deep, &in_stats](auto &history, auto &pg_stats) {
      // Handle invalid stats, in case of split/merge
      if (pg_stats.stats_invalid) {
        pg_stats.stats.sum = in_stats;
        pg_stats.stats_invalid = false;
        DEBUGDPP(" repaired invalid stats! ", pg);
      }
      foreach_scrub_maintained_stat(
	[deep, &pg_stats, &in_stats](
	  const auto &name, auto statptr, bool skip_for_shallow) {
	  if (deep && !skip_for_shallow) {
	    pg_stats.stats.sum.*statptr = in_stats.*statptr;
	  }
	});
      foreach_scrub_checked_stat(
	[this, FNAME, &pg_stats, &in_stats](
	  const auto &name, auto statptr, const auto &invalid_predicate) {
	  if (!invalid_predicate(pg_stats) &&
	      (in_stats.*statptr != pg_stats.stats.sum.*statptr)) {
	    LOG_SCRUB_ERROR(
	      "stat mismatch for {}: scrubbed value: {}, stored pg value: {}",
	      name, in_stats.*statptr, pg_stats.stats.sum.*statptr);
	    ++pg_stats.stats.sum.num_shallow_scrub_errors;
	  }
	});
      history.last_scrub = pg.peering_state.get_info().last_update;
      auto now = ceph_clock_now();
      history.last_scrub_stamp = now;
      if (deep) {
	history.last_deep_scrub_stamp = now;
      }
      return false; // notify_scrub_end will flush stats to osd
    });
}

}
