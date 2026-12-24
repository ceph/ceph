// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <chrono>
#include <utility>

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>

#include <seastar/core/sleep.hh>
#include <seastar/util/later.hh>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/common/type_helpers.h"
#include "crimson/osd/backfill_facades.h"
#include "crimson/osd/osd_operations/background_recovery.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_recovery.h"

#include "osd/osd_types.h"
#include "osd/PeeringState.h"

SET_SUBSYS(osd);

using std::map;
using std::set;

namespace crimson::osd {

static constexpr crimson::osd::scheduler::params_t backfill_throttle_params{
  1, 0, 0, SchedulerClass::background_best_effort
};

void PGRecovery::start_pglogbased_recovery()
{
  auto [op, fut] = pg->get_shard_services().start_operation<PglogBasedRecovery>(
    static_cast<crimson::osd::PG*>(pg),
    pg->get_shard_services(),
    pg->get_osdmap_epoch(),
    float(0.001));
  pg->set_pglog_based_recovery_op(op.get());
}

bool PGRecovery::is_recovery_on_hold() const
{
  return pg->get_peering_state().get_osdmap()->test_flag(
    CEPH_OSDMAP_NORECOVER);
}

bool PGRecovery::is_backfill_on_hold() const
{
  const auto& peering_state = pg->get_peering_state();
  const auto& osdmap = peering_state.get_osdmap();
  return osdmap->test_flag(CEPH_OSDMAP_NORECOVER) ||
    osdmap->test_flag(CEPH_OSDMAP_NOBACKFILL) ||
    (osdmap->test_flag(CEPH_OSDMAP_NOREBALANCE) &&
     !peering_state.is_degraded());
}

void PGRecovery::on_active_actmap()
{
  LOG_PREFIX(PGRecovery::on_active_actmap);
  if (pg->get_shard_services().is_stopping()) {
    // no operation can be started any more
    return;
  }
  if (!is_recovery_on_hold() &&
      pg->is_recovering() && !pg->has_pglog_based_recovery_op()) {
    DEBUGDPP("norecover is not set any more, resuming", *pg->get_dpp());
    start_pglogbased_recovery();
  }
  // If the targets have everything, backfill only waits for them to confirm
  // it. There is nothing to stop or to resume then.
  if (pg->is_backfilling() && pg->get_peering_state().needs_backfill()) {
    if (is_backfill_on_hold()) {
      backfill_suspended();
    } else if (!backfill_state || backfill_state->is_suspended()) {
      DEBUGDPP("backfill is not on hold any more, resuming", *pg->get_dpp());
      // The scans and pushes have to be interruptible. PGAdvanceMap, which
      // calls us, is not, unlike the peering event that enters Backfilling.
      Ref<crimson::osd::PG> pg_ref = static_cast<crimson::osd::PG*>(pg);
      std::ignore = interruptor::with_interruption(
        [this]() -> interruptible_future<> {
        on_backfill_reserved();
        return seastar::now();
      }, [](std::exception_ptr) {
        // the PG is stopping
      }, pg_ref, pg->get_osdmap_epoch());
    }
  }
}

PGRecovery::interruptible_future<seastar::stop_iteration>
PGRecovery::start_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  PglogBasedRecovery &recover_op,
  size_t max_to_start)
{
  LOG_PREFIX(PGRecovery::start_recovery_ops);
  DEBUGDPP("{} max {}", *pg->get_dpp(), recover_op, max_to_start);

  assert(pg->is_primary());
  assert(pg->is_peered());

  if (pg->has_reset_since(recover_op.get_epoch_started()) ||
      recover_op.is_cancelled()) {
    DEBUGDPP("recovery {} cancelled.", *pg->get_dpp(), recover_op);
    co_return seastar::stop_iteration::yes;
  }
  ceph_assert(pg->is_recovering());

  if (is_recovery_on_hold()) {
    DEBUGDPP("norecover is set, pausing", *pg->get_dpp());
    // The PG stays recovering and keeps its reservations, see
    // on_active_actmap(). What a client waits for is recovered nevertheless,
    // by UrgentRecovery.
    pg->reset_pglog_based_recovery_op();
    co_return seastar::stop_iteration::yes;
  }

  // in ceph-osd the do_recovery() path handles both the pg log-based
  // recovery and the backfill, albeit they are separated at the layer
  // of PeeringState. In crimson-osd backfill has been cut from it, so
  // and do_recovery() is actually solely for pg log-based recovery.
  // At the time of writing it's considered to move it to FSM and fix
  // the naming as well.
  assert(!pg->is_backfilling());
  assert(!pg->get_peering_state().is_deleting());

  std::vector<interruptible_future<>> started;
  started.reserve(max_to_start);
  max_to_start -= start_primary_recovery_ops(trigger, max_to_start, &started);
  if (max_to_start > 0) {
    max_to_start -= start_replica_recovery_ops(trigger, max_to_start, &started);
  }
  if (started.empty() && pg->get_peering_state().needs_recovery()) {
    // All that is left waits for something else, and our caller tries again
    // as soon as we return. Wait for one of the recoveries in progress, such
    // as that of a head which a client needs. After the last one, only the
    // unfound objects are left, and the clones of unfound heads.
    auto& recovering = pg->get_recovery_backend()->recovering;
    if (auto it = recovering.begin(); it != recovering.end()) {
      DEBUGDPP("nothing to start, waiting for {}", *pg->get_dpp(), it->first);
      started.emplace_back(it->second->wait_for_recovered(trigger));
    } else if (pg->get_peering_state().have_unfound()) {
      DEBUGDPP("nothing to start, giving up", *pg->get_dpp());
      // this cancels recover_op
      started.emplace_back(
        static_cast<crimson::osd::PG*>(pg)->find_unfound(
          recover_op.get_epoch_started()));
    } else {
      DEBUGDPP("nothing to start", *pg->get_dpp());
      started.emplace_back(seastar::sleep(std::chrono::milliseconds(10)));
    }
  }

  co_await interruptor::when_all_succeed(std::move(started));

  //TODO: maybe we should implement a recovery race interruptor in the future
  if (pg->has_reset_since(recover_op.get_epoch_started()) ||
      recover_op.is_cancelled()) {
    DEBUGDPP("recovery {} cancelled.", *pg->get_dpp(), recover_op);
    co_return seastar::stop_iteration::yes;
  }
  ceph_assert(pg->is_recovering());
  ceph_assert(!pg->is_backfilling());

  if (!pg->get_peering_state().needs_recovery()) {
    /* Clear PG_STATE_RECOVERING before posting recovery completion events
     * to prevent race condition with DeferRecovery. 
     * See https://tracker.ceph.com/issues/73314.
     *
     * This matches the Classic OSD approach in PrimaryLogPG::start_recovery_ops().
     * When DeferRecovery arrives, it checks !state_test(PG_STATE_RECOVERING)
     * and discards itself if the flag is already clear, preventing the crash
     * that occurs when AllReplicasRecovered arrives at NotRecovering state. */
    pg->get_peering_state().state_clear(PG_STATE_RECOVERING);
    pg->get_peering_state().state_clear(PG_STATE_FORCED_RECOVERY);

    if (pg->get_peering_state().needs_backfill()) {
      DEBUGDPP("recovery done, queuing backfill", *pg->get_dpp());
      request_backfill();
    } else {
      DEBUGDPP("recovery done, no backfill", *pg->get_dpp());
      pg->get_peering_state().state_clear(PG_STATE_FORCED_BACKFILL);
      all_replicas_recovered();
    }
    pg->reset_pglog_based_recovery_op();
    co_return seastar::stop_iteration::yes;
  }
  co_return seastar::stop_iteration::no;
}

size_t PGRecovery::start_primary_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  size_t max_to_start,
  std::vector<PGRecovery::interruptible_future<>> *out)
{
  LOG_PREFIX(PGRecovery::start_primary_recovery_ops);
  if (!pg->is_recovering()) {
    return 0;
  }

  if (!pg->get_peering_state().have_missing()) {
    pg->get_peering_state().local_recovery_complete();
    return 0;
  }

  const auto &missing = pg->get_peering_state().get_pg_log().get_missing();

  DEBUGDPP("recovering {} in pg {}, missing {}",
           *pg->get_dpp(),
           pg->get_recovery_backend()->total_recovering(),
           *static_cast<crimson::osd::PG*>(pg),
           missing);

  unsigned started = 0;
  int skipped = 0;

  auto p = missing.get_rmissing().lower_bound(
    eversion_t(0, pg->get_peering_state().get_pg_log().get_log().last_requested));
  while (started < max_to_start && p != missing.get_rmissing().end()) {
    // TODO: chain futures here to enable yielding to scheduler?
    hobject_t soid;
    eversion_t v = p->first;

    auto it_objects = pg->get_peering_state().get_pg_log().get_log().objects.find(p->second);
    if (it_objects != pg->get_peering_state().get_pg_log().get_log().objects.end()) {
      // look at log!
      pg_log_entry_t *latest = it_objects->second;
      assert(latest->is_update() || latest->is_delete());
      soid = latest->soid;
    } else {
      soid = p->second;
    }

    hobject_t head = soid.get_head();

    if (pg->get_peering_state().get_missing_loc().is_unfound(soid)) {
      DEBUGDPP("object {} unfound", *pg->get_dpp(), soid);
      ++skipped;
      ++p;
      continue;
    }
    // a clone that has been deleted does not need the snap set of its head
    const bool is_deleted =
      pg->get_peering_state().get_missing_loc().is_deleted(soid);
    if (!is_deleted &&
	pg->get_peering_state().get_missing_loc().is_unfound(head)) {
      DEBUGDPP("head object {} unfound", *pg->get_dpp(), soid);
      ++skipped;
      ++p;
      continue;
    }

    const pg_missing_item& item = missing.get_items().find(p->second)->second;
    ++p;

    bool head_missing = !is_deleted && missing.is_missing(head);
    DEBUGDPP(
      "{} item.need {} {} {} {} {}",
      *pg->get_dpp(),
      soid,
      item.need,
      missing.is_missing(soid) ? " (missing)":"",
      head_missing ? " (missing head)":"",
      pg->get_recovery_backend()->is_recovering(soid) ? " (recovering)":"",
      pg->get_recovery_backend()->is_recovering(head) ? " (recovering head)":"");

    // TODO: handle lost/unfound
    if (pg->get_recovery_backend()->is_recovering(soid)) {
      auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
      out->emplace_back(recovery_waiter.wait_for_recovered(trigger));
      ++started;
    } else if (pg->get_recovery_backend()->is_recovering(head)) {
      ++skipped;
    } else {
      if (head_missing) {
	auto it = missing.get_items().find(head);
	assert(it != missing.get_items().end());
	auto head_need = it->second.need;
	out->emplace_back(recover_missing(trigger, head, head_need, true));
	++skipped;
      } else {
	out->emplace_back(recover_missing(trigger, soid, item.need, true));
      }
      ++started;
    }

    if (!skipped)
      pg->get_peering_state().set_last_requested(v.version);
  }

  DEBUGDPP("started {} skipped {}", *pg->get_dpp(), started, skipped);

  return started;
}

size_t PGRecovery::start_replica_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  size_t max_to_start,
  std::vector<PGRecovery::interruptible_future<>> *out)
{
  LOG_PREFIX(PGRecovery::start_replica_recovery_ops);
  if (!pg->is_recovering()) {
    return 0;
  }
  uint64_t started = 0;

  assert(!pg->get_peering_state().get_acting_recovery_backfill().empty());

  auto recovery_order = get_replica_recovery_order();
  for (auto &peer : recovery_order) {
    assert(peer != pg->get_peering_state().get_primary());
    const auto& pm = pg->get_peering_state().get_peer_missing(peer);

    DEBUGDPP("peer osd.{} missing {} objects", *pg->get_dpp(), peer, pm.num_missing());
    TRACEDPP("peer osd.{} missing {}", *pg->get_dpp(), peer, pm.get_items());

    // recover oldest first
    for (auto p = pm.get_rmissing().begin();
	 p != pm.get_rmissing().end() && started < max_to_start;
	 ++p) {
      const auto &soid = p->second;

      if (pg->get_peering_state().get_missing_loc().is_unfound(soid)) {
	DEBUGDPP("object {} still unfound", *pg->get_dpp(), soid);
	continue;
      }

      const pg_info_t &pi = pg->get_peering_state().get_peer_info(peer);
      if (soid > pi.last_backfill) {
	if (!pg->get_recovery_backend()->is_recovering(soid)) {
	  ERRORDPP(
	    "object {} in missing set for backfill (last_backfill {})"
	    " but not in recovering",
	    *pg->get_dpp(),
	    soid,
	    pi.last_backfill);
	  ceph_abort_msg("start_replica_recovery_ops error");
	}
	continue;
      }

      if (pg->get_recovery_backend()->is_recovering(soid)) {
	DEBUGDPP("already recovering object {}", *pg->get_dpp(), soid);
	auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
	out->emplace_back(recovery_waiter.wait_for_recovered(trigger));
	started++;
	continue;
      }

      if (pg->get_peering_state().get_pg_log().get_missing().is_missing(soid)) {
	// if it is a delete, the primary sends it when it has done its own
	DEBUGDPP("soid {} still missing on primary", *pg->get_dpp(), soid);
	continue;
      }

      if (pg->get_peering_state().get_missing_loc().is_deleted(soid)) {
	DEBUGDPP("soid {} is a delete, removing", *pg->get_dpp(), soid);
	map<hobject_t,pg_missing_item>::const_iterator r =
	  pm.get_items().find(soid);
	started++;
	out->emplace_back(
	  prep_object_replica_deletes(trigger, soid, r->second.need));
	continue;
      }

      if (soid.is_snap() &&
	  pg->get_peering_state().get_pg_log().get_missing().is_missing(
	    soid.get_head())) {
	DEBUGDPP("head {} still missing on primary", *pg->get_dpp(), soid.get_head());
	continue;
      }

      DEBUGDPP("recover_object_replicas({})", *pg->get_dpp(), soid);
      map<hobject_t,pg_missing_item>::const_iterator r = pm.get_items().find(
	soid);
      started++;
      out->emplace_back(
	prep_object_replica_pushes(trigger, soid, r->second.need));
    }
  }

  return started;
}

PGRecovery::interruptible_future<>
PGRecovery::recover_missing(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t &soid,
  eversion_t need,
  bool with_throttle)
{
  LOG_PREFIX(PGRecovery::recover_missing);
  DEBUGDPP("{} v {}", *pg->get_dpp(), soid, need);
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  if (added) {
    DEBUGDPP("{} v {}, new recovery", *pg->get_dpp(), soid, need);
    RecoveryBackend::WaitForObjectRecoveryRef attempt = &recovering;
    if (pg->get_peering_state().get_missing_loc().is_deleted(soid)) {
      return recovering.wait_track_blocking(
	trigger,
	pg->get_recovery_backend()->recover_delete(soid, need));
    } else {
      return recovering.wait_track_blocking(
	trigger,
	(with_throttle
	  ? recover_object_with_throttle(soid, need)
	  : recover_object(soid, need)
	).handle_exception_interruptible(
	  [FNAME, this, soid, attempt] (std::exception_ptr e) {
	  ERRORDPP("recovery of {} failed: {}", *pg->get_dpp(), soid, e);
	  abandon_recovery(soid, attempt.get());
	  return seastar::make_ready_future<>();
	})
      );
    }
  } else {
    return recovering.wait_for_recovered();
  }
}

RecoveryBackend::interruptible_future<> PGRecovery::prep_object_replica_deletes(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::prep_object_replica_deletes);
  DEBUGDPP("soid {} need v {}", *pg->get_dpp(), soid, need);
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  if (added) {
    DEBUGDPP("soid {} v {}, new recovery", *pg->get_dpp(), soid, need);
    RecoveryBackend::WaitForObjectRecoveryRef attempt = &recovering;
    return recovering.wait_track_blocking(
      trigger,
      pg->get_recovery_backend()->push_delete(soid, need).then_interruptible(
	[=, this] {
        if (!pg->get_peering_state().get_pg_log().get_missing().is_missing(soid)) {
          object_stat_sum_t stat_diff;
          stat_diff.num_objects_recovered = 1;
          on_global_recover(soid, stat_diff, true);
        } else {
          // or everyone would wait for this recovery forever
          abandon_recovery(soid, attempt.get());
        }
	return seastar::make_ready_future<>();
      })
    );
  } else {
    return recovering.wait_for_recovered();
  }
}

RecoveryBackend::interruptible_future<> PGRecovery::prep_object_replica_pushes(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::prep_object_replica_pushes);
  DEBUGDPP("soid {} v {}", *pg->get_dpp(), soid, need);
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  if (added) {
    DEBUGDPP("soid {} v {}, new recovery", *pg->get_dpp(), soid, need);
    RecoveryBackend::WaitForObjectRecoveryRef attempt = &recovering;
    return recovering.wait_track_blocking(
      trigger,
      recover_object_with_throttle(soid, need)
      .handle_exception_interruptible(
	[FNAME, this, soid, attempt] (std::exception_ptr e) {
	ERRORDPP("recovery of {} failed: {}", *pg->get_dpp(), soid, e);
	abandon_recovery(soid, attempt.get());
	return seastar::make_ready_future<>();
      })
    );
  } else {
    return recovering.wait_for_recovered();
  }
}

void PGRecovery::update_snap_mapper(
  const hobject_t& soid,
  const ObjectRecoveryInfo& recovery_info,
  const bool is_delete,
  ceph::os::Transaction& t)
{
  LOG_PREFIX(PGRecovery::update_snap_mapper);
  DEBUGDPP("{}", *pg->get_dpp(), soid);
  ceph_assert(soid.is_snap());
  OSDriver::OSTransaction _t(pg->get_osdriver().get_transaction(&t));
  [[maybe_unused]] int r = pg->get_snap_mapper().remove_oid(soid, &_t);
  assert(r == 0 || r == -ENOENT);

  if (!is_delete) {
    set<snapid_t> snaps;
    auto p = recovery_info.ss.clone_snaps.find(soid.snap);
    if (p != recovery_info.ss.clone_snaps.end()) {
      snaps.insert(p->second.begin(), p->second.end());
      pg->get_snap_mapper().add_oid(recovery_info.soid, snaps, &_t);
    } else {
      ERRORDPP("{} had no clone_snaps", *pg->get_dpp(), soid);
    }
  }
}

void PGRecovery::on_local_recover(
  const hobject_t& soid,
  const ObjectRecoveryInfo& recovery_info,
  const bool is_delete,
  ceph::os::Transaction& t,
  bool is_repair)
{
  LOG_PREFIX(PGRecovery::on_local_recover);
  DEBUGDPP("{}", *pg->get_dpp(), soid);
  if (const auto &log = pg->get_peering_state().get_pg_log();
      !is_delete &&
      log.get_missing().is_missing(recovery_info.soid) &&
      log.get_missing().get_items().find(recovery_info.soid)->second.need > recovery_info.version) {
    assert(pg->is_primary());
    if (const auto* latest = log.get_log().objects.find(recovery_info.soid)->second;
        latest->op == pg_log_entry_t::LOST_REVERT) {
      ceph_abort_msg("mark_unfound_lost (LOST_REVERT) is not implemented yet");
    }
  }

  pg->get_peering_state().recover_got(soid,
    recovery_info.version, is_delete, t);

  // Increment OSD-level repair counter when this OSD recovers an object during repair
  if (is_repair) {
    pg->inc_osd_stat_repaired();
  }

  if (pg->is_primary()) {
    if (!is_delete) {
      auto& obc = pg->get_recovery_backend()->get_recovering(soid).obc; //TODO: move to pg backend?
      obc->obs.exists = true;
      obc->obs.oi = recovery_info.oi;
    }
    if (!pg->is_unreadable_object(soid)) {
      pg->get_recovery_backend()->get_recovering(soid).set_readable();
    }
  }
}

// See classic PrimaryLogPG::add_object_context_to_pg_stat()
static object_stat_sum_t get_object_stats(
  const crimson::osd::ObjectContext& obc)
{
  object_stat_sum_t stats;
  if (!obc.obs.exists) {
    return stats;
  }
  const auto& oi = obc.obs.oi;
  stats.num_objects = 1;
  stats.num_objects_dirty = oi.is_dirty();
  stats.num_whiteouts = oi.is_whiteout();
  stats.num_objects_omap = oi.is_omap();
  stats.num_objects_pinned = oi.is_cache_pinned();
  stats.num_objects_manifest = oi.has_manifest();
  if (!oi.soid.is_snap()) {
    stats.num_bytes = oi.size;
    return stats;
  }
  stats.num_object_clones = 1;
  // A clone that the snap set does not know is for scrub to report.
  if (obc.ssc && obc.ssc->snapset.clone_size.contains(oi.soid.snap) &&
      obc.ssc->snapset.clone_overlap.contains(oi.soid.snap)) {
    stats.num_bytes = obc.ssc->snapset.get_clone_bytes(oi.soid.snap);
  }
  return stats;
}

void PGRecovery::apply_backfill_stats(
  const hobject_t& soid,
  const object_stat_sum_t& delta_stats)
{
  if (!backfill_state) {
    return;
  }
  if (auto it = backfill_pushes.find(soid);
      it != backfill_pushes.end() && it->second.stats) {
    // The push is over, but backfill_state has not been told yet.
    it->second.stats->add(delta_stats);
  }
  backfill_state->apply_stats(soid, delta_stats);
}

void PGRecovery::on_global_recover (
  const hobject_t& soid,
  const object_stat_sum_t& stat_diff,
  const bool is_delete)
{
  LOG_PREFIX(PGRecovery::on_global_recover);
  DEBUGDPP("{}", *pg->get_dpp(), soid);

  // Increment num_objects_repaired if this is a repair operation
  object_stat_sum_t adjusted_stat_diff = stat_diff;
  if (pg->get_peering_state().is_repair()) {
    adjusted_stat_diff.num_objects_repaired++;
  }

  pg->get_peering_state().object_recovered(soid, adjusted_stat_diff);
  pg->publish_stats_to_osd();
  auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
  if (auto it = backfill_pushes.find(soid); it != backfill_pushes.end()) {
    // Client writes are still locked out, so this is what has been pushed.
    it->second.stats = is_delete
      ? object_stat_sum_t{} : get_object_stats(*recovery_waiter.obc);
  }
  if (!is_delete)
    recovery_waiter.obc->drop_recovery_read();
  recovery_waiter.set_recovered();
  pg->get_recovery_backend()->remove_recovering(soid);
  pg->get_recovery_backend()->found_and_remove(soid);
  // only starts if that was the repair of an object of a clean PG
  pg->kick_snap_trim("object recovered");
}

void PGRecovery::on_failed_recover(
  const set<pg_shard_t>& from,
  const hobject_t& soid,
  const eversion_t& v)
{
  for (auto pg_shard : from) {
    if (pg_shard != pg->get_pg_whoami()) {
      pg->get_peering_state().force_object_missing(pg_shard, soid, v);
    }
  }
}

void PGRecovery::abandon_recovery(
  const hobject_t& soid,
  const RecoveryBackend::WaitForObjectRecovery* attempt)
{
  LOG_PREFIX(PGRecovery::abandon_recovery);
  auto* recovery_backend = pg->get_recovery_backend();
  if (!recovery_backend->is_recovering(soid)) {
    return;
  }
  RecoveryBackend::WaitForObjectRecoveryRef waiter =
    &recovery_backend->get_recovering(soid);
  if (attempt && attempt != waiter.get()) {
    DEBUGDPP("{} is being recovered again", *pg->get_dpp(), soid);
    return;
  }
  DEBUGDPP("{}", *pg->get_dpp(), soid);
  if (waiter->obc) {
    // A pull sets the obc with its first answer. The recovery read begins
    // later, when all of the object is there.
    if (waiter->obc->has_recovery_read()) {
      waiter->obc->drop_recovery_read();
    }
    waiter->obc.reset();
  }
  waiter->drop_clone_locks();
  recovery_backend->remove_recovering(soid);
  waiter->set_recovered();
  // start over from the oldest missing object, or this one is not tried again
  pg->get_peering_state().set_last_requested(0);
}

void PGRecovery::on_failed_pull(
  const set<pg_shard_t>& from,
  const hobject_t& soid,
  const eversion_t& v)
{
  LOG_PREFIX(PGRecovery::on_failed_pull);
  auto& peering_state = pg->get_peering_state();
  abandon_recovery(soid);
  for (auto pg_shard : from) {
    // The primary itself can be one of them. A stray that went down since it
    // failed has been forgotten already.
    if (pg_shard != pg->get_pg_whoami() &&
        !peering_state.has_peer_info(pg_shard)) {
      continue;
    }
    if (!peering_state.get_peer_missing(pg_shard).is_missing(soid)) {
      peering_state.force_object_missing(pg_shard, soid, v);
    }
  }
  ERRORDPP("{} v {} from shards {}, reps on {}, unfound? {}",
           *pg->get_dpp(), soid, v, from,
           peering_state.get_missing_loc().get_locations(soid),
           peering_state.get_missing_loc().is_unfound(soid));
}

void PGRecovery::on_peer_recover(
  pg_shard_t peer,
  const hobject_t &oid,
  const ObjectRecoveryInfo &recovery_info)
{
  LOG_PREFIX(PGRecovery::on_peer_recover);
  DEBUGDPP("{}, {} on {}", *pg->get_dpp(), oid, recovery_info.version, peer);
  pg->get_peering_state().on_peer_recover(peer, oid, recovery_info.version);

  // Note: num_objects_repaired is incremented in on_global_recover()
  // to avoid counting the same object multiple times (once per peer)
}

void PGRecovery::_committed_pushed_object(epoch_t epoch,
			      eversion_t last_complete)
{
  LOG_PREFIX(PGRecovery::_committed_pushed_object);
  if (!pg->has_reset_since(epoch)) {
    pg->get_peering_state().recovery_committed_to(last_complete);
  } else {
    DEBUGDPP("pg has changed, not touching last_complete_ondisk", *pg->get_dpp());
  }
}

PGRecovery::interruptible_future<>
PGRecovery::do_request_replica_scan(
  pg_shard_t target,
  hobject_t begin,
  hobject_t end)
{
  LOG_PREFIX(PGRecovery::do_request_replica_scan);
  DEBUGDPP("target.osd={}", *pg->get_dpp(), target.osd);
  try {
    auto releaser = co_await get_backfill_throttle();
    if (!backfill_state || backfill_state->is_suspended()) {
      DEBUGDPP("backfill has ended or is suspended, not scanning osd.{}",
               *pg->get_dpp(), target.osd);
      co_return;
    }
    replica_scan_throttle_releasers.erase(target);
    replica_scan_throttle_releasers.emplace(target, std::move(releaser));
    std::ignore = pg->get_shard_services().send_to_osd(
      target.osd,
      crimson::make_message<MOSDPGScan>(
        MOSDPGScan::OP_SCAN_GET_DIGEST,
        pg->get_pg_whoami(),
        pg->get_osdmap_epoch(),
        pg->get_last_peering_reset(),
        spg_t(pg->get_pgid().pgid, target.shard),
        begin,
        end),
      pg->get_osdmap_epoch());
  } catch (const crimson::common::interruption& e) {
    DEBUGDPP("replica scan interrupted: {}", *pg->get_dpp(), e.what());
    co_return;
  } catch (...) {
    ceph_abort_msg(fmt::format(
      "got unexpected exception on backfill's replica scan for {}: {}",
      pg->get_pgid(), std::current_exception()));
  }
}

void PGRecovery::request_replica_scan(
  const pg_shard_t& target,
  const hobject_t& begin,
  const hobject_t& end)
{
  std::ignore = do_request_replica_scan(target, begin, end);
}

PGRecovery::interruptible_future<>
PGRecovery::do_request_primary_scan(hobject_t begin)
{
  LOG_PREFIX(PGRecovery::do_request_primary_scan);
  DEBUGDPP("begin {}", *pg->get_dpp(), begin);
  using crimson::common::local_conf;
  try {
    auto releaser = co_await get_backfill_throttle();
    auto bi = co_await pg->get_recovery_backend()->scan_for_backfill_primary(
      begin,
      local_conf()->osd_backfill_scan_min,
      local_conf()->osd_backfill_scan_max,
      pg->get_peering_state().get_backfill_targets());
    if (!backfill_state) {
      // Backfill may finish (and tear down backfill_state) while this
      // coroutine is suspended in scan_for_backfill_primary().
      DEBUGDPP("primary scan result discarded, backfill finished",
               *pg->get_dpp());
      co_return;
    }
    using BackfillState = crimson::osd::BackfillState;
    backfill_state->process_event(
      BackfillState::PrimaryScanned{ std::move(bi) }.intrusive_from_this());
    // releaser destroyed here as the coroutine frame unwinds
  } catch (const crimson::common::interruption& e) {
    DEBUGDPP("primary scan interrupted: {}", *pg->get_dpp(), e.what());
    co_return;
  } catch (...) {
    ceph_abort_msg(fmt::format(
      "got unexpected exception on backfill's primary scan for {}: {}",
      pg->get_pgid(), std::current_exception()));
  }
}

void PGRecovery::request_primary_scan(
  const hobject_t& begin)
{
  std::ignore = do_request_primary_scan(begin);
}

PGRecovery::interruptible_future<OperationThrottler::ThrottleReleaser>
PGRecovery::get_backfill_throttle()
{
  // The retry reservation belongs to the next backfill operation. Transfer
  // it to a scan rather than waiting for another slot while holding this one.
  if (auto reserved = std::exchange(budget_retry_releaser, std::nullopt)) {
    return interruptor::make_ready_future<OperationThrottler::ThrottleReleaser>(
      std::move(*reserved));
  }
  return interruptor::make_interruptible(
    pg->get_shard_services().get_throttle(
      backfill_throttle_params,
      crimson::osd::scheduler::throttle_level_t::recovery));
}

PGRecovery::interruptible_future<>
PGRecovery::recover_object_with_throttle(
  hobject_t soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::recover_object_with_throttle);
  DEBUGDPP("{} {}", *pg->get_dpp(), soid, need);
  auto releaser = co_await get_backfill_throttle();
  DEBUGDPP("got throttle: {} {}", *pg->get_dpp(), soid, need);
  co_await pg->get_recovery_backend()->recover_object(soid, need);
}

PGRecovery::interruptible_future<>
PGRecovery::recover_delete_with_throttle(
  hobject_t soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::recover_delete_with_throttle);
  DEBUGDPP("{} {}", *pg->get_dpp(), soid, need);
  auto releaser = co_await get_backfill_throttle();
  DEBUGDPP("got throttle: {} {}", *pg->get_dpp(), soid, need);
  // Nobody can have created the object again while we waited: our caller has
  // marked it as recovering, and client requests wait for that.
  co_await pg->get_recovery_backend()->recover_delete(soid, need);
}

void PGRecovery::enqueue_push(
  const hobject_t& obj,
  const eversion_t& v,
  const std::vector<pg_shard_t> &peers)
{
  LOG_PREFIX(PGRecovery::enqueue_push);
  DEBUGDPP("obj={} v={} peers={}", *pg->get_dpp(), obj, v, peers);
  auto &peering_state = pg->get_peering_state();
  std::vector<pg_shard_t> not_missing;
  for (const auto& peer : peers) {
    if (!peering_state.get_peer_missing(peer).is_missing(obj)) {
      not_missing.push_back(peer);
    }
  }
  peering_state.prepare_backfill_for_missing(obj, v, not_missing);

  auto [it, added] = backfill_pushes.try_emplace(obj);
  auto& push = it->second;
  push.version = std::max(push.version, v);
  push.peers.insert(peers.begin(), peers.end());
  if (added || std::exchange(push.on_hold, false)) {
    // marks the object as recovering before it waits for anything
    std::ignore = push_for_backfill(obj);
  }
}

PGRecovery::interruptible_future<>
PGRecovery::push_for_backfill(hobject_t obj)
{
  LOG_PREFIX(PGRecovery::push_for_backfill);
  using BackfillState = crimson::osd::BackfillState;
  auto &peering_state = pg->get_peering_state();
  auto &missing_loc = peering_state.get_missing_loc();
  auto *recovery_backend = pg->get_recovery_backend();
  object_stat_sum_t stats;
  try {
    while (true) {
      auto it = backfill_pushes.find(obj);
      if (it == backfill_pushes.end()) {
        DEBUGDPP("{}: backfill has been reset", *pg->get_dpp(), obj);
        co_return;
      }
      hobject_t soid = obj;
      eversion_t need = it->second.version;
      if (obj.is_snap() && !missing_loc.is_deleted(obj) &&
          peering_state.get_pg_log().get_missing().is_missing(obj.get_head())) {
        // the snaps of a clone come from the snap set of its head
        soid = obj.get_head();
      }
      missing_loc.needs_recovery(soid, &need);
      if (missing_loc.is_unfound(soid)) {
        // Keep the push. As long as the state machine is not told that the
        // object has been pushed, last_backfill does not move past it.
        WARNDPP("{} is unfound, backfill cannot push {}",
                *pg->get_dpp(), soid, obj);
        it->second.on_hold = true;
        co_await static_cast<crimson::osd::PG*>(pg)->find_unfound(
          pg->get_osdmap_epoch());
        // another push_for_backfill() may be at work for obj by now
        co_return;
      }

      auto [recovering, added] = recovery_backend->add_recovering(soid);
      if (added) {
        RecoveryBackend::WaitForObjectRecoveryRef attempt = &recovering;
        // get_backfill_throttle() transfers any retry reservation to this
        // push. Releasing it here would make the same work acquire and pay
        // for QoS twice.
        auto fut = missing_loc.is_deleted(soid)
          ? recover_delete_with_throttle(soid, need)
          : recover_object_with_throttle(soid, need);
        co_await std::move(fut).handle_exception_interruptible(
          [FNAME, this, soid, attempt] (std::exception_ptr e) {
          ERRORDPP("push of {} failed: {}", *pg->get_dpp(), soid, e);
          abandon_recovery(soid, attempt.get());
          return seastar::make_ready_future<>();
        });
      } else {
        // the recovery that is running has a slot of its own
        budget_retry_releaser.reset();
        co_await interruptor::make_interruptible(
          recovering.wait_for_recovered());
      }

      if (backfill_state && backfill_state->is_triggered()) {
        // Nothing had to wait, so the state machine is still handling the
        // event that led here. It must not get another one before it is done.
        co_await interruptor::make_interruptible(seastar::yield());
      }
      it = backfill_pushes.find(obj);
      if (!backfill_state || it == backfill_pushes.end()) {
        DEBUGDPP("{}: backfill has been reset", *pg->get_dpp(), obj);
        co_return;
      }
      // A recovery can end without success, and the peers then still miss the
      // object.
      if (std::none_of(
            it->second.peers.begin(), it->second.peers.end(),
            [&peering_state, &obj](const auto& peer) {
            return peering_state.get_peer_missing(peer).is_missing(obj);
          })) {
        stats = it->second.stats.value_or(object_stat_sum_t{});
        backfill_pushes.erase(it);
        break;
      }
      DEBUGDPP("{} has not been pushed yet, trying again",
               *pg->get_dpp(), obj);
      co_await interruptor::make_interruptible(seastar::yield());
    }
    DEBUGDPP("{} pushed", *pg->get_dpp(), obj);
    backfill_state->process_event(
      BackfillState::ObjectPushed(
        std::move(obj), stats).intrusive_from_this());
  } catch (const crimson::common::interruption& e) {
    DEBUGDPP("push of {} interrupted: {}", *pg->get_dpp(), obj, e.what());
  } catch (...) {
    ceph_abort_msg(fmt::format(
      "got unexpected exception on backfill's push of {} for {}: {}",
      obj, pg->get_pgid(), std::current_exception()));
  }
}

bool PGRecovery::enqueue_drop(
  const pg_shard_t& target,
  const hobject_t& obj,
  const eversion_t& v)
{
  LOG_PREFIX(PGRecovery::update_peers_last_backfill);
  DEBUGDPP("obj={} v={} target={}", *pg->get_dpp(), obj, v, target);
  // release the budget_retry_releaser now that we're dispatching work
  // (same as enqueue_push) -- slot was held to guarantee Enqueuing
  // found budget available, drops don't need their own throttle slot
  budget_retry_releaser.reset();
  // The list of the target was checked for this when it came. But we can have
  // scanned our objects again since.
  if (pg->get_recovery_backend()->is_listed_without_key(obj)) {
    WARNDPP("not removing {} from osd.{}, it has lost its key here",
            *pg->get_dpp(), obj, target);
    return false;
  }
  // allocate a pair if target is seen for the first time
  auto& req = backfill_drop_requests[target];
  if (!req) {
    req = crimson::make_message<MOSDPGBackfillRemove>(
      spg_t(pg->get_pgid().pgid, target.shard), pg->get_osdmap_epoch());
  }
  req->ls.emplace_back(obj, v);
  return true;
}

void PGRecovery::maybe_flush()
{
  for (auto& [target, req] : backfill_drop_requests) {
    std::ignore = pg->get_shard_services().send_to_osd(
      target.osd,
      std::move(req),
      pg->get_osdmap_epoch());
  }
  backfill_drop_requests.clear();
}

void PGRecovery::update_peers_last_backfill(
  const hobject_t& new_last_backfill)
{
  LOG_PREFIX(PGRecovery::update_peers_last_backfill);
  DEBUGDPP("new_last_backfill={}", *pg->get_dpp(), new_last_backfill);
  // If new_last_backfill == MAX, then we will send OP_BACKFILL_FINISH to
  // all the backfill targets.  Otherwise, we will move last_backfill up on
  // those targets need it and send OP_BACKFILL_PROGRESS to them.
  for (const auto& bt : pg->get_peering_state().get_backfill_targets()) {
    if (const pg_info_t& pinfo = pg->get_peering_state().get_peer_info(bt);
        new_last_backfill > pinfo.last_backfill) {
      pg->get_peering_state().update_peer_last_backfill(bt, new_last_backfill);
      auto m = crimson::make_message<MOSDPGBackfill>(
        pinfo.last_backfill.is_max() ? MOSDPGBackfill::OP_BACKFILL_FINISH
                                     : MOSDPGBackfill::OP_BACKFILL_PROGRESS,
        pg->get_osdmap_epoch(),
        pg->get_last_peering_reset(),
        spg_t(pg->get_pgid().pgid, bt.shard));
      // Use default priority here, must match sub_op priority
      // TODO: if pinfo.last_backfill.is_max(), then
      //       start_recovery_op(hobject_t::get_max());
      m->last_backfill = pinfo.last_backfill;
      m->stats = pinfo.stats;
      std::ignore = pg->get_shard_services().send_to_osd(
        bt.osd, std::move(m), pg->get_osdmap_epoch());
      DEBUGDPP("peer {} num_objects now {} / {}",
               *pg->get_dpp(),
               bt,
               pinfo.stats.stats.sum.num_objects,
               pg->get_info().stats.stats.sum.num_objects);
    }
  }
}

bool PGRecovery::budget_available() const
{
  // the slot held by budget_retry_releaser is the budget for the operation
  // being enqueued
  if (budget_retry_releaser.has_value()) {
    return true;
  }
  auto &ss = pg->get_shard_services();
  return ss.throttle_available(
    crimson::osd::scheduler::throttle_level_t::recovery);
}

PGRecovery::interruptible_future<>
PGRecovery::do_request_budget_retry()
{
  LOG_PREFIX(PGRecovery::do_request_budget_retry);
  DEBUGDPP("budget unavailable with nothing in flight, "
           "waiting for throttle slot", *pg->get_dpp());
  auto releaser = co_await get_backfill_throttle();
  budget_retry_in_flight = false;
  if (!backfill_state) {
    DEBUGDPP("backfill_state is null, skipping BudgetAvailable "
             "(pg cleaned or interval changed)", *pg->get_dpp());
    co_return;
  }
  // hold the releaser so the slot stays acquired until Enqueuing
  budget_retry_releaser.emplace(std::move(releaser));
  if (backfill_state->is_triggered()) {
    backfill_state->post_event(
      BackfillState::BudgetAvailable{}.intrusive_from_this());
  } else {
    backfill_state->process_event(
      BackfillState::BudgetAvailable{}.intrusive_from_this());
    if (backfill_state && backfill_state->is_suspended()) {
      // nothing is enqueued until backfill is resumed, which may be never
      budget_retry_releaser.reset();
    }
  }
}

void PGRecovery::request_budget_retry()
{
  LOG_PREFIX(PGRecovery::request_budget_retry);
  if (budget_retry_in_flight) {
    DEBUGDPP("budget retry already in flight, skipping", *pg->get_dpp());
    return;
  }
  budget_retry_in_flight = true;
  std::ignore = do_request_budget_retry();
}

void PGRecovery::reset_backfill_state()
{
  replica_scan_throttle_releasers.clear();
  budget_retry_releaser.reset();
  budget_retry_in_flight = false;
  backfill_pushes.clear();
  backfill_state.reset();
}

void PGRecovery::on_pg_clean()
{
  reset_backfill_state();
}

void PGRecovery::cancel_backfill()
{
  LOG_PREFIX(PGRecovery::cancel_backfill);
  DEBUGDPP("cancelling backfill state on interval change", *pg->get_dpp());
  reset_backfill_state();
}

// PGListener wrapper to PG::start_peering_event_operation
template <typename T>
void PGRecovery::start_peering_event_operation_listener(T &&evt, float delay) {
  (void) pg->schedule_event_after(PGPeeringEventRef(
    std::make_shared<PGPeeringEvent>(
      pg->get_osdmap_epoch(),
      pg->get_osdmap_epoch(),
      std::forward<T>(evt))), delay);
}

void PGRecovery::backfilled()
{
  LOG_PREFIX(PGRecovery::backfilled);
  DEBUGDPP("", *pg->get_dpp());
  start_peering_event_operation_listener(PeeringState::Backfilled());
}

void PGRecovery::request_backfill()
{
  LOG_PREFIX(PGRecovery::request_backfill);
  DEBUGDPP("", *pg->get_dpp());
  start_peering_event_operation_listener(PeeringState::RequestBackfill());
}


void PGRecovery::all_replicas_recovered()
{
  LOG_PREFIX(PGRecovery::all_replicas_recovered);
  DEBUGDPP("posting AllReplicasRecovered event", *pg->get_dpp());
  start_peering_event_operation_listener(PeeringState::AllReplicasRecovered());

}

void PGRecovery::backfill_suspended()
{
  LOG_PREFIX(PGRecovery::backfill_suspended);
  if (!backfill_state || backfill_state->is_suspended()) {
    DEBUGDPP("on hold already", *pg->get_dpp());
    return;
  }
  DEBUGDPP("", *pg->get_dpp());
  using BackfillState = crimson::osd::BackfillState;
  backfill_state->process_event(
    BackfillState::SuspendBackfill{}.intrusive_from_this());
  // a target that is too full does not answer its scan request
  replica_scan_throttle_releasers.clear();
}

void PGRecovery::dispatch_backfill_event(
  boost::intrusive_ptr<const boost::statechart::event_base> evt)
{
  LOG_PREFIX(PGRecovery::dispatch_backfill_event);
  DEBUGDPP("", *pg->get_dpp());
  if (!backfill_state) {
    DEBUGDPP("backfill has ended", *pg->get_dpp());
    return;
  }
  if (auto* scanned =
        dynamic_cast<const BackfillState::ReplicaScanned*>(evt.get())) {
    replica_scan_throttle_releasers.erase(scanned->from);
  }
  backfill_state->process_event(evt);
  // TODO: Do we need to worry about cases in which the pg has
  //       been through both backfill cancellations and backfill
  //       restarts between the sendings and replies of
  //       ReplicaScan/ObjectPush requests? Seems classic OSDs
  //       doesn't handle these cases.
}

void PGRecovery::on_activate_complete()
{
  LOG_PREFIX(PGRecovery::on_activate_complete);
  DEBUGDPP("backfill_state={}", *pg->get_dpp(), fmt::ptr(backfill_state.get()));
  replica_scan_throttle_releasers.clear();
  budget_retry_releaser.reset();
  budget_retry_in_flight = false;
  backfill_pushes.clear();
  backfill_state.reset();
}

void PGRecovery::on_backfill_reserved()
{
  LOG_PREFIX(PGRecovery::on_backfill_reserved);
  ceph_assert(pg->get_peering_state().is_backfilling());
  if (is_backfill_on_hold() && pg->get_peering_state().needs_backfill()) {
    // The PG stays backfilling and keeps its reservations, see
    // on_active_actmap()
    DEBUGDPP("on hold because of an osdmap flag", *pg->get_dpp());
    return;
  }
  DEBUGDPP("", *pg->get_dpp());
  // let's be lazy with creating the backfill stuff
  using BackfillState = crimson::osd::BackfillState;
  if (!backfill_state) {
    // PIMP and depedency injection for the sake of unittestability.
    // I'm not afraid about the performance here.
    backfill_state = std::make_unique<BackfillState>(
      *this,
      std::make_unique<crimson::osd::PeeringFacade>(pg->get_peering_state()),
      std::make_unique<crimson::osd::PGFacade>(
        *static_cast<crimson::osd::PG*>(pg)));
  }
  // it may be we either start a completely new backfill (first
  // event since last on_activate_complete()) or to resume already
  // (but stopped one).
  backfill_state->process_event(
    BackfillState::Triggered{}.intrusive_from_this());

  // the pushes that stopped at an unfound object, which made us suspend
  std::vector<hobject_t> held;
  for (auto& [obj, push] : backfill_pushes) {
    if (std::exchange(push.on_hold, false)) {
      held.push_back(obj);
    }
  }
  for (const auto& obj : held) {
    std::ignore = push_for_backfill(obj);
  }
}

hobject_t PGRecovery::get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version)
{
  return pg->get_recovery_backend()->get_temp_recovery_object(
    target,
    version);
}

void PGRecovery::on_pool_migration_source_suspended()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_source_suspended);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

void PGRecovery::on_pool_migration_source_reserved()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_source_reserved);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

void PGRecovery::on_pool_migration_target_suspended(bool toofull)
{
  LOG_PREFIX(PGRecovery::on_pool_migration_target_suspended);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

void PGRecovery::on_pool_migration_target_reserved()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_target_reserved);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

} // namespace crimson::osd
