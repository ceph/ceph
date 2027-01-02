// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "pg.h"

#include <algorithm>
#include <functional>

#include <boost/range/adaptor/filtered.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <boost/range/algorithm/max_element.hpp>
#include <boost/range/numeric.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>

#include <seastar/util/defer.hh>

#include "include/utime_fmt.h"

#include "common/hobject.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"

#include "osd/OSDMap.h"
#include "osd/PGLogTrimmer.h"
#include "osd/osd_types_fmt.h"

#include "os/Transaction.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/pg_meta.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/osd_operations/osdop_params.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operations/background_recovery.h"
#include "crimson/osd/osd_operations/snaptrim_event.h"
#include "crimson/osd/pg_recovery.h"
#include "crimson/osd/replicated_recovery_backend.h"
#include "crimson/osd/watch.h"
#include "osd/scrubber_common.h"

using std::ostream;
using std::set;
using std::string;
using std::vector;

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace std::chrono {
std::ostream& operator<<(std::ostream& out, const signedspan& d)
{
  auto s = std::chrono::duration_cast<std::chrono::seconds>(d).count();
  auto ns = std::abs((d % 1s).count());
  fmt::print(out, "{}{}s", s, ns ? fmt::format(".{:0>9}", ns) : "");
  return out;
}
}

namespace crimson::osd {

using crimson::common::local_conf;

PG::PG(
  spg_t pgid,
  pg_shard_t pg_shard,
  store_index_t store_index,
  crimson::os::CollectionRef coll_ref,
  pg_pool_t&& pool,
  std::string&& name,
  cached_map_t osdmap,
  ShardServices &shard_services,
  ec_profile_t profile)
  : pgid{pgid},
    pg_whoami{pg_shard},
    coll_ref{coll_ref},
    store_index{store_index},
    pgmeta_oid{pgid.make_pgmeta_oid()},
    osdmap_gate("PG::osdmap_gate"),
    shard_services{shard_services},
    backend(
      PGBackend::create(
	pgid.pgid,
	pg_shard,
	pool,
        *this,
	coll_ref,
	shard_services,
	profile,
	*this,
	*this)),
    recovery_backend(
       RecoveryBackend::create(
	pool,
	*this,
        shard_services,
        coll_ref,
        backend.get())),
    recovery_handler(
      std::make_unique<PGRecovery>(this)),
    peering_state(
      shard_services.get_cct(),
      pg_shard,
      pgid,
      PGPool(
	osdmap,
	pgid.pool(),
	pool,
	name),
      osdmap,
      PG_FEATURE_CRIMSON_ALL,
      this,
      this),
    scrubber(*this),
    obc_registry{
      local_conf()},
    obc_loader{
      obc_registry,
      *backend.get(),
      *this,
      [this](ObjectContextRef &obc) { populate_obc_watchers(obc); }},
    osdriver(
      shard_services.get_store(store_index),
      coll_ref,
      pgid.make_snapmapper_oid()),
    snap_mapper(
      this->shard_services.get_cct(),
      &osdriver,
      pgid.ps(),
      pgid.get_split_bits(pool.get_pg_num()),
      pgid.pool(),
      pgid.shard),
    wait_for_active_blocker(this)
{
  scrubber.initiate();
  // MissingLoc takes ownership of the predicates.
  peering_state.set_backend_predicates(
    backend->get_is_readable_predicate(),
    backend->get_is_recoverable_predicate());
  osdmap_gate.got_map(osdmap->get_epoch());
}

PG::~PG() {}

void PG::check_blocklisted_watchers()
{
  logger().debug("{}", __func__);
  obc_registry.for_each([this](ObjectContextRef obc) {
    assert(obc);
    for (const auto& [key, watch] : obc->watchers) {
      assert(watch->get_pg() == this);
      const auto& ea = watch->get_peer_addr();
      logger().debug("watch: Found {} cookie {}. Checking entity_add_t {}",
                     watch->get_entity(), watch->get_cookie(), ea);
      if (get_osdmap()->is_blocklisted(ea)) {
        logger().info("watch: Found blocklisted watcher for {}", ea);
        watch->do_watch_timeout();
      }
    }
  });
}

bool PG::try_flush_or_schedule_async() {
  logger().debug("PG::try_flush_or_schedule_async: flush ...");
  (void)crimson::os::with_store_do_transaction(
    shard_services.get_store(store_index),
    coll_ref, ceph::os::Transaction{}
  ).then(
    [this, epoch=get_osdmap_epoch()]() {
    return shard_services.start_operation<LocalPeeringEvent>(
	this,
	pg_whoami,
	pgid,
	epoch,
	epoch,
	PeeringState::IntervalFlush());
    });
  return false;
}

void PG::publish_stats_to_osd()
{
  LOG_PREFIX(PG::publish_stats_to_osd);
  stats_publish_dirty = false;
  last_stats_publish = seastar::lowres_clock::now();
  if (!is_primary())
    return;

  peering_state.update_stats_wo_resched(
    [this](pg_history_t& hist,
           pg_stat_t& info) mutable -> void {
      info.scrub_sched_status = scrubber.get_schedule();
    });

  const bool was_dirty = peering_state.debug_has_dirty_state();
  if (auto new_pg_stats = peering_state.prepare_stats_for_publish(
        pg_stats,
        object_stat_collection_t());
      new_pg_stats.has_value()) {
    pg_stats = std::move(new_pg_stats);
  }

  if (was_dirty || !peering_state.debug_has_dirty_state()) {
    return;
  }

  if (peering_state.is_dispatching_peering_event()) {
    // The peering-event dispatch currently in progress
    // (do_peering_event()/handle_advance_map()/handle_activate_map())
    // flushes dirty state into its PeeringCtx transaction, which
    // complete_rctx() submits.  A brand-new PG's collection-creation
    // transaction may still be pending in that rctx, so a standalone
    // transaction here could reach the store before it.
    DEBUGDPP("deferring a new vulnerability/rebuild latch transition "
             "to the current peering event dispatch's write_if_dirty()",
             *this);
    return;
  }

  // Not every caller has a transaction in flight to carry this write
  // (e.g. an op completion callback), so write it now.
  DEBUGDPP("forcing an immediate write for a new vulnerability/rebuild "
           "latch transition", *this);
  ceph::os::Transaction t;
  peering_state.write_if_dirty(t);
  if (!t.empty()) {
    (void) crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref,
      std::move(t));
  }
}

void PG::clear_publish_stats()
{
  pg_stats.reset();
  stats_publish_dirty = false;
}

std::optional<pg_stat_t> PG::get_stats()
{
  if (stats_publish_dirty && pg_stats.has_value()) {
    publish_stats_to_osd();
  }
  return pg_stats;
}

void PG::apply_stats(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats)
{
  peering_state.apply_op_stats(soid, delta_stats);
  scrubber.handle_op_stats(soid, delta_stats);
  if (is_primary()) {
    stats_publish_dirty = true;
    if (!pg_stats.has_value() ||
        seastar::lowres_clock::now() - last_stats_publish >=
          std::chrono::milliseconds(500)) {
      publish_stats_to_osd();
    }
  }
}

void PG::queue_check_readable(epoch_t last_peering_reset, ceph::timespan delay)
{
  // handle the peering event in the background
  logger().debug(
    "{}: PG::queue_check_readable lpr: {}, delay: {}",
    *this, last_peering_reset, delay);
  check_readable_timer.cancel();
  check_readable_timer.set_callback([last_peering_reset, this] {
    logger().debug(
      "{}: PG::queue_check_readable callback lpr: {}",
      *this, last_peering_reset);
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      last_peering_reset,
      last_peering_reset,
      PeeringState::CheckReadable{});
    });
  check_readable_timer.arm(
    std::chrono::duration_cast<seastar::lowres_clock::duration>(delay));
}

PG::interruptible_future<> PG::find_unfound(epoch_t epoch_started)
{
  if (!have_unfound()) {
    return interruptor::now();
  }
  PeeringCtx rctx;
  if (!peering_state.discover_all_missing(rctx)) {
    if (peering_state.state_test(PG_STATE_BACKFILLING)) {
      logger().debug(
        "{} {} no luck, giving up on this pg for now (in backfill)",
        *this, __func__);
      std::ignore = get_shard_services().start_operation<LocalPeeringEvent>(
        this,
        get_pg_whoami(),
        get_pgid(),
        epoch_started,
        epoch_started,
        PeeringState::UnfoundBackfill());
    } else if (peering_state.state_test(PG_STATE_RECOVERING)) {
      logger().debug(
        "{} {} no luck, giving up on this pg for now (in recovery)",
        *this, __func__);
      std::ignore = get_shard_services().start_operation<LocalPeeringEvent>(
        this,
        get_pg_whoami(),
        get_pgid(),
        epoch_started,
        epoch_started,
        PeeringState::UnfoundRecovery());
    }
  }
  return get_shard_services().dispatch_context(store_index, get_collection_ref(), std::move(rctx));
}

void PG::recheck_readable()
{
  bool changed = false;
  const auto mnow = shard_services.get_mnow();
  if (peering_state.state_test(PG_STATE_WAIT)) {
    auto prior_readable_until_ub = peering_state.get_prior_readable_until_ub();
    if (mnow < prior_readable_until_ub) {
      logger().info(
	"{}: {} will wait (mnow {} < prior_readable_until_ub {})",
	*this, __func__, mnow, prior_readable_until_ub);
      queue_check_readable(
	peering_state.get_last_peering_reset(),
	prior_readable_until_ub - mnow);
    } else {
      logger().info(
	"{}:{} no longer wait (mnow {} >= prior_readable_until_ub {})",
	*this, __func__, mnow, prior_readable_until_ub);
      peering_state.state_clear(PG_STATE_WAIT);
      peering_state.clear_prior_readable_until_ub();
      changed = true;
    }
  }
  if (peering_state.state_test(PG_STATE_LAGGY)) {
    auto readable_until = peering_state.get_readable_until();
    if (readable_until == readable_until.zero()) {
      logger().info(
	"{}:{} still laggy (mnow {}, readable_until zero)",
	*this, __func__, mnow);
    } else if (mnow >= readable_until) {
      logger().info(
	"{}:{} still laggy (mnow {} >= readable_until {})",
	*this, __func__, mnow, readable_until);
    } else {
      logger().info(
	"{}:{} no longer laggy (mnow {} < readable_until {})",
	*this, __func__, mnow, readable_until);
      peering_state.state_clear(PG_STATE_LAGGY);
      changed = true;
    }
  }
  if (changed) {
    publish_stats_to_osd();
    if (!peering_state.state_test(PG_STATE_WAIT) &&
	!peering_state.state_test(PG_STATE_LAGGY)) {
      // TODO: requeue ops waiting for readable
    }
  }
}

unsigned PG::get_target_pg_log_entries() const
{
  const unsigned local_num_pgs = shard_services.get_num_local_pgs();
  const unsigned local_target =
    local_conf()->osd_target_pg_log_entries_per_osd /
    seastar::this_smp_shard_count();
  const unsigned min_pg_log_entries =
    local_conf()->osd_min_pg_log_entries;
  if (local_num_pgs > 0 && local_target > 0) {
    // target an even spread of our budgeted log entries across all
    // PGs.  note that while we only get to control the entry count
    // for primary PGs, we'll normally be responsible for a mix of
    // primary and replica PGs (for the same pool(s) even), so this
    // will work out.
    const unsigned max_pg_log_entries =
      local_conf()->osd_max_pg_log_entries;
    return std::clamp(local_target / local_num_pgs,
		      min_pg_log_entries,
		      max_pg_log_entries);
  } else {
    // fall back to a per-pg value.
    return min_pg_log_entries;
  }
}

void PG::on_removal(ceph::os::Transaction &t) {
  ceph_assert(log_entry_update_waiting_on.empty());
  t.register_on_commit(
    new LambdaContext(
      [this](int r) {
      ceph_assert(r == 0);
      (void)shard_services.start_operation<LocalPeeringEvent>(
        this, pg_whoami, pgid, float(0.001), get_osdmap_epoch(),
        get_osdmap_epoch(), PeeringState::DeleteSome());
  }));
}

void PG::clear_log_entry_maps()
{
  log_entry_update_waiting_on.clear();
}

void PG::on_local_recover(
  const hobject_t &oid,
  const ObjectRecoveryInfo &recovery_info,
  ObjectContextRef obc,
  bool is_delete,
  ceph::os::Transaction *t)
{
  // Only the EC recovery backend gets here; its handle_push() waits for this
  // before it commits *t. See: https://tracker.ceph.com/issues/84440
  static_cast<ECRecoveryBackend&>(*recovery_backend).add_local_recover(
    get_recovery_handler()->on_local_recover(
      oid, recovery_info, is_delete, *t));
}

void PG::on_activate(interval_set<snapid_t> snaps)
{
  logger().debug("{}: {} snaps={}", *this, __func__, snaps);
  snap_trimq = std::move(snaps);
  snap_trimq_repeat.clear();
  projected_last_update = peering_state.get_info().last_update;
}

void PG::on_replica_activate()
{
  logger().debug("{}: {}", *this, __func__);
  scrubber.on_replica_activate();
}

void PG::on_activate_complete(HBHandle *handle)
{
  /* Confusingly, on_activate_complete is invoked when the primary and replicas
   * have recorded the current interval.  At that point, the PG may either become
   * ACTIVE or PEERED, depending on whether the acting set is eligible for client
   * IO.  The ops waiting on wait_for_active_blocker check which it is. */
  if (peering_state.is_active()) {
    wait_for_active_blocker.unblock();
    // as the classic OSD: the clients send their ops again
    release_pg_backoffs();
  } else {
    // only peered: as the classic OSD (requeueing its ops waiting for the
    // PG to peer), the ops waiting check again whether to back off, and
    // wait again otherwise
    wait_for_active_blocker.unblock();
  }

  if (peering_state.needs_recovery()) {
    logger().info("{}: requesting recovery",
                  __func__);
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::DoRecovery{});
  } else if (peering_state.needs_backfill()) {
    logger().info("{}: requesting backfill",
                  __func__);
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::RequestBackfill{});
  } else {
    logger().debug("{}: no need to recover or backfill, AllReplicasRecovered",
		   " for pg: {}", __func__, pgid);
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::AllReplicasRecovered{});
  }
  publish_stats_to_osd();
  recovery_handler->on_activate_complete();
}

void PG::prepare_write(pg_info_t &info,
		       pg_info_t &last_written_info,
		       PastIntervals &past_intervals,
		       PGLog &pglog,
		       bool dirty_info,
		       bool dirty_big_info,
		       bool need_write_epoch,
		       ceph::os::Transaction &t)
{
  std::map<string,bufferlist> km;
  std::string key_to_remove;
  if (dirty_big_info || dirty_info) {
    int ret = prepare_info_keymap(
      shard_services.get_cct(),
      &km,
      &key_to_remove,
      get_osdmap_epoch(),
      info,
      last_written_info,
      past_intervals,
      dirty_big_info,
      need_write_epoch,
      true,
      nullptr,
      this);
    ceph_assert(ret == 0);
  }
  pglog.write_log_and_missing(
    t, &km, coll_ref->get_cid(), pgmeta_oid,
    peering_state.get_pgpool().info.require_rollback());
  if (!km.empty()) {
    t.omap_setkeys(coll_ref->get_cid(), pgmeta_oid, km);
  }
  if (!key_to_remove.empty()) {
    t.omap_rmkey(coll_ref->get_cid(), pgmeta_oid, key_to_remove);
  }
}

std::pair<ghobject_t, bool>
PG::do_delete_work(ceph::os::Transaction &t, ghobject_t _next)
{
  LOG_PREFIX(PG::do_delete_work);
  DEBUGDPP("removing pg {}", *this, pgid);
  auto fut = interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
      shard_services.get_store(store_index),
      coll_ref,
      _next,
      ghobject_t::get_max(),
      local_conf()->osd_target_transaction_size,
      0));

  auto [objs_to_rm, next] = fut.get();
  if (objs_to_rm.empty()) {
    DEBUGDPP("all objs removed, removing coll for {}", *this, pgid);
    t.remove(coll_ref->get_cid(), pgid.make_snapmapper_oid());
    t.remove(coll_ref->get_cid(), pgmeta_oid);
    t.remove_collection(coll_ref->get_cid());
    /*
     * Mark the PG as fully deleted *before* dispatching the final
     * RMCOLL transaction.  A PGAdvanceMap may already have been queued
     * (with a Ref<PG>) by an earlier broadcast_map_to_pgs while this
     * PG was still in pg_map, and is now sitting behind these
     * DeleteSome events on the peering pipeline.  Setting the deleted
     * flag now lets that queued PGAdvanceMap detect the situation and
     * skip itself instead of issuing ops on a collection that is
     * about to disappear.
     */
    peering_state.set_delete_complete();
    (void) crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref,
      t.claim_and_reset()).then([this] {
      return shard_services.remove_pg(pgid);
    });
    return {next, false};
  } else {
    DEBUGDPP("pg {}, removing {} objects in this batch",
        *this, pgid, objs_to_rm.size());
    for (auto &obj : objs_to_rm) {
      if (obj == pgmeta_oid || obj.is_internal_pg_local()) {
        continue;
      }
      if (obj.is_pgmeta()) {
	WARNDPP("pg {} found stray pgmeta-like {} during PG removal", *this, pgid, obj);
      }
      TRACEDPP("pg {}, removing obj {}", *this, pgid, obj);
      t.remove(coll_ref->get_cid(), obj);
    }
    t.register_on_commit(
      new LambdaContext([this, FNAME](int r) {
      ceph_assert(r == 0);
      DEBUGDPP("triggering more pg delete {}", *this, pgid);
      (void) shard_services.start_operation<LocalPeeringEvent>(
        this,
        pg_whoami,
        pgid,
        float(0.001),
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::DeleteSome{});
    }));
    return {next, true};
  }
}

Context *PG::on_clean()
{
  recovery_handler->on_pg_clean();
  scrubber.on_primary_active_clean();
  recovery_finisher = new C_PG_FinishRecovery(*this);
  return recovery_finisher;
}

seastar::future<> PG::clear_temp_objects()
{
  logger().info("{} {}", __func__, pgid);
  ghobject_t _next;
  ceph::os::Transaction t;
  auto max_size = local_conf()->osd_target_transaction_size;
  while(true) {
    auto [objs, next] = co_await crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
      shard_services.get_store(store_index),
      coll_ref, _next, ghobject_t::get_max(), max_size, 0);
    if (objs.empty()) {
      if (!t.empty()) {
        co_await crimson::os::with_store_do_transaction(
          shard_services.get_store(store_index),
          coll_ref, std::move(t));
      }
      break;
    }
    for (auto &obj : objs) {
      if (obj.hobj.is_temp()) {
        t.remove(coll_ref->get_cid(), obj);
      }
    }
    _next = next;
    if (t.get_num_ops() >= max_size) {
      co_await crimson::os::with_store_do_transaction(
        shard_services.get_store(store_index),
        coll_ref, t.claim_and_reset());
    }
  }
}

PG::interruptible_future<seastar::stop_iteration> PG::trim_snap(
  snapid_t to_trim,
  bool needs_pause)
{
  return interruptor::repeat([this, to_trim, needs_pause] {
    logger().debug("{}: going to start SnapTrimEvent, to_trim={}",
                   *this, to_trim);
    return shard_services.start_operation_may_interrupt<
      interruptor, SnapTrimEvent>(
      this,
      snap_mapper,
      to_trim,
      needs_pause
    ).second.handle_error_interruptible(
      crimson::ct_error::enoent::handle([this] {
        logger().error("{}: ENOENT saw, trimming stopped", *this);
        peering_state.state_set(PG_STATE_SNAPTRIM_ERROR);
        publish_stats_to_osd();
        return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
      })
    );
  }).then_interruptible([this, trimmed=to_trim]
                        -> interruptible_future<seastar::stop_iteration> {
    // Trim failed (corrupt clone or ENOENT). Leave the snap queued and
    // stop. Classic snap trimming goes to NotTrimming and keeps the error.
    if (peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
      logger().debug("{}: snaptrim_error, leaving snap {} queued",
                     *this, trimmed);
      return interruptor::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::yes);
    }
    logger().debug("{}: trimmed snap={}", *this, trimmed);
    snap_trimq.erase(trimmed);
    if (snap_trimq_repeat.erase(trimmed) ||
        peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
      // a re-trimmed snap was already purged by the monitor: not to be
      // reported as purged again
      return interruptor::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::no);
    }
    return mark_snap_purged(trimmed).then_interruptible([] {
      return seastar::stop_iteration::no;
    });
  });
}

PG::interruptible_future<> PG::mark_snap_purged(snapid_t snap)
{
  // as Classic: the monitor considers a snap purged once all PGs of the
  // pool report it in their purged_snaps
  peering_state.adjust_purged_snaps([snap](auto& purged_snaps) {
    if (!purged_snaps.contains(snap)) {
      purged_snaps.insert(snap);
    }
  });
  logger().debug("{}: purged_snaps now {}, snap_trimq now {}",
                 *this, peering_state.get_info().purged_snaps, snap_trimq);
  ceph::os::Transaction t;
  peering_state.write_if_dirty(t);
  return interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(t))
  ).then_interruptible([this] {
    peering_state.share_pg_info();
  });
}

void PG::on_active_actmap()
{
  logger().debug("{}: {}", *this, __func__);
  initiate_snap_trim();
}

void PG::initiate_snap_trim()
{
  logger().debug("{}: {} snap_trimq={}", *this, __func__, snap_trimq);

  // Kick snap trim if active and clean
  if (peering_state.is_active() && peering_state.is_clean()) {
    if (peering_state.state_test(PG_STATE_SNAPTRIM)) {
      logger().debug("{}: {} already trimming.", *this, __func__);
      return;
    }
    // Note: testing PG_STATE_SCRUBBING would not do. The scrubber claims the
    // PG some time before setting that flag, and may yield in between.
    // The trimming is resumed by PGScrubber::clear_queued_or_active().
    if (scrubber.is_queued_or_active()) {
      logger().info("{}: {} scrubbing, deferring snap trim", *this, __func__);
      return;
    }
    if (snap_trimq.empty()) {
      return;
    }
    // Clear only when a new trim run starts. A map can arrive while a
    // failed run is still in trim_snap(), and clearing the flag there
    // makes that run drop the snap. on_change() is the other clearer,
    // and it interrupts the run.
    peering_state.state_clear(PG_STATE_SNAPTRIM_ERROR);
    Ref<PG> pg_ref = this;
    std::ignore = interruptor::with_interruption([this] {
      return interruptor::repeat(
        [this]() -> interruptible_future<seastar::stop_iteration> {
          if (snap_trimq.empty()
              || peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
            return seastar::make_ready_future<seastar::stop_iteration>(
              seastar::stop_iteration::yes);
          }
          peering_state.state_set(PG_STATE_SNAPTRIM);
          publish_stats_to_osd();
          const auto to_trim = snap_trimq.range_start();
          const auto needs_pause = !snap_trimq.empty();
          return trim_snap(to_trim, needs_pause);
        }
      ).then_interruptible([this] {
        logger().debug("{}: PG::initiate_snap_trim() finished trimming",
                       *this);
        peering_state.state_clear(PG_STATE_SNAPTRIM);
        // Leave SNAPTRIM_ERROR set. It was cleared when this attempt
        // started, and a clean finish does not set it.
        if (peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
          logger().info("{}: snap trimming stopped with snaptrim_error",
                        *this);
        }
        return seastar::now();
      });
    }, [this](std::exception_ptr eptr) {
      logger().debug("{}: snap trimming interrupted", *this);
    }, pg_ref, pg_ref->get_osdmap_epoch()).finally([pg_ref, this] {
      publish_stats_to_osd();
    });
  } else {
    logger().debug("pg not clean, skipping snap trim");
    ceph_assert(!peering_state.state_test(PG_STATE_SNAPTRIM));
  }
}

void PG::kick_snap_trim(std::string_view reason)
{
  // Scrub completion may try to resume snaptrim during PG shutdown, or
  // earlier in the OSD shutdown, when no new operation may be started.
  if (stopping || shard_services.is_stopping()) {
    return;
  }
  if (peering_state.is_active() && peering_state.is_clean()
      && !snap_trimq.empty()
      && !peering_state.state_test(PG_STATE_SNAPTRIM)) {
    logger().info("{}: {}, retriggering snap trim", *this, reason);
    (void) shard_services.start_operation<SnapTrimInitiate>(this);
  }
}

void PG::queue_snap_retrim(std::span<const snapid_t> snaps)
{
  if (stopping || !is_active() || !is_primary()) {
    logger().debug("{}: {} not an active primary", *this, __func__);
    return;
  }
  const auto queued_before = snap_trimq.size();
  std::ranges::for_each(snaps, [this](snapid_t snap) {
    if (!snap_trimq.contains(snap)) {
      snap_trimq.insert(snap);
      // already purged by the monitor: see snap_trimq_repeat
      snap_trimq_repeat.insert(snap);
    }
  });
  if (snap_trimq.size() == queued_before) {
    logger().debug("{}: {} all of {} already queued",
                   *this, __func__, snaps);
    return;
  }
  logger().info("{}: {} requeued purged snaps {}, snap_trimq now {}",
                *this, __func__, snaps, snap_trimq);
  kick_snap_trim("purged snaps requeued");
}

seastar::future<std::vector<snapid_t>> PG::find_purged_strays(
  const ceph::osd::purged_snaps::index_t& purged)
{
  namespace purged_snaps = ceph::osd::purged_snaps;
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  LOG_PREFIX(PG::find_purged_strays);

  std::vector<snapid_t> strays;
  if (purged.pool_view(pgid.pool()).empty()) {
    DEBUGDPP("no purged snaps in pool {}", *this, pgid.pool());
    co_return strays;
  }

  // The mapping keys are sorted by snap, and each snap is looked up
  // once. The keys are read in chunks, to keep each of the store's read
  // transactions short (and less likely to conflict with snap trimming
  // or with clones being created).
  constexpr std::size_t keys_per_chunk = 1024;
  // The snap-mapper object may hold keys of clones that are not in this
  // PG: a PG split leaves the keys of the clones that moved to the child
  // in the parent's object. Snap trimming never sees such keys (it only
  // looks under the PG's hash prefixes), so they must not be reported.
  // Hence, a snap is a stray only if one of its keys is under one of the
  // PG's prefixes.
  struct snap_state_t {
    std::optional<snapid_t> snap;  ///< the snap of the last key seen
    bool purged{false};            ///< is that snap a purged one?
    bool recorded{false};          ///< was it already added to 'strays'?
  };
  snap_state_t prev;
  std::string last_key{purged_snaps::mapping_prefix};
  std::size_t total_keys = 0;
  // the OSD stops the store before stopping the PGs: also check the
  // OSD's state between chunks
  for (bool more = true; more && !stopping && !shard_services.is_stopping();) {
    // the state at the start of the chunk, for restarting it on a conflict
    const auto strays_at_start = strays.size();
    const auto prev_at_start = prev;
    // a copy, as the callback may run outside of the reactor thread, and
    // a split might update the prefixes between the chunks
    const auto& own_prefixes = snap_mapper.get_object_prefixes();
    const std::vector<std::string> prefixes(
      own_prefixes.begin(), own_prefixes.end());
    std::string chunk_last_key = last_key;
    std::size_t keys = 0;
    // the callbacks may run on the store's core or thread: they only
    // collect the malformed keys, which are logged once the chunk is done
    std::size_t malformed = 0;
    std::string first_malformed;

    auto check = [&](std::string_view key, std::string_view) {
      if (!key.starts_with(purged_snaps::mapping_prefix)) {
        more = false;
        return omap_iter_ret_t::STOP;
      }
      chunk_last_key = key;
      if (const auto mapping = purged_snaps::parse_mapping_key(key); !mapping) {
        if (malformed++ == 0) {
          first_malformed = key;
        }
      } else {
        if (mapping->snap != prev.snap) {
          prev = snap_state_t{
            mapping->snap,
            purged.find(mapping->pool, mapping->snap).has_value()};
        }
        if (prev.purged && !prev.recorded) {
          const auto object = purged_snaps::mapping_key_object(key);
          if (std::ranges::any_of(prefixes, [object](const auto& prefix) {
                return object.starts_with(prefix);
              })) {
            strays.push_back(mapping->snap);
            prev.recorded = true;
          }
        }
      }
      return ++keys < keys_per_chunk ? omap_iter_ret_t::NEXT
                                     : omap_iter_ret_t::STOP;
    };
    auto restart = [&] {
      strays.resize(strays_at_start);
      prev = prev_at_start;
      chunk_last_key = last_key;
      keys = 0;
      malformed = 0;
      first_malformed.clear();
      more = true;
      return omap_iter_ret_t::NEXT;
    };

    const auto ret = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_iterate>(
        shard_services.get_store(get_store_index()),
        coll_ref,
        pgid.make_snapmapper_oid(),
        ObjectStore::omap_iter_seek_t{
          last_key,
          ObjectStore::omap_iter_seek_t::UPPER_BOUND},
        std::move(check), 0, std::move(restart)
    ).handle_error(
      crimson::ct_error::enoent::handle([] {
        // no snap-mapper object (yet, or anymore)
        return omap_iter_ret_t::NEXT;
      }),
      crimson::ct_error::assert_all("snap-mapper omap_iterate error"));
    if (ret == omap_iter_ret_t::NEXT) {
      more = false;  // reached the end of the omap
    }
    if (malformed > 0) {
      WARNDPP("ignoring {} malformed mapping key(s), the first: '{}'",
              *this, malformed, first_malformed);
    }
    total_keys += keys;
    last_key = std::move(chunk_last_key);
  }

  DEBUGDPP("{} mapping keys checked, {} purged snaps with clones: {}",
           *this, total_keys, strays.size(), strays);
  co_return strays;
}

void PG::on_active_advmap(const OSDMapRef &osdmap)
{
  const auto new_removed_snaps = osdmap->get_new_removed_snaps();
  if (auto it = new_removed_snaps.find(get_pgid().pool());
      it != new_removed_snaps.end()) {
    [[maybe_unused]] bool bad = false;
    for (auto j : it->second) {
      if (snap_trimq.intersects(j.first, j.second)) {
	decltype(snap_trimq) added, overlap;
	added.insert(j.first, j.second);
	overlap.intersection_of(snap_trimq, added);
        logger().error("{}: {} removed_snaps already contains {}",
                       *this, __func__, overlap);
	bad = true;
	snap_trimq.union_of(added);
      } else {
	snap_trimq.insert(j.first, j.second);
      }
    }
    logger().info("{}: {} new removed snaps {}, snap_trimq now{}",
                  *this, __func__, it->second, snap_trimq);
    assert(!bad || !local_conf().get_val<bool>("osd_debug_verify_cached_snaps"));
  }
  drop_purged_snaps(*osdmap);
}

void PG::drop_purged_snaps(const OSDMap &osdmap)
{
  LOG_PREFIX(PG::drop_purged_snaps);
  const auto& new_purged_snaps = osdmap.get_new_purged_snaps();
  const auto it = new_purged_snaps.find(get_pgid().pool());
  if (it == new_purged_snaps.end()) {
    return;
  }
  for (const auto& [first, len] : it->second) {
    if (peering_state.get_info().purged_snaps.contains(first, len)) {
      peering_state.adjust_purged_snaps([first, len](auto& purged) {
        purged.erase(first, len);
      });
      continue;
    }
    // As Classic: this may happen in the normal course of events. Adding
    // a snap to purged_snaps neither bumps the PG version nor adds a log
    // entry, so the addition may not reach a new primary.
    interval_set<snapid_t> rm, overlap;
    rm.insert(first, len);
    overlap.intersection_of(peering_state.get_info().purged_snaps, rm);
    INFODPP("purged_snaps does not contain {}, only {}", *this, rm, overlap);
    if (!overlap.empty()) {
      peering_state.adjust_purged_snaps([&overlap](auto& purged) {
        purged.subtract(overlap);
      });
    }
  }
  DEBUGDPP("new purged snaps {}, purged_snaps now {}",
           *this, it->second, peering_state.get_info().purged_snaps);
}

PG::interruptible_future<bool> PG::do_recover_missing(
  const hobject_t& soid,
  const osd_reqid_t& reqid)
{
  LOG_PREFIX(PG::do_recover_missing);
  DEBUGDPP(
    "reqid {} check for recovery, {}",
    *this, reqid, soid);
  assert(is_primary());
  eversion_t ver;
  auto &missing_loc = peering_state.get_missing_loc();
  bool needs_recovery_or_backfill = false;

  if (is_unreadable_object(soid)) {
    DEBUGDPP(
      "reqid {}, {} is unreadable",
      *this, reqid, soid);
    ceph_assert(missing_loc.needs_recovery(soid, &ver));
    needs_recovery_or_backfill = true;
  }

  if (is_degraded_or_backfilling_object(soid)) {
    DEBUGDPP(
      "reqid {}, {} is degraded or backfilling",
      *this, reqid, soid);
    if (missing_loc.needs_recovery(soid, &ver)) {
      needs_recovery_or_backfill = true;
    }
  }

  if (!needs_recovery_or_backfill) {
    DEBUGDPP(
      "reqid {} nothing to recover {}",
      *this, reqid, soid);
    co_return false;
  }

  if (peering_state.get_missing_loc().is_unfound(soid)) {
    co_return true;
  }
  DEBUGDPP(
    "reqid {} need to wait for recovery, {} version {}",
    *this, reqid, soid, ver);
  if (recovery_backend->is_recovering(soid)) {
    DEBUGDPP(
      "reqid {} object {} version {}, already recovering",
      *this, reqid, soid, ver);
    co_await PG::interruptor::make_interruptible(
      recovery_backend->get_recovering(
	soid).wait_for_recovered());
    co_return false;
  } else {
    DEBUGDPP(
      "reqid {} object {} version {}, starting recovery",
      *this, reqid, soid, ver);
    auto [op, fut] =
      shard_services.start_operation<UrgentRecovery>(
        soid, ver, this, shard_services, get_osdmap_epoch());
    co_await PG::interruptor::make_interruptible(std::move(fut));
    co_return false;
  }
}

void PG::kick_recovery(const hobject_t& soid)
{
  LOG_PREFIX(PG::kick_recovery);
  eversion_t ver;
  auto &missing_loc = peering_state.get_missing_loc();
  if (!missing_loc.needs_recovery(soid, &ver) ||
      missing_loc.is_unfound(soid) ||
      recovery_backend->is_recovering(soid)) {
    return;
  }
  DEBUGDPP("starting recovery of {} version {}", *this, soid, ver);
  std::ignore = shard_services.start_operation<UrgentRecovery>(
    soid, ver, this, shard_services, get_osdmap_epoch());
}

void PG::add_backoff(const crimson::net::ConnectionXcoreRef& conn,
                     const hobject_t& begin, const hobject_t& end)
{
  LOG_PREFIX(PG::add_backoff);
  const auto key = BackoffRegistry::key_of(conn);
  const bool first_of_conn = !backoffs.has(key);
  const auto b = backoffs.add(conn, pgid, next_backoff_id(), begin, end);
  if (!b) {
    DEBUGDPP("[{},{}) already backed off on {}", *this, begin, end, *conn);
    return;
  }
  DEBUGDPP("backoff id {} [{},{}) on {}", *this, b->id, begin, end, *conn);
  shard_services.backoff_sent();
  std::ignore = conn->send(crimson::make_message<MOSDBackoff>(
    pgid, get_osdmap_epoch(), CEPH_OSD_BACKOFF_OP_BLOCK, b->id, begin, end));
  if (!first_of_conn) {
    return;
  }
  std::ignore = index_backoff_conn(conn);
}

seastar::future<> PG::index_backoff_conn(crimson::net::ConnectionXcoreRef conn)
{
  // the PG, and the connection (thus `raw_conn`), are kept alive by the
  // coroutine's frame
  const Ref<PG> ref{this};
  auto* const raw_conn = &*conn;
  const bool registered = co_await seastar::smp::submit_to(
    conn.get_owner_shard(), [raw_conn, pgid=pgid] {
      if (!raw_conn->is_connected()) {
        return false;
      }
      get_osd_priv(raw_conn).backoff_pgs.insert(pgid);
      return true;
    });
  if (!registered) {
    // the connection is already gone
    forget_backoffs_of(BackoffRegistry::key_of(conn));
  }
}

bool PG::back_off_client_op(const crimson::net::ConnectionXcoreRef& conn,
                            const hobject_t& head)
{
  LOG_PREFIX(PG::back_off_client_op);
  if (!can_back_off(*conn)) {
    return false;
  }
  if (const auto b = backoffs.find(BackoffRegistry::key_of(conn), head); b) {
    DEBUGDPP("{} under backoff id {}: dropping the op", *this, head, b->id);
    shard_services.backoff_op_dropped();
    return true;
  }
  bool back_off =
    peering_state.is_down() ||
    peering_state.is_incomplete() ||
    (!peering_state.is_active() && peering_state.is_peered());
  if (!back_off && peering_state.is_peering() &&
      local_conf().get_val<bool>("osd_backoff_on_peering")) {
    back_off = true;
  }
  if (!back_off) {
    return false;
  }
  add_backoff(conn, pgid.pgid.get_hobj_start(),
              pgid.pgid.get_hobj_end(get_pgpool().info.get_pg_num()));
  shard_services.backoff_op_dropped();
  return true;
}

void PG::add_object_backoff(const crimson::net::ConnectionXcoreRef& conn,
                            const hobject_t& head)
{
  add_backoff(conn, head, head);
}

void PG::release_backoffs(const hobject_t& begin, const hobject_t& end)
{
  send_unblocks(backoffs.release(begin, end));
}

void PG::release_pg_backoffs()
{
  if (!backoffs.empty()) {
    send_unblocks(backoffs.release_all());
  }
}

void PG::send_unblocks(const std::vector<BackoffRegistry::Backoff>& lifted)
{
  LOG_PREFIX(PG::send_unblocks);
  if (lifted.empty()) {
    return;
  }
  DEBUGDPP("{} backoffs", *this, lifted.size());
  shard_services.backoffs_were_lifted(lifted.size());
  for (const auto& b : lifted) {
    std::ignore = b.conn->send(crimson::make_message<MOSDBackoff>(
      pgid, get_osdmap_epoch(), CEPH_OSD_BACKOFF_OP_UNBLOCK, b.id, b.begin,
      b.end));
  }
}

void PG::release_object_backoffs(const hobject_t& soid)
{
  if (!backoffs.empty()) {
    release_backoffs(soid, soid);
  }
}

void PG::handle_backoff_ack(const crimson::net::Connection& conn,
                            const MOSDBackoff& m)
{
  LOG_PREFIX(PG::handle_backoff_ack);
  if (!backoffs.ack(&conn, m.id)) {
    // lifted and forgotten meanwhile (e.g. a new interval)
    DEBUGDPP("no backoff id {} of {}", *this, m.id, conn);
  }
}

void PG::forget_backoffs_of(BackoffRegistry::conn_key_t conn)
{
  if (const auto n = backoffs.forget(conn); n) {
    shard_services.backoffs_were_forgotten(n);
  }
}

seastar::future<scrub::schedule_result_t> PG::start_scrubbing(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions osd_restrictions)
{
  LOG_PREFIX(PG::start_scrubbing);
  DEBUGDPP(
    "starting scrubbing {}, {}+{} (env restrictions:{})", *this,
    candidate, (is_active() ? "<active>" : "<not-active>"),
    (is_clean() ? "<clean>" : "<not-clean>"), osd_restrictions);

  scrub::ScrubPGPreconds pg_cond{};
  pg_cond.allow_shallow =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NOSCRUB) ||
	      peering_state.get_pgpool().info.has_flag(pg_pool_t::FLAG_NOSCRUB));
  pg_cond.allow_deep =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB) ||
	      peering_state.get_pgpool().info.has_flag(pg_pool_t::FLAG_NODEEP_SCRUB));
  pg_cond.can_autorepair =
      (crimson::common::local_conf().get_val<bool>("osd_scrub_auto_repair") &&
       get_backend().auto_repair_supported());

  return scrubber.start_scrub(
      candidate.level, osd_restrictions, pg_cond);
}

void PG::scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type)
{
  /* We don't actually route the scrub request message into the state machine.
   * Instead, we handle it directly in PGScrubber::handle_scrub_requested).
   */
  ceph_assert(0 == "impossible in crimson");
}

void PG::on_scrub_schedule_input_change()
{
  LOG_PREFIX(PG::on_scrub_schedule_input_change);
  if (is_primary() && !scrubber.is_queued_or_active()) {
    DEBUGDPP("active/primary and not scrubbing, updating scrub job", *this);
    scrubber.update_scrub_job();
  } else {
    DEBUGDPP("inactive, non-primary, or already scrubbing - skipping update", *this);
  }
}

void PG::log_state_enter(const char *state) {
  logger().info("Entering state: {}", state);
}

void PG::log_state_exit(
  const char *state_name, utime_t enter_time,
  uint64_t events, utime_t event_dur) {
  logger().info(
    "Exiting state: {}, entered at {}, {} spent on {} events",
    state_name,
    enter_time,
    event_dur,
    events);
}

ceph::signedspan PG::get_mnow() const
{
  return shard_services.get_mnow();
}

HeartbeatStampsRef PG::get_hb_stamps(int peer)
{
  return shard_services.get_hb_stamps(peer);
}

void PG::schedule_renew_lease(epoch_t last_peering_reset, ceph::timespan delay)
{
  // handle the peering event in the background
  renew_lease_timer.cancel();
  renew_lease_timer.set_callback([last_peering_reset, this] {
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      last_peering_reset,
      last_peering_reset,
      RenewLease{});
    });
  renew_lease_timer.arm(
    std::chrono::duration_cast<seastar::lowres_clock::duration>(delay));
}


seastar::future<> PG::init(
  int role,
  const vector<int>& newup, int new_up_primary,
  const vector<int>& newacting, int new_acting_primary,
  const pg_history_t& history,
  const PastIntervals& pi,
  ObjectStore::Transaction &t)
{
  peering_state.init(
    role, newup, new_up_primary, newacting,
    new_acting_primary, history, pi, t);
  assert(coll_ref);
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::exists>(
    shard_services.get_store(store_index),
    get_collection_ref(), pgid.make_snapmapper_oid(), 0
  ).safe_then([&t, this](bool existed) {
    if (!existed) {
      t.touch(coll_ref->get_cid(), pgid.make_snapmapper_oid());
    }
  },
  ::crimson::ct_error::assert_all(
    "{} {} unexpected eio", std::cref(*this), __func__)
);
}

seastar::future<> PG::read_state(crimson::os::BackendStore store)
{
  if (__builtin_expect(stopping, false)) {
    return seastar::make_exception_future<>(
	crimson::common::system_shutdown_exception());
  }

  return seastar::do_with(PGMeta(store, pgid), [] (auto& pg_meta) {
    return pg_meta.load();
  }).then([this, store](auto&& ret) {
    auto [pg_info, past_intervals] = std::move(ret);
    return peering_state.init_from_disk_state(
	std::move(pg_info),
	std::move(past_intervals),
	[this, store] (PGLog &pglog) {
	  return pglog.read_log_and_missing_crimson(
	    store,
	    coll_ref,
	    peering_state.get_info(),
	    pgmeta_oid);
      });
  }).then([this]() {
    int primary, up_primary;
    vector<int> acting, up;
    peering_state.get_osdmap()->pg_to_up_acting_osds(
	pgid.pgid, &up, &up_primary, &acting, &primary);
    peering_state.init_primary_up_acting(
	up,
	acting,
	up_primary,
	primary);
    int rr = OSDMap::calc_pg_role(pg_whoami, acting);
    peering_state.set_role(rr);

    epoch_t epoch = get_osdmap_epoch();
    (void) shard_services.start_operation<LocalPeeringEvent>(
	this,
	pg_whoami,
	pgid,
	epoch,
	epoch,
	PeeringState::Initialize());

    return seastar::now();
  }).then([this, store]() {
    logger().debug("{} setting collection options", __func__);
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::set_collection_opts>(
          store,
          coll_ref,
          get_pgpool().info.opts);
  });
}

void PG::do_peering_event(
  PGPeeringEvent& evt, PeeringCtx &rctx)
{
  if (peering_state.pg_has_reset_since(evt.get_epoch_requested()) ||
      peering_state.pg_has_reset_since(evt.get_epoch_sent())) {
    logger().debug("{} ignoring {} -- pg has reset", __func__, evt.get_desc());
  } else {
    logger().debug("{} handling {} for pg: {}", __func__, evt.get_desc(), pgid);
    bool saved_dispatching = peering_state.is_dispatching_peering_event();
    peering_state.set_dispatching_peering_event(true);
    peering_state.handle_event(
      evt.get_event(),
      &rctx);
    peering_state.set_dispatching_peering_event(saved_dispatching);
    peering_state.write_if_dirty(rctx.transaction);
  }
}

void PG::handle_advance_map(
  cached_map_t next_map, PeeringCtx &rctx)
{
  LOG_PREFIX(PG::handle_advance_map);
  vector<int> newup, newacting;
  int up_primary, acting_primary;
  next_map->pg_to_up_acting_osds(
    pgid.pgid,
    &newup, &up_primary,
    &newacting, &acting_primary);

  epoch_t range_starts_at = peering_state.get_osdmap()->get_epoch();

  peering_state.advance_map(
    next_map,
    peering_state.get_osdmap(),
    newup,
    up_primary,
    newacting,
    acting_primary,
    rctx);
  osdmap_gate.got_map(next_map->get_epoch());

  // If pool.info changed during this map update, invoke
  // on_scrub_schedule_input_change() as pool.info contains scrub scheduling
  // parameters.
  const auto& pool = get_pgpool();
  if (pool.info.last_change >= range_starts_at) {
    DEBUGDPP("pool info changed (last_change={} >= range_starts_at={}), updating scrub schedule",
             *this, pool.info.last_change, range_starts_at);
    on_scrub_schedule_input_change();
  }
}

void PG::handle_activate_map(PeeringCtx &rctx)
{
  peering_state.activate_map(rctx);
}

void PG::handle_initialize(PeeringCtx &rctx)
{
  // handle_activate_map() follows in the same rctx and writes if dirty
  bool saved_dispatching = peering_state.is_dispatching_peering_event();
  peering_state.set_dispatching_peering_event(true);
  peering_state.handle_event(PeeringState::Initialize{}, &rctx);
  peering_state.set_dispatching_peering_event(saved_dispatching);
}

void PG::init_collection_pool_opts()
{
  std::ignore = crimson::os::with_store<&crimson::os::FuturizedStore::Shard::set_collection_opts>(
    shard_services.get_store(store_index), coll_ref, get_pgpool().info.opts);
}

void PG::on_pool_change()
{
  init_collection_pool_opts();
}


void PG::print(ostream& out) const
{
  out << peering_state << " ";
}

void PG::dump_primary(Formatter* f)
{
  peering_state.dump_peering_state(f);

  f->open_array_section("recovery_state");
  PeeringState::QueryState q(f);
  peering_state.handle_event(q, 0);
  f->close_section();

  // TODO: snap_trimq

  // Dump scrubber state
  if (is_primary() && is_active()) {
    scrubber.dump_scrub_metrics(f);
  }

  // TODO: agent state
}

std::ostream& operator<<(std::ostream& os, const PG& pg)
{
  os << " pg_epoch " << pg.get_osdmap_epoch() << " ";
  pg.print(os);
  return os;
}

void PG::enqueue_push_for_backfill(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers)
{
  assert(recovery_handler);
  assert(recovery_handler->backfill_state);
  auto backfill_state = recovery_handler->backfill_state.get();
  backfill_state->enqueue_standalone_push(obj, v, peers);
}

void PG::enqueue_delete_for_backfill(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers)
{
  assert(recovery_handler);
  assert(recovery_handler->backfill_state);
  auto backfill_state = recovery_handler->backfill_state.get();
  backfill_state->enqueue_standalone_delete(obj, v, peers);
}

PG::interruptible_future<PG::rep_op_fut_t>
PG::submit_transaction(
  ObjectContextRef&& obc,
  ObjectContextRef&& new_clone,
  ObjectContextRef&& rollback_to,
  ObjectContextRef&& head_obc,
  ceph::os::Transaction&& txn,
  osd_op_params_t&& osd_op_p,
  std::vector<pg_log_entry_t>&& log_entries)
{
  if (__builtin_expect(stopping, false)) {
    co_return std::make_tuple(
        interruptor::make_interruptible(seastar::make_exception_future<>(
          crimson::common::system_shutdown_exception())),
        interruptor::now());
  }

  epoch_t map_epoch = get_osdmap_epoch();
  auto at_version = osd_op_p.at_version;

  peering_state.pre_submit_op(obc->obs.oi.soid, log_entries, at_version);
  peering_state.update_trim_to();
  // OpsExecuter captured pg_trim_to before update_trim_to() ran; use the
  // fresh value so this op applies the trim it just computed
  osd_op_p.pg_trim_to = peering_state.get_pg_trim_to();

  ceph_assert(!log_entries.empty());
  ceph_assert(log_entries.rbegin()->version >= projected_last_update);
  projected_last_update = log_entries.rbegin()->version;

  for (const auto& entry: log_entries) {
    projected_log.add(entry);
  }

  auto [submitted, all_completed] = co_await backend->submit_transaction(
      peering_state.get_acting_recovery_backfill(),
      std::move(obc),
      std::move(new_clone),
      std::move(rollback_to),
      std::move(head_obc),
      std::move(txn),
      std::move(osd_op_p),
      peering_state.get_last_peering_reset(),
      map_epoch,
      std::move(log_entries),
      get_log());
  co_return std::make_tuple(
    std::move(submitted),
    std::move(all_completed)
  );
}

PG::interruptible_future<> PG::repair_object(
  const hobject_t& oid,
  eversion_t& v) 
{
  // see also PrimaryLogPG::rep_repair_primary_object()
  assert(is_primary());
  logger().debug("{}: {} peers osd.{}", __func__, oid, get_acting_recovery_backfill());
  // Add object to PG's missing set if it isn't there already
  assert(!get_local_missing().is_missing(oid));
  peering_state.force_object_missing(pg_whoami, oid, v);
  auto [op, fut] = get_shard_services().start_operation<UrgentRecovery>(
    oid, v, this, get_shard_services(), get_osdmap_epoch());
  return std::move(fut);
}

PG::interruptible_future<>
PG::BackgroundProcessLock::lock() noexcept
{
  return interruptor::make_interruptible(mutex.lock());
}

// We may need to rollback the ObjectContext on failed op execution.
// Snapshot obs and snapset by value (avoiding a per-op heap allocation of
// SnapSetContext and hobject_t copy); allocate a fresh SnapSetContext only
// on the rare rollback path.
struct obc_backup_t {
  ObjectState obs;
  std::optional<SnapSet> snapset;
  bool ssc_exists = false;
};

obc_backup_t
duplicate_obc_data(const ObjectContextRef &obc) {
  obc_backup_t backup{obc->obs, std::nullopt, false};
  if (obc->ssc) {
    backup.snapset.emplace(obc->ssc->snapset);
    backup.ssc_exists = obc->ssc->exists;
  }
  return backup;
}

PG::interruptible_future<> PG::complete_error_log(const ceph_tid_t& rep_tid,
                                         const eversion_t& version)
{
  auto result = interruptor::now();
  auto last_complete = peering_state.get_info().last_complete;
  ceph_assert(log_entry_update_waiting_on.contains(rep_tid));
  auto& log_update = log_entry_update_waiting_on[rep_tid];
  ceph_assert(log_update.waiting_on.contains(pg_whoami));
  log_update.waiting_on.erase(pg_whoami);
  if (log_update.waiting_on.empty()) {
    log_entry_update_waiting_on.erase(rep_tid);
    complete_write(version, last_complete);
    logger().debug("complete_error_log: write complete,"
                   " erasing rep_tid {}", rep_tid);
  } else {
    logger().debug("complete_error_log: rep_tid {} awaiting update from {}",
                   rep_tid, log_update.waiting_on);
    result = interruptor::make_interruptible(
      log_update.all_committed.get_shared_future()
    ).then_interruptible([this, last_complete, rep_tid, version] {
      logger().debug("complete_error_log: rep_tid {} awaited ", rep_tid);
      complete_write(version, last_complete);
      ceph_assert(!log_entry_update_waiting_on.contains(rep_tid));
      return seastar::now();
    });
  }
  return result;
}

PG::interruptible_future<eversion_t> PG::submit_error_log(
  Ref<MOSDOp> m,
  const OpInfo &op_info,
  ObjectContextRef obc,
  const std::error_code e,
  ceph_tid_t rep_tid)
{
  auto unlocker = seastar::defer([this] {
    submit_lock.unlock();
  });
  // as with submit_executer, need to ensure that log numbering and submission
  // are atomic
  co_await interruptor::make_interruptible(submit_lock.lock());
  // EC: keep this entry after an earlier local sub-write. Hold the units
  // until t is submitted, or a crash could leave a hole in the log.
  std::optional<seastar::semaphore_units<>> ec_log_order;
  if (auto *ec_backend = dynamic_cast<crimson::osd::ECBackend*>(&get_backend())) {
    ec_log_order = co_await ec_backend->order_local_log();
  }
  LOG_PREFIX(PG::submit_error_log);
  DEBUGDPP("{} rep_tid: {} error: {}",
	   *this, *m, rep_tid, e);
  const osd_reqid_t &reqid = m->get_reqid();
  mempool::osd_pglog::list<pg_log_entry_t> log_entries;
  log_entries.push_back(pg_log_entry_t(pg_log_entry_t::ERROR,
                                       obc->obs.oi.soid,
                                       get_next_version(),
                                       eversion_t(), 0,
                                       reqid, utime_t(),
                                       -e.value()));
  if (op_info.allows_returnvec()) {
    log_entries.back().set_op_returns(m->ops);
  }
  ceph_assert(is_primary());
  ceph_assert(!log_entries.empty());
  ceph_assert(log_entries.rbegin()->version >= projected_last_update);
  projected_last_update = log_entries.rbegin()->version;
  ceph::os::Transaction t;
  peering_state.merge_new_log_entries(
    log_entries, t, peering_state.get_pg_trim_to(),
    peering_state.get_pg_committed_to());

  set<pg_shard_t> waiting_on;

  waiting_on.insert(pg_whoami);

  // preapre log_entry_update_waiting_on prior to sending requests
  for (const auto &peer: get_acting_recovery_backfill()) {
    if (peer == pg_whoami) {
      continue;
    }
    ceph_assert(peering_state.get_peer_missing().count(peer));
    ceph_assert(peering_state.has_peer_info(peer));
    waiting_on.insert(peer);
  }

  DEBUGDPP("inserting rep_tid {} waiting on {}", *this, rep_tid, waiting_on);
  log_entry_update_waiting_on.insert(
    std::make_pair(rep_tid,
                   log_update_t{std::move(waiting_on)}));

  // Send missing_requests to peers
  for (const auto &peer: get_acting_recovery_backfill()) {
    if (peer == pg_whoami) {
      continue;
    }
    ceph_assert(peering_state.get_peer_missing().count(peer));
    ceph_assert(peering_state.has_peer_info(peer));
    auto log_m = crimson::make_message<MOSDPGUpdateLogMissing>(
      log_entries,
      spg_t(peering_state.get_info().pgid.pgid, peer.shard),
      pg_whoami.shard,
      get_osdmap_epoch(),
      get_last_peering_reset(),
      rep_tid,
      peering_state.get_pg_trim_to(),
      peering_state.get_pg_committed_to());

    DEBUGDPP("sending log missing_request (rep_tid: {} entries: {}) to osd {}",
	     *this, rep_tid, log_entries, peer.osd);
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
	peer.osd,
	std::move(log_m),
	get_osdmap_epoch()));
  }

  auto committed = interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      get_collection_ref(), std::move(t)
    ));
  // t is submitted: let the next local sub-write go
  ec_log_order.reset();
  co_await std::move(committed);

  peering_state.update_trim_to();
  co_return projected_last_update;
}

PG::run_executer_fut PG::run_executer(
  OpsExecuter &ox,
  ObjectContextRef obc,
  const OpInfo &op_info,
  std::vector<OSDOp>& ops)
{
  LOG_PREFIX(PG::run_executer);
  auto rollbacker = ox.create_rollbacker(
    [FNAME, obc_data = duplicate_obc_data(obc), &ox, this](auto &obc) mutable {
      // First, revert the OBC state
      obc->obs = std::move(obc_data.obs);
      if (obc_data.snapset && obc->ssc) {
        SnapSetContextRef restored = new SnapSetContext(obc->ssc->oid);
        restored->snapset = std::move(*obc_data.snapset);
        restored->exists = obc_data.ssc_exists;
        obc->ssc = std::move(restored);
      }
      // Then clean up any prepared clone OBCs
      if (ox.has_cloning_ctx()) {
        const auto coid = ox.get_cloning_coid();
        DEBUGDPP("cleaning up clone OBC for {} reqid={}",
        FNAME, coid, ox.get_message().get_reqid());
        // Use single-key clear by passing [coid, coid] to avoid impacting other clones
        this->obc_registry.clear_range(coid, coid);
        // Reset the cloning context directly
        ox.reset_cloning_ctx();
      }
    });
  auto rollback_on_error = seastar::defer([&rollbacker] {
    rollbacker.rollback_obc_if_modified();
  });

  for (auto &op: ops) {
    DEBUGDPP("object {} handle op {}", *this, ox.get_target(), op);
    co_await ox.execute_op(op);
  }
  DEBUGDPP("object {} all operations successful", *this, ox.get_target());

  // check for full
  if ((ox.delta_stats.num_bytes > 0 ||
       ox.delta_stats.num_objects > 0) &&
      get_pgpool().info.has_flag(pg_pool_t::FLAG_FULL)) {
    const auto& m = ox.get_message();
    if (m.get_reqid().name.is_mds() ||   // FIXME: ignore MDS for now
	m.has_flag(CEPH_OSD_FLAG_FULL_FORCE)) {
      INFODPP("full, but proceeding due to FULL_FORCE, or MDS", *this);
    } else if (m.has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
      // they tried, they failed.
      INFODPP("full, replying to FULL_TRY op", *this);
      if (get_pgpool().info.has_flag(pg_pool_t::FLAG_FULL_QUOTA)) {
	co_await run_executer_fut(
	  crimson::ct_error::edquot::make());
      } else {
	co_await run_executer_fut(
	  crimson::ct_error::enospc::make());
      }
    } else {
      // drop request
      INFODPP("full, dropping request (bad client)", *this);
      co_await run_executer_fut(
	crimson::ct_error::eagain::make());
    }
  }
  rollback_on_error.cancel();
}

PG::submit_executer_fut PG::submit_executer(
  OpsExecuter &&ox,
  const std::vector<OSDOp>& ops) {
  LOG_PREFIX(PG::submit_executer);
  DEBUGDPP("", *this);

  auto unlocker = seastar::defer([this] {
    submit_lock.unlock();
  });
  // we need to build the pg log entries and submit the transaction
  // atomically to ensure log ordering
  co_await interruptor::make_interruptible(submit_lock.lock());

  auto [submitted, completed] = co_await std::move(
    ox
  ).flush_changes_and_submit(
    ops,
    snap_mapper,
    osdriver
  );
  co_return std::make_tuple(
    std::move(submitted).then_interruptible([unlocker=std::move(unlocker)] {}),
    std::move(completed));
}

PG::interruptible_future<MURef<MOSDOpReply>> PG::do_pg_ops(Ref<MOSDOp> m)
{
  if (__builtin_expect(stopping, false)) {
    throw crimson::common::system_shutdown_exception();
  }

  auto ox = std::make_unique<PgOpsExecuter>(std::as_const(*this),
                                            std::as_const(*m));
  return interruptor::do_for_each(m->ops, [ox = ox.get()](OSDOp& osd_op) {
    logger().debug("will be handling pg op {}", ceph_osd_op_name(osd_op.op.op));
    return ox->execute_op(osd_op);
  }).then_interruptible([m, this, ox = std::move(ox)] {
    auto reply = crimson::make_message<MOSDOpReply>(m.get(), 0, get_osdmap_epoch(),
                                           CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
                                           false);
    reply->claim_op_out_data(m->ops);
    reply->set_reply_versions(peering_state.get_info().last_update,
      peering_state.get_info().last_user_version);
    return seastar::make_ready_future<MURef<MOSDOpReply>>(std::move(reply));
  }).handle_exception_type_interruptible([=, this](const crimson::osd::error& e) {
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), -e.code().value(), get_osdmap_epoch(), 0, false);
    reply->set_enoent_reply_versions(peering_state.get_info().last_update,
				     peering_state.get_info().last_user_version);
    return seastar::make_ready_future<MURef<MOSDOpReply>>(std::move(reply));
  });
}

int PG::do_scrub_ls(const MOSDOp *m, OSDOp *osd_op) const
{
  if (m->get_pg() != get_info().pgid.pgid) {
    logger().debug("scrubls pg={} != {}", m->get_pg(), get_info().pgid);
    return -EINVAL;
  }

  auto bp = osd_op->indata.cbegin();
  scrub_ls_arg_t arg;
  try {
    arg.decode(bp);
  } catch (ceph::buffer::error&) {
    logger().warn("corrupted scrub_ls_arg_t");
    return -EINVAL;
  }

  int r = 0;
  scrub_ls_result_t result = {.interval = get_info().history.same_interval_since};

  if (arg.interval != 0 && arg.interval != get_info().history.same_interval_since) {
    r = -EAGAIN;
  } else {
    bool store_queried = scrubber.get_store_errors(arg, result);
    if (store_queried) {
      encode(result, osd_op->outdata);
    } else {
      // the scrubber's store is not initialized
      r = -ENOENT;
    }
  }

  return r;
}

hobject_t PG::get_oid(const hobject_t& hobj)
{
  return hobj.snap == CEPH_SNAPDIR ? hobj.get_head() : hobj;
}

RWState::State PG::get_lock_type(const OpInfo &op_info)
{
  ceph_assert(op_info.get_flags());
  if (op_info.rwordered() && op_info.may_read()) {
    return RWState::RWEXCL;
  } else if (op_info.rwordered()) {
    return RWState::RWWRITE;
  } else {
    ceph_assert(op_info.may_read());
    return RWState::RWREAD;
  }
}

void PG::populate_obc_watchers(
  ObjectContextRef &obc)
{
  // Only an active primary serves watch/notify. Watches are registered on
  // head objects only.
  if (!is_primary() || !is_active() || !obc->is_head()) {
    return;
  }
  if (!obc->watchers.empty()) {
    return;
  }
  // The in-memory watchers do not survive an interval change (see
  // context_registry_on_change()), while the persisted oi.watchers do. Rebuild
  // them as disconnected watches: a notify arriving before the client
  // reconnects is then buffered, and replayed by Watch::connect(). A watch
  // whose client never reconnects expires on the timer armed by disconnect().
  // Mirrors PrimaryLogPG::populate_obc_watchers().
  for (auto &[src, winfo] : obc->obs.oi.watchers) {
    auto watch = crimson::osd::Watch::create(
      obc, winfo, src.second, this);
    watch->disconnect();
    [[maybe_unused]] auto [it, emplaced] =
      obc->watchers.emplace(src, std::move(watch));
    assert(emplaced);
    logger().debug("added watch for obj {}, client {}",
      obc->get_oid(), src.second);
  }
  // Drop the watches of blocklisted clients. Collect them first: the timeout
  // removes the watch from obc->watchers.
  std::vector<seastar::shared_ptr<crimson::osd::Watch>> blocklisted;
  for (const auto& [key, watch] : obc->watchers) {
    if (get_osdmap()->is_blocklisted(watch->get_peer_addr())) {
      blocklisted.emplace_back(watch);
    }
  }
  for (auto& watch : blocklisted) {
    logger().info("watch: Found blocklisted watcher for {}",
      watch->get_peer_addr());
    watch->do_watch_timeout();
  }
}

void PG::update_stats(const pg_stat_t &stat) {
  peering_state.update_stats(
    [&stat] (auto& history, auto& stats) {
      stats = stat;
      return false;
    }
  );
}

PG::handle_rep_op_fut PG::handle_rep_op(Ref<MOSDRepOp> req)
{
  LOG_PREFIX(PG::handle_rep_op);
  DEBUGDPP("{}", *this, *req);

  // a chunk scan in progress is of no use if it covers the object written
  scrubber.maybe_preempt_replica_scrub(req->poid, req->version);

  ceph::os::Transaction txn;
  auto encoded_txn_p = req->get_middle().cbegin();
  auto encoded_txn_d = req->get_data().cbegin();
  txn.decode(req->get_middle().length() != 0 ? encoded_txn_p : encoded_txn_d,
             encoded_txn_d);
  auto p = req->logbl.cbegin();
  std::vector<pg_log_entry_t> log_entries;
  decode(log_entries, p);
  update_stats(req->pg_stats);

  const eversion_t last_log_version =
    log_entries.empty() ? eversion_t{} : log_entries.rbegin()->version;

  // A non-empty txn means the primary considers us at/before last_backfill
  // and not async-missing this object (see should_send_op()). Otherwise we
  // only get the log entries; the object (and its snap mappings) arrive
  // later via push. Must be computed before update_snap_map() appends to txn.
  const bool transaction_applied = !txn.empty();

  // flag set to true during async recovery
  bool async = false;
  if (is_missing_object(req->poid)) {
    async = true;
    DEBUGDPP("{} is missing locally, async recovery target", *this, req->poid);
    for (const auto &e : log_entries) {
      DEBUGDPP("add_next_event entry {} is_delete {}", *this, e, e.is_delete());
      add_local_next_event(e);
    }
  }

  if (transaction_applied) {
    co_await update_snap_map(
      log_entries,
      txn);
  }

  log_operation(std::move(log_entries),
                req->updated_hit_set_history,
                req->pg_trim_to,
                req->version,
                req->pg_committed_to,
                transaction_applied,
                txn,
                async);
  DEBUGDPP("{} do_transaction", *this, *req);

  // Notify the scrubber that this transaction is in-flight before
  // submitting it.  on_rep_op_submitted() records the version in
  // pending_writes so that await_update() cannot be satisfied by a
  // later-versioned commit until this write is also durable.
  scrubber.on_rep_op_submitted(last_log_version);

  auto commit_fut = interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(txn))
  ).then_interruptible([this, last_log_version] {
    // Only now is the write actually durable in the local object store;
    // safe to let a waiting scrub chunk scan proceed.
    if (last_log_version != eversion_t{}) {
      scrubber.on_log_update(last_log_version);
    }
  });

  const auto &lcod = peering_state.get_info().last_complete;
  peering_state.update_last_complete_ondisk(lcod);
  const auto map_epoch = get_osdmap_epoch();
  auto reply = crimson::make_message<MOSDRepOpReply>(
    req.get(), pg_whoami, 0,
    map_epoch, req->get_min_epoch(), CEPH_OSD_FLAG_ONDISK);
  reply->set_last_complete_ondisk(lcod);
  co_return handle_rep_op_ret(std::move(commit_fut), std::move(reply));
}

PG::interruptible_future<> PG::update_snap_map(
  const std::vector<pg_log_entry_t> &log_entries,
  ObjectStore::Transaction& t)
{
  LOG_PREFIX(PG::update_snap_map);
  DEBUGDPP("", *this);
  return interruptor::do_for_each(
    log_entries,
    [this, &t](const auto& entry) mutable {
    if (entry.soid.snap < CEPH_MAXSNAP) {
      // TODO: avoid seastar::async https://tracker.ceph.com/issues/67704
      return interruptor::async(
        [this, entry, _t=osdriver.get_transaction(&t)]() mutable {
        snap_mapper.update_snap_map(entry, &_t);
      });
    }
    return interruptor::now();
  });
}

void PG::log_operation(
  std::vector<pg_log_entry_t>&& logv,
  const std::optional<pg_hit_set_history_t> &hset_history,
  const eversion_t &trim_to,
  const eversion_t &roll_forward_to,
  const eversion_t &pg_committed_to,
  bool transaction_applied,
  ObjectStore::Transaction &txn,
  bool async) {
  LOG_PREFIX(PG::log_operation);
  DEBUGDPP("", *this);
  if (is_primary()) {
    ceph_assert(trim_to <= peering_state.get_pg_committed_to());
  }
  if (hset_history) {
    peering_state.update_hset(*hset_history);
  }
  if (is_primary() && !logv.empty()) {
    DEBUGDPP("on primary, trimming projected log", *this);
    projected_log.trim(logv.back().version);
  }

  if (!is_primary()) { // && !is_ec_pg()
    DEBUGDPP("on replica, clearing obc", *this);
    clear_repop_obc(logv);
  }
  /* Note: scrubber.on_log_update() must NOT be called here.  At this point
   * the log entries have only been appended to the in-memory pg log / the
   * transaction has not yet been submitted to the object store.  Signalling
   * the scrubber here would let a concurrent scrub chunk scan proceed and
   * read the collection before this write is actually durable, causing the
   * scrubber to see a missing/incomplete object.  Callers are responsible
   * for invoking scrubber.on_log_update() themselves once the transaction
   * has committed. */
  peering_state.append_log(std::move(logv),
                           trim_to,
                           roll_forward_to,
                           pg_committed_to,
                           txn,
                           transaction_applied,
                           async);
}

void PG::clear_repop_obc(
  const std::vector<pg_log_entry_t> &logv) {
  LOG_PREFIX(PG::clear_repop_obc);
  DEBUGDPP("clearing obc for {} log entries", *this, logv.size());
  for (auto &&e: logv) {
    DEBUGDPP("clearing entry for {} from: {} to: {}",
	     *this,
	     e.soid,
	     e.soid.get_object_boundary(),
	     e.soid.get_head());
    /* Have to blast all clones, they share a snapset */
    obc_registry.clear_range(
      e.soid.get_object_boundary(), e.soid.get_head());
  }
}

void PG::handle_rep_op_reply(const MOSDRepOpReply& m)
{
  if (!can_discard_replica_op(m)) {
    backend->got_rep_op_reply(m);
  }
}

PG::interruptible_future<PG::handle_rep_write_op_ret>
PG::handle_rep_write_op(Ref<MOSDECSubOpWrite> m)
{
  logger().debug("{}", __func__);
  if (!is_primary()) {
    peering_state.update_stats([&new_stats=m->op.stats](auto&, auto &stats) {
      stats = new_stats;
      return false;
    });
  }
  // a chunk scan in progress is of no use if it covers the object written
  scrubber.maybe_preempt_replica_scrub(m->op.soid, m->op.at_version);

  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  const auto tid = m->op.tid;
  auto [committed] = co_await ec_backend->handle_rep_write_op(
    std::move(m),
    *this);
  // as handle_rep_op() does, once this sub-write is in the log
  const auto then_lcod = peering_state.get_info().last_complete;
  auto r = crimson::make_message<MOSDECSubOpWriteReply>();
  r->pgid = spg_t(peering_state.get_info().pgid.pgid, get_primary().shard);
  r->map_epoch = get_osdmap_epoch();
  r->min_epoch = peering_state.get_info().history.same_interval_since;
  r->op.tid = tid;
  r->op.last_complete = then_lcod;
  r->op.committed = true;
  r->op.applied = true;
  r->op.from = pg_whoami;
  r->set_priority(CEPH_MSG_PRIO_HIGH);
  co_return handle_rep_write_op_ret(
    std::move(committed).then_interruptible([this, then_lcod] {
      peering_state.update_last_complete_ondisk(then_lcod);
    }),
    std::move(r));
}

PG::interruptible_future<> PG::handle_rep_write_reply(Ref<MOSDECSubOpWriteReply> m)
{
  if (const auto& op = m->op; op.committed) {
    // TODO: trace.event("sub write committed");
    if (op.from != pg_whoami) {
      peering_state.update_peer_last_complete_ondisk(op.from, op.last_complete);
    }
  }
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  return ec_backend->handle_rep_write_reply(
    std::move(m->op)
  ).handle_error_interruptible(crimson::ct_error::assert_all("unexpected error"));
}

PG::interruptible_future<> PG::handle_rep_read_op(Ref<MOSDECSubOpRead> m)
{
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  return ec_backend->handle_rep_read_op(
    std::move(m)
  ).si_then([then_lcod=peering_state.get_info().last_complete,
             this](auto&& rep) {
    auto reply = crimson::make_message<MOSDECSubOpReadReply>();
    reply->pgid = spg_t(peering_state.get_info().pgid.pgid, get_primary().shard);
    reply->map_epoch = get_osdmap_epoch();
    reply->min_epoch = get_interval_start_epoch();
    reply->op = std::move(rep);
    return shard_services.send_to_osd(
      get_primary().osd, std::move(reply), get_osdmap_epoch());
  }).handle_error_interruptible(crimson::ct_error::assert_all("unexpected error"));
}

PG::interruptible_future<> PG::do_update_log_missing(
  Ref<MOSDPGUpdateLogMissing> m,
  crimson::net::ConnectionXcoreRef conn)
{
  if (__builtin_expect(stopping, false)) {
    return seastar::make_exception_future<>(
      crimson::common::system_shutdown_exception());
  }

  ceph_assert(m->get_type() == MSG_OSD_PG_UPDATE_LOG_MISSING);
  ObjectStore::Transaction t;
  std::optional<eversion_t> op_trim_to, op_pg_committed_to;
  if (m->pg_trim_to != eversion_t())
    op_trim_to = m->pg_trim_to;
  if (m->pg_committed_to != eversion_t())
    op_pg_committed_to = m->pg_committed_to;
  logger().debug("op_trim_to = {}, op_pg_committed_to = {}",
    op_trim_to.has_value() ? *op_trim_to : eversion_t(),
    op_pg_committed_to.has_value() ? *op_pg_committed_to : eversion_t());

  peering_state.append_log_entries_update_missing(
    m->entries, t, op_trim_to, op_pg_committed_to);

  return interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(t))).then_interruptible(
    [m, conn, lcod=peering_state.get_info().last_complete, this] {
    if (!peering_state.pg_has_reset_since(m->get_epoch())) {
      peering_state.update_last_complete_ondisk(lcod);
      auto reply =
        crimson::make_message<MOSDPGUpdateLogMissingReply>(
          spg_t(peering_state.get_info().pgid.pgid, get_primary().shard),
          pg_whoami.shard,
          m->get_epoch(),
          m->min_epoch,
          m->get_tid(),
          lcod);
      reply->set_priority(CEPH_MSG_PRIO_HIGH);
      return conn->send(std::move(reply));
    }
    return seastar::now();
  });
}


PG::interruptible_future<> PG::do_update_log_missing_reply(
  Ref<MOSDPGUpdateLogMissingReply> m)
{
  logger().debug("{}: got reply from {}", __func__, m->get_from());

  auto it = log_entry_update_waiting_on.find(m->get_tid());
  if (it != log_entry_update_waiting_on.end()) {
    if (it->second.waiting_on.count(m->get_from())) {
      it->second.waiting_on.erase(m->get_from());
      if (m->last_complete_ondisk != eversion_t()) {
        peering_state.update_peer_last_complete_ondisk(
	  m->get_from(), m->last_complete_ondisk);
      }
    } else {
      logger().error("{} : {} got reply {} from shard we are not waiting for ",
        __func__, peering_state.get_info().pgid, *m, m->get_from());
    }

    if (it->second.waiting_on.empty()) {
      it->second.all_committed.set_value();
      it->second.all_committed = {};
      logger().debug("{}: erasing rep_tid {}",
                     __func__, m->get_tid());
      log_entry_update_waiting_on.erase(it);
    }
  } else {
   ceph_abort_msg(fmt::format(
     "{} : {} got reply {} on unknown tid {}",
     __func__, peering_state.get_info().pgid, *m, m->get_tid()));
  }
  return seastar::now();
}

bool PG::old_peering_msg(
  const epoch_t reply_epoch,
  const epoch_t query_epoch) const
{
  if (const epoch_t lpr = peering_state.get_last_peering_reset();
      lpr > reply_epoch || lpr > query_epoch) {
    logger().debug("{}: pg changed {} lpr {}, reply_epoch {}, query_epoch {}",
                   __func__, get_info().history, lpr, reply_epoch, query_epoch);
    return true;
  }
  return false;
}

bool PG::can_discard_replica_op(const Message& m, epoch_t m_map_epoch) const
{
  // if a repop is replied after a replica goes down in a new osdmap, and
  // before the pg advances to this new osdmap, the repop replies before this
  // repop can be discarded by that replica OSD, because the primary resets the
  // connection to it when handling the new osdmap marking it down, and also
  // resets the messenger sesssion when the replica reconnects. to avoid the
  // out-of-order replies, the messages from that replica should be discarded.
  const auto osdmap = peering_state.get_osdmap();
  const int from_osd = m.get_source().num();
  if (osdmap->is_down(from_osd)) {
    return true;
  }
  // Mostly, this overlaps with the old_peering_msg
  // condition.  An important exception is pushes
  // sent by replicas not in the acting set, since
  // if such a replica goes down it does not cause
  // a new interval.
  if (osdmap->get_down_at(from_osd) >= m_map_epoch) {
    return true;
  }
  // same pg?
  //  if pg changes *at all*, we reset and repeer!
  return old_peering_msg(m_map_epoch, m_map_epoch);
}

seastar::future<> PG::stop()
{
  logger().info("PG {} {}", pgid, __func__);
  stopping = true;

  context_registry_on_change();
  // forgotten, not lifted (no UNBLOCK while stopping): as the classic
  // OSD's on_shutdown(), cleared before clear_primary_state()
  if (const auto n = backoffs.clear(); n) {
    shard_services.backoffs_were_forgotten(n);
  }
  clear_primary_state();
  if (is_primary()) {
    clear_ready_to_merge();
  }

  reset_merge_rendezvous();

  cancel_local_background_io_reservation();
  cancel_remote_recovery_reservation();
  check_readable_timer.cancel();
  renew_lease_timer.cancel();
  backend->on_actingset_changed(false);

  co_await merge_notify_gate.close();
  co_await pg_mapping_notify_gate.close();
  co_await osdmap_gate.stop();
  co_await wait_for_active_blocker.stop();
  client_request_orderer.clear_and_cancel(*this,
    std::make_exception_ptr(crimson::common::system_shutdown_exception{}));
  scrubber.stop();
  co_await recovery_handler->stop();
  co_await recovery_backend->stop();
  co_await backend->stop();
}

void PG::on_change(ceph::os::Transaction &t) {
  logger().debug("{} {}:", *this, __func__);
  clear_log_entry_maps();
  context_registry_on_change();
  obc_loader.notify_on_change(is_primary());
  recovery_backend->on_peering_interval_change(t);
  backend->on_actingset_changed(is_primary());
  pg_mapping_notify_gate.dispatch_in_background(
    "set_pg_primary", *this,
    [this, primary=is_primary()] {
      return shard_services.set_pg_primary(pgid, primary);
    });
  wait_for_active_blocker.unblock();
  if (is_primary()) {
    logger().debug("{} {}: requeueing", *this, __func__);
    client_request_orderer.requeue(this);
  } else {
    logger().debug("{} {}: dropping requests", *this, __func__);
    client_request_orderer.clear_and_cancel(*this,
      std::make_exception_ptr(crimson::common::actingset_changed(false)));
  }
  scrubber.on_interval_change();
  obc_registry.invalidate_on_interval_change();
  // snap trim events are all going to be interrupted,
  // clearing PG_STATE_SNAPTRIM/PG_STATE_SNAPTRIM_ERROR here
  // is save and in time.
  peering_state.state_clear(PG_STATE_SNAPTRIM);
  peering_state.state_clear(PG_STATE_SNAPTRIM_ERROR);
  auto _t = osdriver.get_transaction(&t);
  snap_mapper.flush_and_reset_backend(&_t);
  reset_pglog_based_recovery_op();
  if (is_primary()) {
    recovery_handler->cancel_backfill();
  }
}

void PG::context_registry_on_change() {
  std::vector<seastar::shared_ptr<crimson::osd::Watch>> watchers;
  obc_registry.for_each([&watchers](ObjectContextRef obc) {
    assert(obc);
    for (auto j = obc->watchers.begin();
         j != obc->watchers.end();
         j = obc->watchers.erase(j)) {
      watchers.emplace_back(j->second);
    }
  });

  for (auto &watcher : watchers) {
    watcher->discard_state();
  }
}

bool PG::is_missing_head_and_clones(const hobject_t &hoid) {
  return peering_state.is_missing_any_head_or_clone_of(hoid);
}

bool PG::can_discard_op(const MOSDOp& m) const {
  if (m.get_map_epoch() <
      peering_state.get_info().history.same_primary_since) {
    logger().debug("{} changed after {} dropping {} ",
                   __func__ , m.get_map_epoch(), m);
    return true;
  }

  if ((m.get_flags() & CEPH_OSD_FLAGS_DIRECT_READ)
    && !is_primary()
    && (m.get_map_epoch() <
        peering_state.get_info().history.same_interval_since))
    {
      // Note: the Objecter will resend on interval change without the primary
      // changing if it actually sent to a replica.  If the primary hasn't
      // changed since the send epoch, we got it, and we're primary, it won't
      // have resent even if the interval did change as it sent it to the primary
      // (us).
      return true;
    }

  // Note: the Objecter will resend on pg split
  // hence we can discard ops here.
  // Refer: https://github.com/ceph/ceph/pull/13235
  if (m.get_map_epoch() < peering_state.get_info().history.last_epoch_split) {
    logger().debug("{} pg split in {} dropping!", __func__,
        peering_state.get_info().history.last_epoch_split);
    return true;
  }
  return __builtin_expect(m.get_map_epoch()
      < peering_state.get_info().history.same_primary_since, false);
}

bool PG::is_degraded_or_backfilling_object(const hobject_t& soid) const {
  /* The conditions below may clear (on_local_recover, before we queue
   * the transaction) before we actually requeue the degraded waiters
   * in on_global_recover after the transaction completes.
   */
  if (peering_state.get_pg_log().get_missing().get_items().count(soid))
    return true;
  ceph_assert(!get_acting_recovery_backfill().empty());
  for (auto& peer : get_acting_recovery_backfill()) {
    if (peer == get_primary()) continue;
    auto peer_missing_entry = peering_state.get_peer_missing().find(peer);
    // If an object is missing on an async_recovery_target, return false.
    // This will not block the op and the object is async recovered later.
    if (peer_missing_entry != peering_state.get_peer_missing().end() &&
	peer_missing_entry->second.get_items().count(soid)) {
      if (peering_state.is_async_recovery_target(peer)) {
	continue;
      }
      return true;
    }
    // Object is degraded if after last_backfill AND
    // we are backfilling it
    if (is_backfill_target(peer) &&
        peering_state.get_peer_info(peer).last_backfill <= soid &&
        recovery_handler->backfill_state &&
	recovery_handler->backfill_state->get_last_backfill_started() >= soid &&
	recovery_backend->is_recovering(soid)) {
      return true;
    }
  }
  return false;
}

bool PG::should_send_op(
  pg_shard_t peer,
  const hobject_t &hoid)
{
  if (peer == get_primary())
    return true;
  bool should_send =
    (hoid.pool != (int64_t)get_info().pgid.pool() ||
     // An object has been fully pushed to the backfill target if and only if
     // hoid is not in the peer's missing set and either of the following
     // conditions is met:
     // 1. peer_info.last_backfill has passed "hoid"
     // 2. last_backfill_started has passed "hoid"
     hoid <= peering_state.get_peer_info(peer).last_backfill ||
     (has_backfill_state() && hoid <= get_last_backfill_started()));
  if (should_send &&
      hoid > peering_state.get_peer_info(peer).last_backfill &&
      recovery_backend->is_recovering(hoid)) {
    // last_backfill_started only marks that a push for "hoid" has been
    // enqueued, not that it has actually landed on the peer; until
    // peer_info.last_backfill itself passes "hoid" the push may still
    // be in flight, so ship an empty op rather than racing ahead of it.
    should_send = false;
  }
  if (unlikely(!should_send)) {
    ceph_assert(is_backfill_target(peer));
    logger().debug("{} issue_repop shipping empty opt to osd."
                   "{}, object {} beyond std::max(last_backfill_started, "
                   "peer_info[peer].last_backfill {})",
                   __func__, peer, hoid,
                   peering_state.get_peer_info(peer).last_backfill);
    return should_send;
  }
  if (peering_state.is_async_recovery_target(peer) &&
      peering_state.get_peer_missing(peer).get_items().count(hoid)) {
    should_send = false;
    logger().info("{}: {} shipping empty opt to osd.{}, object {}"
                  " which is pending recovery in async_recovery_targets",
                  *this, __func__, peer, hoid);
  }
  return should_send;
}

void PG::op_applied(const eversion_t &applied_version)
{
  logger().info("{}: op_applied version {}", __func__, applied_version);
  assert(applied_version != eversion_t());
  assert(applied_version <= peering_state.get_info().last_update);
  peering_state.local_write_applied(applied_version);

#if 0
  if (is_primary() && m_scrubber) {
    // if there's a scrub operation waiting for the selected chunk to be fully updated -
    // allow it to continue
    m_scrubber->on_applied_when_primary(recovery_state.get_last_update_applied());
  }
#endif
}

PG::interruptible_future<std::optional<PG::complete_op_t>>
PG::already_complete(const osd_reqid_t& reqid)
{
  eversion_t version;
  version_t user_version;
  int ret;
  std::vector<pg_log_op_return_item_t> op_returns;

  if (check_in_progress_op(
        reqid, &version, &user_version, &ret, &op_returns)) {
    complete_op_t dupinfo{
      user_version,
      version,
      ret};
    return backend->request_committed(reqid, version).then([dupinfo] {
      return seastar::make_ready_future<std::optional<complete_op_t>>(dupinfo);
    });
  } else {
    return seastar::make_ready_future<std::optional<complete_op_t>>(std::nullopt);
  }
}

void PG::remove_maybe_snapmapped_object(
  ceph::os::Transaction &t,
  const hobject_t &soid)
{
  t.remove(
    coll_ref->get_cid(),
    ghobject_t{soid, ghobject_t::NO_GEN, pg_whoami.shard});
  if (soid.snap < CEPH_MAXSNAP) {
    OSDriver::OSTransaction _t(osdriver.get_transaction(&t));
    int r = snap_mapper.remove_oid(soid, &_t);
    if (!(r == 0 || r == -ENOENT)) {
      logger().debug("{}: remove_oid returned {}", __func__, cpp_strerror(r));
      ceph_abort();
    }
  }
}

void PG::PGLogEntryHandler::remove(const hobject_t &soid) {
  LOG_PREFIX(PG::PGLogEntryHandler::remove);
  DEBUGDPP("remove {} on pglog rollback", *pg, soid);
  pg->remove_maybe_snapmapped_object(*t, soid);
}

void PG::PGLogEntryHandler::rollforward(const pg_log_entry_t &entry) {
  LOG_PREFIX(PG::PGLogEntryHandler::rollforward);
  DEBUGDPP("entry={}", *pg, entry);
  pg_log_trim::rollforward(this, entry, t);
}

void PG::PGLogEntryHandler::trim(const pg_log_entry_t &entry) {
  pg_log_trim::trim(this, entry, t);
}

void PG::PGLogEntryHandler::trim_after_remove(const pg_log_entry_t &entry) {
  pg_log_trim::trim_after_remove(this, entry, t);
}

void PG::PGLogEntryHandler::trim_rollback_object(
  const hobject_t &hoid,
  version_t gen,
  ceph::os::Transaction *t)
{
  LOG_PREFIX(PG::PGLogEntryHandler::trim_rollback_object);
  ceph_assert(!hoid.is_temp());
  DEBUGDPP("trim {} {}", *pg, hoid, gen);
  t->remove(
    pg->coll_ref->get_cid(),
    ghobject_t{hoid, gen, pg->pg_whoami.shard});
}

static crimson::osd::ECBackend &get_ec_backend(PG &pg) {
  // only the log entries of EC pools have rollback info
  auto* ec_backend = dynamic_cast<crimson::osd::ECBackend*>(&pg.get_backend());
  ceph_assert(ec_backend);
  return *ec_backend;
}

const ECUtil::stripe_info_t &PG::PGLogEntryHandler::ec_get_sinfo() {
  return get_ec_backend(*pg).ec_get_sinfo();
}

std::pair<gen_t, bool> PG::PGLogEntryHandler::omap_get_generation(
  const hobject_t &hoid)
{
  return get_ec_backend(*pg).omap_get_generation(hoid);
}

bool PG::PGLogEntryHandler::remove_ec_omap_journal_entry(
  const hobject_t &hoid,
  const ECOmapJournalEntry &entry)
{
  // The trimmer puts the entry's updates in t. Unlike BlueStore, the
  // crimson stores do not show t to reads before it commits, so keep the
  // entry for the reads until then.
  t->register_on_commit(
    new LambdaContext([pg=Ref<PG>(pg), hoid, entry](int) {
      get_ec_backend(*pg).remove_ec_omap_journal_entry(hoid, entry);
    }));
  return true;
}

void PG::PGLogEntryHandler::omap_trim_delete_from_journal(
  const hobject_t &hoid,
  const version_t version)
{
  get_ec_backend(*pg).omap_trim_delete_from_journal(hoid, version);
}

bool PG::PGLogEntryHandler::object_exists(const ghobject_t &oid) {
  // The trimmer asks this only for an object of a lost delete in the
  // ECOmapJournal. Crimson does not implement mark_unfound_lost (see
  // PG::mark_unfound_lost()), so it never makes a lost delete. The
  // handler is synchronous and cannot stat the store: when crimson
  // supports lost deletes, it must find out first if the object exists.
  ceph_abort_msg("crimson does not support lost deletes");
}

void PG::set_pglog_based_recovery_op(PglogBasedRecovery *op) {
  ceph_assert(!pglog_based_recovery_op);
  pglog_based_recovery_op = op;
}

void PG::reset_pglog_based_recovery_op() {
  pglog_based_recovery_op = nullptr;
}

void PG::cancel_pglog_based_recovery_op() {
  if (pglog_based_recovery_op) {
    pglog_based_recovery_op->cancel();
    reset_pglog_based_recovery_op();
  }
}

void PG::C_PG_FinishRecovery::finish(int r) {
  LOG_PREFIX(PG::C_PG_FinishRecovery::finish);
  auto &peering_state = pg.get_peering_state();
  if (peering_state.is_deleting() || !peering_state.is_clean()) {
    DEBUGDPP("raced with delete or repair", pg);
    return;
  }
  // When recovery is initiated by a repair, that flag is left on
  peering_state.state_clear(PG_STATE_REPAIR);
  if (this == pg.recovery_finisher) {
    peering_state.purge_strays();
    pg.recovery_finisher = nullptr;
    pg.publish_stats_to_osd();
    pg.scrubber.recovery_completed();
  } else {
    DEBUGDPP("stale recovery finsher", pg);
  }
}
bool PG::check_in_progress_op(
  const osd_reqid_t& reqid,
  eversion_t *version,
  version_t *user_version,
  int *return_code,
  std::vector<pg_log_op_return_item_t> *op_returns
  ) const
{
  return (
    projected_log.get_request(reqid, version, user_version, return_code,
                              op_returns) ||
    peering_state.get_pg_log().get_log().get_request(
      reqid, version, user_version, return_code, op_returns));
}

void PG::send_message_osd_cluster(int osd, MOSDPGPush* msg, epoch_t from_epoch)
{
  logger().debug("{}: MOSDPGPush from_epoch {} to osd.{}",
                 __func__, from_epoch, osd);
  if (whoami_shard().osd == osd) {
    // the rest of handle_push() may finish after this returns
    std::ignore =
      static_cast<ECRecoveryBackend&>(*recovery_backend).handle_push(msg);
  } else {
    std::vector wrapped_msg {
      std::make_pair(osd, static_cast<Message*>(msg))
    };
    send_message_osd_cluster(wrapped_msg, from_epoch);
  }
}

void PG::PGLogEntryHandler::partial_write(pg_info_t *info,
                                          eversion_t previous_version,
                                          const pg_log_entry_t &entry)
{
  assert(info != nullptr);
  if (entry.written_shards.empty() && info->partial_writes_last_complete.empty()) {
    return;
  }
  logger().debug("{}: version version={} written_shards={}"
                 " pwlc={} previous_version={}",
                 __func__,
                 entry.version,
                 entry.written_shards,
                 info->partial_writes_last_complete,
                 previous_version);
  const pg_pool_t &pool = pg->get_pool();
  for (shard_id_t shard : pool.nonprimary_shards) {
    // written_shards holds relative shard ids
    auto pwlc_iter = info->partial_writes_last_complete.find(shard);
    if (!entry.is_written_shard(pool.get_relative_shard(shard))) {
      if (pwlc_iter == info->partial_writes_last_complete.end()) {
	// 1st partial write since all logs were updated
	info->partial_writes_last_complete[shard] =
	  std::pair(previous_version, entry.version);

	continue;
      }
      auto &&[old_v,  new_v] = pwlc_iter->second;
      if (old_v == new_v) {
        if (old_v.version == eversion_t::max().version) {
	  // shard is backfilling or in async recovery, pwlc is
	  // invalid
          logger().debug("{}: pwlc invalid {}", __func__, shard);
	} else if (old_v.version >= entry.version.version) {
	  // Abnormal case - consider_adjusting_pwlc may advance pwlc
	  // during peering because all shards have updates but these
	  // have not been marked complete. At the end of peering
	  // partial_write catches up with these entries - these need
	  // to be ignored to preserve old_v.epoch
          logger().debug("{}: pwlc is ahead of entry {}", __func__, shard);
	} else {
	  old_v = previous_version;
	  new_v = entry.version;
	}
      } else if (new_v == previous_version) {
	// Subsequent partial write, contiguous versions
	new_v = entry.version;
      } else {
	// Subsequent partial write, discontiguous versions
        logger().debug("{}: cannot update shard {}", __func__, shard);
      }
    } else if (pwlc_iter != info->partial_writes_last_complete.end()) {
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // Log updated or shard absent, partial write entry is a no-op
      if (old_v.version == eversion_t::max().version) {
	// shard is backfilling or in async recovery, pwlc is invalid
        logger().debug("{}: pwlc invalid {}", __func__, shard);
      } else if (old_v.version >= entry.version.version) {
	// Abnormal case - see above
        logger().debug("{}: pwlc is ahead of entry {}", __func__, shard);
      } else {
	old_v = new_v = entry.version;
      }
    }
  }
  logger().debug("{}: after pwlc={}",
                 __func__, info->partial_writes_last_complete);
}

unsigned PG::get_scrub_priority()
{
  // a higher value -> a higher priority
  int64_t pool_scrub_priority =
    get_pgpool().info.opts.value_or(pool_opts_t::SCRUB_PRIORITY, (int64_t)0);
  return pool_scrub_priority > 0 ? pool_scrub_priority :
    crimson::common::local_conf().get_val<uint64_t>("osd_scrub_priority");
}

seastar::future<> PG::split_colls(
  spg_t child,
  int split_bits,
  int seed,
  const pg_pool_t *pool,
  ObjectStore::Transaction &t)
{
  LOG_PREFIX(PG::split_colls);
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  auto store = shard_services.get_store(store_index);
  const coll_t parent_coll = coll_ref->get_cid();
  const coll_t child_coll{child};
  const auto parent_mapper_oid = pgid.make_snapmapper_oid();
  const auto child_mapper_oid = child.make_snapmapper_oid();

  // Each PG has a snap mapper object of its own. The split moves the
  // clones that belong to the child, and the snap mapper keys of those
  // clones must follow: otherwise the child is not able to trim them,
  // while the parent is left with keys of objects it no longer holds.
  //
  // The keys are read from the store. So, first wait for the snap mapper
  // updates that were already submitted to be readable. No new ones are
  // expected: the split starts a new interval, and the client and the
  // snap-trim operations of the previous one were interrupted.
  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::flush>(store, coll_ref);

  const auto child_prefixes = SnapMapper::make_object_prefixes(
    split_bits, seed, child.pool(), child.shard);
  std::map<std::string, ceph::bufferlist> child_keys;
  auto select = [&](std::string_view key, std::string_view value) {
    if (SnapMapper::is_key_under_prefixes(key, child_prefixes)) {
      ceph::bufferlist bl;
      bl.append(value);
      child_keys.insert_or_assign(std::string{key}, std::move(bl));
    }
    return omap_iter_ret_t::NEXT;
  };
  // No 'on_conflict' handler is used, and the keys collected are never
  // discarded: when the store retries the read, it either continues
  // from where the previous attempt stopped (SeaStore's btree omap), or
  // starts over. Both are fine here: the keys are not being modified,
  // and a key that is seen twice is entered once.
  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store,
      coll_ref,
      parent_mapper_oid,
      ObjectStore::omap_iter_seek_t::min_lower_bound(),
      std::move(select), 0, nullptr
  ).handle_error(
    crimson::ct_error::enoent::handle([] {
      // no snap mapper object: no keys to move
      return omap_iter_ret_t::NEXT;
    }),
    crimson::ct_error::assert_all("snap mapper omap_iterate error"));
  DEBUGDPP("child {}: moving {} snap mapper keys",
           *this, child, child_keys.size());

  create_pg_collection(t, child, split_bits);
  t.split_collection(
    parent_coll,
    split_bits,
    seed,
    child_coll);
  init_pg_ondisk(t, child, pool);
  t.touch(child_coll, child_mapper_oid);
  if (!child_keys.empty()) {
    std::set<std::string> moved;
    for (const auto& [key, _] : child_keys) {
      moved.insert(key);
    }
    t.omap_setkeys(child_coll, child_mapper_oid, child_keys);
    t.omap_rmkeys(parent_coll, parent_mapper_oid, moved);
  }
  co_await crimson::os::with_store_do_transaction(
    store, coll_ref, std::move(t));
}

void PG::add_merge_source(
    spg_t source,
    core_id_t birth_shard,
    seastar::foreign_ptr<Ref<PG>> source_pg)
{
  LOG_PREFIX(PG::add_merge_source);
  auto wrapped =
    crimson::make_local_shared_foreign<Ref<PG>>(std::move(source_pg));
  auto [_, inserted] = merge_rendezvous.sources.emplace(
    source, std::make_pair(birth_shard, std::move(wrapped)));
  if (inserted) {
    DEBUG("target {} source {} arrived from shard {} ({} total)",
          get_pgid(), source, birth_shard,
          merge_rendezvous.sources.size());
    merge_rendezvous.arrivals.signal(1);
  } else {
    DEBUG("target {} source {} already registered, ignoring",
          get_pgid(), source);
  }
}

seastar::future<PG::merge_source_map_t>
PG::collect_merge_sources(std::size_t n)
{
  LOG_PREFIX(PG::collect_merge_sources);
  DEBUG("target {} waiting for {} sources ({} already arrived)",
        get_pgid(), n, merge_rendezvous.sources.size());
  try {
    co_await merge_rendezvous.arrivals.wait(n);
  } catch (const seastar::broken_semaphore&) {
    DEBUG("target {} merge rendezvous broken, aborting wait", get_pgid());
    co_return merge_source_map_t{};
  }
  ceph_assert(merge_rendezvous.sources.size() == n);
  auto sources = std::move(merge_rendezvous.sources);
  merge_rendezvous.sources.clear();
  co_return sources;
}

void PG::reset_merge_rendezvous()
{
  // Unblock any waiter in collect_merge_sources() with broken(); then
  // replace the semaphore so the next merge attempt starts at zero signals.
  merge_rendezvous.arrivals.broken();
  merge_rendezvous = merge_rendezvous_t{};
}

void PG::merge_from(
    merge_source_map_t& sources,
    PeeringCtx &rctx,
    unsigned split_bits,
    const pg_merge_meta_t& last_pg_merge_meta)
{
  LOG_PREFIX(PG::merge_from);
  DEBUG("target {}", get_pgid());

  std::map<spg_t, PeeringState*> source_states;
  for (auto& [pgid, entry] : sources) {
    auto& src_pg = entry.second;
    // as the classic OSD: the clients send their ops again, to the target
    src_pg->release_pg_backoffs();
    source_states.emplace(pgid, &src_pg->peering_state);
  }

  // Updates the target's PeeringState and stats (Synchronous)
  peering_state.merge_from(source_states, rctx, split_bits, last_pg_merge_meta);

  // We iterate through each source and move its objects into the target collection
  for (auto& [pgid, entry] : sources) {
    auto& src_pg = entry.second;
    auto src_coll = src_pg->get_collection_ref()->get_cid();
    auto dst_coll = coll_ref->get_cid();
    DEBUG("merging source {}", pgid);

    // Remove source-specific metadata objects that are no longer needed
    // now that the collections are being collapsed.
    rctx.transaction.remove(src_coll, src_pg->get_pgid().make_snapmapper_oid());
    rctx.transaction.remove(src_coll, src_pg->pgmeta_oid);
    // Move source collection into target collection.
    rctx.transaction.merge_collection(src_coll, dst_coll, split_bits);
  }

  // Adjust the collection and snap_mapper to reflect the
  // new, smaller PG count (reducing bitmask).
  rctx.transaction.collection_set_bits(coll_ref->get_cid(), split_bits);
  snap_mapper.update_bits(split_bits);
}

std::optional<hobject_t> PG::consider_updating_migration_watermark(
  std::set<hobject_t> &deleted, const eversion_t &version) {
  // TODO: Implement migration watermark logic
  return std::nullopt;  // For now, return empty
}

}
