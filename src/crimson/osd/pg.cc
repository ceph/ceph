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

#include <seastar/core/loop.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/later.hh>

#include "include/utime_fmt.h"

#include "common/Clock.h"
#include "common/hobject.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"

#include "osd/OSDMap.h"
#include "osd/osd_types_fmt.h"

#include "os/Transaction.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/failsafe_full_ratio.h"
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
    wait_for_active_blocker(this),
    wait_for_peered_blocker(this, true),
    wait_for_readable_blocker(this)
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
}

std::optional<pg_stat_t> PG::get_stats() const
{
  return pg_stats;
}

void PG::apply_stats(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats)
{
  peering_state.apply_op_stats(soid, delta_stats);
  recovery_handler->apply_backfill_stats(soid, delta_stats);
  scrubber.handle_op_stats(soid, delta_stats);
  publish_stats_to_osd();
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
  LOG_PREFIX(PG::find_unfound);
  if (!have_unfound()) {
    co_return;
  }
  const auto unfound = peering_state.get_num_unfound();
  // Ask the peers that we have not asked yet, but do not wait for what they
  // say: an object that they have makes recovery or backfill start again, see
  // PeeringState::Active::react(const MLogRec&). It does not matter if that
  // is before or after the event below.
  PeeringCtx rctx;
  peering_state.discover_all_missing(rctx);
  auto given_up = seastar::now();
  if (peering_state.is_backfilling()) {
    DEBUGDPP("{} unfound, giving up on backfill for now", *this, unfound);
    given_up = get_shard_services().start_operation<LocalPeeringEvent>(
      this,
      get_pg_whoami(),
      get_pgid(),
      epoch_started,
      epoch_started,
      PeeringState::UnfoundBackfill()).second;
  } else if (peering_state.is_recovering()) {
    DEBUGDPP("{} unfound, giving up on recovery for now", *this, unfound);
    given_up = get_shard_services().start_operation<LocalPeeringEvent>(
      this,
      get_pg_whoami(),
      get_pgid(),
      epoch_started,
      epoch_started,
      PeeringState::UnfoundRecovery()).second;
  }
  co_await interruptor::make_interruptible(
    get_shard_services().dispatch_context(
      store_index, get_collection_ref(), std::move(rctx)));
  co_await interruptor::make_interruptible(std::move(given_up));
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
      wait_for_readable_blocker.unblock();
    }
  }
}

bool PG::check_readable()
{
  if (shard_services.are_leases_given_up()) {
    return false;
  }
  if (peering_state.state_test(PG_STATE_WAIT) ||
      peering_state.state_test(PG_STATE_LAGGY)) {
    return false;
  }
  const auto mnow = shard_services.get_mnow();
  const auto readable_until = peering_state.get_readable_until();
  if (mnow <= readable_until) {
    return true;
  }
  logger().debug(
    "{}: {} mnow {} > readable_until {}",
    *this, __func__, mnow, readable_until);
  if (is_primary()) {
    peering_state.state_set(PG_STATE_LAGGY);
    get_clog_warn() << fmt::format(
      "PG {} marked LAGGY; acting [{}]",
      get_pgid().pgid, fmt::join(peering_state.get_acting(), ","));
    publish_stats_to_osd();
  }
  return false;
}

unsigned PG::get_target_pg_log_entries() const
{
  const unsigned local_num_pgs = shard_services.get_num_local_pgs();
  const unsigned local_target =
    local_conf().get_val<uint64_t>("osd_target_pg_log_entries_per_osd") /
    seastar::this_smp_shard_count();
  const unsigned min_pg_log_entries =
    local_conf().get_val<uint64_t>("osd_min_pg_log_entries");
  if (local_num_pgs > 0 && local_target > 0) {
    // target an even spread of our budgeted log entries across all
    // PGs.  note that while we only get to control the entry count
    // for primary PGs, we'll normally be responsible for a mix of
    // primary and replica PGs (for the same pool(s) even), so this
    // will work out.
    const unsigned max_pg_log_entries =
      local_conf().get_val<uint64_t>("osd_max_pg_log_entries");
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
  // Only the EC recovery backend gets here, from
  // ECCommon::RecoveryBackend::handle_recovery_push().
  static_cast<ECRecoveryBackend&>(*recovery_backend).on_local_recover(
    oid, recovery_info, is_delete, *t);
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
   * IO.  Only unblock wait_for_active_blocker if we actually became ACTIVE */
  if (peering_state.is_active()) {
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
  const eversion_t last_written = last_written_info.last_update;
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
  // prepare_info_keymap() asks to remove _fastinfo if last_update did not
  // increase. That is only needed if it went back: PGMeta::load() ignores a
  // _fastinfo that is not newer than _info. Keep it if last_update is the same,
  // as after each write to an EC pool when the log is rolled forward. SeaStore
  // looks through the whole stored log for a key that it has to remove, and
  // again in the next write if there is no _fastinfo to replace.
  if (!key_to_remove.empty() && info.last_update < last_written) {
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
    // A map that this PG has yet to handle may merge it with another PG,
    // which then waits for it. Stay until that map, without objects.
    for (epoch_t checked = 0;
         checked != shard_services.get_map()->get_epoch();) {
      checked = shard_services.get_map()->get_epoch();
      if (interruptor::make_interruptible(
            shard_services.takes_part_in_merge(
              pgid, get_osdmap_epoch(), checked)).get()) {
        DEBUGDPP("all objs removed, but {} is about to merge", *this, pgid);
        return {next, true};
      }
    }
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
    const std::chrono::milliseconds debug_delay{
      local_conf().get_val<uint64_t>("crimson_osd_debug_pg_removal_delay")};
    removal.emplace(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(store_index),
        coll_ref,
        t.claim_and_reset()).then([debug_delay] {
        return debug_delay.count() ?
          seastar::sleep(debug_delay) : seastar::now();
      }).then([this] {
        return shard_services.remove_pg(pgid);
      }));
    shard_services.track_pg_change(removal->get_future());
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
  kick_snap_trim("clean");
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
    // The pool of a temp object is negative, so they all come first. Stop at
    // the first other one, and do not read the rest of the PG.
    bool done = objs.empty();
    for (auto &obj : objs) {
      if (!obj.hobj.is_temp()) {
        done = true;
        break;
      }
      t.remove(coll_ref->get_cid(), obj);
    }
    if (done) {
      if (!t.empty()) {
        co_await crimson::os::with_store_do_transaction(
          shard_services.get_store(store_index),
          coll_ref, std::move(t));
      }
      break;
    }
    _next = next;
    if (t.get_num_ops() >= max_size) {
      co_await crimson::os::with_store_do_transaction(
        shard_services.get_store(store_index),
        coll_ref, t.claim_and_reset());
    }
  }
}

PG::interruptible_future<> PG::remove_obsolete_rollback_objs(
  const hobject_t begin, const hobject_t end)
{
  LOG_PREFIX(PG::remove_obsolete_rollback_objs);
  // Until the PG is active, the version is that of an earlier interval, and
  // peering may have rewound the log to before it.
  if (!get_pool().require_rollback() || !is_active()) {
    co_return;
  }
  const version_t trimmed_to =
    peering_state.get_last_rollback_info_trimmed_to_applied().version;
  constexpr uint64_t max_listed = 512;
  const uint64_t max_ops = local_conf()->osd_target_transaction_size;

  auto cursor = begin.is_min() ?
    ghobject_t{} : ghobject_t{begin, 0, pgid.shard};
  const auto gend = end.is_max() ?
    ghobject_t::get_max() : ghobject_t{end, 0, pgid.shard};
  ceph::os::Transaction t;
  uint64_t removed = 0;
  while (cursor < gend) {
    auto [objs, next] = co_await interruptor::make_interruptible(
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
        shard_services.get_store(store_index),
        coll_ref, cursor, gend, max_listed, 0));
    if (objs.empty()) {
      break;
    }
    for (const auto &obj : objs) {
      if (obj.is_no_gen() || obj.hobj.is_temp() ||
          obj.generation >= trimmed_to) {
        continue;
      }
      DEBUGDPP("removing {}, trimmed to {}", *this, obj, trimmed_to);
      t.remove(coll_ref->get_cid(), obj);
      ++removed;
      if (t.get_num_ops() >= max_ops) {
        co_await interruptor::make_interruptible(
          crimson::os::with_store_do_transaction(
            shard_services.get_store(store_index),
            coll_ref, t.claim_and_reset()));
      }
    }
    if (!t.empty()) {
      co_await interruptor::make_interruptible(
        crimson::os::with_store_do_transaction(
          shard_services.get_store(store_index),
          coll_ref, t.claim_and_reset()));
    }
    cursor = next;
  }
  if (removed) {
    INFODPP("removed {} obsolete rollback objects in [{}, {}), trimmed to {}",
            *this, removed, begin, end, trimmed_to);
  }
}

PG::interruptible_future<seastar::stop_iteration> PG::trim_snap(
  snapid_t to_trim,
  bool needs_pause)
{
  using result_t = SnapTrimEvent::result_t;
  auto result = result_t::more;
  while (result == result_t::more) {
    logger().debug("{}: going to start SnapTrimEvent, to_trim={}",
                   *this, to_trim);
    result = co_await shard_services.start_operation_may_interrupt<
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
        return seastar::make_ready_future<result_t>(result_t::stopped);
      })
    );
  }
  // Trim failed (corrupt clone or ENOENT), or the PG can not trim any more.
  // Leave the snap queued and stop. Classic snap trimming goes to
  // NotTrimming and keeps the error.
  if (result == result_t::stopped) {
    logger().debug("{}: stopped, leaving snap {} queued", *this, to_trim);
    co_return seastar::stop_iteration::yes;
  }
  logger().debug("{}: trimmed snap={}", *this, to_trim);
  snap_trimq.erase(to_trim);
  if (!snap_trimq_repeat.erase(to_trim)) {
    // a re-trimmed snap was already purged by the monitor: not to be
    // reported as purged again
    co_await mark_snap_purged(to_trim);
  }
  co_return seastar::stop_iteration::no;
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
  recovery_handler->on_active_actmap();
  initiate_snap_trim();
}

void PG::initiate_snap_trim()
{
  logger().debug("{}: {} snap_trimq={}", *this, __func__, snap_trimq);

  // Kick snap trim if active and clean
  if (can_trim_snaps()) {
    if (peering_state.state_test(PG_STATE_SNAPTRIM)) {
      logger().debug("{}: {} already trimming.", *this, __func__);
      return;
    }
    // Temporary: defer snap trimming while scrubbing, until the full scrub
    // scheduling code (including is_scrub_queued_or_active()) is merged.
    // (mark https://tracker.ceph.com/issues/76428 as solved once fixed).
    if (peering_state.state_test(PG_STATE_SCRUBBING)) {
      logger().info("{}: {} scrubbing, deferring snap trim", *this, __func__);
      return;
    }
    if (snap_trimq.empty()) {
      return;
    }
    // Clear only when a new trim run starts. A map can arrive while a
    // failed run is still in trim_snap(), and clearing the flag there
    // hides the error from that run. on_change() is the other clearer,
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
        } else {
          // on_clean() can have come before this run ended
          kick_snap_trim("clean again");
        }
        return seastar::now();
      });
    }, [this](std::exception_ptr eptr) {
      logger().debug("{}: snap trimming interrupted", *this);
    }, pg_ref, pg_ref->get_osdmap_epoch()).finally([pg_ref, this] {
      publish_stats_to_osd();
    });
  } else {
    // A run that is in progress stops by itself, and clears PG_STATE_SNAPTRIM.
    logger().debug("{}: not clean or nosnaptrim is set, skipping snap trim",
                   *this);
  }
}

void PG::kick_snap_trim(std::string_view reason)
{
  // Scrub completion may try to resume snaptrim during PG shutdown. No
  // operation can be started any more some time before that.
  if (stopping || shard_services.is_stopping()) {
    return;
  }
  if (can_trim_snaps()
      && !snap_trimq.empty()
      && !peering_state.state_test(PG_STATE_SNAPTRIM)) {
    logger().info("{}: {}, retriggering snap trim", *this, reason);
    (void) shard_services.start_operation<SnapTrimInitiate>(this);
  }
}

void PG::filter_snapc(std::vector<snapid_t>& snaps) const
{
  const auto& purged_snaps = peering_state.get_info().purged_snaps;
  std::erase_if(snaps, [this, &purged_snaps](snapid_t snap) {
    return snap_trimq.contains(snap) || purged_snaps.contains(snap);
  });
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
  // PG: earlier versions left the keys of the clones that a PG split moved
  // to the child in the parent's object, and a merge copies the keys of the
  // sources before their clones are in this PG. Snap trimming never sees
  // such keys (it only looks under the PG's hash prefixes), so they must not
  // be reported.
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

bool PG::try_reserve_recovery_space(
  int64_t primary_num_bytes, int64_t local_num_bytes, int64_t num_objects,
  bool pool_migration)
{
  LOG_PREFIX(PG::try_reserve_recovery_space);
  unreserve_recovery_space();
  if (local_conf()->osd_debug_skip_full_check_in_backfill_reservation) {
    return true;
  }
  if (is_backfill_full()) {
    INFODPP("backfill reservation rejected: too full", *this);
    return false;
  }
  if (pool_migration) {
    // Its data arrives as writes, which add_backfilled_bytes() does not see.
    // Crimson does not migrate pools yet.
    return true;
  }

  // As OSDService::tentative_backfill_full() of classic: the osdmap does not
  // show yet what this backfill and those that are accepted will bring in.
  // It also has only the average of all shards of the store.
  if (!num_objects) {
    num_objects = get_info().stats.stats.sum.num_objects;
  }
  const auto expected = get_shard_num_bytes(primary_num_bytes, num_objects);
  const auto present = get_shard_num_bytes(local_num_bytes, num_objects);
  // the same ratio as in OSD::calc_full_state()
  const auto osdmap = get_osdmap();
  double max_ratio = std::max<double>(
    osdmap->get_backfillfull_ratio(), osdmap->get_nearfull_ratio());
  if (osdmap->get_nearfull_ratio() <= 0) {
    max_ratio = std::max<double>(
      crimson::common::get_failsafe_full_ratio(), osdmap->get_full_ratio());
  }
  auto& space = shard_services.get_store_space(get_store_index());
  if (!backfill_reservation.try_reserve(space, expected, present, max_ratio)) {
    INFODPP("backfill reservation rejected: too full for this backfill, "
            "{} of {} bytes are here, {} bytes are reserved for others",
            *this, present, expected, space.get_reserved());
    return false;
  }
  DEBUGDPP("{} of {} bytes are here, now {} bytes are reserved",
           *this, present, expected, space.get_reserved());
  return true;
}

/// Whether the store is so full that data of a recovery must not be written
/// any more. As in classic, the OSD aborts then: the store has no better way
/// out when it has no space at all.
///
/// Only the part of the store that has this PG's data counts. The full state
/// that the OSD reports, see OSD::calc_full_state(), is failsafe as soon as one
/// shard of SeaStore is full, and others may have a lot of space left.
bool PG::check_failsafe_full()
{
  LOG_PREFIX(PG::check_failsafe_full);
  // the same ratio as in OSD::calc_full_state()
  const auto osdmap = get_osdmap();
  const double max_ratio = std::max<double>({
    crimson::common::get_failsafe_full_ratio(),
    osdmap->get_full_ratio(),
    osdmap->get_backfillfull_ratio(),
    osdmap->get_nearfull_ratio()});
  const double ratio =
    shard_services.get_store_space(get_store_index()).get_used_ratio();
  if (ratio <= max_ratio) {
    return false;
  }
  ERRORDPP("{:.2f}% of the store, or of this shard of it, are in use, "
           "the limit is {:.2f}%",
           *this, ratio * 100, max_ratio * 100);
  return true;
}

int64_t PG::get_shard_num_bytes(int64_t num_bytes, int64_t num_objects) const
{
  const auto* sinfo = get_backend().get_stripe_info();
  if (!sinfo) {
    return num_bytes;
  }
  // As in classic, one more chunk for each object: it is not known how each
  // of them is rounded up
  return num_bytes / static_cast<int64_t>(sinfo->get_k()) +
    static_cast<int64_t>(sinfo->get_chunk_size()) * num_objects;
}

void PG::add_backfilled_bytes(int64_t stored_bytes)
{
  if (!is_remote_backfilling() || !stored_bytes) {
    return;
  }
  backfill_reservation.add_present(stored_bytes);
  const auto* sinfo = get_backend().get_stripe_info();
  const int64_t num_bytes = stored_bytes *
    (sinfo ? static_cast<int64_t>(sinfo->get_k()) : 1);
  peering_state.update_stats([num_bytes](auto&, auto& stats) {
    auto& sum = stats.stats.sum;
    sum.num_bytes = std::max<int64_t>(0, sum.num_bytes + num_bytes);
    return false;
  });
}

bool PG::waits_for_recovery(const hobject_t& soid, bool also_async) const
{
  if (is_unreadable_object(soid)) {
    return true;
  }
  // missing_loc does not have an object that only backfill recovers
  if (!peering_state.get_missing_loc().needs_recovery(soid)) {
    return false;
  }
  return is_degraded_or_backfilling_object(soid) ||
    (also_async &&
     std::ranges::any_of(
       peering_state.get_async_recovery_targets(),
       [this, &soid](const auto& peer) {
	 return is_missing_on_peer(peer, soid);
       }));
}

PG::interruptible_future<bool> PG::do_recover_missing(
  const hobject_t& soid,
  const osd_reqid_t& reqid,
  bool also_async)
{
  LOG_PREFIX(PG::do_recover_missing);
  DEBUGDPP(
    "reqid {} check for recovery, {}",
    *this, reqid, soid);
  assert(is_primary());
  auto &missing_loc = peering_state.get_missing_loc();

  // The end of a recovery does not mean that the object has been recovered:
  // it can also fail or be cancelled. So look at the object again after each
  // wait.
  while (true) {
    if (!waits_for_recovery(soid, also_async)) {
      DEBUGDPP(
	"reqid {} nothing to recover {}",
	*this, reqid, soid);
      co_return false;
    }
    eversion_t ver;
    const bool needs_recovery = missing_loc.needs_recovery(soid, &ver);
    ceph_assert(needs_recovery);

    if (missing_loc.is_unfound(soid)) {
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
    } else {
      DEBUGDPP(
	"reqid {} object {} version {}, starting recovery",
	*this, reqid, soid, ver);
      auto [op, fut] =
	shard_services.start_operation<UrgentRecovery>(
	  soid, ver, this, shard_services, get_osdmap_epoch());
      co_await PG::interruptor::make_interruptible(std::move(fut));
    }
  }
}

PG::interruptible_future<bool> PG::recovers_failed_load(hobject_t soid)
{
  LOG_PREFIX(PG::recovers_failed_load);
  if (!is_primary()) {
    co_return false;
  }
  const hobject_t head = soid.get_head();
  if (is_unreadable_object(head) || is_unreadable_object(soid)) {
    DEBUGDPP("{} has become missing", *this, soid);
    co_return true;
  }
  // The recovery loads the object too. It fails as we did, but may not have
  // got to marking the object as missing yet.
  const hobject_t recovering =
    recovery_backend->is_recovering(head) ? head : soid;
  if (!recovery_backend->is_recovering(recovering)) {
    co_return false;
  }
  DEBUGDPP("{} is being recovered", *this, recovering);
  co_await interruptor::make_interruptible(
    recovery_backend->get_recovering(recovering).wait_for_recovered());
  co_return true;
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
    {
      bool saved_dispatching = peering_state.is_dispatching_peering_event();
      peering_state.set_dispatching_peering_event(true);
      // also if the shutdown interrupts a read of the event
      auto handled = seastar::defer([this, saved_dispatching]() noexcept {
	peering_state.set_dispatching_peering_event(saved_dispatching);
	peering_event_handled.broadcast();
      });
      peering_state.handle_event(
	evt.get_event(),
	&rctx);
    }
    peering_state.write_if_dirty(rctx.transaction);
    recover_outdated_copies();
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
  recover_outdated_copies();
}

void PG::recover_outdated_copies()
{
  if (shard_services.is_stopping() ||
      !recovery_backend->take_outdated_copies()) {
    return;
  }
  std::ignore = shard_services.start_operation<LocalPeeringEvent>(
    this, pg_whoami, pgid, get_osdmap_epoch(), get_osdmap_epoch(),
    PeeringState::DoRecovery{});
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

std::vector<pg_shard_t> PG::skip_rollback_on_backfill_targets(
  const hobject_t &head,
  const eversion_t &v,
  const hobject_t &clone)
{
  LOG_PREFIX(PG::skip_rollback_on_backfill_targets);
  std::vector<pg_shard_t> peers;
  if (!has_backfill_state()) {
    return peers;
  }
  for (const auto& peer : peering_state.get_backfill_targets()) {
    if (is_missing_on_peer(peer, clone) && should_send_op(peer, head)) {
      peers.push_back(peer);
    }
  }
  if (!peers.empty()) {
    DEBUGDPP("{} is rolled back to {}, which {} still miss",
             *this, head, clone, peers);
    peering_state.prepare_backfill_for_missing(head, v, peers);
    recovery_handler->backfill_state->expect_standalone_push(head);
  }
  return peers;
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
    if (entry.is_delete()) {
      recovery_backend->on_delete_logged(entry.soid);
    }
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

PG::interruptible_future<> PG::submit_temp_transaction(
  ObjectContextRef temp_obc,
  osd_op_params_t osd_op_p,
  ceph::os::Transaction txn)
{
  if (__builtin_expect(stopping, false)) {
    throw crimson::common::system_shutdown_exception();
  }
  ceph_assert(is_primary());
  ceph_assert(temp_obc->get_oid().is_temp());

  // The log and peering do not know temp objects: a new interval removes
  // them (see RecoveryBackend::on_peering_interval_change()), and so does a
  // restart (see clear_temp_objects()). So there is no log entry and no
  // version, and neither the order of the log nor submit_lock matters.
  osd_op_p.at_version = eversion_t{};
  osd_op_p.pg_trim_to = peering_state.get_pg_trim_to();
  osd_op_p.pg_committed_to = peering_state.get_pg_committed_to();
  osd_op_p.last_complete = peering_state.get_info().last_complete;

  auto [submitted, all_completed] = co_await backend->submit_transaction(
      peering_state.get_acting_recovery_backfill(),
      std::move(temp_obc),
      nullptr,
      nullptr,
      nullptr,
      std::move(txn),
      std::move(osd_op_p),
      peering_state.get_last_peering_reset(),
      get_osdmap_epoch(),
      std::vector<pg_log_entry_t>{},
      get_log());
  co_await std::move(submitted);
  co_await std::move(all_completed);
}

void PG::remove_temp_object(const hobject_t& temp_oid, epoch_t epoch_created)
{
  if (stopping) {
    // the restart removes it, and the gate is closed
    return;
  }
  temp_object_gate.dispatch_in_background(
    "remove_temp_object", *this,
    [this, temp_oid, epoch_created, ref=Ref<PG>{this}]() mutable {
      // The caller can be in an interruptible continuation of its own.
      return seastar::yield(
      ).then([this, temp_oid, epoch_created, ref=std::move(ref)]() mutable {
	return interruptor::with_interruption([this, temp_oid] {
	  logger().debug("{} remove_temp_object: {}", *this, temp_oid);
	  ceph::os::Transaction txn(min_peer_features());
	  txn.remove(coll_ref->get_cid(), ghobject_t{temp_oid});
	  osd_op_params_t params;
	  params.discard_temp_oid = temp_oid;
	  ObjectContextRef temp_obc = new ObjectContext(temp_oid);
	  temp_obc->obs.exists = true;
	  return submit_temp_transaction(
	    std::move(temp_obc), std::move(params), std::move(txn));
	}, [](std::exception_ptr) {
	  // the new interval has removed it, or the restart will
	  return seastar::now();
	}, ref, epoch_created);
      });
    });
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

PG::interruptible_future<PG::BackgroundProcessLock::guard_t>
PG::BackgroundProcessLock::lock() noexcept
{
  return lock_interruptible<interruptor>(mutex);
}

// We may need to rollback the ObjectContext on failed op execution.
// Copy the current obc data before mutating it in order to recover on failures.
std::pair<ObjectState, SnapSetContextRef>
duplicate_obc_data(const ObjectContextRef &obc) {
  ObjectState os = obc->obs;
  SnapSetContextRef ssc = new SnapSetContext(*obc->ssc);
  return {os, ssc};
}

PG::interruptible_future<> PG::complete_error_log(const ceph_tid_t& rep_tid,
                                         const eversion_t& version)
{
  auto result = interruptor::now();
  // Later writes can be in the log already. They may not be committed yet.
  auto last_complete = std::min(
    peering_state.get_info().last_complete, version);
  ceph_assert(log_entry_update_waiting_on.contains(rep_tid));
  auto& log_update = log_entry_update_waiting_on[rep_tid];
  ceph_assert(log_update.waiting_on.contains(pg_whoami));
  log_update.waiting_on.erase(pg_whoami);
  if (log_update.waiting_on.empty()) {
    log_update.all_committed.set_value();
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
  int result,
  ceph_tid_t rep_tid)
{
  // as with submit_executer, need to ensure that log numbering and submission
  // are atomic
  auto lock = co_await lock_interruptible<interruptor>(submit_lock);
  LOG_PREFIX(PG::submit_error_log);
  DEBUGDPP("{} rep_tid: {} result: {}",
	   *this, *m, rep_tid, result);
  const osd_reqid_t &reqid = m->get_reqid();
  mempool::osd_pglog::list<pg_log_entry_t> log_entries;
  log_entries.push_back(pg_log_entry_t(pg_log_entry_t::ERROR,
                                       obc->obs.oi.soid,
                                       get_next_version(),
                                       eversion_t(), 0,
                                       reqid, utime_t(),
                                       result));
  // for the reply to a resent request
  log_entries.back().set_op_returns(m->ops);
  if (!op_info.allows_returnvec()) {
    // The client gets the output of a write that has not changed anything, and
    // a resent request should get the same. But there can be a lot of it, for
    // example if there was a read before the op that failed, and the client
    // has not asked for it. Keep only what is small.
    //
    // With RETURNVEC all of it is logged, whatever its length, as on the
    // classic OSD. The limit in run_executer() is only for a write that has
    // changed something.
    for (auto &op_return : log_entries.back().op_returns) {
      if (op_return.bl.length() > local_conf()->osd_max_write_op_reply_len) {
	op_return.bl.clear();
      }
    }
  }
  const eversion_t version = log_entries.rbegin()->version;
  auto logged = submit_log_entries(std::move(log_entries), rep_tid);
  // Our place in the log is taken, so other writes of the PG can go on.
  lock.unlock();
  co_await std::move(logged);
  co_return version;
}

PG::interruptible_future<> PG::submit_log_entries(
  mempool::osd_pglog::list<pg_log_entry_t> log_entries,
  ceph_tid_t rep_tid)
{
  ceph_assert(is_primary());
  ceph_assert(!log_entries.empty());
  ceph_assert(log_entries.rbegin()->version >= projected_last_update);
  projected_last_update = log_entries.rbegin()->version;

  // On an EC pool, writes with an earlier version can still be waiting for
  // the reads they need. Every shard has to log our entries after those of
  // the earlier writes and before those of later ones, so let the backend
  // call this when it is our turn. It must not wait: the next write can be
  // sent as soon as it returns.
  //
  // If the interval changes first, the backend drops the function, which
  // breaks the promise. We are interrupted then, as after any wait.
  auto logged = seastar::make_lw_shared<seastar::promise<>>();
  auto logged_fut = logged->get_future();
  get_backend().call_write_ordered(
    [this, rep_tid, log_entries=std::move(log_entries),
     logged=std::move(logged)] {
      send_log_missing(log_entries, rep_tid);
      std::ignore = log_error_locally(log_entries).then([logged] {
	logged->set_value();
      });
    });
  co_await interruptor::make_interruptible(std::move(logged_fut));

  peering_state.update_trim_to();
}

seastar::future<std::pair<int, std::string>> PG::mark_unfound_lost(int what)
{
  using result_t = std::pair<int, std::string>;
  if (what != pg_log_entry_t::LOST_DELETE) {
    return seastar::make_ready_future<result_t>(
      get_pgpool().info.is_erasure()
      ? result_t{-EINVAL, "mode must be 'delete' for ec pool"}
      : result_t{-EOPNOTSUPP, "mode 'revert' is not supported by crimson-osd"});
  }
  Ref<PG> ref{this};
  return interruptor::with_interruption([this] {
    return delete_unfound_objects();
  }, [](std::exception_ptr) {
    return seastar::make_ready_future<result_t>(
      result_t{-EAGAIN, "the pg is peering again, not marking lost"});
  }, ref, get_osdmap_epoch()).finally([ref] {});
}

PG::interruptible_future<std::pair<int, std::string>>
PG::delete_unfound_objects()
{
  // see also PrimaryLogPG::mark_all_unfound_lost()
  LOG_PREFIX(PG::delete_unfound_objects);
  using result_t = std::pair<int, std::string>;
  struct lost_object_t {
    hobject_t oid;
    eversion_t version;
    RecoveryBackend::WaitForObjectRecoveryRef hold;
  };
  std::vector<lost_object_t> lost;
  // unfound objects that have to wait for another call
  unsigned skipped = 0;
  const ceph_tid_t rep_tid = shard_services.get_tid();
  {
    auto lock = co_await lock_interruptible<interruptor>(submit_lock);

    if (!peering_state.is_active()) {
      co_return result_t{-EAGAIN, "the pg is not active, try again"};
    }
    const auto& missing_loc = peering_state.get_missing_loc();
    const auto num_unfound = missing_loc.num_unfound();
    if (num_unfound == 0) {
      co_return result_t{0, "pg has no unfound objects"};
    }
    if (!peering_state.all_unfound_are_queried_or_lost(get_osdmap())) {
      co_return result_t{-EINVAL, fmt::format(
	"pg has {} unfound objects but we haven't probed all sources, "
	"not marking lost", num_unfound)};
    }
    if (peering_state.perform_deletes_during_peering()) {
      co_return result_t{
	-EOPNOTSUPP, "the osdmap does not have the recovery_deletes flag"};
    }

    mempool::osd_pglog::list<pg_log_entry_t> log_entries;
    const utime_t mtime = ceph_clock_now();
    eversion_t version = get_next_version();
    for (const auto& [oid, item] : missing_loc.get_needs_recovery()) {
      if (!missing_loc.is_unfound(oid)) {
	continue;
      }
      if (auto obc = obc_registry.maybe_get_cached_obc(oid);
	  obc && obc->is_request_pending()) {
	// From before the object was lost. The request must not write the
	// object after we have logged the delete.
	DEBUGDPP("{} is in use", *this, oid);
	++skipped;
	continue;
      }
      // Until all shards have the entries, a copy can still turn up, and
      // the primary logs them later than it sends them. Keep everyone from
      // recovering the object until then, be it with the copy or by deleting
      // it on a shard that does not have the entry yet.
      auto [recovering, added] = recovery_backend->add_recovering(oid);
      if (!added) {
	DEBUGDPP("{} is being recovered", *this, oid);
	++skipped;
	continue;
      }
      pg_log_entry_t e(
	pg_log_entry_t::LOST_DELETE, oid, version, item.need,
	0, osd_reqid_t(), mtime, 0);
      if (get_pgpool().info.require_rollback()) {
	e.mod_desc.try_rmobject(version.version);
      } else {
	e.mark_unrollbackable();
      }
      DEBUGDPP("{}", *this, e);
      log_entries.push_back(std::move(e));
      lost.push_back(lost_object_t{oid, version, &recovering});
      if (has_backfill_state()) {
	recovery_handler->backfill_state->expect_lost_delete(oid);
      }
      ++version.version;
    }
    if (lost.empty()) {
      co_return result_t{
	-EAGAIN, "the unfound objects are being recovered or in use, "
	"try again"};
    }
    // The object contexts stay: requests that wait for the objects have a
    // reference to them. See RecoveryBackend::local_recover_delete().

    // the next scrub counts the objects again
    peering_state.update_stats([](auto&, auto& stats) {
      stats.stats_invalid = true;
      return false;
    });
    co_await submit_log_entries(std::move(log_entries), rep_tid);
  }
  if (has_backfill_state()) {
    // before the client requests that wait for the objects can go on
    for (const auto& object : lost) {
      recovery_backend->on_delete_logged(object.oid);
      recovery_handler->backfill_state->on_lost_delete_logged(
	object.oid, object.version);
    }
  }
  co_await complete_error_log(rep_tid, lost.back().version);
  for (const auto& object : lost) {
    recovery_handler->abandon_recovery(object.oid, object.hold.get());
  }

  // What is left to do is to recover the deletes. This also wakes up the
  // client requests that wait for the objects.
  if (peering_state.is_backfilling() || peering_state.is_backfill_unfound()) {
    // backfill recovers only the objects that it pushes
    for (const auto& object : lost) {
      auto [op, recovered] = shard_services.start_operation<UrgentRecovery>(
	object.oid, object.version, this, shard_services, get_osdmap_epoch());
      co_await interruptor::make_interruptible(std::move(recovered));
    }
  }
  // Recovery or backfill goes on if the unfound objects have stopped it, or
  // are about to.
  std::ignore = shard_services.start_operation<LocalPeeringEvent>(
    this, pg_whoami, pgid, get_osdmap_epoch(), get_osdmap_epoch(),
    PeeringState::DoRecovery{});

  auto msg = fmt::format(
    "pg has {} objects unfound and apparently lost marking", lost.size());
  if (skipped) {
    msg += fmt::format(
      "; {} more are in use or being recovered, try again", skipped);
  }
  INFODPP("{}", *this, msg);
  co_return result_t{0, std::move(msg)};
}

void PG::send_log_missing(
  const mempool::osd_pglog::list<pg_log_entry_t> &log_entries,
  ceph_tid_t rep_tid)
{
  LOG_PREFIX(PG::send_log_missing);
  std::set<pg_shard_t> waiting_on{pg_whoami};
  std::vector<std::pair<int, Message*>> messages;
  for (const auto &peer: get_acting_recovery_backfill()) {
    if (peer == pg_whoami) {
      continue;
    }
    ceph_assert(peering_state.get_peer_missing().count(peer));
    ceph_assert(peering_state.has_peer_info(peer));
    waiting_on.insert(peer);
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
    messages.emplace_back(peer.osd, log_m.release());
  }

  // before sending: the replies look for it
  DEBUGDPP("inserting rep_tid {} waiting on {}", *this, rep_tid, waiting_on);
  log_entry_update_waiting_on.insert(
    std::make_pair(rep_tid,
                   log_update_t{std::move(waiting_on),
                                log_entries.rbegin()->version}));
  send_message_osd_cluster(messages, get_osdmap_epoch());
}

seastar::future<> PG::log_error_locally(
  mempool::osd_pglog::list<pg_log_entry_t> log_entries)
{
  // The backend can call us while it handles another op, inside that op's
  // interruption context, so this can neither use that context nor open one
  // of its own. Look for an interval change here instead.
  Ref<PG> ref{this};
  const epoch_t epoch = get_osdmap_epoch();
  // On EC pools the primary's own sub-write of an earlier op can still be
  // waiting for the snap mapper: keep this entry after its entries.
  // Hold the units until t is submitted below, or a later sub-write could
  // reach the store first, and a crash would leave a hole in the log.
  std::optional<seastar::semaphore_units<>> ec_log_order;
  if (auto *ec_backend = dynamic_cast<crimson::osd::ECBackend*>(&get_backend())) {
    ec_log_order = co_await ec_backend->order_local_log();
  }
  if (stopping || has_reset_since(epoch)) {
    // peering has settled the log without this entry
    co_return;
  }
  // Do not wait between these two. merge_new_log_entries() changes the log
  // in memory and puts the same change in t, so if an interval change
  // interrupted us in between, the log on disk would miss the entry.
  ceph::os::Transaction t;
  const eversion_t trim_to = peering_state.get_pg_trim_to();
  recovery_handler->on_log_trim(trim_to);
  peering_state.merge_new_log_entries(
    log_entries, t, trim_to,
    peering_state.get_pg_committed_to());
  auto committed = crimson::os::with_store_do_transaction(
    shard_services.get_store(store_index),
    get_collection_ref(), std::move(t));
  ec_log_order.reset();
  co_await std::move(committed);
}

PG::run_executer_fut PG::run_executer(
  OpsExecuter &ox,
  ObjectContextRef obc,
  const OpInfo &op_info,
  std::vector<OSDOp>& ops)
{
  LOG_PREFIX(PG::run_executer);
  auto rollbacker = ox.create_rollbacker(
    [obc_data = duplicate_obc_data(obc)](auto &obc) {
      obc->update_from(obc_data);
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

  // After a read error on an EC pool: can the request read what it has to
  // read before it writes? This is the last moment at which it can fail. A
  // request that got its lock before the error is not checked. A scrub that
  // reserves the object meanwhile waits for the request.
  if (backend->rmw_reads_must_be_checked() && obc->is_locked_for_excl()) {
    const int r = co_await ox.check_rmw_reads();
    if (r < 0) {
      INFODPP("object {} cannot be read for a partial write: error {}",
	      *this, ox.get_target(), r);
      // the ops themselves have worked, but the client must not take that for
      // an answer
      for (auto &op : ops) {
	op.outdata.clear();
      }
      co_await run_executer_fut(
	crimson::ct_error::input_output_error::make());
    }
  }

  // The output of a write goes into the log, for the reply to a resent
  // request. So it must not be large. This holds for each op of a request that
  // has changed something. See also PrimaryLogPG::execute_ctx().
  if (op_info.may_write() && op_info.allows_returnvec() && ox.has_changes()) {
    bool overflow = false;
    for (auto &op : ops) {
      if (op.outdata.length() > local_conf()->osd_max_write_op_reply_len) {
	DEBUGDPP("object {} op {} outdata overflow",
		 *this, ox.get_target(), op);
	op.rval = -EOVERFLOW;
	op.outdata.clear();
	overflow = true;
      }
    }
    if (overflow) {
      co_await run_executer_fut(
	crimson::ct_error::value_too_large::make());
    }
  }
  rollback_on_error.cancel();
}

void PG::request_new_interval()
{
  LOG_PREFIX(PG::request_new_interval);
  const auto want = peering_state.get_acting_for_new_interval();
  INFODPP("pg_temp {}", *this, want);
  // Not with the PG's own orderer: only the end of a peering event runs that.
  ShardServices::singleton_orderer_t o;
  shard_services.queue_want_pg_temp(o, pgid.pgid, want);
  shard_services.send_pg_temp(o);
  std::ignore = shard_services.run_orderer(std::move(o));
}

PG::submit_executer_fut PG::submit_executer(
  OpsExecuter &&ox,
  const std::vector<OSDOp>& ops) {
  LOG_PREFIX(PG::submit_executer);
  DEBUGDPP("", *this);

  // we need to build the pg log entries and submit the transaction
  // atomically to ensure log ordering
  auto lock = co_await lock_interruptible<interruptor>(submit_lock);

  auto [submitted, completed] = co_await std::move(
    ox
  ).flush_changes_and_submit(
    ops,
    snap_mapper,
    osdriver
  );
  co_return std::make_tuple(
    std::move(submitted).then_interruptible([lock=std::move(lock)] {}),
    std::move(completed));
}

PG::interruptible_future<MURef<MOSDOpReply>> PG::do_pg_ops(Ref<MOSDOp> m)
{
  LOG_PREFIX(PG::do_pg_ops);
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
  }).handle_exception_interruptible([FNAME, m, this](std::exception_ptr eptr) {
    if (IOInterruptCondition::is_interruption(eptr)) {
      return seastar::make_exception_future<MURef<MOSDOpReply>>(
	std::move(eptr));
    }
    // No op should throw this. If one does, answer: the client has no timeout.
    ERRORDPP("failed to execute {}: {}", *this, *m, eptr);
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), -EIO, get_osdmap_epoch(), 0, false);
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

RWState::State PG::get_lock_type(const OpInfo &op_info) const
{
  ceph_assert(op_info.get_flags());
  if (op_info.rwordered() && backend->rmw_reads_must_be_checked()) {
    // the check must not run while the object has writes in flight
    return RWState::RWEXCL;
  } else if (op_info.rwordered() && op_info.may_read()) {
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
  peering_state.update_replica_stats(stat);
}

PG::handle_rep_op_fut PG::handle_rep_op(Ref<MOSDRepOp> req)
{
  LOG_PREFIX(PG::handle_rep_op);
  DEBUGDPP("{}", *this, *req);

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
  // later via push. Must be computed before the snap mapper appends to txn.
  const bool transaction_applied = !txn.empty();
  if (req->discard_temp_oid != hobject_t{} && !transaction_applied) {
    // We got the temp object, but not the transaction that renames it.
    txn.remove(coll_ref->get_cid(), ghobject_t{req->discard_temp_oid});
  }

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

  eversion_t lcod;
  auto submit = [&] {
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

    // now: recovery can advance it before the caller of submit goes on
    lcod = peering_state.get_info().last_complete;

    // Together with the transaction: a new interval removes the temp
    // objects that it knows of.
    if (req->new_temp_oid != hobject_t{}) {
      add_temp_obj(req->new_temp_oid);
    }
    if (req->discard_temp_oid != hobject_t{}) {
      clear_temp_obj(req->discard_temp_oid);
    }

    return interruptor::make_interruptible(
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
  };

  auto commit_fut = interruptor::now();
  if (transaction_applied) {
    auto [submitted] = co_await update_snap_map_and_submit(
      log_entries, txn, submit);
    commit_fut = std::move(submitted);
  } else {
    commit_fut = submit();
  }

  peering_state.update_last_complete_ondisk(lcod);
  const auto map_epoch = get_osdmap_epoch();
  auto reply = crimson::make_message<MOSDRepOpReply>(
    req.get(), pg_whoami, 0,
    map_epoch, req->get_min_epoch(), CEPH_OSD_FLAG_ONDISK);
  reply->set_last_complete_ondisk(lcod);
  co_return handle_rep_op_ret(std::move(commit_fut), std::move(reply));
}

bool PG::has_clone_entries(
  const std::vector<pg_log_entry_t> &log_entries)
{
  return std::any_of(
    log_entries.begin(), log_entries.end(),
    [](const pg_log_entry_t &e) { return e.soid.snap < CEPH_MAXSNAP; });
}

void PG::update_snap_map(
  const std::vector<pg_log_entry_t> &log_entries,
  ObjectStore::Transaction& t)
{
  LOG_PREFIX(PG::update_snap_map);
  DEBUGDPP("", *this);
  for (const auto& entry : log_entries) {
    if (entry.soid.snap < CEPH_MAXSNAP) {
      auto _t = osdriver.get_transaction(&t);
      snap_mapper.update_snap_map(entry, &_t);
    }
  }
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
    // while all entries are in one of the two logs
    recovery_handler->on_log_trim(trim_to);
  }
  if (hset_history) {
    peering_state.update_hset(*hset_history);
  }
  auto last = logv.rbegin();
  if (is_primary() && last != logv.rend()) {
    DEBUGDPP("on primary, trimming projected log", *this);
    projected_log.skip_can_rollback_to_to_head();
    projected_log.trim(shard_services.get_cct(), last->version,
                       nullptr, nullptr, nullptr);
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
    update_stats(m->op.stats);
  }
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  const auto tid = m->op.tid;
  auto [committed] = co_await ec_backend->handle_rep_write_op(
    std::move(m),
    *this);
  // once this sub-write is in the log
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
  ).si_then([this](auto&& rep) {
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
    logger().error("{} : {} got reply {} on unknown tid {}",
      __func__, peering_state.get_info().pgid, *m, m->get_tid());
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
  // The commit of a delete can remove us from the PG map in the meantime.
  Ref<PG> ref{this};
  logger().info("PG {} {}", pgid, __func__);
  // Also if stopped before: a merge source may have arrived since
  reset_merge_rendezvous();
  if (stopping) {
    // by the PGAdvanceMap that the shutdown of the OSD made fail
    co_return;
  }
  stopping = true;

  context_registry_on_change();
  clear_primary_state();
  if (is_primary()) {
    clear_ready_to_merge();
  }

  cancel_local_background_io_reservation();
  cancel_remote_recovery_reservation();
  check_readable_timer.cancel();
  renew_lease_timer.cancel();
  clear_log_entry_maps();
  backend->on_actingset_changed(false);
  shard_services.get_objecter().cancel(
    pgid,
    std::make_exception_ptr(crimson::common::system_shutdown_exception{}));

  co_await merge_notify_gate.close();
  co_await pg_mapping_notify_gate.close();
  co_await temp_object_gate.close();
  co_await osdmap_gate.stop();
  co_await wait_for_active_blocker.stop();
  co_await wait_for_peered_blocker.stop();
  co_await wait_for_readable_blocker.stop();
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
  // before the requests are queued again
  shard_services.get_objecter().cancel(
    pgid,
    std::make_exception_ptr(
      crimson::common::actingset_changed(is_primary())));
  pg_mapping_notify_gate.dispatch_in_background(
    "set_pg_primary", *this,
    [this, primary=is_primary()] {
      return shard_services.set_pg_primary(pgid, primary);
    });
  wait_for_active_blocker.unblock();
  wait_for_peered_blocker.unblock();
  wait_for_readable_blocker.unblock();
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
  // is_primary() is about the new interval already. If we were the primary
  // until now, the backfill has to give back its throttle slots all the same.
  recovery_handler->cancel_backfill();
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
      is_backfill_target(peer) && is_missing_on_peer(peer, hoid)) {
    // last_backfill_started only marks that a push for "hoid" has been
    // enqueued, not that it has actually landed on the peer; the object
    // stays in the peer's missing set until it has. Ship an empty op rather
    // than racing ahead of the push. Do not ask whether the object is being
    // recovered: that can be for another peer, and this one, which has the
    // object already, would then never get this op.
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

std::optional<PG::complete_op_t>
PG::already_complete(const osd_reqid_t& reqid)
{
  eversion_t version;
  version_t user_version;
  int ret;
  std::vector<pg_log_op_return_item_t> op_returns;

  if (!check_in_progress_op(
        reqid, &version, &user_version, &ret, &op_returns)) {
    return std::nullopt;
  }
  // The backend does not know the errors that are only logged.
  auto logged = std::find_if(
    log_entry_update_waiting_on.begin(), log_entry_update_waiting_on.end(),
    [&version](const auto& update) {
      return update.second.version == version;
    });
  return complete_op_t{
    user_version,
    version,
    ret,
    std::move(op_returns),
    logged != log_entry_update_waiting_on.end()
      ? logged->second.all_committed.get_shared_future()
      : backend->request_committed(reqid, version)};
}

void PG::remove_maybe_snapmapped_object(
  ceph::os::Transaction &t,
  const hobject_t &soid)
{
  t.remove(
    coll_ref->get_cid(),
    ghobject_t{soid, ghobject_t::NO_GEN, pg_whoami.shard});
  clear_object_snap_mapping(t, soid);
}

void PG::clear_object_snap_mapping(
  ceph::os::Transaction &t,
  const hobject_t &soid)
{
  if (soid.snap < CEPH_MAXSNAP) {
    OSDriver::OSTransaction _t(osdriver.get_transaction(&t));
    int r = snap_mapper.remove_oid(soid, &_t);
    if (!(r == 0 || r == -ENOENT)) {
      logger().debug("{}: remove_oid returned {}", __func__, cpp_strerror(r));
      ceph_abort();
    }
  }
}

uint64_t PG::LogRollback::object_size_to_shard_size(
  const uint64_t size, shard_id_t shard) const
{
  return pg.get_backend().object_size_to_shard_size(size, shard);
}

coll_t PG::LogRollback::rollback_get_coll() const
{
  return pg.coll_ref->get_cid();
}

uint64_t PG::LogRollback::rollback_get_osd_features() const
{
  return pg.get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr);
}

void PG::LogRollback::rollback_set_snap_mapping(
  const hobject_t &hoid,
  const std::set<snapid_t> &snaps,
  ceph::os::Transaction *t)
{
  ceph_assert(hoid.snap < CEPH_MAXSNAP);
  pg.clear_object_snap_mapping(*t, hoid);
  OSDriver::OSTransaction _t(pg.osdriver.get_transaction(t));
  pg.snap_mapper.add_oid(hoid, snaps, &_t);
}

void PG::LogRollback::rollback_clear_snap_mapping(
  const hobject_t &hoid,
  ceph::os::Transaction *t)
{
  pg.clear_object_snap_mapping(*t, hoid);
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
  if (this == pg.recovery_finisher) {
    peering_state.purge_strays();
    pg.recovery_finisher = nullptr;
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
  // another shard of this PG can be on this OSD
  if (whoami_shard() == pg_shard_t(osd, msg->pgid.shard)) {
    // If the push completes a clone, handle_push() may wait for the snap
    // mapper before it applies the push. That part, the commit and the reply
    // run on after this returns, and nothing here needs them done.
    // The message comes with one reference, which is ours.
    std::ignore =
      static_cast<ECRecoveryBackend&>(*recovery_backend).handle_push(
	Ref<MOSDPGPush>{msg, false});
  } else {
    std::vector wrapped_msg {
      std::make_pair(osd, static_cast<Message*>(msg))
    };
    send_message_osd_cluster(wrapped_msg, from_epoch);
  }
}

unsigned PG::get_scrub_priority()
{
  // a higher value -> a higher priority
  int64_t pool_scrub_priority =
    get_pgpool().info.opts.value_or(pool_opts_t::SCRUB_PRIORITY, (int64_t)0);
  return pool_scrub_priority > 0 ? pool_scrub_priority :
    crimson::common::local_conf().get_val<uint64_t>("osd_scrub_priority");
}

bool PG::can_merge() const
{
  const auto &pool = get_pgpool().info;
  const unsigned pg_num = pool.get_pg_num();
  const unsigned pg_num_pending = pool.get_pg_num_pending();
  if (pg_num_pending >= pg_num || shard_services.can_merge_all_pgs()) {
    return true;
  }
  if (spg_t target;
      pgid.is_merge_source(pg_num, pg_num_pending, &target)) {
    return shard_services.can_merge_pgs(target, pgid);
  }
  std::set<spg_t> sources;
  pgid.is_split(pg_num_pending, pg_num, &sources);
  // One that is not here yet will find us here.
  return std::ranges::all_of(sources, [this](const spg_t &source) {
    return shard_services.can_merge_pgs(pgid, source);
  });
}

void PG::check_pending_merge()
{
  if (peering_state.is_acting(pg_whoami) && !can_merge()) {
    stop_merges_in_pool();
  }
}

void PG::stop_merges_in_pool()
{
  LOG_PREFIX(PG::stop_merges_in_pool);
  DEBUGDPP("asking the monitor", *this);
  // the monitor merges one PG at a time
  const pg_t source(get_pgpool().info.get_pg_num_pending(), pgid.pool());
  merge_notify_gate.dispatch_in_background(
    "stop_merges_in_pool", *this,
    [this, source] {
      return shard_services.send_stop_pool_merge(source);
    });
}

void PG::add_merge_source(
    epoch_t epoch,
    spg_t source,
    core_id_t birth_shard,
    seastar::foreign_ptr<Ref<PG>> source_pg)
{
  LOG_PREFIX(PG::add_merge_source);
  auto wrapped =
    crimson::make_local_shared_foreign<Ref<PG>>(std::move(source_pg));
  auto &rendezvous = merge_rendezvous[epoch];
  auto [_, inserted] = rendezvous.sources.emplace(
    source, std::make_pair(birth_shard, std::move(wrapped)));
  if (inserted) {
    DEBUG("target {} source {} arrived from shard {} for e{} ({} total)",
          get_pgid(), source, birth_shard, epoch,
          rendezvous.sources.size());
    rendezvous.arrivals.signal(1);
  } else {
    DEBUG("target {} source {} already registered, ignoring",
          get_pgid(), source);
  }
}

seastar::future<PG::merge_source_map_t>
PG::collect_merge_sources(epoch_t epoch, std::set<spg_t> expected)
{
  LOG_PREFIX(PG::collect_merge_sources);
  // PerShardState::break_merge_waits() may have been called already.
  if (shard_services.is_stopping()) {
    throw crimson::common::system_shutdown_exception();
  }
  auto &rendezvous = merge_rendezvous[epoch];
  DEBUG("target {} waiting for {} sources for e{} ({} already arrived)",
        get_pgid(), expected.size(), epoch, rendezvous.sources.size());
  try {
    co_await rendezvous.arrivals.wait(expected.size());
  } catch (const seastar::broken_semaphore&) {
    throw crimson::common::system_shutdown_exception();
  }
  auto node = merge_rendezvous.extract(epoch);
  if (node.empty()) {
    throw crimson::common::system_shutdown_exception();
  }
  auto sources = std::move(node.mapped().sources);
  ceph_assert(sources.size() == expected.size());
  for (const auto &source : expected) {
    ceph_assert(sources.contains(source));
  }
  co_return sources;
}

void PG::reset_merge_rendezvous()
{
  while (!merge_rendezvous.empty()) {
    auto node = merge_rendezvous.extract(merge_rendezvous.begin());
    // Unblock a waiter in collect_merge_sources()
    node.mapped().arrivals.broken();
  }
}

seastar::future<> PG::remove_from_store()
{
  LOG_PREFIX(PG::remove_from_store);
  const auto cid = coll_ref->get_cid();
  const auto snapmapper_oid = pgid.make_snapmapper_oid();
  const uint64_t max_objects = local_conf()->osd_target_transaction_size;

  std::size_t removed = 0;
  ghobject_t next;
  while (true) {
    auto [objects, after] = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::list_objects>(
        shard_services.get_store(store_index),
        coll_ref, next, ghobject_t::get_max(), max_objects, 0);
    if (shard_services.is_stopping()) {
      throw crimson::common::system_shutdown_exception();
    }
    if (objects.empty()) {
      break;
    }
    // As long as the collection is there, a start of the OSD loads the PG.
    ceph::os::Transaction t;
    for (const auto &obj : objects) {
      if (obj != pgmeta_oid && obj != snapmapper_oid) {
        t.remove(cid, obj);
        ++removed;
      }
    }
    if (!t.empty()) {
      co_await crimson::os::with_store_do_transaction(
        shard_services.get_store(store_index), coll_ref, std::move(t));
    }
    next = after;
  }

  ceph::os::Transaction t;
  t.remove(cid, snapmapper_oid);
  t.remove(cid, pgmeta_oid);
  t.remove_collection(cid);
  co_await crimson::os::with_store_do_transaction(
    shard_services.get_store(store_index), coll_ref, std::move(t));
  INFODPP("removed the pg with {} objects", *this, removed);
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
    source_states.emplace(
      pgid, src_pg->is_deleted() ? nullptr : &src_pg->peering_state);
  }

  // Updates the target's PeeringState and stats (Synchronous)
  peering_state.merge_from(source_states, rctx, split_bits, last_pg_merge_meta);

  // We iterate through each source and move its objects into the target collection
  for (auto& [pgid, entry] : sources) {
    auto& src_pg = entry.second;
    if (src_pg->is_deleted()) {
      WARN("source {} is missing", pgid);
      continue;
    }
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

/// The clone that a snap mapper entry is about, unless it is malformed
static std::optional<hobject_t> get_mapped_clone(
  const std::string &key,
  const ceph::bufferlist &value)
{
  try {
    auto p = value.cbegin();
    if (SnapMapper::is_mapping(key)) {
      SnapMapper::Mapping mapping;
      decode(mapping, p);
      return mapping.hoid;
    }
    SnapMapper::object_snaps object;
    decode(object, p);
    return object.oid;
  } catch (const ceph::buffer::error&) {
    return std::nullopt;
  }
}

/// The snapshots that a snap mapper entry is about, none if it is malformed
static std::set<snapid_t> get_mapped_snaps(
  const std::string &key,
  const ceph::bufferlist &value)
{
  try {
    auto p = value.cbegin();
    if (SnapMapper::is_mapping(key)) {
      SnapMapper::Mapping mapping;
      decode(mapping, p);
      return {mapping.snap};
    }
    SnapMapper::object_snaps object;
    decode(object, p);
    return object.snaps;
  } catch (const ceph::buffer::error&) {
    return {};
  }
}

seastar::future<> PG::rewrite_snap_mapper(
  crimson::os::BackendStore store,
  crimson::os::CollectionRef coll,
  ghobject_t oid,
  std::function<
    seastar::future<>(snap_mapper_entries_t&, ceph::os::Transaction&)> f)
{
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  constexpr std::size_t max_entries = 512;
  constexpr std::size_t max_bytes = 256 << 10;
  constexpr std::size_t max_group = 16;

  // The PG serves no I/O until this is done, and the OSD holds back client
  // requests with a newer map for all PGs. So do not wait for each commit:
  // submit the transactions in groups, each while the next group is read. A
  // group is read before it is submitted, as BlueStore makes a read wait for
  // the commits of all changes to the object.
  std::vector<ceph::os::Transaction> group;
  seastar::future<> committed = seastar::now();

  std::string last_key;
  for (bool more = true; more;) {
    if (shard_services.is_stopping()) {
      co_await std::move(committed);
      throw crimson::common::system_shutdown_exception();
    }
    snap_mapper_entries_t entries;
    std::size_t bytes = 0;
    // May run on the store's core or thread. If a read of SeaStore conflicts
    // with a write, it goes on from the last entries it passed, so what was
    // collected must be kept.
    auto collect = [&entries, &bytes](
      std::string_view key, std::string_view value) {
      const auto [it, inserted] = entries.try_emplace(std::string{key});
      if (inserted) {
        it->second.append(value);
        bytes += key.size() + value.size();
      }
      return entries.size() < max_entries && bytes < max_bytes
        ? omap_iter_ret_t::NEXT
        : omap_iter_ret_t::STOP;
    };
    const auto ret = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_iterate>(
        store,
        coll,
        oid,
        omap_iter_seek_t{last_key, omap_iter_seek_t::UPPER_BOUND},
        std::move(collect), 0, nullptr
    ).handle_error(
      crimson::ct_error::enoent::handle([] {
        return omap_iter_ret_t::NEXT;
      }),
      crimson::ct_error::assert_all("snap-mapper omap_iterate error"));
    more = ret == omap_iter_ret_t::STOP;
    if (!entries.empty()) {
      last_key = entries.rbegin()->first;
      ceph::os::Transaction t;
      co_await f(entries, t);
      if (!t.empty()) {
        group.push_back(std::move(t));
      }
    }
    if (group.size() == max_group || !more) {
      co_await std::move(committed);
      std::vector<seastar::future<>> commits;
      for (auto &t : group) {
        commits.push_back(crimson::os::with_store_do_transaction(
          shard_services.get_store(store_index), coll_ref, std::move(t)));
      }
      group.clear();
      committed = seastar::when_all_succeed(commits.begin(), commits.end());
    }
  }
  co_await std::move(committed);
}

seastar::future<> PG::split_snap_mapper(const std::set<spg_t> &children)
{
  LOG_PREFIX(PG::split_snap_mapper);
  const auto cid = coll_ref->get_cid();
  const auto snapmapper_oid = pgid.make_snapmapper_oid();
  std::size_t moved = 0, malformed = 0;
  co_await rewrite_snap_mapper(
    shard_services.get_store(store_index), coll_ref, snapmapper_oid,
    [&](snap_mapper_entries_t &entries, ceph::os::Transaction &t) {
      std::map<spg_t, snap_mapper_entries_t> to_children;
      std::set<std::string> to_remove;
      for (auto &[key, value] : entries) {
        const auto clone = get_mapped_clone(key, value);
        if (!clone) {
          ++malformed;
          continue;
        }
        const spg_t owner(
          get_pgpool().info.raw_pg_to_pg(
            pg_t(clone->get_hash(), pgid.pool())),
          pgid.shard);
        // Neither ours nor a child's: left behind when an earlier version
        // split this PG. A merge with the PG that has the clone needs it.
        if (!children.contains(owner)) {
          continue;
        }
        to_remove.insert(key);
        to_children[owner].emplace(key, std::move(value));
        ++moved;
      }
      for (const auto &[child, child_entries] : to_children) {
        t.omap_setkeys(cid, child.make_snapmapper_oid(), child_entries);
      }
      if (!to_remove.empty()) {
        t.omap_rmkeys(cid, snapmapper_oid, to_remove);
      }
      return seastar::now();
    });
  if (malformed > 0) {
    WARNDPP("ignored {} malformed snap mapper entries", *this, malformed);
  }
  DEBUGDPP("moved {} snap mapper entries to {} children",
           *this, moved, children.size());
}

/// A PG that takes part in a merge, as it is before the merge
struct merging_pg_t {
  spg_t pgid;
  unsigned split_bits;
  crimson::os::BackendStore store;
  crimson::os::CollectionRef coll;
  /// see PG::remove_from_store()
  bool removed = false;

  bool has(const hobject_t &clone) const {
    return clone.match(split_bits, pgid.ps());
  }
};

/// An earlier version left the snap mapper keys of the clones with the parent
/// when it split a PG. After a merge with the PG that has such a clone, they
/// count again. Returns the keys for which that would be wrong: those of
/// clones that are gone, and of clones that their own PG has other keys for.
/// 'entries' are from the snap mapper object of 'holder'.
///
/// A clone has one key by its name, with its snapshots, and one for each
/// snapshot. If a merge is repeated, only the first of them may have been
/// copied to the target, so that one alone does not make the others obsolete.
static seastar::future<std::set<std::string>> find_obsolete_keys(
  const std::vector<merging_pg_t> &pgs,
  const merging_pg_t &holder,
  const SnapMapper &snap_mapper,
  const std::map<std::string, ceph::bufferlist> &entries)
{
  constexpr std::size_t max_lookups = 32;
  using keys_by_clone_t = std::map<hobject_t, std::vector<std::string>>;

  std::map<const merging_pg_t*, keys_by_clone_t> left_behind;
  for (const auto &[key, value] : entries) {
    const auto clone = get_mapped_clone(key, value);
    if (!clone || holder.has(*clone)) {
      continue;
    }
    for (const auto &pg : pgs) {
      if (pg.has(*clone)) {
        left_behind[&pg][*clone].push_back(key);
        break;
      }
    }
  }

  std::set<std::string> obsolete;
  for (const auto &[pg, clones] : left_behind) {
    if (pg->removed) {
      for (const auto &[clone, keys] : clones) {
        obsolete.insert(keys.begin(), keys.end());
      }
      continue;
    }
    std::set<std::string> object_keys;
    for (const auto &[clone, keys] : clones) {
      object_keys.insert(snap_mapper.to_object_key(clone));
    }
    const auto known = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_get_values>(
        pg->store, pg->coll, pg->pgid.make_snapmapper_oid(), object_keys, 0
    ).handle_error(
      crimson::ct_error::enoent::handle([] {
        return crimson::os::FuturizedStore::Shard::omap_values_t{};
      }),
      crimson::ct_error::assert_all("snap-mapper omap_get_values error"));

    co_await seastar::max_concurrent_for_each(
      clones, max_lookups,
      [&, pg=pg](const auto &clone_and_keys) -> seastar::future<> {
        const auto &[clone, keys] = clone_and_keys;
        const auto object_key = snap_mapper.to_object_key(clone);
        if (const auto it = known.find(object_key); it != known.end()) {
          const auto snaps = get_mapped_snaps(it->first, it->second);
          for (const auto &key : keys) {
            const auto key_snaps = get_mapped_snaps(key, entries.at(key));
            if (key == object_key ||
                !std::includes(snaps.begin(), snaps.end(),
                               key_snaps.begin(), key_snaps.end())) {
              obsolete.insert(key);
            }
          }
          co_return;
        }
        const ghobject_t oid(clone, ghobject_t::NO_GEN, pg->pgid.shard);
        bool exists = co_await crimson::os::with_store<
          &crimson::os::FuturizedStore::Shard::exists>(
            pg->store, pg->coll, oid, 0
        ).handle_error(
          crimson::ct_error::assert_all("error looking up a clone"));
        // If a merge is repeated, SeaStore may already have moved the clone
        // to the target.
        const auto &target = pgs.front();
        if (!exists && pg != &target) {
          exists = co_await crimson::os::with_store<
            &crimson::os::FuturizedStore::Shard::exists>(
              target.store, target.coll, oid, 0
          ).handle_error(
            crimson::ct_error::assert_all("error looking up a clone"));
        }
        if (!exists) {
          obsolete.insert(keys.begin(), keys.end());
        }
      });
  }
  co_return obsolete;
}

seastar::future<> PG::merge_snap_mappers(
  merge_source_map_t &sources,
  unsigned old_pg_num)
{
  LOG_PREFIX(PG::merge_snap_mappers);
  const auto cid = coll_ref->get_cid();
  const auto snapmapper_oid = pgid.make_snapmapper_oid();

  std::vector<merging_pg_t> pgs;
  pgs.push_back({
    pgid, pgid.get_split_bits(old_pg_num),
    shard_services.get_store(store_index), coll_ref});
  for (auto &[src_pgid, entry] : sources) {
    auto &src_pg = entry.second;
    pgs.push_back({
      src_pgid, src_pgid.get_split_bits(old_pg_num),
      shard_services.get_store(src_pg->get_store_index()),
      src_pg->get_collection_ref(), src_pg->is_deleted()});
  }

  // Snap trimming stops with an error at a clone that does not exist.
  std::size_t removed = 0;
  const auto &target = pgs.front();
  co_await rewrite_snap_mapper(
    target.store, target.coll, snapmapper_oid,
    [&](snap_mapper_entries_t &entries, ceph::os::Transaction &t)
    -> seastar::future<> {
      const auto obsolete =
        co_await find_obsolete_keys(pgs, target, snap_mapper, entries);
      if (!obsolete.empty()) {
        removed += obsolete.size();
        t.omap_rmkeys(cid, snapmapper_oid, obsolete);
      }
    });
  DEBUGDPP("removed {} obsolete snap mapper entries", *this, removed);

  for (std::size_t i = 1; i < pgs.size(); ++i) {
    const auto &source = pgs[i];
    if (source.removed) {
      continue;
    }
    std::size_t copied = 0, skipped = 0;
    co_await rewrite_snap_mapper(
      source.store, source.coll, source.pgid.make_snapmapper_oid(),
      [&](snap_mapper_entries_t &entries, ceph::os::Transaction &t)
      -> seastar::future<> {
        const auto obsolete =
          co_await find_obsolete_keys(pgs, source, snap_mapper, entries);
        skipped += std::erase_if(entries, [&](const auto &entry) {
          return obsolete.contains(entry.first) ||
            !get_mapped_clone(entry.first, entry.second);
        });
        if (!entries.empty()) {
          copied += entries.size();
          t.omap_setkeys(cid, snapmapper_oid, entries);
        }
      });
    DEBUGDPP("copied {} snap mapper entries of {}, skipped {}",
             *this, copied, source.pgid, skipped);
  }
}

std::optional<hobject_t> PG::consider_updating_migration_watermark(
  std::set<hobject_t> &deleted, const eversion_t &version) {
  // TODO: Implement migration watermark logic
  return std::nullopt;  // For now, return empty
}

}
