// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <algorithm>
#include <optional>
#include <stdexcept>

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <seastar/core/future.hh>
#include <seastar/core/do_with.hh>

#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "osd/osd_types_fmt.h"
#include "replicated_recovery_backend.h"
#include "msg/Message.h"

SET_SUBSYS(osd);

using std::less;
using std::map;
using std::string;

namespace crimson::osd {

ReplicatedRecoveryBackend::ReplicatedRecoveryBackend(
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  PGBackend* backend)
    : RecoveryBackend(pg, shard_services, coll, pg.get_store_index(), backend)
{}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::recover_object(
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::recover_object);
  DEBUGDPP("{}, {}", pg, soid, need);
  // always add_recovering(soid) before recover_object(soid)
  assert(is_recovering(soid));
  // start tracking the recovery of soid
  return maybe_pull_missing_obj(soid, need).then_interruptible([FNAME, this, soid, need] {
    DEBUGDPP("loading obc: {}", pg, soid);
    return pg.obc_loader.with_obc<RWState::RWREAD>(soid,
      [FNAME, this, soid, need](auto head, auto obc)
      -> interruptible_future<> {
      if (soid.is_snap() && pg.is_missing_object(soid.get_head())) {
	// The primary has lost the head since this recovery was started, and
	// with it the snaps of the clone. All callers recover the head first
	// when they try again.
	DEBUGDPP("the head of {} is missing", pg, soid);
	pg.get_recovery_handler()->abandon_recovery(soid);
	return interruptor::now();
      }
      if (!obc->obs.exists) {
	// XXX: this recovery must be triggered by backfills and the corresponding
	//      object must have been deleted by some client request after the object
	//      is enqueued for push but before the lock is acquired by the recovery.
	if (is_lost_on_primary(soid)) {
	  ERRORDPP("obj={}, v={} not found on primary", pg, soid, need);
	  on_load_failure(soid, need);
	  return interruptor::now();
	}
	DEBUGDPP("obj={}, v={} not found on primary, removing it from the peers",
		 pg, soid, need);
	return recover_deleted_by_client(soid, need);
      }
      DEBUGDPP("loaded obc: {}", pg, obc->obs.oi.soid);
      auto& recovery_waiter = get_recovering(soid);
      recovery_waiter.obc = obc;
      recovery_waiter.obc->wait_recovery_read();
      return maybe_push_shards(head, soid, need);
    }, false).handle_error_interruptible(
      crimson::osd::PG::load_obc_ertr::all_same_way(
	[FNAME, this, soid, need](auto& code) {
      ERRORDPP("saw error code {} for the primary's own copy of {}",
	       pg, code, soid);
      on_load_failure(soid, need);
      return seastar::now();
    }));
  });
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::maybe_push_shards(
  const crimson::osd::ObjectContextRef &head_obc,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::maybe_push_shards);
  const eversion_t version = get_recovering(soid).obc->obs.oi.version;
  return seastar::do_with(
    get_shards_to_push(soid),
    [this, need, soid, head_obc](auto &shards) {
    return interruptor::parallel_for_each(
      shards,
      [this, need, soid, head_obc](auto shard) {
      return prep_push_to_replica(soid, need, shard
      ).then_interruptible([this, soid, shard](auto push) {
        auto msg = crimson::make_message<MOSDPGPush>();
        msg->from = pg.get_pg_whoami();
        msg->pgid = pg.get_pgid();
        msg->map_epoch = pg.get_osdmap_epoch();
        msg->min_epoch = pg.get_last_peering_reset();
        msg->is_repair = pg.get_peering_state().is_repair();
        msg->pushes.push_back(std::move(push));
        msg->set_priority(pg.get_recovery_op_priority());
        seastar::future<> push_future = get_recovering(soid).wait_for_pushes(shard);
        return interruptor::make_interruptible(
            shard_services.send_to_osd(shard.osd,
                                       std::move(msg),
                                       pg.get_osdmap_epoch()))
        .then_interruptible(
          [push_future = std::move(push_future)]() mutable {
          return std::move(push_future);
        });
      });
    });
  }).then_interruptible([FNAME, this, soid] {
    auto &recovery = get_recovering(soid);
    if (auto push_info = recovery.pushing.begin();
        push_info != recovery.pushing.end()) {
      pg.get_recovery_handler()->on_global_recover(soid,
                                                   push_info->second.stat,
                                                   false);
    } else if (recovery.pull_info) {
      // no push happened (empty get_shards_to_push()) but pull actually did
      pg.get_recovery_handler()->on_global_recover(soid,
                                                   recovery.pull_info->stat,
                                                   false);
    } else {
      DEBUGDPP("no shard misses {} any more", pg, soid);
      pg.get_recovery_handler()->abandon_recovery(soid);
    }
    return seastar::make_ready_future<>();
  }).handle_exception_interruptible([FNAME, this, soid, version](auto e) {
    // This is not called if the interval has changed, so what failed is a read
    // of the primary's own copy. Trying again would not help. As in the
    // classic OSD, the primary misses the object from now on.
    ERRORDPP("cannot read the primary's own copy of {}: {}", pg, soid, e);
    pg.get_clog_error() << pg.get_pgid() << " missing primary copy of "
                        << soid << ", will try copies on other OSDs";
    on_load_failure(soid, version);
    return seastar::now();
  });
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::maybe_pull_missing_obj(
  hobject_t soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::maybe_pull_missing_obj);
  DEBUGDPP("{}, {}", pg, soid, need);
  // if the object is not missing, there is nothing to pull
  bool pulled = !pg.is_missing_object(soid);
  while (!pulled) {
    // Only a clone needs its head, for the snap set. Do not load a head that
    // is to be pulled: the primary may have an old or damaged copy of it.
    auto head_manager = pg.obc_loader.get_obc_manager(
      soid.get_head(), false /* resolve_clone */);
    crimson::osd::ObjectContextRef head;
    if (soid.is_snap()) {
      const bool loaded = co_await pg.obc_loader.load_and_lock(
        head_manager, RWState::RWREAD
      ).si_then([]() -> bool {
        return true;
      }).handle_error_interruptible(
        crimson::osd::PG::load_obc_ertr::all_same_way(
          [](const auto&) -> bool {
          return false;
        })
      );
      if (!loaded) {
        // marks the head as missing, and the next attempt starts with that
        on_load_failure(soid, need);
        throw std::runtime_error(
          fmt::format("cannot load the head of {}", soid));
      }
      if (pg.is_missing_object(soid.get_head())) {
        // since this recovery was started
        throw std::runtime_error(
          fmt::format("the head of {} is missing", soid));
      }
      head = head_manager.get_head_obc();
    }
    if (pg.get_peering_state().get_missing_loc()
          .get_locations(soid).empty()) {
      // The source of the last attempt has gone down, or does not have the
      // object after all, and there is no other. Fail, so that our caller
      // ends the recovery: the object is unfound now, which everyone who
      // needs it checks before starting another one.
      WARNDPP("no source is left for {}", pg, soid);
      throw std::runtime_error(
        fmt::format("no source is left for {}", soid));
    }
    auto& recovery_waiter = get_recovering(soid);
    // from the last attempt, if that was answered at all
    recovery_waiter.obc.reset();
    auto& pull_info = recovery_waiter.pull_info.emplace();
    PullOp pull_op;
    prepare_pull(head, pull_op, pull_info, soid, need);
    head_manager.release();
    // Wait from now on. The answer, or the news that the source has gone
    // down, can come before the send returns.
    auto answered = recovery_waiter.wait_for_pull();
    const int source = pull_info.from.osd;

    auto msg = crimson::make_message<MOSDPGPull>();
    msg->from = pg.get_pg_whoami();
    msg->set_priority(pg.get_recovery_op_priority());
    msg->pgid = pg.get_pgid();
    msg->map_epoch = pg.get_osdmap_epoch();
    msg->min_epoch = pg.get_last_peering_reset();
    msg->set_pulls({std::move(pull_op)});
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
        source, std::move(msg), pg.get_osdmap_epoch()));
    pulled = co_await interruptor::make_interruptible(std::move(answered));
  }
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::push_delete(
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::push_delete);
  DEBUGDPP("{}, {}", pg, soid, need);
  epoch_t min_epoch = pg.get_last_peering_reset();

  assert(pg.get_acting_recovery_backfill().size() > 0);
  return interruptor::parallel_for_each(pg.get_acting_recovery_backfill(),
    [FNAME, this, soid, need, min_epoch](pg_shard_t shard)
    -> interruptible_future<> {
    if (shard == pg.get_pg_whoami())
      return seastar::make_ready_future<>();
    auto iter = pg.get_shard_missing().find(shard);
    if (iter == pg.get_shard_missing().end())
      return seastar::make_ready_future<>();
    if (iter->second.is_missing(soid)) {
      DEBUGDPP("will remove {} from {}", pg, soid, shard);
      pg.begin_peer_recover(shard, soid);
      spg_t target_pg(pg.get_info().pgid.pgid, shard.shard);
      auto msg = crimson::make_message<MOSDPGRecoveryDelete>(
	  pg.get_pg_whoami(), target_pg, pg.get_osdmap_epoch(), min_epoch);
      msg->set_priority(pg.get_recovery_op_priority());
      msg->objects.push_back(std::make_pair(soid, need));
      seastar::future<> push_future = get_recovering(soid).wait_for_pushes(shard);
      return interruptor::make_interruptible(
	  shard_services.send_to_osd(shard.osd, std::move(msg),
				     pg.get_osdmap_epoch())).then_interruptible(
        [push_future = std::move(push_future)]() mutable {
        return std::move(push_future);
      });
    }
    return seastar::make_ready_future<>();
  });
}

bool RecoveryBackend::is_lost_on_primary(const hobject_t& soid) const
{
  // The delete of an object that some shard misses is in here as such. An
  // object that only backfill recovers is not, and existed when backfill
  // listed it.
  const auto& missing_loc = pg.get_peering_state().get_missing_loc();
  return missing_loc.needs_recovery(soid) && !missing_loc.is_deleted(soid);
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::recover_deleted_by_client(
  hobject_t soid,
  eversion_t need)
{
  LOG_PREFIX(RecoveryBackend::recover_deleted_by_client);
  DEBUGDPP("{}, {}", pg, soid, need);
  co_await push_delete(soid, need);
  object_stat_sum_t stat_diff;
  stat_diff.num_objects_recovered = 1;
  pg.get_recovery_handler()->on_global_recover(soid, stat_diff, true);
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_delete(
  Ref<MOSDPGRecoveryDelete> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_recovery_delete);
  DEBUGDPP("{}", pg, *m);

  auto& p = m->objects.front(); //TODO: only one delete per message for now.
  return local_recover_delete(p.first, p.second, pg.get_osdmap_epoch())
  .then_interruptible(
    [this, m] {
    auto reply = crimson::make_message<MOSDPGRecoveryDeleteReply>();
    reply->from = pg.get_pg_whoami();
    reply->set_priority(m->get_priority());
    reply->pgid = spg_t(pg.get_info().pgid.pgid, m->from.shard);
    reply->map_epoch = m->map_epoch;
    reply->min_epoch = m->min_epoch;
    reply->objects = m->objects;
    return shard_services.send_to_osd(m->from.osd, std::move(reply), pg.get_osdmap_epoch());
  });
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::on_local_recover_persist(
  hobject_t soid,
  const ObjectRecoveryInfo& recovery_info,
  bool is_delete,
  ceph::os::Transaction&& txn,
  epoch_t epoch_frozen,
  bool is_repair)
{
  LOG_PREFIX(RecoveryBackend::on_local_recover_persist);
  DEBUGDPP("{}", pg, soid);
  ceph::os::Transaction t = std::move(txn);
  const eversion_t version = recovery_info.version;
  auto* recovery_handler = pg.get_recovery_handler();

  // the commit, and the last_complete that is durable then
  using submitted_t = std::tuple<seastar::future<>, eversion_t>;
  auto submit = [&]() -> submitted_t {
    recovery_handler->on_local_recover(
      soid, recovery_info, is_delete, t, is_repair);
    const eversion_t last_complete = pg.get_info().last_complete;
    DEBUGDPP("submitting transaction", pg);
    auto committed = crimson::os::with_store_do_transaction(
      shard_services.get_store(pg.get_store_index()),
      coll, std::move(t));
    // this can write the PG info too, so only after t
    if (pg.is_primary()) {
      pg.publish_stats_to_osd();
    }
    return submitted_t{std::move(committed), last_complete};
  };
  std::optional<submitted_t> submitted;
  if (soid.is_snap()) {
    // TODO: avoid seastar::async https://tracker.ceph.com/issues/67704
    auto res = co_await interruptor::async([&]() -> submitted_t {
      recovery_handler->update_snap_mapper(soid, recovery_info, is_delete, t);
      return submit();
    });
    submitted.emplace(std::move(res));
  } else {
    submitted.emplace(submit());
  }
  auto& [committed, last_complete] = *submitted;
  co_await interruptor::make_interruptible(std::move(committed));

  // Only now is the recovered/deleted object actually durable in the
  // local object store; let a waiting scrub chunk scan proceed against it.
  pg.scrubber.on_log_update(version);
  recovery_handler->_committed_pushed_object(epoch_frozen, last_complete);
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::local_recover_delete(
  hobject_t soid,
  eversion_t need,
  epoch_t epoch_to_freeze)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::local_recover_delete);
  DEBUGDPP("{}, {}", pg, soid, need);
  // Do not look at the object first. A non-primary shard of an EC pool has
  // no snap set on its head objects, so they cannot be loaded there, and
  // the store accepts the removal of an object that does not exist.
  ceph::os::Transaction txn;
  txn.remove(
    coll->get_cid(),
    ghobject_t{soid, ghobject_t::NO_GEN, pg.get_pg_whoami().shard});
  ObjectRecoveryInfo recovery_info;
  recovery_info.soid = soid;
  recovery_info.version = need;
  const bool was_missing = pg.is_primary() && pg.is_missing_object(soid);
  // removes the object and its snap mapping, and takes it out of the missing
  // set, in one transaction
  co_await on_local_recover_persist(
    soid, recovery_info, true, std::move(txn), epoch_to_freeze,
    pg.get_peering_state().is_repair());
  if (was_missing) {
    // The obc can be from before the primary lost the object. Client requests
    // still wait for the end of this recovery, and must then find that the
    // object is gone. If the primary did not miss the object, they do not
    // wait, and can have created it again by now.
    if (auto obc = pg.obc_registry.maybe_get_cached_obc(soid)) {
      obc->set_does_not_exist();
    }
  }
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::recover_delete(
  const hobject_t &soid, eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::recover_delete);
  DEBUGDPP("{}, {}", pg, soid, need);

  epoch_t cur_epoch = pg.get_osdmap_epoch();
  return seastar::do_with(object_stat_sum_t(),
    [FNAME, this, soid, need, cur_epoch](auto& stat_diff) {
    return local_recover_delete(soid, need, cur_epoch).then_interruptible(
      [FNAME, this, &stat_diff, cur_epoch, soid, need]()
      -> interruptible_future<> {
      if (!pg.has_reset_since(cur_epoch)) {
	bool object_missing = false;
	for (const auto& shard : pg.get_acting_recovery_backfill()) {
	  if (shard == pg.get_pg_whoami())
	    continue;
	  if (pg.get_shard_missing(shard).is_missing(soid)) {
	    DEBUGDPP(
	      "soid {} needs to be deleted from replica {}",
	      pg, soid, shard);
	    object_missing = true;
	    break;
	  }
	}

	if (!object_missing) {
	  stat_diff.num_objects_recovered = 1;
	  return seastar::make_ready_future<>();
	} else {
	  return push_delete(soid, need);
	}
      }
      return seastar::make_ready_future<>();
    }).then_interruptible([this, soid, &stat_diff] {
      const auto &missing = pg.get_peering_state().get_pg_log().get_missing();
      if (!missing.is_missing(soid)) {
        pg.get_recovery_handler()->on_global_recover(soid, stat_diff, true);
      }
      return seastar::make_ready_future<>();
    });
  });
}

RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::prep_push_to_replica(
  const hobject_t& soid,
  eversion_t need,
  pg_shard_t pg_shard)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push_to_replica);
  DEBUGDPP("{}, {}", pg, soid, need);

  auto& recovery_waiter = get_recovering(soid);
  auto& obc = recovery_waiter.obc;
  SnapSet push_info_ss; // only populated if soid is_snap()
  clone_overlap_commit_t committed;
  const auto& missing =
    pg.get_shard_missing().find(pg_shard)->second;

  // are we doing a clone on the replica?
  if (soid.snap && soid.snap < CEPH_NOSNAP) {
    hobject_t head = soid;
    head.snap = CEPH_NOSNAP;

    // try to base push off of clones that succeed/preceed poid
    // we need the head (and current SnapSet) locally to do that.
    if (pg.get_local_missing().is_missing(head)) {
      DEBUGDPP("missing head {}, pushing raw clone",
	       pg, head);
      if (obc->obs.oi.size) {
        committed.subsets.data_subset.insert(0, obc->obs.oi.size);
      }
      return prep_push(soid,
                       need,
                       pg_shard,
                       committed.subsets,
                       push_info_ss);
    }
    auto ssc = obc->ssc;
    ceph_assert(ssc);
    push_info_ss = ssc->snapset;
    DEBUGDPP("snapset is {}", pg, ssc->snapset);

    committed = commit_clone_overlap_plan(
      crimson::osd::calc_clone_subsets(
        ssc->snapset, soid,
        missing,
        // get_peer_info() asserts `peer_info` existence.
        pg.get_peering_state().get_peer_info(
          pg_shard).last_backfill));
  } else if (soid.snap == CEPH_NOSNAP) {
    // pushing head or unversioned object.
    // base this on partially on replica's clones?
    auto ssc = obc->ssc;
    ceph_assert(ssc);
    DEBUGDPP("snapset is {}", pg, ssc->snapset);
    committed = commit_clone_overlap_plan(
      crimson::osd::calc_head_subsets(
        obc->obs.oi.size,
        ssc->snapset, soid,
        missing,
        pg.get_peering_state().get_peer_info(
          pg_shard).last_backfill));
  }
  return prep_push(soid,
                   need,
                   pg_shard,
                   committed.subsets,
                   push_info_ss,
                   std::move(committed.clone_locks));
}

RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::prep_push(
  const hobject_t& soid,
  eversion_t need,
  pg_shard_t pg_shard,
  const crimson::osd::subsets_t& subsets,
  const SnapSet push_info_ss,
  std::vector<ObjectContextLoader::Manager>&& clone_locks)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push);
  DEBUGDPP("{}, {}", pg, soid, need);
  auto& recovery_waiter = get_recovering(soid);
  auto& obc = recovery_waiter.obc;

  auto& push_info = recovery_waiter.pushing[pg_shard];
  pg.begin_peer_recover(pg_shard, soid);
  const auto pmissing_iter = pg.get_shard_missing().find(pg_shard);
  const auto missing_iter = pmissing_iter->second.get_items().find(soid);
  assert(missing_iter != pmissing_iter->second.get_items().end());

  push_info.obc = obc;
  push_info.clone_locks = std::move(clone_locks);
  push_info.recovery_info.size = obc->obs.oi.size;
  push_info.recovery_info.copy_subset = subsets.data_subset;
  push_info.recovery_info.clone_subset = subsets.clone_subsets;
  push_info.recovery_info.ss = push_info_ss;
  push_info.recovery_info.soid = soid;
  push_info.recovery_info.oi = obc->obs.oi;
  // Push the version of the data actually being sent (read under
  // the obc lock), not the need captured before the lock was taken:
  // an async-target write can advance need in between. If our copy has an
  // older version than what the shard misses, nothing better will come: the
  // shard is done with it, see check_copy_version().
  std::ignore = check_copy_version(
    pg.get_pg_whoami(), obc->obs.oi, missing_iter->second.need);
  push_info.recovery_info.version =
    std::max(obc->obs.oi.version, missing_iter->second.need);
  push_info.recovery_info.object_exist =
    missing_iter->second.clean_regions.object_is_exist();
  push_info.recovery_progress.omap_complete =
    !missing_iter->second.clean_regions.omap_is_dirty();

  return build_push_op(push_info.recovery_info,
                       push_info.recovery_progress,
                       &push_info.stat).then_interruptible(
    [this, soid, pg_shard](auto push_op) {
    auto& recovery_waiter = get_recovering(soid);
    auto& push_info = recovery_waiter.pushing[pg_shard];
    push_info.recovery_progress = push_op.after_progress;
    return push_op;
  });

}

bool ReplicatedRecoveryBackend::check_copy_version(
  pg_shard_t shard,
  const object_info_t& oi,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::check_copy_version);
  if (oi.version >= need) {
    return true;
  }
  // a digest update leaves the user version as it is
  if (const auto& log = pg.get_peering_state().get_pg_log().get_log();
      log.logged_object(oi.soid)) {
    if (const auto* entry = log.objects.at(oi.soid);
	entry->is_modify() &&
	entry->version == need &&
	entry->prior_version == oi.version &&
	entry->user_version == oi.user_version) {
      INFODPP("{} has {} at {}, without the version of the digest update {}",
	      pg, shard, oi.soid, oi.version, need);
      return true;
    }
  }
  auto msg = fmt::format(
    "{} {} : osd.{} has version {}, but the last known one is {}",
    pg.get_pgid(), oi.soid, shard.osd, oi.version, need);
  ERRORDPP("{}", pg, msg);
  pg.get_clog_error() << msg;
  return false;
}

bool ReplicatedRecoveryBackend::take_pulled_copy(
  pg_shard_t from,
  const hobject_t& soid,
  const object_info_t& oi,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::take_pulled_copy);
  if (check_copy_version(from, oi, need)) {
    return true;
  }
  auto& copies = outdated_copies[soid];
  copies[from] = oi.version;
  // It is all that is left only if nobody has a later version, and nobody can
  // turn up with one. Clients would read the old data, and write to it.
  const auto& peering_state = pg.get_peering_state();
  if (peering_state.get_missing_loc().get_locations(soid).size() > 1 ||
      std::any_of(copies.begin(), copies.end(), [&oi](const auto& copy) {
	return copy.second > oi.version;
      })) {
    INFODPP("{} not taking version {} of {}, there are other copies",
	    pg, soid, oi.version, from);
    return false;
  }
  if (!peering_state.all_unfound_are_queried_or_lost(
	  peering_state.get_osdmap())) {
    WARNDPP("{} not taking version {} of {}, "
	    "an OSD that we have not asked may have version {}",
	    pg, soid, oi.version, from, need);
    return false;
  }
  WARNDPP("{} taking version {} of {}, nobody can have version {}",
	  pg, soid, oi.version, from, need);
  return true;
}

void ReplicatedRecoveryBackend::prepare_pull(
  const crimson::osd::ObjectContextRef &head_obc,
  PullOp& pull_op,
  pull_info_t& pull_info,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prepare_pull);
  DEBUGDPP("{}, {}", pg, soid, need);

  pg_missing_tracker_t local_missing = pg.get_local_missing();
  const auto missing_iter = local_missing.get_items().find(soid);
  const auto &locs =
    pg.get_peering_state().get_missing_loc().get_locations(soid);
  // maybe_pull_missing_obj() has checked that there is one
  ceph_assert(!locs.empty());
  pg_shard_t fromshard = *(locs.begin());

  auto [recovery_info, clone_locks] = set_recovery_info(
    soid, head_obc ? head_obc->ssc : crimson::osd::SnapSetContextRef{});
  pull_op.recovery_info = std::move(recovery_info);
  pull_info.clone_locks = std::move(clone_locks);
  pull_op.soid = soid;
  pull_op.recovery_progress.data_complete = false;
  pull_op.recovery_progress.omap_complete =
    !missing_iter->second.clean_regions.omap_is_dirty();
  pull_op.recovery_progress.data_recovered_to = 0;
  pull_op.recovery_progress.first = true;

  pull_info.from = fromshard;
  pull_info.soid = soid;
  pull_info.head_ctx = head_obc;
  pull_info.recovery_info = pull_op.recovery_info;
  pull_info.recovery_progress = pull_op.recovery_progress;
}

ReplicatedRecoveryBackend::pull_recovery_info_t
ReplicatedRecoveryBackend::set_recovery_info(
  const hobject_t& soid,
  const crimson::osd::SnapSetContextRef ssc)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::set_recovery_info);
  pg_missing_tracker_t local_missing = pg.get_local_missing();
  const auto missing_iter = local_missing.get_items().find(soid);
  ObjectRecoveryInfo recovery_info;
  std::vector<ObjectContextLoader::Manager> clone_locks;
  if (soid.is_snap()) {
    assert(!local_missing.is_missing(soid.get_head()));
    assert(ssc);
    recovery_info.ss = ssc->snapset;
    auto committed = commit_clone_overlap_plan(
      crimson::osd::calc_clone_subsets(
        ssc->snapset, soid, local_missing, pg.get_info().last_backfill));
    crimson::osd::set_subsets(committed.subsets, recovery_info);
    clone_locks = std::move(committed.clone_locks);
    DEBUGDPP("pulling {}", pg, recovery_info);
    ceph_assert(ssc->snapset.clone_size.count(soid.snap));
    recovery_info.size = ssc->snapset.clone_size[soid.snap];
  } else {
    // pulling head or unversioned object.
    // always pull the whole thing.
    recovery_info.copy_subset.insert(0, (uint64_t) -1);
    recovery_info.copy_subset.intersection_of(
      missing_iter->second.clean_regions.get_dirty_regions());
    recovery_info.size = ((uint64_t) -1);
  }
  recovery_info.object_exist =
    missing_iter->second.clean_regions.object_is_exist();
  recovery_info.soid = soid;
  return {std::move(recovery_info), std::move(clone_locks)};
}

RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::build_push_op(
    const ObjectRecoveryInfo& recovery_info,
    const ObjectRecoveryProgress& progress,
    object_stat_sum_t* stat)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::build_push_op);
  DEBUGDPP("{} @{}", pg, recovery_info.soid, recovery_info.version);
  return seastar::do_with(ObjectRecoveryProgress(progress),
			  uint64_t(crimson::common::local_conf()
			    ->osd_recovery_max_chunk),
			  recovery_info.version,
			  PushOp(),
    [FNAME, this, &recovery_info, &progress, stat]
    (auto& new_progress, auto& available, auto& v, auto& push_op) {
    return read_metadata_for_push_op(recovery_info.soid,
                                     progress, new_progress,
                                     v, &push_op
    ).then_interruptible([&, FNAME](eversion_t local_ver) mutable {
      // If requestor didn't know the version, use ours
      if (v == eversion_t()) {
        v = local_ver;
      } else if (progress.first && recovery_info.oi.version != local_ver) {
        ERRORDPP(
	  "push {} v{} failed because local copy is {}",
	  pg, recovery_info.soid, recovery_info.version, local_ver);
        // TODO: bail out
      }
      return read_omap_for_push_op(recovery_info.soid,
                                   progress,
                                   new_progress,
                                   available, &push_op);
    }).then_interruptible([FNAME, this, &recovery_info, &progress,
                           &available, &push_op]() mutable {
      DEBUGDPP("available: {}, copy_subset: {}",
	       pg, available, recovery_info.copy_subset);
      return read_object_for_push_op(recovery_info.soid,
				     recovery_info.copy_subset,
				     progress.data_recovered_to,
				     available, &push_op);
    }).then_interruptible([FNAME, this, &recovery_info, &v, &progress,
                           &new_progress, stat, &push_op]
            (uint64_t recovered_to) mutable {
      new_progress.data_recovered_to = recovered_to;
      if (new_progress.is_complete(recovery_info)) {
	new_progress.data_complete = true;
	if (stat)
	  stat->num_objects_recovered++;
      } else if (progress.first && progress.omap_complete) {
      // If omap is not changed, we need recovery omap
      // when recovery cannot be completed once
	new_progress.omap_complete = false;
      }
      if (stat) {
	stat->num_keys_recovered += push_op.omap_entries.size();
	stat->num_bytes_recovered += push_op.data.length();
      }
      push_op.version = v;
      push_op.soid = recovery_info.soid;
      push_op.recovery_info = recovery_info;
      push_op.after_progress = new_progress;
      push_op.before_progress = progress;
      DEBUGDPP("push_op version: {}, push_op data length: {}",
	       pg, push_op.version, push_op.data.length());
      return seastar::make_ready_future<PushOp>(std::move(push_op));
    });
  });
}

RecoveryBackend::interruptible_future<eversion_t>
ReplicatedRecoveryBackend::read_metadata_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    eversion_t ver,
    PushOp* push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::read_metadata_for_push_op);
  DEBUGDPP("{} progress.first {}", pg, oid, progress.first);
  if (!progress.first) {
    return seastar::make_ready_future<eversion_t>(ver);
  }
  return interruptor::make_interruptible(interruptor::when_all_succeed(
      backend->omap_get_header(
        coll, ghobject_t(oid), CEPH_OSD_OP_FLAG_FADVISE_DONTNEED
      ).handle_error_interruptible<false>(
	crimson::os::FuturizedStore::Shard::read_errorator::all_same_way(
	  [FNAME, this, oid] (const std::error_code& e) {
	  DEBUGDPP("error {} when getting omap header: {}", pg, e, oid);
	  return seastar::make_ready_future<bufferlist>();
	})),
      interruptor::make_interruptible(
        crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
          store, coll, ghobject_t(oid), CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)
      ).handle_error_interruptible<false>(
	crimson::os::FuturizedStore::Shard::get_attrs_ertr::all_same_way(
	  [FNAME, this, oid] (const std::error_code& e) {
	  DEBUGDPP("error {} when getting attrs: {}", pg, e, oid);
	  return seastar::make_ready_future<crimson::os::FuturizedStore::Shard::attrs_t>();
	}))
  )).then_unpack_interruptible([FNAME, this, &new_progress, push_op](auto bl, auto attrs) {
    if (bl.length() == 0) {
      WARNDPP("fail to read omap header", pg);
    } else if (attrs.empty()) {
      ERRORDPP("fail to read attrs", pg);
      return eversion_t{};
    }
    push_op->omap_header.claim_append(std::move(bl));
    for (auto&& [key, val] : attrs) {
      push_op->attrset.emplace(std::move(key), std::move(val));
    }
    DEBUGDPP("{}", pg, push_op->attrset[OI_ATTR]);
    object_info_t oi;
    oi.decode(push_op->attrset[OI_ATTR]);
    new_progress.first = false;
    return oi.version;
  });
}

RecoveryBackend::interruptible_future<uint64_t>
ReplicatedRecoveryBackend::read_object_for_push_op(
    const hobject_t& oid,
    const interval_set<uint64_t>& copy_subset,
    uint64_t offset,
    uint64_t max_len,
    PushOp* push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::read_object_for_push_op);
  if (max_len == 0 || copy_subset.empty()) {
    push_op->data_included.clear();
    return seastar::make_ready_future<uint64_t>(offset);
  }
  // 1. get the extents in the interested range
  return interruptor::make_interruptible(
    backend->fiemap(
      coll,
      ghobject_t{oid},
      0,
      copy_subset.range_end(),
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)
  ).safe_then_interruptible(
    [=, this](auto&& fiemap_included) mutable {
    interval_set<uint64_t> extents;
    try {
      extents.intersection_of(copy_subset, std::move(fiemap_included));
    } catch (std::exception &) {
      // if fiemap() fails, we will read nothing, as the intersection of
      // copy_subset and an empty interval_set would be empty anyway
      extents.clear();
    }
    // 2. we can read up to "max_len" bytes from "offset", so truncate the
    //    extents down to this quota. no need to return the number of consumed
    //    bytes, as this is the last consumer of this quota
    push_op->data_included.span_of(extents, offset, max_len);
    // 3. read the truncated extents
    // TODO: check if the returned extents are pruned
    return interruptor::make_interruptible(
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::readv>(
        store,
        coll,
        ghobject_t{oid},
        std::ref(push_op->data_included),
        CEPH_OSD_OP_FLAG_FADVISE_DONTNEED));
  }).safe_then_interruptible([push_op, range_end=copy_subset.range_end()](auto &&bl) {
    push_op->data.claim_append(std::move(bl));
    uint64_t recovered_to = 0;
    if (push_op->data_included.empty()) {
      // zero filled section, skip to end!
      recovered_to = range_end;
    } else {
      // note down the progress, we will start from there next time
      recovered_to = push_op->data_included.range_end();
    }
    return seastar::make_ready_future<uint64_t>(recovered_to);
  }, PGBackend::read_errorator::all_same_way([FNAME, this](auto e) {
    DEBUGDPP("read exception", pg);
    return seastar::make_exception_future<uint64_t>(e);
  }));
}

static bool is_too_many_entries_per_chunk(const PushOp* push_op)
{
  const uint64_t entries_per_chunk =
    crimson::common::local_conf()->osd_recovery_max_omap_entries_per_chunk;
  if (!entries_per_chunk) {
    // the limit is disabled
    return false;
  }
  return push_op->omap_entries.size() >= entries_per_chunk;
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::read_omap_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    uint64_t& max_len,
    PushOp* push_op)
{
  if (progress.omap_complete) {
    co_return;
  }

  ObjectStore::omap_iter_seek_t start_from;
  start_from.seek_position = new_progress.omap_recovered_to.empty() ?
                             std::string{} : new_progress.omap_recovered_to;
  start_from.seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND;

  std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
    [&max_len, push_op] (std::string_view key, std::string_view value)
  {
    uint64_t entry_size = key.size() + value.length();
    if (is_too_many_entries_per_chunk(push_op) || entry_size > max_len) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }

    max_len -= std::min(max_len, entry_size);
    ceph::bufferlist bl;
    bl.append(value);
    push_op->omap_entries.emplace(key, bl);
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      shard_services.get_store(pg.get_store_index()),
      coll, ghobject_t{oid}, start_from, callback, 0, nullptr
    ).safe_then([&new_progress](auto ret) {
      if (ret == ObjectStore::omap_iter_ret_t::NEXT) {
        new_progress.omap_complete = true;
      } else {
        new_progress.omap_complete = false;
      }
    }).handle_error(
      crimson::os::FuturizedStore::Shard::read_errorator::assert_all(
        "{} ReplicatedRecoveryBackend::read_omap_for_push_op error with {}",
        std::cref(pg), oid)
    )
  );
}

std::vector<pg_shard_t>
ReplicatedRecoveryBackend::get_shards_to_push(const hobject_t& soid) const
{
  std::vector<pg_shard_t> shards;
  assert(pg.get_acting_recovery_backfill().size() > 0);
  for (const auto& peer : pg.get_acting_recovery_backfill()) {
    if (peer == pg.get_pg_whoami())
      continue;
    auto shard_missing =
      pg.get_shard_missing().find(peer);
    assert(shard_missing != pg.get_shard_missing().end());
    if (shard_missing->second.is_missing(soid)) {
      shards.push_back(shard_missing->first);
    }
  }
  return shards;
}

/// The answer to a pull of an object that this OSD cannot provide
static PushOp make_blank_push_op(const hobject_t& soid)
{
  PushOp push_op;
  push_op.soid = soid;
  push_op.version = eversion_t();
  push_op.recovery_info.version = eversion_t();
  return push_op;
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_pull(Ref<MOSDPGPull> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull);
  DEBUGDPP("{}", pg, *m);
  return seastar::do_with(m->take_pulls(), [FNAME, this, from=m->from](auto& pulls) {
    return interruptor::parallel_for_each(
      pulls,
      [FNAME, this, from](auto& pull_op) {
      const hobject_t& soid = pull_op.soid;
      DEBUGDPP("{}", pg, soid);
      return backend->stat(coll, ghobject_t(soid)).safe_then_interruptible(
        [this, &pull_op](auto st) {
        ObjectRecoveryInfo &recovery_info = pull_op.recovery_info;
        ObjectRecoveryProgress &progress = pull_op.recovery_progress;
        if (progress.first && recovery_info.size == ((uint64_t) -1)) {
          // Adjust size and copy_subset
          recovery_info.size = st.st_size;
          if (st.st_size) {
            interval_set<uint64_t> object_range;
            object_range.insert(0, st.st_size);
            recovery_info.copy_subset.intersection_of(object_range);
          } else {
            recovery_info.copy_subset.clear();
          }
          assert(recovery_info.clone_subset.empty());
        }
        return build_push_op(recovery_info, progress, 0);
      }).handle_error_interruptible(
        crimson::ct_error::all_same_way(
          [FNAME, this, from, &pull_op](const std::error_code& e) {
          // The object may legitimately have gone away locally since the peer
          // decided to pull it (e.g. concurrent removal).  Classic
          // ReplicatedBackend::handle_pull() logs and answers with a blank
          // push op; asserting here would take the whole OSD down.
          ERRORDPP("{} tried to pull {} but stat failed: {}",
                   pg, from, pull_op.soid, e.message());
          pg.get_clog_error() << pg.get_pgid() << " " << from
                              << " tried to pull " << pull_op.soid
                              << " but got " << e.message();
          return interruptor::make_ready_future<PushOp>(
            make_blank_push_op(pull_op.soid));
        })
      ).handle_exception_interruptible(
        [FNAME, this, from, &pull_op](std::exception_ptr e) {
        // It cannot be read, or its metadata does not decode. Without an
        // answer the primary would wait for the rest of the interval.
        ERRORDPP("{} tried to pull {} but reading it failed: {}",
                 pg, from, pull_op.soid, e);
        pg.get_clog_error() << pg.get_pgid() << " " << from
                            << " tried to pull " << pull_op.soid
                            << " but it could not be read";
        return seastar::make_ready_future<PushOp>(
          make_blank_push_op(pull_op.soid));
      }).then_interruptible([this, from](auto push_op) {
        auto msg = crimson::make_message<MOSDPGPush>();
        msg->from = pg.get_pg_whoami();
        msg->pgid = pg.get_pgid();
        msg->map_epoch = pg.get_osdmap_epoch();
        msg->min_epoch = pg.get_last_peering_reset();
        msg->is_repair = pg.get_peering_state().is_repair();
        msg->set_priority(pg.get_recovery_op_priority());
        msg->pushes.push_back(std::move(push_op));
        return shard_services.send_to_osd(from.osd, std::move(msg),
                                          pg.get_osdmap_epoch());
      });
    });
  });
}

RecoveryBackend::interruptible_future<bool>
ReplicatedRecoveryBackend::_handle_pull_response(
  pg_shard_t from,
  PushOp& push_op,
  std::optional<pushed_md_t> md,
  PullOp* response)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull);
  DEBUGDPP("{} {} data.size() is {} data_included: {}",
	   pg, push_op.recovery_info, push_op.after_progress,
	   push_op.data.length(), push_op.data_included);
  ceph::os::Transaction t;

  const hobject_t &hoid = push_op.soid;
  auto& recovery_waiter = get_recovering(hoid);
  auto& pull_info = *recovery_waiter.pull_info;
  if (pull_info.recovery_info.size == (uint64_t(-1))) {
    pull_info.recovery_info.size = push_op.recovery_info.size;
    pull_info.recovery_info.copy_subset.intersection_of(
	push_op.recovery_info.copy_subset);
  }

  // If primary doesn't have object info and didn't know version
  if (pull_info.recovery_info.version == eversion_t())
    pull_info.recovery_info.version = push_op.version;

  if (pull_info.recovery_progress.first) {
    ceph_assert(md);
    auto& [oi, ssc] = *md;

    // If clone, head has the ssc
    if (!pull_info.recovery_info.soid.is_head()) {
      ceph_assert(!ssc); // clones can't have SS_ATTR
      ssc = pull_info.head_ctx->ssc;
      ceph_assert(ssc);
    }

    pull_info.recovery_info.oi = std::move(oi);

    if (pull_info.recovery_info.soid.snap &&
	pull_info.recovery_info.soid.snap < CEPH_NOSNAP) {
      recalc_subsets(pull_info, ssc);
    }

    pull_info.obc = recovery_waiter.obc =
      pg.obc_loader.create_cached_obc_from_push_data(
	pull_info.recovery_info.oi,
	ssc,
	push_op.attrset);
  };

  const bool first = pull_info.recovery_progress.first;
  pull_info.recovery_progress = push_op.after_progress;
  DEBUGDPP("new recovery_info {}, new progress {}",
	   pg, pull_info.recovery_info, pull_info.recovery_progress);
  interval_set<uint64_t> data_zeros;
  {
    uint64_t offset = push_op.before_progress.data_recovered_to;
    uint64_t length = (push_op.after_progress.data_recovered_to -
		       push_op.before_progress.data_recovered_to);
    if (length) {
      data_zeros.insert(offset, length);
    }
  }
  auto [usable_intervals, data] =
    trim_pushed_data(pull_info.recovery_info.copy_subset,
		     push_op.data_included, push_op.data);
  bool complete = pull_info.is_complete();
  bool clear_omap = !push_op.before_progress.omap_complete;
  const auto bytes_recovered = data.length();
  const auto keys_recovered = push_op.omap_entries.size();
  co_await submit_push_data(pull_info.recovery_info,
			    first, complete, clear_omap,
                            std::move(data_zeros), std::move(usable_intervals),
                            std::move(data), std::move(push_op.omap_header),
                            push_op.attrset, std::move(push_op.omap_entries), &t);

  pull_info.stat.num_keys_recovered += keys_recovered;
  pull_info.stat.num_bytes_recovered += bytes_recovered;

  if (complete) {
    pull_info.stat.num_objects_recovered++;
    // release now: the recovering entry outlives pull completion
    // while other shards are still being pushed to
    pull_info.clone_locks.clear();
    auto manager = pg.obc_loader.get_obc_manager(
      recovery_waiter.obc);
    // Wait for reads that began before the primary lost its copy of the
    // object, and for the recovery of another clone that uses this one.
    co_await manager.lock_excl();
    DEBUGDPP("submitting transaction, complete", pg);
    co_await on_local_recover_persist(
      push_op.soid, pull_info.recovery_info, false, std::move(t),
      pg.get_osdmap_epoch(), pg.get_peering_state().is_repair());
  } else {
    response->soid = push_op.soid;
    response->recovery_info = pull_info.recovery_info;
    response->recovery_progress = pull_info.recovery_progress;
    DEBUGDPP("submitting transaction, incomplete", pg);
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()),
        coll, std::move(t)));
  }

  co_return complete;
}

void ReplicatedRecoveryBackend::recalc_subsets(
    pull_info_t& pull_info,
    crimson::osd::SnapSetContextRef ssc)
{
  assert(ssc);
  // commit before assigning: the new locks are taken while the old
  // ones are still held, so no writer can slip in between
  auto committed = commit_clone_overlap_plan(
    crimson::osd::calc_clone_subsets(
      ssc->snapset, pull_info.recovery_info.soid, pg.get_local_missing(),
      pg.get_info().last_backfill));
  crimson::osd::set_subsets(committed.subsets, pull_info.recovery_info);
  pull_info.clone_locks = std::move(committed.clone_locks);
}

ReplicatedRecoveryBackend::clone_overlap_commit_t
ReplicatedRecoveryBackend::commit_clone_overlap_plan(clone_overlap_plan_t plan)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::commit_clone_overlap_plan);
  subsets_t subsets;
  std::vector<ObjectContextLoader::Manager> clone_locks;
  subsets.data_subset = std::move(plan.data_subset);
  interval_set<uint64_t> cloning;

  auto try_commit = [&](std::vector<clone_candidate_t>& candidates) {
    for (auto& c : candidates) {
      // missing was already filtered in calc_*; re-check local missing
      // in case the set changed, then try the read lock.
      if (pg.get_local_missing().is_missing(c.clone)) {
        DEBUGDPP("skip candidate {}, now missing", pg, c.clone);
        continue;
      }
      auto lock = pg.obc_loader.try_lock_cached_obc_for_read(c.clone);
      if (!lock) {
        DEBUGDPP("skip candidate {}, cannot lock for read", pg, c.clone);
        continue;
      }
      DEBUGDPP("locked candidate {} overlap {}", pg, c.clone, c.overlap);
      auto [it, inserted] = subsets.clone_subsets.emplace(c.clone, c.overlap);
      ceph_assert(inserted);
      cloning.union_of(c.overlap);
      clone_locks.push_back(std::move(*lock));
      return;
    }
  };

  try_commit(plan.older_candidates);
  try_commit(plan.newer_candidates);

#ifndef UNIT_TESTS_BUILT
  if (cloning.num_intervals() >
      crimson::common::local_conf().get_val<uint64_t>(
        "osd_recover_clone_overlap_limit")) {
    DEBUGDPP("skipping clone, too many holes", pg);
    clone_locks.clear();
    subsets.clone_subsets.clear();
    cloning.clear();
  }
#endif

  subsets.data_subset.subtract(cloning);
  DEBUGDPP("data_subset {} clone_subsets {}",
           pg, subsets.data_subset, subsets.clone_subsets);
  return {std::move(subsets), std::move(clone_locks)};
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_pull_response(
  Ref<MOSDPGPush> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull_response);
  PushOp& push_op = m->pushes[0]; //TODO: only one push per message for now.
  WaitForObjectRecoveryRef waiter;
  if (is_recovering(push_op.soid)) {
    waiter = &get_recovering(push_op.soid);
  }
  if (!waiter || !waiter->is_pulling() ||
      !waiter->pull_info ||
      waiter->pull_info->from != m->from ||
      waiter->pull_info->applying) {
    // The source was reported down after it had answered, and the pull has
    // been repeated from another OSD, and may have ended since.
    DEBUGDPP("dropping a late answer of {} for {}",
	     pg, m->from, push_op.soid);
    co_return;
  }
  std::optional<pushed_md_t> md;
  const bool first = waiter->pull_info->recovery_progress.first;
  if (push_op.version != eversion_t() && first) {
    md = get_md_from_push_op(push_op);
  }
  bool outdated = false;
  if (md) {
    pg_missing_item missing;
    pg.get_local_missing().is_missing(push_op.soid, &missing);
    if (take_pulled_copy(m->from, push_op.soid, md->first, missing.need)) {
      waiter->pull_info->recovery_info.version =
	std::max(push_op.version, missing.need);
    } else {
      outdated = true;
      md.reset();
    }
  }
  if (push_op.version == eversion_t() || (first && !md)) {
    // replica doesn't have it, or its copy is damaged or too old!
    ERRORDPP("{} does not have {}, failing the pull", pg, m->from, push_op.soid);
    if (auto it = outdated_copies.find(push_op.soid);
	!outdated && it != outdated_copies.end()) {
      // there is nothing to come back to
      it->second.erase(m->from);
    }
    // the pull itself does not know the version before the first answer
    eversion_t need;
    pg.get_peering_state().get_missing_loc().needs_recovery(
      push_op.soid, &need);
    pg.get_recovery_handler()->on_failed_recover(
      { m->from }, push_op.soid, need);
    // on_failed_recover() only marks the object missing on the sending peer;
    // it does not resolve the 'pulled' promise that maybe_pull_missing_obj()
    // is parked on.  Fail that wait explicitly, or the puller - and every
    // client op blocked behind it - hangs until the next peering interval.
    // repeat_pull() completes it so that recovery retries, and since the
    // peer has just been marked missing the retry picks another shard, or
    // ends the recovery if there is none.
    // Classic does the same via _failed_pull() -> on_failed_pull()+clear_pull().
    waiter->repeat_pull();
    co_return;
  }

  DEBUGDPP("{}", pg, *m);
  if (pg.check_failsafe_full()) {
    ceph_abort_msg("Out of space (failsafe) processing pull response (push).");
  }
  PullOp response;

  pg_shard_t from = m->from;

  waiter->pull_info->applying = true;
  const bool complete = co_await _handle_pull_response(
    from, push_op, std::move(md), &response);

  if (complete) {
    waiter->set_pulled();
    co_return;
  }
  waiter->pull_info->applying = false;
  if (waiter->pull_info->source_lost) {
    DEBUGDPP("{} is down, pulling {} again", pg, from, push_op.soid);
    waiter->repeat_pull();
  } else {
    auto reply = crimson::make_message<MOSDPGPull>();
    reply->from = pg.get_pg_whoami();
    reply->set_priority(m->get_priority());
    reply->pgid = pg.get_info().pgid;
    reply->map_epoch = m->map_epoch;
    reply->min_epoch = m->min_epoch;
    reply->set_pulls({std::move(response)});
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
	m->from.osd, std::move(reply), pg.get_osdmap_epoch()));
  }
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_push(
  Ref<MOSDPGPush> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push);
  DEBUGDPP("{}", pg, *m);
  if (pg.check_failsafe_full()) {
    ceph_abort_msg("Out of space (failsafe) processing push request");
  }

  PushReplyOp response;
  ceph::os::Transaction t;

  PushOp& push_op = m->pushes[0]; // TODO: only one push per message for now

  bool first = push_op.before_progress.first;
  interval_set<uint64_t> data_zeros;
  {
    uint64_t offset = push_op.before_progress.data_recovered_to;
    uint64_t length = (push_op.after_progress.data_recovered_to -
                       push_op.before_progress.data_recovered_to);
    if (length) {
      data_zeros.insert(offset, length);
    }
  }
  bool complete = (push_op.after_progress.data_complete &&
		   push_op.after_progress.omap_complete);
  bool clear_omap = !push_op.before_progress.omap_complete;
  response.soid = push_op.recovery_info.soid;

  if (first) {
    auto md = get_md_from_push_op(push_op);
    if (!md) {
      // the primary has an obc of the object, from the same attributes
      throw crimson::osd::invalid_argument();
    }
    // The obc stays as it is until all of the object is there: we may still
    // serve reads of the old one.
    replica_push_targets.insert_or_assign(
      push_op.recovery_info.soid,
      ObjectContextLoader::push_data_t{
	std::move(md->first), std::move(md->second), push_op.attrset});
    if (pg.is_remote_backfilling()) {
      // the whole object, although more pushes may follow
      const auto had = co_await get_stored_size(push_op.recovery_info.soid);
      pg.add_backfilled_bytes(
	static_cast<int64_t>(push_op.recovery_info.size) - had);
    }
  }

  std::optional<ObjectContextLoader::Manager> manager;
  if (complete) {
    auto target = replica_push_targets.extract(push_op.recovery_info.soid);
    ceph_assert(!target.empty());
    // This can have to wait: only the primary knows that a scrub has found
    // our copy to be damaged. We have gone on to serve balanced reads of the
    // object.
    manager.emplace(pg.obc_loader.get_obc_manager(
      push_op.recovery_info.soid, /* resolve_clone = */ false));
    co_await pg.obc_loader.lock_and_set_from_push_data(
      *manager, std::move(target.mapped()));
  }

  co_await submit_push_data(
    push_op.recovery_info, first, complete, clear_omap,
    std::move(data_zeros),
    std::move(push_op.data_included),
    std::move(push_op.data),
    std::move(push_op.omap_header),
    push_op.attrset,
    std::move(push_op.omap_entries), &t);

  DEBUGDPP("submitting transaction", pg);

  if (complete) {
    co_await on_local_recover_persist(
      push_op.recovery_info.soid, push_op.recovery_info,
      false, std::move(t), pg.get_osdmap_epoch(), m->is_repair);
    manager.reset();
  } else {
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()), coll, std::move(t)));
  }

  auto reply = crimson::make_message<MOSDPGPushReply>();
  reply->from = pg.get_pg_whoami();
  reply->set_priority(m->get_priority());
  reply->pgid = pg.get_info().pgid;
  reply->map_epoch = m->map_epoch;
  reply->min_epoch = m->min_epoch;
  std::vector<PushReplyOp> replies = { std::move(response) };
  reply->replies.swap(replies);
  co_await interruptor::make_interruptible(
    shard_services.send_to_osd(
      m->from.osd,
      std::move(reply), pg.get_osdmap_epoch()));
}

RecoveryBackend::interruptible_future<std::optional<PushOp>>
ReplicatedRecoveryBackend::_handle_push_reply(
  pg_shard_t peer,
  const PushReplyOp &op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push);
  const hobject_t& soid = op.soid;
  DEBUGDPP("soid {}, from {}", pg, soid, peer);
  auto recovering_iter = recovering.find(soid);
  if (recovering_iter == recovering.end()
      || !recovering_iter->second->pushing.count(peer)) {
    DEBUGDPP("huh, i wasn't pushing {} to osd.{}", pg, soid, peer);
    return seastar::make_ready_future<std::optional<PushOp>>();
  } else {
    auto& push_info = recovering_iter->second->pushing[peer];
    bool error = push_info.recovery_progress.error;
    if (!push_info.recovery_progress.data_complete && !error) {
      return build_push_op(push_info.recovery_info, push_info.recovery_progress,
			   &push_info.stat
      ).then_interruptible([&push_info] (auto push_op) {
        push_info.recovery_progress = push_op.after_progress;
	return seastar::make_ready_future<std::optional<PushOp>>(
          std::move(push_op));
      }).handle_exception_interruptible(
        [recovering_iter, &push_info, peer] (auto e) {
        push_info.recovery_progress.error = true;
        // release this shard's locks now; the entry stays until the
        // remaining shards finish
        push_info.clone_locks.clear();
        recovering_iter->second->set_push_failed(peer, e);
        return seastar::make_ready_future<std::optional<PushOp>>();
      });
    }
    if (!error) {
      pg.get_recovery_handler()->on_peer_recover(peer,
                                                 soid,
                                                 push_info.recovery_info);
    }
    push_info.clone_locks.clear();
    recovering_iter->second->set_pushed(peer);
    return seastar::make_ready_future<std::optional<PushOp>>();
  }
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_push_reply(
  Ref<MOSDPGPushReply> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push_reply);
  DEBUGDPP("{}", pg, *m);
  auto from = m->from;
  auto& push_reply = m->replies[0]; //TODO: only one reply per message

  return _handle_push_reply(from, push_reply).then_interruptible(
    [this, from](std::optional<PushOp> push_op) {
    if (push_op) {
      auto msg = crimson::make_message<MOSDPGPush>();
      msg->from = pg.get_pg_whoami();
      msg->pgid = pg.get_pgid();
      msg->map_epoch = pg.get_osdmap_epoch();
      msg->min_epoch = pg.get_last_peering_reset();
      msg->is_repair = pg.get_peering_state().is_repair();
      msg->set_priority(pg.get_recovery_op_priority());
      msg->pushes.push_back(std::move(*push_op));
      return shard_services.send_to_osd(from.osd,
                                        std::move(msg),
                                        pg.get_osdmap_epoch());
    } else {
      return seastar::make_ready_future<>();
    }
  });
}

std::pair<interval_set<uint64_t>,
	  bufferlist>
ReplicatedRecoveryBackend::trim_pushed_data(
  const interval_set<uint64_t> &copy_subset,
  const interval_set<uint64_t> &intervals_received,
  ceph::bufferlist data_received)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::trim_pushed_data);
  DEBUGDPP("", pg);
  // what i have is only a subset of what i want
  if (intervals_received.subset_of(copy_subset)) {
    return {intervals_received, data_received};
  }
  // only collect the extents included by copy_subset and intervals_received
  interval_set<uint64_t> intervals_usable;
  bufferlist data_usable;
  intervals_usable.intersection_of(copy_subset, intervals_received);
  uint64_t have_off = 0;
  for (auto [have_start, have_len] : intervals_received) {
    interval_set<uint64_t> want;
    want.insert(have_start, have_len);
    want.intersection_of(copy_subset);
    for (auto [want_start, want_len] : want) {
      bufferlist sub;
      uint64_t data_off = have_off + (want_start - have_start);
      sub.substr_of(data_received, data_off, want_len);
      data_usable.claim_append(sub);
    }
    have_off += have_len;
  }
  return {intervals_usable, data_usable};
}

RecoveryBackend::interruptible_future<hobject_t>
ReplicatedRecoveryBackend::prep_push_target(
  const ObjectRecoveryInfo& recovery_info,
  bool first,
  bool complete,
  bool clear_omap,
  ObjectStore::Transaction* t,
  const map<string, bufferlist, less<>>& attrs,
  bufferlist omap_header)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push_target);
  if (!first) {
    co_return get_temp_recovery_object(recovery_info.soid,
				       recovery_info.version);
  }

  ghobject_t target_oid;
  if (complete) {
    // overwrite the original object
    target_oid = ghobject_t(recovery_info.soid);
  } else {
    target_oid = ghobject_t(get_temp_recovery_object(recovery_info.soid,
                                                     recovery_info.version));
    DEBUGDPP("Adding oid {} in the temp collection",
	     pg, target_oid);
    add_temp_obj(target_oid.hobj);
  }

  // create a new object
  if (!complete || !recovery_info.object_exist) {
    t->remove(coll->get_cid(), target_oid);
    if (complete) {
      t->touch(coll->get_cid(), target_oid);
    } else {
      t->touch_temp(
        coll->get_cid(),
        target_oid,
        ghobject_t(recovery_info.soid));
    }
    object_info_t oi;
    oi.decode(attrs.at(OI_ATTR));
    t->set_alloc_hint(coll->get_cid(), target_oid,
                      oi.expected_object_size,
                      oi.expected_write_size,
                      oi.alloc_hint_flags);
  }

  if (complete) {
    // remove xattr and update later if overwrite on original object
    t->rmattrs(coll->get_cid(), target_oid);
    // if need update omap, clear the previous content first
    if (clear_omap) {
      t->omap_clear(coll->get_cid(), target_oid);
    }
  }
  t->truncate(coll->get_cid(), target_oid, recovery_info.size);
  if (omap_header.length()) {
    t->omap_setheader(coll->get_cid(), target_oid, omap_header);
  }
  if (complete || !recovery_info.object_exist) {
    co_return target_oid.hobj;
  }

  // clone overlap content in local object if using a new object
  auto st = co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
      store, coll, ghobject_t(recovery_info.soid), 0).handle_error(
      // Deliberately fatal, as in classic ReplicatedBackend (ceph_assert(r == 0)
      // under "if (recovery_info.object_exist)"): st.st_size selects the byte
      // ranges that the push did *not* carry and that must be cloned from the
      // local copy.  Substituting a zero size would silently skip those
      // clone_range() calls and complete the recovery with a holed object.
      crimson::ct_error::assert_all("stat failed during recovery clone")));

  uint64_t local_size = std::min(recovery_info.size, (uint64_t)st.st_size);
  interval_set<uint64_t> local_intervals_included, local_intervals_excluded;
  if (local_size) {
    local_intervals_included.insert(0, local_size);
    local_intervals_excluded.intersection_of(local_intervals_included, recovery_info.copy_subset);
    local_intervals_included.subtract(local_intervals_excluded);
  }
  for (auto [off, len] : local_intervals_included) {
    DEBUGDPP("clone_range {} {}~{}",
	     pg, recovery_info.soid, off, len);
    t->clone_range(coll->get_cid(), ghobject_t(recovery_info.soid),
		   target_oid, off, len, off);
  }
  co_return target_oid.hobj;
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::submit_push_data(
  const ObjectRecoveryInfo &recovery_info,
  bool first,
  bool complete,
  bool clear_omap,
  interval_set<uint64_t> data_zeros,
  interval_set<uint64_t> intervals_included,
  bufferlist data_included,
  bufferlist omap_header,
  const map<string, bufferlist, less<>> &attrs,
  map<string, bufferlist> omap_entries,
  ObjectStore::Transaction *t)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::submit_push_data);
  DEBUGDPP("", pg);
  auto target_oid  = co_await prep_push_target(
    recovery_info, first, complete,
    clear_omap, t, attrs,
    std::move(omap_header));

  uint32_t fadvise_flags = CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
  // Punch zeros for data, if fiemap indicates nothing but it is marked dirty
  if (!data_zeros.empty()) {
    data_zeros.intersection_of(recovery_info.copy_subset);
    assert(intervals_included.subset_of(data_zeros));
    data_zeros.subtract(intervals_included);

    DEBUGDPP("recovering object {} copy_subset: {} "
	     "intervals_included: {} data_zeros: {}",
	     pg, recovery_info.soid, recovery_info.copy_subset,
	     intervals_included, data_zeros);

    for (auto [start, len] : data_zeros) {
      t->zero(coll->get_cid(), ghobject_t(target_oid), start, len);
    }
  }
  uint64_t off = 0;
  for (auto [start, len] : intervals_included) {
    bufferlist bit;
    bit.substr_of(data_included, off, len);
    t->write(coll->get_cid(), ghobject_t(target_oid),
	     start, len, bit, fadvise_flags);
    off += len;
  }

  if (!omap_entries.empty())
    t->omap_setkeys(coll->get_cid(), ghobject_t(target_oid), omap_entries);
  if (!attrs.empty())
    t->setattrs(coll->get_cid(), ghobject_t(target_oid), attrs);

  if (complete) {
    if (!first) {
      DEBUGDPP("Removing oid {} from the temp collection",
	       pg, target_oid);
      clear_temp_obj(target_oid);
      t->remove(coll->get_cid(), ghobject_t(recovery_info.soid));
      t->collection_move_rename(coll->get_cid(), ghobject_t(target_oid),
				coll->get_cid(), ghobject_t(recovery_info.soid));
    }
    submit_push_complete(recovery_info, t);
  }
}

void ReplicatedRecoveryBackend::submit_push_complete(
  const ObjectRecoveryInfo &recovery_info,
  ObjectStore::Transaction *t)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::submit_push_complete);
  for (const auto& [oid, extents] : recovery_info.clone_subset) {
    for (const auto& [off, len] : extents) {
      DEBUGDPP("clone_range {} {}~{}", pg, oid, off, len);
      t->clone_range(coll->get_cid(), ghobject_t(oid), ghobject_t(recovery_info.soid),
                     off, len, off);
    }
  }
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_delete_reply(
  Ref<MOSDPGRecoveryDeleteReply> m)
{
  auto& p = m->objects.front();
  hobject_t soid = p.first;
  if (!is_recovering(soid)) {
    // that attempt has ended, and the next one sends the delete again
    return seastar::now();
  }
  ObjectRecoveryInfo recovery_info;
  recovery_info.version = p.second;
  pg.get_recovery_handler()->on_peer_recover(m->from, soid, recovery_info);
  get_recovering(soid).set_pushed(m->from);
  return seastar::now();
}

RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_recovery_op);
  if (pg.can_discard_replica_op(*m)) {
    DEBUGDPP("discarding {}", pg, *m);
    return seastar::now();
  }

  switch (m->get_header().type) {
  case MSG_OSD_PG_PULL:
    return handle_pull(boost::static_pointer_cast<MOSDPGPull>(m));
  case MSG_OSD_PG_PUSH:
    if (pg.is_primary()) {
      return handle_pull_response(
	boost::static_pointer_cast<MOSDPGPush>(m));
    } else {
      return handle_push(boost::static_pointer_cast<MOSDPGPush>(m));
    }
  case MSG_OSD_PG_PUSH_REPLY:
    return handle_push_reply(
	boost::static_pointer_cast<MOSDPGPushReply>(m));
  default:
    // delegate to parent class for handling backend-agnostic recovery ops.
    return RecoveryBackend::handle_recovery_op(std::move(m), conn);
  }
}

std::optional<ReplicatedRecoveryBackend::pushed_md_t>
ReplicatedRecoveryBackend::get_md_from_push_op(PushOp &push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::get_md_from_push_op);
  const auto oi_attr_iter = push_op.attrset.find(OI_ATTR);
  const auto ss_attr_iter = push_op.attrset.find(SS_ATTR);
  if (oi_attr_iter == push_op.attrset.end() ||
      (push_op.soid.is_head() && ss_attr_iter == push_op.attrset.end())) {
    ERRORDPP("{} without an object info or a snapset", pg, push_op.soid);
    return std::nullopt;
  }
  try {
    object_info_t oi(oi_attr_iter->second);
    if (oi.soid != push_op.soid) {
      ERRORDPP("the object info of {} is that of {}",
	       pg, push_op.soid, oi.soid);
      return std::nullopt;
    }

    crimson::osd::SnapSetContextRef ssc;
    if (ss_attr_iter != push_op.attrset.end()) {
      ssc = new crimson::osd::SnapSetContext(
	push_op.soid.get_snapdir());
      ssc->snapset = SnapSet(ss_attr_iter->second);
      ssc->exists = true;
    }
    return pushed_md_t{std::move(oi), std::move(ssc)};
  } catch (const buffer::error& e) {
    ERRORDPP("unable to decode the metadata of {}: {}",
	     pg, push_op.soid, e.what());
    return std::nullopt;
  }
}

}
