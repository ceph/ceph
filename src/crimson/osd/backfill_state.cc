// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <utility>
#include <boost/type_index.hpp>
#include <fmt/ranges.h>
#include "common/hobject.h"
#include "crimson/osd/backfill_state.h"
#include "osd/osd_types_fmt.h"

SET_SUBSYS(osd);

namespace crimson::osd {

BackfillState::BackfillState(
  BackfillState::BackfillListener& backfill_listener,
  std::unique_ptr<BackfillState::PeeringFacade> peering_state,
  std::unique_ptr<BackfillState::PGFacade> pg)
  : backfill_machine(*this,
                     backfill_listener,
                     std::move(peering_state),
                     std::move(pg)),
    progress_tracker(
      std::make_unique<BackfillState::ProgressTracker>(backfill_machine))
{
  LOG_PREFIX(BackfillState::BackfillState);
  DEBUGDPP("", *backfill_machine.pg);
  backfill_machine.initiate();
}

template <class S>
BackfillState::StateHelper<S>::StateHelper()
{
  LOG_PREFIX(BackfillState::StateHelper);
  DEBUGDPP("enter {}", pg(), boost::typeindex::type_id<S>().pretty_name());
}

template <class S>
BackfillState::StateHelper<S>::~StateHelper()
{
  LOG_PREFIX(BackfillState::StateHelper);
  DEBUG("exit {}", boost::typeindex::type_id<S>().pretty_name());
}

BackfillState::~BackfillState() = default;

BackfillState::BackfillMachine::BackfillMachine(
  BackfillState& backfill_state,
  BackfillState::BackfillListener& backfill_listener,
  std::unique_ptr<BackfillState::PeeringFacade> peering_state,
  std::unique_ptr<BackfillState::PGFacade> pg)
  : backfill_state(backfill_state),
    backfill_listener(backfill_listener),
    peering_state(std::move(peering_state)),
    pg(std::move(pg))
{}

BackfillState::BackfillMachine::~BackfillMachine() = default;

BackfillState::Initial::Initial(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Initial::Initial);
  backfill_state().last_backfill_started = peering_state().earliest_backfill();
    DEBUGDPP("{}: bft={} from {}",
      pg(),
      __func__,
      peering_state().get_backfill_targets(),
      backfill_state().last_backfill_started);
  for (const auto& bt : peering_state().get_backfill_targets()) {
    DEBUGDPP("{}: target shard {} from {}",
      pg(), __func__, bt, peering_state().get_peer_last_backfill(bt));
  }
  ceph_assert(peering_state().get_backfill_targets().size());
  ceph_assert(!backfill_state().last_backfill_started.is_max());
  backfill_state().replicas_in_backfill =
    peering_state().get_backfill_targets().size();
}

boost::statechart::result
BackfillState::Initial::react(const BackfillState::Triggered& evt)
{
  LOG_PREFIX(BackfillState::Initial::react::Triggered);
  DEBUGDPP("", pg());
  ceph_assert(backfill_state().last_backfill_started == \
              peering_state().earliest_backfill());
  ceph_assert(peering_state().is_backfilling());
  // initialize ReplicaBackfillIntervals
  for (const auto& bt : peering_state().get_backfill_targets()) {
    backfill_state().peer_backfill_info[bt].reset(
      peering_state().get_peer_last_backfill(bt));
  }
  backfill_state().backfill_info.reset(backfill_state().last_backfill_started);
  if (Enqueuing::all_enqueued(peering_state(),
                              backfill_state().backfill_info,
                              backfill_state().peer_backfill_info)) {
    DEBUGDPP("switching to Done state", pg());
    return transit<BackfillState::Done>();
  } else {
    DEBUGDPP("switching to Enqueuing state", pg());
    return transit<BackfillState::Enqueuing>();
  }
}

void BackfillState::on_log_trim(const eversion_t& trim_to)
{
  LOG_PREFIX(BackfillState::on_log_trim);
  if (backfill_info.version >= trim_to) {
    return;
  }
  // Nothing takes objects off the list while we are suspended, so new entries
  // could make it grow without a limit. Let it get too old instead, then
  // Enqueuing scans the primary again. Until it does, stay away from a list
  // that is too old, also after the resume: entries that it needs are gone.
  if (!changes_during_scan &&
      (is_suspended() ||
       backfill_info.version <
	 backfill_machine.peering_state->get_log_tail())) {
    return;
  }
  const auto& pg = *backfill_machine.pg;
  DEBUGDPP("the log is trimmed to {}, our list is from {}",
	   pg, trim_to, backfill_info.version);
  take_log_entries();
}

void BackfillState::take_log_entries()
{
  // Also raise the version for entries that change no object, such as errors.
  // The log can be trimmed up to one of them, and our list is not too old then.
  auto func = [this](const pg_log_entry_t& e) {
    if (changes_during_scan) {
      changes_during_scan->push_back(e);
    } else {
      apply_log_entry(e);
    }
    backfill_info.version = e.version;
  };
  backfill_machine.peering_state->scan_log_after(backfill_info.version, func);
  const eversion_t in_log = backfill_info.version;
  backfill_machine.pg->get_projected_log().scan_log_after(in_log, func);
}

void BackfillState::apply_log_entry(const pg_log_entry_t& e)
{
  LOG_PREFIX(BackfillState::apply_log_entry);
  const auto& pg = *backfill_machine.pg;
  const auto& peering_state = *backfill_machine.peering_state;
  DEBUGDPP("updating from version {}", pg, e.version);
  // Do not compare with backfill_info.begin: that is the first object of the
  // list, and a client can have created one before it.
  if (e.soid < last_backfill_started || e.soid >= backfill_info.end) {
    return;
  }
  auto& objects = backfill_info.objects;
  if (e.is_update()) {
    DEBUGDPP("{} updated to ver {}", pg, e.soid, e.version);
    if (e.written_shards.empty()) {
      // Log entry updates all shards, replace all entries for e.soid
      objects.erase(e.soid);
      objects.insert(
	std::make_pair(e.soid,
		       std::make_pair(shard_id_t::NO_SHARD, e.version)));
    } else {
      // Update backfill interval for shards modified by log entry
      std::map<shard_id_t,eversion_t> versions;
      // Create map from existing entries in backfill entry
      const auto & [begin, end] = objects.equal_range(e.soid);
      for (const auto & entry : std::ranges::subrange(begin, end)) {
	const auto & [shard, version] = entry.second;
	versions[shard] = version;
      }
      // Update entries in map that are modified by log entry
      // backfill_targets and versions are keyed by absolute shard id,
      // but written_shards holds relative ids (as in classic
      // PrimaryLogPG::update_range()).
      bool uses_default = false;
      const pg_pool_t &pool = peering_state.get_pool();
      for (const auto & shard : peering_state.get_backfill_targets()) {
	if (e.is_written_shard(pool.get_relative_shard(shard.shard))) {
	  versions.erase(shard.shard);
	  uses_default = true;
	} else {
	  if (!versions.contains(shard.shard)) {
	    versions[shard.shard] = e.prior_version;
	  }
	  //Else: keep existing version
	}
      }
      if (uses_default) {
	versions[shard_id_t::NO_SHARD] = e.version;
      } else {
	versions.erase(shard_id_t::NO_SHARD);
      }
      // Erase and recreate backfill interval for e.soid using map
      objects.erase(e.soid);
      for (auto & [shard, version] : versions) {
	objects.insert(
	  std::make_pair(e.soid, std::make_pair(shard, version)));
      }
    }
  } else if (e.is_delete()) {
    DEBUGDPP("{} removed", pg, e.soid);
    objects.erase(e.soid); // Erase all entries for e.soid
  }
}

// -- Enqueuing
void BackfillState::Enqueuing::maybe_update_range()
{
  LOG_PREFIX(BackfillState::Enqueuing::maybe_update_range);
  if (auto& primary_bi = backfill_state().backfill_info;
      primary_bi.version >= pg().get_projected_last_update()) {
    INFODPP("bi is current", pg());
    ceph_assert(primary_bi.version == pg().get_projected_last_update());
  } else if (primary_bi.version >= peering_state().get_log_tail()) {
    DEBUGDPP("bi is old, ({}) can be updated with log to {}",
	     pg(),
	     primary_bi.version,
	     pg().get_projected_last_update());
    // The newest entry can be in neither log yet, see PG::submit_log_entries().
    // Then the version stays below projected_last_update, and the next call
    // takes the entry. After a split, both logs can even be empty.
    backfill_state().take_log_entries();
  } else {
    ceph_abort_msg(
      "scan_range should have raised primary_bi.version past log_tail");
  }
}

void BackfillState::Enqueuing::trim_backfill_infos()
{
  for (const auto& bt : peering_state().get_backfill_targets()) {
    backfill_state().peer_backfill_info[bt].trim_to(
      std::max(peering_state().get_peer_last_backfill(bt),
               backfill_state().last_backfill_started));
  }
  backfill_state().backfill_info.trim_to(
    backfill_state().last_backfill_started);
}

/* static */ bool BackfillState::Enqueuing::all_enqueued(
  const PeeringFacade& peering_state,
  const PrimaryBackfillInterval& backfill_info,
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info)
{
  const bool all_local_enqueued = \
    backfill_info.extends_to_end() && backfill_info.empty();
  const bool all_peer_enqueued = std::all_of(
    std::begin(peer_backfill_info),
    std::end(peer_backfill_info),
    [] (const auto& kv) {
      [[maybe_unused]] const auto& [ shard, peer_backfill_info ] = kv;
      return peer_backfill_info.extends_to_end() && peer_backfill_info.empty();
    });
  return all_local_enqueued && all_peer_enqueued;
}

hobject_t BackfillState::Enqueuing::earliest_peer_backfill(
  const std::map<pg_shard_t,
                 ReplicaBackfillInterval>& peer_backfill_info) const
{
  hobject_t e = hobject_t::get_max();
  for (const pg_shard_t& bt : peering_state().get_backfill_targets()) {
    const auto iter = peer_backfill_info.find(bt);
    ceph_assert(iter != peer_backfill_info.end());
    e = std::min(e, iter->second.begin);
  }
  return e;
}

bool BackfillState::Enqueuing::should_rescan_replicas(
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
  const PrimaryBackfillInterval& backfill_info) const
{
  const auto& targets = peering_state().get_backfill_targets();
  return std::any_of(std::begin(targets), std::end(targets),
    [&] (const auto& bt) {
      return ReplicasScanning::replica_needs_scan(peer_backfill_info.at(bt),
                                                  backfill_info);
    });
}

bool BackfillState::Enqueuing::should_rescan_primary(
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
  const PrimaryBackfillInterval& backfill_info) const
{
  return backfill_info.begin <= earliest_peer_backfill(peer_backfill_info) &&
	 !backfill_info.extends_to_end() && backfill_info.empty();
}

void BackfillState::Enqueuing::trim_backfilled_object_from_intervals(
  BackfillState::Enqueuing::result_t&& result,
  hobject_t& last_backfill_started,
  std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info)
{
  std::for_each(std::begin(result.pbi_targets), std::end(result.pbi_targets),
    [&peer_backfill_info] (const auto& bt) {
      peer_backfill_info.at(bt).pop_front();
    });
  last_backfill_started = std::move(result.new_last_backfill_started);
}

BackfillState::Enqueuing::result_t
BackfillState::Enqueuing::remove_on_peers(const hobject_t& check)
{
  LOG_PREFIX(BackfillState::Enqueuing::remove_on_peers);
  // set `new_last_backfill_started` to `check`
  result_t result { {}, check };
  for (const auto& bt : peering_state().get_backfill_targets()) {
    const auto& pbi = backfill_state().peer_backfill_info.at(bt);
    if (pbi.begin == check) {
      result.pbi_targets.insert(bt);
      const auto& version = pbi.objects.begin()->second;
      // An object that stays is not done. Nothing waits for it, but it must
      // not take last_backfill past itself.
      if (backfill_listener().enqueue_drop(bt, pbi.begin, version)) {
        backfill_state().progress_tracker->enqueue_drop(pbi.begin);
      }
    }
  }
  DEBUGDPP("BACKFILL removing {} from peers {}",
	   pg(), check, result.pbi_targets);
  ceph_assert(!result.pbi_targets.empty());
  return result;
}

BackfillState::Enqueuing::result_t
BackfillState::Enqueuing::update_on_peers(const hobject_t& check)
{
  LOG_PREFIX(BackfillState::Enqueuing::update_on_peers);
  DEBUGDPP("check={}", pg(), check);
  const auto& primary_bi = backfill_state().backfill_info;
  result_t result { {}, primary_bi.begin };
  std::map<hobject_t, std::pair<eversion_t, std::vector<pg_shard_t>>> backfills;

  std::map<shard_id_t,eversion_t> versions;
  auto it = primary_bi.objects.begin();
  const hobject_t& hoid = it->first;
  eversion_t obj_v;
  while (it != primary_bi.objects.end() && it->first == hoid) {
    obj_v = std::max(obj_v, it->second.second);
    versions[it->second.first] = it->second.second;
    ++it;
  }
  if (backfill_state().expected_lost_deletes.contains(primary_bi.begin)) {
    // on_lost_delete_logged() pushes the delete, also to those targets that
    // have the right version now
    backfill_state().progress_tracker->enqueue_push(primary_bi.begin);
  }

  for (const auto& bt : peering_state().get_backfill_targets()) {
    const auto& peer_bi = backfill_state().peer_backfill_info.at(bt);

    // Find all check peers that have the wrong version
    if (check == primary_bi.begin && check == peer_bi.begin) {
      eversion_t replicaobj_v;
      if (versions.contains(bt.shard)) {
	replicaobj_v = versions.at(bt.shard);
      } else {
	replicaobj_v = versions.at(shard_id_t::NO_SHARD);
      }
      // Version 0 means that the object info could not be read. If neither
      // side can read its own, the copies are not the same, but damaged.
      if (peer_bi.objects.begin()->second != replicaobj_v ||
	  replicaobj_v == eversion_t{}) {
	std::ignore = backfill_state().progress_tracker->enqueue_push(
	  primary_bi.begin);
	auto &[v, peers] = backfills[primary_bi.begin];
	assert(v == obj_v || v == eversion_t());
	v = obj_v;
	peers.push_back(bt);
      } else {
        // it's fine, keep it! OR already recovering
      }
      result.pbi_targets.insert(bt);
    } else {
      // Only include peers that we've caught up to their backfill line
      // otherwise, they only appear to be missing this object
      // because their peer_bi.begin > backfill_info.begin.
      if (primary_bi.begin > peering_state().get_peer_last_backfill(bt)) {
	std::ignore = backfill_state().progress_tracker->enqueue_push(
	  primary_bi.begin);
	auto &[v, peers] = backfills[primary_bi.begin];
	assert(v == obj_v || v == eversion_t());
	v = obj_v;
	peers.push_back(bt);
      }
    }
  }
  for (auto &backfill : backfills) {
    auto &soid = backfill.first;
    auto &obj_v = backfill.second.first;
    auto &peers = backfill.second.second;
    backfill_listener().enqueue_push(soid, obj_v, peers);
  }
  // does nothing if a push of the object is on its way
  backfill_state().progress_tracker->keep(primary_bi.begin);
  return result;
}

bool BackfillState::Enqueuing::Enqueuing::all_emptied(
  const PrimaryBackfillInterval& local_backfill_info,
  const std::map<pg_shard_t,
                 ReplicaBackfillInterval>& peer_backfill_info) const
{
  const auto& targets = peering_state().get_backfill_targets();
  const auto replicas_emptied =
    std::all_of(std::begin(targets), std::end(targets),
      [&] (const auto& bt) {
        return peer_backfill_info.at(bt).empty();
      });
  return local_backfill_info.empty() && replicas_emptied;
}

BackfillState::Enqueuing::Enqueuing(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Enqueuing::Enqueuing);
  auto& primary_bi = backfill_state().backfill_info;

  // update our local interval to cope with recent changes
  primary_bi.begin = backfill_state().last_backfill_started;
  if (primary_bi.version < peering_state().get_log_tail()) {
    // There is no list yet, or it got too old while we were suspended. Apart
    // from that, on_log_trim() keeps the list from getting too old, so that
    // this scan is not repeated. The PG goes on during a scan, unlike that of
    // the classic OSD. So under load, the log could be too short again after
    // each scan, and nothing would ever be pushed.
    WARNDPP("bi is old, rescanning of local backfill_info", pg());
    post_event(RequestPrimaryScanning{});
    return;
  } else {
    maybe_update_range();
  }
  trim_backfill_infos();

  if (should_rescan_primary(backfill_state().peer_backfill_info,
				   primary_bi)) {
    // need to grab one another chunk of the object namespace and restart
    // the queueing.
    DEBUGDPP("reached end for current local chunk", pg());
    post_event(RequestPrimaryScanning{});
    return;
  }

  do {
    if (!backfill_listener().budget_available()) {
      // Only the completion of a push gets us out of Waiting. Drops are not
      // answered, they stay in the registry until a later push completes.
      if (backfill_state().progress_tracker->tracked_pushes_completed()) {
        INFODPP("backfill budget unavailable with no push in flight, "
                "entering BudgetBlocked", pg());
        post_event(RequestBudgetBlocked{});
      } else {
        post_event(RequestWaiting{});
      }
      return;
    } else if (should_rescan_replicas(backfill_state().peer_backfill_info,
				      primary_bi)) {
      // Count simultaneous scans as a single op and let those complete
      post_event(RequestReplicasScanning{});
      return;
    }

    if (all_emptied(primary_bi, backfill_state().peer_backfill_info)) {
      break;
    }
    // Get object within set of peers to operate on and the set of targets
    // for which that object applies.
    if (const hobject_t check = \
          earliest_peer_backfill(backfill_state().peer_backfill_info);
        check < primary_bi.begin) {
      // Don't increment ops here because deletions
      // are cheap and not replied to unlike real recovery_ops,
      // and we can't increment ops without requeueing ourself
      // for recovery.
      auto result = remove_on_peers(check);
      trim_backfilled_object_from_intervals(std::move(result),
					    backfill_state().last_backfill_started,
					    backfill_state().peer_backfill_info);
      backfill_listener().maybe_flush();
    } else if (!primary_bi.empty()) {
      auto result = update_on_peers(check);
      trim_backfilled_object_from_intervals(std::move(result),
					    backfill_state().last_backfill_started,
					    backfill_state().peer_backfill_info);
      primary_bi.pop_front();
      backfill_listener().maybe_flush();
    } else {
      break;
    }
  } while (!all_emptied(primary_bi, backfill_state().peer_backfill_info));

  if (should_rescan_primary(backfill_state().peer_backfill_info,
				   primary_bi)) {
    // need to grab one another chunk of the object namespace and restart
    // the queueing.
    DEBUGDPP("reached end for current local chunk", pg());
    post_event(RequestPrimaryScanning{});
    return;
  } else if (should_rescan_replicas(backfill_state().peer_backfill_info,
				    primary_bi)) {
    // The loop has ended with the last object of this chunk. If that was
    // removed, there may be no push whose completion brings us back here.
    DEBUGDPP("reached end for current chunk of a replica", pg());
    post_event(RequestReplicasScanning{});
    return;
  } else {
    if (backfill_state().progress_tracker->tracked_pushes_completed()
	&& Enqueuing::all_enqueued(peering_state(),
				   backfill_state().backfill_info,
				   backfill_state().peer_backfill_info)) {
      backfill_state().progress_tracker->complete_drops();
      backfill_state().last_backfill_started = hobject_t::get_max();
      backfill_listener().update_peers_last_backfill(hobject_t::get_max());
    }
    DEBUGDPP("reached end for both local and all peers "
	     "but still has in-flight operations", pg());
    post_event(RequestWaiting{});
  }
}

// -- PrimaryScanning
BackfillState::PrimaryScanning::PrimaryScanning(my_context ctx)
  : my_base(ctx)
{
  backfill_state().backfill_info.version = peering_state().get_pg_committed_to();
  backfill_state().changes_during_scan.emplace();
  backfill_listener().request_primary_scan(
    backfill_state().backfill_info.begin);
}

boost::statechart::result
BackfillState::PrimaryScanning::react(PrimaryScanned evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::PrimaryScanned);
  DEBUGDPP("", pg());
  // on_log_trim() can have raised the version since the start of the scan
  evt.result.version = backfill_state().backfill_info.version;
  backfill_state().backfill_info = std::move(evt.result);
  const auto changes =
    std::exchange(backfill_state().changes_during_scan, std::nullopt);
  ceph_assert(changes);
  for (const auto& e : *changes) {
    backfill_state().apply_log_entry(e);
  }
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

boost::statechart::result
BackfillState::PrimaryScanning::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::SuspendBackfill);
  DEBUGDPP("suspended within PrimaryScanning", pg());
  backfill_state().on_suspended();
  return discard_event();
}

boost::statechart::result
BackfillState::PrimaryScanning::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::Triggered);
  ceph_assert(backfill_state().is_suspended());
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  return discard_event();
}

boost::statechart::result
BackfillState::PrimaryScanning::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::ObjectPushed);
  DEBUGDPP("PrimaryScanning::react() on ObjectPushed; evt.object={}",
    pg(), evt.object);
  // Do not end the backfill here, even if this was the last object of our old
  // list: the new one can have objects that clients have created since.
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, false);
  return discard_event();
}

// -- ReplicasScanning
bool BackfillState::ReplicasScanning::replica_needs_scan(
  const ReplicaBackfillInterval& replica_backfill_info,
  const PrimaryBackfillInterval& local_backfill_info)
{
  return replica_backfill_info.empty() && \
         replica_backfill_info.begin <= local_backfill_info.begin && \
         !replica_backfill_info.extends_to_end();
}

BackfillState::ReplicasScanning::ReplicasScanning(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::ReplicasScanning);
  for (const auto& bt : peering_state().get_backfill_targets()) {
    if (const auto& pbi = backfill_state().peer_backfill_info.at(bt);
        replica_needs_scan(pbi, backfill_state().backfill_info)) {
	DEBUGDPP("scanning peer osd.{} from {}", pg(), bt, pbi.end);
      backfill_listener().request_replica_scan(bt, pbi.end, hobject_t{});

      ceph_assert(waiting_on_backfill.find(bt) == \
                  waiting_on_backfill.end());
      waiting_on_backfill.insert(bt);
    }
  }
  ceph_assert(!waiting_on_backfill.empty());
  // TODO: start_recovery_op(hobject_t::get_max()); // XXX: was pbi.end
}

#if 0
BackfillState::ReplicasScanning::~ReplicasScanning()
{
  // TODO: finish_recovery_op(hobject_t::get_max());
}
#endif

boost::statechart::result
BackfillState::ReplicasScanning::react(ReplicaScanned evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::ReplicaScanned);
  DEBUGDPP("got scan result from osd={}, result={}",
    pg(), evt.from, evt.result);
  // TODO: maybe we'll be able to move waiting_on_backfill from
  // the machine to the state.
  ceph_assert(peering_state().is_backfill_target(evt.from));
  if (waiting_on_backfill.contains(evt.from) &&
      evt.result.begin != backfill_state().peer_backfill_info[evt.from].end) {
    // We asked twice for the range before this one, see SuspendBackfill
    DEBUGDPP("not the answer to our last request", pg());
    return discard_event();
  }
  if (waiting_on_backfill.erase(evt.from)) {
    backfill_state().peer_backfill_info[evt.from] = std::move(evt.result);
    if (waiting_on_backfill.empty()) {
      ceph_assert(backfill_state().peer_backfill_info.size() == \
                  peering_state().get_backfill_targets().size());
      ceph_assert(!backfill_state().is_suspended());
      return transit<Enqueuing>();
    }
  } else {
    // we suspended backfill for a while due to a too full, and this
    // is an extra response from a non-too-full peer
    DEBUGDPP("suspended backfill (too full?)", pg());
  }
  return discard_event();
}

boost::statechart::result
BackfillState::ReplicasScanning::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::SuspendBackfill);
  DEBUGDPP("suspended within ReplicasScanning", pg());
  // A target that is too full does not answer: it gives its reservation back,
  // and that is what suspends us. So stop waiting, and ask again on resume.
  // The other targets may still answer the old request then, and once more
  // later. The first answer will do, as a target does not change beyond
  // last_backfill_started. The second one is ignored.
  waiting_on_backfill.clear();
  backfill_state().on_suspended();
  backfill_state().go_enqueuing_on_resume();
  return discard_event();
}

boost::statechart::result
BackfillState::ReplicasScanning::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::Triggered);
  ceph_assert(backfill_state().is_suspended());
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  return discard_event();
}

boost::statechart::result
BackfillState::ReplicasScanning::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::ObjectPushed);
  DEBUGDPP("ReplicasScanning::react() on ObjectPushed; evt.object={}",
    pg(), evt.object);
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, true);
  return discard_event();
}


// -- Waiting
BackfillState::Waiting::Waiting(my_context ctx)
  : my_base(ctx)
{
}

boost::statechart::result
BackfillState::Waiting::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::ObjectPushed);
  DEBUGDPP("Waiting::react() on ObjectPushed; evt.object={}", pg(), evt.object);
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, false);
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

boost::statechart::result
BackfillState::Waiting::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::SuspendBackfill);
  DEBUGDPP("suspended within Waiting", pg());
  backfill_state().on_suspended();
  return discard_event();
}

boost::statechart::result
BackfillState::Waiting::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::Triggered);
  ceph_assert(backfill_state().is_suspended());
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  return discard_event();
}

// -- BudgetBlocked
BackfillState::BudgetBlocked::BudgetBlocked(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::BudgetBlocked);
  DEBUGDPP("budget unavailable with nothing in flight, "
           "waiting for throttle slot to become available", pg());
  backfill_listener().request_budget_retry();
}

boost::statechart::result
BackfillState::BudgetBlocked::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::ObjectPushed);
  DEBUGDPP("BudgetBlocked::react() on ObjectPushed; evt.object={}",
    pg(), evt.object);
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, false);
  return discard_event();
}

boost::statechart::result
BackfillState::BudgetBlocked::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::SuspendBackfill);
  DEBUGDPP("suspended within BudgetBlocked", pg());
  backfill_state().on_suspended();
  return discard_event();
}

boost::statechart::result
BackfillState::BudgetBlocked::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::Triggered);
  ceph_assert(backfill_state().is_suspended());
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  return discard_event();
}

boost::statechart::result
BackfillState::BudgetBlocked::react(BudgetAvailable evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::BudgetAvailable);
  DEBUGDPP("BudgetBlocked::react() on BudgetAvailable", pg());
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

// -- Done
BackfillState::Done::Done(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Done::Done);
  INFODPP("backfill is done", pg());
  backfill_listener().backfilled();
}

boost::statechart::result
BackfillState::Done::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::Done::react::Triggered);
  DEBUGDPP("nothing left to do", pg());
  backfill_listener().backfilled();
  return discard_event();
}

// -- Crashed
BackfillState::Crashed::Crashed()
{
  ceph_abort_msg("{}: this should not happen");
}

// ProgressTracker is an intermediary between the BackfillListener and
// BackfillMachine + its states. All requests to push or drop an object
// are directed through it. The same happens with notifications about
// completing given operations which are generated by BackfillListener
// and dispatched as i.e. ObjectPushed events.
// This allows ProgressTacker to track the list of in-flight operations
// which is essential to make the decision whether the entire machine
// should switch from Waiting to Done keep in Waiting.
// ProgressTracker also coordinates .last_backfill_started and stats
// updates.
bool BackfillState::ProgressTracker::tracked_objects_completed() const
{
  return registry.empty();
}

bool BackfillState::ProgressTracker::enqueue_push(const hobject_t& obj)
{
  const auto [it, first_seen] = registry.try_emplace(
    obj, registry_item_t{op_stage_t::enqueued_push, {}});
  if (first_seen) {
    // multiple targets may enqueue the same object; only count it once
    ++num_pending_pushes;
  } else if (it->second.stage != op_stage_t::enqueued_push) {
    // It has been pushed or dropped before, and is still in here because an
    // earlier object is not done yet. A client write made another push
    // necessary, see expect_standalone_push().
    it->second = registry_item_t{op_stage_t::enqueued_push, {}};
    ++num_pending_pushes;
  }
  return first_seen;
}

void BackfillState::ProgressTracker::enqueue_drop(const hobject_t& obj)
{
  registry.try_emplace(
    obj, registry_item_t{op_stage_t::enqueued_drop, {}});
}

void BackfillState::ProgressTracker::keep(const hobject_t& obj)
{
  // Without num_bytes: that of a target starts with what it has, unlike the
  // number of objects.
  object_stat_sum_t stats;
  stats.num_objects = 1;
  stats.num_object_clones = obj.is_snap();

  if (!registry.empty()) {
    // One entry for all objects in a row, as there can be very many. That is
    // the same for a target unless its last_backfill is between them.
    const auto last = std::prev(registry.end());
    const auto& targets = peering_state().get_backfill_targets();
    if (last->second.stage == op_stage_t::kept &&
        last->first < obj &&
        std::none_of(
          std::begin(targets), std::end(targets),
          [this, &obj, &last](const auto& bt) {
            const auto& last_backfill = peering_state().get_peer_last_backfill(bt);
            return last->first <= last_backfill && last_backfill < obj;
          })) {
      auto node = registry.extract(last);
      node.key() = obj;
      node.mapped().stats.add(stats);
      registry.insert(std::end(registry), std::move(node));
      return;
    }
  }
  const auto [it, first_seen] = registry.try_emplace(
    obj, registry_item_t{op_stage_t::kept, stats});
  if (!first_seen && it->second.stage != op_stage_t::enqueued_push) {
    it->second.stats.add(stats);
  }
}

void BackfillState::ProgressTracker::apply_stats(
  const hobject_t& obj,
  const object_stat_sum_t& delta_stats)
{
  const auto [it, first_seen] = registry.try_emplace(
    obj, registry_item_t{op_stage_t::kept, delta_stats});
  // What is pushed is counted as it is at the end of the push.
  if (!first_seen && it->second.stage != op_stage_t::enqueued_push) {
    it->second.stats.add(delta_stats);
  }
}

void BackfillState::ProgressTracker::count_on_targets(
  const hobject_t& obj,
  const object_stat_sum_t& stats)
{
  pg_stat_t pg_stats;
  pg_stats.stats.sum = stats;
  peering_state().update_complete_backfill_object_stats(obj, pg_stats);
}

void BackfillState::ProgressTracker::complete_to(
  const hobject_t& obj,
  const object_stat_sum_t& stats,
  bool may_push_to_max)
{
  LOG_PREFIX(BackfillState::ProgressTracker::complete_to);
  DEBUGDPP("obj={}", pg(), obj);
  if (auto completion_iter = registry.find(obj);
      completion_iter != std::end(registry)) {
    if (completion_iter->second.stage == op_stage_t::enqueued_push) {
      ceph_assert(num_pending_pushes > 0);
      --num_pending_pushes;
    }
    completion_iter->second = \
      registry_item_t{ op_stage_t::completed_push, stats };
  } else {
    ceph_abort_msg("completing untracked object shall not happen");
  }
  auto new_last_backfill = peering_state().earliest_backfill();
  for (auto it = std::begin(registry);
       it != std::end(registry) &&
         it->second.stage != op_stage_t::enqueued_push;
       it = registry.erase(it)) {
    auto& [soid, item] = *it;
    count_on_targets(soid, item.stats);
    assert(soid > new_last_backfill);
    new_last_backfill = soid;
  }
  if (may_push_to_max &&
      Enqueuing::all_enqueued(peering_state(),
                              backfill_state().backfill_info,
                              backfill_state().peer_backfill_info) &&
      tracked_objects_completed()) {
    backfill_state().last_backfill_started = hobject_t::get_max();
    backfill_listener().update_peers_last_backfill(hobject_t::get_max());
  } else {
    backfill_listener().update_peers_last_backfill(new_last_backfill);
  }
}

void BackfillState::ProgressTracker::complete_drops()
{
  LOG_PREFIX(BackfillState::ProgressTracker::complete_drops);
  ceph_assert(num_pending_pushes == 0);
  auto new_last_backfill = peering_state().earliest_backfill();
  for (auto it = std::begin(registry);
       it != std::end(registry);
       it = registry.erase(it)) {
    const auto& [soid, item] = *it;
    ceph_assert(item.stage != op_stage_t::enqueued_push);
    DEBUGDPP("draining obj={}", pg(), soid);
    count_on_targets(soid, item.stats);
    assert(soid > new_last_backfill);
    new_last_backfill = soid;
  }
  backfill_listener().update_peers_last_backfill(new_last_backfill);
}

void BackfillState::enqueue_standalone_push(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers) {
  progress_tracker->enqueue_push(obj);
  backfill_machine.backfill_listener.enqueue_push(obj, v, peers);
}

void BackfillState::expect_standalone_push(const hobject_t &obj)
{
  progress_tracker->enqueue_push(obj);
}

void BackfillState::apply_stats(
  const hobject_t& obj,
  const object_stat_sum_t& delta_stats)
{
  if (obj > last_backfill_started ||
      obj <= backfill_machine.peering_state->earliest_backfill()) {
    return;
  }
  // The number of reads does not matter for a target, and there can be very
  // many objects that are only read.
  object_stat_sum_t changes = delta_stats;
  changes.num_rd = 0;
  changes.num_rd_kb = 0;
  if (!changes.is_zero()) {
    progress_tracker->apply_stats(obj, changes);
  }
}

void BackfillState::expect_lost_delete(const hobject_t &obj)
{
  if (obj > last_backfill_started) {
    expected_lost_deletes.insert(obj);
  } else if (obj > backfill_machine.peering_state->earliest_backfill()) {
    progress_tracker->enqueue_push(obj);
  }
}

void BackfillState::on_lost_delete_logged(
  const hobject_t &obj,
  const eversion_t &v)
{
  LOG_PREFIX(BackfillState::on_lost_delete_logged);
  expected_lost_deletes.erase(obj);
  if (obj > last_backfill_started) {
    return;
  }
  const auto& peering_state = *backfill_machine.peering_state;
  std::vector<pg_shard_t> peers;
  for (const auto& bt : peering_state.get_backfill_targets()) {
    if (obj > peering_state.get_peer_last_backfill(bt)) {
      peers.push_back(bt);
    }
  }
  if (!peers.empty()) {
    // Not enqueue_drop(): the targets do not answer that, and older OSDs do
    // not order it with the writes that follow. A client could create the
    // object again before it is gone. It waits for the end of a push.
    DEBUGDPP("deleting {} v {} from {}", *backfill_machine.pg, obj, v, peers);
    enqueue_standalone_push(obj, v, peers);
  }
}

std::ostream &operator<<(std::ostream &out, const BackfillState::PGFacade &pg) {
  return pg.print(out);
}

} // namespace crimson::osd
