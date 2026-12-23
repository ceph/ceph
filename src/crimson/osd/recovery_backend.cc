// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <chrono>
#include <utility>

#include <fmt/format.h>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/with_timeout.hh>

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/replicated_recovery_backend.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/osd_operations/background_recovery.h"

#include "messages/MOSDFastDispatchOp.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "osd/osd_types.h"

SET_SUBSYS(osd);

namespace crimson::osd {

hobject_t RecoveryBackend::get_temp_recovery_object(
  const hobject_t& target,
  eversion_t version) const
{
  LOG_PREFIX(RecoveryBackend::get_temp_recovery_object);
  hobject_t hoid =
    target.make_temp_hobject(fmt::format("temp_recovering_{}_{}_{}_{}",
                                         pg.get_info().pgid,
                                         version,
                                         pg.get_info().history.same_interval_since,
                                         target.snap));
  DEBUGDPP("{}", pg, hoid);
  return hoid;
}

void RecoveryBackend::add_temp_obj(const hobject_t &oid)
{
  backend->add_temp_obj(oid);
}

void RecoveryBackend::clear_temp_obj(const hobject_t &oid)
{
  backend->clear_temp_obj(oid);
}

void RecoveryBackend::check_recovery_sources(const OSDMapRef& newmap)
{
  LOG_PREFIX(RecoveryBackend::check_recovery_sources);
  for (auto& [soid, waiter] : recovering) {
    if (!waiter->is_pulling() ||
	!waiter->pull_info ||
	!newmap->is_down(waiter->pull_info->from.osd)) {
      continue;
    }
    if (waiter->pull_info->applying) {
      // whoever applies the answer repeats the pull if there is more to come
      DEBUGDPP("osd {} is down, its answer for {} is being applied",
	       pg, waiter->pull_info->from.osd, soid);
      waiter->pull_info->source_lost = true;
      continue;
    }
    DEBUGDPP("repeating pulling for {}, due to osd {} down",
	     pg, waiter->pull_info->soid, waiter->pull_info->from.osd);
    waiter->repeat_pull();
  }
}

bool RecoveryBackend::take_outdated_copies()
{
  LOG_PREFIX(RecoveryBackend::take_outdated_copies);
  auto& peering_state = pg.get_peering_state();
  if (outdated_copies.empty() ||
      !peering_state.all_unfound_are_queried_or_lost(
	  peering_state.get_osdmap())) {
    return false;
  }
  const auto& missing_loc = peering_state.get_missing_loc();
  const auto& peer_missing = peering_state.get_peer_missing();
  bool taken = false;
  for (auto& entry : outdated_copies) {
    const hobject_t& soid = entry.first;
    auto& copies = entry.second;
    if (!missing_loc.is_unfound(soid) || is_recovering(soid)) {
      continue;
    }
    // An OSD that has gone down since is forgotten, and looked at again when
    // it is back.
    std::erase_if(copies, [&peer_missing, &soid](const auto& copy) {
      const auto peer = peer_missing.find(copy.first);
      return peer == peer_missing.end() || !peer->second.is_missing(soid);
    });
    const auto newest = std::max_element(
      copies.begin(), copies.end(),
      [](const auto& lhs, const auto& rhs) {
      return lhs.second < rhs.second;
    });
    if (newest == copies.end()) {
      continue;
    }
    INFODPP("{} is unfound, going back to version {} of {}",
	    pg, soid, newest->second, newest->first);
    // the opposite of on_failed_recover()
    const eversion_t need =
      peer_missing.at(newest->first).get_items().at(soid).need;
    peering_state.on_peer_recover(newest->first, soid, need);
    taken = true;
  }
  return taken;
}

void RecoveryBackend::clean_up(ceph::os::Transaction& t,
			       interrupt_cause_t why)
{
  for_each_temp_obj([&](auto &soid) {
    t.remove(pg.get_collection_ref()->get_cid(),
	      ghobject_t(soid, ghobject_t::NO_GEN, pg.get_pg_whoami().shard));
  });
  clear_temp_objs();

  replica_push_targets.clear();

  for (auto& [soid, recovery_waiter] : recovering) {
    recovery_waiter->drop_clone_locks();
    if (recovery_waiter->obc) {
      recovery_waiter->obc->interrupt(
	  ::crimson::common::actingset_changed(
	      pg.is_primary()));
    }
    recovery_waiter->interrupt(why);
  }
  recovering.clear();
  drop_recovery_ops();

  // Client requests wait for these. Each is started again in the new
  // interval, and what waits here is the instance of the old one.
  for (auto& [soid, promise] : std::exchange(unfound, {})) {
    promise.set_exception(
      crimson::common::actingset_changed(pg.is_primary()));
  }
  outdated_copies.clear();
  end_name_lookups();
  listed_names.clear();
}

void RecoveryBackend::end_name_lookups()
{
  for (auto& [begin, lookup] : std::exchange(name_lookups, {})) {
    // who waits for it finds that the interval is over, or the PG is stopping
    lookup->answered.set_value();
  }
}

void RecoveryBackend::WaitForObjectRecovery::interrupt(interrupt_cause_t why) {
  switch(why) {
  case interrupt_cause_t::INTERVAL_CHANGE:
    if (readable) {
      readable->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      readable.reset();
    }
    if (recovered) {
      recovered->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      recovered.reset();
    }
    if (pulled) {
      pulled->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      pulled.reset();
    }
    for (auto& [pg_shard, pr] : pushes) {
      pr.set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
    }
    pushes.clear();
    break;
  default:
    ceph_abort_msg("impossible");
    break;
  }
}

void RecoveryBackend::WaitForObjectRecovery::stop() {
  if (readable) {
    readable->set_exception(
      crimson::common::system_shutdown_exception());
    readable.reset();
  }
  if (recovered) {
    recovered->set_exception(
      crimson::common::system_shutdown_exception());
    recovered.reset();
  }
  if (pulled) {
    pulled->set_exception(
      crimson::common::system_shutdown_exception());
    pulled.reset();
  }
  for (auto& [pg_shard, pr] : pushes) {
    pr.set_exception(
      crimson::common::system_shutdown_exception());
  }
  pushes.clear();
}

void RecoveryBackend::handle_backfill_finish(
  MOSDPGBackfill& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_finish);
  DEBUGDPP("", pg);
  ceph_assert(!pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 1);
  auto reply = crimson::make_message<MOSDPGBackfill>(
    MOSDPGBackfill::OP_BACKFILL_FINISH_ACK,
    pg.get_osdmap_epoch(),
    m.query_epoch,
    spg_t(pg.get_pgid().pgid, pg.get_primary().shard));
  reply->set_priority(pg.get_recovery_op_priority());
  std::ignore = conn->send(std::move(reply));
  shard_services.start_operation<crimson::osd::LocalPeeringEvent>(
    static_cast<crimson::osd::PG*>(&pg),
    pg.get_pg_whoami(),
    pg.get_pgid(),
    pg.get_osdmap_epoch(),
    pg.get_osdmap_epoch(),
    RecoveryDone{});
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill_progress(
  MOSDPGBackfill& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_progress);
  DEBUGDPP("", pg);
  ceph_assert(!pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 2);

  ObjectStore::Transaction t;
  pg.get_peering_state().update_backfill_progress(
    m.last_backfill,
    m.stats,
    m.op == MOSDPGBackfill::OP_BACKFILL_PROGRESS,
    t);
  DEBUGDPP("submitting transaction", pg);
  return crimson::os::with_store_do_transaction(
    shard_services.get_store(pg.get_store_index()),
    pg.get_collection_ref(), std::move(t)).or_terminate();
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill_finish_ack(
  MOSDPGBackfill& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_finish_ack);
  DEBUGDPP("", pg);
  ceph_assert(pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 3);
  auto recovery_handler = pg.get_recovery_handler();
  recovery_handler->backfill_target_finished();
  return seastar::now();
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill(
  MOSDPGBackfill& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill);
  DEBUGDPP("", pg);
  if (pg.old_peering_msg(m.map_epoch, m.query_epoch)) {
    DEBUGDPP("discarding {}", pg, m);
    return seastar::now();
  }
  switch (m.op) {
    case MOSDPGBackfill::OP_BACKFILL_FINISH:
      handle_backfill_finish(m, conn);
      [[fallthrough]];
    case MOSDPGBackfill::OP_BACKFILL_PROGRESS:
      return handle_backfill_progress(m);
    case MOSDPGBackfill::OP_BACKFILL_FINISH_ACK:
      return handle_backfill_finish_ack(m);
    default:
      ceph_assert("unknown op type for pg backfill");
      return seastar::now();
  }
}

RecoveryBackend::interruptible_future<int64_t>
RecoveryBackend::get_stored_size(hobject_t soid)
{
  const auto st = co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
      store,
      coll,
      ghobject_t{soid, ghobject_t::NO_GEN, pg.get_pg_whoami().shard},
      0
    ).handle_error(
      crimson::ct_error::all_same_way([](const std::error_code&) {
	struct stat none{};
	return none;
      })
    ));
  co_return st.st_size;
}

static hobject_t without_key(hobject_t soid)
{
  soid.set_key("");
  return soid;
}

RecoveryBackend::incoming_push_t::incoming_push_t(
  RecoveryBackend& backend,
  const MOSDPGPush& m)
  : all{backend.incoming_pushes}
{
  for (const auto& push : m.pushes) {
    mine.push_back(
      all.emplace(without_key(push.soid), seastar::shared_promise<>{}));
  }
}

RecoveryBackend::incoming_push_t::~incoming_push_t()
{
  for (auto& entry : mine) {
    entry->second.set_value();
    all.erase(entry);
  }
}

RecoveryBackend::interruptible_future<std::tuple<seastar::future<>>>
RecoveryBackend::handle_backfill_remove(
  MOSDPGBackfillRemove& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_remove);
  DEBUGDPP("m.ls={}", pg, m.ls);
  assert(m.get_type() == MSG_OSD_PG_BACKFILL_REMOVE);

  ObjectStore::Transaction t;
  for (const auto& [soid, ver] : m.ls) {
    // SeaStore only has a locator key in the object info. If that was damaged
    // when we listed the object, we did so without the key. To the primary
    // this is an object to remove, while it pushes the one with the key: but
    // here both are the same. Keep what was pushed. The pushes that came
    // before this can still wait for their turn, those after it wait for us.
    const auto name = without_key(soid);
    for (auto it = incoming_pushes.find(name);
	 it != incoming_pushes.end();
	 it = incoming_pushes.find(name)) {
      DEBUGDPP("waiting for a push of {}", pg, name);
      co_await interruptor::make_interruptible(
	it->second.get_shared_future());
    }
    auto found = co_await read_listed_object(soid);
    if (found.exists && !found.oi) {
      // It may have been submitted, but not be there yet.
      co_await interruptor::make_interruptible(
	crimson::os::with_store<&crimson::os::FuturizedStore::Shard::flush>(
	  store, coll));
      found = co_await read_listed_object(soid);
    }
    if (found.oi && found.oi->soid.get_key() != soid.get_key()) {
      INFODPP("not removing {}, it is {} now", pg, soid, found.oi->soid);
      continue;
    }
    // Without a version we could not read the object info when we listed the
    // object. That says nothing about its age.
    if (found.oi && ver != eversion_t{} && found.oi->version > ver) {
      WARNDPP("not removing {} v {}, it is v {} now",
	      pg, soid, ver, found.oi->version);
      continue;
    }
    if (pg.is_remote_backfilling()) {
      const auto had = co_await get_stored_size(soid);
      pg.add_backfilled_bytes(-had);
    }
    co_await interruptor::async([this, soid=soid, &t] {
      pg.remove_maybe_snapmapped_object(t, soid);
    });
  }
  DEBUGDPP("submitting transaction", pg);
  co_return std::make_tuple(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(pg.get_store_index()),
      pg.get_collection_ref(), std::move(t)).or_terminate());
}

std::optional<eversion_t>
RecoveryBackend::get_known_version(const hobject_t& soid) const
{
  const auto& peering_state = pg.get_peering_state();
  if (eversion_t need;
      peering_state.get_missing_loc().needs_recovery(soid, &need)) {
    return need;
  }
  const auto& log = peering_state.get_pg_log().get_log();
  if (log.logged_object(soid)) {
    if (const auto* entry = log.objects.at(soid); !entry->is_delete()) {
      return entry->version;
    }
    return std::nullopt;
  }
  // missing_loc does not have the objects that only backfill recovers
  for (const auto& shard : pg.get_acting_recovery_backfill()) {
    const auto missing = pg.get_shard_missing().find(shard);
    if (pg_missing_item item;
        missing != pg.get_shard_missing().end() &&
        missing->second.is_missing(soid, &item)) {
      return item.need;
    }
  }
  return std::nullopt;
}

void RecoveryBackend::on_load_failure(
  const hobject_t& soid,
  eversion_t need)
{
  hobject_t bad = soid;
  if (soid.is_snap()) {
    // The head is loaded before the clone, and only if that works the clone.
    // The recovery of another clone may have been here before us.
    const auto head = pg.obc_registry.maybe_get_cached_obc(soid.get_head());
    if (!head || !head->is_loaded() ||
        pg.is_missing_object(soid.get_head())) {
      bad = soid.get_head();
      // If neither the log nor a missing set knows it, the version of the
      // clone does: it is older, and any copy of the head will be accepted.
      need = get_known_version(bad).value_or(need);
    }
  }
  // From now on the primary has no copy of the object. Without this the obc
  // would fail for the rest of the interval. Client requests can wait for its
  // lock: they check for missing objects again when they have it.
  if (auto obc = pg.obc_registry.get_cached_obc(bad).first; !obc->is_loaded()) {
    obc->set_does_not_exist();
  }
  if (!pg.is_missing_object(bad)) {
    pg.get_peering_state().force_object_missing(
      pg.get_pg_whoami(), bad, need);
  }
  pg.get_recovery_handler()->abandon_recovery(soid);
}

RecoveryBackend::interruptible_future<RecoveryBackend::listed_object_t>
RecoveryBackend::read_listed_object(hobject_t soid)
{
  LOG_PREFIX(RecoveryBackend::read_listed_object);
  listed_object_t ret;
  auto bl = co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attr>(
      store,
      coll,
      ghobject_t{soid, ghobject_t::NO_GEN, pg.get_pg_whoami().shard},
      OI_ATTR,
      0
    ).handle_error(
      crimson::ct_error::enoent::handle([&ret](auto) {
	ret.exists = false;
	return ceph::bufferlist{};
      }),
      crimson::ct_error::enodata::handle([](auto) {
	return ceph::bufferlist{};
      })
    ));
  if (ret.exists) {
    try {
      ret.oi.emplace(bl);
    } catch (const ceph::buffer::error& e) {
      ERRORDPP("cannot decode the object info of {}: {}", pg, soid, e.what());
    }
  }
  co_return ret;
}

RecoveryBackend::interruptible_future<bool>
RecoveryBackend::has_another_name(hobject_t soid)
{
  const auto found = co_await read_listed_object(soid);
  if (!found.exists || (found.oi && found.oi->soid == soid)) {
    co_return false;
  }
  auto&& [objects, next] = co_await backend->list_objects(
    soid, hobject_t::get_max(), 1, 1);
  co_return objects.empty() || objects.front() != soid;
}

// The scans that get_right_name() asks for begin at such a name. No object is
// called so, and neither a store nor the backfill begins a scan there.
static bool is_name_lookup(const hobject_t& begin)
{
  return begin.oid.name.empty() && begin.snap == snapid_t(1);
}

RecoveryBackend::interruptible_future<hobject_t>
RecoveryBackend::get_right_name(hobject_t soid)
{
  LOG_PREFIX(RecoveryBackend::get_right_name);
  // The hash is that of the key if there is one, else that of the name.
  if (!soid.get_key().empty() ||
      pg.get_pool().hash_key(soid.oid.name, soid.nspace) == soid.get_hash()) {
    co_return soid;
  }
  if (const auto it = listed_names.find(soid);
      it != listed_names.end() && it->second != soid) {
    co_return it->second;
  }
  const auto found = co_await read_listed_object(soid);
  if (!found.exists) {
    listed_names.erase(soid);
    co_return soid;
  }
  if (found.oi) {
    // it has been repaired by now, or the client has chosen the hash
    listed_names.erase(soid);
    co_return without_key(found.oi->soid) == soid ? found.oi->soid : soid;
  }

  const hobject_t begin{
    object_t{}, std::string{}, snapid_t(1), soid.get_hash(), soid.pool,
    soid.nspace};
  auto& entry = name_lookups[begin];
  const bool added = !entry;
  if (added) {
    entry = seastar::make_lw_shared<name_lookup_t>();
  }
  // the entry can be gone when we have waited
  const auto lookup = entry;
  if (added) {
    // Older OSDs can crash when they scan damaged objects, and older crimson
    // OSDs also for each head on a non-primary shard of an EC pool. A backfill
    // target gets scans anyway. The others only get this one if all OSDs of
    // the acting set are crimson OSDs that have CAN_MERGE: these are new
    // enough.
    const auto& peering_state = pg.get_peering_state();
    const bool acting_can_scan = PG_HAVE_FEATURE(
      peering_state.get_pg_acting_features(), CAN_MERGE);
    for (const auto& shard : pg.get_acting_recovery_backfill()) {
      if (shard == pg.get_pg_whoami()) {
	continue;
      }
      if (!pg.is_backfill_target(shard) &&
	  !(acting_can_scan && peering_state.is_acting(shard))) {
	DEBUGDPP("not asking osd.{} for the name of {}", pg, shard, soid);
	continue;
      }
      lookup->waiting_for.insert(shard);
      std::ignore = shard_services.send_to_osd(
	shard.osd,
	crimson::make_message<MOSDPGScan>(
	  MOSDPGScan::OP_SCAN_GET_DIGEST,
	  pg.get_pg_whoami(),
	  pg.get_osdmap_epoch(),
	  pg.get_last_peering_reset(),
	  spg_t(pg.get_info().pgid.pgid, shard.shard),
	  begin,
	  hobject_t{}),
	pg.get_osdmap_epoch());
    }
  }
  // An older OSD that is too full does not answer a scan.
  co_await interruptor::make_interruptible(
    seastar::with_timeout(
      seastar::lowres_clock::now() + std::chrono::seconds(10),
      lookup->answered.get_shared_future()
    ).handle_exception_type([](const seastar::timed_out_error&) {}));
  if (const auto it = name_lookups.find(begin);
      it != name_lookups.end() && it->second == lookup) {
    // What answers after this comes too late for our list. The next scan asks
    // again.
    INFODPP("no answer from {} about {}", pg, lookup->waiting_for, soid);
    name_lookups.erase(it);
    lookup->answered.set_value();
  }
  if (const auto it = lookup->names.find(soid); it != lookup->names.end()) {
    WARNDPP("the object info of {} is damaged, the name is {}",
	    pg, soid, it->second);
    listed_names.insert_or_assign(soid, it->second);
    co_return it->second;
  }
  listed_names.insert_or_assign(soid, soid);
  ERRORDPP("nobody knows the locator key of {}", pg, soid);
  pg.get_clog_error() << pg.get_pgid() << " the object info of " << soid
		      << " is damaged, and no other OSD knows its locator key";
  co_return soid;
}

void RecoveryBackend::handle_name_lookup_reply(MOSDPGScan& m)
{
  LOG_PREFIX(RecoveryBackend::handle_name_lookup_reply);
  const auto it = name_lookups.find(m.begin);
  if (it == name_lookups.end()) {
    // The scan did not wait for it any longer, and has listed the object.
    INFODPP("the answer of osd.{} is too late", pg, m.from);
    return;
  }
  auto& lookup = *it->second;
  std::map<hobject_t, eversion_t> objects;
  auto p = m.get_data().cbegin();
  ::decode_noclear(objects, p);
  // the scan goes on with the objects of other hashes
  for (const auto& [soid, version] : objects) {
    if (soid.get_hash() == m.begin.get_hash() && !soid.get_key().empty()) {
      DEBUGDPP("osd.{} has {}", pg, m.from, soid);
      lookup.names.emplace(without_key(soid), soid);
    }
  }
  lookup.waiting_for.erase(m.from);
  if (lookup.waiting_for.empty()) {
    lookup.answered.set_value();
    name_lookups.erase(it);
  }
}

bool RecoveryBackend::is_listed_without_key(const hobject_t& soid) const
{
  const auto it = listed_names.find(without_key(soid));
  return !soid.get_key().empty() &&
    it != listed_names.end() && it->second == it->first;
}

void RecoveryBackend::on_delete_logged(const hobject_t& soid)
{
  listed_names.erase(without_key(soid));
}

RecoveryBackend::interruptible_future<PrimaryBackfillInterval>
RecoveryBackend::scan_for_backfill_primary(
  const hobject_t start,
  const std::int64_t min,
  const std::int64_t max,
  const std::set<pg_shard_t> &backfill_targets)
{
  LOG_PREFIX(RecoveryBackend::scan_for_backfill_primary);
  DEBUGDPP("starting from {}", pg, start);
  auto version_map = seastar::make_lw_shared<std::multimap<hobject_t,
		       std::pair<shard_id_t,eversion_t>>>();
  auto&& [objects, next] = co_await backend->list_objects(
    start, hobject_t::get_max(), min, max);
  co_await interruptor::parallel_for_each(objects,
    seastar::coroutine::lambda([FNAME, this, version_map, backfill_targets,
				begin=start, end=next]
    (const hobject_t& listed) -> interruptible_future<> {
    // The backfill must not use a wrong name: what it would push, mark as
    // missing or delete is no object of its own for SeaStore.
    hobject_t object = co_await get_right_name(listed);
    if (object < begin || object >= end) {
      // It belongs to another part of the list, which may be done already.
      // This needs other objects with the same hash.
      WARNDPP("{} is not in {}-{}", pg, object, begin, end);
      listed_names.insert_or_assign(listed, listed);
      object = listed;
    }
    DEBUGDPP("querying obj:{}", pg, object);
    eversion_t version;
    std::map<shard_id_t, eversion_t> shard_versions;
    if (pg_missing_item missing;
	pg.get_local_missing().is_missing(object, &missing)) {
      // What the primary has cannot be used, but the object exists. Report the
      // version that it is going to be recovered to.
      if (missing.is_delete()) {
	co_return;
      }
      version = missing.need;
    } else {
      // Read the store and nothing else, as the scan of a replica does. A
      // write that is not there yet is not lost: the state machine goes
      // through the log entries that are newer than the start of the scan.
      auto found = co_await read_listed_object(object);
      if (!found.exists) {
	// if the object does not exist here, it must have been removed
	// between the collection_list_partial and here.  This can happen
	// for the first item in the range, which is usually last_backfill.
	listed_names.erase(listed);
	co_return;
      }
      if (found.oi) {
	version = found.oi->version;
	shard_versions = std::move(found.oi->shard_versions);
      } else {
	// Leaving the object out would remove it from the targets. The push
	// finds that the primary cannot load it, and has it repaired.
	version = get_known_version(object).value_or(eversion_t{});
      }
    }

    if (shard_versions.empty()) {
      version_map->emplace(object, std::make_pair(shard_id_t::NO_SHARD,
						  version));
    } else {
      bool added_default = false;
      for (auto & shard: backfill_targets) {
	// backfill_targets and version_map are keyed by absolute shard id,
	// but shard_versions holds relative ids (as in classic
	// PrimaryLogPG::scan_range_primary()).
	const shard_id_t rel_shard =
	  pg.get_pool().get_relative_shard(shard.shard);
	if (shard_versions.contains(rel_shard)) {
	  auto shard_version = shard_versions.at(rel_shard);
	  version_map->emplace(object, std::make_pair(shard.shard,
						      shard_version));
	} else if (!added_default) {
	  version_map->emplace(object, std::make_pair(shard_id_t::NO_SHARD,
						      version));
	  added_default = true;
	}
      }
    }
    DEBUGDPP("found: {}  {}", pg, object, version);
  }));
  // The list can end right at an object that has lost its key. If the right
  // name belongs into this list, a target seems to have an object to remove.
  if (!next.is_max()) {
    const auto object = co_await get_right_name(next);
    if (object < next) {
      listed_names.insert_or_assign(next, next);
    }
  }
  // The store does not list an object of which nothing is left here.
  const auto& local_missing = pg.get_local_missing().get_items();
  for (auto it = local_missing.lower_bound(start);
       it != local_missing.end() && it->first < next;
       ++it) {
    if (const auto& [soid, item] = *it;
	!item.is_delete() && !version_map->contains(soid)) {
      DEBUGDPP("missing here: {}  {}", pg, soid, item.need);
      version_map->emplace(soid, std::make_pair(shard_id_t::NO_SHARD,
						item.need));
    }
  }
  PrimaryBackfillInterval bi;
  bi.begin = std::move(start);
  bi.end = std::move(next);
  bi.objects = std::move(*version_map);
  DEBUGDPP("{} PrimaryBackfillInterval filled, leaving, {}",
           "scan_for_backfill_primary",
           pg, bi);
  co_return std::move(bi);
}

RecoveryBackend::interruptible_future<ReplicaBackfillInterval>
RecoveryBackend::scan_for_backfill_replica(
  const hobject_t start,
  const std::int64_t min,
  const std::int64_t max)
{
  LOG_PREFIX(RecoveryBackend::scan_for_backfill_replica);
  DEBUGDPP("starting from {}", pg, start);
  auto version_map = seastar::make_lw_shared<std::map<hobject_t,
						      eversion_t>>();
  auto&& [objects, next] = co_await backend->list_objects(
    start, hobject_t::get_max(), min, max);
  co_await interruptor::parallel_for_each(objects,
    seastar::coroutine::lambda([FNAME, this, version_map]
    (const hobject_t& object) -> interruptible_future<> {
    DEBUGDPP("querying obj:{}", pg, object);
    // Only the version is needed, and a non-primary shard of an EC pool
    // has nothing but OI_ATTR on its head objects: no obc can be loaded
    // from that.
    const auto found = co_await read_listed_object(object);
    if (!found.exists) {
      // if the object does not exist here, it must have been removed
      // between the collection_list_partial and here.  This can happen
      // for the first item in the range, which is usually last_backfill.
      co_return;
    }

    // An object whose info is not readable is reported with version 0, so
    // that the primary replaces or removes it.
    const eversion_t version = found.oi ? found.oi->version : eversion_t{};
    version_map->emplace(object, version);
    DEBUGDPP("found: {}  {}", pg, object, version);
  }));
  ReplicaBackfillInterval bi;
  bi.begin = std::move(start);
  bi.end = std::move(next);
  bi.objects = std::move(*version_map);
  DEBUGDPP("{} ReplicaBackfillInterval filled, leaving, {}",
           "scan_for_backfill_replica",
           pg, bi);
  co_return std::move(bi);
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan_get_digest(
  MOSDPGScan& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_scan_get_digest);
  DEBUGDPP("", pg);
  if (pg.is_backfill_full() && !is_name_lookup(m.begin)) {
    INFODPP("canceling backfill: too full", pg);
    std::ignore = shard_services.start_operation<crimson::osd::LocalPeeringEvent>(
      // TODO: abstract start_background_recovery
      static_cast<crimson::osd::PG*>(&pg),
      pg.get_pg_whoami(),
      pg.get_pgid(),
      pg.get_osdmap_epoch(),
      pg.get_osdmap_epoch(),
      PeeringState::BackfillTooFull());
    return seastar::now();
  }
  return scan_for_backfill_replica(
    std::move(m.begin),
    crimson::common::local_conf().get_val<std::int64_t>("osd_backfill_scan_min"),
    crimson::common::local_conf().get_val<std::int64_t>("osd_backfill_scan_max")
  ).then_interruptible(
    [this, query_epoch=m.query_epoch, conn
    ](auto backfill_interval) {
      auto reply = crimson::make_message<MOSDPGScan>(
	MOSDPGScan::OP_SCAN_DIGEST,
	pg.get_pg_whoami(),
	pg.get_osdmap_epoch(),
	query_epoch,
	spg_t(pg.get_info().pgid.pgid, pg.get_primary().shard),
	backfill_interval.begin,
	backfill_interval.end);
      encode(backfill_interval.objects, reply->get_data());
      return conn->send(std::move(reply));
    });
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan_digest(
  MOSDPGScan& m)
{
  LOG_PREFIX(RecoveryBackend::handle_scan_digest);
  DEBUGDPP("", pg);
  if (is_name_lookup(m.begin)) {
    handle_name_lookup_reply(m);
    co_return;
  }
  if (!pg.is_backfill_target(m.from)) {
    // A backfill that was suspended during a scan asks twice, and can be over
    // before the second answer comes. The PG is clean then.
    DEBUGDPP("osd.{} is not a backfill target any more", pg, m.from);
    co_return;
  }

  // do not use m after the first suspension
  const auto from = m.from;
  ReplicaBackfillInterval bi;
  bi.begin = m.begin;
  bi.end = m.end;
  {
    auto p = m.get_data().cbegin();
    // Preserve ordering:
    bi.clear_objects();
    ::decode_noclear(bi.objects, p);
  }
  // If our copy of an object has lost its key, the target seems to have an
  // object that does not exist here. Removing that would remove what may be the
  // last good copy. Leave it out: the target then misses what is listed here,
  // and that is pushed. If our scan has found the key and listed the object
  // with it, there is nothing to do. handle_backfill_remove() handles the other
  // way round, that the copy of the target has lost its key.
  std::vector<hobject_t> unsure;
  for (const auto& [soid, version] : bi.objects) {
    if (soid.get_key().empty()) {
      continue;
    }
    if (const auto it = listed_names.find(without_key(soid));
	it == listed_names.end() || it->second != soid) {
      unsure.push_back(soid);
    }
  }
  co_await interruptor::parallel_for_each(unsure,
    seastar::coroutine::lambda([FNAME, this, from, &bi]
    (const hobject_t& soid) -> interruptible_future<> {
    if (co_await has_another_name(soid)) {
      INFODPP("osd.{} has {}, which has another name here",
	      pg, from, soid);
      bi.objects.erase(soid);
    }
  }));
  pg.get_recovery_handler()->dispatch_backfill_event(
    crimson::osd::BackfillState::ReplicaScanned{
      from, std::move(bi) }.intrusive_from_this());
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan(
  MOSDPGScan& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_scan);
  DEBUGDPP("", pg);
  if (pg.old_peering_msg(m.map_epoch, m.query_epoch)) {
    DEBUGDPP("discarding {}", pg, m);
    return seastar::now();
  }
  switch (m.op) {
    case MOSDPGScan::OP_SCAN_GET_DIGEST:
      return handle_scan_get_digest(m, conn);
    case MOSDPGScan::OP_SCAN_DIGEST:
      return handle_scan_digest(m);
    default:
      // FIXME: move to errorator
      ceph_assert("unknown op type for pg scan");
      return seastar::now();
  }
}

RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  switch (m->get_header().type) {
  case MSG_OSD_PG_RECOVERY_DELETE:
    return handle_recovery_delete(
	boost::static_pointer_cast<MOSDPGRecoveryDelete>(m));
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    return handle_recovery_delete_reply(
	boost::static_pointer_cast<MOSDPGRecoveryDeleteReply>(m));
  case MSG_OSD_PG_BACKFILL:
    return handle_backfill(*boost::static_pointer_cast<MOSDPGBackfill>(m), conn);
  case MSG_OSD_PG_SCAN:
    return handle_scan(*boost::static_pointer_cast<MOSDPGScan>(m), conn);
  default:
    return seastar::make_exception_future<>(
	std::invalid_argument(fmt::format("invalid request type: {}",
					  (uint16_t)m->get_header().type)));
  }
}

std::unique_ptr<RecoveryBackend> RecoveryBackend::create(
  const pg_pool_t& pool,
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  PGBackend* backend)
{
  switch (pool.type) {
  case pg_pool_t::TYPE_REPLICATED:
    return std::make_unique<ReplicatedRecoveryBackend>(
      pg, shard_services, coll, backend);
  case pg_pool_t::TYPE_ERASURE:
    return std::make_unique<ECRecoveryBackend>(
      pg, shard_services, coll, static_cast<ECBackend*>(backend));
  default:
    ceph_abort_msg(seastar::format(
      "unsupported pool type '{}'", pool.type));
  }
}

} // namespace crimson::osd
