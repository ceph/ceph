// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/future.hh>
#include <seastar/core/when_all.hh>

#include "include/types.h"
#include "common/Formatter.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/osd_operations/pg_advance_map.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include <boost/iterator/counting_iterator.hpp>
#include <seastar/coroutine/parallel_for_each.hh>
#include "osd/PeeringState.h"

SET_SUBSYS(osd);

namespace crimson::osd {

PGAdvanceMap::PGAdvanceMap(
  Ref<PG> pg, ShardServices &shard_services, epoch_t to,
  PeeringCtx &&rctx, bool do_init)
  : pg(pg), shard_services(shard_services), to(to),
    rctx(std::move(rctx)), do_init(do_init)
{
  LOG_PREFIX(PGAdvanceMap);
  DEBUG("{}: created", *this);
}

PGAdvanceMap::~PGAdvanceMap() {}

void PGAdvanceMap::print(std::ostream &lhs) const
{
  lhs << "PGAdvanceMap("
      << "pg=" << pg->get_pgid()
      << " to=" << to;
  if (do_init) {
    lhs << " do_init";
  }
  lhs << ")";
}

void PGAdvanceMap::dump_detail(Formatter *f) const
{
  f->open_object_section("PGAdvanceMap");
  f->dump_stream("pgid") << pg->get_pgid();
  f->dump_int("to", to);
  f->dump_bool("do_init", do_init);
  f->close_section();
}

PGPeeringPipeline &PGAdvanceMap::peering_pp(PG &pg)
{
  return pg.peering_request_pg_pipeline;
}

seastar::future<> PGAdvanceMap::start()
{
  std::exception_ptr failure;
  try {
    co_await advance();
  } catch (...) {
    failure = std::current_exception();
  }
  if (failure) {
    child_advances.push_back(seastar::make_exception_future<>(failure));
  }
  co_await seastar::when_all_succeed(
    child_advances.begin(), child_advances.end());
}

seastar::future<> PGAdvanceMap::advance()
{
  LOG_PREFIX(PGAdvanceMap::advance);

  DEBUG("{}: start", *this);
  auto exit_handle = seastar::defer([FNAME, thiz = IRef{this}] {
    DEBUG("{}: exit", *thiz);
    thiz->handle.exit();
  });

  co_await enter_stage<>(peering_pp(*pg).process);

  // pg may have been deleted while this op was queued; see PG::do_delete_work.
  if (pg->is_deleted()) {
    DEBUG("{}: pg is deleted, skipping advance", *this);
    co_await pg->complete_rctx(std::move(rctx));
    // The PG never gets this map, so a message that is as new as the map must
    // not find the PG any more: it would wait for the map for ever. Those
    // messages come once all PGs are done with the map, see
    // PGShardManager::broadcast_map_to_pgs().
    co_await pg->wait_for_removal();
    co_await handle.complete();
    exit_handle.cancel();
    co_return;
  }

  // The PG was merged into another one, or the OSD is shutting down.
  if (pg->is_stopping()) {
    DEBUG("{}: pg is stopping, skipping advance", *this);
    co_await handle.complete();
    exit_handle.cancel();
    co_return;
  }

  bool handed_over = false;
  std::exception_ptr failure;
  try {
    handed_over = co_await advance_to_last_map();
    if (!handed_over) {
      check_stopping();
    }
  } catch (...) {
    failure = std::current_exception();
  }
  if (failure) {
    // The OSD is shutting down. The PG may already have a map with a split,
    // but not be split yet. Nothing may write the PG's epoch any more, or the
    // next start of the OSD would not do the split: stop the PG before others
    // enter this stage.
    DEBUG("{}: failed with {}, stopping the pg", *this, failure);
    if (do_init) {
      shard_services.pg_creation_canceled(pg->get_pgid());
    }
    co_await pg->stop();
    std::rethrow_exception(failure);
  }
  if (handed_over) {
    co_await handle.complete();
    exit_handle.cancel();
    co_return;
  }

  // Normal completion, which also covers a completed merge target: the PG was
  // fully advanced to `to`, so just activate the final map and commit.
  pg->handle_activate_map(rctx);
  DEBUG("{}: map activated", *this);
  pg->check_pending_merge();
  if (do_init) {
    shard_services.pg_created(pg->get_pgid(), pg);
    INFO("PGAdvanceMap::start new pg {}", *pg);
  }
  co_await pg->complete_rctx(std::move(rctx));
  DEBUG("{}: complete", *this);

  co_await handle.complete();
  exit_handle.cancel();
}

void PGAdvanceMap::check_stopping() const
{
  if (shard_services.is_stopping()) {
    throw crimson::common::system_shutdown_exception();
  }
}

seastar::future<bool> PGAdvanceMap::advance_to_last_map()
{
  LOG_PREFIX(PGAdvanceMap::advance_to_last_map);

  epoch_t from = pg->get_osdmap_epoch();
  if (do_init) {
    pg->handle_initialize(rctx);
    pg->handle_activate_map(rctx);
  }
  // A child of a split may already have a newer map, if that map came while
  // its parent was catching up. The loop below does nothing then.

  // The store may lack some of the maps between 'from' and 'to': when the
  // monitor has already trimmed the maps that follow our newest one, the
  // OSD stores the maps it is sent, leaving a gap (see
  // OSD::_handle_osd_map()). Skip the missing epochs, as the classic
  // OSD::advance_pg() does. 'to' is our newest map, and is never skipped.
  const auto stored_epochs = shard_services.get_stored_osdmap_epochs();
  for (epoch_t next_epoch = from + 1; next_epoch <= to; ++next_epoch) {
    if (next_epoch < to && !stored_epochs.contains(next_epoch)) {
      DEBUG("{}: no map {} in the store, skipping it", *this, next_epoch);
      continue;
    }
    // the PG's epoch: below next_epoch - 1 after a skipped gap
    const epoch_t current_epoch = pg->get_osdmap_epoch();
    DEBUG("{}: start: getting map {}", *this, next_epoch);
    cached_map_t next_map = co_await shard_services.get_map(next_epoch);
    merge_result_t merge_result =
      co_await check_for_merges(current_epoch, next_map, rctx);
    if (merge_result.role == merge_role_t::Source) {
      // Merge source: hand the PG off to the target and finish.  The PG
      // stops existing locally, so there is nothing left to advance here.
      DEBUG("{}: merge source, handing off after e{}", *this, current_epoch);
      co_await finish_merge_source(next_epoch, merge_result.parent, rctx);
      co_return true;
    }
    // A successful merge target (merge already applied by check_for_merges)
    // and the no-merge case both advance this epoch and keep iterating, so
    // the PG advances all the way to `to`, matching the classic OSD instead
    // of stalling at an intermediate epoch.
    DEBUG("{}: checking for splits between {} and {}",
          *this, current_epoch, next_map->get_epoch());
    const auto split_children =
      co_await check_for_splits(current_epoch, next_map);
    if (!split_children.empty()) {
      // The split commits transactions of its own. What is in rctx came
      // before it, and may be about objects that the split moves away.
      co_await commit_pending(rctx);
    }
    check_stopping();
    DEBUG("{}: advancing map to {}", *this, next_map->get_epoch());
    pg->handle_advance_map(next_map, rctx);
    if (!split_children.empty()) {
      co_await split_pg(split_children, next_map);
    }
  }
  co_return false;
}

seastar::future<> PGAdvanceMap::commit_pending(PeeringCtx &rctx)
{
  // Without the epoch, a restart would do a merge again whose sources are
  // already gone. write_if_dirty() skips it when nothing else is dirty.
  pg->get_peering_state().force_write_state(rctx.transaction);
  co_await shard_services.dispatch_context_transaction(
    pg->get_collection_ref(), rctx, pg->get_store_index());
}

seastar::future<std::set<spg_t>> PGAdvanceMap::check_for_splits(
    epoch_t old_epoch,
    cached_map_t next_map)
{
  LOG_PREFIX(PGAdvanceMap::check_for_splits);
  std::set<spg_t> children;
  cached_map_t old_map = co_await shard_services.get_map(old_epoch);
  if (!old_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
	old_epoch);
    co_return children;
  }
  auto old_pg_num = old_map->get_pg_num(pg->get_pgid().pool());
  if (!next_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
        next_map->get_epoch());
    co_return children;
  }
  auto new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  DEBUG(" pg_num change in e{} {} -> {}", next_map->get_epoch(),
                 old_pg_num, new_pg_num);
  if (new_pg_num && new_pg_num > old_pg_num) {
    pg->pgid.is_split(old_pg_num, new_pg_num, &children);
  }
  co_return children;
}

seastar::future<> PGAdvanceMap::split_pg(
    std::set<spg_t> split_children,
    cached_map_t next_map)
{
  LOG_PREFIX(PGAdvanceMap::split_pg);
  DEBUG("{}: start", *this);
  auto pg_epoch = next_map->get_epoch();
  DEBUG("{}: epoch: {}", *this, pg_epoch);

  // The children's snap mapper objects start out in our collection, and move
  // to the children's with all the other objects.
  for (const auto &child_pgid : split_children) {
    rctx.transaction.touch(
      pg->get_collection_ref()->get_cid(), child_pgid.make_snapmapper_oid());
  }
  // What handle_advance_map() left in rctx, such as the removal of temporary
  // objects, is still about the whole PG. It does not include the new epoch:
  // until the split itself is committed, a restart begins it anew.
  co_await shard_services.dispatch_context_transaction(
    pg->get_collection_ref(), rctx, pg->get_store_index());
  co_await pg->split_snap_mapper(split_children);

  std::vector<Ref<PG>> children;
  for (const auto &child_pgid : split_children) {
    auto child_pg = co_await make_split_pg(child_pgid, next_map);
    children.push_back(std::move(child_pg));
  }
  if (shard_services.is_stopping()) {
    throw crimson::common::system_shutdown_exception();
  }

  // One transaction for all children, with the info and the new epoch of
  // each PG (split_into() marks both as dirty), as OSD::split_pgs() of the
  // classic OSD. A restart finds either the PG as it was, or all the PGs that
  // it was split into.
  unsigned new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  pg->update_snap_mapper_bits(pg->get_pgid().get_split_bits(new_pg_num));

  std::vector<object_stat_sum_t> updated_stats;
  pg->start_split_stats(split_children, &updated_stats);
  auto stat_iter = updated_stats.begin();

  for (const auto &child_pg : children) {
    ceph_assert(stat_iter != updated_stats.end());
    const auto child_pgid = child_pg->get_pgid();
    unsigned split_bits = child_pgid.get_split_bits(new_pg_num);
    DEBUG("{}: child {}: pg num is {}, m_seed is {}, split bits is {}",
          *this, child_pgid, new_pg_num, child_pgid.ps(), split_bits);
    pg->split_colls(child_pgid, split_bits, child_pgid.ps(),
                    &child_pg->get_pgpool().info, rctx.transaction);
    pg->split_into(child_pgid.pgid, child_pg, split_bits);
    child_pg->init_collection_pool_opts();
    child_pg->finish_split_stats(*stat_iter, rctx.transaction);
    ++stat_iter;
  }
  ceph_assert(stat_iter != updated_stats.end());
  pg->finish_split_stats(*stat_iter, rctx.transaction);
  co_await shard_services.dispatch_context_transaction(
    pg->get_collection_ref(), rctx, pg->get_store_index());
  DEBUG("{}: split committed", *this);

  // Once the OSD is shutting down, no operation can be started. The next start
  // of the OSD loads the children from the store.
  for (const auto &child_pg : children) {
    if (shard_services.is_stopping()) {
      co_await child_pg->stop();
    } else {
      co_await start_split_pg(child_pg, pg_epoch);
    }
  }
  if (shard_services.is_stopping()) {
    throw crimson::common::system_shutdown_exception();
  }

  // The children go through the maps that follow at the same time as we do. If
  // one of the maps merges them back into us, we will wait for them there, so
  // do not wait for them here. All of them are in the PG map by now, where a
  // merge of one child into another looks for them.
  if (pg_epoch < to) {
    for (const auto &child_pg : children) {
      child_advances.push_back(
        shard_services.start_operation<PGAdvanceMap>(
          child_pg, shard_services, to, PeeringCtx{}, false).second);
    }
  }
}

seastar::future<Ref<PG>> PGAdvanceMap::make_split_pg(
    spg_t child_pgid,
    cached_map_t next_map)
{
  LOG_PREFIX(PGAdvanceMap::make_split_pg);

  // Map each child pg ID to a core
  const auto mapping = co_await shard_services.map_new_pg(
    child_pgid, seastar::this_shard_id(), pg->get_store_index());
  DEBUG(" PG {} mapped to {}", child_pgid.pgid, mapping);
  ceph_assert(mapping.first == seastar::this_shard_id());
  DEBUG(" {} map epoch: {}", child_pgid.pgid, next_map->get_epoch());
  co_return co_await shard_services.make_pg(
    next_map, child_pgid, pg->get_store_index(), true);
}

seastar::future<> PGAdvanceMap::start_split_pg(
    Ref<PG> child_pg,
    epoch_t epoch)
{
  LOG_PREFIX(PGAdvanceMap::start_split_pg);

  // We must create a new Trigger instance for each pg.
  // The BlockingEvent object which tracks whether a pg creation is complete
  // or still blocking, shouldn't be used across multiple pgs so we can track
  // each splitted pg creation separately.
  using EventT = PGMap::PGCreationBlockingEvent;
  using TriggerT = EventT::Trigger<PGAdvanceMap>;
  EventT event;
  TriggerT trigger(event, *this);
  // create_split_pg waits for the pg to be created.
  // The completion of the creation depends on running PGAdvanceMap operation on that pg
  // Therefore, we must invoke PGAdvanceMap before awaiting the future returned by create_split_pg.
  // Otherwise, we would be waiting indefinitely, as the pg creation
  // cannot complete without PGAdvanceMap being executed.
  // See: ShardServices::get_or_create_pg for similar dependency
  // when calling handle_pg_create_info before returning a pg creation future.
  auto fut = shard_services.create_split_pg(std::move(trigger),
      child_pg->get_pgid()).handle_error(crimson::ct_error::ecanceled::handle([FNAME](auto) {
	DEBUG("PG creation canceled");
	return seastar::make_ready_future<Ref<PG>>();
  }));
  co_await shard_services.start_operation<PGAdvanceMap>(
      child_pg, shard_services, epoch, PeeringCtx{}, true).second;
  co_await std::move(fut);
}


seastar::future<PGAdvanceMap::merge_result_t> PGAdvanceMap::check_for_merges(
    epoch_t old_epoch,
    cached_map_t next_map,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::check_for_merges);
  using cached_map_t = OSDMapService::cached_map_t;
  cached_map_t old_map = co_await shard_services.get_map(old_epoch);
  if (!old_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
	old_epoch);
    co_return merge_result_t{};
  }
  auto old_pg_num = old_map->get_pg_num(pg->get_pgid().pool());
  if (!next_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
        next_map->get_epoch());
    co_return merge_result_t{};
  }
  auto new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  DEBUG("{} pg_num change in e{} {} -> {}", pg->get_pgid(), next_map->get_epoch(),
                 old_pg_num, new_pg_num);
  if (new_pg_num && new_pg_num < old_pg_num) {
    co_return co_await merge_pg(next_map, new_pg_num, old_pg_num, rctx);
  }
  co_return merge_result_t{};
}

seastar::future<PGAdvanceMap::merge_result_t> PGAdvanceMap::merge_pg(
    cached_map_t next_map,
    unsigned new_pg_num,
    unsigned old_pg_num,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::merge_pg);
  DEBUG("{}: start", *this);
  const epoch_t epoch = next_map->get_epoch();
  spg_t parent;
  std::set<spg_t> merge_sources;
  if (pg->pgid.is_merge_source(old_pg_num,
                               new_pg_num,
                               &parent)) {
    co_return merge_result_t{merge_role_t::Source, parent};
  } else if (pg->pgid.is_merge_target(old_pg_num,
                                       new_pg_num)) {
    DEBUG("Target PG {} identified. Waiting for sources...", pg->get_pgid());
    pg->pgid.is_split(new_pg_num, old_pg_num, &merge_sources);

    // Block until all source PGs (potentially from other shards) arrive
    // on this PG's rendezvous for this epoch. The sources of a later merge
    // may be there before them.
    auto sources = co_await pg->collect_merge_sources(epoch, merge_sources);
    co_await commit_pending(rctx);
    co_await pg->merge_snap_mappers(sources, old_pg_num);

    unsigned split_bits = pg->get_pgid().get_split_bits(new_pg_num);
    const auto& merge_meta =
      next_map->get_pg_pool(pg->get_pgid().pool())->last_pg_merge_meta;
    pg->merge_from(sources, rctx, split_bits, merge_meta);

    co_return merge_result_t{merge_role_t::Target};
  } else {
    co_return merge_result_t{};
  }
}

seastar::future<> PGAdvanceMap::finish_merge_source(
    epoch_t epoch,
    spg_t parent,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::finish_merge_source);
  DEBUG("{}: committing rctx before handoff to target {}", *this, parent);
  // PG::can_merge() prevents such a merge as long as the OSD is up. If it was
  // down, the other OSDs have merged the PGs. Here the target has to do without
  // our objects, until recovery copies them from those OSDs.
  const bool can_merge =
    shard_services.can_merge_pgs(parent, pg->get_pgid());
  if (!can_merge) {
    WARN("{}: {} is in another shard of the store, removing the pg",
         *this, parent);
    pg->get_peering_state().update_backfill_progress(
      hobject_t(), pg->get_info().stats, true, rctx.transaction);
  } else {
    // This removes objects by the name of our collection. SeaStore may have
    // moved them out of it before it runs the transaction of the merge.
    pg->get_peering_state().roll_forward_log(rctx.transaction);
  }
  // see commit_pending()
  pg->get_peering_state().force_write_state(rctx.transaction);
  co_await pg->complete_rctx(std::move(rctx));
  co_await pg->stop();
  // The target reads our snap mapper object, and may do so from another core.
  co_await crimson::os::with_store<&crimson::os::FuturizedStore::Shard::flush>(
    shard_services.get_store(pg->get_store_index()),
    pg->get_collection_ref());
  if (!can_merge) {
    // Do not wait for the removal: the OSD can not use the new map before all
    // of its PGs have handled it.
    co_await shard_services.start_pg_removal(pg);
  }
  co_await shard_services.register_merge_source(
    epoch, parent, pg->get_pgid());
}

}
