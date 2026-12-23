// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/pg_shard_manager.h"

#include <algorithm>
#include <functional>
#include <map>
#include <ranges>
#include <set>
#include <string>
#include <vector>

#include "crimson/osd/pg.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

/// ceph-objectstore-tool marks a PG while it imports or removes it, see
/// PG::_has_removal_flag(). A PG that still has the mark is not complete:
/// remove what is there of it. Returns whether there was a mark.
static seastar::future<bool> remove_pg_if_marked(
  crimson::os::BackendStore store,
  spg_t pgid)
{
  using Shard = crimson::os::FuturizedStore::Shard;
  const coll_t cid{pgid};
  const ghobject_t pgmeta_oid = pgid.make_pgmeta_oid();
  const Shard::omap_keys_t mark{"_remove"};

  auto coll = co_await crimson::os::with_store<&Shard::open_collection>(
    store, cid);
  const auto found = co_await crimson::os::with_store<&Shard::omap_get_values>(
    store, coll, pgmeta_oid, mark, 0
  ).handle_error(
    crimson::ct_error::enoent::handle([] {
      return Shard::omap_values_t{};
    }),
    crimson::ct_error::assert_all("error reading the pgmeta object"));
  if (found.empty()) {
    co_return false;
  }

  logger().warn("load_pgs: removing {}, ceph-objectstore-tool did not finish "
                "the import or the removal of it", pgid);
  const uint64_t max_objects =
    crimson::common::local_conf()->osd_target_transaction_size;
  ghobject_t next;
  while (true) {
    auto [objects, after] =
      co_await crimson::os::with_store<&Shard::list_objects>(
        store, coll, next, ghobject_t::get_max(), max_objects, 0);
    if (objects.empty()) {
      break;
    }
    ceph::os::Transaction t;
    for (const auto &obj : objects) {
      if (obj != pgmeta_oid) {
        t.remove(cid, obj);
      }
    }
    if (!t.empty()) {
      co_await crimson::os::with_store_do_transaction(
        store, coll, std::move(t));
    }
    next = after;
  }
  // The mark goes last.
  ceph::os::Transaction t;
  t.remove(cid, pgmeta_oid);
  t.remove_collection(cid);
  co_await crimson::os::with_store_do_transaction(store, coll, std::move(t));
  co_return true;
}

static seastar::future<std::vector<crimson::os::FuturizedStore::coll_core_t>>
remove_marked_pgs(
  crimson::os::FuturizedStore &store,
  std::vector<crimson::os::FuturizedStore::coll_core_t> colls)
{
  std::vector<crimson::os::FuturizedStore::coll_core_t> ret;
  for (const auto &coll_core : colls) {
    const auto &[coll, location] = coll_core;
    const auto [core, store_index] = location;
    spg_t pgid;
    // The tool works on a store that is not divided among the cores.
    if (core == NULL_CORE && coll.is_pg(&pgid) &&
        co_await remove_pg_if_marked(
          store.get_backend_store(store_index), pgid)) {
      continue;
    }
    ret.push_back(coll_core);
  }
  co_return ret;
}

/// A split of a PG with many objects takes several transactions in SeaStore,
/// see SeaStore::Shard::move_onodes_ahead(). The first of them creates the
/// collection of the new PG, the last one its metadata.
static seastar::future<bool> is_unfinished_split(
  ShardServices &services,
  spg_t pgid,
  store_index_t store_index)
{
  const auto store = services.get_store(store_index);
  const auto coll = co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::open_collection>(
      store, coll_t{pgid});
  const bool has_metadata = co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::exists>(
      store, coll, pgid.make_pgmeta_oid(), 0
  ).handle_error(
    crimson::ct_error::assert_all("error looking up the pgmeta object"));
  co_return !has_metadata;
}

seastar::future<std::vector<crimson::os::FuturizedStore::coll_core_t>>
PGShardManager::skip_unfinished_splits(
  std::vector<crimson::os::FuturizedStore::coll_core_t> colls)
{
  std::vector<crimson::os::FuturizedStore::coll_core_t> ret;
  for (const auto &coll_core : colls) {
    const auto &[coll, location] = coll_core;
    const auto [core, store_index] = location;
    spg_t pgid;
    if (core != NULL_CORE && coll.is_pg(&pgid) &&
        co_await shard_services.invoke_on(
          core, [pgid, store_index=store_index](auto &local) {
            return is_unfinished_split(local, pgid, store_index);
          })) {
      // The PG that it is split from goes through the same split again, which
      // then moves the rest of the objects.
      logger().info("load_pgs: skipping {}, its split is not complete", pgid);
      continue;
    }
    ret.push_back(coll_core);
  }
  co_return ret;
}

seastar::future<> PGShardManager::load_pgs(crimson::os::FuturizedStore& store)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return store.list_collections(
  ).then([&store](auto colls_cores) {
    return remove_marked_pgs(store, std::move(colls_cores));
  }).then([this](auto colls_cores) {
    return skip_unfinished_splits(std::move(colls_cores));
  }).then([this](auto colls_cores) {
    return seastar::parallel_for_each(
      colls_cores,
      [this](auto coll_core) {
        auto[coll, shard_core_index] = coll_core;
        auto[shard_core, store_index] = shard_core_index;
	spg_t pgid;
	if (coll.is_pg(&pgid)) {
          return get_pg_to_shard_mapping().get_or_create_pg_mapping(
            pgid, shard_core, store_index,
            get_shard_services().is_mapping_primary(pgid)
          ).then([this, pgid] (auto core_store) {
            return this->with_remote_shard_state(
              core_store.first,
              [pgid, core_store](
	      PerShardState &per_shard_state,
	      ShardServices &shard_services) {
	      return shard_services.load_pg(
		pgid, core_store.second
	      ).then([pgid, &per_shard_state](auto &&pg) {
		logger().info("load_pgs: loaded {}", pgid);
		return pg->clear_temp_objects(
		).then([&per_shard_state, pg, pgid] {
		  per_shard_state.pg_map.pg_loaded(pgid, std::move(pg));
		});
	      });
	    });
          });
	} else if (coll.is_temp(&pgid)) {
	  logger().warn(
	    "found temp collection on crimson osd, should be impossible: {}",
	    coll);
	  ceph_assert(0 == "temp collection on crimson osd, should be impossible");
	  return seastar::now();
	} else {
	  logger().warn("ignoring unrecognized collection: {}", coll);
	  return seastar::now();
	}
      });
  });
}

seastar::future<> PGShardManager::stop_pgs()
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return shard_services.invoke_on_all([](auto &local_service) {
    return local_service.local_state.stop_pgs();
  });
}

seastar::future<std::map<pg_t, pg_stat_t>>
PGShardManager::get_pg_stats() const
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return shard_services.map_reduce0(
    [](auto &local) {
      return local.local_state.get_pg_stats();
    },
    std::map<pg_t, pg_stat_t>(),
    [](auto &&left, auto &&right) {
      left.merge(std::move(right));
      return std::move(left);
    });
}

/// Takes pgs, which are the PGs of one pool that the OSD has, from one pg_num
/// to another. Returns the PGs that merge with one of them, but that the OSD
/// does not have, each with the location of the one that it merges with.
static pg_locations_t change_pg_num(
  pg_locations_t &pgs,
  unsigned old_pg_num,
  unsigned new_pg_num)
{
  pg_locations_t missing;
  pg_locations_t children;
  pg_locations_t targets;
  for (const auto &[pgid, location] : pgs) {
    std::set<spg_t> split_children;
    spg_t target;
    if (pgid.is_split(old_pg_num, new_pg_num, &split_children)) {
      for (const auto &child : split_children) {
        children.emplace(child, location);
      }
    } else if (pgid.is_merge_source(old_pg_num, new_pg_num, &target)) {
      targets.emplace(target, location);
    } else if (pgid.is_merge_target(old_pg_num, new_pg_num)) {
      targets.insert_or_assign(pgid, location);
    }
  }
  pgs.merge(children);
  for (const auto &[target, location] : targets) {
    if (pgs.emplace(target, location).second) {
      missing.emplace(target, location);
    }
    std::set<spg_t> sources;
    target.is_split(new_pg_num, old_pg_num, &sources);
    for (const auto &source : sources) {
      if (pgs.erase(source) == 0) {
        missing.emplace(source, location);
      }
    }
  }
  return missing;
}

/// A map that changes the pg_num of a pool
struct pg_num_change_t {
  epoch_t old_epoch; ///< of the map before it
  epoch_t epoch;
  unsigned old_pg_num;
  unsigned new_pg_num;
};

/// Whether merges have left pgid behind: it should have become part of another
/// PG, by one merge or by several, and that PG has been through the last of
/// them. The OSD has stopped while it removed pgid, or an earlier version has
/// left it. No PG waits for it.
static bool is_merge_leftover(
  spg_t pgid,
  epoch_t epoch,
  const pg_locations_t &pgs,
  const std::vector<pg_num_change_t> &changes)
{
  spg_t merged = pgid;
  for (const auto &change : changes) {
    spg_t target;
    if (change.epoch <= epoch ||
        !merged.is_merge_source(
          change.old_pg_num, change.new_pg_num, &target)) {
      continue;
    }
    if (const auto t = pgs.find(target);
        t != pgs.end() && t->second.epoch >= change.epoch) {
      return true;
    }
    // it may be gone too
    merged = target;
  }
  return false;
}

seastar::future<> PGShardManager::create_missing_merge_pgs(epoch_t last)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  auto &services = get_shard_services();
  // This waits for the PGs that are being created. The ones whose creation
  // began before the newest map came do not get it otherwise.
  const pg_locations_t all_pgs = co_await shard_services.map_reduce0(
    [](auto &local) {
      return local.local_state.get_pg_locations();
    },
    pg_locations_t(),
    [](auto &&left, auto &&right) {
      left.merge(std::move(right));
      return std::move(left);
    });

  // Most maps do not change a pool. Only look at the maps since the oldest PG
  // of a pool that has changed.
  std::map<int64_t, epoch_t> first_epochs;
  for (const auto &[pgid, location] : all_pgs) {
    auto &first = first_epochs.try_emplace(pgid.pool(), last).first->second;
    first = std::min(first, location.epoch);
  }
  auto map = co_await services.get_map(last);
  std::erase_if(first_epochs, [&map](const auto &entry) {
    const auto &[pool_id, first] = entry;
    const pg_pool_t *pool = map->get_pg_pool(pool_id);
    return pool && pool->get_last_change() <= first;
  });
  if (first_epochs.empty()) {
    co_return;
  }

  // Go through the maps as the PGs will do, see
  // PGAdvanceMap::advance_to_last_map().
  const epoch_t first = std::ranges::min(first_epochs | std::views::values);
  const auto stored_epochs = get_local_state().get_stored_osdmap_epochs();
  std::map<int64_t, std::vector<pg_num_change_t>> pool_changes;
  map = co_await services.get_map(first);
  for (epoch_t epoch = first + 1; epoch <= last; ++epoch) {
    if (epoch < last && !stored_epochs.contains(epoch)) {
      continue;
    }
    auto next_map = co_await services.get_map(epoch);
    for (const auto &[pool_id, first_epoch] : first_epochs) {
      if (!map->have_pg_pool(pool_id) || !next_map->have_pg_pool(pool_id)) {
        continue;
      }
      const unsigned old_pg_num = map->get_pg_num(pool_id);
      const unsigned new_pg_num = next_map->get_pg_num(pool_id);
      if (old_pg_num != new_pg_num) {
        pool_changes[pool_id].push_back(
          pg_num_change_t{map->get_epoch(), epoch, old_pg_num, new_pg_num});
      }
    }
    map = std::move(next_map);
  }

  pg_locations_t missing;
  pg_locations_t leftovers;
  for (const auto &[pool_id, changes] : pool_changes) {
    for (const auto &[pgid, location] : all_pgs) {
      if (pgid.pool() == pool_id &&
          is_merge_leftover(pgid, location.epoch, all_pgs, changes)) {
        leftovers.emplace(pgid, location);
      }
    }
    pg_locations_t pgs;
    epoch_t last_change = 0;
    for (const auto &change : changes) {
      // the PGs that have been through the last change, but not through this
      for (const auto &[pgid, location] : all_pgs) {
        if (pgid.pool() == pool_id &&
            location.epoch >= last_change && location.epoch < change.epoch &&
            !leftovers.contains(pgid)) {
          pgs.emplace(pgid, location);
        }
      }
      last_change = change.epoch;
      for (const auto &[pgid, location] :
             change_pg_num(pgs, change.old_pg_num, change.new_pg_num)) {
        missing.emplace(
          pgid,
          pg_location_t{
            change.old_epoch, location.core, location.store_index});
      }
    }
  }

  // Before a split of the target creates a PG with the same id
  for (const auto &[pgid, location] : leftovers) {
    logger().warn("PGShardManager::create_missing_merge_pgs: "
                  "removing pg {} of e{}, which a merge has left behind",
                  pgid, location.epoch);
    co_await shard_services.invoke_on(
      location.core,
      [pgid=pgid](auto &local) {
        return local.remove_leftover_pg(pgid);
      });
  }

  for (const auto &[pgid, location] : missing) {
    if (all_pgs.contains(pgid)) {
      logger().error("PGShardManager::create_missing_merge_pgs: "
                     "pg {} is newer than the merge that needs it at e{}",
                     pgid, location.epoch);
      continue;
    }
    logger().info("PGShardManager::create_missing_merge_pgs: "
                  "creating empty pg {} at e{} for a merge",
                  pgid, location.epoch);
    const auto [core, store_index] = co_await services.map_new_pg(
      pgid, location.core, location.store_index);
    co_await shard_services.invoke_on(
      core,
      [pgid=pgid, epoch=location.epoch, store_index=store_index](auto &local) {
        return local.create_empty_pg(pgid, epoch, store_index);
      });
  }
}

seastar::future<> PGShardManager::broadcast_map_to_pgs(epoch_t epoch)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return create_missing_merge_pgs(epoch).then([this, epoch] {
    return shard_services.invoke_on_all([epoch](auto &local_service) {
      return local_service.local_state.broadcast_map_to_pgs(
        local_service, epoch
      );
    });
  }).then([this, epoch] {
    logger().debug("PGShardManager::broadcast_map_to_pgs "
                   "broadcasted up to {}",
                    epoch);
    return shard_services.invoke_on_all([epoch](auto &local_service) {
      local_service.local_state.osdmap_gate.got_map(epoch);
      return seastar::now();
    });
  });
}

seastar::future<> PGShardManager::set_up_epoch(epoch_t e) {
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return shard_services.invoke_on_all(
    seastar::smp_submit_to_options{},
    [e](auto &local_service) {
      local_service.local_state.set_up_epoch(e);
      return seastar::now();
    });
}

seastar::future<> PGShardManager::give_up_leases()
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return shard_services.invoke_on_all([](auto &local_service) {
    local_service.local_state.leases_given_up = true;
  });
}

seastar::future<> PGShardManager::set_superblock(OSDSuperblock superblock) {
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  get_osd_singleton_state().set_singleton_superblock(superblock);
  return shard_services.invoke_on_all(
  [superblock = std::move(superblock)](auto &local_service) {
    return local_service.local_state.update_shard_superblock(superblock);
  });
}

seastar::future<uint64_t>
PGShardManager::calc_snap_trim_queue_total() const
{
  uint64_t total = 0;
  co_await for_each_pg([&total](const auto&, const auto &pg) {
    if (pg->is_primary()) {
      total += pg->get_snap_trimq_size();
    }
  });
  co_return total;
}

seastar::future<std::size_t> PGShardManager::scrub_purged_snaps(
  const ceph::osd::purged_snaps::index_t& purged)
{
  return shard_services.map_reduce0(
    [&purged](auto& local) { return local.scrub_purged_snaps(purged); },
    std::size_t{0},
    std::plus<>{});
}

}
