// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/pg_shard_manager.h"

#include <functional>
#include <vector>

#include <seastar/coroutine/parallel_for_each.hh>

#include "crimson/osd/pg.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

using crimson::os::FuturizedStore;

/**
 * remove_pg_if_marked
 *
 * ceph-objectstore-tool marks a PG while it imports or removes it, with the
 * key "_remove" in the omap of the pgmeta object. A PG that still has the
 * mark is not complete. As the classic OSD (see PG::_has_removal_flag()),
 * remove what is left of it.
 *
 * Must run on the core that owns the collection.
 *
 * @return true if the PG was marked, and was removed
 */
static seastar::future<bool> remove_pg_if_marked(
  FuturizedStore &store,
  store_index_t store_index,
  spg_t pgid)
{
  using Shard = FuturizedStore::Shard;
  const auto backend = store.get_backend_store(store_index);
  const coll_t cid{pgid};
  const ghobject_t pgmeta_oid = pgid.make_pgmeta_oid();

  auto coll = co_await crimson::os::with_store<&Shard::open_collection>(
    backend, cid);
  const Shard::omap_keys_t mark{"_remove"};
  const auto found = co_await crimson::os::with_store<&Shard::omap_get_values>(
    backend, coll, pgmeta_oid, mark, 0
  ).handle_error(
    crimson::ct_error::enoent::handle([] {
      return Shard::omap_values_t{};
    }),
    crimson::ct_error::assert_all("error reading the pgmeta object"));
  if (found.empty()) {
    co_return false;
  }

  logger().warn(
    "load_pgs: removing {}: its import or removal by ceph-objectstore-tool "
    "was not completed", pgid);
  const uint64_t max_objects =
    crimson::common::local_conf()->osd_target_transaction_size;
  uint64_t num_removed = 0;
  ghobject_t next;
  while (true) {
    auto [objects, after] =
      co_await crimson::os::with_store<&Shard::list_objects>(
        backend, coll, next, ghobject_t::get_max(), max_objects, 0);
    if (objects.empty()) {
      break;
    }
    ceph::os::Transaction t;
    for (const auto &obj : objects) {
      if (obj != pgmeta_oid) {
        t.remove(cid, obj);
        ++num_removed;
      }
    }
    if (!t.empty()) {
      co_await crimson::os::with_store_do_transaction(
        backend, coll, std::move(t));
    }
    next = after;
  }

  // The mark goes last, together with the collection: if we are interrupted,
  // the next start continues the removal.
  ceph::os::Transaction t;
  t.remove(cid, pgmeta_oid);
  t.remove_collection(cid);
  co_await crimson::os::with_store_do_transaction(
    backend, coll, std::move(t));
  logger().info("load_pgs: removed {} ({} objects)", pgid, num_removed);
  co_return true;
}

/// Remove the PGs that ceph-objectstore-tool left incomplete.
/// Returns the other collections.
static seastar::future<std::vector<FuturizedStore::coll_core_t>>
remove_marked_pgs(
  FuturizedStore &store,
  std::vector<FuturizedStore::coll_core_t> colls)
{
  std::vector<FuturizedStore::coll_core_t> remaining;
  remaining.reserve(colls.size());
  co_await seastar::coroutine::parallel_for_each(
    colls,
    [&store, &remaining](
      const FuturizedStore::coll_core_t &coll_core) -> seastar::future<> {
      const auto &[coll, location] = coll_core;
      const auto [core, store_index] = location;
      bool removed = false;
      if (spg_t pgid; coll.is_pg(&pgid)) {
        // NULL_CORE: the store is not divided among the cores
        removed = co_await seastar::smp::submit_to(
          core == NULL_CORE ? PRIMARY_CORE : core,
          [&store, store_index, pgid] {
            return remove_pg_if_marked(store, store_index, pgid);
          });
      }
      if (!removed) {
        remaining.push_back(coll_core);
      }
    });
  co_return remaining;
}

seastar::future<> PGShardManager::load_pgs(crimson::os::FuturizedStore& store)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return store.list_collections(
  ).then([&store](auto colls_cores) {
    return remove_marked_pgs(store, std::move(colls_cores));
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

seastar::future<> PGShardManager::broadcast_map_to_pgs(epoch_t epoch)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return shard_services.invoke_on_all([epoch](auto &local_service) {
    return local_service.local_state.broadcast_map_to_pgs(
      local_service, epoch
    );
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
