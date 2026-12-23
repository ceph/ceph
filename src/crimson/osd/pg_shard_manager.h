// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sharded.hh>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"

#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/pg_map.h"

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
/**
 * PGShardManager
 *
 * Manages all state required to partition PGs over seastar reactors
 * as well as state required to route messages to pgs. Mediates access to
 * shared resources required by PGs (objectstore, messenger, monclient,
 * etc)
 */
class PGShardManager {
  seastar::sharded<OSDSingletonState> &osd_singleton_state;
  seastar::sharded<ShardServices> &shard_services;
  seastar::sharded<PGShardMapping> &pg_to_shard_mapping;

#define FORWARD_CONST(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) const {			\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

#define FORWARD(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) {				\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

#define FORWARD_TO_OSD_SINGLETON(METHOD) \
  FORWARD(METHOD, METHOD, get_osd_singleton_state())

public:
  using cached_map_t = OSDMapService::cached_map_t;
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  PGShardManager(
    seastar::sharded<OSDSingletonState> &osd_singleton_state,
    seastar::sharded<ShardServices> &shard_services,
    seastar::sharded<PGShardMapping> &pg_to_shard_mapping)
  : osd_singleton_state(osd_singleton_state),
    shard_services(shard_services),
    pg_to_shard_mapping(pg_to_shard_mapping) {}

  auto &get_osd_singleton_state() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return osd_singleton_state.local();
  }
  auto &get_osd_singleton_state() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return osd_singleton_state.local();
  }
  auto &get_shard_services() {
    return shard_services.local();
  }
  auto &get_shard_services() const {
    return shard_services.local();
  }
  auto &get_local_state() { return get_shard_services().local_state; }
  auto &get_local_state() const { return get_shard_services().local_state; }
  auto &get_pg_to_shard_mapping() { return pg_to_shard_mapping.local(); }
  auto &get_pg_to_shard_mapping() const { return pg_to_shard_mapping.local(); }

  seastar::future<> update_map(local_cached_map_t &&map) {
    get_osd_singleton_state().update_map(
      make_local_shared_foreign(local_cached_map_t(map))
    );
    /* We need each core to get its own foreign_ptr<local_cached_map_t>.
     * foreign_ptr can't be cheaply copied, so we make one for each core
     * up front. */
    return seastar::do_with(
      std::vector<seastar::foreign_ptr<local_cached_map_t>>(),
      [this, map](auto &fmaps) {
	fmaps.resize(seastar::this_smp_shard_count());
	for (auto &i: fmaps) {
	  i = seastar::foreign_ptr(map);
	}
	return shard_services.invoke_on_all(
	  [&fmaps](auto &local) mutable {
	    local.local_state.update_map(
	      make_local_shared_foreign(
		std::move(fmaps[seastar::this_shard_id()])
	      ));
	    local.get_objecter().handle_map();
	  });
      });
  }

  seastar::future<> stop_registries() {
    return shard_services.invoke_on_all([](auto &local) {
      // the messengers are stopped: no more replies
      local.get_objecter().stop();
      return local.local_state.stop_registry();
    });
  }

  FORWARD_TO_OSD_SINGLETON(send_pg_created)

  // osd state forwards
  FORWARD(is_active, is_active, get_shard_services().local_state.osd_state)
  FORWARD(is_preboot, is_preboot, get_shard_services().local_state.osd_state)
  FORWARD(is_booting, is_booting, get_shard_services().local_state.osd_state)
  FORWARD(is_stopping, is_stopping, get_shard_services().local_state.osd_state)
  FORWARD(is_prestop, is_prestop, get_shard_services().local_state.osd_state)
  FORWARD(is_initializing, is_initializing, get_shard_services().local_state.osd_state)
  FORWARD(set_prestop, set_prestop, get_shard_services().local_state.osd_state)
  FORWARD(set_preboot, set_preboot, get_shard_services().local_state.osd_state)
  FORWARD(set_booting, set_booting, get_shard_services().local_state.osd_state)
  FORWARD(set_stopping, set_stopping, get_shard_services().local_state.osd_state)
  FORWARD(set_active, set_active, get_shard_services().local_state.osd_state)
  FORWARD_CONST(when_active, when_active, get_shard_services().local_state.osd_state)
  FORWARD_CONST(get_osd_state_string, to_string, get_shard_services().local_state.osd_state)

  FORWARD(got_map, got_map, get_shard_services().local_state.osdmap_gate)
  FORWARD(wait_for_map, wait_for_map, get_shard_services().local_state.osdmap_gate)

  // Metacoll
  FORWARD_TO_OSD_SINGLETON(init_meta_coll)
  FORWARD_TO_OSD_SINGLETON(get_meta_coll)

  // Core OSDMap methods
  FORWARD_TO_OSD_SINGLETON(get_local_map)
  FORWARD_TO_OSD_SINGLETON(load_map_bl)
  FORWARD_TO_OSD_SINGLETON(load_map_bls)
  FORWARD_TO_OSD_SINGLETON(store_maps)
  FORWARD_TO_OSD_SINGLETON(trim_maps)

  // osd stats
  FORWARD_TO_OSD_SINGLETON(get_osd_stat)

  seastar::future<> set_up_epoch(epoch_t e);

  /// Serve no more client requests, on any core
  seastar::future<> give_up_leases();

  seastar::future<> set_superblock(OSDSuperblock superblock);

  template <typename F>
  auto with_remote_shard_state(core_id_t core, F &&f) {
    return shard_services.invoke_on(
      core, [f=std::move(f)](auto &target_shard_services) mutable {
	return std::invoke(
	  std::move(f), target_shard_services.local_state,
	  target_shard_services);
      });
  }

  template <typename T, typename F>
  auto process_ordered_op_remotely(
      OSDConnectionPriv::crosscore_ordering_t::seq_t cc_seq,
      ShardServices &target_shard_services,
      typename T::IRef &&op,
      F &&f) {
    auto &crosscore_ordering = get_osd_priv(
        &op->get_foreign_connection()).crosscore_ordering;
    if (crosscore_ordering.proceed_or_wait(cc_seq)) {
      return std::invoke(
        std::move(f),
        target_shard_services,
        std::move(op));
    } else {
      auto &logger = crimson::get_logger(ceph_subsys_osd);
      logger.debug("{} got {} at the remote pg, wait at {}",
                   *op, cc_seq, crosscore_ordering.get_in_seq());
      return crosscore_ordering.wait(cc_seq
      ).then([this, cc_seq, &target_shard_services,
              op=std::move(op), f=std::move(f)]() mutable {
        return this->template process_ordered_op_remotely<T>(
            cc_seq, target_shard_services, std::move(op), std::move(f));
      });
    }
  }

  template <typename T, typename F>
  auto with_remote_shard_state_and_op(
      core_id_t core,
      typename T::IRef &&op,
      F &&f) {
    ceph_assert(op->use_count() == 1);
    if (seastar::this_shard_id() == core) {
      ++shard_services.local().pg_op_shard_local[
        static_cast<size_t>(T::type)];
      ++shard_services.local().pg_op_shard_executed[
        static_cast<size_t>(T::type)];
      auto f_conn = op->prepare_remote_submission();
      op->finish_remote_submission(std::move(f_conn));
      auto &target_shard_services = shard_services.local();
      return std::invoke(
        std::move(f),
        target_shard_services,
        std::move(op));
    }
    ++shard_services.local().pg_op_shard_remote[
      static_cast<size_t>(T::type)];
    // Note: the ordering in only preserved until f is invoked.
    auto &opref = *op;
    auto &crosscore_ordering = get_osd_priv(
        &opref.get_local_connection()).crosscore_ordering;
    auto cc_seq = crosscore_ordering.prepare_submit(core);
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    logger.debug("{}: send {} to the remote pg core {}",
                 opref, cc_seq, core);
    return opref.get_handle().complete(
    ).then([this, core, cc_seq,
            op=std::move(op), f=std::move(f)]() mutable {
      get_local_state().registry.remove_from_registry(*op);
      auto f_conn = op->prepare_remote_submission();
      return shard_services.invoke_on(
        core,
        [this, cc_seq,
         f=std::move(f), op=std::move(op), f_conn=std::move(f_conn)
        ](auto &target_shard_services) mutable {
        op->finish_remote_submission(std::move(f_conn));
        target_shard_services.local_state.registry.add_to_registry(*op);
        ++target_shard_services.pg_op_shard_executed[
          static_cast<size_t>(T::type)];
        return this->template process_ordered_op_remotely<T>(
            cc_seq, target_shard_services, std::move(op), std::move(f));
      });
    });
  }

  /// Answers or drops opref, whose pg is not here
  template <typename T>
  seastar::future<> run_without_pg(
    typename T::IRef op,
    ShardServices &local_shard_services
  ) {
    if constexpr (T::can_create()) {
      // a peer may wait for the reply that it does not exist
      co_await op->with_pg(local_shard_services, Ref<PG>{});
    } else {
      co_await run_with_pg_maybe_wait<T>(op, local_shard_services);
    }
  }

  /// Runs opref on the appropriate core, creating the pg as necessary.
  template <typename T>
  seastar::future<> run_with_pg_maybe_create(
    typename T::IRef op,
    ShardServices &target_shard_services,
    store_index_t store_index
  ) {
    static_assert(T::can_create());
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    auto &opref = *op;
    const spg_t pgid = opref.get_pgid();
    auto info = opref.get_create_info();
    if (info && !target_shard_services.get_pg(pgid)) {
      // A new PG catches up on its own, from the epoch of info. The PGs that it
      // would have to merge with on the way may be long gone, and the ones that
      // it would split into may be here already. The split or merge started a
      // new interval, in which the sender will ask again.
      bool stale = !target_shard_services.is_pg_mapped_here(pgid);
      epoch_t checked = info->epoch;
      while (!stale && checked != target_shard_services.get_map()->get_epoch()) {
        checked = target_shard_services.get_map()->get_epoch();
        stale = co_await target_shard_services.takes_part_in_merge(
          pgid, info->epoch, checked, /* or_splits */ true);
      }
      if (stale && !target_shard_services.get_pg(pgid)) {
        logger.debug("{}: not creating the pg, it has moved, split or merged since e{}",
                     opref, info->epoch);
        co_await opref.with_pg(target_shard_services, Ref<PG>{});
        co_return;
      }
    }
    co_await opref.template with_blocking_event<
      PGMap::PGCreationBlockingEvent
    >([&target_shard_services, &pgid, store_index, &info](auto &&trigger) {
      return target_shard_services.get_or_create_pg(
        std::move(trigger),
        pgid,
        store_index,
        std::move(info)
      );
    }).safe_then([&logger, &target_shard_services, &opref](Ref<PG> pgref) {
      logger.debug("{}: have_pg", opref);
      return opref.with_pg(target_shard_services, pgref);
    }).handle_error(
      crimson::ct_error::ecanceled::handle([&logger, &opref](auto) {
        logger.debug("{}: pg creation canceled, dropping", opref);
        return seastar::now();
      })
    );
  }

  /// Runs opref on the appropriate core, waiting for pg as necessary
  template <typename T>
  seastar::future<> run_with_pg_maybe_wait(
    typename T::IRef op,
    ShardServices &target_shard_services
  ) {
    static_assert(!T::can_create());
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    auto &opref = *op;
    return opref.template with_blocking_event<
      PGMap::PGCreationBlockingEvent
    >([&target_shard_services, &opref, &logger](auto &&trigger) mutable {
      auto pg = target_shard_services.get_pg(opref.get_pgid());
      auto fut = ShardServices::wait_for_pg_ertr::make_ready_future<Ref<PG>>(pg);
      if (!pg) {
	if (opref.requires_pg()) {
	  auto osdmap = target_shard_services.get_map();
	  if (!target_shard_services.is_pg_mapped_here(opref.get_pgid()) ||
	      !osdmap->is_up_acting_osd_shard(
		opref.get_pgid(), target_shard_services.local_state.whoami)) {
	    logger.debug(
	      "pg {} for {} is no longer here, discarding",
	      opref.get_pgid(), opref);
	    opref.get_handle().exit();
	    auto _fut = seastar::now();
	    if (osdmap->get_epoch() > opref.get_epoch_sent_at()) {
	      _fut = target_shard_services.send_incremental_map(
		std::ref(opref.get_foreign_connection()),
		opref.get_epoch_sent_at() + 1);
	    }
	    return _fut;
	  }
	}
	fut = target_shard_services.wait_for_pg(
	  std::move(trigger), opref.get_pgid());
      }
      return fut.safe_then([&logger, &target_shard_services, &opref](Ref<PG> pgref) {
	logger.debug("{}: have_pg", opref);
	return opref.with_pg(target_shard_services, pgref);
      }).handle_error(
	crimson::ct_error::ecanceled::handle([&logger, &opref](auto) {
	  logger.debug("{}: pg creation canceled, dropping", opref);
	  return seastar::now();
	})
      );
    }).then([op=std::move(op)] {});
  }

  seastar::future<> load_pgs(crimson::os::FuturizedStore& store);
  /// Leaves out the collections that belong to no PG yet, because the OSD has
  /// stopped during a split
  seastar::future<std::vector<crimson::os::FuturizedStore::coll_core_t>>
  skip_unfinished_splits(
    std::vector<crimson::os::FuturizedStore::coll_core_t> colls);
  seastar::future<> stop_pgs();

  seastar::future<std::map<pg_t, pg_stat_t>> get_pg_stats() const;

  /**
   * invoke_method_on_each_shard_seq
   *
   * Invokes shard_services method on each shard sequentially.
   * Following sharded<Service>::invoke_on_all but invoke_on_all_seq
   * is used to support errorated return types.
   */
  template <typename F, typename... Args>
  seastar::future<> invoke_on_each_shard_seq(
    F &&f) const {
    return invoke_on_all_seq(
      [this, f=std::forward<F>(f)]() mutable {
      return std::invoke(f, shard_services.local());
    });
  }

  /**
   * for_each_pg
   *
   * Invokes f on each pg sequentially.  Caller may rely on f not being
   * invoked concurrently on multiple cores.
   */
  template <typename F>
  seastar::future<> for_each_pg(F &&f) const {
    return invoke_on_each_shard_seq(
      [f=std::move(f)](const auto &local_service) mutable {
	for (auto &pg: local_service.local_state.pg_map.get_pgs()) {
	  std::apply(f, pg);
	}
	return seastar::now();
      });
  }

  seastar::future<uint64_t> calc_snap_trim_queue_total() const;

  /// see ShardServices::scrub_purged_snaps(). Runs on all shards.
  seastar::future<std::size_t> scrub_purged_snaps(
    const ceph::osd::purged_snaps::index_t& purged);

  /**
   * for_each_pgid
   *
   * Syncronously invokes f on each pgid
   */
  template <typename F>
  void for_each_pgid(F &&f) const {
    return get_pg_to_shard_mapping().for_each_pgid(
      std::forward<F>(f));
  }

  auto get_num_pgs() const {
    return get_pg_to_shard_mapping().get_num_pgs();
  }

  seastar::future<> broadcast_map_to_pgs(epoch_t epoch);

  /// Creates an empty PG for each PG that the OSD does not have, but that one
  /// of its PGs merges with in a map up to epoch, the newest one. Call it when
  /// no PG is handling a map.
  seastar::future<> create_missing_merge_pgs(epoch_t epoch);

  template <typename F>
  auto with_pg(spg_t pgid, F &&f) {
    core_id_t core = get_pg_to_shard_mapping().get_pg_mapping(pgid);
    return with_remote_shard_state(
      core,
      [pgid, f=std::move(f)](auto &local_state, auto &local_service) mutable {
	return std::invoke(
	  std::move(f),
	  local_state.pg_map.get_pg(pgid));
      });
  }

  template <typename T, typename... Args>
  auto start_pg_operation(Args&&... args) {
    auto op = get_local_state().registry.create_operation<T>(
      std::forward<Args>(args)...);
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    logger.debug("{}: starting {}", *op, __func__);

    auto &opref = *op;
    auto id = op->get_id();
    if constexpr (T::is_trackable) {
      op->template track_event<typename T::StartEvent>();
    }
    auto fut = opref.template enter_stage<>(
      opref.get_connection_pipeline().await_active
    ).then([this, &opref, &logger] {
      logger.debug("{}: start_pg_operation in await_active stage", opref);
      return get_shard_services().local_state.osd_state.when_active();
    }).then([&logger, &opref] {
      logger.debug("{}: start_pg_operation active, entering await_map", opref);
      return opref.template enter_stage<>(
	opref.get_connection_pipeline().await_map);
    }).then([this, &logger, &opref] {
      logger.debug("{}: start_pg_operation await_map stage", opref);
      using OSDMapBlockingEvent =
	OSD_OSDMapGate::OSDMapBlocker::BlockingEvent;
      return opref.template with_blocking_event<OSDMapBlockingEvent>(
	[this, &opref](auto &&trigger) {
	  std::ignore = this;
	  return get_shard_services().local_state.osdmap_gate.wait_for_map(
	      std::move(trigger),
	      opref.get_epoch(),
	      &get_shard_services());
      });
    }).then([&logger, &opref](auto epoch) {
      logger.debug("{}: got map {}, entering get_pg_mapping", opref, epoch);
      return opref.template enter_stage<>(
	opref.get_connection_pipeline().get_pg_mapping);
    }).then([this, &opref] {
      if constexpr (std::is_same_v<T, ClientRequest>) {
        opref.correct_shard(*get_shard_services().get_map());
      }
      const auto pgid = opref.get_pgid();
      auto &mapping = get_pg_to_shard_mapping();
      const bool is_mapped = mapping.get_pg_mapping(pgid) != NULL_CORE;
      if (!is_mapped &&
          !get_shard_services().get_map()->is_up_acting_osd_shard(
            pgid, get_local_state().whoami)) {
        // The PG is gone, or never was here, and will not be created. Do not
        // map it: a split that brings it back chooses the core.
        return seastar::make_ready_future<std::pair<core_id_t, store_index_t>>(
          std::make_pair(NULL_CORE, NULL_STORE_INDEX));
      }
      // the role only matters when the pg is first mapped
      const bool is_primary = !is_mapped &&
        get_shard_services().is_mapping_primary(pgid);
      const unsigned merge_pg_num = is_mapped ?
        0 : get_shard_services().get_merge_pg_num(pgid);
      return mapping.get_or_create_pg_mapping(
        pgid, NULL_CORE, NULL_STORE_INDEX, is_primary, nullptr, merge_pg_num);
    }).then_wrapped([this, &logger, op=std::move(op)](auto fut) mutable {
      if (unlikely(fut.failed())) {
        logger.error("{}: failed before with_pg", *op);
        op->get_handle().exit();
        return seastar::make_exception_future<>(fut.get_exception());
      }

      auto core_store = fut.get();
      logger.debug("{}: can_create={}, target-core={}",
                   *op, T::can_create(), core_store.first);
      if (core_store.first == NULL_CORE) {
        return this->template with_remote_shard_state_and_op<T>(
          seastar::this_shard_id(), std::move(op),
          [this](ShardServices &local_shard_services,
                 typename T::IRef op) {
          return this->template run_without_pg<T>(
            std::move(op), local_shard_services);
        });
      }
      return this->template with_remote_shard_state_and_op<T>(
        core_store.first, std::move(op),
        [this, core_store](ShardServices &target_shard_services,
               typename T::IRef op) {
        auto &opref = *op;
        auto &logger = crimson::get_logger(ceph_subsys_osd);
        logger.debug("{}: entering create_or_wait_pg", opref);
        return opref.template enter_stage<>(
          opref.get_pershard_pipeline(target_shard_services).create_or_wait_pg
        ).then([this, &target_shard_services, op=std::move(op), core_store]() mutable {
          if constexpr (T::can_create()) {
            return this->template run_with_pg_maybe_create<T>(
                std::move(op), target_shard_services, core_store.second);
          } else {
            (void)core_store; // silence unused capture warning
            return this->template run_with_pg_maybe_wait<T>(
                std::move(op), target_shard_services);
          }
        });
      });
    });
    return std::make_pair(id, std::move(fut));
  }

  template <typename T, typename... Args>
  auto start_pg_operation_active(Args&&... args) {
    LOG_PREFIX(PGShardManager::start_pg_operation_active);
    auto op = get_local_state().registry.create_operation<T>(
      std::forward<Args>(args)...);
    SUBDEBUG(osd, "{} starting", *op);

    auto &opref = *op;
    if constexpr (T::is_trackable) {
      op->template track_event<typename T::StartEvent>();
    }

    auto core = get_pg_to_shard_mapping().get_pg_mapping(opref.get_pgid());
    if (core == NULL_CORE) {
      // PG target has been removed, there *must* have been an interval change
      SUBDEBUG(
	osd,
	"{} no core mapping for pg {} found, must be from a prior interval",
	opref, opref.get_pgid());
      return seastar::now();
    }

    return this->template with_remote_shard_state_and_op<T>(
      core, std::move(op),
      [FNAME](ShardServices &target_shard_services,
		    typename T::IRef op) {
        auto &opref = *op;
	auto pg = target_shard_services.get_pg(
	  opref.get_pgid());
	if (!pg) {
	  SUBDEBUG(
	    osd,
	    "{} pg {} not present, must be from prior interval",
	    opref, opref.get_pgid());
	  return seastar::now();
	}
  SUBDEBUG(osd, "{}: have_pg", opref);
	return op->with_pg(
	  target_shard_services, pg
	).finally([op] {});
      });
  }

#undef FORWARD
#undef FORWARD_CONST
#undef FORWARD_TO_OSD_SINGLETON
};

}
