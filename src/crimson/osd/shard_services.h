// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <memory>
#include <optional>

#include <boost/intrusive_ptr.hpp>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_future.hh>

#include "include/common_fwd.h"
#include "osd_operation.h"
#include "osd/osd_types_fmt.h"
#include "msg/MessageRef.h"
#include "crimson/common/exception.h"
#include "crimson/common/shared_lru.h"
#include "crimson/os/futurized_collection.h"
#include "osd/PeeringState.h"
#include "crimson/common/log.h"
#include "crimson/osd/heartbeat.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_objecter.h"
#include "crimson/osd/osd_meta.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/state.h"
#include "crimson/osd/store_space.h"
#include "crimson/osd/scrub/scrub_scheduler.h"
#include "common/AsyncReserver.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "mgr/OSDPerfMetricTypes.h"
#include "osd/ECExtentCache.h"

namespace crimson::mgr {
  class Client;
}

namespace crimson::mon {
  class Client;
}

namespace crimson::os {
  class FuturizedStore;
}

class OSDMap;
class PeeringCtx;
class BufferedRecoveryMessages;

namespace crimson::osd {

class PGShardManager;

/**
 * PerShardState
 *
 * Per-shard state holding instances local to each shard.
 */
class PerShardState {
  friend class ShardServices;
  friend class PGShardManager;
  friend class OSD;
  using cached_map_t = OSDMapService::cached_map_t;
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  const core_id_t core = seastar::this_shard_id();
#define assert_core() ceph_assert(seastar::this_shard_id() == core);

  const int whoami;
  crimson::os::BackendStore b_store;
  crimson::common::CephContext cct;

  // This is an extent cache for the erasure coding. Specifically, this acts as
  // a least-recently-used cache invalidator, allowing for cache shards to last
  // longer than the most recent IO in each object.
  //
  // Every EC PG's ECExtentCache keeps a reference to it, and ~ECExtentCache()
  // clears it (the lines of every PG on this reactor). The last reference to
  // a PG may be dropped by a member declared below (pg_map, an operation in
  // registry), when PerShardState is destroyed, so it is declared before
  // them: members are destroyed in the reverse order.
  ECExtentCache::LRU ec_extent_cache_lru;

  OSDState &osd_state;
  OSD_OSDMapGate osdmap_gate;

  PerShardPipeline client_request_pipeline;
  PerShardPipeline peering_request_pipeline;
  PerShardPipeline replicated_request_pipeline;

  PerfCounters *perf = nullptr;
  PerfCounters *recoverystate_perf = nullptr;

  const epoch_t& get_osdmap_tlb() {
    return per_shard_superblock.cluster_osdmap_trim_lower_bound;
  }

  // the epochs of the osdmaps in the store. There may be gaps in them: see
  // OSD::_handle_osd_map()
  interval_set<epoch_t> get_stored_osdmap_epochs() const {
    return per_shard_superblock.get_maps();
  }

  // Op Management
  OSDOperationRegistry registry;
  OperationThrottler throttler;

  seastar::future<> dump_ops_in_flight(Formatter *f) const;

  epoch_t up_epoch = 0;
  OSDMapService::cached_map_t osdmap;
  const auto &get_osdmap() const {
    assert_core();
    return osdmap;
  }
  void update_map(OSDMapService::cached_map_t new_osdmap) {
    assert_core();
    osdmap = std::move(new_osdmap);
  }
  void set_up_epoch(epoch_t epoch) {
    assert_core();
    up_epoch = epoch;
  }

  // prevent creating new osd operations when system is shutting down,
  // this is necessary because there are chances that a new operation
  // is created, after the interruption of all ongoing operations, and
  // creats and waits on a new and may-never-resolve future, in which
  // case the shutdown may never succeed.
  bool stopping = false;

  /// The OSD is about to tell the monitor that it is dead. The other OSDs
  /// then do not wait until the read leases that it has are over.
  bool leases_given_up = false;

  seastar::future<> stop_registry() {
    assert_core();
    auto& logger = crimson::get_logger(ceph_subsys_osd);
    logger.info("PerShardState::{}", __func__);
    stopping = true;
    break_merge_waits();
    // Only a message from another OSD creates them, and none comes any more.
    // If one has come, start_operation() refuses to go on with it from now on.
    pg_map.stop_waits();

    return osdmap_gate.stop().then([this] {
      return interrupt_operations();
    }).then([this] {
      // First throttler stop and then call registry stop
      return throttler.stop();
    }).then([this, &logger] {
      logger.debug("Throttler stopped for shard {}", seastar::this_shard_id());
      return registry.stop();
    });
  }

  /// Releases the PGs that wait for merge sources: with the OSD shutting
  /// down, a source may have given up before it got to the merge.
  void break_merge_waits();

  /// Stops the PGs, which ends the operations on them. The messengers are
  /// stopped, so what an operation waits for may never come: a map, an
  /// activation, a read lease, the reply of another OSD, or an object that is
  /// unfound. The registry would wait for it for ever.
  seastar::future<> interrupt_operations();

  // PGMap state
  PGMap pg_map;

  /// The number of PGs that a message is creating, until they have caught up
  /// with the map that was the newest one at the start, and of those that are
  /// being removed
  unsigned pg_changes = 0;
  seastar::condition_variable pg_changes_done;
  void track_pg_change(seastar::future<> &&change);
  /// The PGs of this shard, at a time when none of them is being created or
  /// removed
  seastar::future<pg_locations_t> get_pg_locations();

  /// for ShardServices::start_pg_removal()
  seastar::gate pg_removal_gate;

  seastar::future<> stop_pgs();
  std::map<pg_t, pg_stat_t> get_pg_stats();
  seastar::future<> broadcast_map_to_pgs(
    ShardServices &shard_services,
    epoch_t epoch);

  Ref<PG> get_pg(spg_t pgid);
  template <typename F>
  void for_each_pg(F &&f) const {
    assert_core();
    for (auto &pg : pg_map.get_pgs()) {
      std::invoke(f, pg.first, pg.second);
    }
  }

  template <typename T, typename... Args>
  auto start_operation(Args&&... args) {
    assert_core();
    if (__builtin_expect(stopping, false)) {
      throw crimson::common::system_shutdown_exception();
    }
    auto op = registry.create_operation<T>(std::forward<Args>(args)...);
    crimson::get_logger(ceph_subsys_osd).info(
      "PerShardState::{}, {}", __func__, *op);
    auto fut = seastar::yield().then([op] {
      return op->start().finally([op /* by copy */] {
	// ensure the op's lifetime is appropriate. It is not enough to
	// guarantee it's alive at the scheduling stages (i.e. `then()`
	// calling) but also during the actual execution (i.e. when passed
	// lambdas are actually run).
      });
    });
    return std::make_pair(std::move(op), std::move(fut));
  }

  template <typename InterruptorT, typename T, typename... Args>
  auto start_operation_may_interrupt(Args&&... args) {
    assert_core();
    if (__builtin_expect(stopping, false)) {
      throw crimson::common::system_shutdown_exception();
    }
    auto op = registry.create_operation<T>(std::forward<Args>(args)...);
    crimson::get_logger(ceph_subsys_osd).info(
      "PerShardState::{}, {}", __func__, *op);
    auto fut = InterruptorT::make_interruptible(
      seastar::yield()
    ).then_interruptible([op] {
      return op->start().finally([op /* by copy */] {
	// ensure the op's lifetime is appropriate. It is not enough to
	// guarantee it's alive at the scheduling stages (i.e. `then()`
	// calling) but also during the actual execution (i.e. when passed
	// lambdas are actually run).
      });
    });
    return std::make_pair(std::move(op), std::move(fut));
  }

  // tids for ops i issue, prefixed with core id to ensure uniqueness
  ceph_tid_t next_tid;
  ceph_tid_t get_tid() {
    assert_core();
    return next_tid++;
  }

  HeartbeatStampsRef get_hb_stamps(int peer);
  std::map<int, HeartbeatStampsRef> heartbeat_stamps;

  seastar::future<> update_shard_superblock(OSDSuperblock superblock);

  // Time state: the same on every core, as the clocks of two OSDs are
  // compared on one core for the PGs on all of them
  const ceph::mono_time startup_time;
  ceph::signedspan get_mnow() const {
    assert_core();
    return ceph::mono_clock::now() - startup_time;
  }

  OSDSuperblock per_shard_superblock;
  std::list<OSDPerfMetricQuery> m_perf_queries;
  std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> m_perf_limits;

public:
  PerShardState(
    int whoami,
    PerfCounters *perf,
    PerfCounters *recoverystate_perf,
    crimson::os::FuturizedStore &store,
    OSDState& osd_state,
    ceph::mono_time startup_time);

  void initialize_scheduler(CephContext* cct, bool is_rotational) {
    throttler.initialize_scheduler(cct, crimson::common::local_conf(), is_rotational, whoami);
    throttler.start();
 }

};

/**
 * OSDSingletonState
 *
 * OSD-wide singleton holding instances that need to be accessible
 * from all PGs.
 */
class OSDSingletonState : public md_config_obs_t {
  friend class ShardServices;
  friend class PGShardManager;
  friend class OSD;
  using cached_map_t = OSDMapService::cached_map_t;
  using local_cached_map_t = OSDMapService::local_cached_map_t;
  using read_errorator = crimson::os::FuturizedStore::Shard::read_errorator;

public:
  OSDSingletonState(
    int whoami,
    crimson::net::Messenger &cluster_msgr,
    crimson::net::Messenger &public_msgr,
    crimson::mon::Client &monc,
    crimson::mgr::Client &mgrc);

private:
  const int whoami;

  crimson::common::CephContext cct;
  PerfCounters *perf = nullptr;
  PerfCounters *recoverystate_perf = nullptr;

  SharedLRU<epoch_t, OSDMap> osdmaps;
  SimpleLRU<epoch_t, bufferlist, false> map_bl_cache;
  SimpleLRU<epoch_t, bufferlist, false> inc_map_bl_cache;

  cached_map_t osdmap;
  cached_map_t &get_osdmap() { return osdmap; }
  void update_map(cached_map_t new_osdmap) {
    osdmap = std::move(new_osdmap);
  }

  crimson::net::Messenger &cluster_msgr;
  crimson::net::Messenger &public_msgr;

  seastar::future<> send_to_osd(int peer, MessageURef m, epoch_t from_epoch);

  crimson::mon::Client &monc;
  seastar::future<> osdmap_subscribe(version_t epoch, bool force_request);

  crimson::mgr::Client &mgrc;

  osd_stat_t osd_stat;
  uint32_t osd_stat_seq = 0;
  osd_stat_t get_osd_stat() {
    return osd_stat;
  }
  void update_osd_stat(
    epoch_t up_epoch,
    const Heartbeat::osds_t& peers,
    const store_statfs_t& st);
  void inc_osd_stat_repaired() {
    osd_stat.num_shards_repaired++;
  }

  std::unique_ptr<OSDMeta> meta_coll;
  template <typename... Args>
  void init_meta_coll(Args&&... args) {
    meta_coll = std::make_unique<OSDMeta>(std::forward<Args>(args)...);
  }
  OSDMeta &get_meta_coll() {
    assert(meta_coll);
    return *meta_coll;
  }

  OSDSuperblock superblock;
  void set_singleton_superblock(OSDSuperblock _superblock) {
    superblock = std::move(_superblock);
  }

  seastar::future<MURef<MOSDMap>> build_incremental_map_msg(
    epoch_t first,
    epoch_t last);

  seastar::future<> send_incremental_map(
    crimson::net::Connection &conn,
    epoch_t first);

  seastar::future<> send_incremental_map_to_osd(int osd, epoch_t first);

  auto get_pool_info(int64_t poolid) {
    return get_meta_coll().load_final_pool_info(poolid);
  }

  // global pg temp state
  struct pg_temp_t {
    std::vector<int> acting;
    bool forced = false;
  };
  std::map<pg_t, pg_temp_t> pg_temp_wanted;
  std::map<pg_t, pg_temp_t> pg_temp_pending;
  friend std::ostream& operator<<(std::ostream&, const pg_temp_t&);

  void queue_want_pg_temp(pg_t pgid, const std::vector<int>& want,
			  bool forced = false);
  void remove_want_pg_temp(pg_t pgid);
  void requeue_pg_temp();

  seastar::future<> send_pg_migrated_pool(int64_t migration_target, pg_t pgid);

  seastar::future<> send_pg_temp();

  std::set<pg_t> pg_created;
  seastar::future<> send_pg_created(pg_t pgid);
  seastar::future<> send_pg_created();
  void prune_pg_created();

  struct DirectFinisher {
    void queue(Context *c) {
      c->complete(0);
    }
  } finisher;
  AsyncReserver<spg_t, DirectFinisher> local_reserver;
  AsyncReserver<spg_t, DirectFinisher> remote_reserver;
  AsyncReserver<spg_t, DirectFinisher> snap_reserver;
  AsyncReserver<spg_t, DirectFinisher> scrub_reserver;

  epoch_t up_thru_wanted = 0;
  seastar::future<> send_alive(epoch_t want);
  /// send again the reports to the mon that are sent only once
  seastar::future<> send_reports_again();

  std::vector<std::string> get_tracked_keys() const noexcept final;
  void handle_conf_change(
    const ConfigProxy& conf,
    const std::set <std::string> &changed) final;

  seastar::future<local_cached_map_t> get_local_map(epoch_t e);
  seastar::future<std::unique_ptr<OSDMap>> load_map(epoch_t e);
  seastar::future<bufferlist> load_map_bl(epoch_t e);
  read_errorator::future<ceph::bufferlist> load_inc_map_bl(epoch_t e);
  seastar::future<OSDMapService::bls_map_t>
  load_map_bls(epoch_t first, epoch_t last);
  void store_map_bl(ceph::os::Transaction& t,
                    epoch_t e, bufferlist&& bl);
  void store_inc_map_bl(ceph::os::Transaction& t,
                    epoch_t e, bufferlist&& bl);
  /// store the maps of 'm' (from 'start'), and collect the snaps they
  /// report as newly purged into 'new_purged'
  seastar::future<> store_maps(
    ceph::os::Transaction& t,
    epoch_t start,
    Ref<MOSDMap> m,
    ceph::osd::purged_snaps::by_epoch_t& new_purged);
  void trim_maps(ceph::os::Transaction& t, OSDSuperblock& superblock);

  // -- PG merging --
  std::map<pg_t, eversion_t> ready_to_merge_source;
  std::map<pg_t,std::tuple<eversion_t,epoch_t,epoch_t>> ready_to_merge_target;
  std::set<pg_t> not_ready_to_merge_source;
  std::map<pg_t,pg_t> not_ready_to_merge_target;
  std::set<pg_t> sent_ready_to_merge_source;
  std::set<int64_t> pools_merge_stopped_reported;
  seastar::future<> set_ready_to_merge_source(pg_t pgid,
                                 eversion_t version);
  seastar::future<> set_ready_to_merge_target(pg_t pgid,
                                 eversion_t version,
                                 epoch_t last_epoch_started,
                                 epoch_t last_epoch_clean);
  seastar::future<> set_not_ready_to_merge_source(pg_t source);
  seastar::future<> set_not_ready_to_merge_target(pg_t target, pg_t source);
  void clear_ready_to_merge(pg_t pgid);
  seastar::future<> send_ready_to_merge();
  seastar::future<> send_stop_pool_pg_merge(int64_t pool, pg_t pgid);
  void clear_sent_ready_to_merge();
  void prune_pools_merge_stopped_reported();
  void prune_sent_ready_to_merge();

  /// see ShardServices::start_pg_removal()
  std::map<spg_t, seastar::shared_promise<>> pg_removals;
  void pg_removal_started(spg_t pgid);
  /// removed is false if the OSD is shutting down before the PG is gone
  void pg_removal_done(spg_t pgid, bool removed);
  seastar::future<> wait_for_pg_removal(spg_t pgid);
};

/**
 * Represents services available to each PG
 */
class ShardServices : public OSDMapService,
                      public seastar::peering_sharded_service<ShardServices> {
  friend class PGShardManager;
  friend class OSD;
  using cached_map_t = OSDMapService::cached_map_t;
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  PerShardState local_state;
  seastar::sharded<OSDSingletonState> &osd_singleton_state;
  PGShardMapping& pg_to_shard_mapping;
  uint32_t store_shard_nums = 0;
  StoreSpaces& store_spaces;

  seastar::timer<seastar::lowres_clock> scrub_timer;
  /// Keeps prepare_scrub() alive across stop(): it is a coroutine capturing
  /// this and suspending on cross-shard calls, so the timer alone cannot
  /// guarantee it has finished before *this is destroyed.
  seastar::gate scrub_gate;
  ScrubScheduler scrub_scheduler;
  OSDObjecter objecter;

  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_local{};
  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_remote{};
  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_executed{};
  int64_t client_ops_in_flight = 0;
  seastar::metrics::metric_groups metrics;
  void register_metrics();

  // This reactor's own cluster messenger. send_to_osd() sends on it
  // instead of on reactor 0's.
  crimson::net::MessengerRef cluster_lane_msgr;

  template <typename F, typename... Args>
  auto with_singleton(F &&f, Args&&... args) {
    return osd_singleton_state.invoke_on(
      PRIMARY_CORE,
      std::forward<F>(f),
      std::forward<Args>(args)...
    );
  }
  seastar::future<> prepare_scrub();

public:
  /**
   * singleton_orderer_t
   *
   * schedule_for_singleton/run_orderer allows users to queue a sequence
   * of operations on the OSDSingleton instance and run them as an ordered
   * batch.  The user may rely on operations being completed in the order
   * submitted.
   *
   * Generally, users will declare a singleton_orderer_t instance, pass it
   * by reference to ShardServices methods implemented with
   * schedule_for_singleton or the QUEUE_FOR_OSD_SINGLETON_* macros,
   * and finally call run_orderer to submit the batch.
   */
  struct singleton_orderer_t {
    using remote_func_t = std::function<seastar::future<>(OSDSingletonState&)>;
    std::vector<remote_func_t> queue;

    singleton_orderer_t() = default;
    singleton_orderer_t(singleton_orderer_t &&) = default;
    singleton_orderer_t &operator=(singleton_orderer_t &&) = default;

    singleton_orderer_t(const singleton_orderer_t &) = delete;
    singleton_orderer_t &operator=(const singleton_orderer_t &) = delete;
  };

  seastar::future<> run_orderer(singleton_orderer_t &&orderer) {
    return with_singleton([](auto &singleton, auto &&orderer) {
      return seastar::do_with(
	std::move(orderer),
	[&singleton](auto &orderer) {
	  return seastar::do_for_each(
	    orderer.queue,
	    [&singleton](auto &func) {
	      return std::invoke(func, singleton);
	    });
	});
    }, std::move(orderer));
  }

private:
  template <typename F, typename... Args>
  void schedule_for_singleton(
    singleton_orderer_t &orderer, F &&f, Args&&... args) {
    orderer.queue.push_back(
      [f=std::forward<F>(f),
       args=std::make_tuple(
	 std::forward<Args>(args)...)](OSDSingletonState &state) -> seastar::future<> {
	return seastar::futurize_apply<>(
	  std::move(f),
	  std::tuple_cat(std::make_tuple(std::ref(state)), std::move(args)));
      });
  }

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

#define FORWARD_TO_LOCAL(METHOD) FORWARD(METHOD, METHOD, local_state)
#define FORWARD_TO_LOCAL_CONST(METHOD) FORWARD_CONST(	\
    METHOD, METHOD, local_state)			\

#define FORWARD_TO_OSD_SINGLETON_TARGET(METHOD, TARGET)		\
  template <typename... Args>					\
  auto METHOD(Args&&... args) {				        \
    return with_singleton(                                      \
      [](auto &local_state, auto&&... args) {                   \
        return local_state.TARGET(                              \
	  std::forward<decltype(args)>(args)...);		\
      }, std::forward<Args>(args)...);				\
  }
#define FORWARD_TO_OSD_SINGLETON(METHOD) \
  FORWARD_TO_OSD_SINGLETON_TARGET(METHOD, METHOD)

#define QUEUE_FOR_OSD_SINGLETON_TARGET(METHOD, TARGET)			\
  template <typename... Args>						\
  auto METHOD(singleton_orderer_t &orderer, Args&&... args) {		\
    return schedule_for_singleton(					\
      orderer,								\
      [](auto &local_state, auto&&... args) {				\
        return local_state.TARGET(					\
	  std::forward<decltype(args)>(args)...);			\
      }, std::forward<Args>(args)...);					\
  }
#define QUEUE_FOR_OSD_SINGLETON(METHOD) \
  QUEUE_FOR_OSD_SINGLETON_TARGET(METHOD, METHOD)

public:
  template <typename... PSSArgs>
  ShardServices(
    seastar::sharded<OSDSingletonState> &osd_singleton_state,
    PGShardMapping& pg_to_shard_mapping,
    uint32_t store_shard_nums,
    StoreSpaces& store_spaces,
    PSSArgs&&... args)
    : local_state(std::forward<PSSArgs>(args)...),
      osd_singleton_state(osd_singleton_state),
      pg_to_shard_mapping(pg_to_shard_mapping),
      store_shard_nums(store_shard_nums),
      store_spaces(store_spaces),
      scrub_timer{[this] {
        if (!scrub_gate.is_closed()) {
          std::ignore = seastar::with_gate(scrub_gate, [this] {
            return prepare_scrub();
          }).handle_exception([](std::exception_ptr) {
            // gate closed underneath us, or prepare_scrub() failed; the next
            // tick retries.  Consumed so it is not reported as an ignored
            // exceptional future.
          });
        }
        scrub_timer.arm(std::chrono::seconds(SCRUB_TICK_INTERVAL));
      }},
      scrub_scheduler(*this),
      objecter(*this, local_state.whoami) {
        scrub_timer.arm(std::chrono::seconds(SCRUB_TICK_INTERVAL));
        register_metrics();
  }
  /// Called by seastar::sharded<ShardServices>::stop() before the instances
  /// are destroyed, so an in-flight prepare_scrub() cannot resume into a
  /// destroyed ShardServices.
  seastar::future<> stop() {
    scrub_timer.cancel();
    return scrub_gate.close().then([this] {
      return objecter.close();
    });
  }
  ~ShardServices() {
    scrub_timer.cancel();
  }
  ScrubScheduler &get_scrub_scheduler() {
    return scrub_scheduler;
  }
  OSDObjecter &get_objecter() {
    return objecter;
  }
  seastar::future<int> get_scrubs_total() const {
    return container().map_reduce0(
      [] (auto &s) {
        return s.scrub_scheduler.get_scrubs_local();
      },
      0,
      [](auto a, auto b) { return a + b; }
    );
  }

  seastar::future<> send_to_osd(int peer, MessageURef m, epoch_t from_epoch);

  seastar::future<> start_cluster_lane(
    uint32_t nonce,
    entity_addrvec_t addrs,
    uint64_t osd_required,
    crimson::net::Dispatcher &dispatcher,
    crimson::auth::AuthClient *auth_client,
    crimson::auth::AuthServer *auth_server);
  void stop_cluster_lane();
  seastar::future<> shutdown_cluster_lane();
  seastar::future<> mark_down_cluster_lane(entity_addr_t addr);

  void client_op_started() {
    ++client_ops_in_flight;
  }
  void client_op_finished() {
    --client_ops_in_flight;
  }

  crimson::os::BackendStore get_store(store_index_t store_index) const {
    auto store = local_state.b_store;
    store.store_index = store_index;
    return store;
  }

  /// The space of the store that holds this PG's data. Also for a store that
  /// is on another reactor.
  StoreSpace& get_store_space(store_index_t store_index) {
    return store_spaces.get(
      local_state.b_store.shard_id +
      std::size_t{store_index} * seastar::this_smp_shard_count());
  }

  // Fullness when this reactor hosts the store. nullopt when the store
  // lives on another reactor: the local SeaStore shard is inactive, and
  // get_sharded_store() would abort. Call is_storage_full() for that case.
  std::optional<bool> resident_storage_full(store_index_t store_index) const;
  // Fullness of the store that holds this PG's data. May submit to the
  // owning reactor.
  seastar::future<bool> is_storage_full(store_index_t store_index) const;

  /// the OSD is about to shut down: no client request may be served any more
  bool are_leases_given_up() const {
    return local_state.leases_given_up;
  }

  /// the OSD is shutting down
  bool is_stopping() const {
    return local_state.osd_state.is_stopping();
  }

  /**
   * scan the snap-mappers of the local active primary PGs for clones
   * still mapped to purged snaps, and requeue those snaps for trimming.
   * \returns the number of (PG, snap) pairs requeued
   */
  seastar::future<std::size_t> scrub_purged_snaps(
    const ceph::osd::purged_snaps::index_t& purged);

  struct shard_stats_t {
    double reactor_utilization;
  };
  shard_stats_t report_stats() {
    return {get_reactor_utilization()};
  }

  auto dump_store_shards(Formatter *f) const {
    return pg_to_shard_mapping.dump_store_shards(f);
  }

  /// Whether this OSD is the up primary of pgid (and, for EC, holds the
  /// primary shard), according to the current osdmap. Used to place the pg.
  bool is_mapping_primary(spg_t pgid) const;

  /// The number of PGs that the pool of pgid is about to shrink to, if the
  /// core of a new PG matters for that, else 0. See
  /// PGShardMapping::get_or_create_pg_mapping().
  unsigned get_merge_pg_num(spg_t pgid) const;

  /// Maps a PG that is about to be created next to another one, by a split or
  /// for a merge, to the core and the store of that one.
  seastar::future<std::pair<core_id_t, store_index_t>> map_new_pg(
    spg_t pgid, core_id_t core, store_index_t store_index);

  bool is_pg_mapped_here(spg_t pgid) const {
    return pg_to_shard_mapping.get_pg_mapping(pgid) == seastar::this_shard_id();
  }

  /// Returns the (core_id, store_index) mapping for the PG that owns pgid, or
  /// nothing if this OSD does not have the PG.
  /// Callers should use crimson::submit_to(core, ...) to run store operations
  /// on the correct reactor rather than dispatching cross-shard.
  std::optional<std::pair<core_id_t, store_index_t>> find_pg_core_and_store(
    spg_t pgid) const {
    return pg_to_shard_mapping.find_pg_mapping(pgid);
  }

  seastar::future<> set_pg_primary(spg_t pgid, bool is_primary) {
    return pg_to_shard_mapping.set_pg_primary(pgid, is_primary);
  }

  auto remove_pg(spg_t pgid) {
    local_state.pg_map.remove_pg(pgid);
    return pg_to_shard_mapping.remove_pg_mapping(pgid);
  }

  Ref<PG> get_pg(spg_t pgid);

  crimson::common::CephContext *get_cct() {
    return &(local_state.cct);
  }

  template <typename T, typename... Args>
  auto start_operation(Args&&... args) {
    return local_state.start_operation<T>(std::forward<Args>(args)...);
  }

  template <typename InterruptorT, typename T, typename... Args>
  auto start_operation_may_interrupt(Args&&... args) {
    return local_state.start_operation_may_interrupt<
      InterruptorT, T>(std::forward<Args>(args)...);
  }

  auto &get_registry() { return local_state.registry; }

  // Loggers
  PerfCounters &get_recoverystate_perf_logger() {
    return *local_state.recoverystate_perf;
  }
  PerfCounters &get_perf_logger() {
    return *local_state.perf;
  }

  // Diagnostics
  FORWARD_TO_LOCAL_CONST(dump_ops_in_flight);

  // Local PG Management
  seastar::future<Ref<PG>> make_pg(
    cached_map_t create_map,
    spg_t pgid,
    store_index_t store_index,
    bool do_create);
  /// Creates a PG at the epoch of info, and takes it to the map of epoch to
  seastar::future<Ref<PG>> handle_pg_create_info(
    store_index_t store_index,
    std::unique_ptr<PGCreateInfo> info,
    epoch_t to);

  /// Creates an empty PG at epoch, for a merge that needs one. pgid must be
  /// mapped to this core.
  seastar::future<> create_empty_pg(
    spg_t pgid, epoch_t epoch, store_index_t store_index);

  /// Whether a map in (from, to] merges pgid into another PG, or another PG
  /// into pgid, or, with or_splits, splits pgid
  seastar::future<bool> takes_part_in_merge(
    spg_t pgid, epoch_t from, epoch_t to, bool or_splits = false);

  using get_or_create_pg_ertr = PGMap::wait_for_pg_ertr;
  using get_or_create_pg_ret = get_or_create_pg_ertr::future<Ref<PG>>;
  get_or_create_pg_ret get_or_create_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&&,
    spg_t pgid,
    store_index_t store_index,
    std::unique_ptr<PGCreateInfo> info);

  using wait_for_pg_ertr = PGMap::wait_for_pg_ertr;
  using wait_for_pg_ret = wait_for_pg_ertr::future<Ref<PG>>;
  wait_for_pg_ret wait_for_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&&, spg_t pgid);
  wait_for_pg_ret create_split_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&& trigger,
    spg_t pgid);

  seastar::future<Ref<PG>> load_pg(spg_t pgid, store_index_t store_index);

  /// Dispatch and reset ctx transaction
  seastar::future<> dispatch_context_transaction(
    crimson::os::CollectionRef col, PeeringCtx &ctx, store_index_t store_index);

  /// Dispatch and reset ctx messages
  seastar::future<> dispatch_context_messages(
    BufferedRecoveryMessages &&ctx);

  /// Dispatch ctx and dispose of context
  seastar::future<> dispatch_context(
    store_index_t store_index,
    crimson::os::CollectionRef col,
    PeeringCtx &&ctx);

  /// Dispatch ctx and dispose of ctx, transaction must be empty
  seastar::future<> dispatch_context(
    store_index_t store_index,
    PeeringCtx &&ctx) {
    return dispatch_context(store_index, {}, std::move(ctx));
  }

  PerShardPipeline &get_client_request_pipeline() {
    return local_state.client_request_pipeline;
  }

  PerShardPipeline &get_peering_request_pipeline() {
    return local_state.peering_request_pipeline;
  }

  PerShardPipeline &get_replicated_request_pipeline() {
    return local_state.replicated_request_pipeline;
  }

  /// Return per-core tid
  ceph_tid_t get_tid() { return local_state.get_tid(); }

  /// Return core-local pg count * number of cores
  unsigned get_num_local_pgs() const {
    return local_state.pg_map.get_pg_count();
  }

  // OSDMapService
  cached_map_t get_map() const final { return local_state.get_osdmap(); }
  epoch_t get_up_epoch() const final { return local_state.up_epoch; }
  seastar::future<cached_map_t> get_map(epoch_t e) final {
    return with_singleton(
      [](auto &sstate, epoch_t e) {
	return sstate.get_local_map(
	  e
	).then([](auto lmap) {
	  return seastar::foreign_ptr<local_cached_map_t>(lmap);
	});
      }, e).then([](auto fmap) {
	return make_local_shared_foreign(std::move(fmap));
      });
  }

  ECExtentCache::LRU &lookup_ec_extent_cache_lru() {
    return local_state.ec_extent_cache_lru;
  }

  seastar::future<Ref<PG>> extract_pg(spg_t pgid);
  // Hand the source PG off to the target PG's rendezvous, hopping shards
  // if needed. The consumer side (target PG) waits via
  // PG::collect_merge_sources(); cleanup happens when the target drops the
  // local_shared_foreign_ptr it received.
  // epoch is that of the map which merges them.
  seastar::future<> register_merge_source(
    epoch_t epoch, spg_t target, spg_t source);

  /// Removes a stopped PG of this core, which does not exist any more after a
  /// merge, from the store in the background. A merge takes it for missing from
  /// now on. A PG with the same id is not created until its objects are gone:
  /// map_new_pg() and handle_pg_create_info() wait for that. A split waits as
  /// part of PGAdvanceMap, so then the OSD can not use the new map before that.
  seastar::future<> start_pg_removal(Ref<PG> pg);
  /// The same for a PG that the OSD has loaded
  seastar::future<> remove_leftover_pg(spg_t pgid);
  FORWARD_TO_OSD_SINGLETON(wait_for_pg_removal)

  static bool is_seastore_objectstore();

  /// Whether the OSD can merge any two of its PGs. SeaStore can only do it
  /// within one of its shards.
  bool can_merge_all_pgs() const {
    return store_shard_nums == 1 || !is_seastore_objectstore();
  }
  /// The same for a and b. True if one of them has no core yet.
  bool can_merge_pgs(spg_t a, spg_t b) const {
    return can_merge_all_pgs() ||
      !pg_to_shard_mapping.in_different_stores(a, b);
  }
  /// Asks the monitor to stop merging PGs in the pool of source_pgid
  seastar::future<> send_stop_pool_merge(pg_t source_pgid);

  FORWARD_TO_OSD_SINGLETON(set_ready_to_merge_source)
  FORWARD_TO_OSD_SINGLETON(set_ready_to_merge_target)
  FORWARD_TO_OSD_SINGLETON(set_not_ready_to_merge_source)
  FORWARD_TO_OSD_SINGLETON(set_not_ready_to_merge_target)
  FORWARD_TO_OSD_SINGLETON(clear_ready_to_merge)
  FORWARD_TO_OSD_SINGLETON(send_ready_to_merge)
  FORWARD_TO_OSD_SINGLETON(clear_sent_ready_to_merge)
  FORWARD_TO_OSD_SINGLETON(prune_sent_ready_to_merge)
  FORWARD_TO_OSD_SINGLETON(prune_pg_created)
  FORWARD_TO_OSD_SINGLETON(send_reports_again)

  FORWARD_TO_OSD_SINGLETON(get_pool_info)
  FORWARD(get_throttle, get_throttle, local_state.throttler)

  FORWARD_TO_OSD_SINGLETON(build_incremental_map_msg)
  FORWARD_TO_OSD_SINGLETON(send_incremental_map)
  FORWARD_TO_OSD_SINGLETON(send_incremental_map_to_osd)

  FORWARD_TO_OSD_SINGLETON(osdmap_subscribe)
  QUEUE_FOR_OSD_SINGLETON(queue_want_pg_temp)
  QUEUE_FOR_OSD_SINGLETON(remove_want_pg_temp)
  FORWARD_TO_OSD_SINGLETON(requeue_pg_temp)
  QUEUE_FOR_OSD_SINGLETON(send_pg_created)
  QUEUE_FOR_OSD_SINGLETON(send_alive)
  QUEUE_FOR_OSD_SINGLETON(send_pg_temp)
  QUEUE_FOR_OSD_SINGLETON(send_pg_migrated_pool)
  FORWARD_TO_OSD_SINGLETON(get_osd_stat)
  FORWARD_TO_OSD_SINGLETON(update_osd_stat)
  FORWARD_TO_OSD_SINGLETON(inc_osd_stat_repaired)
  FORWARD_TO_LOCAL_CONST(get_mnow)
  FORWARD_TO_LOCAL(get_hb_stamps)
  /// Tell the other cores what this one knows about the clock of the peer
  seastar::future<> share_hb_stamps(int peer);
  FORWARD_TO_LOCAL(update_shard_superblock)
  FORWARD_TO_LOCAL(get_osdmap_tlb)
  FORWARD_TO_LOCAL_CONST(get_stored_osdmap_epochs)
  FORWARD_TO_LOCAL(track_pg_change)

  FORWARD(pg_created, pg_created, local_state.pg_map)
  FORWARD(
    pg_creation_canceled, pg_creation_canceled, local_state.pg_map)

  FORWARD_TO_OSD_SINGLETON_TARGET(
    snap_dump_reservations,
    snap_reserver.dump)

  bool throttle_available(
    crimson::osd::scheduler::throttle_level_t level) const {
    return local_state.throttler.available(level);
  }

  auto is_recovery_active() {
    LOG_PREFIX(ShardServices::is_recovery_active);
    SUBDEBUG(osd, "sending to singleton");
    if (crimson::common::local_conf()->osd_debug_pretend_recovery_active) {
      return seastar::make_ready_future<bool>(true);
    }
    return with_singleton(
      [FNAME](auto &singleton) {
      SUBDEBUG(osd, "on singleton");
      return singleton.local_reserver.has_reservation() || singleton.remote_reserver.has_reservation();
    });
  }
  auto local_update_priority(
    singleton_orderer_t &orderer,
    spg_t pgid, unsigned newprio) {
    LOG_PREFIX(ShardServices::local_update_priority);
    SUBDEBUG(osd, "sending to singleton pgid {} newprio {}", pgid, newprio);
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid, newprio](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {} newprio {}", pgid, newprio);
	return singleton.local_reserver.update_priority(pgid, newprio);
      });
  }
  auto local_cancel_reservation(
    singleton_orderer_t &orderer,
    spg_t pgid) {
    LOG_PREFIX(ShardServices::local_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", pgid);
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {}", pgid);
	return singleton.local_reserver.cancel_reservation(pgid);
      });
  }
  FORWARD_TO_OSD_SINGLETON_TARGET(
    local_dump_reservations,
    local_reserver.dump)

  auto remote_update_priority(
    singleton_orderer_t &orderer,
    spg_t pgid, unsigned newprio) {
    LOG_PREFIX(ShardServices::remote_update_priority);
    SUBDEBUG(osd, "sending to singleton pgid {} newprio {}", pgid, newprio);
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid, newprio](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {} newprio {}", pgid, newprio);
	return singleton.remote_reserver.update_priority(pgid, newprio);
      });
  }
  auto remote_cancel_reservation(
    singleton_orderer_t &orderer,
    spg_t pgid) {
    LOG_PREFIX(ShardServices::remote_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", pgid);
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {}", pgid);
	return singleton.remote_reserver.cancel_reservation(pgid);
      });
  }
  FORWARD_TO_OSD_SINGLETON_TARGET(
    remote_dump_reservations,
    remote_reserver.dump)

  Context *invoke_context_on_core(core_id_t core, Context *c) {
    if (!c) return nullptr;
    return new LambdaContext([core, c](int code) {
      std::ignore = seastar::smp::submit_to(
	core,
	[c, code] {
	  c->complete(code);
	});
    });
  }
  void local_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::local_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    return schedule_for_singleton(
      orderer,
      [FNAME, item, prio](
	OSDSingletonState &singleton,
	Context *wrapped_on_reserved, Context *wrapped_on_preempt) {
	SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
	return singleton.local_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio,
	  wrapped_on_preempt);
      },
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }
  void remote_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::remote_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    return schedule_for_singleton(
      orderer,
      [FNAME, item, prio](
	OSDSingletonState &singleton,
	Context *wrapped_on_reserved, Context *wrapped_on_preempt) {
	SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
	return singleton.remote_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio,
	  wrapped_on_preempt);
      },
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }
  void snap_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio) {
    return schedule_for_singleton(
      orderer,
      [item, prio](OSDSingletonState &singleton,
		   Context *wrapped_on_reserved) {
	return singleton.snap_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio);
      },
      invoke_context_on_core(seastar::this_shard_id(), on_reserved));
  }

  seastar::future<> scrub_local_request_reservation(
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::scrub_local_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    return with_singleton(
      [FNAME, item, prio](
        OSDSingletonState &singleton,
        Context *wrapped_on_reserved,
        Context *wrapped_on_preempt) {
        SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
        singleton.scrub_reserver.request_reservation(
          item,
          wrapped_on_reserved,
          prio,
          wrapped_on_preempt);
        return seastar::now();
      },
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }

  seastar::future<bool> scrub_local_request_reservation_or_fail(spg_t item) {
    LOG_PREFIX(ShardServices::scrub_local_request_reservation_or_fail);
    SUBDEBUG(osd, "sending to singleton pgid {}", item);
    return with_singleton(
      [FNAME, item](OSDSingletonState &singleton) {
        SUBDEBUG(osd, "on singleton pgid {}", item);
        return seastar::make_ready_future<bool>(
          singleton.scrub_reserver.request_reservation_or_fail(item));
      });
  }

  seastar::future<> scrub_local_cancel_reservation(spg_t item) {
    LOG_PREFIX(ShardServices::scrub_local_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", item);
    return with_singleton(
      [FNAME, item](OSDSingletonState &singleton) {
        SUBDEBUG(osd, "on singleton pgid {}", item);
        singleton.scrub_reserver.cancel_reservation(item);
        return seastar::now();
      });
  }

private:
  /// Writes the new pg to the store and takes it from startmap to the map of
  /// epoch to
  seastar::future<> start_new_pg(
    Ref<PG> pg,
    cached_map_t startmap,
    const pg_history_t &history,
    const PastIntervals &past_intervals,
    epoch_t to);

#undef FORWARD_CONST
#undef FORWARD
#undef FORWARD_TO_OSD_SINGLETON
#undef FORWARD_TO_LOCAL
#undef FORWARD_TO_LOCAL_CONST
};
} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::OSDSingletonState::pg_temp_t> : fmt::ostream_formatter {};
#endif
