// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <utility>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/shard_services.h"

#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGScan.h"
#include "osd/OSDMap.h"
#include "osd/recovery_types.h"
#include "osd/osd_types.h"

namespace crimson::osd {
class PG;

class PGRecovery;

class RecoveryBackend {
public:
  class WaitForObjectRecovery;
public:
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  RecoveryBackend(crimson::osd::PG& pg,
		  crimson::osd::ShardServices& shard_services,
		  crimson::os::CollectionRef coll,
      store_index_t store_index,
		  PGBackend* backend)
    : pg{pg},
      shard_services{shard_services},
      store(shard_services.get_store(store_index)),
      coll{coll},
      backend{backend} {}
  virtual ~RecoveryBackend() {}

  static std::unique_ptr<RecoveryBackend> create(
    const pg_pool_t& pool,
    crimson::osd::PG& pg,
    crimson::osd::ShardServices& shard_services,
    crimson::os::CollectionRef coll,
    PGBackend* backend);

  std::pair<WaitForObjectRecovery&, bool> add_recovering(const hobject_t& soid) {
    auto [it, added] = recovering.emplace(soid, new WaitForObjectRecovery(pg));
    assert(it->second);
    return {*(it->second), added};
  }
  seastar::future<> add_unfound(const hobject_t &soid) {
    auto [it, added] = unfound.emplace(soid, seastar::shared_promise());
    return it->second.get_shared_future();
  }
  void found_and_remove(const hobject_t &soid) {
    auto it = unfound.find(soid);
    if (it != unfound.end()) {
      auto &found_promise = it->second;
      found_promise.set_value();
      unfound.erase(it);
    }
    outdated_copies.erase(soid);
  }
  WaitForObjectRecovery& get_recovering(const hobject_t& soid) {
    assert(is_recovering(soid));
    return *(recovering.at(soid));
  }
  void remove_recovering(const hobject_t& soid) {
    recovering.erase(soid);
  }
  bool is_recovering(const hobject_t& soid) const {
    return recovering.count(soid) != 0;
  }
  uint64_t total_recovering() const {
    return recovering.size();
  }

  virtual interruptible_future<> handle_recovery_op(
    Ref<MOSDFastDispatchOp> m,
    crimson::net::ConnectionXcoreRef conn);

  virtual interruptible_future<> recover_object(
    const hobject_t& soid,
    eversion_t need) = 0;

  interruptible_future<> recover_delete(
    const hobject_t& soid,
    eversion_t need);
  interruptible_future<> push_delete(
    const hobject_t& soid,
    eversion_t need);
  /// True if soid should exist, going by the log. Use it for an object that
  /// the primary does not have although it is not in its missing set.
  bool is_lost_on_primary(const hobject_t& soid) const;
  /// Ends the recovery of an object that a client has deleted since the
  /// recovery was queued. Call it with the object locked, so that no client
  /// creates it again in the meantime.
  interruptible_future<> recover_deleted_by_client(
    hobject_t soid,
    eversion_t need);

  /// The version that soid should have, for when the primary cannot tell from
  /// its own copy. std::nullopt if neither the missing sets nor the PG log
  /// know the object.
  std::optional<eversion_t> get_known_version(const hobject_t& soid) const;

  interruptible_future<PrimaryBackfillInterval> scan_for_backfill_primary(
    const hobject_t from,
    std::int64_t min,
    std::int64_t max,
    const std::set<pg_shard_t> &backfill_targets);

  interruptible_future<ReplicaBackfillInterval> scan_for_backfill_replica(
    const hobject_t from,
    std::int64_t min,
    std::int64_t max);

  enum interrupt_cause_t : uint8_t {
    INTERVAL_CHANGE,
    MAX
  };
  void on_peering_interval_change(ceph::os::Transaction& t) {
    clean_up(t, interrupt_cause_t::INTERVAL_CHANGE);
  }

  seastar::future<> stop() {
    for (auto& [soid, recovery_waiter] : recovering) {
      recovery_waiter->stop();
      // release now: obc_loader and obc_registry are destroyed before this
      // backend, so nothing may drop a lock or an obc after that. A blocked
      // op can hold recovery_waiter, so forgetting that is not enough.
      recovery_waiter->drop_clone_locks();
      recovery_waiter->pull_info.reset();
      recovery_waiter->pushing.clear();
      recovery_waiter->obc.reset();
    }
    recovering.clear();
    replica_push_targets.clear();
    for (auto& [soid, promise] : std::exchange(unfound, {})) {
      promise.set_exception(
	crimson::common::system_shutdown_exception());
    }
    drop_recovery_ops();
    end_name_lookups();
    return on_stop();
  }

  /// Called with each new osdmap: start over the recoveries that read from
  /// an OSD which is down now
  virtual void check_recovery_sources(const OSDMapRef& newmap);

  /// For the objects that are unfound because their copies are outdated: use
  /// the newest of these if no OSD that we have not asked can have a later
  /// one, see outdated_copies.
  ///
  /// @returns true if there is something to recover now
  bool take_outdated_copies();

  using incoming_pushes_t = std::multimap<hobject_t, seastar::shared_promise<>>;
  /// Keeps the objects of a push in incoming_pushes until the push is done.
  /// Create it when the replica gets the push, in the stage process.
  class incoming_push_t {
    incoming_pushes_t& all;
    std::vector<incoming_pushes_t::iterator> mine;
  public:
    incoming_push_t(RecoveryBackend& backend, const MOSDPGPush& m);
    incoming_push_t(const incoming_push_t&) = delete;
    incoming_push_t& operator=(const incoming_push_t&) = delete;
    ~incoming_push_t();
  };

  /// Remove what the primary does not have, called in the stage process.
  /// Resolves when all of that is submitted, with the future of the commits.
  interruptible_future<std::tuple<seastar::future<>>> handle_backfill_remove(
    MOSDPGBackfillRemove& m);

  /// Whether the primary has soid, but has listed it under a wrong name since
  /// the key was lost here. The backfill then takes the copy of a target for an
  /// object that does not exist any more, and must not remove it.
  bool is_listed_without_key(const hobject_t& soid) const;
  /// The object is deleted here, so the backfill can remove it from the targets
  void on_delete_logged(const hobject_t& soid);
protected:
  crimson::osd::PG& pg;
  crimson::osd::ShardServices& shard_services;
  crimson::os::BackendStore store;
  crimson::os::CollectionRef coll;
  PGBackend* backend;

  struct pull_info_t {
    pg_shard_t from;
    hobject_t soid;
    ObjectRecoveryProgress recovery_progress;
    ObjectRecoveryInfo recovery_info;
    crimson::osd::ObjectContextRef head_ctx;
    crimson::osd::ObjectContextRef obc;
    object_stat_sum_t stat;
    // locks on neighbor clones used as clone-overlap sources
    std::vector<ObjectContextLoader::Manager> clone_locks;
    /// An answer is being applied, which uses this struct. It is replaced when
    /// the pull is repeated, so do not repeat the pull now. Stays set once the
    /// last answer has been applied.
    bool applying = false;
    /// the source went down while its answer was being applied
    bool source_lost = false;
    bool is_complete() const {
      return recovery_progress.is_complete(recovery_info);
    }
  };

  struct push_info_t {
    ObjectRecoveryProgress recovery_progress;
    ObjectRecoveryInfo recovery_info;
    crimson::osd::ObjectContextRef obc;
    object_stat_sum_t stat;
    // locks on neighbor clones used as clone-overlap sources
    std::vector<ObjectContextLoader::Manager> clone_locks;
  };

public:
  class WaitForObjectRecovery :
    public boost::intrusive_ref_counter<
      WaitForObjectRecovery, boost::thread_unsafe_counter>,
    public crimson::BlockerT<WaitForObjectRecovery> {
      crimson::osd::PG &pg;
    std::optional<seastar::shared_promise<>> readable, recovered;
    std::optional<seastar::shared_promise<bool>> pulled;
    std::map<pg_shard_t, seastar::shared_promise<>> pushes;
  public:
    static constexpr const char* type_name = "WaitForObjectRecovery";

    WaitForObjectRecovery(crimson::osd::PG &pg) : pg(pg) {}

    crimson::osd::ObjectContextRef obc;
    std::optional<pull_info_t> pull_info;
    std::map<pg_shard_t, push_info_t> pushing;

    // Release the clone-overlap locks now. The Manager dtors would
    // also release them, but only once every intrusive_ptr ref to this
    // waiter (e.g. a blocked op) drops, which callers here can't rely on.
    void drop_clone_locks() {
      for (auto& [shard, push_info] : pushing) {
        push_info.clone_locks.clear();
      }
      if (pull_info) {
        pull_info->clone_locks.clear();
      }
    }

    seastar::future<> wait_for_readable() {
      if (!readable) {
	readable = seastar::shared_promise<>();
      }
      return readable->get_shared_future();
    }
    seastar::future<> wait_for_pushes(pg_shard_t shard) {
      return pushes[shard].get_shared_future();
    }
    seastar::future<> wait_for_recovered() {
      if (!recovered) {
	recovered = seastar::shared_promise<>();
      }
      return recovered->get_shared_future();
    }
    template <typename T, typename F>
    auto wait_track_blocking(T &trigger, F &&fut) {
      WaitForObjectRecoveryRef ref = this;
      return track_blocking(
	trigger,
	std::forward<F>(fut)
      ).finally([ref] {});
    }
    template <typename T>
    seastar::future<> wait_for_recovered(T &trigger) {
      WaitForObjectRecoveryRef ref = this;
      if (!recovered) {
	recovered = seastar::shared_promise<>();
      }
      return wait_track_blocking(trigger, recovered->get_shared_future());
    }
    /// true if the object has been pulled, false if the pull is to be
    /// repeated
    seastar::future<bool> wait_for_pull() {
      if (!pulled) {
	pulled = seastar::shared_promise<bool>();
      }
      return pulled->get_shared_future();
    }
    void set_readable() {
      if (readable) {
	readable->set_value();
	readable.reset();
      }
    }
    void set_recovered() {
      if (recovered) {
	recovered->set_value();
	recovered.reset();
      }
    }
    void set_pushed(pg_shard_t shard) {
      auto it = pushes.find(shard);
      ceph_assert(it != pushes.end());
      it->second.set_value();
      pushes.erase(it);
    }
    void set_pulled() {
      if (pulled) {
	pulled->set_value(true);
	pulled.reset();
      }
    }
    void repeat_pull() {
      ceph_assert(pulled);
      pulled->set_value(false);
      // Drop the promise so the retry's wait_for_pull() creates a fresh one.
      pulled.reset();
    }
    bool is_pulling() const {
      return (bool)pulled;
    }
    void set_push_failed(pg_shard_t shard, std::exception_ptr e) {
      auto it = pushes.find(shard);
      if (it != pushes.end()) {
	auto &push_promise = it->second;
	push_promise.set_exception(e);
	pushes.erase(it);
      }
    }
    void interrupt(interrupt_cause_t why);
    void stop();
    void dump_detail(Formatter* f) const {
    }
  };
  using RecoveryBlockingEvent =
    crimson::AggregateBlockingEvent<WaitForObjectRecovery::BlockingEvent>;
  using WaitForObjectRecoveryRef = boost::intrusive_ptr<WaitForObjectRecovery>;
protected:
  std::map<hobject_t, WaitForObjectRecoveryRef> recovering;
  std::map<hobject_t, seastar::shared_promise<>> unfound;

  /**
   * outdated_copies
   *
   * The copies that a pull has turned down because they have an older version
   * than the last known one, and what version they have. The OSDs count as
   * missing the object, or we would pull it from them again.
   */
  std::map<hobject_t, std::map<pg_shard_t, eversion_t>> outdated_copies;

  /// The pushes that this replica has got, but not finished. The objects are
  /// without their locator key, see handle_backfill_remove().
  incoming_pushes_t incoming_pushes;

  struct name_lookup_t {
    std::set<pg_shard_t> waiting_for;
    /// what the shards have: the name without the key, and with it
    std::map<hobject_t, hobject_t> names;
    seastar::shared_promise<> answered;
  };
  /// by the begin of the scan that asks for the names, see get_right_name()
  std::map<hobject_t, seastar::lw_shared_ptr<name_lookup_t>> name_lookups;
  void end_name_lookups();
  /// The objects that have lost their key here: the name without the key, and
  /// the one under which the last scan of the primary has listed the object.
  /// Both are the same if that scan did not find the right one.
  std::map<hobject_t, hobject_t> listed_names;

  friend PGRecovery;
  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version) const;

  void add_temp_obj(const hobject_t &oid);
  void clear_temp_obj(const hobject_t &oid);
  template <typename Func>
  void for_each_temp_obj(Func &&f) {
    backend->for_each_temp_obj(std::forward<Func>(f));
  }
  void clear_temp_objs() {
    backend->clear_temp_objs();
  }

  void clean_up(ceph::os::Transaction& t, interrupt_cause_t why);
  virtual seastar::future<> on_stop() = 0;
  /// Drop what the backend keeps about recoveries besides `recovering`
  virtual void drop_recovery_ops() {}

  /**
   * replica_push_targets
   *
   * Holds what the first message of a push says about the object, until the
   * last one is there, see ReplicatedRecoveryBackend::handle_push
   */
  std::map<hobject_t, crimson::osd::ObjectContextLoader::push_data_t>
    replica_push_targets;

  /// The primary could not load soid, or the head of the clone soid: mark it
  /// as missing on the primary and end the attempt to recover soid
  void on_load_failure(
    const hobject_t& soid,
    eversion_t need);

  /// Submit txn, which writes (or removes) an object that this OSD misses,
  /// together with the change of the missing set, and wait for the commit
  interruptible_future<> on_local_recover_persist(
    hobject_t soid,
    const ObjectRecoveryInfo& recovery_info,
    bool is_delete,
    ceph::os::Transaction&& txn,
    epoch_t epoch_to_freeze,
    bool is_repair);

  /// The size of the copy of soid that this OSD has. 0 if there is none, or
  /// if the store cannot tell.
  interruptible_future<int64_t> get_stored_size(hobject_t soid);
private:
  struct listed_object_t {
    bool exists = true;
    /// not set if the object has no info, or one that does not decode
    std::optional<object_info_t> oi;
  };
  /// Reads the info of an object that a backfill scan has listed
  interruptible_future<listed_object_t> read_listed_object(hobject_t soid);
  /// The name of an object that the primary has listed as soid. If the object
  /// info is damaged, SeaStore lists an object without its locator key. Then
  /// this asks the other shards for the key, and returns soid if none knows it.
  interruptible_future<hobject_t> get_right_name(hobject_t soid);
  void handle_name_lookup_reply(MOSDPGScan& m);
  /// Whether this OSD has the object, but a scan lists it without its key:
  /// SeaStore only has a locator key in the object info, and that can be
  /// damaged here.
  interruptible_future<bool> has_another_name(hobject_t soid);

  interruptible_future<> local_recover_delete(
    hobject_t soid,
    eversion_t need,
    epoch_t epoch_frozen);
  interruptible_future<> handle_recovery_delete(
    Ref<MOSDPGRecoveryDelete> m);
  interruptible_future<> handle_recovery_delete_reply(
    Ref<MOSDPGRecoveryDeleteReply> m);

  void handle_backfill_finish(
    MOSDPGBackfill& m,
    crimson::net::ConnectionXcoreRef conn);
  interruptible_future<> handle_backfill_progress(
    MOSDPGBackfill& m);
  interruptible_future<> handle_backfill_finish_ack(
    MOSDPGBackfill& m);
  interruptible_future<> handle_backfill(
    MOSDPGBackfill& m,
    crimson::net::ConnectionXcoreRef conn);

  interruptible_future<> handle_scan_get_digest(
    MOSDPGScan& m,
    crimson::net::ConnectionXcoreRef conn);
  interruptible_future<> handle_scan_digest(
    MOSDPGScan& m);
  interruptible_future<> handle_scan(
    MOSDPGScan& m,
    crimson::net::ConnectionXcoreRef conn);
};

}
