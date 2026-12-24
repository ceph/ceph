// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "crimson/osd/backfill_state.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg_recovery_listener.h"
#include "crimson/osd/scheduler/scheduler.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/recovery_backend.h"

#include "osd/object_state.h"

class MOSDPGBackfillRemove;

namespace crimson::osd {
class UrgentRecovery;
class PglogBasedRecovery;
class PGBackend;

class PGRecovery : public crimson::osd::BackfillState::BackfillListener {
public:
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  template <typename T = void>
  using interruptible_future = RecoveryBackend::interruptible_future<T>;
  PGRecovery(PGRecoveryListener* pg) : pg(pg) {}
  virtual ~PGRecovery() {}
  void start_pglogbased_recovery();

  interruptible_future<seastar::stop_iteration> start_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    crimson::osd::PglogBasedRecovery &recover_op,
    size_t max_to_start);
  void on_activate_complete();
  /// There is a new osdmap: its flags may stop or resume recovery and backfill
  void on_active_actmap();
  /// Call this before the log of the primary is trimmed up to trim_to
  void on_log_trim(const eversion_t& trim_to) {
    if (backfill_state) {
      backfill_state->on_log_trim(trim_to);
    }
  }
  void on_backfill_reserved();
  void on_pool_migration_source_suspended();
  void on_pool_migration_source_reserved();
  void on_pool_migration_target_suspended(bool toofull);
  void on_pool_migration_target_reserved();
  void dispatch_backfill_event(
    boost::intrusive_ptr<const boost::statechart::event_base> evt);
  void backfill_target_finished() {
    if (backfill_state) {
      backfill_state->backfill_target_done();
    }
  }

  seastar::future<> stop() { return seastar::now(); }
  void on_pg_clean();
  void enqueue_push(
    const hobject_t& obj,
    const eversion_t& v,
    const std::vector<pg_shard_t> &peers) final;
  void cancel_backfill();  // called from PG::on_change()
private:
  PGRecoveryListener* pg;
  /// The operator has stopped log recovery with an osdmap flag
  bool is_recovery_on_hold() const;
  /// The same for backfill, which has two more flags
  bool is_backfill_on_hold() const;
  size_t start_primary_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    size_t max_to_start,
    std::vector<interruptible_future<>> *out);
  size_t start_replica_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    size_t max_to_start,
    std::vector<interruptible_future<>> *out);

  std::vector<pg_shard_t> get_replica_recovery_order() const {
    return pg->get_replica_recovery_order();
  }
  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version);
  RecoveryBackend::interruptible_future<> recover_missing(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    const hobject_t &soid,
    eversion_t need,
    bool with_throttle);
  RecoveryBackend::interruptible_future<> prep_object_replica_deletes(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
    const hobject_t& soid,
    eversion_t need);
  RecoveryBackend::interruptible_future<> prep_object_replica_pushes(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
    const hobject_t& soid,
    eversion_t need);

  /**
   * Set the snaps that the snap mapper has for soid, which this OSD recovers
   * or, if is_delete, removes
   *
   * Only for clones. Needs a seastar::thread, as the snap mapper reads the
   * store. It does so before it changes its cache, so nothing else runs
   * between that change and what the thread does next. Call
   * on_local_recover() and submit t then: an interval change writes the cache
   * to the store, also if t is never submitted.
   */
  void update_snap_mapper(
    const hobject_t& soid,
    const ObjectRecoveryInfo& recovery_info,
    bool is_delete,
    ceph::os::Transaction& t);
  /**
   * Take soid out of the missing set, in memory and in t
   *
   * Submit t before anything that can wait. t has the PG info as it is now:
   * a write that is submitted before t would lose its own. And the missing
   * set must not run ahead of the store if t is dropped.
   */
  void on_local_recover(
    const hobject_t& soid,
    const ObjectRecoveryInfo& recovery_info,
    bool is_delete,
    ceph::os::Transaction& t,
    bool is_repair = false);
  void on_global_recover (
    const hobject_t& soid,
    const object_stat_sum_t& stat_diff,
    bool is_delete);
  /// A client write has changed soid: count that on the backfill targets, too
  void apply_backfill_stats(
    const hobject_t& soid,
    const object_stat_sum_t& delta_stats);
  void on_failed_recover(
    const std::set<pg_shard_t>& from,
    const hobject_t& soid,
    const eversion_t& v);
  /**
   * End the current attempt to recover soid without success
   *
   * Everyone who waits for the recovery is woken up as after a success, and
   * has to look at the state of the object again. That happens in a later
   * task, so this can be called from the middle of the recovery code. It
   * does nothing if the attempt given is not the current one any more.
   */
  void abandon_recovery(
    const hobject_t& soid,
    const RecoveryBackend::WaitForObjectRecovery* attempt = nullptr);
  /// The shards `from` cannot provide soid: the recovery that read it failed
  void on_failed_pull(
    const std::set<pg_shard_t>& from,
    const hobject_t& soid,
    const eversion_t& v);
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info);
  void _committed_pushed_object(epoch_t epoch,
				eversion_t last_complete);
  friend class RecoveryBackend;
  friend class ReplicatedRecoveryBackend;
  friend class ECRecoveryBackend;
  friend class crimson::osd::UrgentRecovery;

  interruptible_future<OperationThrottler::ThrottleReleaser>
  get_backfill_throttle();

  interruptible_future<> recover_object_with_throttle(
    hobject_t soid,
    eversion_t need);
  interruptible_future<> recover_delete_with_throttle(
    hobject_t soid,
    eversion_t need);

  /// Push obj to the peers in backfill_pushes, and tell backfill_state when
  /// they have it
  interruptible_future<> push_for_backfill(hobject_t obj);

  interruptible_future<> do_request_primary_scan(hobject_t begin);
  interruptible_future<> do_request_replica_scan(
    pg_shard_t target,
    hobject_t begin,
    hobject_t end);

  interruptible_future<> recover_object(
    const hobject_t &soid,
    eversion_t need) {
    auto backend = pg->get_recovery_backend();
    assert(backend);
    return backend->recover_object(soid, need);
  }

  interruptible_future<> do_request_budget_retry();

  // backfill begin
  std::unique_ptr<crimson::osd::BackfillState> backfill_state;
  std::map<pg_shard_t,
           MURef<MOSDPGBackfillRemove>> backfill_drop_requests;
  std::map<pg_shard_t,
           OperationThrottler::ThrottleReleaser> replica_scan_throttle_releasers;
  std::optional<OperationThrottler::ThrottleReleaser> budget_retry_releaser;
  struct backfill_push_t {
    eversion_t version;
    std::set<pg_shard_t> peers;
    /// stopped at an unfound object, until backfill is resumed
    bool on_hold = false;
    /// what the object adds to the stats of a PG, once it has been pushed
    std::optional<object_stat_sum_t> stats;
  };
  /// the pushes that backfill_state waits for
  std::map<hobject_t, backfill_push_t> backfill_pushes;
  template <class EventT>
  void start_backfill_recovery(
    const EventT& evt);
  void backfill_suspended();
  void request_replica_scan(
    const pg_shard_t& target,
    const hobject_t& begin,
    const hobject_t& end) final;
  void request_primary_scan(
    const hobject_t& begin) final;
  bool enqueue_drop(
    const pg_shard_t& target,
    const hobject_t& obj,
    const eversion_t& v) final;
  void maybe_flush() final;
  void update_peers_last_backfill(
    const hobject_t& new_last_backfill) final;
  bool budget_available() const final;
  void request_budget_retry() final;

  template <typename T>
  void start_peering_event_operation_listener(T &&evt, float delay = 0);
  void backfilled() final;
  void request_backfill();
  void all_replicas_recovered();
  void reset_backfill_state();  // common reset logic

  friend crimson::osd::BackfillState::PGFacade;
  friend crimson::osd::PG;
  bool budget_retry_in_flight = false;
  // backfill end
};

}
