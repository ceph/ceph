// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string_view>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/shared_mutex.hh>

#include <fmt/ostream.h>

#include "common/dout.h"
#include "common/ostream_temp.h"
#include "include/interval_set.h"
#include "crimson/net/Fwd.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDOpReply.h"
#include "os/Transaction.h"
#include "osd/ECCommon.h"
#include "osd/osd_types.h"
#include "osd/osd_types_fmt.h"
#include "osd/purged_snaps.h"
#include "crimson/osd/object_context.h"
#include "osd/PeeringState.h"
#include "osd/PGLogRollback.h"
#include "osd/SnapMapper.h"
#include "osd/DynamicPerfStats.h"

#include "crimson/common/interruptible_future.h"
#include "crimson/common/gated.h"
#include "crimson/common/log.h"
#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/backfill_state.h"
#include "crimson/osd/cluster_log.h"
#include "crimson/osd/interruptible_lock.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/logmissing_request.h"
#include "crimson/osd/osd_operations/logmissing_request_reply.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/replicated_request.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/pg_activation_blocker.h"
#include "crimson/osd/pg_recovery.h"
#include "crimson/osd/pg_recovery_listener.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/scrub/pg_scrubber.h"
#include "crimson/osd/send_in_order.h"

class MQuery;
class OSDMap;
class PGPeeringEvent;
class osd_op_params_t;

namespace recovery {
  class Context;
}

namespace crimson::net {
  class Messenger;
}

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
class PG;
}

// declared ahead of the class so the consteval {fmt} check can see it from
// PG's own inline logging methods (which format *this) above the class.
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PG> : fmt::ostream_formatter {};
#endif

namespace crimson::osd {
class OpsExecuter;
class SnapTrimEvent;
class PglogBasedRecovery;
class PGBackend;
class ECBackend;
class ReplicatedBackend;

class PG
: public boost::intrusive_ref_counter<PG, boost::thread_unsafe_counter>,
  public PGRecoveryListener,
  public ECListener,
  PeeringState::PeeringListener,
  DoutPrefixProvider
{
  using ec_profile_t = std::map<std::string,std::string>;
  using cached_map_t = OSDMapService::cached_map_t;

  CommonPGPipeline request_pg_pipeline;
  PGRepopPipeline repop_pipeline;
  PGPeeringPipeline peering_request_pg_pipeline;

  ClientRequest::Orderer client_request_orderer;

  spg_t pgid;
  pg_shard_t pg_whoami;
  crimson::os::CollectionRef coll_ref;
  store_index_t store_index;
  ghobject_t pgmeta_oid;

  seastar::timer<seastar::lowres_clock> check_readable_timer;
  seastar::timer<seastar::lowres_clock> renew_lease_timer;

public:
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;

  PG(spg_t pgid,
     pg_shard_t pg_shard,
     store_index_t store_index,
     crimson::os::CollectionRef coll_ref,
     pg_pool_t&& pool,
     std::string&& name,
     cached_map_t osdmap,
     ShardServices &shard_services,
     ec_profile_t profile);

  ~PG();

  // ECListener begins
  const OSDMapRef& pgb_get_osdmap() const override final {
    return peering_state.get_osdmap();
  }
  epoch_t pgb_get_osdmap_epoch() const override final {
    return get_osdmap_epoch();
  }
  void cancel_pull(const hobject_t &soid) override {
    get_recovery_handler()->abandon_recovery(soid);
  }
  const std::set<pg_shard_t> &get_acting_shards() const override {
    return get_actingset();
  }
  const std::set<pg_shard_t> &get_backfill_shards() const override {
    return peering_state.get_backfill_targets();
  }
  const std::map<pg_shard_t, pg_info_t> &get_shard_info() const override {
    return peering_state.get_peer_info();
  }
  const pg_info_t &get_shard_info(pg_shard_t peer) const override {
    if (peer == get_primary()) {
      return get_info();
    } else {
      std::map<pg_shard_t, pg_info_t>::const_iterator i =
        get_shard_info().find(peer);
      ceph_assert(i != get_shard_info().end());
      return i->second;
    }
  }
  ceph_tid_t get_tid() override final {
    return shard_services.get_tid();
  }
  pg_shard_t whoami_shard() const override {
    return get_pg_whoami();
  }
  void send_message_osd_cluster(std::vector<std::pair<int, Message*>>& messages,
				epoch_t from_epoch) override final {
    // ECCommon sends an op's sub-writes as one batch; the whole batch must go
    // out before the next op's, see send_all_in_order()
    send_all_in_order(messages, [this, from_epoch](int osd_id, Message* msg) {
      return shard_services.send_to_osd(osd_id, MessageURef{msg}, from_epoch);
    });
  }
  void send_message_osd_cluster(
    int osd, MOSDPGPush* msg, epoch_t from_epoch) override;
  std::ostream& gen_dbg_prefix(std::ostream& out) const override final {
    return gen_prefix(out);
  }
  const pg_pool_t &get_pool() const override {
    return peering_state.get_pgpool().info;
  }
  const std::set<pg_shard_t> &get_acting_recovery_backfill_shards() const override {
    return get_acting_recovery_backfill();
  }

  spg_t primary_spg_t() const override {
    return spg_t(get_info().pgid.pgid, get_primary().shard);
  }
  const PGLog &get_log() const override {
    return peering_state.get_pg_log();
  }
  void add_temp_obj(const hobject_t &oid) override {
    get_backend().add_temp_obj(oid);
  }
  void clear_temp_obj(const hobject_t &oid) override {
    get_backend().clear_temp_obj(oid);
  }

  void on_local_recover(
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info,
    ObjectContextRef obc,
    bool is_delete,
    ceph::os::Transaction *t
    ) final;
  void on_global_recover(
    const hobject_t &oid,
    const object_stat_sum_t &stat_diff,
    bool is_delete
    ) final {
    get_recovery_handler()->on_global_recover(
      oid, stat_diff, is_delete);
  }
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info) final {
    get_recovery_handler()->on_peer_recover(peer, oid, recovery_info);
  }
  void on_failed_pull(
    const std::set<pg_shard_t> &from,
    const hobject_t &soid,
    const eversion_t &v
    ) final {
    get_recovery_handler()->on_failed_pull(from, soid, v);
  }

  bool pg_is_repair() const override {
    return get_peering_state().is_repair();
  }

  bool check_failsafe_full() final;

  // nullopt when this PG's data lives on another reactor.
  std::optional<bool> resident_store_full() const {
    return shard_services.resident_storage_full(get_store_index());
  }
  // May submit to the reactor that owns the store.
  seastar::future<bool> is_store_full() const {
    return shard_services.is_storage_full(get_store_index());
  }
  /// Whether this OSD is too full to be a backfill target. The OSD reports
  /// that to the monitor (see OSD::send_full_update()), and every shard finds
  /// it in the osdmap.
  bool is_backfill_full() const {
    return get_osdmap()->get_state(pg_whoami.osd) &
      (CEPH_OSD_BACKFILLFULL | CEPH_OSD_FULL);
  }

  epoch_t get_last_peering_reset_epoch() const final {
    return get_last_peering_reset();
  }

  pg_shard_t primary_shard() const final {
    return get_primary();
  }
  bool pgb_is_primary() const final {
    return is_primary();
  }

  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version) final {
    return get_recovery_handler()->get_temp_recovery_object(target, version);
  }
  void inc_osd_stat_repaired() final {
    std::ignore = shard_services.inc_osd_stat_repaired();
  }
  // ECListener ends

  const pg_shard_t& get_pg_whoami() const final {
    return pg_whoami;
  }

  const spg_t& get_pgid() const final {
    return pgid;
  }

  unsigned get_store_index() const {
    return store_index;
  }
  PGBackend& get_backend() {
    return *backend;
  }
  const PGBackend& get_backend() const {
    return *backend;
  }
  // EpochSource
  epoch_t get_osdmap_epoch() const final {
    return peering_state.get_osdmap_epoch();
  }

  eversion_t get_pg_trim_to() const {
    return peering_state.get_pg_trim_to();
  }

  eversion_t get_pg_committed_to() const {
    return peering_state.get_pg_committed_to();
  }

  const pg_info_t& get_info() const final {
    return peering_state.get_info();
  }

  const auto& get_pgpool() const {
    return peering_state.get_pgpool();
  }

  // DoutPrefixProvider
  std::ostream& gen_prefix(std::ostream& out) const final {
    return out << *this;
  }
  crimson::common::CephContext *get_cct() const final {
    return shard_services.get_cct();
  }
  unsigned get_subsys() const final {
    return ceph_subsys_osd;
  }

  crimson::os::CollectionRef get_collection_ref() {
    return coll_ref;
  }

  // PeeringListener
  void prepare_write(
    pg_info_t &info,
    pg_info_t &last_written_info,
    PastIntervals &past_intervals,
    PGLog &pglog,
    bool dirty_info,
    bool dirty_big_info,
    bool need_write_epoch,
    ceph::os::Transaction &t) final;

  uint64_t get_snap_trimq_size() const final {
    return std::size(snap_trimq);
  }

  /**
   * complete_rctx
   *
   * complete_rctx is responsible for submitting writes and messages
   * resulting from processing a PeeringState event as well as resolving
   * any asyncronous actions initiated by the PeeringState::Listener
   * callbacks below.  The caller is responsible for calling complete_rctx
   * and waiting for the future to resolve before exiting the
   * PGPeeringPipeline::process stage (see osd_operations/peering_event.h).
   *
   * orderer below ensures that operations submitted on the OSD-wide
   * OSDSingleton instance are completed in the order initiated.  This is
   * specifically important for operations on the local and remote async
   * reserver instances, as well as setting and clearing pg_temp mapping
   * requests.
   */
  ShardServices::singleton_orderer_t orderer;
  seastar::future<> complete_rctx(PeeringCtx &&rctx) {
    shard_services.send_pg_temp(orderer);
    if (get_need_up_thru()) {
      shard_services.send_alive(orderer, get_same_interval_since());
    }

    ShardServices::singleton_orderer_t o;
    std::swap(o, orderer);
    return seastar::when_all(
      shard_services.dispatch_context(
        store_index,
	get_collection_ref(),
	std::move(rctx)),
      shard_services.run_orderer(std::move(o))
    ).then([](auto) {});
  }

  void send_cluster_message(
    int osd, MessageURef m,
    epoch_t epoch, bool share_map_update=false) final {
    LOG_PREFIX(PG::send_cluster_message);
    SUBDEBUGDPP(
      osd, "message {} to {} share_map_update {}",
      *this, *m, osd, share_map_update);
    /* We don't bother to queue this one in the orderer because capturing the
     * message ref in std::function is problematic as it isn't copyable.  This
     * is solvable, but it's not quite worth the effort at the moment as we
     * aren't worried about ordering of message send events except between
     * messages to the same target within an interval, which doesn't really
     * happen while processing a single event.  It'll probably be worth
     * generalizing the orderer structure to fix this in the future, probably
     * by using std::move_only_function once widely available. */
    std::ignore = shard_services.send_to_osd(osd, std::move(m), epoch);
  }

  void send_pg_created(pg_t pgid) final {
    LOG_PREFIX(PG::send_pg_created);
    SUBDEBUGDPP(osd, "pgid {}", *this, pgid);
    shard_services.send_pg_created(orderer, pgid);
  }

  bool try_flush_or_schedule_async() final;

  void start_flush_on_transaction(
    ceph::os::Transaction &t) final {
    t.register_on_commit(
      new LambdaContext([this](int r){
	peering_state.complete_flush();
    }));
  }

  void on_flushed() final {
    // will be needed for unblocking IO operations/peering
  }

  template <typename T>
  void start_peering_event_operation(T &&evt, float delay = 0) {
    LOG_PREFIX(PG::start_peering_event_operations);
    SUBDEBUGDPP(osd, "event {} delay {}", *this, evt.get_desc(), delay);
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      delay,
      std::forward<T>(evt));
  }

  void schedule_event_after(
    PGPeeringEventRef event,
    float delay) final {
    start_peering_event_operation(std::move(*event), delay);
  }
  std::vector<pg_shard_t> get_replica_recovery_order() const final {
    return peering_state.get_replica_recovery_order();
  }
  void request_local_background_io_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) final {
    LOG_PREFIX(PG::request_local_background_io_reservation);
    SUBDEBUGDPP(
      osd, "priority {} on_grant {} on_preempt {}",
      *this, priority, on_grant->get_desc(), on_preempt->get_desc());
    shard_services.local_request_reservation(
      orderer,
      pgid,
      on_grant ? make_lambda_context([this, on_grant=std::move(on_grant)] (int) {
	start_peering_event_operation(std::move(*on_grant));
      }) : nullptr,
      priority,
      on_preempt ? make_lambda_context(
	[this, on_preempt=std::move(on_preempt)] (int) {
	  start_peering_event_operation(std::move(*on_preempt));
	}) : nullptr
    );
  }

  void update_local_background_io_priority(
    unsigned priority) final {
    LOG_PREFIX(PG::update_local_background_io_priority);
    SUBDEBUGDPP(osd, "priority {}", *this, priority);
    shard_services.local_update_priority(
      orderer,
      pgid,
      priority);
  }

  void cancel_local_background_io_reservation() final {
    LOG_PREFIX(PG::cancel_local_background_io_reservation);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.local_cancel_reservation(
      orderer,
      pgid);
  }

  void request_remote_recovery_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) final {
    LOG_PREFIX(PG::request_remote_recovery_reservation);
    SUBDEBUGDPP(
      osd, "priority {} on_grant {} on_preempt {}",
      *this, priority, on_grant->get_desc(), on_preempt->get_desc());
    shard_services.remote_request_reservation(
      orderer,
      pgid,
      on_grant ? make_lambda_context([this, on_grant=std::move(on_grant)] (int) {
	start_peering_event_operation(std::move(*on_grant));
      }) : nullptr,
      priority,
      on_preempt ? make_lambda_context(
	[this, on_preempt=std::move(on_preempt)] (int) {
	  start_peering_event_operation(std::move(*on_preempt));
      }) : nullptr
    );
  }

  void cancel_remote_recovery_reservation() final {
    LOG_PREFIX(PG::cancel_remote_recovery_reservation);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.remote_cancel_reservation(orderer, pgid);
  }

  void schedule_event_on_commit(
    ceph::os::Transaction &t,
    PGPeeringEventRef on_commit) final {
    LOG_PREFIX(PG::schedule_event_on_commit);
    SUBDEBUGDPP(osd, "on_commit {}", *this, on_commit->get_desc());

    t.register_on_commit(
      make_lambda_context(
	[this, on_commit=std::move(on_commit)](int) {
	  start_peering_event_operation(std::move(*on_commit));
	}));
  }

  void update_heartbeat_peers(std::set<int> peers) final {
    // Not needed yet
  }
  void set_probe_targets(const std::set<pg_shard_t> &probe_set) final {
    // Not needed yet
  }
  void clear_probe_targets() final {
    // Not needed yet
  }
  void queue_want_pg_temp(const std::vector<int> &wanted) final {
    LOG_PREFIX(PG::queue_want_pg_temp);
    SUBDEBUGDPP(osd, "wanted {}", *this, wanted);
    shard_services.queue_want_pg_temp(orderer, pgid.pgid, wanted);
  }
  void clear_want_pg_temp() final {
    LOG_PREFIX(PG::clear_want_pg_temp);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.remove_want_pg_temp(orderer, pgid.pgid);
  }
  void send_pg_migrated_pool() final {
    LOG_PREFIX(PG::send_pg_migrated_pool);
    SUBDEBUGDPP(osd, "", *this);
    std::optional<int64_t> migration_target = get_pgpool().info.migration_target;
    ceph_assert(migration_target.has_value());
    shard_services.send_pg_migrated_pool(orderer,
                                         *migration_target,
                                         pgid.pgid);
  }
  void check_recovery_sources(const OSDMapRef& newmap) final {
    recovery_backend->check_recovery_sources(newmap);
  }
  void check_blocklisted_watchers() final;
  void clear_primary_state() final {
    recovery_finisher = nullptr;
    projected_log = PGLog::IndexedLog();
    snap_trimq_repeat.clear();
  }

  void queue_check_readable(epoch_t last_peering_reset,
			    ceph::timespan delay) final;
  void recheck_readable() final;
  /// True if the PG may serve client requests now. If not, either an OSD of
  /// an earlier interval may still do so (PG_STATE_WAIT), or the read lease
  /// has run out (PG_STATE_LAGGY): then another OSD may be the primary of a
  /// newer interval, and have written what this one does not know of. An OSD
  /// that is about to stop does not serve client requests either.
  /// wait_for_readable_blocker tells the primary when to try again.
  /// See doc/dev/osd_internals/stale_read.rst
  bool check_readable();

  unsigned get_target_pg_log_entries() const final;

  void init_collection_pool_opts();
  void on_pool_change();
  void on_role_change() final {
    // Not needed yet
  }
  void on_change(ceph::os::Transaction &t) final;
  void on_activate(interval_set<snapid_t> to_trim) final;
  void on_replica_activate() final;
  void on_activate_complete(HBHandle *handle) final;
  void on_new_interval() final {
    recovery_finisher = nullptr;
  }
  Context *on_clean() final;

  void on_activate_committed(HBHandle *handle) final {
    // As in on_activate_complete(): ActivateCommitted may have left
    // the PG in PG_STATE_PEERED (acting_set_writeable() returned
    // false) rather than PG_STATE_ACTIVE.  Only unblock when we
    // actually became ACTIVE.
    if (!is_primary() && peering_state.is_active()) {
      wait_for_active_blocker.unblock();
    }
    wait_for_peered_blocker.unblock();
  }
  void on_active_exit() final {
    // Not needed yet
  }

  void on_removal(ceph::os::Transaction &t) final;

  void clear_log_entry_maps();

  std::pair<ghobject_t, bool>
  do_delete_work(ceph::os::Transaction &t, ghobject_t _next) final;

  /**
   * remove_obsolete_rollback_objs
   *
   * Remove the rollback objects in [begin, end) that this shard no longer
   * needs, but that no log entry removes any more. A build without support
   * for the rollback of EC writes never removed the ones that it made.
   *
   * The generation of a rollback object is the version of its log entry.
   * Obsolete are those before last_rollback_info_trimmed_to_applied, as in
   * PG::_scan_rollback_obs() of the classic OSD. While the PG is active this
   * is never above can_rollback_to of this shard, and peering only rolls back
   * entries above can_rollback_to.
   */
  interruptible_future<> remove_obsolete_rollback_objs(
    const hobject_t begin, const hobject_t end);

  // Per-PG rendezvous used to collect source PGs converging on this PG
  // during a merge. Producers (source-side coroutines on other shards)
  // push entries via add_merge_source(); the target-side coroutine waits
  // via collect_merge_sources(). There is one rendezvous for each epoch that
  // merges PGs: when several merges are caught up with, a source of a later
  // one may arrive before the target got that far.
  using merge_source_entry_t =
    std::pair<core_id_t, crimson::local_shared_foreign_ptr<Ref<PG>>>;
  using merge_source_map_t = std::map<spg_t, merge_source_entry_t>;

  // Producer side: called on the target's shard with the foreign PG
  // already wrapped. The first registration for a given source signals
  // the semaphore; duplicate registrations (e.g. from replay) are no-ops.
  void add_merge_source(
    epoch_t epoch,
    spg_t source,
    core_id_t birth_shard,
    seastar::foreign_ptr<Ref<PG>> source_pg);

  // Consumer side: wait until all `expected` sources of the merge in `epoch`
  // have arrived, then return them and drop the rendezvous. Fails when the OSD
  // shuts down.
  seastar::future<merge_source_map_t> collect_merge_sources(
    epoch_t epoch, std::set<spg_t> expected);

  // Drop all in-flight handoffs.  Call on PG or OSD stop.
  void reset_merge_rendezvous();

  /// Removes the PG from the store, but not from the PG map. The PG has to be
  /// stopped. The removal can be repeated if it did not complete. Fails when
  /// the OSD shuts down. See ShardServices::start_pg_removal().
  seastar::future<> remove_from_store();

  void merge_from(
      merge_source_map_t& sources,
      PeeringCtx &rctx,
      unsigned split_bits,
      const pg_merge_meta_t& last_pg_merge_meta);

  /// Moves the snap mapper keys of the clones that belong to a child from
  /// this PG's snap mapper object to the child's. Call it when the PG has
  /// the osdmap with the split, but still has all objects in its collection,
  /// and so also the (existing) snap mapper objects of the children.
  /// It can be repeated if it did not complete. Fails when the OSD shuts down.
  seastar::future<> split_snap_mapper(const std::set<spg_t> &children);

  /// Copies the snap mapper keys of the sources to this PG's snap mapper
  /// object, and removes keys there that the merge would make wrong. Call it
  /// before merge_from(), which removes the sources' objects. Until then the
  /// copies are outside of this PG's prefixes. It can be repeated if the
  /// merge did not complete. Fails when the OSD shuts down.
  seastar::future<> merge_snap_mappers(
    merge_source_map_t &sources,
    unsigned old_pg_num);

  /// Whether this OSD can do the merge that is pending for the PG, if any.
  /// The primary has to know before it reports that the PG is ready: once
  /// pg_num has dropped, the monitor does not take it back.
  bool can_merge() const;
  /// Asks the monitor to stop merging PGs in the pool unless can_merge()
  void check_pending_merge();
  void stop_merges_in_pool();

  pg_feature_vec_t get_missing_pg_features() const final {
    return can_merge() ? PG_FEATURE_NONE : PG_FEATURE_CAN_MERGE;
  }
  void clear_ready_to_merge() final {
    LOG_PREFIX(PG::clear_ready_to_merge);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "clear_ready_to_merge", *this,
      [this] {
        return shard_services.clear_ready_to_merge(pgid.pgid);
      });
  }
  void set_not_ready_to_merge_target(pg_t pgid, pg_t src) final {
    LOG_PREFIX(PG::set_not_ready_to_merge_target);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_not_ready_to_merge_target", *this,
      [this, pgid, src] {
        return shard_services.set_not_ready_to_merge_target(pgid, src);
      });
  }
  void set_not_ready_to_merge_source(pg_t pgid) final {
    LOG_PREFIX(PG::set_not_ready_to_merge_source);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_not_ready_to_merge_source", *this,
      [this, pgid] {
        return shard_services.set_not_ready_to_merge_source(pgid);
      });
  }
  void set_ready_to_merge_target(eversion_t lu, epoch_t les, epoch_t lec) final {
    LOG_PREFIX(PG::set_ready_to_merge_target);
    if (!PG_HAVE_FEATURE(peering_state.get_pg_acting_features(), CAN_MERGE)) {
      SUBINFODPP(osd, "an acting OSD can not merge", *this);
      pg_t source = pgid.pgid;
      source.set_ps(get_pgpool().info.get_pg_num_pending());
      set_not_ready_to_merge_target(pgid.pgid, source);
      // that OSD may be too old to do it
      stop_merges_in_pool();
      return;
    }
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_ready_to_merge_target", *this,
      [this, lu, les, lec] {
        return shard_services.set_ready_to_merge_target(pgid.pgid, lu, les, lec);
      });
  }
  void set_ready_to_merge_source(eversion_t lu) final {
    LOG_PREFIX(PG::set_ready_to_merge_source);
    if (!PG_HAVE_FEATURE(peering_state.get_pg_acting_features(), CAN_MERGE)) {
      SUBINFODPP(osd, "an acting OSD can not merge", *this);
      set_not_ready_to_merge_source(pgid.pgid);
      // that OSD may be too old to do it
      stop_merges_in_pool();
      return;
    }
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_ready_to_merge_source", *this,
      [this, lu] {
        return shard_services.set_ready_to_merge_source(pgid.pgid, lu);
      });
  }

  void on_active_actmap() final;
  void on_active_advmap(const OSDMapRef &osdmap) final;

  epoch_t cluster_osdmap_trim_lower_bound() final {
    return shard_services.get_osdmap_tlb();
  }

  void on_backfill_reserved() final {
    recovery_handler->on_backfill_reserved();
  }
  void on_backfill_suspended() final {
    recovery_handler->backfill_suspended();
  }

  void on_pool_migration_source_reserved() final {
    recovery_handler->on_pool_migration_source_reserved();
  }
  void on_pool_migration_source_suspended() final {
    recovery_handler->on_pool_migration_source_suspended();
  }
  void on_pool_migration_target_reserved(HBHandle *handle) final {
    recovery_handler->on_pool_migration_target_reserved();
  }
  void on_pool_migration_target_suspended(bool toofull) final {
    recovery_handler->on_pool_migration_target_suspended(toofull);
  }
  void pool_migration_request_target_reservation() final {
    // TODO - Crimson stub - not implemented yet
    ceph_abort("pool_migration_request_target_reservation not implemented in crimson");
  }
  void pool_migration_release_target_reservation() final {
    // TODO - Crimson stub - not implemented yet
    ceph_abort("pool_migration_release_target_reservation not implemented in crimson");
  }

  void on_recovery_cancelled() final {
    cancel_pglog_based_recovery_op();
  }

  void on_recovery_reserved() final {
    recovery_handler->start_pglogbased_recovery();
  }


  bool try_reserve_recovery_space(
    int64_t primary_num_bytes, int64_t local_num_bytes, int64_t num_objects,
    bool pool_migration) final;
  void unreserve_recovery_space() final {
    backfill_reservation.release();
  }
  /// Whether another OSD backfills this copy, and space is reserved for that
  bool is_remote_backfilling() const {
    return backfill_reservation.is_active();
  }
  /// A backfill has changed what this copy has by so many bytes in the store.
  /// Counts them against the reserved space, and in the stats: they tell the
  /// next backfill how much of the PG is here.
  void add_backfilled_bytes(int64_t stored_bytes);

  void remove_maybe_snapmapped_object(
    ceph::os::Transaction &t,
    const hobject_t &soid);
  /// Reads the snap mapper, so call this in a seastar thread
  void clear_object_snap_mapping(
    ceph::os::Transaction &t,
    const hobject_t &soid);

  /// What the log entry rollback shared with the classic OSD needs from us
  class LogRollback final : public PGLogRollback {
    PG &pg;
  public:
    explicit LogRollback(PG &pg) : pg(pg) {}

    uint64_t object_size_to_shard_size(
      const uint64_t size, shard_id_t shard) const final;

    // The mon does not enable omap on crimson's EC pools.
    std::pair<gen_t, bool> omap_get_generation(const hobject_t&) final {
      ceph_abort_msg("no omap on EC pools");
    }
    bool remove_ec_omap_journal_entry(
      const hobject_t&, const ECOmapJournalEntry&) final {
      ceph_abort_msg("no omap on EC pools");
    }
    void omap_trim_delete_from_journal(
      const hobject_t&, const version_t) final {
      ceph_abort_msg("no omap on EC pools");
    }

  protected:
    DoutPrefixProvider *rollback_get_dpp() const final { return &pg; }
    coll_t rollback_get_coll() const final;
    pg_shard_t rollback_whoami() const final { return pg.pg_whoami; }
    bool rollback_is_primary() const final { return pg.is_primary(); }
    const pg_pool_t &rollback_get_pool() const final { return pg.get_pool(); }
    epoch_t rollback_get_osdmap_epoch() const final {
      return pg.get_osdmap_epoch();
    }
    uint64_t rollback_get_osd_features() const final;
    bool rollback_object_exists(const ghobject_t&) const final {
      // only for EC omap, see above; and it would have to wait for the store
      ceph_abort_msg("no omap on EC pools");
    }
    void rollback_set_snap_mapping(
      const hobject_t &hoid,
      const std::set<snapid_t> &snaps,
      ceph::os::Transaction *t) final;
    void rollback_clear_snap_mapping(
      const hobject_t &hoid,
      ceph::os::Transaction *t) final;
  };
  LogRollback log_rollback{*this};

  struct PGLogEntryHandler : public PGLog::LogEntryHandler {
    PG *pg;
    ceph::os::Transaction *t;
    PGLogEntryHandler(PG *pg, ceph::os::Transaction *t) : pg(pg), t(t) {}

    // LogEntryHandler
    //
    // rollback(), remove() and trim_after_remove() are only called while
    // peering, in a seastar thread. The others are also called when a
    // sub-write is logged, so they must not wait for the store.
    void remove(const hobject_t &soid) override {
      pg->log_rollback.remove(soid, t);
    }
    void try_stash(const hobject_t &hoid, version_t v) override {
      pg->log_rollback.try_stash(hoid, v, t);
    }
    void rollback(const pg_log_entry_t &entry) override {
      ceph_assert(entry.can_rollback());
      pg->log_rollback.rollback(entry, t);
    }
    void rollforward(const pg_log_entry_t &entry) override {
      pg->log_rollback.rollforward(entry, t);
    }
    void trim(const pg_log_entry_t &entry) override {
      pg->log_rollback.trim(entry, t);
    }
    void trim_after_remove(const pg_log_entry_t &entry) override {
      pg->log_rollback.trim_after_remove(entry, t);
    }
    void partial_write(pg_info_t *info,
                       eversion_t previous_version,
                       const pg_log_entry_t &entry
      ) override {
      pg->log_rollback.partial_write(info, previous_version, entry);
    }
  };
  PGLog::LogEntryHandlerRef get_log_handler(
    ceph::os::Transaction &t) final {
    return std::make_unique<PG::PGLogEntryHandler>(this, &t);
  }

  void rebuild_missing_set_with_deletes(PGLog &pglog) final {
    ceph_assert(0 == "Impossible for crimson");
  }

  PerfCounters &get_peering_perf() final {
    return shard_services.get_recoverystate_perf_logger();
  }
  PerfCounters &get_perf_logger() final {
    return shard_services.get_perf_logger();
  }

  void log_state_enter(const char *state) final;
  void log_state_exit(
    const char *state_name, utime_t enter_time,
    uint64_t events, utime_t event_dur) final;

  void dump_recovery_info(Formatter *f) const final {
  }

  OstreamTemp get_clog_info() final {
    return OstreamTemp(CLOG_INFO, &ClusterLog::get());
  }
  OstreamTemp get_clog_debug() final {
    return OstreamTemp(CLOG_DEBUG, &ClusterLog::get());
  }
  OstreamTemp get_clog_warn() {
    return OstreamTemp(CLOG_WARN, &ClusterLog::get());
  }
  OstreamTemp get_clog_error() final {
    return OstreamTemp(CLOG_ERROR, &ClusterLog::get());
  }
  OstreamTemp clog_error() final {
    return get_clog_error();
  }
  void request_new_interval() final;

  ceph::signedspan get_mnow() const final;
  HeartbeatStampsRef get_hb_stamps(int peer) final;
  void schedule_renew_lease(epoch_t plr, ceph::timespan delay) final;


  // Utility
  bool state_test(uint64_t m) const {
    return peering_state.state_test(m);
  }
  void state_clear(uint64_t m) {
    peering_state.state_clear(m);
  }
  void state_set(uint64_t m) {
    peering_state.state_set(m);
  }
  bool is_clean() const {
    return peering_state.is_clean();
  }
  bool is_active() const {
    return peering_state.is_active();
  }
  bool is_active_clean() const {
    return peering_state.is_active() && peering_state.is_clean();
  }
  /**
   * Whether the PG can trim snaps, unless it is being scrubbed. A repair marks
   * objects as missing while the PG is still clean. It stays clean until the
   * DoRecovery that follows, or all the time for the repair of one object.
   * With the nosnaptrim flag the PG waits for the osdmap that clears it, see
   * on_active_actmap().
   */
  bool can_trim_snaps() const {
    return is_primary() && is_active_clean() &&
      !peering_state.needs_recovery() &&
      !get_osdmap()->test_flag(CEPH_OSDMAP_NOSNAPTRIM);
  }
  bool is_primary() const final {
    return peering_state.is_primary();
  }
  bool is_nonprimary() const {
    return peering_state.is_nonprimary();
  }
  bool is_peered() const final {
    return peering_state.is_peered();
  }
  bool is_recovering() const final {
    return peering_state.is_recovering();
  }
  bool is_backfilling() const final {
    return peering_state.is_backfilling();
  }
  bool is_deleted() const {
    return peering_state.is_deleted();
  }
  /// For a PG that is_deleted(): others still find it until the store has
  /// committed the delete. This resolves when the OSD does not have it any more.
  seastar::future<> wait_for_removal() const {
    // not set: do_delete_work() did not delete it, so nobody finds it
    return removal ? removal->get_future() : seastar::now();
  }
  /// stop() was called: the OSD is shutting down, or the PG was merged into
  /// another one
  bool is_stopping() const {
    return stopping;
  }
  uint64_t get_last_user_version() const {
    return get_info().last_user_version;
  }
  bool get_need_up_thru() const {
    return peering_state.get_need_up_thru();
  }
  bool should_send_op(pg_shard_t peer, const hobject_t &hoid) final;

  /**
   * Call this just before a write is sent that makes version v of head from
   * clone. A backfill target that still waits for the push of the clone
   * cannot apply it, and is to get the head by a push instead. From now on
   * the head counts as missing there, so that the target only gets the log
   * entry, see should_send_op().
   *
   * @returns these targets. Once the write has committed, call
   *          enqueue_push_for_backfill() for them.
   */
  std::vector<pg_shard_t> skip_rollback_on_backfill_targets(
    const hobject_t &head,
    const eversion_t &v,
    const hobject_t &clone);
  epoch_t get_same_interval_since() const {
    return get_info().history.same_interval_since;
  }

  pg_shard_t get_primary() const {
    return peering_state.get_primary();
  }

  eversion_t get_last_complete() const {
    return peering_state.get_info().last_complete;
  }

  void complete_write(eversion_t v, eversion_t lc) {
    if (v == eversion_t{}) {
      // submit_temp_transaction()
      return;
    }
    // Crimson can finish different client writes out of at_version order
    // (repop replies / local vs remote). PeeringState::complete_write()
    // assigns pg_committed_to and last_complete_ondisk unconditionally, so a
    // late older completion would move those watermarks backwards and can
    // trip ceph_assert(trim_to <= get_pg_committed_to()) in log_operation().
    // A higher all-shard commit already covers every lower version, so drop
    // the stale completion instead of applying it.
    // See https://tracker.ceph.com/issues/72342
    if (v < peering_state.get_pg_committed_to()) {
      LOG_PREFIX(PG::complete_write);
      SUBDEBUGDPP(osd, "dropping stale completion v {} lc {} pct {}",
		  *this, v, lc, peering_state.get_pg_committed_to());
      return;
    }
    peering_state.complete_write(v, lc);
  }

  void update_peer_last_complete_ondisk(
    pg_shard_t fromosd,
    eversion_t lcod) {
    peering_state.update_peer_last_complete_ondisk(fromosd, lcod);
  }

  unsigned get_scrub_priority();
  /// initialize created PG
  seastar::future<> init(
    int role,
    const std::vector<int>& up,
    int up_primary,
    const std::vector<int>& acting,
    int acting_primary,
    const pg_history_t& history,
    const PastIntervals& pim,
    ceph::os::Transaction &t);

  seastar::future<> read_state(crimson::os::BackendStore store);

  void do_peering_event(PGPeeringEvent& evt, PeeringCtx &rctx);

  /// An event is being handled, and waits for a read. Only another event may
  /// use the PeeringState then, and those have an order.
  bool is_handling_peering_event() const {
    return peering_state.is_dispatching_peering_event();
  }
  /// Check again after this: there can be a new one.
  seastar::future<> wait_for_peering_event() {
    return peering_event_handled.wait();
  }

  void handle_advance_map(cached_map_t next_map, PeeringCtx &rctx);
  void handle_activate_map(PeeringCtx &rctx);
  /// Called when another OSD may have answered, or been marked lost: start
  /// recovery if that decides what happens to unfound objects
  void recover_outdated_copies();
  void handle_initialize(PeeringCtx &rctx);

  void update_snap_mapper_bits(uint32_t bits) {
    snap_mapper.update_bits(bits);
  }

  void start_split_stats(const std::set<spg_t>& childpgs, std::vector<object_stat_sum_t> *out) {
    peering_state.start_split_stats(childpgs, out);
  }

  void finish_split_stats(const object_stat_sum_t& stats, ObjectStore::Transaction &t) {
    peering_state.finish_split_stats(stats, t);
  }

  void split_colls(
    spg_t child,
    int split_bits,
    int seed,
    const pg_pool_t *pool,
    ObjectStore::Transaction &t) {
    coll_t target = coll_t(child);
    create_pg_collection(t, child, split_bits);
    coll_t parent_coll = coll_ref->get_cid();
    t.split_collection(
      parent_coll,
      split_bits,
      seed,
      target);
    init_pg_ondisk(t, child, pool);
  }

  void split_into(pg_t child_pgid, Ref<PG> child, unsigned split_bits) {
    peering_state.split_into(child_pgid, &child->peering_state, split_bits);
    child->update_snap_mapper_bits(split_bits);
    child->snap_trimq = snap_trimq;
    child->snap_trimq_repeat = snap_trimq_repeat;
  }

  static hobject_t get_oid(const hobject_t& hobj);
  RWState::State get_lock_type(const OpInfo &op_info) const;

  using load_obc_ertr = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::object_corrupted>;
  using load_obc_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_obc_ertr>;
  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;

public:
  using with_obc_func_t =
    std::function<load_obc_iertr::future<> (ObjectContextRef, ObjectContextRef)>;

  using handle_rep_op_ret = std::tuple<
    interruptible_future<>, // resolves upon commit
    MURef<MOSDRepOpReply>     // reply message
    >;
  // outer future resolves upon submission
  using handle_rep_op_fut = interruptible_future<handle_rep_op_ret>;
  handle_rep_op_fut handle_rep_op(Ref<MOSDRepOp> m);
  void update_stats(const pg_stat_t &stat);
  /// Whether the snap mapper has to know about any of the entries
  static bool has_clone_entries(
    const std::vector<pg_log_entry_t> &log_entries);
  /// Add the snap mapper's keys for the entries to t, and call submit, which
  /// adds the entries to the log and submits t, without waiting.
  ///
  /// on_change() writes the keys the snap mapper has in its cache to the
  /// store. An interval change must not get in between the keys and the log,
  /// or the shard keeps the snap mappings of a write that it does not have.
  ///
  /// Resolves to the future that submit returned, without waiting for it.
  template <typename Submit>
  auto update_snap_map_and_submit(
    const std::vector<pg_log_entry_t> &log_entries,
    ObjectStore::Transaction& t,
    Submit&& submit)
    -> interruptible_future<std::tuple<std::invoke_result_t<Submit>>>
  {
    using ret_t = std::tuple<std::invoke_result_t<Submit>>;
    if (!has_clone_entries(log_entries)) {
      return interruptor::make_ready_future<ret_t>(submit());
    }
    // The snap mapper reads the store before it changes its cache, and waits
    // for that in the thread.
    // TODO: avoid seastar::async https://tracker.ceph.com/issues/67704
    return interruptor::async(
      [this, &log_entries, &t, submit=std::forward<Submit>(submit)]() mutable {
	update_snap_map(log_entries, t);
	return ret_t(submit());
      });
  }
  void log_operation(
    std::vector<pg_log_entry_t>&& logv,
    const std::optional<pg_hit_set_history_t> &hset_history,
    const eversion_t &trim_to,
    const eversion_t &roll_forward_to,
    const eversion_t &pg_commited_to,
    bool transaction_applied,
    ObjectStore::Transaction &txn,
    bool async = false);
  void clear_repop_obc(
    const std::vector<pg_log_entry_t> &logv);
  void handle_rep_op_reply(const MOSDRepOpReply& m);
  interruptible_future<> do_update_log_missing(
    Ref<MOSDPGUpdateLogMissing> m,
    crimson::net::ConnectionXcoreRef conn);
  interruptible_future<> do_update_log_missing_reply(
                         Ref<MOSDPGUpdateLogMissingReply> m);


  void print(std::ostream& os) const;
  void dump_primary(Formatter*);
  interruptible_future<> complete_error_log(const ceph_tid_t& rep_tid,
                                       const eversion_t& version);
  /// Log a write that has failed or that changes nothing, for the reply to a
  /// resent request.
  interruptible_future<eversion_t> submit_error_log(
    Ref<MOSDOp> m,
    const OpInfo &op_info,
    ObjectContextRef obc,
    int result,
    ceph_tid_t rep_tid);
  /// Add entries that come without a transaction to the log of all shards.
  /// Hold submit_lock from get_next_version() until this has returned its
  /// future, which resolves once they are committed here. Then wait with
  /// complete_error_log() for the other shards.
  interruptible_future<> submit_log_entries(
    mempool::osd_pglog::list<pg_log_entry_t> log_entries,
    ceph_tid_t rep_tid);
  /// See mark_unfound_lost()
  interruptible_future<std::pair<int, std::string>> delete_unfound_objects();
  /// Send the entries to the other shards, and expect their replies
  void send_log_missing(
    const mempool::osd_pglog::list<pg_log_entry_t> &log_entries,
    ceph_tid_t rep_tid);
  /// Add the entries to our own log. Resolves once they are committed, or
  /// if the interval changed before they could be added.
  seastar::future<> log_error_locally(
    mempool::osd_pglog::list<pg_log_entry_t> log_entries);
  seastar::future<> clear_temp_objects();

  using handle_rep_write_op_ret = std::tuple<
    interruptible_future<>,          // resolves upon commit
    MURef<MOSDECSubOpWriteReply>     // reply message
    >;
  // outer future resolves once the sub-write is in the log
  interruptible_future<handle_rep_write_op_ret> handle_rep_write_op(
    Ref<MOSDECSubOpWrite>);
  interruptible_future<> handle_rep_write_reply(Ref<MOSDECSubOpWriteReply>);
  interruptible_future<> handle_rep_read_op(Ref<MOSDECSubOpRead>);

private:
  /// Needs a seastar::thread, see update_snap_map_and_submit()
  void update_snap_map(
    const std::vector<pg_log_entry_t> &log_entries,
    ObjectStore::Transaction& t);

  struct BackgroundProcessLock {
    struct Wait : OrderedConcurrentPhaseT<Wait> {
      static constexpr auto type_name = "PG::BackgroundProcessLock::wait";
    } wait;
    seastar::shared_mutex mutex;

    /// released if an interval change interrupts the one that waited for it
    using guard_t = lock_guard_t;
    interruptible_future<guard_t> lock_with_op(SnapTrimEvent &st_event) noexcept;
    interruptible_future<guard_t> lock() noexcept;

    /// for a lock that outlived its guard, by guard_t::release()
    void unlock() noexcept {
      mutex.unlock();
    }
  } background_process_lock;

  using run_executer_ertr = crimson::compound_errorator_t<
    OpsExecuter::osd_op_errorator,
    crimson::errorator<
      crimson::ct_error::edquot,
      crimson::ct_error::eagain,
      crimson::ct_error::enospc
      >
    >;
  using run_executer_iertr = crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    run_executer_ertr>;
  using run_executer_fut = run_executer_iertr::future<>;
  run_executer_fut run_executer(
    OpsExecuter &ox,
    ObjectContextRef obc,
    const OpInfo &op_info,
    std::vector<OSDOp>& ops);

  seastar::shared_mutex submit_lock;
  using submit_executer_ret = std::tuple<
    interruptible_future<>,
    interruptible_future<>>;
  using submit_executer_fut = interruptible_future<
    submit_executer_ret>;
  submit_executer_fut submit_executer(
    OpsExecuter &&ox,
    const std::vector<OSDOp>& ops);

  struct do_osd_ops_params_t;

  interruptible_future<MURef<MOSDOpReply>> do_pg_ops(Ref<MOSDOp> m);

public:
  int do_scrub_ls(const MOSDOp *m, OSDOp *osd_op) const;
  using rep_op_fut_t = std::tuple<interruptible_future<>,
                                  interruptible_future<>>;
  interruptible_future<rep_op_fut_t>
  submit_transaction(
    ObjectContextRef&& obc,
    ObjectContextRef&& new_clone,
    ObjectContextRef&& rollback_to,
    ObjectContextRef&& head_obc,
    ceph::os::Transaction&& txn,
    osd_op_params_t&& oop,
    std::vector<pg_log_entry_t>&& log_entries);

  /**
   * submit_temp_transaction
   *
   * Replicate a transaction that only changes a temp object. It is not
   * logged and has no version. osd_op_p names the temp object if txn creates
   * or removes it. Resolves once all the shards have written it.
   *
   * @param temp_obc [in] of the temp object, not from obc_registry
   */
  interruptible_future<> submit_temp_transaction(
    ObjectContextRef temp_obc,
    osd_op_params_t osd_op_p,
    ceph::os::Transaction txn);

  /// Remove a temp object that is not needed after all, in the background.
  /// Does nothing if the PG has a new interval since epoch_created: that
  /// has removed it.
  void remove_temp_object(const hobject_t& temp_oid, epoch_t epoch_created);

  /// Drop the snaps that were removed and that this PG trims or has trimmed:
  /// a new clone for one of them would never go. @see
  /// PrimaryLogPG::filter_snapc()
  void filter_snapc(std::vector<snapid_t>& snaps) const;

  /// Trim again snaps that were already purged, but still have clones
  /// mapped to them (as found by the OSD's purged-snaps scrub).
  /// Ignored unless the PG is an active primary.
  void queue_snap_retrim(std::span<const snapid_t> snaps);
  /// the snaps that were purged (according to 'purged'), but still have
  /// clones mapped to them in this PG's snap-mapper. Sorted and unique.
  /// Mappings of clones that are not in this PG (left behind by a PG
  /// split of an earlier version) are ignored.
  seastar::future<std::vector<snapid_t>> find_purged_strays(
    const ceph::osd::purged_snaps::index_t& purged);

private:
  using snap_mapper_entries_t = std::map<std::string, ceph::bufferlist>;
  /// Reads a snap mapper object, which may be the one of another PG, in
  /// chunks. 'f' is called with each chunk, and adds to the transaction what
  /// is to be changed in this PG's collection. The next chunk is read without
  /// waiting for the commit, so a crash can lose the last few transactions.
  seastar::future<> rewrite_snap_mapper(
    crimson::os::BackendStore store,
    crimson::os::CollectionRef coll,
    ghobject_t oid,
    std::function<
      seastar::future<>(snap_mapper_entries_t&, ceph::os::Transaction&)> f);
  interruptible_future<> repair_object(
    const hobject_t& oid,
    eversion_t& v);
  /// rebuild obc->watchers from the persisted oi.watchers (active primary only)
  void populate_obc_watchers(ObjectContextRef &obc);
  interruptible_future<seastar::stop_iteration> trim_snap(
    snapid_t to_trim,
    bool needs_pause);
  /// record a trimmed snap in the PG's info.purged_snaps (persisted,
  /// and shared with the replicas)
  interruptible_future<> mark_snap_purged(snapid_t snap);
  /// remove from info.purged_snaps the snaps that the monitor marked as
  /// purged in this osdmap (as Classic's PG::on_active_advmap()). Without
  /// this, the snaps recorded by mark_snap_purged() are never removed.
  /// The change is persisted with the peering context of the map advance.
  void drop_purged_snaps(const OSDMap &osdmap);
  /// Re-trigger snap trimming, e.g. after scrub completion (snap trimming
  /// is deferred while the PG is scrubbing), after a recovery (it needs a
  /// clean PG) or after new snaps were queued for trimming. Spawns a
  /// SnapTrimInitiate operation to avoid nesting interrupt conditions.
  void kick_snap_trim(std::string_view reason) final;
  /// Initiate the snap trim loop with all state checks. Called from
  /// SnapTrimInitiate and on_active_actmap().
  void initiate_snap_trim();

private:
  PG_OSDMapGate osdmap_gate;
  ShardServices &shard_services;


public:
  cached_map_t get_osdmap() const { return peering_state.get_osdmap(); }
  eversion_t get_next_version() {
    return eversion_t(get_osdmap_epoch(),
		      projected_last_update.version + 1);
  }
  ShardServices& get_shard_services() final {
    return shard_services;
  }
  DoutPrefixProvider* get_dpp() final {
    return this;
  }
  /// Interrupts the operations on this PG, whatever they wait for, and waits
  /// for the work on the store that they leave behind. They go no further, but
  /// may be there for a while when this is done.
  seastar::future<> stop();
private:
  class C_PG_FinishRecovery : public Context {
  public:
    explicit C_PG_FinishRecovery(PG &pg) : pg(pg) {}
    void finish(int r) override;
  private:
    PG& pg;
  };
  std::unique_ptr<PGBackend> backend;
  std::unique_ptr<RecoveryBackend> recovery_backend;
  std::unique_ptr<PGRecovery> recovery_handler;
  C_PG_FinishRecovery *recovery_finisher;

  eversion_t projected_last_update;

public:
  PeeringState peering_state;

  /// Call this when soid, or the head of it, could not be loaded. Returns
  /// true if recovery replaces the primary's copy: then wait for that with
  /// do_recover_missing() and load it again.
  interruptible_future<bool> recovers_failed_load(hobject_t soid);
  /// @param also_async also wait if only an async recovery target misses soid
  interruptible_future<bool> do_recover_missing(
    const hobject_t& soid,
    const osd_reqid_t& reqid,
    bool also_async = false);
  /// Whether do_recover_missing() would wait for the recovery of soid
  bool waits_for_recovery(
    const hobject_t& soid,
    bool also_async = false) const;

  // scrub state
  friend class ScrubScan;
  friend class ScrubFindRange;
  friend class ScrubReserveRange;
  friend class ScrubSleep;
  friend class ScrubDigestUpdate;
  friend class ScrubSnapMapperRepair;
  friend class scrub::PGScrubber;
  template <typename T> friend class RemoteScrubEventBaseT;

  scrub::PGScrubber scrubber;

  seastar::future<scrub::schedule_result_t> start_scrubbing(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions osd_restrictions);
  void scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type) final;
  void on_scrub_schedule_input_change();

  ObjectContextRegistry obc_registry;
  ObjectContextLoader obc_loader;

private:
  OSDriver osdriver;
  SnapMapper snap_mapper;
public:
  // PeeringListener
  void publish_stats_to_osd() final;
  void clear_publish_stats() final;
  /// the stats last published by this PG, or nullopt if there are none
  /// (e.g. at the start of a new interval, before peering publishes them)
  std::optional<pg_stat_t> get_stats() const;
  void apply_stats(
    const hobject_t &soid,
    const object_stat_sum_t &delta_stats) final;

private:
  /// the size of this copy, or shard, of so much data of clients
  int64_t get_shard_num_bytes(int64_t num_bytes, int64_t num_objects) const;
  BackfillReservation backfill_reservation;

  std::optional<pg_stat_t> pg_stats;
  DynamicPerfStats dp_stats;

public:
  void add_client_request_lat(
    const ClientRequest& req,
    size_t inb,
    size_t outb,
    const utime_t &lat) {
    if (dp_stats.is_enabled()) {
      dp_stats.add(pg_whoami.osd, get_info(), req, inb, outb, lat);
    }
  }
  void set_dynamic_perf_stats_queries(
    const std::list<OSDPerfMetricQuery> &queries) {
    dp_stats.set_queries(queries);
  }
  void get_dynamic_perf_stats(DynamicPerfStats *stats) {
    std::swap(dp_stats, *stats);
  }
  OSDriver &get_osdriver() final {
    return osdriver;
  }
  SnapMapper &get_snap_mapper() final {
    return snap_mapper;
  }
  RecoveryBackend* get_recovery_backend() final {
    return recovery_backend.get();
  }
  PGRecovery* get_recovery_handler() final {
    return recovery_handler.get();
  }
  scrub::PGScrubber* get_scrubber() final {
    return &scrubber;
  }
  PeeringState& get_peering_state() final {
    return peering_state;
  }
  const PeeringState& get_peering_state() const {
    return peering_state;
  }
  bool has_backfill_state() const {
    return (bool)(recovery_handler->backfill_state);
  }
  const BackfillState& get_backfill_state() const {
    return *recovery_handler->backfill_state;
  }
  hobject_t get_last_backfill_started() const {
    return get_backfill_state().get_last_backfill_started();
  }
  bool has_reset_since(epoch_t epoch) const final {
    return peering_state.pg_has_reset_since(epoch);
  }

  const pg_missing_tracker_t& get_local_missing() const {
    return peering_state.get_pg_log().get_missing();
  }
  epoch_t get_last_peering_reset() const final {
    return peering_state.get_last_peering_reset();
  }
  const std::set<pg_shard_t> &get_acting_recovery_backfill() const {
    return peering_state.get_acting_recovery_backfill();
  }
  const shard_id_set &get_acting_recovery_backfill_shard_id_set() const {
    return peering_state.get_acting_recovery_backfill_shard_id_set();
  }
  bool is_backfill_target(pg_shard_t osd) const {
    return peering_state.is_backfill_target(osd);
  }
  // it's also ECListener's method
  void begin_peer_recover(pg_shard_t peer, const hobject_t oid) final {
    peering_state.begin_peer_recover(peer, oid);
  }
  uint64_t min_peer_features() const {
    return peering_state.get_min_peer_features();
  }
  const std::map<hobject_t, std::set<pg_shard_t>>&
  get_missing_loc_shards() const {
    return peering_state.get_missing_loc().get_missing_locs();
  }
  const std::map<pg_shard_t, pg_missing_t> &get_shard_missing() const {
    return peering_state.get_peer_missing();
  }
  epoch_t get_interval_start_epoch() const {
    return get_info().history.same_interval_since;
  }
  const pg_missing_const_i* maybe_get_shard_missing(pg_shard_t shard) const {
    if (shard == pg_whoami) {
      return &get_local_missing();
    } else {
      auto it = peering_state.get_peer_missing().find(shard);
      if (it == peering_state.get_peer_missing().end()) {
	return nullptr;
      } else {
	return &it->second;
      }
    }
  }
  const pg_missing_const_i &get_shard_missing(pg_shard_t peer) const override {
    auto m = maybe_get_shard_missing(peer);
    assert(m);
    return *m;
  }

  struct complete_op_t {
    const version_t user_version;
    const eversion_t version;
    const int err;
    /// what each op of the request returned, if the client asked for that
    std::vector<pg_log_op_return_item_t> op_returns;
    /// resolves when every shard has it: the client must not be told before
    seastar::future<> committed;
  };
  PGLog::IndexedLog projected_log;
  /// The outcome of the op with this reqid, if it is in the log
  std::optional<complete_op_t> already_complete(const osd_reqid_t& reqid);
  bool check_in_progress_op(
    const osd_reqid_t& reqid,
    eversion_t *version,
    version_t *user_version,
    int *return_code,
    std::vector<pg_log_op_return_item_t> *op_returns) const;
  int get_recovery_op_priority() const {
    return peering_state.get_recovery_op_priority();
  }
  int64_t get_average_object_size() {
    const auto& stats = get_info().stats.stats.sum;
    auto num_objects = stats.num_objects;
    auto num_bytes =   stats.num_bytes;

    if (num_objects <= 0)
      return 0;

    return num_bytes / num_objects;
  }
  /// Give up the unfound objects. `what` is pg_log_entry_t::LOST_DELETE or
  /// LOST_REVERT. Resolves to an errno (or 0) and a message for the user.
  seastar::future<std::pair<int, std::string>> mark_unfound_lost(int what);
  /**
   * Give up recovery or backfill, because nothing but unfound objects is left
   *
   * It goes on when one of them turns up at another peer. Returns when the PG
   * is in recovery_unfound or backfill_unfound, or goes on already.
   */
  interruptible_future<> find_unfound(epoch_t epoch_started);
  bool have_unfound() const {
    return peering_state.have_unfound();
  }

  bool old_peering_msg(epoch_t reply_epoch, epoch_t query_epoch) const;

  template <typename MsgType>
  bool can_discard_replica_op(const MsgType& m) const {
    return can_discard_replica_op(m, m.get_map_epoch());
  }

  bool has_pglog_based_recovery_op() const final {
    return pglog_based_recovery_op != nullptr;
  }
  void set_pglog_based_recovery_op(PglogBasedRecovery *op) final;
  void reset_pglog_based_recovery_op() final;
  void cancel_pglog_based_recovery_op();

private:
  // instead of seastar::gate, we use a boolean flag to indicate
  // whether the system is shutting down, as we don't need to track
  // continuations here.
  bool stopping = false;
  seastar::condition_variable peering_event_handled;

  // Rendezvous state owned by the target PG of a pending merge.
  // sources is keyed by source pgid so re-registration is naturally
  // idempotent; arrivals is signaled exactly once per first insert.
  struct merge_rendezvous_t {
    merge_source_map_t sources;
    seastar::semaphore arrivals{0};
  };
  std::map<epoch_t, merge_rendezvous_t> merge_rendezvous;

  // PeeringListener merge callbacks must remain void, but they trigger async
  // mon notifies in ShardServices. Gate them here so failures are logged and
  // PG::stop() waits for them to drain.
  crimson::common::Gated merge_notify_gate;
  crimson::common::Gated pg_mapping_notify_gate;
  crimson::common::Gated temp_object_gate;

  PGActivationBlocker wait_for_active_blocker;
  /// for sub-reads: until this shard has undone its divergent writes
  PGActivationBlocker wait_for_peered_blocker;
  PGReadableBlocker wait_for_readable_blocker;
  PglogBasedRecovery* pglog_based_recovery_op = nullptr;

  friend std::ostream& operator<<(std::ostream&, const PG& pg);
  friend class ECRepRequest;
  friend class ClientRequest;
  friend struct CommonClientRequest;
  friend class PGAdvanceMap;
  template <class T>
  friend class PeeringEvent;
  friend class RepRequest;
  friend class LogMissingRequest;
  friend class LogMissingRequestReply;
  friend class PGPCTRequest;
  friend class RecoverySubRequest;
  friend struct PGFacade;
  friend class InternalClientRequest;
  friend class WatchTimeoutRequest;
  friend class SnapTrimEvent;
  friend class SnapTrimObjSubEvent;
  friend class SnapTrimInitiate;
  friend class ECBackend;
private:

  void enqueue_push_for_backfill(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);

  bool can_discard_replica_op(const Message& m, epoch_t m_map_epoch) const;
  bool can_discard_op(const MOSDOp& m) const;
  void context_registry_on_change();
public:
  bool is_missing_object(const hobject_t& soid) const final {
    return get_local_missing().is_missing(soid);
  }
  bool is_unreadable_object(const hobject_t &oid,
			    eversion_t* v = 0) const final {
    return is_missing_object(oid) ||
      !peering_state.get_missing_loc().readable_with_acting(
	oid, get_actingset(), v);
  }

private:
  // check if any head or clone of this object is missing
  bool is_missing_head_and_clones(const hobject_t &hoid);

  bool is_missing_on_peer(
    const pg_shard_t &peer,
    const hobject_t &soid) const {
    return peering_state.get_peer_missing(peer).is_missing(soid);
  }
  bool is_degraded_or_backfilling_object(const hobject_t& soid) const;
  const std::set<pg_shard_t> &get_actingset() const {
    return peering_state.get_actingset();
  }
  void add_local_next_event(const pg_log_entry_t& e) override {
    peering_state.add_local_next_event(e);
  }
  void op_applied(const eversion_t &applied_version) override;
  void on_sub_write_applied(const eversion_t &at_version) override {
    scrubber.on_log_update(at_version);
  }

private:
  friend class IOInterruptCondition;
  friend class ReplicatedBackend;
  struct log_update_t {
    std::set<pg_shard_t> waiting_on;
    eversion_t version;
    seastar::shared_promise<> all_committed;
  };

  std::map<ceph_tid_t, log_update_t> log_entry_update_waiting_on;
  // snap trimming
  interval_set<snapid_t> snap_trimq;
  /// snaps in snap_trimq that were queued again by queue_snap_retrim().
  /// The monitor has already purged them: once trimmed, they are not to
  /// be reported as purged (i.e. added to info.purged_snaps).
  /// Note that such a snap is usually no longer in info.purged_snaps:
  /// on activation, that set is limited to the snaps that are still in
  /// the pool's removed_snaps_queue.
  std::set<snapid_t> snap_trimq_repeat;

  /// see wait_for_removal()
  std::optional<seastar::shared_future<>> removal;

  std::optional<hobject_t> consider_updating_migration_watermark(
    std::set<hobject_t> &deleted, const eversion_t &version) override;
};

struct PG::do_osd_ops_params_t {
  crimson::net::ConnectionXcoreRef &get_connection() const {
    return conn;
  }
  osd_reqid_t get_reqid() const {
    return reqid;
  }
  utime_t get_mtime() const {
    return mtime;
  };
  epoch_t get_map_epoch() const {
    return map_epoch;
  }
  entity_inst_t get_orig_source_inst() const {
    return orig_source_inst;
  }
  uint64_t get_features() const {
    return features;
  }
  // Only used by InternalClientRequest, no op flags
  bool has_flag(uint32_t flag) const {
    return false;
  }

  // Only used by ExecutableMessagePimpl
  entity_name_t get_source() const {
    return orig_source_inst.name;
  }

  snapid_t get_snapid() const {
    return snapid;
  }

  crimson::net::ConnectionXcoreRef &conn;
  osd_reqid_t reqid;
  utime_t mtime;
  epoch_t map_epoch;
  entity_inst_t orig_source_inst;
  uint64_t features;
  snapid_t snapid;
};

std::ostream& operator<<(std::ostream&, const PG& pg);

inline void intrusive_ptr_add_ref(const PG* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_add_ref(
    static_cast<const boost::intrusive_ref_counter<
      PG, boost::thread_unsafe_counter>*>(p));
}
inline void intrusive_ptr_release(const PG* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_release(
    static_cast<const boost::intrusive_ref_counter<
      PG, boost::thread_unsafe_counter>*>(p));
}

}
