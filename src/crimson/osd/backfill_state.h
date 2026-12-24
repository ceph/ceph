// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>
#include <set>
#include <vector>

#include <boost/statechart/custom_reaction.hpp>
#include <boost/statechart/event.hpp>
#include <boost/statechart/event_base.hpp>
#include <boost/statechart/simple_state.hpp>
#include <boost/statechart/state.hpp>
#include <boost/statechart/state_machine.hpp>
#include <boost/statechart/transition.hpp>

#include "osd/recovery_types.h"
#include "osd/PGLog.h"
#include "osd/PeeringState.h"

namespace crimson::osd {

namespace sc = boost::statechart;

struct BackfillState {
  struct BackfillListener;
  struct PeeringFacade;
  struct PGFacade;

  // events comes first
  struct PrimaryScanned : sc::event<PrimaryScanned> {
    PrimaryBackfillInterval result;
    PrimaryScanned(PrimaryBackfillInterval&& result)
      : result(std::move(result)) {
    }
  };

  struct ReplicaScanned : sc::event<ReplicaScanned> {
    pg_shard_t from;
    ReplicaBackfillInterval result;
    ReplicaScanned(pg_shard_t from, ReplicaBackfillInterval&& result)
      : from(std::move(from)),
        result(std::move(result)) {
    }
  };

  struct ObjectPushed : sc::event<ObjectPushed> {
    // TODO: implement replica management; I don't want to follow
    // current convention where the backend layer is responsible
    // for tracking replicas.
    hobject_t object;
    /// what the object, as it was pushed, adds to the stats of the targets
    object_stat_sum_t stat;
    explicit ObjectPushed(hobject_t object, const object_stat_sum_t& stat = {})
      : object(std::move(object)),
        stat(stat) {
    }
  };

  struct Triggered : sc::event<Triggered> {
  };

  struct RequestDone : sc::event<RequestDone> {
  };

  struct SuspendBackfill : sc::event<SuspendBackfill> {
  };

  struct RequestBudgetBlocked : sc::event<RequestBudgetBlocked> {
  };

  struct BudgetAvailable : sc::event<BudgetAvailable> {
  };

private:
  // internal events
  struct RequestPrimaryScanning : sc::event<RequestPrimaryScanning> {
  };

  struct RequestReplicasScanning : sc::event<RequestReplicasScanning> {
  };

  struct RequestWaiting : sc::event<RequestWaiting> {
  };

  class ProgressTracker;

public:

  struct Initial;
  struct Enqueuing;
  struct PrimaryScanning;
  struct ReplicasScanning;
  struct Waiting;
  struct Done;
  struct BudgetBlocked;

  struct BackfillMachine : sc::state_machine<BackfillMachine, Initial> {
    BackfillMachine(BackfillState& backfill_state,
                    BackfillListener& backfill_listener,
                    std::unique_ptr<PeeringFacade> peering_state,
                    std::unique_ptr<PGFacade> pg);
    ~BackfillMachine();
    BackfillState& backfill_state;
    BackfillListener& backfill_listener;
    std::unique_ptr<PeeringFacade> peering_state;
    std::unique_ptr<PGFacade> pg;
    void post_event(const sc::event_base &e) {
      sc::state_machine<BackfillMachine, Initial>::post_event(e);
    }
  };

private:
  template <class S>
  struct StateHelper {
    StateHelper();
    ~StateHelper();

    BackfillState& backfill_state() {
      return static_cast<S*>(this) \
        ->template context<BackfillMachine>().backfill_state;
    }
    BackfillListener& backfill_listener() {
      return static_cast<S*>(this) \
        ->template context<BackfillMachine>().backfill_listener;
    }
    PeeringFacade& peering_state() {
      return *static_cast<S*>(this) \
        ->template context<BackfillMachine>().peering_state;
    }
    PGFacade& pg() {
      return *static_cast<S*>(this)->template context<BackfillMachine>().pg;
    }

    const PeeringFacade& peering_state() const {
      return *static_cast<const S*>(this) \
        ->template context<BackfillMachine>().peering_state;
    }
    const BackfillState& backfill_state() const {
      return static_cast<const S*>(this) \
        ->template context<BackfillMachine>().backfill_state;
    }
  };

public:

  // states
  struct Crashed : sc::simple_state<Crashed, BackfillMachine>,
                   StateHelper<Crashed> {
    explicit Crashed();
  };

  struct Initial : sc::state<Initial, BackfillMachine>,
                   StateHelper<Initial> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    explicit Initial(my_context);
    // initialize after triggering backfill by on_activate_complete().
    // transit to Enqueuing.
    sc::result react(const Triggered&);
  };

  struct Enqueuing : sc::state<Enqueuing, BackfillMachine>,
                     StateHelper<Enqueuing> {
    using reactions = boost::mpl::list<
      sc::transition<RequestPrimaryScanning, PrimaryScanning>,
      sc::transition<RequestReplicasScanning, ReplicasScanning>,
      sc::transition<RequestWaiting, Waiting>,
      sc::transition<RequestBudgetBlocked, BudgetBlocked>,
      sc::transition<sc::event_base, Crashed>>;
    explicit Enqueuing(my_context);

    // indicate whether there is any remaining work to do when it comes
    // to comparing the hobject_t namespace between primary and replicas.
    // true doesn't necessarily mean backfill is done -- there could be
    // in-flight pushes or drops which had been enqueued but aren't
    // completed yet.
    static bool all_enqueued(
      const PeeringFacade& peering_state,
      const PrimaryBackfillInterval& backfill_info,
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info);

  private:
    void maybe_update_range();
    void trim_backfill_infos();

    // these methods take BackfillIntervals instead of extracting them from
    // the state to emphasize the relationships across the main loop.
    bool all_emptied(
      const PrimaryBackfillInterval& local_backfill_info,
      const std::map<pg_shard_t,
                     ReplicaBackfillInterval>& peer_backfill_info) const;
    hobject_t earliest_peer_backfill(
      const std::map<pg_shard_t,
                     ReplicaBackfillInterval>& peer_backfill_info) const;
    bool should_rescan_replicas(
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
      const PrimaryBackfillInterval& backfill_info) const;
    // indicate whether a particular acting primary needs to scanned again
    // to process next piece of the hobject_t's namespace.
    // the logic is per analogy to replica_needs_scan(). See comments there.
    bool should_rescan_primary(
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
      const PrimaryBackfillInterval& backfill_info) const;

    // the result_t is intermediary between {remove,update}_on_peers() and
    // updating ReplicaBackfillIntervals in
    // trim_backfilled_object_from_intervals. This step is important
    // because it affects the main loop's condition, and thus deserves to be
    // exposed instead of being called deeply from {remove,update}_on_peers().
    struct [[nodiscard]] result_t {
      std::set<pg_shard_t> pbi_targets;
      hobject_t new_last_backfill_started;
    };
    void trim_backfilled_object_from_intervals(
      result_t&&,
      hobject_t& last_backfill_started,
      std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info);
    result_t remove_on_peers(const hobject_t& check);
    result_t update_on_peers(const hobject_t& check);
  };

  struct PrimaryScanning : sc::state<PrimaryScanning, BackfillMachine>,
                           StateHelper<PrimaryScanning> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<PrimaryScanned>,
      sc::custom_reaction<ReplicaScanned>,
      sc::transition<RequestDone, Done>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    explicit PrimaryScanning(my_context);
    sc::result react(ObjectPushed);
    // collect scanning result and transit to Enqueuing.
    sc::result react(PrimaryScanned);
    // late, see ReplicasScanning::react(SuspendBackfill)
    sc::result react(const ReplicaScanned&) {
      return discard_event();
    }
    sc::result react(SuspendBackfill);
    sc::result react(Triggered);
  };

  struct ReplicasScanning : sc::state<ReplicasScanning, BackfillMachine>,
                            StateHelper<ReplicasScanning> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<ReplicaScanned>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<RequestDone, Done>,
      sc::transition<sc::event_base, Crashed>>;
    explicit ReplicasScanning(my_context);
    // collect scanning result; if all results are collected, transition
    // to Enqueuing will happen.
    sc::result react(ObjectPushed);
    sc::result react(ReplicaScanned);
    sc::result react(SuspendBackfill);
    sc::result react(Triggered);

    // indicate whether a particular peer should be scanned to retrieve
    // ReplicaBackfillInterval for new range of hobject_t namespace.
    // true when bi.objects is exhausted, replica bi's end is not MAX,
    // and primary bi'begin is further than the replica's one.
    static bool replica_needs_scan(
      const ReplicaBackfillInterval& replica_backfill_info,
      const PrimaryBackfillInterval& local_backfill_info);

  private:
    std::set<pg_shard_t> waiting_on_backfill;
  };

  struct Waiting : sc::state<Waiting, BackfillMachine>,
                   StateHelper<Waiting> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<ReplicaScanned>,
      sc::transition<RequestDone, Done>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    explicit Waiting(my_context);
    sc::result react(ObjectPushed);
    // late, see ReplicasScanning::react(SuspendBackfill)
    sc::result react(const ReplicaScanned&) {
      return discard_event();
    }
    sc::result react(SuspendBackfill);
    sc::result react(Triggered);
  };

  struct Done : sc::state<Done, BackfillMachine>,
                StateHelper<Done> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<ReplicaScanned>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    explicit Done(my_context);
    // late, see ReplicasScanning::react(SuspendBackfill)
    sc::result react(const ReplicaScanned&) {
      return discard_event();
    }
    sc::result react(SuspendBackfill) {
      return discard_event();
    }
    // the PG was not backfilling any more when we said that we are done
    sc::result react(Triggered);
  };

  struct BudgetBlocked : sc::state<BudgetBlocked, BackfillMachine>,
                         StateHelper<BudgetBlocked> {
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<ReplicaScanned>,
      sc::custom_reaction<BudgetAvailable>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    explicit BudgetBlocked(my_context ctx);
    // of a push that a client write started, see enqueue_standalone_push()
    sc::result react(ObjectPushed);
    // late, see ReplicasScanning::react(SuspendBackfill)
    sc::result react(const ReplicaScanned&) {
      return discard_event();
    }
    sc::result react(BudgetAvailable);
    sc::result react(SuspendBackfill);
    sc::result react(Triggered);
  };

  BackfillState(BackfillListener& backfill_listener,
                std::unique_ptr<PeeringFacade> peering_state,
                std::unique_ptr<PGFacade> pg);
  ~BackfillState();

  void process_event(
    boost::intrusive_ptr<const sc::event_base> evt) {
    backfill_machine.process_event(*std::move(evt));
  }

  void enqueue_standalone_push(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);
  /// Do not move last_backfill past obj before it has been pushed: a call of
  /// enqueue_standalone_push() follows
  void expect_standalone_push(const hobject_t &obj);
  /// An unfound object is going to be deleted. A target ignores the log entry
  /// (LOST_DELETE) if the object is beyond its last_backfill, and keeps the
  /// copy that it may have. So do not move last_backfill past obj, not even
  /// if Enqueuing comes to it meanwhile. Call this before the entry is sent,
  /// and on_lost_delete_logged() once it is in the PG log.
  void expect_lost_delete(const hobject_t &obj);
  /// Delete obj from the targets that have ignored the entry, unless
  /// Enqueuing still has to come to it, and does that itself
  void on_lost_delete_logged(const hobject_t &obj, const eversion_t &v);

  /// A client write has changed obj, and the targets get this write. Those
  /// whose last_backfill has not passed obj yet count it together with obj.
  /// PeeringState::apply_op_stats() does it for the others.
  void apply_stats(const hobject_t& obj, const object_stat_sum_t& delta_stats);

  /// Call this before the PG log is trimmed up to trim_to. Our list of the
  /// primary's objects is brought up to date with the entries of the log. This
  /// takes from it what the list does not have yet, before it is gone. A
  /// suspended backfill does not do that, it scans the primary again later.
  void on_log_trim(const eversion_t& trim_to);

  void post_event(boost::intrusive_ptr<const sc::event_base> evt) {
    backfill_machine.post_event(*std::move(evt));
  }

  bool is_triggered() const {
    return backfill_machine.triggering_event() != nullptr;
  }

  bool is_suspended() const {
    return backfill_suspend_state.suspended;
  }

  hobject_t get_last_backfill_started() const {
    return last_backfill_started;
  }

  void backfill_target_done() {
    ceph_assert(replicas_in_backfill > 0);
    replicas_in_backfill--;
    if (!replicas_in_backfill) {
      backfill_machine.process_event(RequestDone{});
    }
  }
private:
  struct backfill_suspend_state_t {
    bool suspended = false;
    bool should_go_enqueuing = false;
  } backfill_suspend_state;
  void on_suspended() {
    ceph_assert(!is_suspended());
    backfill_suspend_state = {true, false};
  }
  bool on_resumed() {
    auto go_enqueuing = backfill_suspend_state.should_go_enqueuing;
    backfill_suspend_state = {false, false};
    return go_enqueuing;
  }
  void go_enqueuing_on_resume() {
    ceph_assert(is_suspended());
    backfill_suspend_state.should_go_enqueuing = true;
  }
  /// brings backfill_info up to date with the entries of the PG log and of the
  /// projected log, or adds them to changes_during_scan
  void take_log_entries();
  /// changes backfill_info as the log entry says
  void apply_log_entry(const pg_log_entry_t& e);

  hobject_t last_backfill_started;
  PrimaryBackfillInterval backfill_info;
  /// Set while the primary is being scanned: the log entries that the new list
  /// may miss and that are not in the log any more. backfill_info.version is
  /// that of the last one.
  std::optional<std::vector<pg_log_entry_t>> changes_during_scan;
  /// see expect_lost_delete(): those that Enqueuing had not come to by then
  std::set<hobject_t> expected_lost_deletes;
  std::map<pg_shard_t, ReplicaBackfillInterval> peer_backfill_info;
  BackfillMachine backfill_machine;
  std::unique_ptr<ProgressTracker> progress_tracker;
  size_t replicas_in_backfill = 0;
};

// BackfillListener -- an interface used by the backfill FSM to request
// low-level services like issueing `MOSDPGPush` or `MOSDPGBackfillRemove`.
// The goals behind the interface are: 1) unittestability; 2) possibility
// to retrofit classical OSD with BackfillState. For the second reason we
// never use `seastar::future` -- instead responses to the requests are
// conveyed as events; see ObjectPushed as an example.
struct BackfillState::BackfillListener {
  virtual void request_replica_scan(
    const pg_shard_t& target,
    const hobject_t& begin,
    const hobject_t& end) = 0;

  virtual void request_primary_scan(
    const hobject_t& begin) = 0;

  virtual void enqueue_push(
    const hobject_t& obj,
    const eversion_t& v,
    const std::vector<pg_shard_t> &peers) = 0;

  /// Returns false if the target has to keep the object
  virtual bool enqueue_drop(
    const pg_shard_t& target,
    const hobject_t& obj,
    const eversion_t& v) = 0;

  virtual void maybe_flush() = 0;

  virtual void update_peers_last_backfill(
    const hobject_t& new_last_backfill) = 0;

  virtual bool budget_available() const = 0;

  virtual void backfilled() = 0;

  virtual void request_budget_retry() = 0;

  virtual ~BackfillListener() = default;
};

// PeeringFacade -- a facade (in the GoF-defined meaning) simplifying
// the interface of PeeringState. The motivation is to have an inventory
// of behaviour that must be provided by a unit test's mock.
struct BackfillState::PeeringFacade {
  virtual hobject_t earliest_backfill() const = 0;
  virtual const std::set<pg_shard_t>& get_backfill_targets() const = 0;
  virtual const hobject_t& get_peer_last_backfill(pg_shard_t peer) const = 0;
  virtual eversion_t get_pg_committed_to() const = 0;
  virtual const eversion_t& get_log_tail() const = 0;

  // the performance impact of `std::function` has not been considered yet.
  // If there is any proof (from e.g. profiling) about its significance, we
  // can switch back to the template variant.
  using scan_log_func_t = std::function<void(const pg_log_entry_t&)>;
  virtual void scan_log_after(eversion_t, scan_log_func_t) const = 0;

  virtual bool is_backfill_target(pg_shard_t peer) const = 0;
  virtual void update_complete_backfill_object_stats(const hobject_t &hoid,
                                             const pg_stat_t &stats) = 0;
  virtual bool is_backfilling() const = 0;
  virtual void prepare_backfill_for_missing(
    const hobject_t &soid,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers) = 0;
  virtual const pg_pool_t& get_pool() const = 0;
  virtual ~PeeringFacade() {}
};

// PGFacade -- a facade (in the GoF-defined meaning) simplifying the huge
// interface of crimson's PG class. The motivation is to have an inventory
// of behaviour that must be provided by a unit test's mock.
struct BackfillState::PGFacade {
  virtual const eversion_t& get_projected_last_update() const = 0;
  virtual const PGLog::IndexedLog& get_projected_log() const = 0;

  virtual std::ostream &print(std::ostream &out) const = 0;
  virtual ~PGFacade() {}
};
std::ostream &operator<<(std::ostream &out, const BackfillState::PGFacade &pg);

class BackfillState::ProgressTracker {
  enum class op_stage_t {
    enqueued_push,
    enqueued_drop,
    completed_push,
    // the targets had it already
    kept,
  };

  struct registry_item_t {
    op_stage_t stage;
    // is added to those of the targets when last_backfill gets here
    object_stat_sum_t stats;
  };

  BackfillMachine& backfill_machine;
  std::map<hobject_t, registry_item_t> registry;
  // count of registry entries at enqueued_push stage, awaiting ObjectPushed.
  size_t num_pending_pushes = 0;

  BackfillState& backfill_state() {
    return backfill_machine.backfill_state;
  }
  PeeringFacade& peering_state() {
    return *backfill_machine.peering_state;
  }
  BackfillListener& backfill_listener() {
    return backfill_machine.backfill_listener;
  }
  PGFacade& pg() {
    return *backfill_machine.pg;
  }
  void count_on_targets(const hobject_t&, const object_stat_sum_t&);

public:
  ProgressTracker(BackfillMachine& backfill_machine)
    : backfill_machine(backfill_machine) {
  }

  bool tracked_objects_completed() const;

  // true when no push operations are awaiting ObjectPushed completion.
  bool tracked_pushes_completed() const {
    return num_pending_pushes == 0;
  }

  bool enqueue_push(const hobject_t&);
  void enqueue_drop(const hobject_t&);
  // Enqueuing goes past an object that no target needs
  void keep(const hobject_t&);
  void apply_stats(const hobject_t&, const object_stat_sum_t& delta_stats);
  void complete_to(
    const hobject_t&, const object_stat_sum_t&, bool may_push_to_max);

  // drain all remaining entries from the registry, updating stats. None of
  // them is a push that has not completed.
  void complete_drops();
};

} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::BackfillState::PGFacade>
  : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::osd::BackfillState::BudgetBlocked>
  : fmt::ostream_formatter {};
#endif

