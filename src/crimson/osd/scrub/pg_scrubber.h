// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include <fmt/format.h>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/shared_future.hh>

#include "crimson/common/operation.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "msg/Message.h"
#include "osd/scrubber_common.h"
#include "scrub_machine.h"
#include "osd/scrubber/scrub_job.h"
#include "scrub_queue.h"
#include "osd/scrubber/scrub_resources.h"

namespace crimson::osd {
class PG;
class ScrubScan;
class ScrubFindRange;
class ScrubReserveRange;
class ScrubSleep;
}

namespace crimson::osd::scrub {

using PG = crimson::osd::PG;

class ScrubMetrics;

struct blocked_range_t {
  hobject_t begin;
  hobject_t end;
  /// the ScrubReserveRange that blocked it
  const void *owner;
  seastar::shared_promise<> p;
};

/**
 * the scrub operation flags. Primary only.
 * Set at scrub start. Checked in multiple locations - mostly
 * at finish.
 */
struct scrub_flags_t {

  unsigned int priority{0};

  /**
   * set by set_op_parameters() for deep scrubs, if the hardware
   * supports auto repairing and osd_scrub_auto_repair is enabled.
   */
  bool auto_repair{false};

  /// this flag indicates that we are scrubbing post repair to verify everything
  /// is fixed (otherwise - PG_STATE_FAILED_REPAIR will be asserted.)
  /// Update (July 2024): now reflects an 'after-repair' urgency.
  bool check_repair{false};

  /// checked at the end of the scrub, to possibly initiate a deep-scrub
  bool deep_scrub_on_error{false};

  /// set when an operator-requested shallow scrub discards the stored deep-scrub
  /// error details; used to also zero the pg-stat error counters at scrub end
  bool deep_errors_cleared{false};
};

class PGScrubber : public crimson::BlockerT<PGScrubber>, ScrubContext {
  friend class ::crimson::osd::ScrubScan;
  friend class ::crimson::osd::ScrubFindRange;
  friend class ::crimson::osd::ScrubReserveRange;
  friend class ::crimson::osd::ScrubSleep;

  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;
  template <typename T = void>
  using ifut =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;

  PG &pg;

  /// PG alias for logging in header functions
  DoutPrefixProvider &dpp;

  ScrubMachine machine;

  std::optional<blocked_range_t> blocked;

  /// the targets of the running copy_froms and the objects of the other
  /// running writes, see running_write_t
  std::multiset<hobject_t> running_copies;
  std::multiset<hobject_t> running_writes;
  seastar::condition_variable write_done;

  std::optional<eversion_t> waiting_for_update;

  /* The highest version known to be durably applied to the local object
   * store, as reported by on_log_update() (which is only invoked once the
   * corresponding ObjectStore transaction has committed).  await_update()
   * must check against this instead of the in-memory pg log tail, since
   * log entries are appended to the pg log before the transaction commits
   * -- using the log tail there would let the scrub chunk scan race ahead
   * of an in-flight write. */
  eversion_t last_applied_durable;

  /* Versions of rep-op transactions that have been submitted to the
   * object store but whose commits have not yet been acknowledged via
   * on_log_update().  In a multi-shard Crimson OSD, transactions can
   * commit out of version order: a higher-versioned transaction may
   * complete before a lower-versioned one.  Tracking in-flight versions
   * prevents await_update(V) from being satisfied prematurely -- we must
   * ensure no pending write with version <= V exists before allowing a
   * scrub chunk scan to proceed. */
  std::set<eversion_t> pending_writes;

  /// the sub-object that manages this PG's scheduling parameters.
  /// An Optional instead of a regular member, as we wish to directly
  /// control the order of construction/destruction.
  std::optional<ScrubJob> m_scrub_job;
  /**
   * once we acquire the local OSD resource, this is set to a wrapper that
   * guarantees that the resource will be released when the scrub is done
   */
  std::unique_ptr<LocalResourceWrapper> m_local_osd_resource;
  bool m_queued_or_active{false};
  std::optional<SchedTarget> m_active_target;
  epoch_t m_epoch_start{0};  ///< the actual epoch when scrubbing started
  epoch_t m_last_aborted{0}; ///< epoch of last abort to avoid duplicate resets
  scrub_flags_t m_flags;
  bool m_is_deep{false};
  bool m_is_repair{false};
  bool m_after_repair_scrub_required{false}; ///< schedule after_repair scrub after recovery
  enum class delay_both_targets_t { no, yes };

  template <typename E>
  void handle_event(E &&e)
  {
    LOG_PREFIX(PGScrubber::handle_event);
    SUBDEBUGDPP(osd, "handle_event: {}", dpp, e);
    machine.process_event(std::forward<E>(e));
  }

public:
  static constexpr const char *type_name = "PGScrubber";
  using Blocker = PGScrubber;
  void dump_detail(Formatter *f) const;
  spg_t get_pg_id() const;
  PG& get_pg() { return pg; }

  static inline bool is_scrub_message(Message &m) {
    switch (m.get_type()) {
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    case MSG_OSD_SCRUB_RESERVE:
      return true;
    default:
      return false;
    }
    return false;
  }

  static utime_t scrub_must_stamp() { return utime_t(1, 1); }
  PGScrubber(PG &pg);
  virtual ~PGScrubber();

  /// setup scrub machine state
  void initiate() { machine.initiate(); }

  /// notify machine on primary that PG is active+clean
  void on_primary_active_clean();

  /// notify machine on replica that PG is active
  void on_replica_activate();

  /// stop the scrubber on PG shutdown
  void stop();

  /// notify machine of interval change
  void on_interval_change();

  /// notify machine that PG has committed up to versino v
  void on_log_update(eversion_t v);

  /// notify scrubber that a rep-op transaction at version v has been
  /// submitted to the object store (before commit).  Must be paired with
  /// a subsequent on_log_update(v) call once the transaction commits.
  void on_rep_op_submitted(eversion_t v);

  /// notify scrubber that recovery has completed
  void recovery_completed();

  seastar::future<schedule_result_t> start_scrub(
    scrub_level_t s_or_d,
    OSDRestrictions osd_restrictions,
    ScrubPGPreconds pg_cond);

  /// handle scrub request (called by start_scrub when scheduler picks up a job)
  void handle_scrub_requested(bool deep);

  struct request_result_t {
    bool accepted = false;
    /// why the request was refused, or why the scrub can not start yet
    std::string reason;
  };
  /// enqueue a manually requested scrub (called by admin command)
  [[nodiscard]] request_result_t enqueue_scrub_requested(
    bool deep, bool repair = false);

  /// handle schedule-scrub command (test/debug only)
  void handle_schedule_scrub(bool deep, int64_t offset);

  /// is this scrub's urgency high enough, or must it reserve its replicas?
  [[nodiscard]] bool is_reservation_required() const;


  /// handle other scrub message
  void handle_scrub_message(Message &m);

  /// notify machine of a mutation of on_object resulting in delta_stats
  void handle_op_stats(
    const hobject_t &on_object,
    object_stat_sum_t delta_stats);

  /// async scrub reservation granted by singleton-side reserver callback
  void send_granted_by_reserver(const AsyncScrubResData& res_data);

  /// delay next retry of this PG after a replica reservation failure
  void flag_reservations_failure();

  /// maybe block an op trying to mutate hoid until chunk is complete
  ifut<> wait_scrub(
    PGScrubber::BlockingEvent::TriggerI&& trigger,
    const hobject_t &hoid);
  /// would wait_scrub() block?
  bool is_blocked(const hobject_t &hoid) const {
    return blocked && hoid >= blocked->begin && hoid < blocked->end;
  }

  /**
   * running_write_t
   *
   * Exists while a client's request changes an object. It has been past
   * wait_scrub(), but it can read for a long time before it gets a version. A
   * scrub cannot see it in the log, so it waits for it here.
   *
   * It waits after it has blocked the range, or it might never find a moment
   * without writes. But not for a copy_from: that waits for its source, which
   * can be blocked by this scrub, or by one that waits for a copy_from too.
   * The scrub waits for those before it blocks the range.
   */
  class running_write_t {
    PGScrubber &scrubber;
    std::multiset<hobject_t> &running;
    const std::multiset<hobject_t>::iterator it;
  public:
    /// hoid must not be blocked
    running_write_t(PGScrubber &scrubber, const hobject_t &hoid,
		    bool is_copy_from)
      : scrubber(scrubber),
	running(is_copy_from ?
		scrubber.running_copies : scrubber.running_writes),
	it(running.insert(hoid)) {
      ceph_assert(!scrubber.is_blocked(hoid));
    }
    running_write_t(const running_write_t&) = delete;
    running_write_t &operator=(const running_write_t&) = delete;
    ~running_write_t() {
      running.erase(it);
      scrubber.write_done.broadcast();
    }
  };

  /// Update scrub job scheduling (called when config changes or pool info changes)
  void update_scrub_job();
  /// Request a deep scrub to repair errors found in shallow scrub
  void request_rescrubbing();

  /// Get scrub store errors for SCRUBLS operation
  bool get_store_errors(const scrub_ls_arg_t& arg,
                        scrub_ls_result_t& res_inout) const;

  /// Check if scrub is queued or actively running
  bool is_queued_or_active() const {
    return m_queued_or_active;
  }

  /// Check if scrub is currently reserving replicas
  bool is_reserving_replicas() const;

  /// Debug / test control: enable/disable session publishing and test counters
  int asok_debug(std::string_view cmd,
                 std::string param,
                 ceph::Formatter* f,
                 std::stringstream& ss);

  /// Dump scrub metrics (if scrubbing is active)
  void dump_scrub_metrics(ceph::Formatter* f);

  /// Access to metrics for scrub machine states
  ScrubMetrics* get_scrub_metrics() {
    return m_last_scrub_metrics.get();
  }

  /// Get scrub sleep time in milliseconds (like classic OSD)
  std::chrono::milliseconds get_scrub_sleep_time() const;

  /// Return current scrub scheduling status for PG stats reporting
  pg_scrubbing_status_t get_schedule() const;
  ceph::timespan get_time_scrubbing() const;

  bool has_pending_digest_updates() const {
    return m_digest_updates_pending != 0;
  }

  void on_digest_update_complete(uint64_t generation);

  /// Check if scrub should abort due to noscrub/nodeep-scrub flags
  bool should_abort() const;

  /// Verify if scrub should continue or abort, handling epoch tracking
  bool verify_against_abort(epoch_t epoch_to_verify);

  /// Handle mid-scrub abort by re-enqueuing the job
  void on_mid_scrub_abort(delay_cause_t issue);

  /**
   * scan_snaps
   *
   * Validate the local SnapMapper against the authoritative snapset stored
   * in each head object's SS_ATTR, and repair any discrepancies.
   * Called on each shard after its scrub map is built, and before the primary
   * has the map: from then on a snap trim can change the clones of the chunk.
   *
   * @param map  The local shard's scrub map for the current chunk. Must live
   *             until the future is done.
   * @return resolves when all repairs are committed
   */
  ifut<> scan_snaps(const ScrubMap &map);

  /// Metrics for the last or current scrub session
  /// Persists across state transitions so it can be queried after scrub completes
  std::unique_ptr<ScrubMetrics> m_last_scrub_metrics;

  /// Track scrub start time to calculate duration
  std::optional<ScrubTimePoint> m_scrub_start_time;

  /// Track the total number of objects scrubbed across all chunks
  int64_t m_objects_scrubbed_in_chunk{0};

  unsigned m_digest_updates_pending{0};
  uint64_t m_digest_updates_generation{0};

  /// Track the total number of items fixed during repair scrub (object copies + stat corrections)
  int m_fixed_count{0};
  /// Track the number of object copies marked missing for recovery
  int m_objects_repaired{0};

  /// what a repair needs of a chunk
  struct deferred_repair_t {
    eversion_t scrubbed_at;  ///< last_update of the PG at that time
    std::vector<inconsistent_obj_wrapper> object_errors;
    std::map<hobject_t, hobject_t> object_hoids;
    std::map<hobject_t, chunk_result_t::shard_mismatches_t> shard_mismatches;
  };
  /// The chunks with errors, if the repair is only done when there are few
  /// of them: that is known at the end of the scrub.
  std::vector<deferred_repair_t> m_deferred_repairs;
  /// a deferred repair has left out an object that was written meanwhile
  bool m_skipped_changed_object{false};

  /// Accumulated missing/inconsistent/error counts across all chunks.
  /// Emitted once in emit_scrub_result to match classic OSD's scrub_finish() summary.
  int m_total_missing_count{0};
  int m_total_inconsistent_count{0};
  int m_total_error_count{0};

  /// what osd_scrub_auto_repair_num_errors limits
  int get_num_damaged_objects() const {
    return m_total_missing_count + m_total_inconsistent_count;
  }

  /// Test / debug sequence counter and publishing flag
  int32_t m_sessions_counter{0};
  bool m_publish_sessions{false};

  /// Store scrub results for retrieval by rados list-inconsistent-obj
  epoch_t m_scrub_epoch{0};
  // Dual-store approach matching classic OSD's shallow_db and deep_db
  // shallow_errors: cleared on every scrub, stores filtered shallow-only errors
  // deep_errors: cleared only on deep scrub, stores all errors
  std::vector<inconsistent_obj_wrapper> m_shallow_errors;
  std::vector<inconsistent_obj_wrapper> m_deep_errors;
  std::vector<inconsistent_snapset_wrapper> m_stored_snapset_errors;
  // Track the type of the last completed scrub for proper retrieval
  bool m_last_scrub_was_deep{false};

  /// Start sleep operation between chunks
  void start_chunk_sleep();

  void set_queued_or_active() {
    m_queued_or_active = true;
  }
  void clear_queued_or_active()
  {
    if (m_queued_or_active) {
      m_queued_or_active = false;
    }
  }

private:
  /// is one of the running writes in [begin, end)?
  static bool has_running(
    const std::multiset<hobject_t> &running,
    const hobject_t &begin, const hobject_t &end);
  ifut<> wait_for_running(
    const std::multiset<hobject_t> &running, hobject_t begin, hobject_t end);

  DoutPrefixProvider &get_dpp() override { return dpp; }

  void schedule_scrub_with_osd() override;
  void rm_from_osd_scrubbing() override;
  void clear_pgscrub_state() override;
  void notify_scrub_end(bool deep) override;

  void notify_scrub_start(bool deep) override;
  void requeue_penalized(
      scrub_level_t s_or_d,
      delay_both_targets_t delay_both,
      delay_cause_t cause,
      utime_t scrub_clock_now);
  seastar::future<bool> reserve_local(const SchedTarget& trgt);

  const std::set<pg_shard_t> &get_ids_to_scrub() const override;

  chunk_validation_policy_t get_policy() const override;

  void request_range(const hobject_t &start) override;
  void reserve_range(const hobject_t &start, const hobject_t &end) override;
  void release_range() override;

  /**
   * version_to_await
   *
   * An EC write that changes only part of a stripe is not sent to the data
   * shards it leaves alone.  Such a shard never sees the version of that
   * write, so it must wait for the last write to [start, end) that it took
   * part in.
   *
   * @param target  the shard about to be scanned
   * @param version the newest write to [start, end)
   * @return the version target has to apply before it scans the range
   */
  eversion_t version_to_await(
    pg_shard_t target,
    const eversion_t &version,
    const hobject_t &start,
    const hobject_t &end) const;
  void scan_range(
    pg_shard_t target,
    eversion_t version,
    bool deep,
    const hobject_t &start,
    const hobject_t &end) override;
  bool await_update(const eversion_t &version) override;
  void generate_and_submit_chunk_result(
    const hobject_t &begin,
    const hobject_t &end,
    bool deep) override;
  void emit_chunk_result(
    const request_range_result_t &range,
    chunk_result_t &&result) override;
  void emit_scrub_result(
    bool deep,
    object_stat_sum_t scrub_stats) override;

  /**
   * log_object_errors
   *
   * Log detailed error messages for an inconsistent object to the cluster log.
   * This matches the classic OSD behavior where individual object errors
   * are logged with specific details about what's wrong.
   *
   * @param obj_error The inconsistent object with error details
   * @param hoid      Full hobject_t (with hash) for the object — used to
   *                  produce the canonical oid string in log messages.
   * @param mismatches The shards that differ from the authoritative copy
   */
  void log_object_errors(
    const inconsistent_obj_wrapper& obj_error,
    const hobject_t& hoid,
    const chunk_result_t::shard_mismatches_t& mismatches);

  /// Log the messages of the snapset check to the cluster log
  void log_snapset_errors(const chunk_result_t &result);

  /**
   * scrub_process_inconsistent
   *
   * Process inconsistent objects found during scrub and initiate repairs.
   * Similar to classic OSD's ScrubBackend::scrub_process_inconsistent().
   * Spawns async repair operations in the background.
   *
   * @param object_errors Vector of inconsistent objects with error details
   * @param object_hoids Map from full hobject_t to hobject_t with correct hash
   * @param shard_mismatches The shards that differ from the authoritative copy
   * @param scrubbed_at Set if there may have been writes since the scrub of
   *                    these objects: skip the ones that have changed
   * @return Number of errors being repaired, counted as validate_chunk() does
   */
  int scrub_process_inconsistent(
    const std::vector<inconsistent_obj_wrapper>& object_errors,
    const std::map<hobject_t, hobject_t>& object_hoids,
    const std::map<hobject_t, chunk_result_t::shard_mismatches_t>&
      shard_mismatches,
    std::optional<eversion_t> scrubbed_at = std::nullopt);

  /// whether there is, or may have been, a write to the object after version
  bool may_have_changed_since(const hobject_t& oid, eversion_t version) const;

  /// the repair of m_deferred_repairs, or none if there are too many errors
  void process_deferred_repairs();

  /**
   * repair_object
   *
   * Repair a single object by marking it as missing on bad shards,
   * then triggering recovery if the primary has a bad copy.
   * Follows the classic OSD pattern from ScrubBackend::repair_object()
   * but uses Crimson's async PG::repair_object() to trigger recovery.
   *
   * @param soid Object to repair
   * @param auth_shard Authoritative shard with good copy
   * @param bad_shards Set of shards with bad/missing copies
   * @param version Object version for repair
   * @return Future that completes when repair is initiated
   */
  ::crimson::interruptible::interruptible_future<
    ::crimson::osd::IOInterruptCondition, void> repair_object(
    const hobject_t& soid,
    pg_shard_t auth_shard,
    const std::set<pg_shard_t>& bad_shards,
    uint64_t version);

  sched_conf_t populate_config_params() const;
  void update_targets(utime_t scrub_clock_now);
  void set_op_parameters(ScrubPGPreconds pg_cond);
  void cleanup_on_finish();
  void reset_internal_state();
  std::string_view registration_state() const;
  bool should_drop_message(Message &m) const;
  void handle_scrub_reserve_msgs(Message &m);

  /**
   * a text description of the current scrub mode (repair/deep-scrub/scrub)
   *
   * Note: based on PG_STATE_REPAIR, and not on m_is_repair. I.e. for
   * auto_repair will show as "deep-scrub" and not as "repair" (until the first
   * error is detected).
   */
  std::string_view m_mode_desc;

  void update_op_mode_text();

  std::string_view get_op_mode_text() const;

};

} // namespace crimson::osd::scrub

namespace fmt {

template <>
struct formatter<crimson::osd::scrub::blocked_range_t> {
  constexpr auto parse(format_parse_context& ctx) {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(const crimson::osd::scrub::blocked_range_t& r,
              FormatContext& ctx) const {
    return fmt::format_to(
        ctx.out(),
        "blocked_range[{} -> {}]",
        r.begin,
        r.end);
  }
};

} // namespace fmt
