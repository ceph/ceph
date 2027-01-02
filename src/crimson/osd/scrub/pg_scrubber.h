// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include <boost/intrusive/set.hpp>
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
  seastar::shared_promise<> p;
  /// identifies this specific reservation of the range. See
  /// PGScrubber::is_range_reserved().
  uint64_t serial{0};
  /**
   * Set when the chunk is preempted by a client write: client writes are
   * no longer held back by the range ('p' was already resolved).
   * The range is still 'reserved', though: the chunk still holds the PG's
   * background_process_lock, and may still have scans in progress.
   */
  bool freed{false};
};

class PGScrubber;

/**
 * write_admission_t
 *
 * The registration of a client write with the scrubber, from the moment
 * the write passes the scrub gate (PGScrubber::wait_scrub()) and until
 * its log entry can be found in the PG's projected log.
 *
 * Passing the gate and logging the write are not one step: an admitted
 * write must still lock and load its object, and execute, before it is
 * assigned a version. A chunk reserving its range in that window would not
 * find the write in the log, and the shards might then scan the object on
 * either side of the write. That is why ScrubReserveRange waits for the
 * writes registered in its range before fixing the version to scrub.
 *
 * Owned by the client request. The registration is dropped by release(),
 * or when the object is destroyed (e.g. when the request is interrupted).
 */
class write_admission_t : public boost::intrusive::set_base_hook<> {
  friend class PGScrubber;
  PGScrubber *scrubber{nullptr};
  hobject_t hoid;

 public:
  write_admission_t() = default;
  write_admission_t(const write_admission_t &) = delete;
  write_admission_t &operator=(const write_admission_t &) = delete;
  ~write_admission_t() { release(); }

  bool is_registered() const { return scrubber != nullptr; }
  void release();

  struct key_of_t {
    using type = hobject_t;
    const type &operator()(const write_admission_t &w) const {
      return w.hoid;
    }
  };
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
  friend class write_admission_t;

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

  /// the preemption state of the chunk being scrubbed (primary), or of the
  /// chunk scan requested by the primary (replica).
  preemption_data_t m_preemption_data;

  /**
   * Replica only: the chunk scan requested by the primary, from the moment
   * the request was received (i.e. possibly before the scan itself has
   * started) and until that scan is done.
   */
  struct replica_chunk_t {
    hobject_t begin;
    hobject_t end;
    /// the scan is of the range as of this version: all writes up to it
    /// are waited for before scanning.
    eversion_t version;
  };
  std::optional<replica_chunk_t> m_replica_chunk;

  /// the serial number given to the last reservation of a range
  uint64_t m_last_range_serial{0};

  /// the client writes that are past the scrub gate, but not yet in the
  /// projected log. See write_admission_t.
  using inflight_writes_t = boost::intrusive::multiset<
    write_admission_t,
    boost::intrusive::key_of_value<write_admission_t::key_of_t>>;
  inflight_writes_t m_inflight_writes;

  /// signalled whenever ScrubReserveRange should re-evaluate its wait for
  /// in-flight writes: a write admission was released, or the reserved
  /// range is no more.
  seastar::condition_variable m_inflight_writes_cv;

  /// is any object in [begin, end) the target of a registered (i.e.
  /// admitted, but not yet logged) client write?
  bool has_inflight_writes(const hobject_t &begin, const hobject_t &end) const;

  /// is the range reserved by the reservation identified by 'serial' still
  /// held? (it is not, if the chunk was abandoned)
  bool is_range_reserved(uint64_t serial) const {
    return blocked && blocked->serial == serial;
  }

  /**
   * write_blocked_by_scrub
   *
   * Must the write-ordered op targeting 'soid' wait for the chunk being
   * scrubbed? Mirrors the classic PgScrubber::write_blocked_by_scrub():
   * - the op is not affected if its object is not in the chunk;
   * - if the chunk may still be preempted, the op preempts it. The chunk
   *   is marked as preempted, and its range is freed: this op, and all the
   *   following ones, may proceed. The scrub will discard whatever was
   *   collected for the chunk, and re-try it (as a smaller chunk);
   * - otherwise (the number of preemptions allowed for the chunk was
   *   exhausted, or its scrub maps were already collected) - the op waits.
   */
  bool write_blocked_by_scrub(const hobject_t &soid);

  /**
   * the scrub-gate check performed for a write-ordered op. If the op may
   * proceed (see write_blocked_by_scrub()), it is registered as an
   * in-flight write, and 'true' is returned.
   * Never suspends: the check and the registration are one step.
   */
  bool try_admit_write(const hobject_t &hoid, write_admission_t &admission);

  /// the slow path of wait_scrub(): wait for the chunk to complete, then
  /// re-check (as a new chunk might have reserved the range by then).
  ifut<> wait_for_chunk(hobject_t hoid, write_admission_t &admission);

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

  /// enqueue a manually requested scrub (called by admin command)
  void enqueue_scrub_requested(bool deep, bool repair = false);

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

  /**
   * wait_scrub
   *
   * The scrub 'gate' every client op passes before locking its object.
   * A write-ordered op targeting an object in the chunk being scrubbed
   * either preempts that chunk, or is blocked until that chunk is done
   * (see write_blocked_by_scrub()). Other ops (i.e. reads) are not
   * checked, as in the classic OSD (see PrimaryLogPG::do_op()).
   *
   * A write-ordered op that is let through is registered in 'admission'.
   * The caller must hold on to that registration until the op's log entry
   * is in the projected log (or the op is done). See write_admission_t.
   */
  ifut<> wait_scrub(
    PGScrubber::BlockingEvent::TriggerI&& trigger,
    const hobject_t &hoid,
    bool write_ordered,
    write_admission_t *admission);

  /// replica: the primary has requested a scan of [begin, end) as of
  /// 'version'
  void on_replica_scan_request(
    const hobject_t &begin,
    const hobject_t &end,
    eversion_t version,
    bool allow_preemption);

  /// replica: the requested chunk scan was completed (or dropped)
  void on_replica_scan_done();

  /**
   * maybe_preempt_replica_scrub
   *
   * Replica only. To be called for each replicated write, before it is
   * applied. If the object written is in the range the primary has asked us
   * to scan, and the primary allowed that scan to be preempted, the scan
   * is marked as preempted. It will stop at its next step, and will tell the
   * primary so (MOSDRepScrubMap::preempted).
   *
   * Only a write that is newer than the version the scan was requested for
   * preempts it: the older ones are those the scan is told to wait for, and
   * may reach us after the scan request did (the two travel through
   * different pipelines).
   *
   * The write itself is never held back.
   */
  void maybe_preempt_replica_scrub(const hobject_t &soid, eversion_t version);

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

  /// Dump the scheduling state, the flags of the active scrub session (if
  /// any), and the two scheduling targets (part of the 'scrubber' section
  /// of 'pg query'). Matches the Classic OSD fields.
  void dump_schedule(ceph::Formatter* f) const;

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

  /// are any of the chunk's SnapMapper checks, or of its digest updates,
  /// still in progress?
  bool has_pending_digest_updates() const {
    return m_digest_updates_pending != 0;
  }

  /// called by each SnapMapper check, and by each digest update, when done
  void on_digest_update_complete(uint64_t generation);

  /**
   * start_digest_updates
   *
   * Start the digest updates recorded by emit_chunk_result() for the
   * current chunk. Must only be called when none of the chunk's SnapMapper
   * checks is still in progress: a digest update of a clone modifies the
   * SnapMapper entry of that clone.
   *
   * @return whether there are digest updates to wait for
   */
  bool start_digest_updates();

  /// Check if scrub should abort due to noscrub/nodeep-scrub flags
  bool should_abort() const;

  /// Verify if scrub should continue or abort, handling epoch tracking
  bool verify_against_abort(epoch_t epoch_to_verify);

  /// Handle mid-scrub abort by re-enqueuing the job
  void on_mid_scrub_abort(delay_cause_t issue);

  /// a clone, and the snaps it should be mapped to in the SnapMapper
  using clone_snaps_t = std::pair<hobject_t, std::set<snapid_t>>;

  /**
   * clones_to_check
   *
   * Extract, from the local scrub map of a chunk, the clones in that
   * chunk and the snaps each of them belongs to - according to the
   * snapset stored in the SS_ATTR of the matching head object. These are
   * the entries the local SnapMapper is expected to hold.
   */
  std::vector<clone_snaps_t> clones_to_check(const ScrubMap &map) const;

  /**
   * scan_snaps
   *
   * Primary only. Validate the local SnapMapper against the chunk's
   * snapsets (see clones_to_check()), repairing any discrepancy.
   *
   * Called once all the maps of the chunk are in, and the chunk can no
   * longer be discarded. One ScrubSnapMapperRepair operation is started
   * per clone. The chunk is not done until all of them are. Moreover: the
   * chunk's digest updates, recorded by emit_chunk_result(), are only
   * started once all the checks are done (must be called after
   * emit_chunk_result(), which resets the count of operations in progress).
   *
   * (a replica checks its SnapMapper as part of its chunk scan - see
   * ScrubScan::run())
   *
   * @param map  The local shard's scrub map for the current chunk
   */
  void scan_snaps(const ScrubMap &map);

  /// Metrics for the last or current scrub session
  /// Persists across state transitions so it can be queried after scrub completes
  std::unique_ptr<ScrubMetrics> m_last_scrub_metrics;

  /// Track scrub start time to calculate duration
  std::optional<ScrubTimePoint> m_scrub_start_time;

  /// Track the total number of objects scrubbed across all chunks
  int64_t m_objects_scrubbed_in_chunk{0};

  /// the number of operations started for the current chunk and not yet
  /// completed. These are, first, the SnapMapper checks & repairs; then,
  /// once all of those are done, the digest updates.
  unsigned m_digest_updates_pending{0};
  uint64_t m_digest_updates_generation{0};

  /// the digest updates of the current chunk, waiting for the chunk's
  /// SnapMapper checks to complete
  std::vector<digest_update_t> m_digest_updates_to_start;

  /// Track the total number of items fixed during repair scrub (object copies + stat corrections)
  int m_fixed_count{0};
  /// Track the number of object copies marked missing for recovery
  int m_objects_repaired{0};

  /// Accumulated missing/inconsistent/error counts across all chunks.
  /// Emitted once in emit_scrub_result to match classic OSD's scrub_finish() summary.
  int m_total_missing_count{0};
  int m_total_inconsistent_count{0};
  int m_total_error_count{0};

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
  /// Clears `m_queued_or_active` and restarts snap-trimming, which is
  /// deferred for as long as that flag is set
  void clear_queued_or_active();

private:
  DoutPrefixProvider &get_dpp() override { return dpp; }
  preemption_data_t &get_preemptor() override { return m_preemption_data; }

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
   */
  void log_object_errors(const inconsistent_obj_wrapper& obj_error,
                         const hobject_t& hoid);

  /**
   * log_snapset_errors
   *
   * Log detailed error messages for an inconsistent snapset to the cluster log.
   * This matches the classic OSD behavior where snapset errors are logged
   * with specific details about what's wrong (missing clones, unexpected clones, etc).
   *
   * @param snapset_error The inconsistent snapset with error details
   */
  void log_snapset_errors(
    const inconsistent_snapset_wrapper& snapset_error,
    const std::map<hobject_t, hobject_t>& object_hoids);

  /**
   * scrub_process_inconsistent
   *
   * Process inconsistent objects found during scrub and initiate repairs.
   * Similar to classic OSD's ScrubBackend::scrub_process_inconsistent().
   * Spawns async repair operations in the background.
   *
   * @param object_errors Vector of inconsistent objects with error details
   * @param object_hoids Map from full hobject_t to hobject_t with correct hash
   * @return Number of object copies being repaired
   */
  int scrub_process_inconsistent(
    const std::vector<inconsistent_obj_wrapper>& object_errors,
    const std::map<hobject_t, hobject_t>& object_hoids);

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
        "blocked_range[{} -> {}{}]",
        r.begin,
        r.end,
        r.freed ? " (freed)" : "");
  }
};

} // namespace fmt
