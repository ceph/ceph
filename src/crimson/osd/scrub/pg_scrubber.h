// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include <boost/intrusive/set.hpp>

#include <seastar/core/condition-variable.hh>

#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "scrub_machine.h"

namespace crimson::osd {
class PG;
class ScrubScan;
class ScrubFindRange;
class ScrubReserveRange;
}

namespace crimson::osd::scrub {

struct blocked_range_t {
  hobject_t begin;
  hobject_t end;
  seastar::shared_promise<> p;
  /// identifies this specific reservation of the range. See
  /// PGScrubber::is_range_reserved().
  uint64_t serial{0};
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

class PGScrubber : public crimson::BlockerT<PGScrubber>, ScrubContext {
  friend class ::crimson::osd::ScrubScan;
  friend class ::crimson::osd::ScrubFindRange;
  friend class ::crimson::osd::ScrubReserveRange;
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
   * the scrub-gate check performed for a write-ordered op. If the op may
   * proceed, it is registered as an in-flight write, and 'true' is
   * returned. Never suspends: the check and the registration are one step.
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

  static inline bool is_scrub_message(Message &m) {
    switch (m.get_type()) {
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
      return true;
    default:
      return false;
    }
    return false;
  }

  PGScrubber(PG &pg);

  /// setup scrub machine state
  void initiate() { machine.initiate(); }

  /// notify machine on primary that PG is active+clean
  void on_primary_active_clean();

  /// notify machine on replica that PG is active
  void on_replica_activate();

  /// notify machine of interval change
  void on_interval_change();

  /// notify machine that PG has committed up to versino v
  void on_log_update(eversion_t v);

  /// notify scrubber that a rep-op transaction at version v has been
  /// submitted to the object store (before commit).  Must be paired with
  /// a subsequent on_log_update(v) call once the transaction commits.
  void on_rep_op_submitted(eversion_t v);

  /// handle scrub request
  void handle_scrub_requested(bool deep);


  /// handle other scrub message
  void handle_scrub_message(Message &m);

  /// notify machine of a mutation of on_object resulting in delta_stats
  void handle_op_stats(
    const hobject_t &on_object,
    object_stat_sum_t delta_stats);

  /**
   * wait_scrub
   *
   * The scrub 'gate' every client op passes before locking its object.
   * A write-ordered op targeting an object in the chunk being scrubbed
   * is blocked until that chunk is done. Other ops (i.e. reads) are not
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

private:
  DoutPrefixProvider &get_dpp() final { return dpp; }

  void notify_scrub_start(bool deep) final;
  void notify_scrub_end(bool deep) final;

  const std::set<pg_shard_t> &get_ids_to_scrub() const final;

  chunk_validation_policy_t get_policy() const final;

  void request_range(const hobject_t &start) final;
  void reserve_range(const hobject_t &start, const hobject_t &end) final;
  void release_range() final;
  void scan_range(
    pg_shard_t target,
    eversion_t version,
    bool deep,
    const hobject_t &start,
    const hobject_t &end) final;
  bool await_update(const eversion_t &version) final;
  void generate_and_submit_chunk_result(
    const hobject_t &begin,
    const hobject_t &end,
    bool deep) final;
  void emit_chunk_result(
    const request_range_result_t &range,
    chunk_result_t &&result) final;
  void emit_scrub_result(
    bool deep,
    object_stat_sum_t scrub_stats) final;
};

};

template <>
struct fmt::formatter<crimson::osd::scrub::blocked_range_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &range, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "{}~{}",
      range.begin,
      range.end);
  }
};
