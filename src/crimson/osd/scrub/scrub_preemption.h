// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>

#include <fmt/format.h>

namespace crimson::osd::scrub {

/**
 * preemption_data_t
 *
 * The preemption state of the chunk being scrubbed, and the 'budget' of
 * preemptions it is still allowed.
 *
 * A port of the classic OSD's PgScrubber::preemption_data_t, and used in
 * the same way:
 *
 * On the primary:
 * - reset() reloads the budget (osd_scrub_max_preemptions). Called when a
 *   scrub session starts, and whenever a chunk is completed. I.e. - the
 *   budget is per chunk, not per scrub session.
 * - adjust_parameters() is called at the start of each attempt at a chunk.
 *   If the previous attempt was preempted, the budget is charged, and the
 *   divisor to apply to the size of the chunk is doubled. The chunk is then
 *   marked as preemptable, as long as the budget is not exhausted.
 * - do_preempt() is called on behalf of a client write that targets the
 *   chunk, if the chunk is_preemptable(). The chunk is then abandoned, and
 *   re-tried (smaller).
 * - disable_and_test() is called once all the scrub maps of the chunk were
 *   collected. From that point on the chunk cannot be preempted.
 *
 * On a replica:
 * - force_preemptability() sets the state as instructed by the primary;
 * - do_preempt() is called when a replicated write targets the range being
 *   scanned.
 *
 * Unlike the classic implementation, no locking is required: all accesses
 * are made from the core the PG is assigned to.
 */
class preemption_data_t {
 public:
  /// the source of the per-chunk limit on the number of preemptions
  using max_preemptions_fn_t = std::function<uint64_t()>;

  explicit preemption_data_t(max_preemptions_fn_t max_preemptions)
      : m_max_preemptions{std::move(max_preemptions)}
      , m_left{m_max_preemptions()}
  {}

  preemption_data_t(const preemption_data_t&) = delete;
  preemption_data_t(preemption_data_t&&) = delete;

  [[nodiscard]] bool is_preemptable() const { return m_preemptable; }

  [[nodiscard]] bool was_preempted() const { return m_preempted; }

  /// the factor by which the size of the chunk should be reduced
  [[nodiscard]] size_t chunk_divisor() const { return m_size_divisor; }

  /// the number of times the current chunk may still be preempted
  [[nodiscard]] uint64_t preemptions_left() const { return m_left; }

  /**
   * mark the chunk as preempted, if that is allowed.
   * \returns true if the chunk was not already marked, and is now.
   */
  bool do_preempt()
  {
    if (m_preempted || !m_preemptable) {
      return false;
    }
    m_preempted = true;
    return true;
  }

  /// same as 'do_preempt()' but w/o checks (as once a replica
  /// was preempted, we cannot continue)
  void replica_preempted() { m_preempted = true; }

  /// used by a replica to set preemptability state according to the Primary's
  /// request
  void force_preemptability(bool is_allowed)
  {
    m_preempted = false;
    m_preemptable = is_allowed;
  }

  /// close the 'preemption window', and report whether the chunk was
  /// preempted while that window was open
  bool disable_and_test()
  {
    m_preemptable = false;
    return m_preempted;
  }

  /// forget the current chunk, and reload the budget
  void reset()
  {
    m_preemptable = false;
    m_preempted = false;
    m_left = m_max_preemptions();
    m_size_divisor = 1;
  }

  /// to be called when starting a new attempt at a chunk
  void adjust_parameters()
  {
    if (m_preempted) {
      m_preempted = false;
      m_preemptable = adjust_left();
    } else {
      m_preemptable = are_preemptions_left();
    }
  }

 private:
  bool m_preemptable{false};
  bool m_preempted{false};

  /// the number of preemptions allowed (per chunk) before we start blocking
  max_preemptions_fn_t m_max_preemptions;
  uint64_t m_left;
  size_t m_size_divisor{1};

  bool are_preemptions_left() const { return m_left > 0; }

  bool adjust_left()
  {
    if (m_left > 0) {
      --m_left;
      m_size_divisor *= 2;
    }
    return m_left > 0;
  }
};

}  // namespace crimson::osd::scrub

template <>
struct fmt::formatter<crimson::osd::scrub::preemption_data_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const crimson::osd::scrub::preemption_data_t& pd,
              FormatContext& ctx) const
  {
    return fmt::format_to(
        ctx.out(), "preemptable:{} preempted:{} left:{} divisor:{}",
        pd.is_preemptable(), pd.was_preempted(), pd.preemptions_left(),
        pd.chunk_divisor());
  }
};
