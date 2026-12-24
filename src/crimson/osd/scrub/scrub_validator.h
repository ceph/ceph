// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/config_proxy.h"
#include "common/scrub_types.h"
#include "crimson/common/log.h"
#include "osd/osd_types.h"

namespace ECUtil {
class stripe_info_t;
}

namespace crimson::osd::scrub {

struct chunk_validation_policy_t {
  pg_shard_t primary;

  // osd_max_object_size
  size_t max_object_size;

  // osd_hit_set_namespace
  std::string hitset_namespace;

  // osd_deep_scrub_large_omap_object_key_threshold
  // osd_deep_scrub_large_omap_object_value_sum_threshold
  uint64_t omap_key_limit;
  size_t omap_bytes_limit;

  // PG identity and scrub mode description, used to generate classic-format
  // log messages in evaluate_snapset() (e.g. "scrub 1.0 ... : snaps.seq not set")
  spg_t pgid;
  std::string mode_desc;  // "scrub" or "deep-scrub"

  // True when this is a repair scrub.  Controls whether a digest mismatch
  // between the stored OI and the freshly-computed value is force-written
  // back (matches classic OSD should_fix_digest: force only in repair mode).
  bool is_repair{false};

  int64_t deep_scrub_update_digest_min_age{0};
  utime_t chunk_started{};

  // Stripe layout of an erasure coded pool, null for a replicated pool.  It
  // belongs to the PG's backend, which outlives every scrub.
  const ECUtil::stripe_info_t *ec_sinfo{nullptr};

  bool is_ec() const {
    return ec_sinfo != nullptr;
  }

  /// size on the given shard of an object with this logical size
  uint64_t logical_to_ondisk_size(uint64_t size, shard_id_t shard) const;

  /// True for an EC shard that can never be the primary.  It holds the
  /// object info but no other attribute, and an EC write that does not
  /// change its data leaves it alone.
  bool is_nonprimary_shard(shard_id_t shard) const;

  /// the version that shard should have according to the object info of an
  /// authoritative copy
  eversion_t get_expected_version(
    const object_info_t &auth_oi, shard_id_t shard) const;
};

using scrub_map_set_t = std::map<pg_shard_t, ScrubMap>;

/**
 * Digest values computed during deep scrub that need to be written back
 * to the object's object_info_t attribute.  Mirrors classic OSD's
 * ScrubBackend::missing_digest / PrimaryLogScrub::submit_digest_fixes.
 */
struct digest_update_t {
  hobject_t oid;
  std::optional<uint32_t> data_digest;  ///< nullopt → no update
  std::optional<uint32_t> omap_digest;  ///< nullopt → no update
};

struct chunk_result_t {
  /* Scrub interacts with stats in two ways:
   * 1. scrub accumulates a subset of object_stat_sum_t members to
   *    to ultimately compare to the object_stat_sum_t value maintained
   *    by the OSD. These members will be referred to as
   *    *scrub_checked_stats*.
   *    See iterate_scrub_checked_stats() for the relevant members.
   * 2. scrub also updates some members that can't be maintained online
   *    (like num_omap_*, num_large_omap_objects) or that pertain
   *    specifically to scrub (like num_shallow_scrub_errors).
   *    Let these by referred to as *scrub_maintained_stats*.
   *    See iterate_scrub_maintained_stats() for the relevant members.
   *
   * The following stats member contains both, but the two sets are
   * disjoint and treated seperately.
   */
  object_stat_sum_t stats;

  // detected errors
  std::vector<inconsistent_snapset_wrapper> snapset_errors;
  std::vector<inconsistent_obj_wrapper> object_errors;

  // The log messages of the snapset check, the same as those of the classic
  // scrubber.  Logged by PGScrubber::log_snapset_errors().
  // Each entry is (level, message) where level is 'E' (error) or 'I' (info).
  // Each error is counted in num_shallow_scrub_errors, not the entries of
  // snapset_errors: one of them can stand for several errors, and an
  // unexpected clone has an entry of its own and is named in that of its head.
  std::vector<std::pair<char, std::string>> snapset_log_messages;

  // Digests computed during deep scrub that must be written back to oi.
  // Populated when auth shard has omap/data digest present but oi does not.
  std::vector<digest_update_t> missing_digest;

  // Cluster-log messages emitted by the fix_digest path.
  // Each entry is the full formatted message (without trailing newline).
  // Replayed as clog.error() in emit_chunk_result(), matching classic OSD's
  // errstream output from match_in_shards() lines 1328-1330.
  std::vector<std::string> repair_messages;

  // Snapset errors detected from non-primary shard SnapSet evaluation.
  // These are logged (for visibility/debugging) but NOT stored into
  // m_stored_snapset_errors and NOT counted in num_scrub_errors, because
  // replica-side SnapSet corruptions are already captured as
  // SNAPSET_INCONSISTENCY in object_errors.
  std::vector<inconsistent_snapset_wrapper> replica_snapset_errors;

  // The shards of each object in object_errors that differ from the
  // authoritative copy, and how.  The object-level flags in object_errors do
  // not say which shard they are about.
  using shard_mismatches_t = std::map<pg_shard_t, librados::obj_err_t>;
  std::map<hobject_t, shard_mismatches_t> shard_mismatches;

  // Map from hobject_t to itself, keyed by full object identity (including snap).
  // Using the full hobject_t as key avoids collisions when multiple clones of the
  // same base object each have errors (e.g. obj5:1 and obj5:2 both missing).
  std::map<hobject_t, hobject_t> object_hoids;

  // Large-omap objects detected during deep scrub.
  // Each entry carries enough information to reproduce the classic cluster-log
  // WARN line "Large omap object found. Object: ... PG: ... Key count: ...
  // Size (bytes): ..." emitted by ScrubBackend::collect_omap_stats().
  // Populated by add_object_to_stats() in scrub_validator.cc; replayed as
  // clog.warn() in PGScrubber::emit_chunk_result().
  struct large_omap_entry_t {
    hobject_t hoid;
    uint64_t key_count{0};
    uint64_t value_size{0};
  };
  std::vector<large_omap_entry_t> large_omap_warnings;

  bool has_errors() const {
    return !snapset_errors.empty() || !object_errors.empty() ||
           !replica_snapset_errors.empty();
  }
};

/**
 * validate_chunk
 *
 * Compares shard chunks and based on policy and returns a chunk_result_t
 * containing the results.  See chunk_result_t for details.
 */
chunk_result_t validate_chunk(
  DoutPrefixProvider &dpp,
  const chunk_validation_policy_t &policy,
  const scrub_map_set_t &in);

/// how to repair an object
struct object_repair_t {
  pg_shard_t source;               ///< has the copy that is taken as good
  std::set<pg_shard_t> bad_shards; ///< have to get that copy
  /// Whether the source has the right copy for sure. If not, a repair can
  /// destroy the right one, so only an operator should ask for it.
  bool is_certain{true};
};

/**
 * get_replicated_repair
 *
 * How to repair this object of a replicated pool.  As in classic, a copy is
 * bad if it has an error of its own, and also if it merely differs from the
 * good one.  The good one is the authoritative copy, or else another copy
 * without an error.  Nothing if every copy has an error: then no copy may be
 * overwritten, as it is not known which one is the best.
 */
std::optional<object_repair_t> get_replicated_repair(
  const inconsistent_obj_wrapper &object);

/// Whether a shard has a later version of the object than source. Then only
/// damaged shards have the last write, and a repair from source undoes it.
bool has_later_version(
  const inconsistent_obj_wrapper &object, const pg_shard_t &source);

/**
 * iterate_scrub_checked_stats
 *
 * For each scrub_checked_stat member of object_stat_sum_t, invokes
 * op with three arguments:
 * - name of member (string_view)
 * - pointer to member (T object_stat_sum_t::*)
 * - function to corresponding pg_stat_t invalid member
 *   (bool func(const pg_stat_t &))
 *
 * Should be used to perform operations on all scrub_checked_stat members
 * such as checking the accumlated scrub stats against the maintained
 * pg stats.
 */
template <typename Func>
void foreach_scrub_checked_stat(Func &&op) {
  using namespace std::string_view_literals;
  op("num_objects"sv,
     &object_stat_sum_t::num_objects,
     [](const pg_stat_t &in) { return false; });
  op("num_bytes"sv,
     &object_stat_sum_t::num_bytes,
     [](const pg_stat_t &in) { return false; });
  op("num_object_clones"sv,
     &object_stat_sum_t::num_object_clones,
     [](const pg_stat_t &in) { return false; });
  op("num_whiteouts"sv,
     &object_stat_sum_t::num_whiteouts,
     [](const pg_stat_t &in) { return false; });
  op("num_objects_dirty"sv,
     &object_stat_sum_t::num_objects_dirty,
     [](const pg_stat_t &in) { return in.dirty_stats_invalid; });
  op("num_objects_omap"sv,
     &object_stat_sum_t::num_objects_omap,
     [](const pg_stat_t &in) { return in.omap_stats_invalid; });
  op("num_objects_pinned"sv,
     &object_stat_sum_t::num_objects_pinned,
     [](const pg_stat_t &in) { return in.pin_stats_invalid; });
  op("num_objects_hit_set_archive"sv,
     &object_stat_sum_t::num_objects_hit_set_archive,
     [](const pg_stat_t &in) { return in.hitset_stats_invalid; });
  op("num_bytes_hit_set_archive"sv,
     &object_stat_sum_t::num_bytes_hit_set_archive,
     [](const pg_stat_t &in) { return in.hitset_bytes_stats_invalid; });
  op("num_objects_manifest"sv,
     &object_stat_sum_t::num_objects_manifest,
     [](const pg_stat_t &in) { return in.manifest_stats_invalid; });
}

/**
 * iterate_scrub_maintained_stats
 *
 * For each scrub_maintained_stat member of object_stat_sum_t, invokes
 * op with three arguments:
 * - name of member (string_view)
 * - pointer to member (T object_stat_sum_t::*)
 * - skip for shallow (bool)
 *
 * Should be used to perform operations on all scrub_maintained_stat members
 * such as updating the pg maintained instance once scrub is complete.
 */
template <typename Func>
void foreach_scrub_maintained_stat(Func &&op) {
  using namespace std::string_view_literals;
  op("num_scrub_errors"sv, &object_stat_sum_t::num_scrub_errors, false);
  op("num_shallow_scrub_errors"sv,
     &object_stat_sum_t::num_shallow_scrub_errors,
     false);
  op("num_deep_scrub_errors"sv, &object_stat_sum_t::num_deep_scrub_errors, true);
  op("num_omap_bytes"sv, &object_stat_sum_t::num_omap_bytes, true);
  op("num_omap_keys"sv, &object_stat_sum_t::num_omap_keys, true);
  op("num_large_omap_objects"sv,
     &object_stat_sum_t::num_large_omap_objects,
     true);
}

struct scrub_stats_update_t {
  /// pg_stats were flagged invalid (e.g. after split/merge) and their
  /// scrub_checked_stats have been replaced by the scrubbed values
  bool repaired_invalid_stats = false;

  /// one entry per scrub_checked_stat not matching the stored pg value
  std::vector<std::string> stat_mismatches;
};

/**
 * update_stats_from_scrub
 *
 * Applies the stats accumulated by a completed scrub to the pg's history
 * and stats (see PgScrubber::scrub_finish() in classic):
 * - scrub_maintained_stats are replaced by the scrubbed values, except for
 *   those only measured by a deep scrub, which a shallow scrub leaves as-is
 * - each mismatching scrub_checked_stat counts as a shallow scrub error
 * - num_scrub_errors is recomputed as the sum of the shallow and deep
 *   errors, so that a shallow scrub retains previously found deep errors
 * - the last_scrub, last_deep_scrub & last_clean_scrub history entries
 *   are updated
 */
scrub_stats_update_t update_stats_from_scrub(
  bool deep,
  const object_stat_sum_t &scrubbed,
  eversion_t last_update,
  utime_t now,
  pg_history_t &history,
  pg_stat_t &pg_stats);

}

template <>
struct fmt::formatter<crimson::osd::scrub::chunk_result_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(
    const crimson::osd::scrub::chunk_result_t &result, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "chunk_result_t("
      "num_scrub_errors: {}, "
      "num_deep_scrub_errors: {}, "
      "snapset_errors: [{}{}{}], "
      "object_errors: [{}], "
      "missing_digest: {})",
      result.stats.num_scrub_errors,
      result.stats.num_deep_scrub_errors,
      result.snapset_errors,
      (!result.snapset_errors.empty() && !result.replica_snapset_errors.empty())
        ? ", " : "",
      result.replica_snapset_errors,
      result.object_errors,
      result.missing_digest.size()
    );
  }
};
