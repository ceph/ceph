// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Pure (dependency-free) decision logic for the S3 Vectors background index
// maintenance router. Kept header-only and free of RGW/LanceDB types so it can be
// unit-tested without a cluster (see src/test/rgw/test_rgw_s3vector_tier.cc).
//
// rgw_s3vector_background.cc gathers the inputs (index stats, config, drift
// baselines), calls select_tier(), and then executes the chosen tier.

#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>

namespace rgw::s3vector::tier {

enum class RebuildTier {
  DELETE_COMPACT,        // ghost rows, single segment: COMPACT
  DELETE_MERGE_COMPACT,  // ghost rows, multi segment: MERGE then COMPACT
  DRIFT_REBUILD,         // centroids overloaded: full rebuild with fresh K
  DRIFT_RETRAIN,         // centroids stale: RETRAIN (k-means rerun, 1 segment)
  SEGMENT_MERGE,         // too many delta segments: MERGE
  INSERT_APPEND,         // unindexed rows: APPEND a delta segment
  INSERT_REBUILD,        // no index yet: first full build
  FRAGMENT_COMPACT,      // too many small fragment files: COMPACT + PRUNE
  KEY_REFRESH,           // key (scalar) index lags behind the data: refresh only that index
};

inline const char* tier_name(RebuildTier t) {
  switch (t) {
    case RebuildTier::DELETE_COMPACT:       return "DELETE_COMPACT";
    case RebuildTier::DELETE_MERGE_COMPACT: return "DELETE_MERGE_COMPACT";
    case RebuildTier::DRIFT_REBUILD:        return "DRIFT_REBUILD";
    case RebuildTier::DRIFT_RETRAIN:        return "DRIFT_RETRAIN";
    case RebuildTier::SEGMENT_MERGE:        return "SEGMENT_MERGE";
    case RebuildTier::INSERT_APPEND:        return "INSERT_APPEND";
    case RebuildTier::INSERT_REBUILD:       return "INSERT_REBUILD";
    case RebuildTier::FRAGMENT_COMPACT:     return "FRAGMENT_COMPACT";
    case RebuildTier::KEY_REFRESH:          return "KEY_REFRESH";
  }
  return "UNKNOWN";
}

struct tier_inputs {
  // pre-evaluated triggers
  bool delete_trigger = false;
  bool insert_trigger = false;
  bool segment_trigger = false;
  bool fragment_trigger = false;
  bool key_trigger = false;
  uint64_t num_segments = 0;
  // drift: growth ratio since the matching baseline, and the configured thresholds
  // (a threshold of 0 disables that drift action)
  double drift_rebuild_ratio = 0.0;
  double drift_retrain_ratio = 0.0;
  double drift_rebuild_threshold = 0.0;
  double drift_retrain_threshold = 0.0;
  // true when the estimated peak memory of a RETRAIN / full rebuild exceeds
  // rgw_s3vector_index_memory_ceiling_mb
  bool memory_blocked = false;
};

struct tier_decision {
  // tier to run; empty when there is nothing actionable
  std::optional<RebuildTier> tier;
  // a memory-heavy operation (RETRAIN / full rebuild / first build) was due but
  // vetoed by the memory ceiling. The caller must alert the operator; the table
  // keeps receiving the cheaper tiers (APPEND / MERGE / COMPACT) meanwhile.
  bool heavy_op_blocked = false;
};

// Priority (highest first): DELETE, DRIFT (rebuild before retrain), SEGMENT,
// INSERT, FRAGMENT. A memory-heavy tier that is blocked by the ceiling is NOT a
// dead end: selection falls through to the remaining tiers so the table is still
// maintained (otherwise a blocked drift tier would starve APPEND/MERGE forever).
inline tier_decision select_tier(const tier_inputs& in) {
  tier_decision d;

  if (in.delete_trigger) {
    d.tier = (in.num_segments > 1) ? RebuildTier::DELETE_MERGE_COMPACT
                                   : RebuildTier::DELETE_COMPACT;
    return d;
  }

  const bool rebuild_due = in.drift_rebuild_threshold > 0.0 &&
                           in.drift_rebuild_ratio >= in.drift_rebuild_threshold;
  const bool retrain_due = in.drift_retrain_threshold > 0.0 &&
                           in.drift_retrain_ratio >= in.drift_retrain_threshold;
  if (rebuild_due || retrain_due) {
    if (in.memory_blocked) {
      d.heavy_op_blocked = true;  // fall through to the cheaper tiers
    } else {
      d.tier = rebuild_due ? RebuildTier::DRIFT_REBUILD : RebuildTier::DRIFT_RETRAIN;
      return d;
    }
  }

  if (in.segment_trigger) {
    d.tier = RebuildTier::SEGMENT_MERGE;
    return d;
  }

  if (in.insert_trigger) {
    if (in.num_segments > 0) {
      d.tier = RebuildTier::INSERT_APPEND;
      return d;
    }
    // no index yet: the first build is a full (memory-heavy) build
    if (in.memory_blocked) {
      d.heavy_op_blocked = true;  // nothing cheaper can create the index
    } else {
      d.tier = RebuildTier::INSERT_REBUILD;
      return d;
    }
  }

  if (in.fragment_trigger) {
    d.tier = RebuildTier::FRAGMENT_COMPACT;
    return d;
  }

  if (in.key_trigger) {
    d.tier = RebuildTier::KEY_REFRESH;
  }
  return d;
}

// Empirical cold-build peak RSS ~= 1.5x the raw vector bytes (benchmark Phase 1).
// Conservative: overestimating only defers a heavy operation earlier.
inline uint64_t estimate_peak_memory_mb(uint64_t total_rows, uint32_t dimension) {
  return static_cast<uint64_t>(
      1.5 * static_cast<double>(total_rows) * dimension * 4.0 / (1024.0 * 1024.0));
}

// ceiling_mb == 0 disables the guard.
inline bool exceeds_memory_ceiling(uint64_t estimated_mb, uint64_t ceiling_mb) {
  return ceiling_mb > 0 && estimated_mb > ceiling_mb;
}

// Fragment-hygiene trigger. Only SMALL fragments (those COMPACT can still merge,
// lancedb: < 100K rows) are counted. Counting all fragments is wrong for large
// tables: a perfectly compacted table holds ~total_rows/1M fragments, so a flat
// "fragments >= N" trigger would fire forever once the table exceeds N M-rows.
// max_small_fragments == 0 disables the trigger.
inline bool small_fragment_trigger(uint64_t num_small_fragments,
                                   uint64_t max_small_fragments) {
  return max_small_fragments > 0 && num_small_fragments >= max_small_fragments;
}

// Scale-relative small-fragment threshold (growth model §6-2: "compact LESS at scale").
// `base` is an absolute floor; above it the number of tolerated small fragments grows
// with the table size, so a large table — where each COMPACT is an O(N) index remap —
// compacts LESS often. The per-fragment PutVectors cost is tiny (~0.13 ms) while the
// compaction cost grows with N, so letting fragments accumulate on big tables is the
// intended trade. per_million is the extra small fragments tolerated per 1,000,000 rows.
//   base == 0        → feature disabled (returns 0 so small_fragment_trigger stays off),
//   per_million == 0 → flat absolute threshold (returns base, i.e. legacy behaviour),
//   otherwise        → max(base, per_million * total_rows / 1e6).
inline uint64_t effective_max_small_fragments(uint64_t base, uint64_t total_rows,
                                              uint64_t per_million) {
  if (base == 0) {
    return 0;  // trigger disabled; relative scaling must never re-enable it
  }
  if (per_million == 0) {
    return base;
  }
  const uint64_t relative = per_million * total_rows / 1000000ULL;
  return std::max(base, relative);
}

// Compaction cooldown (growth model §6-2). A COMPACT that took a long time is an O(N)
// index remap; running another discretionary compaction right after it roughly doubles
// that cost for little benefit (fragments tolerate accumulation; queries barely feel
// fragment count on a warm cache). compact_is_long() decides whether a just-finished
// compaction was expensive enough to open a cooldown window; in_compact_cooldown()
// reports whether that window is still open. Correctness-driven DELETE tiers are never
// gated by this — only the discretionary paths (piggy-back, FRAGMENT_COMPACT, and
// compact-before-rebuild, all keyed off fragment_trigger).
//   long_ms <= 0 → no compaction is ever considered "long" (cooldown never opens).
inline bool compact_is_long(int64_t duration_ms, int64_t long_ms) {
  return long_ms > 0 && duration_ms >= long_ms;
}

// cooldown_until_epoch == 0 (or in the past) means no active cooldown.
inline bool in_compact_cooldown(int64_t now_epoch, int64_t cooldown_until_epoch) {
  return cooldown_until_epoch > 0 && now_epoch < cooldown_until_epoch;
}

// PRUNE cooldown (follow-ups §3). A PRUNE only reclaims table versions older than the
// retention window, so running it more often than that window reclaims ~nothing while still
// paying the version scan (e.g. a prune fired seconds after a COMPACT cannot reclaim that
// compaction's just-written garbage). Returns true when a PRUNE should be SKIPPED because the
// previous successful PRUNE for this index ran less than cooldown_sec ago.
//   last_prune_epoch <= 0 → never pruned (or unknown) → not on cooldown.
//   cooldown_sec     <= 0 → cooldown disabled → never on cooldown.
inline bool prune_on_cooldown(int64_t now_epoch, int64_t last_prune_epoch,
                              int64_t cooldown_sec) {
  return cooldown_sec > 0 && last_prune_epoch > 0 &&
         (now_epoch - last_prune_epoch) < cooldown_sec;
}

// Which COMPACT invocations force materialization of ALL deletions
// (materialize_deletions_threshold = 0, see follow-ups §6). Only the delete-driven tiers — whose
// whole purpose is to clear ghost (tombstoned) rows that the DELETE trigger flagged — do: with
// Lance's default 0.1 threshold a fragment keeps its ghosts unless >10% of its rows are deleted,
// so spread-out deletes leave ghosts behind and the DELETE tier keeps re-firing. The discretionary
// compactions (FRAGMENT_COMPACT, piggy-back, compact-before-rebuild) keep the default threshold to
// avoid rewriting every deletion-bearing fragment on non-delete workloads (write amplification);
// the extra old-version garbage from aggressive materialization is reclaimed by the following
// PRUNE. Orthogonal to PRUNE (ghost rows vs old versions), not a replacement for it.
inline bool compact_materializes_deletions(RebuildTier t) {
  return t == RebuildTier::DELETE_MERGE_COMPACT ||
         t == RebuildTier::DELETE_COMPACT;
}

// Piggy-back COMPACT. Under a steady PutVectors workload insert_trigger is true on
// every cycle, so FRAGMENT_COMPACT (last in priority) can never be selected on its own.
// To keep the number of small fragments bounded, every tier that does not compact by
// itself runs COMPACT(+PRUNE) after it succeeds, but only when the small-fragment
// trigger is set. Tiers that always compact (DELETE_*, FRAGMENT_COMPACT) are excluded.
//
// DRIFT_RETRAIN is also excluded (growth model §6-3): a RETRAIN keeps the fragment→index
// mapping, so it gains nothing from being paired with a COMPACT, yet piggy-backing one
// attaches the system's single largest remap (measured up to 355 s @10M) to a 1–2 s
// retrain. Fragments it leaves are handled by the next cycle's FRAGMENT_COMPACT / piggy-
// back under the (now scale-relative) threshold instead. This is the biggest single
// expected background-cost win in the model.
inline bool should_piggyback_compact(RebuildTier t, bool fragment_trigger) {
  if (!fragment_trigger) {
    return false;
  }
  switch (t) {
    case RebuildTier::DELETE_COMPACT:
    case RebuildTier::DELETE_MERGE_COMPACT:
    case RebuildTier::FRAGMENT_COMPACT:
    case RebuildTier::KEY_REFRESH:
    case RebuildTier::DRIFT_RETRAIN:
      return false;
    default:
      return true;
  }
}

// A full rebuild replaces the vector index from scratch, so compacting BEFORE it means
// the (about to be discarded) index is not remapped: compact(remap)+rebuild is cheaper than
// rebuild+compact(remap) (measured: -29% at 1M rows, IVF_FLAT, see the workload test plan).
// RETRAIN keeps the layout and gains nothing from the reorder.
inline bool should_compact_before_rebuild(RebuildTier t, bool fragment_trigger, bool enabled) {
  return enabled && fragment_trigger && t == RebuildTier::DRIFT_REBUILD;
}

// The key (BTREE) index is only refreshed by optimize_indices(); a full rebuild
// (create_index on the vector column) and RETRAIN do not guarantee that, so the key index
// would keep scanning every uncovered fragment on each PutVectors (merge_insert on `key`).
inline bool should_refresh_key_after(RebuildTier t) {
  switch (t) {
    case RebuildTier::DRIFT_REBUILD:
    case RebuildTier::DRIFT_RETRAIN:
    case RebuildTier::INSERT_REBUILD:
      return true;
    default:
      return false;
  }
}

// Key-index lag trigger. rows_uncovered = rows in fragments the key index does not cover.
// threshold == 0 disables the feature.
inline bool key_refresh_trigger(uint64_t rows_uncovered, uint64_t threshold) {
  return threshold > 0 && rows_uncovered >= threshold;
}

// Rate limiter for the (level-0) memory-ceiling alert so it is not emitted on
// every scan cycle. last_epoch == 0 means "never alerted".
inline bool alert_due(int64_t last_epoch, int64_t now_epoch, int64_t interval_sec) {
  return last_epoch == 0 || (now_epoch - last_epoch) >= interval_sec;
}

// DELETE_MERGE_COMPACT flow. MERGE consolidates delta segments, COMPACT
// materialises the tombstones. A MERGE failure must NOT prevent the COMPACT:
// the ghost rows are what triggered this tier, and COMPACT alone clears them
// (it remaps the index). PRUNE runs only after a successful COMPACT and its
// result is ignored (best-effort hygiene).
// Returns the COMPACT result (0 on success).
template <class MergeFn, class CompactFn, class PruneFn, class OnMergeFailFn>
int run_delete_merge_compact(MergeFn&& merge, CompactFn&& compact,
                             PruneFn&& prune, OnMergeFailFn&& on_merge_fail) {
  const int merge_ret = merge();
  if (merge_ret != 0) {
    on_merge_fail(merge_ret);
  }
  const int compact_ret = compact();
  if (compact_ret == 0) {
    prune();
  }
  return compact_ret;
}

}  // namespace rgw::s3vector::tier
