// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Unit tests for the S3 Vectors background maintenance router decision logic
// (rgw_s3vector_tier.h). No cluster or LanceDB required.

#include <gtest/gtest.h>
#include <algorithm>
#include <vector>
#include <string>

#include "rgw_s3vector_tier.h"

using namespace rgw::s3vector::tier;

namespace {
tier_inputs make_inputs() {
  tier_inputs in;
  in.drift_rebuild_threshold = 0.75;
  in.drift_retrain_threshold = 0.25;
  return in;
}
}  // namespace

// ---- basic priority ordering -------------------------------------------------

TEST(S3VectorTier, NothingDue) {
  const auto d = select_tier(make_inputs());
  EXPECT_FALSE(d.tier.has_value());
  EXPECT_FALSE(d.heavy_op_blocked);
}

TEST(S3VectorTier, DeleteSingleSegmentIsCompact) {
  auto in = make_inputs();
  in.delete_trigger = true;
  in.num_segments = 1;
  EXPECT_EQ(RebuildTier::DELETE_COMPACT, *select_tier(in).tier);
}

TEST(S3VectorTier, DeleteMultiSegmentIsMergeCompact) {
  auto in = make_inputs();
  in.delete_trigger = true;
  in.num_segments = 3;
  EXPECT_EQ(RebuildTier::DELETE_MERGE_COMPACT, *select_tier(in).tier);
}

TEST(S3VectorTier, DeleteOutranksEverything) {
  auto in = make_inputs();
  in.delete_trigger = true;
  in.insert_trigger = in.segment_trigger = in.fragment_trigger = true;
  in.num_segments = 2;
  in.drift_rebuild_ratio = 5.0;
  EXPECT_EQ(RebuildTier::DELETE_MERGE_COMPACT, *select_tier(in).tier);
}

TEST(S3VectorTier, DriftRebuildOutranksRetrain) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.drift_rebuild_ratio = 0.9;
  in.drift_retrain_ratio = 0.9;
  EXPECT_EQ(RebuildTier::DRIFT_REBUILD, *select_tier(in).tier);
}

TEST(S3VectorTier, DriftRetrainBetweenThresholds) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.drift_rebuild_ratio = 0.3;  // < 0.75
  in.drift_retrain_ratio = 0.3;  // >= 0.25
  EXPECT_EQ(RebuildTier::DRIFT_RETRAIN, *select_tier(in).tier);
}

TEST(S3VectorTier, DriftOutranksSegmentAndInsert) {
  auto in = make_inputs();
  in.num_segments = 9;
  in.segment_trigger = in.insert_trigger = true;
  in.drift_retrain_ratio = 0.3;
  EXPECT_EQ(RebuildTier::DRIFT_RETRAIN, *select_tier(in).tier);
}

TEST(S3VectorTier, DriftDisabledByZeroThreshold) {
  auto in = make_inputs();
  in.drift_rebuild_threshold = 0.0;
  in.drift_retrain_threshold = 0.0;
  in.drift_rebuild_ratio = in.drift_retrain_ratio = 100.0;
  EXPECT_FALSE(select_tier(in).tier.has_value());
}

TEST(S3VectorTier, SegmentOutranksInsert) {
  auto in = make_inputs();
  in.num_segments = 8;
  in.segment_trigger = in.insert_trigger = true;
  EXPECT_EQ(RebuildTier::SEGMENT_MERGE, *select_tier(in).tier);
}

TEST(S3VectorTier, InsertWithIndexIsAppend) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.insert_trigger = true;
  EXPECT_EQ(RebuildTier::INSERT_APPEND, *select_tier(in).tier);
}

TEST(S3VectorTier, InsertWithoutIndexIsFirstBuild) {
  auto in = make_inputs();
  in.num_segments = 0;
  in.insert_trigger = true;
  EXPECT_EQ(RebuildTier::INSERT_REBUILD, *select_tier(in).tier);
}

TEST(S3VectorTier, FragmentIsLowestPriority) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.fragment_trigger = true;
  EXPECT_EQ(RebuildTier::FRAGMENT_COMPACT, *select_tier(in).tier);
  in.insert_trigger = true;
  EXPECT_EQ(RebuildTier::INSERT_APPEND, *select_tier(in).tier);
}

// ---- memory-ceiling fall-through (the "starvation" fix) ----------------------

TEST(S3VectorTierMemory, BlockedDriftRebuildFallsThroughToSegmentMerge) {
  auto in = make_inputs();
  in.num_segments = 9;
  in.segment_trigger = true;
  in.drift_rebuild_ratio = 2.0;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::SEGMENT_MERGE, *d.tier);
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, BlockedDriftRetrainFallsThroughToAppend) {
  auto in = make_inputs();
  in.num_segments = 2;
  in.insert_trigger = true;
  in.drift_retrain_ratio = 0.4;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::INSERT_APPEND, *d.tier);
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, BlockedDriftFallsThroughToFragmentCompact) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.fragment_trigger = true;
  in.drift_rebuild_ratio = 2.0;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::FRAGMENT_COMPACT, *d.tier);
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, BlockedDriftAloneYieldsNoTierButAlerts) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.drift_rebuild_ratio = 2.0;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  EXPECT_FALSE(d.tier.has_value());
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, DeleteStillRunsWhenMemoryBlocked) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.delete_trigger = true;
  in.drift_rebuild_ratio = 2.0;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::DELETE_COMPACT, *d.tier);
  // DELETE returns before drift is considered; no alert needed for that cycle
  EXPECT_FALSE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, BlockedFirstBuildHasNoCheaperAlternative) {
  auto in = make_inputs();
  in.num_segments = 0;
  in.insert_trigger = true;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  EXPECT_FALSE(d.tier.has_value());
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, BlockedFirstBuildStillAllowsFragmentCompact) {
  auto in = make_inputs();
  in.num_segments = 0;
  in.insert_trigger = true;
  in.fragment_trigger = true;
  in.memory_blocked = true;
  const auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::FRAGMENT_COMPACT, *d.tier);
  EXPECT_TRUE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, NotBlockedDoesNotAlertOrDowngrade) {
  auto in = make_inputs();
  in.num_segments = 1;
  in.drift_rebuild_ratio = 2.0;
  in.insert_trigger = true;
  in.memory_blocked = false;
  const auto d = select_tier(in);
  EXPECT_EQ(RebuildTier::DRIFT_REBUILD, *d.tier);
  EXPECT_FALSE(d.heavy_op_blocked);
}

TEST(S3VectorTierMemory, EstimateAndCeiling) {
  // 1M rows x 1536 dim: 1.5 * 1e6 * 1536 * 4 / 2^20 = ~8789 MB
  const uint64_t est = estimate_peak_memory_mb(1000000, 1536);
  EXPECT_NEAR(8789.0, static_cast<double>(est), 2.0);
  EXPECT_TRUE(exceeds_memory_ceiling(est, 8000));
  EXPECT_FALSE(exceeds_memory_ceiling(est, 12000));
  EXPECT_FALSE(exceeds_memory_ceiling(est, est));   // equal is allowed
  EXPECT_FALSE(exceeds_memory_ceiling(est, 0));     // 0 disables the guard
}

TEST(S3VectorTierMemory, AlertRateLimit) {
  EXPECT_TRUE(alert_due(0, 1000, 3600));      // never alerted
  EXPECT_FALSE(alert_due(1000, 1001, 3600));  // just alerted
  EXPECT_FALSE(alert_due(1000, 4599, 3600));
  EXPECT_TRUE(alert_due(1000, 4600, 3600));   // interval elapsed
}

// ---- small-fragment trigger (the "max_fragment_abs" fix) ----------------------

TEST(S3VectorTierFragments, TriggersOnSmallFragmentCount) {
  EXPECT_FALSE(small_fragment_trigger(99, 100));
  EXPECT_TRUE(small_fragment_trigger(100, 100));
  EXPECT_TRUE(small_fragment_trigger(500, 100));
}

TEST(S3VectorTierFragments, DisabledWhenZero) {
  EXPECT_FALSE(small_fragment_trigger(1000000, 0));
}

TEST(S3VectorTierFragments, LargeCompactedTableDoesNotRetrigger) {
  // A fully compacted 150M-row table holds ~150 big fragments but ~0 small ones.
  // The old logic (total fragments >= 100) fired forever; the new one must not.
  const uint64_t total_fragments = 150, small_fragments = 0;
  EXPECT_TRUE(total_fragments >= 100);                       // old behaviour
  EXPECT_FALSE(small_fragment_trigger(small_fragments, 100));  // new behaviour
}

// ---- DELETE_MERGE_COMPACT flow (the "MERGE failure" fix) ---------------------

namespace {
struct flow_log {
  std::vector<std::string> calls;
};
}  // namespace

TEST(S3VectorTierDeleteFlow, MergeThenCompactThenPrune) {
  flow_log log;
  int ret = run_delete_merge_compact(
      [&] { log.calls.push_back("merge"); return 0; },
      [&] { log.calls.push_back("compact"); return 0; },
      [&] { log.calls.push_back("prune"); return 0; },
      [&](int) { log.calls.push_back("merge_failed"); });
  EXPECT_EQ(0, ret);
  EXPECT_EQ((std::vector<std::string>{"merge", "compact", "prune"}), log.calls);
}

TEST(S3VectorTierDeleteFlow, MergeFailureStillCompacts) {
  flow_log log;
  int reported = 0;
  int ret = run_delete_merge_compact(
      [&] { log.calls.push_back("merge"); return -5; },
      [&] { log.calls.push_back("compact"); return 0; },
      [&] { log.calls.push_back("prune"); return 0; },
      [&](int r) { reported = r; log.calls.push_back("merge_failed"); });
  EXPECT_EQ(0, ret);  // COMPACT result is what counts
  EXPECT_EQ(-5, reported);
  EXPECT_EQ((std::vector<std::string>{"merge", "merge_failed", "compact", "prune"}),
            log.calls);
}

TEST(S3VectorTierDeleteFlow, CompactFailureSkipsPruneAndReturnsError) {
  flow_log log;
  int ret = run_delete_merge_compact(
      [&] { log.calls.push_back("merge"); return 0; },
      [&] { log.calls.push_back("compact"); return -5; },
      [&] { log.calls.push_back("prune"); return 0; },
      [&](int) { log.calls.push_back("merge_failed"); });
  EXPECT_EQ(-5, ret);
  EXPECT_EQ((std::vector<std::string>{"merge", "compact"}), log.calls);
}

TEST(S3VectorTierDeleteFlow, PruneFailureIsIgnored) {
  int ret = run_delete_merge_compact(
      [] { return 0; }, [] { return 0; }, [] { return -5; }, [](int) {});
  EXPECT_EQ(0, ret);
}

// ---- piggy-back COMPACT (keeps the small-fragment count bounded) ----------------

TEST(S3VectorTierPiggyback, NeverWithoutFragmentTrigger) {
  for (auto t : {RebuildTier::INSERT_APPEND, RebuildTier::SEGMENT_MERGE,
                 RebuildTier::DRIFT_REBUILD, RebuildTier::DRIFT_RETRAIN,
                 RebuildTier::INSERT_REBUILD}) {
    EXPECT_FALSE(should_piggyback_compact(t, false)) << tier_name(t);
  }
}

TEST(S3VectorTierPiggyback, RunsAfterTiersThatDoNotCompact) {
  // DRIFT_RETRAIN is intentionally excluded (growth model §6-3): it keeps the
  // fragment→index mapping, so pairing it with a COMPACT only drags the system's
  // largest remap behind a 1-2 s retrain for no benefit.
  for (auto t : {RebuildTier::INSERT_APPEND, RebuildTier::SEGMENT_MERGE,
                 RebuildTier::DRIFT_REBUILD,
                 RebuildTier::INSERT_REBUILD}) {
    EXPECT_TRUE(should_piggyback_compact(t, true)) << tier_name(t);
  }
}

TEST(S3VectorTierPiggyback, NotForTiersThatAlreadyCompact) {
  for (auto t : {RebuildTier::DELETE_COMPACT, RebuildTier::DELETE_MERGE_COMPACT,
                 RebuildTier::FRAGMENT_COMPACT}) {
    EXPECT_FALSE(should_piggyback_compact(t, true)) << tier_name(t);
  }
}

// Growth model §6-3: stop the piggy-back COMPACT after DRIFT_RETRAIN.
TEST(S3VectorTierPiggyback, NotForDriftRetrain) {
  EXPECT_FALSE(should_piggyback_compact(RebuildTier::DRIFT_RETRAIN, true));
  EXPECT_FALSE(should_piggyback_compact(RebuildTier::DRIFT_RETRAIN, false));
}

// ---- scale-relative small-fragment threshold (§6-2: compact less at scale) ------

TEST(S3VectorTierScaleFragments, AbsoluteFloorBelowOneMillion) {
  // per_million term is below the floor until ~1M rows, so small tables are unchanged.
  EXPECT_EQ(100u, effective_max_small_fragments(100, 0, 100));
  EXPECT_EQ(100u, effective_max_small_fragments(100, 500000, 100));   // 50 < 100
  EXPECT_EQ(100u, effective_max_small_fragments(100, 1000000, 100));  // 100 == floor
}

TEST(S3VectorTierScaleFragments, GrowsWithTableSize) {
  EXPECT_EQ(200u,  effective_max_small_fragments(100, 2000000, 100));   // 2M → 200
  EXPECT_EQ(1000u, effective_max_small_fragments(100, 10000000, 100));  // 10M → 1000
}

TEST(S3VectorTierScaleFragments, DisabledKnobsKeepLegacyBehaviour) {
  EXPECT_EQ(100u, effective_max_small_fragments(100, 10000000, 0));  // per_million=0 → flat
  EXPECT_EQ(0u,   effective_max_small_fragments(0, 10000000, 100));  // base=0 → disabled
  // base=0 must never be re-enabled by the relative term.
  EXPECT_FALSE(small_fragment_trigger(5000, effective_max_small_fragments(0, 10000000, 100)));
}

// ---- compaction cooldown after a long COMPACT (§6-2) ----------------------------

TEST(S3VectorTierCompactCooldown, LongCompactDetection) {
  EXPECT_TRUE(compact_is_long(10000, 10000));   // at threshold
  EXPECT_TRUE(compact_is_long(60000, 10000));
  EXPECT_FALSE(compact_is_long(9999, 10000));
  EXPECT_FALSE(compact_is_long(60000, 0));       // long_ms=0 disables
}

TEST(S3VectorTierCompactCooldown, WindowOpenAndElapsed) {
  const int64_t now = 1000;
  EXPECT_FALSE(in_compact_cooldown(now, 0));       // no window
  EXPECT_TRUE(in_compact_cooldown(now, 1300));     // now < until
  EXPECT_FALSE(in_compact_cooldown(now, 1000));    // now == until → elapsed
  EXPECT_FALSE(in_compact_cooldown(now, 900));     // past
}

// ---- PRUNE cooldown: do not prune more than once per retention window (§3) --------

TEST(S3VectorTierPruneCooldown, SkipsWithinWindow) {
  const int64_t now = 10000;
  const int64_t cooldown = 3600;
  // Last prune 100 s ago (< cooldown) → skip.
  EXPECT_TRUE(prune_on_cooldown(now, now - 100, cooldown));
  // Last prune exactly cooldown ago → window elapsed → run.
  EXPECT_FALSE(prune_on_cooldown(now, now - cooldown, cooldown));
  // Last prune longer than cooldown ago → run.
  EXPECT_FALSE(prune_on_cooldown(now, now - (cooldown + 1), cooldown));
}

TEST(S3VectorTierPruneCooldown, DisabledOrNeverPruned) {
  const int64_t now = 10000;
  // cooldown <= 0 → cooldown disabled → never on cooldown.
  EXPECT_FALSE(prune_on_cooldown(now, now - 1, 0));
  EXPECT_FALSE(prune_on_cooldown(now, now - 1, -1));
  EXPECT_FALSE(prune_on_cooldown(now, now - 1, -5));
  // last_prune_epoch <= 0 → never pruned (or unknown) → not on cooldown.
  EXPECT_FALSE(prune_on_cooldown(now, 0, 3600));
  EXPECT_FALSE(prune_on_cooldown(now, -1, 3600));
}

// ---- materialize_deletions_threshold=0 only on the delete-driven tiers (§6) -------

TEST(S3VectorTierMaterializeDeletions, OnlyDeleteTiers) {
  // Delete-driven tiers purge ghost rows → force materialize all deletions.
  EXPECT_TRUE(compact_materializes_deletions(RebuildTier::DELETE_MERGE_COMPACT));
  EXPECT_TRUE(compact_materializes_deletions(RebuildTier::DELETE_COMPACT));
  // Discretionary / non-delete tiers keep Lance's default threshold (no forced rewrite).
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::FRAGMENT_COMPACT));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::DRIFT_REBUILD));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::DRIFT_RETRAIN));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::SEGMENT_MERGE));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::INSERT_APPEND));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::INSERT_REBUILD));
  EXPECT_FALSE(compact_materializes_deletions(RebuildTier::KEY_REFRESH));
}

// Steady-ingest model: every cycle PutVectors adds small fragments and leaves
// insert_trigger set, so select_tier() always returns INSERT_APPEND. FRAGMENT_COMPACT
// is shaded; the piggy-back step alone must keep small fragments within bounds.
TEST(S3VectorTierPiggyback, SteadyIngestKeepsSmallFragmentsBounded) {
  const uint64_t max_small = 100;
  const uint64_t frags_per_cycle = 7;  // PutVectors calls between two background scans
  uint64_t small_frags = 0, peak = 0, compactions = 0, appends = 0;
  for (int cycle = 0; cycle < 2000; ++cycle) {
    small_frags += frags_per_cycle;
    tier_inputs in = make_inputs();
    in.insert_trigger = true;
    in.num_segments = 1;
    in.fragment_trigger = small_fragment_trigger(small_frags, max_small);
    const tier_decision d = select_tier(in);
    ASSERT_TRUE(d.tier.has_value());
    ASSERT_EQ(RebuildTier::INSERT_APPEND, *d.tier);  // fragment tier is shaded
    ++appends;
    peak = std::max(peak, small_frags);
    if (should_piggyback_compact(*d.tier, in.fragment_trigger)) {
      small_frags = 0;  // COMPACT merges the small fragments
      ++compactions;
    }
  }
  EXPECT_LT(peak, max_small + frags_per_cycle);          // clear upper boundary
  EXPECT_EQ(appends, 2000u);
  EXPECT_GT(compactions, 0u);
  // compaction frequency ~ once per ceil(max/step) cycles, not every cycle
  EXPECT_LT(compactions, appends / 10);
}

TEST(S3VectorTierKeyRefresh, TriggerAndDisable) {
  EXPECT_FALSE(key_refresh_trigger(100000, 0));       // disabled
  EXPECT_FALSE(key_refresh_trigger(1999, 2000));
  EXPECT_TRUE(key_refresh_trigger(2000, 2000));
}

TEST(S3VectorTierKeyRefresh, LowestPriorityTier) {
  tier_inputs in = make_inputs();
  in.key_trigger = true;
  auto d = select_tier(in);
  ASSERT_TRUE(d.tier.has_value());
  EXPECT_EQ(RebuildTier::KEY_REFRESH, *d.tier);
  in.fragment_trigger = true;
  EXPECT_EQ(RebuildTier::FRAGMENT_COMPACT, *select_tier(in).tier);
  in.insert_trigger = true;
  in.num_segments = 1;
  EXPECT_EQ(RebuildTier::INSERT_APPEND, *select_tier(in).tier);
}

TEST(S3VectorTierKeyRefresh, AfterRebuildAndRetrainOnly) {
  EXPECT_TRUE(should_refresh_key_after(RebuildTier::DRIFT_REBUILD));
  EXPECT_TRUE(should_refresh_key_after(RebuildTier::DRIFT_RETRAIN));
  EXPECT_TRUE(should_refresh_key_after(RebuildTier::INSERT_REBUILD));
  EXPECT_FALSE(should_refresh_key_after(RebuildTier::INSERT_APPEND));  // APPEND refreshes it
  EXPECT_FALSE(should_refresh_key_after(RebuildTier::FRAGMENT_COMPACT));
}

TEST(S3VectorTierCompactFirst, OnlyForDriftRebuildWithFragmentTrigger) {
  EXPECT_TRUE(should_compact_before_rebuild(RebuildTier::DRIFT_REBUILD, true, true));
  EXPECT_FALSE(should_compact_before_rebuild(RebuildTier::DRIFT_REBUILD, false, true));
  EXPECT_FALSE(should_compact_before_rebuild(RebuildTier::DRIFT_REBUILD, true, false));
  EXPECT_FALSE(should_compact_before_rebuild(RebuildTier::DRIFT_RETRAIN, true, true));
  EXPECT_FALSE(should_piggyback_compact(RebuildTier::KEY_REFRESH, true));
}

TEST(S3VectorTierNames, AllTiersNamed) {
  EXPECT_STREQ("DELETE_MERGE_COMPACT", tier_name(RebuildTier::DELETE_MERGE_COMPACT));
  EXPECT_STREQ("FRAGMENT_COMPACT", tier_name(RebuildTier::FRAGMENT_COMPACT));
  EXPECT_STREQ("INSERT_REBUILD", tier_name(RebuildTier::INSERT_REBUILD));
  EXPECT_STREQ("KEY_REFRESH", tier_name(RebuildTier::KEY_REFRESH));
}
