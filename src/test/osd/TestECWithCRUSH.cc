// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <algorithm>
#include <optional>
#include <gtest/gtest.h>
#include "crush/crush.h"   // CRUSH_ITEM_NONE
#include "osdc/SplitOp.h"
#include "test/osd/ECCrushTestFixture.h"
#include "test/osd/TestCommon.h"

using namespace std;

/**
 * TestECWithCRUSH - parameterized EC tests for pools configured with a real
 * CRUSH rule.
 *
 * ECCrushTestFixture (the base) builds a proper CRUSH map with a bucket
 * hierarchy and an EC-specific indep rule, and points the pool at that rule.
 * Unlike ECPeeringTestFixture, the pg_upmap is disabled (use_upmap() returns
 * false), so placement is driven entirely by CRUSH rule evaluation, and
 * peering, OSDMap validation, and all pool-level checks see a correctly
 * configured EC crush rule.
 *
 * The fixture is parameterized over BackendConfig for future expansion.
 * A single 2+1 ISA config is registered to start; add entries to
 * kECCrushConfigs to cover additional configurations.
 */
class TestECWithCRUSH : public ECCrushTestFixture,
                         public ::testing::WithParamInterface<BackendConfig> {
public:
  TestECWithCRUSH() : ECCrushTestFixture()
  {
    const auto& cfg = GetParam();
    k = cfg.k;
    m = cfg.m;
    stripe_unit = cfg.stripe_unit;
    ec_plugin = cfg.ec_plugin;
    ec_technique = cfg.ec_technique;
    pool_flags = cfg.pool_flags;
    num_zones = cfg.num_zones;
  }

  void SetUp() override
  {
    ECPeeringTestFixture::SetUp();
  }
};

// ---------------------------------------------------------------------------
// EC backend configurations for parameterized tests
// ---------------------------------------------------------------------------

namespace {

/**
 * kECCrushConfigs - EC configurations to test with real CRUSH placement.
 *
 * Each entry is a BackendConfig that controls k, m, stripe_unit, plugin, and
 * pool flags.  Add new entries here to cover additional configurations; no
 * other code changes are required.
 */
const std::vector<BackendConfig> kECCrushConfigs = {
  // ISA plugin with optimizations
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_ISA_Opt_k4m2_su4k_CRUSH"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_ISA_Opt_k4m2_su8k_CRUSH"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_ISA_Opt_k4m2_su16k_CRUSH"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_ISA_Opt_k2m1_su4k_CRUSH"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_ISA_Opt_k8m3_su4k_CRUSH"},

  // Jerasure plugin with optimizations
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su4k_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su8k_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_Jerasure_Opt_k4m2_su16k_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_Jerasure_Opt_k2m1_su4k_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_Jerasure_Opt_k8m3_su4k_CRUSH"},

  // 2-zone stretch configurations — CRUSH map has two datacenter buckets
  // (zone-0, zone-1), each with k+m single-OSD hosts.  The pool uses the
  // "ec_stretch_rule" built by add_simple_stretch_rule() in pre_peering_hook.
  {PGBackendTestFixture::EC, "isa",     "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 2, "EC_ISA_Opt_k4m2_su4k_2zone_CRUSH"},
  {PGBackendTestFixture::EC, "isa",     "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 2, "EC_ISA_Opt_k2m1_su4k_2zone_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure","reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 2, "EC_Jerasure_Opt_k4m2_su4k_2zone_CRUSH"},
  {PGBackendTestFixture::EC, "jerasure","reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 2, "EC_Jerasure_Opt_k2m1_su4k_2zone_CRUSH"},
};

}  // namespace

// ---------------------------------------------------------------------------
// Parameterized test instantiation
// ---------------------------------------------------------------------------

INSTANTIATE_TEST_SUITE_P(
  ECCrushBasic,
  TestECWithCRUSH,
  ::testing::ValuesIn(kECCrushConfigs),
  [](const ::testing::TestParamInfo<BackendConfig>& info) {
    return info.param.label;
  });

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/**
 * BasicWriteVerify - create an EC object and verify its contents.
 *
 * This is the canonical sanity test for the CRUSH-based fixture.  It:
 *   1. Asserts that the pool is Active/Clean after CRUSH-based peering.
 *   2. Creates an EC object and writes one full stripe of data.
 *   3. Reads the data back and verifies it matches what was written.
 *
 * All three operations are performed through the single create_and_write_verify
 * helper which combines the write and the verification into one call.
 */
TEST_P(TestECWithCRUSH, BasicWriteVerify)
{
  ASSERT_TRUE(all_shards_active())
    << "Pool must be Active/Clean after CRUSH-based peering before writing";

  const std::string obj_name = "crush_test_obj";
  const size_t data_size = stripe_unit * k;  // one full stripe
  const std::string data(data_size, 'X');

  // Create the object, write the data, and read it back in one call.
  create_and_write_verify(obj_name, data);
}

// ===========================================================================
// SplitOp::local_zone_for_acting_set() tests
//
// Tests zone resolution: one arbitrary OSD per zone is picked as a
// representative, its CRUSH distance to the client is computed, and the zone
// with the closest representative wins.
//
// A minimal 2-zone CRUSH map is built inline (no PG, no peering, no store)
// so that the CRUSH lookups produce real results.
// ===========================================================================

class TestLocalZoneForActingSet : public ::testing::Test {
protected:
  std::shared_ptr<OSDMap> osdmap;
  static constexpr int zone_size = 6;
  int num_zones = 2;

  void SetUp() override
  {
    CephContext* cct = g_ceph_context;
    const int num_osds = zone_size * num_zones;

    osdmap = std::make_shared<OSDMap>();
    uuid_d fsid;
    fsid.generate_random();
    int r = osdmap->build_simple(cct, 1, fsid, num_osds);
    ceph_assert(r == 0);

    // One datacenter per zone:
    //   root "default"
    //     ├─ datacenter "zone-0" → host "host-0" → osd.0 … osd.5
    //     └─ datacenter "zone-1" → host "host-1" → osd.6 … osd.11 (…)
    CrushWrapper crush;
    crush.create();
    OSDMap::_build_crush_types(crush);

    int root_type = crush.get_type_id("root");
    ceph_assert(root_type >= 0);
    int rootid = 0;
    r = crush.add_bucket(0, CRUSH_BUCKET_STRAW2, CRUSH_HASH_DEFAULT,
                         root_type, 0, nullptr, nullptr, &rootid);
    ceph_assert(r == 0);
    crush.set_item_name(rootid, "default");

    for (int z = 0; z < num_zones; z++) {
      std::map<std::string, std::string> loc;
      loc["root"]       = "default";
      loc["datacenter"] = "zone-" + std::to_string(z);
      loc["host"]       = "host-" + std::to_string(z);
      for (int i = 0; i < zone_size; i++) {
        int osd = z * zone_size + i;
        crush.insert_item(cct, osd, 1.0, "osd." + std::to_string(osd), loc);
      }
    }
    crush.finalize();

    OSDMap::Incremental crush_inc(osdmap->get_epoch() + 1);
    crush_inc.fsid = osdmap->get_fsid();
    crush.encode(crush_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    osdmap->apply_incremental(crush_inc);
  }

  std::multimap<std::string, std::string> make_loc(int zone_index)
  {
    std::multimap<std::string, std::string> loc;
    if (zone_index >= 0) {
      loc.emplace("datacenter", "zone-" + std::to_string(zone_index));
    }
    return loc;
  }

  // acting = [osd.0..5 (zone-0), osd.6..11 (zone-1), …]
  std::vector<int> make_acting()
  {
    std::vector<int> acting(zone_size * num_zones);
    for (int i = 0; i < (int)acting.size(); ++i) acting[i] = i;
    return acting;
  }
};

class TestLocalZoneForActingSet3Zone : public TestLocalZoneForActingSet {
protected:
  TestLocalZoneForActingSet3Zone() { num_zones = 3; }
};

TEST_F(TestLocalZoneForActingSet3Zone, ClientInZone2ReturnsTwo)
{
  auto loc = make_loc(2);
  auto acting = make_acting();
  EXPECT_EQ(2, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet3Zone, ClientZoneDownTieGoesToLowestZone)
{
  // zone-0 and zone-1 match only at root level, so neither is closer
  std::multimap<std::string, std::string> loc;
  loc.emplace("datacenter", "zone-2");
  loc.emplace("root", "default");
  auto acting = make_acting();
  for (int i = 2 * zone_size; i < 3 * zone_size; ++i) acting[i] = CRUSH_ITEM_NONE;
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet3Zone, MiddleZoneDownClientThereFallsBack)
{
  std::multimap<std::string, std::string> loc;
  loc.emplace("datacenter", "zone-1");
  loc.emplace("root", "default");
  auto acting = make_acting();
  for (int i = zone_size; i < 2 * zone_size; ++i) acting[i] = CRUSH_ITEM_NONE;
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet, ClientInZone0ReturnsZero)
{
  auto loc = make_loc(0);
  auto acting = make_acting();
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet, ClientInZone1ReturnsOne)
{
  auto loc = make_loc(1);
  auto acting = make_acting();
  EXPECT_EQ(1, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet, NoCrushLocationReturnsZero)
{
  std::multimap<std::string, std::string> empty_loc;
  auto acting = make_acting();
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, empty_loc));
}

TEST_F(TestLocalZoneForActingSet, AllZone0OsdsDownFallsBackToZero)
{
  auto loc = make_loc(0);
  auto acting = make_acting();
  // Mark all zone-0 OSDs as -1 so no representative can be found for zone-0.
  // With crush_location only specifying datacenter=zone-0,
  // get_common_ancestor_distance returns -ERANGE for zone-1's representative
  // (different datacenter, no higher-level match in loc).
  // Result: neither zone scores → returns 0 (default; falls back to zone 0).
  for (int i = 0; i < zone_size; ++i) acting[i] = CRUSH_ITEM_NONE;
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet, AllZone0OsdsDownWithRootLocPrefersZone1)
{
  // With root=default in crush_location, zone-1's representative OSD matches
  // at root level even though it is in a different datacenter.  Zone-0 has no
  // representative (all OSDs CRUSH_ITEM_NONE), so zone-1 is the only zone with
  // a finite score and wins.
  std::multimap<std::string, std::string> loc;
  loc.emplace("datacenter", "zone-0");
  loc.emplace("root", "default");
  auto acting = make_acting();
  for (int i = 0; i < zone_size; ++i) acting[i] = CRUSH_ITEM_NONE;
  EXPECT_EQ(1, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

// NOTE: num_zones<2 and acting-too-small guard cases are intentionally not
// duplicated here - they are already covered, without needing a real CRUSH
// map, by TestLocalZoneGuards.SingleZoneReturnsZero and
// TestLocalZoneGuards.ActingTooSmallReturnsZero in TestSplitOpsUT.cc (see
// the comment on that fixture: guard-path cases belong there, CRUSH-
// dependent cases belong here).

TEST_F(TestLocalZoneForActingSet, BalanceReadsPicksZoneFromActingSet)
{
  auto acting = make_acting();
  // With crush_location in zone-0, function returns 0.
  auto loc = make_loc(0);
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
  // Remove zone-0 OSDs from acting set; function falls back to 0 (default).
  for (int i = 0; i < zone_size; ++i) acting[i] = CRUSH_ITEM_NONE;
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, num_zones, zone_size, osdmap->crush.get(), g_ceph_context, loc));
}

TEST_F(TestLocalZoneForActingSet, ValidateFlagsAcceptsLocalizeReadsRegardlessOfECOptimizations)
{
  // The previous version of this test ("NonFastECBypassesZoneRouting")
  // claimed to check that non-fast-EC pools bypass zone routing, but its
  // only assertions were ASSERT_FALSE on the flags of a just-constructed
  // pg_pool_t - true for any default pool, and true regardless of what
  // validate_flags() or zone routing actually do.  Its comment also
  // asserted a "guard...in init_read" for FLAG_EC_OPTIMIZATIONS that does
  // not exist: grep over SplitOp.cc finds no reference to
  // FLAG_EC_OPTIMIZATIONS at all, and get_num_zones() (osd_types.h), which
  // drives zone routing in ECSplitOp::init_read(), is unconditional on that
  // flag. So "non-fast-EC pools bypass zone routing" is not a property this
  // module implements today, and cannot honestly be tested here.
  //
  // What IS real and testable is that SplitOp::validate_flags() accepts
  // LOCALIZE_READS on a multi-zone pool independently of
  // FLAG_EC_OPTIMIZATIONS - assert that directly, with the flag both absent
  // and present, rather than asserting facts about a pool that was never
  // passed to validate_flags().
  pg_pool_t pool;
  pool.type = pg_pool_t::TYPE_ERASURE;
  pool.num_zones = 2;

  EXPECT_TRUE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_LOCALIZE_READS, g_ceph_context));

  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  EXPECT_TRUE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_LOCALIZE_READS, g_ceph_context));
}

TEST_F(TestLocalZoneForActingSet, FastECLocalizeBothFlagsAccepted)
{
  pg_pool_t pool;
  pool.type = pg_pool_t::TYPE_ERASURE;
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  pool.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
  pool.num_zones = 2;
  // Both BALANCE_READS and LOCALIZE_READS should pass flag validation.
  EXPECT_TRUE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_BALANCE_READS, g_ceph_context));
  EXPECT_TRUE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_LOCALIZE_READS, g_ceph_context));
  // Neither should pass for writes.
  EXPECT_FALSE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_WRITE, g_ceph_context));
  EXPECT_FALSE(SplitOp::validate_flags(&pool, CEPH_OSD_FLAG_LOCALIZE_READS | CEPH_OSD_FLAG_WRITE, g_ceph_context));
  // No read flag at all should fail.
  EXPECT_FALSE(SplitOp::validate_flags(&pool, 0, g_ceph_context));
}

// ===========================================================================
// Peering on a real stretch EC pool (2 zones, 2+1, per-zone min_size k+m).
// ===========================================================================

class TestECStretchPeering : public ECCrushTestFixture {
public:
  TestECStretchPeering() : ECCrushTestFixture() {
    k = 2;
    m = 1;
    num_zones = 2;
    ec_plugin = "isa";
  }

protected:
  void pre_peering_hook() override {
    ECCrushTestFixture::pre_peering_hook();
    pg_pool_t updated = *osdmap->get_pg_pool(pool_id);
    updated.min_size = k + 1;
    updated.peering_crush_bucket_barrier =
      osdmap->crush->get_type_id("datacenter");
    updated.peering_crush_bucket_target = num_zones;
    updated.peering_crush_bucket_count = num_zones;
    updated.peering_crush_mandatory_member = CRUSH_ITEM_NONE;
    OSDMap::Incremental inc(osdmap->get_epoch() + 1);
    inc.fsid = osdmap->get_fsid();
    inc.new_pools[pool_id] = updated;
    osdmap->apply_incremental(inc);
  }

  // Trims the log, so that the up OSDs of a later remap need backfill.
  // Deleting the object leaves that backfill nothing to copy.
  void trim_log(bool delete_obj = false) {
    trim_min.emplace("osd_pg_log_trim_min", "1");
    trim_max.emplace("osd_pg_log_trim_max", "1000");
    osdmap->set_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT);
    const std::string data(stripe_unit * k, 'A');
    create_and_write_verify("obj", data);
    enable_log_trimming = true;
    set_target_pg_log_entries(1);
    for (int i = 0; i < 5; ++i) {
      write_verify("obj", 0, data, data.size());
    }
    if (delete_obj) {
      ASSERT_EQ(0, delete_object("obj"));
    }
    enable_log_trimming = false;
    ASSERT_GT(get_primary_test_pg()->get_peering_state()->get_info().log_tail,
              eversion_t());
  }

  // An empty upmap or pg_temp removes it.
  void remap(const vector<int> &upmap, const vector<int> &pg_temp,
             const vector<int> &osds_up = {}) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*osdmap);
    OSDMap::Incremental inc(next->get_epoch() + 1);
    inc.fsid = next->get_fsid();
    if (upmap.empty()) {
      inc.old_pg_upmap.insert(pgid);
    } else {
      inc.new_pg_upmap[pgid] =
        mempool::osdmap::vector<int32_t>(upmap.begin(), upmap.end());
    }
    vector<int> temp;
    if (!pg_temp.empty()) {
      temp = next->pgtemp_primaryfirst(*next->get_pg_pool(pool_id), pg_temp);
    }
    inc.new_pg_temp[pgid] =
      mempool::osdmap::vector<int32_t>(temp.begin(), temp.end());
    next->apply_incremental(inc);
    for (int osd : osds_up) {
      OSDMapTestHelpers::mark_osd_up(next, osd);
    }
    update_osdmap_with_peering(next);
    event_loop->run_until_idle();
  }

  void set_backfill_progress(const pg_shard_t &t, const hobject_t &progress) {
    get_primary_test_pg()->get_peering_state()->update_peer_last_backfill(
      t, progress);
    ObjectStore::Transaction tx;
    get_test_pg(t)->get_peering_state()->update_backfill_progress(
      progress, pg_stat_t(), false, tx);
  }

  void complete_backfill(const pg_shard_t &t) {
    set_backfill_progress(t, hobject_t::get_max());
    get_test_pg(t)->get_peering_state()->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(), osdmap->get_epoch(), RecoveryDone()),
      get_test_pg(t)->get_peering_ctx());
  }

  void finish_backfill() {
    get_primary_test_pg()->get_peering_state()->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(), osdmap->get_epoch(), PeeringState::Backfilled()),
      get_primary_test_pg()->get_peering_ctx());
    new_epoch_loop();
  }

  // Swaps the zone blocks with a pg-upmap while a pg_temp keeps acting set
  // *a, then completes the backfill of every new up shard but the one of
  // position y_pos.  That one is past every object the tests write (none
  // has hash 0xffffffff), so it gets their writes as a real backfill target
  // would, but is not complete.
  void swap_zone_blocks_but(unsigned y_pos, vector<int> *a) {
    // The monitor's min_size for a 2+1 stretch pool.
    set_pool_min_size(k);
    trim_log(true);

    int acting_primary;
    osdmap->pg_to_acting_osds(pgid, a, &acting_primary);
    const vector<int> up = {(*a)[3], (*a)[4], (*a)[5],
                            (*a)[0], (*a)[1], (*a)[2]};
    remap(up, *a);
    PeeringState *ps = get_primary_test_pg()->get_peering_state();
    ASSERT_EQ(ps->get_acting(), *a);
    ASSERT_EQ(ps->get_backfill_targets().size(), up.size());

    const pg_shard_t y(up[y_pos], shard_id_t(y_pos));
    for (const auto &t : ps->get_backfill_targets()) {
      if (t != y) {
        complete_backfill(t);
      }
    }
    set_backfill_progress(y, hobject_t(object_t("progress"), "", CEPH_NOSNAP,
                                       0xffffffff, pool_id, ""));
  }

  // Sets a pg-upmap as the monitor does: it cleans the pending map's upmaps
  // before it commits.
  void upmap_through_monitor(const vector<int> &upmap) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*osdmap);
    OSDMap::Incremental inc(next->get_epoch() + 1);
    inc.fsid = next->get_fsid();
    inc.new_pg_upmap[pgid] =
      mempool::osdmap::vector<int32_t>(upmap.begin(), upmap.end());
    OSDMap pending;
    pending.deepish_copy_from(*next);
    pending.apply_incremental(inc);
    pending.clean_pg_upmaps(g_ceph_context, &inc);
    next->apply_incremental(inc);
    update_osdmap_with_peering(next);
    event_loop->run_until_idle();
  }

  std::optional<ScopedConfig> trim_min;
  std::optional<ScopedConfig> trim_max;
};

// A pg-upmap that puts OSDs of both zones in each zone block.  Peering
// serves each block from one zone, and with this upmap it cannot keep min_size
// in both, so the PG would stay peered for as long as the upmap stayed (seen
// in teuthology job 722871).  The monitor cancels such an upmap.
TEST_F(TestECStretchPeering, UpmapAcrossZoneBlocksKeepsPGActive)
{
  ASSERT_TRUE(all_shards_active());
  vector<int> acting;
  int primary;
  osdmap->pg_to_acting_osds(pgid, &acting, &primary);
  upmap_through_monitor({acting[5], acting[4], acting[1],
                         acting[3], acting[2], acting[0]});
  EXPECT_FALSE(osdmap->have_pg_upmaps(pgid));
  EXPECT_TRUE(get_primary_test_pg()->get_peering_state()->is_active())
    << get_state_name(0);
}

// Losing a whole zone leaves the PG peered until degraded stretch mode names the surviving zone as mandatory.
TEST_F(TestECStretchPeering, ZoneLoss_PeeredUntilDegradedStretchMode)
{
  ASSERT_TRUE(all_shards_active());
  vector<int> acting;
  int acting_primary;
  osdmap->pg_to_acting_osds(pgid, &acting, &acting_primary);
  const int zone_size = k + m;
  const int primary_zone =
    osdmap->crush->get_parent_of_type(acting_primary, 8,
                                      osdmap->get_pg_pool(pool_id)->crush_rule);
  vector<int> other_zone_osds;
  for (int i = 0; i < num_zones * zone_size; ++i) {
    if (osdmap->crush->get_parent_of_type(
          i, 8, osdmap->get_pg_pool(pool_id)->crush_rule) != primary_zone) {
      other_zone_osds.push_back(i);
    }
  }
  ASSERT_EQ(other_zone_osds.size(), (size_t)zone_size);

  mark_osds_down(other_zone_osds);
  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  EXPECT_TRUE(ps->is_peered()) << get_state_name(0);
  EXPECT_FALSE(ps->is_active()) << get_state_name(0);

  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  pg_pool_t degraded = *new_osdmap->get_pg_pool(pool_id);
  degraded.peering_crush_bucket_count = 1;
  degraded.peering_crush_bucket_target = 1;
  degraded.peering_crush_mandatory_member = primary_zone;
  OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
  inc.fsid = new_osdmap->get_fsid();
  inc.new_pools[pool_id] = degraded;
  new_osdmap->apply_incremental(inc);
  update_osdmap_with_peering(new_osdmap);

  ps = get_primary_test_pg()->get_peering_state();
  EXPECT_TRUE(ps->is_active()) << get_state_name(0);
}

// A pg-upmap swapping the two zone blocks while a pg_temp still pins the old
// acting set, with a trimmed log so the up OSDs need backfill for their new
// shards.  The old acting set keeps serving and the up OSDs are backfilled.
TEST_F(TestECStretchPeering, ZoneBlockSwapWithPgTemp_NoChooseActingAbort)
{
  ASSERT_TRUE(osdmap->get_pg_pool(pool_id)->is_stretch_pool());
  ASSERT_TRUE(all_shards_active());
  trim_log();

  vector<int> up, acting;
  int up_primary, acting_primary;
  osdmap->pg_to_up_acting_osds(pgid, &up, &up_primary, &acting, &acting_primary);
  const int zone_size = k + m;
  vector<int> swapped(acting.begin() + zone_size, acting.end());
  swapped.insert(swapped.end(), acting.begin(), acting.begin() + zone_size);
  remap(swapped, acting);

  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  EXPECT_TRUE(ps->is_active()) << get_state_name(0);
  EXPECT_EQ(ps->get_acting(), acting);
  set<pg_shard_t> expected_backfill;
  for (unsigned i = 0; i < swapped.size(); ++i) {
    expected_backfill.insert(pg_shard_t(swapped[i], shard_id_t(i)));
  }
  EXPECT_EQ(ps->get_backfill_targets(), expected_backfill);
}

// A pg-upmap swaps the two zone blocks while a pg_temp keeps the old acting
// set.  Once every up OSD is backfilled, Recovered must ask to drop the
// pg_temp rather than abort in choose_acting.
TEST_F(TestECStretchPeering, BackfilledZoneBlockSwap_RecoveredDropsPgTemp)
{
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_TRUE(all_shards_active());
  trim_log();

  vector<int> a;
  int acting_primary;
  osdmap->pg_to_acting_osds(pgid, &a, &acting_primary);
  const vector<int> up = {a[3], a[4], a[5], a[0], a[1], a[2]};
  remap(up, a);

  TestPG *primary = get_primary_test_pg();
  PeeringState *ps = primary->get_peering_state();
  ASSERT_EQ(ps->get_up(), up);
  ASSERT_EQ(ps->get_acting(), a);
  ASSERT_STREQ(ps->get_current_state(), "Started/Primary/Active/Backfilling");
  set<pg_shard_t> targets;
  for (unsigned i = 0; i < up.size(); ++i) {
    targets.insert(pg_shard_t(up[i], shard_id_t(i)));
  }
  ASSERT_EQ(ps->get_backfill_targets(), targets);
  for (const auto &t : targets) {
    complete_backfill(t);
  }

  ASSERT_FALSE(primary->get_peering_listener()->pg_temp_wanted);
  EXPECT_EXIT({
      finish_backfill();
      _exit(get_primary_test_pg()->get_peering_state()->get_acting() == up ?
            0 : 1);
    }, ::testing::ExitedWithCode(0), "");
}

// The k up shards of one zone block take every write while the other zone
// is down.  When that zone returns, with the pg-upmap giving the full up set
// again, those writes must stay recoverable.
TEST_F(TestECStretchPeering, ReturningZone_NewestWritesNotUnfound)
{
  ASSERT_TRUE(all_shards_active());
  // The monitor's min_size for a 2+1 stretch pool, so k shards take writes.
  set_pool_min_size(k);
  trim_log(true);

  const int N = CRUSH_ITEM_NONE;
  vector<int> a;
  int acting_primary;
  osdmap->pg_to_acting_osds(pgid, &a, &acting_primary);
  const vector<int> upmapped = {a[3], a[4], a[5], a[0], a[1], a[2]};
  remap(upmapped, a);
  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  ASSERT_EQ(ps->get_acting(), a);
  ASSERT_EQ(ps->get_backfill_targets().size(), upmapped.size());

  mark_osds_down({a[3], a[4], a[5]});
  enter_degraded_stretch_mode(a[0] / (k + m));
  ps = get_primary_test_pg()->get_peering_state();
  ASSERT_EQ(ps->get_acting(), (vector<int>{a[0], a[1], a[2], N, N, N}));
  ASSERT_STREQ(ps->get_current_state(), "Started/Primary/Active/Backfilling");
  const set<pg_shard_t> zone_a_targets = {pg_shard_t(a[0], shard_id_t(3)),
                                          pg_shard_t(a[1], shard_id_t(4)),
                                          pg_shard_t(a[2], shard_id_t(5))};
  ASSERT_EQ(ps->get_backfill_targets(), zone_a_targets);
  for (const auto &t : zone_a_targets) {
    complete_backfill(t);
  }
  finish_backfill();
  ASSERT_EQ(get_primary_test_pg()->get_peering_state()->get_acting(),
            (vector<int>{N, N, N, a[0], a[1], a[2]}));

  mark_osd_down(a[2]);
  ps = get_primary_test_pg()->get_peering_state();
  ASSERT_EQ(ps->get_acting(), (vector<int>{N, N, N, a[0], a[1], N}));
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  const std::string data(stripe_unit * k, 'B');
  const vector<std::string> newest = {"newest0", "newest1", "newest2"};
  for (const auto &name : newest) {
    create_and_write_verify(name, data);
  }

  // Without the upmap the newest shards are strays while the PG writes on.
  remap({}, {});
  ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  ASSERT_EQ(0u, ps->get_num_unfound());
  create_and_write_verify("later", data);

  remap(upmapped, {}, {a[2], a[3], a[4], a[5]});
  ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  for (const auto &name : newest) {
    EXPECT_FALSE(ps->get_missing_loc().is_unfound(make_test_object(name)))
      << name;
  }
  EXPECT_EQ(0u, ps->get_num_unfound());
}

// A pg-upmap swaps the zone blocks while a pg_temp keeps the old acting
// set.  Before the last new up shard of block 1 (y) is backfilled, the OSD
// of another, complete one (x) restarts and misses a few writes, and the
// writes that follow outrun the PG log.  x must be caught up from the log,
// not backfilled again from scratch, and keep getting writes, so that the
// PG moves to up when y's backfill finishes.
TEST_F(TestECStretchPeering, ZoneBlockSwap_RestartedUpShardKeptCurrent)
{
  ASSERT_TRUE(all_shards_active());
  vector<int> a;
  ASSERT_NO_FATAL_FAILURE(swap_zone_blocks_but(4, &a));
  const vector<int> up = {a[3], a[4], a[5], a[0], a[1], a[2]};
  const pg_shard_t x(a[2], shard_id_t(5));
  const pg_shard_t y(a[1], shard_id_t(4));

  const std::string data(stripe_unit * k, 'B');
  const vector<std::string> missed = {"missed0", "missed1"};
  mark_osd_down(x.osd);
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active());
  for (const auto &name : missed) {
    create_and_write_verify(name, data);
  }
  mark_osd_up(x.osd);
  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  ASSERT_EQ(ps->get_acting(), a);
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  ASSERT_TRUE(ps->is_backfill_target(x));
  ASSERT_TRUE(ps->get_peer_info(x).last_backfill.is_max());
  for (const auto &name : missed) {
    run_recovery(name, false, data);
  }
  ASSERT_FALSE(get_primary_test_pg()->get_peering_state()->needs_recovery());

  // More writes than the PG log keeps.
  enable_log_trimming = true;
  set_target_pg_log_entries(2);
  vector<std::string> later;
  for (int i = 0; i < 6; ++i) {
    later.push_back("later" + std::to_string(i));
    create_and_write_verify(later.back(), data);
  }
  enable_log_trimming = false;

  complete_backfill(y);
  ASSERT_STREQ(get_primary_test_pg()->get_peering_state()->get_current_state(),
               "Started/Primary/Active/Backfilling");
  finish_backfill();

  ps = get_primary_test_pg()->get_peering_state();
  EXPECT_EQ(ps->get_acting(), up) << ps->get_current_state();
  EXPECT_EQ(0u, ps->get_num_unfound());
  for (const auto &name : missed) {
    verify_object(name);
  }
  for (const auto &name : later) {
    verify_object(name);
  }
}

// x, a complete up shard waiting for its zone block, misses an overwrite
// while its OSD restarts.  It is caught up from the log, and its missing
// object is counted until it is recovered.
TEST_F(TestECStretchPeering, ZoneBlockSwap_RestartedUpShardMissingCounted)
{
  ASSERT_TRUE(all_shards_active());
  vector<int> a;
  ASSERT_NO_FATAL_FAILURE(swap_zone_blocks_but(4, &a));
  const pg_shard_t x(a[2], shard_id_t(5));

  const std::string data(stripe_unit * k, 'B');
  const std::string overwrite(stripe_unit * k, 'C');
  create_and_write_verify("obj", data);
  mark_osd_down(x.osd);
  write_verify("obj", 0, overwrite, data.size());
  mark_osd_up(x.osd);

  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  ASSERT_TRUE(ps->is_backfill_target(x));
  ASSERT_TRUE(ps->get_peer_info(x).last_backfill.is_max());
  ps->prepare_stats_for_publish(std::nullopt, object_stat_collection_t());
  EXPECT_EQ(1, ps->get_peer_info(x).stats.stats.sum.num_objects_missing);

  run_recovery("obj", false, overwrite);
  ps = get_primary_test_pg()->get_peering_state();
  ps->prepare_stats_for_publish(std::nullopt, object_stat_collection_t());
  EXPECT_EQ(0, ps->get_peer_info(x).stats.stats.sum.num_objects_missing);
}

// x, a complete up shard waiting for its zone block, falls off the log of
// every other shard while its OSD is down, but not off the log of the
// primary, whose OSD was down too.  Both OSDs return in the same map.  x is
// not contiguous with the auth log, so it is backfilled again from scratch.
TEST_F(TestECStretchPeering, ZoneBlockSwap_UpShardBehindAuthLogRestarted)
{
  ASSERT_TRUE(all_shards_active());
  vector<int> a;
  // The shard the primary takes the log from (the lowest OSD with the newest
  // log) is one that can be primary, so GetLog does not repeat.
  ASSERT_NO_FATAL_FAILURE(swap_zone_blocks_but(0, &a));
  const pg_shard_t x(a[4], shard_id_t(1));
  const pg_shard_t p(a[0], shard_id_t(0));
  const pg_shard_t other(a[1], shard_id_t(1));

  const std::string data(stripe_unit * k, 'B');
  int n = 0;
  mark_osd_down(x.osd);
  for (int i = 0; i < 3; ++i) {
    create_and_write_verify("obj" + std::to_string(n++), data);
  }
  mark_osd_down(p.osd);
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active());
  enable_log_trimming = true;
  set_target_pg_log_entries(3);
  for (int i = 0; i < 2; ++i) {
    create_and_write_verify("obj" + std::to_string(n++), data);
  }
  enable_log_trimming = false;

  const pg_info_t &xi = get_test_pg(x)->get_peering_state()->get_info();
  const pg_info_t &pi = get_test_pg(p)->get_peering_state()->get_info();
  const pg_info_t &oi = get_test_pg(other)->get_peering_state()->get_info();
  ASSERT_LE(pi.log_tail, xi.last_update);
  ASSERT_LT(xi.last_update, oi.log_tail);
  ASSERT_LE(oi.log_tail, pi.last_update);

  remap({a[3], a[4], a[5], a[0], a[1], a[2]}, a, {p.osd, x.osd});
  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  ASSERT_EQ(ps->get_primary(), p);
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  ASSERT_TRUE(ps->is_backfill_target(x));
  EXPECT_EQ(ps->get_peer_info(x).last_backfill, hobject_t());
}

// An older release's 'osd pool stretch set' gave this 2+1 pool stretch values
// over two datacenters and left its size at 3, so the pool has one zone.
class TestECOlderStretchValues : public ECCrushTestFixture {
public:
  TestECOlderStretchValues() : ECCrushTestFixture() {
    k = 2;
    m = 1;
    ec_plugin = "isa";
  }

protected:
  void pre_peering_hook() override {
    ECCrushTestFixture::pre_peering_hook();
    // osd.0 and osd.1 in datacenter zone-0, osd.2 in zone-1
    CrushWrapper crush;
    crush.create();
    OSDMap::_build_crush_types(crush);
    int root = 0;
    int r = crush.add_bucket(0, CRUSH_BUCKET_STRAW2, CRUSH_HASH_DEFAULT,
                             crush.get_type_id("root"), 0, nullptr, nullptr,
                             &root);
    ceph_assert(r == 0);
    crush.set_item_name(root, "default");
    for (int osd = 0; osd < k + m; ++osd) {
      OSDMapTestHelpers::insert_stretch_osd(g_ceph_context, crush, osd, osd / 2);
    }
    std::stringstream ss;
    const int rule = crush.add_simple_rule(
      "ec_rule", "default", "host", "", "indep", pg_pool_t::TYPE_ERASURE, &ss);
    ceph_assert(rule >= 0);
    crush.finalize();

    pg_pool_t updated = *osdmap->get_pg_pool(pool_id);
    updated.crush_rule = rule;
    updated.peering_crush_bucket_barrier = crush.get_type_id("datacenter");
    updated.peering_crush_bucket_target = 2;
    updated.peering_crush_bucket_count = 2;
    updated.peering_crush_mandatory_member = CRUSH_ITEM_NONE;
    OSDMap::Incremental inc(osdmap->get_epoch() + 1);
    inc.fsid = osdmap->get_fsid();
    crush.encode(inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.new_pools[pool_id] = updated;
    osdmap->apply_incremental(inc);
  }
};

TEST_F(TestECOlderStretchValues, PeersAsOneZone)
{
  ASSERT_EQ(1u, osdmap->get_pg_pool(pool_id)->get_num_zones());
  ASSERT_TRUE(all_shards_active());
  const std::string data(stripe_unit * k, 'A');
  create_and_write_verify("obj", data);
}

// A CRUSH rule that puts several shards of the PG on one OSD, as a rule with
// more than one take step can do. When the OSD of shard 0 goes down, the first
// shard left can be a data shard of an OSD that also has the first shard that
// may be primary. The PG has to get to that shard, and every client has to
// send its ops again when it does.
class TestECShardsShareOSD : public ECCrushTestFixture {
public:
  TestECShardsShareOSD(int k, int m, const vector<int> &up)
    : placement(up) {
    this->k = k;
    this->m = m;
    ec_plugin = "isa";
    monitor_pg_temp = true;
  }

  static constexpr int N = CRUSH_ITEM_NONE;

protected:
  // A rule that gives shard i to osds[i].
  void set_placement(const OSDMap &map, const vector<int> &osds,
                     OSDMap::Incremental *inc) {
    CrushWrapper crush;
    bufferlist bl;
    map.crush->encode(bl, CEPH_FEATURES_SUPPORTED_DEFAULT);
    auto p = bl.cbegin();
    crush.decode(p);
    const int rule = crush.add_rule(-1, 2 * osds.size(),
                                    pg_pool_t::TYPE_ERASURE);
    ceph_assert(rule >= 0);
    int step = 0;
    for (int osd : osds) {
      crush.set_rule_step_take(rule, step++, osd);
      crush.set_rule_step_emit(rule, step++);
    }
    crush.finalize();
    crush.encode(inc->crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    pg_pool_t updated = *map.get_pg_pool(pool_id);
    updated.crush_rule = rule;
    inc->new_pools[pool_id] = updated;
  }

  void pre_peering_hook() override {
    ECCrushTestFixture::pre_peering_hook();
    OSDMap::Incremental inc(osdmap->get_epoch() + 1);
    inc.fsid = osdmap->get_fsid();
    set_placement(*osdmap, placement, &inc);
    osdmap->apply_incremental(inc);
  }

  // The target of an op in flight, as the client sees it. Clients older than
  // Tentacle, and the kernel client, take the order of pg_temp for that of the
  // shards.
  struct Client {
    bool undoes_primaryfirst;
    int primary = -1;
    vector<int> acting;
    epoch_t sent = 0;
  };
  vector<Client> clients = {{true}, {false}};

  // The acting sets and primaries that the PG had, in order. The test clears
  // this before it changes the OSDMap.
  using Interval = std::pair<vector<int>, pg_shard_t>;
  vector<Interval> intervals;

  // The interval in which this is the only shard.
  Interval alone(const pg_shard_t &shard) const {
    vector<int> acting(k + m, N);
    acting[shard.shard.id] = shard.osd;
    return {acting, shard};
  }

  void new_osdmap_hook() override {
    int primary = -1;
    vector<int> acting;
    osdmap->pg_to_acting_osds(pgid, &acting, &primary);
    spg_t primary_pg;
    ASSERT_TRUE(osdmap->get_primary_shard(pgid, &primary_pg));
    const Interval interval(acting, pg_shard_t(primary, primary_pg.shard));
    if (intervals.empty() || intervals.back() != interval) {
      intervals.push_back(interval);
    }
    const vector<int> pg_temp_order = osdmap->has_pgtemp(pgid) ?
      osdmap->pgtemp_primaryfirst(*osdmap->get_pg_pool(pool_id), acting) :
      acting;
    for (auto &client : clients) {
      const auto &seen = client.undoes_primaryfirst ? acting : pg_temp_order;
      // Objecter::is_pg_changed()
      if (OSDMap::primary_changed_broken(client.primary, client.acting,
                                         primary, seen)) {
        client.sent = osdmap->get_epoch();
      }
      client.primary = primary;
      client.acting = seen;
    }
  }

  void check_active(const vector<int> &acting, int primary_shard) {
    const pg_shard_t primary(acting[primary_shard], shard_id_t(primary_shard));
    TestPG *test_pg = get_primary_test_pg();
    ASSERT_NE(nullptr, test_pg);
    EXPECT_EQ(primary, test_pg->pg_whoami);
    PeeringState *ps = get_test_pg(primary)->get_peering_state();
    EXPECT_EQ(primary, ps->get_primary());
    EXPECT_EQ(acting, ps->get_acting());
    ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
    // The OSD drops an op that is older than this.
    for (const auto &client : clients) {
      EXPECT_GE(client.sent, ps->get_info().history.same_primary_since)
        << (client.undoes_primaryfirst ? "current client" : "old client");
    }
  }

  const vector<int> placement;
};

struct SharedOSDPlacement {
  std::string name;
  int k;
  int m;
  vector<int> up;
  // the primary once osd.0 is down
  int primary_shard;
};

class TestECShard0Down :
  public TestECShardsShareOSD,
  public ::testing::WithParamInterface<SharedOSDPlacement> {
public:
  TestECShard0Down()
    : TestECShardsShareOSD(GetParam().k, GetParam().m, GetParam().up) {}
};

INSTANTIATE_TEST_SUITE_P(
  ECShardsShareOSD,
  TestECShard0Down,
  ::testing::Values(
    SharedOSDPlacement{"AllOnOneOSD", 2, 2, {0, 1, 0, 1}, 3},
    // The primary's position in pg_temp is that of shard 1 without pg_temp.
    SharedOSDPlacement{"SamePositionInPgTemp", 2, 1, {0, 1, 1}, 2},
    SharedOSDPlacement{"OtherOSDMayBePrimary", 2, 2, {0, 1, 1, 2}, 2},
    SharedOSDPlacement{"OtherOSDIsPrimary", 2, 2, {0, 1, 2, 1}, 2},
    SharedOSDPlacement{"TwoShardsOnEachOSD", 4, 2, {0, 1, 2, 0, 1, 2}, 4}),
  [](const ::testing::TestParamInfo<SharedOSDPlacement> &info) {
    return info.param.name;
  });

TEST_P(TestECShard0Down, PGStaysActive)
{
  ASSERT_NO_FATAL_FAILURE(check_active(placement, 0));
  const std::string data(stripe_unit * k, 'A');
  const std::string overwrite(stripe_unit * k, 'B');
  create_and_write_verify("obj", data);

  vector<int> degraded = placement;
  std::replace(degraded.begin(), degraded.end(), 0, N);
  const pg_shard_t first(1, shard_id_t(1));
  const pg_shard_t last(degraded[GetParam().primary_shard],
                        shard_id_t(GetParam().primary_shard));
  vector<Interval> expected{{degraded, first}};
  if (first.osd == last.osd) {
    // No other OSD may become the primary on the way: if it runs an older
    // release, it asks to remove the pg_temp, and all starts again.
    expected.push_back(alone(first));
    expected.push_back(alone(last));
  }
  expected.emplace_back(degraded, last);
  intervals.clear();
  mark_osd_down(0);
  EXPECT_EQ(expected, intervals);
  ASSERT_NO_FATAL_FAILURE(check_active(degraded, GetParam().primary_shard));
  write_verify("obj", 0, overwrite, data.size());

  // The PG keeps its primary, and has nothing more to ask of the monitor.
  const epoch_t epoch = osdmap->get_epoch();
  advance_epoch();
  EXPECT_EQ(epoch + 1, osdmap->get_epoch());
  ASSERT_NO_FATAL_FAILURE(check_active(degraded, GetParam().primary_shard));

  mark_osd_up(0);
  ASSERT_NO_FATAL_FAILURE(check_active(placement, 0));
  EXPECT_FALSE(osdmap->has_pgtemp(pgid));
  run_recovery("obj", true, overwrite);
  EXPECT_TRUE(primary_is_clean());
}

class TestECStrayMayBePrimary : public TestECShardsShareOSD {
public:
  TestECStrayMayBePrimary() : TestECShardsShareOSD(2, 1, {0, 1, 1}) {}
};

// The shard that may be primary is no longer in up, so that the PG has only
// the shard that may not be: the first step only sets a pg_temp.
TEST_F(TestECStrayMayBePrimary, PGStaysActive)
{
  ASSERT_NO_FATAL_FAILURE(check_active(placement, 0));
  const std::string data(stripe_unit * k, 'A');
  create_and_write_verify("obj", data);

  auto next = std::make_shared<OSDMap>();
  next->deepish_copy_from(*osdmap);
  OSDMap::Incremental inc(next->get_epoch() + 1);
  inc.fsid = next->get_fsid();
  set_placement(*next, {0, 1, 2}, &inc);
  next->apply_incremental(inc);
  OSDMapTestHelpers::mark_osds_down(next, {0, 2});
  intervals.clear();
  update_osdmap_with_peering(next);

  vector<int> up;
  int primary;
  osdmap->pg_to_up_acting_osds(pgid, &up, &primary, nullptr, nullptr);
  ASSERT_EQ((vector<int>{N, 1, N}), up);
  const pg_shard_t first(1, shard_id_t(1));
  const pg_shard_t last(1, shard_id_t(2));
  EXPECT_EQ((vector<Interval>{alone(first), alone(last), {{N, 1, 1}, last}}),
            intervals);
  ASSERT_NO_FATAL_FAILURE(check_active({N, 1, 1}, 2));
  verify_object("obj");
}

class TestECPrimaryNeedsBackfill : public TestECShardsShareOSD {
public:
  TestECPrimaryNeedsBackfill() : TestECShardsShareOSD(2, 2, {0, 1, 1, 1}) {}
};

// The primary may not be primary, and it needs backfill, so the acting set that
// it wants has only the other two shards of its OSD. Both may be primary. The
// PG hung if the first step left them out and so had no shard at all: the
// monitor removes such a pg_temp.
TEST_F(TestECPrimaryNeedsBackfill, PGStaysActive)
{
  ASSERT_NO_FATAL_FAILURE(check_active(placement, 0));
  const std::string data(stripe_unit * k, 'A');
  create_and_write_verify("obj", data);

  const pg_shard_t first(1, shard_id_t(1));
  const pg_shard_t last(1, shard_id_t(2));
  ObjectStore::Transaction tx;
  get_test_pg(first)->get_peering_state()->update_backfill_progress(
    hobject_t(), pg_stat_t(), false, tx);

  // Shard 2 becomes a stray.
  auto next = std::make_shared<OSDMap>();
  next->deepish_copy_from(*osdmap);
  OSDMap::Incremental inc(next->get_epoch() + 1);
  inc.fsid = next->get_fsid();
  set_placement(*next, {0, 1, 0, 1}, &inc);
  next->apply_incremental(inc);
  OSDMapTestHelpers::mark_osd_down(next, 0);
  intervals.clear();
  update_osdmap_with_peering(next);

  EXPECT_EQ((vector<Interval>{{{N, 1, N, 1}, first}, alone(first), alone(last),
                              {{N, N, 1, 1}, last}}),
            intervals);
  ASSERT_NO_FATAL_FAILURE(check_active({N, N, 1, 1}, 2));
  EXPECT_EQ(set<pg_shard_t>{first},
            get_test_pg(last)->get_peering_state()->get_backfill_targets());
  verify_object("obj");
}

class TestECUpPrimaryMayNotBePrimary : public TestECShardsShareOSD {
public:
  TestECUpPrimaryMayNotBePrimary()
    : TestECShardsShareOSD(2, 2, {0, 1, 2, 3}) {}
};

// Each shard has its own OSD. Without that of shard 0 the first shard of up is
// one that may not be primary, so the PG needs a pg_temp even if acting is like
// up. When an async recovery ends, the primary must not ask to remove it:
// shard 1 would be the primary until it has got a pg_temp again.
TEST_F(TestECUpPrimaryMayNotBePrimary, KeepsPgTempAfterRecovery)
{
  ScopedConfig async_recovery("osd_async_recovery_min_cost", "0");
  const std::string data(stripe_unit * k, 'A');
  const std::string overwrite(stripe_unit * k, 'B');
  create_and_write_verify("obj", data);

  mark_osd_down(0);
  ASSERT_NO_FATAL_FAILURE(check_active({N, 1, 2, 3}, 2));
  mark_osd_down(1);
  ASSERT_NO_FATAL_FAILURE(check_active({N, N, 2, 3}, 2));
  write_verify("obj", 0, overwrite, data.size());
  mark_osd_up(1);
  ASSERT_NO_FATAL_FAILURE(check_active({N, N, 2, 3}, 2));
  ASSERT_EQ(set<pg_shard_t>{pg_shard_t(1, shard_id_t(1))},
            get_primary_test_pg()->get_peering_state()
              ->get_async_recovery_targets());

  // The primary of this fixture does not update how many objects its peers
  // miss, so the shard would be a target again when it has recovered.
  ScopedConfig no_async_recovery("osd_async_recovery_min_cost", "100");
  intervals.clear();
  run_recovery("obj", false, overwrite);
  new_epoch_loop();
  const pg_shard_t primary(2, shard_id_t(2));
  EXPECT_EQ((vector<Interval>{{{N, N, 2, 3}, primary},
                              {{N, 1, 2, 3}, primary}}),
            intervals);
  ASSERT_NO_FATAL_FAILURE(check_active({N, 1, 2, 3}, 2));
  EXPECT_TRUE(osdmap->has_pgtemp(pgid));
  verify_object("obj");
}
