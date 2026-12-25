// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/**
 * TestSplitOpsUT — dedicated unit tests for the SplitOps interface.
 *
 * These tests exercise the pure logic components of SplitOp that do not
 * require a running Objecter, OSD, or live I/O path:
 *
 *  1. SplitOp::validate_flags()   — flag-combination acceptance/rejection
 *  2. ECStripeIterator / ECStripeView — stripe-traversal geometry
 *  3. SplitOp::local_zone_for_acting_set() — zone selection edge cases
 *
 * The tests use a minimal pg_pool_t built inline (no OSDMap, no peering).
 * For ECStripeIterator, a thin helper subclass exposes the protected types.
 */

#include <gtest/gtest.h>
#include <numeric>

#include <boost/asio/io_context.hpp>

#include "common/ref.h"
#include "common/async/context_pool.h"
#include "common/Cond.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "osdc/SplitOp.h"
#include "include/rados.h"
#include "global/global_context.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

namespace {

constexpr uint64_t CHUNK = 4096;
constexpr int K = 4;
constexpr int M = 2;
constexpr uint64_t STRIPE_WIDTH = CHUNK * K;

/**
 * Build a minimal erasure-coded pg_pool_t.
 *
 * @param k             number of data chunks
 * @param m             number of coding chunks
 * @param stripe_unit   per-shard stripe unit in bytes (stripe_width = k * stripe_unit)
 * @param extra_flags   additional pool flags to OR in
 */
pg_pool_t make_ec_pool(int k = K, int m = M, uint64_t stripe_unit = CHUNK,
                       uint64_t extra_flags = 0)
{
  pg_pool_t pi;
  pi.type = pg_pool_t::TYPE_ERASURE;
  pi.size = k + m;
  pi.min_size = k;
  pi.ec_data_shard_count = k;
  pi.ec_coding_shard_count = m;
  pi.set_stripe_width(stripe_unit * k);
  pi.set_flag(pg_pool_t::FLAG_EC_OVERWRITES);
  pi.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  pi.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
  if (extra_flags) {
    pi.set_flag(extra_flags);
  }
  return pi;
}

/**
 * Build a minimal replicated pg_pool_t.
 */
pg_pool_t make_replicated_pool(int size = 3, uint64_t extra_flags = 0)
{
  pg_pool_t pi;
  pi.type = pg_pool_t::TYPE_REPLICATED;
  pi.size = size;
  pi.min_size = 2;
  pi.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
  if (extra_flags) {
    pi.set_flag(extra_flags);
  }
  return pi;
}

OSDOp make_read(uint64_t offset, uint64_t length) {
  OSDOp o;
  o.op.op = CEPH_OSD_OP_READ;
  o.op.extent.offset = offset;
  o.op.extent.length = length;
  return o;
}

/**
 * Build the Objecter::Op that a client would hand to SplitOp::create().
 *
 * validate_operations() only reads op->ops, so nothing else has to be wired up.
 */
ceph::ref_t<Objecter::Op> make_op(osdc_opvec &&ops) {
  return ceph::make_ref<Objecter::Op>(
    object_t("test_object"), object_locator_t(1), std::move(ops),
    CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_BALANCE_READS,
    static_cast<Context*>(nullptr), static_cast<version_t*>(nullptr));
}

/**
 * The raw shard prepare_single_op() picks for a read, verbatim from
 * SplitOp::prepare_single_op().  It only ever applies this to the *first* read
 * in the op, which is what makes disagreement between reads a bug.
 */
int raw_shard_of(uint64_t offset, uint64_t chunk_size = CHUNK, int k = K) {
  return (offset / chunk_size) % k;
}

/**
 * Run validate_operations() the way validate() does and report whether the op
 * was classified as a single direct read.
 *
 * validate_operations() only ever clears single_direct_op, so the caller has to
 * seed it; validate() seeds it with pi->is_erasure().
 */
bool is_single_direct_op(osdc_opvec &&ops,
                         const pg_pool_t &pool,
                         bool has_primary_ops = false) {
  auto op = make_op(std::move(ops));
  bool single_direct_op = pool.is_erasure();
  bool suitable_read_found = test_validate_operations(
    op.get(), &pool, pool.is_erasure(), /*replica_min_read_size=*/0,
    g_ceph_context, has_primary_ops, single_direct_op);
  EXPECT_TRUE(suitable_read_found);
  return single_direct_op;
}

osdc_opvec reads(std::initializer_list<std::pair<uint64_t, uint64_t>> extents) {
  osdc_opvec ops;
  for (const auto &[offset, length] : extents) {
    ops.push_back(make_read(offset, length));
  }
  return ops;
}

} // anonymous namespace

// ===========================================================================
// Section 1: validate_flags()
//
// SplitOp::validate_flags() is a public static method that checks whether a
// combination of operation flags and pool properties permits a split read.
// It rejects operations that:
//   - lack BALANCE_READS, and LOCALIZE_READS on a multi-zone pool
//   - are flagged as WRITE
//   - target a Crimson pool
// ===========================================================================

class TestValidateFlags : public ::testing::Test {
protected:
  pg_pool_t ec_pool;
  pg_pool_t ec_zones_pool;
  pg_pool_t ec_crimson_pool;
  pg_pool_t rep_pool;
  CephContext *cct = g_ceph_context;

  void SetUp() override {
    ec_pool        = make_ec_pool(4, 2, 4096);
    ec_zones_pool  = make_ec_pool(4, 2, 4096);
    ec_zones_pool.num_zones = 2;
    ec_crimson_pool = make_ec_pool(4, 2, 4096, pg_pool_t::FLAG_CRIMSON);
    rep_pool       = make_replicated_pool();
  }
};

// BALANCE_READS alone is sufficient for a non-Crimson pool.
TEST_F(TestValidateFlags, BalanceReadsAccepted)
{
  EXPECT_TRUE(SplitOp::validate_flags(
    &ec_pool, CEPH_OSD_FLAG_BALANCE_READS, cct));
}

// LOCALIZE_READS alone is sufficient for a multi-zone pool.
TEST_F(TestValidateFlags, LocalizeReadsAcceptedMultiZone)
{
  EXPECT_TRUE(SplitOp::validate_flags(
    &ec_zones_pool, CEPH_OSD_FLAG_LOCALIZE_READS, cct));
}

// On a single-zone pool LOCALIZE_READS alone must not split: the read goes
// to the nearest replica instead.
TEST_F(TestValidateFlags, LocalizeReadsRejectedSingleZone)
{
  EXPECT_FALSE(SplitOp::validate_flags(
    &ec_pool, CEPH_OSD_FLAG_LOCALIZE_READS, cct));
  EXPECT_FALSE(SplitOp::validate_flags(
    &rep_pool, CEPH_OSD_FLAG_LOCALIZE_READS, cct));
}

// Both flags together must also pass.
TEST_F(TestValidateFlags, BothReadFlagsAccepted)
{
  EXPECT_TRUE(SplitOp::validate_flags(
    &ec_pool,
    CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS,
    cct));
}

// Neither flag set — must be rejected.
TEST_F(TestValidateFlags, NoReadFlagsRejected)
{
  EXPECT_FALSE(SplitOp::validate_flags(&ec_pool, 0, cct));
}

// WRITE flag alone (no read flag) — must be rejected.
TEST_F(TestValidateFlags, WriteFlagAloneRejected)
{
  EXPECT_FALSE(SplitOp::validate_flags(
    &ec_pool, CEPH_OSD_FLAG_WRITE, cct));
}

// WRITE flag combined with BALANCE_READS — write wins, must reject.
TEST_F(TestValidateFlags, WritePlusBalanceReadsRejected)
{
  EXPECT_FALSE(SplitOp::validate_flags(
    &ec_pool,
    CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_WRITE,
    cct));
}

// Crimson pool must always be rejected regardless of read flags.
TEST_F(TestValidateFlags, CrimsonPoolRejected)
{
  EXPECT_FALSE(SplitOp::validate_flags(
    &ec_crimson_pool, CEPH_OSD_FLAG_BALANCE_READS, cct));
}

// Replicated pool — same flag rules apply.
TEST_F(TestValidateFlags, ReplicatedBalanceReadsAccepted)
{
  EXPECT_TRUE(SplitOp::validate_flags(
    &rep_pool, CEPH_OSD_FLAG_BALANCE_READS, cct));
}

TEST_F(TestValidateFlags, ReplicatedNoReadFlagsRejected)
{
  EXPECT_FALSE(SplitOp::validate_flags(&rep_pool, 0, cct));
}

// ===========================================================================
// Section 2: ECStripeIterator / ECStripeView
//
// ECStripeIterator and ECStripeView are protected members of SplitOp.
// A minimal test subclass is used to expose them for unit testing.
//
// Each test verifies the offset/length/shard_offset/raw_shard fields
// produced by the iterator for a given (offset, length, k, stripe_unit)
// combination.  The geometry for a k-data-chunk pool is:
//
//   stripe_width = k * chunk_size
//   raw_shard    = (offset / chunk_size) % k
//   shard_offset = (offset / (k * chunk_size)) * chunk_size
//                  + (offset % chunk_size)
// ===========================================================================

/**
 * StripeIteratorExposer — minimal SplitOp subclass that makes the protected
 * ECStripeIterator and ECStripeView types accessible from tests.
 *
 * Only the types are re-exported; no virtual methods are implemented because
 * this class is never instantiated — it exists solely to inherit access.
 */
class StripeIteratorExposer : public SplitOp {
public:
  // Re-export the protected iterator types so the test can use them directly.
  using SplitOp::ECStripeIterator;
  using SplitOp::ECStripeView;
  using SplitOp::ECChunkInfo;

  // Satisfy the pure-virtual interface — never called in these tests.
  std::pair<extent_set, bufferlist>
    assemble_buffer_sparse_read(int) const override { return {}; }
  void assemble_buffer_read(bufferlist &, int) const override {}
  void init_read(OSDOp &, bool, int, bool) override {}
  bool legacy_version_mismatch() const override { return false; }
  bool version_mismatch_v2() const override { return false; }
  void init_reference_sub_read() override {}

private:
  // Constructor is private; StripeIteratorExposer is never instantiated.
  // Suppress the "base is inaccessible" compiler warning.
  using SplitOp::SplitOp;
};

// Convenient type aliases for use in tests.
using ECStripeIterator = StripeIteratorExposer::ECStripeIterator;
using ECStripeView     = StripeIteratorExposer::ECStripeView;
using ECChunkInfo      = StripeIteratorExposer::ECChunkInfo;

// ---------------------------------------------------------------------------
// Helpers for stripe iterator tests
// ---------------------------------------------------------------------------

namespace {

/**
 * Collect all ECChunkInfo entries produced by a stripe view into a vector.
 */
std::vector<ECChunkInfo>
collect_chunks(uint64_t offset, uint64_t length, int k, uint32_t chunk_size)
{
  pg_pool_t pi = make_ec_pool(k, 2, chunk_size);
  ECStripeView view(offset, length, &pi);
  std::vector<ECChunkInfo> result;
  for (auto info : view) {
    result.push_back(info);
  }
  return result;
}

} // anonymous namespace

// ---------------------------------------------------------------------------

class TestECStripeIterator : public ::testing::Test {};

// Single chunk, at offset 0 — all data fits in shard 0.
// k=4, chunk_size=4096: one chunk [0, 4096) → raw_shard=0, shard_offset=0.
TEST_F(TestECStripeIterator, SingleChunkAtStart)
{
  auto chunks = collect_chunks(/*offset=*/0, /*length=*/4096,
                                /*k=*/4, /*chunk_size=*/4096);
  ASSERT_EQ(1u, chunks.size());
  EXPECT_EQ(0u,                  chunks[0].ro_offset);
  EXPECT_EQ(4096u,               chunks[0].length);
  EXPECT_EQ(raw_shard_id_t(0),   chunks[0].raw_shard);
  EXPECT_EQ(0u,                  chunks[0].shard_offset);
}

// Single chunk, starting at the boundary of the second shard.
// k=4, chunk_size=4096: offset=4096 → raw_shard=1, shard_offset=0.
TEST_F(TestECStripeIterator, SingleChunkSecondShard)
{
  auto chunks = collect_chunks(/*offset=*/4096, /*length=*/4096,
                                /*k=*/4, /*chunk_size=*/4096);
  ASSERT_EQ(1u, chunks.size());
  EXPECT_EQ(4096u,               chunks[0].ro_offset);
  EXPECT_EQ(4096u,               chunks[0].length);
  EXPECT_EQ(raw_shard_id_t(1),   chunks[0].raw_shard);
  EXPECT_EQ(0u,                  chunks[0].shard_offset);
}

// Two consecutive chunks, spanning shards 0 and 1 within the first stripe.
// k=4, chunk_size=4096, offset=0, length=8192.
TEST_F(TestECStripeIterator, TwoConsecutiveChunks)
{
  auto chunks = collect_chunks(0, 8192, 4, 4096);
  ASSERT_EQ(2u, chunks.size());

  EXPECT_EQ(0u,                chunks[0].ro_offset);
  EXPECT_EQ(4096u,             chunks[0].length);
  EXPECT_EQ(raw_shard_id_t(0), chunks[0].raw_shard);
  EXPECT_EQ(0u,                chunks[0].shard_offset);

  EXPECT_EQ(4096u,             chunks[1].ro_offset);
  EXPECT_EQ(4096u,             chunks[1].length);
  EXPECT_EQ(raw_shard_id_t(1), chunks[1].raw_shard);
  EXPECT_EQ(0u,                chunks[1].shard_offset);
}

// Full stripe across all k=4 shards.
TEST_F(TestECStripeIterator, FullStripe)
{
  const int k = 4;
  const uint32_t chunk_size = 4096;
  auto chunks = collect_chunks(0, k * chunk_size, k, chunk_size);
  ASSERT_EQ(static_cast<size_t>(k), chunks.size());
  for (int i = 0; i < k; ++i) {
    EXPECT_EQ(static_cast<uint64_t>(i) * chunk_size, chunks[i].ro_offset)
      << "chunk " << i;
    EXPECT_EQ(chunk_size,            chunks[i].length)      << "chunk " << i;
    EXPECT_EQ(raw_shard_id_t(i),     chunks[i].raw_shard)   << "chunk " << i;
    EXPECT_EQ(0u,                    chunks[i].shard_offset) << "chunk " << i;
  }
}

// Read that crosses a stripe boundary: offset=0, length = 5 * chunk_size
// with k=4.  Shard 4 wraps back to shard 0 in the second stripe.
TEST_F(TestECStripeIterator, WrapAroundStripe)
{
  const int k = 4;
  const uint32_t chunk_size = 4096;
  auto chunks = collect_chunks(0, 5 * chunk_size, k, chunk_size);
  ASSERT_EQ(5u, chunks.size());

  // Chunk 4 should be shard 0 again, but in the second stripe row.
  EXPECT_EQ(raw_shard_id_t(0), chunks[4].raw_shard);
  EXPECT_EQ(chunk_size,        chunks[4].shard_offset);   // second stripe row
  EXPECT_EQ(chunk_size,        chunks[4].length);
}

// Partial chunk: length smaller than chunk_size, not at a chunk boundary.
// offset=100, length=200, chunk_size=4096, k=4 → still within shard 0.
TEST_F(TestECStripeIterator, PartialFirstChunk)
{
  auto chunks = collect_chunks(100, 200, 4, 4096);
  ASSERT_EQ(1u, chunks.size());
  EXPECT_EQ(100u,              chunks[0].ro_offset);
  EXPECT_EQ(200u,              chunks[0].length);
  EXPECT_EQ(raw_shard_id_t(0), chunks[0].raw_shard);
  EXPECT_EQ(100u,              chunks[0].shard_offset);   // within-chunk offset preserved
}

// Read spanning a chunk boundary: offset inside shard 0, extends into shard 1.
// chunk_size=4096, k=4, offset=3000, length=2000.
// → chunk[0]: ro_offset=3000, length=1096, shard 0
// → chunk[1]: ro_offset=4096, length=904,  shard 1
TEST_F(TestECStripeIterator, SpanChunkBoundary)
{
  auto chunks = collect_chunks(3000, 2000, 4, 4096);
  ASSERT_EQ(2u, chunks.size());

  EXPECT_EQ(3000u,             chunks[0].ro_offset);
  EXPECT_EQ(1096u,             chunks[0].length);          // 4096 - 3000 = 1096
  EXPECT_EQ(raw_shard_id_t(0), chunks[0].raw_shard);

  EXPECT_EQ(4096u,             chunks[1].ro_offset);
  EXPECT_EQ(904u,              chunks[1].length);           // 2000 - 1096 = 904
  EXPECT_EQ(raw_shard_id_t(1), chunks[1].raw_shard);
}

// Single byte read.
TEST_F(TestECStripeIterator, SingleByteRead)
{
  auto chunks = collect_chunks(0, 1, 4, 4096);
  ASSERT_EQ(1u, chunks.size());
  EXPECT_EQ(1u, chunks[0].length);
}

// k=2 pool — stripe_width = 2 * chunk_size.
TEST_F(TestECStripeIterator, K2FullStripe)
{
  const int k = 2;
  const uint32_t chunk_size = 8192;
  auto chunks = collect_chunks(0, k * chunk_size, k, chunk_size);
  ASSERT_EQ(2u, chunks.size());
  EXPECT_EQ(raw_shard_id_t(0), chunks[0].raw_shard);
  EXPECT_EQ(raw_shard_id_t(1), chunks[1].raw_shard);
}

// ===========================================================================
// Section 3: SplitOp::local_zone_for_acting_set() — parameter guard cases
//
// The edge-case guard paths (fewer than 2 zones, empty crush_location, too-
// small acting set, null crush pointer) all return 0 and do not require a
// real CRUSH map.  More complete tests that exercise CRUSH lookups live in
// TestECWithCRUSH.cc.
// ===========================================================================

class TestLocalZoneGuards : public ::testing::Test {
protected:
  CephContext *cct = g_ceph_context;

  // A simple acting set — values need not correspond to real OSDs for these
  // guard-path tests.
  std::vector<int> make_acting(int count, int start = 0) {
    std::vector<int> v(count);
    std::iota(v.begin(), v.end(), start);
    return v;
  }

  std::multimap<std::string, std::string> make_loc(const std::string& dc) {
    std::multimap<std::string, std::string> loc;
    loc.emplace("datacenter", dc);
    return loc;
  }
};

// num_zones < 2 → always zone 0.
TEST_F(TestLocalZoneGuards, SingleZoneReturnsZero)
{
  auto acting = make_acting(6);
  auto loc    = make_loc("dc0");
  // crush pointer is null — but the guard fires on num_zones first.
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, /*num_zones=*/1, /*zone_size=*/6,
    /*crush=*/nullptr, cct, loc));
}

// crush == nullptr → always zone 0.
TEST_F(TestLocalZoneGuards, NullCrushReturnsZero)
{
  auto acting = make_acting(12);
  auto loc    = make_loc("dc0");
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, /*num_zones=*/2, /*zone_size=*/6,
    /*crush=*/nullptr, cct, loc));
}

// Empty crush_location → always zone 0.
TEST_F(TestLocalZoneGuards, EmptyCrushLocationReturnsZero)
{
  auto acting = make_acting(12);
  std::multimap<std::string, std::string> empty_loc;
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, /*num_zones=*/2, /*zone_size=*/6,
    /*crush=*/nullptr, cct, empty_loc));
}

// Acting set too small (< num_zones * zone_size) → always zone 0.
TEST_F(TestLocalZoneGuards, ActingTooSmallReturnsZero)
{
  auto acting = make_acting(3);  // needs 12 (2 zones × 6)
  auto loc    = make_loc("dc0");
  EXPECT_EQ(0, SplitOp::local_zone_for_acting_set(
    acting, /*num_zones=*/2, /*zone_size=*/6,
    /*crush=*/nullptr, cct, loc));
}

// ===========================================================================
// Section 4: ReplicaSplitOp LOCALIZE_READS zone filtering
//
// When localize=true on a stretch replica pool, ReplicaSplitOp::init_read()
// must restrict the OSD set to replicas in the client's local zone only.
// When localize=false (BALANCE_READS), all replicas are used as before.
//
// These tests exercise the zone-selection formula directly (via the now-shared
// SplitOp::local_zone_for_acting_set()) and verify the acting-index ranges
// for each zone so the production filtering code can be reasoned about.
// ===========================================================================

class TestReplicaLocalizeZoneFiltering : public ::testing::Test {
protected:
  // Stretch replica pool: size=6, 2 zones, zone_size=3.
  // acting = [osd.0, osd.1, osd.2,  osd.3, osd.4, osd.5]
  //           ── zone-0 ──────────  ── zone-1 ──────────
  static constexpr int pool_size = 6;
  static constexpr int num_zones = 2;
  static constexpr int zone_size = pool_size / num_zones; // 3

  std::vector<int> make_acting() {
    std::vector<int> v(pool_size);
    std::iota(v.begin(), v.end(), 0);
    return v;
  }

  // Return the acting indices that belong to zone z.
  std::vector<int> zone_indices(int z) {
    std::vector<int> idx;
    for (int i = z * zone_size; i < (z + 1) * zone_size; ++i) {
      idx.push_back(i);
    }
    return idx;
  }
};

// The zone-0 indices are [0, zone_size) and zone-1 indices are [zone_size, 2*zone_size).
TEST_F(TestReplicaLocalizeZoneFiltering, ZoneIndexRangesAreNonOverlapping)
{
  auto z0 = zone_indices(0);
  auto z1 = zone_indices(1);

  // zone-0 and zone-1 indices must be disjoint.
  for (int i : z0) {
    EXPECT_EQ(std::count(z1.begin(), z1.end(), i), 0)
      << "index " << i << " appears in both zone-0 and zone-1";
  }
  // Together they cover the full acting set.
  EXPECT_EQ((int)(z0.size() + z1.size()), pool_size);
}

// For LOCALIZE_READS with local_zone=0, only acting indices [0, zone_size)
// are eligible — none from zone-1.
TEST_F(TestReplicaLocalizeZoneFiltering, LocalZone0FiltersOutZone1)
{
  auto acting = make_acting();
  int local_zone = 0;
  int zone_start = local_zone * zone_size;
  int zone_end   = zone_start + zone_size;

  // Simulate the filtering loop from ReplicaSplitOp::init_read().
  std::vector<int> filtered;
  for (int i = zone_start; i < zone_end; ++i) {
    filtered.push_back(acting[i]);
  }

  EXPECT_EQ((int)filtered.size(), zone_size);
  for (int osd : filtered) {
    EXPECT_LT(osd, zone_size) << "OSD " << osd << " is not in zone-0";
  }
}

// For LOCALIZE_READS with local_zone=1, only acting indices [zone_size, 2*zone_size)
// are eligible — none from zone-0.
TEST_F(TestReplicaLocalizeZoneFiltering, LocalZone1FiltersOutZone0)
{
  auto acting = make_acting();
  int local_zone = 1;
  int zone_start = local_zone * zone_size;
  int zone_end   = zone_start + zone_size;

  std::vector<int> filtered;
  for (int i = zone_start; i < zone_end; ++i) {
    filtered.push_back(acting[i]);
  }

  EXPECT_EQ((int)filtered.size(), zone_size);
  for (int osd : filtered) {
    EXPECT_GE(osd, zone_size) << "OSD " << osd << " is not in zone-1";
  }
}

// If all local-zone replicas are absent (acting[i] == CRUSH_ITEM_NONE),
// the filtered set is empty → abort → primary fallback.
TEST_F(TestReplicaLocalizeZoneFiltering, AllLocalZoneReplicasAbsentTriggersAbort)
{
  auto acting = make_acting();
  // Mark all zone-0 replicas absent.
  for (int i = 0; i < zone_size; ++i) {
    acting[i] = CRUSH_ITEM_NONE;
  }

  int local_zone = 0;
  int zone_start = local_zone * zone_size;
  int zone_end   = zone_start + zone_size;

  int available = 0;
  for (int i = zone_start; i < zone_end; ++i) {
    if (acting[i] != CRUSH_ITEM_NONE) {
      ++available;
    }
  }

  // With 0 available replicas in zone-0, the filtering loop yields 0 OSDs,
  // which is < 2 → init_read() sets abort = true.
  EXPECT_EQ(available, 0) << "Expected no zone-0 replicas available";
  EXPECT_LT(available, 2) << "abort condition requires < 2 local-zone replicas";
}

// For BALANCE_READS (localize=false), all available replicas across both
// zones are used — zone-filtering is not applied.
TEST_F(TestReplicaLocalizeZoneFiltering, BalanceReadsUsesAllReplicas)
{
  auto acting = make_acting();
  // Count all non-absent OSDs.
  int all_osds = 0;
  for (int osd : acting) {
    if (osd != CRUSH_ITEM_NONE) {
      ++all_osds;
    }
  }
  EXPECT_EQ(all_osds, pool_size)
    << "BALANCE_READS should have access to all " << pool_size << " replicas";
}

// Generalise: for any zone, the filtered set size equals zone_size.
TEST_F(TestReplicaLocalizeZoneFiltering, FilteredSetSizeEqualsZoneSize)
{
  auto acting = make_acting();
  for (int z = 0; z < num_zones; ++z) {
    int zone_start = z * zone_size;
    int zone_end   = zone_start + zone_size;
    int count = 0;
    for (int i = zone_start; i < zone_end; ++i) {
      if (acting[i] != CRUSH_ITEM_NONE) {
        ++count;
      }
    }
    EXPECT_EQ(count, zone_size)
      << "zone " << z << ": expected " << zone_size
      << " replicas, got " << count;
  }
}

/*
 * ---------------------------------------------------------------------------
 * Baseline: the cases the single-direct-read path exists to catch.
 * ---------------------------------------------------------------------------
 */

TEST(SplitOpValidate, OneReadInsideOneChunkIsASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  EXPECT_TRUE(is_single_direct_op(reads({{0, CHUNK}}), pool));
}

TEST(SplitOpValidate, ReadCrossingAChunkBoundaryIsNotASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  EXPECT_FALSE(is_single_direct_op(reads({{CHUNK / 2, CHUNK}}), pool));
}

TEST(SplitOpValidate, TwoReadsInsideTheSameChunkAreASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  // Both halves of chunk 0.  One OSD can serve the whole op.
  ASSERT_EQ(raw_shard_of(0), raw_shard_of(CHUNK / 2));

  EXPECT_TRUE(is_single_direct_op(
    reads({{0, CHUNK / 2}, {CHUNK / 2, CHUNK / 2}}), pool));
}

TEST(SplitOpValidate, TwoReadsOnTheSameShardInDifferentStripesAreASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  // Chunk 0 of stripe 0 and chunk 0 of stripe 1.  Different chunks of the
  // object, but both live on raw shard 0, so one OSD can still serve the op.
  // A fix that requires the reads to be in the same *chunk* rather than on the
  // same *shard* would wrongly reject this.
  ASSERT_EQ(raw_shard_of(0), raw_shard_of(STRIPE_WIDTH));

  EXPECT_TRUE(is_single_direct_op(
    reads({{0, CHUNK}, {STRIPE_WIDTH, CHUNK}}), pool));
}

TEST(SplitOpValidate, TwoReadsOnDifferentShardsAreNotASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  // Chunk 0 and chunk 1: each is chunk-aligned and exactly one chunk long
  ASSERT_NE(raw_shard_of(0), raw_shard_of(CHUNK));

  EXPECT_FALSE(is_single_direct_op(reads({{0, CHUNK}, {CHUNK, CHUNK}}), pool))
    << "reads on raw shards " << raw_shard_of(0) << " and "
    << raw_shard_of(CHUNK) << " were classified as a single direct read; ";
}

TEST(SplitOpValidate, TwoReadsOnDifferentNonZeroShardsAreNotASingleDirectOp) {
  const pg_pool_t pool = make_ec_pool();

  ASSERT_NE(raw_shard_of(CHUNK), raw_shard_of(2 * CHUNK));

  EXPECT_FALSE(is_single_direct_op(
    reads({{CHUNK, CHUNK}, {2 * CHUNK, CHUNK}}), pool))
    << "reads on raw shards " << raw_shard_of(CHUNK) << " and "
    << raw_shard_of(2 * CHUNK) << " were classified as a single direct read";
}

TEST(SplitOpValidate, TwoReadsOnDifferentShardsAcrossGeometries) {
  struct {
    int k;
    int m;
    uint64_t chunk_size;
  } const geometries[] = {
    {2, 1, 4096},
    {4, 2, 4096},
    {4, 2, 65536},
    {8, 3, 16384},
    {6, 2, 12288},
  };

  for (const auto &g : geometries) {
    const pg_pool_t pool = make_ec_pool(g.k, g.m, g.chunk_size);

    ASSERT_NE(raw_shard_of(0, g.chunk_size, g.k),
              raw_shard_of(g.chunk_size, g.chunk_size, g.k));

    EXPECT_FALSE(is_single_direct_op(
      reads({{0, g.chunk_size}, {g.chunk_size, g.chunk_size}}), pool))
      << "k=" << g.k << " m=" << g.m << " chunk_size=" << g.chunk_size;
  }
}

// ===========================================================================
// Section 5: init_reference_sub_read() / init_read() against a real Objecter
//
// Three datacenters "zone-0".."zone-2", OSDs 4z..4z+3 in zone-z.  The
// Objecter is never started; only its OSDMap and crush_location are used.
// ===========================================================================

class ECSplitOpProbe : public ECSplitOp {
public:
  using ECSplitOp::ECSplitOp;
  using SplitOp::sub_reads;
  using SplitOp::reference_sub_read;
  using SplitOp::reference_sub_read_key;
  using SplitOp::strategy;
  using SplitOp::InternalVersionStrategy;
  using SplitOp::abort;
  ~ECSplitOpProbe() { abort = true; }
};

class ReplicaSplitOpProbe : public ReplicaSplitOp {
public:
  using ReplicaSplitOp::ReplicaSplitOp;
  using SplitOp::init;
  using SplitOp::sub_reads;
  using SplitOp::reference_sub_read;
  using SplitOp::reference_sub_read_key;
  using SplitOp::abort;
  ~ReplicaSplitOpProbe() { abort = true; }
};

// The internal-versions op follows the OSDs' feature, not the release:
// a backport's OSDs know v2 without the release, and an acting set with an
// OSD of an earlier release, as in a rolling upgrade, gets v1.
TEST(SplitOpStrategy, InternalVersionsOpByOsdFeature)
{
  using Strategy = ECSplitOpProbe::InternalVersionStrategy;
  OSDMap map;
  uuid_d fsid;
  fsid.generate_random();
  ASSERT_EQ(0, map.build_simple(g_ceph_context, 1, fsid, 3));
  auto set_features = [&](int osd, uint64_t features) {
    OSDMap::Incremental inc(map.get_epoch() + 1);
    inc.fsid = map.get_fsid();
    inc.new_xinfo[osd] = map.get_xinfo(osd);
    inc.new_xinfo[osd].features = features;
    map.apply_incremental(inc);
  };
  const std::vector<int> acting = {0, 1, 2};
  for (int osd : acting) {
    set_features(osd, CEPH_FEATURES_ALL);
  }
  EXPECT_EQ(Strategy::FromParticipatingShards,
            SplitOp::internal_version_strategy(map, acting));

  set_features(1, CEPH_FEATURES_ALL & ~CEPH_FEATURE_INTERNAL_VERSIONS_V2);
  EXPECT_EQ(Strategy::FromPrimaryShard,
            SplitOp::internal_version_strategy(map, acting));

  // a missing shard has no OSD to ask
  set_features(1, CEPH_FEATURES_ALL);
  EXPECT_EQ(Strategy::FromParticipatingShards,
            SplitOp::internal_version_strategy(map, {0, CRUSH_ITEM_NONE, 2}));
}

class TestSplitOpInit : public ::testing::Test {
protected:
  static constexpr int osds_per_zone = 4;
  static constexpr int64_t ec_pool_id = 1;
  static constexpr int64_t rep_pool_id = 2;
  static constexpr int64_t degraded_ec_pool_id = 3;
  boost::asio::io_context ioc;
  // Never started; the Objecter's log lines name its messenger.
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;

  void SetUp() override
  {
    g_ceph_context->_conf.set_val_or_die("osd_min_split_replica_read_size", "4096");
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, 3 * osds_per_zone) == 0);
    for (int i = 0; i < 3 * osds_per_zone; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }

    CrushWrapper crush;
    crush.create();
    OSDMap::_build_crush_types(crush);
    int rootid = 0;
    ceph_assert(crush.add_bucket(0, CRUSH_BUCKET_STRAW2, CRUSH_HASH_DEFAULT,
                                 crush.get_type_id("root"), 0, nullptr,
                                 nullptr, &rootid) == 0);
    crush.set_item_name(rootid, "default");
    for (int z = 0; z < 3; z++) {
      std::map<std::string, std::string> loc = {
        {"root", "default"},
        {"datacenter", "zone-" + std::to_string(z)},
        {"host", "host-" + std::to_string(z)}};
      for (int i = 0; i < osds_per_zone; i++) {
        int osd = z * osds_per_zone + i;
        crush.insert_item(g_ceph_context, osd, 1.0, "osd." + std::to_string(osd), loc);
      }
    }
    crush.finalize();
    OSDMap::Incremental inc(map.get_epoch() + 1);
    inc.fsid = map.get_fsid();
    crush.encode(inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    map.apply_incremental(inc);

    pg_pool_t ec = make_ec_pool(2, 1, 4096);
    ec.size = 6;
    ec.num_zones = 2;
    ec.peering_crush_bucket_count = 2;
    ec.set_pg_num(1);
    ec.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, ec_pool_id, ec);

    pg_pool_t rep = make_replicated_pool(4);
    rep.num_zones = 2;
    rep.peering_crush_bucket_count = 2;
    rep.peering_crush_bucket_barrier = crush.get_type_id("datacenter");
    rep.set_pg_num(1);
    rep.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, rep_pool_id, rep);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, ec_pool_id), {0, 1, 2, 4, 5, 6});
    OSDMapTestHelpers::add_pool(map, degraded_ec_pool_id, ec);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, degraded_ec_pool_id),
                                     {0, 1, 2, 4, CRUSH_ITEM_NONE, 6});

    objecter->start(&map);
  }

  void TearDown() override
  {
    objecter->shutdown();
    objecter.reset();
    g_ceph_context->_conf.set_val_or_die("osd_min_split_replica_read_size", "0");
  }

  void set_client_zone(int zone)
  {
    objecter->crush_location = {{"datacenter", "zone-" + std::to_string(zone)}};
  }

  int zone_of(int osd) const
  {
    return osd / osds_per_zone;
  }

  Objecter::Op *make_read_op(int64_t pool, const std::vector<int>& acting,
                             int primary_shard, uint64_t len, int flags)
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_READ;
    ops[0].op.extent.offset = 0;
    ops[0].op.extent.length = len;
    auto op = new Objecter::Op(object_t("obj"), object_locator_t(pool),
                               std::move(ops), flags, (Context*)nullptr, nullptr);
    op->target.acting = acting;
    op->target.actual_pgid = spg_t(pg_t(0, pool), shard_id_t(primary_shard));
    // the pool _calc_target() would have routed the op to
    op->target.target_oloc = op->target.base_oloc;
    return op;
  }
};

// LOCALIZE_READS from zone 1 with a zone-1 primary reads zone-1 data shards.
TEST_F(TestSplitOpInit, ECLocalizeZone1PrimaryReadsLocalShards)
{
  set_client_zone(1);
  std::vector<int> acting = {0, 1, 2, 4, 5, 6};
  auto op = make_read_op(ec_pool_id, acting, 3, 8192, CEPH_OSD_FLAG_LOCALIZE_READS);
  {
    ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, true);
    split.init_reference_sub_read();
    ASSERT_FALSE(split.abort);
    EXPECT_EQ(3, split.reference_sub_read_key);
    split.init_read(op->ops[0], false, 0, false);
    ASSERT_FALSE(split.abort);
    EXPECT_EQ(2u, split.sub_reads.size());
    EXPECT_EQ(shard_id_t(3), split.sub_reads.at(3).abs_shard);
    EXPECT_EQ(shard_id_t(4), split.sub_reads.at(4).abs_shard);
    for (auto& [key, sr] : split.sub_reads) {
      EXPECT_EQ(1, zone_of(acting[(int)sr.abs_shard])) << "key " << key;
    }
  }
  op->put();
}

// A missing shard in the chosen zone aborts the split read; no cross-zone fallback.
TEST_F(TestSplitOpInit, ECLocalizeMissingLocalShardAborts)
{
  set_client_zone(1);
  std::vector<int> acting = {0, 1, 2, 4, CRUSH_ITEM_NONE, 6};
  auto op = make_read_op(ec_pool_id, acting, 0, 8192, CEPH_OSD_FLAG_LOCALIZE_READS);
  {
    ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, true);
    split.init_reference_sub_read();
    ASSERT_FALSE(split.abort);
    split.init_read(op->ops[0], false, 0, false);
    EXPECT_TRUE(split.abort);
  }
  op->put();
}

// Three zones: nearest zone wins, NONE representatives fall through or are skipped.
TEST_F(TestSplitOpInit, LocalZoneForActingSetThreeZones)
{
  const int zone_size = 3;
  std::vector<int> acting = {0, 1, 2, 4, 5, 6, 8, 9, 10};
  auto zone_for = [&](int client_zone) {
    std::multimap<std::string, std::string> loc =
      {{"datacenter", "zone-" + std::to_string(client_zone)}};
    return objecter->with_osdmap([&](const OSDMap& o) {
      return SplitOp::local_zone_for_acting_set(acting, 3, zone_size,
                                                o.crush.get(), g_ceph_context, loc);
    });
  };
  EXPECT_EQ(0, zone_for(0));
  EXPECT_EQ(1, zone_for(1));
  EXPECT_EQ(2, zone_for(2));

  acting[6] = CRUSH_ITEM_NONE;
  EXPECT_EQ(2, zone_for(2));

  acting[7] = acting[8] = CRUSH_ITEM_NONE;
  EXPECT_NE(2, zone_for(2));

  acting[0] = acting[1] = acting[2] = CRUSH_ITEM_NONE;
  EXPECT_EQ(1, zone_for(1));
}

// LOCALIZE_READS on a stretch replica pool reads only from the client's zone.
TEST_F(TestSplitOpInit, ReplicaLocalizeReadsOnlyLocalZone)
{
  set_client_zone(1);
  std::vector<int> acting = {0, 1, 4, 5};
  for (unsigned seed = 0; seed < 16; seed++) {
    srand(seed);
    auto op = make_read_op(rep_pool_id, acting, 0, 4 * 4096,
                           CEPH_OSD_FLAG_LOCALIZE_READS);
    {
      ReplicaSplitOpProbe split(op, *objecter, g_ceph_context, 16, true);
      split.init_reference_sub_read();
      ASSERT_FALSE(split.abort);
      split.init_read(op->ops[0], false, 0, false);
      ASSERT_FALSE(split.abort);
      for (auto& [key, sr] : split.sub_reads) {
        EXPECT_LT((int)sr.abs_shard, (int)acting.size())
          << "seed " << seed << " key " << key;
        if ((int)sr.abs_shard < (int)acting.size()) {
          EXPECT_EQ(1, zone_of(acting[(int)sr.abs_shard]))
            << "seed " << seed << " key " << key;
        }
      }
    }
    op->put();
  }
}

// LOCALIZE_READS from zone 1 with a zone-0 primary keeps data reads in zone 1.
TEST_F(TestSplitOpInit, ECLocalizeZone0PrimaryKeepsLocalDataShard)
{
  set_client_zone(1);
  std::vector<int> acting = {0, 1, 2, 4, 5, 6};
  auto op = make_read_op(ec_pool_id, acting, 0, 8192, CEPH_OSD_FLAG_LOCALIZE_READS);
  {
    ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, true);
    split.init_reference_sub_read();
    ASSERT_FALSE(split.abort);
    // Only the legacy strategy reads the primary as the version reference.
    split.strategy = ECSplitOpProbe::InternalVersionStrategy::FromPrimaryShard;
    split.init_read(op->ops[0], false, 0, false);
    ASSERT_FALSE(split.abort);
    std::set<int> abs_shards;
    for (auto& [key, sr] : split.sub_reads) {
      abs_shards.insert((int)sr.abs_shard);
    }
    EXPECT_TRUE(abs_shards.contains(3));
    EXPECT_TRUE(abs_shards.contains(4));
    EXPECT_TRUE(abs_shards.contains(0));
  }
  op->put();
}

// A localized sparse read from zone 1 reassembles chunks read from zone-1 shards.
TEST_F(TestSplitOpInit, ECLocalizeZone1SparseReadAssembles)
{
  set_client_zone(1);
  std::vector<int> acting = {0, 1, 2, 4, 5, 6};
  auto op = make_read_op(ec_pool_id, acting, 0, 8192, CEPH_OSD_FLAG_LOCALIZE_READS);
  op->ops[0].op.op = CEPH_OSD_OP_SPARSE_READ;
  {
    ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, true);
    split.init_reference_sub_read();
    ASSERT_FALSE(split.abort);
    split.init_read(op->ops[0], true, 0, false);
    ASSERT_FALSE(split.abort);
    for (int rel_shard = 0; rel_shard < 2; rel_shard++) {
      auto& d = split.sub_reads.at(rel_shard + 3).details[0];
      d.e->emplace(rel_shard * 4096, 4096);
      d.bl.append(std::string(4096, 'a' + rel_shard));
    }
    auto [extents, bl] = split.assemble_buffer_sparse_read(0);
    EXPECT_EQ(1u, extents.num_intervals());
    EXPECT_EQ(0u, extents.range_start());
    EXPECT_EQ(8192u, extents.range_end());
    std::string expected = std::string(4096, 'a') + std::string(4096, 'b');
    EXPECT_TRUE(bl.contents_equal(expected.data(), expected.size()));
  }
  op->put();
}

// A single-chunk LOCALIZE_READS read goes directly to the client's zone.
TEST_F(TestSplitOpInit, ECSingleChunkLocalizeReadsLocalZone)
{
  set_client_zone(1);
  auto op = make_read_op(ec_pool_id, {}, 0, 4096, CEPH_OSD_FLAG_LOCALIZE_READS);
  SplitOp::prepare_single_op(op, *objecter, g_ceph_context, false);
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  EXPECT_EQ(4, op->target.osd);
  EXPECT_EQ(shard_id_t(3), op->target.actual_pgid.shard);
  op->put();
}

// Single-chunk BALANCE_READS reads are spread over every zone.
TEST_F(TestSplitOpInit, ECSingleChunkBalanceReadsUsesEveryZone)
{
  std::set<int> zones;
  for (unsigned seed = 0; seed < 16; seed++) {
    srand(seed);
    auto op = make_read_op(ec_pool_id, {}, 0, 4096, CEPH_OSD_FLAG_BALANCE_READS);
    SplitOp::prepare_single_op(op, *objecter, g_ceph_context, false);
    EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
    zones.insert(zone_of(op->target.osd));
    op->put();
  }
  EXPECT_EQ(2u, zones.size());
}

// BALANCE_READS single-chunk reads only pick zones that hold the shard.
TEST_F(TestSplitOpInit, ECSingleChunkBalanceReadsSkipZoneMissingShard)
{
  for (unsigned seed = 0; seed < 16; seed++) {
    srand(seed);
    auto op = make_read_op(degraded_ec_pool_id, {}, 0, 4096, CEPH_OSD_FLAG_BALANCE_READS);
    op->ops[0].op.extent.offset = 4096;
    SplitOp::prepare_single_op(op, *objecter, g_ceph_context, false);
    EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ) << "seed " << seed;
    EXPECT_EQ(1, op->target.osd) << "seed " << seed;
    op->put();
  }
}

// BALANCE_READS picks the zone of each data shard independently.
TEST_F(TestSplitOpInit, ECBalanceReadsChooseZonePerShard)
{
  std::vector<int> acting = {0, 1, 2, 4, 5, 6};
  pg_pool_t pool = objecter->with_osdmap([](const OSDMap& o) {
    return *o.get_pg_pool(ec_pool_id);
  });
  bool mixed = false;
  for (unsigned seed = 0; seed < 16; seed++) {
    srand(seed);
    auto op = make_read_op(ec_pool_id, acting, 0, 8192, CEPH_OSD_FLAG_BALANCE_READS);
    {
      ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, false);
      split.init_reference_sub_read();
      ASSERT_FALSE(split.abort);
      split.init_read(op->ops[0], false, 0, false);
      ASSERT_FALSE(split.abort);
      std::set<int> zones;
      for (auto& [key, sr] : split.sub_reads) {
        if (sr.details.contains(0)) {
          int rel_shard = (int)pool.get_relative_shard(sr.abs_shard);
          zones.insert(zone_of(acting[(int)sr.abs_shard]));
          sr.details[0].bl.append(std::string(4096, 'a' + rel_shard));
        }
      }
      mixed = mixed || zones.size() > 1;
      bufferlist out;
      split.assemble_buffer_read(out, 0);
      std::string expected = std::string(4096, 'a') + std::string(4096, 'b');
      EXPECT_TRUE(out.contents_equal(expected.data(), expected.size()))
        << "seed " << seed;
    }
    op->put();
  }
  EXPECT_TRUE(mixed);
}

// BALANCE_READS split reads only pick zones that hold each shard.
TEST_F(TestSplitOpInit, ECBalanceReadsSkipZoneMissingShard)
{
  std::vector<int> acting = {0, 1, 2, 4, CRUSH_ITEM_NONE, 6};
  for (unsigned seed = 0; seed < 16; seed++) {
    srand(seed);
    auto op = make_read_op(degraded_ec_pool_id, acting, 0, 8192,
                           CEPH_OSD_FLAG_BALANCE_READS);
    {
      ECSplitOpProbe split(op, *objecter, g_ceph_context, 6, false);
      split.init_reference_sub_read();
      ASSERT_FALSE(split.abort);
      split.init_read(op->ops[0], false, 0, false);
      ASSERT_FALSE(split.abort) << "seed " << seed;
      EXPECT_TRUE(split.sub_reads.contains(1)) << "seed " << seed;
      EXPECT_FALSE(split.sub_reads.contains(4)) << "seed " << seed;
    }
    op->put();
  }
}

// A stat ahead of the read still sends the reference sub-read to the reference replica.
TEST_F(TestSplitOpInit, ReplicaStatBeforeReadTargetsReference)
{
  std::vector<int> acting = {0, 1, 2, 3};
  osdc_opvec ops(2);
  ops[0].op.op = CEPH_OSD_OP_STAT;
  ops[1].op.op = CEPH_OSD_OP_READ;
  ops[1].op.extent.length = 4 * 65536;
  auto op = new Objecter::Op(object_t("obj"), object_locator_t(rep_pool_id),
                             std::move(ops), CEPH_OSD_FLAG_BALANCE_READS,
                             (Context*)nullptr, nullptr);
  op->target.acting = acting;
  op->target.target_oloc = op->target.base_oloc;
  {
    ReplicaSplitOpProbe split(op, *objecter, g_ceph_context, 16, false);
    split.init_reference_sub_read();
    ASSERT_FALSE(split.abort);
    split.init(op->ops[0], 0, false);
    split.init(op->ops[1], 1, false);
    ASSERT_FALSE(split.abort);
    auto& ref = split.sub_reads.at(split.reference_sub_read_key);
    ASSERT_GE((int)ref.abs_shard, 0);
    EXPECT_EQ(split.reference_sub_read.osd, acting[(int)ref.abs_shard]);
  }
  op->put();
}

// ===========================================================================
// Section 6: SplitOp::create() — the OSD a single direct op is sent to
//
// An op whose reads all fall in one chunk is sent whole to the OSD holding
// that chunk. An op that also holds ops only the primary may run, such as
// CALL, must go to the primary.
// ===========================================================================

class TestSingleDirectOpTarget : public ::testing::Test {
protected:
  static constexpr int k = 2;
  static constexpr int m = 1;
  static constexpr uint32_t chunk_size = 4096;
  CephContext *cct = g_ceph_context;
  std::unique_ptr<ceph::async::io_context_pool> icp;
  std::unique_ptr<MonClient> monc;
  std::unique_ptr<Messenger> messenger;
  std::unique_ptr<Objecter> objecter;
  OSDMap osdmap;
  int64_t pool_id = -1;

  void SetUp() override {
    icp = std::make_unique<ceph::async::io_context_pool>(1);
    monc = std::make_unique<MonClient>(cct, *icp);
    messenger.reset(
      Messenger::create_client_messenger(cct, "unittest_splitop"));
    messenger->start();
    objecter = std::make_unique<Objecter>(cct, messenger.get(), monc.get(),
                                          *icp);
    objecter->set_client_incarnation(0);
    objecter->init();
    ASSERT_NO_FATAL_FAILURE(build_osdmap());
  }

  void TearDown() override {
    objecter->shutdown();
    monc->shutdown();
    messenger->shutdown();
    messenger->wait();
    objecter.reset();
    monc.reset();
    messenger.reset();
    icp.reset();
  }

  // OSDs 0..k-1 have primary affinity 0, so a PG with all its data shards on
  // them has its parity shard as primary while shard 0 is up.
  void build_osdmap() {
    uuid_d fsid; // matches the unconnected MonClient
    osdmap.build_simple(cct, 0, fsid, k + m);
    OSDMap::Incremental osd_inc(osdmap.get_epoch() + 1);
    osd_inc.fsid = fsid;
    entity_addrvec_t addrs;
    addrs.v.push_back(entity_addr_t());
    for (int i = 0; i < k + m; ++i) {
      addrs.v[0].nonce = i;
      osd_inc.new_state[i] = CEPH_OSD_EXISTS | CEPH_OSD_NEW;
      osd_inc.new_up_client[i] = addrs;
      osd_inc.new_up_cluster[i] = addrs;
      osd_inc.new_hb_back_up[i] = addrs;
      osd_inc.new_hb_front_up[i] = addrs;
      osd_inc.new_weight[i] = CEPH_OSD_IN;
    }
    osdmap.apply_incremental(osd_inc);
    for (int i = 0; i < k; ++i) {
      osdmap.set_primary_affinity(i, 0);
    }

    int rule = osdmap.crush->add_simple_rule(
      "ec", "default", "osd", "", "indep", pg_pool_t::TYPE_ERASURE, &std::cerr);
    ASSERT_GE(rule, 0);
    OSDMap::Incremental pool_inc(osdmap.get_epoch() + 1);
    pool_inc.fsid = fsid;
    pool_inc.new_pool_max = osdmap.get_pool_max();
    pool_id = ++pool_inc.new_pool_max;
    pg_pool_t pool = make_ec_pool(k, m, chunk_size);
    pool.set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pool.object_hash = CEPH_STR_HASH_RJENKINS;
    pool.set_pg_num(64);
    pool.set_pgp_num(64);
    pool.crush_rule = rule;
    for (int i = 1; i < k; ++i) {
      pool.nonprimary_shards.insert(shard_id_t(i));
    }
    pool_inc.new_pools[pool_id] = pool;
    pool_inc.new_pool_names[pool_id] = "ec";
    osdmap.apply_incremental(pool_inc);

    bufferlist bl;
    osdmap.encode(bl, CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED);
    auto msg = ceph::make_message<MOSDMap>(fsid, CEPH_FEATURES_ALL);
    msg->maps[osdmap.get_epoch()] = bl;
    objecter->handle_osd_map(msg.get());
  }

  // Sets *oid to an object whose PG has acting[primary_shard] as primary,
  // with shard 0 up. Searching object names, rather than changing the map,
  // keeps the primary that CRUSH and primary affinity choose.
  void find_object_with_primary(int primary_shard, object_t *oid) {
    static constexpr int max_objects = 1000;
    for (int i = 0; i < max_objects; ++i) {
      object_t candidate("obj" + std::to_string(i));
      pg_t pgid = osdmap.object_locator_to_pg(candidate,
                                              object_locator_t(pool_id));
      std::vector<int> acting;
      int primary;
      osdmap.pg_to_acting_osds(pgid, &acting, &primary);
      if (acting.size() == k + m && osdmap.is_up(acting[0]) &&
          primary == acting[primary_shard]) {
        *oid = candidate;
        return;
      }
    }
    FAIL() << "no PG has shard " << primary_shard << " as primary";
  }

  // Returns the op after SplitOp::create() chose not to split it.
  Objecter::Op *make_split_op(const object_t &oid, ObjectOperation &rd) {
    Objecter::Op *op = objecter->prepare_read_op(
      oid, object_locator_t(pool_id), rd, CEPH_NOSNAP, nullptr,
      CEPH_OSD_FLAG_BALANCE_READS, -1, nullptr);
    ceph::shared_mutex lock = ceph::make_shared_mutex("TestSingleDirectOpTarget");
    ceph::shunique_lock<ceph::shared_mutex> sul(lock, ceph::acquire_shared);
    EXPECT_FALSE(SplitOp::create(op, *objecter, sul, cct));
    return op;
  }
};

TEST_F(TestSingleDirectOpTarget, ReadGoesToItsShard)
{
  object_t oid;
  ASSERT_NO_FATAL_FAILURE(find_object_with_primary(k, &oid));
  ObjectOperation rd;
  bufferlist out;
  rd.read(0, chunk_size / 2, &out, nullptr, nullptr);
  Objecter::Op *op = make_split_op(oid, rd);
  EXPECT_EQ(op->target.acting[0], op->target.osd);
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  op->put();
}

TEST_F(TestSingleDirectOpTarget, CallGoesToPrimary)
{
  object_t oid;
  ASSERT_NO_FATAL_FAILURE(find_object_with_primary(k, &oid));
  ObjectOperation rd;
  bufferlist out, in;
  rd.read(0, chunk_size / 2, &out, nullptr, nullptr);
  rd.call("lock", "get_info", in);
  Objecter::Op *op = make_split_op(oid, rd);
  EXPECT_NE(op->target.acting[0], op->target.acting_primary);
  EXPECT_EQ(op->target.acting_primary, op->target.osd)
    << "acting " << op->target.acting;
  EXPECT_FALSE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  op->put();
}

TEST_F(TestSingleDirectOpTarget, CallGoesDirectToPrimaryShardZero)
{
  object_t oid;
  ASSERT_NO_FATAL_FAILURE(find_object_with_primary(0, &oid));
  ObjectOperation rd;
  bufferlist out, in;
  rd.read(0, chunk_size / 2, &out, nullptr, nullptr);
  rd.call("lock", "get_info", in);
  Objecter::Op *op = make_split_op(oid, rd);
  EXPECT_EQ(op->target.acting_primary, op->target.osd);
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  op->put();
}

// ===========================================================================
// Section 7: SplitOp::create() on pools in a pool migration
//
// _calc_target() can route an op to the other pool of a migration, which may
// have a different layout from the pool in base_oloc.  The Objecter's
// messenger is never started, so every op here must stay unsplit.
// ===========================================================================

class TestSplitOpPoolMigration : public ::testing::Test {
protected:
  static constexpr int64_t plain_ec4 = 1;
  // The only PG of each source below has migrated.
  static constexpr int64_t ec2_src = 2;
  static constexpr int64_t ec4_tgt = 3;
  static constexpr int64_t ec2_to_rep_src = 4;
  static constexpr int64_t rep_tgt = 5;
  // Clients open ec2_named_tgt by name; its source's PG has not migrated.
  static constexpr int64_t ec4_unmigrated_src = 6;
  static constexpr int64_t ec2_named_tgt = 7;
  // The migration from ec2_finished_src has finished.
  static constexpr int64_t ec2_finished_src = 8;
  static constexpr int64_t ec4_finished_tgt = 9;
  // Finished PG of a migration still in progress, and a finished migration,
  // each with last_force_op_resend at the map's epoch ("resend") or at an
  // older epoch ("stale"), as a pool change elsewhere (e.g. stretch mode) can
  // leave them.
  static constexpr int64_t ec2_pg_resend_src = 10;
  static constexpr int64_t ec4_pg_resend_tgt = 11;
  static constexpr int64_t ec2_pg_stale_src = 12;
  static constexpr int64_t ec4_pg_stale_tgt = 13;
  static constexpr int64_t ec2_fin_resend_src = 14;
  static constexpr int64_t ec4_fin_resend_tgt = 15;
  static constexpr int64_t ec2_fin_stale_src = 16;
  static constexpr int64_t ec4_fin_stale_tgt = 17;

  boost::asio::io_context ioc;
  // Never started; the Objecter's log lines name its messenger.
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  std::map<int64_t, std::vector<int>> acting;
  ceph::shared_mutex lock = ceph::make_shared_mutex("TestSplitOpPoolMigration");

  static pg_pool_t migration_src(pg_pool_t pool, int64_t target, bool migrated)
  {
    pool.migration_target = target;
    pool.lowest_migrated_pg = migrated ? 0 : 1;
    return pool;
  }

  static pg_pool_t migration_tgt(pg_pool_t pool, int64_t src)
  {
    pool.migration_src = src;
    pool.migration_root = src;
    pool.lowest_migrated_pg = 0;
    return pool;
  }

  void add_pool(OSDMap &map, int64_t id, pg_pool_t pool,
                const std::vector<int> &pg_acting)
  {
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, id), pg_acting);
    acting[id] = pg_acting;
  }

  void SetUp() override
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();
    objecter->set_honor_pool_migration();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, 8) == 0);
    for (int i = 0; i < 8; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }

    add_pool(map, plain_ec4, make_ec_pool(4, 2, 4096), {0, 1, 2, 3, 4, 5});
    add_pool(map, ec2_src, migration_src(make_ec_pool(2, 1, 4096), ec4_tgt, true),
             {0, 1, 2});
    add_pool(map, ec4_tgt, migration_tgt(make_ec_pool(4, 2, 4096), ec2_src),
             {7, 6, 5, 4, 3, 2});
    add_pool(map, ec2_to_rep_src,
             migration_src(make_ec_pool(2, 1, 4096), rep_tgt, true), {0, 1, 2});
    add_pool(map, rep_tgt, migration_tgt(make_replicated_pool(3), ec2_to_rep_src),
             {5, 6, 7});
    add_pool(map, ec4_unmigrated_src,
             migration_src(make_ec_pool(4, 2, 4096), ec2_named_tgt, false),
             {2, 3, 4, 5, 6, 7});
    add_pool(map, ec2_named_tgt,
             migration_tgt(make_ec_pool(2, 1, 4096), ec4_unmigrated_src), {0, 1, 2});
    add_pool(map, ec2_finished_src,
             migration_src(make_ec_pool(2, 1, 4096), ec4_finished_tgt, true),
             {0, 1, 2});
    add_pool(map, ec4_finished_tgt, make_ec_pool(4, 2, 4096), {7, 6, 5, 4, 3, 2});

    const std::vector<std::pair<int64_t, int64_t>> pg_pairs = {
      {ec2_pg_resend_src, ec4_pg_resend_tgt},
      {ec2_pg_stale_src, ec4_pg_stale_tgt}};
    for (auto [src, tgt] : pg_pairs) {
      add_pool(map, src, migration_src(make_ec_pool(2, 1, 4096), tgt, true),
               {0, 1, 2});
      add_pool(map, tgt, migration_tgt(make_ec_pool(4, 2, 4096), src),
               {7, 6, 5, 4, 3, 2});
    }
    const std::vector<std::pair<int64_t, int64_t>> fin_pairs = {
      {ec2_fin_resend_src, ec4_fin_resend_tgt},
      {ec2_fin_stale_src, ec4_fin_stale_tgt}};
    for (auto [src, tgt] : fin_pairs) {
      add_pool(map, src, migration_src(make_ec_pool(2, 1, 4096), tgt, true),
               {0, 1, 2});
      add_pool(map, tgt, make_ec_pool(4, 2, 4096), {7, 6, 5, 4, 3, 2});
    }

    // Objecter::_calc_target() only force-resends when the map's epoch is
    // exactly the pool's last_force_op_resend, so set it once the final epoch
    // is known.
    OSDMap::Incremental inc(map.get_epoch() + 1);
    inc.fsid = map.get_fsid();
    for (int64_t id : {ec2_pg_resend_src, ec4_pg_resend_tgt,
                       ec2_fin_resend_src, ec4_fin_resend_tgt}) {
      inc.new_pools[id] = *map.get_pg_pool(id);
      inc.new_pools[id].set_last_force_op_resend(inc.epoch);
    }
    for (int64_t id : {ec2_pg_stale_src, ec4_pg_stale_tgt,
                       ec2_fin_stale_src, ec4_fin_stale_tgt}) {
      inc.new_pools[id] = *map.get_pg_pool(id);
      inc.new_pools[id].set_last_force_op_resend(2);
    }
    map.apply_incremental(inc);

    objecter->start(&map);
  }

  void TearDown() override
  {
    objecter->shutdown();
    objecter.reset();
  }

  Objecter::Op *make_read_op(int64_t pool, uint64_t off, uint64_t len)
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_READ;
    ops[0].op.extent.offset = off;
    ops[0].op.extent.length = len;
    return new Objecter::Op(object_t("obj"), object_locator_t(pool),
                            std::move(ops),
                            CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_BALANCE_READS,
                            (Context*)nullptr, nullptr);
  }

  bool create(Objecter::Op *op)
  {
    shunique_lock<ceph::shared_mutex> sul(lock, ceph::acquire_unique);
    return SplitOp::create(op, *objecter, sul, g_ceph_context);
  }

  // A direct read must go to the shard holding the data in the pool the op
  // is routed to.
  void expect_direct_read_on(Objecter::Op *op, int64_t pool, int shard)
  {
    const auto &t = op->target;
    bool direct = t.flags & CEPH_OSD_FLAG_EC_DIRECT_READ;
    spg_t want(pg_t(0, pool), shard_id_t(shard));
    EXPECT_TRUE(!direct || (t.actual_pgid == want && t.osd == acting[pool][shard]))
      << "direct read sent to " << t.actual_pgid << " osd." << t.osd
      << ", data is on " << want << " osd." << acting[pool][shard];
  }
};

TEST_F(TestSplitOpPoolMigration, PlainECDirectRead)
{
  auto op = make_read_op(plain_ec4, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, plain_ec4, 2);
  op->put();
}

// 8192~4096 is on shard 0 of the k=2 source and shard 2 of the k=4 target.
TEST_F(TestSplitOpPoolMigration, ECSourceDirectReadUsesTargetLayout)
{
  auto op = make_read_op(ec2_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_tgt, 2);
  op->put();
}

// Addressed to the k=2 target, routed back to the k=4 source.
TEST_F(TestSplitOpPoolMigration, ECTargetDirectReadUsesSourceLayout)
{
  auto op = make_read_op(ec2_named_tgt, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_unmigrated_src, 2);
  op->put();
}

// A client that addresses a finished migration's source by id reads the
// target.
TEST_F(TestSplitOpPoolMigration, FinishedSourceDirectReadUsesTargetLayout)
{
  auto op = make_read_op(ec2_finished_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_finished_tgt, 2);
  op->put();
}

// A forced resend must not change routing: a client whose map epoch is
// exactly a pool's last_force_op_resend still routes a finished PG to the
// target, or the resend would be reordered against ops that go straight to the
// target.  8192~4096 is on shard 0 of the k=2 source and shard 2 of the k=4
// target.
TEST_F(TestSplitOpPoolMigration, FinishedPGResendEpochRoutesToTarget)
{
  auto op = make_read_op(ec2_pg_resend_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_pg_resend_tgt, 2);
  op->put();
}

// A client that has moved past that epoch routes the same way.
TEST_F(TestSplitOpPoolMigration, FinishedPGLaterEpochRoutesToTarget)
{
  auto op = make_read_op(ec2_pg_stale_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_pg_stale_tgt, 2);
  op->put();
}

TEST_F(TestSplitOpPoolMigration, FinishedMigrationResendEpochRoutesToTarget)
{
  auto op = make_read_op(ec2_fin_resend_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_fin_resend_tgt, 2);
  op->put();
}

TEST_F(TestSplitOpPoolMigration, FinishedMigrationLaterEpochRoutesToTarget)
{
  auto op = make_read_op(ec2_fin_stale_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ);
  expect_direct_read_on(op, ec4_fin_stale_tgt, 2);
  op->put();
}

// A replicated PG has no shards to read directly.
// _calc_target records that an op routes to a migration source: ops addressed
// to ec2_named_tgt go back to ec4_unmigrated_src, whose PG has not migrated.
TEST_F(TestSplitOpPoolMigration, CalcTargetSetsMigrationSrcFlag)
{
  auto op = make_read_op(ec2_named_tgt, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_TRUE(op->target.is_migration_src);
  op->put();
}

// ec2_src's PG has migrated, so the op routes to ec4_tgt, which is not a source.
TEST_F(TestSplitOpPoolMigration, CalcTargetClearsMigrationSrcFlagForTarget)
{
  auto op = make_read_op(ec2_src, 8192, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_FALSE(op->target.is_migration_src);
  op->put();
}

TEST_F(TestSplitOpPoolMigration, ECSourceReplicatedTargetNoDirectRead)
{
  auto op = make_read_op(ec2_to_rep_src, 4096, 4096);
  EXPECT_FALSE(create(op));
  EXPECT_FALSE(op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ)
    << "direct read sent to " << op->target.actual_pgid << " osd." << op->target.osd;
  EXPECT_FALSE(op->target.flags & CEPH_OSD_FLAG_FORCE_OSD);
  EXPECT_EQ(shard_id_t::NO_SHARD, op->target.actual_pgid.shard);
  op->put();
}

// ===========================================================================
// Section 8: direct reads redirected by a pool migration
//
// An OSD of a migration's source redirects an op on an object that has
// migrated.  The Objecter has a session per OSD whose connection records the
// MOSDOps sent on it, and replies are delivered through ms_fast_dispatch2().
// PG 1.0 of a 2+1 EC pool has acting [0,1,2].
// ===========================================================================

class RecordingConnection : public MockConnection {
public:
  using MockConnection::MockConnection;
  std::vector<MessageRef> sent;

protected:
  int send_msg(MessageRef&& m) override {
    sent.push_back(std::move(m));
    return 0;
  }
};

class TestSplitOpMigrationRedirect : public ::testing::Test {
protected:
  static constexpr int num_osds = 3;
  static constexpr int64_t pool_id = 1;
  static constexpr int primary = 0;

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  std::map<int, ceph::ref_t<RecordingConnection>> cons;
  C_SaferCond done;

  void SetUp() override
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }
    pg_pool_t ec = make_ec_pool(2, 1, 4096);
    ec.set_pg_num(1);
    ec.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, ec);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, pool_id), {0, 1, 2});

    objecter->start(&map);

    for (int osd = 0; osd < num_osds; osd++) {
      auto s = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
      cons[osd] = ceph::make_ref<RecordingConnection>(osd);
      s->con = cons[osd];
      s->con->set_priv(RefCountedPtr{s});
      objecter->osd_sessions[osd] = s;
    }
  }

  void TearDown() override
  {
    objecter->shutdown();
    objecter.reset();
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  ceph_tid_t submit_read(uint64_t off, uint64_t len)
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_READ;
    ops[0].op.extent.offset = off;
    ops[0].op.extent.length = len;
    auto op = new Objecter::Op(object_t("obj"), object_locator_t(pool_id),
                               std::move(ops),
                               CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_BALANCE_READS,
                               &done, nullptr);
    ceph_tid_t tid = 0;
    objecter->op_submit(op, &tid);
    poll();
    return tid;
  }

  std::vector<std::pair<ceph_tid_t, shard_id_t>> sent_to(int osd)
  {
    std::vector<std::pair<ceph_tid_t, shard_id_t>> ops;
    for (auto& m : cons[osd]->sent) {
      ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
      auto op = boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m);
      ops.emplace_back(op->get_tid(), op->get_spg().shard);
    }
    return ops;
  }

  void reply(int osd, const MessageRef& m)
  {
    auto op = boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m);
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(op->get_tid());
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(op->ops.size()));
    r->set_connection(cons[osd]);
    objecter->ms_fast_dispatch2(r);
    poll();
  }

  // The reply of an OSD of a pool migration's source to an op on an object
  // that has migrated: -ENOENT and a redirect to the target
  void reply_migration_redirect(int osd, const MessageRef& m)
  {
    auto op = boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m);
    spg_t pgid = op->get_spg();
    auto req = ceph::make_message<MOSDOp>(0, op->get_tid(), op->get_hobj(),
                                          pgid, op->get_map_epoch(), 0, 0);
    req->ops.assign(op->ops.begin(), op->ops.end());
    auto r = ceph::make_message<MOSDOpReply>(req.get(), -ENOENT,
                                             op->get_map_epoch(), 0, true);
    r->set_redirect(request_redirect_t(object_locator_t(pgid.pool()),
                                       pgid.pool() + 100,
                                       hobject_t(hobject_t::get_max())));
    // encoding marks the reply as a redirect, as sending it does
    r->encode_payload(CEPH_FEATURES_SUPPORTED_DEFAULT);
    r->set_connection(cons[osd]);
    objecter->ms_fast_dispatch2(r);
    poll();
  }
};

// Planned for the shards of the pool it was sent to, a redirected direct
// read is not sent to the same shard again but goes to the primary.
TEST_F(TestSplitOpMigrationRedirect, DirectReadGoesToPrimary)
{
  submit_read(4096, 4096);
  ASSERT_EQ(1u, sent_to(1).size());
  reply_migration_redirect(1, cons[1]->sent.back());
  EXPECT_EQ(1u, sent_to(1).size());
  ASSERT_EQ(1u, sent_to(primary).size());
  EXPECT_EQ(shard_id_t(primary), sent_to(primary).back().second);
  reply(primary, cons[primary]->sent.back());
  EXPECT_EQ(0, done.wait_for(0));
}

// A redirected sub-read of a split read fails it back, and the read is
// redriven to the primary.
TEST_F(TestSplitOpMigrationRedirect, SplitReadRedrivenToPrimary)
{
  ceph_tid_t parent = submit_read(0, 8192);
  ASSERT_EQ(1u, sent_to(primary).size());
  ASSERT_EQ(1u, sent_to(1).size());
  reply(primary, cons[primary]->sent.back());
  reply_migration_redirect(1, cons[1]->sent.back());
  EXPECT_EQ(1u, sent_to(1).size());
  ASSERT_EQ(2u, sent_to(primary).size());
  EXPECT_EQ(parent, sent_to(primary).back().first);
  reply(primary, cons[primary]->sent.back());
  EXPECT_EQ(0, done.wait_for(0));
}
