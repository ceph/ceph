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
 *  3. ECSplitOp::local_zone_for_acting_set() — zone selection edge cases
 *
 * The tests use a minimal pg_pool_t built inline (no OSDMap, no peering).
 * For ECStripeIterator, a thin helper subclass exposes the protected types.
 */

#include <gtest/gtest.h>

#include "common/ref.h"
#include "common/async/context_pool.h"
#include "messages/MOSDMap.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/SplitOp.h"
#include "global/global_context.h"
#include "include/rados.h"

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
