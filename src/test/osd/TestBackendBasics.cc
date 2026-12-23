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

/*
 * TestBackendBasics - Unified parameterized test harness for EC and Replicated
 * backend operations.
 *
 * Two fixture classes are defined, each parameterized over the full set of
 * backend configurations:
 *
 * TestBackendBasics
 *   Parameterized over BackendWriteReadParam (BackendConfig × WriteReadParam).
 *   13 backends × 8 data sizes = 104 instances per test body.
 *
 *   WriteThenRead  – write data, verify protocol messages, read back, verify
 *                    data integrity.
 *   PartialWrite   – create an object, perform a partial write at a non-zero
 *                    offset, read back and verify all three regions.
 *
 * TestECFailover
 *   Parameterized over BackendConfig (EC configs only, 12 instances).
 *   Failover is an EC-specific concept (shard-based primary election).
 *
 *   BasicOSDMapUpdate – write, update OSDMap epoch, verify read still works.
 *   PrimaryFailover   – write, fail OSD 0, verify new primary and degraded
 *                       read with EC reconstruction.
 */

#include <atomic>

#include <gtest/gtest.h>
#include "test/osd/PGBackendTestFixture.h"
#include "test/osd/TestCommon.h"
#include "crush/CrushWrapper.h"
#include "messages/MOSDECSubOpWrite.h"
#include "osd/ECUtil.h"
#include "osd/ECUtilL.h"

using namespace std;

namespace {

// Counts how many genuinely single-zone (num_zones <= 1) parameter
// instances of MultiZoneWriteThenRead proceed past that test's "is this a
// multi-zone config?" skip guard. A correct guard keeps this at zero for
// the whole run; a nonzero count means the guard let ordinary single-zone
// configs through, so the test silently duplicated WriteThenRead instead
// of exercising multi-zone behavior.
std::atomic<int> g_multizone_wrongly_ran{0};

// TearDown() runs once after every selected test has finished, regardless
// of suite registration order, so asserting here doesn't depend on test
// ordering the way a check inside a single TEST_P body would.
class MultiZoneGuardCheckEnvironment : public ::testing::Environment {
public:
  void TearDown() override {
    ASSERT_EQ(g_multizone_wrongly_ran.load(), 0)
      << "MultiZoneWriteThenRead's zone guard let "
      << g_multizone_wrongly_ran.load()
      << " single-zone parameter instance(s) run as if they were "
         "multi-zone";
  }
};

::testing::Environment* const g_multizone_guard_check_env =
  ::testing::AddGlobalTestEnvironment(new MultiZoneGuardCheckEnvironment());

}  // namespace

// ---------------------------------------------------------------------------
// TestBackendBasics fixture
// ---------------------------------------------------------------------------

/**
 * TestBackendBasics - single fixture parameterized over BackendWriteReadParam.
 *
 * The constructor reads the BackendConfig portion of the parameter and
 * configures the base fixture fields (pool_type, k, m, stripe_unit, ec_plugin,
 * ec_technique, ec_optimizations, num_replicas, min_size) before SetUp() is
 * called by GTest.
 */
class TestBackendBasics : public PGBackendTestFixture,
                          public ::testing::WithParamInterface<BackendWriteReadParam> {
public:
  TestBackendBasics() : PGBackendTestFixture() {
    const auto& config = GetParam().backend;
    pool_type = config.pool_type;
    if (pool_type == EC) {
      k = config.k;
      m = config.m;
      stripe_unit = config.stripe_unit;
      ec_plugin = config.ec_plugin;
      ec_technique = config.ec_technique;
      pool_flags = config.pool_flags;
      num_zones = config.num_zones;
    } else {
      num_replicas = 3;
      min_size = 2;
    }
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }
};

// ---------------------------------------------------------------------------
// TestBackendBasics: WriteThenRead
// ---------------------------------------------------------------------------

/**
 * WriteThenRead - write data of the parameterized size, verify protocol
 * messages were sent, read back, and verify data integrity.
 *
 * For EC backends: asserts that MSG_OSD_EC_WRITE messages were sent and that
 * read messages are sent to shards.
 * For Replicated backends: asserts that at least one message was sent.
 */
TEST_P(TestBackendBasics, WriteThenRead) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  std::string test_data(param.size, param.fill);
  std::string obj_name = "test_backend_" + backend_config.label + "_" + param.label;

  // Execute create+write operation and verify
  create_and_write_verify(obj_name, test_data);

  // Verify messages were sent to replicas/shards
  auto* primary_listener = get_primary_listener();
  ASSERT_TRUE(primary_listener != nullptr) << "Primary listener should exist";
  ASSERT_GT(primary_listener->sent_messages.size(), 0u)
    << "Should send messages to replicas/shards";

  // For EC backends: verify EC write messages were sent
  if (backend_config.pool_type == EC) {
    int write_messages_sent = 0;
    for (auto msg : primary_listener->sent_messages) {
      if (msg->get_type() == MSG_OSD_EC_WRITE) {
        write_messages_sent++;
      }
    }
    ASSERT_GT(write_messages_sent, 0) << "Should send EC write messages";
  }

  // Clear sent messages before read to distinguish read messages
  primary_listener->sent_messages.clear();
  primary_listener->sent_messages_with_dest.clear();

  // Verify object can be read back correctly
  verify_object(obj_name);

  // For EC backends: verify read messages were sent to shards
  if (backend_config.pool_type == EC) {
    primary_listener = get_primary_listener();
    ASSERT_TRUE(primary_listener != nullptr) << "Primary listener should exist";
    ASSERT_GT(primary_listener->sent_messages.size(), 0u)
      << "Should send read messages to EC shards";
  }

  // All events should be processed by now
  ASSERT_FALSE(event_loop->has_events()) << "Event loop should be idle after read";

  primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: PartialWrite
// ---------------------------------------------------------------------------

/**
 * PartialWrite - create an object of the parameterized size (rounded up to a
 * multiple of the stripe width for EC, or used directly for replicated), write
 * a partial region at a non-zero offset, read back and verify that:
 *   - the region before the partial write is unchanged,
 *   - the partial-write region contains the new data,
 *   - the region after the partial write is unchanged.
 */
TEST_P(TestBackendBasics, PartialWrite) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  std::string obj_name = "test_partial_" + backend_config.label + "_" + param.label;

  // Use the parameterized size as the initial object size, but ensure it is
  // large enough to accommodate a non-trivial partial write.  We need at least
  // 3 regions: prefix, modified, suffix.  Use max(param.size, 3 * 4096) so
  // that even the smallest size parameters produce a meaningful test.
  const size_t initial_size = std::max(param.size, size_t(3 * 4096));

  // Partial write covers the middle third of the object (aligned to 4 KB).
  const size_t region = (initial_size / 3) & ~size_t(4095);  // round down to 4 KB
  const size_t partial_offset = region ? region : 4096;
  const size_t partial_size   = region ? region : 4096;

  // Create initial data filled with the parameterized fill character
  std::string initial_data(initial_size, param.fill);

  int result = create_and_write(obj_name, initial_data);
  EXPECT_EQ(result, 0) << param.label << " initial write should complete successfully";

  // Partial write data uses the next fill character (wraps around 'z' -> 'a')
  char partial_fill = (param.fill == 'z') ? 'a' : (param.fill + 1);
  std::string partial_data(partial_size, partial_fill);

  result = write(
    obj_name,
    partial_offset,
    partial_data,
    initial_size       // object_size
  );
  EXPECT_EQ(result, 0) << param.label << " partial write should complete successfully";

  // Read back the entire object
  bufferlist read_data;
  int read_result = read_object(obj_name, 0, initial_size, read_data, initial_size);
  EXPECT_GE(read_result, 0)
    << param.label << " read after partial write should complete successfully";

  ASSERT_EQ(read_data.length(), initial_size)
    << param.label << " read data length should match object size";

  const char* buf = read_data.c_str();

  // Region before the partial write should be unchanged
  for (size_t i = 0; i < partial_offset; i++) {
    ASSERT_EQ(buf[i], param.fill)
      << param.label << " data before partial write offset should be unchanged at position " << i;
  }

  // Partial-write region should contain the new fill character
  for (size_t i = partial_offset; i < partial_offset + partial_size; i++) {
    ASSERT_EQ(buf[i], partial_fill)
      << param.label << " data at partial write region should be '" << partial_fill
      << "' at position " << i;
  }

  // Region after the partial write should be unchanged
  for (size_t i = partial_offset + partial_size; i < initial_size; i++) {
    ASSERT_EQ(buf[i], param.fill)
      << param.label << " data after partial write region should be unchanged at position " << i;
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: DirectRead
// ---------------------------------------------------------------------------

/**
 * DirectRead - test EC direct reads to individual shards.
 *
 * This test:
 * 1. Skips non-optimized EC (we don't support sync reads there)
 * 2. Writes patterned data covering an entire stripe
 * 3. Performs sync reads to each data shard with EC_DIRECT_READ flag
 * 4. Verifies data integrity for each shard
 */
TEST_P(TestBackendBasics, DirectRead) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "DirectRead test only applies to EC backends";
  }

  // Skip test for non-optimized EC - we don't support sync reads
  if (!(backend_config.pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "DirectRead test requires optimized EC";
  }

  std::string obj_name = "test_direct_read_" + backend_config.label + "_" + param.label;

  // Get stripe width from the pool
  uint64_t stripe_width = get_stripe_width();

  // Create patterned data where each stripe_unit has a distinct pattern
  // This allows us to verify we're reading the correct shard
  std::string test_data;
  test_data.reserve(stripe_width);
  
  for (size_t i = 0; i < stripe_width; i++) {
    // Pattern: each stripe_unit gets a different character based on its shard position
    size_t shard_index = i / stripe_unit;
    char fill_char = 'A' + (shard_index % 26);
    test_data.push_back(fill_char);
  }

  // Write the data (one full stripe)
  int result = create_and_write(obj_name, test_data);
  EXPECT_EQ(result, 0) << param.label << " write should complete successfully";

  hobject_t hoid = make_test_object(obj_name);

  // Perform direct reads to each data shard (skip coding shards)
  for (auto& [shard_id, osd_fixture] : osd_fixtures) {
    // Skip coding shards - only test data shards
    if (shard_id >= k) {
      continue;
    }

    for (auto& [spgid, test_pg] : osd_fixture->pgs)
    {
      if (test_pg && test_pg->has_backend())
      {
        PGBackend* backend = test_pg->backend.get();
        ASSERT_TRUE(backend != nullptr) << "Backend for shard " << shard_id << " should not be null";

        bufferlist shard_data;

        // Read the entire stripe - we expect only this shard's data back
        int read_result = direct_read(backend, hoid, 0, stripe_width, shard_data);

        EXPECT_GE(read_result, 0)
          << param.label << " direct read to shard " << shard_id << " should complete successfully";

        // For direct reads, we expect to get back only the data for this shard
        // which is one stripe_unit
        ASSERT_EQ(shard_data.length(), stripe_unit)
          << param.label << " shard " << shard_id << " should return " << stripe_unit << " bytes";

        // Verify data integrity: this shard should contain the expected pattern
        const char* buf = shard_data.c_str();
        char expected_char = 'A' + (shard_id % 26);

        for (size_t i = 0; i < stripe_unit; i++)
        {
          ASSERT_EQ(buf[i], expected_char)
            << param.label << " shard " << shard_id << " byte " << i
            << " should be '" << expected_char << "'";
        }
      }
    }
  }

  // Clean up
  auto* primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

/**
 * DirectReadOfOtherShardsChunk - a direct read sent to a data shard returns
 * only that shard's data, so a read within another shard's chunk returns
 * nothing.
 */
TEST_P(TestBackendBasics, DirectReadOfOtherShardsChunk) {
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC ||
      !(backend_config.pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "Direct reads need optimized EC";
  }

  const std::string obj_name = "test_direct_read_other_" +
    backend_config.label + "_" + GetParam().write_read.label;
  const int num_chunks = 2 * k;
  const uint64_t read_len = stripe_unit / 2;

  std::string data;
  for (int c = 0; c < num_chunks; c++) {
    data.append(stripe_unit, 'A' + c);
  }
  ASSERT_EQ(0, create_and_write(obj_name, data));
  hobject_t hoid = make_test_object(obj_name);

  for (auto& [shard_id, osd_fixture] : osd_fixtures) {
    if (shard_id >= k) {
      continue;
    }
    for (auto& [spgid, test_pg] : osd_fixture->pgs) {
      if (!test_pg || !test_pg->has_backend()) {
        continue;
      }
      ECSwitch* ec_switch = dynamic_cast<ECSwitch*>(test_pg->backend.get());
      ASSERT_NE(nullptr, ec_switch);

      for (int c = 0; c < num_chunks; c++) {
        bufferlist bl;
        ASSERT_GE(ec_switch->objects_read_local(
                    hoid, c * stripe_unit, read_len, 0, &bl), 0);
        if (c % k == shard_id) {
          EXPECT_EQ(std::string(read_len, 'A' + c), bl.to_str())
            << "shard " << shard_id << " chunk " << c;
        } else {
          EXPECT_EQ(0u, bl.length())
            << "shard " << shard_id << " read chunk " << c << " and got "
            << bl.length() << " bytes";
        }
      }
    }
  }
}

/**
 * DirectReadRefusedForOtherShardsData - a direct read op with a read that
 * holds none of the shard's data is refused with -EINVAL. Clients without the
 * fix for https://tracker.ceph.com/issues/80836 send such ops.
 */
TEST_P(TestBackendBasics, DirectReadRefusedForOtherShardsData) {
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC ||
      !(backend_config.pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "Direct reads need optimized EC";
  }

  const std::string obj_name = "test_direct_read_refused_" +
    backend_config.label + "_" + GetParam().write_read.label;
  const int num_chunks = 2 * k;
  const uint64_t read_len = stripe_unit / 2;

  std::string data;
  for (int c = 0; c < num_chunks; c++) {
    data.append(stripe_unit, 'A' + c);
  }
  ASSERT_EQ(0, create_and_write(obj_name, data));
  hobject_t hoid = make_test_object(obj_name);

  for (auto& [shard_id, osd_fixture] : osd_fixtures) {
    // Each zone holds a copy of shards 0..k+m-1.
    const int rel_shard = shard_id % (k + m);
    for (auto& [spgid, test_pg] : osd_fixture->pgs) {
      if (!test_pg || !test_pg->has_backend()) {
        continue;
      }
      PGBackend* backend = test_pg->backend.get();

      for (int c = 0; c < num_chunks; c++) {
        bufferlist bl;
        int r = direct_read(backend, hoid, c * stripe_unit, read_len, bl);
        if (rel_shard < k && c % k == rel_shard) {
          EXPECT_EQ(int(read_len), r) << "shard " << shard_id << " chunk " << c;
          EXPECT_EQ(std::string(read_len, 'A' + c), bl.to_str())
            << "shard " << shard_id << " chunk " << c;
        } else {
          EXPECT_EQ(-EINVAL, r) << "shard " << shard_id << " chunk " << c;
          EXPECT_EQ(0u, bl.length()) << "shard " << shard_id << " chunk " << c;
        }
      }

      // Zero length reads the whole object, which no shard holds.
      bufferlist bl;
      EXPECT_EQ(-EINVAL, direct_read(backend, hoid, 0, 0, bl))
        << "shard " << shard_id;

      // The op of such a client: a read of this shard's chunk, then a read
      // of the next shard's chunk.
      if (rel_shard < k) {
        std::vector<OSDOp> ops(2);
        for (int i = 0; i < 2; i++) {
          ops[i].op.op = CEPH_OSD_OP_READ;
          ops[i].op.extent.offset = (rel_shard + i) * stripe_unit;
          ops[i].op.extent.length = read_len;
        }
        EXPECT_EQ(-EINVAL, backend->check_direct_read(ops))
          << "shard " << shard_id;
      }
    }
  }
}

/*
 * DirectReadRefusedOnLegacyEC - a direct read to a pool without EC
 * optimizations is refused with -EOPNOTSUPP. A client only sends a direct read
 * to an optimized EC pool, so reaching one here is a client bug; do_op refuses
 * it rather than serve it from a shard that cannot, which is why the backend
 * may then assume a direct read is optimized.
 */
TEST_P(TestBackendBasics, DirectReadRefusedOnLegacyEC) {
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC ||
      (backend_config.pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "Only legacy (non-optimized) EC refuses direct reads";
  }

  hobject_t hoid = make_test_object("test_direct_read_legacy_" +
    backend_config.label);

  for (auto& [shard_id, osd_fixture] : osd_fixtures) {
    for (auto& [spgid, test_pg] : osd_fixture->pgs) {
      if (!test_pg || !test_pg->has_backend()) {
        continue;
      }
      PGBackend* backend = test_pg->backend.get();
      bufferlist bl;
      EXPECT_EQ(-EOPNOTSUPP, direct_read(backend, hoid, 0, stripe_unit, bl))
        << "shard " << shard_id;
      EXPECT_EQ(0u, bl.length()) << "shard " << shard_id;
    }
  }
}

TEST_P(TestBackendBasics, TruncateGrowWithSuspendedReads)
{
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "TruncateGrowWithSuspendedReads test only applies to EC backends";
  }

  const uint64_t chunk_size = stripe_unit;
  const uint64_t stripe_width = get_stripe_width();

  std::string obj = "delayed_x_" + backend_config.label;

  uint64_t object_size = stripe_width * 2;
  {
    std::string data(object_size, 'A');
    ASSERT_EQ(0, create_and_write(obj, data));
  }

  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);
    new_osdmap->inc_epoch();
    update_osdmap(new_osdmap);
  }

  event_loop->suspend_to_osd(0);

  {
    std::string data(chunk_size, 'B');
    ASSERT_EQ(-EINPROGRESS, write(obj, stripe_width - chunk_size, data, object_size));
  }

  {
    ASSERT_EQ(-EINPROGRESS, truncate_and_write(obj, object_size, stripe_width,
      {{stripe_width * 3 - chunk_size, std::string(chunk_size, 'C')}}));
    object_size = stripe_width * 3;
  }

  {
    std::string data(chunk_size, 'D');
    ASSERT_EQ(-EINPROGRESS, write(obj, stripe_width * 3 - chunk_size, data, object_size));
  }

  event_loop->unsuspend_to_osd(0);
  event_loop->run_until_idle();

  // Delete object so teardown scrub doesn't verify against stale ObjectTracker state
  delete_object(obj);
}

// An object is deleted and made again in one transaction, as RGW does when it
// replaces one, while a write to it waits for its reads. The object is then in
// the extent cache, with the size that it had before.
TEST_P(TestBackendBasics, ReplaceWithWriteInFlight)
{
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "Test only applies to EC backends";
  }

  const uint64_t stripe_width = get_stripe_width();
  const uint64_t chunk_size = stripe_unit;
  const std::string obj = "replace_" + backend_config.label;
  const std::string new_data(chunk_size + 100, 'N');

  ASSERT_EQ(0, create_and_write(obj, std::string(stripe_width * 2, 'A')));

  // Flush extent cache.
  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);
    new_osdmap->inc_epoch();
    update_osdmap(new_osdmap);
  }

  // Not a whole stripe: it has to read first
  write(obj, 100, std::string(chunk_size, 'B'), stripe_width * 2, false);

  ASSERT_EQ(-EINPROGRESS, run_primary_op(
    [this, obj, new_data](std::shared_ptr<int> result) {
      const hobject_t hoid = make_test_object(obj);
      auto pg_t = std::make_unique<PGTransaction>();
      ObjectContextRef obc = get_object_context(hoid, false);
      pg_t->obc_map[hoid] = obc;
      get_test_pg()->outstanding_writes[hoid]++;

      // What [DELETE, CREATE, WRITEFULL] becomes on an EC pool
      bufferlist bl;
      bl.append(new_data);
      pg_t->remove(hoid);
      pg_t->create(hoid);
      pg_t->truncate(hoid, 0);
      pg_t->write(hoid, 0, bl.length(), bl);

      const eversion_t at_version = get_next_version();
      object_info_t new_oi(hoid);
      new_oi.version = at_version;
      new_oi.prior_version = obc->obs.oi.version;
      new_oi.size = new_data.length();
      bufferlist oi_bl;
      new_oi.encode(oi_bl,
        osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
      pg_t->setattr(hoid, OI_ATTR, oi_bl);

      pg_log_entry_t entry;
      entry.op = pg_log_entry_t::MODIFY;
      entry.soid = hoid;
      entry.version = at_version;
      entry.prior_version = obc->obs.oi.version;

      object_stat_sum_t delta_stats;
      delta_stats.num_bytes =
        static_cast<int64_t>(new_oi.size) - obc->obs.oi.size;
      obc->obs.oi = new_oi;
      do_transaction(hoid, std::move(pg_t), delta_stats, at_version, {entry},
        make_write_completion(get_test_pg(), hoid, result, nullptr, nullptr));
    }, false));
  event_loop->run_until_idle();

  verify_object(obj, new_data, 0, new_data.length());

  // Delete object so teardown scrub doesn't verify against stale ObjectTracker state
  delete_object(obj);
}

// Emulate a rollback operation. We use multiple objects here in an attempt
// to provoke rollback invalidation issues with suspended operations.
TEST_P(TestBackendBasics, RollbackInvalidateRealistic)
{
  const auto& backend_config = GetParam().backend;

  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "Test only applies to EC backends";
  }

  const uint64_t stripe_width = get_stripe_width();
  const uint64_t chunk_size = stripe_unit;

  std::string obj_a = "rollback_a_" + backend_config.label;
  std::string obj_b = "rollback_b_" + backend_config.label;

  ASSERT_EQ(0, create_and_write(obj_a, std::string(stripe_width, 'A')));
  ASSERT_EQ(0, create_and_write(obj_b, std::string(stripe_width, 'B')));
  
  // Create snap=1 for obj_a so rollback() has a source object to clone from.
  ASSERT_EQ(0, create_snapshot(obj_a, stripe_width));

  // Flush extent cache.
  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);
    new_osdmap->inc_epoch();
    update_osdmap(new_osdmap);
  }

  // obj_b write first — its reads block waiting_ops.
  write(obj_b, 0, std::string(chunk_size, 'W'), stripe_width, false);

  // Rollback obj_a — queued behind obj_b, can't be processed yet.
  rollback(obj_a, stripe_width, false);

  // Partial write on obj_a — queued behind the rollback.
  write(obj_a, 0, std::string(chunk_size, 'R'), stripe_width, false);

  // Drain: obj_b completes → rollback invalidation fires (bug: growth
  // hole lost) → obj_a's write reads survive → send_reads(0) → assert.
  event_loop->run_until_idle();

  // Delete objects so teardown scrub doesn't verify against stale ObjectTracker state
  delete_object(obj_a);
  delete_object(obj_b);
}

// ---------------------------------------------------------------------------
// TestBackendBasics: TruncateAndWrite
// ---------------------------------------------------------------------------

/**
 * TruncateAndWrite - test truncate to 0 followed by writes in a single transaction.
 *
 * This test verifies the behavior described in the failing test_ec_transaction test
 * "truncate_then_write_one_shard" at a higher level using the full backend.
 *
 * The test:
 * 1. Creates a 20k object
 * 2. In one transaction, truncates to 0, then writes at:
 *    - chunk_size~chunk_size (e.g., 4k~4k for k=4,m=2,su=4k)
 *    - (chunk_size * (k+1))~chunk_size (e.g., 20k~4k)
 * 3. Reads back and verifies the resulting 16k object
 *
 * This exercises the EC transaction planning logic for truncate+write operations
 * and ensures data integrity across the operation.
 */
TEST_P(TestBackendBasics, TruncateAndWrite) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends - truncate behavior is different
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "TruncateAndWrite test only applies to EC backends";
  }

  std::string obj_name = "test_truncate_write_" + backend_config.label + "_" + param.label;

  // Step 1: Create a 20k object
  const size_t initial_size = (2 * k + 1) * stripe_unit;
  std::string initial_data(initial_size, 'X');
  
  int result = create_and_write(obj_name, initial_data);
  EXPECT_EQ(result, 0) << param.label << " initial write should complete successfully";
  verify_object(obj_name, initial_data, 0, initial_size);

  // Step 2: In one transaction, truncate to 0 and write at two offsets
  uint64_t first_write_offset = stripe_unit;
  uint64_t second_write_offset = stripe_unit * (k + 1);
  uint64_t final_size = second_write_offset + stripe_unit;
  
  result = truncate_and_write(
    obj_name,
    initial_size,
    0,  // truncate to 0
    {
      {first_write_offset, std::string(stripe_unit, 'A')},
      {second_write_offset, std::string(stripe_unit, 'B')}
    }
  );
  
  EXPECT_EQ(result, 0) << param.label << " truncate+write transaction should complete successfully";
  
  // Step 3: Build expected data and verify
  std::string expected_data(final_size, '\0');
  for (size_t i = first_write_offset; i < first_write_offset + stripe_unit; i++) {
    expected_data[i] = 'A';
  }
  for (size_t i = second_write_offset; i < second_write_offset + stripe_unit; i++) {
    expected_data[i] = 'B';
  }
  
  verify_object(obj_name, expected_data, 0, final_size);
  
  // Clean up
  auto* primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: TruncateExpandAndWrite
// ---------------------------------------------------------------------------

/**
 * TruncateExpandAndWrite - test truncate-expand followed by write in a single transaction.
 *
 * This test verifies the behavior when an object is expanded via truncate and then
 * written to in the same transaction. This is different from TruncateAndWrite which
 * truncates to 0 (shrinking the object).
 *
 * The test:
 * 1. Creates an 8k object
 * 2. In one transaction, truncates to 22k (expanding), then writes 2k at offset 2k
 * 3. Reads back and verifies the resulting object
 *
 * Expected result is an object with:
 * - [0, 2k): original 'X' data (preserved)
 * - [2k, 4k): 'A' characters (new write)
 * - [4k, 8k): original 'X' data (preserved)
 * - [8k, 22k): zeros (expanded region from truncate)
 *
 * This exercises the EC transaction planning logic for truncate-expand+write operations
 * and ensures data integrity across the operation.
 */
TEST_P(TestBackendBasics, TruncateExpandAndWrite) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends - truncate behavior is different
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "TruncateExpandAndWrite test only applies to EC backends";
  }

  std::string obj_name = "test_truncate_expand_write_" + backend_config.label + "_" + param.label;

  // Step 1: Create an 8k object (2 * stripe_unit for k=4)
  const size_t initial_size = 2 * stripe_unit;  // 8k
  std::string initial_data(initial_size, 'X');
  
  int result = create_and_write(obj_name, initial_data);
  EXPECT_EQ(result, 0) << param.label << " initial write should complete successfully";
  verify_object(obj_name, initial_data, 0, initial_size);

  // Step 2: In one transaction, truncate to 22k and write 2k at offset 2k
  const uint64_t truncate_size = (k + 1) * stripe_unit + stripe_unit / 2;  // 22k for k=4
  const uint64_t write_offset = stripe_unit / 2;  // 2k
  const uint64_t write_size = stripe_unit / 2;    // 2k
  
  result = truncate_and_write(
    obj_name,
    initial_size,
    truncate_size,  // truncate to 22k (expand from 8k)
    {
      {write_offset, std::string(write_size, 'A')}
    }
  );
  
  EXPECT_EQ(result, 0) << param.label << " truncate+write transaction should complete successfully";
  
  // Step 3: Build expected data and verify
  std::string expected_data(truncate_size, '\0');
  
  // Region [0, 2k): original 'X' data preserved
  for (size_t i = 0; i < write_offset; i++) {
    expected_data[i] = 'X';
  }
  
  // Region [2k, 4k): new 'A' data from write
  for (size_t i = write_offset; i < write_offset + write_size; i++) {
    expected_data[i] = 'A';
  }
  
  // Region [4k, 8k): original 'X' data preserved
  for (size_t i = write_offset + write_size; i < initial_size; i++) {
    expected_data[i] = 'X';
  }
  
  // Region [8k, 22k): zeros (expanded region) - already initialized to '\0'
  
  verify_object(obj_name, expected_data, 0, truncate_size);
  
  // Clean up
  auto* primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: TruncateToChunkSizeAndWrite
// ---------------------------------------------------------------------------

/**
 * TruncateToChunkSizeAndWrite - test truncate to chunk_size followed by writes in a single transaction.
 *
 * This is a variant of TruncateAndWrite that truncates to chunk_size (4k) instead of 0.
 * This tests a different code path in the EC transaction planning logic.
 *
 * The test:
 * 1. Creates a (2*k+1)*chunk_size object (e.g., 36k for k=4)
 * 2. In one transaction, truncates to chunk_size (4k), then writes at:
 *    - chunk_size~chunk_size (e.g., 4k~4k for k=4,m=2,su=4k)
 *    - (chunk_size * (k+1))~chunk_size (e.g., 20k~4k)
 * 3. Reads back and verifies the resulting object
 *
 * Expected result is an object with:
 * - [0, chunk_size): original data (preserved by truncate to 4k)
 * - [chunk_size, 2*chunk_size): 'A' characters (first write)
 * - [2*chunk_size, (k+1)*chunk_size): zeros (sparse region)
 * - [(k+1)*chunk_size, (k+2)*chunk_size): 'B' characters (second write)
 */
TEST_P(TestBackendBasics, TruncateToChunkSizeAndWrite) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends - truncate behavior is different
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "TruncateToChunkSizeAndWrite test only applies to EC backends";
  }

  std::string obj_name = "test_truncate4k_write_" + backend_config.label + "_" + param.label;

  // Step 1: Create object which will be shrunk
  const size_t initial_size = (2 * k + 1) * stripe_unit;
  std::string initial_data(initial_size, 'X');
  
  int result = create_and_write(obj_name, initial_data);
  EXPECT_EQ(result, 0) << param.label << " initial write should complete successfully";
  verify_object(obj_name, initial_data, 0, initial_size);

  // Step 2: In one transaction, truncate to chunk_size and write at two offsets
  uint64_t first_write_offset = stripe_unit;
  uint64_t second_write_offset = stripe_unit * (k + 1);
  uint64_t final_size = second_write_offset + stripe_unit;
  
  result = truncate_and_write(
    obj_name,
    initial_size,
    stripe_unit,  // truncate to chunk_size (4k)
    {
      {first_write_offset, std::string(stripe_unit, 'A')},
      {second_write_offset, std::string(stripe_unit, 'B')}
    }
  );
  
  EXPECT_EQ(result, 0) << param.label << " truncate+write transaction should complete successfully";
  
  // Step 3: Build expected data and verify
  std::string expected_data(final_size, '\0');
  // Preserved region [0, chunk_size) with original 'X' data
  for (size_t i = 0; i < stripe_unit; i++) {
    expected_data[i] = 'X';
  }
  // 'A' region at [chunk_size, 2*chunk_size)
  for (size_t i = first_write_offset; i < first_write_offset + stripe_unit; i++) {
    expected_data[i] = 'A';
  }
  // 'B' region at [(k+1)*chunk_size, (k+2)*chunk_size)
  for (size_t i = second_write_offset; i < second_write_offset + stripe_unit; i++) {
    expected_data[i] = 'B';
  }
  
  verify_object(obj_name, expected_data, 0, final_size);
  
  // Clean up
  auto* primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}


// ---------------------------------------------------------------------------
// TestBackendBasics: TruncateToChunkSizeAndWrite
// ---------------------------------------------------------------------------

/**
 * TruncateToChunkSizeAndWrite - test truncate to chunk_size followed by writes in a single transaction.
 *
 * This is a variant of TruncateAndWrite that truncates to chunk_size (4k) instead of 0.
 * This tests a different code path in the EC transaction planning logic.
 *
 * The test:
 * 1. Creates a 20k object
 * 2. In one transaction, truncates to chunk_size (4k), then writes at:
 *    - chunk_size~chunk_size (e.g., 4k~4k for k=4,m=2,su=4k)
 *    - (chunk_size * (k+1))~chunk_size (e.g., 20k~4k)
 * 3. Reads back and verifies the resulting object
 *
 * Expected result is an object with:
 * - [0, chunk_size): original data (preserved by truncate to 4k)
 * - [chunk_size, 2*chunk_size): 'A' characters (first write)
 * - [2*chunk_size, (k+1)*chunk_size): zeros (sparse region)
 * - [(k+1)*chunk_size, (k+2)*chunk_size): 'B' characters (second write)
 */
TEST_P(TestBackendBasics, TruncateToChunkSizeAndWriteToSameSize) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends - truncate behavior is different
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "TruncateToChunkSizeAndWrite test only applies to EC backends";
  }

  std::string obj_name = "test_truncate4k_write_" + backend_config.label + "_" + param.label;

  // Step 1: Create object which will be shrunk
  const size_t initial_size = (k + 2) * stripe_unit;
  std::string initial_data(initial_size, 'X');
  
  int result = create_and_write(obj_name, initial_data);
  EXPECT_EQ(result, 0) << param.label << " initial write should complete successfully";
  verify_object(obj_name, initial_data, 0, initial_size);

  // Step 2: In one transaction, truncate to chunk_size and write at two offsets
  uint64_t first_write_offset = stripe_unit;
  uint64_t second_write_offset = stripe_unit * (k + 1);
  uint64_t final_size = second_write_offset + stripe_unit;
  
  result = truncate_and_write(
    obj_name,
    initial_size,
    stripe_unit,  // truncate to chunk_size (4k)
    {
      {first_write_offset, std::string(stripe_unit, 'A')},
      {second_write_offset, std::string(stripe_unit, 'B')}
    }
  );
  
  EXPECT_EQ(result, 0) << param.label << " truncate+write transaction should complete successfully";
  
  // Step 3: Build expected data and verify
  std::string expected_data(final_size, '\0');
  // Preserved region [0, chunk_size) with original 'X' data
  for (size_t i = 0; i < stripe_unit; i++) {
    expected_data[i] = 'X';
  }
  // 'A' region at [chunk_size, 2*chunk_size)
  for (size_t i = first_write_offset; i < first_write_offset + stripe_unit; i++) {
    expected_data[i] = 'A';
  }
  // 'B' region at [(k+1)*chunk_size, (k+2)*chunk_size)
  for (size_t i = second_write_offset; i < second_write_offset + stripe_unit; i++) {
    expected_data[i] = 'B';
  }
  
  verify_object(obj_name, expected_data, 0, final_size);
  
  // Step 4: Fail shard 1 (which received the write) and verify object can still be read
  // For optimized EC, shard 1 is a data shard that received part of the write
  simulate_multiple_osd_failures({1});
  
  // Verify the object can still be read correctly via EC reconstruction
  verify_object(obj_name, expected_data, 0, final_size);
  
  // Clean up
  auto* primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: MultiZoneWriteThenRead
// ---------------------------------------------------------------------------

/**
 * MultiZoneWriteThenRead - test write then read with multiple zones.
 *
 * This test verifies that EC pools configured with multiple zones (num_zones > 0)
 * can successfully write and read data. The test:
 * 1. Skips non-EC backends and EC backends without zones
 * 2. Writes data to an object
 * 3. Reads the data back
 * 4. Verifies data integrity
 *
 * With zones enabled, the pool size is num_zones * (k+m), so there are more
 * shards distributed across multiple failure domains.
 */
TEST_P(TestBackendBasics, MultiZoneWriteThenRead) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "MultiZoneWriteThenRead test only applies to EC backends";
  }

  // Skip test if only a single zone is configured, mirroring the
  // MultiZoneFailover guard below.
  if (backend_config.num_zones <= 1) {
    GTEST_SKIP() << "MultiZoneWriteThenRead test requires num_zones > 1";
  }

  // Independent regression canary for the guard-inversion bug this test
  // once had (a "num_zones == 0" guard that never fired): kept separate
  // from the skip check above on purpose, so that if the skip guard's
  // condition ever regresses without this line being touched too, the
  // suite-wide assertion in MultiZoneGuardCheckEnvironment::TearDown()
  // still catches it.
  if (backend_config.num_zones <= 1) {
    g_multizone_wrongly_ran++;
  }

  std::string test_data(param.size, param.fill);
  std::string obj_name = "test_multizone_" + backend_config.label + "_" + param.label;

  // Execute create+write operation and verify
  create_and_write_verify(obj_name, test_data);

  // Verify messages were sent to shards across zones
  auto* primary_listener = get_primary_listener();
  ASSERT_TRUE(primary_listener != nullptr) << "Primary listener should exist";
  ASSERT_GT(primary_listener->sent_messages.size(), 0u)
    << "Should send messages to shards across zones";

  // Verify EC write messages were sent
  int write_messages_sent = 0;
  for (auto msg : primary_listener->sent_messages) {
    if (msg->get_type() == MSG_OSD_EC_WRITE) {
      write_messages_sent++;
    }
  }
  ASSERT_GT(write_messages_sent, 0) << "Should send EC write messages to multiple zones";

  // With zones, we expect messages to be sent to num_zones * (k+m) shards
  // However, the actual number of messages may vary based on the write pattern
  // and optimization flags, so we just verify that messages were sent

  // Clear sent messages before read to distinguish read messages
  primary_listener->sent_messages.clear();
  primary_listener->sent_messages_with_dest.clear();

  // Verify object can be read back correctly across zones
  verify_object(obj_name);

  // Verify read messages were sent to shards across zones
  primary_listener = get_primary_listener();
  ASSERT_TRUE(primary_listener != nullptr) << "Primary listener should exist";
  ASSERT_GT(primary_listener->sent_messages.size(), 0u)
    << "Should send read messages to EC shards across zones";

  // All events should be processed by now
  ASSERT_FALSE(event_loop->has_events()) << "Event loop should be idle after read";

  primary_listener = get_primary_listener();
  if (primary_listener) {
    primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: MultiZoneFailover
// ---------------------------------------------------------------------------

/**
 * MultiZoneFailover - test write, fail first half of OSDs, then degraded read.
 *
 * This test verifies that EC pools with multiple zones can handle zone failures
 * and perform degraded reads with EC reconstruction. The test:
 * 1. Requires num_zones > 1 (multiple zones)
 * 2. Writes data to an object
 * 3. Fails the first half of the OSDs (simulating a zone failure)
 * 4. Performs a degraded read and verifies data integrity via EC reconstruction
 *
 * With 2 zones and k=4, m=2, we have 12 total shards (2 zones × 6 shards).
 * Failing the first 6 OSDs (one complete zone) should still allow reads
 * because we have k=4 data chunks and m=2 coding chunks, and the remaining
 * 6 shards provide sufficient redundancy.
 */
TEST_P(TestBackendBasics, MultiZoneFailover) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;

  // Skip test for non-EC backends
  if (backend_config.pool_type != EC) {
    GTEST_SKIP() << "MultiZoneFailover test only applies to EC backends";
  }

  // Skip test if zones are not configured or only one zone
  if (backend_config.num_zones <= 1) {
    GTEST_SKIP() << "MultiZoneFailover test requires num_zones > 1";
  }

  std::string test_data(param.size, param.fill);
  std::string obj_name = "test_zone_failover_" + backend_config.label + "_" + param.label;

  // Write data before failure and verify
  create_and_write_verify(obj_name, test_data);

  // Calculate how many OSDs to fail (first half)
  int total_osds = backend_config.num_zones * (k + m);
  int osds_to_fail = total_osds / 2;

  // Build list of OSDs to fail (first half)
  std::set<int> failed_osds;
  for (int i = 0; i < osds_to_fail; i++) {
    failed_osds.insert(i);
  }

  // Simulate failure of first half of OSDs
  simulate_multiple_osd_failures(failed_osds);

  // Verify the primary has changed (OSD 0 was in the first half)
  auto* new_primary_listener = get_primary_listener();
  ASSERT_TRUE(new_primary_listener != nullptr) << "Should have a primary after failover";

  // The new primary should not be one of the failed OSDs
  ASSERT_FALSE(failed_osds.contains(new_primary_listener->whoami_shard().osd));

  // Perform degraded read after failover and verify data integrity
  verify_object(obj_name);

  // Verify OSDMap epoch incremented
  EXPECT_GT(new_primary_listener->osdmap->get_epoch(), 1)
    << "OSDMap epoch should have incremented after failover";

  // Clean up
  if (new_primary_listener) {
    new_primary_listener->sent_messages.clear();
  }
}

// ---------------------------------------------------------------------------
// TestBackendBasics: shrinking objects written before EC optimizations
// ---------------------------------------------------------------------------

namespace {

uint64_t shard_size_on_disk(PGBackendTestFixture& f, TestPG* pg,
                            const hobject_t& hoid, int shard)
{
  ghobject_t ghoid(hoid, ghobject_t::NO_GEN, shard_id_t(shard));
  struct stat st;
  int r = f.get_osd_fixture(pg->pg_whoami.osd)->store->stat(pg->ch, ghoid, &st);
  EXPECT_EQ(0, r) << "failed to stat shard " << shard;
  return r == 0 ? st.st_size : 0;
}

}  // namespace

// Without EC optimizations, every shard is padded to the stripe.
TEST_P(TestBackendBasics, LegacyShardsArePadded) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;
  if (backend_config.pool_type != EC ||
      (pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) ||
      param.label != "4k") {
    GTEST_SKIP() << "only applies to legacy EC pools";
  }

  std::string obj_name = "test_legacy_padded_" + backend_config.label;
  const uint64_t stripe_width = k * stripe_unit;
  const uint64_t size = 4 * stripe_width + stripe_unit;
  ASSERT_EQ(0, create_and_write(obj_name, std::string(size, 'X')));

  hobject_t hoid = make_test_object(obj_name);
  for (int shard = 0; shard < get_instance_count(); shard++) {
    EXPECT_EQ(5 * stripe_unit,
              shard_size_on_disk(*this, get_test_pg_by_shard(shard), hoid, shard))
      << "shard " << shard;
  }
}

// Lay out an object as a pool without EC optimizations would: every shard
// zero-padded to the stripe, with a hinfo attr.
static void make_legacy_layout(PGBackendTestFixture& f,
                               const hobject_t& hoid,
                               int k, int m,
                               uint64_t legacy_shard_size)
{
  for (int shard = 0; shard < f.get_instance_count(); shard++) {
    TestPG* pg = f.get_test_pg_by_shard(shard);
    ghobject_t ghoid(hoid, ghobject_t::NO_GEN, shard_id_t(shard));
    uint64_t size = shard_size_on_disk(f, pg, hoid, shard);
    ObjectStore::Transaction t;
    if (size < legacy_shard_size) {
      bufferlist zeros;
      zeros.append_zero(legacy_shard_size - size);
      t.write(pg->ch->cid, ghoid, size, zeros.length(), zeros);
    }
    ECLegacy::ECUtilL::HashInfo hinfo(k + m);
    hinfo.set_total_chunk_size_clear_hash(legacy_shard_size);
    bufferlist hbl;
    encode(hinfo, hbl);
    t.setattr(pg->ch->cid, ghoid, ECUtil::get_hinfo_key(), hbl);
    ASSERT_EQ(0, f.get_osd_fixture(pg->pg_whoami.osd)->store->queue_transaction(
      pg->ch, std::move(t)));
  }
}

// Truncating a legacy object to a stripe boundary, like a discard at the end
// of an RBD object, must trim the padding on every shard.
TEST_P(TestBackendBasics, TruncateLegacyObject) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;
  if (backend_config.pool_type != EC ||
      !(pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) ||
      param.label != "4k") {
    GTEST_SKIP() << "only applies to optimized EC pools";
  }

  std::string obj_name = "test_truncate_legacy_" + backend_config.label;
  const uint64_t stripe_width = k * stripe_unit;
  const uint64_t old_size = 4 * stripe_width + stripe_unit;
  const uint64_t new_size = 4 * stripe_width;
  std::string data(old_size, 'X');
  ASSERT_EQ(0, create_and_write(obj_name, data));

  hobject_t hoid = make_test_object(obj_name);
  ASSERT_NO_FATAL_FAILURE(make_legacy_layout(*this, hoid, k, m, 5 * stripe_unit));
  ASSERT_FALSE(scrub_object(obj_name)) << "scrub should accept the legacy layout";

  ASSERT_EQ(0, truncate_and_write(obj_name, old_size, new_size, {}));

  const ECUtil::stripe_info_t sinfo(k, m, stripe_width,
                                    osdmap->get_pg_pool(pool_id));
  for (int shard = 0; shard < get_instance_count(); shard++) {
    EXPECT_EQ(sinfo.object_size_to_shard_size(new_size, shard_id_t(shard)),
              shard_size_on_disk(*this, get_test_pg_by_shard(shard), hoid, shard))
      << "shard " << shard;
  }
  EXPECT_FALSE(scrub_object(obj_name));
  verify_object(obj_name, data.substr(0, new_size), 0, new_size);
}

// With chunks larger than a page, shard 0 and the parity shards are padded
// too.
TEST_P(TestBackendBasics, TruncateLegacyObjectPartialChunk) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;
  if (backend_config.pool_type != EC ||
      !(pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) ||
      param.label != "4k" || stripe_unit == EC_ALIGN_SIZE) {
    GTEST_SKIP() << "only applies to optimized EC pools with chunks larger than a page";
  }

  std::string obj_name = "test_truncate_legacy_partial_" + backend_config.label;
  const uint64_t stripe_width = k * stripe_unit;
  const uint64_t old_size = 4 * stripe_width + EC_ALIGN_SIZE;
  const uint64_t new_size = 4 * stripe_width;
  std::string data(old_size, 'X');
  ASSERT_EQ(0, create_and_write(obj_name, data));

  hobject_t hoid = make_test_object(obj_name);
  ASSERT_NO_FATAL_FAILURE(make_legacy_layout(*this, hoid, k, m, 5 * stripe_unit));

  ASSERT_EQ(0, truncate_and_write(obj_name, old_size, new_size, {}));

  const ECUtil::stripe_info_t sinfo(k, m, stripe_width,
                                    osdmap->get_pg_pool(pool_id));
  for (int shard = 0; shard < get_instance_count(); shard++) {
    EXPECT_EQ(sinfo.object_size_to_shard_size(new_size, shard_id_t(shard)),
              shard_size_on_disk(*this, get_test_pg_by_shard(shard), hoid, shard))
      << "shard " << shard;
  }
  EXPECT_FALSE(scrub_object(obj_name));
  verify_object(obj_name, data.substr(0, new_size), 0, new_size);
}

// Truncating into the middle of a stripe, like a write-zeroes at the end of
// an RBD object, must also trim shards whose expected size does not shrink.
TEST_P(TestBackendBasics, TruncateLegacyObjectUnaligned) {
  const auto& param = GetParam().write_read;
  const auto& backend_config = GetParam().backend;
  if (backend_config.pool_type != EC ||
      !(pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) ||
      param.label != "4k" || k < 4) {
    GTEST_SKIP() << "only applies to optimized EC pools with k >= 4";
  }

  std::string obj_name = "test_truncate_legacy_unaligned_" + backend_config.label;
  const uint64_t stripe_width = k * stripe_unit;
  const uint64_t old_size = 5 * stripe_width + stripe_unit;
  const uint64_t new_size = 4 * stripe_width + 3 * stripe_unit;
  std::string data(old_size, 'X');
  ASSERT_EQ(0, create_and_write(obj_name, data));

  hobject_t hoid = make_test_object(obj_name);
  ASSERT_NO_FATAL_FAILURE(make_legacy_layout(*this, hoid, k, m, 6 * stripe_unit));
  ASSERT_FALSE(scrub_object(obj_name)) << "scrub should accept the legacy layout";

  ASSERT_EQ(0, truncate_and_write(obj_name, old_size, new_size, {}));

  const ECUtil::stripe_info_t sinfo(k, m, stripe_width,
                                    osdmap->get_pg_pool(pool_id));
  for (int shard = 0; shard < get_instance_count(); shard++) {
    EXPECT_EQ(sinfo.object_size_to_shard_size(new_size, shard_id_t(shard)),
              shard_size_on_disk(*this, get_test_pg_by_shard(shard), hoid, shard))
      << "shard " << shard;
  }
  EXPECT_FALSE(scrub_object(obj_name));
  verify_object(obj_name, data.substr(0, new_size), 0, new_size);
}

// ---------------------------------------------------------------------------
// Backend configurations and size parameters
// ---------------------------------------------------------------------------
//
// NOTE: there used to be MultiZoneWriteThenRead and MultiZoneFailover tests
// here. Every kBackendConfigs entry below has num_zones == 1, so both were
// dead weight: MultiZoneFailover's num_zones > 1 guard meant it never ran,
// and MultiZoneWriteThenRead's num_zones == 0 guard meant it always ran but
// was never actually exercising a multi-zone configuration (identical to
// WriteThenRead). Real multi-zone coverage belongs with the PR that
// implements multi-zone EC support.

namespace {

const std::vector<BackendConfig> kBackendConfigs = {
  {PGBackendTestFixture::REPLICATED, "", "", 0, 4096, 4, 2, 0, "Replicated"},
#ifdef WITH_EC_ISA_PLUGIN
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_ISA_Opt_k4m2_su4k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_ISA_Opt_k4m2_su8k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_ISA_Opt_k4m2_su16k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_ISA_Opt_k2m1_su4k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_ISA_Opt_k8m3_su4k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES, 4096,  4, 2, 1, "EC_ISA_NonOpt_k4m2_su4k"},
  // Test configuration with num_zones set to 2 (size will be 2 * (4+2) = 12)
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 2, "EC_ISA_Opt_k4m2_zones2"},
#endif
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su4k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su8k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_Jerasure_Opt_k4m2_su16k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_Jerasure_Opt_k2m1_su4k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_Jerasure_Opt_k8m3_su4k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES, 4096,  4, 2, 1, "EC_Jerasure_NonOpt_k4m2_su4k"},
};

const std::vector<WriteReadParam> kSizeParams = {
  {4  * 1024,       'A', "4k"},
  {8  * 1024,       'B', "8k"},
  {12 * 1024,       'C', "12k"},
  {12 * 1024 + 512, 'D', "12_5k"},
  {16 * 1024,       'E', "16k"},
  {31 * 1024 + 512, 'F', "31_5k"},
  {32 * 1024,       'G', "32k"},
  {32 * 1024 + 512, 'H', "32_5k"},
};

/**
 * Build the cross-product of kBackendConfigs × kSizeParams.
 */
std::vector<BackendWriteReadParam> make_cross_product() {
  std::vector<BackendWriteReadParam> result;
  result.reserve(kBackendConfigs.size() * kSizeParams.size());
  for (const auto& backend : kBackendConfigs) {
    for (const auto& size : kSizeParams) {
      result.push_back({backend, size});
    }
  }
  return result;
}

}  // namespace

// ---------------------------------------------------------------------------
// Instantiate TestBackendBasics with the full cross-product
// ---------------------------------------------------------------------------

INSTANTIATE_TEST_SUITE_P(
  BackendSizes,
  TestBackendBasics,
  ::testing::ValuesIn(make_cross_product()),
  [](const ::testing::TestParamInfo<BackendWriteReadParam>& info) {
    return info.param.backend.label + "_" + info.param.write_read.label;
  }
);

// ---------------------------------------------------------------------------
// TestECFailover fixture and tests
// ---------------------------------------------------------------------------

/**
 * TestECFailover - tests OSDMap updates and primary failover, parameterized
 * over all EC backend configurations.
 *
 * Failover is an EC-specific concept (shard-based primary election), so only
 * EC configs are included.  The fixture reads k/m/stripe_unit/plugin/technique
 * from the BackendConfig parameter so that every EC variant is exercised.
 */
class TestECFailover : public PGBackendTestFixture,
                       public ::testing::WithParamInterface<BackendConfig> {
public:
  TestECFailover() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    const auto& config = GetParam();
    k = config.k;
    m = config.m;
    stripe_unit = config.stripe_unit;
    ec_plugin = config.ec_plugin;
    ec_technique = config.ec_technique;
    pool_flags = config.pool_flags;
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }

  void simulate_osd_failure(int failed_osd, int new_primary_instance)
  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);

    // Build new acting set with the failed OSD replaced by CRUSH_ITEM_NONE
    std::vector<int> new_acting;
    for (int i = 0; i < k+m; i++) {
      new_acting.push_back((i == failed_osd) ? CRUSH_ITEM_NONE : i);
    }
    
    // Get the pool to use pgtemp_primaryfirst transformation
    const pg_pool_t* pool = new_osdmap->get_pg_pool(pgid.pool());
    ceph_assert(pool != nullptr);
    
    // For EC pools with optimizations, pgtemp_primaryfirst reorders the acting set
    // to put primary-eligible shards first. We need to apply this transformation
    // before setting pg_temp so that the OSDMap will correctly identify the primary.
    std::vector<int> transformed_acting = new_osdmap->pgtemp_primaryfirst(*pool, new_acting);
    
    // Use OSDMap::Incremental to set pg_temp with the transformed acting set
    OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
    inc.fsid = new_osdmap->get_fsid();
    ceph_assert(new_osdmap->is_up(failed_osd));
    inc.new_state[failed_osd] = CEPH_OSD_UP;  // toggles UP: marks it down
    
    // Convert to mempool vector for pg_temp
    mempool::osdmap::vector<int> pg_temp_vec(transformed_acting.begin(), transformed_acting.end());
    inc.new_pg_temp[pgid] = pg_temp_vec;

    new_osdmap->apply_incremental(inc);
    
    // Finalize the CRUSH map to ensure working_size is calculated
    new_osdmap->crush->finalize();

    remove_shard_from_all_listeners(pg_shard_t(failed_osd, shard_id_t(failed_osd)));

    // update_osdmap will query the OSDMap to determine the primary
    update_osdmap(new_osdmap);
  }
};

TEST_P(TestECFailover, BasicOSDMapUpdate) {
  const std::string obj_name = "test_failover_object";
  const std::string test_data = "Initial data before OSDMap change";

  // Write and verify initial data
  create_and_write_verify(obj_name, test_data);

  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  new_osdmap->inc_epoch();

  update_osdmap(new_osdmap);

  EXPECT_EQ(osdmap, new_osdmap) << "OSDMap should be updated";
  auto* primary_listener = get_primary_listener();
  ASSERT_TRUE(primary_listener != nullptr) << "Primary listener should exist";
  EXPECT_EQ(primary_listener->osdmap, new_osdmap) << "Listener OSDMap should be updated";

  // Verify data can still be read after OSDMap update
  verify_object(obj_name);
}

TEST_P(TestECFailover, PrimaryFailover) {
  const std::string obj_name = "test_primary_failover";
  const std::string test_data = "Data written before primary failover";

  // Write and verify initial data
  create_and_write_verify(obj_name, test_data);

  TestPG* test_pg_0 = get_test_pg_by_shard(0);
  TestPG* test_pg_k = get_test_pg_by_shard(k);
  ASSERT_TRUE(test_pg_0 != nullptr && test_pg_0->has_backend());
  ASSERT_TRUE(test_pg_k != nullptr && test_pg_k->has_backend());

  EXPECT_TRUE(test_pg_0->backend_listener->pgb_is_primary())
    << "Instance 0 should be primary before failover";
  EXPECT_FALSE(test_pg_k->backend_listener->pgb_is_primary())
    << "Instance " << k << " should not be primary before failover";

  // Determine expected new primary based on pool optimization
  // For optimized EC: shards 1 to k-1 are nonprimary, so new primary will be shard k
  // For non-optimized EC: any shard can be primary, so new primary will be shard 1
  const pg_pool_t& pool = get_pool();
  bool is_optimized = pool.has_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  int expected_new_primary = is_optimized ? k : 1;
  
  simulate_osd_failure(0, expected_new_primary);

  // After failover, OSD 0 is no longer in the acting set, so we must use
  // get_first_test_pg_for_osd() to access it directly (bypassing the acting set)
  TestPG* test_pg_0_after = get_first_test_pg_for_osd(0);
  TestPG* test_pg_new_primary = get_primary_test_pg();
  ASSERT_TRUE(test_pg_0_after != nullptr);
  ASSERT_TRUE(test_pg_new_primary != nullptr && test_pg_new_primary->has_backend());

  // OSD 0's TestPG/backend are never torn down by simulate_osd_failure() --
  // only removed from the acting set -- so the backend still exists here;
  // verify it's no longer primary.
  ASSERT_TRUE(test_pg_0_after->has_backend());
  EXPECT_FALSE(test_pg_0_after->backend_listener->pgb_is_primary())
    << "Instance 0 should not be primary after failover";
  EXPECT_TRUE(test_pg_new_primary->backend_listener->pgb_is_primary())
    << "Instance " << expected_new_primary << " should be primary after failover";

  // Verify the query functions return the correct primary
  auto* new_primary_listener = get_primary_listener();
  auto* new_primary_backend = get_primary_backend();
  EXPECT_EQ(new_primary_listener, test_pg_new_primary->backend_listener.get())
    << "get_primary_listener() should return the new primary";
  EXPECT_EQ(new_primary_backend, test_pg_new_primary->backend.get())
    << "get_primary_backend() should return the new primary";

  // Verify degraded read works after failover with EC reconstruction
  verify_object(obj_name);

  EXPECT_TRUE(new_primary_listener != nullptr) << "Primary listener should exist after failover";
  EXPECT_GT(new_primary_listener->osdmap->get_epoch(), 1)
    << "OSDMap epoch should have incremented after failover";
}

// ---------------------------------------------------------------------------
// Instantiate TestECFailover with EC-only backend configurations
// ---------------------------------------------------------------------------

namespace {

std::vector<BackendConfig> make_ec_configs() {
  std::vector<BackendConfig> ec_configs;
  for (const auto& cfg : kBackendConfigs) {
    if (cfg.pool_type == PGBackendTestFixture::EC) {
      ec_configs.push_back(cfg);
    }
  }
  return ec_configs;
}

}  // namespace

INSTANTIATE_TEST_SUITE_P(
  ECBackends,
  TestECFailover,
  ::testing::ValuesIn(make_ec_configs()),
  [](const ::testing::TestParamInfo<BackendConfig>& info) {
    return info.param.label;
  }
);

// ---------------------------------------------------------------------------
// TestECReadOrder: a partial write reads while an earlier write of the object
// is still on its way to the shards (k=4, m=2)
// ---------------------------------------------------------------------------

class TestECReadOrder : public PGBackendTestFixture {
public:
  TestECReadOrder() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    ec_plugin = "jerasure";
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }
};

// One shard is down, so a partial write has to rebuild data from the others.
// They get its reads before an earlier write of the object. That must be so for
// the primary's own shard too, also if the messages of the primary to itself
// are slow: the primary does its own part of a write without a message.
TEST_F(TestECReadOrder, EarlierWriteOvertakesMessagesToSelf) {
  const std::string obj = "order";
  const std::string other = "other";
  std::string data;
  for (int shard = 0; shard < k; shard++) {
    data += std::string(stripe_unit, 'A' + shard);
  }
  const uint64_t size = data.size();
  ASSERT_EQ(0, create_and_write(obj, data));
  ASSERT_EQ(0, create_and_write(other, data));

  simulate_multiple_osd_failures({1});
  ASSERT_EQ(get_primary_listener()->whoami_shard().osd, 0);
  // This leaves shard 0 and the parity of the object in the extent cache, so
  // that the same write below has nothing to read.
  ASSERT_EQ(0, write(obj, 0, std::string(stripe_unit, 'P'), size));

  // The write of the other object waits for the old parity on shard 5, and the
  // first write of the object waits behind it. The second one needs shards 1
  // and 3. Shard 1 is down, so it reads shards 0, 2, 3 and 4. All but shard 0,
  // the primary's own, answer.
  event_loop->suspend_to_osd(5);
  event_loop->suspend_from_to_osd(0, 0);
  write(other, 2 * stripe_unit, std::string(stripe_unit, 'X'), size, false);
  write(obj, 0, std::string(stripe_unit, 'W'), size, false);
  write(obj, 2 * stripe_unit + 1024, std::string(512, 'Y'), size, false);
  event_loop->run_until_idle();
  ASSERT_EQ(event_loop->get_suspended_event_count(5), 1u);
  ASSERT_EQ(event_loop->get_suspended_event_count(0), 1u);

  // Now the first two writes go out: they change shards 0, 2, 4 and 5.
  event_loop->unsuspend_to_osd(5);
  event_loop->run_until_idle();
  ASSERT_EQ(event_loop->get_suspended_event_count(0), 1u);
  bufferlist shard_0;
  ASSERT_EQ(get_osd_fixture(0)->store->read(
              get_test_pg(0, 0)->ch,
              ghobject_t(make_test_object(obj), ghobject_t::NO_GEN, shard_id_t(0)),
              0, stripe_unit, shard_0),
            int(stripe_unit));
  ASSERT_EQ(shard_0.to_str(), std::string(stripe_unit, 'W'));

  event_loop->unsuspend_from_to_osd(0, 0);
  event_loop->run_until_idle();

  data.replace(0, stripe_unit, stripe_unit, 'W');
  data.replace(2 * stripe_unit + 1024, 512, 512, 'Y');
  verify_object(obj, data, 0, size);
  verify_object(other);
}

// ---------------------------------------------------------------------------
// TestECStretchBackend: two-zone EC pool (k=4, m=2, 12 OSDs, abs shard == osd)
// ---------------------------------------------------------------------------

class TestECStretchBackend : public PGBackendTestFixture {
public:
  TestECStretchBackend() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    ec_plugin = "jerasure";
    num_zones = 2;
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }

  std::set<int> ec_read_destinations() {
    std::set<int> osds;
    for (auto& [osd, msg] : get_primary_listener()->sent_messages_with_dest) {
      if (msg->get_type() == MSG_OSD_EC_READ) {
        osds.insert(osd);
      }
    }
    return osds;
  }
};

// A fast read on a zone-0 primary with every local shard up must be served
// entirely from zone 0.
TEST_F(TestECStretchBackend, FastReadZone0PrimaryStaysLocal) {
  const std::string obj = "fast_read_zone0";
  const std::string data(4 * stripe_unit, 'A');
  create_and_write_verify(obj, data);
  get_primary_listener()->sent_messages_with_dest.clear();

  bufferlist out;
  ASSERT_GE(read_object(obj, 0, data.size(), out, data.size(), true), 0);
  ASSERT_EQ(out.to_str(), data);

  auto osds = ec_read_destinations();
  ASSERT_EQ(osds.size(), size_t(k + m));
  for (int osd : osds) {
    EXPECT_LT(osd, k + m) << "fast read went to remote-zone osd " << osd;
  }
}

// Direct (sync) reads on zone-1 data shards: full stripe and sub-chunk.
TEST_F(TestECStretchBackend, DirectReadZone1DataShards) {
  const std::string obj = "direct_read_zone1";
  std::string data;
  for (int rel = 0; rel < k; rel++) {
    data += std::string(stripe_unit, 'A' + rel);
  }
  create_and_write_verify(obj, data);
  hobject_t hoid = make_test_object(obj);

  for (int osd = k + m; osd < k + m + k; osd++) {
    const int rel = osd - (k + m);
    auto* ec_switch = dynamic_cast<ECSwitch*>(get_test_pg(osd, osd)->get_backend());
    ASSERT_NE(ec_switch, nullptr);

    bufferlist full;
    EXPECT_GE(ec_switch->objects_read_local(hoid, 0, get_stripe_width(),
                CEPH_OSD_RMW_FLAG_EC_DIRECT_READ, &full), 0);
    EXPECT_EQ(full.to_str(), std::string(stripe_unit, 'A' + rel)) << "osd " << osd;

    bufferlist part;
    EXPECT_GE(ec_switch->objects_read_local(hoid, rel * stripe_unit + 512, 512,
                CEPH_OSD_RMW_FLAG_EC_DIRECT_READ, &part), 0);
    EXPECT_EQ(part.to_str(), std::string(512, 'A' + rel)) << "osd " << osd;
  }
}

// EIO from a local shard when the local zone has exactly k shards: the
// retry must fetch that relative shard from its zone-1 copy.
TEST_F(TestECStretchBackend, SubReadErrorRetriesFromRemoteZone) {
  const std::string obj = "read_error_zone";
  const std::string data(4 * stripe_unit, 'A');
  create_and_write_verify(obj, data);
  simulate_multiple_osd_failures({2, 3});
  ASSERT_EQ(get_primary_listener()->whoami_shard().osd, 0);

  hobject_t hoid = make_test_object(obj);
  get_osd_fixture(1)->store->inject_read_error(
    ghobject_t(hoid, ghobject_t::NO_GEN, shard_id_t(1)), -EIO);
  get_primary_listener()->sent_messages_with_dest.clear();

  bufferlist out;
  ASSERT_GE(read_object(obj, 0, data.size(), out, data.size()), 0);
  ASSERT_EQ(out.to_str(), data);

  int reads_to_osd1 = 0;
  bool read_from_zone1 = false;
  for (auto& [osd, msg] : get_primary_listener()->sent_messages_with_dest) {
    if (msg->get_type() == MSG_OSD_EC_READ) {
      reads_to_osd1 += osd == 1;
      read_from_zone1 |= osd >= k + m;
    }
  }
  EXPECT_EQ(reads_to_osd1, 1);
  EXPECT_TRUE(read_from_zone1);
}

// Fast read on a zone-1 primary: the op completes after k replies while
// redundant reads to other zone-1 shards are still in flight.
TEST_F(TestECStretchBackend, FastReadZone1PrimaryWithReadsInFlight) {
  const std::string obj = "fast_read_zone1";
  const std::string data(4 * stripe_unit, 'A');
  create_and_write_verify(obj, data);
  simulate_multiple_osd_failures({0, 1, 2, 3, 4, 5});
  ASSERT_GE(int(get_primary_listener()->whoami_shard().shard), k + m);

  bufferlist out;
  ASSERT_GE(read_object(obj, 0, data.size(), out, data.size(), true), 0);
  ASSERT_EQ(out.to_str(), data);
}

// ---------------------------------------------------------------------------
// TestECReadPastEnd: osd_ec_partial_reads=false must not round reads past the
// end of the object (tracker 84502)
// ---------------------------------------------------------------------------

/*
 * A copy_from of a large object writes all but the last part to a temp object,
 * in transactions without a log entry. The last transaction renames that to
 * the target.
 */
class TestECTempObject : public PGBackendTestFixture {
public:
  TestECTempObject() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    k = 2;
    m = 1;
    stripe_unit = 16384;
    ec_plugin = "jerasure";
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }

  static hobject_t temp_for(const hobject_t& target) {
    return target.make_temp_hobject("temp_copyfrom_" + target.oid.name);
  }

  void write_temp(const hobject_t& temp, const std::string& data) {
    const int r = run_primary_op([&](std::shared_ptr<int> result) {
      auto t = std::make_unique<PGTransaction>();
      t->obc_map[temp] = make_object_context(temp, true);
      t->create(temp);
      bufferlist bl;
      bl.append(data);
      t->write(temp, 0, bl.length(), bl);
      do_transaction(temp, std::move(t), object_stat_sum_t(), eversion_t(), {},
                     [result](int r) { *result = r; });
    });
    ASSERT_EQ(r, 0);
  }

  // Rename temp, which has temp_data, to the new object obj_name, and add
  // tail. With remove, delete the object again in the same transaction.
  void finish_copy(const std::string& obj_name, const hobject_t& temp,
                   const std::string& temp_data, const std::string& tail,
                   bool remove) {
    const hobject_t target = make_test_object(obj_name);
    const eversion_t version = get_next_version();
    const int r = run_primary_op([&](std::shared_ptr<int> result) {
      auto t = std::make_unique<PGTransaction>();
      ObjectContextRef obc = get_object_context(target, true);
      t->obc_map[target] = obc;
      bufferlist bl;
      bl.append(tail);
      t->write(temp, temp_data.size(), bl.length(), bl);
      t->rename(target, temp);
      if (remove) {
        t->remove(target);
      } else {
        obc->obs.exists = true;
        obc->obs.oi.version = version;
        obc->obs.oi.size = temp_data.size() + tail.size();
        bufferlist oi_bl, ss_bl;
        obc->obs.oi.encode(
          oi_bl, osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
        t->setattr(target, OI_ATTR, oi_bl);
        encode(SnapSet(), ss_bl);
        t->setattr(target, SS_ATTR, ss_bl);
      }

      pg_log_entry_t entry;
      entry.mark_unrollbackable();
      entry.op = remove ? pg_log_entry_t::DELETE : pg_log_entry_t::MODIFY;
      entry.soid = target;
      entry.version = version;
      do_transaction(target, std::move(t), object_stat_sum_t(), version,
                     {entry}, [result](int r) { *result = r; });
    });
    ASSERT_EQ(r, 0);
    if (!remove) {
      record_truncate_and_write(
        obj_name, std::nullopt, {{0, temp_data + tail}}, version);
    }
  }

  // No shard has the temp object, or would remove it in the next interval.
  void check_temp_is_gone(const hobject_t& temp) {
    for_each_test_pg([&](int osd, TestPG* test_pg) {
      const ghobject_t goid(
        temp, ghobject_t::NO_GEN, test_pg->pg_whoami.shard);
      EXPECT_FALSE(get_osd_fixture(osd)->store->exists(test_pg->ch, goid))
        << "osd." << osd;
      ObjectStore::Transaction t;
      test_pg->get_backend()->on_change_cleanup(&t);
      EXPECT_TRUE(t.empty()) << "osd." << osd;
    });
  }
};

TEST_F(TestECTempObject, Rename) {
  const std::string obj = "target";
  const hobject_t temp = temp_for(make_test_object(obj));
  const std::string data(4 * stripe_unit, 'a');
  const std::string tail(1000, 'b');
  ASSERT_NO_FATAL_FAILURE(write_temp(temp, data));
  ASSERT_NO_FATAL_FAILURE(finish_copy(obj, temp, data, tail, false));
  verify_object(obj);
  check_temp_is_gone(temp);
}

// A backfill target that has not got to the target object gets the writes to
// the temp object, but not the rename. It has to remove its copy.
TEST_F(TestECTempObject, RenameNotSentToBackfillTarget) {
  const std::string obj = "target";
  const hobject_t target = make_test_object(obj);
  const hobject_t temp = temp_for(target);
  const std::string data(4 * stripe_unit, 'a');
  const std::string tail(1000, 'b');
  const pg_shard_t backfill(2, shard_id_t(2));
  auto has_object = [&](int osd, TestPG* test_pg, const hobject_t& hoid) {
    return get_osd_fixture(osd)->store->exists(
      test_pg->ch,
      ghobject_t(hoid, ghobject_t::NO_GEN, test_pg->pg_whoami.shard));
  };

  get_primary_listener()->last_backfill[backfill] = hobject_t();
  ASSERT_NO_FATAL_FAILURE(write_temp(temp, data));
  for_each_test_pg([&](int osd, TestPG* test_pg) {
    EXPECT_TRUE(has_object(osd, test_pg, temp)) << "osd." << osd;
  });

  ASSERT_NO_FATAL_FAILURE(finish_copy(obj, temp, data, tail, false));
  for_each_test_pg([&](int osd, TestPG* test_pg) {
    EXPECT_EQ(has_object(osd, test_pg, target), osd != backfill.osd)
      << "osd." << osd;
  });
  check_temp_is_gone(temp);

  // The fixture scrubs what is left, and one shard does not have the object.
  for_each_test_pg([&](int osd, TestPG* test_pg) {
    if (osd != backfill.osd) {
      ObjectStore::Transaction t;
      t.remove(test_pg->coll, ghobject_t(
        target, ghobject_t::NO_GEN, test_pg->pg_whoami.shard));
      EXPECT_EQ(get_osd_fixture(osd)->store->queue_transaction(
        test_pg->ch, std::move(t)), 0);
    }
  });
}

// All that is left in the transaction is the removal of the temp object, of
// which it has no object context.
TEST_F(TestECTempObject, RenameAndRemove) {
  const std::string obj = "target";
  const hobject_t temp = temp_for(make_test_object(obj));
  const std::string data(4 * stripe_unit, 'a');
  const std::string tail(1000, 'b');
  ASSERT_NO_FATAL_FAILURE(write_temp(temp, data));
  ASSERT_NO_FATAL_FAILURE(finish_copy(obj, temp, data, tail, true));
  check_temp_is_gone(temp);
}

// The first write of an interval with a log entry goes to all shards, also if
// a write to a temp object came before it.
TEST_F(TestECTempObject, FirstLoggedWriteOfInterval) {
  const std::string obj = "obj";
  const std::string data(2 * stripe_unit, 'a');
  create_and_write_verify(obj, data);
  get_primary_backend()->on_change();

  ASSERT_NO_FATAL_FAILURE(
    write_temp(temp_for(make_test_object("other")), data));
  // The data is only in shard 0.
  ASSERT_EQ(write(obj, 0, std::string(4096, 'b'), data.size()), 0);
  const eversion_t first = read_shard_object_info(obj, 0).version;
  for (int shard = 0; shard < k + m; shard++) {
    EXPECT_EQ(read_shard_object_info(obj, shard).version, first)
      << "shard " << shard;
  }

  // A later one like it leaves out shard 1.
  ASSERT_EQ(write(obj, 0, std::string(4096, 'c'), data.size()), 0);
  EXPECT_LT(first, read_shard_object_info(obj, 0).version);
  EXPECT_EQ(read_shard_object_info(obj, 1).version, first);
}

/*
 * k=2 m=1 with a 16 KiB chunk. A 9306-byte object ends in chunk 0, short of
 * its last page. Rounded to a whole stripe, a read asked the pipeline for
 * more than the shards hold, and the OSD aborted.
 */
class TestECReadPastEnd : public PGBackendTestFixture {
public:
  TestECReadPastEnd() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    k = 2;
    m = 1;
    stripe_unit = 16384;
    ec_plugin = "jerasure";
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }

  static std::string make_data(size_t size) {
    std::string data(size, '\0');
    for (size_t i = 0; i < size; i++) {
      data[i] = 'a' + (i * 7 + i / 4096) % 26;
    }
    return data;
  }

  // read off~len of an object of data.size() bytes, clamped to the object
  // size first, as the OSD's do_read() does
  void check_read(const std::string& obj, const std::string& data,
                  uint64_t off, uint64_t len) {
    if (off >= data.size()) {
      return;  // the OSD returns nothing without reading
    }
    len = std::min<uint64_t>(len, data.size() - off);
    bufferlist out;
    ASSERT_GE(read_object(obj, off, len, out, data.size()), 0)
      << obj << " " << off << "~" << len;
    ASSERT_EQ(out.length(), len) << obj << " " << off << "~" << len;
    ASSERT_EQ(out.to_str(), data.substr(off, len))
      << obj << " " << off << "~" << len;
  }

  void check_reads(const std::string& obj, const std::string& data) {
    ASSERT_NO_FATAL_FAILURE(check_read(obj, data, 0, 1));
    ASSERT_NO_FATAL_FAILURE(check_read(obj, data, 0, data.size()));
    ASSERT_NO_FATAL_FAILURE(check_read(obj, data, 4096, 4096));
    ASSERT_NO_FATAL_FAILURE(check_read(obj, data, data.size() - 1, 1));
  }
};

// Each test writes with the default and reads with osd_ec_partial_reads=false.

TEST_F(TestECReadPastEnd, PartialReadsOff) {
  // tails in chunk 0 that stop short of its last page, and, for comparison,
  // tails that reach it or chunk 1
  for (size_t size : {1ul, 4096ul, 9306ul, 12288ul, 12289ul, 16384ul,
                      20000ul, 32768ul + 9306ul}) {
    const std::string obj = "past_end_" + std::to_string(size);
    const std::string data = make_data(size);
    create_and_write_verify(obj, data);
    ScopedConfig no_partial("osd_ec_partial_reads", "false");
    ASSERT_NO_FATAL_FAILURE(check_reads(obj, data));
  }
}

TEST_F(TestECReadPastEnd, PartialReadsOffDegraded) {
  const std::vector<size_t> sizes = {9306, 12289, 32768 + 9306};
  std::vector<std::string> data;
  for (size_t size : sizes) {
    data.push_back(make_data(size));
    create_and_write_verify("degraded_" + std::to_string(size), data.back());
  }
  // shard 0 holds the data being read: it must be decoded from shards 1, 2
  simulate_multiple_osd_failures({0});
  ScopedConfig no_partial("osd_ec_partial_reads", "false");
  for (size_t i = 0; i < sizes.size(); i++) {
    ASSERT_NO_FATAL_FAILURE(
      check_reads("degraded_" + std::to_string(sizes[i]), data[i]));
  }
}

// The read pipeline itself stops a read at the end of the object, as a
// store read does: a caller that does not clamp gets the part the object
// holds, and nothing for an extent past its end.
class TestECReadPastEndUnclamped : public TestECReadPastEnd {
public:
  void check_unclamped_read(const std::string& obj, const std::string& data,
                            uint64_t off, uint64_t len) {
    const uint64_t expect =
      off < data.size() ? std::min<uint64_t>(len, data.size() - off) : 0;
    bufferlist out;
    ASSERT_EQ(read_object(obj, off, len, out, data.size()), (int)expect)
      << obj << " " << off << "~" << len;
    ASSERT_EQ(out.length(), expect) << obj << " " << off << "~" << len;
    if (expect) {
      ASSERT_EQ(out.to_str(), data.substr(off, expect))
        << obj << " " << off << "~" << len;
    }
  }

  void check_unclamped_reads(const std::string& obj, const std::string& data) {
    // to the end of the last stripe, as a read rounded to whole stripes
    const uint64_t stripe = k * stripe_unit;
    const uint64_t stripe_end = (data.size() + stripe - 1) / stripe * stripe;
    ASSERT_NO_FATAL_FAILURE(check_unclamped_read(obj, data, 0, stripe_end));
    ASSERT_NO_FATAL_FAILURE(
      check_unclamped_read(obj, data, data.size() - 1, 4096));
    // far past the end, and wholly past it
    ASSERT_NO_FATAL_FAILURE(
      check_unclamped_read(obj, data, 0, data.size() + 1024 * 1024));
    ASSERT_NO_FATAL_FAILURE(
      check_unclamped_read(obj, data, data.size(), 4096));
    ASSERT_NO_FATAL_FAILURE(
      check_unclamped_read(obj, data, stripe_end + 4096, 4096));
  }
};

TEST_F(TestECReadPastEndUnclamped, Healthy) {
  for (size_t size : {1ul, 9306ul, 12289ul, 16384ul, 32768ul + 9306ul}) {
    const std::string obj = "unclamped_" + std::to_string(size);
    const std::string data = make_data(size);
    create_and_write_verify(obj, data);
    ASSERT_NO_FATAL_FAILURE(check_unclamped_reads(obj, data));
  }
}

TEST_F(TestECReadPastEndUnclamped, Degraded) {
  const std::vector<size_t> sizes = {9306, 12289, 32768 + 9306};
  std::vector<std::string> data;
  for (size_t size : sizes) {
    data.push_back(make_data(size));
    create_and_write_verify("unclamped_degraded_" + std::to_string(size),
                            data.back());
  }
  // shard 0 holds the end of each object: it must be decoded from 1 and 2
  simulate_multiple_osd_failures({0});
  for (size_t i = 0; i < sizes.size(); i++) {
    ASSERT_NO_FATAL_FAILURE(
      check_unclamped_reads("unclamped_degraded_" + std::to_string(sizes[i]),
                            data[i]));
  }
}

// A caller that takes the object for larger than it is asks the shards for
// more than they have. It must get an error, and not abort the OSD.
TEST_F(TestECReadPastEnd, WrongObjectSize) {
  const std::string obj = "wrong_size";
  const std::string data = make_data(stripe_unit);  // only in chunk 0
  create_and_write_verify(obj, data);
  bufferlist out;
  ASSERT_EQ(read_object(obj, stripe_unit, 4096, out, 2 * stripe_unit), -EIO);
  ASSERT_NO_FATAL_FAILURE(check_reads(obj, data));
}

// The same if the shard has a part of it: the object ends in chunk 0.
TEST_F(TestECReadPastEnd, WrongObjectSizeShortShard) {
  const std::string obj = "wrong_size_short_shard";
  const std::string data = make_data(9306);
  create_and_write_verify(obj, data);
  bufferlist out;
  ASSERT_EQ(read_object(obj, 0, stripe_unit, out, 2 * stripe_unit), -EIO);
  ASSERT_NO_FATAL_FAILURE(check_reads(obj, data));
}

// ---------------------------------------------------------------------------
// TestECReadRetry: a read that is sent again after an error (k=4, m=2)
// ---------------------------------------------------------------------------

class TestECReadRetry : public PGBackendTestFixture {
public:
  TestECReadRetry() : PGBackendTestFixture(PGBackendTestFixture::EC) {
    ec_plugin = "jerasure";
  }

  void SetUp() override {
    PGBackendTestFixture::SetUp();
    initialize_scrub_infra();
  }

  // The other OSDs that the primary has sent messages of this type to
  std::multiset<int> destinations(int msg_type) {
    std::multiset<int> osds;
    const int primary = get_primary_listener()->whoami_shard().osd;
    for (auto& [osd, msg] : get_primary_listener()->sent_messages_with_dest) {
      if (osd != primary && msg->get_type() == msg_type) {
        osds.insert(osd);
      }
    }
    return osds;
  }
};

// One shard is down, and another one gives EIO for the read of a partial
// write. An earlier write of the same object goes to the shards between the
// first read and the second one. The data that is rebuilt must come from
// either before or after that write, not from a mix of both.
TEST_F(TestECReadRetry, WriteBetweenPartialWriteReadAndRetry) {
  const std::string obj = "retry";
  const std::string other = "other";
  std::string data;
  for (int shard = 0; shard < k; shard++) {
    data += std::string(stripe_unit, 'A' + shard);
  }
  const uint64_t size = data.size();
  ASSERT_EQ(0, create_and_write(obj, data));
  ASSERT_EQ(0, create_and_write(other, data));

  simulate_multiple_osd_failures({1});
  ASSERT_EQ(get_primary_listener()->whoami_shard().osd, 0);
  // This leaves shard 0 and the parity of the object in the extent cache, so
  // that the same write below has nothing to read.
  ASSERT_EQ(0, write(obj, 0, std::string(stripe_unit, 'P'), size));

  // The write of the other object waits for the old parity on shard 5, and the
  // first write of the object waits behind it. The second one needs shards 1
  // and 3. Shard 1 is down, so it reads shards 0, 2, 3 and 4. Shard 3 is slow.
  event_loop->suspend_to_osd(3);
  event_loop->suspend_to_osd(5);
  get_primary_listener()->sent_messages_with_dest.clear();
  write(other, 0, std::string(stripe_unit, 'X'), size, false);
  write(obj, 0, std::string(stripe_unit, 'W'), size, false);
  write(obj, 2 * stripe_unit + 1024, std::string(512, 'Y'), size, false);
  event_loop->run_until_idle();
  ASSERT_EQ(destinations(MSG_OSD_EC_READ), (std::multiset{2, 3, 4, 4, 5}));
  ASSERT_TRUE(destinations(MSG_OSD_EC_WRITE).empty());

  // Now the first two writes go out: they change shards 0, 4 and 5.
  event_loop->unsuspend_to_osd(5);
  event_loop->run_until_idle();
  ASSERT_EQ(destinations(MSG_OSD_EC_WRITE).count(5), 2u);

  // Shard 3 answers with an error. The others must all be read again.
  const ghobject_t on_shard_3(
    make_test_object(obj), ghobject_t::NO_GEN, shard_id_t(3));
  get_osd_fixture(3)->store->inject_read_error(on_shard_3, -EIO);
  get_primary_listener()->sent_messages_with_dest.clear();
  event_loop->unsuspend_to_osd(3);
  event_loop->run_until_idle();
  EXPECT_EQ(destinations(MSG_OSD_EC_READ), (std::multiset{2, 4, 5}));

  data.replace(0, stripe_unit, stripe_unit, 'W');
  data.replace(2 * stripe_unit + 1024, 512, 512, 'Y');
  verify_object(obj, data, 0, size);
  // Without shard 3, both parity shards are needed.
  get_osd_fixture(3)->store->inject_read_error(on_shard_3, -EIO);
  verify_object(obj, data, 0, size);
  verify_object(other);
}
