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

#include <gtest/gtest.h>
#include <gtest/gtest-spi.h>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <thread>
#include "test/osd/ECPeeringTestFixture.h"
#include "osd/osd_perf_counters.h"
#include "osd/PrimaryLogPG.h"
#include "messages/MOSDECSubOpRead.h"
#include "test/osd/TestCommon.h"

using namespace std;

namespace {

/* One step of an op on a single object: truncate to off, or write or zero
 * len bytes at off. Written data is chosen when the op is submitted.
 */
struct ObjOp {
  enum Type { TRUNCATE, WRITE, ZERO } type;
  uint64_t off;
  uint64_t len;
};

ObjOp Truncate(uint64_t size) { return {ObjOp::TRUNCATE, size, 0}; }
ObjOp Write(uint64_t off, uint64_t len) { return {ObjOp::WRITE, off, len}; }
ObjOp Zero(uint64_t off, uint64_t len) { return {ObjOp::ZERO, off, len}; }

/* An object created with size bytes of random data. The ops in committed
 * are then applied one at a time, each committing before the next. Each
 * entry of ops is one op under test; they are all in flight together.
 */
struct ObjectScenario {
  uint64_t size;
  std::vector<std::vector<ObjOp>> committed;
  std::vector<std::vector<ObjOp>> ops;
};

/* The objects of a case; their names start with the case's name. */
struct CaseObjects {
  std::string name;
  std::vector<ObjectScenario> objects;
};

}  // namespace

/**
 * ECTruncateTestBase - EC peering fixture configured from a BackendConfig,
 * with helpers that submit ops mixing truncates, writes and zeros while
 * keeping a model of the expected contents of each object, and that check
 * every shard of an object against its model.
 */
class ECTruncateTestBase : public ECPeeringTestFixture {
public:
  explicit ECTruncateTestBase(const BackendConfig& config) {
    k = config.k;
    m = config.m;
    stripe_unit = config.stripe_unit;
    ec_plugin = config.ec_plugin;
    ec_technique = config.ec_technique;
    pool_flags = config.pool_flags;
    num_zones = config.num_zones;
  }

protected:
  /* Read the head object of every shard directly from the store. */
  std::map<int, bufferlist> read_shards(const std::string& obj_name) {
    const hobject_t hoid = make_test_object(obj_name);
    std::map<int, bufferlist> shards;
    for (int shard = 0; shard < k + m; ++shard) {
      ghobject_t ghoid(hoid, ghobject_t::NO_GEN, shard_id_t(shard));
      TestPG* test_pg = find_test_pg_for_shard(shard);
      ceph_assert(test_pg);
      EXPECT_LE(0, get_osd_fixture(test_pg->pg_whoami.osd)->store->read(
        test_pg->ch, ghoid, 0, 0, shards[shard]))
        << "shard " << shard;
    }
    return shards;
  }

  ECUtil::stripe_info_t get_sinfo() {
    return ECUtil::stripe_info_t(ec_impl, &get_pool(), stripe_unit * k);
  }

  int get_shard(unsigned raw_shard) {
    return int(get_sinfo().get_shard(raw_shard_id_t(raw_shard)));
  }

  /* Queue ops, in order, as a single PGTransaction on an existing object on
   * the primary, and apply them to model, which must hold the contents of the
   * object once every op queued before is applied. The returned result is
   * set when the op completes.
   */
  std::shared_ptr<int> queue_ops(const std::string& obj_name,
                                 const std::vector<ObjOp>& ops,
                                 std::string& model) {
    const uint64_t pre_op_size = model.size();
    std::vector<std::pair<ObjOp, bufferlist>> steps;
    for (const auto& op : ops) {
      bufferlist bl;
      switch (op.type) {
      case ObjOp::TRUNCATE:
        model.resize(op.off, '\0');
        break;
      case ObjOp::WRITE:
        bl = create_random_buffer(op.len);
        if (model.size() < op.off + op.len) {
          model.resize(op.off + op.len, '\0');
        }
        model.replace(op.off, op.len, bl.c_str(), op.len);
        break;
      case ObjOp::ZERO:
        ceph_assert(op.off + op.len <= model.size());
        model.replace(op.off, op.len, op.len, '\0');
        break;
      }
      steps.emplace_back(op, bl);
    }

    const uint64_t new_size = model.size();
    std::shared_ptr<int> result;
    run_primary_op(
      [&](std::shared_ptr<int> r) {
        result = r;
        do_ops_impl(obj_name, steps, pre_op_size, new_size, r);
      }, false);
    ceph_assert(result);
    return result;
  }

  int submit_ops(const std::string& obj_name,
                 const std::vector<ObjOp>& ops,
                 std::string& model) {
    auto result = queue_ops(obj_name, ops, model);
    event_loop->run_until_idle();
    return *result;
  }

  void do_ops_impl(const std::string& obj_name,
                   const std::vector<std::pair<ObjOp, bufferlist>>& steps,
                   uint64_t pre_op_size,
                   uint64_t new_size,
                   std::shared_ptr<int> result) {
    hobject_t hoid = make_test_object(obj_name);
    PGTransactionUPtr pg_t = std::make_unique<PGTransaction>();

    ObjectContextRef obc = get_object_context(hoid, false);
    ceph_assert(obc);
    ceph_assert(obc->obs.oi.size == pre_op_size);
    pg_t->obc_map[hoid] = obc;
    TestPG* test_pg = get_test_pg();
    test_pg->outstanding_writes[hoid]++;

    for (const auto& [op, bl] : steps) {
      switch (op.type) {
      case ObjOp::TRUNCATE:
        pg_t->truncate(hoid, op.off);
        break;
      case ObjOp::WRITE: {
        bufferlist data = bl;
        pg_t->write(hoid, op.off, data.length(), data);
        break;
      }
      case ObjOp::ZERO:
        pg_t->zero(hoid, op.off, op.len);
        break;
      }
    }

    object_stat_sum_t delta_stats;
    delta_stats.num_bytes = int64_t(new_size) - int64_t(pre_op_size);

    eversion_t prior_version = obc->obs.oi.version;
    eversion_t at_version = get_next_version();

    object_info_t new_oi = obc->obs.oi;
    new_oi.version = at_version;
    new_oi.prior_version = prior_version;
    new_oi.size = new_size;
    {
      bufferlist oi_bl;
      new_oi.encode(oi_bl, osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
      pg_t->setattr(hoid, OI_ATTR, oi_bl);
    }
    obc->obs.oi = new_oi;

    std::vector<pg_log_entry_t> log_entries;
    pg_log_entry_t entry;
    entry.op = pg_log_entry_t::MODIFY;
    entry.soid = hoid;
    entry.version = at_version;
    entry.prior_version = prior_version;
    log_entries.push_back(entry);

    auto write_complete = make_write_completion(
      test_pg, hoid, result,
      [obc, prior_version, pre_op_size]() {
        obc->obs.oi.version = prior_version;
        obc->obs.oi.size = pre_op_size;
        obc->attr_cache.clear();
      },
      [this, obj_name, steps, at_version](int) {
        for (const auto& [op, bl] : steps) {
          switch (op.type) {
          case ObjOp::TRUNCATE:
            record_truncate_and_write(obj_name, op.off, {}, at_version);
            break;
          case ObjOp::WRITE:
            record_truncate_and_write(obj_name, std::nullopt,
                                      {{op.off, bl.to_str()}}, at_version);
            break;
          case ObjOp::ZERO:
            record_truncate_and_write(obj_name, std::nullopt,
                                      {{op.off, std::string(op.len, '\0')}},
                                      at_version);
            break;
          }
        }
      });

    do_transaction(
      hoid, std::move(pg_t), delta_stats, at_version, std::move(log_entries),
      write_complete);
  }

  /* Check every shard of an object, other than those in skip, against model,
   * the expected contents of the object. Each shard must be as long as the
   * shard size for the object size. Each data shard must hold its chunks of
   * the object, and zeros past the end of the object. Each parity shard must
   * hold the parity that ec_impl encodes from those data chunks.
   */
  void check_shards(const std::string& obj_name,
                    const std::string& model,
                    const std::set<int>& skip) {
    SCOPED_TRACE("check_shards " + obj_name);
    const ECUtil::stripe_info_t sinfo = get_sinfo();
    const uint64_t size = model.size();
    const uint64_t sw = sinfo.get_stripe_width();
    auto shards = read_shards(obj_name);
    std::set<int> bad_shards;

    for (int shard = 0; shard < k + m; ++shard) {
      if (!skip.contains(shard)) {
        EXPECT_EQ(sinfo.object_size_to_shard_size(size, shard_id_t(shard)),
                  shards.at(shard).length())
          << "length of shard " << shard << " for object size " << size;
      }
    }

    for (uint64_t stripe = 0; stripe * sw < size; ++stripe) {
      shard_id_map<bufferptr> in(k + m);
      shard_id_map<bufferptr> out(k + m);
      for (raw_shard_id_t raw; raw < k + m; ++raw) {
        bufferptr bp = buffer::create_aligned(stripe_unit, EC_ALIGN_SIZE);
        bp.zero();
        if (raw < k) {
          const uint64_t ro_offset = stripe * sw + int(raw) * stripe_unit;
          if (ro_offset < size) {
            bp.copy_in(0, std::min(stripe_unit, size - ro_offset),
                       model.data() + ro_offset);
          }
          in[sinfo.get_shard(raw)] = bp;
        } else {
          out[sinfo.get_shard(raw)] = bp;
        }
      }
      ASSERT_EQ(0, ec_impl->encode_chunks(in, out));

      for (int shard = 0; shard < k + m; ++shard) {
        const shard_id_t id(shard);
        if (skip.contains(shard) || bad_shards.contains(shard)) {
          continue;
        }
        const bufferptr& expected = in.contains(id) ? in.at(id) : out.at(id);
        bufferlist& stored = shards.at(shard);
        const uint64_t offset = stripe * stripe_unit;
        if (offset >= stored.length()) {
          continue;
        }
        const uint64_t length = std::min(stripe_unit, stored.length() - offset);
        const char* actual = stored.c_str() + offset;
        // Usually equal; the loop below only finds the offset for the message
        if (std::memcmp(actual, expected.c_str(), length) == 0) {
          continue;
        }
        for (uint64_t i = 0; i < length; ++i) {
          if (actual[i] != expected.c_str()[i]) {
            ADD_FAILURE() << (in.contains(id) ? "data" : "parity")
                          << " shard " << shard << " differs from the model"
                          << " at shard offset " << offset + i
                          << " (stripe " << stripe << ", object size "
                          << size << ")";
            bad_shards.insert(shard);
            break;
          }
        }
      }
    }
  }

  std::string object_name(const std::string& name, size_t index) {
    return name + "_" + std::to_string(index);
  }

  /* Create each object and apply its committed ops, returning the models.
   * Without verify, the caller checks the objects right after. */
  std::vector<std::string> create_objects(
      const std::string& name,
      const std::vector<ObjectScenario>& objects,
      bool verify = true) {
    std::vector<std::string> models;
    for (size_t i = 0; i < objects.size(); ++i) {
      bufferlist bl = create_random_buffer(objects[i].size);
      models.emplace_back(bl.c_str(), bl.length());
      if (verify) {
        create_and_write_verify(object_name(name, i), models.back());
      } else {
        EXPECT_EQ(0, create_and_write(object_name(name, i), models.back()))
          << "write of " << object_name(name, i);
      }
      for (const auto& ops : objects[i].committed) {
        EXPECT_EQ(0, submit_ops(object_name(name, i), ops, models.back()));
      }
    }
    return models;
  }

  struct QueuedOp {
    size_t object;
    std::shared_ptr<int> result;
    std::string model;  // The object once this op is applied.
  };

  /* Queue every object's ops, with the i'th op of each object queued after
   * the (i-1)'th op of every object.
   */
  std::vector<QueuedOp> queue_all_ops(
      const std::string& name,
      const std::vector<ObjectScenario>& objects,
      std::vector<std::string>& models) {
    std::vector<QueuedOp> queued;
    for (size_t step = 0; ; ++step) {
      bool any = false;
      for (size_t i = 0; i < objects.size(); ++i) {
        if (step < objects[i].ops.size()) {
          auto result =
            queue_ops(object_name(name, i), objects[i].ops[step], models[i]);
          queued.push_back({i, result, models[i]});
          any = true;
        }
      }
      if (!any) {
        return queued;
      }
    }
  }

  void verify_objects(const std::string& name,
                      const std::vector<std::string>& models,
                      const std::set<int>& down) {
    for (size_t i = 0; i < models.size(); ++i) {
      if (!models[i].empty()) {
        verify_object(object_name(name, i), models[i], 0, models[i].size());
      }
      check_shards(object_name(name, i), models[i], down);
    }
  }

  /* Apply the ops of each object, all in flight together, and check the
   * objects and their shards. Then take down the OSD holding the first data
   * shard, so that reads must decode, and check again. With several cases
   * on this cluster, each case's ops run and are checked in turn, then the
   * OSD goes down once for all of them.
   */
  void run_forward(const std::vector<CaseObjects>& cases) {
    ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
    std::vector<std::vector<std::string>> case_models;
    for (const auto& [name, objects] : cases) {
      SCOPED_TRACE(name);
      auto& models = case_models.emplace_back(create_objects(name, objects));
      const auto queued = queue_all_ops(name, objects, models);
      event_loop->run_until_idle();
      for (const auto& op : queued) {
        EXPECT_EQ(0, *op.result);
      }
      SCOPED_TRACE("after the ops");
      verify_objects(name, models, {});
    }

    const int down = get_shard(0);
    mark_osd_down(down);
    event_loop->run_until_idle();
    ASSERT_TRUE(all_shards_active()) << "All shards should be active after peering";
    SCOPED_TRACE("with shard " + std::to_string(down) + " down");
    for (size_t c = 0; c < cases.size(); ++c) {
      SCOPED_TRACE(cases[c].name);
      verify_objects(cases[c].name, case_models[c], {down});
    }
  }

  /* Each shard of the object except failing_shard must be as recorded. */
  void expect_shards_unchanged(const std::string& obj_name,
                               const std::map<int, bufferlist>& original,
                               int failing_shard) {
    const auto shards = read_shards(obj_name);
    for (int shard = 0; shard < k + m; ++shard) {
      if (shard == failing_shard) {
        continue;
      }
      EXPECT_EQ(original.at(shard).length(), shards.at(shard).length())
        << "size of shard " << shard << " of " << obj_name;
      EXPECT_TRUE(original.at(shard).contents_equal(shards.at(shard)))
        << "contents of shard " << shard << " of " << obj_name;
    }
  }

  /* Submit the ops of each object so that they reach every shard except
   * blocked_shard, then take down the OSD of failing_shard so that peering
   * rolls back those still in flight. An op that does not write to
   * blocked_shard can complete first, and must then survive, but at least
   * one op must be left to roll back. Each object must be left as it was
   * after its last completed op, and each surviving shard of an object with
   * no completed op must be restored exactly.
   *
   * With several cases on this cluster, the ops of all cases are in flight
   * together and one failure rolls them back; see truncate_matrix_params().
   */
  void run_rollback(const std::vector<CaseObjects>& cases,
                    int blocked_shard,
                    int failing_shard) {
    ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
    ASSERT_NE(blocked_shard, failing_shard);
    ASSERT_GE(k + m - 1, k) << "Too few shards would remain up";

    struct CaseState {
      const std::string& name;
      const std::vector<ObjectScenario>& objects;
      std::vector<std::string> originals;
      std::vector<std::map<int, bufferlist>> original_shards;
      std::vector<QueuedOp> queued;
      std::vector<std::string> expected;
      std::vector<bool> completed;
    };
    std::vector<CaseState> states;
    for (const auto& c : cases) {
      auto& s = states.emplace_back(CaseState{c.name, c.objects});
      SCOPED_TRACE(c.name);
      s.originals = create_objects(c.name, c.objects, false);
      for (size_t i = 0; i < c.objects.size(); ++i) {
        s.original_shards.push_back(read_shards(object_name(c.name, i)));
      }
      SCOPED_TRACE("before the ops");
      verify_objects(c.name, s.originals, {});
    }

    const int primary = get_primary_shard_from_osdmap();
    event_loop->suspend_from_to_osd(primary, blocked_shard);
    for (auto& s : states) {
      auto models = s.originals;
      s.queued = queue_all_ops(s.name, s.objects, models);
    }
    event_loop->run_until_idle();

    for (auto& s : states) {
      SCOPED_TRACE(s.name);
      s.expected = s.originals;
      std::vector<bool> in_flight(s.objects.size(), false);
      s.completed.assign(s.objects.size(), false);
      for (const auto& op : s.queued) {
        if (*op.result == 0) {
          EXPECT_FALSE(in_flight[op.object]) << "ops must complete in order";
          s.expected[op.object] = op.model;
          s.completed[op.object] = true;
        } else {
          EXPECT_EQ(-EINPROGRESS, *op.result);
          in_flight[op.object] = true;
        }
      }
      EXPECT_TRUE(std::ranges::any_of(in_flight, std::identity{}))
        << "No op writes to shard " << blocked_shard
        << ", so none is left to roll back";
    }

    mark_osd_down(failing_shard);
    event_loop->unsuspend_from_to_osd(primary, blocked_shard);
    event_loop->run_until_idle();
    ASSERT_TRUE(all_shards_active()) << "All shards should be active after peering";

    SCOPED_TRACE("after rollback with shard " + std::to_string(blocked_shard) +
                 " blocked and shard " + std::to_string(failing_shard) +
                 " failed");
    for (const auto& s : states) {
      SCOPED_TRACE(s.name);
      verify_objects(s.name, s.expected, {failing_shard});
      for (size_t i = 0; i < s.objects.size(); ++i) {
        if (!s.completed[i]) {
          expect_shards_unchanged(object_name(s.name, i),
                                  s.original_shards[i], failing_shard);
        }
      }
    }
  }

  /* Whether any op under test of the objects writes shard, a data shard
   * that cannot be primary. An op writes such a shard if it changes the
   * size of its object, or changes bytes that the shard holds. */
  bool ops_write_shard(const std::vector<ObjectScenario>& objects,
                       int shard) {
    const ECUtil::stripe_info_t sinfo = get_sinfo();
    for (const auto& object : objects) {
      uint64_t size = object.size;
      auto changed_range = [&size](const ObjOp& op) {
        std::pair<uint64_t, uint64_t> range;
        switch (op.type) {
        case ObjOp::TRUNCATE:
          range = std::minmax(size, op.off);
          size = op.off;
          break;
        case ObjOp::WRITE:
          range = {std::min(size, op.off), op.off + op.len};
          size = std::max(size, op.off + op.len);
          break;
        case ObjOp::ZERO:
          range = {op.off, op.off + op.len};
          break;
        }
        return range;
      };
      for (const auto& ops : object.committed) {
        for (const auto& op : ops) {
          changed_range(op);
        }
      }
      for (const auto& ops : object.ops) {
        const uint64_t old_size = size;
        for (const auto& op : ops) {
          const auto [start, end] = changed_range(op);
          if (start == end) {
            continue;
          }
          ECUtil::shard_extent_set_t extents(k + m);
          sinfo.ro_range_to_shard_extent_set(start, end - start, extents);
          if (extents.contains(shard_id_t(shard))) {
            return true;
          }
        }
        if (size != old_size) {
          return true;
        }
      }
    }
    return false;
  }
};

/**
 * TestECFailoverWithPeering - parameterized EC peering and failover tests.
 *
 * This fixture is parameterized over BackendConfig to test multiple EC
 * configurations (different k/m values, stripe units, plugins, and optimizations).
 * Only EC configurations are tested since peering and failover are EC-specific.
 */
class TestECFailoverWithPeering : public ECTruncateTestBase,
                                   public ::testing::WithParamInterface<BackendConfig> {
public:
  TestECFailoverWithPeering() : ECTruncateTestBase(GetParam()) {}

protected:
  /* Truncate an object and apply writes of the given {offset, length} in a
   * single op that reaches every shard except shard 1, then fail the last
   * parity shard so that the op is rolled back.
   */
  void rollback_truncate_and_write(
      const std::string& obj_name,
      uint64_t object_size,
      uint64_t truncate_to,
      const std::vector<std::pair<uint64_t, uint64_t>>& writes) {
    std::vector<ObjOp> ops{Truncate(truncate_to)};
    for (auto [offset, length] : writes) {
      ops.push_back(Write(offset, length));
    }
    run_rollback({{obj_name, {{object_size, {}, {ops}}}}}, 1, get_shard(k + m - 1));
  }

  // Shard ids whose OSD is currently up (i.e. that have a TestPG).
  std::vector<int> live_shards() {
    std::vector<int> shards;
    for (int shard = 0; shard < k + m; ++shard) {
      if (get_test_pg_by_shard(shard) != nullptr) {
        shards.push_back(shard);
      }
    }
    return shards;
  }

  std::vector<int> zone_osds(int zone) const {
    std::vector<int> osds;
    for (int i = 0; i < k + m; i++) {
      osds.push_back(zone * (k + m) + i);
    }
    return osds;
  }

  // A whole-zone outage as the monitor handles it: the zone's OSDs go down,
  // then degraded stretch mode leaves the other zone as the only one that
  // must satisfy min_size.
  void fail_zone(int zone) {
    mark_osds_down(zone_osds(zone));
    EXPECT_FALSE(get_primary_test_pg()->get_peering_state()->is_active());
    enter_degraded_stretch_mode(1 - zone);
  }

  // ceph osd pool set <pool> num_zones 1, as the monitor does it to a pool
  // over two zones: the pool keeps shards 0 to k+m-1, on zone's OSDs, with
  // the pg_upmap cut to them; pg_temp and primary_temp are dropped, and
  // stretch mode ends with its last pool over zones. up_osds come up in the
  // same map.
  void go_to_one_zone(int zone = 0, const std::vector<int>& up_osds = {}) {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);
    pg_pool_t pool = *new_osdmap->get_pg_pool(pool_id);
    pool.size = k + m;
    pool.num_zones = 1;
    pool.min_size = k + std::min(1, m - 1);
    pool.nonprimary_shards = ECUtil::nonprimary_shards(k, m, {}, 1);
    pool.peering_crush_bucket_count = 0;
    pool.peering_crush_bucket_target = 0;
    pool.peering_crush_bucket_barrier = 0;
    pool.peering_crush_mandatory_member = CRUSH_ITEM_NONE;
    OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
    inc.fsid = new_osdmap->get_fsid();
    inc.new_pools[pool_id] = pool;
    const std::vector<int> block0 = zone_osds(zone);
    inc.new_pg_upmap[pgid].assign(block0.begin(), block0.end());
    inc.new_pg_temp[pgid] = mempool::osdmap::vector<int32_t>();
    inc.new_primary_temp[pgid] = -1;
    inc.change_stretch_mode = true;
    inc.stretch_mode_enabled = false;
    inc.new_stretch_bucket_count = 0;
    inc.new_degraded_stretch_mode = 0;
    inc.new_recovering_stretch_mode = 0;
    inc.new_stretch_mode_bucket = 0;
    for (int osd : up_osds) {
      inc.new_up_client[osd] = new_osdmap->get_addrs(osd);
      inc.new_hb_back_up[osd] = new_osdmap->get_hb_back_addrs(osd);
      inc.new_hb_front_up[osd] = new_osdmap->get_hb_front_addrs(osd);
    }
    new_osdmap->apply_incremental(inc);
    update_osdmap_with_peering(new_osdmap);
  }

  void restore_zone(int zone) {
    for (int osd : zone_osds(zone)) {
      mark_osd_up(osd);
    }
    enter_recovery_stretch_mode();
  }

  // The monitor only leaves stretch recovery by itself once the PGs are
  // clean.
  void finish_stretch_recovery() {
    EXPECT_TRUE(primary_is_clean());
    enter_healthy_stretch_mode();
  }

  bool shard_has_object(const std::string& obj_name, version_t gen, int shard) {
    TestPG* test_pg = get_test_pg(shard, shard);
    ceph_assert(test_pg != nullptr);
    ghobject_t ghoid(make_test_object(obj_name), gen, shard_id_t(shard));
    struct stat st;
    return get_osd_fixture(shard)->store->stat(test_pg->ch, ghoid, &st) == 0;
  }

  // Make the next read of obj fail on the given relative shards of all zones.
  void inject_read_errors(const std::string& obj_name, const std::vector<int>& shards) {
    for (int zone = 0; zone < num_zones; ++zone) {
      for (int shard : shards) {
        inject_read_error_for_shard(obj_name, zone * (k + m) + shard, -EIO);
      }
    }
  }

  void clear_read_errors() {
    for (auto& [osd, osd_fixture] : osd_fixtures) {
      osd_fixture->store->clear_all_read_errors();
    }
  }

  // shard and all parity shards: one more than the code can make up for.
  std::vector<int> with_all_parity(int shard) {
    std::vector<int> shards{shard};
    for (int i = 0; i < m; ++i) {
      shards.push_back(get_shard(k + i));
    }
    return shards;
  }

  // A new interval without a write in between: drops the extent cache, so that
  // the next partial write has to read, and the ops in flight.
  void start_new_interval() {
    mark_osd_down(get_shard(k + m - 1));
    mark_osd_up(get_shard(k + m - 1));
    // The next write reuses the version of a dropped one, like PrimaryLogPG.
    set_next_version(get_primary_test_pg()->get_peering_state()
                     ->get_info().last_update.version + 1);
  }

  // The new interval that the primary asked for
  void start_requested_interval() {
    auto* ps = get_primary_test_pg()->get_peering_state();
    const epoch_t before = ps->get_info().history.same_interval_since;
    const pg_shard_t primary = ps->get_primary();
    new_epoch_loop();
    ps = get_primary_test_pg()->get_peering_state();
    ASSERT_GT(ps->get_info().history.same_interval_since, before);
    ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
    ASSERT_EQ(primary, ps->get_primary());
    // The next write reuses the version of a dropped one, like PrimaryLogPG.
    set_next_version(ps->get_info().last_update.version + 1);
  }

  // The check that PrimaryLogPG makes before the write gets a version:
  // 0 or the error of the write
  int check_write(const std::string& obj_name, uint64_t offset,
                  const std::string& data, uint64_t object_size) {
    return run_primary_op([=, this](std::shared_ptr<int> result) {
      const hobject_t hoid = make_test_object(obj_name);
      ObjectContextRef obc = get_object_context(hoid, false);
      bufferlist bl;
      bl.append(data);
      PGTransaction t;
      t.obc_map[hoid] = obc;
      t.write(hoid, offset, bl.length(), bl);
      object_info_t new_oi = obc->obs.oi;
      new_oi.size = std::max<uint64_t>(object_size, offset + data.size());
      if (!get_primary_backend()->check_rmw_reads(
            t, new_oi, [result](int r) { *result = r; })) {
        *result = 0;
      }
    });
  }

  // The client's op is executed again after a new interval. As long as shard
  // and the parity cannot be read it must fail, and then it must work.
  void write_again(const std::string& obj_name, uint64_t offset,
                   const std::string& data, uint64_t object_size, int shard) {
    EXPECT_TRUE(get_primary_backend()->rmw_reads_must_be_checked());
    inject_read_errors(obj_name, with_all_parity(shard));
    EXPECT_EQ(-EIO, check_write(obj_name, offset, data, object_size));
    clear_read_errors();
    ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));

    EXPECT_EQ(0, check_write(obj_name, offset, data, object_size));
    write_verify(obj_name, offset, data, object_size);
    EXPECT_EQ(1, get_primary_listener()->new_intervals_requested);
  }

  std::string random_data(size_t size) {
    return create_random_buffer(size).to_str();
  }

  std::set<shard_id_t> ec_read_shards() {
    std::set<shard_id_t> shards;
    for (auto& [osd, msg] : get_primary_listener()->sent_messages_with_dest) {
      if (auto read = boost::dynamic_pointer_cast<MOSDECSubOpRead>(msg)) {
        shards.insert(read->pgid.shard);
      }
    }
    return shards;
  }

  /**
   * Helper method to run zone recovery test with specified zone failure order.
   *
   * @param first_zone_to_fail The zone to fail first (0 or 1)
   * @param obj_name_suffix Suffix for the object name to make it unique
   * @param write_size Size of the degraded write (0 = full stripe, default)
   */
  void run_zone_recovery_test(int first_zone_to_fail, const std::string& obj_name_suffix, size_t write_size = 0) {
    int second_zone_to_fail = 1 - first_zone_to_fail;  // The other zone

    std::cout << "\n=== Testing zone-level recovery (failing zone "
              << first_zone_to_fail << " first, then zone "
              << second_zone_to_fail << ") ===" << std::endl;

    const std::string obj_name = "test_zone_recovery_" + obj_name_suffix;
    const size_t object_size = stripe_unit * k;  // One full stripe

    // Use write_size if specified, otherwise use full stripe
    const size_t degraded_write_size = (write_size > 0) ? write_size : object_size;

    std::string pattern_a(object_size, 'A');
    std::string pattern_b(degraded_write_size, 'B');

    // Step 1: Create and write object with pattern A
    std::cout << "Step 1: Writing pattern A" << std::endl;
    create_and_write_verify(obj_name, pattern_a);

    // Step 2: Fail all OSDs in the first zone
    std::cout << "Step 2: Failing all OSDs in zone " << first_zone_to_fail << std::endl;
    std::vector<int> first_zone_osds = zone_osds(first_zone_to_fail);
    int first_zone_start = first_zone_to_fail * (k + m);
    int first_zone_end = first_zone_start + (k + m);
    fail_zone(first_zone_to_fail);

    // Verify the primary has changed (should be from the second zone)
    int new_primary_after_first_fail = get_primary_shard_from_osdmap();
    int second_zone_start = second_zone_to_fail * (k + m);
    int second_zone_end = second_zone_start + (k + m);
    ASSERT_GE(new_primary_after_first_fail, second_zone_start)
      << "New primary should be from zone " << second_zone_to_fail
      << " (>= " << second_zone_start << ") after zone " << first_zone_to_fail << " failure";
    ASSERT_LT(new_primary_after_first_fail, second_zone_end)
      << "New primary should be from zone " << second_zone_to_fail
      << " (< " << second_zone_end << ") after zone " << first_zone_to_fail << " failure";

    // Step 3: Write and verify pattern B (with first zone down)
    std::cout << "Step 3: Writing pattern B (" << degraded_write_size
              << " bytes) with zone " << first_zone_to_fail << " down" << std::endl;
    write_verify(obj_name, 0, pattern_b, object_size);
    write_verify(obj_name, 0, pattern_b, object_size);

    // Step 4: Un-fail all OSDs in the first zone (bring them back up)
    std::cout << "Step 4: Bringing zone " << first_zone_to_fail << " OSDs back up" << std::endl;
    restore_zone(first_zone_to_fail);

    // Step 5: Run recovery
    // After bringing the first zone back up, the OSDs should be marked as having missing objects
    std::cout << "Step 5: Running recovery" << std::endl;

    // Get the current primary (should still be from the second zone or could have changed)
    int current_primary = get_primary_shard_from_osdmap();
    ASSERT_GE(current_primary, 0) << "Should have a valid primary";

    auto primary_ps = get_primary_test_pg()->get_peering_state();

    // Ensure the PG is active before checking peer_missing
    ASSERT_TRUE(primary_ps->is_active())
      << "Primary should be active before checking peer_missing. State: "
      << primary_ps->get_current_state();

    const auto& peer_missing_map = primary_ps->get_peer_missing();

    // Debug: Print peer_missing_map contents
    std::cout << "  peer_missing_map has " << peer_missing_map.size() << " entries:" << std::endl;
    for (const auto& [shard, missing] : peer_missing_map) {
      std::cout << "    OSD " << shard.osd << ": " << missing.num_missing() << " missing objects" << std::endl;
    }

    // Verify that first zone OSDs have the object missing
    hobject_t hoid = make_test_object(obj_name);
    bool found_missing = false;
    std::vector<int> osds_with_missing;

    for (int first_zone_osd : first_zone_osds) {
      pg_shard_t first_zone_shard(first_zone_osd, shard_id_t(first_zone_osd));
      auto peer_missing_it = peer_missing_map.find(first_zone_shard);
      if (peer_missing_it != peer_missing_map.end()) {
        const pg_missing_t& peer_missing = peer_missing_it->second;
        std::cout << "  Checking OSD " << first_zone_osd << " for object " << hoid << std::endl;
        if (peer_missing.is_missing(hoid)) {
          found_missing = true;
          osds_with_missing.push_back(first_zone_osd);
          std::cout << "  OSD " << first_zone_osd << " is missing the object" << std::endl;
        } else {
          std::cout << "  OSD " << first_zone_osd << " is NOT missing the object" << std::endl;
        }
      } else {
        std::cout << "  OSD " << first_zone_osd << " not in peer_missing_map" << std::endl;
      }
    }
    ASSERT_TRUE(found_missing)
      << "At least one zone " << first_zone_to_fail
      << " OSD should have the object missing after coming back up";

    // Get the first OSD with missing object to use for recovery
    int first_missing_osd = osds_with_missing[0];
    std::cout << "  Using OSD " << first_missing_osd << " as the recovery target" << std::endl;

    // Use the fixture helper to run recovery and verify callbacks
    // This will recover the object to all missing OSDs in the first zone
    run_recovery(obj_name, first_zone_to_fail == 0, pattern_b);

    // Step 6: Verify data is readable after recovery
    std::cout << "Step 6: Verifying data after recovery" << std::endl;
    bool corruption_detected = scrub_object(obj_name);
    ASSERT_FALSE(corruption_detected)
      << "Scrub detected corruption in object '" << obj_name
      << "' after both zone recoveries with " << (degraded_write_size < object_size ? "partial" : "full")
      << " write (write_size=" << degraded_write_size << ", object_size=" << object_size << ")";
    finish_stretch_recovery();

    // Step 7: Fail all OSDs in the second zone
    std::cout << "Step 7: Failing all OSDs in zone " << second_zone_to_fail << std::endl;
    std::vector<int> second_zone_osds = zone_osds(second_zone_to_fail);
    fail_zone(second_zone_to_fail);

    // Verify the primary has changed back to the first zone
    int new_primary_after_second_fail = get_primary_shard_from_osdmap();
    ASSERT_GE(new_primary_after_second_fail, first_zone_start)
      << "New primary should be from zone " << first_zone_to_fail
      << " (>= " << first_zone_start << ") after zone " << second_zone_to_fail << " failure";
    ASSERT_LT(new_primary_after_second_fail, first_zone_end)
      << "New primary should be from zone " << first_zone_to_fail
      << " (< " << first_zone_end << ") after zone " << second_zone_to_fail << " failure";

    // Step 8: Write pattern C with second zone down to create data that first zone will need to recover
    std::string pattern_c(degraded_write_size, 'C');
    std::cout << "Step 8: Writing pattern C (" << degraded_write_size
              << " bytes) with zone " << second_zone_to_fail << " down" << std::endl;
    write_verify(obj_name, 0, pattern_c, object_size);

    // For partial writes, construct expected data: pattern_c followed by pattern_a remainder
    std::string expected_data;
    if (degraded_write_size < object_size) {
      expected_data = pattern_c + std::string(object_size - degraded_write_size, 'A');
    } else {
      // Full stripe write
      expected_data = pattern_c;
    }

    // Step 9: Un-fail all OSDs in the second zone (bring them back up)
    std::cout << "Step 9: Bringing zone " << second_zone_to_fail << " OSDs back up" << std::endl;
    restore_zone(second_zone_to_fail);

    // Step 10: Run recovery for second zone
    std::cout << "Step 10: Running recovery for zone " << second_zone_to_fail << std::endl;

    // Get the current primary (should be from the first zone)
    current_primary = get_primary_shard_from_osdmap();
    ASSERT_GE(current_primary, 0) << "Should have a valid primary";

    primary_ps = get_primary_test_pg()->get_peering_state();

    // Ensure the PG is active before checking peer_missing
    ASSERT_TRUE(primary_ps->is_active())
      << "Primary should be active before checking peer_missing. State: "
      << primary_ps->get_current_state();

    const auto& peer_missing_map_second = primary_ps->get_peer_missing();

    // Debug: Print peer_missing_map contents
    std::cout << "  peer_missing_map has " << peer_missing_map_second.size() << " entries:" << std::endl;
    for (const auto& [shard, missing] : peer_missing_map_second) {
      std::cout << "    OSD " << shard.osd << ": " << missing.num_missing() << " missing objects" << std::endl;
    }

    // Verify that second zone OSDs have the object missing
    found_missing = false;
    osds_with_missing.clear();

    for (int second_zone_osd : second_zone_osds) {
      pg_shard_t second_zone_shard(second_zone_osd, shard_id_t(second_zone_osd));
      auto peer_missing_it = peer_missing_map_second.find(second_zone_shard);
      if (peer_missing_it != peer_missing_map_second.end()) {
        const pg_missing_t& peer_missing = peer_missing_it->second;
        std::cout << "  Checking OSD " << second_zone_osd << " for object " << hoid << std::endl;
        if (peer_missing.is_missing(hoid)) {
          found_missing = true;
          osds_with_missing.push_back(second_zone_osd);
          std::cout << "  OSD " << second_zone_osd << " is missing the object" << std::endl;
        } else {
          std::cout << "  OSD " << second_zone_osd << " is NOT missing the object" << std::endl;
        }
      } else {
        std::cout << "  OSD " << second_zone_osd << " not in peer_missing_map" << std::endl;
      }
    }
    ASSERT_TRUE(found_missing)
      << "At least one zone " << second_zone_to_fail
      << " OSD should have the object missing after coming back up";

    // Get the first OSD with missing object to use for recovery
    int second_missing_osd = osds_with_missing[0];
    std::cout << "  Using OSD " << second_missing_osd << " as the recovery target" << std::endl;

    // Use the fixture helper to run recovery and verify callbacks
    // This will recover the object to all missing OSDs in the second zone
    // Pass the expected data based on whether it was a partial or full write
    run_recovery(obj_name, first_zone_to_fail != 0, expected_data);

    // Step 11: Verify data is readable after second recovery
    std::cout << "Step 11: Verifying data after second zone recovery" << std::endl;
    verify_object(obj_name);

    // Step 12: Scrub to verify data integrity after both recoveries
    std::cout << "Step 12: Scrubbing object to verify data integrity after both recoveries" << std::endl;
    corruption_detected = scrub_object(obj_name);
    ASSERT_FALSE(corruption_detected)
      << "Scrub detected corruption in object '" << obj_name
      << "' after both zone recoveries with " << (degraded_write_size < object_size ? "partial" : "full")
      << " write (write_size=" << degraded_write_size << ", object_size=" << object_size << ")";
    finish_stretch_recovery();

    std::cout << "=== Zone-level recovery test (zone " << first_zone_to_fail
              << " first) completed successfully ===" << std::endl;
  }

  // Once the PG is active again after a write was rolled back, no shard
  // keeps it as its log head, and the next write, which reuses its version
  // like PrimaryLogPG, succeeds.
  void check_write_rolled_back(const std::string& obj, size_t object_size) {
    auto* primary_ps = get_peering_state(get_primary_shard_from_osdmap());
    ASSERT_TRUE(primary_ps->is_active()) << primary_ps->get_current_state();
    const eversion_t head = primary_ps->get_info().last_update;
    for (const auto& [shard, range] : primary_ps->get_info().partial_writes_last_complete) {
      EXPECT_LE(range.second, head) << "pwlc of shard " << shard;
    }
    for (const pg_shard_t& shard : primary_ps->get_acting_recovery_backfill()) {
      ASSERT_EQ(head, get_peering_state(shard.osd)->get_pg_log().get_head()) << shard;
    }

    set_next_version(head.version + 1);
    write_verify(obj, stripe_unit, std::string(stripe_unit, 'C'), object_size);
  }
};

TEST_P(TestECFailoverWithPeering, BasicPeeringCycle) {
  pg_t pgid = get_primary_test_pg()->get_peering_state()->get_info().pgid.pgid;
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(pgid, &acting_osds, &acting_primary);
  
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_clean())
    << "Primary should be clean after peering";
  
  // Verify primary is shard 0
  ASSERT_EQ(get_primary_shard_from_osdmap(), 0) << "Shard 0 should be primary";
  
  for (int i = 1; i < k + m; i++) {
    ASSERT_FALSE(get_test_pg_by_shard(i)->get_peering_listener()->backend_listener->pgb_is_primary())
      << "Shard " << i << " should not be primary";
  }
}

TEST_P(TestECFailoverWithPeering, WriteWithPeering) {

  const std::string obj_name = "test_write_with_peering";
  const std::string test_data = "Data written with full peering support";
  
  create_and_write_verify(obj_name, test_data);

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_GT(primary_ps->get_pg_log().get_log().log.size(), 0)
    << "Primary should have log entries after write";
}

// A write sends every shard of the other zone a sub-write that carries
// data, so cross_zone_write_bytes counts at least the bytes written.
TEST_P(TestECFailoverWithPeering, CrossZoneWriteBytesCounted) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }
  PerfCounters *logger = get_primary_listener()->get_logger();
  const uint64_t ops_before = logger->get(l_osd_stretch_cross_zone_write_ops);
  const uint64_t bytes_before = logger->get(l_osd_stretch_cross_zone_write_bytes);

  const std::string test_data(8192, 'x');
  create_and_write_verify("test_cross_zone_write_bytes", test_data);

  // every write of the object sends a sub-write to each shard of zone 1
  const uint64_t ops = logger->get(l_osd_stretch_cross_zone_write_ops) - ops_before;
  ASSERT_GE(ops, static_cast<uint64_t>(k + m));
  EXPECT_EQ(0u, ops % (k + m));
  EXPECT_GE(logger->get(l_osd_stretch_cross_zone_write_bytes) - bytes_before,
            test_data.size());
}

// Async recovery keeps each zone of a stretched pool at its min_size: OSDs
// of one zone that missed different writes are recovered asynchronously
// only as far as the zone has shards above min_size.
// A read that the primary's zone cannot serve reads the other zone's
// shards, and the cross-zone sub-read counters count it.
TEST_P(TestECFailoverWithPeering, CrossZoneReadCounted) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }
  const std::string obj_name = "test_cross_zone_read";
  const std::string test_data(k * stripe_unit, 'r');
  create_and_write_verify(obj_name, test_data);

  // more errors than zone 0 can decode around, none on the primary's shard
  for (int shard = 1; shard <= m + 1; ++shard) {
    inject_read_error_for_shard(obj_name, shard, -EIO);
  }
  PerfCounters *logger = get_primary_listener()->get_logger();
  const uint64_t ops_before = logger->get(l_osd_stretch_cross_zone_read_ops);
  const uint64_t sent_before =
    logger->get(l_osd_stretch_cross_zone_read_sent_bytes);
  const uint64_t recv_before =
    logger->get(l_osd_stretch_cross_zone_read_recv_bytes);

  bufferlist out;
  ASSERT_EQ(static_cast<int>(test_data.size()),
            read_object(obj_name, 0, test_data.size(), out, test_data.size()));
  EXPECT_EQ(test_data, out.to_str());

  EXPECT_GT(logger->get(l_osd_stretch_cross_zone_read_ops), ops_before);
  EXPECT_GT(logger->get(l_osd_stretch_cross_zone_read_sent_bytes), sent_before);
  EXPECT_GT(logger->get(l_osd_stretch_cross_zone_read_recv_bytes), recv_before);
}

TEST_P(TestECFailoverWithPeering, AsyncRecoveryKeepsEachZoneAtMinSize) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }
  ScopedConfig cfg_async_recovery("osd_async_recovery_min_cost", "0");
  const int spare = k + m - osdmap->get_pg_pool(pool_id)->min_size;
  ASSERT_GE(spare, 1);
  const std::vector<int> zone1 = zone_osds(1);
  const std::string data(stripe_unit * k, 'A');

  // each of spare + 1 OSDs of zone 1 misses a write to its own object
  for (int i = 0; i <= spare; ++i) {
    mark_osd_down(zone1[i]);
    create_and_write_verify("obj" + std::to_string(i), data);
    mark_osd_up(zone1[i]);
  }

  PeeringState *ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  int async_in_zone1 = 0;
  for (const pg_shard_t &shard : ps->get_async_recovery_targets()) {
    if (std::ranges::find(zone1, shard.osd) != zone1.end()) {
      ++async_in_zone1;
    }
  }
  EXPECT_LE(async_in_zone1, spare);
  // mark_osd_down() freed the first map; take the pool from the current one
  EXPECT_EQ(0u, osdmap->num_acting_below_min_size(
                  *osdmap->get_pg_pool(pool_id), ps->get_acting()));
}

TEST_P(TestECFailoverWithPeering, OSDFailureWithPeering) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  
  const std::string obj_name = "test_osd_failure";
  uint64_t object_size = k * stripe_unit;
  const std::string test_data_full(object_size, 'X');
  const size_t read_length = 2 * stripe_unit;
  const std::string test_data_read(read_length, 'X');
  int failed_osd = 1;  // Fail shard 1 which contains part of the data

  create_and_write_verify(obj_name, test_data_full);
  // Measure the number of reads that occur.
  event_loop->reset_stats();
  bufferlist pre_failover_read;
  read_object(obj_name, 0, read_length, pre_failover_read, object_size);
  ASSERT_EQ(4, event_loop->get_stats_by_type().at(EventLoop::EventType::OSD_MESSAGE));

  // Use fixture helper to mark OSD as down
  mark_osd_down(failed_osd);
  
  // Reset EventLoop stats before post-failover read
  event_loop->reset_stats();
  verify_object(obj_name);
  ASSERT_EQ(k * 2, event_loop->get_stats_by_type().at(EventLoop::EventType::OSD_MESSAGE));
}

TEST_P(TestECFailoverWithPeering, PrimaryFailoverWithPeering) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  
  const std::string obj_name = "test_primary_failover";
  const std::string test_data = "Data before primary failover";
  
  create_and_write_verify(obj_name, test_data);
  
  // Mark OSD 0 (the initial primary) as down
  // PeeringState will automatically determine the new primary
  mark_osd_down(0);
  
  // Determine the actual new primary from the OSDMap
  int new_primary_shard = get_primary_shard_from_osdmap();
  ASSERT_GE(new_primary_shard, 0) << "Should have a valid new primary after failover";
  
  // For an optimized EC pool (k=4, m=2), the new primary should be a coding shard (>= k)
  // For a non-optimized pool, it would be shard 1
  const pg_pool_t& pool = get_pool();
  if (pool.allows_ecoptimizations()) {
    ASSERT_GE(new_primary_shard, k)
      << "New primary should be a coding shard (>= k) for optimized pool";
  } else {
    ASSERT_EQ(new_primary_shard, 1)
      << "New primary should be shard 1 for non-optimized pool";
  }
  
  TestPG* new_primary_pg = get_primary_test_pg();
  ASSERT_TRUE(new_primary_pg != nullptr) << "New primary TestPG should exist";
  ASSERT_TRUE(new_primary_pg->has_backend()) << "New primary should have backend";
  EXPECT_TRUE(new_primary_pg->get_backend_listener()->pgb_is_primary())
    << "Shard " << new_primary_shard << " should be new primary";
  
  TestPG* failed_pg = get_first_test_pg_for_osd(0);
  ASSERT_TRUE(failed_pg != nullptr) << "Failed OSD TestPG should still exist";
  ASSERT_TRUE(failed_pg->has_backend()) << "Failed OSD should still have backend";
  EXPECT_FALSE(failed_pg->get_backend_listener()->pgb_is_primary())
    << "Failed shard should not be primary";
  
  std::string state = get_state_name(new_primary_shard);
  ASSERT_TRUE(state.find("Active") != std::string::npos)
    << "New primary should be Active after failover, got: " << state;
  
  // Verify the PG reached Active state
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active())
    << "New primary should be in Active state";
  
  // Verify reads work after primary failover (with EC reconstruction)
  verify_object(obj_name);
}

TEST_P(TestECFailoverWithPeering, MultipleOSDFailuresWithPeering) {
  // This test only runs for configurations with m=2 and num_zones=1
  if (m != 2 || num_zones != 1) {
    GTEST_SKIP() << "MultipleOSDFailuresWithPeering only runs for m=2, num_zones=1";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  
  const std::string obj_name = "test_multiple_failures";
  const std::string test_data = "Data before multiple failures";
  
  create_and_write_verify(obj_name, test_data);
  
  std::vector<int> failed_osds = {1, 2};  // Fail 2 data shards
  ASSERT_EQ(failed_osds.size(), static_cast<size_t>(m))
    << "Should fail exactly m OSDs";
  
  // Use fixture helper to mark multiple OSDs as down
  mark_osds_down(failed_osds);
  
  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  for (int failed_osd : failed_osds) {
    ASSERT_TRUE(primary_ps->get_acting_recovery_backfill().count(
      pg_shard_t(failed_osd, shard_id_t(failed_osd))) == 0)
      << "Failed OSD " << failed_osd << " should not be in acting set";
  }
  
  std::string primary_state = get_state_name(0);
  ASSERT_TRUE(primary_state.find("Peering") != std::string::npos ||
              primary_state.find("Active") != std::string::npos ||
              primary_state.find("Recovery") != std::string::npos)
    << "Primary should be operational, got: " << primary_state;
}

TEST_P(TestECFailoverWithPeering, RecoveryWithPeering) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  
  const std::string obj1_name = "test_recovery_obj1";
  const std::string obj1_data = "First object data for recovery test";
  
  const std::string obj2_name = "test_recovery_obj2";
  const std::string obj2_data = "Second object data for recovery test";
  
  int result = create_and_write(obj1_name, obj1_data);
  ASSERT_EQ(result, 0) << "First pre-failure write should complete";
  
  result = create_and_write(obj2_name, obj2_data);
  ASSERT_EQ(result, 0) << "Second pre-failure write should complete";
  
  ASSERT_TRUE(primary_is_clean()) << "Primary should be clean before recovery test";
  
  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  eversion_t pre_failure_log_head = primary_ps->get_pg_log().get_log().head;
  ASSERT_GT(pre_failure_log_head.version, 0u)
    << "Primary should have log entries before failure";
  
  int failed_osd = k - 1;  // Last data shard
  
  // Use fixture helper to mark OSD as down
  mark_osd_down(failed_osd);
  
  std::string state_after_failure = get_state_name(0);
  ASSERT_TRUE(all_shards_active() ||
              state_after_failure.find("Recovery") != std::string::npos ||
              state_after_failure.find("Peering") != std::string::npos)
    << "PG should be active, recovering, or peering after OSD failure, got: "
    << state_after_failure;
  
  // EC can reconstruct data from remaining k shards even with one shard missing
  bufferlist obj1_read;
  int read_result = read_object(obj1_name, 0, obj1_data.length(),
                                obj1_read, obj1_data.length());
  ASSERT_GE(read_result, 0) << "First object should be readable after OSD failure";
  ASSERT_EQ(obj1_read.length(), obj1_data.length())
    << "First object read length should match after failure";
  {
    std::string read_str(obj1_read.c_str(), obj1_read.length());
    ASSERT_EQ(read_str, obj1_data)
      << "First object data should be correct after OSD failure (EC reconstruction)";
  }
  
  bufferlist obj2_read;
  read_result = read_object(obj2_name, 0, obj2_data.length(),
                            obj2_read, obj2_data.length());
  ASSERT_GE(read_result, 0) << "Second object should be readable after OSD failure";
  ASSERT_EQ(obj2_read.length(), obj2_data.length())
    << "Second object read length should match after failure";
  {
    std::string read_str(obj2_read.c_str(), obj2_read.length());
    ASSERT_EQ(read_str, obj2_data)
      << "Second object data should be correct after OSD failure (EC reconstruction)";
  }
  
  const std::string post_recovery_obj = "test_post_recovery";
  const std::string post_recovery_data = "Data written after OSD failure and recovery";
  
  result = create_and_write(post_recovery_obj, post_recovery_data);
  ASSERT_EQ(result, 0) << "Write after OSD failure should complete successfully";
  
  bufferlist post_recovery_read;
  read_result = read_object(post_recovery_obj, 0, post_recovery_data.length(),
                            post_recovery_read, post_recovery_data.length());
  ASSERT_GE(read_result, 0) << "Post-recovery object should be readable";
  ASSERT_EQ(post_recovery_read.length(), post_recovery_data.length())
    << "Post-recovery read length should match";
  {
    std::string read_str(post_recovery_read.c_str(), post_recovery_read.length());
    ASSERT_EQ(read_str, post_recovery_data)
      << "Post-recovery data should match what was written";
  }
  
  eversion_t post_recovery_log_head = primary_ps->get_pg_log().get_log().head;
  ASSERT_GT(post_recovery_log_head.version, pre_failure_log_head.version)
    << "Primary PG log head should advance after post-recovery write";
  
  // Even though the OSD is "down", its PeeringState still holds the log
  // from before it went down.
  auto* failed_ps = get_first_test_pg_for_osd(failed_osd)->get_peering_state();
  ASSERT_TRUE(failed_ps != nullptr) << "Failed OSD's PeeringState should still exist";
  
  size_t primary_log_size = primary_ps->get_pg_log().get_log().log.size();
  size_t failed_log_size = failed_ps->get_pg_log().get_log().log.size();
  ASSERT_LE(failed_log_size, primary_log_size)
    << "Failed OSD's PG log size should not exceed primary's log size";
  // The primary wrote 3 objects (obj1, obj2, post_recovery_obj), so its log must be non-empty.
  ASSERT_GT(primary_log_size, 0u)
    << "Primary PG log should have entries after 3 writes";
  
  auto* listener_ptr = get_primary_test_pg()->get_peering_listener();
  ASSERT_TRUE(listener_ptr != nullptr) << "Peering listener should exist";
  ASSERT_TRUE(listener_ptr->activate_complete_called)
    << "on_activate_complete should have been called during peering";
}

TEST_P(TestECFailoverWithPeering, MultiZoneFailoverWithPeering) {
  const auto& config = GetParam();

  // Skip test if zones are not configured or only one zone
  if (config.num_zones != 2) {
    GTEST_SKIP() << "MultiZoneFailoverWithPeering test requires num_zones == 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_multizone_failover";
  const std::string test_data = "Data for multi-zone failover test";

  // Write data before failure and verify
  create_and_write_verify(obj_name, test_data);

  // Fail the first k+m OSDs (entire first zone)
  // With num_zones=2 and k=4, m=2, we have 12 total OSDs
  // Failing the first 6 (k+m) simulates losing an entire zone
  std::vector<int> failed_osds = zone_osds(0);
  fail_zone(0);

  // Verify the primary has changed (OSD 0 was in the failed zone)
  int new_primary_shard = get_primary_shard_from_osdmap();
  ASSERT_GE(new_primary_shard, k + m)
    << "New primary should be from the second zone (>= k+m)";

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  for (int failed_osd : failed_osds) {
    ASSERT_TRUE(primary_ps->get_acting_recovery_backfill().count(
      pg_shard_t(failed_osd, shard_id_t(failed_osd))) == 0)
      << "Failed OSD " << failed_osd << " should not be in acting set";
  }

  ASSERT_TRUE(all_shards_active())
    << "Surviving zone should be fully active after zone failover, primary state: "
    << get_state_name(new_primary_shard);

  // Perform degraded read after failover
  // With 2 zones of k=4,m=2 each, losing one zone (6 OSDs) leaves us with
  // 6 remaining OSDs, which is exactly k+m and sufficient for EC reconstruction
  verify_object(obj_name);
}

// Degraded stretch mode only handles two zones, so with three zones every
// zone must still meet min_size: losing one leaves the PG peered until it is
// back.
TEST_P(TestECFailoverWithPeering, ThreeZoneZoneLossPeeredUntilZoneReturns) {
  if (num_zones != 3) {
    GTEST_SKIP() << "requires num_zones == 3";
  }
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  const std::string obj_name = "test_3zone_loss";
  create_and_write_verify(obj_name, "Data for three-zone loss");

  for (int zone = 0; zone < num_zones; ++zone) {
    mark_osds_down(zone_osds(zone));
    EXPECT_FALSE(get_primary_test_pg()->get_peering_state()->is_active())
      << "zone " << zone << " down";
    for (int osd : zone_osds(zone)) {
      mark_osd_up(osd);
    }
    ASSERT_TRUE(all_shards_active()) << "zone " << zone << " back";
    verify_object(obj_name);
  }
}

TEST_P(TestECFailoverWithPeering, ZeroSizeObjectWithAttributesRecovery) {
  //  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_primary_failover";
  const std::string test_data;

  create_and_write(obj_name, test_data);

  // Mark OSD 0 (the initial primary) as down
  // PeeringState will automatically determine the new primary
  mark_osd_down(0);

  write_attribute(obj_name, "key", "value", false);

  // Determine the actual new primary from the OSDMap
  int new_primary_shard = get_primary_shard_from_osdmap();
  ASSERT_GE(new_primary_shard, 0) << "Should have a valid new primary after failover";

  // For an optimized EC pool (k=4, m=2), the new primary should be a coding shard (>= k)
  // For a non-optimized pool, it would be shard 1
  const pg_pool_t& pool = get_pool();
  if (pool.allows_ecoptimizations()) {
    ASSERT_GE(new_primary_shard, k)
      << "New primary should be a coding shard (>= k) for optimized pool";
  } else {
    ASSERT_EQ(new_primary_shard, 1)
      << "New primary should be shard 1 for non-optimized pool";
  }

  ASSERT_TRUE(get_primary_test_pg()->get_peering_listener()->backend_listener->pgb_is_primary())
    << "Shard " << new_primary_shard << " should be new primary";

  ASSERT_FALSE(get_first_test_pg_for_osd(0)->get_peering_listener()->backend_listener->pgb_is_primary())
    << "Failed shard should not be primary";

  std::string state = get_state_name(new_primary_shard);
  ASSERT_TRUE(state.find("Active") != std::string::npos)
    << "New primary should be Active after failover, got: " << state;

  // Verify the PG reached Active state
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active())
    << "New primary should be in Active state";

  mark_osd_up(0);

  run_recovery(obj_name, true, test_data);
  // Verify that the attribute was recovered on shard 0
  hobject_t hoid = make_test_object(obj_name);
  ghobject_t ghoid = ghobject_t(hoid, ghobject_t::NO_GEN, shard_id_t(0));

  OsdTestFixture* osd_fixture = get_osd_fixture(0);
  ceph_assert(osd_fixture != nullptr && osd_fixture->store);
  TestPG* test_pg = get_test_pg(0, 0);
  ceph_assert(test_pg != nullptr);

  ceph::buffer::ptr attr_value;
  int r = osd_fixture->store->getattr(test_pg->ch, ghoid, "key", attr_value);
  ASSERT_GE(r, 0) << "Attribute 'key' should exist on recovered shard 0";
  ASSERT_EQ(std::string(attr_value.c_str(), attr_value.length()), "value")
    << "Attribute 'key' should have value 'value' after recovery";
}

// ---------------------------------------------------------------------------
// EC backend configurations for parameterized tests
// ---------------------------------------------------------------------------

namespace {

/**
 * EC-only backend configurations for TestECFailoverWithPeering.
 * These configurations test various EC parameters:
 * - Different k/m ratios (2+1, 4+2, 8+3)
 * - Different stripe units (4k, 8k, 16k)
 * - Different plugins (isa, jerasure)
 * - Optimized vs non-optimized EC
 * - Multi-zone configurations
 */
const std::vector<BackendConfig> kECPeeringConfigs = {
  // ISA plugin with optimizations (modern EC)
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_ISA_Opt_k4m2_su4k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_ISA_Opt_k4m2_su8k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_ISA_Opt_k4m2_su16k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_ISA_Opt_k2m1_su4k"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_ISA_Opt_k8m3_su4k"},

  // Jerasure plugin with optimizations (modern EC)
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su4k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 1, "EC_Jerasure_Opt_k4m2_su8k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  16384, 4, 2, 1, "EC_Jerasure_Opt_k4m2_su16k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 1, "EC_Jerasure_Opt_k2m1_su4k"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 1, "EC_Jerasure_Opt_k8m3_su4k"},

  // Multi-zone configuration (num_zones = 2)
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 2, "EC_ISA_Opt_k4m2_zones2"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 2, "EC_ISA_Opt_k2m1_zones2"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  8, 3, 2, "EC_ISA_Opt_k8m3_zones2"},
  {PGBackendTestFixture::EC, "jerasure", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  8192,  4, 2, 2, "EC_Jerasure_Opt_k4m2_su8k_zones2"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  2, 1, 3, "EC_ISA_Opt_k2m1_zones3"},
  {PGBackendTestFixture::EC, "isa", "reed_sol_van", pg_pool_t::FLAG_EC_OVERWRITES | pg_pool_t::FLAG_EC_OPTIMIZATIONS,  4096,  4, 2, 3, "EC_ISA_Opt_k4m2_zones3"},
};

}  // namespace

/**
 * Test OSD failure and recovery with peering.
 *
 * This test simulates the following scenario:
 * 1. Write full stripe with pattern A (committed to all shards)
 * 2. Write full stripe with pattern B (committed to all shards)
 * 3. Mark OSD 5 as down (forcing peering)
 * 4. Trigger peering - PG should remain active/recovering
 * 5. Read data back - should get pattern B (latest write)
 *
 * This verifies that the test infrastructure properly handles OSD failures
 * and peering without leaving OSDs in a suspended state that would block
 * teardown.
 */
TEST_P(
  TestECFailoverWithPeering,
  RollbackAfterOSDFailure
) {
  // GTEST_SKIP(); // Temporary
  int failing_shard = k + m - 1;
  int blocked_shard = 1;
  const std::string obj_name = "test";
  const size_t data_size = stripe_unit * k;  // One full stripe.
  std::string pattern_a(data_size, 'A');
  std::string pattern_b(data_size, 'B');
  std::string pattern_c(data_size, 'C');

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  create_and_write_verify(obj_name, pattern_a);
  suspend_primary_to_osd(blocked_shard);
  int result = write(obj_name, 0, pattern_b, data_size);
  ASSERT_EQ(-EINPROGRESS, result);
  result = write(obj_name, 0, pattern_c, data_size);
  ASSERT_EQ(-EINPROGRESS, result);
  mark_osd_down(failing_shard);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();

  // Ensure all shards have completed peering and applied rollback transactions
  ASSERT_TRUE(all_shards_active()) << "All shards should be active after peering";

  verify_object(obj_name);

  std::cout << "\n=== RollbackAfterOSDFailure Test Complete ===" << std::endl;
}
/**
 * ECRecoveryTest - Test EC recovery scenario with missing objects
 *
 * This test verifies the EC recovery mechanism by:
 * 1. Writing and verifying an object
 * 2. Removing an OSD from the acting set (simulating OSD failure)
 * 3. Performing an overwrite to the object (creating a version mismatch)
 * 4. Adding the OSD back to the acting set
 * 5. Inspecting the missing list to verify the object is marked as missing
 * 6. Demonstrating that the primary can open a recovery operation
 *
 * The test runs multiple times, once for each OSD to fail:
 * - OSD 1 (always)
 */
TEST_P(TestECFailoverWithPeering, ECRecoveryTest) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Determine which OSDs to test based on num_zones
  std::vector<int> osds_to_test;
  osds_to_test.push_back(1); // Non-primary
  osds_to_test.push_back(0); // Primary
  osds_to_test.push_back(k); // First coding shard

  if (num_zones > 1) {
    osds_to_test.push_back(k + m + 1);  // k + m + 1
    osds_to_test.push_back(2 * k + m);  // 2k + m
  }

  // Run the test for each OSD
  for (int removed_osd : osds_to_test) {
    const std::string obj_name = "test_ec_recovery_osd" + std::to_string(removed_osd);
    const size_t data_size = stripe_unit * k;  // One full stripe.
    std::string pattern_a(data_size, 'A');
    std::string pattern_b(data_size, 'B');

    create_and_write_verify(obj_name, pattern_a);
    mark_osd_down(removed_osd);
    write_verify(obj_name, 0, pattern_b, data_size);
    mark_osd_up(removed_osd);

    // Use the fixture helper to run recovery and verify callbacks
    run_recovery(obj_name, removed_osd == 0, pattern_b);

    std::cout << "=== Recovery test with OSD " << removed_osd << " completed successfully ===" << std::endl;
  }
}

/**
 * ECSequentialOSDFailoverTest - Test sequential OSD failure and recovery
 *
 * This test verifies the EC recovery mechanism by sequentially failing and
 * recovering each OSD in the cluster:
 * 1. Create an object and write initial data
 * 2. For each OSD (0 to (k+m)*num_zones - 1):
 *    a. Fail the OSD
 *    b. Write new data to the object (overwrite)
 *    c. Recover the OSD
 *    d. Verify recovery completes
 * 3. Verify final data is correct
 *
 * Unlike ECRecoveryTest which creates a new object for each OSD failure,
 * this test performs a new write to the same object on each cycle.
 */
TEST_P(TestECFailoverWithPeering, ECSequentialOSDFailoverTest) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_sequential_failover";
  const size_t data_size = stripe_unit * k;  // One full stripe

  // Calculate total number of OSDs to test
  int total_osds = (k + m) * num_zones;

  std::cout << "\n=== Testing sequential OSD failover for " << total_osds
            << " OSDs (k=" << k << ", m=" << m << ", zones=" << num_zones << ") ===" << std::endl;

  // Create object with initial pattern
  std::string initial_pattern(data_size, 'A');
  create_and_write_verify(obj_name, initial_pattern);

  // Cycle through each OSD, failing and recovering it
  for (int osd_to_fail = 0; osd_to_fail < total_osds; osd_to_fail++) {
    char pattern_char = 'B' + (osd_to_fail % 25);  // Cycle through B-Z, then wrap
    std::string cycle_pattern(data_size, pattern_char);
    mark_osd_down(osd_to_fail);
    write_verify(obj_name, 0, cycle_pattern, data_size);
    mark_osd_up(osd_to_fail);
    run_recovery(obj_name, osd_to_fail == 0, cycle_pattern);
  }

  std::cout << "\n=== Sequential OSD failover test completed successfully ===" << std::endl;
}

/**
 * ECZoneRecoveryTest - Test zone-level EC recovery scenario (zone 0 fails first)
 *
 * This test reproduces a bug whereby a full write, following a partial write
 * will rollback to an OI with an incorrect previous version.
 *
 * Recreate https://tracker.ceph.com/issues/76213
 */
TEST_P(TestECFailoverWithPeering, RollbackVersionMismatch) {
  if (k < 3) {
    GTEST_SKIP() << "SnapshotTrimRollbackVersionMismatch requires at least 3 data shards";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_attr_rollback";
  int temp_failing_shard = 2;     // Temporarily fail shard 2 for peering interval change

  create_and_write_verify(obj_name, "initial_data");
  eversion_t v1 = read_shard_object_info(obj_name, 0).version;
  ASSERT_EQ(v1, read_shard_object_info(obj_name, 1).version);
  ASSERT_EQ(v1, read_shard_object_info(obj_name, k).version);

  int result = write_attribute(obj_name, "test_attr", "value1", false);
  ASSERT_EQ(0, result);
  event_loop->run_until_idle();

  eversion_t v2 = read_shard_object_info(obj_name, 0).version;
  ASSERT_GT(v2, v1);
  ASSERT_EQ(v1, read_shard_object_info(obj_name, 1).version);
  ASSERT_EQ(v2, read_shard_object_info(obj_name, k).version);

  suspend_primary_to_osd(k);
  result = write_attribute(obj_name, "test_attr", "value2", true);
  ASSERT_NE(0, result);
  mark_osd_down(temp_failing_shard);
  unsuspend_primary_to_osd(k);
  event_loop->run_until_idle();
  ASSERT_EQ(v2, read_shard_object_info(obj_name, 0).version);
  ASSERT_EQ(v1, read_shard_object_info(obj_name, 1).version);
  ASSERT_EQ(v2, read_shard_object_info(obj_name, k).version);

}

/**
 * TEST: MultiObjectRecoveryReadCrash
 *
 * This test reproduces Bug 75432: Assertion failure in ECCommon::ReadPipeline::do_read_op()
 * when handling multi-object EC reads with partial failures.
 *
 * The bug occurs when:
 * 1. Multiple objects of different sizes are read simultaneously
 * 2. Smaller objects complete successfully (shard_reads cleared)
 * 3. A larger object needs additional reads due to a shard failure (need_resend = true)
 * 4. do_read_op() is called with both completed and incomplete objects
 */
TEST_P(TestECFailoverWithPeering, MultiObjectRecoveryReadCrash) {
  // This test requires k >= 3 and m >= 2
  if (k < 3 || m < 2) {
    GTEST_SKIP() << "Test requires k >= 3 and m >= 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Create objects of different sizes with initial pattern
  const std::string obj1_name = "crash_test_obj1";
  const std::string obj1_pattern_a(stripe_unit, 'A');  // 1 chunk

  const std::string obj2_name = "crash_test_obj2";
  const std::string obj2_pattern_a(2 * stripe_unit, 'A');  // 2 chunks

  const std::string obj3_name = "crash_test_obj3";
  const std::string obj3_pattern_a(3 * stripe_unit, 'A');  // 3 chunks

  // Write initial pattern to all objects
  int result = create_and_write(obj1_name, obj1_pattern_a);
  EXPECT_EQ(result, 0) << "First object write should complete";

  result = create_and_write(obj2_name, obj2_pattern_a);
  EXPECT_EQ(result, 0) << "Second object write should complete";

  result = create_and_write(obj3_name, obj3_pattern_a);
  EXPECT_EQ(result, 0) << "Third object write should complete";

  EXPECT_TRUE(primary_is_clean()) << "Primary should be clean";

  // Mark shard 1 as down - this will require recovery
  int failed_osd = 1;
  mark_osd_down(failed_osd);

  // Write new pattern to all objects while OSD 1 is down
  // This creates objects that need recovery on OSD 1
  const std::string obj1_pattern_b(stripe_unit, 'B');
  const std::string obj2_pattern_b(2 * stripe_unit, 'B');
  const std::string obj3_pattern_b(3 * stripe_unit, 'B');

  result = write(obj1_name, 0, obj1_pattern_b, obj1_pattern_b.length());
  EXPECT_EQ(result, 0) << "First object update should complete";

  result = write(obj2_name, 0, obj2_pattern_b, obj2_pattern_b.length());
  EXPECT_EQ(result, 0) << "Second object update should complete";

  result = write(obj3_name, 0, obj3_pattern_b, obj3_pattern_b.length());
  EXPECT_EQ(result, 0) << "Third object update should complete";

  // Bring OSD back up to trigger peering
  // Peering will detect that OSD 1 has stale data and populate peer_missing
  mark_osd_up(failed_osd);

  // Inject read error on shard 2 for object 3 only
  // This will cause object 3's recovery to fail and need resend
  inject_read_error_for_shard(obj3_name, 2, -EIO);

  // Now trigger recovery for all 3 objects simultaneously
  // This is the key: recovery reads multiple objects in a single operation
  // obj1: 1 chunk - reads shard 0 only -> succeeds -> shard_reads cleared
  // obj2: 2 chunks - reads shards 0, k -> succeeds -> shard_reads cleared
  // obj3: 3 chunks - reads shards 0, 2, k -> shard 2 fails -> needs resend
  // BUG: do_read_op() called with obj1/obj2 having empty shard_reads

  std::cout << "Starting recovery for all 3 objects..." << std::endl;

  run_recovery(obj1_name, false, obj1_pattern_b);
  run_recovery(obj2_name, false, obj2_pattern_b);
  run_recovery(obj3_name, false, obj3_pattern_b);

  // If the bug is present, we'll crash before getting here
  // If the bug is fixed, recovery should complete successfully
  std::cout << "Recovery completed for all objects" << std::endl;

  SUCCEED() << "Multi-object recovery completed without crash";
}

/**
 * TEST: MultiObjectParallelRecoveryCrash
 *
 * This test reproduces Bug 75432 by recovering multiple objects in parallel
 * within a single recovery operation (not sequentially).
 *
 * The bug occurs when:
 * 1. Multiple objects are recovered in a single operation (parallel recovery)
 * 2. Smaller objects complete successfully (shard_reads cleared)
 * 3. A larger object needs additional reads due to a shard failure (need_resend = true)
 * 4. do_read_op() is called with both completed and incomplete objects
 *
 * Recreate for tracker https://tracker.ceph.com/issues/75432
 *
 * Expected behavior WITH fix: Test completes successfully.
 */
TEST_P(TestECFailoverWithPeering, MultiObjectParallelRecoveryCrash) {
  // This test requires k >= 3 and m >= 2
  if (k < 3 || m < 2) {
    GTEST_SKIP() << "Test requires k >= 3 and m >= 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Create objects of different sizes with initial pattern
  const std::string obj1_name = "crash_test_obj1";
  const std::string obj1_pattern_a(stripe_unit, 'A');  // 1 chunk

  const std::string obj2_name = "crash_test_obj2";
  const std::string obj2_pattern_a(2 * stripe_unit, 'A');  // 2 chunks

  const std::string obj3_name = "crash_test_obj3";
  const std::string obj3_pattern_a(3 * stripe_unit, 'A');  // 3 chunks

  // Write initial pattern to all objects
  int result = create_and_write(obj1_name, obj1_pattern_a);
  EXPECT_EQ(result, 0) << "First object write should complete";

  result = create_and_write(obj2_name, obj2_pattern_a);
  EXPECT_EQ(result, 0) << "Second object write should complete";

  result = create_and_write(obj3_name, obj3_pattern_a);
  EXPECT_EQ(result, 0) << "Third object write should complete";

  EXPECT_TRUE(primary_is_clean()) << "Primary should be clean";

  // Mark shard 1 as down - this will require recovery
  int failed_osd = 1;
  mark_osd_down(failed_osd);

  // Write new pattern to all objects while OSD 1 is down
  // This creates objects that need recovery on OSD 1
  const std::string obj1_pattern_b(stripe_unit, 'B');
  const std::string obj2_pattern_b(2 * stripe_unit, 'B');
  const std::string obj3_pattern_b(3 * stripe_unit, 'B');

  result = write(obj1_name, 0, obj1_pattern_b, obj1_pattern_b.length());
  EXPECT_EQ(result, 0) << "First object update should complete";

  result = write(obj2_name, 0, obj2_pattern_b, obj2_pattern_b.length());
  EXPECT_EQ(result, 0) << "Second object update should complete";

  result = write(obj3_name, 0, obj3_pattern_b, obj3_pattern_b.length());
  EXPECT_EQ(result, 0) << "Third object update should complete";

  // Bring OSD back up to trigger peering
  // Peering will detect that OSD 1 has stale data and populate peer_missing
  mark_osd_up(failed_osd);

  // Inject read error on shard 2 for object 3 only
  // This will cause object 3's recovery to fail and need resend
  inject_read_error_for_shard(obj3_name, 2, -EIO);

  // Now trigger recovery for all 3 objects in parallel (single operation)
  // This is the key difference from the sequential test
  std::cout << "Starting parallel recovery for all 3 objects..." << std::endl;

  std::vector<std::string> obj_names = {obj1_name, obj2_name, obj3_name};
  std::vector<std::string> expected_data = {obj1_pattern_b, obj2_pattern_b, obj3_pattern_b};
  run_parallel_recovery(obj_names, false, expected_data);

  // If the bug is present, we'll crash before getting here
  // If the bug is fixed, recovery should complete successfully
  std::cout << "Parallel recovery completed for all objects" << std::endl;

  SUCCEED() << "Multi-object parallel recovery completed without crash";
}

// An OSD that a recovery reads from goes down, so check_recovery_sources()
// drops the object from the read, which still waits for the other sources. One
// of these then replies that it cannot read the object. The primary has to
// ignore that; it threw std::out_of_range.
TEST_P(TestECFailoverWithPeering, ReadErrorAfterRecoverySourceDown) {
  if (k < 4 || num_zones > 1) {
    GTEST_SKIP() << "needs two sources that are not the primary";
  }
  const std::string obj_name = "test_recovery_source_down";
  const hobject_t hoid = make_test_object(obj_name);
  const size_t object_size = k * stripe_unit;
  const int target = get_shard(1);
  const int failing_source = get_shard(2);
  const int down_source = get_shard(3);

  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  mark_osd_down(target);
  const std::string new_data = random_data(object_size);
  ASSERT_NO_FATAL_FAILURE(write_verify(obj_name, 0, new_data, object_size));
  mark_osd_up(target);

  TestPG* primary = get_primary_test_pg();
  ASSERT_TRUE(primary->get_peering_state()->is_active());
  pg_missing_item missing;
  ASSERT_TRUE(primary->get_peering_state()->get_peer_missing().at(
    pg_shard_t(target, shard_id_t(target))).is_missing(hoid, &missing));

  // The replies of these two sources wait.
  suspend_osd(failing_source);
  suspend_osd(down_source);
  get_primary_listener()->sent_messages_with_dest.clear();
  event_loop->run_in_pg(primary->pg_whoami.osd, primary, [&] {
    PGBackend* backend = get_primary_backend();
    PGBackend::RecoveryHandle* h = backend->open_recovery_op();
    EXPECT_EQ(0, backend->recover_object(
      hoid, missing.need, ObjectContextRef(), get_object_context(hoid, false),
      h));
    backend->run_recovery_op(h, 10);
  });
  event_loop->run_until_idle();
  const std::set<shard_id_t> sources = ec_read_shards();
  ASSERT_TRUE(sources.contains(shard_id_t(failing_source)));
  ASSERT_TRUE(sources.contains(shard_id_t(down_source)));

  // As PeeringState::Active does for a map that does not start a new interval.
  auto next_osdmap = std::make_shared<OSDMap>();
  next_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::mark_osd_down(next_osdmap, down_source);
  event_loop->run_in_pg(primary->pg_whoami.osd, primary, [&] {
    get_primary_backend()->check_recovery_sources(next_osdmap);
  });

  inject_read_error_for_shard(obj_name, failing_source, -EIO);
  unsuspend_osd(failing_source);
  event_loop->run_until_idle();

  // That was the last reply the read waited for: this one is too late.
  unsuspend_osd(down_source);
  event_loop->run_until_idle();

  run_recovery(obj_name, false, new_data);
}

// The tests below make the read that a partial write needs fail on more shards
// than there are parity shards. The errors are gone right after, so all data
// can still be read: verify_object() expects the new data only if the write
// was acknowledged. It must not be, but wait for the new interval that the
// primary asks for, and fail there if the errors are back. Depending on k and
// m the write is a parity delta write (k=4 m=2, k=8 m=3) or a conventional one
// (k=2 m=1).

// A data shard the write does not touch is lost after the write. It must not
// be rebuilt from a parity that was computed without the unreadable data.
TEST_P(TestECFailoverWithPeering, ReadErrorsDuringWriteThenShardLoss) {
  const std::string obj_name = "test_rmw_read_errors";
  const size_t object_size = k * stripe_unit;
  const int lost_shard = get_shard(1);
  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  start_new_interval();

  const std::string new_data = random_data(stripe_unit);
  inject_read_errors(obj_name, with_all_parity(lost_shard));
  const int result = write(obj_name, 0, new_data, object_size);
  clear_read_errors();

  mark_osd_down(lost_shard);
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  ASSERT_EQ(-EINPROGRESS, result);

  mark_osd_up(lost_shard);
  start_new_interval();
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  write_again(obj_name, 0, new_data, object_size, lost_shard);
}

// As above with the data shard already down, so that m read errors are enough,
// and its good copy comes back after the write.
TEST_P(TestECFailoverWithPeering, ReadErrorsDuringDegradedWrite) {
  const std::string obj_name = "test_degraded_rmw_read_errors";
  const size_t object_size = k * stripe_unit;
  const int down_shard = get_shard(1);
  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  mark_osd_down(down_shard);

  const std::string new_data = random_data(stripe_unit);
  inject_read_errors(obj_name, with_all_parity(down_shard));
  const int result = write(obj_name, 0, new_data, object_size);
  clear_read_errors();
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  ASSERT_EQ(-EINPROGRESS, result);

  mark_osd_up(down_shard);
  start_new_interval();
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  write_again(obj_name, 0, new_data, object_size, down_shard);
}

// A write of a part of a page must not replace the rest of the page, which
// could not be read, with zeros.
TEST_P(TestECFailoverWithPeering, ReadErrorsDuringUnalignedWrite) {
  const std::string obj_name = "test_unaligned_rmw_read_errors";
  const size_t object_size = k * stripe_unit;
  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  start_new_interval();

  const std::string new_data = random_data(1024);
  inject_read_errors(obj_name, with_all_parity(get_shard(0)));
  const int result = write(obj_name, 512, new_data, object_size);
  clear_read_errors();
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  ASSERT_EQ(-EINPROGRESS, result);

  ASSERT_NO_FATAL_FAILURE(start_requested_interval());
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  write_again(obj_name, 512, new_data, object_size, get_shard(0));
}

// Writes queued behind one whose read failed wait too, on the same object and
// on others. None is applied, and all are executed again in the new interval,
// where only the one that cannot be read fails.
TEST_P(TestECFailoverWithPeering, WritesQueuedBehindFailedRead) {
  const std::string obj_name = "test_rmw_read_errors_queue";
  const std::string other_name = "test_rmw_read_errors_queue_other";
  const size_t object_size = k * stripe_unit;
  for (const auto& name : {obj_name, other_name}) {
    ASSERT_NO_FATAL_FAILURE(
      create_and_write_verify(name, random_data(object_size)));
  }
  start_new_interval();

  const std::string data0 = random_data(stripe_unit);
  const std::string data1 = random_data(stripe_unit);
  inject_read_errors(obj_name, with_all_parity(get_shard(1)));
  EXPECT_EQ(-EINPROGRESS, write(obj_name, 0, data0, object_size));
  clear_read_errors();
  EXPECT_EQ(-EINPROGRESS, write(obj_name, stripe_unit, data1, object_size));
  EXPECT_EQ(-EINPROGRESS, write(other_name, 0, data0, object_size));

  ASSERT_NO_FATAL_FAILURE(start_requested_interval());
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
  ASSERT_NO_FATAL_FAILURE(verify_object(other_name));
  ASSERT_NO_FATAL_FAILURE(
    write_again(obj_name, 0, data0, object_size, get_shard(1)));
  EXPECT_EQ(0, check_write(obj_name, stripe_unit, data1, object_size));
  write_verify(obj_name, stripe_unit, data1, object_size);
  EXPECT_EQ(0, check_write(other_name, 0, data0, object_size));
  write_verify(other_name, 0, data0, object_size);
}

// A failed read gets the PG out of it by itself: the primary asks for one new
// interval, however many writes and objects are affected, and from then on
// finds out before a write starts that it cannot be done.
TEST_P(TestECFailoverWithPeering, ReadErrorsCostOneNewInterval) {
  const size_t object_size = k * stripe_unit;
  const std::vector<std::string> bad{"test_rmw_bad1", "test_rmw_bad2"};
  const std::string late = "test_rmw_bad_later";
  const std::string good = "test_rmw_good";
  for (const auto& name : {bad[0], bad[1], late, good}) {
    ASSERT_NO_FATAL_FAILURE(
      create_and_write_verify(name, random_data(object_size)));
  }
  start_new_interval();
  EXPECT_FALSE(get_primary_backend()->rmw_reads_must_be_checked());

  const std::string new_data = random_data(stripe_unit);
  for (const auto& name : bad) {
    inject_read_errors(name, with_all_parity(get_shard(1)));
    EXPECT_EQ(-EINPROGRESS, write(name, 0, new_data, object_size));
  }
  EXPECT_EQ(-EINPROGRESS, write(good, 0, new_data, object_size));
  clear_read_errors();
  EXPECT_EQ(1, get_primary_listener()->new_intervals_requested);
  // all writes of this interval are lost anyway
  EXPECT_FALSE(get_primary_backend()->rmw_reads_must_be_checked());

  ASSERT_NO_FATAL_FAILURE(start_requested_interval());
  EXPECT_TRUE(get_primary_backend()->rmw_reads_must_be_checked());
  for (const auto& name : {bad[0], bad[1], late}) {
    inject_read_errors(name, with_all_parity(get_shard(1)));
    EXPECT_EQ(-EIO, check_write(name, 0, new_data, object_size)) << name;
    clear_read_errors();
    ASSERT_NO_FATAL_FAILURE(verify_object(name));
  }
  EXPECT_EQ(0, check_write(good, 0, new_data, object_size));
  write_verify(good, 0, new_data, object_size);

  // No read, no check: this is how a client can repair a bad object.
  inject_read_errors(late, with_all_parity(get_shard(1)));
  EXPECT_EQ(0, check_write(late, 0, random_data(object_size), object_size));
  clear_read_errors();

  // the objects can be written again when their shards can be read
  for (const auto& name : bad) {
    EXPECT_EQ(0, check_write(name, 0, new_data, object_size));
    write_verify(name, 0, new_data, object_size);
  }
  EXPECT_EQ(1, get_primary_listener()->new_intervals_requested);
}

// The check reads twice, so it ends some time after the last error.
TEST_P(TestECFailoverWithPeering, ReadChecksEndAfterAPeriod) {
  ScopedConfig period("osd_ec_rmw_read_check_period", "1");
  const std::string obj_name = "test_rmw_check_period";
  const size_t object_size = k * stripe_unit;
  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  start_new_interval();

  const std::string new_data = random_data(stripe_unit);
  inject_read_errors(obj_name, with_all_parity(get_shard(1)));
  EXPECT_EQ(-EINPROGRESS, write(obj_name, 0, new_data, object_size));
  clear_read_errors();
  ASSERT_NO_FATAL_FAILURE(start_requested_interval());
  // However long peering takes, the first write is checked. It starts the time.
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));
  EXPECT_TRUE(get_primary_backend()->rmw_reads_must_be_checked());
  EXPECT_EQ(0, check_write(obj_name, 0, new_data, object_size));
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));
  EXPECT_FALSE(get_primary_backend()->rmw_reads_must_be_checked());

  // An error that a check finds starts the time again, a good one does not.
  EXPECT_EQ(0, check_write(obj_name, 0, new_data, object_size));
  EXPECT_FALSE(get_primary_backend()->rmw_reads_must_be_checked());
  set_config("osd_ec_rmw_read_check_period", "600");
  inject_read_errors(obj_name, with_all_parity(get_shard(1)));
  EXPECT_EQ(-EIO, check_write(obj_name, 0, new_data, object_size));
  clear_read_errors();
  EXPECT_TRUE(get_primary_backend()->rmw_reads_must_be_checked());

  write_verify(obj_name, 0, new_data, object_size);
  EXPECT_EQ(1, get_primary_listener()->new_intervals_requested);
}

// A new primary does not know of the read errors of the old one. It works as
// if there had been none.
TEST_P(TestECFailoverWithPeering, ReadErrorsThenNewPrimary) {
  const std::string obj_name = "test_rmw_new_primary";
  const size_t object_size = k * stripe_unit;
  ASSERT_NO_FATAL_FAILURE(
    create_and_write_verify(obj_name, random_data(object_size)));
  start_new_interval();

  const std::string new_data = random_data(stripe_unit);
  inject_read_errors(obj_name, with_all_parity(get_shard(1)));
  EXPECT_EQ(-EINPROGRESS, write(obj_name, 0, new_data, object_size));
  clear_read_errors();

  const int old_primary = get_primary_test_pg()->pg_whoami.osd;
  mark_osd_down(old_primary);
  auto* ps = get_primary_test_pg()->get_peering_state();
  ASSERT_NE(old_primary, get_primary_test_pg()->pg_whoami.osd);
  ASSERT_TRUE(ps->is_active()) << ps->get_current_state();
  set_next_version(ps->get_info().last_update.version + 1);
  EXPECT_FALSE(get_primary_backend()->rmw_reads_must_be_checked());
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));

  mark_osd_up(old_primary);
  ASSERT_NO_FATAL_FAILURE(verify_object(obj_name));
}

/**
 * Test rollback after a sequence of blocked full-stripe and chunk writes.
 * Recreate for tracker https://tracker.ceph.com/issues/75211
 */
TEST_P(
  TestECFailoverWithPeering,
  RollbackAfterMixedBlockedWritesWithOSDFailure
) {
  if (m < 2) {
    GTEST_SKIP() << "RollbackAfterMixedBlockedWritesWithOSDFailure requires m >= 2";
  }

  // Set osd_async_recovery_min_cost to 0 to ensure even single-object
  // recovery uses async recovery. This is necessary because the test
  // harness doesn't block writes during synchronous recovery, which
  // would cause writes to missing objects to crash.
  set_config("osd_async_recovery_min_cost", "0");

  const int blocked_shard = k + 1;
  const int recovery_target_shard = 1;
  const std::string obj_name = "test_mixed_blocked_writes";
  const size_t full_stripe_size = stripe_unit * k;
  const std::string pattern_p1(full_stripe_size, 'A');
  const std::string pattern_p2(full_stripe_size, 'B');

  // Trigger an async recovery on shard 1.
  mark_osd_down(recovery_target_shard);
  create_and_write_verify(obj_name, pattern_p1);
  mark_osd_up(recovery_target_shard);

  // Create a dummy object. This is purely here to be the first write in a
  // new interval, which has some special behavior.
  create_and_write_verify("dummy", pattern_p1);

  // This has the effect of preventing ops from completing.
  suspend_primary_to_osd(blocked_shard);

  // Force next partial write to go to all shards (including non-primary)
  // This uses a side effect of call_write_ordered() which causes the next op
  // to be sent to all shards, even if it is a partial write.
  ECSwitch* ec_switch = dynamic_cast<ECSwitch*>(get_primary_backend());
  ASSERT_NE(nullptr, ec_switch) << "Primary backend must be ECSwitch";
  ec_switch->call_write_ordered([] {});

  // This is a partial write that will be sent to all shards due to the above
  // above mechanism. NOTE: This is different to the force_all_shards boolean
  // below, which generates a full write, rather than a partial write sent to
  // all shards!
  int result = write_attribute(obj_name, "test_attr", "value2", false);
  ASSERT_EQ(-EINPROGRESS, result);

  // Add a full write. In the defect, the diverge log "merge" code ended up
  // using this version in the missing list - which is wrong.
  result = write(obj_name, 0, pattern_p2, full_stripe_size);
  ASSERT_EQ(-EINPROGRESS, result);

  // Mark an otherwise-uninvolved shard as down to trigger the rollback of
  // above
  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();

  // Now run the recovery - the target shard asserts it is being written with
  // the object version it is expecting. In the defect, this assert failed.
  run_recovery(obj_name, false, pattern_p1);

  // Undo our config change!
  set_config("osd_async_recovery_min_cost", "100");
}

/**
 * Test rollback after a sequence of blocked full-stripe and chunk writes.
 * This is a similar scenario to the previous test, but we force the shard
 * to do a sync, rather than async recovery at the end.
 * Recreate for tracker https://tracker.ceph.com/issues/75211
 */
TEST_P(
  TestECFailoverWithPeering,
  RollbackAfterMixedBlockedWritesWithOSDFailure2
) {
  if (m < 2) {
    GTEST_SKIP() << "RollbackAfterMixedBlockedWritesWithOSDFailure requires m >= 2";
  }

  // Set osd_async_recovery_min_cost to 0 to ensure even single-object
  // recovery uses async recovery. This is necessary because the test
  // harness doesn't block writes during synchronous recovery, which
  // would cause writes to missing objects to crash.
  set_config("osd_async_recovery_min_cost", "0");

  const int blocked_shard = k + 1;
  const int recovery_target_shard = 1;
  const std::string obj_name = "test_mixed_blocked_writes";
  const size_t full_stripe_size = stripe_unit * k;
  const std::string pattern_p1(full_stripe_size, 'A');
  const std::string pattern_p2(full_stripe_size, 'B');

  // Trigger an async recovery on shard 1.
  mark_osd_down(recovery_target_shard);
  create_and_write_verify(obj_name, pattern_p1);
  mark_osd_up(recovery_target_shard);

  // Create a dummy object. This is purely here to be the first write in a
  // new interval, which has some special behavior.
  create_and_write_verify("dummy", pattern_p1);

  // This has the effect of preventing ops from completing.
  suspend_primary_to_osd(blocked_shard);

  // Force next partial write to go to all shards (including non-primary)
  // This uses a side effect of call_write_ordered() which causes the next op
  // to be sent to all shards, even if it is a partial write.
  ECSwitch* ec_switch = dynamic_cast<ECSwitch*>(get_primary_backend());
  ASSERT_NE(nullptr, ec_switch) << "Primary backend must be ECSwitch";
  ec_switch->call_write_ordered([] {});

  // This is a partial write that will be sent to all shards due to the above
  // above mechanism. NOTE: This is different to the force_all_shards boolean
  // below, which generates a full write, rather than a partial write sent to
  // all shards!
  int result = write_attribute(obj_name, "test_attr", "value2", false);
  ASSERT_EQ(-EINPROGRESS, result);

  // Add a full write. In the defect, the diverge log "merge" code ended up
  // using this version in the missing list - which is wrong.
  result = write(obj_name, 0, pattern_p2, full_stripe_size);
  ASSERT_EQ(-EINPROGRESS, result);

  set_config("osd_async_recovery_min_cost", "100");

  // Mark an otherwise-uninvolved shard as down to trigger the rollback of
  // above
  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();

  // Now run the recovery - the target shard asserts it is being written with
  // the object version it is expecting. In the defect, this assert failed.
  run_recovery(obj_name, false, pattern_p1);
}

/**
 * Test rollback after a sequence of blocked full-stripe and chunk writes.
 */
TEST_P(TestECFailoverWithPeering, ScrubPartialWrite) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_scrub_partial_write";

  uint64_t partial_size = stripe_unit / 2;

  std::cout << "Creating partial write object with size " << partial_size
            << " bytes (stripe_unit=" << stripe_unit << ", full stripe would be "
            << (k * stripe_unit) << " bytes)" << std::endl;

  bufferlist bl = create_random_buffer(partial_size);
  std::string test_data(bl.c_str(), bl.length());

  std::cout << "Writing partial object (" << partial_size << " bytes)" << std::endl;
  create_and_write_verify(obj_name, test_data);

  write(obj_name, 0, test_data, test_data.size());

  // NOTE: Partial writes may expose scrub issues with EC pools
  std::cout << "Scrubbing partial write object to test scrub behavior" << std::endl;
  bool corruption_detected = scrub_object(obj_name);

  std::cout << "Scrub result for partial write: "
            << (corruption_detected ? "corruption detected" : "no corruption detected")
            << std::endl;

  EXPECT_FALSE(corruption_detected)
    << "scrub_object() should NOT detect corruption on valid partial write";

  std::cout << "=== ScrubPartialWrite test completed ===" << std::endl;
}

/**
 * Test rollback after a sequence of blocked full-stripe and chunk writes.
 * This is a similar scenario to the previous test, but we force the shard
 * to do a sync, rather than async recovery at the end.
 * Recreate for tracker https://tracker.ceph.com/issues/75962
 */
TEST_P(
  TestECFailoverWithPeering,
  RollbackAfterMixedBlockedWritesWithOSDFailure3
) {
  if (m < 2) {
    GTEST_SKIP() << "RollbackAfterMixedBlockedWritesWithOSDFailure requires m >= 2";
  }
  set_config("osd_async_recovery_min_cost", "0");

  const int blocked_shard = k + 1;
  const int recovery_target_shard = 1;
  const std::string obj_name = "test_mixed_blocked_writes";
  const size_t full_stripe_size = stripe_unit * k;
  const std::string pattern_p1(full_stripe_size, 'A');
  mark_osd_down(recovery_target_shard);
  create_and_write_verify(obj_name, pattern_p1);
  mark_osd_up(recovery_target_shard);
  create_and_write_verify("dummy", pattern_p1);
  suspend_primary_to_osd(blocked_shard);
  int result = write_attribute(obj_name, "test_attr", "value2", false);
  ASSERT_EQ(-EINPROGRESS, result);
  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();

  run_recovery(obj_name, false, pattern_p1);
}

/**
 * Test rollback of blocked WRITE operations.
 *
 * This test demonstrates rollback behavior when a write is blocked to one shard
 * and another shard fails, triggering a peering interval change and rollback.
 *
 * Test sequence, run independently for each combination of blocked_shard X
 * and failed_shard Y:
 * 1. Create an object with initial data
 * 2. Block communication to shard X
 * 3. Perform a write (should return -EINPROGRESS)
 * 4. Mark shard Y as down (triggers rollback)
 * 5. Release communication block
 * 6. Verify object has original data (rollback succeeded), then scrub for
 *    attribute consistency across shards
 *
 * This test requires m >= 2 to have multiple shards to test.
 */
TEST_P(
  TestECFailoverWithPeering,
  RollbackBlockedWrite
) {
  if (m < 2) {
    GTEST_SKIP() << "RollbackBlockedWrite requires m >= 2";
  }

  const std::string obj_name = "test_rollback";
  const size_t full_stripe_size = stripe_unit * k;
  const std::string pattern_initial(full_stripe_size, 'A');
  const std::string pattern_blocked(full_stripe_size, 'B');
  const std::string pattern_after(full_stripe_size, 'C');

  // Test all combinations of blocked shard X and failed shard Y
  // We test shards 0, 1, and k (first data, second data, first parity)
  std::vector<int> test_shards;

  for (int zone = 0; zone < num_zones; ++zone)
  {
    int zone_base = zone * (k + m);
    test_shards.push_back(zone_base + 0);
    test_shards.push_back(zone_base + 1);
    test_shards.push_back(zone_base + k);
  }

  for (int blocked_shard : test_shards) {
    for (int failed_shard : test_shards) {
      if (blocked_shard == failed_shard) {
        continue;  // Skip same shard
      }

      int primary = get_primary_shard_from_osdmap();
      if (blocked_shard == primary || failed_shard == primary)
      {
        continue;
      }

      std::cout << "\n=== Testing blocked_shard=" << blocked_shard
                << " failed_shard=" << failed_shard << " ===" << std::endl;

      // Step 1: Create object with initial data
      create_and_write_verify(obj_name, pattern_initial);

      // Step 2: Block communication to shard X
      suspend_primary_to_osd(blocked_shard);

      // Step 3: Perform a write (should return -EINPROGRESS)
      int result = write(obj_name, 0, pattern_blocked, full_stripe_size);
      ASSERT_EQ(-EINPROGRESS, result)
        << "Write should be blocked for shard " << blocked_shard;

      // Step 3a: Perform an attribute write (may or may not complete)
      // This tests whether attribute writes are also rolled back
      int attr_result = write_attribute(obj_name, "test_attr", "blocked_value", false);
      // Don't assert on the result - it may be -EINPROGRESS or succeed
      std::cout << "Attribute write result: " << attr_result << std::endl;

      // Step 4: Mark shard Y as down (triggers rollback)
      mark_osd_down(failed_shard);

      // Step 4a: Release communication block
      unsuspend_primary_to_osd(blocked_shard);
      mark_osd_up(failed_shard);

      // Step 5: Verify object has original data (rollback succeeded)
      verify_object(obj_name);

      // Step 5a: Scrub to detect attribute inconsistencies across all shards
      // This will catch if zone 1 shards failed to rollback attributes
      bool corrupted = scrub_object(obj_name);
      EXPECT_FALSE(corrupted)
        << "Object '" << obj_name << "' has inconsistent attributes after rollback "
        << "(blocked_shard=" << blocked_shard << ", failed_shard=" << failed_shard << ")";

      // Clean up for next iteration
      delete_object(obj_name);
    }
  }
}

TEST_P(TestECFailoverWithPeering, ScrubClean) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_scrub_corruption";
  uint64_t object_size = k * stripe_unit;

  bufferlist bl = create_random_buffer(object_size);
  std::string test_data(bl.c_str(), bl.length());

  std::cout << "Writing full-stripe object (" << object_size << " bytes of random data)" << std::endl;
  create_and_write_verify(obj_name, test_data);

  std::cout << "Scrubbing object to verify data integrity" << std::endl;
  bool corruption_detected = scrub_object(obj_name);

  ASSERT_FALSE(corruption_detected)
    << "scrub_object() should NOT detect corruption when data is valid";

  std::cout << "=== ScrubDetectsCorruption test completed successfully ===" << std::endl;
}

TEST_P(TestECFailoverWithPeering, ScrubDetectsCorruption) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const uint64_t object_size = k * stripe_unit;
  const std::vector<int> shard_offsets = {/*0, 1, */k};
  const bool supports_crc = ec_plugin == "isa";

  for (int zone = 0; zone < 1; ++zone) {
    for (int shard_offset : shard_offsets) {
      const int absolute_shard = shard_offset;
      const std::string obj_name =
        "test_obj_zone_" + std::to_string(zone) +
        "_shard_" + std::to_string(shard_offset);

      bufferlist bl = create_random_buffer(object_size);
      std::string test_data(bl.c_str(), bl.length());

      std::cout << "\n=== ScrubDetectsCorruption: testing zone " << zone
                << ", shard offset " << shard_offset
                << " (absolute shard " << absolute_shard << ") ===" << std::endl;

      std::cout << "Writing object " << obj_name << " (" << object_size
                << " bytes of random data)" << std::endl;
      create_and_write_verify(obj_name, test_data);

      std::cout << "Corrupting object " << obj_name
                << " for zone iteration " << zone
                << " on relative shard " << shard_offset
                << " using absolute shard " << absolute_shard << std::endl;
      hobject_t hoid = make_test_object(obj_name);
      corrupt_shard_data(hoid,
                         pg_shard_t(absolute_shard, shard_id_t(absolute_shard)));

      std::cout << "Scrubbing object " << obj_name
                << " to verify corruption detection for zone iteration " << zone
                << ", shard offset " << shard_offset << std::endl;
      // skip_verify=true: verify_object() would read through the corrupted shard
      // and produce wrong data, causing ASSERT_EQ to fire.  We skip it here
      // because the point of this test is scrub-based detection, not read-back.
      bool corruption_detected = scrub_object(obj_name, /*skip_verify=*/true);

      std::cout << "Zone iteration " << zone
                << " corruption result for shard offset " << shard_offset
                << ": " << (corruption_detected ? "detected" : "not detected")
                << " (absolute shard " << absolute_shard
                << ", supports_crc=" << (supports_crc ? "true" : "false")
                << ")" << std::endl;

      // over zones the copies of a shard are compared with any plugin
      if (supports_crc || num_zones > 1) {
        EXPECT_TRUE(corruption_detected)
          << "scrub_object() should detect corruption for object " << obj_name
          << " during zone iteration " << zone
          << ", shard offset " << shard_offset
          << " (absolute shard " << absolute_shard << ")";
      } else {
        EXPECT_FALSE(corruption_detected)
            << "scrub_object() should not report corruption for object "
            << obj_name << " when CRC-based detection is unsupported"
            << " during zone iteration " << zone << ", shard offset "
            << shard_offset << " (absolute shard " << absolute_shard << ")";
      }

      // Delete the corrupted object so teardown's scrub_all_objects() (which
      // skips objects ObjectTracker reports as deleted) doesn't try to scrub
      // it and report a spurious consistency failure. Deleting the object we
      // just used, rather than marking its shard's OSD down, avoids changing
      // cluster state as a side effect purely to satisfy teardown.
      std::cout << "Deleting corrupted object " << obj_name << std::endl;
      delete_object(obj_name);
    }
  }

  std::cout << "=== ScrubDetectsCorruption test completed successfully ===" << std::endl;
}
/**
 * Test that ObjectTracker verification detects corruption during scrub.
 * This proves that the scrub integration with ObjectTracker is working.
 */
TEST_P(TestECFailoverWithPeering, ObjectTrackerDetectsCorruption) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Enable object tracking for this test
  enable_object_tracking();
  ASSERT_TRUE(get_object_tracker() != nullptr) << "ObjectTracker should be enabled";

  const std::string obj_name = "test_tracker_corruption";
  const uint64_t object_size = k * stripe_unit;

  // Create test data
  bufferlist bl = create_random_buffer(object_size);
  std::string test_data(bl.c_str(), bl.length());

  std::cout << "Writing object '" << obj_name << "' (" << object_size << " bytes)" << std::endl;
  create_and_write_verify(obj_name, test_data);

  // Verify tracker has recorded the object
  ASSERT_TRUE(get_object_tracker()->object_exists(obj_name))
    << "ObjectTracker should have recorded the object";

  // Verify the object matches tracker expectations before corruption
  std::cout << "Verifying object before corruption" << std::endl;
  bool corruption_before = scrub_object(obj_name);
  EXPECT_FALSE(corruption_before)
    << "Scrub should not detect corruption before we corrupt the object";

  // Now corrupt the object on the primary shard
  std::cout << "Corrupting object '" << obj_name << "' on primary shard" << std::endl;
  hobject_t hoid = make_test_object(obj_name);

  // Get primary shard
  MockPGBackendListener* primary_listener = get_primary_listener();
  ASSERT_TRUE(primary_listener != nullptr) << "Should have primary listener";
  pg_shard_t primary_shard = primary_listener->pg_whoami;

  // Corrupt the data
  corrupt_shard_data(hoid, primary_shard);

  static TestECFailoverWithPeering* self;
  self = this;
  EXPECT_FATAL_FAILURE(self->verify_object("test_tracker_corruption"), "Data mismatch");

  std::cout << "Scrubbing corrupted object - should detect corruption" << std::endl;
  bool corruption_after = scrub_object(obj_name, /*skip_verify=*/true);

  const bool supports_crc = (ec_plugin == "isa");
  // over zones the copies of a shard are compared with any plugin
  if (supports_crc || num_zones > 1) {
    EXPECT_TRUE(corruption_after)
      << "Scrub should detect corruption after we corrupted the object";
  } else {
    EXPECT_FALSE(corruption_after)
      << "Scrub should not report corruption for jerasure (no per-shard CRCs)";
  }

  std::cout << "Test completed: ObjectTracker "
            << (corruption_after ? "successfully detected" : "FAILED to detect")
            << " corruption during scrub" << std::endl;

  std::cout << "Deleting corrupted object " << obj_name << std::endl;
  delete_object(obj_name);
}
TEST_P(TestECFailoverWithPeering, OSD0DownAddNewOSDRecovery) {
  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_osd0_down_new_osd_recovery";
  const std::string test_data = "Data before OSD 0 failure and new OSD addition";

  // Write data to an object
  create_and_write_verify(obj_name, test_data);
  EXPECT_TRUE(primary_is_clean()) << "Primary should be clean before OSD failure";

  // Mark OSD 0 (shard 0, the primary) as down
  mark_osd_down(0);
  ASSERT_TRUE(all_shards_active()) << "PG should be active after OSD 0 failure";

  // Add a new OSD (k+m) to the cluster and assign it to shard 0
  int new_osd_id = (k + m) * num_zones;
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::new_osd_up(*new_osdmap, new_osd_id, pgid, 0);
  if (num_zones > 1) {
    OSDMapTestHelpers::insert_stretch_osd(
      g_ceph_context, *new_osdmap->crush, new_osd_id, 0);
    new_osdmap->crush->finalize();
  }
  update_osdmap_with_peering(new_osdmap);

  // Verify peering completed with the new OSD
  ASSERT_TRUE(all_shards_active()) << "PG should be active after adding new OSD";

  // Verify the new OSD is in the acting set at shard 0
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(pgid, &acting_osds, &acting_primary);
  EXPECT_EQ(acting_osds[0], new_osd_id)
    << "New OSD should be at shard 0 position in acting set";

  // Perform recovery to the new OSD
  run_recovery(obj_name, true, test_data);

  // Verify the object can be read after recovery
  verify_object(obj_name);
  EXPECT_TRUE(primary_is_clean()) << "Primary should be clean after recovery";
}

/**
 * DivergentLogRewindThenSplit
 *
 * Organic reproduction of https://tracker.ceph.com/issues/68649.
 * See debug_clone_issue/BUG_68649_TIMELINE.md for the incident log trace.
 *
 *  1. Trim the pg log to a high tail T (as teuthology's low osd_*_pg_log_entries
 *     causes in the field).
 *  2. Target misses a write and rejoins as an async-recovery target
 *     (is_acting()==false, last_backfill==MAX) — the role in which append_log
 *     rolls entries forward.  (The real incident used a post-backfill target,
 *     which is equally !is_acting; async-recovery is the harness equivalent.)
 *  3. Blocked (uncommitted, partial) writes to obj_head/obj_clone.  The
 *     !is_acting target rolls them forward (crt→head), making them
 *     non-rollbackable.
 *  4. Recover the pre-existing missing (trigger) so last_complete climbs to
 *     the head through the rolled-forward entries.
 *  5. Interval change: proc_replica_log finds obj_head/obj_clone divergent with
 *     prior_version ≤ log_tail, rewinds target to empty log + missing(2) with
 *     last_complete == last_update == T.
 *  6. PG split (pg_num 1→2): child inherits the empty log + missing(2).
 *  7. Child's pg_notify carries last_complete == last_update; GetMissing's
 *     identical-log fast-path clears peer_missing[target], hiding the missing
 *     set.  A subsequent clone is forwarded to the target, which lacks the
 *     object, and crashes with ENOENT in BlueStore.
 *
 * The test asserts the primary retains peer_missing[target].is_missing for
 * obj_head/obj_clone after the split.  Fails without the reset_complete_to fix,
 * passes with it.
 */
TEST_P(TestECFailoverWithPeering, DivergentLogRewindThenSplit) {
  // Needs a coding shard (blocked) and an uninvolved data shard (failed) for
  // the superseding interval; requires k>=3 and m>=2.
  if (m < 2 || k < 3) {
    GTEST_SKIP() << "DivergentLogRewindThenSplit requires k>=3 and m>=2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // ScopedConfig guards restore these to their original values on test exit,
  // even if the test aborts early via ASSERT_*.
  ScopedConfig cfg_async_recovery("osd_async_recovery_min_cost", "0");
  ScopedConfig cfg_trim_min("osd_pg_log_trim_min", "1");
  ScopedConfig cfg_trim_max("osd_pg_log_trim_max", "1000");
  osdmap->set_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT);

  const int target = 1;
  const pg_shard_t target_shard(target, shard_id_t(target));
  const size_t data_size = stripe_unit * k;
  const std::string pa(data_size, 'A'), pb(data_size, 'B');

  // hash=1 routes obj_head/obj_clone into the child PG (seed 1) after the split.
  set_object_hash("obj_head", 1);
  set_object_hash("obj_clone", 1);

  // Phase 1: commit the objects, then build a high log tail T.
  create_and_write_verify("obj_head", pa);
  create_and_write_verify("obj_clone", pa);
  create_and_write_verify("trigger", pa);
  enable_log_trimming = true;
  set_target_pg_log_entries(1);
  for (int i = 0; i < 10; ++i) {
    write_verify("obj_head", 0, pa, data_size);
    write_verify("obj_clone", 0, pa, data_size);
  }

  // Phase 2: target misses one "trigger" write; rejoins as async-recovery
  // (is_acting()==false, last_backfill==MAX).
  mark_osd_down(target);
  write_verify("trigger", 0, pb, data_size);
  mark_osd_up(target);
  ASSERT_FALSE(get_peering_state(0)->is_acting(target_shard))
    << "Target should rejoin as an async-recovery target (!is_acting)";
  ASSERT_FALSE(get_peering_state(target)->get_info().is_incomplete())
    << "Async-recovery target should be complete (last_backfill==MAX)";

  // Phase 3: blocked writes to obj_head/obj_clone; target rolls them forward
  // (crt→head), making them non-rollbackable.
  const int blocked = k + 1;  // a coding shard
  suspend_primary_to_osd(blocked);
  ASSERT_EQ(-EINPROGRESS, write("obj_head", 0, pb, data_size));
  ASSERT_EQ(-EINPROGRESS, write("obj_clone", 0, pb, data_size));
  {
    auto* t = get_peering_state(target);
    ASSERT_EQ(t->get_pg_log().get_can_rollback_to(), t->get_pg_log().get_log().head)
      << "Target must have rolled the partial writes forward (crt==head), "
         "so they are non-rollbackable";
  }

  // Phase 4: recover "trigger" so last_complete climbs to the head through the
  // rolled-forward entries.
  run_recovery("trigger", target == 0, pb);

  // Stall reservation grants: the harness drives recovery directly, not through
  // the reservation path.  Without stalling, a grant delivered across the split's
  // interval change would hit a PeeringState in Reset and abort.
  set_stall_recovery_reservations(true);

  // Phase 5: interval change rewinds the target.  proc_replica_log finds
  // obj_head/obj_clone divergent with prior_version <= log_tail and adds them
  // to missing; the target ends up with an empty log and missing(2).
  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked);
  event_loop->run_until_idle();

  {
    auto* t = get_peering_state(target);
    EXPECT_TRUE(t->get_pg_log().get_log().log.empty())
      << "Target log should be rewound to empty";
    EXPECT_EQ(t->get_pg_log().get_missing().num_missing(), 2u)
      << "Target should be missing obj_head and obj_clone";
    // reset_complete_to() on an empty-but-missing log must lower last_complete
    // below last_update; this is the direct fix assertion (tracker 68649).
    EXPECT_LT(t->get_info().last_complete, t->get_info().last_update)
      << "bug 68649: reset_complete_to must lower last_complete on empty log";
  }

  // Raise the async-recovery cost so the child peers with the target as a full
  // acting member; avoids pg_temp churn and matches the real incident (osd.11).
  g_ceph_context->_conf.set_val("osd_async_recovery_min_cost", "100");
  g_ceph_context->_conf.apply_changes(nullptr);

  // Phase 6: PG split — child inherits the empty log + missing(2).
  split_pg();

  auto* child_target = get_child_peering_state(target);
  EXPECT_TRUE(child_target->get_pg_log().get_log().log.empty())
    << "Child target log should be empty after split";
  EXPECT_EQ(child_target->get_pg_log().get_missing().num_missing(), 2u)
    << "Child target should inherit missing(2)";

  // Phase 7: assert that the primary retains peer_missing[target] entries for
  // the two affected objects.  This is the shared precondition consulted by
  // both is_degraded_or_backfilling_object() (which blocks the op for full
  // acting peers) and should_send_op() (which ships an empty op to
  // async-recovery targets).  Without the fix, GetMissing's identical-log
  // fast-path clears peer_missing[target] and neither gate fires, causing a
  // clone write to reach a shard that is missing the object → ENOENT.
  auto* child_primary = get_child_peering_state(0);
  auto primary_has_peer_missing_entry = [&](const hobject_t& soid) -> bool {
    if (child_primary->get_pg_log().get_missing().get_items().count(soid)) {
      return true;
    }
    for (const auto& peer : child_primary->get_acting_recovery_backfill()) {
      if (peer == child_primary->get_primary()) {
        continue;
      }
      auto pm = child_primary->get_peer_missing().find(peer);
      if (pm != child_primary->get_peer_missing().end() &&
          pm->second.is_missing(soid)) {
        return true;
      }
    }
    return false;
  };

  const hobject_t head = make_test_object("obj_head");
  const hobject_t clone = make_test_object("obj_clone");
  ASSERT_EQ(child_target->get_pg_log().get_missing().num_missing(), 2u);
  EXPECT_TRUE(primary_has_peer_missing_entry(head))
    << "bug 68649: peer_missing[target] cleared by GetMissing identical-log "
       "fast-path; primary would forward a write to obj_head to a shard that "
       "is missing the object -> ENOENT in BlueStore";
  EXPECT_TRUE(primary_has_peer_missing_entry(clone))
    << "bug 68649: peer_missing[target] cleared by GetMissing identical-log "
       "fast-path; primary would forward a write to obj_clone to a shard that "
       "is missing the object -> ENOENT in BlueStore";

  // cfg_async_recovery, cfg_trim_min, and cfg_trim_max restore automatically
  // via ScopedConfig destructors at function exit.
}

/**
 * DivergentLogRewindThenNewInterval
 *
 * Companion to DivergentLogRewindThenSplit that confirms the bug is not
 * specific to a PG split: any subsequent interval where the corrupt target
 * re-advertises last_complete == last_update triggers the same GetMissing
 * identical-log fast-path.
 */
TEST_P(TestECFailoverWithPeering, DivergentLogRewindThenNewInterval) {
  if (m < 2 || k < 3) {
    GTEST_SKIP() << "DivergentLogRewindThenNewInterval requires k>=3 and m>=2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // ScopedConfig guards restore these to their original values on test exit,
  // even if the test aborts early via ASSERT_*.
  ScopedConfig cfg_async_recovery("osd_async_recovery_min_cost", "0");
  ScopedConfig cfg_trim_min("osd_pg_log_trim_min", "1");
  ScopedConfig cfg_trim_max("osd_pg_log_trim_max", "1000");
  osdmap->set_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT);

  const int target = 1;
  const pg_shard_t target_shard(target, shard_id_t(target));
  const size_t data_size = stripe_unit * k;
  const std::string pa(data_size, 'A'), pb(data_size, 'B');

  // Phase 1: commit the objects, then build a high log tail T.
  create_and_write_verify("obj_head", pa);
  create_and_write_verify("obj_clone", pa);
  create_and_write_verify("trigger", pa);
  enable_log_trimming = true;
  set_target_pg_log_entries(1);
  for (int i = 0; i < 10; ++i) {
    write_verify("obj_head", 0, pa, data_size);
    write_verify("obj_clone", 0, pa, data_size);
  }

  // Phase 2: target misses a trigger write; rejoins as async-recovery (!is_acting).
  mark_osd_down(target);
  write_verify("trigger", 0, pb, data_size);
  mark_osd_up(target);
  ASSERT_FALSE(get_peering_state(0)->is_acting(target_shard));

  // Phase 3: blocked writes; target rolls them forward (crt→head), non-rollbackable.
  const int blocked = k + 1;
  suspend_primary_to_osd(blocked);
  ASSERT_EQ(-EINPROGRESS, write("obj_head", 0, pb, data_size));
  ASSERT_EQ(-EINPROGRESS, write("obj_clone", 0, pb, data_size));

  // Phase 4: recover the pre-existing missing so last_complete reaches head.
  run_recovery("trigger", target == 0, pb);
  set_stall_recovery_reservations(true);

  // Phase 5: interval change rewinds the target to an empty log with missing(2).
  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked);
  event_loop->run_until_idle();
  {
    auto* t = get_peering_state(target);
    ASSERT_TRUE(t->get_pg_log().get_log().log.empty());
    ASSERT_EQ(t->get_pg_log().get_missing().num_missing(), 2u);
  }

  // Phase 6: plain new interval (no split).
  g_ceph_context->_conf.set_val("osd_async_recovery_min_cost", "100");
  g_ceph_context->_conf.apply_changes(nullptr);
  advance_epoch();

  // Phase 7: same peer_missing gate as DivergentLogRewindThenSplit.
  // After raising osd_async_recovery_min_cost to 100 above, the target is
  // a full acting peer (not async-recovery) in this interval, so
  // is_degraded_or_backfilling_object() is what guards the write.  The
  // underlying invariant in both cases is identical: peer_missing[target]
  // must contain the soid.
  auto* primary = get_peering_state(0);
  auto primary_has_peer_missing_entry = [&](const hobject_t& soid) -> bool {
    if (primary->get_pg_log().get_missing().get_items().count(soid)) {
      return true;
    }
    for (const auto& peer : primary->get_acting_recovery_backfill()) {
      if (peer == primary->get_primary()) {
        continue;
      }
      auto pm = primary->get_peer_missing().find(peer);
      if (pm != primary->get_peer_missing().end() &&
          pm->second.is_missing(soid)) {
        return true;
      }
    }
    return false;
  };

  const hobject_t head = make_test_object("obj_head");
  const hobject_t clone = make_test_object("obj_clone");
  EXPECT_TRUE(primary_has_peer_missing_entry(head))
    << "bug 68649: peer_missing[target] cleared by GetMissing identical-log "
       "fast-path; primary would forward a write to obj_head to a shard that "
       "is missing the object -> ENOENT in BlueStore";
  EXPECT_TRUE(primary_has_peer_missing_entry(clone))
    << "bug 68649: peer_missing[target] cleared by GetMissing identical-log "
       "fast-path; primary would forward a write to obj_clone to a shard that "
       "is missing the object -> ENOENT in BlueStore";

  // cfg_async_recovery, cfg_trim_min, and cfg_trim_max restore automatically
  // via ScopedConfig destructors at function exit.
}

/**
 * TEST: ECRollbackShardVersions
 *
 * Verifies that shard_versions is handled correctly through a partial-write
 * rollback and a subsequent partial-write recovery push.
 *
 * Write history (stripe_unit = S, k >= 3):
 *
 *   vA: full write  -- shard_versions = {}
 *   vB: partial, skip shard 1 (offset (2%k)*S, len (k-1)*S)
 *           primary OI: OI = {vB, sv={1=vA}}
 *           shard 1 OI: OI = {vA, sv={}}
 *           shard 2 OI: OI = {vB, sv={1=vA}}
 *   vC: partial, skip shard 2 (offset (3%k)*S, len (k-1)*S)
 *           primary OI: OI = {vC, sv={2=vB}}
 *           shard 1 OI: OI = {vC, sv={2=vB}} (caught up)
 *           shard 2 OI: OI = {vB, sv={1=vA}} (now behind)
 *
 * Step 4: attempt full write vD with the parity shard (shard k+m-1) blocked.
 * Then drop shard k to open a new peering interval.
 * vD is rolled back on every shard that received it.
 * The new interval recovers shard 2 (which the primary knows is at vB) via the
 * partial-write recovery push in ECCommon.cc:
 *
 *   recovery push to shard 2: oi = {vC, sv={2=vB}}
 *                              set oi.version = vB
 *                              erase_if(sv[x] >= vB) => removes {2=vB}
 *                   result: shard 2 OI = {vB, sv={}}
 *
 * Note on technical inaccuracy: the recovery push gives shard 2
 * shard_versions={} rather than what was truly on-disk before vC ({1=vA})
 * as it has to build using the knowledge from the primary rather than what
 * would have existed on shard 2 at the time.
 *
 * Step 5: restore shard 1, then drop/recover shard 2 again to confirm
 * the recovery push produces the same clean state a second time.
 *
 * Requires k >= 3 so shards 0, 1, and 2 are distinct data shards.
 */
TEST_P(TestECFailoverWithPeering, ECRollbackShardVersions) {
  if (!(pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "ECRollbackShardVersions requires optimized EC";
  }
  if (k < 3) {
    GTEST_SKIP() << "ECRollbackShardVersions requires k >= 3";
  }
  if (m < 2) {
    GTEST_SKIP() << "ECRollbackShardVersions requires m >= 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
    const std::string obj_name = "test_rollback_shard_versions";
  const size_t object_size = stripe_unit * k * 2;

  // Helper: print version and shard_versions for every live shard.
  auto print_shard_versions = [&](const std::string& label) {
    std::cout << label << std::endl;
    for (int shard_id : live_shards()) {
      object_info_t oi = read_shard_object_info(obj_name, shard_id);
      std::cout << "  shard " << shard_id << ": v=" << oi.version;
      if (oi.shard_versions.empty()) {
        std::cout << " sv={}";
      } else {
        std::cout << " sv={";
        bool first = true;
        for (auto& [sid, sv] : oi.shard_versions) {
          if (!first) std::cout << ", ";
          std::cout << sid << "=" << sv;
          first = false;
        }
        std::cout << "}";
      }
      std::cout << std::endl;
    }
  };

  create_and_write_verify(obj_name, std::string(object_size, 'A'));
  print_shard_versions("After write A (all shards):");

  // Write B: partial, skips shard 1.
  int result = write(obj_name,
                     (2 % k) * stripe_unit,
                     std::string((k - 1) * stripe_unit, 'B'),
                     object_size);
  ASSERT_EQ(0, result);
  eversion_t vB = read_shard_object_info(obj_name, 0).version;
  print_shard_versions("After write B (excl shard 1):");

  // Write C: partial, skips shard 2.  After this the primary OI must
  // record shard 2 as stale at vB.
  result = write(obj_name,
                 (3 % k) * stripe_unit,
                 std::string((k - 1) * stripe_unit, 'C'),
                 object_size);
  ASSERT_EQ(0, result);
  eversion_t vC = read_shard_object_info(obj_name, 0).version;
  print_shard_versions("After write C (excl shard 2):");

  // Verify the accumulated shard_versions on the primary after writes B and C.
  {
    object_info_t oi = read_shard_object_info(obj_name, 0);
    ASSERT_EQ(oi.version, vC);
    ASSERT_EQ(oi.shard_versions,
              (std::map<shard_id_t, eversion_t>{{shard_id_t(2), vB}}))
      << "After writes B and C the primary must record shard 2 as stale at vB";
  }

  // Drop a separate coding shard (interval_trigger_shard=k) to open a new
  // peering interval, blocking the last coding shard (blocked_shard=k+m-1)
  // so write D cannot commit before the interval changes.
  const int interval_trigger_shard = k;
  const int blocked_shard = k + m - 1;
  suspend_primary_to_osd(blocked_shard);
  result = write(obj_name, 0, std::string(object_size, 'D'), object_size);
  ASSERT_EQ(-EINPROGRESS, result);
  mark_osd_down(interval_trigger_shard);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();
  ASSERT_TRUE(all_shards_active());
  print_shard_versions("After write D + rollback on shard 2:");

  // After the new interval has started and vD is rolled back, shard 2 is
  // recovered via the partial-write recovery push.
  // The recovery push sets oi.version = vB and runs erase_if, yielding
  // shard_versions={}. This is an accepted difference to what was on disk
  // as we are recovering based on the primary's shard versions at the point
  // before the rollback.
  for (int shard_id : live_shards()) {
    if (shard_id == interval_trigger_shard) continue;
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 2) {
      EXPECT_EQ(oi.version, vB);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard 2 recovered to vB; shard_versions={}";
    } else {
      EXPECT_EQ(oi.version, vC);
      EXPECT_EQ(oi.shard_versions,
                (std::map<shard_id_t, eversion_t>{{shard_id_t(2), vB}}));
    }
  }

  mark_osd_up(interval_trigger_shard);
  event_loop->run_until_idle();
  print_shard_versions("After recovery of interval_trigger_shard:");

  // Drop and recover shard 2 again: the recovery push must produce the
  // same clean result.
  mark_osd_down(2);
  event_loop->run_until_idle();
  mark_osd_up(2);
  event_loop->run_until_idle();
  ASSERT_TRUE(all_shards_active());
  print_shard_versions("After recovery of shard 2 (step 5):");

  for (int shard_id : live_shards()) {
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 2) {
      EXPECT_EQ(oi.version, vB);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard 2 recovered to vB; shard_versions={}";
    } else {
      EXPECT_EQ(oi.version, vC);
      EXPECT_EQ(oi.shard_versions,
                (std::map<shard_id_t, eversion_t>{{shard_id_t(2), vB}}));
    }
  }

  std::cout << "=== ECRollbackShardVersions completed successfully ===" << std::endl;
}

/**
 * TEST: ECRollbackPreservesOlderShardVersions
 *
 * Specifically verifies that the erase_if in ECCommon.cc (partial-write
 * recovery push) preserves shard_versions entries that are OLDER than the
 * shard being recovered, i.e. that the condition is ">=" not "always clear".
 *
 * This test is the minimal case that distinguishes erase_if(kv.second >= v)
 * from a simple shard_versions.clear(): with clear() the older entry for
 * shard 2 would be wrongly discarded; with erase_if it is kept.
 *
 * Write history (stripe_unit = S, k >= 4, m >= 2):
 *
 *   vA: full write  -- shard_versions = {}
 *
 *   vB: single-chunk partial at offset 3*S (raw shard 3 only)
 *       written shards: {0(primary), 3, parities}
 *       non-written non-primaries: {1, 2, ..., k-1} except {3}
 *       (OI examples below shown for k=4)
 *           primary OI: OI = {vB, sv={1=vA, 2=vA}}
 *           shard 1 OI: OI = {vA, sv={}}
 *           shard 2 OI: OI = {vA, sv={}}
 *           shard 3 OI: OI = {vB, sv={1=vA, 2=vA}}
 *
 *   vC: single-chunk partial at offset 1*S (raw shard 1 only)
 *       written shards: {0(primary), 1, parities}
 *       shard 1 entry erased; shard 2 still stale (already-out-of-date path);
 *       shard 3 is now newly stale: shard_versions[3] = prior_version = vB
 *           primary OI: OI = {vC, sv={2=vA, 3=vB}}
 *           shard 1 OI: OI = {vC, sv={2=vA, 3=vB}}
 *           shard 2 OI: OI = {vA, sv={}}
 *           shard 3 OI: OI = {vB, sv={1=vA, 2=vA}}
 *
 *   attempt full write vD with the parity shard (shard k+m-1) blocked.
 *       Then drop shard k to open a new peering interval.
 *       vD is rolled back on every shard that received it.
 *       The new interval recovers shard 3 (which the primary knows is at vB)
 *       via the partial-write recovery push in ECCommon.cc:
 *
 *   recovery push to shard 3: oi = {vC, sv={2=vA, 3=vB}}
 *                              set oi.version = vB
 *                              erase_if(sv[x] >= vB):
 *                                removes {3=vB} because (vB >= vB)
 *                                keeps {2=vA} because (vA < vB)
 *                   result: shard 3 OI = {vB, sv={2=vA}}
 *
 *
 *
 * Requires k >= 4 (so single-chunk writes skip exactly the intended two
 * non-primaries) and m >= 2 (for the two distinct coding shards needed for
 * the blocked-write/interval-trigger trick).
 */
TEST_P(TestECFailoverWithPeering, ECRollbackPreservesOlderShardVersions) {
  if (!(pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS)) {
    GTEST_SKIP() << "ECRollbackPreservesOlderShardVersions requires optimized EC";
  }
  if (k < 4) {
    GTEST_SKIP() << "ECRollbackPreservesOlderShardVersions requires k >= 4";
  }
  if (m < 2) {
    GTEST_SKIP() << "ECRollbackPreservesOlderShardVersions requires m >= 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";
  const std::string obj_name = "test_rollback_preserves_older";
  const size_t object_size = stripe_unit * k * 2;

  // Helper: print version and shard_versions for every live shard.
  auto print_shard_versions = [&](const std::string& label) {
    std::cout << label << std::endl;
    for (int shard_id : live_shards()) {
      object_info_t oi = read_shard_object_info(obj_name, shard_id);
      std::cout << "  shard " << shard_id << ": v=" << oi.version;
      if (oi.shard_versions.empty()) {
        std::cout << " sv={}";
      } else {
        std::cout << " sv={";
        bool first = true;
        for (auto& [sid, sv] : oi.shard_versions) {
          if (!first) std::cout << ", ";
          std::cout << sid << "=" << sv;
          first = false;
        }
        std::cout << "}";
      }
      std::cout << std::endl;
    }
  };

  create_and_write_verify(obj_name, std::string(object_size, 'A'));
  eversion_t vA = read_shard_object_info(obj_name, 0).version;
  print_shard_versions("After write A (full, all shards):");

  // Write B: single-chunk write touching only raw shard 3 (offset 3*S).
  // Non-written non-primaries are all data shards except 0 and 3,
  // i.e. shards 1, 2, and (for k>4) 4..k-1.
  int result = write(obj_name,
                     3 * stripe_unit,
                     std::string(stripe_unit, 'B'),
                     object_size);
  ASSERT_EQ(0, result);
  eversion_t vB = read_shard_object_info(obj_name, 0).version;
  print_shard_versions("After write B (shard 3 only):");

  for (int shard_id : live_shards()) {
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 0 || shard_id == 3 || shard_id >= k) {
      // Build expected shard_versions: every data shard except primary (0)
      // and shard 3 was skipped by write B and is stale at vA.
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      EXPECT_EQ(oi.version, vB);
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "After write B: all non-primary data shards except 3 should be stale at vA";
    } else {
      EXPECT_EQ(oi.version, vA);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard " << shard_id << ": shard_versions={}";
    }
  }

  // Write C: single-chunk write touching only raw shard 1 (offset 1*S).
  // Shard 1's entry is erased (caught up); shard 3 is newly stale at vB;
  // all other previously-skipped shards (2, 4..k-1) carry forward at vA.
  result = write(obj_name,
                 1 * stripe_unit,
                 std::string(stripe_unit, 'C'),
                 object_size);
  ASSERT_EQ(0, result);
  eversion_t vC = read_shard_object_info(obj_name, 0).version;
  print_shard_versions("After write C (shard 1 only):");

  for (int shard_id : live_shards()) {
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 0 || shard_id == 1 || shard_id >= k) {
      // skipped_by_B minus shard 1 (caught up), plus shard 3 (newly stale at vB)
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 1 && s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      expected_shard_versions[shard_id_t(3)] = vB;
      EXPECT_EQ(oi.version, vC);
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "After write C: shard 3 should be stale at vB, remaining skipped shards at vA";
    } else if (shard_id == 3) {
      // shard 3 was not written in C; it still holds its write-B OI
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      EXPECT_EQ(oi.version, vB);
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "After write C: shard 3 should still hold its write-B OI";
    } else {
      EXPECT_EQ(oi.version, vA);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard " << shard_id << ": shard_versions={}";
    }
  }

  // Attempt write D (full), blocked so it cannot commit.  Drop a separate
  // coding shard (interval_trigger_shard=k) to open a new peering interval,
  // forcing vD to be rolled back on shard 3 (and all others that received it).
  // The new interval immediately recovers shard 3 via the ECCommon.cc
  // partial-write push path (same mechanism as ECRollbackShardVersions).
  const int interval_trigger_shard = k;      // first coding shard -- gets dropped
  const int blocked_shard = k + m - 1;       // last coding shard -- ack is blocked
  suspend_primary_to_osd(blocked_shard);
  result = write(obj_name, 0, std::string(object_size, 'D'), object_size);
  ASSERT_EQ(-EINPROGRESS, result);
  mark_osd_down(interval_trigger_shard);
  unsuspend_primary_to_osd(blocked_shard);
  event_loop->run_until_idle();
  ASSERT_TRUE(all_shards_active());
  print_shard_versions("After write D + rollback + recovery of shard 3:");

  // Key assertion: shard 3 is recovered to vB via the partial-write push
  // path, and the entry for shard 2 (at vA < vB) must be PRESERVED by
  // erase_if.  With a naive clear() the result would be {vB, sv={}}.
  for (int shard_id : live_shards()) {
    if (shard_id == interval_trigger_shard) continue;
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 0 || shard_id == 1 || shard_id >= k) {
      // Same sv as written shards after write C: skipped-by-B minus shard 1, plus {3=vB}
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 1 && s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      expected_shard_versions[shard_id_t(3)] = vB;
      EXPECT_EQ(oi.version, vC);
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "After recovery: shard should be at vC";
    } else if (shard_id == 3) {
      // erase_if removes {3=vB} (vB >= vB), keeps remaining skipped-by-B entries (< vB)
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 1 && s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      EXPECT_EQ(oi.version, vB)
        << "Shard 3 should be recovered to vB (its version per shard_versions)";
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "erase_if must keep skipped-by-B entries (vA < vB); clear() would wrongly drop them";
    } else {
      EXPECT_EQ(oi.version, vA);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard " << shard_id << ": shard_versions={}";
    }
  }

  // Restore interval_trigger_shard; all shards should now be at vC.
  mark_osd_up(interval_trigger_shard);
  event_loop->run_until_idle();
  ASSERT_TRUE(all_shards_active());
  print_shard_versions("After restoring interval_trigger_shard:");

  for (int shard_id : live_shards()) {
    object_info_t oi = read_shard_object_info(obj_name, shard_id);
    if (shard_id == 0 || shard_id == 1 || shard_id >= k) {
      // Same sv as written shards after write C: skipped-by-B minus shard 1, plus {3=vB}
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 1 && s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      expected_shard_versions[shard_id_t(3)] = vB;
      EXPECT_EQ(oi.version, vC);
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "After restoring interval_trigger_shard: shard should be at vC";
    } else if (shard_id == 3) {
      // erase_if removes {3=vB} (vB >= vB), keeps remaining entries which are < vB
      std::map<shard_id_t, eversion_t> expected_shard_versions;
      for (int s = 1; s < k; ++s) {
        if (s != 1 && s != 3) {
          expected_shard_versions[shard_id_t(s)] = vA;
        }
      }
      EXPECT_EQ(oi.version, vB)
        << "Shard 3 should be recovered to vB (its version per shard_versions)";
      EXPECT_EQ(oi.shard_versions, expected_shard_versions)
        << "erase_if must keep skipped-by-B entries (vA < vB); clear() would wrongly drop them";
    } else {
      EXPECT_EQ(oi.version, vA);
      EXPECT_TRUE(oi.shard_versions.empty())
        << "shard " << shard_id << ": shard_versions={}";
    }
  }

  std::cout << "=== ECRollbackPreservesOlderShardVersions completed successfully ===" << std::endl;
}

/**
 * RollbackTruncate*
 *
 * Roll back a divergent op that truncates an object to a size that ends part
 * way through a page of the first shard, optionally writing to the object in
 * the same op. Rollback must restore the data that the truncate removed,
 * including the rest of the page holding the new end, which the truncate
 * zeroes. The truncate leaves a partial stripe at the new end, so the op also
 * rewrites the parity, which must be restored too.
 */
TEST_P(TestECFailoverWithPeering, RollbackTruncate) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t truncate_to = sw + stripe_unit / 2 + 1;
  rollback_truncate_and_write("rollback_truncate",
                              8 * sw + 3 * stripe_unit, truncate_to, {});
}

// Write below the new end, ending at it.
TEST_P(TestECFailoverWithPeering, RollbackTruncateAndWriteBelowNewEnd) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t truncate_to = sw + stripe_unit / 2 + 1;
  rollback_truncate_and_write("rollback_truncate_below",
                              8 * sw + 3 * stripe_unit, truncate_to,
                              {{truncate_to - stripe_unit / 4, stripe_unit / 4}});
}

// Write straddling the new end.
TEST_P(TestECFailoverWithPeering, RollbackTruncateAndWriteAcrossNewEnd) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t truncate_to = sw + stripe_unit / 2 + 1;
  rollback_truncate_and_write("rollback_truncate_across",
                              8 * sw + 3 * stripe_unit, truncate_to,
                              {{truncate_to - stripe_unit / 4, stripe_unit / 2}});
}

// Write starting just above the new end, in the page that holds it.
TEST_P(TestECFailoverWithPeering, RollbackTruncateAndWriteAboveNewEnd) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t truncate_to = sw + stripe_unit / 2 + 1;
  rollback_truncate_and_write("rollback_truncate_above",
                              8 * sw + 3 * stripe_unit, truncate_to,
                              {{truncate_to + 7, stripe_unit}});
}

// Write inside the truncated range, stripes above the new end.
TEST_P(TestECFailoverWithPeering, RollbackTruncateAndWriteInTruncatedRange) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t truncate_to = sw + stripe_unit / 2 + 1;
  rollback_truncate_and_write("rollback_truncate_in_range",
                              8 * sw + 3 * stripe_unit, truncate_to,
                              {{4 * sw + 7, stripe_unit}});
}

/**
 * RollbackTruncateUp
 *
 * Roll back a divergent op that truncates an object to a larger size. The
 * rollback truncates each shard back to its old size, which differs between
 * shards.
 */
TEST_P(TestECFailoverWithPeering, RollbackTruncateUp) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t object_size = 5 * sw + stripe_unit + 123;
  run_rollback({{"rollback_truncate_up",
                 {{object_size, {}, {{Truncate(object_size + sw + 77)}}}}}},
               1, get_shard(k + m - 1));
}

/**
 * TruncateAndWriteInPage, WritesInPageAboveEnd
 *
 * An op that leaves a gap between two extents of a shard within a page, here
 * between the part of a page that a truncate keeps and a write further into
 * that page, or between two writes to a page above the end of the object,
 * must keep the data on either side of the gap and zero the gap.
 */
TEST_P(TestECFailoverWithPeering, TruncateAndWriteInPage) {
  const uint64_t sw = k * stripe_unit;
  run_forward({{"truncate_and_write_in_page",
                {{5 * sw + stripe_unit + 123, {}, {{Truncate(1), Write(8, 50)}}}}}});
}

TEST_P(TestECFailoverWithPeering, WritesInPageAboveEnd) {
  const uint64_t sw = k * stripe_unit;
  const uint64_t object_size = 5 * sw + stripe_unit + 123;
  const uint64_t page = ECUtil::align_next(object_size);
  run_forward({{"writes_in_page_above_end",
                {{object_size, {}, {{Write(page + 10, 10), Write(page + 100, 10)}}}}}});
}

/**
 * ECZoneRecoveryTest - Test zone-level EC recovery scenario (zone 0 fails first)
 *
 * This test verifies the EC recovery mechanism at the zone level by:
 * 1. Writing and verifying an object with pattern A
 * 2. Failing all OSDs in zone 0 (simulating zone failure)
 * 3. Writing and verifying pattern B (overwrite with zone 0 down)
 * 4. Bringing zone 0 OSDs back up
 * 5. Running recovery to sync zone 0 with the new data
 * 6. Reading data - should get pattern B (latest write)
 * 7. Failing all OSDs in zone 1
 * 8. Reading data again - should still get pattern B (from recovered zone 0)
 *
 * This test only runs for multi-zone configurations (num_zones > 1).
 */
TEST_P(TestECFailoverWithPeering, ECZoneRecoveryTest) {
  // Skip test if zones are not configured or only one zone
  if (num_zones != 2) {
    GTEST_SKIP() << "ECZoneRecoveryTest requires num_zones == 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Run test with zone 0 failing first
  run_zone_recovery_test(0, "zone0_first");
}

/**
 * ECZoneRecoveryTestReverse - Test zone-level EC recovery scenario (zone 1 fails first)
 *
 * This test verifies the EC recovery mechanism at the zone level by:
 * 1. Writing and verifying an object with pattern A
 * 2. Failing all OSDs in zone 1 (simulating zone failure)
 * 3. Writing and verifying pattern B (overwrite with zone 1 down)
 * 4. Bringing zone 1 OSDs back up
 * 5. Running recovery to sync zone 1 with the new data
 * 6. Reading data - should get pattern B (latest write)
 * 7. Failing all OSDs in zone 0
 * 8. Reading data again - should still get pattern B (from recovered zone 1)
 *
 * This test only runs for multi-zone configurations (num_zones > 1).
 */
TEST_P(TestECFailoverWithPeering, ECZoneRecoveryTestReverse) {
  // Skip test if zones are not configured or only one zone
  if (num_zones != 2) {
    GTEST_SKIP() << "ECZoneRecoveryTestReverse requires num_zones == 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Run test with zone 1 failing first (opposite order)
  run_zone_recovery_test(1, "zone1_first");
}

/**
 * ECZoneRecoveryPartialWriteTest - Test zone-level EC recovery with partial writes
 *
 * This test verifies the EC recovery mechanism at the zone level when partial
 * writes are performed during degraded mode. The test:
 * 1. Writes and verifies an object with pattern A (full stripe)
 * 2. Fails all OSDs in zone 0 (simulating zone failure)
 * 3. Writes and verifies pattern B as a PARTIAL write (half stripe) with zone 0 down
 * 4. Brings zone 0 OSDs back up
 * 5. Runs recovery to sync zone 0 with the partial write
 * 6. Reads data - should get pattern B for the partial region and pattern A for remainder
 * 7. Fails all OSDs in zone 1
 * 8. Reads data again - should still get the correct partial write (from recovered zone 0)
 *
 * This test only runs for multi-zone configurations (num_zones > 1).
 */
TEST_P(TestECFailoverWithPeering, ECZoneRecoveryPartialWriteTest) {
  // Skip test if zones are not configured or only one zone
  if (num_zones != 2) {
    GTEST_SKIP() << "ECZoneRecoveryPartialWriteTest requires num_zones == 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Test with a partial write size (half of a full stripe)
  size_t partial_write_size = (stripe_unit * k) / 2;

  // Run test with zone 0 failing first and a partial write
  run_zone_recovery_test(0, "zone0_partial", partial_write_size);
}

TEST_P(TestECFailoverWithPeering, ECZoneRecoveryPartialWriteTestReverse) {
  // Skip test if zones are not configured or only one zone
  if (num_zones != 2) {
    GTEST_SKIP() << "ECZoneRecoveryPartialWriteTest requires num_zones == 2";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  // Test with a partial write size (half of a full stripe)
  size_t partial_write_size = (stripe_unit * k) / 2;

  // Run test with zone 0 failing first and a partial write
  run_zone_recovery_test(1, "zone1_partial", partial_write_size);
}

/**
 * ECMinAvailableTest - Test minimum available shards for PG activation
 *
 * This test verifies that a PG does not go active when too many shards
 * are offline in one zone, even though the other zone is complete. In
 * healthy stretch mode min_size applies to every zone, so each zone
 * tolerates k+m-min_size failures. The test:
 * 1. Writes an object
 * 2. Takes the tolerated number of shards offline in zone 0, starting at
 *    shard 1
 * 3. Takes an additional shard offline in zone 0 - PG should NOT go active
 * 4. Takes shard k+m+1 offline (from zone 1)
 * 5. Brings back shard 1
 * 6. Asserts there is no recovery scheduled
 *
 * This test only runs for multi-zone configurations (num_zones > 1).
 */
TEST_P(TestECFailoverWithPeering, ECMinAvailableTest) {
  // Skip test if zones are not configured or only one zone
  if (num_zones <= 1) {
    GTEST_SKIP() << "ECMinAvailableTest requires num_zones > 1";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_min_available";
  const size_t data_size = stripe_unit * k;  // One full stripe
  std::string test_data(data_size, 'X');

  // Get min_size from the pool
  const pg_pool_t* pool = osdmap->get_pg_pool(pool_id);
  ASSERT_NE(pool, nullptr);
  unsigned int min_size = pool->min_size;
  const int tolerated = k + m - min_size;
  ASSERT_GE(tolerated, 1);

  std::cout << "\n=== Testing minimum available shards (k=" << k
            << ", m=" << m << ", zones=" << num_zones
            << ", min_size=" << min_size << ") ===" << std::endl;

  // Step 1: Write an object
  std::cout << "Step 1: Writing object" << std::endl;
  create_and_write_verify(obj_name, test_data);

  // Step 2: Take the tolerated number of shards offline in zone 0
  std::cout << "Step 2: Taking " << tolerated << " shards offline in zone 0, starting at shard 1" << std::endl;
  std::vector<int> failed_shards_zone0;
  for (int i = 1; i <= tolerated; i++) {
    failed_shards_zone0.push_back(i);
  }
  mark_osds_down(failed_shards_zone0);

  // Zone 0 now has exactly min_size shards, so PG should still be active
  ASSERT_TRUE(all_shards_active())
    << "PG should still be active with " << tolerated << " shards down in zone 0";

  // Step 3: Take an additional shard offline in zone 0
  int additional_shard_zone0 = tolerated + 1;
  std::cout << "Step 3: Taking additional shard " << additional_shard_zone0
            << " offline in zone 0" << std::endl;
  mark_osd_down(additional_shard_zone0);

  // Zone 0 is now below min_size, so PG should NOT be active
  std::cout << "Step 3: Checking that PG is NOT active" << std::endl;
  ASSERT_FALSE(all_shards_active())
    << "PG should NOT be active with " << (tolerated + 1) << " shards down in zone 0";

  // Step 4: Take shard k+m+1 offline (first shard in zone 1, after shard k+m which is zone 0's last)
  int shard_zone1 = k + m + 1;
  std::cout << "Step 4: Taking shard " << shard_zone1 << " offline (zone 1)" << std::endl;
  mark_osd_down(shard_zone1);

  // PG should still not be active
  ASSERT_FALSE(all_shards_active())
    << "PG should still NOT be active after taking zone 1 shard offline";

  // Step 5: Bring back shard 1; zone 0 is back at min_size and zone 1 is
  // within its tolerated failures.
  std::cout << "Step 5: Bringing shard 1 back online" << std::endl;
  mark_osd_up(1);

  // Step 6: Assert there is no recovery scheduled
  // After bringing shard 1 back, zone 0 has min_size shards again
  // (shard 0, shard 1, and shards tolerated+2 to k+m-1)
  // The PG should become active, but since shard 1 was down during the write,
  // it should be marked for recovery
  std::cout << "Step 6: Checking recovery state" << std::endl;

  // Get the current primary
  int current_primary = get_primary_shard_from_osdmap();
  ASSERT_GE(current_primary, 0) << "Should have a valid primary";

  auto primary_ps = get_primary_test_pg()->get_peering_state();

  // The headline assertion this test exists for: after bringing shard 1
  // back, the PG must actually be active, or none of the peer_missing
  // checking below means anything.
  ASSERT_TRUE(primary_ps->is_active())
    << "PG should be active after bringing shard 1 back online. State: "
    << primary_ps->get_current_state();

  // Check peer_missing to see if shard 1 has missing objects
  const auto& peer_missing_map = primary_ps->get_peer_missing();

  hobject_t hoid = make_test_object(obj_name);
  pg_shard_t shard1(1, shard_id_t(1));

  auto peer_missing_it = peer_missing_map.find(shard1);
  if (peer_missing_it != peer_missing_map.end()) {
    const pg_missing_t& peer_missing = peer_missing_it->second;
    bool is_missing = peer_missing.is_missing(hoid);

    std::cout << "  Shard 1 missing status for object: " << (is_missing ? "MISSING" : "NOT MISSING") << std::endl;

    // Since shard 1 was down when we wrote the object, it should NOT be missing
    // because we never successfully wrote to it in the first place
    // Recovery should not be scheduled for objects that were never written
    ASSERT_FALSE(is_missing)
      << "Shard 1 should not have the object marked as missing since it was down during write";
  } else {
    std::cout << "  Shard 1 not in peer_missing_map (no recovery needed)" << std::endl;
  }

  std::cout << "=== ECMinAvailableTest completed successfully ===" << std::endl;
}

/**
 * AddNewZoneWhileSingleZone - Test adding a second zone to a single-zone pool.
 *
 * This test is restricted to configurations that start with num_zones == 1.
 * It exercises the full lifecycle of a second zone being added to a running pool:
 *
 * 1. Write an object and verify it via the original single zone.
 * 2. Add a new zone (k+m new OSDs, pool size/num_zones/min_size updated), then
 *    scrub to confirm the pool is consistent with both zones active.
 * 3. Take the original zone offline (mark all k+m original OSDs down, lower
 *    min_size to the new single-zone value).
 * 4. Read / verify the object from the new zone alone, then write a third
 *    object while the original zone is still down, so it has something to
 *    recover.
 * 5. Bring the original zone back online and recover the write it missed
 *    while it was down.
 * 6. Remove the new zone (shrink acting set and pool back to single-zone).
 */
TEST_P(TestECFailoverWithPeering, AddNewZoneWhileSingleZone) {
  // This test targets single-zone pools only.
  if (num_zones != 1) {
    GTEST_SKIP() << "AddNewZoneWhileSingleZone only runs for num_zones == 1";
  }

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  const std::string obj_name = "test_add_zone";
  const std::string obj_name2 = "test_add_zone_2";
  const std::string obj_name3 = "test_add_zone_3";
  const size_t data_size = stripe_unit * k;
  const std::string pattern_a(data_size, 'A');
  const std::string pattern_b(data_size, 'B');
  const std::string pattern_c(data_size, 'C');

  // ------------------------------------------------------------------
  // Step 1: Write and verify via the original zone.
  // ------------------------------------------------------------------
  std::cout << "Step 1: Writing pattern A to original single zone" << std::endl;
  create_and_write_verify(obj_name, pattern_a);
  ASSERT_TRUE(primary_is_clean()) << "Pool should be clean after initial write";

  // ------------------------------------------------------------------
  // Step 2: Add a second zone and scrub.
  //
  // A "zone" in multi-zone EC pools is a replica of the full k+m acting
  // set.  Zone 0 uses OSDs 0..(k+m-1) and zone 1 uses OSDs (k+m)..(2(k+m)-1).
  // We must:
  //   a. Add k+m new OSDs to the OSDMap (they appear as new, up OSDs).
  //   b. Extend the pg_upmap so the new shard positions point at the new OSDs.
  //   c. Update the pool: size, num_zones, min_size, nonprimary_shards.
  //   d. Trigger peering so PeeringState picks up the new acting set.
  // ------------------------------------------------------------------
  std::cout << "Step 2: Adding new zone (OSDs " << (k + m)
            << ".." << (2 * (k + m) - 1) << ")" << std::endl;

  const int zone0_start = 0;
  const int zone1_start = k + m;

  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);

    // 2a. Add k+m new OSDs for zone 1.
    for (int i = zone1_start; i < zone1_start + (k + m); ++i) {
      OSDMapTestHelpers::add_osd(*new_osdmap, i);
      OSDMapTestHelpers::mark_osd_up(*new_osdmap, i);
    }

    // 2b. Build the new acting set: zone 0 first, then zone 1.
    //     For EC pools the pg_upmap lists shard positions in order.
    std::vector<int> new_acting;
    for (int i = zone0_start; i < zone0_start + (k + m); ++i) {
      new_acting.push_back(i);
    }
    for (int i = zone1_start; i < zone1_start + (k + m); ++i) {
      new_acting.push_back(i);
    }

    // 2c. Update pool settings for 2-zone configuration.
    const pg_pool_t* existing = new_osdmap->get_pg_pool(pool_id);
    ceph_assert(existing != nullptr);
    pg_pool_t updated = *existing;
    updated.size = 2 * (k + m);
    updated.num_zones = 2;
    // min_size = num_zones * (k+m) - m
    updated.min_size = 2 * (k + m) - m;
    if (pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) {
      updated.nonprimary_shards = ECUtil::nonprimary_shards(k, m, {}, 2);
    }

    // Apply pool update, pg_upmap extension, and pg_temp clear in a single
    // incremental.  Splitting these into separate epochs would create a
    // transient state where pool.size == 2*(k+m) but pg_temp still has the
    // old k+m entries, causing pgtemp_undo_primaryfirst to assert.
    {
      OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
      inc.fsid = new_osdmap->get_fsid();
      inc.new_pools[pool_id] = updated;
      inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
        new_acting.begin(), new_acting.end());
      // Clear any stale pg_temp; it was sized for the old pool and is now
      // invalid.  Peering will set a new one after activation.
      inc.new_pg_temp[pgid] = mempool::osdmap::vector<int32_t>();
      new_osdmap->apply_incremental(inc);
    }

    update_osdmap_with_peering(new_osdmap);
  }

  // After adding zone 1, all shards across both zones should peer and go active.
  ASSERT_TRUE(all_shards_active())
    << "All shards (both zones) should be active after zone addition";

  // Write a second object now that both zones are active.  This object will
  // be written to both zone 0 and zone 1 shards, so zone 1 holds its data
  // without any backfill and we can read it when zone 0 goes offline.
  // Note: the pool is degraded because obj_name (written before zone 1) is
  // still missing from zone-1 shards pending recovery; do not assert clean.
  std::cout << "Step 2 (write): Writing pattern B to both zones" << std::endl;
  create_and_write_verify(obj_name2, pattern_b);

  // Scrub obj_name2 (just written to both zones, so every shard genuinely
  // has it - unlike obj_name, which predates zone 1 and is still pending
  // backfill onto zone-1 shards, so scrubbing it here would flag legitimate
  // missing-shard degradation as corruption) to confirm the pool is
  // consistent now that both zones are active, as this test's docstring
  // claims step 2 does. This is the actual fix for the gap the previous
  // commit's ASSERT_GT(scrub_object_call_count, 0) demonstrated: nothing
  // here ever called scrub_object() before.
  ASSERT_FALSE(scrub_object(obj_name2))
    << "Scrub should find no corruption in " << obj_name2
    << " with both zones active";

  // This test's own docstring claims step 2 "scrub[s] to confirm the pool
  // is consistent with both zones active" - verify that actually happened
  // (scrub_object_call_count is 0 for a freshly constructed fixture, so
  // this only passes if something in this test body actually scrubbed).
  ASSERT_GT(scrub_object_call_count, 0)
    << "Step 2 should scrub to confirm consistency with both zones active, "
       "as this test's docstring claims, but scrub_object() was never called";

  // ------------------------------------------------------------------
  // Step 3: Take the original zone offline.
  // ------------------------------------------------------------------
  std::cout << "Step 3: Taking original zone (OSDs 0.." << (k + m - 1)
            << ") offline" << std::endl;

  std::vector<int> zone0_osds;
  for (int i = zone0_start; i < zone0_start + (k + m); ++i) {
    zone0_osds.push_back(i);
  }
  mark_osds_down(zone0_osds);

  // With zone 0 gone we are back to a single active zone, so min_size
  // reverts to the single-zone value: (k+m) - m = k.
  set_pool_min_size(static_cast<unsigned>((k + m) - m));

  // Verify the new primary is from zone 1.
  int primary_after_zone0_down = get_primary_shard_from_osdmap();
  ASSERT_GE(primary_after_zone0_down, zone1_start)
    << "Primary should be from zone 1 after zone 0 goes offline";
  ASSERT_LT(primary_after_zone0_down, zone1_start + (k + m))
    << "Primary should be from zone 1 after zone 0 goes offline";

  ASSERT_TRUE(all_shards_active())
    << "Zone 1 shards should be active after zone 0 goes offline";

  // ------------------------------------------------------------------
  // Step 4: Read / verify from zone 1 only.
  // obj_name2 was written when both zones were active, so zone 1 holds it.
  // ------------------------------------------------------------------
  std::cout << "Step 4: Reading object (written to both zones) from zone 1 only" << std::endl;
  verify_object(obj_name2);

  // Write a third object while zone 0 is still down, so that zone 0 has
  // something genuine to recover once it rejoins in step 5. Without this,
  // zone-0 shards would have no missing objects at all (they already have
  // obj_name from step 1, and never received obj_name2), so recovery would
  // have nothing to do and calling it would prove nothing.
  std::cout << "Step 4 (write): Writing pattern C to zone 1 alone while zone 0 is down" << std::endl;
  create_and_write_verify(obj_name3, pattern_c);

  // ------------------------------------------------------------------
  // Step 5: Bring back the original zone and recover.
  // ------------------------------------------------------------------
  std::cout << "Step 5: Bringing original zone back online" << std::endl;
  for (int osd : zone0_osds) {
    mark_osd_up(osd);
  }

  // Restore two-zone min_size.
  set_pool_min_size(static_cast<unsigned>(2 * (k + m) - m));

  ASSERT_TRUE(all_shards_active())
    << "All shards should be active again after zone 0 comes back online";

  // Zone 0 was offline while obj_name3 was written, so every zone-0 OSD
  // should have that object in its missing set.  Run recovery now.
  //
  // This is the actual fix for the gap the previous commit's
  // ASSERT_GT(run_recovery_call_count, 0) demonstrated: nothing here ever
  // called run_recovery() before, and there was nothing to recover anyway
  // since no write happened while zone 0 was down. recover_primary=true
  // because once zone 0's OSDs come back up, the primary reverts to zone 0
  // (its OSDs sort first in the acting set), and that primary is exactly
  // the one that was down and missed the write.
  std::cout << "Step 5 (recovery): Recovering zone 0 after rejoining" << std::endl;
  run_recovery(obj_name3, /*recover_primary=*/true, pattern_c);

  // This test's own docstring (step 5) claims it "recover[s] the missing
  // writes [zone 0] missed while it was down" - verify recovery actually
  // ran (run_recovery_call_count is 0 for a freshly constructed fixture,
  // so this only passes if something in this test body actually recovered).
  ASSERT_GT(run_recovery_call_count, 0)
    << "Step 5 should recover zone 0's missed writes, as this test's "
       "docstring claims, but run_recovery()/run_parallel_recovery() was "
       "never called";

  // ------------------------------------------------------------------
  // Step 6: Remove (delete) the new zone.
  //
  // To delete zone 1 we shrink the acting set back to zone 0 only, and
  // restore single-zone pool settings.
  // ------------------------------------------------------------------
  std::cout << "Step 6: Removing new zone (reverting to single-zone pool)" << std::endl;

  {
    auto new_osdmap = std::make_shared<OSDMap>();
    new_osdmap->deepish_copy_from(*osdmap);

    // Mark zone-1 OSDs as down first (they are being removed).
    for (int i = zone1_start; i < zone1_start + (k + m); ++i) {
      OSDMapTestHelpers::mark_osd_down(*new_osdmap, i);
    }

    // Restore single-zone pool settings.
    const pg_pool_t* existing = new_osdmap->get_pg_pool(pool_id);
    ceph_assert(existing != nullptr);
    pg_pool_t restored = *existing;
    restored.size = k + m;
    restored.num_zones = 1;
    restored.min_size = static_cast<unsigned>((k + m) - m);
    if (pool_flags & pg_pool_t::FLAG_EC_OPTIMIZATIONS) {
      restored.nonprimary_shards = ECUtil::nonprimary_shards(k, m, {}, 1);
    }

    // Shrink pool, pg_upmap, and clear pg_temp in one incremental to avoid a
    // transient epoch where pool.size == k+m but pg_temp still has 2*(k+m)
    // entries, which would cause pgtemp_undo_primaryfirst to assert.
    {
      std::vector<int> zone0_acting;
      for (int i = zone0_start; i < zone0_start + (k + m); ++i) {
        zone0_acting.push_back(i);
      }
      OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
      inc.fsid = new_osdmap->get_fsid();
      inc.new_pools[pool_id] = restored;
      inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
        zone0_acting.begin(), zone0_acting.end());
      // Clear the stale pg_temp from the two-zone epoch.
      inc.new_pg_temp[pgid] = mempool::osdmap::vector<int32_t>();
      new_osdmap->apply_incremental(inc);
    }

    update_osdmap_with_peering(new_osdmap);
  }

  // After removing zone 1, the original zone should become the sole active zone.
  ASSERT_TRUE(all_shards_active())
    << "Zone 0 shards should be active after zone 1 is removed";

  // Final read to confirm data is still accessible from the restored single zone.
  std::cout << "Step 6 (verify): Reading object after zone removal" << std::endl;
  verify_object(obj_name);

  std::cout << "=== AddNewZoneWhileSingleZone test completed successfully ===" << std::endl;
}

// Primary stays in zone 0 while zone 0 holds only k-1 shards: reads, writes
// and recovery must source the missing relative shards from zone 1. A stretch
// pool only gets there in recovery stretch mode, with zone 0 partly back.
TEST_P(TestECFailoverWithPeering, LocalZoneBelowKUsesRemoteZone) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }

  const size_t object_size = stripe_unit * k;
  const std::string full_obj = "test_remote_full";
  const std::string partial_obj = "test_remote_partial";
  const std::string pattern_a(object_size, 'A');

  create_and_write_verify(full_obj, pattern_a);
  create_and_write_verify(partial_obj, pattern_a);

  std::vector<int> failed;
  for (int i = 1; i <= m + 1; i++) {
    failed.push_back(i);
  }
  fail_zone(0);
  mark_osd_up(0);
  for (int osd = m + 2; osd < k + m; osd++) {
    mark_osd_up(osd);
  }
  enter_recovery_stretch_mode();
  ASSERT_EQ(0, get_primary_shard_from_osdmap());
  ASSERT_TRUE(all_shards_active());

  verify_object(full_obj);
  verify_object(partial_obj);

  write_verify(full_obj, 0, std::string(object_size, 'B'), object_size);
  write_verify(partial_obj, stripe_unit, std::string(stripe_unit, 'C'), object_size);
  std::string partial_expected = pattern_a;
  partial_expected.replace(stripe_unit, stripe_unit, std::string(stripe_unit, 'C'));

  for (int osd : failed) {
    mark_osd_up(osd);
  }
  ASSERT_EQ(0, get_primary_shard_from_osdmap());
  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active());
  hobject_t full_hoid = make_test_object(full_obj);
  for (int osd : failed) {
    const auto& pm = primary_ps->get_peer_missing().at(pg_shard_t(osd, shard_id_t(osd)));
    EXPECT_TRUE(pm.is_missing(full_hoid)) << "shard " << osd;
  }

  run_parallel_recovery({full_obj, partial_obj}, false,
                        {std::string(object_size, 'B'), partial_expected});
  for (int osd : failed) {
    const auto& pm = primary_ps->get_peer_missing().at(pg_shard_t(osd, shard_id_t(osd)));
    EXPECT_FALSE(pm.is_missing(full_hoid)) << "shard " << osd;
  }
  EXPECT_FALSE(scrub_object(full_obj));
  EXPECT_FALSE(scrub_object(partial_obj));

  finish_stretch_recovery();
  fail_zone(1);
  ASSERT_LT(get_primary_shard_from_osdmap(), k + m);
  verify_object(full_obj);
  verify_object(partial_obj);
}

// Both copies of the same relative shard miss different writes and are
// recovered together in one recovery op.
TEST_P(TestECFailoverWithPeering, SameRelativeShardMissingInBothZones) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }

  const size_t object_size = stripe_unit * k;
  const int zone0_shard = 1;
  const int zone1_shard = k + m + 1;
  const std::string obj1 = "test_same_rel_obj1";
  const std::string obj2 = "test_same_rel_obj2";

  create_and_write_verify(obj1, std::string(object_size, 'A'));
  mark_osd_down(zone0_shard);
  write_verify(obj1, 0, std::string(object_size, 'B'), object_size);
  mark_osd_down(zone1_shard);
  write_verify(obj1, 0, std::string(object_size, 'C'), object_size);
  create_and_write_verify(obj2, std::string(object_size, 'D'));
  mark_osd_up(zone0_shard);
  mark_osd_up(zone1_shard);

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active());
  for (int shard : {zone0_shard, zone1_shard}) {
    const auto& pm = primary_ps->get_peer_missing().at(pg_shard_t(shard, shard_id_t(shard)));
    EXPECT_TRUE(pm.is_missing(make_test_object(obj1))) << "shard " << shard;
    EXPECT_TRUE(pm.is_missing(make_test_object(obj2))) << "shard " << shard;
  }

  run_parallel_recovery({obj1, obj2}, false,
                        {std::string(object_size, 'C'), std::string(object_size, 'D')});
  for (const std::string& obj : {obj1, obj2}) {
    EXPECT_EQ(read_shard_object_info(obj, 0).version,
              read_shard_object_info(obj, zone0_shard).version);
    EXPECT_EQ(read_shard_object_info(obj, 0).version,
              read_shard_object_info(obj, zone1_shard).version);
    EXPECT_FALSE(scrub_object(obj));
  }

  fail_zone(0);
  verify_object(obj1);
  verify_object(obj2);
}

// A zone-1 nonprimary shard that misses a mix of sub-stripe writes is
// recovered to the per-shard version of the last write to its relative shard.
TEST_P(TestECFailoverWithPeering, Zone1NonPrimaryPartialWriteMissingNeed) {
  if (num_zones != 2 || k < 3) {
    GTEST_SKIP() << "requires num_zones == 2 and k >= 3";
  }

  const size_t object_size = stripe_unit * k;
  const int rel = 2;
  const int target = k + m + rel;
  const pg_shard_t target_shard(target, shard_id_t(target));
  const std::string obj = "test_zone1_partial";
  const std::string untouched_obj = "test_zone1_untouched";
  std::string expected(object_size, 'A');

  create_and_write_verify(obj, expected);
  create_and_write_verify(untouched_obj, expected);

  mark_osd_down(target);
  write_verify(obj, 0, std::string(stripe_unit, 'B'), object_size);
  write_verify(obj, rel * stripe_unit, std::string(stripe_unit, 'C'), object_size);
  const eversion_t rel_write = read_shard_object_info(obj, 0).version;
  write_verify(obj, 0, std::string(stripe_unit, 'D'), object_size);
  const eversion_t last_write = read_shard_object_info(obj, 0).version;
  write_verify(untouched_obj, 0, std::string(stripe_unit, 'E'), object_size);
  mark_osd_up(target);
  expected.replace(0, stripe_unit, std::string(stripe_unit, 'D'));
  expected.replace(rel * stripe_unit, stripe_unit, std::string(stripe_unit, 'C'));

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active());
  const pg_missing_t& pm = primary_ps->get_peer_missing().at(target_shard);
  pg_missing_item item;
  ASSERT_TRUE(pm.is_missing(make_test_object(obj), &item));
  EXPECT_EQ(last_write, item.need);
  EXPECT_FALSE(pm.is_missing(make_test_object(untouched_obj)));

  run_recovery(obj, false, expected);
  object_info_t primary_oi = read_shard_object_info(obj, 0);
  EXPECT_EQ(rel_write, primary_oi.get_version_for_shard(shard_id_t(rel)));
  EXPECT_EQ(rel_write, read_shard_object_info(obj, target).version);
  EXPECT_EQ(read_shard_object_info(obj, rel).version,
            read_shard_object_info(obj, target).version);
  EXPECT_FALSE(scrub_object(obj));
  EXPECT_FALSE(scrub_object(untouched_obj));

  fail_zone(0);
  verify_object(obj);
  verify_object(untouched_obj);
}

// A zone-1 primary issues sub-stripe writes to live zone-0 nonprimary shards,
// then zone 0 takes the primary back and recovers from both zones.
TEST_P(TestECFailoverWithPeering, Zone1PrimaryPartialWritesThenZone0Recovers) {
  if (num_zones != 2 || k < 3) {
    GTEST_SKIP() << "requires num_zones == 2 and k >= 3";
  }

  const size_t object_size = stripe_unit * k;
  const std::string obj = "test_zone1_primary_partial";
  std::string expected(object_size, 'A');

  create_and_write_verify(obj, expected);
  const eversion_t v_create = read_shard_object_info(obj, 0).version;

  std::vector<int> zone0_primaries = {0};
  for (int i = k; i < k + m; i++) {
    zone0_primaries.push_back(i);
  }
  fail_zone(0);
  for (int osd = 1; osd < k; osd++) {
    mark_osd_up(osd);
  }
  enter_recovery_stretch_mode();
  ASSERT_EQ(k + m, get_primary_shard_from_osdmap());
  ASSERT_TRUE(all_shards_active());
  create_and_write_verify("dummy", std::string(object_size, 'Z'));

  write_verify(obj, 0, std::string(stripe_unit / 2, 'B'), object_size);
  write_verify(obj, 2 * stripe_unit, std::string(stripe_unit, 'C'), object_size);
  const eversion_t v_rel2 = read_shard_object_info(obj, k + m).version;
  ASSERT_EQ(0, write_attribute(obj, "key", "v1", false));
  expected.replace(0, stripe_unit / 2, std::string(stripe_unit / 2, 'B'));
  expected.replace(2 * stripe_unit, stripe_unit, std::string(stripe_unit, 'C'));

  EXPECT_EQ(v_create, read_shard_object_info(obj, 1).version);
  EXPECT_EQ(v_rel2, read_shard_object_info(obj, 2).version);
  object_info_t primary_oi = read_shard_object_info(obj, k + m);
  for (int rel = 1; rel < k; rel++) {
    EXPECT_EQ(primary_oi.get_version_for_shard(shard_id_t(rel)),
              read_shard_object_info(obj, rel).version) << "shard " << rel;
    EXPECT_EQ(primary_oi.get_version_for_shard(shard_id_t(rel)),
              read_shard_object_info(obj, k + m + rel).version) << "shard " << k + m + rel;
  }

  for (int osd : zone0_primaries) {
    mark_osd_up(osd);
  }
  ASSERT_EQ(0, get_primary_shard_from_osdmap());
  run_recovery(obj, true, expected);
  run_recovery("dummy", true, std::string(object_size, 'Z'));
  verify_object(obj);
  primary_oi = read_shard_object_info(obj, 0);
  for (int rel = 1; rel < k; rel++) {
    EXPECT_EQ(primary_oi.get_version_for_shard(shard_id_t(rel)),
              read_shard_object_info(obj, rel).version) << "shard " << rel;
  }
  EXPECT_FALSE(scrub_object(obj));

  finish_stretch_recovery();
  fail_zone(1);
  verify_object(obj);
}

// Zero-size object attrs written by a zone-1 primary must be recovered to
// every primary-capable shard once zone 0 returns.
TEST_P(TestECFailoverWithPeering, ZeroSizeAttrsAcrossZoneFailover) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }

  const std::string obj = "test_zero_size_attrs";
  ASSERT_EQ(0, create_and_write(obj, ""));

  fail_zone(0);
  ASSERT_GE(get_primary_shard_from_osdmap(), k + m);
  ASSERT_EQ(0, write_attribute(obj, "key", "v1", false));

  restore_zone(0);
  ASSERT_EQ(0, get_primary_shard_from_osdmap());
  run_recovery(obj, true, "");

  hobject_t hoid = make_test_object(obj);
  for (int zone = 0; zone < num_zones; zone++) {
    for (int rel = 0; rel < k + m; rel++) {
      if (rel > 0 && rel < k) {
        continue;
      }
      int shard = zone * (k + m) + rel;
      ceph::buffer::ptr value;
      int r = get_osd_fixture(shard)->store->getattr(
        get_test_pg(shard, shard)->ch,
        ghobject_t(hoid, ghobject_t::NO_GEN, shard_id_t(shard)), "key", value);
      ASSERT_GE(r, 0) << "shard " << shard;
      EXPECT_EQ("v1", std::string(value.c_str(), value.length())) << "shard " << shard;
    }
  }
  EXPECT_FALSE(scrub_object(obj));

  finish_stretch_recovery();
  fail_zone(1);
  verify_object(obj);
}

// Delete and recreate (smaller) an object while zone 1 is down; zone 1 must
// be left with no stale pre-delete data after recovery.
TEST_P(TestECFailoverWithPeering, DeleteRecreateAcrossZoneFailover) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }

  const size_t object_size = stripe_unit * k;
  const std::string obj = "test_delete_recreate";
  const std::string recreated(stripe_unit / 2, 'B');

  create_and_write_verify(obj, std::string(object_size, 'A'));

  fail_zone(1);
  ASSERT_EQ(0, get_primary_shard_from_osdmap());
  ASSERT_EQ(0, delete_object(obj));
  create_and_write_verify(obj, recreated);

  restore_zone(1);
  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active());
  hobject_t hoid = make_test_object(obj);
  for (int osd : zone_osds(1)) {
    EXPECT_TRUE(primary_ps->get_peer_missing().at(
      pg_shard_t(osd, shard_id_t(osd))).is_missing(hoid)) << "shard " << osd;
  }

  run_recovery(obj, false, recreated);
  for (int rel = 0; rel < k + m; rel++) {
    int shard = k + m + rel;
    EXPECT_EQ(read_shard_object_info(obj, rel).version,
              read_shard_object_info(obj, shard).version) << "shard " << shard;
    EXPECT_EQ(read_shard_object_info(obj, rel).size,
              read_shard_object_info(obj, shard).size) << "shard " << shard;
  }
  EXPECT_FALSE(scrub_object(obj));

  finish_stretch_recovery();
  fail_zone(0);
  verify_object(obj);
}

// Zone-1 shards that miss writes rejoin as async recovery targets, receive
// log-only updates for new writes, and are then recovered.
TEST_P(TestECFailoverWithPeering, AsyncRecoveryOfZone1Shards) {
  if (num_zones < 2 || m < 2) {
    GTEST_SKIP() << "requires num_zones > 1 and m >= 2";
  }
  ScopedConfig cfg_async_recovery("osd_async_recovery_min_cost", "0");

  const size_t object_size = stripe_unit * k;
  // Healthy stretch mode keeps every zone at min_size or above.
  std::vector<int> targets = {k + m, 2 * k + m};
  targets.resize(std::min<size_t>(targets.size(), k + m - get_pool().min_size));
  const std::string obj1 = "test_async_zone1_full";
  const std::string obj2 = "test_async_zone1_partial";
  const std::string obj3 = "test_async_zone1_new";
  std::string expected2(object_size, 'A');

  create_and_write_verify(obj1, std::string(object_size, 'A'));
  create_and_write_verify(obj2, expected2);
  mark_osds_down(targets);
  write_verify(obj1, 0, std::string(object_size, 'B'), object_size);
  write_verify(obj2, stripe_unit, std::string(stripe_unit, 'C'), object_size);
  expected2.replace(stripe_unit, stripe_unit, std::string(stripe_unit, 'C'));
  for (int osd : targets) {
    mark_osd_up(osd);
  }

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active());
  for (int osd : targets) {
    pg_shard_t shard(osd, shard_id_t(osd));
    EXPECT_TRUE(primary_ps->get_async_recovery_targets().contains(shard)) << "shard " << osd;
    EXPECT_FALSE(primary_ps->is_acting(shard)) << "shard " << osd;
  }

  create_and_write_verify(obj3, std::string(object_size, 'D'));
  for (int osd : targets) {
    EXPECT_EQ(primary_ps->get_info().last_update,
              get_peering_state(osd)->get_info().last_update) << "shard " << osd;
    EXPECT_TRUE(shard_has_object(obj3, ghobject_t::NO_GEN, osd)) << "shard " << osd;
  }

  run_recovery(obj1, false, std::string(object_size, 'B'));
  run_recovery(obj2, false, expected2);
  EXPECT_FALSE(primary_ps->needs_recovery());

  set_config("osd_async_recovery_min_cost", "100");
  mark_osd_down(1);
  mark_osd_up(1);
  primary_ps = get_primary_test_pg()->get_peering_state();
  for (int osd : targets) {
    EXPECT_TRUE(primary_ps->is_acting(pg_shard_t(osd, shard_id_t(osd)))) << "shard " << osd;
  }
  EXPECT_TRUE(primary_is_clean());
  for (const std::string& obj : {obj1, obj2, obj3}) {
    for (int osd : targets) {
      EXPECT_EQ(read_shard_object_info(obj, osd - (k + m)).version,
                read_shard_object_info(obj, osd).version)
        << obj << " shard " << osd;
    }
    EXPECT_FALSE(scrub_object(obj));
  }
}

// Divergent sub-stripe writes rolled forward on a zone-1 async recovery
// target are rewound into its missing set on the next interval.
TEST_P(TestECFailoverWithPeering, DivergentLogRewindZone1Target) {
  if (num_zones < 2 || m < 2 || k < 3) {
    GTEST_SKIP() << "requires num_zones > 1, k >= 3 and m >= 2";
  }

  ScopedConfig cfg_async_recovery("osd_async_recovery_min_cost", "0");
  ScopedConfig cfg_trim_min("osd_pg_log_trim_min", "1");
  ScopedConfig cfg_trim_max("osd_pg_log_trim_max", "1000");
  osdmap->set_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT);

  const int target = k + m + 1;
  const int blocked = 2 * k + m + 1;
  const pg_shard_t target_shard(target, shard_id_t(target));
  const size_t data_size = stripe_unit * k;
  const std::string pa(data_size, 'A'), pb(data_size, 'B');
  const std::string chunk_b(stripe_unit, 'B');

  create_and_write_verify("obj_head", pa);
  create_and_write_verify("obj_clone", pa);
  create_and_write_verify("trigger", pa);
  enable_log_trimming = true;
  set_target_pg_log_entries(1);
  for (int i = 0; i < 10; ++i) {
    write_verify("obj_head", 0, pa, data_size);
    write_verify("obj_clone", 0, pa, data_size);
  }

  mark_osd_down(target);
  write_verify("trigger", 0, pb, data_size);
  mark_osd_up(target);
  ASSERT_FALSE(get_peering_state(0)->is_acting(target_shard));

  suspend_primary_to_osd(blocked);
  ASSERT_EQ(-EINPROGRESS, write("obj_head", stripe_unit, chunk_b, data_size));
  ASSERT_EQ(-EINPROGRESS, write("obj_clone", stripe_unit, chunk_b, data_size));
  {
    auto* t = get_peering_state(target);
    ASSERT_EQ(t->get_pg_log().get_can_rollback_to(), t->get_pg_log().get_log().head);
  }

  run_recovery("trigger", false, pb);
  set_stall_recovery_reservations(true);

  mark_osd_down(2);
  unsuspend_primary_to_osd(blocked);
  event_loop->run_until_idle();
  {
    auto* t = get_peering_state(target);
    EXPECT_TRUE(t->get_pg_log().get_log().log.empty());
    EXPECT_EQ(2u, t->get_pg_log().get_missing().num_missing());
    EXPECT_LT(t->get_info().last_complete, t->get_info().last_update);
  }

  set_config("osd_async_recovery_min_cost", "100");
  advance_epoch();
  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  const auto& pm = primary_ps->get_peer_missing().at(target_shard);
  EXPECT_TRUE(pm.is_missing(make_test_object("obj_head")));
  EXPECT_TRUE(pm.is_missing(make_test_object("obj_clone")));
}

// A rolled-back sub-stripe overwrite must be undone on the zone-1 copies of
// the written shards too, so a later zone-0 outage reads the old data.
TEST_P(TestECFailoverWithPeering, PartialOverwriteRollbackZone1Shards) {
  if (num_zones != 2 || m < 2 || k < 3) {
    GTEST_SKIP() << "requires num_zones == 2, k >= 3 and m >= 2";
  }

  const std::string obj_name = "test_partial_rollback";
  const size_t object_size = stripe_unit * k;

  create_and_write_verify(obj_name, std::string(object_size, 'A'));

  suspend_primary_to_osd(k);
  ASSERT_EQ(-EINPROGRESS, write(obj_name, stripe_unit,
                                std::string(stripe_unit, 'B'), object_size));
  const version_t gen = get_peering_state(0)->get_pg_log().get_head().version;
  mark_osd_down(2);
  unsuspend_primary_to_osd(k);
  event_loop->run_until_idle();
  mark_osd_up(2);
  ASSERT_TRUE(all_shards_active());

  verify_object(obj_name);
  for (int zone = 0; zone < num_zones; zone++) {
    for (int rel : {1, k, k + 1}) {
      int shard = zone * (k + m) + rel;
      EXPECT_FALSE(shard_has_object(obj_name, gen, shard))
        << "rollback clone object left behind on shard " << shard;
    }
  }

  fail_zone(0);
  ASSERT_GE(get_primary_shard_from_osdmap(), k + m);
  verify_object(obj_name);
}

// Once a sub-stripe overwrite is rolled forward, the rollback clone objects
// must be trimmed on the zone-1 copies of the written shards too.
TEST_P(TestECFailoverWithPeering, PartialOverwriteRollForwardTrimsZone1Clones) {
  if (num_zones < 2 || k < 3) {
    GTEST_SKIP() << "requires num_zones > 1 and k >= 3";
  }

  const std::string obj_name = "test_partial_trim";
  const size_t object_size = stripe_unit * k;
  enable_log_trimming = true;

  create_and_write_verify(obj_name, std::string(object_size, 'A'));
  write_verify(obj_name, stripe_unit, std::string(stripe_unit, 'B'), object_size);
  const version_t gen = read_shard_object_info(obj_name, 0).version.version;
  for (int i = 0; i < 3; i++) {
    create_and_write_verify("dummy" + std::to_string(i),
                            std::string(object_size, 'C'));
  }

  for (int zone = 0; zone < num_zones; zone++) {
    for (int rel : {1, k, k + 1}) {
      int shard = zone * (k + m) + rel;
      EXPECT_FALSE(shard_has_object(obj_name, gen, shard))
        << "rollback clone object not trimmed on shard " << shard;
    }
  }
}

// Rolling back a full write must restore the per-shard OI version on zone-1
// nonprimary shards, as it does on their zone-0 twins.
TEST_P(TestECFailoverWithPeering, RollbackVersionMismatchZone1) {
  if (num_zones < 2 || k < 3 || m < 2) {
    GTEST_SKIP() << "requires num_zones > 1, k >= 3 and m >= 2";
  }

  const std::string obj_name = "test_attr_rollback_zone1";
  const int zone1_nonprimary = k + m + 1;
  const int zone1_parity = 2 * k + m;

  create_and_write_verify(obj_name, "initial_data");
  eversion_t v1 = read_shard_object_info(obj_name, 0).version;
  ASSERT_EQ(v1, read_shard_object_info(obj_name, zone1_nonprimary).version);

  ASSERT_EQ(0, write_attribute(obj_name, "test_attr", "value1", false));
  eversion_t v2 = read_shard_object_info(obj_name, 0).version;
  ASSERT_GT(v2, v1);
  ASSERT_EQ(v1, read_shard_object_info(obj_name, 1).version);
  ASSERT_EQ(v1, read_shard_object_info(obj_name, zone1_nonprimary).version);
  ASSERT_EQ(v2, read_shard_object_info(obj_name, zone1_parity).version);

  suspend_primary_to_osd(k);
  ASSERT_NE(0, write_attribute(obj_name, "test_attr", "value2", true));
  mark_osd_down(2);
  unsuspend_primary_to_osd(k);
  event_loop->run_until_idle();

  EXPECT_EQ(v1, read_shard_object_info(obj_name, 1).version);
  EXPECT_EQ(v2, read_shard_object_info(obj_name, zone1_parity).version);
  object_info_t oi = read_shard_object_info(obj_name, zone1_nonprimary);
  EXPECT_EQ(v1, oi.version);
  EXPECT_TRUE(oi.shard_versions.empty());

  mark_osd_up(2);
  EXPECT_FALSE(scrub_object(obj_name));
}

// CRUSH can put a PG's zones in a different order, e.g. after a datacenter's
// weight changes, while every OSD stays up. Each OSD then only holds the
// shard of its old position, so the PG must keep serving from those until
// the new positions are backfilled. The upmap stands in for the new CRUSH
// order, and the pg_temp matching the old up set is dropped as the monitor
// would have dropped it.
TEST_P(TestECFailoverWithPeering, ZoneOrderChangeKeepsPGAvailable) {
  if (num_zones < 2) {
    GTEST_SKIP() << "requires num_zones > 1";
  }

  ScopedConfig cfg_trim_min("osd_pg_log_trim_min", "1");
  ScopedConfig cfg_trim_max("osd_pg_log_trim_max", "1000");
  osdmap->set_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT);
  const size_t object_size = stripe_unit * k;
  const std::string obj = "test_zone_order";
  create_and_write_verify(obj, std::string(object_size, 'A'));
  enable_log_trimming = true;
  set_target_pg_log_entries(1);
  for (int i = 0; i < 3; ++i) {
    write_verify(obj, 0, std::string(object_size, 'B' + i), object_size);
  }

  std::vector<int> reordered = zone_osds(1);
  for (int osd : zone_osds(0)) {
    reordered.push_back(osd);
  }
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
  inc.fsid = new_osdmap->get_fsid();
  inc.new_pg_upmap[pgid] =
    mempool::osdmap::vector<int32_t>(reordered.begin(), reordered.end());
  inc.new_pg_temp[pgid] = mempool::osdmap::vector<int32_t>();
  new_osdmap->apply_incremental(inc);
  update_osdmap_with_peering(new_osdmap);

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active()) << primary_ps->get_current_state();
  verify_object(obj);
}

// Going to one zone while zone 0 is down keeps zone 0's shards. Once zone 0
// is back, an object that only zone 1's old shards, k+m and up, hold at its
// last version is recovered from them, read as their relative shards. The
// read plan once tried only the zone of the primary of a pool with one zone,
// so recovery of that object aborted in continue_recovery_op().
TEST_P(TestECFailoverWithPeering, OneZoneRecoversFromStraysBeyondSize) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }
  const size_t object_size = stripe_unit * k;
  const std::string kept = "test_one_zone_kept";
  const std::string rewritten = "test_one_zone_rewritten";
  const std::string pattern_b(object_size, 'B');
  create_and_write_verify(kept, std::string(object_size, 'A'));
  create_and_write_verify(rewritten, std::string(object_size, 'A'));

  fail_zone(0);
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active());
  write_verify(rewritten, 0, pattern_b, object_size);

  go_to_one_zone();
  for (int osd : zone_osds(0)) {
    mark_osd_up(osd);
  }

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active()) << primary_ps->get_current_state();
  const hobject_t hoid = make_test_object(rewritten);
  ASSERT_TRUE(primary_ps->get_missing_loc().needs_recovery(hoid));
  EXPECT_FALSE(primary_ps->get_missing_loc().is_unfound(hoid));
  get_primary_listener()->sent_messages_with_dest.clear();
  run_recovery(rewritten, true, pattern_b);
  const std::set<shard_id_t> read = ec_read_shards();
  ASSERT_FALSE(read.empty());
  EXPECT_GE(int(read.rbegin()->id), k + m);
  EXPECT_FALSE(get_primary_test_pg()->get_peering_state()->needs_recovery());
  verify_object(kept);
  verify_object(rewritten, pattern_b, 0, object_size);
}

// After going to one zone, an object an OSD missed is recovered from the
// pool's own shards, although the strays of the old zone 1 hold it too.
TEST_P(TestECFailoverWithPeering, OneZoneRecoversFromItsOwnShards) {
  if (num_zones != 2) {
    GTEST_SKIP() << "requires num_zones == 2";
  }
  const size_t object_size = stripe_unit * k;
  const std::string obj = "test_one_zone_missed";
  const std::string pattern_b(object_size, 'B');
  create_and_write_verify(obj, std::string(object_size, 'A'));
  const int missed_write_osd = 1;
  mark_osd_down(missed_write_osd);
  write_verify(obj, 0, pattern_b, object_size);

  go_to_one_zone();
  mark_osd_up(missed_write_osd);

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active()) << primary_ps->get_current_state();
  ASSERT_TRUE(primary_ps->get_missing_loc().needs_recovery(
                make_test_object(obj)));
  get_primary_listener()->sent_messages_with_dest.clear();
  run_recovery(obj, false, pattern_b);
  const std::set<shard_id_t> read = ec_read_shards();
  ASSERT_FALSE(read.empty());
  EXPECT_LT(int(read.rbegin()->id), k + m);
  verify_object(obj);
}

// Zone 1's copy of a nonprimary shard, shard k+m+1, misses the peering that
// records the partial writes it skipped, and is back as a stray once the
// pool is in one zone. osd.1 missed a write that the copy holds, so the
// primary sends the copy an info that pwlc moves past its log. A stray takes
// that only from a nonprimary shard, and the copy, whose shard ID is at or
// above the pool's size, once was not one.
TEST_P(TestECFailoverWithPeering, OneZoneStrayOfNonprimaryShardTakesPwlc) {
  if (num_zones != 2 || k < 2) {
    GTEST_SKIP() << "requires num_zones == 2 and a nonprimary shard";
  }
  const size_t object_size = stripe_unit * k;
  const int copy = k + m + 1;
  const std::string missed = "test_one_zone_missed";
  const std::string partial = "test_one_zone_partial";
  const std::string a(object_size, 'A');
  create_and_write_verify(partial, a);
  mark_osd_down(1);
  ASSERT_TRUE(get_primary_test_pg()->get_peering_state()->is_active());
  create_and_write_verify(missed, a);
  mark_osd_up(1);
  // writes to the first data shard only: the first of an interval goes to
  // every shard, and shard 1 and its copy skip the others
  for (char c : {'B', 'C', 'D'}) {
    write_verify(partial, 0, std::string(stripe_unit, c), object_size);
  }
  mark_osd_down(copy);
  go_to_one_zone(0, {copy});

  auto* primary_ps = get_primary_test_pg()->get_peering_state();
  ASSERT_TRUE(primary_ps->is_active()) << primary_ps->get_current_state();
  run_recovery(missed, false, a);
  verify_object(missed);
  verify_object(partial, std::string(stripe_unit, 'D') + a.substr(stripe_unit),
                0, object_size);
}

// A sub-stripe write kept by a peered interval gives the unwritten nonprimary
// shards a pwlc range covering it. Once a later interval rolls the write back,
// no shard may keep that range, or a nonprimary shard keeps the rolled-back
// version as its log head and asserts when the next write to it reuses that
// version.
TEST_P(TestECFailoverWithPeering, RolledBackPeeredWriteLeavesNoStalePwlc) {
  if (m < 2 || k <= m) {
    GTEST_SKIP() << "requires m >= 2 and k > m";
  }
  set_pool_min_size(k + 1);
  const std::string obj = "test_peered_pwlc";
  const size_t object_size = stripe_unit * k;
  create_and_write_verify(obj, std::string(object_size, 'A'));

  // A primary-capable shard misses the write, then it and enough nonprimary
  // shards go down to leave the PG below min_size.
  const int missed = k;
  std::vector<int> peered_down;
  for (int i = 0; i <= k + m - (int)get_pool().min_size; i++) {
    peered_down.push_back(missed - i);
  }
  suspend_primary_to_osd(missed);
  ASSERT_EQ(-EINPROGRESS, write(obj, 0, std::string(stripe_unit, 'B'), object_size));
  mark_osds_down(peered_down);
  ASSERT_TRUE(get_peering_state(0)->is_peered());
  ASSERT_FALSE(get_peering_state(0)->is_active());
  unsuspend_primary_to_osd(missed);
  event_loop->run_until_idle();

  mark_osd_down(0);
  for (int osd : peered_down) {
    mark_osd_up(osd);
  }
  check_write_rolled_back(obj, object_size);
}

// As above, but the write reaches no other primary-capable shard, so no
// primary of a later interval has a pwlc entry that could replace the range
// the nonprimary shards keep for themselves.
TEST_P(TestECFailoverWithPeering, RolledBackPeeredWriteLeavesNoStaleReplicaPwlc) {
  if (m < 2) {
    GTEST_SKIP() << "requires m >= 2";
  }
  set_pool_min_size(k + 1);
  const std::string obj = "test_peered_pwlc";
  const size_t object_size = stripe_unit * k;
  create_and_write_verify(obj, std::string(object_size, 'A'));

  std::vector<int> missed;
  for (int osd = 1; osd < k + m; osd++) {
    if (!get_pool().is_nonprimary_shard(shard_id_t(osd))) {
      missed.push_back(osd);
    }
  }
  for (int osd : missed) {
    suspend_primary_to_osd(osd);
  }
  ASSERT_EQ(-EINPROGRESS, write(obj, 0, std::string(stripe_unit, 'B'), object_size));
  mark_osds_down(missed);
  ASSERT_TRUE(get_peering_state(0)->is_peered());
  ASSERT_FALSE(get_peering_state(0)->is_active());
  for (int osd : missed) {
    unsuspend_primary_to_osd(osd);
  }
  event_loop->run_until_idle();

  mark_osd_down(0);
  for (int osd : missed) {
    mark_osd_up(osd);
  }
  check_write_rolled_back(obj, object_size);
}

/**
 * ExtentCacheGrowthHoleErasedByLineDeath - G grows X far past its end but
 * pins only the line it writes, then sits behind Y, whose RMW read to shard 1
 * is held. H, an older op pinning line 0 of X, commits and erases line 0 of
 * G's growth hole. V then plans reads in that region against G's projected
 * size, which the extent cache sends with X's old size, so none survive the
 * read mask: ceph_assert(reads_sent) in do_read_op.
 */
TEST_P(TestECFailoverWithPeering, ExtentCacheGrowthHoleErasedByLineDeath) {
  const uint64_t sw = get_stripe_width();
  const uint64_t grow_offset = 64 * sw;
  const uint64_t grown_size = grow_offset + stripe_unit;

  ASSERT_TRUE(all_shards_active()) << "Initial peering must complete";

  create_and_write_verify("X", std::string(sw, 'a'));
  create_and_write_verify("Y", std::string(2 * sw, 'b'));
  // Shrinking truncate drops Y from the extent cache LRU, so Y's next RMW
  // has to read from the shards.
  ASSERT_EQ(0, truncate_and_write("Y", 2 * sw, sw, {}));

  suspend_primary_to_osd(1);

  std::string h_data(512, 'h');
  std::string y_data(512, 'y');
  std::string g_data(stripe_unit, 'g');
  std::string v_data(stripe_unit, 'v');

  ASSERT_EQ(-EINPROGRESS, write("X", 0, h_data, sw, false));
  ASSERT_EQ(-EINPROGRESS, write("Y", stripe_unit, y_data, sw, false));
  ASSERT_EQ(-EINPROGRESS, write("X", grow_offset, g_data, sw, false));
  event_loop->run_until_idle();

  ASSERT_EQ(-EINPROGRESS, write("X", sw, v_data, grown_size, false));
  event_loop->run_until_idle();

  unsuspend_primary_to_osd(1);
  event_loop->run_until_idle();

  std::string expected(grown_size, '\0');
  expected.replace(0, sw, std::string(sw, 'a'));
  expected.replace(0, h_data.size(), h_data);
  expected.replace(sw, v_data.size(), v_data);
  expected.replace(grow_offset, g_data.size(), g_data);
  verify_object("X", expected, 0, grown_size);

  std::string expected_y(sw, 'b');
  expected_y.replace(stripe_unit, y_data.size(), y_data);
  verify_object("Y", expected_y, 0, sw);
}

/**
 * Recreate for https://tracker.ceph.com/issues/84325
 *
 * PrimaryLogPG::eval_repop() needs versions to commit in order. A log-only
 * entry is submitted while a write waits for its read, then an attribute is
 * written, which shard 1 can skip. Shard 1 is slow to reply.
 */
TEST_P(TestECFailoverWithPeering, LogOnlyEntryCommitsBeforeLaterWrite) {
  const uint64_t sw = get_stripe_width();
  const int primary = get_primary_shard_from_osdmap();
  const int slow_shard = 1;

  // The shrinking truncate drops the object from the extent cache, so that
  // the next write has to read.
  create_and_write_verify("obj", std::string(2 * sw, 'a'));
  ASSERT_EQ(0, truncate_and_write("obj", 2 * sw, sw, {}));

  const eversion_t head = get_peering_state(primary)->get_info().last_update;
  commit_order.clear();
  suspend_osd(primary);
  event_loop->suspend_from_to_osd(slow_shard, primary);

  // Reads only chunk 0, from the primary.
  ASSERT_EQ(-EINPROGRESS, write("obj", stripe_unit,
                                std::string(sw - stripe_unit, 'b'), sw));
  ASSERT_EQ(head, get_peering_state(primary)->get_info().last_update)
    << "The write should be waiting for its read";
  log_error_entry("nonexistent");
  ASSERT_EQ(-EINPROGRESS, write_attribute("obj", "attr", "value", false));

  unsuspend_osd(primary);
  event_loop->run_until_idle();
  event_loop->unsuspend_from_to_osd(slow_shard, primary);
  event_loop->run_until_idle();

  EXPECT_EQ(3u, commit_order.size());
  EXPECT_TRUE(std::ranges::is_sorted(commit_order)) << commit_order;
}

// ---------------------------------------------------------------------------
// Partial-page writes queued behind a rollback
// ---------------------------------------------------------------------------

namespace {

std::string nonzero_pattern(size_t len, unsigned seed)
{
  std::string s(len, '\0');
  for (size_t i = 0; i < len; i++) {
    s[i] = static_cast<char>(1 + (i * 131 + seed * 7919 + (i >> 12)) % 251);
  }
  return s;
}

using Writes = std::vector<std::pair<uint64_t, std::string>>;

}  // namespace

class TestECRollbackPartialWrites : public TestECFailoverWithPeering {
public:
  // Submit each write as its own op without draining the event loop.
  void queue_writes(const std::string& obj, uint64_t size,
                    const Writes& writes, std::string& expected)
  {
    for (const auto& [off, data] : writes) {
      write(obj, off, data, size, false);
      size = std::max<uint64_t>(size, off + data.size());
      if (expected.size() < off + data.size()) {
        expected.resize(off + data.size(), '\0');
      }
      expected.replace(off, data.size(), data);
    }
  }

  void check_object(const std::string& obj, const std::string& expected)
  {
    bufferlist bl;
    ASSERT_GE(read_object(obj, 0, expected.size(), bl, expected.size()), 0);
    std::string got = bl.to_str();
    ASSERT_EQ(expected.size(), got.size());
    size_t first = std::string::npos, last = 0, bad = 0, zeros = 0;
    for (size_t i = 0; i < got.size(); i++) {
      if (got[i] != expected[i]) {
        first = std::min(first, i);
        last = i;
        bad++;
        zeros += got[i] == '\0';
      }
    }
    EXPECT_EQ(0u, bad) << "bad bytes " << first << ".." << last
                       << " (" << zeros << " of " << bad << " zero)";
    EXPECT_FALSE(scrub_object(obj, true)) << "scrub found an inconsistency";
  }
};

// A rollback with partial-page writes queued right behind it.
TEST_P(TestECRollbackPartialWrites, QueuedBehindRollback) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "rb_queued";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, write(obj, sw + 100, nonzero_pattern(sw, 3), size));

  rollback(obj, size, false);
  queue_writes(obj, size, {{sw / 2 + 7, nonzero_pattern(1500, 5)},
                           {size - stripe_unit / 2 - 1000, nonzero_pattern(sw + 2000, 6)}},
               expected);
  event_loop->run_until_idle();
  check_object(obj, expected);
  delete_object(obj);
}

// As above, behind another object's RMW so that the rollback invalidates the
// cache with the writes already queued.
TEST_P(TestECRollbackPartialWrites, QueuedBehindRollbackAndOtherRMW) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "rb_queued_other", other = "rb_other";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_and_write(other, nonzero_pattern(sw, 2)));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, write(obj, sw + 100, nonzero_pattern(sw, 3), size));

  write(other, 100, nonzero_pattern(200, 4), sw, false);
  rollback(obj, size, false);
  queue_writes(obj, size, {{sw / 2 + 7, nonzero_pattern(1500, 5)},
                           {size - stripe_unit / 2 - 1000, nonzero_pattern(sw + 2000, 6)}},
               expected);
  event_loop->run_until_idle();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// As QueuedBehindRollback, but an op without data keeps the object in the
// extent cache, so the rollback does not see a size change.
TEST_P(TestECRollbackPartialWrites, QueuedBehindCachedRollback) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "rb_queued_cached";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, write(obj, 0, nonzero_pattern(size, 3), size));

  write_attribute(obj, "c", "1", false, false);
  rollback(obj, size, false);
  queue_writes(obj, size, {{sw / 2 + 7, nonzero_pattern(1500, 5)},
                           {2 * sw + 11, nonzero_pattern(900, 6)}},
               expected);
  event_loop->run_until_idle();
  check_object(obj, expected);
  delete_object(obj);
}

// A rollback to a clone larger than the head, with writes queued behind it.
TEST_P(TestECRollbackPartialWrites, QueuedBehindGrowingRollback) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "rb_grow";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, truncate_and_write(obj, size, sw + 300, {}));

  rollback(obj, size, false);
  queue_writes(obj, size, {{2 * sw + 11, nonzero_pattern(900, 5)},
                           {size - stripe_unit / 2 - 1000, nonzero_pattern(sw + 2000, 6)}},
               expected);
  event_loop->run_until_idle();
  check_object(obj, expected);
  delete_object(obj);
}

// ---------------------------------------------------------------------------
// Writes queued behind an op that invalidates the extent cache
// ---------------------------------------------------------------------------

// Another object's RMW read is held at the head of the extent cache queue, so
// the invalidating op (rollback, recreate, truncate) and the writes queued
// behind it are replayed together when it completes. The invalidating op
// reads nothing itself, so the queued writes' reads of shard 1 must not
// overtake its write.
class TestECInvalidateReplay : public TestECRollbackPartialWrites {
public:
  const std::string other = "replay_other";

  void prepare_other()
  {
    const uint64_t sw = get_stripe_width();
    ASSERT_EQ(0, create_and_write(other, nonzero_pattern(2 * sw, 2)));
    // A shrinking truncate drops the object from the extent cache LRU.
    ASSERT_EQ(0, truncate_and_write(other, 2 * sw, sw, {}));
  }

  void hold_other_rmw()
  {
    suspend_primary_to_osd(1);
    ASSERT_EQ(-EINPROGRESS,
              write(other, stripe_unit, nonzero_pattern(512, 4),
                    get_stripe_width(), false));
  }

  void release()
  {
    event_loop->run_until_idle();
    unsuspend_primary_to_osd(1);
    event_loop->run_until_idle();
  }

  // Remove the object and write data at off to a new one, in one op.
  void recreate(const std::string& obj_name, uint64_t old_size, uint64_t off,
                const std::string& data)
  {
    run_primary_op(
      [this, obj_name, old_size, off, data](std::shared_ptr<int> result) {
        hobject_t hoid = make_test_object(obj_name);
        PGTransactionUPtr pg_t = std::make_unique<PGTransaction>();
        ObjectContextRef obc = get_object_context(hoid, false);
        pg_t->obc_map[hoid] = obc;
        TestPG* test_pg = get_test_pg();
        test_pg->outstanding_writes[hoid]++;

        pg_t->remove(hoid);
        pg_t->create(hoid);
        bufferlist bl;
        bl.append(data);
        pg_t->write(hoid, off, bl.length(), bl);

        eversion_t prior_version = obc->obs.oi.version;
        eversion_t at_version = get_next_version();
        object_info_t new_oi = obc->obs.oi;
        new_oi.version = at_version;
        new_oi.prior_version = prior_version;
        new_oi.size = off + data.size();
        {
          bufferlist oi_bl;
          new_oi.encode(oi_bl,
            osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
          pg_t->setattr(hoid, OI_ATTR, oi_bl);
          bufferlist bss;
          encode(SnapSet(), bss);
          pg_t->setattr(hoid, SS_ATTR, bss);
        }
        obc->obs.oi = new_oi;

        object_stat_sum_t delta_stats;
        std::vector<pg_log_entry_t> log_entries;
        pg_log_entry_t entry;
        entry.op = pg_log_entry_t::MODIFY;
        entry.soid = hoid;
        entry.version = at_version;
        entry.prior_version = prior_version;
        log_entries.push_back(entry);

        auto complete = make_write_completion(
          test_pg, hoid, result,
          [obc, prior_version, old_size]() {
            obc->obs.oi.version = prior_version;
            obc->obs.oi.size = old_size;
            obc->attr_cache.clear();
          },
          nullptr);
        do_transaction(hoid, std::move(pg_t), delta_stats, at_version,
                       std::move(log_entries), complete);
      }, false);
  }
};

// Remove and recreate in one op, writing one chunk of shard 0, with writes
// queued in pages of shard 1 the new object does not write.
TEST_P(TestECInvalidateReplay, Recreate) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 3 * sw + stripe_unit / 3;
  const std::string obj = "replay_recreate";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  prepare_other();

  hold_other_rmw();
  const std::string data = nonzero_pattern(stripe_unit, 7);
  recreate(obj, size, 2 * sw, data);
  expected.assign(2 * sw, '\0');
  expected += data;
  queue_writes(obj, expected.size(),
               {{stripe_unit + 7, nonzero_pattern(100, 5)},
                {sw + stripe_unit + 50, nonzero_pattern(100, 6)}},
               expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// As Recreate, with the object kept in the extent cache by an attr op.
TEST_P(TestECInvalidateReplay, CachedRecreate) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 3 * sw + stripe_unit / 3;
  const std::string obj = "replay_recreate_cached";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  prepare_other();

  write_attribute(obj, "c", "1", false, false);
  hold_other_rmw();
  const std::string data = nonzero_pattern(stripe_unit, 7);
  recreate(obj, size, 2 * sw, data);
  expected.assign(2 * sw, '\0');
  expected += data;
  queue_writes(obj, expected.size(),
               {{stripe_unit + 7, nonzero_pattern(100, 5)},
                {sw + stripe_unit + 50, nonzero_pattern(100, 6)}},
               expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// A truncate that grows the object with one chunk of the last data shard,
// then a write to that chunk, whose parity needs the other data shards,
// which the truncate left short.
TEST_P(TestECInvalidateReplay, TruncateGrowShortShard) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 2 * sw;
  const std::string obj = "replay_tr_short";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  prepare_other();

  hold_other_rmw();
  const uint64_t grow_off = 3 * sw - stripe_unit;
  const std::string grow = nonzero_pattern(stripe_unit, 7);
  truncate_and_write(obj, size, sw, {{grow_off, grow}}, false);
  expected.resize(sw);
  expected.resize(grow_off, '\0');
  expected += grow;
  queue_writes(obj, expected.size(),
               {{grow_off + 100, nonzero_pattern(200, 5)}}, expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// A rollback of an object that is not in the extent cache, with writes that
// partly overwrite pages of shard 1 queued behind it.
TEST_P(TestECInvalidateReplay, Rollback) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "replay_rb";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, write(obj, 0, nonzero_pattern(size, 3), size));
  prepare_other();

  hold_other_rmw();
  rollback(obj, size, false);
  queue_writes(obj, size, {{stripe_unit + 7, nonzero_pattern(1500, 5)},
                           {2 * sw + stripe_unit + 11, nonzero_pattern(900, 6)}},
               expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// As Rollback, with the object kept in the extent cache by an attr op.
TEST_P(TestECInvalidateReplay, CachedRollback) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 5 * sw + stripe_unit / 3;
  const std::string obj = "replay_rb_cached";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  ASSERT_EQ(0, create_snapshot(obj, size));
  ASSERT_EQ(0, write(obj, 0, nonzero_pattern(size, 3), size));
  prepare_other();

  write_attribute(obj, "c", "1", false, false);
  hold_other_rmw();
  rollback(obj, size, false);
  queue_writes(obj, size, {{stripe_unit + 7, nonzero_pattern(1500, 5)},
                           {2 * sw + stripe_unit + 11, nonzero_pattern(900, 6)}},
               expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// A stripe-aligned truncate plus a full-stripe write beyond the old end (so
// the op reads nothing), with writes queued in the truncated region.
TEST_P(TestECInvalidateReplay, TruncateGrow) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 3 * sw + stripe_unit / 3;
  const std::string obj = "replay_tr_grow";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  prepare_other();

  hold_other_rmw();
  const uint64_t trunc = sw;
  const uint64_t grow_off = 4 * sw;
  const std::string grow = nonzero_pattern(sw, 7);
  truncate_and_write(obj, size, trunc, {{grow_off, grow}}, false);
  expected.resize(trunc);
  expected.resize(grow_off, '\0');
  expected += grow;
  queue_writes(obj, expected.size(),
               {{sw + stripe_unit + 7, nonzero_pattern(100, 5)},
                {3 * sw + stripe_unit + 50, nonzero_pattern(100, 6)}},
               expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

// A truncate into the middle of a page of shard 1, then a write further
// into that page. The truncate reads its partial stripe, which the queued
// write's reads already wait for.
TEST_P(TestECInvalidateReplay, UnalignedTruncate) {
  const uint64_t sw = get_stripe_width();
  const uint64_t size = 3 * sw;
  const std::string obj = "replay_tr_page";
  std::string expected = nonzero_pattern(size, 1);
  ASSERT_EQ(0, create_and_write(obj, expected));
  prepare_other();

  hold_other_rmw();
  const uint64_t trunc = sw + stripe_unit + 1000;
  truncate_and_write(obj, size, trunc, {}, false);
  expected.resize(trunc);
  queue_writes(obj, expected.size(),
               {{sw + stripe_unit + 3000, nonzero_pattern(500, 5)}}, expected);
  release();
  check_object(obj, expected);
  delete_object(obj);
  delete_object(other);
}

INSTANTIATE_TEST_SUITE_P(
  ECConfigs,
  TestECInvalidateReplay,
  ::testing::ValuesIn(kECPeeringConfigs),
  [](const ::testing::TestParamInfo<BackendConfig>& info) {
    return info.param.label;
  }
);

INSTANTIATE_TEST_SUITE_P(
  ECConfigs,
  TestECRollbackPartialWrites,
  ::testing::ValuesIn(kECPeeringConfigs),
  [](const ::testing::TestParamInfo<BackendConfig>& info) {
    return info.param.label;
  }
);

// ---------------------------------------------------------------------------
// Instantiate TestECFailoverWithPeering with EC configurations
// ---------------------------------------------------------------------------

INSTANTIATE_TEST_SUITE_P(
  ECConfigs,
  TestECFailoverWithPeering,
  ::testing::ValuesIn(kECPeeringConfigs),
  [](const ::testing::TestParamInfo<BackendConfig>& info) {
    return info.param.label;
  }
);

/**
 * TestECTruncateMatrix
 *
 * Ops mixing truncates, writes and zeros on optimized EC objects, drawn from
 * a table of cases with offsets computed from k and the stripe unit. Each
 * case is run forward, where the objects and their shards must match a model
 * of the expected contents, including after a data shard goes down, and
 * rolled back after an OSD fails, where the objects and their shards must be
 * restored exactly. Rollback is run with the op blocked to shard 1 and the
 * last parity shard, a data shard other than the first two or the primary
 * failing, and with the op blocked to the first parity shard, which every op
 * writes, and a data shard or the primary failing.
 */
namespace {

/* Rollback modes block the op to shard 1, which it may not write, or to the
 * first parity shard, which it always writes, and fail the named shard. A
 * mode that blocks shard 1 is skipped for a case that does not write it. */
enum class TruncateMode {
  Forward,
  RollbackParity,
  RollbackData,
  RollbackPrimary,
  BlockParityRollbackData,
  BlockParityRollbackPrimary,
};

const TruncateMode kTruncateModes[] = {
  TruncateMode::Forward,
  TruncateMode::RollbackParity,
  TruncateMode::RollbackData,
  TruncateMode::RollbackPrimary,
  TruncateMode::BlockParityRollbackData,
  TruncateMode::BlockParityRollbackPrimary,
};

bool blocks_shard_1(TruncateMode mode) {
  return mode == TruncateMode::RollbackParity ||
         mode == TruncateMode::RollbackData ||
         mode == TruncateMode::RollbackPrimary;
}

struct TruncateCase {
  std::string name;
  /* The objects of the case for k and stripe unit su, or nullopt if the case
   * means nothing for them. */
  std::function<std::optional<std::vector<ObjectScenario>>(uint64_t k,
                                                           uint64_t su)> make;
};

// gtest prints the parameters of each test; without this byte by byte
void PrintTo(const TruncateCase& truncate_case, std::ostream* os) {
  *os << truncate_case.name;
}

constexpr uint64_t PAGE = EC_ALIGN_SIZE;

enum class SizeKind { ChunkAligned, PageAligned, Unaligned, SubStripe };

const std::vector<std::pair<SizeKind, std::string>> kSizeKinds = {
  {SizeKind::ChunkAligned, "ChunkAligned"},
  {SizeKind::PageAligned, "PageAligned"},
  {SizeKind::Unaligned, "Unaligned"},
  {SizeKind::SubStripe, "SubStripe"},
};

uint64_t object_size(SizeKind kind, uint64_t k, uint64_t su) {
  const uint64_t sw = k * su;
  switch (kind) {
  case SizeKind::ChunkAligned: return 8 * sw + 3 * su;
  case SizeKind::PageAligned: return 5 * sw + su + PAGE;
  case SizeKind::Unaligned: return 5 * sw + su + 123;
  case SizeKind::SubStripe: return sw / 2 + 1234;
  }
  ceph_abort();
}

enum class TargetKind {
  Chunk0MidPage,
  Chunk0Page,
  ChunkBoundary,
  MiddleChunkMidPage,
  LastChunk,
  StripeBoundary,
  LastPage,
  One,
  Zero,
  Equal,
  Grow,
};

const std::vector<std::pair<TargetKind, std::string>> kTargetKinds = {
  {TargetKind::Chunk0MidPage, "Chunk0MidPage"},
  {TargetKind::Chunk0Page, "Chunk0Page"},
  {TargetKind::ChunkBoundary, "ChunkBoundary"},
  {TargetKind::MiddleChunkMidPage, "MiddleChunkMidPage"},
  {TargetKind::LastChunk, "LastChunk"},
  {TargetKind::StripeBoundary, "StripeBoundary"},
  {TargetKind::LastPage, "LastPage"},
  {TargetKind::One, "One"},
  {TargetKind::Zero, "Zero"},
  {TargetKind::Equal, "Equal"},
  {TargetKind::Grow, "Grow"},
};

/* The size to truncate an object of size s to, or nullopt if the target
 * means nothing for this geometry. Targets inside chunks are in the second
 * stripe, if the object has more than two stripes, so that the stripe below
 * is left intact. */
std::optional<uint64_t> truncate_target(TargetKind kind, uint64_t s,
                                        uint64_t k, uint64_t su) {
  const uint64_t sw = k * su;
  const uint64_t base = s >= 2 * sw ? sw : 0;
  std::optional<uint64_t> target;
  switch (kind) {
  case TargetKind::Chunk0MidPage:
    target = base + su / 2 + 1;
    break;
  case TargetKind::Chunk0Page:
    if (su > PAGE) {
      target = base + PAGE;
    }
    break;
  case TargetKind::ChunkBoundary:
    target = base + su;
    break;
  case TargetKind::MiddleChunkMidPage:
    if (k > 2) {
      target = base + (k / 2) * su + su / 2 + 3;
    }
    break;
  case TargetKind::LastChunk:
    target = base + (k - 1) * su + su / 4 + 5;
    break;
  case TargetKind::StripeBoundary:
    target = base + sw;
    break;
  case TargetKind::LastPage: {
    const uint64_t page_start = (s - 1) / PAGE * PAGE;
    target = page_start + (s - page_start) / 2;
    break;
  }
  case TargetKind::One:
    target = 1;
    break;
  case TargetKind::Zero:
    target = 0;
    break;
  case TargetKind::Equal:
    return s;
  case TargetKind::Grow:
    return s + sw + 77;
  }
  if (target && *target >= s) {
    return std::nullopt;
  }
  return target;
}

enum class WriteKind {
  None,
  Below,
  EndingAt,
  Straddling,
  AboveInPage,
  InTruncatedRange,
  PastEnd,
  Several,
  ZeroInside,
};

const std::vector<std::pair<WriteKind, std::string>> kWriteKinds = {
  {WriteKind::None, "NoWrite"},
  {WriteKind::Below, "WriteBelow"},
  {WriteKind::EndingAt, "WriteEndingAt"},
  {WriteKind::Straddling, "WriteStraddling"},
  {WriteKind::AboveInPage, "WriteAboveInPage"},
  {WriteKind::InTruncatedRange, "WriteInTruncatedRange"},
  {WriteKind::PastEnd, "WritePastEnd"},
  {WriteKind::Several, "SeveralWrites"},
  {WriteKind::ZeroInside, "ZeroInside"},
};

/* The ops that follow a truncate from size s to t in the same op, or nullopt
 * if the kind means nothing for these sizes. */
std::optional<std::vector<ObjOp>> writes_after_truncate(
    WriteKind kind, uint64_t s, uint64_t t, uint64_t k, uint64_t su) {
  const uint64_t sw = k * su;
  const uint64_t end = std::max(s, t);
  switch (kind) {
  case WriteKind::None:
    return std::vector<ObjOp>{};
  case WriteKind::Below:
    if (t < 8) {
      return std::nullopt;
    }
    return std::vector<ObjOp>{Write(t / 3, std::min<uint64_t>(t / 3, 3000))};
  case WriteKind::EndingAt:
    if (t == 0) {
      return std::nullopt;
    }
    return std::vector<ObjOp>{Write(t - std::min<uint64_t>(t, 777),
                                    std::min<uint64_t>(t, 777))};
  case WriteKind::Straddling:
    return std::vector<ObjOp>{Write(t - std::min<uint64_t>(t, 500),
                                    std::min<uint64_t>(t, 500) + 700)};
  case WriteKind::AboveInPage:
    return std::vector<ObjOp>{Write(t + 7, 50)};
  case WriteKind::InTruncatedRange:
    if (t + sw + 13 + 1000 >= s) {
      return std::nullopt;
    }
    return std::vector<ObjOp>{Write(t + sw + 13, 1000)};
  case WriteKind::PastEnd:
    return std::vector<ObjOp>{Write(end + su + 5, 999)};
  case WriteKind::Several: {
    std::vector<ObjOp> ops;
    if (t >= 3) {
      ops.push_back(Write(t / 3, std::min<uint64_t>(t / 3, 100)));
    }
    ops.push_back(Write(t - std::min<uint64_t>(t, 40),
                        std::min<uint64_t>(t, 40) + 60));
    ops.push_back(Write(end + 100, 300));
    return ops;
  }
  case WriteKind::ZeroInside:
    if (t < 4) {
      return std::nullopt;
    }
    return std::vector<ObjOp>{Zero(t / 4, std::min<uint64_t>(t / 2, su))};
  }
  ceph_abort();
}

std::vector<TruncateCase> make_truncate_cases() {
  std::vector<TruncateCase> cases;

  /* Every target with every kind of write for the chunk aligned and
   * unaligned sizes, and with a few kinds for the others. */
  for (const auto& [size_kind, size_name] : kSizeKinds) {
    const bool all_writes = size_kind == SizeKind::ChunkAligned ||
                            size_kind == SizeKind::Unaligned;
    for (const auto& [target_kind, target_name] : kTargetKinds) {
      for (const auto& [write_kind, write_name] : kWriteKinds) {
        if (!all_writes && write_kind != WriteKind::None &&
            write_kind != WriteKind::Straddling &&
            write_kind != WriteKind::AboveInPage) {
          continue;
        }
        cases.push_back({
          size_name + "_Truncate" + target_name + "_" + write_name,
          [size_kind, target_kind, write_kind](uint64_t k, uint64_t su)
              -> std::optional<std::vector<ObjectScenario>> {
            const uint64_t s = object_size(size_kind, k, su);
            const auto t = truncate_target(target_kind, s, k, su);
            if (!t) {
              return std::nullopt;
            }
            auto writes = writes_after_truncate(write_kind, s, *t, k, su);
            if (!writes) {
              return std::nullopt;
            }
            std::vector<ObjOp> ops{Truncate(*t)};
            ops.insert(ops.end(), writes->begin(), writes->end());
            return std::vector<ObjectScenario>{{s, {}, {ops}}};
          }});
      }
    }
  }

  /* Cases on an unaligned object with a low target t1 in the first chunk of
   * the second stripe and a higher target t2 in the fourth stripe. */
  auto add = [&cases](const std::string& name,
                      std::function<std::vector<ObjectScenario>(
                        uint64_t s, uint64_t t1, uint64_t t2,
                        uint64_t sw, uint64_t su)> make) {
    cases.push_back({name, [make](uint64_t k, uint64_t su)
        -> std::optional<std::vector<ObjectScenario>> {
      const uint64_t sw = k * su;
      const uint64_t s = object_size(SizeKind::Unaligned, k, su);
      return make(s, sw + su / 2 + 1, 3 * sw + su + 555, sw, su);
    }});
  };

  // Several truncates in one op.
  add("TruncateDownThenUp", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Truncate(t1), Truncate(t2)}}}};
  });
  add("TruncateDownThenUpThenWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1), Truncate(t2), Write(t1 - 100, 400)}}}};
  });
  add("TruncateDownWriteUp", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1), Write(t1 + 300, 2000), Truncate(t2)}}}};
  });
  add("TruncateUpThenDown", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Truncate(s + sw), Truncate(t1)}}}};
  });
  add("TruncateUpWriteDown", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(s + sw), Write(s + 100, 500), Truncate(t1)}}}};
  });
  add("WriteThenTruncateCuttingIt", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Write(t1 - 300, 1000), Truncate(t1)}}}};
  });
  add("WriteThenTruncateUp", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Write(t1 - 300, 1000), Truncate(s + su + 3)}}}};
  });
  add("TruncateWriteTruncateCuttingIt", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t2), Write(t1 - 50, 3000), Truncate(t1 + 1000)}}}};
  });

  // Several ops in flight on one object.
  add("ChainTruncateThenWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1)}, {Write(t1 - 100, 300)}}}};
  });
  add("ChainWriteThenTruncate", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Write(t1 - 100, 300)}, {Truncate(t1 - 50)}}}};
  });
  add("ChainTruncateThenTruncate", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Truncate(t2)}, {Truncate(t1)}}}};
  });
  add("ChainTruncateThenAppend", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Truncate(t1)}, {Write(t1, 5000)}}}};
  });
  add("ChainTruncateWriteTruncate", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t2)}, {Write(t1 - 10, 100)}, {Truncate(t1)}}}};
  });
  add("ChainTruncateThenGrowingWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1)}, {Write(s + 100, 5000)}}}};
  });
  add("ChainTruncateToZeroThenWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {}, {{Truncate(0)}, {Write(0, 3000)}}}};
  });
  add("ChainWriteThenTruncateThenWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Write(t1 - 5, su)}, {Truncate(t1)}, {Write(t1 + 50, 100)}}}};
  });

  // A committed op followed by ops in flight.
  add("CommittedTruncateThenWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {{Truncate(t1)}}, {{Write(t1 - 100, 3000)}}}};
  });
  add("CommittedTruncateThenTruncate", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{{s, {{Truncate(t2)}}, {{Truncate(t1)}}}};
  });
  add("CommittedWriteThenTruncateAndWrite", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {{Write(t1 - 5, 10)}}, {{Truncate(t1), Write(t1 - 20, 40)}}}};
  });

  // Two objects with ops in flight together.
  add("TwoObjects", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1), Write(t1 - 100, 300)}}},
      {8 * sw + 3 * su, {}, {{Write(t1 - 50, 200)}, {Truncate(t1 + su)}}}};
  });
  add("TwoObjectsSameOps", [](auto s, auto t1, auto t2, auto sw, auto su) {
    return std::vector<ObjectScenario>{
      {s, {}, {{Truncate(t1)}, {Write(t1 - 100, 300)}}},
      {s, {}, {{Truncate(t1)}, {Write(t1 - 100, 300)}}}};
  });

  return cases;
}

const std::vector<TruncateCase> kTruncateCases = make_truncate_cases();

}  // namespace

/* A batch of cases of a config, run in one mode on one cluster. */
class TestECTruncateMatrix
  : public ECTruncateTestBase,
    public ::testing::WithParamInterface<
      std::tuple<BackendConfig, std::vector<TruncateCase>, TruncateMode>> {
public:
  TestECTruncateMatrix() : ECTruncateTestBase(std::get<0>(GetParam())) {}
};

TEST_P(TestECTruncateMatrix, Run) {
  const auto& [config, cases, mode] = GetParam();
  std::vector<CaseObjects> batch;
  for (const auto& truncate_case : cases) {
    auto objects = truncate_case.make(k, stripe_unit);
    ASSERT_TRUE(objects) << truncate_case.name
                         << " generated for a geometry it does not apply to";
    if (blocks_shard_1(mode) && !ops_write_shard(*objects, 1)) {
      continue;  // nothing to roll back
    }
    batch.push_back({truncate_case.name, std::move(*objects)});
  }
  if (batch.empty()) {
    GTEST_SKIP() << "no case writes shard 1";
  }
  SCOPED_TRACE(config.label);

  switch (mode) {
  case TruncateMode::Forward:
    run_forward(batch);
    break;
  case TruncateMode::RollbackParity:
    run_rollback(batch, 1, get_shard(k + m - 1));
    break;
  case TruncateMode::RollbackData:
    ASSERT_GT(k, 2) << "needs a data shard other than the first two";
    run_rollback(batch, 1, get_shard(2));
    break;
  case TruncateMode::RollbackPrimary:
    run_rollback(batch, 1, get_primary_shard_from_osdmap());
    break;
  case TruncateMode::BlockParityRollbackData:
    run_rollback(batch, get_shard(k), get_shard(k > 2 ? 2 : 1));
    break;
  case TruncateMode::BlockParityRollbackPrimary:
    run_rollback(batch, get_shard(k), get_primary_shard_from_osdmap());
    break;
  }
}

/* A batch is named after its config, mode and first case, plus
 * _and<N>more for its other cases. */
std::string truncate_matrix_name(
    const ::testing::TestParamInfo<TestECTruncateMatrix::ParamType>& info) {
  static const std::map<TruncateMode, std::string> mode_names = {
    {TruncateMode::Forward, "Forward"},
    {TruncateMode::RollbackParity, "RollbackParity"},
    {TruncateMode::RollbackData, "RollbackData"},
    {TruncateMode::RollbackPrimary, "RollbackPrimary"},
    {TruncateMode::BlockParityRollbackData, "BlockParityRollbackData"},
    {TruncateMode::BlockParityRollbackPrimary, "BlockParityRollbackPrimary"},
  };
  const auto& [config, cases, mode] = info.param;
  return config.label + "_" + mode_names.at(mode) + "_" + cases[0].name +
         (cases.size() > 1 ? "_and" + std::to_string(cases.size() - 1) + "more"
                           : "");
}

/* The cases that apply to each config: a test that skips itself still pays
 * for the setup and teardown of its cluster. They come in batches. In the
 * modes that block shard 1, a case with more than one op under test runs
 * alone, as one of its ops may complete first, and would not behind an
 * earlier case's op. In the other modes all ops complete, or none as every
 * op writes the first parity shard. */
std::vector<TestECTruncateMatrix::ParamType> truncate_matrix_params() {
  /* Cases of a batch share a cluster; batches over 64 save no more time but
   * take more memory. TEST_EC_TRUNCATE_BATCH_SIZE=1 runs each case alone. */
  const char* env = std::getenv("TEST_EC_TRUNCATE_BATCH_SIZE");
  const size_t batch_size = env ? std::max(1, std::atoi(env)) : 64;
  std::vector<TestECTruncateMatrix::ParamType> params;
  for (const auto& config : kECPeeringConfigs) {
    for (const auto mode : kTruncateModes) {
      if (mode == TruncateMode::RollbackData && config.k <= 2) {
        continue;
      }
      std::vector<TruncateCase> batch;
      for (const auto& truncate_case : kTruncateCases) {
        const auto objects = truncate_case.make(config.k, config.stripe_unit);
        if (!objects) {
          continue;
        }
        size_t ops = 0;
        for (const auto& object : *objects) {
          ops += object.ops.size();
        }
        if (blocks_shard_1(mode) && ops > 1) {
          params.emplace_back(config,
                              std::vector<TruncateCase>{truncate_case}, mode);
          continue;
        }
        batch.push_back(truncate_case);
        if (batch.size() == batch_size) {
          params.emplace_back(config, std::move(batch), mode);
          batch.clear();
        }
      }
      if (!batch.empty()) {
        params.emplace_back(config, std::move(batch), mode);
      }
    }
  }
  return params;
}

INSTANTIATE_TEST_SUITE_P(
  ECConfigs,
  TestECTruncateMatrix,
  ::testing::ValuesIn(truncate_matrix_params()),
  truncate_matrix_name
);

// Test the shard versions of an object of a pool over two zones: the shards
// of each zone have the versions of the first zone's shards
TEST(PrimaryLogPG, get_shard_versions_over_zones)
{
  pg_pool_t pool;
  pool.type = pg_pool_t::TYPE_ERASURE;
  pool.size = 6;
  pool.num_zones = 2;
  object_info_t oi;
  oi.version = eversion_t(1, 5);
  oi.shard_versions[shard_id_t(0)] = eversion_t(1, 5);
  oi.shard_versions[shard_id_t(1)] = eversion_t(1, 3);
  oi.shard_versions[shard_id_t(2)] = eversion_t(1, 5);

  const auto versions = PrimaryLogPG::get_shard_versions(oi, pool);
  ASSERT_EQ(6u, versions.size());
  for (int zone = 0; zone < 2; ++zone) {
    EXPECT_EQ(eversion_t(1, 5), versions.at(shard_id_t(zone * 3)));
    EXPECT_EQ(eversion_t(1, 3), versions.at(shard_id_t(zone * 3 + 1)));
    EXPECT_EQ(eversion_t(1, 5), versions.at(shard_id_t(zone * 3 + 2)));
  }
}
