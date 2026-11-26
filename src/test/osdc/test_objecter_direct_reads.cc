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

/**
 * What the Objecter does to in-flight EC direct reads, split sub-reads and
 * order-reads-writes ops when the OSDMap changes.
 *
 * The Objecter is initialised with a session per OSD whose connection
 * records the MOSDOps sent on it.  Maps are delivered through
 * handle_osd_map() and replies through ms_fast_dispatch2().
 *
 * Pool 1 is a 2+1 EC pool with 4K chunks and one PG, 1.0:
 *
 *            osd.0      osd.1     osd.2     osd.3
 *   PG 1.0   shard 0    shard 1   shard 2   not in the PG
 *            primary    data      parity
 *
 * With BALANCE_READS, read 0~4K goes to osd.0, read 4K~4K goes to osd.1,
 * and read 0~8K is split into a sub-read to each of them.
 */

#include <algorithm>

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "common/Cond.h"
#include "crush/CrushWrapper.h"
#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "osdc/SplitOp.h"
#include "test/osdc/RecordingConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

class TestSplitOpMapChange : public ::testing::Test {
protected:
  static constexpr int num_osds = 4;
  static constexpr int64_t ec_pool_id = 1;
  static constexpr uint64_t chunk_size = 4096;
  static constexpr int primary = 0;
  static constexpr int shard1_osd = 1;
  static constexpr int parity_osd = 2;
  static constexpr int spare_osd = 3;
  const pg_t pgid{0, ec_pool_id};
  const std::vector<int> acting = {primary, shard1_osd, parity_osd};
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
    // Up but out, so CRUSH maps PG 1.0 nowhere and only the pg_temp set
    // below gives it an acting set.
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }

    pg_pool_t ec;
    ec.type = pg_pool_t::TYPE_ERASURE;
    ec.size = 3;
    ec.min_size = 2;
    ec.ec_data_shard_count = 2;
    ec.ec_coding_shard_count = 1;
    ec.set_stripe_width(2 * chunk_size);
    ec.set_flag(pg_pool_t::FLAG_EC_OVERWRITES);
    ec.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
    ec.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
    ec.set_pg_num(1);
    ec.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, ec_pool_id, ec);
    OSDMapTestHelpers::set_pg_acting(map, pgid, acting);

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

  void advance_map(const std::function<void(OSDMap::Incremental&)>& change)
  {
    auto [epoch, fsid] = objecter->with_osdmap([](const OSDMap& o) {
      return std::make_pair(o.get_epoch(), o.get_fsid());
    });
    OSDMap::Incremental inc(epoch + 1);
    inc.fsid = fsid;
    change(inc);
    auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                         CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.encode(m->incremental_maps[inc.epoch],
               CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
    // A paused op, or one left without an OSD, makes the Objecter ask for
    // the next map; wanting it already, as _maybe_request_map() does, stops
    // the unconnected MonClient opening a session.
    monc.sub_want("osdmap", inc.epoch + 1, CEPH_SUBSCRIBE_ONETIME);
    objecter->handle_osd_map(m.get());
    poll();
  }

  void mark_down(int osd)
  {
    advance_map([osd](OSDMap::Incremental& inc) {
      // XORed onto the current state, so this clears UP.
      inc.new_state[osd] = CEPH_OSD_UP;
    });
  }

  void modify_pool(const std::function<void(pg_pool_t&)>& change)
  {
    auto pool = objecter->with_osdmap([](const OSDMap& o) {
      return *o.get_pg_pool(ec_pool_id);
    });
    change(pool);
    advance_map([&pool](OSDMap::Incremental& inc) {
      inc.new_pools[ec_pool_id] = pool;
    });
  }

  void raise_min_size()
  {
    modify_pool([](pg_pool_t& pool) { pool.min_size++; });
  }

  void set_pool_full(bool full)
  {
    modify_pool([full](pg_pool_t& pool) {
      if (full) {
        pool.set_flag(pg_pool_t::FLAG_FULL);
      } else {
        pool.unset_flag(pg_pool_t::FLAG_FULL);
      }
    });
  }

  Objecter::Op *new_read_op(uint64_t off, uint64_t len, int flags)
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_READ;
    ops[0].op.extent.offset = off;
    ops[0].op.extent.length = len;
    return new Objecter::Op(object_t("obj"), object_locator_t(ec_pool_id),
                            std::move(ops), flags | CEPH_OSD_FLAG_READ,
                            &done, nullptr);
  }

  ceph_tid_t submit_read(uint64_t off, uint64_t len, int flags)
  {
    ceph_tid_t tid = 0;
    objecter->op_submit(new_read_op(off, len, flags), &tid);
    poll();
    return tid;
  }

  ceph_tid_t submit_write()
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
    ops[0].indata.append("data");
    ops[0].op.extent.length = ops[0].indata.length();
    ceph_tid_t tid = 0;
    objecter->op_submit(new Objecter::Op(object_t("obj"),
                                         object_locator_t(ec_pool_id),
                                         std::move(ops), CEPH_OSD_FLAG_WRITE,
                                         (Context*)nullptr, nullptr),
                        &tid);
    poll();
    return tid;
  }

  shard_id_t shard_of(int osd)
  {
    return shard_id_t(std::ranges::find(acting, osd) - acting.begin());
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

  // The sub-read of a split read to osd.1 is still outstanding when the PG
  // starts a new interval, so the whole read is redriven to the primary.
  void split_read_redriven_on_new_interval(
    const std::function<void()>& new_interval)
  {
    ceph_tid_t parent = submit_read(0, 2 * chunk_size,
                                    CEPH_OSD_FLAG_BALANCE_READS);
    ASSERT_EQ(1u, sent_to(primary).size());
    ASSERT_EQ(1u, sent_to(shard1_osd).size());
    reply(primary, cons[primary]->sent.back());

    // A map that leaves PG 1.0 alone leaves the sub-read alone.
    mark_down(spare_osd);
    EXPECT_EQ(1u, sent_to(shard1_osd).size());
    EXPECT_EQ(1u, sent_to(primary).size());

    new_interval();
    EXPECT_EQ(1u, sent_to(shard1_osd).size());
    ASSERT_EQ(2u, sent_to(primary).size());
    EXPECT_EQ(parent, sent_to(primary).back().first);
    reply(primary, cons[primary]->sent.back());
    EXPECT_EQ(0, done.wait_for(0));
  }

  // The single-chunk read 4K~4K goes directly to osd.1, which holds shard 1.
  // Once the PG starts a new interval, it is redriven to the primary.
  void direct_read_redriven_on_new_interval(
    const std::function<void()>& new_interval, int new_primary)
  {
    ceph_tid_t tid = submit_read(chunk_size, chunk_size,
                                 CEPH_OSD_FLAG_BALANCE_READS);
    ASSERT_EQ(1u, sent_to(shard1_osd).size());
    EXPECT_EQ(std::make_pair(tid, shard_of(shard1_osd)),
              sent_to(shard1_osd).back());

    new_interval();
    EXPECT_EQ(1u, sent_to(shard1_osd).size());
    ASSERT_EQ(1u, sent_to(new_primary).size());
    EXPECT_EQ(std::make_pair(tid, shard_of(new_primary)),
              sent_to(new_primary).back());
    reply(new_primary, cons[new_primary]->sent.back());
    EXPECT_EQ(0, done.wait_for(0));
  }
};

TEST_F(TestSplitOpMapChange, ECSplitReadRedrivesWhenMinSizeChanges)
{
  split_read_redriven_on_new_interval([this] { raise_min_size(); });
}

TEST_F(TestSplitOpMapChange, ECSplitReadRedrivesWhenOtherShardOsdDown)
{
  split_read_redriven_on_new_interval([this] { mark_down(parity_osd); });
}

TEST_F(TestSplitOpMapChange, ECSplitReadRedrivesWhenShardOsdDown)
{
  split_read_redriven_on_new_interval([this] { mark_down(shard1_osd); });
}

TEST_F(TestSplitOpMapChange, ECDirectReadRedrivesWhenPrimaryMoves)
{
  direct_read_redriven_on_new_interval([this] {
    advance_map([this](OSDMap::Incremental& inc) {
      inc.new_primary_temp[pgid] = parity_osd;
    });
  }, parity_osd);
}

TEST_F(TestSplitOpMapChange, ECDirectReadRedrivesWhenMinSizeChanges)
{
  direct_read_redriven_on_new_interval([this] { raise_min_size(); }, primary);
}

// A map can land while _op_submit() has the rwlock dropped to relock for the
// first sub-read of a split read, so the sub-read to osd.1 has a target from
// the older map.  Neither sub-read is sent, and the next change to the PG
// redrives the whole read to the primary.
TEST_F(TestSplitOpMapChange, ECSplitReadNewIntervalDuringSubmit)
{
  g_ceph_context->_conf.set_val_or_die("objecter_debug_inject_relock_delay",
                                       "true");
  objecter->relock_delay = [this] {
    // Only the first sub-read relocks.
    g_ceph_context->_conf.set_val_or_die("objecter_debug_inject_relock_delay",
                                         "false");
    raise_min_size();
  };
  ceph_tid_t parent = submit_read(0, 2 * chunk_size,
                                  CEPH_OSD_FLAG_BALANCE_READS);
  EXPECT_TRUE(sent_to(primary).empty());
  EXPECT_TRUE(sent_to(shard1_osd).empty());

  mark_down(parity_osd);
  EXPECT_TRUE(sent_to(shard1_osd).empty());
  ASSERT_EQ(1u, sent_to(primary).size());
  EXPECT_EQ(parent, sent_to(primary).back().first);
  reply(primary, cons[primary]->sent.back());
  EXPECT_EQ(0, done.wait_for(0));
}

// An ORDER_READS_WRITES read must not overtake a write that a full pool
// pauses.
TEST_F(TestSplitOpMapChange, RWOrderedReadWaitsForWriteOnFullPool)
{
  set_pool_full(true);
  ceph_tid_t write = submit_write();
  ceph_tid_t read = submit_read(0, 1, CEPH_OSD_FLAG_RWORDERED);
  EXPECT_TRUE(sent_to(primary).empty());

  set_pool_full(false);
  ASSERT_EQ(2u, sent_to(primary).size());
  EXPECT_EQ(write, sent_to(primary)[0].first);
  EXPECT_EQ(read, sent_to(primary)[1].first);
}

TEST_F(TestSplitOpMapChange, RWOrderedReadResentAfterWriteWhenPoolFull)
{
  ceph_tid_t write = submit_write();
  ceph_tid_t read = submit_read(0, 1, CEPH_OSD_FLAG_RWORDERED);
  ASSERT_EQ(2u, sent_to(primary).size());

  set_pool_full(true);
  EXPECT_EQ(2u, sent_to(primary).size());

  set_pool_full(false);
  ASSERT_EQ(4u, sent_to(primary).size());
  EXPECT_EQ(write, sent_to(primary)[2].first);
  EXPECT_EQ(read, sent_to(primary)[3].first);
}

// FULL_TRY ops do not respect the full flag, so are not held back.
TEST_F(TestSplitOpMapChange, RWOrderedFullTryReadSentOnFullPool)
{
  set_pool_full(true);
  submit_read(0, 1, CEPH_OSD_FLAG_RWORDERED | CEPH_OSD_FLAG_FULL_TRY);
  EXPECT_EQ(1u, sent_to(primary).size());
}

// A balanced read of a pool over two zones whose acting set holds only one
// zone, as when CRUSH finds one zone, reads from that zone
TEST_F(TestSplitOpMapChange, ECBalancedShardWithOneZoneInActingSet)
{
  constexpr int64_t two_zone_pool_id = 2;
  auto pool = objecter->with_osdmap([](const OSDMap& o) {
    return *o.get_pg_pool(ec_pool_id);
  });
  pool.num_zones = 2;
  pool.size = 6;
  advance_map([&](OSDMap::Incremental& inc) {
    inc.new_pool_max = two_zone_pool_id;
    inc.new_pools[two_zone_pool_id] = pool;
  });

  Objecter::op_target_t target(object_t("obj"),
                               object_locator_t(two_zone_pool_id), 0);
  target.target_oloc = target.base_oloc;
  target.acting = acting;
  std::optional<int> local_zone;
  for (int i = 0; i < 20; i++) {
    EXPECT_EQ(shard_id_t(1), ECSplitOp::choose_read_shard(
      *objecter, g_ceph_context, target, false, shard_id_t(1), local_zone));
  }
}

TEST_F(TestSplitOpMapChange, ECSplitReadWithCallSendsCallToThePrimary)
{
  bufferlist in, call_out, read_out;
  int call_rval = -1;
  ::ObjectOperation op;
  op.call("cls_hello", "say_hello", in, &call_out, nullptr, &call_rval);
  op.read(0, 2 * chunk_size, &read_out, nullptr, nullptr);

  C_SaferCond onack;
  objecter->read(object_t("obj"), object_locator_t(ec_pool_id), op,
                 CEPH_NOSNAP, nullptr, CEPH_OSD_FLAG_BALANCE_READS, &onack);
  poll();

  ASSERT_EQ(1u, cons[primary]->sent.size());
  ASSERT_EQ(1u, cons[shard1_osd]->sent.size());
  EXPECT_TRUE(cons[parity_osd]->sent.empty());
  auto sent_ops = [this](int osd) {
    return boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(
      cons[osd]->sent.front());
  };
  auto has_call = [](const auto& m) {
    return std::ranges::any_of(m->ops, [](const OSDOp& o) {
      return o.op.op == CEPH_OSD_OP_CALL;
    });
  };
  EXPECT_TRUE(has_call(sent_ops(primary)));
  EXPECT_FALSE(has_call(sent_ops(shard1_osd)));

  const std::string hello = "Hello, world!";
  std::map<shard_id_t, eversion_t> versions;
  for (unsigned shard = 0; shard < acting.size(); shard++) {
    versions[shard_id_t(shard)] = eversion_t();
  }
  for (int osd : {primary, shard1_osd}) {
    auto m = sent_ops(osd);
    std::vector<pg_log_op_return_item_t> returns(m->ops.size());
    for (unsigned i = 0; i < m->ops.size(); i++) {
      auto& r = returns[i];
      r.rval = 0;
      switch (m->ops[i].op.op) {
      case CEPH_OSD_OP_CALL:
        r.bl.append(hello);
        break;
      case CEPH_OSD_OP_GET_INTERNAL_VERSIONS:
        encode(versions, r.bl);
        break;
      case CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2:
        encode(internal_versions_v2_response_t{versions}, r.bl);
        break;
      default:
        r.bl.append(std::string(m->ops[i].op.extent.length,
                                static_cast<char>('a' + osd)));
        break;
      }
    }
    auto reply = ceph::make_message<MOSDOpReply>();
    reply->set_tid(m->get_tid());
    reply->set_result(0);
    reply->set_op_returns(returns);
    reply->set_connection(cons[osd]);
    objecter->ms_fast_dispatch2(reply);
    poll();
  }

  EXPECT_EQ(0, onack.wait_for(0));
  EXPECT_EQ(hello, call_out.to_str());
  EXPECT_EQ(0, call_rval);
  EXPECT_EQ(std::string(chunk_size, 'a') + std::string(chunk_size, 'b'),
            read_out.to_str());
}

// A localized read of a replicated pool over two zones is split between the
// replicas in the client's zone. A replicated acting set is not ordered by
// zone, so the zone of each replica must come from CRUSH, not its position.
class TestReplicaLocalizedSplitRead : public ::testing::Test {
protected:
  static constexpr int num_osds = 4;
  static constexpr int64_t pool_id = 1;
  // primary osd.2 in dc1, then the zones interleaved
  const std::vector<int> acting = {2, 0, 3, 1};
  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  std::map<int, ceph::ref_t<RecordingConnection>> cons;
  C_SaferCond done;

  void SetUp() override
  {
    g_ceph_context->_conf.set_val_or_die("osd_min_split_replica_read_size",
                                         "4096");
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }

    // datacenter dc0 holds osd.0 and osd.1, dc1 osd.2 and osd.3
    CrushWrapper crush;
    crush.create();
    OSDMap::_build_crush_types(crush);
    int rootid = 0;
    ceph_assert(crush.add_bucket(0, CRUSH_BUCKET_STRAW2, CRUSH_HASH_DEFAULT,
                                 crush.get_type_id("root"), 0, nullptr,
                                 nullptr, &rootid) == 0);
    crush.set_item_name(rootid, "default");
    for (int osd = 0; osd < num_osds; osd++) {
      std::map<std::string, std::string> loc = {
        {"root", "default"},
        {"datacenter", "dc" + std::to_string(osd / 2)},
        {"host", "host" + std::to_string(osd)}};
      crush.insert_item(g_ceph_context, osd, 1.0, "osd." + std::to_string(osd),
                        loc);
    }
    crush.finalize();
    OSDMap::Incremental crush_inc(map.get_epoch() + 1);
    crush_inc.fsid = map.get_fsid();
    crush.encode(crush_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    map.apply_incremental(crush_inc);

    pg_pool_t rep;
    rep.type = pg_pool_t::TYPE_REPLICATED;
    rep.size = 4;
    rep.min_size = 1;
    rep.num_zones = 2;
    rep.replica = 2;
    rep.peering_crush_bucket_count = 2;
    rep.peering_crush_bucket_target = 2;
    rep.peering_crush_bucket_barrier = crush.get_type_id("datacenter");
    rep.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
    rep.set_pg_num(1);
    rep.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, rep);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, pool_id), acting);

    objecter->start(&map);
    objecter->crush_location = {{"datacenter", "dc0"}};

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
    g_ceph_context->_conf.set_val_or_die("osd_min_split_replica_read_size",
                                         "0");
  }
};

TEST_F(TestReplicaLocalizedSplitRead, ReadsOnlyLocalZoneReplicas)
{
  osdc_opvec ops(1);
  ops[0].op.op = CEPH_OSD_OP_READ;
  ops[0].op.extent.offset = 0;
  ops[0].op.extent.length = 1 << 20;
  ceph_tid_t tid = 0;
  objecter->op_submit(
    new Objecter::Op(object_t("obj"), object_locator_t(pool_id),
                     std::move(ops),
                     CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_LOCALIZE_READS,
                     &done, nullptr),
    &tid);
  ioc.restart();
  ioc.poll();

  EXPECT_FALSE(cons[0]->sent.empty());
  EXPECT_FALSE(cons[1]->sent.empty());
  EXPECT_TRUE(cons[2]->sent.empty()) << "osd.2 is in dc1";
  EXPECT_TRUE(cons[3]->sent.empty()) << "osd.3 is in dc1";
}

// librados sends set-chunk, tier-flush and tier-evict as read ops, but the OSD
// orders them with writes and rejects them if they carry replica-read flags.
TEST_F(TestReplicaLocalizedSplitRead, CacheOpsGoToPrimaryWithoutReplicaFlags)
{
  for (int opcode : {CEPH_OSD_OP_SET_CHUNK, CEPH_OSD_OP_TIER_FLUSH,
                     CEPH_OSD_OP_TIER_EVICT}) {
    osdc_opvec ops(1);
    ops[0].op.op = opcode;
    objecter->op_submit(
      new Objecter::Op(object_t("obj"), object_locator_t(pool_id),
                       std::move(ops),
                       CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_LOCALIZE_READS,
                       (Context*)nullptr, nullptr),
      nullptr);
    ioc.restart();
    ioc.poll();
  }

  EXPECT_TRUE(cons[0]->sent.empty());
  EXPECT_TRUE(cons[1]->sent.empty());
  EXPECT_TRUE(cons[3]->sent.empty());
  ASSERT_EQ(3u, cons[2]->sent.size()) << "osd.2 is the primary";
  for (auto& m : cons[2]->sent) {
    auto op = boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m);
    EXPECT_EQ(0, op->get_flags() & (CEPH_OSD_FLAG_BALANCE_READS |
                                    CEPH_OSD_FLAG_LOCALIZE_READS));
  }
}

// A split read that also carries an object class call. The call goes to the
// primary, which a localized read never picks as its reference replica, so
// the two parts of the reply are collected from different sub-reads.
class TestReplicaSplitReadWithCall : public TestReplicaLocalizedSplitRead {
protected:
  /// Fill character of the chunk each sub-read was asked for, by offset.
  std::map<uint64_t, std::string> read_chunks;

  void SetUp() override
  {
    // Without the opt-in, SplitOp::create() keeps an op holding a call on
    // the primary and does not split it at all.
    g_ceph_context->_conf.set_val_or_die(
        "rados_replica_read_policy_on_objclass", "true");
    TestReplicaLocalizedSplitRead::SetUp();
  }

  void TearDown() override
  {
    TestReplicaLocalizedSplitRead::TearDown();
    g_ceph_context->_conf.set_val_or_die(
        "rados_replica_read_policy_on_objclass", "false");
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>> only_sent_to(int osd)
  {
    EXPECT_EQ(1u, cons[osd]->sent.size());
    if (cons[osd]->sent.size() != 1) {
      return nullptr;
    }
    return boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(
        cons[osd]->sent.front());
  }

  /// Reply to one sub-op with what an OSD would return for each of its ops:
  /// the class output for a call, matching versions for the torn read check,
  /// and a chunk of recognisable data for a read.
  void reply_to(int osd, const std::string& call_out)
  {
    auto m = only_sent_to(osd);
    ASSERT_TRUE(m);

    std::vector<pg_log_op_return_item_t> returns(m->ops.size());
    for (unsigned i = 0; i < m->ops.size(); i++) {
      auto& r = returns[i];
      r.rval = 0;
      switch (m->ops[i].op.op) {
      case CEPH_OSD_OP_CALL:
        r.bl.append(call_out);
        break;
      case CEPH_OSD_OP_GET_INTERNAL_VERSIONS: {
        std::map<shard_id_t, eversion_t> versions{
            {shard_id_t::NO_SHARD, eversion_t()}};
        encode(versions, r.bl);
        break;
      }
      case CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2: {
        internal_versions_v2_response_t versions;
        versions.shard_versions[shard_id_t::NO_SHARD] = eversion_t();
        encode(versions, r.bl);
        break;
      }
      default: {
        auto offset = m->ops[i].op.extent.offset;
        std::string chunk(m->ops[i].op.extent.length,
                          static_cast<char>('a' + read_chunks.size()));
        read_chunks[offset] = chunk;
        r.bl.append(chunk);
        break;
      }
      }
    }

    auto reply = ceph::make_message<MOSDOpReply>();
    reply->set_tid(m->get_tid());
    reply->set_result(0);
    reply->set_op_returns(returns);
    reply->set_connection(cons[osd]);
    objecter->ms_fast_dispatch2(reply);
    poll();
  }

  /// The whole object, in offset order, as the sub-reads returned it.
  std::string expected_read() const
  {
    std::string expected;
    for (const auto& [offset, chunk] : read_chunks) {
      expected += chunk;
    }
    return expected;
  }
};

TEST_F(TestReplicaSplitReadWithCall, CallReplyComesFromThePrimary)
{
  bufferlist in, call_out, read_out;
  int call_rval = -1;
  ::ObjectOperation op;
  op.call("cls_hello", "say_hello", in, &call_out, nullptr, &call_rval);
  op.read(0, 4 * 4096, &read_out, nullptr, nullptr);

  C_SaferCond onack;
  objecter->read(object_t("obj"), object_locator_t(pool_id), op, CEPH_NOSNAP,
                 nullptr, CEPH_OSD_FLAG_LOCALIZE_READS, &onack);
  poll();

  // The read is split between the two replicas in the client's zone, and the
  // call goes to the primary on its own, outside that zone.
  ASSERT_TRUE(only_sent_to(0));
  ASSERT_TRUE(only_sent_to(1));
  ASSERT_TRUE(only_sent_to(2));
  EXPECT_TRUE(cons[3]->sent.empty()) << "osd.3 is in dc1";
  EXPECT_EQ(CEPH_OSD_OP_CALL, only_sent_to(2)->ops.at(0).op.op)
      << "osd.2 is the primary and should have been sent the call";

  const std::string hello = "Hello, world!";
  for (int osd : {0, 1, 2}) {
    ASSERT_NO_FATAL_FAILURE(reply_to(osd, hello));
  }

  EXPECT_EQ(0, onack.wait_for(0));
  EXPECT_EQ(hello, call_out.to_str());
  EXPECT_EQ(0, call_rval);
  EXPECT_EQ(expected_read(), read_out.to_str());
}
