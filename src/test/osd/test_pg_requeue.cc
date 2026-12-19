// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Ali Doosti
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <unistd.h>

#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "global/global_context.h"
#include "include/msgr.h"
#include "messages/MOSDOp.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "msg/msg_types.h"
#include "os/ObjectStore.h"
#include "osd/ECExtentCache.h"
#include "osd/OSD.h"
#include "osd/OSDMap.h"
#include "osd/OpRequest.h"
#include "osd/PrimaryLogPG.h"
#include "osd/osd_types.h"
#include "test/osd/OSDMapTestHelpers.h"

namespace {

std::vector<ceph_tid_t> tids_of(const std::list<OpRequestRef>& ops)
{
  std::vector<ceph_tid_t> out;
  for (const auto& op : ops) {
    out.push_back(op->get_req<MOSDOp>()->get_tid());
  }
  return out;
}

using Tids = std::vector<ceph_tid_t>;

// A PG needs an OSDService and a CephContext; an OSD that was never
// init()ed provides both.
struct TestOSD : public OSD {
  using OSD::OSD;
  OSDService& test_service() { return service; }
};

// The waiting lists and requeue_ops() are protected; a subclass reaches
// them without touching the production headers.
struct TestPG : public PrimaryLogPG {
  using PrimaryLogPG::PrimaryLogPG;
  using OpWaitingList = PG::OpWaitingList;

  void set_waiting_for_readable(const std::vector<OpRequestRef>& ops)
  {
    waiting_for_readable.assign(ops.begin(), ops.end());
  }

  void set_waiting_for_coro_op(const std::vector<OpRequestRef>& ops,
                               bool in_flight)
  {
    waiting_for_coro_op.assign(ops.begin(), ops.end());
    coro_op_in_flight = in_flight;
  }

  void set_map_waiter(const entity_name_t& client, const OpRequestRef& op)
  {
    waiting_for_map[client] = {op};
  }

  Tids readable() const { return tids_of(waiting_for_readable); }
  Tids coro() const { return tids_of(waiting_for_coro_op); }

  Tids map_waiters(const entity_name_t& client) const
  {
    auto p = waiting_for_map.find(client);
    return p == waiting_for_map.end() ? Tids{} : tids_of(p->second);
  }

  // requeue_ops() empties the list it is given
  void requeue(const std::vector<OpRequestRef>& ops, OpWaitingList from)
  {
    std::list<OpRequestRef> ls(ops.begin(), ops.end());
    requeue_ops(ls, from);
    EXPECT_TRUE(ls.empty());
  }
};

class RequeueOpsTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;
  using OpWaitingList = TestPG::OpWaitingList;

  void SetUp() override
  {
    auto cct = g_ceph_context;
    tracker = std::make_unique<OpTracker>(cct, false, 1);
    io_context_pool = std::make_unique<ceph::async::io_context_pool>(1);
    store = ObjectStore::create(cct, "memstore", "/tmp/requeue_ops_test", "");
    Messenger *ms = Messenger::create(cct, "async",
                                      entity_name_t::OSD(0), "requeue_ops_test",
                                      getpid());
    ms->set_cluster_protocol(CEPH_OSD_PROTOCOL);
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    monclient = std::make_unique<MonClient>(cct, *io_context_pool);
    monclient->build_initial_monmap();
    osd = std::make_unique<TestOSD>(cct, std::move(store), 0,
                                    ms, ms, ms, ms, ms, ms, ms,
                                    monclient.get(), "", "", *io_context_pool);

    auto map = std::make_shared<OSDMap>();
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map->build_simple(cct, 1, fsid, 1) == 0);
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.min_size = 1;
    pool.crush_rule = 0;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    pool.flags = pg_pool_t::FLAG_HASHPSPOOL;
    OSDMapTestHelpers::add_pool(*map, pool_id, pool, "r");
    osdmap = map;

    PGPool pgpool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "r");
    std::map<std::string, std::string> ec_profile;
    spg_t spgid(pg_t(0, pool_id), shard_id_t::NO_SHARD);
    pg = std::make_unique<TestPG>(&osd->test_service(), osdmap, pgpool,
                                  ec_profile, spgid, lru);
  }

  void TearDown() override
  {
    // the ops report to the tracker while they are destroyed
    pg.reset();
    tracker.reset();
    // like unittest_osdscrub, an OSD that was never init()ed is not torn down
    (void)osd.release();
  }

  // a client write; the tests compare the order of ops by their tid
  OpRequestRef op(int64_t client, ceph_tid_t tid)
  {
    hobject_t hoid;
    spg_t pgid(pg_t(0, pool_id), shard_id_t::NO_SHARD);
    auto *m = new MOSDOp(0, tid, hoid, pgid, 1, 0, 0);
    m->set_src(entity_name_t::CLIENT(client));
    m->get();  // the reference OpRequest takes over
    return tracker->create_request<OpRequest, Message*>(m);
  }

  std::unique_ptr<OpTracker> tracker;
  std::unique_ptr<ceph::async::io_context_pool> io_context_pool;
  std::unique_ptr<ObjectStore> store;
  std::unique_ptr<MonClient> monclient;
  std::unique_ptr<TestOSD> osd;
  OSDMapRef osdmap;
  ECExtentCache::LRU lru{0};
  std::unique_ptr<TestPG> pg;
};

} // anonymous namespace

// Ops requeued from a waiting list that is examined before the "not
// readable" gate land at the back of waiting_for_readable. They must keep
// their order there, after the ops that were already waiting.
TEST_F(RequeueOpsTest, AppendedToReadableKeepsOrder)
{
  pg->set_waiting_for_readable({op(1, 100)});
  pg->requeue({op(1, 101), op(1, 102), op(1, 103)},
              OpWaitingList::PEERED);
  EXPECT_EQ((Tids{100, 101, 102, 103}), pg->readable());
}

// The same for ops that leave waiting_for_readable while a coroutine op is
// in flight: they are appended to waiting_for_coro_op.
TEST_F(RequeueOpsTest, AppendedToCoroOpKeepsOrder)
{
  pg->set_waiting_for_coro_op({op(1, 100)}, true);
  pg->requeue({op(1, 101), op(1, 102), op(1, 103)},
              OpWaitingList::READABLE);
  EXPECT_EQ((Tids{100, 101, 102, 103}), pg->coro());
}

// Ops from a waiting list examined after the gate are older than the ops
// parked there: they go to the front, in order.
TEST_F(RequeueOpsTest, PrependedToReadableKeepsOrder)
{
  pg->set_waiting_for_readable({op(1, 200)});
  pg->requeue({op(1, 101), op(1, 102), op(1, 103)},
              OpWaitingList::SCRUB);
  EXPECT_EQ((Tids{101, 102, 103, 200}), pg->readable());
}

// Ops of a client that waits on the map are always put at the front of
// that client's list, even when the rest of the batch is appended.
TEST_F(RequeueOpsTest, MapWaitersGoToFrontWhileOthersAppend)
{
  const auto client1 = entity_name_t::CLIENT(1);
  pg->set_waiting_for_readable({op(2, 100)});
  pg->set_map_waiter(client1, op(1, 90));
  pg->requeue({op(1, 101), op(2, 201), op(1, 102)},
              OpWaitingList::PEERED);
  EXPECT_EQ((Tids{101, 102, 90}), pg->map_waiters(client1));
  EXPECT_EQ((Tids{100, 201}), pg->readable());
}
