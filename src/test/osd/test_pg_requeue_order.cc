// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Order of client ops that PG::requeue_op() moves between waiting lists.
 *
 * Each test parks the ops of one client on several lists, oldest op on the
 * list that is checked last, opens the gates in some order and compares the
 * order in which the ops reach the op queue.
 */

#include <unistd.h>

#include <gtest/gtest.h>

#include "global/global_context.h"
#include "messages/MOSDOp.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/OSD.h"
#include "osd/PrimaryLogPG.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std;

using Tids = vector<ceph_tid_t>;

struct TestOSD : public OSD {
  using OSD::OSD;
  OSDService &get_service() { return service; }

  // take everything out of the op queue
  Tids drain() {
    Tids tids;
    for (auto *shard : shards) {
      while (!shard->scheduler->empty()) {
        auto work = shard->scheduler->dequeue();
        auto *item = get_if<ceph::osd::scheduler::OpSchedulerItem>(&work);
        ceph_assert(item);
        tids.push_back((*item->maybe_get_op())->get_req()->get_tid());
      }
    }
    return tids;
  }
};

struct TestPG : public PrimaryLogPG {
  using PrimaryLogPG::PrimaryLogPG;

  void wait_for_map(const OpRequestRef &op) {
    waiting_for_map[op->get_source()].push_back(op);
  }
  void wait_for_readable(const OpRequestRef &op) {
    waiting_for_readable.push_back(op);
  }
  void wait_for_coro_op(const OpRequestRef &op) {
    coro_op_in_flight = true;
    waiting_for_coro_op.push_back(op);
  }

  void object_recovered(list<OpRequestRef> ops) {
    requeue_ops(ops, OpWaitingList::DEGRADED_OBJECT);
  }
  void map_arrived() {
    requeue_map_waiters();
  }
  void became_readable() {
    requeue_ops(waiting_for_readable, OpWaitingList::READABLE);
  }
};

class RequeueOrderTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;
  static constexpr int client = 4795;

  unique_ptr<ceph::async::io_context_pool> icp;
  unique_ptr<MonClient> monc;
  unique_ptr<OpTracker> tracker;
  TestOSD *osd = nullptr;
  ECExtentCache::LRU lru{0};
  unique_ptr<TestPG> pg;

  void SetUp() override {
    CephContext *cct = g_ceph_context;
    icp = make_unique<ceph::async::io_context_pool>(1);
    monc = make_unique<MonClient>(cct, *icp);
    monc->build_initial_monmap();
    tracker = make_unique<OpTracker>(cct, false, 1);
    Messenger *ms = Messenger::create(cct, "async", entity_name_t::OSD(0),
                                      "requeue_order", getpid());
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    osd = new TestOSD(cct, ObjectStore::create(cct, "memstore", "", ""), 0,
                      ms, ms, ms, ms, ms, ms, ms, monc.get(), "", "", *icp);

    auto osdmap = make_shared<OSDMap>();
    uuid_d fsid;
    ceph_assert(osdmap->build_simple(cct, 1, fsid, 1) == 0);
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(osdmap, pool_id, pool, "p");
    pg = make_unique<TestPG>(
      &osd->get_service(), osdmap,
      PGPool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "p"),
      map<string, string>(), spg_t(pg_t(0, pool_id)), lru);
  }

  void TearDown() override {
    pg.reset();
    tracker.reset();
    // as in unittest_osdscrub, the OSD was never init()ed and is not freed
  }

  OpRequestRef op(ceph_tid_t tid) {
    spg_t pgid(pg_t(0, pool_id));
    auto *m = new MOSDOp(0, tid, hobject_t(), pgid, 1, 0, 0);
    m->set_src(entity_name_t::CLIENT(client));
    return tracker->create_request<OpRequest, Message*>(m);
  }
};

// Writes 1 and 2 wait for the recovery of their object. Newer ops wait for a
// coroutine op, the newest one for a map. This is teuthology job 869327.
TEST_F(RequeueOrderTest, CoroAndMapWaitersMapFirst)
{
  pg->wait_for_coro_op(op(3));
  pg->wait_for_coro_op(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->map_arrived();
  pg->on_coroutine_complete();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

TEST_F(RequeueOrderTest, CoroAndMapWaitersCoroFirst)
{
  pg->wait_for_coro_op(op(3));
  pg->wait_for_coro_op(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->on_coroutine_complete();
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

TEST_F(RequeueOrderTest, ReadableAndMapWaiters)
{
  pg->wait_for_readable(op(3));
  pg->wait_for_readable(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->became_readable();
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

// One closed gate at a time
TEST_F(RequeueOrderTest, CoroWaiters)
{
  pg->wait_for_coro_op(op(3));

  pg->object_recovered({op(1), op(2)});
  pg->on_coroutine_complete();
  EXPECT_EQ(Tids({1, 2, 3}), osd->drain());
}

TEST_F(RequeueOrderTest, MapWaiters)
{
  pg->wait_for_map(op(3));

  pg->object_recovered({op(1), op(2)});
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3}), osd->drain());
}
