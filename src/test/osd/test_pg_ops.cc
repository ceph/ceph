// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Runs single ops in a PrimaryLogPG with a MemStore, without a cluster. The
 * backend can hold back what an EC pool does later than a replicated one, so
 * that a test decides what happens in between.
 */

#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include <gtest/gtest.h>

#include "common/Cond.h"
#include "global/global_context.h"
#include "include/Context.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/OSD.h"
#include "osd/PrimaryLogPG.h"
#include "osd/ReplicatedBackend.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std;

struct TestOSD : public OSD {
  using OSD::OSD;
  OSDService &get_service() { return service; }
};

// Keeps the replies
struct ClientConnection : public MockConnection {
  vector<boost::intrusive_ptr<MOSDOpReply>> replies;

  int send_msg(MessageRef &&m) override {
    replies.push_back(boost::static_pointer_cast<MOSDOpReply>(std::move(m)));
    return 0;
  }
};

// Everything here needs the PG lock
struct TestBackend : public ReplicatedBackend {
  using ReplicatedBackend::ReplicatedBackend;

  struct Write {
    hobject_t oid;
    object_stat_sum_t delta_stats;
    eversion_t version;
    PGTransactionUPtr t;
    eversion_t trim_to;
    eversion_t committed_to;
    vector<pg_log_entry_t> log_entries;
    optional<pg_hit_set_history_t> hset_history;
    Context *on_all_commit;
    ceph_tid_t tid;
    osd_reqid_t reqid;
    OpRequestRef op;
  };
  // Writes that are neither logged nor in the store yet
  bool hold_writes = false;
  list<Write> held_writes;

  void submit_transaction(
    const hobject_t &oid,
    const object_stat_sum_t &delta_stats,
    const eversion_t &version,
    PGTransactionUPtr &&t,
    const eversion_t &trim_to,
    const eversion_t &committed_to,
    vector<pg_log_entry_t> &&log_entries,
    optional<pg_hit_set_history_t> &hset_history,
    Context *on_all_commit,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    OpRequestRef op) override {
    held_writes.push_back(Write{
      oid, delta_stats, version, std::move(t), trim_to, committed_to,
      std::move(log_entries), hset_history, on_all_commit, tid, reqid, op});
    if (!hold_writes) {
      submit_next();
    }
  }
  void submit_next() {
    Write write = std::move(held_writes.front());
    held_writes.pop_front();
    ReplicatedBackend::submit_transaction(
      write.oid, write.delta_stats, write.version, std::move(write.t),
      write.trim_to, write.committed_to, std::move(write.log_entries),
      write.hset_history, write.on_all_commit, write.tid, write.reqid,
      write.op);
  }

  void on_change() override {
    for (auto &write : held_writes) {
      delete write.on_all_commit;
    }
    held_writes.clear();
    ReplicatedBackend::on_change();
  }
};

struct TestPG : public PrimaryLogPG {
  TestBackend *const backend;

  TestPG(OSDService *service, OSDMapRef osdmap, const PGPool &pool,
         spg_t pgid, ECExtentCache::LRU &lru)
    : PrimaryLogPG(service, osdmap, pool, map<string, string>(), pgid, lru),
      backend(new TestBackend(this, coll, ch, service->store, cct)) {
    pgbackend.reset(backend);
  }

  using PrimaryLogPG::get_object_context;

  // What do_op() does with an op after its checks. These would stop it, as
  // the PG does not get as far as being active.
  void run(const OpRequestRef &op) {
    auto *m = static_cast<MOSDOp*>(op->get_nonconst_req());
    auto obc = get_object_context(m->get_hobj(), op->may_write());
    ceph_assert(obc);
    auto *ctx = new OpContext(op, m->get_reqid(), &m->ops, obc, this);
    bool locked = get_rw_locks(op->rwordered(), ctx);
    ceph_assert(locked);
    execute_ctx(ctx);
  }
};

class PGOpsTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;

  unique_ptr<ceph::async::io_context_pool> icp;
  unique_ptr<MonClient> monc;
  unique_ptr<OpTracker> tracker;
  TestOSD *osd = nullptr;
  ObjectStore *store = nullptr;
  ECExtentCache::LRU lru{0};
  shared_ptr<OSDMap> osdmap = make_shared<OSDMap>();
  boost::intrusive_ptr<TestPG> pg;
  ceph::ref_t<ClientConnection> con = ceph::make_ref<ClientConnection>();

  void SetUp() override {
    CephContext *cct = g_ceph_context;
    icp = make_unique<ceph::async::io_context_pool>(1);
    monc = make_unique<MonClient>(cct, *icp);
    monc->build_initial_monmap();
    tracker = make_unique<OpTracker>(cct, false, 1);
    Messenger *ms = Messenger::create(cct, "async", entity_name_t::OSD(0),
                                      "pg_ops", getpid());
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    // without a path it keeps everything in memory
    auto memstore = ObjectStore::create(cct, "memstore", "", "");
    ASSERT_EQ(0, memstore->mkfs());
    ASSERT_EQ(0, memstore->mount());
    store = memstore.get();
    // as OSD::mkfs(). Each PG keeps the snaps of its clones in this object.
    auto meta_ch = store->create_new_collection(coll_t::meta());
    ObjectStore::Transaction meta;
    meta.create_collection(coll_t::meta(), 0);
    meta.touch(coll_t::meta(), OSD::make_snapmapper_oid());
    ASSERT_EQ(0, store->queue_transaction(meta_ch, std::move(meta)));
    osd = new TestOSD(cct, std::move(memstore), 0,
                      ms, ms, ms, ms, ms, ms, ms, monc.get(), "", "", *icp);

    uuid_d fsid;
    ASSERT_EQ(0, osdmap->build_simple(cct, 1, fsid, 1));
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(osdmap, pool_id, pool, "p");
    OSDMapTestHelpers::add_osd(osdmap, 0);
    OSDMapTestHelpers::mark_osd_up(osdmap, 0);
    osdmap->require_osd_release = ceph_release_t(CEPH_RELEASE);
    osd->get_service().publish_map(osdmap);

    spg_t pgid(pg_t(0, pool_id));
    pg = new TestPG(
      &osd->get_service(), osdmap,
      PGPool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "p"), pgid, lru);
    pg->ch = store->create_new_collection(pg->get_coll());
    PeeringCtx rctx;
    create_pg_collection(rctx.transaction, pgid, 0);
    init_pg_ondisk(rctx.transaction, pgid, osdmap->get_pg_pool(pool_id));
    pg_history_t history;
    history.epoch_created = history.epoch_pool_created =
      history.same_interval_since = history.same_up_since =
      history.same_primary_since = osdmap->get_epoch();
    {
      scoped_lock l{*pg};
      pg->init(0, {0}, 0, {0}, 0, history, PastIntervals(), rctx.transaction);
      // the PG gets as far as choosing the acting set
      pg->handle_initialize(rctx);
      pg->handle_activate_map(rctx, osdmap->get_epoch());
      ASSERT_EQ(0, store->queue_transaction(pg->ch,
                                            std::move(rctx.transaction)));
    }
    // there must be no object contexts before the flush of peering is done
    wait_for_commits();
  }

  void TearDown() override {
    if (pg) {
      wait_for_commits();
      // the object contexts have references to the PG
      pg->shutdown();
    }
    if (store) {
      store->umount();
    }
    pg.reset();
    tracker.reset();
    // as in unittest_osdscrub, the OSD was never init()ed and is not freed
  }

  // The PG knows of all commits of the store when this returns. These take the
  // PG lock, so the caller must not have it.
  void wait_for_commits() {
    C_SaferCond done;
    ObjectStore::Transaction t;
    t.register_on_commit(&done);
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
    done.wait();
  }

  static hobject_t hoid(const string &name, snapid_t snap = CEPH_NOSNAP) {
    return hobject_t(object_t(name), "", snap, 0x1234, pool_id, "");
  }

  static OSDOp write(uint64_t offset, const string &data) {
    OSDOp op(CEPH_OSD_OP_WRITE);
    op.op.extent.offset = offset;
    op.op.extent.length = data.size();
    op.indata.append(data);
    return op;
  }

  static OSDOp read(uint64_t offset, uint64_t length) {
    OSDOp op(CEPH_OSD_OP_READ);
    op.op.extent.offset = offset;
    op.op.extent.length = length;
    return op;
  }

  // The tids of different ops must rise, one with the same tid is a resend
  OpRequestRef request(ceph_tid_t tid, const string &name,
                       const vector<OSDOp> &ops, int flags = 0) {
    for (auto &op : ops) {
      flags |= ceph_osd_op_mode_modify(op.op.op) ? CEPH_OSD_FLAG_WRITE :
        CEPH_OSD_FLAG_READ;
    }
    spg_t pgid = pg->pg_id;
    auto *m = new MOSDOp(0, tid, hoid(name), pgid, osdmap->get_epoch(), flags,
                         0);
    m->set_src(entity_name_t::CLIENT(4795));
    m->set_connection(con);
    m->ops = ops;
    auto op = tracker->create_request<OpRequest, Message*>(m);
    ceph_assert(op->maybe_init_op_info(*osdmap) == 0);
    return op;
  }
};

TEST_F(PGOpsTest, WriteAndRead)
{
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "some data")}));
  }
  wait_for_commits();
  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(0, con->replies[0]->get_result());

  scoped_lock l{*pg};
  pg->run(request(2, "foo", {read(5, 4)}));
  ASSERT_EQ(2u, con->replies.size());
  EXPECT_EQ(0, con->replies[1]->get_result());
  auto &ops = con->replies[1]->get_ops();
  ASSERT_EQ(1u, ops.size());
  EXPECT_EQ("data", ops[0].outdata.to_str());
}
