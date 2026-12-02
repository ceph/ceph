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
 * The Objecter's handling of OSD backoffs (MOSDBackoff): a BLOCK holds the
 * ops it covers (acked with the BLOCK's epoch), an UNBLOCK sends them.
 *
 * The Objecter is initialised with a session to osd.0, whose connection
 * records the messages sent on it. Pool 1 is a replicated pool with one PG,
 * 1.0, on osd.0. Backoffs are delivered through ms_dispatch2().
 */

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "common/Cond.h"
#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOp.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

namespace {

class RecordingConnection : public MockConnection {
public:
  using MockConnection::MockConnection;
  std::vector<MessageRef> sent;

  /// the tids of the ops sent, in order
  std::vector<ceph_tid_t> op_tids() const
  {
    std::vector<ceph_tid_t> tids;
    for (const auto& m : sent) {
      if (m->get_type() == CEPH_MSG_OSD_OP) {
        tids.push_back(
          boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m)->get_tid());
      }
    }
    return tids;
  }

  /// the backoff messages sent (the acks), in order
  std::vector<ceph::ref_t<MOSDBackoff>> backoffs() const
  {
    std::vector<ceph::ref_t<MOSDBackoff>> ms;
    for (const auto& m : sent) {
      if (m->get_type() == CEPH_MSG_OSD_BACKOFF) {
        ms.push_back(boost::static_pointer_cast<MOSDBackoff>(m));
      }
    }
    return ms;
  }

protected:
  int send_msg(MessageRef&& m) override {
    sent.push_back(std::move(m));
    return 0;
  }
};

using tids_t = std::vector<ceph_tid_t>;

} // namespace

class TestObjecterBackoff : public ::testing::Test {
protected:
  static constexpr int num_osds = 2;
  static constexpr int64_t pool_id = 1;
  static constexpr int osd = 0;
  const pg_t pgid{0, pool_id};
  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  Objecter::OSDSession* session = nullptr;
  ceph::ref_t<RecordingConnection> con;

  void SetUp() override
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    // up but out: only the pg_temp set below maps PG 1.0
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.min_size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pgid, {osd});

    objecter->start(&map);

    session = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
    con = ceph::make_ref<RecordingConnection>(osd);
    session->con = con;
    session->con->set_priv(RefCountedPtr{session});
    objecter->osd_sessions[osd] = session;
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

  epoch_t epoch()
  {
    return objecter->with_osdmap([](const OSDMap& o) { return o.get_epoch(); });
  }

  /// a write to the object 'name'; returns its tid
  ceph_tid_t submit(const std::string& name = "obj")
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
    ops[0].indata.append("data");
    ops[0].op.extent.length = ops[0].indata.length();
    ceph_tid_t tid = 0;
    objecter->op_submit(new Objecter::Op(object_t(name),
                                         object_locator_t(pool_id),
                                         std::move(ops), CEPH_OSD_FLAG_WRITE,
                                         (Context*)nullptr, nullptr),
                        &tid);
    poll();
    return tid;
  }

  /// the object of the op 'tid'
  hobject_t object_of(ceph_tid_t tid)
  {
    std::shared_lock l(session->lock);
    return session->ops.at(tid)->target.get_hobj();
  }

  /// the OSD sends a backoff message on 'c'
  void backoff(const ceph::ref_t<RecordingConnection>& c, uint8_t op,
               uint64_t id, const hobject_t& begin, const hobject_t& end,
               epoch_t e = 0)
  {
    auto m = ceph::make_message<MOSDBackoff>(
      spg_t(pgid), e ? e : epoch(), op, id, begin, end);
    m->set_connection(c);
    objecter->ms_dispatch2(m);
    poll();
  }

  /// a backoff of the whole PG
  void block_pg(uint64_t id, epoch_t e = 0)
  {
    backoff(con, CEPH_OSD_BACKOFF_OP_BLOCK, id, pgid.get_hobj_start(),
            pgid.get_hobj_end(1), e);
  }

  void unblock_pg(uint64_t id)
  {
    backoff(con, CEPH_OSD_BACKOFF_OP_UNBLOCK, id, pgid.get_hobj_start(),
            pgid.get_hobj_end(1));
  }

  size_t num_backoffs()
  {
    std::shared_lock l(session->lock);
    size_t n = 0;
    for (const auto& [pg, by_begin] : session->backoffs) {
      n += by_begin.size();
    }
    return n;
  }
};

// a BLOCK holds the ops it covers and is acked, with its own epoch; the
// UNBLOCK sends the PG's ops again
TEST_F(TestObjecterBackoff, BlockHoldsUnblockResends)
{
  auto a = submit();
  ASSERT_EQ((tids_t{a}), con->op_tids());

  const epoch_t block_epoch = epoch() - 1;
  block_pg(7, block_epoch);
  auto acks = con->backoffs();
  ASSERT_EQ(1u, acks.size());
  EXPECT_EQ(CEPH_OSD_BACKOFF_OP_ACK_BLOCK, acks[0]->op);
  EXPECT_EQ(7u, acks[0]->id);
  EXPECT_EQ(block_epoch, acks[0]->map_epoch);
  EXPECT_EQ(pgid.get_hobj_start(), acks[0]->begin);
  EXPECT_EQ(pgid.get_hobj_end(1), acks[0]->end);

  // held
  auto b = submit();
  EXPECT_EQ((tids_t{a}), con->op_tids());

  // the OSD dropped a (sent under the backoff): both are sent, in order
  unblock_pg(7);
  EXPECT_EQ((tids_t{a, a, b}), con->op_tids());
  EXPECT_EQ(0u, num_backoffs());
}

// an object backoff holds the ops on that object only
TEST_F(TestObjecterBackoff, ObjectBackoffHoldsThatObjectOnly)
{
  auto a = submit("obj");
  const auto obj = object_of(a);
  backoff(con, CEPH_OSD_BACKOFF_OP_BLOCK, 3, obj, obj);
  auto b = submit("obj");
  auto c = submit("other");
  EXPECT_EQ((tids_t{a, c}), con->op_tids());

  backoff(con, CEPH_OSD_BACKOFF_OP_UNBLOCK, 3, obj, obj);
  EXPECT_EQ((tids_t{a, c, a, b}), con->op_tids());
}

// an UNBLOCK whose range differs from the BLOCK's still unblocks (the
// mismatch is only logged)
TEST_F(TestObjecterBackoff, UnblockWithOtherRangeUnblocks)
{
  auto a = submit();
  const auto obj = object_of(a);
  block_pg(5);
  auto b = submit();
  EXPECT_EQ((tids_t{a}), con->op_tids());

  backoff(con, CEPH_OSD_BACKOFF_OP_UNBLOCK, 5, obj, obj);
  EXPECT_EQ(0u, num_backoffs());
  auto c = submit();
  EXPECT_EQ(c, con->op_tids().back());
  (void)b;
}

// an UNBLOCK for an unknown id is ignored
TEST_F(TestObjecterBackoff, UnknownUnblockIgnored)
{
  submit();
  block_pg(1);
  unblock_pg(2);
  EXPECT_EQ(1u, num_backoffs());
  unblock_pg(1);
  EXPECT_EQ(0u, num_backoffs());
}

// a BLOCK replacing a backoff that starts at the same object: the replaced
// one's id is forgotten (an UNBLOCK for it is ignored), and the
// replacement holds until lifted
TEST_F(TestObjecterBackoff, ReplacedBackoffIdForgotten)
{
  auto a = submit();
  block_pg(1);
  block_pg(2);
  EXPECT_EQ(1u, num_backoffs());
  {
    std::shared_lock l(session->lock);
    EXPECT_FALSE(session->backoffs_by_id.contains(1));
    EXPECT_TRUE(session->backoffs_by_id.contains(2));
  }
  unblock_pg(1);
  EXPECT_EQ(1u, num_backoffs());
  auto b = submit();
  EXPECT_EQ((tids_t{a}), con->op_tids());

  unblock_pg(2);
  EXPECT_EQ(0u, num_backoffs());
  EXPECT_EQ((tids_t{a, a, b}), con->op_tids());
}
