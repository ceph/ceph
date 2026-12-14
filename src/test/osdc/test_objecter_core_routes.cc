// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/**
 * Routing a PG's ops to the connection of the Crimson OSD core owning it
 * (objecter_use_osd_core_hints): when the PG switches connections, and
 * holding its new ops so that it can (objecter_osd_core_switch_grace and
 * objecter_osd_core_switch_max_hold).
 */

#include <algorithm>
#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "common/perf_counters_collection.h"
#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std::chrono_literals;

namespace {

/// records the tids of the ops sent on it. Ops may be sent from the
/// Objecter's timer thread (a hold expiring), hence the lock
class RecordingConnection : public MockConnection {
public:
  explicit RecordingConnection(int osd) : MockConnection(osd)
  {
    set_peer_type(CEPH_ENTITY_TYPE_OSD);
  }

  std::vector<ceph_tid_t> tids() const
  {
    std::lock_guard l(lock);
    return sent_tids;
  }

  /// the watch sub-ops (CEPH_OSD_WATCH_OP_*) of the watch ops sent on it
  std::vector<uint8_t> watch_ops() const
  {
    std::lock_guard l(lock);
    return sent_watch_ops;
  }

  /// the keepalives sent on it
  unsigned keepalives() const
  {
    std::lock_guard l(lock);
    return keepalives_sent;
  }

  /// the backoffs acked on it (MOSDBackoff ACK_BLOCK)
  unsigned backoff_acks() const
  {
    std::lock_guard l(lock);
    return backoff_acks_sent;
  }

  void send_keepalive() override
  {
    std::lock_guard l(lock);
    ++keepalives_sent;
  }

protected:
  int send_msg(MessageRef&& m) override
  {
    if (m->get_type() == CEPH_MSG_OSD_OP) {
      std::lock_guard l(lock);
      sent_tids.push_back(m->get_tid());
      const auto& ops = static_cast<const MOSDOp*>(m.get())->ops;
      if (!ops.empty() && ops[0].op.op == CEPH_OSD_OP_WATCH) {
        sent_watch_ops.push_back(ops[0].op.watch.op);
      }
    } else if (m->get_type() == CEPH_MSG_OSD_BACKOFF &&
               static_cast<const MOSDBackoff*>(m.get())->op ==
                 CEPH_OSD_BACKOFF_OP_ACK_BLOCK) {
      std::lock_guard l(lock);
      ++backoff_acks_sent;
    }
    return 0;
  }

private:
  mutable std::mutex lock;
  std::vector<ceph_tid_t> sent_tids;
  std::vector<uint8_t> sent_watch_ops;
  unsigned keepalives_sent = 0;
  unsigned backoff_acks_sent = 0;
};

using tids_t = std::vector<ceph_tid_t>;

} // anonymous namespace

class TestObjecterCoreRoutes : public ::testing::Test {
protected:
  static constexpr int osd = 0;
  static constexpr int64_t pool_id = 1;
  /// the core the OSD hints for the (single) PG
  static constexpr uint32_t pg_core = 3;
  /// short, for the tests to wait for them
  static constexpr double grace = 0.2;
  static constexpr double max_hold = 0.6;
  const pg_t pgid{0, pool_id};

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  Objecter::OSDSession *session = nullptr;
  ceph::ref_t<RecordingConnection> main_con;
  ceph::ref_t<RecordingConnection> core_con;
  entity_addrvec_t core_addrs;

  void SetUp() override
  {
    auto& conf = g_ceph_context->_conf;
    // read by the Objecter's constructor
    conf.set_val_or_die("objecter_use_osd_core_hints", "true");
    conf.set_val_or_die("objecter_osd_core_switch_grace",
                        std::to_string(grace));
    conf.set_val_or_die("objecter_osd_core_switch_max_hold",
                        std::to_string(max_hold));
    conf.apply_changes(nullptr);

    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, 1) == 0);
    map.set_state(osd, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.min_size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pgid, {osd});
    objecter->start(&map);

    entity_addr_t main_addr;
    main_addr.parse("v2:127.0.0.1:6800/1234");
    entity_addr_t core_addr;
    core_addr.parse("v2:127.0.0.1:6810/1234");
    core_addrs = entity_addrvec_t(core_addr);

    session = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
    main_con = ceph::make_ref<RecordingConnection>(osd);
    main_con->set_peer_addrs(entity_addrvec_t(main_addr));
    session->con = main_con;
    session->con->set_priv(RefCountedPtr{session});
    // already connected to the core's listener: the hint does not connect
    core_con = ceph::make_ref<RecordingConnection>(osd);
    core_con->set_peer_addrs(core_addrs);
    core_con->set_priv(RefCountedPtr{session});
    open_core_con(true);
    objecter->osd_sessions[osd] = session;
  }

  /// core_con is opened, for a PG of its own (not the tests' one), and, if
  /// 'connect', connected
  void open_core_con(bool connect)
  {
    std::unique_lock l(session->lock);
    osdc::core_route::HostBlocks blocks;
    const auto out = session->core_routes.follow_hint(
      spg_t(pg_t(1, pool_id)),
      osd_core_hint_t(pg_core, core_addrs.front().get_port()), main_con,
      ceph::coarse_mono_clock::now(), blocks,
      [this](const entity_addr_t&) -> ConnectionRef { return core_con; },
      [this](const osdc::core_route::op_visitor_t& visit) {
        for (auto& [tid, op] : session->ops) {
          visit(op->target.actual_pgid, op->core_route);
        }
      },
      osdc::core_route::config_t{.enabled = true});
    ceph_assert(out.opened == core_con);
    if (connect) {
      ceph_assert(session->core_routes.admit_core_con(core_con, blocks));
    }
  }

  void TearDown() override
  {
    objecter->shutdown();
    objecter.reset();
    auto& conf = g_ceph_context->_conf;
    conf.set_val_or_die("objecter_use_osd_core_hints", "false");
    conf.apply_changes(nullptr);
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  /// a read of the object 'name' (all objects map to the single PG)
  ceph_tid_t submit(const std::string& name = "obj")
  {
    osdc_opvec ops(1);
    ops[0].op.op = CEPH_OSD_OP_READ;
    ops[0].op.extent.offset = 0;
    ops[0].op.extent.length = 4096;
    auto op = new Objecter::Op(object_t(name), object_locator_t(pool_id),
                               std::move(ops), CEPH_OSD_FLAG_READ,
                               static_cast<Context*>(nullptr), nullptr);
    ceph_tid_t tid = 0;
    objecter->op_submit(op, &tid);
    poll();
    return tid;
  }

  /// the OSD's reply to tid, on con; with the PG's core hint if 'hint'
  void reply(const ceph::ref_t<RecordingConnection>& con,
             ceph_tid_t tid,
             bool hint = true)
  {
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(tid);
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(1));
    if (hint) {
      r->set_core_hint(osd_core_hint_t(pg_core, core_addrs.front().get_port()));
    }
    r->set_connection(con);
    objecter->ms_fast_dispatch2(r);
    poll();
  }

  /// a watch on the object 'name' (of the single PG); its registration op
  /// is sent, not answered yet
  boost::intrusive_ptr<Objecter::LingerOp> watch(const std::string& name = "obj")
  {
    auto info = objecter->linger_register(
      object_t(name), object_locator_t(pool_id), 0);
    ObjectOperation op;
    op.watch(info->get_cookie(), CEPH_OSD_WATCH_OP_WATCH);
    ceph::buffer::list inbl;
    objecter->linger_watch(info.get(), op, SnapContext(),
                           ceph::real_clock::now(), inbl,
                           new LambdaContext([](int) {}), nullptr);
    poll();
    return info;
  }

  /// the OSD backs off the (whole) PG, on con (or lifts it, by 'op')
  void backoff(const ceph::ref_t<RecordingConnection>& con,
               uint8_t op = CEPH_OSD_BACKOFF_OP_BLOCK)
  {
    const epoch_t epoch =
      objecter->with_osdmap([](const OSDMap& m) { return m.get_epoch(); });
    auto m = ceph::make_message<MOSDBackoff>(
      spg_t(pgid), epoch, op, 1, hobject_t(), hobject_t::get_max());
    m->set_connection(con);
    objecter->ms_dispatch2(m);
    poll();
  }

  /// a notify on the object 'name' (of the single PG); its registration op
  /// is sent, not answered yet
  boost::intrusive_ptr<Objecter::LingerOp> notify(const std::string& name = "obj")
  {
    auto info = objecter->linger_register(
      object_t(name), object_locator_t(pool_id), 0);
    ObjectOperation op;
    ceph::buffer::list payload;
    ceph::buffer::list inbl;
    op.notify(info->get_cookie(), 1, 30, payload, &inbl);
    objecter->linger_notify(info.get(), op, CEPH_NOSNAP, inbl, nullptr,
                            new LambdaContext([](int) {}), nullptr);
    poll();
    return info;
  }

  /// the PG is due to switch to pg_core, with tids in flight on the main
  /// connection. Returns the tids sent
  tids_t make_busy_pg()
  {
    auto a = submit();
    auto b = submit();
    // the hint, while b is in flight
    reply(main_con, a);
    auto c = submit();
    EXPECT_EQ((tids_t{a, b, c}), main_con->tids());
    EXPECT_TRUE(core_con->tids().empty());
    return {a, b, c};
  }

  static void wait(double seconds)
  {
    std::this_thread::sleep_for(
      std::chrono::duration<double>(seconds));
  }

  /// for the tests that don't expect a hold, however slowly they run
  static void no_holds()
  {
    auto& conf = g_ceph_context->_conf;
    conf.set_val_or_die("objecter_osd_core_switch_grace", "3600");
    conf.apply_changes(nullptr);
  }

  /// wait until the hold ends (on the Objecter's timer thread)
  void wait_hold_ended()
  {
    for (int i = 0; i < 1000 && route_holding(); ++i) {
      wait(0.01);
    }
    ASSERT_FALSE(route_holding());
  }

  bool route_holding()
  {
    std::shared_lock l(session->lock);
    const auto route = session->core_routes.route_of(spg_t(pgid));
    return route && route->holding;
  }

  /// the Objecter's perf counter 'name' (each test has its own Objecter)
  static const PerfCounters::perf_counter_data_any_d& perf(
    const std::string& name)
  {
    const PerfCounters::perf_counter_data_any_d* data = nullptr;
    g_ceph_context->get_perfcounters_collection()->with_counters(
      [&](const PerfCountersCollectionImpl::CounterMap& counters) {
        auto i = counters.find("objecter." + name);
        ceph_assert(i != counters.end());
        data = i->second.data;
      });
    return *data;
  }
  static uint64_t counter(const std::string& name)
  {
    return perf(name).u64;
  }
  /// a time avg counter's count, and its longest increment
  static std::pair<uint64_t, double> time_avg(const std::string& name)
  {
    auto [sum, count, max] = perf(name).read_avg_ex();
    return {count, max / 1e9};
  }
};

// an idle PG switches with its first op after the hint
TEST_F(TestObjecterCoreRoutes, IdlePgSwitches)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  EXPECT_EQ((tids_t{a}), main_con->tids());
  EXPECT_EQ((tids_t{b}), core_con->tids());
  EXPECT_FALSE(route_holding());
  EXPECT_EQ(1u, counter("core_route_switch"));
  EXPECT_EQ(0u, counter("op_send_switch_pending"));
  // not delayed
  EXPECT_EQ(0u, time_avg("core_switch_delay").first);
}

// a core connection is not routed to until it connects (see
// Objecter::ms_handle_connect())
TEST_F(TestObjecterCoreRoutes, NotRoutedUntilConnected)
{
  no_holds();
  {
    // opened again, not connected yet
    std::unique_lock l(session->lock);
    osdc::core_route::HostBlocks blocks;
    ASSERT_TRUE(session->core_routes.drop_core_con(
      core_con, osdc::core_route::drop_why_t::reset,
      ceph::coarse_mono_clock::now(), blocks));
  }
  open_core_con(false);
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  EXPECT_EQ((tids_t{a, b}), main_con->tids());
  EXPECT_EQ(0u, counter("op_send_switch_pending"));

  objecter->ms_handle_connect(core_con.get());
  reply(main_con, b);
  auto c = submit();
  EXPECT_EQ((tids_t{c}), core_con->tids());
  EXPECT_EQ(1u, counter("core_route_switch"));
}

// a backoff on the main connection holds the PG's ops even while they
// are routed to a core connection (it is checked per PG); once lifted,
// they are sent on the PG's core connection
TEST_F(TestObjecterCoreRoutes, BackoffOnMainConHoldsCoreRoutedPg)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  reply(core_con, b);
  backoff(main_con);
  // held by the backoff: not sent
  auto c = submit();
  EXPECT_EQ((tids_t{b}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());

  backoff(main_con, CEPH_OSD_BACKOFF_OP_UNBLOCK);
  EXPECT_EQ((tids_t{b, c}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());
  std::shared_lock l(session->lock);
  EXPECT_TRUE(session->backoffs.empty());
}

// a backoff on the PG's core connection holds its ops; it is acked on that
// connection, and once lifted (there), the ops are sent on it
TEST_F(TestObjecterCoreRoutes, BackoffOnCoreConHoldsPg)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  reply(core_con, b);
  backoff(core_con);
  EXPECT_EQ(1u, core_con->backoff_acks());
  EXPECT_EQ(0u, main_con->backoff_acks());
  // held by the backoff: not sent
  auto c = submit();
  EXPECT_EQ((tids_t{b}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());

  backoff(core_con, CEPH_OSD_BACKOFF_OP_UNBLOCK);
  EXPECT_EQ((tids_t{b, c}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());
  std::shared_lock l(session->lock);
  EXPECT_TRUE(session->backoffs.empty());
  EXPECT_TRUE(session->backoffs_by_id.empty());
}

// the OSD numbers backoffs per connection: backoffs with the same id, on the
// main connection and on a core connection, are told apart. Each is lifted
// by an UNBLOCK on its own connection; the ops are held while either holds
TEST_F(TestObjecterCoreRoutes, SameBackoffIdOnTwoConnections)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  reply(core_con, b);
  backoff(main_con);
  backoff(core_con);
  auto c = submit();
  {
    std::shared_lock l(session->lock);
    EXPECT_EQ(2u, session->backoffs_by_id.size());
  }

  backoff(core_con, CEPH_OSD_BACKOFF_OP_UNBLOCK);
  // still held by the main connection's backoff
  EXPECT_EQ((tids_t{b}), core_con->tids());
  {
    std::shared_lock l(session->lock);
    EXPECT_EQ(1u, session->backoffs_by_id.size());
  }

  backoff(main_con, CEPH_OSD_BACKOFF_OP_UNBLOCK);
  EXPECT_EQ((tids_t{b, c}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());
  std::shared_lock l(session->lock);
  EXPECT_TRUE(session->backoffs.empty());
  EXPECT_TRUE(session->backoffs_by_id.empty());
}

// a core connection resets: the OSD dropped the backoffs it sent on it, and
// will not lift them. They are forgotten, and the ops they held are sent
// (on the main connection, as the PG's route is dropped with the
// connection) - each once, including one that was in flight on it
TEST_F(TestObjecterCoreRoutes, CoreConResetForgetsItsBackoffs)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  // b is in flight on the core connection, as the OSD backs off the PG
  // (dropping b)
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  backoff(core_con);
  auto c = submit();
  EXPECT_EQ((tids_t{b}), core_con->tids());
  EXPECT_EQ((tids_t{a}), main_con->tids());

  objecter->ms_handle_reset(core_con.get());
  poll();
  EXPECT_EQ((tids_t{a, b, c}), main_con->tids());
  EXPECT_EQ((tids_t{b}), core_con->tids());
  std::shared_lock l(session->lock);
  EXPECT_TRUE(session->backoffs.empty());
  EXPECT_TRUE(session->backoffs_by_id.empty());
}

// The OSD ties a watch to the connection its registration came on. When a
// core connection resets, the watches registered on it are registered
// again, even if their PG's ops have moved to another connection since
TEST_F(TestObjecterCoreRoutes, WatchReregisteredWhenItsConnectionResets)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto w = watch();
  ASSERT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_WATCH}),
            core_con->watch_ops());
  reply(core_con, w->register_tid, false);

  // the PG's ops move to the main connection (hints turned off)
  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("objecter_use_osd_core_hints", "false");
  conf.apply_changes(nullptr);
  auto b = submit();
  EXPECT_EQ((tids_t{a, b}), main_con->tids());

  objecter->ms_handle_reset(core_con.get());
  poll();
  EXPECT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_RECONNECT}),
            main_con->watch_ops());
  EXPECT_EQ(1u, counter("core_linger_resend"));
}

// ... and only those: a watch registered on the main connection is not
TEST_F(TestObjecterCoreRoutes, WatchOnMainNotReregistered)
{
  no_holds();
  auto w = watch();
  ASSERT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_WATCH}),
            main_con->watch_ops());
  // the reply hints the PG's core: its later ops go there
  reply(main_con, w->register_tid);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());

  objecter->ms_handle_reset(core_con.get());
  poll();
  EXPECT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_WATCH}),
            main_con->watch_ops());
  EXPECT_EQ(0u, counter("core_linger_resend"));
}

// a busy PG keeps its connection during the grace period, and switches
// once its ops drain on their own
TEST_F(TestObjecterCoreRoutes, BusyPgSwitchesWhenDrained)
{
  no_holds();
  auto sent = make_busy_pg();
  auto d = submit();
  EXPECT_EQ(4u, main_con->tids().size());
  EXPECT_FALSE(route_holding());
  for (auto tid : {sent[1], sent[2], d}) {
    reply(main_con, tid);
  }
  auto e = submit();
  EXPECT_EQ((tids_t{e}), core_con->tids());
  EXPECT_EQ(2u, counter("op_send_switch_pending"));  // c and d
  EXPECT_EQ(0u, counter("core_switch_hold"));
  EXPECT_EQ(1u, time_avg("core_switch_delay").first);
}

// after the grace period, the new ops are held until the ops in flight
// are answered; then they are sent, in order, on the core connection
TEST_F(TestObjecterCoreRoutes, HoldUntilDrained)
{
  auto sent = make_busy_pg();
  wait(grace * 1.5);
  auto d = submit();
  auto e = submit();
  EXPECT_TRUE(route_holding());
  EXPECT_EQ(sent, main_con->tids());
  EXPECT_TRUE(core_con->tids().empty());

  reply(main_con, sent[1]);
  EXPECT_TRUE(route_holding());
  EXPECT_TRUE(core_con->tids().empty());
  reply(main_con, sent[2]);
  EXPECT_FALSE(route_holding());
  EXPECT_EQ((tids_t{d, e}), core_con->tids());
  EXPECT_EQ(sent, main_con->tids());

  auto f = submit();
  EXPECT_EQ((tids_t{d, e, f}), core_con->tids());

  EXPECT_EQ(1u, counter("core_switch_hold"));
  EXPECT_EQ(0u, counter("core_switch_hold_expired"));
  EXPECT_EQ(2u, counter("op_switch_held"));
  EXPECT_EQ(1u, time_avg("core_switch_hold_time").first);
  // from c, the first op sent while the PG was due to switch
  auto [delays, longest] = time_avg("core_switch_delay");
  EXPECT_EQ(1u, delays);
  EXPECT_GE(longest, grace);
}

// the safety hatch: if the ops in flight are not answered within
// max_hold, the held ops are sent on the main connection, behind them;
// another hold may start only after another grace period
TEST_F(TestObjecterCoreRoutes, HoldExpires)
{
  auto sent = make_busy_pg();
  wait(grace * 1.5);
  auto d = submit();
  auto e = submit();
  EXPECT_TRUE(route_holding());

  wait_hold_ended();
  auto expected = sent;
  expected.insert(expected.end(), {d, e});
  EXPECT_EQ(expected, main_con->tids());
  EXPECT_TRUE(core_con->tids().empty());

  // the grace period starts again
  auto f = submit();
  EXPECT_FALSE(route_holding());
  expected.push_back(f);
  EXPECT_EQ(expected, main_con->tids());
  wait(grace * 1.5);
  auto g = submit();
  EXPECT_TRUE(route_holding());
  EXPECT_EQ(expected, main_con->tids());

  // this time, the ops drain
  for (auto tid : {sent[1], sent[2], d, e, f}) {
    reply(main_con, tid);
  }
  EXPECT_FALSE(route_holding());
  EXPECT_EQ((tids_t{g}), core_con->tids());

  EXPECT_EQ(2u, counter("core_switch_hold"));
  EXPECT_EQ(1u, counter("core_switch_hold_expired"));
  EXPECT_EQ(0u, counter("core_switch_hold_expired_unanswered"));
  auto [holds, longest_hold] = time_avg("core_switch_hold_time");
  EXPECT_EQ(2u, holds);
  EXPECT_GE(longest_hold, max_hold);
  // a single switch, over both holds
  auto [delays, longest] = time_avg("core_switch_delay");
  EXPECT_EQ(1u, delays);
  EXPECT_GE(longest, 2 * grace + max_hold);
}

// the reset of the core connection ends the hold: the held ops are sent
// on the main connection, in order
TEST_F(TestObjecterCoreRoutes, CoreConResetEndsHold)
{
  auto sent = make_busy_pg();
  wait(grace * 1.5);
  auto d = submit();
  auto e = submit();
  EXPECT_TRUE(route_holding());

  objecter->ms_handle_reset(core_con.get());
  poll();
  EXPECT_FALSE(route_holding());
  auto expected = sent;
  expected.insert(expected.end(), {d, e});
  EXPECT_EQ(expected, main_con->tids());
  EXPECT_TRUE(core_con->tids().empty());
  EXPECT_EQ(1u, counter("core_switch_hold"));
  EXPECT_EQ(0u, counter("core_switch_hold_expired"));
  EXPECT_EQ(0u, time_avg("core_switch_delay").first);
}

// a held op paused meanwhile is not sent when the hold ends, and is no
// longer held: it waits to be resent when unpaused, as any paused op
TEST_F(TestObjecterCoreRoutes, PausedOpNotHeldAfterHold)
{
  auto sent = make_busy_pg();
  wait(grace * 1.5);
  auto d = submit();
  auto e = submit();
  EXPECT_TRUE(route_holding());
  Objecter::Op* paused_op = nullptr;
  {
    std::unique_lock l(session->lock);
    paused_op = session->ops.at(d);
    EXPECT_TRUE(session->core_routes.is_held(paused_op->core_route));
    paused_op->target.paused = true;
  }

  reply(main_con, sent[1]);
  reply(main_con, sent[2]);
  EXPECT_FALSE(route_holding());
  EXPECT_EQ((tids_t{e}), core_con->tids());
  EXPECT_EQ(sent, main_con->tids());
  std::shared_lock l(session->lock);
  EXPECT_FALSE(session->core_routes.is_held(paused_op->core_route));
  EXPECT_FALSE(session->core_routes.is_held(session->ops.at(e)->core_route));
}

// an op canceled after being sent keeps its PG from switching until it is
// answered
TEST_F(TestObjecterCoreRoutes, CanceledOpAnswered)
{
  no_holds();
  auto a = submit();
  auto b = submit();
  reply(main_con, a);
  // b times out: the OSD may still execute it, on the main connection
  objecter->op_cancel(b, -ETIMEDOUT);
  poll();
  auto c = submit();
  EXPECT_EQ((tids_t{a, b, c}), main_con->tids());
  reply(main_con, c);
  // c is answered, but b is not
  auto d = submit();
  EXPECT_EQ((tids_t{a, b, c, d}), main_con->tids());
  reply(main_con, d);
  // b's answer arrives, after its cancellation
  reply(main_con, b);
  auto e = submit();
  EXPECT_EQ((tids_t{e}), core_con->tids());

  EXPECT_EQ(1u, counter("op_unanswered"));
  EXPECT_EQ(1u, counter("op_unanswered_answered"));
  // c and d: nothing in flight, only b unanswered
  EXPECT_EQ(2u, counter("op_send_switch_unanswered"));
  EXPECT_EQ(1u, counter("core_switch_delayed_unanswered"));
  EXPECT_EQ(1u, time_avg("core_switch_delay").first);
}

// ... or until it is old enough for its answer not to be expected anymore
TEST_F(TestObjecterCoreRoutes, CanceledOpForgotten)
{
  no_holds();
  auto a = submit();
  auto b = submit();
  reply(main_con, a);
  objecter->op_cancel(b, -ETIMEDOUT);
  poll();
  auto c = submit();
  reply(main_con, c);
  EXPECT_EQ((tids_t{a, b, c}), main_con->tids());
  wait(max_hold * 1.5);
  auto d = submit();
  EXPECT_EQ((tids_t{d}), core_con->tids());

  EXPECT_EQ(1u, counter("op_unanswered"));
  EXPECT_EQ(1u, counter("op_unanswered_forgotten"));
  EXPECT_EQ(0u, counter("op_unanswered_answered"));
  EXPECT_EQ(1u, counter("core_switch_delayed_unanswered"));
}

// a canceled op is not waited for once its connection is reset
TEST_F(TestObjecterCoreRoutes, CanceledOpOnResetCon)
{
  no_holds();
  // switch the PG to the core connection first
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  auto c = submit();
  EXPECT_EQ((tids_t{b, c}), core_con->tids());
  reply(core_con, b);
  objecter->op_cancel(c, -ETIMEDOUT);
  poll();
  {
    std::shared_lock l(session->lock);
    EXPECT_TRUE(session->core_routes.has_unanswered());
  }
  objecter->ms_handle_reset(core_con.get());
  poll();
  {
    std::shared_lock l(session->lock);
    EXPECT_FALSE(session->core_routes.has_unanswered());
    EXPECT_FALSE(session->core_routes.route_of(spg_t(pgid))->busy());
  }
  EXPECT_EQ(1u, counter("op_unanswered"));
  EXPECT_EQ(1u, counter("op_unanswered_reset"));
}

/// as TestObjecterCoreRoutes, with frequent ticks, and ops laggy soon
class TestObjecterCoreRoutesTick : public TestObjecterCoreRoutes {
protected:
  void SetUp() override
  {
    auto& conf = g_ceph_context->_conf;
    conf.set_val_or_die("objecter_tick_interval", "0.05");
    conf.set_val_or_die("objecter_timeout", "0.2");
    conf.apply_changes(nullptr);
    TestObjecterCoreRoutes::SetUp();
    // laggy ops make tick() ask for the next osdmap. There is no monitor:
    // already wanting it, the MonClient is not asked to renew its subs
    const epoch_t next = objecter->with_osdmap(
      [](const OSDMap& m) { return m.get_epoch() + 1; });
    monc.sub_want("osdmap", next, CEPH_SUBSCRIBE_ONETIME);
  }

  void TearDown() override
  {
    TestObjecterCoreRoutes::TearDown();
    auto& conf = g_ceph_context->_conf;
    conf.rm_val("objecter_tick_interval");
    conf.rm_val("objecter_timeout");
    conf.apply_changes(nullptr);
  }

  /// wait (up to 3s) for tid to be sent on the main connection
  bool wait_resent_on_main(ceph_tid_t tid)
  {
    for (int i = 0; i < 300; ++i) {
      const auto tids = main_con->tids();
      if (std::find(tids.begin(), tids.end(), tid) != tids.end()) {
        return true;
      }
      wait(0.01);
    }
    return false;
  }
};

// a core connection carrying laggy ops, that does not answer a keepalive
// (RecordingConnection never does), is given up on: its ops are resent on
// the main connection
TEST_F(TestObjecterCoreRoutesTick, DeadCoreConIsGivenUp)
{
  no_holds();
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  EXPECT_TRUE(wait_resent_on_main(b));
  EXPECT_EQ(1u, counter("core_con_dead"));
  EXPECT_EQ(1u, counter("core_con_reset"));
  std::shared_lock l(session->lock);
  EXPECT_EQ(0u, session->core_routes.num_core_cons());
}

// with core connections, the main connection may carry nothing: it is kept
// alive, so that it does not time out (ms_connection_idle_timeout) and reset
// the whole session
TEST_F(TestObjecterCoreRoutesTick, MainConIsKeptAliveWithCoreCons)
{
  auto& conf = g_ceph_context->_conf;
  // a keepalive every 0.25s
  conf.set_val_or_die("ms_connection_idle_timeout", "1");
  conf.apply_changes(nullptr);
  {
    std::shared_lock l(session->lock);
    ASSERT_EQ(1u, session->core_routes.num_core_cons());
  }
  const auto before = main_con->keepalives();
  wait(1.0);
  const auto sent = main_con->keepalives() - before;
  // about 4: some, and not one every tick (0.05s)
  EXPECT_GE(sent, 2u);
  EXPECT_LE(sent, 6u);
  EXPECT_EQ(main_con->keepalives(), counter("core_main_keepalive"));
  // the core connection carries no laggy op: not probed
  EXPECT_EQ(0u, core_con->keepalives());
  conf.rm_val("ms_connection_idle_timeout");
  conf.apply_changes(nullptr);
}

// without core connections, the main connection carries the session's ops:
// no keepalives
TEST_F(TestObjecterCoreRoutesTick, NoMainKeepaliveWithoutCoreCons)
{
  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("ms_connection_idle_timeout", "1");
  conf.apply_changes(nullptr);
  {
    std::unique_lock l(session->lock);
    osdc::core_route::HostBlocks blocks;
    ASSERT_TRUE(session->core_routes.drop_core_con(
      core_con, osdc::core_route::drop_why_t::reset,
      ceph::coarse_mono_clock::now(), blocks));
    ASSERT_EQ(0u, session->core_routes.num_core_cons());
  }
  const auto before = main_con->keepalives();
  wait(0.6);
  EXPECT_EQ(before, main_con->keepalives());
  conf.rm_val("ms_connection_idle_timeout");
  conf.apply_changes(nullptr);
}

// one that answers is kept, however slow its ops
TEST_F(TestObjecterCoreRoutesTick, AnsweringCoreConIsKept)
{
  no_holds();
  // as if each keepalive were answered at once
  core_con->set_last_keepalive_ack(ceph_clock_now() + utime_t(3600, 0));
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  EXPECT_FALSE(wait_resent_on_main(b));
  EXPECT_EQ(0u, counter("core_con_dead"));
  EXPECT_EQ(0u, counter("core_con_reset"));
}

// objecter_use_osd_core_hints turned off at runtime: the PG's ops return to
// the main connection once those in flight drain (never overtaking them),
// and the then unused core connection is closed (on tick)
TEST_F(TestObjecterCoreRoutesTick, TurningHintsOff)
{
  no_holds();
  // as if each keepalive were answered at once: not given up on
  core_con->set_last_keepalive_ack(ceph_clock_now() + utime_t(3600, 0));
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());

  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("objecter_use_osd_core_hints", "false");
  conf.apply_changes(nullptr);
  // b is in flight on the core connection: c follows it there
  auto c = submit();
  EXPECT_EQ((tids_t{b, c}), core_con->tids());
  reply(core_con, b, false);
  reply(core_con, c, false);
  auto d = submit();
  EXPECT_EQ((tids_t{a, d}), main_con->tids());

  bool closed = false;
  for (int i = 0; i < 300 && !closed; ++i) {
    {
      std::shared_lock l(session->lock);
      closed = session->core_routes.num_core_cons() == 0;
    }
    if (!closed) {
      wait(0.01);
    }
  }
  EXPECT_TRUE(closed);
  EXPECT_EQ(1u, counter("core_con_close"));
  EXPECT_EQ(0u, counter("core_con_reset"));
  EXPECT_EQ(0u, counter("core_con_dead"));
}

// hints turned off while a backoff on the core connection holds an op. The
// held op is not in flight: the PG's route goes idle, and is forgotten
// (route_idle_ttl), and the then unused core connection is closed (on
// tick). The OSD drops that connection's backoffs, never to lift them: they
// are forgotten too, and the op they held is sent on the main connection
TEST_F(TestObjecterCoreRoutesTick, ClosedCoreConForgetsItsBackoffs)
{
  no_holds();
  // as if each keepalive were answered at once: not given up on
  core_con->set_last_keepalive_ack(ceph_clock_now() + utime_t(3600, 0));
  auto a = submit();
  reply(main_con, a);
  auto b = submit();
  ASSERT_EQ((tids_t{b}), core_con->tids());
  reply(core_con, b);
  backoff(core_con);
  auto c = submit();
  EXPECT_EQ((tids_t{b}), core_con->tids());

  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("objecter_use_osd_core_hints", "false");
  conf.apply_changes(nullptr);
  {
    // as tick() would, route_idle_ttl later: the PG's route is forgotten
    // (and that of the PG open_core_con() routed)
    std::unique_lock l(session->lock);
    const auto checked = session->core_routes.periodic_timeouts_check(
      ceph::coarse_mono_clock::now() + std::chrono::hours(1), ceph_clock_now(),
      {}, osdc::core_route::config_t{.enabled = false});
    ASSERT_EQ(2u, checked.routes_pruned);
  }
  EXPECT_TRUE(wait_resent_on_main(c));
  EXPECT_EQ((tids_t{a, c}), main_con->tids());
  EXPECT_EQ((tids_t{b}), core_con->tids());
  EXPECT_EQ(1u, counter("core_con_close"));
  EXPECT_EQ(0u, counter("core_con_reset"));
  std::shared_lock l(session->lock);
  EXPECT_EQ(0u, session->core_routes.num_core_cons());
  EXPECT_TRUE(session->backoffs.empty());
  EXPECT_TRUE(session->backoffs_by_id.empty());
}

// hints turned off: a watch registered on a core connection is registered
// again (on the main connection) before that connection is closed, so the
// OSD does not drop it
TEST_F(TestObjecterCoreRoutesTick, WatchMovedBeforeItsConnectionCloses)
{
  no_holds();
  auto& conf = g_ceph_context->_conf;
  // the pings would keep the PG busy on the core connection
  conf.set_val_or_die("objecter_inject_no_watch_ping", "true");
  conf.apply_changes(nullptr);
  core_con->set_last_keepalive_ack(ceph_clock_now() + utime_t(3600, 0));
  auto a = submit();
  reply(main_con, a);
  auto w = watch();
  ASSERT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_WATCH}),
            core_con->watch_ops());
  reply(core_con, w->register_tid, false);

  conf.set_val_or_die("objecter_use_osd_core_hints", "false");
  conf.apply_changes(nullptr);
  auto b = submit();
  EXPECT_EQ((tids_t{a, b}), main_con->tids());

  bool closed = false;
  for (int i = 0; i < 300 && !closed; ++i) {
    {
      std::shared_lock l(session->lock);
      closed = session->core_routes.num_core_cons() == 0;
    }
    if (!closed) {
      wait(0.01);
    }
  }
  EXPECT_TRUE(closed);
  EXPECT_EQ((std::vector<uint8_t>{CEPH_OSD_WATCH_OP_RECONNECT}),
            main_con->watch_ops());
  EXPECT_EQ(1u, counter("core_linger_resend"));
  EXPECT_EQ(1u, counter("core_con_close"));
  conf.rm_val("objecter_inject_no_watch_ping");
  conf.apply_changes(nullptr);
}

// hints turned off: a core connection with a notify registered on it is
// kept until the notify completes, the notify not being registered again
// (which would notify twice)
TEST_F(TestObjecterCoreRoutesTick, CoreConKeptForItsNotify)
{
  no_holds();
  core_con->set_last_keepalive_ack(ceph_clock_now() + utime_t(3600, 0));
  auto a = submit();
  reply(main_con, a);
  auto n = notify();
  const auto ntid = n->register_tid;
  ASSERT_EQ((tids_t{ntid}), core_con->tids());
  reply(core_con, ntid, false);

  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("objecter_use_osd_core_hints", "false");
  conf.apply_changes(nullptr);
  auto b = submit();
  EXPECT_EQ((tids_t{a, b}), main_con->tids());
  wait(0.5);
  {
    std::shared_lock l(session->lock);
    EXPECT_EQ(1u, session->core_routes.num_core_cons());
  }
  // not registered again
  EXPECT_EQ((tids_t{a, b}), main_con->tids());
  EXPECT_EQ((tids_t{ntid}), core_con->tids());
  EXPECT_EQ(0u, counter("core_linger_resend"));
  EXPECT_EQ(0u, counter("core_con_close"));

  // the notify completes: the core connection is closed
  objecter->linger_cancel(n.get());
  bool closed = false;
  for (int i = 0; i < 300 && !closed; ++i) {
    {
      std::shared_lock l(session->lock);
      closed = session->core_routes.num_core_cons() == 0;
    }
    if (!closed) {
      wait(0.01);
    }
  }
  EXPECT_TRUE(closed);
  EXPECT_EQ(1u, counter("core_con_close"));
  EXPECT_EQ(0u, counter("core_linger_resend"));
}
