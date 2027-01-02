// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/**
 * What the Objecter does with a notify when the OSDMap changes.
 *
 * As in test_objecter_direct_reads.cc, there is a session per OSD whose
 * connection records what is sent on it; maps are delivered through
 * handle_osd_map() and what an OSD sends through ms_fast_dispatch2().
 *
 * Pool 1 is replicated and has one PG, 1.0, on osd.0 (the primary), osd.1
 * and osd.2.
 */

#include <chrono>
#include <mutex>

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
#include "mon/MonClient.h"
#include "msg/SimplePolicyMessenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std::chrono_literals;
namespace bs = boost::system;

class RecordingConnection : public MockConnection {
public:
  using MockConnection::MockConnection;

  std::vector<MessageRef> get_sent() const {
    std::lock_guard l{lock};
    return sent;
  }

protected:
  int send_msg(MessageRef&& m) override {
    std::lock_guard l{lock};
    sent.push_back(std::move(m));
    return 0;
  }

private:
  // the timer of the Objecter sends pings
  mutable std::mutex lock;
  std::vector<MessageRef> sent;
};

// Connects to nothing, but remembers the connections.
class RecordingMessenger : public SimplePolicyMessenger {
public:
  RecordingMessenger()
    : SimplePolicyMessenger(g_ceph_context, entity_name_t::CLIENT(-1)) {}

  std::vector<ceph::ref_t<RecordingConnection>> connected;

  ConnectionRef connect_to(int, const entity_addrvec_t& addrs,
                           bool, bool) override {
    connected.push_back(ceph::make_ref<RecordingConnection>());
    connected.back()->set_peer_addrs(addrs);
    return connected.back();
  }

  bool set_addr_unknowns(const entity_addrvec_t&) override { return true; }
  int get_dispatch_queue_len() const override { return 0; }
  double get_dispatch_queue_max_age(utime_t) const override { return 0; }
  void set_cluster_protocol(int) override {}
  int bind(const entity_addr_t&,
           std::optional<entity_addrvec_t>) override { return 0; }
  int client_bind(const entity_addr_t&) override { return 0; }
  int client_reset() override { return 0; }
  void wait() override {}
  int send_to(Message *m, int, const entity_addrvec_t&) override {
    m->put();
    return 0;
  }
  void dump(Formatter*,
            std::function<bool(const std::string&)>) const override {}
  ConnectionRef get_loopback_connection() override { return nullptr; }
  void mark_down(const entity_addr_t&) override {}
  void mark_down_all() override {}
};

class TestObjecterLinger : public ::testing::Test {
protected:
  using SentOp = ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>;

  static constexpr int num_osds = 3;
  static constexpr int64_t pool_id = 1;
  static constexpr int primary = 0;
  const pg_t pgid{0, pool_id};

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  RecordingMessenger msgr;
  std::unique_ptr<Objecter> objecter;
  std::map<int, ceph::ref_t<RecordingConnection>> cons;

  // the notify of the test, and what its caller was told
  boost::intrusive_ptr<Objecter::LingerOp> linger;
  std::optional<bs::error_code> registered;
  std::optional<bs::error_code> finished;

  void SetUp() override
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, &msgr, &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    // Up but out, so that only the pg_temp set below gives PG 1.0 its OSDs.
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 3;
    pool.min_size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pgid, {primary, 1, 2});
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
    if (linger) {
      objecter->linger_cancel(linger.get());
      linger.reset();
    }
    objecter->shutdown();
    objecter.reset();
    g_ceph_context->_conf.rm_val("objecter_tick_interval");
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  // As if an OSD had taken the notify that much earlier
  void let_notify_wait(std::chrono::seconds time)
  {
    ASSERT_TRUE(linger->notify_deadline);
    *linger->notify_deadline -= time;
  }

  void set_tick_interval(const char *secs)
  {
    g_ceph_context->_conf.set_val_or_die("objecter_tick_interval", secs);
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void get_map(OSDMap *map)
  {
    objecter->with_osdmap([map](const OSDMap& o) {
      map->deepish_copy_from(o);
    });
  }

  void deliver(MOSDMap *m, epoch_t e)
  {
    // Wanting the next map already, as _maybe_request_map() does, stops the
    // unconnected MonClient opening a session.
    monc.sub_want("osdmap", e + 1, CEPH_SUBSCRIBE_ONETIME);
    objecter->handle_osd_map(m);
    poll();
  }

  void advance_map(const std::function<void(OSDMap::Incremental&)>& change)
  {
    OSDMap map;
    get_map(&map);
    OSDMap::Incremental inc(map.get_epoch() + 1);
    inc.fsid = map.get_fsid();
    change(inc);
    auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                         CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.encode(m->incremental_maps[inc.epoch],
               CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
    deliver(m.get(), inc.epoch);
  }

  void modify_pool(const std::function<void(pg_pool_t&)>& change)
  {
    auto pool = objecter->with_osdmap([](const OSDMap& o) {
      return *o.get_pg_pool(pool_id);
    });
    change(pool);
    advance_map([&pool](OSDMap::Incremental& inc) {
      inc.new_pools[pool_id] = pool;
    });
  }

  // The PG peers again, with the same OSDs: they drop its watches and
  // notifies, without a word to the client.
  void new_interval()
  {
    modify_pool([](pg_pool_t& pool) {
      pool.min_size = pool.min_size == 1 ? 2 : 1;
    });
  }

  void notify(uint32_t timeout)
  {
    linger = objecter->linger_register(object_t("obj"),
                                       object_locator_t(pool_id), 0);
    linger->on_notify_finish = [this](bs::error_code ec, bufferlist) {
      finished = ec;
    };
    ObjectOperation op;
    bufferlist bl, inbl;
    bl.append("payload");
    op.assert_version(1);   // librados can put this before the notify
    op.notify(linger->get_cookie(), 1, timeout, bl, &inbl);
    objecter->linger_notify(
      linger.get(), op, CEPH_NOSNAP, inbl,
      [this](bs::error_code ec, bufferlist) { registered = ec; }, nullptr);
    poll();
  }

  std::vector<SentOp> sent()
  {
    std::vector<SentOp> ops;
    for (auto& m : cons[primary]->get_sent()) {
      if (m->get_type() == CEPH_MSG_OSD_OP) {   // not a ping of the tick
        ops.push_back(boost::static_pointer_cast<SentOp::element_type>(m));
      }
    }
    return ops;
  }

  // The timeouts, in seconds, of the notifies that were sent
  std::vector<uint32_t> sent_timeouts()
  {
    std::vector<uint32_t> timeouts;
    for (auto& m : sent()) {
      ceph_assert(m->ops.back().op.op == CEPH_OSD_OP_NOTIFY);
      ceph_assert(m->ops.back().op.notify.cookie == linger->get_cookie());
      uint32_t ver, timeout;
      bufferlist payload;
      auto p = m->ops.back().indata.cbegin();
      decode(ver, p);
      decode(timeout, p);
      decode(payload, p);
      ceph_assert(p.end());
      EXPECT_EQ("payload", payload.to_str());
      timeouts.push_back(timeout);
    }
    return timeouts;
  }

  // The primary took the last op that was sent.
  void reply(uint64_t notify_id)
  {
    auto op = sent().back();
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(op->get_tid());
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(op->ops.size()));
    bufferlist bl;
    encode(notify_id, bl);
    r->set_data(bl);
    r->set_connection(cons[primary]);
    objecter->ms_fast_dispatch2(r);
    poll();
  }

  // The primary has the answers of all watchers, or the time is up.
  void complete(uint64_t notify_id, int result)
  {
    bufferlist bl;
    auto m = ceph::make_message<MWatchNotify>(
      linger->get_cookie(), 1, notify_id, CEPH_WATCH_EVENT_NOTIFY_COMPLETE,
      bl, 0);
    m->return_code = result;
    m->set_connection(cons[primary]);
    objecter->ms_fast_dispatch2(m);
    poll();
  }
};

// Every new interval of the PG makes the Objecter send the notify again. The
// OSD then waits for the timeout in that op, so it has to be what is left.
TEST_F(TestObjecterLinger, NotifyTimeoutGoesOnInNewInterval)
{
  notify(30);
  EXPECT_EQ((std::vector<uint32_t>{30}), sent_timeouts());

  // It does not run before an OSD has taken the notify.
  EXPECT_FALSE(linger->notify_deadline);
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 30}), sent_timeouts());
  reply(1);
  ASSERT_TRUE(registered);
  EXPECT_FALSE(*registered);

  let_notify_wait(12s);
  new_interval();
  ASSERT_EQ(3u, sent().size());
  EXPECT_LE(sent_timeouts().back(), 18u);
  EXPECT_GT(sent_timeouts().back(), 10u);
  reply(2);

  // No time is left, but the watchers have to get to the new primary.
  let_notify_wait(20s);
  new_interval();
  ASSERT_EQ(4u, sent().size());
  EXPECT_EQ(10u, sent_timeouts().back());
  reply(3);

  EXPECT_FALSE(finished);
  complete(3, -ETIMEDOUT);
  ASSERT_TRUE(finished);
  EXPECT_EQ(bs::errc::timed_out, *finished);
}

// How soon a watcher sees the new map depends on its own tick interval, not
// on that of the client that sends the notify.
TEST_F(TestObjecterLinger, NotifyLeavesWatchersTwoTicks)
{
  notify(30);
  reply(1);
  let_notify_wait(25s);
  set_tick_interval("1");
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 10}), sent_timeouts());

  // but they may well have the same configuration
  set_tick_interval("7.7");
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 10, 16}), sent_timeouts());
}

// A timeout that is shorter than what the watchers may need to get to the new
// primary starts again.
TEST_F(TestObjecterLinger, ShortNotifyTimeoutStartsAgainInNewInterval)
{
  notify(8);
  reply(1);
  let_notify_wait(5s);
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{8, 8}), sent_timeouts());
}
