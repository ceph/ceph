// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// The monitor client against fake monitors. They do only what the client needs
// for a session, and what a test tells them: refuse the client, take their
// time, or go away. There is no cephx here, see
// qa/standalone/crimson/mon-cephx.sh for that.

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>

#include "include/ceph_fs.h" // for CEPH_MSG_*
#include "messages/MAuthReply.h"
#include "messages/MMonMap.h"
#include "mon/MonMap.h"

#include "crimson/auth/DummyAuth.h"
#include "crimson/common/auth_handler.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/net/Interceptor.h"
#include "crimson/net/Messenger.h"

#include "test/crimson/gtest_seastar.h"

using namespace std::chrono_literals;
using crimson::common::local_conf;

namespace {

// not outside: msg/Connection.h has another Messenger there
using crimson::net::ConnectionRef;
using crimson::net::Messenger;
using crimson::net::MessengerRef;
using crimson::net::SocketPolicy;

seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_test);
}

// Everything here that waits has to run in a seastar::thread.

template <typename Condition>
bool eventually(std::chrono::seconds limit, Condition condition)
{
  const auto deadline = seastar::lowres_clock::now() + limit;
  while (!condition()) {
    if (seastar::lowres_clock::now() > deadline) {
      return false;
    }
    seastar::sleep(20ms).get();
  }
  return true;
}

void set_option(const std::string& key, const std::string& value)
{
  local_conf().set_val(key, value).get();
}

// lets a monitor take its time before it accepts a client
struct SlowAuth final : public crimson::net::Interceptor {
  std::chrono::milliseconds delay{0};
  // A connection calls register_conn() in its constructor. Nobody else has a
  // reference at that time: without this one, it would be deleted there.
  std::vector<ConnectionRef> registered;

  void register_conn(ConnectionRef conn) override {
    registered.push_back(conn);
  }
  void register_conn_ready(ConnectionRef) override {}
  void register_conn_closed(ConnectionRef) override {}
  void register_conn_replaced(ConnectionRef) override {}

  seastar::future<crimson::net::bp_action_t>
  intercept(crimson::net::Connection&,
            std::vector<crimson::net::Breakpoint> bps) override {
    using crimson::net::bp_action_t;
    const crimson::net::Breakpoint accepts{
      ceph::msgr::v2::Tag::AUTH_DONE, crimson::net::bp_type_t::WRITE};
    if (delay == 0ms || bps.size() != 1 || bps.front() != accepts) {
      return seastar::make_ready_future<bp_action_t>(bp_action_t::CONTINUE);
    }
    return seastar::sleep(delay).then([] {
      return bp_action_t::CONTINUE;
    });
  }
};

class FakeMon final : public crimson::net::Dispatcher,
                      public crimson::auth::DummyAuthClientServer {
  SlowAuth slow_auth;
  MessengerRef msgr;
  std::vector<ConnectionRef> connections;

public:
  // what it does
  bool refuse = false;
  std::optional<MonMap> monmap;
  void set_auth_delay(std::chrono::milliseconds delay) {
    slow_auth.delay = delay;
  }

  // what it has seen: attempts to connect, and requests for keys after that
  unsigned auth_requests = 0;
  unsigned key_requests = 0;

  void start() {
    // The nonce of a monitor is 0. The client checks that.
    msgr = Messenger::create(entity_name_t::MON(0), "fake-mon", 0, true);
    msgr->set_default_policy(SocketPolicy::stateless_server(0));
    msgr->set_auth_client(this);
    msgr->set_auth_server(this);
    msgr->set_interceptor(&slow_auth);
    // without a port: takes one that is free
    entity_addr_t addr;
    addr.parse("127.0.0.1", nullptr);
    seastar::future<> started = msgr->bind(entity_addrvec_t{addr}
    ).safe_then([this] {
      return msgr->start({this});
    }, Messenger::bind_ertr::assert_all_func([](const std::error_code&) {
      logger().error("no free port for a monitor");
    }));
    started.get();
  }

  void stop() {
    if (!msgr) {
      return;
    }
    connections.clear();
    msgr->stop();
    msgr->shutdown().get();
    slow_auth.registered.clear();
    msgr = nullptr;
  }

  entity_addr_t get_addr() const {
    return msgr->get_myaddr();
  }

  void drop_connections() {
    for (auto& conn : connections) {
      conn->mark_down();
    }
    connections.clear();
  }

  void send_monmap() {
    for (auto& conn : connections) {
      send_monmap(*conn);
    }
  }

private:
  void send_monmap(crimson::net::Connection& conn) {
    ceph::bufferlist bl;
    monmap->encode(bl, CEPH_FEATURES_ALL);
    (void) conn.send(crimson::make_message<MMonMap>(bl));
  }

  // Dispatcher
  std::optional<seastar::future<>>
  ms_dispatch(ConnectionRef conn, MessageRef m) override {
    switch (m->get_type()) {
    case CEPH_MSG_MON_GET_MAP:
      if (monmap) {
        send_monmap(*conn);
      }
      break;
    case CEPH_MSG_AUTH:
      ++key_requests;
      (void) conn->send(crimson::make_message<MAuthReply>(CEPH_AUTH_NONE));
      break;
    }
    return seastar::now();
  }

  void ms_handle_accept(ConnectionRef conn,
                        seastar::shard_id,
                        bool) override {
    connections.push_back(conn);
  }

  // AuthServer
  int handle_auth_request(crimson::net::Connection&,
                          AuthConnectionMeta&,
                          bool,
                          uint32_t,
                          const ceph::bufferlist&,
                          uint64_t*,
                          ceph::bufferlist*) override {
    ++auth_requests;
    return refuse ? -EACCES : 1;
  }
};

class DummyAuthHandler final : public crimson::common::AuthHandler {
  void handle_authentication(const EntityName&, const AuthCapsInfo&) override {}
};

// remembers the last connection, and leaves the messages to the client
struct ConnectionSpy final : public crimson::net::Dispatcher {
  ConnectionRef conn;

  std::optional<seastar::future<>>
  ms_dispatch(ConnectionRef, MessageRef) override {
    return std::nullopt;
  }
  void ms_handle_connect(ConnectionRef c, seastar::shard_id) override {
    conn = c;
  }
};

// the client, set up as the OSD does it
struct TestClient {
  DummyAuthHandler auth_handler;
  ConnectionSpy spy;
  MessengerRef msgr;
  std::unique_ptr<crimson::mon::Client> monc;
  std::optional<seastar::future<>> start_ended;

  // whether start() succeeded, once it has ended
  std::optional<bool> started;
  unsigned sessions = 0;

  void start() {
    msgr = Messenger::create(entity_name_t::OSD(0), "monc", 1, true);
    monc = std::make_unique<crimson::mon::Client>(*msgr, auth_handler);
    monc->set_session_opened_handler([this] { ++sessions; });
    msgr->set_policy(CEPH_ENTITY_TYPE_MON, SocketPolicy::lossy_client(0));
    msgr->set_auth_client(monc.get());
    msgr->set_auth_server(monc.get());
    msgr->start({&spy, monc.get()}).get();
    start_ended.emplace(
      monc->start().then_wrapped([this](seastar::future<> result) {
        started = !result.failed();
        if (result.failed()) {
          logger().info("start() failed: {}", result.get_exception());
        }
      }));
  }

  void stop() {
    msgr->stop();
    monc->stop().get();
    std::move(*start_ended).get();
    spy.conn.reset();
    msgr->shutdown().get();
  }
};

} // anonymous namespace

struct monc_test_t : public seastar_test_suite_t {
  std::vector<std::unique_ptr<FakeMon>> mons;
  std::unique_ptr<TestClient> client;

  seastar::future<> set_up_fut() override {
    return seastar::async([] {
      local_conf()->name.set(CEPH_ENTITY_TYPE_OSD, "0");
      for (auto option : {"auth_cluster_required",
                          "auth_service_required",
                          "auth_client_required"}) {
        set_option(option, "none");
      }
      // a test may have changed them
      set_option("auth_exit_on_failure", "-1");
      set_option("mon_client_hunt_interval", "3");
      set_option("mon_client_ping_interval", "10");
      set_option("mon_client_ping_timeout", "30");
    });
  }

  seastar::future<> tear_down_fut() override {
    return seastar::async([this] {
      stop_client();
      for (auto& mon : mons) {
        mon->stop();
      }
      mons.clear();
    });
  }

  FakeMon& start_mon() {
    auto& mon = mons.emplace_back(std::make_unique<FakeMon>());
    mon->start();
    return *mon;
  }

  // a client that has these monitors in its mon_host
  void start_client(const std::vector<const FakeMon*>& known) {
    std::string mon_host;
    for (auto mon : known) {
      mon_host += fmt::format("{}{}", mon_host.empty() ? "" : ",",
                              mon->get_addr());
    }
    set_option("mon_host", mon_host);
    client = std::make_unique<TestClient>();
    client->start();
  }

  void stop_client() {
    if (client) {
      client->stop();
      client.reset();
    }
  }

  bool wait_for_start() {
    return eventually(10s, [this] { return client->started.has_value(); });
  }

  bool wait_for_session(unsigned n) {
    return eventually(10s, [this, n] { return client->sessions >= n; });
  }

  void lose_session_and_be_refused();
};

TEST_F(monc_test_t, opens_a_session)
{
  run_async([this] {
    auto& mon = start_mon();
    start_client({&mon});
    ASSERT_TRUE(wait_for_start());
    EXPECT_TRUE(*client->started);
    EXPECT_EQ(client->sessions, 1u);
    EXPECT_EQ(mon.auth_requests, 1u);
  });
}

// The session is with a monitor that has the best priority. When it goes away,
// only one with a lower priority is left.
TEST_F(monc_test_t, tries_monitors_with_a_lower_priority)
{
  run_async([this] {
    set_option("mon_client_hunt_interval", "1");
    set_option("mon_client_ping_interval", "2");
    auto& a = start_mon();
    auto& b = start_mon();
    MonMap monmap;
    monmap.epoch = 1;
    monmap.add("a", entity_addrvec_t{a.get_addr()}, 0);
    monmap.add("b", entity_addrvec_t{b.get_addr()}, 10);
    a.monmap = monmap;
    b.monmap = monmap;
    // it learns of mon.b from mon.a
    start_client({&a});
    ASSERT_TRUE(wait_for_session(1)) << "SETUP FAILED: no session";

    a.stop();
    EXPECT_TRUE(wait_for_session(2))
      << "WRONG: no session with mon.b, which was tried "
      << b.auth_requests << " times";
  });
}

// The monitor needs twice as long as the first hunt lasts. A client that never
// gives it more time starts over for ever.
TEST_F(monc_test_t, gives_a_slow_monitor_more_time)
{
  run_async([this] {
    set_option("mon_client_hunt_interval", "1");
    set_option("mon_client_ping_interval", "1");
    auto& mon = start_mon();
    mon.set_auth_delay(3s);
    start_client({&mon});
    EXPECT_TRUE(eventually(20s, [this] { return client->sessions > 0; }))
      << "WRONG: no session after " << mon.auth_requests << " attempts";
  });
}

// The authentication and the time until the first ping are together longer than
// a monitor may be silent. But it was not silent: it has just accepted us.
TEST_F(monc_test_t, keeps_the_session_with_a_slow_monitor)
{
  run_async([this] {
    set_option("mon_client_hunt_interval", "10");
    set_option("mon_client_ping_interval", "2");
    set_option("mon_client_ping_timeout", "3.5");
    auto& mon = start_mon();
    mon.set_auth_delay(3s);
    start_client({&mon});
    ASSERT_TRUE(wait_for_session(1)) << "SETUP FAILED: no session";
    ASSERT_EQ(mon.auth_requests, 1u) << "SETUP FAILED: more than one attempt";

    // two pings
    seastar::sleep(5s).get();
    EXPECT_EQ(mon.auth_requests, 1u)
      << "WRONG: the client has left a monitor that answers";
  });
}

// A new key does not reach all monitors at the same moment.
TEST_F(monc_test_t, one_monitor_refuses_and_another_accepts)
{
  run_async([this] {
    auto& a = start_mon();
    auto& b = start_mon();
    a.refuse = true;
    // so that mon.a is the first to answer
    b.set_auth_delay(1s);
    start_client({&a, &b});
    ASSERT_TRUE(wait_for_start()) << "WRONG: start() does not end";
    ASSERT_GE(a.auth_requests, 1u) << "SETUP FAILED: mon.a was not asked";
    ASSERT_GE(b.auth_requests, 1u) << "SETUP FAILED: mon.b was not asked";
    EXPECT_TRUE(*client->started)
      << "WRONG: start() fails although mon.b accepts us";
  });
}

// A client with a session loses it, and the only monitor refuses it from then
// on. The next hunt is a minute away.
void monc_test_t::lose_session_and_be_refused()
{
  set_option("mon_client_hunt_interval", "60");
  set_option("mon_client_ping_interval", "60");
  auto& mon = start_mon();
  start_client({&mon});
  ASSERT_TRUE(wait_for_session(1)) << "SETUP FAILED: no session";
  ASSERT_EQ(mon.auth_requests, 1u) << "SETUP FAILED: more than one attempt";

  mon.refuse = true;
  mon.drop_connections();
  ASSERT_TRUE(eventually(10s, [&mon] { return mon.auth_requests > 1; }))
    << "SETUP FAILED: the client was not refused";
  // The messenger tries a connection again after 0.2, 0.6, 1.4 and 3 seconds.
  seastar::sleep(4s).get();
}

TEST_F(monc_test_t, closes_a_refused_connection)
{
  run_async([this] {
    lose_session_and_be_refused();
    if (!HasFatalFailure()) {
      EXPECT_EQ(mons.front()->auth_requests, 2u)
        << "WRONG: the client goes on with a connection that was refused";
    }
  });
}

TEST_F(monc_test_t, exits_when_all_monitors_refuse)
{
  // This process has a reactor: start a new one instead of a fork().
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  // Without the exit, this says that it "failed to die".
  EXPECT_EXIT({
    run_async([this] {
      set_option("auth_exit_on_failure", "42");
      lose_session_and_be_refused();
    });
  }, ::testing::ExitedWithCode(42), "");
}

// A client that ends the wait for an authentication twice writes to freed
// memory. That is not always noticed, so try it a few times.
TEST_F(monc_test_t, start_fails_when_refused)
{
  run_async([this] {
    auto& mon = start_mon();
    mon.refuse = true;
    for (int i = 0; i < 10; i++) {
      start_client({&mon});
      ASSERT_TRUE(wait_for_start()) << "WRONG: start() does not end";
      EXPECT_FALSE(*client->started) << "WRONG: start() succeeds";
      stop_client();
    }
  });
}

// The client asks for keys at most once a second. That must not keep it from
// asking when it has to throw away those that it has just got.
TEST_F(monc_test_t, asks_for_new_keys_after_a_wipe)
{
  run_async([this] {
    auto& mon = start_mon();
    MonMap monmap;
    monmap.epoch = 1;
    monmap.auth_epoch = 1;
    monmap.add("a", entity_addrvec_t{mon.get_addr()});
    mon.monmap = monmap;
    start_client({&mon});
    ASSERT_TRUE(wait_for_session(1)) << "SETUP FAILED: no session";
    // The clock that it uses may stand still for 10 ms.
    seastar::sleep(300ms).get();
    const auto before = mon.key_requests;
    ASSERT_GE(before, 1u) << "SETUP FAILED: the client has no keys";

    mon.monmap->epoch = 2;
    mon.monmap->auth_epoch = 2;
    mon.send_monmap();
    // by itself, it asks 10 seconds after the start of the session
    EXPECT_TRUE(eventually(5s, [&mon, before] {
      return mon.key_requests > before;
    })) << "WRONG: the client does not ask for new keys";
  });
}

// When a reply has come, the client looks if it needs more keys or tickets. A
// reactor that is busy does that later, and a reset of the connection may be
// handled first. Without a check for that, the client crashes here.
TEST_F(monc_test_t, reset_right_after_a_reply)
{
  run_async([this] {
    auto& mon = start_mon();
    start_client({&mon});
    ASSERT_TRUE(wait_for_session(1)) << "SETUP FAILED: no session";
    ASSERT_TRUE(client->spy.conn) << "SETUP FAILED: no connection";

    // what the messenger calls
    crimson::net::Dispatcher& dispatcher = *client->monc;
    const auto conn = client->spy.conn;
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (!seastar::need_preempt() &&
           std::chrono::steady_clock::now() < deadline) {
      // be busy
    }
    ASSERT_TRUE(seastar::need_preempt())
      << "SETUP FAILED: the reactor does not notice that it is busy";
    const auto handled = dispatcher.ms_dispatch(
      conn, ceph::make_message<MAuthReply>(CEPH_AUTH_NONE));
    dispatcher.ms_handle_reset(conn, false);
    ASSERT_TRUE(handled.has_value()) << "SETUP FAILED: the reply was ignored";

    EXPECT_TRUE(wait_for_session(2)) << "WRONG: no new session";
  });
}
