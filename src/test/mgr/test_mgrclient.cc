// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <algorithm>
#include <utility>

#include "TestMgr.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "include/scope_guard.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MMgrClose.h"
#include "messages/MMgrCommand.h"
#include "messages/MMgrCommandReply.h"
#include "messages/MMgrConfigure.h"
#include "messages/MMgrMap.h"
#include "messages/MMgrOpen.h"
#include "messages/MMgrReport.h"
#include "messages/MMgrUpdate.h"
#include "messages/MPing.h"
#include "mgr/MgrClient.h"
#include "mon/MonMap.h"

namespace {

using metadata_t = std::map<std::string, std::string>;

// Keeps the messages MgrClient sends instead of putting them on the wire
class RecordingConnection : public Connection {
public:
  std::vector<MessageRef> sent;
  bool down = false;

  explicit RecordingConnection(CephContext* cct) : Connection(cct, nullptr)
  {
    set_features(CEPH_FEATURES_ALL);
  }

  bool is_connected() override { return !down; }
  void send_keepalive() override {}
  void mark_down() override { down = true; }
  void mark_disposable() override {}
  void shutdown() override {}
  entity_addr_t get_peer_socket_addr() const override { return {}; }

  // Return the only message sent since the last call, or null
  template <typename T>
  ceph::ref_t<T>
  take(int type)
  {
    auto msgs = std::exchange(sent, {});
    EXPECT_EQ(msgs.size(), 1u);
    if (msgs.size() != 1 || msgs[0]->get_type() != type) {
      ADD_FAILURE() << "no single message of type " << type;
      return nullptr;
    }
    return ceph::ref_cast<T>(msgs[0]);
  }

protected:
  int
  send_msg(MessageRef&& m) override
  {
    sent.push_back(std::move(m));
    return 0;
  }
};

class MgrClientTestHelper : public MgrClient {
public:
  using MgrClient::MgrClient;

  // A session without the MgrMap and the mgr that reconnect() needs
  ceph::ref_t<RecordingConnection>
  inject_session()
  {
    std::lock_guard l(lock);
    auto con = ceph::make_ref<RecordingConnection>(cct);
    session = std::make_unique<MgrSessionState>();
    session->con = con;
    return con;
  }

  void
  test_set_map(const MgrMap& m)
  {
    std::lock_guard l(lock);
    map = m;
  }

  bool
  test_has_session()
  {
    std::lock_guard l(lock);
    return session != nullptr;
  }

  size_t
  test_num_commands()
  {
    std::lock_guard l(lock);
    return command_table.get_commands().size();
  }

  Context*
  test_report_callback()
  {
    std::lock_guard l(lock);
    return report_callback;
  }

  bool
  test_cancel_event(Context* c)
  {
    std::lock_guard l(lock);
    return timer.cancel_event(c);
  }
};

// The state of one command, outlives the Context that MgrClient deletes
struct Command {
  bufferlist outbl;
  std::string outs;
  std::vector<int> results;

  Context*
  on_finish()
  {
    return new LambdaContext([this](int r) { results.push_back(r); });
  }
};

const std::vector<int> pending;

}  // namespace

class MgrClientTest : public TestMgr {
public:
  void
  SetUp() override
  {
    TestMgr::SetUp();
    // No mgr answers our MMgrClose, don't wait for it in shutdown()
    cct->_conf.set_val(unregister_timeout, "0");
    monmap.fsid.generate_random();
    client = std::make_unique<MgrClientTestHelper>(
        cct.get(), messenger.get(), &monmap);
    client->init();
  }

  void
  TearDown() override
  {
    // Also when an assertion ended the test early: ~MgrClient asserts that it
    // was shut down
    client->shutdown();
    client.reset();
    cct->_conf.rm_val(unregister_timeout);
    TestMgr::TearDown();
  }

protected:
  static constexpr const char* unregister_timeout =
      "mgr_client_service_daemon_unregister_timeout";

  MonMap monmap;
  std::unique_ptr<MgrClientTestHelper> client;

  bool
  dispatch(const MessageRef& m)
  {
    auto r = client->ms_dispatch2(m);
    auto handled = std::get_if<bool>(&r);
    return !handled || *handled;
  }

  template <typename T = MMgrCommandReply>
  bool
  reply(ceph_tid_t tid, int r, const std::string& outs,
        const std::string& data = "",
        const entity_name_t& src = entity_name_t::MGR(0))
  {
    auto m = ceph::make_message<T>(r, outs);
    m->set_tid(tid);
    m->set_src(src);
    m->get_data().append(data);
    return dispatch(m);
  }

  bool
  configure(uint32_t period, uint32_t threshold = 0)
  {
    auto m = ceph::make_message<MMgrConfigure>();
    m->stats_period = period;
    m->stats_threshold = threshold;
    return dispatch(m);
  }

  // Start the stats, which sends a report right away. The period is long
  // enough for the timer not to send another one during the test.
  ceph::ref_t<MMgrReport>
  get_report(RecordingConnection& con, uint32_t threshold = 0)
  {
    EXPECT_TRUE(configure(0));
    EXPECT_TRUE(con.sent.empty());
    EXPECT_TRUE(configure(3600, threshold));
    return con.take<MMgrReport>(MSG_MGR_REPORT);
  }

  int
  start(Command& c, bufferlist&& inbl = {})
  {
    return client->start_command(
        {"cmd"}, std::move(inbl), &c.outbl, &c.outs, c.on_finish());
  }

  int
  start_tell(Command& c, std::string name)
  {
    return client->start_tell_command(
        std::move(name), {"cmd"}, {}, &c.outbl, &c.outs, c.on_finish());
  }
};

TEST_F(MgrClientTest, ReinitAfterShutdown) {
  MgrClientTestHelper other(cct.get(), messenger.get(), &monmap);
  EXPECT_FALSE(other.is_initialized());

  EXPECT_TRUE(client->is_initialized());
  EXPECT_TRUE(reply(99, 0, ""));

  // shutdown() stops dispatching, but doesn't clear the initialized flag
  client->shutdown();
  EXPECT_TRUE(client->is_initialized());
  EXPECT_FALSE(reply(99, 0, ""));
  client->shutdown();

  client->init();
  EXPECT_TRUE(reply(99, 0, ""));
}

// Without a MgrMap, commands wait for a mgr unless the mgr is optional
TEST_F(MgrClientTest, OptionalMgr) {
  Command waiting, rejected, with_map;
  EXPECT_EQ(start(waiting), 0);

  // On -EACCES the caller keeps the ownership of its context
  client->set_mgr_optional(true);
  std::unique_ptr<Context> ctx(rejected.on_finish());
  EXPECT_EQ(client->start_command({"cmd"}, {}, nullptr, nullptr, ctx.get()),
            -EACCES);
  EXPECT_EQ(
      client->start_tell_command("x", {"cmd"}, {}, nullptr, nullptr, ctx.get()),
      -EACCES);
  EXPECT_EQ(rejected.results, pending);
  EXPECT_EQ(client->test_num_commands(), 1u);

  // Any published map will do, even when it has no active mgr
  mgr_map.epoch = 1;
  EXPECT_TRUE(dispatch(ceph::make_message<MMgrMap>(mgr_map)));
  EXPECT_EQ(start(with_map), 0);
  EXPECT_EQ(client->test_num_commands(), 2u);

  EXPECT_TRUE(reply(0, 0, ""));
  EXPECT_TRUE(reply(1, 0, ""));
}

TEST_F(MgrClientTest, ReplyCompletesCommandOnce) {
  Command c;
  c.outbl.append("old data");
  c.outs = "old string";
  ASSERT_EQ(start(c), 0);

  // An unknown tid is dropped
  EXPECT_TRUE(reply(99, 0, "other"));
  EXPECT_EQ(c.results, pending);

  // The output is replaced, not appended to
  EXPECT_TRUE(reply(0, -EIO, "failed", "data"));
  EXPECT_EQ(c.results, std::vector<int>{-EIO});
  EXPECT_EQ(c.outs, "failed");
  EXPECT_EQ(c.outbl.to_str(), "data");

  EXPECT_TRUE(reply(0, 0, "again", "again"));
  EXPECT_EQ(c.results, std::vector<int>{-EIO});
  EXPECT_EQ(c.outs, "failed");
}

// Commands and tells share the tids, and are answered in any order with either
// of the two reply messages
TEST_F(MgrClientTest, RepliesOutOfOrder) {
  Command cli, tell, last;
  ASSERT_EQ(start(cli), 0);
  ASSERT_EQ(start_tell(tell, ""), 0);
  ASSERT_EQ(start(last), 0);

  EXPECT_TRUE(reply(2, 30, "last"));
  EXPECT_EQ(last.results, std::vector<int>{30});
  EXPECT_EQ(tell.results, pending);
  EXPECT_EQ(cli.results, pending);

  EXPECT_TRUE(reply<MCommandReply>(1, 20, "tell"));
  EXPECT_EQ(tell.results, std::vector<int>{20});
  EXPECT_EQ(cli.results, pending);

  EXPECT_TRUE(reply(0, 10, "cli"));
  EXPECT_EQ(cli.results, std::vector<int>{10});

  EXPECT_EQ(last.outs, "last");
  EXPECT_EQ(tell.outs, "tell");
  EXPECT_EQ(cli.outs, "cli");
}

TEST_F(MgrClientTest, ReplyWithoutOutputOrCallback) {
  Command c;
  ASSERT_EQ(
      client->start_command({"cmd"}, {}, nullptr, nullptr, c.on_finish()), 0);
  ASSERT_EQ(
      client->start_command({"cmd"}, {}, &c.outbl, &c.outs, nullptr), 0);

  EXPECT_TRUE(reply(0, -EIO, "first", "first"));
  EXPECT_EQ(c.results, std::vector<int>{-EIO});
  EXPECT_EQ(c.outs, "");

  EXPECT_TRUE(reply(1, 0, "second", "data"));
  EXPECT_EQ(c.outs, "second");
  EXPECT_EQ(c.outbl.to_str(), "data");
  EXPECT_EQ(client->test_num_commands(), 0u);
}

// Leave the messages of others to the next dispatcher
TEST_F(MgrClientTest, IgnoresOtherMessages) {
  Command c;
  ASSERT_EQ(start(c), 0);

  EXPECT_FALSE(reply<MMgrCommandReply>(0, 0, "", "", entity_name_t::OSD(0)));
  EXPECT_FALSE(reply<MCommandReply>(0, 0, "", "", entity_name_t::OSD(0)));
  EXPECT_FALSE(dispatch(ceph::make_message<MPing>()));
  EXPECT_EQ(c.results, pending);

  EXPECT_TRUE(reply(0, 0, ""));
}

// A late reply to a command from before shutdown() must not complete a new one
TEST_F(MgrClientTest, TidsAreNotReusedAfterReinit) {
  ASSERT_EQ(client->start_command({"cmd"}, {}, nullptr, nullptr, nullptr), 0);
  client->shutdown();
  EXPECT_EQ(client->test_num_commands(), 0u);
  client->init();

  Command c;
  ASSERT_EQ(start(c), 0);
  EXPECT_TRUE(reply(0, -EIO, "stale"));
  EXPECT_EQ(c.results, pending);
  EXPECT_TRUE(reply(1, 0, "new"));
  EXPECT_EQ(c.results, std::vector<int>{0});
}

TEST_F(MgrClientTest, SendsCommand) {
  auto con = client->inject_session();
  Command c;
  bufferlist inbl;
  inbl.append("input");

  // Mgrs before octopus only know MCommand. The empty fsid tells them that it
  // isn't a tell.
  mgr_map.epoch = 1;
  client->test_set_map(mgr_map);
  ASSERT_EQ(start(c, bufferlist(inbl)), 0);
  auto old_cmd = con->take<MCommand>(MSG_COMMAND);
  ASSERT_TRUE(old_cmd);
  EXPECT_EQ(old_cmd->cmd, std::vector<std::string>{"cmd"});
  EXPECT_EQ(old_cmd->get_data().to_str(), "input");
  EXPECT_TRUE(old_cmd->fsid.is_zero());
  EXPECT_EQ(old_cmd->get_tid(), 0u);

  mgr_map.active_mgr_features = CEPH_FEATURES_ALL;
  client->test_set_map(mgr_map);
  ASSERT_EQ(start(c, bufferlist(inbl)), 0);
  auto cmd = con->take<MMgrCommand>(MSG_MGR_COMMAND);
  ASSERT_TRUE(cmd);
  EXPECT_EQ(cmd->cmd, std::vector<std::string>{"cmd"});
  EXPECT_EQ(cmd->get_data().to_str(), "input");
  EXPECT_EQ(cmd->get_tid(), 1u);

  EXPECT_TRUE(reply(0, 0, ""));
  EXPECT_TRUE(reply(1, 0, ""));
}

TEST_F(MgrClientTest, SendsTellToActiveMgr) {
  auto con = client->inject_session();
  mgr_map.epoch = 1;
  mgr_map.active_name = "x";
  mgr_map.active_mgr_features = CEPH_FEATURES_ALL;
  client->test_set_map(mgr_map);

  // An empty name is for whichever mgr is active
  ceph_tid_t tid = 0;
  for (auto name : {"x", ""}) {
    Command c;
    ASSERT_EQ(start_tell(c, name), 0);
    auto cmd = con->take<MCommand>(MSG_COMMAND);
    ASSERT_TRUE(cmd);
    EXPECT_EQ(cmd->fsid, monmap.fsid);
    EXPECT_TRUE(reply(tid++, 0, ""));
    EXPECT_EQ(c.results, std::vector<int>{0});
  }
}

// Fails until https://tracker.ceph.com/issues/83015 is fixed
TEST_F(MgrClientTest, DISABLED_TellWrongTargetMustNotSend) {
  auto con = client->inject_session();
  mgr_map.epoch = 1;
  mgr_map.active_name = "x";
  client->test_set_map(mgr_map);

  Command c;
  ASSERT_EQ(start_tell(c, "y"), 0);
  EXPECT_TRUE(con->sent.empty());
  EXPECT_EQ(client->test_num_commands(), 1u);
  EXPECT_TRUE(reply(0, 0, ""));
}

// Once there is an active mgr, a waiting tell for another mgr fails
TEST_F(MgrClientTest, NewMgrMapFailsTellToOtherMgr) {
  // The refused connection is reported to the dispatchers of the messenger,
  // which only runs them once it has one
  messenger->add_dispatcher_head(mc.get());

  Command cli, tell_active, tell_other;
  ASSERT_EQ(start(cli), 0);
  ASSERT_EQ(start_tell(tell_active, "x"), 0);
  ASSERT_EQ(start_tell(tell_other, "y"), 0);

  mgr_map.epoch = 1;
  mgr_map.available = true;
  mgr_map.active_name = "x";
  // Nobody listens there
  ASSERT_TRUE(mgr_map.active_addrs.parse("v2:127.0.0.1:1/1"));
  EXPECT_TRUE(dispatch(ceph::make_message<MMgrMap>(mgr_map)));

  EXPECT_TRUE(client->test_has_session());
  EXPECT_EQ(tell_other.results, std::vector<int>{-ENXIO});
  EXPECT_EQ(cli.results, pending);
  EXPECT_EQ(tell_active.results, pending);

  EXPECT_TRUE(reply(0, 0, ""));
  EXPECT_TRUE(reply(1, 0, ""));
  EXPECT_EQ(client->test_num_commands(), 0u);
}

TEST_F(MgrClientTest, ConnectionReset) {
  auto con = client->inject_session();
  auto other = ceph::make_ref<RecordingConnection>(cct.get());
  ASSERT_TRUE(get_report(*con));
  EXPECT_NE(client->test_report_callback(), nullptr);

  EXPECT_FALSE(client->ms_handle_reset(other.get()));
  client->ms_handle_remote_reset(con.get());
  EXPECT_TRUE(client->test_has_session());

  // There is no available mgr to reconnect to
  EXPECT_TRUE(client->ms_handle_reset(con.get()));
  EXPECT_FALSE(client->test_has_session());
  EXPECT_TRUE(con->down);
  EXPECT_EQ(client->test_report_callback(), nullptr);

  EXPECT_FALSE(client->ms_handle_reset(con.get()));
}

TEST_F(MgrClientTest, ServiceDaemonRegister) {
  // Metadata of a plain daemon can be updated, until it becomes a service
  EXPECT_EQ(client->update_daemon_metadata("rgw", "a", {{"k", "v"}}), 0);
  EXPECT_EQ(client->service_daemon_register("rgw", "a", {{"k", "v"}}), 0);
  EXPECT_EQ(client->service_daemon_register("rgw", "a", {}), -EEXIST);
  EXPECT_EQ(client->service_daemon_register("nfs", "b", {}), -EEXIST);
  EXPECT_EQ(client->update_daemon_metadata("rgw", "a", {}), -EEXIST);

  // The mgr's close unregisters it
  EXPECT_TRUE(dispatch(ceph::make_message<MMgrClose>()));
  EXPECT_EQ(client->service_daemon_register("nfs", "b", {}), 0);
}

TEST_F(MgrClientTest, ServiceDaemonOpensAndClosesSession) {
  auto con = client->inject_session();
  const metadata_t metadata = {{"k", "v"}};
  ASSERT_EQ(client->service_daemon_register("rgw", "a", metadata), 0);
  auto open = con->take<MMgrOpen>(MSG_MGR_OPEN);
  ASSERT_TRUE(open);
  EXPECT_EQ(open->service_name, "rgw");
  EXPECT_EQ(open->daemon_name, "a");
  EXPECT_TRUE(open->service_daemon);
  EXPECT_EQ(open->daemon_metadata, metadata);

  client->shutdown();
  auto close = con->take<MMgrClose>(MSG_MGR_CLOSE);
  ASSERT_TRUE(close);
  EXPECT_EQ(close->service_name, "rgw");
  EXPECT_EQ(close->daemon_name, "a");
  EXPECT_TRUE(con->down);
}

// Only the first metadata that isn't empty is sent
TEST_F(MgrClientTest, SendsDaemonMetadataOnce) {
  auto con = client->inject_session();
  const metadata_t metadata = {{"k", "v"}};

  EXPECT_EQ(client->update_daemon_metadata("osd", "0", {}), 0);
  EXPECT_TRUE(con->sent.empty());

  EXPECT_EQ(client->update_daemon_metadata("osd", "0", metadata), 0);
  auto update = con->take<MMgrUpdate>(MSG_MGR_UPDATE);
  ASSERT_TRUE(update);
  EXPECT_EQ(update->service_name, "osd");
  EXPECT_EQ(update->daemon_name, "0");
  EXPECT_TRUE(update->need_metadata_update);
  EXPECT_EQ(update->daemon_metadata, metadata);

  EXPECT_EQ(client->update_daemon_metadata("osd", "0", {{"k", "v2"}}), 0);
  EXPECT_TRUE(con->sent.empty());
}

TEST_F(MgrClientTest, ReportsStatusWhenChanged) {
  auto con = client->inject_session();
  const metadata_t status = {{"state", "active"}};
  const metadata_t task_status = {{"scrub", "running"}};
  EXPECT_EQ(client->service_daemon_update_status(metadata_t(status)), 0);
  EXPECT_EQ(
      client->service_daemon_update_task_status(metadata_t(task_status)), 0);

  auto report = get_report(*con);
  ASSERT_TRUE(report);
  ASSERT_TRUE(report->daemon_status);
  EXPECT_EQ(*report->daemon_status, status);
  ASSERT_TRUE(report->task_status);
  EXPECT_EQ(*report->task_status, task_status);

  report = get_report(*con);
  ASSERT_TRUE(report);
  EXPECT_FALSE(report->daemon_status);
  EXPECT_FALSE(report->task_status);
}

// Every update replaces the metrics, and a report takes them
TEST_F(MgrClientTest, ReportsLatestHealthMetrics) {
  auto con = client->inject_session();
  client->update_daemon_health(
      {{daemon_metric::PENDING_CREATING_PGS, 7}, {daemon_metric::SLOW_OPS, 1}});
  client->update_daemon_health({{daemon_metric::SLOW_OPS, 5, 2}});

  auto report = get_report(*con);
  ASSERT_TRUE(report);
  ASSERT_EQ(report->daemon_health_metrics.size(), 1u);
  const auto& metric = report->daemon_health_metrics[0];
  EXPECT_EQ(metric.get_type(), daemon_metric::SLOW_OPS);
  EXPECT_EQ(metric.get_n1(), 5u);
  EXPECT_EQ(metric.get_n2(), 2u);

  report = get_report(*con);
  ASSERT_TRUE(report);
  EXPECT_TRUE(report->daemon_health_metrics.empty());
}

// Counters below the threshold aren't declared, or get undeclared
TEST_F(MgrClientTest, StatsThresholdSelectsCounters) {
  PerfCountersBuilder b(cct.get(), "test_mgrclient", 0, 3);
  b.add_u64(1, "useful", "", "", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64(2, "debug", "", "", PerfCountersBuilder::PRIO_DEBUGONLY);
  std::unique_ptr<PerfCounters> counters(b.create_perf_counters());
  auto collection = cct->get_perfcounters_collection();
  collection->add(counters.get());
  auto remove = make_scope_guard([&] { collection->remove(counters.get()); });

  const std::string useful = "test_mgrclient.useful";
  const std::string debug = "test_mgrclient.debug";
  auto declares = [](const MMgrReport& report, const std::string& path) {
    return std::ranges::contains(
        report.declare_types, path, &PerfCounterType::path);
  };
  auto undeclares = [](const MMgrReport& report, const std::string& path) {
    return std::ranges::contains(report.undeclare_types, path);
  };

  auto con = client->inject_session();
  auto report = get_report(*con, PerfCountersBuilder::PRIO_USEFUL);
  ASSERT_TRUE(report);
  EXPECT_TRUE(declares(*report, useful));
  EXPECT_FALSE(declares(*report, debug));

  report = get_report(*con, PerfCountersBuilder::PRIO_DEBUGONLY);
  ASSERT_TRUE(report);
  EXPECT_FALSE(declares(*report, useful));
  EXPECT_TRUE(declares(*report, debug));

  report = get_report(*con, PerfCountersBuilder::PRIO_USEFUL);
  ASSERT_TRUE(report);
  EXPECT_FALSE(undeclares(*report, useful));
  EXPECT_TRUE(undeclares(*report, debug));
}

TEST_F(MgrClientTest, SendsPgStats) {
  int calls = 0;
  auto cb = [&calls] {
    ++calls;
    return new MPGStats();
  };

  // Needs both a session and a callback
  client->set_pgstats_cb(cb);
  client->send_pgstats();
  EXPECT_EQ(calls, 0);

  auto con = client->inject_session();
  client->set_pgstats_cb(nullptr);
  client->send_pgstats();
  EXPECT_TRUE(con->sent.empty());

  client->set_pgstats_cb(cb);
  client->send_pgstats();
  EXPECT_EQ(calls, 1);
  EXPECT_TRUE(con->take<MPGStats>(MSG_PGSTATS));
}

TEST_F(MgrClientTest, PerfMetricQueries) {
  std::vector<ConfigPayload> queries;
  client->set_perf_metric_query_cb(
      [&queries](const ConfigPayload& p) { queries.push_back(p); },
      [] { return MetricPayload(MDSMetricPayload()); });

  auto osd = ceph::make_message<MMgrConfigure>();
  osd->osd_perf_metric_queries[OSDPerfMetricQuery()];
  auto mds = ceph::make_message<MMgrConfigure>();
  mds->metric_config_message = MetricConfigMessage(MDSConfigPayload());

  // Dropped without a session
  EXPECT_TRUE(dispatch(osd));
  EXPECT_TRUE(queries.empty());

  auto con = client->inject_session();
  EXPECT_TRUE(dispatch(osd));
  ASSERT_EQ(queries.size(), 1u);
  auto osd_payload = std::get_if<OSDConfigPayload>(&queries[0]);
  ASSERT_NE(osd_payload, nullptr);
  EXPECT_EQ(osd_payload->config.size(), 1u);

  EXPECT_TRUE(dispatch(mds));
  ASSERT_EQ(queries.size(), 2u);
  EXPECT_TRUE(std::holds_alternative<MDSConfigPayload>(queries[1]));

  // The results are part of the report
  auto report = get_report(*con);
  ASSERT_TRUE(report);
  ASSERT_TRUE(report->metric_report_message);
  EXPECT_TRUE(std::holds_alternative<MDSMetricPayload>(
      report->metric_report_message->payload));
}

// Fails until https://tracker.ceph.com/issues/83017 is fixed
TEST_F(MgrClientTest, DISABLED_SendStatsCancelsPreviousReportEvent) {
  auto con = client->inject_session();
  ASSERT_TRUE(get_report(*con));
  auto first = client->test_report_callback();
  ASSERT_NE(first, nullptr);

  // Stops and starts the stats again
  ASSERT_TRUE(get_report(*con));
  auto second = client->test_report_callback();
  ASSERT_NE(second, nullptr);

  // A new event at the same address means that the first one was freed
  EXPECT_TRUE(first == second || !client->test_cancel_event(first));
}
