// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <cerrno>

#include "TestMgr.h"
#include "common/Finisher.h"
#include "mgr/DaemonServer.h"

class DaemonServerTest : public MgrTestHelper {
public:
  std::unique_ptr<DaemonStateIndex> daemon_state_index;
  std::unique_ptr<Finisher> finisher;
  std::unique_ptr<DaemonServer> daemon_server;

  void SetUp() override {
    MgrTestHelper::SetUp();
    daemon_state_index = std::make_unique<DaemonStateIndex>();
    finisher = std::make_unique<Finisher>(cct.get(), "test_finisher", "test_fin");
    finisher->start();
    daemon_server = std::make_unique<DaemonServer>(
        mc.get(),
        *finisher,
        *daemon_state_index,
        *cs,
        *py_registry,
        clog,
        audit_clog);
  }

  void TearDown() override {
    // queued contexts capture the server, so drain them before it goes away
    finisher->wait_for_empty();
    daemon_server.reset();
    finisher->stop();
    finisher.reset();
    daemon_state_index.reset();
    MgrTestHelper::TearDown();
  }
};

TEST_F(DaemonServerTest, AddAndRemoveOSDPerfQuery) {
  MetricQueryID id = daemon_server->add_osd_perf_query(
      make_osd_query(), std::nullopt);

  // The query is now registered: its counters can be fetched.
  OSDPerfCollector collector(id);
  EXPECT_EQ(daemon_server->get_osd_perf_counters(&collector), 0);
  EXPECT_TRUE(collector.counters.empty());

  EXPECT_EQ(daemon_server->remove_osd_perf_query(id), 0);

  // After removal the query is unknown, both for fetching and removing.
  EXPECT_EQ(daemon_server->get_osd_perf_counters(&collector), -ENOENT);
  EXPECT_EQ(daemon_server->remove_osd_perf_query(id), -ENOENT);
}

TEST_F(DaemonServerTest, AddAndRemoveMDSPerfQuery) {
  MetricQueryID id = daemon_server->add_mds_perf_query(
      make_mds_query(), std::nullopt);

  MDSPerfCollector collector(id);
  EXPECT_EQ(daemon_server->get_mds_perf_counters(&collector), 0);
  EXPECT_TRUE(collector.counters.empty());

  EXPECT_EQ(daemon_server->remove_mds_perf_query(id), 0);

  EXPECT_EQ(daemon_server->get_mds_perf_counters(&collector), -ENOENT);
  EXPECT_EQ(daemon_server->remove_mds_perf_query(id), -ENOENT);
}

TEST_F(DaemonServerTest, PerfQueryIdsAreIndependent) {
  MetricQueryID first = daemon_server->add_osd_perf_query(
      make_osd_query(), std::nullopt);
  MetricQueryID second = daemon_server->add_osd_perf_query(
      make_osd_query(), std::nullopt);
  EXPECT_NE(first, second);

  // Removing one registration leaves the other usable.
  EXPECT_EQ(daemon_server->remove_osd_perf_query(first), 0);
  OSDPerfCollector remaining(second);
  EXPECT_EQ(daemon_server->get_osd_perf_counters(&remaining), 0);
  EXPECT_EQ(daemon_server->remove_osd_perf_query(second), 0);
}
