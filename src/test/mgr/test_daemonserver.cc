// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <cerrno>

#include "TestMgr.h"
#include "mgr/DaemonServer.h"

namespace {
OSDPerfMetricQuery make_osd_query() {
  return OSDPerfMetricQuery(
      OSDPerfMetricKeyDescriptor{
          OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::CLIENT_ID, ".*")},
      PerformanceCounterDescriptors{
          PerformanceCounterDescriptor(PerformanceCounterType::OPS)});
}

MDSPerfMetricQuery make_mds_query() {
  return MDSPerfMetricQuery(
      MDSPerfMetricKeyDescriptor{
          MDSPerfMetricSubKeyDescriptor(MDSPerfMetricSubKeyType::MDS_RANK, ".*")},
      MDSPerformanceCounterDescriptors{
          MDSPerformanceCounterDescriptor(
              MDSPerformanceCounterType::CAP_HIT_METRIC)});
}
}  // namespace

TEST_F(DaemonServerTestHelper, AddAndRemoveOSDPerfQuery) {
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

  // The listener queues a reconfigure on the finisher that captures the
  // server; drain it before the fixture destroys the server.
  finisher->wait_for_empty();
}

TEST_F(DaemonServerTestHelper, AddAndRemoveMDSPerfQuery) {
  MetricQueryID id = daemon_server->add_mds_perf_query(
      make_mds_query(), std::nullopt);

  MDSPerfCollector collector(id);
  EXPECT_EQ(daemon_server->get_mds_perf_counters(&collector), 0);
  EXPECT_TRUE(collector.counters.empty());

  EXPECT_EQ(daemon_server->remove_mds_perf_query(id), 0);

  EXPECT_EQ(daemon_server->get_mds_perf_counters(&collector), -ENOENT);
  EXPECT_EQ(daemon_server->remove_mds_perf_query(id), -ENOENT);

  finisher->wait_for_empty();
}

TEST_F(DaemonServerTestHelper, PerfQueryIdsAreIndependent) {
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

  finisher->wait_for_empty();
}
