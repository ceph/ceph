// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <cerrno>

#include "TestMgr.h"
#include "mgr/MetricCollector.h"
#include "mgr/OSDPerfMetricCollector.h"
#include "mgr/MDSPerfMetricCollector.h"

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

TEST_F(MetricCollectorTestHelper, BasicSetup) {
  ASSERT_NE(cct, nullptr);

  MockMetricListener osd_listener;
  OSDPerfMetricCollector osd_collector(osd_listener);
  ASSERT_EQ(osd_listener.update_count, 0);

  MockMetricListener mds_listener;
  MDSPerfMetricCollector mds_collector(mds_listener);
  ASSERT_EQ(mds_listener.update_count, 0);
}

TEST_F(MetricCollectorTestHelper, OSDQueryNotifiesListener) {
  MockMetricListener listener;
  OSDPerfMetricCollector collector(listener);

  auto query = make_osd_query();
  MetricQueryID id = collector.add_query(query, std::nullopt);
  EXPECT_EQ(listener.update_count, 1);
  EXPECT_EQ(collector.get_queries().count(query), 1u);

  // Removing the last registration of the query notifies again.
  EXPECT_EQ(collector.remove_query(id), 0);
  EXPECT_EQ(listener.update_count, 2);
  EXPECT_TRUE(collector.get_queries().empty());
}

TEST_F(MetricCollectorTestHelper, OSDRemoveUnknownQueryDoesNotNotify) {
  MockMetricListener listener;
  OSDPerfMetricCollector collector(listener);

  EXPECT_EQ(collector.remove_query(12345), -ENOENT);
  EXPECT_EQ(listener.update_count, 0);
}

TEST_F(MetricCollectorTestHelper, MDSQueryNotifiesListener) {
  MockMetricListener listener;
  MDSPerfMetricCollector collector(listener);

  auto query = make_mds_query();
  MetricQueryID id = collector.add_query(query, std::nullopt);
  EXPECT_EQ(listener.update_count, 1);
  EXPECT_EQ(collector.get_queries().size(), 1u);

  EXPECT_EQ(collector.remove_query(id), 0);
  EXPECT_EQ(listener.update_count, 2);
  EXPECT_TRUE(collector.get_queries().empty());
}
