// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <cerrno>

#include "TestMgr.h"
#include "mgr/MetricCollector.h"
#include "mgr/OSDPerfMetricCollector.h"
#include "mgr/MDSPerfMetricCollector.h"

using MetricCollectorTest = CephContextTestHelper;

class MockMetricListener : public MetricListener {
public:
  int update_count = 0;

  void handle_query_updated() override {
    update_count++;
  }
};

TEST_F(MetricCollectorTest, OSDQueryNotifiesListener) {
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

TEST_F(MetricCollectorTest, SharedQueryNotifiesOnce) {
  MockMetricListener listener;
  OSDPerfMetricCollector collector(listener);

  // The daemons only need to know about the first and the last registration.
  MetricQueryID id1 = collector.add_query(make_osd_query(), std::nullopt);
  MetricQueryID id2 = collector.add_query(make_osd_query(), std::nullopt);
  EXPECT_NE(id1, id2);
  EXPECT_EQ(collector.get_queries().size(), 1u);
  EXPECT_EQ(listener.update_count, 1);

  EXPECT_EQ(collector.remove_query(id1), 0);
  EXPECT_EQ(collector.get_queries().size(), 1u);
  EXPECT_EQ(listener.update_count, 1);

  EXPECT_EQ(collector.remove_query(id2), 0);
  EXPECT_TRUE(collector.get_queries().empty());
  EXPECT_EQ(listener.update_count, 2);
}

TEST_F(MetricCollectorTest, OSDRemoveUnknownQueryDoesNotNotify) {
  MockMetricListener listener;
  OSDPerfMetricCollector collector(listener);

  EXPECT_EQ(collector.remove_query(12345), -ENOENT);
  EXPECT_EQ(listener.update_count, 0);
}

TEST_F(MetricCollectorTest, MDSQueryNotifiesListener) {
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
