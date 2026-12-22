// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "mgr/DaemonHealthMetricCollector.h"

#include "gtest/gtest.h"

namespace {
const DaemonKey osd0{"osd", "0"};
const DaemonKey osd1{"osd", "1"};
}  // namespace

TEST(DaemonHealthMetricCollector, CreateNoneReturnsNull) {
  EXPECT_EQ(DaemonHealthMetricCollector::create(daemon_metric::NONE), nullptr);
}

TEST(DaemonHealthMetricCollector, SlowOpsAggregatesDaemons) {
  auto collector = DaemonHealthMetricCollector::create(daemon_metric::SLOW_OPS);
  ASSERT_NE(collector, nullptr);
  collector->update(osd0, DaemonHealthMetric(daemon_metric::SLOW_OPS, 5, 30));
  collector->update(osd1, DaemonHealthMetric(daemon_metric::SLOW_OPS, 3, 60));

  health_check_map_t cm;
  collector->summarize(cm);
  ASSERT_EQ(cm.checks.count("SLOW_OPS"), 1u);
  // Counts add up, the blocked time is the maximum. mgr/prometheus parses this.
  EXPECT_EQ(cm.checks["SLOW_OPS"].summary,
            "8 slow ops, oldest one blocked for 60 sec, "
            "daemons [osd.0,osd.1] have slow ops.");
}

TEST(DaemonHealthMetricCollector, ZeroOrIrrelevantMetricRaisesNoCheck) {
  auto collector = DaemonHealthMetricCollector::create(daemon_metric::SLOW_OPS);
  ASSERT_NE(collector, nullptr);
  collector->update(osd0, DaemonHealthMetric(daemon_metric::SLOW_OPS, 0, 0));
  collector->update(
      osd1, DaemonHealthMetric(daemon_metric::PENDING_CREATING_PGS, 7));

  health_check_map_t cm;
  collector->summarize(cm);
  EXPECT_TRUE(cm.checks.empty());
}

TEST(DaemonHealthMetricCollector, PendingPGs) {
  auto collector =
      DaemonHealthMetricCollector::create(daemon_metric::PENDING_CREATING_PGS);
  ASSERT_NE(collector, nullptr);
  collector->update(
      osd0, DaemonHealthMetric(daemon_metric::PENDING_CREATING_PGS, 7));

  health_check_map_t cm;
  collector->summarize(cm);
  ASSERT_EQ(cm.checks.count("PENDING_CREATING_PGS"), 1u);
  const auto& check = cm.checks["PENDING_CREATING_PGS"];
  EXPECT_EQ(check.summary, "7 PGs pending on creation");
  EXPECT_EQ(check.detail, std::list<std::string>{"osd.0 has pending PGs"});
}

TEST(DaemonHealthMetricCollector, HighDebugLevel) {
  auto collector =
      DaemonHealthMetricCollector::create(daemon_metric::HIGH_DEBUG_LEVEL);
  ASSERT_NE(collector, nullptr);
  collector->update(
      osd0, DaemonHealthMetric(daemon_metric::HIGH_DEBUG_LEVEL, 2, 20));

  health_check_map_t cm;
  collector->summarize(cm);
  ASSERT_EQ(cm.checks.count("HIGH_DEBUG_LEVEL"), 1u);
  EXPECT_EQ(cm.checks["HIGH_DEBUG_LEVEL"].summary,
            "2 subsystems across 1 daemon(s) have high debug levels (max 20): "
            "osd.0");
}
