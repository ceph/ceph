// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "gtest/gtest.h"
#include "mgr/PerfCounterInstance.h"
#include "common/perf_counters.h"

// PerfCounterInstance keeps this many data points
static constexpr unsigned CAPACITY = 20;

TEST(PerfCounterInstance, KeepsLatestValues) {
  PerfCounterInstance counter(PERFCOUNTER_U64);
  EXPECT_TRUE(counter.get_data().empty());

  for (unsigned i = 0; i < CAPACITY + 5; i++) {
    counter.push(utime_t(100 + i, 0), i);
    EXPECT_EQ(counter.get_latest_data().t, utime_t(100 + i, 0));
    EXPECT_EQ(counter.get_latest_data().v, i);
  }

  // The five oldest values are gone, the others are still in order.
  const auto& data = counter.get_data();
  ASSERT_EQ(data.size(), CAPACITY);
  for (unsigned i = 0; i < CAPACITY; i++) {
    EXPECT_EQ(data[i].t, utime_t(105 + i, 0));
    EXPECT_EQ(data[i].v, 5 + i);
  }
  EXPECT_TRUE(counter.get_data_avg().empty());
}

TEST(PerfCounterInstance, KeepsLatestAverages) {
  // the type is a bitmask, only LONGRUNAVG selects the averages
  PerfCounterInstance counter(static_cast<perfcounter_type_d>(
      PERFCOUNTER_LONGRUNAVG | PERFCOUNTER_TIME));
  EXPECT_TRUE(counter.get_data_avg().empty());

  for (unsigned i = 0; i < CAPACITY + 5; i++) {
    counter.push_avg(utime_t(100 + i, 0), i * 10, i);
    EXPECT_EQ(counter.get_latest_data_avg().t, utime_t(100 + i, 0));
    EXPECT_EQ(counter.get_latest_data_avg().s, i * 10);
    EXPECT_EQ(counter.get_latest_data_avg().c, i);
  }

  const auto& data = counter.get_data_avg();
  ASSERT_EQ(data.size(), CAPACITY);
  for (unsigned i = 0; i < CAPACITY; i++) {
    EXPECT_EQ(data[i].t, utime_t(105 + i, 0));
    EXPECT_EQ(data[i].s, (5 + i) * 10);
    EXPECT_EQ(data[i].c, 5 + i);
  }
  EXPECT_TRUE(counter.get_data().empty());
}
