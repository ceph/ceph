// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "TestMgr.h"
#include "mgr/DaemonPerfCounters.h"
#include "mgr/MgrSession.h"
#include "mgr/PerfCounterInstance.h"
#include "messages/MMgrReport.h"

class DaemonPerfCountersTest : public TestMgr {
public:
  PerfCounterTypes types;
  DaemonPerfCounters perf_counters{types};
  ConnectionRef con;

  void SetUp() override {
    TestMgr::SetUp();
    con = messenger->get_loopback_connection();
    con->set_priv(ceph::make_ref<MgrSession>(cct.get()));
  }

  void TearDown() override {
    con->set_priv(nullptr);
    con.reset();
    TestMgr::TearDown();
  }

  ceph::ref_t<MMgrReport> make_report() {
    auto report = ceph::make_message<MMgrReport>();
    report->set_connection(con);
    return report;
  }

  static PerfCounterType make_type(const std::string& path, int type) {
    PerfCounterType t;
    t.path = path;
    t.type = static_cast<perfcounter_type_d>(type);
    return t;
  }

  // update() decodes the values in the order of the declared paths
  static void pack(MMgrReport& report, const std::vector<uint64_t>& values) {
    using ceph::encode;
    ENCODE_START(1, 1, report.packed);
    for (auto v : values) {
      encode(v, report.packed);
    }
    ENCODE_FINISH(report.packed);
  }
};

TEST_F(DaemonPerfCountersTest, UpdateDecodesDeclaredCounters) {
  auto report = make_report();
  report->declare_types = {
    make_type("osd.lat", PERFCOUNTER_TIME | PERFCOUNTER_LONGRUNAVG),
    make_type("osd.op", PERFCOUNTER_U64 | PERFCOUNTER_COUNTER)};
  pack(*report, {1000, 10, 10, 42});  // osd.lat is sum, count, count
  perf_counters.update(*report);

  EXPECT_EQ(types.size(), 2u);
  ASSERT_EQ(perf_counters.instances.size(), 2u);
  const auto& lat = perf_counters.instances.at("osd.lat").get_latest_data_avg();
  EXPECT_EQ(lat.s, 1000u);
  EXPECT_EQ(lat.c, 10u);
  EXPECT_EQ(perf_counters.instances.at("osd.op").get_latest_data().v, 42u);

  // The session remembers the types, so later reports only carry values.
  report = make_report();
  pack(*report, {2000, 20, 20, 43});
  perf_counters.update(*report);
  const auto& op = perf_counters.instances.at("osd.op");
  EXPECT_EQ(op.get_data().size(), 2u);
  EXPECT_EQ(op.get_latest_data().v, 43u);
}

TEST_F(DaemonPerfCountersTest, UndeclaredCounterIsNoLongerDecoded) {
  auto report = make_report();
  report->declare_types = {
    make_type("osd.a", PERFCOUNTER_U64), make_type("osd.b", PERFCOUNTER_U64)};
  pack(*report, {1, 2});
  perf_counters.update(*report);

  report = make_report();
  report->undeclare_types = {"osd.a"};
  pack(*report, {3});
  perf_counters.update(*report);

  EXPECT_EQ(perf_counters.instances.at("osd.a").get_data().size(), 1u);
  EXPECT_EQ(perf_counters.instances.at("osd.b").get_latest_data().v, 3u);
}

TEST_F(DaemonPerfCountersTest, ClearedInstancesAreRecreated) {
  auto report = make_report();
  report->declare_types = {make_type("osd.a", PERFCOUNTER_U64)};
  pack(*report, {1});
  perf_counters.update(*report);

  perf_counters.clear();
  EXPECT_TRUE(perf_counters.instances.empty());

  // Another session of the same daemon may clear the instances while this
  // session still has its types declared.
  report = make_report();
  pack(*report, {2});
  perf_counters.update(*report);
  EXPECT_EQ(perf_counters.instances.at("osd.a").get_latest_data().v, 2u);
}
