// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <chrono>
#include <thread>

#include "TestMgr.h"
#include "common/perf_counters_collection.h"
#include "mgr/ThreadMonitor.h"

class ThreadMonitorTest : public CephContextTestHelper {
public:
  std::unique_ptr<ThreadMonitor> thread_monitor;

  static void SetUpTestSuite() {
    CephContextTestHelper::SetUpTestSuite();
    // Keep the monitoring loop's sleep short so stop_monitoring() returns
    // quickly. No ThreadMonitor observer exists yet, so this does not start it.
    cct->_conf.set_val("mgr_module_monitor_interval", "1");
    cct->_conf.apply_changes(nullptr);
  }

  void SetUp() override {
    thread_monitor = std::make_unique<ThreadMonitor>(cct.get());
  }

  void TearDown() override {
    thread_monitor.reset();
  }
};

TEST_F(ThreadMonitorTest, StartAndStopMonitoring) {
  thread_monitor->start_monitoring();
  // A second start must be a no-op while the worker is running.
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
  // Stopping an already stopped monitor must also be a no-op.
  thread_monitor->stop_monitoring();
}

TEST_F(ThreadMonitorTest, RestartMonitoring) {
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
}

TEST_F(ThreadMonitorTest, DestroyWhileMonitoring) {
  // The destructor must stop and join a worker that is still running.
  thread_monitor->start_monitoring();
  thread_monitor.reset();
}

TEST_F(ThreadMonitorTest, UpdatesCountersOfRegisteredModule) {
  using namespace std::chrono_literals;

  auto mod = std::make_shared<PyModule>("test_module");
  mod->perf_counter_build(cct.get());
  ASSERT_EQ(mod->perfcounter->get(PyModule::l_pym_mem_rss_current), 0u);

  thread_monitor->register_thread(gettid(), 0, "test_module", mod);
  thread_monitor->start_monitoring();
  // The worker samples right after it starts; the deadline only bounds failure.
  const auto deadline = std::chrono::steady_clock::now() + 30s;
  while (mod->perfcounter->get(PyModule::l_pym_mem_rss_current) == 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(1ms);
  }
  EXPECT_GT(mod->perfcounter->get(PyModule::l_pym_mem_rss_current), 0u);

  thread_monitor->stop_monitoring();
  cct->get_perfcounters_collection()->remove(mod->perfcounter.get());
}
