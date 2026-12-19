// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"
#include "global/global_context.h"
#include "mgr/ThreadMonitor.h"

struct TestThreadMonitor : public ThreadMonitor {
  explicit TestThreadMonitor(CephContext *cct) : ThreadMonitor(cct) {}
  using ThreadMonitor::monitor_thread;
  using ThreadMonitor::m_clock_ticks_per_sec;
  using ThreadMonitor::m_page_size;
};

TEST(ThreadMonitor, StartStop)
{
  g_ceph_context->_conf.set_val_or_die("mgr_module_monitor_interval", "1");
  TestThreadMonitor m(g_ceph_context);
  m.start_monitoring();
  ASSERT_TRUE(m.monitor_thread);
  EXPECT_TRUE(m.monitor_thread->joinable());
  m.stop_monitoring();
  EXPECT_FALSE(m.monitor_thread->joinable());
}

TEST(ThreadMonitor, ZeroIntervalDoesNotStartThread)
{
  g_ceph_context->_conf.set_val_or_die("mgr_module_monitor_interval", "0");
  TestThreadMonitor m(g_ceph_context);
  g_ceph_context->_conf.set_val_or_die("mgr_module_monitor_interval", "1");
  m.start_monitoring();
  EXPECT_FALSE(m.monitor_thread);
}

TEST(ThreadMonitor, SysconfFailureDoesNotStartThread)
{
  for (int i = 0; i < 2; ++i) {
    TestThreadMonitor m(g_ceph_context);
    (i ? m.m_page_size : m.m_clock_ticks_per_sec) = -1;
    m.start_monitoring();
    EXPECT_FALSE(m.monitor_thread);
    // a joinable monitor_thread left here used to std::terminate() in ~ThreadMonitor
  }
}
