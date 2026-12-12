// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "TestMgr.h"
#include "mgr/ThreadMonitor.h"

TEST_F(ThreadMonitorTestHelper, BasicCreation) {
  ASSERT_NE(thread_monitor, nullptr);
  ASSERT_NE(cct, nullptr);
}

TEST_F(ThreadMonitorTestHelper, StartAndStopMonitoring) {
  thread_monitor->start_monitoring();
  // A second start must be a no-op while the worker is running.
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
  // Stopping an already stopped monitor must also be a no-op.
  thread_monitor->stop_monitoring();
}

TEST_F(ThreadMonitorTestHelper, RestartMonitoring) {
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
  thread_monitor->start_monitoring();
  thread_monitor->stop_monitoring();
}

TEST_F(ThreadMonitorTestHelper, DestroyWhileMonitoring) {
  // The destructor must stop and join a worker that is still running.
  thread_monitor->start_monitoring();
  thread_monitor.reset();
}
