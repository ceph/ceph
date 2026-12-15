// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_TSO_DAEMON_METRICS_H
#define CEPH_TSO_DAEMON_METRICS_H

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <thread>

#include "rados/librados.hpp"
#include "rados/librados_tso.hpp"

class CephContext;
namespace ceph { class Formatter; }
class PerfCounters;

/*
 * What ceph-tso shows of itself to the cluster: the "tso" perf counters
 * (`perf dump` on its admin socket, and the mgr's daemon counters) and its
 * entry in the mgr's service map (`ceph -s`, `ceph service dump`).
 *
 * The rados::tso::Server keeps its numbers in its own atomics, most of them
 * per batch or per thread; a thread of this class copies them into the
 * PerfCounters once a second, so that no allocation pays for a perf counter.
 * The service map status is sent only when the member's state changes.
 */
class TsoDaemonMetrics {
 public:
  TsoDaemonMetrics(CephContext* cct, librados::Rados* rados,
                   rados::tso::Server* server);
  ~TsoDaemonMetrics();

  void start();
  void stop();

  // The beacon part of the admin socket's `tso status`.
  static void dump_beacon_status(const rados::tso::ServerStats& st, ceph::Formatter* f);

 private:
  void publish();
  void update_service_status(const rados::tso::ServerStats& st);
  void log_beacon_errors(const rados::tso::ServerStats& st);
  void run();

  CephContext* cct_;
  librados::Rados* rados_;
  rados::tso::Server* server_;
  PerfCounters* logger_ = nullptr;
  bool service_registered_ = false;
  std::map<std::string, std::string> last_status_;
  uint64_t rtt_count_ = 0;   // answered beacons already folded into beacon_rtt
  uint64_t rtt_sum_us_ = 0;
  uint64_t ka_rtt_count_ = 0;
  uint64_t ka_rtt_sum_us_ = 0;
  // beacon error logging
  bool beacon_failing_ = false;
  int logged_error_ = 0;
  uint64_t logged_failed_ = 0;  // beacons_failed when last looked at
  std::chrono::steady_clock::time_point last_error_log_;
  bool beacon_waiting_ = false;
  uint64_t waited_answered_ = 0;
  uint64_t waited_failed_ = 0;
  std::chrono::steady_clock::time_point started_;

  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread thread_;
};

#endif
