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

#include "tso/TsoDaemonMetrics.h"

#include <chrono>
#include <sstream>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"

#define dout_context cct_
#define dout_subsys ceph_subsys_ceph_tso
#undef dout_prefix
#define dout_prefix *_dout << "ceph-tso metrics: "

namespace {

enum {
  l_tso_first = 940000,
  l_tso_ts_allocated,
  l_tso_read_ts_allocated,
  l_tso_seq_allocated,
  l_tso_udp_packets,
  l_tso_udp_batches,
  l_tso_not_active_replies,
  l_tso_ts_window_extensions,
  l_tso_seq_window_extensions,
  l_tso_beacons_sent,
  l_tso_beacons_failed,
  l_tso_beacon_failures_in_row,
  l_tso_beacon_ok_age_ms,
  l_tso_beacon_rtt,
  l_tso_beacon_rtt_last,
  l_tso_became_active,
  l_tso_left_active,
  l_tso_active,
  l_tso_epoch,
  l_tso_known_epoch,
  l_tso_lease_remaining_ms,
  l_tso_ts_window_remaining_ms,
  l_tso_seq_window_remaining,
  l_tso_auth_required,
  l_tso_auth_key_id,
  l_tso_auth_requests,
  l_tso_auth_bad_tag,
  l_tso_auth_unknown_key,
  l_tso_auth_v1_refused,
  l_tso_auth_v2_refused,
  l_tso_keepalives_sent,
  l_tso_keepalives_failed,
  l_tso_keepalive_rtt,
  l_tso_lease_yes,
  l_tso_lease_yes_needed,
  l_tso_lease_monmap_epoch,
  l_tso_qwait_ms,
  l_tso_quarantine_remaining_ms,
  l_tso_last,
};

} // anonymous namespace

TsoDaemonMetrics::TsoDaemonMetrics(CephContext* cct, librados::Rados* rados,
                                   rados::tso::Server* server)
    : cct_(cct), rados_(rados), server_(server) {}

TsoDaemonMetrics::~TsoDaemonMetrics() {
  stop();
}

void TsoDaemonMetrics::start() {
  started_ = std::chrono::steady_clock::now();
  PerfCountersBuilder b(cct_, "tso", l_tso_first, l_tso_last);
  b.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_tso_ts_allocated, "ts_allocated",
                    "Timestamps handed out (each of a batch counts)");
  b.add_u64_counter(l_tso_read_ts_allocated, "read_ts_allocated",
                    "Read timestamps handed out (callers served)");
  b.add_u64_counter(l_tso_seq_allocated, "seq_allocated",
                    "Sequence numbers handed out (each of a batch counts)");
  b.add_u64_counter(l_tso_udp_packets, "udp_packets", "UDP requests received");
  b.add_u64_counter(l_tso_udp_batches, "udp_batches",
                    "UDP receive batches (recvmmsg calls that returned requests)");
  b.add_u64_counter(l_tso_not_active_replies, "not_active_replies",
                    "Requests refused or redirected because this member was not "
                    "serving an epoch with a valid lease");
  b.add_u64_counter(l_tso_ts_window_extensions, "ts_window_extensions",
                    "Timestamp window extensions granted by the monitor");
  b.add_u64_counter(l_tso_seq_window_extensions, "seq_window_extensions",
                    "Sequence window extensions granted by the monitor");
  b.add_u64_counter(l_tso_beacons_sent, "beacons_sent", "Beacons sent to the monitor");
  b.add_u64_counter(l_tso_beacons_failed, "beacons_failed",
                    "Beacons the monitor did not answer or refused");
  b.add_u64(l_tso_beacon_failures_in_row, "beacon_failures_in_row",
            "Beacons failed in a row since the monitor last answered one");
  b.add_u64(l_tso_beacon_ok_age_ms, "beacon_ok_age_ms",
            "Milliseconds since the monitor last answered a beacon (since the "
            "daemon started, if never); above the lease TTL the daemon holds no lease");
  b.add_time_avg(l_tso_beacon_rtt, "beacon_rtt", "Round trip of answered beacons");
  b.add_time(l_tso_beacon_rtt_last, "beacon_rtt_last",
             "Round trip of the last answered beacon");
  b.add_u64_counter(l_tso_became_active, "became_active",
                    "Epochs this member was granted and began to serve");
  b.add_u64_counter(l_tso_left_active, "left_active",
                    "Epochs this member stopped serving (demoted, drained, shut down)");
  b.add_u64(l_tso_active, "active",
            "1 while this member serves an epoch with a valid lease, else 0");
  b.add_u64(l_tso_epoch, "epoch", "Epoch this member serves (0 if none)");
  b.add_u64(l_tso_known_epoch, "known_epoch", "Latest epoch of the domain this member knows");
  b.add_u64(l_tso_lease_remaining_ms, "lease_remaining_ms",
            "Milliseconds left of this member's lease (0 if not active)");
  b.add_u64(l_tso_ts_window_remaining_ms, "ts_window_remaining_ms",
            "Milliseconds of timestamps left in the current window (0 if not active)");
  b.add_u64(l_tso_seq_window_remaining, "seq_window_remaining",
            "Sequence numbers left in the current window (0 if not active)");
  b.add_u64(l_tso_auth_required, "auth_required",
            "1 if the domain requires authenticated (version 2) requests, else 0");
  b.add_u64(l_tso_auth_key_id, "auth_key_id", "Id of the domain's current key (0: none)");
  b.add_u64_counter(l_tso_auth_requests, "auth_requests",
                    "Authenticated (version 2) requests with a valid tag");
  b.add_u64_counter(l_tso_auth_bad_tag, "auth_bad_tag",
                    "Version 2 requests dropped for a wrong tag (UDP: no answer; "
                    "TCP: connection closed)");
  b.add_u64_counter(l_tso_auth_unknown_key, "auth_unknown_key",
                    "Version 2 requests under a key id this daemon does not have "
                    "(answered: fetch a new key)");
  b.add_u64_counter(l_tso_auth_v1_refused, "auth_v1_refused",
                    "Unauthenticated (version 1) requests refused because the domain "
                    "requires authentication");
  b.add_u64_counter(l_tso_auth_v2_refused, "auth_v2_refused",
                    "Version 2 requests refused because the domain does not require "
                    "authentication");
  b.add_u64_counter(l_tso_keepalives_sent, "keepalives_sent",
                    "Lease keepalives sent (one per monitor per round, while active)");
  b.add_u64_counter(l_tso_keepalives_failed, "keepalives_failed",
                    "Lease keepalives that got no answer or an error");
  b.add_time_avg(l_tso_keepalive_rtt, "keepalive_rtt", "Round trip of answered keepalives");
  b.add_u64(l_tso_lease_yes, "lease_yes",
            "Monitors whose YES this member holds for its epoch and monmap");
  b.add_u64(l_tso_lease_yes_needed, "lease_yes_needed",
            "YESes needed for the lease (a majority of the monmap)");
  b.add_u64(l_tso_lease_monmap_epoch, "lease_monmap_epoch",
            "Monmap epoch the lease is counted against");
  b.add_u64(l_tso_qwait_ms, "qwait_ms", "Quarantine of this member's epoch");
  b.add_u64(l_tso_quarantine_remaining_ms, "quarantine_remaining_ms",
            "What is left of the quarantine before this member may serve");
  logger_ = b.create_perf_counters();
  cct_->get_perfcounters_collection()->add(logger_);

  // Into the mgr's service map. This only records the registration in the
  // client: the MgrClient sends it whenever it has a mgr session, and when
  // there is no mgr nothing waits for one.
  const auto st = server_->stats();
  // "id" is what cephadm names the daemon after ('tso.' + id): the cephx id
  // without a leading "tso." (client.tso.x.host1 -> x.host1, client.admin ->
  // admin). The member id may differ from it (tso_member_id).
  std::string id(cct_->_conf->name.get_id());
  if (id.rfind("tso.", 0) == 0) {
    id.erase(0, 4);
  }
  std::map<std::string, std::string> metadata = {
    {"id", id},
    {"entity", cct_->_conf->name.to_str()},
    {"domain", server_->domain()},
    {"member_id", server_->member_id()},
    {"addr", st.advertise_addr},
  };
  int r = rados_->service_daemon_register("tso", std::to_string(rados_->get_instance_id()),
                                          metadata);
  if (r < 0) {
    derr << "service_daemon_register failed: " << cpp_strerror(r)
         << " (the daemon runs on, but does not show in the service map)" << dendl;
  } else {
    service_registered_ = true;
  }
  publish();
  thread_ = std::thread([this]() { run(); });
}

void TsoDaemonMetrics::stop() {
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (stopping_) {
      return;
    }
    stopping_ = true;
  }
  cv_.notify_all();
  if (thread_.joinable()) {
    thread_.join();
  }
  if (logger_) {
    publish();
    cct_->get_perfcounters_collection()->remove(logger_);
    delete logger_;
    logger_ = nullptr;
  }
}

void TsoDaemonMetrics::run() {
  std::unique_lock<std::mutex> lk(mu_);
  while (!cv_.wait_for(lk, std::chrono::seconds(1), [this]() { return stopping_; })) {
    lk.unlock();
    publish();
    lk.lock();
  }
}

void TsoDaemonMetrics::publish() {
  const auto st = server_->stats();
  logger_->set(l_tso_ts_allocated, st.tso_served);
  logger_->set(l_tso_read_ts_allocated, st.read_ts_served);
  logger_->set(l_tso_seq_allocated, st.seq_served);
  logger_->set(l_tso_udp_packets, st.udp_packets);
  logger_->set(l_tso_udp_batches, st.udp_batches);
  logger_->set(l_tso_not_active_replies, st.not_active_replies);
  logger_->set(l_tso_ts_window_extensions, st.ts_window_extensions);
  logger_->set(l_tso_seq_window_extensions, st.seq_window_extensions);
  logger_->set(l_tso_beacons_sent, st.beacons_sent);
  logger_->set(l_tso_beacons_failed, st.beacons_failed);
  logger_->set(l_tso_beacon_failures_in_row, st.beacon_failures_in_row);
  logger_->set(l_tso_became_active, st.became_active);
  logger_->set(l_tso_left_active, st.left_active);

  logger_->set(l_tso_beacon_ok_age_ms,
               st.beacon_ever_ok ? st.last_beacon_ok_age_ms
                                 : static_cast<uint64_t>(
                                       std::chrono::duration_cast<std::chrono::milliseconds>(
                                           std::chrono::steady_clock::now() - started_).count()));

  // An average keeps a sum and a count; tinc() adds one sample. Add the
  // beacons answered since the last call as that many samples whose sum is
  // exact. (The two are read separately, so the sum may include a beacon the
  // count does not have yet; it is then folded in one second late.)
  const uint64_t answered = st.beacons_answered;
  if (answered > rtt_count_ && st.beacon_rtt_sum_us >= rtt_sum_us_) {
    const uint64_t n = answered - rtt_count_;
    const uint64_t sum = st.beacon_rtt_sum_us - rtt_sum_us_;
    for (uint64_t i = 0; i < n; ++i) {
      const uint64_t us = sum / n + (i == 0 ? sum % n : 0);
      logger_->tinc(l_tso_beacon_rtt, ceph::make_timespan(us / 1e6));
    }
    rtt_count_ = answered;
    rtt_sum_us_ = st.beacon_rtt_sum_us;
  }
  logger_->tset(l_tso_beacon_rtt_last, ceph::make_timespan(st.beacon_rtt_last_us / 1e6));

  logger_->set(l_tso_active, st.is_active_leader ? 1 : 0);
  logger_->set(l_tso_epoch, st.active_epoch);
  logger_->set(l_tso_known_epoch, st.known_epoch);
  logger_->set(l_tso_lease_remaining_ms, st.lease_remaining_ms);
  logger_->set(l_tso_ts_window_remaining_ms, st.ts_window_remaining_ms);
  logger_->set(l_tso_seq_window_remaining, st.seq_window_remaining);
  logger_->set(l_tso_auth_required, st.auth_required ? 1 : 0);
  logger_->set(l_tso_auth_key_id, st.auth_key_id);
  logger_->set(l_tso_auth_requests, st.auth_requests);
  logger_->set(l_tso_auth_bad_tag, st.auth_bad_tag);
  logger_->set(l_tso_auth_unknown_key, st.auth_unknown_key);
  logger_->set(l_tso_auth_v1_refused, st.auth_v1_refused);
  logger_->set(l_tso_auth_v2_refused, st.auth_v2_refused);
  logger_->set(l_tso_keepalives_sent, st.keepalives_sent);
  logger_->set(l_tso_keepalives_failed, st.keepalives_failed);
  logger_->set(l_tso_lease_yes, st.lease_yes);
  logger_->set(l_tso_lease_yes_needed, st.lease_yes_needed);
  logger_->set(l_tso_lease_monmap_epoch, st.lease_monmap_epoch);
  logger_->set(l_tso_qwait_ms, st.qwait_ms);
  logger_->set(l_tso_quarantine_remaining_ms, st.quarantine_remaining_ms);
  if (st.keepalives_answered > ka_rtt_count_ && st.keepalive_rtt_sum_us >= ka_rtt_sum_us_) {
    const uint64_t n = st.keepalives_answered - ka_rtt_count_;
    const uint64_t sum = st.keepalive_rtt_sum_us - ka_rtt_sum_us_;
    for (uint64_t i = 0; i < n; ++i) {
      const uint64_t us = sum / n + (i == 0 ? sum % n : 0);
      logger_->tinc(l_tso_keepalive_rtt, ceph::make_timespan(us / 1e6));
    }
    ka_rtt_count_ = st.keepalives_answered;
    ka_rtt_sum_us_ = st.keepalive_rtt_sum_us;
  }

  update_service_status(st);
  log_beacon_errors(st);
}

namespace {

std::string beacon_error_text(const rados::tso::ServerStats& st) {
  std::ostringstream ss;
  ss << cpp_strerror(st.last_beacon_error);
  if (!st.last_beacon_error_str.empty()) {
    ss << ": " << st.last_beacon_error_str;
  }
  return ss.str();
}

std::string last_ok_text(const rados::tso::ServerStats& st) {
  if (!st.beacon_ever_ok) {
    return "the monitor has never answered a beacon of this daemon";
  }
  return "last answered beacon " + std::to_string(st.last_beacon_ok_age_ms / 1000) + "s ago";
}

// A beacon that has waited longer than the lease TTL the daemon holds: the
// lease it would renew has run out. The daemon sets no monitor command
// timeout, so a beacon sent while the monitors have no quorum waits for them.
bool beacon_waiting(const rados::tso::ServerStats& st) {
  return st.lease_ttl_ms > 0 && st.beacon_in_flight_ms > st.lease_ttl_ms;
}

} // anonymous namespace

// A daemon whose beacons fail cannot serve and cannot take over: say why, at
// once and whenever the error changes, then once a minute while it lasts,
// and once when the monitor answers again. Beacons run every heartbeat, so a
// line per beacon would flood the log.
void TsoDaemonMetrics::log_beacon_errors(const rados::tso::ServerStats& st) {
  const auto now = std::chrono::steady_clock::now();
  if (beacon_waiting(st)) {
    if (!beacon_waiting_) {
      derr << "beacon to the monitor unanswered for " << st.beacon_in_flight_ms / 1000
           << "s, longer than the lease TTL (" << st.lease_ttl_ms << " ms); "
           << last_ok_text(st) << "; this daemon serves nothing until the monitor answers"
           << dendl;
      beacon_waiting_ = true;
      waited_answered_ = st.beacons_answered;
      waited_failed_ = st.beacons_failed;
    }
  } else if (beacon_waiting_) {
    ldout(cct_, 0) << "the beacon that waited for the monitor "
                   << (st.beacons_answered > waited_answered_ ? "was answered"
                       : st.beacons_failed > waited_failed_ ? "failed" : "is over")
                   << dendl;
    beacon_waiting_ = false;
  }
  const uint64_t new_failures = st.beacons_failed - logged_failed_;
  logged_failed_ = st.beacons_failed;
  if (st.beacon_failures_in_row > 0) {
    if (!beacon_failing_ || st.last_beacon_error != logged_error_) {
      derr << "beacon to the monitor failed: " << beacon_error_text(st)
           << " (domain " << server_->domain() << ", member " << server_->member_id()
           << "; " << last_ok_text(st) << "); this daemon cannot serve or take over"
           << " until the monitor accepts its beacons" << dendl;
      last_error_log_ = now;
    } else if (now - last_error_log_ >= std::chrono::seconds(60)) {
      derr << "beacons to the monitor still failing: " << st.beacon_failures_in_row
           << " in a row, last " << beacon_error_text(st) << " (" << last_ok_text(st)
           << ")" << dendl;
      last_error_log_ = now;
    }
    beacon_failing_ = true;
    logged_error_ = st.last_beacon_error;
  } else if (beacon_failing_ || new_failures > 0) {
    // also failures that came and went between two looks
    ldout(cct_, 0) << "beacons answered by the monitor again after "
                   << (beacon_failing_ ? "failing" : std::to_string(new_failures) + " failed")
                   << "; last error " << beacon_error_text(st) << dendl;
    beacon_failing_ = false;
    logged_error_ = 0;
  }
}

void TsoDaemonMetrics::dump_beacon_status(const rados::tso::ServerStats& st,
                                          ceph::Formatter* f) {
  // "never_answered": no beacon of this daemon has been answered yet (wrong
  // key, refused as a duplicate, no monitor); "waiting": the beacon in flight
  // has waited longer than the lease TTL (no monitor quorum); "failing": the
  // last one was refused or failed; "ok": the last one was answered.
  const char* state = !st.beacon_ever_ok ? "never_answered"
                      : beacon_waiting(st) ? "waiting"
                      : st.beacon_failures_in_row > 0 ? "failing" : "ok";
  f->dump_string("beacon_state", state);
  f->dump_unsigned("beacons_sent", st.beacons_sent);
  f->dump_unsigned("beacons_failed", st.beacons_failed);
  f->dump_unsigned("beacon_failures_in_row", st.beacon_failures_in_row);
  f->dump_unsigned("beacon_in_flight_ms", st.beacon_in_flight_ms);
  f->dump_unsigned("lease_ttl_ms", st.lease_ttl_ms);
  if (st.beacon_ever_ok) {
    f->dump_unsigned("last_beacon_ok_age_ms", st.last_beacon_ok_age_ms);
  } else {
    f->dump_null("last_beacon_ok_age_ms");
  }
  f->open_object_section("last_beacon_error");
  if (st.last_beacon_error != 0) {
    f->dump_int("errno", -st.last_beacon_error);
    f->dump_string("error", cpp_strerror(st.last_beacon_error));
    f->dump_string("status", st.last_beacon_error_str);
    f->dump_unsigned("age_ms", st.last_beacon_error_age_ms);
  }
  f->close_section();
  // the majority lease
  f->dump_bool("step_down", st.step_down);
  f->dump_unsigned("lease_monmap_epoch", st.lease_monmap_epoch);
  f->dump_unsigned("lease_yes", st.lease_yes);
  f->dump_unsigned("lease_yes_needed", st.lease_yes_needed);
  f->dump_unsigned("lease_remaining_ms", st.lease_remaining_ms);
  f->open_object_section("lease_yes_age_ms");
  for (const auto& [mon, age] : st.lease_yes_age_ms) {
    f->dump_int(mon.c_str(), age);
  }
  f->close_section();
  f->dump_unsigned("qwait_ms", st.qwait_ms);
  f->dump_unsigned("quarantine_remaining_ms", st.quarantine_remaining_ms);
  f->dump_bool("quarantine_done", st.quarantine_done);
  f->dump_unsigned("keepalives_sent", st.keepalives_sent);
  f->dump_unsigned("keepalives_failed", st.keepalives_failed);
  f->dump_unsigned("keepalives_answered", st.keepalives_answered);
  f->dump_unsigned("keepalive_rtt_last_us", st.keepalive_rtt_last_us);
  f->dump_unsigned("keepalive_rtt_avg_us",
                   st.keepalives_answered ? st.keepalive_rtt_sum_us / st.keepalives_answered : 0);
}

void TsoDaemonMetrics::update_service_status(const rados::tso::ServerStats& st) {
  if (!service_registered_) {
    return;
  }
  std::map<std::string, std::string> status = {
    {"domain", server_->domain()},
    {"member_id", server_->member_id()},
    {"addr", st.advertise_addr},
    {"state", st.is_active_leader ? "active" : "standby"},
    {"epoch", std::to_string(st.is_active_leader ? st.active_epoch : st.known_epoch)},
  };
  if (status == last_status_) {
    return;
  }
  int r = rados_->service_daemon_update_status(std::map<std::string, std::string>(status));
  if (r < 0) {
    ldout(cct_, 1) << "service_daemon_update_status failed: " << cpp_strerror(r) << dendl;
    return;
  }
  last_status_ = std::move(status);
}
