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

#include "rados/librados_tso.hpp"
#include "tso/protocol.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <limits>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace rados::tso {

using namespace detail;

namespace {

// Wait-free fetch_add fast-path upper batch bound. Any batch <= kFastFetchAddMaxBatch
// uses wait-free fetch_add when strictly more than (n_threads + 2) * kFastFetchAddMaxBatch
// headroom remains below upper, mathematically guaranteeing next_ts_ / next_seq_ can
// NEVER overshoot upper_ts_ / seq_upper_. Larger batches or tail allocations use bounded CAS.
constexpr uint64_t kFastFetchAddMaxBatch = 8192ULL;

// TCP server DoS limits
constexpr size_t kMaxTcpConns = 4096;
constexpr size_t kMaxTcpInBuf = 256 * 1024;
constexpr size_t kMaxTcpOutBuf = 1024 * 1024;
constexpr uint64_t kTcpIdleTimeoutMs = 60000;

std::string default_member_id() {
  char hbuf[128] = {};
  if (::gethostname(hbuf, sizeof(hbuf) - 1) != 0) {
    std::strncpy(hbuf, "tso", sizeof(hbuf) - 1);
  }
  return std::string(hbuf) + "-" + std::to_string(::getpid());
}

} // anonymous namespace

struct Server::Impl {
  Impl(MonChannel mon, ServerConfig cfg)
      : mon_(mon), cfg_(std::move(cfg)) {
    if (cfg_.domain.empty()) {
      cfg_.domain = "default";
    }
    if (cfg_.member_id.empty()) {
      cfg_.member_id = default_member_id();
    }
    if (cfg_.bind_addr.empty()) {
      cfg_.bind_addr = "0.0.0.0:9280";
    }
    if (cfg_.lease_ttl_ms < 500) cfg_.lease_ttl_ms = 500;
    if (cfg_.window_ms < 1000) cfg_.window_ms = 1000;
    if (cfg_.seq_window < 1000) cfg_.seq_window = 1000;
    if (cfg_.seq_window > 1000000000000ULL) cfg_.seq_window = 1000000000000ULL;
    if (cfg_.udp_threads == 0) cfg_.udp_threads = 1;
    if (cfg_.udp_threads > 32) cfg_.udp_threads = 32;

    active_window_ms_.store(cfg_.window_ms, std::memory_order_relaxed);
    active_seq_window_.store(cfg_.seq_window, std::memory_order_relaxed);
    fast_headroom_ = static_cast<uint64_t>(cfg_.udp_threads + 2) * kFastFetchAddMaxBatch;

    uint64_t raw = mon_.instance_id() ^
                   (now_mono_ns() << 17) ^
                   (static_cast<uint64_t>(::getpid()) * 0x9E3779B97F4A7C15ULL);
    // Strictly positive 62-bit integer for MON CephInt (int64_t) compatibility
    instance_id_ = (raw & 0x3FFFFFFFFFFFFFFFULL) | 1ULL;

    if (cfg_.heartbeat_ms == 0 || cfg_.heartbeat_ms > cfg_.lease_ttl_ms / 2) {
      cfg_.heartbeat_ms = std::max<uint64_t>(100, std::min<uint64_t>(500, cfg_.lease_ttl_ms / 4));
    }
    held_lease_ttl_ms_.store(cfg_.lease_ttl_ms, std::memory_order_relaxed);
  }

  ~Impl() {
    stop();
  }

  int start() {
    if (running_.exchange(true)) {
      return 0;
    }
    stopping_.store(false, std::memory_order_release);

    if (::pipe(wake_pipe_) != 0) {
      running_.store(false);
      return -errno;
    }
    set_nonblock(wake_pipe_[0]);
    set_nonblock(wake_pipe_[1]);

    if (::pipe(udp_wake_pipe_) != 0) {
      close_pipes();
      running_.store(false);
      return -errno;
    }
    set_nonblock(udp_wake_pipe_[0]);
    set_nonblock(udp_wake_pipe_[1]);

    int r = setup_listeners();
    if (r < 0) {
      close_pipes();
      running_.store(false);
      return r;
    }

    tcp_thread_ = std::thread([this]() { tcp_io_loop(); });
    udp_threads_.reserve(udp_fds_.size());
    for (size_t i = 0; i < udp_fds_.size(); ++i) {
      const int ufd = udp_fds_[i];
      udp_threads_.emplace_back([this, ufd, i]() { udp_io_loop(ufd, i); });
    }

    // Synchronous initial beacon so election settles immediately on start()
    send_mon_beacon("heartbeat");

    beacon_thread_ = std::thread([this]() { beacon_loop(); });
    return 0;
  }

  void stop() {
    if (!running_.exchange(false)) {
      return;
    }
    // Fence serving IMMEDIATELY before sending graceful YIELD to MON
    stopping_.store(true, std::memory_order_release);
    lease_deadline_ms_.store(0, std::memory_order_release);
    const uint64_t prev_ep = active_epoch_.exchange(0, std::memory_order_acq_rel);
    if (prev_ep > 0) {
      yield_epoch_.store(prev_ep, std::memory_order_release);
      left_active_.fetch_add(1, std::memory_order_relaxed);
    }
    upper_ts_.store(0, std::memory_order_release);
    seq_upper_.store(0, std::memory_order_release);

    wake_beacon();
    wake_io();

    if (beacon_thread_.joinable()) {
      beacon_thread_.join();
    }
    if (tcp_thread_.joinable()) {
      tcp_thread_.join();
    }
    for (auto& t : udp_threads_) {
      if (t.joinable()) {
        t.join();
      }
    }
    udp_threads_.clear();

    if (listen_fd_ >= 0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
    }
    for (int ufd : udp_fds_) {
      if (ufd >= 0) {
        ::close(ufd);
      }
    }
    udp_fds_.clear();
    close_pipes();
  }

  std::string advertise_addr() const {
    std::lock_guard<std::mutex> lk(meta_mu_);
    return advertise_addr_;
  }

  bool is_active_leader() const {
    uint64_t ep = active_epoch_.load(std::memory_order_acquire);
    uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
    return !stopping_.load(std::memory_order_acquire) && ep > 0 && dl > 0 && now_mono_ms() < dl;
  }

  ServerStats stats() const {
    ServerStats s;
    s.active_epoch = active_epoch_.load(std::memory_order_acquire);
    s.known_epoch = known_epoch_.load(std::memory_order_acquire);
    s.is_active_leader = is_active_leader();
    s.next_ts = next_ts_.load(std::memory_order_acquire);
    s.upper_ts = upper_ts_.load(std::memory_order_acquire);
    s.next_seq = next_seq_.load(std::memory_order_acquire);
    s.seq_upper = seq_upper_.load(std::memory_order_acquire);
    s.tso_served = tso_served_.load(std::memory_order_relaxed);
    s.read_ts_served = read_ts_served_.load(std::memory_order_relaxed);
    s.seq_served = seq_served_.load(std::memory_order_relaxed);
    s.udp_batches = udp_batches_.load(std::memory_order_relaxed);
    s.udp_packets = udp_pkts_.load(std::memory_order_relaxed);
    s.udp_threads = static_cast<uint32_t>(udp_fds_.size());
    for (const auto& slot : reply_slots_) {
      s.not_active_replies += slot.not_active.load(std::memory_order_relaxed);
    }
    s.beacons_sent = beacons_sent_.load(std::memory_order_relaxed);
    s.beacons_failed = beacons_failed_.load(std::memory_order_relaxed);
    s.beacon_rtt_sum_us = beacon_rtt_sum_us_.load(std::memory_order_relaxed);
    s.beacon_rtt_last_us = beacon_rtt_last_us_.load(std::memory_order_relaxed);
    const uint64_t stats_now_m = now_mono_ms();
    const uint64_t ok_m = last_beacon_ok_mono_ms_.load(std::memory_order_relaxed);
    s.beacon_ever_ok = ok_m > 0;
    s.last_beacon_ok_age_ms = ok_m > 0 && stats_now_m > ok_m ? stats_now_m - ok_m : 0;
    s.beacon_failures_in_row = beacon_failures_in_row_.load(std::memory_order_relaxed);
    s.beacons_answered = beacons_answered_.load(std::memory_order_relaxed);
    const uint64_t sent_m = beacon_sent_mono_ms_.load(std::memory_order_relaxed);
    s.beacon_in_flight_ms = sent_m > 0 && stats_now_m > sent_m ? stats_now_m - sent_m : 0;
    s.lease_ttl_ms = held_lease_ttl_ms_.load(std::memory_order_relaxed);
    s.ts_window_extensions = ts_window_extensions_.load(std::memory_order_relaxed);
    s.seq_window_extensions = seq_window_extensions_.load(std::memory_order_relaxed);
    s.became_active = became_active_.load(std::memory_order_relaxed);
    s.left_active = left_active_.load(std::memory_order_relaxed);
    if (s.active_epoch > 0) {
      const uint64_t now_m = now_mono_ms();
      const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
      s.lease_remaining_ms = dl > now_m ? dl - now_m : 0;
      const uint64_t cur = std::max(s.next_ts, now_wall_ms() << 18);
      s.ts_window_remaining_ms = s.upper_ts > cur ? (s.upper_ts - cur) >> 18 : 0;
      s.seq_window_remaining = s.seq_upper > s.next_seq ? s.seq_upper - s.next_seq : 0;
    }
    std::lock_guard<std::mutex> lk(meta_mu_);
    s.advertise_addr = advertise_addr_;
    s.known_active_addr = known_active_addr_;
    s.last_beacon_error = last_beacon_error_;
    s.last_beacon_error_str = last_beacon_error_str_;
    if (last_beacon_error_mono_ms_ > 0 && stats_now_m > last_beacon_error_mono_ms_) {
      s.last_beacon_error_age_ms = stats_now_m - last_beacon_error_mono_ms_;
    }
    return s;
  }

  void set_redirect(TsoResponse& resp, std::string& redirect_out) const {
    redirect_out = get_known_active_addr();
    if (redirect_out.size() > kMaxRedirectLen) {
      redirect_out.clear();
    }
    resp.redirect_len = static_cast<uint16_t>(redirect_out.size());
  }

  void maybe_wake_beacon_on_epoch(uint64_t now_m) {
    uint64_t prev_w = last_epoch_wake_ms_.load(std::memory_order_relaxed);
    if (now_m >= prev_w + 200 &&
        last_epoch_wake_ms_.compare_exchange_strong(prev_w, now_m, std::memory_order_acq_rel)) {
      wake_beacon();
    }
  }

  void handle_request(const TsoRequest& req,
                      TsoResponse& resp,
                      std::string& redirect_out,
                      uint64_t now_m_override = 0,
                      uint64_t phys_ts_override = 0) {
    resp = TsoResponse{};
    resp.magic = TSO_MAGIC;
    resp.version = TSO_PROTO_VERSION;
    redirect_out.clear();

    if (req.magic != TSO_MAGIC) {
      resp.status = TSO_ERR_BAD_REQ;
      return;
    }
    if (req.version != TSO_PROTO_VERSION) {
      resp.status = TSO_ERR_UNSUPPORTED_VERSION;
      return;
    }

    const uint64_t ep = active_epoch_.load(std::memory_order_acquire);
    const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
    const uint64_t now_m = now_m_override ? now_m_override : now_mono_ms();

    // Hard server-side epoch fence: if client already observed a strictly newer epoch
    // than this server holds, reject immediately with TSO_NOT_LEADER (and wake beacon).
    if (req.expected_epoch > ep) {
      maybe_wake_beacon_on_epoch(now_m);
      resp.status = TSO_NOT_LEADER;
      resp.epoch = known_epoch_.load(std::memory_order_acquire);
      set_redirect(resp, redirect_out);
      return;
    }

    if (req.op == TSO_OP_PING) {
      resp.epoch = (ep > 0) ? ep : known_epoch_.load(std::memory_order_acquire);
      resp.base_val = next_ts_.load(std::memory_order_acquire);
      resp.upper_val = upper_ts_.load(std::memory_order_acquire);
      if (!stopping_.load(std::memory_order_acquire) && ep > 0 && dl > 0 && now_m < dl) {
        resp.status = TSO_OK;
      } else {
        resp.status = TSO_NOT_LEADER;
        set_redirect(resp, redirect_out);
      }
      return;
    }

    if (stopping_.load(std::memory_order_acquire) || ep == 0) {
      if (req.expected_epoch > known_epoch_.load(std::memory_order_acquire)) {
        maybe_wake_beacon_on_epoch(now_m);
      }
      resp.status = TSO_NOT_LEADER;
      resp.epoch = known_epoch_.load(std::memory_order_acquire);
      set_redirect(resp, redirect_out);
      return;
    }

    if (dl == 0 || now_m >= dl) {
      wake_beacon();
      resp.status = TSO_LEASE_EXPIRED;
      resp.epoch = ep;
      set_redirect(resp, redirect_out);
      return;
    }

    if (req.op == TSO_OP_ALLOC_TS || req.op == TSO_OP_ALLOC_READ_TS) {
      const uint64_t cur_upper = upper_ts_.load(std::memory_order_acquire);
      if (cur_upper == 0) {
        resp.status = TSO_NOT_LEADER;
        resp.epoch = known_epoch_.load(std::memory_order_acquire);
        set_redirect(resp, redirect_out);
        return;
      }
      const uint64_t phys = phys_ts_override ? phys_ts_override : (now_wall_ms() << 18);
      // Refuse a floor that is not plausibly a timestamp of this domain, without
      // extending the window or advancing MON's saved_upper_ts (see
      // min_ts_acceptable()).
      if (!min_ts_acceptable(req.min_ts, cur_upper, phys)) {
        resp.status = TSO_ERR_BAD_REQ;
        resp.epoch = ep;
        resp.upper_val = cur_upper;
        return;
      }

      const uint32_t batch = (req.op == TSO_OP_ALLOC_READ_TS)
                                 ? 1U
                                 : std::max<uint32_t>(1, std::min<uint32_t>(req.batch_size, 65536));
      const uint64_t req_floor = (req.min_ts > 0) ? (req.min_ts + 1) : 0ULL;
      const uint64_t batch_floor = std::max(phys, req_floor);
      uint64_t base = 0;
      uint64_t upper = 0;

      if (try_batch_alloc_tso(batch, batch_floor, ep, base, upper,
                              /*is_read=*/req.op == TSO_OP_ALLOC_READ_TS)) {
        resp.status = TSO_OK;
        resp.epoch = ep;
        resp.base_val = base;
        resp.count = batch;
        resp.upper_val = upper;
        return;
      }

      if (active_epoch_.load(std::memory_order_acquire) != ep ||
          upper_ts_.load(std::memory_order_acquire) == 0) {
        resp.status = TSO_NOT_LEADER;
        resp.epoch = known_epoch_.load(std::memory_order_acquire);
        set_redirect(resp, redirect_out);
        return;
      }

      const uint64_t cur_dl = lease_deadline_ms_.load(std::memory_order_acquire);
      if (cur_dl == 0 || now_mono_ms() >= cur_dl) {
        wake_beacon();
        resp.status = TSO_LEASE_EXPIRED;
        resp.epoch = ep;
        set_redirect(resp, redirect_out);
        return;
      }

      const uint64_t cur_up = upper_ts_.load(std::memory_order_acquire);
      if (cur_up > 0) {
        atomic_fetch_max(need_extend_ts_upper_, cur_up);
      }
      wake_beacon();
      resp.status = TSO_WINDOW_EXHAUSTED;
      resp.epoch = ep;
      resp.upper_val = cur_up;
      return;
    }

    if (req.op == TSO_OP_ALLOC_SEQ) {
      const uint32_t batch = std::max<uint32_t>(1, std::min<uint32_t>(req.batch_size, 65536));
      uint64_t base = 0;
      uint64_t upper = 0;
      if (try_batch_alloc_seq(batch, ep, base, upper)) {
        resp.status = TSO_OK;
        resp.epoch = ep;
        resp.base_val = base;
        resp.count = batch;
        resp.upper_val = upper;
        return;
      }
      if (active_epoch_.load(std::memory_order_acquire) != ep ||
          seq_upper_.load(std::memory_order_acquire) == 0) {
        resp.status = TSO_NOT_LEADER;
        resp.epoch = known_epoch_.load(std::memory_order_acquire);
        set_redirect(resp, redirect_out);
        return;
      }
      const uint64_t cur_dl = lease_deadline_ms_.load(std::memory_order_acquire);
      if (cur_dl == 0 || now_mono_ms() >= cur_dl) {
        wake_beacon();
        resp.status = TSO_LEASE_EXPIRED;
        resp.epoch = ep;
        set_redirect(resp, redirect_out);
        return;
      }
      const uint64_t cur_sup = seq_upper_.load(std::memory_order_acquire);
      if (cur_sup > 0) {
        atomic_fetch_max(need_extend_seq_upper_, cur_sup);
      }
      wake_beacon();
      resp.status = TSO_WINDOW_EXHAUSTED;
      resp.epoch = ep;
      resp.upper_val = cur_sup;
      return;
    }

    resp.status = TSO_ERR_BAD_REQ;
  }

  MonChannel mon_;
  ServerConfig cfg_;
  uint64_t instance_id_ = 1;
  uint64_t fast_headroom_ = 65536ULL;

 private:
  struct ConnState {
    int fd = -1;
    std::string in_buf;
    size_t in_off = 0;
    std::string out_buf;
    size_t out_off = 0;
    uint64_t last_active_ms = 0;
    bool close_after_flush = false;
  };

  void close_pipes() {
    if (wake_pipe_[0] >= 0) { ::close(wake_pipe_[0]); wake_pipe_[0] = -1; }
    if (wake_pipe_[1] >= 0) { ::close(wake_pipe_[1]); wake_pipe_[1] = -1; }
    if (udp_wake_pipe_[0] >= 0) { ::close(udp_wake_pipe_[0]); udp_wake_pipe_[0] = -1; }
    if (udp_wake_pipe_[1] >= 0) { ::close(udp_wake_pipe_[1]); udp_wake_pipe_[1] = -1; }
  }

  void wake_io() {
    char b = 1;
    if (wake_pipe_[1] >= 0) {
      ssize_t ignored = ::write(wake_pipe_[1], &b, 1);
      (void)ignored;
    }
    if (udp_wake_pipe_[1] >= 0) {
      ssize_t ignored = ::write(udp_wake_pipe_[1], &b, 1);
      (void)ignored;
    }
  }

  void wake_beacon() {
    std::lock_guard<std::mutex> lk(beacon_mu_);
    beacon_wake_ = true;
    beacon_cv_.notify_one();
  }

  std::string get_known_active_addr() const {
    std::lock_guard<std::mutex> lk(meta_mu_);
    return known_active_addr_;
  }

  int setup_listeners() {
    std::string host;
    uint16_t port = 0;
    if (!split_host_port(cfg_.bind_addr, host, port)) {
      host = "127.0.0.1";
      port = 0;
    }
    if (host == "*") {
      host = "0.0.0.0";
    }

    struct addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    struct addrinfo* res = nullptr;
    std::string port_str = std::to_string(port);
    int gai = ::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res);
    if (gai != 0 || !res) {
      return -EINVAL;
    }

    int fd = -1;
    struct sockaddr_storage bind_ss {};
    socklen_t bind_len = 0;
    int chosen_family = AF_INET;
    int one = 1;
    int last_err = -EADDRNOTAVAIL;

    for (struct addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
      fd = ::socket(ai->ai_family, SOCK_STREAM, ai->ai_protocol);
      if (fd < 0) {
        last_err = -errno;
        continue;
      }
      ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
      if (ai->ai_family == AF_INET6) {
        int v6only = (host == "::") ? 0 : 1;
        ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only));
      }
      set_nonblock(fd);

      if (::bind(fd, ai->ai_addr, ai->ai_addrlen) != 0) {
        last_err = -errno;
        ::close(fd);
        fd = -1;
        continue;
      }
      if (::listen(fd, 128) != 0) {
        last_err = -errno;
        ::close(fd);
        fd = -1;
        continue;
      }
      chosen_family = ai->ai_family;
      bind_len = sizeof(bind_ss);
      if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&bind_ss), &bind_len) != 0) {
        last_err = -errno;
        ::close(fd);
        fd = -1;
        continue;
      }
      break;
    }
    ::freeaddrinfo(res);

    if (fd < 0) {
      return last_err;
    }

    uint16_t actual_port = port;
    char ip_buf[INET6_ADDRSTRLEN] = {};
    if (bind_ss.ss_family == AF_INET) {
      auto* s4 = reinterpret_cast<struct sockaddr_in*>(&bind_ss);
      actual_port = ntohs(s4->sin_port);
      ::inet_ntop(AF_INET, &s4->sin_addr, ip_buf, sizeof(ip_buf));
    } else if (bind_ss.ss_family == AF_INET6) {
      auto* s6 = reinterpret_cast<struct sockaddr_in6*>(&bind_ss);
      actual_port = ntohs(s6->sin6_port);
      ::inet_ntop(AF_INET6, &s6->sin6_addr, ip_buf, sizeof(ip_buf));
    }

    std::string adv = cfg_.advertise_addr;
    if (adv.empty()) {
      std::string adv_host = ip_buf;
      if (adv_host == "0.0.0.0" || adv_host.empty()) {
        adv_host = "127.0.0.1";
      } else if (adv_host == "::") {
        adv_host = "::1";
      }
      adv = format_host_port(adv_host, actual_port);
    }
    {
      std::lock_guard<std::mutex> lk(meta_mu_);
      advertise_addr_ = adv;
    }
    listen_fd_ = fd;

    // Bind N companion SO_REUSEPORT UDP sockets on the exact same family, address, and port.
    const uint32_t n_udp = std::max<uint32_t>(1, std::min<uint32_t>(32, cfg_.udp_threads));
    udp_fds_.reserve(n_udp);
    for (uint32_t k = 0; k < n_udp; ++k) {
      int ufd = ::socket(chosen_family, SOCK_DGRAM, 0);
      if (ufd < 0) break;
      ::setsockopt(ufd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
      if (n_udp > 1) {
        ::setsockopt(ufd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
      }
#endif
      if (chosen_family == AF_INET6) {
        int v6only = (host == "::") ? 0 : 1;
        ::setsockopt(ufd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only));
      }
      int buf_sz = 4 * 1024 * 1024;
      ::setsockopt(ufd, SOL_SOCKET, SO_RCVBUF, &buf_sz, sizeof(buf_sz));
      ::setsockopt(ufd, SOL_SOCKET, SO_SNDBUF, &buf_sz, sizeof(buf_sz));
      set_nonblock(ufd);
      if (::bind(ufd, reinterpret_cast<struct sockaddr*>(&bind_ss), bind_len) == 0) {
        udp_fds_.push_back(ufd);
      } else {
        ::close(ufd);
        break;
      }
    }

    if (udp_fds_.empty()) {
      ::close(listen_fd_);
      listen_fd_ = -1;
      return -EADDRINUSE;
    }
    fast_headroom_ = static_cast<uint64_t>(udp_fds_.size() + 2) * kFastFetchAddMaxBatch;
    return 0;
  }

  // Whether `min_ts` ("give me a timestamp above this one") is a floor this
  // server honours.
  //
  // A legitimate floor is a timestamp the caller has seen, or one derived from
  // such a timestamp by a few increments (an OSD picks commit_ts = max_ts + 1
  // for Async Commit and 1PC without asking us). It is therefore below, or only
  // just above, the next timestamp to be issued. A floor further ahead is
  // refused: honouring it would move the whole timeline forward by up to a
  // window per request -- for every user of the domain, with no way back, on an
  // unauthenticated wire protocol -- and with it the physical part of the
  // timestamps away from wall-clock time. The allowance is what a single
  // maximal batch request advances the timeline by in any case.
  static constexpr uint64_t kMaxMinTsLead = 65536;

  bool min_ts_acceptable(uint64_t min_ts, uint64_t upper, uint64_t phys) const {
    if (min_ts >= upper) {
      return false; // every timestamp of this domain is below the window's end
    }
    const uint64_t next = std::max(next_ts_.load(std::memory_order_acquire), phys);
    return min_ts < next || (min_ts - next) < kMaxMinTsLead;
  }

  // Wait-free fetch_add fast-path (when strictly within overshoot-free headroom)
  // with bounded CAS fallback near window tail or for large batches > kFastFetchAddMaxBatch.
  // Guarantees next_ts_ NEVER overshoots upper_ts_ and re-checks lease deadline before returning.
  bool try_batch_alloc_tso(uint64_t total_count,
                           uint64_t batch_floor,
                           uint64_t ep,
                           uint64_t& out_base,
                           uint64_t& out_upper,
                           bool is_read = false,
                           uint64_t read_callers = 0) {
    if (total_count == 0) return false;
    const uint64_t upper = upper_ts_.load(std::memory_order_acquire);
    if (upper == 0 || active_epoch_.load(std::memory_order_acquire) != ep) {
      return false;
    }

    const uint64_t half_win = (active_window_ms_.load(std::memory_order_relaxed) / 2) << 18;
    uint64_t cur = next_ts_.load(std::memory_order_relaxed);
    if (total_count <= kFastFetchAddMaxBatch &&
        cur > 0 && cur >= batch_floor && cur <= upper &&
        (upper - cur) >= total_count + fast_headroom_) {
      const uint64_t start = next_ts_.fetch_add(total_count, std::memory_order_acq_rel);
      const uint64_t next_val = start + total_count;
      const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
      if (next_val >= start && next_val <= upper &&
          active_epoch_.load(std::memory_order_acquire) == ep &&
          dl > 0 && now_mono_ms() < dl) {
        if (upper - next_val <= half_win) {
          if (need_extend_ts_upper_.load(std::memory_order_relaxed) < upper) {
            atomic_fetch_max(need_extend_ts_upper_, upper);
            wake_beacon();
          }
        }
        if (is_read) {
          read_ts_served_.fetch_add(read_callers ? read_callers : 1, std::memory_order_relaxed);
        } else {
          tso_served_.fetch_add(total_count, std::memory_order_relaxed);
        }
        out_base = start;
        out_upper = upper;
        return true;
      }
      return false;
    }

    while (true) {
      const uint64_t cur_upper = upper_ts_.load(std::memory_order_acquire);
      if (cur_upper == 0 || active_epoch_.load(std::memory_order_acquire) != ep) {
        return false;
      }
      cur = next_ts_.load(std::memory_order_acquire);
      uint64_t start = std::max(cur, batch_floor);
      if (start == 0) start = 1;
      // Overflow-safe hard RAM fence: NEVER advance next_ts_ past cur_upper!
      if (start > cur_upper || (cur_upper - start) < total_count) {
        return false;
      }
      const uint64_t next_val = start + total_count;
      if (next_ts_.compare_exchange_weak(
              cur, next_val, std::memory_order_acq_rel, std::memory_order_acquire)) {
        const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
        if (active_epoch_.load(std::memory_order_acquire) != ep ||
            dl == 0 || now_mono_ms() >= dl) {
          return false;
        }
        if (cur_upper - next_val <= half_win) {
          if (need_extend_ts_upper_.load(std::memory_order_relaxed) < cur_upper) {
            atomic_fetch_max(need_extend_ts_upper_, cur_upper);
            wake_beacon();
          }
        }
        if (is_read) {
          read_ts_served_.fetch_add(read_callers ? read_callers : 1, std::memory_order_relaxed);
        } else {
          tso_served_.fetch_add(total_count, std::memory_order_relaxed);
        }
        out_base = start;
        out_upper = cur_upper;
        return true;
      }
    }
  }

  // Wait-free fetch_add fast-path + overshoot-proof bounded CAS tail for Corfu/zlog sequences.
  bool try_batch_alloc_seq(uint64_t total_count,
                           uint64_t ep,
                           uint64_t& out_base,
                           uint64_t& out_upper) {
    if (total_count == 0) return false;
    const uint64_t upper = seq_upper_.load(std::memory_order_acquire);
    if (upper == 0 || active_epoch_.load(std::memory_order_acquire) != ep) {
      return false;
    }

    const uint64_t seq_extend_thresh =
        std::max<uint64_t>(256ULL, active_seq_window_.load(std::memory_order_relaxed) / 4);

    uint64_t cur = next_seq_.load(std::memory_order_relaxed);
    if (total_count <= kFastFetchAddMaxBatch &&
        cur <= upper && (upper - cur) >= total_count + fast_headroom_) {
      const uint64_t start = next_seq_.fetch_add(total_count, std::memory_order_acq_rel);
      const uint64_t next_val = start + total_count;
      const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
      if (next_val >= start && next_val <= upper &&
          active_epoch_.load(std::memory_order_acquire) == ep &&
          dl > 0 && now_mono_ms() < dl) {
        if (upper - next_val <= seq_extend_thresh) {
          if (need_extend_seq_upper_.load(std::memory_order_relaxed) < upper) {
            atomic_fetch_max(need_extend_seq_upper_, upper);
            wake_beacon();
          }
        }
        seq_served_.fetch_add(total_count, std::memory_order_relaxed);
        out_base = start;
        out_upper = upper;
        return true;
      }
      return false;
    }

    while (true) {
      const uint64_t cur_upper = seq_upper_.load(std::memory_order_acquire);
      if (cur_upper == 0 || active_epoch_.load(std::memory_order_acquire) != ep) {
        return false;
      }
      cur = next_seq_.load(std::memory_order_acquire);
      if (cur > cur_upper || (cur_upper - cur) < total_count) {
        return false;
      }
      const uint64_t next_val = cur + total_count;
      if (next_seq_.compare_exchange_weak(
              cur, next_val, std::memory_order_acq_rel, std::memory_order_acquire)) {
        const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
        if (active_epoch_.load(std::memory_order_acquire) != ep ||
            dl == 0 || now_mono_ms() >= dl) {
          return false;
        }
        if (cur_upper - next_val <= seq_extend_thresh) {
          if (need_extend_seq_upper_.load(std::memory_order_relaxed) < cur_upper) {
            atomic_fetch_max(need_extend_seq_upper_, cur_upper);
            wake_beacon();
          }
        }
        seq_served_.fetch_add(total_count, std::memory_order_relaxed);
        out_base = cur;
        out_upper = cur_upper;
        return true;
      }
    }
  }

  void send_mon_beacon(const std::string& action) {
    if (!mon_.valid()) return;

    // Sample monotonic clock BEFORE RPC so MON RTT can never inflate lease_deadline_ms_.
    const uint64_t send_start_ms = now_mono_ms();
    uint64_t req_ep = active_epoch_.load(std::memory_order_acquire);
    uint64_t pending_yep = 0;
    if (action == "yield") {
      pending_yep = yield_epoch_.load(std::memory_order_acquire);
      if (pending_yep > req_ep) {
        req_ep = pending_yep;
      }
    }
    std::ostringstream cmd;
    cmd << "{\"prefix\": \"tso beacon\""
        << ", \"domain\": \"" << json_escape(cfg_.domain) << "\""
        << ", \"member_id\": \"" << json_escape(cfg_.member_id) << "\""
        << ", \"addr\": \"" << json_escape(advertise_addr()) << "\""
        << ", \"instance_id\": " << instance_id_
        << ", \"action\": \"" << action << "\""
        << ", \"epoch\": " << req_ep
        << ", \"eligible\": " << (cfg_.eligible ? "true" : "false")
        << ", \"lease_ttl_ms\": " << cfg_.lease_ttl_ms
        << ", \"window_ms\": " << cfg_.window_ms
        << ", \"seq_window\": " << cfg_.seq_window
        << ", \"format\": \"json\"}";

    std::string json;
    beacons_sent_.fetch_add(1, std::memory_order_relaxed);
    const auto rtt_start = std::chrono::steady_clock::now();
    std::string status;
    beacon_sent_mono_ms_.store(now_mono_ms(), std::memory_order_relaxed);
    int r = mon_.mon_command(cmd.str(), json, &status);
    beacon_sent_mono_ms_.store(0, std::memory_order_relaxed);
    if (r < 0) {
      beacons_failed_.fetch_add(1, std::memory_order_relaxed);
      beacon_failures_in_row_.fetch_add(1, std::memory_order_relaxed);
      std::lock_guard<std::mutex> lk(meta_mu_);
      last_beacon_error_ = r;
      last_beacon_error_str_ = std::move(status);
      last_beacon_error_mono_ms_ = now_mono_ms();
    } else {
      beacon_failures_in_row_.store(0, std::memory_order_relaxed);
      last_beacon_ok_mono_ms_.store(now_mono_ms(), std::memory_order_relaxed);
      const uint64_t rtt_us = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - rtt_start).count());
      beacon_rtt_sum_us_.fetch_add(rtt_us, std::memory_order_relaxed);
      beacons_answered_.fetch_add(1, std::memory_order_relaxed);
      beacon_rtt_last_us_.store(rtt_us, std::memory_order_relaxed);
    }
    if (r < 0) {
      if (action == "yield" && !stopping_.load(std::memory_order_acquire) && pending_yep > 0) {
        // Retry yield on next heartbeat rather than degrading drain to full lease_ttl_ms.
        need_yield_.store(true, std::memory_order_release);
      }
      return;
    }
    if (action == "yield") {
      yield_epoch_.compare_exchange_strong(pending_yep, 0, std::memory_order_acq_rel);
      if (stopping_.load(std::memory_order_acquire)) {
        return;
      }
    }

    DomainSnapshot snap;
    if (!parse_domain_json(json, snap)) {
      return;
    }
    apply_snapshot(snap, send_start_ms);
  }

  void apply_snapshot(const DomainSnapshot& snap, uint64_t send_start_ms) {
    if (stopping_.load(std::memory_order_acquire)) {
      return;
    }
    {
      std::lock_guard<std::mutex> lk(meta_mu_);
      known_active_addr_ = snap.active_addr;
    }
    known_epoch_.store(snap.epoch, std::memory_order_release);
    if (snap.window_ms >= 1000) {
      active_window_ms_.store(snap.window_ms, std::memory_order_release);
    }
    if (snap.seq_window >= 1000) {
      active_seq_window_.store(snap.seq_window, std::memory_order_release);
    }

    const uint64_t ttl = snap.lease_ttl_ms > 0 ? snap.lease_ttl_ms : cfg_.lease_ttl_ms;
    held_lease_ttl_ms_.store(ttl, std::memory_order_relaxed);
    const uint64_t margin = std::max<uint64_t>(200, ttl / 5);
    const uint64_t safe_ttl = (ttl > margin) ? (ttl - margin) : (ttl / 2);
    const uint64_t new_deadline = send_start_ms + safe_ttl;

    if (snap.active_id == cfg_.member_id &&
        snap.active_instance_id == instance_id_ &&
        snap.epoch > 0) {
      if (snap.draining || (snap.draining_epoch > 0 && snap.draining_epoch == snap.epoch)) {
        // Two-phase lease-safe admin drain: fence local serving IMMEDIATELY before sending YIELD
        // so the newly elected standby cannot overlap this leader's lease!
        lease_deadline_ms_.store(0, std::memory_order_release);
        if (active_epoch_.exchange(0, std::memory_order_acq_rel) > 0) {
          left_active_.fetch_add(1, std::memory_order_relaxed);
        }
        upper_ts_.store(0, std::memory_order_release);
        seq_upper_.store(0, std::memory_order_release);
        need_extend_ts_upper_.store(0, std::memory_order_release);
        need_extend_seq_upper_.store(0, std::memory_order_release);
        yield_epoch_.store(snap.epoch, std::memory_order_release);
        need_yield_.store(true, std::memory_order_release);
        wake_beacon();
        return;
      }
      const uint64_t cur_ep = active_epoch_.load(std::memory_order_acquire);
      if (snap.epoch > cur_ep) {
        // Brand-new leader epoch grant: fence active_epoch & bounds BEFORE updating counters.
        lease_deadline_ms_.store(0, std::memory_order_release);
        active_epoch_.store(0, std::memory_order_release);
        upper_ts_.store(0, std::memory_order_release);
        seq_upper_.store(0, std::memory_order_release);

        atomic_fetch_max(next_ts_, snap.base_ts);
        atomic_fetch_max(next_seq_, snap.seq_base);

        active_epoch_.store(snap.epoch, std::memory_order_release);
        upper_ts_.store(snap.upper_ts, std::memory_order_release);
        seq_upper_.store(snap.seq_upper, std::memory_order_release);
        lease_deadline_ms_.store(new_deadline, std::memory_order_release);
        need_extend_ts_upper_.store(0, std::memory_order_release);
        need_extend_seq_upper_.store(0, std::memory_order_release);
        if (cur_ep > 0) {
          left_active_.fetch_add(1, std::memory_order_relaxed);
        }
        became_active_.fetch_add(1, std::memory_order_relaxed);
      } else if (snap.epoch == cur_ep) {
        // In-place heartbeat or window extension: NEVER reset next_ts_ / next_seq_.
        // Stale worker wakeups tagged with an older upper bound (< snap.upper_ts /
        // snap.seq_upper) are automatically ignored by beacon_loop().
        if (snap.upper_ts > upper_ts_.load(std::memory_order_acquire)) {
          upper_ts_.store(snap.upper_ts, std::memory_order_release);
          ts_window_extensions_.fetch_add(1, std::memory_order_relaxed);
        }
        if (snap.seq_upper > seq_upper_.load(std::memory_order_acquire)) {
          seq_upper_.store(snap.seq_upper, std::memory_order_release);
          seq_window_extensions_.fetch_add(1, std::memory_order_relaxed);
        }
        lease_deadline_ms_.store(new_deadline, std::memory_order_release);
      }
    } else {
      // Standby or demoted: immediately stop serving.
      lease_deadline_ms_.store(0, std::memory_order_release);
      if (active_epoch_.exchange(0, std::memory_order_acq_rel) > 0) {
        left_active_.fetch_add(1, std::memory_order_relaxed);
      }
      upper_ts_.store(0, std::memory_order_release);
      seq_upper_.store(0, std::memory_order_release);
      need_extend_ts_upper_.store(0, std::memory_order_release);
      need_extend_seq_upper_.store(0, std::memory_order_release);
    }
  }

  void beacon_loop() {
    while (!stopping_.load(std::memory_order_acquire)) {
      {
        std::unique_lock<std::mutex> lk(beacon_mu_);
        beacon_cv_.wait_for(
            lk, std::chrono::milliseconds(cfg_.heartbeat_ms),
            [this]() { return beacon_wake_ || stopping_.load(std::memory_order_acquire); });
        beacon_wake_ = false;
      }
      if (stopping_.load(std::memory_order_acquire)) {
        break;
      }

      std::string action = "heartbeat";
      if (need_yield_.exchange(false, std::memory_order_acq_rel)) {
        action = "yield";
      } else if (active_epoch_.load(std::memory_order_acquire) > 0) {
        const uint64_t upper = upper_ts_.load(std::memory_order_acquire);
        const uint64_t cur = std::max(next_ts_.load(std::memory_order_acquire),
                                      now_wall_ms() << 18);
        const uint64_t half_win = (active_window_ms_.load(std::memory_order_acquire) / 2) << 18;
        const uint64_t s_upper = seq_upper_.load(std::memory_order_acquire);
        const uint64_t s_cur = next_seq_.load(std::memory_order_acquire);
        const uint64_t s_thresh =
            std::max<uint64_t>(256ULL, active_seq_window_.load(std::memory_order_acquire) / 4);
        const bool want_ts =
            (upper > 0 &&
             (need_extend_ts_upper_.load(std::memory_order_acquire) >= upper ||
              cur >= upper || upper - cur <= half_win));
        const bool want_seq =
            (s_upper > 0 &&
             (need_extend_seq_upper_.load(std::memory_order_acquire) >= s_upper ||
              s_cur >= s_upper || s_upper - s_cur <= s_thresh));
        if (want_ts && want_seq) {
          action = "extend";
        } else if (want_ts) {
          action = "extend_ts";
        } else if (want_seq) {
          action = "extend_seq";
        }
      }
      send_mon_beacon(action);
    }

    // Graceful shutdown yield so a live standby takes over immediately.
    send_mon_beacon("yield");
  }

  void tcp_io_loop() {
    std::unordered_map<int, ConnState> conns;
    std::vector<struct pollfd> pfds;
    uint64_t last_idle_sweep_ms = now_mono_ms();

    while (!stopping_.load(std::memory_order_acquire)) {
      pfds.clear();
      pfds.push_back({wake_pipe_[0], POLLIN, 0});
      pfds.push_back({listen_fd_, POLLIN, 0});
      for (const auto& [fd, cs] : conns) {
        short ev = cs.close_after_flush ? 0 : POLLIN;
        if (cs.out_off < cs.out_buf.size()) {
          ev |= POLLOUT;
        }
        pfds.push_back({fd, ev, 0});
      }

      int pr = ::poll(pfds.data(), pfds.size(), 100);
      if (pr < 0) {
        if (errno == EINTR) continue;
        break;
      }

      const uint64_t now_m = now_mono_ms();
      if (pr == 0) {
        if (now_m - last_idle_sweep_ms >= 1000) {
          last_idle_sweep_ms = now_m;
          for (auto it = conns.begin(); it != conns.end();) {
            if (now_m - it->second.last_active_ms >= kTcpIdleTimeoutMs) {
              ::close(it->first);
              it = conns.erase(it);
            } else {
              ++it;
            }
          }
        }
        continue;
      }

      if (pfds[0].revents & POLLIN) {
        char drain[64];
        while (::read(wake_pipe_[0], drain, sizeof(drain)) > 0) {}
        if (stopping_.load(std::memory_order_acquire)) break;
      }

      if (pfds[1].revents & POLLIN) {
        while (true) {
          int cfd = ::accept(listen_fd_, nullptr, nullptr);
          if (cfd < 0) break;
          if (conns.size() >= kMaxTcpConns) {
            ::close(cfd);
            continue;
          }
          set_nonblock(cfd);
          set_nodelay(cfd);
          ConnState cs;
          cs.fd = cfd;
          cs.last_active_ms = now_m;
          conns[cfd] = std::move(cs);
        }
      }

      for (size_t idx = 2; idx < pfds.size(); ++idx) {
        int cfd = pfds[idx].fd;
        short rev = pfds[idx].revents;
        auto it = conns.find(cfd);
        if (it == conns.end()) continue;
        ConnState& cs = it->second;
        bool dead = false;

        if (rev & (POLLERR | POLLHUP | POLLNVAL)) {
          dead = true;
        }

        if (!dead && !cs.close_after_flush && (rev & POLLIN)) {
          char tmp[4096];
          while (true) {
            const size_t pending_in = cs.in_buf.size() - cs.in_off;
            if (pending_in >= kMaxTcpInBuf) {
              dead = true;
              break;
            }
            const size_t max_read = std::min(sizeof(tmp), kMaxTcpInBuf - pending_in);
            ssize_t n = ::recv(cfd, tmp, max_read, 0);
            if (n > 0) {
              cs.in_buf.append(tmp, static_cast<size_t>(n));
              cs.last_active_ms = now_m;
            } else if (n == 0) {
              dead = true;
              break;
            } else {
              if (errno == EAGAIN || errno == EWOULDBLOCK) break;
              if (errno == EINTR) continue;
              dead = true;
              break;
            }
          }

          while (!dead && !cs.close_after_flush &&
                 (cs.in_buf.size() - cs.in_off) >= kTsoReqWireSize) {
            TsoRequest req;
            decode_request(reinterpret_cast<const uint8_t*>(cs.in_buf.data() + cs.in_off), req);
            cs.in_off += kTsoReqWireSize;

            TsoResponse resp;
            std::string redir;
            handle_request(req, resp, redir, now_m);
            if (is_not_active_reply(resp)) {
              count_not_active(kTcpReplySlot, 1);
            }
            uint8_t wire_resp[kTsoRespWireSize];
            encode_response(resp, wire_resp);

            const size_t add_len = kTsoRespWireSize + redir.size();
            if ((cs.out_buf.size() - cs.out_off) + add_len > kMaxTcpOutBuf) {
              dead = true;
              break;
            }
            cs.out_buf.append(reinterpret_cast<const char*>(wire_resp), kTsoRespWireSize);
            if (!redir.empty()) {
              cs.out_buf.append(redir);
            }
            if (resp.status == TSO_ERR_BAD_REQ || resp.status == TSO_ERR_UNSUPPORTED_VERSION) {
              // Close TCP connection after flushing error to prevent stream desync.
              cs.close_after_flush = true;
              break;
            }
          }

          if (cs.in_off == cs.in_buf.size()) {
            cs.in_buf.clear();
            cs.in_off = 0;
          } else if (cs.in_off >= 4096) {
            cs.in_buf.erase(0, cs.in_off);
            cs.in_off = 0;
          }
        }

        if (!dead && cs.out_off < cs.out_buf.size()) {
          while (cs.out_off < cs.out_buf.size()) {
            ssize_t n = ::send(cfd,
                               cs.out_buf.data() + cs.out_off,
                               cs.out_buf.size() - cs.out_off,
                               MSG_NOSIGNAL);
            if (n > 0) {
              cs.out_off += static_cast<size_t>(n);
              cs.last_active_ms = now_m;
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
              break;
            } else if (n < 0 && errno == EINTR) {
              continue;
            } else {
              dead = true;
              break;
            }
          }
          if (cs.out_off == cs.out_buf.size()) {
            cs.out_buf.clear();
            cs.out_off = 0;
            if (cs.close_after_flush) {
              dead = true;
            }
          } else if (cs.out_off >= 4096) {
            cs.out_buf.erase(0, cs.out_off);
            cs.out_off = 0;
          }
        }

        if (dead) {
          ::close(cfd);
          conns.erase(it);
        }
      }

      if (now_m - last_idle_sweep_ms >= 1000) {
        last_idle_sweep_ms = now_m;
        for (auto it = conns.begin(); it != conns.end();) {
          if (now_m - it->second.last_active_ms >= kTcpIdleTimeoutMs) {
            ::close(it->first);
            it = conns.erase(it);
          } else {
            ++it;
          }
        }
      }
    }

    for (auto& [fd, _] : conns) {
      ::close(fd);
    }
  }

  // Dual-stack IPv4/IPv6 SO_REUSEPORT UDP reactor feeding batch-level wait-free
  // std::atomic::fetch_add(sum) (uses recvmmsg/sendmmsg on Linux, portable fallback elsewhere).
  void udp_io_loop(int ufd, size_t slot) {
    constexpr int VLEN = 64;
    alignas(8) uint8_t rx_wire[VLEN][kTsoUdpReqWireSize];
    TsoUdpRequest rx_reqs[VLEN];
    size_t rx_lens[VLEN];
    struct sockaddr_storage rx_addrs[VLEN];
    socklen_t rx_addrlens[VLEN];

    alignas(8) uint8_t tx_wire[VLEN][kTsoUdpRespWireSize + kMaxRedirectLen];
    size_t tx_lens[VLEN];
    int tx_src_idx[VLEN];

#ifdef __linux__
    struct mmsghdr rx_msgs[VLEN];
    struct iovec rx_iovs[VLEN];
    struct mmsghdr tx_msgs[VLEN];
    struct iovec tx_iovs[VLEN];
    std::memset(rx_msgs, 0, sizeof(rx_msgs));
    std::memset(tx_msgs, 0, sizeof(tx_msgs));
    for (int i = 0; i < VLEN; ++i) {
      rx_iovs[i].iov_base = rx_wire[i];
      rx_iovs[i].iov_len = kTsoUdpReqWireSize;
      rx_msgs[i].msg_hdr.msg_iov = &rx_iovs[i];
      rx_msgs[i].msg_hdr.msg_iovlen = 1;
      rx_msgs[i].msg_hdr.msg_name = &rx_addrs[i];
      rx_msgs[i].msg_hdr.msg_namelen = sizeof(rx_addrs[i]);

      tx_iovs[i].iov_base = tx_wire[i];
      tx_iovs[i].iov_len = kTsoUdpRespWireSize;
      tx_msgs[i].msg_hdr.msg_iov = &tx_iovs[i];
      tx_msgs[i].msg_hdr.msg_iovlen = 1;
    }
#endif

    int tso_idx[VLEN];
    uint32_t tso_cnts[VLEN];
    int read_idx[VLEN];
    int seq_idx[VLEN];
    uint32_t seq_cnts[VLEN];
    int other_idx[VLEN];

    struct pollfd pfds[2];
    pfds[0] = {udp_wake_pipe_[0], POLLIN, 0};
    pfds[1] = {ufd, POLLIN, 0};

    std::string redir;

    while (!stopping_.load(std::memory_order_acquire)) {
      pfds[0].revents = 0;
      pfds[1].revents = 0;
      int pr = ::poll(pfds, 2, 100);
      if (pr < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (pr == 0) continue;

      if (pfds[0].revents & POLLIN) {
        // Leave wake byte unread during shutdown so every SO_REUSEPORT thread wakes immediately.
        if (stopping_.load(std::memory_order_acquire)) break;
        char drain[64];
        while (::read(udp_wake_pipe_[0], drain, sizeof(drain)) > 0) {}
      }

      if (pfds[1].revents & POLLIN) {
        while (!stopping_.load(std::memory_order_acquire)) {
          int n = 0;
#ifdef __linux__
          n = ::recvmmsg(ufd, rx_msgs, VLEN, MSG_DONTWAIT, nullptr);
          if (n <= 0) {
            break;
          }
          for (int i = 0; i < n; ++i) {
            rx_lens[i] = rx_msgs[i].msg_len;
            rx_addrlens[i] = rx_msgs[i].msg_hdr.msg_namelen;
          }
#else
          while (n < VLEN) {
            rx_addrlens[n] = sizeof(rx_addrs[n]);
            ssize_t rn = ::recvfrom(ufd, rx_wire[n], kTsoUdpReqWireSize, MSG_DONTWAIT,
                                    reinterpret_cast<struct sockaddr*>(&rx_addrs[n]),
                                    &rx_addrlens[n]);
            if (rn <= 0) break;
            rx_lens[n] = static_cast<size_t>(rn);
            ++n;
          }
          if (n <= 0) {
            break;
          }
#endif

          udp_batches_.fetch_add(1, std::memory_order_relaxed);
          udp_pkts_.fetch_add(static_cast<uint64_t>(n), std::memory_order_relaxed);

          // Sample monotonic & wall clocks ONCE per recvmmsg batch of up to 64 packets.
          const uint64_t batch_now_m = now_mono_ms();
          const uint64_t batch_phys = now_wall_ms() << 18;
          const uint64_t ep = active_epoch_.load(std::memory_order_acquire);
          const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
          const uint64_t batch_upper = upper_ts_.load(std::memory_order_acquire);
          const bool leader_ok = (!stopping_.load(std::memory_order_acquire) &&
                                  ep > 0 && dl > 0 && batch_now_m < dl);

          for (int i = 0; i < n; ++i) {
            if (rx_lens[i] >= kTsoUdpReqWireSize) {
              decode_udp_request(rx_wire[i], rx_reqs[i]);
            }
          }

          int tx_cnt = 0;
          auto push_tx = [&](int src_i, const TsoUdpResponse& uresp, const std::string& rd) {
            encode_udp_response(uresp, tx_wire[tx_cnt]);
            size_t len = kTsoUdpRespWireSize;
            if (!rd.empty() && rd.size() <= kMaxRedirectLen) {
              std::memcpy(tx_wire[tx_cnt] + kTsoUdpRespWireSize, rd.data(), rd.size());
              len += rd.size();
            }
            tx_lens[tx_cnt] = len;
            tx_src_idx[tx_cnt] = src_i;
#ifdef __linux__
            tx_iovs[tx_cnt].iov_base = tx_wire[tx_cnt];
            tx_iovs[tx_cnt].iov_len = len;
            tx_msgs[tx_cnt].msg_hdr.msg_name = &rx_addrs[src_i];
            tx_msgs[tx_cnt].msg_hdr.msg_namelen = rx_addrlens[src_i];
            tx_msgs[tx_cnt].msg_hdr.msg_flags = 0;
            tx_msgs[tx_cnt].msg_len = 0;
#endif
            ++tx_cnt;
          };

          // Only the fallback path can refuse; counted per batch, in this
          // thread's own slot.
          uint64_t not_active = 0;
          auto emit_fallback = [&](int i) {
            TsoUdpResponse uresp{};
            uresp.req_id = rx_reqs[i].req_id;
            handle_request(rx_reqs[i].req, uresp.resp, redir, batch_now_m, batch_phys);
            not_active += is_not_active_reply(uresp.resp);
            push_tx(i, uresp, redir);
          };

          if (leader_ok) {
            int n_tso = 0;
            uint64_t tso_total = 0;
            uint64_t tso_max_floor = batch_phys;
            int n_read = 0;
            uint64_t read_max_floor = batch_phys;
            int n_seq = 0;
            uint64_t seq_total = 0;
            int n_other = 0;

            for (int i = 0; i < n; ++i) {
              if (rx_lens[i] < kTsoUdpReqWireSize) {
                continue;
              }
              const TsoRequest& rq = rx_reqs[i].req;
              if (rq.magic == TSO_MAGIC && rq.version == TSO_PROTO_VERSION &&
                  rq.expected_epoch <= ep &&
                  rq.op == TSO_OP_ALLOC_TS &&
                  min_ts_acceptable(rq.min_ts, batch_upper, batch_phys)) {
                uint32_t b = std::max<uint32_t>(1, std::min<uint32_t>(rq.batch_size, 65536));
                tso_idx[n_tso] = i;
                tso_cnts[n_tso] = b;
                tso_total += b;
                if (rq.min_ts > 0 && rq.min_ts + 1 > tso_max_floor) {
                  tso_max_floor = rq.min_ts + 1;
                }
                ++n_tso;
              } else if (rq.magic == TSO_MAGIC && rq.version == TSO_PROTO_VERSION &&
                         rq.expected_epoch <= ep &&
                         rq.op == TSO_OP_ALLOC_READ_TS &&
                         min_ts_acceptable(rq.min_ts, batch_upper, batch_phys)) {
                read_idx[n_read++] = i;
                if (rq.min_ts > 0 && rq.min_ts + 1 > read_max_floor) {
                  read_max_floor = rq.min_ts + 1;
                }
              } else if (rq.magic == TSO_MAGIC && rq.version == TSO_PROTO_VERSION &&
                         rq.expected_epoch <= ep &&
                         rq.op == TSO_OP_ALLOC_SEQ) {
                uint32_t b = std::max<uint32_t>(1, std::min<uint32_t>(rq.batch_size, 65536));
                seq_idx[n_seq] = i;
                seq_cnts[n_seq] = b;
                seq_total += b;
                ++n_seq;
              } else {
                other_idx[n_other++] = i;
              }
            }

            static const std::string kEmptyRedir;

            // Batch-level unique TSO allocation: ONE wait-free fetch_add(tso_total) for all n_tso packets.
            if (n_tso > 0) {
              uint64_t base = 0, upper = 0;
              if (try_batch_alloc_tso(tso_total, tso_max_floor, ep, base, upper)) {
                uint64_t cursor = base;
                for (int k = 0; k < n_tso; ++k) {
                  const int i = tso_idx[k];
                  const uint32_t b = tso_cnts[k];
                  TsoUdpResponse ur{};
                  ur.resp.magic = TSO_MAGIC;
                  ur.resp.version = TSO_PROTO_VERSION;
                  ur.resp.status = TSO_OK;
                  ur.resp.redirect_len = 0;
                  ur.resp.count = b;
                  ur.resp.reserved = 0;
                  ur.resp.epoch = ep;
                  ur.resp.base_val = cursor;
                  ur.resp.upper_val = upper;
                  ur.req_id = rx_reqs[i].req_id;
                  cursor += b;
                  push_tx(i, ur, kEmptyRedir);
                }
              } else {
                for (int k = 0; k < n_tso; ++k) {
                  emit_fallback(tso_idx[k]);
                }
              }
            }

            // Shared read-only snapshot TSO allocation: ONE logical tick shared across all n_read callers.
            if (n_read > 0) {
              uint64_t read_ts = 0, upper = 0;
              if (try_batch_alloc_tso(1, read_max_floor, ep, read_ts, upper,
                                      /*is_read=*/true, static_cast<uint64_t>(n_read))) {
                for (int k = 0; k < n_read; ++k) {
                  const int i = read_idx[k];
                  TsoUdpResponse ur{};
                  ur.resp.magic = TSO_MAGIC;
                  ur.resp.version = TSO_PROTO_VERSION;
                  ur.resp.status = TSO_OK;
                  ur.resp.redirect_len = 0;
                  ur.resp.count = 1;
                  ur.resp.reserved = 0;
                  ur.resp.epoch = ep;
                  ur.resp.base_val = read_ts;
                  ur.resp.upper_val = upper;
                  ur.req_id = rx_reqs[i].req_id;
                  push_tx(i, ur, kEmptyRedir);
                }
              } else {
                for (int k = 0; k < n_read; ++k) {
                  emit_fallback(read_idx[k]);
                }
              }
            }

            // Batch-level Corfu/zlog sequence allocation: ONE fetch_add(seq_total) for all n_seq packets.
            if (n_seq > 0) {
              uint64_t base = 0, upper = 0;
              if (try_batch_alloc_seq(seq_total, ep, base, upper)) {
                uint64_t cursor = base;
                for (int k = 0; k < n_seq; ++k) {
                  const int i = seq_idx[k];
                  const uint32_t b = seq_cnts[k];
                  TsoUdpResponse ur{};
                  ur.resp.magic = TSO_MAGIC;
                  ur.resp.version = TSO_PROTO_VERSION;
                  ur.resp.status = TSO_OK;
                  ur.resp.redirect_len = 0;
                  ur.resp.count = b;
                  ur.resp.reserved = 0;
                  ur.resp.epoch = ep;
                  ur.resp.base_val = cursor;
                  ur.resp.upper_val = upper;
                  ur.req_id = rx_reqs[i].req_id;
                  cursor += b;
                  push_tx(i, ur, kEmptyRedir);
                }
              } else {
                for (int k = 0; k < n_seq; ++k) {
                  emit_fallback(seq_idx[k]);
                }
              }
            }

            for (int k = 0; k < n_other; ++k) {
              emit_fallback(other_idx[k]);
            }
          } else {
            for (int i = 0; i < n; ++i) {
              if (rx_lens[i] < kTsoUdpReqWireSize) continue;
              emit_fallback(i);
            }
          }

          if (not_active > 0) {
            count_not_active(slot, not_active);
          }

          if (tx_cnt > 0) {
#ifdef __linux__
            int sent = 0;
            while (sent < tx_cnt) {
              int r = ::sendmmsg(ufd, tx_msgs + sent, tx_cnt - sent, MSG_NOSIGNAL);
              if (r <= 0) {
                if (errno == EINTR) continue;
                break;
              }
              sent += r;
            }
#else
            for (int k = 0; k < tx_cnt; ++k) {
              int si = tx_src_idx[k];
              (void)::sendto(ufd, tx_wire[k], tx_lens[k], MSG_NOSIGNAL,
                             reinterpret_cast<const struct sockaddr*>(&rx_addrs[si]),
                             rx_addrlens[si]);
            }
#endif
          }

#ifdef __linux__
          for (int i = 0; i < n; ++i) {
            rx_msgs[i].msg_hdr.msg_namelen = sizeof(rx_addrs[i]);
            rx_msgs[i].msg_hdr.msg_flags = 0;
            rx_msgs[i].msg_len = 0;
          }
#endif
        }
      }
    }
  }

  std::atomic<bool> running_{false};
  std::atomic<bool> stopping_{false};

  int listen_fd_ = -1;
  std::vector<int> udp_fds_;
  int wake_pipe_[2] = {-1, -1};
  int udp_wake_pipe_[2] = {-1, -1};
  std::thread tcp_thread_;
  std::vector<std::thread> udp_threads_;
  std::thread beacon_thread_;

  mutable std::mutex meta_mu_;
  std::string advertise_addr_;
  std::string known_active_addr_;
  std::atomic<uint64_t> known_epoch_{0};
  std::atomic<uint64_t> active_window_ms_{30000};
  std::atomic<uint64_t> active_seq_window_{10000000000ULL};
  std::atomic<uint64_t> last_epoch_wake_ms_{0};

  // Cache-line isolated hot-path lease state (eliminates false sharing across SO_REUSEPORT cores).
  alignas(64) std::atomic<uint64_t> active_epoch_{0};
  std::atomic<uint64_t> lease_deadline_ms_{0};
  std::atomic<uint64_t> upper_ts_{0};
  std::atomic<uint64_t> seq_upper_{0};

  alignas(64) std::atomic<uint64_t> next_ts_{1};
  alignas(64) std::atomic<uint64_t> next_seq_{1};

  alignas(64) std::atomic<uint64_t> need_extend_ts_upper_{0};
  std::atomic<uint64_t> need_extend_seq_upper_{0};
  std::atomic<bool> need_yield_{false};
  std::atomic<uint64_t> yield_epoch_{0};
  std::atomic<uint64_t> tso_served_{0};
  std::atomic<uint64_t> read_ts_served_{0};
  std::atomic<uint64_t> seq_served_{0};
  std::atomic<uint64_t> udp_batches_{0};
  std::atomic<uint64_t> udp_pkts_{0};

  std::mutex beacon_mu_;
  std::condition_variable beacon_cv_;
  bool beacon_wake_ = false;

 public:
  // Counters for ceph-tso's perf counters, kept off the allocation path:
  // requests that are refused are counted by the thread that answers them,
  // in a cache line of its own, with a plain store (one writer per slot, the
  // local_alloc_*() calls excepted); the rest is counted by the beacon thread.
  static constexpr size_t kTcpReplySlot = 32;   // UDP threads use 0..31
  static constexpr size_t kLocalReplySlot = 33;
  struct alignas(64) ReplySlot {
    std::atomic<uint64_t> not_active{0};
  };
  ReplySlot reply_slots_[34];

  static bool is_not_active_reply(const TsoResponse& r) {
    return r.status == TSO_NOT_LEADER || r.status == TSO_LEASE_EXPIRED;
  }
  void count_not_active(size_t slot, uint64_t n) {
    auto& c = reply_slots_[slot].not_active;
    if (slot == kLocalReplySlot) {
      c.fetch_add(n, std::memory_order_relaxed);
    } else {
      c.store(c.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
    }
  }

 private:
  alignas(64) std::atomic<uint64_t> beacons_sent_{0};
  std::atomic<uint64_t> beacons_failed_{0};
  std::atomic<uint64_t> beacon_rtt_sum_us_{0};
  std::atomic<uint64_t> beacon_rtt_last_us_{0};
  std::atomic<uint64_t> ts_window_extensions_{0};
  std::atomic<uint64_t> seq_window_extensions_{0};
  std::atomic<uint64_t> became_active_{0};
  std::atomic<uint64_t> left_active_{0};
  std::atomic<uint64_t> beacon_failures_in_row_{0};
  std::atomic<uint64_t> last_beacon_ok_mono_ms_{0};  // 0: never
  std::atomic<uint64_t> beacons_answered_{0};
  std::atomic<uint64_t> beacon_sent_mono_ms_{0};     // 0: no beacon in flight
  std::atomic<uint64_t> held_lease_ttl_ms_{0};
  // under meta_mu_
  int last_beacon_error_ = 0;
  std::string last_beacon_error_str_;
  uint64_t last_beacon_error_mono_ms_ = 0;
};

Server::Server(librados::Rados* rados, ServerConfig cfg)
    : impl_(std::make_unique<Impl>(MonChannel{rados, nullptr}, std::move(cfg))) {}

Server::~Server() = default;

int Server::start() { return impl_->start(); }
void Server::stop() { impl_->stop(); }
std::string Server::advertise_addr() const { return impl_->advertise_addr(); }
std::string Server::domain() const { return impl_->cfg_.domain; }
std::string Server::member_id() const { return impl_->cfg_.member_id; }
uint64_t Server::instance_id() const { return impl_->instance_id_; }
bool Server::is_active_leader() const { return impl_->is_active_leader(); }
uint64_t Server::active_epoch() const { return impl_->stats().active_epoch; }
ServerStats Server::stats() const { return impl_->stats(); }

int Server::local_alloc_ts(uint32_t batch_size,
                           uint64_t min_ts,
                           uint64_t expected_epoch,
                           uint64_t& out_base,
                           uint32_t& out_count,
                           uint64_t& out_epoch) {
  TsoRequest req;
  req.op = TSO_OP_ALLOC_TS;
  req.batch_size = batch_size;
  req.expected_epoch = expected_epoch;
  req.min_ts = min_ts;
  TsoResponse resp;
  std::string redir;
  impl_->handle_request(req, resp, redir);
  if (Impl::is_not_active_reply(resp)) {
    impl_->count_not_active(Impl::kLocalReplySlot, 1);
  }
  if (resp.status == TSO_OK && resp.count > 0) {
    out_base = resp.base_val;
    out_count = resp.count;
    out_epoch = resp.epoch;
    return 0;
  }
  if (resp.status == TSO_ERR_BAD_REQ) {
    return -EINVAL;
  }
  return -EAGAIN;
}

int Server::local_alloc_read_ts(uint64_t min_ts,
                                uint64_t expected_epoch,
                                uint64_t& out_ts,
                                uint64_t& out_epoch) {
  TsoRequest req;
  req.op = TSO_OP_ALLOC_READ_TS;
  req.batch_size = 1;
  req.expected_epoch = expected_epoch;
  req.min_ts = min_ts;
  TsoResponse resp;
  std::string redir;
  impl_->handle_request(req, resp, redir);
  if (Impl::is_not_active_reply(resp)) {
    impl_->count_not_active(Impl::kLocalReplySlot, 1);
  }
  if (resp.status == TSO_OK && resp.count > 0) {
    out_ts = resp.base_val;
    out_epoch = resp.epoch;
    return 0;
  }
  if (resp.status == TSO_ERR_BAD_REQ) {
    return -EINVAL;
  }
  return -EAGAIN;
}

int Server::local_alloc_seq(uint32_t batch_size,
                            uint64_t expected_epoch,
                            uint64_t& out_base,
                            uint32_t& out_count,
                            uint64_t& out_epoch) {
  TsoRequest req;
  req.op = TSO_OP_ALLOC_SEQ;
  req.batch_size = batch_size;
  req.expected_epoch = expected_epoch;
  TsoResponse resp;
  std::string redir;
  impl_->handle_request(req, resp, redir);
  if (Impl::is_not_active_reply(resp)) {
    impl_->count_not_active(Impl::kLocalReplySlot, 1);
  }
  if (resp.status == TSO_OK && resp.count > 0) {
    out_base = resp.base_val;
    out_count = resp.count;
    out_epoch = resp.epoch;
    return 0;
  }
  if (resp.status == TSO_ERR_BAD_REQ) {
    return -EINVAL;
  }
  return -EAGAIN;
}

int query_domain_status(librados::Rados* rados,
                        const std::string& domain,
                        DomainSnapshot& out) {
  return mon_query_status(MonChannel{rados, nullptr}, domain, out);
}

} // namespace rados::tso
