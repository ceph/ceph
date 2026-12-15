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
#include "tso/lease.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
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

// Per-thread cache of derived client keys K_c (one HMAC each to derive, and
// two more SHA-256 blocks to precompute), direct-mapped and bounded: no lock,
// no allocation once the thread has made it. `serial` names the domain key a
// K_c was derived from (unique within this Server, never 0).
struct ClientKeyCache {
  static constexpr size_t kSize = 512;
  struct Entry {
    uint64_t serial = 0;
    uint64_t client_id = 0;
    HmacKey kc;
  };
  Entry entries[kSize];

  ~ClientKeyCache() { OPENSSL_cleanse(entries, sizeof(entries)); }

  const HmacKey& get(const HmacKey& kd, uint64_t serial, uint64_t client_id) {
    uint64_t h = (client_id ^ (serial << 40)) * 0x9E3779B97F4A7C15ULL;
    Entry& e = entries[(h >> 32) & (kSize - 1)];
    if (e.serial != serial || e.client_id != client_id) {
      uint8_t raw[kTsoKeyLen];
      derive_client_key(kd, client_id, raw);
      hmac_key_init(e.kc, raw, sizeof(raw));
      OPENSSL_cleanse(raw, sizeof(raw));
      e.serial = serial;
      e.client_id = client_id;
    }
    return e.kc;
  }
};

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
    lease_.emplace(cfg_.member_id, instance_id_, cfg_.step_down);
  }

  ~Impl() {
    stop();
  }

  int start() {
    if (running_.exchange(true)) {
      return 0;
    }
    stopping_.store(false, std::memory_order_release);
    read_debug_options();

    // The keepalives go to one monitor each (`tso keepalive` is a tell
    // command): through a cluster handle of their own, on the same context.
    // Without it this daemon could never hold a lease: refuse to start.
    if (!ka_cluster_) {
      int r = open_keepalive_handle();
      if (r < 0) {
        running_.store(false);
        return r;
      }
    }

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

    // The monmap to send the first keepalives to; later ones come with the
    // answers. Retried by the lease thread until one is known: without it
    // there are no pollers, so no keepalive and no lease.
    try_initial_monmap();

    // Synchronous initial beacon so election settles immediately on start()
    send_mon_beacon("heartbeat");

    lease_thread_ = std::thread([this]() { lease_loop(); });
    beacon_thread_ = std::thread([this]() { beacon_loop(); });
    return 0;
  }

  void stop() {
    if (!running_.exchange(false)) {
      return;
    }
    // Fence serving IMMEDIATELY before sending graceful YIELD to MON. The
    // yield says whether our quarantine was over (R6), so it is decided
    // here, before the fence.
    uint64_t lease_ep = 0;
    {
      std::lock_guard<std::mutex> lk(lease_mu_);
      yield_done_.store(lease_->quarantine_done(now_boot_ms()), std::memory_order_release);
      if (lease_->active()) {
        lease_ep = lease_->epoch();  // also when not armed yet (no window seen)
      }
      // Fenced for good, and stopping_ set under the same lock: an answer
      // handled after this block can neither adopt an epoch that unfences
      // the lease nor arm the deadline (sync_hot_state() checks stopping_).
      lease_->shutdown();
      stopping_.store(true, std::memory_order_release);
      lease_deadline_ms_.store(0, std::memory_order_release);
    }
    const uint64_t prev_ep = active_epoch_.exchange(0, std::memory_order_acq_rel);
    if (prev_ep > 0 || lease_ep > 0) {
      yield_epoch_.store(std::max(prev_ep, lease_ep), std::memory_order_release);
      left_active_.fetch_add(1, std::memory_order_relaxed);
    }
    upper_ts_.store(0, std::memory_order_release);
    seq_upper_.store(0, std::memory_order_release);

    wake_beacon();
    wake_io();

    if (beacon_thread_.joinable()) {
      beacon_thread_.join();  // sends the yield
    }
    {
      std::lock_guard<std::mutex> lk(lease_wait_mu_);
      lease_wake_ = true;
    }
    lease_cv_.notify_all();
    if (lease_thread_.joinable()) {
      lease_thread_.join();
    }
    stop_pollers();
    if (ka_cluster_) {
      ::rados_shutdown(ka_cluster_);
      ka_cluster_ = nullptr;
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

  std::string start_error() const {
    std::lock_guard<std::mutex> lk(meta_mu_);
    return start_error_;
  }

  bool is_active_leader() const {
    uint64_t ep = active_epoch_.load(std::memory_order_acquire);
    uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
    return !stopping_.load(std::memory_order_acquire) && ep > 0 && dl > 0 && now_boot_ms() < dl;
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
      s.auth_requests += slot.auth_ok.load(std::memory_order_relaxed);
      s.auth_bad_tag += slot.auth_bad_tag.load(std::memory_order_relaxed);
      s.auth_unknown_key += slot.auth_unknown_key.load(std::memory_order_relaxed);
      s.auth_v1_refused += slot.auth_v1_refused.load(std::memory_order_relaxed);
      s.auth_v2_refused += slot.auth_v2_refused.load(std::memory_order_relaxed);
    }
    if (const AuthState* ast = auth_.load(std::memory_order_acquire)) {
      s.auth_required = ast->required;
      s.auth_key_id = ast->has_cur ? ast->cur_id : 0;
    }
    s.beacons_sent = beacons_sent_.load(std::memory_order_relaxed);
    s.beacons_failed = beacons_failed_.load(std::memory_order_relaxed);
    s.beacon_rtt_sum_us = beacon_rtt_sum_us_.load(std::memory_order_relaxed);
    s.beacon_rtt_last_us = beacon_rtt_last_us_.load(std::memory_order_relaxed);
    const uint64_t stats_now_m = now_boot_ms();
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
    s.step_down = cfg_.step_down;
    s.keepalives_sent = keepalives_sent_.load(std::memory_order_relaxed);
    s.keepalives_failed = keepalives_failed_.load(std::memory_order_relaxed);
    s.keepalives_answered = keepalives_answered_.load(std::memory_order_relaxed);
    s.keepalive_rtt_sum_us = keepalive_rtt_sum_us_.load(std::memory_order_relaxed);
    s.keepalive_rtt_last_us = keepalive_rtt_last_us_.load(std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> lk(lease_mu_);
      const uint64_t now_b = now_boot_ms();
      s.lease_monmap_epoch = lease_->monmap_epoch();
      s.lease_yes = lease_->yes_count();
      s.lease_yes_needed = lease_->need();
      for (const auto& m : lease_->members()) {
        auto it = lease_->yes_send().find(m);
        int64_t age = -1;
        if (it != lease_->yes_send().end()) {
          age = now_b > it->second ? static_cast<int64_t>(now_b - it->second) : 0;
        }
        s.lease_yes_age_ms.emplace_back(m, age);
      }
      if (lease_->active()) {
        s.qwait_ms = lease_->qwait_ms();
        s.quarantine_done = lease_->quarantine_done(now_b);
        if (auto q = lease_->quarantine_end(); q && *q > now_b) {
          s.quarantine_remaining_ms = *q - now_b;
        } else if (!q) {
          s.quarantine_remaining_ms = lease_->qwait_ms();  // no majority yet
        }
      }
    }
    if (s.active_epoch > 0) {
      const uint64_t now_m = now_boot_ms();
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

    // The protocol version (and, for version 2, the tag) has been checked by
    // gate_request(); the in-process local_alloc_*() calls need neither.
    if (req.magic != TSO_MAGIC) {
      resp.status = TSO_ERR_BAD_REQ;
      return;
    }

    const uint64_t ep = active_epoch_.load(std::memory_order_acquire);
    const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
    const uint64_t now_m = now_m_override ? now_m_override : now_boot_ms();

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
      // Also during the quarantine of a new active: retryable. Rate-limited:
      // every client request would otherwise ask for a beacon.
      maybe_wake_beacon_on_epoch(now_m);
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
      if (cur_dl == 0 || now_boot_ms() >= cur_dl) {
        maybe_wake_beacon_on_epoch(now_m);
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
      if (cur_dl == 0 || now_boot_ms() >= cur_dl) {
        maybe_wake_beacon_on_epoch(now_m);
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

  // What the monitor's last beacon reply said about authentication: whether
  // the domain requires it and its current and previous key. Immutable once
  // published; the beacon thread publishes a new one when anything changes
  // and keeps every one it published until the Server goes away (they change
  // only with a rotation or `tso config`), so readers need no lock.
  struct AuthState {
    bool required = false;
    bool has_cur = false;
    uint64_t cur_id = 0;
    uint64_t cur_serial = 0;
    uint8_t cur_raw[kTsoKeyLen] = {};
    HmacKey cur;
    bool has_prev = false;
    uint64_t prev_id = 0;
    uint64_t prev_serial = 0;
    uint8_t prev_raw[kTsoKeyLen] = {};
    HmacKey prev;
    ~AuthState() { OPENSSL_cleanse(this, sizeof(*this)); }
  };

  // What to do with a request, see gate_request().
  enum Gate : uint8_t {
    GATE_DROP = 0,        // no answer (UDP); close the connection (TCP)
    GATE_SERVE_V1 = 1,
    GATE_SERVE_V2 = 2,    // tag valid
    GATE_REFUSE = 3,      // TSO_ERR_UNSUPPORTED_VERSION, in version 1
    GATE_KEY_UNKNOWN = 4, // TSO_ERR_KEY_UNKNOWN, in version 2
  };

  // Per-thread tallies of the gate, added to the thread's ReplySlot.
  struct GateCounts {
    uint64_t ok = 0, bad_tag = 0, unknown_key = 0, v1_refused = 0, v2_refused = 0;
  };

  // Classifies one request of `len` bytes, decodes it into req / req_id and,
  // for version 2, leaves the client key to answer with in `kc`.
  //
  // Domain requires authentication: version 2 with a valid tag under the
  // current or the previous key is served; with a wrong tag (or a bad magic)
  // dropped; under another key id answered TSO_ERR_KEY_UNKNOWN; any other
  // version refused. Otherwise version 1 is served as before authentication
  // and anything else refused.
  static Gate gate_request(const AuthState* st, const uint8_t* wire, size_t len,
                           ClientKeyCache& cache, TsoRequest& req, uint64_t& req_id,
                           HmacKey& kc, GateCounts& gc) {
    if (len < kTsoReqWireSize) {
      return GATE_DROP;
    }
    decode_request(wire, req);
    req_id = len >= kTsoUdpReqWireSize ? get_le64(wire + kTsoReqWireSize) : 0;
    const bool required = st && st->required;
    if (!required) {
      if (req.version == TSO_PROTO_VERSION || req.magic != TSO_MAGIC) {
        return GATE_SERVE_V1;  // a bad magic is answered TSO_ERR_BAD_REQ, as before
      }
      if (req.version == TSO_PROTO_VERSION_AUTH) {
        ++gc.v2_refused;
      }
      return GATE_REFUSE;
    }
    if (req.magic != TSO_MAGIC) {
      ++gc.bad_tag;
      return GATE_DROP;
    }
    if (req.version != TSO_PROTO_VERSION_AUTH) {
      ++gc.v1_refused;
      return GATE_REFUSE;
    }
    if (len < kTsoV2WireSize) {
      ++gc.bad_tag;
      return GATE_DROP;
    }
    const uint64_t client_id = get_le64(wire + 40);
    const uint32_t key_id = req.reserved;
    const HmacKey* kd = nullptr;
    uint64_t serial = 0;
    if (st->has_cur && key_id == st->cur_id) {
      kd = &st->cur;
      serial = st->cur_serial;
    } else if (st->has_prev && key_id == st->prev_id) {
      kd = &st->prev;
      serial = st->prev_serial;
    }
    if (!kd) {
      ++gc.unknown_key;
      if (!st->has_cur) {
        return GATE_DROP;
      }
      kc = cache.get(st->cur, st->cur_serial, client_id);
      return GATE_KEY_UNKNOWN;
    }
    const HmacKey& k = cache.get(*kd, serial, client_id);
    if (!verify_request(k, wire)) {
      ++gc.bad_tag;
      return GATE_DROP;
    }
    kc = k;
    ++gc.ok;
    return GATE_SERVE_V2;
  }

  // Encodes the answer to a request the gate let through into `out` (room for
  // kTsoV2WireSize + kMaxRedirectLen bytes); returns its length. `udp`: the
  // version 1 reply carries the request id (TCP's does not).
  static size_t encode_reply(Gate g, bool udp, const AuthState* st, const TsoRequest& req,
                             uint64_t req_id, const HmacKey& kc, const TsoResponse& resp,
                             const std::string& redir, uint8_t* out) {
    const size_t rlen = redir.size() <= kMaxRedirectLen ? redir.size() : 0;
    if (g == GATE_SERVE_V2 || g == GATE_KEY_UNKNOWN) {
      TsoV2Response r;
      r.resp = resp;
      r.resp.version = TSO_PROTO_VERSION_AUTH;
      r.resp.redirect_len = static_cast<uint16_t>(rlen);
      r.resp.reserved = static_cast<uint32_t>(st->cur_id);
      r.req_id = req_id;
      encode_v2_response(r, out);
      if (rlen) std::memcpy(out + kTsoV2WireSize, redir.data(), rlen);
      sign_reply(kc, req.op, out, out + kTsoV2WireSize, rlen);
      return kTsoV2WireSize + rlen;
    }
    TsoResponse r = resp;
    r.version = TSO_PROTO_VERSION;
    r.redirect_len = static_cast<uint16_t>(rlen);
    size_t hdr = kTsoRespWireSize;
    if (udp) {
      TsoUdpResponse u;
      u.resp = r;
      u.req_id = req_id;
      encode_udp_response(u, out);
      hdr = kTsoUdpRespWireSize;
    } else {
      encode_response(r, out);
    }
    if (rlen) std::memcpy(out + hdr, redir.data(), rlen);
    return hdr + rlen;
  }

  // Applies the authentication part of a beacon reply (beacon thread only).
  void apply_auth(const DomainSnapshot& snap, const DomainAuth& a) {
    const AuthState* old = auth_.load(std::memory_order_acquire);
    auto same_key = [](bool has, const uint8_t* raw, bool has2, const uint8_t* raw2) {
      return has == has2 && (!has || std::memcmp(raw, raw2, kTsoKeyLen) == 0);
    };
    if (old && old->required == snap.auth_required &&
        old->cur_id == a.key_id && same_key(old->has_cur, old->cur_raw, a.have_key, a.key) &&
        old->prev_id == a.prev_key_id &&
        same_key(old->has_prev, old->prev_raw, a.have_prev_key, a.prev_key)) {
      return;
    }
    auto st = std::make_unique<AuthState>();
    st->required = snap.auth_required;
    // A key keeps its serial (and its cached client keys) when it moves from
    // current to previous.
    auto serial_of = [&](const uint8_t* raw) -> uint64_t {
      if (old && old->has_cur && std::memcmp(old->cur_raw, raw, kTsoKeyLen) == 0) {
        return old->cur_serial;
      }
      if (old && old->has_prev && std::memcmp(old->prev_raw, raw, kTsoKeyLen) == 0) {
        return old->prev_serial;
      }
      return ++key_serial_;
    };
    if (a.have_key) {
      st->has_cur = true;
      st->cur_id = a.key_id;
      std::memcpy(st->cur_raw, a.key, kTsoKeyLen);
      hmac_key_init(st->cur, a.key, kTsoKeyLen);
      st->cur_serial = serial_of(a.key);
    }
    if (a.have_prev_key) {
      st->has_prev = true;
      st->prev_id = a.prev_key_id;
      std::memcpy(st->prev_raw, a.prev_key, kTsoKeyLen);
      hmac_key_init(st->prev, a.prev_key, kTsoKeyLen);
      st->prev_serial = serial_of(a.prev_key);
    }
    std::lock_guard<std::mutex> lk(auth_mu_);
    auth_.store(st.get(), std::memory_order_release);
    auth_history_.push_back(std::move(st));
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
          dl > 0 && now_boot_ms() < dl) {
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
            dl == 0 || now_boot_ms() >= dl) {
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
          dl > 0 && now_boot_ms() < dl) {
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
            dl == 0 || now_boot_ms() >= dl) {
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
    const uint64_t send_start_ms = now_boot_ms();
    uint64_t req_ep = active_epoch_.load(std::memory_order_acquire);
    uint64_t pending_yep = 0;
    if (action == "yield") {
      pending_yep = yield_epoch_.load(std::memory_order_acquire);
      if (pending_yep > req_ep) {
        req_ep = pending_yep;
      }
    } else if (action == "quarantine_done") {
      std::lock_guard<std::mutex> lk(lease_mu_);
      req_ep = lease_->epoch();
    }
    // The same "I hold a valid lease" flag as the keepalives: a second way
    // for the monitors to hear this active (they record it as early as they
    // see the beacon, also on a monitor that forwards it to the leader).
    bool lease_valid = false;
    if (action != "yield") {
      std::lock_guard<std::mutex> lk(lease_mu_);
      lease_valid = req_ep > 0 && lease_->active() && lease_->epoch() == req_ep &&
                    lease_->holds_majority(now_boot_ms());
    }
    std::ostringstream cmd;
    cmd << "{\"prefix\": \"tso beacon\""
        << ", \"domain\": \"" << json_escape(cfg_.domain) << "\""
        << ", \"member_id\": \"" << json_escape(cfg_.member_id) << "\""
        << ", \"addr\": \"" << json_escape(advertise_addr()) << "\""
        << ", \"instance_id\": " << instance_id_
        << ", \"action\": \"" << action << "\""
        << ", \"epoch\": " << req_ep
        << ", \"done\": " << (yield_done_.load(std::memory_order_acquire) ? "true" : "false")
        << ", \"lease_valid\": " << (lease_valid ? "true" : "false")
        << ", \"eligible\": " << (cfg_.eligible ? "true" : "false")
        << ", \"lease_ttl_ms\": " << cfg_.lease_ttl_ms
        << ", \"window_ms\": " << cfg_.window_ms
        << ", \"seq_window\": " << cfg_.seq_window
        << ", \"format\": \"json\"}";

    std::string json;
    beacons_sent_.fetch_add(1, std::memory_order_relaxed);
    const auto rtt_start = std::chrono::steady_clock::now();
    std::string status;
    beacon_sent_mono_ms_.store(now_boot_ms(), std::memory_order_relaxed);
    int r = mon_.mon_command(cmd.str(), json, &status);
    beacon_sent_mono_ms_.store(0, std::memory_order_relaxed);
    if (r < 0) {
      beacons_failed_.fetch_add(1, std::memory_order_relaxed);
      beacon_failures_in_row_.fetch_add(1, std::memory_order_relaxed);
      std::lock_guard<std::mutex> lk(meta_mu_);
      last_beacon_error_ = r;
      last_beacon_error_str_ = std::move(status);
      last_beacon_error_mono_ms_ = now_boot_ms();
    } else {
      beacon_failures_in_row_.store(0, std::memory_order_relaxed);
      last_beacon_ok_mono_ms_.store(now_boot_ms(), std::memory_order_relaxed);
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
    DomainAuth auth;
    const bool parsed = parse_domain_json(json, snap, &auth);
    cleanse_string(json);
    if (!parsed) {
      return;
    }
    apply_auth(snap, auth);
    apply_snapshot(snap, send_start_ms);
  }

  // A beacon reply (through the leader): the domain keys, the window, and a
  // monitor's applied state, which may bring a newer epoch. No lease: that
  // comes only from keepalive answers.
  void apply_snapshot(const DomainSnapshot& snap, uint64_t send_start_ms) {
    if (stopping_.load(std::memory_order_acquire)) {
      return;
    }
    handle_answer(std::string(), lease::KeepaliveRequest{}, send_start_ms, now_boot_ms(), snap,
                  /*keepalive=*/false);
  }

  static lease::DomainView view_of(const DomainSnapshot& snap) {
    lease::DomainView v;
    v.present = snap.valid && snap.domain_present;
    v.epoch = snap.epoch;
    v.active_id = snap.active_id;
    v.active_instance_id = snap.active_instance_id;
    // the TTL of the epoch: active_lease_ttl_ms only grows within it
    v.ttl_ms = std::max(snap.lease_ttl_ms, snap.active_lease_ttl_ms);
    v.qwait_ms = snap.qwait_ms;
    v.quarantine_done = snap.quarantine_done;
    v.draining = snap.draining || (snap.draining_epoch > 0 && snap.draining_epoch == snap.epoch);
    return v;
  }

  // One answer from monitor `mon` (empty: a beacon reply) to a request that
  // carried `req` and left at `send_ms`.
  void handle_answer(const std::string& mon, const lease::KeepaliveRequest& req,
                     uint64_t send_ms, uint64_t recv_ms, const DomainSnapshot& snap,
                     bool keepalive) {
    if (!snap.valid) {
      return;
    }
    lease::Answer a;
    a.keepalive = keepalive;
    a.mon = mon;
    a.send_ms = send_ms;
    a.recv_ms = recv_ms;
    a.req = req;
    a.yes = keepalive && snap.keepalive_yes;
    a.monmap_epoch = keepalive ? snap.monmap_epoch : 0;
    if (keepalive) {
      a.mon_members = split_commas(snap.mon_members);
    }
    a.st = view_of(snap);

    std::lock_guard<std::mutex> lk(lease_mu_);
    // What the answer says about the domain counts only if it comes from the
    // newest TSO map version seen: a lagging monitor's answer of the same
    // epoch could turn the authentication requirement off again, and let
    // an active without the key serve.
    if (newest_map_.advance(snap.map_epoch)) {
      if (snap.epoch >= known_epoch_.load(std::memory_order_acquire)) {
        known_epoch_.store(snap.epoch, std::memory_order_release);
      }
      {
        std::lock_guard<std::mutex> mlk(meta_mu_);
        known_active_addr_ = snap.active_addr;
      }
      last_auth_required_ = snap.auth_required;
    }
    const lease::Effect e = lease_->on_answer(a);
    if (snap.epoch == lease_->epoch()) {
      if (snap.window_ms >= 1000) {
        active_window_ms_.store(snap.window_ms, std::memory_order_release);
      }
      if (snap.seq_window >= 1000) {
        active_seq_window_.store(snap.seq_window, std::memory_order_release);
      }
      if (!epoch_snap_ || epoch_snap_->epoch != snap.epoch ||
          snap.map_epoch >= epoch_snap_->map_epoch) {
        epoch_snap_ = snap;
      }
    }
    after_effects(e, recv_ms);
  }

  // lease_mu_ held.
  void after_effects(const lease::Effect& e, uint64_t now) {
    if (e.monmap_adopted) {
      ensure_pollers();
      poke_pollers();  // R3: ask the new monmap at once
    }
    if (e.drain) {
      // Two-phase drain: fence the lease, fence the serving threads' state,
      // and only then ask the beacon thread for the yield (R6): once the
      // yield is out the successor may serve at once.
      //
      // No barrier is needed for requests already being served: every
      // timestamp is issued after a validity check that follows the
      // request's arrival, so a request this daemon still serves after the
      // fence arrived before it, hence was sent before the yield and before
      // any reply of the successor; it cannot be ordered after a completed
      // request of the successor.
      yield_done_.store(lease_->quarantine_done(now), std::memory_order_release);
      lease_->fence();
      fence_hot();
      if (debug_drain_pause_ms_ > 0) {  // tests: widen the window between the two steps
        std::this_thread::sleep_for(std::chrono::milliseconds(debug_drain_pause_ms_));
      }
      yield_epoch_.store(lease_->epoch(), std::memory_order_release);
      need_yield_.store(true, std::memory_order_release);
      wake_beacon();
    }
    if (e.epoch_adopted) {
      epoch_snap_.reset();
    }
    sync_hot_state(now);
    if (e.became_active || e.majority_completed) {
      // became_active: ask for YESes at once. majority_completed: tell the
      // monitors at once that we hold a valid lease (the leader would hear
      // it only one keepalive period later otherwise).
      poke_pollers();
    }
    if (e.majority_completed || e.became_active || e.deferred_epoch) {
      wake_lease_thread();
    }
  }

  // Under authentication the active serves only with the domain key in hand
  // (from a beacon reply): fail closed otherwise. lease_mu_ held.
  bool auth_ready() const {
    if (!last_auth_required_) {
      return true;
    }
    const AuthState* st = auth_.load(std::memory_order_acquire);
    return st && st->required && st->has_cur;
  }

  void fence_hot() {
    lease_deadline_ms_.store(0, std::memory_order_release);
    if (active_epoch_.exchange(0, std::memory_order_acq_rel) > 0) {
      left_active_.fetch_add(1, std::memory_order_relaxed);
    }
    upper_ts_.store(0, std::memory_order_release);
    seq_upper_.store(0, std::memory_order_release);
    need_extend_ts_upper_.store(0, std::memory_order_release);
    need_extend_seq_upper_.store(0, std::memory_order_release);
  }

  // Makes the serving threads' atomics follow the lease. lease_mu_ held.
  void sync_hot_state(uint64_t now) {
    if (stopping_.load(std::memory_order_acquire)) {
      return;
    }
    const uint64_t E = lease_->epoch();
    if (!lease_->active() || lease_->fenced()) {
      if (active_epoch_.load(std::memory_order_acquire) != 0 ||
          lease_deadline_ms_.load(std::memory_order_acquire) != 0) {
        fence_hot();
      }
      return;
    }
    const uint64_t cur = active_epoch_.load(std::memory_order_acquire);
    if (cur != E) {
      if (cur != 0) {
        fence_hot();
      }
      if (!epoch_snap_ || epoch_snap_->epoch != E) {
        return;  // armed with the first answer that carries our epoch's windows
      }
      // New epoch: fence, then the windows, then (below) the deadline.
      lease_deadline_ms_.store(0, std::memory_order_release);
      atomic_fetch_max(next_ts_, epoch_snap_->base_ts);
      atomic_fetch_max(next_seq_, epoch_snap_->seq_base);
      upper_ts_.store(epoch_snap_->upper_ts, std::memory_order_release);
      seq_upper_.store(epoch_snap_->seq_upper, std::memory_order_release);
      need_extend_ts_upper_.store(0, std::memory_order_release);
      need_extend_seq_upper_.store(0, std::memory_order_release);
      active_epoch_.store(E, std::memory_order_release);
      became_active_.fetch_add(1, std::memory_order_relaxed);
    } else if (epoch_snap_ && epoch_snap_->epoch == E) {
      // Window extensions: never reset next_ts_ / next_seq_.
      if (epoch_snap_->upper_ts > upper_ts_.load(std::memory_order_acquire)) {
        upper_ts_.store(epoch_snap_->upper_ts, std::memory_order_release);
        ts_window_extensions_.fetch_add(1, std::memory_order_relaxed);
      }
      if (epoch_snap_->seq_upper > seq_upper_.load(std::memory_order_acquire)) {
        seq_upper_.store(epoch_snap_->seq_upper, std::memory_order_release);
        seq_window_extensions_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    held_lease_ttl_ms_.store(lease_->ttl_ms(), std::memory_order_relaxed);
    uint64_t dl = 0;
    if (lease_->lease_valid(now) && auth_ready()) {
      dl = *lease_->deadline();  // only moves forward within the epoch
    }
    lease_deadline_ms_.store(dl, std::memory_order_release);
  }

  // ---- keepalives (R1): one thread per monitor, so that a dead monitor
  // never delays the others.
  struct Poller {
    std::string mon;
    std::thread th;
    std::mutex mu;
    std::condition_variable cv;
    bool poke = false;
    // A cluster handle of its own whose monitor session is pinned to this
    // monitor: its keepalives go over that authenticated session.
    // (A tell command opens a connection and authenticates for every call,
    // and a monitor cannot authenticate anybody during an election or while
    // its range of global ids is exhausted: see open_session().) Only the
    // poller thread touches these.
    rados_t h = nullptr;
    uint64_t next_open_ms = 0;
    unsigned failures = 0;
  };

  // Every monitor of the lease's monmap has a poller (those of removed
  // monitors stay, idle, until stop()). lease_mu_ held.
  void ensure_pollers() {
    std::lock_guard<std::mutex> lk(pollers_mu_);
    if (pollers_stop_flag()) {
      return;
    }
    for (const auto& m : lease_->members()) {
      if (!pollers_.count(m)) {
        auto p = std::make_unique<Poller>();
        p->mon = m;
        Poller* raw = p.get();
        p->th = std::thread([this, raw]() { poller_loop(raw); });
        pollers_.emplace(m, std::move(p));
      }
    }
  }

  void poke_pollers() {
    std::lock_guard<std::mutex> lk(pollers_mu_);
    for (auto& [m, p] : pollers_) {
      {
        std::lock_guard<std::mutex> plk(p->mu);
        p->poke = true;
      }
      p->cv.notify_one();
    }
  }

  void stop_pollers() {
    {
      std::lock_guard<std::mutex> lk(pollers_mu_);
      pollers_stop_.store(true, std::memory_order_release);
    }
    poke_pollers();
    for (auto& [m, p] : pollers_) {
      if (p->th.joinable()) {
        p->th.join();
      }
      if (p->h) {
        ::rados_shutdown(p->h);
        p->h = nullptr;
      }
    }
  }

  uint64_t keepalive_period_ms() const {
    const uint64_t ttl = held_lease_ttl_ms_.load(std::memory_order_relaxed);
    uint64_t period = cfg_.heartbeat_ms;
    if (ttl > 0) {
      period = std::min<uint64_t>(period, ttl / 4);
    }
    return std::max<uint64_t>(50, period);
  }

  // All monitors' addresses from `mon dump`, as a mon_host value
  // ("[v2:ip:port,v1:ip:port],[...]").
  static std::string parse_mon_host(const std::string& json) {
    std::string host;
    size_t i = json.find("\"mons\":");
    const std::string ak = "\"addrvec\":[";
    while (i != std::string::npos && (i = json.find(ak, i)) != std::string::npos) {
      const size_t ae = json.find(']', i);
      if (ae == std::string::npos) break;
      std::string vec;
      size_t j = i;
      while ((j = json.find("\"type\":\"", j)) != std::string::npos && j < ae) {
        j += 8;
        const size_t te = json.find('"', j);
        const size_t a = json.find("\"addr\":\"", te);
        if (te == std::string::npos || a == std::string::npos || a > ae) break;
        const size_t aend = json.find('"', a + 8);
        vec += (vec.empty() ? "" : ",") + json.substr(j, te - j) + ":" + json.substr(a + 8, aend - a - 8);
        j = aend;
      }
      if (!vec.empty()) {
        host += (host.empty() ? "[" : ",[") + vec + "]";
      }
      i = ae;
    }
    return host;
  }

  // Monitor name -> rank, from `mon dump`.
  static std::map<std::string, int> parse_mon_ranks(const std::string& json) {
    std::map<std::string, int> out;
    size_t i = json.find("\"mons\":");
    const std::string rk = "\"rank\":";
    const std::string nk = "\"name\":\"";
    while (i != std::string::npos && (i = json.find(rk, i)) != std::string::npos) {
      i += rk.size();
      const int rank = std::atoi(json.c_str() + i);
      const size_t n = json.find(nk, i);
      if (n == std::string::npos) break;
      const size_t ns = n + nk.size();
      const size_t ne = json.find('"', ns);
      if (ne == std::string::npos) break;
      out[json.substr(ns, ne - ns)] = rank;
      i = ne;
    }
    return out;
  }

  // Opens p->h: a cluster handle on a context of its own, with the main
  // handle's identity, monitors and messenger settings, whose monitor
  // session is pinned to this monitor (mon_client_target_rank: it never
  // hunts for another one). Poller thread only.
  int open_session(Poller* p) {
    // The rank now (ranks move when a monitor is removed): ask every time.
    std::string json;
    if (mon_.mon_command("{\"prefix\": \"mon dump\", \"format\": \"json\"}", json) != 0) {
      return -ENOENT;
    }
    const auto ranks = parse_mon_ranks(json);
    const auto it = ranks.find(p->mon);
    if (it == ranks.end()) {
      return -ENOENT;
    }
    const std::string rank = std::to_string(it->second);
    // Every monitor of the monmap, so that the initial monmap has the same
    // ranks as the real one (both are ordered by address): the daemon's own
    // mon_host may name fewer.
    const std::string mon_host = parse_mon_host(json);
    if (mon_host.empty()) {
      return -ENOENT;
    }
    const std::string cluster = conf_str("cluster");
    const std::string name = conf_str("name");
    rados_t c = nullptr;
    int r = ::rados_create2(&c, cluster.empty() ? "ceph" : cluster.c_str(),
                            name.empty() ? "client.admin" : name.c_str(), 0);
    if (r < 0) {
      return r;
    }
    for (const char* o : {"keyring", "key", "keyfile", "auth_client_required",
                          "auth_supported",
                          "ms_client_mode", "ms_mon_client_mode", "ms_bind_ipv4", "ms_bind_ipv6",
                          "ms_bind_prefer_ipv4", "ms_type", "fsid"}) {
      const std::string v = conf_str(o);
      if (!v.empty()) {
        ::rados_conf_set(c, o, v.c_str());
      }
    }
    ::rados_conf_set(c, "mon_host", mon_host.c_str());
    ::rados_conf_set(c, "mon_client_target_rank", rank.c_str());
    ::rados_conf_set(c, "admin_socket", "");
    ::rados_conf_set(c, "log_to_file", "false");
    ::rados_conf_set(c, "log_to_stderr", "false");
    ::rados_conf_set(c, "err_to_stderr", "false");
    ::rados_conf_set(c, "client_mount_timeout", "5");
    // An answer older than the lease is of no use: never wait longer.
    ::rados_conf_set(c, "rados_mon_op_timeout", "5");
    if ((r = ::rados_connect(c)) < 0) {
      ::rados_shutdown(c);
      return r;
    }
    p->h = c;
    keepalive_sessions_opened_.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }

  void close_session(Poller* p, uint64_t retry_after_ms) {
    if (p->h) {
      ::rados_shutdown(p->h);
      p->h = nullptr;
    }
    p->failures = 0;
    p->next_open_ms = now_boot_ms() + retry_after_ms;
  }

  void maybe_open_session(Poller* p) {
    if (!p->h && now_boot_ms() >= p->next_open_ms && !debug_tell_keepalives_) {
      if (open_session(p) < 0) {
        p->next_open_ms = now_boot_ms() + 1000;
      }
    }
  }

  int ka_command(Poller* p, const std::string& cmd, std::string& out) {
    maybe_open_session(p);
    const char* cmds[1] = {cmd.c_str()};
    char* outbuf = nullptr;
    size_t outlen = 0;
    char* outs = nullptr;
    size_t outslen = 0;
    int r = 0;
    if (p->h) {
      r = ::rados_mon_command(p->h, cmds, 1, nullptr, 0, &outbuf, &outlen, &outs, &outslen);
      if (r < 0 && ++p->failures >= 3) {
        close_session(p, 0);  // e.g. a monitor that refuses: start over
      } else if (r >= 0) {
        p->failures = 0;
      }
    } else if (ka_cluster_) {
      // No session (yet): a tell command, which authenticates anew.
      r = ::rados_mon_command_target(ka_cluster_, p->mon.c_str(), cmds, 1, nullptr, 0,
                                     &outbuf, &outlen, &outs, &outslen);
    } else {
      return -ENOTCONN;
    }
    if (outbuf && outlen > 0) {
      out.assign(outbuf, outlen);
    }
    if (outbuf) ::rados_buffer_free(outbuf);
    if (outs) ::rados_buffer_free(outs);
    return r;
  }

  void poller_loop(Poller* p) {
    while (true) {
      {
        std::unique_lock<std::mutex> lk(p->mu);
        p->cv.wait_for(lk, std::chrono::milliseconds(keepalive_period_ms()),
                       [this, p]() { return p->poke || pollers_stop_flag(); });
        p->poke = false;
      }
      if (pollers_stop_flag() || stopping_.load(std::memory_order_acquire)) {
        return;
      }
      lease::KeepaliveRequest req;
      bool valid = false;
      bool member = false;
      {
        std::lock_guard<std::mutex> lk(lease_mu_);
        member = lease_->members().count(p->mon) > 0;
      }
      if (member) {
        maybe_open_session(p);  // also as a standby: ready when it is promoted
      }
      {
        std::lock_guard<std::mutex> lk(lease_mu_);
        if (!lease_->wants_keepalives() || !lease_->members().count(p->mon)) {
          if (p->h && !lease_->members().count(p->mon)) {
            close_session(p, 0);  // a removed monitor
          }
          continue;
        }
        req = lease_->request();
        valid = lease_->holds_majority(now_boot_ms());
      }
      std::ostringstream cmd;
      cmd << "{\"prefix\": \"tso keepalive\""
          << ", \"domain\": \"" << json_escape(cfg_.domain) << "\""
          << ", \"member_id\": \"" << json_escape(cfg_.member_id) << "\""
          << ", \"instance_id\": " << req.instance_id
          << ", \"epoch\": " << req.epoch
          << ", \"monmap_epoch\": " << req.monmap_epoch
          << ", \"lease_valid\": " << (valid ? "true" : "false")
          << ", \"format\": \"json\"}";
      std::string out;
      keepalives_sent_.fetch_add(1, std::memory_order_relaxed);
      const uint64_t send_ms = now_boot_ms();  // R3: before the keepalive leaves
      const auto t0 = std::chrono::steady_clock::now();
      const int r = ka_command(p, cmd.str(), out);
      const uint64_t recv_ms = now_boot_ms();
      if (r < 0) {
        keepalives_failed_.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      const uint64_t rtt_us = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - t0).count());
      keepalives_answered_.fetch_add(1, std::memory_order_relaxed);
      keepalive_rtt_sum_us_.fetch_add(rtt_us, std::memory_order_relaxed);
      keepalive_rtt_last_us_.store(rtt_us, std::memory_order_relaxed);
      DomainSnapshot snap;
      if (!parse_domain_json(out, snap)) {
        continue;
      }
      if (!lease::answer_names_monitor(p->mon, snap.mon_name)) {
        // Not (or not provably) the monitor we asked: the session's monitor
        // died and its handle found another one. Start over, pinned again.
        if (p->h) {
          close_session(p, 1000);
        }
        continue;
      }
      handle_answer(p->mon, req, send_ms, recv_ms, snap, /*keepalive=*/true);
    }
  }

  bool pollers_stop_flag() const { return pollers_stop_.load(std::memory_order_acquire); }

  // ---- start-up

  std::string conf_str(const char* name) const {
    std::string v;
    if (mon_.cxx) {
      mon_.cxx->conf_get(name, v);
    } else if (mon_.c) {
      char buf[256] = {0};
      if (::rados_conf_get(mon_.c, name, buf, sizeof(buf) - 1) == 0) {
        v = buf;
      }
    }
    return v;
  }

  uint64_t conf_u64(const char* name) const {
    const std::string v = conf_str(name);
    return v.empty() ? 0 : std::strtoull(v.c_str(), nullptr, 10);
  }

  // Fault injection for the tests (dev options of ceph-tso).
  void read_debug_options() {
    debug_drain_pause_ms_ = conf_u64("tso_debug_drain_pause_ms");
    debug_fail_mon_dump_.store(conf_u64("tso_debug_fail_mon_dump"), std::memory_order_relaxed);
    const std::string f = conf_str("tso_debug_fail_keepalive_handle");
    debug_fail_ka_handle_ = (f == "true" || f == "1");
    const std::string tk = conf_str("tso_debug_tell_keepalives");
    debug_tell_keepalives_ = (tk == "true" || tk == "1");
  }

  int open_keepalive_handle() {
    int r = 0;
    std::string why;
    rados_config_t cct = nullptr;
    if (mon_.cxx) {
      cct = mon_.cxx->cct();
    } else if (mon_.c) {
      cct = ::rados_cct(mon_.c);
    }
    if (debug_fail_ka_handle_) {
      r = -ENOTCONN;
      why = "tso_debug_fail_keepalive_handle";
    } else if (!cct) {
      r = -EINVAL;
      why = "no cluster handle";
    } else {
      rados_t c = nullptr;
      r = ::rados_create_with_context(&c, cct);
      if (r < 0) {
        why = "rados_create_with_context";
      } else if ((r = ::rados_connect(c)) < 0) {
        why = "rados_connect";
        ::rados_shutdown(c);
      } else {
        ka_cluster_ = c;
      }
    }
    if (r < 0) {
      std::lock_guard<std::mutex> lk(meta_mu_);
      start_error_ = "cannot open the cluster handle for keepalives (" + why +
                     "): " + std::string(::strerror(-r));
    }
    return r;
  }

  // The monmap to send the first keepalives to (`mon dump`); true once one
  // is known. Called by start() and, until it succeeds, by the lease thread.
  bool try_initial_monmap() {
    if (have_monmap_.load(std::memory_order_acquire)) {
      return true;
    }
    std::string json;
    uint64_t mm = 0;
    std::vector<std::string> names;
    int r = 0;
    if (debug_fail_mon_dump_.load(std::memory_order_relaxed) > 0) {
      debug_fail_mon_dump_.fetch_sub(1, std::memory_order_relaxed);
      r = -EIO;
    } else {
      r = mon_.mon_command("{\"prefix\": \"mon dump\", \"format\": \"json\"}", json);
    }
    if (r != 0 || !parse_mon_dump(json, mm, names)) {
      monmap_dump_failures_.fetch_add(1, std::memory_order_relaxed);
      return false;
    }

    std::lock_guard<std::mutex> lk(lease_mu_);
    lease_->observe_monmap(mm, names);
    have_monmap_.store(true, std::memory_order_release);
    ensure_pollers();
    poke_pollers();
    return true;
  }

  void wake_lease_thread() {
    {
      std::lock_guard<std::mutex> lk(lease_wait_mu_);
      lease_wake_ = true;
    }
    lease_cv_.notify_one();
  }

  // The lease's clock: arms the deadline when the quarantine ends, adopts an
  // epoch deferred while the lease was valid, and asks for the one-time
  // "quarantine done" report.
  void lease_loop() {
    uint64_t next_monmap_try_ms = 0;
    while (!stopping_.load(std::memory_order_acquire)) {
      if (!have_monmap_.load(std::memory_order_acquire) && now_boot_ms() >= next_monmap_try_ms) {
        if (!try_initial_monmap()) {
          next_monmap_try_ms = now_boot_ms() + 500;
        }
      }
      uint64_t wait_ms = 50;
      {
        std::lock_guard<std::mutex> lk(lease_mu_);
        const uint64_t now = now_boot_ms();
        if (auto q = lease_->quarantine_end(); q && *q > now) {
          wait_ms = std::min<uint64_t>(wait_ms, *q - now);
        }
      }
      {
        std::unique_lock<std::mutex> lk(lease_wait_mu_);
        lease_cv_.wait_for(lk, std::chrono::milliseconds(wait_ms), [this]() {
          return lease_wake_ || stopping_.load(std::memory_order_acquire);
        });
        lease_wake_ = false;
      }
      if (stopping_.load(std::memory_order_acquire)) {
        break;
      }
      std::lock_guard<std::mutex> lk(lease_mu_);
      const uint64_t now = now_boot_ms();
      const lease::Effect e = lease_->tick(now);
      after_effects(e, now);
      if (lease_->active() && !lease_->fenced() && lease_->quarantine_done(now) &&
          epoch_snap_ && epoch_snap_->epoch == lease_->epoch() &&
          !epoch_snap_->quarantine_done &&
          now >= last_qdone_req_ms_ + cfg_.heartbeat_ms) {
        last_qdone_req_ms_ = now;
        need_qdone_.store(lease_->epoch(), std::memory_order_release);
        wake_beacon();
      }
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
      } else if (need_qdone_.exchange(0, std::memory_order_acq_rel) > 0) {
        action = "quarantine_done";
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
    auto key_cache = std::make_unique<ClientKeyCache>();
    HmacKey kc;
    alignas(8) uint8_t wire_resp[kTsoV2WireSize + kMaxRedirectLen];
    std::unordered_map<int, ConnState> conns;
    std::vector<struct pollfd> pfds;
    uint64_t last_idle_sweep_ms = now_boot_ms();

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

      const uint64_t now_m = now_boot_ms();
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

          const AuthState* st = auth_.load(std::memory_order_acquire);
          GateCounts gc;
          while (!dead && !cs.close_after_flush &&
                 (cs.in_buf.size() - cs.in_off) >= kTsoReqWireSize) {
            const uint8_t* in = reinterpret_cast<const uint8_t*>(cs.in_buf.data() + cs.in_off);
            // Version 2 requests are 64 bytes on TCP too, version 1 ones 32.
            const size_t need = (in[4] == TSO_PROTO_VERSION_AUTH) ? kTsoV2WireSize : kTsoReqWireSize;
            if (cs.in_buf.size() - cs.in_off < need) {
              break;
            }
            TsoRequest req;
            uint64_t req_id = 0;
            const Gate g = gate_request(st, in, need, *key_cache, req, req_id, kc, gc);
            cs.in_off += need;
            if (g == GATE_DROP) {
              // A wrong tag: no answer, and the stream is not to be trusted.
              dead = true;
              break;
            }

            TsoResponse resp;
            std::string redir;
            if (g == GATE_SERVE_V1 || g == GATE_SERVE_V2) {
              handle_request(req, resp, redir, now_m);
            } else {
              resp.status = (g == GATE_KEY_UNKNOWN) ? TSO_ERR_KEY_UNKNOWN
                                                    : TSO_ERR_UNSUPPORTED_VERSION;
            }
            if (is_not_active_reply(resp)) {
              count_not_active(kTcpReplySlot, 1);
            }
            const size_t add_len =
                encode_reply(g, /*udp=*/false, st, req, req_id, kc, resp, redir, wire_resp);
            if ((cs.out_buf.size() - cs.out_off) + add_len > kMaxTcpOutBuf) {
              dead = true;
              break;
            }
            cs.out_buf.append(reinterpret_cast<const char*>(wire_resp), add_len);
            if (resp.status == TSO_ERR_BAD_REQ || resp.status == TSO_ERR_UNSUPPORTED_VERSION ||
                resp.status == TSO_ERR_KEY_UNKNOWN) {
              // Close TCP connection after flushing error to prevent stream desync.
              cs.close_after_flush = true;
              break;
            }
          }
          count_gate(kTcpReplySlot, gc);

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
    // Room for a version 2 request; a version 1 request is the first 40 bytes.
    alignas(8) uint8_t rx_wire[VLEN][kTsoV2WireSize];
    TsoRequest rx_reqs[VLEN];
    uint64_t rx_req_ids[VLEN];
    Gate rx_gate[VLEN];
    HmacKey rx_kc[VLEN];  // version 2: the client key to answer with
    size_t rx_lens[VLEN];
    struct sockaddr_storage rx_addrs[VLEN];
    socklen_t rx_addrlens[VLEN];
    auto key_cache = std::make_unique<ClientKeyCache>();

    alignas(8) uint8_t tx_wire[VLEN][kTsoV2WireSize + kMaxRedirectLen];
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
      rx_iovs[i].iov_len = kTsoV2WireSize;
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
            ssize_t rn = ::recvfrom(ufd, rx_wire[n], kTsoV2WireSize, MSG_DONTWAIT,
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
          const uint64_t batch_now_m = now_boot_ms();
          const uint64_t batch_phys = now_wall_ms() << 18;
          const uint64_t ep = active_epoch_.load(std::memory_order_acquire);
          const uint64_t dl = lease_deadline_ms_.load(std::memory_order_acquire);
          const uint64_t batch_upper = upper_ts_.load(std::memory_order_acquire);
          const bool leader_ok = (!stopping_.load(std::memory_order_acquire) &&
                                  ep > 0 && dl > 0 && batch_now_m < dl);

          // Authentication gate: one look at the auth state per batch; a
          // packet that fails it is dropped here (or answered by the fallback
          // path below with the refusal) and never reaches an allocation.
          const AuthState* st = auth_.load(std::memory_order_acquire);
          GateCounts gc;
          for (int i = 0; i < n; ++i) {
            rx_gate[i] = rx_lens[i] >= kTsoUdpReqWireSize
                             ? gate_request(st, rx_wire[i], rx_lens[i], *key_cache, rx_reqs[i],
                                            rx_req_ids[i], rx_kc[i], gc)
                             : GATE_DROP;
          }
          count_gate(slot, gc);

          int tx_cnt = 0;
          auto push_tx = [&](int src_i, const TsoResponse& resp, const std::string& rd) {
            const size_t len = encode_reply(rx_gate[src_i], /*udp=*/true, st, rx_reqs[src_i],
                                            rx_req_ids[src_i], rx_kc[src_i], resp, rd,
                                            tx_wire[tx_cnt]);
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
            TsoResponse resp{};
            if (rx_gate[i] == GATE_SERVE_V1 || rx_gate[i] == GATE_SERVE_V2) {
              handle_request(rx_reqs[i], resp, redir, batch_now_m, batch_phys);
            } else {
              redir.clear();
              resp.magic = TSO_MAGIC;
              resp.status = (rx_gate[i] == GATE_KEY_UNKNOWN) ? TSO_ERR_KEY_UNKNOWN
                                                             : TSO_ERR_UNSUPPORTED_VERSION;
            }
            not_active += is_not_active_reply(resp);
            push_tx(i, resp, redir);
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
              if (rx_gate[i] == GATE_DROP) {
                continue;
              }
              const TsoRequest& rq = rx_reqs[i];
              const bool servable = (rx_gate[i] == GATE_SERVE_V1 || rx_gate[i] == GATE_SERVE_V2) &&
                                    rq.magic == TSO_MAGIC;
              if (servable &&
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
              } else if (servable &&
                         rq.expected_epoch <= ep &&
                         rq.op == TSO_OP_ALLOC_READ_TS &&
                         min_ts_acceptable(rq.min_ts, batch_upper, batch_phys)) {
                read_idx[n_read++] = i;
                if (rq.min_ts > 0 && rq.min_ts + 1 > read_max_floor) {
                  read_max_floor = rq.min_ts + 1;
                }
              } else if (servable &&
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
                  TsoResponse ur{};
                  ur.status = TSO_OK;
                  ur.count = b;
                  ur.epoch = ep;
                  ur.base_val = cursor;
                  ur.upper_val = upper;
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
                  TsoResponse ur{};
                  ur.status = TSO_OK;
                  ur.count = 1;
                  ur.epoch = ep;
                  ur.base_val = read_ts;
                  ur.upper_val = upper;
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
                  TsoResponse ur{};
                  ur.status = TSO_OK;
                  ur.count = b;
                  ur.epoch = ep;
                  ur.base_val = cursor;
                  ur.upper_val = upper;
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
              if (rx_gate[i] == GATE_DROP) continue;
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

  // The majority lease (lease_mu_ guards lease_, epoch_snap_,
  // last_auth_required_, last_qdone_req_ms_). Lock order: lease_mu_, then
  // pollers_mu_, then a Poller's mu, then meta_mu_ / beacon_mu_.
  mutable std::mutex lease_mu_;
  std::optional<lease::DaemonLease> lease_;
  std::optional<DomainSnapshot> epoch_snap_;   // newest state of the lease's epoch
  bool last_auth_required_ = false;
  uint64_t last_qdone_req_ms_ = 0;
  std::atomic<uint64_t> need_qdone_{0};       // epoch whose quarantine end to report
  lease::NewestMap newest_map_;                // newest TSO map version seen (lease_mu_)
  std::atomic<bool> have_monmap_{false};
  std::atomic<uint64_t> monmap_dump_failures_{0};
  std::string start_error_;                    // meta_mu_
  uint64_t debug_drain_pause_ms_ = 0;
  std::atomic<uint64_t> debug_fail_mon_dump_{0};
  bool debug_fail_ka_handle_ = false;
  std::atomic<bool> yield_done_{false};       // the yield's `done` (R6)
  rados_t ka_cluster_ = nullptr;
  std::atomic<uint64_t> keepalive_sessions_opened_{0};
  bool debug_tell_keepalives_ = false;  // keepalives as tell commands (the old way)
  std::mutex pollers_mu_;
  std::map<std::string, std::unique_ptr<Poller>> pollers_;
  std::atomic<bool> pollers_stop_{false};
  std::thread lease_thread_;
  std::mutex lease_wait_mu_;
  std::condition_variable lease_cv_;
  bool lease_wake_ = false;
  std::atomic<uint64_t> keepalives_sent_{0};
  std::atomic<uint64_t> keepalives_failed_{0};
  std::atomic<uint64_t> keepalives_answered_{0};
  std::atomic<uint64_t> keepalive_rtt_sum_us_{0};
  std::atomic<uint64_t> keepalive_rtt_last_us_{0};

  std::atomic<const AuthState*> auth_{nullptr};
  std::mutex auth_mu_;  // auth_history_
  std::vector<std::unique_ptr<AuthState>> auth_history_;
  uint64_t key_serial_ = 0;  // beacon thread

 public:
  // Counters for ceph-tso's perf counters, kept off the allocation path:
  // requests that are refused are counted by the thread that answers them,
  // in a cache line of its own, with a plain store (one writer per slot, the
  // local_alloc_*() calls excepted); the rest is counted by the beacon thread.
  static constexpr size_t kTcpReplySlot = 32;   // UDP threads use 0..31
  static constexpr size_t kLocalReplySlot = 33;
  struct alignas(64) ReplySlot {
    std::atomic<uint64_t> not_active{0};
    std::atomic<uint64_t> auth_ok{0};
    std::atomic<uint64_t> auth_bad_tag{0};
    std::atomic<uint64_t> auth_unknown_key{0};
    std::atomic<uint64_t> auth_v1_refused{0};
    std::atomic<uint64_t> auth_v2_refused{0};
  };
  ReplySlot reply_slots_[34];

  static bool is_not_active_reply(const TsoResponse& r) {
    return r.status == TSO_NOT_LEADER || r.status == TSO_LEASE_EXPIRED;
  }
  // One writer per slot (UDP thread, TCP thread): plain stores.
  void count_gate(size_t slot, const GateCounts& gc) {
    auto add = [](std::atomic<uint64_t>& c, uint64_t n) {
      if (n) c.store(c.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
    };
    ReplySlot& r = reply_slots_[slot];
    add(r.auth_ok, gc.ok);
    add(r.auth_bad_tag, gc.bad_tag);
    add(r.auth_unknown_key, gc.unknown_key);
    add(r.auth_v1_refused, gc.v1_refused);
    add(r.auth_v2_refused, gc.v2_refused);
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
std::string Server::start_error() const { return impl_->start_error(); }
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
