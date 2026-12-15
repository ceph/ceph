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
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace rados::tso {

using namespace detail;

namespace {

constexpr uint32_t kMaxTcpCoalesceBatch = 4096;

std::atomic<uint64_t> g_next_client_id{1};

struct CachedUdpSock {
  int fd = -1;
  uint64_t leader_gen = 0;
  uint64_t req_seq = 0;
  uint64_t last_used = 0;
  size_t addr_attempt = 0;
};

struct ThreadUdpCache {
  static constexpr size_t MAX_ENTRIES = 16;
  std::unordered_map<uint64_t, CachedUdpSock> entries;
  uint64_t use_clock = 0;

  ~ThreadUdpCache() {
    for (auto& [_, e] : entries) {
      if (e.fd >= 0) {
        ::close(e.fd);
      }
    }
  }

  CachedUdpSock& get(uint64_t client_id) {
    ++use_clock;
    auto it = entries.find(client_id);
    if (it != entries.end()) {
      it->second.last_used = use_clock;
      return it->second;
    }
    if (entries.size() >= MAX_ENTRIES) {
      // True LRU eviction instead of arbitrary unordered_map::begin()
      auto victim = entries.begin();
      for (auto scan = entries.begin(); scan != entries.end(); ++scan) {
        if (scan->second.last_used < victim->second.last_used) {
          victim = scan;
        }
      }
      if (victim->second.fd >= 0) {
        ::close(victim->second.fd);
      }
      entries.erase(victim);
    }
    CachedUdpSock fresh;
    fresh.last_used = use_clock;
    return entries.emplace(client_id, fresh).first->second;
  }

  void erase_entry(uint64_t client_id) {
    auto it = entries.find(client_id);
    if (it != entries.end()) {
      if (it->second.fd >= 0) {
        ::close(it->second.fd);
      }
      entries.erase(it);
    }
  }
};

ThreadUdpCache& tls_udp_cache() {
  thread_local ThreadUdpCache cache;
  return cache;
}

} // anonymous namespace

namespace detail {

struct ClientCore {
  ClientCore(MonChannel mon, ClientConfig cfg)
      : mon_(mon),
        cfg_(std::move(cfg)),
        client_id_(g_next_client_id.fetch_add(1, std::memory_order_relaxed)),
        local_server_(cfg_.local_server) {
    if (cfg_.domain.empty()) {
      cfg_.domain = "default";
    }
    if (cfg_.failover_timeout_ms == 0) {
      cfg_.failover_timeout_ms = 30000;
    }
    if (cfg_.auth_off_recheck_ms < kAuthRefreshIntervalMs) {
      cfg_.auth_off_recheck_ms = kAuthRefreshIntervalMs;
    }
    if (cfg_.rpc_timeout_ms == 0) {
      cfg_.rpc_timeout_ms = 100;
    }
  }

  ~ClientCore() {
    tls_udp_cache().erase_entry(client_id_);
    std::lock_guard<std::mutex> lk(tcp_mu_);
    close_tcp_sock_locked();
  }

  void set_local_server(Server* srv) {
    local_server_.store(srv, std::memory_order_release);
  }

  int alloc_ts(uint64_t& out_ts, uint64_t min_ts) {
    uint32_t got = 0;
    return alloc_ts_batch(1, out_ts, got, min_ts, nullptr);
  }

  int alloc_ts_batch(uint32_t batch_size,
                     uint64_t& out_base_ts,
                     uint32_t& out_count,
                     uint64_t min_ts,
                     uint64_t* out_epoch) {
    if (min_ts >= kMaxSafeTsoStamp) {
      return -EINVAL;
    }
    batch_size = std::max<uint32_t>(1, std::min<uint32_t>(batch_size, kMaxAllocBatch));
    const uint64_t call_floor = std::max(min_ts, last_seen_ts_.load(std::memory_order_acquire));
    const uint64_t call_min_epoch = max_seen_epoch_.load(std::memory_order_acquire);

    if (try_local_alloc(TSO_OP_ALLOC_TS, batch_size, call_floor, call_min_epoch,
                        out_base_ts, out_count, out_epoch)) {
      return 0;
    }

    if (cfg_.transport == Transport::UDP) {
      return do_udp_rpc(TSO_OP_ALLOC_TS, batch_size, call_floor, call_min_epoch,
                        out_base_ts, out_count, out_epoch);
    }

    // P0-3: Bypass TCP coalescer for large batches (>= kMaxTcpCoalesceBatch)
    if (cfg_.coalesce_tcp && out_epoch == nullptr && batch_size < kMaxTcpCoalesceBatch) {
      uint64_t val = 0;
      int rc = alloc_tcp_coalesced(TSO_OP_ALLOC_TS, batch_size, call_floor, call_min_epoch, val);
      if (rc == 0) {
        out_base_ts = val;
        out_count = batch_size;
      }
      return rc;
    }

    std::lock_guard<std::mutex> lk(tcp_mu_);
    return do_tcp_rpc_locked(TSO_OP_ALLOC_TS, batch_size, call_floor, call_min_epoch,
                             out_base_ts, out_count, out_epoch);
  }

  int alloc_read_ts(uint64_t& out_ts, uint64_t min_ts) {
    if (min_ts >= kMaxSafeTsoStamp) {
      return -EINVAL;
    }
    const uint64_t call_floor = std::max(min_ts, last_seen_ts_.load(std::memory_order_acquire));
    const uint64_t call_min_epoch = max_seen_epoch_.load(std::memory_order_acquire);

    uint32_t got = 0;
    if (try_local_alloc(TSO_OP_ALLOC_READ_TS, 1, call_floor, call_min_epoch,
                        out_ts, got, nullptr)) {
      read_ts_allocs_.fetch_add(1, std::memory_order_relaxed);
      return 0;
    }

    int rc = 0;
    if (cfg_.transport == Transport::UDP) {
      rc = do_udp_rpc(TSO_OP_ALLOC_READ_TS, 1, call_floor, call_min_epoch,
                      out_ts, got, nullptr);
    } else {
      std::lock_guard<std::mutex> lk(tcp_mu_);
      rc = do_tcp_rpc_locked(TSO_OP_ALLOC_READ_TS, 1, call_floor, call_min_epoch,
                             out_ts, got, nullptr);
    }
    if (rc == 0) {
      read_ts_allocs_.fetch_add(1, std::memory_order_relaxed);
    }
    return rc;
  }

  int alloc_seq(uint64_t& out_base_seq, uint32_t batch_size, uint64_t* out_epoch) {
    // There is no out_count: the caller is told it owns exactly
    // [out_base_seq, out_base_seq + batch_size).  The sequencer grants at most
    // kMaxAllocBatch tokens per request, so clamping here (as alloc_ts_batch
    // does, which reports the count) would hand overlapping ranges to
    // consecutive callers.  Refuse instead.
    if (batch_size > kMaxAllocBatch) {
      return -EINVAL;
    }
    batch_size = std::max<uint32_t>(1, batch_size);
    const uint64_t call_floor = last_seen_seq_.load(std::memory_order_acquire);
    const uint64_t call_min_epoch = max_seen_epoch_.load(std::memory_order_acquire);

    uint32_t got = 0;
    // A grant smaller than requested must never be reported as success.
    auto exact = [&](int rc) { return (rc == 0 && got != batch_size) ? -EIO : rc; };
    if (try_local_alloc(TSO_OP_ALLOC_SEQ, batch_size, call_floor, call_min_epoch,
                        out_base_seq, got, out_epoch)) {
      return exact(0);
    }

    if (cfg_.transport == Transport::UDP) {
      return exact(do_udp_rpc(TSO_OP_ALLOC_SEQ, batch_size, call_floor, call_min_epoch,
                              out_base_seq, got, out_epoch));
    }

    // P0-3: Bypass TCP coalescer for large batches (>= kMaxTcpCoalesceBatch)
    if (cfg_.coalesce_tcp && out_epoch == nullptr && batch_size < kMaxTcpCoalesceBatch) {
      return alloc_tcp_coalesced(TSO_OP_ALLOC_SEQ, batch_size, call_floor, call_min_epoch,
                                 out_base_seq);
    }

    std::lock_guard<std::mutex> lk(tcp_mu_);
    return exact(do_tcp_rpc_locked(TSO_OP_ALLOC_SEQ, batch_size, call_floor, call_min_epoch,
                                   out_base_seq, got, out_epoch));
  }

  int query_status(DomainSnapshot& out) {
    return mon_query_status(mon_, cfg_.domain, out);
  }

  ClientStats stats() const {
    ClientStats s;
    s.local_allocs = local_allocs_.load(std::memory_order_relaxed);
    s.remote_rpcs = remote_rpcs_.load(std::memory_order_relaxed);
    s.remote_allocs = remote_allocs_.load(std::memory_order_relaxed);
    s.read_ts_allocs = read_ts_allocs_.load(std::memory_order_relaxed);
    s.redirects = redirects_.load(std::memory_order_relaxed);
    s.mon_refreshes = mon_refreshes_.load(std::memory_order_relaxed);
    s.last_epoch = max_seen_epoch_.load(std::memory_order_relaxed);
    s.auth_required = auth_mode_.load(std::memory_order_acquire) == AUTH_ON;
    if (const ClientAuthKey* k = auth_key_.load(std::memory_order_acquire)) {
      s.auth_key_id = k->key_id;
      s.auth_client_id = k->client_id;
    }
    s.auth_rpcs = auth_rpcs_.load(std::memory_order_relaxed);
    s.auth_rejected_replies = auth_rejected_.load(std::memory_order_relaxed);
    s.auth_hint_refreshes = auth_hint_refreshes_.load(std::memory_order_relaxed);
    s.auth_mode_rechecks = auth_mode_rechecks_.load(std::memory_order_relaxed);
    s.auth_key_fetches = auth_key_fetches_.load(std::memory_order_relaxed);
    s.auth_key_fetch_failures = auth_key_fetch_failures_.load(std::memory_order_relaxed);
    std::lock_guard<std::mutex> lk(leader_mu_);
    s.leader_addr = leader_addr_;
    s.auth_last_error = auth_last_error_;
    s.auth_last_error_str = auth_last_error_str_;
    return s;
  }

 private:
  struct BatchWaiter {
    TsoOp op;
    uint32_t count;
    uint64_t min_ts;
    uint64_t min_epoch;
    bool done = false;
    int rc = 0;
    uint64_t result = 0;
  };

  static bool check_reply_bounds(uint64_t base_val,
                                 uint32_t count,
                                 uint32_t max_count,
                                 uint64_t call_floor) {
    if (count == 0 || count > max_count) {
      return false;
    }
    if (base_val <= call_floor) {
      return false;
    }
    if (base_val > std::numeric_limits<uint64_t>::max() - static_cast<uint64_t>(count - 1)) {
      return false;
    }
    return true;
  }

  bool try_local_alloc(TsoOp op,
                       uint32_t batch_size,
                       uint64_t call_floor,
                       uint64_t call_min_epoch,
                       uint64_t& out_base,
                       uint32_t& out_count,
                       uint64_t* out_epoch) {
    Server* srv = local_server_.load(std::memory_order_acquire);
    // L-3: Verify local_server matches this client's configured domain!
    if (!srv || srv->domain() != cfg_.domain || !srv->is_active_leader()) {
      return false;
    }
    uint64_t base = 0;
    uint32_t count = 1;
    uint64_t epoch = 0;
    int r = -EAGAIN;
    if (op == TSO_OP_ALLOC_TS) {
      r = srv->local_alloc_ts(batch_size, call_floor, call_min_epoch, base, count, epoch);
    } else if (op == TSO_OP_ALLOC_READ_TS) {
      r = srv->local_alloc_read_ts(call_floor, call_min_epoch, base, epoch);
      count = 1;
    } else if (op == TSO_OP_ALLOC_SEQ) {
      r = srv->local_alloc_seq(batch_size, call_min_epoch, base, count, epoch);
    }
    // P1-1: Strict > call_floor for ALL ops including alloc_read_ts
    if (r != 0 || epoch < call_min_epoch ||
        !check_reply_bounds(base, count, batch_size, call_floor)) {
      return false;
    }
    atomic_fetch_max(max_seen_epoch_, epoch);
    if (op == TSO_OP_ALLOC_SEQ) {
      atomic_fetch_max(last_seen_seq_, base + count - 1);
    } else {
      atomic_fetch_max(last_seen_ts_, base + count - 1);
    }
    local_allocs_.fetch_add(count, std::memory_order_relaxed);
    out_base = base;
    out_count = count;
    if (out_epoch) *out_epoch = epoch;
    return true;
  }

  // ---- Authentication (protocol version 2) ----------------------------------
  //
  // The domain's mode comes with every domain state read from the monitor;
  // the client key K_c from `tso client-key`. Both are published for the
  // lock-free hot path: auth_mode_ as an atomic, the key as a pointer to an
  // immutable ClientAuthKey that is kept until the client goes away (a new
  // one is made only when the key really changes, i.e. per rotation).
  enum AuthMode : int { AUTH_UNKNOWN = 0, AUTH_OFF = 1, AUTH_ON = 2 };
  static constexpr uint64_t kAuthRefreshIntervalMs = 1000;

  struct ClientAuthKey {
    uint64_t key_id = 0;
    uint64_t client_id = 0;
    uint8_t raw[kTsoKeyLen] = {};
    HmacKey kc;
    ~ClientAuthKey() { OPENSSL_cleanse(this, sizeof(*this)); }
  };

  void record_auth_error_locked(int r, std::string msg) {
    auth_last_error_ = r;
    auth_last_error_str_ = std::move(msg);
    auth_key_fetch_failures_.fetch_add(1, std::memory_order_relaxed);
  }

  // Fetches this client's key from the monitor (under leader_mu_).
  int fetch_key_locked() {
    last_key_fetch_ms_ = now_mono_ms();
    DomainAuth a;
    std::string status;
    int r = mon_fetch_client_key(mon_, cfg_.domain, a, &status);
    if (r < 0) {
      record_auth_error_locked(r, status.empty() ? "tso client-key failed" : status);
      return r;
    }
    auth_key_fetches_.fetch_add(1, std::memory_order_relaxed);
    auth_last_error_ = 0;
    auth_last_error_str_.clear();
    const ClientAuthKey* cur = auth_key_.load(std::memory_order_acquire);
    if (cur && cur->key_id == a.key_id && cur->client_id == a.client_id &&
        std::memcmp(cur->raw, a.client_key, kTsoKeyLen) == 0) {
      return 0;
    }
    auto k = std::make_unique<ClientAuthKey>();
    k->key_id = a.key_id;
    k->client_id = a.client_id;
    std::memcpy(k->raw, a.client_key, kTsoKeyLen);
    hmac_key_init(k->kc, a.client_key, kTsoKeyLen);
    auth_key_.store(k.get(), std::memory_order_release);
    auth_keys_.push_back(std::move(k));
    return 0;
  }

  // The authentication part of a domain state read from the monitor (under
  // leader_mu_). refetch_key: fetch the key even if its id did not change (at
  // most once per kAuthRefreshIntervalMs): a domain removed and created again
  // starts its key ids over.
  void apply_auth_snapshot_locked(const DomainSnapshot& snap, bool refetch_key) {
    last_mode_read_ms_.store(now_mono_ms(), std::memory_order_release);
    if (!snap.auth_required) {
      auth_mode_.store(AUTH_OFF, std::memory_order_release);
      return;
    }
    auth_mode_.store(AUTH_ON, std::memory_order_release);
    const ClientAuthKey* k = auth_key_.load(std::memory_order_acquire);
    const uint64_t now_m = now_mono_ms();
    const bool stale = !k || k->key_id != snap.auth_key_id;
    if (stale || (refetch_key && now_m - last_key_fetch_ms_ >= kAuthRefreshIntervalMs)) {
      fetch_key_locked();
    }
  }

  // The key to tag requests with in AUTH_ON mode; fetched if there is none.
  // A client that cannot get one fails with the monitor's error (asking the
  // monitor again at most once per kAuthRefreshIntervalMs).
  int get_client_key(const ClientAuthKey*& out) {
    out = auth_key_.load(std::memory_order_acquire);
    if (out) return 0;
    std::lock_guard<std::mutex> lk(leader_mu_);
    out = auth_key_.load(std::memory_order_acquire);
    if (out) return 0;
    if (auth_last_error_ != 0 && now_mono_ms() - last_key_fetch_ms_ < kAuthRefreshIntervalMs) {
      return auth_last_error_;
    }
    int r = fetch_key_locked();
    out = auth_key_.load(std::memory_order_acquire);
    return out ? 0 : (r < 0 ? r : -EIO);
  }

  // A verified reply says the daemon's current key id is newer than ours.
  void maybe_rekey(uint64_t daemon_key_id) {
    std::lock_guard<std::mutex> lk(leader_mu_);
    const ClientAuthKey* k = auth_key_.load(std::memory_order_acquire);
    if (k && k->key_id >= daemon_key_id) return;
    if (now_mono_ms() - last_key_fetch_ms_ < kAuthRefreshIntervalMs) return;
    fetch_key_locked();
  }

  // A reply that was not acted upon (not authenticated, or refusing our
  // protocol version). Its only use: re-read the domain state and the key
  // from the monitor, at most once per kAuthRefreshIntervalMs.
  void auth_hint() {
    const uint64_t now_m = now_mono_ms();
    uint64_t last = last_hint_ms_.load(std::memory_order_relaxed);
    if (last != 0 && now_m - last < kAuthRefreshIntervalMs) return;
    if (!last_hint_ms_.compare_exchange_strong(last, now_m, std::memory_order_acq_rel)) return;
    auth_hint_refreshes_.fetch_add(1, std::memory_order_relaxed);
    std::string addr;
    uint64_t gen = 0;
    ensure_leader_or_refresh(leader_gen_.load(std::memory_order_acquire), "",
                             /*force_mon_refresh=*/true, addr, gen, /*refetch_key=*/true);
  }

  // In AUTH_OFF mode: whether the domain state was last read from the
  // monitor more than cfg_.auth_off_recheck_ms ago; if so, one caller (at
  // most once per kAuthRefreshIntervalMs) re-reads it and returns true. This
  // is what bounds how long a running client keeps speaking version 1 after
  // `tso config <domain> auth_required=true` when something between it and
  // the daemon suppresses the daemon's refusals. waited_ms receives how long
  // the re-read took, when one was made.
  bool recheck_auth_off(uint64_t* waited_ms = nullptr) {
    const uint64_t now_m = now_mono_ms();
    const uint64_t last = last_mode_read_ms_.load(std::memory_order_acquire);
    if (now_m < last || now_m - last < cfg_.auth_off_recheck_ms) {
      return false;
    }
    // One re-read at a time. The monitors answer `tso status` only while they
    // have a quorum, so during an election (or for as long as the quorum is
    // lost, with rados_mon_op_timeout unset) the caller that makes the
    // re-read waits. Callers that find it in flight go on in version 1
    // instead of queueing up behind it, one more every second.
    if (mode_recheck_busy_.load(std::memory_order_acquire)) return false;
    uint64_t claim = mode_recheck_claim_ms_.load(std::memory_order_relaxed);
    if (claim != 0 && (now_m < claim || now_m - claim < kAuthRefreshIntervalMs)) return false;
    if (mode_recheck_busy_.exchange(true, std::memory_order_acq_rel)) return false;
    struct Release {
      std::atomic<bool>& busy;
      ~Release() { busy.store(false, std::memory_order_release); }
    } release{mode_recheck_busy_};
    if (!mode_recheck_claim_ms_.compare_exchange_strong(claim, now_m, std::memory_order_acq_rel)) {
      return false;
    }
    auth_mode_rechecks_.fetch_add(1, std::memory_order_relaxed);
    std::string addr;
    uint64_t gen = 0;
    ensure_leader_or_refresh(leader_gen_.load(std::memory_order_acquire), "",
                             /*force_mon_refresh=*/true, addr, gen);
    if (waited_ms) *waited_ms = now_mono_ms() - now_m;
    return true;
  }

  // A reply refusing the protocol version we spoke (TSO_ERR_UNSUPPORTED_VERSION:
  // the domain's mode changed) or our key (TSO_ERR_KEY_UNKNOWN: it was
  // rotated twice): re-read both from the monitor and retry. Returns 1 if the
  // caller should retry.
  int on_refused_version(const TsoResponse& resp) {
    if (resp.status != TSO_ERR_UNSUPPORTED_VERSION && resp.status != TSO_ERR_KEY_UNKNOWN) {
      return 0;
    }
    auth_hint();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    return 1;
  }

  // Request bytes for one attempt: version 2 (64 bytes, tagged) with a key,
  // else version 1 (UDP: 40 bytes with the request id; TCP: 32 without).
  static size_t build_request(TsoOp op, uint32_t batch_size, uint64_t expected_epoch,
                              uint64_t min_ts, uint64_t req_id, bool udp,
                              const ClientAuthKey* ak, uint8_t out[kTsoV2WireSize]) {
    TsoRequest req{};
    req.magic = TSO_MAGIC;
    req.version = TSO_PROTO_VERSION;
    req.op = static_cast<uint8_t>(op);
    req.batch_size = batch_size;
    req.expected_epoch = expected_epoch;
    req.min_ts = min_ts;
    if (ak) {
      TsoV2Request v;
      v.req = req;
      v.req.version = TSO_PROTO_VERSION_AUTH;
      v.req.reserved = static_cast<uint32_t>(ak->key_id);
      v.req_id = req_id;
      v.client_id = ak->client_id;
      encode_v2_request(v, out);
      sign_request(ak->kc, out);
      return kTsoV2WireSize;
    }
    if (udp) {
      TsoUdpRequest u;
      u.req = req;
      u.req_id = req_id;
      encode_udp_request(u, out);
      return kTsoUdpReqWireSize;
    }
    encode_request(req, out);
    return kTsoReqWireSize;
  }

  static bool accept_v2_reply(const ClientAuthKey& ak, TsoOp op, uint64_t req_id,
                              const uint8_t* buf, size_t len,
                              TsoResponse& resp, std::string& redir) {
    return check_v2_reply(ak.kc, static_cast<uint8_t>(op), req_id, buf, len, resp, redir);
  }

  void get_leader_snapshot(std::string& addr_out, uint64_t& gen_out) const {
    std::lock_guard<std::mutex> lk(leader_mu_);
    addr_out = leader_addr_;
    gen_out = leader_gen_.load(std::memory_order_acquire);
  }

  // Single-flight leader update: if another thread already bumped leader_gen_, skip MON round-trip.
  bool ensure_leader_or_refresh(uint64_t seen_gen,
                                const std::string& redirect_hint,
                                bool force_mon_refresh,
                                std::string& addr_out,
                                uint64_t& gen_out,
                                bool refetch_key = false) {
    std::lock_guard<std::mutex> lk(leader_mu_);
    uint64_t cur_gen = leader_gen_.load(std::memory_order_acquire);
    if (!force_mon_refresh && cur_gen != seen_gen && !leader_addr_.empty()) {
      addr_out = leader_addr_;
      gen_out = cur_gen;
      return true;
    }
    if (!force_mon_refresh && !redirect_hint.empty() && redirect_hint != leader_addr_) {
      leader_addr_ = redirect_hint;
      cur_gen = leader_gen_.fetch_add(1, std::memory_order_acq_rel) + 1;
      addr_out = leader_addr_;
      gen_out = cur_gen;
      return true;
    }
    if (!force_mon_refresh && !leader_addr_.empty() && seen_gen == 0) {
      addr_out = leader_addr_;
      gen_out = cur_gen;
      return true;
    }

    const uint64_t now_m = now_mono_ms();
    if (force_mon_refresh && last_mon_refresh_ms_ > 0 &&
        now_m - last_mon_refresh_ms_ < mon_refresh_interval_ms_) {
      // Rate-limit repeated MON refreshes (e.g. instant ECONNREFUSED during SIGKILL failover,
      // or TSO_LEASE_EXPIRED from a new active in its quarantine) so a client cannot storm
      // ceph-mon while it waits: see the back-off below.
      addr_out = leader_addr_;
      gen_out = cur_gen;
      return !leader_addr_.empty();
    }

    last_mon_refresh_ms_ = now_m;
    mon_refreshes_.fetch_add(1, std::memory_order_relaxed);
    DomainSnapshot snap;
    if (mon_query_status(mon_, cfg_.domain, snap) != 0) {
      addr_out.clear();
      gen_out = cur_gen;
      return false;
    }
    if (snap.epoch > 0) {
      atomic_fetch_max(max_seen_epoch_, snap.epoch);
    }
    // While the monitors' answer stays the same (the active has died and is
    // not replaced yet, or a new active waits out its quarantine, up to two
    // lease TTLs), ask them half as often each time, down to once per 200 ms;
    // as often as every 25 ms again once the answer changes. A daemon in its
    // quarantine is retried by the request loops on their own (every 50 ms),
    // without asking the monitors.
    if (snap.epoch == last_refresh_epoch_ && snap.active_addr == last_refresh_addr_) {
      mon_refresh_interval_ms_ = std::min<uint64_t>(mon_refresh_interval_ms_ * 2, kMonRefreshMaxMs);
    } else {
      mon_refresh_interval_ms_ = kMonRefreshMinMs;
      last_refresh_epoch_ = snap.epoch;
      last_refresh_addr_ = snap.active_addr;
    }
    apply_auth_snapshot_locked(snap, refetch_key);
    if (snap.active_addr != leader_addr_) {
      leader_addr_ = snap.active_addr;
      cur_gen = leader_gen_.fetch_add(1, std::memory_order_acq_rel) + 1;
    } else if (cur_gen == 0 && !leader_addr_.empty()) {
      cur_gen = leader_gen_.fetch_add(1, std::memory_order_acq_rel) + 1;
    }
    addr_out = leader_addr_;
    gen_out = cur_gen;
    return !leader_addr_.empty();
  }

  // Zero-mutex hot-path UDP RPC using thread-local connected UDP socket.
  int do_udp_rpc(TsoOp op,
                 uint32_t batch_size,
                 uint64_t call_floor,
                 uint64_t call_min_epoch,
                 uint64_t& out_base,
                 uint32_t& out_count,
                 uint64_t* out_epoch) {
    uint64_t deadline = now_mono_ms() + cfg_.failover_timeout_ms;
    int empty_mon_polls = 0;
    int consecutive_redirects = 0;
    int consecutive_udp_timeouts = 0;
    bool refreshed_on_bad_req = false;
    auto& cache = tls_udp_cache();
    CachedUdpSock& sock = cache.get(client_id_);

    while (now_mono_ms() < deadline) {
      if (try_local_alloc(op, batch_size, call_floor, call_min_epoch,
                          out_base, out_count, out_epoch)) {
        return 0;
      }

      uint64_t cur_gen = leader_gen_.load(std::memory_order_acquire);
      if (sock.fd < 0 || sock.leader_gen != cur_gen || cur_gen == 0) {
        if (sock.fd >= 0) {
          ::close(sock.fd);
          sock.fd = -1;
        }
        std::string addr;
        uint64_t gen = 0;
        if (cur_gen == 0) {
          if (!ensure_leader_or_refresh(0, "", /*force_mon_refresh=*/true, addr, gen)) {
            if (max_seen_epoch_.load(std::memory_order_acquire) == 0 && ++empty_mon_polls >= 3) {
              return -ENOENT;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
          }
        } else {
          get_leader_snapshot(addr, gen);
          if (addr.empty()) {
            if (!ensure_leader_or_refresh(gen, "", /*force_mon_refresh=*/true, addr, gen)) {
              if (max_seen_epoch_.load(std::memory_order_acquire) == 0 && ++empty_mon_polls >= 3) {
                return -ENOENT;
              }
              std::this_thread::sleep_for(std::chrono::milliseconds(50));
              continue;
            }
          }
        }
        empty_mon_polls = 0;
        sock.fd = connect_udp(addr, static_cast<int>(cfg_.rpc_timeout_ms), sock.addr_attempt++);
        if (sock.fd < 0) {
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
          ensure_leader_or_refresh(gen, "", /*force_mon_refresh=*/true, addr, gen);
          continue;
        }
        sock.leader_gen = gen;
        // Every socket starts its request ids at a random point.
        sock.req_seq = random_u64();
      }

      // Authentication mode of the domain: learnt with its state from the
      // monitor, before the first request. AUTH_ON never sends version 1.
      const int mode = auth_mode_.load(std::memory_order_acquire);
      if (mode == AUTH_UNKNOWN) {
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(sock.leader_gen, "", /*force_mon_refresh=*/true, addr, gen);
        if (auth_mode_.load(std::memory_order_acquire) == AUTH_UNKNOWN) {
          std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        continue;
      }
      uint64_t recheck_waited_ms = 0;
      if (mode == AUTH_OFF && recheck_auth_off(&recheck_waited_ms)) {
        // The re-read waits for as long as the monitors have no quorum; that
        // wait does not come out of this request's failover budget.
        deadline += recheck_waited_ms;
        continue;  // the mode (and the leader) may have changed
      }
      const ClientAuthKey* ak = nullptr;
      if (mode == AUTH_ON) {
        int kr = get_client_key(ak);
        if (kr < 0) {
          return kr;
        }
      }

      const uint64_t my_req_id = ++sock.req_seq;
      uint8_t wire_req[kTsoV2WireSize];
      const size_t req_len = build_request(
          op, batch_size, max_seen_epoch_.load(std::memory_order_relaxed),
          (op == TSO_OP_ALLOC_SEQ) ? 0ULL : call_floor, my_req_id, /*udp=*/true, ak, wire_req);

      ssize_t sn = ::send(sock.fd, wire_req, req_len, MSG_NOSIGNAL);
      if (sn != static_cast<ssize_t>(req_len)) {
        ::close(sock.fd);
        sock.fd = -1;
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(sock.leader_gen, "", /*force_mon_refresh=*/true, addr, gen);
        continue;
      }

      // Wait for the reply to this request until the attempt times out.
      // Anything else that arrives meanwhile is ignored (and, in AUTH_ON mode,
      // counted): a forged or replayed datagram can neither end the wait
      // early nor extend it.
      uint8_t rbuf[kTsoV2WireSize + kMaxRedirectLen];
      TsoResponse resp{};
      std::string redir;
      bool got_match = false;
      bool rejected_any = false;
      int last_recv_err = 0;
      const uint64_t attempt_deadline_ns = now_mono_ns() + cfg_.rpc_timeout_ms * 1000000ULL;
      for (bool first = true;; first = false) {
        ssize_t rn;
        if (first) {
          rn = ::recv(sock.fd, rbuf, sizeof(rbuf), 0);  // SO_RCVTIMEO: rpc_timeout_ms
        } else {
          const uint64_t now_ns = now_mono_ns();
          if (now_ns >= attempt_deadline_ns) {
            last_recv_err = EAGAIN;
            break;
          }
          struct pollfd pfd {sock.fd, POLLIN, 0};
          const int wait_ms = static_cast<int>((attempt_deadline_ns - now_ns + 999999ULL) / 1000000ULL);
          int pr = ::poll(&pfd, 1, wait_ms);
          if (pr < 0 && errno == EINTR) continue;
          if (pr <= 0) {
            last_recv_err = EAGAIN;
            break;
          }
          rn = ::recv(sock.fd, rbuf, sizeof(rbuf), MSG_DONTWAIT);
          if (rn < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) continue;
        }
        if (rn < 0) {
          last_recv_err = errno;
          break;
        }
        if (ak) {
          if (accept_v2_reply(*ak, op, my_req_id, rbuf, static_cast<size_t>(rn), resp, redir)) {
            got_match = true;
            break;
          }
          auth_rejected_.fetch_add(1, std::memory_order_relaxed);
          rejected_any = true;
          continue;
        }
        if (rn < static_cast<ssize_t>(kTsoUdpRespWireSize)) {
          continue;
        }
        TsoUdpResponse uresp{};
        decode_udp_response(rbuf, uresp);
        if (uresp.resp.magic != TSO_MAGIC || uresp.resp.version != TSO_PROTO_VERSION) {
          // e.g. a version 2 reply: the domain's mode may have changed
          rejected_any = true;
          continue;
        }
        if (uresp.req_id != my_req_id) {
          // Discard stale out-of-order datagram
          continue;
        }
        resp = uresp.resp;
        if (resp.redirect_len > 0 &&
            resp.redirect_len <= kMaxRedirectLen &&
            kTsoUdpRespWireSize + resp.redirect_len <= static_cast<size_t>(rn)) {
          redir.assign(reinterpret_cast<const char*>(rbuf + kTsoUdpRespWireSize),
                       resp.redirect_len);
        }
        got_match = true;
        break;
      }

      if (!got_match) {
        if (rejected_any) {
          auth_hint();
        }
        // On transient UDP packet loss (timeout without ECONNREFUSED), retry directly
        // against the same leader once before querying ceph-mon so random drops never
        // amplify into MON control-plane load.
        if (last_recv_err != ECONNREFUSED && ++consecutive_udp_timeouts < 2) {
          continue;
        }
        consecutive_udp_timeouts = 0;
        ::close(sock.fd);
        sock.fd = -1;
        std::string addr;
        uint64_t gen = 0;
        const uint64_t prev_gen = sock.leader_gen;
        ensure_leader_or_refresh(prev_gen, "", /*force_mon_refresh=*/true, addr, gen,
                                 /*refetch_key=*/ak != nullptr);
        if (gen == prev_gen) {
          // Leader has not changed yet (e.g. dead leader returning instant ECONNREFUSED);
          // back off briefly so we don't spin waiting for MON lease expiry.
          std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        continue;
      }
      consecutive_udp_timeouts = 0;
      if (ak) {
        auth_rpcs_.fetch_add(1, std::memory_order_relaxed);
        if (resp.reserved > ak->key_id) {
          maybe_rekey(resp.reserved);  // the daemon has a newer key: switch to it
        }
      }
      if (int ar = on_refused_version(resp); ar > 0) {
        continue;
      }

      if (resp.status == TSO_OK && resp.count > 0) {
        // P1-1 & L-3: Strict > call_floor for ALL ops (incl. alloc_read_ts) + count/overflow bounds
        if (resp.epoch < call_min_epoch ||
            !check_reply_bounds(resp.base_val, resp.count, batch_size, call_floor)) {
          // Stale zombie leader reply: reject and refresh from MON.
          ::close(sock.fd);
          sock.fd = -1;
          std::string addr;
          uint64_t gen = 0;
          ensure_leader_or_refresh(sock.leader_gen, "", /*force_mon_refresh=*/true, addr, gen);
          continue;
        }
        atomic_fetch_max(max_seen_epoch_, resp.epoch);
        if (op == TSO_OP_ALLOC_SEQ) {
          atomic_fetch_max(last_seen_seq_, resp.base_val + resp.count - 1);
        } else {
          atomic_fetch_max(last_seen_ts_, resp.base_val + resp.count - 1);
        }
        remote_rpcs_.fetch_add(1, std::memory_order_relaxed);
        remote_allocs_.fetch_add(resp.count, std::memory_order_relaxed);
        out_base = resp.base_val;
        out_count = resp.count;
        if (out_epoch) *out_epoch = resp.epoch;
        return 0;
      }

      if (resp.status == TSO_NOT_LEADER) {
        redirects_.fetch_add(1, std::memory_order_relaxed);
        ++consecutive_redirects;
        if (resp.epoch > 0) {
          atomic_fetch_max(max_seen_epoch_, resp.epoch);
        }
        ::close(sock.fd);
        sock.fd = -1;
        std::string addr;
        uint64_t gen = 0;
        // P2-2: Force authoritative MON refresh after >= 2 redirects to break stale redirect loops.
        if (!redir.empty() && consecutive_redirects < 2) {
          ensure_leader_or_refresh(sock.leader_gen, redir, /*force_mon_refresh=*/false, addr, gen);
        } else {
          std::this_thread::sleep_for(std::chrono::milliseconds(15));
          ensure_leader_or_refresh(sock.leader_gen, "", /*force_mon_refresh=*/true, addr, gen);
          consecutive_redirects = 0;
        }
        continue;
      }

      if (resp.status == TSO_WINDOW_EXHAUSTED) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        continue;
      }

      if (resp.status == TSO_LEASE_EXPIRED) {
        ::close(sock.fd);
        sock.fd = -1;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(sock.leader_gen, "", /*force_mon_refresh=*/true, addr, gen);
        continue;
      }

      if (resp.status == TSO_ERR_BAD_REQ && call_floor > 0 && !refreshed_on_bad_req) {
        // Could be a legitimate out-of-band min_ts from a newer epoch sent to a stale
        // cached leader; check MON once before returning -EINVAL.
        refreshed_on_bad_req = true;
        ::close(sock.fd);
        sock.fd = -1;
        std::string addr;
        uint64_t gen = 0;
        const uint64_t prev_gen = sock.leader_gen;
        ensure_leader_or_refresh(prev_gen, "", /*force_mon_refresh=*/true, addr, gen);
        if (gen != prev_gen) {
          continue;
        }
        return -EINVAL;
      }

      ::close(sock.fd);
      sock.fd = -1;
      return (resp.status == TSO_ERR_BAD_REQ) ? -EINVAL : -EIO;
    }

    return -ETIMEDOUT;
  }

  int alloc_tcp_coalesced(TsoOp op,
                          uint32_t count,
                          uint64_t call_floor,
                          uint64_t call_min_epoch,
                          uint64_t& out_val) {
    BatchWaiter me{op, count, call_floor, call_min_epoch, false, 0, 0};
    auto& queue = (op == TSO_OP_ALLOC_TS) ? tso_queue_ : seq_queue_;
    auto& in_flight = (op == TSO_OP_ALLOC_TS) ? tso_in_flight_ : seq_in_flight_;

    std::unique_lock<std::mutex> qlk(batch_mu_);
    queue.push_back(&me);

    while (!me.done) {
      if (!in_flight) {
        in_flight = true;
        std::vector<BatchWaiter*> batch;
        uint32_t total_count = 0;
        uint64_t max_floor = 0;
        uint64_t max_ep = 0;
        // P0-3: Always pop at least one waiter so a large batch can NEVER stall in an empty loop.
        while (!queue.empty() &&
               (batch.empty() || total_count + queue.front()->count <= kMaxTcpCoalesceBatch)) {
          BatchWaiter* w = queue.front();
          queue.pop_front();
          total_count += w->count;
          if (w->min_ts > max_floor) max_floor = w->min_ts;
          if (w->min_epoch > max_ep) max_ep = w->min_epoch;
          batch.push_back(w);
        }
        qlk.unlock();

        uint64_t base_val = 0;
        uint32_t got_count = 0;
        int rc = 0;
        {
          std::lock_guard<std::mutex> rlk(tcp_mu_);
          rc = do_tcp_rpc_locked(op, total_count, max_floor, max_ep, base_val, got_count, nullptr);
        }

        qlk.lock();
        uint64_t cursor = base_val;
        for (BatchWaiter* w : batch) {
          if (rc == 0 && cursor + w->count <= base_val + got_count) {
            w->rc = 0;
            w->result = cursor;
            cursor += w->count;
          } else {
            w->rc = (rc != 0) ? rc : -EIO;
          }
          w->done = true;
        }
        in_flight = false;
        batch_cv_.notify_all();
      } else {
        batch_cv_.wait(qlk, [&]() { return me.done || !in_flight; });
      }
    }

    if (me.rc == 0) {
      out_val = me.result;
    }
    return me.rc;
  }

  void close_tcp_sock_locked() {
    if (tcp_fd_ >= 0) {
      ::close(tcp_fd_);
      tcp_fd_ = -1;
    }
    tcp_leader_gen_ = 0;
  }

  int do_tcp_rpc_locked(TsoOp op,
                        uint32_t batch_size,
                        uint64_t call_floor,
                        uint64_t call_min_epoch,
                        uint64_t& out_base,
                        uint32_t& out_count,
                        uint64_t* out_epoch) {
    uint64_t deadline = now_mono_ms() + cfg_.failover_timeout_ms;
    const int tcp_to_ms = static_cast<int>(std::max<uint64_t>(600, cfg_.rpc_timeout_ms));
    int empty_mon_polls = 0;
    int consecutive_redirects = 0;
    bool refreshed_on_bad_req = false;

    while (now_mono_ms() < deadline) {
      if (try_local_alloc(op, batch_size, call_floor, call_min_epoch,
                          out_base, out_count, out_epoch)) {
        return 0;
      }

      uint64_t cur_gen = leader_gen_.load(std::memory_order_acquire);
      if (tcp_fd_ < 0 || tcp_leader_gen_ != cur_gen || cur_gen == 0) {
        close_tcp_sock_locked();
        std::string addr;
        uint64_t gen = 0;
        if (cur_gen == 0) {
          if (!ensure_leader_or_refresh(0, "", /*force_mon_refresh=*/true, addr, gen)) {
            if (max_seen_epoch_.load(std::memory_order_acquire) == 0 && ++empty_mon_polls >= 3) {
              return -ENOENT;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
          }
        } else {
          get_leader_snapshot(addr, gen);
          if (addr.empty()) {
            if (!ensure_leader_or_refresh(gen, "", /*force_mon_refresh=*/true, addr, gen)) {
              if (max_seen_epoch_.load(std::memory_order_acquire) == 0 && ++empty_mon_polls >= 3) {
                return -ENOENT;
              }
              std::this_thread::sleep_for(std::chrono::milliseconds(50));
              continue;
            }
          }
        }
        empty_mon_polls = 0;
        tcp_fd_ = connect_tcp(addr, tcp_to_ms);
        if (tcp_fd_ < 0) {
          std::this_thread::sleep_for(std::chrono::milliseconds(80));
          ensure_leader_or_refresh(gen, "", /*force_mon_refresh=*/true, addr, gen);
          continue;
        }
        tcp_leader_gen_ = gen;
        tcp_req_seq_ = random_u64();  // every connection starts at a random request id
      }

      const int mode = auth_mode_.load(std::memory_order_acquire);
      if (mode == AUTH_UNKNOWN) {
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(tcp_leader_gen_, "", /*force_mon_refresh=*/true, addr, gen);
        if (auth_mode_.load(std::memory_order_acquire) == AUTH_UNKNOWN) {
          std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        continue;
      }
      uint64_t recheck_waited_ms = 0;
      if (mode == AUTH_OFF && recheck_auth_off(&recheck_waited_ms)) {
        // The re-read waits for as long as the monitors have no quorum; that
        // wait does not come out of this request's failover budget.
        deadline += recheck_waited_ms;
        continue;  // the mode (and the leader) may have changed
      }
      const ClientAuthKey* ak = nullptr;
      if (mode == AUTH_ON) {
        int kr = get_client_key(ak);
        if (kr < 0) {
          return kr;
        }
      }

      const uint64_t my_req_id = ++tcp_req_seq_;
      uint8_t wire_req[kTsoV2WireSize];
      const size_t req_len = build_request(
          op, batch_size, max_seen_epoch_.load(std::memory_order_acquire),
          (op == TSO_OP_ALLOC_SEQ) ? 0ULL : call_floor, my_req_id, /*udp=*/false, ak, wire_req);

      auto drop_connection = [&](bool refetch_key) {
        uint64_t failed_gen = tcp_leader_gen_;
        close_tcp_sock_locked();
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(failed_gen, "", /*force_mon_refresh=*/true, addr, gen,
                                 refetch_key);
      };

      // A reply not acted upon: close the connection, take it as a hint
      // (rate-limited) and reconnect to the same address.
      auto reject_connection = [&]() {
        close_tcp_sock_locked();
        auth_hint();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      };

      if (!send_all(tcp_fd_, wire_req, req_len)) {
        drop_connection(false);
        continue;
      }

      // Version 2: a 64-byte reply, then the redirect, all under the tag;
      // anything else closes the connection (counted, and a hint to re-read
      // the domain's state and key from the monitor).
      uint8_t wire_resp[kTsoV2WireSize + kMaxRedirectLen];
      TsoResponse resp{};
      std::string redir;
      const size_t hdr_len = ak ? kTsoV2WireSize : kTsoRespWireSize;
      if (!recv_all(tcp_fd_, wire_resp, hdr_len)) {
        drop_connection(ak != nullptr);
        continue;
      }
      decode_response(wire_resp, resp);
      const uint8_t want_version = ak ? TSO_PROTO_VERSION_AUTH : TSO_PROTO_VERSION;
      if (resp.magic != TSO_MAGIC || resp.version != want_version ||
          resp.redirect_len > kMaxRedirectLen) {
        if (ak) auth_rejected_.fetch_add(1, std::memory_order_relaxed);
        reject_connection();
        continue;
      }
      if (resp.redirect_len > 0 &&
          !recv_all(tcp_fd_, wire_resp + hdr_len, resp.redirect_len)) {
        drop_connection(ak != nullptr);
        continue;
      }
      if (ak) {
        TsoResponse vresp;
        if (!accept_v2_reply(*ak, op, my_req_id, wire_resp, hdr_len + resp.redirect_len,
                             vresp, redir)) {
          auth_rejected_.fetch_add(1, std::memory_order_relaxed);
          reject_connection();
          continue;
        }
        auth_rpcs_.fetch_add(1, std::memory_order_relaxed);
        if (resp.reserved > ak->key_id) {
          maybe_rekey(resp.reserved);
        }
      } else {
        redir.assign(reinterpret_cast<const char*>(wire_resp + hdr_len), resp.redirect_len);
      }
      if (on_refused_version(resp) > 0) {
        close_tcp_sock_locked();
        continue;
      }

      if (resp.status == TSO_OK && resp.count > 0) {
        if (resp.epoch < call_min_epoch ||
            !check_reply_bounds(resp.base_val, resp.count, batch_size, call_floor)) {
          uint64_t failed_gen = tcp_leader_gen_;
          close_tcp_sock_locked();
          std::string addr;
          uint64_t gen = 0;
          ensure_leader_or_refresh(failed_gen, "", /*force_mon_refresh=*/true, addr, gen);
          continue;
        }
        atomic_fetch_max(max_seen_epoch_, resp.epoch);
        if (op == TSO_OP_ALLOC_SEQ) {
          atomic_fetch_max(last_seen_seq_, resp.base_val + resp.count - 1);
        } else {
          atomic_fetch_max(last_seen_ts_, resp.base_val + resp.count - 1);
        }
        remote_rpcs_.fetch_add(1, std::memory_order_relaxed);
        remote_allocs_.fetch_add(resp.count, std::memory_order_relaxed);
        out_base = resp.base_val;
        out_count = resp.count;
        if (out_epoch) *out_epoch = resp.epoch;
        return 0;
      }

      if (resp.status == TSO_NOT_LEADER) {
        redirects_.fetch_add(1, std::memory_order_relaxed);
        ++consecutive_redirects;
        if (resp.epoch > 0) {
          atomic_fetch_max(max_seen_epoch_, resp.epoch);
        }
        uint64_t failed_gen = tcp_leader_gen_;
        close_tcp_sock_locked();
        std::string addr;
        uint64_t gen = 0;
        if (!redir.empty() && consecutive_redirects < 2) {
          ensure_leader_or_refresh(failed_gen, redir, /*force_mon_refresh=*/false, addr, gen);
        } else {
          std::this_thread::sleep_for(std::chrono::milliseconds(15));
          ensure_leader_or_refresh(failed_gen, "", /*force_mon_refresh=*/true, addr, gen);
          consecutive_redirects = 0;
        }
        continue;
      }

      if (resp.status == TSO_WINDOW_EXHAUSTED) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        continue;
      }

      if (resp.status == TSO_LEASE_EXPIRED) {
        uint64_t failed_gen = tcp_leader_gen_;
        close_tcp_sock_locked();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(failed_gen, "", /*force_mon_refresh=*/true, addr, gen);
        continue;
      }

      if (resp.status == TSO_ERR_BAD_REQ && call_floor > 0 && !refreshed_on_bad_req) {
        refreshed_on_bad_req = true;
        uint64_t failed_gen = tcp_leader_gen_;
        close_tcp_sock_locked();
        std::string addr;
        uint64_t gen = 0;
        ensure_leader_or_refresh(failed_gen, "", /*force_mon_refresh=*/true, addr, gen);
        if (gen != failed_gen) {
          continue;
        }
        return -EINVAL;
      }

      close_tcp_sock_locked();
      return (resp.status == TSO_ERR_BAD_REQ) ? -EINVAL : -EIO;
    }

    return -ETIMEDOUT;
  }

  MonChannel mon_;
  ClientConfig cfg_;
  uint64_t client_id_ = 0;
  std::atomic<Server*> local_server_{nullptr};

  mutable std::mutex leader_mu_;
  std::string leader_addr_;
  uint64_t last_mon_refresh_ms_ = 0;
  // Back-off of the forced refreshes (leader_mu_): see ensure_leader_or_refresh().
  static constexpr uint64_t kMonRefreshMinMs = 25;
  static constexpr uint64_t kMonRefreshMaxMs = 200;
  uint64_t mon_refresh_interval_ms_ = kMonRefreshMinMs;
  uint64_t last_refresh_epoch_ = 0;
  std::string last_refresh_addr_;
  std::atomic<uint64_t> leader_gen_{0};

  std::mutex tcp_mu_;
  int tcp_fd_ = -1;
  uint64_t tcp_leader_gen_ = 0;
  uint64_t tcp_req_seq_ = 0;

  // Authentication (see ClientAuthKey). auth_keys_, last_key_fetch_ms_ and
  // auth_last_error* are under leader_mu_.
  std::atomic<int> auth_mode_{AUTH_UNKNOWN};
  std::atomic<const ClientAuthKey*> auth_key_{nullptr};
  std::vector<std::unique_ptr<ClientAuthKey>> auth_keys_;
  uint64_t last_key_fetch_ms_ = 0;
  int auth_last_error_ = 0;
  std::string auth_last_error_str_;
  std::atomic<uint64_t> last_hint_ms_{0};
  // When the domain state was last read from the monitor, and when a caller
  // last claimed the periodic re-read of AUTH_OFF mode (recheck_auth_off()).
  std::atomic<uint64_t> last_mode_read_ms_{0};
  std::atomic<uint64_t> mode_recheck_claim_ms_{0};
  // True while one caller is inside that re-read (it can wait on the monitors).
  std::atomic<bool> mode_recheck_busy_{false};

  std::mutex batch_mu_;
  std::condition_variable batch_cv_;
  std::deque<BatchWaiter*> tso_queue_;
  std::deque<BatchWaiter*> seq_queue_;
  bool tso_in_flight_ = false;
  bool seq_in_flight_ = false;

  alignas(64) std::atomic<uint64_t> max_seen_epoch_{0};
  std::atomic<uint64_t> last_seen_ts_{0};
  std::atomic<uint64_t> last_seen_seq_{0};

  alignas(64) std::atomic<uint64_t> local_allocs_{0};
  std::atomic<uint64_t> remote_rpcs_{0};
  std::atomic<uint64_t> remote_allocs_{0};
  std::atomic<uint64_t> read_ts_allocs_{0};
  std::atomic<uint64_t> redirects_{0};
  std::atomic<uint64_t> mon_refreshes_{0};
  std::atomic<uint64_t> auth_rpcs_{0};
  std::atomic<uint64_t> auth_rejected_{0};
  std::atomic<uint64_t> auth_hint_refreshes_{0};
  std::atomic<uint64_t> auth_mode_rechecks_{0};
  std::atomic<uint64_t> auth_key_fetches_{0};
  std::atomic<uint64_t> auth_key_fetch_failures_{0};
};

} // namespace detail

struct Client::Impl : detail::ClientCore {
  using detail::ClientCore::ClientCore;
};

Client::Client(librados::Rados* rados, ClientConfig cfg)
    : impl_(std::make_unique<Impl>(MonChannel{rados, nullptr}, std::move(cfg))) {}

Client::~Client() = default;

void Client::set_local_server(Server* srv) { impl_->set_local_server(srv); }

int Client::alloc_ts(uint64_t& out_ts, uint64_t min_ts) {
  return impl_->alloc_ts(out_ts, min_ts);
}

int Client::alloc_ts_batch(uint32_t batch_size,
                           uint64_t& out_base_ts,
                           uint32_t& out_count,
                           uint64_t min_ts,
                           uint64_t* out_epoch) {
  return impl_->alloc_ts_batch(batch_size, out_base_ts, out_count, min_ts, out_epoch);
}

int Client::alloc_read_ts(uint64_t& out_ts, uint64_t min_ts) {
  return impl_->alloc_read_ts(out_ts, min_ts);
}

int Client::alloc_seq(uint64_t& out_base_seq, uint32_t batch_size, uint64_t* out_epoch) {
  return impl_->alloc_seq(out_base_seq, batch_size, out_epoch);
}

int Client::query_status(DomainSnapshot& out) { return impl_->query_status(out); }
ClientStats Client::stats() const { return impl_->stats(); }

namespace detail {

// Internal factory used by librados_tso_c.cc so C & C++ APIs share one implementation.
void* create_c_client_impl(rados_t cluster, ClientConfig cfg) {
  return new (std::nothrow) ClientCore(MonChannel{nullptr, cluster}, std::move(cfg));
}

void destroy_c_client_impl(void* handle) {
  delete static_cast<ClientCore*>(handle);
}

int c_alloc_ts(void* handle, uint64_t min_ts, uint64_t* out_ts) {
  return static_cast<ClientCore*>(handle)->alloc_ts(*out_ts, min_ts);
}

int c_alloc_ts_batch(void* handle,
                     uint32_t batch_size,
                     uint64_t min_ts,
                     uint64_t* out_base_ts,
                     uint32_t* out_count,
                     uint64_t* out_epoch) {
  return static_cast<ClientCore*>(handle)->alloc_ts_batch(
      batch_size, *out_base_ts, *out_count, min_ts, out_epoch);
}

int c_alloc_read_ts(void* handle, uint64_t min_ts, uint64_t* out_ts) {
  return static_cast<ClientCore*>(handle)->alloc_read_ts(*out_ts, min_ts);
}

int c_alloc_seq(void* handle, uint32_t batch_size, uint64_t* out_base_seq, uint64_t* out_epoch) {
  return static_cast<ClientCore*>(handle)->alloc_seq(*out_base_seq, batch_size, out_epoch);
}

} // namespace detail

} // namespace rados::tso
