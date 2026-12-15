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

#ifndef CEPH_LIBRADOS_TSO_HPP
#define CEPH_LIBRADOS_TSO_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "rados/librados.hpp"

namespace rados::tso {

enum class Transport : uint8_t {
  UDP = 0,
  TCP = 1,
};

// Largest block of timestamps or sequence tokens a single allocation RPC can
// grant.
inline constexpr uint32_t kMaxAllocBatch = 65536;

struct DomainSnapshot {
  std::string domain;
  uint64_t map_epoch = 0;
  uint64_t epoch = 0;
  std::string active_id;
  uint64_t active_instance_id = 0;
  std::string active_addr;
  uint64_t base_ts = 0;
  uint64_t upper_ts = 0;
  uint64_t saved_upper_ts = 0;
  uint64_t seq_base = 0;
  uint64_t seq_upper = 0;
  uint64_t saved_seq_upper = 0;
  uint64_t lease_ttl_ms = 25000;
  uint64_t active_lease_ttl_ms = 0;
  uint64_t window_ms = 30000;
  uint64_t seq_window = 10000000000ULL;
  uint64_t failover_count = 0;
  uint64_t mon_grants = 0;
  uint64_t draining_epoch = 0;
  bool draining = false;
  // Whether clients must use the authenticated protocol (version 2) with this
  // domain, and the id of its current key. The keys themselves are never part
  // of the domain's state as `tso status` shows it.
  bool auth_required = false;
  uint64_t auth_key_id = 0;
  // Majority lease: the quarantine of the epoch's active, and whether it has
  // reported it over.
  uint64_t qwait_ms = 0;
  bool quarantine_done = false;
  // Only in an answer to `tso keepalive`: the answering monitor, whether it
  // said YES, its applied monmap (epoch and comma-separated member names),
  // and whether it has the domain at all.
  bool keepalive_yes = false;
  std::string mon_name;
  uint64_t monmap_epoch = 0;
  std::string mon_members;
  bool domain_present = true;
  bool valid = false;
};

struct ServerConfig {
  std::string domain = "default";
  std::string member_id;
  std::string bind_addr = "0.0.0.0:9280";
  std::string advertise_addr;
  bool eligible = true;
  uint64_t lease_ttl_ms = 3000;
  uint64_t window_ms = 30000;
  uint64_t seq_window = 10000000000ULL;
  uint64_t heartbeat_ms = 500;
  uint32_t udp_threads = 4;
  // Stop serving at once on learning of a newer epoch. Off (tests only), an
  // active that is replaced serves until its own lease deadline.
  bool step_down = true;
};

struct ServerStats {
  uint64_t active_epoch = 0;
  uint64_t known_epoch = 0;
  bool is_active_leader = false;
  uint64_t next_ts = 0;
  uint64_t upper_ts = 0;
  uint64_t next_seq = 0;
  uint64_t seq_upper = 0;
  uint64_t tso_served = 0;
  uint64_t read_ts_served = 0;
  uint64_t seq_served = 0;
  uint64_t udp_batches = 0;
  uint64_t udp_packets = 0;
  uint32_t udp_threads = 0;
  std::string advertise_addr;
  std::string known_active_addr;
  // Requests answered TSO_NOT_LEADER or TSO_LEASE_EXPIRED (with the known
  // active's address, if any): this member could not serve them.
  uint64_t not_active_replies = 0;
  // Monitor beacons: sent, failed (no answer or an error), and the round
  // trip of the answered ones.
  uint64_t beacons_sent = 0;
  uint64_t beacons_failed = 0;
  uint64_t beacon_rtt_sum_us = 0;
  uint64_t beacon_rtt_last_us = 0;
  // The monitor has answered at least one beacon of this member, and how long
  // ago it last did (meaningless while beacon_ever_ok is false).
  bool beacon_ever_ok = false;
  uint64_t last_beacon_ok_age_ms = 0;
  // Beacons the monitor answered (beacon_rtt_sum_us is their total round trip).
  uint64_t beacons_answered = 0;
  // How long the beacon in flight has been waiting for the monitor (0: none).
  // The daemon sets no monitor command timeout, so without quorum a beacon
  // neither succeeds nor fails until the monitors answer.
  uint64_t beacon_in_flight_ms = 0;
  // The lease TTL this member holds: the domain's, from the monitor's last
  // answer, else the configured one.
  uint64_t lease_ttl_ms = 0;
  // Beacons failed in a row since the last answered one (0: the last one was
  // answered), and the last failure: negative errno, the monitor's status
  // string, and how long ago (0/empty if no beacon ever failed).
  uint64_t beacon_failures_in_row = 0;
  int last_beacon_error = 0;
  std::string last_beacon_error_str;
  uint64_t last_beacon_error_age_ms = 0;
  // Window extensions granted by the monitor to this member's epoch.
  uint64_t ts_window_extensions = 0;
  uint64_t seq_window_extensions = 0;
  // Times this member started serving a new epoch / stopped serving one.
  uint64_t became_active = 0;
  uint64_t left_active = 0;
  // Of the current lease and window: what is left (0 when not active).
  uint64_t lease_remaining_ms = 0;
  uint64_t ts_window_remaining_ms = 0;
  uint64_t seq_window_remaining = 0;
  // Authentication (version 2 protocol), from the monitor's last answer:
  // whether the domain requires it and the id of the current key (0: none).
  bool auth_required = false;
  uint64_t auth_key_id = 0;
  // Version 2 requests served (tag valid).
  uint64_t auth_requests = 0;
  // Requests refused: version 2 with a wrong tag (dropped without an answer
  // on UDP, connection closed on TCP); version 2 under a key id this member
  // does not have (answered TSO_ERR_KEY_UNKNOWN); version 1 while the domain
  // requires authentication, and version 2 while it does not (both answered
  // TSO_ERR_UNSUPPORTED_VERSION in version 1).
  uint64_t auth_bad_tag = 0;
  uint64_t auth_unknown_key = 0;
  uint64_t auth_v1_refused = 0;
  uint64_t auth_v2_refused = 0;
  // Majority lease (`tso keepalive` to every monitor). The monmap epoch this
  // member counts YESes for; YESes held against the majority needed; for
  // each monitor of that monmap, how long ago it last said YES (-1: not in
  // this epoch and monmap); the quarantine of the epoch, what is left of it,
  // and whether it is over; and the keepalives themselves.
  uint64_t lease_monmap_epoch = 0;
  uint64_t lease_yes = 0;
  uint64_t lease_yes_needed = 0;
  std::vector<std::pair<std::string, int64_t>> lease_yes_age_ms;
  uint64_t qwait_ms = 0;
  uint64_t quarantine_remaining_ms = 0;
  bool quarantine_done = false;
  bool step_down = true;
  uint64_t keepalives_sent = 0;
  uint64_t keepalives_failed = 0;
  uint64_t keepalives_answered = 0;
  uint64_t keepalive_rtt_sum_us = 0;
  uint64_t keepalive_rtt_last_us = 0;
};

/*
 * MON-coordinated Timestamp Oracle (TSO) & Sequence Server.
 *
 * Uses ceph-mon TSOMonitor (via public librados mon_command) strictly as a
 * low-rate control plane for leader election and disjoint [base_ts, upper_ts)
 * + [seq_base, seq_upper) window leases. Serves hot-path allocations from
 * cache-line-isolated RAM atomics over N SO_REUSEPORT UDP recvmmsg/sendmmsg
 * reactor threads (plus a companion TCP poll() fallback listener).
 */
class CEPH_RADOS_API Server {
 public:
  explicit Server(librados::Rados* rados, ServerConfig cfg = {});
  ~Server();

  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;

  // < 0 on failure; start_error() then says why.
  int start();
  void stop();
  std::string start_error() const;

  std::string advertise_addr() const;
  std::string domain() const;
  std::string member_id() const;
  uint64_t instance_id() const;
  bool is_active_leader() const;
  uint64_t active_epoch() const;
  ServerStats stats() const;

  // Optional zero-socket in-process fast paths (e.g. when co-located in a daemon).
  // Returns 0 on success, -EAGAIN when not active leader or window extending, -EINVAL on bad args.
  int local_alloc_ts(uint32_t batch_size,
                     uint64_t min_ts,
                     uint64_t expected_epoch,
                     uint64_t& out_base,
                     uint32_t& out_count,
                     uint64_t& out_epoch);

  int local_alloc_read_ts(uint64_t min_ts,
                          uint64_t expected_epoch,
                          uint64_t& out_ts,
                          uint64_t& out_epoch);

  int local_alloc_seq(uint32_t batch_size,
                      uint64_t expected_epoch,
                      uint64_t& out_base,
                      uint32_t& out_count,
                      uint64_t& out_epoch);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

struct ClientConfig {
  std::string domain = "default";
  Transport transport = Transport::UDP;
  uint64_t failover_timeout_ms = 30000;
  uint64_t rpc_timeout_ms = 100;
  Server* local_server = nullptr;
  bool coalesce_tcp = true;
  // While the domain does not require authentication, re-read its state from
  // the monitor at least this often (ms; values under 1000 count as 1000), so
  // that a switch to auth_required=true protects a running client within
  // this interval even if every refusal from the daemon is suppressed.
  uint64_t auth_off_recheck_ms = 30000;
};

struct ClientStats {
  uint64_t local_allocs = 0;
  uint64_t remote_rpcs = 0;
  uint64_t remote_allocs = 0;
  uint64_t read_ts_allocs = 0;
  uint64_t redirects = 0;
  uint64_t mon_refreshes = 0;
  uint64_t last_epoch = 0;
  std::string leader_addr;
  // Authentication: whether this client uses the authenticated protocol
  // (version 2) for its domain, the id of its key (0: none) and the client id
  // the key belongs to (the cephx global id the monitor knows this client by).
  bool auth_required = false;
  uint64_t auth_key_id = 0;
  uint64_t auth_client_id = 0;
  // RPCs answered by a reply whose tag checked out.
  uint64_t auth_rpcs = 0;
  // Replies not acted upon because they were not a version 2 reply with a
  // valid tag for the request sent (forged, replayed, cross-wired, version 1,
  // tampered); and how many times one of them made the client re-read the
  // domain state and its key from the monitor (at most about once a second).
  uint64_t auth_rejected_replies = 0;
  uint64_t auth_hint_refreshes = 0;
  // Periodic re-reads of the domain state while authentication was off.
  uint64_t auth_mode_rechecks = 0;
  // Client keys fetched from the monitor, failed fetches, and the last
  // failure (negative errno and the monitor's message).
  uint64_t auth_key_fetches = 0;
  uint64_t auth_key_fetch_failures = 0;
  int auth_last_error = 0;
  std::string auth_last_error_str;
};

/*
 * Thread-safe, redirect-following TSO Client.
 *
 * - In UDP mode (default): uses lock-free per-thread connected UDP sockets with
 *   64-bit req_id nonce validation, zero hot-path mutexes, and single-flight MON
 *   leader refresh on failover.
 * - In TCP mode: optionally coalesces concurrent callers into batched TCP RPCs.
 * - Optional in-process Server* zero-socket fast path when co-located with leader.
 * - Enforces client-side monotonic epoch & timestamp fencing against stale zombies.
 */
class CEPH_RADOS_API Client {
 public:
  explicit Client(librados::Rados* rados, ClientConfig cfg = {});
  ~Client();

  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  void set_local_server(Server* srv);

  // Allocate one strictly unique, strictly monotonic hybrid TSO timestamp.
  int alloc_ts(uint64_t& out_ts, uint64_t min_ts = 0);

  // Allocate a contiguous batch [out_base_ts, out_base_ts + out_count) of unique TSO timestamps.
  // batch_size is clamped to [1, kMaxAllocBatch]: always use out_count, never batch_size,
  // as the size of the granted range.
  int alloc_ts_batch(uint32_t batch_size,
                     uint64_t& out_base_ts,
                     uint32_t& out_count,
                     uint64_t min_ts = 0,
                     uint64_t* out_epoch = nullptr);

  // Allocate a linearizable read-only snapshot timestamp (may be shared across
  // concurrent read-only snapshots arriving in the same server batch).
  int alloc_read_ts(uint64_t& out_ts, uint64_t min_ts = 0);

  // Allocate `batch_size` contiguous strictly unique monotonic sequence tokens (e.g. Corfu/zlog):
  // on success the caller owns exactly [out_base_seq, out_base_seq + batch_size).
  // batch_size 0 is treated as 1.  Returns -EINVAL if batch_size > kMaxAllocBatch, because
  // there is no out_count to report a smaller grant; split larger requests.
  int alloc_seq(uint64_t& out_base_seq,
                uint32_t batch_size = 1,
                uint64_t* out_epoch = nullptr);

  int query_status(DomainSnapshot& out);
  ClientStats stats() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

CEPH_RADOS_API int query_domain_status(librados::Rados* rados,
                                       const std::string& domain,
                                       DomainSnapshot& out);

} // namespace rados::tso

#endif // CEPH_LIBRADOS_TSO_HPP
