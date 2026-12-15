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
  bool valid = false;
};

struct ServerConfig {
  std::string domain = "default";
  std::string member_id;
  std::string bind_addr = "0.0.0.0:9280";
  std::string advertise_addr;
  bool eligible = true;
  uint64_t lease_ttl_ms = 25000;
  uint64_t window_ms = 30000;
  uint64_t seq_window = 10000000000ULL;
  uint64_t heartbeat_ms = 500;
  uint32_t udp_threads = 4;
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

  int start();
  void stop();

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
