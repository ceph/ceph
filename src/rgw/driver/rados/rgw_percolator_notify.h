// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// RGW Multi-RADOS Percolator Notification Publish Reserve/Commit 2PC Layer
// (rgw_percolator_notify.h)
//
// Active ONLY when rgw_percolator_notify is enabled.
// Provides linearizable, crash-safe, leak-free notification queue reservation
// accounting, inline expired-reservation reclamation (#72212), and transparent
// commit-after-expiry re-reservation (#74862) over librados-percolator
// (cls_percolator + librados-tso).
//
// Key layout in the configured Percolator pool (rgw_percolator_pool, defaulting
// to the zone's control_pool):
//   Object: perc.notify.queue.<queue_shard_name>
//     - "meta:state"   -> PercolatorNotifyQueueState
//     - "res:<res_id>" -> PercolatorNotifyReservation
//
// Transaction invariants:
//   - All write transactions use rados::percolator::Client::run() with
//     use_async_commit=true and allow_one_pc=true (single-object 1PC fast path
//     on the queue shard OID).
//   - "meta:state" is always mutated via put() / del() and NEVER lock_key() on
//     the primary key.

#ifndef CEPH_RGW_PERCOLATOR_NOTIFY_H
#define CEPH_RGW_PERCOLATOR_NOTIFY_H

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "common/ceph_time.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "rados/librados_percolator.hpp"

namespace rgw::percolator {

inline constexpr std::string_view NOTIFY_QUEUE_OID_PREFIX = "perc.notify.queue.";
inline constexpr const char* NOTIFY_KEY_META_STATE = "meta:state";
inline constexpr std::string_view NOTIFY_KEY_RES_PREFIX = "res:";

// Percolator RADOS object ID helper for a notification queue shard.
// Names exceeding 512 bytes (or containing NUL) are deterministically hashed
// with SHA-256 to stay safely within OSD object name limits.
std::string notify_queue_oid(std::string_view queue_shard_name);

std::string notify_res_key(uint64_t res_id);

uint64_t notify_now_epoch_sec();

// ---- Encoded Percolator Notification State Records ----

struct PercolatorNotifyQueueState {
  uint64_t reserved_size = 0;
  uint64_t committed_size = 0;
  uint64_t max_size = 0;
  uint64_t next_res_id = 1;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(reserved_size, bl);
    encode(committed_size, bl);
    encode(max_size, bl);
    encode(next_res_id, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(reserved_size, bl);
    decode(committed_size, bl);
    decode(max_size, bl);
    decode(next_res_id, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorNotifyQueueState)

struct PercolatorNotifyReservation {
  uint64_t bytes = 0;
  uint64_t expire_epoch_sec = 0;
  std::string topic_name;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes, bl);
    encode(expire_epoch_sec, bl);
    encode(topic_name, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bytes, bl);
    decode(expire_epoch_sec, bl);
    decode(topic_name, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorNotifyReservation)

// Atomically reserve `bytes` on notification queue shard `queue_shard`.
// If `reserved_size + committed_size + bytes > max_queue_size`, scans `res:*`,
// atomically deletes expired reservations (expire_epoch_sec <= now_sec), and
// recomputes `reserved_size` from live entries before re-checking capacity
// (preventing reserved_size leaks — #72212).
// Returns:
//   0                       : reservation committed (`res_id_out > 0`)
//   -ENOSPC                 : queue capacity exhausted after reaping
//   -ERR_SERVICE_UNAVAILABLE: Percolator/TSO/pool unavailable
//   < 0                     : other error
int notify_atomic_reserve(rados::percolator::Client& cli,
                          const std::string& pool,
                          const std::string& queue_shard,
                          uint64_t bytes,
                          uint64_t max_queue_size,
                          uint64_t ttl_sec,
                          const std::string& topic_name,
                          uint64_t& res_id_out);

// Atomically commit reservation `res_id` with `actual_bytes` on `queue_shard`.
//   - If `res:<res_id>` is present: deletes it, subtracts its reserved bytes
//     (clamped at 0), checks extra capacity if actual_bytes > res.bytes, and
//     adds `actual_bytes` to `committed_size`.
//   - If `res:<res_id>` was already expired/reaped (the #74862 scenario where a
//     long upload outlived the reservation TTL) or `res_id == 0`: atomically
//     reaps any other expired `res:*` entries, checks capacity for
//     `actual_bytes`, and commits directly (`committed_size += actual_bytes`)
//     in ONE transaction without failing or leaking `reserved_size`.
// If `out_was_reaped` is non-null, sets it to true when the reservation was
// already reaped or had already reached its expiry timestamp.
int notify_atomic_commit(rados::percolator::Client& cli,
                         const std::string& pool,
                         const std::string& queue_shard,
                         uint64_t res_id,
                         uint64_t actual_bytes,
                         uint64_t max_queue_size,
                         uint64_t ttl_sec,
                         const std::string& topic_name,
                         bool* out_was_reaped = nullptr);

// Atomically abort reservation `res_id` on `queue_shard`.
// Idempotent: double-abort or abort-after-expiry/commit is a clean no-op with
// zero underflow and zero leaked reserved_size.
int notify_atomic_abort(rados::percolator::Client& cli,
                        const std::string& pool,
                        const std::string& queue_shard,
                        uint64_t res_id);

// Atomically decrement `committed_size` (clamped at 0) when notifications are
// drained/removed from `queue_shard`.
int notify_atomic_dequeue(rados::percolator::Client& cli,
                          const std::string& pool,
                          const std::string& queue_shard,
                          uint64_t dequeued_bytes);

// Atomically reap expired reservations and reconcile `reserved_size` on
// `queue_shard`. Stages zero writes if nothing expired and accounting is exact.
int notify_atomic_reap_expired(rados::percolator::Client& cli,
                               const std::string& pool,
                               const std::string& queue_shard,
                               uint64_t* out_reaped_count = nullptr);

// Atomically clean up Percolator state for a deleted persistent topic shard so
// subsequent recreation starts with a clean slate.
int notify_atomic_delete_queue(rados::percolator::Client& cli,
                               const std::string& pool,
                               const std::string& queue_shard);

// Linearizable read-only snapshot of PercolatorNotifyQueueState for `queue_shard`
// (uses librados-tso alloc_read_ts()).
int notify_get_queue_state(rados::percolator::Client& cli,
                           const std::string& pool,
                           const std::string& queue_shard,
                           PercolatorNotifyQueueState& out_state,
                           bool& out_found);

// Per-RGWRados coordinator wrapping librados-percolator for persistent bucket
// notification 2PC reservations. Thread-safe across concurrent Beast worker
// coroutines/threads and background notification manager threads.
class NotifyCoordinator {
 public:
  NotifyCoordinator(librados::Rados* rados,
                    std::string pool,
                    rados::percolator::ClientConfig cfg);
  ~NotifyCoordinator() = default;

  NotifyCoordinator(const NotifyCoordinator&) = delete;
  NotifyCoordinator& operator=(const NotifyCoordinator&) = delete;

  const std::string& pool() const { return pool_; }
  const rados::percolator::ClientConfig& config() const { return cfg_; }
  rados::percolator::Client* client() const { return client_.get(); }

  int reserve(const std::string& queue_shard,
              uint64_t bytes,
              uint64_t max_queue_size,
              uint64_t ttl_sec,
              const std::string& topic_name,
              uint64_t& res_id_out);

  int commit(const std::string& queue_shard,
             uint64_t res_id,
             uint64_t actual_bytes,
             uint64_t max_queue_size,
             uint64_t ttl_sec,
             const std::string& topic_name,
             bool* out_was_reaped = nullptr);

  int abort(const std::string& queue_shard,
            uint64_t res_id);

  int dequeue(const std::string& queue_shard,
              uint64_t dequeued_bytes);

  int reap_expired(const std::string& queue_shard,
                   uint64_t* out_reaped_count = nullptr);

  int delete_queue(const std::string& queue_shard);

  int get_queue_state(const std::string& queue_shard,
                      PercolatorNotifyQueueState& out_state,
                      bool& out_found);

 private:
  std::string pool_;
  rados::percolator::ClientConfig cfg_;
  std::unique_ptr<rados::percolator::Client> client_;
};

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_NOTIFY_H
