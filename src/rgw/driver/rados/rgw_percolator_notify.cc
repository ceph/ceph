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

#include "rgw_percolator_notify.h"

#include <chrono>
#include <errno.h>
#include <limits>
#include <map>
#include <utility>

#include "common/ceph_crypto.h"
#include "rgw_common.h"
#include "rgw_hex.h"

namespace rgw::percolator {

namespace {

constexpr size_t kMaxPlainOidLen = 512;
constexpr int kDefaultNotifyTxnRetries = 64;
// Stay safely below cls_percolator's kMaxMutationsPerOp (4096) in every single
// transaction, leaving room for meta:state + newly inserted res:<id>.
constexpr uint32_t kMaxScanItemsPerTxn = 4096U;
constexpr uint32_t kMaxDeletesPerTxn = 2048U;
constexpr int kMaxCleanupBatches = 64;

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so S3 clients receive HTTP 503 rather than a
// misleading 404, and backend -ENOENT can never collide with logical results.
// Note: logical queue capacity exhaustion (-ENOSPC) is preserved untouched so
// rgw_notify maps it to -ERR_RATE_LIMITED.
int map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ESTALE:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

std::string sha256_hex_str(std::string_view input) {
  unsigned char digest[CEPH_CRYPTO_SHA256_DIGESTSIZE];
  ceph::crypto::SHA256 hash;
  hash.Update(reinterpret_cast<const unsigned char*>(input.data()), input.size());
  hash.Final(digest);
  std::string out;
  out.reserve(CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  buf_to_hex(digest, std::back_inserter(out));
  return out;
}

bool needs_hash(const std::string& candidate) {
  return candidate.size() > kMaxPlainOidLen ||
         candidate.find('\0') != std::string::npos;
}

uint64_t notify_saturating_sub(uint64_t a, uint64_t b) {
  return (a > b) ? (a - b) : 0ULL;
}

uint64_t notify_saturating_add(uint64_t a, uint64_t b) {
  return (b > std::numeric_limits<uint64_t>::max() - a)
             ? std::numeric_limits<uint64_t>::max()
             : (a + b);
}

int read_notify_state_in_txn(rados::percolator::Txn& txn,
                             const std::string& pool,
                             const std::string& oid,
                             PercolatorNotifyQueueState& out_state,
                             bool& out_found) {
  out_state = PercolatorNotifyQueueState{};
  out_found = false;

  ceph::bufferlist bl;
  int r = txn.get(pool, oid, NOTIFY_KEY_META_STATE, bl, out_found);
  if (r < 0) {
    return r;
  }
  if (!out_found) {
    return 0;
  }
  try {
    auto it = bl.cbegin();
    decode(out_state, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  if (out_state.next_res_id == 0) {
    out_state.next_res_id = 1;
  }
  return 0;
}

int write_notify_state_in_txn(rados::percolator::Txn& txn,
                              const std::string& pool,
                              const std::string& oid,
                              const PercolatorNotifyQueueState& st) {
  ceph::bufferlist bl;
  encode(st, bl);
  return txn.put(pool, oid, NOTIFY_KEY_META_STATE, std::move(bl));
}

// Scans live "res:*" entries on `oid`, atomically deletes expired entries
// (expire_epoch_sec <= now_sec) up to kMaxDeletesPerTxn, and authoritatively
// recomputes st.reserved_size from the remaining live entries when the full
// prefix was covered (eliminating any historical or concurrent reserved_size
// leak permanently — #72212).
int reap_expired_reservations_in_txn(
    rados::percolator::Txn& txn,
    const std::string& pool,
    const std::string& oid,
    uint64_t now_sec,
    PercolatorNotifyQueueState& st,
    uint64_t* out_reaped_count = nullptr,
    bool* out_has_more = nullptr) {
  if (out_reaped_count) {
    *out_reaped_count = 0;
  }
  if (out_has_more) {
    *out_has_more = false;
  }

  std::map<std::string, ceph::bufferlist> items;
  bool scan_more = false;
  int r = txn.scan(pool, oid, std::string(NOTIFY_KEY_RES_PREFIX), items,
                   kMaxScanItemsPerTxn, std::string(), &scan_more);
  if (r < 0) {
    return r;
  }

  bool hit_delete_cap = false;
  uint64_t live_bytes = 0;
  uint64_t reaped_bytes = 0;
  uint64_t reaped_count = 0;

  for (const auto& [k, val] : items) {
    PercolatorNotifyReservation rec;
    bool decoded = false;
    try {
      auto it = val.cbegin();
      decode(rec, it);
      decoded = true;
    } catch (const ceph::buffer::error&) {
      decoded = false;
    }

    if (!decoded || rec.expire_epoch_sec <= now_sec) {
      if (reaped_count >= kMaxDeletesPerTxn) {
        hit_delete_cap = true;
        break;
      }
      int dr = txn.del(pool, oid, k);
      if (dr < 0) {
        return dr;
      }
      if (decoded) {
        reaped_bytes = notify_saturating_add(reaped_bytes, rec.bytes);
      }
      ++reaped_count;
    } else {
      live_bytes = notify_saturating_add(live_bytes, rec.bytes);
    }
  }

  const bool complete_scan = (!scan_more && !hit_delete_cap);
  if (complete_scan) {
    // Authoritative recomputation from live res:* entries — zero drift/leak!
    st.reserved_size = live_bytes;
  } else {
    st.reserved_size = notify_saturating_sub(st.reserved_size, reaped_bytes);
  }

  if (out_reaped_count) {
    *out_reaped_count = reaped_count;
  }
  if (out_has_more) {
    *out_has_more = hit_delete_cap || (scan_more && reaped_count > 0);
  }
  return 0;
}

} // anonymous namespace

std::string notify_queue_oid(std::string_view queue_shard_name) {
  std::string plain;
  plain.reserve(NOTIFY_QUEUE_OID_PREFIX.size() + queue_shard_name.size());
  plain.append(NOTIFY_QUEUE_OID_PREFIX);
  plain.append(queue_shard_name);
  if (!needs_hash(plain)) {
    return plain;
  }
  return std::string(NOTIFY_QUEUE_OID_PREFIX) + "h:" + sha256_hex_str(queue_shard_name);
}

std::string notify_res_key(uint64_t res_id) {
  return "res:" + std::to_string(res_id);
}

uint64_t notify_now_epoch_sec() {
  const auto now = ceph::coarse_real_clock::now();
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::seconds>(
          now.time_since_epoch())
          .count());
}

int notify_atomic_reserve(rados::percolator::Client& cli,
                          const std::string& pool,
                          const std::string& queue_shard,
                          uint64_t bytes,
                          uint64_t max_queue_size,
                          uint64_t ttl_sec,
                          const std::string& topic_name,
                          uint64_t& res_id_out) {
  res_id_out = 0;
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);
  uint64_t allocated_id = 0;
  bool queue_full = false;
  rados::percolator::TxnStats stats;

  int rc = cli.run(
      [&](rados::percolator::Txn& txn) -> int {
        allocated_id = 0;
        queue_full = false;
        const uint64_t now_sec = notify_now_epoch_sec();

        PercolatorNotifyQueueState st;
        bool found = false;
        int r = read_notify_state_in_txn(txn, pool, oid, st, found);
        if (r < 0) {
          return r;
        }
        if (!found) {
          st.reserved_size = 0;
          st.committed_size = 0;
          st.max_size = max_queue_size;
          st.next_res_id = 1;
        } else if (max_queue_size > 0) {
          st.max_size = max_queue_size;
        }

        const uint64_t effective_max =
            (max_queue_size > 0) ? max_queue_size : st.max_size;
        auto would_exceed = [&](uint64_t add_bytes) -> bool {
          if (effective_max == 0) {
            return false;
          }
          const uint64_t used =
              notify_saturating_add(st.reserved_size, st.committed_size);
          return notify_saturating_add(used, add_bytes) > effective_max;
        };

        if (would_exceed(bytes)) {
          r = reap_expired_reservations_in_txn(txn, pool, oid, now_sec, st);
          if (r < 0) {
            return r;
          }
          if (would_exceed(bytes)) {
            queue_full = true;
            return -ENOSPC;
          }
        }

        uint64_t rid = st.next_res_id;
        if (rid == 0) {
          rid = 1;
        }
        st.next_res_id = (rid == std::numeric_limits<uint64_t>::max())
                             ? 1ULL
                             : (rid + 1ULL);
        st.reserved_size = notify_saturating_add(st.reserved_size, bytes);

        PercolatorNotifyReservation rec;
        rec.bytes = bytes;
        rec.expire_epoch_sec = notify_saturating_add(now_sec, ttl_sec);
        rec.topic_name = topic_name;

        ceph::bufferlist rbl;
        encode(rec, rbl);

        r = txn.put(pool, oid, notify_res_key(rid), std::move(rbl));
        if (r < 0) {
          return r;
        }
        r = write_notify_state_in_txn(txn, pool, oid, st);
        if (r < 0) {
          return r;
        }
        allocated_id = rid;
        return 0;
      },
      kDefaultNotifyTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);

  if (queue_full) {
    return -ENOSPC;
  }
  if (rc < 0) {
    return map_backend_error(rc);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  res_id_out = allocated_id;
  return 0;
}

int notify_atomic_commit(rados::percolator::Client& cli,
                         const std::string& pool,
                         const std::string& queue_shard,
                         uint64_t res_id,
                         uint64_t actual_bytes,
                         uint64_t max_queue_size,
                         uint64_t ttl_sec,
                         const std::string& topic_name,
                         bool* out_was_reaped) {
  (void)ttl_sec;
  (void)topic_name;
  if (out_was_reaped) {
    *out_was_reaped = false;
  }
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);
  bool final_was_reaped = false;
  bool queue_full = false;
  rados::percolator::TxnStats stats;

  int rc = cli.run(
      [&](rados::percolator::Txn& txn) -> int {
        final_was_reaped = false;
        queue_full = false;
        const uint64_t now_sec = notify_now_epoch_sec();

        PercolatorNotifyQueueState st;
        bool state_found = false;
        int r = read_notify_state_in_txn(txn, pool, oid, st, state_found);
        if (r < 0) {
          return r;
        }
        if (!state_found) {
          st.reserved_size = 0;
          st.committed_size = 0;
          st.max_size = max_queue_size;
          st.next_res_id = 1;
        } else if (max_queue_size > 0) {
          st.max_size = max_queue_size;
        }

        const uint64_t effective_max =
            (max_queue_size > 0) ? max_queue_size : st.max_size;
        auto would_exceed = [&](uint64_t add_bytes) -> bool {
          if (effective_max == 0) {
            return false;
          }
          const uint64_t used =
              notify_saturating_add(st.reserved_size, st.committed_size);
          return notify_saturating_add(used, add_bytes) > effective_max;
        };

        bool res_found = false;
        PercolatorNotifyReservation res_rec;
        if (res_id != 0) {
          const std::string rkey = notify_res_key(res_id);
          ceph::bufferlist rbl;
          r = txn.get(pool, oid, rkey, rbl, res_found);
          if (r < 0) {
            return r;
          }
          if (res_found) {
            try {
              auto it = rbl.cbegin();
              decode(res_rec, it);
            } catch (const ceph::buffer::error&) {
              int dr = txn.del(pool, oid, rkey);
              if (dr < 0) {
                return dr;
              }
              res_found = false;
            }
          }
        }

        if (res_found) {
          r = txn.del(pool, oid, notify_res_key(res_id));
          if (r < 0) {
            return r;
          }
          st.reserved_size =
              notify_saturating_sub(st.reserved_size, res_rec.bytes);

          if (actual_bytes > res_rec.bytes && would_exceed(actual_bytes)) {
            r = reap_expired_reservations_in_txn(txn, pool, oid, now_sec, st);
            if (r < 0) {
              return r;
            }
            if (would_exceed(actual_bytes)) {
              queue_full = true;
              return -ENOSPC;
            }
          }

          st.committed_size =
              notify_saturating_add(st.committed_size, actual_bytes);
          r = write_notify_state_in_txn(txn, pool, oid, st);
          if (r < 0) {
            return r;
          }
          final_was_reaped = (res_rec.expire_epoch_sec <= now_sec);
          return 0;
        }

        // Reservation was already expired/reaped (#74862) or direct commit:
        // reap any other expired reservations, verify capacity, and commit in
        // ONE atomic transaction.
        r = reap_expired_reservations_in_txn(txn, pool, oid, now_sec, st);
        if (r < 0) {
          return r;
        }
        if (would_exceed(actual_bytes)) {
          queue_full = true;
          return -ENOSPC;
        }

        st.committed_size =
            notify_saturating_add(st.committed_size, actual_bytes);
        r = write_notify_state_in_txn(txn, pool, oid, st);
        if (r < 0) {
          return r;
        }
        final_was_reaped = (res_id != 0);
        return 0;
      },
      kDefaultNotifyTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);

  if (queue_full) {
    return -ENOSPC;
  }
  if (rc < 0) {
    return map_backend_error(rc);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  if (out_was_reaped) {
    *out_was_reaped = final_was_reaped;
  }
  return 0;
}

int notify_atomic_abort(rados::percolator::Client& cli,
                        const std::string& pool,
                        const std::string& queue_shard,
                        uint64_t res_id) {
  if (res_id == 0) {
    return 0;
  }
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);
  const std::string rkey = notify_res_key(res_id);
  rados::percolator::TxnStats stats;

  int rc = cli.run(
      [&](rados::percolator::Txn& txn) -> int {
        ceph::bufferlist rbl;
        bool res_found = false;
        int r = txn.get(pool, oid, rkey, rbl, res_found);
        if (r < 0) {
          return r;
        }
        if (!res_found) {
          // Already committed, aborted, or reaped -> exact idempotent no-op.
          return 0;
        }

        PercolatorNotifyReservation res_rec;
        uint64_t release_bytes = 0;
        try {
          auto it = rbl.cbegin();
          decode(res_rec, it);
          release_bytes = res_rec.bytes;
        } catch (const ceph::buffer::error&) {
          release_bytes = 0;
        }

        PercolatorNotifyQueueState st;
        bool state_found = false;
        r = read_notify_state_in_txn(txn, pool, oid, st, state_found);
        if (r < 0) {
          return r;
        }
        if (!state_found) {
          st.reserved_size = 0;
          st.committed_size = 0;
          st.max_size = 0;
          st.next_res_id = 1;
        }

        st.reserved_size =
            notify_saturating_sub(st.reserved_size, release_bytes);
        r = txn.del(pool, oid, rkey);
        if (r < 0) {
          return r;
        }
        return write_notify_state_in_txn(txn, pool, oid, st);
      },
      kDefaultNotifyTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);

  if (rc < 0) {
    return map_backend_error(rc);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int notify_atomic_dequeue(rados::percolator::Client& cli,
                          const std::string& pool,
                          const std::string& queue_shard,
                          uint64_t dequeued_bytes) {
  if (dequeued_bytes == 0) {
    return 0;
  }
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);
  rados::percolator::TxnStats stats;

  int rc = cli.run(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorNotifyQueueState st;
        bool found = false;
        int r = read_notify_state_in_txn(txn, pool, oid, st, found);
        if (r < 0) {
          return r;
        }
        if (!found) {
          return 0;
        }
        st.committed_size =
            notify_saturating_sub(st.committed_size, dequeued_bytes);
        return write_notify_state_in_txn(txn, pool, oid, st);
      },
      kDefaultNotifyTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);

  if (rc < 0) {
    return map_backend_error(rc);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int notify_atomic_reap_expired(rados::percolator::Client& cli,
                               const std::string& pool,
                               const std::string& queue_shard,
                               uint64_t* out_reaped_count) {
  if (out_reaped_count) {
    *out_reaped_count = 0;
  }
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);
  uint64_t total_reaped = 0;

  for (int batch = 0; batch < kMaxCleanupBatches; ++batch) {
    uint64_t batch_reaped = 0;
    bool has_more = false;
    rados::percolator::TxnStats stats;

    int rc = cli.run(
        [&](rados::percolator::Txn& txn) -> int {
          batch_reaped = 0;
          has_more = false;
          PercolatorNotifyQueueState st;
          bool found = false;
          int r = read_notify_state_in_txn(txn, pool, oid, st, found);
          if (r < 0) {
            return r;
          }
          if (!found) {
            return 0;
          }

          const uint64_t orig_reserved = st.reserved_size;
          const uint64_t now_sec = notify_now_epoch_sec();
          uint64_t reaped = 0;
          bool more = false;
          r = reap_expired_reservations_in_txn(
              txn, pool, oid, now_sec, st, &reaped, &more);
          if (r < 0) {
            return r;
          }
          if (reaped == 0 && st.reserved_size == orig_reserved) {
            return 0;
          }

          r = write_notify_state_in_txn(txn, pool, oid, st);
          if (r < 0) {
            return r;
          }
          batch_reaped = reaped;
          has_more = more;
          return 0;
        },
        kDefaultNotifyTxnRetries,
        rados::percolator::TxnOptions{},
        &stats);

    if (rc < 0) {
      return map_backend_error(rc);
    }
    if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
      return -EIO;
    }
    total_reaped = notify_saturating_add(total_reaped, batch_reaped);
    if (!has_more || batch_reaped == 0) {
      break;
    }
  }

  if (out_reaped_count) {
    *out_reaped_count = total_reaped;
  }
  return 0;
}

int notify_atomic_delete_queue(rados::percolator::Client& cli,
                               const std::string& pool,
                               const std::string& queue_shard) {
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }

  const std::string oid = notify_queue_oid(queue_shard);

  for (int batch = 0; batch < kMaxCleanupBatches; ++batch) {
    bool has_more = false;
    rados::percolator::TxnStats stats;

    int rc = cli.run(
        [&](rados::percolator::Txn& txn) -> int {
          has_more = false;
          PercolatorNotifyQueueState st;
          bool found = false;
          int r = read_notify_state_in_txn(txn, pool, oid, st, found);
          if (r < 0) {
            return r;
          }
          std::map<std::string, ceph::bufferlist> items;
          bool scan_more = false;
          r = txn.scan(pool, oid, std::string(NOTIFY_KEY_RES_PREFIX), items,
                       kMaxDeletesPerTxn, std::string(), &scan_more);
          if (r < 0) {
            return r;
          }
          if (!found && items.empty()) {
            return 0;
          }
          for (const auto& kv : items) {
            r = txn.del(pool, oid, kv.first);
            if (r < 0) {
              return r;
            }
          }
          if (!scan_more && found) {
            r = txn.del(pool, oid, NOTIFY_KEY_META_STATE);
            if (r < 0) {
              return r;
            }
          }
          has_more = scan_more;
          return 0;
        },
        kDefaultNotifyTxnRetries,
        rados::percolator::TxnOptions{},
        &stats);

    if (rc < 0) {
      return map_backend_error(rc);
    }
    if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
      return -EIO;
    }
    if (!has_more) {
      break;
    }
  }
  return 0;
}

int notify_get_queue_state(rados::percolator::Client& cli,
                           const std::string& pool,
                           const std::string& queue_shard,
                           PercolatorNotifyQueueState& out_state,
                           bool& out_found) {
  out_state = PercolatorNotifyQueueState{};
  out_found = false;
  if (pool.empty() || queue_shard.empty()) {
    return -EINVAL;
  }
  std::unique_ptr<rados::percolator::Txn> txn;
  int r = cli.begin_read_only(txn);
  if (r < 0) {
    return map_backend_error(r);
  }
  r = read_notify_state_in_txn(
      *txn, pool, notify_queue_oid(queue_shard), out_state, out_found);
  return (r < 0) ? map_backend_error(r) : 0;
}

NotifyCoordinator::NotifyCoordinator(librados::Rados* rados,
                                     std::string pool,
                                     rados::percolator::ClientConfig cfg)
    : pool_(std::move(pool)),
      cfg_(std::move(cfg)),
      client_(std::make_unique<rados::percolator::Client>(rados, cfg_)) {}

int NotifyCoordinator::reserve(const std::string& queue_shard,
                               uint64_t bytes,
                               uint64_t max_queue_size,
                               uint64_t ttl_sec,
                               const std::string& topic_name,
                               uint64_t& res_id_out) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_reserve(
      *client_, pool_, queue_shard, bytes, max_queue_size, ttl_sec, topic_name,
      res_id_out);
}

int NotifyCoordinator::commit(const std::string& queue_shard,
                              uint64_t res_id,
                              uint64_t actual_bytes,
                              uint64_t max_queue_size,
                              uint64_t ttl_sec,
                              const std::string& topic_name,
                              bool* out_was_reaped) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_commit(
      *client_, pool_, queue_shard, res_id, actual_bytes, max_queue_size,
      ttl_sec, topic_name, out_was_reaped);
}

int NotifyCoordinator::abort(const std::string& queue_shard,
                             uint64_t res_id) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_abort(*client_, pool_, queue_shard, res_id);
}

int NotifyCoordinator::dequeue(const std::string& queue_shard,
                               uint64_t dequeued_bytes) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_dequeue(*client_, pool_, queue_shard, dequeued_bytes);
}

int NotifyCoordinator::reap_expired(const std::string& queue_shard,
                                    uint64_t* out_reaped_count) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_reap_expired(
      *client_, pool_, queue_shard, out_reaped_count);
}

int NotifyCoordinator::delete_queue(const std::string& queue_shard) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_atomic_delete_queue(*client_, pool_, queue_shard);
}

int NotifyCoordinator::get_queue_state(const std::string& queue_shard,
                                       PercolatorNotifyQueueState& out_state,
                                       bool& out_found) {
  if (!client_) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  return notify_get_queue_state(
      *client_, pool_, queue_shard, out_state, out_found);
}

} // namespace rgw::percolator
