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

#include "rados/librados_percolator.hpp"
#include "cls/percolator/cls_percolator_types.h"

#include <algorithm>
#include <chrono>
#include <errno.h>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

namespace rados::percolator {

namespace {

using namespace cls::percolator;

struct ObjLoc {
  std::string pool;
  std::string oid;
  bool operator<(const ObjLoc& o) const {
    return std::tie(pool, oid) < std::tie(o.pool, o.oid);
  }
  bool operator==(const ObjLoc& o) const {
    return pool == o.pool && oid == o.oid;
  }
};

struct FullKey {
  std::string pool;
  std::string oid;
  std::string key;
  bool operator<(const FullKey& o) const {
    return std::tie(pool, oid, key) < std::tie(o.pool, o.oid, o.key);
  }
  bool operator==(const FullKey& o) const {
    return pool == o.pool && oid == o.oid && key == o.key;
  }
};

struct AioGuard {
  librados::AioCompletion* comp = nullptr;
  bool submitted = false;
  explicit AioGuard(librados::AioCompletion* c = nullptr) : comp(c) {}
  void finish_and_release() noexcept {
    if (comp) {
      if (submitted) {
        comp->wait_for_complete();
        submitted = false;
      }
      comp->release();
      comp = nullptr;
    }
  }
  ~AioGuard() { finish_and_release(); }
  AioGuard(const AioGuard&) = delete;
  AioGuard& operator=(const AioGuard&) = delete;
  AioGuard(AioGuard&& o) noexcept : comp(o.comp), submitted(o.submitted) {
    o.comp = nullptr;
    o.submitted = false;
  }
  AioGuard& operator=(AioGuard&& o) noexcept {
    if (this != &o) {
      finish_and_release();
      comp = o.comp;
      submitted = o.submitted;
      o.comp = nullptr;
      o.submitted = false;
    }
    return *this;
  }
};

uint8_t to_wire_assert(AssertMode m) {
  switch (m) {
    case AssertMode::NOT_EXISTS: return ASSERT_NOT_EXISTS;
    case AssertMode::EXISTS: return ASSERT_EXISTS;
    case AssertMode::NONE:
    default: return ASSERT_NONE;
  }
}

} // anonymous namespace

struct Client::Impl {
  librados::Rados* rados_ = nullptr;
  std::unique_ptr<rados::tso::Client> owned_tso_;
  rados::tso::Client* tso_ = nullptr;
  ClientConfig cfg_;

  std::mutex io_mu_;
  std::unordered_map<std::string, librados::IoCtx> ioctxs_;

  Impl(librados::Rados* rados, rados::tso::Client* external_tso, ClientConfig cfg)
      : rados_(rados), tso_(external_tso), cfg_(std::move(cfg)) {
    if (cfg_.default_ttl_ms == 0) cfg_.default_ttl_ms = 3000;
    if (cfg_.default_ttl_ms > kMaxLockTtlMs) cfg_.default_ttl_ms = kMaxLockTtlMs;
    if (cfg_.max_lock_resolve_attempts == 0) cfg_.max_lock_resolve_attempts = 400;
    if (cfg_.max_commit_ts_batch == 0) cfg_.max_commit_ts_batch = 16;
    if (cfg_.max_commit_ts_batch > 1024) cfg_.max_commit_ts_batch = 1024;

    if (!tso_ && rados_) {
      rados::tso::ClientConfig tcfg;
      tcfg.domain = cfg_.tso_domain.empty() ? "default" : cfg_.tso_domain;
      tcfg.transport = cfg_.tso_transport;
      tcfg.failover_timeout_ms =
          cfg_.tso_failover_timeout_ms > 0 ? cfg_.tso_failover_timeout_ms : 30000;
      tcfg.rpc_timeout_ms = cfg_.tso_rpc_timeout_ms > 0 ? cfg_.tso_rpc_timeout_ms : 100;
      owned_tso_ = std::make_unique<rados::tso::Client>(rados_, std::move(tcfg));
      tso_ = owned_tso_.get();
    }
  }

  int get_ioctx(const std::string& pool, librados::IoCtx& out_ioctx) {
    if (!rados_ || pool.empty()) return -EINVAL;
    {
      std::lock_guard<std::mutex> lk(io_mu_);
      auto it = ioctxs_.find(pool);
      if (it != ioctxs_.end()) {
        out_ioctx = it->second;
        return 0;
      }
    }
    // Create IoCtx outside io_mu_ so concurrent pools never serialize on MON/OSDMap waits.
    librados::IoCtx ctx;
    int r = rados_->ioctx_create(pool.c_str(), ctx);
    if (r < 0) return r;
    std::lock_guard<std::mutex> lk(io_mu_);
    auto [it, inserted] = ioctxs_.emplace(pool, ctx);
    out_ioctx = it->second;
    return 0;
  }

  int alloc_ts(uint64_t& out_ts, uint64_t min_floor = 0) {
    if (!tso_) return -EINVAL;
    // Call alloc_ts(0) first so a boundary min_floor == upper_ts can never trigger -EINVAL.
    int r = tso_->alloc_ts(out_ts, 0);
    if (r < 0) return r;
    if (min_floor > 0 && out_ts < min_floor) {
      // Retry with min_ts hint if needed (fallback to fresh alloc_ts(0) if at window edge).
      r = tso_->alloc_ts(out_ts, min_floor - 1);
      if (r == -EINVAL) {
        for (int i = 0; i < 4 && out_ts < min_floor; ++i) {
          r = tso_->alloc_ts(out_ts, 0);
          if (r < 0) return r;
        }
      }
      if (r < 0) return r;
      if (out_ts < min_floor) return -EAGAIN;
    }
    return 0;
  }

  int alloc_read_ts(uint64_t& out_ts) {
    if (!tso_) return -EINVAL;
    return tso_->alloc_read_ts(out_ts, 0);
  }

  // Reserve a small contiguous batch [base, base + K) from librados-tso and return
  // max_commit_ts = base + K - 1. Because TSO's next_ts_ atomically advances past
  // max_commit_ts before this call returns, any future alloc_ts()/alloc_read_ts()
  // strictly exceeds max_commit_ts, preserving External Consistency for 1PC/Async Commit
  // while absorbing concurrent readers and chained async commits.
  int alloc_max_commit_ts(uint64_t& out_max_ts) {
    if (!tso_) return -EINVAL;
    uint64_t base = 0;
    uint32_t count = 0;
    int r = tso_->alloc_ts_batch(cfg_.max_commit_ts_batch, base, count, 0, nullptr);
    if (r < 0) return r;
    if (count == 0) return -EIO;
    out_max_ts = base + static_cast<uint64_t>(count - 1);
    return 0;
  }

  template <typename Method, typename Req, typename Rep>
  int exec_write_rpc(const std::string& pool,
                     const std::string& oid,
                     const Method& m,
                     const Req& req,
                     Rep& reply,
                     bool assert_exists_only = false) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;

    ceph::bufferlist in, out;
    req.encode(in);

    librados::ObjectWriteOperation wop;
    if (assert_exists_only) {
      wop.assert_exists();
    }
    int rval = 0;
    wop.exec(m, in, &out, &rval);
    r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) {
      return -EIO;
    }
    return 0;
  }

  // NOTE: Snapshot reads MUST target the PG primary (never BALANCE_READS / LOCALIZE_READS)
  // so that the primary OSD's Concurrency Manager updates max_ts before returning.
  int rpc_get(const std::string& pool,
              const std::string& oid,
              const GetOp& req,
              GetReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::get, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy);
    if (r == -ENOENT) {
      reply.status = STATUS_NOT_FOUND;
      reply.commit_ts = 0;
      reply.value.clear();
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  int rpc_scan(const std::string& pool,
               const std::string& oid,
               const ScanOp& req,
               ScanReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::scan, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy);
    if (r == -ENOENT) {
      reply.status = STATUS_OK;
      reply.items.clear();
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  // Safe post-interval max_ts sync: called ONLY AFTER observing `oid` already exists in
  // RADOS during (expected_pg_seed, expected_interval). Allocates a fresh TSO AFTER
  // observing the interval, then sends sync_max_ts with assert_exists() + expected_interval.
  int sync_object_interval(const std::string& pool,
                           const std::string& oid,
                           uint32_t expected_pg_seed,
                           uint32_t expected_interval) {
    if (expected_interval == 0) return 0;
    uint64_t fresh_ts = 0;
    int r = alloc_ts(fresh_ts);
    if (r < 0) return r;

    SyncMaxTsOp req;
    req.new_max_ts = fresh_ts;
    req.expected_pg_seed = expected_pg_seed;
    req.expected_interval = expected_interval;
    SyncMaxTsReply rep;
    r = exec_write_rpc(pool, oid, method::sync_max_ts, req, rep, /*assert_exists_only=*/true);
    if (r < 0) return r;
    return (rep.status == STATUS_OK) ? 0 : -EAGAIN;
  }

  // Query live PG interval of an existing object and synchronize its max_ts.
  int sync_object_max_ts(const std::string& pool, const std::string& oid) {
    for (int attempt = 0; attempt < 3; ++attempt) {
      SyncMaxTsOp probe;
      probe.new_max_ts = 0;
      SyncMaxTsReply probe_rep;
      int r = exec_write_rpc(pool, oid, method::sync_max_ts, probe, probe_rep,
                             /*assert_exists_only=*/true);
      if (r < 0) return r;
      if (probe_rep.synced) return 0;
      r = sync_object_interval(pool, oid, probe_rep.pg_seed, probe_rep.interval);
      if (r != -EAGAIN) return r;
    }
    return -EAGAIN;
  }

  // Parallel resolve_lock fan-out across a list of secondary keys.
  void resolve_secondaries_parallel(const std::vector<KeyRef>& secondaries,
                                    uint64_t start_ts,
                                    uint64_t commit_ts) {
    if (secondaries.empty()) return;
    struct Pending {
      librados::IoCtx ioctx;
      std::string oid;
      ceph::bufferlist in;
      ceph::bufferlist out;
      librados::ObjectWriteOperation wop;
      int rval = 0;
      AioGuard guard;
    };
    std::vector<std::unique_ptr<Pending>> ops;
    ops.reserve(secondaries.size());
    for (const auto& sec : secondaries) {
      auto p = std::make_unique<Pending>();
      if (get_ioctx(sec.pool, p->ioctx) < 0) continue;
      p->oid = sec.oid;
      ResolveLockOp rl;
      rl.key = sec.key;
      rl.start_ts = start_ts;
      rl.commit_ts = commit_ts;
      rl.encode(p->in);
      p->wop.exec(method::resolve_lock, p->in, &p->out, &p->rval);
      p->guard = AioGuard(librados::Rados::aio_create_completion());
      if (p->ioctx.aio_operate(p->oid, p->guard.comp, &p->wop,
                               librados::OPERATION_RETURNVEC) == 0) {
        p->guard.submitted = true;
        ops.push_back(std::move(p));
      }
    }
    for (auto& p : ops) {
      p->guard.finish_and_release();
    }
  }

  // Full Percolator + TiKV Async Commit crash/lock resolver (handles STATUS_NON_ASYNC_LOCK).
  int resolve_blocking_lock(const KeyRef& blocked_key,
                            const LockRecord& lk,
                            uint64_t caller_start_ts,
                            uint32_t attempt = 0) {
    bool fallback_2pc = false;
    for (int round = 0; round < 2; ++round) {
      uint64_t cur_ts = 0;
      (void)alloc_read_ts(cur_ts);

      CheckTxnStatusOp cts_op;
      cts_op.key = lk.primary.key;
      cts_op.start_ts = lk.start_ts;
      cts_op.caller_start_ts = caller_start_ts;
      cts_op.current_ts = cur_ts;
      cts_op.force_rollback_if_expired = true;
      cts_op.rollback_if_not_exist = true;
      cts_op.fallback_2pc = fallback_2pc;

      CheckTxnStatusReply cts_rep;
      int r = exec_write_rpc(lk.primary.pool, lk.primary.oid,
                             method::check_txn_status, cts_op, cts_rep);
      if (r < 0) return r;

      uint64_t resolved_commit_ts = 0; // 0 => rollback
      if (cts_rep.status == STATUS_COMMITTED) {
        resolved_commit_ts = cts_rep.commit_ts;
      } else if (cts_rep.status == STATUS_ROLLED_BACK) {
        resolved_commit_ts = 0;
      } else if (cts_rep.status == STATUS_LOCKED) {
        if (!fallback_2pc && cts_rep.has_lock && cts_rep.lock.use_async_commit &&
            cts_rep.lock_ttl_ms == 0) {
          // TiKV Async Commit recovery: inspect ALL secondaries!
          uint64_t max_min_ts = cts_rep.lock.min_commit_ts;
          bool all_present = true;
          bool saw_non_async = false;
          uint64_t already_committed_ts = 0;
          for (const auto& sec : cts_rep.lock.secondaries) {
            CheckSecondaryLocksOp csl;
            csl.key = sec.key;
            csl.start_ts = lk.start_ts;
            CheckSecondaryLocksReply csl_rep;
            r = exec_write_rpc(sec.pool, sec.oid, method::check_secondary_locks, csl, csl_rep);
            if (r < 0) return r;
            if (csl_rep.status == STATUS_NON_ASYNC_LOCK) {
              // Secondary fell back to 2PC: re-check primary with fallback_2pc=true
              // so primary atomically decides commit vs rollback (zero split-brain).
              saw_non_async = true;
              break;
            } else if (csl_rep.status == STATUS_COMMITTED) {
              already_committed_ts = csl_rep.commit_ts;
              break;
            } else if (csl_rep.status == STATUS_LOCKED) {
              max_min_ts = std::max(max_min_ts, csl_rep.min_commit_ts);
            } else {
              // MISSING or ROLLED_BACK => Async Commit failed, MUST roll back all.
              all_present = false;
              break;
            }
          }
          if (saw_non_async) {
            fallback_2pc = true;
            continue;
          }
          if (already_committed_ts > 0) {
            resolved_commit_ts = already_committed_ts;
          } else if (all_present) {
            resolved_commit_ts = max_min_ts;
          } else {
            resolved_commit_ts = 0;
          }
          ResolveLockOp rl;
          rl.key = lk.primary.key;
          rl.start_ts = lk.start_ts;
          rl.commit_ts = resolved_commit_ts;
          ResolveLockReply rl_rep;
          r = exec_write_rpc(lk.primary.pool, lk.primary.oid,
                             method::resolve_lock, rl, rl_rep);
          if (r < 0) return r;
          // Reconcile the authoritative decision from primary resolve_lock before
          // propagating to secondaries (prevents split-brain if primary was concurrently
          // decided the opposite way or failed to resolve).
          if (rl_rep.status == STATUS_OK) {
            // keep resolved_commit_ts
          } else if (rl_rep.status == STATUS_ROLLED_BACK) {
            resolved_commit_ts = 0;
          } else if (rl_rep.status == STATUS_ALREADY_COMMITTED && rl_rep.existing_commit_ts > 0) {
            resolved_commit_ts = rl_rep.existing_commit_ts;
          } else if (rl_rep.status == STATUS_COMMIT_TS_EXPIRED ||
                     rl_rep.status == STATUS_LOCK_NOT_FOUND) {
            return -EAGAIN;
          } else {
            return -EIO;
          }
          std::vector<KeyRef> secs_to_resolve = cts_rep.lock.secondaries;
          const bool blocked_is_primary =
              (blocked_key.pool == lk.primary.pool &&
               blocked_key.oid == lk.primary.oid &&
               blocked_key.key == lk.primary.key);
          if (!blocked_is_primary) {
            bool already_listed = false;
            for (const auto& s : secs_to_resolve) {
              if (s.pool == blocked_key.pool && s.oid == blocked_key.oid &&
                  s.key == blocked_key.key) {
                already_listed = true;
                break;
              }
            }
            if (!already_listed) {
              secs_to_resolve.push_back(blocked_key);
            }
          }
          resolve_secondaries_parallel(secs_to_resolve, lk.start_ts, resolved_commit_ts);
          return 0;
        }
        // Lock still live and unexpired: exponential backoff (2ms -> 4ms -> ... -> 250ms,
        // scaling up for very high TTLs) keeps contended live locks low-latency while
        // preventing premature timeout on crashed high-TTL locks.
        const uint32_t shift = std::min<uint32_t>(attempt, 8U);
        const uint64_t exp_ms = 2ULL << shift; // 2, 4, 8, 16, 32, 64, 128, 256, 512
        const uint64_t cap_ms = std::max<uint64_t>(250ULL, cts_rep.lock_ttl_ms / 16);
        const uint64_t wait_ms = std::min<uint64_t>(
            std::min<uint64_t>(exp_ms, std::min<uint64_t>(cap_ms, 1000ULL)),
            std::max<uint64_t>(2ULL, cts_rep.lock_ttl_ms));
        std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
        return -EAGAIN;
      }

      // If blocked key IS the primary, CheckTxnStatus already resolved/rolled it back.
      if (blocked_key.pool == lk.primary.pool &&
          blocked_key.oid == lk.primary.oid &&
          blocked_key.key == lk.primary.key) {
        return 0;
      }

      ResolveLockOp rl;
      rl.key = blocked_key.key;
      rl.start_ts = lk.start_ts;
      rl.commit_ts = resolved_commit_ts;
      ResolveLockReply rl_rep;
      r = exec_write_rpc(blocked_key.pool, blocked_key.oid,
                         method::resolve_lock, rl, rl_rep);
      if (r < 0) return r;
      if (rl_rep.status == STATUS_COMMIT_TS_EXPIRED) {
        return -EAGAIN;
      }
      if (rl_rep.status == STATUS_OK ||
          rl_rep.status == STATUS_ALREADY_COMMITTED ||
          rl_rep.status == STATUS_ROLLED_BACK ||
          rl_rep.status == STATUS_LOCK_NOT_FOUND) {
        return 0;
      }
      return -EIO;
    }
    return -EAGAIN;
  }
};

struct Txn::Impl {
  Client::Impl* client_ = nullptr;
  bool use_async_commit_ = true;
  bool allow_one_pc_ = true;
  bool read_only_ = false;
  uint64_t ttl_ms_ = 3000;
  uint64_t start_ts_ = 0;
  bool finalized_ = false;
  std::map<FullKey, PrewriteMutation> writes_;
  TxnStats stats_;

  Impl(Client::Impl* c, const TxnOptions& opts)
      : client_(c),
        use_async_commit_(c->cfg_.enable_async_commit && opts.use_async_commit),
        allow_one_pc_(c->cfg_.enable_one_pc && opts.allow_one_pc),
        read_only_(opts.read_only),
        ttl_ms_(opts.ttl_ms > 0 ? std::min<uint64_t>(opts.ttl_ms, kMaxLockTtlMs)
                                : c->cfg_.default_ttl_ms) {
    stats_.read_only = read_only_;
  }

  int init(uint64_t explicit_start_ts) {
    if (explicit_start_ts > 0) {
      start_ts_ = explicit_start_ts;
    } else if (read_only_) {
      int r = client_->alloc_read_ts(start_ts_);
      if (r < 0) return r;
    } else {
      int r = client_->alloc_ts(start_ts_);
      if (r < 0) return r;
    }
    stats_.start_ts = start_ts_;
    if (read_only_) {
      stats_.outcome = TxnOutcome::COMMITTED;
    }
    return 0;
  }

  int get(const std::string& pool,
          const std::string& oid,
          const std::string& key,
          ceph::bufferlist& out_val,
          bool& out_found,
          uint64_t* out_commit_ts) {
    if (finalized_ || pool.empty() || oid.empty() || key.empty()) return -EINVAL;
    if (out_commit_ts) *out_commit_ts = 0;

    FullKey fk{pool, oid, key};
    auto wit = writes_.find(fk);
    if (wit != writes_.end() && wit->second.lock_type != LOCK_ONLY) {
      if (wit->second.lock_type == LOCK_DELETE) {
        out_found = false;
        out_val.clear();
        if (out_commit_ts) *out_commit_ts = start_ts_;
        return 0;
      }
      out_found = true;
      out_val = wit->second.value;
      if (out_commit_ts) *out_commit_ts = start_ts_;
      return 0;
    }

    const uint32_t max_attempts = client_->cfg_.max_lock_resolve_attempts;
    for (uint32_t attempt = 0; attempt < max_attempts; ++attempt) {
      GetOp op;
      op.key = key;
      op.read_ts = start_ts_;
      GetReply rep;
      int r = client_->rpc_get(pool, oid, op, rep);
      if (r < 0) return r;
      if (rep.status == STATUS_FOUND) {
        out_found = true;
        if (out_commit_ts) *out_commit_ts = rep.commit_ts;
        out_val = std::move(rep.value);
        return 0;
      }
      if (rep.status == STATUS_NOT_FOUND) {
        out_found = false;
        if (out_commit_ts) *out_commit_ts = rep.commit_ts;
        out_val.clear();
        return 0;
      }
      if (rep.status == STATUS_LOCKED) {
        int rr = client_->resolve_blocking_lock(KeyRef{pool, oid, key},
                                                rep.blocking_lock, start_ts_, attempt);
        if (rr == 0) stats_.locks_resolved++;
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      return -EIO;
    }
    return -ETIMEDOUT;
  }

  int scan(const std::string& pool,
           const std::string& oid,
           const std::string& prefix,
           std::map<std::string, ceph::bufferlist>& out_items,
           uint32_t max_items) {
    if (finalized_ || pool.empty() || oid.empty()) return -EINVAL;
    out_items.clear();
    const uint32_t bounded_max =
        std::max<uint32_t>(1, std::min<uint32_t>(max_items, kMaxScanItems));
    uint32_t buffered_deletes = 0;
    for (const auto& [fk, mut] : writes_) {
      if (fk.pool == pool && fk.oid == oid &&
          fk.key.rfind(prefix, 0) == 0 && mut.lock_type == LOCK_DELETE) {
        buffered_deletes++;
      }
    }
    const uint32_t req_max = std::min<uint32_t>(kMaxScanItems, bounded_max + buffered_deletes);
    const uint32_t max_attempts = client_->cfg_.max_lock_resolve_attempts;
    for (uint32_t attempt = 0; attempt < max_attempts; ++attempt) {
      ScanOp op;
      op.prefix = prefix;
      op.read_ts = start_ts_;
      op.max_items = req_max;
      ScanReply rep;
      int r = client_->rpc_scan(pool, oid, op, rep);
      if (r < 0) return r;
      if (rep.status == STATUS_LOCKED) {
        int rr = client_->resolve_blocking_lock(KeyRef{pool, oid, rep.locked_key},
                                                rep.blocking_lock, start_ts_, attempt);
        if (rr == 0) stats_.locks_resolved++;
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      if (rep.status != STATUS_OK) {
        return -EIO;
      }
      const bool reached_eof = !rep.truncated && (rep.items.size() < req_max);
      const std::string last_osd_key =
          (!reached_eof && !rep.items.empty()) ? rep.items.rbegin()->first : std::string{};
      out_items = std::move(rep.items);
      for (const auto& [fk, mut] : writes_) {
        if (fk.pool == pool && fk.oid == oid && fk.key.rfind(prefix, 0) == 0) {
          if (mut.lock_type == LOCK_DELETE) {
            out_items.erase(fk.key);
          } else if (mut.lock_type == LOCK_PUT) {
            if (reached_eof || fk.key <= last_osd_key) {
              out_items[fk.key] = mut.value;
            }
          }
        }
      }
      while (out_items.size() > bounded_max) {
        out_items.erase(std::prev(out_items.end()));
      }
      return 0;
    }
    return -ETIMEDOUT;
  }

  int buffer_write(const std::string& pool,
                   const std::string& oid,
                   const std::string& key,
                   uint8_t lock_type,
                   ceph::bufferlist val,
                   AssertMode assert_mode) {
    if (finalized_) return -EINVAL;
    if (read_only_) return -EROFS;
    if (pool.empty() || oid.empty() || key.empty() || key.size() > kMaxKeyLen) {
      return -EINVAL;
    }
    if (val.length() > kMaxValueLen) return -EFBIG;
    FullKey fk{pool, oid, key};
    auto existing = writes_.find(fk);
    if (lock_type == LOCK_ONLY && existing != writes_.end()) {
      return 0;
    }
    uint8_t wire_assert = to_wire_assert(assert_mode);
    if (existing != writes_.end() && wire_assert == ASSERT_NONE &&
        existing->second.assert_mode != ASSERT_NONE) {
      // Preserve an earlier precondition (NOT_EXISTS / EXISTS) on the same key.
      wire_assert = existing->second.assert_mode;
    }
    PrewriteMutation m;
    m.key = key;
    m.lock_type = lock_type;
    m.assert_mode = wire_assert;
    m.value = std::move(val);
    writes_[std::move(fk)] = std::move(m);
    return 0;
  }

  // Parallel rollback of a list of objects. Returns true if any reported ALREADY_COMMITTED.
  bool rollback_objs_parallel(const std::vector<ObjLoc>& objs,
                              const std::map<ObjLoc, std::vector<PrewriteMutation>>& by_obj) {
    if (objs.empty()) return false;
    struct Pending {
      librados::IoCtx ioctx;
      std::string oid;
      ceph::bufferlist in;
      ceph::bufferlist out;
      librados::ObjectWriteOperation wop;
      int rval = 0;
      AioGuard guard;
    };
    std::vector<std::unique_ptr<Pending>> ops;
    ops.reserve(objs.size());
    for (const auto& loc : objs) {
      auto it = by_obj.find(loc);
      if (it == by_obj.end()) continue;
      auto p = std::make_unique<Pending>();
      if (client_->get_ioctx(loc.pool, p->ioctx) < 0) continue;
      p->oid = loc.oid;
      RollbackOp rop;
      rop.start_ts = start_ts_;
      for (const auto& m : it->second) rop.keys.push_back(m.key);
      rop.encode(p->in);
      p->wop.exec(method::rollback, p->in, &p->out, &p->rval);
      p->guard = AioGuard(librados::Rados::aio_create_completion());
      if (p->ioctx.aio_operate(p->oid, p->guard.comp, &p->wop,
                               librados::OPERATION_RETURNVEC) == 0) {
        p->guard.submitted = true;
        ops.push_back(std::move(p));
      }
    }
    bool saw_committed = false;
    for (auto& p : ops) {
      p->guard.comp->wait_for_complete();
      p->guard.submitted = false;
      if (p->guard.comp->get_return_value() == 0 && p->rval == 0) {
        RollbackReply rrep;
        if (wire::decode_full(p->out, rrep) && rrep.status == STATUS_ALREADY_COMMITTED) {
          saw_committed = true;
        }
      }
    }
    return saw_committed;
  }

  // Parallel secondary commits (best-effort; primary is already durably committed).
  void commit_secondaries_parallel(const std::vector<ObjLoc>& secondaries,
                                   const std::map<ObjLoc, std::vector<PrewriteMutation>>& by_obj,
                                   uint64_t commit_ts) {
    if (secondaries.empty()) return;
    struct Pending {
      librados::IoCtx ioctx;
      std::string oid;
      ceph::bufferlist in;
      ceph::bufferlist out;
      librados::ObjectWriteOperation wop;
      int rval = 0;
      AioGuard guard;
    };
    std::vector<std::unique_ptr<Pending>> ops;
    ops.reserve(secondaries.size());
    for (const auto& loc : secondaries) {
      auto p = std::make_unique<Pending>();
      if (client_->get_ioctx(loc.pool, p->ioctx) < 0) continue;
      p->oid = loc.oid;
      CommitOp cop;
      cop.start_ts = start_ts_;
      cop.commit_ts = commit_ts;
      for (const auto& m : by_obj.at(loc)) cop.keys.push_back(m.key);
      cop.encode(p->in);
      p->wop.exec(method::commit, p->in, &p->out, &p->rval);
      p->guard = AioGuard(librados::Rados::aio_create_completion());
      if (p->ioctx.aio_operate(p->oid, p->guard.comp, &p->wop,
                               librados::OPERATION_RETURNVEC) == 0) {
        p->guard.submitted = true;
        ops.push_back(std::move(p));
      }
    }
    for (auto& p : ops) {
      p->guard.finish_and_release();
    }
  }

  int commit() {
    if (finalized_) return -EINVAL;
    finalized_ = true;

    if (read_only_ || writes_.empty()) {
      stats_.outcome = TxnOutcome::COMMITTED;
      return 0;
    }

    std::map<ObjLoc, std::vector<PrewriteMutation>> by_obj;
    for (const auto& [fk, mut] : writes_) {
      auto& vec = by_obj[ObjLoc{fk.pool, fk.oid}];
      if (vec.size() >= kMaxMutationsPerOp) {
        stats_.outcome = TxnOutcome::ABORTED;
        return -E2BIG;
      }
      vec.push_back(mut);
    }

    // Prefer a data mutation (PUT/DELETE) as primary when available; fall back
    // to the first mutation if the transaction consists solely of LOCK_ONLY keys.
    ObjLoc primary_loc = by_obj.begin()->first;
    std::string primary_key = by_obj.begin()->second[0].key;
    bool found_data_primary = false;
    for (const auto& [loc, muts] : by_obj) {
      for (const auto& m : muts) {
        if (m.lock_type != LOCK_ONLY) {
          primary_loc = loc;
          primary_key = m.key;
          found_data_primary = true;
          break;
        }
      }
      if (found_data_primary) break;
    }
    const KeyRef primary_ref{primary_loc.pool, primary_loc.oid, primary_key};

    std::vector<KeyRef> secondaries;
    std::vector<ObjLoc> secondary_objs;
    for (const auto& [loc, muts] : by_obj) {
      if (!(loc == primary_loc)) {
        secondary_objs.push_back(loc);
      }
      for (const auto& m : muts) {
        if (loc == primary_loc && m.key == primary_ref.key) continue;
        secondaries.push_back(KeyRef{loc.pool, loc.oid, m.key});
      }
    }
    if (secondaries.size() > kMaxSecondariesPerTxn) {
      stats_.outcome = TxnOutcome::ABORTED;
      return -E2BIG;
    }

    const bool single_obj = (by_obj.size() == 1);
    const bool try_1pc = single_obj && allow_one_pc_;
    // Single-object transactions with 1PC disabled use classic 2PC (Async Commit
    // provides no benefit with zero secondaries and avoids ambiguous primary-only locks).
    const bool try_async = (!single_obj) && use_async_commit_;

    // Reserve a contiguous TSO batch [base, base + K) for max_commit_ts whenever
    // attempting 1PC or Async Commit, and sample prewrite_ts so lock TTL starts
    // at prewrite time rather than transaction begin() time.
    uint64_t max_commit_ts = 0;
    uint64_t prewrite_ts = 0;
    if (try_1pc || try_async) {
      int r = client_->alloc_max_commit_ts(max_commit_ts);
      if (r < 0) {
        stats_.outcome = TxnOutcome::ABORTED;
        return r;
      }
      prewrite_ts = max_commit_ts;
    } else {
      (void)client_->alloc_read_ts(prewrite_ts);
    }

    std::vector<ObjLoc> prewritten_objs;
    std::map<ObjLoc, std::pair<uint32_t, uint32_t>> unsynced_objs;
    uint64_t final_min_commit_ts = start_ts_ + 1;
    bool fell_back_2pc = false;
    const uint32_t max_attempts = client_->cfg_.max_lock_resolve_attempts;

    // 1. Prewrite primary synchronously first (handles 1PC or detects 2PC fallback early).
    {
      bool done = false;
      for (uint32_t attempt = 0; attempt < max_attempts && !done; ++attempt) {
        PrewriteOp pop;
        pop.mutations = by_obj[primary_loc];
        pop.primary = primary_ref;
        pop.start_ts = start_ts_;
        pop.ttl_ms = ttl_ms_;
        pop.prewrite_ts = prewrite_ts;
        pop.use_async_commit = try_async && !fell_back_2pc;
        pop.try_one_pc = try_1pc && !fell_back_2pc;
        pop.min_commit_ts = final_min_commit_ts;
        pop.max_commit_ts = max_commit_ts;
        if (pop.use_async_commit) {
          pop.secondaries = secondaries;
        }

        PrewriteReply prep;
        int r = client_->exec_write_rpc(primary_loc.pool, primary_loc.oid,
                                        method::prewrite, pop, prep);
        if (r < 0) {
          if (pop.try_one_pc || (pop.use_async_commit && secondary_objs.empty())) {
            stats_.outcome = TxnOutcome::UNKNOWN;
            return r;
          }
          bool committed_anyway = rollback_objs_parallel({primary_loc}, by_obj);
          stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
          return r;
        }
        if (prep.status == STATUS_ONE_PC_COMMITTED || prep.status == STATUS_ALREADY_COMMITTED) {
          stats_.used_one_pc = (prep.status == STATUS_ONE_PC_COMMITTED);
          stats_.commit_ts = prep.one_pc_commit_ts;
          stats_.outcome = TxnOutcome::COMMITTED;
          return 0;
        }
        if (prep.status == STATUS_OK) {
          if (prep.fell_back_2pc) {
            fell_back_2pc = true;
            stats_.fell_back_2pc = true;
          }
          if ((try_async || try_1pc) && prep.cur_interval > 0) {
            unsynced_objs[primary_loc] = {prep.cur_pg_seed, prep.cur_interval};
          }
          final_min_commit_ts = std::max(final_min_commit_ts, prep.min_commit_ts);
          prewritten_objs.push_back(primary_loc);
          done = true;
          break;
        }
        if (prep.status == STATUS_LOCKED) {
          int rr = client_->resolve_blocking_lock(
              KeyRef{primary_loc.pool, primary_loc.oid, prep.conflict_key},
              prep.blocking_lock, start_ts_, attempt);
          if (rr == 0) stats_.locks_resolved++;
          if (rr < 0 && rr != -EAGAIN) {
            stats_.outcome = TxnOutcome::ABORTED;
            return rr;
          }
          continue;
        }
        stats_.outcome = TxnOutcome::ABORTED;
        if (prep.status == STATUS_ALREADY_EXISTS) return -EEXIST;
        if (prep.status == STATUS_NOT_EXISTS) return -ENOENT;
        return -ECANCELED;
      }
      if (!done) {
        stats_.outcome = TxnOutcome::ABORTED;
        return -ETIMEDOUT;
      }
    }

    // 2. Fan out secondary prewrites in parallel via librados::AioCompletion.
    if (!secondary_objs.empty()) {
      std::vector<ObjLoc> pending = secondary_objs;
      for (uint32_t round = 0; round < max_attempts && !pending.empty(); ++round) {
        struct SecOp {
          ObjLoc loc;
          librados::IoCtx ioctx;
          ceph::bufferlist in;
          ceph::bufferlist out;
          librados::ObjectWriteOperation wop;
          int rval = 0;
          int submit_err = 0;
          bool sent_async = false;
          AioGuard guard;
        };
        std::vector<std::unique_ptr<SecOp>> inflight;
        inflight.reserve(pending.size());

        const bool send_async = try_async && !fell_back_2pc;
        for (const auto& loc : pending) {
          auto s = std::make_unique<SecOp>();
          s->loc = loc;
          s->sent_async = send_async;
          int r = client_->get_ioctx(loc.pool, s->ioctx);
          if (r < 0) {
            s->submit_err = r;
          } else {
            PrewriteOp pop;
            pop.mutations = by_obj[loc];
            pop.primary = primary_ref;
            pop.start_ts = start_ts_;
            pop.ttl_ms = ttl_ms_;
            pop.prewrite_ts = prewrite_ts;
            pop.use_async_commit = send_async;
            pop.try_one_pc = false;
            pop.min_commit_ts = final_min_commit_ts;
            pop.max_commit_ts = max_commit_ts;
            pop.encode(s->in);
            s->wop.exec(method::prewrite, s->in, &s->out, &s->rval);
            s->guard = AioGuard(librados::Rados::aio_create_completion());
            s->submit_err = s->ioctx.aio_operate(
                loc.oid, s->guard.comp, &s->wop, librados::OPERATION_RETURNVEC);
            if (s->submit_err == 0) {
              s->guard.submitted = true;
            }
          }
          inflight.push_back(std::move(s));
        }

        std::vector<ObjLoc> next_pending;
        std::vector<std::pair<KeyRef, LockRecord>> locks_to_resolve;
        std::vector<ObjLoc> transport_errored;
        int first_transport_err = 0;
        int first_definite_err = 0;

        for (auto& s : inflight) {
          int r = s->submit_err;
          if (r == 0) {
            s->guard.comp->wait_for_complete();
            s->guard.submitted = false;
            r = s->guard.comp->get_return_value();
            if (r == 0) r = s->rval;
          }
          if (r < 0) {
            if (first_transport_err == 0) first_transport_err = r;
            transport_errored.push_back(s->loc);
            continue;
          }
          PrewriteReply prep;
          if (!wire::decode_full(s->out, prep)) {
            if (first_transport_err == 0) first_transport_err = -EIO;
            transport_errored.push_back(s->loc);
            continue;
          }
          if (prep.status == STATUS_OK) {
            if (prep.fell_back_2pc) {
              fell_back_2pc = true;
              stats_.fell_back_2pc = true;
            }
            if (try_async && prep.cur_interval > 0) {
              unsynced_objs[s->loc] = {prep.cur_pg_seed, prep.cur_interval};
            }
            final_min_commit_ts = std::max(final_min_commit_ts, prep.min_commit_ts);
            prewritten_objs.push_back(s->loc);
          } else if (prep.status == STATUS_LOCKED) {
            next_pending.push_back(s->loc);
            locks_to_resolve.emplace_back(
                KeyRef{s->loc.pool, s->loc.oid, prep.conflict_key},
                std::move(prep.blocking_lock));
          } else {
            int err = -ECANCELED;
            if (prep.status == STATUS_ALREADY_EXISTS) err = -EEXIST;
            else if (prep.status == STATUS_NOT_EXISTS) err = -ENOENT;
            if (first_definite_err == 0) first_definite_err = err;
          }
        }

        if (first_definite_err != 0) {
          for (const auto& loc : transport_errored) prewritten_objs.push_back(loc);
          bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
          stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
          return first_definite_err;
        }
        if (first_transport_err != 0) {
          // If Async Commit was active and no remaining secondary is definitively missing
          // (next_pending empty and !fell_back_2pc), the transport-errored secondary may have
          // completed all Async Commit prewrites on disk => outcome is UNKNOWN.
          const bool ambiguous_async =
              send_async && !fell_back_2pc && next_pending.empty();
          if (ambiguous_async) {
            stats_.outcome = TxnOutcome::UNKNOWN;
            return first_transport_err;
          }
          for (const auto& loc : transport_errored) prewritten_objs.push_back(loc);
          bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
          stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
          return first_transport_err;
        }

        for (const auto& [bkey, blk] : locks_to_resolve) {
          int rr = client_->resolve_blocking_lock(bkey, blk, start_ts_, round);
          if (rr == 0) stats_.locks_resolved++;
          if (rr < 0 && rr != -EAGAIN) {
            bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
            stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
            return rr;
          }
        }
        pending = std::move(next_pending);
      }
      if (!pending.empty()) {
        bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        return -ETIMEDOUT;
      }
    }

    // 3. Phase 2: Choose commit_ts (Async Commit zero-TSO vs 2PC TSO).
    uint64_t commit_ts = 0;
    if (try_async && !fell_back_2pc && final_min_commit_ts <= max_commit_ts) {
      commit_ts = final_min_commit_ts;
      stats_.used_async_commit = true;
      stats_.commit_ts = commit_ts;
    } else {
      int r = client_->alloc_ts(commit_ts, final_min_commit_ts);
      if (r < 0) {
        bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        return r;
      }
      stats_.commit_ts = commit_ts;
    }

    // 4. Commit primary first (linearization point for 2PC; finalizes Async Commit).
    {
      bool primary_committed = false;
      for (int round = 0; round < 16; ++round) {
        CommitOp cop;
        for (const auto& m : by_obj[primary_loc]) cop.keys.push_back(m.key);
        cop.start_ts = start_ts_;
        cop.commit_ts = commit_ts;
        CommitReply crep;
        int r = client_->exec_write_rpc(primary_loc.pool, primary_loc.oid,
                                        method::commit, cop, crep);
        if (r < 0) {
          stats_.outcome = TxnOutcome::UNKNOWN;
          return r;
        }
        if (crep.status == STATUS_COMMIT_TS_EXPIRED) {
          // Concurrent reader pushed primary lock's min_commit_ts past our commit_ts:
          // allocate a fresh commit_ts >= required min_commit_ts and retry cleanly.
          int tr = client_->alloc_ts(commit_ts, crep.commit_ts);
          if (tr < 0) {
            bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
            stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
            return tr;
          }
          stats_.commit_ts = commit_ts;
          stats_.used_async_commit = false;
          continue;
        }
        if (crep.status == STATUS_ROLLED_BACK || crep.status == STATUS_LOCK_NOT_FOUND) {
          (void)rollback_objs_parallel(prewritten_objs, by_obj);
          stats_.outcome = TxnOutcome::ABORTED;
          return -ECANCELED;
        }
        if (crep.status != STATUS_OK && crep.status != STATUS_ALREADY_COMMITTED) {
          stats_.outcome = TxnOutcome::UNKNOWN;
          return -EIO;
        }
        // Adopt the OSD's authoritative unified commit_ts on both STATUS_OK
        // (partially already-committed multi-key primary) and STATUS_ALREADY_COMMITTED.
        if (crep.commit_ts > 0) {
          commit_ts = crep.commit_ts;
          stats_.commit_ts = commit_ts;
        }
        primary_committed = true;
        break;
      }
      if (!primary_committed) {
        bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
        stats_.outcome = committed_anyway ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
        return -ECANCELED;
      }
    }

    stats_.outcome = TxnOutcome::COMMITTED;

    // 5. Commit secondaries in parallel (best-effort; stragglers resolved lazily).
    commit_secondaries_parallel(secondary_objs, by_obj, commit_ts);

    // 6. Lazily re-sync any objects that fell back due to an unsynced PG peering interval.
    if (client_->cfg_.auto_sync_after_fallback && !unsynced_objs.empty()) {
      for (const auto& [loc, seed_iv] : unsynced_objs) {
        (void)client_->sync_object_interval(loc.pool, loc.oid, seed_iv.first, seed_iv.second);
      }
    }

    return 0;
  }
};

// ---- Txn public methods ----

Txn::Txn(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
Txn::~Txn() = default;
Txn::Txn(Txn&&) noexcept = default;
Txn& Txn::operator=(Txn&&) noexcept = default;

uint64_t Txn::start_ts() const { return impl_ ? impl_->start_ts_ : 0; }
bool Txn::is_read_only() const { return impl_ ? impl_->read_only_ : false; }
const TxnStats& Txn::stats() const {
  static const TxnStats kEmptyStats{};
  return impl_ ? impl_->stats_ : kEmptyStats;
}

int Txn::get(const std::string& pool,
             const std::string& oid,
             const std::string& key,
             ceph::bufferlist& out_val,
             bool& out_found,
             uint64_t* out_commit_ts) {
  if (!impl_) return -EINVAL;
  return impl_->get(pool, oid, key, out_val, out_found, out_commit_ts);
}

int Txn::scan(const std::string& pool,
              const std::string& oid,
              const std::string& prefix,
              std::map<std::string, ceph::bufferlist>& out_items,
              uint32_t max_items) {
  if (!impl_) return -EINVAL;
  return impl_->scan(pool, oid, prefix, out_items, max_items);
}

int Txn::put(const std::string& pool,
             const std::string& oid,
             const std::string& key,
             ceph::bufferlist val,
             AssertMode assert_mode) {
  if (!impl_) return -EINVAL;
  return impl_->buffer_write(pool, oid, key, LOCK_PUT, std::move(val), assert_mode);
}

int Txn::put_str(const std::string& pool,
                 const std::string& oid,
                 const std::string& key,
                 const std::string& val,
                 AssertMode assert_mode) {
  if (!impl_) return -EINVAL;
  ceph::bufferlist bl;
  bl.append(val);
  return impl_->buffer_write(pool, oid, key, LOCK_PUT, std::move(bl), assert_mode);
}

int Txn::del(const std::string& pool,
             const std::string& oid,
             const std::string& key,
             AssertMode assert_mode) {
  if (!impl_) return -EINVAL;
  return impl_->buffer_write(pool, oid, key, LOCK_DELETE, ceph::bufferlist{}, assert_mode);
}

int Txn::lock_key(const std::string& pool,
                  const std::string& oid,
                  const std::string& key) {
  if (!impl_) return -EINVAL;
  return impl_->buffer_write(pool, oid, key, LOCK_ONLY, ceph::bufferlist{}, AssertMode::NONE);
}

int Txn::commit() {
  if (!impl_) return -EINVAL;
  return impl_->commit();
}

void Txn::abort() {
  if (impl_ && !impl_->finalized_) {
    impl_->finalized_ = true;
    impl_->writes_.clear();
    impl_->stats_.outcome = TxnOutcome::ABORTED;
  }
}

// ---- Client public methods ----

Client::Client(librados::Rados* rados, ClientConfig cfg)
    : impl_(std::make_unique<Impl>(rados, nullptr, std::move(cfg))) {}

Client::Client(librados::Rados* rados, rados::tso::Client* external_tso, ClientConfig cfg)
    : impl_(std::make_unique<Impl>(rados, external_tso, std::move(cfg))) {}

Client::~Client() = default;

int Client::begin(std::unique_ptr<Txn>& out_txn, TxnOptions opts) {
  auto timpl = std::make_unique<Txn::Impl>(impl_.get(), opts);
  int r = timpl->init(opts.explicit_start_ts);
  if (r < 0) return r;
  out_txn = std::unique_ptr<Txn>(new Txn(std::move(timpl)));
  return 0;
}

int Client::begin_read_only(std::unique_ptr<Txn>& out_txn, uint64_t explicit_read_ts) {
  TxnOptions opts;
  opts.read_only = true;
  opts.explicit_start_ts = explicit_read_ts;
  return begin(out_txn, opts);
}

int Client::snapshot_get(const std::string& pool,
                         const std::string& oid,
                         const std::string& key,
                         ceph::bufferlist& out_val,
                         bool& out_found,
                         uint64_t* out_read_ts,
                         uint64_t* out_commit_ts) {
  std::unique_ptr<Txn> txn;
  int r = begin_read_only(txn);
  if (r < 0) return r;
  if (out_read_ts) *out_read_ts = txn->start_ts();
  return txn->get(pool, oid, key, out_val, out_found, out_commit_ts);
}

int Client::snapshot_scan(const std::string& pool,
                          const std::string& oid,
                          const std::string& prefix,
                          std::map<std::string, ceph::bufferlist>& out_items,
                          uint32_t max_items,
                          uint64_t* out_read_ts) {
  std::unique_ptr<Txn> txn;
  int r = begin_read_only(txn);
  if (r < 0) return r;
  if (out_read_ts) *out_read_ts = txn->start_ts();
  return txn->scan(pool, oid, prefix, out_items, max_items);
}

int Client::gc(const std::string& pool,
               const std::string& oid,
               const std::string& key,
               uint64_t safe_point,
               GcStats* out_stats) {
  if (pool.empty() || oid.empty() || key.empty() || safe_point == 0) {
    return -EINVAL;
  }
  GcOp req;
  req.key = key;
  req.safe_point = safe_point;
  GcReply rep;
  int r = impl_->exec_write_rpc(pool, oid, method::gc, req, rep, /*assert_exists_only=*/true);
  if (r == -ENOENT) {
    if (out_stats) *out_stats = GcStats{};
    return 0;
  }
  if (r < 0) return r;
  if (out_stats) {
    out_stats->removed_writes = rep.removed_writes;
    out_stats->removed_data = rep.removed_data;
    out_stats->has_more = rep.has_more;
  }
  return 0;
}

int Client::gc_all(const std::string& pool,
                   const std::string& oid,
                   const std::string& key,
                   uint64_t safe_point,
                   GcStats* out_stats) {
  GcStats total;
  for (int iter = 0; iter < 1024; ++iter) {
    GcStats step;
    int r = gc(pool, oid, key, safe_point, &step);
    if (r < 0) return r;
    total.removed_writes += step.removed_writes;
    total.removed_data += step.removed_data;
    total.has_more = step.has_more;
    if (!step.has_more) break;
  }
  if (out_stats) *out_stats = total;
  return 0;
}

int Client::sync_object_max_ts(const std::string& pool, const std::string& oid) {
  return impl_->sync_object_max_ts(pool, oid);
}

rados::tso::Client* Client::tso_client() const {
  return impl_->tso_;
}

} // namespace rados::percolator
