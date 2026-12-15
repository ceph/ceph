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
#include "PercolatorAsyncPool.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <deque>
#include <errno.h>
#include <map>
#include <memory>
#include <mutex>
#include <set>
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
  Client::AsyncPool async_pool_; // run_async() workers, started on first use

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
    // Supports optional "pool_name:namespace" syntax for RADOS namespaces.
    std::string pool_name = pool;
    std::string nspace;
    if (const size_t colon = pool.find(':'); colon != std::string::npos) {
      pool_name = pool.substr(0, colon);
      nspace = pool.substr(colon + 1);
      if (pool_name.empty()) return -EINVAL;
    }
    librados::IoCtx ctx;
    int r = rados_->ioctx_create(pool_name.c_str(), ctx);
    if (r < 0) return r;
    if (!nspace.empty()) {
      ctx.set_namespace(nspace);
    }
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

  // Snapshot reads MUST execute on the PG primary: a read has to raise max_ts in
  // the Concurrency Manager that later prewrites consult, and prewrites only ever
  // run on the primary.  A plain read op does not guarantee that -- librados adds
  // BALANCE_READS or LOCALIZE_READS to every read when the application sets
  // rados_replica_read_policy, and a replica would then bump its own, unrelated,
  // max_ts.  Ops that are ordered with respect to writes are always sent to the
  // primary (the Objecter strips both flags from them), whatever the policy.
  static constexpr int kPrimaryReadFlags = librados::OPERATION_ORDER_READS_WRITES;

  int rpc_get(const std::string& pool,
              const std::string& oid,
              const GetOp& req,
              GetReply& reply,
              bool* out_absent = nullptr) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::get, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy, kPrimaryReadFlags);
    if (r == -ENOENT) {
      reply.status = STATUS_NOT_FOUND;
      reply.commit_ts = 0;
      reply.value.clear();
      if (out_absent) *out_absent = true;
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  // Read-only class call, executed on the primary. -ENOENT (no such object) is
  // returned as is.
  template <typename Method, typename Req, typename Rep>
  int exec_read_rpc(const std::string& pool,
                    const std::string& oid,
                    const Method& m,
                    const Req& req,
                    Rep& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(m, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy, kPrimaryReadFlags);
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  int rpc_scan(const std::string& pool,
               const std::string& oid,
               const ScanOp& req,
               ScanReply& reply,
               bool* out_absent = nullptr) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::scan, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy, kPrimaryReadFlags);
    if (r == -ENOENT) {
      reply.status = STATUS_OK;
      reply.items.clear();
      reply.truncated = false;
      reply.resume_after.clear();
      reply.lock_cursor.clear();
      if (out_absent) *out_absent = true;
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  int rpc_list_keys(const std::string& pool,
                    const std::string& oid,
                    const ListKeysOp& req,
                    ListKeysReply& reply) {
    librados::IoCtx ioctx;
    int r = get_ioctx(pool, ioctx);
    if (r < 0) return r;
    ceph::bufferlist in, out;
    req.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(method::list_keys, in, &out, &rval);
    ceph::bufferlist dummy;
    r = ioctx.operate(oid, &rop, &dummy);
    if (r == -ENOENT) {
      reply.keys.clear();
      reply.truncated = false;
      reply.next_start_after.clear();
      return 0;
    }
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  int resolve_txn_status(const std::string& pool,
                         const std::string& oid,
                         const std::string& primary_key,
                         uint64_t start_ts,
                         TxnOutcome& out_outcome,
                         uint64_t* out_commit_ts) {
    if (pool.empty() || oid.empty() || primary_key.empty() || start_ts == 0) {
      return -EINVAL;
    }
    out_outcome = TxnOutcome::UNKNOWN;
    if (out_commit_ts) *out_commit_ts = 0;

    const uint32_t max_attempts = cfg_.max_lock_resolve_attempts;
    bool fallback_2pc = false;
    for (uint32_t attempt = 0; attempt < max_attempts; ++attempt) {
      uint64_t cur_ts = 0;
      int r = alloc_read_ts(cur_ts);
      if (r < 0) return r;

      CheckTxnStatusOp cts_op;
      cts_op.key = primary_key;
      cts_op.start_ts = start_ts;
      cts_op.caller_start_ts = cur_ts;
      cts_op.current_ts = cur_ts;
      cts_op.force_rollback_if_expired = true;
      cts_op.rollback_if_not_exist = true;
      cts_op.fallback_2pc = fallback_2pc;

      CheckTxnStatusReply cts_rep;
      r = exec_write_rpc(pool, oid, method::check_txn_status, cts_op, cts_rep);
      if (r < 0) return r;

      if (cts_rep.status == STATUS_TXN_PRUNED) {
        return -ENOTRECOVERABLE;
      }
      if (cts_rep.status == STATUS_COMMITTED) {
        out_outcome = TxnOutcome::COMMITTED;
        if (out_commit_ts) *out_commit_ts = cts_rep.commit_ts;
        return 0;
      }
      if (cts_rep.status == STATUS_ROLLED_BACK) {
        out_outcome = TxnOutcome::ABORTED;
        if (out_commit_ts) *out_commit_ts = 0;
        return 0;
      }
      if (cts_rep.status == STATUS_LOCKED) {
        if (!fallback_2pc && cts_rep.async_lock && cts_rep.lock_ttl_ms == 0) {
          GetLockOp gl_op;
          gl_op.key = primary_key;
          gl_op.start_ts = start_ts;
          GetLockReply gl_rep;
          r = exec_read_rpc(pool, oid, method::get_lock, gl_op, gl_rep);
          if (r == -ENOENT) continue;
          if (r < 0) return r;
          if (gl_rep.status != STATUS_FOUND || !gl_rep.lock.use_async_commit) {
            continue;
          }
          const LockRecord& plk = gl_rep.lock;
          uint64_t max_min_ts = plk.min_commit_ts;
          bool all_present = true;
          bool saw_non_async = false;
          uint64_t already_committed_ts = 0;
          for (const auto& sec : plk.secondaries) {
            CheckSecondaryLocksOp csl;
            csl.key = sec.key;
            csl.start_ts = start_ts;
            CheckSecondaryLocksReply csl_rep;
            r = exec_write_rpc(sec.pool, sec.oid, method::check_secondary_locks, csl, csl_rep);
            if (r < 0) return r;
            if (csl_rep.status == STATUS_NON_ASYNC_LOCK) {
              saw_non_async = true;
              break;
            } else if (csl_rep.status == STATUS_COMMITTED) {
              already_committed_ts = csl_rep.commit_ts;
              break;
            } else if (csl_rep.status == STATUS_LOCKED) {
              max_min_ts = std::max(max_min_ts, csl_rep.min_commit_ts);
            } else if (csl_rep.status == STATUS_TXN_PRUNED) {
              return -ENOTRECOVERABLE;
            } else {
              all_present = false;
              break;
            }
          }
          if (saw_non_async) {
            fallback_2pc = true;
            continue;
          }
          uint64_t resolved_commit_ts = 0;
          if (already_committed_ts > 0) {
            resolved_commit_ts = already_committed_ts;
          } else if (all_present) {
            resolved_commit_ts = max_min_ts;
          }
          ResolveLockOp rl;
          rl.key = primary_key;
          rl.start_ts = start_ts;
          rl.commit_ts = resolved_commit_ts;
          ResolveLockReply rl_rep;
          r = exec_write_rpc(pool, oid, method::resolve_lock, rl, rl_rep);
          if (r < 0) return r;
          if (rl_rep.status == STATUS_OK) {
            // keep resolved_commit_ts
          } else if (rl_rep.status == STATUS_ROLLED_BACK) {
            resolved_commit_ts = 0;
          } else if (rl_rep.status == STATUS_ALREADY_COMMITTED && rl_rep.existing_commit_ts > 0) {
            resolved_commit_ts = rl_rep.existing_commit_ts;
          } else if (rl_rep.status == STATUS_COMMIT_TS_EXPIRED ||
                     rl_rep.status == STATUS_LOCK_NOT_FOUND) {
            continue;
          } else {
            return -EIO;
          }
          resolve_secondaries_parallel(plk.secondaries, start_ts, resolved_commit_ts);
          out_outcome = (resolved_commit_ts > 0) ? TxnOutcome::COMMITTED : TxnOutcome::ABORTED;
          if (out_commit_ts) *out_commit_ts = resolved_commit_ts;
          return 0;
        }
        const uint32_t shift = std::min<uint32_t>(attempt, 8U);
        const uint64_t exp_ms = 2ULL << shift;
        const uint64_t cap_ms = std::max<uint64_t>(250ULL, cts_rep.lock_ttl_ms / 16);
        const uint64_t wait_ms = std::min<uint64_t>(
            std::min<uint64_t>(exp_ms, std::min<uint64_t>(cap_ms, 1000ULL)),
            std::max<uint64_t>(2ULL, cts_rep.lock_ttl_ms));
        std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
        continue;
      }
      return -EIO;
    }
    return -ETIMEDOUT;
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
  // `no_wait`: return -EBUSY instead of sleeping on a live lock (GC).
  int resolve_blocking_lock(const KeyRef& blocked_key,
                            const LockRecord& lk,
                            uint64_t caller_start_ts,
                            uint32_t attempt = 0,
                            bool no_wait = false) {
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
      if (cts_rep.status == STATUS_TXN_PRUNED) {
        // The primary has neither a lock nor a record of this transaction, and
        // GC has already collected that part of its history: the transaction
        // may have committed. Rolling the blocked lock back could undo half of
        // it, so leave it alone and say so.
        return -ENOTRECOVERABLE;
      }

      uint64_t resolved_commit_ts = 0; // 0 => rollback
      if (cts_rep.status == STATUS_COMMITTED) {
        resolved_commit_ts = cts_rep.commit_ts;
      } else if (cts_rep.status == STATUS_ROLLED_BACK) {
        resolved_commit_ts = 0;
      } else if (cts_rep.status == STATUS_LOCKED) {
        if (!fallback_2pc && cts_rep.async_lock && cts_rep.lock_ttl_ms == 0) {
          // TiKV Async Commit recovery: inspect ALL secondaries! Only the
          // primary's lock record lists them, and check_txn_status (a write-class
          // op whose reply is kept in the PG log) does not return it.
          GetLockOp gl_op;
          gl_op.key = lk.primary.key;
          gl_op.start_ts = lk.start_ts;
          GetLockReply gl_rep;
          r = exec_read_rpc(lk.primary.pool, lk.primary.oid, method::get_lock, gl_op, gl_rep);
          if (r == -ENOENT) return -EAGAIN;
          if (r < 0) return r;
          if (gl_rep.status != STATUS_FOUND || !gl_rep.lock.use_async_commit) {
            // Resolved, or turned into a 2PC lock, since check_txn_status: look again.
            return -EAGAIN;
          }
          const LockRecord& plk = gl_rep.lock;
          uint64_t max_min_ts = plk.min_commit_ts;
          bool all_present = true;
          bool saw_non_async = false;
          uint64_t already_committed_ts = 0;
          for (const auto& sec : plk.secondaries) {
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
            } else if (csl_rep.status == STATUS_TXN_PRUNED) {
              // GC may have collected this secondary's commit record: "missing"
              // proves nothing, so do not roll the transaction back.
              return -ENOTRECOVERABLE;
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
          std::vector<KeyRef> secs_to_resolve = plk.secondaries;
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
        if (no_wait) {
          return -EBUSY;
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

  // Resolve every lock on `oid` whose start_ts <= safe_point (phase one of GC).
  int resolve_locks(const std::string& pool,
                    const std::string& oid,
                    uint64_t safe_point,
                    uint64_t* out_resolved) {
    if (out_resolved) *out_resolved = 0;
    if (pool.empty() || oid.empty() || safe_point == 0 || safe_point >= kMaxSafeTs) {
      return -EINVAL;
    }
    uint64_t resolved = 0;
    const uint32_t max_attempts = cfg_.max_lock_resolve_attempts;
    for (uint32_t attempt = 0; attempt < max_attempts; ++attempt) {
      // One pass over all lock entries of the object. Resolving a lock removes
      // it, so the scan is simply repeated until a pass finds none.
      bool saw_lock = false;
      std::string cursor;
      for (;;) {
        ScanLocksOp op;
        op.max_start_ts = safe_point;
        op.cursor = cursor;
        ScanLocksReply rep;
        int r = exec_read_rpc(pool, oid, method::scan_locks, op, rep);
        if (r == -ENOENT) {
          if (out_resolved) *out_resolved = resolved;
          return 0; // no such object: nothing is locked
        }
        if (r < 0) return r;
        for (const auto& [key, lk] : rep.locks) {
          saw_lock = true;
          // caller_start_ts = safe_point pushes the min_commit_ts of a live 2PC
          // primary above the safe point, like a reader at that timestamp.
          int rr = resolve_blocking_lock(KeyRef{pool, oid, key}, lk, safe_point, attempt);
          if (rr == 0) {
            resolved++;
          } else if (rr != -EAGAIN) {
            if (out_resolved) *out_resolved = resolved;
            return rr;
          }
        }
        if (!rep.truncated) break;
        if (rep.cursor.empty() || rep.cursor <= cursor) return -EIO;
        cursor = rep.cursor;
      }
      if (!saw_lock) {
        if (out_resolved) *out_resolved = resolved;
        return 0;
      }
    }
    if (out_resolved) *out_resolved = resolved;
    return -ETIMEDOUT;
  }

  int get_versions(const std::string& pool,
                   const std::string& oid,
                   const std::string& key,
                   uint64_t after_ts,
                   uint64_t until_ts,
                   uint32_t max_versions,
                   std::vector<KeyVersion>& out_versions,
                   bool* out_has_more) {
    out_versions.clear();
    if (out_has_more) *out_has_more = false;
    if (pool.empty() || oid.empty() || key.empty() || key.size() > kMaxKeyLen ||
        until_ts == 0 || until_ts >= kMaxSafeTs || after_ts >= kMaxSafeTs) {
      return -EINVAL;
    }
    if (after_ts >= until_ts) {
      return 0;
    }
    const size_t limit = std::max<uint32_t>(1, max_versions);
    const uint32_t max_attempts = cfg_.max_lock_resolve_attempts;

    // The OSD stores write records in descending commit_ts order. Page
    // downward from `until_ts` to `after_ts`, retaining the earliest `limit`
    // versions in ascending order so callers can stream forward by setting
    // `after_ts = out_versions.back().commit_ts`.
    std::deque<KeyVersion> earliest;
    bool has_more = false;
    uint64_t cur_until = until_ts;
    uint32_t lock_attempts = 0;

    while (cur_until > after_ts) {
      GetVersionsOp op;
      op.key = key;
      op.after_ts = after_ts;
      op.until_ts = cur_until;
      op.max_versions = kMaxScanItems;

      GetVersionsReply rep;
      int r = exec_read_rpc(pool, oid, method::get_versions, op, rep);
      if (r == -ENOENT) {
        break;
      }
      if (r < 0) return r;
      if (rep.status == STATUS_BELOW_GC_SAFE_POINT) {
        return -ESTALE;
      }
      if (rep.status == STATUS_LOCKED) {
        if (lock_attempts >= max_attempts) return -ETIMEDOUT;
        int rr = resolve_blocking_lock(KeyRef{pool, oid, key},
                                       rep.blocking_lock, until_ts, lock_attempts++);
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      if (rep.status != STATUS_OK) {
        return -EIO;
      }

      for (auto& ve : rep.versions) {
        KeyVersion kv;
        kv.commit_ts = ve.commit_ts;
        kv.is_delete = (ve.write_type == WRITE_DELETE);
        kv.value = std::move(ve.value);
        earliest.push_front(std::move(kv));
        if (earliest.size() > limit) {
          earliest.pop_back();
          has_more = true;
        }
      }

      if (!rep.truncated) {
        break;
      }
      if (rep.next_until_ts >= cur_until) {
        return -EIO;
      }
      cur_until = rep.next_until_ts;
    }

    out_versions.reserve(earliest.size());
    for (auto& kv : earliest) {
      out_versions.push_back(std::move(kv));
    }
    if (out_has_more) *out_has_more = has_more;
    return 0;
  }

  int scan_locks(const std::string& pool,
                 const std::string& oid,
                 uint64_t read_ts,
                 std::vector<LockInfo>& out_locks,
                 const std::string& prefix,
                 uint32_t max_locks,
                 bool* out_truncated) {
    out_locks.clear();
    if (out_truncated) *out_truncated = false;
    if (pool.empty() || oid.empty() || read_ts == 0 || read_ts >= kMaxSafeTs ||
        prefix.size() > kMaxKeyLen) {
      return -EINVAL;
    }
    const size_t limit = std::max<uint32_t>(1, max_locks);
    std::string cursor;
    for (;;) {
      ScanLocksOp op;
      op.max_start_ts = read_ts;
      op.cursor = cursor;
      op.max_items = static_cast<uint32_t>(
          std::min<size_t>(kMaxScanItems, limit - out_locks.size()));
      op.check_safe_point = false;
      op.prefix = prefix;

      ScanLocksReply rep;
      int r = exec_read_rpc(pool, oid, method::scan_locks, op, rep);
      if (r == -ENOENT) {
        return 0;
      }
      if (r < 0) return r;

      for (auto& [k, lk] : rep.locks) {
        LockInfo info;
        info.key = std::move(k);
        info.start_ts = lk.start_ts;
        info.min_commit_ts = lk.min_commit_ts;
        info.ttl_ms = lk.ttl_ms;
        info.created_ms = lk.created_ms;
        info.lock_type = lk.lock_type;
        info.use_async_commit = lk.use_async_commit;
        info.primary_pool = std::move(lk.primary.pool);
        info.primary_oid = std::move(lk.primary.oid);
        info.primary_key = std::move(lk.primary.key);
        out_locks.push_back(std::move(info));
        if (out_locks.size() >= limit) {
          if (out_truncated) *out_truncated = rep.truncated;
          return 0;
        }
      }
      if (!rep.truncated) {
        return 0;
      }
      if (rep.cursor.empty() || rep.cursor <= cursor) {
        return -EIO;
      }
      cursor = std::move(rep.cursor);
    }
  }

  // A whole-second option of this client's configuration, in milliseconds.
  // The OSD options of the transaction age limit are meant to be set at the
  // global scope, so a client sees the values the OSDs use.
  int conf_seconds_ms(const char* name, uint64_t& out_ms) {
    out_ms = 0;
    if (!rados_) return -EINVAL;
    std::string v;
    int r = rados_->conf_get(name, v);
    if (r < 0) return r;
    char* end = nullptr;
    errno = 0;
    const unsigned long long secs = std::strtoull(v.c_str(), &end, 10);
    if (errno != 0 || end == v.c_str() || *end != '\0') return -EINVAL;
    out_ms = static_cast<uint64_t>(secs) * 1000ULL;
    return 0;
  }

  // The client's half of the transaction age limit. A read of an object that
  // does not exist never reaches cls_percolator (the OSD answers -ENOENT
  // before the class runs), so the OSD cannot refuse a snapshot that is too
  // old; after GC has removed an emptied object such a reader would be told
  // "not found" where its snapshot still had a value. Checked once the reply
  // is in, so a client that stalled before sending still sees its true age:
  // by the wall clock against the timestamp's physical part, and -- when this
  // client allocated the timestamp -- by the steady clock since it did, which
  // does not depend on the wall clock at all.
  //
  // The limit is the removal horizon H (kRemovalHorizonMs), or this client's
  // osd_percolator_max_txn_age if that is smaller. The OSDs remove an object
  // only once every snapshot that could have seen something in it is older
  // than H plus a clock allowance, so this client's configuration can only
  // make it stricter, never unsafe.
  bool snapshot_too_old(uint64_t ts, bool self_allocated,
                        std::chrono::steady_clock::time_point obtained) {
    uint64_t limit_ms = kRemovalHorizonMs;
    uint64_t debug_ms = 0;
    if (conf_seconds_ms("osd_percolator_debug_removal_horizon", debug_ms) == 0 && debug_ms > 0) {
      limit_ms = debug_ms;
    }
    uint64_t conf_ms = 0;
    if (conf_seconds_ms("osd_percolator_max_txn_age", conf_ms) == 0 && conf_ms > 0) {
      limit_ms = std::min(limit_ms, conf_ms);
    }
    using namespace std::chrono;
    const uint64_t now_ms = static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
    const uint64_t phys_ms = ts >> 18;
    uint64_t age_ms = (now_ms > phys_ms) ? (now_ms - phys_ms) : 0;
    if (self_allocated) {
      const auto held = steady_clock::now() - obtained;
      age_ms = std::max<uint64_t>(
          age_ms, static_cast<uint64_t>(duration_cast<milliseconds>(held).count()));
    }
    return age_ms > limit_ms;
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
  // Keys add() was called on, and the values their ADDs wrote, as far as the
  // prewrite replies told them (see add_result()).
  std::set<FullKey> added_keys_;
  std::map<FullKey, std::vector<int64_t>> add_results_;
  // Sequence logs appended to (by sequence key): their prefix, and the first
  // number a prewrite reply reported.
  std::map<FullKey, std::string> seq_prefixes_;
  std::map<FullKey, uint64_t> seq_firsts_;

  // Whether `fk` belongs to a log this transaction appended to: its sequence
  // key or a key under its prefix.
  bool seq_reserved(const FullKey& fk) const {
    for (const auto& [sk, pfx] : seq_prefixes_) {
      if (sk.pool != fk.pool || sk.oid != fk.oid) continue;
      if (sk.key == fk.key || fk.key.rfind(pfx, 0) == 0) return true;
    }
    return false;
  }
  // Whether a scan of `prefix` on the object could return such a key.
  bool seq_scan_overlaps(const std::string& pool, const std::string& oid,
                         const std::string& prefix) const {
    for (const auto& [sk, pfx] : seq_prefixes_) {
      if (sk.pool != pool || sk.oid != oid) continue;
      if (sk.key.rfind(prefix, 0) == 0 || pfx.rfind(prefix, 0) == 0 ||
          prefix.rfind(pfx, 0) == 0) {
        return true;
      }
    }
    return false;
  }
  void note_seq_first(const FullKey& fk, int64_t first) {
    if (first > 0) seq_firsts_[fk] = static_cast<uint64_t>(first);
  }

  int append(const std::string& pool, const std::string& oid, const std::string& seq_key,
             const std::string& prefix, ceph::bufferlist value, const std::string& trim_key) {
    if (finalized_) return -EINVAL;
    if (read_only_) return -EROFS;
    if (pool.empty() || oid.empty() || seq_key.empty() || seq_key.size() > kMaxKeyLen ||
        prefix.empty() || prefix.size() + 16 > kMaxKeyLen || trim_key.size() > kMaxKeyLen ||
        seq_key.rfind(prefix, 0) == 0 || trim_key == seq_key ||
        (!trim_key.empty() && trim_key.rfind(prefix, 0) == 0)) {
      return -EINVAL;
    }
    if (value.length() > kMaxValueLen) return -EFBIG;
    FullKey fk{pool, oid, seq_key};
    auto it = writes_.find(fk);
    if (it != writes_.end()) {
      PrewriteMutation& m = it->second;
      if (m.lock_type != LOCK_SEQ_APPEND || m.seq_prefix != prefix ||
          m.seq_trim_key != trim_key) {
        return -EINVAL;
      }
      if (m.seq_entries.size() >= kMaxSeqAppend) return -E2BIG;
      m.seq_entries.push_back(std::move(value));
      return 0;
    }
    // Another log of the object with a nesting prefix, or a buffered write
    // to a key of this log.
    for (const auto& [sk, pfx] : seq_prefixes_) {
      if (sk.pool == pool && sk.oid == oid &&
          (pfx.rfind(prefix, 0) == 0 || prefix.rfind(pfx, 0) == 0 ||
           seq_key.rfind(pfx, 0) == 0 || sk.key.rfind(prefix, 0) == 0)) {
        return -EINVAL;
      }
    }
    auto w = writes_.lower_bound(FullKey{pool, oid, prefix});
    if (w != writes_.end() && w->first.pool == pool && w->first.oid == oid &&
        w->first.key.rfind(prefix, 0) == 0) {
      return -EINVAL;
    }
    PrewriteMutation m;
    m.key = seq_key;
    m.lock_type = LOCK_SEQ_APPEND;
    m.seq_prefix = prefix;
    m.seq_trim_key = trim_key;
    m.seq_entries.push_back(std::move(value));
    writes_[fk] = std::move(m);
    seq_prefixes_[std::move(fk)] = prefix;
    return 0;
  }

  int append_result(const std::string& pool, const std::string& oid,
                    const std::string& seq_key, uint64_t& out_first, uint32_t& out_count) {
    FullKey fk{pool, oid, seq_key};
    auto wit = writes_.find(fk);
    if (wit == writes_.end() || wit->second.lock_type != LOCK_SEQ_APPEND) return -EINVAL;
    if (stats_.outcome != TxnOutcome::COMMITTED || read_only_) return -ENOTCONN;
    const uint32_t count = static_cast<uint32_t>(wit->second.seq_entries.size());
    auto fit = seq_firsts_.find(fk);
    if (fit == seq_firsts_.end()) {
      // Not in the prewrite reply: the sequence key's committed value is the
      // last number of the transaction's entries.
      ceph::bufferlist v;
      int r = read_own_committed(pool, oid, seq_key, v);
      if (r < 0) return r;
      if (v.length() != kAddValueLen) return -EIO;
      const int64_t last = decode_add_value(v);
      if (last < static_cast<int64_t>(count)) return -EIO;
      fit = seq_firsts_.emplace(fk, static_cast<uint64_t>(last) - count + 1).first;
    }
    out_first = fit->second;
    out_count = count;
    return 0;
  }

  // One log_read call at start_ts_, resolving locks like get().
  int rpc_log_read(const std::string& pool, const std::string& oid, const LogReadOp& op,
                   LogReadReply& rep) {
    const uint32_t max_attempts = client_->cfg_.max_lock_resolve_attempts;
    for (uint32_t attempt = 0; attempt < max_attempts; ++attempt) {
      rep = LogReadReply{};
      int r = client_->exec_read_rpc(pool, oid, method::log_read, op, rep);
      if (r == -ENOENT) {
        if (client_->snapshot_too_old(start_ts_, ts_self_allocated_, ts_obtained_)) {
          return -ESTALE;
        }
        rep = LogReadReply{}; // no object: an empty log
        return 0;
      }
      if (r < 0) return r;
      if (rep.status == STATUS_TXN_TOO_OLD || rep.status == STATUS_BELOW_GC_SAFE_POINT) {
        return -ESTALE;
      }
      if (rep.status == STATUS_OK) return 0;
      if (rep.status == STATUS_LOCKED) {
        int rr = client_->resolve_blocking_lock(KeyRef{pool, oid, rep.locked_key},
                                                rep.blocking_lock, start_ts_, attempt);
        if (rr == 0) stats_.locks_resolved++;
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue;
      }
      return -EIO;
    }
    return -ETIMEDOUT;
  }

  // This transaction's own buffered trim point for `trim_key` (0: none).
  uint64_t own_trim(const std::string& pool, const std::string& oid,
                    const std::string& trim_key) const {
    if (trim_key.empty()) return 0;
    auto it = writes_.find(FullKey{pool, oid, trim_key});
    if (it == writes_.end() || it->second.lock_type != LOCK_PUT ||
        it->second.value.length() != kAddValueLen) {
      return 0;
    }
    const int64_t v = decode_add_value(it->second.value);
    return v > 0 ? static_cast<uint64_t>(v) : 0;
  }

  int log_list(const std::string& pool, const std::string& oid, const std::string& seq_key,
               uint64_t after, uint32_t max_items, std::vector<LogEntry>& out,
               uint64_t& out_last, uint64_t& out_trimmed, bool* out_more) {
    if (finalized_ || pool.empty() || oid.empty() || seq_key.empty() ||
        seq_key.size() > kMaxKeyLen) {
      return -EINVAL;
    }
    out.clear();
    out_last = 0;
    out_trimmed = 0;
    if (out_more) *out_more = false;
    if (seq_prefixes_.count(FullKey{pool, oid, seq_key})) return -EINPROGRESS;
    LogReadOp op;
    op.seq_key = seq_key;
    op.read_ts = start_ts_;
    op.after = after;
    op.max_items = max_items;
    LogReadReply rep;
    int r = rpc_log_read(pool, oid, op, rep);
    if (r < 0) return r;
    // Our own buffered trim hides what it trims.
    const uint64_t mine = own_trim(pool, oid, rep.trim_key);
    if (mine > rep.trimmed_through) {
      if (mine > op.after && rep.first <= mine) {
        op.after = mine;
        r = rpc_log_read(pool, oid, op, rep);
        if (r < 0) return r;
      }
      rep.trimmed_through = std::max(rep.trimmed_through, mine);
    }
    if (!rep.entries.empty() && rep.first == 0) return -EIO;
    for (size_t i = 0; i < rep.entries.size(); ++i) {
      out.push_back(LogEntry{rep.first + i, std::move(rep.entries[i])});
    }
    out_last = rep.last;
    out_trimmed = rep.trimmed_through;
    if (out_more) *out_more = rep.more;
    return 0;
  }

  int log_trim(const std::string& pool, const std::string& oid, const std::string& seq_key,
               uint64_t through) {
    if (finalized_) return -EINVAL;
    if (read_only_) return -EROFS;
    if (pool.empty() || oid.empty() || seq_key.empty() || seq_key.size() > kMaxKeyLen) {
      return -EINVAL;
    }
    if (seq_prefixes_.count(FullKey{pool, oid, seq_key})) return -EINPROGRESS;
    LogReadOp op;
    op.seq_key = seq_key;
    op.read_ts = start_ts_;
    op.max_items = 0;
    LogReadReply rep;
    int r = rpc_log_read(pool, oid, op, rep);
    if (r < 0) return r;
    if (through > rep.last) return -ERANGE;
    if (rep.trim_key.empty()) return through == 0 ? 0 : -EINVAL;
    const uint64_t cur = std::max(rep.trimmed_through, own_trim(pool, oid, rep.trim_key));
    if (through <= cur) return 0; // never backwards
    return buffer_write(pool, oid, rep.trim_key, LOCK_PUT,
                        encode_add_value(static_cast<int64_t>(through)), AssertMode::NONE);
  }
  TxnStats stats_;
  // When this client allocated start_ts_ itself: since when it has had it,
  // by a clock that does not depend on the wall clock (snapshot_too_old).
  bool ts_self_allocated_ = false;
  std::chrono::steady_clock::time_point ts_obtained_{};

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
      ts_obtained_ = std::chrono::steady_clock::now();
      int r = client_->alloc_read_ts(start_ts_);
      if (r < 0) return r;
      ts_self_allocated_ = true;
    } else {
      ts_obtained_ = std::chrono::steady_clock::now();
      int r = client_->alloc_ts(start_ts_);
      if (r < 0) return r;
      ts_self_allocated_ = true;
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
    // A log appended to: its sequence key and entries are only known at commit.
    if (seq_reserved(fk)) return -EINPROGRESS;
    auto wit = writes_.find(fk);
    if (wit != writes_.end() && wit->second.lock_type == LOCK_ADD) {
      // The value an ADD writes depends on the newest version at prewrite
      // time, which this transaction cannot know before it commits.
      return -EINPROGRESS;
    }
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
      bool absent = false;
      int r = client_->rpc_get(pool, oid, op, rep, &absent);
      if (r < 0) return r;
      if (absent && client_->snapshot_too_old(start_ts_, ts_self_allocated_, ts_obtained_)) {
        return -ESTALE;
      }
      if (rep.status == STATUS_TXN_TOO_OLD || rep.status == STATUS_BELOW_GC_SAFE_POINT) {
        return -ESTALE;
      }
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
           uint32_t max_items,
           const std::string& start_after,
           bool* out_more) {
    if (finalized_ || pool.empty() || oid.empty()) return -EINVAL;
    out_items.clear();
    if (out_more) *out_more = false;
    const uint64_t want = std::max<uint32_t>(1, max_items);
    if (seq_scan_overlaps(pool, oid, prefix)) return -EINPROGRESS; // see get()

    // Our own buffered deletes hide committed keys, so ask the OSD for that
    // many more to still be able to return `want` of them.
    uint64_t buffered_deletes = 0;
    for (const auto& [fk, mut] : writes_) {
      if (fk.pool == pool && fk.oid == oid && fk.key > start_after &&
          fk.key.rfind(prefix, 0) == 0) {
        if (mut.lock_type == LOCK_ADD) return -EINPROGRESS; // see get()
        if (mut.lock_type == LOCK_DELETE) buffered_deletes++;
      }
    }
    const uint64_t target = want + buffered_deletes;

    // One OSD call returns a bounded page (see ScanOp), so collect pages until
    // there are enough keys or the prefix is exhausted.
    std::map<std::string, ceph::bufferlist> committed;
    std::string dir_cursor = start_after;
    std::string lock_cursor;
    bool locks_checked = false;
    bool eof = false;
    uint32_t lock_attempts = 0;
    const uint32_t max_attempts = client_->cfg_.max_lock_resolve_attempts;
    while (committed.size() < target) {
      ScanOp op;
      op.prefix = prefix;
      op.read_ts = start_ts_;
      op.max_items = static_cast<uint32_t>(
          std::min<uint64_t>(kMaxScanItems, target - committed.size()));
      op.start_after = dir_cursor;
      op.lock_cursor = lock_cursor;
      op.locks_checked = locks_checked;
      ScanReply rep;
      bool absent = false;
      int r = client_->rpc_scan(pool, oid, op, rep, &absent);
      if (r < 0) return r;
      if (absent && client_->snapshot_too_old(start_ts_, ts_self_allocated_, ts_obtained_)) {
        return -ESTALE;
      }
      if (rep.status == STATUS_TXN_TOO_OLD || rep.status == STATUS_BELOW_GC_SAFE_POINT) {
        return -ESTALE;
      }
      if (rep.status == STATUS_LOCKED) {
        if (lock_attempts >= max_attempts) return -ETIMEDOUT;
        int rr = client_->resolve_blocking_lock(KeyRef{pool, oid, rep.locked_key},
                                                rep.blocking_lock, start_ts_, lock_attempts++);
        if (rr == 0) stats_.locks_resolved++;
        if (rr < 0 && rr != -EAGAIN) return rr;
        continue; // same cursors: the lock pre-pass looks at that lock again
      }
      if (rep.status != STATUS_OK) {
        return -EIO;
      }
      if (!rep.lock_cursor.empty()) {
        if (rep.lock_cursor <= lock_cursor) return -EIO;
        lock_cursor = rep.lock_cursor; // lock pre-pass not finished yet
        continue;
      }
      // The pre-pass is complete. A lock written from now on cannot commit at
      // or below start_ts_ (the OSD has seen our read timestamp), so the
      // remaining pages need not repeat it.
      locks_checked = true;
      lock_cursor.clear();
      for (auto& [k, v] : rep.items) {
        committed[k] = std::move(v);
      }
      if (!rep.truncated) {
        eof = true;
        break;
      }
      if (rep.resume_after.empty() || rep.resume_after <= dir_cursor) {
        return -EIO; // the OSD must make progress
      }
      dir_cursor = rep.resume_after;
    }

    // Merge our own buffered writes. Committed keys are known up to dir_cursor
    // (or to the end of the prefix); a buffered PUT beyond that belongs to a
    // later page.
    out_items = std::move(committed);
    for (const auto& [fk, mut] : writes_) {
      if (fk.pool != pool || fk.oid != oid || !(fk.key > start_after) ||
          fk.key.rfind(prefix, 0) != 0) {
        continue;
      }
      if (mut.lock_type == LOCK_DELETE) {
        out_items.erase(fk.key);
      } else if (mut.lock_type == LOCK_PUT) {
        if (eof || fk.key <= dir_cursor) {
          out_items[fk.key] = mut.value;
        }
      }
    }
    bool trimmed = false;
    while (out_items.size() > want) {
      out_items.erase(std::prev(out_items.end()));
      trimmed = true;
    }
    if (out_more) *out_more = trimmed || !eof;
    return 0;
  }

  int scan_page(const std::string& pool,
                const std::string& oid,
                const std::string& prefix,
                std::map<std::string, ceph::bufferlist>& out_items,
                const ScanOptions& opts,
                ScanResult* out_result) {
    if (out_result) *out_result = ScanResult{};
    bool more = false;
    int r = scan(pool, oid, prefix, out_items, opts.max_items, opts.start_after, &more);
    if (r < 0) return r;
    if (out_result) {
      out_result->truncated = more;
      if (!out_items.empty()) {
        out_result->next_start_after = out_items.rbegin()->first;
      }
    }
    return 0;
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
    // The keys of a log appended to are the OSD's to write (see append()).
    if (seq_reserved(fk)) return -EINVAL;
    auto existing = writes_.find(fk);
    if (lock_type == LOCK_ONLY && existing != writes_.end()) {
      // lock_key() after add(): the ADD skips the conflict check the lock
      // asks for, so the pair is refused rather than silently weakened.
      if (existing->second.lock_type == LOCK_ADD) return -EINVAL;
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
    added_keys_.erase(fk); // a put() / del() replaces an earlier add()
    writes_[std::move(fk)] = std::move(m);
    return 0;
  }

  // add(): fold into what the transaction already buffered for the key.
  // An ADD is a vector of n = delta.size() int64 elements (1..kMaxAddElems);
  // the scalar add() is n = 1. Element-wise:
  //   nothing                -> ADD(delta)
  //   lock_key               -> -EINVAL             (see buffer_write)
  //   ADD(d), n elements     -> ADD(d + delta)
  //   PUT(v), v n x 8 bytes  -> PUT(v + delta)     (the base is this transaction's own write)
  //   ADD / PUT of another length -> -EBADMSG      (not a counter of this length)
  //   DELETE                 -> PUT(delta)          (a deleted key counts as n zeros)
  // int64 overflow in any element -> -ERANGE, nothing changed. A put() or
  // del() after add() replaces the ADD. An existence assertion buffered on the
  // key is kept on the folded PUT; an ADD itself carries none.
  int buffer_add(const std::string& pool, const std::string& oid,
                 const std::string& key, const std::vector<int64_t>& delta) {
    if (finalized_) return -EINVAL;
    if (read_only_) return -EROFS;
    if (pool.empty() || oid.empty() || key.empty() || key.size() > kMaxKeyLen) {
      return -EINVAL;
    }
    if (delta.empty() || delta.size() > kMaxAddElems) return -EINVAL;
    FullKey fk{pool, oid, key};
    if (seq_reserved(fk)) return -EINVAL;
    auto it = writes_.find(fk);
    PrewriteMutation m;
    m.key = key;
    if (it != writes_.end() && it->second.lock_type == LOCK_ONLY) return -EINVAL;
    if (it == writes_.end()) {
      m.lock_type = LOCK_ADD;
      m.value = encode_add_vec(delta);
    } else {
      const PrewriteMutation& cur = it->second;
      std::vector<int64_t> base(delta.size(), 0);
      if (cur.lock_type == LOCK_ADD || cur.lock_type == LOCK_PUT) {
        if (cur.value.length() != delta.size() * kAddValueLen) return -EBADMSG;
        base = decode_add_vec(cur.value);
      }
      std::vector<int64_t> sum(delta.size(), 0);
      for (size_t e = 0; e < delta.size(); ++e) {
        if (__builtin_add_overflow(base[e], delta[e], &sum[e])) return -ERANGE;
      }
      m.lock_type = (cur.lock_type == LOCK_ADD) ? LOCK_ADD : LOCK_PUT;
      m.assert_mode = (cur.lock_type == LOCK_ADD) ? ASSERT_NONE : cur.assert_mode;
      m.value = encode_add_vec(sum);
    }
    writes_[fk] = std::move(m);
    added_keys_.insert(std::move(fk));
    return 0;
  }

  // Records the ADD (and SEQ_APPEND) results a prewrite reply carries for the
  // mutations sent to `loc` (see PrewriteReply::add_results).
  void note_add_results(const ObjLoc& loc, const std::vector<PrewriteMutation>& muts,
                        const PrewriteReply& rep) {
    size_t nvals = 0;
    for (const auto& m : muts) nvals += result_count(m);
    if (nvals == 0 || rep.add_results.size() != nvals) return;
    size_t i = 0;
    for (const auto& m : muts) {
      const size_t n = result_count(m);
      if (n == 0) continue;
      std::vector<int64_t> v(rep.add_results.begin() + i, rep.add_results.begin() + i + n);
      i += n;
      if (m.lock_type == LOCK_ADD) {
        add_results_[FullKey{loc.pool, loc.oid, m.key}] = std::move(v);
      } else {
        note_seq_first(FullKey{loc.pool, loc.oid, m.key}, v[0]);
      }
    }
  }

  // How many values a mutation contributes to PrewriteReply::add_results.
  static size_t result_count(const PrewriteMutation& m) {
    if (m.lock_type == LOCK_ADD) return m.value.length() / kAddValueLen;
    if (m.lock_type == LOCK_SEQ_APPEND) return 1;
    return 0;
  }

  // The committed value of `key` this transaction wrote, from txn_values.
  int read_own_committed(const std::string& pool, const std::string& oid,
                         const std::string& key, ceph::bufferlist& out) {
    TxnValuesOp op;
    op.start_ts = start_ts_;
    op.keys.push_back(key);
    TxnValuesReply rep;
    int r = client_->exec_read_rpc(pool, oid, method::txn_values, op, rep);
    if (r < 0) return r;
    if (rep.status.size() != 1 || rep.status[0] != STATUS_COMMITTED) return -ENOENT;
    out = std::move(rep.values[0]);
    return 0;
  }

  int add_result(const std::string& pool, const std::string& oid,
                 const std::string& key, std::vector<int64_t>& out) {
    FullKey fk{pool, oid, key};
    if (!added_keys_.count(fk)) return -EINVAL;
    if (stats_.outcome != TxnOutcome::COMMITTED || read_only_) return -ENOTCONN;
    auto rit = add_results_.find(fk);
    if (rit != add_results_.end()) {
      out = rit->second;
      return 0;
    }
    auto wit = writes_.find(fk);
    if (wit == writes_.end()) return -EIO;
    const size_t want = wit->second.value.length();
    if (wit->second.lock_type == LOCK_PUT) {
      // folded onto this transaction's own PUT / DELETE: the value is known
      if (!add_value_len_ok(want)) return -EIO;
      out = decode_add_vec(wit->second.value);
      return 0;
    }
    // More results than fit in a prewrite reply: read the commit record.
    ceph::bufferlist v;
    int r = read_own_committed(pool, oid, key, v);
    if (r < 0) return r;
    if (v.length() != want) return -EIO;
    out = decode_add_vec(v);
    add_results_[fk] = out;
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
    stats_.primary_pool = primary_ref.pool;
    stats_.primary_oid = primary_ref.oid;
    stats_.primary_key = primary_ref.key;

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
    // A fresh max_commit_ts window: after a lock wait (the old one has likely
    // been overtaken by commits made meanwhile) and after a 1PC bound refusal.
    // If the TSO cannot be reached the old window stays: it is still valid.
    auto renew_window = [&]() {
      uint64_t fresh = 0;
      if ((try_1pc || try_async) && client_->alloc_max_commit_ts(fresh) == 0) {
        max_commit_ts = std::max(max_commit_ts, fresh);
      }
    };
    uint32_t bound_refusals = 0;
    if (try_1pc && client_->cfg_.debug_stale_first_one_pc_window) {
      max_commit_ts = start_ts_; // test only: stale until renewed
    }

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
        pop.refuse_one_pc_bound =
            pop.try_one_pc && bound_refusals < client_->cfg_.one_pc_bound_retries;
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
          note_add_results(primary_loc, pop.mutations, prep);
          stats_.used_one_pc = (prep.status == STATUS_ONE_PC_COMMITTED);
          stats_.commit_ts = prep.one_pc_commit_ts;
          stats_.outcome = TxnOutcome::COMMITTED;
          return 0;
        }
        if (prep.status == STATUS_OK) {
          note_add_results(primary_loc, pop.mutations, prep);
          if (prep.fell_back_2pc) {
            fell_back_2pc = true;
            stats_.fell_back_2pc = true;
            if (pop.try_one_pc) {
              // The OSD reports the PG interval only while its CM is unsynced.
              stats_.one_pc_fallback = prep.cur_interval > 0 ? 1 : 2;
            }
          }
          if ((try_async || try_1pc) && prep.cur_interval > 0) {
            unsynced_objs[primary_loc] = {prep.cur_pg_seed, prep.cur_interval};
          }
          final_min_commit_ts = std::max(final_min_commit_ts, prep.min_commit_ts);
          prewritten_objs.push_back(primary_loc);
          done = true;
          break;
        }
        if (prep.status == STATUS_ONE_PC_BOUND && pop.refuse_one_pc_bound) {
          bound_refusals++;
          stats_.one_pc_bound_retries++;
          renew_window();
          continue;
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
          renew_window();
          continue;
        }
        stats_.outcome = TxnOutcome::ABORTED;
        if (prep.status == STATUS_ALREADY_EXISTS) return -EEXIST;
        if (prep.status == STATUS_NOT_EXISTS) return -ENOENT;
        if (prep.status == STATUS_ADD_BAD_BASE) return -EBADMSG;
        if (prep.status == STATUS_ADD_OVERFLOW) return -ERANGE;
        // Too old and no trace of this transaction on the primary: it never
        // prewrote it (the primary is prewritten first), a definite abort.
        if (prep.status == STATUS_TXN_TOO_OLD) return -ESTALE;
        // GC may have collected this transaction's own records: an earlier
        // attempt (e.g. a 1PC commit whose reply was lost) may have committed.
        if (prep.status == STATUS_BELOW_GC_SAFE_POINT) {
          stats_.outcome = TxnOutcome::UNKNOWN;
          return -ESTALE;
        }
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
        bool below_gc_safe_point = false;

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
            note_add_results(s->loc, by_obj.at(s->loc), prep);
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
            else if (prep.status == STATUS_ADD_BAD_BASE) err = -EBADMSG;
            else if (prep.status == STATUS_ADD_OVERFLOW) err = -ERANGE;
            else if (prep.status == STATUS_TXN_TOO_OLD) err = -ESTALE;
            else if (prep.status == STATUS_BELOW_GC_SAFE_POINT) {
              err = -ESTALE;
              below_gc_safe_point = true;
            }
            if (first_definite_err == 0) first_definite_err = err;
          }
        }

        if (first_definite_err != 0) {
          for (const auto& loc : transport_errored) prewritten_objs.push_back(loc);
          bool committed_anyway = rollback_objs_parallel(prewritten_objs, by_obj);
          // Below a GC safe point the outcome is unknown whatever the
          // rollback of the other objects answered.
          stats_.outcome = (committed_anyway || below_gc_safe_point)
                               ? TxnOutcome::UNKNOWN : TxnOutcome::ABORTED;
          return below_gc_safe_point ? -ESTALE : first_definite_err;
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
        if (!locks_to_resolve.empty()) renew_window();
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
              uint32_t max_items,
              const std::string& start_after,
              bool* out_more) {
  if (!impl_) return -EINVAL;
  return impl_->scan(pool, oid, prefix, out_items, max_items, start_after, out_more);
}

int Txn::scan_page(const std::string& pool,
                   const std::string& oid,
                   const std::string& prefix,
                   std::map<std::string, ceph::bufferlist>& out_items,
                   const ScanOptions& opts,
                   ScanResult* out_result) {
  if (!impl_) return -EINVAL;
  return impl_->scan_page(pool, oid, prefix, out_items, opts, out_result);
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

int Txn::add(const std::string& pool,
             const std::string& oid,
             const std::string& key,
             int64_t delta) {
  if (!impl_) return -EINVAL;
  return impl_->buffer_add(pool, oid, key, std::vector<int64_t>{delta});
}

int Txn::add_vec(const std::string& pool,
                 const std::string& oid,
                 const std::string& key,
                 const std::vector<int64_t>& delta) {
  if (!impl_) return -EINVAL;
  return impl_->buffer_add(pool, oid, key, delta);
}

int Txn::add_result(const std::string& pool,
                    const std::string& oid,
                    const std::string& key,
                    int64_t& out_value) {
  if (!impl_) return -EINVAL;
  std::vector<int64_t> v;
  int r = impl_->add_result(pool, oid, key, v);
  if (r < 0) return r;
  if (v.size() != 1) return -EBADMSG;
  out_value = v[0];
  return 0;
}

int Txn::append(const std::string& pool,
                const std::string& oid,
                const std::string& seq_key,
                const std::string& prefix,
                ceph::bufferlist value,
                const std::string& trim_key) {
  if (!impl_) return -EINVAL;
  return impl_->append(pool, oid, seq_key, prefix, std::move(value), trim_key);
}

int Txn::append_result(const std::string& pool,
                       const std::string& oid,
                       const std::string& seq_key,
                       uint64_t& out_first,
                       uint32_t& out_count) {
  if (!impl_) return -EINVAL;
  return impl_->append_result(pool, oid, seq_key, out_first, out_count);
}

int Txn::log_list(const std::string& pool,
                  const std::string& oid,
                  const std::string& seq_key,
                  uint64_t after,
                  uint32_t max_items,
                  std::vector<LogEntry>& out_entries,
                  uint64_t& out_last,
                  uint64_t& out_trimmed_through,
                  bool* out_more) {
  if (!impl_) return -EINVAL;
  return impl_->log_list(pool, oid, seq_key, after, max_items, out_entries, out_last,
                         out_trimmed_through, out_more);
}

int Txn::log_trim(const std::string& pool,
                  const std::string& oid,
                  const std::string& seq_key,
                  uint64_t through) {
  if (!impl_) return -EINVAL;
  return impl_->log_trim(pool, oid, seq_key, through);
}

int Txn::add_result_vec(const std::string& pool,
                        const std::string& oid,
                        const std::string& key,
                        std::vector<int64_t>& out_values) {
  if (!impl_) return -EINVAL;
  return impl_->add_result(pool, oid, key, out_values);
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

Client::~Client() {
  impl_->async_pool_.shutdown(); // before any member goes away
}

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
                          uint64_t* out_read_ts,
                          bool* out_more) {
  std::unique_ptr<Txn> txn;
  int r = begin_read_only(txn);
  if (r < 0) return r;
  if (out_read_ts) *out_read_ts = txn->start_ts();
  return txn->scan(pool, oid, prefix, out_items, max_items, std::string(), out_more);
}

int Client::snapshot_scan_page(const std::string& pool,
                               const std::string& oid,
                               const std::string& prefix,
                               std::map<std::string, ceph::bufferlist>& out_items,
                               const ScanOptions& opts,
                               ScanResult* out_result,
                               uint64_t* out_read_ts) {
  std::unique_ptr<Txn> txn;
  int r = begin_read_only(txn);
  if (r < 0) return r;
  if (out_read_ts) *out_read_ts = txn->start_ts();
  return txn->scan_page(pool, oid, prefix, out_items, opts, out_result);
}

int Client::snapshot_log_list(const std::string& pool,
                              const std::string& oid,
                              const std::string& seq_key,
                              uint64_t after,
                              uint32_t max_items,
                              LogListResult& out) {
  out = LogListResult{};
  std::unique_ptr<Txn> txn;
  int r = begin_read_only(txn);
  if (r < 0) return r;
  out.read_ts = txn->start_ts();
  return txn->log_list(pool, oid, seq_key, after, max_items, out.entries, out.last,
                       out.trimmed_through, &out.more);
}

int Client::resolve_locks(const std::string& pool,
                          const std::string& oid,
                          uint64_t safe_point,
                          uint64_t* out_resolved) {
  return impl_->resolve_locks(pool, oid, safe_point, out_resolved);
}

int Client::list_keys(const std::string& pool,
                      const std::string& oid,
                      const std::string& prefix,
                      const std::string& start_after,
                      uint32_t max_keys,
                      std::vector<std::string>& out_keys,
                      bool* out_truncated,
                      std::string* out_next_start_after) {
  if (pool.empty() || oid.empty()) return -EINVAL;
  out_keys.clear();
  if (out_truncated) *out_truncated = false;
  if (out_next_start_after) out_next_start_after->clear();
  ListKeysOp op;
  op.prefix = prefix;
  op.start_after = start_after;
  op.max_keys = max_keys;
  ListKeysReply rep;
  int r = impl_->rpc_list_keys(pool, oid, op, rep);
  if (r < 0) return r;
  out_keys = std::move(rep.keys);
  if (out_truncated) *out_truncated = rep.truncated;
  if (out_next_start_after) *out_next_start_after = std::move(rep.next_start_after);
  return 0;
}

int Client::resolve_txn_status(const std::string& pool,
                               const std::string& oid,
                               const std::string& primary_key,
                               uint64_t start_ts,
                               TxnOutcome& out_outcome,
                               uint64_t* out_commit_ts) {
  return impl_->resolve_txn_status(pool, oid, primary_key, start_ts, out_outcome, out_commit_ts);
}

int Client::get_versions(const std::string& pool,
                         const std::string& oid,
                         const std::string& key,
                         uint64_t after_ts,
                         uint64_t until_ts,
                         uint32_t max_versions,
                         std::vector<KeyVersion>& out_versions,
                         bool* out_has_more) {
  return impl_->get_versions(pool, oid, key, after_ts, until_ts, max_versions,
                             out_versions, out_has_more);
}

int Client::scan_locks(const std::string& pool,
                       const std::string& oid,
                       uint64_t read_ts,
                       std::vector<LockInfo>& out_locks,
                       const std::string& prefix,
                       uint32_t max_locks,
                       bool* out_truncated) {
  return impl_->scan_locks(pool, oid, read_ts, out_locks, prefix, max_locks, out_truncated);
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

const ClientConfig& Client::config() const {
  return impl_->cfg_;
}

Client::AsyncPool& Client::async_pool() const {
  return impl_->async_pool_;
}

// ---- Whole-pool MVCC garbage collection (Client::gc_run) ----
//
// See doc/dev/percolator.rst, "Garbage collection", for why the two passes,
// their order and the effective safe point are what make this safe.

namespace {

uint64_t wall_now_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

} // anonymous namespace

struct Client::GcRunner {
  Client::Impl& cli;
  const GcRunOptions& opts;
  GcRunReport& rep;
  int first_err = 0;

  void note(const std::string& s) {
    if (rep.notes.size() < opts.max_notes) {
      rep.notes.push_back(s);
    }
  }

  void fail(const std::string& what, int r) {
    rep.objects_failed++;
    if (first_err == 0) first_err = r;
    note(what + ": error " + std::to_string(r));
  }

  // Class calls on one listed object, through an IoCtx that carries the
  // locator key the object was listed with (the transaction client never sets
  // one, but a raw RADOS user of the pool may have).
  template <typename Method, typename Req, typename Rep>
  static int obj_write(librados::IoCtx& io, const std::string& oid, const Method& m,
                       const Req& req, Rep& reply) {
    ceph::bufferlist in, out;
    req.encode(in);
    int rval = 0;
    librados::ObjectWriteOperation wop;
    wop.assert_exists(); // never create an object
    wop.exec(m, in, &out, &rval);
    int r = io.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  template <typename Method, typename Req, typename Rep>
  static int obj_read(librados::IoCtx& io, const std::string& oid, const Method& m,
                      const Req& req, Rep& reply) {
    ceph::bufferlist in, out;
    req.encode(in);
    int rval = 0;
    librados::ObjectReadOperation rop;
    rop.exec(m, in, &out, &rval);
    ceph::bufferlist dummy;
    // On the primary, like every Percolator read (see kPrimaryReadFlags).
    int r = io.operate(oid, &rop, &dummy, librados::OPERATION_ORDER_READS_WRITES);
    if (r < 0) return r;
    if (rval < 0) return rval;
    if (!wire::decode_full(out, reply)) return -EIO;
    return 0;
  }

  // Lists the objects of every pool and calls fn(pool, io, oid) for each;
  // fn returns false to stop. -errno if a listing failed.
  template <typename Fn>
  int for_each_object(Fn&& fn) {
    for (const auto& pool : opts.pools) {
      librados::IoCtx base;
      int r = cli.get_ioctx(pool, base);
      if (r < 0) {
        note("pool " + pool + ": cannot open: error " + std::to_string(r));
        return r;
      }
      librados::IoCtx io;
      io.dup(base);
      io.set_namespace(""); // transactions only ever address the default namespace
      try {
        for (auto it = io.nobjects_begin(); it != io.nobjects_end(); ++it) {
          librados::IoCtx oio;
          oio.dup(io);
          if (!it->get_locator().empty()) {
            oio.locator_set_key(it->get_locator());
          }
          if (!fn(pool, oio, it->get_oid(), it->get_locator())) {
            return 0;
          }
        }
      } catch (const std::exception& e) {
        note("pool " + pool + ": listing failed: " + e.what());
        return -EIO;
      }
    }
    return 0;
  }

  int choose_safe_point() {
    uint64_t max_age_ms = 0, margin_ms = 0;
    int r = cli.conf_seconds_ms("osd_percolator_max_txn_age", max_age_ms);
    if (r == 0) r = cli.conf_seconds_ms("osd_percolator_gc_safety_margin", margin_ms);
    if (r < 0) {
      note("cannot read osd_percolator_max_txn_age / osd_percolator_gc_safety_margin: error " +
           std::to_string(r));
      return r;
    }
    const uint64_t now = wall_now_ms();
    const uint64_t newest_ms = max_age_ms + margin_ms;
    if (opts.safe_point != 0) {
      rep.requested_safe_point = opts.safe_point;
      if (opts.safe_point >= kMaxSafeTs) return -EINVAL;
      // Checked against this client's clock before anything is listed, so
      // that from here on no transaction at or below the safe point can
      // prewrite anywhere (the OSDs check again on every call).
      if ((opts.safe_point >> 18) + newest_ms > now) {
        note("safe point " + std::to_string(opts.safe_point) +
             " is too recent: its physical time must be at least " +
             std::to_string(newest_ms) + " ms in the past");
        return -ERANGE;
      }
      return 0;
    }
    if (now <= newest_ms + opts.clock_slack_ms) return -EINVAL;
    const uint64_t phys = now - newest_ms - opts.clock_slack_ms;
    uint64_t sp = (phys << 18) | ((1ULL << 18) - 1);
    // Never above the current TSO time either: a safe point in the TSO
    // future would refuse transactions that have not even started. A TSO
    // timeline that leads the wall clock just leaves the wall-clock bound.
    uint64_t tso_now = 0;
    r = cli.alloc_read_ts(tso_now);
    if (r < 0) {
      note("cannot read the TSO: error " + std::to_string(r));
      return r;
    }
    if (tso_now <= 1) return -EINVAL;
    sp = std::min(sp, tso_now - 1);
    rep.requested_safe_point = sp;
    return 0;
  }

  // Pass 1 on one object. Returns false (stop listing) only when the OSD
  // refuses the safe point.
  bool resolve_object(const std::string& pool, librados::IoCtx& io, const std::string& oid,
                      const std::string& locator, int& refused) {
    const uint64_t sp = rep.requested_safe_point;
    std::string cursor;
    for (;;) {
      ScanLocksOp op;
      op.max_start_ts = sp;
      op.cursor = cursor;
      op.check_safe_point = true;
      ScanLocksReply sl;
      int r = obj_read(io, oid, method::scan_locks, op, sl);
      if (r == -ENOENT) break; // removed meanwhile: holds no lock
      if (r == -ERANGE) {
        note(pool + "/" + oid + ": the OSD refuses safe point " + std::to_string(sp) +
             " as too recent (clocks disagree?)");
        refused = r;
        return false;
      }
      if (r < 0) {
        fail(pool + "/" + oid + ": lock scan", r);
        return true;
      }
      for (const auto& [key, lk] : sl.locks) {
        rep.locks_found++;
        int rr = -EBUSY;
        std::string why = "dry run";
        if (!opts.dry_run) {
          if (!locator.empty()) {
            rr = -EOPNOTSUPP;
          } else {
            // Never waits: a live lock lowers the effective safe point
            // instead. -EAGAIN means the lock changed under us; look again.
            for (uint32_t attempt = 0; attempt < 4; ++attempt) {
              rr = cli.resolve_blocking_lock(KeyRef{pool, oid, key}, lk, sp, attempt,
                                             /*no_wait=*/true);
              if (rr != -EAGAIN) break;
            }
          }
          why = (rr == -EBUSY) ? "live lock" : ("error " + std::to_string(rr));
        }
        if (rr == 0) {
          rep.locks_resolved++;
          continue;
        }
        rep.locks_unresolved++;
        if (rep.min_unresolved_start_ts == 0 || lk.start_ts < rep.min_unresolved_start_ts) {
          rep.min_unresolved_start_ts = lk.start_ts;
        }
        note(pool + "/" + oid + " key '" + key + "': lock of start_ts " +
             std::to_string(lk.start_ts) + " not resolved (" + why + ")");
      }
      if (!sl.truncated) break;
      if (sl.cursor.empty() || sl.cursor <= cursor) {
        fail(pool + "/" + oid + ": lock scan made no progress", -EIO);
        return true;
      }
      cursor = sl.cursor;
    }
    rep.objects_examined++;
    return true;
  }

  // Whether `oid` holds nothing but GC leftovers (as far as one cheap read
  // tells): only then is remove_if_empty worth a write op. remove_if_empty
  // decides for itself.
  // Also returns the object's GC safe point (0 if it has no GC record).
  static int looks_empty(librados::IoCtx& io, const std::string& oid, bool& empty,
                         bool& foreign, uint64_t& gc_safe_point) {
    empty = false;
    foreign = false;
    gc_safe_point = 0;
    librados::ObjectReadOperation rop;
    uint64_t size = 0;
    int stat_rval = 0, keys_rval = 0, hdr_rval = 0, attrs_rval = 0;
    std::set<std::string> keys;
    bool more = false;
    ceph::bufferlist header;
    std::map<std::string, ceph::bufferlist> attrs;
    rop.stat(&size, nullptr, &stat_rval);
    rop.omap_get_keys2("", 8, &keys, &more, &keys_rval);
    rop.omap_get_header(&header, &hdr_rval);
    rop.getxattrs(&attrs, &attrs_rval);
    std::map<std::string, ceph::bufferlist> mark;
    int mark_rval = 0;
    rop.omap_get_vals_by_keys({kGcMarkOmapKey}, &mark, &mark_rval);
    ceph::bufferlist dummy;
    int r = io.operate(oid, &rop, &dummy, librados::OPERATION_ORDER_READS_WRITES);
    if (r < 0) return r;
    if (stat_rval < 0) return stat_rval;
    if (keys_rval < 0) return keys_rval;
    bool only_gc = !keys.empty();
    for (const auto& k : keys) {
      const std::string pfx = k.substr(0, 2);
      if (pfx == "G:") continue;
      only_gc = false;
      // R: sequence-log registry records (see SeqRegistry)
      if (pfx != "K:" && pfx != "L:" && pfx != "W:" && pfx != "D:" && pfx != "R:") {
        foreign = true;
      }
    }
    if (size > 0 || (hdr_rval >= 0 && header.length() > 0) ||
        (attrs_rval >= 0 && !attrs.empty())) {
      foreign = true;
    }
    empty = only_gc && !more && !foreign;
    auto m = mark.find(kGcMarkOmapKey);
    if (mark_rval >= 0 && m != mark.end()) {
      GcSafePointRecord rec;
      auto it = m->second.cbegin();
      if (rec.decode(it)) gc_safe_point = rec.safe_point;
    }
    return 0;
  }

  // Whether remove_if_empty could only answer EMPTY_TOO_RECENT, by this
  // client's clock and its view of the removal horizon (the OSD decides
  // again for itself whenever it is asked).
  bool removal_surely_too_recent(uint64_t gc_safe_point) {
    if (gc_safe_point == 0) return false;
    uint64_t horizon_ms = kRemovalHorizonMs, allowance_ms = kRemovalClockAllowanceMs;
    uint64_t debug_ms = 0;
    if (cli.conf_seconds_ms("osd_percolator_debug_removal_horizon", debug_ms) == 0 &&
        debug_ms > 0) {
      horizon_ms = allowance_ms = debug_ms;
    }
    const uint64_t now = wall_now_ms();
    const uint64_t phys = gc_safe_point >> 18;
    return now < phys + horizon_ms + allowance_ms;
  }

  // Pass 2 on one object. Returns false (stop) when the OSD refuses.
  bool collect_object(const std::string& pool, librados::IoCtx& io, const std::string& oid,
                      int& refused) {
    const uint64_t esp = rep.effective_safe_point;
    const uint32_t page_keys = std::min<uint32_t>(opts.keys_per_call, kGcObjectMaxKeys);
    std::string cursor;
    bool collected = false;
    bool saw_keys = false, removable_any = false;
    for (;;) {
      // A read (gc_object_check) for each page of keys: it tells a Percolator
      // object from a foreign one, also one without keys, whether there is
      // anything to remove, and how far the page went. Only if there is, a
      // write over the same range: an object with nothing to collect costs
      // no write at all, not even a PG log entry.
      GcObjectOp op;
      op.safe_point = esp;
      op.start_after = cursor;
      op.max_keys = page_keys;
      op.dry_run = true;
      GcObjectCheckReply chk;
      int r = obj_read(io, oid, method::gc_object_check, op, chk);
      if (r == -ENOENT) return true; // removed meanwhile
      if (r < 0) {
        fail(pool + "/" + oid + ": gc_object_check", r);
        return true;
      }
      const GcObjectReply& c = chk.result;
      if (c.status == STATUS_SAFE_POINT_TOO_RECENT) {
        note(pool + "/" + oid + ": the OSD refuses safe point " + std::to_string(esp) +
             " as too recent (clocks disagree?)");
        refused = -ERANGE;
        return false;
      }
      if (c.status == STATUS_NOT_PERCOLATOR) {
        rep.objects_not_percolator++;
        return true;
      }
      if (c.status != STATUS_OK) {
        fail(pool + "/" + oid + ": gc_object_check status " + std::to_string(c.status), -EIO);
        return true;
      }
      collected = true;
      if (c.keys_examined > 0) saw_keys = true;
      if (c.removed_writes > 0) removable_any = true;
      rep.keys_examined += c.keys_examined;
      if (c.locked_keys > 0) {
        rep.keys_locked += c.locked_keys;
        note(pool + "/" + oid + ": " + std::to_string(c.locked_keys) +
             " key(s) locked at or below the safe point, from start_ts " +
             std::to_string(c.min_locked_start_ts) + " (not collected)");
      }
      if (opts.dry_run) {
        rep.versions_removed += c.removed_writes;
        rep.data_removed += c.removed_data;
      }
      GcObjectOp wop;
      wop.safe_point = esp;
      wop.start_after = cursor;
      wop.last = chk.last_key;
      wop.max_keys = kGcObjectMaxKeys;
      // Each call removes at least one record, and the check counted what is
      // removable in this range, so more calls than that mean a reply that
      // cannot be right (a record committed at or below the safe point since
      // the check is the only legitimate extra, one call's worth).
      uint64_t calls = 0;
      for (bool go = !opts.dry_run && c.removed_writes > 0 && !chk.last_key.empty(); go;) {
        if (++calls > uint64_t{c.removed_writes} + 1) {
          fail(pool + "/" + oid + ": gc_object did not finish", -EIO);
          return true;
        }
        GcObjectReply gr;
        r = obj_write(io, oid, method::gc_object, wop, gr);
        if (r == -ENOENT) return true; // removed meanwhile
        if (r < 0) {
          fail(pool + "/" + oid + ": gc_object", r);
          return true;
        }
        if (gr.status == STATUS_SAFE_POINT_TOO_RECENT) {
          note(pool + "/" + oid + ": the OSD refuses safe point " + std::to_string(esp) +
               " as too recent (clocks disagree?)");
          refused = -ERANGE;
          return false;
        }
        if (gr.status != STATUS_OK) {
          fail(pool + "/" + oid + ": gc_object status " + std::to_string(gr.status), -EIO);
          return true;
        }
        rep.versions_removed += gr.removed_writes;
        rep.data_removed += gr.removed_data;
        go = gr.again;
        if (go && gr.removed_writes == 0) {
          fail(pool + "/" + oid + ": gc_object made no progress", -EIO);
          return true;
        }
      }
      if (!chk.more) break;
      if (chk.last_key.empty() || chk.last_key <= cursor) {
        fail(pool + "/" + oid + ": key scan made no progress", -EIO);
        return true;
      }
      cursor = chk.last_key;
    }
    if (collected) rep.objects_collected++;
    if (!collected || !opts.remove_empty_objects) return true;
    // Directory entries go only with the records GC removes: an object that
    // had keys and nothing to remove still has them.
    if (saw_keys && !removable_any) return true;

    bool empty = false, foreign = false;
    uint64_t gc_safe_point = 0;
    int r = looks_empty(io, oid, empty, foreign, gc_safe_point);
    if (r == -ENOENT) return true;
    if (r < 0) {
      fail(pool + "/" + oid + ": inspect", r);
      return true;
    }
    if (!empty) {
      if (foreign) rep.objects_kept_foreign++;
      return true;
    }
    if (removal_surely_too_recent(gc_safe_point)) {
      rep.objects_kept_recent++;
      return true;
    }
    RemoveIfEmptyOp rop;
    rop.dry_run = opts.dry_run;
    RemoveIfEmptyReply rr;
    r = obj_write(io, oid, method::remove_if_empty, rop, rr);
    if (r == -ENOENT) return true;
    if (r < 0) {
      fail(pool + "/" + oid + ": remove_if_empty", r);
      return true;
    }
    if (rr.status == STATUS_OK) {
      rep.objects_removed++;
    } else if (rr.status == STATUS_FOREIGN_CONTENT) {
      rep.objects_kept_foreign++;
    } else if (rr.status == STATUS_EMPTY_TOO_RECENT) {
      rep.objects_kept_recent++;
    }
    return true;
  }

  int run() {
    rep = GcRunReport{};
    rep.dry_run = opts.dry_run;
    if (opts.pools.empty() || opts.keys_per_call == 0) return -EINVAL;
    int r = choose_safe_point();
    if (r < 0) return r;

    // Pass 1. It has to have looked at every object: a lock it did not see
    // could belong to a transaction whose records pass 2 then collects.
    int refused = 0;
    r = for_each_object([&](const std::string& pool, librados::IoCtx& io,
                            const std::string& oid, const std::string& locator) {
      return resolve_object(pool, io, oid, locator, refused);
    });
    if (refused < 0) return refused;
    if (r < 0) {
      if (first_err == 0) first_err = r;
    }
    rep.pass1_complete = (r == 0 && rep.objects_failed == 0);
    if (!rep.pass1_complete) {
      note("pass 1 did not examine every object: nothing collected");
      return first_err ? first_err : -EIO;
    }

    // The effective safe point lies below every lock pass 1 could not
    // resolve. Such a lock's primary may expire and be rolled back at any
    // moment; its rollback record (at its start_ts) must survive pass 2, or
    // its other locks could never be resolved again.
    rep.effective_safe_point = rep.requested_safe_point;
    if (rep.locks_unresolved > 0 &&
        rep.min_unresolved_start_ts <= rep.effective_safe_point) {
      rep.effective_safe_point = rep.min_unresolved_start_ts - 1;
    }
    if (rep.effective_safe_point == 0) {
      note("no safe point below the unresolved locks: nothing collected");
      return 0;
    }

    // Pass 2.
    rep.pass2_ran = true;
    r = for_each_object([&](const std::string& pool, librados::IoCtx& io,
                            const std::string& oid, const std::string&) {
      return collect_object(pool, io, oid, refused);
    });
    if (refused < 0) return refused;
    if (r < 0 && first_err == 0) first_err = r;
    return first_err;
  }
};

int Client::gc_run(const GcRunOptions& opts, GcRunReport* out_report) {
  GcRunReport local;
  GcRunReport& rep = out_report ? *out_report : local;
  GcRunner runner{*impl_, opts, rep};
  return runner.run();
}

} // namespace rados::percolator
