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

#ifndef CEPH_LIBRADOS_PERCOLATOR_HPP
#define CEPH_LIBRADOS_PERCOLATOR_HPP

#include <chrono>
#include <cstdint>
#include <errno.h>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rados/librados.hpp"
#include "rados/librados_tso.hpp"

#ifndef CEPH_RADOS_PERCOLATOR_API
#if defined(__GNUC__) && __GNUC__ >= 4
#define CEPH_RADOS_PERCOLATOR_API __attribute__((visibility("default")))
#else
#define CEPH_RADOS_PERCOLATOR_API
#endif
#endif

namespace rados::percolator {

enum class AssertMode : uint8_t {
  NONE = 0,
  NOT_EXISTS = 1,
  EXISTS = 2,
};

enum class TxnOutcome : uint8_t {
  COMMITTED = 0,
  ABORTED = 1,
  UNKNOWN = 2,
};

struct ClientConfig {
  // TSO domain managed by ceph-mon TSOMonitor / ceph-tso (used when no external
  // rados::tso::Client* is supplied).
  std::string tso_domain = "default";
  rados::tso::Transport tso_transport = rados::tso::Transport::UDP;
  uint64_t tso_failover_timeout_ms = 30000;
  uint64_t tso_rpc_timeout_ms = 100;

  // Percolator coordinator parameters.
  uint64_t default_ttl_ms = 3000;
  uint32_t max_lock_resolve_attempts = 400;
  // Number of contiguous TSO ticks reserved via alloc_ts_batch() to bound
  // Async Commit / 1PC max_commit_ts while absorbing concurrent readers.
  uint32_t max_commit_ts_batch = 16;
  bool enable_async_commit = true;
  bool enable_one_pc = true;
  bool auto_sync_after_fallback = true;

  // Asynchronous submission (Client::run_async(), snapshot_get_async(),
  // snapshot_scan_async()). Requests run on a pool of at most `async_threads`
  // library threads, started on demand by the first submissions. At most
  // `async_threads + async_queue_max` requests may be outstanding (accepted,
  // completion not yet started); beyond that, submission fails with -EBUSY.
  // 0 selects the default. See "Threading model" in librados-percolator.rst.
  uint32_t async_threads = 16;
  uint32_t async_queue_max = 64;
  // A request that a worker picks up more than this many milliseconds after it
  // was accepted is completed with -ETIMEDOUT without running (stats.outcome
  // ABORTED), so that a backlog built up during an outage is shed instead of
  // being started long after the caller gave up. 0 = no limit.
  uint64_t async_queue_timeout_ms = 0;
};

struct TxnOptions {
  bool use_async_commit = true;
  bool allow_one_pc = true;
  bool read_only = false;
  uint64_t ttl_ms = 0;            // 0 => ClientConfig::default_ttl_ms
  uint64_t explicit_start_ts = 0; // 0 => allocate from librados-tso
};

struct TxnStats {
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
  bool used_one_pc = false;
  bool used_async_commit = false;
  bool fell_back_2pc = false;
  bool read_only = false;
  uint32_t locks_resolved = 0;
  uint32_t retries = 0;
  TxnOutcome outcome = TxnOutcome::ABORTED;
};

struct GcStats {
  uint32_t removed_writes = 0;
  uint32_t removed_data = 0;
  bool has_more = false;
};

class Client;
class Txn;

// ---- Asynchronous submission API types (see Client::run_async()) ----

// Transaction body: called with a fresh Txn for every attempt, on a library
// thread. Same contract as the function passed to Client::run().
using TxnBody = std::function<int(Txn&)>;
// Completion of run_async(): `r` and `stats` are what Client::run() would
// have returned and stored in *out_stats.
using TxnCompletion = std::function<void(int r, TxnStats stats)>;

struct SnapshotGetResult {
  ceph::bufferlist value;
  bool found = false;
  uint64_t read_ts = 0;
  uint64_t commit_ts = 0;
};
using SnapshotGetCompletion = std::function<void(int r, SnapshotGetResult result)>;

struct SnapshotScanResult {
  std::map<std::string, ceph::bufferlist> items;
  bool more = false;
  uint64_t read_ts = 0;
};
using SnapshotScanCompletion = std::function<void(int r, SnapshotScanResult result)>;

// Snapshot of the asynchronous worker pool, for monitoring and tests.
struct AsyncPoolStats {
  uint32_t threads = 0;              // worker threads started so far
  uint32_t running = 0;              // requests whose body is executing
  uint32_t queued = 0;               // accepted requests waiting for a worker
  uint64_t submitted = 0;            // accepted submissions
  uint64_t rejected_busy = 0;        // submissions refused with -EBUSY
  uint64_t completed = 0;            // completions that have returned
  uint64_t queue_timeouts = 0;       // requests expired in the queue (-ETIMEDOUT)
  uint64_t completion_exceptions = 0; // completions that threw (swallowed)
};

/*
 * Multi-object RADOS ACID transaction using Snapshot Isolation (with optional
 * lock_key() for Serializable / anti-write-skew guarantees).
 *
 * - Read-write transactions obtain `start_ts` via `rados::tso::Client::alloc_ts()`
 *   and commit via 1PC (single object), TiKV Async Commit (multi-object with
 *   peering-interval-guarded max_ts and TSO max_commit_ts bound), or classic 2PC.
 * - Read-only transactions obtain `read_ts` via `rados::tso::Client::alloc_read_ts()`
 *   (sharing a single TSO logical tick across concurrent snapshot readers).
 * - Multi-object secondary prewrites and secondary commits fan out in parallel
 *   using asynchronous librados::AioCompletion operations.
 */
class CEPH_RADOS_PERCOLATOR_API Txn {
 public:
  ~Txn();

  Txn(const Txn&) = delete;
  Txn& operator=(const Txn&) = delete;
  Txn(Txn&&) noexcept;
  Txn& operator=(Txn&&) noexcept;

  uint64_t start_ts() const;
  bool is_read_only() const;
  const TxnStats& stats() const;

  int get(const std::string& pool,
          const std::string& oid,
          const std::string& key,
          ceph::bufferlist& out_val,
          bool& out_found,
          uint64_t* out_commit_ts = nullptr);

  // Snapshot Isolation prefix scan of one object, merged with this
  // transaction's own buffered writes. Returns the first `max_items` keys
  // greater than `start_after` in key order. `*out_more` tells whether further
  // keys with the prefix exist beyond the last one returned; to continue, call
  // again with `start_after` set to that key. A scan is never cut short
  // silently: without `out_more`, ask for more than you expect and compare.
  int scan(const std::string& pool,
           const std::string& oid,
           const std::string& prefix,
           std::map<std::string, ceph::bufferlist>& out_items,
           uint32_t max_items = 1000,
           const std::string& start_after = std::string(),
           bool* out_more = nullptr);

  int put(const std::string& pool,
          const std::string& oid,
          const std::string& key,
          ceph::bufferlist val,
          AssertMode assert_mode = AssertMode::NONE);

  int put_str(const std::string& pool,
              const std::string& oid,
              const std::string& key,
              const std::string& val,
              AssertMode assert_mode = AssertMode::NONE);

  int del(const std::string& pool,
          const std::string& oid,
          const std::string& key,
          AssertMode assert_mode = AssertMode::NONE);

  // Acquire a write lock without writing a value (prevents write skew on read keys).
  int lock_key(const std::string& pool,
               const std::string& oid,
               const std::string& key);

  // Commit buffered mutations (1PC, Async Commit, or 2PC).
  // Returns 0 on commit, -ECANCELED on SI conflict/rollback, -EEXIST / -ENOENT on
  // assertion failure, or a negative errno on transport/TSO error (inspect
  // stats().outcome for COMMITTED vs ABORTED vs UNKNOWN).
  int commit();

  // Discard local buffered mutations and mark transaction aborted.
  void abort();

 private:
  friend class Client;
  struct Impl;
  explicit Txn(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

/*
 * Thread-safe Percolator Transaction Client over RADOS (`cls_percolator`) +
 * `librados-tso`.
 *
 * Links strictly against public `librados.so.2` and `librados-tso.so.1`.
 * Share a single Client instance across threads in a process; IoCtx handles
 * and the underlying TSO client are safely shared across concurrent Txns.
 */
class CEPH_RADOS_PERCOLATOR_API Client {
 public:
  explicit Client(librados::Rados* rados, ClientConfig cfg = {});
  Client(librados::Rados* rados, rados::tso::Client* external_tso, ClientConfig cfg = {});
  ~Client();

  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  int begin(std::unique_ptr<Txn>& out_txn, TxnOptions opts = {});
  int begin_read_only(std::unique_ptr<Txn>& out_txn, uint64_t explicit_read_ts = 0);

  // One-shot linearizable Snapshot Isolation point read using shared alloc_read_ts().
  int snapshot_get(const std::string& pool,
                   const std::string& oid,
                   const std::string& key,
                   ceph::bufferlist& out_val,
                   bool& out_found,
                   uint64_t* out_read_ts = nullptr,
                   uint64_t* out_commit_ts = nullptr);

  // One-shot linearizable Snapshot Isolation prefix scan using shared alloc_read_ts().
  // Returns the first `max_items` keys; `*out_more` tells whether more exist. To
  // page through a larger result at one snapshot, use begin_read_only() and
  // Txn::scan() with `start_after`.
  int snapshot_scan(const std::string& pool,
                    const std::string& oid,
                    const std::string& prefix,
                    std::map<std::string, ceph::bufferlist>& out_items,
                    uint32_t max_items = 1000,
                    uint64_t* out_read_ts = nullptr,
                    bool* out_more = nullptr);

  // Resolve (commit or roll back, as their transaction's primary decides)
  // every lock on `oid` whose start_ts <= `safe_point`.
  //
  // This is the mandatory first phase of garbage collection: before gc() runs
  // at `safe_point` on ANY object, resolve_locks() must have succeeded at that
  // safe point on EVERY object transactions may have written. gc() removes the
  // commit records that say what became of a transaction; a lock left behind
  // on another object by a transaction whose record is gone can no longer be
  // resolved, and reads and writes of that key then fail with
  // -ENOTRECOVERABLE.
  //
  // Returns -ETIMEDOUT while transactions with start_ts <= `safe_point` are
  // still running (the safe point is too recent); gc() must not be run then.
  int resolve_locks(const std::string& pool,
                    const std::string& oid,
                    uint64_t safe_point,
                    uint64_t* out_resolved = nullptr);

  // Garbage-collect obsolete MVCC write/data versions at or below `safe_point`.
  // `safe_point` must be older than the start_ts of every transaction that is
  // still running, and resolve_locks() must have been run first (see there).
  int gc(const std::string& pool,
         const std::string& oid,
         const std::string& key,
         uint64_t safe_point,
         GcStats* out_stats = nullptr);

  // Loop gc() until `has_more == false`, aggregating total removed versions.
  int gc_all(const std::string& pool,
             const std::string& oid,
             const std::string& key,
             uint64_t safe_point,
             GcStats* out_stats = nullptr);

  // Synchronize the OSD Concurrency Manager max_ts for an existing object in its
  // current PG peering interval so 1PC / Async Commit fast paths activate immediately.
  int sync_object_max_ts(const std::string& pool, const std::string& oid);

  rados::tso::Client* tso_client() const;

  // The Client's configuration (coordinator parameters after zero values were
  // replaced by their defaults).
  const ClientConfig& config() const;

  // Automatic Snapshot Isolation conflict-retry runner.
  // Never retries when TxnOutcome::UNKNOWN (commit outcome is ambiguous).
  template <typename Fn>
  int run(Fn&& fn,
          int max_retries = 20,
          TxnOptions opts = {},
          TxnStats* out_stats = nullptr) {
    if (max_retries < 1) max_retries = 1;
    TxnStats last_stats{};
    int last_err = -ECANCELED;
    for (int attempt = 0; attempt < max_retries; ++attempt) {
      std::unique_ptr<Txn> txn;
      int r = begin(txn, opts);
      if (r < 0) return r;
      r = fn(*txn);
      if ((r == -ECANCELED || r == -EAGAIN) &&
          txn->stats().outcome != TxnOutcome::UNKNOWN) {
        last_stats = txn->stats();
        last_stats.retries = static_cast<uint32_t>(attempt);
        last_err = r;
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (r < 0) {
        if (out_stats) {
          *out_stats = txn->stats();
          out_stats->retries = static_cast<uint32_t>(attempt);
        }
        return r;
      }
      if (!txn->is_read_only()) {
        r = txn->commit();
        if ((r == -ECANCELED || r == -EAGAIN) &&
            txn->stats().outcome == TxnOutcome::ABORTED) {
          last_stats = txn->stats();
          last_stats.retries = static_cast<uint32_t>(attempt);
          last_err = r;
          std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
          continue;
        }
      }
      if (out_stats) {
        *out_stats = txn->stats();
        out_stats->retries = static_cast<uint32_t>(attempt);
      }
      return r;
    }
    if (out_stats) {
      *out_stats = last_stats;
    }
    return last_err;
  }

  // ---- Asynchronous (non-blocking) submission ----
  //
  // Each call returns at once. A negative return means the request was not
  // accepted and its completion will never run: -EINVAL (empty body or
  // completion), -EBUSY (async_threads + async_queue_max requests are already
  // outstanding), -ESHUTDOWN (the Client is being destroyed), -EAGAIN (no
  // worker thread could be started). On 0 the completion runs exactly once,
  // on a library worker thread, never inside the submitting call.
  //
  // The work runs on a bounded pool of library threads where it may block
  // (TSO failover, lock back-off), so a stuck TSO occupies at most
  // `async_threads` threads and never the caller's. The number of requests in
  // progress at the same time is bounded by `async_threads`.
  //
  // Lifetime: ~Client() refuses new submissions with -ESHUTDOWN, lets running
  // requests finish (their completions get their real result), completes each
  // request still queued once with -ESHUTDOWN, and returns only after every
  // completion has returned. A body or completion may submit further requests
  // (they never block; during destruction they get -ESHUTDOWN). A completion
  // may destroy the Client; a body must not. Exceptions: see run_async().
  // A request that waited longer than async_queue_timeout_ms for a worker is
  // completed with -ETIMEDOUT without running.
  //
  // The body runs on a library thread: it must not use the caller's
  // optional_yield or anything else bound to the caller's executor. Body and
  // completion are stored in std::function and so must be copyable.

  // Asynchronous counterpart of run(): runs `body` with automatic conflict
  // retry (never retried once the outcome is TxnOutcome::UNKNOWN) and calls
  // `on_complete(r, stats)`. If `body` throws, the attempt is abandoned
  // uncommitted and r = -EIO (stats.outcome ABORTED); if the library itself
  // throws, r = -EIO with stats.outcome UNKNOWN. An exception thrown by a
  // completion is caught and counted (AsyncPoolStats::completion_exceptions);
  // the worker carries on.
  int run_async(TxnBody body,
                TxnCompletion on_complete,
                int max_retries = 20,
                TxnOptions opts = {});

  // Asynchronous snapshot_get() / snapshot_scan().
  int snapshot_get_async(const std::string& pool,
                         const std::string& oid,
                         const std::string& key,
                         SnapshotGetCompletion on_complete);
  int snapshot_scan_async(const std::string& pool,
                          const std::string& oid,
                          const std::string& prefix,
                          uint32_t max_items,
                          SnapshotScanCompletion on_complete);

  AsyncPoolStats async_stats() const;

 private:
  friend class Txn;
  struct Impl;
  std::unique_ptr<Impl> impl_;

  // Asynchronous worker pool (PercolatorAsyncPool.h), held by Impl.
  struct AsyncPool;
  AsyncPool& async_pool() const;
};

} // namespace rados::percolator

#endif // CEPH_LIBRADOS_PERCOLATOR_HPP
