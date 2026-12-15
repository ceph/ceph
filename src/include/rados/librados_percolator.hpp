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
#include <type_traits>
#include <utility>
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
  // A single-object 1PC prewrite whose commit_ts would land above its reserved
  // max_commit_ts window asks the OSD to refuse it (nothing written) instead of
  // falling back to a 2PC lock, and is sent again with a fresh window, at most
  // this many times; then it falls back as before. 0: never ask (the
  // behaviour of releases without it). See TxnStats::one_pc_bound_retries.
  uint32_t one_pc_bound_retries = 3;
  // Test only: every 1PC transaction starts with a stale window
  // (max_commit_ts = start_ts), as if it had waited a long time; it stays
  // until the client renews the window.
  bool debug_stale_first_one_pc_window = false;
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
  // Diagnostic: why a transaction that tried 1PC did not commit with it, as
  // the primary's last prewrite reply showed. 0: it did not fall back (or did
  // not try 1PC); 1: the object's Concurrency Manager was not synced in the
  // current PG interval; 2: the computed commit_ts was above the reserved
  // max_commit_ts.
  uint8_t one_pc_fallback = 0;
  // 1PC prewrites the OSD refused over max_commit_ts and the client sent again
  // with a fresh window (ClientConfig::one_pc_bound_retries).
  uint32_t one_pc_bound_retries = 0;
  bool read_only = false;
  uint32_t locks_resolved = 0;
  uint32_t retries = 0;
  TxnOutcome outcome = TxnOutcome::ABORTED;
  std::string primary_pool;
  std::string primary_oid;
  std::string primary_key;
};

struct ScanOptions {
  std::string start_after;
  uint32_t max_items = 1000;
};

struct ScanResult {
  bool truncated = false;
  std::string next_start_after;
};

struct KeyVersion {
  uint64_t commit_ts = 0;
  bool is_delete = false;
  ceph::bufferlist value;
};

struct LockInfo {
  std::string key;
  uint64_t start_ts = 0;
  uint64_t min_commit_ts = 0;
  uint64_t ttl_ms = 0;
  uint64_t created_ms = 0;
  uint8_t lock_type = 0;
  bool use_async_commit = false;
  std::string primary_pool;
  std::string primary_oid;
  std::string primary_key;
};

struct GcStats {
  uint32_t removed_writes = 0;
  uint32_t removed_data = 0;
  bool has_more = false;
};

// Options of Client::gc_run().
struct GcRunOptions {
  // EVERY pool any transaction may have written to. A transaction may span
  // pools: collecting one pool while a lock of the same transaction is still
  // unresolved in a pool that is not listed here destroys the record that
  // lock is resolved by, and that key then fails with -ENOTRECOVERABLE.
  std::vector<std::string> pools;
  // 0: the newest safe point the OSDs accept (osd_percolator_max_txn_age +
  // osd_percolator_gc_safety_margin + clock_slack_ms behind this client's
  // wall clock, and below the current TSO time).
  uint64_t safe_point = 0;
  // Report what would be done; change nothing. Locks are counted, not
  // resolved, so the effective safe point is lowered below all of them, and
  // only objects that are already empty count as removable.
  bool dry_run = false;
  // Remove objects that hold nothing but GC leftovers.
  bool remove_empty_objects = true;
  // Keys per gc_object call (bounds the work of one OSD op).
  uint32_t keys_per_call = 256;
  // How far this client's clock may be ahead of the OSDs' when it picks the
  // safe point itself.
  uint64_t clock_slack_ms = 1000;
  // At most this many entries in GcRunReport::notes.
  uint32_t max_notes = 100;
};

// What Client::gc_run() did (or, in a dry run, would do).
struct GcRunReport {
  uint64_t requested_safe_point = 0;
  // min(requested, smallest start_ts of a lock pass 1 left unresolved - 1);
  // what pass 2 collected at. 0 if pass 2 did not run.
  uint64_t effective_safe_point = 0;
  bool dry_run = false;
  bool pass1_complete = false;   // every object of every pool was examined
  bool pass2_ran = false;
  // Pass 1
  uint64_t objects_examined = 0;
  uint64_t locks_found = 0;      // locks with start_ts <= requested safe point
  uint64_t locks_resolved = 0;
  uint64_t locks_unresolved = 0; // live, unrecoverable, or (dry run) not tried
  uint64_t min_unresolved_start_ts = 0;
  // Pass 2
  uint64_t objects_collected = 0;      // Percolator objects garbage-collected
  uint64_t objects_not_percolator = 0; // no Percolator state: left alone
  uint64_t objects_removed = 0;        // emptied objects removed (dry run: removable)
  uint64_t objects_kept_foreign = 0;   // emptied of Percolator records, but hold other content
  // Emptied, but GC removed records from them less than the removal horizon
  // (24 h plus a 1 h clock allowance) ago: removed by a later run.
  uint64_t objects_kept_recent = 0;
  uint64_t keys_examined = 0;
  uint64_t keys_locked = 0;            // skipped: locked at or below the safe point
  uint64_t versions_removed = 0;       // write records
  uint64_t data_removed = 0;           // large values
  // Both passes
  uint64_t objects_failed = 0;
  std::vector<std::string> notes;      // what was skipped or failed, and why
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
// Called with the committed attempt (see run_async() with on_commit).
using TxnOnCommit = std::function<void(Txn&)>;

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

// ---- Sequence log (see Txn::append()) ----
struct LogEntry {
  uint64_t seq = 0;
  ceph::bufferlist value;
};
// What a log read returned: entries in order, consecutive numbers; `last` is
// the log's last number n and `trimmed_through` its trim point at the read
// timestamp; `more`: entries stop before n.
struct LogListResult {
  std::vector<LogEntry> entries;
  uint64_t last = 0;
  uint64_t trimmed_through = 0;
  bool more = false;
  uint64_t read_ts = 0;
};
using LogListCompletion = std::function<void(int r, LogListResult result)>;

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

  int scan_page(const std::string& pool,
                const std::string& oid,
                const std::string& prefix,
                std::map<std::string, ceph::bufferlist>& out_items,
                const ScanOptions& opts,
                ScanResult* out_result = nullptr);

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

  // Atomic add of a signed 64-bit counter (8 bytes, little-endian two's
  // complement). The OSD adds `delta` to the key's newest committed value at
  // prewrite time (a missing or deleted key counts as 0), so concurrent adds to
  // one key never conflict with each other: they serialize on the key's lock
  // and none of them aborts. Several operations on one key in a transaction
  // fold: add after add sums the deltas; add after put(v) or del() becomes
  // put(v + delta) / put(delta), which needs an 8-byte v (else -EBADMSG); put()
  // or del() after add() replaces it. -ERANGE if a folded sum overflows.
  // get() of a key with a pending (unfolded) add, and scan() over one, return
  // -EINPROGRESS: its value is only known once the transaction commits.
  // commit() returns -EBADMSG when the committed base is not 8 bytes and
  // -ERANGE when base + delta overflows (stats().outcome ABORTED, nothing
  // written). add() on a key lock_key() was called on (with nothing else
  // buffered for it since), and lock_key() on a key with a pending add, return
  // -EINVAL: an add skips the write-write conflict check the lock asks for.
  // Requires OSDs with the atomic-add class method.
  int add(const std::string& pool,
          const std::string& oid,
          const std::string& key,
          int64_t delta);

  // After a successful commit(): the value the transaction's add() on `key`
  // wrote. -EINVAL if add() was not called on the key (or a later put() /
  // del() replaced it), -ENOTCONN if the transaction has not committed,
  // -ENOENT if the value can no longer be found (collected by MVCC GC).
  int add_result(const std::string& pool,
                 const std::string& oid,
                 const std::string& key,
                 int64_t& out_value);

  // Vector form of add(): the key holds n int64 elements (n x 8 bytes,
  // 1 <= n <= 32) and element i of `delta` is added to element i. A missing
  // or deleted key counts as n zeros. The folding rules of add() apply
  // element-wise; a buffered add() / add_vec() / put() of another length on
  // the key returns -EBADMSG, an empty or longer delta -EINVAL. commit()
  // returns -EBADMSG when the committed base has another length and -ERANGE
  // when any element overflows (nothing written). add() is add_vec() with
  // n = 1. Requires OSDs with the vector-add class method (older ones refuse
  // n > 1 with -EINVAL at commit).
  int add_vec(const std::string& pool,
              const std::string& oid,
              const std::string& key,
              const std::vector<int64_t>& delta);

  // After a successful commit(): the n elements the transaction's add_vec()
  // (or add()) on `key` wrote. Errors as add_result(). add_result() on a
  // vector key returns -EBADMSG.
  int add_result_vec(const std::string& pool,
                     const std::string& oid,
                     const std::string& key,
                     std::vector<int64_t>& out_values);

  // Sequence log on one object: a sequence key holding the last number n
  // (an 8-byte counter), entry s at key `prefix` + 16 lowercase hex digits of
  // s, and an optional trim key (see log_trim()). append() buffers an entry;
  // at commit the OSD numbers the transaction's entries for the log
  // consecutively after the newest n, in call order, and writes them with the
  // sequence key, all or nothing. Concurrent appenders never conflict with
  // each other (like add()); they serialize on the sequence key's lock, which
  // 1PC does not hold across calls but 2PC / Async Commit do from prewrite
  // to commit. Numbers of a rolled-back append are reused by the next one, so
  // committed numbers are dense. The first append fixes the log's prefix and
  // trim key on the object; a later one naming others fails at commit with
  // -EINVAL. -EINVAL here: empty prefix, the sequence or trim key under the
  // prefix, the trim key equal to the sequence key, another prefix or trim
  // key than an earlier append() of this transaction, a key buffered by
  // put() / del() / add() / lock_key() that is the sequence key or falls
  // under the prefix (and those calls on such keys after an append()).
  // -E2BIG beyond 256 entries per log and transaction. get() of the
  // sequence key or of a key under the prefix, scan() over either, and
  // log_list() of the log return -EINPROGRESS after an append(). Ordinary
  // writes to the sequence key or entry keys by other transactions are not
  // refused by the OSD; they break the log (a caller contract). commit():
  // -EBADMSG if the sequence key holds no 8-byte counter. Requires OSDs with
  // the sequence-log class methods (older ones refuse the prewrite with
  // -EINVAL and cannot resolve its locks: a release gate).
  int append(const std::string& pool,
             const std::string& oid,
             const std::string& seq_key,
             const std::string& prefix,
             ceph::bufferlist value,
             const std::string& trim_key = std::string());

  // After a successful commit(): the first number and the count of the
  // entries this transaction appended to the log. Errors as add_result().
  int append_result(const std::string& pool,
                    const std::string& oid,
                    const std::string& seq_key,
                    uint64_t& out_first,
                    uint32_t& out_count);

  // Consumer read of a log at this transaction's snapshot: entries after
  // max(`after`, trim point) up to the last number, at most `max_items`
  // (0: none, only `out_last` and `out_trimmed_through`). Raises the OSD's
  // max_ts to the snapshot like get(). Waits for / resolves locks on the
  // sequence and trim keys like get(). An empty log for a sequence key
  // never appended to. -EIO if an entry in the range is missing. Sees this
  // transaction's own buffered log_trim().
  int log_list(const std::string& pool,
               const std::string& oid,
               const std::string& seq_key,
               uint64_t after,
               uint32_t max_items,
               std::vector<LogEntry>& out_entries,
               uint64_t& out_last,
               uint64_t& out_trimmed_through,
               bool* out_more = nullptr);

  // Trims the log through `through`: an ordinary put() of the trim key,
  // never backwards (a no-op when the trim point is already there; two
  // concurrent trims conflict on the trim key). -ERANGE if `through` is above
  // the last number, -EINVAL if the log has no trim key. MVCC GC removes the
  // entries at or below the trim point as of its safe point.
  int log_trim(const std::string& pool,
               const std::string& oid,
               const std::string& seq_key,
               uint64_t through);

  // Acquire a write lock without writing a value (prevents write skew on read keys).
  int lock_key(const std::string& pool,
               const std::string& oid,
               const std::string& key);

  // Commit buffered mutations (1PC, Async Commit, or 2PC).
  // Returns 0 on commit, -ECANCELED on SI conflict/rollback, -EEXIST / -ENOENT on
  // assertion failure, or a negative errno on transport/TSO error (inspect
  // stats().outcome for COMMITTED vs ABORTED vs UNKNOWN).
  //
  // get(), scan() and commit() return -ESTALE when the transaction's
  // timestamp is older than osd_percolator_max_txn_age (or below an object's
  // GC safe point): MVCC GC may already have collected what it needs. From
  // get() and scan(), and from commit() with stats().outcome == ABORTED, the
  // transaction is aborted (nothing of it was committed) and can be retried
  // with a new one; Client::run() does that. From commit() with
  // stats().outcome == UNKNOWN (a prewrite at or below an object's GC safe
  // point, where GC may have collected this transaction's own records, e.g.
  // after a retried commit() whose first attempt was lost) it may have
  // committed; Client::run() does not retry it.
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

  // One-shot snapshot read of a sequence log (Txn::log_list() in a
  // read-only transaction at a shared alloc_read_ts()).
  int snapshot_log_list(const std::string& pool,
                        const std::string& oid,
                        const std::string& seq_key,
                        uint64_t after,
                        uint32_t max_items,
                        LogListResult& out);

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
  //
  // resolve_locks(), gc() and gc_all() are the per-object building blocks.
  // Use gc_run(), which applies them to whole pools in the order that is
  // safe, unless you know what you are doing.
  int resolve_locks(const std::string& pool,
                    const std::string& oid,
                    uint64_t safe_point,
                    uint64_t* out_resolved = nullptr);

  // Paged linearizable Snapshot Isolation prefix scan with cursor and truncation metadata.
  int snapshot_scan_page(const std::string& pool,
                         const std::string& oid,
                         const std::string& prefix,
                         std::map<std::string, ceph::bufferlist>& out_items,
                         const ScanOptions& opts,
                         ScanResult* out_result = nullptr,
                         uint64_t* out_read_ts = nullptr);

  // Enumerate all directory keys (including tombstones) matching `prefix` for MVCC GC.
  int list_keys(const std::string& pool,
                const std::string& oid,
                const std::string& prefix,
                const std::string& start_after,
                uint32_t max_keys,
                std::vector<std::string>& out_keys,
                bool* out_truncated = nullptr,
                std::string* out_next_start_after = nullptr);

  // Authoritatively resolve whether a transaction identified by its primary key and
  // `start_ts` committed or rolled back (used to resolve TxnOutcome::UNKNOWN even
  // after newer transactions supersede the primary key).
  int resolve_txn_status(const std::string& pool,
                         const std::string& oid,
                         const std::string& primary_key,
                         uint64_t start_ts,
                         TxnOutcome& out_outcome,
                         uint64_t* out_commit_ts = nullptr);

  // Return committed PUT/DELETE versions of `key` with commit_ts in
  // (after_ts, until_ts] in ascending commit_ts order, resolving any blocking
  // locks with start_ts <= until_ts first and raising the object's max_ts to
  // until_ts. Returns -ESTALE if MVCC GC has pruned versions at or above
  // after_ts + 1.
  int get_versions(const std::string& pool,
                   const std::string& oid,
                   const std::string& key,
                   uint64_t after_ts,
                   uint64_t until_ts,
                   uint32_t max_versions,
                   std::vector<KeyVersion>& out_versions,
                   bool* out_has_more = nullptr);

  // List locks held on `oid` with start_ts <= `read_ts` (optionally filtered by
  // key `prefix`). Executes on the PG primary and raises the object's
  // Concurrency Manager max_ts to `read_ts` in the same OSD op, guaranteeing no
  // later 1PC or Async Commit transaction can commit at or below `read_ts`.
  int scan_locks(const std::string& pool,
                 const std::string& oid,
                 uint64_t read_ts,
                 std::vector<LockInfo>& out_locks,
                 const std::string& prefix = std::string(),
                 uint32_t max_locks = 1000,
                 bool* out_truncated = nullptr);

  // Garbage-collect obsolete MVCC write/data versions at or below `safe_point`.
  // `safe_point` must be older than the start_ts of every transaction that is
  // still running, and resolve_locks() must have been run first (see there).
  // The OSD refuses (-ERANGE) a safe point younger than
  // osd_percolator_max_txn_age + osd_percolator_gc_safety_margin. See gc_run().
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

  // MVCC garbage collection of whole pools, safe to run at any time and
  // concurrently with transactions and with other runs:
  //  1. pick the safe point (GcRunOptions::safe_point);
  //  2. pass 1: list every object of every pool and resolve every lock with
  //     start_ts <= safe point, without waiting for live ones;
  //  3. only if pass 1 examined every object: pass 2, at the effective safe
  //     point (below every lock pass 1 left unresolved), collects every
  //     object and removes those left empty once the newest safe point that
  //     removed anything from them is older than the removal horizon (24 h
  //     plus 1 h; younger ones are counted in objects_kept_recent).
  // GcRunOptions::pools MUST name every pool transactions may span (see
  // there). Returns 0 when both passes completed (objects that could not be
  // processed are counted and noted in the report, and the first error is
  // returned), -ERANGE when the OSDs refuse the safe point as too recent,
  // -EINVAL on bad options.
  int gc_run(const GcRunOptions& opts, GcRunReport* out_report = nullptr);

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
    return run(std::forward<Fn>(fn), [](Txn&) {}, max_retries, opts, out_stats);
  }

  // run() with a second callable: on_commit(Txn&) is called with the attempt
  // that committed, after its commit() (or, read-only, its body) returned 0,
  // so add_result(), add_result_vec() and append_result() work in it. It is
  // called at most once and only when run() returns 0: never for an aborted
  // attempt, never when the outcome is TxnOutcome::UNKNOWN, never on error.
  // It runs on the calling thread after out_stats is filled; an exception it
  // throws propagates out of run() (the transaction stays committed).
  template <typename Fn, typename OnCommit,
            std::enable_if_t<std::is_invocable_v<OnCommit&, Txn&>, int> = 0>
  int run(Fn&& fn,
          OnCommit&& on_commit,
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
      // -ESTALE: the transaction outlived osd_percolator_max_txn_age; a new
      // attempt has a fresh timestamp.
      if ((r == -ECANCELED || r == -EAGAIN || r == -ESTALE) &&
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
        if ((r == -ECANCELED || r == -EAGAIN || r == -ESTALE) &&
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
      if (r == 0 && txn->stats().outcome == TxnOutcome::COMMITTED) {
        on_commit(*txn);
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

  // run_async() with an on_commit callable (see the two-callable run()): it
  // runs on the worker thread that ran the body, with no library lock held,
  // once, with the attempt that committed, before on_complete(0, stats); never
  // for an aborted attempt or an UNKNOWN outcome. If it throws, on_complete
  // gets r = -EIO with stats.outcome COMMITTED (the transaction is committed).
  int run_async(TxnBody body,
                TxnOnCommit on_commit,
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
  // Asynchronous snapshot_log_list().
  int snapshot_log_list_async(const std::string& pool,
                              const std::string& oid,
                              const std::string& seq_key,
                              uint64_t after,
                              uint32_t max_items,
                              LogListCompletion on_complete);

  AsyncPoolStats async_stats() const;

 private:
  friend class Txn;
  struct Impl;
  struct GcRunner;
  std::unique_ptr<Impl> impl_;

  // Asynchronous worker pool (PercolatorAsyncPool.h), held by Impl.
  struct AsyncPool;
  AsyncPool& async_pool() const;
};

} // namespace rados::percolator

#endif // CEPH_LIBRADOS_PERCOLATOR_HPP
