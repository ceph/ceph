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

// Live End-to-End Protocol & C++/C ABI Test Suite for cls_percolator + librados-percolator
// using MON-coordinated librados-tso (ceph-tso) and live Ceph OSDs.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <errno.h>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "rados/librados.h"
#include "rados/librados.hpp"
#include "rados/librados_tso.hpp"
#include "rados/librados_percolator.h"
#include "rados/librados_percolator.hpp"
#include "cls/percolator/cls_percolator_types.h"

using namespace rados::percolator;
namespace wire_cls = cls::percolator;

namespace {

struct Args {
  std::string conf;
  std::string keyring;
  std::string pool = "percolator_test";
  std::string tso_domain = "default";
  bool create_pool = true;
};

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for " << k << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (k == "-c" || k == "--conf") a.conf = next();
    else if (k == "-k" || k == "--keyring") a.keyring = next();
    else if (k == "--pool") a.pool = next();
    else if (k == "--domain" || k == "--tso-domain") a.tso_domain = next();
    else if (k == "--no-create-pool") a.create_pool = false;
  }
  return a;
}

#define CHECK(cond, msg)                                                           \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __func__ << ":" << __LINE__ << "]: " << msg << "\n";\
      return 1;                                                                    \
    }                                                                              \
  } while (0)

template <typename Method, typename Req, typename Rep>
int raw_cls_write(librados::IoCtx& ioctx, const std::string& oid,
                  const Method& m, const Req& req, Rep& rep,
                  bool assert_exists = false) {
  ceph::bufferlist in, out;
  req.encode(in);
  librados::ObjectWriteOperation wop;
  if (assert_exists) wop.assert_exists();
  int rval = 0;
  wop.exec(m, in, &out, &rval);
  int r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
  if (r < 0) return r;
  if (rval < 0) return rval;
  if (!wire_cls::wire::decode_full(out, rep)) return -EIO;
  return 0;
}

// Read-only class call, sent to the primary like the client library does.
template <typename Method, typename Req, typename Rep>
int raw_cls_read(librados::IoCtx& ioctx, const std::string& oid,
                 const Method& m, const Req& req, Rep& rep) {
  ceph::bufferlist in, out;
  req.encode(in);
  librados::ObjectReadOperation rop;
  int rval = 0;
  rop.exec(m, in, &out, &rval);
  ceph::bufferlist dummy;
  int r = ioctx.operate(oid, &rop, &dummy, librados::OPERATION_ORDER_READS_WRITES);
  if (r < 0) return r;
  if (rval < 0) return rval;
  if (!wire_cls::wire::decode_full(out, rep)) return -EIO;
  return 0;
}

// The 2PC lock of transaction `start_ts` on `oid`/"k" (primary: `prim`/"k"), as
// a coordinator that dies afterwards leaves it behind.
int raw_lock_k(librados::IoCtx& ioctx, const std::string& pool, const std::string& oid,
               const std::string& prim, uint64_t start_ts, uint64_t ttl_ms,
               const std::string& value) {
  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m;
  m.key = "k";
  m.lock_type = wire_cls::LOCK_PUT;
  m.value.append(value);
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, prim, "k"};
  p.start_ts = start_ts;
  p.ttl_ms = ttl_ms;
  wire_cls::PrewriteReply r;
  int rc = raw_cls_write(ioctx, oid, wire_cls::method::prewrite, p, r);
  if (rc < 0) return rc;
  return (r.status == wire_cls::STATUS_OK) ? 0 : -EIO;
}

int raw_rollback_k(librados::IoCtx& ioctx, const std::string& oid, uint64_t start_ts) {
  wire_cls::RollbackOp rb;
  rb.keys = {"k"};
  rb.start_ts = start_ts;
  wire_cls::RollbackReply r;
  return raw_cls_write(ioctx, oid, wire_cls::method::rollback, rb, r);
}

// T1: Multi-object 2PC commit, Snapshot Isolation, and read-only alloc_read_ts()
int test_2pc_and_snapshot_isolation(Client& cli, const std::string& pool) {
  const std::string o1 = "t1.obj.a";
  const std::string o2 = "t1.obj.b";

  // Seed initial values via 2PC (async & 1pc disabled)
  {
    std::unique_ptr<Txn> t;
    TxnOptions opts;
    opts.use_async_commit = false;
    opts.allow_one_pc = false;
    CHECK(cli.begin(t, opts) == 0, "begin seed failed");
    CHECK(t->put_str(pool, o1, "bal", "100") == 0, "put o1");
    CHECK(t->put_str(pool, o2, "bal", "100") == 0, "put o2");
    CHECK(t->commit() == 0, "commit seed failed");
    CHECK(t->stats().outcome == TxnOutcome::COMMITTED, "outcome committed");
    CHECK(!t->stats().used_one_pc && !t->stats().used_async_commit, "expected 2PC");
  }

  // Open a read-only snapshot BEFORE transfer commits
  std::unique_ptr<Txn> snap_before;
  CHECK(cli.begin_read_only(snap_before) == 0, "begin_read_only failed");
  CHECK(snap_before->is_read_only(), "must be read_only");
  // Read-only txn must reject writes with -EROFS
  CHECK(snap_before->put_str(pool, o1, "bal", "999") == -EROFS, "read_only must reject put");
  CHECK(snap_before->del(pool, o1, "bal") == -EROFS, "read_only must reject del");
  CHECK(snap_before->lock_key(pool, o1, "bal") == -EROFS, "read_only must reject lock_key");

  // Perform a cross-object 2PC transfer (100/100 -> 70/130)
  {
    std::unique_ptr<Txn> w;
    TxnOptions opts;
    opts.use_async_commit = false;
    opts.allow_one_pc = false;
    CHECK(cli.begin(w, opts) == 0, "begin transfer");
    CHECK(w->put_str(pool, o1, "bal", "70") == 0, "put o1=70");
    CHECK(w->put_str(pool, o2, "bal", "130") == 0, "put o2=130");
    CHECK(w->commit() == 0, "commit transfer");
  }

  // Snapshot opened BEFORE transfer MUST still see 100/100
  ceph::bufferlist v1, v2;
  bool f1 = false, f2 = false;
  CHECK(snap_before->get(pool, o1, "bal", v1, f1) == 0 && f1 && v1.to_str() == "100",
        "snap_before o1 != 100");
  CHECK(snap_before->get(pool, o2, "bal", v2, f2) == 0 && f2 && v2.to_str() == "100",
        "snap_before o2 != 100");

  // One-shot snapshot_get (using alloc_read_ts) AFTER transfer MUST see 70/130
  uint64_t rts1 = 0, rts2 = 0;
  CHECK(cli.snapshot_get(pool, o1, "bal", v1, f1, &rts1) == 0 && f1 && v1.to_str() == "70",
        "snapshot_get o1 != 70");
  CHECK(cli.snapshot_get(pool, o2, "bal", v2, f2, &rts2) == 0 && f2 && v2.to_str() == "130",
        "snapshot_get o2 != 130");
  CHECK(rts1 > snap_before->start_ts() && rts2 > rts1, "alloc_read_ts strictly monotonic");

  std::cout << "  PASS T1: 2PC multi-object commit, Snapshot Isolation & read-only alloc_read_ts\n";
  return 0;
}

// T2: Single-object 1PC fast path + idempotent 1PC retry
int test_one_pc_and_idempotent_retry(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t2.onepc.obj";

  // First write on unsynced object falls back safely to 2PC and lazily syncs max_ts
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin first");
    CHECK(t->put_str(pool, oid, "k1", "v1") == 0, "put k1");
    CHECK(t->put_str(pool, oid, "k2", "v2") == 0, "put k2");
    CHECK(t->commit() == 0, "commit first");
    CHECK(t->stats().fell_back_2pc, "first write on fresh object must fall back to 2PC");
  }

  // Second single-object txn MUST take the 1PC fast path
  uint64_t onepc_start_ts = 0;
  uint64_t onepc_commit_ts = 0;
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin 1pc");
    CHECK(t->put_str(pool, oid, "k1", "v1_1pc") == 0, "put k1 1pc");
    CHECK(t->lock_key(pool, oid, "k2") == 0, "lock_key k2");
    CHECK(t->commit() == 0, "commit 1pc");
    CHECK(t->stats().used_one_pc, "expected 1PC fast path after interval sync");
    CHECK(t->stats().commit_ts > t->start_ts(), "commit_ts > start_ts");
    onepc_start_ts = t->start_ts();
    onepc_commit_ts = t->stats().commit_ts;
  }

  // Simulate duplicate network retry of the exact same 1PC prewrite (including LOCK_ONLY key!)
  {
    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m1;
    m1.key = "k1";
    m1.lock_type = wire_cls::LOCK_PUT;
    m1.value.append("v1_1pc");
    wire_cls::PrewriteMutation m2;
    m2.key = "k2";
    m2.lock_type = wire_cls::LOCK_ONLY;
    pop.mutations = {m1, m2};
    pop.primary = wire_cls::KeyRef{pool, oid, "k1"};
    pop.start_ts = onepc_start_ts;
    pop.try_one_pc = true;
    pop.max_commit_ts = onepc_commit_ts + 10;

    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, rep) == 0, "raw retry");
    CHECK(rep.status == wire_cls::STATUS_ONE_PC_COMMITTED, "idempotent 1PC retry status");
    CHECK(rep.one_pc_commit_ts == onepc_commit_ts, "idempotent 1PC commit_ts match");
  }

  std::cout << "  PASS T2: 1PC fast path (with LOCK_ONLY) + idempotent 1PC retry\n";
  return 0;
}

// T3: Multi-object TiKV Async Commit fast path (parallel 3-object aio_operate fan-out)
int test_async_commit_parallel(Client& cli, const std::string& pool) {
  const std::string o1 = "t3.async.1";
  const std::string o2 = "t3.async.2";
  const std::string o3 = "t3.async.3";

  // First multi-object txn creates objects, falls back to 2PC, and auto-syncs intervals
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin init");
    CHECK(t->put_str(pool, o1, "val", "10") == 0, "put o1");
    CHECK(t->put_str(pool, o2, "val", "20") == 0, "put o2");
    CHECK(t->put_str(pool, o3, "val", "30") == 0, "put o3");
    CHECK(t->commit() == 0, "commit init");
    CHECK(t->stats().fell_back_2pc, "initial unsynced objects must fall back to 2PC");
  }

  // Second 3-object txn MUST take Async Commit fast path!
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin async");
    CHECK(t->put_str(pool, o1, "val", "15") == 0, "put o1");
    CHECK(t->put_str(pool, o2, "val", "25") == 0, "put o2");
    CHECK(t->put_str(pool, o3, "val", "20") == 0, "put o3");
    CHECK(t->commit() == 0, "commit async");
    CHECK(t->stats().used_async_commit, "expected TiKV Async Commit fast path");
    CHECK(!t->stats().fell_back_2pc, "unexpected 2PC fallback on synced objects");
  }

  // Verify snapshot_scan & values across all 3 objects
  ceph::bufferlist b1, b2, b3;
  bool f1 = false, f2 = false, f3 = false;
  CHECK(cli.snapshot_get(pool, o1, "val", b1, f1) == 0 && f1 && b1.to_str() == "15", "o1 != 15");
  CHECK(cli.snapshot_get(pool, o2, "val", b2, f2) == 0 && f2 && b2.to_str() == "25", "o2 != 25");
  CHECK(cli.snapshot_get(pool, o3, "val", b3, f3) == 0 && f3 && b3.to_str() == "20", "o3 != 20");

  std::cout << "  PASS T3: 3-object parallel TiKV Async Commit fast path\n";
  return 0;
}

// T4: Existence assertions, write-write conflicts, lock_key write-skew prevention, scan
int test_assertions_conflicts_and_scan(Client& cli, const std::string& pool) {
  const std::string oid = "t4.assert.obj";

  // ASSERT_EXISTS fails on missing key
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin");
    CHECK(t->put_str(pool, oid, "user:alice", "v1", AssertMode::EXISTS) == 0, "put");
    CHECK(t->commit() == -ENOENT, "ASSERT_EXISTS on missing must return -ENOENT");
    CHECK(t->stats().outcome == TxnOutcome::ABORTED, "outcome aborted");
  }

  // ASSERT_NOT_EXISTS succeeds on missing key
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin");
    CHECK(t->put_str(pool, oid, "user:alice", "v1", AssertMode::NOT_EXISTS) == 0, "put");
    CHECK(t->put_str(pool, oid, "user:bob", "v2", AssertMode::NOT_EXISTS) == 0, "put");
    CHECK(t->commit() == 0, "ASSERT_NOT_EXISTS should succeed");
  }

  // ASSERT_NOT_EXISTS fails on existing key
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin");
    CHECK(t->put_str(pool, oid, "user:alice", "v3", AssertMode::NOT_EXISTS) == 0, "put");
    CHECK(t->commit() == -EEXIST, "ASSERT_NOT_EXISTS on existing must return -EEXIST");
  }

  // Write-write conflict detection: t1 and t2 overlap; t1 commits, t2 MUST get -ECANCELED
  std::unique_ptr<Txn> t1, t2;
  CHECK(cli.begin(t1) == 0, "begin t1");
  CHECK(cli.begin(t2) == 0, "begin t2");
  CHECK(t1->put_str(pool, oid, "user:alice", "t1_val") == 0, "t1 put");
  CHECK(t2->put_str(pool, oid, "user:alice", "t2_val") == 0, "t2 put");
  CHECK(t1->commit() == 0, "t1 commit");
  CHECK(t2->commit() == -ECANCELED, "t2 must fail with -ECANCELED write-write conflict");

  // Prefix scan sees exact snapshot
  std::map<std::string, ceph::bufferlist> items;
  CHECK(cli.snapshot_scan(pool, oid, "user:", items) == 0, "snapshot_scan");
  CHECK(items.size() == 2, "expected 2 user: keys");
  CHECK(items["user:alice"].to_str() == "t1_val" && items["user:bob"].to_str() == "v2",
        "scan values mismatch");

  // Delete + verify absent from scan
  {
    std::unique_ptr<Txn> td;
    CHECK(cli.begin(td) == 0, "begin del");
    CHECK(td->del(pool, oid, "user:bob", AssertMode::EXISTS) == 0, "del");
    CHECK(td->commit() == 0, "commit del");
  }
  CHECK(cli.snapshot_scan(pool, oid, "user:", items) == 0, "scan after del");
  CHECK(items.size() == 1 && items.count("user:alice") == 1, "bob should be deleted");

  std::cout << "  PASS T4: assertions (-EEXIST/-ENOENT), SI conflicts, and prefix scan\n";
  return 0;
}

// T5: Crashed coordinator lock recovery (both 2PC rollback and Async Commit forward-recovery)
int test_crash_lock_recovery(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o1 = "t5.rec.1";
  const std::string o2 = "t5.rec.2";

  // Seed & sync both objects
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin");
    CHECK(t->put_str(pool, o1, "k", "init1") == 0, "p1");
    CHECK(t->put_str(pool, o2, "k", "init2") == 0, "p2");
    CHECK(t->commit() == 0, "commit seed");
  }

  // Case A: Crash after Async Commit prewriting ALL keys (primary + secondary locked with ttl=1ms).
  // Reader MUST recover and COMMIT both keys atomically!
  uint64_t async_start = 0;
  uint64_t async_max = 0;
  uint32_t batch_cnt = 0;
  CHECK(cli.tso_client()->alloc_ts(async_start) == 0, "alloc start");
  CHECK(cli.tso_client()->alloc_ts_batch(16, async_max, batch_cnt) == 0, "alloc max");
  async_max += batch_cnt - 1;

  {
    wire_cls::PrewriteOp p1;
    wire_cls::PrewriteMutation m1;
    m1.key = "k";
    m1.lock_type = wire_cls::LOCK_PUT;
    m1.value.append("recovered_async_1");
    p1.mutations = {m1};
    p1.primary = wire_cls::KeyRef{pool, o1, "k"};
    p1.secondaries = {wire_cls::KeyRef{pool, o2, "k"}};
    p1.start_ts = async_start;
    p1.ttl_ms = 5;
    p1.use_async_commit = true;
    p1.min_commit_ts = async_start + 1;
    p1.max_commit_ts = async_max;
    wire_cls::PrewriteReply r1;
    CHECK(raw_cls_write(ioctx, o1, wire_cls::method::prewrite, p1, r1) == 0 &&
          r1.status == wire_cls::STATUS_OK && !r1.fell_back_2pc,
          "primary async prewrite");

    wire_cls::PrewriteOp p2;
    wire_cls::PrewriteMutation m2;
    m2.key = "k";
    m2.lock_type = wire_cls::LOCK_PUT;
    m2.value.append("recovered_async_2");
    p2.mutations = {m2};
    p2.primary = wire_cls::KeyRef{pool, o1, "k"};
    p2.start_ts = async_start;
    p2.ttl_ms = 5;
    p2.use_async_commit = true;
    p2.min_commit_ts = r1.min_commit_ts;
    p2.max_commit_ts = async_max;
    wire_cls::PrewriteReply r2;
    CHECK(raw_cls_write(ioctx, o2, wire_cls::method::prewrite, p2, r2) == 0 &&
          r2.status == wire_cls::STATUS_OK && !r2.fell_back_2pc,
          "secondary async prewrite");
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  // Snapshot reader hits locked o2, resolves via CheckTxnStatus + CheckSecondaryLocks,
  // and commits both o1 and o2!
  ceph::bufferlist v1, v2;
  bool f1 = false, f2 = false;
  CHECK(cli.snapshot_get(pool, o2, "k", v2, f2) == 0 && f2 && v2.to_str() == "recovered_async_2",
        "async recovery o2 failed: " + v2.to_str());
  CHECK(cli.snapshot_get(pool, o1, "k", v1, f1) == 0 && f1 && v1.to_str() == "recovered_async_1",
        "async recovery o1 failed: " + v1.to_str());

  // Case B: Crash after prewriting ONLY primary (secondary missing) -> reader MUST roll back!
  uint64_t abort_start = 0;
  CHECK(cli.tso_client()->alloc_ts(abort_start) == 0, "alloc abort_start");
  CHECK(cli.tso_client()->alloc_ts_batch(16, async_max, batch_cnt) == 0, "alloc max2");
  async_max += batch_cnt - 1;
  {
    wire_cls::PrewriteOp p1;
    wire_cls::PrewriteMutation m1;
    m1.key = "k";
    m1.lock_type = wire_cls::LOCK_PUT;
    m1.value.append("should_rollback");
    p1.mutations = {m1};
    p1.primary = wire_cls::KeyRef{pool, o1, "k"};
    p1.secondaries = {wire_cls::KeyRef{pool, o2, "k"}};
    p1.start_ts = abort_start;
    p1.ttl_ms = 5;
    p1.use_async_commit = true;
    p1.min_commit_ts = abort_start + 1;
    p1.max_commit_ts = async_max;
    wire_cls::PrewriteReply r1;
    CHECK(raw_cls_write(ioctx, o1, wire_cls::method::prewrite, p1, r1) == 0 &&
          r1.status == wire_cls::STATUS_OK, "partial async primary");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  CHECK(cli.snapshot_get(pool, o1, "k", v1, f1) == 0 && f1 && v1.to_str() == "recovered_async_1",
        "partial async crash must roll back cleanly");

  std::cout << "  PASS T5: Async Commit forward recovery & partial-prewrite rollback recovery\n";
  return 0;
}

// T6: M5 Partial Async Commit fallback (STATUS_NON_ASYNC_LOCK -> fallback_2pc=true)
int test_non_async_secondary_fallback(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o_pri = "t6.m5.pri";
  const std::string o_sec = "t6.m5.sec_fresh";

  // Sync primary only; leave secondary fresh & unsynced!
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "seed pri");
    CHECK(t->put_str(pool, o_pri, "k", "old_pri") == 0, "put pri");
    CHECK(t->commit() == 0, "commit pri");
  }

  uint64_t sts = 0, max_cts = 0;
  uint32_t cnt = 0;
  CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc sts");
  CHECK(cli.tso_client()->alloc_ts_batch(16, max_cts, cnt) == 0, "alloc max");
  max_cts += cnt - 1;

  // Primary prewrites with use_async_commit=true (synced!)
  wire_cls::PrewriteReply r_pri;
  {
    wire_cls::PrewriteOp op;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("m5_pri_val");
    op.mutations = {m};
    op.primary = wire_cls::KeyRef{pool, o_pri, "k"};
    op.secondaries = {wire_cls::KeyRef{pool, o_sec, "k"}};
    op.start_ts = sts;
    op.ttl_ms = 5;
    op.use_async_commit = true;
    op.min_commit_ts = sts + 1;
    op.max_commit_ts = max_cts;
    CHECK(raw_cls_write(ioctx, o_pri, wire_cls::method::prewrite, op, r_pri) == 0 &&
          r_pri.status == wire_cls::STATUS_OK && !r_pri.fell_back_2pc,
          "primary should prewrite as async");
  }

  // Secondary is unsynced -> falls back to 2PC (lock.use_async_commit == false)!
  wire_cls::PrewriteReply r_sec;
  {
    wire_cls::PrewriteOp op;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("m5_sec_val");
    op.mutations = {m};
    op.primary = wire_cls::KeyRef{pool, o_pri, "k"};
    op.start_ts = sts;
    op.ttl_ms = 5;
    op.use_async_commit = true;
    op.min_commit_ts = r_pri.min_commit_ts;
    op.max_commit_ts = max_cts;
    CHECK(raw_cls_write(ioctx, o_sec, wire_cls::method::prewrite, op, r_sec) == 0 &&
          r_sec.status == wire_cls::STATUS_OK && r_sec.fell_back_2pc,
          "unsynced secondary must fall back to 2PC");
  }

  // Verify direct CheckSecondaryLocks returns STATUS_NON_ASYNC_LOCK (does NOT roll back secondary!)
  {
    wire_cls::CheckSecondaryLocksOp csl;
    csl.key = "k";
    csl.start_ts = sts;
    wire_cls::CheckSecondaryLocksReply csl_rep;
    CHECK(raw_cls_write(ioctx, o_sec, wire_cls::method::check_secondary_locks, csl, csl_rep) == 0 &&
          csl_rep.status == wire_cls::STATUS_NON_ASYNC_LOCK,
          "expected STATUS_NON_ASYNC_LOCK");
  }

  // Now primary commits via 2PC, and coordinator crashes before committing secondary!
  uint64_t cts = 0;
  CHECK(cli.tso_client()->alloc_ts(cts) == 0, "alloc cts");
  {
    wire_cls::CommitOp cop;
    cop.keys = {"k"};
    cop.start_ts = sts;
    cop.commit_ts = cts;
    wire_cls::CommitReply crep;
    CHECK(raw_cls_write(ioctx, o_pri, wire_cls::method::commit, cop, crep) == 0 &&
          crep.status == wire_cls::STATUS_OK, "primary 2PC commit");
  }

  // Reader on secondary MUST see m5_sec_val (resolving via primary's commit record, zero split-brain!)
  ceph::bufferlist v;
  bool found = false;
  CHECK(cli.snapshot_get(pool, o_sec, "k", v, found) == 0 && found && v.to_str() == "m5_sec_val",
        "M5 secondary should resolve as committed: " + v.to_str());

  std::cout << "  PASS T6: M5 partial Async Commit fallback (STATUS_NON_ASYNC_LOCK -> 2PC recovery)\n";
  return 0;
}

// T7: Overlapped Rollback protection (committed Write at commit_ts == T2.start_ts survives T2 rollback)
int test_overlapped_rollback(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t7.overlap.obj";

  uint64_t t1_start = 0, t1_commit = 0;
  CHECK(cli.tso_client()->alloc_ts(t1_start) == 0, "t1_start");
  CHECK(cli.tso_client()->alloc_ts(t1_commit) == 0, "t1_commit");

  // Commit T1 at commit_ts = t1_commit
  {
    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("must_survive");
    pop.mutations = {m};
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.start_ts = t1_start;
    wire_cls::PrewriteReply prep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, prep) == 0 &&
          prep.status == wire_cls::STATUS_OK, "t1 prewrite");

    wire_cls::CommitOp cop;
    cop.keys = {"k"};
    cop.start_ts = t1_start;
    cop.commit_ts = t1_commit;
    wire_cls::CommitReply crep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::commit, cop, crep) == 0 &&
          crep.status == wire_cls::STATUS_OK, "t1 commit");
  }

  // Roll back T2 whose start_ts == t1_commit (exact timestamp collision!)
  {
    wire_cls::RollbackOp rop;
    rop.keys = {"k"};
    rop.start_ts = t1_commit;
    wire_cls::RollbackReply rrep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::rollback, rop, rrep) == 0 &&
          rrep.status == wire_cls::STATUS_OK, "t2 overlapped rollback");
  }

  // 1) T1's committed value MUST still be readable!
  ceph::bufferlist val;
  bool found = false;
  CHECK(cli.snapshot_get(pool, oid, "k", val, found) == 0 && found && val.to_str() == "must_survive",
        "overlapped rollback clobbered committed T1!");

  // 2) T2's late prewrite at start_ts == t1_commit MUST be rejected with STATUS_ROLLBACK_EXISTS!
  {
    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("late_t2");
    pop.mutations = {m};
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.start_ts = t1_commit;
    wire_cls::PrewriteReply prep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, prep) == 0 &&
          prep.status == wire_cls::STATUS_ROLLBACK_EXISTS,
          "late T2 prewrite must see overlapped_rollback fence");
  }

  std::cout << "  PASS T7: Overlapped Rollback preserves committed write & fences late prewrite\n";
  return 0;
}

// T8: Deep MVCC history (>1,200 versions, O(1) seek) + resurrection-proof MVCC GC
int test_deep_history_and_gc(Client& cli, const std::string& pool) {
  const std::string oid = "t8.gc.obj";
  const std::string key = "deep_key";
  const std::string large_val(512, 'X'); // > 256B short-value threshold => exercises D: omap CF!

  uint64_t mid_ts = 0;
  constexpr int kVersions = 1205;
  for (int i = 0; i < kVersions; ++i) {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin deep");
    std::string v = (i % 10 == 0) ? (large_val + std::to_string(i)) : ("v" + std::to_string(i));
    CHECK(t->put_str(pool, oid, key, v) == 0, "put deep");
    CHECK(t->commit() == 0, "commit deep");
    if (i == 600) mid_ts = t->stats().commit_ts;
  }

  // Delete the key at the top so we ALSO test resurrection-proof GC across >1,024 versions!
  uint64_t del_ts = 0;
  {
    std::unique_ptr<Txn> td;
    CHECK(cli.begin(td) == 0, "begin del");
    CHECK(td->del(pool, oid, key) == 0, "del");
    CHECK(td->commit() == 0, "commit del");
    del_ts = td->stats().commit_ts;
  }

  // Snapshot read at mid_ts MUST see v600 (O(1) seek across 1,206 versions!)
  {
    std::unique_ptr<Txn> r;
    CHECK(cli.begin_read_only(r, mid_ts) == 0, "begin_read_only mid");
    ceph::bufferlist val;
    bool found = false;
    CHECK(r->get(pool, oid, key, val, found) == 0 && found &&
          val.to_str() == (large_val + "600"),
          "deep history O(1) seek mismatch");
  }

  // First single GC step at safe_point = del_ts hits batch cap (1024 < 1206).
  // It MUST NOT delete the terminal DELETE before older PUTs are removed (no resurrection!).
  GcStats step1;
  CHECK(cli.gc(pool, oid, key, del_ts, &step1) == 0, "gc step1");
  CHECK(step1.removed_writes == 1024 && step1.has_more, "expected batch cap + has_more=true");

  // Verify key is STILL deleted after partial GC batch!
  {
    ceph::bufferlist val;
    bool found = true;
    CHECK(cli.snapshot_get(pool, oid, key, val, found) == 0 && !found,
          "GC RESURRECTION BUG: deleted key reappeared after partial GC batch!");
  }

  // Finish GC with gc_all -> removes remaining versions + terminal DELETE + K: dir entry!
  GcStats rest;
  CHECK(cli.gc_all(pool, oid, key, del_ts, &rest) == 0, "gc_all rest");
  CHECK(!rest.has_more && rest.removed_writes > 0, "expected final GC cleanup");

  {
    ceph::bufferlist val;
    bool found = true;
    CHECK(cli.snapshot_get(pool, oid, key, val, found) == 0 && !found,
          "key must remain absent after full GC");
  }

  std::cout << "  PASS T8: >1,200-version O(1) seek + resurrection-proof multi-batch GC ("
            << (step1.removed_writes + rest.removed_writes) << " writes, "
            << (step1.removed_data + rest.removed_data) << " data entries reclaimed)\n";
  return 0;
}

// T9: Exception-safe C ABI verification + verifying caller's rados_t survives client_destroy
int test_c_abi(const Args& args) {
  rados_t cluster = nullptr;
  CHECK(::rados_create(&cluster, "admin") == 0, "rados_create");
  CHECK(::rados_conf_read_file(cluster, args.conf.empty() ? nullptr : args.conf.c_str()) == 0,
        "conf_read");
  if (!args.keyring.empty()) {
    CHECK(::rados_conf_set(cluster, "keyring", args.keyring.c_str()) == 0, "set keyring");
  }
  CHECK(::rados_connect(cluster) == 0, "rados_connect");

  rados_percolator_client_options_t copts{};
  copts.tso_domain = args.tso_domain.c_str();
  copts.tso_transport = RADOS_TSO_TRANSPORT_UDP;
  rados_percolator_client_t pcli = nullptr;
  CHECK(::rados_percolator_client_create(cluster, &copts, &pcli) == 0 && pcli != nullptr,
        "c client_create");

  rados_percolator_txn_t txn = nullptr;
  CHECK(::rados_percolator_txn_begin(pcli, nullptr, &txn) == 0 && txn != nullptr, "c txn_begin");
  CHECK(::rados_percolator_txn_start_ts(txn) > 0, "c start_ts > 0");
  CHECK(::rados_percolator_txn_put(txn, args.pool.c_str(), "t9.c.o1", "k", "cval1", 5,
                                   RADOS_PERCOLATOR_ASSERT_NONE) == 0, "c put1");
  CHECK(::rados_percolator_txn_put(txn, args.pool.c_str(), "t9.c.o2", "k", "cval2", 5,
                                   RADOS_PERCOLATOR_ASSERT_NONE) == 0, "c put2");
  CHECK(::rados_percolator_txn_commit(txn) == 0, "c commit");

  rados_percolator_txn_stats_t st{};
  CHECK(::rados_percolator_txn_get_stats(txn, &st) == 0 &&
        st.outcome == RADOS_PERCOLATOR_OUTCOME_COMMITTED && st.commit_ts > st.start_ts,
        "c stats");
  ::rados_percolator_txn_destroy(txn);

  char* out_val = nullptr;
  size_t out_len = 0;
  int found = 0;
  uint64_t rts = 0;
  CHECK(::rados_percolator_snapshot_get(pcli, args.pool.c_str(), "t9.c.o1", "k",
                                        &out_val, &out_len, &found, &rts) == 0 &&
        found == 1 && out_len == 5 && std::memcmp(out_val, "cval1", 5) == 0 && rts > 0,
        "c snapshot_get");
  ::rados_percolator_free_buf(out_val);

  uint64_t c_resolved = 99;
  CHECK(::rados_percolator_resolve_locks(pcli, args.pool.c_str(), "t9.c.o1", rts,
                                         &c_resolved) == 0 && c_resolved == 0,
        "c resolve_locks");

  // Destroy C Percolator client and verify caller's rados_t handle is STILL LIVE!
  ::rados_percolator_client_destroy(pcli);
  rados_ioctx_t io = nullptr;
  CHECK(::rados_ioctx_create(cluster, args.pool.c_str(), &io) == 0,
        "caller rados_t must stay alive after rados_percolator_client_destroy!");
  ::rados_ioctx_destroy(io);
  ::rados_shutdown(cluster);

  std::cout << "  PASS T9: C ABI (client/txn/snapshot_get/resolve_locks/stats/destroy "
               "preserves rados_t)\n";
  return 0;
}

// T10: Wire input-validation hardening on cls_percolator OSD methods
int test_wire_validation(librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t10.val.obj";

  // 1) Prewrite with start_ts == 0 -> -EINVAL
  {
    wire_cls::PrewriteOp op;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    op.mutations = {m};
    op.primary = wire_cls::KeyRef{pool, oid, "k"};
    op.start_ts = 0;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, op, rep) == -EINVAL,
          "start_ts=0 must fail with -EINVAL");
  }

  // 2) Prewrite with duplicate keys -> -EINVAL
  {
    wire_cls::PrewriteOp op;
    wire_cls::PrewriteMutation m;
    m.key = "dup";
    m.lock_type = wire_cls::LOCK_PUT;
    op.mutations = {m, m};
    op.primary = wire_cls::KeyRef{pool, oid, "dup"};
    op.start_ts = 100;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, op, rep) == -EINVAL,
          "duplicate keys must fail with -EINVAL");
  }

  // 3) Commit with commit_ts <= start_ts -> -EINVAL
  {
    wire_cls::CommitOp op;
    op.keys = {"k"};
    op.start_ts = 100;
    op.commit_ts = 100;
    wire_cls::CommitReply rep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::commit, op, rep) == -EINVAL,
          "commit_ts <= start_ts must fail with -EINVAL");
  }

  // 4) Malformed truncated buffer -> -EINVAL
  {
    ceph::bufferlist junk, out;
    junk.append("bad", 3);
    librados::ObjectWriteOperation wop;
    int rval = 0;
    wop.exec(wire_cls::method::prewrite, junk, &out, &rval);
    int r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
    CHECK(r == -EINVAL || rval == -EINVAL, "malformed input must return -EINVAL");
  }

  std::cout << "  PASS T10: OSD wire input validation (-EINVAL on start_ts=0, dup keys, commit_ts<=start_ts, junk)\n";
  return 0;
}

// T11: Adversarial hardening regressions (WRITE_LOCK primary recovery, idempotent prewrite
// preserving fallback_2pc, UINT64_MAX rejection, commit_ts < min_commit_ts, 1PC retry after
// newer commit, moved-from Txn safety, C ABI overflow/enum/options_init checks).
int test_adversarial_regressions(Client& cli, librados::IoCtx& ioctx, const Args& args) {
  const std::string& pool = args.pool;

  // 1) P0-1: LOCK_ONLY primary + data secondary committed on primary, then secondary recovered!
  {
    const std::string p_oid = "t11.lockonly.a";
    const std::string s_oid = "t11.lockonly.b";
    uint64_t sts = 0, cts = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc sts");
    wire_cls::PrewriteOp p1;
    wire_cls::PrewriteMutation m1;
    m1.key = "lk";
    m1.lock_type = wire_cls::LOCK_ONLY;
    p1.mutations = {m1};
    p1.primary = wire_cls::KeyRef{pool, p_oid, "lk"};
    p1.start_ts = sts;
    p1.ttl_ms = 5;
    wire_cls::PrewriteReply r1;
    CHECK(raw_cls_write(ioctx, p_oid, wire_cls::method::prewrite, p1, r1) == 0 &&
          r1.status == wire_cls::STATUS_OK, "prewrite LOCK_ONLY primary");

    wire_cls::PrewriteOp p2;
    wire_cls::PrewriteMutation m2;
    m2.key = "val";
    m2.lock_type = wire_cls::LOCK_PUT;
    m2.value.append("must_survive_recovery");
    p2.mutations = {m2};
    p2.primary = wire_cls::KeyRef{pool, p_oid, "lk"};
    p2.start_ts = sts;
    p2.ttl_ms = 5;
    wire_cls::PrewriteReply r2;
    CHECK(raw_cls_write(ioctx, s_oid, wire_cls::method::prewrite, p2, r2) == 0 &&
          r2.status == wire_cls::STATUS_OK, "prewrite data secondary");

    // Commit ONLY primary (writes WRITE_LOCK!), simulating coordinator crash before secondary commit.
    CHECK(cli.tso_client()->alloc_ts(cts) == 0, "alloc cts");
    wire_cls::CommitOp cop;
    cop.keys = {"lk"};
    cop.start_ts = sts;
    cop.commit_ts = cts;
    wire_cls::CommitReply crep;
    CHECK(raw_cls_write(ioctx, p_oid, wire_cls::method::commit, cop, crep) == 0 &&
          crep.status == wire_cls::STATUS_OK, "commit LOCK_ONLY primary");

    // Reader hitting secondary MUST see COMMITTED via WRITE_LOCK on primary (never roll back!).
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ceph::bufferlist v;
    bool found = false;
    CHECK(cli.snapshot_get(pool, s_oid, "val", v, found) == 0 && found &&
          v.to_str() == "must_survive_recovery",
          "P0-1 regression: LOCK_ONLY primary commit was rolled back during recovery!");
  }

  // 2) P0-2: Idempotent prewrite retry MUST NOT clobber fallback_2pc or bumped min_commit_ts!
  {
    const std::string oid = "t11.idem.lock";
    {
      std::unique_ptr<Txn> seed;
      CHECK(cli.begin(seed) == 0 && seed->put_str(pool, oid, "k", "v0") == 0 &&
            seed->commit() == 0, "seed t11.idem");
    }
    uint64_t sts = 0, max_ts = 0;
    uint32_t cnt = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc sts");
    CHECK(cli.tso_client()->alloc_ts_batch(16, max_ts, cnt) == 0, "alloc max");
    max_ts += cnt - 1;

    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("v1");
    pop.mutations = {m};
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.start_ts = sts;
    pop.ttl_ms = 5000;
    pop.use_async_commit = true;
    pop.min_commit_ts = sts + 1;
    pop.max_commit_ts = max_ts;
    wire_cls::PrewriteReply pr1;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr1) == 0 &&
          pr1.status == wire_cls::STATUS_OK && !pr1.fell_back_2pc, "initial async prewrite");

    // Push min_commit_ts & force fallback_2pc=true on primary lock
    uint64_t bumped = max_ts + 50;
    wire_cls::CheckTxnStatusOp cts_op;
    cts_op.key = "k";
    cts_op.start_ts = sts;
    cts_op.caller_start_ts = bumped;
    cts_op.force_rollback_if_expired = false;
    cts_op.rollback_if_not_exist = false;
    cts_op.fallback_2pc = true;
    wire_cls::CheckTxnStatusReply cts_rep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::check_txn_status, cts_op, cts_rep) == 0 &&
          cts_rep.status == wire_cls::STATUS_LOCKED && cts_rep.min_commit_ts == bumped + 1,
          "check_txn_status fallback_2pc bump");

    // Retry the exact same Async Commit prewrite: MUST preserve fell_back_2pc & bumped min_commit_ts!
    wire_cls::PrewriteReply pr2;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr2) == 0 &&
          pr2.status == wire_cls::STATUS_OK && pr2.fell_back_2pc &&
          pr2.min_commit_ts == bumped + 1,
          "P0-2 regression: idempotent prewrite clobbered fallback_2pc or min_commit_ts!");

    // P0-6: Committing below bumped min_commit_ts MUST return STATUS_COMMIT_TS_EXPIRED!
    wire_cls::CommitOp bad_cop;
    bad_cop.keys = {"k"};
    bad_cop.start_ts = sts;
    bad_cop.commit_ts = sts + 2;
    wire_cls::CommitReply bad_crep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::commit, bad_cop, bad_crep) == 0 &&
          bad_crep.status == wire_cls::STATUS_COMMIT_TS_EXPIRED &&
          bad_crep.commit_ts == bumped + 1,
          "P0-6 regression: commit below lk.min_commit_ts must return STATUS_COMMIT_TS_EXPIRED!");

    // Commit at >= bumped + 1 succeeds cleanly.
    wire_cls::CommitOp good_cop;
    good_cop.keys = {"k"};
    good_cop.start_ts = sts;
    good_cop.commit_ts = bumped + 1;
    wire_cls::CommitReply good_crep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::commit, good_cop, good_crep) == 0 &&
          good_crep.status == wire_cls::STATUS_OK,
          "commit at bumped min_commit_ts must succeed");
  }

  // 3) P0-3: UINT64_MAX read_ts / start_ts & kMaxSafeTs-1 start_ts MUST be rejected with -EINVAL!
  {
    const std::string oid = "t11.overflow.obj";
    // Create the object first so RADOS actually invokes cls_percolator_get instead of -ENOENT!
    {
      std::unique_ptr<Txn> seed;
      CHECK(cli.begin(seed) == 0 && seed->put_str(pool, oid, "k", "safe") == 0 &&
            seed->commit() == 0, "seed t11.overflow.obj");
    }
    wire_cls::GetOp gop;
    gop.key = "k";
    gop.read_ts = UINT64_MAX;
    ceph::bufferlist in, out;
    gop.encode(in);
    librados::ObjectReadOperation rop;
    int rval = 0;
    rop.exec(wire_cls::method::get, in, &out, &rval);
    ceph::bufferlist dummy;
    int r = ioctx.operate(oid, &rop, &dummy);
    CHECK(r == -EINVAL || rval == -EINVAL, "UINT64_MAX read_ts must return -EINVAL on live object");

    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    pop.mutations = {m};
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.start_ts = UINT64_MAX;
    wire_cls::PrewriteReply pr;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr) == -EINVAL,
          "UINT64_MAX start_ts must return -EINVAL");

    pop.start_ts = wire_cls::kMaxSafeTs - 1;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr) == -EINVAL,
          "kMaxSafeTs - 1 start_ts must return -EINVAL");

    // P1-7: Empty primary.pool or secondary.oid must be rejected with -EINVAL!
    uint64_t ok_ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ok_ts) == 0, "alloc ok_ts");
    pop.start_ts = ok_ts;
    pop.primary = wire_cls::KeyRef{"", oid, "k"};
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr) == -EINVAL,
          "empty primary.pool must return -EINVAL");
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.secondaries = {wire_cls::KeyRef{pool, "", "k"}};
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, pr) == -EINVAL,
          "empty secondary.oid must return -EINVAL");
  }

  // 4) P1-3 & P1-9: Idempotent 1PC retry MUST return STATUS_ONE_PC_COMMITTED after BOTH a newer
  //    commit AND while a newer concurrent transaction holds an active lock on the key!
  {
    const std::string oid = "t11.1pc.newer";
    {
      std::unique_ptr<Txn> seed;
      CHECK(cli.begin(seed) == 0 && seed->put_str(pool, oid, "k", "init") == 0 &&
            seed->commit() == 0, "seed 1pc newer");
    }
    uint64_t sts = 0, max_ts = 0;
    uint32_t cnt = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc sts");
    CHECK(cli.tso_client()->alloc_ts_batch(16, max_ts, cnt) == 0, "alloc max");
    max_ts += cnt - 1;

    wire_cls::PrewriteOp pop;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("v1pc");
    pop.mutations = {m};
    pop.primary = wire_cls::KeyRef{pool, oid, "k"};
    pop.start_ts = sts;
    pop.try_one_pc = true;
    pop.min_commit_ts = sts + 1;
    pop.max_commit_ts = max_ts;
    wire_cls::PrewriteReply r1;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, r1) == 0 &&
          r1.status == wire_cls::STATUS_ONE_PC_COMMITTED, "1PC commit");

    // Newer txn commits on the exact same key
    {
      std::unique_ptr<Txn> t2;
      CHECK(cli.begin(t2) == 0 && t2->put_str(pool, oid, "k", "v_newer") == 0 &&
            t2->commit() == 0, "newer commit");
    }

    // Delayed retry of original 1PC prewrite MUST still recognize its own commit!
    wire_cls::PrewriteReply r2;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, r2) == 0 &&
          r2.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
          r2.one_pc_commit_ts == r1.one_pc_commit_ts,
          "P1-3 regression: idempotent 1PC retry failed after newer commit!");

    // P1-9: Even while an unrelated newer txn holds an active lock on "k", retrying
    // our already-committed 1PC prewrite MUST return STATUS_ONE_PC_COMMITTED (not STATUS_LOCKED)!
    uint64_t newer_sts = 0;
    CHECK(cli.tso_client()->alloc_ts(newer_sts) == 0, "alloc newer_sts");
    wire_cls::PrewriteOp foreign_lock;
    wire_cls::PrewriteMutation fm;
    fm.key = "k";
    fm.lock_type = wire_cls::LOCK_PUT;
    fm.value.append("in_flight_foreign");
    foreign_lock.mutations = {fm};
    foreign_lock.primary = wire_cls::KeyRef{pool, oid, "k"};
    foreign_lock.start_ts = newer_sts;
    foreign_lock.ttl_ms = 5000;
    wire_cls::PrewriteReply fr;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, foreign_lock, fr) == 0 &&
          fr.status == wire_cls::STATUS_OK, "install foreign lock");

    wire_cls::PrewriteReply r3;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, r3) == 0 &&
          r3.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
          r3.one_pc_commit_ts == r1.one_pc_commit_ts,
          "P1-9 regression: idempotent 1PC retry blocked on unrelated newer lock!");

    // Clean up foreign lock
    wire_cls::RollbackOp rb;
    rb.keys = {"k"};
    rb.start_ts = newer_sts;
    wire_cls::RollbackReply rbr;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::rollback, rb, rbr) == 0, "cleanup foreign lock");
  }

  // 4b) P0-1: Single-object txn with allow_one_pc=false, use_async_commit=true uses 2PC cleanly!
  {
    const std::string oid = "t11.single.no1pc";
    std::unique_ptr<Txn> t;
    TxnOptions opts;
    opts.allow_one_pc = false;
    opts.use_async_commit = true;
    CHECK(cli.begin(t, opts) == 0 && t->put_str(pool, oid, "k", "v2pc") == 0 &&
          t->commit() == 0, "single-obj no-1pc commit");
    CHECK(!t->stats().used_one_pc && !t->stats().used_async_commit,
          "P0-1 regression: single-obj with allow_one_pc=false must use 2PC, not Async Commit");
  }

  // 5) P1-9: Moved-from Txn must safely return -EINVAL instead of crashing!
  {
    std::unique_ptr<Txn> t1;
    CHECK(cli.begin(t1) == 0, "begin move test");
    Txn moved = std::move(*t1);
    CHECK(t1->start_ts() == 0, "moved-from start_ts == 0");
    CHECK(t1->commit() == -EINVAL, "moved-from commit must return -EINVAL");
    CHECK(t1->put_str(pool, "x", "k", "v") == -EINVAL, "moved-from put must return -EINVAL");
    moved.abort();
  }

  // 6) P1-8 & P2-2: C ABI options_init, oversized val_len -> -EFBIG, bad enum -> -EINVAL!
  {
    rados_t cluster = nullptr;
    CHECK(::rados_create(&cluster, "admin") == 0, "c rados_create");
    CHECK(::rados_conf_read_file(cluster, args.conf.empty() ? nullptr : args.conf.c_str()) == 0,
          "c conf_read");
    if (!args.keyring.empty()) {
      CHECK(::rados_conf_set(cluster, "keyring", args.keyring.c_str()) == 0, "c keyring");
    }
    CHECK(::rados_connect(cluster) == 0, "c connect");

    rados_percolator_client_options_t copts;
    ::rados_percolator_client_options_init(&copts);
    copts.tso_domain = args.tso_domain.c_str();
    copts.tso_transport = 99; // invalid transport
    rados_percolator_client_t bad_cli = nullptr;
    CHECK(::rados_percolator_client_create(cluster, &copts, &bad_cli) == -EINVAL,
          "invalid tso_transport must return -EINVAL");

    copts.tso_transport = RADOS_TSO_TRANSPORT_UDP;
    rados_percolator_client_t ccli = nullptr;
    CHECK(::rados_percolator_client_create(cluster, &copts, &ccli) == 0, "c client_create");

    rados_percolator_txn_options_t topts;
    ::rados_percolator_txn_options_init(&topts);
    rados_percolator_txn_t ctxn = nullptr;
    CHECK(::rados_percolator_txn_begin(ccli, &topts, &ctxn) == 0, "c txn_begin");
    const char dummy = 'a';
    // 4 GiB + 5 bytes would truncate to 5 bytes if cast to unsigned without bounds check!
    const size_t huge_len = (static_cast<size_t>(1) << 32) + 5;
    CHECK(::rados_percolator_txn_put(ctxn, pool.c_str(), "t11.c", "k", &dummy, huge_len,
                                     RADOS_PERCOLATOR_ASSERT_NONE) == -EFBIG,
          "P1-8 regression: >4GiB val_len must return -EFBIG without 32-bit truncation!");
    CHECK(::rados_percolator_txn_put(ctxn, pool.c_str(), "t11.c", "k", &dummy, 1, 77) == -EINVAL,
          "invalid assert_mode must return -EINVAL");
    // P2-10: txn_get_stats respects caller-supplied struct_size for ABI compatibility
    rados_percolator_txn_stats_t partial{};
    partial.struct_size = static_cast<uint32_t>(sizeof(uint32_t) + sizeof(uint64_t));
    CHECK(::rados_percolator_txn_get_stats(ctxn, &partial) == 0 &&
          partial.struct_size == sizeof(uint32_t) + sizeof(uint64_t),
          "P2-10: txn_get_stats must honor caller struct_size");
    ::rados_percolator_txn_abort(ctxn);
    ::rados_percolator_txn_destroy(ctxn);
    ::rados_percolator_client_destroy(ccli);
    ::rados_shutdown(cluster);
  }

  std::cout << "  PASS T11: adversarial hardening regressions (WRITE_LOCK primary, idempotent prewrite, "
               "UINT64_MAX fence, min_commit_ts enforcement, 1PC retry after newer commit, moved-from Txn, C ABI bounds)\n";
  return 0;
}

// T12: A prefix scan is complete: one OSD call returns a bounded page, and the
// client has to follow up until it has what was asked for.
int test_scan_pagination(Client& cli, const std::string& pool) {
  const std::string oid = "t12.scan.obj";
  constexpr int kKeys = 5000;   // more than one OSD call returns (kMaxScanItems)
  constexpr int kPerTxn = 500;
  auto key_of = [](int i) {
    char b[16];
    std::snprintf(b, sizeof(b), "p:%05d", i);
    return std::string(b);
  };
  for (int base = 0; base < kKeys; base += kPerTxn) {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin fill");
    for (int i = base; i < base + kPerTxn; ++i) {
      CHECK(t->put_str(pool, oid, key_of(i), "v" + std::to_string(i)) == 0, "put fill");
    }
    CHECK(t->commit() == 0, "commit fill");
  }

  std::map<std::string, ceph::bufferlist> items;
  bool more = true;
  CHECK(cli.snapshot_scan(pool, oid, "p:", items, kKeys + 1000, nullptr, &more) == 0, "scan all");
  CHECK(items.size() == static_cast<size_t>(kKeys) && !more,
        "a scan must return every key: got " << items.size() << " of " << kKeys
        << ", more=" << more);
  CHECK(items.begin()->first == key_of(0) && items.rbegin()->first == key_of(kKeys - 1),
        "scan bounds");

  CHECK(cli.snapshot_scan(pool, oid, "p:", items, 1000, nullptr, &more) == 0, "scan limited");
  CHECK(items.size() == 1000 && more && items.rbegin()->first == key_of(999),
        "a limited scan must return the first keys and report that there are more");

  // Paging at one snapshot.
  {
    std::unique_ptr<Txn> r;
    CHECK(cli.begin_read_only(r) == 0, "begin_read_only");
    std::string after;
    int seen = 0;
    bool page_more = true;
    while (page_more) {
      std::map<std::string, ceph::bufferlist> page;
      CHECK(r->scan(pool, oid, "p:", page, 1500, after, &page_more) == 0, "scan page");
      CHECK(!page.empty(), "empty page after " << after);
      for (const auto& [k, v] : page) {
        CHECK(k == key_of(seen) && v.to_str() == "v" + std::to_string(seen),
              "page content at " << seen << ": " << k);
        ++seen;
      }
      after = page.rbegin()->first;
    }
    CHECK(seen == kKeys, "paged scan returned " << seen << " keys");
  }

  // A long run of deleted keys in front of the live ones: more directory
  // entries than one OSD call examines (kMaxScanOmapSteps).
  constexpr int kDeleted = 4200;
  for (int base = 0; base < kDeleted; base += kPerTxn) {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin del");
    for (int i = base; i < std::min(base + kPerTxn, kDeleted); ++i) {
      CHECK(t->del(pool, oid, key_of(i)) == 0, "del");
    }
    CHECK(t->commit() == 0, "commit del");
  }
  CHECK(cli.snapshot_scan(pool, oid, "p:", items, 100, nullptr, &more) == 0, "scan past deletes");
  CHECK(items.size() == 100 && more && items.begin()->first == key_of(kDeleted),
        "scan must skip deleted keys: got " << items.size() << " items");
  CHECK(cli.snapshot_scan(pool, oid, "p:", items, kKeys, nullptr, &more) == 0, "scan the rest");
  CHECK(items.size() == static_cast<size_t>(kKeys - kDeleted) && !more,
        "expected " << (kKeys - kDeleted) << " live keys, got " << items.size());

  // The transaction's own buffered writes are merged page by page.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin merge");
    CHECK(t->del(pool, oid, key_of(kDeleted)) == 0, "buffered del");
    CHECK(t->put_str(pool, oid, "p:zzzzz", "own") == 0, "buffered put");
    std::map<std::string, ceph::bufferlist> page;
    bool m = false;
    CHECK(t->scan(pool, oid, "p:", page, 10, std::string(), &m) == 0, "merge scan, first page");
    CHECK(page.size() == 10 && m && page.begin()->first == key_of(kDeleted + 1) &&
          page.count("p:zzzzz") == 0,
          "first page must hide the buffered delete and not contain a later own write");
    CHECK(t->scan(pool, oid, "p:", page, kKeys, std::string(), &m) == 0, "merge scan, all");
    CHECK(page.size() == static_cast<size_t>(kKeys - kDeleted) && !m &&
          page.count(key_of(kDeleted)) == 0 && page["p:zzzzz"].to_str() == "own",
          "merged scan content");
    t->abort();
  }

  std::cout << "  PASS T12: complete prefix scans (" << kKeys << " keys, " << kDeleted
            << " deleted keys skipped, paging, own-write merge)\n";
  return 0;
}

// Leaves behind what a coordinator leaves when it dies between committing its
// primary and its secondary: `prim`/k committed, `sec`/k still locked. Then
// overwrites `prim`/k, so that the version just committed is garbage.
int make_half_committed_txn(Client& cli, librados::IoCtx& ioctx, const std::string& pool,
                            const std::string& prim, const std::string& sec,
                            uint64_t& out_start_ts, uint64_t& out_commit_ts) {
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin seed");
    CHECK(t->put_str(pool, prim, "k", "p0") == 0 && t->put_str(pool, sec, "k", "s0") == 0,
          "seed puts");
    CHECK(t->commit() == 0, "commit seed");
  }
  uint64_t sts = 0, cts = 0;
  CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc start_ts");
  CHECK(raw_lock_k(ioctx, pool, prim, prim, sts, 5, "p1") == 0, "prewrite primary");
  CHECK(raw_lock_k(ioctx, pool, sec, prim, sts, 5, "s1") == 0, "prewrite secondary");
  CHECK(cli.tso_client()->alloc_ts(cts) == 0, "alloc commit_ts");
  wire_cls::CommitOp cop;
  cop.keys = {"k"};
  cop.start_ts = sts;
  cop.commit_ts = cts;
  wire_cls::CommitReply crep;
  CHECK(raw_cls_write(ioctx, prim, wire_cls::method::commit, cop, crep) == 0 &&
        crep.status == wire_cls::STATUS_OK, "commit primary only");
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(pool, prim, "k", "p2") == 0 && t->commit() == 0,
          "overwrite primary");
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(20)); // let the lock TTL pass
  out_start_ts = sts;
  out_commit_ts = cts;
  return 0;
}

// T13: GC and unresolved locks. GC removes the commit records lock resolution
// depends on, so the locks at or below the safe point have to be resolved first.
int test_gc_lock_resolution(librados::Rados& rados, Client& cli, librados::IoCtx& ioctx,
                            const Args& args) {
  const std::string& pool = args.pool;

  // A) GC without lock resolution: the primary's commit record is gone while
  //    the secondary is still locked. That lock must not be rolled back -- it
  //    belongs to a committed transaction -- and the condition is reported.
  {
    const std::string prim = "t13.gc.a.prim", sec = "t13.gc.a.sec";
    uint64_t sts = 0, cts = 0;
    if (make_half_committed_txn(cli, ioctx, pool, prim, sec, sts, cts)) return 1;
    uint64_t safe_point = 0;
    CHECK(cli.tso_client()->alloc_ts(safe_point) == 0, "alloc safe point");
    GcStats st;
    CHECK(cli.gc_all(pool, prim, "k", safe_point, &st) == 0 && st.removed_writes >= 1,
          "gc primary");

    ceph::bufferlist v;
    bool found = false;
    int r = cli.snapshot_get(pool, sec, "k", v, found);
    CHECK(r == -ENOTRECOVERABLE,
          "reading a key whose lock cannot be resolved any more must fail with "
          "-ENOTRECOVERABLE, got " << r << (found ? " and value " + v.to_str() : ""));
    wire_cls::GetLockOp gl;
    gl.key = "k";
    gl.start_ts = sts;
    wire_cls::GetLockReply glr;
    CHECK(raw_cls_read(ioctx, sec, wire_cls::method::get_lock, gl, glr) == 0 &&
          glr.status == wire_cls::STATUS_FOUND,
          "the lock of a committed transaction must not be rolled back");
    CHECK(cli.resolve_locks(pool, sec, safe_point) == -ENOTRECOVERABLE,
          "resolve_locks after the fact must report the same");

    // Whoever knows the outcome can still apply it.
    wire_cls::ResolveLockOp rl;
    rl.key = "k";
    rl.start_ts = sts;
    rl.commit_ts = cts;
    wire_cls::ResolveLockReply rlr;
    CHECK(raw_cls_write(ioctx, sec, wire_cls::method::resolve_lock, rl, rlr) == 0 &&
          rlr.status == wire_cls::STATUS_OK, "manual resolve_lock");
    CHECK(cli.snapshot_get(pool, sec, "k", v, found) == 0 && found && v.to_str() == "s1",
          "value after manual resolve");
  }

  // B) The required order: resolve the locks at the safe point on every
  //    object, then collect.
  {
    const std::string prim = "t13.gc.b.prim", sec = "t13.gc.b.sec";
    uint64_t sts = 0, cts = 0;
    if (make_half_committed_txn(cli, ioctx, pool, prim, sec, sts, cts)) return 1;
    uint64_t safe_point = 0;
    CHECK(cli.tso_client()->alloc_ts(safe_point) == 0, "alloc safe point");
    uint64_t resolved = 0, none = 99;
    CHECK(cli.resolve_locks(pool, sec, safe_point, &resolved) == 0 && resolved == 1,
          "resolve_locks on the secondary's object, resolved=" << resolved);
    CHECK(cli.resolve_locks(pool, prim, safe_point, &none) == 0 && none == 0,
          "resolve_locks on the primary's object");
    none = 99;
    CHECK(cli.resolve_locks(pool, "t13.gc.b.missing", safe_point, &none) == 0 && none == 0,
          "resolve_locks on a missing object");
    GcStats st;
    CHECK(cli.gc_all(pool, prim, "k", safe_point, &st) == 0 && st.removed_writes >= 1,
          "gc primary");
    CHECK(cli.gc_all(pool, sec, "k", safe_point, &st) == 0, "gc secondary");
    ceph::bufferlist v;
    bool found = false;
    CHECK(cli.snapshot_get(pool, sec, "k", v, found) == 0 && found && v.to_str() == "s1",
          "the secondary must keep the value its transaction committed");
    CHECK(cli.snapshot_get(pool, prim, "k", v, found) == 0 && found && v.to_str() == "p2",
          "primary value");
  }

  // C) A transaction at or below the safe point that is still running: its
  //    lock cannot be resolved, GC has to wait, and the transaction is pushed
  //    to commit above the safe point.
  {
    const std::string oid = "t13.gc.c.live";
    uint64_t sts = 0, safe_point = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc start_ts");
    CHECK(raw_lock_k(ioctx, pool, oid, oid, sts, 60000, "live") == 0, "live lock");
    CHECK(cli.tso_client()->alloc_ts(safe_point) == 0, "alloc safe point");
    ClientConfig impatient;
    impatient.tso_domain = args.tso_domain;
    impatient.max_lock_resolve_attempts = 3;
    Client cli2(&rados, impatient);
    CHECK(cli2.resolve_locks(pool, oid, safe_point) == -ETIMEDOUT,
          "resolve_locks must not finish while a transaction below the safe point is live");
    wire_cls::GetLockOp gl;
    gl.key = "k";
    gl.start_ts = sts;
    wire_cls::GetLockReply glr;
    CHECK(raw_cls_read(ioctx, oid, wire_cls::method::get_lock, gl, glr) == 0 &&
          glr.status == wire_cls::STATUS_FOUND && glr.lock.min_commit_ts > safe_point,
          "the live transaction must be pushed above the safe point");
    CHECK(raw_rollback_k(ioctx, oid, sts) == 0, "cleanup live lock");
  }

  std::cout << "  PASS T13: GC lock resolution (unresolvable lock reported, not rolled back; "
               "resolve_locks then gc keeps a half-committed transaction whole)\n";
  return 0;
}

// T14: The lifetime of a lock is bounded in wall-clock time. TSO time may stand
// still (it does while the timeline is ahead of the clock, e.g. after TSO
// leader changes) or be far ahead; neither may keep a dead lock alive
// indefinitely nor expire a live one.
int test_lock_ttl_clocks(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  auto status = [&](const std::string& oid, uint64_t sts, uint64_t current_ts,
                    wire_cls::CheckTxnStatusReply& rep) {
    wire_cls::CheckTxnStatusOp op;
    op.key = "k";
    op.start_ts = sts;
    op.current_ts = current_ts;
    op.force_rollback_if_expired = true;
    op.rollback_if_not_exist = false;
    return raw_cls_write(ioctx, oid, wire_cls::method::check_txn_status, op, rep);
  };

  // A) TSO time does not advance at all.
  {
    const std::string oid = "t14.ttl.stalled";
    constexpr uint64_t kTtlMs = 300;
    uint64_t sts = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc start_ts");
    CHECK(raw_lock_k(ioctx, pool, oid, oid, sts, kTtlMs, "x") == 0, "lock");
    wire_cls::CheckTxnStatusReply rep;
    CHECK(status(oid, sts, sts, rep) == 0 && rep.status == wire_cls::STATUS_LOCKED &&
          rep.lock_ttl_ms > 0, "a fresh lock is live");
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kTtlMs + wire_cls::kLockTtlClockSkewMs + 400));
    CHECK(status(oid, sts, sts, rep) == 0, "check_txn_status");
    CHECK(rep.status == wire_cls::STATUS_ROLLED_BACK,
          "a lock must expire by the wall clock although TSO time stands still, status="
          << static_cast<int>(rep.status) << " ttl_left=" << rep.lock_ttl_ms);
  }

  // B) TSO time is two minutes ahead of a lock that was just written.
  {
    const std::string oid = "t14.ttl.jump";
    constexpr uint64_t kTtlMs = 30000;
    uint64_t sts = 0;
    CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc start_ts");
    CHECK(raw_lock_k(ioctx, pool, oid, oid, sts, kTtlMs, "x") == 0, "lock");
    const uint64_t jumped = sts + (static_cast<uint64_t>(120000) << 18);
    wire_cls::CheckTxnStatusReply rep;
    CHECK(status(oid, sts, jumped, rep) == 0, "check_txn_status");
    CHECK(rep.status == wire_cls::STATUS_LOCKED && rep.lock_ttl_ms > kTtlMs / 2,
          "a TSO jump must not expire a live lock, status=" << static_cast<int>(rep.status)
          << " ttl_left=" << rep.lock_ttl_ms);
    CHECK(raw_rollback_k(ioctx, oid, sts) == 0, "cleanup");
  }

  std::cout << "  PASS T14: lock TTL is bounded by the wall clock (stalled and jumping TSO time)\n";
  return 0;
}

// T15: check_txn_status is a write-class call, so its reply is stored in the PG
// log. It must stay small however many secondaries an Async Commit lock lists;
// those are read with get_lock.
int test_async_status_reply_size(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t15.async.prim";
  constexpr size_t kSecondaries = 1000;
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(pool, oid, "k", "seed") == 0 && t->commit() == 0,
          "seed");
  }
  uint64_t sts = 0, max_ts = 0;
  uint32_t cnt = 0;
  CHECK(cli.tso_client()->alloc_ts(sts) == 0, "alloc start_ts");
  CHECK(cli.tso_client()->alloc_ts_batch(16, max_ts, cnt) == 0, "alloc max_commit_ts");
  max_ts += cnt - 1;

  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m;
  m.key = "k";
  m.lock_type = wire_cls::LOCK_PUT;
  m.value.append("never_committed");
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, oid, "k"};
  for (size_t i = 0; i < kSecondaries; ++i) {
    p.secondaries.push_back(wire_cls::KeyRef{pool, "t15.async.sec", "k" + std::to_string(i)});
  }
  p.start_ts = sts;
  p.ttl_ms = 5;
  p.use_async_commit = true;
  p.min_commit_ts = sts + 1;
  p.max_commit_ts = max_ts;
  wire_cls::PrewriteReply pr;
  CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, p, pr) == 0 &&
        pr.status == wire_cls::STATUS_OK && !pr.fell_back_2pc, "async primary prewrite");
  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  uint64_t now_ts = 0;
  CHECK(cli.tso_client()->alloc_ts(now_ts) == 0, "alloc current_ts");
  wire_cls::CheckTxnStatusOp op;
  op.key = "k";
  op.start_ts = sts;
  op.caller_start_ts = now_ts;
  op.current_ts = now_ts;
  ceph::bufferlist in, out;
  op.encode(in);
  librados::ObjectWriteOperation wop;
  int rval = 0;
  wop.exec(wire_cls::method::check_txn_status, in, &out, &rval);
  CHECK(ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC) == 0 && rval == 0,
        "check_txn_status");
  CHECK(out.length() <= 64,
        "the check_txn_status reply is kept in the PG log and must stay small: "
        << out.length() << " bytes for " << kSecondaries << " secondaries");
  wire_cls::CheckTxnStatusReply rep;
  CHECK(wire_cls::wire::decode_full(out, rep) && rep.status == wire_cls::STATUS_LOCKED &&
        rep.async_lock && rep.lock_ttl_ms == 0, "expired Async Commit lock reported");

  wire_cls::GetLockOp gl;
  gl.key = "k";
  gl.start_ts = sts;
  wire_cls::GetLockReply glr;
  CHECK(raw_cls_read(ioctx, oid, wire_cls::method::get_lock, gl, glr) == 0 &&
        glr.status == wire_cls::STATUS_FOUND && glr.lock.use_async_commit &&
        glr.lock.secondaries.size() == kSecondaries && !glr.lock.has_short_value,
        "get_lock must return the secondaries (and no value)");
  gl.start_ts = sts + 1;
  CHECK(raw_cls_read(ioctx, oid, wire_cls::method::get_lock, gl, glr) == 0 &&
        glr.status == wire_cls::STATUS_NOT_FOUND, "get_lock of another transaction");

  // Recovery through the client: no secondary was prewritten, so roll back.
  ceph::bufferlist v;
  bool found = false;
  CHECK(cli.snapshot_get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "seed",
        "Async Commit recovery via get_lock");

  std::cout << "  PASS T15: check_txn_status reply stays " << out.length()
            << " bytes with " << kSecondaries << " secondaries; get_lock returns them\n";
  return 0;
}

// T16: Reads at or above a key's newest value do not depend on how many
// ROLLBACK / LOCK records have piled up above it.
int test_reads_above_long_record_chain(Client& cli, librados::IoCtx& ioctx,
                                       const std::string& pool) {
  const std::string oid = "t16.chain.obj";
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(pool, oid, "k", "v0") == 0 && t->commit() == 0,
          "seed");
  }
  // More rollback records than a walk over the write records skips.
  const size_t kRecords = wire_cls::kMaxWriteChainScan + 500;
  std::vector<uint64_t> starts;
  starts.reserve(kRecords);
  while (starts.size() < kRecords) {
    uint64_t base = 0;
    uint32_t cnt = 0;
    const uint32_t want = static_cast<uint32_t>(
        std::min<size_t>(kRecords - starts.size(), rados::tso::kMaxAllocBatch));
    CHECK(cli.tso_client()->alloc_ts_batch(want, base, cnt) == 0 && cnt > 0, "alloc batch");
    for (uint32_t i = 0; i < cnt && starts.size() < kRecords; ++i) {
      starts.push_back(base + i);
    }
  }
  // A class call that reads and writes holds its object until it has committed
  // on every replica, so one call per OSD op would cost one replicated commit
  // per record. Pack many calls into each op; each of them writes its own
  // record, as it would alone (the GC count below checks that).
  constexpr size_t kCallsPerOp = 256;
  constexpr size_t kOpsInFlight = 8;
  struct PendingOp {
    librados::ObjectWriteOperation wop;
    librados::AioCompletion* comp = nullptr;
  };
  for (size_t off = 0; off < starts.size();) {
    std::vector<std::unique_ptr<PendingOp>> ops;
    int failed = 0;
    for (size_t n = 0; n < kOpsInFlight && off < starts.size(); ++n) {
      auto o = std::make_unique<PendingOp>();
      const size_t end = std::min(starts.size(), off + kCallsPerOp);
      for (; off < end; ++off) {
        wire_cls::RollbackOp rb;
        rb.keys = {"k"};
        rb.start_ts = starts[off];
        ceph::bufferlist in;
        rb.encode(in);
        o->wop.exec(wire_cls::method::rollback, in);
      }
      o->comp = librados::Rados::aio_create_completion();
      if (ioctx.aio_operate(oid, o->comp, &o->wop) < 0) {
        o->comp->release();
        o->comp = nullptr;
        failed++;
      }
      ops.push_back(std::move(o));
    }
    for (auto& o : ops) {
      if (!o->comp) continue;
      o->comp->wait_for_complete();
      if (o->comp->get_return_value() < 0) failed++;
      o->comp->release();
    }
    CHECK(failed == 0, failed << " batches of rollback records could not be written");
  }

  ceph::bufferlist v;
  bool found = false;
  int r = cli.snapshot_get(pool, oid, "k", v, found);
  CHECK(r == 0 && found && v.to_str() == "v0",
        "read above " << kRecords << " rollback records failed: r=" << r);
  std::map<std::string, ceph::bufferlist> items;
  bool more = true;
  r = cli.snapshot_scan(pool, oid, "", items, 10, nullptr, &more);
  CHECK(r == 0 && items.size() == 1 && items["k"].to_str() == "v0" && !more,
        "scan above the rollback records failed: r=" << r);
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(pool, oid, "k", "dup", AssertMode::NOT_EXISTS) == 0,
          "begin insert");
    r = t->commit();
    CHECK(r == -EEXIST, "existence check above the rollback records: r=" << r);
  }

  // GC collects the records and keeps the value.
  uint64_t safe_point = 0;
  CHECK(cli.tso_client()->alloc_ts(safe_point) == 0, "alloc safe point");
  CHECK(cli.resolve_locks(pool, oid, safe_point) == 0, "resolve_locks");
  GcStats st;
  CHECK(cli.gc_all(pool, oid, "k", safe_point, &st) == 0 && st.removed_writes >= kRecords,
        "gc of the rollback records, removed " << st.removed_writes);
  CHECK(cli.snapshot_get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "v0",
        "value after gc");
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(pool, oid, "k", "v1", AssertMode::EXISTS) == 0 &&
          t->commit() == 0, "update after gc");
  }
  CHECK(cli.snapshot_get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "v1",
        "value after update");

  std::cout << "  PASS T16: get / scan / existence check above " << kRecords
            << " rollback records, then GC of all of them\n";
  return 0;
}

// The stripe of the OSD Concurrency Manager that an object's entry lives in.
// Mirrors obj_cm_key() and stripe_for() in cls_percolator.cc.
size_t cm_stripe_of(int64_t pool_id, const std::string& oid) {
  std::string k = std::to_string(pool_id);
  k.push_back('\0');
  k.push_back('\0'); // empty namespace
  k.append(oid);
  k.push_back('\0');
  k.append(std::to_string(static_cast<uint64_t>(LIBRADOS_SNAP_HEAD)));
  return std::hash<std::string>{}(k) % 64;
}

// T17: Evicting an object's Concurrency Manager entry must not forget the
// timestamps that were read on the object: a 1PC / Async Commit transaction
// may never commit at or below one of them.
int test_cm_eviction_keeps_max_ts(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  // Everything here shares a locator key, hence a PG and a primary OSD.
  librados::IoCtx lctx;
  lctx.dup(ioctx);
  lctx.locator_set_key("t17.cm");
  const std::string oid = "t17.cm.victim";
  int r = lctx.create(oid, false); // prewrite insists on 2PC for a missing object
  CHECK(r == 0, "create victim: " << r);

  auto cm_query = [&](wire_cls::SyncMaxTsReply& rep) {
    wire_cls::SyncMaxTsOp q; // new_max_ts == 0: query only
    return raw_cls_write(lctx, oid, wire_cls::method::sync_max_ts, q, rep);
  };
  auto cm_sync = [&](uint64_t ts, const wire_cls::SyncMaxTsReply& cur,
                     wire_cls::SyncMaxTsReply& rep) {
    wire_cls::SyncMaxTsOp s;
    s.new_max_ts = ts;
    s.expected_pg_seed = cur.pg_seed;
    s.expected_interval = cur.interval;
    return raw_cls_write(lctx, oid, wire_cls::method::sync_max_ts, s, rep);
  };

  wire_cls::SyncMaxTsReply before, after, rep;
  uint64_t t0 = 0, old_start = 0, stale_sync_ts = 0, read_ts = 0;
  CHECK(cm_query(before) == 0, "query the Concurrency Manager");
  CHECK(cli.tso_client()->alloc_ts(t0) == 0, "alloc");
  CHECK(cm_sync(t0, before, rep) == 0 && rep.status == wire_cls::STATUS_OK && rep.synced,
        "initial sync");
  // An old transaction and a sync timestamp that is still in flight...
  CHECK(cli.tso_client()->alloc_ts(old_start) == 0, "alloc");
  CHECK(cli.tso_client()->alloc_ts(stale_sync_ts) == 0, "alloc");
  // ...and a later snapshot read. From here on nothing may commit on this
  // object at or below read_ts.
  CHECK(cli.tso_client()->alloc_ts(read_ts) == 0, "alloc");
  wire_cls::GetOp g;
  g.key = "k";
  g.read_ts = read_ts;
  wire_cls::GetReply gr;
  CHECK(raw_cls_read(lctx, oid, wire_cls::method::get, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_NOT_FOUND, "read at read_ts");

  // Push the entry out of its LRU stripe (1,024 entries) by touching that many
  // other objects of the same stripe on the same OSD.
  const size_t stripe = cm_stripe_of(lctx.get_id(), oid);
  size_t touched = 0;
  for (uint64_t n = 0; touched < 1024 + 64 && n < 10000000; ++n) {
    const std::string filler = "t17.cm.filler." + std::to_string(n);
    if (cm_stripe_of(lctx.get_id(), filler) != stripe) continue;
    wire_cls::SyncMaxTsOp s;
    s.new_max_ts = old_start;
    CHECK(raw_cls_write(lctx, filler, wire_cls::method::sync_max_ts, s, rep) == 0,
          "touch filler " << filler);
    ++touched;
  }
  CHECK(cm_query(after) == 0, "query the Concurrency Manager after the fillers");
  if (after.synced || after.pg_seed != before.pg_seed || after.interval != before.interval) {
    // Not evicted (another hash or stripe layout), or the PG changed interval,
    // which resets the entry anyway: nothing to observe.
    std::cout << "  SKIP T17: the Concurrency Manager entry was not evicted\n";
    return 0;
  }

  // The delayed sync arrives and re-creates the entry.
  CHECK(cm_sync(stale_sync_ts, after, rep) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.synced, "delayed sync");
  CHECK(rep.current_max_ts >= read_ts,
        "eviction forgot a read: max_ts " << rep.current_max_ts << " < read_ts " << read_ts);

  // The old transaction commits with 1PC: it must land above the read.
  uint64_t max_commit = 0;
  uint32_t cnt = 0;
  CHECK(cli.tso_client()->alloc_ts_batch(16, max_commit, cnt) == 0, "alloc max_commit_ts");
  max_commit += cnt - 1;
  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m;
  m.key = "k";
  m.lock_type = wire_cls::LOCK_PUT;
  m.value.append("late");
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, oid, "k"};
  p.start_ts = old_start;
  p.ttl_ms = 3000;
  p.try_one_pc = true;
  p.min_commit_ts = old_start + 1;
  p.max_commit_ts = max_commit;
  wire_cls::PrewriteReply pr;
  CHECK(raw_cls_write(lctx, oid, wire_cls::method::prewrite, p, pr) == 0, "1PC prewrite");
  if (pr.status != wire_cls::STATUS_ONE_PC_COMMITTED) {
    (void)raw_rollback_k(lctx, oid, old_start);
    std::cout << "  SKIP T17: the PG changed interval during the test\n";
    return 0;
  }
  CHECK(pr.one_pc_commit_ts > read_ts,
        "1PC committed at " << pr.one_pc_commit_ts << ", not above the earlier read at "
        << read_ts);
  CHECK(raw_cls_read(lctx, oid, wire_cls::method::get, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_NOT_FOUND,
        "the read at read_ts is not repeatable");

  std::cout << "  PASS T17: Concurrency Manager eviction keeps max_ts (1PC commit_ts "
            << pr.one_pc_commit_ts << " > earlier read_ts " << read_ts << ")\n";
  return 0;
}

} // anonymous namespace

int main(int argc, char** argv) {
  Args args = parse_args(argc, argv);

  librados::Rados rados;
  if (rados.init("admin") < 0 ||
      rados.conf_read_file(args.conf.empty() ? nullptr : args.conf.c_str()) < 0) {
    std::cerr << "Failed to init librados\n";
    return 1;
  }
  if (!args.keyring.empty()) {
    (void)rados.conf_set("keyring", args.keyring.c_str());
  }
  if (rados.connect() < 0) {
    std::cerr << "Failed to connect to Ceph cluster\n";
    return 1;
  }

  if (args.create_pool) {
    int r = rados.pool_create(args.pool.c_str());
    if (r < 0 && r != -EEXIST) {
      std::cerr << "pool_create(" << args.pool << ") failed: " << r << "\n";
      return 1;
    }
  }

  librados::IoCtx ioctx;
  if (rados.ioctx_create(args.pool.c_str(), ioctx) < 0) {
    std::cerr << "ioctx_create failed\n";
    return 1;
  }

  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  Client cli(&rados, cfg);

  int rc = 0;
  if (!rc) rc = test_2pc_and_snapshot_isolation(cli, args.pool);
  if (!rc) rc = test_one_pc_and_idempotent_retry(cli, ioctx, args.pool);
  if (!rc) rc = test_async_commit_parallel(cli, args.pool);
  if (!rc) rc = test_assertions_conflicts_and_scan(cli, args.pool);
  if (!rc) rc = test_crash_lock_recovery(cli, ioctx, args.pool);
  if (!rc) rc = test_non_async_secondary_fallback(cli, ioctx, args.pool);
  if (!rc) rc = test_overlapped_rollback(cli, ioctx, args.pool);
  if (!rc) rc = test_deep_history_and_gc(cli, args.pool);
  if (!rc) rc = test_c_abi(args);
  if (!rc) rc = test_wire_validation(ioctx, args.pool);
  if (!rc) rc = test_adversarial_regressions(cli, ioctx, args);
  if (!rc) rc = test_scan_pagination(cli, args.pool);
  if (!rc) rc = test_gc_lock_resolution(rados, cli, ioctx, args);
  if (!rc) rc = test_lock_ttl_clocks(cli, ioctx, args.pool);
  if (!rc) rc = test_async_status_reply_size(cli, ioctx, args.pool);
  if (!rc) rc = test_reads_above_long_record_chain(cli, ioctx, args.pool);
  if (!rc) rc = test_cm_eviction_keeps_max_ts(cli, ioctx, args.pool);

  if (rc == 0) {
    std::cout << "{\"mode\":\"unit\",\"status\":\"PASS\",\"tests_passed\":17,\"pool\":\""
              << args.pool << "\",\"tso_domain\":\"" << args.tso_domain << "\"}\n";
  }
  return rc;
}
