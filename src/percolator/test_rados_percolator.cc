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
#include <set>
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
  std::set<int> only;  // --only 18,22: run just these cases (T22 runs T22-T25, T26 T26-T27)
  // --bench-counter add|put --writers N --seconds S: counter throughput only.
  std::string bench;
  // --bench-log append|put|append2pc|put2pc --writers N --seconds S.
  std::string bench_log;
  int bench_writers = 16;
  int bench_seconds = 20;
  int bench_readers = 0;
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
    else if (k == "--bench-counter") a.bench = next();
    else if (k == "--bench-log") a.bench_log = next();
    else if (k == "--writers") a.bench_writers = std::atoi(next().c_str());
    else if (k == "--seconds") a.bench_seconds = std::atoi(next().c_str());
    else if (k == "--readers") a.bench_readers = std::atoi(next().c_str());
    else if (k == "--only") {
      std::istringstream is(next());
      std::string n;
      while (std::getline(is, n, ',')) a.only.insert(std::atoi(n.c_str()));
    }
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

// ---- MVCC GC timing ----
//
// cls_percolator refuses reads and prewrites older than
// osd_percolator_max_txn_age, and GC at a safe point younger than that plus
// osd_percolator_gc_safety_margin. The test cluster must set both to a few
// seconds at the global scope (the defaults, an hour and five minutes, would
// make every GC case here wait that long).
librados::Rados* g_rados = nullptr;

uint64_t wall_ms_now() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

uint64_t conf_ms(const char* name) {
  std::string v;
  if (!g_rados || g_rados->conf_get(name, v) < 0) return 0;
  return std::strtoull(v.c_str(), nullptr, 10) * 1000ULL;
}

uint64_t max_txn_age_ms() { return conf_ms("osd_percolator_max_txn_age"); }
uint64_t gc_margin_ms() { return conf_ms("osd_percolator_gc_safety_margin"); }

void sleep_until_wall_ms(uint64_t t) {
  for (uint64_t now = wall_ms_now(); now < t; now = wall_ms_now()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(std::min<uint64_t>(t - now, 500)));
  }
}

// Until a transaction or snapshot at `ts` is too old to read or prewrite.
void wait_too_old(uint64_t ts) {
  sleep_until_wall_ms((ts >> 18) + max_txn_age_ms() + 1500);
}

// Until the OSDs accept `safe_point` for GC.
void wait_collectable(uint64_t safe_point) {
  sleep_until_wall_ms((safe_point >> 18) + max_txn_age_ms() + gc_margin_ms() + 1500);
}

// Until Client::gc_run(), choosing the safe point itself (1 s clock slack),
// picks one at or above `ts`.
void wait_auto_safe_point_above(uint64_t ts) {
  sleep_until_wall_ms((ts >> 18) + max_txn_age_ms() + gc_margin_ms() + 2500);
}

// `ceph tell osd.* config set name value`
int set_osd_conf(const std::string& name, const std::string& value) {
  ceph::bufferlist inbl, outbl;
  std::string outs;
  int r = g_rados->mon_command(R"({"prefix":"osd ls","format":"json"})", std::move(inbl), &outbl, &outs);
  if (r < 0) return r;
  std::string ids = outbl.to_str();
  for (char& c : ids) {
    if (c < '0' || c > '9') c = ' ';
  }
  std::istringstream is(ids);
  int id = 0, n = 0;
  while (is >> id) {
    ceph::bufferlist in2, out2;
    std::string outs2;
    r = g_rados->osd_command(id, R"({"prefix":"config set","var":")" + name +
                                     R"(","val":[")" + value + R"("]})",
                             std::move(in2), &out2, &outs2);
    if (r < 0) return r;
    ++n;
  }
  return n > 0 ? 0 : -ENOENT;
}

int omap_keys(librados::IoCtx& io, const std::string& oid, std::set<std::string>& out) {
  out.clear();
  std::string after;
  for (;;) {
    std::set<std::string> page;
    bool more = false;
    int rval = 0;
    librados::ObjectReadOperation op;
    op.omap_get_keys2(after, 1000, &page, &more, &rval);
    int r = io.operate(oid, &op, nullptr);
    if (r < 0) return r;
    if (rval < 0) return rval;
    for (auto& k : page) {
      after = k;
      out.insert(k);
    }
    if (!more || page.empty()) return 0;
  }
}

size_t count_prefix(const std::set<std::string>& keys, const std::string& pfx) {
  size_t n = 0;
  for (const auto& k : keys) n += (k.rfind(pfx, 0) == 0);
  return n;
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
  wait_collectable(del_ts);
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

  // Atomic add through the C ABI: two transactions on one counter.
  for (int64_t want : {5, 12}) {
    rados_percolator_txn_t at = nullptr;
    CHECK(::rados_percolator_txn_begin(pcli, nullptr, &at) == 0, "c add begin");
    int64_t early = 0;
    CHECK(::rados_percolator_txn_add(at, args.pool.c_str(), "t9.c.o1", "ctr",
                                     want == 5 ? 5 : 7) == 0, "c add");
    CHECK(::rados_percolator_txn_add_result(at, args.pool.c_str(), "t9.c.o1", "ctr", &early) ==
          -ENOTCONN, "c add_result before commit");
    CHECK(::rados_percolator_txn_add_result(at, args.pool.c_str(), "t9.c.o1", "ctr", nullptr) ==
          -EINVAL, "c add_result null out");
    CHECK(::rados_percolator_txn_commit(at) == 0, "c add commit");
    int64_t got = 0;
    CHECK(::rados_percolator_txn_add_result(at, args.pool.c_str(), "t9.c.o1", "ctr", &got) == 0 &&
          got == want, "c add_result " << got << " want " << want);
    ::rados_percolator_txn_destroy(at);
  }
  // Sequence log through the C ABI.
  {
    rados_percolator_txn_t at = nullptr;
    CHECK(::rados_percolator_txn_begin(pcli, nullptr, &at) == 0, "c append begin");
    CHECK(::rados_percolator_txn_append(at, args.pool.c_str(), "t9.c.log", "seq", "e/", "trim",
                                        "a", 1) == 0 &&
          ::rados_percolator_txn_append(at, args.pool.c_str(), "t9.c.log", "seq", "e/", "trim",
                                        "bb", 2) == 0, "c append");
    CHECK(::rados_percolator_txn_commit(at) == 0, "c append commit");
    uint64_t first = 0;
    uint32_t count = 0;
    CHECK(::rados_percolator_txn_append_result(at, args.pool.c_str(), "t9.c.log", "seq", &first,
                                               &count) == 0 && first == 1 && count == 2,
          "c append_result " << first << "/" << count);
    ::rados_percolator_txn_destroy(at);
    CHECK(::rados_percolator_txn_begin(pcli, nullptr, &at) == 0, "c list begin");
    char** vals = nullptr;
    size_t* lens = nullptr;
    size_t n = 0;
    uint64_t f2 = 0, last = 0, trimmed = 0;
    int more = 1;
    CHECK(::rados_percolator_txn_log_list(at, args.pool.c_str(), "t9.c.log", "seq", 0, 10, &vals,
                                          &lens, &n, &f2, &last, &trimmed, &more) == 0 &&
          n == 2 && f2 == 1 && last == 2 && trimmed == 0 && more == 0 && lens[1] == 2 &&
          std::memcmp(vals[1], "bb", 2) == 0, "c log_list");
    ::rados_percolator_log_list_free(vals, lens, n);
    CHECK(::rados_percolator_txn_log_trim(at, args.pool.c_str(), "t9.c.log", "seq", 3) == -ERANGE,
          "c log_trim past last");
    CHECK(::rados_percolator_txn_log_trim(at, args.pool.c_str(), "t9.c.log", "seq", 1) == 0 &&
          ::rados_percolator_txn_commit(at) == 0, "c log_trim");
    ::rados_percolator_txn_destroy(at);
  }
  // Vector add through the C ABI.
  for (int round = 1; round <= 2; ++round) {
    rados_percolator_txn_t at = nullptr;
    CHECK(::rados_percolator_txn_begin(pcli, nullptr, &at) == 0, "c add_vec begin");
    const int64_t d[4] = {1, 2, 3, -4};
    CHECK(::rados_percolator_txn_add_vec(at, args.pool.c_str(), "t9.c.o1", "vec", d, 4) == 0,
          "c add_vec");
    CHECK(::rados_percolator_txn_add_vec(at, args.pool.c_str(), "t9.c.o1", "vec2", d, 0) ==
          -EINVAL, "c add_vec n=0");
    CHECK(::rados_percolator_txn_commit(at) == 0, "c add_vec commit");
    int64_t out[4] = {};
    size_t n = 0;
    CHECK(::rados_percolator_txn_add_result_vec(at, args.pool.c_str(), "t9.c.o1", "vec", out, 2,
                                                &n) == -ERANGE && n == 4, "c add_result_vec cap");
    CHECK(::rados_percolator_txn_add_result_vec(at, args.pool.c_str(), "t9.c.o1", "vec", out, 4,
                                                &n) == 0 && n == 4 && out[0] == round &&
          out[3] == -4 * round, "c add_result_vec " << out[0] << "," << out[3]);
    ::rados_percolator_txn_destroy(at);
  }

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

  // gc_run: a safe point as recent as rts is refused, and nothing is done.
  const char* c_pools[] = {args.pool.c_str()};
  rados_percolator_gc_run_report_t c_rep{};
  CHECK(::rados_percolator_gc_run(pcli, c_pools, 1, rts, 0, &c_rep) == -ERANGE &&
        c_rep.struct_size == sizeof(c_rep) && c_rep.requested_safe_point == rts &&
        !c_rep.pass2_ran, "c gc_run with a too recent safe point");
  CHECK(::rados_percolator_gc_run(pcli, c_pools, 0, 0, 1, &c_rep) == -EINVAL,
        "c gc_run without pools");

  // Destroy C Percolator client and verify caller's rados_t handle is STILL LIVE!
  ::rados_percolator_client_destroy(pcli);
  rados_ioctx_t io = nullptr;
  CHECK(::rados_ioctx_create(cluster, args.pool.c_str(), &io) == 0,
        "caller rados_t must stay alive after rados_percolator_client_destroy!");
  ::rados_ioctx_destroy(io);
  ::rados_shutdown(cluster);

  std::cout << "  PASS T9: C ABI (client/txn/add/snapshot_get/resolve_locks/stats/destroy "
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
    wait_collectable(safe_point);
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
    wait_collectable(safe_point);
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
  wait_collectable(safe_point);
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


int put_one(Client& cli, const std::string& pool, const std::string& oid,
            const std::string& key, const std::string& val, TxnStats* st = nullptr) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->put_str(pool, oid, key, val);
  if (r == 0) r = t->commit();
  if (st) *st = t->stats();
  return r;
}

int del_one(Client& cli, const std::string& pool, const std::string& oid,
            const std::string& key) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->del(pool, oid, key);
  return r == 0 ? t->commit() : r;
}

bool has_lock(librados::IoCtx& io, const std::string& oid, const std::string& key,
              uint64_t start_ts) {
  wire_cls::GetLockOp gl;
  gl.key = key;
  gl.start_ts = start_ts;
  wire_cls::GetLockReply glr;
  int r = raw_cls_read(io, oid, wire_cls::method::get_lock, gl, glr);
  return r == 0 && glr.status == wire_cls::STATUS_FOUND;
}

// Sets osd_percolator_debug_removal_horizon on the OSDs and in this client,
// and puts everything back (also the client's osd_percolator_max_txn_age,
// which the tests below raise around their reads).
struct HorizonGuard {
  librados::Rados& rados;
  std::string horizon, age;
  explicit HorizonGuard(librados::Rados& r) : rados(r) {
    (void)rados.conf_get("osd_percolator_debug_removal_horizon", horizon);
    (void)rados.conf_get("osd_percolator_max_txn_age", age);
  }
  int set(const std::string& h) {
    int r = set_osd_conf("osd_percolator_debug_removal_horizon", h);
    if (r < 0) return r;
    return rados.conf_set("osd_percolator_debug_removal_horizon", h.c_str());
  }
  // The client's own age limit, larger than the OSDs' (the motivating case: an
  // option named osd_* set for the OSDs only).
  int client_age(const std::string& a) {
    return rados.conf_set("osd_percolator_max_txn_age", a.c_str());
  }
  ~HorizonGuard() {
    (void)rados.conf_set("osd_percolator_max_txn_age", age.c_str());
    (void)set_osd_conf("osd_percolator_debug_removal_horizon", horizon);
    (void)rados.conf_set("osd_percolator_debug_removal_horizon", horizon.c_str());
  }
};

// T18: A read whose snapshot is older than osd_percolator_max_txn_age is
// refused by the OSD (GC may have collected what it would see), not answered.
int test_read_older_than_age_limit(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t18.age";
  CHECK(put_one(cli, pool, oid, "k", "v1") == 0, "put v1");
  std::unique_ptr<Txn> r_old;
  CHECK(cli.begin_read_only(r_old) == 0, "begin_read_only");
  CHECK(put_one(cli, pool, oid, "k", "v2") == 0, "put v2");
  ceph::bufferlist v;
  bool found = false;
  CHECK(r_old->get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "v1",
        "a young snapshot reads normally");

  wait_too_old(r_old->start_ts());
  int r = r_old->get(pool, oid, "k", v, found);
  CHECK(r == -ESTALE, "get below the age limit must be refused with -ESTALE, got " << r
        << (r == 0 ? " value '" + v.to_str() + "'" : std::string()));
  std::map<std::string, ceph::bufferlist> items;
  r = r_old->scan(pool, oid, "", items);
  CHECK(r == -ESTALE, "scan below the age limit must be refused with -ESTALE, got " << r);
  wire_cls::GetOp g;
  g.key = "k";
  g.read_ts = r_old->start_ts();
  wire_cls::GetReply gr;
  CHECK(raw_cls_read(ioctx, oid, wire_cls::method::get, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_TXN_TOO_OLD && gr.value.length() == 0,
        "the OSD answers STATUS_TXN_TOO_OLD, status " << int(gr.status));
  CHECK(cli.snapshot_get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "v2",
        "a fresh snapshot reads normally");
  std::cout << "  PASS T18: a read older than osd_percolator_max_txn_age is refused (-ESTALE)\n";
  return 0;
}

// T19: The per-object GC safe point. With the age limit raised at runtime
// after a GC, the object itself still refuses reads below its safe point and
// prewrites at or below it; a refused secondary prewrite ends the
// transaction with outcome UNKNOWN and leaves no lock behind.
int test_gc_stamp_after_raising_age_limit(Client& cli, librados::IoCtx& ioctx,
                                          const std::string& pool) {
  const std::string stamped = "t19.stamped", plain = "t19.plain";
  CHECK(put_one(cli, pool, stamped, "k", "v1") == 0, "put v1");
  std::unique_ptr<Txn> r_old, t_old;
  CHECK(cli.begin_read_only(r_old) == 0, "begin_read_only");
  CHECK(cli.begin(t_old) == 0, "begin old transaction");
  // Primary: the "t19.plain" object (first in key order), never collected.
  CHECK(t_old->put_str(pool, plain, "k", "old") == 0 &&
        t_old->put_str(pool, stamped, "k", "old") == 0, "buffer old writes");
  CHECK(put_one(cli, pool, stamped, "k", "v2") == 0, "put v2");
  uint64_t sp = 0;
  CHECK(cli.tso_client()->alloc_ts(sp) == 0, "alloc safe point");
  wait_collectable(sp);
  GcStats st;
  CHECK(cli.gc_all(pool, stamped, "k", sp, &st) == 0 && st.removed_writes >= 1, "gc");

  const std::string limit = std::to_string(max_txn_age_ms() / 1000);
  // The highest value the option allows (86400 s).
  CHECK(set_osd_conf("osd_percolator_max_txn_age", "86400") == 0, "raise the age limit");
  struct Restore {
    std::string v;
    ~Restore() { (void)set_osd_conf("osd_percolator_max_txn_age", v); }
  } restore{limit};

  wire_cls::GetOp g;
  g.key = "k";
  g.read_ts = r_old->start_ts();
  wire_cls::GetReply gr;
  CHECK(raw_cls_read(ioctx, stamped, wire_cls::method::get, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_BELOW_GC_SAFE_POINT,
        "read below the safe point: status " << int(gr.status) << " value '"
        << gr.value.to_str() << "'");
  ceph::bufferlist v;
  bool found = false;
  int r = r_old->get(pool, stamped, "k", v, found);
  CHECK(r == -ESTALE, "Txn::get below the safe point: " << r);
  std::map<std::string, ceph::bufferlist> items;
  r = r_old->scan(pool, stamped, "", items);
  CHECK(r == -ESTALE, "Txn::scan below the safe point: " << r);
  g.read_ts = sp;
  CHECK(raw_cls_read(ioctx, stamped, wire_cls::method::get, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_FOUND && gr.value.to_str() == "v2",
        "a read at the safe point itself is answered");

  // Prewrite at the safe point itself is refused.
  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m;
  m.key = "k2";
  m.lock_type = wire_cls::LOCK_PUT;
  m.value.append("x");
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, stamped, "k2"};
  p.start_ts = sp;
  wire_cls::PrewriteReply pr;
  CHECK(raw_cls_write(ioctx, stamped, wire_cls::method::prewrite, p, pr) == 0 &&
        pr.status == wire_cls::STATUS_BELOW_GC_SAFE_POINT,
        "prewrite at the safe point: status " << int(pr.status));

  // The old transaction: its primary prewrite succeeds (the limit is raised),
  // the secondary on the collected object is refused at or below its safe
  // point, where GC may have collected the transaction's own records: the
  // outcome is UNKNOWN (not ABORTED), even though rolling back the primary
  // finds nothing committed.
  r = t_old->commit();
  CHECK(r == -ESTALE && t_old->stats().outcome == TxnOutcome::UNKNOWN,
        "old transaction: r=" << r << " outcome=" << int(t_old->stats().outcome));
  CHECK(!has_lock(ioctx, plain, "k", t_old->start_ts()) &&
        !has_lock(ioctx, stamped, "k", t_old->start_ts()),
        "the refused transaction left a lock behind");
  CHECK(cli.snapshot_get(pool, plain, "k", v, found) == 0 && !found,
        "the refused transaction's primary value is visible");
  CHECK(cli.snapshot_get(pool, stamped, "k", v, found) == 0 && found && v.to_str() == "v2",
        "value after the refused transaction");
  std::cout << "  PASS T19: the object's GC safe point refuses old reads and prewrites "
               "after the age limit was raised\n";
  return 0;
}

// T20: A transaction older than the age limit cannot prewrite: commit fails
// with -ESTALE, the outcome is ABORTED, and no lock is left behind (2PC /
// Async Commit and 1PC). Client::run() retries it with a fresh timestamp.
int test_old_txn_cannot_prewrite(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  // The compiled removal horizon (24 h): with the short debug horizon of the
  // test cluster every too-old prewrite would be BELOW_GC_SAFE_POINT (UNKNOWN).
  HorizonGuard guard(*g_rados);
  CHECK(guard.set("0") == 0, "compiled removal horizon");
  std::unique_ptr<Txn> multi, single;
  CHECK(cli.begin(multi) == 0 && cli.begin(single) == 0, "begin");
  CHECK(multi->put_str(pool, "t20.a", "k", "a") == 0 &&
        multi->put_str(pool, "t20.b", "k", "b") == 0 &&
        single->put_str(pool, "t20.c", "k", "c") == 0, "buffer writes");
  wait_too_old(std::max(multi->start_ts(), single->start_ts()));
  int r = multi->commit();
  CHECK(r == -ESTALE && multi->stats().outcome == TxnOutcome::ABORTED,
        "multi-object: r=" << r << " outcome=" << int(multi->stats().outcome));
  r = single->commit();
  CHECK(r == -ESTALE && single->stats().outcome == TxnOutcome::ABORTED,
        "single-object: r=" << r << " outcome=" << int(single->stats().outcome));
  for (const char* o : {"t20.a", "t20.b", "t20.c"}) {
    CHECK(!has_lock(ioctx, o, "k", multi->start_ts()) &&
          !has_lock(ioctx, o, "k", single->start_ts()), "lock left on " << o);
    ceph::bufferlist v;
    bool found = true;
    CHECK(cli.snapshot_get(pool, o, "k", v, found) == 0 && !found, "value on " << o);
  }
  int attempts = 0;
  r = cli.run([&](Txn& t) {
    if (attempts++ == 0) return -ESTALE;
    return t.put_str(pool, "t20.c", "k", "c2");
  });
  CHECK(r == 0 && attempts == 2, "run() retries -ESTALE: r=" << r << " attempts=" << attempts);
  std::cout << "  PASS T20: a transaction older than the age limit cannot prewrite "
               "(-ESTALE, ABORTED, no lock left)\n";
  return 0;
}

// T21: GC at a safe point that is too recent is refused by the OSD and
// changes nothing (per-key gc, gc_object, the GC lock scan and gc_run).
int test_gc_too_recent_refused(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string oid = "t21.recent";
  CHECK(put_one(cli, pool, oid, "k", "v1") == 0, "put v1");
  std::unique_ptr<Txn> r_old;
  CHECK(cli.begin_read_only(r_old) == 0, "begin_read_only");
  CHECK(put_one(cli, pool, oid, "k", "v2") == 0, "put v2");
  uint64_t sp = 0;
  CHECK(cli.tso_client()->alloc_ts(sp) == 0, "alloc safe point");
  GcStats st;
  int r = cli.gc(pool, oid, "k", sp, &st);
  CHECK(r == -ERANGE, "gc: " << r);
  r = cli.gc_all(pool, oid, "k", sp, &st);
  CHECK(r == -ERANGE, "gc_all: " << r);
  wire_cls::GcObjectOp go;
  go.safe_point = sp;
  wire_cls::GcObjectReply gor;
  CHECK(raw_cls_write(ioctx, oid, wire_cls::method::gc_object, go, gor) == 0 &&
        gor.status == wire_cls::STATUS_SAFE_POINT_TOO_RECENT, "gc_object: " << int(gor.status));
  wire_cls::ScanLocksOp sl;
  sl.max_start_ts = sp;
  sl.check_safe_point = true;
  wire_cls::ScanLocksReply slr;
  r = raw_cls_read(ioctx, oid, wire_cls::method::scan_locks, sl, slr);
  CHECK(r == -ERANGE, "scan_locks with check_safe_point: " << r);
  GcRunOptions o;
  o.pools = {pool};
  o.safe_point = sp;
  GcRunReport rep;
  r = cli.gc_run(o, &rep);
  // Refused on the client's clock before anything is listed (the OSDs would
  // refuse it again on each object).
  bool osd_refused = false;
  for (const auto& n : rep.notes) {
    if (n.find("the OSD refuses") != std::string::npos) osd_refused = true;
  }
  CHECK(r == -ERANGE && !rep.pass2_ran && !osd_refused,
        "gc_run: " << r << (osd_refused ? ", refused by an OSD, not by the client" : ""));

  std::set<std::string> keys;
  CHECK(omap_keys(ioctx, oid, keys) == 0, "omap keys");
  CHECK(keys.count("G:safe_point") == 0 && count_prefix(keys, "W:") == 2,
        "nothing may change: " << count_prefix(keys, "W:") << " write records, stamp "
        << keys.count("G:safe_point"));
  ceph::bufferlist v;
  bool found = false;
  CHECK(r_old->get(pool, oid, "k", v, found) == 0 && found && v.to_str() == "v1",
        "the old version is still readable");
  std::cout << "  PASS T21: GC at a too recent safe point is refused and removes nothing\n";
  return 0;
}

// T22-T25: Client::gc_run() over two pools.
int test_gc_run(librados::Rados& rados, Client& cli, const Args& args) {
  const std::string p1 = args.pool + ".gc1", p2 = args.pool + ".gc2";
  for (const auto& p : {p1, p2}) {
    int r = rados.pool_create(p.c_str());
    CHECK(r == 0 || r == -EEXIST, "pool_create " << p << ": " << r);
  }
  librados::IoCtx io1, io2;
  CHECK(rados.ioctx_create(p1.c_str(), io1) == 0 && rados.ioctx_create(p2.c_str(), io2) == 0,
        "ioctx");

  const std::string A = "obj.versions", D = "obj.emptied", E = "obj.snapshot";
  const std::string P = "obj.crash.prim", S = "obj.crash.sec", N = "plain.object";
  const std::string F = "obj.foreign", R1 = "obj.recreate.raw", R2 = "obj.recreate.txn";
  const std::string L = "obj.live";

  // Superseded versions, also of a long key (the replies of GC's write ops
  // must stay within osd_max_write_op_reply_len, whatever the keys).
  const std::string long_key(300, 'L');
  for (const char* v : {"1", "2", "3"}) {
    CHECK(put_one(cli, p1, A, "x", v) == 0 && put_one(cli, p1, A, long_key, v) == 0, "put A");
  }
  // An object whose keys are all deleted.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put_str(p1, D, "k1", "a") == 0 &&
          t->put_str(p1, D, "k2", "b") == 0 && t->commit() == 0, "put D");
    CHECK(cli.begin(t) == 0 && t->del(p1, D, "k1") == 0 && t->del(p1, D, "k2") == 0 &&
          t->commit() == 0, "delete D");
  }
  // A snapshot that still sees a key of an object GC will remove.
  CHECK(put_one(cli, p1, E, "k", "e1") == 0, "put E");
  std::unique_ptr<Txn> r_e;
  CHECK(cli.begin_read_only(r_e) == 0, "snapshot of E");
  CHECK(del_one(cli, p1, E, "k") == 0, "delete E");
  // A crashed transaction across the pools: primary committed, secondary locked.
  uint64_t c_sts = 0, c_cts = 0;
  {
    CHECK(cli.tso_client()->alloc_ts(c_sts) == 0, "alloc crash start_ts");
    CHECK(raw_lock_k(io1, p1, P, P, c_sts, 5, "p1") == 0, "prewrite crash primary");
    wire_cls::PrewriteOp p;
    wire_cls::PrewriteMutation m;
    m.key = "k";
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("s1");
    p.mutations = {m};
    p.primary = wire_cls::KeyRef{p1, P, "k"};
    p.start_ts = c_sts;
    p.ttl_ms = 5;
    wire_cls::PrewriteReply pr;
    CHECK(raw_cls_write(io2, S, wire_cls::method::prewrite, p, pr) == 0 &&
          pr.status == wire_cls::STATUS_OK, "prewrite crash secondary");
    CHECK(cli.tso_client()->alloc_ts(c_cts) == 0, "alloc crash commit_ts");
    wire_cls::CommitOp cop;
    cop.keys = {"k"};
    cop.start_ts = c_sts;
    cop.commit_ts = c_cts;
    wire_cls::CommitReply crep;
    CHECK(raw_cls_write(io1, P, wire_cls::method::commit, cop, crep) == 0 &&
          crep.status == wire_cls::STATUS_OK, "commit crash primary only");
  }
  // Not a Percolator object.
  {
    ceph::bufferlist bl;
    bl.append("hello");
    CHECK(io1.write_full(N, bl) == 0, "write plain object");
    std::map<std::string, ceph::bufferlist> kv;
    kv["K:not-ours"].append("x");
    CHECK(io1.omap_set(N, kv) == 0, "omap of plain object");
  }
  // A Percolator object with an application's own data in it.
  CHECK(put_one(cli, p2, F, "k", "f") == 0 && del_one(cli, p2, F, "k") == 0, "F");
  {
    ceph::bufferlist bl;
    bl.append("appdata");
    CHECK(io2.write_full(F, bl) == 0, "write F data");
  }
  // Objects to be removed and recreated; their Concurrency Manager entries
  // are synced (the second write is 1PC).
  for (const auto& o : {R1, R2}) {
    TxnStats st;
    CHECK(put_one(cli, p2, o, "k", "r0") == 0, "create " << o);
    CHECK(put_one(cli, p2, o, "k", "r1", &st) == 0 && st.used_one_pc,
          "second write of " << o << " must be 1PC");
    CHECK(del_one(cli, p2, o, "k") == 0, "delete " << o);
  }
  // Last: a live, long-TTL lock of a transaction that is still running.
  uint64_t l_sts = 0;
  CHECK(cli.tso_client()->alloc_ts(l_sts) == 0, "alloc live start_ts");
  CHECK(raw_lock_k(io2, p2, L, L, l_sts, 600000, "live") == 0, "live lock");

  wait_auto_safe_point_above(l_sts);

  // ---- T24: a dry run changes nothing ----
  const std::vector<std::pair<librados::IoCtx*, std::string>> all = {
      {&io1, A}, {&io1, D}, {&io1, E}, {&io1, P}, {&io2, S}, {&io1, N},
      {&io2, F}, {&io2, R1}, {&io2, R2}, {&io2, L}};
  std::vector<std::set<std::string>> before(all.size());
  for (size_t i = 0; i < all.size(); ++i) {
    CHECK(omap_keys(*all[i].first, all[i].second, before[i]) == 0, "keys of " << all[i].second);
  }
  GcRunOptions o;
  o.pools = {p1, p2};
  o.dry_run = true;
  GcRunReport dry;
  int r = cli.gc_run(o, &dry);
  CHECK(r == 0 && dry.dry_run && dry.pass1_complete && dry.pass2_ran &&
        dry.locks_found >= 2 && dry.locks_resolved == 0 && dry.versions_removed > 0,
        "dry run: r=" << r << " locks " << dry.locks_found << "/" << dry.locks_resolved
        << " versions " << dry.versions_removed);
  for (size_t i = 0; i < all.size(); ++i) {
    std::set<std::string> now;
    CHECK(omap_keys(*all[i].first, all[i].second, now) == 0 && now == before[i],
          "the dry run changed " << all[i].second);
  }
  CHECK(has_lock(io2, S, "k", c_sts), "the dry run resolved a lock");
  std::cout << "  PASS T24: gc_run dry run changes nothing (" << dry.versions_removed
            << " versions would be removed)\n";

  // ---- T22: the real run ----
  GcRunReport rep;
  o.dry_run = false;
  r = cli.gc_run(o, &rep);
  std::ostringstream notes;
  for (const auto& n : rep.notes) notes << "\n    note: " << n;
  CHECK(r == 0 && rep.pass1_complete && rep.pass2_ran, "gc_run: r=" << r << notes.str());
  CHECK(rep.requested_safe_point >= l_sts && rep.effective_safe_point == l_sts - 1,
        "the effective safe point must lie just below the live lock: requested "
        << rep.requested_safe_point << " effective " << rep.effective_safe_point
        << " live " << l_sts << notes.str());
  CHECK(rep.locks_unresolved == 1 && rep.locks_resolved >= 1,
        "locks " << rep.locks_resolved << " resolved, " << rep.locks_unresolved
        << " unresolved" << notes.str());
  CHECK(rep.objects_not_percolator == 1 && rep.objects_kept_foreign == 1 &&
        rep.objects_removed >= 4 && rep.objects_failed == 0,
        "objects: not percolator " << rep.objects_not_percolator << ", foreign "
        << rep.objects_kept_foreign << ", removed " << rep.objects_removed << ", failed "
        << rep.objects_failed << notes.str());

  std::set<std::string> keys;
  CHECK(omap_keys(io1, A, keys) == 0 && count_prefix(keys, "W:") == 2 &&
        keys.count("G:safe_point") == 1, "A keeps one version per key and is stamped");
  ceph::bufferlist v;
  bool found = false;
  CHECK(cli.snapshot_get(p1, A, "x", v, found) == 0 && found && v.to_str() == "3", "A value");
  uint64_t size = 0;
  time_t mtime = 0;
  for (const auto& [io, o2] : std::vector<std::pair<librados::IoCtx*, std::string>>{
           {&io1, D}, {&io1, E}, {&io2, R1}, {&io2, R2}}) {
    CHECK(io->stat(o2, &size, &mtime) == -ENOENT, "emptied object " << o2 << " must be gone");
  }
  CHECK(cli.snapshot_get(p2, S, "k", v, found) == 0 && found && v.to_str() == "s1",
        "the crashed transaction's secondary is rolled forward");
  CHECK(cli.snapshot_get(p1, P, "k", v, found) == 0 && found && v.to_str() == "p1",
        "the crashed transaction's primary");
  CHECK(omap_keys(io1, N, keys) == 0 && keys.size() == 1 && keys.count("K:not-ours") == 1,
        "the plain object must be untouched (no stamp)");
  ceph::bufferlist data;
  CHECK(io1.read(N, data, 0, 0) == 5 && data.to_str() == "hello", "plain object data");
  CHECK(omap_keys(io2, F, keys) == 0 && count_prefix(keys, "K:") == 0 &&
        count_prefix(keys, "W:") == 0 && keys.count("G:safe_point") == 1,
        "the object with foreign content is collected");
  data.clear();
  CHECK(io2.read(F, data, 0, 0) == 7 && data.to_str() == "appdata",
        "the object with foreign content keeps it");
  // gc_run checks with a read before it asks for a removal; the OSD must
  // refuse on its own too (other content can arrive in between).
  {
    wire_cls::RemoveIfEmptyOp rop;
    wire_cls::RemoveIfEmptyReply rr;
    CHECK(raw_cls_write(io2, F, wire_cls::method::remove_if_empty, rop, rr) == 0 &&
          rr.status == wire_cls::STATUS_FOREIGN_CONTENT,
          "remove_if_empty on the object with foreign content: status " << int(rr.status));
    CHECK(io2.stat(F, &size, &mtime) == 0, "the object with foreign content must stay");
    rr = wire_cls::RemoveIfEmptyReply{};
    CHECK(raw_cls_write(io1, N, wire_cls::method::remove_if_empty, rop, rr) == 0 &&
          rr.status == wire_cls::STATUS_NOT_PERCOLATOR,
          "remove_if_empty on the plain object: status " << int(rr.status));
    CHECK(io1.stat(N, &size, &mtime) == 0, "the plain object must stay");
  }
  // The live transaction still commits, and nothing is unrecoverable.
  CHECK(has_lock(io2, L, "k", l_sts), "the live lock is still there");
  uint64_t l_cts = 0;
  CHECK(cli.tso_client()->alloc_ts(l_cts) == 0, "alloc live commit_ts");
  wire_cls::CommitOp cop;
  cop.keys = {"k"};
  cop.start_ts = l_sts;
  cop.commit_ts = l_cts;
  wire_cls::CommitReply crep;
  CHECK(raw_cls_write(io2, L, wire_cls::method::commit, cop, crep) == 0 &&
        crep.status == wire_cls::STATUS_OK, "the live transaction commits after GC");
  CHECK(cli.snapshot_get(p2, L, "k", v, found) == 0 && found && v.to_str() == "live",
        "the live transaction's value");
  std::cout << "  PASS T22: gc_run over two pools (effective safe point below the live lock, "
            << rep.locks_resolved << " lock(s) resolved, " << rep.versions_removed
            << " versions and " << rep.objects_removed << " objects removed, foreign and "
               "plain objects kept)\n";

  // ---- T23: a removed object behaves like a new one ----
  {
    CHECK(io2.create(R1, false) == 0, "recreate " << R1 << " with plain RADOS");
    TxnStats st;
    CHECK(put_one(cli, p2, R1, "k", "again", &st) == 0, "write " << R1);
    CHECK(st.fell_back_2pc && !st.used_one_pc,
          "the first write to a removed and recreated object must fall back to 2PC "
          "(used_one_pc=" << st.used_one_pc << ")");
    CHECK(put_one(cli, p2, R2, "k", "again", &st) == 0, "write " << R2);
    CHECK(st.fell_back_2pc && !st.used_one_pc, "the first write to a removed object");
  }
  std::cout << "  PASS T23: a removed object, recreated, falls back to 2PC like a new one\n";

  // ---- T25: a snapshot older than the removal is refused, not "not found" ----
  r = r_e->get(p1, E, "k", v, found);
  CHECK(r == -ESTALE, "get at a snapshot older than the removed object's delete: r=" << r
        << " found=" << found);
  std::map<std::string, ceph::bufferlist> items;
  r = r_e->scan(p1, E, "", items);
  CHECK(r == -ESTALE, "scan at a snapshot older than the removed object's delete: r=" << r
        << " items=" << items.size());
  std::cout << "  PASS T25: reads of a removed object at an old snapshot are refused "
               "(-ESTALE)\n";
  return 0;
}

// Write, snapshot, delete: returns the snapshot (which saw "k" = "v1"), and
// waits until gc_run picks a safe point above the delete.
int emptied_with_old_snapshot(Client& cli, const std::string& pool, const std::string& oid,
                              std::unique_ptr<Txn>& snap) {
  CHECK(put_one(cli, pool, oid, "k", "v1") == 0, "put " << oid);
  CHECK(cli.begin_read_only(snap) == 0, "snapshot of " << oid);
  CHECK(del_one(cli, pool, oid, "k") == 0, "delete " << oid);
  uint64_t after = 0;
  CHECK(cli.tso_client()->alloc_ts(after) == 0, "alloc ts");
  wait_auto_safe_point_above(after);
  return 0;
}

// The snapshot must be refused (-ESTALE) by get and scan, never answered
// "not found" (the key had a value at it).
int old_snapshot_refused(Txn& snap, const std::string& pool, const std::string& oid,
                         const char* what) {
  ceph::bufferlist v;
  bool found = false;
  int r = snap.get(pool, oid, "k", v, found);
  CHECK(r == -ESTALE, what << ": get at the old snapshot: r=" << r << " found=" << found
        << (r == 0 && !found ? " (a key that had a value read as never written)" : ""));
  std::map<std::string, ceph::bufferlist> items;
  r = snap.scan(pool, oid, "", items, 10);
  CHECK(r == -ESTALE, what << ": scan at the old snapshot: r=" << r << " items="
        << items.size());
  return 0;
}

// T26-T27: when GC may remove an emptied object (the removal horizon).
int test_removal_horizon(librados::Rados& rados, Client& cli, const Args& args) {
  const std::string pool = args.pool + ".gc3";
  int r = rados.pool_create(pool.c_str());
  CHECK(r == 0 || r == -EEXIST, "pool_create " << pool << ": " << r);
  librados::IoCtx io;
  CHECK(rados.ioctx_create(pool.c_str(), io) == 0, "ioctx");
  const std::string client_age = std::to_string(3600);
  HorizonGuard guard(rados);
  uint64_t size = 0;
  time_t mtime = 0;

  // ---- T26: the compiled horizon; a client whose age limit is larger than
  // the OSDs' ----
  {
    CHECK(guard.set("0") == 0, "compiled removal horizon");
    const std::string oid = "t26.emptied";
    std::unique_ptr<Txn> snap;
    if (emptied_with_old_snapshot(cli, pool, oid, snap) != 0) return 1;
    GcRunOptions o;
    o.pools = {pool};
    GcRunReport rep;
    r = cli.gc_run(o, &rep);
    CHECK(r == 0 && rep.pass2_ran, "gc_run: " << r);
    // gc_run does not even ask while the answer can only be "too recent";
    // the OSD must refuse on its own when asked.
    wire_cls::RemoveIfEmptyOp rop;
    wire_cls::RemoveIfEmptyReply rr;
    const int rr_r = raw_cls_write(io, oid, wire_cls::method::remove_if_empty, rop, rr);
    // Reads first: had the object been removed, this is where a wrong answer
    // would show.
    CHECK(guard.client_age(client_age) == 0, "client age limit");
    if (old_snapshot_refused(*snap, pool, oid, "T26") != 0) return 1;
    CHECK(guard.client_age(guard.age) == 0, "client age limit back");
    CHECK(rr_r == 0 && rr.status == wire_cls::STATUS_EMPTY_TOO_RECENT,
          "remove_if_empty inside the horizon: r=" << rr_r << " status " << int(rr.status));
    CHECK(rep.objects_removed == 0 && rep.objects_kept_recent >= 1,
          "removed " << rep.objects_removed << ", kept as too recent "
          << rep.objects_kept_recent);
    std::set<std::string> keys;
    CHECK(io.stat(oid, &size, &mtime) == 0 && omap_keys(io, oid, keys) == 0 &&
          keys.size() == 1 && keys.count("G:safe_point") == 1,
          "the emptied object stays, holding only its GC record");
    std::cout << "  PASS T26: the compiled horizon keeps an emptied object; an old "
                 "snapshot is refused even by a client with a larger age limit\n";
  }

  // ---- T27: a short horizon on both sides ----
  {
    const uint64_t horizon_s = 10;
    CHECK(guard.set(std::to_string(horizon_s)) == 0, "short removal horizon");
    const std::string oid = "t27.emptied";
    std::unique_ptr<Txn> snap;
    if (emptied_with_old_snapshot(cli, pool, oid, snap) != 0) return 1;
    GcRunOptions o;
    o.pools = {pool};
    GcRunReport rep1;
    r = cli.gc_run(o, &rep1);
    // Its versions were removed at a safe point less than 2 x 10 s old
    // (horizon plus allowance): too recent to remove the object.
    const uint64_t collected_at = rep1.effective_safe_point;
    const bool young = wall_ms_now() < (collected_at >> 18) + 2 * horizon_s * 1000;
    CHECK(r == 0 && young && rep1.objects_kept_recent >= 1 && io.stat(oid, &size, &mtime) == 0,
          "first run: r=" << r << " kept as too recent " << rep1.objects_kept_recent
          << " (collected " << (wall_ms_now() - (collected_at >> 18)) << " ms ago)");
    sleep_until_wall_ms((collected_at >> 18) + 2 * horizon_s * 1000 + 1500);
    GcRunReport rep2;
    r = cli.gc_run(o, &rep2);
    CHECK(r == 0 && rep2.objects_removed >= 1 && io.stat(oid, &size, &mtime) == -ENOENT,
          "second run: r=" << r << " removed " << rep2.objects_removed);
    // The snapshot is older than the horizon: refused, also by a client
    // whose own age limit would still admit it.
    CHECK(guard.client_age(client_age) == 0, "client age limit");
    if (old_snapshot_refused(*snap, pool, oid, "T27") != 0) return 1;
    // A snapshot younger than the horizon: the object is gone and every key
    // it had was deleted, so "not found" is the right answer.
    std::unique_ptr<Txn> fresh;
    CHECK(cli.begin_read_only(fresh) == 0, "fresh snapshot");
    ceph::bufferlist v;
    bool found = true;
    r = fresh->get(pool, oid, "k", v, found);
    CHECK(r == 0 && !found, "get at a fresh snapshot: r=" << r << " found=" << found);
    std::map<std::string, ceph::bufferlist> items;
    r = fresh->scan(pool, oid, "", items, 10);
    CHECK(r == 0 && items.empty(), "scan at a fresh snapshot: r=" << r);
    CHECK(guard.client_age(guard.age) == 0, "client age limit back");
    std::cout << "  PASS T27: with a short horizon an emptied object is removed only once "
                 "its last collection is old enough; old snapshots are refused, new ones "
                 "read not-found\n";
  }
  return 0;
}

// T28: a GC run writes nothing to an object it has nothing to collect from.
int test_gc_idle_object_not_written(librados::Rados& rados, Client& cli, const Args& args) {
  const std::string pool = args.pool + ".gc4";
  int r = rados.pool_create(pool.c_str());
  CHECK(r == 0 || r == -EEXIST, "pool_create " << pool << ": " << r);
  librados::IoCtx io;
  CHECK(rados.ioctx_create(pool.c_str(), io) == 0, "ioctx");
  const std::string idle = "t28.idle", busy = "t28.busy", wide = "t28.wide";
  CHECK(put_one(cli, pool, idle, "k", "only") == 0, "put idle");
  CHECK(put_one(cli, pool, busy, "k", "v1") == 0 && put_one(cli, pool, busy, "k", "v2") == 0,
        "put busy");
  // Garbage under every one of 7 keys: collected over pages of 2 keys.
  const int wide_keys = 7;
  for (const char* v : {"1", "2"}) {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin wide");
    for (int i = 0; i < wide_keys; ++i) {
      CHECK(t->put_str(pool, wide, "k" + std::to_string(i), v) == 0, "put wide");
    }
    CHECK(t->commit() == 0, "commit wide");
  }
  uint64_t after = 0;
  CHECK(cli.tso_client()->alloc_ts(after) == 0, "alloc ts");
  wait_auto_safe_point_above(after);

  auto version = [&](const std::string& oid, uint64_t& v) {
    uint64_t size = 0;
    time_t mtime = 0;
    int rr = io.stat(oid, &size, &mtime);
    v = io.get_last_version();
    return rr;
  };
  uint64_t idle_v0 = 0, busy_v0 = 0, idle_v1 = 0, busy_v1 = 0;
  CHECK(version(idle, idle_v0) == 0 && version(busy, busy_v0) == 0, "versions before");
  GcRunOptions o;
  o.pools = {pool};
  o.keys_per_call = 2;
  GcRunReport rep;
  r = cli.gc_run(o, &rep);
  CHECK(r == 0 && rep.pass2_ran && rep.objects_failed == 0 &&
        rep.versions_removed == 1 + wide_keys && rep.keys_examined == 2 + wide_keys,
        "gc_run: " << r << " removed " << rep.versions_removed << " examined "
        << rep.keys_examined << " failed " << rep.objects_failed);
  CHECK(version(idle, idle_v1) == 0 && version(busy, busy_v1) == 0, "versions after");
  std::set<std::string> keys;
  CHECK(idle_v1 == idle_v0 && omap_keys(io, idle, keys) == 0 && keys.count("G:safe_point") == 0,
        "the idle object must not be written: version " << idle_v0 << " -> " << idle_v1
        << ", stamp " << keys.count("G:safe_point"));
  CHECK(busy_v1 > busy_v0 && omap_keys(io, busy, keys) == 0 && keys.count("G:safe_point") == 1,
        "the collected object is written and stamped: version " << busy_v0 << " -> " << busy_v1);
  CHECK(omap_keys(io, wide, keys) == 0 && count_prefix(keys, "W:") == wide_keys,
        "every page of the wide object collected: " << count_prefix(keys, "W:")
        << " write records for " << wide_keys << " keys");
  // gc_run does not send gc_object to an idle object; the OSD must not write
  // to it either when asked.
  wire_cls::GcObjectOp go;
  go.safe_point = rep.effective_safe_point;
  wire_cls::GcObjectReply gor;
  CHECK(raw_cls_write(io, idle, wire_cls::method::gc_object, go, gor, true) == 0 &&
        gor.status == wire_cls::STATUS_OK && gor.removed_writes == 0 && !gor.stamped,
        "gc_object on the idle object: status " << int(gor.status) << " removed "
        << gor.removed_writes << " examined " << gor.keys_examined << " locked "
        << gor.locked_keys << " stamped " << gor.stamped);
  CHECK(version(idle, idle_v1) == 0 && idle_v1 == idle_v0 && omap_keys(io, idle, keys) == 0 &&
        keys.count("G:safe_point") == 0,
        "gc_object must not write to the idle object: version " << idle_v0 << " -> "
        << idle_v1 << ", stamp " << keys.count("G:safe_point"));
  ceph::bufferlist v;
  bool found = false;
  CHECK(cli.snapshot_get(pool, idle, "k", v, found) == 0 && found && v.to_str() == "only",
        "idle value");
  std::cout << "  PASS T28: a GC run writes nothing to an object with nothing to collect, "
               "and pages through an object with many keys\n";
  return 0;
}

// An object's version and all its OMAP entries.
struct ObjState {
  uint64_t version = 0;
  std::map<std::string, ceph::bufferlist> omap;
};

int obj_state(librados::IoCtx& io, const std::string& oid, ObjState& st) {
  uint64_t size = 0;
  time_t mtime = 0;
  int r = io.stat(oid, &size, &mtime);
  if (r < 0) return r;
  st.version = io.get_last_version();
  st.omap.clear();
  std::string after;
  for (;;) {
    std::map<std::string, ceph::bufferlist> page;
    bool more = false;
    int rval = 0;
    librados::ObjectReadOperation op;
    op.omap_get_vals2(after, 1000, &page, &more, &rval);
    r = io.operate(oid, &op, nullptr);
    if (r < 0) return r;
    if (rval < 0) return rval;
    for (auto& [k, v] : page) {
      after = k;
      st.omap[k] = v;
    }
    if (!more || page.empty()) return 0;
  }
}

bool same_state(const ObjState& a, const ObjState& b) {
  if (a.version != b.version || a.omap.size() != b.omap.size()) return false;
  for (auto ia = a.omap.begin(), ib = b.omap.begin(); ia != a.omap.end(); ++ia, ++ib) {
    if (ia->first != ib->first || !ia->second.contents_equal(ib->second)) return false;
  }
  return true;
}

// T29: A prewrite refused by the age rules only when the transaction left no
// trace of its own: a retry of a prewrite that took effect gets its earlier
// answer, never a write. Without a trace, at or below the object's GC safe
// point the outcome is unknown (BELOW_GC_SAFE_POINT, client UNKNOWN), above
// it a too-old transaction is a definite abort (TXN_TOO_OLD).
int test_too_old_prewrite_retry(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  // The compiled removal horizon: see T20.
  HorizonGuard guard(*g_rados);
  CHECK(guard.set("0") == 0, "compiled removal horizon");
  auto tso_ts = [&](uint64_t& ts) { return cli.tso_client()->alloc_ts(ts); };
  auto mut = [](const std::string& key, const std::string& value) {
    wire_cls::PrewriteMutation m;
    m.key = key;
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append(value);
    return m;
  };
  const uint64_t long_ttl = 600000;

  // (a) A 1PC commit.
  const std::string o_a = "t29.onepc";
  CHECK(put_one(cli, pool, o_a, "k", "a0") == 0 && put_one(cli, pool, o_a, "k", "a1") == 0,
        "warm up " << o_a);
  std::unique_ptr<Txn> ta;
  CHECK(cli.begin(ta) == 0 && ta->put_str(pool, o_a, "k", "a2") == 0 && ta->commit() == 0 &&
        ta->stats().used_one_pc, "1PC commit");
  const uint64_t a_cts = ta->stats().commit_ts;

  // (b) A 2PC lock, its coordinator gone.
  const std::string o_b = "t29.lock";
  CHECK(put_one(cli, pool, o_b, "k0", "x") == 0, "create " << o_b);
  uint64_t b_ts = 0;
  CHECK(tso_ts(b_ts) == 0, "alloc b");
  wire_cls::PrewriteOp pb;
  pb.mutations = {mut("k", "b")};
  pb.primary = wire_cls::KeyRef{pool, o_b, "k"};
  pb.start_ts = b_ts;
  pb.ttl_ms = long_ttl;
  wire_cls::PrewriteReply rb0;
  CHECK(raw_cls_write(ioctx, o_b, wire_cls::method::prewrite, pb, rb0) == 0 &&
        rb0.status == wire_cls::STATUS_OK, "lock b: status " << int(rb0.status));

  // (c) A rolled-back transaction.
  const std::string o_c = "t29.rolledback";
  CHECK(put_one(cli, pool, o_c, "k0", "x") == 0, "create " << o_c);
  uint64_t c_ts = 0;
  CHECK(tso_ts(c_ts) == 0, "alloc c");
  CHECK(raw_lock_k(ioctx, pool, o_c, o_c, c_ts, long_ttl, "c") == 0 &&
        raw_rollback_k(ioctx, o_c, c_ts) == 0 && !has_lock(ioctx, o_c, "k", c_ts),
        "lock and roll back c");

  // (d) No trace at all.
  const std::string o_d = "t29.none";
  CHECK(put_one(cli, pool, o_d, "k0", "x") == 0, "create " << o_d);
  uint64_t d_ts = 0;
  CHECK(tso_ts(d_ts) == 0, "alloc d");

  // (f) Two keys, the trace only on the second one: a commit (f1) or a lock (f2).
  const std::string o_f = "t29.multi";
  std::unique_ptr<Txn> tf;
  CHECK(cli.begin(tf) == 0 && tf->put_str(pool, o_f, "k", "f") == 0 && tf->commit() == 0,
        "commit f1");
  uint64_t f2_ts = 0;
  CHECK(tso_ts(f2_ts) == 0, "alloc f2");
  wire_cls::PrewriteOp pf2;
  pf2.mutations = {mut("m", "f2")};
  pf2.primary = wire_cls::KeyRef{pool, o_f, "m"};
  pf2.start_ts = f2_ts;
  pf2.ttl_ms = long_ttl;
  wire_cls::PrewriteReply rf2;
  CHECK(raw_cls_write(ioctx, o_f, wire_cls::method::prewrite, pf2, rf2) == 0 &&
        rf2.status == wire_cls::STATUS_OK, "lock f2: status " << int(rf2.status));

  // (f3/f4) Two keys committed together by 1PC; k1 is overwritten later and
  // GC collects the transaction's record on k1 only. (f5) The same by 2PC
  // (the first write to an object falls back to 2PC and the commit op).
  const std::string o_f3 = "t29.partial1pc", o_f4 = "t29.partial1pc.locked",
                    o_f5 = "t29.partial2pc";
  std::unique_ptr<Txn> tf3, tf4, tf5;
  for (const auto& o : {o_f3, o_f4}) {
    CHECK(put_one(cli, pool, o, "k1", "w0") == 0 && put_one(cli, pool, o, "k2", "w0") == 0,
          "warm up " << o);
  }
  CHECK(cli.begin(tf3) == 0 && tf3->put_str(pool, o_f3, "k1", "t") == 0 &&
        tf3->put_str(pool, o_f3, "k2", "t") == 0 && tf3->commit() == 0 &&
        tf3->stats().used_one_pc, "1PC commit f3");
  CHECK(cli.begin(tf4) == 0 && tf4->put_str(pool, o_f4, "k1", "t") == 0 &&
        tf4->put_str(pool, o_f4, "k2", "t") == 0 && tf4->commit() == 0 &&
        tf4->stats().used_one_pc, "1PC commit f4");
  CHECK(cli.begin(tf5) == 0 && tf5->put_str(pool, o_f5, "k1", "t") == 0 &&
        tf5->put_str(pool, o_f5, "k2", "t") == 0 && tf5->commit() == 0 &&
        !tf5->stats().used_one_pc, "2PC commit f5");
  for (const auto& o : {o_f3, o_f4, o_f5}) {
    CHECK(put_one(cli, pool, o, "k1", "newer") == 0, "overwrite k1 of " << o);
  }

  // (e) A 1PC commit whose record GC collects (a newer version follows), and
  // (g) a client transaction that starts before such a GC.
  const std::string o_e = "t29.collected", o_g = "t29.client";
  CHECK(put_one(cli, pool, o_e, "k", "e0") == 0 && put_one(cli, pool, o_e, "k", "e1") == 0,
        "warm up " << o_e);
  std::unique_ptr<Txn> te, tg;
  CHECK(cli.begin(te) == 0 && te->put_str(pool, o_e, "k", "e2") == 0 && te->commit() == 0 &&
        te->stats().used_one_pc, "1PC commit e");
  CHECK(cli.begin(tg) == 0 && tg->put_str(pool, o_g, "k", "g") == 0, "buffer g");
  CHECK(put_one(cli, pool, o_e, "k", "e3") == 0 && put_one(cli, pool, o_g, "k", "g1") == 0 &&
        put_one(cli, pool, o_g, "k", "g2") == 0, "newer versions");
  uint64_t sp = 0;
  CHECK(tso_ts(sp) == 0, "alloc safe point");
  wait_collectable(sp);
  GcStats gs;
  CHECK(cli.gc_all(pool, o_e, "k", sp, &gs) == 0 && gs.removed_writes >= 1, "gc e");
  CHECK(cli.gc_all(pool, o_g, "k", sp, &gs) == 0 && gs.removed_writes >= 1, "gc g");
  for (const auto& o : {o_f3, o_f4, o_f5}) {
    CHECK(cli.gc_all(pool, o, "k1", sp, &gs) == 0 && gs.removed_writes >= 1, "gc k1 of " << o);
  }
  // f4: a newer transaction holds k1 now.
  uint64_t f4_lock_ts = 0;
  CHECK(tso_ts(f4_lock_ts) == 0, "alloc f4 lock");
  {
    wire_cls::PrewriteOp pl;
    pl.mutations = {mut("k1", "other")};
    pl.primary = wire_cls::KeyRef{pool, o_f4, "k1"};
    pl.start_ts = f4_lock_ts;
    pl.ttl_ms = long_ttl;
    wire_cls::PrewriteReply rl;
    CHECK(raw_cls_write(ioctx, o_f4, wire_cls::method::prewrite, pl, rl) == 0 &&
          rl.status == wire_cls::STATUS_OK, "lock k1 of f4: status " << int(rl.status));
  }
  // Every transaction above is now older than the age limit.

  auto retry = [&](const std::string& oid, const wire_cls::PrewriteOp& op,
                   wire_cls::PrewriteReply& rep, int& rc, bool& unchanged) {
    ObjState before, after;
    if (obj_state(ioctx, oid, before) < 0) return false;
    rc = raw_cls_write(ioctx, oid, wire_cls::method::prewrite, op, rep);
    if (obj_state(ioctx, oid, after) < 0) return false;
    unchanged = same_state(before, after);
    return true;
  };
  wire_cls::PrewriteReply rep;
  int rc = 0;
  bool unchanged = false;

  // (a) identical 1PC prewrite -> ONE_PC_COMMITTED at the original commit_ts.
  wire_cls::PrewriteOp pa;
  pa.mutations = {mut("k", "a2")};
  pa.primary = wire_cls::KeyRef{pool, o_a, "k"};
  pa.start_ts = ta->start_ts();
  pa.try_one_pc = true;
  pa.max_commit_ts = a_cts + 10;
  CHECK(retry(o_a, pa, rep, rc, unchanged), "retry a");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
        rep.one_pc_commit_ts == a_cts && unchanged,
        "(a) 1PC retry: rc " << rc << " status " << int(rep.status) << " cts "
        << rep.one_pc_commit_ts << "/" << a_cts << " unchanged " << unchanged);

  // (b) identical prewrite onto its own lock -> OK, the lock's min_commit_ts.
  rep = {};
  CHECK(retry(o_b, pb, rep, rc, unchanged), "retry b");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.min_commit_ts == rb0.min_commit_ts && unchanged && has_lock(ioctx, o_b, "k", b_ts),
        "(b) lock retry: rc " << rc << " status " << int(rep.status) << " min_commit_ts "
        << rep.min_commit_ts << "/" << rb0.min_commit_ts << " unchanged " << unchanged);

  // (c) prewrite after its rollback -> ROLLBACK_EXISTS.
  wire_cls::PrewriteOp pc;
  pc.mutations = {mut("k", "c")};
  pc.primary = wire_cls::KeyRef{pool, o_c, "k"};
  pc.start_ts = c_ts;
  rep = {};
  CHECK(retry(o_c, pc, rep, rc, unchanged), "retry c");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_ROLLBACK_EXISTS && unchanged,
        "(c) after rollback: rc " << rc << " status " << int(rep.status)
        << " unchanged " << unchanged);

  // (d) no trace -> TXN_TOO_OLD.
  wire_cls::PrewriteOp pd;
  pd.mutations = {mut("k", "d")};
  pd.primary = wire_cls::KeyRef{pool, o_d, "k"};
  pd.start_ts = d_ts;
  rep = {};
  CHECK(retry(o_d, pd, rep, rc, unchanged), "retry d");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_TXN_TOO_OLD && unchanged,
        "(d) no trace: rc " << rc << " status " << int(rep.status) << " unchanged " << unchanged);

  // (e) the commit record collected -> BELOW_GC_SAFE_POINT (the safe point
  // decides before the age limit).
  wire_cls::PrewriteOp pe;
  pe.mutations = {mut("k", "e2")};
  pe.primary = wire_cls::KeyRef{pool, o_e, "k"};
  pe.start_ts = te->start_ts();
  pe.try_one_pc = true;
  pe.max_commit_ts = te->stats().commit_ts + 10;
  rep = {};
  CHECK(retry(o_e, pe, rep, rc, unchanged), "retry e");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_BELOW_GC_SAFE_POINT && unchanged,
        "(e) collected: rc " << rc << " status " << int(rep.status) << " unchanged " << unchanged);

  // (f1) the own commit on the second key only -> ALREADY_COMMITTED.
  wire_cls::PrewriteOp pf1;
  pf1.mutations = {mut("j", "f"), mut("k", "f")};
  pf1.primary = wire_cls::KeyRef{pool, o_f, "k"};
  pf1.start_ts = tf->start_ts();
  rep = {};
  CHECK(retry(o_f, pf1, rep, rc, unchanged), "retry f1");
  CHECK(rc == 0 && rep.status == wire_cls::STATUS_ALREADY_COMMITTED &&
        rep.min_commit_ts == tf->stats().commit_ts && unchanged,
        "(f1) commit on the second key: rc " << rc << " status " << int(rep.status)
        << " unchanged " << unchanged);
  // (f2) the own lock on the second key only -> -EINVAL (partial own locks).
  wire_cls::PrewriteOp pf2b = pf2;
  pf2b.mutations = {mut("l", "f2"), mut("m", "f2")};
  rep = {};
  CHECK(retry(o_f, pf2b, rep, rc, unchanged), "retry f2");
  CHECK(rc == -EINVAL && unchanged && has_lock(ioctx, o_f, "m", f2_ts),
        "(f2) lock on the second key: rc " << rc << " status " << int(rep.status)
        << " unchanged " << unchanged);

  // (f3/f4/f5) the record kept on k2 decides, whatever k1 shows (a newer
  // version; a newer transaction's lock).
  struct Partial {
    const char* name;
    std::string oid;
    Txn* t;
    bool one_pc;
    uint8_t want;
  };
  for (const auto& c : {Partial{"f3", o_f3, tf3.get(), true, wire_cls::STATUS_ONE_PC_COMMITTED},
                        Partial{"f4", o_f4, tf4.get(), true, wire_cls::STATUS_ONE_PC_COMMITTED},
                        Partial{"f5", o_f5, tf5.get(), false, wire_cls::STATUS_ALREADY_COMMITTED}}) {
    wire_cls::PrewriteOp pp;
    pp.mutations = {mut("k1", "t"), mut("k2", "t")};
    pp.primary = wire_cls::KeyRef{pool, c.oid, "k1"};
    pp.start_ts = c.t->start_ts();
    pp.try_one_pc = c.one_pc;
    pp.max_commit_ts = c.one_pc ? c.t->stats().commit_ts + 10 : 0;
    rep = {};
    CHECK(retry(c.oid, pp, rep, rc, unchanged), "retry " << c.name);
    CHECK(rc == 0 && rep.status == c.want && rep.one_pc_commit_ts == c.t->stats().commit_ts &&
          unchanged,
          "(" << c.name << ") record collected on k1, kept on k2: rc " << rc << " status "
          << int(rep.status) << " cts " << rep.one_pc_commit_ts << "/"
          << c.t->stats().commit_ts << " unchanged " << unchanged);
  }

  // (g) the client: its only prewrite is refused below the safe point.
  ObjState g0, g1;
  CHECK(obj_state(ioctx, o_g, g0) == 0, "state g");
  int r = tg->commit();
  CHECK(r == -ESTALE && tg->stats().outcome == TxnOutcome::UNKNOWN,
        "(g) client below the safe point: r=" << r << " outcome "
        << int(tg->stats().outcome));
  CHECK(obj_state(ioctx, o_g, g1) == 0 && same_state(g0, g1), "(g) object changed");

  // Leave no live lock behind.
  CHECK(raw_rollback_k(ioctx, o_b, b_ts) == 0, "roll back b");
  {
    wire_cls::RollbackOp rb4;
    rb4.keys = {"k1"};
    rb4.start_ts = f4_lock_ts;
    wire_cls::RollbackReply rr4;
    CHECK(raw_cls_write(ioctx, o_f4, wire_cls::method::rollback, rb4, rr4) == 0,
          "roll back the f4 lock");
  }
  wire_cls::RollbackOp rbm;
  rbm.keys = {"m"};
  rbm.start_ts = f2_ts;
  wire_cls::RollbackReply rbr;
  CHECK(raw_cls_write(ioctx, o_f, wire_cls::method::rollback, rbm, rbr) == 0, "roll back f2");
  std::cout << "  PASS T29: a too-old prewrite with a trace of its own gets its earlier "
               "answer and writes nothing; without one it is TXN_TOO_OLD above the safe "
               "point and BELOW_GC_SAFE_POINT (client: UNKNOWN) at or below it\n";
  return 0;
}

// ---- Atomic add (LOCK_ADD) ----

ceph::bufferlist i64_bl(int64_t v) { return wire_cls::encode_add_value(v); }

int put_i64(Client& cli, const std::string& pool, const std::string& oid,
            const std::string& key, int64_t v) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->put(pool, oid, key, i64_bl(v));
  return r == 0 ? t->commit() : r;
}

// Returns 0 and the counter (0 when missing), -EBADMSG when not 8 bytes.
int read_i64(Client& cli, const std::string& pool, const std::string& oid,
             const std::string& key, int64_t& out, bool* out_found = nullptr) {
  ceph::bufferlist v;
  bool found = false;
  int r = cli.snapshot_get(pool, oid, key, v, found);
  if (r < 0) return r;
  if (out_found) *out_found = found;
  out = 0;
  if (!found) return 0;
  if (v.length() != 8) return -EBADMSG;
  out = wire_cls::decode_add_value(v);
  return 0;
}

int add_one(Client& cli, const std::string& pool, const std::string& oid,
            const std::string& key, int64_t delta, int64_t* result = nullptr,
            TxnStats* st = nullptr) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->add(pool, oid, key, delta);
  if (r == 0) r = t->commit();
  if (st) *st = t->stats();
  if (r == 0 && result) r = t->add_result(pool, oid, key, *result);
  return r;
}

wire_cls::PrewriteMutation add_mut(const std::string& key, int64_t delta) {
  wire_cls::PrewriteMutation m;
  m.key = key;
  m.lock_type = wire_cls::LOCK_ADD;
  m.value = i64_bl(delta);
  return m;
}

// T30: add() on a missing, a deleted and an existing key; folding with put /
// del in the same transaction; ADD next to PUT / DELETE in neighbouring
// transactions; a base that is not 8 bytes; overflow; assertions; more ADD
// keys than fit in a prewrite reply; get / scan of a pending ADD.
int test_add_basics(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t30.add";
  int64_t v = 0, res = 0;
  bool found = false;
  CHECK(put_one(cli, pool, o, "warm", "x") == 0 && put_one(cli, pool, o, "warm", "y") == 0,
        "warm up");

  // missing -> delta
  CHECK(add_one(cli, pool, o, "missing", 7, &res) == 0 && res == 7, "add missing: " << res);
  CHECK(read_i64(cli, pool, o, "missing", v) == 0 && v == 7, "read missing: " << v);
  // existing -> base + delta, also negative
  CHECK(put_i64(cli, pool, o, "c", 100) == 0, "put c");
  CHECK(add_one(cli, pool, o, "c", -30, &res) == 0 && res == 70, "add existing: " << res);
  CHECK(read_i64(cli, pool, o, "c", v) == 0 && v == 70, "read c: " << v);
  // deleted -> delta
  CHECK(del_one(cli, pool, o, "c") == 0, "del c");
  CHECK(add_one(cli, pool, o, "c", 4, &res) == 0 && res == 4, "add deleted: " << res);
  CHECK(read_i64(cli, pool, o, "c", v) == 0 && v == 4, "read c after delete: " << v);

  // Folding in one transaction.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin fold");
    CHECK(t->add(pool, o, "f1", 2) == 0 && t->add(pool, o, "f1", 3) == 0, "add+add");
    ceph::bufferlist bl;
    CHECK(t->get(pool, o, "f1", bl, found) == -EINPROGRESS, "get of a pending ADD");
    std::map<std::string, ceph::bufferlist> items;
    CHECK(t->scan(pool, o, "f", items) == -EINPROGRESS, "scan over a pending ADD");
    CHECK(t->put(pool, o, "f2", i64_bl(10)) == 0 && t->add(pool, o, "f2", 5) == 0, "put+add");
    CHECK(t->get(pool, o, "f2", bl, found) == 0 && found && wire_cls::decode_add_value(bl) == 15,
          "get of a folded PUT");
    CHECK(t->del(pool, o, "f3") == 0 && t->add(pool, o, "f3", 6) == 0, "del+add");
    CHECK(t->add(pool, o, "f4", 9) == 0 && t->put_str(pool, o, "f4", "plain") == 0, "add+put");
    CHECK(t->add(pool, o, "f5", 9) == 0 && t->del(pool, o, "f5") == 0, "add+del");
    CHECK(t->put_str(pool, o, "f6", "abc") == 0 && t->add(pool, o, "f6", 1) == -EBADMSG,
          "add onto a non-counter PUT");
    CHECK(t->add(pool, o, "f7", INT64_MAX) == 0 && t->add(pool, o, "f7", 1) == -ERANGE,
          "folded overflow");
    CHECK(t->lock_key(pool, o, "f1") == -EINVAL, "lock_key after add");
    CHECK(t->lock_key(pool, o, "f8") == 0 && t->add(pool, o, "f8", 1) == -EINVAL,
          "add after lock_key");
    int64_t x = 0;
    CHECK(t->add_result(pool, o, "f1", x) == -ENOTCONN, "add_result before commit");
    CHECK(t->commit() == 0, "commit fold");
    CHECK(t->add_result(pool, o, "f1", x) == 0 && x == 5, "f1 result " << x);
    CHECK(t->add_result(pool, o, "f2", x) == 0 && x == 15, "f2 result " << x);
    CHECK(t->add_result(pool, o, "f3", x) == 0 && x == 6, "f3 result " << x);
    CHECK(t->add_result(pool, o, "f4", x) == -EINVAL, "f4 replaced by put");
    CHECK(t->add_result(pool, o, "f7", x) == 0 && x == INT64_MAX, "f7 result " << x);
  }
  CHECK(read_i64(cli, pool, o, "f1", v) == 0 && v == 5, "f1 " << v);
  CHECK(read_i64(cli, pool, o, "f2", v) == 0 && v == 15, "f2 " << v);
  CHECK(read_i64(cli, pool, o, "f3", v) == 0 && v == 6, "f3 " << v);
  CHECK(read_i64(cli, pool, o, "f5", v, &found) == 0 && !found, "f5 deleted");
  {
    ceph::bufferlist bl;
    CHECK(cli.snapshot_get(pool, o, "f4", bl, found) == 0 && found && bl.to_str() == "plain",
          "f4 plain");
  }

  // Neighbouring transactions: an ADD whose start_ts is below a newer PUT /
  // DELETE adds to it (no write-write conflict); a PUT below a newer ADD
  // conflicts as usual.
  {
    CHECK(put_i64(cli, pool, o, "n", 1) == 0, "put n");
    std::unique_ptr<Txn> ta;
    CHECK(cli.begin(ta) == 0 && ta->add(pool, o, "n", 10) == 0, "buffer add n");
    CHECK(put_i64(cli, pool, o, "n", 100) == 0, "newer put n");
    CHECK(ta->commit() == 0 && ta->add_result(pool, o, "n", res) == 0 && res == 110,
          "add over a newer PUT: " << res);
    std::unique_ptr<Txn> tb;
    CHECK(cli.begin(tb) == 0 && tb->add(pool, o, "n", 3) == 0, "buffer add n 2");
    CHECK(del_one(cli, pool, o, "n") == 0, "newer delete n");
    CHECK(tb->commit() == 0 && tb->add_result(pool, o, "n", res) == 0 && res == 3,
          "add over a newer DELETE: " << res);
    std::unique_ptr<Txn> tp;
    CHECK(cli.begin(tp) == 0 && tp->put(pool, o, "n", i64_bl(0)) == 0, "buffer put n");
    CHECK(add_one(cli, pool, o, "n", 1) == 0, "newer add n");
    int r = tp->commit();
    CHECK(r == -ECANCELED && tp->stats().outcome == TxnOutcome::ABORTED,
          "a PUT below a newer ADD must conflict: r=" << r);
    CHECK(read_i64(cli, pool, o, "n", v) == 0 && v == 4, "n " << v);
  }

  // A base that is not 8 bytes; overflow. Nothing written, distinct errors.
  {
    CHECK(put_one(cli, pool, o, "s", "short") == 0, "put s");
    ObjState b0, b1;
    CHECK(obj_state(ioctx, o, b0) == 0, "state");
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->add(pool, o, "s", 1) == 0, "buffer add s");
    int r = t->commit();
    CHECK(r == -EBADMSG && t->stats().outcome == TxnOutcome::ABORTED, "bad base: r=" << r);
    CHECK(put_i64(cli, pool, o, "big", INT64_MAX - 1) == 0, "put big");
    CHECK(obj_state(ioctx, o, b0) == 0, "state");
    std::unique_ptr<Txn> t2;
    CHECK(cli.begin(t2) == 0 && t2->add(pool, o, "big", 2) == 0 &&
          t2->add(pool, o, "other", 1) == 0, "buffer add big");
    r = t2->commit();
    CHECK(r == -ERANGE && t2->stats().outcome == TxnOutcome::ABORTED, "overflow: r=" << r);
    CHECK(obj_state(ioctx, o, b1) == 0 && same_state(b0, b1), "overflow wrote something");
    CHECK(add_one(cli, pool, o, "big", 1, &res) == 0 && res == INT64_MAX, "to the max: " << res);
    CHECK(add_one(cli, pool, o, "big", INT64_MIN, &res) == 0 && res == -1, "negative: " << res);
    // Raw: the class answers with its own statuses and names the key.
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    wire_cls::PrewriteOp p;
    p.mutations = {add_mut("s", 1)};
    p.primary = wire_cls::KeyRef{pool, o, "s"};
    p.start_ts = ts;
    wire_cls::PrewriteReply rep;
    CHECK(obj_state(ioctx, o, b0) == 0, "state");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ADD_BAD_BASE && rep.conflict_key == "s",
          "raw bad base: " << int(rep.status));
    p.mutations = {add_mut("big", INT64_MIN)};
    p.primary.key = "big";
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ADD_OVERFLOW && rep.conflict_key == "big",
          "raw overflow: " << int(rep.status));
    CHECK(obj_state(ioctx, o, b1) == 0 && same_state(b0, b1), "refusals wrote something");
  }

  // Assertions: an ADD mutation carrying one, or a delta that is not 8
  // bytes, is refused (-EINVAL); an assertion buffered by put() survives the fold.
  {
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    wire_cls::PrewriteOp p;
    p.mutations = {add_mut("a", 1)};
    p.mutations[0].assert_mode = wire_cls::ASSERT_EXISTS;
    p.primary = wire_cls::KeyRef{pool, o, "a"};
    p.start_ts = ts;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == -EINVAL,
          "ADD with an assertion");
    p.mutations[0].assert_mode = wire_cls::ASSERT_NONE;
    p.mutations[0].value.append("x");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == -EINVAL,
          "ADD with a 9-byte delta");
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->put(pool, o, "c", i64_bl(0), AssertMode::NOT_EXISTS) == 0 &&
          t->add(pool, o, "c", 1) == 0, "buffer put(NOT_EXISTS)+add");
    int r = t->commit();
    CHECK(r == -EEXIST, "folded assertion kept: r=" << r);
  }

  // More ADD keys than fit in a prewrite reply: add_result() reads them back.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin many");
    for (int i = 0; i < 6; ++i) {
      CHECK(t->add(pool, o, "m" + std::to_string(i), i + 1) == 0, "add m" << i);
    }
    CHECK(t->commit() == 0, "commit many");
    for (int i = 0; i < 6; ++i) {
      CHECK(t->add_result(pool, o, "m" + std::to_string(i), res) == 0 && res == i + 1,
            "m" << i << " result " << res);
    }
    CHECK(add_one(cli, pool, o, "m0", 1) == 0, "m0 again");
    wire_cls::TxnValuesOp q;
    q.start_ts = t->start_ts();
    q.keys = {"m0", "m5", "nope"};
    wire_cls::TxnValuesReply qr;
    CHECK(raw_cls_read(ioctx, o, wire_cls::method::txn_values, q, qr) == 0 &&
          qr.status.size() == 3 && qr.status[0] == wire_cls::STATUS_COMMITTED &&
          wire_cls::decode_add_value(qr.values[0]) == 1 &&
          wire_cls::decode_add_value(qr.values[1]) == 6 &&
          qr.status[2] == wire_cls::STATUS_NOT_FOUND, "txn_values");
  }

  // Three ADD results fit in a prewrite reply (osd_max_write_op_reply_len).
  {
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    wire_cls::PrewriteOp p;
    p.mutations = {add_mut("r1", 1), add_mut("r2", 2), add_mut("r3", 3)};
    p.primary = wire_cls::KeyRef{pool, o, "r1"};
    p.start_ts = ts;
    p.ttl_ms = 600000;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK && rep.add_results.size() == 3 &&
          rep.add_results[2] == 3, "three results inline: " << int(rep.status));
    ceph::bufferlist enc;
    rep.encode(enc);
    CHECK(enc.length() <= 64, "reply " << enc.length() << " bytes");
    wire_cls::RollbackOp rb;
    rb.keys = {"r1", "r2", "r3"};
    rb.start_ts = ts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0, "roll back r*");
  }
  std::cout << "  PASS T30: atomic add on missing / deleted / existing keys, folding, "
               "neighbouring PUT / DELETE, bad base, overflow, assertions, many ADD keys\n";
  return 0;
}

// T31: N threads adding to one key with 1PC (exact sum, no aborts), and to two
// objects in both orders with 2PC and with Async Commit (exact sums, no deadlock).
int test_add_concurrency(librados::Rados& rados, Client& cli, const Args& args) {
  const std::string& pool = args.pool;
  constexpr int kThreads = 16, kPer = 20;
  const std::string o = "t31.hot";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_one(cli, pool, o, "w", "y") == 0, "warm");
  {
    std::atomic<int> fails{0}, one_pc{0}, bound_retries{0};
    std::vector<std::thread> th;
    for (int i = 0; i < kThreads; ++i) {
      th.emplace_back([&]() {
        for (int j = 0; j < kPer; ++j) {
          TxnStats st;
          if (add_one(cli, pool, o, "hot", 1, nullptr, &st) != 0) fails++;
          if (st.used_one_pc) one_pc++;
          bound_retries += st.one_pc_bound_retries;
        }
      });
    }
    for (auto& t : th) t.join();
    int64_t v = 0;
    CHECK(read_i64(cli, pool, o, "hot", v) == 0, "read hot");
    CHECK(fails == 0, fails << " of " << kThreads * kPer << " 1PC adds aborted (counter " << v
          << ")");
    CHECK(v == kThreads * kPer, "1PC hot counter " << v << " want " << kThreads * kPer);
    std::cout << "    1PC: " << one_pc << "/" << kThreads * kPer << " used 1PC, "
              << bound_retries << " bound retries\n";
    CHECK(one_pc * 4 >= kThreads * kPer, "only " << one_pc << " of " << kThreads * kPer
          << " hot-key adds committed in 1PC");
  }
  for (int mode = 0; mode < 2; ++mode) {
    ClientConfig cfg;
    cfg.tso_domain = args.tso_domain;
    cfg.enable_one_pc = false;
    cfg.enable_async_commit = (mode == 1);
    Client c2(&rados, cfg);
    const std::string a = mode ? "t31.ac.a" : "t31.2pc.a", b = mode ? "t31.ac.b" : "t31.2pc.b";
    std::atomic<int> fails{0}, async_used{0};
    std::vector<std::thread> th;
    for (int i = 0; i < kThreads; ++i) {
      th.emplace_back([&, i]() {
        for (int j = 0; j < kPer / 2; ++j) {
          std::unique_ptr<Txn> t;
          if (c2.begin(t) != 0) { fails++; continue; }
          int r = (i % 2) ? (t->add(pool, b, "k", 1) | t->add(pool, a, "k", 1))
                          : (t->add(pool, a, "k", 1) | t->add(pool, b, "k", 1));
          if (r == 0) r = t->commit();
          if (r != 0) fails++;
          if (t->stats().used_async_commit) async_used++;
        }
      });
    }
    for (auto& t : th) t.join();
    int64_t va = 0, vb = 0;
    CHECK(read_i64(cli, pool, a, "k", va) == 0 && read_i64(cli, pool, b, "k", vb) == 0 &&
          va == kThreads * kPer / 2 && vb == va,
          (mode ? "Async Commit" : "2PC") << " sums " << va << "/" << vb);
    CHECK(fails == 0, fails << (mode ? " Async Commit" : " 2PC") << " adds failed");
    CHECK(mode == 0 || async_used > 0, "Async Commit never used");
  }
  std::cout << "  PASS T31: " << kThreads << " threads x " << kPer
            << " adds on one key (1PC, no aborts), two objects in both orders (2PC, Async Commit)\n";
  return 0;
}

// T32: an identical ADD prewrite re-sent after the lock, after the commit
// (also after a newer add of the key) and after the rollback gets the same
// answer -- the result the first one computed -- and changes nothing; lock
// resolution of an ADD lock needs nothing new.
int test_add_retry_and_resolution(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t32.add";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_i64(cli, pool, o, "k", 10) == 0, "warm");
  auto retry = [&](const wire_cls::PrewriteOp& p, wire_cls::PrewriteReply& rep, bool& unchanged) {
    ObjState s0, s1;
    if (obj_state(ioctx, o, s0) < 0) return -EIO;
    rep = {};
    int r = raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep);
    if (obj_state(ioctx, o, s1) < 0) return -EIO;
    unchanged = same_state(s0, s1);
    return r;
  };
  bool unchanged = false;
  wire_cls::PrewriteReply rep;
  // 2PC lock, retry, commit, retry, newer add, retry.
  uint64_t ts = 0;
  CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
  wire_cls::PrewriteOp p;
  p.mutations = {add_mut("k", 5)};
  p.primary = wire_cls::KeyRef{pool, o, "k"};
  p.start_ts = ts;
  p.ttl_ms = 600000;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && rep.add_results == std::vector<int64_t>{15},
        "lock: " << int(rep.status));
  const uint64_t lock_min = rep.min_commit_ts;
  CHECK(retry(p, rep, unchanged) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.add_results == std::vector<int64_t>{15} && rep.min_commit_ts == lock_min && unchanged,
        "retry after the lock");
  uint64_t cts = 0;
  CHECK(cli.tso_client()->alloc_ts(cts) == 0, "alloc commit");
  wire_cls::CommitOp c;
  c.keys = {"k"};
  c.start_ts = ts;
  c.commit_ts = cts;
  wire_cls::CommitReply cr;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
        cr.status == wire_cls::STATUS_OK, "commit");
  CHECK(retry(p, rep, unchanged) == 0 && rep.status == wire_cls::STATUS_ALREADY_COMMITTED &&
        rep.add_results == std::vector<int64_t>{15} && unchanged, "retry after the commit");
  int64_t res = 0;
  CHECK(add_one(cli, pool, o, "k", 1, &res) == 0 && res == 16, "newer add: " << res);
  CHECK(retry(p, rep, unchanged) == 0 && rep.status == wire_cls::STATUS_ALREADY_COMMITTED &&
        rep.add_results == std::vector<int64_t>{15} && unchanged,
        "retry after a newer add must not recompute: "
        << (rep.add_results.empty() ? -1 : rep.add_results[0]));
  // 1PC, retry after a newer add.
  uint64_t ts1 = 0;
  CHECK(cli.tso_client()->alloc_ts(ts1) == 0, "alloc 1pc");
  wire_cls::PrewriteOp p1 = p;
  p1.start_ts = ts1;
  p1.try_one_pc = true;
  p1.max_commit_ts = ts1 + (1ull << 36);
  rep = {};
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p1, rep) == 0 &&
        rep.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
        rep.add_results == std::vector<int64_t>{21}, "1PC: " << int(rep.status));
  const uint64_t one_pc_cts = rep.one_pc_commit_ts;
  CHECK(add_one(cli, pool, o, "k", 100, &res) == 0 && res == 121, "newer add 2: " << res);
  CHECK(retry(p1, rep, unchanged) == 0 && rep.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
        rep.one_pc_commit_ts == one_pc_cts && rep.add_results == std::vector<int64_t>{21} &&
        unchanged, "1PC retry");
  // Rolled back.
  uint64_t ts2 = 0;
  CHECK(cli.tso_client()->alloc_ts(ts2) == 0, "alloc rb");
  wire_cls::PrewriteOp p2 = p;
  p2.start_ts = ts2;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p2, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK, "lock 2");
  CHECK(raw_rollback_k(ioctx, o, ts2) == 0, "roll back");
  CHECK(retry(p2, rep, unchanged) == 0 && rep.status == wire_cls::STATUS_ROLLBACK_EXISTS &&
        unchanged, "retry after the rollback: " << int(rep.status));
  int64_t v = 0;
  CHECK(read_i64(cli, pool, o, "k", v) == 0 && v == 121, "k " << v);

  // Lock resolution: an ADD lock of a dead coordinator is rolled back (primary
  // not committed) or committed (primary committed) by a later add.
  const std::string pa = "t32.prim", sb = "t32.sec";
  CHECK(put_i64(cli, pool, pa, "k", 0) == 0 && put_i64(cli, pool, sb, "k", 0) == 0, "warm 2");
  for (int committed = 0; committed < 2; ++committed) {
    uint64_t t3 = 0;
    CHECK(cli.tso_client()->alloc_ts(t3) == 0, "alloc dead");
    wire_cls::PrewriteOp lp;
    lp.mutations = {add_mut("k", 1000)};
    lp.primary = wire_cls::KeyRef{pool, pa, "k"};
    lp.start_ts = t3;
    lp.ttl_ms = 500;
    CHECK(raw_cls_write(ioctx, pa, wire_cls::method::prewrite, lp, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK, "dead primary lock");
    CHECK(raw_cls_write(ioctx, sb, wire_cls::method::prewrite, lp, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK, "dead secondary lock");
    if (committed) {
      uint64_t c3 = 0;
      CHECK(cli.tso_client()->alloc_ts(c3) == 0, "alloc dead commit");
      wire_cls::CommitOp cc;
      cc.keys = {"k"};
      cc.start_ts = t3;
      cc.commit_ts = c3;
      CHECK(raw_cls_write(ioctx, pa, wire_cls::method::commit, cc, cr) == 0 &&
            cr.status == wire_cls::STATUS_OK, "commit the dead primary");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(800));
    int64_t before = 0;
    CHECK(read_i64(cli, pool, sb, "k", before) == 0, "read sec");
    CHECK(add_one(cli, pool, sb, "k", 1, &res) == 0 && res == before + 1, "add after resolve");
    const int64_t want = committed ? 1000 + 1 : 1;
    CHECK(before == (committed ? 1000 : 0), "resolved secondary " << before);
    CHECK(read_i64(cli, pool, sb, "k", v) == 0 && v == want + (committed ? 0 : 0) &&
          !has_lock(ioctx, sb, "k", t3), "sec " << v);
    CHECK(put_i64(cli, pool, sb, "k", 0) == 0 && put_i64(cli, pool, pa, "k", 0) == 0, "reset");
  }
  std::cout << "  PASS T32: ADD prewrite re-sent after lock / commit / newer add / rollback "
               "gets its first answer and writes nothing; ADD locks resolve as PUT locks\n";
  return 0;
}

// T33: the T29 too-old retry cases with an ADD key: a 1PC commit, a lock, a
// rollback, no trace, and a commit record collected by GC.
int test_add_too_old_retry(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  HorizonGuard guard(*g_rados);
  CHECK(guard.set("0") == 0, "compiled removal horizon");
  auto tso_ts = [&](uint64_t& ts) { return cli.tso_client()->alloc_ts(ts); };
  const std::string o_a = "t33.onepc", o_b = "t33.lock", o_c = "t33.rb", o_d = "t33.none",
                    o_e = "t33.collected";
  for (const auto& o : {o_a, o_b, o_c, o_d, o_e}) {
    CHECK(put_i64(cli, pool, o, "k", 1) == 0 && put_i64(cli, pool, o, "k", 2) == 0, "warm " << o);
  }
  auto op_for = [&](const std::string& oid, uint64_t ts) {
    wire_cls::PrewriteOp p;
    p.mutations = {add_mut("k", 40)};
    p.primary = wire_cls::KeyRef{pool, oid, "k"};
    p.start_ts = ts;
    p.ttl_ms = 600000;
    return p;
  };
  wire_cls::PrewriteReply rep;
  // (a) 1PC
  uint64_t ta = 0;
  CHECK(tso_ts(ta) == 0, "alloc a");
  wire_cls::PrewriteOp pa = op_for(o_a, ta);
  pa.try_one_pc = true;
  pa.max_commit_ts = ta + (1ull << 36);
  CHECK(raw_cls_write(ioctx, o_a, wire_cls::method::prewrite, pa, rep) == 0 &&
        rep.status == wire_cls::STATUS_ONE_PC_COMMITTED && rep.add_results.size() == 1 &&
        rep.add_results[0] == 42, "1PC a");
  const uint64_t a_cts = rep.one_pc_commit_ts;
  // (b) lock
  uint64_t tb = 0;
  CHECK(tso_ts(tb) == 0, "alloc b");
  wire_cls::PrewriteOp pb = op_for(o_b, tb);
  CHECK(raw_cls_write(ioctx, o_b, wire_cls::method::prewrite, pb, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK, "lock b");
  const uint64_t b_min = rep.min_commit_ts;
  // (c) rolled back
  uint64_t tc = 0;
  CHECK(tso_ts(tc) == 0, "alloc c");
  wire_cls::PrewriteOp pc = op_for(o_c, tc);
  CHECK(raw_cls_write(ioctx, o_c, wire_cls::method::prewrite, pc, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && raw_rollback_k(ioctx, o_c, tc) == 0, "rb c");
  // (d) none
  uint64_t td = 0;
  CHECK(tso_ts(td) == 0, "alloc d");
  // (e) 1PC, then a newer version, then GC collects its record.
  uint64_t te = 0;
  CHECK(tso_ts(te) == 0, "alloc e");
  wire_cls::PrewriteOp pe = op_for(o_e, te);
  pe.try_one_pc = true;
  pe.max_commit_ts = te + (1ull << 36);
  CHECK(raw_cls_write(ioctx, o_e, wire_cls::method::prewrite, pe, rep) == 0 &&
        rep.status == wire_cls::STATUS_ONE_PC_COMMITTED, "1PC e");
  CHECK(add_one(cli, pool, o_e, "k", 1) == 0 && add_one(cli, pool, o_a, "k", 1) == 0,
        "newer adds");
  uint64_t sp = 0;
  CHECK(tso_ts(sp) == 0, "alloc safe point");
  wait_collectable(sp);
  GcStats gs;
  CHECK(cli.gc_all(pool, o_e, "k", sp, &gs) == 0 && gs.removed_writes >= 1, "gc e");

  auto retry = [&](const std::string& oid, const wire_cls::PrewriteOp& p, bool& unchanged) {
    ObjState s0, s1;
    if (obj_state(ioctx, oid, s0) < 0) return -EIO;
    rep = {};
    int r = raw_cls_write(ioctx, oid, wire_cls::method::prewrite, p, rep);
    if (obj_state(ioctx, oid, s1) < 0) return -EIO;
    unchanged = same_state(s0, s1);
    return r;
  };
  bool unchanged = false;
  CHECK(retry(o_a, pa, unchanged) == 0 && rep.status == wire_cls::STATUS_ONE_PC_COMMITTED &&
        rep.one_pc_commit_ts == a_cts && rep.add_results == std::vector<int64_t>{42} && unchanged,
        "(a) 1PC retry: " << int(rep.status));
  CHECK(retry(o_b, pb, unchanged) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.min_commit_ts == b_min && rep.add_results == std::vector<int64_t>{42} && unchanged,
        "(b) lock retry: " << int(rep.status));
  CHECK(retry(o_c, pc, unchanged) == 0 && rep.status == wire_cls::STATUS_ROLLBACK_EXISTS &&
        unchanged, "(c) rollback retry: " << int(rep.status));
  CHECK(retry(o_d, op_for(o_d, td), unchanged) == 0 &&
        rep.status == wire_cls::STATUS_TXN_TOO_OLD && unchanged,
        "(d) no trace: " << int(rep.status));
  CHECK(retry(o_e, pe, unchanged) == 0 && rep.status == wire_cls::STATUS_BELOW_GC_SAFE_POINT &&
        unchanged, "(e) collected: " << int(rep.status));
  CHECK(raw_rollback_k(ioctx, o_b, tb) == 0, "roll back b");
  std::cout << "  PASS T33: too-old ADD prewrite retries get their earlier answer (with the "
               "result) or TXN_TOO_OLD / BELOW_GC_SAFE_POINT, and write nothing\n";
  return 0;
}

// T34: MVCC GC collects a counter's history and the counter keeps counting.
int test_add_gc(Client& cli, const std::string& pool) {
  const std::string o = "t34.gc";
  constexpr int kAdds = 40;
  TxnStats st;
  for (int i = 0; i < kAdds; ++i) {
    CHECK(add_one(cli, pool, o, "k", 1, nullptr, &st) == 0, "add " << i);
  }
  const uint64_t last = st.commit_ts;
  wait_collectable(last);
  GcStats gs;
  CHECK(cli.gc_all(pool, o, "k", last, &gs) == 0 && gs.removed_writes >= kAdds - 1,
        "gc removed " << gs.removed_writes);
  int64_t v = 0;
  CHECK(read_i64(cli, pool, o, "k", v) == 0 && v == kAdds, "after gc " << v);
  int64_t res = 0;
  CHECK(add_one(cli, pool, o, "k", 1, &res) == 0 && res == kAdds + 1, "add after gc " << res);
  std::cout << "  PASS T34: GC collected " << gs.removed_writes
            << " versions of a counter, which kept its value\n";
  return 0;
}

// T35: a 1PC prewrite over its max_commit_ts window is refused when it asks to
// be (nothing written) and the client retries with a fresh window; after a
// lock wait the client takes a fresh window before prewriting again.
int test_one_pc_bound_refusal(librados::Rados& rados, Client& cli, librados::IoCtx& ioctx,
                              const Args& args) {
  const std::string& pool = args.pool;
  const std::string o = "t35.bound";
  auto tso_ts = [&](uint64_t& ts) { return cli.tso_client()->alloc_ts(ts); };
  CHECK(put_i64(cli, pool, o, "k", 0) == 0 && put_i64(cli, pool, o, "k", 0) == 0, "warm");
  // Class: a window below the object's max_ts.
  uint64_t s = 0;
  CHECK(tso_ts(s) == 0, "alloc");
  CHECK(put_one(cli, pool, o, "other", "x") == 0, "a newer commit raises max_ts");
  wire_cls::PrewriteOp p;
  p.mutations = {add_mut("k", 1)};
  p.primary = wire_cls::KeyRef{pool, o, "k"};
  p.start_ts = s;
  p.ttl_ms = 600000;
  p.try_one_pc = true;
  p.max_commit_ts = s + 1;
  p.refuse_one_pc_bound = true;
  ObjState b0, b1;
  CHECK(obj_state(ioctx, o, b0) == 0, "state");
  wire_cls::PrewriteReply rep;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
        rep.status == wire_cls::STATUS_ONE_PC_BOUND && rep.add_results.empty(),
        "refused: " << int(rep.status));
  CHECK(obj_state(ioctx, o, b1) == 0 && same_state(b0, b1) && !has_lock(ioctx, o, "k", s),
        "a refusal wrote something");
  p.refuse_one_pc_bound = false;
  rep = {};
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && rep.fell_back_2pc && has_lock(ioctx, o, "k", s),
        "without the flag: falls back with a lock: " << int(rep.status));
  CHECK(raw_rollback_k(ioctx, o, s) == 0, "roll back");
  // Unsynced CM (an object that does not exist yet): falls back as before.
  const std::string fresh = "t35.fresh." + std::to_string(wall_ms_now());
  uint64_t s2 = 0;
  CHECK(tso_ts(s2) == 0, "alloc 2");
  wire_cls::PrewriteOp pf = p;
  pf.primary.oid = fresh;
  pf.start_ts = s2;
  pf.max_commit_ts = s2 + (1ull << 36);
  pf.refuse_one_pc_bound = true;
  rep = {};
  CHECK(raw_cls_write(ioctx, fresh, wire_cls::method::prewrite, pf, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && rep.fell_back_2pc && has_lock(ioctx, fresh, "k", s2),
        "unsynced: falls back: " << int(rep.status));
  CHECK(raw_rollback_k(ioctx, fresh, s2) == 0, "roll back fresh");

  // Client: the first 1PC attempt carries a stale window.
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.debug_stale_first_one_pc_window = true;
  {
    Client c2(&rados, cfg);
    int64_t before = 0, res = 0;
    CHECK(read_i64(c2, pool, o, "k", before) == 0, "read k");
    TxnStats st;
    CHECK(add_one(c2, pool, o, "k", 3, &res, &st) == 0 && res == before + 3, "add " << res);
    CHECK(st.used_one_pc && st.one_pc_bound_retries == 1 && !st.fell_back_2pc,
          "stale window: 1PC " << st.used_one_pc << " retries " << st.one_pc_bound_retries
          << " fell back " << st.fell_back_2pc);
  }
  cfg.one_pc_bound_retries = 0;
  {
    Client c3(&rados, cfg);
    TxnStats st;
    CHECK(add_one(c3, pool, o, "k", 1, nullptr, &st) == 0, "add retries=0");
    CHECK(!st.used_one_pc && st.fell_back_2pc && st.one_pc_fallback == 2 &&
          st.one_pc_bound_retries == 0, "retries=0: falls back as before");
  }

  // Lock wait: a 2PC lock on the key is released after 50 ms, after a newer
  // commit on the object has overtaken the waiter's first window.
  uint64_t lts = 0;
  CHECK(tso_ts(lts) == 0, "alloc lock");
  wire_cls::PrewriteOp pl;
  pl.mutations = {add_mut("k", 100)};
  pl.primary = wire_cls::KeyRef{pool, o, "k"};
  pl.start_ts = lts;
  pl.ttl_ms = 600000;
  rep = {};
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, pl, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK, "hold a lock");
  std::atomic<int> rel{1};
  std::thread releaser([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    int r = put_one(cli, pool, o, "other", "y");
    if (r == 0) r = raw_rollback_k(ioctx, o, lts);
    rel = r;
  });
  TxnStats st;
  int64_t res = 0;
  const uint64_t w0 = wall_ms_now();
  int r = add_one(cli, pool, o, "k", 1, &res, &st);
  const uint64_t waited_ms = wall_ms_now() - w0;
  releaser.join();
  CHECK(rel == 0, "release");
  CHECK(r == 0 && waited_ms >= 40, "add after the wait: r=" << r << " waited " << waited_ms << " ms");
  CHECK(r == 0 && st.used_one_pc && st.one_pc_bound_retries == 0,
        "after a lock wait: 1PC " << st.used_one_pc << " bound retries "
        << st.one_pc_bound_retries << " fell back " << st.fell_back_2pc);
  std::cout << "  PASS T35: 1PC bound refusal (class and client), fresh window after a lock wait\n";
  return 0;
}

// ---- Vector add (LOCK_ADD with n x 8 bytes) ----

using I64v = std::vector<int64_t>;

std::string vstr(const I64v& v) {
  std::string s = "[";
  for (size_t i = 0; i < v.size(); ++i) s += (i ? "," : "") + std::to_string(v[i]);
  return s + "]";
}

int put_vec(Client& cli, const std::string& pool, const std::string& oid,
            const std::string& key, const I64v& v) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->put(pool, oid, key, wire_cls::encode_add_vec(v));
  return r == 0 ? t->commit() : r;
}

// 0 and the elements (empty when missing); -EBADMSG when not a multiple of 8.
int read_vec(Client& cli, const std::string& pool, const std::string& oid,
             const std::string& key, I64v& out) {
  ceph::bufferlist v;
  bool found = false;
  out.clear();
  int r = cli.snapshot_get(pool, oid, key, v, found);
  if (r < 0) return r;
  if (!found) return 0;
  if (v.length() % 8) return -EBADMSG;
  out = wire_cls::decode_add_vec(v);
  return 0;
}

int add_vec_one(Client& cli, const std::string& pool, const std::string& oid,
                const std::string& key, const I64v& delta, I64v* result = nullptr,
                TxnStats* st = nullptr) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t);
  if (r < 0) return r;
  r = t->add_vec(pool, oid, key, delta);
  if (r == 0) r = t->commit();
  if (st) *st = t->stats();
  if (r == 0 && result) r = t->add_result_vec(pool, oid, key, *result);
  return r;
}

wire_cls::PrewriteMutation add_vec_mut(const std::string& key, const I64v& delta) {
  wire_cls::PrewriteMutation m;
  m.key = key;
  m.lock_type = wire_cls::LOCK_ADD;
  m.value = wire_cls::encode_add_vec(delta);
  return m;
}

// T36: vector add. The T30 cases with n = 4 (missing / deleted / existing,
// folding, neighbouring PUT / DELETE, results through txn_values), a length
// mismatch (bad base, buffered fold), overflow in one element (nothing
// written), the delta size limits, inline results within the reply budget,
// re-sent prewrites, the C wrappers; then 16 writers on one 4-element key
// (exact sums, no aborts).
int test_add_vector(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t36.vec";
  I64v v, res;
  CHECK(put_one(cli, pool, o, "warm", "x") == 0 && put_one(cli, pool, o, "warm", "y") == 0,
        "warm up");
  // missing -> delta; existing -> base + delta; deleted -> delta
  CHECK(add_vec_one(cli, pool, o, "c", {1, -2, 3, INT64_MIN}, &res) == 0 &&
        res == I64v({1, -2, 3, INT64_MIN}), "add missing: " << vstr(res));
  CHECK(add_vec_one(cli, pool, o, "c", {10, 20, -30, INT64_MAX}, &res) == 0 &&
        res == I64v({11, 18, -27, -1}), "add existing: " << vstr(res));
  CHECK(read_vec(cli, pool, o, "c", v) == 0 && v == I64v({11, 18, -27, -1}), "read " << vstr(v));
  CHECK(put_vec(cli, pool, o, "p", {100, 200, 300, 400}) == 0, "put p");
  CHECK(add_vec_one(cli, pool, o, "p", {1, 1, 1, 1}, &res) == 0 &&
        res == I64v({101, 201, 301, 401}), "add over put: " << vstr(res));
  CHECK(del_one(cli, pool, o, "p") == 0, "del p");
  CHECK(add_vec_one(cli, pool, o, "p", {5, 6, 7, 8}, &res) == 0 && res == I64v({5, 6, 7, 8}),
        "add deleted: " << vstr(res));
  // scalar API on a vector key and the reverse
  {
    int64_t x = 0;
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->add(pool, o, "s1", 4) == 0 && t->commit() == 0, "scalar add");
    CHECK(t->add_result_vec(pool, o, "s1", res) == 0 && res == I64v({4}), "scalar as vec");
    std::unique_ptr<Txn> t2;
    CHECK(cli.begin(t2) == 0 && t2->add_vec(pool, o, "s2", {1, 2}) == 0 && t2->commit() == 0,
          "2-vec add");
    CHECK(t2->add_result(pool, o, "s2", x) == -EBADMSG, "scalar result of a 2-vec");
  }

  // Folding in one transaction, element-wise.
  {
    std::unique_ptr<Txn> t;
    bool found = false;
    CHECK(cli.begin(t) == 0, "begin fold");
    CHECK(t->add_vec(pool, o, "f1", {1, 2, 3, 4}) == 0 && t->add_vec(pool, o, "f1", {1, 1, 1, 1}) == 0,
          "add+add");
    ceph::bufferlist bl;
    CHECK(t->get(pool, o, "f1", bl, found) == -EINPROGRESS, "get of a pending vector ADD");
    CHECK(t->add_vec(pool, o, "f1", {1, 1}) == -EBADMSG, "fold of another length");
    CHECK(t->add(pool, o, "f1", 1) == -EBADMSG, "scalar fold onto a 4-vec");
    CHECK(t->put(pool, o, "f2", wire_cls::encode_add_vec({10, 20, 30, 40})) == 0 &&
          t->add_vec(pool, o, "f2", {1, 2, 3, 4}) == 0, "put+add");
    CHECK(t->get(pool, o, "f2", bl, found) == 0 && found &&
          wire_cls::decode_add_vec(bl) == I64v({11, 22, 33, 44}), "get of the folded PUT");
    CHECK(t->put(pool, o, "f3", i64_bl(1)) == 0 && t->add_vec(pool, o, "f3", {1, 1}) == -EBADMSG,
          "vector add onto an 8-byte PUT");
    CHECK(t->del(pool, o, "f4") == 0 && t->add_vec(pool, o, "f4", {6, 7, 8, 9}) == 0, "del+add");
    CHECK(t->add_vec(pool, o, "f5", {0, INT64_MAX, 0, 0}) == 0 &&
          t->add_vec(pool, o, "f5", {0, 1, 0, 0}) == -ERANGE, "folded overflow in one element");
    CHECK(t->add_vec(pool, o, "f6", {}) == -EINVAL && t->add_vec(pool, o, "f6", I64v(33, 1)) == -EINVAL,
          "empty / 33-element delta");
    CHECK(t->add_vec(pool, o, "f6", I64v(32, 1)) == 0, "32-element delta");
    CHECK(t->commit() == 0, "commit fold");
    CHECK(t->add_result_vec(pool, o, "f1", res) == 0 && res == I64v({2, 3, 4, 5}), "f1 " << vstr(res));
    CHECK(t->add_result_vec(pool, o, "f2", res) == 0 && res == I64v({11, 22, 33, 44}), "f2 " << vstr(res));
    CHECK(t->add_result_vec(pool, o, "f4", res) == 0 && res == I64v({6, 7, 8, 9}), "f4 " << vstr(res));
    CHECK(t->add_result_vec(pool, o, "f5", res) == 0 && res == I64v({0, INT64_MAX, 0, 0}),
          "f5 " << vstr(res));
    CHECK(t->add_result_vec(pool, o, "f6", res) == 0 && res == I64v(32, 1), "f6 " << vstr(res));
  }
  CHECK(read_vec(cli, pool, o, "f1", v) == 0 && v == I64v({2, 3, 4, 5}), "f1 " << vstr(v));
  CHECK(read_vec(cli, pool, o, "f6", v) == 0 && v == I64v(32, 1), "f6 " << vstr(v));

  // Neighbouring transactions: an ADD below a newer PUT adds to it.
  {
    CHECK(put_vec(cli, pool, o, "n", {1, 1, 1, 1}) == 0, "put n");
    std::unique_ptr<Txn> ta;
    CHECK(cli.begin(ta) == 0 && ta->add_vec(pool, o, "n", {1, 2, 3, 4}) == 0, "buffer add n");
    CHECK(put_vec(cli, pool, o, "n", {100, 100, 100, 100}) == 0, "newer put n");
    CHECK(ta->commit() == 0 && ta->add_result_vec(pool, o, "n", res) == 0 &&
          res == I64v({101, 102, 103, 104}), "add over a newer PUT: " << vstr(res));
  }

  // Length mismatch and overflow in one element: distinct errors, nothing written.
  {
    ObjState b0, b1;
    CHECK(put_i64(cli, pool, o, "len", 5) == 0, "put scalar len");
    CHECK(obj_state(ioctx, o, b0) == 0, "state");
    I64v r4;
    int r = add_vec_one(cli, pool, o, "len", {1, 1, 1, 1});
    CHECK(r == -EBADMSG, "4-vec onto a scalar base: r=" << r);
    r = add_vec_one(cli, pool, o, "c", {1});
    CHECK(r == -EBADMSG, "scalar onto a 4-vec base: r=" << r);
    CHECK(put_vec(cli, pool, o, "ov", {0, INT64_MAX - 1, 0, 0}) == 0, "put ov");
    CHECK(obj_state(ioctx, o, b0) == 0, "state");
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->add_vec(pool, o, "ov", {1, 2, 1, 1}) == 0 &&
          t->add(pool, o, "other", 1) == 0, "buffer overflow");
    r = t->commit();
    CHECK(r == -ERANGE && t->stats().outcome == TxnOutcome::ABORTED, "overflow: r=" << r);
    CHECK(obj_state(ioctx, o, b1) == 0 && same_state(b0, b1), "overflow wrote something");
    CHECK(read_vec(cli, pool, o, "ov", v) == 0 && v == I64v({0, INT64_MAX - 1, 0, 0}),
          "ov unchanged " << vstr(v));
    // Raw: statuses name the key; delta size limits.
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    wire_cls::PrewriteOp p;
    p.mutations = {add_vec_mut("len", {1, 2})};
    p.primary = wire_cls::KeyRef{pool, o, "len"};
    p.start_ts = ts;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ADD_BAD_BASE && rep.conflict_key == "len",
          "raw bad base: " << int(rep.status));
    p.mutations = {add_vec_mut("ov", {0, 2, 0, 0})};
    p.primary.key = "ov";
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ADD_OVERFLOW && rep.conflict_key == "ov",
          "raw overflow: " << int(rep.status));
    CHECK(obj_state(ioctx, o, b1) == 0 && same_state(b0, b1), "refusals wrote something");
    p.mutations = {add_vec_mut("z", I64v(33, 1))};
    p.primary.key = "z";
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == -EINVAL, "33 elements");
    p.mutations[0].value.clear();
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == -EINVAL, "empty delta");
    p.mutations[0].value = wire_cls::encode_add_vec({1});
    p.mutations[0].value.append("1234");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == -EINVAL, "12-byte delta");
  }

  // Inline results: at most 3 values in all ride in the reply (<= 64 bytes);
  // re-sent prewrites answer the same values; more go through txn_values.
  {
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    CHECK(put_vec(cli, pool, o, "i1", {10, 20}) == 0, "put i1");
    wire_cls::PrewriteOp p;
    p.mutations = {add_vec_mut("i1", {1, 2}), add_vec_mut("i2", {3})};
    p.primary = wire_cls::KeyRef{pool, o, "i1"};
    p.start_ts = ts;
    p.ttl_ms = 600000;
    wire_cls::PrewriteReply rep;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK && rep.add_results == I64v({11, 22, 3}),
          "2+1 inline: " << int(rep.status) << " " << vstr(rep.add_results));
    ceph::bufferlist enc;
    rep.encode(enc);
    CHECK(enc.length() <= 64, "reply " << enc.length() << " bytes");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK && rep.add_results == I64v({11, 22, 3}),
          "re-sent: " << vstr(rep.add_results));
    uint64_t cts = 0;
    CHECK(cli.tso_client()->alloc_ts(cts) == 0, "alloc commit");
    wire_cls::CommitOp c;
    c.keys = {"i1", "i2"};
    c.start_ts = ts;
    c.commit_ts = cts;
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
          cr.status == wire_cls::STATUS_OK, "commit");
    CHECK(add_vec_one(cli, pool, o, "i1", {1, 1}) == 0, "newer add i1");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ALREADY_COMMITTED && rep.add_results == I64v({11, 22, 3}),
          "re-sent after commit and a newer add: " << vstr(rep.add_results));
    // 4 values: none inline.
    uint64_t ts2 = 0;
    CHECK(cli.tso_client()->alloc_ts(ts2) == 0, "alloc");
    p.mutations = {add_vec_mut("i3", {1, 2, 3, 4})};
    p.primary.key = "i3";
    p.start_ts = ts2;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK && rep.add_results.empty(), "4 values not inline");
    wire_cls::RollbackOp rb;
    rb.keys = {"i3"};
    rb.start_ts = ts2;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0, "roll back i3");
  }

  // 16 writers on one 4-element key: exact sums, no aborts.
  {
    constexpr int kThreads = 16, kPer = 15;
    const std::string hot = "t36.hot";
    CHECK(put_one(cli, pool, hot, "w", "x") == 0, "warm hot");
    std::atomic<int> fails{0};
    std::vector<std::thread> th;
    for (int i = 0; i < kThreads; ++i) {
      th.emplace_back([&, i]() {
        for (int j = 0; j < kPer; ++j) {
          if (add_vec_one(cli, pool, hot, "v", {1, i, -1, 1000}) != 0) fails++;
        }
      });
    }
    for (auto& t : th) t.join();
    const int64_t n = kThreads * kPer;
    int64_t isum = 0;
    for (int i = 0; i < kThreads; ++i) isum += int64_t(i) * kPer;
    CHECK(read_vec(cli, pool, hot, "v", v) == 0, "read hot");
    CHECK(fails == 0, fails << " of " << n << " vector adds failed");
    CHECK(v == I64v({n, isum, -n, 1000 * n}), "hot sums " << vstr(v));
  }
  std::cout << "  PASS T36: vector add (n = 4 basics, folding, length mismatch, overflow in one "
               "element, limits, inline results and retries, 16 writers on one 4-element key)\n";
  return 0;
}

// T37: Client::run() with on_commit sees only the attempt that committed,
// once, with add results available; never an aborted attempt, a failed body,
// or an error. The async and optional_yield forms are covered in the async suite.
int test_run_on_commit(Client& cli, const std::string& pool) {
  const std::string o = "t37.oc";
  CHECK(put_i64(cli, pool, o, "k", 0) == 0, "seed");
  // Force one conflict: the first attempt reads k, then another txn writes it.
  int attempts = 0, calls = 0;
  int64_t seen = 0;
  uint64_t seen_start = 0;
  TxnStats st;
  int r = cli.run(
      [&](Txn& t) -> int {
        ++attempts;
        ceph::bufferlist bl;
        bool f = false;
        int rr = t.get(pool, o, "k", bl, f);
        if (rr < 0) return rr;
        if (attempts == 1 && put_i64(cli, pool, o, "k", 50) != 0) return -EIO;
        rr = t.put(pool, o, "k", i64_bl(wire_cls::decode_add_value(bl) + 1));
        if (rr < 0) return rr;
        return t.add(pool, o, "ctr", 3);
      },
      [&](Txn& t) {
        ++calls;
        seen_start = t.start_ts();
        if (t.add_result(pool, o, "ctr", seen) != 0) seen = -1;
      },
      20, {}, &st);
  CHECK(r == 0 && attempts == 2 && st.retries == 1, "run: r=" << r << " attempts=" << attempts);
  CHECK(calls == 1 && seen == 3 && seen_start == st.start_ts,
        "on_commit calls=" << calls << " seen=" << seen);
  int64_t k = 0;
  CHECK(read_i64(cli, pool, o, "k", k) == 0 && k == 51, "k " << k);
  // Error from the body, and every attempt aborted: never called.
  calls = 0;
  r = cli.run([&](Txn&) -> int { return -ENOENT; }, [&](Txn&) { ++calls; });
  CHECK(r == -ENOENT && calls == 0, "failed body: r=" << r << " calls=" << calls);
  r = cli.run([&](Txn&) -> int { return -ECANCELED; }, [&](Txn&) { ++calls; }, 3);
  CHECK(r == -ECANCELED && calls == 0, "all aborted: r=" << r << " calls=" << calls);
  // Read-only transaction: called once.
  TxnOptions ro;
  ro.read_only = true;
  r = cli.run([&](Txn& t) -> int { ceph::bufferlist b; bool f; return t.get(pool, o, "k", b, f); },
              [&](Txn&) { ++calls; }, 20, ro);
  CHECK(r == 0 && calls == 1, "read-only: r=" << r << " calls=" << calls);
  // An exception from on_commit propagates; the transaction is committed.
  bool caught = false;
  try {
    cli.run([&](Txn& t) -> int { return t.add(pool, o, "ctr", 1); },
            [&](Txn&) { throw std::runtime_error("oc"); });
  } catch (const std::runtime_error&) {
    caught = true;
  }
  CHECK(caught && read_i64(cli, pool, o, "ctr", k) == 0 && k == 4, "throwing on_commit " << k);
  // Old signatures still compile and work.
  CHECK(cli.run([&](Txn& t) -> int { return t.add(pool, o, "ctr", 1); }, 5) == 0, "old run");
  std::cout << "  PASS T37: run() on_commit: committed attempt only (after a retry), "
               "never on errors or aborts, read-only, exception propagates\n";
  return 0;
}

// ---- Sequence log (LOCK_SEQ_APPEND) ----

const std::string kSeq = "seq", kPfx = "e/", kTrimK = "trim";

std::string ekey(uint64_t n) { return wire_cls::seq_entry_key(kPfx, n); }

// One transaction appending `vals` to the log on `oid` (and nothing else).
int append_vals(Client& cli, const std::string& pool, const std::string& oid,
                const std::vector<std::string>& vals, uint64_t* first = nullptr,
                TxnStats* st = nullptr, TxnOptions opts = {}) {
  std::unique_ptr<Txn> t;
  int r = cli.begin(t, opts);
  if (r < 0) return r;
  for (const auto& v : vals) {
    ceph::bufferlist bl;
    bl.append(v);
    r = t->append(pool, oid, kSeq, kPfx, std::move(bl), kTrimK);
    if (r < 0) return r;
  }
  r = t->commit();
  if (st) *st = t->stats();
  if (r == 0 && first) {
    uint32_t cnt = 0;
    r = t->append_result(pool, oid, kSeq, *first, cnt);
    if (r == 0 && cnt != vals.size()) r = -EIO;
  }
  return r;
}

wire_cls::PrewriteMutation seq_mut(const std::vector<std::string>& vals,
                                   const std::string& pfx = kPfx,
                                   const std::string& trim = kTrimK) {
  wire_cls::PrewriteMutation m;
  m.key = kSeq;
  m.lock_type = wire_cls::LOCK_SEQ_APPEND;
  m.seq_prefix = pfx;
  m.seq_trim_key = trim;
  for (const auto& v : vals) {
    ceph::bufferlist bl;
    bl.append(v);
    m.seq_entries.push_back(bl);
  }
  return m;
}

// The whole log at one snapshot; checks density and that numbers match.
int read_log(Client& cli, const std::string& pool, const std::string& oid,
             std::vector<std::string>& vals, uint64_t& last, uint64_t& trimmed,
             uint64_t after = 0) {
  vals.clear();
  std::unique_ptr<Txn> t;
  TxnOptions ro;
  ro.read_only = true;
  int r = cli.begin(t, ro);
  if (r < 0) return r;
  uint64_t cur = after;
  for (;;) {
    std::vector<LogEntry> es;
    bool more = false;
    r = t->log_list(pool, oid, kSeq, cur, 7, es, last, trimmed, &more);
    if (r < 0) return r;
    for (auto& e : es) {
      if (e.seq != std::max(cur, trimmed) + 1) return -EDOM;
      cur = e.seq;
      vals.push_back(e.value.to_str());
    }
    if (!more) break;
    if (es.empty()) return -EDOM;
  }
  if (std::max(cur, trimmed) != last && !(cur == after && after >= last)) return -EDOM;
  return 0;
}

bool lock_of(librados::IoCtx& io, const std::string& oid, const std::string& key,
             uint64_t start_ts) {
  return has_lock(io, oid, key, start_ts);
}

// T38: numbering, k > 1, append_result (also through run()'s on_commit),
// append next to put / add in 1PC, 2PC and Async Commit, the commit_ts raise
// over a newer sequence version, client-side refusals, registry mismatch.
int test_seq_basics(librados::Rados& rados, Client& cli, librados::IoCtx& ioctx,
                    const Args& args) {
  const std::string& pool = args.pool;
  const std::string o = "t38.log";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_one(cli, pool, o, "w", "y") == 0, "warm");
  uint64_t first = 0;
  CHECK(append_vals(cli, pool, o, {"a"}, &first) == 0 && first == 1, "first append " << first);
  CHECK(append_vals(cli, pool, o, {"b"}, &first) == 0 && first == 2, "second " << first);
  CHECK(append_vals(cli, pool, o, {"c", "d", "e"}, &first) == 0 && first == 3, "k=3 " << first);
  std::vector<std::string> vals;
  uint64_t last = 0, trimmed = 0;
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == 5 && trimmed == 0 &&
        vals == std::vector<std::string>({"a", "b", "c", "d", "e"}), "log " << last);
  // Plain reads see the layout: the sequence key is a counter, entries are keys.
  int64_t n = 0;
  CHECK(read_i64(cli, pool, o, kSeq, n) == 0 && n == 5, "seq key " << n);
  {
    ceph::bufferlist bl;
    bool found = false;
    CHECK(cli.snapshot_get(pool, o, ekey(4), bl, found) == 0 && found && bl.to_str() == "d",
          "entry 4 by get");
    std::map<std::string, ceph::bufferlist> items;
    bool more = true;
    CHECK(cli.snapshot_scan(pool, o, kPfx, items, 100, nullptr, &more) == 0 && !more &&
          items.size() == 5 && items.begin()->first == ekey(1), "scan of the prefix");
  }
  // on_commit sees append_result; put and add in the same 1PC transaction.
  {
    uint64_t f = 0;
    uint32_t c = 0;
    int64_t ctr = 0;
    TxnStats st;
    int r = cli.run(
        [&](Txn& t) -> int {
          ceph::bufferlist b1, b2;
          b1.append("f");
          b2.append("g");
          int rr = t.append(pool, o, kSeq, kPfx, b1, kTrimK);
          if (rr == 0) rr = t.put_str(pool, o, "other", "v");
          if (rr == 0) rr = t.add(pool, o, "ctr", 2);
          if (rr == 0) rr = t.append(pool, o, kSeq, kPfx, b2, kTrimK);
          return rr;
        },
        [&](Txn& t) {
          if (t.append_result(pool, o, kSeq, f, c) != 0) f = 0;
          if (t.add_result(pool, o, "ctr", ctr) != 0) ctr = -1;
        },
        20, {}, &st);
    CHECK(r == 0 && f == 6 && c == 2 && ctr == 2 && st.used_one_pc,
          "1PC append+put+add: r=" << r << " first=" << f << " count=" << c
          << " 1pc=" << st.used_one_pc);
  }
  // 2PC and Async Commit across two objects.
  for (int mode = 0; mode < 2; ++mode) {
    ClientConfig cfg;
    cfg.tso_domain = args.tso_domain;
    cfg.enable_one_pc = false;
    cfg.enable_async_commit = (mode == 1);
    Client c2(&rados, cfg);
    if (mode == 1) {
      CHECK(c2.sync_object_max_ts(pool, o) == 0 &&
            c2.sync_object_max_ts(pool, "t38.other") == 0, "sync max_ts");
    }
    std::unique_ptr<Txn> t;
    CHECK(c2.begin(t) == 0, "begin");
    ceph::bufferlist bl;
    bl.append(mode ? "async" : "2pc");
    CHECK(t->append(pool, o, kSeq, kPfx, bl, kTrimK) == 0 &&
          t->add_vec(pool, "t38.other", "v", {1, 2, 3, 4}) == 0 &&
          t->put_str(pool, "t38.other", "p", "q") == 0, "buffer");
    CHECK(t->commit() == 0, (mode ? "Async" : "2PC") << " commit");
    CHECK(mode == 0 || t->stats().used_async_commit, "Async Commit not used");
    uint64_t f = 0;
    uint32_t c = 0;
    CHECK(t->append_result(pool, o, kSeq, f, c) == 0 && f == 8u + mode && c == 1,
          "result " << f);
  }
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == 9 &&
        vals.back() == "async", "log after 2PC/Async " << last);
  // commit_ts raised above a newer version of the sequence key.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin old");
    ceph::bufferlist bl;
    bl.append("old");
    CHECK(t->append(pool, o, kSeq, kPfx, bl, kTrimK) == 0, "buffer old");
    TxnStats nst;
    CHECK(append_vals(cli, pool, o, {"newer"}, nullptr, &nst) == 0, "newer append");
    CHECK(t->commit() == 0 && t->stats().commit_ts > nst.commit_ts, "raise: "
          << t->stats().commit_ts << " vs " << nst.commit_ts);
    uint64_t f = 0;
    uint32_t c = 0;
    CHECK(t->append_result(pool, o, kSeq, f, c) == 0 && f == 11, "old start_ts appends after "
          << f);
  }
  // Client-side refusals.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin");
    ceph::bufferlist bl, out;
    bl.append("x");
    bool found = false;
    CHECK(t->append(pool, o, kSeq, kPfx, bl, kTrimK) == 0, "append");
    CHECK(t->get(pool, o, kSeq, out, found) == -EINPROGRESS, "get seq");
    CHECK(t->get(pool, o, ekey(1), out, found) == -EINPROGRESS, "get entry");
    std::map<std::string, ceph::bufferlist> items;
    CHECK(t->scan(pool, o, "e", items) == -EINPROGRESS, "scan over prefix");
    CHECK(t->scan(pool, o, "s", items) == -EINPROGRESS, "scan over seq key");
    CHECK(t->scan(pool, o, "w", items) == 0, "unrelated scan");
    std::vector<LogEntry> es;
    uint64_t l = 0, tr = 0;
    CHECK(t->log_list(pool, o, kSeq, 0, 10, es, l, tr) == -EINPROGRESS, "log_list");
    CHECK(t->log_trim(pool, o, kSeq, 1) == -EINPROGRESS, "log_trim");
    CHECK(t->put_str(pool, o, ekey(99), "v") == -EINVAL, "put under prefix");
    CHECK(t->put_str(pool, o, kSeq, "v") == -EINVAL, "put seq");
    CHECK(t->add(pool, o, kSeq, 1) == -EINVAL, "add seq");
    CHECK(t->lock_key(pool, o, kSeq) == -EINVAL, "lock_key seq");
    CHECK(t->append(pool, o, kSeq, "f/", bl, kTrimK) == -EINVAL, "other prefix");
    CHECK(t->append(pool, o, kSeq, kPfx, bl, "t2") == -EINVAL, "other trim key");
    CHECK(t->append(pool, o, "s2", "e", bl) == -EINVAL, "nesting prefix");
    CHECK(t->append(pool, o, "e/x", "q/", bl) == -EINVAL, "seq key under another prefix");
    CHECK(t->append(pool, o, "s3", "s", bl) == -EINVAL, "seq key under its own prefix? no: "
          "prefix covering a buffered seq key");
    std::unique_ptr<Txn> t2;
    CHECK(cli.begin(t2) == 0 && t2->put_str(pool, o, "e/zz", "v") == 0 &&
          t2->append(pool, o, kSeq, kPfx, bl, kTrimK) == -EINVAL, "append over a buffered put");
    CHECK(t2->append(pool, o, kSeq, "", bl) == -EINVAL, "empty prefix");
    CHECK(t2->append(pool, o, "zz", "zz", bl) == -EINVAL, "seq key under prefix");
    CHECK(t2->append(pool, o, "s4", "q/", bl, "q/t") == -EINVAL, "trim key under prefix");
    t2->abort();
    for (int k = 1; k < 256; ++k) {
      CHECK(t->append(pool, o, kSeq, kPfx, bl, kTrimK) == 0, "append " << k);
    }
    CHECK(t->append(pool, o, kSeq, kPfx, bl, kTrimK) == -E2BIG, "257th entry");
    t->abort();
  }
  // Registry: another prefix or trim key for the same sequence key fails.
  {
    std::unique_ptr<Txn> t;
    ceph::bufferlist bl;
    bl.append("x");
    CHECK(cli.begin(t) == 0 && t->append(pool, o, kSeq, "f/", bl, kTrimK) == 0, "buffer");
    int r = t->commit();
    CHECK(r == -EINVAL, "registry prefix mismatch: " << r);
    CHECK(cli.begin(t) == 0 && t->append(pool, o, kSeq, kPfx, bl) == 0, "buffer no trim");
    r = t->commit();
    CHECK(r == -EINVAL, "registry trim key mismatch: " << r);
    // A non-counter sequence key: -EBADMSG.
    CHECK(put_one(cli, pool, "t38.bad", kSeq, "abc") == 0, "put bad seq");
    CHECK(cli.begin(t) == 0 && t->append(pool, "t38.bad", kSeq, kPfx, bl) == 0, "buffer bad");
    r = t->commit();
    CHECK(r == -EBADMSG, "bad base: " << r);
  }
  // A log read raises the object's max_ts to its read timestamp: a 1PC
  // append that started earlier commits above it, so the read repeats.
  {
    CHECK(cli.sync_object_max_ts(pool, o) == 0, "sync");
    std::unique_ptr<Txn> ta;
    ceph::bufferlist bl;
    bl.append("late");
    CHECK(cli.begin(ta) == 0 && ta->append(pool, o, kSeq, kPfx, bl, kTrimK) == 0, "buffer late");
    std::unique_ptr<Txn> rt;
    TxnOptions ro;
    ro.read_only = true;
    CHECK(cli.begin(rt, ro) == 0 && rt->start_ts() > ta->start_ts(), "reader");
    std::vector<LogEntry> e1, e2;
    uint64_t l1 = 0, l2 = 0, t1 = 0, t2 = 0;
    CHECK(rt->log_list(pool, o, kSeq, 0, 100, e1, l1, t1) == 0, "first read");
    CHECK(ta->commit() == 0 && ta->stats().used_one_pc, "late 1PC append");
    CHECK(ta->stats().commit_ts > rt->start_ts(), "1PC append committed at "
          << ta->stats().commit_ts << " <= read_ts " << rt->start_ts());
    CHECK(rt->log_list(pool, o, kSeq, 0, 100, e2, l2, t2) == 0 && l2 == l1 &&
          e2.size() == e1.size(), "repeated read changed: last " << l1 << " -> " << l2);
  }
  // An empty log.
  {
    LogListResult lr;
    CHECK(cli.snapshot_log_list(pool, "t38.none", kSeq, 0, 10, lr) == 0 && lr.last == 0 &&
          lr.entries.empty() && lr.read_ts > 0, "absent object");
    CHECK(cli.snapshot_log_list(pool, o, "noseq", 0, 10, lr) == 0 && lr.last == 0 &&
          lr.entries.empty(), "never appended");
  }
  std::cout << "  PASS T38: sequence log numbering, k > 1, results (also via on_commit), "
               "with put / add in 1PC, 2PC, Async Commit, commit_ts raise, refusals, registry\n";
  return 0;
}

// T39: the class side: re-sent prewrites, rollback and reuse of numbers,
// group resolution named by either key (commit, rollback, resolve_lock),
// expiry rollback by check_txn_status, foreign lock on an entry key, the
// overlapped-rollback flag on the sequence key and an entry key, group-form
// locks undecodable by older code, unknown stored lock types.
int test_seq_class(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t39.log";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_one(cli, pool, o, "w", "y") == 0, "warm");
  CHECK(append_vals(cli, pool, o, {"a", "b"}) == 0, "seed");
  auto alloc = [&]() { uint64_t ts = 0; cli.tso_client()->alloc_ts(ts); return ts; };
  auto prewrite = [&](uint64_t ts, const std::vector<std::string>& vals, uint64_t ttl,
                      wire_cls::PrewriteReply& rep, const std::string& pfx = kPfx) {
    wire_cls::PrewriteOp p;
    p.mutations = {seq_mut(vals, pfx)};
    p.primary = wire_cls::KeyRef{pool, o, kSeq};
    p.start_ts = ts;
    p.ttl_ms = ttl;
    rep = {};
    return raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep);
  };
  wire_cls::PrewriteReply rep;
  // Lock, re-send (same numbers, nothing changed), roll back by naming an
  // entry key: the whole group goes; the next append reuses the numbers.
  uint64_t ts = alloc();
  CHECK(prewrite(ts, {"c", "d"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.add_results == std::vector<int64_t>({3}), "lock group: " << int(rep.status));
  CHECK(lock_of(ioctx, o, kSeq, ts) && lock_of(ioctx, o, ekey(3), ts) &&
        lock_of(ioctx, o, ekey(4), ts), "group locks written");
  ObjState s0, s1;
  CHECK(obj_state(ioctx, o, s0) == 0, "state");
  CHECK(prewrite(ts, {"c", "d"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.add_results == std::vector<int64_t>({3}), "re-sent: " << int(rep.status));
  CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), "re-send changed something");
  // Another appender meets the sequence lock.
  uint64_t ts_b = alloc();
  CHECK(prewrite(ts_b, {"x"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_LOCKED &&
        rep.conflict_key == kSeq, "second appender: " << int(rep.status));
  {
    wire_cls::RollbackOp rb;
    rb.keys = {ekey(4)};
    rb.start_ts = ts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0 &&
          rr.status == wire_cls::STATUS_OK, "rollback by entry key");
  }
  CHECK(!lock_of(ioctx, o, kSeq, ts) && !lock_of(ioctx, o, ekey(3), ts) &&
        !lock_of(ioctx, o, ekey(4), ts), "group not rolled back as a whole");
  CHECK(prewrite(ts, {"c", "d"}, 600000, rep) == 0 &&
        rep.status == wire_cls::STATUS_ROLLBACK_EXISTS, "re-sent after rollback: "
        << int(rep.status));
  uint64_t first = 0;
  CHECK(append_vals(cli, pool, o, {"C", "D"}, &first) == 0 && first == 3, "reuse " << first);
  std::vector<std::string> vals;
  uint64_t last = 0, trimmed = 0;
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == 4 &&
        vals == std::vector<std::string>({"a", "b", "C", "D"}), "after reuse " << last);

  // Commit naming only the sequence key commits the entries; re-sent
  // prewrite after the commit (and after a newer append) answers the same.
  ts = alloc();
  CHECK(prewrite(ts, {"e", "f", "g"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK &&
        rep.add_results == std::vector<int64_t>({5}), "lock 2");
  {
    wire_cls::CommitOp c;
    c.keys = {kSeq};
    c.start_ts = ts;
    c.commit_ts = alloc();
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
          cr.status == wire_cls::STATUS_OK, "commit by seq key");
  }
  CHECK(!lock_of(ioctx, o, ekey(5), ts) && !lock_of(ioctx, o, ekey(7), ts), "entries left locked");
  CHECK(append_vals(cli, pool, o, {"h"}) == 0, "newer append");
  CHECK(prewrite(ts, {"e", "f", "g"}, 600000, rep) == 0 &&
        rep.status == wire_cls::STATUS_ALREADY_COMMITTED &&
        rep.add_results == std::vector<int64_t>({5}), "re-sent after commit: "
        << int(rep.status) << " " << (rep.add_results.empty() ? -1 : rep.add_results[0]));

  // resolve_lock naming an entry key: commit and rollback of the group.
  for (int mode = 0; mode < 2; ++mode) {
    ts = alloc();
    CHECK(prewrite(ts, {"i", "j"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK,
          "lock 3");
    const uint64_t f = rep.add_results.at(0);
    wire_cls::ResolveLockOp rl;
    rl.key = ekey(f + 1);
    rl.start_ts = ts;
    rl.commit_ts = mode == 0 ? alloc() : 0;
    wire_cls::ResolveLockReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::resolve_lock, rl, rr) == 0 &&
          rr.status == wire_cls::STATUS_OK, "resolve_lock mode " << mode);
    CHECK(!lock_of(ioctx, o, kSeq, ts) && !lock_of(ioctx, o, ekey(f), ts) &&
          !lock_of(ioctx, o, ekey(f + 1), ts), "resolve_lock left part of the group");
  }
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == 10 &&
        vals[8] == "i" && vals[9] == "j", "after resolve_lock " << last);

  // A commit_ts below an entry lock's min_commit_ts is refused for the group.
  ts = alloc();
  CHECK(prewrite(ts, {"k"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK, "lock 4");
  {
    wire_cls::CommitOp c;
    c.keys = {ekey(11)};
    c.start_ts = ts;
    c.commit_ts = rep.min_commit_ts; // allowed: >= min
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
          cr.status == wire_cls::STATUS_OK, "commit by entry key");
    CHECK(!lock_of(ioctx, o, kSeq, ts), "seq lock left");
  }

  // Expiry: check_txn_status rolls back the whole group; a reader resolves it.
  ts = alloc();
  CHECK(prewrite(ts, {"dead1", "dead2"}, 100, rep) == 0 && rep.status == wire_cls::STATUS_OK,
        "short-ttl lock");
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  {
    wire_cls::CheckTxnStatusOp ct;
    ct.key = kSeq;
    ct.start_ts = ts;
    ct.current_ts = alloc();
    wire_cls::CheckTxnStatusReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::check_txn_status, ct, cr) == 0 &&
          cr.status == wire_cls::STATUS_ROLLED_BACK, "expiry: " << int(cr.status));
    CHECK(!lock_of(ioctx, o, ekey(12), ts) && !lock_of(ioctx, o, ekey(13), ts),
          "expiry left entry locks");
  }
  ts = alloc();
  CHECK(prewrite(ts, {"dead3"}, 100, rep) == 0 && rep.status == wire_cls::STATUS_OK, "lock 5");
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == 11, "reader resolved "
        << last);
  CHECK(!lock_of(ioctx, o, ekey(12), ts), "reader left the entry lock");

  // Foreign lock on an entry key: LOCKED naming it, nothing written.
  {
    uint64_t fts = alloc();
    wire_cls::PrewriteOp p;
    wire_cls::PrewriteMutation m;
    m.key = ekey(12);
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("rogue");
    p.mutations = {m};
    p.primary = wire_cls::KeyRef{pool, o, ekey(12)};
    p.start_ts = fts;
    p.ttl_ms = 600000;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_OK, "rogue lock");
    CHECK(obj_state(ioctx, o, s0) == 0, "state");
    CHECK(prewrite(alloc(), {"z"}, 600000, rep) == 0 &&
          rep.status == wire_cls::STATUS_LOCKED && rep.conflict_key == ekey(12),
          "entry lock conflict: " << int(rep.status) << " " << rep.conflict_key);
    CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), "refusal wrote something");
    wire_cls::RollbackOp rb;
    rb.keys = {ekey(12)};
    rb.start_ts = fts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0, "rogue rollback");
  }

  // Overlapped rollback: a rollback of a transaction whose start_ts equals
  // the commit_ts of an append keeps the committed records, flagged.
  {
    const uint64_t ts1 = alloc();
    CHECK(prewrite(ts1, {"ov"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK,
          "lock ov");
    const uint64_t f = rep.add_results.at(0);
    const uint64_t cts = alloc();
    wire_cls::CommitOp c;
    c.keys = {kSeq};
    c.start_ts = ts1;
    c.commit_ts = cts;
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
          cr.status == wire_cls::STATUS_OK, "commit ov");
    wire_cls::RollbackOp rb;
    rb.keys = {kSeq, ekey(f)};
    rb.start_ts = cts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0 &&
          rr.status == wire_cls::STATUS_OK, "overlapped rollback");
    std::set<std::string> keys;
    CHECK(omap_keys(ioctx, o, keys) == 0, "omap");
    for (const std::string& k : {kSeq, ekey(f)}) {
      wire_cls::TxnValuesOp q;
      q.start_ts = ts1;
      q.keys = {k};
      wire_cls::TxnValuesReply qr;
      CHECK(raw_cls_read(ioctx, o, wire_cls::method::txn_values, q, qr) == 0 &&
            qr.status.at(0) == wire_cls::STATUS_COMMITTED, "commit kept on " << k);
      // The record at cts carries the flag.
      std::map<std::string, ceph::bufferlist> vals2;
      char lb[12];
      std::snprintf(lb, sizeof(lb), "%08zx:", k.size());
      char tb[20];
      std::snprintf(tb, sizeof(tb), "%016llx", (unsigned long long)~cts);
      const std::string wk = std::string("W:") + lb + k + ":" + tb;
      CHECK(ioctx.omap_get_vals_by_keys(o, {wk}, &vals2) == 0 && vals2.count(wk), "W " << k);
      wire_cls::WriteRecord w;
      CHECK(wire_cls::wire::decode_full(vals2[wk], w) && w.overlapped_rollback &&
            w.write_type == wire_cls::WRITE_PUT, "overlapped flag on " << k);
    }
    CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == f && vals.back() == "ov",
          "log after overlapped rollback");
  }

  // 1PC bound refusal: nothing written, no numbers taken.
  {
    CHECK(cli.sync_object_max_ts(pool, o) == 0, "sync");
    const uint64_t bts = alloc();
    LogListResult lr;
    CHECK(cli.snapshot_log_list(pool, o, kSeq, 0, 0, lr) == 0 && lr.read_ts > bts,
          "raise max_ts above start_ts");
    wire_cls::PrewriteOp p;
    p.mutations = {seq_mut({"bound"})};
    p.primary = wire_cls::KeyRef{pool, o, kSeq};
    p.start_ts = bts;
    p.try_one_pc = true;
    p.refuse_one_pc_bound = true;
    p.max_commit_ts = bts + 1;
    CHECK(obj_state(ioctx, o, s0) == 0, "state");
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
          rep.status == wire_cls::STATUS_ONE_PC_BOUND && rep.add_results.empty(),
          "bound refusal: " << int(rep.status));
    CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), "bound refusal wrote something");
  }

  // Group-form locks: an older decoder (max struct_v 1) fails on them; the
  // replies clients get carry no group fields; an unknown stored lock type is
  // an error wherever a lock is resolved.
  {
    ts = alloc();
    CHECK(prewrite(ts, {"g1"}, 600000, rep) == 0 && rep.status == wire_cls::STATUS_OK, "lock g");
    const uint64_t f = rep.add_results.at(0);
    for (const std::string& k : {kSeq, ekey(f)}) {
      char lb[12];
      std::snprintf(lb, sizeof(lb), "%08zx:", k.size());
      const std::string lk = std::string("L:") + lb + k;
      std::map<std::string, ceph::bufferlist> lv;
      CHECK(ioctx.omap_get_vals_by_keys(o, {lk}, &lv) == 0 && lv.count(lk), "L " << k);
      auto it = lv[lk].cbegin();
      bool old_ok = wire_cls::wire::decode_envelope(
          it, 1, [](uint8_t, ceph::bufferlist::const_iterator&) { return true; });
      CHECK(!old_ok, "an older decoder accepts the group lock on " << k);
      wire_cls::LockRecord full;
      CHECK(wire_cls::wire::decode_full(lv[lk], full) &&
            full.seq_role == (k == kSeq ? wire_cls::SEQ_HEAD : wire_cls::SEQ_ENTRY), "role");
      wire_cls::GetLockOp gl;
      gl.key = k;
      gl.start_ts = ts;
      wire_cls::GetLockReply gr;
      CHECK(raw_cls_read(ioctx, o, wire_cls::method::get_lock, gl, gr) == 0 &&
            gr.lock.seq_role == wire_cls::SEQ_NONE, "get_lock reply carries group fields");
      ceph::bufferlist enc;
      gr.lock.encode(enc);
      CHECK(enc[0] == 1, "get_lock reply lock is not v1");
    }
    wire_cls::RollbackOp rb;
    rb.keys = {kSeq};
    rb.start_ts = ts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0, "rollback g");

    // Unknown lock type 9 on key "u".
    const uint64_t uts = alloc();
    wire_cls::LockRecord ul;
    ul.primary = wire_cls::KeyRef{pool, o, "u"};
    ul.start_ts = uts;
    ul.ttl_ms = 1;
    ul.created_ms = 1;
    ul.lock_type = 9;
    ul.min_commit_ts = uts + 1;
    ceph::bufferlist ubl;
    ul.encode(ubl);
    const std::string ulk = "L:00000001:u";
    CHECK(ioctx.omap_set(o, {{ulk, ubl}}) == 0, "plant unknown lock");
    wire_cls::CommitOp c;
    c.keys = {"u"};
    c.start_ts = uts;
    c.commit_ts = alloc();
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == -EIO, "commit unknown");
    rb.keys = {"u"};
    rb.start_ts = uts;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == -EIO, "rollback unknown");
    wire_cls::ResolveLockOp rl;
    rl.key = "u";
    rl.start_ts = uts;
    wire_cls::ResolveLockReply rlr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::resolve_lock, rl, rlr) == -EIO,
          "resolve_lock rollback unknown");
    rl.commit_ts = alloc();
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::resolve_lock, rl, rlr) == -EIO,
          "resolve_lock commit unknown");
    wire_cls::CheckTxnStatusOp ct;
    ct.key = "u";
    ct.start_ts = uts;
    ct.current_ts = alloc();
    wire_cls::CheckTxnStatusReply ctr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::check_txn_status, ct, ctr) == -EIO,
          "check_txn_status expiry of unknown");
    CHECK(ioctx.omap_rm_keys(o, {ulk}) == 0, "remove planted lock");
  }
  std::cout << "  PASS T39: re-sent prewrites, rollback and reuse, group commit / rollback / "
               "resolve_lock / expiry from either key, entry-key lock conflict, overlapped "
               "rollback on both keys, group locks fail older decoders, unknown lock types -EIO\n";
  return 0;
}

// T40: 16 concurrent single-object appenders (1PC): no aborts, dense numbers,
// every value once, results distinct; a stalled 2PC appender (raw prewrite,
// commit 300 ms later, new commit_ts when a reader pushed it), a cursor
// consumer, a trimmer and a plain scan reader (two scans per snapshot) run
// meanwhile.
int test_seq_concurrency(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t40.log";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_one(cli, pool, o, "w", "y") == 0, "warm");
  constexpr int kThreads = 16, kPer = 15, kStalled = 4;
  constexpr uint64_t kTotal = kThreads * kPer + kStalled;
  std::atomic<int> fails{0}, one_pc{0}, waited{0}, writers_left{kThreads + 1};
  std::mutex mu;
  std::set<uint64_t> firsts;
  std::vector<std::thread> th;
  for (int i = 0; i < kThreads; ++i) {
    th.emplace_back([&, i]() {
      for (int j = 0; j < kPer; ++j) {
        uint64_t f = 0;
        TxnStats st;
        const std::string v = std::to_string(i) + ":" + std::to_string(j);
        const auto a0 = std::chrono::steady_clock::now();
        if (append_vals(cli, pool, o, {v}, &f, &st) != 0) {
          fails++;
          continue;
        }
        if (st.used_one_pc) one_pc++;
        // Slower than 150 ms: it met the stalled appender's lock.
        if (std::chrono::steady_clock::now() - a0 > std::chrono::milliseconds(150)) waited++;
        {
          std::lock_guard<std::mutex> lk(mu);
          if (!firsts.insert(f).second) fails += 1000;
        }
        // Paced so that the consumer, trimmer, scanner and stalled appender
        // overlap the writers.
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
      }
      writers_left--;
    });
  }
  // Stalled 2PC appender: holds the sequence lock (and its entry lock) for
  // 300 ms; readers meet it and push its min_commit_ts.
  std::atomic<int> stall_err{0}, stall_expired{0}, stall_locked{0}, stall_overlap{0};
  std::string stall_msg;
  std::thread staller([&]() {
    for (int j = 0; j < kStalled && !stall_err; ++j) {
      std::this_thread::sleep_for(std::chrono::milliseconds(j ? 100 : 20));
      uint64_t ts = 0;
      if (cli.tso_client()->alloc_ts(ts) != 0) { stall_err++; stall_msg = "alloc"; break; }
      wire_cls::PrewriteOp p;
      p.mutations = {seq_mut({"s:" + std::to_string(j)})};
      p.primary = wire_cls::KeyRef{pool, o, kSeq};
      p.start_ts = ts;
      p.ttl_ms = 20000;
      wire_cls::PrewriteReply pr;
      int a = 0;
      for (;; ++a) {
        pr = {};
        int r = raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, pr);
        if (r == 0 && pr.status == wire_cls::STATUS_OK) break;
        if (r == 0 && pr.status == wire_cls::STATUS_LOCKED && a < 400) {
          // A 1PC appender's lock exists only within one call: this is a
          // fallback lock; wait for it.
          stall_locked++;
          std::this_thread::sleep_for(std::chrono::milliseconds(5));
          continue;
        }
        stall_err++;
        stall_msg = "prewrite r=" + std::to_string(r) + " st=" + std::to_string(pr.status);
        break;
      }
      if (stall_err) break;
      if (pr.add_results.size() != 1) { stall_err++; stall_msg = "no result"; break; }
      {
        std::lock_guard<std::mutex> lk(mu);
        if (!firsts.insert(static_cast<uint64_t>(pr.add_results[0])).second) fails += 1000;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(300));
      if (writers_left.load() > 1) stall_overlap++; // 1PC appenders still running
      for (a = 0;; ++a) {
        wire_cls::CommitOp c;
        c.keys = {kSeq};
        c.start_ts = ts;
        if (cli.tso_client()->alloc_ts(c.commit_ts) != 0) { stall_err++; stall_msg = "alloc"; break; }
        wire_cls::CommitReply cr;
        int r = raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr);
        if (r == 0 && cr.status == wire_cls::STATUS_OK) break;
        if (r == 0 && cr.status == wire_cls::STATUS_COMMIT_TS_EXPIRED && a < 20) {
          stall_expired++;
          continue;
        }
        stall_err++;
        stall_msg = "commit r=" + std::to_string(r) + " st=" + std::to_string(cr.status);
        break;
      }
    }
    writers_left--;
  });
  // Cursor consumer: reads after its cursor; numbers consecutive unless the
  // trim point passed the cursor. Remembers what it read for each number.
  std::map<uint64_t, std::string> consumed_vals;
  std::atomic<int> consumer_err{0}, consumed{0}, scan_err{0}, scans{0}, skipped{0};
  std::string consumer_msg;
  std::thread consumer([&]() {
    uint64_t cursor = 0;
    for (;;) {
      const bool final_pass = writers_left.load() == 0;
      LogListResult lr;
      // Slow on purpose, so that trims overtake the cursor.
      if (!final_pass) std::this_thread::sleep_for(std::chrono::milliseconds(30));
      int r = cli.snapshot_log_list(pool, o, kSeq, cursor, final_pass ? 50 : 3, lr);
      if (r < 0) { consumer_err++; consumer_msg = "r=" + std::to_string(r); return; }
      uint64_t expect = std::max(cursor, lr.trimmed_through) + 1;
      if (lr.trimmed_through > cursor) skipped += lr.trimmed_through - cursor;
      for (const auto& e : lr.entries) {
        if (e.seq != expect++) { consumer_err++; consumer_msg = "gap at " + std::to_string(e.seq); return; }
        consumed_vals[e.seq] = e.value.to_str();
        consumed++;
      }
      if (!lr.entries.empty()) cursor = lr.entries.back().seq;
      else cursor = std::max(cursor, lr.trimmed_through);
      if (lr.entries.empty() && !lr.more && cursor != lr.last) {
        consumer_err++; consumer_msg = "stuck"; return;
      }
      if (final_pass && !lr.more) {
        if (cursor != kTotal) { consumer_err++; consumer_msg = "end " + std::to_string(cursor); }
        return;
      }
    }
  });
  // Trimmer: trims to last - 5 every 20 ms.
  std::atomic<int> trims{0}, trim_err{0};
  std::thread trimmer([&]() {
    while (writers_left.load() > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      int r = cli.run([&](Txn& t) -> int {
        std::vector<LogEntry> es;
        uint64_t l = 0, tr = 0;
        int rr = t.log_list(pool, o, kSeq, 0, 0, es, l, tr);
        if (rr < 0) return rr;
        if (l <= 5) return 0;
        return t.log_trim(pool, o, kSeq, l - 5);
      });
      if (r == 0) trims++; else trim_err++;
    }
  });
  // Plain scan reader: one read-only transaction reads the log and scans
  // the prefix twice; the scan must hold every number in (trim, last] and
  // none above last, and both scans must be equal (repeatable read).
  std::atomic<int> rescans{0};
  std::thread scanner([&]() {
    while (writers_left.load() > 0) {
      std::unique_ptr<Txn> t;
      TxnOptions ro;
      ro.read_only = true;
      if (cli.begin(t, ro) != 0) { scan_err++; return; }
      std::vector<LogEntry> es;
      uint64_t l = 0, tr = 0;
      if (t->log_list(pool, o, kSeq, 0, 0, es, l, tr) != 0) { scan_err++; return; }
      auto scan_all = [&](std::map<uint64_t, std::string>& out) -> int {
        std::map<std::string, ceph::bufferlist> items;
        std::string after;
        for (;;) {
          bool more = false;
          if (t->scan(pool, o, kPfx, items, 100, after, &more) != 0) return -1;
          for (auto& [k, v] : items) {
            uint64_t n = 0;
            if (!wire_cls::parse_seq_entry_key(kPfx, k, n)) return -1;
            out[n] = v.to_str();
            after = k;
          }
          if (!more) return 0;
        }
      };
      std::map<uint64_t, std::string> first_scan, second_scan;
      if (scan_all(first_scan) != 0) { scan_err++; return; }
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      if (scan_all(second_scan) != 0 || second_scan != first_scan) { scan_err++; return; }
      rescans++;
      std::set<uint64_t> nums;
      for (auto& kv : first_scan) nums.insert(kv.first);
      for (uint64_t n = tr + 1; n <= l; ++n) {
        if (!nums.count(n)) { scan_err++; return; }
      }
      if (!nums.empty() && *nums.rbegin() > l) { scan_err++; return; }
      scans++;
    }
  });
  for (auto& t : th) t.join();
  staller.join();
  consumer.join();
  trimmer.join();
  scanner.join();
  CHECK(fails == 0, fails << " appends failed or repeated a number");
  CHECK(stall_err == 0, "stalled appender: " << stall_msg);
  CHECK(stall_overlap >= 2 && waited > 0, "stalled locks overlapped the appenders "
        << stall_overlap << " times, " << waited << " appends waited");
  CHECK(consumer_err == 0, "consumer: " << consumer_msg);
  CHECK(scan_err == 0, "scan reader saw an inconsistent snapshot");
  CHECK(trim_err == 0 && trims > 0, "trims " << trims << " errors " << trim_err);
  std::vector<std::string> vals;
  uint64_t last = 0, trimmed = 0;
  CHECK(read_log(cli, pool, o, vals, last, trimmed) == 0 && last == kTotal,
        "last " << last);
  CHECK(firsts.size() == kTotal && *firsts.begin() == 1 &&
        *firsts.rbegin() == kTotal, "results not 1..N");
  // Every value exactly once: read all entries by get (also the trimmed ones,
  // not yet collected).
  std::set<std::string> seen;
  for (uint64_t n = 1; n <= last; ++n) {
    ceph::bufferlist bl;
    bool found = false;
    CHECK(cli.snapshot_get(pool, o, ekey(n), bl, found) == 0 && found, "entry " << n);
    CHECK(seen.insert(bl.to_str()).second, "value twice: " << bl.to_str());
    auto it = consumed_vals.find(n);
    CHECK(it == consumed_vals.end() || it->second == bl.to_str(),
          "consumer read " << n << " as " << it->second << ", now " << bl.to_str());
  }
  std::cout << "  PASS T40: " << kThreads << " x " << kPer << " appends (" << one_pc
            << " in 1PC, " << waited << " waited for a lock, no aborts) and " << kStalled
            << " stalled 2PC appends (" << stall_overlap << " while appenders ran, " << stall_expired << " new commit_ts after a push, "
            << stall_locked << " prewrite waits), dense; consumer read " << consumed
            << " entries, same content later, and skipped " << skipped << " trimmed ones, "
            << trims << " trims, " << scans << " consistent scan snapshots (" << rescans
            << " repeated)\n";
  (void)ioctx;
  return 0;
}

// T41: trim then GC. Trim never moves backwards and not past the last
// number; GC removes exactly the entries at or below the trim point at its
// safe point (all their records), keeps the rest; the registry is found by
// gc_object; the log reads the same before and after.
int test_seq_trim_gc(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t41.log";
  CHECK(put_one(cli, pool, o, "w", "x") == 0, "warm");
  for (int i = 1; i <= 10; ++i) {
    CHECK(append_vals(cli, pool, o, {"v" + std::to_string(i)}) == 0, "append " << i);
  }
  auto trim = [&](uint64_t through) {
    return cli.run([&](Txn& t) -> int { return t.log_trim(pool, o, kSeq, through); });
  };
  CHECK(trim(6) == 0, "trim 6");
  CHECK(trim(3) == 0, "trim backwards is a no-op");
  CHECK(trim(11) == -ERANGE, "trim past last");
  int64_t tv = 0;
  CHECK(read_i64(cli, pool, o, kTrimK, tv) == 0 && tv == 6, "trim key " << tv);
  {
    // Two concurrent trims conflict on the trim key: the later one aborts.
    std::unique_ptr<Txn> a, b;
    CHECK(cli.begin(a) == 0 && cli.begin(b) == 0, "begin");
    CHECK(a->log_trim(pool, o, kSeq, 7) == 0 && b->log_trim(pool, o, kSeq, 8) == 0, "buffer");
    CHECK(b->commit() == 0, "b commits");
    int r = a->commit();
    CHECK(r == -ECANCELED, "a must conflict: " << r);
    // A trim in the transaction hides the entries it trims from its own reads.
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0 && t->log_trim(pool, o, kSeq, 9) == 0, "buffer 9");
    std::vector<LogEntry> es;
    uint64_t l = 0, tr = 0;
    CHECK(t->log_list(pool, o, kSeq, 0, 10, es, l, tr) == 0 && tr == 9 && es.size() == 1 &&
          es[0].seq == 10, "own trim seen: " << tr);
    t->abort();
  }
  // A raw 2PC append committed before the safe point, re-sent after GC: the
  // same numbers (the sequence key's record is kept); a new prewrite that old
  // is refused.
  uint64_t old_ts = 0;
  wire_cls::PrewriteOp oldp;
  {
    CHECK(cli.tso_client()->alloc_ts(old_ts) == 0, "alloc");
    oldp.mutations = {seq_mut({"v11"})};
    oldp.primary = wire_cls::KeyRef{pool, o, kSeq};
    oldp.start_ts = old_ts;
    oldp.ttl_ms = 600000;
    wire_cls::PrewriteReply pr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, oldp, pr) == 0 &&
          pr.status == wire_cls::STATUS_OK && pr.add_results == std::vector<int64_t>({11}),
          "raw append 11");
    wire_cls::CommitOp c;
    c.keys = {kSeq};
    c.start_ts = old_ts;
    CHECK(cli.tso_client()->alloc_ts(c.commit_ts) == 0, "alloc");
    wire_cls::CommitReply cr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::commit, c, cr) == 0 &&
          cr.status == wire_cls::STATUS_OK, "commit 11");
  }
  uint64_t stale_ts = 0;
  CHECK(cli.tso_client()->alloc_ts(stale_ts) == 0, "alloc stale");
  std::vector<std::string> before;
  uint64_t last = 0, trimmed = 0;
  CHECK(read_log(cli, pool, o, before, last, trimmed) == 0 && trimmed == 8 && last == 11 &&
        before == std::vector<std::string>({"v9", "v10", "v11"}), "before gc");
  std::set<std::string> keys;
  CHECK(omap_keys(ioctx, o, keys) == 0 && keys.count("K:" + ekey(1)) && keys.count("R:" + kSeq),
        "entries and registry present");
  uint64_t sp = 0;
  CHECK(cli.tso_client()->alloc_ts(sp) == 0, "alloc sp");
  // A reader above the safe point but below a later trim (to 9): GC must
  // only remove what was trimmed as of the safe point, so it still finds 9.
  sleep_until_wall_ms((sp >> 18) + 6000);
  std::unique_ptr<Txn> mid;
  {
    TxnOptions ro;
    ro.read_only = true;
    CHECK(cli.begin(mid, ro) == 0, "mid reader");
  }
  CHECK(trim(9) == 0, "trim 9 after the safe point");
  wait_collectable(sp);
  wire_cls::GcObjectOp g;
  g.safe_point = sp;
  g.max_keys = 1000;
  wire_cls::GcObjectReply gr;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::gc_object, g, gr) == 0 &&
        gr.status == wire_cls::STATUS_OK, "gc_object");
  CHECK(omap_keys(ioctx, o, keys) == 0, "omap");
  for (uint64_t n = 1; n <= 10; ++n) {
    const bool present = keys.count("K:" + ekey(n)) > 0;
    CHECK(present == (n > 8), "entry " << n << (present ? " kept" : " removed"));
    // (entry 11 is checked by the reads below)
    size_t recs = 0;
    for (const auto& k : keys) {
      if (k.find(ekey(n)) != std::string::npos) recs++;
    }
    CHECK(n > 8 || recs == 0, "records of entry " << n << " left: " << recs);
  }
  {
    std::vector<LogEntry> es;
    uint64_t l = 0, tr = 0;
    int r = mid->log_list(pool, o, kSeq, 0, 100, es, l, tr);
    CHECK(r == 0 && tr == 8 && l == 11 && es.size() == 3 && es[0].seq == 9,
          "reader between safe point and trim: r=" << r << " trimmed " << tr << " n=" << es.size());
  }
  std::vector<std::string> after;
  CHECK(read_log(cli, pool, o, after, last, trimmed) == 0 && trimmed == 9 &&
        after == std::vector<std::string>({"v10", "v11"}), "after gc");
  {
    wire_cls::PrewriteReply pr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, oldp, pr) == 0 &&
          pr.status == wire_cls::STATUS_ALREADY_COMMITTED &&
          pr.add_results == std::vector<int64_t>({11}), "re-sent below the safe point: "
          << int(pr.status));
    wire_cls::PrewriteOp np = oldp;
    np.start_ts = stale_ts;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, np, pr) == 0 &&
          (pr.status == wire_cls::STATUS_TXN_TOO_OLD ||
           pr.status == wire_cls::STATUS_BELOW_GC_SAFE_POINT), "fence: " << int(pr.status));
  }
  CHECK(append_vals(cli, pool, o, {"v12"}) == 0, "append after gc");
  CHECK(read_log(cli, pool, o, after, last, trimmed) == 0 && last == 12 &&
        after == std::vector<std::string>({"v10", "v11", "v12"}), "log after gc and append");
  std::cout << "  PASS T41: trim monotone (no-op backwards, -ERANGE past last, concurrent trims "
               "conflict, own trim visible), GC removed entries 1..8 (trim at the safe point) and "
               "nothing else, a reader between the safe point and a later trim still sees 9, removed "
            << gr.removed_writes << " records\n";
  return 0;
}

// T42: two logs on one object. A new log whose keys overlap an existing
// log's (equal or nested prefixes, a sequence or trim key under the other's
// prefix, either way round, or a sequence or trim key equal to the other's)
// is refused with -EINVAL and writes nothing, and so is such a pair of new
// logs in one op; logs with disjoint layouts coexist; an append and a trim of
// the same log commit together; a re-sent creating prewrite gets its answer.
int test_seq_layouts(Client& cli, librados::IoCtx& ioctx, const std::string& pool) {
  const std::string o = "t42.logs";
  CHECK(put_one(cli, pool, o, "w", "x") == 0 && put_one(cli, pool, o, "w", "y") == 0, "warm");
  auto app = [&](const std::string& seq, const std::string& pfx, const std::string& trim,
                 const std::string& v) {
    std::unique_ptr<Txn> t;
    int r = cli.begin(t);
    if (r < 0) return r;
    ceph::bufferlist bl;
    bl.append(v);
    r = t->append(pool, o, seq, pfx, std::move(bl), trim);
    if (r < 0) return r;
    return t->commit();
  };
  auto list = [&](const std::string& seq, std::vector<std::string>& vals) {
    vals.clear();
    LogListResult lr;
    int r = cli.snapshot_log_list(pool, o, seq, 0, 100, lr);
    for (auto& e : lr.entries) vals.push_back(e.value.to_str());
    return r;
  };
  // Log A: sequence key "sa", entries "a/", trim key "ta".
  CHECK(app("sa", "a/", "ta", "A1") == 0, "log A");
  struct Bad { const char* what; std::string seq, pfx, trim; };
  const std::vector<Bad> bad = {
      {"same prefix", "sb", "a/", "tb"},
      {"prefix under A's", "sb", "a/x", "tb"},
      {"A's prefix under it", "xb", "a", "tb"},
      {"sequence key under A's prefix", "a/sb", "b/", "tb"},
      {"trim key under A's prefix", "sb", "b/", "a/tb"},
      {"A's sequence key under its prefix", "xb", "s", "tb"},
      {"A's trim key under its prefix", "xb", "t", "yb"},
      {"shared trim key", "sb", "b/", "ta"},
      {"trim key is A's sequence key", "sb", "b/", "sa"},
      {"sequence key is A's trim key", "ta", "b/", "tb"},
  };
  for (const auto& b : bad) {
    ObjState s0, s1;
    CHECK(obj_state(ioctx, o, s0) == 0, "state");
    int r = app(b.seq, b.pfx, b.trim, "B");
    CHECK(r == -EINVAL, b.what << ": r=" << r);
    CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), b.what << ": wrote something");
  }
  // Two new logs in one op (raw prewrite, so the class decides): the same
  // rule between them.
  struct BadPair { const char* what; std::string xs, xp, xt, ys, yp, yt; };
  const std::vector<BadPair> bad_pairs = {
      {"in one op: X's trim key under Y's prefix", "sx", "x/", "y/t", "sy", "y/", "ty"},
      {"in one op: shared trim key", "sx", "x/", "tt", "sy", "y/", "tt"},
      {"in one op: X's trim key is Y's sequence key", "sx", "x/", "sy", "sy", "y/", "ty"},
  };
  for (const auto& b : bad_pairs) {
    uint64_t ts = 0;
    CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
    wire_cls::PrewriteOp p;
    wire_cls::PrewriteMutation mx = seq_mut({"X"}, b.xp, b.xt);
    mx.key = b.xs;
    wire_cls::PrewriteMutation my = seq_mut({"Y"}, b.yp, b.yt);
    my.key = b.ys;
    p.mutations = {mx, my};
    p.primary = wire_cls::KeyRef{pool, o, b.xs};
    p.start_ts = ts;
    p.ttl_ms = 600000;
    ObjState s0, s1;
    CHECK(obj_state(ioctx, o, s0) == 0, "state");
    wire_cls::PrewriteReply pr;
    int r = raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, pr);
    CHECK(r == -EINVAL, b.what << ": r=" << r << " st=" << int(pr.status));
    CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), b.what << ": wrote something");
  }
  // Disjoint log B coexists; each log numbers on its own.
  CHECK(app("sb", "b/", "tb", "B1") == 0 && app("sb", "b/", "tb", "B2") == 0, "log B");
  CHECK(app("sa", "a/", "ta", "A2") == 0, "log A again");
  std::vector<std::string> va, vb;
  CHECK(list("sa", va) == 0 && va == std::vector<std::string>({"A1", "A2"}), "log A content");
  CHECK(list("sb", vb) == 0 && vb == std::vector<std::string>({"B1", "B2"}), "log B content");
  // An append plus a trim of the same log (a PUT of its own trim key) in one
  // transaction commits.
  {
    std::unique_ptr<Txn> t;
    ceph::bufferlist bl;
    bl.append("A3");
    CHECK(cli.begin(t) == 0 && t->append(pool, o, "sa", "a/", std::move(bl), "ta") == 0 &&
          t->put(pool, o, "ta", i64_bl(1)) == 0, "append + trim buffered");
    int r = t->commit();
    CHECK(r == 0, "append + trim of the same log in one transaction: r=" << r);
    LogListResult lr;
    CHECK(cli.snapshot_log_list(pool, o, "sa", 0, 100, lr) == 0 && lr.trimmed_through == 1 &&
          lr.last == 3 && lr.entries.size() == 2 && lr.entries[0].value.to_str() == "A2",
          "log A after append + trim: trimmed " << lr.trimmed_through << " last " << lr.last);
  }
  // A creating prewrite (raw, log C) re-sent: same answer, nothing changed.
  uint64_t ts = 0;
  CHECK(cli.tso_client()->alloc_ts(ts) == 0, "alloc");
  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m = seq_mut({"C1"}, "c/", "tc");
  m.key = "sc";
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, o, "sc"};
  p.start_ts = ts;
  p.ttl_ms = 600000;
  wire_cls::PrewriteReply rep;
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && rep.add_results == std::vector<int64_t>({1}),
        "log C lock: " << int(rep.status));
  ObjState s0, s1;
  CHECK(obj_state(ioctx, o, s0) == 0, "state");
  rep = {};
  CHECK(raw_cls_write(ioctx, o, wire_cls::method::prewrite, p, rep) == 0 &&
        rep.status == wire_cls::STATUS_OK && rep.add_results == std::vector<int64_t>({1}),
        "log C re-sent: " << int(rep.status));
  CHECK(obj_state(ioctx, o, s1) == 0 && same_state(s0, s1), "re-send changed something");
  // A log overlapping C (whose append is still only locked) is refused too.
  CHECK(app("sd", "c/", "td", "D") == -EINVAL, "overlap with a locked new log");
  {
    wire_cls::RollbackOp rb;
    rb.keys = {"sc"};
    rb.start_ts = ts;
    wire_cls::RollbackReply rr;
    CHECK(raw_cls_write(ioctx, o, wire_cls::method::rollback, rb, rr) == 0 &&
          rr.status == wire_cls::STATUS_OK, "rollback C");
  }
  std::cout << "  PASS T42: " << bad.size() << " layouts overlapping an existing log and "
            << bad_pairs.size() << " overlapping pairs in one op refused (-EINVAL, nothing "
               "written), disjoint logs coexist, append + own trim in one transaction commits, "
               "re-sent creating prewrite answered\n";
  return 0;
}

// Sequence-log throughput, one JSON line. --bench-log:
//   append     every writer appends one 64-byte entry to one log in a
//              single-object transaction (1PC)
//   put        baseline: every writer puts one 64-byte entry to its own new key
//              "p/<writer>/<n>" on the same object (1PC, no shared key)
//   append2pc  as append, but one transaction in 10 also writes a key on a
//              second object (2PC / Async Commit), the others are 1PC
//   put2pc     baseline for append2pc: put, with the same 1-in-10 second object
int bench_log(Client& cli, const Args& args) {
  const std::string& pool = args.pool;
  const std::string& m = args.bench_log;
  const bool app = m == "append" || m == "append2pc";
  const bool two = m == "append2pc" || m == "put2pc";
  if (!app && m != "put" && m != "put2pc") return 2;
  const std::string oid = "benchlog." + m + "." + std::to_string(wall_ms_now());
  const std::string oid2 = oid + ".other";
  CHECK(put_i64(cli, pool, oid, "init", 0) == 0 && put_i64(cli, pool, oid2, "init", 0) == 0,
        "init");
  (void)cli.sync_object_max_ts(pool, oid);
  (void)cli.sync_object_max_ts(pool, oid2);
  const std::string payload(64, 'x');
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> commits{0}, aborts{0}, errors{0}, one_pc{0}, multi{0}, waited{0};
  std::vector<std::thread> th;
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < args.bench_writers; ++i) {
    th.emplace_back([&, i]() {
      uint64_t n = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        ++n;
        std::unique_ptr<Txn> t;
        if (cli.begin(t) != 0) { errors++; continue; }
        ceph::bufferlist v;
        v.append(payload);
        int r = app ? t->append(pool, oid, "seq", "e/", v)
                    : t->put(pool, oid, "p/" + std::to_string(i) + "/" + std::to_string(n), v);
        const bool second = two && n % 10 == 0;
        if (r == 0 && second) r = t->put(pool, oid2, "w" + std::to_string(i), i64_bl(int64_t(n)));
        if (r == 0) r = t->commit();
        if (r == 0) {
          commits++;
          if (second) multi++;
          const TxnStats& st = t->stats();
          if (st.used_one_pc) one_pc++;
          if (st.locks_resolved > 0 || st.retries > 0) waited++;
        } else if (t->stats().outcome == TxnOutcome::ABORTED && r == -ECANCELED) {
          aborts++;
        } else {
          errors++;
        }
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::seconds(args.bench_seconds));
  stop = true;
  for (auto& t : th) t.join();
  const double secs =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  if (app) {
    LogListResult lr;
    CHECK(cli.snapshot_log_list(pool, oid, "seq", 0, 1, lr) == 0 && lr.last == commits.load(),
          "log last " << lr.last << " commits " << commits.load());
  }
  const double c = commits.load() ? double(commits.load()) : 1.0;
  std::cout << "{\"bench_log\":\"" << m << "\",\"writers\":" << args.bench_writers
            << ",\"seconds\":" << secs << ",\"commits\":" << commits.load()
            << ",\"commits_per_sec\":" << commits.load() / secs
            << ",\"multi_object\":" << multi.load()
            << ",\"one_pc_share\":" << one_pc.load() / c
            << ",\"waited_on_lock\":" << waited.load()
            << ",\"aborts\":" << aborts.load() << ",\"errors\":" << errors.load() << "}\n";
  return errors.load() ? 1 : 0;
}

// Throughput on one object, one JSON line. --bench-counter:
//   add   every writer adds 1 to one key ("c")
//   put   every writer increments "c" by get + put (retried after a conflict)
//   blind writer i puts to its own key "w<i>" without reading
// --readers R adds R threads doing snapshot_get of "c" in a loop (a fresh
// read_ts each time). Reports commits/s, the share committed in 1PC, the share
// that fell back from 1PC, and why (TxnStats::one_pc_fallback).
int bench_counter(Client& cli, const Args& args) {
  const std::string& pool = args.pool;
  const std::string oid = "bench." + args.bench + "." + std::to_string(wall_ms_now());
  const int mode = args.bench == "add" ? 0 : args.bench == "put" ? 1 : args.bench == "blind" ? 2 : -1;
  if (mode < 0) return 2;
  CHECK(put_i64(cli, pool, oid, "c", 0) == 0 && put_i64(cli, pool, oid, "c", 0) == 0, "init");
  (void)cli.sync_object_max_ts(pool, oid);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> commits{0}, aborts{0}, errors{0}, one_pc{0}, fb_unsynced{0}, fb_bound{0},
      fb_other{0}, reads{0}, waited{0}, fb_waited{0}, bound_retries{0};
  std::vector<std::thread> th;
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < args.bench_writers; ++i) {
    th.emplace_back([&, i]() {
      const std::string own = "w" + std::to_string(i);
      while (!stop.load(std::memory_order_relaxed)) {
        std::unique_ptr<Txn> t;
        if (cli.begin(t) != 0) { errors++; continue; }
        int r = 0;
        if (mode == 0) {
          r = t->add(pool, oid, "c", 1);
        } else if (mode == 1) {
          ceph::bufferlist v;
          bool found = false;
          r = t->get(pool, oid, "c", v, found);
          if (r == 0 && (!found || v.length() != 8)) r = -EIO;
          if (r == 0) r = t->put(pool, oid, "c", i64_bl(wire_cls::decode_add_value(v) + 1));
        } else {
          r = t->put(pool, oid, own, i64_bl(1));
        }
        if (r == 0) r = t->commit();
        if (r == 0) {
          commits++;
          const TxnStats& st = t->stats();
          const bool w = st.locks_resolved > 0 || st.retries > 0;
          bound_retries += st.one_pc_bound_retries;
          if (w) waited++;
          if (!st.used_one_pc && w) fb_waited++;
          if (st.used_one_pc) one_pc++;
          else if (st.one_pc_fallback == 1) fb_unsynced++;
          else if (st.one_pc_fallback == 2) fb_bound++;
          else fb_other++;
        } else if (t->stats().outcome == TxnOutcome::ABORTED && r == -ECANCELED) {
          aborts++;
        } else {
          errors++;
        }
      }
    });
  }
  for (int i = 0; i < args.bench_readers; ++i) {
    th.emplace_back([&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        ceph::bufferlist v;
        bool found = false;
        if (cli.snapshot_get(pool, oid, "c", v, found) == 0) reads++;
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::seconds(args.bench_seconds));
  stop = true;
  for (auto& t : th) t.join();
  const double secs =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  if (mode != 2) {
    int64_t v = 0;
    CHECK(read_i64(cli, pool, oid, "c", v) == 0 && static_cast<uint64_t>(v) == commits.load(),
          "counter " << v << " commits " << commits.load());
  }
  const uint64_t attempts = commits + aborts + errors;
  const double c = commits.load() ? double(commits.load()) : 1.0;
  std::cout << "{\"bench\":\"" << args.bench << "\",\"writers\":" << args.bench_writers
            << ",\"readers\":" << args.bench_readers << ",\"seconds\":" << secs
            << ",\"commits\":" << commits.load()
            << ",\"commits_per_sec\":" << commits.load() / secs
            << ",\"one_pc_share\":" << one_pc.load() / c
            << ",\"fallback_share\":" << (fb_unsynced + fb_bound + fb_other) / c
            << ",\"fb_unsynced\":" << fb_unsynced.load() << ",\"fb_bound\":" << fb_bound.load()
            << ",\"fb_other\":" << fb_other.load()
            << ",\"waited_on_lock\":" << waited.load()
            << ",\"fb_after_wait\":" << fb_waited.load()
            << ",\"bound_retries\":" << bound_retries.load()
            << ",\"aborts\":" << aborts.load() << ",\"errors\":" << errors.load()
            << ",\"abort_rate\":" << (attempts ? double(aborts.load()) / attempts : 0.0)
            << ",\"reads_per_sec\":" << reads.load() / secs << "}\n";
  return 0;
}

// T43: Paged scan_page (start_after + tombstones + RYOW), list_keys tombstone GC,
//      resolve_txn_status after superseding commits, and RADOS pool:namespace support
int test_paged_scan_list_keys_resolve_and_ns(Client& cli, const std::string& pool) {
  const std::string oid = "t43.paged";
  // Seed 7 keys k0..k6, then delete k1, k2, k4 so tombstones sit between live keys.
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin seed");
    for (int i = 0; i < 7; ++i) {
      CHECK(t->put_str(pool, oid, "p/k" + std::to_string(i), "v" + std::to_string(i)) == 0, "put");
    }
    CHECK(t->commit() == 0, "commit seed");
  }
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin del");
    CHECK(t->del(pool, oid, "p/k1") == 0, "del k1");
    CHECK(t->del(pool, oid, "p/k2") == 0, "del k2");
    CHECK(t->del(pool, oid, "p/k4") == 0, "del k4");
    CHECK(t->commit() == 0, "commit del");
  }

  // Page through live keys 2 at a time using start_after
  std::vector<std::string> collected;
  std::string cursor;
  int pages = 0;
  while (true) {
    std::map<std::string, ceph::bufferlist> page;
    ScanOptions sopts;
    sopts.start_after = cursor;
    sopts.max_items = 2;
    ScanResult sres;
    CHECK(cli.snapshot_scan_page(pool, oid, "p/", page, sopts, &sres) == 0, "snapshot_scan_page");
    for (const auto& [k, _] : page) collected.push_back(k);
    ++pages;
    CHECK(pages <= 10, "too many pages");
    if (!sres.truncated) break;
    CHECK(!sres.next_start_after.empty() && sres.next_start_after > cursor, "cursor must advance");
    cursor = sres.next_start_after;
  }
  std::vector<std::string> expected = {"p/k0", "p/k3", "p/k5", "p/k6"};
  CHECK(collected == expected, "paged scan live keys mismatch");

  // RYOW scan_page with buffered insert/delete
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin ryow");
    CHECK(t->put_str(pool, oid, "p/k4", "revived") == 0, "put k4");
    CHECK(t->del(pool, oid, "p/k5") == 0, "del k5");
    std::map<std::string, ceph::bufferlist> page;
    ScanOptions sopts;
    sopts.start_after = "p/k0";
    sopts.max_items = 2;
    ScanResult sres;
    CHECK(t->scan_page(pool, oid, "p/", page, sopts, &sres) == 0, "ryow scan_page");
    CHECK(page.size() == 2 && page.count("p/k3") == 1 && page.count("p/k4") == 1 &&
          page["p/k4"].to_str() == "revived", "ryow page 1 mismatch");
    CHECK(sres.truncated && sres.next_start_after == "p/k4", "ryow cursor mismatch");
    t->abort();
  }

  // list_keys must expose ALL directory keys including deleted tombstones (k1, k2, k4)
  std::vector<std::string> dir_keys;
  bool trunc = false;
  std::string next_k;
  CHECK(cli.list_keys(pool, oid, "p/", "", 100, dir_keys, &trunc, &next_k) == 0, "list_keys");
  CHECK(!trunc && dir_keys.size() == 7, "list_keys must include deleted tombstones before GC");

  // GC every key discovered by list_keys at a fresh safe point, then verify tombstones pruned!
  uint64_t sp = 0;
  CHECK(cli.tso_client()->alloc_ts(sp) == 0, "alloc safe_point");
  wait_collectable(sp);
  for (const auto& k : dir_keys) {
    CHECK(cli.gc_all(pool, oid, k, sp) == 0, "gc_all");
  }
  CHECK(cli.list_keys(pool, oid, "p/", "", 100, dir_keys, &trunc, &next_k) == 0, "list_keys post-gc");
  CHECK(dir_keys == expected, "tombstone K: entries should be pruned after GC");

  // resolve_txn_status after newer transactions supersede the primary key
  uint64_t first_start = 0, first_commit = 0;
  std::string prim_pool, prim_oid, prim_key;
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin first");
    CHECK(t->put_str(pool, oid, "res/key", "v1") == 0, "put v1");
    CHECK(t->commit() == 0, "commit v1");
    first_start = t->stats().start_ts;
    first_commit = t->stats().commit_ts;
    prim_pool = t->stats().primary_pool;
    prim_oid = t->stats().primary_oid;
    prim_key = t->stats().primary_key;
    CHECK(prim_pool == pool && prim_oid == oid && prim_key == "res/key", "primary recorded in stats");
  }
  // Supersede res/key with v2 and v3
  for (const char* v : {"v2", "v3"}) {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin supersede");
    CHECK(t->put_str(pool, oid, "res/key", v) == 0, "put supersede");
    CHECK(t->commit() == 0, "commit supersede");
  }
  TxnOutcome resolved = TxnOutcome::UNKNOWN;
  uint64_t resolved_cts = 0;
  CHECK(cli.resolve_txn_status(prim_pool, prim_oid, prim_key, first_start,
                               resolved, &resolved_cts) == 0, "resolve_txn_status committed");
  CHECK(resolved == TxnOutcome::COMMITTED && resolved_cts == first_commit,
        "must identify committed txn even after superseding commits");

  // Unknown/never-prewritten start_ts resolves to ABORTED
  uint64_t phantom_start = 0;
  CHECK(cli.tso_client()->alloc_ts(phantom_start) == 0, "alloc phantom");
  CHECK(cli.resolve_txn_status(pool, oid, "res/key", phantom_start,
                               resolved, &resolved_cts) == 0, "resolve_txn_status aborted");
  CHECK(resolved == TxnOutcome::ABORTED && resolved_cts == 0, "phantom txn must resolve ABORTED");

  // RADOS pool:namespace isolation
  const std::string ns_pool_a = pool + ":ns_alpha";
  const std::string ns_pool_b = pool + ":ns_beta";
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin ns");
    CHECK(t->put_str(ns_pool_a, "same_oid", "k", "from_alpha") == 0, "put alpha");
    CHECK(t->put_str(ns_pool_b, "same_oid", "k", "from_beta") == 0, "put beta");
    CHECK(t->commit() == 0, "commit ns");
  }
  ceph::bufferlist va, vb;
  bool fa = false, fb = false;
  CHECK(cli.snapshot_get(ns_pool_a, "same_oid", "k", va, fa) == 0 && fa && va.to_str() == "from_alpha",
        "ns_alpha read mismatch");
  CHECK(cli.snapshot_get(ns_pool_b, "same_oid", "k", vb, fb) == 0 && fb && vb.to_str() == "from_beta",
        "ns_beta read mismatch");

  std::cout << "  PASS T43: paged scan_page (start_after + tombstones + RYOW), list_keys GC, "
               "resolve_txn_status, and pool:namespace\n";
  return 0;
}

// T44: get_versions (committed MVCC history in (after_ts, until_ts], tombstones,
//      rollback skip, lock resolution, pagination, GC safe-point -ESTALE, C ABI)
int test_get_versions(Client& cli, librados::IoCtx& ioctx, const Args& args) {
  const std::string& pool = args.pool;
  const std::string oid = "t44.versions";
  const std::string key = "v/s1";

  // 1. Write 3 PUTs (including one large non-short value > 256B), 1 DELETE, 1 final PUT,
  //    and interleave an explicit rollback record on `key` to ensure rollbacks are skipped.
  const std::string big_val(600, 'B');
  std::vector<std::pair<uint64_t, std::pair<bool, std::string>>> expected;
  auto do_put = [&](const std::string& v) -> int {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin put");
    CHECK(t->put_str(pool, oid, key, v) == 0, "put");
    CHECK(t->commit() == 0, "commit put");
    expected.push_back({t->stats().commit_ts, {false, v}});
    return 0;
  };
  if (do_put("r1")) return 1;
  if (do_put("r2")) return 1;
  if (do_put(big_val)) return 1;
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin del");
    CHECK(t->del(pool, oid, key) == 0, "del");
    CHECK(t->commit() == 0, "commit del");
    expected.push_back({t->stats().commit_ts, {true, ""}});
  }
  // Inject a rolled-back prewrite directly on `key` — must NOT appear in get_versions!
  {
    uint64_t rb_ts = 0;
    CHECK(cli.tso_client()->alloc_ts(rb_ts) == 0, "alloc rb_ts");
    wire_cls::PrewriteOp pop;
    pop.primary = {pool, oid, key};
    pop.start_ts = rb_ts;
    pop.ttl_ms = 5;
    wire_cls::PrewriteMutation m;
    m.key = key;
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("ghost");
    pop.mutations.push_back(m);
    wire_cls::PrewriteReply prep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, prep) == 0 &&
          prep.status == wire_cls::STATUS_OK, "prewrite rb");
    wire_cls::RollbackOp rop;
    rop.keys = {key};
    rop.start_ts = rb_ts;
    wire_cls::RollbackReply rrep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::rollback, rop, rrep) == 0, "rollback");
  }
  if (do_put("r5")) return 1;

  uint64_t until_ts = 0;
  CHECK(cli.tso_client()->alloc_read_ts(until_ts) == 0, "alloc until_ts");

  // 2. Full range read in ascending commit_ts order
  std::vector<KeyVersion> vers;
  bool has_more = true;
  CHECK(cli.get_versions(pool, oid, key, 0, until_ts, 100, vers, &has_more) == 0,
        "get_versions full");
  CHECK(!has_more && vers.size() == expected.size(),
        "expected " << expected.size() << " versions, got " << vers.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    CHECK(vers[i].commit_ts == expected[i].first, "commit_ts mismatch at " << i);
    CHECK(vers[i].is_delete == expected[i].second.first, "is_delete mismatch at " << i);
    if (!vers[i].is_delete) {
      CHECK(vers[i].value.to_str() == expected[i].second.second, "value mismatch at " << i);
    }
  }

  // 3. Forward pagination with max_versions = 2
  std::vector<uint64_t> paged_cts;
  uint64_t cursor = 0;
  int pages = 0;
  while (true) {
    std::vector<KeyVersion> page;
    bool more = false;
    CHECK(cli.get_versions(pool, oid, key, cursor, until_ts, 2, page, &more) == 0,
          "get_versions page");
    for (const auto& kv : page) paged_cts.push_back(kv.commit_ts);
    ++pages;
    CHECK(pages <= 10, "too many pages");
    if (!more) break;
    CHECK(!page.empty() && page.back().commit_ts > cursor, "cursor must advance");
    cursor = page.back().commit_ts;
  }
  CHECK(paged_cts.size() == expected.size(), "paged count mismatch");
  for (size_t i = 0; i < expected.size(); ++i) {
    CHECK(paged_cts[i] == expected[i].first, "paged commit_ts mismatch at " << i);
  }

  // 4. Blocking expired lock with start_ts <= until_ts must be resolved before returning!
  {
    uint64_t lk_ts = 0;
    CHECK(cli.tso_client()->alloc_ts(lk_ts) == 0, "alloc lk_ts");
    wire_cls::PrewriteOp pop;
    pop.primary = {pool, oid, key};
    pop.start_ts = lk_ts;
    pop.ttl_ms = 5;
    wire_cls::PrewriteMutation m;
    m.key = key;
    m.lock_type = wire_cls::LOCK_PUT;
    m.value.append("uncommitted_crashed");
    pop.mutations.push_back(m);
    wire_cls::PrewriteReply prep;
    CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, prep) == 0 &&
          prep.status == wire_cls::STATUS_OK, "raw prewrite blocking lock");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    uint64_t after_lock_ts = 0;
    CHECK(cli.tso_client()->alloc_read_ts(after_lock_ts) == 0, "alloc after_lock_ts");
    std::vector<KeyVersion> post_vers;
    CHECK(cli.get_versions(pool, oid, key, 0, after_lock_ts, 100, post_vers) == 0,
          "get_versions must resolve blocking expired lock");
    CHECK(post_vers.size() == expected.size(),
          "rolled-back lock must not add a version");
  }

  // 5. C ABI rados_percolator_get_versions round-trip
  {
    rados_t cluster = nullptr;
    CHECK(::rados_create(&cluster, "admin") == 0, "c rados_create");
    CHECK(::rados_conf_read_file(cluster, args.conf.empty() ? nullptr : args.conf.c_str()) == 0,
          "c conf_read_file");
    if (!args.keyring.empty()) {
      (void)::rados_conf_set(cluster, "keyring", args.keyring.c_str());
    }
    CHECK(::rados_connect(cluster) == 0, "c rados_connect");
    rados_percolator_client_options_t copts;
    ::rados_percolator_client_options_init(&copts);
    copts.tso_domain = args.tso_domain.c_str();
    rados_percolator_client_t ccli = nullptr;
    CHECK(::rados_percolator_client_create(cluster, &copts, &ccli) == 0, "c client_create");

    rados_percolator_version_t* cvers = nullptr;
    size_t ccount = 0;
    int cmore = 0;
    CHECK(::rados_percolator_get_versions(
              ccli, pool.c_str(), oid.c_str(), key.c_str(),
              expected[0].first, until_ts, 2, &cvers, &ccount, &cmore) == 0,
          "c get_versions");
    CHECK(ccount == 2 && cmore == 1 && cvers[0].commit_ts == expected[1].first &&
          cvers[1].commit_ts == expected[2].first,
          "c get_versions page mismatch");
    ::rados_percolator_free_versions(cvers, ccount);
    ::rados_percolator_client_destroy(ccli);
    ::rados_shutdown(cluster);
  }

  // 6. GC advancing G:safe_point causes get_versions(after_ts < gc_sp) to fail with -ESTALE
  {
    const uint64_t sp = expected[2].first;
    wait_collectable(sp);
    GcStats gst;
    CHECK(cli.gc_all(pool, oid, key, sp, &gst) == 0 && gst.removed_writes > 0, "gc_all");
    std::vector<KeyVersion> stale_vers;
    int sr = cli.get_versions(pool, oid, key, expected[0].first, until_ts, 100, stale_vers);
    CHECK(sr == -ESTALE, "get_versions below gc_safe_point must return -ESTALE, got " << sr);
    // Reading strictly after sp still succeeds!
    std::vector<KeyVersion> fresh_vers;
    CHECK(cli.get_versions(pool, oid, key, sp, until_ts, 100, fresh_vers) == 0 &&
          fresh_vers.size() == 2,
          "get_versions above gc_safe_point must succeed");
  }

  std::cout << "  PASS T44: get_versions (ascending history, large values, tombstones, rollback skip, "
               "pagination, lock resolution, C ABI, GC -ESTALE)\n";
  return 0;
}

// T45: scan_locks prefix filtering, C ABI, and targeted 1PC-vs-scan_locks max_ts race test.
// Verifies that scan_locks raises the object's Concurrency Manager max_ts to read_ts
// in the SAME OSD op, so no racing 1PC append can ever commit at or below a resolved
// timestamp already promised by scan_locks.
int test_scan_locks_and_one_pc_max_ts_race(Client& cli, librados::IoCtx& ioctx, const Args& args) {
  const std::string& pool = args.pool;
  const std::string oid = "t45.scan_locks";

  // Part A: Prefix filtering ("v/" vs "w/") + C ABI
  {
    uint64_t ts1 = 0, ts2 = 0, ts3 = 0;
    CHECK(cli.tso_client()->alloc_ts(ts1) == 0, "alloc ts1");
    CHECK(cli.tso_client()->alloc_ts(ts2) == 0, "alloc ts2");
    CHECK(cli.tso_client()->alloc_ts(ts3) == 0, "alloc ts3");

    auto place_lock = [&](const std::string& k, uint64_t sts) -> int {
      wire_cls::PrewriteOp pop;
      pop.primary = {pool, oid, k};
      pop.start_ts = sts;
      pop.ttl_ms = 5000;
      wire_cls::PrewriteMutation m;
      m.key = k;
      m.lock_type = wire_cls::LOCK_PUT;
      m.value.append("locked");
      pop.mutations.push_back(m);
      wire_cls::PrewriteReply prep;
      CHECK(raw_cls_write(ioctx, oid, wire_cls::method::prewrite, pop, prep) == 0 &&
            prep.status == wire_cls::STATUS_OK, "raw place_lock " << k);
      return 0;
    };
    if (place_lock("v/s1", ts1)) return 1;
    if (place_lock("w/s1", ts2)) return 1;
    if (place_lock("v/s2", ts3)) return 1;

    uint64_t read_ts = 0;
    CHECK(cli.tso_client()->alloc_read_ts(read_ts) == 0, "alloc read_ts");

    std::vector<LockInfo> v_locks;
    CHECK(cli.scan_locks(pool, oid, read_ts, v_locks, "v/") == 0, "scan_locks prefix v/");
    CHECK(v_locks.size() == 2, "expected 2 locks under v/, got " << v_locks.size());
    for (const auto& lk : v_locks) {
      CHECK(lk.key.rfind("v/", 0) == 0, "unexpected non-v/ key: " << lk.key);
      CHECK(lk.primary_pool == pool && lk.primary_oid == oid && lk.primary_key == lk.key,
            "primary mismatch for " << lk.key);
    }

    std::vector<LockInfo> all_locks;
    CHECK(cli.scan_locks(pool, oid, read_ts, all_locks) == 0, "scan_locks all");
    CHECK(all_locks.size() == 3, "expected 3 total locks, got " << all_locks.size());

    // C ABI scan_locks with prefix
    {
      rados_t cluster = nullptr;
      CHECK(::rados_create(&cluster, "admin") == 0, "c rados_create");
      CHECK(::rados_conf_read_file(cluster, args.conf.empty() ? nullptr : args.conf.c_str()) == 0,
            "c conf_read_file");
      if (!args.keyring.empty()) {
        (void)::rados_conf_set(cluster, "keyring", args.keyring.c_str());
      }
      CHECK(::rados_connect(cluster) == 0, "c rados_connect");
      rados_percolator_client_options_t copts;
      ::rados_percolator_client_options_init(&copts);
      copts.tso_domain = args.tso_domain.c_str();
      rados_percolator_client_t ccli = nullptr;
      CHECK(::rados_percolator_client_create(cluster, &copts, &ccli) == 0, "c client_create");

      rados_percolator_lock_info_t* clocks = nullptr;
      size_t ccount = 0;
      int ctrunc = 0;
      CHECK(::rados_percolator_scan_locks(
                ccli, pool.c_str(), oid.c_str(), read_ts, "v/", 100,
                &clocks, &ccount, &ctrunc) == 0, "c scan_locks");
      CHECK(ccount == 2 && ctrunc == 0, "c scan_locks count mismatch");
      ::rados_percolator_free_locks(clocks, ccount);
      ::rados_percolator_client_destroy(ccli);
      ::rados_shutdown(cluster);
    }

    // Clean up test locks via rollback
    for (auto [k, sts] : std::vector<std::pair<std::string, uint64_t>>{
             {"v/s1", ts1}, {"w/s1", ts2}, {"v/s2", ts3}}) {
      wire_cls::RollbackOp rop;
      rop.keys = {k};
      rop.start_ts = sts;
      wire_cls::RollbackReply rrep;
      CHECK(raw_cls_write(ioctx, oid, wire_cls::method::rollback, rop, rrep) == 0, "cleanup rb");
    }
  }

  // Part B: Deterministic 1PC-vs-scan_locks max_ts invariant!
  // A 1PC transaction started at start_ts < T whose prewrite hits the OSD AFTER
  // scan_locks(read_ts=T) MUST commit strictly above T because scan_locks raised
  // the object's Concurrency Manager max_ts to T in the same OSD op.
  const std::string race_oid = "t45.one_pc_race";
  {
    std::unique_ptr<Txn> seed;
    CHECK(cli.begin(seed) == 0 && seed->put_str(pool, race_oid, "v/init", "0") == 0 &&
          seed->commit() == 0, "seed race_oid");
    CHECK(cli.sync_object_max_ts(pool, race_oid) == 0, "sync_object_max_ts");
  }
  {
    std::unique_ptr<Txn> t;
    CHECK(cli.begin(t) == 0, "begin 1pc txn before scan_locks");
    const uint64_t writer_start_ts = t->start_ts();
    CHECK(t->put_str(pool, race_oid, "v/det", "payload") == 0, "buffer 1pc put");

    // Advance TSO well past writer_start_ts and run scan_locks at T
    uint64_t scan_ts = 0;
    for (int i = 0; i < 4; ++i) {
      CHECK(cli.tso_client()->alloc_ts(scan_ts) == 0, "advance tso");
    }
    CHECK(scan_ts > writer_start_ts, "scan_ts must exceed writer_start_ts");

    std::vector<LockInfo> locks;
    CHECK(cli.scan_locks(pool, race_oid, scan_ts, locks, "v/") == 0, "scan_locks deterministic");
    CHECK(locks.empty(), "expected no locks during deterministic 1PC race check");

    // Now commit `t`: even though writer_start_ts < scan_ts, the OSD's max_ts was
    // raised to scan_ts by scan_locks, so commit_ts MUST be strictly > scan_ts!
    CHECK(t->commit() == 0, "commit 1pc txn after scan_locks");
    CHECK(t->stats().commit_ts > scan_ts,
          "INVARIANT VIOLATION: 1PC txn committed at " << t->stats().commit_ts
          << " <= scan_locks read_ts " << scan_ts);
  }

  // Part C: Concurrent multi-threaded 1PC writers racing with scan_locks!
  {
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> one_pc_commits{0};
    std::atomic<uint64_t> total_commits{0};
    std::atomic<uint64_t> violations{0};
    std::mutex barrier_mu;
    uint64_t max_promised_resolved = 0;

    // 4 concurrent writers continuously committing single-object 1PC appends on v/w<i>
    std::vector<std::thread> writers;
    for (int w = 0; w < 4; ++w) {
      writers.emplace_back([&, w]() {
        const std::string wk = "v/w" + std::to_string(w);
        int seq = 0;
        while (!stop.load(std::memory_order_relaxed)) {
          std::unique_ptr<Txn> t;
          if (cli.begin(t) != 0) continue;
          if (t->put_str(pool, race_oid, wk, std::to_string(++seq)) != 0) continue;
          // Snapshot the highest resolved_ts already promised BEFORE this commit starts!
          uint64_t promised_before_commit = 0;
          {
            std::lock_guard lk(barrier_mu);
            promised_before_commit = max_promised_resolved;
          }
          if (t->commit() == 0) {
            total_commits.fetch_add(1, std::memory_order_relaxed);
            if (t->stats().used_one_pc) {
              one_pc_commits.fetch_add(1, std::memory_order_relaxed);
            }
            if (t->stats().commit_ts <= promised_before_commit) {
              violations.fetch_add(1, std::memory_order_relaxed);
            }
          }
        }
      });
    }

    // Feed thread runs 120 tight scan_locks + get_versions verification rounds
    uint64_t prev_resolved = 0;
    std::map<std::string, uint64_t> seen_max_cts;
    for (int round = 0; round < 120; ++round) {
      uint64_t read_ts = 0;
      CHECK(cli.tso_client()->alloc_read_ts(read_ts) == 0, "feed alloc_read_ts");
      std::vector<LockInfo> locks;
      CHECK(cli.scan_locks(pool, race_oid, read_ts, locks, "v/") == 0, "feed scan_locks");
      uint64_t R = read_ts;
      for (const auto& lk : locks) {
        if (lk.start_ts <= read_ts && lk.start_ts > 0) {
          R = std::min(R, lk.start_ts - 1);
        }
      }
      if (R < prev_resolved) R = prev_resolved;
      {
        std::lock_guard lk(barrier_mu);
        if (R > max_promised_resolved) max_promised_resolved = R;
      }
      // Every version committed after prev_resolved up to R must never appear with
      // commit_ts <= prev_resolved when read later!
      for (int w = 0; w < 4; ++w) {
        const std::string wk = "v/w" + std::to_string(w);
        const uint64_t after = seen_max_cts[wk];
        if (R > after) {
          std::vector<KeyVersion> vers;
          CHECK(cli.get_versions(pool, race_oid, wk, after, R, 1000, vers) == 0,
                "feed get_versions");
          for (const auto& kv : vers) {
            CHECK(kv.commit_ts > prev_resolved || kv.commit_ts <= after,
                  "LATE COMMIT VIOLATION on " << wk << ": commit_ts=" << kv.commit_ts
                  << " <= prev_resolved=" << prev_resolved);
            seen_max_cts[wk] = std::max(seen_max_cts[wk], kv.commit_ts);
          }
        }
      }
      prev_resolved = R;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& th : writers) th.join();

    // Final catch-up pass: check that NO writer produced a late version <= prev_resolved!
    uint64_t final_ts = 0;
    CHECK(cli.tso_client()->alloc_read_ts(final_ts) == 0, "final_ts");
    for (int w = 0; w < 4; ++w) {
      const std::string wk = "v/w" + std::to_string(w);
      const uint64_t after = seen_max_cts[wk];
      std::vector<KeyVersion> tail;
      CHECK(cli.get_versions(pool, race_oid, wk, after, final_ts, 10000, tail) == 0,
            "final get_versions");
      for (const auto& kv : tail) {
        CHECK(kv.commit_ts > prev_resolved,
              "LATE COMMIT ESCAPED RESOLVED_TS on " << wk << ": commit_ts=" << kv.commit_ts
              << " <= prev_resolved=" << prev_resolved);
      }
    }

    CHECK(violations.load() == 0, "1PC commits violated scan_locks max_ts invariant!");
    CHECK(one_pc_commits.load() > 0, "expected real 1PC commits during race test");
    std::cout << "  PASS T45: scan_locks (prefix filter, C ABI, deterministic & concurrent 1PC "
                 "max_ts race: " << total_commits.load() << " commits, "
              << one_pc_commits.load() << " 1PC, 0 violations)\n";
  }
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

  g_rados = &rados;
  const uint64_t horizon_ms = conf_ms("osd_percolator_debug_removal_horizon");
  if (max_txn_age_ms() == 0 || max_txn_age_ms() > 120000 || gc_margin_ms() > 60000 ||
      horizon_ms == 0 || 2 * horizon_ms + 2000 > max_txn_age_ms() + gc_margin_ms()) {
    std::cerr << "This test needs a short osd_percolator_max_txn_age and "
                 "osd_percolator_gc_safety_margin, and osd_percolator_debug_removal_horizon "
                 "set so that GC removes emptied objects in the run that empties them "
                 "(2 x horizon + 2 <= age + margin; seconds, at the global scope), found "
              << max_txn_age_ms() / 1000 << " s, " << gc_margin_ms() / 1000 << " s and "
              << horizon_ms / 1000 << " s\n";
    return 1;
  }

  librados::IoCtx ioctx;
  if (rados.ioctx_create(args.pool.c_str(), ioctx) < 0) {
    std::cerr << "ioctx_create failed\n";
    return 1;
  }

  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  Client cli(&rados, cfg);

  if (!args.bench.empty()) return bench_counter(cli, args);
  if (!args.bench_log.empty()) return bench_log(cli, args);
  auto sel = [&](int n) { return args.only.empty() || args.only.count(n) > 0; };
  int rc = 0;
  if (!rc && sel(1)) rc = test_2pc_and_snapshot_isolation(cli, args.pool);
  if (!rc && sel(2)) rc = test_one_pc_and_idempotent_retry(cli, ioctx, args.pool);
  if (!rc && sel(3)) rc = test_async_commit_parallel(cli, args.pool);
  if (!rc && sel(4)) rc = test_assertions_conflicts_and_scan(cli, args.pool);
  if (!rc && sel(5)) rc = test_crash_lock_recovery(cli, ioctx, args.pool);
  if (!rc && sel(6)) rc = test_non_async_secondary_fallback(cli, ioctx, args.pool);
  if (!rc && sel(7)) rc = test_overlapped_rollback(cli, ioctx, args.pool);
  if (!rc && sel(8)) rc = test_deep_history_and_gc(cli, args.pool);
  if (!rc && sel(9)) rc = test_c_abi(args);
  if (!rc && sel(10)) rc = test_wire_validation(ioctx, args.pool);
  if (!rc && sel(11)) rc = test_adversarial_regressions(cli, ioctx, args);
  if (!rc && sel(12)) rc = test_scan_pagination(cli, args.pool);
  if (!rc && sel(13)) rc = test_gc_lock_resolution(rados, cli, ioctx, args);
  if (!rc && sel(14)) rc = test_lock_ttl_clocks(cli, ioctx, args.pool);
  if (!rc && sel(15)) rc = test_async_status_reply_size(cli, ioctx, args.pool);
  if (!rc && sel(16)) rc = test_reads_above_long_record_chain(cli, ioctx, args.pool);
  if (!rc && sel(17)) rc = test_cm_eviction_keeps_max_ts(cli, ioctx, args.pool);
  if (!rc && sel(18)) rc = test_read_older_than_age_limit(cli, ioctx, args.pool);
  if (!rc && sel(19)) rc = test_gc_stamp_after_raising_age_limit(cli, ioctx, args.pool);
  if (!rc && sel(20)) rc = test_old_txn_cannot_prewrite(cli, ioctx, args.pool);
  if (!rc && sel(21)) rc = test_gc_too_recent_refused(cli, ioctx, args.pool);
  if (!rc && sel(22)) rc = test_gc_run(rados, cli, args);
  if (!rc && sel(26)) rc = test_removal_horizon(rados, cli, args);
  if (!rc && sel(28)) rc = test_gc_idle_object_not_written(rados, cli, args);
  if (!rc && sel(29)) rc = test_too_old_prewrite_retry(cli, ioctx, args.pool);
  if (!rc && sel(30)) rc = test_add_basics(cli, ioctx, args.pool);
  if (!rc && sel(31)) rc = test_add_concurrency(rados, cli, args);
  if (!rc && sel(32)) rc = test_add_retry_and_resolution(cli, ioctx, args.pool);
  if (!rc && sel(33)) rc = test_add_too_old_retry(cli, ioctx, args.pool);
  if (!rc && sel(34)) rc = test_add_gc(cli, args.pool);
  if (!rc && sel(35)) rc = test_one_pc_bound_refusal(rados, cli, ioctx, args);
  if (!rc && sel(36)) rc = test_add_vector(cli, ioctx, args.pool);
  if (!rc && sel(37)) rc = test_run_on_commit(cli, args.pool);
  if (!rc && sel(38)) rc = test_seq_basics(rados, cli, ioctx, args);
  if (!rc && sel(39)) rc = test_seq_class(cli, ioctx, args.pool);
  if (!rc && sel(40)) rc = test_seq_concurrency(cli, ioctx, args.pool);
  if (!rc && sel(41)) rc = test_seq_trim_gc(cli, ioctx, args.pool);
  if (!rc && sel(42)) rc = test_seq_layouts(cli, ioctx, args.pool);
  if (!rc && sel(43)) rc = test_paged_scan_list_keys_resolve_and_ns(cli, args.pool);
  if (!rc && sel(44)) rc = test_get_versions(cli, ioctx, args);
  if (!rc && sel(45)) rc = test_scan_locks_and_one_pc_max_ts_race(cli, ioctx, args);

  if (rc == 0 && args.only.empty()) {
    std::cout << "{\"mode\":\"unit\",\"status\":\"PASS\",\"tests_passed\":45,\"pool\":\""
              << args.pool << "\",\"tso_domain\":\"" << args.tso_domain << "\"}\n";
  }
  return rc;
}
