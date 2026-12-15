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

  if (rc == 0 && args.only.empty()) {
    std::cout << "{\"mode\":\"unit\",\"status\":\"PASS\",\"tests_passed\":35,\"pool\":\""
              << args.pool << "\",\"tso_domain\":\"" << args.tso_domain << "\"}\n";
  }
  return rc;
}
