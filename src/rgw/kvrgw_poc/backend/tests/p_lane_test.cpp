// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@ibm.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// p_lane_test: P: key lanes (plans/P_and_G_refactor.md), against a live FDB.
//   1. Batch: one batch with 10 storage entries writes two P:G keys that share
//      one lane (the batch's lane); the next batch uses the next lane.
//   2. Sweeper: in one lane, more than kSweeperMaxKeys young rows (key
//      timestamp in the future) of all three types plus aged P:O, P:G and
//      P:M rows. The aged rows are promoted (each routed to its own handler),
//      the young rows are untouched. Aged rows in several other lanes
//      (first, middle, last) are reached too.
//
// Needs a healthy FDB cluster and no running frontend (it would claim the
// test's G: entries). scripts/run_backend_fdb_tests.sh p_lane_test runs it.

#include "constants.hpp"
#include "error_codes.hpp"
#include "fdb_latency.hpp"
#include "gc_value.hpp"
#include "gm_value.hpp"
#include "keys.hpp"
#include "kv_store.hpp"
#include "kvrgw_runtime.hpp"
#include "object_value.hpp"
#include "ref_tag.hpp"
#include "service_impl.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <future>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

namespace kvrgw {
namespace {

using Svc = KvRgwServiceImpl;

constexpr size_t kStorageSize = 16384;
constexpr int    kBatchEntries = 10;
constexpr int    kAgedSecs = 100;       // aged rows are this old
constexpr int    kYoungAheadSecs = 3600;  // young rows' key ts is this far ahead
constexpr size_t kYoungRows = kSweeperMaxKeys + 100;
constexpr int    kPromoteTimeoutMs = 30000;

int g_fail = 0;
int g_pass = 0;

void check(bool ok, const std::string &what)
{
  if (ok) {
    ++g_pass;
  } else {
    ++g_fail;
    std::cout << "FAIL " << what << "\n";
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
// Paged scan of the whole P: range. fn(key, value) per row.
template <typename Fn>
bool for_each_p_row(KvStore &store, Fn &&fn)
{
  constexpr int kPage = 1000;
  const auto prefix = make_p_prefix();
  const std::string end = prefix_range_end(prefix.view());
  std::string pos(prefix.view());
  for (;;) {
    auto r = store.range_scan(pos, end, kPage);
    if (!r) {
      return false;
    }
    for (const auto &kvp : *r) {
      fn(std::string_view(kvp.key), std::string_view(kvp.value));
    }
    if (static_cast<int>(r->size()) < kPage) {
      return true;
    }
    pos = r->back().key;
    pos.push_back('\0');
  }
}

RefTag make_ref(uint32_t salt, uint32_t n, uint8_t kind)
{
  uint8_t raw[kRefTagSize] = {};
  std::memcpy(raw, &salt, sizeof(salt));
  std::memcpy(raw + 4, &n, sizeof(n));
  raw[8] = kind;
  RefTag rt;
  rt.load(raw);
  return rt;
}

GcDescriptor make_gc(const RefTag &rt, bucket_id_t bid, uint32_t mtime)
{
  GcDescriptor gc{};
  gc.chunk = ChunkDescriptor(CHUNK_STORAGE, rt, bid);
  gc.object_size = 1;
  gc.mtime = mtime;
  return gc;
}

std::string po_value(const RefTag &rt, bucket_id_t bid, uint32_t mtime)
{
  PoValueBuf buf;
  make_po_value(buf, make_gc(rt, bid, mtime), "obj");
  return std::string(buf.view());
}

std::string group_value(const RefTag &rt0, const RefTag &rt1, bucket_id_t bid,
                        uint32_t mtime)
{
  GroupPoValue gv;
  gv.count = 2;
  gv.created_at_unix = mtime;
  gv.entries[0].gc = make_gc(rt0, bid, mtime);
  gv.entries[0].object_name = "g0";
  gv.entries[1].gc = make_gc(rt1, bid, mtime);
  gv.entries[1].object_name = "g1";
  GroupPoValueBuf buf;
  make_group_po_value(buf, gv);
  return std::string(buf.view());
}

std::string pm_value(uint32_t mtime)
{
  std::string v(kGmHeaderSize, '\0');
  write_gm_header(reinterpret_cast<uint8_t *>(v.data()), GM_MODE_DEEP, mtime);
  return v;
}

using Rows = std::vector<std::pair<std::string, std::string>>;

bool put_rows(KvStore &store, const Rows &rows)
{
  for (size_t i = 0; i < rows.size(); i += 100) {
    auto tr = store.begin_transaction();
    if (!tr) {
      return false;
    }
    for (size_t j = i; j < rows.size() && j < i + 100; ++j) {
      (*tr)->kv_put(rows[j].first, rows[j].second);
    }
    if ((*tr)->commit()) {
      return false;
    }
  }
  return true;
}

bool del_keys(KvStore &store, const std::vector<std::string> &keys)
{
  for (size_t i = 0; i < keys.size(); i += 100) {
    auto tr = store.begin_transaction();
    if (!tr) {
      return false;
    }
    for (size_t j = i; j < keys.size() && j < i + 100; ++j) {
      (*tr)->kv_del(keys[j]);
    }
    if ((*tr)->commit()) {
      return false;
    }
  }
  return true;
}

bool key_present(KvStore &store, std::string_view key)
{
  auto r = store.get(key);
  return r && r->has_value();
}

// ---------------------------------------------------------------------------
// 1. Batch lanes
// ---------------------------------------------------------------------------
struct BatchRows {
  std::vector<uint8_t> lanes;  // one per P: row of the bucket
  int entries{0};
  bool ts_matches_mtime{true};
  std::vector<std::string> keys;
};

// Runs one batch of kBatchEntries storage PUTs with Phase 1 keys left behind
// (fault injected after batch Phase 2) and reads back the bucket's P: rows,
// except the keys in `exclude` (earlier rounds).
BatchRows run_batch(Svc &svc, KvStore &store, tenant_id_t tenant,
                    const std::string &bucket, bucket_id_t bid, int round,
                    const std::set<std::string> &exclude)
{
  svc.err_insertion().set_fixed(FaultType::kAbortAfterBatchPhase2);
  const std::string data(kStorageSize, 'x');
  std::vector<std::future<Svc::PutObjectResult>> futs;
  for (int i = 0; i < kBatchEntries; ++i) {
    const std::string key = "lane-r" + std::to_string(round) + "-" + std::to_string(i);
    futs.push_back(std::async(std::launch::async, [&, key] {
      return svc.put_object(tenant, bucket, key,
                            reinterpret_cast<const uint8_t *>(data.data()),
                            data.size(), "application/octet-stream", data.size(),
                            nullptr, {}, {});
    }));
  }
  for (auto &f : futs) {
    f.get();
  }
  svc.err_insertion().clear(FaultType::kAbortAfterBatchPhase2);

  BatchRows out;
  for_each_p_row(store, [&](std::string_view key, std::string_view value) {
    if (exclude.count(std::string(key))) {
      return;
    }
    if (const auto g = parse_group_po_key(key)) {
      const auto gv = parse_group_po_value_view(value);
      if (gv && gv->count > 0 && gv->entries[0].gc.chunk.get_bucket_id() == bid) {
        out.lanes.push_back(g->lane);
        out.entries += gv->count;
        out.keys.emplace_back(key);
        if (g->ts != gv->entries[0].gc.mtime) out.ts_matches_mtime = false;
      }
    } else if (const auto o = parse_po_key(key)) {
      const auto ov = parse_po_value_view(value);
      if (o->bucket_id == bid && ov) {
        out.lanes.push_back(o->lane);
        out.entries += 1;
        out.keys.emplace_back(key);
        if (o->ts != ov->gc.mtime) out.ts_matches_mtime = false;
      }
    }
  });
  return out;
}

void test_batch_lanes(Svc &svc, KvStore &store, tenant_id_t tenant)
{
  const std::string bucket = "pl-batch-" + std::to_string(getpid());
  if (svc.create_bucket(tenant, bucket) != KVRGW_ERR_OK) {
    check(false, "batch: create_bucket");
    return;
  }
  auto bid = svc.resolve_bucket_id(tenant, bucket);
  if (!bid || !bid->has_value()) {
    check(false, "batch: resolve_bucket_id");
    return;
  }

  auto b1 = run_batch(svc, store, tenant, bucket, **bid, 1, {});
  check(b1.lanes.size() == 2, "batch: 10 storage entries write two P:G keys (got " +
                                  std::to_string(b1.lanes.size()) + ")");
  check(b1.entries == kBatchEntries, "batch: all entries are in a group");
  check(b1.lanes.size() == 2 && b1.lanes[0] == b1.lanes[1],
        "batch: both P: keys share one lane");
  check(b1.ts_matches_mtime, "batch: key timestamp equals the value's mtime");

  const std::set<std::string> round1(b1.keys.begin(), b1.keys.end());
  auto b2 = run_batch(svc, store, tenant, bucket, **bid, 2, round1);
  check(b2.lanes.size() == 2, "batch: second batch wrote two keys (got " +
                                  std::to_string(b2.lanes.size()) + ")");
  check(b2.lanes.size() == 2 && b2.lanes[0] == b2.lanes[1],
        "batch: second batch's keys share one lane");
  if (b1.lanes.size() == 2 && b2.lanes.size() == 2) {
    check(b2.lanes[0] == static_cast<uint8_t>((b1.lanes[0] + 1) % lanes_p()),
          "batch: consecutive batches use consecutive lanes");
  }

  // Leave nothing behind (the sweeper may already have promoted some).
  std::vector<std::string> keys = b1.keys;
  keys.insert(keys.end(), b2.keys.begin(), b2.keys.end());
  del_keys(store, keys);
}

// ---------------------------------------------------------------------------
// 2. Sweeper
// ---------------------------------------------------------------------------
void test_sweeper(Svc &svc, KvStore &store, tenant_id_t tenant)
{
  const std::string bucket = "pl-sweep-" + std::to_string(getpid());
  if (svc.create_bucket(tenant, bucket) != KVRGW_ERR_OK) {
    check(false, "sweeper: create_bucket");
    return;
  }
  auto bid_r = svc.resolve_bucket_id(tenant, bucket);
  if (!bid_r || !bid_r->has_value()) {
    check(false, "sweeper: resolve_bucket_id");
    return;
  }
  const bucket_id_t bid = **bid_r;

  const uint32_t salt = static_cast<uint32_t>(getpid());
  const uint32_t now = static_cast<uint32_t>(now_unix());
  const uint32_t aged = now - kAgedSecs;
  const uint32_t young_ts = now + kYoungAheadSecs;

  constexpr uint8_t kLaneA = 5;
  constexpr uint8_t kLaneB = 77;
  const uint8_t kLaneC = static_cast<uint8_t>(lanes_p() - 1);
  constexpr uint8_t kLaneD = 0;

  Rows rows;
  std::vector<std::string> aged_keys;     // must disappear
  std::vector<std::string> dest_keys;     // must appear
  std::vector<std::string> young_keys;    // must stay
  std::vector<std::string> cleanup_keys;

  auto add_aged_po = [&](uint8_t lane, uint32_t n) {
    const RefTag rt = make_ref(salt, n, 'O');
    KeyBuf k;
    make_po_key(bid, rt.view(), lane, aged, k);
    rows.emplace_back(std::string(k.view()), po_value(rt, bid, aged));
    aged_keys.emplace_back(k.view());
    KeyBuf go;
    make_go_key(kShardCount, kShardId, bid, rt.view(), 1, go);
    dest_keys.emplace_back(go.view());
  };
  auto add_aged_group = [&](uint8_t lane, uint32_t n) {
    const RefTag rt0 = make_ref(salt, n, 'G');
    const RefTag rt1 = make_ref(salt, n + 1, 'G');
    KeyBuf k;
    make_group_po_key(rt0.view(), lane, aged, k);
    rows.emplace_back(std::string(k.view()), group_value(rt0, rt1, bid, aged));
    aged_keys.emplace_back(k.view());
    // Two surviving entries -> one G:G keyed by the first ref_tag.
    dest_keys.emplace_back(make_group_go_key(rt0.view()).view());
  };
  auto add_aged_pm = [&](uint8_t lane, uint32_t n) {
    const RefTag rt = make_ref(salt, n, 'M');
    KeyBuf k;
    make_pm_key(bid, rt.view(), lane, aged, k);
    rows.emplace_back(std::string(k.view()), pm_value(aged));
    aged_keys.emplace_back(k.view());
    KeyBuf gm;
    make_gm_key(bid, rt.view(), gm);
    dest_keys.emplace_back(gm.view());
  };

  // Lane A: aged P:O, P:G and P:M ...
  add_aged_po(kLaneA, 1);
  add_aged_group(kLaneA, 10);
  add_aged_pm(kLaneA, 20);
  // ... and other lanes: first, middle, last.
  add_aged_group(kLaneB, 30);
  add_aged_po(kLaneC, 40);
  add_aged_pm(kLaneD, 50);

  // Lane A: more than kSweeperMaxKeys young rows of all three types. Their
  // key timestamp is in the future but their value mtime is old, so a sweeper
  // that read them would promote them: it must not.
  for (size_t i = 0; i < kYoungRows; ++i) {
    const uint32_t n = 1000 + static_cast<uint32_t>(i) * 2;
    KeyBuf k;
    std::string v;
    switch (i % 3) {
    case 0: {
      const RefTag rt = make_ref(salt, n, 'O');
      make_po_key(bid, rt.view(), kLaneA, young_ts, k);
      v = po_value(rt, bid, aged);
      break;
    }
    case 1: {
      const RefTag rt0 = make_ref(salt, n, 'G');
      const RefTag rt1 = make_ref(salt, n + 1, 'G');
      make_group_po_key(rt0.view(), kLaneA, young_ts, k);
      v = group_value(rt0, rt1, bid, aged);
      break;
    }
    default: {
      const RefTag rt = make_ref(salt, n, 'M');
      make_pm_key(bid, rt.view(), kLaneA, young_ts, k);
      v = pm_value(aged);
      break;
    }
    }
    rows.emplace_back(std::string(k.view()), std::move(v));
    young_keys.emplace_back(k.view());
  }

  if (!put_rows(store, rows)) {
    check(false, "sweeper: seeding rows");
    return;
  }
  cleanup_keys = young_keys;
  cleanup_keys.insert(cleanup_keys.end(), dest_keys.begin(), dest_keys.end());
  cleanup_keys.insert(cleanup_keys.end(), aged_keys.begin(), aged_keys.end());

  // Wait for the aged rows to be promoted.
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(kPromoteTimeoutMs);
  bool all_gone = false;
  while (std::chrono::steady_clock::now() < deadline) {
    all_gone = true;
    for (const auto &k : aged_keys) {
      if (key_present(store, k)) {
        all_gone = false;
        break;
      }
    }
    if (all_gone) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
  }
  check(all_gone, "sweeper: every aged P:O / P:G / P:M row (several lanes) was promoted");
  for (size_t i = 0; i < dest_keys.size(); ++i) {
    check(key_present(store, dest_keys[i]),
          "sweeper: promoted row " + std::to_string(i) + " reached its G: entry");
  }

  // Give the sweeper more passes over the lane, then check the young rows.
  std::this_thread::sleep_for(std::chrono::seconds(3));
  size_t young_left = 0;
  for (const auto &k : young_keys) {
    if (key_present(store, k)) ++young_left;
  }
  check(young_left == young_keys.size(),
        "sweeper: young rows untouched (" + std::to_string(young_left) + "/" +
            std::to_string(young_keys.size()) + ")");

  del_keys(store, cleanup_keys);
  svc.delete_bucket(tenant, bucket);
}

int run(KvRgwRuntime &rt)
{
  Svc &svc = rt.service();
  KvStore &store = rt.store();

  tenant_id_t tenant{};
  bool exists = false;
  auto ec = svc.resolve_tenant("p-lane-test", &exists, &tenant);
  if (ec != KVRGW_ERR_OK || !exists) {
    ec = svc.add_tenant("p-lane-test", &tenant);
    if (ec != KVRGW_ERR_OK) {
      std::cerr << "FAIL: add_tenant ec=" << kvrgw_strerror(ec) << "\n";
      return 1;
    }
  }

  test_batch_lanes(svc, store, tenant);
  test_sweeper(svc, store, tenant);

  std::cout << "\n=== p_lane_test: " << g_pass << " passed, " << g_fail << " failed ===\n";
  return g_fail == 0 ? 0 : 1;
}

}  // namespace
}  // namespace kvrgw

int main()
{
  // The lane count has no default; keep an explicit value if the caller set one.
  setenv("KVRGW_LANE_COUNT", "128", 0);

  char admin_sock[64];
  std::snprintf(admin_sock, sizeof(admin_sock), "/tmp/kvrgw-pl-test-%d.sock",
                static_cast<int>(getpid()));
  setenv("KVRGW_ADMIN_SOCKET", admin_sock, 1);

  // Storage tier for 16 KiB objects; one batch of 10; a single batch worker
  // so consecutive batches take consecutive lanes.
  setenv("KVRGW_MAX_INLINE",           "256",     1);
  setenv("KVRGW_MAX_KV_STORE",         "4096",    1);
  setenv("KVRGW_BATCH_SIZE",           "10",      1);
  setenv("KVRGW_BATCH_TIMEOUT_US",     "2000000", 1);
  setenv("KVRGW_BATCH_THREADS",        "1",       1);
  // Fast sweeper; GC effectively off so promoted G: entries stay observable.
  setenv("KVRGW_SWEEPER_INTERVAL_SEC", "1",       1);
  setenv("KVRGW_SWEEPER_MIN_AGE_SEC",  "3",       1);
  setenv("KVRGW_GC_INTERVAL_SEC",      "3600",    1);

  kvrgw::KvRgwStartOptions opts;
  opts.perf_mode = false;
  char data_root_buf[64];
  std::snprintf(data_root_buf, sizeof(data_root_buf), "/tmp/kvrgw-pl-test-data-%d",
                static_cast<int>(getpid()));
  opts.data_root = data_root_buf;
  std::error_code fs_ec;
  std::filesystem::create_directories(opts.data_root, fs_ec);

  kvrgw::KvRgwRuntime runtime;
  if (!runtime.start(opts)) {
    std::cerr << "FAIL: runtime start failed\n";
    return 1;
  }
  const int rc = kvrgw::run(runtime);
  runtime.stop();
  std::filesystem::remove_all(opts.data_root, fs_ec);
  return rc;
}
