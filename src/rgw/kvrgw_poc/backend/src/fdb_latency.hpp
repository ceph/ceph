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

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <string_view>
#include <thread>

namespace kvrgw {

class Stopwatch {
public:
  using Clock = std::chrono::steady_clock;

  Stopwatch() noexcept = default;

  void reset() noexcept {
    start_time_ = Clock::now();
  }

  [[nodiscard]] auto elapsed() const noexcept {
    return Clock::now() - start_time_;
  }

  [[nodiscard]] int64_t elapsed_us() const noexcept {
    return elapsed() / std::chrono::microseconds(1);
  }

 
  [[nodiscard]] double elapsed_seconds() const noexcept {
    return elapsed() / std::chrono::duration<double>(1); 
  }

private:
  Clock::time_point start_time_{Clock::now()};
};


inline int64_t now_unix() noexcept {
  return std::chrono::duration_cast<std::chrono::seconds>(
    std::chrono::system_clock::now().time_since_epoch()).count();
}

inline int64_t now_unix_ms() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::system_clock::now().time_since_epoch()).count();
}

inline int64_t steady_now_ms() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline int64_t steady_now_ns() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
}

// Helper definitions
inline void sleep_for_msec(int64_t ms) noexcept {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

inline void sleep_for_usec(int64_t us) noexcept {
    std::this_thread::sleep_for(std::chrono::microseconds(us));
}

enum class OpType : uint8_t {
  kPutObject,
  kGetObject,
  kHeadObject,
  kDeleteObject,
  kDeleteMulti,
  kDeleteBucket,
  kCreateBucket,
  kListBuckets,
  kListObjects,
  kListObjectVersions,
  kDeleteObjectVersion,
  kCopyObject,
  kPutObjectTagging,
  kGetObjectTagging,
  kDeleteObjectTagging,
  kBucketExists,
  kPutBucketPolicy,
  kGetBucketPolicy,
  kDeleteBucketPolicy,
  kPutBucketVersioning,
  kGetBucketVersioning,
  kOther,
  kCount
};

inline const char* op_type_name(OpType op) {
  switch (op) {
    case OpType::kPutObject:           return "PutObject";
    case OpType::kGetObject:           return "GetObject";
    case OpType::kHeadObject:          return "HeadObject";
    case OpType::kDeleteObject:        return "DeleteObject";
    case OpType::kDeleteMulti:         return "DeleteMulti";
    case OpType::kDeleteBucket:        return "DeleteBucket";
    case OpType::kCreateBucket:        return "CreateBucket";
    case OpType::kListBuckets:         return "ListBuckets";
    case OpType::kListObjects:         return "ListObjects";
    case OpType::kListObjectVersions:  return "ListObjVersions";
    case OpType::kDeleteObjectVersion: return "DeleteObjVersion";
    case OpType::kCopyObject:          return "CopyObject";
    case OpType::kPutObjectTagging:    return "PutObjTagging";
    case OpType::kGetObjectTagging:    return "GetObjTagging";
    case OpType::kDeleteObjectTagging: return "DelObjTagging";
    case OpType::kBucketExists:        return "BucketExists";
    case OpType::kPutBucketPolicy:     return "PutBucketPolicy";
    case OpType::kGetBucketPolicy:     return "GetBucketPolicy";
    case OpType::kDeleteBucketPolicy:  return "DelBucketPolicy";
    case OpType::kPutBucketVersioning: return "PutBucketVer";
    case OpType::kGetBucketVersioning: return "GetBucketVer";
    default:                           return "Other";
  }
}

inline int64_t thread_cpu_ns() noexcept {
  timespec ts{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return static_cast<int64_t>(ts.tv_sec) * 1000000000LL + ts.tv_nsec;
}

struct RequestLatency {
  // Request start/end and the two PUT timesnaps (S1, S2): steady_clock ns and
  // thread CPU ns. A snap is 0 when it was not taken.
  int64_t start_wall_ns{};
  int64_t start_cpu_ns{};
  int64_t s1_wall_ns{};
  int64_t s1_cpu_ns{};
  int64_t s2_wall_ns{};
  int64_t s2_cpu_ns{};
  int64_t end_wall_ns{};
  int64_t end_cpu_ns{};

  bool has_segments() const { return s1_wall_ns != 0 && s2_wall_ns != 0; }

  int64_t fdb_get_us{};
  int64_t fdb_put_us{};
  int64_t fdb_del_us{};
  int64_t fdb_commit_us{};
  int64_t fdb_scan_us{};
  int64_t disk_us{};
  int fdb_get_count{};
  int fdb_put_count{};
  int fdb_del_count{};
  int fdb_commit_count{};
  int fdb_scan_count{};
  int disk_count{};

  int64_t fdb_total_us() const {
    return fdb_get_us + fdb_put_us + fdb_del_us + fdb_commit_us + fdb_scan_us;
  }

  int fdb_total_ops() const {
    return fdb_get_count + fdb_put_count + fdb_del_count + fdb_commit_count + fdb_scan_count;
  }
};

inline thread_local RequestLatency* tl_request_latency = nullptr;

inline void fdb_record_get(int64_t us) {
  if (auto* r = tl_request_latency) { r->fdb_get_us += us; ++r->fdb_get_count; }
}
inline void fdb_record_put(int64_t us) {
  if (auto* r = tl_request_latency) { r->fdb_put_us += us; ++r->fdb_put_count; }
}
inline void fdb_record_del(int64_t us) {
  if (auto* r = tl_request_latency) { r->fdb_del_us += us; ++r->fdb_del_count; }
}
inline void fdb_record_commit(int64_t us) {
  if (auto* r = tl_request_latency) { r->fdb_commit_us += us; ++r->fdb_commit_count; }
}
inline void fdb_record_scan(int64_t us) {
  if (auto* r = tl_request_latency) { r->fdb_scan_us += us; ++r->fdb_scan_count; }
}
inline void fdb_record_disk(int64_t us) {
  if (auto* r = tl_request_latency) { r->disk_us += us; ++r->disk_count; }
}

// Timesnap S1 (idx 1) or S2 (idx 2) of the request in flight on this thread.
inline void req_snap(int idx) noexcept {
  if (auto* r = tl_request_latency) {
    const int64_t w = steady_now_ns();
    const int64_t c = thread_cpu_ns();
    if (idx == 1) { r->s1_wall_ns = w; r->s1_cpu_ns = c; }
    else          { r->s2_wall_ns = w; r->s2_cpu_ns = c; }
  }
}

struct OpStats {
  std::atomic<int64_t> count{};
  std::atomic<int64_t> total_us{};
  std::atomic<int64_t> fdb_us{};
  std::atomic<int64_t> fdb_get_us{};
  std::atomic<int64_t> fdb_put_us{};
  std::atomic<int64_t> fdb_del_us{};
  std::atomic<int64_t> fdb_commit_us{};
  std::atomic<int64_t> fdb_scan_us{};
  std::atomic<int64_t> fdb_ops{};
  std::atomic<int64_t> disk_us{};
  // PUT segments (only requests that took S1 and S2). A = start..S1,
  // B = S1..S2, C = S2..end; wall and thread-CPU time, plus wall maxima.
  std::atomic<int64_t> seg_n{};
  std::atomic<int64_t> seg_a_us{};
  std::atomic<int64_t> seg_b_us{};
  std::atomic<int64_t> seg_c_us{};
  std::atomic<int64_t> seg_a_cpu_us{};
  std::atomic<int64_t> seg_b_cpu_us{};
  std::atomic<int64_t> seg_c_cpu_us{};
  std::atomic<int64_t> seg_a_max_us{};
  std::atomic<int64_t> seg_b_max_us{};
  std::atomic<int64_t> seg_c_max_us{};
};

inline void atomic_max(std::atomic<int64_t>& a, int64_t v) noexcept {
  int64_t cur = a.load(std::memory_order_relaxed);
  while (v > cur &&
         !a.compare_exchange_weak(cur, v, std::memory_order_relaxed)) {
  }
}

struct LatencyStats {
  OpStats ops[static_cast<int>(OpType::kCount)];

  std::atomic<int64_t> txn_retries{0};
  std::atomic<int64_t> txn_hard_failures{0};
  std::atomic<int64_t> txn_max_retries_exceeded{0};

  std::atomic<int64_t> list_scan_us{0};
  std::atomic<int64_t> list_scan_n{0};
  std::atomic<int64_t> list_iter_sum{0};
  std::atomic<int64_t> list_rpc_n{0};
  std::atomic<int64_t> list_drain_calls{0};

  void record_list_scan(int64_t us) {
    list_scan_us.fetch_add(us, std::memory_order_relaxed);
    list_scan_n.fetch_add(1, std::memory_order_relaxed);
  }

  void record_list_call(int64_t iters) {
    list_iter_sum.fetch_add(iters, std::memory_order_relaxed);
    list_rpc_n.fetch_add(1, std::memory_order_relaxed);
  }

  int64_t avg_range_scan_us() const {
    const auto n = list_scan_n.load(std::memory_order_relaxed);
    if (n <= 0) return 0;
    return list_scan_us.load(std::memory_order_relaxed) / n;
  }

  int64_t avg_list_iter_per_call() const {
    const auto n = list_rpc_n.load(std::memory_order_relaxed);
    if (n <= 0) return 0;
    return list_iter_sum.load(std::memory_order_relaxed) / n;
  }

  void reset_list_scan_stats() {
    list_scan_us.store(0, std::memory_order_relaxed);
    list_scan_n.store(0, std::memory_order_relaxed);
    list_iter_sum.store(0, std::memory_order_relaxed);
    list_rpc_n.store(0, std::memory_order_relaxed);
    list_drain_calls.store(0, std::memory_order_relaxed);
  }

  void record(OpType op, int64_t total_us, const RequestLatency& fdb) {
    auto& s = ops[static_cast<int>(op)];
    s.count.fetch_add(1, std::memory_order_relaxed);
    s.total_us.fetch_add(total_us, std::memory_order_relaxed);
    s.fdb_us.fetch_add(fdb.fdb_total_us(), std::memory_order_relaxed);
    s.fdb_get_us.fetch_add(fdb.fdb_get_us, std::memory_order_relaxed);
    s.fdb_put_us.fetch_add(fdb.fdb_put_us, std::memory_order_relaxed);
    s.fdb_del_us.fetch_add(fdb.fdb_del_us, std::memory_order_relaxed);
    s.fdb_commit_us.fetch_add(fdb.fdb_commit_us, std::memory_order_relaxed);
    s.fdb_scan_us.fetch_add(fdb.fdb_scan_us, std::memory_order_relaxed);
    s.fdb_ops.fetch_add(fdb.fdb_total_ops(), std::memory_order_relaxed);
    s.disk_us.fetch_add(fdb.disk_us, std::memory_order_relaxed);

    if (fdb.has_segments() && fdb.end_wall_ns != 0) {
      const int64_t a = (fdb.s1_wall_ns - fdb.start_wall_ns) / 1000;
      const int64_t b = (fdb.s2_wall_ns - fdb.s1_wall_ns) / 1000;
      const int64_t c = (fdb.end_wall_ns - fdb.s2_wall_ns) / 1000;
      s.seg_n.fetch_add(1, std::memory_order_relaxed);
      s.seg_a_us.fetch_add(a, std::memory_order_relaxed);
      s.seg_b_us.fetch_add(b, std::memory_order_relaxed);
      s.seg_c_us.fetch_add(c, std::memory_order_relaxed);
      s.seg_a_cpu_us.fetch_add((fdb.s1_cpu_ns - fdb.start_cpu_ns) / 1000,
                               std::memory_order_relaxed);
      s.seg_b_cpu_us.fetch_add((fdb.s2_cpu_ns - fdb.s1_cpu_ns) / 1000,
                               std::memory_order_relaxed);
      s.seg_c_cpu_us.fetch_add((fdb.end_cpu_ns - fdb.s2_cpu_ns) / 1000,
                               std::memory_order_relaxed);
      atomic_max(s.seg_a_max_us, a);
      atomic_max(s.seg_b_max_us, b);
      atomic_max(s.seg_c_max_us, c);
    }
  }

  void dump(FILE* out = stderr) const {
    std::fprintf(out, "\n=== FDB Latency Breakdown ===\n");
    std::fprintf(out, "%-18s %8s %10s %10s %6s  %10s %10s %10s %10s %10s\n",
                 "Operation", "Count", "Total(us)", "FDB(us)", "FDB%",
                 "Get(us)", "Put(us)", "Del(us)", "Commit(us)", "Scan(us)");
    for (int i = 0; i < static_cast<int>(OpType::kCount); ++i) {
      auto& s = ops[i];
      auto cnt = s.count.load(std::memory_order_relaxed);
      if (cnt == 0) continue;
      auto total = s.total_us.load(std::memory_order_relaxed);
      auto fdb = s.fdb_us.load(std::memory_order_relaxed);
      double pct = total > 0 ? 100.0 * fdb / total : 0.0;
      std::fprintf(out, "%-18s %8lld %10lld %10lld %5.1f%%  %10lld %10lld %10lld %10lld %10lld\n",
                   op_type_name(static_cast<OpType>(i)),
                   static_cast<long long>(cnt),
                   static_cast<long long>(total / cnt),
                   static_cast<long long>(fdb / cnt),
                   pct,
                   static_cast<long long>(s.fdb_get_us.load(std::memory_order_relaxed) / cnt),
                   static_cast<long long>(s.fdb_put_us.load(std::memory_order_relaxed) / cnt),
                   static_cast<long long>(s.fdb_del_us.load(std::memory_order_relaxed) / cnt),
                   static_cast<long long>(s.fdb_commit_us.load(std::memory_order_relaxed) / cnt),
                   static_cast<long long>(s.fdb_scan_us.load(std::memory_order_relaxed) / cnt));
    }
    std::fprintf(out, "\n");
  }

  void reset() {
    for (auto& s : ops) {
      s.count.store(0, std::memory_order_relaxed);
      s.total_us.store(0, std::memory_order_relaxed);
      s.fdb_us.store(0, std::memory_order_relaxed);
      s.fdb_get_us.store(0, std::memory_order_relaxed);
      s.fdb_put_us.store(0, std::memory_order_relaxed);
      s.fdb_del_us.store(0, std::memory_order_relaxed);
      s.fdb_commit_us.store(0, std::memory_order_relaxed);
      s.fdb_scan_us.store(0, std::memory_order_relaxed);
      s.fdb_ops.store(0, std::memory_order_relaxed);
      s.disk_us.store(0, std::memory_order_relaxed);
      s.seg_n.store(0, std::memory_order_relaxed);
      s.seg_a_us.store(0, std::memory_order_relaxed);
      s.seg_b_us.store(0, std::memory_order_relaxed);
      s.seg_c_us.store(0, std::memory_order_relaxed);
      s.seg_a_cpu_us.store(0, std::memory_order_relaxed);
      s.seg_b_cpu_us.store(0, std::memory_order_relaxed);
      s.seg_c_cpu_us.store(0, std::memory_order_relaxed);
      s.seg_a_max_us.store(0, std::memory_order_relaxed);
      s.seg_b_max_us.store(0, std::memory_order_relaxed);
      s.seg_c_max_us.store(0, std::memory_order_relaxed);
    }
    txn_retries.store(0, std::memory_order_relaxed);
    txn_hard_failures.store(0, std::memory_order_relaxed);
    txn_max_retries_exceeded.store(0, std::memory_order_relaxed);
    reset_list_scan_stats();
  }
};

class ScopedRequestLatency {
 public:
  ScopedRequestLatency(LatencyStats& stats, OpType op)
      : stats_(stats), op_(op), start_(std::chrono::steady_clock::now()) {
    req_.start_wall_ns = steady_now_ns();
    req_.start_cpu_ns = thread_cpu_ns();
    tl_request_latency = &req_;
  }

  ~ScopedRequestLatency() {
    tl_request_latency = nullptr;
    req_.end_wall_ns = steady_now_ns();
    req_.end_cpu_ns = thread_cpu_ns();
    auto end = std::chrono::steady_clock::now();
    auto total_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start_).count();
    stats_.record(op_, total_us, req_);
  }

  ScopedRequestLatency(const ScopedRequestLatency&) = delete;
  ScopedRequestLatency& operator=(const ScopedRequestLatency&) = delete;

 private:
  LatencyStats& stats_;
  OpType op_;
  RequestLatency req_{};
  std::chrono::steady_clock::time_point start_;
};

}  // namespace kvrgw
