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

#include "perf_driver.hpp"

#include "constants.hpp"
#include "data_store.hpp"
#include "error_codes.hpp"
#include "fdb_latency.hpp"
#include "id_meta.hpp"
#include "id_tag.hpp"
#include "key_buf.hpp"
#include "keys.hpp"
#include "kvrgw_runtime.hpp"
#include "object_value.hpp"
#include "ops_stats.hpp"
#include "tier_config_state.hpp"
#include "typed_ids.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <semaphore>
#include <span>
#include <sstream>
#include <string_view>
#include <thread>
#include <vector>

namespace kvrgw {

namespace {
static unsigned constexpr AWS_MAX_BUCKET_NAME = 64;
static constexpr int GET_REQUESTS_QUEUE_SIZE = 1024;
static constexpr int GET_FUTURE_MAX = 1024;
static constexpr auto GET_IDLE_SLEEP = std::chrono::microseconds(10);
static constexpr int kKeyPrefixMaxLen = 768;
static constexpr int kNameMidLen = 21;
static constexpr int GET_OBJECT_NAME_MAX = 1024;
alignas(64) uint8_t g_put_buffer[16384] = {};

int g_instance_id = 0;
bool g_random_prefix_per_key = false;
char g_key_prefix[kKeyPrefixMaxLen + 1];
int g_prefix_len = 0;
char g_key_suffix[kKeyPrefixMaxLen + 1];
int g_suffix_len = 0;
const char *g_metadata_file = nullptr;
// add 1 extra byte for '\0' terminator
static std::array<std::array<char, kMaxTagKeyLen + 1>, kMaxTags> g_put_tag_keybufs{};
static std::array<std::array<char, kMaxTagValueLen +1 >, kMaxTags> g_put_tag_valbufs{};
static std::array<TagPair, kMaxTags> g_put_tag_pairs{};
static size_t g_put_tag_count{0};

const char META_KEY_FMT[] = "meta%03d";
// 4 bytes for "meta" + 3 bytes for count + null terminator
const size_t META_KEY_LEN = 8;
static std::array<std::array<char, META_KEY_LEN>, MAX_META_COUNT> g_put_meta_keybufs{};
static std::array<std::array<char, MAX_META_VALUE_SIZE>, MAX_META_COUNT> g_put_meta_valbufs{};
static std::array<MetaPair, MAX_META_COUNT> g_put_meta_pairs{};
static size_t g_put_meta_count{0};

//--------------------------------------------------------------------------------
static void fill_buffer_random(std::span<char> buffer, size_t num_bytes)
{
  assert(num_bytes <= buffer.size() && "Requested bytes exceed buffer size!");

  // AWS:S3 allowed character set for idtag
  static constexpr std::string_view charset(
      "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_.!*()'");
  constexpr size_t max_index = charset.size() - 1;

  thread_local static std::random_device rd;
  thread_local static std::mt19937 gen(rd());
  std::uniform_int_distribution<size_t> distrib(0, max_index);

  // Fill N elements starting from the beginning of the reference array
  std::generate_n(buffer.begin(), num_bytes,
                  [&distrib]() { return charset[distrib(gen)]; });
}

std::string_view make_object_name(int thread_id, uint64_t seq)
{
  thread_local static char buf[GET_OBJECT_NAME_MAX];
  int written = 0;
  if (g_random_prefix_per_key) {
    if (g_prefix_len > 0) {
      fill_buffer_random(std::span<char>(buf, static_cast<size_t>(g_prefix_len)),
                         static_cast<size_t>(g_prefix_len));
    }
    if (g_key_suffix[0] == '\0') {
      written = std::snprintf(buf + g_prefix_len, sizeof(buf) - static_cast<size_t>(g_prefix_len),
                              "/%04d/%02d_%012lu", thread_id, g_instance_id, seq);
    }
    else {
      written = std::snprintf(buf + g_prefix_len, sizeof(buf) - static_cast<size_t>(g_prefix_len),
                              "/%04d/%02d_%012lu%s", thread_id, g_instance_id, seq, g_key_suffix);
    }
    written += g_prefix_len;
  }
  else {
    if (g_key_suffix[0] == '\0') {
      written = std::snprintf(buf, sizeof(buf), "%s/%04d/%02d_%012lu", g_key_prefix,
                              thread_id, g_instance_id, seq);
    }
    else {
      written = std::snprintf(buf, sizeof(buf), "%s/%04d/%02d_%012lu%s", g_key_prefix,
                              thread_id, g_instance_id, seq, g_key_suffix);
    }
  }
  if (written < 0 || written >= static_cast<int>(sizeof(buf))) {
    written = static_cast<int>(sizeof(buf)) - 1;
  }
  return std::string_view(buf, static_cast<size_t>(written));
}

} // namespace

struct BenchResult {
  std::atomic<int64_t> ops{};
  std::atomic<int64_t> errors{};
  std::atomic<int64_t> retries{};
  std::atomic<int64_t> err_counts[KvrgwErrorCode_ARRAYSIZE]{};

  void record_error(KvrgwErrorCode code)
  {
    err_counts[static_cast<int>(code)].fetch_add(1, std::memory_order_relaxed);
  }
};

namespace {

void print_results(const char *label, const BenchResult &result,
                   double elapsed_sec, LatencyStats &stats)
{
  auto ops = result.ops.load();
  auto errs = result.errors.load();
  double iops = elapsed_sec > 0 ? static_cast<double>(ops) / elapsed_sec : 0;

  std::cout << "\n=== " << label << " ===\n";
  std::cout << "  ops=" << ops << " errors=" << errs
            << " retries=" << result.retries.load() << " IOPS=" << std::fixed
            << std::setprecision(0) << iops
            << " elapsed=" << std::setprecision(1) << elapsed_sec << "s\n";
  if (errs > 0 || result.retries.load() > 0) {
    std::cout << "  Error breakdown:";
    for (int i = 0; i < KvrgwErrorCode_ARRAYSIZE; ++i) {
      auto c = result.err_counts[i].load(std::memory_order_relaxed);
      if (c == 0) {
        continue;
      }
      auto ec = static_cast<KvrgwErrorCode>(i);
      std::cout << " " << KvrgwErrorCode_Name(ec) << "=" << c;
    }
    std::cout << "\n";
  }

  std::cout << "  Latency breakdown:\n";
  for (int i = 0; i < static_cast<int>(OpType::kCount); ++i) {
    auto &s = stats.ops[i];
    auto cnt = s.count.load(std::memory_order_relaxed);
    if (cnt == 0) {
      continue;
    }
    auto total = s.total_us.load(std::memory_order_relaxed);
    auto fdb = s.fdb_us.load(std::memory_order_relaxed);
    auto disk = s.disk_us.load(std::memory_order_relaxed);
    double fdb_pct = total > 0 ? 100.0 * fdb / total : 0.0;
    double disk_pct = total > 0 ? 100.0 * disk / total : 0.0;
    std::cout << "    " << op_type_name(static_cast<OpType>(i))
              << " count=" << cnt << " avg_total_us=" << total / cnt
              << " avg_fdb_us=" << fdb / cnt << " fdb_pct=" << std::fixed
              << std::setprecision(1) << fdb_pct << "%"
              << " avg_disk_us=" << disk / cnt << " disk_pct=" << disk_pct
              << "%"
              << " avg_get_us="
              << s.fdb_get_us.load(std::memory_order_relaxed) / cnt
              << " avg_commit_us="
              << s.fdb_commit_us.load(std::memory_order_relaxed) / cnt;
    const auto seg_n = s.seg_n.load(std::memory_order_relaxed);
    if (seg_n > 0) {
      std::cout << " seg_n=" << seg_n
                << " seg_a_us=" << s.seg_a_us.load(std::memory_order_relaxed) / seg_n
                << " seg_b_us=" << s.seg_b_us.load(std::memory_order_relaxed) / seg_n
                << " seg_c_us=" << s.seg_c_us.load(std::memory_order_relaxed) / seg_n
                << " seg_a_cpu_us="
                << s.seg_a_cpu_us.load(std::memory_order_relaxed) / seg_n
                << " seg_b_cpu_us="
                << s.seg_b_cpu_us.load(std::memory_order_relaxed) / seg_n
                << " seg_c_cpu_us="
                << s.seg_c_cpu_us.load(std::memory_order_relaxed) / seg_n
                << " seg_a_max_us=" << s.seg_a_max_us.load(std::memory_order_relaxed)
                << " seg_b_max_us=" << s.seg_b_max_us.load(std::memory_order_relaxed)
                << " seg_c_max_us=" << s.seg_c_max_us.load(std::memory_order_relaxed);
    }
    std::cout << "\n";
  }
}

void print_fdb_put_stats(KvStore &store)
{
  auto &s = store.fdb_put_stats();
  const uint64_t nk = s.num_keys.load(std::memory_order_relaxed);
  const uint64_t kb = s.key_bytes.load(std::memory_order_relaxed);
  const uint64_t nb = s.num_bucket_names.load(std::memory_order_relaxed);
  const uint64_t bb = s.bucket_name_bytes.load(std::memory_order_relaxed);
  const uint64_t nv = s.num_values.load(std::memory_order_relaxed);
  const uint64_t vb = s.value_bytes.load(std::memory_order_relaxed);
  std::cout << "  num-put=" << nk
            << " avg-key-size-put=" << (nk > 0 ? kb / nk : 0)
            << " num-bucket-name=" << nb
            << " avg-bucket-name-size-put=" << (nb > 0 ? bb / nb : 0)
            << " num-value-writes=" << nv
            << " avg-value-size-put=" << (nv > 0 ? vb / nv : 0) << "\n";
}

struct ParsedParams {
  int concurrency = 64;
  int duration = 30;
  int buckets = 1;
  int versions = 0;
  int burst = 1;
  int64_t count = 0;
  int64_t base_files = 0;
  int64_t overwrite_count = -1;
  int progress_sec = 10;
  int producers = 0;
  int consumers = 0;
  int max_futures = 0;
  std::string mode = "none";
  std::vector<uint64_t> tiers;
};

ParsedParams parse_params(const std::string &line)
{
  ParsedParams p;
  std::istringstream iss(line);
  std::string token;
  while (iss >> token) {
    if (token.rfind("c=", 0) == 0) {
      p.concurrency = std::atoi(token.c_str() + 2);
    }
    else if (token.rfind("duration=", 0) == 0) {
      p.duration = std::atoi(token.c_str() + 9);
      p.count = 0;
    }
    else if (token.rfind("buckets=", 0) == 0) {
      p.buckets = std::atoi(token.c_str() + 8);
    }
    else if (token.rfind("mode=", 0) == 0) {
      p.mode = token.substr(5);
    }
    else if (token.rfind("tiers=", 0) == 0) {
      std::string tstr = token.substr(6);
      std::istringstream ts(tstr);
      std::string t;
      while (std::getline(ts, t, ',')) {
        p.tiers.push_back(std::stoull(t));
      }
    }
    else if (token.rfind("count=", 0) == 0) {
      p.count = std::atoll(token.c_str() + 6);
      p.duration = 0;
    }
    else if (token.rfind("versions=", 0) == 0) {
      p.versions = std::atoi(token.c_str() + 9);
    }
    else if (token.rfind("burst=", 0) == 0) {
      p.burst = std::atoi(token.c_str() + 6);
      if (p.burst < 1) {
        p.burst = 1;
      }
    }
    else if (token.rfind("base_files=", 0) == 0) {
      p.base_files = std::atoll(token.c_str() + 11);
    }
    else if (token.rfind("overwrite_count=", 0) == 0) {
      p.overwrite_count = std::atoll(token.c_str() + 16);
    }
    else if (token.rfind("--progress-sec=", 0) == 0) {
      p.progress_sec = std::atoi(token.c_str() + 15);
    }
    else if (token.rfind("producers=", 0) == 0) {
      p.producers = std::atoi(token.c_str() + 10);
    }
    else if (token.rfind("consumers=", 0) == 0) {
      p.consumers = std::atoi(token.c_str() + 10);
    }
    else if (token.rfind("max_futures=", 0) == 0) {
      p.max_futures = std::atoi(token.c_str() + 12);
    }
  }
  return p;
}

//--------------------------------------------------------------------------------
static void fill_idtag_buffer_random(std::span<char> buffer, size_t num_bytes)
{
  assert(num_bytes <= buffer.size() && "Requested bytes exceed buffer size!");

  // AWS:S3 allowed character set for idtag
  static constexpr std::string_view charset(
      " 0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_:./"
      "=+@-");
  constexpr size_t max_index = charset.size() - 1;

  thread_local static std::random_device rd;
  thread_local static std::mt19937 gen(rd());
  std::uniform_int_distribution<size_t> distrib(0, max_index);

  // Fill N elements starting from the beginning of the reference array
  std::generate_n(buffer.begin(), num_bytes,
                  [&distrib]() { return charset[distrib(gen)]; });
}

//--------------------------------------------------------------------------------
static bool init_put_tags()
{
  const char *count_env = std::getenv("KVRGW_TAG_COUNT");
  int count = 0;
  if (count_env) {
    count = std::atoi(count_env);
  }
  if (count == 0) {
    g_put_tag_count = 0;
    return true;
  }
  if (count < 1 || count > static_cast<int>(kMaxTags)) {
    std::cerr << "ERROR: KVRGW_TAG_COUNT must be 0.." << kMaxTags << "\n";
    return false;
  }
  const char *base = std::getenv("KVRGW_TAG_NAME_BASE");
  const char *size_env = std::getenv("KVRGW_TAG_DATA_SIZE");
  if (!base || !base[0]) {
    std::cerr << "ERROR: KVRGW_TAG_NAME_BASE required when tag_count > 0\n";
    return false;
  }
  if (!size_env) {
    std::cerr << "ERROR: KVRGW_TAG_DATA_SIZE required when tag_count > 0\n";
    return false;
  }
  const int data_size = std::atoi(size_env);
  if (data_size < 1 || data_size > static_cast<int>(kMaxTagValueLen)) {
    std::cerr << "ERROR: KVRGW_TAG_DATA_SIZE must be 1.." << kMaxTagValueLen
              << "\n";
    return false;
  }

  for (int i = 0; i < count; ++i) {
    const int n = std::snprintf(g_put_tag_keybufs[i].data(),
                                g_put_tag_keybufs[i].size(), "%s%d", base, i);
    if (n < 1 || static_cast<size_t>(n) > kMaxTagKeyLen) {
      std::cerr << "ERROR: tag key too long\n";
      return false;
    }
    fill_idtag_buffer_random(g_put_tag_valbufs[i],
                             static_cast<size_t>(data_size));
    g_put_tag_pairs[static_cast<size_t>(i)] = {
        std::string_view(g_put_tag_keybufs[i].data(),
                         static_cast<size_t>(n)),
        std::string_view(g_put_tag_valbufs[i].data(),
                         static_cast<size_t>(data_size))};
  }
  g_put_tag_count = static_cast<size_t>(count);
  return true;
}

//--------------------------------------------------------------------------------
static bool init_put_metadata()
{
  const char *count_env = std::getenv("KVRGW_METADATA_COUNT");
  int count = 0;
  if (count_env) {
    count = std::atoi(count_env);
  }
  if (count == 0) {
    g_put_meta_count = 0;
    return true;
  }
  if (count < 1 || count > static_cast<int>(MAX_META_COUNT)) {
    std::cerr << "ERROR: KVRGW_METADATA_COUNT must be 0.." << MAX_META_COUNT << "\n";
    return false;
  }
  const char *size_env = std::getenv("KVRGW_METADATA_DATA_SIZE");
  if (!size_env) {
    std::cerr << "ERROR: KVRGW_METADATA_DATA_SIZE required when metadata_count > 0\n";
    return false;
  }
  const int data_size = std::atoi(size_env);
  if (data_size < 1 || data_size > static_cast<int>(MAX_META_VALUE_SIZE)) {
    std::cerr << "ERROR: KVRGW_METADATA_DATA_SIZE must be 1.." << MAX_META_VALUE_SIZE
              << "\n";
    return false;
  }

  for (int i = 0; i < count; ++i) {
    const int n = std::snprintf(g_put_meta_keybufs[i].data(),
                                g_put_meta_keybufs[i].size(), META_KEY_FMT, i);
    if (n < 1 || static_cast<size_t>(n) >= META_KEY_LEN) {
      std::cerr << "ERROR: metadata key too long\n";
      return false;
    }
    fill_buffer_random(g_put_meta_valbufs[i], static_cast<size_t>(data_size));
    g_put_meta_pairs[static_cast<size_t>(i)] = {
        std::string_view(g_put_meta_keybufs[i].data(), static_cast<size_t>(n)),
        std::string_view(g_put_meta_valbufs[i].data(), static_cast<size_t>(data_size))};
  }
  g_put_meta_count = static_cast<size_t>(count);
  return true;
}

static void progress_tick(int thread_id, int progress_sec, OpType op,
                          LatencyStats &stats,
                          std::chrono::steady_clock::time_point t0,
                          std::chrono::steady_clock::time_point &last_t,
                          int64_t &last_count, int64_t &last_total_us)
{
  if (thread_id != 0 || progress_sec <= 0) {
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  const double dt = std::chrono::duration<double>(now - last_t).count();
  if (dt < static_cast<double>(progress_sec)) {
    return;
  }

  const auto &s = stats.ops[static_cast<int>(op)];
  const int64_t cnt = s.count.load(std::memory_order_relaxed);
  const int64_t tot = s.total_us.load(std::memory_order_relaxed);
  const double elapsed = std::chrono::duration<double>(now - t0).count();
  const int64_t dcnt = cnt - last_count;
  const int64_t dtot = tot - last_total_us;
  const int64_t iops =
      elapsed > 0 ? static_cast<int64_t>(static_cast<double>(cnt) / elapsed)
                  : 0;
  const int64_t iops_last =
      dt > 0 ? static_cast<int64_t>(static_cast<double>(dcnt) / dt) : 0;
  const int64_t lat = cnt > 0 ? tot / cnt : 0;
  const int64_t lat_last = dcnt > 0 ? dtot / dcnt : 0;

  char line[256];
  std::snprintf(line, sizeof(line),
                "progress: %6.1f elapsed; total: (%6.2fM objects %6lld iops, "
                "%6lldus latency) | "
                "interval: (%6.2fM objects %6lld iops, %6lldus latency)\n",
                elapsed, static_cast<double>(cnt) / 1000000.0,
                static_cast<long long>(iops), static_cast<long long>(lat),
                static_cast<double>(dcnt) / 1000000.0,
                static_cast<long long>(iops_last),
                static_cast<long long>(lat_last));
  std::cout << line << std::flush;

  last_t = now;
  last_count = cnt;
  last_total_us = tot;
}

std::string tier_label(uint64_t size)
{
  if (size < 1024) {
    return std::to_string(size) + "B";
  }
  return std::to_string(size / 1024) + "KB";
}

} // namespace

// --- Workers ---

static constexpr int kMaxBuckets = 128;

struct PutWorkerResult {
  int64_t ops{};
  int64_t errors{};
  int64_t retries{};
  uint64_t bucket_seq[kMaxBuckets]{};
};

void put_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                const std::vector<std::string> &bucket_names, uint64_t obj_size,
                int thread_id, int burst_size, int progress_sec,
                std::chrono::steady_clock::time_point t0,
                std::atomic<bool> &stop, PutWorkerResult &wr,
                BenchResult &result)
{
  int num_buckets = static_cast<int>(bucket_names.size());
  int bucket_idx = 0;
  int burst_count = 0;
  auto last_t = t0;
  int64_t last_count = 0;
  int64_t last_total_us = 0;

  while (!stop.load(std::memory_order_relaxed)) {
    const auto &bucket_name = bucket_names[bucket_idx];
    uint64_t seq = wr.bucket_seq[bucket_idx]++;
    const auto name = make_object_name(thread_id, seq);
    //std::cerr << name << std::endl;
    ScopedRequestLatency _lat(service.latency_stats(), OpType::kPutObject);

    auto res = service.put_object(
        tenant_id, bucket_name, name,
        g_put_buffer, obj_size, {}, obj_size, nullptr,
        std::span<const TagPair>(g_put_tag_pairs.data(), g_put_tag_count),
        std::span<const MetaPair>(g_put_meta_pairs.data(), g_put_meta_count));
    if (res.error_code == KVRGW_ERR_OK) {
      ++wr.ops;
    }
    else {
      result.record_error(res.error_code);
      if (kvrgw::is_retriable(res.error_code)) {
        ++wr.retries;
      }
      else {
        ++wr.errors;
        std::cerr << "PUT_ERR t=" << thread_id << " key=" << name
                  << " code=" << res.error_code
                  << " msg=" << kvrgw_strerror(res.error_code) << "\n";
      }
    }

    progress_tick(thread_id, progress_sec, OpType::kPutObject,
                  service.latency_stats(), t0, last_t, last_count,
                  last_total_us);

    if (++burst_count >= burst_size) {
      burst_count = 0;
      bucket_idx = (bucket_idx + 1) % num_buckets;
    }
  }
}

void put_pad_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                    const std::vector<std::string> &bucket_names,
                    uint64_t obj_size, int thread_id, uint64_t target_seq,
                    PutWorkerResult &wr)
{
  int num_buckets = static_cast<int>(bucket_names.size());
  for (int b = 0; b < num_buckets; ++b) {
    while (wr.bucket_seq[b] < target_seq) {
      uint64_t seq = wr.bucket_seq[b]++;
      const auto &bucket_name = bucket_names[b];
      const auto name = make_object_name(thread_id, seq);
      service.put_object(
          tenant_id, bucket_name, name,
          g_put_buffer, obj_size, {}, obj_size, nullptr,
          std::span<const TagPair>(g_put_tag_pairs.data(), g_put_tag_count),
          std::span<const MetaPair>(g_put_meta_pairs.data(), g_put_meta_count));
    }
  }
}

void get_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                const std::string &bucket_name,
                const std::vector<std::string> &object_names, int thread_id,
                std::atomic<int64_t> &index, BenchResult &result)
{
  int total = static_cast<int>(object_names.size());
  while (true) {
    int64_t idx = index.fetch_add(1, std::memory_order_relaxed);
    if (idx >= total) {
      break;
    }
    KvRgwServiceImpl::GetObjectResult out;
    const auto ec = service.get_object(
        tenant_id, bucket_name, object_names[idx], std::nullopt, nullptr, 0, &out);
    if (ec == KVRGW_ERR_OK) {
      result.ops.fetch_add(1, std::memory_order_relaxed);
    }
    else {
      result.errors.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

void delete_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                   const std::string &bucket_name,
                   const std::vector<std::string> &object_names, int thread_id,
                   std::atomic<int64_t> &index, BenchResult &result)
{
  int total = static_cast<int>(object_names.size());
  while (true) {
    int64_t idx = index.fetch_add(1, std::memory_order_relaxed);
    if (idx >= total) {
      break;
    }
    KvRgwServiceImpl::DeleteResult dr;
    const auto ec = service.delete_object(tenant_id, bucket_name,
                                          object_names[idx], nullptr, &dr);
    if (ec == KVRGW_ERR_OK) {
      result.ops.fetch_add(1, std::memory_order_relaxed);
    }
    else {
      result.record_error(ec);
      result.errors.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

void delete_direct_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                          const std::string &bucket_name, int thread_id,
                          int64_t seq_start, int64_t seq_end,
                          BenchResult &result)
{
  for (int64_t seq = seq_start; seq < seq_end; ++seq) {
    auto name = make_object_name(thread_id, seq);
    KvRgwServiceImpl::DeleteResult dr;
    const auto ec =
        service.delete_object(tenant_id, bucket_name, name, nullptr, &dr);
    if (ec == KVRGW_ERR_OK) {
      result.ops.fetch_add(1, std::memory_order_relaxed);
    }
    else {
      result.record_error(ec);
      result.errors.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

void delete_multi_direct_worker(KvRgwServiceImpl &service,
                                tenant_id_t tenant_id,
                                const std::string &bucket_name, int thread_id,
                                int64_t seq_start, int64_t seq_end,
                                BenchResult &result)
{
  constexpr int batch = 100;
  for (int64_t seq = seq_start; seq < seq_end; seq += batch) {
    int64_t end = std::min(seq + batch, seq_end);
    std::vector<std::string> keys;
    keys.reserve(static_cast<size_t>(end - seq));
    for (int64_t s = seq; s < end; ++s) {
      keys.emplace_back(make_object_name(thread_id, s));
    }
    std::vector<KvRgwServiceImpl::DeleteMultiKeyOutcome> outcomes;
    const auto ec = service.delete_multi(tenant_id, bucket_name, keys, {},
                                         &outcomes);
    result.ops.fetch_add(end - seq, std::memory_order_relaxed);
    int err_n = 0;
    if (ec != KVRGW_ERR_OK) {
      err_n = static_cast<int>(end - seq);
    }
    else {
      for (const auto &o : outcomes) {        
        if (o.status == KvRgwServiceImpl::DeleteMultiKeyOutcome::Status::Error) {
          ++err_n;
        }
      }
    }
    result.errors.fetch_add(err_n, std::memory_order_relaxed);
  }
}

// --- Command handlers ---
//--------------------------------------------------------------------------------
static std::vector<std::string> list_all_buckets(KvRgwServiceImpl &service,
                                                 tenant_id_t tenant_id)
{
  std::vector<std::string> buckets;
  std::string token;
  while (true) {
    KvRgwServiceImpl::ListBucketsResult out;
    const auto ec = service.list_buckets(tenant_id, {}, token, 1000, &out);
    for (const auto &b : out.buckets) {
      buckets.push_back(b.name);
    }
    if (ec != KVRGW_ERR_OK || out.continuation_token.empty()) {
      break;
    }
    token = out.continuation_token;
  }
  return buckets;
}

//--------------------------------------------------------------------------------
static std::vector<std::string> list_all_objects(KvRgwServiceImpl &service,
                                                 tenant_id_t tenant_id,
                                                 const std::string &bucket_name)
{
  std::vector<std::string> objects;
  std::string token;
  while (true) {
    KvRgwServiceImpl::ListObjectsResult out;
    const auto ec = service.list_objects(tenant_id, bucket_name, {}, {}, 1000,
                                         token, {}, &out);
    for (const auto &obj : out.objects) {
      objects.push_back(obj.key);
    }
    if (ec != KVRGW_ERR_OK || !out.is_truncated) {
      break;
    }
    token = out.next_continuation_token;
  }
  return objects;
}

//--------------------------------------------------------------------------------
static void cmd_create_buckets(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                               const ParsedParams &p)
{
  std::cout << "create-buckets: count=" << p.buckets << " mode=" << p.mode
            << "\n";
  int created = 0;
  for (int i = 0; i < p.buckets; ++i) {
    std::string bname = "perf-bucket-" + std::to_string(i);
    const auto ec = service.create_bucket(tenant_id, bname);
    if (ec != KVRGW_ERR_OK) {
      std::cerr << "  failed to create " << bname << ": " << kvrgw_strerror(ec)
                << "\n";
      continue;
    }
    if (p.mode == "versioned" || p.mode == "suspended") {
      const auto vs =
          (p.mode == "versioned") ? VERSIONING_ENABLED : VERSIONING_SUSPENDED;
      const auto vec = service.put_bucket_versioning(tenant_id, bname, vs);
      if (vec != KVRGW_ERR_OK) {
        std::cerr << "  failed to set versioning on " << bname << ": "
                  << kvrgw_strerror(vec) << "\n";
      }
    }
    ++created;
  }
  std::cout << "  created " << created << " buckets\n";
}

//--------------------------------------------------------------------------------
static void cmd_put(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                    const std::string &tenant_name, const ParsedParams &p)
{
  if (p.duration == 0) {
    std::cerr << "ERROR: specify duration=\n";
    return;
  }
  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found. Run create-buckets first.\n";
    return;
  }
  if (static_cast<int>(all_buckets.size()) > kMaxBuckets) {
    std::cerr << "ERROR: too many buckets (" << all_buckets.size() << " > "
              << kMaxBuckets << ")\n";
    return;
  }

  std::cout << "put: c=" << p.concurrency << " duration=" << p.duration
            << "s buckets=" << all_buckets.size() << " burst=" << p.burst
            << " tiers=[";
  for (size_t i = 0; i < p.tiers.size(); ++i) {
    if (i > 0) {
      std::cout << ",";
    }
    std::cout << tier_label(p.tiers[i]);
  }
  std::cout << "]\n";

  for (auto obj_size : p.tiers) {
    service.latency_stats().reset();
    service.store().fdb_put_stats().reset();
    std::atomic<bool> stop{false};
    BenchResult result;
    std::vector<std::thread> threads;
    std::vector<PutWorkerResult> worker_results(p.concurrency);

    auto t0 = std::chrono::steady_clock::now();
    for (int t = 0; t < p.concurrency; ++t) {
      threads.emplace_back(put_worker, std::ref(service), tenant_id,
                           std::cref(all_buckets), obj_size, t, p.burst,
                           p.progress_sec, t0, std::ref(stop),
                           std::ref(worker_results[t]), std::ref(result));
    }

    std::this_thread::sleep_for(std::chrono::seconds(p.duration));
    stop.store(true, std::memory_order_relaxed);
    for (auto &th : threads) {
      th.join();
    }

    // Aggregate per-thread local counters into BenchResult
    int64_t total_ops = 0;
    for (int t = 0; t < p.concurrency; ++t) {
      total_ops += worker_results[t].ops;
      result.ops.fetch_add(worker_results[t].ops, std::memory_order_relaxed);
      result.retries.fetch_add(worker_results[t].retries,
                               std::memory_order_relaxed);
      result.errors.fetch_add(worker_results[t].errors,
                              std::memory_order_relaxed);
    }

    auto t1 = std::chrono::steady_clock::now();
    double elapsed = static_cast<double>(p.duration);

    std::string label = "PUT " + tier_label(obj_size);
    print_results(label.c_str(), result, elapsed, service.latency_stats());
    int num_buckets = static_cast<int>(all_buckets.size());
    uint64_t global_max = 0;
    for (int t = 0; t < p.concurrency; ++t) {
      for (int b = 0; b < num_buckets; ++b) {
        if (worker_results[t].bucket_seq[b] > global_max) {
          global_max = worker_results[t].bucket_seq[b];
        }
      }
    }

    // pad with objects to get a round number for verify
    int64_t pad_total = 0;
    for (int t = 0; t < p.concurrency; ++t) {
      for (int b = 0; b < num_buckets; ++b) {
        pad_total += static_cast<int64_t>(global_max - worker_results[t].bucket_seq[b]);
      }
    }

    if (pad_total > 0) {
      std::cout << "  padding: global_max_seq=" << global_max
                << " pad_objects=" << pad_total << "\n";
      std::vector<std::thread> pad_threads;
      for (int t = 0; t < p.concurrency; ++t) {
        pad_threads.emplace_back(put_pad_worker, std::ref(service), tenant_id,
                                 std::cref(all_buckets), obj_size, t,
                                 global_max, std::ref(worker_results[t]));
      }
      for (auto &th : pad_threads) {
        th.join();
      }
      std::cout << "  padding complete\n";
    }

    int64_t total_objects =
        static_cast<int64_t>(p.concurrency) * global_max * num_buckets;
    std::cout << "  total_objects=" << total_objects
              << " (threads=" << p.concurrency << " × seq=" << global_max
              << " × buckets=" << num_buckets << ")\n";
    print_fdb_put_stats(service.store());

    if (g_metadata_file) {
      std::ofstream mf(g_metadata_file);
      if (mf) {
        mf << "global_max_seq=" << global_max << "\n";
      }
    }
  }
}

static void cmd_get(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                    const std::string &tenant_name, const ParsedParams &p)
{
  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return;
  }
  std::cout << "get: c=" << p.concurrency << " buckets=" << all_buckets.size()
            << "\n";

  for (const auto &bname : all_buckets) {
    auto objects = list_all_objects(service, tenant_id, bname);
    if (objects.empty()) {
      continue;
    }

    service.latency_stats().reset();
    BenchResult result;
    std::atomic<int64_t> index{0};
    std::vector<std::thread> threads;

    const Stopwatch t0;
    for (int t = 0; t < p.concurrency; ++t) {
      threads.emplace_back(get_worker, std::ref(service), tenant_id,
                           std::cref(bname), std::cref(objects), t,
                           std::ref(index), std::ref(result));
    }
    for (auto &th : threads) {
      th.join();
    }
    double elapsed = t0.elapsed_seconds();

    std::string label =
        "GET " + bname + " (" + std::to_string(objects.size()) + " objs)";
    print_results(label.c_str(), result, elapsed, service.latency_stats());
  }
}

static void cmd_delete(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                       const std::string &tenant_name, const ParsedParams &p)
{
  if (p.count > 0) {
    std::string bname = "perf-bucket-0";
    std::cout << "delete: c=" << p.concurrency << " count=" << p.count
              << " bucket=" << bname << " (direct)\n";

    service.latency_stats().reset();
    BenchResult result;
    std::vector<std::thread> threads;

    int64_t per_thread = p.count / p.concurrency;
    int64_t remainder = p.count % p.concurrency;

    const Stopwatch t0;
    for (int t = 0; t < p.concurrency; ++t) {
      int64_t count_for_thread = per_thread + (t < remainder ? 1 : 0);
      int64_t seq_start = 0;
      int64_t seq_end = count_for_thread;
      threads.emplace_back(delete_direct_worker, std::ref(service), tenant_id,
                           std::cref(bname), t, seq_start, seq_end,
                           std::ref(result));
    }
    for (auto &th : threads) {
      th.join();
    }

    auto elapsed = t0.elapsed_seconds();
    std::string label =
        "DELETE " + bname + " (" + std::to_string(p.count) + " objs, direct)";
    print_results(label.c_str(), result, elapsed, service.latency_stats());
    return;
  }

  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return;
  }
  std::cout << "delete: c=" << p.concurrency
            << " buckets=" << all_buckets.size() << "\n";

  for (const auto &bname : all_buckets) {
    auto objects = list_all_objects(service, tenant_id, bname);
    if (objects.empty()) {
      continue;
    }

    service.latency_stats().reset();
    BenchResult result;
    std::atomic<int64_t> index{0};
    std::vector<std::thread> threads;

    const Stopwatch t0;
    for (int t = 0; t < p.concurrency; ++t) {
      threads.emplace_back(delete_worker, std::ref(service), tenant_id,
                           std::cref(bname), std::cref(objects), t,
                           std::ref(index), std::ref(result));
    }
    for (auto &th : threads) {
      th.join();
    }
    double elapsed = t0.elapsed_seconds();

    std::string label =
        "DELETE " + bname + " (" + std::to_string(objects.size()) + " objs)";
    print_results(label.c_str(), result, elapsed, service.latency_stats());
  }
}

static void delete_multi_worker(KvRgwServiceImpl &service,
                                tenant_id_t tenant_id,
                                const std::string &bucket_name,
                                const std::vector<std::string> &objects,
                                std::atomic<int64_t> &index,
                                BenchResult &result)
{
  const int batch_size = 100;
  int total = static_cast<int>(objects.size());
  while (true) {
    int64_t start = index.fetch_add(batch_size, std::memory_order_relaxed);
    if (start >= total) {
      break;
    }
    int64_t end = std::min(start + batch_size, static_cast<int64_t>(total));

    std::vector<std::string> keys(objects.begin() + start,
                                  objects.begin() + end);
    std::vector<KvRgwServiceImpl::DeleteMultiKeyOutcome> outcomes;
    const auto ec =
        service.delete_multi(tenant_id, bucket_name, keys, {}, &outcomes);
    result.ops.fetch_add(end - start, std::memory_order_relaxed);
    int err_n = 0;
    if (ec != KVRGW_ERR_OK) {
      err_n = static_cast<int>(end - start);
    }
    else {
      for (const auto &o : outcomes) {
        if (o.status ==
            KvRgwServiceImpl::DeleteMultiKeyOutcome::Status::Error) {
          ++err_n;
        }
      }
    }
    result.errors.fetch_add(err_n, std::memory_order_relaxed);
  }
}

static void cmd_delete_multi(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                             const std::string &tenant_name,
                             const ParsedParams &p)
{
  if (p.count > 0) {
    // Test deletion on non-existing objects
    std::string bname = "perf-bucket-0";
    std::cout << "::delete_multi non-existing objects: c=" << p.concurrency << " count=" << p.count
              << " bucket=" << bname << " (direct)\n";

    service.latency_stats().reset();
    BenchResult result;
    std::vector<std::thread> threads;

    int64_t per_thread = p.count / p.concurrency;
    int64_t remainder = p.count % p.concurrency;

    const Stopwatch t0;
    for (int t = 0; t < p.concurrency; ++t) {
      int64_t count_for_thread = per_thread + (t < remainder ? 1 : 0);
      int64_t seq_start = 0;
      int64_t seq_end = count_for_thread;
      threads.emplace_back(delete_multi_direct_worker, std::ref(service),
                           tenant_id, std::cref(bname), t, seq_start, seq_end,
                           std::ref(result));
    }
    for (auto &th : threads) {
      th.join();
    }
    double elapsed = t0.elapsed_seconds();

    std::string label = "DELETE-MULTI " + bname + " (" +
                        std::to_string(p.count) + " objs, direct)";
    print_results(label.c_str(), result, elapsed, service.latency_stats());
    return;
  }

  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return;
  }
  std::cout << "::delete-multi-worker: c=" << p.concurrency
            << " buckets=" << all_buckets.size() << "\n";

  for (const auto &bname : all_buckets) {
    auto objects = list_all_objects(service, tenant_id, bname);
    if (objects.empty()) {
      continue;
    }

    service.latency_stats().reset();
    BenchResult result;
    std::atomic<int64_t> index{0};
    std::vector<std::thread> threads;

    const Stopwatch t0;
    for (int t = 0; t < p.concurrency; ++t) {
      threads.emplace_back(delete_multi_worker, std::ref(service), tenant_id,
                           std::cref(bname), std::cref(objects),
                           std::ref(index), std::ref(result));
    }
    for (auto &th : threads) {
      th.join();
    }
    double elapsed = t0.elapsed_seconds();

    std::string label = "DELETE-MULTI " + bname + " (" +
                        std::to_string(objects.size()) + " objs)";
    print_results(label.c_str(), result, elapsed, service.latency_stats());
  }
}

static void cmd_delete_buckets(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                               const std::string &tenant_name,
                               const ParsedParams &p)
{
  auto all_buckets = list_all_buckets(service, tenant_id);
  std::cout << "delete-buckets: " << all_buckets.size() << " buckets\n";
  int deleted = 0;
  for (const auto &bname : all_buckets) {
    const auto ec = service.delete_bucket(tenant_id, bname);
    if (ec != KVRGW_ERR_OK) {
      std::cerr << "  failed to delete " << bname << ": " << kvrgw_strerror(ec)
                << "\n";
      continue;
    }
    ++deleted;
  }
  std::cout << "  deleted " << deleted << "/" << all_buckets.size() << "\n";
}

static void cmd_list_buckets(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                             const ParsedParams &p)
{
  service.latency_stats().reset();
  const Stopwatch t0;
  auto buckets = list_all_buckets(service, tenant_id);
  double elapsed = t0.elapsed_seconds();
  std::cout << "list-buckets: " << buckets.size() << " buckets in "
            << std::fixed << std::setprecision(3) << elapsed << "s\n";
}

static void cmd_list_objects(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                             const ParsedParams &p)
{
  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return;
  }
  std::cout << "list-objects: buckets=" << all_buckets.size() << "\n";

  for (const auto &bname : all_buckets) {
    const Stopwatch t0;
    auto objects = list_all_objects(service, tenant_id, bname);
    double elapsed = t0.elapsed_seconds();
    std::cout << "  " << bname << ": " << objects.size() << " objects in "
              << std::fixed << std::setprecision(3) << elapsed << "s\n";
  }
}

// --- Prepare helper ---

struct ThreadRange {
  std::string bucket_name;
  std::vector<std::string> keys;
};

// NOTE
// Function process a  single bucket; loading all its objects splitting them
// between threads.
// Inefficent code and only covers the first bucket
// Removed most callers; still used by cmd_copy() and cmd_delete_version()
// Consider rewrite them in the future
static std::vector<ThreadRange>
prepare_thread_ranges(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                      const std::string &tenant_name, int concurrency)
{
  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return {};
  }
  const auto &bname = all_buckets[0];
  auto objects = list_all_objects(service, tenant_id, bname);
  if (objects.empty()) {
    std::cerr << "ERROR: no objects in " << bname << ".\n";
    return {};
  }

  std::vector<ThreadRange> ranges(concurrency);
  for (size_t i = 0; i < objects.size(); ++i) {
    int tid = static_cast<int>(i % concurrency);
    ranges[tid].keys.push_back(objects[i]);
  }
  for (auto &r : ranges) {
    r.bucket_name = bname;
  }

  std::cout << "  prepared " << objects.size() << " objects across "
            << concurrency << " threads\n";
  return ranges;
}

// --- New workers ---

void copy_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                 const ThreadRange &range, BenchResult &result)
{
  for (const auto &key : range.keys) {
    ScopedRequestLatency _lat(service.latency_stats_, OpType::kCopyObject);
    std::string dst_key = "COPY_" + key.substr(4);
    KvRgwServiceImpl::CopyObjectRequest req;
    req.tenant_id = tenant_id;
    req.src_bucket_name = range.bucket_name;
    req.src_key = key;
    req.dst_bucket_name = range.bucket_name;
    req.dst_key = dst_key;
    KvRgwServiceImpl::CopyObjectResult out;
    const auto ec = service.copy_object(req, &out);
    if (ec == KVRGW_ERR_OK) {
      result.ops.fetch_add(1, std::memory_order_relaxed);
    }
    else {
      result.errors.fetch_add(1, std::memory_order_relaxed);
      result.record_error(ec);
    }
  }
}

void put_overwrite_standalone_worker(KvRgwServiceImpl &service,
                                     tenant_id_t tenant_id, uint64_t obj_size,
                                     int thread_id, int files_per_thread,
                                     int64_t overwrite_count, int num_buckets,
                                     int progress_sec,
                                     std::chrono::steady_clock::time_point t0,
                                     BenchResult &result)
{
  char bname[AWS_MAX_BUCKET_NAME];
  auto last_t = t0;
  int64_t last_count = 0;
  int64_t last_total_us = 0;
  for (int64_t i = 0; i <= overwrite_count; ++i) {
    for (int j = 0; j < files_per_thread; ++j) {
      const int file_id = thread_id * files_per_thread + j;
      const int bidx = file_id % num_buckets;
      std::snprintf(bname, sizeof(bname), "perf-bucket-%d", bidx);
      const auto name = make_object_name(thread_id, static_cast<uint64_t>(j));

      // Retriable FDB errors (e.g. storage server behind during a start-up
      // burst) are retried with backoff; only non-retriable errors, or
      // exhausted attempts, are reported as PUT_ERR.
      constexpr int kMaxAttempts = 10;
      auto backoff = std::chrono::milliseconds(5);
      for (int attempt = 1;; ++attempt) {
        ScopedRequestLatency _lat(service.latency_stats(), OpType::kPutObject);
        auto res = service.put_object(
            tenant_id, std::string_view(bname), name,
            g_put_buffer, obj_size, {}, obj_size, nullptr,
            std::span<const TagPair>(g_put_tag_pairs.data(), g_put_tag_count),
            std::span<const MetaPair>(g_put_meta_pairs.data(), g_put_meta_count));
        if (res.error_code == KVRGW_ERR_OK) {
          result.ops.fetch_add(1, std::memory_order_relaxed);
          break;
        }
        result.record_error(res.error_code);
        if (kvrgw::is_retriable(res.error_code) && attempt < kMaxAttempts) {
          result.retries.fetch_add(1, std::memory_order_relaxed);
          std::this_thread::sleep_for(backoff);
          backoff = std::min(backoff * 2, std::chrono::milliseconds(500));
          continue;
        }
        result.errors.fetch_add(1, std::memory_order_relaxed);
        std::cerr << "PUT_ERR t=" << thread_id << " key=" << name
                  << " bucket=" << bname << " code=" << res.error_code
                  << " msg=" << kvrgw_strerror(res.error_code) << "\n";
        break;
      }
      progress_tick(thread_id, progress_sec, OpType::kPutObject,
                    service.latency_stats(), t0, last_t, last_count,
                    last_total_us);
    }
  }
}

void delete_version_worker(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                           const ThreadRange &range, uint32_t versions,
                           int thread_id, BenchResult &result)
{
  if (versions == 0) {
    return;
  }
  std::mt19937 rng(static_cast<uint32_t>(thread_id));
  std::uniform_int_distribution<uint32_t> dist(0, versions - 1);
  for (const auto &key : range.keys) {
    ScopedRequestLatency _lat(service.latency_stats(),
                              OpType::kDeleteObjectVersion);
    uint32_t rand_val = dist(rng);
    version_id_t vid = version_id_t::generate_random_version_id(rand_val, versions);
    const auto ec = service.delete_object_version(tenant_id, range.bucket_name,
                                                  key, vid, nullptr);
    if (ec == KVRGW_ERR_OK) {
      result.ops.fetch_add(1, std::memory_order_relaxed);
    }
    else {
      result.errors.fetch_add(1, std::memory_order_relaxed);
      result.record_error(ec);
    }
  }
}

// --- New command handlers ---

static void cmd_copy(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                     const std::string &tenant_name, const ParsedParams &p)
{
  std::cout << "copy: c=" << p.concurrency << "\n";
  auto ranges = prepare_thread_ranges(service, tenant_id, tenant_name,
                                      p.concurrency);
  if (ranges.empty()) {
    return;
  }

  service.latency_stats().reset();
  BenchResult result;
  std::vector<std::thread> threads;

  const Stopwatch t0;
  for (int t = 0; t < p.concurrency; ++t) {
    threads.emplace_back(copy_worker, std::ref(service), tenant_id,
                         std::cref(ranges[t]), std::ref(result));
  }
  for (auto &th : threads) {
    th.join();
  }
  double elapsed = t0.elapsed_seconds();

  int64_t total = 0;
  for (const auto &r : ranges) {
    total += r.keys.size();
  }
  std::string label = "COPY (" + std::to_string(total) + " objs)";
  print_results(label.c_str(), result, elapsed, service.latency_stats());
}

static int parse_perf_bucket_index(std::string_view name)
{
  static constexpr char kPrefix[] = "perf-bucket-";
  static constexpr size_t kPrefixLen = sizeof(kPrefix) - 1;
  if (name.size() <= kPrefixLen || name.compare(0, kPrefixLen, kPrefix) != 0) {
    return -1;
  }
  return std::atoi(name.data() + kPrefixLen);
}

static void cmd_put_overwrite_standalone(KvRgwServiceImpl &service,
                                         tenant_id_t tenant_id,
                                         const ParsedParams &p)
{
  if (p.concurrency <= 0) {
    std::cerr << "PUT_ERR put-overwrite requires c=N (N > 0)\n";
    return;
  }
  if (p.base_files <= 0) {
    std::cerr
        << "PUT_ERR put-overwrite standalone requires base_files=N (N > 0)\n";
    return;
  }
  if (p.overwrite_count < 0) {
    std::cerr
        << "PUT_ERR put-overwrite standalone requires overwrite_count=N\n";
    return;
  }
  if (p.tiers.size() != 1) {
    std::cerr << "PUT_ERR standalone put-overwrite requires exactly one tiers= "
                 "size\n";
    return;
  }
  if (p.base_files % p.concurrency != 0) {
    std::cerr << "PUT_ERR base_files (" << p.base_files
              << ") must be divisible by c (" << p.concurrency << ")\n";
    return;
  }
  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "PUT_ERR no buckets found. Run create-buckets first.\n";
    return;
  }
  int num_buckets = 0;
  for (const auto &b : all_buckets) {
    int idx = parse_perf_bucket_index(b);
    if (idx < 0) {
      std::cerr << "PUT_ERR unexpected bucket name " << b << "\n";
      return;
    }
    if (idx + 1 > num_buckets) {
      num_buckets = idx + 1;
    }
  }
  if (static_cast<int>(all_buckets.size()) != num_buckets) {
    std::cerr << "PUT_ERR bucket names are not contiguous perf-bucket-0.."
              << (num_buckets - 1) << "\n";
    return;
  }
  if (p.base_files % num_buckets != 0) {
    std::cerr << "PUT_ERR base_files (" << p.base_files
              << ") must be divisible by buckets (" << num_buckets << ")\n";
    return;
  }
  const int files_per_thread = static_cast<int>(p.base_files / p.concurrency);
  const uint64_t obj_size = p.tiers[0];
  const int64_t writes_per_thread =
      static_cast<int64_t>(files_per_thread) * (p.overwrite_count + 1);

  std::cout << "put-overwrite: standalone c=" << p.concurrency
            << " base_files=" << p.base_files
            << " overwrite_count=" << p.overwrite_count
            << " files/thread=" << files_per_thread
            << " buckets=" << num_buckets << " tiers=[" << tier_label(obj_size)
            << "]\n";

  service.latency_stats().reset();
  service.store().fdb_put_stats().reset();
  BenchResult result;
  std::vector<std::thread> threads;

  auto t0 = std::chrono::steady_clock::now();
  for (int t = 0; t < p.concurrency; ++t) {
    threads.emplace_back(put_overwrite_standalone_worker, std::ref(service),
                         tenant_id, obj_size, t, files_per_thread,
                         p.overwrite_count, num_buckets, p.progress_sec, t0,
                         std::ref(result));
  }
  for (auto &th : threads) {
    th.join();
  }
  auto t1 = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(t1 - t0).count();

  const int64_t total = writes_per_thread * p.concurrency;
  std::string label = "PUT-OVERWRITE " + tier_label(obj_size) + " (" +
                      std::to_string(total) + " writes)";
  print_results(label.c_str(), result, elapsed, service.latency_stats());
  print_fdb_put_stats(service.store());
  std::cout << "put-overwrite complete\n";
}

static void cmd_put_overwrite(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                              const std::string &tenant_name,
                              const ParsedParams &p)
{
  if (p.tiers.empty()) {
    std::cerr << "ERROR: put-overwrite requires tiers= parameter\n";
    return;
  }
  if (p.base_files > 0 && p.overwrite_count < 0) {
    std::cerr << "ERROR: base_files= requires overwrite_count=\n";
    return;
  }
  if (p.base_files <= 0 && p.overwrite_count >= 0) {
    std::cerr << "ERROR: overwrite_count= requires base_files=\n";
    return;
  }
  assert(p.base_files > 0 && "base_files count must be non-zero");
  cmd_put_overwrite_standalone(service, tenant_id, p);
}

static void cmd_delete_version(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                               const std::string &tenant_name,
                               const ParsedParams &p)
{
  if (p.versions <= 0) {
    std::cerr << "ERROR: delete-version requires versions=N (must match prior "
                 "put-overwrite-versioned)\n";
    return;
  }
  std::cout << "delete-version: c=" << p.concurrency
            << " versions=" << p.versions << "\n";

  auto ranges = prepare_thread_ranges(service, tenant_id, tenant_name,
                                      p.concurrency);
  if (ranges.empty()) {
    return;
  }

  service.latency_stats().reset();
  BenchResult result;
  std::vector<std::thread> threads;
  uint32_t num_versions = static_cast<uint32_t>(p.versions);
  const Stopwatch t0;
  for (int t = 0; t < p.concurrency; ++t) {
    threads.emplace_back(delete_version_worker, std::ref(service), tenant_id,
                         std::cref(ranges[t]), num_versions, t, std::ref(result));
  }
  for (auto &th : threads) {
    th.join();
  }
  double elapsed = t0.elapsed_seconds();

  int64_t total = 0;
  for (const auto &r : ranges) {
    total += r.keys.size();
  }
  std::string label = "DELETE-VERSION (" + std::to_string(total) + " objs)";
  print_results(label.c_str(), result, elapsed, service.latency_stats());
}

// --- KeyIterator ---

class KeyIterator {
public:
  KeyIterator(std::string_view base_prefix, std::string_view base_suffix,
              int thread_count, int instance_count,
              const uint64_t *max_seq_per_instance, int bucket_idx = -1,
              int num_buckets = 1, uint64_t files_per_thread = 0)
      : thread_count_(thread_count), instance_count_(instance_count),
        max_seq_(max_seq_per_instance), thread_id_(0), instance_id_(0), seq_(0),
        done_(false), bucket_idx_(bucket_idx), num_buckets_(num_buckets),
        files_per_thread_(files_per_thread)
  {
    const int plen = static_cast<int>(base_prefix.size());
    const int slen = static_cast<int>(base_suffix.size());
    if (plen < 0 || slen < 0 ||
        plen + kNameMidLen + slen >= GET_OBJECT_NAME_MAX) {
      std::cerr << "ERROR: object name (prefix+mid+suffix) exceeds "
                << GET_OBJECT_NAME_MAX << "\n";
      done_ = true;
      len_ = 0;
      buf_[0] = '\0';
      return;
    }
    std::memcpy(buf_, base_prefix.data(), static_cast<size_t>(plen));
    buf_[plen] = '/';
    thread_pos_ = plen + 1;
    buf_[thread_pos_ + 4] = '/';
    instance_pos_ = thread_pos_ + 5;
    buf_[instance_pos_ + 2] = '_';
    seq_pos_ = instance_pos_ + 3;
    const int after_seq = seq_pos_ + 12;
    if (slen > 0) {
      std::memcpy(buf_ + after_seq, base_suffix.data(),
                  static_cast<size_t>(slen));
    }
    len_ = after_seq + slen;
    buf_[len_] = '\0';
    write_thread();
    write_instance();
    write_seq();
    skip_to_match();
  }

  bool next()
  {
    if (!advance_raw()) {
      return false;
    }
    skip_to_match();
    return !done_;
  }

  std::string_view view() const { return {buf_, static_cast<size_t>(len_)}; }

  void reset()
  {
    thread_id_ = 0;
    instance_id_ = 0;
    seq_ = 0;
    done_ = false;
    write_thread();
    write_instance();
    write_seq();
    skip_to_match();
  }

  uint64_t total_keys() const
  {
    if (bucket_idx_ < 0) {
      uint64_t total = 0;
      for (int i = 0; i < instance_count_; ++i) {
        total += max_seq_[i];
      }
      return static_cast<uint64_t>(thread_count_) * total;
    }
    uint64_t total = 0;
    for (int t = 0; t < thread_count_; ++t) {
      for (int i = 0; i < instance_count_; ++i) {
        for (uint64_t s = 0; s < max_seq_[i]; ++s) {
          const uint64_t file_id =
              static_cast<uint64_t>(t) * files_per_thread_ + s;
          if (static_cast<int>(file_id % static_cast<uint64_t>(num_buckets_)) ==
              bucket_idx_) {
            ++total;
          }
        }
      }
    }
    return total;
  }

  bool is_done() const { return done_; }

private:
  char buf_[GET_OBJECT_NAME_MAX];
  int len_;
  int thread_pos_, instance_pos_, seq_pos_;
  int thread_id_, instance_id_;
  uint64_t seq_;
  int thread_count_, instance_count_;
  const uint64_t *max_seq_;
  bool done_;
  int bucket_idx_;
  int num_buckets_;
  uint64_t files_per_thread_;

  bool in_bucket() const
  {
    if (bucket_idx_ < 0) {
      return true;
    }
    const uint64_t file_id =
        static_cast<uint64_t>(thread_id_) * files_per_thread_ + seq_;
    return static_cast<int>(file_id % static_cast<uint64_t>(num_buckets_)) ==
           bucket_idx_;
  }

  bool advance_raw()
  {
    if (done_) {
      return false;
    }
    ++seq_;
    if (seq_ >= max_seq_[instance_id_]) {
      seq_ = 0;
      ++instance_id_;
      if (instance_id_ >= instance_count_) {
        instance_id_ = 0;
        ++thread_id_;
        if (thread_id_ >= thread_count_) {
          done_ = true;
          return false;
        }
        write_thread();
      }
      write_instance();
    }
    write_seq();
    return true;
  }

  void skip_to_match()
  {
    while (!done_ && !in_bucket()) {
      if (!advance_raw()) {
        break;
      }
    }
  }

  void write_thread()
  {
    buf_[thread_pos_] = '0' + (thread_id_ / 1000) % 10;
    buf_[thread_pos_ + 1] = '0' + (thread_id_ / 100) % 10;
    buf_[thread_pos_ + 2] = '0' + (thread_id_ / 10) % 10;
    buf_[thread_pos_ + 3] = '0' + thread_id_ % 10;
  }
  void write_instance()
  {
    buf_[instance_pos_] = '0' + (instance_id_ / 10) % 10;
    buf_[instance_pos_ + 1] = '0' + instance_id_ % 10;
  }
  void write_seq()
  {
    uint64_t s = seq_;
    for (int i = 11; i >= 0; --i) {
      buf_[seq_pos_ + i] = '0' + static_cast<char>(s % 10);
      s /= 10;
    }
  }
};

// --- list-test command ---
//--------------------------------------------------------------------------------
static void cmd_list_test(KvRgwServiceImpl &service, tenant_id_t tenant_id,
                          const std::string &opts)
{
  bool blind = false;
  bool quiet = false;
  bool all_versions = false;
  bool ryw_cache_enabled = false;
  int max_pages = 0;
  int progress_interval = 100;
  {
    std::istringstream iss(opts);
    std::string token;
    while (iss >> token) {
      if (token == "--blind") {
        blind = true;
      }
      else if (token == "--quiet") {
        quiet = true;
      }
      else if (token == "--all-versions") {
        all_versions = true;
      }
      else if (token == "--ryw-cache=enabled") {
        ryw_cache_enabled = true;
      }
      else if (token == "--ryw-cache=disabled") {
        ryw_cache_enabled = false;
      }
      else if (token.rfind("--max-pages=", 0) == 0) {
        max_pages = std::atoi(token.c_str() + 12);
      }
      else if (token.rfind("--progress=", 0) == 0) {
        progress_interval = std::atoi(token.c_str() + 11);
      }
    }
  }

  if (quiet && progress_interval > 0) {
    std::cerr << "ERROR: --quiet and --progress are mutually exclusive\n";
    return;
  }

  auto all_buckets = list_all_buckets(service, tenant_id);
  if (all_buckets.empty()) {
    std::cerr << "ERROR: no buckets found.\n";
    return;
  }

  if (!g_metadata_file) {
    std::cerr << "ERROR: KVRGW_METADATA_FILE not set. Run via "
                 "run_perf_from_def.sh.\n";
    return;
  }

  // Derive merged metadata path from per-instance file's directory
  std::string meta_path(g_metadata_file);
  auto last_slash = meta_path.rfind('/');
  std::string merged_meta =
      (last_slash != std::string::npos)
          ? meta_path.substr(0, last_slash + 1) + "test_metadata.txt"
          : "test_metadata.txt";

  int threads = 0, instances = 0, meta_buckets = 0;
  uint64_t max_seq_arr[128]{};
  std::string workload;
  std::string version_state;
  int64_t base_files = 0;
  int64_t overwrite_count = 0;

  {
    std::ifstream mf(merged_meta);
    if (!mf) {
      std::cerr << "ERROR: cannot open " << merged_meta << "\n";
      return;
    }
    std::string line;
    while (std::getline(mf, line)) {
      if (line.rfind("threads=", 0) == 0) {
        threads = std::atoi(line.c_str() + 8);
      }
      else if (line.rfind("instances=", 0) == 0) {
        instances = std::atoi(line.c_str() + 10);
      }
      else if (line.rfind("buckets=", 0) == 0) {
        meta_buckets = std::atoi(line.c_str() + 8);
      }
      else if (line.rfind("workload=", 0) == 0) {
        workload = line.substr(9);
      }
      else if (line.rfind("version_state=", 0) == 0) {
        version_state = line.substr(14);
      }
      else if (line.rfind("base_files=", 0) == 0) {
        base_files = std::atoll(line.c_str() + 11);
      }
      else if (line.rfind("overwrite_count=", 0) == 0) {
        overwrite_count = std::atoll(line.c_str() + 16);
      }
      else if (line.rfind("max_seq_", 0) == 0) {
        auto eq = line.find('=');
        if (eq != std::string::npos) {
          int idx = std::atoi(line.c_str() + 8);
          if (idx >= 0 && idx < 128) {
            max_seq_arr[idx] = std::stoull(line.substr(eq + 1));
          }
        }
      }
    }
  }

  if (threads <= 0 || instances <= 0) {
    std::cerr << "ERROR: invalid metadata (threads=" << threads
              << " instances=" << instances << ")\n";
    return;
  }

  if (all_versions && version_state != "versioned") {
    std::cerr << "ERROR: --all-versions requires version_state=versioned (got '"
              << version_state << "')\n";
    return;
  }

  const bool overwrite = (workload == "put-overwrite");
  uint64_t files_per_thread = 0;
  if (overwrite) {
    if (base_files <= 0 || meta_buckets <= 0) {
      std::cerr << "ERROR: put-overwrite list-test requires base_files and "
                   "buckets in metadata\n";
      return;
    }
    if (base_files % threads != 0) {
      std::cerr << "ERROR: base_files (" << base_files
                << ") not divisible by threads (" << threads << ")\n";
      return;
    }
    if (base_files % meta_buckets != 0) {
      std::cerr << "ERROR: base_files (" << base_files
                << ") not divisible by buckets (" << meta_buckets << ")\n";
      return;
    }
    files_per_thread = static_cast<uint64_t>(base_files / threads);
    for (int i = 0; i < instances && i < 128; ++i) {
      max_seq_arr[i] = files_per_thread;
    }
  }

  int64_t num_vers = 1;
  if (all_versions && overwrite) {
    if (overwrite_count > static_cast<int64_t>(kFirstVersionId.raw())) {
      std::cerr << "ERROR: overwrite_count too large for version_id space\n";
      return;
    }
    num_vers = overwrite_count + 1;
  }

  std::string prefix(g_key_prefix);
  std::string suffix(g_key_suffix);
  std::string prefix_slash = prefix + "/";

  std::cout << "list-test: prefix=" << prefix << " suffix=" << suffix
            << " threads=" << threads << " instances=" << instances
            << " buckets=" << all_buckets.size();
  if (overwrite) {
    std::cout << " workload=put-overwrite base_files=" << base_files;
  }
  if (blind) {
    std::cout << " --blind";
  }
  if (quiet) {
    std::cout << " --quiet";
  }
  if (all_versions) {
    std::cout << " --all-versions num_vers=" << num_vers;
  }
  std::cout << " --ryw-cache=" << (ryw_cache_enabled ? "enabled" : "disabled");
  if (max_pages > 0) {
    std::cout << " --max-pages=" << max_pages;
  }
  std::cout << " --progress=" << progress_interval;
  std::cout << "\n";

  auto fmt_M = [](uint64_t n, char *buf, size_t buflen) -> const char * {
    snprintf(buf, buflen, "%6.1fM", n / 1000000.0);
    return buf;
  };
  auto fmt_K = [](uint64_t n, char *buf, size_t buflen) -> const char * {
    snprintf(buf, buflen, "%6.1fK", n / 1000.0);
    return buf;
  };

  int total_pages = 0;
  uint64_t total_keys = 0;
  int buckets_done = 0;
  std::vector<int64_t> all_latencies;
  bool failed = false;
  bool global_limit_hit = false;
  uint64_t expected_per_bucket = 0;
  uint64_t prev_keys = 0;
  double prev_elapsed = 0.0;

  if (ryw_cache_enabled) {
    service.set_listing_disable_ryw(false);
  }

  service.latency_stats().reset_list_scan_stats();

  auto t0_total = std::chrono::steady_clock::now();

  for (const auto &bname : all_buckets) {
    if (global_limit_hit) {
      break;
    }

    int bucket_idx = -1;
    int num_b = 1;
    uint64_t fpt = 0;
    if (overwrite) {
      bucket_idx = parse_perf_bucket_index(bname);
      if (bucket_idx < 0 || bucket_idx >= meta_buckets) {
        std::cerr << "  FAIL: unexpected bucket name " << bname << "\n";
        failed = true;
        break;
      }
      num_b = meta_buckets;
      fpt = files_per_thread;
    }

    KeyIterator iter(prefix, suffix, threads, instances, max_seq_arr,
                     bucket_idx, num_b, fpt);
    if (iter.view().empty()) {
      failed = true;
      break;
    }
    if (expected_per_bucket == 0) {
      expected_per_bucket = iter.total_keys();
      if (all_versions) {
        expected_per_bucket *= static_cast<uint64_t>(num_vers);
      }
    }

    std::string token;
    std::string key_marker;
    version_id_t vid_marker{};
    version_id_t exp_vid{};
    int64_t ver_i = 0;

    while (true) {
      if (max_pages > 0 && total_pages >= max_pages) {
        global_limit_hit = true;
        break;
      }

      const Stopwatch t0;
      KvrgwErrorCode ec;
      bool truncated = false;
      size_t nentries = 0;

      if (all_versions) {
        KvRgwServiceImpl::ListObjectVersionsResult out;
        ec = service.list_object_versions(tenant_id, bname, prefix_slash, 1000,
                                          key_marker, vid_marker, &out);
        all_latencies.push_back(t0.elapsed_us());
        if (ec != KVRGW_ERR_OK) {
          std::cerr << "  FAIL: bucket=" << bname
                    << " list_object_versions error=" << kvrgw_strerror(ec)
                    << "\n";
          failed = true;
          break;
        }
        nentries = out.versions.size();
        if (!blind) {
          for (const auto &obj : out.versions) {
            if (iter.is_done()) {
              std::cerr << "  FAIL: bucket=" << bname << " page=" << total_pages
                        << " extra key=" << obj.key << "\n";
              failed = true;
              break;
            }
            if (obj.key != iter.view()) {
              std::cerr << "  FAIL: bucket=" << bname << " page=" << total_pages
                        << " got=" << obj.key << " expected=" << iter.view()
                        << "\n";
              failed = true;
              break;
            }
            if (obj.is_delete_marker) {
              std::cerr << "  FAIL: bucket=" << bname
                        << " unexpected delete marker key=" << obj.key << "\n";
              failed = true;
              break;
            }

            const bool exp_latest = (ver_i == 0);
            if (obj.is_latest != exp_latest) {
              std::cerr << "  FAIL: bucket=" << bname << " key=" << obj.key
                        << " is_latest=" << obj.is_latest
                        << " expected=" << exp_latest << "\n";
              failed = true;
              break;
            }
            if (ver_i != 0 && obj.version_id != exp_vid) {
              std::cerr << "  FAIL: bucket=" << bname << " key=" << obj.key
                        << " vid=0x" << std::hex << obj.version_id
                        << " expected=0x" << exp_vid << std::dec << "\n";
              failed = true;
              break;
            }
            if (ver_i + 1 == num_vers) {
              if (obj.version_id != kFirstVersionId) {
                std::cerr << "  FAIL: bucket=" << bname << " key=" << obj.key
                          << " vid=0x" << std::hex << obj.version_id
                          << " expected oldest=0x" << kFirstVersionId
                          << std::dec << "\n";
                failed = true;
                break;
              }
              ver_i = 0;
              iter.next();
            } else {
              exp_vid = obj.version_id.prev_vid();
              ++ver_i;
            }
            ++total_keys;
          }
          if (failed) {
            break;
          }
        }
        else {
          total_keys += nentries;
        }
        truncated = out.is_truncated;
        key_marker = out.next_key_marker;
        vid_marker = out.next_version_id_marker;
      }
      else {
        KvRgwServiceImpl::ListObjectsResult out;
        ec = service.list_objects(tenant_id, bname, prefix_slash, {}, 1000,
                                  token, {}, &out);
        all_latencies.push_back(t0.elapsed_us());
        if (ec != KVRGW_ERR_OK) {
          std::cerr << "  FAIL: bucket=" << bname
                    << " list_objects error=" << kvrgw_strerror(ec) << "\n";
          failed = true;
          break;
        }
        nentries = out.objects.size();
        if (!blind) {
          for (const auto &obj : out.objects) {
            if (iter.is_done()) {
              std::cerr << "  FAIL: bucket=" << bname << " page=" << total_pages
                        << " extra key=" << obj.key << "\n";
              failed = true;
              break;
            }
            if (obj.key != iter.view()) {
              std::cerr << "  FAIL: bucket=" << bname << " page=" << total_pages
                        << " got=" << obj.key << " expected=" << iter.view()
                        << "\n";
              failed = true;
              break;
            }
            iter.next();
            ++total_keys;
          }
          if (failed) {
            break;
          }
        }
        else {
          total_keys += nentries;
        }
        truncated = out.is_truncated;
        token = out.next_continuation_token;
      }

      ++total_pages;
      if (!quiet && progress_interval > 0 &&
          total_pages % progress_interval == 0) {
        double elapsed_so_far = std::chrono::duration<double>(
                                    std::chrono::steady_clock::now() - t0_total)
                                    .count();
        double cum_kps = elapsed_so_far > 0 ? total_keys / elapsed_so_far : 0;
        double cum_pps = elapsed_so_far > 0 ? total_pages / elapsed_so_far : 0;
        double dt = elapsed_so_far - prev_elapsed;
        double int_kps = dt > 0 ? (total_keys - prev_keys) / dt : 0;
        char pages_buf[32], keys_buf[32];
        char elapsed_buf[32];
        char list_stats_buf[64];
        snprintf(elapsed_buf, sizeof(elapsed_buf), "%6.1f", elapsed_so_far);
        snprintf(
            list_stats_buf, sizeof(list_stats_buf),
            "%6lld avg_range_scan_us, %2lld avg iter per call",
            static_cast<long long>(service.latency_stats().avg_range_scan_us()),
            static_cast<long long>(
                service.latency_stats().avg_list_iter_per_call()));
        std::cerr << "  progress: "
                  << fmt_K(total_pages, pages_buf, sizeof(pages_buf))
                  << " pages " << fmt_M(total_keys, keys_buf, sizeof(keys_buf))
                  << " keys " << elapsed_buf << "s elapsed"
                  << " (" << static_cast<int64_t>(cum_kps) << " keys/s, "
                  << static_cast<int64_t>(cum_pps) << " pages/s)"
                  << " interval: " << static_cast<int64_t>(int_kps) << " keys/s"
                  << " " << list_stats_buf << "\n";
        prev_keys = total_keys;
        prev_elapsed = elapsed_so_far;
      }
      if (!truncated) {
        break;
      }
    }

    if (failed) {
      break;
    }
    if (!blind && !global_limit_hit && (!iter.is_done() || ver_i != 0)) {
      std::cerr << "  FAIL: bucket=" << bname
                << " iterator not exhausted (missing keys)\n";
      failed = true;
      break;
    }
    ++buckets_done;
  }

  if (ryw_cache_enabled) {
    service.set_listing_disable_ryw(true);
  }

  auto t1_total = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(t1_total - t0_total).count();

  uint64_t expected_total = expected_per_bucket * all_buckets.size();

  std::cerr << "\n\n\n=== LIST-TEST Summary ===\n";
  double sum_kps = elapsed > 0 ? total_keys / elapsed : 0;
  double sum_pps = elapsed > 0 ? total_pages / elapsed : 0;
  std::cout << "  buckets=" << buckets_done << "/" << all_buckets.size()
            << " pages=" << total_pages << " keys=" << total_keys
            << " elapsed=" << std::fixed << std::setprecision(1) << elapsed
            << "s"
            << " (" << static_cast<int64_t>(sum_kps) << " keys/s, "
            << static_cast<int64_t>(sum_pps) << " pages/s)\n";

  if (!all_latencies.empty()) {
    std::sort(all_latencies.begin(), all_latencies.end());
    int n = static_cast<int>(all_latencies.size());
    int64_t mn = all_latencies.front();
    int64_t mx = all_latencies.back();
    int64_t sum = 0;
    for (auto v : all_latencies) {
      sum += v;
    }
    double avg = static_cast<double>(sum) / n;
    auto pctl = [&](double p) -> int64_t {
      double k = (p / 100.0) * (n - 1);
      int f = static_cast<int>(k);
      int c = std::min(f + 1, n - 1);
      return all_latencies[f] +
             static_cast<int64_t>((all_latencies[c] - all_latencies[f]) *
                                  (k - f));
    };
    int64_t med = pctl(50), p95 = pctl(95), p99 = pctl(99);
    std::cout << "  Page latency: min=" << std::setprecision(1) << mn / 1000.0
              << "ms max=" << mx / 1000.0 << "ms avg=" << avg / 1000.0
              << "ms median=" << med / 1000.0 << "ms p95=" << p95 / 1000.0
              << "ms p99=" << p99 / 1000.0 << "ms\n";
  }

  if (!blind) {
    if (failed) {
      std::cout << "  Verification: FAIL\n";
    }
    else if (global_limit_hit) {
      std::cout << "  Verification: PASS (partial, " << total_keys
                << " keys checked)\n";
    }
    else {
      std::cout << "  Verification: PASS (" << total_keys << "/"
                << expected_total << " keys)\n";
    }
  }
}

// --- Main command loop ---
//--------------------------------------------------------------------------------
int run_perf_driver(KvRgwRuntime &runtime)
{
  PerfConfig pcfg;
  pcfg.perf_data_store = runtime.perf_data_store();
  return run_perf_driver(runtime.service(), runtime.store(), pcfg);
}

//--------------------------------------------------------------------------------
static int process_prefix()
{
  if (const char *kp = std::getenv("KVRGW_KEY_PREFIX"); kp && kp[0] != '\0') {
    strncpy(g_key_prefix, kp, sizeof(g_key_prefix) - 1);
    g_key_prefix[sizeof(g_key_prefix) - 1] = '\0';
    g_prefix_len = static_cast<int>(strlen(g_key_prefix));
    return 0;  // explicit prefix wins — skip KVRGW_PREFIX_LEN/random generation entirely
  }

  if (const char *rpk = std::getenv("KVRGW_RANDOM_PREFIX_PER_KEY")) {
    if (strcasecmp(rpk, "yes") == 0 || strcasecmp(rpk, "true") == 0) {
      g_random_prefix_per_key = true;
    }
    else if (strcasecmp(rpk, "no") == 0 || strcasecmp(rpk, "false") == 0) {
      g_random_prefix_per_key = false;
    }
    else {
      std::cerr << "ERROR: KVRGW_RANDOM_PREFIX_PER_KEY is set to " << rpk << "\n";
      return 1;
    }
  }

  if (const char *pl = std::getenv("KVRGW_PREFIX_LEN")) {
    if (pl[0] == '\0') [[unlikely]] {
      std::cerr << "ERROR: KVRGW_PREFIX_LEN cannot be empty\n";
      return 1;
    }
    g_prefix_len = std::atoi(pl);
    if (g_prefix_len < 0 || g_prefix_len > kKeyPrefixMaxLen) {
      std::cerr << "ERROR: KVRGW_PREFIX_LEN must be between 0 and "
                << kKeyPrefixMaxLen << ", got: '" << pl << "'\n";
      return 1;
    }
    if (!g_random_prefix_per_key) {
      fill_buffer_random(std::span<char>(g_key_prefix, static_cast<size_t>(g_prefix_len)),
                         static_cast<size_t>(g_prefix_len));
      g_key_prefix[g_prefix_len] = '\0';
    }
  }
  else {
    const char *default_prefix = "perf";
    size_t default_prefix_len = strlen(default_prefix);
    assert(default_prefix_len < sizeof(g_key_prefix));
    strncpy(g_key_prefix, default_prefix, sizeof(g_key_prefix));
    g_prefix_len = default_prefix_len;
  }

  return 0;
}

//--------------------------------------------------------------------------------
static int process_suffix()
{
  if (const char *ks = std::getenv("KVRGW_KEY_SUFFIX"); ks && ks[0] != '\0') {
    strncpy(g_key_suffix, ks, sizeof(g_key_suffix) - 1);
    g_key_suffix[sizeof(g_key_suffix) - 1] = '\0';
    g_suffix_len = static_cast<int>(strlen(g_key_suffix));
    if (g_prefix_len + g_suffix_len > kKeyPrefixMaxLen) {
      std::cerr << "ERROR: prefix_len + suffix_len exceeds " << kKeyPrefixMaxLen << "\n";
      return 1;
    }
    return 0;  // explicit suffix wins — skip KVRGW_SUFFIX_LEN/random generation entirely
  }

  if (const char *sl = std::getenv("KVRGW_SUFFIX_LEN")) {
    if (sl[0] == '\0') [[unlikely]] {
      std::cerr << "ERROR: KVRGW_SUFFIX_LEN cannot be empty\n";
      return 1;
    }

    g_suffix_len = std::atoi(sl);
    if (g_suffix_len < 0 || g_suffix_len > kKeyPrefixMaxLen) {
      std::cerr << "ERROR: KVRGW_SUFFIX_LEN must be between 0 and "
                << kKeyPrefixMaxLen << ", got: '" << sl << "'\n";
      return 1;
    }
  }

  if (g_suffix_len > 0) {
    fill_buffer_random(std::span<char>(g_key_suffix, static_cast<size_t>(g_suffix_len)),
                       static_cast<size_t>(g_suffix_len));
    g_key_suffix[g_suffix_len] = '\0';
  }

  if (g_prefix_len + g_suffix_len > kKeyPrefixMaxLen) {
    std::cerr << "ERROR: prefix_len + suffix_len exceeds " << kKeyPrefixMaxLen << "\n";
    return 1;
  }

  return 0;
}

//--------------------------------------------------------------------------------
int run_perf_driver(KvRgwServiceImpl &service, KvStore &store,
                    const PerfConfig &config)
{
  if (const char *iid = std::getenv("KVRGW_INSTANCE_ID")) {
    g_instance_id = std::atoi(iid);
  }

  int ret = process_prefix();
  if (ret != 0) [[unlikely]] {
    return ret;
  }

  ret = process_suffix();
  if (ret != 0) [[unlikely]] {
    return ret;
  }

  if (!init_put_tags()) {
    return 1;
  }

  if (!init_put_metadata()) {
    return 1;
  }

  g_metadata_file = std::getenv("KVRGW_METADATA_FILE");

  std::cout << "=== KV-RGW Perf Driver (interactive) ===\n";
  std::cout << "tenant=" << config.tenant_name
            << " instance_id=" << g_instance_id
            << " prefix_len=" << g_prefix_len
            << " suffix_len=" << g_suffix_len
            << " random_prefix_per_key=" << (g_random_prefix_per_key ? "yes" : "no")
            << " prefix=" << (g_random_prefix_per_key ? "<random_per_key>" : g_key_prefix)
            << " suffix=" << g_key_suffix << "\n";
  std::cout << "Commands: create-buckets, put, get, delete, "
               "delete-multi,\n"
            << "          copy, put-overwrite, "
               "delete-version,\n"
            << "          delete-buckets, list-buckets, list-objects, "
               "list-test, get-test, set-batch, quit\n";
  std::cout << "Example: put c=128 tiers=128,4096,8192 duration=300 "
               "[--progress-sec=N]\n";
  std::cout
      << "         list-test [--blind] [--quiet] [--all-versions] "
         "[--ryw-cache=enabled|disabled] [--max-pages=N] [--progress=N]\n\n";

  tenant_id_t tenant_id = 0;
  {
    auto tid = service.resolve_tenant_id(config.tenant_name);
    if (!tid || !*tid) {
      tenant_id_t created = 0;
      service.add_tenant(config.tenant_name, &created);
      tid = service.resolve_tenant_id(config.tenant_name);
    }
    if (!tid || !*tid) {
      std::cerr << "tenant resolution failed for: " << config.tenant_name
                << "\n";
      return 1;
    }
    tenant_id = **tid;
  }

  std::string line;
  std::cout << "perf> " << std::flush;
  while (std::getline(std::cin, line)) {
    if (line.empty()) {
      std::cout << "perf> " << std::flush;
      continue;
    }

    std::string cmd;
    std::string rest;
    auto sp = line.find(' ');
    if (sp == std::string::npos) {
      cmd = line;
    }
    else {
      cmd = line.substr(0, sp);
      rest = line.substr(sp + 1);
    }

    if (cmd == "quit" || cmd == "exit") {
      std::cout << "bye\n";
      return 0;
    }

    auto params = parse_params(rest);

    if (cmd == "create-buckets") {
      cmd_create_buckets(service, tenant_id, params);
    }
    else if (cmd == "put") {
      if (params.tiers.empty()) {
        std::cerr << "ERROR: put requires tiers= parameter\n";
      }
      else {
        cmd_put(service, tenant_id, config.tenant_name, params);
      }
    }
    else if (cmd == "get") {
      cmd_get(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "delete") {
      cmd_delete(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "delete-multi") {
      cmd_delete_multi(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "copy") {
      cmd_copy(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "put-overwrite") {
      cmd_put_overwrite(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "delete-version") {
      cmd_delete_version(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "delete-buckets") {
      cmd_delete_buckets(service, tenant_id, config.tenant_name, params);
    }
    else if (cmd == "list-buckets") {
      cmd_list_buckets(service, tenant_id, params);
    }
    else if (cmd == "list-objects") {
      cmd_list_objects(service, tenant_id, params);
    }
    else if (cmd == "list-test") {
      cmd_list_test(service, tenant_id, rest);
    }
    else if (cmd == "set-batch") {
      auto tc = service.tier_config_state().active_copy();
      std::istringstream iss(rest);
      std::string token;
      while (iss >> token) {
        if (token.rfind("size=", 0) == 0) {
          tc.batch_size = std::atoi(token.c_str() + 5);
        }
        else if (token.rfind("timeout=", 0) == 0) {
          tc.batch_timeout_us = std::atoi(token.c_str() + 8);
        }
        else if (token.rfind("threads=", 0) == 0) {
          tc.batch_threads = std::atoi(token.c_str() + 8);
        }
      }
      service.tier_config_state().try_stage(tc);
      service.tier_config_state().maybe_apply_pending();
      service.batch_queue().stop();
      if (tc.batch_size > 1) {
        service.batch_queue().start(tc.batch_threads);
      }
      std::cout << "batch: size=" << tc.batch_size
                << " timeout=" << tc.batch_timeout_us << "us"
                << " threads=" << tc.batch_threads << "\n";
    }
    else if (cmd == "batch-stats") {
      auto &s = service.batch_queue().stats();
      auto &ls = service.latency_stats();
      int64_t bc = s.attempted_batch_commits.load();
      int64_t te = s.attempted_total_entries_batch.load();
      double avg_bs = bc > 0 ? static_cast<double>(te) / bc : 0;
      int64_t avg_wait = bc > 0 ? s.attempted_total_wait_us.load() / bc : 0;
      double avg_qsz =
          bc > 0
              ? static_cast<double>(s.total_queue_size_at_extract.load()) / bc
              : 0;
      int64_t cbc = s.committed_batch_commits.load();
      int64_t cte = s.committed_total_entries.load();
      std::cout << "attempted_batch_commits=" << bc
                << " attempted_entries_batched=" << te
                << " attempted_avg_batch_size=" << std::fixed << std::setprecision(1)
                << avg_bs
                << " attempted_min_batch_size=" << s.attempted_min_batch_size.load()
                << " attempted_max_batch_size=" << s.attempted_max_batch_size.load()
                << " attempted_inline_only_commits=" << s.attempted_inline_only_batch_commits.load()
                << " attempted_avg_wait_us=" << avg_wait
                << " attempted_min_wait_us=" << s.attempted_min_wait_us.load()
                << " attempted_max_wait_us=" << s.attempted_max_wait_us.load()
                << " committed_batch_commits=" << cbc
                << " committed_total_entries=" << cte
                << " committed_inline_only_commits=" << s.committed_inline_only_batch_commits.load()
                << " conflict_pushbacks=" << s.conflict_pushbacks.load()
                << " avg_queue_size=" << std::setprecision(1) << avg_qsz
                << " fallback_to_single_count=" << s.fallback_to_single_count.load()
                << " txn_retries=" << ls.txn_retries.load()
                << " txn_hard_failures=" << ls.txn_hard_failures.load()
                << " txn_max_retries_exceeded="
                << ls.txn_max_retries_exceeded.load() << "\n";
      s.reset();
    }
    else if (cmd == "set-sim-disk-write-us") {
      if (!config.perf_data_store) {
        std::cerr << "ERROR: not in perf data store mode\n";
      }
      else {
        int64_t us = rest.empty() ? 0 : std::atoll(rest.c_str());
        config.perf_data_store->set_sim_write_us(us);
        std::cout << "sim_disk_write_us=" << us << "\n";
      }
    }
    else if (cmd == "set-sim-disk-read-us") {
      if (!config.perf_data_store) {
        std::cerr << "ERROR: not in perf data store mode\n";
      }
      else {
        int64_t us = rest.empty() ? 0 : std::atoll(rest.c_str());
        config.perf_data_store->set_sim_read_us(us);
        std::cout << "sim_disk_read_us=" << us << "\n";
      }
    }
    else if (cmd == "get-sim-disk") {
      if (!config.perf_data_store) {
        std::cerr << "ERROR: not in perf data store mode\n";
      }
      else {
        std::cout << "sim_disk_write_us="
                  << config.perf_data_store->sim_write_us()
                  << " sim_disk_read_us="
                  << config.perf_data_store->sim_read_us() << "\n";
      }
    }
    else {
      std::cerr << "unknown command: " << cmd << "\n";
    }

    std::cout << "perf> " << std::flush;
  }

  return 0;
}

} // namespace kvrgw
