// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_catalog.h"
#include "rgw_iceberg_ffi.h"

#include <algorithm>
#include <chrono>
#include <thread>

#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/post.hpp>
#include <fmt/format.h>

#include "common/ceph_json.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "rgw_common.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

enum {
  l_rgw_iceberg_first = 980000,
  l_rgw_iceberg_commits,
  l_rgw_iceberg_conflicts,
  l_rgw_iceberg_retries,
  l_rgw_iceberg_unknown_resolved,
  l_rgw_iceberg_unknown_unresolved,
  l_rgw_iceberg_locks_resolved,
  l_rgw_iceberg_gc_versions_removed,
  l_rgw_iceberg_slowdowns,
  l_rgw_iceberg_last,
};

std::atomic<CatalogService*> g_catalog_service{nullptr};

struct ScopedMetaResult {
  RgwIcebergMetadataResult res{};
  ~ScopedMetaResult() { rgw_iceberg_free_metadata_result(&res); }
};

struct ScopedSummaryResult {
  RgwIcebergSummaryResult res{};
  ~ScopedSummaryResult() { rgw_iceberg_free_summary_result(&res); }
};

struct InflightGuard {
  std::atomic<uint32_t>& counter;
  bool active = false;
  InflightGuard(std::atomic<uint32_t>& c, uint32_t limit) : counter(c) {
    uint32_t cur = counter.load(std::memory_order_relaxed);
    while (cur < limit) {
      if (counter.compare_exchange_weak(cur, cur + 1, std::memory_order_acquire)) {
        active = true;
        return;
      }
    }
  }
  ~InflightGuard() {
    if (active) {
      counter.fetch_sub(1, std::memory_order_release);
    }
  }
};

CatalogError rust_err_to_catalog(int32_t code,
                                 const char* err_type,
                                 const char* err_msg) {
  std::string t = err_type ? err_type : "InternalServerError";
  std::string m = err_msg ? err_msg : "Metadata operation failed";
  switch (code) {
    case RGW_ICEBERG_ERR_BAD_REQUEST:
      return CatalogError::bad_request(std::move(m));
    case RGW_ICEBERG_ERR_NOT_FOUND:
      return CatalogError::not_found(std::move(t), std::move(m));
    case RGW_ICEBERG_ERR_CONFLICT:
      return CatalogError::conflict(std::move(t), std::move(m));
    default:
      return CatalogError::internal(std::move(m));
  }
}

std::string strip_etag_quotes(std::string_view v) {
  while (!v.empty() && (v.front() == ' ' || v.front() == '\t')) v.remove_prefix(1);
  while (!v.empty() && (v.back() == ' ' || v.back() == '\t')) v.remove_suffix(1);
  if (v.starts_with("W/")) v.remove_prefix(2);
  if (v.size() >= 2 && v.front() == '"' && v.back() == '"') {
    v.remove_prefix(1);
    v.remove_suffix(1);
  }
  return std::string(v);
}

bool etag_matches(std::string_view if_none_match, uint64_t commit_ts) {
  if (if_none_match.empty() || commit_ts == 0) {
    return false;
  }
  const std::string target = std::to_string(commit_ts);
  size_t pos = 0;
  while (pos <= if_none_match.size()) {
    size_t comma = if_none_match.find(',', pos);
    std::string_view part = (comma == std::string_view::npos)
        ? if_none_match.substr(pos)
        : if_none_match.substr(pos, comma - pos);
    std::string cleaned = strip_etag_quotes(part);
    if (cleaned == "*" || cleaned == target) {
      return true;
    }
    if (comma == std::string_view::npos) break;
    pos = comma + 1;
  }
  return false;
}

// Extract optional table name from Iceberg CreateTableRequest JSON.
std::optional<std::string> extract_create_table_name(const std::string& json) {
  JSONParser jp;
  if (!jp.parse(json.c_str(), static_cast<int>(json.size()))) {
    return std::nullopt;
  }
  std::string name;
  if (!JSONDecoder::decode_json("name", name, &jp) || name.empty()) {
    return std::nullopt;
  }
  return name;
}

// Extract optional `assign-uuid` from CommitTableRequest JSON (for stage-create).
std::optional<std::string> extract_assign_uuid_from_commit(const std::string& json) {
  JSONParser jp;
  if (!jp.parse(json.c_str(), static_cast<int>(json.size()))) {
    return std::nullopt;
  }
  JSONObj* updates = jp.find_obj("updates");
  if (!updates || !updates->is_array()) {
    return std::nullopt;
  }
  auto iter = updates->find_first();
  for (; !iter.end(); ++iter) {
    JSONObj* u = *iter;
    std::string action;
    if (JSONDecoder::decode_json("action", action, u) && action == "assign-uuid") {
      std::string uuid;
      if (JSONDecoder::decode_json("uuid", uuid, u) && !uuid.empty()) {
        return uuid;
      }
    }
  }
  return std::nullopt;
}

// Parse an entity key `e/<encoded_ns>/<table_name>` into (ns_levels, table_name).
bool parse_entity_key(std::string_view key,
                      std::vector<std::string>& out_ns,
                      std::string& out_name) {
  if (!key.starts_with("e/")) {
    return false;
  }
  std::string_view rest = key.substr(2);
  size_t slash = rest.find('/');
  if (slash == std::string_view::npos || slash == 0 || slash + 1 >= rest.size()) {
    return false;
  }
  out_ns = decode_namespace_key_part(rest.substr(0, slash));
  out_name = std::string(rest.substr(slash + 1));
  return !out_ns.empty() && !out_name.empty();
}

} // anonymous namespace

CatalogService* CatalogService::instance() {
  return g_catalog_service.load(std::memory_order_acquire);
}

void CatalogService::set_instance(CatalogService* inst) {
  g_catalog_service.store(inst, std::memory_order_release);
}

CatalogService::CatalogService(CephContext* cct,
                               rgw::sal::Driver* driver,
                               librados::Rados* rados,
                               std::string pool_spec,
                               std::string region,
                               std::string stream_pool_spec)
    : cct_(cct),
      driver_(driver),
      rados_(rados),
      pool_spec_(std::move(pool_spec)),
      stream_pool_spec_(std::move(stream_pool_spec)),
      region_(region.empty() ? "us-east-1" : std::move(region)) {}

CatalogService::~CatalogService() {
  shutdown();
}

bool CatalogService::is_meta_master() const {
  return !driver_ || driver_->is_meta_master();
}

void CatalogService::init_perf_counters() {
  if (!cct_ || perf_) {
    return;
  }
  PerfCountersBuilder plb(cct_, "rgw_iceberg", l_rgw_iceberg_first, l_rgw_iceberg_last);
  plb.add_u64_counter(l_rgw_iceberg_commits, "commits", "Successful Iceberg catalog commits");
  plb.add_u64_counter(l_rgw_iceberg_conflicts, "conflicts", "Iceberg catalog commit conflicts");
  plb.add_u64_counter(l_rgw_iceberg_retries, "retries", "Server-side Percolator SI retries");
  plb.add_u64_counter(l_rgw_iceberg_unknown_resolved, "unknown_resolved",
                      "Ambiguous commits resolved authoritatively via resolve_txn_status");
  plb.add_u64_counter(l_rgw_iceberg_unknown_unresolved, "unknown_unresolved",
                      "Ambiguous commits that remained unresolved (CommitStateUnknownException)");
  plb.add_u64_counter(l_rgw_iceberg_locks_resolved, "locks_resolved",
                      "Percolator locks resolved during catalog operations");
  plb.add_u64_counter(l_rgw_iceberg_gc_versions_removed, "gc_versions_removed",
                      "Obsolete MVCC write/data versions removed by catalog GC");
  plb.add_u64_counter(l_rgw_iceberg_slowdowns, "slowdowns",
                      "Requests rejected with 503 SlowDown due to concurrency limit");
  perf_ = plb.create_perf_counters();
  cct_->get_perfcounters_collection()->add(perf_);
}

void CatalogService::destroy_perf_counters() {
  if (cct_ && perf_) {
    cct_->get_perfcounters_collection()->remove(perf_);
    delete perf_;
    perf_ = nullptr;
  }
}

int CatalogService::init() {
  if (initialized_.load(std::memory_order_acquire)) {
    return 0;
  }
  if (!cct_ || !rados_) {
    return -EINVAL;
  }

  // Spec: refuse configuration where rgw_iceberg_history_retention is shorter
  // than rgw_stream_log_retention (change feed requires both v/ history and segments).
  const uint64_t hist_ret = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_iceberg_history_retention").count());
  const uint64_t log_ret = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_log_retention").count());
  if (hist_ret < log_ret) {
    ldout(cct_, 0) << "iceberg: invalid configuration: rgw_iceberg_history_retention ("
                   << hist_ret << "s) must be >= rgw_stream_log_retention ("
                   << log_ret << "s)" << dendl;
    return -EINVAL;
  }

  init_perf_counters();

  max_concurrent_ = std::max<uint32_t>(
      1, static_cast<uint32_t>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_max_concurrent")));
  const size_t pool_threads = std::clamp<size_t>(max_concurrent_, 4, 32);
  worker_pool_ = std::make_unique<boost::asio::thread_pool>(pool_threads);

  const size_t cache_bytes = static_cast<size_t>(
      cct_->_conf.get_val<uint64_t>("rgw_iceberg_metadata_cache_size"));
  obj_store_ = std::make_unique<ManagedObjectStore>(driver_, cache_bytes);

  const std::string tso_domain = cct_->_conf.get_val<std::string>("rgw_iceberg_tso_domain");
  const bool embedded_tso = cct_->_conf.get_val<bool>("rgw_iceberg_embedded_tso");

  if (embedded_tso) {
    rados::tso::ServerConfig scfg;
    scfg.domain = tso_domain;
    scfg.bind_addr = "127.0.0.1:0";
    scfg.member_id = "rgw-iceberg-" + generate_uuid_v4().substr(0, 8);
    embedded_tso_ = std::make_unique<rados::tso::Server>(rados_, scfg);
    int r = embedded_tso_->start();
    if (r < 0) {
      ldout(cct_, 1) << "iceberg: failed to start embedded TSO server: "
                     << cpp_strerror(-r) << dendl;
      embedded_tso_.reset();
      return r;
    }
    ldout(cct_, 5) << "iceberg: started embedded TSO server on "
                   << embedded_tso_->advertise_addr()
                   << " domain=" << tso_domain << dendl;
  }

  rados::tso::ClientConfig tcfg;
  tcfg.domain = tso_domain;
  tcfg.local_server = embedded_tso_.get();
  tso_client_ = std::make_unique<rados::tso::Client>(rados_, tcfg);

  rados::percolator::ClientConfig pcfg;
  pcfg.tso_domain = tso_domain;
  pcfg.default_ttl_ms = cct_->_conf.get_val<uint64_t>("rgw_iceberg_lock_ttl_ms");
  percolator_ = std::make_unique<rados::percolator::Client>(
      rados_, tso_client_.get(), pcfg);

  // Ensure backing RADOS pool exists (best effort; ignores if pool already exists).
  {
    std::string pool_name = pool_spec_;
    if (auto pos = pool_name.find(':'); pos != std::string::npos) {
      pool_name = pool_name.substr(0, pos);
    }
    librados::IoCtx test_ctx;
    if (rados_->ioctx_create(pool_name.c_str(), test_ctx) == -ENOENT) {
      int pr = rados_->pool_create(pool_name.c_str());
      if (pr < 0 && pr != -EEXIST) {
        ldout(cct_, 2) << "iceberg: warning: pool '" << pool_name
                       << "' does not exist and could not be created: "
                       << cpp_strerror(-pr) << dendl;
      }
    }
  }

  const uint64_t gc_interval = cct_->_conf.get_val<uint64_t>("rgw_iceberg_gc_interval");
  const uint64_t gc_retention = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_iceberg_history_retention").count());
  if (gc_interval > 0) {
    gc_worker_ = std::make_unique<CatalogGcWorker>(
        cct_, rados_, percolator_.get(), pool_spec_, gc_interval, gc_retention,
        [this](uint64_t removed, uint64_t /*objects*/) {
          if (perf_ && removed > 0) {
            perf_->inc(l_rgw_iceberg_gc_versions_removed, removed);
          }
        });
    gc_worker_->start();
  }

  initialized_.store(true, std::memory_order_release);
  ldout(cct_, 5) << "iceberg: CatalogService initialized pool=" << pool_spec_
                 << " region=" << region_
                 << " max_concurrent=" << max_concurrent_ << dendl;
  return 0;
}

void CatalogService::shutdown() {
  if (!initialized_.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  if (gc_worker_) {
    gc_worker_->stop();
    gc_worker_.reset();
  }
  if (worker_pool_) {
    worker_pool_->stop();
    worker_pool_->join();
    worker_pool_.reset();
  }
  percolator_.reset();
  tso_client_.reset();
  if (embedded_tso_) {
    embedded_tso_->stop();
    embedded_tso_.reset();
  }
  obj_store_.reset();
  destroy_perf_counters();
}

int CatalogService::run_gc_once(uint64_t* out_removed) {
  if (!gc_worker_) {
    return 0;
  }
  return gc_worker_->run_once(out_removed);
}

template <typename Fn>
CatalogError CatalogService::offload(optional_yield y, Fn&& fn) {
  if (!initialized_.load(std::memory_order_acquire)) {
    return CatalogError::unavailable("Iceberg catalog service is not initialized");
  }
  InflightGuard guard(inflight_, max_concurrent_);
  if (!guard.active) {
    if (perf_) perf_->inc(l_rgw_iceberg_slowdowns);
    return CatalogError::slow_down("Iceberg catalog concurrency limit exceeded");
  }
  if (!y) {
    return fn();
  }

  boost::asio::yield_context yield = y.get_yield_context();
  return boost::asio::async_initiate<boost::asio::yield_context, void(CatalogError)>(
      [this, fn = std::forward<Fn>(fn)](auto handler) mutable {
        auto exec = boost::asio::get_associated_executor(handler);
        boost::asio::post(
            *worker_pool_,
            [fn = std::move(fn), handler = std::move(handler), exec]() mutable {
              CatalogError res = fn();
              boost::asio::post(
                  exec,
                  [handler = std::move(handler), res = std::move(res)]() mutable {
                    handler(std::move(res));
                  });
            });
      },
      yield);
}

CatalogError CatalogService::validate_page_token_ts(uint64_t read_ts) {
  if (read_ts == 0) {
    return CatalogError::bad_request("Invalid page token: zero snapshot timestamp");
  }
  if (gc_worker_) {
    const uint64_t safe_pt = gc_worker_->safe_point_ts();
    if (safe_pt > 0 && read_ts <= safe_pt) {
      return CatalogError::bad_request(
          "Page token has expired past catalog MVCC GC safe point; restart listing");
    }
  }
  return CatalogError::success();
}

int CatalogService::has_any_live_key(rados::percolator::Txn& txn,
                                     const std::string& oid,
                                     const std::string& prefix,
                                     bool& out_has_any) {
  out_has_any = false;
  rados::percolator::ScanOptions opts;
  opts.max_items = 64;
  while (true) {
    std::map<std::string, ceph::bufferlist> items;
    rados::percolator::ScanResult sr;
    int r = txn.scan_page(pool_spec_, oid, prefix, items, opts, &sr);
    if (r == -ENOENT) {
      return 0;
    }
    if (r < 0) {
      return r;
    }
    if (!items.empty()) {
      out_has_any = true;
      return 0;
    }
    if (!sr.truncated || sr.next_start_after.empty() ||
        sr.next_start_after == opts.start_after) {
      return 0;
    }
    opts.start_after = std::move(sr.next_start_after);
  }
}

CatalogError CatalogService::resolve_table_bucket_unauth(
    const CallerContext& caller,
    const std::string& arn_or_name,
    TableBucketRecord& out_rec) {
  std::string target_account;
  std::string bucket_name;
  if (arn_or_name.starts_with("arn:")) {
    auto parsed = parse_s3tables_arn(arn_or_name);
    if (!parsed || parsed->table_uuid.has_value()) {
      return CatalogError::bad_request(
          fmt::format("Invalid table bucket ARN '{}'", arn_or_name));
    }
    target_account = parsed->account_id;
    bucket_name = parsed->bucket_name;
  } else {
    std::string verr;
    if (!validate_table_bucket_name(arn_or_name, &verr)) {
      return CatalogError::bad_request(verr);
    }
    target_account = caller.account_id;
    bucket_name = arn_or_name;
  }

  ceph::bufferlist val;
  bool found = false;
  int r = percolator_->snapshot_get(
      pool_spec_, table_bucket_dir_oid(target_account),
      table_bucket_key(bucket_name), val, found);
  if (r < 0) {
    return CatalogError::internal(
        fmt::format("Failed to look up table bucket '{}': {}", bucket_name, cpp_strerror(-r)));
  }
  if (!found) {
    return CatalogError::not_found(
        "NoSuchTableBucketException",
        fmt::format("Table bucket '{}' does not exist", arn_or_name));
  }
  if (!deserialize_record(val.to_str(), out_rec)) {
    return CatalogError::internal("Corrupt table bucket metadata record");
  }
  return CatalogError::success();
}

// ============================================================================
// Table Bucket Operations
// ============================================================================

CatalogError CatalogService::create_table_bucket(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& name,
    optional_yield y,
    TableBucketRecord& out_rec) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_table_bucket_name(name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  const std::string tb_arn = make_table_bucket_arn("aws", region_, caller.account_id, name);
  {
    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesCreateTableBucket;
    areq.resource_arn = tb_arn;
    areq.resource_owner_account_id = caller.account_id;
    areq.resource_owner = caller.owner;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:CreateTableBucket");
    }
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord rec;
    rec.table_bucket_uuid = generate_uuid_v4();
    rec.name = name;
    rec.account_id = caller.account_id;
    rec.tenant = caller.tenant;
    rec.owner = caller.owner;
    rec.backing_bucket_name = std::string(BACKING_BUCKET_PREFIX) + rec.table_bucket_uuid;
    rec.arn = tb_arn;
    rec.created_at_ms = now_epoch_ms();
    rec.updated_at_ms = rec.created_at_ms;

    // Provision managed backing bucket first (cleanup if Percolator commit fails).
    int br = obj_store_->ensure_backing_bucket(
        dpp, rec.tenant, rec.backing_bucket_name,
        rec.owner, caller.owner_display_name, rec.arn, null_yield);
    if (br < 0) {
      return CatalogError::internal(
          fmt::format("Failed to provision backing bucket: {}", cpp_strerror(-br)));
    }

    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          return txn.put_str(
              pool_spec_, table_bucket_dir_oid(caller.account_id),
              table_bucket_key(name), serialize_record(rec),
              rados::percolator::AssertMode::NOT_EXISTS);
        },
        4, {}, &stats);

    if (r == 0) {
      if (perf_) perf_->inc(l_rgw_iceberg_commits);
      out_rec = std::move(rec);
      return CatalogError::success(200);
    }

    // Cleanup orphaned backing bucket when definitely aborted.
    if (stats.outcome != rados::percolator::TxnOutcome::UNKNOWN) {
      (void)obj_store_->delete_backing_bucket(dpp, rec.tenant, rec.backing_bucket_name, null_yield);
    }
    if (r == -EEXIST) {
      return CatalogError::conflict(
          "AlreadyExistsException",
          fmt::format("Table bucket '{}' already exists", name));
    }
    return CatalogError::internal(
        fmt::format("Failed to create table bucket '{}': {}", name, cpp_strerror(-r)));
  });
}

CatalogError CatalogService::get_table_bucket(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& arn_or_name,
    optional_yield y,
    TableBucketRecord& out_rec) {
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord rec;
    auto err = resolve_table_bucket_unauth(caller, arn_or_name, rec);
    if (!err.ok()) {
      return err;
    }
    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTableBucket;
    areq.resource_arn = rec.arn;
    areq.resource_owner_account_id = rec.account_id;
    areq.resource_owner = rec.owner;
    areq.table_bucket_policy_json = rec.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTableBucket");
    }
    out_rec = std::move(rec);
    return CatalogError::success();
  });
}

CatalogError CatalogService::list_table_buckets(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& prefix,
    const std::string& page_token,
    uint32_t max_buckets,
    optional_yield y,
    std::vector<TableBucketRecord>& out_buckets,
    std::string& out_next_token) {
  const std::string wildcard_arn =
      make_table_bucket_arn("aws", region_, caller.account_id, "*");
  {
    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesListTableBuckets;
    areq.resource_arn = wildcard_arn;
    areq.resource_owner_account_id = caller.account_id;
    areq.resource_owner = caller.owner;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:ListTableBuckets");
    }
  }

  return offload(y, [&]() -> CatalogError {
    uint64_t read_ts = 0;
    std::string start_after;
    if (!page_token.empty()) {
      auto tok = decode_page_token(page_token);
      if (!tok) {
        return CatalogError::bad_request("Malformed continuationToken / pageToken");
      }
      auto verr = validate_page_token_ts(tok->read_ts);
      if (!verr.ok()) return verr;
      read_ts = tok->read_ts;
      start_after = std::move(tok->last_key);
    }

    std::unique_ptr<rados::percolator::Txn> txn;
    int r = percolator_->begin_read_only(txn, read_ts);
    if (r < 0) {
      return CatalogError::internal(fmt::format("TSO error: {}", cpp_strerror(-r)));
    }
    read_ts = txn->start_ts();

    const uint32_t limit = std::clamp<uint32_t>(max_buckets == 0 ? 100 : max_buckets, 1, 1000);
    const std::string scan_prefix = "tb/" + prefix;
    rados::percolator::ScanOptions opts;
    opts.start_after = start_after;
    opts.max_items = limit;

    std::map<std::string, ceph::bufferlist> items;
    rados::percolator::ScanResult sr;
    r = txn->scan_page(pool_spec_, table_bucket_dir_oid(caller.account_id),
                       scan_prefix, items, opts, &sr);
    if (r == -ENOENT) {
      out_buckets.clear();
      out_next_token.clear();
      return CatalogError::success();
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Scan failed: {}", cpp_strerror(-r)));
    }

    out_buckets.clear();
    for (const auto& [k, v] : items) {
      TableBucketRecord rec;
      if (deserialize_record(v.to_str(), rec)) {
        out_buckets.push_back(std::move(rec));
      }
    }
    if (sr.truncated && !sr.next_start_after.empty()) {
      out_next_token = encode_page_token(PageToken{read_ts, sr.next_start_after});
    } else {
      out_next_token.clear();
    }
    return CatalogError::success();
  });
}

CatalogError CatalogService::delete_table_bucket(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& arn_or_name,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, arn_or_name, tb);
    if (!err.ok()) {
      return err;
    }
    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesDeleteTableBucket;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:DeleteTableBucket");
    }

    bool not_empty = false;
    bool not_found = false;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          not_empty = false;
          not_found = false;
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, table_bucket_dir_oid(tb.account_id),
                           table_bucket_key(tb.name), val, found);
          if (gr < 0) return gr;
          if (!found) {
            not_found = true;
            return -ENOENT;
          }
          bool has_ns = false;
          int hr = has_any_live_key(txn, table_bucket_catalog_oid(tb.table_bucket_uuid),
                                    "n/", has_ns);
          if (hr < 0) return hr;
          if (has_ns) {
            not_empty = true;
            return -ENOTEMPTY;
          }
          return txn.del(pool_spec_, table_bucket_dir_oid(tb.account_id),
                         table_bucket_key(tb.name),
                         rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (not_found || r == -ENOENT) {
      return CatalogError::not_found(
          "NoSuchTableBucketException",
          fmt::format("Table bucket '{}' does not exist", tb.name));
    }
    if (not_empty || r == -ENOTEMPTY) {
      return CatalogError::conflict(
          "TableBucketNotEmptyException",
          fmt::format("Table bucket '{}' is not empty", tb.name));
    }
    if (r < 0) {
      return CatalogError::internal(
          fmt::format("Failed to delete table bucket: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);

    // Best-effort cleanup of managed backing bucket.
    (void)obj_store_->delete_backing_bucket(dpp, tb.tenant, tb.backing_bucket_name, null_yield);
    return CatalogError::success(204);
  });
}

CatalogError CatalogService::get_table_bucket_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& arn_or_name,
    optional_yield y,
    std::string& out_policy_json) {
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, arn_or_name, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTableBucketPolicy");
    }
    if (tb.policy_json.empty()) {
      return CatalogError::not_found(
          "NotFoundException",
          fmt::format("Table bucket '{}' does not have a resource policy", tb.name));
    }
    out_policy_json = tb.policy_json;
    return CatalogError::success();
  });
}

CatalogError CatalogService::put_table_bucket_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& arn_or_name,
    const std::string& policy_json,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, arn_or_name, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesPutTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:PutTableBucketPolicy");
    }

    std::string perr;
    if (!validate_resource_policy_json(cct_, tb.account_id, policy_json, &perr)) {
      return CatalogError::bad_request(fmt::format("Invalid resource policy: {}", perr));
    }

    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, table_bucket_dir_oid(tb.account_id),
                           table_bucket_key(tb.name), val, found);
          if (gr < 0) return gr;
          if (!found) return -ENOENT;
          TableBucketRecord cur;
          if (!deserialize_record(val.to_str(), cur)) return -EIO;
          cur.policy_json = policy_json;
          cur.updated_at_ms = now_epoch_ms();
          return txn.put_str(pool_spec_, table_bucket_dir_oid(tb.account_id),
                             table_bucket_key(tb.name), serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (r == -ENOENT) {
      return CatalogError::not_found("NoSuchTableBucketException", "Table bucket not found");
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Failed to update policy: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::delete_table_bucket_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& arn_or_name,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, arn_or_name, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesDeleteTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:DeleteTableBucketPolicy");
    }

    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, table_bucket_dir_oid(tb.account_id),
                           table_bucket_key(tb.name), val, found);
          if (gr < 0) return gr;
          if (!found) return -ENOENT;
          TableBucketRecord cur;
          if (!deserialize_record(val.to_str(), cur)) return -EIO;
          cur.policy_json.clear();
          cur.updated_at_ms = now_epoch_ms();
          return txn.put_str(pool_spec_, table_bucket_dir_oid(tb.account_id),
                             table_bucket_key(tb.name), serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (r == -ENOENT) {
      return CatalogError::not_found("NoSuchTableBucketException", "Table bucket not found");
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Failed to delete policy: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(204);
  });
}

// ============================================================================
// Namespace Operations
// ============================================================================

CatalogError CatalogService::create_namespace(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& levels,
    const std::map<std::string, std::string>& properties,
    optional_yield y,
    NamespaceRecord& out_rec,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesCreateNamespace;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:CreateNamespace");
    }

    NamespaceRecord rec;
    rec.levels = levels;
    rec.namespace_id = generate_uuid_v4();
    rec.properties = properties;
    rec.owner_account_id = tb.account_id;
    rec.created_at_ms = now_epoch_ms();
    rec.updated_at_ms = rec.created_at_ms;
    rec.table_bucket_uuid = tb.table_bucket_uuid;

    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          // Verify & lock Table Bucket record to prevent concurrent DeleteTableBucket write skew.
          ceph::bufferlist tb_val;
          bool tb_found = false;
          int gr = txn.get(pool_spec_, table_bucket_dir_oid(tb.account_id),
                           table_bucket_key(tb.name), tb_val, tb_found);
          if (gr < 0) return gr;
          if (!tb_found) return -ENOENT;
          int lr = txn.lock_key(pool_spec_, table_bucket_dir_oid(tb.account_id),
                                table_bucket_key(tb.name));
          if (lr < 0) return lr;

          return txn.put_str(pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
                             namespace_key(levels), serialize_record(rec),
                             rados::percolator::AssertMode::NOT_EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (perf_ && stats.locks_resolved > 0) {
      perf_->inc(l_rgw_iceberg_locks_resolved, stats.locks_resolved);
    }
    if (r == -ENOENT) {
      return CatalogError::not_found("NoSuchTableBucketException", "Table bucket does not exist");
    }
    if (r == -EEXIST) {
      return CatalogError::conflict(
          "AlreadyExistsException",
          fmt::format("Namespace '{}' already exists", ns_cond));
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Failed to create namespace: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) audit->commit_ts = stats.commit_ts;
    out_rec = std::move(rec);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::get_namespace(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& levels,
    optional_yield y,
    NamespaceRecord& out_rec,
    AuditInfo* audit) {
  std::string verr;
  if (!validate_namespace_levels(levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetNamespace;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetNamespace");
    }

    ceph::bufferlist val;
    bool found = false;
    int r = percolator_->snapshot_get(
        pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
        namespace_key(levels), val, found);
    if (r < 0) {
      return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    }
    if (!found) {
      return CatalogError::not_found(
          "NoSuchNamespaceException",
          fmt::format("Namespace '{}' does not exist", ns_cond));
    }
    if (!deserialize_record(val.to_str(), out_rec)) {
      return CatalogError::internal("Corrupt namespace record");
    }
    if (out_rec.table_bucket_uuid.empty()) {
      out_rec.table_bucket_uuid = tb.table_bucket_uuid;
    }
    return CatalogError::success();
  });
}

CatalogError CatalogService::list_namespaces(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& parent_levels,
    const std::string& prefix,
    const std::string& page_token,
    uint32_t page_size,
    optional_yield y,
    std::vector<NamespaceRecord>& out_namespaces,
    std::string& out_next_token,
    AuditInfo* audit) {
  if (!parent_levels.empty()) {
    std::string verr;
    if (!validate_namespace_levels(parent_levels, &verr)) {
      return CatalogError::bad_request(verr);
    }
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    if (audit) {
      audit->table_bucket = tb.name;
      if (!parent_levels.empty()) audit->ns = format_condition_namespace(parent_levels);
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesListNamespaces;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    if (!parent_levels.empty()) {
      areq.ns_name = format_condition_namespace(parent_levels);
    }
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:ListNamespaces");
    }

    uint64_t read_ts = 0;
    std::string start_after;
    if (!page_token.empty()) {
      auto tok = decode_page_token(page_token);
      if (!tok) return CatalogError::bad_request("Malformed pageToken");
      auto verr = validate_page_token_ts(tok->read_ts);
      if (!verr.ok()) return verr;
      read_ts = tok->read_ts;
      start_after = std::move(tok->last_key);
    }

    std::unique_ptr<rados::percolator::Txn> txn;
    int r = percolator_->begin_read_only(txn, read_ts);
    if (r < 0) {
      return CatalogError::internal(fmt::format("TSO error: {}", cpp_strerror(-r)));
    }
    read_ts = txn->start_ts();

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    // If parent is specified, verify parent namespace exists (Iceberg REST spec).
    if (!parent_levels.empty()) {
      ceph::bufferlist pval;
      bool pfound = false;
      int pr = txn->get(pool_spec_, oid, namespace_key(parent_levels), pval, pfound);
      if (pr < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-pr)));
      if (!pfound) {
        return CatalogError::not_found(
            "NoSuchNamespaceException",
            fmt::format("Parent namespace '{}' does not exist",
                        format_condition_namespace(parent_levels)));
      }
    }

    const uint32_t limit = std::clamp<uint32_t>(page_size == 0 ? 100 : page_size, 1, 1000);
    std::string scan_prefix = parent_levels.empty()
        ? ("n/" + prefix)
        : (fmt::format("n/{}{}{}", encode_namespace_key_part(parent_levels), NS_SEP, prefix));
    const size_t want_depth = parent_levels.size() + 1;

    out_namespaces.clear();
    out_next_token.clear();
    rados::percolator::ScanOptions opts;
    opts.start_after = start_after;
    opts.max_items = limit;

    while (out_namespaces.size() < limit) {
      std::map<std::string, ceph::bufferlist> items;
      rados::percolator::ScanResult sr;
      r = txn->scan_page(pool_spec_, oid, scan_prefix, items, opts, &sr);
      if (r == -ENOENT) {
        break;
      }
      if (r < 0) {
        return CatalogError::internal(fmt::format("Scan failed: {}", cpp_strerror(-r)));
      }
      std::string last_emitted_key;
      bool hit_limit = false;
      for (const auto& [k, v] : items) {
        NamespaceRecord rec;
        if (!deserialize_record(v.to_str(), rec)) continue;
        // Iceberg REST lists direct children (depth == parent + 1); S3 Tables is 1-level.
        if (rec.levels.size() != want_depth) continue;
        if (rec.table_bucket_uuid.empty()) {
          rec.table_bucket_uuid = tb.table_bucket_uuid;
        }
        out_namespaces.push_back(std::move(rec));
        last_emitted_key = k;
        if (out_namespaces.size() >= limit) {
          hit_limit = true;
          break;
        }
      }
      if (hit_limit) {
        // More entries may follow either in `items` or subsequent pages.
        if (sr.truncated || (!items.empty() && last_emitted_key != items.rbegin()->first)) {
          out_next_token = encode_page_token(PageToken{read_ts, last_emitted_key});
        }
        break;
      }
      if (!sr.truncated || sr.next_start_after.empty() ||
          sr.next_start_after == opts.start_after) {
        break;
      }
      opts.start_after = std::move(sr.next_start_after);
    }

    return CatalogError::success();
  });
}

CatalogError CatalogService::update_namespace_properties(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& levels,
    const std::vector<std::string>& removals,
    const std::map<std::string, std::string>& updates,
    optional_yield y,
    NamespacePropertiesUpdateResult& out_res,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  // Check overlapping keys between removals and updates (Iceberg REST 422/400).
  for (const auto& rk : removals) {
    if (updates.count(rk)) {
      return CatalogError::bad_request(
          fmt::format("Property '{}' cannot be in both removals and updates", rk));
    }
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesCreateNamespace;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to update namespace properties");
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string nkey = namespace_key(levels);
    NamespacePropertiesUpdateResult res;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          res = {};
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, nkey, val, found);
          if (gr < 0) return gr;
          if (!found) return -ENOENT;
          NamespaceRecord cur;
          if (!deserialize_record(val.to_str(), cur)) return -EIO;

          for (const auto& rk : removals) {
            if (cur.properties.erase(rk) > 0) {
              res.removed.push_back(rk);
            } else {
              res.missing.push_back(rk);
            }
          }
          for (const auto& [uk, uv] : updates) {
            cur.properties[uk] = uv;
            res.updated.push_back(uk);
          }
          cur.updated_at_ms = now_epoch_ms();
          return txn.put_str(pool_spec_, oid, nkey, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (r == -ENOENT) {
      return CatalogError::not_found(
          "NoSuchNamespaceException",
          fmt::format("Namespace '{}' does not exist", ns_cond));
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Failed to update namespace: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) audit->commit_ts = stats.commit_ts;
    out_res = std::move(res);
    return CatalogError::success();
  });
}

CatalogError CatalogService::delete_namespace(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& levels,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesDeleteNamespace;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:DeleteNamespace");
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string nkey = namespace_key(levels);
    const std::string child_ns_prefix = fmt::format("n/{}{}", encode_namespace_key_part(levels), NS_SEP);
    const std::string child_ent_prefix = entity_prefix_for_namespace(levels);

    bool not_empty = false;
    bool not_found = false;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          not_empty = false;
          not_found = false;
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, nkey, val, found);
          if (gr < 0) return gr;
          if (!found) {
            not_found = true;
            return -ENOENT;
          }
          bool has_entities = false;
          int hr = has_any_live_key(txn, oid, child_ent_prefix, has_entities);
          if (hr < 0) return hr;
          if (has_entities) {
            not_empty = true;
            return -ENOTEMPTY;
          }
          bool has_children = false;
          hr = has_any_live_key(txn, oid, child_ns_prefix, has_children);
          if (hr < 0) return hr;
          if (has_children) {
            not_empty = true;
            return -ENOTEMPTY;
          }
          return txn.del(pool_spec_, oid, nkey, rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (not_found || r == -ENOENT) {
      return CatalogError::not_found(
          "NoSuchNamespaceException",
          fmt::format("Namespace '{}' does not exist", ns_cond));
    }
    if (not_empty || r == -ENOTEMPTY) {
      return CatalogError::conflict(
          "NamespaceNotEmptyException",
          fmt::format("Namespace '{}' is not empty", ns_cond));
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("Failed to drop namespace: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) audit->commit_ts = stats.commit_ts;
    return CatalogError::success(204);
  });
}

// ============================================================================
// Table Operations
// ============================================================================

CatalogError CatalogService::create_table_iceberg(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& create_req_json,
    bool stage_create,
    bool want_vended_creds,
    optional_yield y,
    LoadTableResult& out_res,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  auto maybe_name = extract_create_table_name(create_req_json);
  if (!maybe_name) {
    return CatalogError::bad_request("CreateTableRequest JSON missing 'name'");
  }
  const std::string table_name = *maybe_name;
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    const std::string wildcard_tbl_arn =
        make_table_arn("aws", region_, tb.account_id, tb.name, "*");

    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesCreateTable;
    areq.resource_arn = wildcard_tbl_arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = table_name;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:CreateTable");
    }

    const std::string table_uuid = generate_uuid_v4();
    const std::string managed_location =
        fmt::format("s3://{}/{}", tb.backing_bucket_name, table_uuid);
    const int32_t default_fmt = static_cast<int32_t>(
        cct_->_conf.get_val<uint64_t>("rgw_iceberg_default_format_version"));

    ScopedMetaResult mres;
    int32_t rc = rgw_iceberg_create_table_metadata(
        create_req_json.c_str(), managed_location.c_str(),
        table_uuid.c_str(), default_fmt, &mres.res);
    if (rc != RGW_ICEBERG_OK) {
      return rust_err_to_catalog(rc, mres.res.error_type, mres.res.error_message);
    }

    const std::string meta_json = mres.res.metadata_json ? mres.res.metadata_json : "";
    const std::string meta_fname = mres.res.next_metadata_filename ? mres.res.next_metadata_filename : "";
    const std::string meta_key = fmt::format("{}/metadata/{}", table_uuid, meta_fname);
    const std::string meta_location = fmt::format("{}/metadata/{}", managed_location, meta_fname);

    EntityRecord ent;
    ent.kind = EntityKind::TABLE;
    ent.table_uuid = table_uuid;
    ent.table_arn = make_table_arn("aws", region_, tb.account_id, tb.name, table_uuid);
    ent.warehouse_location = managed_location;
    ent.metadata_location = meta_location;
    ent.version_token = generate_version_token();
    ent.format = "ICEBERG";
    ent.format_version = mres.res.format_version;
    ent.created_at_ms = now_epoch_ms();
    ent.updated_at_ms = ent.created_at_ms;
    ent.commit_seq = 1;

    if (audit) audit->table_uuid = table_uuid;

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string nkey = namespace_key(ns_levels);
    const std::string ekey = entity_key(ns_levels, table_name);
    const std::string ukey = uuid_index_key(table_uuid);

    if (stage_create) {
      // Verify namespace exists and table doesn't already exist; do NOT commit catalog entry.
      std::unique_ptr<rados::percolator::Txn> txn;
      int r = percolator_->begin_read_only(txn);
      if (r < 0) return CatalogError::internal(fmt::format("TSO error: {}", cpp_strerror(-r)));
      ceph::bufferlist val;
      bool found = false;
      r = txn->get(pool_spec_, oid, nkey, val, found);
      if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
      if (!found) {
        return CatalogError::not_found(
            "NoSuchNamespaceException",
            fmt::format("Namespace '{}' does not exist", ns_cond));
      }
      r = txn->get(pool_spec_, oid, ekey, val, found);
      if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
      if (found) {
        return CatalogError::conflict(
            "AlreadyExistsException",
            fmt::format("Table '{}.{}' already exists", ns_cond, table_name));
      }

      out_res.metadata_location.clear(); // stage-create returns no metadata-location per Iceberg REST spec
      out_res.metadata_json = meta_json;
      out_res.commit_ts = 0;
      out_res.entity = ent;
      out_res.table_bucket = tb;
      if (want_vended_creds) {
        VendedCredentials vc;
        uint64_t ttl = cct_->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
        if (mint_table_credentials(dpp, cct_, caller, tb, ns_levels, table_name, ent, ttl, vc) == 0) {
          out_res.vended_credentials = std::move(vc);
        }
      }
      return CatalogError::success(200);
    }

    // Write initial metadata JSON exclusively before Percolator commit.
    int wr = obj_store_->write_metadata_json_exclusive(
        dpp, tb.tenant, tb.backing_bucket_name, meta_key, meta_json, null_yield);
    if (wr < 0) {
      return CatalogError::internal(
          fmt::format("Failed to write initial table metadata: {}", cpp_strerror(-wr)));
    }

    EntityUuidIndex uidx;
    uidx.kind = EntityKind::TABLE;
    uidx.ns_levels = ns_levels;
    uidx.name = table_name;
    uidx.table_bucket_uuid = tb.table_bucket_uuid;

    bool ns_missing = false;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          ns_missing = false;
          ceph::bufferlist nval;
          bool nfound = false;
          int gr = txn.get(pool_spec_, oid, nkey, nval, nfound);
          if (gr < 0) return gr;
          if (!nfound) {
            ns_missing = true;
            return -ENOENT;
          }
          NamespaceRecord ns_rec;
          if (deserialize_record(nval.to_str(), ns_rec)) {
            ent.namespace_id = ns_rec.namespace_id;
          }
          ent.table_bucket_uuid = tb.table_bucket_uuid;
          // Lock namespace key to prevent racing DeleteNamespace write skew.
          int lr = txn.lock_key(pool_spec_, oid, nkey);
          if (lr < 0) return lr;

          int pr = txn.put_str(pool_spec_, oid, ekey, serialize_record(ent),
                               rados::percolator::AssertMode::NOT_EXISTS);
          if (pr < 0) return pr;
          return txn.put_str(pool_spec_, oid, ukey, serialize_record(uidx),
                             rados::percolator::AssertMode::NOT_EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (perf_ && stats.locks_resolved > 0) {
      perf_->inc(l_rgw_iceberg_locks_resolved, stats.locks_resolved);
    }

    // Resolve ambiguous UNKNOWN commit authoritatively before deciding orphan cleanup!
    if (r < 0 && stats.outcome == rados::percolator::TxnOutcome::UNKNOWN &&
        !stats.primary_oid.empty() && !stats.primary_key.empty()) {
      rados::percolator::TxnOutcome resolved = rados::percolator::TxnOutcome::UNKNOWN;
      uint64_t resolved_cts = 0;
      if (percolator_->resolve_txn_status(stats.primary_pool, stats.primary_oid,
                                          stats.primary_key, stats.start_ts,
                                          resolved, &resolved_cts) == 0) {
        if (resolved == rados::percolator::TxnOutcome::COMMITTED) {
          if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
          stats.outcome = rados::percolator::TxnOutcome::COMMITTED;
          stats.commit_ts = resolved_cts;
          r = 0;
        } else if (resolved == rados::percolator::TxnOutcome::ABORTED) {
          if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
          stats.outcome = rados::percolator::TxnOutcome::ABORTED;
        }
      }
    }

    if (r < 0) {
      if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
        if (perf_) perf_->inc(l_rgw_iceberg_unknown_unresolved);
        return CatalogError::commit_unknown(
            "Table creation commit state is unknown; inspect table before retrying");
      }
      // Safe to delete orphaned metadata JSON because txn definitely aborted.
      (void)obj_store_->delete_metadata_file(dpp, tb.tenant, tb.backing_bucket_name, meta_key, null_yield);
      if (ns_missing || r == -ENOENT) {
        return CatalogError::not_found(
            "NoSuchNamespaceException",
            fmt::format("Namespace '{}' does not exist", ns_cond));
      }
      if (r == -EEXIST) {
        return CatalogError::conflict(
            "AlreadyExistsException",
            fmt::format("Table '{}.{}' already exists", ns_cond, table_name));
      }
      return CatalogError::internal(fmt::format("Failed to create table: {}", cpp_strerror(-r)));
    }

    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) audit->commit_ts = stats.commit_ts;

    out_res.metadata_location = meta_location;
    out_res.metadata_json = meta_json;
    out_res.commit_ts = stats.commit_ts;
    out_res.entity = std::move(ent);
    out_res.table_bucket = tb;
    if (want_vended_creds) {
      VendedCredentials vc;
      uint64_t ttl = cct_->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
      if (mint_table_credentials(dpp, cct_, caller, tb, ns_levels, table_name,
                                 out_res.entity, ttl, vc) == 0) {
        out_res.vended_credentials = std::move(vc);
      }
    }
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::create_table_s3tables(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& format,
    const std::string& s3tables_metadata_json,
    optional_yield y,
    EntityRecord& out_rec,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!format.empty() && format != "ICEBERG") {
    return CatalogError::bad_request(
        fmt::format("Unsupported table format '{}'; only ICEBERG is supported", format));
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    const std::string wildcard_tbl_arn =
        make_table_arn("aws", region_, tb.account_id, tb.name, "*");

    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesCreateTable;
    areq.resource_arn = wildcard_tbl_arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = table_name;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:CreateTable");
    }

    const std::string table_uuid = generate_uuid_v4();
    const std::string managed_location =
        fmt::format("s3://{}/{}", tb.backing_bucket_name, table_uuid);

    ScopedMetaResult mres;
    int32_t rc = rgw_iceberg_create_s3tables_metadata(
        s3tables_metadata_json.empty() ? nullptr : s3tables_metadata_json.c_str(),
        managed_location.c_str(), table_uuid.c_str(), &mres.res);
    if (rc != RGW_ICEBERG_OK) {
      return rust_err_to_catalog(rc, mres.res.error_type, mres.res.error_message);
    }

    const std::string meta_json = mres.res.metadata_json ? mres.res.metadata_json : "";
    const std::string meta_fname = mres.res.next_metadata_filename ? mres.res.next_metadata_filename : "";
    const std::string meta_key = fmt::format("{}/metadata/{}", table_uuid, meta_fname);
    const std::string meta_location = fmt::format("{}/metadata/{}", managed_location, meta_fname);

    EntityRecord ent;
    ent.kind = EntityKind::TABLE;
    ent.table_uuid = table_uuid;
    ent.table_arn = make_table_arn("aws", region_, tb.account_id, tb.name, table_uuid);
    ent.warehouse_location = managed_location;
    ent.metadata_location = meta_location;
    ent.version_token = generate_version_token();
    ent.format = "ICEBERG";
    ent.format_version = mres.res.format_version;
    ent.created_at_ms = now_epoch_ms();
    ent.updated_at_ms = ent.created_at_ms;
    ent.commit_seq = 1;

    if (audit) audit->table_uuid = table_uuid;

    int wr = obj_store_->write_metadata_json_exclusive(
        dpp, tb.tenant, tb.backing_bucket_name, meta_key, meta_json, null_yield);
    if (wr < 0) {
      return CatalogError::internal(
          fmt::format("Failed to write initial metadata JSON: {}", cpp_strerror(-wr)));
    }

    EntityUuidIndex uidx;
    uidx.kind = EntityKind::TABLE;
    uidx.ns_levels = ns_levels;
    uidx.name = table_name;
    uidx.table_bucket_uuid = tb.table_bucket_uuid;

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string nkey = namespace_key(ns_levels);
    const std::string ekey = entity_key(ns_levels, table_name);
    const std::string ukey = uuid_index_key(table_uuid);

    bool ns_missing = false;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          ns_missing = false;
          ceph::bufferlist nval;
          bool nfound = false;
          int gr = txn.get(pool_spec_, oid, nkey, nval, nfound);
          if (gr < 0) return gr;
          if (!nfound) {
            ns_missing = true;
            return -ENOENT;
          }
          NamespaceRecord ns_rec;
          if (deserialize_record(nval.to_str(), ns_rec)) {
            ent.namespace_id = ns_rec.namespace_id;
          }
          ent.table_bucket_uuid = tb.table_bucket_uuid;
          int lr = txn.lock_key(pool_spec_, oid, nkey);
          if (lr < 0) return lr;
          int pr = txn.put_str(pool_spec_, oid, ekey, serialize_record(ent),
                               rados::percolator::AssertMode::NOT_EXISTS);
          if (pr < 0) return pr;
          return txn.put_str(pool_spec_, oid, ukey, serialize_record(uidx),
                             rados::percolator::AssertMode::NOT_EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (r < 0) {
      if (stats.outcome != rados::percolator::TxnOutcome::UNKNOWN) {
        (void)obj_store_->delete_metadata_file(dpp, tb.tenant, tb.backing_bucket_name, meta_key, null_yield);
      }
      if (ns_missing || r == -ENOENT) {
        return CatalogError::not_found(
            "NoSuchNamespaceException",
            fmt::format("Namespace '{}' does not exist", ns_cond));
      }
      if (r == -EEXIST) {
        return CatalogError::conflict(
            "AlreadyExistsException",
            fmt::format("Table '{}.{}' already exists", ns_cond, table_name));
      }
      return CatalogError::internal(fmt::format("Failed to create table: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) audit->commit_ts = stats.commit_ts;
    out_rec = std::move(ent);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::load_table(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& snapshots_mode,
    const std::string& if_none_match,
    bool want_vended_creds,
    optional_yield y,
    LoadTableResult& out_res,
    AuditInfo* audit) {
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    ceph::bufferlist val;
    bool found = false;
    uint64_t commit_ts = 0;
    int r = percolator_->snapshot_get(
        pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
        entity_key(ns_levels, table_name), val, found, nullptr, &commit_ts);
    if (r < 0) {
      return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    }

    // Check authorization before revealing existence if missing vs present.
    EntityRecord ent;
    if (found) {
      if (!deserialize_record(val.to_str(), ent) || ent.kind != EntityKind::TABLE) {
        found = false;
      }
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTable;
    areq.resource_arn = found
        ? ent.table_arn
        : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = table_name;
    areq.table_bucket_policy_json = tb.policy_json;
    if (found) areq.table_policy_json = ent.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTable");
    }

    if (!found) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
    }

    if (audit) {
      audit->table_uuid = ent.table_uuid;
      audit->commit_ts = commit_ts;
    }

    if (etag_matches(if_none_match, commit_ts)) {
      out_res.not_modified = true;
      out_res.commit_ts = commit_ts;
      out_res.entity = std::move(ent);
      out_res.table_bucket = std::move(tb);
      return CatalogError::success(304);
    }

    std::string meta_bucket, meta_key;
    if (!parse_s3_uri(ent.metadata_location, meta_bucket, meta_key)) {
      return CatalogError::internal("Corrupt metadata_location URI on table record");
    }

    std::string raw_json;
    int rr = obj_store_->read_metadata_json(
        dpp, tb.tenant, meta_bucket, meta_key, raw_json, null_yield);
    if (rr < 0) {
      return CatalogError::internal(
          fmt::format("Failed to read table metadata JSON '{}': {}",
                      ent.metadata_location, cpp_strerror(-rr)));
    }

    std::string final_json = raw_json;
    if (!snapshots_mode.empty() && snapshots_mode != "all") {
      char* filtered = nullptr;
      char* etype = nullptr;
      char* emsg = nullptr;
      int32_t rc = rgw_iceberg_filter_metadata_snapshots(
          raw_json.c_str(), snapshots_mode.c_str(), &filtered, &etype, &emsg);
      if (rc != RGW_ICEBERG_OK) {
        auto ce = rust_err_to_catalog(rc, etype, emsg);
        rgw_iceberg_free_string(filtered);
        rgw_iceberg_free_string(etype);
        rgw_iceberg_free_string(emsg);
        return ce;
      }
      if (filtered) {
        final_json = filtered;
        rgw_iceberg_free_string(filtered);
      }
    }

    out_res.not_modified = false;
    out_res.metadata_location = ent.metadata_location;
    out_res.metadata_json = std::move(final_json);
    out_res.commit_ts = commit_ts;
    out_res.entity = std::move(ent);
    out_res.table_bucket = std::move(tb);

    if (want_vended_creds) {
      VendedCredentials vc;
      uint64_t ttl = cct_->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
      int cr = mint_table_credentials(
          dpp, cct_, caller, out_res.table_bucket, ns_levels, table_name,
          out_res.entity, ttl, vc);
      if (cr == -EPERM) {
        return CatalogError::forbidden(
            "Direct S3 credential vending is disabled because column-level security "
            "or masking is active for this principal; query via ADBC Flight SQL "
            "or Arrow Flight server-mode ReadSession");
      }
      if (cr == 0) {
        out_res.vended_credentials = std::move(vc);
      }
    }
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::get_table_record(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    optional_yield y,
    EntityRecord& out_entity,
    TableBucketRecord& out_tb,
    AuditInfo* audit) {
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    ceph::bufferlist val;
    bool found = false;
    uint64_t commit_ts = 0;
    int r = percolator_->snapshot_get(
        pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
        entity_key(ns_levels, table_name), val, found, nullptr, &commit_ts);
    if (r < 0) {
      return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    }
    EntityRecord ent;
    if (found && (!deserialize_record(val.to_str(), ent) || ent.kind != EntityKind::TABLE)) {
      found = false;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTable;
    areq.resource_arn = found
        ? ent.table_arn
        : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = table_name;
    areq.table_bucket_policy_json = tb.policy_json;
    if (found) areq.table_policy_json = ent.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTable");
    }
    if (!found) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
    }
    if (audit) {
      audit->table_uuid = ent.table_uuid;
      audit->commit_ts = commit_ts;
    }
    out_entity = std::move(ent);
    out_tb = std::move(tb);
    return CatalogError::success();
  });
}

CatalogError CatalogService::get_table_by_arn(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& table_arn,
    optional_yield y,
    TableSummaryEntry& out_entry,
    TableBucketRecord& out_tb,
    AuditInfo* audit) {
  auto parsed = parse_s3tables_arn(table_arn);
  if (!parsed || !parsed->table_uuid) {
    return CatalogError::bad_request(fmt::format("Invalid table ARN '{}'", table_arn));
  }
  const std::string tb_arn = make_table_bucket_arn(
      parsed->partition, parsed->region, parsed->account_id, parsed->bucket_name);
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_arn, tb);
    if (!err.ok()) return err;

    std::unique_ptr<rados::percolator::Txn> txn;
    int r = percolator_->begin_read_only(txn);
    if (r < 0) return CatalogError::internal(fmt::format("TSO error: {}", cpp_strerror(-r)));

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    ceph::bufferlist uval;
    bool ufound = false;
    r = txn->get(pool_spec_, oid, uuid_index_key(*parsed->table_uuid), uval, ufound);
    if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    if (!ufound) {
      return CatalogError::not_found(
          "NoSuchTableException", fmt::format("Table '{}' does not exist", table_arn));
    }
    EntityUuidIndex uidx;
    if (!deserialize_record(uval.to_str(), uidx) || uidx.kind != EntityKind::TABLE) {
      return CatalogError::not_found(
          "NoSuchTableException", fmt::format("Table '{}' does not exist", table_arn));
    }

    ceph::bufferlist eval;
    bool efound = false;
    r = txn->get(pool_spec_, oid, entity_key(uidx.ns_levels, uidx.name), eval, efound);
    if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    if (!efound) {
      return CatalogError::not_found(
          "NoSuchTableException", fmt::format("Table '{}' does not exist", table_arn));
    }
    EntityRecord ent;
    if (!deserialize_record(eval.to_str(), ent)) {
      return CatalogError::internal("Corrupt table record");
    }

    const std::string ns_cond = format_condition_namespace(uidx.ns_levels);
    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTable;
    areq.resource_arn = ent.table_arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = uidx.name;
    areq.table_bucket_policy_json = tb.policy_json;
    areq.table_policy_json = ent.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTable");
    }

    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = uidx.name;
      audit->table_uuid = ent.table_uuid;
    }
    out_entry.ns_levels = std::move(uidx.ns_levels);
    out_entry.name = std::move(uidx.name);
    out_entry.entity = std::move(ent);
    out_tb = std::move(tb);
    return CatalogError::success();
  });
}

CatalogError CatalogService::list_tables(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::optional<std::vector<std::string>>& ns_levels,
    const std::string& prefix,
    const std::string& page_token,
    uint32_t page_size,
    optional_yield y,
    std::vector<TableSummaryEntry>& out_tables,
    std::string& out_next_token,
    AuditInfo* audit) {
  if (ns_levels) {
    std::string verr;
    if (!validate_namespace_levels(*ns_levels, &verr)) {
      return CatalogError::bad_request(verr);
    }
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = ns_levels ? format_condition_namespace(*ns_levels) : "";
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesListTables;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:ListTables");
    }

    uint64_t read_ts = 0;
    std::string start_after;
    if (!page_token.empty()) {
      auto tok = decode_page_token(page_token);
      if (!tok) return CatalogError::bad_request("Malformed pageToken");
      auto verr = validate_page_token_ts(tok->read_ts);
      if (!verr.ok()) return verr;
      read_ts = tok->read_ts;
      start_after = std::move(tok->last_key);
    }

    std::unique_ptr<rados::percolator::Txn> txn;
    int r = percolator_->begin_read_only(txn, read_ts);
    if (r < 0) return CatalogError::internal(fmt::format("TSO error: {}", cpp_strerror(-r)));
    read_ts = txn->start_ts();

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    if (ns_levels) {
      ceph::bufferlist nval;
      bool nfound = false;
      r = txn->get(pool_spec_, oid, namespace_key(*ns_levels), nval, nfound);
      if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
      if (!nfound) {
        return CatalogError::not_found(
            "NoSuchNamespaceException",
            fmt::format("Namespace '{}' does not exist", ns_cond));
      }
    }

    const uint32_t limit = std::clamp<uint32_t>(page_size == 0 ? 100 : page_size, 1, 1000);
    const std::string scan_prefix = ns_levels
        ? (entity_prefix_for_namespace(*ns_levels) + prefix)
        : "e/";

    out_tables.clear();
    out_next_token.clear();
    rados::percolator::ScanOptions opts;
    opts.start_after = start_after;
    opts.max_items = limit;

    while (out_tables.size() < limit) {
      std::map<std::string, ceph::bufferlist> items;
      rados::percolator::ScanResult sr;
      r = txn->scan_page(pool_spec_, oid, scan_prefix, items, opts, &sr);
      if (r == -ENOENT) break;
      if (r < 0) return CatalogError::internal(fmt::format("Scan failed: {}", cpp_strerror(-r)));

      std::string last_emitted_key;
      bool hit_limit = false;
      for (const auto& [k, v] : items) {
        EntityRecord ent;
        if (!deserialize_record(v.to_str(), ent)) continue;
        // Forward-compatible Views hook: listTables returns TABLE entities only.
        if (ent.kind != EntityKind::TABLE) continue;
        std::vector<std::string> parsed_ns;
        std::string parsed_name;
        if (!parse_entity_key(k, parsed_ns, parsed_name)) continue;
        if (!ns_levels && !prefix.empty() && !parsed_name.starts_with(prefix)) continue;

        out_tables.push_back(TableSummaryEntry{
            std::move(parsed_ns), std::move(parsed_name), std::move(ent)});
        last_emitted_key = k;
        if (out_tables.size() >= limit) {
          hit_limit = true;
          break;
        }
      }
      if (hit_limit) {
        if (sr.truncated || (!items.empty() && last_emitted_key != items.rbegin()->first)) {
          out_next_token = encode_page_token(PageToken{read_ts, last_emitted_key});
        }
        break;
      }
      if (!sr.truncated || sr.next_start_after.empty() ||
          sr.next_start_after == opts.start_after) {
        break;
      }
      opts.start_after = std::move(sr.next_start_after);
    }

    return CatalogError::success();
  });
}

CatalogError CatalogService::commit_table(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& commit_req_json,
    optional_yield y,
    CommitTableResult& out_res,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    const int max_retries = std::max<int>(
        1, static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));
    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string nkey = namespace_key(ns_levels);
    const std::string ekey = entity_key(ns_levels, table_name);

    for (int attempt = 0; attempt < max_retries; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      int r = percolator_->begin(txn);
      if (r < 0) {
        return CatalogError::internal(fmt::format("TSO begin failed: {}", cpp_strerror(-r)));
      }

      ceph::bufferlist eval;
      bool found = false;
      r = txn->get(pool_spec_, oid, ekey, eval, found);
      if (r < 0) {
        if ((r == -ECANCELED || r == -EAGAIN) && attempt + 1 < max_retries) {
          if (perf_) perf_->inc(l_rgw_iceberg_retries);
          std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 3));
          continue;
        }
        return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
      }

      EntityRecord cur_ent;
      if (found) {
        if (!deserialize_record(eval.to_str(), cur_ent) || cur_ent.kind != EntityKind::TABLE) {
          return CatalogError::internal("Corrupt table entity record");
        }
      }

      // Authorize caller based on whether this is an existing table update or stage-create.
      S3TablesAuthRequest areq;
      areq.action = found
          ? rgw::IAM::s3tablesUpdateTableMetadataLocation
          : rgw::IAM::s3tablesCreateTable;
      areq.resource_arn = found
          ? cur_ent.table_arn
          : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
      areq.resource_owner_account_id = tb.account_id;
      areq.resource_owner = tb.owner;
      areq.ns_name = ns_cond;
      areq.table_name = table_name;
      areq.table_bucket_policy_json = tb.policy_json;
      if (found) areq.table_policy_json = cur_ent.policy_json;
      if (!authorize_s3tables(dpp, cct_, caller, areq)) {
        return CatalogError::forbidden(
            found ? "Not authorized to perform s3tables:UpdateTableMetadataLocation"
                  : "Not authorized to perform s3tables:CreateTable");
      }

      std::string cur_meta_json;
      std::string assigned_uuid;
      std::string managed_location;
      if (found) {
        std::string mb, mk;
        if (!parse_s3_uri(cur_ent.metadata_location, mb, mk)) {
          return CatalogError::internal("Corrupt metadata_location URI");
        }
        int rr = obj_store_->read_metadata_json(
            dpp, tb.tenant, mb, mk, cur_meta_json, null_yield);
        if (rr < 0) {
          return CatalogError::internal(
              fmt::format("Failed to read current metadata JSON: {}", cpp_strerror(-rr)));
        }
        managed_location = cur_ent.warehouse_location;
      } else {
        auto req_uuid = extract_assign_uuid_from_commit(commit_req_json);
        assigned_uuid = req_uuid.value_or(generate_uuid_v4());
        managed_location = fmt::format("s3://{}/{}", tb.backing_bucket_name, assigned_uuid);
      }

      ScopedMetaResult mres;
      int32_t rc = rgw_iceberg_commit_table_updates(
          found ? cur_meta_json.c_str() : nullptr,
          found ? cur_ent.metadata_location.c_str() : nullptr,
          commit_req_json.c_str(),
          managed_location.c_str(),
          found ? nullptr : assigned_uuid.c_str(),
          &mres.res);
      if (rc != RGW_ICEBERG_OK) {
        if (rc == RGW_ICEBERG_ERR_CONFLICT && perf_) {
          perf_->inc(l_rgw_iceberg_conflicts);
        }
        return rust_err_to_catalog(rc, mres.res.error_type, mres.res.error_message);
      }

      const std::string new_meta_json = mres.res.metadata_json ? mres.res.metadata_json : "";
      const std::string new_uuid = mres.res.table_uuid ? mres.res.table_uuid : assigned_uuid;
      const std::string next_fname = mres.res.next_metadata_filename ? mres.res.next_metadata_filename : "";
      const std::string new_meta_key = fmt::format("{}/metadata/{}", new_uuid, next_fname);
      const std::string new_meta_location = fmt::format("{}/metadata/{}", managed_location, next_fname);

      // Prerequisite 5: While a table has OPEN or uncommitted FINALIZED streams,
      // reject any schema change other than adding optional columns with 409.
      if (found) {
        bool has_active = false;
        int sr = table_has_active_streams(*txn, cur_ent.table_uuid, has_active);
        if (sr < 0) {
          if ((sr == -ECANCELED || sr == -EAGAIN) && attempt + 1 < max_retries) {
            if (perf_) perf_->inc(l_rgw_iceberg_retries);
            std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 3));
            continue;
          }
          return CatalogError::internal(
              fmt::format("Failed to check active write streams: {}", cpp_strerror(-sr)));
        }
        if (has_active) {
          char* compat_err = nullptr;
          int32_t crc = rgw_iceberg_check_streaming_schema_compat(
              cur_meta_json.c_str(), new_meta_json.c_str(), &compat_err);
          std::string compat_msg = compat_err ? compat_err : "";
          if (compat_err) rgw_iceberg_free_string(compat_err);
          if (crc != RGW_ICEBERG_OK) {
            if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
            return CatalogError::conflict(
                "CommitFailedException",
                compat_msg.empty()
                    ? "Incompatible schema update while table has active write streams"
                    : std::move(compat_msg));
          }
        }
      }

      // Write new metadata JSON file exclusively before Percolator commit.
      int wr = obj_store_->write_metadata_json_exclusive(
          dpp, tb.tenant, tb.backing_bucket_name, new_meta_key, new_meta_json, null_yield);
      if (wr < 0) {
        return CatalogError::internal(
            fmt::format("Failed to write new metadata JSON: {}", cpp_strerror(-wr)));
      }

      EntityRecord new_ent;
      if (found) {
        new_ent = cur_ent;
        new_ent.prev_metadata_location = cur_ent.metadata_location;
        new_ent.metadata_location = new_meta_location;
        new_ent.version_token = generate_version_token();
        new_ent.format_version = mres.res.format_version;
        new_ent.updated_at_ms = now_epoch_ms();
        new_ent.commit_seq = cur_ent.commit_seq + 1;

        r = txn->put_str(pool_spec_, oid, ekey, serialize_record(new_ent),
                         rados::percolator::AssertMode::EXISTS);
      } else {
        // Stage-create (`assert-create`): verify & lock namespace and write e/ + u/.
        ceph::bufferlist nval;
        bool nfound = false;
        r = txn->get(pool_spec_, oid, nkey, nval, nfound);
        if (r == 0 && !nfound) {
          (void)obj_store_->delete_metadata_file(dpp, tb.tenant, tb.backing_bucket_name, new_meta_key, null_yield);
          return CatalogError::not_found(
              "NoSuchNamespaceException",
              fmt::format("Namespace '{}' does not exist", ns_cond));
        }
        if (r == 0) r = txn->lock_key(pool_spec_, oid, nkey);

        new_ent.kind = EntityKind::TABLE;
        new_ent.table_uuid = new_uuid;
        new_ent.table_arn = make_table_arn("aws", region_, tb.account_id, tb.name, new_uuid);
        new_ent.warehouse_location = managed_location;
        new_ent.metadata_location = new_meta_location;
        new_ent.version_token = generate_version_token();
        new_ent.format = "ICEBERG";
        new_ent.format_version = mres.res.format_version;
        new_ent.created_at_ms = now_epoch_ms();
        new_ent.updated_at_ms = new_ent.created_at_ms;
        new_ent.commit_seq = 1;
        {
          NamespaceRecord ns_rec;
          if (deserialize_record(nval.to_str(), ns_rec)) {
            new_ent.namespace_id = ns_rec.namespace_id;
          }
          new_ent.table_bucket_uuid = tb.table_bucket_uuid;
        }

        EntityUuidIndex uidx;
        uidx.kind = EntityKind::TABLE;
        uidx.ns_levels = ns_levels;
        uidx.name = table_name;
        uidx.table_bucket_uuid = tb.table_bucket_uuid;

        if (r == 0) {
          r = txn->put_str(pool_spec_, oid, ekey, serialize_record(new_ent),
                           rados::percolator::AssertMode::NOT_EXISTS);
        }
        if (r == 0) {
          r = txn->put_str(pool_spec_, oid, uuid_index_key(new_uuid),
                           serialize_record(uidx),
                           rados::percolator::AssertMode::NOT_EXISTS);
        }
      }

      if (r == 0) {
        r = txn->commit();
      }

      auto stats = txn->stats();
      if (perf_ && stats.locks_resolved > 0) {
        perf_->inc(l_rgw_iceberg_locks_resolved, stats.locks_resolved);
      }

      // Resolve ambiguous UNKNOWN commit authoritatively.
      if (r < 0 && stats.outcome == rados::percolator::TxnOutcome::UNKNOWN &&
          !stats.primary_oid.empty() && !stats.primary_key.empty()) {
        rados::percolator::TxnOutcome resolved = rados::percolator::TxnOutcome::UNKNOWN;
        uint64_t resolved_cts = 0;
        if (percolator_->resolve_txn_status(stats.primary_pool, stats.primary_oid,
                                            stats.primary_key, stats.start_ts,
                                            resolved, &resolved_cts) == 0) {
          if (resolved == rados::percolator::TxnOutcome::COMMITTED) {
            if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
            stats.outcome = rados::percolator::TxnOutcome::COMMITTED;
            stats.commit_ts = resolved_cts;
            r = 0;
          } else if (resolved == rados::percolator::TxnOutcome::ABORTED) {
            if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
            stats.outcome = rados::percolator::TxnOutcome::ABORTED;
          }
        }
      }

      if (r == 0) {
        if (perf_) perf_->inc(l_rgw_iceberg_commits);
        if (audit) {
          audit->table_uuid = new_ent.table_uuid;
          audit->commit_ts = stats.commit_ts;
        }
        out_res.metadata_location = new_meta_location;
        out_res.metadata_json = new_meta_json;
        out_res.commit_ts = stats.commit_ts;
        out_res.entity = std::move(new_ent);
        return CatalogError::success(200);
      }

      if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
        if (perf_) perf_->inc(l_rgw_iceberg_unknown_unresolved);
        return CatalogError::commit_unknown(
            "Commit outcome is unknown; reload table before retrying");
      }

      // Transaction definitely aborted -> clean up orphaned metadata JSON file.
      (void)obj_store_->delete_metadata_file(
          dpp, tb.tenant, tb.backing_bucket_name, new_meta_key, null_yield);

      if ((r == -ECANCELED || r == -EAGAIN) && attempt + 1 < max_retries) {
        if (perf_) perf_->inc(l_rgw_iceberg_retries);
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 3));
        continue;
      }

      if (r == -ECANCELED || r == -EAGAIN) {
        if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
        return CatalogError::conflict(
            "CommitFailedException",
            "Concurrent modification conflict while committing table update");
      }
      if (r == -EEXIST) {
        if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
        return CatalogError::conflict(
            "AlreadyExistsException",
            fmt::format("Table '{}.{}' already exists", ns_cond, table_name));
      }
      if (r == -ENOENT) {
        return CatalogError::not_found(
            "NoSuchTableException",
            fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
      }
      return CatalogError::internal(fmt::format("Commit failed: {}", cpp_strerror(-r)));
    }

    if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
    return CatalogError::conflict(
        "CommitFailedException", "Exceeded maximum commit retry attempts");
  });
}

int CatalogService::table_has_active_streams(
    rados::percolator::Txn& txn,
    const std::string& table_uuid,
    bool& out_has_active) {
  out_has_active = false;
  ceph::buffer::list fval;
  bool ffound = false;
  int r = txn.get(pool_spec_, stream_shard_oid(table_uuid, 0), flush_state_key(), fval, ffound);
  if (r == -ENOENT) {
    return 0;
  }
  if (r < 0) {
    return r;
  }
  if (!ffound) {
    return 0;
  }
  FlushStateRecord fstate;
  try {
    auto it = fval.cbegin();
    decode(fstate, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  const uint32_t shards = std::max<uint32_t>(1, fstate.num_shards);
  for (uint32_t shard = 0; shard < shards; ++shard) {
    const std::string soid = stream_shard_oid(table_uuid, shard);
    std::string cursor;
    while (true) {
      std::map<std::string, ceph::bufferlist> items;
      rados::percolator::ScanOptions sopts;
      sopts.start_after = cursor;
      sopts.max_items = 256;
      rados::percolator::ScanResult sres;
      r = txn.scan_page(pool_spec_, soid, "s/", items, sopts, &sres);
      if (r == -ENOENT) {
        break;
      }
      if (r < 0) {
        return r;
      }
      for (const auto& [k, bl] : items) {
        StreamRecord rec;
        try {
          auto it = bl.cbegin();
          decode(rec, it);
        } catch (const ceph::buffer::error&) {
          continue;
        }
        if (rec.state == StreamState::OPEN ||
            (rec.state == StreamState::FINALIZED && rec.type == StreamType::PENDING)) {
          out_has_active = true;
          return 0;
        }
      }
      if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) {
        break;
      }
      cursor = std::move(sres.next_start_after);
    }
  }
  return 0;
}

CatalogError CatalogService::commit_table_internal(
    const DoutPrefixProvider* dpp,
    const std::string& table_bucket_uuid,
    const std::string& tenant,
    const std::string& backing_bucket_name,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& commit_req_json,
    const std::vector<ExtraPercolatorWrite>& extra_writes,
    optional_yield y,
    CommitTableResult& out_res,
    rados::percolator::TxnOutcome* out_outcome) {
  if (out_outcome) {
    *out_outcome = rados::percolator::TxnOutcome::ABORTED;
  }
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  const std::string oid = table_bucket_catalog_oid(table_bucket_uuid);
  const std::string ekey = entity_key(ns_levels, table_name);

  std::unique_ptr<rados::percolator::Txn> txn;
  int r = percolator_->begin(txn);
  if (r < 0) {
    return CatalogError::internal(fmt::format("TSO begin failed: {}", cpp_strerror(-r)));
  }

  ceph::bufferlist eval;
  bool found = false;
  r = txn->get(pool_spec_, oid, ekey, eval, found);
  if (r < 0) {
    if (r == -ECANCELED || r == -EAGAIN) {
      return CatalogError::conflict("CommitFailedException", "Concurrent conflict reading table pointer");
    }
    return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
  }
  if (!found) {
    return CatalogError::not_found(
        "NoSuchTableException",
        fmt::format("Table '{}.{}' does not exist", format_condition_namespace(ns_levels), table_name));
  }

  EntityRecord cur_ent;
  if (!deserialize_record(eval.to_str(), cur_ent) || cur_ent.kind != EntityKind::TABLE) {
    return CatalogError::internal("Corrupt table entity record");
  }

  std::string mb, mk;
  if (!parse_s3_uri(cur_ent.metadata_location, mb, mk)) {
    return CatalogError::internal("Corrupt metadata_location URI");
  }
  std::string cur_meta_json;
  int rr = obj_store_->read_metadata_json(dpp, tenant, mb, mk, cur_meta_json, y);
  if (rr < 0) {
    return CatalogError::internal(
        fmt::format("Failed to read current metadata JSON: {}", cpp_strerror(-rr)));
  }

  ScopedMetaResult mres;
  int32_t rc = rgw_iceberg_commit_table_updates(
      cur_meta_json.c_str(),
      cur_ent.metadata_location.c_str(),
      commit_req_json.c_str(),
      cur_ent.warehouse_location.c_str(),
      nullptr,
      &mres.res);
  if (rc != RGW_ICEBERG_OK) {
    if (rc == RGW_ICEBERG_ERR_CONFLICT && perf_) {
      perf_->inc(l_rgw_iceberg_conflicts);
    }
    return rust_err_to_catalog(rc, mres.res.error_type, mres.res.error_message);
  }

  // Validate any optional read checks on extra_writes before creating new metadata file.
  for (const auto& ew : extra_writes) {
    if (!ew.check_existing) {
      continue;
    }
    ceph::bufferlist cur_val;
    bool cur_found = false;
    r = txn->get(ew.pool, ew.oid, ew.key, cur_val, cur_found);
    if (r == -ENOENT) {
      cur_found = false;
      cur_val.clear();
      r = 0;
    }
    if (r < 0) {
      if (r == -ECANCELED || r == -EAGAIN) {
        return CatalogError::conflict("CommitFailedException", "Concurrent conflict checking extra write key");
      }
      return CatalogError::internal(fmt::format("Extra write read-check failed: {}", cpp_strerror(-r)));
    }
    if (cur_found != ew.expected_found) {
      if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
      return CatalogError::conflict(
          "CommitFailedException",
          fmt::format("Extra write presence check mismatch on {}/{}", ew.oid, ew.key));
    }
    if (ew.expected_found && ew.check_bytes && cur_val != ew.expected_value) {
      if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
      return CatalogError::conflict(
          "CommitFailedException",
          fmt::format("Extra write value check mismatch on {}/{}", ew.oid, ew.key));
    }
  }

  const std::string new_meta_json = mres.res.metadata_json ? mres.res.metadata_json : "";
  const std::string new_uuid = mres.res.table_uuid ? mres.res.table_uuid : cur_ent.table_uuid;
  const std::string next_fname = mres.res.next_metadata_filename ? mres.res.next_metadata_filename : "";
  const std::string new_meta_key = fmt::format("{}/metadata/{}", new_uuid, next_fname);
  const std::string new_meta_location = fmt::format("{}/metadata/{}", cur_ent.warehouse_location, next_fname);

  int wr = obj_store_->write_metadata_json_exclusive(
      dpp, tenant, backing_bucket_name, new_meta_key, new_meta_json, y);
  if (wr < 0) {
    return CatalogError::internal(
        fmt::format("Failed to write new metadata JSON: {}", cpp_strerror(-wr)));
  }

  EntityRecord new_ent = cur_ent;
  new_ent.prev_metadata_location = cur_ent.metadata_location;
  new_ent.metadata_location = new_meta_location;
  new_ent.version_token = generate_version_token();
  new_ent.format_version = mres.res.format_version;
  new_ent.updated_at_ms = now_epoch_ms();
  new_ent.commit_seq = cur_ent.commit_seq + 1;

  r = txn->put_str(pool_spec_, oid, ekey, serialize_record(new_ent),
                   rados::percolator::AssertMode::EXISTS);
  for (const auto& ew : extra_writes) {
    if (r < 0) break;
    if (ew.is_delete) {
      r = txn->del(ew.pool, ew.oid, ew.key, ew.assert_mode);
    } else {
      ceph::bufferlist vcopy = ew.value;
      r = txn->put(ew.pool, ew.oid, ew.key, std::move(vcopy), ew.assert_mode);
    }
  }

  if (r == 0) {
    r = txn->commit();
  }

  auto stats = txn->stats();
  if (perf_ && stats.locks_resolved > 0) {
    perf_->inc(l_rgw_iceberg_locks_resolved, stats.locks_resolved);
  }

  if (r < 0 && stats.outcome == rados::percolator::TxnOutcome::UNKNOWN &&
      !stats.primary_oid.empty() && !stats.primary_key.empty()) {
    rados::percolator::TxnOutcome resolved = rados::percolator::TxnOutcome::UNKNOWN;
    uint64_t resolved_cts = 0;
    if (percolator_->resolve_txn_status(stats.primary_pool, stats.primary_oid,
                                        stats.primary_key, stats.start_ts,
                                        resolved, &resolved_cts) == 0) {
      if (resolved == rados::percolator::TxnOutcome::COMMITTED) {
        if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
        stats.outcome = rados::percolator::TxnOutcome::COMMITTED;
        stats.commit_ts = resolved_cts;
        r = 0;
      } else if (resolved == rados::percolator::TxnOutcome::ABORTED) {
        if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
        stats.outcome = rados::percolator::TxnOutcome::ABORTED;
      }
    }
  }

  if (out_outcome) {
    *out_outcome = stats.outcome;
  }

  if (r == 0) {
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    out_res.metadata_location = new_meta_location;
    out_res.metadata_json = new_meta_json;
    out_res.commit_ts = stats.commit_ts;
    out_res.entity = std::move(new_ent);
    return CatalogError::success(200);
  }

  if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
    if (perf_) perf_->inc(l_rgw_iceberg_unknown_unresolved);
    return CatalogError::commit_unknown("Internal table commit outcome is unknown");
  }

  (void)obj_store_->delete_metadata_file(dpp, tenant, backing_bucket_name, new_meta_key, y);
  if (r == -ECANCELED || r == -EAGAIN || r == -EEXIST) {
    if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
    return CatalogError::conflict("CommitFailedException", "Concurrent conflict during internal table commit");
  }
  if (r == -ENOENT) {
    return CatalogError::not_found("NoSuchTableException", "Table or required key does not exist");
  }
  return CatalogError::internal(fmt::format("Internal commit failed: {}", cpp_strerror(-r)));
}

CatalogError CatalogService::commit_transaction(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<MultiTableCommitItem>& items,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  if (items.empty()) {
    return CatalogError::bad_request("table-changes list must not be empty");
  }
  std::set<std::string> seen_keys;
  for (const auto& item : items) {
    std::string verr;
    if (!validate_namespace_levels(item.ns_levels, &verr)) {
      return CatalogError::bad_request(verr);
    }
    if (!validate_table_name(item.table_name, &verr)) {
      return CatalogError::bad_request(verr);
    }
    const std::string ek = entity_key(item.ns_levels, item.table_name);
    if (!seen_keys.insert(ek).second) {
      return CatalogError::bad_request(
          fmt::format("Duplicate table identifier '{}.{}' in transaction commit",
                      format_condition_namespace(item.ns_levels), item.table_name));
    }
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    if (audit) {
      audit->table_bucket = tb.name;
    }

    const int max_retries = std::max<int>(
        1, static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));
    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);

    for (int attempt = 0; attempt < max_retries; ++attempt) {
      std::unique_ptr<rados::percolator::Txn> txn;
      int r = percolator_->begin(txn);
      if (r < 0) {
        return CatalogError::internal(fmt::format("TSO begin failed: {}", cpp_strerror(-r)));
      }

      std::vector<std::string> written_meta_keys;
      auto cleanup_orphans = [&]() {
        for (const auto& mk : written_meta_keys) {
          (void)obj_store_->delete_metadata_file(
              dpp, tb.tenant, tb.backing_bucket_name, mk, null_yield);
        }
      };

      bool need_retry = false;
      CatalogError item_err = CatalogError::success();

      for (const auto& item : items) {
        const std::string ns_cond = format_condition_namespace(item.ns_levels);
        const std::string nkey = namespace_key(item.ns_levels);
        const std::string ekey = entity_key(item.ns_levels, item.table_name);

        ceph::bufferlist eval;
        bool found = false;
        r = txn->get(pool_spec_, oid, ekey, eval, found);
        if (r < 0) {
          if (r == -ECANCELED || r == -EAGAIN) {
            need_retry = true;
          } else {
            item_err = CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
          }
          break;
        }

        EntityRecord cur_ent;
        if (found) {
          if (!deserialize_record(eval.to_str(), cur_ent) || cur_ent.kind != EntityKind::TABLE) {
            item_err = CatalogError::internal("Corrupt table entity record");
            break;
          }
        }

        S3TablesAuthRequest areq;
        areq.action = found
            ? rgw::IAM::s3tablesUpdateTableMetadataLocation
            : rgw::IAM::s3tablesCreateTable;
        areq.resource_arn = found
            ? cur_ent.table_arn
            : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
        areq.resource_owner_account_id = tb.account_id;
        areq.resource_owner = tb.owner;
        areq.ns_name = ns_cond;
        areq.table_name = item.table_name;
        areq.table_bucket_policy_json = tb.policy_json;
        if (found) areq.table_policy_json = cur_ent.policy_json;
        if (!authorize_s3tables(dpp, cct_, caller, areq)) {
          item_err = CatalogError::forbidden(
              fmt::format("Not authorized to commit table '{}.{}'", ns_cond, item.table_name));
          break;
        }

        std::string cur_meta_json;
        std::string assigned_uuid;
        std::string managed_location;
        if (found) {
          std::string mb, mk;
          if (!parse_s3_uri(cur_ent.metadata_location, mb, mk)) {
            item_err = CatalogError::internal("Corrupt metadata_location URI");
            break;
          }
          int rr = obj_store_->read_metadata_json(
              dpp, tb.tenant, mb, mk, cur_meta_json, null_yield);
          if (rr < 0) {
            item_err = CatalogError::internal(
                fmt::format("Failed to read metadata JSON: {}", cpp_strerror(-rr)));
            break;
          }
          managed_location = cur_ent.warehouse_location;
        } else {
          auto req_uuid = extract_assign_uuid_from_commit(item.commit_req_json);
          assigned_uuid = req_uuid.value_or(generate_uuid_v4());
          managed_location = fmt::format("s3://{}/{}", tb.backing_bucket_name, assigned_uuid);
        }

        ScopedMetaResult mres;
        int32_t rc = rgw_iceberg_commit_table_updates(
            found ? cur_meta_json.c_str() : nullptr,
            found ? cur_ent.metadata_location.c_str() : nullptr,
            item.commit_req_json.c_str(),
            managed_location.c_str(),
            found ? nullptr : assigned_uuid.c_str(),
            &mres.res);
        if (rc != RGW_ICEBERG_OK) {
          if (rc == RGW_ICEBERG_ERR_CONFLICT && perf_) perf_->inc(l_rgw_iceberg_conflicts);
          item_err = rust_err_to_catalog(rc, mres.res.error_type, mres.res.error_message);
          break;
        }

        const std::string new_meta_json = mres.res.metadata_json ? mres.res.metadata_json : "";
        const std::string new_uuid = mres.res.table_uuid ? mres.res.table_uuid : assigned_uuid;
        const std::string next_fname = mres.res.next_metadata_filename ? mres.res.next_metadata_filename : "";
        const std::string new_meta_key = fmt::format("{}/metadata/{}", new_uuid, next_fname);
        const std::string new_meta_location = fmt::format("{}/metadata/{}", managed_location, next_fname);

        // Prerequisite 5: Check streaming schema compatibility in multi-table commit as well.
        if (found) {
          bool has_active = false;
          int sr = table_has_active_streams(*txn, cur_ent.table_uuid, has_active);
          if (sr < 0) {
            if (sr == -ECANCELED || sr == -EAGAIN) {
              need_retry = true;
            } else {
              item_err = CatalogError::internal(
                  fmt::format("Failed to check active write streams: {}", cpp_strerror(-sr)));
            }
            break;
          }
          if (has_active) {
            char* compat_err = nullptr;
            int32_t crc = rgw_iceberg_check_streaming_schema_compat(
                cur_meta_json.c_str(), new_meta_json.c_str(), &compat_err);
            std::string compat_msg = compat_err ? compat_err : "";
            if (compat_err) rgw_iceberg_free_string(compat_err);
            if (crc != RGW_ICEBERG_OK) {
              if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
              item_err = CatalogError::conflict(
                  "CommitFailedException",
                  compat_msg.empty()
                      ? "Incompatible schema update while table has active write streams"
                      : std::move(compat_msg));
              break;
            }
          }
        }

        int wr = obj_store_->write_metadata_json_exclusive(
            dpp, tb.tenant, tb.backing_bucket_name, new_meta_key, new_meta_json, null_yield);
        if (wr < 0) {
          item_err = CatalogError::internal(
              fmt::format("Failed to write metadata JSON: {}", cpp_strerror(-wr)));
          break;
        }
        written_meta_keys.push_back(new_meta_key);

        if (found) {
          EntityRecord new_ent = cur_ent;
          new_ent.prev_metadata_location = cur_ent.metadata_location;
          new_ent.metadata_location = new_meta_location;
          new_ent.version_token = generate_version_token();
          new_ent.format_version = mres.res.format_version;
          new_ent.updated_at_ms = now_epoch_ms();
          new_ent.commit_seq = cur_ent.commit_seq + 1;
          r = txn->put_str(pool_spec_, oid, ekey, serialize_record(new_ent),
                           rados::percolator::AssertMode::EXISTS);
        } else {
          ceph::bufferlist nval;
          bool nfound = false;
          r = txn->get(pool_spec_, oid, nkey, nval, nfound);
          if (r == 0 && !nfound) {
            item_err = CatalogError::not_found(
                "NoSuchNamespaceException",
                fmt::format("Namespace '{}' does not exist", ns_cond));
            break;
          }
          if (r == 0) r = txn->lock_key(pool_spec_, oid, nkey);

          EntityRecord new_ent;
          new_ent.kind = EntityKind::TABLE;
          new_ent.table_uuid = new_uuid;
          new_ent.table_arn = make_table_arn("aws", region_, tb.account_id, tb.name, new_uuid);
          new_ent.warehouse_location = managed_location;
          new_ent.metadata_location = new_meta_location;
          new_ent.version_token = generate_version_token();
          new_ent.format = "ICEBERG";
          new_ent.format_version = mres.res.format_version;
          new_ent.created_at_ms = now_epoch_ms();
          new_ent.updated_at_ms = new_ent.created_at_ms;
          new_ent.commit_seq = 1;
          {
            NamespaceRecord ns_rec;
            if (deserialize_record(nval.to_str(), ns_rec)) {
              new_ent.namespace_id = ns_rec.namespace_id;
            }
            new_ent.table_bucket_uuid = tb.table_bucket_uuid;
          }

          EntityUuidIndex uidx;
          uidx.kind = EntityKind::TABLE;
          uidx.ns_levels = item.ns_levels;
          uidx.name = item.table_name;
          uidx.table_bucket_uuid = tb.table_bucket_uuid;

          if (r == 0) {
            r = txn->put_str(pool_spec_, oid, ekey, serialize_record(new_ent),
                             rados::percolator::AssertMode::NOT_EXISTS);
          }
          if (r == 0) {
            r = txn->put_str(pool_spec_, oid, uuid_index_key(new_uuid),
                             serialize_record(uidx),
                             rados::percolator::AssertMode::NOT_EXISTS);
          }
        }
        if (r < 0) {
          item_err = CatalogError::internal(fmt::format("Buffer mutation failed: {}", cpp_strerror(-r)));
          break;
        }
      }

      if (need_retry) {
        cleanup_orphans();
        if (attempt + 1 < max_retries) {
          if (perf_) perf_->inc(l_rgw_iceberg_retries);
          std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 3));
          continue;
        }
        return CatalogError::conflict("CommitFailedException", "Transaction conflict");
      }
      if (!item_err.ok()) {
        cleanup_orphans();
        return item_err;
      }

      r = txn->commit();
      auto stats = txn->stats();
      if (perf_ && stats.locks_resolved > 0) {
        perf_->inc(l_rgw_iceberg_locks_resolved, stats.locks_resolved);
      }

      if (r < 0 && stats.outcome == rados::percolator::TxnOutcome::UNKNOWN &&
          !stats.primary_oid.empty() && !stats.primary_key.empty()) {
        rados::percolator::TxnOutcome resolved = rados::percolator::TxnOutcome::UNKNOWN;
        uint64_t resolved_cts = 0;
        if (percolator_->resolve_txn_status(stats.primary_pool, stats.primary_oid,
                                            stats.primary_key, stats.start_ts,
                                            resolved, &resolved_cts) == 0) {
          if (resolved == rados::percolator::TxnOutcome::COMMITTED) {
            if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
            stats.outcome = rados::percolator::TxnOutcome::COMMITTED;
            stats.commit_ts = resolved_cts;
            r = 0;
          } else if (resolved == rados::percolator::TxnOutcome::ABORTED) {
            if (perf_) perf_->inc(l_rgw_iceberg_unknown_resolved);
            stats.outcome = rados::percolator::TxnOutcome::ABORTED;
          }
        }
      }

      if (r == 0) {
        if (perf_) perf_->inc(l_rgw_iceberg_commits);
        if (audit) audit->commit_ts = stats.commit_ts;
        return CatalogError::success(204);
      }

      if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
        if (perf_) perf_->inc(l_rgw_iceberg_unknown_unresolved);
        return CatalogError::commit_unknown("Multi-table transaction commit state is unknown");
      }

      cleanup_orphans();
      if ((r == -ECANCELED || r == -EAGAIN) && attempt + 1 < max_retries) {
        if (perf_) perf_->inc(l_rgw_iceberg_retries);
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 3));
        continue;
      }
      if (r == -ECANCELED || r == -EAGAIN || r == -EEXIST) {
        if (perf_) perf_->inc(l_rgw_iceberg_conflicts);
        return CatalogError::conflict("CommitFailedException", "Multi-table transaction conflict");
      }
      return CatalogError::internal(fmt::format("Transaction commit failed: {}", cpp_strerror(-r)));
    }

    return CatalogError::conflict("CommitFailedException", "Exceeded maximum commit retries");
  });
}

CatalogError CatalogService::update_table_metadata_location(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& version_token,
    const std::string& new_metadata_location,
    optional_yield y,
    EntityRecord& out_rec,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (version_token.empty() || new_metadata_location.empty()) {
    return CatalogError::bad_request("versionToken and metadataLocation are required");
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string ekey = entity_key(ns_levels, table_name);

    // Pre-read & validate new metadata file from managed backing bucket.
    if (!new_metadata_location.ends_with(".metadata.json") &&
        !new_metadata_location.ends_with(".metadata.json.gz")) {
      return CatalogError::bad_request(
          "metadataLocation must end with '.metadata.json' or '.metadata.json.gz'");
    }
    std::string new_bucket, new_key;
    if (!parse_s3_uri(new_metadata_location, new_bucket, new_key) ||
        new_bucket != tb.backing_bucket_name) {
      return CatalogError::bad_request(
          "metadataLocation must reside within the table's managed warehouse location");
    }

    std::string meta_json;
    int rr = obj_store_->read_metadata_json(
        dpp, tb.tenant, new_bucket, new_key, meta_json, null_yield);
    if (rr == -ENOENT) {
      return CatalogError::bad_request(
          fmt::format("Metadata file '{}' does not exist", new_metadata_location));
    }
    if (rr < 0) {
      return CatalogError::internal(
          fmt::format("Failed to read metadata file: {}", cpp_strerror(-rr)));
    }

    ScopedSummaryResult sres;
    int32_t rc = rgw_iceberg_parse_metadata_summary(meta_json.c_str(), &sres.res);
    if (rc != RGW_ICEBERG_OK) {
      return rust_err_to_catalog(rc, sres.res.error_type, sres.res.error_message);
    }

    CatalogError txn_err = CatalogError::success();
    EntityRecord updated;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, ekey, val, found);
          if (gr < 0) return gr;

          EntityRecord cur;
          if (found && (!deserialize_record(val.to_str(), cur) || cur.kind != EntityKind::TABLE)) {
            found = false;
          }

          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesUpdateTableMetadataLocation;
          areq.resource_arn = found
              ? cur.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = ns_cond;
          areq.table_name = table_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (found) areq.table_policy_json = cur.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden(
                "Not authorized to perform s3tables:UpdateTableMetadataLocation");
            return -EACCES;
          }

          if (!found) {
            txn_err = CatalogError::not_found(
                "NoSuchTableException",
                fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
            return -ENOENT;
          }
          if (!new_metadata_location.starts_with(cur.warehouse_location + "/")) {
            txn_err = CatalogError::bad_request(
                "metadataLocation must be inside the table's managed prefix");
            return -EINVAL;
          }
          if (cur.version_token != version_token) {
            txn_err = CatalogError::conflict(
                "CommitFailedException",
                "versionToken mismatch; table was modified concurrently");
            return -ESTALE;
          }

          cur.prev_metadata_location = cur.metadata_location;
          cur.metadata_location = new_metadata_location;
          cur.version_token = generate_version_token();
          cur.format_version = sres.res.format_version;
          cur.updated_at_ms = now_epoch_ms();
          cur.commit_seq += 1;
          updated = cur;

          return txn.put_str(pool_spec_, oid, ekey, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (!txn_err.ok()) {
      return txn_err;
    }
    if (r < 0) {
      return CatalogError::internal(
          fmt::format("UpdateTableMetadataLocation failed: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) {
      audit->table_uuid = updated.table_uuid;
      audit->commit_ts = stats.commit_ts;
    }
    out_rec = std::move(updated);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::rename_table(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& src_ns,
    const std::string& src_name,
    const std::vector<std::string>& dst_ns,
    const std::string& dst_name,
    const std::string& expected_version_token,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(src_ns, &verr) || !validate_namespace_levels(dst_ns, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(src_name, &verr) || !validate_table_name(dst_name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (src_ns == dst_ns && src_name == dst_name) {
    return CatalogError::bad_request("Source and destination table identifiers are identical");
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string src_ns_cond = format_condition_namespace(src_ns);
    const std::string dst_ns_cond = format_condition_namespace(dst_ns);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = src_ns_cond;
      audit->table_name = src_name;
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string src_nkey = namespace_key(src_ns);
    const std::string dst_nkey = namespace_key(dst_ns);
    const std::string src_ekey = entity_key(src_ns, src_name);
    const std::string dst_ekey = entity_key(dst_ns, dst_name);

    CatalogError txn_err = CatalogError::success();
    std::string moved_uuid;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist eval;
          bool efound = false;
          int gr = txn.get(pool_spec_, oid, src_ekey, eval, efound);
          if (gr < 0) return gr;

          EntityRecord ent;
          if (efound && (!deserialize_record(eval.to_str(), ent) || ent.kind != EntityKind::TABLE)) {
            efound = false;
          }

          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesRenameTable;
          areq.resource_arn = efound
              ? ent.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = src_ns_cond;
          areq.table_name = src_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (efound) areq.table_policy_json = ent.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden("Not authorized to perform s3tables:RenameTable");
            return -EACCES;
          }

          if (!efound) {
            txn_err = CatalogError::not_found(
                "NoSuchTableException",
                fmt::format("Source table '{}.{}' does not exist", src_ns_cond, src_name));
            return -ENOENT;
          }
          if (!expected_version_token.empty() && ent.version_token != expected_version_token) {
            txn_err = CatalogError::conflict(
                "CommitFailedException", "versionToken mismatch on RenameTable");
            return -ESTALE;
          }

          // Check and lock both source and destination namespaces to prevent DeleteNamespace race.
          ceph::bufferlist nval;
          bool nfound = false;
          gr = txn.get(pool_spec_, oid, dst_nkey, nval, nfound);
          if (gr < 0) return gr;
          if (!nfound) {
            txn_err = CatalogError::not_found(
                "NoSuchNamespaceException",
                fmt::format("Destination namespace '{}' does not exist", dst_ns_cond));
            return -ENOENT;
          }
          int lr = txn.lock_key(pool_spec_, oid, dst_nkey);
          if (lr < 0) return lr;
          if (src_nkey != dst_nkey) {
            lr = txn.lock_key(pool_spec_, oid, src_nkey);
            if (lr < 0) return lr;
          }

          ent.version_token = generate_version_token();
          ent.updated_at_ms = now_epoch_ms();
          {
            NamespaceRecord dst_ns_rec;
            if (deserialize_record(nval.to_str(), dst_ns_rec)) {
              ent.namespace_id = dst_ns_rec.namespace_id;
            }
            if (ent.table_bucket_uuid.empty()) {
              ent.table_bucket_uuid = tb.table_bucket_uuid;
            }
          }
          moved_uuid = ent.table_uuid;

          EntityUuidIndex uidx;
          uidx.kind = EntityKind::TABLE;
          uidx.ns_levels = dst_ns;
          uidx.name = dst_name;
          uidx.table_bucket_uuid = tb.table_bucket_uuid;

          int dr = txn.del(pool_spec_, oid, src_ekey, rados::percolator::AssertMode::EXISTS);
          if (dr < 0) return dr;
          int pr = txn.put_str(pool_spec_, oid, dst_ekey, serialize_record(ent),
                               rados::percolator::AssertMode::NOT_EXISTS);
          if (pr < 0) return pr;
          return txn.put_str(pool_spec_, oid, uuid_index_key(ent.table_uuid),
                             serialize_record(uidx), rados::percolator::AssertMode::NONE);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (!txn_err.ok()) return txn_err;
    if (r == -EEXIST) {
      return CatalogError::conflict(
          "AlreadyExistsException",
          fmt::format("Destination table '{}.{}' already exists", dst_ns_cond, dst_name));
    }
    if (r == -ENOENT) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Source table '{}.{}' does not exist", src_ns_cond, src_name));
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("RenameTable failed: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) {
      audit->table_uuid = moved_uuid;
      audit->commit_ts = stats.commit_ts;
    }
    return CatalogError::success(204);
  });
}

CatalogError CatalogService::drop_table(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    bool purge_requested,
    const std::string& expected_version_token,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  if (purge_requested) {
    return CatalogError::bad_request(
        "purgeRequested=true is not supported; drop the table without purge or use lifecycle expiration");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }

  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string ekey = entity_key(ns_levels, table_name);

    CatalogError txn_err = CatalogError::success();
    std::string dropped_uuid;
    rados::percolator::TxnStats stats;
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist eval;
          bool efound = false;
          int gr = txn.get(pool_spec_, oid, ekey, eval, efound);
          if (gr < 0) return gr;

          EntityRecord ent;
          if (efound && (!deserialize_record(eval.to_str(), ent) || ent.kind != EntityKind::TABLE)) {
            efound = false;
          }

          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesDeleteTable;
          areq.resource_arn = efound
              ? ent.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = ns_cond;
          areq.table_name = table_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (efound) areq.table_policy_json = ent.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden("Not authorized to perform s3tables:DeleteTable");
            return -EACCES;
          }

          if (!efound) {
            txn_err = CatalogError::not_found(
                "NoSuchTableException",
                fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
            return -ENOENT;
          }
          if (!expected_version_token.empty() && ent.version_token != expected_version_token) {
            txn_err = CatalogError::conflict(
                "CommitFailedException", "versionToken mismatch on DeleteTable");
            return -ESTALE;
          }
          dropped_uuid = ent.table_uuid;

          // Prerequisite 6: Abort all live streams and close all read sessions
          // for this table in the SAME Percolator transaction as the table drop.
          {
            ceph::buffer::list fval;
            bool ffound = false;
            int fr = txn.get(pool_spec_, stream_shard_oid(ent.table_uuid, 0),
                             flush_state_key(), fval, ffound);
            if (fr < 0 && fr != -ENOENT) {
              return fr;
            }
            if (fr == 0 && ffound) {
              FlushStateRecord fstate;
              try {
                auto it = fval.cbegin();
                decode(fstate, it);
              } catch (const ceph::buffer::error&) {
                fstate.num_shards = 1;
              }
              const uint32_t shards = std::max<uint32_t>(1, fstate.num_shards);
              for (uint32_t shard = 0; shard < shards; ++shard) {
                const std::string soid = stream_shard_oid(ent.table_uuid, shard);
                std::string cursor;
                while (true) {
                  std::map<std::string, ceph::bufferlist> sitems;
                  rados::percolator::ScanOptions sopts;
                  sopts.start_after = cursor;
                  sopts.max_items = 256;
                  rados::percolator::ScanResult sres;
                  int sr = txn.scan_page(pool_spec_, soid, "s/", sitems, sopts, &sres);
                  if (sr == -ENOENT) break;
                  if (sr < 0) return sr;
                  for (const auto& [sk, sbl] : sitems) {
                    StreamRecord srec;
                    try {
                      auto it = sbl.cbegin();
                      decode(srec, it);
                    } catch (const ceph::buffer::error&) {
                      continue;
                    }
                    if (srec.state != StreamState::ABORTED) {
                      srec.state = StreamState::ABORTED;
                      ceph::buffer::list enc;
                      encode(srec, enc);
                      int pr = txn.put(pool_spec_, soid, sk, std::move(enc),
                                       rados::percolator::AssertMode::EXISTS);
                      if (pr < 0) return pr;
                    }
                  }
                  if (!sres.truncated || sres.next_start_after.empty() ||
                      sres.next_start_after == cursor) {
                    break;
                  }
                  cursor = std::move(sres.next_start_after);
                }
              }
            }

            // Close all live read sessions in rs.<table_uuid>.
            const std::string rsoid = read_session_oid(ent.table_uuid);
            std::string rcursor;
            while (true) {
              std::map<std::string, ceph::bufferlist> ritems;
              rados::percolator::ScanOptions ropts;
              ropts.start_after = rcursor;
              ropts.max_items = 256;
              rados::percolator::ScanResult rres;
              int rr = txn.scan_page(pool_spec_, rsoid, "r/", ritems, ropts, &rres);
              if (rr == -ENOENT) break;
              if (rr < 0) return rr;
              for (const auto& [rk, _] : ritems) {
                int rdr = txn.del(pool_spec_, rsoid, rk, rados::percolator::AssertMode::NONE);
                if (rdr < 0) return rdr;
              }
              if (!rres.truncated || rres.next_start_after.empty() ||
                  rres.next_start_after == rcursor) {
                break;
              }
              rcursor = std::move(rres.next_start_after);
            }
          }

          int dr = txn.del(pool_spec_, oid, ekey, rados::percolator::AssertMode::EXISTS);
          if (dr < 0) return dr;
          return txn.del(pool_spec_, oid, uuid_index_key(ent.table_uuid),
                         rados::percolator::AssertMode::NONE);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")),
        {}, &stats);

    if (!txn_err.ok()) return txn_err;
    if (r == -ENOENT) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
    }
    if (r < 0) {
      return CatalogError::internal(fmt::format("DeleteTable failed: {}", cpp_strerror(-r)));
    }
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    if (audit) {
      audit->table_uuid = dropped_uuid;
      audit->commit_ts = stats.commit_ts;
    }
    return CatalogError::success(204);
  });
}

CatalogError CatalogService::get_table_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    optional_yield y,
    std::string& out_policy_json,
    AuditInfo* audit) {
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    ceph::bufferlist val;
    bool found = false;
    int r = percolator_->snapshot_get(
        pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
        entity_key(ns_levels, table_name), val, found);
    if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));

    EntityRecord ent;
    if (found && (!deserialize_record(val.to_str(), ent) || ent.kind != EntityKind::TABLE)) {
      found = false;
    }

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesGetTablePolicy;
    areq.resource_arn = found
        ? ent.table_arn
        : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.ns_name = ns_cond;
    areq.table_name = table_name;
    areq.table_bucket_policy_json = tb.policy_json;
    if (found) areq.table_policy_json = ent.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:GetTablePolicy");
    }
    if (!found) {
      return CatalogError::not_found("NoSuchTableException", "Table does not exist");
    }
    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
      audit->table_uuid = ent.table_uuid;
    }
    if (ent.policy_json.empty()) {
      return CatalogError::not_found("NotFoundException", "Table has no resource policy");
    }
    out_policy_json = ent.policy_json;
    return CatalogError::success();
  });
}

CatalogError CatalogService::put_table_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& policy_json,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    std::string perr;
    if (!validate_resource_policy_json(cct_, tb.account_id, policy_json, &perr)) {
      return CatalogError::bad_request(fmt::format("Invalid resource policy: {}", perr));
    }

    const std::string ns_cond = format_condition_namespace(ns_levels);
    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string ekey = entity_key(ns_levels, table_name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, ekey, val, found);
          if (gr < 0) return gr;
          EntityRecord cur;
          if (found && (!deserialize_record(val.to_str(), cur) || cur.kind != EntityKind::TABLE)) {
            found = false;
          }
          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesPutTablePolicy;
          areq.resource_arn = found
              ? cur.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = ns_cond;
          areq.table_name = table_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (found) areq.table_policy_json = cur.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden("Not authorized to perform s3tables:PutTablePolicy");
            return -EACCES;
          }
          if (!found) {
            txn_err = CatalogError::not_found("NoSuchTableException", "Table does not exist");
            return -ENOENT;
          }
          cur.policy_json = policy_json;
          cur.updated_at_ms = now_epoch_ms();
          if (audit) {
            audit->table_bucket = tb.name;
            audit->ns = ns_cond;
            audit->table_name = table_name;
            audit->table_uuid = cur.table_uuid;
          }
          return txn.put_str(pool_spec_, oid, ekey, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("PutTablePolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::delete_table_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string ekey = entity_key(ns_levels, table_name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, ekey, val, found);
          if (gr < 0) return gr;
          EntityRecord cur;
          if (found && (!deserialize_record(val.to_str(), cur) || cur.kind != EntityKind::TABLE)) {
            found = false;
          }
          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesDeleteTablePolicy;
          areq.resource_arn = found
              ? cur.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = ns_cond;
          areq.table_name = table_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (found) areq.table_policy_json = cur.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden("Not authorized to perform s3tables:DeleteTablePolicy");
            return -EACCES;
          }
          if (!found) {
            txn_err = CatalogError::not_found("NoSuchTableException", "Table does not exist");
            return -ENOENT;
          }
          cur.policy_json.clear();
          cur.updated_at_ms = now_epoch_ms();
          if (audit) {
            audit->table_bucket = tb.name;
            audit->ns = ns_cond;
            audit->table_name = table_name;
            audit->table_uuid = cur.table_uuid;
          }
          return txn.put_str(pool_spec_, oid, ekey, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("DeleteTablePolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(204);
  });
}

CatalogError CatalogService::get_table_credentials(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    optional_yield y,
    VendedCredentials& out_creds,
    std::string& out_location,
    AuditInfo* audit) {
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    ceph::bufferlist val;
    bool found = false;
    int r = percolator_->snapshot_get(
        pool_spec_, table_bucket_catalog_oid(tb.table_bucket_uuid),
        entity_key(ns_levels, table_name), val, found);
    if (r < 0) return CatalogError::internal(fmt::format("Read failed: {}", cpp_strerror(-r)));
    if (!found) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
    }
    EntityRecord ent;
    if (!deserialize_record(val.to_str(), ent) || ent.kind != EntityKind::TABLE) {
      return CatalogError::not_found(
          "NoSuchTableException",
          fmt::format("Table '{}.{}' does not exist", ns_cond, table_name));
    }

    if (audit) {
      audit->table_bucket = tb.name;
      audit->ns = ns_cond;
      audit->table_name = table_name;
      audit->table_uuid = ent.table_uuid;
    }

    const uint64_t ttl = cct_->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
    int cr = mint_table_credentials(
        dpp, cct_, caller, tb, ns_levels, table_name, ent, ttl, out_creds);
    if (cr == -EPERM) {
      return CatalogError::forbidden(
          "Direct S3 credential vending is disabled because column-level security "
          "or masking is active for this principal; query via ADBC Flight SQL "
          "or Arrow Flight server-mode ReadSession");
    }
    if (cr == -EACCES) {
      return CatalogError::forbidden(
          "Not authorized to perform s3tables:GetTableData or s3tables:PutTableData");
    }
    if (cr < 0) {
      return CatalogError::internal(
          fmt::format("Failed to generate vended table credentials: {}", cpp_strerror(-cr)));
    }
    out_location = ent.warehouse_location;
    return CatalogError::success(200);
  });
}

// ============================================================================
// Column-Level Security (CLS) & Masking Policy Catalog Operations
// ============================================================================

CatalogError CatalogService::get_table_cls_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    optional_yield y,
    std::string& out_cls_policy_json,
    EntityRecord& out_entity,
    TableBucketRecord& out_tb) {
  auto err = get_table_record(dpp, caller, tb_ref, ns_levels, table_name, y, out_entity, out_tb);
  if (!err.ok()) return err;
  out_cls_policy_json = out_entity.cls_policy_json;
  return CatalogError::success(200);
}

CatalogError CatalogService::put_table_cls_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& table_name,
    const std::string& cls_policy_json,
    const std::vector<std::string>& required_masking_policy_keys,
    optional_yield y,
    AuditInfo* audit) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_namespace_levels(ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  if (!validate_table_name(table_name, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    const std::string ns_cond = format_condition_namespace(ns_levels);
    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string ekey = entity_key(ns_levels, table_name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist val;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, ekey, val, found);
          if (gr < 0) return gr;
          EntityRecord cur;
          if (found && (!deserialize_record(val.to_str(), cur) || cur.kind != EntityKind::TABLE)) {
            found = false;
          }
          S3TablesAuthRequest areq;
          areq.action = rgw::IAM::s3tablesPutTablePolicy;
          areq.resource_arn = found
              ? cur.table_arn
              : make_table_arn("aws", region_, tb.account_id, tb.name, "*");
          areq.resource_owner_account_id = tb.account_id;
          areq.resource_owner = tb.owner;
          areq.ns_name = ns_cond;
          areq.table_name = table_name;
          areq.table_bucket_policy_json = tb.policy_json;
          if (found) areq.table_policy_json = cur.policy_json;
          if (!authorize_s3tables(dpp, cct_, caller, areq)) {
            txn_err = CatalogError::forbidden("Not authorized to perform s3tables:PutTablePolicy");
            return -EACCES;
          }
          if (!found) {
            txn_err = CatalogError::not_found("NoSuchTableException", "Table does not exist");
            return -ENOENT;
          }
          // Verify all referenced masking policies exist in the same Percolator txn.
          for (const auto& mp_key : required_masking_policy_keys) {
            ceph::bufferlist mp_bl;
            bool mp_found = false;
            int mr = txn.get(pool_spec_, oid, mp_key, mp_bl, mp_found);
            if (mr < 0) return mr;
            if (!mp_found) {
              txn_err = CatalogError::not_found(
                  "NoSuchMaskingPolicyException",
                  fmt::format("Masking policy '{}' does not exist", mp_key));
              return -ENOENT;
            }
          }
          cur.cls_policy_json = cls_policy_json;
          cur.updated_at_ms = now_epoch_ms();
          if (audit) {
            audit->table_bucket = tb.name;
            audit->ns = ns_cond;
            audit->table_name = table_name;
            audit->table_uuid = cur.table_uuid;
          }
          return txn.put_str(pool_spec_, oid, ekey, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("PutTableClsPolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::create_masking_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const MaskingPolicyRecord& rec,
    bool or_replace,
    bool if_not_exists,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  std::string verr;
  if (!validate_identifier_segment(rec.name, &verr)) {
    return CatalogError::bad_request(fmt::format("Invalid masking policy name: {}", verr));
  }
  if (!rec.ns_levels.empty() && !validate_namespace_levels(rec.ns_levels, &verr)) {
    return CatalogError::bad_request(verr);
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesPutTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:PutTableBucketPolicy");
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string mp_key = masking_policy_key(rec.ns_levels, rec.name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          // If scoped to a namespace, verify namespace exists.
          if (!rec.ns_levels.empty()) {
            ceph::bufferlist ns_bl;
            bool ns_found = false;
            int nr = txn.get(pool_spec_, oid, namespace_key(rec.ns_levels), ns_bl, ns_found);
            if (nr < 0) return nr;
            if (!ns_found) {
              txn_err = CatalogError::not_found(
                  "NoSuchNamespaceException",
                  fmt::format("Namespace '{}' does not exist",
                              format_condition_namespace(rec.ns_levels)));
              return -ENOENT;
            }
          }
          ceph::bufferlist cur_bl;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, mp_key, cur_bl, found);
          if (gr < 0) return gr;
          if (found && !or_replace) {
            if (if_not_exists) {
              return 0;
            }
            txn_err = CatalogError::conflict(
                "AlreadyExistsException",
                fmt::format("Masking policy '{}' already exists", rec.name));
            return -EEXIST;
          }
          MaskingPolicyRecord stored = rec;
          const uint64_t now = now_epoch_ms();
          if (found) {
            MaskingPolicyRecord old_rec;
            if (deserialize_record(cur_bl.to_str(), old_rec)) {
              stored.created_at_ms = old_rec.created_at_ms;
            } else {
              stored.created_at_ms = now;
            }
          } else {
            stored.created_at_ms = now;
          }
          stored.updated_at_ms = now;
          if (stored.created_by.empty()) {
            stored.created_by = caller.principal_arn;
          }
          return txn.put_str(
              pool_spec_, oid, mp_key, serialize_record(stored),
              found ? rados::percolator::AssertMode::EXISTS
                    : rados::percolator::AssertMode::NOT_EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("CreateMaskingPolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::alter_masking_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& policy_name,
    const std::string& new_body_expr,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesPutTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:PutTableBucketPolicy");
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string mp_key = masking_policy_key(ns_levels, policy_name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist cur_bl;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, mp_key, cur_bl, found);
          if (gr < 0) return gr;
          MaskingPolicyRecord cur;
          if (!found || !deserialize_record(cur_bl.to_str(), cur)) {
            txn_err = CatalogError::not_found(
                "NoSuchMaskingPolicyException",
                fmt::format("Masking policy '{}' does not exist", policy_name));
            return -ENOENT;
          }
          cur.body_expr = new_body_expr;
          cur.updated_at_ms = now_epoch_ms();
          return txn.put_str(pool_spec_, oid, mp_key, serialize_record(cur),
                             rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("AlterMaskingPolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(200);
  });
}

CatalogError CatalogService::drop_masking_policy(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::vector<std::string>& ns_levels,
    const std::string& policy_name,
    bool if_exists,
    optional_yield y) {
  if (!is_meta_master()) {
    return CatalogError::unavailable("Catalog writes are only allowed on the metadata master zone");
  }
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesPutTableBucketPolicy;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      return CatalogError::forbidden("Not authorized to perform s3tables:PutTableBucketPolicy");
    }

    const std::string oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
    const std::string mp_key = masking_policy_key(ns_levels, policy_name);

    CatalogError txn_err = CatalogError::success();
    int r = percolator_->run(
        [&](rados::percolator::Txn& txn) -> int {
          txn_err = CatalogError::success();
          ceph::bufferlist cur_bl;
          bool found = false;
          int gr = txn.get(pool_spec_, oid, mp_key, cur_bl, found);
          if (gr < 0) return gr;
          if (!found) {
            if (if_exists) return 0;
            txn_err = CatalogError::not_found(
                "NoSuchMaskingPolicyException",
                fmt::format("Masking policy '{}' does not exist", policy_name));
            return -ENOENT;
          }

          // Check all tables in this Table Bucket inside the same Percolator txn
          // to prevent dropping a policy still referenced by any column.
          std::string cursor;
          while (true) {
            std::map<std::string, ceph::buffer::list> page;
            rados::percolator::ScanOptions sopts;
            sopts.start_after = cursor;
            sopts.max_items = 500;
            rados::percolator::ScanResult sres;
            int sr = txn.scan_page(pool_spec_, oid, "e/", page, sopts, &sres);
            if (sr == -ENOENT) break;
            if (sr < 0) return sr;
            for (const auto& [ek, ebl] : page) {
              EntityRecord ent;
              if (!deserialize_record(ebl.to_str(), ent) || ent.cls_policy_json.empty()) {
                continue;
              }
              JSONParser cjp;
              if (!cjp.parse(ent.cls_policy_json.data(),
                             static_cast<int>(ent.cls_policy_json.size()))) {
                continue;
              }
              if (JSONObj* masks = cjp.find_obj("column_masks"); masks && masks->is_object()) {
                for (auto mit = masks->find_first(); !mit.end(); ++mit) {
                  JSONObj* mobj = *mit;
                  if (!mobj || !mobj->is_object()) continue;
                  std::string pname;
                  std::vector<std::string> pns;
                  (void)JSONDecoder::decode_json("policy_name", pname, mobj);
                  (void)JSONDecoder::decode_json("namespace", pns, mobj);
                  if (pname == policy_name && pns == ns_levels) {
                    txn_err = CatalogError::conflict(
                        "ConflictException",
                        fmt::format("Masking policy '{}' is still attached to table entity '{}'; "
                                    "UNSET MASKING POLICY before dropping",
                                    policy_name, ek));
                    return -EBUSY;
                  }
                }
              }
            }
            if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) break;
            cursor = std::move(sres.next_start_after);
          }

          return txn.del(pool_spec_, oid, mp_key, rados::percolator::AssertMode::EXISTS);
        },
        static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));

    if (!txn_err.ok()) return txn_err;
    if (r < 0) return CatalogError::internal(fmt::format("DropMaskingPolicy failed: {}", cpp_strerror(-r)));
    if (perf_) perf_->inc(l_rgw_iceberg_commits);
    return CatalogError::success(204);
  });
}

int CatalogService::load_all_masking_policies_snapshot(
    const std::string& table_bucket_uuid,
    std::vector<MaskingPolicyRecord>& out_policies) {
  out_policies.clear();
  uint64_t read_ts = 0;
  int r = percolator_->tso_client()->alloc_read_ts(read_ts);
  if (r < 0) return r;
  std::unique_ptr<rados::percolator::Txn> rtxn;
  r = percolator_->begin_read_only(rtxn, read_ts);
  if (r < 0) return r;

  const std::string oid = table_bucket_catalog_oid(table_bucket_uuid);
  std::string cursor;
  while (true) {
    std::map<std::string, ceph::buffer::list> page;
    rados::percolator::ScanOptions sopts;
    sopts.start_after = cursor;
    sopts.max_items = 500;
    rados::percolator::ScanResult sres;
    int sr = rtxn->scan_page(pool_spec_, oid, "mp/", page, sopts, &sres);
    if (sr == -ENOENT) break;
    if (sr < 0) return sr;
    for (const auto& [k, bl] : page) {
      MaskingPolicyRecord rec;
      if (deserialize_record(bl.to_str(), rec)) {
        out_policies.push_back(std::move(rec));
      }
    }
    if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) break;
    cursor = std::move(sres.next_start_after);
  }
  return 0;
}

CatalogError CatalogService::list_masking_policies(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& tb_ref,
    const std::optional<std::vector<std::string>>& ns_filter,
    optional_yield y,
    std::vector<MaskingPolicyRecord>& out_policies) {
  return offload(y, [&]() -> CatalogError {
    TableBucketRecord tb;
    auto err = resolve_table_bucket_unauth(caller, tb_ref, tb);
    if (!err.ok()) return err;

    S3TablesAuthRequest areq;
    areq.action = rgw::IAM::s3tablesListNamespaces;
    areq.resource_arn = tb.arn;
    areq.resource_owner_account_id = tb.account_id;
    areq.resource_owner = tb.owner;
    areq.table_bucket_policy_json = tb.policy_json;
    if (!authorize_s3tables(dpp, cct_, caller, areq)) {
      areq.action = rgw::IAM::s3tablesGetTableBucket;
      if (!authorize_s3tables(dpp, cct_, caller, areq)) {
        return CatalogError::forbidden("Not authorized to list masking policies in table bucket");
      }
    }

    std::vector<MaskingPolicyRecord> all;
    int r = load_all_masking_policies_snapshot(tb.table_bucket_uuid, all);
    if (r < 0) {
      return CatalogError::internal(fmt::format("ListMaskingPolicies failed: {}", cpp_strerror(-r)));
    }
    out_policies.clear();
    for (auto& rec : all) {
      if (ns_filter.has_value() && rec.ns_levels != *ns_filter) {
        continue;
      }
      out_policies.push_back(std::move(rec));
    }
    return CatalogError::success(200);
  });
}

} // namespace rgw::iceberg
