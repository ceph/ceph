// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <boost/asio/thread_pool.hpp>

#include "common/async/yield_context.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/perf_counters.h"
#include "include/rados/librados.hpp"
#include "include/rados/librados_percolator.hpp"
#include "include/rados/librados_tso.hpp"
#include "rgw_iceberg_auth.h"
#include "rgw_iceberg_gc.h"
#include "rgw_iceberg_io.h"
#include "rgw_iceberg_types.h"
#include "rgw_stream_types.h"
#include "rgw_sal_fwd.h"

namespace rgw::iceberg {

struct CatalogError {
  int http_status = 200;
  std::string error_type;
  std::string s3tables_code;
  std::string message;

  bool ok() const { return http_status >= 200 && http_status < 400; }

  static CatalogError success(int status = 200) {
    return CatalogError{status, {}, {}, {}};
  }
  static CatalogError bad_request(std::string msg) {
    return CatalogError{400, "BadRequestException", "BadRequestException", std::move(msg)};
  }
  static CatalogError forbidden(std::string msg) {
    return CatalogError{403, "ForbiddenException", "ForbiddenException", std::move(msg)};
  }
  static CatalogError not_found(std::string iceberg_type, std::string msg) {
    return CatalogError{404, std::move(iceberg_type), "NotFoundException", std::move(msg)};
  }
  static CatalogError conflict(std::string iceberg_type, std::string msg) {
    return CatalogError{409, std::move(iceberg_type), "ConflictException", std::move(msg)};
  }
  static CatalogError commit_unknown(std::string msg) {
    return CatalogError{500, "CommitStateUnknownException", "InternalServerErrorException", std::move(msg)};
  }
  static CatalogError internal(std::string msg) {
    return CatalogError{500, "InternalServerError", "InternalServerErrorException", std::move(msg)};
  }
  static CatalogError slow_down(std::string msg) {
    return CatalogError{429, "ServiceUnavailableException", "TooManyRequestsException", std::move(msg)};
  }
  static CatalogError unavailable(std::string msg) {
    return CatalogError{503, "ServiceUnavailableException", "ServiceUnavailableException", std::move(msg)};
  }
};

struct LoadTableResult {
  std::string metadata_location;
  std::string metadata_json;
  uint64_t commit_ts = 0;
  EntityRecord entity;
  TableBucketRecord table_bucket;
  std::optional<VendedCredentials> vended_credentials;
  bool not_modified = false; // 304 ETag match
};

struct CommitTableResult {
  std::string metadata_location;
  std::string metadata_json;
  uint64_t commit_ts = 0;
  EntityRecord entity;
};

// Prerequisite 4: Extra Percolator write executed atomically inside the same
// transaction as an internal table metadata commit (e.g., stream watermarks +
// flush state committed together with an Iceberg append snapshot).
struct ExtraPercolatorWrite {
  std::string pool;
  std::string oid;
  std::string key;
  ceph::buffer::list value;
  bool is_delete = false;
  rados::percolator::AssertMode assert_mode = rados::percolator::AssertMode::NONE;

  // Optional read-check before writing: read (pool, oid, key) in the same txn
  // and abort with 409 Conflict if presence or bytes differ from expected.
  bool check_existing = false;
  bool expected_found = false;
  bool check_bytes = false;
  ceph::buffer::list expected_value;
};

struct MultiTableCommitItem {
  std::vector<std::string> ns_levels;
  std::string table_name;
  std::string commit_req_json;
};

struct TableSummaryEntry {
  std::vector<std::string> ns_levels;
  std::string name;
  EntityRecord entity;
};

struct NamespacePropertiesUpdateResult {
  std::vector<std::string> updated;
  std::vector<std::string> removed;
  std::vector<std::string> missing;
};

struct AuditInfo {
  std::string table_bucket;
  std::string ns;
  std::string table_name;
  std::string table_uuid;
  uint64_t commit_ts = 0;
};

class CatalogService {
public:
  CatalogService(CephContext* cct,
                 rgw::sal::Driver* driver,
                 librados::Rados* rados,
                 std::string pool_spec,
                 std::string region,
                 std::string stream_pool_spec = {});
  ~CatalogService();

  CatalogService(const CatalogService&) = delete;
  CatalogService& operator=(const CatalogService&) = delete;

  int init();
  void shutdown();

  CephContext* cct() const { return cct_; }
  rgw::sal::Driver* driver() const { return driver_; }
  librados::Rados* rados() const { return rados_; }
  rados::percolator::Client* percolator() const { return percolator_.get(); }
  ManagedObjectStore* obj_store() const { return obj_store_.get(); }
  CatalogGcWorker* gc_worker() const { return gc_worker_.get(); }
  const std::string& pool_spec() const { return pool_spec_; }
  const std::string& stream_pool_spec() const { return stream_pool_spec_; }
  const std::string& region() const { return region_; }
  bool is_meta_master() const;

  // --- Table Bucket Operations ---
  CatalogError create_table_bucket(const DoutPrefixProvider* dpp,
                                   const CallerContext& caller,
                                   const std::string& name,
                                   optional_yield y,
                                   TableBucketRecord& out_rec);

  CatalogError get_table_bucket(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& arn_or_name,
                                optional_yield y,
                                TableBucketRecord& out_rec);

  CatalogError list_table_buckets(const DoutPrefixProvider* dpp,
                                  const CallerContext& caller,
                                  const std::string& prefix,
                                  const std::string& page_token,
                                  uint32_t max_buckets,
                                  optional_yield y,
                                  std::vector<TableBucketRecord>& out_buckets,
                                  std::string& out_next_token);

  CatalogError delete_table_bucket(const DoutPrefixProvider* dpp,
                                   const CallerContext& caller,
                                   const std::string& arn_or_name,
                                   optional_yield y);

  CatalogError get_table_bucket_policy(const DoutPrefixProvider* dpp,
                                       const CallerContext& caller,
                                       const std::string& arn_or_name,
                                       optional_yield y,
                                       std::string& out_policy_json);

  CatalogError put_table_bucket_policy(const DoutPrefixProvider* dpp,
                                       const CallerContext& caller,
                                       const std::string& arn_or_name,
                                       const std::string& policy_json,
                                       optional_yield y);

  CatalogError delete_table_bucket_policy(const DoutPrefixProvider* dpp,
                                          const CallerContext& caller,
                                          const std::string& arn_or_name,
                                          optional_yield y);

  // --- Namespace Operations ---
  CatalogError create_namespace(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& tb_ref,
                                const std::vector<std::string>& levels,
                                const std::map<std::string, std::string>& properties,
                                optional_yield y,
                                NamespaceRecord& out_rec,
                                AuditInfo* audit = nullptr);

  CatalogError get_namespace(const DoutPrefixProvider* dpp,
                             const CallerContext& caller,
                             const std::string& tb_ref,
                             const std::vector<std::string>& levels,
                             optional_yield y,
                             NamespaceRecord& out_rec,
                             AuditInfo* audit = nullptr);

  CatalogError list_namespaces(const DoutPrefixProvider* dpp,
                               const CallerContext& caller,
                               const std::string& tb_ref,
                               const std::vector<std::string>& parent_levels,
                               const std::string& prefix,
                               const std::string& page_token,
                               uint32_t page_size,
                               optional_yield y,
                               std::vector<NamespaceRecord>& out_namespaces,
                               std::string& out_next_token,
                               AuditInfo* audit = nullptr);

  CatalogError update_namespace_properties(const DoutPrefixProvider* dpp,
                                           const CallerContext& caller,
                                           const std::string& tb_ref,
                                           const std::vector<std::string>& levels,
                                           const std::vector<std::string>& removals,
                                           const std::map<std::string, std::string>& updates,
                                           optional_yield y,
                                           NamespacePropertiesUpdateResult& out_res,
                                           AuditInfo* audit = nullptr);

  CatalogError delete_namespace(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& tb_ref,
                                const std::vector<std::string>& levels,
                                optional_yield y,
                                AuditInfo* audit = nullptr);

  // --- Table Operations ---
  CatalogError create_table_iceberg(const DoutPrefixProvider* dpp,
                                    const CallerContext& caller,
                                    const std::string& tb_ref,
                                    const std::vector<std::string>& ns_levels,
                                    const std::string& create_req_json,
                                    bool stage_create,
                                    bool want_vended_creds,
                                    optional_yield y,
                                    LoadTableResult& out_res,
                                    AuditInfo* audit = nullptr);

  CatalogError create_table_s3tables(const DoutPrefixProvider* dpp,
                                     const CallerContext& caller,
                                     const std::string& tb_ref,
                                     const std::vector<std::string>& ns_levels,
                                     const std::string& table_name,
                                     const std::string& format,
                                     const std::string& s3tables_metadata_json,
                                     optional_yield y,
                                     EntityRecord& out_rec,
                                     AuditInfo* audit = nullptr);

  CatalogError load_table(const DoutPrefixProvider* dpp,
                          const CallerContext& caller,
                          const std::string& tb_ref,
                          const std::vector<std::string>& ns_levels,
                          const std::string& table_name,
                          const std::string& snapshots_mode,
                          const std::string& if_none_match,
                          bool want_vended_creds,
                          optional_yield y,
                          LoadTableResult& out_res,
                          AuditInfo* audit = nullptr);

  CatalogError get_table_record(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& tb_ref,
                                const std::vector<std::string>& ns_levels,
                                const std::string& table_name,
                                optional_yield y,
                                EntityRecord& out_entity,
                                TableBucketRecord& out_tb,
                                AuditInfo* audit = nullptr);

  CatalogError get_table_by_arn(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& table_arn,
                                optional_yield y,
                                TableSummaryEntry& out_entry,
                                TableBucketRecord& out_tb,
                                AuditInfo* audit = nullptr);

  CatalogError list_tables(const DoutPrefixProvider* dpp,
                           const CallerContext& caller,
                           const std::string& tb_ref,
                           const std::optional<std::vector<std::string>>& ns_levels,
                           const std::string& prefix,
                           const std::string& page_token,
                           uint32_t page_size,
                           optional_yield y,
                           std::vector<TableSummaryEntry>& out_tables,
                           std::string& out_next_token,
                           AuditInfo* audit = nullptr);

  CatalogError commit_table(const DoutPrefixProvider* dpp,
                            const CallerContext& caller,
                            const std::string& tb_ref,
                            const std::vector<std::string>& ns_levels,
                            const std::string& table_name,
                            const std::string& commit_req_json,
                            optional_yield y,
                            CommitTableResult& out_res,
                            AuditInfo* audit = nullptr);

  // Prerequisite 4: Internal commit entry point for flusher/system callers.
  // Runs Iceberg requirements + updates, writes the new metadata file, and
  // commits both the table pointer and all `extra_writes` in ONE Percolator
  // transaction. Returns commit_ts in out_res.commit_ts and the authoritative
  // TxnOutcome (after resolve_txn_status if initially UNKNOWN).
  CatalogError commit_table_internal(const DoutPrefixProvider* dpp,
                                     const std::string& table_bucket_uuid,
                                     const std::string& tenant,
                                     const std::string& backing_bucket_name,
                                     const std::vector<std::string>& ns_levels,
                                     const std::string& table_name,
                                     const std::string& commit_req_json,
                                     const std::vector<ExtraPercolatorWrite>& extra_writes,
                                     optional_yield y,
                                     CommitTableResult& out_res,
                                     rados::percolator::TxnOutcome* out_outcome = nullptr);

  CatalogError commit_transaction(const DoutPrefixProvider* dpp,
                                  const CallerContext& caller,
                                  const std::string& tb_ref,
                                  const std::vector<MultiTableCommitItem>& items,
                                  optional_yield y,
                                  AuditInfo* audit = nullptr);

  CatalogError update_table_metadata_location(const DoutPrefixProvider* dpp,
                                              const CallerContext& caller,
                                              const std::string& tb_ref,
                                              const std::vector<std::string>& ns_levels,
                                              const std::string& table_name,
                                              const std::string& version_token,
                                              const std::string& new_metadata_location,
                                              optional_yield y,
                                              EntityRecord& out_rec,
                                              AuditInfo* audit = nullptr);

  CatalogError rename_table(const DoutPrefixProvider* dpp,
                            const CallerContext& caller,
                            const std::string& tb_ref,
                            const std::vector<std::string>& src_ns,
                            const std::string& src_name,
                            const std::vector<std::string>& dst_ns,
                            const std::string& dst_name,
                            const std::string& expected_version_token,
                            optional_yield y,
                            AuditInfo* audit = nullptr);

  CatalogError drop_table(const DoutPrefixProvider* dpp,
                          const CallerContext& caller,
                          const std::string& tb_ref,
                          const std::vector<std::string>& ns_levels,
                          const std::string& table_name,
                          bool purge_requested,
                          const std::string& expected_version_token,
                          optional_yield y,
                          AuditInfo* audit = nullptr);

  CatalogError get_table_policy(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& tb_ref,
                                const std::vector<std::string>& ns_levels,
                                const std::string& table_name,
                                optional_yield y,
                                std::string& out_policy_json,
                                AuditInfo* audit = nullptr);

  CatalogError put_table_policy(const DoutPrefixProvider* dpp,
                                const CallerContext& caller,
                                const std::string& tb_ref,
                                const std::vector<std::string>& ns_levels,
                                const std::string& table_name,
                                const std::string& policy_json,
                                optional_yield y,
                                AuditInfo* audit = nullptr);

  CatalogError delete_table_policy(const DoutPrefixProvider* dpp,
                                   const CallerContext& caller,
                                   const std::string& tb_ref,
                                   const std::vector<std::string>& ns_levels,
                                   const std::string& table_name,
                                   optional_yield y,
                                   AuditInfo* audit = nullptr);

  CatalogError get_table_credentials(const DoutPrefixProvider* dpp,
                                     const CallerContext& caller,
                                     const std::string& tb_ref,
                                     const std::vector<std::string>& ns_levels,
                                     const std::string& table_name,
                                     optional_yield y,
                                     VendedCredentials& out_creds,
                                     std::string& out_location,
                                     AuditInfo* audit = nullptr);

  // --- Column-Level Security (CLS) & Masking Policy Operations ---
  CatalogError get_table_cls_policy(const DoutPrefixProvider* dpp,
                                    const CallerContext& caller,
                                    const std::string& tb_ref,
                                    const std::vector<std::string>& ns_levels,
                                    const std::string& table_name,
                                    optional_yield y,
                                    std::string& out_cls_policy_json,
                                    EntityRecord& out_entity,
                                    TableBucketRecord& out_tb);

  CatalogError put_table_cls_policy(const DoutPrefixProvider* dpp,
                                    const CallerContext& caller,
                                    const std::string& tb_ref,
                                    const std::vector<std::string>& ns_levels,
                                    const std::string& table_name,
                                    const std::string& cls_policy_json,
                                    const std::vector<std::string>& required_masking_policy_keys,
                                    optional_yield y,
                                    AuditInfo* audit = nullptr);

  CatalogError create_masking_policy(const DoutPrefixProvider* dpp,
                                     const CallerContext& caller,
                                     const std::string& tb_ref,
                                     const MaskingPolicyRecord& rec,
                                     bool or_replace,
                                     bool if_not_exists,
                                     optional_yield y);

  CatalogError alter_masking_policy(const DoutPrefixProvider* dpp,
                                    const CallerContext& caller,
                                    const std::string& tb_ref,
                                    const std::vector<std::string>& ns_levels,
                                    const std::string& policy_name,
                                    const std::string& new_body_expr,
                                    optional_yield y);

  CatalogError drop_masking_policy(const DoutPrefixProvider* dpp,
                                   const CallerContext& caller,
                                   const std::string& tb_ref,
                                   const std::vector<std::string>& ns_levels,
                                   const std::string& policy_name,
                                   bool if_exists,
                                   optional_yield y);

  CatalogError list_masking_policies(const DoutPrefixProvider* dpp,
                                     const CallerContext& caller,
                                     const std::string& tb_ref,
                                     const std::optional<std::vector<std::string>>& ns_filter,
                                     optional_yield y,
                                     std::vector<MaskingPolicyRecord>& out_policies);

  // Internal helper: load all masking policy definitions in a Table Bucket
  // at the current snapshot (used by Flight SQL & StreamManager).
  int load_all_masking_policies_snapshot(const std::string& table_bucket_uuid,
                                         std::vector<MaskingPolicyRecord>& out_policies);

  // Trigger a synchronous GC pass (primarily for testing / admin).
  int run_gc_once(uint64_t* out_removed = nullptr);

  // Global accessor initialized by AppMain (nullptr if disabled).
  static CatalogService* instance();
  static void set_instance(CatalogService* inst);

private:
  // Resolve a Table Bucket ARN or caller-scoped bucket name without authorizing.
  CatalogError resolve_table_bucket_unauth(const CallerContext& caller,
                                           const std::string& arn_or_name,
                                           TableBucketRecord& out_rec);

  // Tombstone-safe check: returns true if ANY live key exists under `prefix`.
  int has_any_live_key(rados::percolator::Txn& txn,
                       const std::string& oid,
                       const std::string& prefix,
                       bool& out_has_any);

  // Prerequisite 5: Returns true if table_uuid has any OPEN stream or any
  // uncommitted FINALIZED pending stream across its state shards.
  int table_has_active_streams(rados::percolator::Txn& txn,
                               const std::string& table_uuid,
                               bool& out_has_active);

  // Check if a page token read_ts is still valid against GC safe_point.
  CatalogError validate_page_token_ts(uint64_t read_ts);

  // Offload blocking Percolator/SAL work onto worker_pool_, suspending Beast coroutine if y active.
  template <typename Fn>
  CatalogError offload(optional_yield y, Fn&& fn);

  void init_perf_counters();
  void destroy_perf_counters();

  CephContext* cct_;
  rgw::sal::Driver* driver_;
  librados::Rados* rados_;
  std::string pool_spec_;
  std::string stream_pool_spec_;
  std::string region_;

  std::unique_ptr<rados::tso::Server> embedded_tso_;
  std::unique_ptr<rados::tso::Client> tso_client_;
  std::unique_ptr<rados::percolator::Client> percolator_;
  std::unique_ptr<ManagedObjectStore> obj_store_;
  std::unique_ptr<CatalogGcWorker> gc_worker_;

  std::unique_ptr<boost::asio::thread_pool> worker_pool_;
  uint32_t max_concurrent_ = 128;
  std::atomic<uint32_t> inflight_{0};
  std::atomic<bool> initialized_{false};

  PerfCounters* perf_ = nullptr;
};

} // namespace rgw::iceberg
