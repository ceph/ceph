// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/perf_counters.h"
#include "include/rados/librados.hpp"
#include "include/rados/librados_percolator.hpp"
#include "rgw_iceberg_auth.h"
#include "rgw_iceberg_catalog.h"
#include "rgw_stream_types.h"

namespace rgw::iceberg {

// PerfCounters group `rgw_stream` per spec.
enum {
  l_rgw_stream_first = 491000,
  l_rgw_stream_appends,
  l_rgw_stream_append_bytes,
  l_rgw_stream_duplicates,
  l_rgw_stream_reconciles,
  l_rgw_stream_flush_cycles,
  l_rgw_stream_flush_rows,
  l_rgw_stream_flush_conflicts,
  l_rgw_stream_flush_unknown,
  l_rgw_stream_segments_deleted,
  l_rgw_stream_read_sessions,
  l_rgw_stream_feed_resolved_lag_ms,
  l_rgw_stream_last,
};

// Error codes mapped directly to gRPC statuses in the Rust Flight handler.
struct StreamError {
  int grpc_code = 0; // 0=OK, 3=INVALID_ARGUMENT, 5=NOT_FOUND, 6=ALREADY_EXISTS,
                     // 7=PERMISSION_DENIED, 8=RESOURCE_EXHAUSTED, 9=FAILED_PRECONDITION,
                     // 10=ABORTED, 11=OUT_OF_RANGE, 12=UNIMPLEMENTED, 13=INTERNAL, 2=UNKNOWN
  std::string error_type;
  std::string message;
  uint64_t next_offset = 0; // populated on ALREADY_EXISTS

  bool ok() const { return grpc_code == 0; }

  static StreamError success() { return StreamError{0, {}, {}, 0}; }
  static StreamError invalid_arg(std::string m) { return StreamError{3, "InvalidArgument", std::move(m), 0}; }
  static StreamError not_found(std::string m) { return StreamError{5, "NotFound", std::move(m), 0}; }
  static StreamError already_exists(std::string m, uint64_t next_ofs) {
    return StreamError{6, "AlreadyExists", std::move(m), next_ofs};
  }
  static StreamError permission_denied(std::string m) { return StreamError{7, "PermissionDenied", std::move(m), 0}; }
  static StreamError resource_exhausted(std::string m) { return StreamError{8, "ResourceExhausted", std::move(m), 0}; }
  static StreamError failed_precondition(std::string m) { return StreamError{9, "FailedPrecondition", std::move(m), 0}; }
  static StreamError aborted(std::string m) { return StreamError{10, "Aborted", std::move(m), 0}; }
  static StreamError out_of_range(std::string m) { return StreamError{11, "OutOfRange", std::move(m), 0}; }
  static StreamError unimplemented(std::string m) { return StreamError{12, "Unimplemented", std::move(m), 0}; }
  static StreamError internal(std::string m) { return StreamError{13, "Internal", std::move(m), 0}; }
  static StreamError unknown(std::string m) { return StreamError{2, "Unknown", std::move(m), 0}; }
};

struct CreateWriteStreamResult {
  std::string stream_id;
  std::string table_uuid;
  int32_t schema_id = 0;
  std::string arrow_schema_ipc;
  StreamType type = StreamType::COMMITTED;
};

struct GetWriteStreamResult {
  std::string stream_id;
  std::string table_uuid;
  StreamType type = StreamType::COMMITTED;
  StreamState state = StreamState::OPEN;
  int32_t schema_id = 0;
  std::string arrow_schema_ipc;
  uint64_t next_offset = 0;
  uint64_t visible_rows = 0;
  uint64_t final_rows = 0;
};

struct AppendFrameResult {
  uint64_t offset = 0;
  uint64_t rows = 0;
  uint64_t commit_ts = 0; // 0 for PENDING / BUFFERED
  bool has_commit_ts = false;
};

struct StreamTailSlice {
  std::string stream_id;
  std::string arrow_schema_ipc;
  uint64_t start_row = 0;
  uint64_t end_row = 0;
  std::vector<std::string> segment_oids;
  std::vector<uint64_t> segment_byte_limits; // 0 => read full segment
};

struct ReadSessionPlanState {
  std::string session_id;
  std::string table_uuid;
  std::string table_bucket_uuid;
  std::string owner_account_id;
  std::string tenant;
  std::string backing_bucket_name;
  uint64_t read_ts = 0;
  uint64_t expires_ms = 0;
  std::string metadata_json;
  std::string cls_policy_json;
  std::vector<MaskingPolicyRecord> masking_policies;
  std::vector<StreamTailSlice> tail_slices;
};

struct ChangeFeedInitState {
  std::string table_uuid;
  std::string owner_account_id;
  uint32_t num_shards = 8;
  uint64_t start_ts = 0;
  std::string metadata_json;
  std::string cls_policy_json;
  std::vector<MaskingPolicyRecord> masking_policies;
};

struct ChangeFeedEvent {
  uint64_t commit_ts = 0;
  std::string stream_id;
  std::string arrow_schema_ipc;
  uint64_t first_row = 0;
  uint64_t end_row = 0;
  std::vector<std::string> segment_oids;
  std::vector<uint64_t> segment_byte_limits;
};

struct ChangeFeedPollState {
  uint64_t resolved_ts = 0;
  std::vector<ChangeFeedEvent> events;
  std::map<std::string, uint64_t> stream_prev_rows;
};

struct TableRefInput {
  std::string table_arn;
  std::string table_bucket_arn;
  std::vector<std::string> ns_levels;
  std::string table_name;
};

class StreamManager {
public:
  StreamManager(CephContext* cct, CatalogService* catalog);
  ~StreamManager();

  StreamManager(const StreamManager&) = delete;
  StreamManager& operator=(const StreamManager&) = delete;

  int init();
  void shutdown();

  PerfCounters* perf() const { return perf_; }
  CatalogService* catalog() const { return catalog_; }
  const std::string& catalog_pool_spec() const { return catalog_->pool_spec(); }
  const std::string& stream_pool_spec() const { return stream_pool_spec_; }

  // Open RADOS IoCtx handles for catalog pool (Percolator/OMAP) and stream segment pool.
  int open_catalog_ioctx(librados::IoCtx& ioctx) const;
  int open_stream_ioctx(librados::IoCtx& ioctx) const;

  // Resolve a table identifier (either table ARN or table bucket + ns + name)
  // and authorize `action` (e.g. s3tablesPutTableData or s3tablesGetTableData).
  StreamError resolve_and_authorize_table(const DoutPrefixProvider* dpp,
                                          const CallerContext& caller,
                                          const TableRefInput& ref,
                                          uint64_t iam_action,
                                          TableBucketRecord& out_tb,
                                          EntityRecord& out_ent,
                                          std::vector<std::string>& out_ns,
                                          std::string& out_name);

  // ---- Write Stream Operations (S1 + S3) ----
  StreamError create_write_stream(const DoutPrefixProvider* dpp,
                                  const CallerContext& caller,
                                  const TableRefInput& table_ref,
                                  StreamType type,
                                  CreateWriteStreamResult& out_res);

  StreamError get_write_stream(const DoutPrefixProvider* dpp,
                               const CallerContext& caller,
                               const std::string& stream_id,
                               GetWriteStreamResult& out_res);

  // Append a pre-encoded CSEG frame to `stream_id`.
  // For DEFAULT streams, `has_offset` is false and the server assigns `offset`.
  // `frame_builder` is called with the resolved `offset` and `schema_id` so the
  // CSEG header carries the exact assigned `first_row` even for DEFAULT streams!
  StreamError append_frame(const DoutPrefixProvider* dpp,
                           const CallerContext& caller,
                           const std::string& stream_id,
                           bool has_offset,
                           uint64_t expected_offset,
                           uint32_t row_count,
                           const std::string& frame_bytes,
                           AppendFrameResult& out_res);

  StreamError finalize_write_stream(const DoutPrefixProvider* dpp,
                                    const CallerContext& caller,
                                    const std::string& stream_id,
                                    uint64_t& out_final_rows);

  StreamError abort_write_stream(const DoutPrefixProvider* dpp,
                                 const CallerContext& caller,
                                 const std::string& stream_id);

  // S3: BUFFERED stream FlushRows
  StreamError flush_rows(const DoutPrefixProvider* dpp,
                         const CallerContext& caller,
                         const std::string& stream_id,
                         uint64_t offset,
                         uint64_t& out_visible_rows,
                         uint64_t& out_commit_ts);

  // S3: PENDING streams BatchCommitWriteStreams (atomic across streams and tables)
  StreamError batch_commit_write_streams(const DoutPrefixProvider* dpp,
                                         const CallerContext& caller,
                                         const std::vector<std::string>& stream_ids,
                                         uint64_t& out_commit_ts);

  // ---- Segment I/O helpers (used by Flusher, Read Sessions, and Change Feed) ----
  int read_segment_bytes(const std::string& seg_oid,
                         uint64_t byte_limit,
                         std::string& out_bytes) const;
  int read_segment_range(const std::string& seg_oid,
                         uint64_t offset,
                         uint64_t length,
                         std::string& out_bytes) const;
  int remove_segment_object(const std::string& seg_oid) const;
  int read_segment_xattrs(librados::IoCtx& stream_ioctx,
                          const std::string& seg_oid,
                          uint64_t& out_rows,
                          uint64_t& out_bytes) const;

  // Mark a table active in `streams.active` OMAP (best-effort hint for flusher).
  void mark_table_active(const std::string& table_uuid, uint64_t ts_ms) const;
  void unmark_table_active(const std::string& table_uuid) const;

  // ---- Read Session Operations (S2) ----
  StreamError create_read_session(const DoutPrefixProvider* dpp,
                                  const CallerContext& caller,
                                  const TableRefInput& table_ref,
                                  uint64_t requested_read_ts,
                                  const std::vector<std::string>& columns,
                                  const std::string& filter,
                                  ReadSessionPlanState& out_plan);

  StreamError validate_read_session(const std::string& session_id,
                                    const std::string& expected_principal,
                                    ReadSessionRecord& out_rec);

  StreamError renew_read_session(const CallerContext& caller,
                                 const std::string& session_id,
                                 uint64_t& out_new_expires_ms);

  StreamError close_read_session(const CallerContext& caller,
                                 const std::string& session_id);

  // ---- Change Feed Operations (S4) ----
  StreamError init_change_feed(const DoutPrefixProvider* dpp,
                               const CallerContext& caller,
                               const TableRefInput& table_ref,
                               uint64_t start_ts,
                               ChangeFeedInitState& out_init);

  StreamError poll_change_feed(const std::string& table_uuid,
                               uint32_t num_shards,
                               uint64_t prev_resolved_ts,
                               const std::map<std::string, uint64_t>& known_stream_rows,
                               ChangeFeedPollState& out_poll);

  // Parse self-describing stream_id (`s1.<table_uuid>.<hex>`) or session_id (`rs1.<table_uuid>.<hex>`).
  static bool parse_stream_id(std::string_view stream_id, std::string& out_table_uuid);
  static bool parse_session_id(std::string_view session_id, std::string& out_table_uuid);

  // Fetch fixed num_shards for a table (cached in memory once observed).
  int get_table_num_shards(const std::string& table_uuid, uint32_t& out_shards);

  // Determine canonical principal string from CallerContext.
  static std::string caller_principal_id(const CallerContext& caller);

  // Test-only fault-injection helper (checked only when env RGW_STREAM_FAULT_POINT is set).
  static void maybe_inject_fault(const char* point);

private:
  void init_perf_counters();
  void destroy_perf_counters();
  std::mutex& stream_mutex_for(const std::string& stream_id);
  int ensure_flush_state(const TableBucketRecord& tb,
                         const EntityRecord& ent,
                         uint32_t& out_num_shards);
  int create_segment_exclusive(librados::IoCtx& stream_ioctx,
                               const std::string& seg_oid,
                               uint64_t initial_rows) const;

  CephContext* cct_;
  CatalogService* catalog_;
  std::string stream_pool_spec_;
  PerfCounters* perf_ = nullptr;

  std::atomic<uint64_t> open_streams_{0};
  std::atomic<uint64_t> inflight_bytes_{0};

  static constexpr size_t kStreamLockStripes = 256;
  std::array<std::mutex, kStreamLockStripes> stream_locks_;

  std::mutex shard_cache_mu_;
  std::unordered_map<std::string, uint32_t> table_shards_cache_;
};

} // namespace rgw::iceberg
