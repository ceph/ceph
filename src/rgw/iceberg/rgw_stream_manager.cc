// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_stream_manager.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fmt/format.h>
#include <set>
#include <signal.h>
#include <thread>
#include <unistd.h>

#include "common/dout.h"
#include "common/errno.h"
#include "common/perf_counters_collection.h"
#include "rgw_iceberg_ffi.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

void split_pool_spec(const std::string& spec,
                     std::string& pool_name,
                     std::string& ns_name) {
  auto pos = spec.find(':');
  if (pos == std::string::npos) {
    pool_name = spec;
    ns_name.clear();
  } else {
    pool_name = spec.substr(0, pos);
    ns_name = spec.substr(pos + 1);
  }
}

ceph::buffer::list encode_u64_le(uint64_t v) {
  uint8_t b[8] = {
      static_cast<uint8_t>(v & 0xFFULL),
      static_cast<uint8_t>((v >> 8) & 0xFFULL),
      static_cast<uint8_t>((v >> 16) & 0xFFULL),
      static_cast<uint8_t>((v >> 24) & 0xFFULL),
      static_cast<uint8_t>((v >> 32) & 0xFFULL),
      static_cast<uint8_t>((v >> 40) & 0xFFULL),
      static_cast<uint8_t>((v >> 48) & 0xFFULL),
      static_cast<uint8_t>((v >> 56) & 0xFFULL),
  };
  ceph::buffer::list bl;
  bl.append(reinterpret_cast<const char*>(b), 8);
  return bl;
}

bool decode_u64_le(const ceph::buffer::list& bl, uint64_t& out) {
  if (bl.length() != 8) {
    return false;
  }
  uint8_t b[8];
  auto it = bl.cbegin();
  it.copy(8, reinterpret_cast<char*>(b));
  out = static_cast<uint64_t>(b[0]) |
        (static_cast<uint64_t>(b[1]) << 8) |
        (static_cast<uint64_t>(b[2]) << 16) |
        (static_cast<uint64_t>(b[3]) << 24) |
        (static_cast<uint64_t>(b[4]) << 32) |
        (static_cast<uint64_t>(b[5]) << 40) |
        (static_cast<uint64_t>(b[6]) << 48) |
        (static_cast<uint64_t>(b[7]) << 56);
  return true;
}

template <typename T>
ceph::buffer::list encode_rec(const T& rec) {
  ceph::buffer::list bl;
  encode(rec, bl);
  return bl;
}

template <typename T>
bool decode_rec(const ceph::buffer::list& bl, T& out) {
  try {
    auto it = bl.cbegin();
    decode(out, it);
    return true;
  } catch (const ceph::buffer::error&) {
    return false;
  }
}

void patch_frame_first_row(std::string& frame, uint64_t first_row) {
  if (frame.size() < 32) return;
  uint8_t b[8] = {
      static_cast<uint8_t>(first_row & 0xFFULL),
      static_cast<uint8_t>((first_row >> 8) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 16) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 24) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 32) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 40) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 48) & 0xFFULL),
      static_cast<uint8_t>((first_row >> 56) & 0xFFULL),
  };
  std::memcpy(frame.data() + 8, b, 8);
}

StreamError catalog_err_to_stream(const CatalogError& err) {
  switch (err.http_status) {
    case 400: return StreamError::invalid_arg(err.message);
    case 403: return StreamError::permission_denied(err.message);
    case 404: return StreamError::not_found(err.message);
    case 409: return StreamError::aborted(err.message);
    case 429:
    case 503: return StreamError::resource_exhausted(err.message);
    default:  return StreamError::internal(err.message);
  }
}

} // anonymous namespace

StreamManager::StreamManager(CephContext* cct, CatalogService* catalog)
    : cct_(cct), catalog_(catalog) {}

StreamManager::~StreamManager() {
  shutdown();
}

void StreamManager::init_perf_counters() {
  if (!cct_ || perf_) {
    return;
  }
  PerfCountersBuilder plb(cct_, "rgw_stream", l_rgw_stream_first, l_rgw_stream_last);
  plb.add_u64_counter(l_rgw_stream_appends, "appends", "Total streaming append frames committed");
  plb.add_u64_counter(l_rgw_stream_append_bytes, "append_bytes", "Total streaming append frame bytes");
  plb.add_u64_counter(l_rgw_stream_duplicates, "duplicates", "Duplicate streaming append retries rejected with ALREADY_EXISTS");
  plb.add_u64_counter(l_rgw_stream_reconciles, "reconciles", "Segment crash-recovery truncations reconciled");
  plb.add_u64_counter(l_rgw_stream_flush_cycles, "flush_cycles", "Completed table flush cycles");
  plb.add_u64_counter(l_rgw_stream_flush_rows, "flush_rows", "Total rows flushed from segments to Parquet");
  plb.add_u64_counter(l_rgw_stream_flush_conflicts, "flush_conflicts", "Flush commit conflicts rebased");
  plb.add_u64_counter(l_rgw_stream_flush_unknown, "flush_unknown", "Flush commits left in UNKNOWN state");
  plb.add_u64_counter(l_rgw_stream_segments_deleted, "segments_deleted", "RADOS stream segment objects deleted by GC");
  plb.add_u64(l_rgw_stream_read_sessions, "read_sessions", "Active streaming read sessions");
  plb.add_u64(l_rgw_stream_feed_resolved_lag_ms, "feed_resolved_lag_ms", "Change feed resolved timestamp lag in milliseconds");
  perf_ = plb.create_perf_counters();
  cct_->get_perfcounters_collection()->add(perf_);
}

void StreamManager::destroy_perf_counters() {
  if (cct_ && perf_) {
    cct_->get_perfcounters_collection()->remove(perf_);
    delete perf_;
    perf_ = nullptr;
  }
}

int StreamManager::init() {
  if (!cct_ || !catalog_ || !catalog_->rados() || !catalog_->percolator()) {
    return -EINVAL;
  }
  init_perf_counters();

  stream_pool_spec_ = catalog_->stream_pool_spec();
  if (stream_pool_spec_.empty()) {
    std::string cat_pool, cat_ns;
    split_pool_spec(catalog_->pool_spec(), cat_pool, cat_ns);
    // Derive `<zone>.rgw.s3tables.streams` from `<zone>.rgw.meta` if available.
    auto pos = cat_pool.find(".rgw.");
    if (pos != std::string::npos) {
      stream_pool_spec_ = cat_pool.substr(0, pos) + ".rgw.s3tables.streams";
    } else {
      stream_pool_spec_ = cat_pool;
    }
  }

  // Ensure the stream segment pool exists (auto-create if possible in dev/test clusters).
  std::string pool, ns;
  split_pool_spec(stream_pool_spec_, pool, ns);
  librados::IoCtx test_io;
  int r = catalog_->rados()->ioctx_create(pool.c_str(), test_io);
  if (r == -ENOENT) {
    int cr = catalog_->rados()->pool_create(pool.c_str());
    if (cr == 0 || cr == -EEXIST) {
      r = catalog_->rados()->ioctx_create(pool.c_str(), test_io);
      if (r == 0) {
        (void)test_io.application_enable("rgw", true);
      }
    }
  }
  if (r < 0) {
    ldout(cct_, 2) << "rgw_stream: warning: stream pool '" << stream_pool_spec_
                   << "' not yet accessible: " << cpp_strerror(-r) << dendl;
  }
  return 0;
}

void StreamManager::shutdown() {
  destroy_perf_counters();
}

int StreamManager::open_catalog_ioctx(librados::IoCtx& ioctx) const {
  if (!catalog_ || !catalog_->rados()) {
    return -EINVAL;
  }
  std::string pool, ns;
  split_pool_spec(catalog_->pool_spec(), pool, ns);
  int r = catalog_->rados()->ioctx_create(pool.c_str(), ioctx);
  if (r < 0) {
    return r;
  }
  if (!ns.empty()) {
    ioctx.set_namespace(ns);
  }
  return 0;
}

int StreamManager::open_stream_ioctx(librados::IoCtx& ioctx) const {
  if (!catalog_ || !catalog_->rados()) {
    return -EINVAL;
  }
  std::string pool, ns;
  split_pool_spec(stream_pool_spec_, pool, ns);
  int r = catalog_->rados()->ioctx_create(pool.c_str(), ioctx);
  if (r < 0) {
    return r;
  }
  if (!ns.empty()) {
    ioctx.set_namespace(ns);
  }
  return 0;
}

std::mutex& StreamManager::stream_mutex_for(const std::string& stream_id) {
  uint32_t h = stream_shard_for(stream_id, static_cast<uint32_t>(kStreamLockStripes));
  return stream_locks_[h];
}

std::string StreamManager::caller_principal_id(const CallerContext& caller) {
  if (!caller.principal_arn.empty()) {
    return caller.principal_arn;
  }
  if (!caller.account_id.empty()) {
    return "account:" + caller.account_id;
  }
  return to_string(caller.owner);
}

bool StreamManager::parse_stream_id(std::string_view stream_id, std::string& out_table_uuid) {
  // Format: s1.<table_uuid>.<hex>
  if (!stream_id.starts_with("s1.")) {
    return false;
  }
  std::string_view rest = stream_id.substr(3);
  auto dot = rest.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot + 1 >= rest.size()) {
    return false;
  }
  out_table_uuid = std::string(rest.substr(0, dot));
  return true;
}

bool StreamManager::parse_session_id(std::string_view session_id, std::string& out_table_uuid) {
  // Format: rs1.<table_uuid>.<hex>
  if (!session_id.starts_with("rs1.")) {
    return false;
  }
  std::string_view rest = session_id.substr(4);
  auto dot = rest.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot + 1 >= rest.size()) {
    return false;
  }
  out_table_uuid = std::string(rest.substr(0, dot));
  return true;
}

void StreamManager::maybe_inject_fault(const char* point) {
  const char* env = std::getenv("RGW_STREAM_FAULT_POINT");
  if (!env || !*env) {
    return;
  }
  if (std::strcmp(env, point) == 0) {
    // One-shot kill -9 for crash-recovery testing when the test harness requests it.
    ::kill(::getpid(), SIGKILL);
  }
}

void StreamManager::mark_table_active(const std::string& table_uuid, uint64_t ts_ms) const {
  librados::IoCtx ioctx;
  if (open_catalog_ioctx(ioctx) < 0) {
    return;
  }
  std::map<std::string, ceph::buffer::list> kv;
  kv[table_uuid] = encode_u64_le(ts_ms);
  (void)ioctx.omap_set(STREAMS_ACTIVE_OID, kv);
}

void StreamManager::unmark_table_active(const std::string& table_uuid) const {
  librados::IoCtx ioctx;
  if (open_catalog_ioctx(ioctx) < 0) {
    return;
  }
  std::set<std::string> keys{table_uuid};
  (void)ioctx.omap_rm_keys(STREAMS_ACTIVE_OID, keys);
}

int StreamManager::get_table_num_shards(const std::string& table_uuid, uint32_t& out_shards) {
  {
    std::lock_guard lk(shard_cache_mu_);
    auto it = table_shards_cache_.find(table_uuid);
    if (it != table_shards_cache_.end()) {
      out_shards = it->second;
      return 0;
    }
  }
  ceph::buffer::list fval;
  bool found = false;
  int r = catalog_->percolator()->snapshot_get(
      catalog_pool_spec(), stream_shard_oid(table_uuid, 0), flush_state_key(), fval, found);
  if (r == -ENOENT || (r == 0 && !found)) {
    return -ENOENT;
  }
  if (r < 0) {
    return r;
  }
  FlushStateRecord fstate;
  if (!decode_rec(fval, fstate)) {
    return -EIO;
  }
  out_shards = std::max<uint32_t>(1, fstate.num_shards);
  {
    std::lock_guard lk(shard_cache_mu_);
    table_shards_cache_[table_uuid] = out_shards;
  }
  return 0;
}

int StreamManager::ensure_flush_state(const TableBucketRecord& tb,
                                      const EntityRecord& ent,
                                      uint32_t& out_num_shards) {
  int r = get_table_num_shards(ent.table_uuid, out_num_shards);
  if (r == 0) {
    return 0;
  }
  if (r != -ENOENT) {
    return r;
  }

  const uint32_t configured_shards = std::max<uint32_t>(
      1, static_cast<uint32_t>(cct_->_conf.get_val<uint64_t>("rgw_stream_state_shards")));
  const std::string oid0 = stream_shard_oid(ent.table_uuid, 0);

  for (int attempt = 0; attempt < 8; ++attempt) {
    std::unique_ptr<rados::percolator::Txn> txn;
    r = catalog_->percolator()->begin(txn);
    if (r < 0) return r;

    ceph::buffer::list fval;
    bool found = false;
    r = txn->get(catalog_pool_spec(), oid0, flush_state_key(), fval, found);
    if (r == -ENOENT) {
      found = false;
      r = 0;
    }
    if (r < 0) {
      if (r == -ECANCELED || r == -EAGAIN) continue;
      return r;
    }
    if (found) {
      FlushStateRecord existing;
      if (!decode_rec(fval, existing)) return -EIO;
      out_num_shards = std::max<uint32_t>(1, existing.num_shards);
      std::lock_guard lk(shard_cache_mu_);
      table_shards_cache_[ent.table_uuid] = out_num_shards;
      return 0;
    }

    FlushStateRecord init_state;
    init_state.last_snapshot_id = -1;
    init_state.cycles = 0;
    init_state.num_shards = configured_shards;
    init_state.table_bucket_uuid = tb.table_bucket_uuid;
    init_state.tenant = tb.tenant;
    init_state.backing_bucket_name = tb.backing_bucket_name;
    init_state.account_id = tb.account_id;

    r = txn->put(catalog_pool_spec(), oid0, flush_state_key(),
                 encode_rec(init_state), rados::percolator::AssertMode::NOT_EXISTS);
    if (r == 0) {
      r = txn->commit();
    }
    if (r == 0) {
      out_num_shards = configured_shards;
      std::lock_guard lk(shard_cache_mu_);
      table_shards_cache_[ent.table_uuid] = out_num_shards;
      return 0;
    }
    if (r == -EEXIST || r == -ECANCELED || r == -EAGAIN) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
      continue;
    }
    return r;
  }
  return -EAGAIN;
}

int StreamManager::create_segment_exclusive(librados::IoCtx& stream_ioctx,
                                            const std::string& seg_oid,
                                            uint64_t initial_rows) const {
  librados::ObjectWriteOperation op;
  op.create(/*exclusive=*/true);
  op.setxattr(SEG_XATTR_ROWS, encode_u64_le(initial_rows));
  op.setxattr(SEG_XATTR_BYTES, encode_u64_le(0));
  return stream_ioctx.operate(seg_oid, &op);
}

int StreamManager::read_segment_xattrs(librados::IoCtx& stream_ioctx,
                                       const std::string& seg_oid,
                                       uint64_t& out_rows,
                                       uint64_t& out_bytes) const {
  ceph::buffer::list rows_bl, bytes_bl;
  int r1 = 0, r2 = 0;
  librados::ObjectReadOperation op;
  op.getxattr(SEG_XATTR_ROWS, &rows_bl, &r1);
  op.getxattr(SEG_XATTR_BYTES, &bytes_bl, &r2);
  ceph::buffer::list ignored;
  int r = stream_ioctx.operate(seg_oid, &op, &ignored);
  if (r < 0) return r;
  if (r1 < 0) return r1;
  if (r2 < 0) return r2;
  if (!decode_u64_le(rows_bl, out_rows) || !decode_u64_le(bytes_bl, out_bytes)) {
    return -EIO;
  }
  return 0;
}

int StreamManager::read_segment_bytes(const std::string& seg_oid,
                                      uint64_t byte_limit,
                                      std::string& out_bytes) const {
  out_bytes.clear();
  librados::IoCtx ioctx;
  int r = open_stream_ioctx(ioctx);
  if (r < 0) return r;

  uint64_t size = 0;
  r = ioctx.stat(seg_oid, &size, nullptr);
  if (r < 0) return r;
  if (byte_limit > 0 && byte_limit < size) {
    size = byte_limit;
  }
  if (size == 0) {
    return 0;
  }
  return read_segment_range(seg_oid, 0, size, out_bytes);
}

int StreamManager::read_segment_range(const std::string& seg_oid,
                                      uint64_t offset,
                                      uint64_t length,
                                      std::string& out_bytes) const {
  out_bytes.clear();
  if (length == 0) return 0;
  librados::IoCtx ioctx;
  int r = open_stream_ioctx(ioctx);
  if (r < 0) return r;

  out_bytes.reserve(length);
  constexpr uint64_t kChunk = 4ULL * 1024ULL * 1024ULL;
  uint64_t pos = offset;
  const uint64_t end = offset + length;
  while (pos < end) {
    const size_t want = static_cast<size_t>(std::min<uint64_t>(kChunk, end - pos));
    ceph::buffer::list bl;
    r = ioctx.read(seg_oid, bl, want, pos);
    if (r < 0) return r;
    if (r == 0 || bl.length() == 0) break;
    out_bytes.append(bl.c_str(), bl.length());
    pos += bl.length();
  }
  return 0;
}

int StreamManager::remove_segment_object(const std::string& seg_oid) const {
  librados::IoCtx ioctx;
  int r = open_stream_ioctx(ioctx);
  if (r < 0) return r;
  r = ioctx.remove(seg_oid);
  if (r == -ENOENT) return 0;
  return r;
}

StreamError StreamManager::resolve_and_authorize_table(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const TableRefInput& ref,
    uint64_t iam_action,
    TableBucketRecord& out_tb,
    EntityRecord& out_ent,
    std::vector<std::string>& out_ns,
    std::string& out_name) {
  if (!ref.table_arn.empty()) {
    TableSummaryEntry entry;
    auto err = catalog_->get_table_by_arn(dpp, caller, ref.table_arn, null_yield, entry, out_tb);
    if (!err.ok()) {
      return catalog_err_to_stream(err);
    }
    out_ent = std::move(entry.entity);
    out_ns = std::move(entry.ns_levels);
    out_name = std::move(entry.name);
  } else {
    if (ref.table_bucket_arn.empty() || ref.ns_levels.empty() || ref.table_name.empty()) {
      return StreamError::invalid_arg(
          "Table reference requires either 'table_arn' or ('table_bucket_arn', 'namespace', 'table_name')");
    }
    auto err = catalog_->get_table_record(
        dpp, caller, ref.table_bucket_arn, ref.ns_levels, ref.table_name,
        null_yield, out_ent, out_tb);
    if (!err.ok()) {
      return catalog_err_to_stream(err);
    }
    out_ns = ref.ns_levels;
    out_name = ref.table_name;
  }

  // Evaluate data-plane IAM action (s3tables:PutTableData or s3tables:GetTableData)
  // across identity, table bucket resource policy, and table resource policy.
  S3TablesAuthRequest areq;
  areq.action = iam_action;
  areq.resource_arn = out_ent.table_arn;
  areq.resource_owner_account_id = out_tb.account_id;
  areq.resource_owner = out_tb.owner;
  areq.ns_name = format_condition_namespace(out_ns);
  areq.table_name = out_name;
  areq.table_bucket_policy_json = out_tb.policy_json;
  areq.table_policy_json = out_ent.policy_json;

  if (!authorize_s3tables(dpp, cct_, caller, areq)) {
    const char* act_name = (iam_action == rgw::IAM::s3tablesPutTableData)
                               ? "s3tables:PutTableData"
                               : "s3tables:GetTableData";
    return StreamError::permission_denied(
        fmt::format("Not authorized to perform {} on {}", act_name, out_ent.table_arn));
  }
  return StreamError::success();
}

StreamError StreamManager::create_write_stream(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const TableRefInput& table_ref,
    StreamType type,
    CreateWriteStreamResult& out_res) {
  if (!catalog_->is_meta_master()) {
    return StreamError::failed_precondition("Streaming writes are only allowed on the metadata master zone");
  }

  const uint64_t max_open = cct_->_conf.get_val<uint64_t>("rgw_stream_max_open_streams");
  if (open_streams_.load(std::memory_order_relaxed) >= max_open) {
    return StreamError::resource_exhausted(
        fmt::format("Maximum open streams ({}) reached", max_open));
  }

  TableBucketRecord tb;
  EntityRecord ent;
  std::vector<std::string> ns_levels;
  std::string table_name;
  auto aerr = resolve_and_authorize_table(
      dpp, caller, table_ref, rgw::IAM::s3tablesPutTableData, tb, ent, ns_levels, table_name);
  if (!aerr.ok()) {
    return aerr;
  }

  // Load current table metadata JSON and derive Arrow IPC schema + schema_id.
  std::string mb, mk;
  if (!parse_s3_uri(ent.metadata_location, mb, mk)) {
    return StreamError::internal("Corrupt table metadata_location URI");
  }
  std::string meta_json;
  int r = catalog_->obj_store()->read_metadata_json(dpp, tb.tenant, mb, mk, meta_json, null_yield);
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to read table metadata JSON: {}", cpp_strerror(-r)));
  }

  int32_t schema_id = 0;
  uint8_t* ipc_ptr = nullptr;
  size_t ipc_len = 0;
  char* err_ptr = nullptr;
  int32_t rc = rgw_stream_schema_from_metadata(
      meta_json.c_str(), &schema_id, &ipc_ptr, &ipc_len, &err_ptr);
  if (rc != 0) {
    std::string msg = err_ptr ? err_ptr : "Failed to derive Arrow schema from table metadata";
    if (err_ptr) rgw_iceberg_free_string(err_ptr);
    return StreamError::internal(std::move(msg));
  }
  std::string arrow_schema_ipc(reinterpret_cast<const char*>(ipc_ptr), ipc_len);
  rgw_stream_free_bytes(ipc_ptr, ipc_len);

  // Ensure FlushStateRecord `f` exists on st.<table_uuid>.0 so num_shards is permanently fixed.
  uint32_t num_shards = 8;
  r = ensure_flush_state(tb, ent, num_shards);
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to initialize table stream state: {}", cpp_strerror(-r)));
  }

  // Self-describing stream_id: `s1.<table_uuid>.<uuid_v4>`
  const std::string stream_id = fmt::format("s1.{}.{}", ent.table_uuid, generate_uuid_v4());
  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(ent.table_uuid, shard);
  const std::string seg0_oid = stream_segment_oid(ent.table_uuid, stream_id, 0);

  librados::IoCtx stream_ioctx;
  r = open_stream_ioctx(stream_ioctx);
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to open stream pool '{}': {}",
                                             stream_pool_spec_, cpp_strerror(-r)));
  }
  r = create_segment_exclusive(stream_ioctx, seg0_oid, 0);
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to create initial segment '{}': {}",
                                             seg0_oid, cpp_strerror(-r)));
  }

  const uint64_t now = now_epoch_ms();
  const uint64_t idle_ttl_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_idle_timeout").count()) * 1000ULL;
  const uint64_t pending_ttl_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_pending_ttl").count()) * 1000ULL;

  StreamRecord srec;
  srec.stream_id = stream_id;
  srec.type = type;
  srec.state = StreamState::OPEN;
  srec.table_uuid = ent.table_uuid;
  srec.table_bucket_uuid = tb.table_bucket_uuid;
  srec.schema_id = schema_id;
  srec.arrow_schema = arrow_schema_ipc;
  srec.writer = caller_principal_id(caller);
  srec.created_ms = now;
  srec.last_activity_ms = now;
  srec.expires_ms = now + ((type == StreamType::PENDING || type == StreamType::BUFFERED)
                               ? pending_ttl_ms
                               : idle_ttl_ms);
  srec.final_rows = 0;
  SegmentRef seg0;
  seg0.segno = 0;
  seg0.first_row = 0;
  seg0.row_count = 0;
  seg0.bytes = 0;
  seg0.last_append_ms = now;
  srec.segments.push_back(seg0);

  VisibleRecord vrec;
  vrec.rows = 0;
  vrec.segno = 0;
  vrec.seg_bytes = 0;
  vrec.last_append_ms = now;

  WatermarkRecord wrec;
  wrec.flushed_rows = 0;

  // Single-object 1PC Percolator transaction creating s/, v/, and w/ atomically.
  r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    int pr = txn.put(catalog_pool_spec(), shard_oid, stream_record_key(stream_id),
                     encode_rec(srec), rados::percolator::AssertMode::NOT_EXISTS);
    if (pr < 0) return pr;
    pr = txn.put(catalog_pool_spec(), shard_oid, visible_key(stream_id),
                 encode_rec(vrec), rados::percolator::AssertMode::NOT_EXISTS);
    if (pr < 0) return pr;
    return txn.put(catalog_pool_spec(), shard_oid, watermark_key(stream_id),
                   encode_rec(wrec), rados::percolator::AssertMode::NOT_EXISTS);
  });
  if (r < 0) {
    (void)stream_ioctx.remove(seg0_oid);
    return StreamError::internal(fmt::format("Failed to commit stream creation: {}", cpp_strerror(-r)));
  }

  open_streams_.fetch_add(1, std::memory_order_relaxed);
  mark_table_active(ent.table_uuid, now);

  out_res.stream_id = stream_id;
  out_res.table_uuid = ent.table_uuid;
  out_res.schema_id = schema_id;
  out_res.arrow_schema_ipc = std::move(arrow_schema_ipc);
  out_res.type = type;
  return StreamError::success();
}

StreamError StreamManager::get_write_stream(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& stream_id,
    GetWriteStreamResult& out_res) {
  (void)dpp;
  std::string table_uuid;
  if (!parse_stream_id(stream_id, table_uuid)) {
    return StreamError::not_found(fmt::format("Unknown stream_id '{}'", stream_id));
  }
  uint32_t num_shards = 1;
  int r = get_table_num_shards(table_uuid, num_shards);
  if (r == -ENOENT) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to read stream shard metadata: {}", cpp_strerror(-r)));
  }

  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(table_uuid, shard);

  std::unique_ptr<rados::percolator::Txn> txn;
  r = catalog_->percolator()->begin_read_only(txn);
  if (r < 0) {
    return StreamError::internal(fmt::format("TSO begin_read_only failed: {}", cpp_strerror(-r)));
  }

  ceph::buffer::list sbl, vbl;
  bool sfound = false, vfound = false;
  r = txn->get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), sbl, sfound);
  if (r == -ENOENT || (r == 0 && !sfound)) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Read StreamRecord failed: {}", cpp_strerror(-r)));
  }
  StreamRecord srec;
  if (!decode_rec(sbl, srec)) {
    return StreamError::internal("Corrupt StreamRecord");
  }

  const std::string caller_id = caller_principal_id(caller);
  if (srec.writer != caller_id) {
    return StreamError::permission_denied("Stream belongs to a different principal");
  }

  VisibleRecord vrec;
  r = txn->get(catalog_pool_spec(), shard_oid, visible_key(stream_id), vbl, vfound);
  if (r == 0 && vfound) {
    (void)decode_rec(vbl, vrec);
  }

  uint64_t next_offset = vrec.rows;
  if (srec.type == StreamType::PENDING || srec.type == StreamType::BUFFERED) {
    if (!srec.segments.empty()) {
      librados::IoCtx sio;
      if (open_stream_ioctx(sio) == 0) {
        uint64_t seg_rows = 0, seg_bytes = 0;
        const std::string seg_oid = stream_segment_oid(table_uuid, stream_id, srec.segments.back().segno);
        if (read_segment_xattrs(sio, seg_oid, seg_rows, seg_bytes) == 0) {
          next_offset = seg_rows;
        }
      }
    }
  }

  out_res.stream_id = srec.stream_id;
  out_res.table_uuid = srec.table_uuid;
  out_res.type = srec.type;
  out_res.state = srec.state;
  out_res.schema_id = srec.schema_id;
  out_res.arrow_schema_ipc = srec.arrow_schema;
  out_res.next_offset = next_offset;
  out_res.visible_rows = vrec.rows;
  out_res.final_rows = srec.final_rows;
  return StreamError::success();
}

StreamError StreamManager::append_frame(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& stream_id,
    bool has_offset,
    uint64_t expected_offset,
    uint32_t row_count,
    const std::string& frame_bytes_in,
    AppendFrameResult& out_res) {
  (void)dpp;
  if (row_count == 0) {
    out_res = AppendFrameResult{expected_offset, 0, 0, false};
    return StreamError::success();
  }

  const uint64_t max_append = cct_->_conf.get_val<Option::size_t>("rgw_stream_max_append_bytes");
  if (frame_bytes_in.size() > max_append) {
    return StreamError::invalid_arg(
        fmt::format("Append frame size {} exceeds rgw_stream_max_append_bytes ({})",
                    frame_bytes_in.size(), max_append));
  }

  const uint64_t max_inflight = cct_->_conf.get_val<Option::size_t>("rgw_stream_max_inflight_bytes");
  const uint64_t prev_inflight = inflight_bytes_.fetch_add(frame_bytes_in.size(), std::memory_order_acq_rel);
  if (prev_inflight + frame_bytes_in.size() > max_inflight) {
    inflight_bytes_.fetch_sub(frame_bytes_in.size(), std::memory_order_acq_rel);
    return StreamError::resource_exhausted("In-flight streaming append byte limit reached");
  }
  struct InflightGuard {
    std::atomic<uint64_t>& ctr;
    uint64_t n;
    ~InflightGuard() { ctr.fetch_sub(n, std::memory_order_acq_rel); }
  } inflight_guard{inflight_bytes_, frame_bytes_in.size()};

  std::string table_uuid;
  if (!parse_stream_id(stream_id, table_uuid)) {
    return StreamError::not_found(fmt::format("Unknown stream_id '{}'", stream_id));
  }
  uint32_t num_shards = 1;
  int r = get_table_num_shards(table_uuid, num_shards);
  if (r == -ENOENT) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Shard lookup failed: {}", cpp_strerror(-r)));
  }

  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(table_uuid, shard);
  const uint64_t max_seg_bytes = cct_->_conf.get_val<Option::size_t>("rgw_stream_segment_bytes");
  const std::string caller_id = caller_principal_id(caller);

  // Serialize appends per stream_id so pipelined batches in DoPut execute cleanly in order.
  std::lock_guard<std::mutex> stream_lk(stream_mutex_for(stream_id));

  librados::IoCtx stream_ioctx;
  r = open_stream_ioctx(stream_ioctx);
  if (r < 0) {
    return StreamError::internal(fmt::format("Open stream pool failed: {}", cpp_strerror(-r)));
  }

  for (int retry = 0; retry < 2; ++retry) {
    // Load StreamRecord and VisibleRecord at a consistent read timestamp.
    std::unique_ptr<rados::percolator::Txn> rtxn;
    r = catalog_->percolator()->begin_read_only(rtxn);
    if (r < 0) {
      return StreamError::internal(fmt::format("TSO read begin failed: {}", cpp_strerror(-r)));
    }
    ceph::buffer::list sbl, vbl;
    bool sfound = false, vfound = false;
    r = rtxn->get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), sbl, sfound);
    if (r == -ENOENT || (r == 0 && !sfound)) {
      return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
    }
    if (r < 0) {
      return StreamError::internal(fmt::format("Read StreamRecord failed: {}", cpp_strerror(-r)));
    }
    StreamRecord srec;
    if (!decode_rec(sbl, srec)) {
      return StreamError::internal("Corrupt StreamRecord");
    }
    if (srec.writer != caller_id) {
      return StreamError::permission_denied("Stream belongs to a different principal");
    }
    if (srec.state != StreamState::OPEN) {
      return StreamError::failed_precondition(
          fmt::format("Stream '{}' is in state {}, not OPEN",
                      stream_id, stream_state_to_str(srec.state)));
    }
    if (srec.segments.empty()) {
      return StreamError::internal("Stream has no active segment");
    }

    VisibleRecord vrec;
    r = rtxn->get(catalog_pool_spec(), shard_oid, visible_key(stream_id), vbl, vfound);
    if (r < 0) {
      return StreamError::internal(fmt::format("Read VisibleRecord failed: {}", cpp_strerror(-r)));
    }
    if (vfound && !decode_rec(vbl, vrec)) {
      return StreamError::internal("Corrupt VisibleRecord");
    }

    const bool is_immediate = (srec.type == StreamType::COMMITTED || srec.type == StreamType::DEFAULT);
    const uint32_t cur_segno = srec.segments.back().segno;
    const std::string cur_seg_oid = stream_segment_oid(table_uuid, stream_id, cur_segno);

    uint64_t seg_rows = 0, seg_bytes = 0;
    r = read_segment_xattrs(stream_ioctx, cur_seg_oid, seg_rows, seg_bytes);
    if (r < 0) {
      return StreamError::internal(fmt::format("Failed to stat segment '{}': {}",
                                               cur_seg_oid, cpp_strerror(-r)));
    }

    // Determine next expected offset:
    // - COMMITTED/DEFAULT: authoritative next offset is vrec.rows (committed visibility).
    // - PENDING/BUFFERED: authoritative next offset is seg_rows (durable segment xattr).
    const uint64_t next_offset = is_immediate ? vrec.rows : seg_rows;
    const uint64_t offset = has_offset ? expected_offset : next_offset;

    if (has_offset) {
      if (offset < next_offset) {
        if (perf_) perf_->inc(l_rgw_stream_duplicates);
        return StreamError::already_exists(
            fmt::format("ALREADY_EXISTS: offset {} already acknowledged; next_offset={}",
                        offset, next_offset),
            next_offset);
      }
      if (offset > next_offset) {
        return StreamError::out_of_range(
            fmt::format("OUT_OF_RANGE: offset {} exceeds expected next_offset {}",
                        offset, next_offset));
      }
    }

    // Crash recovery for COMMITTED / DEFAULT streams:
    // If a prior radosgw crashed after RADOS append (step 4) and before Percolator
    // visibility commit (step 5), seg_rows > vrec.rows. Reconcile atomically via
    // cmpxattr(seg.rows == observed) + truncate(v.seg_bytes) + reset xattrs!
    if (is_immediate && seg_rows > vrec.rows) {
      const uint64_t trunc_bytes = (vrec.segno == cur_segno) ? vrec.seg_bytes : 0;
      librados::ObjectWriteOperation rec_op;
      rec_op.cmpxattr(SEG_XATTR_ROWS, LIBRADOS_CMPXATTR_OP_EQ, encode_u64_le(seg_rows));
      rec_op.truncate(trunc_bytes);
      rec_op.setxattr(SEG_XATTR_ROWS, encode_u64_le(vrec.rows));
      rec_op.setxattr(SEG_XATTR_BYTES, encode_u64_le(trunc_bytes));
      int rr = stream_ioctx.operate(cur_seg_oid, &rec_op);
      if (rr == -ECANCELED && retry == 0) {
        continue;
      }
      if (rr < 0) {
        return StreamError::aborted(fmt::format("Segment crash reconciliation failed: {}",
                                                cpp_strerror(-rr)));
      }
      if (perf_) perf_->inc(l_rgw_stream_reconciles);
      seg_rows = vrec.rows;
      seg_bytes = trunc_bytes;
    }

    // Prepare final frame buffer (patching first_row in header if DEFAULT assigned offset).
    std::string frame_buf = frame_bytes_in;
    if (!has_offset) {
      patch_frame_first_row(frame_buf, offset);
    }

    const uint64_t new_rows = offset + row_count;
    const uint64_t now = now_epoch_ms();
    const bool need_roll = (seg_bytes > 0 && seg_bytes + frame_buf.size() > max_seg_bytes);

    uint32_t target_segno = cur_segno;
    uint64_t new_seg_bytes = seg_bytes + frame_buf.size();

    if (need_roll) {
      target_segno = cur_segno + 1;
      const std::string next_seg_oid = stream_segment_oid(table_uuid, stream_id, target_segno);
      int cr = create_segment_exclusive(stream_ioctx, next_seg_oid, offset);
      if (cr < 0 && cr != -EEXIST) {
        return StreamError::internal(fmt::format("Failed to create rolled segment '{}': {}",
                                                 next_seg_oid, cpp_strerror(-cr)));
      }
      if (cr == -EEXIST) {
        // Prior radosgw died mid-roll after creating next_seg_oid before committing s/.
        // Reconcile next_seg_oid back to (offset, 0) if needed.
        uint64_t nr = 0, nb = 0;
        if (read_segment_xattrs(stream_ioctx, next_seg_oid, nr, nb) == 0 && nb > 0) {
          librados::ObjectWriteOperation trunc_op;
          trunc_op.cmpxattr(SEG_XATTR_ROWS, LIBRADOS_CMPXATTR_OP_EQ, encode_u64_le(nr));
          trunc_op.truncate(0);
          trunc_op.setxattr(SEG_XATTR_ROWS, encode_u64_le(offset));
          trunc_op.setxattr(SEG_XATTR_BYTES, encode_u64_le(0));
          (void)stream_ioctx.operate(next_seg_oid, &trunc_op);
          if (perf_) perf_->inc(l_rgw_stream_reconciles);
        }
      }

      maybe_inject_fault("during_seg_roll");

      new_seg_bytes = frame_buf.size();
      librados::ObjectWriteOperation aop;
      aop.cmpxattr(SEG_XATTR_ROWS, LIBRADOS_CMPXATTR_OP_EQ, encode_u64_le(offset));
      ceph::buffer::list fbl;
      fbl.append(frame_buf.data(), frame_buf.size());
      aop.append(fbl);
      aop.setxattr(SEG_XATTR_ROWS, encode_u64_le(new_rows));
      aop.setxattr(SEG_XATTR_BYTES, encode_u64_le(new_seg_bytes));
      int ar = stream_ioctx.operate(next_seg_oid, &aop);
      if (ar == -ECANCELED && retry == 0) {
        continue;
      }
      if (ar < 0) {
        return StreamError::aborted(fmt::format("Rolled segment append failed: {}", cpp_strerror(-ar)));
      }
    } else {
      // Compound RADOS op: cmpxattr(seg.rows == offset) + append(frame) + setxattr(rows, bytes).
      librados::ObjectWriteOperation aop;
      aop.cmpxattr(SEG_XATTR_ROWS, LIBRADOS_CMPXATTR_OP_EQ, encode_u64_le(offset));
      ceph::buffer::list fbl;
      fbl.append(frame_buf.data(), frame_buf.size());
      aop.append(fbl);
      aop.setxattr(SEG_XATTR_ROWS, encode_u64_le(new_rows));
      aop.setxattr(SEG_XATTR_BYTES, encode_u64_le(new_seg_bytes));
      int ar = stream_ioctx.operate(cur_seg_oid, &aop);
      if (ar == -ECANCELED && retry == 0) {
        // Another attempt raced or a crash left bytes behind -> reconcile and retry once!
        continue;
      }
      if (ar < 0) {
        return StreamError::aborted(fmt::format("Segment append failed: {}", cpp_strerror(-ar)));
      }
    }

    maybe_inject_fault("after_seg_append");

    // Step 5/6: Percolator commit (1PC on shard_oid!)
    if (is_immediate || need_roll) {
      std::unique_ptr<rados::percolator::Txn> wtxn;
      r = catalog_->percolator()->begin(wtxn);
      if (r < 0) {
        return StreamError::internal(fmt::format("TSO begin failed: {}", cpp_strerror(-r)));
      }

      if (need_roll) {
        // Update s/<stream_id> with finalized stats for previous segment + new SegmentRef.
        ceph::buffer::list cur_sbl;
        bool cur_sfound = false;
        r = wtxn->get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), cur_sbl, cur_sfound);
        if (r < 0 || !cur_sfound) {
          return StreamError::aborted("Concurrent stream state change during segment roll");
        }
        StreamRecord upd_srec;
        if (!decode_rec(cur_sbl, upd_srec) || upd_srec.state != StreamState::OPEN) {
          return StreamError::failed_precondition("Stream is no longer OPEN");
        }
        if (!upd_srec.segments.empty()) {
          upd_srec.segments.back().row_count = offset - upd_srec.segments.back().first_row;
          upd_srec.segments.back().bytes = seg_bytes;
          upd_srec.segments.back().last_append_ms = now;
        }
        SegmentRef nseg;
        nseg.segno = target_segno;
        nseg.first_row = offset;
        nseg.row_count = 0;
        nseg.bytes = 0;
        nseg.last_append_ms = now;
        upd_srec.segments.push_back(nseg);
        upd_srec.last_activity_ms = now;
        r = wtxn->put(catalog_pool_spec(), shard_oid, stream_record_key(stream_id),
                      encode_rec(upd_srec), rados::percolator::AssertMode::EXISTS);
        if (r < 0) {
          return StreamError::aborted("Failed to stage segment roll update");
        }
      }

      if (is_immediate) {
        ceph::buffer::list cur_vbl;
        bool cur_vfound = false;
        r = wtxn->get(catalog_pool_spec(), shard_oid, visible_key(stream_id), cur_vbl, cur_vfound);
        if (r < 0 || !cur_vfound) {
          return StreamError::aborted("Failed to read v/ during visibility commit");
        }
        VisibleRecord cur_v;
        if (!decode_rec(cur_vbl, cur_v)) {
          return StreamError::internal("Corrupt VisibleRecord");
        }
        if (cur_v.rows != offset) {
          if (cur_v.rows > offset && has_offset) {
            if (perf_) perf_->inc(l_rgw_stream_duplicates);
            return StreamError::already_exists(
                fmt::format("ALREADY_EXISTS: offset {} already committed; next_offset={}",
                            offset, cur_v.rows),
                cur_v.rows);
          }
          return StreamError::aborted("Concurrent visibility advance detected");
        }

        VisibleRecord next_v;
        next_v.rows = new_rows;
        next_v.segno = target_segno;
        next_v.seg_bytes = new_seg_bytes;
        next_v.last_append_ms = now;
        r = wtxn->put(catalog_pool_spec(), shard_oid, visible_key(stream_id),
                      encode_rec(next_v), rados::percolator::AssertMode::EXISTS);
        if (r < 0) {
          return StreamError::aborted("Failed to stage visibility update");
        }
      }

      r = wtxn->commit();
      auto stats = wtxn->stats();
      if (r < 0 && stats.outcome == rados::percolator::TxnOutcome::UNKNOWN &&
          !stats.primary_oid.empty() && !stats.primary_key.empty()) {
        rados::percolator::TxnOutcome resolved = rados::percolator::TxnOutcome::UNKNOWN;
        uint64_t rcts = 0;
        if (catalog_->percolator()->resolve_txn_status(
                stats.primary_pool, stats.primary_oid, stats.primary_key,
                stats.start_ts, resolved, &rcts) == 0) {
          if (resolved == rados::percolator::TxnOutcome::COMMITTED) {
            stats.outcome = rados::percolator::TxnOutcome::COMMITTED;
            stats.commit_ts = rcts;
            r = 0;
          } else if (resolved == rados::percolator::TxnOutcome::ABORTED) {
            stats.outcome = rados::percolator::TxnOutcome::ABORTED;
          }
        }
      }

      if (r < 0) {
        if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
          return StreamError::unknown(
              "Visibility commit outcome unknown; inspect stream via GetWriteStream");
        }
        if ((r == -ECANCELED || r == -EAGAIN) && retry == 0) {
          continue;
        }
        return StreamError::aborted(fmt::format("Visibility commit failed: {}", cpp_strerror(-r)));
      }

      if (perf_) {
        perf_->inc(l_rgw_stream_appends);
        perf_->inc(l_rgw_stream_append_bytes, frame_buf.size());
      }
      if (is_immediate) {
        mark_table_active(table_uuid, now);
      }

      out_res.offset = offset;
      out_res.rows = row_count;
      out_res.commit_ts = is_immediate ? stats.commit_ts : 0;
      out_res.has_commit_ts = is_immediate;
      return StreamError::success();
    }

    // Step 6: PENDING / BUFFERED (no roll): segment xattrs are already durable!
    if (perf_) {
      perf_->inc(l_rgw_stream_appends);
      perf_->inc(l_rgw_stream_append_bytes, frame_buf.size());
    }
    out_res.offset = offset;
    out_res.rows = row_count;
    out_res.commit_ts = 0;
    out_res.has_commit_ts = false;
    return StreamError::success();
  }

  return StreamError::aborted("Append conflicted after retry");
}

StreamError StreamManager::finalize_write_stream(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& stream_id,
    uint64_t& out_final_rows) {
  (void)dpp;
  std::string table_uuid;
  if (!parse_stream_id(stream_id, table_uuid)) {
    return StreamError::not_found(fmt::format("Unknown stream_id '{}'", stream_id));
  }
  uint32_t num_shards = 1;
  int r = get_table_num_shards(table_uuid, num_shards);
  if (r == -ENOENT) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Shard lookup failed: {}", cpp_strerror(-r)));
  }

  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(table_uuid, shard);
  const std::string caller_id = caller_principal_id(caller);

  std::lock_guard<std::mutex> stream_lk(stream_mutex_for(stream_id));

  librados::IoCtx stream_ioctx;
  r = open_stream_ioctx(stream_ioctx);
  if (r < 0) {
    return StreamError::internal(fmt::format("Open stream pool failed: {}", cpp_strerror(-r)));
  }

  StreamError txn_err = StreamError::success();
  uint64_t final_rows = 0;
  bool was_open = false;

  r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    txn_err = StreamError::success();
    ceph::buffer::list sbl, vbl;
    bool sfound = false, vfound = false;
    int gr = txn.get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), sbl, sfound);
    if (gr == -ENOENT || (gr == 0 && !sfound)) {
      txn_err = StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
      return -ENOENT;
    }
    if (gr < 0) return gr;

    StreamRecord srec;
    if (!decode_rec(sbl, srec)) {
      txn_err = StreamError::internal("Corrupt StreamRecord");
      return -EIO;
    }
    if (srec.writer != caller_id) {
      txn_err = StreamError::permission_denied("Stream belongs to a different principal");
      return -EACCES;
    }
    if (srec.state == StreamState::FINALIZED || srec.state == StreamState::COMMITTED) {
      final_rows = srec.final_rows;
      return 0; // idempotent finalize
    }
    if (srec.state == StreamState::ABORTED) {
      txn_err = StreamError::failed_precondition("Cannot finalize an ABORTED stream");
      return -EINVAL;
    }

    VisibleRecord vrec;
    gr = txn.get(catalog_pool_spec(), shard_oid, visible_key(stream_id), vbl, vfound);
    if (gr < 0) return gr;
    if (vfound) (void)decode_rec(vbl, vrec);

    uint64_t seg_rows = vrec.rows;
    uint64_t seg_bytes = vrec.seg_bytes;
    if (!srec.segments.empty()) {
      const std::string seg_oid = stream_segment_oid(table_uuid, stream_id, srec.segments.back().segno);
      uint64_t xr = 0, xb = 0;
      if (read_segment_xattrs(stream_ioctx, seg_oid, xr, xb) == 0) {
        if (srec.type == StreamType::PENDING || srec.type == StreamType::BUFFERED) {
          seg_rows = xr;
          seg_bytes = xb;
        } else {
          // For COMMITTED/DEFAULT, final_rows is strictly the committed vrec.rows.
          seg_rows = vrec.rows;
          seg_bytes = vrec.seg_bytes;
        }
      }
      srec.segments.back().row_count = seg_rows - srec.segments.back().first_row;
      srec.segments.back().bytes = seg_bytes;
      srec.segments.back().last_append_ms = now_epoch_ms();
    }

    was_open = true;
    final_rows = seg_rows;
    srec.state = StreamState::FINALIZED;
    srec.final_rows = final_rows;
    srec.last_activity_ms = now_epoch_ms();
    return txn.put(catalog_pool_spec(), shard_oid, stream_record_key(stream_id),
                   encode_rec(srec), rados::percolator::AssertMode::EXISTS);
  });

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    return StreamError::internal(fmt::format("FinalizeWriteStream failed: {}", cpp_strerror(-r)));
  }
  if (was_open && open_streams_.load(std::memory_order_relaxed) > 0) {
    open_streams_.fetch_sub(1, std::memory_order_relaxed);
  }
  out_final_rows = final_rows;
  return StreamError::success();
}

StreamError StreamManager::abort_write_stream(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& stream_id) {
  (void)dpp;
  std::string table_uuid;
  if (!parse_stream_id(stream_id, table_uuid)) {
    return StreamError::not_found(fmt::format("Unknown stream_id '{}'", stream_id));
  }
  uint32_t num_shards = 1;
  int r = get_table_num_shards(table_uuid, num_shards);
  if (r == -ENOENT) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Shard lookup failed: {}", cpp_strerror(-r)));
  }

  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(table_uuid, shard);
  const std::string caller_id = caller_principal_id(caller);

  std::lock_guard<std::mutex> stream_lk(stream_mutex_for(stream_id));

  StreamError txn_err = StreamError::success();
  bool was_open = false;

  r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    txn_err = StreamError::success();
    ceph::buffer::list sbl;
    bool sfound = false;
    int gr = txn.get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), sbl, sfound);
    if (gr == -ENOENT || (gr == 0 && !sfound)) {
      txn_err = StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
      return -ENOENT;
    }
    if (gr < 0) return gr;

    StreamRecord srec;
    if (!decode_rec(sbl, srec)) {
      txn_err = StreamError::internal("Corrupt StreamRecord");
      return -EIO;
    }
    if (srec.writer != caller_id) {
      txn_err = StreamError::permission_denied("Stream belongs to a different principal");
      return -EACCES;
    }
    if (srec.state == StreamState::ABORTED) {
      return 0;
    }
    if (srec.state == StreamState::COMMITTED) {
      txn_err = StreamError::failed_precondition("Cannot abort an already COMMITTED stream");
      return -EINVAL;
    }
    was_open = (srec.state == StreamState::OPEN);
    srec.state = StreamState::ABORTED;
    srec.last_activity_ms = now_epoch_ms();
    return txn.put(catalog_pool_spec(), shard_oid, stream_record_key(stream_id),
                   encode_rec(srec), rados::percolator::AssertMode::EXISTS);
  });

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    return StreamError::internal(fmt::format("AbortWriteStream failed: {}", cpp_strerror(-r)));
  }
  if (was_open && open_streams_.load(std::memory_order_relaxed) > 0) {
    open_streams_.fetch_sub(1, std::memory_order_relaxed);
  }
  // Ensure flusher visits this table to clean up aborted segments.
  mark_table_active(table_uuid, now_epoch_ms());
  return StreamError::success();
}

StreamError StreamManager::flush_rows(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::string& stream_id,
    uint64_t offset,
    uint64_t& out_visible_rows,
    uint64_t& out_commit_ts) {
  (void)dpp;
  std::string table_uuid;
  if (!parse_stream_id(stream_id, table_uuid)) {
    return StreamError::not_found(fmt::format("Unknown stream_id '{}'", stream_id));
  }
  uint32_t num_shards = 1;
  int r = get_table_num_shards(table_uuid, num_shards);
  if (r == -ENOENT) {
    return StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Shard lookup failed: {}", cpp_strerror(-r)));
  }

  const uint32_t shard = stream_shard_for(stream_id, num_shards);
  const std::string shard_oid = stream_shard_oid(table_uuid, shard);
  const std::string caller_id = caller_principal_id(caller);

  std::lock_guard<std::mutex> stream_lk(stream_mutex_for(stream_id));

  librados::IoCtx stream_ioctx;
  r = open_stream_ioctx(stream_ioctx);
  if (r < 0) {
    return StreamError::internal(fmt::format("Open stream pool failed: {}", cpp_strerror(-r)));
  }

  StreamError txn_err = StreamError::success();
  rados::percolator::TxnStats stats;
  const uint64_t now = now_epoch_ms();

  r = catalog_->percolator()->run(
      [&](rados::percolator::Txn& txn) -> int {
        txn_err = StreamError::success();
        ceph::buffer::list sbl, vbl;
        bool sfound = false, vfound = false;
        int gr = txn.get(catalog_pool_spec(), shard_oid, stream_record_key(stream_id), sbl, sfound);
        if (gr == -ENOENT || (gr == 0 && !sfound)) {
          txn_err = StreamError::not_found(fmt::format("Stream '{}' not found", stream_id));
          return -ENOENT;
        }
        if (gr < 0) return gr;

        StreamRecord srec;
        if (!decode_rec(sbl, srec)) {
          txn_err = StreamError::internal("Corrupt StreamRecord");
          return -EIO;
        }
        if (srec.writer != caller_id) {
          txn_err = StreamError::permission_denied("Stream belongs to a different principal");
          return -EACCES;
        }
        if (srec.type != StreamType::BUFFERED) {
          txn_err = StreamError::failed_precondition("FlushRows is only valid for BUFFERED streams");
          return -EINVAL;
        }
        if (srec.state != StreamState::OPEN) {
          txn_err = StreamError::failed_precondition(
              fmt::format("Stream '{}' is {}, not OPEN", stream_id, stream_state_to_str(srec.state)));
          return -EINVAL;
        }

        VisibleRecord vrec;
        gr = txn.get(catalog_pool_spec(), shard_oid, visible_key(stream_id), vbl, vfound);
        if (gr < 0) return gr;
        if (vfound) (void)decode_rec(vbl, vrec);

        if (offset < vrec.rows) {
          txn_err = StreamError::out_of_range(
              fmt::format("FlushRows offset {} is below current visible rows {}", offset, vrec.rows));
          return -ERANGE;
        }

        uint64_t seg_rows = 0, seg_bytes = 0;
        const uint32_t last_segno = srec.segments.empty() ? 0 : srec.segments.back().segno;
        const std::string seg_oid = stream_segment_oid(table_uuid, stream_id, last_segno);
        int xr = read_segment_xattrs(stream_ioctx, seg_oid, seg_rows, seg_bytes);
        if (xr < 0) {
          txn_err = StreamError::internal(fmt::format("Failed to stat segment: {}", cpp_strerror(-xr)));
          return xr;
        }
        if (offset > seg_rows) {
          txn_err = StreamError::out_of_range(
              fmt::format("FlushRows offset {} exceeds appended rows {}", offset, seg_rows));
          return -ERANGE;
        }

        VisibleRecord next_v;
        next_v.rows = offset;
        next_v.segno = last_segno;
        next_v.seg_bytes = seg_bytes;
        next_v.last_append_ms = now;
        return txn.put(catalog_pool_spec(), shard_oid, visible_key(stream_id),
                       encode_rec(next_v), rados::percolator::AssertMode::EXISTS);
      },
      20, {}, &stats);

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    return StreamError::aborted(fmt::format("FlushRows commit failed: {}", cpp_strerror(-r)));
  }

  mark_table_active(table_uuid, now);
  out_visible_rows = offset;
  out_commit_ts = stats.commit_ts;
  return StreamError::success();
}

StreamError StreamManager::batch_commit_write_streams(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const std::vector<std::string>& stream_ids,
    uint64_t& out_commit_ts) {
  (void)dpp;
  if (stream_ids.empty()) {
    return StreamError::invalid_arg("stream_ids must not be empty");
  }

  // Deduplicate and resolve every stream_id -> (table_uuid, shard_oid) up front.
  struct TargetStream {
    std::string stream_id;
    std::string table_uuid;
    std::string shard_oid;
  };
  std::set<std::string> seen;
  std::vector<TargetStream> targets;
  targets.reserve(stream_ids.size());

  for (const auto& sid : stream_ids) {
    if (!seen.insert(sid).second) {
      return StreamError::invalid_arg(fmt::format("Duplicate stream_id '{}' in BatchCommitWriteStreams", sid));
    }
    std::string tuuid;
    if (!parse_stream_id(sid, tuuid)) {
      return StreamError::not_found(fmt::format("Unknown stream_id '{}'", sid));
    }
    uint32_t num_shards = 1;
    int r = get_table_num_shards(tuuid, num_shards);
    if (r == -ENOENT) {
      return StreamError::not_found(fmt::format("Stream '{}' not found", sid));
    }
    if (r < 0) {
      return StreamError::internal(fmt::format("Shard lookup failed: {}", cpp_strerror(-r)));
    }
    const uint32_t shard = stream_shard_for(sid, num_shards);
    targets.push_back(TargetStream{sid, tuuid, stream_shard_oid(tuuid, shard)});
  }

  const std::string caller_id = caller_principal_id(caller);
  const uint64_t now = now_epoch_ms();
  StreamError txn_err = StreamError::success();
  rados::percolator::TxnStats stats;

  // Single atomic multi-object Percolator transaction across all streams and tables!
  int r = catalog_->percolator()->run(
      [&](rados::percolator::Txn& txn) -> int {
        txn_err = StreamError::success();
        for (const auto& t : targets) {
          ceph::buffer::list sbl;
          bool sfound = false;
          int gr = txn.get(catalog_pool_spec(), t.shard_oid, stream_record_key(t.stream_id), sbl, sfound);
          if (gr == -ENOENT || (gr == 0 && !sfound)) {
            txn_err = StreamError::not_found(fmt::format("Stream '{}' not found", t.stream_id));
            return -ENOENT;
          }
          if (gr < 0) return gr;

          StreamRecord srec;
          if (!decode_rec(sbl, srec)) {
            txn_err = StreamError::internal("Corrupt StreamRecord");
            return -EIO;
          }
          if (srec.writer != caller_id) {
            txn_err = StreamError::permission_denied(
                fmt::format("Stream '{}' belongs to a different principal", t.stream_id));
            return -EACCES;
          }
          if (srec.type != StreamType::PENDING) {
            txn_err = StreamError::failed_precondition(
                fmt::format("Stream '{}' is type {}, expected PENDING",
                            t.stream_id, stream_type_to_str(srec.type)));
            return -EINVAL;
          }
          if (srec.state != StreamState::FINALIZED) {
            txn_err = StreamError::failed_precondition(
                fmt::format("Stream '{}' is state {}, must be FINALIZED before BatchCommit",
                            t.stream_id, stream_state_to_str(srec.state)));
            return -EINVAL;
          }

          srec.state = StreamState::COMMITTED;
          srec.last_activity_ms = now;

          VisibleRecord vrec;
          vrec.rows = srec.final_rows;
          vrec.segno = srec.segments.empty() ? 0 : srec.segments.back().segno;
          vrec.seg_bytes = srec.segments.empty() ? 0 : srec.segments.back().bytes;
          vrec.last_append_ms = now;

          int pr = txn.put(catalog_pool_spec(), t.shard_oid, stream_record_key(t.stream_id),
                           encode_rec(srec), rados::percolator::AssertMode::EXISTS);
          if (pr < 0) return pr;
          pr = txn.put(catalog_pool_spec(), t.shard_oid, visible_key(t.stream_id),
                       encode_rec(vrec), rados::percolator::AssertMode::EXISTS);
          if (pr < 0) return pr;
        }
        maybe_inject_fault("mid_batch_commit");
        return 0;
      },
      20, {}, &stats);

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    if (stats.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
      return StreamError::unknown("BatchCommitWriteStreams outcome unknown; check streams via GetWriteStream");
    }
    return StreamError::aborted(fmt::format("BatchCommitWriteStreams failed: {}", cpp_strerror(-r)));
  }

  std::set<std::string> touched_tables;
  for (const auto& t : targets) {
    if (touched_tables.insert(t.table_uuid).second) {
      mark_table_active(t.table_uuid, now);
    }
  }
  out_commit_ts = stats.commit_ts;
  return StreamError::success();
}

// ============================================================================
// Phase S2: Read Sessions (Percolator-pinned snapshot + unflushed stream tail)
// ============================================================================

StreamError StreamManager::create_read_session(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const TableRefInput& table_ref,
    uint64_t requested_read_ts,
    const std::vector<std::string>& columns,
    const std::string& filter,
    ReadSessionPlanState& out_plan) {
  TableBucketRecord tb;
  EntityRecord cur_ent;
  std::vector<std::string> ns_levels;
  std::string table_name;
  auto aerr = resolve_and_authorize_table(
      dpp, caller, table_ref, rgw::IAM::s3tablesGetTableData, tb, cur_ent, ns_levels, table_name);
  if (!aerr.ok()) {
    return aerr;
  }

  uint64_t read_ts = requested_read_ts;
  if (read_ts == 0) {
    int r = catalog_->percolator()->tso_client()->alloc_read_ts(read_ts);
    if (r < 0) {
      return StreamError::internal(fmt::format("TSO alloc_read_ts failed: {}", cpp_strerror(-r)));
    }
  } else if (catalog_->gc_worker()) {
    const uint64_t sp = catalog_->gc_worker()->safe_point_ts();
    if (sp > 0 && read_ts <= sp) {
      return StreamError::failed_precondition(
          fmt::format("Requested read_ts {} is at or below catalog GC safe point {}", read_ts, sp));
    }
  }

  const uint64_t ttl_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_read_session_ttl").count()) * 1000ULL;
  const uint64_t now = now_epoch_ms();
  const uint64_t expires_ms = now + ttl_ms;
  const std::string session_id = fmt::format("rs1.{}.{}", cur_ent.table_uuid, generate_uuid_v4());
  const std::string rsoid = read_session_oid(cur_ent.table_uuid);

  ReadSessionRecord rsrec;
  rsrec.read_ts = read_ts;
  rsrec.expires_ms = expires_ms;
  rsrec.principal = caller_principal_id(caller);
  rsrec.columns = columns;
  rsrec.filter = filter;

  // Register live read session record BEFORE planning so GC & segment GC observe it immediately.
  int r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    return txn.put(catalog_pool_spec(), rsoid, read_session_key(session_id),
                   encode_rec(rsrec), rados::percolator::AssertMode::NOT_EXISTS);
  });
  if (r < 0) {
    return StreamError::internal(fmt::format("Failed to persist ReadSessionRecord: {}", cpp_strerror(-r)));
  }

  // Re-verify GC safe point after persisting r/ to close any race with a concurrent GC sweep.
  if (catalog_->gc_worker()) {
    catalog_->gc_worker()->refresh_safe_point();
    const uint64_t sp = catalog_->gc_worker()->safe_point_ts();
    if (sp > 0 && read_ts <= sp) {
      (void)close_read_session(caller, session_id);
      return StreamError::failed_precondition(
          fmt::format("Requested read_ts {} fell below catalog GC safe point {}", read_ts, sp));
    }
  }

  // Step 4: Plan at explicit timestamp `read_ts` in ONE read-only Percolator txn!
  std::unique_ptr<rados::percolator::Txn> ptxn;
  r = catalog_->percolator()->begin_read_only(ptxn, read_ts);
  if (r < 0) {
    (void)close_read_session(caller, session_id);
    return StreamError::internal(fmt::format("begin_read_only({}) failed: {}", read_ts, cpp_strerror(-r)));
  }

  // Read EntityRecord at read_ts (via table_bucket catalog oid + entity key).
  const std::string tb_oid = table_bucket_catalog_oid(tb.table_bucket_uuid);
  const std::string ekey = entity_key(ns_levels, table_name);
  ceph::buffer::list ebl;
  bool efound = false;
  r = ptxn->get(catalog_pool_spec(), tb_oid, ekey, ebl, efound);
  if (r == -ESTALE) {
    (void)close_read_session(caller, session_id);
    return StreamError::failed_precondition(
        fmt::format("Requested read_ts {} is older than Percolator GC/history window", read_ts));
  }
  if (r < 0) {
    (void)close_read_session(caller, session_id);
    return StreamError::internal(fmt::format("Failed to read table pointer at {}: {}", read_ts, cpp_strerror(-r)));
  }
  if (!efound) {
    (void)close_read_session(caller, session_id);
    return StreamError::not_found(fmt::format("Table did not exist at read_ts {}", read_ts));
  }
  EntityRecord ent_at_t;
  if (!deserialize_record(ebl.to_str(), ent_at_t) || ent_at_t.kind != EntityKind::TABLE) {
    (void)close_read_session(caller, session_id);
    return StreamError::internal("Corrupt EntityRecord at read_ts");
  }

  std::string mb, mk;
  if (!parse_s3_uri(ent_at_t.metadata_location, mb, mk)) {
    (void)close_read_session(caller, session_id);
    return StreamError::internal("Corrupt metadata_location URI");
  }
  std::string meta_json;
  r = catalog_->obj_store()->read_metadata_json(dpp, tb.tenant, mb, mk, meta_json, null_yield);
  if (r < 0) {
    (void)close_read_session(caller, session_id);
    return StreamError::internal(fmt::format("Failed to read metadata JSON at {}: {}", read_ts, cpp_strerror(-r)));
  }

  // Read tail slices: for every stream shard at read_ts, collect [w.flushed_rows, v.rows).
  std::vector<StreamTailSlice> tail_slices;
  ceph::buffer::list fval;
  bool ffound = false;
  r = ptxn->get(catalog_pool_spec(), stream_shard_oid(ent_at_t.table_uuid, 0),
                flush_state_key(), fval, ffound);
  if (r == 0 && ffound) {
    FlushStateRecord fstate;
    if (decode_rec(fval, fstate)) {
      const uint32_t shards = std::max<uint32_t>(1, fstate.num_shards);
      for (uint32_t shard = 0; shard < shards; ++shard) {
        const std::string soid = stream_shard_oid(ent_at_t.table_uuid, shard);
        std::map<std::string, StreamRecord> s_map;
        std::map<std::string, VisibleRecord> v_map;
        std::map<std::string, WatermarkRecord> w_map;

        auto scan_prefix = [&](const std::string& pfx, auto&& on_item) -> int {
          std::string cursor;
          while (true) {
            std::map<std::string, ceph::bufferlist> items;
            rados::percolator::ScanOptions sopts;
            sopts.start_after = cursor;
            sopts.max_items = 512;
            rados::percolator::ScanResult sres;
            int sr = ptxn->scan_page(catalog_pool_spec(), soid, pfx, items, sopts, &sres);
            if (sr == -ENOENT) return 0;
            if (sr < 0) return sr;
            for (const auto& [k, bl] : items) {
              on_item(k.substr(pfx.size()), bl);
            }
            if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) {
              break;
            }
            cursor = std::move(sres.next_start_after);
          }
          return 0;
        };

        int sr = scan_prefix("s/", [&](const std::string& sid, const ceph::bufferlist& bl) {
          StreamRecord rec;
          if (decode_rec(bl, rec)) s_map[sid] = std::move(rec);
        });
        if (sr < 0) {
          (void)close_read_session(caller, session_id);
          return StreamError::internal(fmt::format("Scan s/ failed: {}", cpp_strerror(-sr)));
        }
        sr = scan_prefix("v/", [&](const std::string& sid, const ceph::bufferlist& bl) {
          VisibleRecord rec;
          if (decode_rec(bl, rec)) v_map[sid] = rec;
        });
        if (sr < 0) {
          (void)close_read_session(caller, session_id);
          return StreamError::internal(fmt::format("Scan v/ failed: {}", cpp_strerror(-sr)));
        }
        sr = scan_prefix("w/", [&](const std::string& sid, const ceph::bufferlist& bl) {
          WatermarkRecord rec;
          if (decode_rec(bl, rec)) w_map[sid] = rec;
        });
        if (sr < 0) {
          (void)close_read_session(caller, session_id);
          return StreamError::internal(fmt::format("Scan w/ failed: {}", cpp_strerror(-sr)));
        }

        for (const auto& [sid, srec] : s_map) {
          if (srec.state == StreamState::ABORTED) continue;
          auto vit = v_map.find(sid);
          if (vit == v_map.end()) continue;
          const VisibleRecord& vrec = vit->second;
          const uint64_t flushed = w_map.contains(sid) ? w_map[sid].flushed_rows : 0;
          if (vrec.rows <= flushed) continue;

          StreamTailSlice slice;
          slice.stream_id = sid;
          slice.arrow_schema_ipc = srec.arrow_schema;
          slice.start_row = flushed;
          slice.end_row = vrec.rows;

          for (size_t i = 0; i < srec.segments.size(); ++i) {
            const auto& seg = srec.segments[i];
            if (seg.segno > vrec.segno) break;
            const uint64_t seg_start = seg.first_row;
            const uint64_t seg_end = (i + 1 < srec.segments.size() && srec.segments[i + 1].segno <= vrec.segno)
                                         ? srec.segments[i + 1].first_row
                                         : vrec.rows;
            if (seg_end > flushed && seg_start < vrec.rows) {
              slice.segment_oids.push_back(stream_segment_oid(ent_at_t.table_uuid, sid, seg.segno));
              // Cap the active segment strictly at vrec.seg_bytes so torn/uncommitted bytes are never read!
              const uint64_t lim = (seg.segno == vrec.segno) ? vrec.seg_bytes : seg.bytes;
              slice.segment_byte_limits.push_back(lim);
            }
          }
          if (!slice.segment_oids.empty()) {
            tail_slices.push_back(std::move(slice));
          }
        }
      }
    }
  }

  // Load latest table-bucket masking policies if table has any CLS policy attached.
  // Always enforce the latest `cur_ent.cls_policy_json` (prevents historical read_ts bypass).
  std::vector<MaskingPolicyRecord> masking_policies;
  if (!cur_ent.cls_policy_json.empty()) {
    int mr = catalog_->load_all_masking_policies_snapshot(tb.table_bucket_uuid, masking_policies);
    if (mr < 0) {
      (void)close_read_session(caller, session_id);
      return StreamError::internal(
          fmt::format("Failed to load masking policies for CLS enforcement: {}", cpp_strerror(-mr)));
    }
  }

  if (perf_) perf_->inc(l_rgw_stream_read_sessions);

  out_plan.session_id = session_id;
  out_plan.table_uuid = ent_at_t.table_uuid;
  out_plan.table_bucket_uuid = tb.table_bucket_uuid;
  out_plan.owner_account_id = tb.account_id;
  out_plan.tenant = tb.tenant;
  out_plan.backing_bucket_name = tb.backing_bucket_name;
  out_plan.read_ts = read_ts;
  out_plan.expires_ms = expires_ms;
  out_plan.metadata_json = std::move(meta_json);
  out_plan.cls_policy_json = cur_ent.cls_policy_json;
  out_plan.masking_policies = std::move(masking_policies);
  out_plan.tail_slices = std::move(tail_slices);
  return StreamError::success();
}

StreamError StreamManager::validate_read_session(
    const std::string& session_id,
    const std::string& expected_principal,
    ReadSessionRecord& out_rec) {
  std::string table_uuid;
  if (!parse_session_id(session_id, table_uuid)) {
    return StreamError::not_found("Invalid read session ID");
  }
  ceph::buffer::list bl;
  bool found = false;
  int r = catalog_->percolator()->snapshot_get(
      catalog_pool_spec(), read_session_oid(table_uuid), read_session_key(session_id), bl, found);
  if (r == -ENOENT || (r == 0 && !found)) {
    return StreamError::not_found("Read session not found or already closed");
  }
  if (r < 0) {
    return StreamError::internal(fmt::format("Read session lookup failed: {}", cpp_strerror(-r)));
  }
  if (!decode_rec(bl, out_rec)) {
    return StreamError::internal("Corrupt ReadSessionRecord");
  }
  if (!expected_principal.empty() && out_rec.principal != expected_principal) {
    return StreamError::permission_denied("Read session belongs to a different principal");
  }
  if (now_epoch_ms() > out_rec.expires_ms) {
    return StreamError::not_found("Read session expired");
  }
  return StreamError::success();
}

StreamError StreamManager::renew_read_session(
    const CallerContext& caller,
    const std::string& session_id,
    uint64_t& out_new_expires_ms) {
  std::string table_uuid;
  if (!parse_session_id(session_id, table_uuid)) {
    return StreamError::not_found("Invalid read session ID");
  }
  const std::string caller_id = caller_principal_id(caller);
  const std::string rsoid = read_session_oid(table_uuid);
  const uint64_t ttl_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_read_session_ttl").count()) * 1000ULL;

  StreamError txn_err = StreamError::success();
  uint64_t new_exp = 0;

  int r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    txn_err = StreamError::success();
    ceph::buffer::list bl;
    bool found = false;
    int gr = txn.get(catalog_pool_spec(), rsoid, read_session_key(session_id), bl, found);
    if (gr == -ENOENT || (gr == 0 && !found)) {
      txn_err = StreamError::not_found("Read session not found");
      return -ENOENT;
    }
    if (gr < 0) return gr;
    ReadSessionRecord rec;
    if (!decode_rec(bl, rec)) {
      txn_err = StreamError::internal("Corrupt ReadSessionRecord");
      return -EIO;
    }
    if (rec.principal != caller_id) {
      txn_err = StreamError::permission_denied("Read session belongs to a different principal");
      return -EACCES;
    }
    const uint64_t now = now_epoch_ms();
    if (now > rec.expires_ms) {
      txn_err = StreamError::not_found("Read session already expired");
      return -ENOENT;
    }
    new_exp = now + ttl_ms;
    rec.expires_ms = new_exp;
    return txn.put(catalog_pool_spec(), rsoid, read_session_key(session_id),
                   encode_rec(rec), rados::percolator::AssertMode::EXISTS);
  });

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    return StreamError::internal(fmt::format("RenewReadSession failed: {}", cpp_strerror(-r)));
  }
  out_new_expires_ms = new_exp;
  return StreamError::success();
}

StreamError StreamManager::close_read_session(
    const CallerContext& caller,
    const std::string& session_id) {
  std::string table_uuid;
  if (!parse_session_id(session_id, table_uuid)) {
    return StreamError::not_found("Invalid read session ID");
  }
  const std::string caller_id = caller_principal_id(caller);
  const std::string rsoid = read_session_oid(table_uuid);
  StreamError txn_err = StreamError::success();

  int r = catalog_->percolator()->run([&](rados::percolator::Txn& txn) -> int {
    txn_err = StreamError::success();
    ceph::buffer::list bl;
    bool found = false;
    int gr = txn.get(catalog_pool_spec(), rsoid, read_session_key(session_id), bl, found);
    if (gr == -ENOENT || (gr == 0 && !found)) {
      return 0; // idempotent close
    }
    if (gr < 0) return gr;
    ReadSessionRecord rec;
    if (decode_rec(bl, rec) && !caller_id.empty() && rec.principal != caller_id) {
      txn_err = StreamError::permission_denied("Read session belongs to a different principal");
      return -EACCES;
    }
    return txn.del(catalog_pool_spec(), rsoid, read_session_key(session_id),
                   rados::percolator::AssertMode::NONE);
  });

  if (!txn_err.ok()) return txn_err;
  if (r < 0) {
    return StreamError::internal(fmt::format("CloseReadSession failed: {}", cpp_strerror(-r)));
  }
  if (perf_ && perf_->get(l_rgw_stream_read_sessions) > 0) {
    perf_->dec(l_rgw_stream_read_sessions);
  }
  return StreamError::success();
}

// ============================================================================
// Phase S4: Change Feed with Resolved Timestamps
// ============================================================================

StreamError StreamManager::init_change_feed(
    const DoutPrefixProvider* dpp,
    const CallerContext& caller,
    const TableRefInput& table_ref,
    uint64_t start_ts,
    ChangeFeedInitState& out_init) {
  TableBucketRecord tb;
  EntityRecord ent;
  std::vector<std::string> ns_levels;
  std::string table_name;
  auto aerr = resolve_and_authorize_table(
      dpp, caller, table_ref, rgw::IAM::s3tablesGetTableData, tb, ent, ns_levels, table_name);
  if (!aerr.ok()) {
    return aerr;
  }

  // Retention check #1: reject start_ts below catalog GC safe point.
  if (start_ts > 0 && catalog_->gc_worker()) {
    catalog_->gc_worker()->refresh_safe_point();
    const uint64_t gc_sp = catalog_->gc_worker()->safe_point_ts();
    if (gc_sp > 0 && start_ts < gc_sp) {
      return StreamError::out_of_range(fmt::format(
          "start_ts {} is below catalog GC safe point {}; bootstrap again with a read session",
          start_ts, gc_sp));
    }
  }

  uint32_t num_shards = 0;
  int sr = get_table_num_shards(ent.table_uuid, num_shards);
  if (sr == -ENOENT) {
    num_shards = 0; // No write streams have been created on this table yet.
  } else if (sr < 0) {
    return StreamError::internal(fmt::format("Failed to load shard count: {}", cpp_strerror(-sr)));
  }

  // Retention check #2: verify start_ts does not precede the oldest retained
  // segment of any stream on this table.
  uint64_t now_ts = 0;
  int tr = catalog_->percolator()->tso_client()->alloc_read_ts(now_ts);
  if (tr < 0) {
    return StreamError::internal(fmt::format("TSO alloc_read_ts failed: {}", cpp_strerror(-tr)));
  }
  if (start_ts > 0 && num_shards > 0) {
    const uint64_t log_ret_ms = static_cast<uint64_t>(
        cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_log_retention").count()) * 1000ULL;
    const uint64_t now_ms = now_ts >> 18;
    const uint64_t start_ms = start_ts >> 18;
    if (now_ms > log_ret_ms && start_ms < (now_ms - log_ret_ms)) {
      return StreamError::out_of_range(fmt::format(
          "start_ts {} is older than rgw_stream_log_retention ({}s); "
          "bootstrap again with a read session",
          start_ts, log_ret_ms / 1000ULL));
    }

    // Check every existing stream on this table for pruned segments covering rows after start_ts.
    std::unique_ptr<rados::percolator::Txn> rtxn;
    int br = catalog_->percolator()->begin_read_only(rtxn, now_ts);
    if (br < 0) {
      return StreamError::internal(fmt::format("begin_read_only failed: {}", cpp_strerror(-br)));
    }
    std::unique_ptr<rados::percolator::Txn> stxn;
    br = catalog_->percolator()->begin_read_only(stxn, start_ts);
    if (br < 0) {
      return StreamError::internal(fmt::format("begin_read_only(start_ts) failed: {}", cpp_strerror(-br)));
    }
    for (uint32_t s = 0; s < num_shards; ++s) {
      const std::string soid = stream_shard_oid(ent.table_uuid, s);
      std::string cursor;
      while (true) {
        std::map<std::string, ceph::buffer::list> spage;
        rados::percolator::ScanOptions sopts;
        sopts.start_after = cursor;
        sopts.max_items = 500;
        rados::percolator::ScanResult sres;
        int rr = rtxn->scan_page(catalog_pool_spec(), soid, "s/", spage, sopts, &sres);
        if (rr == -ENOENT) break;
        if (rr < 0) {
          return StreamError::internal(fmt::format("scan s/ failed: {}", cpp_strerror(-rr)));
        }
        for (const auto& [sk, sbl] : spage) {
          StreamRecord srec;
          if (!decode_rec(sbl, srec)) continue;
          if (srec.state == StreamState::ABORTED) continue;
          if (!srec.segments.empty() && srec.segments.front().first_row > 0) {
            ceph::buffer::list vbl;
            bool vfound = false;
            int vr = stxn->get(catalog_pool_spec(), soid, visible_key(srec.stream_id), vbl, vfound);
            if (vr == -ESTALE) {
              return StreamError::out_of_range(
                  "start_ts is below Percolator GC retention; bootstrap again with a read session");
            }
            uint64_t vis_at_start = 0;
            if (vr == 0 && vfound) {
              VisibleRecord vrec;
              if (decode_rec(vbl, vrec)) vis_at_start = vrec.rows;
            }
            if (vis_at_start < srec.segments.front().first_row) {
              return StreamError::out_of_range(fmt::format(
                  "start_ts {} precedes oldest retained segment (row {}) of stream {}; "
                  "bootstrap again with a read session",
                  start_ts, srec.segments.front().first_row, srec.stream_id));
            }
          }
        }
        if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) {
          break;
        }
        cursor = std::move(sres.next_start_after);
      }
    }
  }

  // Load current metadata JSON for result Arrow schema derivation.
  std::string meta_json;
  if (!ent.metadata_location.empty()) {
    std::string mb, mk;
    if (!parse_s3_uri(ent.metadata_location, mb, mk)) {
      return StreamError::internal("Invalid table metadata_location URI");
    }
    int lr = catalog_->obj_store()->read_metadata_json(
        dpp, tb.tenant, mb, mk, meta_json, null_yield);
    if (lr < 0) {
      return StreamError::internal(fmt::format("Failed to load table metadata: {}", cpp_strerror(-lr)));
    }
  }

  std::vector<MaskingPolicyRecord> masking_policies;
  if (!ent.cls_policy_json.empty()) {
    int mr = catalog_->load_all_masking_policies_snapshot(tb.table_bucket_uuid, masking_policies);
    if (mr < 0) {
      return StreamError::internal(
          fmt::format("Failed to load masking policies for change feed CLS: {}", cpp_strerror(-mr)));
    }
  }

  out_init.table_uuid = ent.table_uuid;
  out_init.owner_account_id = tb.account_id;
  out_init.num_shards = num_shards;
  out_init.start_ts = start_ts;
  out_init.metadata_json = std::move(meta_json);
  out_init.cls_policy_json = ent.cls_policy_json;
  out_init.masking_policies = std::move(masking_policies);
  return StreamError::success();
}

StreamError StreamManager::poll_change_feed(
    const std::string& table_uuid,
    uint32_t num_shards,
    uint64_t prev_resolved_ts,
    const std::map<std::string, uint64_t>& known_stream_rows,
    ChangeFeedPollState& out_poll) {
  out_poll = ChangeFeedPollState{};
  out_poll.stream_prev_rows = known_stream_rows;
  out_poll.resolved_ts = prev_resolved_ts;

  auto* perc = catalog_->percolator();
  if (!perc || !perc->tso_client()) {
    return StreamError::internal("Percolator client unavailable");
  }

  // Step 1: Allocate fresh read timestamp T.
  uint64_t read_ts = 0;
  int r = perc->tso_client()->alloc_read_ts(read_ts);
  if (r < 0) {
    return StreamError::internal(fmt::format("TSO alloc_read_ts failed: {}", cpp_strerror(-r)));
  }

  // If the table had no streams when the feed started, check FlushState `f`
  // at `read_ts` (raising st.0's max_ts if present). If absent at `read_ts`,
  // no stream can have committed <= read_ts yet.
  uint32_t eff_shards = num_shards;
  if (eff_shards == 0) {
    std::unique_ptr<rados::percolator::Txn> ftxn;
    r = perc->begin_read_only(ftxn, read_ts);
    if (r < 0) {
      return StreamError::internal(fmt::format("begin_read_only(f) failed: {}", cpp_strerror(-r)));
    }
    ceph::buffer::list fval;
    bool ffound = false;
    int fr = ftxn->get(catalog_pool_spec(), stream_shard_oid(table_uuid, 0),
                       flush_state_key(), fval, ffound);
    if (fr == -ENOENT || (fr == 0 && !ffound)) {
      out_poll.resolved_ts = std::max(read_ts, prev_resolved_ts);
      if (perf_) {
        perf_->set(l_rgw_stream_feed_resolved_lag_ms, 0);
      }
      return StreamError::success();
    }
    if (fr < 0) {
      return StreamError::internal(fmt::format("get(f) failed: {}", cpp_strerror(-fr)));
    }
    FlushStateRecord fstate;
    if (!decode_rec(fval, fstate)) {
      return StreamError::internal("Corrupt FlushStateRecord");
    }
    eff_shards = std::max<uint32_t>(1, fstate.num_shards);
  }

  // Step 2: scan_locks("v/") on every shard object st.<table_uuid>.<shard>.
  // CRITICAL: scan_locks raises each shard's Concurrency Manager max_ts to
  // read_ts in the SAME OSD op before scanning L: keys, so no 1PC append can
  // commit at or below the resolved timestamp R we compute below.
  const uint64_t now_ms = now_epoch_ms();
  uint64_t min_lock_start_ts = 0;
  for (uint32_t s = 0; s < eff_shards; ++s) {
    const std::string soid = stream_shard_oid(table_uuid, s);
    std::vector<rados::percolator::LockInfo> locks;
    int lr = perc->scan_locks(catalog_pool_spec(), soid, read_ts, locks, "v/", 4096);
    if (lr < 0) {
      return StreamError::internal(fmt::format("scan_locks({}) failed: {}", soid, cpp_strerror(-lr)));
    }
    for (const auto& lk : locks) {
      if (lk.start_ts <= read_ts && lk.start_ts > 0) {
        if (min_lock_start_ts == 0 || lk.start_ts < min_lock_start_ts) {
          min_lock_start_ts = lk.start_ts;
        }
        // Proactively resolve expired locks so a crashed 2PC/async writer
        // cannot permanently freeze the change feed's resolved timestamp.
        if (lk.created_ms > 0 && (lk.created_ms + lk.ttl_ms + 1000ULL) < now_ms) {
          rados::percolator::TxnOutcome outcome = rados::percolator::TxnOutcome::UNKNOWN;
          (void)perc->resolve_txn_status(lk.primary_pool, lk.primary_oid, lk.primary_key,
                                         lk.start_ts, outcome);
          (void)perc->resolve_locks(catalog_pool_spec(), soid, lk.start_ts);
        }
      }
    }
  }

  // Step 3: Compute monotonic resolved timestamp R.
  uint64_t new_resolved = read_ts;
  if (min_lock_start_ts > 0 && min_lock_start_ts <= read_ts) {
    new_resolved = (min_lock_start_ts > 1) ? (min_lock_start_ts - 1) : 0;
  }
  if (new_resolved < prev_resolved_ts) {
    new_resolved = prev_resolved_ts;
  }

  if (perf_) {
    const uint64_t t_ms = read_ts >> 18;
    const uint64_t r_ms = new_resolved >> 18;
    perf_->set(l_rgw_stream_feed_resolved_lag_ms, (t_ms > r_ms) ? (t_ms - r_ms) : 0);
  }

  out_poll.resolved_ts = new_resolved;
  if (new_resolved <= prev_resolved_ts) {
    return StreamError::success();
  }

  // Step 4: Rescan s/ keys across all shards at `new_resolved` to pick up all
  // existing and newly created streams, then enumerate v/<stream_id> versions
  // strictly in (prev_resolved_ts, new_resolved] via get_versions().
  std::unique_ptr<rados::percolator::Txn> rtxn;
  r = perc->begin_read_only(rtxn, new_resolved);
  if (r < 0) {
    return StreamError::internal(fmt::format("begin_read_only(R) failed: {}", cpp_strerror(-r)));
  }

  std::unique_ptr<rados::percolator::Txn> prev_txn;
  if (prev_resolved_ts > 0) {
    r = perc->begin_read_only(prev_txn, prev_resolved_ts);
    if (r < 0) {
      return StreamError::internal(fmt::format("begin_read_only(prev_R) failed: {}", cpp_strerror(-r)));
    }
  }

  uint64_t capped_resolved = new_resolved;
  constexpr uint32_t kMaxVersionsPerStreamPoll = 2048;

  for (uint32_t s = 0; s < eff_shards; ++s) {
    const std::string soid = stream_shard_oid(table_uuid, s);
    std::string cursor;
    while (true) {
      std::map<std::string, ceph::buffer::list> spage;
      rados::percolator::ScanOptions sopts;
      sopts.start_after = cursor;
      sopts.max_items = 500;
      rados::percolator::ScanResult sres;
      int sr = rtxn->scan_page(catalog_pool_spec(), soid, "s/", spage, sopts, &sres);
      if (sr == -ENOENT) break;
      if (sr == -ESTALE) {
        return StreamError::out_of_range(
            "Stream metadata history pruned by MVCC GC; bootstrap again with a read session");
      }
      if (sr < 0) {
        return StreamError::internal(fmt::format("scan_page(s/) failed: {}", cpp_strerror(-sr)));
      }

      for (const auto& [sk, sbl] : spage) {
        StreamRecord srec;
        if (!decode_rec(sbl, srec)) continue;
        if (srec.state == StreamState::ABORTED) continue;

        std::vector<rados::percolator::KeyVersion> versions;
        bool has_more = false;
        int gr = perc->get_versions(catalog_pool_spec(), soid, visible_key(srec.stream_id),
                                    prev_resolved_ts, new_resolved,
                                    kMaxVersionsPerStreamPoll, versions, &has_more);
        if (gr == -ESTALE) {
          return StreamError::out_of_range(
              "Visibility history pruned by MVCC GC; bootstrap again with a read session");
        }
        if (gr < 0) {
          return StreamError::internal(
              fmt::format("get_versions({}) failed: {}", srec.stream_id, cpp_strerror(-gr)));
        }
        if (versions.empty()) continue;

        if (has_more) {
          // Bound this poll's resolved_ts so no versions are skipped across streams.
          capped_resolved = std::min(capped_resolved, versions.back().commit_ts);
        }

        // Determine the stream's visible row count as of prev_resolved_ts.
        uint64_t prev_rows = 0;
        auto it_prev = out_poll.stream_prev_rows.find(srec.stream_id);
        if (it_prev != out_poll.stream_prev_rows.end()) {
          prev_rows = it_prev->second;
        } else if (prev_txn) {
          ceph::buffer::list pvbl;
          bool pvfound = false;
          int pvr = prev_txn->get(catalog_pool_spec(), soid, visible_key(srec.stream_id),
                                  pvbl, pvfound);
          if (pvr == -ESTALE) {
            return StreamError::out_of_range(
                "Visibility baseline pruned by MVCC GC; bootstrap again with a read session");
          }
          if (pvr < 0) {
            return StreamError::internal(
                fmt::format("get(prev v/{}) failed: {}", srec.stream_id, cpp_strerror(-pvr)));
          }
          if (pvfound) {
            VisibleRecord pvr_rec;
            if (decode_rec(pvbl, pvr_rec)) {
              prev_rows = pvr_rec.rows;
            }
          }
        }

        for (const auto& kv : versions) {
          if (kv.is_delete) continue;
          VisibleRecord vr;
          if (!decode_rec(kv.value, vr)) continue;
          if (vr.rows <= prev_rows) continue;

          if (srec.segments.empty() || srec.segments.front().first_row > prev_rows) {
            return StreamError::out_of_range(fmt::format(
                "Segment covering row {} of stream {} was reclaimed by retention GC; "
                "bootstrap again with a read session",
                prev_rows, srec.stream_id));
          }

          ChangeFeedEvent ev;
          ev.commit_ts = kv.commit_ts;
          ev.stream_id = srec.stream_id;
          ev.arrow_schema_ipc = srec.arrow_schema;
          ev.first_row = prev_rows;
          ev.end_row = vr.rows;

          for (size_t i = 0; i < srec.segments.size(); ++i) {
            const auto& seg = srec.segments[i];
            if (seg.segno > vr.segno) break;
            const uint64_t seg_end_row =
                (i + 1 < srec.segments.size()) ? srec.segments[i + 1].first_row : vr.rows;
            if (seg_end_row <= prev_rows) continue;
            if (seg.first_row >= vr.rows) break;
            ev.segment_oids.push_back(stream_segment_oid(table_uuid, srec.stream_id, seg.segno));
            ev.segment_byte_limits.push_back((seg.segno == vr.segno) ? vr.seg_bytes : seg.bytes);
          }

          out_poll.events.push_back(std::move(ev));
          prev_rows = vr.rows;
        }
        out_poll.stream_prev_rows[srec.stream_id] = prev_rows;
      }

      if (!sres.truncated || sres.next_start_after.empty() || sres.next_start_after == cursor) {
        break;
      }
      cursor = std::move(sres.next_start_after);
    }
  }

  // If any stream hit kMaxVersionsPerStreamPoll, trim events > capped_resolved
  // and recompute stream_prev_rows strictly up to capped_resolved so the next
  // poll resumes cleanly at capped_resolved without losing or duplicating rows.
  if (capped_resolved < new_resolved) {
    out_poll.resolved_ts = capped_resolved;
    out_poll.stream_prev_rows = known_stream_rows;
    std::vector<ChangeFeedEvent> kept;
    kept.reserve(out_poll.events.size());
    for (auto& ev : out_poll.events) {
      if (ev.commit_ts <= capped_resolved) {
        out_poll.stream_prev_rows[ev.stream_id] =
            std::max(out_poll.stream_prev_rows[ev.stream_id], ev.end_row);
        kept.push_back(std::move(ev));
      }
    }
    out_poll.events = std::move(kept);
  }

  // Order strictly by (commit_ts, stream_id, first_row) per spec.
  std::sort(out_poll.events.begin(), out_poll.events.end(),
            [](const ChangeFeedEvent& a, const ChangeFeedEvent& b) {
              return std::tie(a.commit_ts, a.stream_id, a.first_row) <
                     std::tie(b.commit_ts, b.stream_id, b.first_row);
            });

  return StreamError::success();
}

} // namespace rgw::iceberg
