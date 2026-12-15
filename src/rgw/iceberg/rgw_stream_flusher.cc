// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_stream_flusher.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fmt/format.h>
#include <limits>
#include <map>
#include <set>

#include "cls/lock/cls_lock_client.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "common/errno.h"
#include "rgw_iceberg_ffi.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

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

char* dup_cstr(const std::string& s) {
  char* p = static_cast<char*>(std::malloc(s.size() + 1));
  if (p) {
    std::memcpy(p, s.data(), s.size());
    p[s.size()] = '\0';
  }
  return p;
}

struct SalCbCtx {
  const DoutPrefixProvider* dpp;
  ManagedObjectStore* store;
  std::string tenant;
  std::string bucket_name;
};

struct SalWriterWrap {
  const DoutPrefixProvider* dpp;
  std::unique_ptr<ManagedObjectStore::StreamingWriter> sw;
};

int32_t cb_open_writer(void* user_data,
                       const char* rel_key,
                       const char* content_type,
                       void** out_handle,
                       char** out_err) {
  auto* ctx = static_cast<SalCbCtx*>(user_data);
  std::unique_ptr<ManagedObjectStore::StreamingWriter> sw;
  int r = ctx->store->open_streaming_writer(
      ctx->dpp, ctx->tenant, ctx->bucket_name, rel_key,
      content_type ? content_type : "application/octet-stream",
      null_yield, sw);
  if (r < 0) {
    if (out_err) *out_err = dup_cstr(fmt::format("open_streaming_writer({}): {}", rel_key, cpp_strerror(-r)));
    return r;
  }
  auto* wrap = new SalWriterWrap{ctx->dpp, std::move(sw)};
  *out_handle = wrap;
  return 0;
}

int32_t cb_write_chunk(void* handle, const uint8_t* data, size_t len, char** out_err) {
  auto* wrap = static_cast<SalWriterWrap*>(handle);
  int r = wrap->sw->write(reinterpret_cast<const char*>(data), len);
  if (r < 0) {
    if (out_err) *out_err = dup_cstr(fmt::format("streaming write failed: {}", cpp_strerror(-r)));
    return r;
  }
  return 0;
}

int32_t cb_complete_writer(void* handle, char** out_err) {
  auto* wrap = static_cast<SalWriterWrap*>(handle);
  int r = wrap->sw->complete(wrap->dpp, null_yield);
  delete wrap;
  if (r < 0) {
    if (out_err) *out_err = dup_cstr(fmt::format("streaming complete failed: {}", cpp_strerror(-r)));
    return r;
  }
  return 0;
}

void cb_abort_writer(void* handle) {
  auto* wrap = static_cast<SalWriterWrap*>(handle);
  if (wrap) {
    wrap->sw->abort();
    delete wrap;
  }
}

int32_t cb_write_bytes(void* user_data,
                       const char* rel_key,
                       const char* content_type,
                       const uint8_t* data,
                       size_t len,
                       char** out_err) {
  auto* ctx = static_cast<SalCbCtx*>(user_data);
  int r = ctx->store->write_bytes_exclusive(
      ctx->dpp, ctx->tenant, ctx->bucket_name, rel_key,
      content_type ? content_type : "application/octet-stream",
      reinterpret_cast<const char*>(data), len, null_yield);
  if (r < 0) {
    if (out_err) *out_err = dup_cstr(fmt::format("write_bytes_exclusive({}): {}", rel_key, cpp_strerror(-r)));
    return r;
  }
  return 0;
}

int32_t cb_read_bytes(void* user_data,
                      const char* rel_key,
                      uint8_t** out_data,
                      size_t* out_len,
                      char** out_err) {
  auto* ctx = static_cast<SalCbCtx*>(user_data);
  uint64_t sz = 0;
  int r = ctx->store->stat_object(ctx->dpp, ctx->tenant, ctx->bucket_name, rel_key, sz, null_yield);
  if (r < 0) {
    if (out_err) *out_err = dup_cstr(fmt::format("stat_object({}): {}", rel_key, cpp_strerror(-r)));
    return r;
  }
  std::string buf;
  if (sz > 0) {
    r = ctx->store->read_object_range(ctx->dpp, ctx->tenant, ctx->bucket_name, rel_key, 0, sz, buf, null_yield);
    if (r < 0) {
      if (out_err) *out_err = dup_cstr(fmt::format("read_object_range({}): {}", rel_key, cpp_strerror(-r)));
      return r;
    }
  }
  if (buf.empty()) {
    *out_data = nullptr;
    *out_len = 0;
    return 0;
  }
  uint8_t* raw = static_cast<uint8_t*>(std::malloc(buf.size()));
  if (!raw) {
    if (out_err) *out_err = dup_cstr("out of memory");
    return -ENOMEM;
  }
  std::memcpy(raw, buf.data(), buf.size());
  *out_data = raw;
  *out_len = buf.size();
  return 0;
}

void cb_free_buf(void* p) {
  std::free(p);
}

struct ParsedFlushBuild {
  int64_t snapshot_id = -1;
  uint64_t rows_flushed = 0;
  uint64_t bytes_written = 0;
  std::vector<std::string> data_file_keys;
  std::string manifest_key;
  std::string manifest_list_key;
  std::string manifest_file_json;
  std::string commit_req_json;
};

bool parse_flush_build_json(const std::string& json_str, ParsedFlushBuild& out) {
  JSONParser jp;
  if (!jp.parse(json_str.c_str(), static_cast<int>(json_str.size()))) {
    return false;
  }
  JSONDecoder::decode_json("snapshot_id", out.snapshot_id, &jp);
  JSONDecoder::decode_json("rows_flushed", out.rows_flushed, &jp);
  JSONDecoder::decode_json("bytes_written", out.bytes_written, &jp);
  JSONDecoder::decode_json("data_file_keys", out.data_file_keys, &jp);
  JSONDecoder::decode_json("manifest_key", out.manifest_key, &jp);
  JSONDecoder::decode_json("manifest_list_key", out.manifest_list_key, &jp);
  JSONDecoder::decode_json("manifest_file_json", out.manifest_file_json, &jp);
  JSONDecoder::decode_json("commit_req_json", out.commit_req_json, &jp);
  return out.snapshot_id > 0 && !out.commit_req_json.empty();
}

struct ParsedFlushRebase {
  int64_t snapshot_id = -1;
  std::string manifest_list_key;
  std::string commit_req_json;
};

bool parse_flush_rebase_json(const std::string& json_str, ParsedFlushRebase& out) {
  JSONParser jp;
  if (!jp.parse(json_str.c_str(), static_cast<int>(json_str.size()))) {
    return false;
  }
  JSONDecoder::decode_json("snapshot_id", out.snapshot_id, &jp);
  JSONDecoder::decode_json("manifest_list_key", out.manifest_list_key, &jp);
  JSONDecoder::decode_json("commit_req_json", out.commit_req_json, &jp);
  return out.snapshot_id > 0 && !out.commit_req_json.empty();
}

} // anonymous namespace

StreamFlusher::StreamFlusher(CephContext* cct,
                             const DoutPrefixProvider* dpp,
                             StreamManager* manager)
    : cct_(cct),
      dpp_(dpp),
      mgr_(manager),
      cookie_prefix_("rgw-stream-flush-" + generate_uuid_v4().substr(0, 12)) {}

StreamFlusher::~StreamFlusher() {
  stop();
}

void StreamFlusher::start() {
  std::lock_guard lk(mu_);
  if (!workers_.empty()) {
    return;
  }
  const size_t n = static_cast<size_t>(cct_->_conf.get_val<uint64_t>("rgw_stream_flush_threads"));
  if (n == 0) {
    return;
  }
  stopping_ = false;
  workers_.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    workers_.emplace_back([this, i]() { worker_loop(i); });
  }
}

void StreamFlusher::stop() {
  {
    std::lock_guard lk(mu_);
    stopping_ = true;
  }
  cv_.notify_all();
  for (auto& t : workers_) {
    if (t.joinable()) {
      t.join();
    }
  }
  workers_.clear();
}

void StreamFlusher::worker_loop(size_t worker_idx) {
  while (true) {
    {
      std::unique_lock lk(mu_);
      const uint64_t interval_s = std::clamp<uint64_t>(
          static_cast<uint64_t>(
              cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_flush_interval").count()) / 4,
          1, 15);
      cv_.wait_for(lk, std::chrono::seconds(interval_s + (worker_idx % 3)),
                   [this]() { return stopping_; });
      if (stopping_) {
        break;
      }
    }
    if (!mgr_ || !mgr_->catalog() || !mgr_->catalog()->is_meta_master()) {
      continue;
    }
    (void)sweep_active_tables(/*force=*/false);
  }
}

int StreamFlusher::sweep_active_tables(bool force) {
  if (!mgr_) return -EINVAL;
  librados::IoCtx cat_io;
  int r = mgr_->open_catalog_ioctx(cat_io);
  if (r < 0) return r;

  std::string start_after;
  while (true) {
    {
      std::lock_guard lk(mu_);
      if (stopping_) break;
    }
    std::map<std::string, ceph::buffer::list> entries;
    bool more = false;
    r = cat_io.omap_get_vals2(STREAMS_ACTIVE_OID, start_after, "", 256, &entries, &more);
    if (r == -ENOENT) {
      return 0;
    }
    if (r < 0) {
      return r;
    }
    if (entries.empty()) break;

    for (const auto& [table_uuid, _] : entries) {
      start_after = table_uuid;
      {
        std::lock_guard lk(mu_);
        if (stopping_) return 0;
      }
      (void)flush_table_once(table_uuid, force, nullptr);
    }
    if (!more) break;
  }
  return 0;
}

int StreamFlusher::run_stream_expiry(const std::string& table_uuid, uint32_t num_shards) {
  auto* perc = mgr_->catalog()->percolator();
  const std::string& pool = mgr_->catalog_pool_spec();
  const uint64_t now = now_epoch_ms();
  const uint64_t idle_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_idle_timeout").count()) * 1000ULL;
  const uint64_t pending_ttl_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_pending_ttl").count()) * 1000ULL;

  for (uint32_t shard = 0; shard < num_shards; ++shard) {
    const std::string soid = stream_shard_oid(table_uuid, shard);
    std::map<std::string, ceph::buffer::list> sitems;
    int r = perc->snapshot_scan(pool, soid, "s/", sitems, 1000);
    if (r == -ENOENT || r < 0) continue;

    for (const auto& [sk, sbl] : sitems) {
      StreamRecord srec;
      if (!decode_rec(sbl, srec)) continue;

      bool should_finalize = false;
      bool should_abort = false;
      if (srec.state == StreamState::OPEN) {
        if (srec.type == StreamType::COMMITTED || srec.type == StreamType::DEFAULT) {
          if (now > srec.last_activity_ms + idle_ms) {
            should_finalize = true;
          }
        } else if (srec.type == StreamType::PENDING) {
          if (now > srec.created_ms + pending_ttl_ms) {
            should_abort = true;
          }
        } else if (srec.type == StreamType::BUFFERED) {
          if (now > srec.last_activity_ms + pending_ttl_ms) {
            should_finalize = true;
          }
        }
      } else if (srec.state == StreamState::FINALIZED && srec.type == StreamType::PENDING) {
        if (now > srec.created_ms + pending_ttl_ms) {
          should_abort = true;
        }
      }

      if (!should_finalize && !should_abort) continue;

      (void)perc->run([&](rados::percolator::Txn& txn) -> int {
        ceph::buffer::list cur_sbl, cur_vbl;
        bool sfound = false, vfound = false;
        int gr = txn.get(pool, soid, sk, cur_sbl, sfound);
        if (gr < 0 || !sfound) return 0;
        StreamRecord cur;
        if (!decode_rec(cur_sbl, cur)) return 0;
        if (cur.state == StreamState::ABORTED || cur.state == StreamState::COMMITTED) return 0;

        if (should_abort) {
          cur.state = StreamState::ABORTED;
        } else {
          VisibleRecord vrec;
          gr = txn.get(pool, soid, visible_key(cur.stream_id), cur_vbl, vfound);
          if (gr < 0) return gr;
          if (vfound) (void)decode_rec(cur_vbl, vrec);
          cur.state = StreamState::FINALIZED;
          cur.final_rows = vrec.rows;
          if (!cur.segments.empty()) {
            cur.segments.back().row_count = vrec.rows - cur.segments.back().first_row;
            cur.segments.back().bytes = vrec.seg_bytes;
          }
        }
        cur.last_activity_ms = now;
        return txn.put(pool, soid, sk, encode_rec(cur), rados::percolator::AssertMode::EXISTS);
      });
    }
  }
  return 0;
}

int StreamFlusher::run_segment_gc(const std::string& table_uuid,
                                  uint32_t num_shards,
                                  uint64_t* out_deleted) {
  if (out_deleted) *out_deleted = 0;
  auto* perc = mgr_->catalog()->percolator();
  const std::string& pool = mgr_->catalog_pool_spec();
  const uint64_t now = now_epoch_ms();
  const uint64_t retention_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_log_retention").count()) * 1000ULL;

  // Determine oldest live read session read_ts on this table (0 if none live).
  uint64_t oldest_live_read_ts = 0;
  {
    std::map<std::string, ceph::buffer::list> ritems;
    int rr = perc->snapshot_scan(pool, read_session_oid(table_uuid), "r/", ritems, 1000);
    if (rr == 0) {
      for (const auto& [rk, rbl] : ritems) {
        ReadSessionRecord rs;
        if (decode_rec(rbl, rs) && now <= rs.expires_ms && rs.read_ts > 0) {
          if (oldest_live_read_ts == 0 || rs.read_ts < oldest_live_read_ts) {
            oldest_live_read_ts = rs.read_ts;
          }
        }
      }
    }
  }

  uint64_t deleted = 0;
  for (uint32_t shard = 0; shard < num_shards; ++shard) {
    const std::string soid = stream_shard_oid(table_uuid, shard);
    std::map<std::string, ceph::buffer::list> sitems;
    int r = perc->snapshot_scan(pool, soid, "s/", sitems, 1000);
    if (r == -ENOENT || r < 0) continue;

    for (const auto& [sk, sbl] : sitems) {
      StreamRecord srec;
      if (!decode_rec(sbl, srec) || srec.segments.empty()) continue;

      if (srec.state == StreamState::ABORTED) {
        // Segments of aborted streams were never visible -> delete at once.
        std::vector<uint32_t> to_delete;
        for (const auto& seg : srec.segments) {
          to_delete.push_back(seg.segno);
        }
        int tr = perc->run([&](rados::percolator::Txn& txn) -> int {
          ceph::buffer::list cur_bl;
          bool found = false;
          int gr = txn.get(pool, soid, sk, cur_bl, found);
          if (gr < 0 || !found) return 0;
          StreamRecord cur;
          if (!decode_rec(cur_bl, cur) || cur.state != StreamState::ABORTED) return 0;
          cur.segments.clear();
          return txn.put(pool, soid, sk, encode_rec(cur), rados::percolator::AssertMode::EXISTS);
        });
        if (tr == 0) {
          for (uint32_t segno : to_delete) {
            if (mgr_->remove_segment_object(stream_segment_oid(table_uuid, srec.stream_id, segno)) == 0) {
              ++deleted;
              if (mgr_->perf()) mgr_->perf()->inc(l_rgw_stream_segments_deleted);
            }
          }
        }
        continue;
      }

      // Check current watermark and watermark at oldest_live_read_ts.
      ceph::buffer::list wbl;
      bool wfound = false;
      if (perc->snapshot_get(pool, soid, watermark_key(srec.stream_id), wbl, wfound) < 0 || !wfound) {
        continue;
      }
      WatermarkRecord cur_w;
      if (!decode_rec(wbl, cur_w)) continue;

      uint64_t safe_flushed = cur_w.flushed_rows;
      if (oldest_live_read_ts > 0) {
        std::unique_ptr<rados::percolator::Txn> rtxn;
        if (perc->begin_read_only(rtxn, oldest_live_read_ts) == 0) {
          ceph::buffer::list owbl;
          bool owfound = false;
          if (rtxn->get(pool, soid, watermark_key(srec.stream_id), owbl, owfound) == 0) {
            if (owfound) {
              WatermarkRecord ow;
              if (decode_rec(owbl, ow)) {
                safe_flushed = std::min(safe_flushed, ow.flushed_rows);
              } else {
                safe_flushed = 0;
              }
            } else {
              safe_flushed = 0;
            }
          } else {
            safe_flushed = 0;
          }
        } else {
          safe_flushed = 0;
        }
      }

      // Find segments wholly below safe_flushed and older than rgw_stream_log_retention.
      std::set<uint32_t> delete_segnos;
      for (size_t i = 0; i < srec.segments.size(); ++i) {
        const auto& seg = srec.segments[i];
        // Never GC the active tail segment of an OPEN stream!
        const bool is_last = (i + 1 == srec.segments.size());
        if (is_last && srec.state == StreamState::OPEN) {
          continue;
        }
        const uint64_t seg_end = !is_last
                                     ? srec.segments[i + 1].first_row
                                     : (seg.first_row + seg.row_count);
        if (seg_end > safe_flushed) {
          continue;
        }
        if (now < seg.last_append_ms + retention_ms) {
          continue;
        }
        delete_segnos.insert(seg.segno);
      }

      if (delete_segnos.empty()) continue;

      int tr = perc->run([&](rados::percolator::Txn& txn) -> int {
        ceph::buffer::list cur_bl;
        bool found = false;
        int gr = txn.get(pool, soid, sk, cur_bl, found);
        if (gr < 0 || !found) return 0;
        StreamRecord cur;
        if (!decode_rec(cur_bl, cur)) return 0;
        std::erase_if(cur.segments, [&](const SegmentRef& sr) {
          return delete_segnos.contains(sr.segno);
        });
        return txn.put(pool, soid, sk, encode_rec(cur), rados::percolator::AssertMode::EXISTS);
      });
      if (tr == 0) {
        for (uint32_t segno : delete_segnos) {
          if (mgr_->remove_segment_object(stream_segment_oid(table_uuid, srec.stream_id, segno)) == 0) {
            ++deleted;
            if (mgr_->perf()) mgr_->perf()->inc(l_rgw_stream_segments_deleted);
          }
        }
      }
    }
  }

  if (out_deleted) *out_deleted = deleted;
  return 0;
}

int StreamFlusher::flush_table_once(const std::string& table_uuid,
                                    bool force,
                                    FlushCycleSummary* out_summary) {
  if (out_summary) *out_summary = FlushCycleSummary{};
  if (!mgr_ || !mgr_->catalog()) return -EINVAL;

  librados::IoCtx cat_io;
  int r = mgr_->open_catalog_ioctx(cat_io);
  if (r < 0) return r;

  const std::string lock_oid = stream_shard_oid(table_uuid, 0);
  const std::string cookie = cookie_prefix_ + "-" + generate_uuid_v4().substr(0, 8);
  const uint64_t lease_secs = std::max<uint64_t>(
      5, static_cast<uint64_t>(
             cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_flush_lease").count()));

  auto acquire_or_renew_lease = [&]() -> int {
    librados::ObjectWriteOperation lock_op;
    utime_t dur(static_cast<time_t>(lease_secs), 0);
    rados::cls::lock::lock(&lock_op, STREAM_FLUSH_LOCK_NAME, ClsLockType::EXCLUSIVE,
                           cookie, "", "rgw stream flush lease",
                           dur, LOCK_FLAG_MAY_RENEW);
    return cat_io.operate(lock_oid, &lock_op);
  };

  r = acquire_or_renew_lease();
  if (r == -EBUSY || r == -EEXIST) {
    return 0; // Another gateway holds the table flush lease
  }
  if (r < 0) {
    return r;
  }

  auto release_lease = [&]() {
    librados::ObjectWriteOperation unlock_op;
    rados::cls::lock::unlock(&unlock_op, STREAM_FLUSH_LOCK_NAME, cookie);
    (void)cat_io.operate(lock_oid, &unlock_op);
  };

  auto* perc = mgr_->catalog()->percolator();
  const std::string& pool = mgr_->catalog_pool_spec();

  // Step 1: Take read timestamp F and snapshot all stream state + table pointer at F.
  uint64_t flush_ts = 0;
  r = perc->tso_client()->alloc_read_ts(flush_ts);
  if (r < 0) {
    release_lease();
    return r;
  }

  std::unique_ptr<rados::percolator::Txn> rtxn;
  r = perc->begin_read_only(rtxn, flush_ts);
  if (r < 0) {
    release_lease();
    return r;
  }

  ceph::buffer::list fval;
  bool ffound = false;
  r = rtxn->get(pool, lock_oid, flush_state_key(), fval, ffound);
  if (r == -ENOENT || (r == 0 && !ffound)) {
    mgr_->unmark_table_active(table_uuid);
    release_lease();
    return 0;
  }
  if (r < 0) {
    release_lease();
    return r;
  }

  FlushStateRecord fstate;
  if (!decode_rec(fval, fstate)) {
    release_lease();
    return -EIO;
  }
  const uint32_t num_shards = std::max<uint32_t>(1, fstate.num_shards);

  // Expire idle/stale streams before scanning flushable ranges.
  (void)run_stream_expiry(table_uuid, num_shards);

  // Resolve table entity at F via u/<table_uuid> -> e/<ns>/<table>.
  const std::string tb_oid = table_bucket_catalog_oid(fstate.table_bucket_uuid);
  ceph::buffer::list ubl;
  bool ufound = false;
  r = rtxn->get(pool, tb_oid, uuid_index_key(table_uuid), ubl, ufound);
  if (r == -ENOENT || (r == 0 && !ufound)) {
    // Table was dropped! Run segment GC for aborted streams and unmark active.
    uint64_t del = 0;
    (void)run_segment_gc(table_uuid, num_shards, &del);
    if (out_summary) out_summary->segments_deleted = del;
    mgr_->unmark_table_active(table_uuid);
    release_lease();
    return 0;
  }
  if (r < 0) {
    release_lease();
    return r;
  }

  EntityUuidIndex uidx;
  if (!deserialize_record(ubl.to_str(), uidx)) {
    release_lease();
    return -EIO;
  }

  const std::string ekey = entity_key(uidx.ns_levels, uidx.name);
  ceph::buffer::list ebl;
  bool efound = false;
  r = rtxn->get(pool, tb_oid, ekey, ebl, efound);
  if (r < 0 || !efound) {
    release_lease();
    return r < 0 ? r : -ENOENT;
  }
  EntityRecord ent;
  if (!deserialize_record(ebl.to_str(), ent)) {
    release_lease();
    return -EIO;
  }

  // Scan s/, v/, w/ across all shards at F.
  struct FlushStreamWork {
    std::string stream_id;
    std::string shard_oid;
    StreamRecord srec;
    VisibleRecord vrec;
    bool had_watermark = false;
    ceph::buffer::list orig_w_bl;
    uint64_t flushed_rows = 0;
    std::vector<std::string> seg_blobs;
  };

  std::vector<FlushStreamWork> work;
  bool any_open_or_pending = false;
  bool any_aborted_with_segs = false;
  uint64_t est_unflushed_bytes = 0;
  uint64_t oldest_unflushed_ms = std::numeric_limits<uint64_t>::max();

  for (uint32_t shard = 0; shard < num_shards; ++shard) {
    const std::string soid = stream_shard_oid(table_uuid, shard);
    std::map<std::string, StreamRecord> s_map;
    std::map<std::string, VisibleRecord> v_map;
    std::map<std::string, std::pair<WatermarkRecord, ceph::buffer::list>> w_map;

    auto scan_pfx = [&](const std::string& pfx, auto&& on_item) -> int {
      std::string cursor;
      while (true) {
        std::map<std::string, ceph::buffer::list> items;
        rados::percolator::ScanOptions sopts;
        sopts.start_after = cursor;
        sopts.max_items = 512;
        rados::percolator::ScanResult sres;
        int sr = rtxn->scan_page(pool, soid, pfx, items, sopts, &sres);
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

    if (scan_pfx("s/", [&](const std::string& sid, const ceph::buffer::list& bl) {
          StreamRecord rec;
          if (decode_rec(bl, rec)) s_map[sid] = std::move(rec);
        }) < 0 ||
        scan_pfx("v/", [&](const std::string& sid, const ceph::buffer::list& bl) {
          VisibleRecord rec;
          if (decode_rec(bl, rec)) v_map[sid] = rec;
        }) < 0 ||
        scan_pfx("w/", [&](const std::string& sid, const ceph::buffer::list& bl) {
          WatermarkRecord rec;
          if (decode_rec(bl, rec)) w_map[sid] = {rec, bl};
        }) < 0) {
      release_lease();
      return -EIO;
    }

    for (auto& [sid, srec] : s_map) {
      if (srec.state == StreamState::ABORTED) {
        if (!srec.segments.empty()) any_aborted_with_segs = true;
        continue;
      }
      if (srec.state == StreamState::OPEN ||
          (srec.state == StreamState::FINALIZED && srec.type == StreamType::PENDING)) {
        any_open_or_pending = true;
      }
      auto vit = v_map.find(sid);
      if (vit == v_map.end()) continue;
      const VisibleRecord& vrec = vit->second;

      uint64_t flushed = 0;
      bool had_w = false;
      ceph::buffer::list orig_w_bl;
      if (auto wit = w_map.find(sid); wit != w_map.end()) {
        flushed = wit->second.first.flushed_rows;
        orig_w_bl = wit->second.second;
        had_w = true;
      }
      if (vrec.rows <= flushed) continue;

      if (vrec.last_append_ms > 0 && vrec.last_append_ms < oldest_unflushed_ms) {
        oldest_unflushed_ms = vrec.last_append_ms;
      }
      for (const auto& seg : srec.segments) {
        if (seg.segno <= vrec.segno) {
          est_unflushed_bytes += (seg.segno == vrec.segno) ? vrec.seg_bytes : seg.bytes;
        }
      }

      FlushStreamWork fw;
      fw.stream_id = sid;
      fw.shard_oid = soid;
      fw.srec = std::move(srec);
      fw.vrec = vrec;
      fw.had_watermark = had_w;
      fw.orig_w_bl = std::move(orig_w_bl);
      fw.flushed_rows = flushed;
      work.push_back(std::move(fw));
    }
  }

  // Check flush trigger thresholds unless forced.
  const uint64_t now = now_epoch_ms();
  const uint64_t flush_bytes_thresh = cct_->_conf.get_val<Option::size_t>("rgw_stream_flush_bytes");
  const uint64_t flush_interval_ms = static_cast<uint64_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_flush_interval").count()) * 1000ULL;

  const bool due = force ||
                   (!work.empty() &&
                    (est_unflushed_bytes >= flush_bytes_thresh ||
                     (oldest_unflushed_ms != std::numeric_limits<uint64_t>::max() &&
                      now >= oldest_unflushed_ms + flush_interval_ms)));

  if (!work.empty() && due) {
    // Load current table metadata JSON at F.
    std::string mb, mk;
    if (!parse_s3_uri(ent.metadata_location, mb, mk)) {
      release_lease();
      return -EIO;
    }
    std::string meta_json;
    r = mgr_->catalog()->obj_store()->read_metadata_json(
        dpp_, fstate.tenant, mb, mk, meta_json, null_yield);
    if (r < 0) {
      release_lease();
      return r;
    }

    // Step 3: Read overlapping segment bytes for every stream in `work`.
    std::vector<RgwStreamFlushInputC> c_inputs;
    std::vector<std::vector<const uint8_t*>> blob_ptrs;
    std::vector<std::vector<size_t>> blob_lens;
    c_inputs.reserve(work.size());
    blob_ptrs.reserve(work.size());
    blob_lens.reserve(work.size());

    for (auto& fw : work) {
      for (size_t i = 0; i < fw.srec.segments.size(); ++i) {
        const auto& seg = fw.srec.segments[i];
        if (seg.segno > fw.vrec.segno) break;
        const uint64_t seg_start = seg.first_row;
        const uint64_t seg_end =
            (i + 1 < fw.srec.segments.size() && fw.srec.segments[i + 1].segno <= fw.vrec.segno)
                ? fw.srec.segments[i + 1].first_row
                : fw.vrec.rows;
        if (seg_end > fw.flushed_rows && seg_start < fw.vrec.rows) {
          const std::string seg_oid = stream_segment_oid(table_uuid, fw.stream_id, seg.segno);
          const uint64_t byte_lim = (seg.segno == fw.vrec.segno) ? fw.vrec.seg_bytes : seg.bytes;
          std::string blob;
          r = mgr_->read_segment_bytes(seg_oid, byte_lim, blob);
          if (r < 0) {
            release_lease();
            return r;
          }
          if (!blob.empty()) {
            fw.seg_blobs.push_back(std::move(blob));
          }
        }
      }
      std::vector<const uint8_t*> ptrs;
      std::vector<size_t> lens;
      for (const auto& b : fw.seg_blobs) {
        ptrs.push_back(reinterpret_cast<const uint8_t*>(b.data()));
        lens.push_back(b.size());
      }
      blob_ptrs.push_back(std::move(ptrs));
      blob_lens.push_back(std::move(lens));

      RgwStreamFlushInputC ci{};
      ci.arrow_schema_ipc = reinterpret_cast<const uint8_t*>(fw.srec.arrow_schema.data());
      ci.arrow_schema_len = fw.srec.arrow_schema.size();
      ci.start_row = fw.flushed_rows;
      ci.end_row = fw.vrec.rows;
      ci.seg_blobs = blob_ptrs.back().data();
      ci.seg_lens = blob_lens.back().data();
      ci.seg_count = blob_ptrs.back().size();
      c_inputs.push_back(ci);
    }

    // Renew flush lease before Parquet encoding & SAL upload.
    (void)acquire_or_renew_lease();

    // Steps 4–6: Build Parquet files, Avro manifest, and Avro manifest list in Rust!
    const std::string cycle_id = generate_uuid_v4();
    const size_t flush_mem = static_cast<size_t>(
        cct_->_conf.get_val<Option::size_t>("rgw_stream_flush_memory"));

    SalCbCtx sal_ctx{dpp_, mgr_->catalog()->obj_store(), fstate.tenant, fstate.backing_bucket_name};
    RgwStreamSalCallbacks sal_cb{};
    sal_cb.user_data = &sal_ctx;
    sal_cb.open_writer = cb_open_writer;
    sal_cb.write_chunk = cb_write_chunk;
    sal_cb.complete_writer = cb_complete_writer;
    sal_cb.abort_writer = cb_abort_writer;
    sal_cb.write_bytes = cb_write_bytes;
    sal_cb.read_bytes = cb_read_bytes;
    sal_cb.free_cb_buf = cb_free_buf;

    char* res_json_ptr = nullptr;
    char* err_ptr = nullptr;
    int32_t rc = rgw_stream_build_flush(
        meta_json.c_str(), c_inputs.data(), c_inputs.size(),
        cycle_id.c_str(), flush_mem, sal_cb, &res_json_ptr, &err_ptr);
    if (rc != 0) {
      ldout(cct_, 2) << "rgw_stream_flusher: build_flush failed for table " << table_uuid
                     << ": " << (err_ptr ? err_ptr : "unknown error") << dendl;
      if (err_ptr) rgw_iceberg_free_string(err_ptr);
      if (res_json_ptr) rgw_iceberg_free_string(res_json_ptr);
      release_lease();
      return -EIO;
    }

    ParsedFlushBuild built;
    const bool parsed_ok = res_json_ptr && parse_flush_build_json(res_json_ptr, built);
    if (res_json_ptr) rgw_iceberg_free_string(res_json_ptr);
    if (err_ptr) rgw_iceberg_free_string(err_ptr);
    if (!parsed_ok) {
      release_lease();
      return -EIO;
    }

    StreamManager::maybe_inject_fault("after_flush_write");

    std::vector<std::string> written_mlists{built.manifest_list_key};
    auto cleanup_all_files = [&]() {
      for (const auto& k : built.data_file_keys) {
        (void)mgr_->catalog()->obj_store()->delete_metadata_file(
            dpp_, fstate.tenant, fstate.backing_bucket_name, k, null_yield);
      }
      if (!built.manifest_key.empty()) {
        (void)mgr_->catalog()->obj_store()->delete_metadata_file(
            dpp_, fstate.tenant, fstate.backing_bucket_name, built.manifest_key, null_yield);
      }
      for (const auto& ml : written_mlists) {
        (void)mgr_->catalog()->obj_store()->delete_metadata_file(
            dpp_, fstate.tenant, fstate.backing_bucket_name, ml, null_yield);
      }
    };

    // Step 7: Combined atomic Percolator commit (table pointer + w/<stream_id> + f)
    // with automatic rebase on concurrent Iceberg snapshot conflicts!
    const int max_retries = std::max<int>(
        1, static_cast<int>(cct_->_conf.get_val<uint64_t>("rgw_iceberg_commit_retries")));
    int64_t cur_snapshot_id = built.snapshot_id;
    std::string cur_commit_req = built.commit_req_json;

    bool committed = false;
    uint64_t committed_ts = 0;

    for (int attempt = 0; attempt < max_retries; ++attempt) {
      (void)acquire_or_renew_lease();

      std::vector<ExtraPercolatorWrite> extras;
      extras.reserve(work.size() + 1);
      for (const auto& fw : work) {
        WatermarkRecord new_w;
        new_w.flushed_rows = fw.vrec.rows;

        ExtraPercolatorWrite ew;
        ew.pool = pool;
        ew.oid = fw.shard_oid;
        ew.key = watermark_key(fw.stream_id);
        ew.value = encode_rec(new_w);
        ew.assert_mode = fw.had_watermark ? rados::percolator::AssertMode::EXISTS
                                          : rados::percolator::AssertMode::NONE;
        // Read-check: abort if another flusher already advanced w/ since F!
        ew.check_existing = true;
        ew.expected_found = fw.had_watermark;
        ew.check_bytes = fw.had_watermark;
        ew.expected_value = fw.orig_w_bl;
        extras.push_back(std::move(ew));
      }

      FlushStateRecord next_f = fstate;
      next_f.last_snapshot_id = cur_snapshot_id;
      next_f.cycles = fstate.cycles + 1;
      {
        ExtraPercolatorWrite fw_state;
        fw_state.pool = pool;
        fw_state.oid = lock_oid;
        fw_state.key = flush_state_key();
        fw_state.value = encode_rec(next_f);
        fw_state.assert_mode = rados::percolator::AssertMode::EXISTS;
        extras.push_back(std::move(fw_state));
      }

      CommitTableResult cres;
      rados::percolator::TxnOutcome outcome = rados::percolator::TxnOutcome::ABORTED;
      auto cerr = mgr_->catalog()->commit_table_internal(
          dpp_, fstate.table_bucket_uuid, fstate.tenant, fstate.backing_bucket_name,
          uidx.ns_levels, uidx.name, cur_commit_req, extras, null_yield, cres, &outcome);

      if (cerr.ok()) {
        committed = true;
        committed_ts = cres.commit_ts;
        if (mgr_->perf()) {
          mgr_->perf()->inc(l_rgw_stream_flush_cycles);
          mgr_->perf()->inc(l_rgw_stream_flush_rows, built.rows_flushed);
        }
        break;
      }

      if (outcome == rados::percolator::TxnOutcome::UNKNOWN) {
        // Spec: keep written files and release lease; next cycle reads w/ fresh.
        if (mgr_->perf()) mgr_->perf()->inc(l_rgw_stream_flush_unknown);
        ldout(cct_, 2) << "rgw_stream_flusher: flush commit UNKNOWN for table "
                       << table_uuid << "; keeping files and releasing lease" << dendl;
        release_lease();
        return -EIO;
      }

      // If watermark w/ moved underneath us (another flusher won), stop and delete files.
      if (cerr.http_status == 409 &&
          (cerr.message.find("Extra write") != std::string::npos)) {
        cleanup_all_files();
        release_lease();
        return 0;
      }

      // Otherwise, if 409 from concurrent Iceberg commit (e.g. Spark rewrite_data_files),
      // rebase ONLY the manifest list, reusing Parquet files and manifest verbatim!
      if (cerr.http_status == 409 && attempt + 1 < max_retries) {
        if (mgr_->perf()) mgr_->perf()->inc(l_rgw_stream_flush_conflicts);
        StreamManager::maybe_inject_fault("during_flush_rebase");

        ceph::buffer::list fresh_ebl;
        bool fresh_found = false;
        if (perc->snapshot_get(pool, tb_oid, ekey, fresh_ebl, fresh_found) < 0 || !fresh_found) {
          cleanup_all_files();
          release_lease();
          return -ENOENT;
        }
        EntityRecord fresh_ent;
        if (!deserialize_record(fresh_ebl.to_str(), fresh_ent)) {
          cleanup_all_files();
          release_lease();
          return -EIO;
        }
        std::string fmb, fmk, fresh_meta;
        if (!parse_s3_uri(fresh_ent.metadata_location, fmb, fmk) ||
            mgr_->catalog()->obj_store()->read_metadata_json(
                dpp_, fstate.tenant, fmb, fmk, fresh_meta, null_yield) < 0) {
          cleanup_all_files();
          release_lease();
          return -EIO;
        }

        char* reb_json = nullptr;
        char* reb_err = nullptr;
        int32_t rrc = rgw_stream_rebase_flush(
            fresh_meta.c_str(), built.manifest_file_json.c_str(),
            cycle_id.c_str(), sal_cb, &reb_json, &reb_err);
        ParsedFlushRebase rebased;
        const bool reb_ok = (rrc == 0 && reb_json && parse_flush_rebase_json(reb_json, rebased));
        if (reb_json) rgw_iceberg_free_string(reb_json);
        if (reb_err) rgw_iceberg_free_string(reb_err);
        if (!reb_ok) {
          cleanup_all_files();
          release_lease();
          return -EIO;
        }

        cur_snapshot_id = rebased.snapshot_id;
        cur_commit_req = std::move(rebased.commit_req_json);
        written_mlists.push_back(std::move(rebased.manifest_list_key));
        continue;
      }

      // Non-retryable ABORTED error -> clean up written files.
      cleanup_all_files();
      release_lease();
      return -EIO;
    }

    if (!committed) {
      cleanup_all_files();
      release_lease();
      return -ECANCELED;
    }

    if (out_summary) {
      out_summary->flushed = true;
      out_summary->rows_flushed = built.rows_flushed;
      out_summary->bytes_written = built.bytes_written;
      out_summary->snapshot_id = cur_snapshot_id;
      out_summary->commit_ts = committed_ts;
    }
  }

  // End-of-cycle Segment GC.
  uint64_t segs_deleted = 0;
  (void)run_segment_gc(table_uuid, num_shards, &segs_deleted);
  if (out_summary) {
    out_summary->segments_deleted = segs_deleted;
  }

  // If no open/pending streams and nothing unflushed and no aborted segments remain,
  // remove the table from `streams.active`.
  if (!any_open_or_pending && !any_aborted_with_segs &&
      (work.empty() || (out_summary && out_summary->flushed))) {
    mgr_->unmark_table_active(table_uuid);
  }

  release_lease();
  return 0;
}

} // namespace rgw::iceberg
