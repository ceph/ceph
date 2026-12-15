// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_stream_manager.h"

namespace rgw::iceberg {

struct FlushCycleSummary {
  bool flushed = false;
  uint64_t rows_flushed = 0;
  uint64_t bytes_written = 0;
  int64_t snapshot_id = -1;
  uint64_t commit_ts = 0;
  uint64_t segments_deleted = 0;
};

class StreamFlusher {
public:
  StreamFlusher(CephContext* cct,
                const DoutPrefixProvider* dpp,
                StreamManager* manager);
  ~StreamFlusher();

  StreamFlusher(const StreamFlusher&) = delete;
  StreamFlusher& operator=(const StreamFlusher&) = delete;

  void start();
  void stop();

  // Execute one flush + segment-GC cycle for a specific table.
  // If `force` is true, flush any unflushed visible rows immediately regardless
  // of `rgw_stream_flush_bytes` / `rgw_stream_flush_interval` thresholds.
  int flush_table_once(const std::string& table_uuid,
                       bool force,
                       FlushCycleSummary* out_summary = nullptr);

  // Trigger a sweep across all active tables in `streams.active`.
  int sweep_active_tables(bool force = false);

private:
  void worker_loop(size_t worker_idx);
  int run_segment_gc(const std::string& table_uuid,
                     uint32_t num_shards,
                     uint64_t* out_deleted);
  int run_stream_expiry(const std::string& table_uuid, uint32_t num_shards);

  CephContext* cct_;
  const DoutPrefixProvider* dpp_;
  StreamManager* mgr_;
  std::string cookie_prefix_;

  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::vector<std::thread> workers_;
};

} // namespace rgw::iceberg
