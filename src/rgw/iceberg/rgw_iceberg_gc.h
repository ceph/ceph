// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include "common/ceph_context.h"
#include "include/rados/librados.hpp"
#include "include/rados/librados_percolator.hpp"
#include "rgw_iceberg_types.h"

namespace rgw::iceberg {

// Single-leader background MVCC garbage collector for Percolator catalog objects.
// Coordinates via cls_lock on `catalog.gc`, persists a monotonic `gc_safe_point`
// before sweeping versions, and enumerates keys via Client::list_keys() so
// tombstones from dropped tables/namespaces are also reclaimed.
class CatalogGcWorker {
public:
  using OnSweepCallback = std::function<void(uint64_t versions_removed, uint64_t objects_scanned)>;

  CatalogGcWorker(CephContext* cct,
                  librados::Rados* rados,
                  rados::percolator::Client* client,
                  std::string pool_spec,
                  uint64_t interval_secs,
                  uint64_t retention_secs,
                  OnSweepCallback on_sweep = {});
  ~CatalogGcWorker();

  CatalogGcWorker(const CatalogGcWorker&) = delete;
  CatalogGcWorker& operator=(const CatalogGcWorker&) = delete;

  void start();
  void stop();

  // Trigger one synchronous sweep (returns 0 on success or skip when another leader holds lock).
  int run_once(uint64_t* out_removed = nullptr);

  // Return cached monotonic safe point (refreshing from catalog.gc if stale).
  uint64_t safe_point_ts();
  void refresh_safe_point();

  // Compute monotonic GC safe point clamped strictly below the oldest live
  // read session's read_ts (0 means no live read sessions).
  static uint64_t compute_clamped_safe_point(uint64_t prev_safe_point,
                                             uint64_t retention_safe_point,
                                             uint64_t oldest_live_read_ts);

private:
  int open_ioctx(librados::IoCtx& ioctx) const;
  int read_gc_state(librados::IoCtx& ioctx, GcState& out) const;
  int write_gc_state(librados::IoCtx& ioctx, const GcState& state) const;
  int scan_live_read_sessions(librados::IoCtx& ioctx,
                              uint64_t now_ms,
                              uint64_t& out_oldest_read_ts,
                              bool purge_expired) const;
  void worker_loop();

  CephContext* cct_;
  librados::Rados* rados_;
  rados::percolator::Client* client_;
  std::string pool_spec_;
  uint64_t interval_secs_;
  uint64_t retention_secs_;
  std::string leader_cookie_;
  OnSweepCallback on_sweep_;

  std::atomic<uint64_t> cached_safe_point_{0};
  std::atomic<uint64_t> last_refresh_ms_{0};

  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread thread_;
};

} // namespace rgw::iceberg
