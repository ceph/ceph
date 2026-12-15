// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_gc.h"
#include "rgw_stream_types.h"

#include <algorithm>
#include <chrono>
#include <vector>

#include "cls/lock/cls_lock_client.h"
#include "common/dout.h"
#include "common/errno.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

static constexpr const char* GC_STATE_OID = "catalog.gc";
static constexpr const char* GC_LOCK_NAME = "iceberg_gc_leader";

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

} // anonymous namespace

CatalogGcWorker::CatalogGcWorker(CephContext* cct,
                                 librados::Rados* rados,
                                 rados::percolator::Client* client,
                                 std::string pool_spec,
                                 uint64_t interval_secs,
                                 uint64_t retention_secs,
                                 OnSweepCallback on_sweep)
    : cct_(cct),
      rados_(rados),
      client_(client),
      pool_spec_(std::move(pool_spec)),
      interval_secs_(std::max<uint64_t>(interval_secs, 5)),
      retention_secs_(retention_secs),
      leader_cookie_("rgw-iceberg-gc-" + generate_uuid_v4()),
      on_sweep_(std::move(on_sweep)) {}

CatalogGcWorker::~CatalogGcWorker() {
  stop();
}

void CatalogGcWorker::start() {
  std::lock_guard lk(mu_);
  if (thread_.joinable()) {
    return;
  }
  stopping_ = false;
  thread_ = std::thread([this]() { worker_loop(); });
}

void CatalogGcWorker::stop() {
  {
    std::lock_guard lk(mu_);
    stopping_ = true;
  }
  cv_.notify_all();
  if (thread_.joinable()) {
    thread_.join();
  }
}

int CatalogGcWorker::open_ioctx(librados::IoCtx& ioctx) const {
  if (!rados_) {
    return -EINVAL;
  }
  std::string pool, ns;
  split_pool_spec(pool_spec_, pool, ns);
  int r = rados_->ioctx_create(pool.c_str(), ioctx);
  if (r < 0) {
    return r;
  }
  if (!ns.empty()) {
    ioctx.set_namespace(ns);
  }
  return 0;
}

int CatalogGcWorker::read_gc_state(librados::IoCtx& ioctx, GcState& out) const {
  ceph::buffer::list bl;
  int r = ioctx.read(GC_STATE_OID, bl, 0, 0);
  if (r == -ENOENT) {
    out = GcState{};
    return 0;
  }
  if (r < 0) {
    return r;
  }
  try {
    auto it = bl.cbegin();
    out.decode(it);
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
}

int CatalogGcWorker::write_gc_state(librados::IoCtx& ioctx, const GcState& state) const {
  ceph::buffer::list bl;
  state.encode(bl);
  return ioctx.write_full(GC_STATE_OID, bl);
}

void CatalogGcWorker::refresh_safe_point() {
  librados::IoCtx ioctx;
  if (open_ioctx(ioctx) < 0) {
    return;
  }
  GcState st;
  if (read_gc_state(ioctx, st) == 0) {
    uint64_t cur = cached_safe_point_.load(std::memory_order_relaxed);
    while (st.safe_point_ts > cur &&
           !cached_safe_point_.compare_exchange_weak(
               cur, st.safe_point_ts, std::memory_order_relaxed)) {}
    last_refresh_ms_.store(now_epoch_ms(), std::memory_order_relaxed);
  }
}

uint64_t CatalogGcWorker::safe_point_ts() {
  const uint64_t now = now_epoch_ms();
  const uint64_t prev = last_refresh_ms_.load(std::memory_order_relaxed);
  if (now > prev + 5000ULL) {
    refresh_safe_point();
  }
  return cached_safe_point_.load(std::memory_order_relaxed);
}

uint64_t CatalogGcWorker::compute_clamped_safe_point(uint64_t prev_safe_point,
                                                     uint64_t retention_safe_point,
                                                     uint64_t oldest_live_read_ts) {
  uint64_t candidate = retention_safe_point;
  if (oldest_live_read_ts > 0) {
    const uint64_t hold = (oldest_live_read_ts > 1) ? (oldest_live_read_ts - 1) : 0;
    candidate = std::min(candidate, hold);
  }
  return std::max(prev_safe_point, candidate);
}

int CatalogGcWorker::scan_live_read_sessions(librados::IoCtx& ioctx,
                                             uint64_t now_ms,
                                             uint64_t& out_oldest_read_ts,
                                             bool purge_expired) const {
  out_oldest_read_ts = 0;
  std::unique_ptr<rados::percolator::Txn> rtxn;
  int r = client_->begin_read_only(rtxn);
  if (r < 0) {
    return r;
  }

  for (auto it = ioctx.nobjects_begin(); it != ioctx.nobjects_end(); ++it) {
    const std::string oid = it->get_oid();
    if (!oid.starts_with("rs.")) {
      continue;
    }

    std::vector<std::string> expired_keys;
    std::string cursor;
    while (true) {
      std::map<std::string, ceph::buffer::list> page;
      rados::percolator::ScanOptions sopts;
      sopts.start_after = cursor;
      sopts.max_items = 500;
      rados::percolator::ScanResult sres;
      int sr = rtxn->scan_page(pool_spec_, oid, "r/", page, sopts, &sres);
      if (sr == -ENOENT) {
        break;
      }
      if (sr < 0) {
        ldout(cct_, 4) << "iceberg-gc: failed scanning read sessions in " << oid
                       << ": " << cpp_strerror(-sr) << dendl;
        return sr;
      }
      for (const auto& [k, bl] : page) {
        ReadSessionRecord rec;
        try {
          auto bit = bl.cbegin();
          rec.decode(bit);
        } catch (const ceph::buffer::error&) {
          ldout(cct_, 2) << "iceberg-gc: corrupt ReadSessionRecord in " << oid
                         << " key=" << k << " — holding back safe point" << dendl;
          return -EIO;
        }
        if (rec.expires_ms > now_ms) {
          if (rec.read_ts > 0 &&
              (out_oldest_read_ts == 0 || rec.read_ts < out_oldest_read_ts)) {
            out_oldest_read_ts = rec.read_ts;
          }
        } else if (purge_expired) {
          expired_keys.push_back(k);
        }
      }
      if (!sres.truncated || sres.next_start_after.empty() ||
          sres.next_start_after == cursor) {
        break;
      }
      cursor = std::move(sres.next_start_after);
    }

    if (purge_expired && !expired_keys.empty()) {
      // Best-effort cleanup of expired ReadSessionRecord keys (re-verify expiry inside txn).
      (void)client_->run([&](rados::percolator::Txn& dtxn) -> int {
        bool any = false;
        for (const auto& ek : expired_keys) {
          ceph::buffer::list cur_bl;
          bool found = false;
          int gr = dtxn.get(pool_spec_, oid, ek, cur_bl, found);
          if (gr < 0) return gr;
          if (!found) continue;
          ReadSessionRecord cur_rec;
          try {
            auto bit = cur_bl.cbegin();
            cur_rec.decode(bit);
          } catch (const ceph::buffer::error&) {
            continue;
          }
          if (cur_rec.expires_ms <= now_ms) {
            int dr = dtxn.del(pool_spec_, oid, ek);
            if (dr < 0) return dr;
            any = true;
          }
        }
        return any ? 0 : 0;
      });
    }
  }
  return 0;
}

int CatalogGcWorker::run_once(uint64_t* out_removed) {
  if (out_removed) *out_removed = 0;
  if (!rados_ || !client_) {
    return -EINVAL;
  }

  librados::IoCtx ioctx;
  int r = open_ioctx(ioctx);
  if (r < 0) {
    ldout(cct_, 4) << "iceberg-gc: cannot open pool '" << pool_spec_
                   << "': " << cpp_strerror(-r) << dendl;
    return r;
  }

  // Acquire exclusive single-leader cls_lock on catalog.gc.
  {
    librados::ObjectWriteOperation lock_op;
    const uint64_t lock_secs = std::max<uint64_t>(interval_secs_ * 2, 120);
    utime_t dur(static_cast<time_t>(lock_secs), 0);
    rados::cls::lock::lock(&lock_op, GC_LOCK_NAME, ClsLockType::EXCLUSIVE,
                           leader_cookie_, "", "iceberg mvcc gc",
                           dur, LOCK_FLAG_MAY_RENEW);
    r = ioctx.operate(GC_STATE_OID, &lock_op);
    if (r == -EBUSY || r == -EEXIST) {
      // Another gateway holds the GC leader lock; refresh our safe point cache and skip.
      refresh_safe_point();
      return 0;
    }
    if (r < 0) {
      ldout(cct_, 4) << "iceberg-gc: failed to acquire leader lock: "
                     << cpp_strerror(-r) << dendl;
      return r;
    }
  }

  auto unlock_guard = [&]() {
    librados::ObjectWriteOperation unlock_op;
    rados::cls::lock::unlock(&unlock_op, GC_LOCK_NAME, leader_cookie_);
    (void)ioctx.operate(GC_STATE_OID, &unlock_op);
  };

  // Obtain current TSO timestamp to compute candidate safe point.
  uint64_t cur_ts = 0;
  auto* tso = client_->tso_client();
  if (!tso) {
    unlock_guard();
    return -EINVAL;
  }
  r = tso->alloc_read_ts(cur_ts);
  if (r < 0) {
    ldout(cct_, 4) << "iceberg-gc: TSO alloc_read_ts failed: "
                   << cpp_strerror(-r) << dendl;
    unlock_guard();
    return r;
  }

  const uint64_t wall_ms = cur_ts >> 18;
  const uint64_t retention_ms = retention_secs_ * 1000ULL;
  if (wall_ms <= retention_ms) {
    unlock_guard();
    return 0;
  }
  const uint64_t retention_safe_point = (wall_ms - retention_ms) << 18;

  // Hold back the GC safe point strictly below the oldest live read session's
  // read_ts across all rs.<table_uuid> objects (fail closed on scan error).
  uint64_t oldest_live_read_ts = 0;
  r = scan_live_read_sessions(ioctx, now_epoch_ms(), oldest_live_read_ts,
                              /*purge_expired=*/true);
  if (r < 0) {
    ldout(cct_, 4) << "iceberg-gc: aborting sweep because rs.* scan failed: "
                   << cpp_strerror(-r) << dendl;
    unlock_guard();
    return r;
  }

  GcState st;
  r = read_gc_state(ioctx, st);
  if (r < 0) {
    unlock_guard();
    return r;
  }

  const uint64_t safe_point =
      compute_clamped_safe_point(st.safe_point_ts, retention_safe_point, oldest_live_read_ts);
  st.safe_point_ts = safe_point;

  // CRITICAL: persist monotonic safe_point BEFORE sweeping MVCC versions so
  // concurrent paged listings & new read sessions with read_ts <= safe_point
  // are safely rejected.
  r = write_gc_state(ioctx, st);
  if (r < 0) {
    ldout(cct_, 2) << "iceberg-gc: failed to persist safe_point: "
                   << cpp_strerror(-r) << dendl;
    unlock_guard();
    return r;
  }
  cached_safe_point_.store(safe_point, std::memory_order_relaxed);
  last_refresh_ms_.store(now_epoch_ms(), std::memory_order_relaxed);

  // Re-check rs.* AFTER persisting catalog.gc to close the race where a
  // CreateReadSession with an explicit historical read_ts committed its r/
  // record and passed its post-write check right before catalog.gc was updated.
  uint64_t post_persist_oldest_read_ts = 0;
  r = scan_live_read_sessions(ioctx, now_epoch_ms(), post_persist_oldest_read_ts,
                              /*purge_expired=*/false);
  if (r < 0) {
    ldout(cct_, 4) << "iceberg-gc: skipping sweep after post-persist rs.* scan failure: "
                   << cpp_strerror(-r) << dendl;
    unlock_guard();
    return r;
  }
  uint64_t sweep_safe_point = safe_point;
  if (post_persist_oldest_read_ts > 0) {
    const uint64_t hold =
        (post_persist_oldest_read_ts > 1) ? (post_persist_oldest_read_ts - 1) : 0;
    sweep_safe_point = std::min(sweep_safe_point, hold);
  }

  // Enumerate catalog & stream objects in pool_spec_ and GC all MVCC keys (incl. tombstones).
  uint64_t total_removed = 0;
  uint64_t objects_scanned = 0;
  for (auto it = ioctx.nobjects_begin();
       sweep_safe_point > 0 && it != ioctx.nobjects_end(); ++it) {
    {
      std::lock_guard lk(mu_);
      if (stopping_) break;
    }
    const std::string oid = it->get_oid();
    if (oid == GC_STATE_OID) {
      continue;
    }
    if (!oid.starts_with("tb.") && !oid.starts_with("tbdir.") &&
        !oid.starts_with("st.") && !oid.starts_with("rs.")) {
      continue;
    }
    ++objects_scanned;

    // Resolve locks at or below sweep_safe_point before sweeping MVCC records.
    int rlr = client_->resolve_locks(pool_spec_, oid, sweep_safe_point);
    if (rlr == -ENOENT) {
      continue;
    }
    if (rlr < 0) {
      ldout(cct_, 4) << "iceberg-gc: resolve_locks skipped " << oid << ": "
                     << cpp_strerror(-rlr) << dendl;
      continue;
    }

    std::string start_after;
    while (true) {
      {
        std::lock_guard lk(mu_);
        if (stopping_) break;
      }
      std::vector<std::string> keys;
      bool truncated = false;
      std::string next_cursor;
      int lr = client_->list_keys(pool_spec_, oid, "", start_after, 500,
                                  keys, &truncated, &next_cursor);
      if (lr == -ENOENT) {
        break;
      }
      if (lr < 0) {
        ldout(cct_, 4) << "iceberg-gc: list_keys failed on " << oid << ": "
                       << cpp_strerror(-lr) << dendl;
        break;
      }
      for (const auto& k : keys) {
        rados::percolator::GcStats gs;
        int gr = client_->gc_all(pool_spec_, oid, k, sweep_safe_point, &gs);
        if (gr == 0) {
          total_removed += gs.removed_writes + gs.removed_data;
        } else if (gr == -ERANGE) {
          // Safe point is younger than osd_percolator_max_txn_age + safety_margin;
          // nothing to collect on this object yet.
          break;
        }
      }
      if (!truncated || next_cursor.empty() || next_cursor == start_after) {
        break;
      }
      start_after = std::move(next_cursor);
    }
  }

  st.last_run_epoch_ms = now_epoch_ms();
  st.total_versions_removed += total_removed;
  st.last_objects_scanned = objects_scanned;
  (void)write_gc_state(ioctx, st);
  unlock_guard();

  if (on_sweep_) {
    on_sweep_(total_removed, objects_scanned);
  }
  if (out_removed) {
    *out_removed = total_removed;
  }
  ldout(cct_, 10) << "iceberg-gc: sweep complete safe_point=" << safe_point
                  << " objects=" << objects_scanned
                  << " versions_removed=" << total_removed << dendl;
  return 0;
}

void CatalogGcWorker::worker_loop() {
  while (true) {
    {
      std::unique_lock lk(mu_);
      cv_.wait_for(lk, std::chrono::seconds(interval_secs_),
                   [this]() { return stopping_; });
      if (stopping_) {
        break;
      }
    }
    (void)run_once();
  }
}

} // namespace rgw::iceberg
