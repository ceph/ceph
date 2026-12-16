// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// RGW Multi-RADOS Percolator Dedup Slab Lifecycle & Tail-Share Refcount Header
// (rgw_percolator_dedup.h)
//
// Gated strictly on `rgw_percolator_dedup` (default: false).
// Provides atomic multi-RADOS coordination over librados-percolator
// (`cls_percolator`) and librados-tso (`ceph-tso`) for:
//   - Dedup scan lease registration & leader-fenced deterministic stale-slab
//     reaping (perc.dedup.cluster: meta:active_scan + slab:<slab_oid>) without
//     ever destroying RADOS pools (#74945, #75114).
//   - Atomic tail-sharing refcounts & Snapshot Isolation object-version checks
//     (perc.dedup.tail.<tail_oid_hash>: meta + owner:<bucket_id>:<oid> and
//     perc.s3.obj.<bucket_id>.<oid>) so dedup never races with concurrent
//     PUT, CopyObject, zero-copy self-copy, or DELETE (#72579).

#ifndef CEPH_RGW_PERCOLATOR_DEDUP_H
#define CEPH_RGW_PERCOLATOR_DEDUP_H

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <errno.h>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/ceph_context.h"
#include "common/ceph_crypto.h"
#include "common/ceph_time.h"
#include "common/config.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/utime.h"
#include "rgw_common.h"
#include "rgw_hex.h"

#ifdef WITH_RADOSGW_RADOS
#include "include/rados/librados.hpp"
#include "rados/librados_percolator.hpp"
#include "rados/librados_tso.hpp"
#endif

namespace rgw::percolator {

// ---- Feature Flag & Constants ----

inline bool dedup_enabled(const CephContext* cct) {
#ifdef WITH_RADOSGW_RADOS
  return cct != nullptr && cct->_conf.get_val<bool>("rgw_percolator_dedup");
#else
  (void)cct;
  return false;
#endif
}

inline constexpr const char* DEDUP_CLUSTER_OID = "perc.dedup.cluster";
inline constexpr const char* DEDUP_ACTIVE_SCAN_KEY = "meta:active_scan";
inline constexpr const char* DEDUP_SLAB_KEY_PREFIX = "slab:";
inline constexpr const char* DEDUP_TAIL_META_KEY = "meta";
inline constexpr const char* DEDUP_TAIL_OWNER_PREFIX = "owner:";
inline constexpr const char* DEDUP_SLAB_EPOCH_XATTR = "rgw.dedup.attr.slab_epoch";
inline constexpr uint64_t DEDUP_DEFAULT_SCAN_TTL_SEC = 3600ULL;
inline constexpr size_t DEDUP_TAIL_INLINE_OWNERS_CAP = 128U;
inline constexpr size_t DEDUP_MAX_PLAIN_OID_LEN = 512U;
inline constexpr uint32_t DEDUP_MAX_SLAB_TXN_BATCH = 1024U;

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so callers fail closed and backend errors never
// collide with logical state rejections (-ENOENT, -ECANCELED, -EBUSY).
inline int dedup_map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ESTALE:
    case -ENOTCONN:
    case -ESHUTDOWN:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

inline uint64_t dedup_now_sec() {
  auto now = ceph::real_clock::now();
  auto secs = std::chrono::duration_cast<std::chrono::seconds>(
      now.time_since_epoch()).count();
  return secs > 0 ? static_cast<uint64_t>(secs) : 0ULL;
}

inline std::string dedup_make_scan_id(uint32_t serial, const utime_t& epoch_time) {
  char buf[96];
  std::snprintf(buf, sizeof(buf), "scan-%u-%lld.%09ld",
                serial,
                static_cast<long long>(epoch_time.sec()),
                static_cast<long>(epoch_time.nsec()));
  return std::string(buf);
}

// Strict validator for dedup SLAB RADOS object names ("SLB.%03X.%02X.%04X").
// Ensures stale-slab cleanup NEVER touches non-slab objects in a shared pool.
inline bool is_legal_dedup_slab_oid(const std::string& oid) {
  if (oid.size() != 15) {
    return false;
  }
  unsigned md5_shard = 0;
  unsigned work_id = 0;
  unsigned slab_id = 0;
  if (std::sscanf(oid.c_str(), "SLB.%03X.%02X.%04X",
                  &md5_shard, &work_id, &slab_id) != 3) {
    return false;
  }
  char name_buf[32];
  std::snprintf(name_buf, sizeof(name_buf), "SLB.%03X.%02X.%04X",
                md5_shard, work_id, slab_id);
  return oid == name_buf;
}

inline std::string dedup_slab_key(std::string_view slab_oid) {
  std::string k;
  k.reserve(5 + slab_oid.size());
  k.append(DEDUP_SLAB_KEY_PREFIX);
  k.append(slab_oid);
  return k;
}

inline std::string dedup_sha256_hex(std::string_view input) {
  unsigned char digest[CEPH_CRYPTO_SHA256_DIGESTSIZE];
  ceph::crypto::SHA256 hash;
  hash.Update(reinterpret_cast<const unsigned char*>(input.data()), input.size());
  hash.Final(digest);
  std::string out;
  out.reserve(CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  buf_to_hex(digest, std::back_inserter(out));
  return out;
}

// Matches perc.s3.obj.<bucket_id>.<oid> naming used across RGW Percolator
// coordinators, deterministically SHA-256 hashing keys > 512 bytes or containing NUL.
inline std::string dedup_s3_obj_oid(const std::string& bucket_id,
                                    const std::string& oid) {
  std::string plain = "perc.s3.obj." + bucket_id + "." + oid;
  if (plain.size() <= DEDUP_MAX_PLAIN_OID_LEN &&
      plain.find('\0') == std::string::npos) {
    return plain;
  }
  return "perc.s3.obj." + bucket_id + ".h:" + dedup_sha256_hex(oid);
}

inline std::string dedup_normalize_instance(const std::string& instance) {
  return (instance.empty() || instance == "null") ? "null" : instance;
}

inline std::string dedup_tail_hash(std::string_view tail_oid) {
  uint64_t h1 = 14695981039346656037ULL;
  uint64_t h2 = 1099511628211ULL ^ 0x9e3779b97f4a7c15ULL;
  for (unsigned char c : tail_oid) {
    h1 ^= c;
    h1 *= 1099511628211ULL;
    h2 ^= static_cast<uint64_t>(c) + 0x517cc1b727220a95ULL;
    h2 *= 1099511628211ULL;
  }
  char buf[33];
  std::snprintf(buf, sizeof(buf), "%016llx%016llx",
                static_cast<unsigned long long>(h1),
                static_cast<unsigned long long>(h2));
  return std::string(buf);
}

inline std::string dedup_tail_oid(std::string_view tail_oid) {
  return "perc.dedup.tail." + dedup_tail_hash(tail_oid);
}

inline std::string dedup_tail_owner_id(std::string_view bucket_id,
                                       std::string_view obj_key,
                                       std::string_view instance = "") {
  std::string id;
  id.reserve(bucket_id.size() + obj_key.size() + instance.size() + 2);
  id.append(bucket_id);
  id.push_back(':');
  id.append(obj_key);
  if (!instance.empty() && instance != "null") {
    id.push_back(':');
    id.append(instance);
  }
  return id;
}

inline std::string dedup_tail_owner_subkey(std::string_view owner_id) {
  std::string k;
  k.reserve(6 + owner_id.size());
  k.append(DEDUP_TAIL_OWNER_PREFIX);
  k.append(owner_id);
  return k;
}

// ---- Encoded Percolator Dedup Metadata Records ----

struct PercolatorDedupScanRecord {
  std::string scan_id;
  uint64_t epoch = 0;
  uint64_t lease_expire_sec = 0;
  bool active = false;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(scan_id, bl);
    encode(epoch, bl);
    encode(lease_expire_sec, bl);
    encode(active, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(scan_id, bl);
    decode(epoch, bl);
    decode(lease_expire_sec, bl);
    decode(active, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorDedupScanRecord)

struct PercolatorDedupSlabRecord {
  std::string slab_oid;
  std::string scan_id;
  uint64_t created_sec = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(slab_oid, bl);
    encode(scan_id, bl);
    encode(created_sec, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(slab_oid, bl);
    decode(scan_id, bl);
    decode(created_sec, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorDedupSlabRecord)

struct PercolatorDedupTailRecord {
  uint64_t refcount = 0;
  std::set<std::string> owners;
  bool deleted = false;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(refcount, bl);
    encode(owners, bl);
    encode(deleted, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(refcount, bl);
    decode(owners, bl);
    decode(deleted, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorDedupTailRecord)

// Wire-compatible object coordination record stored under perc.s3.obj.<bucket_id>.<oid>.
struct DedupObjCoordState {
  bool exists = false;
  bool delete_marker = false;
  bool cloud_tiered = false;
  std::string etag;
  std::string storage_class;
  std::string instance;         // normalized version instance ("null" or version_id)
  std::string current_instance; // optional OLH current instance
  uint64_t size = 0;
  uint64_t olh_epoch = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(exists, bl);
    encode(delete_marker, bl);
    encode(cloud_tiered, bl);
    encode(etag, bl);
    encode(storage_class, bl);
    encode(instance, bl);
    encode(current_instance, bl);
    encode(size, bl);
    encode(olh_epoch, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(exists, bl);
    decode(delete_marker, bl);
    decode(cloud_tiered, bl);
    decode(etag, bl);
    decode(storage_class, bl);
    decode(instance, bl);
    decode(current_instance, bl);
    decode(size, bl);
    decode(olh_epoch, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(DedupObjCoordState)

// Wire-compatible decoder for S3ObjMarkerRecord written by Percolator MPU guard.
struct DedupS3ObjMarkerCompat {
  bool exists = false;
  std::string upload_id;
  std::string tag;
  std::string version_id;
  std::string etag;
  uint64_t size = 0;
  uint64_t completed_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(exists, bl);
    encode(upload_id, bl);
    encode(tag, bl);
    encode(version_id, bl);
    encode(etag, bl);
    encode(size, bl);
    encode(completed_ts, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(exists, bl);
    decode(upload_id, bl);
    decode(tag, bl);
    decode(version_id, bl);
    decode(etag, bl);
    decode(size, bl);
    decode(completed_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(DedupS3ObjMarkerCompat)

struct DedupObjSnapshot {
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
  bool found = false;
  ceph::bufferlist state_bl;
  DedupObjCoordState state;
};

#ifdef WITH_RADOSGW_RADOS

class DedupCoordinator;

// ---- Process-Local Active Dedup Scan Context ----
// Bridges Background::setup()/run() with rgw_dedup_store.cc::store_slab()
// without altering rgw_dedup_store.h public signatures. Stores a weak_ptr to
// DedupCoordinator so no static Client ever outlives RGWRados::finalize().

struct DedupScanContextState {
  std::mutex mu;
  std::string scan_id;
  utime_t epoch_time;
  std::weak_ptr<DedupCoordinator> coord;
};

inline DedupScanContextState& dedup_scan_ctx_state() {
  static auto* st = new DedupScanContextState();
  return *st;
}

inline void set_dedup_scan_context(
    const std::string& scan_id,
    const utime_t& epoch_time,
    const std::shared_ptr<DedupCoordinator>& coord = nullptr) {
  auto& st = dedup_scan_ctx_state();
  std::lock_guard<std::mutex> lk(st.mu);
  st.scan_id = scan_id;
  st.epoch_time = epoch_time;
  st.coord = coord;
}

inline void get_dedup_scan_context(
    std::string& scan_id_out,
    utime_t& epoch_time_out,
    std::shared_ptr<DedupCoordinator>& coord_out) {
  auto& st = dedup_scan_ctx_state();
  std::lock_guard<std::mutex> lk(st.mu);
  scan_id_out = st.scan_id;
  epoch_time_out = st.epoch_time;
  coord_out = st.coord.lock();
}

inline void clear_dedup_scan_context() {
  auto& st = dedup_scan_ctx_state();
  std::lock_guard<std::mutex> lk(st.mu);
  st.scan_id.clear();
  st.epoch_time = utime_t();
  st.coord.reset();
}

namespace detail {

// Runs a rados::percolator::Txn with use_async_commit=true, allow_one_pc=true.
// Retries ONLY on transient SI WW-conflict / lock contention during commit
// (when TxnOutcome == ABORTED) or -EAGAIN / -ESTALE from fn(txn).
// Logical rejections reported via `logical_err < 0` abort immediately and are
// returned verbatim without backend error remapping.
// Backend/TSO errors (including cli.begin() failures) fail closed immediately
// and are mapped via dedup_map_backend_error() to -ERR_SERVICE_UNAVAILABLE.
template <typename Fn>
inline int dedup_run_txn(rados::percolator::Client& cli,
                         Fn&& fn,
                         int max_retries = 24,
                         rados::percolator::TxnStats* out_stats = nullptr) {
  if (max_retries < 1) {
    max_retries = 1;
  }
  rados::percolator::TxnOptions opts;
  opts.use_async_commit = true;
  opts.allow_one_pc = true;

  int last_err = -ECANCELED;
  for (int attempt = 0; attempt < max_retries; ++attempt) {
    std::unique_ptr<rados::percolator::Txn> txn;
    int r = cli.begin(txn, opts);
    if (r < 0) {
      return dedup_map_backend_error(r);
    }

    int logical_err = 0;
    r = fn(*txn, logical_err);
    if (logical_err < 0) {
      return logical_err;
    }
    if ((r == -EAGAIN || r == -ESTALE) &&
        txn->stats().outcome != rados::percolator::TxnOutcome::UNKNOWN) {
      last_err = r;
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 6) * 3));
      continue;
    }
    if (r < 0) {
      return dedup_map_backend_error(r);
    }

    r = txn->commit();
    const auto& st = txn->stats();
    if (r == 0 && st.outcome == rados::percolator::TxnOutcome::COMMITTED) {
      if (out_stats) {
        *out_stats = st;
        out_stats->retries = static_cast<uint32_t>(attempt);
      }
      return 0;
    }
    if (st.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
      if (out_stats) {
        *out_stats = st;
        out_stats->retries = static_cast<uint32_t>(attempt);
      }
      return (r < 0) ? dedup_map_backend_error(r) : -EIO;
    }
    if ((r == -ECANCELED || r == -EAGAIN || r == -ESTALE) &&
        st.outcome == rados::percolator::TxnOutcome::ABORTED) {
      last_err = r;
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 6) * 3));
      continue;
    }
    return (r < 0) ? dedup_map_backend_error(r) : -EIO;
  }
  return dedup_map_backend_error(last_err);
}

inline bool is_obj_coord_live(const ceph::bufferlist& bl) {
  if (bl.length() == 0) {
    return true;
  }
  // Check leading ENCODE_START(1, 1) + 3 bools for DedupObjCoordState so we
  // never mis-decode an S3ObjMarkerRecord (whose upload_id length follows exists).
  bool maybe_obj_coord = false;
  if (bl.length() >= 9) {
    uint8_t hdr[9] = {};
    auto hit = bl.cbegin();
    hit.copy(sizeof(hdr), reinterpret_cast<char*>(hdr));
    maybe_obj_coord = (hdr[0] >= 1 && hdr[6] <= 1 && hdr[7] <= 1 && hdr[8] <= 1);
  }
  if (maybe_obj_coord) {
    try {
      DedupObjCoordState st;
      auto it = bl.cbegin();
      decode(st, it);
      if (it.end()) {
        return st.exists && !st.delete_marker;
      }
    } catch (const ceph::buffer::error&) {
    }
  }
  try {
    DedupS3ObjMarkerCompat mrec;
    auto it = bl.cbegin();
    decode(mrec, it);
    if (it.end()) {
      return mrec.exists;
    }
  } catch (const ceph::buffer::error&) {
  }
  return true;
}

inline ceph::bufferlist make_live_obj_coord_bl(const std::string& subkey) {
  DedupObjCoordState rec;
  rec.exists = true;
  rec.delete_marker = false;
  rec.instance = subkey;
  ceph::bufferlist bl;
  encode(rec, bl);
  return bl;
}

} // namespace detail

// ---- Atomic Dedup Scan & Slab Registry Helpers ----

// Atomically acquires the active scan slot on perc.dedup.cluster (or reaps an
// expired scan lease, or renews the lease if the same scan_id joins from a
// sibling RGW node). Never deletes any RADOS pool.
// Returns:
//   0                       : scan slot acquired / renewed (epoch_out populated)
//   -EBUSY                  : another active scan with an unexpired lease holds the slot
//   -ERR_SERVICE_UNAVAILABLE: Percolator/TSO/pool unavailable (fail closed)
//   < 0                     : other error
inline int dedup_register_scan(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& scan_id,
    uint64_t ttl_sec,
    uint64_t* epoch_out = nullptr,
    bool force_replace = false) {
  if (pool.empty() || scan_id.empty()) {
    return -EINVAL;
  }
  const uint64_t effective_ttl = ttl_sec > 0 ? ttl_sec : DEDUP_DEFAULT_SCAN_TTL_SEC;
  uint64_t committed_epoch = 0;

  int r = detail::dedup_run_txn(
      cli,
      [&](rados::percolator::Txn& txn, int& logical_err) -> int {
        ceph::bufferlist cur_bl;
        bool found = false;
        int tr = txn.get(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                         cur_bl, found);
        if (tr < 0) {
          return tr;
        }

        const uint64_t now = dedup_now_sec();
        PercolatorDedupScanRecord next;
        if (found && cur_bl.length() > 0) {
          PercolatorDedupScanRecord cur;
          try {
            auto it = cur_bl.cbegin();
            decode(cur, it);
          } catch (const ceph::buffer::error&) {
            logical_err = -EIO;
            return -EIO;
          }

          if (cur.active && cur.scan_id == scan_id) {
            // Same scan (lease renewal or sibling RGW joining active scan)
            next = cur;
            next.lease_expire_sec = now + effective_ttl;
          } else if (cur.active && cur.lease_expire_sec > now && !force_replace) {
            logical_err = -EBUSY;
            return -EBUSY;
          } else {
            // Prior scan completed, expired, or explicitly aborted/replaced
            next.scan_id = scan_id;
            next.epoch = cur.epoch + 1;
            next.lease_expire_sec = now + effective_ttl;
            next.active = true;
          }
        } else {
          next.scan_id = scan_id;
          next.epoch = 1;
          next.lease_expire_sec = now + effective_ttl;
          next.active = true;
        }

        committed_epoch = next.epoch;
        ceph::bufferlist out_bl;
        encode(next, out_bl);
        return txn.put(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                       std::move(out_bl),
                       found ? rados::percolator::AssertMode::EXISTS
                             : rados::percolator::AssertMode::NOT_EXISTS);
      });
  if (r == 0 && epoch_out) {
    *epoch_out = committed_epoch;
  }
  return r;
}

// Atomically marks the active scan inactive (e.g. on URGENT_MSG_ABORT) while
// preserving slab:* registry entries so the next scan deterministically reaps
// all dead slabs via dedup_reap_stale_slabs().
inline int dedup_abort_active_scan(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& expected_scan_id = "") {
  if (pool.empty()) {
    return -EINVAL;
  }
  return detail::dedup_run_txn(
      cli,
      [&](rados::percolator::Txn& txn, int& logical_err) -> int {
        ceph::bufferlist cur_bl;
        bool found = false;
        int tr = txn.get(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                         cur_bl, found);
        if (tr < 0) {
          return tr;
        }
        if (!found || cur_bl.length() == 0) {
          return 0;
        }
        PercolatorDedupScanRecord cur;
        try {
          auto it = cur_bl.cbegin();
          decode(cur, it);
        } catch (const ceph::buffer::error&) {
          logical_err = -EIO;
          return -EIO;
        }
        if (!cur.active) {
          return 0;
        }
        if (!expected_scan_id.empty() && cur.scan_id != expected_scan_id) {
          return 0;
        }
        cur.active = false;
        cur.lease_expire_sec = 0;
        ceph::bufferlist out_bl;
        encode(cur, out_bl);
        return txn.put(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                       std::move(out_bl), rados::percolator::AssertMode::EXISTS);
      });
}

// Atomically records ownership of `slab_oid` under `scan_id` in
// perc.dedup.cluster (single-key 1PC fast path, zero cross-slab contention).
inline int dedup_register_slab(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& scan_id,
    const std::string& slab_oid) {
  if (pool.empty() || scan_id.empty() || slab_oid.empty()) {
    return -EINVAL;
  }
  const std::string skey = dedup_slab_key(slab_oid);
  return detail::dedup_run_txn(
      cli,
      [&](rados::percolator::Txn& txn, int& /*logical_err*/) -> int {
        PercolatorDedupSlabRecord srec;
        srec.slab_oid = slab_oid;
        srec.scan_id = scan_id;
        srec.created_sec = dedup_now_sec();
        ceph::bufferlist out_bl;
        encode(srec, out_bl);
        return txn.put(pool, DEDUP_CLUSTER_OID, skey, std::move(out_bl));
      });
}

// Atomically removes slab registry entries belonging to `scan_id` after the
// caller has finished processing and removed those slabs mid-scan.
inline int dedup_unregister_slabs(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& scan_id,
    const std::vector<std::string>& slab_oids) {
  if (pool.empty() || scan_id.empty()) {
    return -EINVAL;
  }
  if (slab_oids.empty()) {
    return 0;
  }
  for (size_t ofs = 0; ofs < slab_oids.size(); ofs += DEDUP_MAX_SLAB_TXN_BATCH) {
    const size_t end = std::min(slab_oids.size(), ofs + DEDUP_MAX_SLAB_TXN_BATCH);
    int r = detail::dedup_run_txn(
        cli,
        [&](rados::percolator::Txn& txn, int& /*logical_err*/) -> int {
          for (size_t i = ofs; i < end; ++i) {
            const auto& slab_oid = slab_oids[i];
            if (slab_oid.empty()) {
              continue;
            }
            const std::string skey = dedup_slab_key(slab_oid);
            ceph::bufferlist cur_bl;
            bool found = false;
            int tr = txn.get(pool, DEDUP_CLUSTER_OID, skey, cur_bl, found);
            if (tr < 0) {
              return tr;
            }
            if (!found) {
              continue;
            }
            PercolatorDedupSlabRecord srec;
            try {
              auto it = cur_bl.cbegin();
              decode(srec, it);
            } catch (const ceph::buffer::error&) {
              continue;
            }
            if (srec.scan_id == scan_id) {
              tr = txn.del(pool, DEDUP_CLUSTER_OID, skey);
              if (tr < 0) {
                return tr;
              }
            }
          }
          return 0;
        });
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

// Atomically identifies slab registry entries belonging to completed, aborted,
// or expired scans (slab.scan_id != active_scan_id and not owned by a live
// unexpired active scan) and deletes their registry entries so the caller can
// safely remove ONLY those dead slab RADOS objects (#74945 + #75114).
inline int dedup_reap_stale_slabs(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& active_scan_id,
    std::vector<std::string>& stale_slabs_out,
    uint32_t max_batch = DEDUP_MAX_SLAB_TXN_BATCH) {
  stale_slabs_out.clear();
  if (pool.empty()) {
    return -EINVAL;
  }
  const uint32_t batch_limit =
      std::clamp<uint32_t>(max_batch, 1U, DEDUP_MAX_SLAB_TXN_BATCH);
  constexpr int kMaxRounds = 64;
  std::string cursor;

  for (int round = 0; round < kMaxRounds; ++round) {
    std::vector<std::string> batch_stale;
    bool has_more = false;
    std::string next_cursor = cursor;

    int r = detail::dedup_run_txn(
        cli,
        [&](rados::percolator::Txn& txn, int& logical_err) -> int {
          batch_stale.clear();
          has_more = false;
          next_cursor = cursor;

          ceph::bufferlist scan_bl;
          bool scan_found = false;
          int tr = txn.get(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                           scan_bl, scan_found);
          if (tr < 0) {
            return tr;
          }

          const uint64_t now = dedup_now_sec();
          std::string live_cluster_scan_id;
          if (scan_found && scan_bl.length() > 0) {
            PercolatorDedupScanRecord cur_scan;
            try {
              auto it = scan_bl.cbegin();
              decode(cur_scan, it);
              if (cur_scan.active && cur_scan.lease_expire_sec > now) {
                live_cluster_scan_id = cur_scan.scan_id;
              }
            } catch (const ceph::buffer::error&) {
              logical_err = -EIO;
              return -EIO;
            }
          }

          std::map<std::string, ceph::bufferlist> items;
          tr = txn.scan(pool, DEDUP_CLUSTER_OID, DEDUP_SLAB_KEY_PREFIX,
                        items, batch_limit, cursor, &has_more);
          if (tr < 0) {
            return tr;
          }
          if (!items.empty()) {
            next_cursor = items.rbegin()->first;
          }

          const size_t pfx_len = std::strlen(DEDUP_SLAB_KEY_PREFIX);
          for (const auto& [k, v] : items) {
            std::string slab_oid;
            std::string owner_scan_id;
            bool decoded = false;
            if (v.length() > 0) {
              try {
                PercolatorDedupSlabRecord srec;
                auto it = v.cbegin();
                decode(srec, it);
                slab_oid = srec.slab_oid;
                owner_scan_id = srec.scan_id;
                decoded = true;
              } catch (const ceph::buffer::error&) {
              }
            }
            if (!decoded && k.size() > pfx_len) {
              slab_oid = k.substr(pfx_len);
            }

            const bool owned_by_active_arg =
                !active_scan_id.empty() && owner_scan_id == active_scan_id;
            const bool owned_by_live_cluster =
                !live_cluster_scan_id.empty() && owner_scan_id == live_cluster_scan_id;
            if (owned_by_active_arg || owned_by_live_cluster) {
              continue;
            }

            tr = txn.del(pool, DEDUP_CLUSTER_OID, k);
            if (tr < 0) {
              return tr;
            }
            if (!slab_oid.empty()) {
              batch_stale.push_back(std::move(slab_oid));
            }
          }
          return 0;
        });
    if (r < 0) {
      return r;
    }
    if (!batch_stale.empty()) {
      stale_slabs_out.insert(stale_slabs_out.end(),
                             std::make_move_iterator(batch_stale.begin()),
                             std::make_move_iterator(batch_stale.end()));
    }
    if (!has_more || next_cursor == cursor) {
      break;
    }
    cursor = std::move(next_cursor);
  }
  return 0;
}

// Atomically marks `scan_id` complete on perc.dedup.cluster and removes/returns
// all slab registry entries owned by `scan_id` for deterministic RADOS cleanup.
inline int dedup_complete_scan(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& scan_id,
    std::vector<std::string>* scan_slabs_out = nullptr) {
  if (scan_slabs_out) {
    scan_slabs_out->clear();
  }
  if (pool.empty() || scan_id.empty()) {
    return -EINVAL;
  }

  std::vector<std::string> all_collected;
  std::string cursor;
  constexpr int kMaxRounds = 64;

  for (int round = 0; round < kMaxRounds; ++round) {
    std::vector<std::string> batch_collected;
    bool has_more = false;
    std::string next_cursor = cursor;

    int r = detail::dedup_run_txn(
        cli,
        [&](rados::percolator::Txn& txn, int& logical_err) -> int {
          batch_collected.clear();
          has_more = false;
          next_cursor = cursor;

          if (round == 0) {
            ceph::bufferlist scan_bl;
            bool scan_found = false;
            int tr = txn.get(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                             scan_bl, scan_found);
            if (tr < 0) {
              return tr;
            }
            if (scan_found && scan_bl.length() > 0) {
              PercolatorDedupScanRecord cur_scan;
              try {
                auto it = scan_bl.cbegin();
                decode(cur_scan, it);
              } catch (const ceph::buffer::error&) {
                logical_err = -EIO;
                return -EIO;
              }
              if (cur_scan.scan_id == scan_id && cur_scan.active) {
                cur_scan.active = false;
                cur_scan.lease_expire_sec = 0;
                ceph::bufferlist out_bl;
                encode(cur_scan, out_bl);
                tr = txn.put(pool, DEDUP_CLUSTER_OID, DEDUP_ACTIVE_SCAN_KEY,
                             std::move(out_bl),
                             rados::percolator::AssertMode::EXISTS);
                if (tr < 0) {
                  return tr;
                }
              }
            }
          }

          std::map<std::string, ceph::bufferlist> items;
          int tr = txn.scan(pool, DEDUP_CLUSTER_OID, DEDUP_SLAB_KEY_PREFIX,
                            items, DEDUP_MAX_SLAB_TXN_BATCH, cursor, &has_more);
          if (tr < 0) {
            return tr;
          }
          if (!items.empty()) {
            next_cursor = items.rbegin()->first;
          }
          for (const auto& [k, v] : items) {
            if (v.length() == 0) {
              continue;
            }
            PercolatorDedupSlabRecord srec;
            try {
              auto it = v.cbegin();
              decode(srec, it);
            } catch (const ceph::buffer::error&) {
              continue;
            }
            if (srec.scan_id == scan_id) {
              tr = txn.del(pool, DEDUP_CLUSTER_OID, k);
              if (tr < 0) {
                return tr;
              }
              if (!srec.slab_oid.empty()) {
                batch_collected.push_back(std::move(srec.slab_oid));
              }
            }
          }
          return 0;
        });
    if (r < 0) {
      return r;
    }
    if (!batch_collected.empty()) {
      all_collected.insert(all_collected.end(),
                           std::make_move_iterator(batch_collected.begin()),
                           std::make_move_iterator(batch_collected.end()));
    }
    if (!has_more || next_cursor == cursor) {
      break;
    }
    cursor = std::move(next_cursor);
  }
  if (scan_slabs_out) {
    *scan_slabs_out = std::move(all_collected);
  }
  return 0;
}

// ---- Atomic Object Coordination Helpers ----

// Read-only linearizable Snapshot Isolation point read of perc.s3.obj.<bucket_id>.<key>.
// Uses shared librados-tso alloc_read_ts() via Client::snapshot_get().
inline int dedup_read_obj_snapshot(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& bucket_id,
    const std::string& key,
    const std::string& instance,
    DedupObjSnapshot& out_snap) {
  out_snap = DedupObjSnapshot{};
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return -EINVAL;
  }
  const std::string obj_oid = dedup_s3_obj_oid(bucket_id, key);
  const std::string subkey = dedup_normalize_instance(instance);

  ceph::bufferlist val;
  bool found = false;
  uint64_t read_ts = 0;
  uint64_t obj_cts = 0;
  int r = cli.snapshot_get(pool, obj_oid, subkey, val, found, &read_ts, &obj_cts);
  if (r < 0) {
    return dedup_map_backend_error(r);
  }
  // If alloc_read_ts() shared the same logical tick as the already-visible commit,
  // bump start_ts past obj_cts so unchanged objects never false-conflict (>=).
  out_snap.start_ts = (obj_cts > 0 && read_ts <= obj_cts) ? (obj_cts + 1) : read_ts;
  out_snap.found = found;
  out_snap.commit_ts = obj_cts;
  out_snap.state_bl = val;
  if (found && val.length() > 0) {
    try {
      auto it = val.cbegin();
      decode(out_snap.state, it);
    } catch (const ceph::buffer::error&) {
      // Non-standard payload (e.g. S3ObjMarkerRecord); keep raw state_bl.
    }
  }
  return 0;
}

// Foreground atomic mutation commit (1PC fast path) on perc.s3.obj.<bucket_id>.<key>.
// Advances commit_ts on foreground PUT / CopyObject / zero-copy self-copy (exists=true)
// and writes an MVCC tombstone on DELETE (exists=false) so any concurrent dedup
// detects the SI Write-Write conflict in dedup_try_share_tails() (#72579).
inline int dedup_commit_obj_mutation(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& bucket_id,
    const std::string& key,
    const std::string& instance,
    const DedupObjCoordState& rec) {
  if (pool.empty() || bucket_id.empty() || key.empty()) {
    return -EINVAL;
  }
  const std::string obj_oid = dedup_s3_obj_oid(bucket_id, key);
  const std::string subkey = dedup_normalize_instance(instance);

  return detail::dedup_run_txn(
      cli,
      [&](rados::percolator::Txn& txn, int& /*logical_err*/) -> int {
        if (rec.exists) {
          ceph::bufferlist rbl;
          encode(rec, rbl);
          return txn.put(pool, obj_oid, subkey, std::move(rbl));
        }
        return txn.del(pool, obj_oid, subkey);
      },
      /*max_retries=*/32);
}

// ---- Atomic Tail-Sharing Refcount Helpers (#72579) ----

// Atomically removes `owner:<bucket_id>:<obj_key>` and decrements `refcount` on
// perc.dedup.tail.<tail_oid_hash>. Sets `should_delete_tail_out = (refcount == 0)`
// on success (fail-safe `false` on any error) so a concurrent copy/dedup share
// can NEVER see its shared tail deleted out from under it (#72579).
inline int dedup_release_tail(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& bucket_id,
    const std::string& obj_key,
    const std::string& tail_oid,
    bool& should_delete_tail_out,
    const std::string& instance = "",
    uint64_t* out_refcount = nullptr) {
  should_delete_tail_out = false;
  if (pool.empty() || bucket_id.empty() || obj_key.empty() || tail_oid.empty()) {
    return -EINVAL;
  }

  const std::string t_perc_oid = dedup_tail_oid(tail_oid);
  const std::string owner_id = dedup_tail_owner_id(bucket_id, obj_key, instance);
  const std::string owner_key = dedup_tail_owner_subkey(owner_id);

  bool local_should_delete = false;
  uint64_t local_refcount = 0;

  int r = detail::dedup_run_txn(
      cli,
      [&](rados::percolator::Txn& txn, int& logical_err) -> int {
        local_should_delete = false;
        local_refcount = 0;

        ceph::bufferlist meta_bl;
        bool meta_found = false;
        int tr = txn.get(pool, t_perc_oid, DEDUP_TAIL_META_KEY,
                         meta_bl, meta_found);
        if (tr < 0) {
          return tr;
        }
        if (!meta_found || meta_bl.length() == 0) {
          // Untracked/unshared legacy tail: caller may proceed with normal delete.
          local_should_delete = true;
          local_refcount = 0;
          return 0;
        }

        PercolatorDedupTailRecord tail_rec;
        try {
          auto it = meta_bl.cbegin();
          decode(tail_rec, it);
        } catch (const ceph::buffer::error&) {
          logical_err = -EIO;
          return -EIO;
        }

        ceph::bufferlist owner_bl;
        bool owner_found = false;
        tr = txn.get(pool, t_perc_oid, owner_key, owner_bl, owner_found);
        if (tr < 0) {
          return tr;
        }
        if (!owner_found) {
          // Idempotent duplicate release: do not double-decrement refcount.
          local_refcount = tail_rec.refcount;
          local_should_delete = (tail_rec.refcount == 0 || tail_rec.deleted);
          return 0;
        }

        tr = txn.del(pool, t_perc_oid, owner_key);
        if (tr < 0) {
          return tr;
        }
        tail_rec.owners.erase(owner_id);
        if (tail_rec.refcount > 0) {
          tail_rec.refcount--;
        }
        if (tail_rec.refcount == 0) {
          tail_rec.deleted = true;
          local_should_delete = true;
        } else {
          tail_rec.deleted = false;
          local_should_delete = false;
        }
        local_refcount = tail_rec.refcount;

        ceph::bufferlist new_meta_bl;
        encode(tail_rec, new_meta_bl);
        return txn.put(pool, t_perc_oid, DEDUP_TAIL_META_KEY,
                       std::move(new_meta_bl),
                       rados::percolator::AssertMode::EXISTS);
      });
  if (r == 0) {
    should_delete_tail_out = local_should_delete;
    if (out_refcount) {
      *out_refcount = local_refcount;
    }
  } else {
    should_delete_tail_out = false;
  }
  return r;
}

// Atomically verifies that:
//   1. perc.s3.obj.<src_bucket_id>.<src_key> is live and has NOT been modified
//      or deleted since `src_start_ts` (SI Write-Write conflict guard),
//   2. perc.s3.obj.<dst_bucket_id>.<dst_key> is live (and unmodified since
//      optional `dst_start_ts`), and
//   3. All `tail_oids` are non-deleted in perc.dedup.tail.<tail_oid_hash>,
// and increments each tail's refcount + links `owner:<dst>` (and `owner:<src>`
// if not yet registered) + participates in the write set of both src and dst
// object markers in ONE Percolator Txn (using LOCK_PUT, NEVER LOCK_ONLY).
// Note: "perc.dedup.tail." < "perc.s3.obj." and "meta" < "owner:", so the
// primary key is ALWAYS a LOCK_PUT on perc.dedup.tail.<hash>["meta"].
inline int dedup_try_share_tails(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& src_bucket_id,
    const std::string& src_key,
    const std::string& dst_bucket_id,
    const std::string& dst_key,
    const std::vector<std::string>& tail_oids,
    uint64_t src_start_ts,
    const std::string& src_instance = "",
    const std::string& dst_instance = "",
    uint64_t dst_start_ts = 0,
    uint64_t* out_last_refcount = nullptr) {
  if (pool.empty() || src_bucket_id.empty() || src_key.empty() ||
      dst_bucket_id.empty() || dst_key.empty() || tail_oids.empty()) {
    return -EINVAL;
  }

  // Deduplicate tail OIDs deterministically
  std::vector<std::string> unique_tails;
  {
    std::set<std::string> seen;
    unique_tails.reserve(tail_oids.size());
    for (const auto& t : tail_oids) {
      if (!t.empty() && seen.insert(t).second) {
        unique_tails.push_back(t);
      }
    }
  }
  if (unique_tails.empty()) {
    return -EINVAL;
  }

  const std::string src_oid = dedup_s3_obj_oid(src_bucket_id, src_key);
  const std::string dst_oid = dedup_s3_obj_oid(dst_bucket_id, dst_key);
  const std::string src_subkey = dedup_normalize_instance(src_instance);
  const std::string dst_subkey = dedup_normalize_instance(dst_instance);
  const bool same_obj = (src_oid == dst_oid && src_subkey == dst_subkey);

  const std::string src_owner_id =
      dedup_tail_owner_id(src_bucket_id, src_key, src_instance);
  const std::string dst_owner_id =
      dedup_tail_owner_id(dst_bucket_id, dst_key, dst_instance);
  const std::string src_owner_key = dedup_tail_owner_subkey(src_owner_id);
  const std::string dst_owner_key = dedup_tail_owner_subkey(dst_owner_id);

  // Process in chunks of at most 64 tails so Async Commit secondary lists stay
  // bounded even for very large multipart objects.
  constexpr size_t kChunkSize = 64;
  uint64_t eff_src_start_ts = src_start_ts;
  uint64_t eff_dst_start_ts = dst_start_ts;
  uint64_t last_refcount = 0;

  for (size_t ofs = 0; ofs < unique_tails.size(); ofs += kChunkSize) {
    const size_t end = std::min(unique_tails.size(), ofs + kChunkSize);
    rados::percolator::TxnStats chunk_stats;
    uint64_t chunk_last_rc = 0;

    int r = detail::dedup_run_txn(
        cli,
        [&](rados::percolator::Txn& txn, int& logical_err) -> int {
          // 1. Verify SRC is live and unmodified/undeleted since eff_src_start_ts
          ceph::bufferlist src_bl;
          bool src_found = false;
          uint64_t src_cts = 0;
          int tr = txn.get(pool, src_oid, src_subkey,
                           src_bl, src_found, &src_cts);
          if (tr < 0) {
            return tr;
          }
          if (eff_src_start_ts > 0 && src_cts >= eff_src_start_ts) {
            logical_err = -ECANCELED;
            return -ECANCELED;
          }
          if (!src_found && src_cts > 0) {
            logical_err = -ENOENT;
            return -ENOENT;
          }
          if (src_found && !detail::is_obj_coord_live(src_bl)) {
            logical_err = -ENOENT;
            return -ENOENT;
          }

          // 2. Verify DST is live (and unmodified since eff_dst_start_ts if given)
          ceph::bufferlist dst_bl;
          bool dst_found = false;
          uint64_t dst_cts = 0;
          if (!same_obj) {
            tr = txn.get(pool, dst_oid, dst_subkey,
                         dst_bl, dst_found, &dst_cts);
            if (tr < 0) {
              return tr;
            }
            if (eff_dst_start_ts > 0 && dst_cts >= eff_dst_start_ts) {
              logical_err = -ECANCELED;
              return -ECANCELED;
            }
            if (!dst_found && dst_cts > 0) {
              logical_err = -ENOENT;
              return -ENOENT;
            }
            if (dst_found && !detail::is_obj_coord_live(dst_bl)) {
              logical_err = -ENOENT;
              return -ENOENT;
            }
          }

          // 3. Increment refcount and link owner subkeys on every tail in chunk
          for (size_t i = ofs; i < end; ++i) {
            const std::string t_perc_oid = dedup_tail_oid(unique_tails[i]);

            ceph::bufferlist meta_bl;
            bool meta_found = false;
            tr = txn.get(pool, t_perc_oid, DEDUP_TAIL_META_KEY,
                         meta_bl, meta_found);
            if (tr < 0) {
              return tr;
            }

            PercolatorDedupTailRecord tail_rec;
            if (meta_found && meta_bl.length() > 0) {
              try {
                auto it = meta_bl.cbegin();
                decode(tail_rec, it);
              } catch (const ceph::buffer::error&) {
                logical_err = -EIO;
                return -EIO;
              }
              if (tail_rec.deleted) {
                logical_err = -ENOENT;
                return -ENOENT;
              }
            }

            ceph::bufferlist tmp_bl;
            bool src_owner_exists = false;
            tr = txn.get(pool, t_perc_oid, src_owner_key, tmp_bl, src_owner_exists);
            if (tr < 0) {
              return tr;
            }

            bool dst_owner_exists = false;
            if (dst_owner_key == src_owner_key) {
              dst_owner_exists = src_owner_exists;
            } else {
              tr = txn.get(pool, t_perc_oid, dst_owner_key, tmp_bl, dst_owner_exists);
              if (tr < 0) {
                return tr;
              }
            }

            if (!src_owner_exists) {
              tr = txn.put_str(pool, t_perc_oid, src_owner_key, "1",
                               rados::percolator::AssertMode::NOT_EXISTS);
              if (tr < 0) {
                return tr;
              }
              tail_rec.refcount++;
              if (tail_rec.owners.size() < DEDUP_TAIL_INLINE_OWNERS_CAP) {
                tail_rec.owners.insert(src_owner_id);
              }
            }
            if (dst_owner_key != src_owner_key && !dst_owner_exists) {
              tr = txn.put_str(pool, t_perc_oid, dst_owner_key, "1",
                               rados::percolator::AssertMode::NOT_EXISTS);
              if (tr < 0) {
                return tr;
              }
              tail_rec.refcount++;
              if (tail_rec.owners.size() < DEDUP_TAIL_INLINE_OWNERS_CAP) {
                tail_rec.owners.insert(dst_owner_id);
              }
            }
            tail_rec.deleted = false;
            chunk_last_rc = tail_rec.refcount;

            ceph::bufferlist new_meta_bl;
            encode(tail_rec, new_meta_bl);
            tr = txn.put(pool, t_perc_oid, DEDUP_TAIL_META_KEY,
                         std::move(new_meta_bl),
                         meta_found ? rados::percolator::AssertMode::EXISTS
                                    : rados::percolator::AssertMode::NOT_EXISTS);
            if (tr < 0) {
              return tr;
            }
          }

          // 4. Write-set guard on SRC & DST object markers (LOCK_PUT, never LOCK_ONLY)
          //    to enforce strict SI Write-Write conflict serialization against any
          //    concurrent foreground PUT / COPY / DELETE on src or dst.
          tr = txn.put(pool, src_oid, src_subkey,
                       src_found ? src_bl : detail::make_live_obj_coord_bl(src_subkey),
                       src_found ? rados::percolator::AssertMode::EXISTS
                                 : rados::percolator::AssertMode::NOT_EXISTS);
          if (tr < 0) {
            return tr;
          }
          if (!same_obj) {
            tr = txn.put(pool, dst_oid, dst_subkey,
                         dst_found ? dst_bl : detail::make_live_obj_coord_bl(dst_subkey),
                         dst_found ? rados::percolator::AssertMode::EXISTS
                                   : rados::percolator::AssertMode::NOT_EXISTS);
            if (tr < 0) {
              return tr;
            }
          }
          return 0;
        },
        /*max_retries=*/24,
        &chunk_stats);
    if (r < 0) {
      // Roll back dst ownership on any already-committed earlier chunks.
      for (size_t j = 0; j < ofs; ++j) {
        bool ignored_del = false;
        (void)dedup_release_tail(cli, pool, dst_bucket_id, dst_key,
                                 unique_tails[j], ignored_del, dst_instance);
      }
      return r;
    }

    last_refcount = chunk_last_rc;
    // Advance effective snapshot thresholds past our own committed chunk so
    // subsequent chunks of the same multi-stripe object do not self-conflict.
    if (eff_src_start_ts > 0 && chunk_stats.commit_ts >= eff_src_start_ts) {
      eff_src_start_ts = chunk_stats.commit_ts + 1;
    }
    if (eff_dst_start_ts > 0 && chunk_stats.commit_ts >= eff_dst_start_ts) {
      eff_dst_start_ts = chunk_stats.commit_ts + 1;
    }
  }

  if (out_last_refcount) {
    *out_last_refcount = last_refcount;
  }
  return 0;
}

// Single-tail convenience entry point: atomically verifies src unmodified since
// src_start_ts, verifies dst is live, and increments perc.dedup.tail refcount +
// links owner:<dst> in ONE Percolator Txn (#72579).
inline int dedup_try_share_tail(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& src_bucket_id,
    const std::string& src_key,
    const std::string& dst_bucket_id,
    const std::string& dst_key,
    const std::string& tail_oid,
    uint64_t src_start_ts,
    const std::string& src_instance = "",
    const std::string& dst_instance = "",
    uint64_t dst_start_ts = 0,
    uint64_t* out_refcount = nullptr) {
  if (tail_oid.empty()) {
    return -EINVAL;
  }
  std::vector<std::string> tails{tail_oid};
  return dedup_try_share_tails(cli, pool,
                               src_bucket_id, src_key,
                               dst_bucket_id, dst_key,
                               tails, src_start_ts,
                               src_instance, dst_instance,
                               dst_start_ts, out_refcount);
}

// ---- Per-RGWRados Dedup Coordinator ----
// Owned by RGWRados (initialized from cct->_conf in init_complete() / lazily
// in get_percolator_dedup() and destroyed in RGWRados::finalize() before
// RGWRados::rados). Thread-safe across dedup background threads, Beast workers,
// and radosgw-admin CLI commands.
class DedupCoordinator {
 public:
  DedupCoordinator(librados::Rados* rados,
                   std::string pool,
                   rados::percolator::ClientConfig cfg)
      : pool_(std::move(pool)),
        cfg_(std::move(cfg)),
        client_(std::make_unique<rados::percolator::Client>(rados, cfg_)) {}
  ~DedupCoordinator() = default;

  DedupCoordinator(const DedupCoordinator&) = delete;
  DedupCoordinator& operator=(const DedupCoordinator&) = delete;

  const std::string& pool() const { return pool_; }
  const rados::percolator::ClientConfig& config() const { return cfg_; }
  rados::percolator::Client* client() const { return client_.get(); }

  int register_scan(const std::string& scan_id,
                    uint64_t ttl_sec = DEDUP_DEFAULT_SCAN_TTL_SEC,
                    uint64_t* epoch_out = nullptr,
                    bool force_replace = false) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_register_scan(*client_, pool_, scan_id, ttl_sec,
                               epoch_out, force_replace);
  }

  int abort_active_scan(const std::string& expected_scan_id = "") {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_abort_active_scan(*client_, pool_, expected_scan_id);
  }

  int register_slab(const std::string& scan_id, const std::string& slab_oid) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_register_slab(*client_, pool_, scan_id, slab_oid);
  }

  int unregister_slabs(const std::string& scan_id,
                       const std::vector<std::string>& slab_oids) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_unregister_slabs(*client_, pool_, scan_id, slab_oids);
  }

  int reap_stale_slabs(const std::string& active_scan_id,
                       std::vector<std::string>& stale_slabs_out,
                       uint32_t max_batch = DEDUP_MAX_SLAB_TXN_BATCH) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_reap_stale_slabs(*client_, pool_, active_scan_id,
                                  stale_slabs_out, max_batch);
  }

  int complete_scan(const std::string& scan_id,
                    std::vector<std::string>* scan_slabs_out = nullptr) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_complete_scan(*client_, pool_, scan_id, scan_slabs_out);
  }

  int read_obj_snapshot(const std::string& bucket_id,
                        const std::string& key,
                        const std::string& instance,
                        DedupObjSnapshot& out_snap) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_read_obj_snapshot(*client_, pool_, bucket_id, key,
                                   instance, out_snap);
  }

  int commit_obj_mutation(const std::string& bucket_id,
                          const std::string& key,
                          const std::string& instance,
                          const DedupObjCoordState& rec) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_commit_obj_mutation(*client_, pool_, bucket_id, key,
                                     instance, rec);
  }

  int release_tail(const std::string& bucket_id,
                   const std::string& obj_key,
                   const std::string& tail_oid,
                   bool& should_delete_tail_out,
                   const std::string& instance = "",
                   uint64_t* out_refcount = nullptr) {
    if (!client_) {
      should_delete_tail_out = false;
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_release_tail(*client_, pool_, bucket_id, obj_key, tail_oid,
                              should_delete_tail_out, instance, out_refcount);
  }

  int try_share_tails(const std::string& src_bucket_id,
                      const std::string& src_key,
                      const std::string& dst_bucket_id,
                      const std::string& dst_key,
                      const std::vector<std::string>& tail_oids,
                      uint64_t src_start_ts,
                      const std::string& src_instance = "",
                      const std::string& dst_instance = "",
                      uint64_t dst_start_ts = 0,
                      uint64_t* out_last_refcount = nullptr) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_try_share_tails(*client_, pool_,
                                 src_bucket_id, src_key,
                                 dst_bucket_id, dst_key,
                                 tail_oids, src_start_ts,
                                 src_instance, dst_instance,
                                 dst_start_ts, out_last_refcount);
  }

  int try_share_tail(const std::string& src_bucket_id,
                     const std::string& src_key,
                     const std::string& dst_bucket_id,
                     const std::string& dst_key,
                     const std::string& tail_oid,
                     uint64_t src_start_ts,
                     const std::string& src_instance = "",
                     const std::string& dst_instance = "",
                     uint64_t dst_start_ts = 0,
                     uint64_t* out_refcount = nullptr) {
    if (!client_) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return dedup_try_share_tail(*client_, pool_,
                                src_bucket_id, src_key,
                                dst_bucket_id, dst_key,
                                tail_oid, src_start_ts,
                                src_instance, dst_instance,
                                dst_start_ts, out_refcount);
  }

 private:
  std::string pool_;
  rados::percolator::ClientConfig cfg_;
  std::unique_ptr<rados::percolator::Client> client_;
};

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_DEDUP_H
