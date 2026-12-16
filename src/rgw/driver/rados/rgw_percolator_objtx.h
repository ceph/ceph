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

// RGW Percolator Coordinator for Object Data Path, Copy, OLH, Cloud Tiering,
// Lifecycle, and Atomic Head + Tail/Part Ownership & Commit-Gated Reaping.
//
// Coordinates across:
//   - RGWRados::Object::Write::_do_write_meta (conditional versioned PUT,
//     monotonic OLH epochs, foreground object/OLH commit_ts advancement)
//   - RGWRados::Object::Delete::delete_obj (conditional DELETE, versioned
//     delete marker / unlink, OSD idtag pin)
//   - RGWRados::copy_obj / copy_obj_data & RGWPutObj::get_data (SI copy-self,
//     multi-chunk UploadPartCopy source pinning)
//   - RGWRados::rewrite_obj / transition_obj / restore_obj_from_cloud
//   - RGWRados::apply_olh_log / clear_olh (monotonic OLH reconciliation &
//     deferred null-version removal)
//   - RadosObject::modify_obj_attrs / transition_to_cloud / write_cloud_tier /
//     restore_obj_from_cloud / handle_obj_expiry
//   - RGWLC (LCObjsLister snapshot ts, expiration & storage-class transitions)
//   - AtomicObjectProcessor / MultipartObjectProcessor / AppendObjectProcessor /
//     RadosWriter / RadosMultipartUpload::complete / UpdateIndex /
//     RGWIndexCompletionManager / check_disk_state (atomic head+tail ownership
//     & commit-gated reaping)
//
// Gated at runtime by `rgw_percolator_object_lc_olh` (default: false) and
// powered by public `librados-percolator` + `librados-tso`.

#ifndef CEPH_RGW_PERCOLATOR_OBJTX_H
#define CEPH_RGW_PERCOLATOR_OBJTX_H

#include <cstdint>
#include <cstdio>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "include/buffer.h"
#include "include/encoding.h"
#include "rgw_obj_types.h"

#ifdef WITH_RADOSGW_RADOS
#include "rados/librados_percolator.hpp"
#include "rados/librados_tso.hpp"
#endif

class DoutPrefixProvider;
class RGWRados;
namespace rgw::sal { class Driver; }

namespace rgw::percolator {

// ---- Object / Cloud Tiering / Lifecycle / OLH Coordination Types ----

enum CoordTarget : uint8_t {
  TARGET_OBJ  = 1 << 0,
  TARGET_OLH  = 1 << 1,
  TARGET_BOTH = TARGET_OBJ | TARGET_OLH,
};

// S3 Object / OLH Coordination Record stored inside cls_percolator MVCC keys.
struct ObjCoordState {
  bool exists = false;
  bool delete_marker = false;
  bool cloud_tiered = false;
  std::string etag;
  std::string storage_class;
  std::string instance;         // normalized version instance ("null" or version_id)
  std::string current_instance; // for OLH records: active current instance or ""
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
WRITE_CLASS_ENCODER(ObjCoordState)

// Result of a Percolator Snapshot Isolation read on an S3 object (and optional OLH).
struct ObjSnapshot {
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
  bool found = false;
  ceph::bufferlist state_bl;
  ObjCoordState state;

  uint64_t olh_commit_ts = 0;
  bool olh_found = false;
  ceph::bufferlist olh_state_bl;
  ObjCoordState olh_state;
};

struct ConditionalVersionedPutParams {
  std::string bucket_id;
  std::string key;
  std::string subkey;
  ObjCoordState rec;
  uint64_t snap_olh_commit_ts = 0;
  const char* if_match = nullptr;
  const char* if_nomatch = nullptr;
  bool cond_expected_exists = false;
  std::string cond_expected_instance;
  std::optional<uint64_t> requested_olh_epoch;
};

// ---- Object Transaction & Tail Generation State Machines ----

enum class ObjTxState : uint8_t {
  UNKNOWN = 0,
  WRITING = 1,
  HEAD_COMMITTED = 2,
  BI_LINKED = 3,
  ABORTED = 4,
};

enum class TailGenStatus : uint8_t {
  UNKNOWN = 0,
  LIVE_WRITING = 1,
  COMMITTED_LIVE = 2,
  RETIRED_GC = 3,
  ABORTED_REAP = 4,
};

inline std::string objtx_state_to_str(ObjTxState s) {
  switch (s) {
    case ObjTxState::WRITING:        return "WRITING";
    case ObjTxState::HEAD_COMMITTED: return "HEAD_COMMITTED";
    case ObjTxState::BI_LINKED:      return "BI_LINKED";
    case ObjTxState::ABORTED:        return "ABORTED";
    case ObjTxState::UNKNOWN:
    default:                         return "UNKNOWN";
  }
}

inline std::string tailgen_status_to_str(TailGenStatus s) {
  switch (s) {
    case TailGenStatus::LIVE_WRITING:   return "LIVE_WRITING";
    case TailGenStatus::COMMITTED_LIVE: return "COMMITTED_LIVE";
    case TailGenStatus::RETIRED_GC:     return "RETIRED_GC";
    case TailGenStatus::ABORTED_REAP:   return "ABORTED_REAP";
    case TailGenStatus::UNKNOWN:
    default:                            return "UNKNOWN";
  }
}

// Stored under perc.s3.objtx.<bucket_id>.<oid_hash_or_key> in coordinator pool.
struct PercolatorObjTxRecord {
  std::string head_tag;
  std::string tail_gen;
  uint8_t state = static_cast<uint8_t>(ObjTxState::UNKNOWN);
  bool quota_accounted = false;
  uint64_t commit_epoch = 0;

  ObjTxState get_state() const { return static_cast<ObjTxState>(state); }
  void set_state(ObjTxState s) { state = static_cast<uint8_t>(s); }

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(head_tag, bl);
    encode(tail_gen, bl);
    encode(state, bl);
    encode(quota_accounted, bl);
    encode(commit_epoch, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(head_tag, bl);
    decode(tail_gen, bl);
    decode(state, bl);
    decode(quota_accounted, bl);
    decode(commit_epoch, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorObjTxRecord)

// Stored under perc.s3.tailgen.<bucket_id>.<tail_gen> in coordinator pool.
struct PercolatorTailGenRecord {
  uint8_t status = static_cast<uint8_t>(TailGenStatus::UNKNOWN);
  std::string owner_oid;
  std::string head_tag;

  TailGenStatus get_status() const { return static_cast<TailGenStatus>(status); }
  void set_status(TailGenStatus s) { status = static_cast<uint8_t>(s); }

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    encode(owner_oid, bl);
    encode(head_tag, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    decode(owner_oid, bl);
    decode(head_tag, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorTailGenRecord)

// ---- Key & OID Normalization Helpers ----

inline std::string normalize_instance(const std::string& instance) {
  return (instance.empty() || instance == "null") ? "null" : instance;
}

inline std::string encode_key_component(const std::string& key) {
  bool printable = (key.size() <= 128);
  if (printable) {
    for (unsigned char c : key) {
      if (c < 0x20 || c >= 0x7f) {
        printable = false;
        break;
      }
    }
  }
  if (printable) {
    return key;
  }
  uint64_t h1 = 14695981039346656037ULL;
  uint64_t h2 = 1099511628211ULL ^ 0x9e3779b97f4a7c15ULL;
  for (unsigned char c : key) {
    h1 ^= c;
    h1 *= 1099511628211ULL;
    h2 ^= static_cast<uint64_t>(c) + 0x517cc1b727220a95ULL;
    h2 *= 1099511628211ULL;
  }
  char buf[40];
  std::snprintf(buf, sizeof(buf), "h.%016llx%016llx",
                static_cast<unsigned long long>(h1),
                static_cast<unsigned long long>(h2));
  return std::string(buf);
}

inline std::string s3_obj_oid(const std::string& bucket_id,
                              const std::string& key) {
  return "perc.s3.obj." + bucket_id + "." + encode_key_component(key);
}

inline std::string s3_olh_oid(const std::string& bucket_id,
                              const std::string& key) {
  return "perc.s3.olh." + bucket_id + "." + encode_key_component(key);
}

inline std::string s3_objtx_oid(const std::string& bucket_id,
                                const std::string& obj_key) {
  return "perc.s3.objtx." + bucket_id + "." + encode_key_component(obj_key);
}

inline std::string s3_tailgen_oid(const std::string& bucket_id,
                                  const std::string& tail_gen) {
  return "perc.s3.tailgen." + bucket_id + "." + encode_key_component(tail_gen);
}

// Build canonical key string for perc.s3.objtx.<bucket_id>.<key>.
// Preserves plain key name for normal unversioned objects while isolating
// distinct version instances and namespaced (e.g. multipart part) objects.
inline std::string make_objtx_key(const rgw_obj_key& key) {
  std::string out;
  if (!key.ns.empty()) {
    out.append(key.ns);
    out.push_back('/');
  }
  out.append(key.name);
  if (!key.instance.empty() && key.instance != "null") {
    out.push_back('@');
    out.append(key.instance);
  }
  return out;
}

inline std::string normalize_tail_gen(const std::string& raw) {
  size_t pos = 0;
  while (pos < raw.size() && raw[pos] == '.') {
    ++pos;
  }
  return pos > 0 ? raw.substr(pos) : raw;
}

// ---- Coroutine-Safe In-Flight Object Transaction Registry ----
//
// Bridges ObjectProcessor::complete() / RadosMultipartUpload::complete() and
// RGWRados::Bucket::UpdateIndex::complete()/cancel() without relying on
// thread_local (which is unsafe across Boost.Asio coroutine yields).

struct ActiveObjTxState {
  std::string bucket_id;
  std::string obj_key;
  std::string head_tag;
  std::string tail_gen;
  const void* dpp_key = nullptr;
  bool is_multipart_part = false;
  bool* head_committed = nullptr;
  bool* bi_linked = nullptr;
};

struct ActiveObjTxRegistry {
  std::mutex mu;
  std::unordered_map<std::string, ActiveObjTxState*> by_tag;
  std::unordered_map<std::string, ActiveObjTxState*> by_dpp_obj;

  static ActiveObjTxRegistry& instance() {
    static auto* reg = new ActiveObjTxRegistry();
    return *reg;
  }

  static std::string dpp_obj_key(const void* dpp_key,
                                 const std::string& bucket_id,
                                 const std::string& obj_key) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%p|", dpp_key);
    std::string k(buf);
    k.append(bucket_id);
    k.push_back('|');
    k.append(obj_key);
    return k;
  }

  void register_state(ActiveObjTxState* st) {
    std::lock_guard<std::mutex> lk(mu);
    if (!st->head_tag.empty()) {
      by_tag[st->head_tag] = st;
    }
    if (st->dpp_key && !st->bucket_id.empty() && !st->obj_key.empty()) {
      by_dpp_obj[dpp_obj_key(st->dpp_key, st->bucket_id, st->obj_key)] = st;
    }
  }

  void unregister_state(ActiveObjTxState* st) {
    std::lock_guard<std::mutex> lk(mu);
    if (!st->head_tag.empty()) {
      auto it = by_tag.find(st->head_tag);
      if (it != by_tag.end() && it->second == st) {
        by_tag.erase(it);
      }
    }
    if (st->dpp_key && !st->bucket_id.empty() && !st->obj_key.empty()) {
      auto it = by_dpp_obj.find(dpp_obj_key(st->dpp_key, st->bucket_id, st->obj_key));
      if (it != by_dpp_obj.end() && it->second == st) {
        by_dpp_obj.erase(it);
      }
    }
  }

  bool find_state(const std::string& optag,
                  const void* dpp_key,
                  const std::string& bucket_id,
                  const std::string& obj_key,
                  ActiveObjTxState& out_copy) {
    std::lock_guard<std::mutex> lk(mu);
    if (!optag.empty()) {
      auto it = by_tag.find(optag);
      if (it != by_tag.end() && it->second &&
          it->second->bucket_id == bucket_id &&
          it->second->obj_key == obj_key) {
        out_copy = *it->second;
        return true;
      }
    }
    if (dpp_key && !bucket_id.empty() && !obj_key.empty()) {
      auto it = by_dpp_obj.find(dpp_obj_key(dpp_key, bucket_id, obj_key));
      if (it != by_dpp_obj.end() && it->second) {
        out_copy = *it->second;
        return true;
      }
    }
    return false;
  }
};

struct ScopedActiveObjTx {
  ActiveObjTxState state;

  ScopedActiveObjTx(std::string bucket_id,
                    std::string obj_key,
                    std::string head_tag,
                    std::string tail_gen,
                    const void* dpp_key,
                    bool* head_committed,
                    bool* bi_linked,
                    bool is_multipart_part = false)
      : state{std::move(bucket_id),
              std::move(obj_key),
              std::move(head_tag),
              std::move(tail_gen),
              dpp_key,
              is_multipart_part,
              head_committed,
              bi_linked} {
    ActiveObjTxRegistry::instance().register_state(&state);
  }

  ~ScopedActiveObjTx() {
    ActiveObjTxRegistry::instance().unregister_state(&state);
  }

  ScopedActiveObjTx(const ScopedActiveObjTx&) = delete;
  ScopedActiveObjTx& operator=(const ScopedActiveObjTx&) = delete;
};

#ifdef WITH_RADOSGW_RADOS

// Per-RGWRados coordinator wrapping librados-percolator for S3 Object, Copy,
// OLH, Cloud Tiering, Lifecycle, and Head+Tail Ownership transactions.
// Thread-safe across concurrent Beast worker coroutines/threads.
class ObjectLcOlhCoordinator {
 public:
  ObjectLcOlhCoordinator(librados::Rados* rados,
                         std::string pool,
                         rados::percolator::ClientConfig cfg);
  ~ObjectLcOlhCoordinator() = default;

  ObjectLcOlhCoordinator(const ObjectLcOlhCoordinator&) = delete;
  ObjectLcOlhCoordinator& operator=(const ObjectLcOlhCoordinator&) = delete;

  const std::string& pool() const { return pool_; }
  const rados::percolator::ClientConfig& config() const { return cfg_; }
  rados::percolator::Client* client() const { return client_.get(); }

  // Allocate a strictly unique TSO timestamp suitable for explicit_start_ts
  // WW-conflict transitions (e.g. LCObjsLister page snapshot).
  int alloc_snapshot_ts(uint64_t& out_ts);

  // Read an object (and optionally its OLH) at a newly allocated unique
  // start_ts so the caller can later commit_obj_transition() with
  // explicit_start_ts = out_snap.start_ts.
  int read_obj_snapshot(const std::string& bucket_id,
                        const std::string& key,
                        const std::string& instance,
                        ObjSnapshot& out_snap,
                        bool read_olh = false);

  // Snapshot-isolated transition commit with explicit_start_ts (NO silent retry!).
  // Returns -ECANCELED on SI Write-Write conflict, -ERR_SERVICE_UNAVAILABLE on
  // backend/TSO unavailability, or 0 on commit.
  int commit_obj_transition(const std::string& bucket_id,
                            const std::string& key,
                            const std::string& instance,
                            const ObjCoordState& rec,
                            uint64_t explicit_start_ts,
                            uint8_t target = TARGET_OBJ,
                            rados::percolator::TxnStats* out_stats = nullptr);

  // Foreground atomic mutation commit (with automatic SI conflict retry).
  int commit_obj_mutation(const std::string& bucket_id,
                          const std::string& key,
                          const std::string& instance,
                          const ObjCoordState& rec,
                          uint8_t target = TARGET_OBJ,
                          rados::percolator::TxnStats* out_stats = nullptr);

  // Atomically validate conditional versioned PUT preconditions (If-Match /
  // If-None-Match) against perc.s3.olh.<bucket_id>.<key> and allocate a
  // strictly monotonic olh_epoch BEFORE writing the new version head / BI entry
  // (#72118, #74317).
  // Returns:
  //   0                        : committed; out_chosen_olh_epoch populated
  //   -ERR_PRECONDITION_FAILED : precondition violated
  //   -ERR_SERVICE_UNAVAILABLE : backend/TSO unavailable (fail closed)
  int commit_conditional_versioned_put(
      const ConditionalVersionedPutParams& params,
      uint64_t& out_chosen_olh_epoch);

  // Atomically advance perc.s3.obj.* and perc.s3.olh.* with a strictly
  // monotonic olh_epoch for unconditional versioned / suspended-null PUTs (#74317).
  int commit_monotonic_olh_put(const std::string& bucket_id,
                               const std::string& key,
                               const std::string& subkey,
                               const ObjCoordState& rec,
                               std::optional<uint64_t> requested_olh_epoch,
                               uint64_t& out_chosen_olh_epoch);

  // ---- Atomic Head + Tail/Part Ownership & Commit-Gated Reaping ----

  // Register tail write intent: marks perc.s3.tailgen.<bucket_id>.<tail_gen> as
  // LIVE_WRITING without disturbing any committed perc.s3.objtx record.
  int objtx_register_write(const std::string& bucket_id,
                           const std::string& obj_key,
                           const std::string& tail_gen);

  // Atomically commit the object head:
  //   1. Transitions perc.s3.tailgen.<bucket_id>.<tail_gen> -> COMMITTED_LIVE
  //   2. Updates perc.s3.objtx.<bucket_id>.<obj_key> -> HEAD_COMMITTED
  //   3. Retires any displaced previous tail_gen -> RETIRED_GC in the same txn
  int objtx_commit_head(const std::string& bucket_id,
                        const std::string& obj_key,
                        const std::string& head_tag,
                        const std::string& tail_gen,
                        bool quota_accounted,
                        uint64_t commit_epoch = 0);

  // Transition perc.s3.objtx.<bucket_id>.<obj_key> from HEAD_COMMITTED to BI_LINKED.
  int objtx_mark_bi_linked(const std::string& bucket_id,
                           const std::string& obj_key,
                           const std::string& head_tag);

  // Commit-gated tail reaping oracle. Fail-safe: sets can_reap_out = false on
  // any committed/retired generation or any Percolator/TSO error.
  int objtx_should_reap_tails(const std::string& bucket_id,
                              const std::string& tail_gen,
                              bool& can_reap_out,
                              bool& quota_accounted_out);

  // Deterministic read-only oracle for expired pending BI op recovery (#72102).
  bool objtx_is_head_committed(const std::string& bucket_id,
                               const std::string& obj_key,
                               const std::string& head_tag);

 private:
  std::string pool_;
  rados::percolator::ClientConfig cfg_;
  std::unique_ptr<rados::percolator::Client> client_;
};

// Active RGWRados registration for SAL-layer callers (rgw_lc.cc, rgw_op.cc)
// that hold only rgw::sal::Driver* (including wrapped FilterDriver instances).
void register_active_rados(RGWRados* store);
void unregister_active_rados(RGWRados* store);

// Resolve the active ObjectLcOlhCoordinator from a SAL Driver* when
// rgw_percolator_object_lc_olh is enabled. Sets out_coord = nullptr and returns 0
// when disabled (or non-RADOS driver); fails closed (< 0) if enabled and
// coordinator/pool initialization fails.
int get_percolator_obj_from_driver(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    std::shared_ptr<ObjectLcOlhCoordinator>& out_coord);

#endif // WITH_RADOSGW_RADOS

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_OBJTX_H
