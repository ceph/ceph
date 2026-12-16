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

#include "rgw_percolator_objtx.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <errno.h>
#include <thread>

#include "common/ceph_context.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "rgw_common.h"
#include "rgw_rados.h"
#include "rgw_sal_rados.h"
#include "rgw_string.h"

namespace rgw::percolator {

namespace {

constexpr int kDefaultObjTxRetries = 24;
constexpr int kDefaultObjCoordRetries = 32;
constexpr int kSnapshotReadRetries = 8;
constexpr int kReadOnlyOracleRetries = 16;

constexpr const char* kObjTxRecordKey = "record";
constexpr const char* kObjTxStateKey = "state";
constexpr const char* kTailGenRecordKey = "record";
constexpr const char* kTailGenStatusKey = "status";

std::string objtx_tag_key(const std::string& head_tag) {
  return "tag:" + head_tag;
}

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so S3 clients receive HTTP 503 rather than a
// misleading 404 NoSuchKey, and backend -ENOENT can never collide with logical
// object existence checks.
int map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ESTALE:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

// For explicit_start_ts transitions (no silent retry), distinguish genuine
// Snapshot Isolation Write-Write conflicts (-ECANCELED) from backend/TSO
// unavailability (-ERR_SERVICE_UNAVAILABLE).
int map_transition_error(int r, rados::percolator::TxnOutcome outcome) {
  if ((r == -ECANCELED || r == -EAGAIN || r == -ESTALE) &&
      outcome == rados::percolator::TxnOutcome::ABORTED) {
    return -ECANCELED;
  }
  return map_backend_error(r);
}

int stage_coord_writes(rados::percolator::Txn& txn,
                       const std::string& pool,
                       const std::string& bucket_id,
                       const std::string& key,
                       const std::string& instance,
                       const ObjCoordState& rec,
                       uint8_t target) {
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  const std::string subkey = normalize_instance(instance);

  if (target & TARGET_OBJ) {
    int r = 0;
    if (rec.exists) {
      ceph::bufferlist rbl;
      encode(rec, rbl);
      r = txn.put(pool, obj_oid, subkey, std::move(rbl));
    } else {
      r = txn.del(pool, obj_oid, subkey);
    }
    if (r < 0) {
      return r;
    }
  }
  if (target & TARGET_OLH) {
    ObjCoordState orec;
    orec.exists = rec.exists;
    orec.delete_marker = rec.delete_marker;
    orec.cloud_tiered = rec.cloud_tiered;
    orec.etag = rec.etag;
    orec.storage_class = rec.storage_class;
    orec.instance = subkey;
    orec.current_instance = rec.current_instance;
    orec.size = rec.size;
    orec.olh_epoch = rec.olh_epoch;
    ceph::bufferlist obl;
    encode(orec, obl);
    int r = txn.put(pool, olh_oid, "olh", std::move(obl));
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

int read_objtx_in_txn(rados::percolator::Txn& txn,
                      const std::string& pool,
                      const std::string& oid,
                      PercolatorObjTxRecord& out_rec,
                      bool& out_found) {
  out_rec = PercolatorObjTxRecord{};
  out_found = false;
  ceph::bufferlist bl;
  bool found = false;
  int r = txn.get(pool, oid, kObjTxRecordKey, bl, found);
  if (r < 0) {
    return r;
  }
  if (!found) {
    return 0;
  }
  try {
    auto it = bl.cbegin();
    decode(out_rec, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  out_found = true;
  return 0;
}

int write_objtx_in_txn(rados::percolator::Txn& txn,
                       const std::string& pool,
                       const std::string& oid,
                       const PercolatorObjTxRecord& rec) {
  ceph::bufferlist bl;
  encode(rec, bl);
  int r = txn.put(pool, oid, kObjTxRecordKey, std::move(bl));
  if (r < 0) {
    return r;
  }
  r = txn.put_str(pool, oid, kObjTxStateKey, objtx_state_to_str(rec.get_state()));
  if (r < 0) {
    return r;
  }
  if (!rec.head_tag.empty()) {
    r = txn.put_str(pool, oid, objtx_tag_key(rec.head_tag),
                    objtx_state_to_str(rec.get_state()));
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

int read_tailgen_in_txn(rados::percolator::Txn& txn,
                        const std::string& pool,
                        const std::string& oid,
                        PercolatorTailGenRecord& out_rec,
                        bool& out_found) {
  out_rec = PercolatorTailGenRecord{};
  out_found = false;
  ceph::bufferlist bl;
  bool found = false;
  int r = txn.get(pool, oid, kTailGenRecordKey, bl, found);
  if (r < 0) {
    return r;
  }
  if (!found) {
    return 0;
  }
  try {
    auto it = bl.cbegin();
    decode(out_rec, it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  out_found = true;
  return 0;
}

int write_tailgen_in_txn(rados::percolator::Txn& txn,
                         const std::string& pool,
                         const std::string& oid,
                         const PercolatorTailGenRecord& rec) {
  ceph::bufferlist bl;
  encode(rec, bl);
  int r = txn.put(pool, oid, kTailGenRecordKey, std::move(bl));
  if (r < 0) {
    return r;
  }
  return txn.put_str(pool, oid, kTailGenStatusKey,
                     tailgen_status_to_str(rec.get_status()));
}

struct ActiveRadosRegistry {
  std::mutex mu;
  RGWRados* active_store = nullptr;

  static ActiveRadosRegistry& instance() {
    static auto* reg = new ActiveRadosRegistry();
    return *reg;
  }
};

} // anonymous namespace

void register_active_rados(RGWRados* store) {
  if (!store) {
    return;
  }
  auto& reg = ActiveRadosRegistry::instance();
  std::lock_guard lk(reg.mu);
  reg.active_store = store;
}

void unregister_active_rados(RGWRados* store) {
  auto& reg = ActiveRadosRegistry::instance();
  std::lock_guard lk(reg.mu);
  if (!store || reg.active_store == store) {
    reg.active_store = nullptr;
  }
}

int get_percolator_obj_from_driver(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    std::shared_ptr<ObjectLcOlhCoordinator>& out_coord) {
  out_coord.reset();
  if (!dpp || !dpp->get_cct() ||
      !dpp->get_cct()->_conf.get_val<bool>("rgw_percolator_object_lc_olh")) {
    return 0;
  }
  if (auto* rs = dynamic_cast<rgw::sal::RadosStore*>(driver); rs && rs->getRados()) {
    return rs->getRados()->get_percolator_obj(dpp, out_coord);
  }
  RGWRados* fallback_store = nullptr;
  {
    auto& reg = ActiveRadosRegistry::instance();
    std::lock_guard lk(reg.mu);
    fallback_store = reg.active_store;
  }
  if (fallback_store) {
    return fallback_store->get_percolator_obj(dpp, out_coord);
  }
  return 0;
}

ObjectLcOlhCoordinator::ObjectLcOlhCoordinator(
    librados::Rados* rados,
    std::string pool,
    rados::percolator::ClientConfig cfg)
    : pool_(std::move(pool)),
      cfg_(std::move(cfg)),
      client_(std::make_unique<rados::percolator::Client>(rados, cfg_)) {}

int ObjectLcOlhCoordinator::alloc_snapshot_ts(uint64_t& out_ts) {
  out_ts = 0;
  if (!client_ || !client_->tso_client()) {
    return -ERR_SERVICE_UNAVAILABLE;
  }
  int r = client_->tso_client()->alloc_ts(out_ts);
  if (r < 0) {
    out_ts = 0;
    return map_backend_error(r);
  }
  return 0;
}

int ObjectLcOlhCoordinator::read_obj_snapshot(const std::string& bucket_id,
                                              const std::string& key,
                                              const std::string& instance,
                                              ObjSnapshot& out_snap,
                                              bool read_olh) {
  out_snap = ObjSnapshot{};
  if (!client_ || pool_.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string obj_oid = s3_obj_oid(bucket_id, key);
  const std::string subkey = normalize_instance(instance);
  const std::string olh_oid = read_olh ? s3_olh_oid(bucket_id, key) : std::string();

  int last_err = -EIO;
  for (int attempt = 0; attempt < kSnapshotReadRetries; ++attempt) {
    out_snap = ObjSnapshot{};
    std::unique_ptr<rados::percolator::Txn> txn;
    // Allocate a unique RW start_ts via alloc_ts() so out_snap.start_ts can
    // safely be reused as explicit_start_ts in commit_obj_transition().
    int r = client_->begin(txn);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return map_backend_error(r);
    }
    out_snap.start_ts = txn->start_ts();

    ceph::bufferlist val;
    bool found = false;
    uint64_t obj_cts = 0;
    r = txn->get(pool_, obj_oid, subkey, val, found, &obj_cts);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return map_backend_error(r);
    }
    out_snap.found = found;
    out_snap.commit_ts = obj_cts;
    out_snap.state_bl = val;
    if (found && val.length() > 0) {
      try {
        auto it = val.cbegin();
        decode(out_snap.state, it);
      } catch (const ceph::buffer::error&) {
        // Non-standard payload; keep raw state_bl.
      }
    }

    if (read_olh) {
      ceph::bufferlist olh_val;
      bool olh_found = false;
      uint64_t olh_cts = 0;
      r = txn->get(pool_, olh_oid, "olh", olh_val, olh_found, &olh_cts);
      if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
        last_err = r;
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (r < 0) {
        return map_backend_error(r);
      }
      out_snap.olh_found = olh_found;
      out_snap.olh_commit_ts = olh_cts;
      out_snap.olh_state_bl = olh_val;
      if (olh_found && olh_val.length() > 0) {
        try {
          auto it = olh_val.cbegin();
          decode(out_snap.olh_state, it);
        } catch (const ceph::buffer::error&) {
        }
      }
    }
    return 0;
  }
  return map_backend_error(last_err);
}

int ObjectLcOlhCoordinator::commit_obj_transition(
    const std::string& bucket_id,
    const std::string& key,
    const std::string& instance,
    const ObjCoordState& rec,
    uint64_t explicit_start_ts,
    uint8_t target,
    rados::percolator::TxnStats* out_stats) {
  if (!client_ || pool_.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  rados::percolator::TxnOptions opts;
  opts.explicit_start_ts = explicit_start_ts;
  std::unique_ptr<rados::percolator::Txn> txn;
  int r = client_->begin(txn, opts);
  if (r < 0) {
    return map_backend_error(r);
  }
  r = stage_coord_writes(*txn, pool_, bucket_id, key, instance, rec, target);
  if (r < 0) {
    return map_backend_error(r);
  }
  r = txn->commit();
  if (out_stats) {
    *out_stats = txn->stats();
  }
  if (r < 0) {
    return map_transition_error(r, txn->stats().outcome);
  }
  if (txn->stats().outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -ECANCELED;
  }
  return 0;
}

int ObjectLcOlhCoordinator::commit_obj_mutation(
    const std::string& bucket_id,
    const std::string& key,
    const std::string& instance,
    const ObjCoordState& rec,
    uint8_t target,
    rados::percolator::TxnStats* out_stats) {
  if (!client_ || pool_.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        return stage_coord_writes(txn, pool_, bucket_id, key, instance, rec, target);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (out_stats) {
    *out_stats = stats;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int ObjectLcOlhCoordinator::commit_conditional_versioned_put(
    const ConditionalVersionedPutParams& params,
    uint64_t& out_chosen_olh_epoch) {
  if (!client_ || pool_.empty() || params.bucket_id.empty() || params.key.empty()) {
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(params.bucket_id, params.key);
  uint64_t chosen_olh_epoch = out_chosen_olh_epoch;
  bool precond_failed = false;
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        precond_failed = false;
        ceph::bufferlist olh_val;
        bool olh_found = false;
        uint64_t cur_olh_cts = 0;
        int tr = txn.get(pool_, olh_oid, "olh", olh_val, olh_found, &cur_olh_cts);
        if (tr < 0) {
          return tr;
        }
        ObjCoordState cur_olh;
        if (olh_found && olh_val.length() > 0) {
          try {
            auto it = olh_val.cbegin();
            decode(cur_olh, it);
          } catch (const ceph::buffer::error&) {
            return -EIO;
          }
        }

        const bool olh_changed = olh_found && (cur_olh_cts > params.snap_olh_commit_ts);
        const bool cur_live = olh_found && cur_olh.exists && !cur_olh.delete_marker;

        if (params.if_nomatch != nullptr) {
          if (std::strcmp(params.if_nomatch, "*") == 0) {
            if (cur_live) {
              precond_failed = true;
              return -ERR_PRECONDITION_FAILED;
            }
          } else if (cur_live) {
            const std::string if_nm = rgw_string_unquote(params.if_nomatch);
            if (!cur_olh.etag.empty() && if_nm == cur_olh.etag) {
              precond_failed = true;
              return -ERR_PRECONDITION_FAILED;
            }
            if (params.cond_expected_exists && !cur_olh.current_instance.empty() &&
                cur_olh.current_instance != params.cond_expected_instance) {
              precond_failed = true;
              return -ERR_PRECONDITION_FAILED;
            }
          }
        }

        if (params.if_match != nullptr) {
          if (olh_found && cur_olh.delete_marker) {
            precond_failed = true;
            return -ERR_PRECONDITION_FAILED;
          }
          if (olh_changed && !cur_live) {
            precond_failed = true;
            return -ERR_PRECONDITION_FAILED;
          }
          if (cur_live) {
            if (params.cond_expected_exists && !cur_olh.current_instance.empty() &&
                cur_olh.current_instance != params.cond_expected_instance) {
              precond_failed = true;
              return -ERR_PRECONDITION_FAILED;
            }
            if (std::strcmp(params.if_match, "*") != 0 && !cur_olh.etag.empty()) {
              const std::string if_m = rgw_string_unquote(params.if_match);
              if (if_m != cur_olh.etag) {
                precond_failed = true;
                return -ERR_PRECONDITION_FAILED;
              }
            }
          }
        }

        const uint64_t now_ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                ceph::real_clock::now().time_since_epoch()).count());
        const uint64_t prev_olh_epoch = olh_found ? cur_olh.olh_epoch : 0;
        const uint64_t next_epoch =
            (params.requested_olh_epoch && *params.requested_olh_epoch > 0)
                ? *params.requested_olh_epoch
                : std::max(now_ns, prev_olh_epoch + 1);
        chosen_olh_epoch = next_epoch;

        ObjCoordState txn_rec = params.rec;
        txn_rec.olh_epoch = next_epoch;

        const uint8_t target_flags =
            (olh_found && params.requested_olh_epoch &&
             *params.requested_olh_epoch > 0 &&
             *params.requested_olh_epoch < prev_olh_epoch)
                ? TARGET_OBJ
                : TARGET_BOTH;
        return stage_coord_writes(
            txn, pool_, params.bucket_id, params.key, params.subkey,
            txn_rec, target_flags);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (precond_failed || r == -ERR_PRECONDITION_FAILED) {
    return -ERR_PRECONDITION_FAILED;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  out_chosen_olh_epoch = chosen_olh_epoch;
  return 0;
}

int ObjectLcOlhCoordinator::commit_monotonic_olh_put(
    const std::string& bucket_id,
    const std::string& key,
    const std::string& subkey,
    const ObjCoordState& rec,
    std::optional<uint64_t> requested_olh_epoch,
    uint64_t& out_chosen_olh_epoch) {
  if (!client_ || pool_.empty() || bucket_id.empty() || key.empty()) {
    return 0;
  }
  const std::string olh_oid = s3_olh_oid(bucket_id, key);
  uint64_t chosen_olh_epoch = out_chosen_olh_epoch;
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        ceph::bufferlist olh_val;
        bool olh_found = false;
        int tr = txn.get(pool_, olh_oid, "olh", olh_val, olh_found);
        if (tr < 0) {
          return tr;
        }
        ObjCoordState cur_olh;
        if (olh_found && olh_val.length() > 0) {
          try {
            auto it = olh_val.cbegin();
            decode(cur_olh, it);
          } catch (const ceph::buffer::error&) {
            return -EIO;
          }
        }
        const uint64_t now_ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                ceph::real_clock::now().time_since_epoch()).count());
        const uint64_t prev_olh_epoch = olh_found ? cur_olh.olh_epoch : 0;
        const uint64_t next_epoch =
            (requested_olh_epoch && *requested_olh_epoch > 0)
                ? *requested_olh_epoch
                : std::max(now_ns, prev_olh_epoch + 1);
        chosen_olh_epoch = next_epoch;

        ObjCoordState txn_rec = rec;
        txn_rec.olh_epoch = next_epoch;
        const uint8_t target_flags =
            (olh_found && requested_olh_epoch && *requested_olh_epoch > 0 &&
             *requested_olh_epoch < prev_olh_epoch)
                ? TARGET_OBJ
                : TARGET_BOTH;
        return stage_coord_writes(
            txn, pool_, bucket_id, key, subkey, txn_rec, target_flags);
      },
      kDefaultObjCoordRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  out_chosen_olh_epoch = chosen_olh_epoch;
  return 0;
}

int ObjectLcOlhCoordinator::objtx_register_write(const std::string& bucket_id,
                                                 const std::string& obj_key,
                                                 const std::string& tail_gen) {
  if (!client_ || pool_.empty() || bucket_id.empty() || tail_gen.empty()) {
    return 0;
  }
  const std::string tg_oid = s3_tailgen_oid(bucket_id, tail_gen);
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorTailGenRecord cur;
        bool found = false;
        int tr = read_tailgen_in_txn(txn, pool_, tg_oid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found && (cur.get_status() == TailGenStatus::COMMITTED_LIVE ||
                      cur.get_status() == TailGenStatus::RETIRED_GC)) {
          // Never downgrade an already committed/retired generation.
          return 0;
        }
        PercolatorTailGenRecord rec;
        rec.set_status(TailGenStatus::LIVE_WRITING);
        rec.owner_oid = obj_key;
        rec.head_tag.clear();
        return write_tailgen_in_txn(txn, pool_, tg_oid, rec);
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int ObjectLcOlhCoordinator::objtx_commit_head(const std::string& bucket_id,
                                              const std::string& obj_key,
                                              const std::string& head_tag,
                                              const std::string& tail_gen,
                                              bool quota_accounted,
                                              uint64_t commit_epoch) {
  if (!client_ || pool_.empty() || bucket_id.empty() || obj_key.empty()) {
    return 0;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  const std::string tg_oid = tail_gen.empty() ? std::string()
                                              : s3_tailgen_oid(bucket_id, tail_gen);
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorObjTxRecord prev;
        bool prev_found = false;
        int tr = read_objtx_in_txn(txn, pool_, tx_oid, prev, prev_found);
        if (tr < 0) {
          return tr;
        }

        const bool same_head =
            prev_found &&
            (!head_tag.empty() ? prev.head_tag == head_tag
                               : (!tail_gen.empty() && prev.tail_gen == tail_gen));

        PercolatorTailGenRecord cur_tg;
        bool cur_tg_found = false;
        if (!tg_oid.empty()) {
          tr = read_tailgen_in_txn(txn, pool_, tg_oid, cur_tg, cur_tg_found);
          if (tr < 0) {
            return tr;
          }
        }

        // Guard against a delayed/stale commit regressing a strictly newer
        // committed head or retiring the newer head's live tail generation.
        const bool already_superseded =
            !same_head &&
            ((cur_tg_found && cur_tg.get_status() == TailGenStatus::RETIRED_GC) ||
             (prev_found && prev.commit_epoch > 0 && commit_epoch > 0 &&
              commit_epoch < prev.commit_epoch));
        if (already_superseded) {
          if (!tg_oid.empty() &&
              (!cur_tg_found || cur_tg.get_status() != TailGenStatus::RETIRED_GC)) {
            PercolatorTailGenRecord retired;
            retired.set_status(TailGenStatus::RETIRED_GC);
            retired.owner_oid = obj_key;
            retired.head_tag = head_tag;
            tr = write_tailgen_in_txn(txn, pool_, tg_oid, retired);
            if (tr < 0) {
              return tr;
            }
          }
          if (!head_tag.empty()) {
            const std::string tkey = objtx_tag_key(head_tag);
            ceph::bufferlist existing_tag_bl;
            bool existing_tag_found = false;
            tr = txn.get(pool_, tx_oid, tkey, existing_tag_bl, existing_tag_found);
            if (tr < 0) {
              return tr;
            }
            if (!existing_tag_found || existing_tag_bl.to_str() != "BI_LINKED") {
              tr = txn.put_str(pool_, tx_oid, tkey, "HEAD_COMMITTED");
              if (tr < 0) {
                return tr;
              }
            }
          }
          return 0;
        }

        // If a displaced previous tail_gen exists (and we have a distinct new
        // tail_gen), atomically retire the displaced generation to RETIRED_GC.
        if (prev_found && !tail_gen.empty() &&
            !prev.tail_gen.empty() && prev.tail_gen != tail_gen) {
          const std::string prev_tg_oid = s3_tailgen_oid(bucket_id, prev.tail_gen);
          PercolatorTailGenRecord prev_tg;
          bool prev_tg_found = false;
          tr = read_tailgen_in_txn(txn, pool_, prev_tg_oid, prev_tg, prev_tg_found);
          if (tr < 0) {
            return tr;
          }
          if (!prev_tg_found || prev_tg.get_status() != TailGenStatus::RETIRED_GC) {
            PercolatorTailGenRecord retired;
            retired.set_status(TailGenStatus::RETIRED_GC);
            retired.owner_oid = prev_tg_found && !prev_tg.owner_oid.empty()
                                    ? prev_tg.owner_oid
                                    : obj_key;
            retired.head_tag = prev_tg_found && !prev_tg.head_tag.empty()
                                   ? prev_tg.head_tag
                                   : prev.head_tag;
            tr = write_tailgen_in_txn(txn, pool_, prev_tg_oid, retired);
            if (tr < 0) {
              return tr;
            }
          }
        }

        // Transition this write's tail_gen -> COMMITTED_LIVE.
        if (!tg_oid.empty()) {
          PercolatorTailGenRecord tg;
          tg.set_status(TailGenStatus::COMMITTED_LIVE);
          tg.owner_oid = obj_key;
          tg.head_tag = head_tag;
          tr = write_tailgen_in_txn(txn, pool_, tg_oid, tg);
          if (tr < 0) {
            return tr;
          }
        }

        PercolatorObjTxRecord next;
        next.head_tag = !head_tag.empty() ? head_tag : (prev_found ? prev.head_tag : std::string());
        next.tail_gen = !tail_gen.empty() ? tail_gen : (prev_found ? prev.tail_gen : std::string());
        if (same_head && prev.get_state() == ObjTxState::BI_LINKED) {
          next.set_state(ObjTxState::BI_LINKED);
        } else {
          next.set_state(ObjTxState::HEAD_COMMITTED);
        }
        next.quota_accounted = same_head ? (prev.quota_accounted || quota_accounted)
                                         : quota_accounted;
        next.commit_epoch = (commit_epoch != 0)
                                ? commit_epoch
                                : (same_head ? prev.commit_epoch : 0);
        return write_objtx_in_txn(txn, pool_, tx_oid, next);
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int ObjectLcOlhCoordinator::objtx_mark_bi_linked(const std::string& bucket_id,
                                                 const std::string& obj_key,
                                                 const std::string& head_tag) {
  if (!client_ || pool_.empty() || bucket_id.empty() || obj_key.empty()) {
    return 0;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        PercolatorObjTxRecord cur;
        bool found = false;
        int tr = read_objtx_in_txn(txn, pool_, tx_oid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found && (head_tag.empty() || cur.head_tag == head_tag)) {
          if (cur.get_state() == ObjTxState::HEAD_COMMITTED) {
            cur.set_state(ObjTxState::BI_LINKED);
            return write_objtx_in_txn(txn, pool_, tx_oid, cur);
          }
          return 0;
        }
        // If a newer head already replaced cur, still advance this head_tag's
        // per-tag state key if it was recorded as HEAD_COMMITTED.
        if (!head_tag.empty()) {
          ceph::bufferlist tag_bl;
          bool tag_found = false;
          const std::string tkey = objtx_tag_key(head_tag);
          tr = txn.get(pool_, tx_oid, tkey, tag_bl, tag_found);
          if (tr < 0) {
            return tr;
          }
          if (tag_found && tag_bl.to_str() == "HEAD_COMMITTED") {
            return txn.put_str(pool_, tx_oid, tkey, "BI_LINKED");
          }
        }
        return 0;
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int ObjectLcOlhCoordinator::objtx_should_reap_tails(const std::string& bucket_id,
                                                    const std::string& tail_gen,
                                                    bool& can_reap_out,
                                                    bool& quota_accounted_out) {
  can_reap_out = false;
  quota_accounted_out = false;
  if (!client_ || pool_.empty() || bucket_id.empty() || tail_gen.empty()) {
    can_reap_out = true;
    return 0;
  }
  const std::string tg_oid = s3_tailgen_oid(bucket_id, tail_gen);

  bool decided_can_reap = false;
  bool decided_quota = false;
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        decided_can_reap = false;
        decided_quota = false;

        PercolatorTailGenRecord tg;
        bool found = false;
        int tr = read_tailgen_in_txn(txn, pool_, tg_oid, tg, found);
        if (tr < 0) {
          return tr;
        }
        if (!found) {
          decided_can_reap = true;
          decided_quota = false;
          return 0;
        }

        const TailGenStatus st = tg.get_status();
        if (st == TailGenStatus::COMMITTED_LIVE || st == TailGenStatus::RETIRED_GC) {
          decided_can_reap = false;
          if (!tg.owner_oid.empty()) {
            PercolatorObjTxRecord txrec;
            bool txfound = false;
            int txr = read_objtx_in_txn(
                txn, pool_, s3_objtx_oid(bucket_id, tg.owner_oid), txrec, txfound);
            if (txr == 0 && txfound && txrec.tail_gen == tail_gen) {
              decided_quota = txrec.quota_accounted;
            }
          }
          return 0;
        }

        if (st == TailGenStatus::ABORTED_REAP) {
          decided_can_reap = true;
          decided_quota = false;
          return 0;
        }

        // LIVE_WRITING: double-check perc.s3.objtx did not commit this tail_gen,
        // then atomically flip LIVE_WRITING -> ABORTED_REAP.
        if (!tg.owner_oid.empty()) {
          PercolatorObjTxRecord txrec;
          bool txfound = false;
          int txr = read_objtx_in_txn(
              txn, pool_, s3_objtx_oid(bucket_id, tg.owner_oid), txrec, txfound);
          if (txr < 0) {
            return txr;
          }
          if (txfound && txrec.tail_gen == tail_gen &&
              (txrec.get_state() == ObjTxState::HEAD_COMMITTED ||
               txrec.get_state() == ObjTxState::BI_LINKED)) {
            decided_can_reap = false;
            decided_quota = txrec.quota_accounted;
            return 0;
          }
        }

        PercolatorTailGenRecord aborted = tg;
        aborted.set_status(TailGenStatus::ABORTED_REAP);
        tr = write_tailgen_in_txn(txn, pool_, tg_oid, aborted);
        if (tr < 0) {
          return tr;
        }
        decided_can_reap = true;
        decided_quota = false;
        return 0;
      },
      kDefaultObjTxRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (r < 0 || stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    // Fail-safe: never reap tails when Percolator status is uncertain.
    can_reap_out = false;
    return r < 0 ? map_backend_error(r) : -EIO;
  }
  can_reap_out = decided_can_reap;
  quota_accounted_out = decided_quota;
  return 0;
}

bool ObjectLcOlhCoordinator::objtx_is_head_committed(const std::string& bucket_id,
                                                     const std::string& obj_key,
                                                     const std::string& head_tag) {
  if (!client_ || pool_.empty() || bucket_id.empty() || obj_key.empty()) {
    return false;
  }
  const std::string tx_oid = s3_objtx_oid(bucket_id, obj_key);
  for (int attempt = 0; attempt < kReadOnlyOracleRetries; ++attempt) {
    std::unique_ptr<rados::percolator::Txn> txn;
    int r = client_->begin_read_only(txn);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return false;
    }

    PercolatorObjTxRecord rec;
    bool found = false;
    r = read_objtx_in_txn(*txn, pool_, tx_oid, rec, found);
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
      continue;
    }
    if (r < 0) {
      return false;
    }
    if (found && (head_tag.empty() || rec.head_tag == head_tag)) {
      const ObjTxState st = rec.get_state();
      if (st == ObjTxState::HEAD_COMMITTED || st == ObjTxState::BI_LINKED) {
        return true;
      }
    }

    if (!head_tag.empty()) {
      ceph::bufferlist tag_bl;
      bool tag_found = false;
      r = txn->get(pool_, tx_oid, objtx_tag_key(head_tag), tag_bl, tag_found);
      if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2 + (attempt % 5) * 2));
        continue;
      }
      if (r < 0) {
        return false;
      }
      if (tag_found) {
        const std::string s = tag_bl.to_str();
        if (s == "HEAD_COMMITTED" || s == "BI_LINKED") {
          return true;
        }
      }
    }
    return false;
  }
  return false;
}

} // namespace rgw::percolator
