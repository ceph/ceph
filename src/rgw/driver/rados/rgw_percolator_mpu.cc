// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "rgw_percolator_mpu.h"

#include <errno.h>
#include <utility>

#include "common/ceph_crypto.h"
#include "rgw_hex.h"

namespace rgw::percolator {

namespace {

constexpr size_t kMaxPlainOidLen = 512;
constexpr int kDefaultTxnRetries = 20;

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so S3 clients receive HTTP 503 rather than a
// misleading 404 NoSuchKey/NoSuchUpload, and backend -ENOENT can never collide
// with state-machine rejections.
int map_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

enum class TxnReject {
  None = 0,
  Aborted,
  Completed,
  Completing,
};

std::string sha256_hex_str(std::string_view input) {
  unsigned char digest[CEPH_CRYPTO_SHA256_DIGESTSIZE];
  ceph::crypto::SHA256 hash;
  hash.Update(reinterpret_cast<const unsigned char*>(input.data()), input.size());
  hash.Final(digest);
  std::string out;
  out.reserve(CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  buf_to_hex(digest, std::back_inserter(out));
  return out;
}

bool needs_hash(const std::string& candidate) {
  return candidate.size() > kMaxPlainOidLen ||
         candidate.find('\0') != std::string::npos;
}

std::string effective_subkey(const std::string& version_id) {
  return (version_id.empty() || version_id == "null") ? "null" : version_id;
}

int read_mpu_state_in_txn(rados::percolator::Txn& txn,
                          const std::string& pool,
                          const std::string& moid,
                          MpuStateRecord& out_rec,
                          bool& out_found) {
  out_rec = MpuStateRecord{};
  out_found = false;

  ceph::bufferlist meta_bl;
  bool meta_found = false;
  int r = txn.get(pool, moid, "meta", meta_bl, meta_found);
  if (r < 0) {
    return r;
  }
  if (meta_found) {
    try {
      auto it = meta_bl.cbegin();
      decode(out_rec, it);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    out_found = true;
    return 0;
  }

  // Fallback for plain string "state" key if "meta" was absent.
  ceph::bufferlist st_bl;
  bool st_found = false;
  r = txn.get(pool, moid, "state", st_bl, st_found);
  if (r < 0) {
    return r;
  }
  if (st_found) {
    const std::string st = st_bl.to_str();
    out_rec.set_state(mpu_state_from_str(st));
    out_found = true;
  }
  return 0;
}

int write_mpu_state_in_txn(
    rados::percolator::Txn& txn,
    const std::string& pool,
    const std::string& moid,
    const MpuStateRecord& rec,
    rados::percolator::AssertMode state_assert = rados::percolator::AssertMode::NONE) {
  ceph::bufferlist meta_bl;
  encode(rec, meta_bl);
  int r = txn.put_str(pool, moid, "state", mpu_state_to_str(rec.get_state()),
                      state_assert);
  if (r < 0) {
    return r;
  }
  return txn.put(pool, moid, "meta", std::move(meta_bl));
}

} // anonymous namespace

std::string mpu_state_to_str(MpuState s) {
  switch (s) {
    case MpuState::OPEN:       return "OPEN";
    case MpuState::COMPLETING: return "COMPLETING";
    case MpuState::COMPLETED:  return "COMPLETED";
    case MpuState::ABORTED:    return "ABORTED";
    case MpuState::UNKNOWN:
    default:                   return "UNKNOWN";
  }
}

MpuState mpu_state_from_str(std::string_view s) {
  if (s == "OPEN") return MpuState::OPEN;
  if (s == "COMPLETING") return MpuState::COMPLETING;
  if (s == "COMPLETED") return MpuState::COMPLETED;
  if (s == "ABORTED") return MpuState::ABORTED;
  return MpuState::UNKNOWN;
}

std::string s3_mpu_oid(const std::string& bucket_id,
                       const std::string& upload_id) {
  std::string plain = "perc.s3.mpu." + bucket_id + "." + upload_id;
  if (!needs_hash(plain)) {
    return plain;
  }
  return "perc.s3.mpu." + bucket_id + ".h:" + sha256_hex_str(upload_id);
}

std::string s3_obj_oid(const std::string& bucket_id,
                       const std::string& oid) {
  std::string plain = "perc.s3.obj." + bucket_id + "." + oid;
  if (!needs_hash(plain)) {
    return plain;
  }
  return "perc.s3.obj." + bucket_id + ".h:" + sha256_hex_str(oid);
}

void MpuStateRecord::populate_selected_prefixes(
    const rgw::sal::MultipartUpload::prefix_map_t& prefixes,
    const std::string& default_prefix) {
  default_part_prefix = default_prefix;
  part_nums.clear();
  override_part_prefixes.clear();
  part_nums.reserve(prefixes.size());

  for (const auto& [part_num, pfx_set] : prefixes) {
    part_nums.push_back(part_num);
    if (pfx_set.empty()) {
      continue;
    }
    // Each selected part has one active manifest prefix (additional entries in
    // processed_prefixes come from cleanup_part_history, which is deferred while
    // Percolator guard is active).
    const std::string& selected = *pfx_set.begin();
    if (selected != default_part_prefix) {
      override_part_prefixes.emplace(part_num, selected);
    }
  }
}

void MpuStateRecord::extract_selected_prefixes(
    rgw::sal::MultipartUpload::prefix_map_t& out_prefixes) const {
  out_prefixes.clear();
  for (uint32_t part_num : part_nums) {
    auto& set = out_prefixes[part_num];
    auto oit = override_part_prefixes.find(part_num);
    if (oit != override_part_prefixes.end()) {
      set.insert(oit->second);
    } else if (!default_part_prefix.empty()) {
      set.insert(default_part_prefix);
    }
  }
}

MpuCoordinator::MpuCoordinator(librados::Rados* rados,
                               std::string pool,
                               rados::percolator::ClientConfig cfg)
    : pool_(std::move(pool)),
      cfg_(std::move(cfg)),
      client_(std::make_unique<rados::percolator::Client>(rados, cfg_)) {}

int MpuCoordinator::get_state(const std::string& bucket_id,
                              const std::string& upload_id,
                              MpuStateRecord& out_rec,
                              bool& out_found) {
  out_rec = MpuStateRecord{};
  out_found = false;
  if (!client_ || pool_.empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  std::unique_ptr<rados::percolator::Txn> txn;
  int r = client_->begin_read_only(txn);
  if (r < 0) {
    return map_backend_error(r);
  }
  r = read_mpu_state_in_txn(
      *txn, pool_, s3_mpu_oid(bucket_id, upload_id), out_rec, out_found);
  return (r < 0) ? map_backend_error(r) : 0;
}

int MpuCoordinator::get_obj_marker(const std::string& bucket_id,
                                   const std::string& oid,
                                   const std::string& version_id,
                                   S3ObjMarkerRecord& out_rec,
                                   bool& out_found) {
  out_rec = S3ObjMarkerRecord{};
  out_found = false;
  if (!client_ || pool_.empty() || bucket_id.empty() || oid.empty()) {
    return -EINVAL;
  }
  ceph::bufferlist bl;
  bool found = false;
  int r = client_->snapshot_get(
      pool_, s3_obj_oid(bucket_id, oid), effective_subkey(version_id), bl, found);
  if (r < 0) {
    return map_backend_error(r);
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

int MpuCoordinator::init(const std::string& bucket_id,
                         const std::string& upload_id,
                         const std::string& oid) {
  if (!client_ || pool_.empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  bool exists_conflict = false;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        exists_conflict = false;
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found) {
          if (cur.get_state() == MpuState::OPEN && cur.oid == oid) {
            return 0;
          }
          exists_conflict = true;
          return -EEXIST;
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::OPEN);
        rec.bucket_id = bucket_id;
        rec.upload_id = upload_id;
        rec.oid = oid;
        rec.created_ts = txn.start_ts();
        return write_mpu_state_in_txn(
            txn, pool_, moid, rec, rados::percolator::AssertMode::NOT_EXISTS);
      },
      kDefaultTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (exists_conflict || r == -EEXIST) {
    return -EEXIST;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int MpuCoordinator::abort_unused(const std::string& bucket_id,
                                 const std::string& upload_id) {
  if (!client_ || pool_.empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (!found || cur.get_state() != MpuState::OPEN) {
          return 0;
        }
        MpuStateRecord rec = cur;
        rec.set_state(MpuState::ABORTED);
        rec.completed_ts = txn.start_ts();
        return write_mpu_state_in_txn(txn, pool_, moid, rec);
      },
      kDefaultTxnRetries);
  return (r < 0) ? map_backend_error(r) : 0;
}

int MpuCoordinator::begin_complete(const MpuStateRecord& intent,
                                   MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (!client_ || pool_.empty() || intent.bucket_id.empty() ||
      intent.upload_id.empty() || intent.tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(intent.bucket_id, intent.upload_id);
  rados::percolator::TxnStats stats;
  TxnReject reject = TxnReject::None;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        reject = TxnReject::None;
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found) {
          if (cur.get_state() == MpuState::ABORTED) {
            reject = TxnReject::Aborted;
            out_existing = std::move(cur);
            return -ERR_NO_SUCH_UPLOAD;
          }
          if (cur.get_state() == MpuState::COMPLETED) {
            reject = TxnReject::Completed;
            out_existing = std::move(cur);
            return -EALREADY;
          }
          if (cur.get_state() == MpuState::COMPLETING) {
            reject = TxnReject::Completing;
            out_existing = std::move(cur);
            return -EBUSY;
          }
        }
        MpuStateRecord rec = intent;
        rec.set_state(MpuState::COMPLETING);
        rec.created_ts = (found && cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completing_ts = txn.start_ts();
        rec.completed_ts = 0;
        rec.head_canceled = false;
        return write_mpu_state_in_txn(txn, pool_, moid, rec);
      },
      kDefaultTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (reject == TxnReject::Aborted) {
    return -ERR_NO_SUCH_UPLOAD;
  }
  if (reject == TxnReject::Completed) {
    return -EALREADY;
  }
  if (reject == TxnReject::Completing) {
    return -EBUSY;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int MpuCoordinator::revert_completing(const std::string& bucket_id,
                                      const std::string& upload_id,
                                      const std::string& tag) {
  if (!client_ || pool_.empty() || bucket_id.empty() ||
      upload_id.empty() || tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (!found || cur.get_state() != MpuState::COMPLETING || cur.tag != tag) {
          return 0;
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::OPEN);
        rec.bucket_id = cur.bucket_id;
        rec.upload_id = cur.upload_id;
        rec.oid = cur.oid;
        rec.created_ts = cur.created_ts;
        return write_mpu_state_in_txn(txn, pool_, moid, rec);
      },
      kDefaultTxnRetries,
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

int MpuCoordinator::transition_complete(const MpuStateRecord& completed_rec,
                                        bool write_obj_marker,
                                        MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (!client_ || pool_.empty() || completed_rec.bucket_id.empty() ||
      completed_rec.upload_id.empty() || completed_rec.tag.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(completed_rec.bucket_id, completed_rec.upload_id);
  const std::string ooid = s3_obj_oid(completed_rec.bucket_id, completed_rec.oid);
  const std::string subkey = effective_subkey(completed_rec.version_id);

  rados::percolator::TxnStats stats;
  TxnReject reject = TxnReject::None;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        reject = TxnReject::None;
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found) {
          if (cur.get_state() == MpuState::ABORTED) {
            reject = TxnReject::Aborted;
            out_existing = std::move(cur);
            return -ERR_NO_SUCH_UPLOAD;
          }
          if (cur.get_state() == MpuState::COMPLETED) {
            reject = TxnReject::Completed;
            out_existing = std::move(cur);
            return -EALREADY;
          }
          if (cur.get_state() == MpuState::COMPLETING &&
              !cur.tag.empty() && cur.tag != completed_rec.tag) {
            reject = TxnReject::Completing;
            out_existing = std::move(cur);
            return -EBUSY;
          }
        }

        MpuStateRecord rec = completed_rec;
        rec.set_state(MpuState::COMPLETED);
        rec.created_ts = (found && cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completing_ts = (found && cur.completing_ts > 0) ? cur.completing_ts : txn.start_ts();
        rec.completed_ts = txn.start_ts();

        int wr = write_mpu_state_in_txn(txn, pool_, moid, rec);
        if (wr < 0) {
          return wr;
        }

        if (write_obj_marker && !completed_rec.oid.empty()) {
          S3ObjMarkerRecord orec;
          orec.exists = true;
          orec.upload_id = rec.upload_id;
          orec.tag = rec.tag;
          orec.version_id = rec.version_id;
          orec.etag = rec.etag;
          orec.size = rec.size;
          orec.completed_ts = rec.completed_ts;

          ceph::bufferlist obl;
          encode(orec, obl);
          wr = txn.put(pool_, ooid, subkey, std::move(obl));
          if (wr < 0) {
            return wr;
          }
        }
        return 0;
      },
      kDefaultTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (reject == TxnReject::Aborted) {
    return -ERR_NO_SUCH_UPLOAD;
  }
  if (reject == TxnReject::Completed) {
    return -EALREADY;
  }
  if (reject == TxnReject::Completing) {
    return -EBUSY;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

int MpuCoordinator::transition_abort(const std::string& bucket_id,
                                     const std::string& upload_id,
                                     const std::string& oid,
                                     MpuStateRecord& out_existing) {
  out_existing = MpuStateRecord{};
  if (!client_ || pool_.empty() || bucket_id.empty() || upload_id.empty()) {
    return -EINVAL;
  }
  const std::string moid = s3_mpu_oid(bucket_id, upload_id);
  rados::percolator::TxnStats stats;
  TxnReject reject = TxnReject::None;
  int r = client_->run(
      [&](rados::percolator::Txn& txn) -> int {
        reject = TxnReject::None;
        out_existing = MpuStateRecord{};
        MpuStateRecord cur;
        bool found = false;
        int tr = read_mpu_state_in_txn(txn, pool_, moid, cur, found);
        if (tr < 0) {
          return tr;
        }
        if (found) {
          if (cur.get_state() == MpuState::COMPLETED) {
            reject = TxnReject::Completed;
            out_existing = std::move(cur);
            return -EALREADY;
          }
          if (cur.get_state() == MpuState::ABORTED) {
            reject = TxnReject::Aborted;
            out_existing = std::move(cur);
            return -ERR_NO_SUCH_UPLOAD;
          }
          if (cur.get_state() == MpuState::COMPLETING) {
            reject = TxnReject::Completing;
            out_existing = std::move(cur);
            return -EBUSY;
          }
        }
        MpuStateRecord rec;
        rec.set_state(MpuState::ABORTED);
        rec.bucket_id = bucket_id;
        rec.upload_id = upload_id;
        rec.oid = (found && !cur.oid.empty()) ? cur.oid : oid;
        rec.created_ts = (found && cur.created_ts > 0) ? cur.created_ts : txn.start_ts();
        rec.completed_ts = txn.start_ts();
        return write_mpu_state_in_txn(txn, pool_, moid, rec);
      },
      kDefaultTxnRetries,
      rados::percolator::TxnOptions{},
      &stats);
  if (reject == TxnReject::Completed) {
    return -EALREADY;
  }
  if (reject == TxnReject::Aborted) {
    return -ERR_NO_SUCH_UPLOAD;
  }
  if (reject == TxnReject::Completing) {
    return -EBUSY;
  }
  if (r < 0) {
    return map_backend_error(r);
  }
  if (stats.outcome != rados::percolator::TxnOutcome::COMMITTED) {
    return -EIO;
  }
  return 0;
}

} // namespace rgw::percolator
