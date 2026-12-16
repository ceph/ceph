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

// Self-contained Percolator bucket lifecycle, configuration, reshard cutover,
// monotonic generation allocation, and logging source registry coordinator.
// Runtime-gated via the `rgw_percolator_bucket_reshard` configuration option,
// backed by public `librados-percolator` (`cls_percolator`) and `librados-tso`
// (`ceph-tso` / `TSOMonitor`).

#ifndef CEPH_RGW_PERCOLATOR_BUCKET_H
#define CEPH_RGW_PERCOLATOR_BUCKET_H

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <errno.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/ceph_context.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/rados/librados.hpp"
#include "rados/librados_percolator.hpp"
#include "rados/librados_tso.hpp"
#include "rgw_common.h"

namespace rgw::percolator {

// ---- Feature Gating, Configuration & Client Lifecycle ----

inline bool bucket_reshard_enabled(const CephContext* cct) {
  return cct && cct->_conf.get_val<bool>("rgw_percolator_bucket_reshard");
}

inline bool bucket_reshard_enabled(const DoutPrefixProvider* dpp) {
  return dpp && bucket_reshard_enabled(dpp->get_cct());
}

inline rados::percolator::ClientConfig make_bucket_client_config(
    const CephContext* cct) {
  rados::percolator::ClientConfig cfg;
  if (!cct) {
    return cfg;
  }
  cfg.tso_domain = cct->_conf.get_val<std::string>("rgw_percolator_tso_domain");
  if (cfg.tso_domain.empty()) {
    cfg.tso_domain = "default";
  }
  const std::string transport =
      cct->_conf.get_val<std::string>("rgw_percolator_tso_transport");
  cfg.tso_transport = (transport == "tcp")
      ? rados::tso::Transport::TCP
      : rados::tso::Transport::UDP;
  cfg.default_ttl_ms =
      cct->_conf.get_val<uint64_t>("rgw_percolator_lock_ttl_ms");
  cfg.tso_failover_timeout_ms =
      cct->_conf.get_val<uint64_t>("rgw_percolator_tso_failover_timeout_ms");
  return cfg;
}

inline std::string resolve_bucket_pool(const CephContext* cct,
                                       const std::string& default_pool) {
  if (cct) {
    std::string pool = cct->_conf.get_val<std::string>("rgw_percolator_pool");
    if (!pool.empty()) {
      return pool;
    }
  }
  return default_pool;
}

inline bool bucket_client_config_matches(
    const rados::percolator::ClientConfig& a,
    const rados::percolator::ClientConfig& b) {
  return a.tso_domain == b.tso_domain &&
         a.tso_transport == b.tso_transport &&
         a.default_ttl_ms == b.default_ttl_ms &&
         a.tso_failover_timeout_ms == b.tso_failover_timeout_ms;
}

// Translate backend/TSO/pool unavailability errnos (especially -ENOENT when the
// TSO domain is not registered in MON or the Percolator pool does not exist)
// into -ERR_SERVICE_UNAVAILABLE so callers fail closed with HTTP 503 rather
// than colliding with logical -ENOENT (404 NoSuchBucket).
inline int map_bucket_backend_error(int r) {
  switch (r) {
    case -ENOENT:
    case -ETIMEDOUT:
    case -EAGAIN:
    case -ECANCELED:
    case -ESTALE:
    case -ECONNREFUSED:
    case -EHOSTUNREACH:
    case -ENETUNREACH:
    case -ESHUTDOWN:
    case -EBUSY:
      return -ERR_SERVICE_UNAVAILABLE;
    default:
      return r;
  }
}

struct BucketClientState {
  std::mutex mu;
  librados::Rados* rados = nullptr;
  std::string default_pool;
  std::string pool;
  rados::percolator::ClientConfig cfg;
  std::shared_ptr<rados::percolator::Client> client;
};

inline BucketClientState& bucket_client_state() {
  static auto* st = new BucketClientState();
  return *st;
}

// Register RGWRados's librados handle and default coordination pool
// (control_pool, falling back to domain_root). Does not allocate a Percolator
// Client until bucket_reshard_enabled(cct) is true.
inline void register_bucket_rados(librados::Rados* rados,
                                  const std::string& default_pool) {
  if (!rados) {
    return;
  }
  std::shared_ptr<rados::percolator::Client> old_client;
  {
    auto& st = bucket_client_state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (st.rados != rados) {
      old_client = std::move(st.client);
      st.pool.clear();
    }
    st.rados = rados;
    if (!default_pool.empty()) {
      st.default_pool = default_pool;
    }
  }
  old_client.reset();
}

// Cleanly tear down the shared Percolator Client when RGWRados finalizes or is
// destroyed so no static Client ever outlives RGWRados::rados.
inline void shutdown_bucket_client(librados::Rados* rados = nullptr) {
  std::shared_ptr<rados::percolator::Client> old_client;
  {
    auto& st = bucket_client_state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (!rados || st.rados == rados) {
      old_client = std::move(st.client);
      st.rados = nullptr;
      st.default_pool.clear();
      st.pool.clear();
    }
  }
  old_client.reset();
}

// Retrieve or lazily construct the Percolator Client for `cct`.
// Returns 0 with `out_client == nullptr` when `rgw_percolator_bucket_reshard`
// is disabled. When enabled, fails closed with -ERR_SERVICE_UNAVAILABLE if no
// rados handle or pool is available or the coordination pool cannot be opened.
inline int ensure_bucket_client(
    const CephContext* cct,
    librados::Rados* rados,
    const std::string& default_pool,
    std::shared_ptr<rados::percolator::Client>& out_client,
    std::string& out_pool) {
  out_client.reset();
  out_pool.clear();
  if (!cct || !bucket_reshard_enabled(cct)) {
    return 0;
  }

  const auto cfg = make_bucket_client_config(cct);
  librados::Rados* eff_rados = rados;
  std::string eff_def_pool = default_pool;

  {
    auto& st = bucket_client_state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (!eff_rados) {
      eff_rados = st.rados;
    }
    if (eff_def_pool.empty()) {
      eff_def_pool = st.default_pool;
    }
    const std::string target_pool = resolve_bucket_pool(cct, eff_def_pool);
    if (eff_rados && !target_pool.empty() &&
        st.client &&
        st.rados == eff_rados &&
        st.pool == target_pool &&
        bucket_client_config_matches(st.cfg, cfg)) {
      out_client = st.client;
      out_pool = st.pool;
      return 0;
    }
  }

  const std::string target_pool = resolve_bucket_pool(cct, eff_def_pool);
  if (!eff_rados || target_pool.empty()) {
    return -ERR_SERVICE_UNAVAILABLE;
  }

  librados::IoCtx ioctx;
  int r = eff_rados->ioctx_create(target_pool.c_str(), ioctx);
  if (r < 0) {
    return -ERR_SERVICE_UNAVAILABLE;
  }

  std::shared_ptr<rados::percolator::Client> old_client;
  {
    auto& st = bucket_client_state();
    std::lock_guard<std::mutex> lk(st.mu);
    if (!rados && st.rados != eff_rados) {
      // RGWRados shut down or was replaced while ioctx_create() ran.
      return -ERR_SERVICE_UNAVAILABLE;
    }
    if (!st.client ||
        st.rados != eff_rados ||
        st.pool != target_pool ||
        !bucket_client_config_matches(st.cfg, cfg)) {
      old_client = std::move(st.client);
      st.rados = eff_rados;
      if (!eff_def_pool.empty()) {
        st.default_pool = eff_def_pool;
      }
      st.pool = target_pool;
      st.cfg = cfg;
      st.client = std::make_shared<rados::percolator::Client>(eff_rados, cfg);
    }
    out_client = st.client;
    out_pool = st.pool;
  }
  old_client.reset();
  return 0;
}

inline int get_bucket_client(
    const CephContext* cct,
    std::shared_ptr<rados::percolator::Client>& out_client,
    std::string& out_pool,
    const std::string& default_pool = {}) {
  return ensure_bucket_client(cct, nullptr, default_pool, out_client, out_pool);
}

// ---- Key & Object Naming Helpers ----

inline std::string bucket_ep_oid(std::string_view tenant, std::string_view name) {
  std::string oid;
  oid.reserve(16 + tenant.size() + name.size());
  oid.append("perc.bucket.ep.");
  oid.append(tenant);
  oid.push_back('.');
  oid.append(name);
  return oid;
}

inline std::string bucket_ep_oid(const rgw_bucket& b) {
  return bucket_ep_oid(b.tenant, b.name);
}

inline std::string bucket_inst_oid(std::string_view bucket_id) {
  std::string oid;
  oid.reserve(18 + bucket_id.size());
  oid.append("perc.bucket.inst.");
  oid.append(bucket_id);
  return oid;
}

inline std::string acct_buckets_oid(std::string_view owner_str) {
  std::string oid;
  oid.reserve(18 + owner_str.size());
  oid.append("perc.acct.buckets.");
  oid.append(owner_str);
  return oid;
}

inline std::string acct_buckets_oid(const rgw_owner& owner) {
  return acct_buckets_oid(::to_string(owner));
}

inline std::string bucket_reshard_oid(std::string_view bucket_id) {
  std::string oid;
  oid.reserve(20 + bucket_id.size());
  oid.append("perc.bucket.reshard.");
  oid.append(bucket_id);
  return oid;
}

inline std::string bucket_logsources_oid(std::string_view log_bucket_id) {
  std::string oid;
  oid.reserve(24 + log_bucket_id.size());
  oid.append("perc.bucket.logsources.");
  oid.append(log_bucket_id);
  return oid;
}

inline std::string bucket_logsource_key(std::string_view source_bucket_key) {
  std::string k;
  k.reserve(4 + source_bucket_key.size());
  k.append("src:");
  k.append(source_bucket_key);
  return k;
}

inline std::string bucket_list_key(std::string_view tenant, std::string_view name) {
  std::string k;
  k.reserve(3 + tenant.size() + name.size());
  k.append("b:");
  if (!tenant.empty()) {
    k.append(tenant);
    k.push_back('/');
  }
  k.append(name);
  return k;
}

inline std::string bucket_list_key(const rgw_bucket& b) {
  return bucket_list_key(b.tenant, b.name);
}

inline void parse_entrypoint_meta_key(std::string_view meta_key,
                                      std::string& tenant_out,
                                      std::string& name_out) {
  auto pos = meta_key.find('/');
  if (pos != std::string_view::npos) {
    tenant_out.assign(meta_key.substr(0, pos));
    name_out.assign(meta_key.substr(pos + 1));
  } else {
    tenant_out.clear();
    name_out.assign(meta_key);
  }
}

inline std::string parse_bi_meta_key_bucket_id(std::string_view meta_key) {
  auto pos = meta_key.rfind(':');
  if (pos == std::string_view::npos || pos + 1 >= meta_key.size()) {
    return {};
  }
  return std::string(meta_key.substr(pos + 1));
}

inline uint32_t safe_num_shards(const rgw::bucket_index_layout_generation& idx) {
  if (idx.layout.type != rgw::BucketIndexType::Normal) {
    return 0;
  }
  return rgw::num_shards(idx.layout.normal);
}

// ---- Encoded Percolator Metadata Records ----

struct PercolatorBucketEntryPointRecord {
  ceph::bufferlist ep_bl; // encoded RGWBucketEntryPoint
  std::map<std::string, ceph::bufferlist> attrs;
  ceph::real_time mtime;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(ep_bl, bl);
    encode(attrs, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(ep_bl, bl);
    decode(attrs, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorBucketEntryPointRecord)

struct PercolatorBucketInstanceRecord {
  ceph::bufferlist info_bl; // encoded RGWBucketInfo
  std::map<std::string, ceph::bufferlist> attrs;
  ceph::real_time mtime;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(info_bl, bl);
    encode(attrs, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(info_bl, bl);
    decode(attrs, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorBucketInstanceRecord)

struct PercolatorOwnerBucketEntry {
  rgw_bucket bucket;
  ceph::real_time creation_time;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    encode(creation_time, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    decode(creation_time, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorOwnerBucketEntry)

struct PercolatorReshardGenRecord {
  std::string bucket_id;
  uint64_t current_gen = 0;
  uint32_t current_num_shards = 0;
  uint8_t reshard_state = 0;
  uint64_t target_gen = 0;
  uint32_t target_num_shards = 0;
  ceph::real_time updated_at;
  uint64_t next_gen = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(bucket_id, bl);
    encode(current_gen, bl);
    encode(current_num_shards, bl);
    encode(reshard_state, bl);
    encode(target_gen, bl);
    encode(target_num_shards, bl);
    encode(updated_at, bl);
    encode(next_gen, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(bucket_id, bl);
    decode(current_gen, bl);
    decode(current_num_shards, bl);
    decode(reshard_state, bl);
    decode(target_gen, bl);
    decode(target_num_shards, bl);
    decode(updated_at, bl);
    if (struct_v >= 2) {
      decode(next_gen, bl);
    } else {
      next_gen = std::max(current_gen, target_gen) + 1;
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(PercolatorReshardGenRecord)

// ---- Encoding / Decoding Helpers ----

inline ceph::bufferlist encode_ep_record(
    const RGWBucketEntryPoint& ep,
    const std::map<std::string, ceph::bufferlist>* pattrs,
    ceph::real_time mtime) {
  PercolatorBucketEntryPointRecord rec;
  ep.encode(rec.ep_bl);
  if (pattrs) {
    rec.attrs = *pattrs;
  }
  rec.mtime = mtime;
  ceph::bufferlist out;
  rec.encode(out);
  return out;
}

inline int decode_ep_record(
    const ceph::bufferlist& raw,
    RGWBucketEntryPoint* ep_out,
    std::map<std::string, ceph::bufferlist>* attrs_out = nullptr,
    ceph::real_time* mtime_out = nullptr) {
  try {
    PercolatorBucketEntryPointRecord rec;
    auto it = raw.cbegin();
    rec.decode(it);
    if (ep_out) {
      auto eit = rec.ep_bl.cbegin();
      ep_out->decode(eit);
    }
    if (attrs_out) {
      *attrs_out = std::move(rec.attrs);
    }
    if (mtime_out) {
      *mtime_out = rec.mtime;
    }
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
}

inline ceph::bufferlist encode_inst_record(
    const RGWBucketInfo& info,
    const std::map<std::string, ceph::bufferlist>* pattrs,
    ceph::real_time mtime) {
  PercolatorBucketInstanceRecord rec;
  info.encode(rec.info_bl);
  if (pattrs) {
    rec.attrs = *pattrs;
  }
  rec.mtime = mtime;
  ceph::bufferlist out;
  rec.encode(out);
  return out;
}

inline int decode_inst_record(
    const ceph::bufferlist& raw,
    RGWBucketInfo* info_out,
    std::map<std::string, ceph::bufferlist>* attrs_out = nullptr,
    ceph::real_time* mtime_out = nullptr) {
  try {
    PercolatorBucketInstanceRecord rec;
    auto it = raw.cbegin();
    rec.decode(it);
    if (info_out) {
      auto iit = rec.info_bl.cbegin();
      info_out->decode(iit);
      // Clear RADOS objv_tracker read_version so legacy mirroring does not
      // fail with spurious tag-mismatch -ECANCELED after Percolator reads.
      info_out->objv_tracker.read_version.clear();
    }
    if (attrs_out) {
      *attrs_out = std::move(rec.attrs);
    }
    if (mtime_out) {
      *mtime_out = rec.mtime;
    }
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
}

inline ceph::bufferlist encode_owner_bucket_entry(const rgw_bucket& b,
                                                  ceph::real_time creation_time) {
  PercolatorOwnerBucketEntry ent;
  ent.bucket = b;
  ent.creation_time = creation_time;
  ceph::bufferlist out;
  ent.encode(out);
  return out;
}

inline int decode_owner_bucket_entry(const ceph::bufferlist& raw,
                                     PercolatorOwnerBucketEntry& ent_out) {
  try {
    auto it = raw.cbegin();
    ent_out.decode(it);
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
}

inline PercolatorReshardGenRecord make_reshard_gen_record(
    const RGWBucketInfo& info,
    uint64_t min_next_gen = 0) {
  PercolatorReshardGenRecord rec;
  rec.bucket_id = info.bucket.bucket_id;
  rec.current_gen = info.layout.current_index.gen;
  rec.current_num_shards = safe_num_shards(info.layout.current_index);
  rec.reshard_state = static_cast<uint8_t>(info.layout.resharding);
  if (info.layout.target_index) {
    rec.target_gen = info.layout.target_index->gen;
    rec.target_num_shards = safe_num_shards(*info.layout.target_index);
  }
  rec.updated_at = ceph::real_clock::now();
  rec.next_gen = std::max(
      min_next_gen,
      std::max(rec.current_gen, rec.target_gen) + 1);
  return rec;
}

inline ceph::bufferlist encode_reshard_gen_record(
    const RGWBucketInfo& info,
    uint64_t min_next_gen = 0) {
  auto rec = make_reshard_gen_record(info, min_next_gen);
  ceph::bufferlist out;
  rec.encode(out);
  return out;
}

inline int decode_reshard_gen_record(const ceph::bufferlist& raw,
                                     PercolatorReshardGenRecord& rec_out) {
  try {
    auto it = raw.cbegin();
    rec_out.decode(it);
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
}

// ---- Transaction Runner & Result / Errno Mapping ----

enum class ReadState {
  FOUND,    // Live committed Percolator value
  DELETED,  // Authoritative committed Percolator WRITE_DELETE tombstone (commit_ts > 0)
  ABSENT,   // Never committed in Percolator (commit_ts == 0) -> safe to fall back to legacy
};

struct PercolatorResult {
  int rc = 0;
  rados::percolator::TxnOutcome outcome = rados::percolator::TxnOutcome::ABORTED;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
  uint32_t retries = 0;
};

// Runs a read-write Percolator transaction with clean retry on WRITE_CONFLICT /
// retryable contention and explicit TxnOutcome handling.
// Convention for `fn(txn)`:
//   - returning 0: proceed to txn.commit()
//   - returning -EAGAIN or -ESTALE: retry on a fresh snapshot
//   - returning any other negative errno (-EEXIST, -ENOENT, -ERR_NO_SUCH_BUCKET,
//     -ECANCELED, -ENOSPC, -EACCES, -EINVAL, -EIO, -ERR_SERVICE_UNAVAILABLE):
//     abort immediately without retrying and propagate that errno.
template <typename Fn>
inline int bucket_run_txn(rados::percolator::Client& cli, Fn&& fn,
                          int max_retries = 24,
                          PercolatorResult* out_res = nullptr,
                          bool allow_assert_enoent = false) {
  int last_err = -ERR_SERVICE_UNAVAILABLE;
  for (int attempt = 0; attempt < max_retries; ++attempt) {
    std::unique_ptr<rados::percolator::Txn> txn;
    rados::percolator::TxnOptions opts;
    opts.use_async_commit = true;
    opts.allow_one_pc = true;
    int r = cli.begin(txn, opts);
    if (r < 0) {
      const int mapped = map_bucket_backend_error(r);
      if (out_res) {
        out_res->rc = mapped;
        out_res->outcome = rados::percolator::TxnOutcome::ABORTED;
        out_res->retries = static_cast<uint32_t>(attempt);
      }
      return mapped;
    }

    r = fn(*txn);
    if (r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 6) * 3));
      continue;
    }
    if (r < 0) {
      if (out_res) {
        out_res->rc = r;
        out_res->outcome = rados::percolator::TxnOutcome::ABORTED;
        out_res->start_ts = txn->start_ts();
        out_res->retries = static_cast<uint32_t>(attempt);
      }
      return r;
    }

    r = txn->commit();
    const auto& st = txn->stats();
    if (r == 0 || st.outcome == rados::percolator::TxnOutcome::COMMITTED) {
      if (out_res) {
        out_res->rc = 0;
        out_res->outcome = rados::percolator::TxnOutcome::COMMITTED;
        out_res->start_ts = st.start_ts;
        out_res->commit_ts = st.commit_ts;
        out_res->retries = static_cast<uint32_t>(attempt);
      }
      return 0;
    }
    if (st.outcome == rados::percolator::TxnOutcome::UNKNOWN) {
      const int mapped = (r < 0) ? map_bucket_backend_error(r) : -ERR_SERVICE_UNAVAILABLE;
      if (out_res) {
        out_res->rc = mapped;
        out_res->outcome = rados::percolator::TxnOutcome::UNKNOWN;
        out_res->start_ts = st.start_ts;
        out_res->retries = static_cast<uint32_t>(attempt);
      }
      return mapped;
    }
    // Definite ABORTED outcome: retry on WW-conflict / transient lock contention
    if (r == -ECANCELED || r == -EAGAIN || r == -ESTALE || r == -ETIMEDOUT) {
      last_err = r;
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 6) * 3));
      continue;
    }
    // Deterministic assertion failures (-EEXIST from AssertMode::NOT_EXISTS,
    // or -ENOENT from AssertMode::EXISTS when allowed); map any backend/TSO
    // unavailability errors to -ERR_SERVICE_UNAVAILABLE.
    int final_r = r;
    if (r == -EEXIST) {
      final_r = -EEXIST;
    } else if (r == -ENOENT && allow_assert_enoent) {
      final_r = -ENOENT;
    } else {
      final_r = map_bucket_backend_error(r);
    }
    if (out_res) {
      out_res->rc = final_r;
      out_res->outcome = rados::percolator::TxnOutcome::ABORTED;
      out_res->start_ts = st.start_ts;
      out_res->retries = static_cast<uint32_t>(attempt);
    }
    return final_r;
  }

  const int exhausted_rc = map_bucket_backend_error(last_err);
  if (out_res) {
    out_res->rc = exhausted_rc;
    out_res->outcome = rados::percolator::TxnOutcome::ABORTED;
    out_res->retries = static_cast<uint32_t>(max_retries);
  }
  return exhausted_rc;
}

// Runs a linearizable read-only Percolator snapshot transaction using
// `alloc_read_ts()`, retrying automatically on `-ESTALE`/`-EAGAIN` and mapping
// backend/TSO errors to `-ERR_SERVICE_UNAVAILABLE`.
template <typename Fn>
inline int bucket_run_read_txn(rados::percolator::Client& cli, Fn&& fn,
                               int max_retries = 8) {
  int last_err = -ERR_SERVICE_UNAVAILABLE;
  for (int attempt = 0; attempt < max_retries; ++attempt) {
    std::unique_ptr<rados::percolator::Txn> txn;
    int r = cli.begin_read_only(txn);
    if (r < 0) {
      return map_bucket_backend_error(r);
    }
    r = fn(*txn);
    if (r == -EAGAIN || r == -ESTALE) {
      last_err = r;
      std::this_thread::sleep_for(
          std::chrono::milliseconds(2 + (attempt % 4) * 3));
      continue;
    }
    return r;
  }
  return map_bucket_backend_error(last_err);
}

// ---- Snapshot Read Helpers (Upgrade-Safe: FOUND / DELETED / ABSENT) ----

inline int txn_get_state(rados::percolator::Txn& txn,
                         const std::string& pool,
                         const std::string& oid,
                         const std::string& key,
                         ceph::bufferlist& out_val,
                         ReadState& state_out,
                         uint64_t* out_commit_ts = nullptr) {
  bool found = false;
  uint64_t cts = 0;
  int r = txn.get(pool, oid, key, out_val, found, &cts);
  if (r < 0) {
    if (r == -EAGAIN || r == -ESTALE) {
      return r;
    }
    return map_bucket_backend_error(r);
  }
  if (out_commit_ts) {
    *out_commit_ts = cts;
  }
  if (found) {
    state_out = ReadState::FOUND;
  } else if (cts > 0) {
    state_out = ReadState::DELETED;
  } else {
    state_out = ReadState::ABSENT;
  }
  return 0;
}

inline int read_bucket_ep(
    rados::percolator::Client& cli,
    const std::string& pool,
    std::string_view tenant,
    std::string_view name,
    RGWBucketEntryPoint* ep_out,
    std::map<std::string, ceph::bufferlist>* attrs_out,
    ceph::real_time* mtime_out,
    ReadState& state_out) {
  ceph::bufferlist bl;
  int r = bucket_run_read_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    bl.clear();
    return txn_get_state(txn, pool, bucket_ep_oid(tenant, name), "ep", bl, state_out);
  });
  if (r < 0) {
    return r;
  }
  if (state_out != ReadState::FOUND) {
    return 0;
  }
  return decode_ep_record(bl, ep_out, attrs_out, mtime_out);
}

inline int read_bucket_inst(
    rados::percolator::Client& cli,
    const std::string& pool,
    std::string_view bucket_id,
    RGWBucketInfo* info_out,
    std::map<std::string, ceph::bufferlist>* attrs_out,
    ceph::real_time* mtime_out,
    ReadState& state_out) {
  ceph::bufferlist bl;
  int r = bucket_run_read_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    bl.clear();
    return txn_get_state(txn, pool, bucket_inst_oid(bucket_id), "inst", bl, state_out);
  });
  if (r < 0) {
    return r;
  }
  if (state_out != ReadState::FOUND) {
    return 0;
  }
  return decode_inst_record(bl, info_out, attrs_out, mtime_out);
}

inline int read_bucket_reshard_gen(
    rados::percolator::Client& cli,
    const std::string& pool,
    std::string_view bucket_id,
    PercolatorReshardGenRecord& rec_out,
    ReadState& state_out) {
  ceph::bufferlist bl;
  int r = bucket_run_read_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    bl.clear();
    return txn_get_state(txn, pool, bucket_reshard_oid(bucket_id), "gen", bl, state_out);
  });
  if (r < 0) {
    return r;
  }
  if (state_out != ReadState::FOUND) {
    return 0;
  }
  return decode_reshard_gen_record(bl, rec_out);
}

// ---- Atomic Bucket Lifecycle Transactions ----

// Atomically commits bucket entrypoint + bucket instance + owner bucket-list
// membership + initial reshard generation marker in a single Percolator Txn.
// Checks uniqueness via snapshot read + AssertMode::NOT_EXISTS so concurrent
// CreateBucket calls for the same name cannot both succeed or leave orphans.
// Returns 0 on commit, -EEXIST (populating existing_info_out if available) if
// the bucket name already exists.
inline int atomic_create_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const RGWBucketInfo& info,
    const RGWBucketEntryPoint& ep,
    const std::map<std::string, ceph::bufferlist>& attrs,
    ceph::real_time mtime,
    std::optional<RGWBucketInfo>* existing_info_out = nullptr) {
  const std::string ep_oid = bucket_ep_oid(info.bucket);
  const std::string inst_oid = bucket_inst_oid(info.bucket.bucket_id);
  const std::string acct_oid = acct_buckets_oid(info.owner);
  const std::string reshard_oid = bucket_reshard_oid(info.bucket.bucket_id);
  const std::string list_k = bucket_list_key(info.bucket);

  const ceph::bufferlist ep_bl = encode_ep_record(ep, &attrs, mtime);
  const ceph::bufferlist inst_bl = encode_inst_record(info, &attrs, mtime);
  const ceph::bufferlist acct_bl =
      encode_owner_bucket_entry(info.bucket, info.creation_time);
  const ceph::bufferlist reshard_bl = encode_reshard_gen_record(info);

  if (existing_info_out) {
    existing_info_out->reset();
  }

  int r = bucket_run_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    ceph::bufferlist cur_ep_bl;
    ReadState ep_st = ReadState::ABSENT;
    int gr = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
    if (gr < 0) {
      return gr;
    }
    if (ep_st == ReadState::FOUND) {
      if (existing_info_out) {
        RGWBucketEntryPoint cur_ep;
        if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
            !cur_ep.bucket.bucket_id.empty()) {
          ceph::bufferlist cur_inst_bl;
          ReadState inst_st = ReadState::ABSENT;
          if (txn_get_state(txn, pool, bucket_inst_oid(cur_ep.bucket.bucket_id),
                            "inst", cur_inst_bl, inst_st) == 0 &&
              inst_st == ReadState::FOUND) {
            RGWBucketInfo cur_info;
            if (decode_inst_record(cur_inst_bl, &cur_info) == 0) {
              *existing_info_out = std::move(cur_info);
            }
          }
        }
      }
      return -EEXIST;
    }

    int wr = txn.put(pool, ep_oid, "ep", ep_bl, rados::percolator::AssertMode::NOT_EXISTS);
    if (wr < 0) return wr;
    wr = txn.put(pool, inst_oid, "inst", inst_bl, rados::percolator::AssertMode::NOT_EXISTS);
    if (wr < 0) return wr;
    wr = txn.put(pool, acct_oid, list_k, acct_bl);
    if (wr < 0) return wr;
    return txn.put(pool, reshard_oid, "gen", reshard_bl);
  });

  // If AssertMode::NOT_EXISTS fired on commit due to a concurrent winner, fetch
  // the winning bucket info from Percolator so callers see it immediately.
  if (r == -EEXIST && existing_info_out && !existing_info_out->has_value()) {
    RGWBucketEntryPoint win_ep;
    ReadState ep_st = ReadState::ABSENT;
    if (read_bucket_ep(cli, pool, info.bucket.tenant, info.bucket.name,
                       &win_ep, nullptr, nullptr, ep_st) == 0 &&
        ep_st == ReadState::FOUND && !win_ep.bucket.bucket_id.empty()) {
      RGWBucketInfo win_info;
      ReadState inst_st = ReadState::ABSENT;
      if (read_bucket_inst(cli, pool, win_ep.bucket.bucket_id,
                           &win_info, nullptr, nullptr, inst_st) == 0 &&
          inst_st == ReadState::FOUND) {
        *existing_info_out = std::move(win_info);
      }
    }
  }
  return r;
}

// Compensating rollback used ONLY if a pre-upgrade legacy bucket existed in
// RADOS when mirroring a newly committed Percolator create. Removes only keys
// belonging to `bucket.bucket_id`.
inline int atomic_compensate_create_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const rgw_bucket& bucket,
    const rgw_owner& owner) {
  const std::string ep_oid = bucket_ep_oid(bucket);
  const std::string inst_oid = bucket_inst_oid(bucket.bucket_id);
  const std::string acct_oid = acct_buckets_oid(owner);
  const std::string reshard_oid = bucket_reshard_oid(bucket.bucket_id);
  const std::string list_k = bucket_list_key(bucket);

  return bucket_run_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    ceph::bufferlist cur_ep_bl;
    ReadState ep_st = ReadState::ABSENT;
    int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
    if (r < 0) return r;
    if (ep_st == ReadState::FOUND) {
      RGWBucketEntryPoint cur_ep;
      if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
          cur_ep.bucket.bucket_id == bucket.bucket_id) {
        int wr = txn.del(pool, ep_oid, "ep");
        if (wr < 0) return wr;
      }
    }
    int wr = txn.del(pool, inst_oid, "inst");
    if (wr < 0) return wr;
    wr = txn.del(pool, reshard_oid, "gen");
    if (wr < 0) return wr;

    ceph::bufferlist cur_acct_bl;
    ReadState acct_st = ReadState::ABSENT;
    r = txn_get_state(txn, pool, acct_oid, list_k, cur_acct_bl, acct_st);
    if (r < 0) return r;
    if (acct_st == ReadState::FOUND) {
      PercolatorOwnerBucketEntry cur_ent;
      if (decode_owner_bucket_entry(cur_acct_bl, cur_ent) == 0 &&
          cur_ent.bucket.bucket_id == bucket.bucket_id) {
        wr = txn.del(pool, acct_oid, list_k);
        if (wr < 0) return wr;
      }
    }
    return 0;
  });
}

// Atomically deletes bucket entrypoint, bucket instance, owner bucket-list
// membership, and reshard generation marker in one Percolator Txn.
// If a concurrent reshard committed a newer layout before this delete,
// `latest_layout_out` receives that layout so the caller cleans the right
// index shards (and any in-progress target shards).
inline int atomic_delete_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const RGWBucketInfo& bucket_info,
    bool& remove_ep_in_out,
    std::optional<rgw::BucketLayout>* latest_layout_out = nullptr,
    std::optional<rgw_owner>* latest_owner_out = nullptr) {
  const std::string ep_oid = bucket_ep_oid(bucket_info.bucket);
  const std::string inst_oid = bucket_inst_oid(bucket_info.bucket.bucket_id);
  const std::string reshard_oid = bucket_reshard_oid(bucket_info.bucket.bucket_id);
  const std::string list_k = bucket_list_key(bucket_info.bucket);
  const bool caller_remove_ep = remove_ep_in_out;

  bool committed_remove_ep = remove_ep_in_out;
  std::optional<rgw::BucketLayout> committed_layout;
  std::optional<rgw_owner> committed_owner;

  int rc = bucket_run_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    committed_layout.reset();
    committed_owner.reset();
    ceph::bufferlist cur_ep_bl;
    ReadState ep_st = ReadState::ABSENT;
    int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
    if (r < 0) return r;

    ceph::bufferlist cur_inst_bl;
    ReadState inst_st = ReadState::ABSENT;
    r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
    if (r < 0) return r;

    // Already deleted concurrently by another DeleteBucket
    if (inst_st == ReadState::DELETED && ep_st != ReadState::FOUND) {
      return -ENOENT;
    }

    RGWBucketEntryPoint cur_ep;
    bool have_cur_ep = false;
    if (ep_st == ReadState::FOUND) {
      if (decode_ep_record(cur_ep_bl, &cur_ep) == 0) {
        have_cur_ep = true;
      }
    }

    RGWBucketInfo cur_inst;
    bool have_cur_inst = false;
    if (inst_st == ReadState::FOUND) {
      if (decode_inst_record(cur_inst_bl, &cur_inst) == 0) {
        have_cur_inst = true;
        committed_layout = cur_inst.layout;
      }
    }

    bool do_remove_ep = caller_remove_ep;
    if (have_cur_ep && !bucket_info.bucket.bucket_id.empty() &&
        cur_ep.bucket.bucket_id != bucket_info.bucket.bucket_id) {
      // Entrypoint already belongs to a different bucket instance (re-created).
      do_remove_ep = false;
    }
    committed_remove_ep = do_remove_ep;

    const rgw_owner eff_owner =
        have_cur_inst ? cur_inst.owner
                      : (have_cur_ep ? cur_ep.owner : bucket_info.owner);
    committed_owner = eff_owner;

    if (do_remove_ep) {
      int wr = txn.del(pool, ep_oid, "ep");
      if (wr < 0) return wr;
    }
    if (!bucket_info.bucket.bucket_id.empty()) {
      int wr = txn.del(pool, inst_oid, "inst");
      if (wr < 0) return wr;
      wr = txn.del(pool, reshard_oid, "gen");
      if (wr < 0) return wr;
    }

    // Only remove owner bucket-list entry if it refers to this bucket_id (or
    // we are deleting the active entrypoint).
    if (do_remove_ep) {
      const std::string acct_oid = acct_buckets_oid(eff_owner);
      ceph::bufferlist cur_acct_bl;
      ReadState acct_st = ReadState::ABSENT;
      r = txn_get_state(txn, pool, acct_oid, list_k, cur_acct_bl, acct_st);
      if (r < 0) return r;
      bool remove_acct = true;
      if (acct_st == ReadState::FOUND && !bucket_info.bucket.bucket_id.empty()) {
        PercolatorOwnerBucketEntry ent;
        if (decode_owner_bucket_entry(cur_acct_bl, ent) == 0 &&
            !ent.bucket.bucket_id.empty() &&
            ent.bucket.bucket_id != bucket_info.bucket.bucket_id) {
          remove_acct = false;
        }
      }
      if (remove_acct) {
        int wr = txn.del(pool, acct_oid, list_k);
        if (wr < 0) return wr;
      }
    }

    return 0;
  });
  if (rc == 0) {
    remove_ep_in_out = committed_remove_ep;
    if (latest_layout_out && committed_layout) {
      *latest_layout_out = std::move(*committed_layout);
    }
    if (latest_owner_out && committed_owner) {
      *latest_owner_out = std::move(*committed_owner);
    }
  }
  return rc;
}

// Atomically transfers bucket ownership between old and new owners, updating
// old perc.acct.buckets, new perc.acct.buckets, perc.bucket.ep, and
// perc.bucket.inst in a single Percolator Txn.
inline int atomic_chown_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const rgw_owner& old_owner,
    const rgw_owner& new_owner,
    RGWBucketInfo& new_info,
    const std::map<std::string, ceph::bufferlist>& new_attrs,
    ceph::real_time mtime) {
  const std::string ep_oid = bucket_ep_oid(new_info.bucket);
  const std::string inst_oid = bucket_inst_oid(new_info.bucket.bucket_id);
  const std::string list_k = bucket_list_key(new_info.bucket);

  RGWBucketInfo committed_info;
  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st == ReadState::DELETED) {
          return -ENOENT;
        }

        ceph::bufferlist cur_inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
        if (r < 0) return r;
        if (inst_st == ReadState::DELETED) {
          return -ENOENT;
        }

        rgw_owner actual_old_owner = old_owner;
        RGWBucketInfo merged_info = new_info;
        if (inst_st == ReadState::FOUND) {
          RGWBucketInfo cur_info;
          if (decode_inst_record(cur_inst_bl, &cur_info) == 0) {
            actual_old_owner = cur_info.owner;
            // Preserve any concurrent reshard layout advancement
            if (cur_info.layout.current_index.gen > merged_info.layout.current_index.gen ||
                cur_info.layout.resharding != rgw::BucketReshardState::None) {
              merged_info.layout = cur_info.layout;
            }
          }
        }
        merged_info.owner = new_owner;

        RGWBucketEntryPoint ep;
        std::map<std::string, ceph::bufferlist> ep_attrs;
        if (ep_st == ReadState::FOUND) {
          if (decode_ep_record(cur_ep_bl, &ep, &ep_attrs) == 0) {
            if (!new_info.bucket.bucket_id.empty() &&
                ep.bucket.bucket_id != new_info.bucket.bucket_id) {
              return -ENOENT;
            }
          }
        } else {
          ep.bucket = merged_info.bucket;
          ep.creation_time = merged_info.creation_time;
        }
        ep.owner = new_owner;
        ep.linked = true;

        if (actual_old_owner != new_owner) {
          int wr = txn.del(pool, acct_buckets_oid(actual_old_owner), list_k);
          if (wr < 0) return wr;
        }
        int wr = txn.put(pool, acct_buckets_oid(new_owner), list_k,
                         encode_owner_bucket_entry(merged_info.bucket, merged_info.creation_time));
        if (wr < 0) return wr;
        wr = txn.put(pool, ep_oid, "ep", encode_ep_record(ep, &ep_attrs, mtime),
                     ep_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                               : rados::percolator::AssertMode::NONE);
        if (wr < 0) return wr;
        wr = txn.put(pool, inst_oid, "inst", encode_inst_record(merged_info, &new_attrs, mtime),
                     inst_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                                 : rados::percolator::AssertMode::NONE);
        if (wr < 0) return wr;

        committed_info = std::move(merged_info);
        return 0;
      },
      /*max_retries=*/24,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/true);
  if (rc == 0) {
    new_info = std::move(committed_info);
  }
  return rc;
}

// Atomically links a bucket to an owner (and optionally updates entrypoint).
inline int atomic_link_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const rgw_owner& owner,
    const rgw_bucket& bucket,
    ceph::real_time creation_time,
    bool update_entrypoint,
    const RGWBucketEntryPoint* ep_in = nullptr,
    const std::map<std::string, ceph::bufferlist>* ep_attrs = nullptr) {
  const std::string ep_oid = bucket_ep_oid(bucket);
  const std::string acct_oid = acct_buckets_oid(owner);
  const std::string list_k = bucket_list_key(bucket);

  return bucket_run_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    ceph::bufferlist cur_ep_bl;
    ReadState ep_st = ReadState::ABSENT;
    int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
    if (r < 0) return r;

    if (!update_entrypoint) {
      // Called during CreateBucket / metadata sync: if entrypoint was already
      // deleted or replaced by a different bucket_id, do not re-add stale entry.
      if (ep_st == ReadState::DELETED) {
        return 0;
      }
      if (ep_st == ReadState::FOUND && !bucket.bucket_id.empty()) {
        RGWBucketEntryPoint cur_ep;
        if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
            cur_ep.bucket.bucket_id != bucket.bucket_id) {
          return 0;
        }
      }
      return txn.put(pool, acct_oid, list_k,
                     encode_owner_bucket_entry(bucket, creation_time));
    }

    RGWBucketEntryPoint ep;
    std::map<std::string, ceph::bufferlist> attrs;
    if (ep_in) {
      ep = *ep_in;
      if (ep_attrs) {
        attrs = *ep_attrs;
      }
    } else if (ep_st == ReadState::FOUND) {
      (void)decode_ep_record(cur_ep_bl, &ep, &attrs);
    }
    ep.linked = true;
    ep.owner = owner;
    ep.bucket = bucket;
    if (ceph::real_clock::is_zero(ep.creation_time)) {
      ep.creation_time = creation_time;
    }

    int wr = txn.put(pool, acct_oid, list_k,
                     encode_owner_bucket_entry(bucket, creation_time));
    if (wr < 0) return wr;
    return txn.put(pool, ep_oid, "ep",
                   encode_ep_record(ep, &attrs, ceph::real_clock::now()));
  });
}

// Atomically unlinks a bucket from an owner (guarded by bucket_id to prevent
// clobbering a recreated bucket) and optionally clears ep.linked.
inline int atomic_unlink_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const rgw_owner& owner,
    const rgw_bucket& bucket,
    bool update_entrypoint,
    bool* bucket_id_replaced_out = nullptr) {
  const std::string ep_oid = bucket_ep_oid(bucket);
  const std::string acct_oid = acct_buckets_oid(owner);
  const std::string list_k = bucket_list_key(bucket);

  if (bucket_id_replaced_out) {
    *bucket_id_replaced_out = false;
  }

  bool committed_replaced = false;
  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        committed_replaced = false;
        ceph::bufferlist cur_acct_bl;
        ReadState acct_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, acct_oid, list_k, cur_acct_bl, acct_st);
        if (r < 0) return r;

        bool should_del_acct = (acct_st == ReadState::FOUND);
        if (acct_st == ReadState::FOUND && !bucket.bucket_id.empty()) {
          PercolatorOwnerBucketEntry ent;
          if (decode_owner_bucket_entry(cur_acct_bl, ent) == 0 &&
              !ent.bucket.bucket_id.empty() &&
              ent.bucket.bucket_id != bucket.bucket_id) {
            should_del_acct = false;
            committed_replaced = true;
          }
        }
        if (should_del_acct) {
          int wr = txn.del(pool, acct_oid, list_k);
          if (wr < 0) return wr;
        }

        if (!update_entrypoint) {
          // Check entrypoint as well to report whether bucket name was reused.
          if (!committed_replaced && !bucket.bucket_id.empty()) {
            ceph::bufferlist cur_ep_bl;
            ReadState ep_st = ReadState::ABSENT;
            if (txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st) == 0 &&
                ep_st == ReadState::FOUND) {
              RGWBucketEntryPoint cur_ep;
              if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
                  cur_ep.bucket.bucket_id != bucket.bucket_id) {
                committed_replaced = true;
              }
            }
          }
          return 0;
        }

        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st != ReadState::FOUND) {
          return 0;
        }

        RGWBucketEntryPoint ep;
        std::map<std::string, ceph::bufferlist> attrs;
        r = decode_ep_record(cur_ep_bl, &ep, &attrs);
        if (r < 0) return r;
        if (!ep.linked) {
          return 0;
        }
        if (!bucket.bucket_id.empty() && ep.bucket.bucket_id != bucket.bucket_id) {
          committed_replaced = true;
          return 0;
        }
        if (ep.owner != owner) {
          return -EINVAL;
        }
        ep.linked = false;
        return txn.put(pool, ep_oid, "ep",
                       encode_ep_record(ep, &attrs, ceph::real_clock::now()),
                       rados::percolator::AssertMode::EXISTS);
      },
      /*max_retries=*/24,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/update_entrypoint);
  if (rc == 0 && bucket_id_replaced_out) {
    *bucket_id_replaced_out = committed_replaced;
  }
  return rc;
}

// Atomically relinks / renames a bucket (RGWBucketAdminOp::link):
// unlinks old owner, updates instance info, links new owner + entrypoint,
// and deletes old entrypoint if renamed.
inline int atomic_relink_bucket(
    rados::percolator::Client& cli,
    const std::string& pool,
    const rgw_owner& old_owner,
    const rgw_bucket& old_bucket,
    const rgw_owner& new_owner,
    const RGWBucketInfo& new_info,
    const std::map<std::string, ceph::bufferlist>& new_attrs,
    const RGWBucketEntryPoint& new_ep,
    const std::map<std::string, ceph::bufferlist>& new_ep_attrs) {
  const bool renamed =
      (old_bucket.tenant != new_info.bucket.tenant ||
       old_bucket.name != new_info.bucket.name);
  const std::string old_ep_oid = bucket_ep_oid(old_bucket);
  const std::string new_ep_oid = bucket_ep_oid(new_info.bucket);
  const std::string inst_oid = bucket_inst_oid(new_info.bucket.bucket_id);
  const std::string old_list_k = bucket_list_key(old_bucket);
  const std::string new_list_k = bucket_list_key(new_info.bucket);
  const auto now = ceph::real_clock::now();

  return bucket_run_txn(cli, [&](rados::percolator::Txn& txn) -> int {
    if (renamed) {
      ceph::bufferlist target_ep_bl;
      ReadState target_st = ReadState::ABSENT;
      int r = txn_get_state(txn, pool, new_ep_oid, "ep", target_ep_bl, target_st);
      if (r < 0) return r;
      if (target_st == ReadState::FOUND) {
        return -EEXIST;
      }
      int wr = txn.del(pool, old_ep_oid, "ep");
      if (wr < 0) return wr;
    }

    if (old_owner != new_owner || renamed) {
      int wr = txn.del(pool, acct_buckets_oid(old_owner), old_list_k);
      if (wr < 0) return wr;
    }
    int wr = txn.put(pool, acct_buckets_oid(new_owner), new_list_k,
                     encode_owner_bucket_entry(new_info.bucket, new_info.creation_time));
    if (wr < 0) return wr;
    wr = txn.put(pool, new_ep_oid, "ep",
                 encode_ep_record(new_ep, &new_ep_attrs, now),
                 renamed ? rados::percolator::AssertMode::NOT_EXISTS
                         : rados::percolator::AssertMode::NONE);
    if (wr < 0) return wr;
    return txn.put(pool, inst_oid, "inst",
                   encode_inst_record(new_info, &new_attrs, now));
  });
}

// Coroutine-safe one-shot guard used when mirroring an already-committed
// atomic_modify_bucket_instance() result to the legacy RADOS bucket instance
// store. Consumed synchronously inside RadosBucket::put_info() /
// atomic_update_bucket_instance() BEFORE any optional_yield suspension so
// legacy mirroring never overwrites concurrent Percolator commits with stale
// snapshots and never leaks across coroutines sharing an OS thread.
struct ScopedSkipBucketInstanceMirror {
  static const RGWBucketInfo*& current() {
    thread_local const RGWBucketInfo* ptr = nullptr;
    return ptr;
  }
  const RGWBucketInfo* my_ptr = nullptr;
  explicit ScopedSkipBucketInstanceMirror(const RGWBucketInfo* p) : my_ptr(p) {
    current() = p;
  }
  ~ScopedSkipBucketInstanceMirror() {
    if (current() == my_ptr) {
      current() = nullptr;
    }
  }
  static bool consume(const RGWBucketInfo* p) {
    if (p && current() == p) {
      current() = nullptr;
      return true;
    }
    return false;
  }
  ScopedSkipBucketInstanceMirror(const ScopedSkipBucketInstanceMirror&) = delete;
  ScopedSkipBucketInstanceMirror& operator=(const ScopedSkipBucketInstanceMirror&) = delete;
};

// Atomically updates bucket instance metadata (e.g., ACL, versioning, policy,
// quota) in Percolator while guarding against resurrecting a deleted bucket,
// preventing cross-rebind onto a recreated bucket_id (#74615), and preserving
// any concurrent reshard layout generation advancement.
inline int atomic_update_bucket_instance(
    rados::percolator::Client& cli,
    const std::string& pool,
    RGWBucketInfo& info,
    const std::map<std::string, ceph::bufferlist>* pattrs,
    ceph::real_time mtime,
    bool exclusive) {
  if (ScopedSkipBucketInstanceMirror::consume(&info)) {
    return 0;
  }
  if (info.bucket.bucket_id.empty()) {
    return 0;
  }
  const std::string inst_oid = bucket_inst_oid(info.bucket.bucket_id);
  const std::string ep_oid = bucket_ep_oid(info.bucket);
  const std::string orig_bucket_id = info.bucket.bucket_id;

  RGWBucketInfo committed_info;
  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        ceph::bufferlist cur_inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
        if (r < 0) return r;

        if (inst_st == ReadState::DELETED) {
          return -ERR_NO_SUCH_BUCKET;
        }
        if (exclusive && inst_st == ReadState::FOUND) {
          return -EEXIST;
        }

        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st == ReadState::DELETED) {
          return -ERR_NO_SUCH_BUCKET;
        }
        if (!exclusive && ep_st == ReadState::FOUND) {
          RGWBucketEntryPoint cur_ep;
          r = decode_ep_record(cur_ep_bl, &cur_ep);
          if (r < 0) return r;
          if (cur_ep.bucket.bucket_id != orig_bucket_id) {
            return -ERR_NO_SUCH_BUCKET;
          }
        }

        RGWBucketInfo merged = info;
        std::map<std::string, ceph::bufferlist> merged_attrs;
        if (pattrs) {
          merged_attrs = *pattrs;
        }
        if (inst_st == ReadState::FOUND) {
          RGWBucketInfo cur_info;
          std::map<std::string, ceph::bufferlist> cur_attrs;
          if (decode_inst_record(cur_inst_bl, &cur_info, &cur_attrs) == 0) {
            if (!pattrs) {
              merged_attrs = std::move(cur_attrs);
            }
            // Never regress a reshard generation committed concurrently
            if (cur_info.layout.current_index.gen > merged.layout.current_index.gen ||
                (cur_info.layout.current_index.gen == merged.layout.current_index.gen &&
                 cur_info.layout.resharding != rgw::BucketReshardState::None &&
                 merged.layout.resharding == rgw::BucketReshardState::None)) {
              merged.layout = cur_info.layout;
            }
          }
        }

        // Re-write verified cur_ep_bl with AssertMode::EXISTS (real LOCK_PUT,
        // NEVER LOCK_ONLY) so concurrent DeleteBucket serializes directly against us.
        if (!exclusive && ep_st == ReadState::FOUND) {
          int wr = txn.put(pool, ep_oid, "ep", cur_ep_bl,
                           rados::percolator::AssertMode::EXISTS);
          if (wr < 0) return wr;
        }
        const auto assert_mode = exclusive
            ? rados::percolator::AssertMode::NOT_EXISTS
            : (inst_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                           : rados::percolator::AssertMode::NONE);
        int wr = txn.put(pool, inst_oid, "inst",
                         encode_inst_record(merged, &merged_attrs, mtime), assert_mode);
        if (wr < 0) return wr;
        committed_info = std::move(merged);
        return 0;
      },
      /*max_retries=*/24,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/!exclusive);
  if (rc == 0) {
    info = std::move(committed_info);
  } else if (rc == -ENOENT) {
    return -ERR_NO_SUCH_BUCKET;
  }
  return rc;
}

// Closure-based atomic read-validate-mutate-commit for bucket configuration
// updates (#74538, #73800, #74615, #73967, #74613).
//   - Verifies perc.bucket.ep is alive and still bound to orig bucket_id.
//   - Reads fresh (cur_info, cur_attrs) from perc.bucket.inst.<id>.
//   - Invokes mutate_fn(cur_info, cur_attrs) on EVERY retry against the exact
//     committed snapshot (return 0 to commit, >0 for no-op, <0 to abort).
//   - Preserves any concurrent reshard layout generation advancement.
//   - Atomically commits verified cur_ep_bl (AssertMode::EXISTS, real LOCK_PUT,
//     NEVER LOCK_ONLY) and perc.bucket.inst.<id> in one Percolator Txn.
template <typename MutateFn>
inline int atomic_modify_bucket_instance(
    rados::percolator::Client& cli,
    const std::string& pool,
    RGWBucketInfo& bucket_info,
    std::map<std::string, ceph::bufferlist>& bucket_attrs,
    MutateFn&& mutate_fn,
    ceph::real_time mtime = ceph::real_time()) {
  if (bucket_info.bucket.bucket_id.empty()) {
    return -ERR_NO_SUCH_BUCKET;
  }
  const std::string ep_oid = bucket_ep_oid(bucket_info.bucket);
  const std::string inst_oid = bucket_inst_oid(bucket_info.bucket.bucket_id);
  const std::string orig_bucket_id = bucket_info.bucket.bucket_id;

  RGWBucketInfo committed_info;
  std::map<std::string, ceph::bufferlist> committed_attrs;
  bool mutate_failed = false;

  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        mutate_failed = false;

        // 1. Verify entrypoint is still alive and points to orig_bucket_id
        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st == ReadState::DELETED) {
          return -ERR_NO_SUCH_BUCKET;
        }
        if (ep_st == ReadState::FOUND) {
          RGWBucketEntryPoint cur_ep;
          r = decode_ep_record(cur_ep_bl, &cur_ep);
          if (r < 0) return r;
          if (cur_ep.bucket.bucket_id != orig_bucket_id) {
            return -ERR_NO_SUCH_BUCKET;
          }
        }

        // 2. Read fresh committed bucket instance snapshot
        ceph::bufferlist cur_inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
        if (r < 0) return r;
        if (inst_st == ReadState::DELETED) {
          return -ERR_NO_SUCH_BUCKET;
        }

        RGWBucketInfo cur_info = bucket_info;
        std::map<std::string, ceph::bufferlist> cur_attrs = bucket_attrs;
        if (inst_st == ReadState::FOUND) {
          r = decode_inst_record(cur_inst_bl, &cur_info, &cur_attrs);
          if (r < 0) return r;
          if (cur_info.bucket.bucket_id != orig_bucket_id) {
            return -ERR_NO_SUCH_BUCKET;
          }
        }

        const rgw::BucketLayout snap_layout =
            (bucket_info.layout.current_index.gen > cur_info.layout.current_index.gen)
                ? bucket_info.layout
                : cur_info.layout;

        // 3. Re-run validation & mutation closure against the committed snapshot
        int mr = mutate_fn(cur_info, cur_attrs);
        if (mr < 0) {
          mutate_failed = true;
          return mr;
        }
        if (mr > 0) {
          committed_info = std::move(cur_info);
          committed_attrs = std::move(cur_attrs);
          return 0;
        }

        // Preserve any concurrent reshard layout generation advancement
        if (snap_layout.current_index.gen > cur_info.layout.current_index.gen ||
            (snap_layout.current_index.gen == cur_info.layout.current_index.gen &&
             snap_layout.resharding != rgw::BucketReshardState::None &&
             cur_info.layout.resharding == rgw::BucketReshardState::None)) {
          cur_info.layout = snap_layout;
        }

        const ceph::real_time write_mtime =
            ceph::real_clock::is_zero(mtime) ? ceph::real_clock::now() : mtime;

        // 4. Atomically commit verified cur_ep_bl (AssertMode::EXISTS, real
        // LOCK_PUT, NEVER LOCK_ONLY) + updated perc.bucket.inst.<id>.
        if (ep_st == ReadState::FOUND) {
          int wr = txn.put(pool, ep_oid, "ep", cur_ep_bl,
                           rados::percolator::AssertMode::EXISTS);
          if (wr < 0) return wr;
        }
        int wr = txn.put(pool, inst_oid, "inst",
                         encode_inst_record(cur_info, &cur_attrs, write_mtime),
                         inst_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                                     : rados::percolator::AssertMode::NONE);
        if (wr < 0) return wr;

        committed_info = std::move(cur_info);
        committed_attrs = std::move(cur_attrs);
        return 0;
      },
      /*max_retries=*/64,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/true);

  if (rc == 0) {
    bucket_info = std::move(committed_info);
    bucket_attrs = std::move(committed_attrs);
  } else if (rc == -ENOENT && !mutate_failed) {
    return -ERR_NO_SUCH_BUCKET;
  }
  return rc;
}

// Convenience helper for RGW ops holding a `rgw::sal::Bucket*`:
// Runs atomic_modify_bucket_instance() in Percolator, updates the in-memory
// bucket info/attrs, and mirrors cleanly to the legacy RADOS store without
// re-entering atomic_update_bucket_instance() (avoiding stale overwrites).
// Returns true (with rc_out set) if handled by Percolator (including fail-closed
// backend errors), false if Percolator is disabled or not applicable.
template <typename BucketT, typename MutateFn>
inline bool try_percolator_modify_bucket(
    const DoutPrefixProvider* dpp,
    BucketT* bucket,
    optional_yield y,
    MutateFn&& mutate_fn,
    int& rc_out) {
  if (!bucket_reshard_enabled(dpp) || !bucket) {
    return false;
  }
  const auto& cur_info = bucket->get_info();
  if (cur_info.is_vector() || cur_info.bucket.bucket_id.empty()) {
    return false;
  }
  std::shared_ptr<rados::percolator::Client> cli;
  std::string perc_pool;
  int cr = get_bucket_client(dpp->get_cct(), cli, perc_pool);
  if (cr < 0 || !cli) {
    rc_out = (cr < 0) ? cr : -ERR_SERVICE_UNAVAILABLE;
    return true;
  }

  RGWBucketInfo info = cur_info;
  std::map<std::string, ceph::bufferlist> attrs = bucket->get_attrs();
  bool did_write = false;
  rc_out = atomic_modify_bucket_instance(
      *cli, perc_pool, info, attrs,
      [&](RGWBucketInfo& snap_info,
          std::map<std::string, ceph::bufferlist>& snap_attrs) -> int {
        int mr = mutate_fn(snap_info, snap_attrs);
        did_write = (mr == 0);
        return mr;
      });
  if (rc_out < 0) {
    return true;
  }

  info.objv_tracker.read_version.clear();
  bucket->get_info() = std::move(info);
  bucket->set_attrs(std::move(attrs));

  if (did_write) {
    ScopedSkipBucketInstanceMirror skip_perc(&bucket->get_info());
    int mr = bucket->put_info(dpp, false, ceph::real_time(), y);
    if (mr < 0) {
      // Percolator already committed authoritatively; legacy mirror is best-effort.
      (void)mr;
    }
  }
  return true;
}

// ---- Atomic Reshard Generation Allocation, Cutover & State Transitions ----

// Atomically allocates a strictly monotonic reshard target generation
// (`next_gen`) in perc.bucket.reshard.<id> BEFORE target index shards are
// created (#74686). Even after a revert or crash, a subsequent reshard gets
// G+1 and NEVER reuses G, completely eliminating the ABA clean_index(G) race.
inline int atomic_reshard_alloc_gen(
    rados::percolator::Client& cli,
    const std::string& pool,
    const RGWBucketInfo& bucket_info,
    uint64_t expected_gen,
    bool allow_stale_target_recovery,
    uint64_t& allocated_gen_out,
    uint64_t min_target_gen = 0) {
  const std::string ep_oid = bucket_ep_oid(bucket_info.bucket);
  const std::string inst_oid = bucket_inst_oid(bucket_info.bucket.bucket_id);
  const std::string reshard_oid = bucket_reshard_oid(bucket_info.bucket.bucket_id);

  uint64_t committed_gen = 0;
  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        // 1. Verify entrypoint is still alive and points to THIS bucket_id
        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st == ReadState::DELETED) {
          return -ENOENT;
        }
        if (ep_st == ReadState::FOUND) {
          RGWBucketEntryPoint cur_ep;
          if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
              !bucket_info.bucket.bucket_id.empty() &&
              cur_ep.bucket.bucket_id != bucket_info.bucket.bucket_id) {
            return -ENOENT;
          }
        }

        // 2. Verify bucket instance still exists and matches expected generation/state
        ceph::bufferlist cur_inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
        if (r < 0) return r;
        if (inst_st == ReadState::DELETED) {
          return -ENOENT;
        }

        RGWBucketInfo cur_info = bucket_info;
        if (inst_st == ReadState::FOUND) {
          r = decode_inst_record(cur_inst_bl, &cur_info);
          if (r < 0) return r;
          if (cur_info.layout.current_index.gen != expected_gen) {
            return -ECANCELED;
          }
          if (!allow_stale_target_recovery &&
              cur_info.layout.resharding != rgw::BucketReshardState::None) {
            return -ECANCELED;
          }
        }

        // 3. Read & advance monotonic next_gen in perc.bucket.reshard.<id>
        ceph::bufferlist cur_reshard_bl;
        ReadState reshard_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, reshard_oid, "gen", cur_reshard_bl, reshard_st);
        if (r < 0) return r;
        if (reshard_st == ReadState::DELETED) {
          return -ENOENT;
        }

        PercolatorReshardGenRecord rec;
        bool have_cur_rec = false;
        if (reshard_st == ReadState::FOUND) {
          r = decode_reshard_gen_record(cur_reshard_bl, rec);
          if (r < 0) return r;
          if (rec.current_gen != expected_gen) {
            return -ECANCELED;
          }
          have_cur_rec = true;
        } else {
          rec = make_reshard_gen_record(cur_info);
        }

        uint64_t new_target_gen = std::max(
            cur_info.layout.current_index.gen,
            have_cur_rec ? rec.target_gen : uint64_t{0}) + 1;
        if (cur_info.layout.target_index) {
          new_target_gen = std::max(new_target_gen, cur_info.layout.target_index->gen + 1);
        }
        if (have_cur_rec) {
          new_target_gen = std::max(new_target_gen, rec.next_gen);
        }
        if (min_target_gen > 0) {
          new_target_gen = std::max(new_target_gen, min_target_gen);
        }

        rec.next_gen = new_target_gen + 1;
        rec.updated_at = ceph::real_clock::now();
        ceph::bufferlist next_reshard_bl;
        rec.encode(next_reshard_bl);

        if (ep_st == ReadState::FOUND) {
          int wr = txn.put(pool, ep_oid, "ep", cur_ep_bl,
                           rados::percolator::AssertMode::EXISTS);
          if (wr < 0) return wr;
        }
        int wr = txn.put(pool, reshard_oid, "gen", std::move(next_reshard_bl),
                         reshard_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                                        : rados::percolator::AssertMode::NONE);
        if (wr < 0) return wr;
        committed_gen = new_target_gen;
        return 0;
      },
      /*max_retries=*/24,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/true);
  if (rc == 0) {
    allocated_gen_out = committed_gen;
  }
  return rc;
}

// Atomically transitions bucket layout & reshard generation marker in one
// Percolator Txn across (perc.bucket.ep, perc.bucket.inst, perc.bucket.reshard):
//   - Guards against concurrent bucket deletion (-ENOENT, never resurrects!)
//   - Guards against concurrent resharders via snapshot-verified expected_gen,
//     expected_state, and optional expected_target (-ECANCELED on mismatch!)
//   - Preserves monotonic next_gen across reverts/commits (#74686)
//   - Preserves concurrent non-layout metadata edits (ACL/policy/quota/flags)
inline int atomic_reshard_transition(
    rados::percolator::Client& cli,
    const std::string& pool,
    RGWBucketInfo& bucket_info,
    std::map<std::string, ceph::bufferlist>& bucket_attrs,
    uint64_t expected_gen,
    rgw::BucketReshardState expected_state,
    bool allow_stale_target_recovery,
    const std::optional<rgw::bucket_index_layout_generation>& expected_target,
    const rgw::BucketLayout& new_layout,
    uint64_t* allocated_gen_out = nullptr) {
  const std::string ep_oid = bucket_ep_oid(bucket_info.bucket);
  const std::string inst_oid = bucket_inst_oid(bucket_info.bucket.bucket_id);
  const std::string reshard_oid = bucket_reshard_oid(bucket_info.bucket.bucket_id);
  const auto now = ceph::real_clock::now();

  RGWBucketInfo committed_info;
  std::map<std::string, ceph::bufferlist> committed_attrs;
  uint64_t committed_target_gen = 0;

  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        // 1. Verify entrypoint is still alive and points to THIS bucket_id
        ceph::bufferlist cur_ep_bl;
        ReadState ep_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, ep_oid, "ep", cur_ep_bl, ep_st);
        if (r < 0) return r;
        if (ep_st == ReadState::DELETED) {
          return -ENOENT;
        }
        if (ep_st == ReadState::FOUND) {
          RGWBucketEntryPoint cur_ep;
          if (decode_ep_record(cur_ep_bl, &cur_ep) == 0 &&
              !bucket_info.bucket.bucket_id.empty() &&
              cur_ep.bucket.bucket_id != bucket_info.bucket.bucket_id) {
            return -ENOENT;
          }
        }

        // 2. Verify bucket instance still exists and check expected generation/state
        ceph::bufferlist cur_inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, inst_oid, "inst", cur_inst_bl, inst_st);
        if (r < 0) return r;
        if (inst_st == ReadState::DELETED) {
          return -ENOENT;
        }

        // 3. Verify reshard generation marker consistency and read monotonic next_gen
        ceph::bufferlist cur_reshard_bl;
        ReadState reshard_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, reshard_oid, "gen", cur_reshard_bl, reshard_st);
        if (r < 0) return r;
        if (reshard_st == ReadState::DELETED) {
          return -ENOENT;
        }
        uint64_t prev_next_gen = 0;
        uint64_t prev_target_gen = 0;
        if (reshard_st == ReadState::FOUND) {
          PercolatorReshardGenRecord cur_rec;
          r = decode_reshard_gen_record(cur_reshard_bl, cur_rec);
          if (r < 0) return r;
          if (cur_rec.current_gen != expected_gen) {
            return -ECANCELED;
          }
          prev_next_gen = cur_rec.next_gen;
          prev_target_gen = cur_rec.target_gen;
        }

        RGWBucketInfo merged_info = bucket_info;
        std::map<std::string, ceph::bufferlist> merged_attrs = bucket_attrs;
        if (inst_st == ReadState::FOUND) {
          RGWBucketInfo cur_info;
          std::map<std::string, ceph::bufferlist> cur_attrs;
          r = decode_inst_record(cur_inst_bl, &cur_info, &cur_attrs);
          if (r < 0) return r;

          if (cur_info.layout.current_index.gen != expected_gen) {
            return -ECANCELED;
          }
          if (!allow_stale_target_recovery &&
              cur_info.layout.resharding != expected_state) {
            return -ECANCELED;
          }
          if (expected_target && cur_info.layout.target_index != expected_target) {
            return -ECANCELED;
          }
          if (cur_info.layout.target_index) {
            prev_target_gen = std::max(prev_target_gen, cur_info.layout.target_index->gen);
          }

          // Preserve concurrent non-layout updates on the bucket instance
          merged_info = std::move(cur_info);
          merged_attrs = std::move(cur_attrs);
        }

        merged_info.layout = new_layout;
        if (allocated_gen_out && merged_info.layout.target_index &&
            expected_state == rgw::BucketReshardState::None && !expected_target) {
          const uint64_t monotonic_gen = std::max(
              prev_next_gen,
              std::max(merged_info.layout.current_index.gen, prev_target_gen) + 1);
          merged_info.layout.target_index->gen =
              std::max(merged_info.layout.target_index->gen, monotonic_gen);
        }

        const uint64_t new_target_gen =
            merged_info.layout.target_index ? merged_info.layout.target_index->gen : 0;
        const uint64_t next_gen = std::max(
            prev_next_gen,
            std::max(merged_info.layout.current_index.gen, new_target_gen) + 1);

        // 4. Atomically commit entrypoint existence guard + instance + reshard gen.
        // Re-writing verified cur_ep_bl with AssertMode::EXISTS uses a real
        // LOCK_PUT (never LOCK_ONLY) so primary commit/recovery is crash-safe
        // and serializes directly against concurrent DeleteBucket.
        if (ep_st == ReadState::FOUND) {
          int wr = txn.put(pool, ep_oid, "ep", cur_ep_bl,
                           rados::percolator::AssertMode::EXISTS);
          if (wr < 0) return wr;
        }
        int wr = txn.put(pool, inst_oid, "inst",
                         encode_inst_record(merged_info, &merged_attrs, now),
                         inst_st == ReadState::FOUND ? rados::percolator::AssertMode::EXISTS
                                                     : rados::percolator::AssertMode::NONE);
        if (wr < 0) return wr;
        wr = txn.put(pool, reshard_oid, "gen",
                     encode_reshard_gen_record(merged_info, next_gen));
        if (wr < 0) return wr;

        committed_info = std::move(merged_info);
        committed_attrs = std::move(merged_attrs);
        committed_target_gen = new_target_gen;
        return 0;
      },
      /*max_retries=*/24,
      /*out_res=*/nullptr,
      /*allow_assert_enoent=*/true);
  if (rc == 0) {
    bucket_info = std::move(committed_info);
    bucket_attrs = std::move(committed_attrs);
    if (allocated_gen_out) {
      *allocated_gen_out = committed_target_gen;
    }
  }
  return rc;
}

// ---- Cross-Bucket Logging Source Registry (#74846) ----

// Atomically registers or unregisters `source_bucket_key` on log bucket
// `log_bucket_id` using `perc.bucket.logsources.<log_bucket_id>`
// (`meta:count` + `src:<source_bucket_key>`).
// Serializes concurrent registrations via MVCC WW-conflict on `meta:count`,
// strictly enforcing `max_sources` (>0) with zero write-skew (-ENOSPC if full).
// Re-adding an already registered source (or removing an absent one) is an
// idempotent no-op returning 0.
inline int atomic_update_bucket_logging_source(
    rados::percolator::Client& cli,
    const std::string& pool,
    const std::string& log_bucket_id,
    const std::string& source_bucket_key,
    bool add,
    uint64_t max_sources,
    bool* changed_out = nullptr,
    uint64_t* count_out = nullptr) {
  if (log_bucket_id.empty() || source_bucket_key.empty()) {
    return -EINVAL;
  }
  const std::string oid = bucket_logsources_oid(log_bucket_id);
  const std::string inst_oid = bucket_inst_oid(log_bucket_id);
  const std::string src_k = bucket_logsource_key(source_bucket_key);
  const std::string cnt_k = "meta:count";

  bool committed_changed = false;
  uint64_t committed_count = 0;

  int rc = bucket_run_txn(
      cli,
      [&](rados::percolator::Txn& txn) -> int {
        committed_changed = false;
        committed_count = 0;

        // Guard against registering onto a deleted log bucket
        ceph::bufferlist inst_bl;
        ReadState inst_st = ReadState::ABSENT;
        int r = txn_get_state(txn, pool, inst_oid, "inst", inst_bl, inst_st);
        if (r < 0) return r;
        if (inst_st == ReadState::DELETED) {
          return -ERR_NO_SUCH_BUCKET;
        }

        ceph::bufferlist cnt_bl;
        ReadState cnt_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, oid, cnt_k, cnt_bl, cnt_st);
        if (r < 0) return r;

        uint64_t cur_count = 0;
        if (cnt_st == ReadState::FOUND) {
          try {
            auto it = cnt_bl.cbegin();
            ceph::decode(cur_count, it);
          } catch (const ceph::buffer::error&) {
            return -EIO;
          }
        }

        ceph::bufferlist src_bl;
        ReadState src_st = ReadState::ABSENT;
        r = txn_get_state(txn, pool, oid, src_k, src_bl, src_st);
        if (r < 0) return r;
        const bool already_present = (src_st == ReadState::FOUND);

        if (add) {
          if (already_present) {
            committed_changed = false;
            committed_count = cur_count;
            return 0;
          }
          if (max_sources > 0 && cur_count >= max_sources) {
            committed_count = cur_count;
            return -ENOSPC;
          }
          const uint64_t new_count = cur_count + 1;
          ceph::bufferlist new_cnt_bl;
          ceph::encode(new_count, new_cnt_bl);
          ceph::bufferlist new_src_bl;
          ceph::encode(source_bucket_key, new_src_bl);

          int wr = txn.put(pool, oid, cnt_k, std::move(new_cnt_bl));
          if (wr < 0) return wr;
          wr = txn.put(pool, oid, src_k, std::move(new_src_bl));
          if (wr < 0) return wr;
          committed_changed = true;
          committed_count = new_count;
          return 0;
        }

        // Remove
        if (!already_present) {
          committed_changed = false;
          committed_count = cur_count;
          return 0;
        }
        const uint64_t new_count = (cur_count > 0) ? (cur_count - 1) : 0;
        ceph::bufferlist new_cnt_bl;
        ceph::encode(new_count, new_cnt_bl);

        int wr = txn.put(pool, oid, cnt_k, std::move(new_cnt_bl));
        if (wr < 0) return wr;
        wr = txn.del(pool, oid, src_k);
        if (wr < 0) return wr;
        committed_changed = true;
        committed_count = new_count;
        return 0;
      },
      /*max_retries=*/64);

  if (changed_out) {
    *changed_out = (rc == 0) ? committed_changed : false;
  }
  if (count_out) {
    *count_out = committed_count;
  }
  return rc;
}

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_BUCKET_H
