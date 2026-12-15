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

#include "rados/librados_percolator.h"
#include "rados/librados_percolator.hpp"
#include "cls/percolator/cls_percolator_types.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <errno.h>
#include <memory>
#include <new>

namespace {

// RAII guard for a borrowed C rados_t handle: detaches the handle BEFORE
// ~Rados() runs even if subsequent member construction throws (P1-8), ensuring
// the caller's live rados_t cluster handle is NEVER shut down.
struct BorrowedRados {
  librados::Rados rados;
  explicit BorrowedRados(rados_t cluster) {
    librados::Rados::from_rados_t(cluster, rados);
  }
  ~BorrowedRados() {
    librados::Rados::from_rados_t(nullptr, rados);
  }
  BorrowedRados(const BorrowedRados&) = delete;
  BorrowedRados& operator=(const BorrowedRados&) = delete;
};

struct CClientHandle {
  BorrowedRados borrowed;
  std::unique_ptr<rados::percolator::Client> client;

  CClientHandle(rados_t cluster, rados::percolator::ClientConfig cfg)
      : borrowed(cluster),
        client(std::make_unique<rados::percolator::Client>(&borrowed.rados, std::move(cfg))) {}

  ~CClientHandle() {
    // Destroy Percolator client (closing IoCtxs & TSO client) before detaching Rados ref.
    client.reset();
  }
};

struct CTxnHandle {
  std::unique_ptr<rados::percolator::Txn> txn;
};

bool from_c_assert(uint8_t m, rados::percolator::AssertMode& out) {
  switch (m) {
    case RADOS_PERCOLATOR_ASSERT_NONE:
      out = rados::percolator::AssertMode::NONE;
      return true;
    case RADOS_PERCOLATOR_ASSERT_NOT_EXISTS:
      out = rados::percolator::AssertMode::NOT_EXISTS;
      return true;
    case RADOS_PERCOLATOR_ASSERT_EXISTS:
      out = rados::percolator::AssertMode::EXISTS;
      return true;
    default:
      return false;
  }
}

int copy_bl_to_malloc(const ceph::bufferlist& bl, char** out_val, size_t* out_len) {
  const size_t len = bl.length();
  char* buf = static_cast<char*>(std::malloc(len + 1));
  if (!buf) return -ENOMEM;
  if (len > 0) {
    bl.begin().copy(static_cast<unsigned>(len), buf);
  }
  buf[len] = '\0';
  *out_val = buf;
  if (out_len) *out_len = len;
  return 0;
}

} // anonymous namespace

extern "C" {

void rados_percolator_client_options_init(
    rados_percolator_client_options_t* opts) {
  if (!opts) return;
  std::memset(opts, 0, sizeof(*opts));
  opts->struct_size = static_cast<uint32_t>(sizeof(*opts));
}

void rados_percolator_txn_options_init(
    rados_percolator_txn_options_t* opts) {
  if (!opts) return;
  std::memset(opts, 0, sizeof(*opts));
  opts->struct_size = static_cast<uint32_t>(sizeof(*opts));
}

int rados_percolator_client_create(
    rados_t cluster,
    const rados_percolator_client_options_t* opts,
    rados_percolator_client_t* out_client) {
  if (!cluster || !out_client) return -EINVAL;
  *out_client = nullptr;
  try {
    rados::percolator::ClientConfig cfg;
    if (opts) {
      if (opts->struct_size != 0 && opts->struct_size != sizeof(*opts)) {
        return -EINVAL;
      }
      if (opts->tso_domain && opts->tso_domain[0] != '\0') {
        cfg.tso_domain = opts->tso_domain;
      }
      if (opts->tso_transport == RADOS_TSO_TRANSPORT_UDP) {
        cfg.tso_transport = rados::tso::Transport::UDP;
      } else if (opts->tso_transport == RADOS_TSO_TRANSPORT_TCP) {
        cfg.tso_transport = rados::tso::Transport::TCP;
      } else {
        return -EINVAL;
      }
      if (opts->tso_failover_timeout_ms > 0) {
        cfg.tso_failover_timeout_ms = opts->tso_failover_timeout_ms;
      }
      if (opts->tso_rpc_timeout_ms > 0) {
        cfg.tso_rpc_timeout_ms = opts->tso_rpc_timeout_ms;
      }
      if (opts->default_ttl_ms > 0) {
        cfg.default_ttl_ms = opts->default_ttl_ms;
      }
      if (opts->max_lock_resolve_attempts > 0) {
        cfg.max_lock_resolve_attempts = opts->max_lock_resolve_attempts;
      }
      if (opts->max_commit_ts_batch > 0) {
        cfg.max_commit_ts_batch = opts->max_commit_ts_batch;
      }
      cfg.enable_async_commit = (opts->disable_async_commit == 0);
      cfg.enable_one_pc = (opts->disable_one_pc == 0);
    }
    auto* h = new CClientHandle(cluster, std::move(cfg));
    *out_client = h;
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_client_destroy(rados_percolator_client_t client) {
  if (!client) return;
  try {
    delete static_cast<CClientHandle*>(client);
  } catch (...) {
  }
}

int rados_percolator_snapshot_get(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    const char* key,
    char** out_val,
    size_t* out_val_len,
    int* out_found,
    uint64_t* out_read_ts) {
  if (!client || !pool || !oid || !key || !out_val || !out_found) return -EINVAL;
  *out_val = nullptr;
  if (out_val_len) *out_val_len = 0;
  *out_found = 0;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    ceph::bufferlist val;
    bool found = false;
    int r = h->client->snapshot_get(pool, oid, key, val, found, out_read_ts, nullptr);
    if (r < 0) return r;
    if (found) {
      int cr = copy_bl_to_malloc(val, out_val, out_val_len);
      if (cr < 0) return cr;
      *out_found = 1;
    }
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_resolve_locks(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    uint64_t safe_point,
    uint64_t* out_resolved) {
  if (!client || !pool || !oid || safe_point == 0) return -EINVAL;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    return h->client->resolve_locks(pool, oid, safe_point, out_resolved);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_gc(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    const char* key,
    uint64_t safe_point,
    uint32_t* out_removed_writes,
    uint32_t* out_removed_data) {
  if (!client || !pool || !oid || !key || safe_point == 0) return -EINVAL;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    rados::percolator::GcStats st;
    int r = h->client->gc_all(pool, oid, key, safe_point, &st);
    if (r < 0) return r;
    if (out_removed_writes) *out_removed_writes = st.removed_writes;
    if (out_removed_data) *out_removed_data = st.removed_data;
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_gc_run(
    rados_percolator_client_t client,
    const char* const* pools,
    size_t num_pools,
    uint64_t safe_point,
    int dry_run,
    rados_percolator_gc_run_report_t* out_report) {
  if (!client || !pools || num_pools == 0) return -EINVAL;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    rados::percolator::GcRunOptions opts;
    for (size_t i = 0; i < num_pools; ++i) {
      if (!pools[i] || !*pools[i]) return -EINVAL;
      opts.pools.emplace_back(pools[i]);
    }
    opts.safe_point = safe_point;
    opts.dry_run = (dry_run != 0);
    rados::percolator::GcRunReport rep;
    int r = h->client->gc_run(opts, &rep);
    if (out_report) {
      std::memset(out_report, 0, sizeof(*out_report));
      out_report->struct_size = sizeof(*out_report);
      out_report->requested_safe_point = rep.requested_safe_point;
      out_report->effective_safe_point = rep.effective_safe_point;
      out_report->dry_run = rep.dry_run ? 1 : 0;
      out_report->pass1_complete = rep.pass1_complete ? 1 : 0;
      out_report->pass2_ran = rep.pass2_ran ? 1 : 0;
      out_report->objects_examined = rep.objects_examined;
      out_report->locks_found = rep.locks_found;
      out_report->locks_resolved = rep.locks_resolved;
      out_report->locks_unresolved = rep.locks_unresolved;
      out_report->objects_collected = rep.objects_collected;
      out_report->objects_not_percolator = rep.objects_not_percolator;
      out_report->objects_removed = rep.objects_removed;
      out_report->objects_kept_foreign = rep.objects_kept_foreign;
      out_report->keys_examined = rep.keys_examined;
      out_report->keys_locked = rep.keys_locked;
      out_report->versions_removed = rep.versions_removed;
      out_report->data_removed = rep.data_removed;
      out_report->objects_failed = rep.objects_failed;
      out_report->objects_kept_recent = rep.objects_kept_recent;
    }
    return r;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_sync_object_max_ts(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid) {
  if (!client || !pool || !oid) return -EINVAL;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    return h->client->sync_object_max_ts(pool, oid);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_begin(
    rados_percolator_client_t client,
    const rados_percolator_txn_options_t* opts,
    rados_percolator_txn_t* out_txn) {
  if (!client || !out_txn) return -EINVAL;
  *out_txn = nullptr;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    rados::percolator::TxnOptions topts;
    if (opts) {
      if (opts->struct_size != 0 && opts->struct_size != sizeof(*opts)) {
        return -EINVAL;
      }
      topts.use_async_commit = (opts->disable_async_commit == 0);
      topts.allow_one_pc = (opts->disable_one_pc == 0);
      topts.read_only = (opts->read_only != 0);
      topts.ttl_ms = opts->ttl_ms;
      topts.explicit_start_ts = opts->explicit_start_ts;
    }
    auto th = std::make_unique<CTxnHandle>();
    int r = h->client->begin(th->txn, topts);
    if (r < 0) return r;
    *out_txn = th.release();
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_txn_destroy(rados_percolator_txn_t txn) {
  if (!txn) return;
  try {
    delete static_cast<CTxnHandle*>(txn);
  } catch (...) {
  }
}

uint64_t rados_percolator_txn_start_ts(rados_percolator_txn_t txn) {
  if (!txn) return 0;
  try {
    return static_cast<CTxnHandle*>(txn)->txn->start_ts();
  } catch (...) {
    return 0;
  }
}

int rados_percolator_txn_get(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    char** out_val,
    size_t* out_val_len,
    int* out_found) {
  if (!txn || !pool || !oid || !key || !out_val || !out_found) return -EINVAL;
  *out_val = nullptr;
  if (out_val_len) *out_val_len = 0;
  *out_found = 0;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    ceph::bufferlist val;
    bool found = false;
    int r = th->txn->get(pool, oid, key, val, found, nullptr);
    if (r < 0) return r;
    if (found) {
      int cr = copy_bl_to_malloc(val, out_val, out_val_len);
      if (cr < 0) return cr;
      *out_found = 1;
    }
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_put(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    const char* val,
    size_t val_len,
    uint8_t assert_mode) {
  if (!txn || !pool || !oid || !key || (val_len > 0 && !val)) return -EINVAL;
  if (val_len > cls::percolator::kMaxValueLen) return -EFBIG;
  rados::percolator::AssertMode am = rados::percolator::AssertMode::NONE;
  if (!from_c_assert(assert_mode, am)) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    ceph::bufferlist bl;
    if (val_len > 0) {
      bl.append(val, static_cast<unsigned>(val_len));
    }
    return th->txn->put(pool, oid, key, std::move(bl), am);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_add(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    int64_t delta) {
  if (!txn || !pool || !oid || !key) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    return th->txn->add(pool, oid, key, delta);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_add_result(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    int64_t* out_value) {
  if (!txn || !pool || !oid || !key || !out_value) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    int64_t v = 0;
    int r = th->txn->add_result(pool, oid, key, v);
    if (r == 0) *out_value = v;
    return r;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_add_vec(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    const int64_t* delta,
    size_t n) {
  if (!txn || !pool || !oid || !key || (n > 0 && !delta)) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    return th->txn->add_vec(pool, oid, key, std::vector<int64_t>(delta, delta + n));
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_add_result_vec(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    int64_t* out_values,
    size_t cap,
    size_t* out_n) {
  if (!txn || !pool || !oid || !key || !out_n || (cap > 0 && !out_values)) return -EINVAL;
  *out_n = 0;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    std::vector<int64_t> v;
    int r = th->txn->add_result_vec(pool, oid, key, v);
    if (r < 0) return r;
    *out_n = v.size();
    if (v.size() > cap) return -ERANGE;
    std::copy(v.begin(), v.end(), out_values);
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_append(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* seq_key,
    const char* prefix,
    const char* trim_key,
    const char* val,
    size_t val_len) {
  if (!txn || !pool || !oid || !seq_key || !prefix || (val_len > 0 && !val)) return -EINVAL;
  if (val_len > cls::percolator::kMaxValueLen) return -EFBIG;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    ceph::bufferlist bl;
    if (val_len > 0) bl.append(val, static_cast<unsigned>(val_len));
    return th->txn->append(pool, oid, seq_key, prefix, std::move(bl),
                           trim_key ? std::string(trim_key) : std::string());
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_append_result(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* seq_key,
    uint64_t* out_first,
    uint32_t* out_count) {
  if (!txn || !pool || !oid || !seq_key || !out_first || !out_count) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    uint64_t first = 0;
    uint32_t count = 0;
    int r = th->txn->append_result(pool, oid, seq_key, first, count);
    if (r == 0) {
      *out_first = first;
      *out_count = count;
    }
    return r;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_log_list_free(char** vals, size_t* lens, size_t n) {
  if (vals) {
    for (size_t i = 0; i < n; ++i) std::free(vals[i]);
  }
  std::free(vals);
  std::free(lens);
}

int rados_percolator_txn_log_list(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* seq_key,
    uint64_t after,
    uint32_t max_items,
    char*** out_vals,
    size_t** out_lens,
    size_t* out_n,
    uint64_t* out_first,
    uint64_t* out_last,
    uint64_t* out_trimmed_through,
    int* out_more) {
  if (!txn || !pool || !oid || !seq_key || !out_vals || !out_lens || !out_n || !out_first ||
      !out_last || !out_trimmed_through) {
    return -EINVAL;
  }
  *out_vals = nullptr;
  *out_lens = nullptr;
  *out_n = 0;
  *out_first = 0;
  *out_last = 0;
  *out_trimmed_through = 0;
  if (out_more) *out_more = 0;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    std::vector<rados::percolator::LogEntry> entries;
    uint64_t last = 0, trimmed = 0;
    bool more = false;
    int r = th->txn->log_list(pool, oid, seq_key, after, max_items, entries, last, trimmed,
                              &more);
    if (r < 0) return r;
    const size_t n = entries.size();
    char** vals = nullptr;
    size_t* lens = nullptr;
    if (n > 0) {
      vals = static_cast<char**>(std::calloc(n, sizeof(char*)));
      lens = static_cast<size_t*>(std::calloc(n, sizeof(size_t)));
      if (!vals || !lens) {
        std::free(vals);
        std::free(lens);
        return -ENOMEM;
      }
      for (size_t i = 0; i < n; ++i) {
        int cr = copy_bl_to_malloc(entries[i].value, &vals[i], &lens[i]);
        if (cr < 0) {
          rados_percolator_log_list_free(vals, lens, n);
          return cr;
        }
      }
      *out_first = entries[0].seq;
    }
    *out_vals = vals;
    *out_lens = lens;
    *out_n = n;
    *out_last = last;
    *out_trimmed_through = trimmed;
    if (out_more) *out_more = more ? 1 : 0;
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_log_trim(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* seq_key,
    uint64_t through) {
  if (!txn || !pool || !oid || !seq_key) return -EINVAL;
  try {
    return static_cast<CTxnHandle*>(txn)->txn->log_trim(pool, oid, seq_key, through);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_del(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key,
    uint8_t assert_mode) {
  if (!txn || !pool || !oid || !key) return -EINVAL;
  rados::percolator::AssertMode am = rados::percolator::AssertMode::NONE;
  if (!from_c_assert(assert_mode, am)) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    return th->txn->del(pool, oid, key, am);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_lock_key(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* key) {
  if (!txn || !pool || !oid || !key) return -EINVAL;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    return th->txn->lock_key(pool, oid, key);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_commit(rados_percolator_txn_t txn) {
  if (!txn) return -EINVAL;
  try {
    return static_cast<CTxnHandle*>(txn)->txn->commit();
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_txn_abort(rados_percolator_txn_t txn) {
  if (!txn) return;
  try {
    static_cast<CTxnHandle*>(txn)->txn->abort();
  } catch (...) {
  }
}

int rados_percolator_txn_get_stats(
    rados_percolator_txn_t txn,
    rados_percolator_txn_stats_t* out_stats) {
  if (!txn || !out_stats) return -EINVAL;
  try {
    const auto& s = static_cast<CTxnHandle*>(txn)->txn->stats();
    const uint32_t caller_sz = out_stats->struct_size;
    if (caller_sz != 0 && caller_sz < sizeof(uint32_t)) {
      return -EINVAL;
    }
    rados_percolator_txn_stats_t full{};
    const size_t copy_sz =
        (caller_sz == 0) ? sizeof(full)
                         : std::min<size_t>(caller_sz, sizeof(full));
    full.struct_size = static_cast<uint32_t>(copy_sz);
    full.start_ts = s.start_ts;
    full.commit_ts = s.commit_ts;
    full.used_one_pc = s.used_one_pc ? 1 : 0;
    full.used_async_commit = s.used_async_commit ? 1 : 0;
    full.fell_back_2pc = s.fell_back_2pc ? 1 : 0;
    full.read_only = s.read_only ? 1 : 0;
    full.outcome = static_cast<uint8_t>(s.outcome);
    full.locks_resolved = s.locks_resolved;
    std::memcpy(out_stats, &full, copy_sz);
    return 0;
  } catch (...) {
    return -EIO;
  }
}

int rados_percolator_txn_scan_page(
    rados_percolator_txn_t txn,
    const char* pool,
    const char* oid,
    const char* prefix,
    const char* start_after,
    uint32_t max_items,
    rados_percolator_scan_item_t** out_items,
    size_t* out_count,
    int* out_truncated,
    char** out_next_start_after) {
  if (!txn || !pool || !oid || !prefix || !out_items || !out_count) return -EINVAL;
  *out_items = nullptr;
  *out_count = 0;
  if (out_truncated) *out_truncated = 0;
  if (out_next_start_after) *out_next_start_after = nullptr;
  try {
    auto* th = static_cast<CTxnHandle*>(txn);
    rados::percolator::ScanOptions opts;
    if (start_after) opts.start_after = start_after;
    opts.max_items = max_items;
    std::map<std::string, ceph::bufferlist> items;
    rados::percolator::ScanResult res;
    int r = th->txn->scan_page(pool, oid, prefix, items, opts, &res);
    if (r < 0) return r;
    if (!items.empty()) {
      auto* arr = static_cast<rados_percolator_scan_item_t*>(
          std::calloc(items.size(), sizeof(rados_percolator_scan_item_t)));
      if (!arr) return -ENOMEM;
      size_t i = 0;
      for (const auto& [k, v] : items) {
        arr[i].key = static_cast<char*>(std::malloc(k.size() + 1));
        if (!arr[i].key) {
          rados_percolator_free_scan_items(arr, i);
          return -ENOMEM;
        }
        std::memcpy(arr[i].key, k.data(), k.size());
        arr[i].key[k.size()] = '\0';
        arr[i].key_len = k.size();
        int cr = copy_bl_to_malloc(v, &arr[i].val, &arr[i].val_len);
        if (cr < 0) {
          std::free(arr[i].key);
          rados_percolator_free_scan_items(arr, i);
          return cr;
        }
        ++i;
      }
      *out_items = arr;
      *out_count = i;
    }
    if (out_truncated) *out_truncated = res.truncated ? 1 : 0;
    if (out_next_start_after && !res.next_start_after.empty()) {
      char* nb = static_cast<char*>(std::malloc(res.next_start_after.size() + 1));
      if (!nb) {
        rados_percolator_free_scan_items(*out_items, *out_count);
        *out_items = nullptr;
        *out_count = 0;
        return -ENOMEM;
      }
      std::memcpy(nb, res.next_start_after.data(), res.next_start_after.size() + 1);
      *out_next_start_after = nb;
    }
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_free_scan_items(
    rados_percolator_scan_item_t* items,
    size_t count) {
  if (!items) return;
  for (size_t i = 0; i < count; ++i) {
    std::free(items[i].key);
    std::free(items[i].val);
  }
  std::free(items);
}

int rados_percolator_resolve_txn_status(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    const char* primary_key,
    uint64_t start_ts,
    uint8_t* out_outcome,
    uint64_t* out_commit_ts) {
  if (!client || !pool || !oid || !primary_key || start_ts == 0 || !out_outcome) {
    return -EINVAL;
  }
  try {
    auto* h = static_cast<CClientHandle*>(client);
    rados::percolator::TxnOutcome outcome = rados::percolator::TxnOutcome::UNKNOWN;
    int r = h->client->resolve_txn_status(pool, oid, primary_key, start_ts,
                                          outcome, out_commit_ts);
    if (r < 0) return r;
    *out_outcome = static_cast<uint8_t>(outcome);
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_free_versions(
    rados_percolator_version_t* versions,
    size_t count) {
  if (!versions) return;
  for (size_t i = 0; i < count; ++i) {
    std::free(versions[i].val);
  }
  std::free(versions);
}

int rados_percolator_get_versions(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    const char* key,
    uint64_t after_ts,
    uint64_t until_ts,
    uint32_t max_versions,
    rados_percolator_version_t** out_versions,
    size_t* out_count,
    int* out_has_more) {
  if (!client || !pool || !oid || !key || !out_versions || !out_count) {
    return -EINVAL;
  }
  *out_versions = nullptr;
  *out_count = 0;
  if (out_has_more) *out_has_more = 0;
  try {
    auto* h = static_cast<CClientHandle*>(client);
    std::vector<rados::percolator::KeyVersion> vers;
    bool has_more = false;
    int r = h->client->get_versions(pool, oid, key, after_ts, until_ts,
                                    max_versions, vers, &has_more);
    if (r < 0) return r;
    if (!vers.empty()) {
      auto* arr = static_cast<rados_percolator_version_t*>(
          std::calloc(vers.size(), sizeof(rados_percolator_version_t)));
      if (!arr) return -ENOMEM;
      for (size_t i = 0; i < vers.size(); ++i) {
        arr[i].commit_ts = vers[i].commit_ts;
        arr[i].is_delete = vers[i].is_delete ? 1 : 0;
        if (!vers[i].is_delete) {
          int cr = copy_bl_to_malloc(vers[i].value, &arr[i].val, &arr[i].val_len);
          if (cr < 0) {
            rados_percolator_free_versions(arr, i);
            return cr;
          }
        }
      }
      *out_versions = arr;
      *out_count = vers.size();
    }
    if (out_has_more) *out_has_more = has_more ? 1 : 0;
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_free_locks(
    rados_percolator_lock_info_t* locks,
    size_t count) {
  if (!locks) return;
  for (size_t i = 0; i < count; ++i) {
    std::free(locks[i].key);
    std::free(locks[i].primary_pool);
    std::free(locks[i].primary_oid);
    std::free(locks[i].primary_key);
  }
  std::free(locks);
}

int rados_percolator_scan_locks(
    rados_percolator_client_t client,
    const char* pool,
    const char* oid,
    uint64_t read_ts,
    const char* prefix,
    uint32_t max_locks,
    rados_percolator_lock_info_t** out_locks,
    size_t* out_count,
    int* out_truncated) {
  if (!client || !pool || !oid || read_ts == 0 || !out_locks || !out_count) {
    return -EINVAL;
  }
  *out_locks = nullptr;
  *out_count = 0;
  if (out_truncated) *out_truncated = 0;
  auto dup_str = [](const std::string& s) -> char* {
    char* p = static_cast<char*>(std::malloc(s.size() + 1));
    if (!p) return nullptr;
    if (!s.empty()) std::memcpy(p, s.data(), s.size());
    p[s.size()] = '\0';
    return p;
  };
  try {
    auto* h = static_cast<CClientHandle*>(client);
    std::vector<rados::percolator::LockInfo> locks;
    bool trunc = false;
    int r = h->client->scan_locks(pool, oid, read_ts, locks,
                                  prefix ? std::string(prefix) : std::string(),
                                  max_locks, &trunc);
    if (r < 0) return r;
    if (!locks.empty()) {
      auto* arr = static_cast<rados_percolator_lock_info_t*>(
          std::calloc(locks.size(), sizeof(rados_percolator_lock_info_t)));
      if (!arr) return -ENOMEM;
      for (size_t i = 0; i < locks.size(); ++i) {
        arr[i].key = dup_str(locks[i].key);
        arr[i].key_len = locks[i].key.size();
        arr[i].start_ts = locks[i].start_ts;
        arr[i].min_commit_ts = locks[i].min_commit_ts;
        arr[i].ttl_ms = locks[i].ttl_ms;
        arr[i].created_ms = locks[i].created_ms;
        arr[i].lock_type = locks[i].lock_type;
        arr[i].use_async_commit = locks[i].use_async_commit ? 1 : 0;
        arr[i].primary_pool = dup_str(locks[i].primary_pool);
        arr[i].primary_oid = dup_str(locks[i].primary_oid);
        arr[i].primary_key = dup_str(locks[i].primary_key);
        if (!arr[i].key || !arr[i].primary_pool || !arr[i].primary_oid ||
            !arr[i].primary_key) {
          rados_percolator_free_locks(arr, i + 1);
          return -ENOMEM;
        }
      }
      *out_locks = arr;
      *out_count = locks.size();
    }
    if (out_truncated) *out_truncated = trunc ? 1 : 0;
    return 0;
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

void rados_percolator_free_buf(char* buf) {
  std::free(buf);
}

} // extern "C"
