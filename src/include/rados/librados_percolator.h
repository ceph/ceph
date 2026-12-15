// -*- mode:C; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_LIBRADOS_PERCOLATOR_H
#define CEPH_LIBRADOS_PERCOLATOR_H

#include <stddef.h>
#include <stdint.h>

#include "rados/librados.h"
#include "rados/librados_tso.h"

#ifndef CEPH_RADOS_PERCOLATOR_API
#if defined(__GNUC__) && __GNUC__ >= 4
#define CEPH_RADOS_PERCOLATOR_API __attribute__((visibility("default")))
#else
#define CEPH_RADOS_PERCOLATOR_API
#endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef void *rados_percolator_client_t;
typedef void *rados_percolator_txn_t;

#define RADOS_PERCOLATOR_ASSERT_NONE       0
#define RADOS_PERCOLATOR_ASSERT_NOT_EXISTS 1
#define RADOS_PERCOLATOR_ASSERT_EXISTS     2

#define RADOS_PERCOLATOR_OUTCOME_COMMITTED 0
#define RADOS_PERCOLATOR_OUTCOME_ABORTED   1
#define RADOS_PERCOLATOR_OUTCOME_UNKNOWN   2

typedef struct rados_percolator_client_options {
  uint32_t struct_size;               /* 0 or sizeof(rados_percolator_client_options_t) */
  const char *tso_domain;             /* NULL defaults to "default" */
  uint8_t tso_transport;              /* RADOS_TSO_TRANSPORT_UDP or _TCP */
  uint64_t tso_failover_timeout_ms;   /* 0 defaults to 30000 */
  uint64_t tso_rpc_timeout_ms;        /* 0 defaults to 100 */
  uint64_t default_ttl_ms;            /* 0 defaults to 3000 */
  uint32_t max_lock_resolve_attempts; /* 0 defaults to 400 */
  uint32_t max_commit_ts_batch;       /* 0 defaults to 16 */
  uint8_t disable_async_commit;       /* 0 => enabled (default), 1 => disabled */
  uint8_t disable_one_pc;             /* 0 => enabled (default), 1 => disabled */
} rados_percolator_client_options_t;

typedef struct rados_percolator_txn_options {
  uint32_t struct_size;               /* 0 or sizeof(rados_percolator_txn_options_t) */
  uint8_t disable_async_commit;       /* 0 => inherit client default, 1 => force 2PC */
  uint8_t disable_one_pc;             /* 0 => inherit client default, 1 => disable 1PC */
  uint8_t read_only;                  /* 1 => read-only snapshot using alloc_read_ts() */
  uint64_t ttl_ms;                    /* 0 => client default */
  uint64_t explicit_start_ts;         /* 0 => allocate from librados-tso */
} rados_percolator_txn_options_t;

typedef struct rados_percolator_txn_stats {
  uint32_t struct_size;               /* populated by rados_percolator_txn_get_stats() */
  uint64_t start_ts;
  uint64_t commit_ts;
  uint8_t used_one_pc;
  uint8_t used_async_commit;
  uint8_t fell_back_2pc;
  uint8_t read_only;
  uint8_t outcome;                    /* RADOS_PERCOLATOR_OUTCOME_* */
  uint32_t locks_resolved;
} rados_percolator_txn_stats_t;

CEPH_RADOS_PERCOLATOR_API void rados_percolator_client_options_init(
    rados_percolator_client_options_t *opts);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_txn_options_init(
    rados_percolator_txn_options_t *opts);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_client_create(
    rados_t cluster,
    const rados_percolator_client_options_t *opts,
    rados_percolator_client_t *out_client);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_client_destroy(
    rados_percolator_client_t client);

/*
 * One-shot linearizable Snapshot Isolation read using alloc_read_ts().
 * When *out_found == 1, caller must release *out_val with rados_percolator_free_buf().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_snapshot_get(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    const char *key,
    char **out_val,
    size_t *out_val_len,
    int *out_found,
    uint64_t *out_read_ts);

/*
 * Resolve every lock on `oid` whose start_ts <= safe_point. This must succeed
 * on EVERY object transactions may have written before rados_percolator_gc()
 * is run at that safe point on any object; see Client::resolve_locks() in
 * librados_percolator.hpp. Returns -ETIMEDOUT while transactions at or below
 * the safe point are still running. out_resolved may be NULL.
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_resolve_locks(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    uint64_t safe_point,
    uint64_t *out_resolved);

/*
 * Collect the versions of `key` at or below safe_point. safe_point must be
 * older than every running transaction, and rados_percolator_resolve_locks()
 * must have been run first. The OSD refuses (-ERANGE) a safe point younger
 * than osd_percolator_max_txn_age + osd_percolator_gc_safety_margin.
 * Prefer rados_percolator_gc_run().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_gc(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    const char *key,
    uint64_t safe_point,
    uint32_t *out_removed_writes,
    uint32_t *out_removed_data);

typedef struct rados_percolator_gc_run_report {
  uint32_t struct_size;               /* populated by rados_percolator_gc_run() */
  uint64_t requested_safe_point;
  uint64_t effective_safe_point;      /* 0 if pass 2 did not run */
  uint8_t dry_run;
  uint8_t pass1_complete;
  uint8_t pass2_ran;
  uint64_t objects_examined;
  uint64_t locks_found;
  uint64_t locks_resolved;
  uint64_t locks_unresolved;
  uint64_t objects_collected;
  uint64_t objects_not_percolator;
  uint64_t objects_removed;
  uint64_t objects_kept_foreign;
  uint64_t keys_examined;
  uint64_t keys_locked;
  uint64_t versions_removed;
  uint64_t data_removed;
  uint64_t objects_failed;
  uint64_t objects_kept_recent;       /* emptied, removed by a later run */
} rados_percolator_gc_run_report_t;

/*
 * MVCC garbage collection of whole pools; see Client::gc_run() in
 * librados_percolator.hpp. `pools` MUST list every pool transactions may
 * span. safe_point 0 picks the newest one the OSDs accept. out_report may be
 * NULL. Returns -ERANGE if the OSDs refuse the safe point as too recent.
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_gc_run(
    rados_percolator_client_t client,
    const char *const *pools,
    size_t num_pools,
    uint64_t safe_point,
    int dry_run,
    rados_percolator_gc_run_report_t *out_report);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_sync_object_max_ts(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_begin(
    rados_percolator_client_t client,
    const rados_percolator_txn_options_t *opts,
    rados_percolator_txn_t *out_txn);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_txn_destroy(
    rados_percolator_txn_t txn);

CEPH_RADOS_PERCOLATOR_API uint64_t rados_percolator_txn_start_ts(
    rados_percolator_txn_t txn);

/*
 * Snapshot Isolation point read within a transaction (reads own buffered writes).
 * When *out_found == 1, caller must release *out_val with rados_percolator_free_buf().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_get(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    char **out_val,
    size_t *out_val_len,
    int *out_found);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_put(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    const char *val,
    size_t val_len,
    uint8_t assert_mode);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_del(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    uint8_t assert_mode);

/* Atomic add of a signed 64-bit counter; see rados::percolator::Txn::add(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_add(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    int64_t delta);

/* After a successful commit: the value the transaction's add() on the key
 * wrote; see rados::percolator::Txn::add_result(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_add_result(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    int64_t *out_value);

/* Vector add of n int64 elements (1 <= n <= 32); see
 * rados::percolator::Txn::add_vec(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_add_vec(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    const int64_t *delta,
    size_t n);

/* After a successful commit: the elements the transaction's add_vec() on the
 * key wrote, into out_values[0 .. cap); *out_n is set to the element count.
 * -ERANGE (with *out_n set) when cap is too small. See
 * rados::percolator::Txn::add_result_vec(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_add_result_vec(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key,
    int64_t *out_values,
    size_t cap,
    size_t *out_n);

/* Sequence log; see rados::percolator::Txn::append(). trim_key may be NULL
 * or "" (no trim key). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_append(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *seq_key,
    const char *prefix,
    const char *trim_key,
    const char *val,
    size_t val_len);

/* After a successful commit: first number and count of the entries the
 * transaction appended; see rados::percolator::Txn::append_result(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_append_result(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *seq_key,
    uint64_t *out_first,
    uint32_t *out_count);

/* Reads a log at the transaction's snapshot; see
 * rados::percolator::Txn::log_list(). Entries *out_first .. *out_first +
 * *out_n - 1; release the arrays with rados_percolator_log_list_free(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_log_list(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *seq_key,
    uint64_t after,
    uint32_t max_items,
    char ***out_vals,
    size_t **out_lens,
    size_t *out_n,
    uint64_t *out_first,
    uint64_t *out_last,
    uint64_t *out_trimmed_through,
    int *out_more);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_log_list_free(
    char **vals, size_t *lens, size_t n);

/* See rados::percolator::Txn::log_trim(). */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_log_trim(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *seq_key,
    uint64_t through);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_lock_key(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *key);

CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_commit(
    rados_percolator_txn_t txn);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_txn_abort(
    rados_percolator_txn_t txn);

/*
 * Retrieve transaction execution statistics. Callers should zero-initialize
 * *out_stats and set out_stats->struct_size = sizeof(*out_stats) (0 is treated
 * as the full current struct size).
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_get_stats(
    rados_percolator_txn_t txn,
    rados_percolator_txn_stats_t *out_stats);

typedef struct rados_percolator_scan_item {
  char *key;
  size_t key_len;
  char *val;
  size_t val_len;
} rados_percolator_scan_item_t;

/*
 * Paged Snapshot Isolation prefix scan within a transaction.
 * Caller must release returned items with rados_percolator_free_scan_items()
 * and *out_next_start_after (if non-NULL) with rados_percolator_free_buf().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_txn_scan_page(
    rados_percolator_txn_t txn,
    const char *pool,
    const char *oid,
    const char *prefix,
    const char *start_after,
    uint32_t max_items,
    rados_percolator_scan_item_t **out_items,
    size_t *out_count,
    int *out_truncated,
    char **out_next_start_after);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_free_scan_items(
    rados_percolator_scan_item_t *items,
    size_t count);

/*
 * Resolve final outcome (COMMITTED or ABORTED) of a transaction whose commit
 * returned RADOS_PERCOLATOR_OUTCOME_UNKNOWN.
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_resolve_txn_status(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    const char *primary_key,
    uint64_t start_ts,
    uint8_t *out_outcome,
    uint64_t *out_commit_ts);

typedef struct rados_percolator_version {
  uint64_t commit_ts;
  uint8_t is_delete;
  char *val;
  size_t val_len;
} rados_percolator_version_t;

/*
 * Return committed PUT/DELETE versions of `key` with commit_ts in
 * (after_ts, until_ts] in ascending commit_ts order. Release with
 * rados_percolator_free_versions().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_get_versions(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    const char *key,
    uint64_t after_ts,
    uint64_t until_ts,
    uint32_t max_versions,
    rados_percolator_version_t **out_versions,
    size_t *out_count,
    int *out_has_more);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_free_versions(
    rados_percolator_version_t *versions,
    size_t count);

typedef struct rados_percolator_lock_info {
  char *key;
  size_t key_len;
  uint64_t start_ts;
  uint64_t min_commit_ts;
  uint64_t ttl_ms;
  uint64_t created_ms;
  uint8_t lock_type;
  uint8_t use_async_commit;
  char *primary_pool;
  char *primary_oid;
  char *primary_key;
} rados_percolator_lock_info_t;

/*
 * List locks on `oid` with start_ts <= `read_ts` (optional `prefix` may be
 * NULL or ""). Raises the object's Concurrency Manager max_ts to `read_ts`
 * in the same OSD op. Release with rados_percolator_free_locks().
 */
CEPH_RADOS_PERCOLATOR_API int rados_percolator_scan_locks(
    rados_percolator_client_t client,
    const char *pool,
    const char *oid,
    uint64_t read_ts,
    const char *prefix,
    uint32_t max_locks,
    rados_percolator_lock_info_t **out_locks,
    size_t *out_count,
    int *out_truncated);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_free_locks(
    rados_percolator_lock_info_t *locks,
    size_t count);

CEPH_RADOS_PERCOLATOR_API void rados_percolator_free_buf(char *buf);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_LIBRADOS_PERCOLATOR_H */
