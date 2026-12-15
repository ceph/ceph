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

#ifndef CEPH_LIBRADOS_TSO_H
#define CEPH_LIBRADOS_TSO_H

#include <stdint.h>

#include "rados/librados.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef void *rados_tso_client_t;

#define RADOS_TSO_TRANSPORT_UDP 0
#define RADOS_TSO_TRANSPORT_TCP 1

typedef struct rados_tso_client_options {
  const char *domain;            /* NULL defaults to "default" */
  uint8_t transport;             /* RADOS_TSO_TRANSPORT_UDP or _TCP */
  uint64_t failover_timeout_ms;  /* 0 defaults to 30000 */
  uint64_t rpc_timeout_ms;       /* 0 defaults to 100 */
} rados_tso_client_options_t;

CEPH_RADOS_API int rados_tso_client_create(rados_t cluster,
                                           const char *domain,
                                           rados_tso_client_t *out_client);

CEPH_RADOS_API int rados_tso_client_create_with_options(
    rados_t cluster,
    const rados_tso_client_options_t *opts,
    rados_tso_client_t *out_client);

CEPH_RADOS_API void rados_tso_client_destroy(rados_tso_client_t client);

CEPH_RADOS_API int rados_tso_alloc_ts(rados_tso_client_t client,
                                      uint64_t min_ts,
                                      uint64_t *out_ts);

CEPH_RADOS_API int rados_tso_alloc_ts_batch(rados_tso_client_t client,
                                            uint32_t batch_size,
                                            uint64_t min_ts,
                                            uint64_t *out_base_ts,
                                            uint32_t *out_count,
                                            uint64_t *out_epoch);

CEPH_RADOS_API int rados_tso_alloc_read_ts(rados_tso_client_t client,
                                           uint64_t min_ts,
                                           uint64_t *out_ts);

CEPH_RADOS_API int rados_tso_alloc_seq(rados_tso_client_t client,
                                       uint32_t batch_size,
                                       uint64_t *out_base_seq,
                                       uint64_t *out_epoch);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_LIBRADOS_TSO_H */
