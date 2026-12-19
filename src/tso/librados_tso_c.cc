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

#include "rados/librados_tso.h"
#include "rados/librados_tso.hpp"

#include <errno.h>
#include <new>

namespace rados::tso::detail {
void* create_c_client_impl(rados_t cluster, ClientConfig cfg);
void destroy_c_client_impl(void* handle);
int c_alloc_ts(void* handle, uint64_t min_ts, uint64_t* out_ts);
int c_alloc_ts_batch(void* handle,
                     uint32_t batch_size,
                     uint64_t min_ts,
                     uint64_t* out_base_ts,
                     uint32_t* out_count,
                     uint64_t* out_epoch);
int c_alloc_read_ts(void* handle, uint64_t min_ts, uint64_t* out_ts);
int c_alloc_seq(void* handle, uint32_t batch_size, uint64_t* out_base_seq, uint64_t* out_epoch);
} // namespace rados::tso::detail

extern "C" {

int rados_tso_client_create(rados_t cluster,
                            const char* domain,
                            rados_tso_client_t* out_client) {
  rados_tso_client_options_t opts{};
  opts.domain = domain;
  opts.transport = RADOS_TSO_TRANSPORT_UDP;
  return rados_tso_client_create_with_options(cluster, &opts, out_client);
}

int rados_tso_client_create_with_options(rados_t cluster,
                                         const rados_tso_client_options_t* opts,
                                         rados_tso_client_t* out_client) {
  if (!cluster || !out_client) {
    return -EINVAL;
  }
  try {
    rados::tso::ClientConfig cfg;
    if (opts) {
      if (opts->domain && opts->domain[0] != '\0') {
        cfg.domain = opts->domain;
      }
      cfg.transport = (opts->transport == RADOS_TSO_TRANSPORT_TCP)
                          ? rados::tso::Transport::TCP
                          : rados::tso::Transport::UDP;
      if (opts->failover_timeout_ms > 0) {
        cfg.failover_timeout_ms = opts->failover_timeout_ms;
      }
      if (opts->rpc_timeout_ms > 0) {
        cfg.rpc_timeout_ms = opts->rpc_timeout_ms;
      }
    }
    *out_client = rados::tso::detail::create_c_client_impl(cluster, std::move(cfg));
    return (*out_client != nullptr) ? 0 : -ENOMEM;
  } catch (const std::bad_alloc&) {
    *out_client = nullptr;
    return -ENOMEM;
  } catch (...) {
    *out_client = nullptr;
    return -EIO;
  }
}

void rados_tso_client_destroy(rados_tso_client_t client) {
  if (!client) return;
  try {
    rados::tso::detail::destroy_c_client_impl(client);
  } catch (...) {
  }
}

int rados_tso_alloc_ts(rados_tso_client_t client,
                       uint64_t min_ts,
                       uint64_t* out_ts) {
  if (!client || !out_ts) return -EINVAL;
  try {
    return rados::tso::detail::c_alloc_ts(client, min_ts, out_ts);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_tso_alloc_ts_batch(rados_tso_client_t client,
                             uint32_t batch_size,
                             uint64_t min_ts,
                             uint64_t* out_base_ts,
                             uint32_t* out_count,
                             uint64_t* out_epoch) {
  if (!client || !out_base_ts || !out_count) return -EINVAL;
  try {
    return rados::tso::detail::c_alloc_ts_batch(
        client, batch_size, min_ts, out_base_ts, out_count, out_epoch);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_tso_alloc_read_ts(rados_tso_client_t client,
                            uint64_t min_ts,
                            uint64_t* out_ts) {
  if (!client || !out_ts) return -EINVAL;
  try {
    return rados::tso::detail::c_alloc_read_ts(client, min_ts, out_ts);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

int rados_tso_alloc_seq(rados_tso_client_t client,
                        uint32_t batch_size,
                        uint64_t* out_base_seq,
                        uint64_t* out_epoch) {
  if (!client || !out_base_seq) return -EINVAL;
  try {
    return rados::tso::detail::c_alloc_seq(client, batch_size, out_base_seq, out_epoch);
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  } catch (...) {
    return -EIO;
  }
}

} // extern "C"
