// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM Corporation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <sys/uio.h>

#include <cstdint>
#include <functional>

#include "include/buffer.h"
#include "include/fs_types.h"

class Client;
class Inode;
struct Fh;

namespace ceph {

/**
 * Result of a zero-copy ZeroCopyClient I/O completion.
 *
 * Ownership:
 * - On a successful read, @c data holds Ceph @c bufferlist pages (typically
 *   from Objecter). The caller owns @c data after the callback returns and
 *   must keep it alive for as long as any @c iovec view into it is used
 *   (e.g. until NFS/XDR send completes). Dropping the last @c bufferlist
 *   releases the underlying @c buffer::raw pages.
 * - On write completion, @c data is empty; write payload ownership was
 *   transferred into ZeroCopyClient at submit (see async_write).
 */
struct IoResult {
  int64_t result = 0; ///< bytes transferred, or -errno
  bufferlist data; ///< read payload; empty on write
};

/**
 * User I/O completion. Always delivered on Client::zerocopy_finisher — never
 * invoked inline on an OSD messenger worker or on objecter_finisher (so a
 * callback may call back into libcephfs / wait for caps without stalling
 * Objecter write completions that drop Fw/Fb).
 */
using IoCallback = std::function<void(IoResult&&)>;

/**
 * Zero-copy async CephFS data plane (Ganesha-oriented).
 *
 * This API uses @c ceph::bufferlist as the unit of payload ownership. It does
 * not extend @c ceph_ll_io_info with zerocopy/release fields; callers that need
 * a C ABI should use the opaque @c ceph_bufferlist helpers in ceph_buffer.h.
 *
 * Data path is Filer → Objecter only by design. When @c client_oc is enabled
 * (the default), @c async_read / @c async_write return @c -EOPNOTSUPP so ZC
 * cannot race classic ll I/O on the same mount. Callers (e.g. Ganesha) must
 * disable @c client_oc for the ZC mount.
 *
 * FSCrypt: the API is always plaintext. On encrypted inodes, @c async_write
 * runs WriteEncMgr RMW + @c encrypt_bl (allocates a ciphertext bufferlist —
 * a copy) before Filer; @c async_read expands to FSCrypt block bounds, reads
 * ciphertext, then @c decrypt_bl into one page-aligned plaintext buffer
 * before the user callback.
 * Concurrent @c async_write calls on one encrypted inode are serialized so
 * overlapping block RMWs cannot drop updates; plaintext writes stay concurrent.
 *
 * Write ownership rule: @c async_write consumes the caller's @c bufferlist at
 * submit (including empty payloads, which complete as 0 via the callback).
 * Use @c alloc_buffers for Ceph-owned pages the FSAL fills before submit.
 */
class ZeroCopyClient {
public:
  explicit ZeroCopyClient(Client* client);

  Client* get_client() const { return client; }

  /**
   * Page-aligned Ceph-owned buffers for upper-layer WRITE.
   * Caller fills via @c bufferlist_to_iovec (writable views), then passes the
   * list to @c async_write which consumes it. Single contiguous page-aligned
   * ptr so FSAL can map with one iovec under IOV_MAX.
   * Returns an empty list if @p len exceeds what @c buffer::create_page_aligned
   * can represent (@c unsigned max).
   */
  static bufferlist alloc_buffers(size_t len);

  /**
   * Fill @p iov with views into @p bl segments (no byte copy).
   * @return number of iovecs written, 0 if @p bl is empty, or -ERANGE if
   *         @p bl has more non-empty segments than @p max_iov.
   * @p bl must outlive use of @p iov.
   */
  static int bufferlist_to_iovec(const bufferlist& bl, struct iovec* iov,
                                 int max_iov);

  /// Async read: on success, callback receives owned @c IoResult::data.
  int async_read(Fh* fh, uint64_t off, uint64_t len, IoCallback cb);

  /// Async write: consumes @p data at submit (empty → callback with 0).
  int async_write(Fh* fh, uint64_t off, bufferlist data, IoCallback cb,
                  bool fsync = false, bool syncdataonly = false);

  /// Sync wrappers for tests / non-async embeds (not the Ganesha hot path).
  int64_t read(Fh* fh, uint64_t off, uint64_t len, bufferlist* out);
  int64_t write(Fh* fh, uint64_t off, bufferlist data, bool fsync = false);

private:
  friend class C_ZC_Read;
  friend class C_ZC_Write;
  friend class C_ZC_Fsync;

  Client* client;

  /// Deliver @p cb on objecter_finisher (never store ZeroCopyClient* in I/O ctxs —
  /// callers often construct a stack ZeroCopyClient for a single submit).
  static void queue_user_cb(Client* clnt, IoCallback cb, int64_t result,
                            bufferlist data);

  /// Refresh inline_data attr if unknown; -EOPNOTSUPP when still inlined.
  static int reject_if_inline_data(Client* client, Inode* in, Fh* fh);

  /// Shared write submit. FSCrypt serialization uses Client::fscrypt_write_gates
  /// inside WriteEncMgr::read_modify_write() after get_caps() (same order as
  /// classic), so ZeroCopy and classic writers cannot ABBA-deadlock on a revoke.
  static int async_write_submit(Client* client, Fh* fh, uint64_t off,
                                bufferlist data, IoCallback cb, bool fsync,
                                bool syncdataonly);
};

} // namespace ceph
