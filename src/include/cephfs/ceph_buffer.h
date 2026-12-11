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

#ifndef CEPH_CEPH_BUFFER_H
#define CEPH_CEPH_BUFFER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/uio.h>

#ifdef __cplusplus
extern "C" {
#endif

struct ceph_mount_info;
struct Fh;

/**
 * Opaque handle owning a ceph::bufferlist.
 *
 * Ownership / lifetime:
 * - create / alloc / async_read completion: caller owns the handle and must
 *   call ceph_bufferlist_put() when done (e.g. after socket send), unless the
 *   handle was consumed by ceph_ll_async_write.
 * - ceph_ll_async_write: always consumes @p data when @p data != NULL,
 *   including on every error return from the call. Do not put after calling
 *   (success or failure). A NULL @p data returns -EINVAL and is not owned.
 *   An empty payload is accepted: submit returns 0 and the completion
 *   callback reports 0 bytes written (write(2)-like), same as other
 *   async_write validation errors delivered via callback.
 * - ceph_bufferlist_to_iovec(): fills iovec views into the handle's pages;
 *   the handle must outlive use of those iovecs (no byte copy). Views are
 *   writable so the caller may readv/memcpy the NFS payload into alloc'd
 *   pages before submit.
 *
 * WRITE path for Ganesha ZC: @c ceph_bufferlist_alloc for Ceph-owned
 * page-aligned pages, fill via to_iovec, then ceph_ll_async_write.
 *
 * This is the C surface for zero-copy I/O (Filer → Objecter).
 */
typedef struct ceph_bufferlist ceph_bufferlist;

ceph_bufferlist* ceph_bufferlist_create(void);
void ceph_bufferlist_put(ceph_bufferlist* bl);
size_t ceph_bufferlist_length(const ceph_bufferlist* bl);

/**
 * Map bufferlist segments into @p iov without copying bytes.
 * @return iovec count on success, 0 if empty, or -errno (-ERANGE if more
 *         non-empty segments than @p max_iov).
 */
int ceph_bufferlist_to_iovec(const ceph_bufferlist* bl, struct iovec* iov,
                             int max_iov);

/**
 * Page-aligned Ceph-owned buffers (ceph::ZeroCopyClient::alloc_buffers).
 * Preferred source for upper-layer WRITE: FSAL/ntirpc readv into these
 * pages, then ceph_ll_async_write consumes the handle.
 * Returns NULL if @p len cannot be represented in a single buffer::raw
 * (length greater than UINT_MAX, e.g. 4 GiB on 32-bit unsigned platforms).
 */
ceph_bufferlist* ceph_bufferlist_alloc(size_t len);

/**
 * Completion for @c ceph_ll_async_read / @c ceph_ll_async_write.
 *
 * @p c must remain valid until @c cb runs: the submit path captures the
 * pointer. @c cb runs on an internal libcephfs thread dedicated to ZeroCopy
 * user completions (not an OSD messenger worker). At most one callback runs
 * at a time on that thread; completions are not ordered with submit order.
 *
 * From @c cb the caller may invoke further @c ceph_ll_async_read /
 * @c ceph_ll_async_write (and other libcephfs calls that may wait for caps
 * or the MDS). Do not block indefinitely on work that itself needs this
 * same callback thread to make progress.
 *
 * Layout: @c reserved exists so future fields can grow without breaking the
 * ABI. Callers must set @c reserved to zero.
 */
struct ceph_io_completion {
  void (*cb)(int64_t result, ceph_bufferlist* data, void* priv);
  void* priv;
  uint64_t reserved;
};

/** Flags for @c ceph_ll_async_read (@p flags). */
enum {
  /**
   * Do not wait on the MDS during submit; return -EAGAIN instead (like
   * @c RWF_NOWAIT). Reserved: not implemented yet (returns -EOPNOTSUPP).
   */
  CEPH_LL_READ_NOWAIT = (1 << 0),
};

/** Flags for @c ceph_ll_async_write (@p flags). */
enum {
  /** Flush file data (and metadata) after the write completes. */
  CEPH_LL_WRITE_FSYNC = (1 << 0),
  /**
   * With @c CEPH_LL_WRITE_FSYNC, flush data only (skip metadata wait).
   * Ignored if @c CEPH_LL_WRITE_FSYNC is not set.
   */
  CEPH_LL_WRITE_SYNCDATAONLY = (1 << 1),
  /**
   * Do not wait on the MDS during submit; return -EAGAIN instead (like
   * @c RWF_NOWAIT). Reserved: not implemented yet (returns -EOPNOTSUPP).
   */
  CEPH_LL_WRITE_NOWAIT = (1 << 2),
};

/** Known @c ceph_ll_async_read flag bits; other bits are rejected. */
#define CEPH_LL_READ_FLAGS_MASK (CEPH_LL_READ_NOWAIT)

/** Known @c ceph_ll_async_write flag bits; other bits are rejected. */
#define CEPH_LL_WRITE_FLAGS_MASK \
  (CEPH_LL_WRITE_FSYNC | CEPH_LL_WRITE_SYNCDATAONLY | CEPH_LL_WRITE_NOWAIT)

/**
 * Zero-copy async read/write (ceph::ZeroCopyClient, Filer → Objecter only).
 *
 * Requires @c client_oc=false on the mount: returns -EOPNOTSUPP when object
 * cache is enabled (the default). Presence of this API is advertised by
 * @c LIBCEPHFS_VER_MINOR >= 2 (see libcephfs.h)
 *
 * Bufferlists at this API are plaintext. On FSCrypt-enabled inodes the client
 * encrypts/decrypts internally (buffer copies); callers still put/fill
 * plaintext handles as usual. Concurrent async writes to one encrypted inode
 * are serialized in the client so FSCrypt read-modify-write of a block cannot
 * lose slices; plaintext ZC writes remain concurrent.
 *
 * Submit is asynchronous with respect to OSD data I/O, but the call itself
 * may block waiting for capabilities or for the MDS before returning — same
 * as @c ceph_ll_nonblocking_readv_writev(). An MDS failover, or a client that
 * does not release caps until eviction, can stall the submitter (e.g. a
 * Ganesha worker) for a long time. @c CEPH_LL_READ_NOWAIT /
 * @c CEPH_LL_WRITE_NOWAIT are reserved so a future submit can return -EAGAIN
 * instead of waiting; they are not implemented yet (-EOPNOTSUPP).
 *
 * Completions: @p c must stay valid until @c cb runs. @c cb runs on an
 * internal libcephfs thread (see @c ceph_io_completion); it may call further
 * async I/O / libcephfs APIs that wait for caps. At most one callback runs at
 * a time; completions are not ordered with submit order.
 *
 * Flow control: nothing in libcephfs blocks the submit path on Objecter
 * budget or otherwise caps outstanding ZC I/O. The caller must limit
 * in-flight operations.
 *
 * @p flags: bitwise-OR of the matching @c CEPH_LL_READ_* /
 * @c CEPH_LL_WRITE_* bits. Unknown bits return -EINVAL.
 *
 * async_read: on success with a non-empty payload, @c cb receives an owned
 * @p data handle (put after use). For a successful 0-byte read (EOF / zero
 * length), @p data is NULL — there is no handle to put. On error, @p data is
 * also NULL.
 * async_write: always consumes @p data when non-NULL (every return path).
 * Write @c cb always receives @p data == NULL.
 */
int ceph_ll_async_read(struct ceph_mount_info* cmount, struct Fh* fh,
                       uint64_t off, uint64_t len, int flags,
                       struct ceph_io_completion* c);
int ceph_ll_async_write(struct ceph_mount_info* cmount, struct Fh* fh,
                        uint64_t off, ceph_bufferlist* data, int flags,
                        struct ceph_io_completion* c);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_CEPH_BUFFER_H */
