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

#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/ceph_json.h"
#include "gtest/gtest.h"
#include "include/cephfs/ceph_buffer.h"
#include "include/cephfs/libcephfs.h"
#include "include/compat.h"

namespace {

struct ZcWait {
  std::mutex mtx;
  std::condition_variable cv;
  bool done = false;
  int64_t result = 0;
  ceph_bufferlist* data = nullptr;

  void reset()
  {
    done = false;
    result = 0;
    data = nullptr;
  }

  int64_t wait()
  {
    std::unique_lock lock(mtx);
    cv.wait(lock, [this] { return done; });
    return result;
  }

  // Returns true if the completion arrived before @p timeout.
  bool wait_for(std::chrono::milliseconds timeout)
  {
    std::unique_lock lock(mtx);
    return cv.wait_for(lock, timeout, [this] { return done; });
  }
};

void zc_io_cb(int64_t result, ceph_bufferlist* data, void* priv)
{
  auto* w = static_cast<ZcWait*>(priv);
  std::lock_guard lock(w->mtx);
  w->result = result;
  w->data = data;
  w->done = true;
  w->cv.notify_one();
}

// ZC refuses client_oc; disable before mount (matches Ganesha / cephfs-tool).
void zc_mount(struct ceph_mount_info** cmount)
{
  ASSERT_EQ(0, ceph_create(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_set(*cmount, "client_oc", "false"));
  ASSERT_EQ(0, ceph_mount(*cmount, "/"));
}

uint64_t zc_client_rdops(struct ceph_mount_info* cmount)
{
  char* perf_dump = nullptr;
  int len = ceph_get_perf_counters(cmount, &perf_dump);
  EXPECT_GT(len, 0);
  if (len <= 0) {
    return 0;
  }
  JSONParser jp;
  EXPECT_TRUE(jp.parse(perf_dump, len));
  uint64_t rdops = 0;
  JSONDecoder::decode_json("rdops", rdops, jp.find_obj("client"));
  free(perf_dump);
  return rdops;
}

} // namespace

TEST(LibCephFS, ZeroCopyLibcephfsVersion)
{
  // Callers detect the ZC C API via LIBCEPHFS_VER_* (not a runtime probe).
  // MINOR 2: Filer-only ZC
  EXPECT_GE(LIBCEPHFS_VER_MAJOR, 11);
  EXPECT_GE(LIBCEPHFS_VER_MINOR, 2);
}

TEST(LibCephFS, ZeroCopyAllocRejectsOversize)
{
  // buffer::create_page_aligned takes unsigned; 4 GiB must not abort — NULL.
  constexpr size_t oversize = static_cast<size_t>(1) << 32;
  if (oversize <= static_cast<size_t>(~0u)) {
    GTEST_SKIP() << "unsigned is wide enough to hold 4 GiB";
  }
  EXPECT_EQ(nullptr, ceph_bufferlist_alloc(oversize));
}

TEST(LibCephFS, ZeroCopyAsyncRoundTrip)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_async_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t len = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  ASSERT_EQ(len, ceph_bufferlist_length(wbl));

  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  std::memset(wiov[0].iov_base, 0x3c, len);
  std::string expected(static_cast<char*>(wiov[0].iov_base), len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  // handle consumed at submit
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());
  EXPECT_EQ(nullptr, wwait.data);

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  ASSERT_NE(nullptr, rwait.data);
  ASSERT_EQ(len, ceph_bufferlist_length(rwait.data));

  struct iovec riov[8];
  int niov = ceph_bufferlist_to_iovec(rwait.data, riov, 8);
  ASSERT_GT(niov, 0);
  size_t pos = 0;
  for (int i = 0; i < niov; ++i) {
    ASSERT_LE(pos + riov[i].iov_len, len);
    EXPECT_EQ(0, std::memcmp(expected.data() + pos, riov[i].iov_base,
                             riov[i].iov_len));
    pos += riov[i].iov_len;
  }
  EXPECT_EQ(len, pos);
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, ZeroCopyAsyncReadUpdatesRdops)
{
  // ZC reads must bump the same counters as C_Read_Finisher::finish_io so
  // ceph fs top / client rdops count Ganesha ZC traffic.
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_rdops_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t len = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  std::memset(wiov[0].iov_base, 0x5a, len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());

  const uint64_t rdops_before = zc_client_rdops(cmount);

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  ASSERT_NE(nullptr, rwait.data);
  ceph_bufferlist_put(rwait.data);

  EXPECT_EQ(rdops_before + 1, zc_client_rdops(cmount));

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, ZeroCopyAsyncReadSeesWriterExtension)
{
  // batrick: without Fs, async_read must not clamp to a stale cached size.
  // A writes 4096 and keeps the file open; B appends 4096 at offset 4096 and
  // fsyncs. A's ZC reads past the old EOF must return the new data (same as
  // classic ll_read / C_Read_Sync_NonBlocking short-read + getattr).
  struct ceph_mount_info* cmount_a = nullptr;
  struct ceph_mount_info* cmount_b = nullptr;
  zc_mount(&cmount_a);
  zc_mount(&cmount_b);

  UserPerm* perms_a = ceph_mount_perms(cmount_a);
  UserPerm* perms_b = ceph_mount_perms(cmount_b);
  Inode* root_a = nullptr;
  Inode* root_b = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_a, &root_a));
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_b, &root_b));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_stale_size_%u", getpid());

  Inode* file_a = nullptr;
  Fh* fh_a = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount_a, root_a, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file_a, &fh_a, &stx,
                              0, 0, perms_a));

  constexpr size_t chunk = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(chunk);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  std::memset(wiov[0].iov_base, 'A', chunk);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount_a, fh_a, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(chunk), wwait.wait());

  // B learns size 4096, then extends the file at offset 4096.
  Inode* file_b = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup(cmount_b, root_b, filename, &file_b, &stx,
                              CEPH_STATX_INO | CEPH_STATX_SIZE, 0, perms_b));
  ASSERT_EQ(chunk, stx.stx_size);
  Fh* fh_b = nullptr;
  ASSERT_EQ(0, ceph_ll_open(cmount_b, file_b, O_RDWR, &fh_b, perms_b));

  ceph_bufferlist* wbl_b = ceph_bufferlist_alloc(chunk);
  ASSERT_NE(nullptr, wbl_b);
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl_b, wiov, 1));
  std::memset(wiov[0].iov_base, 'B', chunk);
  ZcWait wwait_b;
  struct ceph_io_completion wcomp_b{zc_io_cb, &wwait_b};
  ASSERT_EQ(0, ceph_ll_async_write(cmount_b, fh_b, chunk, wbl_b,
                                   CEPH_LL_WRITE_FSYNC, &wcomp_b));
  ASSERT_EQ(static_cast<int64_t>(chunk), wwait_b.wait());

  // Past old EOF: must not report 0 / clamp to stale size.
  ZcWait rwait_tail;
  struct ceph_io_completion rcomp_tail{zc_io_cb, &rwait_tail};
  ASSERT_EQ(0, ceph_ll_async_read(cmount_a, fh_a, chunk, chunk, 0, &rcomp_tail));
  ASSERT_EQ(static_cast<int64_t>(chunk), rwait_tail.wait())
      << "ZC async_read past stale EOF must see writer extension";
  ASSERT_NE(nullptr, rwait_tail.data);
  {
    struct iovec riov[4];
    int niov = ceph_bufferlist_to_iovec(rwait_tail.data, riov, 4);
    ASSERT_GT(niov, 0);
    EXPECT_EQ('B', static_cast<char*>(riov[0].iov_base)[0]);
  }
  ceph_bufferlist_put(rwait_tail.data);

  ZcWait rwait_full;
  struct ceph_io_completion rcomp_full{zc_io_cb, &rwait_full};
  ASSERT_EQ(0, ceph_ll_async_read(cmount_a, fh_a, 0, 2 * chunk, 0, &rcomp_full));
  ASSERT_EQ(static_cast<int64_t>(2 * chunk), rwait_full.wait());
  ASSERT_NE(nullptr, rwait_full.data);
  ceph_bufferlist_put(rwait_full.data);

  ASSERT_EQ(0, ceph_ll_close(cmount_a, fh_a));
  ASSERT_EQ(0, ceph_ll_close(cmount_b, fh_b));
  ASSERT_EQ(0, ceph_ll_unlink(cmount_a, root_a, filename, perms_a));
  ASSERT_EQ(0, ceph_unmount(cmount_a));
  ASSERT_EQ(0, ceph_unmount(cmount_b));
  ceph_shutdown(cmount_a);
  ceph_shutdown(cmount_b);
}

TEST(LibCephFS, ZeroCopyUpperLayerAllocWrite)
{
  // Primary upper-layer WRITE path: Ceph allocates pages, caller fills via
  // to_iovec, async_write consumes — no wrap/claim.
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_alloc_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t len = 8192;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  ASSERT_EQ(len, ceph_bufferlist_length(wbl));

  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  ASSERT_EQ(len, wiov[0].iov_len);
  // Page-aligned base for upper-layer readv.
  EXPECT_EQ(0u, reinterpret_cast<uintptr_t>(wiov[0].iov_base) &
                    (static_cast<uintptr_t>(get_page_size()) - 1));
  std::memset(wiov[0].iov_base, 0xa5, len);
  std::string expected(static_cast<char*>(wiov[0].iov_base), len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());
  EXPECT_EQ(nullptr, wwait.data);

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  ASSERT_NE(nullptr, rwait.data);

  struct iovec riov[8];
  int niov = ceph_bufferlist_to_iovec(rwait.data, riov, 8);
  ASSERT_GT(niov, 0);
  size_t pos = 0;
  for (int i = 0; i < niov; ++i) {
    ASSERT_LE(pos + riov[i].iov_len, len);
    EXPECT_EQ(0, std::memcmp(expected.data() + pos, riov[i].iov_base,
                             riov[i].iov_len));
    pos += riov[i].iov_len;
  }
  EXPECT_EQ(len, pos);
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, ZeroCopyReadEmptyFile)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_empty_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, 1024, 0, &rcomp));
  ASSERT_EQ(0, rwait.wait());
  // Empty successful read may pass nullptr or empty handle.
  if (rwait.data) {
    EXPECT_EQ(0u, ceph_bufferlist_length(rwait.data));
    ceph_bufferlist_put(rwait.data);
  }

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, ZeroCopyRejectsObjectCacher)
{
  struct ceph_mount_info* cmount = nullptr;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  // Default client_oc=true; leave it on and expect -EOPNOTSUPP.
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_oc_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  ceph_bufferlist* wbl = ceph_bufferlist_alloc(64);
  ASSERT_NE(nullptr, wbl);
  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(-EOPNOTSUPP, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(-EOPNOTSUPP, ceph_ll_async_read(cmount, fh, 0, 64, 0, &rcomp));

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, ZeroCopyRejectsUnknownFlags)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_badflags_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  // Reserved NOWAIT is recognized but not implemented yet.
  ASSERT_EQ(-EOPNOTSUPP,
            ceph_ll_async_read(cmount, fh, 0, 64, CEPH_LL_READ_NOWAIT, &rcomp));
  // Unknown read bit outside CEPH_LL_READ_FLAGS_MASK.
  ASSERT_EQ(-EINVAL, ceph_ll_async_read(cmount, fh, 0, 64, 1 << 1, &rcomp));

  ceph_bufferlist* wbl = ceph_bufferlist_alloc(64);
  ASSERT_NE(nullptr, wbl);
  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(-EOPNOTSUPP, ceph_ll_async_write(cmount, fh, 0, wbl,
                                             CEPH_LL_WRITE_NOWAIT, &wcomp));

  wbl = ceph_bufferlist_alloc(64);
  ASSERT_NE(nullptr, wbl);
  // Unknown write bit outside CEPH_LL_WRITE_FLAGS_MASK; data is still consumed.
  ASSERT_EQ(-EINVAL, ceph_ll_async_write(cmount, fh, 0, wbl, 1 << 3, &wcomp));

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

namespace {

// Context for a read callback that submits a ZC write (batrick deadlock repro).
struct ZcCbWriteCtx {
  struct ceph_mount_info* cmount = nullptr;
  Fh* fh = nullptr;
  ZcWait write_wait;
  // Must outlive async_write: libcephfs captures &write_comp until cb runs.
  struct ceph_io_completion write_comp{zc_io_cb, nullptr};
  // -999 until ceph_ll_async_write returns from the read callback.
  std::atomic<int> submit_rc{-999};
  std::atomic<bool> entered{false};

  ZcCbWriteCtx() { write_comp.priv = &write_wait; }
};

void zc_read_cb_submit_write(int64_t result, ceph_bufferlist* data, void* priv)
{
  auto* ctx = static_cast<ZcCbWriteCtx*>(priv);
  ctx->entered.store(true, std::memory_order_release);
  if (data) {
    ceph_bufferlist_put(data);
  }
  if (result < 0) {
    ctx->submit_rc.store(static_cast<int>(result), std::memory_order_release);
    std::lock_guard lock(ctx->write_wait.mtx);
    ctx->write_wait.result = result;
    ctx->write_wait.done = true;
    ctx->write_wait.cv.notify_one();
    return;
  }

  constexpr size_t wlen = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(wlen);
  if (!wbl) {
    ctx->submit_rc.store(-ENOMEM, std::memory_order_release);
    std::lock_guard lock(ctx->write_wait.mtx);
    ctx->write_wait.result = -ENOMEM;
    ctx->write_wait.done = true;
    ctx->write_wait.cv.notify_one();
    return;
  }
  struct iovec wiov[1];
  if (ceph_bufferlist_to_iovec(wbl, wiov, 1) == 1) {
    std::memset(wiov[0].iov_base, 0x7e, wlen);
  }

  // If user callbacks share objecter_finisher with C_ZC_Write completions,
  // this get_caps() can wait forever while an in-flight write's Fb put is
  // queued behind us during a concurrent Fb revoke.
  int rc = ceph_ll_async_write(ctx->cmount, ctx->fh, 0, wbl, 0,
                               &ctx->write_comp);
  ctx->submit_rc.store(rc, std::memory_order_release);
}

} // namespace

TEST(LibCephFS, ZeroCopyCallbackWriteDuringCapRevoke)
{
  // Repro: user ZC callbacks on objecter_finisher deadlock when a callback
  // submits a write while MDS is revoking Fb and a large write still holds
  // Fb (completion put_cap_ref queued behind the blocked callback).
  //
  // B's open must race from another thread: a synchronous open in this thread
  // waits for the revoke (and thus the large write) to finish before the
  // read callback runs, which hides the deadlock.
  struct ceph_mount_info* cmount_a = nullptr;
  struct ceph_mount_info* cmount_b = nullptr;
  zc_mount(&cmount_a);
  zc_mount(&cmount_b);

  UserPerm* perms_a = ceph_mount_perms(cmount_a);
  UserPerm* perms_b = ceph_mount_perms(cmount_b);
  Inode* root_a = nullptr;
  Inode* root_b = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_a, &root_a));
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_b, &root_b));

  char filename[256];
  sprintf(filename, "test_libcephfs_zc_cb_revoke_%u", getpid());

  Inode* file_a = nullptr;
  Fh* fh_a = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount_a, root_a, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file_a, &fh_a, &stx,
                              0, 0, perms_a));

  // Seed a readable range so the later 4 KiB read can complete while the
  // large write is still in flight.
  {
    constexpr size_t seed = 4096;
    ceph_bufferlist* seed_bl = ceph_bufferlist_alloc(seed);
    ASSERT_NE(nullptr, seed_bl);
    struct iovec iov[1];
    ASSERT_EQ(1, ceph_bufferlist_to_iovec(seed_bl, iov, 1));
    std::memset(iov[0].iov_base, 0x11, seed);
    ZcWait seed_wait;
    struct ceph_io_completion seed_comp{zc_io_cb, &seed_wait};
    ASSERT_EQ(0, ceph_ll_async_write(cmount_a, fh_a, 0, seed_bl, 0, &seed_comp));
    ASSERT_EQ(static_cast<int64_t>(seed), seed_wait.wait());
  }

  constexpr size_t large_len = 256u * 1024u * 1024u;
  ceph_bufferlist* large_bl = ceph_bufferlist_alloc(large_len);
  ASSERT_NE(nullptr, large_bl);
  {
    struct iovec iov[8];
    int n = ceph_bufferlist_to_iovec(large_bl, iov, 8);
    ASSERT_GT(n, 0);
    for (int i = 0; i < n; ++i) {
      std::memset(iov[i].iov_base, 0x5a, iov[i].iov_len);
    }
  }

  ZcWait large_wait;
  struct ceph_io_completion large_comp{zc_io_cb, &large_wait};
  // Write past the seeded range so the outstanding Fb covers a long I/O.
  ASSERT_EQ(0, ceph_ll_async_write(cmount_a, fh_a, 4096, large_bl, 0,
                                   &large_comp));

  // Let the large write take Fw|Fb and reach the OSDs before the revoke.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  Inode* file_b = nullptr;
  Fh* fh_b = nullptr;
  int b_lookup_rc = 0;
  int b_open_rc = 0;
  std::thread revoker([&] {
    b_lookup_rc = ceph_ll_lookup(cmount_b, root_b, filename, &file_b, &stx, 0,
                                 0, perms_b);
    if (b_lookup_rc == 0) {
      b_open_rc = ceph_ll_open(cmount_b, file_b, O_RDWR, &fh_b, perms_b);
    }
  });

  ZcCbWriteCtx cb_ctx;
  cb_ctx.cmount = cmount_a;
  cb_ctx.fh = fh_a;
  struct ceph_io_completion rcomp{zc_read_cb_submit_write, &cb_ctx};
  ASSERT_EQ(0, ceph_ll_async_read(cmount_a, fh_a, 0, 4096, 0, &rcomp));

  // Without a dedicated user-callback finisher this hangs: get_caps waits for
  // Fb while the large write's put_cap_ref is stuck behind this callback on
  // objecter_finisher.
  const bool write_done = cb_ctx.write_wait.wait_for(std::chrono::seconds(60));
  EXPECT_TRUE(write_done)
      << "ceph_ll_async_write from ZC read callback timed out during Fb "
         "revoke (likely objecter_finisher deadlock); entered="
      << cb_ctx.entered.load() << " submit_rc=" << cb_ctx.submit_rc.load();
  if (write_done) {
    EXPECT_EQ(0, cb_ctx.submit_rc.load());
    EXPECT_EQ(4096, cb_ctx.write_wait.result);
  }

  const bool large_done = large_wait.wait_for(std::chrono::seconds(120));
  EXPECT_TRUE(large_done);
  if (large_done) {
    EXPECT_EQ(static_cast<int64_t>(large_len), large_wait.result);
  }

  // On the buggy objecter_finisher path the revoker stays blocked in open
  // behind the same deadlock; do not join forever.
  if (revoker.joinable()) {
    if (write_done && large_done) {
      revoker.join();
      EXPECT_EQ(0, b_lookup_rc);
      EXPECT_EQ(0, b_open_rc);
      if (fh_b) {
        EXPECT_EQ(0, ceph_ll_close(cmount_b, fh_b));
      }
    } else {
      revoker.detach();
      // Mounts may still be referenced by the stuck finisher / open thread.
      // Skip orderly close and let process teardown reap them.
      return;
    }
  }

  EXPECT_EQ(0, ceph_ll_close(cmount_a, fh_a));
  EXPECT_EQ(0, ceph_ll_unlink(cmount_a, root_a, filename, perms_a));
  EXPECT_EQ(0, ceph_unmount(cmount_a));
  EXPECT_EQ(0, ceph_unmount(cmount_b));
  ceph_shutdown(cmount_a);
  ceph_shutdown(cmount_b);
}

namespace {

/* Helpers for concurrent ZeroCopy async I/O stress under client_oc=false. */

static void zc_fsync_cap_stress_writer(struct ceph_mount_info* cmount, Fh* fh,
                                       std::atomic<int>* errors, int writer_id,
                                       int iterations)
{
  static const size_t iosize = 256 * 1024;

  for (int i = 0; i < iterations; ++i) {
    ceph_bufferlist* wbl = ceph_bufferlist_alloc(iosize);
    if (!wbl) {
      errors->fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    struct iovec iov;
    if (ceph_bufferlist_to_iovec(wbl, &iov, 1) != 1) {
      ceph_bufferlist_put(wbl);
      errors->fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    std::memset(iov.iov_base, static_cast<int>(writer_id), iosize);

    ZcWait wait;
    struct ceph_io_completion comp{zc_io_cb, &wait};
    const uint64_t off = static_cast<uint64_t>(writer_id) * 1024 * 1024 +
                         static_cast<uint64_t>(i) * iosize;
    if (ceph_ll_async_write(cmount, fh, off, wbl, CEPH_LL_WRITE_FSYNC, &comp) !=
        0) {
      // async_write consumes wbl even on submit error.
      errors->fetch_add(1, std::memory_order_relaxed);
      continue;
    }

    if (!wait.wait_for(std::chrono::minutes(3)) ||
        wait.result != static_cast<int64_t>(iosize)) {
      errors->fetch_add(1, std::memory_order_relaxed);
    }
  }
}

static void zc_fsync_cap_stress_setxattr(struct ceph_mount_info* cmount,
                                         const std::string& path,
                                         std::atomic<bool>* stop)
{
  int seq = 0;
  while (!stop->load(std::memory_order_acquire)) {
    std::string key = "user.zccapstress." + std::to_string(seq++);
    std::string val = "v" + std::to_string(seq);
    ceph_setxattr(cmount, path.c_str(), key.c_str(), val.c_str(), val.size(), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

static void zc_concurrent_readwrite_reader(struct ceph_mount_info* cmount,
                                           Fh* fh, std::atomic<int>* errors,
                                           std::atomic<bool>* stop)
{
  static const size_t iosize = 64 * 1024;
  std::vector<char> buf(iosize);
  int64_t off = 0;

  while (!stop->load(std::memory_order_acquire)) {
    int r = ceph_ll_read(cmount, fh, off, iosize, buf.data());
    if (r < 0) {
      errors->fetch_add(1, std::memory_order_relaxed);
    }
    off = (off + static_cast<int64_t>(iosize)) % (4 * 1024 * 1024);
    std::this_thread::yield();
  }
}

#ifndef _WIN32
static void zc_concurrent_async_read_worker(struct ceph_mount_info* cmount,
                                            Fh* fh, std::atomic<int>* errors,
                                            int worker_id, int iterations)
{
  static const size_t iosize = 4 * 1024 * 1024;

  for (int i = 0; i < iterations; ++i) {
    ZcWait wait;
    struct ceph_io_completion comp{zc_io_cb, &wait};
    const uint64_t off = (static_cast<uint64_t>(worker_id) * 16 * iosize) +
                         (static_cast<uint64_t>(i) * iosize);
    if (ceph_ll_async_read(cmount, fh, off, iosize, 0, &comp) != 0) {
      errors->fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    if (!wait.wait_for(std::chrono::minutes(2)) || wait.result < 0) {
      errors->fetch_add(1, std::memory_order_relaxed);
    }
    if (wait.data) {
      ceph_bufferlist_put(wait.data);
    }
  }
}
#endif // !_WIN32

} // namespace

/*
 * Stress many concurrent ceph_ll_async_write + CEPH_LL_WRITE_FSYNC callers
 * while another thread updates xattrs, to exercise cap flush / wakeup under
 * ZeroCopy submit and completion.
 */
TEST(LibCephFS, ZeroCopyConcurrentAsyncWriteFsyncCapFlush)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "zc_fsync_cap_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0644,
                              O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW, &file,
                              &fh, &stx, CEPH_STATX_INO, 0, perms));

  std::atomic<int> errors{0};
  std::atomic<bool> stop_xattr{false};
  constexpr int nwriters = 6;
  constexpr int iterations = 80;
  std::thread writers[nwriters];

  // setxattr wants a path relative to the mount root.
  std::string path = std::string("/") + filename;
  std::thread xattr_thread(zc_fsync_cap_stress_setxattr, cmount, path,
                           &stop_xattr);

  for (int i = 0; i < nwriters; ++i) {
    writers[i] = std::thread(zc_fsync_cap_stress_writer, cmount, fh, &errors, i,
                             iterations);
  }
  for (int i = 0; i < nwriters; ++i) {
    writers[i].join();
  }

  stop_xattr.store(true, std::memory_order_release);
  xattr_thread.join();

  ASSERT_EQ(0, errors.load());
  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

/*
 * Race sync ceph_ll_read against concurrent ZeroCopy async write+fsync to
 * exercise FILE_CACHE / cap-ref accounting on the Filer path.
 */
TEST(LibCephFS, ZeroCopyConcurrentReadWriteCapRefs)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "zc_rdwr_cap_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0644,
                              O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW, &file,
                              &fh, &stx, CEPH_STATX_INO, 0, perms));

  std::atomic<int> errors{0};
  std::atomic<bool> stop_readers{false};
  constexpr int nwriters = 4;
  constexpr int nreaders = 4;
  constexpr int iterations = 60;
  std::thread writers[nwriters];
  std::thread readers[nreaders];

  for (int i = 0; i < nreaders; ++i) {
    readers[i] = std::thread(zc_concurrent_readwrite_reader, cmount, fh,
                             &errors, &stop_readers);
  }
  for (int i = 0; i < nwriters; ++i) {
    writers[i] = std::thread(zc_fsync_cap_stress_writer, cmount, fh, &errors, i,
                             iterations);
  }
  for (int i = 0; i < nwriters; ++i) {
    writers[i].join();
  }

  stop_readers.store(true, std::memory_order_release);
  for (int i = 0; i < nreaders; ++i) {
    readers[i].join();
  }

  ASSERT_EQ(0, errors.load());
  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

#ifndef _WIN32
/*
 * Many concurrent ceph_ll_async_read calls on an O_DIRECT open to stress
 * Filer-path ZeroCopy reads and FILE_RD cap refs under load.
 */
TEST(LibCephFS, ZeroCopyConcurrentAsyncRead)
{
  struct ceph_mount_info* cmount = nullptr;
  zc_mount(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  char filename[256];
  sprintf(filename, "zc_async_read_%u", getpid());

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0644,
                              O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW, &file,
                              &fh, &stx, CEPH_STATX_INO, 0, perms));
  ASSERT_EQ(0, ceph_ll_close(cmount, fh));

  ASSERT_EQ(0, ceph_ll_open(cmount, file, O_RDONLY | O_DIRECT | O_NOFOLLOW, &fh,
                            perms));

  std::atomic<int> errors{0};
  constexpr int nreaders = 16;
  constexpr int iterations = 40;
  std::thread readers[nreaders];

  for (int i = 0; i < nreaders; ++i) {
    readers[i] = std::thread(zc_concurrent_async_read_worker, cmount, fh,
                             &errors, i, iterations);
  }
  for (int i = 0; i < nreaders; ++i) {
    readers[i].join();
  }

  ASSERT_EQ(0, errors.load());
  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}
#endif // !_WIN32
