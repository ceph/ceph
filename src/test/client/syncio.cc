// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>

#include <iostream>
#include <string>

#include <fmt/format.h>
#include <sys/statvfs.h>

#include "test/client/TestClient.h"

// fscrypt is supported only on linux
#ifndef FSCRYPT_MAXIO_SIZE
#define FSCRYPT_MAXIO_SIZE (INT_MAX & ~4095)
#endif

TEST_F(TestClient, LlreadvLlwritevInvalidFileHandleSync) {
    /* Test provding null or invalid file handle returns an error
    as expected*/
    Fh *fh_null = NULL;
    char out_buf_0[] = "hello ";
    char out_buf_1[] = "world\n";
    struct iovec iov_out[2] = {
        {out_buf_0, sizeof(out_buf_0)},
        {out_buf_1, sizeof(out_buf_1)},
    };

    char in_buf_0[sizeof(out_buf_0)];
    char in_buf_1[sizeof(out_buf_1)];
    struct iovec iov_in[2] = {
        {in_buf_0, sizeof(in_buf_0)},
        {in_buf_1, sizeof(in_buf_1)},
    };

    int64_t rc;

    rc = client->ll_writev(fh_null, iov_out, 2, 0);
    ASSERT_EQ(rc, -EBADF);

    rc = client->ll_readv(fh_null, iov_in, 2, 0);
    ASSERT_EQ(rc, -EBADF);

    // test after closing the file handle
    int mypid = getpid();
    char filename[256];

    client->unmount();
    TearDown();
    SetUp();

    sprintf(filename, "test_llreadvllwritevinvalidfhfile%u", mypid);

    Inode *root, *file;
    root = client->get_root();
    ASSERT_NE(root, (Inode *)NULL);

    Fh *fh;
    struct ceph_statx stx;

    ASSERT_EQ(0, client->ll_createx(root, filename, 0666,
                    O_RDWR | O_CREAT | O_TRUNC,
                    &file, &fh, &stx, 0, 0, myperm));

    client->ll_release(fh);
    ASSERT_EQ(0, client->ll_unlink(root, filename, myperm));

    rc = client->ll_writev(fh, iov_out, 2, 0);
    ASSERT_EQ(rc, -EBADF);

    rc = client->ll_readv(fh, iov_in, 2, 0);
    ASSERT_EQ(rc, -EBADF);
}

TEST_F(TestClient, LlreadvLlwritevLargeBuffersSync) {
  /* Test that sync I/O code paths handle large buffers (total len >= 4GiB)*/
  int mypid = getpid();
  char filename[256];

  client->unmount();
  TearDown();
  SetUp();

  sprintf(filename, "test_llreadvllwritevlargebufferssync%u", mypid);

  Inode *root, *file;
  root = client->get_root();
  ASSERT_NE(root, (Inode *)NULL);

  Fh *fh;
  struct ceph_statx stx;

  ASSERT_EQ(0, client->ll_createx(root, filename, 0666,
                                  O_RDWR | O_CREAT | O_TRUNC,
                                          &file, &fh, &stx, 0, 0, myperm));

  struct statvfs stbuf;
  int64_t rc;
  const size_t BUFSIZE = (size_t)INT_MAX + 1;
  rc = client->ll_statfs(root, &stbuf, myperm);
  ASSERT_EQ(rc, 0);
  int64_t fs_available_space = stbuf.f_bfree * stbuf.f_bsize;
  ASSERT_GT(fs_available_space, BUFSIZE * 2);

  auto out_buf_0 = std::make_unique<char[]>(BUFSIZE);
  memset(out_buf_0.get(), 0xDD, BUFSIZE);
  auto out_buf_1 = std::make_unique<char[]>(BUFSIZE);
  memset(out_buf_1.get(), 0xFF, BUFSIZE);

  struct iovec iov_out[2] = {
    {out_buf_0.get(), BUFSIZE},
    {out_buf_1.get(), BUFSIZE}
  };

  bufferlist bl;
  auto in_buf_0 = std::make_unique<char[]>(BUFSIZE);
  auto in_buf_1 = std::make_unique<char[]>(BUFSIZE);

  struct iovec iov_in[2] = {
    {in_buf_0.get(), BUFSIZE},
    {in_buf_1.get(), BUFSIZE}
  };

  int maxio_size = INT_MAX;
  if (fse.encrypted) {
    maxio_size = FSCRYPT_MAXIO_SIZE;
  }


  rc = client->ll_writev(fh, iov_out, 2, 0);
  // total write length is clamped to INT_MAX in write paths
  ASSERT_EQ(rc, maxio_size);

  rc = client->ll_readv(fh, iov_in, 2, 0);
  // total write length is clamped to INT_MAX in write paths
  ASSERT_EQ(rc, maxio_size);

  client->ll_release(fh);
  ASSERT_EQ(0, client->ll_unlink(root, filename, myperm));
}

TEST_F(TestClient, SyncIOLlreadvLlwritevSizeOutOfBound) {
  /* sync/async i/o system calls can transfer at most INT_MAX 
  (that is 2147483647 bytes which is ~2GiB) bytes. Therefore, 
  test that sync'd read/write calls returned bytes do not
  exceed this limit.*/
  uint64_t READ_WRITE_LIMIT = INT_MAX;
#if defined(__linux__)
  if (fscrypt_enabled) {
    READ_WRITE_LIMIT = FSCRYPT_MAXIO_SIZE;
  }
#endif

  Inode *root = NULL;
  root = client->get_root();
  ASSERT_NE(root, (Inode *)NULL);

  struct statvfs stbuf;
  ASSERT_EQ(client->ll_statfs(root, &stbuf, myperm), 0);
  // ensure there is enough space
  ASSERT_GT(stbuf.f_bfree * stbuf.f_bsize, READ_WRITE_LIMIT);

  int mypid = getpid();
  char fname[256];
  sprintf(fname, "test_synciollreadvllwritevsizeoutofbound%u", mypid);
  Inode *file = NULL;
  Fh *fh = NULL;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, fname, 0666,
      O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0, 0, myperm));

  int64_t bytes_written = 0, bytes_read = 0;

  const size_t BUFSIZE = 1024 * 1024 * 1024;
  auto out_buf_0 = std::make_unique<char[]>(BUFSIZE);
  memset(out_buf_0.get(), 'a', BUFSIZE);
  auto out_buf_1 = std::make_unique<char[]>(BUFSIZE);
  memset(out_buf_1.get(), 'b', BUFSIZE);
  auto out_buf_2 = std::make_unique<char[]>(BUFSIZE);
  memset(out_buf_2.get(), 'c', BUFSIZE);

  struct iovec iov_out_over_limit[3] = {
      {out_buf_0.get(), BUFSIZE},
      {out_buf_1.get(), BUFSIZE},
      {out_buf_2.get(), BUFSIZE}
  };

  auto in_buf_0 = std::make_unique<char[]>(BUFSIZE);
  auto in_buf_1 = std::make_unique<char[]>(BUFSIZE);
  auto in_buf_2 = std::make_unique<char[]>(BUFSIZE);

  struct iovec iov_in_over_limit[3] = {
    {in_buf_0.get(), BUFSIZE},
    {in_buf_1.get(), BUFSIZE},
    {in_buf_2.get(), BUFSIZE}
  };

  bytes_written = client->ll_writev(fh, iov_out_over_limit, 3, 0);
  ASSERT_EQ(bytes_written, READ_WRITE_LIMIT);
  ASSERT_EQ(client->ll_fsync(fh, false), 0);

  // make sure the bytes_written corresponds with the file size
  struct ceph_statx file_stx;
  ASSERT_EQ(client->ll_getattrx(file, &file_stx, CEPH_STATX_SIZE, 0, myperm), 0);
  ASSERT_EQ(file_stx.stx_size, READ_WRITE_LIMIT);

  bytes_read = client->ll_readv(fh, iov_in_over_limit, 3, 0);
  ASSERT_EQ(bytes_read, READ_WRITE_LIMIT);

  client->ll_release(fh);
  ASSERT_EQ(client->ll_unlink(root, fname, myperm), 0);
}

/*
 * A non-blocking read of data that is not in the cache does not wait for
 * it in the caller, one of cached data may complete at once: both give the
 * right data, once, through onfinish.
 */
TEST_F(TestClient, LlNonblockingReadColdAndCached) {
  Inode *root = client->get_root(), *in = nullptr;
  ASSERT_NE(nullptr, root);
  Fh *fh = nullptr;
  struct ceph_statx stx;
  std::string name = "ll_nb_cold." + std::to_string(getpid());
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644, O_RDWR | O_CREAT,
                                  &in, &fh, &stx, 0, 0, myperm));
  constexpr size_t LEN = 64 << 10;
  constexpr int N = 32;
  std::string all;
  for (int i = 0; i < N; i++)
    all += std::string(LEN, 'a' + i % 26);
  ASSERT_EQ((int)all.size(), client->ll_write(fh, 0, all.size(), all.c_str()));
  for (int round = 0; round < 5; round++) {
    ASSERT_EQ(0, client->sync_fs());
    EXPECT_EQ(0, client->drop_caches());
    for (const char *how : {"cold", "cached"}) {
      std::vector<std::unique_ptr<C_SaferCond>> done;
      std::vector<bufferlist> bl(N);
      std::vector<std::vector<char>> buf(N, std::vector<char>(LEN));
      std::vector<struct iovec> iov(N);
      for (int i = 0; i < N; i++) {
        done.emplace_back(new C_SaferCond("LlNonblockingReadColdAndCached"));
        iov[i] = {buf[i].data(), LEN};
        ASSERT_EQ(0, client->ll_preadv_pwritev(fh, &iov[i], 1, i * LEN, false,
                                               done[i].get(), &bl[i]));
      }
      for (int i = 0; i < N; i++) {
        EXPECT_EQ((int)LEN, done[i]->wait()) << how << " " << i;
        EXPECT_TRUE(bl[i].to_str() == all.substr(i * LEN, LEN))
          << how << " " << i;
      }
    }
  }
  ASSERT_EQ(0, client->ll_release(fh));
  client->ll_put(in);
  ASSERT_EQ(0, client->ll_unlink(root, name.c_str(), myperm));
}
