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

#include <unistd.h>

#include <atomic>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "client/ZeroCopyClient.h"
#include "common/Cond.h"
#include "global/global_context.h"
#include "test/client/TestClient.h"

namespace {

Fh* create_zc_file(ClientScaffold* client, const UserPerm& myperm,
                   const char* filename)
{
  Inode* root = client->get_root();
  EXPECT_NE(nullptr, root);
  if (!root) {
    return nullptr;
  }

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  int r = client->ll_createx(root, filename, 0666, O_RDWR | O_CREAT | O_TRUNC,
                             &file, &fh, &stx, 0, 0, myperm);
  EXPECT_EQ(0, r);
  return fh;
}

} // namespace

class ZeroCopyClientTest : public TestClient {
protected:
  // Value of client_oc before this fixture changed it (e.g. --client_oc=false
  // from qa/workunits/client/test_oc_disabled.sh). Restored in TearDown so
  // later suites are not forced onto ObjectCacher.
  std::string saved_client_oc;
  bool have_saved_client_oc = false;

  // ZC is Filer-only and refuses client_oc; remount with OC off for success paths.
  void remount_with_client_oc(bool client_oc)
  {
    if (!have_saved_client_oc) {
      saved_client_oc = g_ceph_context->_conf.get_val<bool>("client_oc")
                            ? "true"
                            : "false";
      have_saved_client_oc = true;
    }
    client->unmount();
    TestClient::TearDown();
    g_ceph_context->_conf.set_val("client_oc", client_oc ? "true" : "false");
    g_ceph_context->_conf.apply_changes(nullptr);
    SetUp();
  }

  void TearDown() override
  {
    TestClient::TearDown();
    if (have_saved_client_oc) {
      g_ceph_context->_conf.set_val("client_oc", saved_client_oc);
      g_ceph_context->_conf.apply_changes(nullptr);
    }
  }
};

TEST_F(ZeroCopyClientTest, ZeroCopySyncRoundTrip)
{
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_sync_rt_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  constexpr size_t len = 4096;
  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, bl.length());
  std::memset(bl.c_str(), 0x5a, len);

  std::string expected(bl.c_str(), len);
  ASSERT_EQ(static_cast<int64_t>(len), zc.write(fh, 0, std::move(bl), false));

  ceph::bufferlist out;
  ASSERT_EQ(static_cast<int64_t>(len), zc.read(fh, 0, len, &out));
  ASSERT_EQ(len, out.length());
  EXPECT_EQ(0, std::memcmp(expected.data(), out.c_str(), len));

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyAsyncRoundTrip)
{
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_async_rt_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  constexpr size_t len = 8192;
  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  std::memset(bl.c_str(), 0xa5, len);
  std::string expected(bl.c_str(), len);

  C_SaferCond wcond("zc-async-write");
  ASSERT_EQ(0,
            zc.async_write(fh, 0, std::move(bl), [&wcond](ceph::IoResult&& r) {
              wcond.complete(r.result);
            }));
  ASSERT_EQ(static_cast<int64_t>(len), wcond.wait());

  C_SaferCond rcond("zc-async-read");
  ceph::bufferlist out;
  ASSERT_EQ(0, zc.async_read(fh, 0, len, [&rcond, &out](ceph::IoResult&& r) {
    if (r.result >= 0) {
      out = std::move(r.data);
    }
    rcond.complete(r.result);
  }));
  ASSERT_EQ(static_cast<int64_t>(len), rcond.wait());
  ASSERT_EQ(len, out.length());
  EXPECT_EQ(0, std::memcmp(expected.data(), out.c_str(), len));

  // Export segments without copying.
  struct iovec iov[8];
  int niov = ceph::ZeroCopyClient::bufferlist_to_iovec(out, iov, 8);
  ASSERT_GT(niov, 0);
  size_t viewed = 0;
  for (int i = 0; i < niov; ++i) {
    viewed += iov[i].iov_len;
  }
  EXPECT_EQ(len, viewed);

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyWriteFsync)
{
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_fsync_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  constexpr size_t len = 1024;
  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  std::memset(bl.c_str(), 0x11, len);

  C_SaferCond cond("zc-fsync-write");
  ASSERT_EQ(0, zc.async_write(
                   fh, 0, std::move(bl),
                   [&cond](ceph::IoResult&& r) { cond.complete(r.result); },
                   true /* fsync */));
  ASSERT_EQ(static_cast<int64_t>(len), cond.wait());

  ceph::bufferlist out;
  ASSERT_EQ(static_cast<int64_t>(len), zc.read(fh, 0, len, &out));
  EXPECT_EQ(len, out.length());

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyReadPastEOF)
{
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_eof_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  constexpr size_t len = 512;
  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  std::memset(bl.c_str(), 'e', len);
  ASSERT_EQ(static_cast<int64_t>(len), zc.write(fh, 0, std::move(bl), false));

  ceph::bufferlist out;
  // Request more than file size; should return only existing bytes.
  ASSERT_EQ(static_cast<int64_t>(len), zc.read(fh, 0, len * 4, &out));
  EXPECT_EQ(len, out.length());

  out.clear();
  ASSERT_EQ(0, zc.read(fh, len, 64, &out));
  EXPECT_EQ(0u, out.length());

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyOffsetRoundTrip)
{
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_off_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  const char* a = "AAAAAAAA";
  const char* b = "BBBBBBBB";
  auto bla = ceph::ZeroCopyClient::alloc_buffers(8);
  auto blb = ceph::ZeroCopyClient::alloc_buffers(8);
  ASSERT_EQ(8u, bla.length());
  ASSERT_EQ(8u, blb.length());
  std::memcpy(bla.c_str(), a, 8);
  std::memcpy(blb.c_str(), b, 8);

  ASSERT_EQ(8, zc.write(fh, 0, std::move(bla), false));
  ASSERT_EQ(8, zc.write(fh, 4096, std::move(blb), false));

  ceph::bufferlist outa, outb;
  ASSERT_EQ(8, zc.read(fh, 0, 8, &outa));
  ASSERT_EQ(8, zc.read(fh, 4096, 8, &outb));
  EXPECT_EQ(0, std::memcmp(a, outa.c_str(), 8));
  EXPECT_EQ(0, std::memcmp(b, outb.c_str(), 8));

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyWriteSubmitDropsClientLock)
{
  // unencrypted ZC write must not hold client_lock across
  // filer->write_trunc / Objecter submit. Reads already unlock;
  // objecter_debug_inject_relock_delay runs a hook while Objecter
  // has dropped its rwlock mid-submit.
  //
  // Warm pool_perm first: get_caps()->check_pool_perm() does Objecter::mutate
  // under client_lock once per pool (not the write_trunc path under test).
  // Only sample during the second async_write submit (not completion):
  // C_Lock_Client_Finisher holds client_lock and may issue further Objecter
  // ops that would false-positive the check.
  remount_with_client_oc(false);

  char filename[256];
  sprintf(filename, "test_zc_write_unlock_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  constexpr size_t len = 4096;
  {
    auto warm = ceph::ZeroCopyClient::alloc_buffers(len);
    ASSERT_EQ(len, warm.length());
    std::memset(warm.c_str(), 0x11, len);
    ASSERT_EQ(static_cast<int64_t>(len),
              zc.write(fh, 0, std::move(warm), false));
  }

  std::atomic<bool> sampling{false};
  std::atomic<int> samples{0};
  std::atomic<int> held{0};
  g_ceph_context->_conf.set_val_or_die("objecter_debug_inject_relock_delay",
                                       "true");
  objecter->relock_delay = [this, &sampling, &samples, &held] {
    if (!sampling.load()) {
      return;
    }
    samples.fetch_add(1);
    // Submitter thread may own client_lock; probe from a helper so try_lock
    // is well-defined for non-recursive std::mutex / mutex_debug.
    std::atomic<bool> got{false};
    std::thread probe([this, &got] {
      if (client->client_lock_try_lock()) {
        got.store(true);
        client->client_lock_unlock();
      }
    });
    probe.join();
    if (!got.load()) {
      held.fetch_add(1);
    }
  };

  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, bl.length());
  std::memset(bl.c_str(), 0x5a, len);

  C_SaferCond cond;
  sampling.store(true);
  ASSERT_EQ(0, zc.async_write(fh, len, std::move(bl),
                              [&cond](ceph::IoResult&& res) {
                                cond.complete(res.result);
                              }));
  sampling.store(false);

  g_ceph_context->_conf.set_val_or_die("objecter_debug_inject_relock_delay",
                                       "false");
  objecter->relock_delay = [] { sleep(1); };

  EXPECT_GT(samples.load(), 0)
      << "Objecter submit never hit inject_relock_delay";
  EXPECT_EQ(0, held.load())
      << "client_lock held across Objecter write submit (unencrypted ZC)";
  EXPECT_EQ(static_cast<int64_t>(len), cond.wait());

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}

TEST_F(ZeroCopyClientTest, ZeroCopyRejectsObjectCacher)
{
  // Filer-only design: client_oc=true must fail closed (-EOPNOTSUPP) so ZC
  // cannot race classic ll I/O on the same mount.
  remount_with_client_oc(true);

  char filename[256];
  sprintf(filename, "test_zc_oc_reject_%u", getpid());
  Fh* fh = create_zc_file(client, myperm, filename);
  ASSERT_NE(nullptr, fh);

  ceph::ZeroCopyClient zc(client);
  auto bl = ceph::ZeroCopyClient::alloc_buffers(64);
  std::memset(bl.c_str(), 0xcd, 64);

  EXPECT_EQ(-EOPNOTSUPP,
            zc.async_write(fh, 0, std::move(bl), [](ceph::IoResult&&) {}));
  EXPECT_EQ(-EOPNOTSUPP, zc.async_read(fh, 0, 64, [](ceph::IoResult&&) {}));
  EXPECT_EQ(-EOPNOTSUPP,
            zc.write(fh, 0, ceph::ZeroCopyClient::alloc_buffers(32), false));
  ceph::bufferlist out;
  EXPECT_EQ(-EOPNOTSUPP, zc.read(fh, 0, 32, &out));

  ASSERT_EQ(0, client->ll_release(fh));
  ASSERT_EQ(0, client->ll_unlink(client->get_root(), filename, myperm));
}
