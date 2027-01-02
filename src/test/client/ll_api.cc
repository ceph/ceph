// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <random>
#include <shared_mutex>
#include <thread>
#include <vector>

#include <iostream>
#include <string>

#include <fmt/format.h>

#include "test/client/TestClient.h"

TEST_F(TestClient, LL_Walk) {
  auto dir = fmt::format("/{}_{}", ::testing::UnitTest::GetInstance()->current_test_info()->name(), getpid());
  ASSERT_EQ(0, client->mkdir(dir.c_str(), 0777, myperm));

  ASSERT_EQ(0, client->chdir(dir.c_str(), myperm));
  std::string cwd;
  ASSERT_EQ(0, client->getcwd(cwd, myperm));
  ASSERT_STREQ(cwd.c_str(), dir.c_str());

  Inode* in = nullptr;
  struct ceph_statx xbuf;
  ASSERT_EQ(0, client->ll_walk(dir.c_str(), &in, &xbuf, 0, 0, myperm));

  ASSERT_EQ(0, client->rmdir(dir.c_str(), myperm));
}

/*
 * The client is unmounted while its threads read, write and getattr
 * through the paths that do not take client_lock: the unmount waits for
 * the calls in progress, every call made after it returns ENOTCONN
 * without touching the file handle or the inode it dropped, and none
 * hangs or crashes.  This is done on the Client itself: ceph_unmount()
 * also frees the client, so through libcephfs no call may follow it.
 */
TEST_F(TestClient, LL_UnmountWhileBusy) {
  using namespace std::chrono_literals;
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_umount_busy.{}", getpid());
  Inode *in = nullptr;
  Fh *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644,
                                  O_RDWR | O_CREAT | O_TRUNC,
                                  &in, &fh, &stx, 0, 0, myperm));
  const int BLK = 4096;
  std::string d(BLK, 'u');
  for (int b = 0; b < 64; b++)
    ASSERT_EQ(BLK, client->ll_write(fh, b * BLK, BLK, d.data()));
  std::atomic<bool> stop{false};
  std::atomic<int> finished{0}, calls{0}, enotconn{0};
  std::vector<std::thread> th;
  for (int t = 0; t < 6; t++) {
    th.emplace_back([&, t] {
      std::mt19937 rng(t);
      while (!stop) {
        int64_t off = (rng() % 64) * BLK;
        int r;
        switch (t % 3) {
        case 0:
          r = client->ll_write(fh, off, BLK, d.data());
          break;
        case 1: {
          bufferlist bl;
          r = client->ll_read(fh, off, BLK, &bl);
          break;
        }
        default: {
          struct ceph_statx sx;
          r = client->ll_getattrx(in, &sx, CEPH_STATX_SIZE, 0, myperm);
        }
        }
        if (r == -ENOTCONN)
          enotconn++;
        calls++;
      }
      finished++;
    });
  }
  std::this_thread::sleep_for(1s);
  client->unmount();
  std::this_thread::sleep_for(1s);
  stop = true;
  auto deadline = std::chrono::steady_clock::now() + 60s;
  while (finished < int(th.size()) && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(100ms);
  if (finished < int(th.size())) {
    ADD_FAILURE() << int(th.size()) - finished << " calls hang after the unmount";
    std::abort();
  }
  for (auto& x : th)
    x.join();
  EXPECT_GT(calls.load(), 0);
  EXPECT_GT(enotconn.load(), 0);
}

/*
 * A lookup of a cached name reads the optional metadata of the directory
 * under its Inode::lock alone, without client_lock: the quarantine flag,
 * which is kept there too, may only change under that lock.
 */
TEST_F(TestClient, LL_QuarantineFlagUnderInodeLock) {
  using namespace std::chrono_literals;
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_quarantine.{}", getpid());
  Inode *dir = nullptr, *in = nullptr;
  Fh *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_mkdirx(root, name.c_str(), 0755, &dir, &stx, 0, 0,
                                 myperm));
  ASSERT_EQ(0, client->ll_createx(dir, "f", 0644, O_RDWR | O_CREAT,
                                  &in, &fh, &stx, 0, 0, myperm));
  for (bool on : {true, false}) {
    std::atomic<bool> done{false};
    std::thread setter;
    {
      std::shared_lock l(dir->lock);  // as a lookup holds it
      setter = std::thread([&] {
        client->set_quarantine(dir, on);
        done = true;
      });
      std::this_thread::sleep_for(100ms);
      EXPECT_FALSE(done.load()) << "changed under a lookup, on=" << on;
    }
    setter.join();
  }
  // and the lookups go on while it changes
  std::atomic<bool> stop{false};
  std::atomic<int> err{0}, lookups{0};
  std::vector<std::thread> th;
  for (int t = 0; t < 4; t++) {
    th.emplace_back([&] {
      while (!stop) {
        Inode *i = nullptr;
        struct ceph_statx sx;
        if (client->ll_lookupx(dir, "f", &i, &sx, CEPH_STATX_INO, 0, myperm) ||
            i != in)
          err++;
        if (i)
          client->ll_put(i);
        lookups++;
      }
    });
  }
  for (int n = 0; n < 2000; n++)
    client->set_quarantine(dir, n % 2 == 0);
  stop = true;
  for (auto& x : th)
    x.join();
  EXPECT_EQ(0, err.load());
  EXPECT_GT(lookups.load(), 0);
  ASSERT_EQ(0, client->ll_release(fh));
  client->ll_put(in);
  ASSERT_EQ(0, client->ll_unlink(dir, "f", myperm));
  client->ll_put(dir);
  ASSERT_EQ(0, client->ll_rmdir(root, name.c_str(), myperm));
}

/*
 * An open that does not take client_lock meets the first delegation of
 * the client (from then on every open takes it).  Either the open is
 * there first and the delegation is refused, or the delegation is there
 * first and the open recalls it: never both without a recall.  Both are
 * held up at the Inode::lock here, the open past its first look for
 * delegations, and go on together.  A client has one first delegation:
 * so many instances of the test.
 */
class TestClientFirstDeleg : public TestClient,
                             public ::testing::WithParamInterface<int> {};

TEST_P(TestClientFirstDeleg, LL_OpenAgainstIt) {
  using namespace std::chrono_literals;
  ASSERT_EQ(0, client->set_deleg_timeout(60));
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_first_deleg.{}.{}", getpid(), GetParam());
  Inode *in = nullptr;
  Fh *dfh = nullptr, *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644, O_RDWR | O_CREAT,
                                  &in, &dfh, &stx, 0, 0, myperm));
  std::atomic<bool> recalled{false}, opened{false}, delegating{false};
  int open_r = -1, deleg_r = -1;
  std::thread opener, delegator;
  {
    std::scoped_lock l(in->lock);
    opener = std::thread([&] {
      open_r = client->ll_open(in, O_RDWR, &fh, myperm);
      opened = true;
    });
    std::this_thread::sleep_for(20ms);
    delegator = std::thread([&] {
      delegating = true;
      deleg_r = client->ll_delegation(dfh, CEPH_DELEGATION_WR,
        [](Fh *, void *p) {
          static_cast<std::atomic<bool>*>(p)->store(true);
        }, &recalled);
    });
    // the open sleeps by now: let go while the delegation has just come,
    // for it to be the first to get the lock
    while (!delegating)
      ;
    auto until = std::chrono::steady_clock::now() + GetParam() * 2us;
    while (std::chrono::steady_clock::now() < until)
      ;
    EXPECT_FALSE(opened.load());
  }
  delegator.join();
  EXPECT_TRUE(deleg_r == 0 || deleg_r == -EAGAIN) << deleg_r;
  while (!opened && !recalled)
    std::this_thread::sleep_for(1ms);
  if (deleg_r == 0) {
    EXPECT_TRUE(recalled.load()) << "an open next to a write delegation";
    client->ll_delegation(dfh, CEPH_DELEGATION_NONE, nullptr, nullptr);
  }
  RecordProperty("granted", deleg_r == 0);
  opener.join();
  EXPECT_EQ(0, open_r);
  if (open_r == 0) {
    EXPECT_EQ(0, client->ll_release(fh));
  }
  EXPECT_EQ(0, client->ll_release(dfh));
  client->ll_put(in);
  EXPECT_EQ(0, client->ll_unlink(root, name.c_str(), myperm));
}

INSTANTIATE_TEST_SUITE_P(Rounds, TestClientFirstDeleg, ::testing::Range(0, 16));

/*
 * A file that is open already is opened again in the same mode, and that
 * open closed, without client_lock: here another thread holds it all the
 * time.  The first open in a mode and the last close change what the
 * client wants from the MDS and do wait for it.
 */
TEST_F(TestClient, LL_OpenAgainWithoutClientLock) {
  using namespace std::chrono_literals;
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_open_again.{}", getpid());
  Inode *in = nullptr;
  Fh *first = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0600, O_RDWR | O_CREAT,
                                  &in, &first, &stx, 0, 0, myperm));

  int open_r = -1, close_r = -1;
  std::future<void> again, other_mode;
  Fh *rd = nullptr;
  int rd_r = -1;
  client->with_client_lock([&] {
    again = std::async(std::launch::async, [&] {
      Fh *fh = nullptr;
      open_r = client->ll_open(in, O_RDWR, &fh, myperm);
      if (open_r == 0)
        close_r = client->ll_release(fh);
    });
    EXPECT_EQ(std::future_status::ready, again.wait_for(30s))
      << "a repeated open or its close waits for client_lock";
    other_mode = std::async(std::launch::async, [&] {
      rd_r = client->ll_open(in, O_RDONLY, &rd, myperm);
    });
    EXPECT_EQ(std::future_status::timeout, other_mode.wait_for(200ms))
      << "the first open in a mode did not take client_lock";
  });
  again.get();
  other_mode.get();
  EXPECT_EQ(0, open_r);
  EXPECT_EQ(0, close_r);
  ASSERT_EQ(0, rd_r);

  // the permission check is the same on both ways
  UserPerm other(myperm.uid() + 1000, myperm.gid() + 1000);
  Fh *fh = nullptr;
  EXPECT_EQ(-EACCES, client->ll_open(in, O_RDWR, &fh, other));

  // the file still works through the first handle
  ASSERT_EQ(5, client->ll_write(first, 0, 5, "hello"));
  bufferlist bl;
  ASSERT_EQ(5, client->ll_read(rd, 0, 5, &bl));
  EXPECT_EQ("hello", bl.to_str());
  ASSERT_EQ(0, client->ll_release(rd));
  ASSERT_EQ(0, client->ll_release(first));
  client->ll_put(in);
  ASSERT_EQ(0, client->ll_unlink(root, name.c_str(), myperm));
}

/*
 * The files open are counted per CPU: threads that open and close them on
 * many CPUs leave the counts as they were, and while they do no sum of the
 * counts comes out below zero (which would be a huge number).
 */
TEST_F(TestClient, LL_OpenFilesCountedPerCpu) {
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  constexpr int THREADS = 16, ROUNDS = 5000;
  const auto files = client->get_opened_files_rates().first;
  const auto inodes = client->get_opened_inodes_rates().first;
  std::atomic<int> running{THREADS}, bad{0};
  std::vector<std::thread> th;
  for (int i = 0; i < THREADS; i++) {
    th.emplace_back([&, i] {
      auto name = fmt::format("ll_open_count.{}.{}", getpid(), i);
      Inode *in = nullptr;
      Fh *first = nullptr;
      struct ceph_statx stx;
      if (client->ll_createx(root, name.c_str(), 0600, O_RDWR | O_CREAT,
                             &in, &first, &stx, 0, 0, myperm) == 0) {
        for (int r = 0; r < ROUNDS; r++) {
          Fh *fh = nullptr;
          if (client->ll_open(in, O_RDWR, &fh, myperm) != 0 ||
              client->ll_release(fh) != 0)
            bad++;
        }
        client->ll_release(first);
        client->ll_put(in);
        client->ll_unlink(root, name.c_str(), myperm);
      } else {
        bad++;
      }
      running--;
    });
  }
  uint64_t most = 0;
  while (running > 0) {
    client->with_client_lock([&] {
      most = std::max({most, client->get_opened_files_rates().first,
                       client->get_opened_inodes_rates().first});
    });
  }
  for (auto& t : th)
    t.join();
  EXPECT_EQ(0, bad.load());
  EXPECT_GT(most, files);
  // a sum may count an open twice whose close it missed, no more than that
  EXPECT_LT(most, files + 100 * THREADS);
  EXPECT_EQ(files, client->get_opened_files_rates().first);
  EXPECT_EQ(inodes, client->get_opened_inodes_rates().first);
}

/*
 * The object cache is split over several shards: sync_fs() flushes all of
 * them, after which drop_caches() finds nothing unclean in any, and the
 * limits of the cache can be changed at runtime, for all shards, while
 * files are written.  No data is lost.
 */
TEST_F(TestClient, LL_CacheShardsSyncDropAndResize) {
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  constexpr int FILES = 12, ROUNDS = 8;
  constexpr size_t LEN = 256 << 10;
  auto fname = [](int i) {
    return fmt::format("ll_shards.{}.{}", getpid(), i);
  };
  auto data = [](int i, int round) {
    return std::string(LEN, 'a' + (i * 7 + round) % 26);
  };
  std::vector<Inode*> in(FILES);
  std::vector<Fh*> fh(FILES);
  struct ceph_statx stx;
  for (int i = 0; i < FILES; i++)
    ASSERT_EQ(0, client->ll_createx(root, fname(i).c_str(), 0644,
                                    O_RDWR | O_CREAT, &in[i], &fh[i], &stx,
                                    0, 0, myperm));
  auto write_all = [&](int round) {
    for (int i = 0; i < FILES; i++)
      EXPECT_EQ((int)LEN, client->ll_write(fh[i], round * LEN, LEN,
                                           data(i, round).c_str()));
  };
  auto check_all = [&](int rounds) {
    for (int i = 0; i < FILES; i++) {
      for (int r = 0; r < rounds; r++) {
        bufferlist bl;
        EXPECT_EQ((int)LEN, client->ll_read(fh[i], r * LEN, LEN, &bl));
        EXPECT_TRUE(bl.to_str() == data(i, r)) << "file " << i << " round " << r;
      }
    }
  };

  write_all(0);
  if (g_conf().get_val<bool>("client_oc")) {   // else nothing is cached
    EXPECT_GT(client->drop_caches(), 0) << "dirty data cannot be dropped";
  }
  check_all(1);
  ASSERT_EQ(0, client->sync_fs());
  EXPECT_EQ(0, client->drop_caches()) << "sync_fs() left dirty data";
  check_all(1);  // from the OSDs

  auto& conf = g_ceph_context->_conf;
  const std::vector<std::pair<std::string, std::vector<std::string>>> opts = {
    {"client_oc_size", {"1048576", "104857600"}},
    {"client_oc_max_objects", {"8", "2000"}},
    {"client_oc_max_dirty", {"262144", "0", "52428800"}},
    {"client_oc_target_dirty", {"0", "4194304"}},
    {"client_oc_max_dirty_age", {"0.1", "10"}},
    {"client_quota", {"false", "true"}},
    {"client_force_lazyio", {"true", "false"}},
  };
  std::atomic<bool> stop{false};
  std::thread tuner([&] {
    for (size_t n = 0; !stop; n++) {
      for (auto& [name, values] : opts) {
        EXPECT_EQ(0, conf.set_val(name, values[n % values.size()]));
        conf.apply_changes(nullptr);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });
  for (int r = 1; r < ROUNDS; r++) {
    write_all(r);
    check_all(r + 1);
  }
  stop = true;
  tuner.join();
  for (auto& [name, values] : opts)
    conf.rm_val(name);
  conf.apply_changes(nullptr);

  ASSERT_EQ(0, client->sync_fs());
  EXPECT_EQ(0, client->drop_caches());
  check_all(ROUNDS);
  for (int i = 0; i < FILES; i++) {
    EXPECT_EQ(0, client->ll_release(fh[i]));
    client->ll_put(in[i]);
    EXPECT_EQ(0, client->ll_unlink(root, fname(i).c_str(), myperm));
  }
}

/*
 * A file is cut to sizes that are not a multiple of any block size, grows
 * again with holes, and is read back with and without the cache.
 */
TEST_F(TestClient, LlTruncateInsideBlocks) {
  Inode *root = nullptr, *in = nullptr;
  root = client->get_root();
  ASSERT_NE(nullptr, root);
  Fh *fh = nullptr;
  struct ceph_statx stx;
  std::string name = "ll_trunc_blocks." + std::to_string(getpid());
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644, O_RDWR | O_CREAT,
                                  &in, &fh, &stx, 0, 0, myperm));
  std::string model;
  auto check = [&](const char *when) {
    bufferlist bl;
    ASSERT_EQ((int)model.size(), client->ll_read(fh, 0, model.size(), &bl))
      << when;
    std::string got = bl.to_str();
    auto bad = std::mismatch(got.begin(), got.end(), model.begin()).first;
    ASSERT_TRUE(bad == got.end()) << when << ", size " << model.size()
      << ": byte " << bad - got.begin() << " is " << int(*bad) << " not "
      << int(model[bad - got.begin()]);
  };
  unsigned seed = 1;
  for (int round = 0; round < 40; round++) {
    // write up to 5 blocks somewhere up to 8K after the end
    size_t off = rand_r(&seed) % (model.size() + 8192);
    std::string d(1 + rand_r(&seed) % 20000, 'a' + round % 26);
    ASSERT_EQ((int)d.size(), client->ll_write(fh, off, d.size(), d.c_str()));
    if (model.size() < off + d.size())
      model.resize(off + d.size(), '\0');
    model.replace(off, d.size(), d);
    if (round % 3 == 1) {
      ASSERT_EQ(0, client->ll_fsync(fh, false));
    }
    if (round % 3 == 2) {
      ASSERT_EQ(0, client->sync_fs());
      client->drop_caches();
    }
    size_t cut = 1 + rand_r(&seed) % model.size();
    struct ceph_statx sx = {};
    sx.stx_size = cut;
    ASSERT_EQ(0, client->ll_setattrx(in, &sx, CEPH_SETATTR_SIZE, myperm));
    model.resize(cut);
    check("after the cut");
    if (HasFatalFailure())
      break;
    if (round % 5 == 4) {
      ASSERT_EQ(0, client->sync_fs());
      client->drop_caches();
      check("from the OSDs");
      if (HasFatalFailure())
        break;
    }
  }
  ASSERT_EQ(0, client->ll_release(fh));
  client->ll_put(in);
  ASSERT_EQ(0, client->ll_unlink(root, name.c_str(), myperm));
}
