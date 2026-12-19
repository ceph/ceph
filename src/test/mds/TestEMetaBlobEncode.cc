// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <chrono>
#include <iostream>
#include <string>

#include "gtest/gtest.h"

#include "include/ceph_features.h"
#include "mds/CDir.h"
#include "mds/CInode.h"
#include "mds/events/EMetaBlob.h"

namespace {

// A metablob shaped like a large subtree map: one lump per dirfrag, each
// with one primary dentry carrying a directory inode.
void fill(EMetaBlob& mb, unsigned nlumps)
{
  auto fnode = CDir::allocate_fnode();
  fragtree_t fragtree;
  bufferlist snapbl;
  for (unsigned i = 0; i < nlumps; i++) {
    auto& lump = mb.add_dir(dirfrag_t(inodeno_t(0x10000000000ull + i),
                                      frag_t()), fnode, false);
    auto in = CInode::allocate_inode();
    in->ino = inodeno_t(0x20000000000ull + i);
    in->mode = S_IFDIR | 0755;
    in->version = i + 1;
    in->dir_layout.dl_dir_hash = 2;
    auto xattrs = CInode::allocate_xattr_map();
    (*xattrs)["user.n"] = ceph::buffer::copy(std::to_string(i).c_str(),
                                             std::to_string(i).size());
    lump._get_dfull().emplace_back("dir" + std::to_string(i), "", 2,
                                   CEPH_NOSNAP, i + 1, in, fragtree,
                                   (i % 3) ? nullptr : xattrs, "", 0,
                                   snapbl, i % 2, nullptr);
    lump.nfull++;
  }
}

} // namespace

TEST(EMetaBlob, ParallelLumpEncodeMatchesSerial)
{
  const uint64_t features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  for (unsigned nlumps : {0u, 1u, 63u, 64u, 65u, 1000u, 20000u}) {
    for (unsigned nthreads : {1u, 2u, 4u, 7u}) {
      EMetaBlob serial, parallel;
      fill(serial, nlumps);
      fill(parallel, nlumps);

      bufferlist a, b;
      serial.encode(a, features);
      parallel.encode_lumps_parallel(features, nthreads);
      parallel.encode(b, features);
      ASSERT_EQ(a.length(), b.length()) << nlumps << " lumps, "
                                        << nthreads << " threads";
      ASSERT_TRUE(a.contents_equal(b)) << nlumps << " lumps, "
                                       << nthreads << " threads";

      // The encoded lumps still decode to the same metablob.
      EMetaBlob back;
      auto p = b.cbegin();
      back.decode(p);
      bufferlist c;
      back.encode(c, features);
      ASSERT_TRUE(a.contents_equal(c));
    }
  }
}

TEST(EMetaBlob, ParallelLumpEncodeTime)
{
  const uint64_t features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  const unsigned nlumps = 150000;
  using clock = std::chrono::steady_clock;
  for (unsigned nthreads : {1u, 2u, 4u, 8u}) {
    EMetaBlob mb;
    fill(mb, nlumps);
    auto start = clock::now();
    if (nthreads > 1)
      mb.encode_lumps_parallel(features, nthreads);
    bufferlist bl;
    mb.encode(bl, features);
    auto ms = std::chrono::duration<double, std::milli>(clock::now() - start);
    std::cout << nlumps << " lumps, " << nthreads << " threads: "
              << bl.length() << " bytes in " << ms.count() << " ms"
              << std::endl;
  }
}
