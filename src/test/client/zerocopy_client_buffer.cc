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

#include <cstring>
#include <limits>
#include <vector>

#include "client/ZeroCopyClient.h"
#include "gtest/gtest.h"

TEST(ZeroCopyClientBuffer, AllocBuffers)
{
  auto bl = ceph::ZeroCopyClient::alloc_buffers(0);
  EXPECT_EQ(0u, bl.length());
  EXPECT_EQ(0u, bl.get_num_buffers());

  constexpr size_t len = 8192;
  bl = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, bl.length());
  ASSERT_GE(bl.get_num_buffers(), 1u);

  // Writable Ceph-owned pages.
  char* p = bl.c_str();
  ASSERT_NE(nullptr, p);
  std::memset(p, 0xab, len);
  EXPECT_EQ(static_cast<char>(0xab), p[0]);
  EXPECT_EQ(static_cast<char>(0xab), p[len - 1]);
}

TEST(ZeroCopyClientBuffer, AllocRejectsOversizeRaw)
{
  // buffer::create_page_aligned takes unsigned; 4 GiB would truncate to 0
  // and assert. Return empty instead so C API can yield NULL.
  constexpr size_t oversize = static_cast<size_t>(1) << 32;
  if (oversize <= std::numeric_limits<unsigned>::max()) {
    GTEST_SKIP() << "unsigned is wide enough to hold 4 GiB";
  }
  auto bl = ceph::ZeroCopyClient::alloc_buffers(oversize);
  EXPECT_EQ(0u, bl.length());
  EXPECT_EQ(0u, bl.get_num_buffers());
}

TEST(ZeroCopyClientBuffer, BufferlistToIovec)
{
  constexpr size_t la = 8;
  constexpr size_t lb = 8;
  auto bla = ceph::ZeroCopyClient::alloc_buffers(la);
  auto blb = ceph::ZeroCopyClient::alloc_buffers(lb);
  ASSERT_EQ(la, bla.length());
  ASSERT_EQ(lb, blb.length());
  std::memset(bla.c_str(), 1, la);
  std::memset(blb.c_str(), 2, lb);

  ceph::bufferlist bl;
  bl.claim_append(bla);
  bl.claim_append(blb);
  ASSERT_EQ(la + lb, bl.length());
  ASSERT_EQ(2u, bl.get_num_buffers());

  struct iovec out[4];
  int n = ceph::ZeroCopyClient::bufferlist_to_iovec(bl, out, 4);
  ASSERT_EQ(2, n);
  EXPECT_EQ(la, out[0].iov_len);
  EXPECT_EQ(lb, out[1].iov_len);
  EXPECT_EQ(1, static_cast<unsigned char*>(out[0].iov_base)[0]);
  EXPECT_EQ(2, static_cast<unsigned char*>(out[1].iov_base)[0]);

  EXPECT_EQ(-ERANGE, ceph::ZeroCopyClient::bufferlist_to_iovec(bl, out, 1));

  ceph::bufferlist empty;
  EXPECT_EQ(0, ceph::ZeroCopyClient::bufferlist_to_iovec(empty, out, 4));
}

TEST(ZeroCopyClientBuffer, AsyncRequiresClient)
{
  ceph::ZeroCopyClient zc(nullptr);
  EXPECT_EQ(-EINVAL, zc.async_read(nullptr, 0, 0, [](ceph::IoResult&&) {}));
  EXPECT_EQ(-EINVAL, zc.async_write(
                         nullptr, 0, ceph::bufferlist{},
                         [](ceph::IoResult&&) {}, false, false));
  // null client still -EINVAL (empty payload would otherwise CB-complete as 0)
  EXPECT_EQ(-EINVAL, zc.write(nullptr, 0, ceph::bufferlist{}, false));
  EXPECT_EQ(-EINVAL, zc.read(nullptr, 0, 0, nullptr));
}
