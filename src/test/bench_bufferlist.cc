// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU Library Public License as published by
 * the Free Software Foundation; either version 2, or (at your option)
 * any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Library Public License for more details.
 *
 */

#include <array>
#include <iostream>
#include <vector>

#include "common/Clock.h"
#include "include/buffer.h"
#include "include/utime.h"
#include <gtest/gtest.h>

using namespace std;

void bench_buffer_alloc(int size, int num)
{
  utime_t start = ceph_clock_now();
  for (int i=0; i<num; ++i) {
    bufferptr p = buffer::create(size);
    p.zero();
  }
  utime_t end = ceph_clock_now();
  cout << num << " alloc of size " << size
       << " in " << (end - start) << std::endl;
}

TEST(Buffer, BenchAlloc) {
  const int n = 1000000;
  bench_buffer_alloc(16384, n);
  bench_buffer_alloc(4096, n);
  bench_buffer_alloc(1024, n);
  bench_buffer_alloc(256, n);
  bench_buffer_alloc(32, n);
  bench_buffer_alloc(4, n);
}

TEST(BufferPtr, copy_out_bench) {
  for (int s=1; s<=8; s*=2) {
    utime_t start = ceph_clock_now();
    int buflen = 1048576;
    int count = 1000;
    uint64_t v;
    for (int i=0; i<count; ++i) {
      bufferptr bp(buflen);
      for (int64_t j=0; j<buflen; j += s) {
	bp.copy_out(j, s, (char *)&v);
      }
    }
    utime_t end = ceph_clock_now();
    cout << count << " fills of buffer len " << buflen
	 << " with " << s << " byte copy_out in "
	 << (end - start) << std::endl;
  }
}

TEST(BufferPtr, copy_in_bench) {
  for (int s=1; s<=8; s*=2) {
    utime_t start = ceph_clock_now();
    int buflen = 1048576;
    int count = 1000;
    for (int i=0; i<count; ++i) {
      bufferptr bp(buflen);
      for (int64_t j=0; j<buflen; j += s) {
	bp.copy_in(j, s, (char *)&j, false);
      }
    }
    utime_t end = ceph_clock_now();
    cout << count << " fills of buffer len " << buflen
	 << " with " << s << " byte copy_in in "
	 << (end - start) << std::endl;
  }
}

TEST(BufferPtr, append_bench) {
  char src[1048576];
  memset(src, 0, sizeof(src));
  for (int s=4; s<=16384; s*=4) {
    utime_t start = ceph_clock_now();
    int buflen = 1048576;
    int count = 4000;
    for (int i=0; i<count; ++i) {
      bufferptr bp(buflen);
      bp.set_length(0);
      for (int64_t j=0; j<buflen; j += s) {
	bp.append(src + j, s);
      }
    }
    utime_t end = ceph_clock_now();
    cout << count << " fills of buffer len " << buflen
	 << " with " << s << " byte appends in "
	 << (end - start) << std::endl;
  }
}

static void bench_bufferlistiter_deref(const size_t step,
				       const size_t bufsize,
				       const size_t bufnum) {
  const std::string buf(bufsize, 'a');
  ceph::bufferlist bl;

  for (size_t i = 0; i < bufnum; i++) {
    bl.append(ceph::bufferptr(buf.c_str(), buf.size()));
  }

  utime_t start = ceph_clock_now();
  bufferlist::iterator iter = bl.begin();
  while (iter.get_remaining() >= step) {
    iter += step;
  }
  utime_t end = ceph_clock_now();
  EXPECT_EQ((bufsize * bufnum) % step, iter.get_remaining());
  cout << bufsize * bufnum << " derefs over bl with " << bufnum
       << " buffers, each " << bufsize << " bytes long"
       << " in " << (end - start) << std::endl;
}

TEST(BufferListIterator, BenchDeref) {
  bench_bufferlistiter_deref(1, 1, 4096000);
  bench_bufferlistiter_deref(1, 10, 409600);
  bench_bufferlistiter_deref(1, 100, 40960);
  bench_bufferlistiter_deref(1, 1000, 4096);

  bench_bufferlistiter_deref(4, 1, 1024000);
  bench_bufferlistiter_deref(4, 10, 102400);
  bench_bufferlistiter_deref(4, 100, 10240);
  bench_bufferlistiter_deref(4, 1000, 1024);
}

void bench_bufferlist_alloc(int size, int num, int per)
{
  utime_t start = ceph_clock_now();
  for (int i=0; i<num; ++i) {
    bufferlist bl;
    for (int j=0; j<per; ++j)
      bl.push_back(buffer::ptr_node::create(buffer::create(size)));
  }
  utime_t end = ceph_clock_now();
  cout << num << " alloc of size " << size
       << " in " << (end - start) << std::endl;
}

TEST(BufferList, BenchAlloc) {
  const int n = 100000;
  bench_bufferlist_alloc(32768, n, 16);
  bench_bufferlist_alloc(25000, n, 16);
  bench_bufferlist_alloc(16384, n, 16);
  bench_bufferlist_alloc(10000, n, 16);
  bench_bufferlist_alloc(8192, n, 16);
  bench_bufferlist_alloc(6000, n, 16);
  bench_bufferlist_alloc(4096, n, 16);
  bench_bufferlist_alloc(1024, n, 16);
  bench_bufferlist_alloc(256, n, 16);
  bench_bufferlist_alloc(32, n, 16);
  bench_bufferlist_alloc(4, n, 16);
}

/*
 * append_bench tests now have multiple variants:
 *
 * Version 1 tests allocate a single bufferlist during loop iteration.
 * Ultimately very little memory is utilized since the bufferlist immediately
 * drops out of scope. This was the original variant of these tests but showed
 * unexpected performance characteristics that appears to be tied to tcmalloc
 * and/or kernel behavior depending on the bufferlist size and step size.
 *
 * Version 2 tests allocate a configurable number of bufferlists that are
 * replaced round-robin during loop iteration.  Version 2 tests are designed
 * to better mimic performance when multiple bufferlists are in memory at the
 * same time.  During testing this showed more consistent and seemingly
 * accurate behavior across bufferlist and step sizes.
 */

TEST(BufferList, append_bench_with_size_hint) {
  std::array<char, 1048576> src = { 0, };

  for (size_t step = 4; step <= 16384; step *= 4) {
    const utime_t start = ceph_clock_now();

    constexpr size_t rounds = 4000;
    for (size_t r = 0; r < rounds; ++r) {
      ceph::bufferlist bl(std::size(src));
      for (auto iter = std::begin(src);
	   iter != std::end(src);
	   iter = std::next(iter, step)) {
	bl.append(&*iter, step);
      }
    }
    cout << rounds << " fills of buffer len " << src.size()
	 << " with " << step << " byte appends in "
	 << (ceph_clock_now() - start) << std::endl;
  }
}

TEST(BufferList, append_bench_with_size_hint2) {
  std::array<char, 1048576> src = { 0, };
  constexpr size_t rounds = 4000;
  constexpr int conc_bl = 400;
  std::vector<ceph::bufferlist*> bls(conc_bl);

  for (int i = 0; i < conc_bl; i++) {
    bls[i] = new ceph::bufferlist;
  }
  for (size_t step = 4; step <= 16384; step *= 4) {
    const utime_t start = ceph_clock_now();
    for (size_t r = 0; r < rounds; ++r) {
      delete bls[r % conc_bl];
      bls[r % conc_bl] = new ceph::bufferlist(std::size(src));
      for (auto iter = std::begin(src);
           iter != std::end(src);
           iter = std::next(iter, step)) {
        bls[r % conc_bl]->append(&*iter, step);
      }
    }
    cout << rounds << " fills of buffer len " << src.size()
         << " with " << step << " byte appends in "
         << (ceph_clock_now() - start) << std::endl;
  }
  for (int i = 0; i < conc_bl; i++) {
    delete bls[i];
  }
}

TEST(BufferList, append_bench) {
  std::array<char, 1048576> src = { 0, };
  for (size_t step = 4; step <= 16384; step *= 4) {
    const utime_t start = ceph_clock_now();
    constexpr size_t rounds = 4000;
    for (size_t r = 0; r < rounds; ++r) {
      ceph::bufferlist bl;
      for (auto iter = std::begin(src);
	   iter != std::end(src);
	   iter = std::next(iter, step)) {
	bl.append(&*iter, step);
      }
    }
    cout << rounds << " fills of buffer len " << src.size()
	 << " with " << step << " byte appends in "
	 << (ceph_clock_now() - start) << std::endl;
  }
}

TEST(BufferList, append_bench2) {
  std::array<char, 1048576> src = { 0, };
  constexpr size_t rounds = 4000;
  constexpr int conc_bl = 400;
  std::vector<ceph::bufferlist*> bls(conc_bl);

  for (int i = 0; i < conc_bl; i++) {
    bls[i] = new ceph::bufferlist;
  }
  for (size_t step = 4; step <= 16384; step *= 4) {
    const utime_t start = ceph_clock_now();
    for (size_t r = 0; r < rounds; ++r) {
      delete bls[r % conc_bl];
      bls[r % conc_bl] = new ceph::bufferlist;
      for (auto iter = std::begin(src);
	   iter != std::end(src);
	   iter = std::next(iter, step)) {
	bls[r % conc_bl]->append(&*iter, step);
      }
    }
    cout << rounds << " fills of buffer len " << src.size()
	 << " with " << step << " byte appends in "
	 << (ceph_clock_now() - start) << std::endl;
  }
  for (int i = 0; i < conc_bl; i++) {
    delete bls[i];
  }
}

TEST(BufferList, append_hole_bench) {
  constexpr size_t targeted_bl_size = 1048576;

  for (size_t step = 512; step <= 65536; step *= 2) {
    const utime_t start = ceph_clock_now();
    constexpr size_t rounds = 80000;
    for (size_t r = 0; r < rounds; ++r) {
      ceph::bufferlist bl;
      while (bl.length() < targeted_bl_size) {
	bl.append_hole(step);
      }
    }
    cout << rounds << " fills of buffer len " << targeted_bl_size
	 << " with " << step << " byte long append_hole in "
	 << (ceph_clock_now() - start) << std::endl;
  }
}

TEST(BufferList, append_hole_bench2) {
  constexpr size_t targeted_bl_size = 1048576;
  constexpr size_t rounds = 80000;
  constexpr int conc_bl = 400;
  std::vector<ceph::bufferlist*> bls(conc_bl);

  for (int i = 0; i < conc_bl; i++) {
    bls[i] = new ceph::bufferlist;
  }
  for (size_t step = 512; step <= 65536; step *= 2) {
    const utime_t start = ceph_clock_now();
    for (size_t r = 0; r < rounds; ++r) {
      delete bls[r % conc_bl];
      bls[r % conc_bl] = new ceph::bufferlist;
      while (bls[r % conc_bl]->length() < targeted_bl_size) {
	bls[r % conc_bl]->append_hole(step);
      }
    }
    cout << rounds << " fills of buffer len " << targeted_bl_size
	 << " with " << step << " byte long append_hole in "
	 << (ceph_clock_now() - start) << std::endl;
  }
  for (int i = 0; i < conc_bl; i++) {
    delete bls[i];
  }
}

TEST(BufferList, crc32c_append_perf) {
  int len = 256 * 1024 * 1024;
  bufferptr a(len);
  bufferptr b(len);
  bufferptr c(len);
  bufferptr d(len);
  std::cout << "populating large buffers (a, b=c=d)" << std::endl;
  char *pa = a.c_str();
  char *pb = b.c_str();
  char *pc = c.c_str();
  char *pd = c.c_str();
  for (int i=0; i<len; i++) {
    pa[i] = (i & 0xff) ^ 73;
    pb[i] = (i & 0xff) ^ 123;
    pc[i] = (i & 0xff) ^ 123;
    pd[i] = (i & 0xff) ^ 123;
  }

  // track usage of cached crcs
  buffer::track_cached_crc(true);

  [[maybe_unused]] int base_cached = buffer::get_cached_crc();
  [[maybe_unused]] int base_cached_adjusted = buffer::get_cached_crc_adjusted();

  bufferlist bla;
  bla.push_back(a);
  bufferlist blb;
  blb.push_back(b);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = bla.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "a.crc32c(0) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 1138817026u);
  }
  ceph_assert(buffer::get_cached_crc() == 0 + base_cached);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = bla.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "a.crc32c(0) (again) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 1138817026u);
  }
  ceph_assert(buffer::get_cached_crc() == 1 + base_cached);

  {
    utime_t start = ceph_clock_now();
    uint32_t r = bla.crc32c(5);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "a.crc32c(5) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 3239494520u);
  }
  ceph_assert(buffer::get_cached_crc() == 1 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 1 + base_cached_adjusted);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = bla.crc32c(5);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "a.crc32c(5) (again) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 3239494520u);
  }
  ceph_assert(buffer::get_cached_crc() == 1 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 2 + base_cached_adjusted);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = blb.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "b.crc32c(0) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 2481791210u);
  }
  ceph_assert(buffer::get_cached_crc() == 1 + base_cached);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = blb.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)len / (float)(1024*1024) / (float)(end - start);
    std::cout << "b.crc32c(0) (again)= " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 2481791210u);
  }
  ceph_assert(buffer::get_cached_crc() == 2 + base_cached);

  bufferlist ab;
  ab.push_back(a);
  ab.push_back(b);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = ab.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)ab.length() / (float)(1024*1024) / (float)(end - start);
    std::cout << "ab.crc32c(0) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 2988268779u);
  }
  ceph_assert(buffer::get_cached_crc() == 3 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 3 + base_cached_adjusted);
  bufferlist ac;
  ac.push_back(a);
  ac.push_back(c);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = ac.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)ac.length() / (float)(1024*1024) / (float)(end - start);
    std::cout << "ac.crc32c(0) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 2988268779u);
  }
  ceph_assert(buffer::get_cached_crc() == 4 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 3 + base_cached_adjusted);

  bufferlist ba;
  ba.push_back(b);
  ba.push_back(a);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = ba.crc32c(0);
    utime_t end = ceph_clock_now();
    float rate = (float)ba.length() / (float)(1024*1024) / (float)(end - start);
    std::cout << "ba.crc32c(0) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 169240695u);
  }
  ceph_assert(buffer::get_cached_crc() == 5 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 4 + base_cached_adjusted);
  {
    utime_t start = ceph_clock_now();
    uint32_t r = ba.crc32c(5);
    utime_t end = ceph_clock_now();
    float rate = (float)ba.length() / (float)(1024*1024) / (float)(end - start);
    std::cout << "ba.crc32c(5) = " << r << " at " << rate << " MB/sec" << std::endl;
    ASSERT_EQ(r, 1265464778u);
  }
  ceph_assert(buffer::get_cached_crc() == 5 + base_cached);
  ceph_assert(buffer::get_cached_crc_adjusted() == 6 + base_cached_adjusted);

  cout << "crc cache hits (same start) = " << buffer::get_cached_crc() << std::endl;
  cout << "crc cache hits (adjusted) = " << buffer::get_cached_crc_adjusted() << std::endl;
}
