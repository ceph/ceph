// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdlib>
#include <cstring>
#include <iostream>

#include "common/Clock.h"
#include "include/inline_memory.h"
#include "include/utime.h"
#include <gtest/gtest.h>

class MemoryIsZeroPerformance : public ::testing::TestWithParam<size_t> {};

TEST_P(MemoryIsZeroPerformance, MemoryIsZeroPerformanceTest) {
  constexpr size_t ITER = 1000000;
  utime_t start;
  utime_t end;

  size_t size = GetParam();
  char *data = (char *)malloc(size);
  memset(data, 0, size);

  bool res = false;
  start = ceph_clock_now();
  for (size_t i = 0; i < ITER; i++) {
    res = mem_is_zero(data, size);
  }
  end = ceph_clock_now();

  std::cout << "iterators=" << ITER
            << " size= " << size
            << " time=" << (double)(end - start)
            << std::endl;

  ASSERT_TRUE(res);
  free(data);
}

INSTANTIATE_TEST_SUITE_P(MemoryIsZeroPerformanceTests, MemoryIsZeroPerformance,
                        ::testing::Values(1024, 2048, 4096, 8192, 64 * 1024));
