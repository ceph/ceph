// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdlib>
#include <memory>
#include <string.h>

#include "include/inline_memory.h"
#include "gtest/gtest.h"

class MemoryIsZeroBigTest : public ::testing::TestWithParam<size_t> {};
class MemoryIsZeroSmallTest : public ::testing::TestWithParam<size_t> {};

TEST_P(MemoryIsZeroBigTest, MemoryIsZeroTestBig) {
  size_t size = GetParam();
  char *data = (char *)malloc(sizeof(char) * size);
  memset(data, 0, sizeof(char) * size);
  EXPECT_TRUE(mem_is_zero(data, size));

  size_t pos = rand() % size;
  data[pos] = 'a';
  EXPECT_FALSE(mem_is_zero(data, size));

  free(data);
}

TEST_P(MemoryIsZeroSmallTest, MemoryIsZeroTestSmall) {
  size_t size = GetParam();
  for (size_t i = 0; i < size; i++) {
    auto data = std::make_unique<char[]>(size);
    EXPECT_TRUE(mem_is_zero(data.get(), size));

    data[i] = 'a';
    EXPECT_FALSE(mem_is_zero(data.get(), size));
  }
}

INSTANTIATE_TEST_SUITE_P(MemoryIsZeroSmallTests, MemoryIsZeroSmallTest,
                        ::testing::Values(1, 4, 7, 8, 12, 28, 60, 64));

INSTANTIATE_TEST_SUITE_P(MemoryIsZeroBigTests, MemoryIsZeroBigTest,
                        ::testing::Values(1024, 4096, 8192, 64 * 1024));
