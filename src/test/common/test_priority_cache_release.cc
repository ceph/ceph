// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "gtest/gtest.h"
#include "common/PriorityCache.h"

using namespace PriorityCache;

namespace {

constexpr uint64_t MiB = 1ull << 20;
constexpr uint64_t GiB = 1ull << 30;

HeapReleaseParams params(double free_reserve_ratio, uint64_t max_bytes)
{
  HeapReleaseParams p;
  p.free_reserve_ratio = free_reserve_ratio;
  p.max_bytes = max_bytes;
  return p;
}

} // anonymous namespace

// Only a zero ratio together with a zero max_bytes selects the old
// release-everything mode.
TEST(PriorityCacheRelease, ReleaseAllAtOnceMode)
{
  EXPECT_TRUE(HeapReleaseParams().release_all_at_once());
  EXPECT_TRUE(params(0, 0).release_all_at_once());
  EXPECT_FALSE(params(0.05, 0).release_all_at_once());
  EXPECT_FALSE(params(0, 256 * MiB).release_all_at_once());
}

// The full limit is kept up to 2 limits below the target, then linearly
// less, and nothing from 1 limit below the target on.
TEST(PriorityCacheRelease, FreeToKeepFollowsInUse)
{
  const uint64_t target = 4 * GiB;
  const auto p = params(0.0625, 256 * MiB);  // limit 256 MiB
  EXPECT_EQ(256 * MiB, get_free_to_keep(p, target, 1 * GiB));
  EXPECT_EQ(256 * MiB, get_free_to_keep(p, target, target - 512 * MiB));
  EXPECT_EQ(128 * MiB, get_free_to_keep(p, target, target - 384 * MiB));
  EXPECT_EQ(0u, get_free_to_keep(p, target, target - 256 * MiB));
  EXPECT_EQ(0u, get_free_to_keep(p, target, target - 1 * MiB));
  EXPECT_EQ(0u, get_free_to_keep(p, target, target));
}

// Memory in use above the target must not wrap around into a huge
// headroom, which would keep the full limit instead of nothing.
TEST(PriorityCacheRelease, InUseAboveTargetKeepsNothing)
{
  const auto p = params(0.0625, 256 * MiB);
  EXPECT_EQ(0u, get_free_to_keep(p, 4 * GiB, 5 * GiB));
  EXPECT_EQ(0u, get_free_to_keep(p, 4 * GiB, UINT64_MAX / 2));
}

// The limit follows the target, but never exceeds MAX_FREE_RESERVE.
TEST(PriorityCacheRelease, KeptLimitScalesWithTargetUpToCap)
{
  const auto p = params(0.05, 0);
  EXPECT_EQ(32 * MiB, get_free_to_keep(p, 640 * MiB, 0));
  EXPECT_EQ(64 * MiB, get_free_to_keep(p, 1280 * MiB, 0));
  EXPECT_EQ(MAX_FREE_RESERVE, get_free_to_keep(p, 64 * GiB, 10 * GiB));
}

// A zero ratio keeps nothing, even far below the target.
TEST(PriorityCacheRelease, ZeroRatioKeepsNothing)
{
  EXPECT_EQ(0u, get_free_to_keep(params(0, 4 * GiB), 16 * GiB, 1 * GiB));
}

// Nothing is released while free memory is within what is kept.
TEST(PriorityCacheRelease, NothingToReleaseWithinKept)
{
  const auto p = params(0.0625, 256 * MiB);
  EXPECT_EQ(0u, get_bytes_to_release(p, 4 * GiB, 2 * GiB, 200 * MiB,
                                     256 * MiB));
  EXPECT_EQ(0u, get_bytes_to_release(p, 4 * GiB, 2 * GiB, 256 * MiB,
                                     256 * MiB));
}

// Below the target the free memory above what is kept is released, at
// most max_bytes of it.
TEST(PriorityCacheRelease, BelowTargetCappedByMaxBytes)
{
  const auto p = params(0.0625, 256 * MiB);
  EXPECT_EQ(44 * MiB, get_bytes_to_release(p, 4 * GiB, 2 * GiB, 300 * MiB,
                                           256 * MiB));
  EXPECT_EQ(256 * MiB, get_bytes_to_release(p, 4 * GiB, 3 * GiB, 1 * GiB,
                                            0));
}

// Above the target at least the excess is released, even if it is more
// than max_bytes, but never more than the free memory above what is kept.
TEST(PriorityCacheRelease, AboveTargetReleasesOvershoot)
{
  const auto p = params(0.0625, 256 * MiB);
  // 6 GiB mapped, 3 GiB of it free, 2 GiB above the target
  EXPECT_EQ(2 * GiB, get_bytes_to_release(p, 4 * GiB, 6 * GiB, 3 * GiB,
                                          256 * MiB));
  // excess smaller than max_bytes: max_bytes still applies
  EXPECT_EQ(256 * MiB, get_bytes_to_release(p, 4 * GiB, 4 * GiB + 100 * MiB,
                                            1 * GiB, 0));
  // excess larger than the free memory: only the free memory can go
  EXPECT_EQ(100 * MiB, get_bytes_to_release(p, 4 * GiB, 5 * GiB, 100 * MiB,
                                            0));
}

// max_bytes == 0 means no limit.
TEST(PriorityCacheRelease, ZeroMaxBytesMeansNoLimit)
{
  EXPECT_EQ(56 * MiB, get_bytes_to_release(params(0.125, 0), 64 * MiB,
                                           64 * MiB, 64 * MiB, 8 * MiB));
}
