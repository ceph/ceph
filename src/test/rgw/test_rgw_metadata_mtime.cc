// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#include "rgw_metadata_mtime.h"
#include <gtest/gtest.h>

namespace rgw::metadata {
namespace {
ceph::real_time at(int64_t nanoseconds)
{
  return ceph::real_time{std::chrono::nanoseconds{nanoseconds}};
}

TEST(MetadataMtime, UsesWallClockWhenNewer)
{
  EXPECT_EQ(at(1000), next_internal_mtime(at(10), at(0), at(1000)));
}

TEST(MetadataMtime, AdvancesBeyondPublicMtimeOnClockRollback)
{
  EXPECT_EQ(at(101), next_internal_mtime(at(100), at(0), at(10)));
}

TEST(MetadataMtime, AdvancesBeyondPreviousInternalMtime)
{
  EXPECT_EQ(at(1001), next_internal_mtime(at(100), at(1000), at(10)));
}

TEST(MetadataMtime, AdvancesWhenWallClockDoesNotMove)
{
  const auto first = next_internal_mtime(at(100), at(0), at(1000));
  ASSERT_TRUE(first);
  const auto second = next_internal_mtime(at(100), *first, at(1000));
  ASSERT_TRUE(second);
  EXPECT_EQ(at(1001), *second);
}

TEST(MetadataMtime, PublicMtimeCanExceedExistingInternalMtime)
{
  EXPECT_EQ(at(2001), next_internal_mtime(at(2000), at(1000), at(1500)));
}

TEST(MetadataMtime, HandlesRestoreTimestampAheadOfPublicMtime)
{
  EXPECT_EQ(at(5001), next_internal_mtime(at(100), at(5000), at(4000)));
}

TEST(MetadataMtime, RefusesOverflowOfPublicClock)
{
  EXPECT_FALSE(next_internal_mtime(ceph::real_time::max(), at(0), at(10)));
}

TEST(MetadataMtime, RefusesOverflowOfInternalClock)
{
  EXPECT_FALSE(next_internal_mtime(at(10), ceph::real_time::max(), at(10)));
}
} // anonymous namespace
} // namespace rgw::metadata
