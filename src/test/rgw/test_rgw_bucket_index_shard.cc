// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "gtest/gtest.h"
#include "rgw/rgw_bucket_layout.h"

TEST(BucketIndexShard, AllShardsWildcard)
{
  EXPECT_TRUE(rgw::is_valid_bucket_index_shard(-1, 37));
  EXPECT_TRUE(rgw::is_valid_bucket_index_shard(-1, 0));
}

TEST(BucketIndexShard, ShardedRange)
{
  constexpr uint32_t n = 37;
  EXPECT_TRUE(rgw::is_valid_bucket_index_shard(0, n));
  EXPECT_TRUE(rgw::is_valid_bucket_index_shard(36, n));
  EXPECT_FALSE(rgw::is_valid_bucket_index_shard(37, n));
  EXPECT_FALSE(rgw::is_valid_bucket_index_shard(100, n));
}

TEST(BucketIndexShard, Unsharded)
{
  EXPECT_TRUE(rgw::is_valid_bucket_index_shard(0, 0));
  EXPECT_FALSE(rgw::is_valid_bucket_index_shard(1, 0));
}