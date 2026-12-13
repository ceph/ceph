// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "cls/user/cls_user_client.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"
#include "gtest/gtest.h"

#include <list>
#include <iterator>
#include <optional>
#include <system_error>
#include <utility>
#include <vector>
#include "include/expected.hpp"
using ceph::test::PoolType;
using ceph::test::pool_type_name;
using ceph::test::create_pool_by_type;
using ceph::test::destroy_pool_by_type;

TEST(cls_user_list_buckets_ret, list_and_vector_wire_formats_match)
{
  cls_user_bucket_entry entry;
  entry.bucket.name = "bucket";
  entry.bucket.marker = "marker";
  entry.bucket.bucket_id = "bucket-id";
  entry.size = 42;
  entry.size_rounded = 4096;
  entry.count = 3;

  const std::list legacy_entries {entry};
  ceph::buffer::list legacy;
  ENCODE_START(1, 1, legacy);
  encode(legacy_entries, legacy);
  encode(std::string {"next"}, legacy);
  encode(true, legacy);
  ENCODE_FINISH(legacy);

  cls_user_list_buckets_ret current;
  current.entries.push_back(std::move(entry));
  current.marker = "next";
  current.truncated = true;

  ceph::buffer::list contiguous;
  encode(current, contiguous);
  EXPECT_TRUE(legacy.contents_equal(contiguous));

  cls_user_list_buckets_ret decoded;
  auto cursor = legacy.cbegin();
  decode(decoded, cursor);

  ASSERT_EQ(1, std::size(decoded.entries));
  EXPECT_EQ("bucket", decoded.entries.front().bucket.name);
  EXPECT_EQ("next", decoded.marker);
  EXPECT_TRUE(decoded.truncated);
}

class TestClsUserBuckets : public ceph::test::ClsTestFixture {
 protected:
  int set(const std::string& oid, cls_user_bucket_entry entry)
  {
    std::list entries {std::move(entry)};
    librados::ObjectWriteOperation operation;
    cls_user_set_buckets(operation, entries, true);

    return ioctx.operate(oid, &operation);
  }

  int remove(const std::string& oid, const cls_user_bucket& bucket)
  {
    librados::ObjectWriteOperation operation;
    cls_user_remove_bucket(operation, bucket);

    return ioctx.operate(oid, &operation);
  }

  auto list(const std::string& oid) -> std::vector<cls_user_bucket_entry>
  {
    std::vector<cls_user_bucket_entry> entries;
    std::string marker;
    auto truncated = false;
    auto result = 0;
    librados::ObjectReadOperation operation;
    cls_user_bucket_list(
      operation, {}, {}, 100, entries, &marker, &truncated, &result);

    const auto ret = ioctx.operate(oid, &operation, nullptr);

    if (ret < 0 || result < 0) {
      throw std::system_error(
        ret < 0 ? ret : result, std::system_category());
    }

    return entries;
  }
};

TEST_P(TestClsUserBuckets, stale_remove_preserves_replacement_instance)
{
  const std::string oid = __PRETTY_FUNCTION__;
  cls_user_bucket_entry replacement;
  replacement.bucket.name = "bucket";
  replacement.bucket.marker = "replacement";
  replacement.bucket.bucket_id = "replacement";

  ASSERT_EQ(0, ioctx.create(oid, true));
  ASSERT_EQ(0, set(oid, replacement));

  auto stale = replacement.bucket;
  stale.marker = "stale";
  stale.bucket_id = "stale";

  ASSERT_EQ(0, remove(oid, stale));

  const auto after_stale_remove = list(oid);

  ASSERT_EQ(1, std::size(after_stale_remove));
  EXPECT_EQ(
    replacement.bucket.bucket_id,
    after_stale_remove.front().bucket.bucket_id);

  ASSERT_EQ(0, remove(oid, replacement.bucket));
  EXPECT_TRUE(std::empty(list(oid)));

  // An empty instance ID retains the historical name-only operation:
  ASSERT_EQ(0, set(oid, replacement));
  auto name_only = replacement.bucket;
  name_only.bucket_id.clear();

  ASSERT_EQ(0, remove(oid, name_only));
  EXPECT_TRUE(std::empty(list(oid)));
}

INSTANTIATE_TEST_SUITE_P(
  PoolTypes,
  TestClsUserBuckets,
  ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
  [](const ::testing::TestParamInfo<PoolType>& info) {
    return pool_type_name(info.param);
  });

// test fixture with helper functions
class TestClsAccount : public ceph::test::ClsTestFixture {
  // Inherits: rados, ioctx, pool_name, pool_type, SetUp(), TearDown()
 protected:
  int add(const std::string& oid, const cls_user_account_resource& entry,
          bool exclusive, uint32_t limit)
  {
    librados::ObjectWriteOperation op;
    cls_user_account_resource_add(op, entry, exclusive, limit);
    return ioctx.operate(oid, &op);
  }

  auto get(const std::string& oid, std::string_view name)
      -> tl::expected<cls_user_account_resource, int>
  {
    librados::ObjectReadOperation op;
    cls_user_account_resource resource;
    int r2 = 0;
    cls_user_account_resource_get(op, name, resource, &r2);

    int r1 = ioctx.operate(oid, &op, nullptr);
    if (r1 < 0) return tl::unexpected(r1);
    if (r2 < 0) return tl::unexpected(r2);
    return resource;
  }

  int rm(const std::string& oid, std::string_view name)
  {
    librados::ObjectWriteOperation op;
    cls_user_account_resource_rm(op, name);
    return ioctx.operate(oid, &op);
  }

  int list(const std::string& oid, std::string_view marker,
           std::string_view path_prefix, uint32_t max_entries,
           std::vector<cls_user_account_resource>& entries, bool& truncated,
           std::string& next_marker, int& ret)
  {
    librados::ObjectReadOperation op;
    cls_user_account_resource_list(op, marker, path_prefix, max_entries,
                                   entries, &truncated, &next_marker, &ret);
    return ioctx.operate(oid, &op, nullptr);
  }

  auto list_all(const std::string& oid,
                std::string_view path_prefix = "",
                uint32_t max_chunk = 1000)
    -> std::vector<cls_user_account_resource>
  {
    std::vector<cls_user_account_resource> all_entries;
    std::string marker;
    bool truncated = true;

    while (truncated) {
      std::vector<cls_user_account_resource> entries;
      std::string next_marker;
      int r2 = 0;
      int r1 = list(oid, marker, path_prefix, max_chunk,
                    entries, truncated, next_marker, r2);
      if (r1 < 0) throw std::system_error(r1, std::system_category());
      if (r2 < 0) throw std::system_error(r2, std::system_category());
      marker = std::move(next_marker);
      std::move(entries.begin(), entries.end(),
                std::back_inserter(all_entries));
    }
    return all_entries;
  }
};

template <typename ...Args>
std::vector<cls_user_account_resource> make_list(Args&& ...args)
{
  return {std::forward<Args>(args)...};
}

bool operator==(const cls_user_account_resource& lhs,
                const cls_user_account_resource& rhs)
{
  if (lhs.name != rhs.name) {
    return false;
  }
  return lhs.path == rhs.path;
  // ignore metadata
}
std::ostream& operator<<(std::ostream& out, const cls_user_account_resource& r)
{
  return out << r.path << r.name;
}

TEST_P(TestClsAccount, add)
{
  const std::string oid = __PRETTY_FUNCTION__;
  const auto u1 = cls_user_account_resource{.name = "user1"};
  const auto u2 = cls_user_account_resource{.name = "user2"};
  const auto u3 = cls_user_account_resource{.name = "USER2"};
  EXPECT_EQ(-EUSERS, add(oid, u1, true, 0));
  EXPECT_EQ(0, add(oid, u1, true, 1));
  EXPECT_EQ(-EUSERS, add(oid, u2, true, 1));
  EXPECT_EQ(-EEXIST, add(oid, u1, true, 1));
  EXPECT_EQ(0, add(oid, u1, false, 1)); // allow overwrite at limit
  EXPECT_EQ(0, add(oid, u2, true, 2));
  EXPECT_EQ(-EEXIST, add(oid, u3, true, 2)); // case-insensitive match
}

TEST_P(TestClsAccount, get)
{
  const std::string oid = __PRETTY_FUNCTION__;
  const auto u1 = cls_user_account_resource{.name = "user1", .path = "A"};
  const auto u2 = cls_user_account_resource{.name = "USER1"};
  EXPECT_EQ(tl::unexpected(-ENOENT), get(oid, u1.name));
  EXPECT_EQ(-EUSERS, add(oid, u1, true, 0));
  EXPECT_EQ(tl::unexpected(-ENOENT), get(oid, u1.name));
  EXPECT_EQ(0, add(oid, u1, true, 1));
  EXPECT_EQ(u1, get(oid, u1.name));
  EXPECT_EQ(0, add(oid, u2, false, 1)); // overwrite with different case
  EXPECT_EQ(u2, get(oid, u1.name)); // accessible by the original name
}

TEST_P(TestClsAccount, rm)
{
  const std::string oid = __PRETTY_FUNCTION__;
  const auto u1 = cls_user_account_resource{.name = "user1"};
  const auto u2 = cls_user_account_resource{.name = "USER1"};
  EXPECT_EQ(-ENOENT, rm(oid, u1.name));
  ASSERT_EQ(0, add(oid, u1, true, 1));
  ASSERT_EQ(0, rm(oid, u1.name));
  EXPECT_EQ(-ENOENT, rm(oid, u1.name));
  ASSERT_EQ(0, add(oid, u1, true, 1));
  ASSERT_EQ(0, rm(oid, u2.name)); // case-insensitive match
}

TEST_P(TestClsAccount, list)
{
  const std::string oid = __PRETTY_FUNCTION__;
  const auto u1 = cls_user_account_resource{.name = "user1", .path = ""};
  const auto u2 = cls_user_account_resource{.name = "User2", .path = "A"};
  const auto u3 = cls_user_account_resource{.name = "user3", .path = "AA"};
  const auto u4 = cls_user_account_resource{.name = "User4", .path = ""};
  const auto u5 = cls_user_account_resource{.name = "USER1", .path = "z"};
  constexpr uint32_t max_users = 1024;

  ASSERT_EQ(0, ioctx.create(oid, true));
  ASSERT_EQ(make_list(), list_all(oid));
  ASSERT_EQ(0, add(oid, u1, true, max_users));
  EXPECT_EQ(make_list(u1), list_all(oid));
  ASSERT_EQ(0, add(oid, u2, true, max_users));
  ASSERT_EQ(0, add(oid, u3, true, max_users));
  ASSERT_EQ(0, add(oid, u4, true, max_users));
  EXPECT_EQ(make_list(u1, u2, u3, u4), list_all(oid, ""));
  EXPECT_EQ(make_list(u1, u2, u3, u4), list_all(oid, "", 1)); // paginated
  EXPECT_EQ(make_list(u2, u3), list_all(oid, "A"));
  EXPECT_EQ(make_list(u2, u3), list_all(oid, "A", 1)); // paginated
  EXPECT_EQ(make_list(u3), list_all(oid, "AA"));
  EXPECT_EQ(make_list(u3), list_all(oid, "AA", 1)); // paginated
  EXPECT_EQ(make_list(), list_all(oid, "AAu")); // don't match AAuser3
  ASSERT_EQ(0, rm(oid, u2.name));
  EXPECT_EQ(make_list(u1, u3, u4), list_all(oid, ""));
  EXPECT_EQ(make_list(u1, u3, u4), list_all(oid, "", 1)); // paginated
  ASSERT_EQ(0, add(oid, u5, false, max_users)); // overwrite u1
  EXPECT_EQ(make_list(u5, u3, u4), list_all(oid, ""));
}


INSTANTIATE_TEST_SUITE_P(, TestClsAccount,
  ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
  [](const ::testing::TestParamInfo<PoolType>& info) {
  return pool_type_name(info.param);
  }
);
