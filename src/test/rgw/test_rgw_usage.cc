// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// SPDX-License-Identifier: LGPL-2.1-or-later

#include <gtest/gtest.h>
#include "cls/rgw/cls_rgw_types.h"

namespace {

constexpr auto account_a = "RGW12345678901234567";
constexpr auto account_b = "RGW76543210987654321";

rgw_usage_log_entry make_entry(const char* account, const std::string& category,
                              uint64_t bytes)
{
  rgw_usage_log_entry entry;
  entry.owner = rgw_user(account_a);
  entry.payer = rgw_user("requester");
  entry.bucket = "bucket";
  entry.epoch = 3600;
  rgw_usage_data data{bytes, 0};
  data.ops = data.successful_ops = 1;
  entry.add_usage(category, data);
  if (account) {
    entry.account_usage[account].categories.emplace(category, data);
  }
  return entry;
}

// Keep a v4 fixture with an owner that looks like an account id. The legacy
// string alone does not tell us who was billed or whether it was an account.
void encode_v4(const rgw_usage_log_entry& e, ceph::buffer::list& bl)
{
  ENCODE_START(4, 1, bl);
  encode(e.owner.to_str(), bl);
  encode(e.bucket, bl);
  encode(e.epoch, bl);
  encode(e.total_usage.bytes_sent, bl);
  encode(e.total_usage.bytes_received, bl);
  encode(e.total_usage.ops, bl);
  encode(e.total_usage.successful_ops, bl);
  encode(e.usage_map, bl);
  encode(e.payer.to_str(), bl);
  encode(e.s3select_usage, bl);
  ENCODE_FINISH(bl);
}

TEST(RGWUsage, LegacyUsageIsNotAttributed)
{
  const auto legacy = make_entry(nullptr, "get_obj", 128);
  ceph::buffer::list bl;
  encode_v4(legacy, bl);

  auto decoded = make_entry(account_a, "get_obj", 1);
  auto p = bl.cbegin();
  decode(decoded, p);
  EXPECT_EQ(p.get_remaining(), 0);
  EXPECT_EQ(decoded.owner, legacy.owner);
  EXPECT_EQ(decoded.payer, legacy.payer);
  EXPECT_EQ(decoded.usage_map.at("get_obj").bytes_sent, 128);
  EXPECT_TRUE(decoded.account_usage.empty());
}

TEST(RGWUsage, AggregationPreservesBilledAccount)
{
  // The legacy usage key is the same for all of these requests.
  auto a = make_entry(account_a, "get_obj", 128);
  auto b = make_entry(account_b, "get_obj", 256);
  auto c = make_entry(account_a, "select_obj_content", 64);
  c.s3select_usage = {128, 64};
  c.account_usage[account_a].s3select = c.s3select_usage;
  const auto legacy = make_entry(nullptr, "get_obj", 1024);

  a.aggregate(b);
  a.aggregate(c);
  a.aggregate(legacy);
  a.aggregate(b);

  ceph::buffer::list bl;
  encode(a, bl);
  rgw_usage_log_entry decoded;
  auto p = bl.cbegin();
  decode(decoded, p);

  EXPECT_EQ(p.get_remaining(), 0);
  EXPECT_EQ(decoded.total_usage.bytes_sent, 1728);
  EXPECT_EQ(decoded.total_usage.ops, 5);
  ASSERT_EQ(decoded.account_usage.size(), 2);
  const auto& billed_a = decoded.account_usage.at(account_a);
  const auto& billed_b = decoded.account_usage.at(account_b);
  EXPECT_EQ(billed_a.categories.at("get_obj").bytes_sent, 128);
  EXPECT_EQ(billed_a.categories.at("select_obj_content").bytes_sent, 64);
  EXPECT_EQ(billed_a.s3select.bytes_processed, 128);
  EXPECT_EQ(billed_a.s3select.bytes_returned, 64);
  EXPECT_EQ(billed_b.categories.size(), 1);
  EXPECT_EQ(billed_b.categories.at("get_obj").bytes_sent, 512);
  EXPECT_EQ(billed_b.categories.at("get_obj").ops, 2);
  EXPECT_EQ(billed_b.s3select.bytes_returned, 0);
}

} // namespace
