// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#include "rgw/rgw_common.h"
#include <gtest/gtest.h>

TEST(RGWQuota, KilobyteConversionBounds)
{
  int64_t bytes = 0;
  ASSERT_TRUE(rgw_kb_to_bytes(INT64_MAX / 1024, &bytes));
  EXPECT_EQ(INT64_MAX - 1023, bytes);
  ASSERT_TRUE(rgw_kb_to_bytes(INT64_MIN / 1024, &bytes));
  EXPECT_EQ(INT64_MIN, bytes);
  ASSERT_TRUE(rgw_kb_to_bytes(-1, &bytes));
  EXPECT_EQ(-1024, bytes);
}

TEST(RGWQuota, RejectOverflowingKilobytes)
{
  for (int64_t kb : {INT64_MAX / 1024 + 1, INT64_MIN / 1024 - 1}) {
    const auto json = R"({"max_size_kb":)" + std::to_string(kb) + "}";
    JSONParser parser;
    ASSERT_TRUE(parser.parse(json.c_str(), json.size()));
    RGWQuotaInfo quota;
    EXPECT_THROW(quota.decode_json(&parser), JSONDecoder::err) << kb;
  }
}

TEST(RGWQuota, PreferExplicitByteLimit)
{
  const std::string json = R"({"max_size":42,"max_size_kb":9007199254740992})";
  JSONParser parser;
  ASSERT_TRUE(parser.parse(json.c_str(), json.size()));
  RGWQuotaInfo quota;
  quota.decode_json(&parser);
  EXPECT_EQ(42, quota.max_size);
}
