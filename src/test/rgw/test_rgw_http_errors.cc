// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_common.h"
#include "rgw_http_errors.h"

#include <gtest/gtest.h>

TEST(RGWHttpErrors, BucketSuspendedS3)
{
  const auto it = rgw_http_s3_errors.find(ERR_BUCKET_SUSPENDED);
  ASSERT_NE(it, rgw_http_s3_errors.end());
  EXPECT_EQ(403, it->second.first);
  EXPECT_STREQ("BucketSuspended", it->second.second);
}

TEST(RGWHttpErrors, BucketSuspendedSwift)
{
  const auto it = rgw_http_swift_errors.find(ERR_BUCKET_SUSPENDED);
  ASSERT_NE(it, rgw_http_swift_errors.end());
  EXPECT_EQ(403, it->second.first);
  EXPECT_STREQ("BucketSuspended", it->second.second);
}

TEST(RGWHttpErrors, BucketSuspendedDistinctFromUser)
{
  const auto bucket_it = rgw_http_s3_errors.find(ERR_BUCKET_SUSPENDED);
  const auto user_it = rgw_http_s3_errors.find(ERR_USER_SUSPENDED);
  ASSERT_NE(bucket_it, rgw_http_s3_errors.end());
  ASSERT_NE(user_it, rgw_http_s3_errors.end());
  EXPECT_NE(std::string(bucket_it->second.second),
            std::string(user_it->second.second));
}

static rgw_err make_err(std::string code, std::string message = "")
{
  rgw_err err;
  err.err_code = std::move(code);
  err.message = std::move(message);
  return err;
}

TEST(RGWErrorMessage, KeepsOwnMessage)
{
  const auto err = make_err("InvalidLocationConstraint",
                            "The bogus location constraint is not valid.");
  EXPECT_EQ(err.message, rgw_error_message(err, RGW_REST_S3));
}

TEST(RGWErrorMessage, S3CodeGetsDescription)
{
  EXPECT_EQ("The specified key does not exist.",
            rgw_error_message(make_err("NoSuchKey"), RGW_REST_S3));
}

TEST(RGWErrorMessage, OtherCodeFallsBackToCode)
{
  EXPECT_EQ("QuotaExceeded",
            rgw_error_message(make_err("QuotaExceeded"), RGW_REST_S3));
  // AWS documents several messages for InvalidRequest, one of them a sigv4
  // hint, so it gets no description
  EXPECT_EQ("InvalidRequest",
            rgw_error_message(make_err("InvalidRequest"), RGW_REST_S3));
}

TEST(RGWErrorMessage, SwiftKeepsEmptyMessage)
{
  EXPECT_EQ("", rgw_error_message(make_err("NoSuchBucket"), RGW_REST_SWIFT));
}

TEST(RGWErrorMessage, NeverEmptyForS3Errors)
{
  // Message must be present and non-empty: veeam rejects an Error without
  // one, and the aws cli crashes on an empty one
  for (const auto& [err_no, entry] : rgw_http_s3_errors) {
    const auto& [http_ret, code] = entry;
    if (http_ret < 400) { // only these are errors, see rgw_err::is_err()
      continue;
    }
    const auto message = rgw_error_message(make_err(code), RGW_REST_S3);
    EXPECT_FALSE(message.empty()) << code;
    // the aws cli rewrites an error whose Message contains one of these
    EXPECT_EQ(std::string_view::npos, message.find("AWS4-HMAC-SHA256")) << code;
    EXPECT_EQ(std::string_view::npos,
              message.find("AWS KMS managed keys require AWS Signature Version 4"))
      << code;
  }
}
