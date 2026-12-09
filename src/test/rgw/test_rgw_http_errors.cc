// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_common.h"
#include "rgw_http_errors.h"

#include <cerrno>
#include <string>

#include <gtest/gtest.h>

namespace {

rgw_err map_err(int err_no, int prot_flags)
{
  rgw_err err;
  set_req_state_err(err, err_no, prot_flags);
  return err;
}

} // anonymous namespace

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

TEST(RGWHttpErrors, StsIsolatesFromS3Errors)
{
  // https://tracker.ceph.com/issues/81352: missing role in STS must return
  // 403 AccessDenied, never IAM's 404 NoSuchEntity or S3's 404 NoSuchKey.
  for (int code : {-ERR_NO_ROLE_FOUND, -ENOENT, -ERR_NO_SUCH_ENTITY, -EACCES, -EPERM}) {
    auto err = map_err(code, RGW_REST_STS);
    EXPECT_EQ(err.http_ret, 403) << "code=" << code;
    EXPECT_EQ(err.err_code, "AccessDenied") << "code=" << code;
  }

  // https://tracker.ceph.com/issues/84195: malformed STS inputs (-EINVAL)
  // must return 400 ValidationError, never S3's InvalidArgument.
  {
    auto err = map_err(-EINVAL, RGW_REST_STS);
    EXPECT_EQ(err.http_ret, 400);
    EXPECT_EQ(err.err_code, "ValidationError");
  }

  // Modeled STS errors remain mapped cleanly.
  EXPECT_EQ(map_err(-ERR_MALFORMED_DOC, RGW_REST_STS).err_code, "MalformedPolicyDocument");
  EXPECT_EQ(map_err(-ERR_PACKED_POLICY_TOO_LARGE, RGW_REST_STS).err_code, "PackedPolicyTooLarge");
  EXPECT_EQ(map_err(-ERR_INVALID_IDENTITY_TOKEN, RGW_REST_STS).err_code, "InvalidIdentityToken");
  EXPECT_EQ(map_err(-ERR_EXPIRED_TOKEN, RGW_REST_STS).err_code, "ExpiredTokenException");
  EXPECT_EQ(map_err(-ERR_INVALID_ACCESS_KEY, RGW_REST_STS).err_code, "InvalidClientTokenId");
  EXPECT_EQ(map_err(-ERR_SIGNATURE_NO_MATCH, RGW_REST_STS).err_code, "SignatureDoesNotMatch");

  // Unmapped internal/S3 errnos must NEVER fall through into rgw_http_s3_errors
  // (e.g. BucketAlreadyExists, BucketNotEmpty, NoSuchBucket, UnknownError).
  for (int code : {-ECANCELED, -EEXIST, -EIO, -ENOTEMPTY, -ERR_NO_SUCH_BUCKET, -ERR_NO_SUCH_UPLOAD}) {
    auto err = map_err(code, RGW_REST_STS);
    EXPECT_EQ(err.http_ret, 500) << "code=" << code;
    EXPECT_EQ(err.err_code, "InternalFailure") << "code=" << code;
  }
}

TEST(RGWHttpErrors, IamIsolatesFromS3Errors)
{
  // Modeled IAM errors.
  {
    auto err = map_err(-EINVAL, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 400);
    EXPECT_EQ(err.err_code, "InvalidInput");
  }
  for (int code : {-ENOENT, -ERR_NO_ROLE_FOUND, -ERR_NO_SUCH_ENTITY}) {
    auto err = map_err(code, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 404) << "code=" << code;
    EXPECT_EQ(err.err_code, "NoSuchEntity") << "code=" << code;
  }
  for (int code : {-EEXIST, -ERR_ROLE_EXISTS}) {
    auto err = map_err(code, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 409) << "code=" << code;
    EXPECT_EQ(err.err_code, "EntityAlreadyExists") << "code=" << code;
  }
  {
    auto err = map_err(-ERR_DELETE_CONFLICT, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 409);
    EXPECT_EQ(err.err_code, "DeleteConflict");
  }
  {
    auto err = map_err(-ERR_LIMIT_EXCEEDED, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 409);
    EXPECT_EQ(err.err_code, "LimitExceeded");
  }
  {
    auto err = map_err(-ERR_CONCURRENT_MODIFICATION, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 409);
    EXPECT_EQ(err.err_code, "ConcurrentModification");
  }
  {
    auto err = map_err(-ERR_MALFORMED_DOC, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 400);
    EXPECT_EQ(err.err_code, "MalformedPolicyDocument");
  }
  {
    auto err = map_err(-EACCES, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 403);
    EXPECT_EQ(err.err_code, "AccessDenied");
  }

  // Unmapped internal/S3 errnos must NEVER leak S3 error codes into IAM.
  for (int code : {-ECANCELED, -EIO, -ENOTEMPTY, -ERR_NO_SUCH_BUCKET, -ERR_NO_SUCH_UPLOAD}) {
    auto err = map_err(code, RGW_REST_IAM);
    EXPECT_EQ(err.http_ret, 500) << "code=" << code;
    EXPECT_EQ(err.err_code, "ServiceFailure") << "code=" << code;
  }
}

TEST(RGWHttpErrors, SnsAndS3MappingsPreserved)
{
  // SNS uses RGW_REST_SNS (not RGW_REST_STS) and retains AuthorizationError / NotFound.
  {
    auto err = map_err(-ERR_AUTHORIZATION, RGW_REST_SNS);
    EXPECT_EQ(err.http_ret, 403);
    EXPECT_EQ(err.err_code, "AuthorizationError");
  }
  {
    auto err = map_err(-ERR_NOT_FOUND, RGW_REST_SNS);
    EXPECT_EQ(err.http_ret, 404);
    EXPECT_EQ(err.err_code, "NotFound");
  }

  // S3 mappings remain unchanged.
  EXPECT_EQ(map_err(-EINVAL, 0).err_code, "InvalidArgument");
  EXPECT_EQ(map_err(-ENOENT, 0).err_code, "NoSuchKey");
  EXPECT_EQ(map_err(-EEXIST, 0).err_code, "BucketAlreadyExists");
  EXPECT_EQ(map_err(-ERR_NO_ROLE_FOUND, 0).err_code, "NoSuchEntity");
}

TEST(RGWHttpErrors, PrepopulatedErrorCodeNotOverwritten)
{
  rgw_err err;
  err.http_ret = 400;
  err.err_code = "CustomError";
  set_req_state_err(err, -EINVAL, RGW_REST_STS);
  EXPECT_EQ(err.http_ret, 400);
  EXPECT_EQ(err.err_code, "CustomError");
}
