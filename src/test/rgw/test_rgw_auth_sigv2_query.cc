// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for the x-amz-meta-* and x-amz-server-side-encryption* query
 * parameters of a received AWS SigV2 request: an op that applies them must
 * have them signed, and a presigned request must not sign query metadata
 * that its op drops.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <ctime>
#include <map>
#include <optional>
#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_auth_s3.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_rest_s3.h"

namespace {

using env_t = std::map<std::string, std::string>;

const std::string ACCESS_KEY{"AKIAEXAMPLE"};
const std::string SIGNATURE{"c2lnbmF0dXJl"};

/* A header-signed request's date, now, as clients send it, so that the
 * request time check passes. */
std::string http_date_now()
{
  const time_t now = time(nullptr);
  struct tm tm;
  gmtime_r(&now, &tm);
  char buf[64];
  strftime(buf, sizeof(buf), "%a, %d %b %Y %H:%M:%S GMT", &tm);
  return buf;
}

/* A presigned URL's Expires, an hour from now. */
std::string expires_in_an_hour()
{
  return std::to_string(time(nullptr) + 3600);
}

/* Shapes a request the way the S3 frontend and RGWHandler_REST_S3 do, and runs
 * AWSGeneralAbstractor over it. Returns the SigV2 string to sign, or nothing
 * when the request is refused. */
std::optional<std::string> string_to_sign(RGWOpType op_type,
                                          const std::string& method,
                                          const std::string& uri,
                                          const env_t& extra_env)
{
  CephContext* const cct = g_ceph_context;
  RGWEnv env;
  env.init(cct);
  env.set("REQUEST_METHOD", method);
  env.set("REQUEST_URI", uri);
  env.set("HTTP_HOST", "rgw.example.com");
  for (const auto& [key, val] : extra_env) {
    env.set(key, val);
  }

  RGWProcessEnv penv;
  req_state s(cct, penv, &env, 0);
  s.op_type = op_type;
  s.info.args.set(s.info.request_params);
  s.info.args.parse(&s);
  s.info.init_meta_info(&s, nullptr, 0);

  try {
    return rgw::auth::s3::AWSGeneralAbstractor(cct).get_auth_data(&s)
        .string_to_sign;
  } catch (const int) {
    return std::nullopt;
  }
}

/* A request signed in the Authorization header and dated `date`. */
std::optional<std::string> header_signed(RGWOpType op_type,
                                         const std::string& method,
                                         const std::string& uri,
                                         const std::string& date,
                                         env_t extra_env = {})
{
  extra_env.emplace("HTTP_AUTHORIZATION", "AWS " + ACCESS_KEY + ":" + SIGNATURE);
  extra_env.emplace("HTTP_DATE", date);
  return string_to_sign(op_type, method, uri, extra_env);
}

/* A presigned request for `path`, whose own query, if any, is `query`. */
std::optional<std::string> presigned(RGWOpType op_type,
                                     const std::string& method,
                                     const std::string& path,
                                     const std::string& expires,
                                     const std::string& query,
                                     const env_t& extra_env = {})
{
  const auto q = path.find('?');
  std::string uri = path + (q == std::string::npos ? "?" : "&") +
                    "AWSAccessKeyId=" + ACCESS_KEY + "&Expires=" + expires +
                    "&Signature=" + SIGNATURE;
  if (!query.empty()) {
    uri += "&" + query;
  }
  return string_to_sign(op_type, method, uri, extra_env);
}

TEST(SigV2QueryAttrs, PresignedPutObjectWithQueryMetadata)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_EQ(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                      "x-amz-meta-a=1"),
            "PUT\n\n\n" + expires + "\nx-amz-meta-a:1\n/bucket/key");
}

TEST(SigV2QueryAttrs, HeaderSignedPutObjectWithHeaderEncryption)
{
  const std::string date = http_date_now();
  EXPECT_EQ(header_signed(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", date,
                          {{"HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION", "AES256"}}),
            "PUT\n\n\n" + date +
            "\nx-amz-server-side-encryption:AES256\n/bucket/key");
}

TEST(SigV2QueryAttrs, PresignedCreateMultipartUploadWithHeaderMetadata)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_EQ(presigned(RGW_OP_INIT_MULTIPART, "POST", "/bucket/key?uploads",
                      expires, "", {{"HTTP_X_AMZ_META_Z", "1"}}),
            "POST\n\n\n" + expires + "\nx-amz-meta-z:1\n/bucket/key?uploads");
}

/* GetObject applies neither kind of query parameter, so neither changes
 * what the signed request does. */
TEST(SigV2QueryAttrs, QueryParametersTheOpIgnores)
{
  const std::string date = http_date_now();
  EXPECT_EQ(header_signed(RGW_OP_GET_OBJ, "GET",
                          "/bucket/key?x-amz-meta-a=1"
                          "&x-amz-server-side-encryption=AES256",
                          date),
            "GET\n\n\n" + date + "\n/bucket/key");
}

/* SigV2 never signs query encryption parameters, and map_qs_metadata()
 * applies them over the request's headers. */
TEST(SigV2QueryAttrs, UnsignedQueryEncryptionIsRefused)
{
  const std::string date = http_date_now();
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(header_signed(RGW_OP_PUT_OBJ, "PUT",
                             "/bucket/key"
                             "?x-amz-server-side-encryption-customer-algorithm=",
                             date));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "x-amz-server-side-encryption-aws-kms-key-id=k2"));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "X-Amz-Server-Side-Encryption=AES256"));
  EXPECT_FALSE(presigned(RGW_OP_COMPLETE_MULTIPART, "POST",
                         "/bucket/key?uploadId=upload", expires,
                         "x-amz-server-side-encryption=AES256"));
}

/* A header signature does not cover query metadata, which these ops apply. */
TEST(SigV2QueryAttrs, UnsignedQueryMetadataIsRefused)
{
  const std::string date = http_date_now();
  EXPECT_FALSE(header_signed(RGW_OP_PUT_OBJ, "PUT",
                             "/bucket/key?x-amz-meta-a=1", date));
  EXPECT_FALSE(header_signed(RGW_OP_COMPLETE_MULTIPART, "POST",
                             "/bucket/key?uploadId=upload&x-amz-meta-a=1",
                             date));
  EXPECT_FALSE(header_signed(RGW_OP_POST_OBJ, "POST",
                             "/bucket?x-amz-meta-a=1", date));
}

/* A presigned CreateMultipartUpload signed with an x-amz-meta-z header has
 * the same string to sign with x-amz-meta-z sent in the query, which
 * CreateMultipartUpload does not apply. */
TEST(SigV2QueryAttrs, DroppedQueryMetadataIsRefused)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(presigned(RGW_OP_INIT_MULTIPART, "POST", "/bucket/key?uploads",
                         expires, "x-amz-meta-z=1"));
  EXPECT_FALSE(presigned(RGW_OP_COPY_OBJ, "PUT", "/bucket/dst", expires,
                         "x-amz-meta-a=1",
                         {{"HTTP_X_AMZ_COPY_SOURCE", "bucket/src"}}));
}

} // anonymous namespace

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(
      nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  (void)cct;
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
