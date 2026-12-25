// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for the AWS SigV2 string to sign that AWSGeneralAbstractor builds
 * for a received request.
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

/* A presigned request. `expires` and `query` go into the URL as given, so
 * they carry their own percent-encoding. */
std::optional<std::string> presigned(RGWOpType op_type,
                                     const std::string& method,
                                     const std::string& path,
                                     const std::string& expires,
                                     const std::string& query,
                                     const env_t& extra_env = {})
{
  std::string uri = path + "?AWSAccessKeyId=" + ACCESS_KEY + "&Expires=" +
                    expires + "&Signature=" + SIGNATURE;
  if (!query.empty()) {
    uri += "&" + query;
  }
  return string_to_sign(op_type, method, uri, extra_env);
}

TEST(SigV2StringToSign, HeaderSignedRequest)
{
  const std::string date = http_date_now();
  EXPECT_EQ(header_signed(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", date,
                          {{"CONTENT_TYPE", "text/plain"},
                           {"HTTP_X_AMZ_META_A", "1"}}),
            "PUT\n\ntext/plain\n" + date + "\nx-amz-meta-a:1\n/bucket/key");
}

TEST(SigV2StringToSign, PresignedRequest)
{
  const std::string expires = expires_in_an_hour();
  /* a colon in a value is fine: only the name ends at the first colon */
  EXPECT_EQ(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                      "x-amz-meta-a=x%3Ay"),
            "PUT\n\n\n" + expires + "\nx-amz-meta-a:x:y\n/bucket/key");
}

TEST(SigV2StringToSign, PresignedSubResources)
{
  const std::string expires = expires_in_an_hour();
  /* '&' in a value is fine when what follows it names no signed
   * sub-resource */
  EXPECT_EQ(presigned(RGW_OP_GET_OBJ, "GET", "/bucket/key", expires,
                      "response-content-disposition="
                      "attachment%3B%20filename%3Da%26b.txt&versionId=v1"),
            "GET\n\n\n" + expires + "\n/bucket/key"
            "?response-content-disposition=attachment; filename=a&b.txt"
            "&versionId=v1");
}

/* The date line of a presigned request is Expires, while the expiry is read
 * from its leading digits. Without the check, Expires=<T>%0Ax-amz-copy-source:...
 * signs as a CopyObject although no copy source header is sent. */
TEST(SigV2StringToSign, ExpiresThatIsNotADecimalNumberIsRefused)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/dst",
                         expires + "%0Ax-amz-copy-source%3Abucket%2Fsrc", ""));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/dst",
                         "%2B" + expires, ""));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/dst",
                         "%20" + expires, ""));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/dst",
                         expires + "x", ""));
}

/* x-amz-meta-a=1%0Ax-amz-meta-b%3A2 signs as the two lines of a URL presigned
 * with x-amz-meta-a=1 and x-amz-meta-b=2, but stores one attribute. */
TEST(SigV2StringToSign, LineBreakInSignedQueryParameterIsRefused)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "x-amz-meta-a=1%0Ax-amz-meta-b%3A2"));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "x-amz-meta-a=1%0D"));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "x-amz-meta-a%0Ab=1"));
}

/* x-amz-meta-a%3Ax=y signs as x-amz-meta-a=x%3Ay, but names another
 * attribute. */
TEST(SigV2StringToSign, ColonInSignedQueryParameterNameIsRefused)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "x-amz-meta-a%3Ax=y"));
}

/* response-content-disposition=attachment%26versionId%3Dv1 signs as a GET of
 * version v1 with that disposition, but reads the current version. */
TEST(SigV2StringToSign, SubResourceValueHoldingAnotherIsRefused)
{
  const std::string expires = expires_in_an_hour();
  EXPECT_FALSE(presigned(RGW_OP_GET_OBJ, "GET", "/bucket/key", expires,
                         "response-content-disposition="
                         "attachment%26versionId%3Dv1"));
  EXPECT_FALSE(presigned(RGW_OP_PUT_OBJ, "PUT", "/bucket/key", expires,
                         "partNumber=1%26uploadId%3Dupload"));
  EXPECT_FALSE(presigned(RGW_OP_GET_OBJ, "GET", "/bucket/key", expires,
                         "versionId=v1%26acl"));
  EXPECT_FALSE(header_signed(RGW_OP_GET_OBJ, "GET",
                             "/bucket/key?response-content-disposition="
                             "attachment%26versionId%3Dv1",
                             http_date_now()));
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
