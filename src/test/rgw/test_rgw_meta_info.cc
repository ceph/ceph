// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for req_info::init_meta_info(), which files the x-amz- request
 * headers in x_meta_map and crypt_attribute_map.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <map>
#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_common.h"

namespace {

/* the env key prefixes, other than HTTP_X_AMZ_, that Swift files under
 * their x-amz- names */
const char* const other_prefixes[] = {
  "HTTP_X_GOOG_",
  "HTTP_X_DHO_",
  "HTTP_X_RGW_",
  "HTTP_X_OBJECT_",
  "HTTP_X_CONTAINER_",
  "HTTP_X_ACCOUNT_",
};

/* prot_flags of the APIs other than Swift; S3 itself sets none */
const int non_swift_flags[] = {
  0,
  RGW_REST_WEBSITE,
  RGW_REST_STS,
  RGW_REST_IAM,
  RGW_REST_SNS,
  RGW_REST_S3CONTROL,
};

struct MetaInfo {
  meta_map_t x_meta;
  meta_map_t crypt;
  bool bad_meta = false;
};

MetaInfo init_meta(const std::map<std::string, std::string>& headers,
                   int prot_flags)
{
  CephContext* const cct = g_ceph_context;
  RGWEnv env;
  env.init(cct);
  env.set("REQUEST_METHOD", "PUT");
  env.set("REQUEST_URI", "/bucket/key");
  env.set("HTTP_HOST", "rgw.example.com");
  for (const auto& [key, val] : headers) {
    env.set(key, val);
  }
  req_info info(cct, &env);
  NoDoutPrefix dpp(cct, ceph_subsys_rgw);
  MetaInfo result;
  info.init_meta_info(&dpp, &result.bad_meta, prot_flags);
  result.x_meta = info.x_meta_map;
  result.crypt = info.crypt_attribute_map;
  return result;
}

TEST(InitMetaInfo, XAmzHeadersAreFiledOutsideSwift)
{
  for (const int flags : non_swift_flags) {
    SCOPED_TRACE("prot_flags " + std::to_string(flags));
    const auto r = init_meta(
        {{"HTTP_X_AMZ_META_FOO", "bar"},
         {"HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION", "AES256"}},
        flags);
    EXPECT_EQ(2u, r.x_meta.size());
    EXPECT_EQ("bar", r.x_meta.at("x-amz-meta-foo"));
    EXPECT_EQ("AES256", r.x_meta.at("x-amz-server-side-encryption"));
    EXPECT_EQ(1u, r.crypt.size());
    EXPECT_EQ("AES256", r.crypt.at("x-amz-server-side-encryption"));
  }
}

TEST(InitMetaInfo, OtherPrefixesAreNotFiledOutsideSwift)
{
  for (const int flags : non_swift_flags) {
    for (const char* const p : other_prefixes) {
      const std::string prefix{p};
      SCOPED_TRACE(prefix + " prot_flags " + std::to_string(flags));
      const auto r = init_meta(
          {{prefix + "META_FOO", "bar"},
           {prefix + "SERVER_SIDE_ENCRYPTION", "AES256"},
           {prefix + "COPY_SOURCE", "bucket/src"},
           {prefix + "META_", ""}},
          flags);
      EXPECT_TRUE(r.x_meta.empty());
      EXPECT_TRUE(r.crypt.empty());
      EXPECT_FALSE(r.bad_meta);
    }
  }
}

/* a header under another prefix does not join the x-amz- entry of the same
 * name, where x_meta_map would append its value and crypt_attribute_map
 * would keep whichever comes later in the env map */
TEST(InitMetaInfo, OtherPrefixesLeaveXAmzValuesAlone)
{
  for (const char* const p : other_prefixes) {
    const std::string prefix{p};
    SCOPED_TRACE(prefix);
    const auto r = init_meta(
        {{"HTTP_X_AMZ_META_FOO", "amz"},
         {prefix + "META_FOO", "other"},
         {"HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5", "amz"},
         {prefix + "SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5", "other"}},
        0);
    EXPECT_EQ("amz", r.x_meta.at("x-amz-meta-foo"));
    EXPECT_EQ("amz",
              r.x_meta.at("x-amz-server-side-encryption-customer-key-md5"));
    EXPECT_EQ("amz",
              r.crypt.at("x-amz-server-side-encryption-customer-key-md5"));
  }
}

TEST(InitMetaInfo, SwiftFilesEveryPrefix)
{
  for (const char* const p : other_prefixes) {
    const std::string prefix{p};
    SCOPED_TRACE(prefix);
    const auto r = init_meta(
        {{prefix + "META_FOO", "bar"},
         {prefix + "SERVER_SIDE_ENCRYPTION", "AES256"}},
        RGW_REST_SWIFT);
    EXPECT_EQ(2u, r.x_meta.size());
    EXPECT_EQ("bar", r.x_meta.at("x-amz-meta-foo"));
    EXPECT_EQ("AES256", r.x_meta.at("x-amz-server-side-encryption"));
    EXPECT_EQ("AES256", r.crypt.at("x-amz-server-side-encryption"));
    EXPECT_FALSE(r.bad_meta);
  }
  const auto r = init_meta({{"HTTP_X_AMZ_META_FOO", "bar"}}, RGW_REST_SWIFT);
  EXPECT_EQ("bar", r.x_meta.at("x-amz-meta-foo"));
}

TEST(InitMetaInfo, SwiftFlagsEmptyMetaName)
{
  for (const char* const p : other_prefixes) {
    const std::string prefix{p};
    SCOPED_TRACE(prefix);
    EXPECT_TRUE(init_meta({{prefix + "META_", ""}}, RGW_REST_SWIFT).bad_meta);
  }
}

} // anonymous namespace

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  (void)cct;
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
