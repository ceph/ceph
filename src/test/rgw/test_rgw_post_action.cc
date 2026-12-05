// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for parse_post_action(), which turns the form body of a POST without
 * a bucket (the IAM, STS and SNS topic actions) into request arguments and
 * sets the PayloadHash argument that the SigV4 verifier takes as the hashed
 * payload of those requests.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_common.h"
#include "rgw_log.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"

// defined in rgw_rest_s3.cc
void parse_post_action(const std::string& post_body, req_state* s);

namespace {

// The expected hashes are `printf %s "<body>" | sha256sum` of each body.
const std::string LIST_USERS_BODY{"Action=ListUsers&Version=2010-05-08"};
const std::string LIST_USERS_HASH{
    "b6359072c78d70ebee1e81adcbab4f01bf2c23245fa365ef83fe8f1f955085e2"};
const std::string EMPTY_HASH{
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"};

class ParsePostAction : public ::testing::Test {
protected:
  RGWProcessEnv penv;
  RGWEnv env;
  std::unique_ptr<req_state> s;

  void
  SetUp() override
  {
    env.init(g_ceph_context);
    env.set("REQUEST_METHOD", "POST");
    env.set("REQUEST_URI", "/");
    env.set("HTTP_HOST", "rgw.example.com");
    s = std::make_unique<req_state>(g_ceph_context, penv, &env, 0);
  }

  /* What RGWHandler_REST_S3::init_from_header() does with the query string
   * before RGWRESTMgr_S3::get_handler() calls parse_post_action(). */
  void
  set_query(const std::string& query)
  {
    s->info.args.set(query);
    s->info.args.parse(s.get());
  }

  std::string
  payload_hash() const
  {
    bool exists = false;
    const std::string hash = s->info.args.get("PayloadHash", &exists);
    EXPECT_TRUE(exists);
    return hash;
  }
};

TEST_F(ParsePostAction, PayloadHashIsTheHashOfTheBody)
{
  parse_post_action(LIST_USERS_BODY, s.get());
  EXPECT_EQ(LIST_USERS_HASH, payload_hash());
  EXPECT_EQ("ListUsers", s->info.args.get("Action"));
  EXPECT_EQ("2010-05-08", s->info.args.get("Version"));
}

TEST_F(ParsePostAction, PayloadHashOfAnEmptyBody)
{
  parse_post_action("", s.get());
  EXPECT_EQ(EMPTY_HASH, payload_hash());
}

/* A PayloadHash token in the body is part of the body, and the hash is
 * still taken over the whole body. */
TEST_F(ParsePostAction, BodyTokenDoesNotSetPayloadHash)
{
  parse_post_action(
      "Action=CreateUser&UserName=u1&Version=2010-05-08"
      "&PayloadHash=" + LIST_USERS_HASH,
      s.get());
  EXPECT_EQ(
      "4bda93b745fe6640c02f3e033c4208ccf66833e3bdce0a7b4e75bf0e94ab2ada",
      payload_hash());
  EXPECT_EQ("CreateUser", s->info.args.get("Action"));
  EXPECT_EQ("u1", s->info.args.get("UserName"));
}

/* An Attributes entry whose key is PayloadHash does not set it either, and
 * the other entries still become arguments. */
TEST_F(ParsePostAction, AttributesEntryDoesNotSetPayloadHash)
{
  parse_post_action(
      "Action=CreateTopic&Name=t1"
      "&Attributes.entry.1.key=push-endpoint"
      "&Attributes.entry.1.value=http%3A%2F%2Fexample.com"
      "&Attributes.entry.2.key=PayloadHash"
      "&Attributes.entry.2.value=" + LIST_USERS_HASH,
      s.get());
  EXPECT_EQ(
      "aadb085938194d25277d6bfed0f2698e6922f3d205d5a1d6ba34c8c0150a4ff8",
      payload_hash());
  EXPECT_EQ("CreateTopic", s->info.args.get("Action"));
  EXPECT_EQ("http://example.com", s->info.args.get("push-endpoint"));
}

/* A request forwarded from another zone carries PayloadHash in its query
 * string, where the signature covers it. */
TEST_F(ParsePostAction, QueryStringPayloadHashIsKept)
{
  set_query("Action=CreateTopic&Name=t1&PayloadHash=" + LIST_USERS_HASH);
  parse_post_action("Action=CreateTopic&Name=t1", s.get());
  EXPECT_EQ(LIST_USERS_HASH, payload_hash());
}

TEST_F(ParsePostAction, BodyTokenDoesNotReplaceQueryStringPayloadHash)
{
  set_query("PayloadHash=" + LIST_USERS_HASH);
  parse_post_action("Action=CreateTopic&Name=t1&PayloadHash=" + EMPTY_HASH,
                    s.get());
  EXPECT_EQ(LIST_USERS_HASH, payload_hash());
  EXPECT_EQ("t1", s->info.args.get("Name"));
}

} // anonymous namespace

int
main(int argc, char** argv)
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
