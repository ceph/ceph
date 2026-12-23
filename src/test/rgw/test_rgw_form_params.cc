// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_common.h"
#include "rgw_log.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"

#include "common/ceph_argparse.h"
#include "global/global_init.h"

#include <gtest/gtest.h>

// defined in rgw_rest_s3.cc
void parse_post_action(const std::string& post_body, req_state* s);

class FormParams : public ::testing::Test {
 protected:
  RGWProcessEnv penv;
  RGWEnv env;
  req_state s{g_ceph_context, penv, &env, 0};
};

TEST_F(FormParams, takes_the_body_parameters)
{
  parse_post_action("Action=CreateTopic&Name=topic&OpaqueData=a%20b"
                    "&Attributes.entry.1.key=push-endpoint"
                    "&Attributes.entry.1.value=http%3A%2F%2Flocalhost", &s);
  EXPECT_EQ("CreateTopic", s.info.args.get("Action"));
  EXPECT_EQ("topic", s.info.args.get("Name"));
  EXPECT_EQ("a b", s.info.args.get("OpaqueData"));
  EXPECT_EQ("http://localhost", s.info.args.get("push-endpoint"));
  EXPECT_TRUE(s.info.args.exists("PayloadHash"));
}

TEST_F(FormParams, takes_no_system_parameter_from_the_body)
{
  parse_post_action("Action=CreateTopic&Name=topic&rgwx-from-body=1"
                    "&Attributes.entry.1.key=rgwx-from-attribute"
                    "&Attributes.entry.1.value=2", &s);
  EXPECT_EQ("topic", s.info.args.get("Name"));
  EXPECT_TRUE(s.info.args.get_sys_params().empty());
  EXPECT_FALSE(s.info.args.exists("rgwx-from-body"));
  EXPECT_FALSE(s.info.args.exists("rgwx-from-attribute"));
}

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
