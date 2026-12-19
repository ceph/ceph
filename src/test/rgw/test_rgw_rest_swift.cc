// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_rest_swift.h"
#include "rgw_sal_rados.h"

namespace {

class NullStrategy : public rgw::auth::Strategy {
public:
  const char* get_name() const noexcept override {
    return "test";
  }
};

class SwiftCopyInit : public ::testing::Test {
protected:
  RGWProcessEnv penv;
  RGWEnv env;
  req_state s{g_ceph_context, penv, &env, 0};
  NullStrategy auth;

  void copy_to(const std::string& destination) {
    env.set("HTTP_DESTINATION", destination);
    s.op = OP_COPY;
  }
};

} // anonymous namespace

TEST_F(SwiftCopyInit, AccountIsRefused)
{
  copy_to("/dst/obj");
  RGWHandler_REST_Service_SWIFT handler(auth);
  EXPECT_EQ(-ERR_BAD_URL, handler.init(nullptr, &s, nullptr));
  EXPECT_EQ(OP_COPY, s.op);
  EXPECT_FALSE(s.src_object);
}

TEST_F(SwiftCopyInit, ContainerIsRefused)
{
  s.init_state.url_bucket = "src";
  copy_to("/dst/obj");
  RGWHandler_REST_Bucket_SWIFT handler(auth);
  EXPECT_EQ(-ERR_BAD_URL, handler.init(nullptr, &s, nullptr));
  EXPECT_EQ(OP_COPY, s.op);
  EXPECT_EQ("src", s.init_state.url_bucket);
  EXPECT_FALSE(s.src_object);
}

TEST_F(SwiftCopyInit, ObjectBecomesPut)
{
  s.init_state.url_bucket = "src";
  s.object_key.name = "srcobj";
  s.object = std::make_unique<rgw::sal::RadosObject>(nullptr, s.object_key);
  copy_to("/dst/obj");
  RGWHandler_REST_Obj_SWIFT handler(auth);
  ASSERT_EQ(0, handler.init(nullptr, &s, nullptr));
  EXPECT_EQ(OP_PUT, s.op);
  EXPECT_EQ("src", s.init_state.src_bucket);
  ASSERT_TRUE(s.src_object);
  EXPECT_EQ("srcobj", s.src_object->get_name());
  EXPECT_EQ("dst", s.init_state.url_bucket);
  EXPECT_EQ("obj", s.object->get_name());
}

TEST_F(SwiftCopyInit, ObjectWithoutDestinationIsRefused)
{
  s.init_state.url_bucket = "src";
  s.object_key.name = "srcobj";
  s.object = std::make_unique<rgw::sal::RadosObject>(nullptr, s.object_key);
  s.op = OP_COPY;
  RGWHandler_REST_Obj_SWIFT handler(auth);
  EXPECT_EQ(-ERR_BAD_URL, handler.init(nullptr, &s, nullptr));
  EXPECT_EQ(OP_COPY, s.op);
}

TEST_F(SwiftCopyInit, DestinationWithoutBucketIsRefused)
{
  s.init_state.url_bucket = "src";
  s.object_key.name = "srcobj";
  s.object = std::make_unique<rgw::sal::RadosObject>(nullptr, s.object_key);
  RGWHandler_REST_Obj_SWIFT handler(auth);
  copy_to("//obj");
  EXPECT_EQ(-ERR_BAD_URL, handler.init(nullptr, &s, nullptr));
  copy_to("/%2Fobj");
  EXPECT_EQ(-ERR_BAD_URL, handler.init(nullptr, &s, nullptr));
  EXPECT_EQ(OP_COPY, s.op);
}
