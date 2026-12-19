// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Unit tests for default-deny S3 REST query parameter / sub-resource dispatch.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_auth_registry.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_rest_s3.h"

namespace {

class TestServiceHandler : public RGWHandler_REST_Service_S3 {
public:
  using RGWHandler_REST_Service_S3::RGWHandler_REST_Service_S3;
  RGWOp* dispatch(req_state* req, http_op method) {
    s = req;
    switch (method) {
      case OP_GET: return op_get();
      case OP_HEAD: return op_head();
      case OP_PUT: return op_put();
      case OP_DELETE: return op_delete();
      case OP_POST: return op_post();
      default: return nullptr;
    }
  }
};

class TestBucketHandler : public RGWHandler_REST_Bucket_S3 {
public:
  TestBucketHandler(const rgw::auth::StrategyRegistry& reg, bool pubsub = true)
    : RGWHandler_REST_Bucket_S3(reg, pubsub) {}
  RGWOp* dispatch(req_state* req, http_op method) {
    s = req;
    switch (method) {
      case OP_GET: return op_get();
      case OP_HEAD: return op_head();
      case OP_PUT: return op_put();
      case OP_DELETE: return op_delete();
      case OP_POST: return op_post();
      default: return nullptr;
    }
  }
};

class TestObjHandler : public RGWHandler_REST_Obj_S3 {
public:
  using RGWHandler_REST_Obj_S3::RGWHandler_REST_Obj_S3;
  RGWOp* dispatch(req_state* req, http_op method) {
    s = req;
    switch (method) {
      case OP_GET: return op_get();
      case OP_HEAD: return op_head();
      case OP_PUT: return op_put();
      case OP_DELETE: return op_delete();
      case OP_POST: return op_post();
      default: return nullptr;
    }
  }
};

struct DispatchResult {
  std::unique_ptr<RGWOp> op;
  int http_ret{0};
  int err_ret{0};
  std::string err_code;
};

template <typename Handler>
DispatchResult run_dispatch(Handler& handler, http_op method,
                            const std::string& query)
{
  RGWEnv env;
  env.init(g_ceph_context);
  RGWProcessEnv penv;
  req_state s(g_ceph_context, penv, &env, 0);
  s.op = method;
  if (!query.empty()) {
    s.info.args.set(query);
    s.info.args.parse(&s);
  }
  DispatchResult res;
  res.op.reset(handler.dispatch(&s, method));
  res.http_ret = s.err.http_ret;
  res.err_ret = s.err.ret;
  res.err_code = s.err.err_code;
  return res;
}

class S3DispatchTest : public ::testing::Test {
protected:
  rgw::auth::ImplicitTenants implicit_tenants{g_ceph_context->_conf};
  rgw::auth::StrategyRegistry auth_registry{g_ceph_context, implicit_tenants, nullptr};
  TestServiceHandler service_handler{auth_registry};
  TestBucketHandler bucket_handler{auth_registry, true};
  TestBucketHandler bucket_handler_no_pubsub{auth_registry, false};
  TestObjHandler obj_handler{auth_registry};

  void expect_rejected(const DispatchResult& res,
                       const std::string& label) {
    // Returning nullptr from RGWHandler_REST::op_*() causes rgw_process to
    // abort with -ERR_METHOD_NOT_ALLOWED (HTTP 405 MethodNotAllowed).
    EXPECT_EQ(res.op, nullptr) << label;
  }
};

TEST_F(S3DispatchTest, CommonQueryParamsAndRgwxIgnored)
{
  RGWEnv env;
  env.init(g_ceph_context);
  RGWProcessEnv penv;
  req_state s(g_ceph_context, penv, &env, 0);
  s.info.args.set(
      "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=abc&"
      "X-Amz-Date=20260101T000000Z&X-Amz-Expires=60&"
      "X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef&"
      "X-Amz-Security-Token=tok&AWSAccessKeyId=ak&Expires=123&"
      "Signature=sig&x-id=GetObject&format=json&"
      "rgwx-stat=true&rgwx-sync-manifest=true");
  s.info.args.parse(&s);

  EXPECT_FALSE(RGWHandler_REST_S3::has_unknown_query_param(&s, s.info.args, {}));
  EXPECT_TRUE(RGWHandler_REST_S3::is_common_query_param("X-Amz-Signature"));
  EXPECT_TRUE(RGWHandler_REST_S3::is_common_query_param("x-amz-credential"));
  EXPECT_TRUE(RGWHandler_REST_S3::is_common_query_param("x-id"));
  EXPECT_FALSE(RGWHandler_REST_S3::is_common_query_param("analytics"));
}

TEST_F(S3DispatchTest, BucketDeleteUnknownSubresourcesRejected)
{
  // Regression tests for https://tracker.ceph.com/issues/80921:
  // Unimplemented DELETE /{bucket}?<subresource> must return nullptr
  // (405 MethodNotAllowed), never fall through to DeleteBucket.
  for (const char* q : {
        "analytics&id=1",
        "inventory&id=1",
        "metrics&id=1",
        "intelligent-tiering&id=1",
        "metadataConfiguration",
        "metadataTable",
        "accelerate",
        "defaultStorageClass",
        "unknownSubresource",
        "acl",
        "versioning",
        "location",
      }) {
    expect_rejected(run_dispatch(bucket_handler, OP_DELETE, q),
                           std::string("DELETE /bucket?") + q);
  }

  // Plain DeleteBucket and supported sub-resources still dispatch.
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "policy").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "tagging").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "cors").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "lifecycle").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_DELETE, "X-Amz-Algorithm=AWS4-HMAC-SHA256").op,
            nullptr);
}

TEST_F(S3DispatchTest, BucketPutUnknownSubresourcesRejected)
{
  // Regression tests for #80921 and #84193 (PutBucketDefaultStorageClass).
  for (const char* q : {
        "accelerate",
        "analytics&id=1",
        "defaultStorageClass",
        "intelligent-tiering&id=1",
        "inventory&id=1",
        "metadataConfiguration",
        "metadataTable",
        "metrics&id=1",
        "uploads",
        "location",
      }) {
    expect_rejected(run_dispatch(bucket_handler, OP_PUT, q),
                           std::string("PUT /bucket?") + q);
  }

  // Plain CreateBucket and supported sub-resources still dispatch.
  EXPECT_NE(run_dispatch(bucket_handler, OP_PUT, "").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_PUT, "versioning").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_PUT, "policy").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_PUT, "encryption").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_PUT, "ownershipControls").op, nullptr);
}

TEST_F(S3DispatchTest, BucketGetAndHeadUnknownSubresourcesRejected)
{
  // Regression tests for #80921 and #84193 (GetBucketDefaultStorageClass).
  for (const char* q : {
        "accelerate",
        "analytics",
        "defaultStorageClass",
        "intelligent-tiering",
        "inventory",
        "metadataConfiguration",
        "metadataTable",
        "metrics",
      }) {
    expect_rejected(run_dispatch(bucket_handler, OP_GET, q),
                           std::string("GET /bucket?") + q);
    expect_rejected(run_dispatch(bucket_handler, OP_HEAD, q),
                           std::string("HEAD /bucket?") + q);
  }

  // Disabled pubsub ?notification must also return nullptr (405) instead of ListObjects.
  expect_rejected(
      run_dispatch(bucket_handler_no_pubsub, OP_GET, "notification"),
      "GET /bucket?notification (pubsub disabled)");

  // Valid ListObjects / ListObjectsV2 / ListObjectVersions / HeadBucket queries.
  EXPECT_NE(run_dispatch(bucket_handler, OP_GET, "").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_GET,
                         "list-type=2&prefix=a/&delimiter=/&max-keys=10&"
                         "continuation-token=tok&fetch-owner=true&start-after=a")
                .op,
            nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_GET,
                         "versions&key-marker=k&version-id-marker=v&encoding-type=url")
                .op,
            nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_GET, "uploads&max-uploads=10").op,
            nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_HEAD, "").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_HEAD, "read-stats").op, nullptr);
  // Benign valued query params on read-only GET (e.g. PostObject
  // success_action_redirect target GET /bucket?bucket=...&key=...&etag=...)
  // are allowed, matching AWS S3.
  EXPECT_NE(run_dispatch(bucket_handler, OP_GET,
                         "bucket=mybkt&key=foo.txt&etag=%22abc%22")
                .op,
            nullptr);
}

TEST_F(S3DispatchTest, BucketPostUnknownSubresourcesRejected)
{
  for (const char* q : {
        "metadataConfiguration",
        "renameObject",
        "unknownSubresource",
      }) {
    expect_rejected(run_dispatch(bucket_handler, OP_POST, q),
                           std::string("POST /bucket?") + q);
  }

  EXPECT_NE(run_dispatch(bucket_handler, OP_POST, "").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_POST, "delete").op, nullptr);
  EXPECT_NE(run_dispatch(bucket_handler, OP_POST, "PayloadHash=abc").op, nullptr);
}

TEST_F(S3DispatchTest, ObjectGetAndHeadUnknownSubresourcesRejected)
{
  // Regression tests for #84194 (GetPart ?part&uploadId=... and ?part) and #80921.
  for (const char* q : {
        "part&uploadId=upload-123",
        "part&uploadId=upload-123&partNumber=1",
        "part",
        "unknownSubresource",
        "writeGetObjectResponse",
      }) {
    expect_rejected(run_dispatch(obj_handler, OP_GET, q),
                           std::string("GET /bucket/key?") + q);
    expect_rejected(run_dispatch(obj_handler, OP_HEAD, q),
                           std::string("HEAD /bucket/key?") + q);
  }

  // Valid GetObject / HeadObject / ListParts queries still dispatch.
  EXPECT_NE(run_dispatch(obj_handler, OP_GET, "").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_GET,
                         "versionId=v1&partNumber=2&response-content-type=text/plain")
                .op,
            nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_GET,
                         "uploadId=u1&max-parts=10&part-number-marker=2&encoding-type=url")
                .op,
            nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_HEAD, "versionId=v1&partNumber=1").op,
            nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_HEAD, "uploadId=u1").op, nullptr);
}

TEST_F(S3DispatchTest, ObjectPutDeletePostUnknownSubresourcesRejected)
{
  // PUT object
  for (const char* q : {
        "renameObject",
        "attributes",
        "unknownSubresource",
      }) {
    expect_rejected(run_dispatch(obj_handler, OP_PUT, q),
                           std::string("PUT /bucket/key?") + q);
  }
  EXPECT_NE(run_dispatch(obj_handler, OP_PUT, "").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_PUT, "partNumber=1&uploadId=u1").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_PUT, "append&position=0").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_PUT, "tagging").op, nullptr);

  // DELETE object
  for (const char* q : {
        "acl",
        "legal-hold",
        "retention",
        "unknownSubresource",
      }) {
    expect_rejected(run_dispatch(obj_handler, OP_DELETE, q),
                           std::string("DELETE /bucket/key?") + q);
  }
  EXPECT_NE(run_dispatch(obj_handler, OP_DELETE, "").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_DELETE, "versionId=v1").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_DELETE, "uploadId=u1").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_DELETE, "tagging").op, nullptr);

  // POST object
  for (const char* q : {
        "unknownSubresource",
        "uploadId=u1&extraParam=1",
        "uploads&extraParam=1",
        "restore&extraParam=1",
      }) {
    expect_rejected(run_dispatch(obj_handler, OP_POST, q),
                           std::string("POST /bucket/key?") + q);
  }
  EXPECT_NE(run_dispatch(obj_handler, OP_POST, "").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_POST, "uploads").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_POST, "uploadId=u1").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_POST, "restore&versionId=v1").op, nullptr);
  EXPECT_NE(run_dispatch(obj_handler, OP_POST, "select&select-type=2").op, nullptr);
}

TEST_F(S3DispatchTest, ServiceGetPreservesRedirectQueryParams)
{
  // Service root GET / may be used as a PostObject success_action_redirect
  // target (?bucket=...&key=...&etag=...) and has no destructive fallback.
  EXPECT_NE(run_dispatch(service_handler, OP_GET, "").op, nullptr);
  EXPECT_NE(run_dispatch(service_handler, OP_GET, "max-buckets=10&continuation-token=abc").op,
            nullptr);
  EXPECT_NE(run_dispatch(service_handler, OP_GET, "usage&start-date=2026-01-01").op,
            nullptr);
  EXPECT_NE(run_dispatch(service_handler, OP_GET, "bucket=b&key=foo.txt&etag=%22abc%22").op,
            nullptr);
  EXPECT_NE(run_dispatch(service_handler, OP_HEAD, "").op, nullptr);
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
