// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <memory>
#include <string>
#include <utility>

#include <fmt/format.h>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "driver/rados/rgw_sal_rados.h"
#include "rgw_acl.h"
#include "rgw_auth.h"
#include "rgw_client_io.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_rest_swift.h"
#include "rgw_sal_filter.h"

namespace {

const std::string owner_id{"formpost-owner"};
const std::string temp_url_key{"formpost-test-temp-url-key"};
const std::string container{"formpost-container"};
const std::string boundary{"formposttestboundary"};

RGWUserInfo
owner_info()
{
  RGWUserInfo info;
  info.user_id = rgw_user(owner_id);
  info.display_name = owner_id;
  info.temp_url_keys[0] = temp_url_key;
  return info;
}

/* The container's owner, with no store behind it. */
class TestUser : public rgw::sal::RadosUser {
public:
  TestUser() : RadosUser(nullptr, owner_info()) {}

  int
  load_user(const DoutPrefixProvider*, optional_yield) override
  {
    return 0;
  }
};

/* Serves the container and its owner, the only lookups FormPost makes. */
class TestDriver : public rgw::sal::FilterDriver {
public:
  TestDriver() : FilterDriver(nullptr) {}

  std::unique_ptr<rgw::sal::User>
  get_user(const rgw_user&) override
  {
    return std::make_unique<TestUser>();
  }

  int
  load_bucket(const DoutPrefixProvider*, const rgw_bucket& b,
              std::unique_ptr<rgw::sal::Bucket>* bucket, optional_yield)
      override
  {
    if (b.name != container) {
      return -ENOENT;
    }
    RGWBucketInfo info;
    info.bucket = b;
    info.owner = rgw_user(owner_id);
    *bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, info);
    return 0;
  }
};

/* A client whose request body is the given string. */
class TestClient : public rgw::io::RestfulClient {
  RGWEnv env;
  std::string body;
  size_t pos = 0;

protected:
  int
  init_env(CephContext*) override
  {
    return 0;
  }

public:
  explicit TestClient(std::string body) : body(std::move(body)) {}

  RGWEnv&
  get_env() noexcept override
  {
    return env;
  }

  size_t
  complete_request() override
  {
    return 0;
  }

  size_t
  send_100_continue() override
  {
    return 0;
  }

  size_t
  send_status(int, const char*) override
  {
    return 0;
  }

  size_t
  send_header(const std::string_view&, const std::string_view&) override
  {
    return 0;
  }

  size_t
  send_content_length(uint64_t) override
  {
    return 0;
  }

  size_t
  complete_header() override
  {
    return 0;
  }

  size_t
  recv_body(char* buf, size_t max) override
  {
    const size_t len = std::min(max, body.size() - pos);
    body.copy(buf, len, pos);
    pos += len;
    return len;
  }

  size_t
  send_body(const char*, size_t len) override
  {
    return len;
  }

  void
  flush() override
  {
  }
};

/* Exposes the policy that RGWPostObj::execute() stores as each file's ACL. */
class TestFormPost : public RGWFormPost {
public:
  using RGWFormPost::policy;
};

/*
 * A FormPost request carries no token, so the Swift auth strategy
 * authenticates it as anonymous. Once its form's signature verifies, it
 * uploads as the bucket owner, and the files must be owned by that owner.
 */
class SwiftFormPost : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  TestDriver driver;
  std::atomic_bool replacing{false};
  std::condition_variable cv;
  RGWEnv env;
  RGWProcessEnv penv;
  std::unique_ptr<TestClient> client;
  std::unique_ptr<RGWRestfulIO> io;
  std::unique_ptr<req_state> s;
  TestFormPost op;

  const std::string path = "/swift/v1/" + container;
  const std::string expires = std::to_string(ceph_clock_now().sec() + 600);

  /* The form's HMAC-SHA1 over the request path, an empty redirect, the
   * size and count limits and the expiry, under the temp url key. */
  std::string
  signature() const
  {
    return calc_hmac_sha1(temp_url_key,
                          fmt::format("{}\n\n1024\n1\n{}", path, expires))
        .to_str();
  }

  /* Runs RGWFormPost::get_params() on a form with one file. */
  int
  get_params(const std::string& sig)
  {
    std::string body = fmt::format(
        "--{boundary}\r\n"
        "Content-Disposition: form-data; name=\"max_file_size\"\r\n"
        "\r\n"
        "1024\r\n"
        "--{boundary}\r\n"
        "Content-Disposition: form-data; name=\"max_file_count\"\r\n"
        "\r\n"
        "1\r\n"
        "--{boundary}\r\n"
        "Content-Disposition: form-data; name=\"expires\"\r\n"
        "\r\n"
        "{expires}\r\n"
        "--{boundary}\r\n"
        "Content-Disposition: form-data; name=\"signature\"\r\n"
        "\r\n"
        "{signature}\r\n"
        "--{boundary}\r\n"
        "Content-Disposition: form-data; name=\"file1\"; filename=\"file.txt\"\r\n"
        "Content-Type: text/plain\r\n"
        "\r\n"
        "formpost body\r\n"
        "--{boundary}--\r\n",
        fmt::arg("boundary", boundary), fmt::arg("expires", expires),
        fmt::arg("signature", sig));

    env.init(cct);
    env.set("REQUEST_METHOD", "POST");
    env.set("REQUEST_URI", path);
    env.set("CONTENT_TYPE", "multipart/form-data; boundary=" + boundary);
    env.set("CONTENT_LENGTH", std::to_string(body.size()));
    s = std::make_unique<req_state>(cct, penv, &env, 0);
    client = std::make_unique<TestClient>(std::move(body));
    io = std::make_unique<RGWRestfulIO>(cct, client.get());
    s->cio = io.get();
    s->ratelimit_data = std::make_shared<RateLimiter>(cct, replacing, cv);
    s->init_state.url_bucket = container;
    /* What the auth strategy sets for a request authenticated as anonymous. */
    s->owner.id = rgw_user(RGW_USER_ANON_ID);

    op.init(&driver, s.get(), nullptr);
    return op.get_params(null_yield);
  }
};

TEST_F(SwiftFormPost, UploadOwnedByBucketOwner)
{
  ASSERT_EQ(0, get_params(signature()));

  const rgw_owner owner{rgw_user(owner_id)};
  EXPECT_EQ(owner, s->owner.id);

  EXPECT_EQ(owner, op.policy.get_owner().id);
  EXPECT_EQ(owner_id, op.policy.get_owner().display_name);
  const auto& grants = op.policy.get_acl().get_grant_map();
  ASSERT_EQ(1u, grants.size());
  ASSERT_EQ(1u, grants.count(owner_id));
  EXPECT_EQ(static_cast<uint32_t>(RGW_PERM_FULL_CONTROL),
            grants.find(owner_id)->second.get_permission().get_permissions());
  EXPECT_EQ(0u, grants.count(RGW_USER_ANON_ID));
}

TEST_F(SwiftFormPost, InvalidSignatureRefused)
{
  EXPECT_EQ(-EPERM, get_params(std::string(40, '0')));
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
