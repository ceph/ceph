// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for the trailers of aws-chunked uploads in AWSv4ComplMulti.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <string>

#include <fmt/format.h>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_auth_s3.h"
#include "rgw_client_io.h"
#include "rgw_common.h"
#include "rgw_process_env.h"

namespace {

/* A frontend that hands out a fixed request body. */
class BodyClient : public rgw::io::RestfulClient {
  RGWEnv& env;
  const std::string body;
  size_t pos = 0;

protected:
  int
  init_env(CephContext*) override
  {
    return 0;
  }

public:
  BodyClient(RGWEnv& env, std::string body) : env(env), body(std::move(body))
  {}

  size_t
  send_status(int, const char*) override
  {
    return 0;
  }
  size_t
  send_100_continue() override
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
    std::memcpy(buf, body.data() + pos, len);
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
  {}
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
};

/* A STREAMING-UNSIGNED-PAYLOAD-TRAILER upload, read the way RGWPutObj reads
 * it: the decoded body, then complete(). The checksum filter reads the
 * checksum trailer from req_info.env; no other trailer may land there as if
 * it had been sent as a request header. */
TEST(AWSv4ComplMultiTrailers, OnlyChecksumTrailersReachTheEnv)
{
  using rgw::auth::s3::AWSv4ComplMulti;
  CephContext* const cct = g_ceph_context;

  const std::string data = "trailer test payload";
  const std::string crc32 = "XydD/Q==";
  const std::string body = fmt::format("{:x}\r\n{}\r\n0\r\n", data.size(), data) +
                           "x-amz-checksum-crc32:" + crc32 + "\r\n" +
                           "referer:referer-from-trailer\r\n"
                           "user-agent:agent-from-trailer\nsecond-line\r\n"
                           "x-forwarded-for:192.0.2.1\r\n"
                           "\r\n";

  RGWEnv env;
  env.init(cct);
  env.set("REQUEST_METHOD", "PUT");
  env.set("HTTP_X_AMZ_CONTENT_SHA256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER");
  env.set("HTTP_X_AMZ_DECODED_CONTENT_LENGTH", std::to_string(data.size()));
  env.set("HTTP_X_AMZ_TRAILER",
          "x-amz-checksum-crc32,referer,user-agent,x-forwarded-for");

  RGWProcessEnv penv;
  req_state s(cct, penv, &env, 0);
  BodyClient client(env, body);
  RGWRestfulIO io(cct, &client);
  s.cio = &io;

  const auto completer = std::make_shared<AWSv4ComplMulti>(
      &s, "20260101T000000Z", "20260101/us-east-1/s3/aws4_request", "",
      AWSv4ComplMulti::FLAG_UNSIGNED_PAYLOAD |
          AWSv4ComplMulti::FLAG_TRAILING_CHECKSUM |
          AWSv4ComplMulti::FLAG_UNSIGNED_CHUNKED,
      sha256_digest_t{});
  NoDoutPrefix dpp(cct, ceph_subsys_rgw);
  completer->modify_request_state(&dpp, &s);

  std::string got(data.size(), '\0');
  ASSERT_EQ(data.size(), io.recv_body(got.data(), got.size()));
  ASSERT_EQ(data, got);
  ASSERT_TRUE(completer->complete());

  const char* const cksum = env.get("HTTP_X_AMZ_CHECKSUM_CRC32");
  ASSERT_NE(nullptr, cksum);
  EXPECT_EQ(crc32, cksum);
  EXPECT_EQ(nullptr, env.get("HTTP_REFERER"));
  EXPECT_EQ(nullptr, env.get("HTTP_USER_AGENT"));
  EXPECT_EQ(nullptr, env.get("HTTP_X_FORWARDED_FOR"));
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
