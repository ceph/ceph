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
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <unistd.h>

#include <fmt/format.h>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "log/Log.h"

#include "rgw_auth_s3.h"
#include "rgw_client_io.h"
#include "rgw_common.h"
#include "rgw_process_env.h"

namespace {

/*
 * At debug_rgw 20, SigV4 signing must not write a signature that radosgw
 * computes, or any key of the signing-key derivation chain, to the log.
 */
class SigV4SigningLog : public ::testing::Test {
protected:
  /* rgw_auth_s3.cc logs through the global context set up in main(). */
  CephContext* cct = g_ceph_context;
  std::string saved_debug_rgw;
  std::string log_path;

  void
  SetUp() override
  {
    saved_debug_rgw = cct->_conf.get_val<std::string>("debug_rgw");
    cct->_conf.set_val("debug_rgw", "20/20");
    cct->_conf.apply_changes(nullptr);

    log_path = (std::filesystem::temp_directory_path() /
                ("unittest_rgw_auth_sigv4_log." + std::to_string(::getpid()) +
                 ".log")).string();
    std::filesystem::remove(log_path);
    cct->_log->flush();
    cct->_log->set_log_file(log_path);
    cct->_log->reopen_log_file();
  }

  void
  TearDown() override
  {
    cct->_log->flush();
    cct->_log->set_log_file(
        cct->_conf->log_to_file ? cct->_conf->log_file : std::string{});
    cct->_log->reopen_log_file();
    std::filesystem::remove(log_path);

    cct->_conf.set_val("debug_rgw", saved_debug_rgw);
    cct->_conf.apply_changes(nullptr);
  }

  std::string
  read_log()
  {
    cct->_log->flush();
    std::ifstream in(log_path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  }
};

/* The inputs and expected values are the SigV4 example in the AWS
 * documentation (IAM ListUsers, us-east-1, 2015-08-30). */
TEST_F(SigV4SigningLog, SignatureAndDerivedKeysNotLogged)
{
  const std::string secret_key{"wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"};
  const std::string credential_scope{"20150830/us-east-1/iam/aws4_request"};
  const std::string string_to_sign{
      "AWS4-HMAC-SHA256\n"
      "20150830T123600Z\n"
      "20150830/us-east-1/iam/aws4_request\n"
      "f536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59"};
  const std::string expected_signature{
      "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"};
  const std::vector<std::pair<std::string, std::string>> values{
      {"date_k",
       "0138c7a6cbd60aa727b2f653a522567439dfb9f3e72b21f9b25941a42f04a7cd"},
      {"region_k",
       "f33d5808504bf34812e5fade63308b424b244c59189be2a591dd2282c7cb563f"},
      {"service_k",
       "199e1f48c602a5ae77ce26a46906920e76fc8427aeaa53da643646fcda1ccfb0"},
      {"signing_k",
       "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"},
      {"signature", expected_signature},
  };

  /* Marker lines logged through the same provider at levels 10 and 20 show
   * that the capture works, so the absence checks below cannot pass on an
   * empty log. */
  const std::string marker_10{"sigv4-signing-log-marker-10"};
  const std::string marker_20{"sigv4-signing-log-marker-20"};

  NoDoutPrefix dpp{cct, ceph_subsys_rgw};
  ldpp_dout(&dpp, 10) << marker_10 << dendl;
  const auto signature = rgw::auth::s3::get_v4_signature(
      credential_scope, cct, secret_key, string_to_sign, &dpp);
  ldpp_dout(&dpp, 20) << marker_20 << dendl;

  ASSERT_EQ(std::string_view(signature), expected_signature);

  const auto log = read_log();
  ASSERT_NE(log.find(marker_10), std::string::npos) << "log capture failed";
  ASSERT_NE(log.find(marker_20), std::string::npos) << "log capture failed";
  for (const auto& [name, hex] : values) {
    EXPECT_EQ(log.find(hex), std::string::npos) << name << " was logged";
  }
}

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

constexpr std::string_view chunked_secret_key{
    "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"};
constexpr std::string_view chunked_date{"20150830T123600Z"};
constexpr std::string_view chunked_scope{"20150830/us-east-1/s3/aws4_request"};
constexpr std::string_view chunked_seed_signature{
    "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"};
constexpr std::string_view chunked_data{"trailer test payload"};
constexpr std::string_view chunked_checksum{"x-amz-checksum-crc32:XydD/Q=="};

/* The body of a STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER upload of
 * chunked_data in one chunk, with a CRC32 checksum trailer. */
std::string
signed_trailer_body(std::string_view chunk_signature,
                    std::string_view final_chunk_signature,
                    std::string_view trailer_signature)
{
  return fmt::format("{:x};chunk-signature={}\r\n{}\r\n"
                     "0;chunk-signature={}\r\n"
                     "{}\r\n"
                     "x-amz-trailer-signature:{}\r\n"
                     "\r\n",
                     chunked_data.size(), chunk_signature, chunked_data,
                     final_chunk_signature, chunked_checksum,
                     trailer_signature);
}

/* Sends an upload through AWSv4ComplMulti the way RGWPutObj reads one, the
 * decoded body and then complete(), and returns whether it is accepted. */
bool
put_signed_trailer_upload(CephContext* cct, const std::string& body)
{
  using rgw::auth::s3::AWSv4ComplMulti;

  RGWEnv env;
  env.init(cct);
  env.set("REQUEST_METHOD", "PUT");
  env.set("HTTP_X_AMZ_CONTENT_SHA256",
          "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER");
  env.set("HTTP_X_AMZ_DECODED_CONTENT_LENGTH",
          std::to_string(chunked_data.size()));
  env.set("HTTP_X_AMZ_TRAILER", "x-amz-checksum-crc32");

  RGWProcessEnv penv;
  req_state s(cct, penv, &env, 0);
  BodyClient client(env, body);
  RGWRestfulIO io(cct, &client);
  s.cio = &io;

  const auto completer = AWSv4ComplMulti::create(
      &s, chunked_date, chunked_scope, chunked_seed_signature,
      AWSv4ComplMulti::FLAG_TRAILING_CHECKSUM |
          AWSv4ComplMulti::FLAG_TRAILER_SIGNATURE,
      std::string(chunked_secret_key));
  completer->modify_request_state(&s, &s);

  std::string got(chunked_data.size(), '\0');
  EXPECT_EQ(chunked_data.size(), io.recv_body(got.data(), got.size()));
  EXPECT_EQ(chunked_data, got);
  try {
    return completer->complete();
  } catch (const rgw::io::Exception& e) {
    EXPECT_EQ(ERR_SIGNATURE_NO_MATCH, e.code().value());
    return false;
  }
}

/* In a signed aws-chunked upload with a trailer, radosgw computes the
 * signature of the final, empty chunk and, from it, the trailer signature.
 * complete() does not compare the final chunk's chunk-signature with the
 * one it computes: the trailer signature covers it. So when an upload is
 * refused, neither value it computes need be in the request. */
TEST_F(SigV4SigningLog, TrailerSignaturesNotLogged)
{
  using rgw::auth::s3::AWS4_EMPTY_PAYLOAD_HASH;

  /* The signatures as an uploader computes them. */
  const auto date_k = calc_hmac_sha256(
      fmt::format("AWS4{}", chunked_secret_key), "20150830");
  const auto region_k = calc_hmac_sha256(date_k, "us-east-1");
  const auto service_k = calc_hmac_sha256(region_k, "s3");
  const auto signing_k = calc_hmac_sha256(service_k, "aws4_request");
  const auto sign_chunk = [&](std::string_view prev_signature,
                              std::string_view payload_hash) {
    return calc_hmac_sha256(
               signing_k,
               fmt::format("AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
                           chunked_date, chunked_scope, prev_signature,
                           AWS4_EMPTY_PAYLOAD_HASH, payload_hash))
        .to_str();
  };
  const auto chunk_signature = sign_chunk(
      chunked_seed_signature, calc_hash_sha256(chunked_data).to_str());
  const auto final_chunk_signature =
      sign_chunk(chunk_signature, AWS4_EMPTY_PAYLOAD_HASH);
  const auto trailer_signature =
      calc_hmac_sha256(
          signing_k,
          fmt::format("AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
                      chunked_date, chunked_scope, final_chunk_signature,
                      calc_hash_sha256(fmt::format("{}\n", chunked_checksum))
                          .to_str()))
          .to_str();
  const std::string wrong_signature(64, '0');

  /* radosgw computes the same values: it accepts the upload that carries
   * them. */
  ASSERT_TRUE(put_signed_trailer_upload(
      cct, signed_trailer_body(chunk_signature, final_chunk_signature,
                               trailer_signature)));

  /* The log written while a refused upload is read, between marker lines at
   * levels 10 and 20 that show the capture works. */
  const auto log_of_refused = [&](const std::string& body) {
    const auto from = read_log().size();
    NoDoutPrefix dpp{cct, ceph_subsys_rgw};
    ldpp_dout(&dpp, 10) << "trailer-signing-log-marker-10" << dendl;
    EXPECT_FALSE(put_signed_trailer_upload(cct, body));
    ldpp_dout(&dpp, 20) << "trailer-signing-log-marker-20" << dendl;
    auto log = read_log().substr(from);
    EXPECT_NE(log.find("trailer-signing-log-marker-10"), std::string::npos)
        << "log capture failed";
    EXPECT_NE(log.find("trailer-signing-log-marker-20"), std::string::npos)
        << "log capture failed";
    return log;
  };

  /* A wrong trailer signature. */
  auto log = log_of_refused(signed_trailer_body(
      chunk_signature, final_chunk_signature, wrong_signature));
  EXPECT_EQ(log.find(trailer_signature), std::string::npos)
      << "the trailer signature was logged";

  /* A wrong final chunk signature too. */
  log = log_of_refused(
      signed_trailer_body(chunk_signature, wrong_signature, wrong_signature));
  EXPECT_EQ(log.find(final_chunk_signature), std::string::npos)
      << "the final chunk signature was logged";
  EXPECT_EQ(log.find(trailer_signature), std::string::npos)
      << "the trailer signature was logged";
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
