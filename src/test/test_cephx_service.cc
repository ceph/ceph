// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// The monitor side of the cephx challenge response.  CephxServiceHandler
// is built into the mon library, which is not built on Windows, so these
// tests are not in unittest_auth.

#include "include/types.h"
#include "auth/Auth.h"
#include "gtest/gtest.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"

#include <functional>
#include <string>

class CephxChallengeResponse : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  KeyServer ks{cct, nullptr};
  EntityName name;
  CryptoKey key;

  void SetUp() override {
    name.set(CEPH_ENTITY_TYPE_CLIENT, "foo");
    ASSERT_EQ(0, key.create(cct, CEPH_CRYPTO_AES256KRB5));
    EntityAuth auth;
    auth.key = key;
    encode(std::string("allow r"), auth.caps["mon"]);
    ks.add_auth(name, auth);
    KeyServerData::Incremental inc;
    inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    ASSERT_TRUE(ks.prepare_rotating_update(inc.rotating_bl, true));
    ks.apply_data_incremental(inc);
  }
  void TearDown() override {
    cct->_conf.set_val("cephx_require_version", "2");
    cct->_conf.set_val("cephx_service_require_version", "2");
  }

  CephXServerChallenge last_challenge;
  unsigned last_challenge_len = 0;

  // one CEPHX_GET_AUTH_SESSION_KEY exchange; 'tweak' edits the request
  // after the responses are computed, 'tweak_ext' before
  int authenticate(std::function<void(CephXAuthenticate&)> tweak = {},
		   std::function<void(CephXAuthenticate&)> tweak_ext = {}) {
    using ceph::encode;
    CephxServiceHandler h(cct, &ks);
    ceph::bufferlist chal_bl;
    AuthCapsInfo caps;
    int r = h.start_session(name, 4100, true, &chal_bl, &caps);
    if (r < 0) {
      return r;
    }
    CephXServerChallenge ch;
    auto p = chal_bl.cbegin();
    decode(ch, p);
    last_challenge = ch;
    last_challenge_len = chal_bl.length();

    CephXAuthenticate req;
    req.client_challenge = 0x0123456789abcdefull;
    req.client_challenge_ext = 0x1032547698badcfeull;
    if (tweak_ext) {
      tweak_ext(req);
    }
    std::string error;
    cephx_calc_client_server_challenge(cct, key, ch.server_challenge,
				       req.client_challenge, &req.key, error);
    EXPECT_TRUE(error.empty());
    cephx_calc_client_server_proof(cct, key, ch.server_challenge,
				   req.client_challenge, &req.proof,
				   ch.server_challenge_ext,
				   req.client_challenge_ext);
    if (tweak) {
      tweak(req);
    }

    ceph::bufferlist bl;
    CephXRequestHeader header;
    header.request_type = CEPHX_GET_AUTH_SESSION_KEY;
    encode(header, bl);
    encode(req, bl);
    auto in = bl.cbegin();
    ceph::bufferlist out;
    CryptoKey session_key;
    std::string connection_secret;
    return h.handle_request(in, 64, &out, &caps, &session_key,
			    &connection_secret);
  }
};

// handle_request() returns 1 when the entity is authenticated
TEST_F(CephxChallengeResponse, full_response_accepted)
{
  EXPECT_EQ(1, authenticate());
  cct->_conf.set_val("cephx_require_version", "3");
  EXPECT_EQ(1, authenticate());
}

TEST_F(CephxChallengeResponse, short_response_only_below_version_3)
{
  auto v3 = [](CephXAuthenticate& req) { req.proof.clear(); };
  EXPECT_EQ(1, authenticate(v3));
  cct->_conf.set_val("cephx_require_version", "3");
  EXPECT_EQ(-EACCES, authenticate(v3));
  cct->_conf.set_val("cephx_require_version", "2");
  // clients are held to cephx_service_require_version
  cct->_conf.set_val("cephx_service_require_version", "3");
  EXPECT_EQ(-EACCES, authenticate(v3));
}

TEST_F(CephxChallengeResponse, wrong_proof_rejected)
{
  // the 64-bit response is still right, but a client that sends the
  // full response is checked on it
  for (unsigned i : {0u, 15u, 31u}) {
    EXPECT_EQ(-EACCES, authenticate([i](CephXAuthenticate& req) {
      ceph::bufferlist bad;
      std::string s(req.proof.c_str(), req.proof.length());
      s[i] ^= 1;
      bad.append(s);
      req.proof = bad;
    })) << "byte " << i;
  }
  EXPECT_EQ(-EACCES, authenticate([](CephXAuthenticate& req) {
    ceph::bufferlist bad;
    bad.substr_of(req.proof, 0, 31);
    req.proof = bad;
  }));
  EXPECT_EQ(-EACCES, authenticate([](CephXAuthenticate& req) {
    req.key ^= 1;
    req.proof.clear();
  }));
}

// cephx_require_version 3 sends a 128-bit challenge, 2 keeps the 9-byte
// v1 challenge that older clients and the kernel expect
TEST_F(CephxChallengeResponse, challenge_is_128_bits_at_version_3)
{
  EXPECT_EQ(1, authenticate());
  EXPECT_EQ(9u, last_challenge_len);
  EXPECT_EQ(0u, last_challenge.server_challenge_ext);

  cct->_conf.set_val("cephx_service_require_version", "3");
  EXPECT_EQ(1, authenticate());
  EXPECT_EQ(17u, last_challenge_len);
  EXPECT_NE(0u, last_challenge.server_challenge_ext);
  const auto first = last_challenge;
  EXPECT_EQ(1, authenticate());
  EXPECT_NE(first.server_challenge_ext, last_challenge.server_challenge_ext);
}

TEST_F(CephxChallengeResponse, version_3_needs_the_128_bit_proof)
{
  cct->_conf.set_val("cephx_require_version", "3");
  // a client that leaves out its half of the 128-bit client challenge
  EXPECT_EQ(-EACCES, authenticate({}, [](CephXAuthenticate& req) {
    req.client_challenge_ext = 0;
  }));
  // a client that ignores the server's extension (a v4 client: right
  // proof for the 64-bit challenges only)
  EXPECT_EQ(-EACCES, authenticate([this](CephXAuthenticate& req) {
    cephx_calc_client_server_proof(cct, key, last_challenge.server_challenge,
				   req.client_challenge, &req.proof);
  }));
  // the proof covers the client's extension
  EXPECT_EQ(-EACCES, authenticate([](CephXAuthenticate& req) {
    req.client_challenge_ext ^= 1;
  }));
}

TEST_F(CephxChallengeResponse, lowered_version_still_checks_a_128_bit_challenge)
{
  using ceph::encode;
  // the challenge went out at 3; a client cannot then fall back to the
  // 64-bit response even if the requirement is lowered in between
  cct->_conf.set_val("cephx_require_version", "3");
  CephxServiceHandler h(cct, &ks);
  ceph::bufferlist chal_bl;
  AuthCapsInfo caps;
  ASSERT_EQ(0, h.start_session(name, 4101, true, &chal_bl, &caps));
  CephXServerChallenge ch;
  auto p = chal_bl.cbegin();
  decode(ch, p);
  ASSERT_NE(0u, ch.server_challenge_ext);
  cct->_conf.set_val("cephx_require_version", "2");

  CephXAuthenticate req;
  req.client_challenge = 7;
  std::string error;
  cephx_calc_client_server_challenge(cct, key, ch.server_challenge,
				     req.client_challenge, &req.key, error);
  ceph::bufferlist bl;
  CephXRequestHeader header;
  header.request_type = CEPHX_GET_AUTH_SESSION_KEY;
  encode(header, bl);
  encode(req, bl);
  auto in = bl.cbegin();
  ceph::bufferlist out;
  CryptoKey session_key;
  std::string connection_secret;
  EXPECT_EQ(-EACCES, h.handle_request(in, 64, &out, &caps, &session_key,
				      &connection_secret));
}
