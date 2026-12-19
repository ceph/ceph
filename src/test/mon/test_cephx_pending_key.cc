// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <set>
#include <string>

#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"
#include "common/Clock.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "gtest/gtest.h"

namespace {

class TestKeyServer : public KeyServer {
public:
  std::set<int> allowed{CEPH_CRYPTO_AES256KRB5};

  explicit TestKeyServer(CephContext* cct) : KeyServer(cct, nullptr) {}

  bool is_cipher_allowed(int cipher) const override {
    return allowed.contains(cipher);
  }
};

struct LoginResult {
  int ret;
  CryptoKey session_key;
};

class CephxPendingKey : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  TestKeyServer ks{cct};
  EntityName name;

  void SetUp() override {
    ASSERT_TRUE(name.from_str("client.foo"));
    // a good login needs an auth service secret to build its ticket
    KeyServerData::Incremental inc;
    inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    ASSERT_TRUE(ks.prepare_rotating_update(inc.rotating_bl, false));
    ks.apply_data_incremental(inc);
  }

  CryptoKey make_key(int type) {
    CryptoKey k;
    EXPECT_EQ(0, k.create(cct, type));
    return k;
  }

  void add_entity(const CryptoKey& key, const CryptoKey& pending_key) {
    EntityAuth auth;
    auth.key = key;
    auth.pending_key = pending_key;
    encode(std::string("allow r"), auth.caps["mon"]);
    ks.add_auth(name, auth);
  }

  // run the cephx handshake for name, proving possession of client_key
  LoginResult login(CryptoKey client_key) {
    CephxServiceHandler handler(cct, &ks);
    ceph::bufferlist challenge_bl;
    AuthCapsInfo caps;
    EXPECT_EQ(0, handler.start_session(name, 1, true, &challenge_bl, &caps));
    CephXServerChallenge challenge;
    auto p = challenge_bl.cbegin();
    decode(challenge, p);

    CephXAuthenticate req;
    req.client_challenge = 0x1234;
    std::string error;
    cephx_calc_client_server_challenge(cct, client_key,
				       challenge.server_challenge,
				       req.client_challenge, &req.key, error);
    EXPECT_TRUE(error.empty()) << error;

    ceph::bufferlist in;
    CephXRequestHeader header{CEPHX_GET_AUTH_SESSION_KEY};
    encode(header, in);
    encode(req, in);
    auto q = in.cbegin();
    ceph::bufferlist out;
    LoginResult r;
    std::string connection_secret;
    r.ret = handler.handle_request(q, 0, &out, &caps, &r.session_key,
				   &connection_secret);
    return r;
  }
};

} // anonymous namespace

// handle_request() returns 1 when the client proved its key
constexpr int login_ok = 1;

// while a key is pending, the active key keeps working and does not commit it
TEST_F(CephxPendingKey, active_key_login_keeps_pending)
{
  ks.allowed.insert(CEPH_CRYPTO_AES);
  const auto key = make_key(CEPH_CRYPTO_AES);
  add_entity(key, make_key(CEPH_CRYPTO_AES256KRB5));
  auto r = login(key);
  EXPECT_EQ(login_ok, r.ret);
  EXPECT_EQ(CEPH_CRYPTO_AES, (int)r.session_key.get_type());
  EXPECT_TRUE(ks.get_used_pending_keys().empty());
}

TEST_F(CephxPendingKey, pending_key_with_same_cipher)
{
  const auto pending = make_key(CEPH_CRYPTO_AES256KRB5);
  add_entity(make_key(CEPH_CRYPTO_AES256KRB5), pending);
  auto r = login(pending);
  EXPECT_EQ(login_ok, r.ret);
  EXPECT_EQ(CEPH_CRYPTO_AES256KRB5, (int)r.session_key.get_type());
  EXPECT_EQ(1u, ks.get_used_pending_keys().size());
}

// a failed login must not retire the active key a client may still depend on
TEST_F(CephxPendingKey, wrong_key_does_not_commit_pending)
{
  add_entity(make_key(CEPH_CRYPTO_AES256KRB5), make_key(CEPH_CRYPTO_AES256KRB5));
  EXPECT_EQ(-EACCES, login(make_key(CEPH_CRYPTO_AES256KRB5)).ret);
  EXPECT_TRUE(ks.get_used_pending_keys().empty());
}

// a client can move to an allowed cipher after the old one was disabled
TEST_F(CephxPendingKey, pending_key_with_allowed_cipher)
{
  const auto key = make_key(CEPH_CRYPTO_AES);
  const auto pending = make_key(CEPH_CRYPTO_AES256KRB5);
  add_entity(key, pending);
  EXPECT_EQ(-EACCES, login(key).ret);
  auto r = login(pending);
  EXPECT_EQ(login_ok, r.ret);
  EXPECT_EQ(CEPH_CRYPTO_AES256KRB5, (int)r.session_key.get_type());
  EXPECT_EQ(1u, ks.get_used_pending_keys().size());
}

TEST_F(CephxPendingKey, pending_key_with_disallowed_cipher)
{
  const auto pending = make_key(CEPH_CRYPTO_AES);
  add_entity(make_key(CEPH_CRYPTO_AES256KRB5), pending);
  EXPECT_EQ(-EACCES, login(pending).ret);
  EXPECT_TRUE(ks.get_used_pending_keys().empty());
}

// when a requested service's rotating secrets are all expired, the login
// handshake skips that service instead of issuing an invalid/stale ticket
TEST_F(CephxPendingKey, expired_other_key_is_skipped_on_login)
{
  auto key = make_key(CEPH_CRYPTO_AES256KRB5);
  EntityAuth auth;
  auth.key = key;
  encode(std::string("allow r"), auth.caps["mon"]);
  encode(std::string("allow r"), auth.caps["osd"]);
  ks.add_auth(name, auth);

  // replace OSD rotating secrets with expired entries while keeping AUTH/MON valid
  KeyServerData rot_data;
  {
    ceph::bufferlist rot_bl;
    ASSERT_TRUE(ks.prepare_rotating_update(rot_bl, true));
    rot_data.decode_rotating(rot_bl);
  }
  utime_t now = ceph_clock_now();
  RotatingSecrets expired_osd;
  for (uint64_t id = 2; id <= 4; ++id) {
    ExpiringCryptoKey ek;
    ek.key = make_key(CEPH_CRYPTO_AES256KRB5);
    ek.expiration = now - utime_t(3600 * (5 - id), 0);
    expired_osd.secrets[id] = ek;
  }
  rot_data.rotating_secrets[CEPH_ENTITY_TYPE_OSD] = expired_osd;
  rot_data.rotating_ver++;
  {
    KeyServerData::Incremental inc;
    inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    rot_data.encode_rotating(inc.rotating_bl);
    ks.apply_data_incremental(inc);
  }

  CephxServiceHandler handler(cct, &ks);
  ceph::bufferlist challenge_bl;
  AuthCapsInfo caps;
  ASSERT_EQ(0, handler.start_session(name, 1, true, &challenge_bl, &caps));
  CephXServerChallenge challenge;
  auto cp = challenge_bl.cbegin();
  decode(challenge, cp);

  CephXAuthenticate req;
  req.client_challenge = 0x1234;
  req.other_keys = CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD;
  std::string error;
  cephx_calc_client_server_challenge(cct, key, challenge.server_challenge,
				     req.client_challenge, &req.key, error);
  ASSERT_TRUE(error.empty()) << error;

  ceph::bufferlist in;
  CephXRequestHeader header{CEPHX_GET_AUTH_SESSION_KEY};
  encode(header, in);
  encode(req, in);
  auto q = in.cbegin();
  ceph::bufferlist out;
  CryptoKey session_key;
  std::string connection_secret;
  ASSERT_EQ(login_ok, handler.handle_request(q, 0, &out, &caps, &session_key,
					     &connection_secret));

  // decode reply: header + auth ticket reply + connection_secret bl + extra tickets bl
  auto rp = out.cbegin();
  CephXResponseHeader resp_hdr;
  decode(resp_hdr, rp);
  ASSERT_EQ(0, resp_hdr.status);

  CephXTicketManager tm(cct);
  ASSERT_TRUE(tm.verify_service_ticket_reply(key, rp));
  ceph::bufferlist cbl;
  decode(cbl, rp);
  ceph::bufferlist extra;
  decode(extra, rp);
  ASSERT_GT(extra.length(), 0u);

  auto ep = extra.cbegin();
  ASSERT_TRUE(tm.verify_service_ticket_reply(session_key, ep));
  EXPECT_TRUE(tm.have_key(CEPH_ENTITY_TYPE_MON));
  EXPECT_FALSE(tm.have_key(CEPH_ENTITY_TYPE_OSD));
}
