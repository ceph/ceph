// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <memory>
#include <optional>
#include <set>
#include <string>

#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"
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

class CephxTicketRequest : public CephxPendingKey {
protected:
  // ask for an OSD ticket, presenting a ticket for `service`
  int request_osd_ticket(uint32_t service) {
    AuthTicket parent;
    parent.name = name;
    parent.global_id = 1;
    CephXSessionAuthInfo info;
    EXPECT_EQ(0,
	      ks.build_session_auth_info(service, parent, std::nullopt, info));
    CephXTicketHandler ticket(cct, service);
    EXPECT_TRUE(cephx_build_service_ticket_blob(cct, info, ticket.ticket));
    ticket.session_key = info.session_key;
    std::unique_ptr<CephXAuthorizer> authorizer(
      ticket.build_authorizer(parent.global_id));

    ceph::bufferlist in;
    CephXRequestHeader header{CEPHX_GET_PRINCIPAL_SESSION_KEY};
    encode(header, in);
    in.append(authorizer->bl);
    CephXServiceTicketRequest req;
    req.keys = CEPH_ENTITY_TYPE_OSD;
    encode(req, in);

    CephxServiceHandler handler(cct, &ks);
    auto p = in.cbegin();
    ceph::bufferlist out;
    AuthCapsInfo caps;
    return handler.handle_request(p, 0, &out, &caps, nullptr, nullptr);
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

// service tickets are issued against the AUTH ticket only
TEST_F(CephxTicketRequest, needs_auth_ticket)
{
  add_entity(make_key(CEPH_CRYPTO_AES256KRB5), {});
  EXPECT_EQ(0, request_osd_ticket(CEPH_ENTITY_TYPE_AUTH));
  EXPECT_EQ(-EACCES, request_osd_ticket(CEPH_ENTITY_TYPE_MON));
  EXPECT_EQ(-EACCES, request_osd_ticket(CEPH_ENTITY_TYPE_OSD));
}
