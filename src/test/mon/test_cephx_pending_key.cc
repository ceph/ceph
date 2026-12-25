// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <filesystem>
#include <memory>
#include <set>
#include <string>

#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "gtest/gtest.h"
#include "mon/MonMap.h"
#include "mon/Monitor.h"
#include "mon/MonitorDBStore.h"
#include "msg/Messenger.h"
#include "test/osd/MockConnection.h"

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

// A monitor that verifies the authorizer of an incoming connection.
class MonAuthorizer : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  std::string store_path;
  std::unique_ptr<MonitorDBStore> store;
  MonMap monmap;
  std::unique_ptr<Messenger> messenger;
  std::unique_ptr<Monitor> mon;

  void SetUp() override {
    // only daemons verify authorizers
    cct->_set_module_type(CEPH_ENTITY_TYPE_MON);

    EntityName mon_name;
    mon_name.set_type(CEPH_ENTITY_TYPE_MON);
    CryptoKey mon_key;
    ASSERT_EQ(0, mon_key.create(cct, CEPH_CRYPTO_AES));
    // the monitor offers cephx only if the config holds a key
    cct->_conf._clear_safe_to_start_threads();  // so we can set configs
    ASSERT_EQ(0, cct->_conf.set_val("key", mon_key.encode_base64()));
    cct->_conf.set_safe_to_start_threads();

    char path[] = "/tmp/ceph-mon-authorizer-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path));
    store_path = path;
    store = std::make_unique<MonitorDBStore>(store_path);
    std::ostringstream errors;
    ASSERT_EQ(0, store->create_and_open(errors)) << errors.str();
    messenger.reset(Messenger::create_client_messenger(cct, "mon-authorizer"));
    mon = std::make_unique<Monitor>(
        cct, "a", store.get(), messenger.get(), nullptr, &monmap);
    mon->keyring.add(mon_name, mon_key);
    KeyServerData::Incremental inc;
    inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    ASSERT_TRUE(mon->prepare_rotating_update(inc.rotating_bl, false));
    mon->apply_data_incremental(inc);
  }

  void TearDown() override {
    mon.reset();
    messenger.reset();
    if (store) {
      store->close();
      store.reset();
    }
    if (!store_path.empty()) {
      std::filesystem::remove_all(store_path);
    }
    cct->_conf.rm_val("key");
    cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  }

  // the handshake the monitor starts towards a `service` peer, answered by
  // the monitor itself
  int handshake(int service) {
    AuthClient& client = *mon;
    AuthServer& server = *mon;
    ConnectionRef out = ceph::make_ref<MockConnection>();
    out->set_peer_type(service);
    ConnectionRef in = ceph::make_ref<MockConnection>();
    in->set_peer_type(CEPH_ENTITY_TYPE_MON);
    AuthConnectionMeta out_meta, in_meta;
    uint32_t method = 0;
    std::vector<uint32_t> modes;
    ceph::bufferlist request, reply;
    EXPECT_EQ(0, client.get_auth_request(
        out.get(), &out_meta, &method, &modes, &request));
    int r = server.handle_auth_request(
        in.get(), &in_meta, false, method, request, &reply);
    if (r == 0) {
      // the verifier sent a challenge
      EXPECT_EQ(0, client.handle_auth_reply_more(
          out.get(), &out_meta, reply, &request));
      reply.clear();
      r = server.handle_auth_request(
          in.get(), &in_meta, true, method, request, &reply);
    }
    return r;
  }
};

TEST_F(MonAuthorizer, accept_mon_authorizer)
{
  EXPECT_EQ(1, handshake(CEPH_ENTITY_TYPE_MON));
}

// an authorizer for another service is sealed with that service's key
TEST_F(MonAuthorizer, reject_mgr_authorizer)
{
  EXPECT_EQ(-EACCES, handshake(CEPH_ENTITY_TYPE_MGR));
}
