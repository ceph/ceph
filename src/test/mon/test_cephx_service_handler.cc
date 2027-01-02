// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "auth/Auth.h"
#include "auth/KeyRing.h"
#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"
#include "global/global_context.h"
#include "gtest/gtest.h"

#include <string>

// a stored entity whose cephx key of type 2 has a zero-length secret, which
// decodes, so that `auth add`, `auth import` and `osd new` could store it
class CephxStoredKeyWithoutSecret : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  KeyRing extra;
  KeyServer ks{cct, &extra};
  CephxServiceHandler handler{cct, &ks};
  AuthCapsInfo caps;

  void SetUp() override {
    EntityAuth auth;
    auth.key.decode_base64("AgAAAAAAAAAAAAAA");
    ASSERT_TRUE(auth.key.empty());
    ks.add_auth(name(), auth);
    KeyServerData::Incremental inc;
    inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    ASSERT_TRUE(ks.prepare_rotating_update(inc.rotating_bl, false));
    ks.apply_data_incremental(inc);
    ceph::bufferlist challenge;
    ASSERT_EQ(0, handler.start_session(name(), 4096, true, &challenge, &caps));
  }

  static EntityName name() {
    EntityName n;
    n.set(CEPH_ENTITY_TYPE_OSD, "0");
    return n;
  }

  int request(int type, const ceph::bufferlist& body) {
    using ceph::encode;
    ceph::bufferlist bl;
    CephXRequestHeader header;
    header.request_type = type;
    encode(header, bl);
    bl.append(body);
    auto p = bl.cbegin();
    ceph::bufferlist reply;
    CryptoKey session_key;
    std::string connection_secret;
    return handler.handle_request(p, 0, &reply, &caps, &session_key,
                                  &connection_secret);
  }
};

// CEPHX_GET_AUTH_SESSION_KEY for the entity is refused
TEST_F(CephxStoredKeyWithoutSecret, refuse_auth_session_key)
{
  using ceph::encode;
  CephXAuthenticate req;
  req.client_challenge = 1;
  req.key = 2;
  ceph::bufferlist body;
  encode(req, body);
  ASSERT_EQ(-EACCES, request(CEPHX_GET_AUTH_SESSION_KEY, body));
}

TEST_F(CephxStoredKeyWithoutSecret, refuse_rotating_key)
{
  ASSERT_EQ(-EACCES, request(CEPHX_GET_ROTATING_KEY, ceph::bufferlist()));
}
