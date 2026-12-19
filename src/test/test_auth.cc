// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"
#include "include/stringify.h"
#include "auth/Auth.h"
#include "gtest/gtest.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "auth/AuthRegistry.h"
#include "auth/KeyRing.h"
#include "auth/RotatingKeyRing.h"
#include "auth/cephx/CephxClientHandler.h"
#include "auth/cephx/CephxProtocol.h"
#include "common/Clock.h"

#include <chrono>
#include <cstdlib>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>

#include <unistd.h>

TEST(AuthRegistry, con_modes)
{
  auto cct = g_ceph_context;
  AuthRegistry reg(cct);
  std::vector<uint32_t> modes;

  const std::vector<uint32_t> crc_secure = { CEPH_CON_MODE_CRC,
					     CEPH_CON_MODE_SECURE };
  const std::vector<uint32_t> secure_crc = { CEPH_CON_MODE_SECURE,
					     CEPH_CON_MODE_CRC };
  const std::vector<uint32_t> secure = { CEPH_CON_MODE_SECURE };

  cct->_conf.set_val(
    "enable_experimental_unrecoverable_data_corrupting_features", "*");

  // baseline: everybody agrees
  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  cct->_conf.set_val("ms_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_service_mode", "crc secure");
  cct->_conf.set_val("ms_client_mode", "crc secure");
  cct->_conf.set_val("ms_mon_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_mon_service_mode", "crc secure");
  cct->_conf.set_val("ms_mon_client_mode", "crc secure");
  cct->_conf.apply_changes(NULL);

  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  ASSERT_EQ((uint32_t)CEPH_CON_MODE_CRC, reg.pick_mode(CEPH_ENTITY_TYPE_OSD,
						       CEPH_AUTH_CEPHX,
						       crc_secure));

  // what mons prefer secure, internal to mon cluster only
  cct->_conf.set_val("ms_mon_cluster_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_OSD);

  /* mon/mgr are treated the same, and relevant config is ms_mon_cluster_mode */
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MON);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  // how all cluster -> mon connections secure?
  cct->_conf.set_val("ms_mon_service_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_OSD);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MON);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);


  // how about client -> mon connections?
  cct->_conf.set_val("ms_mon_client_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  //  ms_mon)client_mode doesn't does't affect daemons, though...
  cct->_conf.set_val("ms_mon_service_mode", "crc secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MON);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  // how about all internal cluster connection secure?
  cct->_conf.set_val("ms_cluster_mode", "secure");
  cct->_conf.set_val("ms_mon_service_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_OSD);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MGR);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MDS);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MON);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  // how about all connections to the cluster?
  cct->_conf.set_val("ms_service_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, crc_secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_OSD);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MGR);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  cct->_set_module_type(CEPH_ENTITY_TYPE_MDS);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  // client forcing things?
  cct->_conf.set_val("ms_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_service_mode", "crc secure");
  cct->_conf.set_val("ms_client_mode", "secure");
  cct->_conf.set_val("ms_mon_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_mon_service_mode", "crc secure");
  cct->_conf.set_val("ms_mon_client_mode", "secure");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure);

  // client *preferring* secure?
  cct->_conf.set_val("ms_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_service_mode", "crc secure");
  cct->_conf.set_val("ms_client_mode", "secure crc");
  cct->_conf.set_val("ms_mon_cluster_mode", "crc secure");
  cct->_conf.set_val("ms_mon_service_mode", "crc secure");
  cct->_conf.set_val("ms_mon_client_mode", "secure crc");
  cct->_conf.apply_changes(NULL);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure_crc);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MGR, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure_crc);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure_crc);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MDS, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, secure_crc);

  // back to normalish, for the benefit of the next test(s)
  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);  
}

// With a key, the methods for a peer include cephx exactly when, without one,
// no_keyring_disabled_cephx() says it was dropped for that peer.
TEST(AuthRegistry, no_keyring_disabled_cephx_per_peer)
{
  auto cct = g_ceph_context;
  const int old_type = cct->get_module_type();
  std::map<std::string, std::string> old_conf;
  for (auto o : {"auth_cluster_required", "auth_service_required",
                 "auth_client_required", "keyring"}) {
    old_conf[o] = cct->_conf.get_val<std::string>(o);
  }
  // keyring is the key source that can change at runtime
  char keyring[] = "/tmp/test-auth-keyring-XXXXXX";
  int fd = ::mkstemp(keyring);
  ASSERT_LE(0, fd);
  const std::string contents =
    "[client.admin]\n\tkey = AQAAAAAAAAAAABAAAQIDBAUGBwgJCgsMDQ4PEA==\n";
  ASSERT_EQ((ssize_t)contents.size(),
            ::write(fd, contents.data(), contents.size()));
  ::close(fd);
  AuthRegistry reg(cct);
  auto load_key = [&](bool have_key) {
    cct->_conf.set_val("keyring", have_key ? keyring : "/nonexistent");
    cct->_conf.apply_changes(nullptr);
    reg.refresh_config();
  };

  for (int cephx_lists = 0; cephx_lists < 8; ++cephx_lists) {
    cct->_conf.set_val("auth_cluster_required",
                       cephx_lists & 1 ? "cephx" : "none");
    cct->_conf.set_val("auth_service_required",
                       cephx_lists & 2 ? "cephx" : "none");
    cct->_conf.set_val("auth_client_required",
                       cephx_lists & 4 ? "cephx" : "none");
    for (int type : {CEPH_ENTITY_TYPE_CLIENT, CEPH_ENTITY_TYPE_MON,
                     CEPH_ENTITY_TYPE_MGR, CEPH_ENTITY_TYPE_OSD}) {
      cct->_set_module_type(type);
      for (int peer : {CEPH_ENTITY_TYPE_MON, CEPH_ENTITY_TYPE_MGR,
                       CEPH_ENTITY_TYPE_OSD, CEPH_ENTITY_TYPE_MDS,
                       CEPH_ENTITY_TYPE_CLIENT}) {
        load_key(true);
        bool cephx = reg.is_supported_method(peer, CEPH_AUTH_CEPHX);
        ASSERT_FALSE(reg.no_keyring_disabled_cephx(peer));
        load_key(false);
        ASSERT_EQ(cephx, reg.no_keyring_disabled_cephx(peer))
          << "lists " << cephx_lists << " type " << type << " peer " << peer;
      }
    }
  }

  cct->_set_module_type(old_type);
  for (auto& [o, v] : old_conf) {
    cct->_conf.set_val(o, v);
  }
  cct->_conf.apply_changes(nullptr);
  ::unlink(keyring);
}

TEST(AuthRegistry, con_modes_aes256)
{
  auto cct = g_ceph_context;
  AuthRegistry reg(cct);
  std::vector<uint32_t> modes;

  const std::vector<uint32_t> aes256 = { CEPH_CON_MODE_SECURE_AES256 };
  const std::vector<uint32_t> aes256_secure_crc = {
    CEPH_CON_MODE_SECURE_AES256, CEPH_CON_MODE_SECURE, CEPH_CON_MODE_CRC };
  const std::vector<uint32_t> secure_crc = { CEPH_CON_MODE_SECURE,
					     CEPH_CON_MODE_CRC };
  const std::vector<uint32_t> crc = { CEPH_CON_MODE_CRC };

  EXPECT_STREQ("secure-aes256",
	       ceph_con_mode_name(CEPH_CON_MODE_SECURE_AES256));
  EXPECT_TRUE(AuthRegistry::is_secure_mode(CEPH_CON_MODE_SECURE_AES256));
  EXPECT_TRUE(AuthRegistry::is_secure_mode(CEPH_CON_MODE_SECURE));
  EXPECT_FALSE(AuthRegistry::is_secure_mode(CEPH_CON_MODE_CRC));

  AuthConnectionMeta meta;
  meta.con_mode = CEPH_CON_MODE_SECURE_AES256;
  EXPECT_TRUE(meta.is_mode_secure());
  EXPECT_FALSE(meta.is_mode_crc());
  // key(32) + rx nonce(12) + tx nonce(12) must fit
  EXPECT_GE(meta.get_connection_secret_length(), 32u + 12u + 12u);

  cct->_set_module_type(CEPH_ENTITY_TYPE_CLIENT);
  cct->_conf.set_val("ms_client_mode", "secure-aes256 secure crc");
  cct->_conf.set_val("ms_mon_client_mode", "secure-aes256");
  cct->_conf.apply_changes(NULL);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, aes256_secure_crc);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_MON, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, aes256);
  // AUTH_NONE only ever gets crc
  reg.get_supported_modes(CEPH_ENTITY_TYPE_OSD, CEPH_AUTH_NONE, &modes);
  ASSERT_EQ(modes, crc);

  // a server that knows the mode picks it when the client prefers it ...
  cct->_set_module_type(CEPH_ENTITY_TYPE_OSD);
  cct->_conf.set_val("ms_service_mode", "secure-aes256 secure crc");
  cct->_conf.apply_changes(NULL);
  ASSERT_EQ((uint32_t)CEPH_CON_MODE_SECURE_AES256,
	    reg.pick_mode(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX,
			  aes256_secure_crc));
  // ... and an old client never offers it
  ASSERT_EQ((uint32_t)CEPH_CON_MODE_SECURE,
	    reg.pick_mode(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX,
			  secure_crc));

  // a server that does not allow it falls back to the client's next choice
  cct->_conf.set_val("ms_service_mode", "crc secure");
  cct->_conf.apply_changes(NULL);
  ASSERT_EQ((uint32_t)CEPH_CON_MODE_SECURE,
	    reg.pick_mode(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX,
			  aes256_secure_crc));
  // and a strict client gets nothing
  ASSERT_EQ((uint32_t)CEPH_CON_MODE_UNKNOWN,
	    reg.pick_mode(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, aes256));

  // unknown mode names are skipped, not fatal
  cct->_conf.set_val("ms_service_mode", "bogus secure-aes256");
  cct->_conf.apply_changes(NULL);
  reg.get_supported_modes(CEPH_ENTITY_TYPE_CLIENT, CEPH_AUTH_CEPHX, &modes);
  ASSERT_EQ(modes, aes256);

  // restore what the other tests expect
  cct->_conf.set_val("ms_client_mode", "crc secure");
  cct->_conf.set_val("ms_mon_client_mode", "secure crc");
  cct->_conf.set_val("ms_service_mode", "crc secure");
  cct->_conf.apply_changes(NULL);
}

namespace {

// AES-CBC block size, i.e. strlen(CEPH_AES_IV)
constexpr size_t aes_block_len = 16;

constexpr uint32_t svc = CEPH_ENTITY_TYPE_OSD;
constexpr uint64_t gid = 42;
// this length lands the garbled block on created and expires alone
constexpr char eid[] = "client-tamper";
constexpr int sealing_key_lifetime = 7200;

// where the ticket fields land in the plaintext encode_encrypt_enc_bl seals
struct Offsets {
  size_t auid;
  size_t stamps;
  size_t allow_all;
};

Offsets
plaintext_offsets()
{
  using ceph::encode;
  EntityName name;
  name.set(CEPH_ENTITY_TYPE_CLIENT, eid);
  ceph::bufferlist bl;
  __u8 v = 1;
  uint64_t u = 0;
  utime_t t;
  encode(v, bl); // encode_encrypt_enc_bl struct_v
  encode(u, bl); // AUTH_ENC_MAGIC
  encode(v, bl); // CephXServiceTicketInfo struct_v
  v = 2;
  encode(v, bl); // AuthTicket struct_v
  encode(name, bl);
  encode(u, bl); // global_id
  Offsets off;
  off.auid = bl.length();
  encode(u, bl); // auid
  off.stamps = bl.length();
  encode(t, bl); // created
  encode(t, bl); // expires
  v = 1;
  encode(v, bl); // AuthCapsInfo struct_v
  off.allow_all = bl.length();
  return off;
}

// mon side: mint a ticket sealed by the service's fixed secret
CephXTicketHandler
mint_fixed(
    CephContext* cct,
    KeyRing& keys,
    bool allow_all = false,
    const ceph::bufferlist* caps = nullptr,
    int ttl = 3600)
{
  using ceph::encode;
  CephXSessionAuthInfo info;
  info.service_id = svc;
  info.secret_id = (uint64_t)-1; // general secret, not rotating
  info.ticket.name.set(CEPH_ENTITY_TYPE_CLIENT, eid);
  info.ticket.global_id = gid;
  info.ticket.init_timestamps(ceph_clock_now(), ttl);
  info.ticket.caps.allow_all = allow_all;
  if (caps)
    info.ticket.caps.caps = *caps;
  else
    encode(std::string("allow rw pool=foo"), info.ticket.caps.caps);
  EXPECT_EQ(0, info.session_key.create(cct, CEPH_CRYPTO_AES));
  EXPECT_EQ(0, info.service_secret.create(cct, CEPH_CRYPTO_AES));

  EntityName service_name;
  service_name.set_type(svc);
  keys.add(service_name, info.service_secret);

  CephXTicketHandler h(cct, svc);
  EXPECT_TRUE(cephx_build_service_ticket_blob(cct, info, h.ticket));
  h.session_key = info.session_key;
  return h;
}

struct RotatingTicketParams {
  int created_off;
  int ttl;
  uint32_t created_nsec;
  uint32_t expires_nsec;
  uint32_t session_nsec;
};

// Use historical timestamps so the tests cannot depend on the verifier's clock.
CephXTicketHandler
mint_rotating(
    CephContext* cct,
    RotatingKeyRing& keys,
    RotatingTicketParams params)
{
  using ceph::encode;
  const utime_t base(1700000000, 0);
  ExpiringCryptoKey sealing;
  const ceph::bufferptr service_secret("fedcba9876543210", aes_block_len);
  EXPECT_EQ(0, sealing.key.set_secret(CEPH_CRYPTO_AES, service_secret, base));
  sealing.expiration = utime_t(base.sec() + sealing_key_lifetime, 0);

  RotatingSecrets secrets;
  secrets.add(sealing); // secret_id 1, the sealing secret
  keys.set_secrets(std::move(secrets));

  CephXSessionAuthInfo info;
  info.service_id = svc;
  info.secret_id = 1;
  info.ticket.name.set(CEPH_ENTITY_TYPE_CLIENT, eid);
  info.ticket.global_id = gid;
  info.ticket.created = utime_t(base.sec() + params.created_off, 0);
  info.ticket.expires = utime_t(info.ticket.created.sec() + params.ttl, 0);
  // nsec_ref() bypasses the utime_t constructor, which would normalize a
  // carry away and hide the out-of-range nanoseconds these tests set.
  info.ticket.created.nsec_ref() = params.created_nsec;
  info.ticket.expires.nsec_ref() = params.expires_nsec;
  encode(std::string("allow rw pool=foo"), info.ticket.caps.caps);
  const ceph::bufferptr session_secret(
      "0123456789abcdef", aes_block_len);
  utime_t session_created = base;
  session_created.nsec_ref() = params.session_nsec;
  EXPECT_EQ(
      0,
      info.session_key.set_secret(
          CEPH_CRYPTO_AES,
          session_secret,
          session_created));
  info.service_secret = sealing.key;

  CephXTicketHandler h(cct, svc);
  EXPECT_TRUE(cephx_build_service_ticket_blob(cct, info, h.ticket));
  h.session_key = info.session_key;
  return h;
}

bool
verify_authorizer(
    CephContext* cct,
    const KeyStore& keys,
    const CephXTicketHandler& handler)
{
  std::unique_ptr<CephXAuthorizer> a(handler.build_authorizer(gid));
  EXPECT_TRUE(a);
  if (!a)
    return false;
  auto p = a->bl.cbegin();
  CephXServiceTicketInfo ticket_info;
  ceph::bufferlist reply;
  return cephx_verify_authorizer(
      cct, keys, p, 0, ticket_info, nullptr, nullptr, &reply);
}

} // anonymous namespace

TEST(KeyRing, pending_key_round_trip)
{
  CephContext* cct = g_ceph_context;
  EntityName name;
  ASSERT_TRUE(name.from_str("client.foo"));
  CryptoKey key, pending_key;
  ASSERT_EQ(0, key.create(cct, CEPH_CRYPTO_AES));
  ASSERT_EQ(0, pending_key.create(cct, CEPH_CRYPTO_AES));

  KeyRing written;
  written.add(name, key, pending_key);
  ceph::bufferlist bl;
  written.encode_plaintext(bl);
  ASSERT_NE(std::string::npos, bl.to_str().find("pending key = "));

  KeyRing read;
  auto p = bl.cbegin();
  ASSERT_NO_THROW(read.decode(p));
  EntityAuth auth;
  ASSERT_TRUE(read.get_auth(name, auth));
  EXPECT_EQ(key.encode_base64(), auth.key.encode_base64());
  EXPECT_EQ(pending_key.encode_base64(), auth.pending_key.encode_base64());
}

TEST(KeyRing, reject_bad_pending_key)
{
  CryptoKey key;
  ASSERT_EQ(0, key.create(g_ceph_context, CEPH_CRYPTO_AES));
  const std::string head = "[client.foo]\n\tkey = " + key.encode_base64() + "\n";

  ceph::bufferlist good;
  good.append(head);
  KeyRing read;
  auto p = good.cbegin();
  ASSERT_NO_THROW(read.decode(p));

  ceph::bufferlist bad;
  bad.append(head + "\tpending key = not-base64\n");
  auto q = bad.cbegin();
  EXPECT_THROW(read.decode(q), ceph::buffer::malformed_input);
}

class CephxServiceTicket : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  KeyRing keys;
};

class CephxRotatingServiceTicket : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  KeyRing backing;
  RotatingKeyRing keys{cct, svc, &backing};

  bool verifies(RotatingTicketParams params) {
    return verify_authorizer(
        cct, keys, mint_rotating(cct, keys, std::move(params)));
  }
};

TEST_F(CephxServiceTicket, verify_good_ticket)
{
  ASSERT_TRUE(verify_authorizer(cct, keys, mint_fixed(cct, keys)));
}

// The service's challenge to an authorizer: 64 bits by default, 128 at
// cephx_require_version 3, and the authorizer must echo all of it.
class CephxAuthorizerChallenge : public CephxServiceTicket {
protected:
  void TearDown() override {
    cct->_conf.set_val("cephx_require_version", "2");
    cct->_conf.set_val("cephx_service_require_version", "2");
  }

  // first round: no challenge yet, so the service answers with one
  std::unique_ptr<CephXAuthorizer> start(
      const CephXTicketHandler& h,
      std::unique_ptr<AuthAuthorizerChallenge>& challenge,
      ceph::bufferlist& challenge_bl) {
    std::unique_ptr<CephXAuthorizer> a(h.build_authorizer(gid));
    EXPECT_TRUE(a);
    auto p = a->bl.cbegin();
    CephXServiceTicketInfo ticket_info;
    EXPECT_FALSE(cephx_verify_authorizer(
        cct, keys, p, 0, ticket_info, &challenge, nullptr, &challenge_bl));
    EXPECT_TRUE(challenge);
    EXPECT_GT(challenge_bl.length(), 0u);
    return a;
  }

  bool finish(CephXAuthorizer& a,
              std::unique_ptr<AuthAuthorizerChallenge>& challenge) {
    auto p = a.bl.cbegin();
    CephXServiceTicketInfo ticket_info;
    ceph::bufferlist reply;
    return cephx_verify_authorizer(
        cct, keys, p, 0, ticket_info, &challenge, nullptr, &reply);
  }

  static CephXAuthorizeChallenge& sent(
      std::unique_ptr<AuthAuthorizerChallenge>& challenge) {
    return *static_cast<CephXAuthorizeChallenge*>(challenge.get());
  }
};

TEST_F(CephxAuthorizerChallenge, version_2_sends_64_bits)
{
  std::unique_ptr<AuthAuthorizerChallenge> challenge;
  ceph::bufferlist challenge_bl;
  auto a = start(mint_fixed(cct, keys), challenge, challenge_bl);
  ASSERT_TRUE(a);
  EXPECT_EQ(0u, sent(challenge).server_challenge_ext);
  ASSERT_TRUE(a->add_challenge(cct, challenge_bl));
  EXPECT_TRUE(finish(*a, challenge));
}

TEST_F(CephxAuthorizerChallenge, version_3_sends_128_bits)
{
  cct->_conf.set_val("cephx_service_require_version", "3");
  std::unique_ptr<AuthAuthorizerChallenge> challenge;
  ceph::bufferlist challenge_bl;
  auto a = start(mint_fixed(cct, keys), challenge, challenge_bl);
  ASSERT_TRUE(a);
  EXPECT_NE(0u, sent(challenge).server_challenge_ext);
  ASSERT_TRUE(a->add_challenge(cct, challenge_bl));
  EXPECT_TRUE(finish(*a, challenge));
}

// an authorizer that answers only the first 64 bits, as older clients and
// kernels do, is refused, also after the version was lowered again
TEST_F(CephxAuthorizerChallenge, short_answer_to_128_bit_challenge)
{
  cct->_conf.set_val("cephx_require_version", "3");
  const auto h = mint_fixed(cct, keys);
  std::unique_ptr<AuthAuthorizerChallenge> challenge;
  ceph::bufferlist challenge_bl;
  auto a = start(h, challenge, challenge_bl);
  ASSERT_TRUE(a);
  const auto& c = sent(challenge);
  ASSERT_NE(0u, c.server_challenge_ext);
  cct->_conf.set_val("cephx_require_version", "2");

  CephXAuthorize msg;
  msg.nonce = a->nonce;
  msg.have_challenge = true;
  msg.server_challenge_plus_one = c.server_challenge + 1;
  for (uint64_t ext : {uint64_t(0), c.server_challenge_ext ^ 1}) {
    msg.server_challenge_ext = ext;
    a->bl = a->base_bl;
    std::string error;
    ASSERT_EQ(0, encode_encrypt(cct, msg, a->session_key,
                                CEPHX_KEY_USAGE_AUTHORIZE, a->bl, error));
    EXPECT_FALSE(finish(*a, challenge)) << ext;
  }
  msg.server_challenge_ext = c.server_challenge_ext;
  a->bl = a->base_bl;
  std::string error;
  ASSERT_EQ(0, encode_encrypt(cct, msg, a->session_key,
                              CEPHX_KEY_USAGE_AUTHORIZE, a->bl, error));
  EXPECT_TRUE(finish(*a, challenge));
}

TEST(CephxChallenge, authorizer_challenge_encoding)
{
  using ceph::encode;
  using ceph::decode;
  CephXAuthorizeChallenge ch;
  ch.server_challenge = 1;
  ceph::bufferlist bl;
  encode(ch, bl);
  ASSERT_EQ(9u, bl.length());
  EXPECT_EQ(1, bl[0]);
  ch.server_challenge_ext = 2;
  ceph::bufferlist bl2;
  encode(ch, bl2);
  ASSERT_EQ(17u, bl2.length());
  EXPECT_EQ(2, bl2[0]);
  CephXAuthorizeChallenge back;
  auto p = bl2.cbegin();
  decode(back, p);
  EXPECT_TRUE(p.end());
  EXPECT_EQ(2u, back.server_challenge_ext);
  auto q = bl.cbegin();
  decode(back, q);
  EXPECT_EQ(0u, back.server_challenge_ext);

  // the reply stays v2 without an extension, so older services read it
  CephXAuthorize msg;
  msg.nonce = 3;
  msg.have_challenge = true;
  msg.server_challenge_plus_one = 4;
  ceph::bufferlist ml;
  encode(msg, ml);
  ASSERT_EQ(18u, ml.length());
  EXPECT_EQ(2, ml[0]);
  msg.server_challenge_ext = 5;
  ceph::bufferlist ml3;
  encode(msg, ml3);
  ASSERT_EQ(26u, ml3.length());
  EXPECT_EQ(3, ml3[0]);
  CephXAuthorize mback;
  auto r = ml3.cbegin();
  decode(mback, r);
  EXPECT_TRUE(r.end());
  EXPECT_EQ(5u, mback.server_challenge_ext);
}

TEST_F(CephxServiceTicket, accept_long_lifetime)
{
  ASSERT_TRUE(verify_authorizer(
      cct, keys, mint_fixed(cct, keys, false, nullptr, 30 * 24 * 3600)));
}

// a ticket carrying allow_all is tampered even though it decrypts cleanly
TEST_F(CephxServiceTicket, reject_allow_all)
{
  ASSERT_FALSE(
      verify_authorizer(cct, keys, mint_fixed(cct, keys, true)));
}

// a CBC bit-flip in block K sets a chosen byte of block K+1 while garbling
// only block K; flip allow_all on and check the ticket is still refused.
TEST_F(CephxServiceTicket, reject_bit_flipped_allow_all)
{
  CephXTicketHandler m = mint_fixed(cct, keys);
  const Offsets off = plaintext_offsets();

  // flip one block ahead of allow_all; the garbled block must start at created
  const size_t flip_off = off.allow_all - aes_block_len;
  ASSERT_LE(off.stamps, (flip_off / aes_block_len) * aes_block_len);
  ASSERT_LT(flip_off, m.ticket.blob.length());

  m.ticket.blob.c_str()[flip_off] ^= 0x01;

  ASSERT_FALSE(verify_authorizer(cct, keys, m));
}

// Both ticket timestamps are historical; verification uses the session key.
TEST_F(CephxRotatingServiceTicket, verify_good_rotating_ticket)
{
  ASSERT_TRUE(verifies({.created_off = 60, .ttl = 3600}));
}

TEST_F(CephxRotatingServiceTicket, accept_long_lifetime)
{
  // TTL changes and the verifier's keyring do not impose a lifetime limit.
  EXPECT_TRUE(verifies({.created_off = 0, .ttl = 30 * 24 * 3600}));
}

TEST_F(CephxRotatingServiceTicket, reject_reversed_timestamps)
{
  EXPECT_FALSE(verifies({.created_off = 0, .ttl = -1}));
}

TEST_F(CephxRotatingServiceTicket, enforce_creation_slop)
{
  EXPECT_TRUE(verifies({.created_off = -300, .ttl = 3600}));
  EXPECT_TRUE(verifies({.created_off = 300, .ttl = 3600}));
  EXPECT_FALSE(verifies({.created_off = -301, .ttl = 3600}));
  EXPECT_FALSE(verifies({.created_off = 301, .ttl = 3600}));
}

// a different uid means tampering. the encoder writes the constant whatever
// the ticket holds, so corrupt the plaintext and reseal
TEST_F(CephxServiceTicket, reject_bad_auid)
{
  CephXTicketHandler m = mint_fixed(cct, keys);

  EntityName service_name;
  service_name.set_type(svc);
  CryptoKey sk;
  ASSERT_TRUE(keys.get_secret(service_name, sk));

  ceph::bufferlist plain;
  std::string error;
  ASSERT_EQ(
      0, sk.decrypt_ext(
             cct, CEPHX_KEY_USAGE_TICKET_INFO, m.ticket.blob, plain, &error));
  const size_t auid = plaintext_offsets().auid;
  ASSERT_LT(auid, plain.length());
  plain.c_str()[auid] ^= 0x01;
  m.ticket.blob.clear();
  ASSERT_EQ(
      0, sk.encrypt_ext(
             cct, CEPHX_KEY_USAGE_TICKET_INFO, plain, m.ticket.blob, &error));

  ASSERT_FALSE(verify_authorizer(cct, keys, m));
}

TEST_F(CephxServiceTicket, reject_corrupted_timestamps)
{
  CephXTicketHandler m = mint_fixed(cct, keys);
  EntityName service_name;
  service_name.set_type(svc);
  CryptoKey sk;
  ASSERT_TRUE(keys.get_secret(service_name, sk));

  ceph::bufferlist plain;
  std::string error;
  ASSERT_EQ(0, sk.decrypt_ext(
      cct, CEPHX_KEY_USAGE_TICKET_INFO, m.ticket.blob, plain, &error));
  const size_t stamps = plaintext_offsets().stamps;
  ASSERT_EQ(0u, stamps % aes_block_len);
  ASSERT_LE(stamps + aes_block_len, plain.length());
  // Model the garbled timestamp block without changing caps or the session
  // key. Use valid nanoseconds and ordering to isolate the creation check.
  ceph::bufferlist times;
  encode(utime_t(1, 0), times);
  encode(utime_t(3601, 0), times);
  auto p = plain.begin();
  p.seek(stamps);
  p.copy_in(times.length(), times.c_str());
  m.ticket.blob.clear();
  ASSERT_EQ(0, sk.encrypt_ext(
      cct, CEPHX_KEY_USAGE_TICKET_INFO, plain, m.ticket.blob, &error));
  ASSERT_FALSE(verify_authorizer(cct, keys, m));
}

TEST_F(CephxRotatingServiceTicket, enforce_nsec_edges)
{
  EXPECT_TRUE(verifies(
      {.created_off = 60, .ttl = 3600, .created_nsec = 1000000000}));
  EXPECT_TRUE(verifies(
      {.created_off = 60, .ttl = 3600, .expires_nsec = 1000000000}));
  EXPECT_FALSE(verifies(
      {.created_off = 60, .ttl = 3600, .created_nsec = 1000000001}));
  EXPECT_FALSE(verifies(
      {.created_off = 60, .ttl = 3600, .expires_nsec = 1000000001}));
  EXPECT_TRUE(verifies(
      {.created_off = 60, .ttl = 3600, .session_nsec = 1000000000}));
  EXPECT_FALSE(verifies(
      {.created_off = 60, .ttl = 3600, .session_nsec = 0xffffffff}));
}

// shortening the caps length prefix truncates the string in place, dropping a
// clause off the grant; nothing after it moves, so it otherwise verifies
TEST_F(CephxServiceTicket, reject_truncated_caps)
{
  using ceph::encode;

  const std::string str = "allow rwx pool=foo";
  ceph::bufferlist caps;
  encode((uint32_t)9, caps); // length of "allow rwx", the unscoped prefix
  caps.append(str.data(), str.size());

  ASSERT_FALSE(
      verify_authorizer(cct, keys, mint_fixed(cct, keys, false, &caps)));
}

TEST_F(CephxServiceTicket, reject_undecodable_caps)
{
  using ceph::encode;

  ceph::bufferlist caps;
  encode((uint32_t)1, caps);

  ASSERT_FALSE(
      verify_authorizer(cct, keys, mint_fixed(cct, keys, false, &caps)));
}

namespace {

CephXSessionAuthInfo
session_info(CephContext* cct, uint32_t service_id, int validity)
{
  CephXSessionAuthInfo info;
  info.service_id = service_id;
  info.secret_id = 1;
  info.ticket.name.set(CEPH_ENTITY_TYPE_CLIENT, eid);
  info.ticket.global_id = gid;
  info.ticket.init_timestamps(ceph_clock_now(), validity);
  info.validity = utime_t(validity, 0);
  EXPECT_EQ(0, info.session_key.create(cct, CEPH_CRYPTO_AES));
  EXPECT_EQ(0, info.service_secret.create(cct, CEPH_CRYPTO_AES));
  return info;
}

// mon side: a service ticket reply sealed for the holder of 'principal'
void
build_reply(
    CephContext* cct,
    CryptoKey& principal,
    std::vector<CephXSessionAuthInfo> infos,
    ceph::bufferlist& bl)
{
  CryptoKey unused;
  EXPECT_TRUE(cephx_build_service_ticket_reply(
      cct, principal, std::move(infos), false, unused, bl));
}

} // anonymous namespace

// a later renew_after for the MGR ticket could leave it due on its own
TEST(CephxTicketManager, tickets_in_one_reply_come_due_together)
{
  CephContext* cct = g_ceph_context;
  CryptoKey principal;
  ASSERT_EQ(0, principal.create(cct, CEPH_CRYPTO_AES));
  ceph::bufferlist bl;
  build_reply(cct, principal,
	      {session_info(cct, CEPH_ENTITY_TYPE_MON, 3600),
	       session_info(cct, CEPH_ENTITY_TYPE_OSD, 3600),
	       session_info(cct, CEPH_ENTITY_TYPE_MGR, 3600)},
	      bl);

  CephXTicketManager tickets(cct);
  auto p = bl.cbegin();
  ASSERT_TRUE(tickets.verify_service_ticket_reply(principal, p));
  const utime_t mon = tickets.get_handler(CEPH_ENTITY_TYPE_MON).renew_after;
  EXPECT_EQ(mon, tickets.get_handler(CEPH_ENTITY_TYPE_OSD).renew_after);
  EXPECT_EQ(mon, tickets.get_handler(CEPH_ENTITY_TYPE_MGR).renew_after);
}

class CephxClientTickets : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;
  KeyRing keyring;
  RotatingKeyRing rotating{cct, CEPH_ENTITY_TYPE_CLIENT, &keyring};
  std::unique_ptr<CephxClientHandler> client;
  CryptoKey auth_session_key;

  int respond(uint16_t type, CryptoKey& principal,
	      std::vector<CephXSessionAuthInfo> infos) {
    using ceph::encode;
    ceph::bufferlist bl;
    CephXResponseHeader header;
    header.request_type = type;
    header.status = 0;
    encode(header, bl);
    build_reply(cct, principal, std::move(infos), bl);
    auto p = bl.cbegin();
    return client->handle_response(0, p, nullptr, nullptr);
  }

  // authenticate, then get service tickets back with the given lifetimes
  void get_tickets(std::vector<std::pair<uint32_t, int>> services) {
    using ceph::encode;
    CryptoKey secret;
    ASSERT_EQ(0, secret.create(cct, CEPH_CRYPTO_AES));
    keyring.add(cct->_conf->name, secret);
    client = std::make_unique<CephxClientHandler>(cct, &rotating);
    client->set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD |
			  CEPH_ENTITY_TYPE_MGR);

    ceph::bufferlist bl;
    CephXServerChallenge challenge;
    challenge.server_challenge = 1;
    encode(challenge, bl);
    auto p = bl.cbegin();
    ASSERT_EQ(-EAGAIN, client->handle_response(0, p, nullptr, nullptr));

    CephXSessionAuthInfo auth = session_info(cct, CEPH_ENTITY_TYPE_AUTH, 3600);
    auth_session_key = auth.session_key;
    ASSERT_EQ(-EAGAIN, respond(CEPHX_GET_AUTH_SESSION_KEY, secret, {auth}));

    std::vector<CephXSessionAuthInfo> infos;
    for (auto& [service_id, validity] : services)
      infos.push_back(session_info(cct, service_id, validity));
    ASSERT_EQ(0, respond(CEPHX_GET_PRINCIPAL_SESSION_KEY, auth_session_key,
			 infos));
  }
};

// a held MGR ticket left unrenewed outlives its rotating secret
TEST_F(CephxClientTickets, renew_mgr_ticket_due_alone)
{
  // validity 2s: renew_after is 1.5s out (validity/4 before expiry)
  ASSERT_NO_FATAL_FAILURE(get_tickets({{CEPH_ENTITY_TYPE_MON, 3600},
				       {CEPH_ENTITY_TYPE_OSD, 3600},
				       {CEPH_ENTITY_TYPE_MGR, 2}}));
  ASSERT_FALSE(client->need_tickets());
  std::this_thread::sleep_for(std::chrono::milliseconds(1700));
  ASSERT_TRUE(client->need_tickets());

  // the renewal asks for the MGR ticket alone
  client->prepare_build_request();
  ceph::bufferlist req;
  ASSERT_EQ(0, client->build_request(req));
  auto p = req.cbegin();
  CephXRequestHeader header;
  header.decode(p);
  ASSERT_EQ(CEPHX_GET_PRINCIPAL_SESSION_KEY, header.request_type);
  p = req.cbegin();
  p += req.length() - 5; // ends with the CephXServiceTicketRequest
  CephXServiceTicketRequest ticket_req;
  ticket_req.decode(p);
  ASSERT_TRUE(p.end());
  ASSERT_EQ((uint32_t)CEPH_ENTITY_TYPE_MGR, ticket_req.keys);

  // and once it arrives, nothing is due
  ASSERT_EQ(0, respond(CEPHX_GET_PRINCIPAL_SESSION_KEY, auth_session_key,
		       {session_info(cct, CEPH_ENTITY_TYPE_MGR, 3600)}));
  ASSERT_FALSE(client->need_tickets());
}

// mons that never issue a MGR ticket must not be asked for one in a loop
TEST_F(CephxClientTickets, skip_mgr_ticket_never_issued)
{
  ASSERT_NO_FATAL_FAILURE(get_tickets(
      {{CEPH_ENTITY_TYPE_MON, 3600}, {CEPH_ENTITY_TYPE_OSD, 3600}}));
  ASSERT_FALSE(client->need_tickets());
}

// likewise for a MGR ticket issued without an expiry (a zero ttl)
TEST_F(CephxClientTickets, skip_mgr_ticket_without_expiry)
{
  ASSERT_NO_FATAL_FAILURE(get_tickets({{CEPH_ENTITY_TYPE_MON, 3600},
				       {CEPH_ENTITY_TYPE_OSD, 3600},
				       {CEPH_ENTITY_TYPE_MGR, 0}}));
  ASSERT_FALSE(client->need_tickets());
}

// the full-length challenge response is the HMAC-SHA256 that the 64-bit
// response folds
TEST(CephxChallenge, proof_is_the_unfolded_response)
{
  CephContext* cct = g_ceph_context;
  CryptoKey key;
  ASSERT_EQ(0, key.create(cct, CEPH_CRYPTO_AES256KRB5));

  uint64_t folded = 0;
  std::string error;
  cephx_calc_client_server_challenge(cct, key, 0x1122334455667788ull,
				     0x99aabbccddeeff00ull, &folded, error);
  ASSERT_TRUE(error.empty());

  ceph::bufferlist proof;
  cephx_calc_client_server_proof(cct, key, 0x1122334455667788ull,
				 0x99aabbccddeeff00ull, &proof);
  ASSERT_EQ(32u, proof.length());

  CephXChallengeBlob b;
  b.server_challenge = 0x1122334455667788ull;
  b.client_challenge = 0x99aabbccddeeff00ull;
  ceph::bufferlist bl;
  encode(b, bl);
  const auto hmac = key.hmac_sha256(cct, bl);
  EXPECT_EQ(0, memcmp(proof.c_str(), hmac.v, hmac.SIZE));

  uint64_t x = 0;
  for (unsigned i = 0; i < proof.length(); i += 8) {
    ceph_le64 w;
    memcpy(&w, proof.c_str() + i, 8);
    x ^= w;
  }
  EXPECT_EQ(folded, x);

  // either challenge changes it
  ceph::bufferlist other;
  cephx_calc_client_server_proof(cct, key, 0x1122334455667789ull,
				 0x99aabbccddeeff00ull, &other);
  EXPECT_FALSE(proof.contents_equal(other));
  cephx_calc_client_server_proof(cct, key, 0x1122334455667788ull,
				 0x99aabbccddeeff01ull, &other);
  EXPECT_FALSE(proof.contents_equal(other));
}

TEST(CephxChallenge, no_proof_for_legacy_aes)
{
  CephContext* cct = g_ceph_context;
  CryptoKey key;
  ASSERT_EQ(0, key.create(cct, CEPH_CRYPTO_AES));
  ceph::bufferlist proof;
  proof.append("stale");
  cephx_calc_client_server_proof(cct, key, 1, 2, &proof);
  EXPECT_EQ(0u, proof.length());
}

TEST(CephxChallenge, authenticate_v3_decodes_without_proof)
{
  using ceph::encode;
  // what a v3 client (or kernel) sends
  ceph::bufferlist bl;
  __u8 struct_v = 3;
  encode(struct_v, bl);
  encode(uint64_t(5), bl);
  encode(uint64_t(6), bl);
  encode(CephXTicketBlob(), bl);
  encode(uint32_t(7), bl);

  CephXAuthenticate req;
  auto p = bl.cbegin();
  decode(req, p);
  EXPECT_EQ(5u, req.client_challenge);
  EXPECT_EQ(6u, req.key);
  EXPECT_EQ(7u, req.other_keys);
  EXPECT_EQ(0u, req.proof.length());
  EXPECT_TRUE(p.end());

  // and a v4 request round-trips, with the proof at the end so that
  // older monitors stop reading before it
  CephXAuthenticate v4 = req;
  v4.proof.append(std::string(32, 'p'));
  ceph::bufferlist bl4;
  encode(v4, bl4);
  ASSERT_GT(bl4.length(), bl.length());
  ceph::bufferlist head;
  head.substr_of(bl4, 1, bl.length() - 1);
  ceph::bufferlist head3;
  head3.substr_of(bl, 1, bl.length() - 1);
  EXPECT_TRUE(head.contents_equal(head3));
  CephXAuthenticate back;
  auto q = bl4.cbegin();
  decode(back, q);
  EXPECT_TRUE(back.proof.contents_equal(v4.proof));
  EXPECT_TRUE(q.end());
}

// v5: the second half of a 128-bit client challenge, after the proof
TEST(CephxChallenge, authenticate_v5_round_trip)
{
  using ceph::encode;
  using ceph::decode;
  CephXAuthenticate req;
  req.client_challenge = 1;
  req.key = 2;
  req.proof.append(std::string(32, 'p'));
  req.client_challenge_ext = 0x0102030405060708ull;
  ceph::bufferlist bl;
  encode(req, bl);
  EXPECT_EQ(5, bl[0]);
  // the last 8 bytes, so that v4 monitors stop before them
  ceph::bufferlist tail;
  tail.substr_of(bl, bl.length() - 8, 8);
  auto t = tail.cbegin();
  uint64_t ext;
  decode(ext, t);
  EXPECT_EQ(req.client_challenge_ext, ext);
  CephXAuthenticate back;
  auto p = bl.cbegin();
  decode(back, p);
  EXPECT_TRUE(p.end());
  EXPECT_EQ(req.client_challenge_ext, back.client_challenge_ext);
  EXPECT_TRUE(back.proof.contents_equal(req.proof));
}

// a 64-bit server challenge keeps the v1 encoding (9 bytes, which is all
// that older clients and the kernel accept); a 128-bit one is v2
TEST(CephxChallenge, server_challenge_encoding)
{
  using ceph::encode;
  using ceph::decode;
  CephXServerChallenge ch;
  ch.server_challenge = 0x1122334455667788ull;
  ceph::bufferlist bl;
  encode(ch, bl);
  ASSERT_EQ(9u, bl.length());
  EXPECT_EQ(1, bl[0]);

  ch.server_challenge_ext = 0x99aabbccddeeff00ull;
  ceph::bufferlist bl2;
  encode(ch, bl2);
  ASSERT_EQ(17u, bl2.length());
  EXPECT_EQ(2, bl2[0]);
  CephXServerChallenge back;
  auto p = bl2.cbegin();
  decode(back, p);
  EXPECT_TRUE(p.end());
  EXPECT_EQ(ch.server_challenge, back.server_challenge);
  EXPECT_EQ(ch.server_challenge_ext, back.server_challenge_ext);

  // a v1 challenge clears what an earlier v2 left
  auto q = bl.cbegin();
  decode(back, q);
  EXPECT_EQ(0u, back.server_challenge_ext);
}

// a v2 challenge or a v5 request cut short of its extension is refused
// instead of being read with a zero (i.e. 64-bit) extension
TEST(CephxChallenge, truncated_extensions_do_not_decode)
{
  using ceph::encode;
  using ceph::decode;
  CephXServerChallenge ch;
  ch.server_challenge = 1;
  ch.server_challenge_ext = 2;
  ceph::bufferlist bl;
  encode(ch, bl);
  for (unsigned n = 9; n < bl.length(); n++) {
    ceph::bufferlist cut;
    cut.substr_of(bl, 0, n);
    CephXServerChallenge back;
    auto p = cut.cbegin();
    EXPECT_THROW(decode(back, p), ceph::buffer::error) << n;
  }

  CephXAuthenticate req;
  req.client_challenge = 1;
  req.key = 2;
  req.proof.append(std::string(32, 'p'));
  req.client_challenge_ext = 3;
  ceph::bufferlist rl;
  encode(req, rl);
  for (unsigned n = rl.length() - 8; n < rl.length(); n++) {
    ceph::bufferlist cut;
    cut.substr_of(rl, 0, n);
    CephXAuthenticate back;
    auto p = cut.cbegin();
    EXPECT_THROW(decode(back, p), ceph::buffer::error) << n;
  }
}

// with a 128-bit challenge the proof also covers both extensions
TEST(CephxChallenge, proof_covers_the_128_bit_challenges)
{
  using ceph::encode;
  using ceph::decode;
  CephContext* cct = g_ceph_context;
  CryptoKey key;
  ASSERT_EQ(0, key.create(cct, CEPH_CRYPTO_AES256KRB5));
  const uint64_t sc = 0x1122334455667788ull, cc = 0x99aabbccddeeff00ull;
  const uint64_t sx = 0x0102030405060708ull, cx = 0x1112131415161718ull;

  ceph::bufferlist proof;
  cephx_calc_client_server_proof(cct, key, sc, cc, &proof, sx, cx);
  ASSERT_EQ(32u, proof.length());

  CephXChallengeBlob b;
  b.server_challenge = sc;
  b.client_challenge = cc;
  ceph::bufferlist bl;
  encode(b, bl);
  encode(sx, bl);
  encode(cx, bl);
  const auto hmac = key.hmac_sha256(cct, bl);
  EXPECT_EQ(0, memcmp(proof.c_str(), hmac.v, hmac.SIZE));

  // each half of each challenge counts
  ceph::bufferlist narrow, other;
  cephx_calc_client_server_proof(cct, key, sc, cc, &narrow);
  EXPECT_FALSE(proof.contents_equal(narrow));
  cephx_calc_client_server_proof(cct, key, sc, cc, &other, sx ^ 1, cx);
  EXPECT_FALSE(proof.contents_equal(other));
  cephx_calc_client_server_proof(cct, key, sc, cc, &other, sx, cx ^ 1);
  EXPECT_FALSE(proof.contents_equal(other));
}
