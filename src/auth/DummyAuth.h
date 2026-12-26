// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <vector>

#include "AuthClient.h"
#include "AuthServer.h"
#include "common/ceph_context.h"
#include "include/random.h"

// No authentication at all, for messenger tests.  By default connections
// use crc mode; with set_con_modes() a secure mode can be used too, in
// which case the server makes up a connection secret and sends it to the
// client in the clear.
class DummyAuthClientServer : public AuthClient,
			      public AuthServer {
  std::vector<uint32_t> con_modes = { CEPH_CON_MODE_CRC };
  bool send_secret = true;

public:
  DummyAuthClientServer(CephContext *cct) : AuthServer(cct) {}

  void set_con_modes(std::vector<uint32_t> modes) {
    con_modes = std::move(modes);
  }

  // a server that leaves the client without a connection secret
  void set_send_secret(bool send) {
    send_secret = send;
  }

  // client
  int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    bufferlist *out) override {
    *method = CEPH_AUTH_NONE;
    *preferred_modes = con_modes;
    return 0;
  }

  int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    const bufferlist& bl,
    bufferlist *reply) override {
    ceph_abort();
  }

  int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const bufferlist& bl,
    CryptoKey *session_key,
    std::string *connection_secret) {
    if (bl.length()) {
      *connection_secret = bl.to_str();
    }
    return 0;
  }

  int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override {
    ceph_abort();
  }

  // server
  uint32_t pick_con_mode(
    int peer_type,
    uint32_t auth_method,
    const std::vector<uint32_t>& preferred_modes) override {
    for (auto mode : preferred_modes) {
      if (std::find(con_modes.begin(), con_modes.end(), mode) !=
          con_modes.end()) {
        return mode;
      }
    }
    return CEPH_CON_MODE_UNKNOWN;
  }

  int handle_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    bool more,
    uint32_t auth_method,
    const bufferlist& bl,
    bufferlist *reply) override {
    if (auth_meta->is_mode_secure()) {
      std::string secret(auth_meta->get_connection_secret_length(), '\0');
      for (auto& c : secret) {
        c = static_cast<char>(ceph::util::generate_random_number<int>(0, 255));
      }
      auth_meta->connection_secret = secret;
      if (send_secret) {
        reply->append(secret);
      }
    }
    return 1;
  }
};
