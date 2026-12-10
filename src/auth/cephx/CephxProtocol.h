// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_CEPHXPROTOCOL_H
#define CEPH_CEPHXPROTOCOL_H

/*
  Ceph X protocol

  See doc/dev/cephx.rst

*/

/* authenticate requests */
#define CEPHX_GET_AUTH_SESSION_KEY      0x0100
#define CEPHX_GET_PRINCIPAL_SESSION_KEY 0x0200
#define CEPHX_GET_ROTATING_KEY          0x0400

#define CEPHX_REQUEST_TYPE_MASK            0x0F00
#define CEPHX_CRYPT_ERR			1


/* Principal <-> AuthMonitor */
/* The session's connection secret: encrypted with AUTH ticket session key */
#define CEPHX_KEY_USAGE_AUTH_CONNECTION_SECRET  0x03
/* The ticket's CephXServiceTicket containing the session key: uses principal's key for the AUTH ticket otherwise the AUTH ticket session key for the service tickets */
#define CEPHX_KEY_USAGE_TICKET_SESSION_KEY         0x04
/* The ticket's CephXTicketBlob: uses old AUTH session key (if presented) */
#define CEPHX_KEY_USAGE_TICKET_BLOB                0x05

/* Principal <-> Service */
/* Client Authorization Request: using the ticket session key */
#define CEPHX_KEY_USAGE_AUTHORIZE             0x10
/* Service's Challenge: using the ticket session key */
#define CEPHX_KEY_USAGE_AUTHORIZE_CHALLENGE   0x11
/* Service's final reply: using the ticket session key */
#define CEPHX_KEY_USAGE_AUTHORIZE_REPLY       0x12

/* Service Daemon <-> AuthMonitor */
/* Rotating Secret Fetch by Services: service daemon's principal key */
#define CEPHX_KEY_USAGE_ROTATING_SECRET       0x20
/* CephXServiceTicketInfo: rotating service key */
#define CEPHX_KEY_USAGE_TICKET_INFO           0x30

#include "auth/Auth.h"
#include <errno.h>
#include <sstream>

#include "include/common_fwd.h"
/*
 * Authentication
 */

// initial server -> client challenge
struct CephXServerChallenge {
  uint64_t server_challenge;
  // v2: another 64 random bits, so that the challenge has 128 (sent only
  // with cephx_require_version 3: older clients, the kernel among them,
  // refuse a challenge of the new length, but they cannot pass 3 anyway)
  uint64_t server_challenge_ext = 0;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = server_challenge_ext ? 2 : 1;
    encode(struct_v, bl);
    encode(server_challenge, bl);
    if (struct_v >= 2) {
      encode(server_challenge_ext, bl);
    }
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(server_challenge, bl);
    server_challenge_ext = 0;
    if (struct_v >= 2) {
      decode(server_challenge_ext, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
    f->dump_unsigned("server_challenge_ext", server_challenge_ext);
  }
  static std::list<CephXServerChallenge> generate_test_instances() {
    std::list<CephXServerChallenge> ls;
    ls.emplace_back();
    ls.back().server_challenge = 1;
    ls.emplace_back();
    ls.back().server_challenge = 2;
    ls.back().server_challenge_ext = 3;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServerChallenge)


// request/reply headers, for subsequent exchanges.

struct CephXRequestHeader {
  __u16 request_type;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(request_type, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(request_type, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("request_type", request_type);
  }
  static std::list<CephXRequestHeader> generate_test_instances() {
    std::list<CephXRequestHeader> ls;
    ls.emplace_back();
    ls.back().request_type = 1;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXRequestHeader)

struct CephXResponseHeader {
  uint16_t request_type;
  int32_t status;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(request_type, bl);
    encode(status, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(request_type, bl);
    decode(status, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("request_type", request_type);
    f->dump_int("status", status);
  }
  static std::list<CephXResponseHeader> generate_test_instances() {
    std::list<CephXResponseHeader> ls;
    ls.emplace_back();
    ls.back().request_type = 1;
    ls.back().status = 0;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXResponseHeader)

struct CephXTicketBlob {
  uint64_t secret_id;
  ceph::buffer::list blob;

  CephXTicketBlob() : secret_id(0) {}

  void encode(ceph::buffer::list& bl) const {
     using ceph::encode;
     __u8 struct_v = 1;
     encode(struct_v, bl);
     encode(secret_id, bl);
     encode(blob, bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
     using ceph::decode;
     __u8 struct_v;
     decode(struct_v, bl);
     decode(secret_id, bl);
     decode(blob, bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("secret_id", secret_id);
    f->dump_unsigned("blob_len", blob.length());
  }

  static std::list<CephXTicketBlob> generate_test_instances() {
    std::list<CephXTicketBlob> ls;
    ls.emplace_back();
    ls.back().secret_id = 123;
    ls.back().blob.append(std::string_view("this is a blob"));
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXTicketBlob)

// client -> server response to challenge
struct CephXAuthenticate {
  uint64_t client_challenge;
  uint64_t key;
  CephXTicketBlob old_ticket;
  uint32_t other_keys = 0;  // replaces CephXServiceTicketRequest
  // v4: the full-length challenge response, see
  // cephx_calc_client_server_proof(); empty for "aes" keys
  ceph::buffer::list proof;
  // v5: another 64 random bits of client challenge, used in the proof
  // when the server sent a 128-bit challenge
  uint64_t client_challenge_ext = 0;

  bool old_ticket_may_be_omitted;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 5;
    encode(struct_v, bl);
    encode(client_challenge, bl);
    encode(key, bl);
    encode(old_ticket, bl);
    encode(other_keys, bl);
    encode(proof, bl);
    encode(client_challenge_ext, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(client_challenge, bl);
    decode(key, bl);
    decode(old_ticket, bl);
    if (struct_v >= 2) {
      decode(other_keys, bl);
    }
    if (struct_v >= 4) {
      decode(proof, bl);
    }
    client_challenge_ext = 0;
    if (struct_v >= 5) {
      decode(client_challenge_ext, bl);
    }

    // v2 and v3 encodings are the same, but:
    // - some clients that send v1 or v2 don't populate old_ticket
    //   on reconnects (but do on renewals)
    // - any client that sends v3 or later is expected to populate
    //   old_ticket both on reconnects and renewals
    old_ticket_may_be_omitted = struct_v < 3;
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("client_challenge", client_challenge);
    f->dump_unsigned("key", key);
    f->open_object_section("old_ticket");
    old_ticket.dump(f);
    f->close_section();
    f->dump_unsigned("other_keys", other_keys);
    f->dump_unsigned("proof_len", proof.length());
    f->dump_unsigned("client_challenge_ext", client_challenge_ext);
  }
  static std::list<CephXAuthenticate> generate_test_instances() {
    std::list<CephXAuthenticate> ls;
    ls.emplace_back();
    ls.back().client_challenge = 0;
    ls.back().key = 0;
    ls.emplace_back();
    ls.back().client_challenge = 1;
    ls.back().key = 2;
    ls.back().old_ticket.secret_id = 3;
    ls.back().old_ticket.blob.append(std::string_view("this is a blob"));
    ls.back().other_keys = 4;
    ls.emplace_back();
    ls.back().client_challenge = 5;
    ls.back().key = 6;
    ls.back().other_keys = 7;
    ls.back().proof.append(std::string(32, 'p'));
    ls.back().client_challenge_ext = 8;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthenticate)

struct CephXChallengeBlob {
  uint64_t server_challenge, client_challenge;
  
  void encode(ceph::buffer::list& bl) const {
     using ceph::encode;
    encode(server_challenge, bl);
    encode(client_challenge, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(server_challenge, bl);
    decode(client_challenge, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
    f->dump_unsigned("client_challenge", client_challenge);
  }
  static std::list<CephXChallengeBlob> generate_test_instances() {
    std::list<CephXChallengeBlob> ls;
    ls.emplace_back();
    ls.back().server_challenge = 123;
    ls.back().client_challenge = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXChallengeBlob)

void cephx_calc_client_server_challenge(CephContext *cct, 
					CryptoKey& secret, uint64_t server_challenge, uint64_t client_challenge,
					uint64_t *key, std::string &error);

/*
 * The full-length challenge response: HMAC-SHA256 of the encoded
 * CephXChallengeBlob under the entity key, without folding it to 64
 * bits.  When the server sent a 128-bit challenge (server_challenge_ext
 * not 0), both extensions follow the blob as little-endian u64s:
 *
 *   HMAC-SHA256(key, server_challenge || client_challenge ||
 *                    server_challenge_ext || client_challenge_ext)
 *
 * For the legacy "aes" key type it is not defined and the result is
 * empty.
 */
/*
 * cephx_require_version 3 for an entity of this type (daemons:
 * cephx_cluster_require_version, clients: cephx_service_require_version,
 * both: cephx_require_version): it must send the full-length response to
 * the monitor, and the monitor and the services send it 128-bit challenges.
 */
bool cephx_full_response_required(CephContext *cct, uint32_t entity_type);

void cephx_calc_client_server_proof(CephContext *cct,
				    const CryptoKey& secret,
				    uint64_t server_challenge,
				    uint64_t client_challenge,
				    ceph::buffer::list *proof,
				    uint64_t server_challenge_ext = 0,
				    uint64_t client_challenge_ext = 0);


/*
 * getting service tickets
 */
struct CephXSessionAuthInfo {
  uint32_t service_id;
  uint64_t secret_id;
  AuthTicket ticket; /* TODO encapsulate in CephXServiceTicketInfo member */
  CryptoKey session_key; /* ditto */
  CryptoKey service_secret;
  utime_t validity;

  void print(std::ostream& os) const;
};


extern bool cephx_build_service_ticket_blob(CephContext *cct, const CephXSessionAuthInfo& ticket_info, CephXTicketBlob& blob);

extern void cephx_build_service_ticket_request(CephContext *cct, 
					       uint32_t keys,
					       ceph::buffer::list& request);

extern bool cephx_build_service_ticket_reply(CephContext *cct,
					     CryptoKey& principal_secret,
					     std::vector<CephXSessionAuthInfo> ticket_info,
                                             bool should_encrypt_ticket,
                                             CryptoKey& ticket_enc_key,
					     ceph::buffer::list& reply);

struct CephXServiceTicketRequest {
  uint32_t keys;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(keys, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(keys, bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("keys", keys);
  }

  static std::list<CephXServiceTicketRequest> generate_test_instances() {
    std::list<CephXServiceTicketRequest> ls;
    ls.emplace_back();
    ls.back().keys = 123;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicketRequest)


/*
 * Authorize
 */

struct CephXAuthorizeReply {
  uint64_t nonce_plus_one;
  std::string connection_secret;
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    if (connection_secret.size()) {
      struct_v = 2;
    }
    encode(struct_v, bl);
    encode(nonce_plus_one, bl);
    if (struct_v >= 2) {
      struct_v = 2;
      encode(connection_secret, bl);
    }
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(nonce_plus_one, bl);
    if (struct_v >= 2) {
      decode(connection_secret, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("nonce_plus_one", nonce_plus_one);
    f->dump_string("connection_secret", connection_secret);
  }
  static std::list<CephXAuthorizeReply> generate_test_instances() {
    std::list<CephXAuthorizeReply> ls;
    ls.emplace_back();
    ls.back().nonce_plus_one = 0;
    ls.emplace_back();
    ls.back().nonce_plus_one = 123;
    ls.back().connection_secret = "secret";
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorizeReply)


struct CephXAuthorizer : public AuthAuthorizer {
private:
  CephContext *cct;
public:
  uint64_t nonce;
  ceph::buffer::list base_bl;

  explicit CephXAuthorizer(CephContext *cct_)
    : AuthAuthorizer(CEPH_AUTH_CEPHX), cct(cct_), nonce(0) {}

  bool build_authorizer();
  bool verify_reply(ceph::buffer::list::const_iterator& reply,
		    std::string *connection_secret) override;
  bool add_challenge(CephContext *cct, const ceph::buffer::list& challenge) override;
};



/*
 * TicketHandler
 */
struct CephXTicketHandler {
  uint32_t service_id;
  CryptoKey session_key;
  CephXTicketBlob ticket;        // opaque to us
  utime_t renew_after, expires;
  bool have_key_flag;

  CephXTicketHandler(CephContext *cct_, uint32_t service_id_)
    : service_id(service_id_), have_key_flag(false), cct(cct_) { }

  // to build our ServiceTicket
  bool verify_service_ticket_reply(CryptoKey& principal_secret,
				 ceph::buffer::list::const_iterator& indata,
				 const utime_t& now);
  // to access the service
  CephXAuthorizer *build_authorizer(uint64_t global_id) const;

  bool have_key();
  bool need_key() const;

  void invalidate_ticket() {
    have_key_flag = false;
  }
private:
  CephContext *cct;
};

struct CephXTicketManager {
  typedef std::map<uint32_t, CephXTicketHandler> tickets_map_t;
  tickets_map_t tickets_map;
  uint64_t global_id;

  explicit CephXTicketManager(CephContext *cct_) : global_id(0), cct(cct_) {}

  bool verify_service_ticket_reply(CryptoKey& principal_secret,
				 ceph::buffer::list::const_iterator& indata);

  CephXTicketHandler& get_handler(uint32_t type) {
    tickets_map_t::iterator i = tickets_map.find(type);
    if (i != tickets_map.end())
      return i->second;
    CephXTicketHandler newTicketHandler(cct, type);
    std::pair < tickets_map_t::iterator, bool > res =
	tickets_map.insert(std::make_pair(type, newTicketHandler));
    ceph_assert(res.second);
    return res.first->second;
  }
  CephXAuthorizer *build_authorizer(uint32_t service_id) const;
  bool have_key(uint32_t service_id);
  bool need_key(uint32_t service_id) const;
  void set_have_need_key(uint32_t service_id, uint32_t& have, uint32_t& need);
  void validate_tickets(uint32_t mask, uint32_t& have, uint32_t& need);
  void invalidate_ticket(uint32_t service_id);
  void invalidate_all_tickets();

private:
  CephContext *cct;
};


/* A */
struct CephXServiceTicket {
  CryptoKey session_key;
  utime_t validity;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(session_key, bl);
    encode(validity, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(session_key, bl);
    decode(validity, bl);
  }
  void dump(ceph::Formatter *f) const {
    session_key.dump(f);
    validity.dump(f);
  }
  static std::list<CephXServiceTicket> generate_test_instances() {
    std::list<CephXServiceTicket> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().session_key.set_secret(
      CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
    ls.back().validity = utime_t(123, 456);
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicket)

/* B */
struct CephXServiceTicketInfo {
  AuthTicket ticket;
  CryptoKey session_key;

  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(ticket, bl);
    encode(session_key, bl);
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(ticket, bl);
    decode(session_key, bl);
  }
  void dump(ceph::Formatter *f) const {
    ticket.dump(f);
    session_key.dump(f);
  }
  static std::list<CephXServiceTicketInfo> generate_test_instances() {
    std::list<CephXServiceTicketInfo> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().ticket.global_id = 1234;
    ls.back().ticket.init_timestamps(utime_t(123, 456), utime_t(123, 456));
    ls.back().session_key.set_secret(
      CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicketInfo)

struct CephXAuthorizeChallenge : public AuthAuthorizerChallenge {
  uint64_t server_challenge = 0;
  // v2: another 64 random bits, so that the challenge has 128 (sent only
  // with cephx_require_version 3; older peers ignore it and cannot pass
  // 3 anyway)
  uint64_t server_challenge_ext = 0;
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = server_challenge_ext ? 2 : 1;
    encode(struct_v, bl);
    encode(server_challenge, bl);
    if (struct_v >= 2) {
      encode(server_challenge_ext, bl);
    }
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(server_challenge, bl);
    server_challenge_ext = 0;
    if (struct_v >= 2) {
      decode(server_challenge_ext, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
    f->dump_unsigned("server_challenge_ext", server_challenge_ext);
  }
  static std::list<CephXAuthorizeChallenge> generate_test_instances() {
    std::list<CephXAuthorizeChallenge> ls;
    ls.emplace_back();
    ls.back().server_challenge = 1234;
    ls.emplace_back();
    ls.back().server_challenge = 1234;
    ls.back().server_challenge_ext = 5678;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorizeChallenge)

struct CephXAuthorize {
  uint64_t nonce = 0;
  bool have_challenge = false;
  uint64_t server_challenge_plus_one = 0;
  // v3: the second half of a 128-bit challenge, echoed back
  uint64_t server_challenge_ext = 0;
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = server_challenge_ext ? 3 : 2;
    encode(struct_v, bl);
    encode(nonce, bl);
    encode(have_challenge, bl);
    encode(server_challenge_plus_one, bl);
    if (struct_v >= 3) {
      encode(server_challenge_ext, bl);
    }
  }
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(nonce, bl);
    if (struct_v >= 2) {
      decode(have_challenge, bl);
      decode(server_challenge_plus_one, bl);
    }
    server_challenge_ext = 0;
    if (struct_v >= 3) {
      decode(server_challenge_ext, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("nonce", nonce);
    f->dump_unsigned("have_challenge", have_challenge);
    f->dump_unsigned("server_challenge_plus_one", server_challenge_plus_one);
    f->dump_unsigned("server_challenge_ext", server_challenge_ext);
  }
  static std::list<CephXAuthorize> generate_test_instances() {
    std::list<CephXAuthorize> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().nonce = 1234;
    ls.back().have_challenge = true;
    ls.back().server_challenge_plus_one = 1234;
    ls.emplace_back();
    ls.back().nonce = 1234;
    ls.back().have_challenge = true;
    ls.back().server_challenge_plus_one = 1234;
    ls.back().server_challenge_ext = 5678;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorize)

/*
 * Decode an extract ticket
 */
bool cephx_decode_ticket(CephContext *cct, KeyStore *keys,
			 uint32_t service_id,
			 const CephXTicketBlob& ticket_blob,
			 CephXServiceTicketInfo& ticket_info);

/*
 * Verify authorizer and generate reply authorizer
 */
extern bool cephx_verify_authorizer(
  CephContext *cct,
  const KeyStore& keys,
  ceph::buffer::list::const_iterator& indata,
  size_t connection_secret_required_len,
  CephXServiceTicketInfo& ticket_info,
  std::unique_ptr<AuthAuthorizerChallenge> *challenge,
  std::string *connection_secret,
  ceph::buffer::list *reply_bl);






/*
 * encode+encrypt macros
 */
static constexpr uint64_t AUTH_ENC_MAGIC = 0xff009cad8826aa55ull;

template <typename T>
void decode_decrypt_enc_bl(CephContext *cct, T& t, const CryptoKey& key,
			   const ceph::buffer::list& bl_enc,
			   std::string &error)
{
  uint64_t magic;
  ceph::buffer::list bl;

  if (key.decrypt(cct, bl_enc, bl, &error) < 0) {
    error = "decryption failed";
    return;
  }

  auto iter2 = bl.cbegin();
  __u8 struct_v;
  using ceph::decode;
  decode(struct_v, iter2);
  decode(magic, iter2);
  if (magic != AUTH_ENC_MAGIC) {
    std::ostringstream oss;
    oss << "bad magic in decode_decrypt, " << magic << " != " << AUTH_ENC_MAGIC;
    error = oss.str();
    return;
  }

  decode(t, iter2);
}

template <typename T>
void decode_decrypt_enc_bl(CephContext *cct, T& t, const CryptoKey& key,
			   uint32_t usage, const ceph::buffer::list& bl_enc,
			   std::string &error)
{
  uint64_t magic;
  ceph::buffer::list bl;

  if (key.decrypt_ext(cct, usage, bl_enc, bl, &error) < 0) {
    error = "decryption failed";
    return;
  }

  auto iter2 = bl.cbegin();
  __u8 struct_v;
  using ceph::decode;
  decode(struct_v, iter2);
  decode(magic, iter2);
  if (magic != AUTH_ENC_MAGIC) {
    std::ostringstream oss;
    oss << "bad magic in decode_decrypt, " << magic << " != " << AUTH_ENC_MAGIC;
    error = oss.str();
    return;
  }

  decode(t, iter2);
}

template <typename T>
void encode_encrypt_enc_bl(CephContext *cct, const T& t, const CryptoKey& key,
			   ceph::buffer::list& out, std::string &error)
{
  ceph::buffer::list bl;
  __u8 struct_v = 1;
  using ceph::encode;
  encode(struct_v, bl);
  uint64_t magic = AUTH_ENC_MAGIC;
  encode(magic, bl);
  encode(t, bl);

  key.encrypt(cct, bl, out, &error);
}

template <typename T>
void encode_encrypt_enc_bl(CephContext *cct, const T& t, const CryptoKey& key,
			   uint32_t usage, ceph::buffer::list& out,
                           std::string &error)
{
  ceph::buffer::list bl;
  __u8 struct_v = 1;
  using ceph::encode;
  encode(struct_v, bl);
  uint64_t magic = AUTH_ENC_MAGIC;
  encode(magic, bl);
  encode(t, bl);

  key.encrypt_ext(cct, usage, bl, out, &error);
}

template <typename T>
int decode_decrypt(CephContext *cct, T& t, const CryptoKey& key,
		    ceph::buffer::list::const_iterator& iter, std::string &error)
{
  ceph::buffer::list bl_enc;
  using ceph::decode;
  try {
    decode(bl_enc, iter);
    decode_decrypt_enc_bl(cct, t, key, bl_enc, error);
  }
  catch (ceph::buffer::error &e) {
    error = "error decoding block for decryption";
  }
  if (!error.empty())
    return CEPHX_CRYPT_ERR;
  return 0;
}

template <typename T>
int decode_decrypt(CephContext *cct, T& t, const CryptoKey& key,
		    uint32_t usage, ceph::buffer::list::const_iterator& iter,
                    std::string &error)
{
  ceph::buffer::list bl_enc;
  using ceph::decode;
  try {
    decode(bl_enc, iter);
    decode_decrypt_enc_bl(cct, t, key, usage, bl_enc, error);
  }
  catch (ceph::buffer::error &e) {
    error = "error decoding block for decryption";
  }
  if (!error.empty())
    return CEPHX_CRYPT_ERR;
  return 0;
}

template <typename T>
int encode_encrypt(CephContext *cct, const T& t, const CryptoKey& key,
		    ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  encode_encrypt_enc_bl(cct, t, key, bl_enc, error);
  if (!error.empty()){
    return CEPHX_CRYPT_ERR;
  }
  encode(bl_enc, out);
  return 0;
}

template <typename T>
int encode_encrypt(CephContext *cct, const T& t, const CryptoKey& key,
		    uint32_t usage, ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  encode_encrypt_enc_bl(cct, t, key, usage, bl_enc, error);
  if (!error.empty()){
    return CEPHX_CRYPT_ERR;
  }
  encode(bl_enc, out);
  return 0;
}

template <typename T>
int encode_hash(CephContext *cct, const T& t, const CryptoKey& key,
                ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  /* simple encoding, we don't need to add any magic because this will not be decoded */
  ::encode(t, bl_enc);
  sha256_digest_t hash = key.hmac_sha256(cct, bl_enc);
  out.append((const char *)&hash, sizeof(hash));
  return 0;
}

#endif
