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


#ifndef CEPH_CRYPTO_ONWIRE_H
#define CEPH_CRYPTO_ONWIRE_H

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "include/buffer.h"
#include "include/common_fwd.h"

struct evp_pkey_st;  // EVP_PKEY, from <openssl/evp.h>

struct AuthConnectionMeta;

namespace ceph::math {

// TODO
template <typename T>
class always_aligned_t {
  T val;

  template <class... Args>
  always_aligned_t(Args&&... args)
    : val(std::forward<Args>(args)...) {
  }
};

} // namespace ceph::math

namespace ceph::crypto::onwire {

struct MsgAuthError : public std::runtime_error {
  MsgAuthError()
    : runtime_error("message signature mismatch") {
  }
};

struct TxHandlerError : public std::runtime_error {
  TxHandlerError(const char* what)
    : std::runtime_error(std::string("tx handler error: ") + what) {}
};

struct TxHandler {
  virtual ~TxHandler() = default;

  // Instance of TxHandler must be reset before doing any encrypt-update
  // step. This applies also to situation when encrypt-final was already
  // called and another round of update-...-update-final will take place.
  //
  // The input parameter informs implementation how the -update sequence
  // is fragmented and allows to make concious decision about allocation
  // or reusage of provided memory. One implementation could do in-place
  // encryption while other might prefer one huge output buffer.
  //
  // It's undefined what will happen if client doesn't follow the order.
  //
  // TODO: switch to always_aligned_t
  virtual void reset_tx_handler(const uint32_t* first,
                                const uint32_t* last) = 0;

  void reset_tx_handler(std::initializer_list<uint32_t> update_size_sequence) {
    if (update_size_sequence.size() > 0) {
      const uint32_t* first = &*update_size_sequence.begin();
      reset_tx_handler(first, first + update_size_sequence.size());
    } else {
      reset_tx_handler(nullptr, nullptr);
    }
  }

  // Perform encryption. Client gives full ownership right to provided
  // bufferlist. The method MUST NOT be called after _final() if there
  // was no call to _reset().
  virtual void authenticated_encrypt_update(
    const ceph::bufferlist& plaintext) = 0;

  // Generates authentication signature and returns bufferlist crafted
  // basing on plaintext from preceding call to _update().
  virtual ceph::bufferlist authenticated_encrypt_final() = 0;

  virtual std::string_view cipher_name() const = 0;

  // Key update (CEPH_MSGR2_FEATURE_KEY_UPDATE): replaces the key with the
  // next one of this direction, see derive_next_key(), and wipes the old
  // one.  Call it right after the KEY_UPDATE frame carrying the salt was
  // encrypted.  The nonce counter goes on.
  virtual void update_key(std::string_view salt) = 0;

  // the number of key updates so far
  virtual std::uint64_t get_key_period() const = 0;
};

class RxHandler {
public:
  virtual ~RxHandler() = default;

  // Transmitter can append extra bytes of ciphertext at the -final step.
  // This method return how much was added, and thus let client translate
  // plaintext size into ciphertext size to grab from wire.
  virtual std::uint32_t get_extra_size_at_final() = 0;

  // Instance of RxHandler must be reset before doing any decrypt-update
  // step. This applies also to situation when decrypt-final was already
  // called and another round of update-...-update-final will take place.
  virtual void reset_rx_handler() = 0;

  // Perform decryption ciphertext must be ALWAYS aligned to 16 bytes.
  virtual void authenticated_decrypt_update(ceph::bufferlist& bl) = 0;

  // Perform decryption of last cipertext's portion and verify signature
  // for overall decryption sequence.
  // Throws on integrity/authenticity checks
  virtual void authenticated_decrypt_update_final(ceph::bufferlist& bl) = 0;

  virtual std::string_view cipher_name() const = 0;

  // Key update: as TxHandler::update_key(), called right after the
  // KEY_UPDATE frame was decrypted.
  virtual void update_key(std::string_view salt) = 0;

  virtual std::uint64_t get_key_period() const = 0;
};

// Key update of TR-02102-1 (section 3.3), K(t+1) = KDF(s, Label, Context,
// L, K(t)), with HKDF as the KDF:
//
//   K(t+1) = HKDF-H(salt = s, ikm = K(t),
//                   info = "ceph msgr2 key update" || d || t, L)
//
// where s is the random salt of the KEY_UPDATE frame
// (KEY_UPDATE_SALT_LEN bytes), d the direction (0 from client to server,
// 1 from server to client) so that the two directions get distinct keys,
// t the new period as a little-endian u64, L the key length, and H
// SHA-384 for AES-256-GCM and SHA-256 for AES-128-GCM.  key holds K(t)
// on entry and K(t+1) on return; nothing else is left behind.
static constexpr std::size_t KEY_UPDATE_SALT_LEN = 32;
void derive_next_key(unsigned char* key, std::size_t key_len,
                     bool server_to_client, std::uint64_t period,
                     std::string_view salt);

// The first key of each direction in secure-aes256 mode (period 0):
//
//   K(0) = HKDF-H(salt = 0^32, ikm = K, info = "ceph msgr2 key update"
//                 || d || 0, L)
//
// i.e. derive_next_key() with t = 0 and an all-zero salt, where K is the
// key in the connection secret.  Updates start at t = 1, so K(0) is never
// derived again.  The two directions then never share a key, and the
// nonce of each key is unique by construction (a 64-bit counter that the
// sender refuses to wrap), not just with high probability: the fixed
// fields of the two nonces are random and could be equal.  secure mode
// keeps one key for both directions for compatibility.
void derive_first_key(unsigned char* key, std::size_t key_len,
                      bool server_to_client);

// Ephemeral key exchange for forward secrecy.
//
// The client sends one key share for each group it accepts in
// AUTH_REQUEST, and the server answers with a key share of the group it
// picks in AUTH_DONE.  A key share is a little-endian u16 group id
// followed by the key material of that group:
//
//   GROUP_X25519              client: X25519 public key (32 bytes)
//                             server: X25519 public key (32 bytes)
//   GROUP_XWING               client: X-Wing public key (1216 bytes)
//                             server: X-Wing ciphertext (1120 bytes)
//   GROUP_SECP256R1MLKEM768   client: P-256 point || ML-KEM-768 key
//                                     (1249 bytes)
//                             server: P-256 point || ML-KEM-768
//                                     ciphertext (1153 bytes)
//   GROUP_MLKEM1024           client: ML-KEM-1024 key (1568 bytes)
//                             server: ML-KEM-1024 ciphertext (1568 bytes)
//   GROUP_SECP384R1MLKEM1024  client: P-384 point || ML-KEM-1024 key
//                                     (1665 bytes)
//                             server: P-384 point || ML-KEM-1024
//                                     ciphertext (1665 bytes)
//
// X-Wing (draft-connolly-cfrg-xwing-kem) is the X25519 + ML-KEM-768
// hybrid KEM.  SecP256r1MLKEM768 and SecP384r1MLKEM1024 are the hybrids
// of draft-ietf-tls-ecdhe-mlkem (the TLS groups of the same names, built
// only from FIPS-approved algorithms).  ML-KEM-1024 alone is the key
// establishment algorithm of CNSA 2.0.  All but X25519 also hold against
// a quantum computer.  The shared secret Z of the group (32 bytes; the
// ECDH secret k1 followed by the ML-KEM secret k2, 64 or 80 bytes, for
// the SecP*MLKEM* hybrids) is combined with the connection secret that
// the auth method delivered by CatKDF of ETSI TS 103 744 (clause 8.2.3,
// HKDF instantiation, no label):
//
//   psk     = the first L bytes of the connection secret
//   context = H(len(info) || info || len(A) || A || len(B) || B)
//   secret  = HKDF-H(salt = 0^L, ikm = psk || Z, info = context,
//                    length of the connection secret)
//
// where info is "ceph msgr2 key share" followed by the group id
// (u16 little-endian), A is the client's and B the server's key
// material (without the group id), len() a 32-bit big-endian length,
// and H with output length L is the hash of the ETSI parameter set for
// SecP256r1MLKEM768 (SHA-256) and SecP384r1MLKEM1024 (SHA-384), and for
// the other groups SHA-384 in secure-aes256 mode and SHA-256 in secure
// mode.  The ephemeral private keys and Z are wiped when the key
// exchange is destroyed, so a later compromise of the auth keys does not
// reveal the stream key.  The shares sit in the pre-auth frames that
// AUTH_SIGNATURE covers, so a peer that replaces them fails the
// signature check.
class KeyExchange {
public:
  static constexpr std::uint16_t GROUP_NONE = 0;
  static constexpr std::uint16_t GROUP_X25519 = 1;
  static constexpr std::uint16_t GROUP_XWING = 2;
  static constexpr std::uint16_t GROUP_SECP256R1MLKEM768 = 3;
  static constexpr std::uint16_t GROUP_MLKEM1024 = 4;
  static constexpr std::uint16_t GROUP_SECP384R1MLKEM1024 = 5;
  static constexpr std::size_t X25519_KEY_LEN = 32;
  static constexpr std::size_t XWING_SEED_LEN = 32;
  static constexpr std::size_t XWING_ESEED_LEN = 64;
  static constexpr std::size_t XWING_PUBLIC_KEY_LEN = 1216;
  static constexpr std::size_t XWING_CIPHERTEXT_LEN = 1120;
  static constexpr std::size_t P256MLKEM_PUBLIC_KEY_LEN = 1249;
  static constexpr std::size_t P256MLKEM_CIPHERTEXT_LEN = 1153;
  static constexpr std::size_t MLKEM1024_PUBLIC_KEY_LEN = 1568;
  static constexpr std::size_t MLKEM1024_CIPHERTEXT_LEN = 1568;
  static constexpr std::size_t P384MLKEM_PUBLIC_KEY_LEN = 1665;
  static constexpr std::size_t P384MLKEM_CIPHERTEXT_LEN = 1665;
  static constexpr std::size_t SHARED_SECRET_LEN = 32;
  static constexpr std::size_t MAX_SHARED_SECRET_LEN = 80;

  static const char* group_name(std::uint16_t group);
  // the group of a name as used in ms_pfs_groups ("x25519", "xwing",
  // "secp256r1mlkem768", "mlkem1024", "secp384r1mlkem1024"), GROUP_NONE
  // if unknown
  static std::uint16_t group_from_name(std::string_view name);
  // the group id at the start of a key share, GROUP_NONE if too short
  static std::uint16_t get_key_share_group(const ceph::bufferlist& key_share);
  // Whether OpenSSL offers the group here: all groups but X25519 need
  // ML-KEM (OpenSSL >= 3.5), and a FIPS provider does not offer X25519
  // (nor X-Wing, which uses it).  Checked once per group by a full key
  // exchange.
  static bool is_group_supported(std::uint16_t group);

  // Client side: a fresh key pair of the given group.  The X-Wing key
  // pair is derived from xwing_seed if given (for tests), from a random
  // seed otherwise.  Throws if the group is not supported.
  static std::unique_ptr<KeyExchange> start(
    std::uint16_t group, const unsigned char* xwing_seed = nullptr);

  // Server side: answers one of the client's key shares.  Returns
  // nullptr if the key share is malformed or of an unsupported group,
  // or if OpenSSL fails; never throws.
  // The X-Wing encapsulation uses xwing_eseed if given (for tests).
  static std::unique_ptr<KeyExchange> answer(
    const ceph::bufferlist& client_key_share,
    const unsigned char* xwing_eseed = nullptr);

  ~KeyExchange();
  KeyExchange(const KeyExchange&) = delete;
  KeyExchange& operator=(const KeyExchange&) = delete;

  std::uint16_t get_group() const {
    return group;
  }

  // our key share, to be sent to the peer
  const ceph::bufferlist& get_key_share() const {
    return key_share;
  }

  // Client side: computes the shared secret from the server's key
  // share.  Returns false if it is malformed or of another group.
  bool set_server_key_share(const ceph::bufferlist& server_key_share);

  // Replaces *connection_secret with the secret derived from it and the
  // shared secret with CatKDF (see above); aes256 is set in the
  // secure-aes256 mode.  Needs the shared secret: on the client after
  // set_server_key_share(), on the server after answer().  The
  // connection secret must be at least as long as the hash output.
  void derive(std::string* connection_secret, bool aes256);

  // whether derive() uses SHA-384 (else SHA-256) for this group and mode
  static bool uses_sha384(std::uint16_t group, bool aes256);

  // CatKDF of ETSI TS 103 744 (clause 8.2.3) instantiated with HKDF-H
  // (clause 7.4.2: salt = label, info = context) and the
  // concatenate-and-hash context function f (clause 7.2.3); H is SHA-384
  // if sha384 is set, SHA-256 otherwise.  secrets is k1 || k2.  Writes
  // out_len bytes of key material to out.  Exposed for the ETSI test
  // vectors.
  static void catkdf(bool sha384, std::string_view psk,
                     std::string_view secrets, std::string_view ma,
                     std::string_view mb, std::string_view info,
                     std::string_view label, unsigned char* out,
                     std::size_t out_len);

  // for tests
  const unsigned char* get_shared_secret() const {
    return have_z ? z : nullptr;
  }
  std::size_t get_shared_secret_len() const {
    return have_z ? z_len : 0;
  }

private:
  struct evp_pkey_deleter {
    void operator()(::evp_pkey_st* p) const;
  };
  using pkey_ptr = std::unique_ptr<::evp_pkey_st, evp_pkey_deleter>;

  KeyExchange(std::uint16_t group, bool is_client);
  static bool self_test(std::uint16_t group);
  bool do_set_server_key_share(const ceph::bufferlist& server_key_share);
  void start_x25519();
  void start_xwing(const unsigned char* seed);
  bool answer_x25519(const unsigned char* client_pub, std::size_t len);
  bool answer_xwing(const unsigned char* client_pub, std::size_t len,
                    const unsigned char* eseed);
  // the groups that OpenSSL implements as one KEM: SecP256r1MLKEM768,
  // ML-KEM-1024 and SecP384r1MLKEM1024
  void start_kem();
  bool answer_kem(const unsigned char* client_pub, std::size_t len);
  bool decaps_kem(const unsigned char* ct, std::size_t len);
  void set_key_share(const unsigned char* key, std::size_t len);

  const std::uint16_t group;
  const bool is_client;
  pkey_ptr x25519_key;  // our X25519 key
  pkey_ptr mlkem_key;   // client: our ML-KEM-768 key (X-Wing), or our
                        // key of the other ML-KEM groups
  std::string client_key;  // key material of A and B, see above
  std::string server_key;
  ceph::bufferlist key_share;
  unsigned char z[MAX_SHARED_SECRET_LEN];
  std::size_t z_len = SHARED_SECRET_LEN;
  bool have_z = false;
};

struct rxtx_t {
  //rxtx_t(rxtx_t&& r) : rx(std::move(rx)), tx(std::move(tx)) {}
  // Each peer can use different handlers.
  // Hmm, isn't that too much flexbility?
  std::unique_ptr<RxHandler> rx;
  std::unique_ptr<TxHandler> tx;

  static rxtx_t create_handler_pair(
    CephContext* ctx,
    const class AuthConnectionMeta& auth_meta,
    bool new_nonce_format,
    bool crossed);
};

} // namespace ceph::crypto::onwire

#endif // CEPH_CRYPTO_ONWIRE_H
