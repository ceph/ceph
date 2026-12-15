// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// Keys and packet tags of the authenticated TSO wire protocol (version 2).
//
// Shared by the monitor (which derives client keys), ceph-tso and the client
// library (which tag and check packets). Header-only and built on OpenSSL's
// SHA-256 alone: librados-tso links librados and libcrypto, not ceph-common.
//
//   K_d  domain key, 32 random bytes kept in the TSO map
//   K_c  = HMAC-SHA256(K_d, "ceph-tso client key v1" || 0x00 || le64(client id))
//   tag  = first 16 bytes of HMAC-SHA256(K_c, context || packet bytes)
//
// An HmacKey holds the SHA-256 states after the inner and the outer key block,
// so a tag over a packet of up to 55 bytes costs two compression calls, and no
// allocation: the states are plain structs that are copied, never shared.

#ifndef CEPH_TSO_AUTH_H
#define CEPH_TSO_AUTH_H

#include <openssl/crypto.h>
#include <openssl/sha.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>

// SHA256_Init/Update/Final are deprecated in OpenSSL 3 in favour of EVP, whose
// contexts are heap objects: copying a precomputed SHA256_CTX is what keeps
// the per-packet path free of allocations (common/ceph_crypto.h does the same).
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

namespace rados::tso::detail {

constexpr size_t kTsoKeyLen = 32;
constexpr size_t kTsoTagLen = 16;
constexpr char kTsoClientKeyLabel[] = "ceph-tso client key v1";

// Precomputed HMAC-SHA256 key (RFC 2104). Keys of any length are accepted:
// a key longer than the 64-byte block is first replaced by its SHA-256 hash,
// as RFC 2104 section 2 requires (keys here are always 32 bytes).
struct HmacKey {
  SHA256_CTX inner;
  SHA256_CTX outer;
};

inline void hmac_key_init(HmacKey& k, const uint8_t* key, size_t len) {
  uint8_t ipad[64];
  uint8_t opad[64];
  uint8_t hashed[SHA256_DIGEST_LENGTH];
  if (len > sizeof(ipad)) {
    SHA256(key, len, hashed);
    key = hashed;
    len = sizeof(hashed);
  }
  std::memset(ipad, 0x36, sizeof(ipad));
  std::memset(opad, 0x5c, sizeof(opad));
  for (size_t i = 0; i < len; ++i) {
    ipad[i] ^= key[i];
    opad[i] ^= key[i];
  }
  SHA256_Init(&k.inner);
  SHA256_Update(&k.inner, ipad, sizeof(ipad));
  SHA256_Init(&k.outer);
  SHA256_Update(&k.outer, opad, sizeof(opad));
  OPENSSL_cleanse(ipad, sizeof(ipad));
  OPENSSL_cleanse(opad, sizeof(opad));
  OPENSSL_cleanse(hashed, sizeof(hashed));
}

inline void hmac_key_clear(HmacKey& k) {
  OPENSSL_cleanse(&k, sizeof(k));
}

// HMAC over the concatenation of up to three pieces (any may be empty).
inline void hmac_sha256(const HmacKey& k,
                        const void* a, size_t alen,
                        const void* b, size_t blen,
                        const void* c, size_t clen,
                        uint8_t out[32]) {
  SHA256_CTX ctx = k.inner;
  if (alen) SHA256_Update(&ctx, a, alen);
  if (blen) SHA256_Update(&ctx, b, blen);
  if (clen) SHA256_Update(&ctx, c, clen);
  uint8_t inner[32];
  SHA256_Final(inner, &ctx);
  ctx = k.outer;
  SHA256_Update(&ctx, inner, sizeof(inner));
  SHA256_Final(out, &ctx);
  OPENSSL_cleanse(&ctx, sizeof(ctx));
}

// K_c for `client_id` from the domain key K_d (as raw bytes or precomputed).
inline void derive_client_key(const HmacKey& kd, uint64_t client_id, uint8_t out[kTsoKeyLen]) {
  uint8_t msg[sizeof(kTsoClientKeyLabel) + 8];  // label, its NUL (the 0x00), le64 id
  std::memcpy(msg, kTsoClientKeyLabel, sizeof(kTsoClientKeyLabel));
  for (int i = 0; i < 8; ++i) {
    msg[sizeof(kTsoClientKeyLabel) + i] = static_cast<uint8_t>(client_id >> (8 * i));
  }
  hmac_sha256(kd, msg, sizeof(msg), nullptr, 0, nullptr, 0, out);
}

inline void derive_client_key(const uint8_t* kd, size_t kd_len, uint64_t client_id,
                              uint8_t out[kTsoKeyLen]) {
  HmacKey k;
  hmac_key_init(k, kd, kd_len);
  derive_client_key(k, client_id, out);
  hmac_key_clear(k);
}

inline bool tag_equal(const uint8_t* a, const uint8_t* b) {
  return CRYPTO_memcmp(a, b, kTsoTagLen) == 0;
}

inline std::string to_hex(const uint8_t* p, size_t len) {
  static const char digits[] = "0123456789abcdef";
  std::string s(len * 2, '0');
  for (size_t i = 0; i < len; ++i) {
    s[2 * i] = digits[p[i] >> 4];
    s[2 * i + 1] = digits[p[i] & 0xF];
  }
  return s;
}

// Exactly `len` bytes from 2 * len hex digits.
inline bool from_hex(const std::string& s, uint8_t* out, size_t len) {
  if (s.size() != 2 * len) return false;
  auto nib = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
  };
  for (size_t i = 0; i < len; ++i) {
    const int hi = nib(s[2 * i]);
    const int lo = nib(s[2 * i + 1]);
    if (hi < 0 || lo < 0) return false;
    out[i] = static_cast<uint8_t>((hi << 4) | lo);
  }
  return true;
}

} // namespace rados::tso::detail

#pragma GCC diagnostic pop

#endif // CEPH_TSO_AUTH_H
