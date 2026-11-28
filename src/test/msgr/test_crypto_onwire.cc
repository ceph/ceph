// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "auth/Auth.h"
#include "common/ceph_argparse.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "include/buffer.h"
#include "include/msgr.h"
#include "msg/async/crypto_onwire.h"

#include <gtest/gtest.h>
#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/params.h>

#include <random>
#include <string>
#include <vector>

using ceph::crypto::onwire::KeyExchange;
using ceph::crypto::onwire::MsgAuthError;
using ceph::crypto::onwire::rxtx_t;

namespace {

AuthConnectionMeta make_auth_meta(int con_mode, const std::string& secret)
{
  AuthConnectionMeta auth_meta;
  auth_meta.con_mode = con_mode;
  auth_meta.connection_secret = secret;
  return auth_meta;
}

std::string random_secret()
{
  AuthConnectionMeta m;
  m.con_mode = CEPH_CON_MODE_SECURE;
  std::string secret(m.get_connection_secret_length(), '\0');
  g_ceph_context->random()->get_bytes(secret.data(), secret.size());
  return secret;
}

ceph::bufferlist encrypt(rxtx_t& h, const std::string& plaintext)
{
  ceph::bufferlist in;
  in.append(plaintext);
  h.tx->reset_tx_handler({static_cast<uint32_t>(plaintext.size())});
  h.tx->authenticated_encrypt_update(in);
  return h.tx->authenticated_encrypt_final();
}

ceph::bufferlist decrypt(rxtx_t& h, ceph::bufferlist ciphertext)
{
  h.rx->reset_rx_handler();
  h.rx->authenticated_decrypt_update_final(ciphertext);
  return ciphertext;
}

} // anonymous namespace

TEST(CryptoOnwire, CipherPerMode)
{
  const auto secret = random_secret();

  auto crc = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_CRC, ""), true, false);
  EXPECT_FALSE(crc.rx);
  EXPECT_FALSE(crc.tx);

  auto aes128 = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE, secret), true, false);
  ASSERT_TRUE(aes128.rx && aes128.tx);
  EXPECT_EQ("AES-128-GCM", aes128.tx->cipher_name());
  EXPECT_EQ("AES-128-GCM", aes128.rx->cipher_name());

  auto aes256 = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE_AES256, secret),
    true, false);
  ASSERT_TRUE(aes256.rx && aes256.tx);
  EXPECT_EQ("AES-256-GCM", aes256.tx->cipher_name());
  EXPECT_EQ("AES-256-GCM", aes256.rx->cipher_name());
  // same tag size, so the frame layout does not change
  EXPECT_EQ(aes128.rx->get_extra_size_at_final(),
            aes256.rx->get_extra_size_at_final());
}

TEST(CryptoOnwire, RoundTripAndModeSeparation)
{
  const auto secret = random_secret();
  const std::string plaintext(4096 + 16, 'x');

  for (int mode : {CEPH_CON_MODE_SECURE, CEPH_CON_MODE_SECURE_AES256}) {
    auto tx = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, false);
    auto rx = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, true);
    auto ct = encrypt(tx, plaintext);
    EXPECT_EQ(plaintext.size() + 16, ct.length());
    EXPECT_EQ(plaintext, decrypt(rx, ct).to_str());
  }

  // AES-128-GCM uses the first 16 bytes of the secret as its key and
  // AES-256-GCM the first 32; neither can decrypt what the other sent,
  // and the nonces come from different offsets
  auto tx128 = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE, secret), true, false);
  auto rx256 = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE_AES256, secret),
    true, true);
  auto ct = encrypt(tx128, plaintext);
  EXPECT_THROW(decrypt(rx256, ct), MsgAuthError);
}

TEST(CryptoOnwire, AES256UsesWholeKey)
{
  // flipping a byte in the second half of the AES-256 key must change the
  // ciphertext (it would not if only 16 bytes were used)
  auto secret = random_secret();
  const std::string plaintext(64, 'y');
  auto a = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE_AES256, secret),
    true, false);
  secret[31] ^= 0x1;
  auto b = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE_AES256, secret),
    true, false);
  EXPECT_NE(encrypt(a, plaintext).to_str(), encrypt(b, plaintext).to_str());
}

// one exchange: the client starts, the server answers, the client takes
// the answer; returns the secrets both sides derive from orig
struct exchange_result {
  std::string client_secret;
  std::string server_secret;
};

exchange_result run_exchange(std::uint16_t group, const std::string& orig,
                             bool sha384 = false)
{
  auto client = KeyExchange::start(group);
  auto server = KeyExchange::answer(client->get_key_share());
  EXPECT_TRUE(server);
  EXPECT_TRUE(client->set_server_key_share(server->get_key_share()));
  exchange_result r{orig, orig};
  client->derive(&r.client_secret, sha384);
  server->derive(&r.server_secret, sha384);
  return r;
}

std::vector<std::uint16_t> supported_groups()
{
  std::vector<std::uint16_t> groups{KeyExchange::GROUP_X25519};
  for (auto g : {KeyExchange::GROUP_XWING,
                 KeyExchange::GROUP_SECP256R1MLKEM768,
                 KeyExchange::GROUP_MLKEM1024,
                 KeyExchange::GROUP_SECP384R1MLKEM1024}) {
    if (KeyExchange::is_group_supported(g)) {
      groups.push_back(g);
    }
  }
  return groups;
}

// the length of the client's and the server's key material of a group
std::size_t client_key_len(std::uint16_t group)
{
  switch (group) {
  case KeyExchange::GROUP_X25519:
    return KeyExchange::X25519_KEY_LEN;
  case KeyExchange::GROUP_XWING:
    return KeyExchange::XWING_PUBLIC_KEY_LEN;
  case KeyExchange::GROUP_SECP256R1MLKEM768:
    return KeyExchange::P256MLKEM_PUBLIC_KEY_LEN;
  case KeyExchange::GROUP_MLKEM1024:
    return KeyExchange::MLKEM1024_PUBLIC_KEY_LEN;
  case KeyExchange::GROUP_SECP384R1MLKEM1024:
    return KeyExchange::P384MLKEM_PUBLIC_KEY_LEN;
  }
  return 0;
}

std::size_t server_key_len(std::uint16_t group)
{
  switch (group) {
  case KeyExchange::GROUP_X25519:
    return KeyExchange::X25519_KEY_LEN;
  case KeyExchange::GROUP_XWING:
    return KeyExchange::XWING_CIPHERTEXT_LEN;
  case KeyExchange::GROUP_SECP256R1MLKEM768:
    return KeyExchange::P256MLKEM_CIPHERTEXT_LEN;
  case KeyExchange::GROUP_MLKEM1024:
    return KeyExchange::MLKEM1024_CIPHERTEXT_LEN;
  case KeyExchange::GROUP_SECP384R1MLKEM1024:
    return KeyExchange::P384MLKEM_CIPHERTEXT_LEN;
  }
  return 0;
}

std::uint16_t share_group(const ceph::bufferlist& share)
{
  return uint16_t(uint8_t(share[0]) | (uint8_t(share[1]) << 8));
}

TEST(KeyExchange, KeyShareFormat)
{
  auto k = KeyExchange::start(KeyExchange::GROUP_X25519);
  const auto& share = k->get_key_share();
  ASSERT_EQ(2u + KeyExchange::X25519_KEY_LEN, share.length());
  // little-endian u16 group id
  EXPECT_EQ(KeyExchange::GROUP_X25519, share_group(share));

  auto k2 = KeyExchange::start(KeyExchange::GROUP_X25519);
  EXPECT_NE(share.to_str(), k2->get_key_share().to_str());

  for (auto group : supported_groups()) {
    SCOPED_TRACE(KeyExchange::group_name(group));
    auto x = KeyExchange::start(group);
    ASSERT_EQ(2u + client_key_len(group), x->get_key_share().length());
    EXPECT_EQ(group, share_group(x->get_key_share()));
    EXPECT_EQ(group, KeyExchange::get_key_share_group(x->get_key_share()));
    auto xs = KeyExchange::answer(x->get_key_share());
    ASSERT_TRUE(xs);
    ASSERT_EQ(2u + server_key_len(group), xs->get_key_share().length());
    EXPECT_EQ(group, share_group(xs->get_key_share()));
  }
  EXPECT_EQ(KeyExchange::GROUP_NONE,
            KeyExchange::get_key_share_group(ceph::bufferlist()));
}

TEST(KeyExchange, GroupNames)
{
  EXPECT_EQ(KeyExchange::GROUP_X25519, KeyExchange::group_from_name("x25519"));
  EXPECT_EQ(KeyExchange::GROUP_XWING, KeyExchange::group_from_name("xwing"));
  EXPECT_EQ(KeyExchange::GROUP_SECP256R1MLKEM768,
            KeyExchange::group_from_name("secp256r1mlkem768"));
  EXPECT_EQ(KeyExchange::GROUP_MLKEM1024,
            KeyExchange::group_from_name("mlkem1024"));
  EXPECT_EQ(KeyExchange::GROUP_SECP384R1MLKEM1024,
            KeyExchange::group_from_name("secp384r1mlkem1024"));
  EXPECT_EQ(KeyExchange::GROUP_NONE, KeyExchange::group_from_name("X25519"));
  EXPECT_EQ(KeyExchange::GROUP_NONE, KeyExchange::group_from_name(""));
  EXPECT_STREQ("SecP256r1MLKEM768",
               KeyExchange::group_name(KeyExchange::GROUP_SECP256R1MLKEM768));
  EXPECT_FALSE(KeyExchange::is_group_supported(KeyExchange::GROUP_NONE));
  EXPECT_STREQ("ML-KEM-1024",
               KeyExchange::group_name(KeyExchange::GROUP_MLKEM1024));
  EXPECT_STREQ("SecP384r1MLKEM1024",
               KeyExchange::group_name(KeyExchange::GROUP_SECP384R1MLKEM1024));
  EXPECT_FALSE(KeyExchange::is_group_supported(6));
}

TEST(KeyExchange, BothSidesDeriveTheSameSecret)
{
  for (auto group : supported_groups()) {
    SCOPED_TRACE(KeyExchange::group_name(group));
    for (int i = 0; i < 16; i++) {
      const auto orig = random_secret();
      auto r = run_exchange(group, orig, i & 1);
      EXPECT_EQ(r.client_secret, r.server_secret);
      EXPECT_EQ(orig.size(), r.client_secret.size());
      EXPECT_NE(orig, r.client_secret);

      // the result works as a connection secret on both ends
      auto tx = rxtx_t::create_handler_pair(
        g_ceph_context,
        make_auth_meta(CEPH_CON_MODE_SECURE_AES256, r.client_secret),
        true, false);
      auto rx = rxtx_t::create_handler_pair(
        g_ceph_context,
        make_auth_meta(CEPH_CON_MODE_SECURE_AES256, r.server_secret),
        true, true);
      EXPECT_EQ("hello", decrypt(rx, encrypt(tx, "hello")).to_str());
    }
  }
}

TEST(KeyExchange, DependsOnEveryInput)
{
  for (auto group : supported_groups()) {
    SCOPED_TRACE(KeyExchange::group_name(group));
    const auto orig = random_secret();

    // fresh ephemeral keys each time
    EXPECT_NE(run_exchange(group, orig).client_secret,
              run_exchange(group, orig).client_secret);

    // the auth connection secret
    auto client = KeyExchange::start(group);
    auto server = KeyExchange::answer(client->get_key_share());
    ASSERT_TRUE(server);
    ASSERT_TRUE(client->set_server_key_share(server->get_key_share()));
    std::string c = orig, s = orig;
    s[0] ^= 1;
    client->derive(&c, false);
    server->derive(&s, false);
    EXPECT_NE(c, s);
  }

  // the group: same connection secret, different groups
  const auto orig = random_secret();
  const auto groups = supported_groups();
  for (std::size_t i = 1; i < groups.size(); i++) {
    EXPECT_NE(run_exchange(groups[0], orig).client_secret,
              run_exchange(groups[i], orig).client_secret);
  }
}

TEST(KeyExchange, RejectsBadShares)
{
  for (auto group : supported_groups()) {
    SCOPED_TRACE(KeyExchange::group_name(group));
    auto client = KeyExchange::start(group);
    const ceph::bufferlist good = client->get_key_share();

    // the server side
    EXPECT_FALSE(KeyExchange::answer(ceph::bufferlist()));
    ceph::bufferlist truncated;
    truncated.substr_of(good, 0, good.length() - 1);
    EXPECT_FALSE(KeyExchange::answer(truncated));
    ceph::bufferlist longer = good;
    longer.append('z');
    EXPECT_FALSE(KeyExchange::answer(longer));
    std::string bad_group = good.to_str();
    bad_group[0] = 7;
    ceph::bufferlist bl;
    bl.append(bad_group);
    EXPECT_FALSE(KeyExchange::answer(bl));

    // the client side
    auto server = KeyExchange::answer(good);
    ASSERT_TRUE(server);
    const ceph::bufferlist answer = server->get_key_share();
    {
      auto c = KeyExchange::start(group);
      EXPECT_FALSE(c->set_server_key_share(ceph::bufferlist()));
      ceph::bufferlist t;
      t.substr_of(answer, 0, answer.length() - 1);
      EXPECT_FALSE(c->set_server_key_share(t));
      // a share of the other group
      const auto other = group == KeyExchange::GROUP_X25519 ?
        KeyExchange::GROUP_XWING : KeyExchange::GROUP_X25519;
      std::string g = answer.to_str();
      g[0] = static_cast<char>(other);
      ceph::bufferlist gbl;
      gbl.append(g);
      EXPECT_FALSE(c->set_server_key_share(gbl));
    }
  }

  // X25519 low-order points give an all-zero shared secret
  for (uint8_t first : {0, 1}) {
    std::string low(2 + KeyExchange::X25519_KEY_LEN, '\0');
    low[0] = KeyExchange::GROUP_X25519;
    low[2] = first;
    ceph::bufferlist lbl;
    lbl.append(low);
    EXPECT_FALSE(KeyExchange::answer(lbl));
    auto c = KeyExchange::start(KeyExchange::GROUP_X25519);
    EXPECT_FALSE(c->set_server_key_share(lbl));
  }
}

// Random key shares of every length around the valid ones, sent in one
// piece or fragmented, must never crash and must only be accepted when
// they have the right group and length.
TEST(KeyExchange, RandomSharesFuzz)
{
  std::mt19937 rng(20261127);
  auto random_share = [&](std::uint16_t group, std::size_t len, bool split) {
    std::string s(2 + len, '\0');
    s[0] = static_cast<char>(group & 0xff);
    s[1] = static_cast<char>(group >> 8);
    for (std::size_t i = 2; i < s.size(); i++) {
      s[i] = static_cast<char>(rng());
    }
    ceph::bufferlist bl;
    if (split && s.size() > 3) {
      // several buffers, so c_str() has to rebuild
      std::size_t a = 1 + rng() % (s.size() - 2);
      bl.append(s.substr(0, a));
      bl.append(s.substr(a));
    } else {
      bl.append(s);
    }
    return bl;
  };
  const std::vector<std::size_t> lens = {
    0, 1, 31, 32, 33, 64, 1088, 1119, 1120, 1121, 1152, 1153, 1154, 1184,
    1215, 1216, 1217, 1248, 1249, 1250, 1567, 1568, 1569, 1664, 1665,
    1666, 2048};
  int accepted = 0;
  for (int iter = 0; iter < 200; iter++) {
    for (std::uint16_t group : {0, 1, 2, 3, 4, 5, 6, 0x100, 0xffff}) {
      for (auto len : lens) {
        auto bl = random_share(group, len, iter & 1);
        auto server = KeyExchange::answer(bl);
        const bool valid = KeyExchange::is_group_supported(group) &&
          len == client_key_len(group);
        if (!valid) {
          EXPECT_FALSE(server) << "group " << group << " len " << len;
        } else if (server) {
          accepted++;
          EXPECT_EQ(server->get_group(), group);
          std::string secret(64, 's');
          server->derive(&secret, false);
          EXPECT_EQ(secret.size(), 64u);
        }
        // the client side, for each group we can start
        for (auto cg : supported_groups()) {
          auto c = KeyExchange::start(cg);
          const bool cvalid = group == cg && len == server_key_len(cg);
          const bool ok = c->set_server_key_share(bl);
          if (!cvalid) {
            EXPECT_FALSE(ok) << "client group " << cg << " share group "
                             << group << " len " << len;
          }
          // a second answer is always refused
          EXPECT_FALSE(c->set_server_key_share(bl) && ok);
        }
      }
    }
  }
  // random X25519 points are almost always fine; random ML-KEM keys fail
  // the modulus check most of the time and random P-256 points are not on
  // the curve, but some must have got through
  EXPECT_GT(accepted, 0);
}

TEST(KeyExchange, XWingBadCiphertextFailsQuietly)
{
  if (!KeyExchange::is_group_supported(KeyExchange::GROUP_XWING)) {
    GTEST_SKIP() << "no X-Wing in this OpenSSL";
  }
  // A modified ML-KEM ciphertext decapsulates to an unrelated secret
  // (implicit rejection), so the two sides end up with different keys
  // and the connection fails the AUTH_SIGNATURE check.
  const auto orig = random_secret();
  auto client = KeyExchange::start(KeyExchange::GROUP_XWING);
  auto server = KeyExchange::answer(client->get_key_share());
  ASSERT_TRUE(server);
  std::string ct = server->get_key_share().to_str();
  ct[10] ^= 1;
  ceph::bufferlist bl;
  bl.append(ct);
  ASSERT_TRUE(client->set_server_key_share(bl));
  std::string c = orig, s = orig;
  client->derive(&c, false);
  server->derive(&s, false);
  EXPECT_NE(c, s);
}

// X-Wing test vectors from draft-connolly-cfrg-xwing-kem (the same ones
// as the Linux kernel's lib/crypto/tests/xwing-testvecs.h): seed, SHA3-256
// of the public key, encapsulation seed, SHA3-256 of the ciphertext and
// the shared secret
struct xwing_testvec {
  const char* seed;
  const char* pk_hash;
  const char* eseed;
  const char* ct_hash;
  const char* ss;
};
const xwing_testvec xwing_testvecs[] = {
  {"7f9c2ba4e88f827d616045507605853ed73b8093f6efbc88eb1a6eacfa66ef26",
   "5121745904643ad9dfacca7869292c19a8a69533b53e60666b7db910b4ad6367",
   "3cb1eea988004b93103cfb0aeefd2a686e01fa4a58e8a3639ca8a1e3f9ae57e235b8cc873c23dc62b8d260169afa2f75ab916a58d974918835d25e6a435085b2",
   "c0abd149f83f45324ac3a7ddc7606c71f257e5ea86113522834a0ee1bcb34e3e",
   "d2df0522128f09dd8e2c92b1e905c793d8f57a54c3da25861f10bf4ca613e384"},
  {"badfd6dfaac359a5efbb7bcc4b59d538df9a04302e10c8bc1cbf1a0b3a5120ea",
   "799b6016e5daa56ffa1b5e79f7caf73413ceecd6df428642404cac41ddee4853",
   "17cda7cfad765f5623474d368ccca8af0007cd9f5e4c849f167a580b14aabdefaee7eef47cb0fca9767be1fda69419dfb927e9df07348b196691abaeb580b32d",
   "7680b7ba47ae09bac4b43001edcef9d98e50df20026e70ba6a424447e1f2b961",
   "f2e86241c64d60f6649fbc6c5b7d17180b780a3f34355e64a85749949c45f150"},
  {"ef58538b8d23f87732ea63b02b4fa0f4873360e2841928cd60dd4cee8cc0d4c9",
   "1ef0c99a06026450564957a5402a788feffbbefdcce55d25de254d0a49eb095a",
   "22a96188d032675c8ac850933c7aff1533b94c834adbb69c6115bad4692d8619f90b0cdf8a7b9c264029ac185b70b83f2801f2f4b3f70c593ea3aeeb613a7f1b",
   "3088688d63201d5d844170b79f148b2791c15f346ff6f8bd559807fbd442f91f",
   "953f7f4e8c5b5049bdc771d1dffada0dd961477d1a2ae0988baa7ea6898d893f"},
};

std::string unhex(const char* s)
{
  std::string out;
  for (; s[0] && s[1]; s += 2) {
    out.push_back(static_cast<char>(std::stoi(std::string(s, 2), nullptr, 16)));
  }
  return out;
}

std::string sha3_256(const ceph::bufferlist& bl)
{
  ceph::bufferlist copy = bl;
  unsigned char md[32];
  unsigned int len = 0;
  EXPECT_EQ(1, EVP_Digest(copy.c_str(), copy.length(), md, &len,
                          EVP_sha3_256(), nullptr));
  return std::string(reinterpret_cast<char*>(md), len);
}

TEST(KeyExchange, XWingTestVectors)
{
  if (!KeyExchange::is_group_supported(KeyExchange::GROUP_XWING)) {
    GTEST_SKIP() << "no X-Wing in this OpenSSL";
  }
  for (const auto& tv : xwing_testvecs) {
    const auto seed = unhex(tv.seed);
    const auto eseed = unhex(tv.eseed);
    auto client = KeyExchange::start(
      KeyExchange::GROUP_XWING,
      reinterpret_cast<const unsigned char*>(seed.data()));
    ceph::bufferlist pk;
    pk.substr_of(client->get_key_share(), 2,
                 KeyExchange::XWING_PUBLIC_KEY_LEN);
    EXPECT_EQ(unhex(tv.pk_hash), sha3_256(pk));

    auto server = KeyExchange::answer(
      client->get_key_share(),
      reinterpret_cast<const unsigned char*>(eseed.data()));
    ASSERT_TRUE(server);
    ceph::bufferlist ct;
    ct.substr_of(server->get_key_share(), 2,
                 KeyExchange::XWING_CIPHERTEXT_LEN);
    EXPECT_EQ(unhex(tv.ct_hash), sha3_256(ct));
    ASSERT_TRUE(server->get_shared_secret());
    EXPECT_EQ(unhex(tv.ss),
              std::string(reinterpret_cast<const char*>(
                            server->get_shared_secret()), 32));

    ASSERT_TRUE(client->set_server_key_share(server->get_key_share()));
    ASSERT_TRUE(client->get_shared_secret());
    EXPECT_EQ(unhex(tv.ss),
              std::string(reinterpret_cast<const char*>(
                            client->get_shared_secret()), 32));
  }
}

TEST(MsgrFeatures, KeyShareBit)
{
  EXPECT_TRUE(CEPH_MSGR2_SUPPORTED_FEATURES & CEPH_MSGR2_FEATURE_KEY_SHARE);
  EXPECT_FALSE(CEPH_MSGR2_REQUIRED_FEATURES & CEPH_MSGR2_FEATURE_KEY_SHARE);
  EXPECT_EQ(1ull << 2, CEPH_MSGR2_FEATURE_KEY_SHARE);
  // the groups are negotiated by their ids, not by feature bits
  EXPECT_EQ(0ull, CEPH_MSGR2_SUPPORTED_FEATURES & ~((1ull << 3) - 1));
}

using evp_pkey_ptr = std::unique_ptr<EVP_PKEY, decltype(&::EVP_PKEY_free)>;
using evp_pkey_ctx_ptr =
  std::unique_ptr<EVP_PKEY_CTX, decltype(&::EVP_PKEY_CTX_free)>;

// The OpenSSL KEM groups built here from their primitives.  For the
// hybrids of draft-ietf-tls-ecdhe-mlkem the client share is the
// uncompressed EC point followed by the ML-KEM encapsulation key, the
// server share the server's point followed by the ML-KEM ciphertext, and
// the shared secret the ECDH secret followed by the ML-KEM secret.
// ML-KEM-1024 alone has no EC part.
struct kem_construction {
  std::uint16_t group;
  const char* curve;        // nullptr for ML-KEM alone
  std::size_t point_len;
  std::size_t ecdh_len;
  const char* mlkem;
  std::size_t mlkem_ct_len;
};

void check_kem_construction(const kem_construction& k)
{
  SCOPED_TRACE(KeyExchange::group_name(k.group));
  if (!KeyExchange::is_group_supported(k.group)) {
    GTEST_SKIP() << "not in this OpenSSL";
  }
  const std::size_t pub_len = client_key_len(k.group);
  const std::size_t ss_len = k.ecdh_len + 32;
  for (int i = 0; i < 8; i++) {
    auto client = KeyExchange::start(k.group);
    ceph::bufferlist share = client->get_key_share();
    const auto* pub =
      reinterpret_cast<const unsigned char*>(share.c_str()) + 2;
    unsigned char expected[KeyExchange::MAX_SHARED_SECRET_LEN];
    std::size_t len;
    std::string point;

    if (k.curve) {
      ASSERT_EQ(0x04, pub[0]);  // uncompressed point first
      // ECDH against the client's point with a fresh key
      evp_pkey_ptr eph(EVP_PKEY_Q_keygen(nullptr, nullptr, "EC", k.curve),
                       EVP_PKEY_free);
      ASSERT_TRUE(eph);
      std::string curve = k.curve;
      OSSL_PARAM pp[] = {
        OSSL_PARAM_construct_utf8_string(OSSL_PKEY_PARAM_GROUP_NAME,
                                         curve.data(), 0),
        OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_PUB_KEY,
                                          const_cast<unsigned char*>(pub),
                                          k.point_len),
        OSSL_PARAM_construct_end()
      };
      evp_pkey_ctx_ptr fctx(EVP_PKEY_CTX_new_from_name(nullptr, "EC",
                                                       nullptr),
                            EVP_PKEY_CTX_free);
      EVP_PKEY* peer_ec = nullptr;
      ASSERT_EQ(1, EVP_PKEY_fromdata_init(fctx.get()));
      ASSERT_EQ(1, EVP_PKEY_fromdata(fctx.get(), &peer_ec,
                                     EVP_PKEY_PUBLIC_KEY, pp));
      evp_pkey_ptr peer_ec_p(peer_ec, EVP_PKEY_free);
      evp_pkey_ctx_ptr dctx(EVP_PKEY_CTX_new(eph.get(), nullptr),
                            EVP_PKEY_CTX_free);
      len = k.ecdh_len;
      ASSERT_EQ(1, EVP_PKEY_derive_init(dctx.get()));
      ASSERT_EQ(1, EVP_PKEY_derive_set_peer(dctx.get(), peer_ec));
      ASSERT_EQ(1, EVP_PKEY_derive(dctx.get(), expected, &len));
      ASSERT_EQ(k.ecdh_len, len);

      point.resize(k.point_len);
      std::size_t point_len = 0;
      ASSERT_EQ(1, EVP_PKEY_get_octet_string_param(
                  eph.get(), OSSL_PKEY_PARAM_ENCODED_PUBLIC_KEY,
                  reinterpret_cast<unsigned char*>(point.data()),
                  point.size(), &point_len));
      ASSERT_EQ(k.point_len, point_len);
    }

    // ML-KEM encapsulation against the client's key
    evp_pkey_ptr ek(EVP_PKEY_new_raw_public_key_ex(
                      nullptr, k.mlkem, nullptr, pub + k.point_len,
                      pub_len - k.point_len),
                    EVP_PKEY_free);
    ASSERT_TRUE(ek);
    evp_pkey_ctx_ptr ectx(EVP_PKEY_CTX_new(ek.get(), nullptr),
                          EVP_PKEY_CTX_free);
    std::string ct(k.mlkem_ct_len, '\0');
    std::size_t ct_len = ct.size();
    len = 32;
    ASSERT_EQ(1, EVP_PKEY_encapsulate_init(ectx.get(), nullptr));
    ASSERT_EQ(1, EVP_PKEY_encapsulate(
                ectx.get(), reinterpret_cast<unsigned char*>(ct.data()),
                &ct_len, expected + k.ecdh_len, &len));
    ASSERT_EQ(32u, len);
    ASSERT_EQ(k.mlkem_ct_len, ct_len);

    // the server share: group || point || ciphertext
    ceph::bufferlist answer;
    const char gid[2] = {static_cast<char>(k.group), 0};
    answer.append(gid, 2);
    answer.append(point);
    answer.append(ct);
    ASSERT_EQ(2u + server_key_len(k.group), answer.length());

    ASSERT_TRUE(client->set_server_key_share(answer));
    ASSERT_EQ(ss_len, client->get_shared_secret_len());
    EXPECT_EQ(std::string(reinterpret_cast<const char*>(expected), ss_len),
              std::string(reinterpret_cast<const char*>(
                            client->get_shared_secret()), ss_len));
  }
}

TEST(KeyExchange, SecP256r1MLKEM768MatchesTheDraft)
{
  check_kem_construction({KeyExchange::GROUP_SECP256R1MLKEM768, "P-256",
                          65, 32, "ML-KEM-768", 1088});
}

TEST(KeyExchange, SecP384r1MLKEM1024MatchesTheDraft)
{
  check_kem_construction({KeyExchange::GROUP_SECP384R1MLKEM1024, "P-384",
                          97, 48, "ML-KEM-1024", 1568});
}

TEST(KeyExchange, MLKEM1024MatchesFIPS203)
{
  check_kem_construction({KeyExchange::GROUP_MLKEM1024, nullptr, 0, 0,
                          "ML-KEM-1024", 1568});
}

// derive() is HKDF (RFC 5869) with the connection secret as salt, Z as
// input key material and "ceph msgr2 key share" || A || B as info;
// checked against OpenSSL's HKDF with SHA-256 and SHA-384
TEST(KeyExchange, DeriveIsHKDF)
{
  for (bool sha384 : {false, true}) {
    for (auto group : supported_groups()) {
      SCOPED_TRACE(std::string(KeyExchange::group_name(group)) +
                   (sha384 ? " sha384" : " sha256"));
      // 32 + 2 * 12 bytes in secure-aes256 mode; also a length that
      // takes more than two HKDF-Expand blocks
      for (std::size_t secret_len : {56u, 16u, 200u}) {
        std::string orig = random_secret();
        orig.resize(secret_len, 'q');
        auto client = KeyExchange::start(group);
        auto server = KeyExchange::answer(client->get_key_share());
        ASSERT_TRUE(server);
        ASSERT_TRUE(client->set_server_key_share(server->get_key_share()));
        const std::string z(reinterpret_cast<const char*>(
                              client->get_shared_secret()),
                            client->get_shared_secret_len());
        const std::string info = std::string("ceph msgr2 key share") +
          client->get_key_share().to_str().substr(2) +
          server->get_key_share().to_str().substr(2);

        std::string expected(secret_len, '\0');
        std::unique_ptr<EVP_KDF, decltype(&::EVP_KDF_free)> kdf(
          EVP_KDF_fetch(nullptr, "HKDF", nullptr), EVP_KDF_free);
        ASSERT_TRUE(kdf);
        std::unique_ptr<EVP_KDF_CTX, decltype(&::EVP_KDF_CTX_free)> kctx(
          EVP_KDF_CTX_new(kdf.get()), EVP_KDF_CTX_free);
        std::string digest = sha384 ? "SHA384" : "SHA256";
        OSSL_PARAM params[] = {
          OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST,
                                           digest.data(), 0),
          OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_SALT, orig.data(), orig.size()),
          OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_KEY, const_cast<char*>(z.data()), z.size()),
          OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_INFO, const_cast<char*>(info.data()),
            info.size()),
          OSSL_PARAM_construct_end()
        };
        ASSERT_EQ(1, EVP_KDF_derive(
                    kctx.get(), reinterpret_cast<unsigned char*>(
                      expected.data()), expected.size(), params));

        std::string c = orig, s = orig;
        client->derive(&c, sha384);
        server->derive(&s, sha384);
        EXPECT_EQ(expected, c);
        EXPECT_EQ(expected, s);
      }
    }
  }
}

TEST(KeyExchange, SecP256r1MLKEM768BadAnswer)
{
  if (!KeyExchange::is_group_supported(
        KeyExchange::GROUP_SECP256R1MLKEM768)) {
    GTEST_SKIP() << "no SecP256r1MLKEM768 in this OpenSSL";
  }
  const auto orig = random_secret();
  // a point that is not on the curve is refused
  {
    auto client = KeyExchange::start(KeyExchange::GROUP_SECP256R1MLKEM768);
    auto server = KeyExchange::answer(client->get_key_share());
    ASSERT_TRUE(server);
    std::string ct = server->get_key_share().to_str();
    ct[2 + 10] ^= 1;
    ceph::bufferlist bl;
    bl.append(ct);
    EXPECT_FALSE(client->set_server_key_share(bl));
  }
  // a modified ML-KEM ciphertext gives different keys on the two sides
  {
    auto client = KeyExchange::start(KeyExchange::GROUP_SECP256R1MLKEM768);
    auto server = KeyExchange::answer(client->get_key_share());
    ASSERT_TRUE(server);
    std::string ct = server->get_key_share().to_str();
    ct[2 + 65 + 10] ^= 1;
    ceph::bufferlist bl;
    bl.append(ct);
    ASSERT_TRUE(client->set_server_key_share(bl));
    std::string c = orig, s = orig;
    client->derive(&c, false);
    server->derive(&s, false);
    EXPECT_NE(c, s);
  }
  // so is a client point off the curve
  {
    auto client = KeyExchange::start(KeyExchange::GROUP_SECP256R1MLKEM768);
    std::string share = client->get_key_share().to_str();
    share[2 + 10] ^= 1;
    ceph::bufferlist bl;
    bl.append(share);
    EXPECT_FALSE(KeyExchange::answer(bl));
  }
}

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
