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
#include <openssl/err.h>
#include <openssl/params.h>
#include <openssl/provider.h>

#include <iostream>
#include <map>
#include <random>
#include <string>
#include <vector>

#include <unistd.h>

using ceph::crypto::onwire::KeyExchange;
using ceph::crypto::onwire::MsgAuthError;
using ceph::crypto::onwire::rxtx_t;

namespace {

// AuthConnectionMeta is not copyable (it holds the connection secret),
// so the tests build it in place as a temporary
struct make_auth_meta : AuthConnectionMeta {
  make_auth_meta(int mode, const std::string& secret) {
    con_mode = mode;
    connection_secret = secret;
  }
};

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
  std::vector<std::uint16_t> groups;
  for (auto g : {KeyExchange::GROUP_X25519,
                 KeyExchange::GROUP_XWING,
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
// An OpenSSL FIPS provider does not offer X25519.  With it as the only
// provider (default properties fips=yes), neither x25519 nor xwing may
// be reported as supported, a share of either must be refused rather
// than throw, and every group reported as supported must work.  Runs in
// a fresh process (threadsafe death test style): the support checks are
// cached per process.
TEST(KeyExchange, FipsProvider)
{
  {
    OSSL_LIB_CTX* ctx = OSSL_LIB_CTX_new();
    OSSL_PROVIDER* fips = ctx ? OSSL_PROVIDER_load(ctx, "fips") : nullptr;
    const bool have_fips = fips != nullptr;
    if (fips) {
      OSSL_PROVIDER_unload(fips);
    }
    OSSL_LIB_CTX_free(ctx);
    ERR_clear_error();
    if (!have_fips) {
      GTEST_SKIP() << "no OpenSSL FIPS provider";
    }
  }
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT({
    if (!OSSL_PROVIDER_load(nullptr, "fips") ||
        !OSSL_PROVIDER_load(nullptr, "base") ||
        EVP_set_default_properties(nullptr, "fips=yes") != 1) {
      std::cerr << "cannot load the FIPS provider" << std::endl;
      _exit(2);
    }
    int bad = 0;
    for (auto g : {KeyExchange::GROUP_X25519, KeyExchange::GROUP_XWING}) {
      if (KeyExchange::is_group_supported(g)) {
        std::cerr << KeyExchange::group_name(g) << " reported as supported"
                  << std::endl;
        bad++;
      }
    }
    for (std::uint16_t g = KeyExchange::GROUP_X25519;
         g <= KeyExchange::GROUP_SECP384R1MLKEM1024; g++) {
      ceph::bufferlist share;
      ceph::encode(g, share);
      share.append(std::string(client_key_len(g), '\x55'));
      try {
        auto server = KeyExchange::answer(share);
        if (server && !KeyExchange::is_group_supported(g)) {
          std::cerr << KeyExchange::group_name(g) << " share answered"
                    << std::endl;
          bad++;
        }
      } catch (const std::exception& e) {
        std::cerr << KeyExchange::group_name(g) << " answer threw "
                  << e.what() << std::endl;
        bad++;
      }
    }
    for (auto g : supported_groups()) {
      try {
        auto r = run_exchange(g, std::string(64, 's'));
        if (r.client_secret != r.server_secret) {
          bad++;
        }
      } catch (const std::exception& e) {
        std::cerr << KeyExchange::group_name(g) << " threw " << e.what()
                  << std::endl;
        bad++;
      }
    }
    _exit(bad ? 1 : 0);
  }, ::testing::ExitedWithCode(0), "");
}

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
  // one client key pair per group, replaced only after it took a share:
  // a refused share leaves the key exchange unchanged
  std::map<std::uint16_t, std::unique_ptr<KeyExchange>> clients;
  for (auto cg : supported_groups()) {
    clients[cg] = KeyExchange::start(cg);
  }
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
        for (auto& [cg, c] : clients) {
          const bool cvalid = group == cg && len == server_key_len(cg);
          const bool ok = c->set_server_key_share(bl);
          if (!cvalid) {
            EXPECT_FALSE(ok) << "client group " << cg << " share group "
                             << group << " len " << len;
          }
          if (ok) {
            // a second answer is always refused
            EXPECT_FALSE(c->set_server_key_share(bl));
            c = KeyExchange::start(cg);
          }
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
}

TEST(MsgrFeatures, KeyUpdateBit)
{
  EXPECT_TRUE(CEPH_MSGR2_SUPPORTED_FEATURES & CEPH_MSGR2_FEATURE_KEY_UPDATE);
  EXPECT_FALSE(CEPH_MSGR2_REQUIRED_FEATURES & CEPH_MSGR2_FEATURE_KEY_UPDATE);
  EXPECT_EQ(1ull << 3, CEPH_MSGR2_FEATURE_KEY_UPDATE);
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

// a 32-bit big-endian length followed by the bytes, as in the CatKDF
// context of ETSI TS 103 744 (see KeyExchange::derive())
std::string be32_prefixed(const std::string& v)
{
  const std::uint32_t n = v.size();
  std::string out{static_cast<char>(n >> 24), static_cast<char>(n >> 16),
                  static_cast<char>(n >> 8), static_cast<char>(n)};
  return out + v;
}

std::string digest(const EVP_MD* md, const std::string& in)
{
  unsigned char out[EVP_MAX_MD_SIZE];
  unsigned int len = 0;
  EXPECT_EQ(1, EVP_Digest(in.data(), in.size(), out, &len, md, nullptr));
  return std::string(reinterpret_cast<const char*>(out), len);
}

std::string hkdf(const char* digest_name, const std::string& salt,
                 const std::string& key, const std::string& info,
                 std::size_t len)
{
  std::string out(len, '\0');
  std::unique_ptr<EVP_KDF, decltype(&::EVP_KDF_free)> kdf(
    EVP_KDF_fetch(nullptr, "HKDF", nullptr), EVP_KDF_free);
  EXPECT_TRUE(kdf);
  std::unique_ptr<EVP_KDF_CTX, decltype(&::EVP_KDF_CTX_free)> kctx(
    EVP_KDF_CTX_new(kdf.get()), EVP_KDF_CTX_free);
  std::string d = digest_name;
  OSSL_PARAM params[] = {
    OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, d.data(), 0),
    OSSL_PARAM_construct_octet_string(
      OSSL_KDF_PARAM_SALT, const_cast<char*>(salt.data()), salt.size()),
    OSSL_PARAM_construct_octet_string(
      OSSL_KDF_PARAM_KEY, const_cast<char*>(key.data()), key.size()),
    OSSL_PARAM_construct_octet_string(
      OSSL_KDF_PARAM_INFO, const_cast<char*>(info.data()), info.size()),
    OSSL_PARAM_construct_end()
  };
  EXPECT_EQ(1, EVP_KDF_derive(kctx.get(),
                              reinterpret_cast<unsigned char*>(out.data()),
                              out.size(), params));
  return out;
}

// CatKDF test vectors of the ETSI TS 103 744 V1.2.1 reference
// implementation (forge.etsi.org/rep/cyber/103744_QHKEX, main.c, the
// HKDF CatKDF known answers) for the two parameter sets that msgr2 uses:
// HKDFwSHA256_P256_ML-KEM-768 (CID 1121) and HKDFwSHA384_P384_ML-KEM-1024
// (CID 2231).  The test vectors use no psk, info
// "ETSI_QSHKE_TEST_VECTORS_V_1_2", label = LA ^ LB and
// MA = cid || len(LA) || LA || len(PA1) || PA1 || len(PA2) || PA2 (MB
// likewise).  Annex D of the PDF prints different key material for some
// vectors; the reference implementation, which checks itself against
// these values, is taken as authoritative.
struct catkdf_vector {
  const char* cid;
  const char* la;
  const char* lb;
  const char* pa1;
  const char* pa2;
  const char* pb1;
  const char* pb2;
  const char* k1;
  const char* k2;
  const char* key_material;
};

const catkdf_vector catkdf_vectors[] = {
  {
    "1121",
    // strLA1
    "10102030405060708090A0B0C0D0E0F10102030405060708090A0B0C0D0E0F14",
    // strLB1
    "0202030405060708090A0B0C0D0E0F14202030405060708090A0B0C0D0E0F14B",
    // strPA1
    "EAD218590119E8876B29146FF89CA61770C4EDBBF97D38CE385ED281D8A6B230"
    "28AF61281FD35E2FA7002523ACC85A429CB06EE6648325389F59EDFCE1405141",
    // strPA2
    "533145987CB33CD2C8F5AC8A73C03A97FB31D2B89D02B1576CFC77BC97656FC0"
    "40FCC7569750459EE753EBD69839692B375A0F53165B191CA8C6185B85626282"
    "C0A4AD63B36B6A289F661D505850832248D6F39084695C028B97983584893187"
    "4E037EDF33CD9F1521E2B478BF0C37D859572AB08C20F7687749032949AB7457"
    "B66C1206C08A78C58633BA008E8770224700B84758B22B290E9ED01F750439B0"
    "0B97729960940817D3BA0CE7F10EB6A0C8EBD975C85A6299A6CE486132292189"
    "F9DCC13F275918704192A417E7B305834323C354213195BAD0A5AA30A3980B02"
    "8A1E116E97E74ED8D053A2FA51E00068BCD69D325246E93A30AD493D28099AF1"
    "43016BE454413256A5DA144C9985C70664EE12013DF167E228B921EA3BAC494B"
    "5D5140581A4D7E7080B4C284A6DAA955366EAE3217541A0B1109313F7A1AE930"
    "5D55B45CB6A5B2F3321A10DB137E92306A3B2A25FC1999495F7A732D7CD83BE0"
    "923050A5562A036699F92427CB71C0CA201D958F7A3171740AB477188DB276A5"
    "2E576703493E289C14BF896D5A827586492D23B605CDC6932A4ABF902A219F88"
    "B12D0479C91B4EE6C586A4A2061FC22D66264772359B569456111574D84606CB"
    "A28292C37A40B81F5A113BB9E72871E14184270FE2A87C33BA7D01E95A578950"
    "D098C48A584428BAC781BA938F13BB80F4790EC36F1A394FEC97AB80054F60A9"
    "0DA86ABE7D84799A604233A5A495294D13805B6CF3505DB833E9F223D102AAA9"
    "E666580B088E1CBABC4CB52725CB768B5E990B89411AA652E06A2BDB937B185E"
    "B924C59AF6BA9BE2BA09409DB5C262D751731461A89AAC05ADACC320B6AFC5C4"
    "A5FDBB2F56B2483D11779C7117707B121D0B36362B2BF8D4B28F6948F5EB1D5E"
    "41B1C8A5053D581019C36AC87988803CB934027909DC4C5BD1AE2EF451D9F794"
    "5209C0E9E60AF43C50DC98646F3BB13BE6491E91930D9AA1AA315FB3B1A06757"
    "9565D170C4E888E9042751106B72A60470A69992508E8CE3101A602A22DA7FB1"
    "A744F09488E704481F649DAB6158E5306F573009EC63ACF11B549D280033343F"
    "C9750BB927B931B94F9C5475A2B803AF36CC3CC30521EA2A86040E03E7CF90B3"
    "6D2E370856285AE4523367482E68473CA500200F75C8C423C8AB93C7BFE74DF2"
    "53AF97114A3FEAC1DDD34E06747C6B386990428100A99351BA14A3C19B1A7A6D"
    "A5A715F6A698E9FC330C13B98D61A2A85AC0E0896CC8032490B93FEB284703F2"
    "1E6D16307D7886F948752FE55CEE7291C06AA7BBB79146C644AEA7C2765C5EFA"
    "535B729158EB51BC2D4C389B970B30086966D858D51B78EF3829F9290DAF241C"
    "6D370425D83DDD61153DD2AC0FD206120434AD6792D60B2F084A2950AAC250B4"
    "001F309EA45B09D9DB440D6A2C9BB3B140569C51C985A2B0BE03ABA918C2311B"
    "11069FC9A0C762CCA59C1BDAE47C0406AF0CC7BBB1821C0F8733563ABBE89652"
    "5E1156F7D593F55C39922B6B79E462CE587189247FA045CB19FA7256B960D0B2"
    "5B7B364ECE250D43E19313C798CE424634DC358A0914FAF33EA2B06EAA748947"
    "C6C150E54D7BD3A4C4873B117266145833FF04CAA96424AB678B49BA94D6619F"
    "01BBC62961850CF25765C7627910EF8E79F9B3749086AABF75407D7AC42748BC",
    // strPB1
    "700C48F77F56584C5CC632CA65640DB91B6BACCE3A4DF6B42CE7CC838833D287"
    "DB71E509E3FD9B060DDB20BA5C51DCC5948D46FBF640DFE0441782CAB85FA4AC",
    // strPB2
    "CC1160B24F3AB56D7E3EEF460A2AD73D0E5B50BC5FD6E06D74C80DF6295A5E7F"
    "ED8664C9B819ABB90BF1B2481CA3958EDE019E5A8D215E3C3B2FC662E6A6E5F4"
    "D6CD36C30C747745FCD8F85560645EC010987B87A7B42E619F388FDBB9DF0B91"
    "6A01AD0640A9B761A9353DE373033EC5E2D16B59DB508BA33259B9791691FE35"
    "B2F08AFF381BFC9A74E380DFAC915B6165ED8C276DC7112FD36B7C21710AC6A2"
    "201179642BACA216C3D4C39EA74E75A370B9ADE85A2AD8B00EADCC4AE2B38193"
    "74FDCE01F4AF02535194B88933ECE5A9B90C1886EFBCF40B1505D4D2603F7FED"
    "815F3B101664A90B239FE598E90C09069E102C500912C71F53396EA1C9035682"
    "C9ECB1627193FDEE803078E4CAB436B6CACE8A861AD95B5F53E6C9757EEDD7FC"
    "9EA369089E82D2D32C95209460BD880C7D856DD8BD589E131C991E1148B5E413"
    "9E7F4EE32B25DA676FCB279ED94D9B28B6C4843F07A93FADC1314869D2E271D9"
    "0D993E4F5B654157BDBF45215D691AFAECC498E9ADB3A798029C2D6866587863"
    "4E02B34006BA953DB444203C88C4523BEDCA14358E0B129BC712EAB69D1C253C"
    "490DD4E5F751FBA1B38BA200A3E73E78299306855237C6F72B15598B2EAB3022"
    "4A22C2C7883C6BEDE636C4D1C06ED0B6793E4609969CF8A442614C8C547598C2"
    "6CC848BC4593E24591FC85F624548A1D01EA5BE04892C5C12EC07F70C8CA51C4"
    "CCD1C9F061EE1BFE07112C2577552966EB25759E77882F1B5B327964E6269E36"
    "C1D5AC9C94B01D891E1B3AC2660C5D99E32364AB31015986352ABB20A228C358"
    "A548D1B413FF534550F2EE0C80E0741B7F90DC22E8D701A44514810820A5A1D5"
    "EE62173283F91DAB585615E36A520FD7540FF7E7B9D6F2FB616251F1D2B6A034"
    "AF6427E66D559D7E04F1C7C22FEFA5F3F7B256D7225D5F683FE29238754D66E1"
    "0687290675202CD15A32A7F71B5750A95BFCC183D2C26BF31D41225C04FBC123"
    "683FA911B994C5B9AE5172EE9847356C67302E7C405625543B7FA82D9BE73746"
    "7F7C000F97FFBB647500DE9EE36A266F97AE83AB58D239533C8A2FB440E649AC"
    "DF6EFC8D98BAF10A1BFA0F7681EC9708BAB9D00A78FFF74AA4C7099D6DA69FBE"
    "E2B7C5EA7CEB04527D01CA2CCA8416181BA450C2519A8F383881FF439DEDCE45"
    "BF0117CAC0A612E52AD1A3B2F2D1C9917264DD131813F3D9F6D2D574D6CE9AA0"
    "943AA7E84C9BDEC515B6827921366794FE6B9058769ADCB3A14593CA49A866DC"
    "7AF5BCAF2A48BB06271B3948CC64572AE3A9D46A1209D3E70A02D50AC3CB0AA1"
    "B820F8EA25DA127931406AAFC9B00C0FD90C7597321586694E35EA291A88665A"
    "2FFBAE5C9BE45938E60027C6C6DEB384F873457B5B5C7107651AE0273DF8A23F"
    "DFF74A2A6BD67703854FA5E115712E84D6726F27370FDE6390B362142FCD9364"
    "7BD2D7A3927DE5F5040F60E17C39D1248F6662CF441EE4B2470CD412050CE09E"
    "C31075001286F401A58FE6217000D6A9C8BA753C4CE9D1D8CF8B908614DF0A81",
    // strk1
    "46FC62106420FF012E54A434FBDD2D25CCC5852060561E68040DD7778997BD7B",
    // strk2
    "D71BD5A07C158C130283EF854516D290A46ADE09A63831C7B83B8FD0724C8FB0",
    // strkmcat_hkdf
    "8109982E98D11BD18A791D05E430E17C",
  },
  {
    "2231",
    // strLA1
    "33102030405060708090A0B0C0D0E0F100102030405060708090A0B0C0D0E0F1"
    "3102030405060708090A0B0C0D0E0F1A",
    // strLB1
    "3202030405060708090A0B0C0D0E0F100202030405060708090A0B0C0D0E0F19"
    "202030405060708090A0B0C0D0E0F101",
    // strPA1
    "9803807F2F6D2FD966CDD0290BD410C0190352FBEC7FF6247DE1302DF86F25D3"
    "4FE4A97BEF60CFF548355C015DBB3E5FBA26CA69EC2F5B5D9DAD20CC9DA71138"
    "3A9DBE34EA3FA5A2AF75B46502629AD54DD8B7D73A8ABB06A3A3BE47D650CC99",
    // strPA2
    "E2F26491D9370C69C5866B0AA4E5951B2C9602C74B7AE4C27436B130F209DD49"
    "15ABBC14F0C154A67369C8504461595310B43BDC10A577F35EDDC16154F587BA"
    "A0C37F663739C8AFF34533C56947E4A637155619AD471162E9BFD6D18AB91B6F"
    "639B231865840A032E2B617E9A307301D0C27D977C4A2C7D5E1006FA15329D55"
    "0E1E27B116A400084BAC35E03698F2035BFB249DCC5224FC3C3B7834B0B0BC7C"
    "09B6D48A3AE649CB3B95A131479E609715357A30CBB0C19781A9BB819D55E438"
    "5AE7CA53B58CE699084DD96CE2361F47E97E82401F845909BB67707F8B876324"
    "BA3C35C712E313D47659147BCDA125349E7767396492E6CA09B3DB2AE2F03576"
    "9C8F200B4874435098774AFA97B6D60164B797665428850EF70B51A65924865D"
    "CBC4243B9CBD6CC07489772F8F64260BD666EFA2768F3800D8281A4C97B1E3AC"
    "8382A62F4C24B65A17322B75C7A63B74724C1DFBBAB7C9B532AE44B020E67541"
    "2C768210793FE464D8AAC738780281710AFE3BA5EE1A7E4F15458DC27D0EC3B3"
    "EE8B41065456BC75767F713BFDCA6222543619C705474C922025351334C71A59"
    "5F38B31427B40980571A6804A1974B3FC21B6EA52BC074187576A3B062C3712D"
    "D69D99683BE6800A1196739FC32E52606B8CC4CB10838AF8733B3F638D03C342"
    "3DA7CD5BA971B66C8FA3EA6B60D5B04AE14E7F8C4A66C01BEFDB4520E62138D7"
    "6667595CE06828BFE31735D73D2228AD88F02545155C85435E4D62264C665B05"
    "503E93A7881F18AC11FA12B293056B695AD275BA41C45ADEDB34D2BCCF8E2C71"
    "5417A41994270F52C155936363A80850BA70B2EC53404B7470CB3FDA8B117B13"
    "8B81B195A51A72ACF50A1CA07F59E420F41B561820336827415C27B093794124"
    "C38B68709E7C2B5C8A11ABCEE6C7A6096EE2545E0F58594AB57AA86CCC3AE33B"
    "94E4BA475403471549253896404715E110933290ABEE2C03E301BDBA737D2800"
    "79362C8FE30143F5171C4349042B421CD5A1565824C21E6A4694F92EDA35A178"
    "383ACD854597308A2DC68290B56006DC4C2B6BCB6184835771950B6A590A3B08"
    "88578DD9E1135F857FB836A6373C914A429E9BF62A5DC855B954A8B8E6061874"
    "25E6922DFD975477D32479F0B226F7BD0D0952A6C7AD07D31E4F8B803BB5B3A8"
    "071F98895A0773C40D902CCB4B6A6AF24E550A2BF547BF03C00A7236AC7FA82C"
    "D31AC7D4A8212DB1AE417006BBF73FE3FA9C155557A449C51EB56C60824105A3"
    "3EE6E175A51191F1C440F711CB670994D3FBA08AE608BA598FC39B80338C96E2"
    "5B4FF41B945C56C17BAA946A18AE275288F51571B0F34D67A74127957F0DD979"
    "E362B5AD7AB53E5C100D422A0C1400A0AC5ACCA081A07C195B75139477BEBC31"
    "3DD0E76ACDE0AB1186C18F3AA52D87A2F70C1A6673AC7E1A6DB24B52D2AA1C96"
    "178B75DB0AD53AA9DB8A09FFD77D8AB6447EC1429AC85D1BFC361E1BA35A1071"
    "5A1153434B3E5D070C1BC7A72A4B7D54521213D429D0D30668037E8B2465B03C"
    "7EA170B0428AAF2E0A2A26EB432DB45FC642A20AE06D8A39282BB9246743A77B"
    "BB12ED43648FE06236F3B1805C5B0373760DCC5225424AD3E38971671E8E083B"
    "922A52E300225171147CEB7F9E9A1B6D155F6987950C62B9456C7E3178CC5B90"
    "22A25B25A42C057CD05876936602947467C88255A848EE048256AC2FF7D56E4A"
    "250F9CD476E991449FAA568E8B432901B394CB6EC54836E62C38CD2B3C62D732"
    "EE7812DC987A6E8CC5E3D60D4C856B39B703E7AC2F799A2918DBB343F79C0AE7"
    "787438692E780B6444C2B5D8BE2AC06157B65101F77DF8905BC19915A9D2548A"
    "096E79999B45773CDFE18F2AF6461DF2AC82A92F241C450886569C03C9713A45"
    "7784AFDD0A7B24DB43D3565B25A57E0F766C6CDAC4778A8B5F7074260394E608"
    "000EFBB26DA17282E908921AB37019B019CB16593B9F9296735DB96123B4A319"
    "6CBD9A5596D2E6155BB357F1355DE4159076B8611CF07851331C55C835F33967"
    "DB045D855B5CC9243E1D16BEF176B9F20165F0A1C073BC8427132618F86C3D73"
    "1F8A3736AEEB7AA537624A56296273C3C057C1F0213E912A870D672F84FA193D"
    "CC520A514A2900C4C075C9CE0125E11A69ED86024C423B068B529E4BA2D7234C"
    "72BD4A09ABB09E4DD7F3C4789027DE5891D7108547F31B006276DD01180C1CFA",
    // strPB1
    "A7C76B970C3B5FE8B05D2838AE04AB47697B9EAF52E764592EFDA27FE7513272"
    "734466B400091ADBF2D68C58E0C50066AC68F19F2E1CB879AED43A9969B91A08"
    "39C4C38A49749B661EFEDF243451915ED0905A32B060992B468C64766FC8437A",
    // strPB2
    "7F69C89494C15BEC8C947DC8B743CFD1873ADDE5AF6645F7A8AE24054A7D0931"
    "045168298DA2084C7422DBFBE9E521393FDCE998C5A36B7504FBA632DAAE5A61"
    "107D0960B318A588D05DC8A65C3FCB8270D2CEE48D35C495C8609343C88FB4D1"
    "18EE42060FA6AEE25C784ACBB24E5A16445BAA7978CD87AD8237E97432896B59"
    "2BCA55E82E4B30A654DF55B2C0C89FA0C538FB32C739E21C0BD1D72B3E9C06CA"
    "06794AD1F36D95CFE3881620FB224A79EC0875663C1F187AA273806AF4DDEC68"
    "FA2A1B62DBD9BE5C849E146C3BECC30C3F8AFA8043881567F8B0A121CD1A5E4C"
    "E82E1D081B484D1531AC751F803BA5F6AC86F43987E6584AF03A077784B797B6"
    "2496984812C1703B38E4D2CE5BB05E0D0D9AEBF69B20DEEB30D049DFBFB866FE"
    "1A7B177CA97C0A6B3FA6F4F98079A29D3D83980F5AFD4F58DB4E11AE73BF94F7"
    "7823247D406D3F2AF9A095FC097DF5AF9C34A3C566F0BC9879DCA62EFC055E05"
    "A43EF554E9246618372DBA19044DFD6C5A5FDB858F46B50652F1FA1AE6EA6D27"
    "FA07658A8A8FB9B4936BCE7D3A1A54B02E2E4E9C75A62A5CDE9501A075FFD7B8"
    "E553BAC31245A43610AD857A9C902C77FFEB71CD35C934C61D4C984D6512B54D"
    "A034217A076C3EBE7F92D42F2BC76CC1723CF77A6844F547CFCFB1B6BD1F8A82"
    "7037D58C787EC5BC2D5D01786881EDE0A9BFB265109B83D78203B13F4E0D3C89"
    "E750C8DE284074B7971F1F45595D48FA2E88CDB72AD6BBB97E5E3B1D8E0ECCC2"
    "9CDEA9EE62C292075843AAEA9484FEAC18E87B91716893CC8F79D8432722DC9F"
    "1581BDA0F81446E677FAD05F6DAB03799FB3C011512B7340DBD8E2D53DE29A29"
    "937299D856D3EFE62F11B2BCE0985320291477190107AE93526B3E7F5F804CB5"
    "30C9B1DE20783CC39E45C7A972935C18349312E900B25C4C0F1D10D51F712CC7"
    "56CD9A9883C63D36C00DD67ACFF79E85BAB91A8A286F1F63FC398045361B91C0"
    "2DF423DD8165850EDE70D3DC63B315451B06B7C72926E136D6B80C182EF4E49B"
    "359D2B88C91B01EF84DE222EA9BD81D95EABA7A1F04465EBC29481BF28456067"
    "45F95F0DBE07BB0C2B0FC760D1C77CAB0F7A1860C4AA8D27133D3A8F903542F1"
    "A89B0C6B52AA07BB55ECE46A3FA9455252A28649F6663E05D80CAF912B983605"
    "2EE92947178C40676060157005DBF2784B0287E216F012626DD7FE14D6BBDC20"
    "B1F9FFCCEDB95C61E3C0926940B2404C0228AB2153DC8097ED58C2B1CDA05614"
    "64CC572F2CECB10FF31EC4F3C29016861698D5A0F5D1FBABB20AE33A4CD0D25B"
    "8077B251BB6169E5F3E0DF72F0F1F5EE52F90992772D80B34BA88AAD0DDE2794"
    "8D9992D2AD1EA58EDC45615738EC7AE7A5E1D765C081C64AE8F3BB06F0FC8A64"
    "402837618BF209878E4412C9588983C2E377233D0C8920C87A0823E5B51355CD"
    "15D4DB4C071E956D3B9221BFC87A78B3CAC2FCCF2F7FD41240796D776B0C1033"
    "B42E902EE5B16705D0F2548FC80F3CBFA6BBF76F3E2948AD5EAA1197D1E3B046"
    "DD2FE1652CBAC9892D641BDB59159840AC3E5811D887256C1920C16DD1EF4DDE"
    "BF61FD312F88E2ABF214248FEE41C14DDE538777B5592A3CA309DB8425A60C91"
    "141D8642F6481364393627FE6559D096ABF4C26D8F3595A22F8D0A3F961258DD"
    "3F9387855AA9A5A8829A03D53635102542FDB9C99072F80A236B794032C4C298"
    "51BF8C297D707522BF9BCC1697FE238064C1B5E8E7856D3F4F717CC18BEEA837"
    "1CC298DEC7695ED4D27542C06C836D771DA487A78B390EA05E4C14CD5D5187C6"
    "72E77472D18FD0CDF6991C9F84A46B6331B9CC5318122F3031A31AAE17FFDE3C"
    "E93961C06D1EC341F4FE0DCA70BE68CFB2C76F7E8DB6EEE20E66E83E04CAC137"
    "D1EB731A291B68BDC99918B3EF6FC39516F6AE4F07EF9DFE0747701AA86CF78F"
    "567C3B3AA993D95249AE04AA4FEBA2B9C484D05652F1C22FCA8E94045BB3B867"
    "CB245A9B333F2C7639B305E033E1515FF4FCE8000B1039ECF555400D51DCF374"
    "997B9995DF673CCE2D071754C06C03B7D07696807700191C9ED579031FD5362D"
    "32FA2043B35A90D1171E68FA562DFEE5A1E4B9CE8EE3ABA0D55D4B24405794A6"
    "3248F2C5AFAFB4AA94B91ED3D95EA7205AFBBA6B1735AAAF5F8DAACA081FE097"
    "B58D76E40FFE6F906FC58D92EBB1BD9504077D18F9397A7250EDA9E6E2920267",
    // strk1
    "5F9D29DC5E31A163060356213669C8CE132E22F57C9A04F40BA7FCEAD493B457"
    "E5621E766C40A2E3D4D6A04B25E533F1",
    // strk2
    "8E012F050FCDE79D0913E1654A7D939A835A4A57943E13AC0FA2541EB3245BA9",
    // strkmcat_hkdf
    "178FFC043095B2585FA3E13BB176972AD5252EA768F61C48",
  },
};

TEST(KeyExchange, CatKDFTestVectors)
{
  for (const auto& tv : catkdf_vectors) {
    SCOPED_TRACE(tv.cid);
    const bool sha384 = tv.cid[0] == '2';
    const auto cid = unhex(tv.cid);
    const auto la = unhex(tv.la);
    const auto lb = unhex(tv.lb);
    const std::string ma = cid + be32_prefixed(la) +
      be32_prefixed(unhex(tv.pa1)) + be32_prefixed(unhex(tv.pa2));
    const std::string mb = cid + be32_prefixed(lb) +
      be32_prefixed(unhex(tv.pb1)) + be32_prefixed(unhex(tv.pb2));
    std::string label(la.size(), '\0');
    for (std::size_t i = 0; i < la.size(); i++) {
      label[i] = la[i] ^ lb[i];
    }
    const auto expected = unhex(tv.key_material);
    std::string out(expected.size(), '\0');
    KeyExchange::catkdf(sha384, {}, unhex(tv.k1) + unhex(tv.k2), ma, mb,
                        "ETSI_QSHKE_TEST_VECTORS_V_1_2", label,
                        reinterpret_cast<unsigned char*>(out.data()),
                        out.size());
    EXPECT_EQ(expected, out);
  }
}

TEST(KeyExchange, HashFollowsTheETSIParameterSets)
{
  for (bool aes256 : {false, true}) {
    EXPECT_FALSE(KeyExchange::uses_sha384(
                   KeyExchange::GROUP_SECP256R1MLKEM768, aes256));
    EXPECT_TRUE(KeyExchange::uses_sha384(
                  KeyExchange::GROUP_SECP384R1MLKEM1024, aes256));
    for (auto group : {KeyExchange::GROUP_X25519, KeyExchange::GROUP_XWING,
                       KeyExchange::GROUP_MLKEM1024}) {
      EXPECT_EQ(aes256, KeyExchange::uses_sha384(group, aes256));
    }
  }
}

// derive() is CatKDF with psk = the first L bytes of the connection
// secret, secrets = Z, MA/MB = the key material of both sides, info =
// "ceph msgr2 key share" || group (u16 le) and no label; rebuilt here
// from OpenSSL's HKDF and digests
TEST(KeyExchange, DeriveIsCatKDF)
{
  for (bool aes256 : {false, true}) {
    for (auto group : supported_groups()) {
      const bool sha384 = KeyExchange::uses_sha384(group, aes256);
      SCOPED_TRACE(std::string(KeyExchange::group_name(group)) +
                   (aes256 ? " secure-aes256" : " secure"));
      const std::size_t hash_len = sha384 ? 48 : 32;
      // the length the auth methods deliver; also a length that takes
      // more than four HKDF-Expand blocks
      for (std::size_t secret_len : {64u, 200u}) {
        std::string orig = random_secret();
        orig.resize(secret_len, 'q');
        auto client = KeyExchange::start(group);
        auto server = KeyExchange::answer(client->get_key_share());
        ASSERT_TRUE(server);
        ASSERT_TRUE(client->set_server_key_share(server->get_key_share()));
        const std::string z(reinterpret_cast<const char*>(
                              client->get_shared_secret()),
                            client->get_shared_secret_len());
        std::string info = "ceph msgr2 key share";
        info.push_back(static_cast<char>(group & 0xff));
        info.push_back(static_cast<char>(group >> 8));
        const std::string context = digest(
          sha384 ? EVP_sha384() : EVP_sha256(),
          be32_prefixed(info) +
          be32_prefixed(client->get_key_share().to_str().substr(2)) +
          be32_prefixed(server->get_key_share().to_str().substr(2)));
        const std::string expected = hkdf(
          sha384 ? "SHA384" : "SHA256", std::string(hash_len, '\0'),
          orig.substr(0, hash_len) + z, context, secret_len);

        std::string c = orig, s = orig;
        client->derive(&c, aes256);
        server->derive(&s, aes256);
        EXPECT_EQ(expected, c);
        EXPECT_EQ(expected, s);
      }
    }
  }
}

TEST(KeyExchange, DeriveRefusesAShortSecret)
{
  auto client = KeyExchange::start(KeyExchange::GROUP_X25519);
  auto server = KeyExchange::answer(client->get_key_share());
  ASSERT_TRUE(server);
  std::string s(31, 'x');
  EXPECT_THROW(server->derive(&s, false), std::logic_error);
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

namespace {

std::string random_bytes(std::size_t len)
{
  std::string s(len, '\0');
  g_ceph_context->random()->get_bytes(s.data(), s.size());
  return s;
}

std::string next_key(std::string key, bool server_to_client,
                     std::uint64_t period, const std::string& salt)
{
  ceph::crypto::onwire::derive_next_key(
    reinterpret_cast<unsigned char*>(key.data()), key.size(),
    server_to_client, period, salt);
  return key;
}

} // anonymous namespace

TEST(KeyUpdate, NextKeyIsHKDF)
{
  using ceph::crypto::onwire::KEY_UPDATE_SALT_LEN;
  // AES-128-GCM keys with SHA-256, AES-256-GCM keys with SHA-384
  for (auto [key_len, digest] : {std::pair<std::size_t, const char*>{16, "SHA256"},
                                 {32, "SHA384"}}) {
    const auto key = random_bytes(key_len);
    const auto salt = random_bytes(KEY_UPDATE_SALT_LEN);
    for (bool s2c : {false, true}) {
      for (std::uint64_t t : {1ull, 2ull, 0x0102030405060708ull}) {
        std::string info = "ceph msgr2 key update";
        info.push_back(s2c ? 1 : 0);
        for (int i = 0; i < 8; i++) {
          info.push_back(static_cast<char>((t >> (8 * i)) & 0xff));
        }
        EXPECT_EQ(hkdf(digest, salt, key, info, key_len),
                  next_key(key, s2c, t, salt))
          << digest << " s2c " << s2c << " t " << t;
      }
    }
  }
}

TEST(KeyUpdate, EveryInputCounts)
{
  using ceph::crypto::onwire::KEY_UPDATE_SALT_LEN;
  const auto key = random_bytes(32);
  const auto salt = random_bytes(KEY_UPDATE_SALT_LEN);
  const auto k = next_key(key, false, 1, salt);
  EXPECT_NE(key, k);
  EXPECT_NE(k, next_key(key, true, 1, salt));   // direction
  EXPECT_NE(k, next_key(key, false, 2, salt));  // period
  auto salt2 = salt;
  salt2[0] ^= 1;
  EXPECT_NE(k, next_key(key, false, 1, salt2));
  auto key2 = key;
  key2[31] ^= 1;
  EXPECT_NE(k, next_key(key2, false, 1, salt));
  // the salt has a fixed length
  EXPECT_THROW(next_key(key, false, 1, salt.substr(1)),
               std::invalid_argument);
  EXPECT_THROW(next_key(key, false, 1, ""), std::invalid_argument);
}

TEST(KeyUpdate, HandlersFollowTheUpdate)
{
  using ceph::crypto::onwire::KEY_UPDATE_SALT_LEN;
  const std::string plaintext(4096 + 16, 'k');
  for (int mode : {CEPH_CON_MODE_SECURE, CEPH_CON_MODE_SECURE_AES256}) {
    const auto secret = random_secret();
    auto client = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, false);
    auto server = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, true);
    EXPECT_EQ(0u, client.tx->get_key_period());
    EXPECT_EQ(0u, server.rx->get_key_period());

    // client to server: a few frames, then an update after each one
    for (std::uint64_t t = 1; t <= 3; t++) {
      EXPECT_EQ(plaintext, decrypt(server, encrypt(client, plaintext)).to_str());
      const auto salt = random_bytes(KEY_UPDATE_SALT_LEN);
      client.tx->update_key(salt);
      server.rx->update_key(salt);
      EXPECT_EQ(t, client.tx->get_key_period());
      EXPECT_EQ(t, server.rx->get_key_period());
      EXPECT_EQ(plaintext, decrypt(server, encrypt(client, plaintext)).to_str());
    }
    // the other direction still uses its first key
    EXPECT_EQ(0u, server.tx->get_key_period());
    EXPECT_EQ(plaintext, decrypt(client, encrypt(server, plaintext)).to_str());

    // and is updated on its own
    const auto salt = random_bytes(KEY_UPDATE_SALT_LEN);
    server.tx->update_key(salt);
    client.rx->update_key(salt);
    EXPECT_EQ(plaintext, decrypt(client, encrypt(server, plaintext)).to_str());
    EXPECT_EQ(plaintext, decrypt(server, encrypt(client, plaintext)).to_str());
  }
}

// The worst case of the two random nonce fixed fields: equal nonces.
// With one key for both directions (secure mode) the client's first frame
// and the server's first frame are then encrypted under the same key and
// nonce; secure-aes256 gives each direction its own key.
TEST(KeyUpdate, DirectionsHaveTheirOwnFirstKey)
{
  const std::string plaintext(64, 'd');
  auto secret = random_secret();
  ASSERT_GE(secret.size(), 32u + 2 * 12u);
  for (int mode : {CEPH_CON_MODE_SECURE, CEPH_CON_MODE_SECURE_AES256}) {
    const std::size_t key_len = mode == CEPH_CON_MODE_SECURE ? 16 : 32;
    // tx nonce := rx nonce
    secret.replace(key_len + 12, 12, secret, key_len, 12);
    auto client = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, false);
    auto server = rxtx_t::create_handler_pair(
      g_ceph_context, make_auth_meta(mode, secret), true, true);
    const auto c2s = encrypt(client, plaintext);
    const auto s2c = encrypt(server, plaintext);
    if (mode == CEPH_CON_MODE_SECURE) {
      EXPECT_EQ(c2s.to_str(), s2c.to_str());
    } else {
      EXPECT_NE(c2s.to_str(), s2c.to_str());
    }
    // both still reach the peer
    EXPECT_EQ(plaintext, decrypt(server, c2s).to_str());
    EXPECT_EQ(plaintext, decrypt(client, s2c).to_str());
  }
}

TEST(KeyUpdate, FirstKeyIsPeriodZero)
{
  using ceph::crypto::onwire::KEY_UPDATE_SALT_LEN;
  const auto key = random_bytes(32);
  const std::string zero_salt(KEY_UPDATE_SALT_LEN, '\0');
  for (bool s2c : {false, true}) {
    auto k = key;
    ceph::crypto::onwire::derive_first_key(
      reinterpret_cast<unsigned char*>(k.data()), k.size(), s2c);
    EXPECT_EQ(next_key(key, s2c, 0, zero_salt), k);
    EXPECT_NE(key, k);
  }
  // the AES-256-GCM handlers use K(0) of their direction: a handler
  // built from K(0) by hand (in secure mode, which takes the key as it
  // is) decrypts what the secure-aes256 client sends
  auto secret = random_secret();
  auto c2s_key = secret.substr(0, 32);
  ceph::crypto::onwire::derive_first_key(
    reinterpret_cast<unsigned char*>(c2s_key.data()), c2s_key.size(), false);
  auto client = rxtx_t::create_handler_pair(
    g_ceph_context, make_auth_meta(CEPH_CON_MODE_SECURE_AES256, secret),
    true, false);
  auto ct = encrypt(client, std::string(48, 'z'));
  EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
  ASSERT_TRUE(ctx);
  std::string pt(48, '\0');
  int len = 0;
  const auto* nonce =
    reinterpret_cast<const unsigned char*>(secret.data() + 32 + 12);
  ASSERT_EQ(1, EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr,
            reinterpret_cast<const unsigned char*>(c2s_key.data()), nonce));
  ASSERT_EQ(1, EVP_DecryptUpdate(ctx, reinterpret_cast<unsigned char*>(pt.data()),
            &len, reinterpret_cast<const unsigned char*>(ct.c_str()), 48));
  ASSERT_EQ(1, EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, 16,
            const_cast<char*>(ct.c_str() + 48)));
  unsigned char fin[16];
  EXPECT_EQ(1, EVP_DecryptFinal_ex(ctx, fin, &len));
  EVP_CIPHER_CTX_free(ctx);
  EXPECT_EQ(std::string(48, 'z'), pt);
}

TEST(KeyUpdate, OldKeyFailsAfterUpdate)
{
  using ceph::crypto::onwire::KEY_UPDATE_SALT_LEN;
  const std::string plaintext(100, 'o');
  for (int mode : {CEPH_CON_MODE_SECURE, CEPH_CON_MODE_SECURE_AES256}) {
    const auto secret = random_secret();
    // a receiver that misses the update
    {
      auto client = rxtx_t::create_handler_pair(
        g_ceph_context, make_auth_meta(mode, secret), true, false);
      auto server = rxtx_t::create_handler_pair(
        g_ceph_context, make_auth_meta(mode, secret), true, true);
      client.tx->update_key(random_bytes(KEY_UPDATE_SALT_LEN));
      EXPECT_THROW(decrypt(server, encrypt(client, plaintext)), MsgAuthError);
    }
    // a receiver that takes another salt
    {
      auto client = rxtx_t::create_handler_pair(
        g_ceph_context, make_auth_meta(mode, secret), true, false);
      auto server = rxtx_t::create_handler_pair(
        g_ceph_context, make_auth_meta(mode, secret), true, true);
      client.tx->update_key(random_bytes(KEY_UPDATE_SALT_LEN));
      server.rx->update_key(random_bytes(KEY_UPDATE_SALT_LEN));
      EXPECT_THROW(decrypt(server, encrypt(client, plaintext)), MsgAuthError);
    }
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
