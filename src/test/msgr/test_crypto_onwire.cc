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

#include <memory>
#include <string>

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

namespace {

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
