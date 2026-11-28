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
#include <openssl/evp.h>

#include <string>
#include <vector>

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
