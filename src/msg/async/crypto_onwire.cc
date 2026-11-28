// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crypto_onwire.h"
#include "auth/Auth.h"
#include "common/debug.h"
#include "common/ceph_crypto.h"
#include "include/buffer.h"
#include "include/types.h"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <array>
#include <initializer_list>
#include <numeric> // for std::accumulate()

#define dout_subsys ceph_subsys_ms

namespace ceph::crypto::onwire {

static constexpr const std::size_t AES128GCM_KEY_LEN{16};
static constexpr const std::size_t AES256GCM_KEY_LEN{32};
static constexpr const std::size_t AESGCM_IV_LEN{12};
static constexpr const std::size_t AESGCM_TAG_LEN{16};
static constexpr const std::size_t AESGCM_BLOCK_LEN{16};

struct nonce_t {
  ceph_le32 fixed;
  ceph_le64 counter;

  bool operator==(const nonce_t& rhs) const {
    return !memcmp(this, &rhs, sizeof(*this));
  }
} __attribute__((packed));
static_assert(sizeof(nonce_t) == AESGCM_IV_LEN);

// Cipher parameters of a secure connection mode.  AES-128-GCM and
// AES-256-GCM differ only in the key length: nonce, tag and block size
// and therefore the whole frame format are the same.
struct aesgcm_cipher_t {
  const EVP_CIPHER* (*evp)();
  std::size_t key_len;
  std::string_view name;
};

static const aesgcm_cipher_t aes128gcm{
  EVP_aes_128_gcm, AES128GCM_KEY_LEN, "AES-128-GCM"};
static const aesgcm_cipher_t aes256gcm{
  EVP_aes_256_gcm, AES256GCM_KEY_LEN, "AES-256-GCM"};

using key_t = std::array<std::uint8_t, AES256GCM_KEY_LEN>;

// http://www.mindspring.com/~dmcgrew/gcm-nist-6.pdf
// https://www.openssl.org/docs/man1.0.2/crypto/EVP_aes_128_gcm.html#GCM-mode
// https://wiki.openssl.org/index.php/EVP_Authenticated_Encryption_and_Decryption
// https://nvlpubs.nist.gov/nistpubs/Legacy/SP/nistspecialpublication800-38d.pdf
class AESGCM_OnWireTxHandler : public ceph::crypto::onwire::TxHandler {
  CephContext* const cct;
  const aesgcm_cipher_t& cipher;
  std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)> ectx;
  ceph::bufferlist buffer;
  nonce_t nonce, initial_nonce;
  bool used_initial_nonce;
  bool new_nonce_format;  // 64-bit counter?
  static_assert(sizeof(nonce) == AESGCM_IV_LEN);

public:
  AESGCM_OnWireTxHandler(CephContext* const cct,
			 const aesgcm_cipher_t& cipher,
			 const key_t& key,
			 const nonce_t& nonce,
			 bool new_nonce_format)
    : cct(cct),
      cipher(cipher),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), initial_nonce(nonce), used_initial_nonce(false),
      new_nonce_format(new_nonce_format) {
    ceph_assert_always(ectx);
    ceph_assert_always(cipher.key_len <= key.size());
    ceph_assert_always(static_cast<int>(cipher.key_len) ==
		       EVP_CIPHER_key_length(cipher.evp()));

    if (1 != EVP_EncryptInit_ex(ectx.get(), cipher.evp(),
			        nullptr, nullptr, nullptr)) {
      throw std::runtime_error("EVP_EncryptInit_ex failed");
    }

    if(1 != EVP_EncryptInit_ex(ectx.get(), nullptr, nullptr,
			       key.data(), nullptr)) {
      throw std::runtime_error("EVP_EncryptInit_ex failed");
    }
  }

  ~AESGCM_OnWireTxHandler() override {
    ::TOPNSPC::crypto::zeroize_for_security(&nonce, sizeof(nonce));
    ::TOPNSPC::crypto::zeroize_for_security(&initial_nonce, sizeof(initial_nonce));
  }

  void reset_tx_handler(const uint32_t* first, const uint32_t* last) override;

  void authenticated_encrypt_update(const ceph::bufferlist& plaintext) override;
  ceph::bufferlist authenticated_encrypt_final() override;

  std::string_view cipher_name() const override {
    return cipher.name;
  };
};

void AESGCM_OnWireTxHandler::reset_tx_handler(const uint32_t* first,
                                                 const uint32_t* last)
{
  if (nonce == initial_nonce) {
    if (used_initial_nonce) {
      throw ceph::crypto::onwire::TxHandlerError("out of nonces");
    }
    used_initial_nonce = true;
  }

  if(1 != EVP_EncryptInit_ex(ectx.get(), nullptr, nullptr, nullptr,
      reinterpret_cast<const unsigned char*>(&nonce))) {
    throw std::runtime_error("EVP_EncryptInit_ex failed");
  }

  ceph_assert(buffer.get_append_buffer_unused_tail_length() == 0);
  buffer.reserve(std::accumulate(first, last, AESGCM_TAG_LEN));

  if (!new_nonce_format) {
    // msgr2.0: 32-bit counter followed by 64-bit fixed field,
    // susceptible to overflow!
    nonce.fixed = nonce.fixed + 1;
  } else {
    nonce.counter = nonce.counter + 1;
  }
}

void AESGCM_OnWireTxHandler::authenticated_encrypt_update(
  const ceph::bufferlist& plaintext)
{
  ceph_assert(buffer.get_append_buffer_unused_tail_length() >=
              plaintext.length());
  auto filler = buffer.append_hole(plaintext.length());

  for (const auto& plainbuf : plaintext.buffers()) {
    int update_len = 0;

    if(1 != EVP_EncryptUpdate(ectx.get(),
	reinterpret_cast<unsigned char*>(filler.c_str()),
	&update_len,
	reinterpret_cast<const unsigned char*>(plainbuf.c_str()),
	plainbuf.length())) {
      throw std::runtime_error("EVP_EncryptUpdate failed");
    }
    ceph_assert_always(update_len >= 0);
    ceph_assert(static_cast<unsigned>(update_len) == plainbuf.length());
    filler.advance(update_len);
  }

  ldout(cct, 15) << __func__
		 << " plaintext.length()=" << plaintext.length()
		 << " buffer.length()=" << buffer.length()
		 << dendl;
}

ceph::bufferlist AESGCM_OnWireTxHandler::authenticated_encrypt_final()
{
  int final_len = 0;
  ceph_assert(buffer.get_append_buffer_unused_tail_length() ==
              AESGCM_BLOCK_LEN);
  auto filler = buffer.append_hole(AESGCM_BLOCK_LEN);
  if(1 != EVP_EncryptFinal_ex(ectx.get(),
	reinterpret_cast<unsigned char*>(filler.c_str()),
	&final_len)) {
    throw std::runtime_error("EVP_EncryptFinal_ex failed");
  }
  ceph_assert_always(final_len == 0);

  static_assert(AESGCM_BLOCK_LEN == AESGCM_TAG_LEN);
  if(1 != EVP_CIPHER_CTX_ctrl(ectx.get(),
	EVP_CTRL_GCM_GET_TAG, AESGCM_TAG_LEN,
	filler.c_str())) {
    throw std::runtime_error("EVP_CIPHER_CTX_ctrl failed");
  }

  ldout(cct, 15) << __func__
		 << " buffer.length()=" << buffer.length()
		 << " final_len=" << final_len
		 << dendl;
  return std::move(buffer);
}

// RX PART
class AESGCM_OnWireRxHandler : public ceph::crypto::onwire::RxHandler {
  const aesgcm_cipher_t& cipher;
  std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)> ectx;
  nonce_t nonce;
  bool new_nonce_format;  // 64-bit counter?
  static_assert(sizeof(nonce) == AESGCM_IV_LEN);

public:
  AESGCM_OnWireRxHandler(CephContext* const cct,
			 const aesgcm_cipher_t& cipher,
			 const key_t& key,
			 const nonce_t& nonce,
			 bool new_nonce_format)
    : cipher(cipher),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), new_nonce_format(new_nonce_format) {
    ceph_assert_always(ectx);
    ceph_assert_always(cipher.key_len <= key.size());
    ceph_assert_always(static_cast<int>(cipher.key_len) ==
		       EVP_CIPHER_key_length(cipher.evp()));

    if (1 != EVP_DecryptInit_ex(ectx.get(), cipher.evp(),
			        nullptr, nullptr, nullptr)) {
      throw std::runtime_error("EVP_DecryptInit_ex failed");
    }

    if(1 != EVP_DecryptInit_ex(ectx.get(), nullptr, nullptr,
			       key.data(), nullptr)) {
      throw std::runtime_error("EVP_DecryptInit_ex failed");
    }
  }

  ~AESGCM_OnWireRxHandler() override {
    ::TOPNSPC::crypto::zeroize_for_security(&nonce, sizeof(nonce));
  }

  std::uint32_t get_extra_size_at_final() override {
    return AESGCM_TAG_LEN;
  }
  void reset_rx_handler() override;
  void authenticated_decrypt_update(ceph::bufferlist& bl) override;
  void authenticated_decrypt_update_final(ceph::bufferlist& bl) override;

  std::string_view cipher_name() const override {
    return cipher.name;
  };
};

void AESGCM_OnWireRxHandler::reset_rx_handler()
{
  if(1 != EVP_DecryptInit_ex(ectx.get(), nullptr, nullptr, nullptr,
	reinterpret_cast<const unsigned char*>(&nonce))) {
    throw std::runtime_error("EVP_DecryptInit_ex failed");
  }

  if (!new_nonce_format) {
    // msgr2.0: 32-bit counter followed by 64-bit fixed field,
    // susceptible to overflow!
    nonce.fixed = nonce.fixed + 1;
  } else {
    nonce.counter = nonce.counter + 1;
  }
}

void AESGCM_OnWireRxHandler::authenticated_decrypt_update(
  ceph::bufferlist& bl)
{
  // discard cached crcs as we will be writing through c_str()
  bl.invalidate_crc();
  for (auto& buf : bl.buffers()) {
    auto p = reinterpret_cast<unsigned char*>(const_cast<char*>(buf.c_str()));
    int update_len = 0;

    if (1 != EVP_DecryptUpdate(ectx.get(), p, &update_len, p, buf.length())) {
      throw std::runtime_error("EVP_DecryptUpdate failed");
    }
    ceph_assert_always(update_len >= 0);
    ceph_assert(static_cast<unsigned>(update_len) == buf.length());
  }
}

void AESGCM_OnWireRxHandler::authenticated_decrypt_update_final(
  ceph::bufferlist& bl)
{
  unsigned orig_len = bl.length();
  ceph_assert(orig_len >= AESGCM_TAG_LEN);

  // decrypt optional data. Caller is obliged to provide only signature but it
  // may supply ciphertext as well. Combining the update + final is reflected
  // combined together.
  ceph::bufferlist auth_tag;
  bl.splice(orig_len - AESGCM_TAG_LEN, AESGCM_TAG_LEN, &auth_tag);
  if (bl.length() > 0) {
    authenticated_decrypt_update(bl);
  }

  // we need to ensure the tag is stored in continuous memory.
  if (1 != EVP_CIPHER_CTX_ctrl(ectx.get(), EVP_CTRL_GCM_SET_TAG,
	AESGCM_TAG_LEN, auth_tag.c_str())) {
    throw std::runtime_error("EVP_CIPHER_CTX_ctrl failed");
  }

  // I expect that 0 bytes will be appended. The call is supposed solely to
  // authenticate the message.
  {
    int final_len = 0;
    if (0 >= EVP_DecryptFinal_ex(ectx.get(), nullptr, &final_len)) {
      throw MsgAuthError();
    }
    ceph_assert_always(final_len == 0);
    ceph_assert(bl.length() + AESGCM_TAG_LEN == orig_len);
  }
}

// the largest digest the key derivations use (SHA-384); their stack
// buffers have this size
static constexpr std::size_t MAX_HASH_LEN = 48;

// the digest length of md, checked against those buffers
static std::size_t hash_len_of(const EVP_MD* md)
{
  const int len = EVP_MD_get_size(md);
  if (len <= 0 || static_cast<std::size_t>(len) > MAX_HASH_LEN) {
    throw std::runtime_error("unexpected digest size");
  }
  return static_cast<std::size_t>(len);
}

// HMAC over the concatenation of the inputs
static void hmac(const EVP_MD* md, const unsigned char* key,
                 std::size_t key_len,
                 std::initializer_list<std::pair<const void*, size_t>> in,
                 unsigned char* out)
{
  // one allocation, so that no copy of the inputs is left behind in a
  // buffer freed while growing; this one is wiped below
  std::string data;
  data.reserve(std::accumulate(in.begin(), in.end(), std::size_t{0},
                               [](std::size_t n, const auto& i) {
                                 return n + i.second;
                               }));
  for (const auto& [p, len] : in) {
    data.append(static_cast<const char*>(p), len);
  }
  unsigned int out_len = 0;
  const bool ok = HMAC(md, key, static_cast<int>(key_len),
                       reinterpret_cast<const unsigned char*>(data.data()),
                       data.size(), out, &out_len) != nullptr;
  OPENSSL_cleanse(data.data(), data.size());
  if (!ok) {
    throw std::runtime_error("HMAC failed");
  }
}

void derive_next_key(unsigned char* key, std::size_t key_len,
                     bool server_to_client, std::uint64_t period,
                     std::string_view salt)
{
  static constexpr std::string_view label{"ceph msgr2 key update"};
  const bool sha384 = key_len > AES128GCM_KEY_LEN;
  const EVP_MD* md = sha384 ? EVP_sha384() : EVP_sha256();
  const std::size_t hash_len = hash_len_of(md);
  if (key_len > hash_len || salt.size() != KEY_UPDATE_SALT_LEN) {
    throw std::invalid_argument("bad key update parameters");
  }

  unsigned char info[label.size() + 1 + sizeof(ceph_le64)];
  ::memcpy(info, label.data(), label.size());
  info[label.size()] = server_to_client ? 1 : 0;
  const ceph_le64 t{period};
  ::memcpy(info + label.size() + 1, &t, sizeof(t));

  // HKDF: extract, then a single expand block since L <= HashLen
  unsigned char prk[MAX_HASH_LEN];
  unsigned char okm[MAX_HASH_LEN];
  const unsigned char one = 1;
  try {
    hmac(md, reinterpret_cast<const unsigned char*>(salt.data()),
         salt.size(), {{key, key_len}}, prk);
    hmac(md, prk, hash_len, {{info, sizeof(info)}, {&one, 1}}, okm);
  } catch (...) {
    OPENSSL_cleanse(prk, sizeof(prk));
    throw;
  }
  ::memcpy(key, okm, key_len);
  OPENSSL_cleanse(prk, sizeof(prk));
  OPENSSL_cleanse(okm, sizeof(okm));
}

void derive_first_key(unsigned char* key, std::size_t key_len,
                      bool server_to_client)
{
  static constexpr unsigned char zero_salt[KEY_UPDATE_SALT_LEN] = {};
  derive_next_key(key, key_len, server_to_client, 0,
                  {reinterpret_cast<const char*>(zero_salt),
                   sizeof(zero_salt)});
}

ceph::crypto::onwire::rxtx_t ceph::crypto::onwire::rxtx_t::create_handler_pair(
  CephContext* cct,
  const AuthConnectionMeta& auth_meta,
  bool new_nonce_format,
  bool crossed)
{
  if (!auth_meta.is_mode_secure()) {
    return { nullptr, nullptr };
  }

  const aesgcm_cipher_t& cipher =
    auth_meta.con_mode == CEPH_CON_MODE_SECURE_AES256 ? aes256gcm : aes128gcm;

  // The connection secret is laid out as key || rx nonce || tx nonce;
  // the key length depends on the cipher.
  ceph_assert_always(auth_meta.connection_secret.length() >=
		     cipher.key_len + 2 * sizeof(nonce_t));
  const char* secbuf = auth_meta.connection_secret.c_str();

  key_t rx_key{};
  ::memcpy(rx_key.data(), secbuf, cipher.key_len);
  key_t tx_key = rx_key;
  secbuf += cipher.key_len;

  nonce_t rx_nonce;
  ::memcpy(&rx_nonce, secbuf, sizeof(rx_nonce));
  secbuf += sizeof(rx_nonce);

  nonce_t tx_nonce;
  ::memcpy(&tx_nonce, secbuf, sizeof(tx_nonce));
  secbuf += sizeof(tx_nonce);

  // crossed is set on the server: it receives from the client and
  // sends to it
  const bool rx_server_to_client = !crossed;
  const bool tx_server_to_client = crossed;
  if (auth_meta.con_mode == CEPH_CON_MODE_SECURE_AES256) {
    // one key per direction from the start, see derive_first_key()
    derive_first_key(rx_key.data(), cipher.key_len, rx_server_to_client);
    derive_first_key(tx_key.data(), cipher.key_len, tx_server_to_client);
  }

  rxtx_t ret{
    std::make_unique<AESGCM_OnWireRxHandler>(
      cct, cipher, rx_key, crossed ? tx_nonce : rx_nonce, new_nonce_format),
    std::make_unique<AESGCM_OnWireTxHandler>(
      cct, cipher, tx_key, crossed ? rx_nonce : tx_nonce, new_nonce_format)
  };
  ::TOPNSPC::crypto::zeroize_for_security(rx_key.data(), rx_key.size());
  ::TOPNSPC::crypto::zeroize_for_security(tx_key.data(), tx_key.size());
  return ret;
}

} // namespace ceph::crypto::onwire
