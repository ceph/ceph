// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crypto_onwire.h"
#include "auth/Auth.h"
#include "common/debug.h"
#include "common/ceph_crypto.h"
#include "include/buffer.h"
#include "include/types.h"

#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/opensslv.h>
#include <openssl/params.h>
#include <openssl/rand.h>

#include <array>
#include <atomic>
#include <algorithm>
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
  key_t key;  // the current key, for the key update
  const bool server_to_client;
  // written only by the connection's worker thread, read by dump() from
  // the admin socket thread
  std::atomic<std::uint64_t> key_period{0};

public:
  AESGCM_OnWireTxHandler(CephContext* const cct,
			 const aesgcm_cipher_t& cipher,
			 const key_t& key,
			 const nonce_t& nonce,
			 bool new_nonce_format,
			 bool server_to_client)
    : cct(cct),
      cipher(cipher),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), initial_nonce(nonce), used_initial_nonce(false),
      new_nonce_format(new_nonce_format),
      key(key), server_to_client(server_to_client) {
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
    ::TOPNSPC::crypto::zeroize_for_security(key.data(), key.size());
  }

  void reset_tx_handler(const uint32_t* first, const uint32_t* last) override;

  void authenticated_encrypt_update(const ceph::bufferlist& plaintext) override;
  ceph::bufferlist authenticated_encrypt_final() override;

  std::string_view cipher_name() const override {
    return cipher.name;
  };

  void update_key(std::string_view salt) override {
    const std::uint64_t next =
      key_period.load(std::memory_order_relaxed) + 1;
    derive_next_key(key.data(), cipher.key_len, server_to_client, next, salt);
    if (1 != EVP_EncryptInit_ex(ectx.get(), nullptr, nullptr,
                                key.data(), nullptr)) {
      throw std::runtime_error("EVP_EncryptInit_ex failed");
    }
    key_period.store(next, std::memory_order_relaxed);
  }

  std::uint64_t get_key_period() const override {
    return key_period.load(std::memory_order_relaxed);
  }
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
  key_t key;  // the current key, for the key update
  const bool server_to_client;
  // written only by the connection's worker thread, read by dump() from
  // the admin socket thread
  std::atomic<std::uint64_t> key_period{0};

public:
  AESGCM_OnWireRxHandler(CephContext* const cct,
			 const aesgcm_cipher_t& cipher,
			 const key_t& key,
			 const nonce_t& nonce,
			 bool new_nonce_format,
			 bool server_to_client)
    : cipher(cipher),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), new_nonce_format(new_nonce_format),
      key(key), server_to_client(server_to_client) {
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
    ::TOPNSPC::crypto::zeroize_for_security(key.data(), key.size());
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

  void update_key(std::string_view salt) override {
    const std::uint64_t next =
      key_period.load(std::memory_order_relaxed) + 1;
    derive_next_key(key.data(), cipher.key_len, server_to_client, next, salt);
    if (1 != EVP_DecryptInit_ex(ectx.get(), nullptr, nullptr,
                                key.data(), nullptr)) {
      throw std::runtime_error("EVP_DecryptInit_ex failed");
    }
    key_period.store(next, std::memory_order_relaxed);
  }

  std::uint64_t get_key_period() const override {
    return key_period.load(std::memory_order_relaxed);
  }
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
      cct, cipher, rx_key, crossed ? tx_nonce : rx_nonce, new_nonce_format,
      rx_server_to_client),
    std::make_unique<AESGCM_OnWireTxHandler>(
      cct, cipher, tx_key, crossed ? rx_nonce : tx_nonce, new_nonce_format,
      tx_server_to_client)
  };
  ::TOPNSPC::crypto::zeroize_for_security(rx_key.data(), rx_key.size());
  ::TOPNSPC::crypto::zeroize_for_security(tx_key.data(), tx_key.size());
  return ret;
}

void KeyExchange::evp_pkey_deleter::operator()(::evp_pkey_st* p) const
{
  EVP_PKEY_free(p);
}

namespace {

using pkey_ctx_ptr =
  std::unique_ptr<EVP_PKEY_CTX, decltype(&::EVP_PKEY_CTX_free)>;

pkey_ctx_ptr make_pkey_ctx(EVP_PKEY* pkey)
{
  return pkey_ctx_ptr(EVP_PKEY_CTX_new(pkey, nullptr), EVP_PKEY_CTX_free);
}

// the raw public key of an X25519 or ML-KEM key
bool get_raw_public(EVP_PKEY* pkey, unsigned char* out, std::size_t len)
{
  std::size_t out_len = len;
  return EVP_PKEY_get_raw_public_key(pkey, out, &out_len) == 1 &&
    out_len == len;
}

// X25519(our key, peer public key); fails for an all-zero result
// (a small-order peer key)
bool x25519(EVP_PKEY* ours, const unsigned char* peer_pub,
            unsigned char out[KeyExchange::X25519_KEY_LEN])
{
  std::unique_ptr<EVP_PKEY, decltype(&::EVP_PKEY_free)> peer(
    EVP_PKEY_new_raw_public_key(EVP_PKEY_X25519, nullptr, peer_pub,
                                KeyExchange::X25519_KEY_LEN),
    EVP_PKEY_free);
  if (!peer) {
    return false;
  }
  auto ctx = make_pkey_ctx(ours);
  std::size_t len = KeyExchange::X25519_KEY_LEN;
  return ctx && EVP_PKEY_derive_init(ctx.get()) == 1 &&
    EVP_PKEY_derive_set_peer(ctx.get(), peer.get()) == 1 &&
    EVP_PKEY_derive(ctx.get(), out, &len) == 1 &&
    len == KeyExchange::X25519_KEY_LEN;
}

#if OPENSSL_VERSION_NUMBER >= 0x30500000L
#define HAVE_MLKEM 1

EVP_PKEY* x25519_from_private(const unsigned char* priv)
{
  return EVP_PKEY_new_raw_private_key(EVP_PKEY_X25519, nullptr, priv,
                                      KeyExchange::X25519_KEY_LEN);
}

void random_bytes(unsigned char* buf, std::size_t len)
{
  if (RAND_bytes(buf, static_cast<int>(len)) != 1) {
    throw std::runtime_error("RAND_bytes failed");
  }
}

constexpr std::size_t MLKEM768_PUBLIC_KEY_LEN = 1184;
constexpr std::size_t MLKEM768_CIPHERTEXT_LEN = 1088;
constexpr std::size_t MLKEM_SEED_LEN = 64;  // d || z
constexpr std::size_t MLKEM_ESEED_LEN = 32;
static_assert(KeyExchange::XWING_PUBLIC_KEY_LEN ==
              MLKEM768_PUBLIC_KEY_LEN + KeyExchange::X25519_KEY_LEN);
static_assert(KeyExchange::XWING_CIPHERTEXT_LEN ==
              MLKEM768_CIPHERTEXT_LEN + KeyExchange::X25519_KEY_LEN);
static_assert(KeyExchange::XWING_ESEED_LEN ==
              MLKEM_ESEED_LEN + KeyExchange::X25519_KEY_LEN);

// X-Wing combiner:
// SHA3-256(ss_M || ss_X || ct_X || pk_X || "\.//^\")
bool xwing_combine(const unsigned char* ss_m, const unsigned char* ss_x,
                   const unsigned char* ct_x, const unsigned char* pk_x,
                   unsigned char out[KeyExchange::SHARED_SECRET_LEN])
{
  static constexpr unsigned char label[] = {
    0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c
  };
  std::unique_ptr<EVP_MD_CTX, decltype(&::EVP_MD_CTX_free)> md(
    EVP_MD_CTX_new(), EVP_MD_CTX_free);
  unsigned int len = 0;
  return md && EVP_DigestInit_ex(md.get(), EVP_sha3_256(), nullptr) == 1 &&
    EVP_DigestUpdate(md.get(), ss_m, KeyExchange::SHARED_SECRET_LEN) == 1 &&
    EVP_DigestUpdate(md.get(), ss_x, KeyExchange::X25519_KEY_LEN) == 1 &&
    EVP_DigestUpdate(md.get(), ct_x, KeyExchange::X25519_KEY_LEN) == 1 &&
    EVP_DigestUpdate(md.get(), pk_x, KeyExchange::X25519_KEY_LEN) == 1 &&
    EVP_DigestUpdate(md.get(), label, sizeof(label)) == 1 &&
    EVP_DigestFinal_ex(md.get(), out, &len) == 1 &&
    len == KeyExchange::SHARED_SECRET_LEN;
}

// the groups that OpenSSL implements as one KEM, with the sizes of the
// client's public key, the server's ciphertext and the shared secret
struct kem_group_t {
  std::uint16_t group;
  const char* name;
  std::size_t pub_len;
  std::size_t ct_len;
  std::size_t ss_len;
};

constexpr kem_group_t KEM_GROUPS[] = {
  {KeyExchange::GROUP_SECP256R1MLKEM768, "SecP256r1MLKEM768",
   KeyExchange::P256MLKEM_PUBLIC_KEY_LEN,
   KeyExchange::P256MLKEM_CIPHERTEXT_LEN, 64},
  {KeyExchange::GROUP_MLKEM1024, "ML-KEM-1024",
   KeyExchange::MLKEM1024_PUBLIC_KEY_LEN,
   KeyExchange::MLKEM1024_CIPHERTEXT_LEN, 32},
  {KeyExchange::GROUP_SECP384R1MLKEM1024, "SecP384r1MLKEM1024",
   KeyExchange::P384MLKEM_PUBLIC_KEY_LEN,
   KeyExchange::P384MLKEM_CIPHERTEXT_LEN, 80},
};
static_assert(std::all_of(std::begin(KEM_GROUPS), std::end(KEM_GROUPS),
                          [](const kem_group_t& g) {
                            return g.ss_len <=
                              KeyExchange::MAX_SHARED_SECRET_LEN;
                          }));

const kem_group_t* find_kem_group(std::uint16_t group)
{
  for (const auto& g : KEM_GROUPS) {
    if (g.group == group) {
      return &g;
    }
  }
  return nullptr;
}

// the encoded public key of a KEM key: for the hybrids the uncompressed
// EC point followed by the ML-KEM encapsulation key
bool get_kem_public(EVP_PKEY* pkey, unsigned char* out, std::size_t out_len)
{
  unsigned char* pub = nullptr;
  const std::size_t len = EVP_PKEY_get1_encoded_public_key(pkey, &pub);
  const bool ok = pub && len == out_len;
  if (ok) {
    ::memcpy(out, pub, len);
  }
  OPENSSL_free(pub);
  return ok;
}
#endif

} // anonymous namespace

const char* KeyExchange::group_name(std::uint16_t group)
{
  switch (group) {
  case GROUP_X25519:
    return "X25519";
  case GROUP_XWING:
    return "X-Wing";
  case GROUP_SECP256R1MLKEM768:
    return "SecP256r1MLKEM768";
  case GROUP_MLKEM1024:
    return "ML-KEM-1024";
  case GROUP_SECP384R1MLKEM1024:
    return "SecP384r1MLKEM1024";
  default:
    return "none";
  }
}

std::uint16_t KeyExchange::group_from_name(std::string_view name)
{
  if (name == "x25519") {
    return GROUP_X25519;
  } else if (name == "xwing") {
    return GROUP_XWING;
  } else if (name == "secp256r1mlkem768") {
    return GROUP_SECP256R1MLKEM768;
  } else if (name == "mlkem1024") {
    return GROUP_MLKEM1024;
  } else if (name == "secp384r1mlkem1024") {
    return GROUP_SECP384R1MLKEM1024;
  }
  return GROUP_NONE;
}

std::uint16_t KeyExchange::get_key_share_group(
  const ceph::bufferlist& key_share)
{
  std::uint16_t group = GROUP_NONE;
  if (key_share.length() >= sizeof(group)) {
    auto p = key_share.cbegin();
    using ceph::decode;
    decode(group, p);
  }
  return group;
}

// One full key exchange of the group, without the support check: the
// client's key pair, the server's answer and the client's side of the
// shared secret, which must match.  A group that OpenSSL does not offer
// in this build or with this configuration (a provider without ML-KEM,
// or a FIPS provider, which does not offer X25519 and so not X-Wing
// either) fails here, so it is never offered or answered.
bool KeyExchange::self_test(std::uint16_t group)
{
  bool ok = false;
  try {
    KeyExchange client(group, true);
    KeyExchange server(group, false);
    switch (group) {
    case GROUP_X25519:
      client.start_x25519();
      break;
    case GROUP_XWING:
      client.start_xwing(nullptr);
      break;
    default:
      client.start_kem();
      break;
    }
    const auto& share = client.client_key;
    const auto* pub = reinterpret_cast<const unsigned char*>(share.data());
    switch (group) {
    case GROUP_X25519:
      ok = server.answer_x25519(pub, share.size());
      break;
    case GROUP_XWING:
      ok = server.answer_xwing(pub, share.size(), nullptr);
      break;
    default:
      ok = server.answer_kem(pub, share.size());
      break;
    }
    ok = ok && client.set_server_key_share(server.get_key_share()) &&
      client.z_len == server.z_len &&
      CRYPTO_memcmp(client.z, server.z, client.z_len) == 0;
  } catch (const std::exception&) {
    ok = false;
  }
  if (!ok) {
    ERR_clear_error();
  }
  return ok;
}

bool KeyExchange::is_group_supported(std::uint16_t group)
{
  switch (group) {
  case GROUP_X25519:
    {
      static const bool supported = self_test(GROUP_X25519);
      return supported;
    }
#ifdef HAVE_MLKEM
  case GROUP_XWING:
    {
      static const bool supported = self_test(GROUP_XWING);
      return supported;
    }
  case GROUP_SECP256R1MLKEM768:
    {
      static const bool supported = self_test(GROUP_SECP256R1MLKEM768);
      return supported;
    }
  case GROUP_MLKEM1024:
    {
      static const bool supported = self_test(GROUP_MLKEM1024);
      return supported;
    }
  case GROUP_SECP384R1MLKEM1024:
    {
      static const bool supported = self_test(GROUP_SECP384R1MLKEM1024);
      return supported;
    }
#endif
  default:
    return false;
  }
}

KeyExchange::KeyExchange(std::uint16_t group, bool is_client)
  : group(group), is_client(is_client)
{
}

KeyExchange::~KeyExchange()
{
  OPENSSL_cleanse(z, sizeof(z));
}

void KeyExchange::set_key_share(const unsigned char* key, std::size_t len)
{
  using ceph::encode;
  encode(group, key_share);
  key_share.append(reinterpret_cast<const char*>(key), len);
  (is_client ? client_key : server_key).assign(
    reinterpret_cast<const char*>(key), len);
}

void KeyExchange::start_x25519()
{
  auto pctx = pkey_ctx_ptr(EVP_PKEY_CTX_new_id(EVP_PKEY_X25519, nullptr),
                           EVP_PKEY_CTX_free);
  EVP_PKEY* p = nullptr;
  if (!pctx || EVP_PKEY_keygen_init(pctx.get()) != 1 ||
      EVP_PKEY_keygen(pctx.get(), &p) != 1) {
    throw std::runtime_error("X25519 keygen failed");
  }
  x25519_key.reset(p);
  unsigned char pub[X25519_KEY_LEN];
  if (!get_raw_public(x25519_key.get(), pub, sizeof(pub))) {
    throw std::runtime_error("X25519 get public key failed");
  }
  set_key_share(pub, sizeof(pub));
}

void KeyExchange::start_xwing(const unsigned char* seed)
{
#ifdef HAVE_MLKEM
  // (d || z, sk_X) = SHAKE256(seed, 96)
  unsigned char rand_seed[XWING_SEED_LEN];
  if (!seed) {
    random_bytes(rand_seed, sizeof(rand_seed));
    seed = rand_seed;
  }
  unsigned char expanded[MLKEM_SEED_LEN + X25519_KEY_LEN];
  std::unique_ptr<EVP_MD_CTX, decltype(&::EVP_MD_CTX_free)> md(
    EVP_MD_CTX_new(), EVP_MD_CTX_free);
  bool ok = md &&
    EVP_DigestInit_ex(md.get(), EVP_shake256(), nullptr) == 1 &&
    EVP_DigestUpdate(md.get(), seed, XWING_SEED_LEN) == 1 &&
    EVP_DigestFinalXOF(md.get(), expanded, sizeof(expanded)) == 1;
  OPENSSL_cleanse(rand_seed, sizeof(rand_seed));

  EVP_PKEY* p = nullptr;
  if (ok) {
    auto pctx = pkey_ctx_ptr(
      EVP_PKEY_CTX_new_from_name(nullptr, "ML-KEM-768", nullptr),
      EVP_PKEY_CTX_free);
    OSSL_PARAM params[] = {
      OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_ML_KEM_SEED,
                                        expanded, MLKEM_SEED_LEN),
      OSSL_PARAM_construct_end()
    };
    ok = pctx && EVP_PKEY_keygen_init(pctx.get()) == 1 &&
      EVP_PKEY_CTX_set_params(pctx.get(), params) == 1 &&
      EVP_PKEY_keygen(pctx.get(), &p) == 1;
  }
  if (ok) {
    mlkem_key.reset(p);
    x25519_key.reset(x25519_from_private(expanded + MLKEM_SEED_LEN));
    ok = !!x25519_key;
  }
  OPENSSL_cleanse(expanded, sizeof(expanded));

  // pk = pk_M || pk_X
  unsigned char pub[XWING_PUBLIC_KEY_LEN];
  if (!ok ||
      !get_raw_public(mlkem_key.get(), pub, MLKEM768_PUBLIC_KEY_LEN) ||
      !get_raw_public(x25519_key.get(), pub + MLKEM768_PUBLIC_KEY_LEN,
                      X25519_KEY_LEN)) {
    throw std::runtime_error("X-Wing keygen failed");
  }
  set_key_share(pub, sizeof(pub));
#else
  throw std::runtime_error("X-Wing is not supported");
#endif
}

std::unique_ptr<KeyExchange> KeyExchange::start(
  std::uint16_t group, const unsigned char* xwing_seed)
{
  if (!is_group_supported(group)) {
    throw std::runtime_error("unsupported key exchange group");
  }
  std::unique_ptr<KeyExchange> kex(new KeyExchange(group, true));
  switch (group) {
  case GROUP_XWING:
    kex->start_xwing(xwing_seed);
    break;
  case GROUP_X25519:
    kex->start_x25519();
    break;
  default:
    kex->start_kem();
    break;
  }
  return kex;
}

void KeyExchange::start_kem()
{
#ifdef HAVE_MLKEM
  const kem_group_t* g = find_kem_group(group);
  ceph_assert(g);
  auto pctx = pkey_ctx_ptr(
    EVP_PKEY_CTX_new_from_name(nullptr, g->name, nullptr),
    EVP_PKEY_CTX_free);
  EVP_PKEY* p = nullptr;
  if (!pctx || EVP_PKEY_keygen_init(pctx.get()) != 1 ||
      EVP_PKEY_keygen(pctx.get(), &p) != 1) {
    throw std::runtime_error(std::string(g->name) + " keygen failed");
  }
  mlkem_key.reset(p);
  std::string pub(g->pub_len, '\0');
  if (!get_kem_public(mlkem_key.get(),
                      reinterpret_cast<unsigned char*>(pub.data()),
                      pub.size())) {
    throw std::runtime_error(std::string(g->name) +
                             " get public key failed");
  }
  set_key_share(reinterpret_cast<const unsigned char*>(pub.data()),
                pub.size());
#else
  throw std::runtime_error("ML-KEM is not supported");
#endif
}

bool KeyExchange::answer_kem(const unsigned char* client_pub,
                             std::size_t len)
{
#ifdef HAVE_MLKEM
  const kem_group_t* g = find_kem_group(group);
  if (!g || len != g->pub_len) {
    return false;
  }
  client_key.assign(reinterpret_cast<const char*>(client_pub), len);
  // the import checks the EC point and the ML-KEM public key
  auto fctx = pkey_ctx_ptr(
    EVP_PKEY_CTX_new_from_name(nullptr, g->name, nullptr),
    EVP_PKEY_CTX_free);
  OSSL_PARAM params[] = {
    OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_PUB_KEY,
                                      const_cast<unsigned char*>(client_pub),
                                      len),
    OSSL_PARAM_construct_end()
  };
  EVP_PKEY* p = nullptr;
  if (!fctx || EVP_PKEY_fromdata_init(fctx.get()) != 1 ||
      EVP_PKEY_fromdata(fctx.get(), &p, EVP_PKEY_PUBLIC_KEY, params) != 1) {
    return false;
  }
  pkey_ptr peer(p);
  auto ectx = make_pkey_ctx(peer.get());
  std::string ct(g->ct_len, '\0');
  std::size_t ct_len = ct.size();
  std::size_t ss_len = g->ss_len;
  const bool ok = ectx &&
    EVP_PKEY_encapsulate_init(ectx.get(), nullptr) == 1 &&
    EVP_PKEY_encapsulate(ectx.get(),
                         reinterpret_cast<unsigned char*>(ct.data()),
                         &ct_len, z, &ss_len) == 1 &&
    ct_len == g->ct_len && ss_len == g->ss_len;
  if (!ok) {
    OPENSSL_cleanse(z, sizeof(z));
    return false;
  }
  z_len = ss_len;
  have_z = true;
  set_key_share(reinterpret_cast<const unsigned char*>(ct.data()),
                ct.size());
  return true;
#else
  return false;
#endif
}

bool KeyExchange::decaps_kem(const unsigned char* ct, std::size_t len)
{
#ifdef HAVE_MLKEM
  const kem_group_t* g = find_kem_group(group);
  if (!g || len != g->ct_len) {
    return false;
  }
  // for the hybrids the ECDH secret || the ML-KEM secret; a bad EC point
  // fails, a bad ML-KEM ciphertext gives a pseudorandom secret (implicit
  // rejection) and the connection then fails the signature check
  auto dctx = make_pkey_ctx(mlkem_key.get());
  std::size_t ss_len = g->ss_len;
  if (!dctx || EVP_PKEY_decapsulate_init(dctx.get(), nullptr) != 1 ||
      EVP_PKEY_decapsulate(dctx.get(), z, &ss_len, ct, len) != 1 ||
      ss_len != g->ss_len) {
    OPENSSL_cleanse(z, sizeof(z));
    return false;
  }
  z_len = ss_len;
  return true;
#else
  return false;
#endif
}

bool KeyExchange::answer_x25519(const unsigned char* client_pub,
                                std::size_t len)
{
  if (len != X25519_KEY_LEN) {
    return false;
  }
  client_key.assign(reinterpret_cast<const char*>(client_pub), len);
  start_x25519();
  have_z = x25519(x25519_key.get(), client_pub, z);
  x25519_key.reset();
  return have_z;
}

bool KeyExchange::answer_xwing(const unsigned char* client_pub,
                               std::size_t len, const unsigned char* eseed)
{
#ifdef HAVE_MLKEM
  if (len != XWING_PUBLIC_KEY_LEN) {
    return false;
  }
  client_key.assign(reinterpret_cast<const char*>(client_pub), len);
  const unsigned char* pk_m = client_pub;
  const unsigned char* pk_x = client_pub + MLKEM768_PUBLIC_KEY_LEN;

  unsigned char rand_eseed[XWING_ESEED_LEN];
  if (!eseed) {
    random_bytes(rand_eseed, sizeof(rand_eseed));
    eseed = rand_eseed;
  }

  // ct = ct_M || ct_X
  unsigned char ct[XWING_CIPHERTEXT_LEN];
  unsigned char ss_m[SHARED_SECRET_LEN];
  unsigned char ss_x[X25519_KEY_LEN];
  bool ok = false;

  // the import checks the ML-KEM public key (FIPS 203 modulus check)
  std::unique_ptr<EVP_PKEY, decltype(&::EVP_PKEY_free)> peer_m(
    EVP_PKEY_new_raw_public_key_ex(nullptr, "ML-KEM-768", nullptr, pk_m,
                                   MLKEM768_PUBLIC_KEY_LEN),
    EVP_PKEY_free);
  if (peer_m) {
    auto ectx = make_pkey_ctx(peer_m.get());
    OSSL_PARAM params[] = {
      OSSL_PARAM_construct_octet_string(OSSL_KEM_PARAM_IKME,
                                        const_cast<unsigned char*>(eseed),
                                        MLKEM_ESEED_LEN),
      OSSL_PARAM_construct_end()
    };
    std::size_t ct_len = MLKEM768_CIPHERTEXT_LEN;
    std::size_t ss_len = sizeof(ss_m);
    ok = ectx && EVP_PKEY_encapsulate_init(ectx.get(), params) == 1 &&
      EVP_PKEY_encapsulate(ectx.get(), ct, &ct_len, ss_m, &ss_len) == 1 &&
      ct_len == MLKEM768_CIPHERTEXT_LEN && ss_len == sizeof(ss_m);
  }
  if (ok) {
    // the ephemeral X25519 key: ct_X is its public key
    x25519_key.reset(x25519_from_private(eseed + MLKEM_ESEED_LEN));
    ok = x25519_key &&
      get_raw_public(x25519_key.get(), ct + MLKEM768_CIPHERTEXT_LEN,
                     X25519_KEY_LEN) &&
      x25519(x25519_key.get(), pk_x, ss_x);
    x25519_key.reset();
  }
  if (ok) {
    ok = xwing_combine(ss_m, ss_x, ct + MLKEM768_CIPHERTEXT_LEN, pk_x, z);
  }
  OPENSSL_cleanse(rand_eseed, sizeof(rand_eseed));
  OPENSSL_cleanse(ss_m, sizeof(ss_m));
  OPENSSL_cleanse(ss_x, sizeof(ss_x));
  if (!ok) {
    return false;
  }
  have_z = true;
  set_key_share(ct, sizeof(ct));
  return true;
#else
  return false;
#endif
}

std::unique_ptr<KeyExchange> KeyExchange::answer(
  const ceph::bufferlist& client_key_share,
  const unsigned char* xwing_eseed)
{
  if (client_key_share.length() < sizeof(std::uint16_t)) {
    return nullptr;
  }
  std::uint16_t group;
  auto p = client_key_share.cbegin();
  try {
    using ceph::decode;
    decode(group, p);
  } catch (const ceph::buffer::error&) {
    return nullptr;
  }
  if (!is_group_supported(group)) {
    return nullptr;
  }
  ceph::bufferlist bl = client_key_share;  // c_str() may rebuild
  const auto* key = reinterpret_cast<const unsigned char*>(bl.c_str()) +
    sizeof(std::uint16_t);
  const std::size_t len = bl.length() - sizeof(std::uint16_t);

  std::unique_ptr<KeyExchange> kex(new KeyExchange(group, false));
  bool ok;
  try {
    switch (group) {
    case GROUP_XWING:
      ok = kex->answer_xwing(key, len, xwing_eseed);
      break;
    case GROUP_X25519:
      ok = kex->answer_x25519(key, len);
      break;
    default:
      ok = kex->answer_kem(key, len);
      break;
    }
  } catch (const std::exception&) {
    ok = false;
  }
  if (!ok) {
    // a malformed share leaves errors on this thread's OpenSSL queue
    ERR_clear_error();
    return nullptr;
  }
  return kex;
}

bool KeyExchange::set_server_key_share(const ceph::bufferlist& server_key_share)
{
  if (!do_set_server_key_share(server_key_share)) {
    ERR_clear_error();
    return false;
  }
  return true;
}

bool KeyExchange::do_set_server_key_share(
  const ceph::bufferlist& server_key_share)
{
  if (!is_client || have_z ||
      server_key_share.length() < sizeof(std::uint16_t)) {
    return false;
  }
  std::uint16_t peer_group;
  auto p = server_key_share.cbegin();
  try {
    using ceph::decode;
    decode(peer_group, p);
  } catch (const ceph::buffer::error&) {
    return false;
  }
  if (peer_group != group) {
    return false;
  }
  ceph::bufferlist bl = server_key_share;
  const auto* key = reinterpret_cast<const unsigned char*>(bl.c_str()) +
    sizeof(std::uint16_t);
  const std::size_t len = bl.length() - sizeof(std::uint16_t);

  if (group == GROUP_X25519) {
    if (len != X25519_KEY_LEN || !x25519(x25519_key.get(), key, z)) {
      return false;
    }
  } else if (group != GROUP_XWING) {
    if (!decaps_kem(key, len)) {
      return false;
    }
  } else {
#ifdef HAVE_MLKEM
    if (len != XWING_CIPHERTEXT_LEN) {
      return false;
    }
    // A bad ciphertext gives a pseudorandom secret (implicit rejection)
    // and the connection then fails the signature check.
    auto dctx = make_pkey_ctx(mlkem_key.get());
    unsigned char ss_m[SHARED_SECRET_LEN];
    unsigned char ss_x[X25519_KEY_LEN];
    std::size_t ss_len = sizeof(ss_m);
    const unsigned char* ct_x = key + MLKEM768_CIPHERTEXT_LEN;
    const auto* pk_x = reinterpret_cast<const unsigned char*>(
      client_key.data()) + MLKEM768_PUBLIC_KEY_LEN;
    bool ok = dctx && EVP_PKEY_decapsulate_init(dctx.get(), nullptr) == 1 &&
      EVP_PKEY_decapsulate(dctx.get(), ss_m, &ss_len, key,
                           MLKEM768_CIPHERTEXT_LEN) == 1 &&
      ss_len == sizeof(ss_m) &&
      x25519(x25519_key.get(), ct_x, ss_x) &&
      xwing_combine(ss_m, ss_x, ct_x, pk_x, z);
    OPENSSL_cleanse(ss_m, sizeof(ss_m));
    OPENSSL_cleanse(ss_x, sizeof(ss_x));
    if (!ok) {
      return false;
    }
#else
    return false;
#endif
  }
  server_key.assign(reinterpret_cast<const char*>(key), len);
  have_z = true;
  // the private keys are no longer needed
  x25519_key.reset();
  mlkem_key.reset();
  return true;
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
  constexpr std::size_t MAX_HASH_LEN = 48;
  const bool sha384 = key_len > AES128GCM_KEY_LEN;
  const EVP_MD* md = sha384 ? EVP_sha384() : EVP_sha256();
  const std::size_t hash_len = sha384 ? 48 : 32;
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

bool KeyExchange::uses_sha384(std::uint16_t group, bool aes256)
{
  switch (group) {
  case GROUP_SECP256R1MLKEM768:
    return false;  // the ETSI TS 103 744 parameter set P256 + ML-KEM-768
  case GROUP_SECP384R1MLKEM1024:
    return true;   // the ETSI TS 103 744 parameter set P384 + ML-KEM-1024
  default:
    return aes256;
  }
}

void KeyExchange::catkdf(bool sha384, std::string_view psk,
                         std::string_view secrets, std::string_view ma,
                         std::string_view mb, std::string_view info,
                         std::string_view label, unsigned char* out,
                         std::size_t out_len)
{
  constexpr std::size_t MAX_HASH_LEN = 48;
  const EVP_MD* md = sha384 ? EVP_sha384() : EVP_sha256();
  const std::size_t hash_len = sha384 ? 48 : 32;
  if (out_len > 255 * hash_len) {
    throw std::invalid_argument("CatKDF output too long");
  }

  // context = f(info, MA, MB) with the concatenate-and-hash function:
  // H(len(info) || info || len(MA) || MA || len(MB) || MB), the lengths
  // as 32-bit big-endian integers
  unsigned char context[MAX_HASH_LEN];
  {
    std::unique_ptr<EVP_MD_CTX, decltype(&::EVP_MD_CTX_free)> ctx(
      EVP_MD_CTX_new(), EVP_MD_CTX_free);
    bool ok = ctx && EVP_DigestInit_ex(ctx.get(), md, nullptr) == 1;
    for (std::string_view v : {info, ma, mb}) {
      if (v.size() > 0xffffffffu) {
        throw std::invalid_argument("CatKDF input too long");
      }
      const unsigned char len[4] = {
        static_cast<unsigned char>(v.size() >> 24),
        static_cast<unsigned char>(v.size() >> 16),
        static_cast<unsigned char>(v.size() >> 8),
        static_cast<unsigned char>(v.size())
      };
      ok = ok && EVP_DigestUpdate(ctx.get(), len, sizeof(len)) == 1 &&
        EVP_DigestUpdate(ctx.get(), v.data(), v.size()) == 1;
    }
    unsigned int len = 0;
    if (!ok || EVP_DigestFinal_ex(ctx.get(), context, &len) != 1 ||
        len != hash_len) {
      throw std::runtime_error("CatKDF context hash failed");
    }
  }

  // HKDF-Extract (RFC 5869) with salt = label (a string of zeros if
  // there is none) and secret = psk || k1 || k2
  const unsigned char zeros[MAX_HASH_LEN] = {};
  unsigned char prk[MAX_HASH_LEN];
  hmac(md,
       label.empty() ? zeros :
         reinterpret_cast<const unsigned char*>(label.data()),
       label.empty() ? hash_len : label.size(),
       {{psk.data(), psk.size()}, {secrets.data(), secrets.size()}}, prk);

  // HKDF-Expand with info = context
  unsigned char t[MAX_HASH_LEN];
  std::size_t t_len = 0;
  for (std::size_t off = 0, i = 1; off < out_len; ++i) {
    const unsigned char ctr = static_cast<unsigned char>(i);
    hmac(md, prk, hash_len, {{t, t_len}, {context, hash_len}, {&ctr, 1}}, t);
    t_len = hash_len;
    const std::size_t n = std::min(out_len - off, hash_len);
    ::memcpy(out + off, t, n);
    off += n;
  }
  OPENSSL_cleanse(t, sizeof(t));
  OPENSSL_cleanse(prk, sizeof(prk));
}

void KeyExchange::derive(std::string* connection_secret, bool aes256)
{
  static constexpr std::string_view info_label{"ceph msgr2 key share"};

  if (!have_z) {
    throw std::logic_error("KeyExchange::derive without a shared secret");
  }
  const bool sha384 = uses_sha384(group, aes256);
  const std::size_t hash_len = sha384 ? 48 : 32;
  if (connection_secret->size() < hash_len) {
    throw std::logic_error("KeyExchange::derive: connection secret too short");
  }

  // info = "ceph msgr2 key share" || group id (u16 little-endian)
  std::string info(info_label);
  info.push_back(static_cast<char>(group & 0xff));
  info.push_back(static_cast<char>(group >> 8));

  // psk: the first hash_len bytes of the (random) connection secret
  std::string okm(connection_secret->size(), '\0');
  try {
    catkdf(sha384, std::string_view(*connection_secret).substr(0, hash_len),
           {reinterpret_cast<const char*>(z), z_len},
           client_key, server_key, info, {},
           reinterpret_cast<unsigned char*>(okm.data()), okm.size());
  } catch (...) {
    OPENSSL_cleanse(okm.data(), okm.size());
    OPENSSL_cleanse(z, sizeof(z));
    have_z = false;
    throw;
  }
  OPENSSL_cleanse(z, sizeof(z));
  have_z = false;

  OPENSSL_cleanse(connection_secret->data(), connection_secret->size());
  connection_secret->swap(okm);
}

} // namespace ceph::crypto::onwire
