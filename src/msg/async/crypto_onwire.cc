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

#if OPENSSL_VERSION_NUMBER >= 0x30500000L
#define HAVE_MLKEM 1

using pkey_ctx_ptr =
  std::unique_ptr<EVP_PKEY_CTX, decltype(&::EVP_PKEY_CTX_free)>;

pkey_ctx_ptr make_pkey_ctx(EVP_PKEY* pkey)
{
  return pkey_ctx_ptr(EVP_PKEY_CTX_new(pkey, nullptr), EVP_PKEY_CTX_free);
}

// the groups, all of which OpenSSL implements as one KEM, with the sizes
// of the client's public key, the server's ciphertext and the shared
// secret
struct kem_group_t {
  std::uint16_t group;
  const char* name;
  std::size_t pub_len;
  std::size_t ct_len;
  std::size_t ss_len;
};

constexpr kem_group_t KEM_GROUPS[] = {
  {KeyExchange::GROUP_MLKEM1024, "ML-KEM-1024",
   KeyExchange::MLKEM1024_PUBLIC_KEY_LEN,
   KeyExchange::MLKEM1024_CIPHERTEXT_LEN, 32},
  {KeyExchange::GROUP_SECP384R1MLKEM1024, "SecP384r1MLKEM1024",
   KeyExchange::P384MLKEM_PUBLIC_KEY_LEN,
   KeyExchange::P384MLKEM_CIPHERTEXT_LEN, 80},
  {KeyExchange::GROUP_SECP256R1MLKEM768, "SecP256r1MLKEM768",
   KeyExchange::P256MLKEM_PUBLIC_KEY_LEN,
   KeyExchange::P256MLKEM_CIPHERTEXT_LEN, 64},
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
  case GROUP_MLKEM1024:
    return "ML-KEM-1024";
  case GROUP_SECP384R1MLKEM1024:
    return "SecP384r1MLKEM1024";
  case GROUP_SECP256R1MLKEM768:
    return "SecP256r1MLKEM768";
  default:
    return "none";
  }
}

std::uint16_t KeyExchange::group_from_name(std::string_view name)
{
  if (name == "mlkem1024") {
    return GROUP_MLKEM1024;
  } else if (name == "secp384r1mlkem1024") {
    return GROUP_SECP384R1MLKEM1024;
  } else if (name == "secp256r1mlkem768") {
    return GROUP_SECP256R1MLKEM768;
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
// in this build or with this configuration (a provider without ML-KEM)
// fails here, so it is never offered or answered.
bool KeyExchange::self_test(std::uint16_t group)
{
  bool ok = false;
  try {
    KeyExchange client(group, true);
    KeyExchange server(group, false);
    client.start_kem();
    const auto& share = client.client_key;
    const auto* pub = reinterpret_cast<const unsigned char*>(share.data());
    ok = server.answer_kem(pub, share.size()) &&
      client.set_server_key_share(server.get_key_share()) &&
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
#ifdef HAVE_MLKEM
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
  case GROUP_SECP256R1MLKEM768:
    {
      static const bool supported = self_test(GROUP_SECP256R1MLKEM768);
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

std::unique_ptr<KeyExchange> KeyExchange::start(std::uint16_t group)
{
  if (!is_group_supported(group)) {
    throw std::runtime_error("unsupported key exchange group");
  }
  std::unique_ptr<KeyExchange> kex(new KeyExchange(group, true));
  kex->start_kem();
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

std::unique_ptr<KeyExchange> KeyExchange::answer(
  const ceph::bufferlist& client_key_share)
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
    ok = kex->answer_kem(key, len);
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

  if (!decaps_kem(key, len)) {
    return false;
  }
  server_key.assign(reinterpret_cast<const char*>(key), len);
  have_z = true;
  // the private key is no longer needed
  mlkem_key.reset();
  return true;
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

bool KeyExchange::uses_sha384(std::uint16_t group, bool aes256)
{
  switch (group) {
  case GROUP_SECP384R1MLKEM1024:
    return true;   // the ETSI TS 103 744 parameter set P384 + ML-KEM-1024
  case GROUP_SECP256R1MLKEM768:
    return false;  // the ETSI TS 103 744 parameter set P256 + ML-KEM-768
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
  const EVP_MD* md = sha384 ? EVP_sha384() : EVP_sha256();
  const std::size_t hash_len = hash_len_of(md);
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
  const std::size_t hash_len =
    hash_len_of(sha384 ? EVP_sha384() : EVP_sha256());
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
