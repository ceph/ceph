// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crypto_onwire.h"
#include "auth/Auth.h"
#include "common/debug.h"
#include "common/ceph_crypto.h"
#include "include/buffer.h"
#include "include/scope_guard.h"
#include "include/types.h"

#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/opensslv.h>
#include <openssl/params.h>

#include <array>
#include <atomic>
#include <iterator>
#include <mutex>
#include <numeric> // for std::accumulate()
#include <optional>
#include <type_traits>

#define dout_subsys ceph_subsys_ms

namespace ceph::crypto::onwire {

// The error queue belongs to the thread: do not leave entries behind for
// the next user of OpenSSL.
[[noreturn]] static void throw_openssl_error(const std::string& what)
{
  ERR_clear_error();
  throw CryptoError(what);
}

using ::TOPNSPC::crypto::zeroize_for_security;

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

// What the two directions have in common: the cipher context, the key with
// its updates and the nonce.  Handler is the interface, TxHandler or
// RxHandler, and decides whether the context encrypts or decrypts.
template <class Handler>
class AESGCM_OnWireHandler : public Handler {
  static constexpr int encrypt = std::is_same_v<Handler, TxHandler>;

  const aesgcm_cipher_t& cipher;
  const bool new_nonce_format;  // 64-bit counter?
  key_t key;  // the current key, for the key update
  const bool server_to_client;
  // written only by the connection's worker thread, read by dump() from
  // the admin socket thread
  std::atomic<std::uint64_t> key_period{0};

  // nullptr leaves a parameter as it is
  void cipher_init(const EVP_CIPHER* type, const unsigned char* key,
                   const unsigned char* iv) {
    if (1 != EVP_CipherInit_ex(ectx.get(), type, nullptr, key, iv, encrypt)) {
      throw_openssl_error("EVP_CipherInit_ex failed");
    }
  }

protected:
  std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)> ectx;
  nonce_t nonce;
  static_assert(sizeof(nonce) == AESGCM_IV_LEN);

  void wipe() {
    zeroize_for_security(&nonce, sizeof(nonce));
    zeroize_for_security(key.data(), key.size());
  }

  // starts a frame with the current nonce and advances the nonce
  void start_frame() {
    cipher_init(nullptr, nullptr,
                reinterpret_cast<const unsigned char*>(&nonce));
    if (!new_nonce_format) {
      // msgr2.0: 32-bit counter followed by 64-bit fixed field,
      // susceptible to overflow!
      nonce.fixed = nonce.fixed + 1;
    } else {
      nonce.counter = nonce.counter + 1;
    }
  }

public:
  AESGCM_OnWireHandler(const aesgcm_cipher_t& cipher,
                       const key_t& key,
                       const nonce_t& nonce,
                       bool new_nonce_format,
                       bool server_to_client)
    : cipher(cipher), new_nonce_format(new_nonce_format),
      key(key), server_to_client(server_to_client),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce) {
    ceph_assert_always(ectx);
    ceph_assert_always(cipher.key_len <= key.size());
    ceph_assert_always(static_cast<int>(cipher.key_len) ==
                       EVP_CIPHER_key_length(cipher.evp()));
    try {
      cipher_init(cipher.evp(), nullptr, nullptr);
      cipher_init(nullptr, this->key.data(), nullptr);
    } catch (...) {
      wipe();  // the destructor will not run
      throw;
    }
  }

  ~AESGCM_OnWireHandler() override {
    wipe();
  }

  std::string_view cipher_name() const override {
    return cipher.name;
  }

  void update_key(std::string_view salt) override {
    const std::uint64_t next =
      key_period.load(std::memory_order_relaxed) + 1;
    derive_next_key(key.data(), cipher.key_len, server_to_client, next, salt);
    cipher_init(nullptr, key.data(), nullptr);
    key_period.store(next, std::memory_order_relaxed);
  }

  std::uint64_t get_key_period() const override {
    return key_period.load(std::memory_order_relaxed);
  }
};

class AESGCM_OnWireTxHandler : public AESGCM_OnWireHandler<TxHandler> {
  CephContext* const cct;
  ceph::bufferlist buffer;
  nonce_t initial_nonce;
  bool used_initial_nonce = false;

public:
  AESGCM_OnWireTxHandler(CephContext* const cct,
                         const aesgcm_cipher_t& cipher,
                         const key_t& key,
                         const nonce_t& nonce,
                         bool new_nonce_format,
                         bool server_to_client)
    : AESGCM_OnWireHandler(cipher, key, nonce, new_nonce_format,
                           server_to_client),
      cct(cct), initial_nonce(nonce) {}

  ~AESGCM_OnWireTxHandler() override {
    zeroize_for_security(&initial_nonce, sizeof(initial_nonce));
  }

  void reset_tx_handler(const uint32_t* first, const uint32_t* last) override;

  void authenticated_encrypt_update(const ceph::bufferlist& plaintext) override;
  ceph::bufferlist authenticated_encrypt_final() override;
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

  start_frame();

  ceph_assert(buffer.get_append_buffer_unused_tail_length() == 0);
  buffer.reserve(std::accumulate(first, last, AESGCM_TAG_LEN));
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
      throw_openssl_error("EVP_EncryptUpdate failed");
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
    throw_openssl_error("EVP_EncryptFinal_ex failed");
  }
  ceph_assert_always(final_len == 0);

  static_assert(AESGCM_BLOCK_LEN == AESGCM_TAG_LEN);
  if(1 != EVP_CIPHER_CTX_ctrl(ectx.get(),
	EVP_CTRL_GCM_GET_TAG, AESGCM_TAG_LEN,
	filler.c_str())) {
    throw_openssl_error("EVP_CIPHER_CTX_ctrl failed");
  }

  ldout(cct, 15) << __func__
		 << " buffer.length()=" << buffer.length()
		 << " final_len=" << final_len
		 << dendl;
  return std::move(buffer);
}

// RX PART
class AESGCM_OnWireRxHandler : public AESGCM_OnWireHandler<RxHandler> {
public:
  using AESGCM_OnWireHandler::AESGCM_OnWireHandler;

  std::uint32_t get_extra_size_at_final() override {
    return AESGCM_TAG_LEN;
  }
  void reset_rx_handler() override;
  void authenticated_decrypt_update(ceph::bufferlist& bl) override;
  void authenticated_decrypt_update_final(ceph::bufferlist& bl) override;
};

void AESGCM_OnWireRxHandler::reset_rx_handler()
{
  start_frame();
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
      throw_openssl_error("EVP_DecryptUpdate failed");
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
    throw_openssl_error("EVP_CIPHER_CTX_ctrl failed");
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

// HKDF (RFC 5869) with OpenSSL's KDF; an empty salt is a string of zeros
static void hkdf(const EVP_MD* md, std::string_view ikm,
                 std::string_view salt, std::string_view info,
                 unsigned char* out, std::size_t out_len)
{
  std::unique_ptr<EVP_KDF, decltype(&::EVP_KDF_free)> kdf(
    EVP_KDF_fetch(nullptr, "HKDF", nullptr), EVP_KDF_free);
  std::unique_ptr<EVP_KDF_CTX, decltype(&::EVP_KDF_CTX_free)> ctx(
    kdf ? EVP_KDF_CTX_new(kdf.get()) : nullptr, EVP_KDF_CTX_free);
  // OpenSSL refuses a NULL pointer, which an empty string_view may have
  const auto octets = [](const char* name, std::string_view v) {
    return OSSL_PARAM_construct_octet_string(
      name, const_cast<char*>(v.empty() ? "" : v.data()), v.size());
  };
  const OSSL_PARAM params[] = {
    OSSL_PARAM_construct_utf8_string(
      OSSL_KDF_PARAM_DIGEST, const_cast<char*>(EVP_MD_get0_name(md)), 0),
    octets(OSSL_KDF_PARAM_KEY, ikm),
    octets(OSSL_KDF_PARAM_SALT, salt),
    octets(OSSL_KDF_PARAM_INFO, info),
    OSSL_PARAM_construct_end()
  };
  if (!ctx || EVP_KDF_derive(ctx.get(), out, out_len, params) != 1) {
    throw_openssl_error("HKDF failed");
  }
}

void derive_next_key(unsigned char* key, std::size_t key_len,
                     bool server_to_client, std::uint64_t period,
                     std::string_view salt)
{
  static constexpr std::string_view label{"ceph msgr2 key update"};
  unsigned char next[AES256GCM_KEY_LEN];
  if (key_len > sizeof(next) || salt.size() != KEY_UPDATE_SALT_LEN) {
    throw std::invalid_argument("bad key update parameters");
  }

  auto wipe_next = make_scope_guard([&] {
    zeroize_for_security(next, sizeof(next));
  });

  std::string info(label);
  info.push_back(server_to_client ? 1 : 0);
  const ceph_le64 t{period};
  info.append(reinterpret_cast<const char*>(&t), sizeof(t));

  hkdf(key_len > AES128GCM_KEY_LEN ? EVP_sha384() : EVP_sha256(),
       {reinterpret_cast<const char*>(key), key_len}, salt, info,
       next, key_len);
  ::memcpy(key, next, key_len);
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
  if (auth_meta.connection_secret.length() <
      cipher.key_len + 2 * sizeof(nonce_t)) {
    throw CryptoError("connection secret too short");
  }
  const char* secbuf = auth_meta.connection_secret.c_str();

  key_t rx_key{};
  ::memcpy(rx_key.data(), secbuf, cipher.key_len);
  key_t tx_key = rx_key;
  auto wipe_keys = make_scope_guard([&] {
    zeroize_for_security(rx_key.data(), rx_key.size());
    zeroize_for_security(tx_key.data(), tx_key.size());
  });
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

  return {
    std::make_unique<AESGCM_OnWireRxHandler>(
      cipher, rx_key, crossed ? tx_nonce : rx_nonce, new_nonce_format,
      rx_server_to_client),
    std::make_unique<AESGCM_OnWireTxHandler>(
      cct, cipher, tx_key, crossed ? rx_nonce : tx_nonce, new_nonce_format,
      tx_server_to_client)
  };
}

void KeyExchange::evp_pkey_deleter::operator()(::evp_pkey_st* p) const
{
  EVP_PKEY_free(p);
}

namespace {

// The key exchange groups.  OpenSSL implements each of them as one KEM,
// which also knows the sizes of its keys, ciphertexts and shared secrets.
struct kex_group_t {
  std::uint16_t id;
  const char* option_name;  // in ms_pfs_groups
  const char* name;         // of the KEM in OpenSSL, and in logs and dumps
  // whether the ETSI TS 103 744 parameter set has SHA-384 (else SHA-256);
  // without a parameter set the connection mode decides
  std::optional<bool> sha384;
};

constexpr kex_group_t KEX_GROUPS[] = {
  {KeyExchange::GROUP_MLKEM1024, "mlkem1024", "ML-KEM-1024", std::nullopt},
  {KeyExchange::GROUP_SECP384R1MLKEM1024, "secp384r1mlkem1024",
   "SecP384r1MLKEM1024", true},
  {KeyExchange::GROUP_SECP256R1MLKEM768, "secp256r1mlkem768",
   "SecP256r1MLKEM768", false},
};

const kex_group_t* find_group(std::uint16_t id)
{
  for (const auto& g : KEX_GROUPS) {
    if (g.id == id) {
      return &g;
    }
  }
  return nullptr;
}

#if OPENSSL_VERSION_NUMBER >= 0x30500000L
#define HAVE_MLKEM 1

using pkey_ctx_ptr =
  std::unique_ptr<EVP_PKEY_CTX, decltype(&::EVP_PKEY_CTX_free)>;

pkey_ctx_ptr make_pkey_ctx(EVP_PKEY* pkey)
{
  return pkey_ctx_ptr(EVP_PKEY_CTX_new(pkey, nullptr), EVP_PKEY_CTX_free);
}

pkey_ctx_ptr make_pkey_ctx(const char* name)
{
  return pkey_ctx_ptr(EVP_PKEY_CTX_new_from_name(nullptr, name, nullptr),
                      EVP_PKEY_CTX_free);
}
#endif

} // anonymous namespace

const char* KeyExchange::group_name(std::uint16_t group)
{
  const kex_group_t* g = find_group(group);
  return g ? g->name : "none";
}

std::uint16_t KeyExchange::group_from_ms_pfs_group_name(std::string_view name)
{
  for (const auto& g : KEX_GROUPS) {
    if (name == g.option_name) {
      return g.id;
    }
  }
  return GROUP_NONE;
}

bool KeyExchange::uses_sha384(std::uint16_t group, bool aes256)
{
  const kex_group_t* g = find_group(group);
  return g ? g->sha384.value_or(aes256) : aes256;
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
    if (ok) {
      // the shared secret is no use without the KDF
      const std::string psk(64, 's');
      std::string client_secret = psk;
      std::string server_secret = psk;
      client.derive(&client_secret, true);
      server.derive(&server_secret, true);
      ok = client_secret == server_secret && client_secret != psk;
    }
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
  // one result per group: they do not all have to be available.  Only a
  // success is final, a failure may be for lack of memory.
  static std::atomic<bool> supported[std::size(KEX_GROUPS)];

  const kex_group_t* g = find_group(group);
  if (!g) {
    return false;
  }
  auto& ok = supported[g - KEX_GROUPS];
  if (!ok && self_test(group)) {
    ok = true;
  }
  return ok;
}

std::vector<std::uint16_t> KeyExchange::get_supported_groups()
{
  std::vector<std::uint16_t> groups;
  for (const auto& g : KEX_GROUPS) {
    if (is_group_supported(g.id)) {
      groups.push_back(g.id);
    }
  }
  return groups;
}

KeyExchange::KeyExchange(std::uint16_t group, bool is_client)
  : group(group), is_client(is_client)
{
}

KeyExchange::~KeyExchange()
{
  zeroize_for_security(z, sizeof(z));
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
  const std::string name = group_name(group);
  auto pctx = make_pkey_ctx(name.c_str());
  EVP_PKEY* p = nullptr;
  if (!pctx || EVP_PKEY_keygen_init(pctx.get()) != 1 ||
      EVP_PKEY_keygen(pctx.get(), &p) != 1) {
    throw_openssl_error(name + " keygen failed");
  }
  mlkem_key.reset(p);
  // for the hybrids the uncompressed EC point followed by the ML-KEM
  // encapsulation key
  unsigned char* pub = nullptr;
  const std::size_t len =
    EVP_PKEY_get1_encoded_public_key(mlkem_key.get(), &pub);
  const auto free_pub = [](unsigned char* b) { OPENSSL_free(b); };
  std::unique_ptr<unsigned char, decltype(free_pub)> guard(pub, free_pub);
  if (!pub || len == 0) {
    throw_openssl_error(name + " get public key failed");
  }
  set_key_share(pub, len);
#else
  throw std::runtime_error("ML-KEM is not supported");
#endif
}

bool KeyExchange::answer_kem(const unsigned char* client_pub,
                             std::size_t len)
{
#ifdef HAVE_MLKEM
  client_key.assign(reinterpret_cast<const char*>(client_pub), len);
  // the import checks the length, the EC point and the ML-KEM public key
  auto fctx = make_pkey_ctx(group_name(group));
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
  // without output buffers this returns the lengths
  std::size_t ct_len = 0;
  std::size_t ss_len = 0;
  if (!ectx || EVP_PKEY_encapsulate_init(ectx.get(), nullptr) != 1 ||
      EVP_PKEY_encapsulate(ectx.get(), nullptr, &ct_len,
                           nullptr, &ss_len) != 1 ||
      ss_len == 0 || ss_len > sizeof(z)) {
    return false;
  }
  std::string ct(ct_len, '\0');
  auto* const out = reinterpret_cast<unsigned char*>(ct.data());
  if (EVP_PKEY_encapsulate(ectx.get(), out, &ct_len, z, &ss_len) != 1 ||
      ct_len != ct.size()) {
    zeroize_for_security(z, sizeof(z));
    return false;
  }
  z_len = ss_len;
  set_key_share(out, ct_len);
  return true;
#else
  return false;
#endif
}

bool KeyExchange::decaps_kem(const unsigned char* ct, std::size_t len)
{
#ifdef HAVE_MLKEM
  // for the hybrids the ECDH secret || the ML-KEM secret; a ciphertext of
  // the wrong length and a bad EC point fail, a bad ML-KEM ciphertext
  // gives a pseudorandom secret (implicit rejection) and the connection
  // then fails the signature check
  auto dctx = make_pkey_ctx(mlkem_key.get());
  std::size_t ss_len = 0;
  if (!dctx || EVP_PKEY_decapsulate_init(dctx.get(), nullptr) != 1 ||
      EVP_PKEY_decapsulate(dctx.get(), nullptr, &ss_len, ct, len) != 1 ||
      ss_len == 0 || ss_len > sizeof(z)) {
    return false;
  }
  if (EVP_PKEY_decapsulate(dctx.get(), z, &ss_len, ct, len) != 1) {
    zeroize_for_security(z, sizeof(z));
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
  if (!is_client || z_len ||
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
  // the private key is no longer needed
  mlkem_key.reset();
  return true;
}

void KeyExchange::catkdf(bool sha384, std::string_view psk,
                         std::string_view secrets, std::string_view ma,
                         std::string_view mb, std::string_view info,
                         std::string_view label, unsigned char* out,
                         std::size_t out_len)
{
  const EVP_MD* md = sha384 ? EVP_sha384() : EVP_sha256();

  // context = f(info, MA, MB) with the concatenate-and-hash function:
  // H(len(info) || info || len(MA) || MA || len(MB) || MB), the lengths
  // as 32-bit big-endian integers
  unsigned char context[EVP_MAX_MD_SIZE];
  unsigned int context_len = 0;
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
    if (!ok || EVP_DigestFinal_ex(ctx.get(), context, &context_len) != 1) {
      throw_openssl_error("CatKDF context hash failed");
    }
  }

  // HKDF with secret = psk || k1 || k2, salt = label and info = context;
  // one allocation, so that the wipe leaves no other copy of the secret
  std::string secret;
  secret.reserve(psk.size() + secrets.size());
  secret.append(psk).append(secrets);
  try {
    hkdf(md, secret, label,
         {reinterpret_cast<const char*>(context), context_len}, out, out_len);
  } catch (...) {
    zeroize_for_security(secret.data(), secret.size());
    throw;
  }
  zeroize_for_security(secret.data(), secret.size());
}

void KeyExchange::derive(std::string* connection_secret, bool aes256)
{
  static constexpr std::string_view info_label{"ceph msgr2 key share"};

  if (z_len == 0) {
    throw std::logic_error("KeyExchange::derive without a shared secret");
  }
  const bool sha384 = uses_sha384(group, aes256);
  const std::size_t hash_len =
    EVP_MD_get_size(sha384 ? EVP_sha384() : EVP_sha256());
  if (connection_secret->size() < hash_len) {
    // the peer decides about it: see CephxClientHandler::handle_response()
    throw CryptoError("connection secret too short");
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
    zeroize_for_security(okm.data(), okm.size());
    zeroize_for_security(z, sizeof(z));
    z_len = 0;
    throw;
  }
  zeroize_for_security(z, sizeof(z));
  z_len = 0;

  zeroize_for_security(connection_secret->data(), connection_secret->size());
  connection_secret->swap(okm);
}

} // namespace ceph::crypto::onwire
