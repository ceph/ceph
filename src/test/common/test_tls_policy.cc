// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include "common/TlsOpenSSL.h"
#include "common/TlsPolicy.h"
#include "common/config_proxy.h"
#include "global/global_context.h"

namespace {

struct PKeyDeleter {
  void operator()(EVP_PKEY* p) const { EVP_PKEY_free(p); }
};
struct X509Deleter {
  void operator()(X509* x) const { X509_free(x); }
};
struct SslCtxDeleter {
  void operator()(SSL_CTX* c) const { SSL_CTX_free(c); }
};
struct SslDeleter {
  void operator()(SSL* s) const { SSL_free(s); }
};

using UniquePKey = std::unique_ptr<EVP_PKEY, PKeyDeleter>;
using UniqueX509 = std::unique_ptr<X509, X509Deleter>;
using UniqueSslCtx = std::unique_ptr<SSL_CTX, SslCtxDeleter>;
using UniqueSsl = std::unique_ptr<SSL, SslDeleter>;

struct EphemeralCert {
  UniquePKey key;
  UniqueX509 cert;
};

EphemeralCert make_self_signed_cert(int curve_nid)
{
  EVP_PKEY_CTX* pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
  EXPECT_NE(pctx, nullptr);
  EXPECT_EQ(EVP_PKEY_keygen_init(pctx), 1);
  EXPECT_EQ(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx, curve_nid), 1);
  EVP_PKEY* raw_key = nullptr;
  EXPECT_EQ(EVP_PKEY_keygen(pctx, &raw_key), 1);
  EVP_PKEY_CTX_free(pctx);
  UniquePKey key(raw_key);

  UniqueX509 cert(X509_new());
  EXPECT_NE(cert.get(), nullptr);
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
  X509_gmtime_adj(X509_get_notBefore(cert.get()), -60);
  X509_gmtime_adj(X509_get_notAfter(cert.get()), 86400);
  X509_set_pubkey(cert.get(), key.get());

  X509_NAME* name = X509_NAME_new();
  EXPECT_NE(name, nullptr);
  X509_NAME_add_entry_by_txt(
      name, "CN", MBSTRING_ASC,
      reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
  X509_set_subject_name(cert.get(), name);
  X509_set_issuer_name(cert.get(), name);
  X509_NAME_free(name);

  const EVP_MD* md = (curve_nid == NID_X9_62_prime256v1) ? EVP_sha256() : EVP_sha384();
  EXPECT_GT(X509_sign(cert.get(), key.get(), md), 0);
  return {std::move(key), std::move(cert)};
}

UniqueSslCtx make_server_ctx(const EphemeralCert& cred)
{
  UniqueSslCtx ctx(SSL_CTX_new(TLS_server_method()));
  EXPECT_NE(ctx.get(), nullptr);
  EXPECT_EQ(SSL_CTX_use_certificate(ctx.get(), cred.cert.get()), 1);
  EXPECT_EQ(SSL_CTX_use_PrivateKey(ctx.get(), cred.key.get()), 1);
  return ctx;
}

UniqueSslCtx make_client_ctx(int min_proto,
                             int max_proto,
                             const char* groups = nullptr,
                             const char* ciphersuites = nullptr)
{
  UniqueSslCtx ctx(SSL_CTX_new(TLS_client_method()));
  EXPECT_NE(ctx.get(), nullptr);
  if (min_proto != 0) {
    EXPECT_EQ(SSL_CTX_set_min_proto_version(ctx.get(), min_proto), 1);
  }
  if (max_proto != 0) {
    EXPECT_EQ(SSL_CTX_set_max_proto_version(ctx.get(), max_proto), 1);
  }
  if (groups) {
    EXPECT_EQ(SSL_CTX_set1_groups_list(ctx.get(), groups), 1);
  }
  if (ciphersuites) {
    EXPECT_EQ(SSL_CTX_set_ciphersuites(ctx.get(), ciphersuites), 1);
  }
  return ctx;
}

bool do_tls_handshake(SSL_CTX* server_ctx,
                      SSL_CTX* client_ctx,
                      std::string* negotiated_group = nullptr)
{
  BIO* c_bio = nullptr;
  BIO* s_bio = nullptr;
  if (BIO_new_bio_pair(&c_bio, 0, &s_bio, 0) != 1) {
    return false;
  }

  UniqueSsl client(SSL_new(client_ctx));
  UniqueSsl server(SSL_new(server_ctx));
  if (!client || !server) {
    BIO_free(c_bio);
    BIO_free(s_bio);
    return false;
  }

  SSL_set_bio(client.get(), c_bio, c_bio);
  SSL_set_bio(server.get(), s_bio, s_bio);
  SSL_set_connect_state(client.get());
  SSL_set_accept_state(server.get());

  for (int iter = 0; iter < 64; ++iter) {
    bool c_done = SSL_is_init_finished(client.get()) != 0;
    bool s_done = SSL_is_init_finished(server.get()) != 0;
    if (c_done && s_done) {
      if (negotiated_group) {
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
        int gid = SSL_get_negotiated_group(server.get());
        const char* name = gid ? SSL_group_to_name(server.get(), gid) : nullptr;
        *negotiated_group = name ? name : "";
#else
        negotiated_group->clear();
#endif
      }
      return true;
    }
    if (!c_done) {
      int r = SSL_do_handshake(client.get());
      if (r <= 0) {
        int e = SSL_get_error(client.get(), r);
        if (e != SSL_ERROR_WANT_READ && e != SSL_ERROR_WANT_WRITE) {
          return false;
        }
      }
    }
    if (!s_done) {
      int r = SSL_do_handshake(server.get());
      if (r <= 0) {
        int e = SSL_get_error(server.get(), r);
        if (e != SSL_ERROR_WANT_READ && e != SSL_ERROR_WANT_WRITE) {
          return false;
        }
      }
    }
  }
  return false;
}

} // namespace

TEST(TlsPolicy, NamedProfilesResolveCorrectly)
{
  ceph::tls::Policy p;
  ASSERT_TRUE(ceph::tls::resolve_named_profile("default", p));
  EXPECT_TRUE(p.valid);
  EXPECT_TRUE(p.empty());
  EXPECT_EQ(p.profile, "default");

  ASSERT_TRUE(ceph::tls::resolve_named_profile("", p));
  EXPECT_TRUE(p.valid);
  EXPECT_TRUE(p.empty());
  EXPECT_EQ(p.profile, "default");

  ASSERT_TRUE(ceph::tls::resolve_named_profile("pq-hybrid", p));
  EXPECT_TRUE(p.valid);
  EXPECT_EQ(p.profile, "pq-hybrid");
  EXPECT_TRUE(p.min_version.empty());
  EXPECT_EQ(p.groups, "X25519MLKEM768:SecP384r1MLKEM1024:X25519:secp384r1");
  EXPECT_TRUE(p.ciphersuites.empty());
  EXPECT_TRUE(p.ciphers.empty());
  EXPECT_TRUE(p.sigalgs.empty());

  ASSERT_TRUE(ceph::tls::resolve_named_profile("fips-140-3", p));
  EXPECT_TRUE(p.valid);
  EXPECT_EQ(p.min_version, "TLSv1.2");
  EXPECT_EQ(p.groups, "secp384r1:prime256v1");
  EXPECT_EQ(p.ciphersuites, "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256");
  EXPECT_FALSE(p.ciphers.empty());
  EXPECT_FALSE(p.sigalgs.empty());

  ASSERT_TRUE(ceph::tls::resolve_named_profile("cnsa-2.0-transitional", p));
  EXPECT_TRUE(p.valid);
  EXPECT_EQ(p.min_version, "TLSv1.3");
  EXPECT_EQ(p.groups, "MLKEM1024:SecP384r1MLKEM1024");
  EXPECT_EQ(p.ciphersuites, "TLS_AES_256_GCM_SHA384");
  EXPECT_NE(p.sigalgs.find("mldsa87"), std::string::npos);
  EXPECT_NE(p.sigalgs.find("ecdsa_secp384r1_sha384"), std::string::npos);

  ASSERT_TRUE(ceph::tls::resolve_named_profile("cnsa-2.0", p));
  EXPECT_TRUE(p.valid);
  EXPECT_EQ(p.min_version, "TLSv1.3");
  EXPECT_EQ(p.groups, "MLKEM1024");
  EXPECT_EQ(p.ciphersuites, "TLS_AES_256_GCM_SHA384");
  EXPECT_EQ(p.sigalgs, "mldsa87");

  EXPECT_FALSE(ceph::tls::resolve_named_profile("unknown-profile", p));
  EXPECT_FALSE(p.valid);
}

TEST(TlsPolicy, StrictCustomGatingInConfig)
{
  ConfigProxy conf{false};

  // Under default profile, individual tls_* options are ignored.
  ASSERT_EQ(conf.set_val("security_profile", "default"), 0);
  ASSERT_EQ(conf.set_val("tls_groups", "secp384r1"), 0);
  ASSERT_EQ(conf.set_val("tls_min_version", "TLSv1.3"), 0);
  conf.apply_changes(nullptr);
  auto p_default = ceph::tls::resolve_policy(conf);
  EXPECT_TRUE(p_default.valid);
  EXPECT_TRUE(p_default.empty());

  // Under pq-hybrid, individual tls_* options are ignored (profile is authoritative).
  ASSERT_EQ(conf.set_val("security_profile", "pq-hybrid"), 0);
  conf.apply_changes(nullptr);
  auto p_pq = ceph::tls::resolve_policy(conf);
  EXPECT_TRUE(p_pq.valid);
  EXPECT_EQ(p_pq.profile, "pq-hybrid");
  EXPECT_EQ(p_pq.groups, "X25519MLKEM768:SecP384r1MLKEM1024:X25519:secp384r1");
  EXPECT_TRUE(p_pq.min_version.empty());

  // Under fips-140-3, individual tls_* options are ignored (profile is authoritative).
  ASSERT_EQ(conf.set_val("security_profile", "fips-140-3"), 0);
  conf.apply_changes(nullptr);
  auto p_fips = ceph::tls::resolve_policy(conf);
  EXPECT_TRUE(p_fips.valid);
  EXPECT_EQ(p_fips.profile, "fips-140-3");
  EXPECT_EQ(p_fips.groups, "secp384r1:prime256v1");
  EXPECT_EQ(p_fips.min_version, "TLSv1.2");

  // Under custom, individual tls_* options take effect.
  ASSERT_EQ(conf.set_val("security_profile", "custom"), 0);
  ASSERT_EQ(conf.set_val("tls_ciphersuites", "TLS_AES_256_GCM_SHA384"), 0);
  ASSERT_EQ(conf.set_val("tls_sigalgs", "ecdsa_secp384r1_sha384"), 0);
  conf.apply_changes(nullptr);
  auto p_custom = ceph::tls::resolve_policy(conf);
  EXPECT_TRUE(p_custom.valid);
  EXPECT_EQ(p_custom.profile, "custom");
  EXPECT_EQ(p_custom.groups, "secp384r1");
  EXPECT_EQ(p_custom.min_version, "TLSv1.3");
  EXPECT_EQ(p_custom.ciphersuites, "TLS_AES_256_GCM_SHA384");
  EXPECT_EQ(p_custom.sigalgs, "ecdsa_secp384r1_sha384");
}

TEST(TlsOpenSSL, DirectContextEnforcementForFipsAndCustom)
{
  EphemeralCert cred_p384 = make_self_signed_cert(NID_secp384r1);
  EphemeralCert cred_p256 = make_self_signed_cert(NID_X9_62_prime256v1);

  // FIPS 140-3 profile rejects X25519 and ChaCha20, accepts P-384 + AES-256-GCM.
  ceph::tls::Policy fips;
  ASSERT_TRUE(ceph::tls::resolve_named_profile("fips-140-3", fips));
  {
    auto srv = make_server_ctx(cred_p384);
    std::string err;
    ASSERT_TRUE(ceph::tls::apply_openssl_policy(srv.get(), fips, &err)) << err;

    auto cli_ok = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                  "secp384r1", "TLS_AES_256_GCM_SHA384");
    auto cli_x25519 = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                      "X25519", "TLS_AES_256_GCM_SHA384");
    auto cli_chacha = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                      "secp384r1", "TLS_CHACHA20_POLY1305_SHA256");
    EXPECT_TRUE(do_tls_handshake(srv.get(), cli_ok.get()));
    EXPECT_FALSE(do_tls_handshake(srv.get(), cli_x25519.get()));
    EXPECT_FALSE(do_tls_handshake(srv.get(), cli_chacha.get()));
  }

  // Invalid policy fails closed.
  {
    auto srv = make_server_ctx(cred_p256);
    ceph::tls::Policy invalid;
    invalid.profile = "bogus";
    invalid.valid = false;
    std::string err;
    EXPECT_FALSE(ceph::tls::apply_openssl_policy(srv.get(), invalid, &err));
    EXPECT_NE(err.find("bogus"), std::string::npos);
  }
}

TEST(TlsOpenSSL, PqHybridProfile)
{
  EphemeralCert cred_p384 = make_self_signed_cert(NID_secp384r1);
  ceph::tls::Policy pq;
  ASSERT_TRUE(ceph::tls::resolve_named_profile("pq-hybrid", pq));

  auto srv = make_server_ctx(cred_p384);
  std::string err;
  if (OpenSSL_version_num() >= 0x30500000L) {
    ASSERT_TRUE(ceph::tls::apply_openssl_policy(srv.get(), pq, &err)) << err;

    // Hybrid PQ clients negotiate ML-KEM hybrid groups.
    auto cli_x25519_mlkem = make_client_ctx(
        TLS1_3_VERSION, TLS1_3_VERSION, "X25519MLKEM768:X25519:secp384r1");
    std::string group;
    ASSERT_TRUE(do_tls_handshake(srv.get(), cli_x25519_mlkem.get(), &group));
    EXPECT_EQ(group, "X25519MLKEM768");

    auto cli_p384_mlkem = make_client_ctx(
        TLS1_3_VERSION, TLS1_3_VERSION, "SecP384r1MLKEM1024");
    group.clear();
    ASSERT_TRUE(do_tls_handshake(srv.get(), cli_p384_mlkem.get(), &group));
    EXPECT_EQ(group, "SecP384r1MLKEM1024");

    // Classical clients fall back to X25519 or secp384r1.
    auto cli_x25519 = make_client_ctx(
        TLS1_3_VERSION, TLS1_3_VERSION, "X25519");
    group.clear();
    ASSERT_TRUE(do_tls_handshake(srv.get(), cli_x25519.get(), &group));
    EXPECT_TRUE(group == "x25519" || group == "X25519") << group;

    auto cli_p384 = make_client_ctx(
        TLS1_3_VERSION, TLS1_3_VERSION, "secp384r1");
    group.clear();
    ASSERT_TRUE(do_tls_handshake(srv.get(), cli_p384.get(), &group));
    EXPECT_EQ(group, "secp384r1");

    // P-256-only clients are rejected (pq-hybrid excludes P-256 curves).
    auto cli_p256 = make_client_ctx(
        TLS1_3_VERSION, TLS1_3_VERSION, "secp256r1");
    EXPECT_FALSE(do_tls_handshake(srv.get(), cli_p256.get()));

    // When host defaults permit TLS 1.2, classical fallback works while P-256 stays rejected.
    int host_min = SSL_CTX_get_min_proto_version(srv.get());
    if (host_min == 0 || host_min <= TLS1_2_VERSION) {
      auto cli_tls12_p384 = make_client_ctx(
          TLS1_2_VERSION, TLS1_2_VERSION, "secp384r1");
      auto cli_tls12_p256 = make_client_ctx(
          TLS1_2_VERSION, TLS1_2_VERSION, "secp256r1");
      EXPECT_TRUE(do_tls_handshake(srv.get(), cli_tls12_p384.get()));
      EXPECT_FALSE(do_tls_handshake(srv.get(), cli_tls12_p256.get()));
    }
  } else {
    // OpenSSL < 3.5 fails closed rather than silently serving classical-only.
    EXPECT_FALSE(ceph::tls::apply_openssl_policy(srv.get(), pq, &err));
    EXPECT_NE(err.find("tls_groups"), std::string::npos);
  }
}

TEST(TlsOpenSSL, SystemDefaultPolicyApplyRejectAndRestore)
{
  EphemeralCert cred_p384 = make_self_signed_cert(NID_secp384r1);
  EphemeralCert cred_p256 = make_self_signed_cert(NID_X9_62_prime256v1);

  // Empty no-op before first apply.
  std::string err;
  EXPECT_TRUE(ceph::tls::apply_openssl_system_default_policy(nullptr, ceph::tls::Policy{}, &err));
  EXPECT_TRUE(err.empty());

  UniqueSslCtx baseline_ctx(SSL_CTX_new(TLS_method()));
  ASSERT_NE(baseline_ctx.get(), nullptr);
  int baseline_ciphers = sk_SSL_CIPHER_num(SSL_CTX_get_ciphers(baseline_ctx.get()));
  ASSERT_GT(baseline_ciphers, 0);

  // Rejects invalid control characters and invalid values.
  ceph::tls::Policy bad_ctrl{"custom", "", "secp384r1\nMinProtocol = TLSv1", "", "", ""};
  EXPECT_FALSE(ceph::tls::apply_openssl_system_default_policy(nullptr, bad_ctrl, &err));
  EXPECT_FALSE(err.empty());

  // Apply strict custom policy (all axes).
  ceph::tls::Policy strict_custom{
    "custom", "TLSv1.3", "secp384r1", "TLS_AES_256_GCM_SHA384", "", "ecdsa_secp384r1_sha384"
  };
  err.clear();
  ASSERT_TRUE(ceph::tls::apply_openssl_system_default_policy(nullptr, strict_custom, &err)) << err;
  {
    auto srv_p384 = make_server_ctx(cred_p384);
    auto srv_p256 = make_server_ctx(cred_p256);
    auto cli_ok = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                  "secp384r1", "TLS_AES_256_GCM_SHA384");
    auto cli_bad_group = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                         "prime256v1", "TLS_AES_256_GCM_SHA384");
    auto cli_bad_cipher = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                          "secp384r1", "TLS_AES_128_GCM_SHA256");
    auto cli_tls12 = make_client_ctx(TLS1_2_VERSION, TLS1_2_VERSION, "secp384r1");

    EXPECT_TRUE(do_tls_handshake(srv_p384.get(), cli_ok.get()));
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_bad_group.get()));
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_bad_cipher.get()));
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_tls12.get()));
    EXPECT_FALSE(do_tls_handshake(srv_p256.get(), cli_ok.get()));
  }

  // Invalid update leaves active policy untouched.
  ceph::tls::Policy bad_sig{"custom", "TLSv1.3", "secp384r1", "TLS_AES_256_GCM_SHA384", "", "not_a_sigalg"};
  err.clear();
  EXPECT_FALSE(ceph::tls::apply_openssl_system_default_policy(nullptr, bad_sig, &err));
  {
    auto srv_p384 = make_server_ctx(cred_p384);
    auto cli_bad_cipher = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                          "secp384r1", "TLS_AES_128_GCM_SHA256");
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_bad_cipher.get()));
  }

  // pq-hybrid via system_default enforces ML-KEM hybrid / excludes P-256 on OpenSSL 3.5+
  // and fails closed on OpenSSL < 3.5 without disturbing the active policy.
  ceph::tls::Policy pq;
  ASSERT_TRUE(ceph::tls::resolve_named_profile("pq-hybrid", pq));
  err.clear();
  if (OpenSSL_version_num() >= 0x30500000L) {
    ASSERT_TRUE(ceph::tls::apply_openssl_system_default_policy(nullptr, pq, &err)) << err;
    auto srv_p384 = make_server_ctx(cred_p384);
    auto cli_mlkem = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION, "X25519MLKEM768");
    auto cli_p256 = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION, "secp256r1");
    std::string group;
    ASSERT_TRUE(do_tls_handshake(srv_p384.get(), cli_mlkem.get(), &group));
    EXPECT_EQ(group, "X25519MLKEM768");
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_p256.get()));
  } else {
    EXPECT_FALSE(ceph::tls::apply_openssl_system_default_policy(nullptr, pq, &err));
    EXPECT_NE(err.find("tls_groups"), std::string::npos);
    auto srv_p384 = make_server_ctx(cred_p384);
    auto cli_bad_cipher = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                          "secp384r1", "TLS_AES_128_GCM_SHA256");
    EXPECT_FALSE(do_tls_handshake(srv_p384.get(), cli_bad_cipher.get()));
  }

  // Clear back to default -> restores host baseline cipher policy.
  err.clear();
  ASSERT_TRUE(ceph::tls::apply_openssl_system_default_policy(nullptr, ceph::tls::Policy{}, &err)) << err;
  {
    auto srv_p384 = make_server_ctx(cred_p384);
    auto srv_p256 = make_server_ctx(cred_p256);
    auto cli_128 = make_client_ctx(TLS1_3_VERSION, TLS1_3_VERSION,
                                   "prime256v1", "TLS_AES_128_GCM_SHA256");
    auto cli_tls12 = make_client_ctx(TLS1_2_VERSION, TLS1_2_VERSION, "secp384r1");
    EXPECT_TRUE(do_tls_handshake(srv_p384.get(), cli_128.get()));
    EXPECT_TRUE(do_tls_handshake(srv_p256.get(), cli_128.get()));
    EXPECT_TRUE(do_tls_handshake(srv_p384.get(), cli_tls12.get()));
    EXPECT_EQ(sk_SSL_CIPHER_num(SSL_CTX_get_ciphers(srv_p384.get())), baseline_ciphers);
  }
}
