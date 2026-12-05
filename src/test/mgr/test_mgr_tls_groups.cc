// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include "mgr/MgrTlsGroups.h"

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

EphemeralCert make_self_signed_cert()
{
  EVP_PKEY_CTX* pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
  EXPECT_NE(pctx, nullptr);
  EXPECT_EQ(EVP_PKEY_keygen_init(pctx), 1);
  EXPECT_EQ(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx, NID_X9_62_prime256v1), 1);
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

  EXPECT_GT(X509_sign(cert.get(), key.get(), EVP_sha256()), 0);
  return {std::move(key), std::move(cert)};
}

UniqueSslCtx make_server_ctx(const EphemeralCert& cred)
{
  UniqueSslCtx ctx(SSL_CTX_new(TLS_server_method()));
  EXPECT_NE(ctx.get(), nullptr);
  EXPECT_EQ(SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION), 1);
  EXPECT_EQ(SSL_CTX_use_certificate(ctx.get(), cred.cert.get()), 1);
  EXPECT_EQ(SSL_CTX_use_PrivateKey(ctx.get(), cred.key.get()), 1);
  return ctx;
}

UniqueSslCtx make_client_ctx(const char* groups)
{
  UniqueSslCtx ctx(SSL_CTX_new(TLS_client_method()));
  EXPECT_NE(ctx.get(), nullptr);
  EXPECT_EQ(SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION), 1);
  EXPECT_EQ(SSL_CTX_set1_groups_list(ctx.get(), groups), 1);
  return ctx;
}

bool do_tls13_handshake(SSL_CTX* server_ctx, SSL_CTX* client_ctx)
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

TEST(MgrTlsGroups, EmptyNoOpBeforeFirstApply)
{
  std::string err;
  EXPECT_TRUE(apply_mgr_tls_groups(nullptr, "", &err));
  EXPECT_TRUE(err.empty());
}

TEST(MgrTlsGroups, RejectsInvalidAndControlChars)
{
  std::string err;
  EXPECT_FALSE(apply_mgr_tls_groups(nullptr, "not_a_valid_tls_group", &err));
  EXPECT_NE(err.find("not_a_valid_tls_group"), std::string::npos);

  err.clear();
  EXPECT_FALSE(apply_mgr_tls_groups(nullptr, "secp384r1\nMinProtocol = TLSv1", &err));
  EXPECT_FALSE(err.empty());

  err.clear();
  std::string with_nul = "secp384r1";
  with_nul.push_back('\0');
  with_nul += "extra";
  EXPECT_FALSE(apply_mgr_tls_groups(nullptr, with_nul, &err));
  EXPECT_FALSE(err.empty());
}

TEST(MgrTlsGroups, EnforcesGroupsAndRestoresDefault)
{
  EphemeralCert cred = make_self_signed_cert();

  // Baseline cipher count before modifying OpenSSL system_default.
  UniqueSslCtx baseline_ctx(SSL_CTX_new(TLS_method()));
  ASSERT_NE(baseline_ctx.get(), nullptr);
  int baseline_ciphers = sk_SSL_CIPHER_num(SSL_CTX_get_ciphers(baseline_ctx.get()));
  ASSERT_GT(baseline_ciphers, 0);

  // Restrict process-wide groups to secp384r1.
  std::string err;
  ASSERT_TRUE(apply_mgr_tls_groups(nullptr, "secp384r1", &err)) << err;
  {
    auto srv = make_server_ctx(cred);
    auto cli_384 = make_client_ctx("secp384r1");
    auto cli_256 = make_client_ctx("prime256v1");
    EXPECT_TRUE(do_tls13_handshake(srv.get(), cli_384.get()));
    EXPECT_FALSE(do_tls13_handshake(srv.get(), cli_256.get()));
  }

  // Invalid group list must fail without clobbering active secp384r1 setting.
  err.clear();
  EXPECT_FALSE(apply_mgr_tls_groups(nullptr, "not_a_valid_tls_group", &err));
  EXPECT_FALSE(err.empty());
  {
    auto srv = make_server_ctx(cred);
    auto cli_384 = make_client_ctx("secp384r1");
    auto cli_256 = make_client_ctx("prime256v1");
    EXPECT_TRUE(do_tls13_handshake(srv.get(), cli_384.get()));
    EXPECT_FALSE(do_tls13_handshake(srv.get(), cli_256.get()));
  }

  // Switch live to prime256v1.
  err.clear();
  ASSERT_TRUE(apply_mgr_tls_groups(nullptr, "prime256v1", &err)) << err;
  {
    auto srv = make_server_ctx(cred);
    auto cli_384 = make_client_ctx("secp384r1");
    auto cli_256 = make_client_ctx("prime256v1");
    EXPECT_FALSE(do_tls13_handshake(srv.get(), cli_384.get()));
    EXPECT_TRUE(do_tls13_handshake(srv.get(), cli_256.get()));
  }

  // Clear back to empty string -> restores default groups & preserves cipher policy.
  err.clear();
  ASSERT_TRUE(apply_mgr_tls_groups(nullptr, "", &err)) << err;
  {
    auto srv = make_server_ctx(cred);
    auto cli_384 = make_client_ctx("secp384r1");
    auto cli_256 = make_client_ctx("prime256v1");
    EXPECT_TRUE(do_tls13_handshake(srv.get(), cli_384.get()));
    EXPECT_TRUE(do_tls13_handshake(srv.get(), cli_256.get()));
    EXPECT_EQ(sk_SSL_CIPHER_num(SSL_CTX_get_ciphers(srv.get())), baseline_ciphers);
  }
}
