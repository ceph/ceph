// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */
#include "rgw_rados.h"
#include "rgw_http_client.h"
#include "global/global_init.h"
#include "common/ceph_argparse.h"
#include <unistd.h>
#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/write.hpp>
#include <atomic>
#include <thread>
#include <gtest/gtest.h>

using namespace std;

namespace {
  using tcp = boost::asio::ip::tcp;

  // if we have a racing where another thread manages to bind and listen the
  // port picked by this acceptor, try again.
  static constexpr int MAX_BIND_RETRIES = 60;

  tcp::acceptor try_bind(boost::asio::io_context& ioctx) {
    using tcp = boost::asio::ip::tcp;
    tcp::endpoint endpoint(tcp::v4(), 0);
    tcp::acceptor acceptor(ioctx);
    acceptor.open(endpoint.protocol());
    for (int retries = 0;; retries++) {
      try {
	acceptor.bind(endpoint);
	// yay!
	break;
      } catch (const boost::system::system_error& e) {
	if (retries == MAX_BIND_RETRIES) {
	  throw;
	}
	if (e.code() != boost::system::errc::address_in_use) {
	  throw;
	}
      }
      // backoff a little bit
      sleep(1);
    }
    return acceptor;
  }

#if LIBCURL_VERSION_NUM >= 0x074900
  struct EphemeralCert {
    EVP_PKEY* pkey{nullptr};
    X509* cert{nullptr};

    EphemeralCert() {
      EVP_PKEY_CTX* pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
      ceph_assert(pctx);
      ceph_assert(EVP_PKEY_keygen_init(pctx) == 1);
      ceph_assert(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx, NID_secp384r1) == 1);
      ceph_assert(EVP_PKEY_keygen(pctx, &pkey) == 1);
      EVP_PKEY_CTX_free(pctx);

      cert = X509_new();
      ceph_assert(cert);
      ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
      X509_gmtime_adj(X509_get_notBefore(cert), 0);
      X509_gmtime_adj(X509_get_notAfter(cert), 3600);
      X509_set_pubkey(cert, pkey);
      X509_NAME* name = X509_NAME_new();
      ceph_assert(name);
      X509_NAME_add_entry_by_txt(
          name, "CN", MBSTRING_ASC,
          reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
      ceph_assert(X509_set_subject_name(cert, name) == 1);
      ceph_assert(X509_set_issuer_name(cert, name) == 1);
      X509_NAME_free(name);
      ceph_assert(X509_sign(cert, pkey, EVP_sha384()) > 0);
    }

    ~EphemeralCert() {
      X509_free(cert);
      EVP_PKEY_free(pkey);
    }
  };

  struct ScopedTLSGroups {
    explicit ScopedTLSGroups(const std::string& groups) {
      int r = g_ceph_context->_conf.set_val("rgw_tls_groups", groups);
      ceph_assert(r == 0);
      g_ceph_context->_conf.apply_changes(nullptr);
    }
    ~ScopedTLSGroups() {
      int r = g_ceph_context->_conf.set_val("rgw_tls_groups", "");
      ceph_assert(r == 0);
      g_ceph_context->_conf.apply_changes(nullptr);
    }
  };

  int run_tls_request(const std::string& server_groups,
                      const std::string& client_groups) {
    EphemeralCert ecert;
    SSL_CTX* sctx = SSL_CTX_new(TLS_server_method());
    ceph_assert(sctx);
    ceph_assert(SSL_CTX_set_min_proto_version(sctx, TLS1_3_VERSION) == 1);
    ceph_assert(SSL_CTX_use_certificate(sctx, ecert.cert) == 1);
    ceph_assert(SSL_CTX_use_PrivateKey(sctx, ecert.pkey) == 1);
    ceph_assert(SSL_CTX_set1_groups_list(sctx, server_groups.c_str()) == 1);

    boost::asio::io_context ioctx;
    auto acceptor = try_bind(ioctx);
    acceptor.listen();
    const auto port = acceptor.local_endpoint().port();

    std::atomic<bool> accepted{false};
    std::thread server{[&] {
      tcp::socket socket{ioctx};
      boost::system::error_code ec;
      acceptor.accept(socket, ec);
      accepted.store(true);
      if (ec) {
        return;
      }
      SSL* ssl = SSL_new(sctx);
      ceph_assert(ssl);
      SSL_set_fd(ssl, socket.native_handle());
      if (SSL_accept(ssl) == 1) {
        char buf[1024];
        SSL_read(ssl, buf, sizeof(buf));
        std::string_view response =
            "HTTP/1.1 200 OK\r\n"
            "Content-Length: 2\r\n"
            "\r\n"
            "ok";
        SSL_write(ssl, response.data(), response.size());
        SSL_shutdown(ssl);
      }
      SSL_free(ssl);
    }};

    ScopedTLSGroups scoped_groups{client_groups};
    const auto url = std::string{"https://127.0.0.1:"} + std::to_string(port);
    RGWHTTPClient client{g_ceph_context, "GET", url};
    client.set_verify_ssl(false);
    const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
    int r = RGWHTTP::process(&dpp, &client, null_yield);

    if (!accepted.load()) {
      boost::system::error_code ec;
      tcp::socket wake{ioctx};
      wake.connect(tcp::endpoint{boost::asio::ip::address_v4::loopback(), port}, ec);
    }
    server.join();
    SSL_CTX_free(sctx);
    return r;
  }
#endif
}

TEST(HTTPManager, ReadTruncated)
{
  using tcp = boost::asio::ip::tcp;
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();

  std::thread server{[&] {
    tcp::socket socket{ioctx};
    acceptor.accept(socket);
    std::string_view response =
        "HTTP/1.1 200 OK\r\n"
        "Content-Length: 1024\r\n"
        "\r\n"
        "short body";
    boost::asio::write(socket, boost::asio::buffer(response));
  }};
  const auto url = std::string{"http://127.0.0.1:"} + std::to_string(acceptor.local_endpoint().port());

  RGWHTTPClient client{g_ceph_context, "GET", url};
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(-EAGAIN, RGWHTTP::process(&dpp, &client, null_yield));

  server.join();
}

TEST(HTTPManager, Head)
{
  using tcp = boost::asio::ip::tcp;
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();

  std::thread server{[&] {
    tcp::socket socket{ioctx};
    acceptor.accept(socket);
    std::string_view response =
        "HTTP/1.1 200 OK\r\n"
        "Content-Length: 1024\r\n"
        "\r\n";
    boost::asio::write(socket, boost::asio::buffer(response));
  }};
  const auto url = std::string{"http://127.0.0.1:"} + std::to_string(acceptor.local_endpoint().port());

  RGWHTTPClient client{g_ceph_context, "HEAD", url};
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(0, RGWHTTP::process(&dpp, &client, null_yield));

  server.join();
}

TEST(HTTPManager, SignalThread)
{
  auto cct = g_ceph_context;
  RGWHTTPManager http(cct);

  ASSERT_EQ(0, http.start());

  // default pipe buffer size according to man pipe
  constexpr size_t max_pipe_buffer_size = 65536;
  // each signal writes 4 bytes to the pipe
  constexpr size_t max_pipe_signals = max_pipe_buffer_size / sizeof(uint32_t);
  // add_request and unregister_request
  constexpr size_t pipe_signals_per_request = 2;
  // number of http requests to fill the pipe buffer
  constexpr size_t max_requests = max_pipe_signals / pipe_signals_per_request;

  // send one extra request to test that we don't deadlock
  constexpr size_t num_requests = max_requests + 1;

  for (size_t i = 0; i < num_requests; i++) {
    RGWHTTPClient client{cct, "PUT", "http://127.0.0.1:80"};
    http.add_request(&client);
  }
}

#if LIBCURL_VERSION_NUM >= 0x074900
TEST(HTTPManager, ClientTLSGroupsMatch)
{
  EXPECT_EQ(0, run_tls_request("secp384r1", "secp384r1"));
}

TEST(HTTPManager, ClientTLSGroupsMismatch)
{
  EXPECT_NE(0, run_tls_request("secp384r1", "prime256v1"));
}

TEST(HTTPManager, ClientTLSGroupsInvalid)
{
  EXPECT_NE(0, run_tls_request("secp384r1", "not_a_valid_tls_group"));
}
#endif

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);

  rgw_http_client_init(cct->get());
  rgw_setup_saved_curl_handles();
  ::testing::InitGoogleTest(&argc, argv);
  int r = RUN_ALL_TESTS();
  rgw_release_all_curl_handles();
  rgw_http_client_cleanup();
  return r;
}
