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
#include "rgw_oidc_fetch.h"
#include "global/global_init.h"
#include "common/ceph_argparse.h"
#include <unistd.h>
#include <curl/curl.h>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/streambuf.hpp>
#include <boost/asio/write.hpp>
#include <chrono>
#include <future>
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

  // answers one request with response; a client that stops reading early is
  // not an error here
  std::thread serve_one(boost::asio::io_context& ioctx, tcp::acceptor& acceptor,
                        std::string response) {
    return std::thread{[&ioctx, &acceptor, response = std::move(response)] {
      tcp::socket socket{ioctx};
      acceptor.accept(socket);
      boost::system::error_code ec;
      boost::asio::streambuf request;
      boost::asio::read_until(socket, request, "\r\n\r\n", ec);
      boost::asio::write(socket, boost::asio::buffer(response), ec);
    }};
  }

  std::string url_of(const tcp::acceptor& acceptor) {
    return "http://127.0.0.1:" + std::to_string(acceptor.local_endpoint().port());
  }

  std::string ok_response(size_t body_len) {
    return "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " +
        std::to_string(body_len) + "\r\n\r\n" + std::string(body_len, 'a');
  }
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

class FailingReceiver : public RGWHTTPClient {
 public:
  std::atomic<int> calls{0};

  FailingReceiver(CephContext* cct, const std::string& url)
    : RGWHTTPClient(cct, "GET", url) {}

 protected:
  int receive_data(void* ptr, size_t len, bool* pause) override {
    ++calls;
    return -EIO;
  }
};

TEST(HTTPManager, ReceiveErrorEndsTransfer)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();

  // libcurl hands a chunked body over one chunk at a time; chunks of 23 bytes,
  // the value of CURLE_WRITE_ERROR, check that a failed callback is not taken
  // for a byte count
  std::string response = "HTTP/1.1 200 OK\r\nConnection: close\r\n"
      "Transfer-Encoding: chunked\r\n\r\n";
  for (int i = 0; i < 64; i++) {
    response += "17\r\n" + std::string(0x17, 'a') + "\r\n";
  }
  response += "0\r\n\r\n";
  auto server = serve_one(ioctx, acceptor, std::move(response));

  FailingReceiver client{g_ceph_context, url_of(acceptor)};
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(-EIO, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_EQ(1, client.calls.load());

  server.join();
}

TEST(HTTPManager, TransceiverFailsBodyOverMaxReadLen)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();
  auto server = serve_one(ioctx, acceptor, ok_response(1024 * 1024));

  bufferlist bl;
  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), &bl};
  client.set_max_read_len(1024);
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(-ERANGE, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_LE(bl.length(), 1024u);

  server.join();
}

TEST(HTTPManager, TransceiverReadsBodyUpToMaxReadLen)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();
  auto server = serve_one(ioctx, acceptor, ok_response(1024));

  bufferlist bl;
  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), &bl};
  client.set_max_read_len(1024);
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(0, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_EQ(1024u, bl.length());

  server.join();
}

TEST(HTTPManager, TransceiverDropsBodyWithoutBuffer)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();
  auto server = serve_one(ioctx, acceptor, ok_response(4 * 1024 * 1024));

  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), nullptr};
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(0, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_EQ(200, client.get_http_status());

  server.join();
}

TEST(HTTPManager, OIDCFetchReadsDocumentUpToLimit)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();
  const size_t max_len = rgw::auth::sts::OIDCFetchLimits{}.max_len;
  auto server = serve_one(ioctx, acceptor, ok_response(max_len));

  bufferlist bl;
  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), &bl};
  rgw::auth::sts::set_oidc_fetch_limits(client);
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(0, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_EQ(max_len, bl.length());

  server.join();
}

TEST(HTTPManager, OIDCFetchFailsDocumentOverLimit)
{
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();
  const size_t max_len = rgw::auth::sts::OIDCFetchLimits{}.max_len;
  auto server = serve_one(ioctx, acceptor, ok_response(max_len + 1));

  bufferlist bl;
  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), &bl};
  rgw::auth::sts::set_oidc_fetch_limits(client);
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  EXPECT_EQ(-ERANGE, RGWHTTP::process(&dpp, &client, null_yield));
  EXPECT_LE(bl.length(), max_len);

  server.join();
}

TEST(HTTPManager, OIDCFetchEndsWhenProviderDoesNotAnswer)
{
  using namespace std::chrono_literals;
  boost::asio::io_context ioctx;
  auto acceptor = try_bind(ioctx);
  acceptor.listen();

  // the server reads the request and answers nothing until released
  std::promise<void> release;
  std::thread server{[&ioctx, &acceptor, done = release.get_future()] {
    tcp::socket socket{ioctx};
    acceptor.accept(socket);
    boost::system::error_code ec;
    boost::asio::streambuf request;
    boost::asio::read_until(socket, request, "\r\n\r\n", ec);
    done.wait_for(30s);
  }};

  bufferlist bl;
  RGWHTTPTransceiver client{g_ceph_context, "GET", url_of(acceptor), &bl};
  rgw::auth::sts::OIDCFetchLimits limits;
  limits.connect_timeout = 1;
  limits.timeout = 1;
  rgw::auth::sts::set_oidc_fetch_limits(client, limits);
  const auto dpp = NoDoutPrefix{g_ceph_context, ceph_subsys_rgw};
  auto result = std::async(std::launch::async, [&] {
    return RGWHTTP::process(&dpp, &client, null_yield);
  });
  const bool ended = result.wait_for(5s) == std::future_status::ready;
  release.set_value();
  EXPECT_TRUE(ended);
  EXPECT_GT(0, result.get());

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
