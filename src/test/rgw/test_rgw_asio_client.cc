// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#include "rgw/rgw_asio_client.h"

#include <gtest/gtest.h>

namespace {

class CapturingClient : public rgw::asio::ClientIO {
 public:
  explicit CapturingClient(rgw::asio::parser_type& parser)
    : ClientIO(parser, false, {}, {}) {}

  std::string response;

  size_t write_data(const char* data, size_t size) override {
    response.append(data, size);
    return size;
  }

  size_t recv_body(char*, size_t) override { return 0; }
};

struct ExpectCase {
  const char* expect;
  bool send_continue;
  bool keep_alive;
};

class BeastExpect : public testing::TestWithParam<ExpectCase> {};

TEST_P(BeastExpect, EarlyFinalResponse)
{
  const auto [expect, send_continue, keep_alive] = GetParam();
  std::string request = "PUT /bucket/object HTTP/1.1\r\n"
                        "Host: localhost\r\n"
                        "Content-Length: 1\r\n";
  if (expect) {
    request += "Expect: ";
    request += expect;
    request += "\r\n";
  }
  request += "\r\n";

  rgw::asio::parser_type parser;
  boost::system::error_code ec;
  parser.put(boost::asio::buffer(request), ec);
  ASSERT_FALSE(ec) << ec.message();
  ASSERT_TRUE(parser.is_header_done());
  ASSERT_FALSE(parser.is_done());
  ASSERT_TRUE(parser.keep_alive());

  CapturingClient client{parser};
  if (send_continue) {
    client.send_100_continue();
  }
  client.send_status(403, "Forbidden");
  client.send_content_length(0);
  client.complete_header();

  EXPECT_EQ(keep_alive, client.keep_alive());
  const char* connection = keep_alive ? "Connection: Keep-Alive\r\n"
                                      : "Connection: close\r\n";
  EXPECT_NE(std::string::npos, client.response.find(connection))
      << client.response;
}

INSTANTIATE_TEST_SUITE_P(ExpectHeader, BeastExpect, testing::Values(
    ExpectCase{"100-continue", false, false},
    ExpectCase{"100-Continue", false, false},
    ExpectCase{"100-CONTINUE", false, false},
    ExpectCase{"100-Continue", true, true},
    ExpectCase{nullptr, false, true},
    ExpectCase{"unrecognized", false, true}));

} // anonymous namespace
