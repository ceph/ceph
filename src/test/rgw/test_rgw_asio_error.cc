// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw/rgw_asio_error.h"

#include <boost/asio/error.hpp>
#include <boost/beast/http/error.hpp>
#include <boost/system/error_code.hpp>

#include <cerrno>
#include <gtest/gtest.h>

TEST(RgwAsioErrorToErrno, SystemAndGenericErrnosPassThrough)
{
  const boost::system::error_code sys(EPIPE, boost::system::system_category());
  EXPECT_EQ(EPIPE, rgw::asio::error_to_errno(sys));

  const boost::system::error_code generic(ECONNRESET,
                                          boost::system::generic_category());
  EXPECT_EQ(ECONNRESET, rgw::asio::error_to_errno(generic));
  EXPECT_EQ(0, rgw::asio::error_to_errno({}));
}

TEST(RgwAsioErrorToErrno, EarlyStreamEndIsConnReset)
{
  // partial_message is not an errno. Its numeric value collides with
  // ENOENT, which S3 reports as 404 NoSuchKey.
  const auto partial = make_error_code(boost::beast::http::error::partial_message);
  EXPECT_NE(partial.category(), boost::system::system_category());
  EXPECT_EQ(static_cast<int>(ENOENT), partial.value());
  EXPECT_EQ(ECONNRESET, rgw::asio::error_to_errno(partial));

  EXPECT_EQ(ECONNRESET, rgw::asio::error_to_errno(
      make_error_code(boost::beast::http::error::end_of_stream)));
  EXPECT_EQ(ECONNRESET, rgw::asio::error_to_errno(
      make_error_code(boost::asio::error::eof)));
}

TEST(RgwAsioErrorToErrno, OtherBeastErrorsAreEIO)
{
  EXPECT_EQ(EIO, rgw::asio::error_to_errno(
      make_error_code(boost::beast::http::error::bad_method)));
  EXPECT_EQ(EIO, rgw::asio::error_to_errno(
      make_error_code(boost::beast::http::error::header_limit)));
}
