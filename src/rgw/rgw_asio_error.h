// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cerrno>

#include <boost/asio/error.hpp>
#include <boost/beast/http/error.hpp>
#include <boost/system/error_code.hpp>

namespace rgw::asio {

// Beast and Asio error_code values are not errno values. partial_message
// is 2, which is ENOENT, so passing ec.value() through makes a short
// request body look like NoSuchKey. Keep real system errnos, report a
// stream the peer ended early as ECONNRESET, and use EIO otherwise.
inline int error_to_errno(const boost::system::error_code& ec)
{
  if (!ec) {
    return 0;
  }
  if (ec.category() == boost::system::system_category() ||
      ec.category() == boost::system::generic_category()) {
    return ec.value();
  }
  if (ec == boost::beast::http::error::partial_message ||
      ec == boost::beast::http::error::end_of_stream ||
      ec == boost::asio::error::eof) {
    return ECONNRESET;
  }
  return EIO;
}

} // namespace rgw::asio
