// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string_view>

#include <openssl/crypto.h>

/* Compare a client-supplied signature with the computed one in a time that
 * depends only on their lengths. The run time of std::string_view::compare()
 * can depend on where the two first differ. */
inline bool rgw_signature_equal(std::string_view client,
                                std::string_view server)
{
  if (client.size() != server.size()) {
    return false;
  }
  if (client.empty()) {
    return true;
  }
  return CRYPTO_memcmp(client.data(), server.data(), client.size()) == 0;
}
