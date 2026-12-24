// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_http_client.h"

namespace rgw::auth::sts {

// An OpenID Connect provider's discovery document and its key set are small
// JSON documents, read whole before they are parsed, from a URL that the
// provider's registrant chooses.
struct OIDCFetchLimits {
  size_t max_len = 256 * 1024;
  long connect_timeout = 5; // seconds
  long timeout = 10; // seconds, for the whole fetch
};

inline void set_oidc_fetch_limits(RGWHTTPTransceiver& req,
                                  const OIDCFetchLimits& limits = {})
{
  req.set_max_read_len(limits.max_len);
  req.set_req_connect_timeout(limits.connect_timeout);
  req.set_req_timeout(limits.timeout);
}

} // namespace rgw::auth::sts
