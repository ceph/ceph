// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rate_limit.h"

#include "common/dout_fmt.h"
#include "rgw_common.h"

#include <cerrno>

namespace ceph::salad::domain::rgw {

int override_rate_limit(const DoutPrefixProvider& dpp,
                        const std::map<std::string, ceph::buffer::list>& attrs,
                        RGWRateLimitInfo& limits)
try
 {
  if (const auto found = attrs.find(RGW_ATTR_RATELIMIT); attrs.end() != found) {
    RGWRateLimitInfo configured;
    auto position = found->second.cbegin();
    decode(configured, position);

    if (configured.enabled) {
      limits = configured;
    }
  }

  return 0;
 }
catch (const ceph::buffer::error&)
 {
  ldpp_dout_fmt(&dpp, 0, "ERROR: failed to decode rate limit");
  return -EIO;
 }

} // namespace ceph::salad::domain::rgw
