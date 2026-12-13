// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_RATE_LIMIT_H
 #define RGW_SALAD_IMPLEMENTATION_RATE_LIMIT_H

#include "domain.h"

#include "include/buffer.h"

#include <map>
#include <string>

class DoutPrefixProvider;
struct RGWRateLimitInfo;

namespace ceph::salad::domain::rgw {

// An enabled local policy overrides the supplied defaults; malformed policies fail:
int override_rate_limit(const DoutPrefixProvider& dpp,
                        const std::map<std::string, ceph::buffer::list>& attrs,
                        RGWRateLimitInfo& limits);

} // namespace ceph::salad::domain::rgw

#endif // RGW_SALAD_IMPLEMENTATION_RATE_LIMIT_H
