// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "include/buffer.h"
#include "rgw_common.h"

#include <expected>
#include <map>
#include <string>

class DoutPrefixProvider;
class RGWRados;

namespace rgw::salad::integration {

// Native RADOS values initialize request state and compatibility handles from
// one authoritative read:
struct rados_request_resources final {
  RGWBucketInfo bucket;
  std::map<std::string, ceph::buffer::list> bucket_attrs;
  ceph::real_time bucket_mtime;
};

[[nodiscard]] auto resolve_rados_request_resources(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_bucket& requested,
  optional_yield y) noexcept
  -> std::expected<rados_request_resources, int>;

} // namespace rgw::salad::integration
