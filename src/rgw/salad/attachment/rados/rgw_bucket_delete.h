// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/attachment/rados/rgw_bucket_delete_route.h"

#include "common/async/yield_context.h"
#include "include/buffer_fwd.h"

#include <expected>
#include <map>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::integration {

struct rados_bucket_delete_receipt final {
  std::optional<int> post_commit_error;
};

[[nodiscard]] auto try_delete_rados_bucket(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  std::map<std::string, ceph::buffer::list>& attrs,
  bucket_delete_route_features features,
  optional_yield y) noexcept
  -> std::expected<std::optional<rados_bucket_delete_receipt>, int>;

} // namespace rgw::salad::integration
