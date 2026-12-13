// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/include/operation/object_listing.h"

#include "common/async/yield_context.h"

#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;
struct rgw_obj_key;

namespace rgw::salad::operation {
class catalog_binding_cache;
}

namespace rgw::salad {

struct object_listing_route_features final {
  bool s3_xml = false;
  bool website = false;
  bool system_request = false;
  bool unordered = false;
  bool explicit_shard = false;
  bool cache_request = false;
  bool v2_versions = false;
};

[[nodiscard]] constexpr bool supports_object_listing_route(
  const object_listing_route_features features) noexcept
{
  return features.s3_xml && !features.website && !features.system_request &&
         !features.unordered && !features.explicit_shard &&
         !features.cache_request && !features.v2_versions;
}

// Bind the catalog route and its stable request dependencies once:
class catalog_listing_session final {
  const DoutPrefixProvider& dpp;
  std::shared_ptr<operation::catalog_binding_cache> bindings;
  RGWRados& rados;
  RGWBucketInfo& native_bucket;
  optional_yield y;

public:
  catalog_listing_session(
    const DoutPrefixProvider& dpp,
    std::shared_ptr<operation::catalog_binding_cache> bindings,
    RGWRados& rados,
    RGWBucketInfo& native_bucket,
    optional_yield y);

  [[nodiscard]] std::expected<operation::object_listing_page, int> read_page(
    std::string_view prefix,
    std::string_view delimiter,
    const rgw_obj_key& marker,
    const rgw_obj_key& end_marker,
    bool list_versions,
    int max) const noexcept;
};

[[nodiscard]] auto select_catalog_listing(
  const DoutPrefixProvider& dpp,
  const std::optional<std::reference_wrapper<RGWRados>>& rados,
  std::shared_ptr<operation::catalog_binding_cache> bindings,
  RGWBucketInfo& bucket,
  object_listing_route_features features,
  optional_yield y) noexcept
  -> std::expected<std::optional<catalog_listing_session>, int>;

} // namespace rgw::salad
