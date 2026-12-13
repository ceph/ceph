// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_METADATA_ROUTE_H
#define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_METADATA_ROUTE_H

#include "salad/attachment/serve.h"
#include "salad/attachment/rados/rgw_object_metadata_result.h"
#include "salad/include/operation/resource_snapshot.h"

#include "common/async/yield_context.h"
#include "rgw_obj_types.h"

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::operation {

class catalog_binding_cache;

} // namespace rgw::salad::operation

namespace rgw::salad::integration {

enum class metadata_purpose { response, attribute_view };

struct object_metadata_route_features final {
  metadata_purpose purpose = metadata_purpose::response;
  bool read_data = false;
  bool prefetch_data = false;
  bool part_number = false;
  bool object_parts = false;
  bool write_attribute = false;
  bool system_request = false;
  bool cache_request = false;
  bool auth_probe = false;
  bool torrent = false;
  bool requires_native_response = false;
};

enum struct object_metadata_fallback_reason : std::uint8_t {
  system_request,
  cache_request,
  auth_probe,
  torrent,
  cloud_tier,
  unbound_data,
  manifest,
  pending_replication,
  invalid_metadata,
  corrupt_metadata,
  unsupported_schema
};

// Independent metadata routes serve only the subset they can prove:
constexpr std::optional<object_metadata_fallback_reason> fallback_reason_for(
  const object_metadata_route_features features) noexcept
{
  if (features.system_request) {
    return object_metadata_fallback_reason::system_request;
  }

  if (features.cache_request) {
    return object_metadata_fallback_reason::cache_request;
  }

  return std::nullopt;
}

struct rgw_object_metadata_attempt final {
  serve_attempt attempt;
  rgw_object_metadata_result result;
};

} // namespace rgw::salad::integration

namespace rgw::salad {

struct object_metadata_route final {
  operation::bucket_snapshot bucket;
  bool resolve_catalog_authority = false;
  bool rados = false;
};

#ifdef WITH_RADOSGW_RADOS
[[nodiscard]] bool authoritative_fdb_metadata_enabled(const DoutPrefixProvider& dpp) noexcept;

// Freeze backend admission before constructing the owning bucket snapshot:
auto select_object_metadata_route(
  const DoutPrefixProvider& dpp,
  const RGWBucketInfo& bucket,
  integration::object_metadata_route_features request_features,
  request_route metadata_route = request_route::object_metadata) noexcept
  -> std::expected<std::optional<object_metadata_route>, int>;

auto try_read_object_metadata(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  object_metadata_route selection,
  RGWBucketInfo& native_bucket,
  const rgw_obj_key& request_key,
  integration::object_metadata_route_features request_features,
  const std::shared_ptr<operation::catalog_binding_cache>& bindings,
  optional_yield y) noexcept -> integration::rgw_object_metadata_attempt;
#else
inline auto select_object_metadata_route(
  const DoutPrefixProvider&,
  const RGWBucketInfo&,
  integration::object_metadata_route_features,
  request_route = request_route::object_metadata) noexcept
  -> std::expected<std::optional<object_metadata_route>, int>
{
  return std::optional<object_metadata_route> {};
}

inline auto try_read_object_metadata(
  const DoutPrefixProvider&,
  RGWRados&,
  object_metadata_route,
  RGWBucketInfo&,
  const rgw_obj_key&,
  integration::object_metadata_route_features,
  const std::shared_ptr<operation::catalog_binding_cache>&,
  optional_yield) noexcept -> integration::rgw_object_metadata_attempt
{
  return {};
}
#endif

} // namespace rgw::salad

#endif
