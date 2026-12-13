// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/implementation/rados_update.h"

#include "common/async/yield_context.h"
#include "rgw_common.h"

#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

class DoutPrefixProvider;
class RGWRados;
struct RGWZonePlacementInfo;

namespace rgw::salad::integration {

// Borrowed inputs for one complete native RADOS bucket-creation lifecycle:
struct rados_bucket_create_request final {
  const rgw_bucket& bucket;
  const rgw_owner& owner;
  const std::string& zonegroup_id;
  const rgw_placement_rule& placement_rule;
  std::optional<std::reference_wrapper<const RGWZonePlacementInfo>>
    zone_placement;
  const rados_bucket_attrs& attrs;
  bool object_lock_enabled = false;
  std::optional<rgw::BucketIndexType> index_type;
  std::optional<std::uint32_t> index_shards;
};

struct rados_bucket_creation_constraints final {
  rados_bucket_attrs account_attrs;
  std::int32_t maximum_buckets = 0;
};

[[nodiscard]] auto read_rados_bucket_creation_constraints(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_owner& owner,
  std::int32_t user_maximum_buckets,
  optional_yield y) noexcept
  -> std::expected<rados_bucket_creation_constraints, int>;

[[nodiscard]] auto check_rados_bucket_limit(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_owner& owner,
  std::string_view tenant,
  std::int32_t maximum_buckets,
  std::uint64_t chunk_size,
  optional_yield y) noexcept -> std::expected<void, int>;

[[nodiscard]] auto create_rados_bucket(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_create_request& request,
  optional_yield y) noexcept
  -> std::expected<RGWBucketInfo, int>;

} // namespace rgw::salad::integration
