// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"
#include "operation/catalog_binding_cache.h"

#include "common/async/yield_context.h"
#include "include/rados/librados_fwd.hpp"

#include <cstdint>
#include <expected>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWSI_Zone;
struct RGWBucketInfo;
struct rgw_bucket;
struct rgw_obj;
struct rgw_rados_ref;

namespace rgw::salad::attachment {

// The key identifies the cached authority record; the hint is validated by
// the selected backend before any result becomes visible:
struct catalog_binding_selection final {
  std::string key;
  operation::catalog_binding_hint hint;
};

// Reuse a process-local routing hint when possible. A cache miss observes the
// central authority record once and retains its exact version. An unenrolled
// bucket selects the initial RADOS generation; a missing durable enrollment
// record fails closed:
auto select_catalog_binding_for_bucket(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket,
  operation::catalog_binding_cache& cache)
  -> std::expected<catalog_binding_selection, int>;

// An engaged result freezes the selected catalog backend and generation;
// absence preserves the un-enrolled compatibility path:
auto catalog_binding_for_bucket(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket)
  -> std::expected<std::optional<operation::catalog_operation_binding>, int>;

auto catalog_binding_for_object(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  rgw_rados_ref *observed_head = nullptr)
  -> std::expected<std::optional<operation::catalog_operation_binding>, int>;

// An engaged result carries the generation a RADOS catalog operation must
// enforce; absence preserves the un-enrolled compatibility path:
auto rados_catalog_generation_for_bucket(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket)
  -> std::expected<std::optional<std::uint64_t>, int>;

// BucketShard retains this minimum enrollment proof rather than copying the
// full bucket-information object:
auto rados_catalog_generation_for_bucket(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const rgw_bucket& bucket,
  bool catalog_enrolled)
  -> std::expected<std::optional<std::uint64_t>, int>;

} // namespace rgw::salad::attachment
