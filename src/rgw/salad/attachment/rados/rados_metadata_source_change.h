// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/common_fwd.h"
#include "common/async/yield_context.h"
#include "include/rados/librados_fwd.hpp"

#include <expected>
#include <functional>
#include <memory>
#include <optional>

class DoutPrefixProvider;
class RGWSI_Zone;
struct RGWBucketInfo;

namespace rgw::salad::attachment {

// This is the narrow call-point adapter between existing RGW mutation sites
// and the native SALAD metadata-source lifecycle. Prepare a change before the
// native mutation, then complete it only after that mutation succeeds:
class rados_metadata_source_change final {
  struct state;
  // One cold-path allocation keeps native lifecycle details out of existing
  // RGW implementation files; metadata-only updates and disabled attachment
  // create no allocation:
  std::unique_ptr<state> pending;

  explicit rados_metadata_source_change(std::unique_ptr<state> pending);

 public:
  rados_metadata_source_change(rados_metadata_source_change&&) noexcept;
  rados_metadata_source_change(const rados_metadata_source_change&) = delete;

  ~rados_metadata_source_change();

  rados_metadata_source_change& operator=(
    rados_metadata_source_change&&) = delete;
  rados_metadata_source_change& operator=(
    const rados_metadata_source_change&) = delete;

  [[nodiscard]] static auto prepare_write(
    CephContext& cct,
    const DoutPrefixProvider& dpp,
    librados::Rados& rados,
    RGWSI_Zone& zone_service,
    std::optional<std::reference_wrapper<const RGWBucketInfo>> previous,
    const RGWBucketInfo& intended,
    optional_yield yield = null_yield)
    -> std::expected<rados_metadata_source_change, int>;

  [[nodiscard]] static auto prepare_removal(
    CephContext& cct,
    const DoutPrefixProvider& dpp,
    librados::Rados& rados,
    RGWSI_Zone& zone_service,
    const RGWBucketInfo& current,
    optional_yield yield = null_yield)
    -> std::expected<rados_metadata_source_change, int>;

  [[nodiscard]] int complete(
    const DoutPrefixProvider& dpp, const RGWBucketInfo& current);
};

[[nodiscard]] int validate_metadata_source_write(
  const CephContext& cct,
  const DoutPrefixProvider& dpp,
  std::optional<std::reference_wrapper<const RGWBucketInfo>> previous,
  const RGWBucketInfo& intended);

[[nodiscard]] int complete_current_metadata_source_write(
  CephContext& cct,
  const DoutPrefixProvider& dpp,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& current,
  optional_yield yield = null_yield);

} // namespace rgw::salad::attachment
