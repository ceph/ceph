// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/bucket_public_access.h"
#include "model/direct_bucket.h"

#include "salad/implementation/rados_update.h"

#include <expected>
#include <optional>

class DoutPrefixProvider;
class RGWRados;
struct PublicAccessBlockConfiguration;
struct RGWBucketInfo;

namespace rgw::salad::integration {

struct rados_bucket_public_access_update final
{
  RGWBucketInfo& bucket;

  rados_bucket_attrs& attrs;

  operation::bucket_public_access_state value;
};

[[nodiscard]] operation::bucket_public_access bucket_public_access_for(
  const PublicAccessBlockConfiguration& configuration) noexcept;

[[nodiscard]] PublicAccessBlockConfiguration public_access_configuration_for(
  const operation::bucket_public_access& configuration) noexcept;

[[nodiscard]] auto rados_bucket_public_access_for(
  const rados_bucket_attrs& attrs) noexcept
  -> std::expected<operation::bucket_public_access_state, int>;

[[nodiscard]] auto update_rados_bucket_public_access(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_public_access_update& update,
  optional_yield y, const std::optional<direct::bucket_binding>& binding = {}) noexcept
  -> std::expected<operation::bucket_public_access_state, int>;

} // namespace rgw::salad::integration
