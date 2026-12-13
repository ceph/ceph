// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/bucket_versioning.h"

#include "salad/implementation/rados_update.h"
#include "salad/implementation/bucket_versioning.h"

#include <expected>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::integration {

struct rados_bucket_versioning_update final {
  RGWBucketInfo& bucket;
  rados_bucket_attrs& attrs;
  operation::bucket_versioning_change change;
  bool mfa_verified = false;
};

[[nodiscard]] int bucket_versioning_error_code(
  operation::bucket_versioning_rejection rejection) noexcept;

// Revalidate after every raced refresh, then commit against the revision
// carried by RGWBucketInfo's object-version tracker:
[[nodiscard]] auto update_rados_bucket_versioning(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_versioning_update& update,
  optional_yield y) noexcept
  -> std::expected<operation::bucket_versioning_snapshot, int>;

} // namespace rgw::salad::integration
