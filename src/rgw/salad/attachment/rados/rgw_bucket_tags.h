// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/bucket_tags.h"
#include "model/direct_bucket.h"

#include "salad/implementation/rados_update.h"

#include <expected>
#include <functional>
#include <optional>

class DoutPrefixProvider;
class RGWRados;
class RGWObjTags;
struct RGWBucketInfo;

namespace rgw::salad::integration {

struct rados_bucket_tags_update final
{
  RGWBucketInfo& bucket;

  rados_bucket_attrs& attrs;

  // Empty removes the attribute; supplied tags outlive the synchronous update:
  std::optional<std::reference_wrapper<const RGWObjTags>> value;
};

[[nodiscard]] auto bucket_tags_for(const RGWObjTags& tags) noexcept
  -> std::expected<operation::bucket_tags, int>;

[[nodiscard]] auto rados_bucket_tags_for(
  const rados_bucket_attrs& attrs) noexcept
  -> std::expected<operation::bucket_tags_state, int>;

[[nodiscard]] auto rados_bucket_tags_for(
  const ceph::buffer::list& encoded) noexcept
  -> std::expected<operation::bucket_tags, int>;

[[nodiscard]] auto encoded_rados_bucket_tags_for(
  const operation::bucket_tags& tags) noexcept
  -> std::expected<ceph::buffer::list, int>;

[[nodiscard]] auto update_rados_bucket_tags(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_tags_update& update,
  optional_yield y, const std::optional<direct::bucket_binding>& binding = {}) noexcept
  -> std::expected<void, int>;

} // namespace rgw::salad::integration
