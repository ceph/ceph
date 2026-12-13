// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_bucket_tags.h"

#include "rgw_bucket_configuration.h"
#include "rgw_common.h"
#include "rgw_tag.h"

#include <cerrno>
#include <cstdint>
#include <iterator>

namespace rgw::salad::integration {

namespace {

inline constexpr std::uint32_t maximum_bucket_tags = 50;

RGWObjTags rgw_tags_for(const operation::bucket_tags& tags)
{
  RGWObjTags result;

  for (const auto& tag : tags) {
    result.add_tag(tag.key, tag.value);
  }

  return result;
}

} // namespace

auto bucket_tags_for(const RGWObjTags& tags) noexcept
  -> std::expected<operation::bucket_tags, int>
try
{
  operation::bucket_tags result;
  result.reserve(tags.count());

  for (const auto& [key, value] : tags.get_tags()) {
    result.emplace_back(key, value);
  }

  return result;
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto rados_bucket_tags_for(const ceph::buffer::list& encoded) noexcept
  -> std::expected<operation::bucket_tags, int>
try
{
  // The limit is consulted only by the compatibility text decoder:
  RGWObjTags decoded(maximum_bucket_tags);
  auto input = std::cbegin(encoded);

  decoded.decode(input);

  return bucket_tags_for(decoded);
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto rados_bucket_tags_for(const rados_bucket_attrs& attrs) noexcept
  -> std::expected<operation::bucket_tags_state, int>
{
  const auto encoded = attrs.find(RGW_ATTR_TAGS);

  if (std::end(attrs) == encoded) {
    return operation::bucket_tags_state {};
  }

  auto decoded = rados_bucket_tags_for(encoded->second);

  if (!decoded) {
    return std::unexpected {decoded.error()};
  }

  return operation::bucket_tags_state {std::move(*decoded)};
}

auto encoded_rados_bucket_tags_for(
  const operation::bucket_tags& tags) noexcept
  -> std::expected<ceph::buffer::list, int>
try
{
  ceph::buffer::list encoded;
  rgw_tags_for(tags).encode(encoded);

  return encoded;
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto update_rados_bucket_tags(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_bucket_tags_update& update, const optional_yield y,
  const std::optional<direct::bucket_binding>& binding) noexcept -> std::expected<void, int>
try
 {
  domain::rgw::bucket_attribute_change change;
  if (update.value) {
    update.value->get().encode(change.assigned[RGW_ATTR_TAGS]);
  }
  if (!update.value) {
    change.removed.emplace_back(RGW_ATTR_TAGS);
  }

  return update_rados_bucket_attributes(dpp, rados, update.bucket, update.attrs, change, y, binding);
 }
catch (...)
 {
  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
