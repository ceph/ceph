// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_bucket_public_access.h"

#include "rgw_bucket_configuration.h"
#include "rgw_common.h"
#include "rgw_public_access.h"

#include <cerrno>
#include <iterator>

namespace rgw::salad::integration {

operation::bucket_public_access bucket_public_access_for(
  const PublicAccessBlockConfiguration& configuration) noexcept
{
  return {
    .block_public_acls = configuration.BlockPublicAcls,
    .ignore_public_acls = configuration.IgnorePublicAcls,
    .block_public_policy = configuration.BlockPublicPolicy,
    .restrict_public_buckets = configuration.RestrictPublicBuckets
  };
}

PublicAccessBlockConfiguration public_access_configuration_for(
  const operation::bucket_public_access& configuration) noexcept
{
  return {
    .BlockPublicAcls = configuration.block_public_acls,
    .IgnorePublicAcls = configuration.ignore_public_acls,
    .BlockPublicPolicy = configuration.block_public_policy,
    .RestrictPublicBuckets = configuration.restrict_public_buckets
  };
}

auto rados_bucket_public_access_for(
  const rados_bucket_attrs& attrs) noexcept
  -> std::expected<operation::bucket_public_access_state, int>
try
{
  const auto configuration = attrs.find(RGW_ATTR_PUBLIC_ACCESS);

  if (std::end(attrs) == configuration) {
    return operation::bucket_public_access_state {};
  }

  PublicAccessBlockConfiguration decoded;
  auto input = std::cbegin(configuration->second);

  decoded.decode(input);

  return operation::bucket_public_access_state {
    bucket_public_access_for(decoded)
  };
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto update_rados_bucket_public_access(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_bucket_public_access_update& update, const optional_yield y,
  const std::optional<direct::bucket_binding>& binding) noexcept
  -> std::expected<operation::bucket_public_access_state, int>
try
 {
  domain::rgw::bucket_attribute_change change;
  if (update.value) {
    public_access_configuration_for(*update.value).encode(change.assigned[RGW_ATTR_PUBLIC_ACCESS]);
  }
  if (!update.value) {
    change.removed.emplace_back(RGW_ATTR_PUBLIC_ACCESS);
  }

  return update_rados_bucket_attributes(dpp, rados, update.bucket, update.attrs, change, y, binding)
    .transform([&update] { return update.value; });
 }
catch (...)
 {
  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
