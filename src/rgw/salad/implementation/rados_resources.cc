// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/implementation/rados_resources.h"

#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"

#include <cerrno>
#include <utility>

namespace rgw::salad::integration {

auto resolve_rados_request_resources(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_bucket& requested,
  const optional_yield y) noexcept
  -> std::expected<rados_request_resources, int>
try
{
  rados_request_resources resources;

  const auto params = RGWBucketCtl::BucketInstance::GetParams {}
    .set_mtime(&resources.bucket_mtime)
    .set_attrs(&resources.bucket_attrs);
  const auto ret = requested.bucket_id.empty()
    ? rados.ctl.bucket->read_bucket_info(
        requested, &resources.bucket, y, &dpp, params)
    : rados.ctl.bucket->read_bucket_instance_info(
        requested, &resources.bucket, y, &dpp, params);

  if (ret < 0) {
    return std::unexpected(ret);
  }

  return resources;
}
catch (...)
{
  return std::unexpected(-EIO);
}

} // namespace rgw::salad::integration
