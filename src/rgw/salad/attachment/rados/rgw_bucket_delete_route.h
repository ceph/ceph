// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

namespace rgw::salad::integration {

struct bucket_delete_route_features final {
  bool s3 = false;
  bool metadata_master = false;
  bool system_request = false;
  bool local_bucket = false;
  bool notification_v2 = false;
};

[[nodiscard]] constexpr bool supports_bucket_delete_route(
  const bucket_delete_route_features features) noexcept
{
  return features.s3 &&
         features.metadata_master &&
         !features.system_request &&
         features.local_bucket &&
         features.notification_v2;
}

} // namespace rgw::salad::integration
