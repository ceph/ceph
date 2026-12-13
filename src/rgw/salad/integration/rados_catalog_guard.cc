// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_catalog_guard.h"

#include "cls/rgw/cls_rgw_client.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_tools.h"

#include <cerrno>
#include <utility>

namespace rgw::salad::integration {

auto guard_rados_catalog_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  const operation::catalog_authority_binding<
    operation::rados_catalog_store>& binding,
  const optional_yield y) -> std::expected<void, int>
{
  RGWRados::BucketShard shard {&rados};
  const auto initialized = shard.init(&dpp, bucket, object, y);

  if (initialized < 0) {
    return std::unexpected(initialized);
  }

  librados::ObjectReadOperation operation;
  cls_rgw_bucket_salad_catalog_guard(operation, binding.generation.value);

  auto& target = shard.bucket_obj;
  const auto result = rgw_rados_operate(
    &dpp, target.ioctx, target.obj.oid, std::move(operation), nullptr, y);

  if (-ENOENT == result) {
    return std::unexpected(-ESTALE);
  }

  if (result < 0) {
    return std::unexpected(result);
  }

  return {};
}

} // namespace rgw::salad::integration
