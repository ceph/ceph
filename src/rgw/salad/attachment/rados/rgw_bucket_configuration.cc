// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_bucket_configuration.h"
#include "direct_bucket.h"

#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"

namespace rgw::salad::integration {

std::expected<void, int> update_rados_bucket_configuration(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rados_bucket_configuration_update& update, const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  if (const auto *attributes = std::get_if<domain::rgw::bucket_attribute_change>(&update.change)) {
    return update_rados_bucket_attributes(dpp, rados, update.bucket, update.attrs,
      *attributes, y, binding);
  }
  if (binding) { return std::unexpected(-ENOTSUP); }

  return detail::update_rados_bucket<std::monostate>(dpp, rados, update.bucket, update.attrs, y,
    [&](RGWBucketInfo& current, rados_bucket_attrs& current_attrs)
      -> std::expected<detail::rados_bucket_update<std::monostate>, int> {
      const auto ret = domain::rgw::apply_bucket_configuration(
        update.change, current, current_attrs, update.error_message);
      if (ret < 0) {
        return std::unexpected {ret};
      }
      return detail::rados_bucket_update<std::monostate> {};
    },
    [&](RGWBucketInfo& current, rados_bucket_attrs& current_attrs) {
      if (domain::rgw::changes_bucket_info(update.change)) {
        return rados.put_bucket_instance_info(current, false, ceph::real_time {},
          &current_attrs, &dpp, y, rados.ctl.bucket);
      }
      return rados.ctl.bucket->set_bucket_instance_attrs(
        current, current_attrs, &current.objv_tracker, y, &dpp);
    }).transform([](std::monostate) {});
}

std::expected<void, int> update_rados_bucket_attributes(const DoutPrefixProvider& dpp,
  RGWRados& rados, RGWBucketInfo& bucket, rados_bucket_attrs& attrs,
  const domain::rgw::bucket_attribute_change& change, const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  if (binding) {
    return attachment::update_direct_bucket_attributes(dpp, rados, *binding, bucket, attrs, change, y);
  }

  return detail::update_rados_bucket<std::monostate>(dpp, rados, bucket, attrs, y,
    [&dpp, &change](RGWBucketInfo& current, rados_bucket_attrs& current_attrs)
      -> std::expected<detail::rados_bucket_update<std::monostate>, int> {
      if (const auto status = domain::rgw::check_bucket_public_access(dpp, current, current_attrs, change);
          status < 0) { return std::unexpected(status); }

      domain::rgw::apply_bucket_attributes(change, current_attrs);

      return detail::rados_bucket_update<std::monostate> {};
    },
    [&dpp, &rados, y](RGWBucketInfo& current, rados_bucket_attrs& current_attrs) {
      return rados.ctl.bucket->set_bucket_instance_attrs(
        current, current_attrs, &current.objv_tracker, y, &dpp);
    }).transform([](std::monostate) {});
}

} // namespace rgw::salad::integration
