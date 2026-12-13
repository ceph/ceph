// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_bucket_delete.h"
#include "salad/implementation/diagnostics.h"

#include "salad/attachment/serve.h"

#include "common/dout_fmt.h"
#include "driver/rados/buckets.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_common.h"
#include "rgw_multipart_meta_filter.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <iterator>
#include <map>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace rgw::salad::integration {

namespace {

constexpr std::array<std::string_view, 5> unsupported_side_state {
  RGW_ATTR_LC,
  RGW_ATTR_BUCKET_NOTIFICATION,
  RGW_ATTR_BUCKET_LOGGING,
  RGW_ATTR_BUCKET_LOGGING_SOURCES,
  RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID
};

bool has_unsupported_side_state(
  const std::map<std::string, ceph::buffer::list>& attrs)
{
  return std::ranges::any_of(attrs, [](const auto& attr) {
    return std::ranges::contains(unsupported_side_state, attr.first);
  });
}

auto owner_buckets_object(RGWRados& rados, const rgw_owner& owner)
{
  return std::visit([&rados](const auto& identity) {
    return rgwrados::buckets::get_owner_buckets_obj(
      *rados.svc.user, *rados.svc.zone, identity);
  }, owner);
}

auto has_incomplete_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const optional_yield y) -> std::expected<bool, int>
{
  RGWRados::Bucket target {&rados, bucket};
  RGWRados::Bucket::List listing {&target};
  listing.params.ns = RGW_OBJ_NS_MULTIPART;
  listing.params.allow_unordered = true;
  listing.params.access_list_filter = MultipartMetaFilter;

  std::vector<rgw_bucket_dir_entry> rows;
  std::map<std::string, bool> prefixes;
  auto truncated = false;
  const auto ret = listing.list_objects(
    &dpp, 1, &rows, &prefixes, &truncated, y);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return !std::empty(rows);
}

// Notification-v1 stores per-bucket state outside the bucket attributes. A
// notification-v2 cluster no longer creates this object, so an existing one
// requires the compatibility cleanup path:
auto has_v1_notifications(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const optional_yield y) -> std::expected<bool, int>
{
  auto object = std::string {"pubsub."};
  object.append(bucket.bucket.tenant)
        .append(".bucket.")
        .append(bucket.bucket.name)
        .append("/")
        .append(bucket.bucket.marker);

  const auto ret = rgw_stat_system_obj(
    &dpp, rados.svc.sysobj, rados.svc.zone->get_zone_params().log_pool,
    object, nullptr, nullptr, nullptr, y);

  if (-ENOENT == ret) {
    return false;
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return true;
}

auto entrypoint_no_longer_names(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_bucket& bucket,
  const optional_yield y) -> std::expected<bool, int>
{
  RGWBucketEntryPoint entrypoint;
  const auto ret = rados.ctl.bucket->read_bucket_entrypoint_info(
    bucket, &entrypoint, y, &dpp);

  if (-ENOENT == ret) {
    return true;
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return entrypoint.bucket.bucket_id != bucket.bucket_id;
}

} // namespace

auto try_delete_rados_bucket(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  std::map<std::string, ceph::buffer::list>& attrs,
  const bucket_delete_route_features features,
  const optional_yield y) noexcept
  -> std::expected<std::optional<rados_bucket_delete_receipt>, int>
try
{
  if (!supports_bucket_delete_route(features) ||
      !route_enabled(dpp, request_route::delete_bucket) ||
      has_unsupported_side_state(attrs)) {
    return std::optional<rados_bucket_delete_receipt> {};
  }

  const auto v1_notifications = has_v1_notifications(
    dpp, rados, bucket, y);

  if (!v1_notifications) {
    return std::unexpected {v1_notifications.error()};
  }

  if (*v1_notifications) {
    return std::optional<rados_bucket_delete_receipt> {};
  }

  const auto multipart = has_incomplete_multipart_upload(
    dpp, rados, bucket, y);

  if (!multipart) {
    return std::unexpected {multipart.error()};
  }

  if (*multipart) {
    return std::optional<rados_bucket_delete_receipt> {};
  }

  auto& cluster = *rados.get_rados_handle();
  const auto owner_object = owner_buckets_object(rados, bucket.owner);
  const auto stats = rados.ctl.bucket->sync_owner_stats(
    &dpp, cluster, bucket.owner, bucket, y, nullptr);

  if (stats < 0) {
    ldpp_dout_fmt(
      &dpp, 1, "SALad failed to sync owner stats before bucket deletion: {}",
      stats);
  }

  RGWObjVersionTracker entrypoint;
  const auto deletion = rados.delete_bucket(
    bucket, attrs, entrypoint, y, &dpp, true);
  auto post_commit_error = std::optional<int> {};

  if (deletion < 0) {
    const auto removed = entrypoint_no_longer_names(
      dpp, rados, bucket.bucket, y);

    if (!removed) {
      return std::unexpected {removed.error()};
    }

    if (!*removed) {
      return std::unexpected {deletion};
    }

    post_commit_error = deletion;
  }

  const auto unlink = rgwrados::buckets::remove(
    &dpp, y, cluster, owner_object, bucket.bucket);

  if (unlink < 0 && !post_commit_error) {
    post_commit_error = unlink;
  }

  return std::optional {rados_bucket_delete_receipt {
    .post_commit_error = post_commit_error
  }};
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad bucket deletion failed");

  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
