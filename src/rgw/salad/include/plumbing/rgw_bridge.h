// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_PLUMBING_RGW_BRIDGE_H
 #define RGW_SALAD_PLUMBING_RGW_BRIDGE_H

#include "model/data.h"
#include "operation/resource_snapshot.h"

#include "cls/rgw/cls_rgw_types.h"
#include "rgw_common.h"

#include <ceph-datum.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::plumbing::rgw_bridge {

namespace datum = ceph::salad::datum;

inline operation::user_principal_identity principal_identity_for(
  const rgw_user& principal)
{
  return {
    .tenant = principal.tenant,
    .ns = principal.ns,
    .id = principal.id
  };
}

inline operation::account_principal_identity principal_identity_for(
  const rgw_account_id& principal)
{
  return {
    .id = principal
  };
}

inline operation::principal_identity principal_identity_for(
  const rgw_owner& principal)
{
  return std::visit<operation::principal_identity>(
    [](const auto& identity) {
      return principal_identity_for(identity);
    },
    principal);
}

inline operation::principal_snapshot principal_snapshot_for(
  const rgw_owner& principal,
  const std::string_view tenant)
{
  return {
    .identity = principal_identity_for(principal),
    .request_tenant = std::string {tenant}
  };
}

constexpr data::object_time convert_time(const ceph::real_time time)
{
  return data::object_time {
    std::chrono::duration_cast<std::chrono::nanoseconds>(
      time.time_since_epoch())
  };
}

inline ceph::real_time convert_time(const data::object_time time)
{
  return ceph::real_time {
    std::chrono::duration_cast<ceph::real_time::duration>(
      time.time_since_epoch())
  };
}

// Adapt nullable RGW request fields at the edge without extending their
// pointer representation into SALad:
inline std::optional<std::string_view> optional_string_view(
  const char *value) noexcept
{
  return value
    ? std::optional {std::string_view {value}}
    : std::nullopt;
}

inline std::optional<data::object_time> optional_object_time(
  const ceph::real_time *value) noexcept
{
  return value
    ? std::optional {convert_time(*value)}
    : std::nullopt;
}

inline data::bucket_identity bucket_identity_for(const rgw_bucket& bucket)
{
  return {
    .tenant = bucket.tenant,
    .name = bucket.name,
    .instance = bucket.bucket_id
  };
}

inline data::bucket_identity bucket_identity_for(rgw_bucket&& bucket)
{
  return {
    .tenant = std::move(bucket.tenant),
    .name = std::move(bucket.name),
    .instance = std::move(bucket.bucket_id)
  };
}

inline operation::bucket_snapshot bucket_snapshot_for(
  const RGWBucketInfo& bucket)
{
  return {
    .identity = bucket_identity_for(bucket.bucket),
    .suspended = 0 != (bucket.flags & BUCKET_SUSPENDED)
  };
}

inline rgw_bucket rgw_bucket_for(const data::bucket_identity& bucket)
{
  return {
    bucket.tenant,
    bucket.name,
    bucket.instance
  };
}

inline rgw_bucket rgw_bucket_for(data::bucket_identity&& bucket)
{
  rgw_bucket result;
  result.tenant = std::move(bucket.tenant);
  result.name = std::move(bucket.name);
  result.bucket_id = std::move(bucket.instance);

  return result;
}

inline data::object_category object_category_for(const RGWObjCategory category)
{
  switch (category) {
  case RGWObjCategory::None:
    return data::object_category::none;
  case RGWObjCategory::Main:
    return data::object_category::main;
  case RGWObjCategory::Shadow:
    return data::object_category::shadow;
  case RGWObjCategory::MultiMeta:
    return data::object_category::multipart_upload_metadata;
  case RGWObjCategory::CloudTiered:
    return data::object_category::cloud_tiered;
  case RGWObjCategory::MultiPart:
    return data::object_category::multipart_part;
  }

  std::unreachable();
}

constexpr data::restore_status restore_status_for(const std::uint8_t status)
{
  switch (status) {
  case 1:
    return data::restore_status::ongoing;
  case 2:
    return data::restore_status::complete;
  default:
    return data::restore_status::none;
  }
}

inline std::optional<data::object_time> restore_expiry_for(
  const ceph::real_time expiry)
{
  if (expiry == ceph::real_time {}) {
    return std::nullopt;
  }

  return convert_time(expiry);
}

inline data::object_listing_fields listing_fields_for(
  const rgw_bucket_dir_entry_meta& meta)
{
  return {
    .category = object_category_for(meta.category),
    .size = meta.size,
    .accounted_size = meta.accounted_size,
    .mtime = convert_time(meta.mtime),
    .owner = {
      .id = meta.owner,
      .display_name = meta.owner_display_name
    },
    .etag = meta.etag,
    .content_type = meta.content_type,
    .storage_class = meta.storage_class,
    .user_data = meta.user_data,
    .appendable = meta.appendable,
    .restore = restore_status_for(meta.restore_status),
    .restore_expiry = restore_expiry_for(meta.restore_expiry_date)
  };
}

inline data::object_identity object_identity_for(
  data::bucket_identity bucket,
  const rgw_obj_key& object)
{
  return {
    .bucket = std::move(bucket),
    .name = object.name,
    .ns = object.ns,
    .instance = object.instance
  };
}

inline data::object_identity object_identity_for(
  const data::bucket_identity& bucket,
  const cls_rgw_obj_key& key)
{
  return object_identity_for(bucket, rgw_obj_key { key });
}

inline data::object_identity object_identity_for(
  const rgw_bucket& bucket,
  const rgw_obj_key& object)
{
  return object_identity_for(bucket_identity_for(bucket), object);
}

// Transfer an RGW object's identifying strings without allocating:
inline data::object_identity object_identity_for(rgw_obj&& object) noexcept
{
  return {
    .bucket = {
      .tenant = std::move(object.bucket.tenant),
      .name = std::move(object.bucket.name),
      .instance = std::move(object.bucket.bucket_id)
    },
    .name = std::move(object.key.name),
    .ns = std::move(object.key.ns),
    .instance = std::move(object.key.instance)
  };
}

inline std::vector<std::byte> attr_value_for(const buffer::list& value)
{
  std::vector<std::byte> bytes(value.length());

  datum::copy(value, bytes);

  return bytes;
}

inline std::vector<data::object_attr> object_attrs_for(
  const std::map<std::string, buffer::list>& attrs)
{
  std::vector<data::object_attr> result;
  result.reserve(std::size(attrs));

  for (const auto& [name, value] : attrs) {
    result.push_back({
      .name = name,
      .value = attr_value_for(value)
    });
  }

  return result;
}

constexpr data::version_visibility visibility_for(const std::uint16_t flags)
{
  if (flags & rgw_bucket_dir_entry::FLAG_CURRENT) {
    return data::version_visibility::current;
  }

  if (flags & rgw_bucket_dir_entry::FLAG_VER) {
    return data::version_visibility::noncurrent;
  }

  return data::version_visibility::current;
}

constexpr data::version_visibility visibility_for(
  const rgw_bucket_dir_entry& entry)
{
  return visibility_for(entry.flags);
}

constexpr data::object_kind object_kind_for(const std::uint16_t flags)
{
  return (flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER)
           ? data::object_kind::delete_marker
           : data::object_kind::normal;
}

constexpr data::object_kind object_kind_for(const rgw_bucket_dir_entry& entry)
{
  return object_kind_for(entry.flags);
}

inline data::bucket_index_entry bucket_index_entry_for(
  const data::bucket_identity& bucket,
  const rgw_obj_key& object,
  const rgw_bucket_dir_entry& entry)
{
  return {
    .object = object_identity_for(bucket, object),
    .epoch = entry.versioned_epoch,
    .exists = entry.exists,
    .visibility = visibility_for(entry),
    .kind = object_kind_for(entry),
    .common_prefix = entry.is_common_prefix(),
    .listing = listing_fields_for(entry.meta)
  };
}

inline data::bucket_index_entry bucket_index_entry_for(
  const data::bucket_identity& bucket,
  const rgw_bucket_dir_entry& entry)
{
  return bucket_index_entry_for(bucket, rgw_obj_key { entry.key }, entry);
}

inline data::object_version_record object_version_record_for(
  const data::bucket_identity& bucket,
  const rgw_obj_key& object,
  const rgw_bucket_dir_entry& entry)
{
  return {
    .object = object_identity_for(bucket, object),
    .visibility = visibility_for(entry),
    .kind = object_kind_for(entry),
    .exists = entry.exists,
    .listing = listing_fields_for(entry.meta),
    .epoch = entry.versioned_epoch
  };
}

inline data::object_version_record object_version_record_for(
  const data::bucket_identity& bucket,
  const rgw_bucket_dir_entry& entry)
{
  return object_version_record_for(bucket, rgw_obj_key { entry.key }, entry);
}

} // namespace rgw::salad::plumbing::rgw_bridge

#endif // RGW_SALAD_PLUMBING_RGW_BRIDGE_H
