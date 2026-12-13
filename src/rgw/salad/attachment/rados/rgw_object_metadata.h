// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_METADATA_H
#define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_METADATA_H

#include "model/data.h"
#include "operation/metadata.h"
#include "plumbing/rgw_bridge.h"
#include "salad/attachment/rados/rgw_object_metadata_route.h"
#include "salad/implementation/object_metadata_value.h"

#include "common/ceph_time.h"
#include "driver/rados/rgw_rados.h"
#include "rgw_common.h"
#include <ceph-datum.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace ceph::salad::datum {

namespace integration = rgw::salad::integration;

// Strings and attribute buffers own their storage. The session retains the
// native read state; it does not borrow the RGWObjState passed to projection.
template <>
struct ownership_traits<integration::rgw_object_metadata_result>
 : std::true_type
{};

} // namespace ceph::salad::datum

namespace rgw::salad::integration {

namespace data = rgw::salad::data;
namespace op = rgw::salad::operation;
namespace bridge = rgw::salad::plumbing::rgw_bridge;

using rgw_object_metadata_route_result =
  std::expected<op::metadata_result<rgw_object_metadata_result>,
                object_metadata_fallback_reason>;

constexpr std::optional<object_metadata_fallback_reason> fallback_reason_for(
  const op::object_metadata_status status) noexcept
{
  using enum op::object_metadata_status;

  switch (status) {
  default:
  case invalid:
    return object_metadata_fallback_reason::invalid_metadata;
  case corrupt:
    return object_metadata_fallback_reason::corrupt_metadata;
  case unsupported_schema:
    return object_metadata_fallback_reason::unsupported_schema;
  case found:
  case current_missing:
  case version_missing:
  case delete_marker:
    return std::nullopt;
  }
}

inline buffer::list attr_buffer_for(const std::span<const std::byte> value)
{
  buffer::list buffer;

  if (!std::empty(value)) {
    buffer.append(
      reinterpret_cast<const char *>(value.data()), std::size(value));
  }

  return buffer;
}

// Convert SALad attrs back into RGW's response attr map:
inline rgw_object_attributes rgw_attrs_for(
  const std::span<const data::object_attr> attrs)
{
  rgw_object_attributes result;

  for (const auto& attr : attrs) {
    result.insert_or_assign(attr.name, attr_buffer_for(attr.value));
  }

  return result;
}

inline std::string_view metadata_attr_name(const data::object_attr& attr)
{
  return attr.name;
}

inline std::string_view metadata_attr_name(
  const rgw_object_attributes::value_type& attr)
{
  return attr.first;
}

template <typename AttrsT>
inline bool has_logical_manifest(const AttrsT& attrs)
{
  static constexpr auto manifest_attrs = std::to_array<std::string_view>({
    RGW_ATTR_USER_MANIFEST,
    RGW_ATTR_SLO_MANIFEST
  });

  return std::ranges::any_of(attrs, [](const auto& attr) {
    return std::ranges::contains(manifest_attrs, metadata_attr_name(attr));
  });
}

template <typename MetadataT>
requires requires(const MetadataT& metadata) {
  metadata.attrs;
}
inline bool has_logical_manifest(const MetadataT& metadata)
{
  return has_logical_manifest(metadata.attrs);
}

inline bool has_logical_manifest(
  const RGWObjState& metadata)
{
  return has_logical_manifest(metadata.attrset);
}

inline std::string attr_text_or_empty(const rgw_object_attributes& attrs,
                                      const std::string_view name)
{
  const auto found = attrs.find(std::string { name });

  return std::end(attrs) == found ? std::string {} : found->second.to_str();
}

inline data::object_storage_state object_storage_state_for(
  const data::bucket_identity& bucket,
  const RGWObjState& state)
{
  return {
    .object = bridge::object_identity_for(bucket, state.obj.key),
    .storage_version = {
      .pool = -1,
      .epoch = state.epoch
    },
    .hints = {
      .atomic = state.is_atomic,
      .compressed = state.compressed,
      .has_head_data = state.has_data,
      .prefetch_head_data = state.prefetch_data,
      .head_data_bytes = state.size
    },
    .source_zone = state.zone_short_id,
    .placement_group_version = state.pg_ver
  };
}

inline data::object_listing_fields object_listing_fields_for(
  const RGWObjState& state)
{
  return {
    .category = data::object_category::main,
    .size = state.size,
    .accounted_size = state.accounted_size,
    .mtime = bridge::convert_time(state.mtime),
    .etag = attr_text_or_empty(state.attrset, RGW_ATTR_ETAG),
    .content_type = attr_text_or_empty(state.attrset, RGW_ATTR_CONTENT_TYPE),
    .storage_class = attr_text_or_empty(state.attrset, RGW_ATTR_STORAGE_CLASS)
  };
}

inline data::object_version_record object_version_record_for(
  const data::bucket_identity& bucket,
  const RGWObjState& state)
{
  return {
    .object = bridge::object_identity_for(bucket, state.obj.key),
    .visibility = data::version_visibility::current,
    .kind = state.is_dm ? data::object_kind::delete_marker
                        : data::object_kind::normal,
    .exists = state.exists && !state.is_dm,
    .listing = object_listing_fields_for(state),
    .epoch = state.pg_ver
  };
}

inline ceph::real_time conditional_lastmod_for(
  const ceph::real_time lastmod,
  const rgw_object_attributes& attrs)
{
  const auto found = attrs.find(RGW_ATTR_INTERNAL_MTIME);

  if (std::end(attrs) == found) {
    return lastmod;
  }

  auto input = std::cbegin(found->second);
  ceph::real_time internal;
  if (!ceph::salad::datum::try_decode(internal, input)) {
    return lastmod;
  }

  return std::max(lastmod, internal);
}

// Materialize metadata only for persistence, tests, and owning route results.
inline data::object_metadata_record object_metadata_record_for(
  const data::bucket_identity& bucket,
  const RGWObjState& state,
  const std::optional<std::uint32_t> multipart_parts_count = std::nullopt)
{
  return {
    .version = object_version_record_for(bucket, state),
    .storage = object_storage_state_for(bucket, state),
    .attrs = bridge::object_attrs_for(state.attrset),
    .multipart_parts_count = multipart_parts_count
  };
}

inline op::object_metadata_request object_metadata_request_for(
  data::bucket_identity bucket,
  const rgw_obj_key& key)
{
  if (std::empty(key.instance)) {
    return {
      .object = data::object_name {
        .bucket = std::move(bucket),
        .name = key.name,
        .ns = key.ns
      }
    };
  }

  return {
    .object = data::object_identity {
      .bucket = std::move(bucket),
      .name = key.name,
      .ns = key.ns,
      .instance = key.instance
    }
  };
}

// Shape SALad metadata back into fields consumed by RGW metadata responses:
inline rgw_object_metadata_result response_fields_for(
  const op::object_metadata_view& metadata)
{
  auto attrs = rgw_attrs_for(metadata.attrs);
  const auto lastmod = bridge::convert_time(metadata.version.listing.mtime);

  return {
    .status = rgw_object_metadata_status::found,
    .version_id = metadata.version.object.instance,
    .size = metadata.version.listing.size,
    .lastmod = lastmod,
    .conditional_lastmod = lastmod,
    .attrs = std::move(attrs),
    .multipart_parts_count = metadata.multipart_parts_count
  };
}

// Native state is route-private; consume its attribute map rather than copy it:
inline rgw_object_metadata_result response_fields_for(RGWObjState&& metadata)
{
  auto attrs = std::move(metadata.attrset);

  return {
    .status = rgw_object_metadata_status::found,
    .version_id = metadata.obj.key.instance,
    .size = metadata.size,
    .lastmod = metadata.mtime,
    .conditional_lastmod = conditional_lastmod_for(metadata.mtime, attrs),
    .attrs = std::move(attrs)
  };
}

inline rgw_object_metadata_result response_fields_for(
  domain::rgw::object_metadata&& metadata)
{
  const auto lastmod = bridge::convert_time(metadata.version.listing.mtime);
  return {
    .status = rgw_object_metadata_status::found,
    .version_id = std::move(metadata.version.object.instance),
    .size = metadata.version.listing.size,
    .lastmod = lastmod,
    .conditional_lastmod = lastmod,
    .attrs = std::move(metadata.attrs),
    .multipart_parts_count = metadata.multipart_parts_count
  };
}

inline rgw_object_metadata_result response_fields_for(
  const data::object_metadata_record& metadata)
{
  return response_fields_for(op::metadata_view_for(metadata));
}

inline auto routable_response_fields_for(auto&& metadata,
  const metadata_purpose purpose = metadata_purpose::response)
  -> std::expected<rgw_object_metadata_result,
                   object_metadata_fallback_reason>
{
  static constexpr std::string_view pending = "PENDING";

  auto result = response_fields_for(
    std::forward<decltype(metadata)>(metadata));
  // Full GET/HEAD may update PENDING replication in its shared response tail.
  // Attribute views do not enter that tail or need its preparation.
  if (metadata_purpose::response == purpose) {
    const auto replication_status = result.attrs.find(RGW_ATTR_OBJ_REPLICATION_STATUS);
    if (std::end(result.attrs) != replication_status &&
        replication_status->second.contents_equal(pending.data(), std::size(pending))) {
      return std::unexpected {
        object_metadata_fallback_reason::pending_replication
      };
    }
  }

  return result;
}

// Convert a complete projected result before publishing anything to RGW:
template <typename MetadataT = data::object_metadata_record>
inline rgw_object_metadata_route_result projected_response_for(
  op::metadata_result<MetadataT> result,
  const metadata_purpose purpose = metadata_purpose::response)
{
  if (const auto fallback = fallback_reason_for(result.status)) {
    return std::unexpected { *fallback };
  }

  if (op::object_metadata_status::found != result.status) {
    if (result.metadata) {
      return std::unexpected {
        object_metadata_fallback_reason::invalid_metadata
      };
    }

    return op::metadata_result<rgw_object_metadata_result> {
      .status = result.status
    };
  }

  if (!result.metadata) {
    return std::unexpected {
      object_metadata_fallback_reason::invalid_metadata
    };
  }

  auto response = routable_response_fields_for(std::move(*result.metadata), purpose);
  if (!response) {
    return std::unexpected {response.error()};
  }

  return op::metadata_result<rgw_object_metadata_result> {
    .status = op::object_metadata_status::found,
    .metadata = std::move(*response)
  };
}

// Metadata misses lower to RGW's ordinary object-not-found result.
constexpr int rgw_ret_for(const op::object_metadata_status status) noexcept
{
  return op::object_metadata_status::found == status ? 0 : -ENOENT;
}

template <typename MetadataT>
inline int rgw_ret_for(
  const op::metadata_result<MetadataT>& result) noexcept
{
  return rgw_ret_for(result.status);
}

template <op::object_metadata_read_source SourceT>
rgw_object_metadata_route_result try_object_metadata_for(
  SourceT& source,
  const op::object_metadata_request& request,
  const object_metadata_route_features request_features = {})
{
  if (const auto fallback = fallback_reason_for(request_features)) {
    return std::unexpected { *fallback };
  }

  auto result = op::read_object_metadata(
    source, request,
    [purpose = request_features.purpose](auto&& metadata)
      -> std::expected<rgw_object_metadata_result,
                       object_metadata_fallback_reason> {
      if (metadata_purpose::response == purpose && has_logical_manifest(metadata)) {
        return std::unexpected {
          object_metadata_fallback_reason::manifest
        };
      }

      return routable_response_fields_for(
        std::forward<decltype(metadata)>(metadata), purpose);
    });

  if (const auto fallback = fallback_reason_for(result.status)) {
    return std::unexpected { *fallback };
  }

  if (op::object_metadata_status::found != result.status) {
    return op::metadata_result<rgw_object_metadata_result> {
      .status = result.status
    };
  }

  if (!result.metadata) {
    return std::unexpected {
      object_metadata_fallback_reason::invalid_metadata
    };
  }

  if (!*result.metadata) {
    return std::unexpected { result.metadata->error() };
  }

  return op::metadata_result<rgw_object_metadata_result> {
    .status = op::object_metadata_status::found,
    .metadata = std::move(result.metadata->value())
  };
}

} // namespace rgw::salad::integration

#endif
