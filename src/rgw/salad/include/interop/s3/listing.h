// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEROP_S3_LISTING_H
 #define RGW_SALAD_INTEROP_S3_LISTING_H

#include "model/data.h"
#include "operation/listing_plan.h"

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace rgw::salad::interop {

inline constexpr std::string_view s3_null_version_id = "null";

struct s3_version_position_view final {
  std::string_view key;
  std::string_view version_id;
};

struct s3_object_listing_response_position_view final {
  std::string_view next_marker;
};

struct s3_object_listing_v2_response_position_view final {
  std::string_view next_continuation_token;
};

enum struct s3_list_versions_entry_kind : std::uint8_t {
  version,
  delete_marker
};

struct s3_list_versions_entry_view final {
  const data::bucket_index_entry& entry;
  s3_list_versions_entry_kind kind;
  std::string_view key;
  std::string_view version_id;
  bool is_latest = false;
};

struct s3_object_listing_request_view final {
  data::bucket_identity bucket;
  std::string_view prefix;
  std::string_view delimiter;
  std::string_view marker;
  std::string_view key_marker;
  std::string_view version_id_marker;
  std::string_view continuation_token;
  std::string_view start_after;
  std::string_view ns;
  bool allow_unordered = false;
  std::optional<data::object_count> limit;
};

constexpr data::object_list_cursor
object_cursor_from_s3_marker(const std::string_view marker)
{
  return {
    .name = std::string { marker }
  };
}

constexpr std::string
object_instance_from_s3_version_id(const std::string_view version_id)
{
  return s3_null_version_id == version_id ? std::string {}
                                          : std::string { version_id };
}

constexpr data::object_list_cursor
object_cursor_from_s3_version_marker(const std::string_view key_marker,
                                     const std::string_view version_id_marker)
{
  if (version_id_marker.empty()) {
    // Key-only ListVersions markers resume at the named key to match RGW.
    return {
      .name = std::string { key_marker }
    };
  }

  // Version-id markers resume after the resolved version row.
  return {
    .name = std::string { key_marker },
    .instance = object_instance_from_s3_version_id(version_id_marker),
    .exact_instance = true
  };
}

constexpr std::string_view
s3_visible_version_id(const std::string_view instance) noexcept
{
  // Existing S3 listing output renders the internal empty instance as "null".
  return instance.empty() ? s3_null_version_id
                          : instance;
}

constexpr s3_version_position_view
s3_version_position_for(const data::object_list_cursor& cursor) noexcept
{
  return {
    .key = cursor.name,
    .version_id = s3_visible_version_id(cursor.instance)
  };
}

constexpr s3_version_position_view
s3_version_position_for(const data::object_list_cursor&& cursor) noexcept = delete;

constexpr s3_list_versions_entry_kind
s3_list_versions_entry_kind_for(const data::bucket_index_entry& entry) noexcept
{
  return data::object_kind::delete_marker == entry.kind
    ? s3_list_versions_entry_kind::delete_marker
    : s3_list_versions_entry_kind::version;
}

constexpr bool
s3_list_versions_entry_is_latest(const data::bucket_index_entry& entry) noexcept
{
  return data::version_visibility::current == entry.visibility;
}

constexpr s3_list_versions_entry_view
s3_list_versions_entry_for(const data::bucket_index_entry& entry) noexcept
{
  return {
    .entry = entry,
    .kind = s3_list_versions_entry_kind_for(entry),
    .key = entry.object.name,
    .version_id = s3_visible_version_id(entry.object.instance),
    .is_latest = s3_list_versions_entry_is_latest(entry)
  };
}

template <typename VersionFnT, typename DeleteMarkerFnT>
constexpr void
for_each_s3_list_versions_entry(const data::object_list_page& page,
                                VersionFnT&& version_fn,
                                DeleteMarkerFnT&& delete_marker_fn)
{
  for (const auto& entry : page.objects) {
    const auto view = s3_list_versions_entry_for(entry);

    if (s3_list_versions_entry_kind::delete_marker == view.kind) {
      std::invoke(delete_marker_fn, view);
      continue;
    }

    std::invoke(version_fn, view);
  }
}

constexpr bool s3_has_next_position(const data::object_list_page& page) noexcept
{
  return page.truncated &&
         !page.next_marker.name.empty();
}

namespace detail {

template <typename PositionT>
constexpr std::optional<PositionT>
s3_next_position(const data::object_list_page& page, PositionT position)
{
  if (!s3_has_next_position(page)) {
    return std::nullopt;
  }

  return position;
}

} // namespace detail

constexpr std::optional<s3_object_listing_response_position_view>
s3_list_objects_next_position(const data::object_list_page& page) noexcept
{
  return detail::s3_next_position(page, s3_object_listing_response_position_view {
    .next_marker = page.next_marker.name
  });
}

constexpr std::optional<s3_object_listing_v2_response_position_view>
s3_list_objects_v2_next_position(const data::object_list_page& page) noexcept
{
  return detail::s3_next_position(page, s3_object_listing_v2_response_position_view {
    .next_continuation_token = page.next_marker.name
  });
}

constexpr std::optional<s3_version_position_view>
s3_list_versions_next_position(const data::object_list_page& page) noexcept
{
  return detail::s3_next_position(page, s3_version_position_for(page.next_marker));
}

constexpr data::listing_order
s3_listing_order(const bool allow_unordered) noexcept
{
  return allow_unordered ? data::listing_order::unordered
                         : data::listing_order::ordered;
}

namespace detail {

constexpr data::object_list_request
s3_listing_request_base(const s3_object_listing_request_view& request)
{
  return {
    .bucket = request.bucket,
    .prefix = std::string { request.prefix },
    .delimiter = std::string { request.delimiter },
    .ns = std::string { request.ns },
    .order = s3_listing_order(request.allow_unordered),
    .limit = request.limit
  };
}

} // namespace detail

constexpr data::object_list_request
request_from_s3_list_objects(const s3_object_listing_request_view& request)
{
  auto out = detail::s3_listing_request_base(request);
  out.marker = object_cursor_from_s3_marker(request.marker);

  return out;
}

constexpr data::object_list_request
request_from_s3_list_objects_v2(const s3_object_listing_request_view& request)
{
  auto out = detail::s3_listing_request_base(request);
  out.continuation = object_cursor_from_s3_marker(request.continuation_token);
  out.start_after = request.start_after;

  return out;
}

constexpr data::object_list_request
request_from_s3_list_versions(const s3_object_listing_request_view& request)
{
  auto out = detail::s3_listing_request_base(request);
  out.marker = object_cursor_from_s3_version_marker(request.key_marker,
                                                   request.version_id_marker);
  out.include_versions = true;

  return out;
}

constexpr operation::object_listing_preplan
prepare_s3_list_versions(const s3_object_listing_request_view& request)
{
  return operation::prepare_object_listing(request_from_s3_list_versions(request));
}

} // namespace rgw::salad::interop

#endif // RGW_SALAD_INTEROP_S3_LISTING_H
