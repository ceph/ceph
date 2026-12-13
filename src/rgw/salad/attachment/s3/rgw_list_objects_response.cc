// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/s3/rgw_list_objects_response.h"
#include "salad/implementation/xml_output.h"

#include "rgw_common.h"
#include "rgw_placement_types.h"

#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <string>
#include <utility>

namespace rgw::salad::attachment::s3 {

namespace {

constexpr std::string_view xml_header =
  "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
constexpr std::string_view xml_namespace =
  " xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";

using domain::rgw::xml_output;

void append_integer(xml_output& output, const std::string_view name,
                    const auto value)
{
  std::array<char, 32> encoded;
  const auto [end, ec] = std::to_chars(
    std::begin(encoded), std::end(encoded), value);

  if (std::errc {} != ec) {
    std::unreachable();
  }

  output.element(name, std::string_view {std::begin(encoded), end});
}

void append_time(xml_output& output,
                 const std::string_view name,
                 const data::object_time time,
                 const bool exact_seconds)
{
  std::array<char, 32> encoded {};
  const auto selected = exact_seconds
    ? std::chrono::time_point_cast<std::chrono::seconds>(time)
    : time;
  const auto rgw_time = ceph::real_time {
    std::chrono::duration_cast<ceph::real_time::duration>(
      selected.time_since_epoch())
  };

  rgw_to_iso8601(rgw_time, std::begin(encoded),
                 static_cast<int>(std::size(encoded)));
  output.element(name, std::begin(encoded));
}

void append_urlsafe_element(xml_output& output, const std::string_view name,
                            const std::string& value,
                            const bool encode,
                            const bool encode_slash = true)
{
  if (encode) {
    output.append('<');
    output.append(name);
    output.append('>');
    output.escaped_url(value, encode_slash);
    output.append("</");
    output.append(name);
    output.append('>');

    return;
  }

  output.element(name, value);
}

void append_delimiter(
  xml_output& output, const object_listing_response_options& options)
{
  if (object_listing_response_kind::versions == options.kind ||
      !options.url_encode) {
    output.element("Delimiter", options.delimiter);

    return;
  }

  append_urlsafe_element(
    output, "Delimiter", std::string {options.delimiter}, true, false);
}

void append_owner(xml_output& output, const data::owner_identity& owner)
{
  output.append("<Owner>");
  output.element("ID", owner.id);

  if (!std::empty(owner.display_name)) {
    output.element("DisplayName", owner.display_name);
  }

  output.append("</Owner>");
}

void append_restore_status(
  xml_output& output, const operation::object_listing_row& row)
{
  if (data::restore_status::none == row.restore) {
    return;
  }

  output.append("<RestoreStatus>");
  output.element("IsRestoreInProgress",
                 data::restore_status::ongoing == row.restore
                   ? "true" : "false");

  if (data::restore_status::complete == row.restore && row.restore_expiry) {
    append_time(output, "RestoreExpiryDate", *row.restore_expiry, false);
  }

  output.append("</RestoreStatus>");
}

void append_common_header(xml_output& output,
                          const operation::object_listing_page& page,
                          const object_listing_response_options& options)
{
  if (!std::empty(page.bucket.tenant)) {
    output.element("Tenant", page.bucket.tenant);
  }

  output.element("Name", page.bucket.name);
  output.element("Prefix", options.prefix);
  append_integer(output, "MaxKeys", options.max);

  if (!std::empty(options.delimiter)) {
    append_delimiter(output, options);
  }

  output.element("IsTruncated",
                 0 != options.max && page.truncated ? "true" : "false");

  for (const auto& prefix : page.common_prefixes) {
    output.append("<CommonPrefixes>");
    append_urlsafe_element(
      output, "Prefix", prefix, options.url_encode, false);
    output.append("</CommonPrefixes>");
  }
}

void append_listing_row(xml_output& output,
                        const operation::object_listing_row& row,
                        const object_listing_response_options& options)
{
  output.append("<Contents>");
  append_urlsafe_element(output, "Key", row.name, options.url_encode);
  append_time(output, "LastModified", row.mtime, true);
  output.append("<ETag>&quot;");
  output.escaped(row.etag);
  output.append("&quot;</ETag>");
  append_integer(output, "Size", row.size);
  output.element("StorageClass",
                 rgw_placement_rule::get_canonical_storage_class(
                   row.storage_class));

  if (options.fetch_restore_status) {
    append_restore_status(output, row);
  }

  if (object_listing_response_kind::v1 == options.kind ||
      options.fetch_owner) {
    append_owner(output, row.owner);
  }

  output.element("Type",
                 row.appendable ? "Appendable" : "Normal");
  output.append("</Contents>");
}

void append_version_row(xml_output& output,
                        const operation::object_listing_row& row,
                        const object_listing_response_options& options)
{
  const auto delete_marker = data::object_kind::delete_marker == row.kind;
  output.append(delete_marker ? "<DeleteMarker>" : "<Version>");
  append_urlsafe_element(output, "Key", row.name, options.url_encode);
  output.element("VersionId",
                 std::empty(row.instance) ? "null" : row.instance);
  output.element("IsLatest",
                 data::version_visibility::current == row.visibility
                   ? "true" : "false");
  append_time(output, "LastModified", row.mtime, true);

  if (!delete_marker) {
    output.append("<ETag>&quot;");
    output.escaped(row.etag);
    output.append("&quot;</ETag>");
    append_integer(output, "Size", row.size);
    output.element("StorageClass",
                   rgw_placement_rule::get_canonical_storage_class(
                     row.storage_class));

    if (options.fetch_restore_status) {
      append_restore_status(output, row);
    }
  }

  append_owner(output, row.owner);
  output.element("Type",
                 row.appendable ? "Appendable" : "Normal");
  output.append(delete_marker ? "</DeleteMarker>" : "</Version>");
}

void write_list_objects_v1(xml_output& output,
                           const operation::object_listing_page& page,
                           const object_listing_response_options& options)
{
  append_common_header(output, page, options);

  for (const auto& row : page.rows) {
    append_listing_row(output, row, options);
  }

  output.element("Marker", options.marker);

  if (page.truncated && !std::empty(page.next_marker.name)) {
    append_urlsafe_element(output, "NextMarker", page.next_marker.name,
                           options.url_encode);
  }
}

void write_list_objects_v2(xml_output& output,
                           const operation::object_listing_page& page,
                           const object_listing_response_options& options)
{
  append_common_header(output, page, options);

  for (const auto& row : page.rows) {
    append_listing_row(output, row, options);
  }

  if (options.continuation_token_present) {
    output.element("ContinuationToken", options.continuation_token);
  }

  if (page.truncated && !std::empty(page.next_marker.name)) {
    output.element("NextContinuationToken", page.next_marker.name);
  }

  append_integer(output, "KeyCount",
                 std::size(page.rows) + std::size(page.common_prefixes));

  if (options.start_after_present) {
    output.element("StartAfter", options.start_after);
  }
}

void write_list_versions(xml_output& output,
                         const operation::object_listing_page& page,
                         const object_listing_response_options& options)
{
  append_common_header(output, page, options);
  output.element("KeyMarker", options.marker);
  output.element("VersionIdMarker", options.version_marker);

  if (page.truncated && !std::empty(page.next_marker.name)) {
    append_urlsafe_element(output, "NextKeyMarker", page.next_marker.name,
                           options.url_encode);
    output.element("NextVersionIdMarker",
                   std::empty(page.next_marker.instance)
                     ? "null" : page.next_marker.instance);
  }

  for (const auto& row : page.rows) {
    append_version_row(output, row, options);
  }
}

} // namespace

void detail::write_object_listing_xml(
  const operation::object_listing_page& page,
  const object_listing_response_options& options,
  const void *context,
  const xml_write_function emit)
{
  xml_output output {context, emit};
  output.append(xml_header);
  output.append(object_listing_response_kind::versions == options.kind
                  ? "<ListVersionsResult" : "<ListBucketResult");
  output.append(xml_namespace);

  if (options.url_encode) {
    output.element("EncodingType", "url");
  }

  switch (options.kind) {
  case object_listing_response_kind::v1:
    write_list_objects_v1(output, page, options);
    break;
  case object_listing_response_kind::v2:
    write_list_objects_v2(output, page, options);
    break;
  case object_listing_response_kind::versions:
    write_list_versions(output, page, options);
    break;
  }

  output.append(object_listing_response_kind::versions == options.kind
                  ? "</ListVersionsResult>" : "</ListBucketResult>");
  output.flush();
}

} // namespace rgw::salad::attachment::s3
