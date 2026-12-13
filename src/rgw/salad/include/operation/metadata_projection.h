// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"
#include "operation/metadata.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <expected>
#include <optional>
#include <ranges>
#include <string_view>
#include <utility>

namespace rgw::salad::operation {

// Version 5 retains checksum and multipart-count projection, admits native
// category-none delete markers, and canonicalizes them as main-category S3
// rows. This names semantics, not a binary encoding:
inline constexpr std::uint16_t metadata_projection_schema_version = 5;

enum struct metadata_projection_rejection : std::uint8_t {
  non_s3_namespace,
  non_main_category,
  synthetic_index_entry,
  hidden_version,
  invalid_object_state,
  exact_head_request,
  unordered_listing,
  appendable_object,
  manifest_object,
  transformed_object,
  cloud_tier_object,
  replication_metadata,
  duplicate_attribute,
  invalid_storage_witness
};

enum struct metadata_projection_disposition : std::uint8_t {
  projected,
  omitted,
  fallback,
  invalid
};

namespace metadata_projection_detail {

inline constexpr std::string_view user_metadata_prefix =
  "user.rgw.x-amz-meta-";
inline constexpr std::string_view encryption_attribute_prefix =
  "user.rgw.crypt.";

inline constexpr std::array projected_attributes {
  std::string_view { "user.rgw.acl" },
  std::string_view { "user.rgw.cache_control" },
  std::string_view { "user.rgw.cksum" },
  std::string_view { "user.rgw.content_disposition" },
  std::string_view { "user.rgw.content_encoding" },
  std::string_view { "user.rgw.content_language" },
  std::string_view { "user.rgw.content_type" },
  std::string_view { "user.rgw.etag" },
  std::string_view { "user.rgw.expires" },
  std::string_view { "user.rgw.idtag" },
  std::string_view { "user.rgw.object-legal-hold" },
  std::string_view { "user.rgw.object-retention" },
  std::string_view { "user.rgw.storage_class" },
  std::string_view { "user.rgw.x-amz-tagging" },
  std::string_view { "user.rgw.x-robots-tag" }
};

static_assert(std::ranges::is_sorted(projected_attributes));

constexpr bool projected_attribute(const std::string_view name) noexcept
{
  return name.starts_with(user_metadata_prefix) ||
         std::ranges::binary_search(projected_attributes, name);
}

constexpr std::optional<metadata_projection_rejection>
attribute_rejection_for(const std::string_view name) noexcept
{
  if (name == "user.rgw.x-amz-meta-static-large-object") {
    return metadata_projection_rejection::manifest_object;
  }

  if (projected_attribute(name)) {
    return std::nullopt;
  }

  if (name == "user.rgw.manifest" ||
      name == "user.rgw.user_manifest" ||
      name == "user.rgw.slo_manifest" ||
      name == "user.rgw.x-amz-website-redirect-location") {
    return metadata_projection_rejection::manifest_object;
  }

  if (name == "user.rgw.compression" ||
      name.starts_with(encryption_attribute_prefix)) {
    return metadata_projection_rejection::transformed_object;
  }

  if (name == "user.rgw.cloudtier_storage_class" ||
      name == "user.rgw.restore-status" ||
      name == "user.rgw.restore-type" ||
      name == "user.rgw.restored-at" ||
      name == "user.rgw.restore-expiry-date" ||
      name == "user.rgw.restore-versioned-epoch") {
    return metadata_projection_rejection::cloud_tier_object;
  }

  if (name == "user.rgw.amz-replication-status" ||
      name == "user.rgw.replication-trace" ||
      name == "user.rgw.replicated-at") {
    return metadata_projection_rejection::replication_metadata;
  }

  if (name == "user.rgw.append_part_num") {
    return metadata_projection_rejection::appendable_object;
  }

  return std::nullopt;
}

constexpr std::optional<metadata_projection_rejection> version_rejection_for(
  const data::object_identity& object,
  const data::version_visibility visibility,
  const data::object_kind kind,
  const bool exists,
  const data::object_listing_fields& listing) noexcept
{
  if (!object.ns.empty()) {
    return metadata_projection_rejection::non_s3_namespace;
  }

  if (data::object_category::cloud_tiered == listing.category) {
    return metadata_projection_rejection::cloud_tier_object;
  }

  const auto native_delete_marker =
    data::object_kind::delete_marker == kind &&
    data::object_category::none == listing.category;

  if (data::object_category::main != listing.category &&
      !native_delete_marker) {
    return metadata_projection_rejection::non_main_category;
  }

  if (data::version_visibility::hidden == visibility) {
    return metadata_projection_rejection::hidden_version;
  }

  if (data::object_kind::normal == kind ? !exists : exists) {
    return metadata_projection_rejection::invalid_object_state;
  }

  if (listing.appendable) {
    return metadata_projection_rejection::appendable_object;
  }

  if (data::restore_status::none != listing.restore ||
      listing.restore_expiry) {
    return metadata_projection_rejection::cloud_tier_object;
  }

  return std::nullopt;
}

constexpr void project_listing_fields(
  const data::object_kind kind,
  data::object_listing_fields& listing) noexcept
{
  listing.category = data::object_category::main;
  listing.content_type.clear();
  listing.user_data.clear();
  listing.appendable = false;
  listing.restore = data::restore_status::none;
  listing.restore_expiry.reset();

  if (data::object_kind::normal != kind) {
    listing.size = 0;
    listing.accounted_size = 0;
    listing.etag.clear();
    listing.storage_class.clear();
  }
}

constexpr bool canonical_listing_fields(
  const data::object_kind kind,
  const data::object_listing_fields& listing) noexcept
{
  if (data::object_category::main != listing.category ||
      !listing.content_type.empty() || !listing.user_data.empty() ||
      listing.appendable || data::restore_status::none != listing.restore ||
      listing.restore_expiry) {
    return false;
  }

  return data::object_kind::normal == kind ||
         (0 == listing.size && 0 == listing.accounted_size &&
          listing.etag.empty() && listing.storage_class.empty());
}

constexpr void project_storage_state(
  const data::object_kind kind,
  data::object_storage_state& storage)
{
  const auto head_data_bytes = data::object_kind::normal == kind
    ? storage.hints.head_data_bytes : 0;
  if (data::object_kind::normal != kind) {
    storage.storage_version = {};
  }

  storage.version = {};
  storage.tags = {};
  storage.hints = {
    .has_head_data = 0 != head_data_bytes,
    .head_data_bytes = head_data_bytes
  };
  storage.source_zone = 0;
  storage.placement_group_version = 0;
}

constexpr bool canonical_storage_state(
  const data::object_kind kind,
  const data::object_storage_state& storage) noexcept
{
  const auto head_data_bytes = data::object_kind::normal == kind
    ? storage.hints.head_data_bytes : 0;
  const data::object_storage_hints retained {
    .has_head_data = 0 != head_data_bytes,
    .head_data_bytes = head_data_bytes
  };
  return (data::object_kind::normal == kind ||
          data::version_clock {} == storage.storage_version) &&
         data::version_token {} == storage.version &&
         data::storage_write_tags {} == storage.tags &&
         retained == storage.hints &&
         0 == storage.source_zone && 0 == storage.placement_group_version;
}

} // namespace metadata_projection_detail

constexpr data::object_version_record object_version_record_for(
  data::bucket_index_entry entry)
{
  return {
    .object = std::move(entry.object),
    .visibility = entry.visibility,
    .kind = entry.kind,
    .exists = entry.exists,
    .listing = std::move(entry.listing),
    .epoch = entry.epoch
  };
}

constexpr std::optional<metadata_projection_rejection>
metadata_projection_rejection_for(
  const data::object_version_record& version) noexcept
{
  return metadata_projection_detail::version_rejection_for(
    version.object, version.visibility, version.kind, version.exists,
    version.listing);
}

constexpr std::optional<metadata_projection_rejection>
metadata_projection_rejection_for(
  const data::bucket_index_entry& entry) noexcept
{
  if (entry.common_prefix) {
    return metadata_projection_rejection::synthetic_index_entry;
  }

  return metadata_projection_detail::version_rejection_for(
    entry.object, entry.visibility, entry.kind, entry.exists, entry.listing);
}

constexpr std::optional<metadata_projection_rejection>
metadata_projection_rejection_for(
  const data::object_list_request& request) noexcept
{
  if (!request.ns.empty() || !request.enforce_ns) {
    return metadata_projection_rejection::non_s3_namespace;
  }

  if (data::listing_order::ordered != request.order) {
    return metadata_projection_rejection::unordered_listing;
  }

  return std::nullopt;
}

constexpr std::optional<metadata_projection_rejection>
metadata_projection_rejection_for(
  const object_metadata_request& request) noexcept
{
  const auto *object = std::get_if<data::object_name>(&request.object);
  if (nullptr == object) {
    return metadata_projection_rejection::exact_head_request;
  }

  if (!object->ns.empty()) {
    return metadata_projection_rejection::non_s3_namespace;
  }

  return std::nullopt;
}

constexpr metadata_projection_disposition
metadata_projection_disposition_for(
  const metadata_projection_rejection rejected) noexcept
{
  switch (rejected) {
  case metadata_projection_rejection::exact_head_request:
  case metadata_projection_rejection::unordered_listing:
  case metadata_projection_rejection::appendable_object:
  case metadata_projection_rejection::manifest_object:
  case metadata_projection_rejection::transformed_object:
  case metadata_projection_rejection::cloud_tier_object:
  case metadata_projection_rejection::replication_metadata:
    return metadata_projection_disposition::fallback;
  case metadata_projection_rejection::invalid_object_state:
  case metadata_projection_rejection::duplicate_attribute:
  case metadata_projection_rejection::invalid_storage_witness:
    return metadata_projection_disposition::invalid;
  case metadata_projection_rejection::non_s3_namespace:
  case metadata_projection_rejection::non_main_category:
  case metadata_projection_rejection::synthetic_index_entry:
  case metadata_projection_rejection::hidden_version:
    return metadata_projection_disposition::omitted;
  }

  std::unreachable();
}

constexpr metadata_projection_disposition
metadata_projection_disposition_for(
  const data::object_version_record& version) noexcept
{
  const auto rejected = metadata_projection_rejection_for(version);

  return rejected
    ? metadata_projection_disposition_for(*rejected)
    : metadata_projection_disposition::projected;
}

constexpr metadata_projection_disposition
metadata_projection_disposition_for(
  const data::bucket_index_entry& entry) noexcept
{
  const auto rejected = metadata_projection_rejection_for(entry);

  return rejected
    ? metadata_projection_disposition_for(*rejected)
    : metadata_projection_disposition::projected;
}

constexpr metadata_projection_disposition
metadata_projection_disposition_for(
  const data::object_list_request& request) noexcept
{
  return metadata_projection_rejection_for(request)
    ? metadata_projection_disposition::fallback
    : metadata_projection_disposition::projected;
}

constexpr metadata_projection_disposition
metadata_projection_disposition_for(
  const object_metadata_request& request) noexcept
{
  return metadata_projection_rejection_for(request)
    ? metadata_projection_disposition::fallback
    : metadata_projection_disposition::projected;
}

constexpr std::optional<metadata_projection_rejection>
metadata_projection_rejection_for(
  const data::object_metadata_record& metadata) noexcept
{
  if (const auto rejected = metadata_projection_rejection_for(
        metadata.version)) {
    return rejected;
  }

  if (metadata.version.object != metadata.storage.object) {
    return metadata_projection_rejection::invalid_storage_witness;
  }

  if (data::object_kind::normal == metadata.version.kind &&
      (metadata.storage.storage_version.pool < 0 ||
       0 == metadata.storage.storage_version.epoch)) {
    return metadata_projection_rejection::invalid_storage_witness;
  }

  if (metadata.multipart_parts_count &&
      (data::object_kind::normal != metadata.version.kind ||
       !metadata.version.exists || 0 == *metadata.multipart_parts_count ||
       !std::in_range<int>(*metadata.multipart_parts_count))) {
    return metadata_projection_rejection::invalid_object_state;
  }

  if (metadata.storage.hints.compressed) {
    return metadata_projection_rejection::transformed_object;
  }

  for (const auto& attr : metadata.attrs) {
    if (const auto rejected =
          metadata_projection_detail::attribute_rejection_for(attr.name)) {
      return rejected;
    }
  }

  return std::nullopt;
}

constexpr bool metadata_projection_admits(
  const auto& value) noexcept
{
  return !metadata_projection_rejection_for(value);
}

constexpr bool metadata_projection_preserves_attribute(
  const std::string_view name) noexcept
{
  return metadata_projection_detail::projected_attribute(name);
}

constexpr auto project_bucket_index_entry(data::bucket_index_entry entry)
  -> std::expected<data::bucket_index_entry,
                   metadata_projection_rejection>
{
  // An error is a disposition reason, not necessarily an absent S3 row:
  if (const auto rejected = metadata_projection_rejection_for(entry)) {
    return std::unexpected { *rejected };
  }

  metadata_projection_detail::project_listing_fields(entry.kind,
                                                      entry.listing);

  return entry;
}

constexpr bool canonical_bucket_index_projection(
  const data::bucket_index_entry& entry) noexcept
{
  if (!metadata_projection_admits(entry)) {
    return false;
  }

  return metadata_projection_detail::canonical_listing_fields(entry.kind,
                                                               entry.listing);
}

constexpr auto project_object_metadata(data::object_metadata_record metadata)
  -> std::expected<data::object_metadata_record,
                   metadata_projection_rejection>
{
  // An error requires fallback or source invalidation; it is never a miss:
  if (const auto rejected = metadata_projection_rejection_for(metadata)) {
    return std::unexpected { *rejected };
  }

  metadata_projection_detail::project_listing_fields(
    metadata.version.kind, metadata.version.listing);
  metadata_projection_detail::project_storage_state(
    metadata.version.kind, metadata.storage);

  std::erase_if(metadata.attrs, [](const data::object_attr& attr) {
    return !metadata_projection_preserves_attribute(attr.name);
  });

  if (!std::ranges::is_sorted(metadata.attrs, {}, &data::object_attr::name)) {
    std::ranges::sort(metadata.attrs, {}, &data::object_attr::name);
  }

  if (std::ranges::adjacent_find(metadata.attrs, {},
                                 &data::object_attr::name) !=
      std::ranges::end(metadata.attrs)) {
    return std::unexpected {
      metadata_projection_rejection::duplicate_attribute
    };
  }

  return metadata;
}

constexpr bool canonical_object_metadata_projection(
  const data::object_metadata_record& metadata) noexcept
{
  if (!metadata_projection_admits(metadata) ||
      !metadata_projection_detail::canonical_listing_fields(
        metadata.version.kind, metadata.version.listing) ||
      !metadata_projection_detail::canonical_storage_state(
        metadata.version.kind, metadata.storage) ||
      !std::ranges::is_sorted(metadata.attrs, {}, &data::object_attr::name)) {
    return false;
  }

  return std::ranges::all_of(metadata.attrs, [](const data::object_attr& attr) {
           return metadata_projection_preserves_attribute(attr.name);
         }) &&
         std::ranges::adjacent_find(metadata.attrs, {},
                                    &data::object_attr::name) ==
           std::ranges::end(metadata.attrs);
}

} // namespace rgw::salad::operation
