// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_projection.h"

#include <array>
#include <cstddef>
#include <limits>
#include <string>
#include <utility>
#include <vector>

namespace data = rgw::salad::data;
namespace operation = rgw::salad::operation;

constexpr data::bucket_identity projection_bucket {
  .tenant = "tenant",
  .name = "bucket",
  .instance = "bucket-instance"
};

constexpr data::object_version_record projected_version(
  const data::object_kind kind = data::object_kind::normal)
{
  return {
    .object = {
      .bucket = projection_bucket,
      .name = "object",
      .instance = "version"
    },
    .visibility = data::version_visibility::current,
    .kind = kind,
    .exists = data::object_kind::normal == kind,
    .listing = {
      .category = data::object_category::main,
      .size = 42,
      .mtime = data::object_time { std::chrono::nanoseconds { 7 } },
      .owner = {
        .id = "owner",
        .display_name = "Owner"
      },
      .etag = "etag",
      .storage_class = "STANDARD"
    },
    .epoch = 12
  };
}

constexpr data::bucket_index_entry projected_index_entry()
{
  const auto version = projected_version();

  return {
    .object = version.object,
    .epoch = version.epoch,
    .exists = version.exists,
    .visibility = version.visibility,
    .kind = version.kind,
    .listing = version.listing
  };
}

constexpr data::object_metadata_record projected_metadata()
{
  const auto version = projected_version();

  return {
    .version = version,
    .storage = {
      .object = version.object,
      .storage_version = {
        .pool = 8,
        .epoch = 29
      },
      .hints = {
        .head_data_bytes = version.listing.size
      }
    },
    .attrs = {
      {
        .name = "user.rgw.etag",
        .value = { std::byte { 0x31 } }
      }
    }
  };
}

constexpr bool metadata_projection_is_compile_time_capable()
{
  auto metadata = projected_metadata();
  metadata.version.listing.content_type = "text/plain";
  metadata.version.listing.user_data = "internal";
  metadata.attrs = {
    {
      .name = "user.rgw.x-amz-meta-z",
      .value = { std::byte { 0x31 } }
    },
    {
      .name = "user.rgw.internal",
      .value = { std::byte { 0x32 } }
    },
    {
      .name = "user.rgw.acl",
      .value = { std::byte { 0x33 } }
    },
    {
      .name = "user.rgw.cksum",
      .value = { std::byte { 0x34 } }
    }
  };

  const auto projected = operation::project_object_metadata(
    std::move(metadata));

  return projected &&
         operation::canonical_object_metadata_projection(*projected) &&
         3 == std::size(projected->attrs) &&
         "user.rgw.acl" == projected->attrs[0].name &&
         "user.rgw.cksum" == projected->attrs[1].name &&
         "user.rgw.x-amz-meta-z" == projected->attrs[2].name;
}

static_assert(5 == operation::metadata_projection_schema_version);
static_assert(operation::metadata_projection_admits(projected_version()));
static_assert(operation::metadata_projection_admits(projected_index_entry()));
static_assert(operation::metadata_projection_preserves_attribute(
  "user.rgw.cksum"));
static_assert(operation::metadata_projection_preserves_attribute(
  "user.rgw.x-amz-meta-owner-note"));
static_assert(operation::metadata_projection_preserves_attribute(
  "user.rgw.idtag"));
static_assert(metadata_projection_is_compile_time_capable());

TEST_CASE("SALad metadata projection admits ordinary S3 index rows",
          "[rgw][salad][projection]")
{
  auto current = projected_index_entry();
  CHECK(operation::metadata_projection_admits(current));

  current.visibility = data::version_visibility::noncurrent;
  CHECK(operation::metadata_projection_admits(current));

  current.kind = data::object_kind::delete_marker;
  current.exists = false;
  CHECK(operation::metadata_projection_admits(current));
}

TEST_CASE("SALad index projection retains only listing response fields",
          "[rgw][salad][projection]")
{
  auto row = projected_index_entry();
  row.listing.accounted_size = 41;
  row.listing.content_type = "text/plain";
  row.listing.user_data = "internal";

  const auto projected = operation::project_bucket_index_entry(
    std::move(row));

  REQUIRE(projected);
  CHECK(42 == projected->listing.size);
  CHECK(41 == projected->listing.accounted_size);
  CHECK("owner" == projected->listing.owner.id);
  CHECK("etag" == projected->listing.etag);
  CHECK("STANDARD" == projected->listing.storage_class);
  CHECK(projected->listing.content_type.empty());
  CHECK(projected->listing.user_data.empty());
  CHECK(operation::canonical_bucket_index_projection(*projected));
}

TEST_CASE("SALad delete-marker projection retains identity and ownership",
          "[rgw][salad][projection]")
{
  auto row = projected_index_entry();
  row.kind = data::object_kind::delete_marker;
  row.exists = false;
  row.listing.category = data::object_category::none;

  const auto projected = operation::project_bucket_index_entry(
    std::move(row));

  REQUIRE(projected);
  CHECK(data::object_kind::delete_marker == projected->kind);
  CHECK(data::object_category::main == projected->listing.category);
  CHECK("owner" == projected->listing.owner.id);
  CHECK(7 == projected->listing.mtime.time_since_epoch().count());
  CHECK(0 == projected->listing.size);
  CHECK(projected->listing.etag.empty());
  CHECK(projected->listing.storage_class.empty());
}

TEST_CASE("SALad metadata projection rejects rows outside its S3 domain",
          "[rgw][salad][projection]")
{
  auto row = projected_index_entry();
  row.object.ns = "multipart";
  CHECK(operation::metadata_projection_rejection::non_s3_namespace ==
        operation::metadata_projection_rejection_for(row));

  row = projected_index_entry();
  row.listing.category = data::object_category::multipart_part;
  CHECK(operation::metadata_projection_rejection::non_main_category ==
        operation::metadata_projection_rejection_for(row));
  CHECK(operation::metadata_projection_disposition::omitted ==
        operation::metadata_projection_disposition_for(row));

  row = projected_index_entry();
  row.listing.category = data::object_category::cloud_tiered;
  CHECK(operation::metadata_projection_rejection::cloud_tier_object ==
        operation::metadata_projection_rejection_for(row));
  CHECK(operation::metadata_projection_disposition::fallback ==
        operation::metadata_projection_disposition_for(row));

  row = projected_index_entry();
  row.common_prefix = true;
  CHECK(operation::metadata_projection_rejection::synthetic_index_entry ==
        operation::metadata_projection_rejection_for(row));
  CHECK(operation::metadata_projection_disposition::omitted ==
        operation::metadata_projection_disposition_for(row));
  CHECK_FALSE(operation::canonical_bucket_index_projection(row));

  const auto projected = operation::project_bucket_index_entry(row);
  REQUIRE_FALSE(projected);
  CHECK(operation::metadata_projection_rejection::synthetic_index_entry ==
        projected.error());

  row = projected_index_entry();
  row.exists = false;
  CHECK(operation::metadata_projection_rejection::invalid_object_state ==
        operation::metadata_projection_rejection_for(row));
  CHECK(operation::metadata_projection_disposition::invalid ==
        operation::metadata_projection_disposition_for(row));

  row = projected_index_entry();
  row.visibility = data::version_visibility::hidden;
  CHECK(operation::metadata_projection_disposition::omitted ==
        operation::metadata_projection_disposition_for(row));

  row = projected_index_entry();
  row.listing.appendable = true;
  CHECK(operation::metadata_projection_disposition::fallback ==
        operation::metadata_projection_disposition_for(row));

  row = projected_index_entry();
  row.listing.restore = data::restore_status::ongoing;
  CHECK(operation::metadata_projection_disposition::fallback ==
        operation::metadata_projection_disposition_for(row));
}

TEST_CASE("SALad metadata projection admits only supported request shapes",
          "[rgw][salad][projection]")
{
  data::object_list_request listing {
    .bucket = projection_bucket
  };
  CHECK(operation::metadata_projection_admits(listing));

  listing.enforce_ns = false;
  CHECK(operation::metadata_projection_rejection::non_s3_namespace ==
        operation::metadata_projection_rejection_for(listing));
  CHECK(operation::metadata_projection_disposition::fallback ==
        operation::metadata_projection_disposition_for(listing));

  listing = {
    .bucket = projection_bucket,
    .order = data::listing_order::unordered
  };
  CHECK(operation::metadata_projection_rejection::unordered_listing ==
        operation::metadata_projection_rejection_for(listing));

  const operation::object_metadata_request current {
    .object = data::object_name {
      .bucket = projection_bucket,
      .name = "object"
    }
  };
  CHECK(operation::metadata_projection_admits(current));

  const operation::object_metadata_request namespaced {
    .object = data::object_name {
      .bucket = projection_bucket,
      .name = "object",
      .ns = "multipart"
    }
  };
  CHECK(operation::metadata_projection_rejection::non_s3_namespace ==
        operation::metadata_projection_rejection_for(namespaced));

  const operation::object_metadata_request exact {
    .object = data::object_identity {
      .bucket = projection_bucket,
      .name = "object",
      .instance = "version"
    }
  };
  CHECK(operation::metadata_projection_rejection::exact_head_request ==
        operation::metadata_projection_rejection_for(exact));
  CHECK(operation::metadata_projection_disposition::fallback ==
        operation::metadata_projection_disposition_for(exact));
}

TEST_CASE("SALad metadata projection filters attrs into one canonical order",
          "[rgw][salad][projection]")
{
  auto metadata = projected_metadata();
  metadata.multipart_parts_count = 3;
  metadata.version.listing.content_type = "text/plain";
  metadata.version.listing.user_data = "internal";
  metadata.storage.version = {
    .read_version = "read-version",
    .write_version = "write-version"
  };
  metadata.storage.hints.atomic = true;
  metadata.storage.source_zone = 19;
  metadata.storage.placement_group_version = 81;
  metadata.attrs = {
    {
      .name = "user.rgw.x-amz-meta-z",
      .value = { std::byte { 0x7a } }
    },
    {
      .name = "user.rgw.idtag",
      .value = { std::byte { 0x69 } }
    },
    {
      .name = "user.rgw.acl",
      .value = { std::byte { 0x61 } }
    }
  };

  const auto projected = operation::project_object_metadata(
    std::move(metadata));

  REQUIRE(projected);
  REQUIRE(3 == std::size(projected->attrs));
  CHECK("user.rgw.acl" == projected->attrs[0].name);
  CHECK("user.rgw.idtag" == projected->attrs[1].name);
  CHECK(std::vector {std::byte {0x69}} == projected->attrs[1].value);
  CHECK("user.rgw.x-amz-meta-z" == projected->attrs[2].name);
  CHECK(projected->version.listing.content_type.empty());
  CHECK(projected->version.listing.user_data.empty());
  CHECK(projected->storage.version.read_version.empty());
  CHECK_FALSE(projected->storage.hints.atomic);
  CHECK(projected->storage.hints.has_head_data);
  CHECK(42 == projected->storage.hints.head_data_bytes);
  CHECK(0 == projected->storage.source_zone);
  CHECK(0 == projected->storage.placement_group_version);
  REQUIRE(projected->multipart_parts_count);
  CHECK(3 == *projected->multipart_parts_count);
  CHECK(operation::canonical_object_metadata_projection(*projected));
}

TEST_CASE("SALad metadata projection rejects an invalid multipart count",
          "[rgw][salad][projection]")
{
  auto metadata = projected_metadata();
  metadata.multipart_parts_count = 0;

  const auto projected = operation::project_object_metadata(
    std::move(metadata));

  REQUIRE_FALSE(projected);
  CHECK(operation::metadata_projection_rejection::invalid_object_state ==
        projected.error());

  metadata = projected_metadata();
  metadata.multipart_parts_count =
    std::numeric_limits<std::uint32_t>::max();

  const auto oversized = operation::project_object_metadata(
    std::move(metadata));

  REQUIRE_FALSE(oversized);
  CHECK(operation::metadata_projection_rejection::invalid_object_state ==
        oversized.error());
}

TEST_CASE("SALad metadata projection rejects unsupported HEAD shapes",
          "[rgw][salad][projection]")
{
  constexpr std::array cases {
    std::pair { "user.rgw.manifest",
                operation::metadata_projection_rejection::manifest_object },
    std::pair { "user.rgw.user_manifest",
                operation::metadata_projection_rejection::manifest_object },
    std::pair { "user.rgw.slo_manifest",
                operation::metadata_projection_rejection::manifest_object },
    std::pair {
      "user.rgw.x-amz-meta-static-large-object",
      operation::metadata_projection_rejection::manifest_object },
    std::pair {
      "user.rgw.x-amz-website-redirect-location",
      operation::metadata_projection_rejection::manifest_object },
    std::pair {
      "user.rgw.compression",
      operation::metadata_projection_rejection::transformed_object },
    std::pair {
      "user.rgw.crypt.mode",
      operation::metadata_projection_rejection::transformed_object },
    std::pair {
      "user.rgw.cloudtier_storage_class",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.restore-status",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.restore-type",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.restored-at",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.restore-expiry-date",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.restore-versioned-epoch",
      operation::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      "user.rgw.amz-replication-status",
      operation::metadata_projection_rejection::replication_metadata },
    std::pair {
      "user.rgw.replication-trace",
      operation::metadata_projection_rejection::replication_metadata },
    std::pair {
      "user.rgw.replicated-at",
      operation::metadata_projection_rejection::replication_metadata },
    std::pair {
      "user.rgw.append_part_num",
      operation::metadata_projection_rejection::appendable_object }
  };

  for (const auto& [name, expected] : cases) {
    auto metadata = projected_metadata();
    metadata.attrs.push_back({
      .name = std::string { name }
    });

    CHECK(operation::metadata_projection_disposition::fallback ==
          operation::metadata_projection_disposition_for(expected));

    const auto projected = operation::project_object_metadata(
      std::move(metadata));

    REQUIRE_FALSE(projected);
    CHECK(expected == projected.error());
  }
}

TEST_CASE("SALad metadata projection rejects duplicate projected attrs",
          "[rgw][salad][projection]")
{
  auto metadata = projected_metadata();
  metadata.attrs.push_back(metadata.attrs.front());

  const auto projected = operation::project_object_metadata(
    std::move(metadata));

  REQUIRE_FALSE(projected);
  CHECK(operation::metadata_projection_rejection::duplicate_attribute ==
        projected.error());
  CHECK(operation::metadata_projection_disposition::invalid ==
        operation::metadata_projection_disposition_for(projected.error()));
}

TEST_CASE("SALad metadata projection requires a normal head witness",
          "[rgw][salad][projection]")
{
  auto metadata = projected_metadata();
  metadata.storage.storage_version = {};

  const auto rejected = operation::metadata_projection_rejection_for(
    metadata);

  REQUIRE(rejected);
  CHECK(operation::metadata_projection_rejection::invalid_storage_witness ==
        *rejected);
  CHECK(operation::metadata_projection_disposition::invalid ==
        operation::metadata_projection_disposition_for(*rejected));

  metadata = projected_metadata();
  metadata.storage.object.name = "other-object";
  CHECK(operation::metadata_projection_rejection::invalid_storage_witness ==
        operation::metadata_projection_rejection_for(metadata));

  metadata = projected_metadata();
  metadata.storage.hints.compressed = true;
  CHECK(operation::metadata_projection_rejection::transformed_object ==
        operation::metadata_projection_rejection_for(metadata));

  metadata = projected_metadata();
  metadata.version.exists = false;
  CHECK(operation::metadata_projection_rejection::invalid_object_state ==
        operation::metadata_projection_rejection_for(metadata));

  auto delete_marker = projected_metadata();
  delete_marker.version = projected_version(data::object_kind::delete_marker);
  delete_marker.storage = {
    .object = delete_marker.version.object,
    .hints = {.has_head_data = true, .head_data_bytes = 42}
  };

  CHECK(operation::metadata_projection_admits(delete_marker));

  const auto projected = operation::project_object_metadata(
    std::move(delete_marker));
  REQUIRE(projected);
  CHECK(data::version_clock {} == projected->storage.storage_version);
  CHECK(data::object_storage_hints {} == projected->storage.hints);
  CHECK(operation::canonical_object_metadata_projection(*projected));
}

TEST_CASE("SALad metadata canonicality rejects source-only state",
          "[rgw][salad][projection]")
{
  CHECK_FALSE(operation::canonical_object_metadata_projection(
    projected_metadata()));

  auto source_listing = projected_metadata();
  source_listing.version.listing.content_type = "text/plain";
  CHECK_FALSE(operation::canonical_object_metadata_projection(source_listing));

  auto projected = operation::project_object_metadata(projected_metadata());
  REQUIRE(projected);

  projected->attrs.push_back(projected->attrs.front());
  CHECK_FALSE(operation::canonical_object_metadata_projection(*projected));

  projected->attrs.back().name = "user.rgw.internal";
  CHECK_FALSE(operation::canonical_object_metadata_projection(*projected));
}
