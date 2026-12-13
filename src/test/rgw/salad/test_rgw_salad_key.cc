// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <datum/key.h>

#include <catch2/catch_test_macros.hpp>

#include "keyspace/metadata_projection.h"
#include "keyspace/object.h"
#include "codec/zpp.h"
#include "render/key.h"

#include "test_rgw_salad_samples.h"

#include <format>
#include <string>
#include <string_view>

namespace datum = ceph::salad::datum;

namespace interval = datum::interval;
namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace samples = rgw::salad::test;
namespace render = datum::render;

static_assert(render::displayable<key::version_index_entry_key>);
static_assert(render::displayable<key::metadata_source_lifecycle_identity>);
static_assert(render::displayable<key::metadata_projection_row_set>);
static_assert(!datum::serializable<key::version_index_entry_key>);

void check_bucket(const data::bucket_identity& bucket)
{
  CHECK("tenant-a" == bucket.tenant);
  CHECK("photos" == bucket.name);
  CHECK("bucket-instance" == bucket.instance);
}

void check_object_name(const data::object_name& object)
{
  check_bucket(object.bucket);
  CHECK("metadata" == object.ns);
  CHECK("2026/image.jpg" == object.name);
}

void check_object(const data::object_identity& object)
{
  check_object_name(key::name_of(object));
  CHECK("version-1" == object.instance);
}

constexpr std::string bytes_of(const datum::key::encoded_key& key)
{
  return std::string { datum::key::key_view(key) };
}

constexpr bool version_index_order_is_compile_time_capable()
{
  data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  data::object_identity object {
    .bucket = bucket,
    .name = "2026/image.jpg",
    .ns = "metadata",
    .instance = "version-1"
  };
  const auto older = key::version_index_key(object, 41);
  const auto newer = key::version_index_key(object, 42);

  return datum::key::key_view(newer) < datum::key::key_view(older);
}

constexpr bool metadata_projection_listing_order_is_canonical()
{
  const data::metadata_source_scope scope {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
  const data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const data::object_identity first {
    .bucket = bucket,
    .name = "a.jpg",
    .instance = "version-a"
  };
  auto second = first;
  second.name = "b.jpg";
  const auto current_first = key::metadata_projection_current_listing_key(
    scope, bucket, "generation-a", key::name_of(first));
  const auto current_second = key::metadata_projection_current_listing_key(
    scope, bucket, "generation-a", key::name_of(second));
  const auto exact_newer = key::metadata_projection_exact_listing_key(
    scope, bucket, "generation-a", first, 42);
  const auto exact_older = key::metadata_projection_exact_listing_key(
    scope, bucket, "generation-a", first, 41);

  return datum::key::key_view(current_first) < datum::key::key_view(current_second) &&
         datum::key::key_view(exact_newer) < datum::key::key_view(exact_older) &&
         interval::contains(
           datum::key::prefix(key::metadata_projection_current_listing_root(
             scope, bucket, "generation-a")),
           bytes_of(current_first)) &&
         interval::contains(
           datum::key::prefix(key::metadata_projection_exact_listing_root(
             scope, bucket, "generation-a")),
           bytes_of(exact_newer));
}

constexpr bool exact_object_version_queries_are_compile_time_capable()
{
  data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  data::object_identity object {
    .bucket = bucket,
    .name = "image",
    .ns = "metadata",
    .instance = "version-1"
  };
  auto prefixed_name = object;
  prefixed_name.name = "image-extra";

  return interval::contains(key::object_version_records_query(key::name_of(object)),
                            bytes_of(key::object_record_key(object))) &&
         !interval::contains(key::object_version_records_query(key::name_of(object)),
                             bytes_of(key::object_record_key(prefixed_name))) &&
         interval::contains(key::version_index_object_query(key::name_of(object)),
                            bytes_of(key::version_index_key(object, 42))) &&
         !interval::contains(key::version_index_object_query(key::name_of(object)),
                             bytes_of(key::version_index_key(prefixed_name, 42)));
}

static_assert(version_index_order_is_compile_time_capable());
static_assert(metadata_projection_listing_order_is_canonical());
static_assert(exact_object_version_queries_are_compile_time_capable());

TEST_CASE("SALAD domain keys have bounded displays",
          "[rgw][salad][key][display]")
{
  CHECK("expected" == std::format(
          "{}", key::metadata_projection_row_set::expected));

  const auto decoded = key::version_index_entry_key {
    .object = samples::sample_object(),
    .epoch = 19
  };
  const auto displayed = std::format("{}", decoded);

  CHECK(std::string::npos != displayed.find("version_index_entry_key{"));
  CHECK(std::string::npos != displayed.find("epoch=19"));
}

TEST_CASE("SALAD object keys preserve embedded NULs", "[rgw][salad][key][object-key]")
{
  constexpr auto embedded_nul = std::string_view { "a\0b", 3 };

  const data::object_name object {
    .bucket = {
      .name = "photos",
      .instance = "bucket-instance"
    },
    .name = std::string {embedded_nul},
    .ns = "metadata"
  };
  CHECK(key::decode_object_current_key(key::object_current_key(object)) == object);
}

TEST_CASE("SALad object keys bind object identity to version records",
          "[rgw][salad][key][object-key]")
{
  const auto object = samples::sample_object();
  const auto record_key = key::object_record_key(object);

  CHECK(std::vector<std::string> {
          "bucket",
          "tenant-a",
          "photos",
          "bucket-instance",
          "object",
          "metadata",
          "2026/image.jpg",
          "version-1"
        } == datum::key::segments(record_key));

  const auto decoded = key::decode_object_record_key(record_key);
  REQUIRE(decoded);
  check_object(*decoded);

  const auto query =
    key::object_record_name_query(object.bucket, object.ns, "2026/");

  CHECK(interval::contains(query, bytes_of(record_key)));
  CHECK(!interval::contains(query,
                            bytes_of(key::object_record_key({
                              .bucket = object.bucket,
                              .name = "2025/image.jpg",
                              .ns = object.ns,
                              .instance = object.instance
                            }))));
}

TEST_CASE("SALad object current keys omit version instances",
          "[rgw][salad][key][object-key]")
{
  const auto object = samples::sample_object();
  const auto current_key = key::object_current_key(object);

  CHECK(std::vector<std::string> {
          "bucket",
          "tenant-a",
          "photos",
          "bucket-instance",
          "current",
          "metadata",
          "2026/image.jpg"
        } == datum::key::segments(current_key));

  const auto decoded = key::decode_object_current_key(current_key);
  REQUIRE(decoded);
  check_object_name(*decoded);

  CHECK(!key::decode_object_current_key(key::object_record_key(object)));
}

TEST_CASE("SALad object keys separate current and version listing indexes",
          "[rgw][salad][key][object-key]")
{
  const auto object = samples::sample_object();
  constexpr data::version_epoch epoch = 42;
  const auto current_key = key::current_index_key(object);
  const auto version_key = key::version_index_key(object, epoch);

  CHECK(std::vector<std::string> {
          "bucket",
          "tenant-a",
          "photos",
          "bucket-instance",
          "index",
          "current",
          "metadata",
          "2026/image.jpg"
        } == datum::key::segments(current_key));

  CHECK(std::vector<std::string> {
          "bucket",
          "tenant-a",
          "photos",
          "bucket-instance",
          "index",
          "version",
          "metadata",
          "2026/image.jpg",
          "FFFFFFFFFFFFFFD5",
          "version-1"
        } == datum::key::segments(version_key));

  const auto decoded_current = key::decode_current_index_key(current_key);
  const auto decoded_version = key::decode_version_index_key(version_key);
  const auto decoded_version_entry =
    key::decode_version_index_entry_key(version_key);

  REQUIRE(decoded_current);
  REQUIRE(decoded_version);
  REQUIRE(decoded_version_entry);

  check_object_name(*decoded_current);
  check_object(*decoded_version);
  check_object(decoded_version_entry->object);
  CHECK(epoch == decoded_version_entry->epoch);

  CHECK(!key::decode_current_index_key(version_key));
  CHECK(!key::decode_version_index_key(current_key));
  CHECK(!key::decode_version_index_entry_key(current_key));
}

TEST_CASE("SALad object index keys expose object-name prefix queries",
          "[rgw][salad][key][object-key]")
{
  const auto object = samples::sample_object();
  auto other_bucket = object.bucket;
  other_bucket.name = "videos";
  const auto current = key::current_index_key(object);
  const auto version = key::version_index_key(object, 42);
  const auto wrong_prefix = samples::sample_bucket_index_entry(
    object.bucket, "2025/image.jpg");
  const auto wrong_bucket = samples::sample_bucket_index_entry(
    other_bucket, "2026/image.jpg");
  const auto all_current = key::current_index_query(object.bucket);
  const auto all_versions = key::version_index_query(object.bucket);
  const auto current_query =
    key::current_index_name_query(object.bucket, object.ns, "2026/");
  const auto version_query =
    key::version_index_name_query(object.bucket, object.ns, "2026/");

  CHECK(interval::contains(all_current, bytes_of(current)));
  CHECK(!interval::contains(all_current,
                            bytes_of(key::current_index_key(wrong_bucket.object))));

  CHECK(interval::contains(all_versions, bytes_of(version)));
  CHECK(!interval::contains(all_versions,
                            bytes_of(key::version_index_key(wrong_bucket))));

  CHECK(interval::contains(current_query, bytes_of(current)));
  CHECK(!interval::contains(current_query,
                            bytes_of(key::current_index_key(wrong_prefix.object))));

  CHECK(interval::contains(version_query, bytes_of(version)));
  CHECK(!interval::contains(version_query,
                            bytes_of(key::version_index_key(wrong_prefix))));
}

TEST_CASE("SALad object key queries distinguish exact versions from name prefixes",
          "[rgw][salad][key][object-key]")
{
  auto object = samples::sample_object();
  auto prefixed_name = object;
  auto other_ns = object;

  prefixed_name.name += "/thumbnail";
  other_ns.ns = "preview";

  const auto object_versions =
    key::object_version_records_query(key::name_of(object));
  const auto version_index_versions =
    key::version_index_object_query(key::name_of(object));

  CHECK(interval::contains(object_versions,
                           bytes_of(key::object_record_key(object))));
  CHECK(interval::contains(version_index_versions,
                           bytes_of(key::version_index_key(object, 42))));

  CHECK(!interval::contains(object_versions,
                            bytes_of(key::object_record_key(prefixed_name))));
  CHECK(!interval::contains(version_index_versions,
                            bytes_of(key::version_index_key(prefixed_name, 42))));

  CHECK(!interval::contains(object_versions,
                            bytes_of(key::object_record_key(other_ns))));
  CHECK(!interval::contains(version_index_versions,
                            bytes_of(key::version_index_key(other_ns, 42))));
}

TEST_CASE("SALad version index keys sort newer epochs first",
          "[rgw][salad][key][object-key]")
{
  auto object = samples::sample_object();
  const auto older = key::version_index_key(object, 41);
  const auto newer = key::version_index_key(object, 42);

  CHECK(datum::key::key_view(newer) < datum::key::key_view(older));

  object.instance = "version-2";
  const auto same_epoch_later_instance = key::version_index_key(object, 42);

  CHECK(datum::key::key_view(newer) < datum::key::key_view(same_epoch_later_instance));
}

TEST_CASE("SALad key queries subtract singleton keys from prefix scans",
          "[rgw][salad][key][object-key]")
{
  const auto bucket = samples::sample_bucket();
  const auto object = samples::sample_object();
  const data::object_name marker {
    .bucket = bucket,
    .name = "2026/03/paris.jpg",
    .ns = object.ns
  };
  const data::object_name skipped {
    .bucket = bucket,
    .name = "2026/03/z-broken-upload.tmp",
    .ns = object.ns
  };
  const data::object_name included {
    .bucket = bucket,
    .name = "2026/03/rome.jpg",
    .ns = object.ns
  };

  const auto current_2026 =
    key::current_index_name_query(bucket, object.ns, "2026/");
  const auto after_marker = datum::key::after<datum::key::byte_string_domain>(
    datum::key::key_view(key::current_index_key(marker)));
  const auto marker_bytes =
    std::string { datum::key::key_view(key::current_index_key(marker)) };
  const auto included_bytes =
    std::string { datum::key::key_view(key::current_index_key(included)) };
  const auto skipped_bytes =
    std::string { datum::key::key_view(key::current_index_key(skipped)) };
  const auto current_after_marker = interval::intersection(current_2026,
                                                           after_marker);
  const auto skipped_key = datum::key::at(key::current_index_key(skipped));
  const auto query = interval::difference(current_after_marker, skipped_key);

  CHECK(marker_bytes < included_bytes);
  CHECK(included_bytes < skipped_bytes);
  CHECK(!interval::contains(skipped_key, included_bytes));
  CHECK(interval::contains(query, included_bytes));
  CHECK(!interval::contains(query, skipped_bytes));
}

TEST_CASE("SALad metadata projection keys isolate verification rows",
          "[rgw][salad][key][metadata-projection]")
{
  const data::metadata_source_scope scope {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
  const auto bucket = samples::sample_bucket();
  const auto object = samples::sample_object();
  const auto actual_root = key::metadata_projection_exact_listing_root(
    scope, bucket, "generation-1");
  const auto expected_root = key::metadata_projection_exact_listing_root(
    scope,
    bucket,
    "generation-1",
    key::metadata_projection_row_set::expected);
  const auto actual = key::metadata_projection_exact_listing_key(
    scope, bucket, "generation-1", object, 42);
  const auto expected = key::metadata_projection_exact_listing_key(
    scope,
    bucket,
    "generation-1",
    object,
    42,
    key::metadata_projection_row_set::expected);
  const auto next_generation = key::metadata_projection_exact_listing_key(
    scope, bucket, "generation-2", object, 42);

  CHECK(datum::key::key_view(actual).starts_with(datum::key::key_view(actual_root)));
  CHECK(datum::key::key_view(expected).starts_with(datum::key::key_view(expected_root)));
  CHECK(datum::key::key_view(actual) != datum::key::key_view(expected));
  CHECK(datum::key::key_view(actual) != datum::key::key_view(next_generation));
  CHECK(key::metadata_projection_active_key(scope, bucket) !=
        key::metadata_projection_generation_state_key(
          scope, bucket, "generation-1"));

  auto another_scope = scope;
  another_scope.zone_id = "zone-b";

  CHECK(key::metadata_projection_active_key(scope, bucket) !=
        key::metadata_projection_active_key(another_scope, bucket));
}
