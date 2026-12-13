// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/bucket_listing_page.h"
#include "operation/object_listing.h"
#include "test_rgw_salad_kv_source.h"
#include "codec/zpp.h"

#include "test_rgw_salad_memory_source.h"
#include "test_rgw_salad_samples.h"

#include <cstdint>
#include <expected>
#include <format>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace salad_key = rgw::salad::key;
namespace op = rgw::salad::operation;
namespace render = datum::render;
namespace samples = rgw::salad::test;

static_assert(render::displayable<op::object_listing_kv_row>);
static_assert(!datum::serializable<op::object_listing_kv_row>);

namespace {

data::bucket_index_entry object_entry(std::string name)
{
  return samples::sample_bucket_index_entry(samples::sample_bucket(),
                                           std::move(name));
}

op::object_listing_scan_entry<> scan_entry(const op::object_listing_plan& plan,
                                         std::string name)
{
  return op::object_listing_scan_entry_for(plan, object_entry(std::move(name)));
}

data::bucket_index_entry version_entry(std::string name,
                                       std::string instance,
                                       const data::version_epoch epoch)
{
  auto entry = object_entry(std::move(name));
  entry.object.instance = std::move(instance);
  entry.epoch = epoch;
  entry.visibility = data::version_visibility::noncurrent;
  return entry;
}

data::object_metadata_record metadata_view_for(
  const data::object_storage_state& state)
{
  return {
    .version = {
      .object = state.object,
      .visibility = data::version_visibility::current,
      .kind = data::object_kind::normal,
      .exists = true,
      .listing = {
        .category = data::object_category::main,
        .size = state.hints.head_data_bytes,
        .accounted_size = state.hints.head_data_bytes,
        .etag = "etag-a",
        .content_type = "text/plain",
        .storage_class = "STANDARD"
      },
      .epoch = state.placement_group_version
    },
    .storage = state,
    .attrs = samples::sample_attrs()
  };
}

op::memory_read_source metadata_source_for(
  const data::object_storage_state& state)
{
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = state.object.name,
    .ns = state.object.ns
  };

  return {
    .current_pointers = {
      {
        .object = object,
        .current_instance = state.object.instance,
        .kind = data::object_kind::normal,
        .epoch = state.placement_group_version
      }
    },
    .metadata = {
      metadata_view_for(state)
    }
  };
}

std::vector<std::string> common_prefixes(const data::object_list_page& page)
{
  return std::ranges::to<std::vector<std::string>>(
    page.common_prefixes |
    std::views::transform([](const auto& prefix) -> const std::string& {
      return prefix.prefix;
    }));
}

enum struct bucket_page_error {
  unavailable
};

struct test_bucket_page_source final {
  op::bucket_listing_page page;
  std::optional<bucket_page_error> failure;
  std::string observed_marker;
  std::string observed_end_marker;
  std::uint64_t observed_limit = 0;

  std::expected<op::bucket_listing_page, bucket_page_error> read_page(
    const op::bucket_listing_request& request)
  {
    observed_marker = request.marker;
    observed_end_marker = request.end_marker;
    observed_limit = request.limit;

    if (failure) {
      return std::unexpected(*failure);
    }

    return page;
  }
};

static_assert(op::bucket_listing_page_source<test_bucket_page_source>);

} // namespace

TEST_CASE("SALad serialized KV rows redact their payloads",
          "[rgw][salad][read-source][display]")
{
  const auto row = op::object_listing_kv_row_for(
    op::object_listing_index::current, object_entry("photos/a.jpg"));
  const auto displayed = std::format("{}", row);

  CHECK(std::string::npos != displayed.find("object_listing_kv_row{"));
  CHECK(std::string::npos != displayed.find("storage_key=encoded_key{"));
  CHECK(std::string::npos != displayed.find("value=<redacted:"));
  CHECK(std::string::npos == displayed.find("hex\""));
}

TEST_CASE("SALad object namespace read lists from a narrow scan source",
          "[rgw][salad][read-source]")
{
  const data::object_list_query query {
    .bucket = samples::sample_bucket(),
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 2
  };
  const auto plan = op::plan_object_listing(query);
  op::memory_read_source source {
    .object_rows = {
      scan_entry(plan, "notes/a.txt"),
      scan_entry(plan, "photos/2026/a.txt"),
      scan_entry(plan, "photos/2026/b.txt"),
      scan_entry(plan, "photos/2027/a.txt"),
      scan_entry(plan, "photos/2028/a.txt")
    }
  };

  const auto page = op::read_object_listing(source, query);

  CHECK(page.objects.empty());
  CHECK(common_prefixes(page) == std::vector<std::string> {
    "photos/2026/",
    "photos/2027/"
  });
  CHECK(page.truncated);
  CHECK(page.next_marker.name == "photos/2027/");
  CHECK(std::size(page.objects) + std::size(page.common_prefixes) == 2);
}

TEST_CASE("SALad object namespace read resolves exact version cursors from source",
          "[rgw][salad][read-source]")
{
  auto newest = version_entry("photos/a.jpg", "version-3", 3);
  newest.visibility = data::version_visibility::current;
  auto marker = version_entry("photos/a.jpg", "version-2", 2);
  auto oldest = version_entry("photos/a.jpg", "version-1", 1);
  op::memory_read_source source {
    .object_rows = {
      op::object_listing_scan_entry_for(op::object_listing_index::version,
                                        std::move(newest)),
      op::object_listing_scan_entry_for(op::object_listing_index::version,
                                        std::move(marker)),
      op::object_listing_scan_entry_for(op::object_listing_index::version,
                                        std::move(oldest))
    }
  };
  const data::object_list_request request {
    .bucket = samples::sample_bucket(),
    .marker = {
      .name = "photos/a.jpg",
      .instance = "version-2",
      .exact_instance = true
    },
    .ns = "metadata",
    .include_versions = true,
    .limit = 1
  };

  const auto page = op::read_object_listing(source, request);

  REQUIRE(1 == std::size(page.objects));
  CHECK(page.objects.front().object.instance == "version-1");
  CHECK_FALSE(page.truncated);

  auto missing = request;
  missing.marker.instance = "missing-version";
  CHECK_THROWS_AS(op::read_object_listing(source, missing), std::invalid_argument);
}

TEST_CASE("SALad object namespace read lists canonical object-version rows",
          "[rgw][salad][read-source]")
{
  op::object_listing_kv_source current_source {
    .rows = {
      op::object_listing_kv_row_for(op::object_listing_index::current,
                                    object_entry("photos/a.jpg")),
      op::object_listing_kv_row_for(op::object_listing_index::current,
                                    object_entry("photos/b.jpg")),
      op::object_listing_kv_row_for(op::object_listing_index::current,
                                    object_entry("docs/readme.txt"))
    }
  };
  op::sort_object_listing_kv_rows(current_source.rows);

  const auto current_page = op::read_object_listing(
    current_source,
    data::object_list_request {
      .bucket = samples::sample_bucket(),
      .prefix = "photos/",
      .ns = "metadata"
    });

  REQUIRE(2 == std::size(current_page.objects));
  CHECK("photos/a.jpg" == current_page.objects[0].object.name);
  CHECK("photos/b.jpg" == current_page.objects[1].object.name);

  auto newest = version_entry("photos/a.jpg", "version-3", 3);
  newest.visibility = data::version_visibility::current;
  auto marker = version_entry("photos/a.jpg", "version-2", 2);
  auto oldest = version_entry("photos/a.jpg", "version-1", 1);
  op::object_listing_kv_source version_source {
    .rows = {
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(newest)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(marker)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(oldest))
    }
  };
  op::sort_object_listing_kv_rows(version_source.rows);

  const auto version_page = op::read_object_listing(
    version_source,
    data::object_list_request {
      .bucket = samples::sample_bucket(),
      .marker = {
        .name = "photos/a.jpg",
        .instance = "version-2",
        .exact_instance = true
      },
      .ns = "metadata",
      .include_versions = true
    });

  REQUIRE(1 == std::size(version_page.objects));
  CHECK("version-1" == version_page.objects.front().object.instance);
  CHECK(1 == version_page.objects.front().epoch);
}

TEST_CASE("SALad bucket page sources bind backends without runtime dispatch",
          "[rgw][salad][read-source]")
{
  test_bucket_page_source source {
    .page = {
      .buckets = {
        {.name = "alpha"},
        {.name = "beta"}
      },
      .next_marker = "beta",
      .truncated = true
    }
  };
  const std::string marker = "before-alpha";
  const std::string end_marker;
  const op::bucket_listing_request request {
    .marker = marker,
    .end_marker = end_marker,
    .limit = 2
  };

  const auto page = op::read_bucket_listing_page(source, request);

  REQUIRE(page);
  REQUIRE(2 == std::size(page->buckets));
  CHECK(page->buckets[0].name == "alpha");
  CHECK(page->buckets[1].name == "beta");
  CHECK(source.observed_marker == request.marker);
  CHECK(source.observed_end_marker == request.end_marker);
  CHECK(source.observed_limit == request.limit);

  source.failure = bucket_page_error::unavailable;
  const auto failed = op::read_bucket_listing_page(source, request);

  REQUIRE_FALSE(failed);
  CHECK(bucket_page_error::unavailable == failed.error());
}

TEST_CASE("SALAD page sources compose directly with exception reporting",
          "[rgw][salad][read-source]")
{
  struct bucket_source final {
    bool unavailable = false;

    op::bucket_listing_page read_page(const op::bucket_listing_request&)
    {
      if (unavailable) {
        throw std::system_error {
          std::make_error_code(std::errc::io_error), "bucket read failed"
        };
      }
      return {.buckets = {{.name = "alpha"}}};
    }
  } buckets;
  struct object_source final {
    op::object_listing_page read_page(data::object_list_query query)
    {
      return {.bucket = std::move(query.bucket)};
    }
  } objects;
  static_assert(op::bucket_listing_page_source<bucket_source>);
  static_assert(op::object_listing_page_source<object_source>);
  static_assert(!op::bucket_listing_page_result<op::bucket_listing_page&>);
  static_assert(!op::object_listing_page_result<void>);

  const std::string marker;
  const std::string end_marker;
  const auto page = op::read_bucket_listing_page(
    buckets, {.marker = marker, .end_marker = end_marker});
  static_assert(std::same_as<decltype(page), const op::bucket_listing_page>);
  REQUIRE(1 == page.buckets.size());
  CHECK("alpha" == page.buckets.front().name);
  CHECK(samples::sample_bucket() == op::read_object_listing_page(
    objects, {.bucket = samples::sample_bucket()}).bucket);

  buckets.unavailable = true;
  CHECK_THROWS_AS(op::read_bucket_listing_page(
    buckets, {.marker = marker, .end_marker = end_marker}), std::system_error);
}

TEST_CASE("SALad object metadata read resolves current objects to versions",
          "[rgw][salad][read-source]")
{
  auto state = samples::sample_storage_state();
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = state.object.name,
    .ns = state.object.ns
  };
  auto source = metadata_source_for(state);

  const auto found = op::read_object_metadata(source, object);

  REQUIRE(found.found());
  REQUIRE(found.metadata);
  CHECK(found.metadata->storage.object == state.object);
  CHECK(found.metadata->version.listing.size == state.hints.head_data_bytes);
  CHECK(std::size(found.metadata->attrs) == std::size(samples::sample_attrs()));
  CHECK(found.metadata->attrs.front().name == "etag");
}

TEST_CASE("SALad object metadata read reports current pointer misses",
          "[rgw][salad][read-source]")
{
  const auto state = samples::sample_storage_state();
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = "missing.txt",
    .ns = state.object.ns
  };
  auto source = metadata_source_for(state);

  const auto missing = op::read_object_metadata(source, object);

  CHECK_FALSE(missing.found());
  CHECK(missing.status == op::object_metadata_status::current_missing);
  CHECK_FALSE(missing.metadata);
}

TEST_CASE("SALad object metadata read stops at current delete markers",
          "[rgw][salad][read-source]")
{
  const auto state = samples::sample_storage_state();
  auto source = metadata_source_for(state);
  source.current_pointers.front().kind = data::object_kind::delete_marker;
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = state.object.name,
    .ns = state.object.ns
  };

  const auto result = op::read_object_metadata(source, object);

  CHECK_FALSE(result.found());
  CHECK(op::object_metadata_status::delete_marker == result.status);
  CHECK(1 == source.object_metadata_metrics().current_lookups);
  CHECK(0 == source.object_metadata_metrics().version_lookups);
}

TEST_CASE("SALad object metadata read reports dangling current pointers",
          "[rgw][salad][read-source]")
{
  auto state = samples::sample_storage_state();
  auto source = metadata_source_for(state);
  source.metadata.clear();
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = state.object.name,
    .ns = state.object.ns
  };

  const auto missing_version =
    op::read_object_metadata(source, object);

  CHECK_FALSE(missing_version.found());
  CHECK(missing_version.status == op::object_metadata_status::version_missing);
  CHECK_FALSE(missing_version.metadata);
}

TEST_CASE("SALad object metadata read reads exact versions directly",
          "[rgw][salad][read-source]")
{
  auto state = samples::sample_storage_state();
  auto source = metadata_source_for(state);
  auto missing = state.object;
  missing.instance = "missing-version";

  const auto found = op::read_object_metadata(source, state.object);
  const auto missing_version =
    op::read_object_metadata(source, std::move(missing));

  REQUIRE(found.found());
  REQUIRE(found.metadata);
  CHECK(found.metadata->storage.object == state.object);
  CHECK_FALSE(missing_version.found());
  CHECK(missing_version.status == op::object_metadata_status::version_missing);
}

TEST_CASE("SALad metadata reads project while source-owned data is alive",
          "[rgw][salad][read-source]")
{
  const auto state = samples::sample_storage_state();
  auto source = metadata_source_for(state);
  const data::object_name object {
    .bucket = state.object.bucket,
    .name = state.object.name,
    .ns = state.object.ns
  };
  data::object_count projections = 0;

  const auto result = op::read_object_metadata(
    source, object,
    [&projections](const op::object_metadata_view metadata) {
      ++projections;
      return metadata.version.object.instance;
    });

  REQUIRE(result.found());
  REQUIRE(result.metadata);
  CHECK(state.object.instance == *result.metadata);
  CHECK(1 == projections);
}

TEST_CASE("SALad canonical object KV resolves exact version cursors narrowly",
          "[rgw][salad][read-source]")
{
  auto newest = version_entry("photos/a.jpg", "version-3", 3);
  newest.visibility = data::version_visibility::current;
  auto marker = version_entry("photos/a.jpg", "version-2", 2);
  auto oldest = version_entry("photos/a.jpg", "version-1", 1);
  op::object_listing_kv_source source {
    .rows = {
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    version_entry("docs/readme.txt",
                                                  "version-1", 1)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(newest)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(marker)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(oldest)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    version_entry("videos/clip.mp4",
                                                  "version-1", 1))
    }
  };
  op::sort_object_listing_kv_rows(source.rows);
  const auto preplan = op::prepare_object_listing(data::object_list_request {
    .bucket = samples::sample_bucket(),
    .marker = {
      .name = "photos/a.jpg",
      .instance = "version-2",
      .exact_instance = true
    },
    .ns = "metadata",
    .include_versions = true
  });

  const auto epoch =
    source.resolve_object_listing_cursor(preplan, *preplan.requirements.marker);

  REQUIRE(epoch);
  CHECK(*epoch == 2);
  CHECK(source.object_listing_metrics().scanned == 2);
  CHECK(source.object_listing_metrics().backend_round_trips == 1);
}

TEST_CASE("Metadata key overloads require only the selected provider operation",
          "[rgw][salad][read-source][contract]")
{
  const auto metadata = samples::sample_object_metadata_record();
  const auto object = salad_key::name_of(metadata.version.object);

  struct current_source final
  {
    const data::object_metadata_record& record;

    bool missing = false;
    bool fail = false;

    explicit current_source(const data::object_metadata_record& record) : record(record)
    {}
    current_source(const current_source&) = delete;

    op::object_metadata_result read_current(const data::object_name& requested)
    {
      CHECK(salad_key::name_of(record.version.object) == requested);
      if (fail) { throw std::runtime_error {"current read failed"}; }
      return missing ? op::object_metadata_result {} : op::metadata_result_for(record);
    }

  } current {metadata};

  struct exact_source final
  {
    const data::object_metadata_record& record;

    explicit exact_source(const data::object_metadata_record& record) : record(record)
    {}
    exact_source(const exact_source&) = delete;

    op::object_metadata_result read_exact(const data::object_identity& requested)
    {
      CHECK(record.version.object == requested);
      return op::metadata_result_for(record);
    }

  } exact {metadata};

  STATIC_REQUIRE(op::current_metadata_source<current_source>);
  STATIC_REQUIRE_FALSE(op::exact_metadata_source<current_source>);
  STATIC_REQUIRE(op::exact_metadata_source<exact_source>);
  STATIC_REQUIRE_FALSE(op::current_metadata_source<exact_source>);
  STATIC_REQUIRE_FALSE(op::object_metadata_read_source<current_source>);
  STATIC_REQUIRE_FALSE(op::object_metadata_read_source<exact_source>);
  CHECK(op::read_object_metadata(current, object).found());
  CHECK(op::read_object_metadata(exact, metadata.version.object).found());

  struct projection final
  {
    unsigned calls = 0;

    projection() = default;
    projection(const projection&) = delete;

    std::string operator()(const op::object_metadata_view value)
    {
      ++calls;
      return value.version.listing.etag;
    }

  } project;

  const auto current_result = op::read_object_metadata(current, object, project);
  const auto exact_result = op::read_object_metadata(exact, metadata.version.object, project);
  REQUIRE(current_result.found());
  REQUIRE(exact_result.found());
  CHECK(metadata.version.listing.etag == *current_result.metadata);
  CHECK(current_result.metadata == exact_result.metadata);
  CHECK(2 == project.calls);

  current.missing = true;
  const auto missing = op::read_object_metadata(current, object, project);
  CHECK(op::object_metadata_status::current_missing == missing.status);
  CHECK_FALSE(missing.metadata);
  CHECK(2 == project.calls);

  current.fail = true;
  CHECK_THROWS_AS(op::read_object_metadata(current, object, project), std::runtime_error);
  CHECK(2 == project.calls);
}
