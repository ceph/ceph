// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <datum/interval/query.h>
#include <datum/record.h>
#include <datum/plan/query.h>

#include <catch2/catch_test_macros.hpp>

#include "interop/s3/listing.h"
#include "interop/swift/listing.h"
#include "keyspace/object.h"
#include "operation/listing.h"
#include "operation/metadata_projection.h"
#include "test_rgw_salad_kv_source.h"
#include "render/listing_interop.h"

#include "test_rgw_salad_live_data.h"
#include "test_rgw_salad_samples.h"

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <format>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace interop = rgw::salad::interop;
namespace interval = datum::interval;
namespace key = rgw::salad::key;
namespace live_demo = rgw::salad::test::live_demo;
namespace op = rgw::salad::operation;
namespace plan = datum::plan;
namespace render = datum::render;
namespace samples = rgw::salad::test;

namespace {

// Resolves exact version cursors against materialized version records.
struct record_cursor_resolver final
{
  std::span<const data::object_version_record> records;
  unsigned resolutions = 0;

public:
  explicit record_cursor_resolver(std::span<const data::object_version_record> values)
    : records(values)
  {}
  record_cursor_resolver(const record_cursor_resolver&) = delete;

public:
  constexpr std::optional<data::version_epoch>
  resolve_object_listing_cursor(const op::object_listing_preplan& preplan,
                                const data::object_list_cursor& cursor)
  {
    ++resolutions;
    const auto matches = [&preplan, &cursor](const auto& record) {
      return record.object.bucket == preplan.query.bucket &&
             record.object.name == cursor.name &&
             record.object.ns == preplan.query.ns &&
             record.object.instance == cursor.instance;
    };
    const auto found = std::ranges::find_if(records, matches);

    return std::ranges::end(records) == found
      ? std::nullopt
      : std::optional { found->epoch };
  }
};

} // anonymous namespace

static_assert(render::displayable<op::object_listing_index>);
static_assert(render::displayable<op::object_listing_residuals>);
static_assert(render::displayable<op::object_listing_policy>);
static_assert(render::displayable<op::object_listing_control>);
static_assert(
  render::displayable<op::object_listing_resolution_requirements>);
static_assert(render::displayable<op::object_listing_preplan>);
static_assert(render::displayable<op::object_listing_plan>);
static_assert(render::displayable<op::object_listing_summary>);
static_assert(render::displayable<op::object_listing_scan_entry<>>);
static_assert(render::displayable<op::object_listing_scan_entry<data::object_version_record>>);
static_assert(render::displayable<op::object_listing_scan_budget>);
static_assert(render::displayable<op::read_source_metrics>);
static_assert(render::displayable<op::bucket_listing_row>);
static_assert(render::displayable<op::bucket_listing_page>);
static_assert(render::displayable<op::bucket_listing_request>);
static_assert(render::displayable<op::object_listing_row>);
static_assert(render::displayable<op::object_listing_page>);
static_assert(!datum::serializable<op::object_listing_plan>);
static_assert(!datum::serializable<op::object_listing_scan_entry<>>);
static_assert(!datum::serializable<op::bucket_listing_page>);
static_assert(!datum::serializable<op::object_listing_page>);
static_assert(render::displayable<interop::s3_version_position_view>);
static_assert(render::displayable<
                interop::s3_object_listing_response_position_view>);
static_assert(render::displayable<
                interop::s3_object_listing_v2_response_position_view>);
static_assert(render::displayable<interop::s3_list_versions_entry_kind>);
static_assert(render::displayable<interop::s3_list_versions_entry_view>);
static_assert(render::displayable<interop::s3_object_listing_request_view>);
static_assert(render::displayable<interop::swift_listing_entry_kind>);
static_assert(!datum::serializable<interop::s3_list_versions_entry_view>);
static_assert(!datum::serializable<
                interop::s3_object_listing_request_view>);

constexpr std::string bytes_of(const datum::key::encoded_key& encoded)
{
  return std::string { datum::key::key_view(encoded) };
}

struct compact_listing_entry final {
  data::object_identity object;
  data::version_epoch epoch = 0;
  bool exists = false;
  data::version_visibility visibility = data::version_visibility::hidden;
  data::object_kind kind = data::object_kind::normal;
};

struct compact_listing_entry_accessor final {
  constexpr std::string_view
  name(const compact_listing_entry& entry) const noexcept
  {
    return entry.object.name;
  }

  constexpr std::string_view
  instance(const compact_listing_entry& entry) const noexcept
  {
    return entry.object.instance;
  }

  constexpr data::version_epoch
  epoch(const compact_listing_entry& entry) const noexcept
  {
    return entry.epoch;
  }

  constexpr bool exists(const compact_listing_entry& entry) const noexcept
  {
    return entry.exists;
  }

  constexpr data::version_visibility
  visibility(const compact_listing_entry& entry) const noexcept
  {
    return entry.visibility;
  }

  constexpr data::object_kind
  kind(const compact_listing_entry& entry) const noexcept
  {
    return entry.kind;
  }

  constexpr data::bucket_index_entry emit(const compact_listing_entry& entry) const
  {
    return {
      .object = entry.object,
      .epoch = entry.epoch,
      .exists = entry.exists,
      .visibility = entry.visibility,
      .kind = entry.kind
    };
  }
};

op::object_listing_scan_entry<> current_index_entry(data::bucket_index_entry entry)
{
  return {
    .storage_key = key::current_index_key(entry.object),
    .entry = std::move(entry)
  };
}

op::object_listing_scan_entry<>
current_index_entry(const data::bucket_identity& bucket,
                    std::string name,
                    std::string ns = "metadata")
{
  return current_index_entry(samples::sample_bucket_index_entry(
    bucket, std::move(name), std::move(ns)));
}

op::object_listing_scan_entry<> version_index_entry(data::bucket_index_entry entry)
{
  return {
    .storage_key = key::version_index_key(entry),
    .entry = std::move(entry)
  };
}

TEST_CASE("SALad listing values have canonical displays",
          "[rgw][salad][listing][display]")
{
  using namespace std::chrono_literals;

  const auto bucket = samples::sample_bucket();
  const auto query = data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .marker = {
      .name = "photos/2025/"
    },
    .ns = "metadata",
    .limit = 25
  };
  const auto preplan = op::prepare_object_listing(query);
  const auto listing_plan = op::plan_object_listing(query);
  const auto displayed_plan = std::format("{}", listing_plan);

  CHECK(displayed_plan == fmt::format("{}", listing_plan));
  CHECK(std::string::npos != displayed_plan.find(
          "object_listing_plan{scan_intervals="));
  CHECK(std::string::npos != displayed_plan.find(
          "prefix=\"photos/\""));
  CHECK(std::string::npos != displayed_plan.find("index=current"));
  CHECK(std::string::npos != fmt::format("{}", preplan).find(
          "requirements=object_listing_resolution_requirements{"));

  const auto entry = current_index_entry(bucket, "photos/sunset.jpg");
  const auto displayed_entry = fmt::format("{}", entry);

  CHECK(std::string::npos != displayed_entry.find(
          "object_listing_scan_entry{storage_key=\"bucket\\x00"));
  CHECK(std::string::npos != displayed_entry.find(
          "name=\"photos/sunset.jpg\""));

  const auto budget = op::object_listing_scan_budget_for(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata",
      .limit = 25
    }));

  CHECK("object_listing_scan_budget{max_emit_candidates=26}" ==
        fmt::format("{}", budget));

  const auto bucket_page = op::bucket_listing_page {
    .buckets = {
      {
        .name = "photos",
        .creation_time = data::object_time {3s}
      }
    },
    .next_marker = "photos",
    .truncated = true
  };
  const auto displayed_bucket_page = fmt::format("{}", bucket_page);

  CHECK(std::string::npos != displayed_bucket_page.find(
          "bucket_listing_row{name=\"photos\", creation_time=3000000000ns}"));
  CHECK(std::string::npos != displayed_bucket_page.find("truncated=true"));

  const auto page = op::object_listing_page {
    .bucket = bucket,
    .rows = {
      {
        .name = "photos/sunset.jpg",
        .etag = "etag-a",
        .storage_class = "STANDARD",
        .owner = {
          .id = "owner-a",
          .display_name = "Owner A"
        },
        .mtime = data::object_time {4s},
        .size = 4096,
        .visibility = data::version_visibility::current
      }
    },
    .common_prefixes = {"photos/2025/"},
    .next_marker = {
      .name = "photos/sunset.jpg"
    }
  };
  const auto displayed_page = fmt::format("{}", page);

  CHECK(std::string::npos != displayed_page.find(
          "object_listing_row{name=\"photos/sunset.jpg\""));
  CHECK(std::string::npos != displayed_page.find("size=4096"));
  CHECK(std::string::npos != displayed_page.find(
          "common_prefixes=[\"photos/2025/\"]"));

  const auto metrics = op::read_source_metrics {
    .scanned = 41,
    .matched = 25,
    .backend_round_trips = 2,
    .current_lookups = 3,
    .current_misses = 1
  };

  CHECK("read_source_metrics{scanned=41, matched=25, "
        "backend_round_trips=2, current_lookups=3, version_lookups=0, "
        "current_misses=1, version_misses=0}" == fmt::format("{}", metrics));

  const auto interop_entry = interop::s3_list_versions_entry_for(entry.entry);
  const auto displayed_interop = fmt::format("{}", interop_entry);

  CHECK(std::string::npos != displayed_interop.find(
          "s3_list_versions_entry_view{entry=bucket_index_entry{"));
  CHECK(std::string::npos != displayed_interop.find("kind=version"));
  CHECK(std::string::npos != displayed_interop.find("is_latest=true"));
  CHECK("subdir" == fmt::format(
          "{}", interop::swift_listing_entry_kind::subdir));
}

data::bucket_index_entry version_entry(const data::bucket_identity& bucket,
                                       std::string name,
                                       const data::version_visibility visibility,
                                       std::string instance,
                                       const data::version_epoch epoch = 1)
{
  auto entry = samples::sample_bucket_index_entry(bucket, std::move(name),
                                                 "metadata", visibility, true,
                                                 data::object_kind::normal, epoch);
  entry.object.instance = std::move(instance);

  return entry;
}

TEST_CASE("SALad live demo data generator creates listing-shaped objects",
          "[rgw][salad][listing][live-data]")
{
  const auto tiny = live_demo::tiny_listing_objects();
  REQUIRE(8 == std::size(tiny));
  CHECK(std::ranges::is_sorted(tiny));
  CHECK("labels%alpha%one.txt" == tiny.front());
  CHECK("photos/readme.txt" == tiny.back());

  const auto generated = live_demo::generated_listing_objects(12);
  REQUIRE(12 == std::size(generated));
  CHECK(std::ranges::is_sorted(generated));
  CHECK(std::ranges::any_of(generated, [](const auto& name) {
    return name.starts_with("docs/");
  }));
  CHECK(std::ranges::any_of(generated, [](const auto& name) {
    return name.starts_with("logs/");
  }));
  CHECK(std::ranges::any_of(generated, [](const auto& name) {
    return name.starts_with("labels%");
  }));
  CHECK(std::ranges::any_of(generated, [](const auto& name) {
    return name.starts_with("metrics/");
  }));
  CHECK(std::ranges::any_of(generated, [](const auto& name) {
    return name.starts_with("photos/");
  }));
  CHECK("photos/2024/raw/01/image-000000.jpg" ==
        live_demo::generated_listing_object_name(0));

  const auto mixed = live_demo::generated_listing_objects(40);
  CHECK(std::ranges::any_of(mixed, [](const auto& name) {
    return name.starts_with("photos/2026/image-");
  }));
  CHECK(std::ranges::any_of(mixed, [](const auto& name) {
    return name.starts_with("photos/2026/") &&
           !name.starts_with("photos/2026/image-");
  }));
}

template <typename EntryT>
void sort_by_index_key(std::vector<op::object_listing_scan_entry<EntryT>>& entries)
{
  std::ranges::sort(entries, {}, [](const auto& entry) {
    return datum::key::key_view(entry.storage_key);
  });
}

std::size_t listing_scan_match_count(const op::object_listing_plan& plan,
                                     const std::span<const op::object_listing_scan_entry<>> entries)
{
  return std::ranges::count_if(entries, [&plan](const auto& entry) {
    return op::object_listing_scan_contains(plan, datum::key::key_view(entry.storage_key));
  });
}

data::object_list_page
list_scanned_entries(const op::object_listing_plan& plan,
                     std::vector<op::object_listing_scan_entry<>>& entries)
{
  sort_by_index_key(entries);
  return op::list_objects_from_scan(plan, entries);
}

std::vector<std::string_view> object_names(const data::object_list_page& page)
{
  std::vector<std::string_view> out;
  out.reserve(std::size(page.objects));
  std::ranges::transform(page.objects, std::back_inserter(out),
                         [](const data::bucket_index_entry& entry) {
                           return std::string_view { entry.object.name };
                         });

  return out;
}

std::vector<std::string_view> common_prefix_names(const data::object_list_page& page)
{
  std::vector<std::string_view> out;
  out.reserve(std::size(page.common_prefixes));
  std::ranges::transform(page.common_prefixes, std::back_inserter(out),
                         [](const data::common_prefix& prefix) {
                           return std::string_view { prefix.prefix };
                         });

  return out;
}

struct s3_listing_capture_request final {
  std::string_view prefix;
  std::string_view marker;
  std::string_view continuation_token;
  std::string_view delimiter = "/";
  data::object_count limit = 1000;
};

struct s3_listing_capture_response final {
  bool truncated = false;
  std::vector<std::string_view> objects;
  std::vector<std::string_view> common_prefixes;
  std::string_view next_position;
};

enum struct s3_listing_api : std::uint8_t {
  list_objects,
  list_objects_v2
};

struct s3_listing_capture_case final {
  s3_listing_api api = s3_listing_api::list_objects;
  s3_listing_capture_request request;
  s3_listing_capture_response response;
};

struct rgw_listing_capture_metadata final {
  std::string_view endpoint;
  std::string_view bucket;
  std::string_view captured_at;
  std::string_view fixture;
  std::size_t cases = 0;
  std::size_t divergences = 0;
};

template <std::size_t CaseCount>
struct rgw_listing_capture_fixture final {
  rgw_listing_capture_metadata metadata;
  // Entries are stored in the order an ordered KV scan would return them.
  std::vector<op::object_listing_scan_entry<>> entries;
  std::array<s3_listing_capture_case, CaseCount> cases;

  auto
  scan(const op::object_listing_plan& plan) const
  {
    const auto *listing_plan = &plan;

    return entries | std::views::filter([listing_plan](const auto& entry) {
      return op::object_listing_scan_contains(*listing_plan,
                                              datum::key::key_view(entry.storage_key));
    });
  }
};

static_assert(op::object_listing_scan_source<rgw_listing_capture_fixture<1>>);

template <std::size_t EntryCount>
struct static_listing_scan_source final {
  std::array<op::object_listing_scan_entry<>, EntryCount> entries;

  constexpr auto
  scan(const op::object_listing_plan& plan) const noexcept
  {
    const auto *listing_plan = &plan;

    return entries | std::views::filter([listing_plan](const auto& entry) {
      return op::object_listing_scan_contains(*listing_plan,
                                              datum::key::key_view(entry.storage_key));
    });
  }
};

static_assert(op::object_listing_scan_source<const static_listing_scan_source<1>>);

void check_rgw_capture_metadata(const rgw_listing_capture_metadata& metadata,
                                const std::size_t expected_cases)
{
  CHECK("http://127.0.0.1:8000" == metadata.endpoint);
  CHECK("salad-probe-1785704298" == metadata.bucket);
  CHECK("2026-08-02T20:58:25.230829+00:00" == metadata.captured_at);
  CHECK("s3tests-derived-delimiter-pagination-v1" == metadata.fixture);
  CHECK(expected_cases == metadata.cases);
  CHECK(0 == metadata.divergences);
}

void check_listing_page(const data::object_list_page& page,
                        const s3_listing_capture_response& expected)
{
  CHECK(expected.objects == object_names(page));
  CHECK(expected.common_prefixes == common_prefix_names(page));
  CHECK(expected.truncated == page.truncated);
  CHECK(expected.next_position == page.next_marker.name);
}

data::object_list_request
s3_list_objects_request(const data::bucket_identity& bucket,
                        const s3_listing_capture_request& request)
{
  return interop::request_from_s3_list_objects({
    .bucket = bucket,
    .prefix = request.prefix,
    .delimiter = request.delimiter,
    .marker = request.marker,
    .ns = "metadata",
    .limit = request.limit
  });
}

data::object_list_request
s3_list_objects_v2_request(const data::bucket_identity& bucket,
                           const s3_listing_capture_request& request)
{
  return interop::request_from_s3_list_objects_v2({
    .bucket = bucket,
    .prefix = request.prefix,
    .delimiter = request.delimiter,
    .continuation_token = request.continuation_token,
    .ns = "metadata",
    .limit = request.limit
  });
}

data::object_list_request
s3_listing_request_for(const data::bucket_identity& bucket,
                       const s3_listing_capture_case& capture_case)
{
  if (s3_listing_api::list_objects == capture_case.api) {
    return s3_list_objects_request(bucket, capture_case.request);
  }

  return s3_list_objects_v2_request(bucket, capture_case.request);
}

data::object_list_page
check_listing_expectation(const data::object_list_request& request,
                          const std::vector<op::object_listing_scan_entry<>>& scanned_entries,
                          const s3_listing_capture_response& expected)
{
  const auto plan = op::plan_object_listing(request);
  auto entries = scanned_entries;
  const auto page = list_scanned_entries(plan, entries);

  check_listing_page(page, expected);
  return page;
}

template <op::object_listing_scan_source SourceT>
data::object_list_page
check_listing_expectation(const data::object_list_request& request,
                          SourceT& source,
                          const s3_listing_capture_response& expected)
{
  const auto plan = op::plan_object_listing(request);
  const auto page = op::list_objects_from_scan_source(plan, source);

  check_listing_page(page, expected);
  return page;
}

data::object_list_page
check_s3_listing_capture_case(
  const data::bucket_identity& bucket,
  const std::vector<op::object_listing_scan_entry<>>& scanned_entries,
  const s3_listing_capture_case& capture_case)
{
  return check_listing_expectation(s3_listing_request_for(bucket, capture_case),
                                   scanned_entries,
                                   capture_case.response);
}

template <op::object_listing_scan_source SourceT>
data::object_list_page
check_s3_listing_capture_case(const data::bucket_identity& bucket,
                              SourceT& source,
                              const s3_listing_capture_case& capture_case)
{
  return check_listing_expectation(s3_listing_request_for(bucket, capture_case),
                                   source,
                                   capture_case.response);
}

template <std::size_t CaseCount>
std::size_t
check_rgw_listing_capture_fixture(
  const data::bucket_identity& bucket,
  const rgw_listing_capture_fixture<CaseCount>& fixture)
{
  CHECK(CaseCount == fixture.metadata.cases);
  CHECK(0 == fixture.metadata.divergences);

  std::size_t checked_cases = 0;

  for (const auto& capture_case : fixture.cases) {
    check_s3_listing_capture_case(bucket, fixture, capture_case);
    ++checked_cases;
  }

  return checked_cases;
}

std::vector<op::object_listing_scan_entry<>>
current_scan_entries_for_names(const data::bucket_identity& bucket,
                               const std::initializer_list<std::string_view> names)
{
  std::vector<op::object_listing_scan_entry<>> out;
  out.reserve(std::size(names));

  for (const auto name : names) {
    out.push_back(current_index_entry(
      samples::sample_bucket_index_entry(bucket, std::string { name })));
  }

  return out;
}

std::vector<op::object_listing_scan_entry<>>
s3tests_delimiter_pagination_entries(const data::bucket_identity& bucket)
{
  return current_scan_entries_for_names(bucket, {
    "asdf",
    "boo/bar",
    "boo/baz/xyzzy",
    "cquux/bla",
    "cquux/thud"
  });
}

constexpr std::size_t s3tests_delimiter_pagination_capture_count = 16;

std::array<s3_listing_capture_case, s3tests_delimiter_pagination_capture_count>
s3tests_delimiter_pagination_capture_cases()
{
  return {
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = { .limit = 1 },
      .response = {
        .truncated = true,
        .objects = { "asdf" },
        .next_position = "asdf"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .marker = "asdf",
        .limit = 1
      },
      .response = {
        .truncated = true,
        .common_prefixes = { "boo/" },
        .next_position = "boo/"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .marker = "boo/",
        .limit = 1
      },
      .response = {
        .common_prefixes = { "cquux/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = { .limit = 2 },
      .response = {
        .truncated = true,
        .objects = { "asdf" },
        .common_prefixes = { "boo/" },
        .next_position = "boo/"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .marker = "boo/",
        .limit = 2
      },
      .response = {
        .common_prefixes = { "cquux/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .prefix = "boo/",
        .limit = 1
      },
      .response = {
        .truncated = true,
        .objects = { "boo/bar" },
        .next_position = "boo/bar"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .prefix = "boo/",
        .marker = "boo/bar",
        .limit = 1
      },
      .response = {
        .common_prefixes = { "boo/baz/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects,
      .request = {
        .prefix = "boo/",
        .limit = 2
      },
      .response = {
        .objects = { "boo/bar" },
        .common_prefixes = { "boo/baz/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = { .limit = 1 },
      .response = {
        .truncated = true,
        .objects = { "asdf" },
        .next_position = "asdf"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .continuation_token = "asdf",
        .limit = 1
      },
      .response = {
        .truncated = true,
        .common_prefixes = { "boo/" },
        .next_position = "boo/"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .continuation_token = "boo/",
        .limit = 1
      },
      .response = {
        .common_prefixes = { "cquux/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = { .limit = 2 },
      .response = {
        .truncated = true,
        .objects = { "asdf" },
        .common_prefixes = { "boo/" },
        .next_position = "boo/"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .continuation_token = "boo/",
        .limit = 2
      },
      .response = {
        .common_prefixes = { "cquux/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .prefix = "boo/",
        .limit = 1
      },
      .response = {
        .truncated = true,
        .objects = { "boo/bar" },
        .next_position = "boo/bar"
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .prefix = "boo/",
        .continuation_token = "boo/bar",
        .limit = 1
      },
      .response = {
        .common_prefixes = { "boo/baz/" }
      }
    },
    s3_listing_capture_case {
      .api = s3_listing_api::list_objects_v2,
      .request = {
        .prefix = "boo/",
        .limit = 2
      },
      .response = {
        .objects = { "boo/bar" },
        .common_prefixes = { "boo/baz/" }
      }
    }
  };
}

rgw_listing_capture_fixture<s3tests_delimiter_pagination_capture_count>
rgw_delimiter_pagination_capture_fixture(const data::bucket_identity& bucket)
{
  // Mirrors rgw-listing-capture-latest.json: s3tests delimiter pagination.
  return {
    .metadata = {
      .endpoint = "http://127.0.0.1:8000",
      .bucket = "salad-probe-1785704298",
      .captured_at = "2026-08-02T20:58:25.230829+00:00",
      .fixture = "s3tests-derived-delimiter-pagination-v1",
      .cases = s3tests_delimiter_pagination_capture_count,
      .divergences = 0
    },
    .entries = s3tests_delimiter_pagination_entries(bucket),
    .cases = s3tests_delimiter_pagination_capture_cases()
  };
}

std::vector<op::object_listing_scan_entry<>>
s3tests_alternative_delimiter_entries(const data::bucket_identity& bucket)
{
  return current_scan_entries_for_names(bucket, {
    "bar",
    "baz",
    "cab",
    "foo"
  });
}

struct s3_delimiter_expectation final {
  std::string_view delimiter;
  std::array<std::string_view, 2> common_prefixes;
};

constexpr std::array s3tests_alternative_delimiter_expectations {
  s3_delimiter_expectation {
    .delimiter = "a",
    .common_prefixes = { "ba", "ca" }
  },
  s3_delimiter_expectation {
    .delimiter = "%",
    .common_prefixes = { "b%", "c%" }
  },
  s3_delimiter_expectation {
    .delimiter = " ",
    .common_prefixes = { "b ", "c " }
  },
  s3_delimiter_expectation {
    .delimiter = ".",
    .common_prefixes = { "b.", "c." }
  }
};

constexpr std::size_t s3tests_alternative_delimiter_capture_count =
  2 * std::size(s3tests_alternative_delimiter_expectations);
constexpr std::size_t rgw_listing_capture_case_count =
  s3tests_delimiter_pagination_capture_count +
  s3tests_alternative_delimiter_capture_count;

std::string delimited_name(const std::string_view head,
                           const std::string_view delimiter,
                           const std::string_view tail)
{
  auto out = std::string { head };
  out.append(delimiter);
  out.append(tail);

  return out;
}

std::vector<op::object_listing_scan_entry<>>
s3tests_punctuation_delimiter_entries(const data::bucket_identity& bucket,
                                      const std::string_view delimiter)
{
  return {
    current_index_entry(samples::sample_bucket_index_entry(
      bucket, delimited_name("b", delimiter, "ar"))),
    current_index_entry(samples::sample_bucket_index_entry(
      bucket, delimited_name("b", delimiter, "az"))),
    current_index_entry(samples::sample_bucket_index_entry(
      bucket, delimited_name("c", delimiter, "ab"))),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "foo"))
  };
}

rgw_listing_capture_fixture<2>
rgw_alternative_delimiter_capture_fixture(
  const data::bucket_identity& bucket,
  const s3_delimiter_expectation& expected)
{
  const s3_listing_capture_request request {
    .delimiter = expected.delimiter
  };
  const s3_listing_capture_response response {
    .objects = { "foo" },
    .common_prefixes = {
      expected.common_prefixes[0],
      expected.common_prefixes[1]
    }
  };

  // Mirrors rgw-listing-capture-latest.json: alternative delimiters.
  return {
    .metadata = {
      .endpoint = "http://127.0.0.1:8000",
      .bucket = "salad-probe-1785704298",
      .captured_at = "2026-08-02T20:58:25.230829+00:00",
      .fixture = "s3tests-derived-delimiter-pagination-v1",
      .cases = 2,
      .divergences = 0
    },
    .entries =
      "a" == expected.delimiter
        ? s3tests_alternative_delimiter_entries(bucket)
        : s3tests_punctuation_delimiter_entries(bucket, expected.delimiter),
    .cases = {
      s3_listing_capture_case {
        .api = s3_listing_api::list_objects,
        .request = request,
        .response = response
      },
      s3_listing_capture_case {
        .api = s3_listing_api::list_objects_v2,
        .request = request,
        .response = response
      }
    }
  };
}

struct fake_cursor_resolver final {
  std::vector<datum::key::encoded_key> index_keys;

  std::optional<data::version_epoch>
  resolve_object_listing_cursor(const op::object_listing_preplan&,
                                const data::object_list_cursor& cursor) const
  {
    for (const auto& index_key : index_keys) {
      const auto decoded = key::decode_version_index_entry_key(index_key);

      if (!decoded ||
          cursor.name != decoded->object.name ||
          cursor.instance != decoded->object.instance) {
        continue;
      }

      return decoded->epoch;
    }

    return std::nullopt;
  }
};

constexpr bool listing_plans_are_compile_time_capable()
{
  data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  data::object_list_query query {
    .bucket = bucket,
    .prefix = "2026/",
    .delimiter = "/",
    .marker = {
      .name = "2026/03/paris.jpg"
    },
    .end_marker = {
      .name = "2026/12/"
    },
    .ns = "metadata",
    .limit = 100
  };
  data::object_name included {
    .bucket = bucket,
    .name = "2026/03/rome.jpg",
    .ns = query.ns
  };
  data::object_name excluded {
    .bucket = bucket,
    .name = "2027/01/oslo.jpg",
    .ns = query.ns
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_policy = op::policy(plan);
  const auto& listing_residuals = op::residuals(plan);

  return op::object_listing_index::current == op::index(plan) &&
         plan::is_resolved(plan) &&
         0 == plan::requirement_count(plan) &&
         1 == plan::residual_count(plan) &&
         1 == plan::control_count(plan) &&
         listing_residuals.prefix == query.prefix &&
         listing_residuals.marker == query.marker &&
         listing_residuals.end_marker == query.end_marker &&
         "/" == listing_policy.delimiter &&
         listing_policy.limit &&
         100 == *listing_policy.limit &&
         interval::contains(op::scan(plan), bytes_of(key::current_index_key(included))) &&
         !interval::contains(op::scan(plan), bytes_of(key::current_index_key(excluded)));
}

static_assert(listing_plans_are_compile_time_capable());

constexpr bool generic_listing_entry_access_is_compile_time_capable()
{
  const data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 2
  });
  const std::array entries {
    compact_listing_entry {
      .object = {
        .bucket = bucket,
        .name = "photos/2026/a.jpg",
        .ns = "metadata"
      },
      .exists = true,
      .visibility = data::version_visibility::current
    },
    compact_listing_entry {
      .object = {
        .bucket = bucket,
        .name = "photos/readme.txt",
        .ns = "metadata"
      },
      .exists = true,
      .visibility = data::version_visibility::current
    }
  };
  const auto page = op::list_objects(plan, entries, compact_listing_entry_accessor {});

  return 1 == std::size(page.common_prefixes) &&
         "photos/2026/" == page.common_prefixes[0].prefix &&
         1 == std::size(page.objects) &&
         "photos/readme.txt" == page.objects[0].object.name;
}

static_assert(generic_listing_entry_access_is_compile_time_capable());

constexpr bool listing_scan_pipeline_is_compile_time_capable()
{
  data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto plan = op::plan_object_listing(data::object_list_request {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 10
  });
  data::bucket_index_entry photo {
    .object = {
      .bucket = bucket,
      .name = "photos/2026/a.jpg",
      .ns = "metadata"
    },
    .exists = true,
    .visibility = data::version_visibility::current
  };
  data::bucket_index_entry document {
    .object = {
      .bucket = bucket,
      .name = "docs/readme.txt",
      .ns = "metadata"
    },
    .exists = true,
    .visibility = data::version_visibility::current
  };
  const std::array entries {
    op::object_listing_scan_entry_for(plan, photo),
    op::object_listing_scan_entry_for(plan, document)
  };
  const static_listing_scan_source<2> source {
    .entries = entries
  };
  const auto page = op::list_objects_from_scan_source(plan, source);

  return 0 == std::size(page.objects) &&
         1 == std::size(page.common_prefixes) &&
         "photos/2026/" == page.common_prefixes[0].prefix;
}

static_assert(listing_scan_pipeline_is_compile_time_capable());

constexpr bool listing_request_normalization_is_compile_time_capable()
{
  data::object_list_request request {
    .bucket = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .prefix = "2026/",
    .marker = {
      .name = "2026/01/a.jpg"
    },
    .continuation = {
      .name = "2026/02/b.jpg"
    },
    .start_after = "2026/00/",
    .ns = "metadata",
    .limit = 10
  };
  const auto query = op::normalize_object_listing_request(request);

  return request.bucket == query.bucket &&
         "2026/" == query.prefix &&
         "2026/02/b.jpg" == query.marker.name &&
         query.marker.instance.empty() &&
         query.limit &&
         10 == *query.limit;
}

static_assert(listing_request_normalization_is_compile_time_capable());

constexpr bool s3_listing_interop_is_compile_time_capable()
{
  const data::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto marker = interop::object_cursor_from_s3_marker("photos/a.jpg");
  const auto version_marker =
    interop::object_cursor_from_s3_version_marker("photos/a.jpg", "null");
  const auto key_only_version_marker =
    interop::object_cursor_from_s3_version_marker("photos/a.jpg", "");
  const auto v1 =
    interop::request_from_s3_list_objects({
      .bucket = bucket,
      .prefix = "photos/",
      .delimiter = "/",
      .marker = "photos/a.jpg",
      .ns = "metadata",
      .limit = 100
    });
  const auto v2 =
    interop::request_from_s3_list_objects_v2({
      .bucket = bucket,
      .prefix = "photos/",
      .continuation_token = "photos/b.jpg",
      .start_after = "photos/a.jpg",
      .ns = "metadata"
    });
  const auto versions =
    interop::request_from_s3_list_versions({
      .bucket = bucket,
      .key_marker = "photos/a.jpg",
      .version_id_marker = "null",
      .ns = "metadata",
      .allow_unordered = true
    });
  const auto preplan = interop::prepare_s3_list_versions({
    .bucket = bucket,
    .key_marker = "photos/a.jpg",
    .version_id_marker = "version-1",
    .ns = "metadata"
  });
  data::object_list_page page {
    .truncated = true,
    .next_marker = {
      .name = "photos/c.jpg",
      .instance = "",
      .epoch = 5
    }
  };
  data::bucket_index_entry delete_marker {
    .object = {
      .bucket = bucket,
      .name = "photos/deleted.jpg",
      .ns = "metadata"
    },
    .exists = false,
    .visibility = data::version_visibility::current,
    .kind = data::object_kind::delete_marker
  };
  const auto object_next = interop::s3_list_objects_next_position(page);
  const auto v2_next = interop::s3_list_objects_v2_next_position(page);
  const auto versions_next = interop::s3_list_versions_next_position(page);
  const auto empty_next =
    interop::s3_list_objects_next_position(data::object_list_page {});
  const auto deleted_version =
    interop::s3_list_versions_entry_for(delete_marker);

  return "photos/a.jpg" == marker.name &&
         marker.instance.empty() &&
         "photos/a.jpg" == version_marker.name &&
         version_marker.instance.empty() &&
         version_marker.exact_instance &&
         "photos/a.jpg" == key_only_version_marker.name &&
         key_only_version_marker.instance.empty() &&
         !key_only_version_marker.exact_instance &&
         "null" == interop::s3_visible_version_id("") &&
         interop::object_instance_from_s3_version_id("null").empty() &&
         "version-1" ==
           interop::object_instance_from_s3_version_id("version-1") &&
         "version-1" == interop::s3_visible_version_id("version-1") &&
         bucket == v1.bucket &&
         "photos/" == v1.prefix &&
         "/" == v1.delimiter &&
         "photos/a.jpg" == v1.marker.name &&
         v1.marker.instance.empty() &&
         v1.limit &&
         100 == *v1.limit &&
         "photos/b.jpg" == v2.continuation.name &&
         "photos/a.jpg" == v2.start_after &&
         "photos/b.jpg" ==
           op::normalize_object_listing_request(v2).marker.name &&
         versions.include_versions &&
         data::listing_order::unordered == versions.order &&
         "photos/a.jpg" == versions.marker.name &&
         versions.marker.instance.empty() &&
         versions.marker.exact_instance &&
         preplan.requirements.marker &&
         preplan.requirements.marker->exact_instance &&
         "version-1" == preplan.requirements.marker->instance &&
         object_next &&
         "photos/c.jpg" == object_next->next_marker &&
         v2_next &&
         "photos/c.jpg" == v2_next->next_continuation_token &&
         versions_next &&
         "photos/c.jpg" == versions_next->key &&
         "null" == versions_next->version_id &&
         interop::s3_list_versions_entry_kind::delete_marker ==
           deleted_version.kind &&
         "photos/deleted.jpg" == deleted_version.key &&
         "null" == deleted_version.version_id &&
         deleted_version.is_latest &&
         !empty_next;
}

static_assert(s3_listing_interop_is_compile_time_capable());

TEST_CASE("SALad S3 listing interop preserves edge listing inputs",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto v2 =
    interop::request_from_s3_list_objects_v2({
      .bucket = bucket,
      .prefix = "photos/",
      .delimiter = "/",
      .continuation_token = "photos/b.jpg",
      .start_after = "photos/a.jpg",
      .ns = "metadata",
      .limit = 25
    });
  const auto versions =
    interop::prepare_s3_list_versions({
      .bucket = bucket,
      .key_marker = "photos/a.jpg",
      .version_id_marker = "version-1",
      .ns = "metadata",
      .limit = 10
    });

  CHECK("photos/" == v2.prefix);
  CHECK("/" == v2.delimiter);
  CHECK("photos/b.jpg" == v2.continuation.name);
  CHECK("photos/a.jpg" == v2.start_after);
  REQUIRE(v2.limit);
  CHECK(25 == *v2.limit);
  CHECK("photos/b.jpg" ==
        op::normalize_object_listing_request(v2).marker.name);

  CHECK(!op::ready_to_plan(versions));
  REQUIRE(versions.requirements.marker);
  CHECK("photos/a.jpg" == versions.requirements.marker->name);
  CHECK("version-1" == versions.requirements.marker->instance);
}

TEST_CASE("SALad S3 version listing interop classifies response entries",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata",
    .include_versions = true
  });
  auto delete_marker =
    version_entry(bucket, "photos/b.jpg", data::version_visibility::current,
                  "delete-marker-1", 1);
  delete_marker.exists = false;
  delete_marker.kind = data::object_kind::delete_marker;
  std::vector entries {
    version_index_entry(version_entry(bucket, "photos/a.jpg",
                                      data::version_visibility::current,
                                      "", 3)),
    version_index_entry(version_entry(bucket, "photos/a.jpg",
                                      data::version_visibility::noncurrent,
                                      "version-2", 2)),
    version_index_entry(std::move(delete_marker))
  };
  const auto page = list_scanned_entries(plan, entries);
  std::array<interop::s3_list_versions_entry_kind, 3> kinds;
  std::array<std::string_view, 3> keys;
  std::array<std::string_view, 3> version_ids;
  std::array<bool, 3> is_latest;
  std::size_t count = 0;
  auto record_entry = [&](const interop::s3_list_versions_entry_view& entry) {
    kinds[count] = entry.kind;
    keys[count] = entry.key;
    version_ids[count] = entry.version_id;
    is_latest[count] = entry.is_latest;
    ++count;
  };

  interop::for_each_s3_list_versions_entry(page, record_entry, record_entry);

  REQUIRE(3 == count);
  CHECK(interop::s3_list_versions_entry_kind::version == kinds[0]);
  CHECK("photos/a.jpg" == keys[0]);
  CHECK("null" == version_ids[0]);
  CHECK(is_latest[0]);
  CHECK(interop::s3_list_versions_entry_kind::version == kinds[1]);
  CHECK("version-2" == version_ids[1]);
  CHECK(!is_latest[1]);
  CHECK(interop::s3_list_versions_entry_kind::delete_marker == kinds[2]);
  CHECK("photos/b.jpg" == keys[2]);
  CHECK("delete-marker-1" == version_ids[2]);
  CHECK(is_latest[2]);
}

constexpr bool swift_listing_interop_is_compile_time_capable()
{
  data::object_list_request request {
    .bucket = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .marker = {
      .name = "photos/2026/a.jpg"
    },
    .ns = "metadata",
    .limit = 10
  };
  const auto root = interop::request_with_swift_path(request, "");
  const auto nested = interop::request_with_swift_path(request, "photos/2026");
  data::object_list_page page {
    .objects = {
      data::bucket_index_entry {
        .object = {
          .bucket = request.bucket,
          .name = "photos",
          .ns = "metadata"
        },
        .exists = true,
        .visibility = data::version_visibility::current
      },
      data::bucket_index_entry {
        .object = {
          .bucket = request.bucket,
          .name = "photos/2026/",
          .ns = "metadata"
        },
        .exists = true,
        .visibility = data::version_visibility::current
      },
      data::bucket_index_entry {
        .object = {
          .bucket = request.bucket,
          .name = "photos/readme.txt",
          .ns = "metadata"
        },
        .exists = true,
        .visibility = data::version_visibility::current
      }
    },
    .common_prefixes = {
      data::common_prefix {
        .prefix = "/"
      },
      data::common_prefix {
        .prefix = "photos/2026/"
      },
      data::common_prefix {
        .prefix = "photos/2027/"
      }
    }
  };
  std::array<interop::swift_listing_entry_kind, 3> kinds;
  std::array<std::string_view, 3> names;
  std::size_t count = 0;

  interop::for_each_swift_listing_entry(
    page,
    "photos",
    [&](const data::bucket_index_entry& entry) {
      kinds[count] = interop::swift_listing_entry_kind::object;
      names[count] = entry.object.name;
      ++count;
    },
    [&](const data::common_prefix& prefix) {
      kinds[count] = interop::swift_listing_entry_kind::subdir;
      names[count] = prefix.prefix;
      ++count;
    });

  return root.prefix.empty() &&
         "/" == root.delimiter &&
         "photos/2026/" == nested.prefix &&
         "/" == nested.delimiter &&
         request.marker == nested.marker &&
         10 == *nested.limit &&
         "photos/2026/" ==
           interop::swift_listing_prefix_for_path("photos/2026") &&
         "photos/2026/" ==
           interop::swift_listing_prefix_for_path("photos/2026/") &&
         3 == count &&
         interop::swift_listing_entry_kind::object == kinds[0] &&
         "photos/2026/" == names[0] &&
         interop::swift_listing_entry_kind::subdir == kinds[1] &&
         "photos/2027/" == names[1] &&
         interop::swift_listing_entry_kind::object == kinds[2] &&
         "photos/readme.txt" == names[2];
}

static_assert(swift_listing_interop_is_compile_time_capable());

constexpr bool unordered_listing_planning_is_compile_time_capable()
{
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .prefix = "2026/",
    .ns = "metadata",
    .order = data::listing_order::unordered,
    .limit = 10
  });
  const auto& listing_policy = op::policy(plan);

  return data::listing_order::unordered == listing_policy.order &&
         listing_policy.delimiter.empty() &&
         listing_policy.limit &&
         10 == *listing_policy.limit;
}

static_assert(unordered_listing_planning_is_compile_time_capable());

TEST_CASE("SALad listing planner pushes current namespace scans into key intervals",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_query query {
    .bucket = bucket,
    .prefix = "2026/",
    .delimiter = "/",
    .marker = {
      .name = "2026/03/paris.jpg"
    },
    .end_marker = {
      .name = "2026/12/"
    },
    .ns = "metadata",
    .limit = 100
  };
  const data::object_name marker {
    .bucket = bucket,
    .name = query.marker.name,
    .ns = query.ns
  };
  const data::object_name included {
    .bucket = bucket,
    .name = "2026/03/rome.jpg",
    .ns = query.ns
  };
  const data::object_name past_end {
    .bucket = bucket,
    .name = "2026/12/zurich.jpg",
    .ns = query.ns
  };
  const data::object_name wrong_prefix {
    .bucket = bucket,
    .name = "2027/01/oslo.jpg",
    .ns = query.ns
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_policy = op::policy(plan);
  const auto& listing_residuals = op::residuals(plan);
  const auto& listing_scan = op::scan(plan);

  CHECK(op::object_listing_index::current == op::index(plan));
  CHECK(!listing_policy.include_versions);
  CHECK("/" == listing_policy.delimiter);
  CHECK(data::listing_order::ordered == listing_policy.order);
  REQUIRE(listing_policy.limit);
  CHECK(100 == *listing_policy.limit);
  CHECK(listing_residuals.prefix == query.prefix);
  CHECK(listing_residuals.marker == query.marker);
  CHECK(listing_residuals.end_marker == query.end_marker);
  CHECK(!interval::contains(listing_scan, bytes_of(key::current_index_key(marker))));
  CHECK(interval::contains(listing_scan, bytes_of(key::current_index_key(included))));
  CHECK(!interval::contains(listing_scan, bytes_of(key::current_index_key(past_end))));
  CHECK(!interval::contains(listing_scan, bytes_of(key::current_index_key(wrong_prefix))));
}

TEST_CASE("SALad bounded object listing windows push current bounds into key intervals",
          "[rgw][salad][listing][bounded-window]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_query query {
    .bucket = bucket,
    .prefix = "photos/",
    .marker = {
      .name = "photos/2025/"
    },
    .end_marker = {
      .name = "photos/2028/"
    },
    .ns = "metadata",
    .limit = 100
  };
  const auto current_key = [&bucket, &query](std::string name) {
    return key::current_index_key(data::object_name {
      .bucket = bucket,
      .name = std::move(name),
      .ns = query.ns
    });
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_residuals = op::residuals(plan);
  const auto& listing_scan = op::scan(plan);

  CHECK(op::object_listing_index::current == op::index(plan));
  CHECK(listing_residuals.prefix == query.prefix);
  CHECK(listing_residuals.marker == query.marker);
  CHECK(listing_residuals.end_marker == query.end_marker);
  CHECK(!interval::contains(listing_scan,
                            bytes_of(current_key("photos/2025/"))));
  CHECK(interval::contains(listing_scan,
                           bytes_of(current_key("photos/2026/a.jpg"))));
  CHECK(interval::contains(listing_scan,
                           bytes_of(current_key("photos/2027/a.jpg"))));
  CHECK(!interval::contains(listing_scan,
                            bytes_of(current_key("photos/2028/"))));
  CHECK(!interval::contains(listing_scan,
                            bytes_of(current_key("photos/readme.txt"))));
}

TEST_CASE("SALad bounded object listing windows group prefixes inside bounds",
          "[rgw][salad][listing][bounded-window]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .marker = {
      .name = "photos/2025/"
    },
    .end_marker = {
      .name = "photos/2028/"
    },
    .ns = "metadata",
    .limit = 10
  });
  std::vector entries {
    current_index_entry(bucket, "photos/2024/a.jpg"),
    current_index_entry(bucket, "photos/2025/a.jpg"),
    current_index_entry(bucket, "photos/2026/a.jpg"),
    current_index_entry(bucket, "photos/2026/b/preview.jpg"),
    current_index_entry(bucket, "photos/2027/a.jpg"),
    current_index_entry(bucket, "photos/2028/a.jpg"),
    current_index_entry(bucket, "photos/readme.txt")
  };
  const auto page = list_scanned_entries(plan, entries);

  CHECK(std::empty(page.objects));
  REQUIRE(2 == std::size(page.common_prefixes));
  CHECK("photos/2026/" == page.common_prefixes[0].prefix);
  CHECK("photos/2027/" == page.common_prefixes[1].prefix);
  CHECK(!page.truncated);
}

TEST_CASE("SALad bounded object listing windows return empty crossed current bounds",
          "[rgw][salad][listing][bounded-window]")
{
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = samples::sample_bucket(),
    .prefix = "photos/",
    .marker = {
      .name = "photos/2028/"
    },
    .end_marker = {
      .name = "photos/2025/"
    },
    .ns = "metadata"
  });

  CHECK(interval::is_empty_expression(op::scan(plan)));
}

TEST_CASE("SALad bounded object listing windows fall back to residual bounds",
          "[rgw][salad][listing][bounded-window]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_query query {
    .bucket = bucket,
    .prefix = "photos/",
    .marker = {
      .name = "photos/2025/"
    },
    .end_marker = {
      .name = "photos/2028/"
    },
    .ns = "ignored-when-not-enforced",
    .enforce_ns = false,
    .limit = 10
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_residuals = op::residuals(plan);
  std::vector entries {
    current_index_entry(bucket, "photos/2024/a.jpg"),
    current_index_entry(bucket, "photos/2026/a.jpg", "metadata"),
    current_index_entry(bucket, "photos/2027/a.jpg", "thumbnails"),
    current_index_entry(bucket, "photos/2028/a.jpg"),
    current_index_entry(bucket, "videos/2026/a.jpg")
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(listing_residuals.prefix);
  REQUIRE(listing_residuals.marker);
  REQUIRE(listing_residuals.end_marker);
  CHECK(query.prefix == *listing_residuals.prefix);
  CHECK(query.marker == *listing_residuals.marker);
  CHECK(query.end_marker == *listing_residuals.end_marker);
  REQUIRE(2 == std::size(page.objects));
  CHECK("photos/2026/a.jpg" == page.objects[0].object.name);
  CHECK("photos/2027/a.jpg" == page.objects[1].object.name);
  CHECK(!page.truncated);
}

TEST_CASE("SALad listing request uses continuation before marker and start-after",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_request request {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/01/a.jpg"
    },
    .continuation = {
      .name = "2026/02/b.jpg"
    },
    .start_after = "2026/00/",
    .ns = "metadata",
    .limit = 10
  };
  const auto query = op::normalize_object_listing_request(request);
  const auto plan = op::plan_object_listing(request);
  const data::object_name continuation {
    .bucket = bucket,
    .name = "2026/02/b.jpg",
    .ns = request.ns
  };

  CHECK("2026/02/b.jpg" == query.marker.name);
  CHECK(query.marker.instance.empty());
  CHECK(op::residuals(plan).marker == query.marker);
  CHECK(!interval::contains(op::scan(plan),
                            bytes_of(key::current_index_key(continuation))));
}

TEST_CASE("SALad listing request uses marker before start-after",
          "[rgw][salad][listing]")
{
  const data::object_list_request request {
    .bucket = samples::sample_bucket(),
    .prefix = "2026/",
    .marker = {
      .name = "2026/02/b.jpg"
    },
    .start_after = "2026/01/a.jpg",
    .ns = "metadata"
  };
  const auto query = op::normalize_object_listing_request(request);

  CHECK("2026/02/b.jpg" == query.marker.name);
  CHECK(query.marker.instance.empty());
}

TEST_CASE("SALad listing request turns start-after into an exclusive cursor",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_request {
    .bucket = bucket,
    .prefix = "photos/",
    .start_after = "photos/b.jpg",
    .ns = "metadata"
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/b.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/c.jpg"))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  CHECK("photos/c.jpg" == page.objects[0].object.name);
}

TEST_CASE("SALad listing handles absent and past-end markers",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto marker_entries = [&bucket] {
    return std::vector {
      current_index_entry(samples::sample_bucket_index_entry(bucket, "bar")),
      current_index_entry(samples::sample_bucket_index_entry(bucket, "baz")),
      current_index_entry(samples::sample_bucket_index_entry(bucket, "foo")),
      current_index_entry(samples::sample_bucket_index_entry(bucket, "quxx"))
    };
  };
  const auto absent_marker = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "blah"
    },
    .ns = "metadata"
  });
  auto entries = marker_entries();
  const auto absent_marker_page = list_scanned_entries(absent_marker, entries);

  REQUIRE(2 == std::size(absent_marker_page.objects));
  CHECK("foo" == absent_marker_page.objects[0].object.name);
  CHECK("quxx" == absent_marker_page.objects[1].object.name);

  const auto past_end_marker = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "zzz"
    },
    .ns = "metadata"
  });
  entries = marker_entries();
  const auto past_end_marker_page = list_scanned_entries(past_end_marker, entries);

  CHECK(std::empty(past_end_marker_page.objects));
  CHECK(std::empty(past_end_marker_page.common_prefixes));
  CHECK(!past_end_marker_page.truncated);
}

TEST_CASE("SALad S3 listing interop maps null version ids at the edge",
          "[rgw][salad][listing]")
{
  const auto marker =
    interop::object_cursor_from_s3_version_marker("photos/a.jpg", "null");
  const data::object_list_request request {
    .bucket = samples::sample_bucket(),
    .marker = marker,
    .ns = "metadata",
    .include_versions = true
  };
  const auto preplan = op::prepare_object_listing(request);
  const data::object_list_cursor next_cursor {
    .name = "photos/b.jpg"
  };
  const auto next = interop::s3_version_position_for(next_cursor);

  CHECK("photos/a.jpg" == marker.name);
  CHECK(marker.instance.empty());
  CHECK(marker.exact_instance);
  CHECK("null" == interop::s3_visible_version_id(marker.instance));
  CHECK("null" == next.version_id);

  REQUIRE(preplan.requirements.marker);
  CHECK(preplan.requirements.marker->instance.empty());
  CHECK(preplan.requirements.marker->exact_instance);
}

TEST_CASE("SALad S3 null version markers resume after internal empty instances",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto null_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::current, "", 3);
  const auto older_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-2", 2);
  const auto oldest_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1", 1);
  const auto preplan = interop::prepare_s3_list_versions({
    .bucket = bucket,
    .key_marker = "logs/2026/a.txt",
    .version_id_marker = "null",
    .ns = "metadata",
    .limit = 1
  });
  const fake_cursor_resolver resolver {
    .index_keys = {
      key::version_index_key(null_version),
      key::version_index_key(older_version),
      key::version_index_key(oldest_version)
    }
  };
  const auto resolved = op::resolve_object_listing_cursors(preplan, resolver);
  const auto plan = op::plan_object_listing(resolved);
  const std::vector entries {
    null_version,
    older_version,
    oldest_version
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(op::ready_to_plan(resolved));
  REQUIRE(1 == std::size(page.objects));
  CHECK("version-2" == page.objects[0].object.instance);
  CHECK(page.truncated);
  CHECK(page.next_marker.exact_instance);
}

TEST_CASE("SALad S3 key-only version markers resume at the key version set",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const std::vector entries {
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::current, "version-3", 3),
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-2", 2),
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1", 1),
    version_entry(bucket, "logs/2026/b.txt",
                  data::version_visibility::current, "version-4", 4)
  };
  const auto preplan = interop::prepare_s3_list_versions({
    .bucket = bucket,
    .prefix = "logs/2026/",
    .key_marker = "logs/2026/a.txt",
    .ns = "metadata"
  });
  const auto plan = op::plan_object_listing(preplan);
  const auto page = op::list_objects(plan, entries);

  CHECK(op::ready_to_plan(preplan));
  REQUIRE(4 == std::size(page.objects));
  CHECK("logs/2026/a.txt" == page.objects[0].object.name);
  CHECK("version-3" == page.objects[0].object.instance);
  CHECK("logs/2026/a.txt" == page.objects[1].object.name);
  CHECK("version-2" == page.objects[1].object.instance);
  CHECK("logs/2026/a.txt" == page.objects[2].object.name);
  CHECK("version-1" == page.objects[2].object.instance);
  CHECK("logs/2026/b.txt" == page.objects[3].object.name);
}

TEST_CASE("SALad materialized version records resolve exact listing cursors",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const std::vector records {
    data::object_version_record {
      .object = {
        .bucket = bucket,
        .name = "logs/2026/a.txt",
        .ns = "metadata",
        .instance = "version-2"
      },
      .visibility = data::version_visibility::current,
      .exists = true,
      .epoch = 2
    },
    data::object_version_record {
      .object = {
        .bucket = bucket,
        .name = "logs/2026/a.txt",
        .ns = "metadata",
        .instance = "version-1"
      },
      .visibility = data::version_visibility::noncurrent,
      .exists = true,
      .epoch = 1
    }
  };
  const auto preplan = interop::prepare_s3_list_versions({
    .bucket = bucket,
    .key_marker = "logs/2026/a.txt",
    .version_id_marker = "version-2",
    .ns = "metadata"
  });
  const auto missing = interop::prepare_s3_list_versions({
    .bucket = bucket,
    .key_marker = "logs/2026/a.txt",
    .version_id_marker = "missing-version",
    .ns = "metadata"
  });
  record_cursor_resolver resolver {records};
  const auto resolved = op::resolve_object_listing_cursors(preplan, resolver);
  const auto unresolved = op::resolve_object_listing_cursors(missing, resolver);

  CHECK(op::ready_to_plan(resolved));
  REQUIRE(resolved.query.marker.epoch);
  CHECK(2 == *resolved.query.marker.epoch);

  CHECK(!op::ready_to_plan(unresolved));
  REQUIRE(unresolved.requirements.marker);
  CHECK("missing-version" == unresolved.requirements.marker->instance);
}

TEST_CASE("SALad Swift listing interop translates path at the protocol edge",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto request = interop::request_with_swift_path(data::object_list_request {
    .bucket = bucket,
    .ns = "metadata"
  }, "photos");
  auto entries = std::vector {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/b/c.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos2/a.jpg"))
  };
  const auto page = list_scanned_entries(op::plan_object_listing(request), entries);

  REQUIRE(1 == std::size(page.objects));
  CHECK("photos/a.jpg" == page.objects[0].object.name);
  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("photos/b/" == page.common_prefixes[0].prefix);
}

TEST_CASE("SALad Swift listing interop rejects path with prefix or delimiter",
          "[rgw][salad][listing]")
{
  CHECK_THROWS_AS(interop::request_with_swift_path(data::object_list_request {
                    .bucket = samples::sample_bucket(),
                    .prefix = "photos/"
                  }, "archive"),
                  std::invalid_argument);

  CHECK_THROWS_AS(interop::request_with_swift_path(data::object_list_request {
                    .bucket = samples::sample_bucket(),
                    .delimiter = "/"
                  }, "archive"),
                  std::invalid_argument);
}

TEST_CASE("SALad listing planner rejects unordered delimiter grouping",
          "[rgw][salad][listing]")
{
  CHECK_THROWS_AS(op::plan_object_listing(data::object_list_query {
                    .bucket = samples::sample_bucket(),
                    .delimiter = "/",
                    .ns = "metadata",
                    .order = data::listing_order::unordered
                  }),
                  std::invalid_argument);
}

TEST_CASE("SALad listing request keeps current continuation as next page cursor",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/b.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "photos/c.jpg"))
  };

  const auto plan = op::plan_object_listing(data::object_list_request {
    .bucket = bucket,
    .prefix = "photos/",
    .continuation = {
      .name = "photos/a.jpg"
    },
    .ns = "metadata",
    .limit = 1
  });
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  CHECK("photos/b.jpg" == page.objects[0].object.name);
  CHECK(page.truncated);
  CHECK("photos/b.jpg" == page.next_marker.name);
  CHECK(page.next_marker.instance.empty());
}

TEST_CASE("SALad listing request keeps version continuation as residual cursor",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto first_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1");
  const auto second_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-2");
  const auto preplan = op::prepare_object_listing(data::object_list_request {
    .bucket = bucket,
    .prefix = "logs/2026/",
    .continuation = {
      .name = "logs/2026/a.txt",
      .instance = "version-1",
      .exact_instance = true
    },
    .ns = "metadata",
    .include_versions = true
  });
  const auto resolved =
    op::resolve_marker_cursor(preplan, first_version.epoch);
  const auto plan = op::plan_object_listing(resolved);
  const auto& listing_residuals = op::residuals(plan);
  const std::vector entries {
    first_version,
    second_version
  };
  const auto page = op::list_objects(plan, entries);

  CHECK(!op::ready_to_plan(preplan));
  REQUIRE(preplan.requirements.marker);
  CHECK("logs/2026/a.txt" == preplan.requirements.marker->name);
  CHECK("version-1" == preplan.requirements.marker->instance);
  CHECK(!preplan.requirements.marker->epoch);
  CHECK_THROWS_AS(op::plan_object_listing(preplan), std::invalid_argument);
  CHECK(op::ready_to_plan(resolved));
  CHECK(listing_residuals.marker);
  REQUIRE(listing_residuals.marker->epoch);
  CHECK(first_version.epoch == *listing_residuals.marker->epoch);
  REQUIRE(1 == std::size(page.objects));
  CHECK("version-2" == page.objects[0].object.instance);
}

TEST_CASE("SALad object listing resolver resolves marker and end-marker cursors",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto first_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1", 3);
  const auto second_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-2", 2);
  const auto third_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::current, "version-3", 1);
  const auto preplan = op::prepare_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "logs/2026/",
    .marker = {
      .name = "logs/2026/a.txt",
      .instance = "version-1",
      .exact_instance = true
    },
    .end_marker = {
      .name = "logs/2026/a.txt",
      .instance = "version-3",
      .exact_instance = true
    },
    .ns = "metadata",
    .include_versions = true
  });
  const fake_cursor_resolver resolver {
    .index_keys = {
      key::version_index_key(first_version),
      key::version_index_key(second_version),
      key::version_index_key(third_version)
    }
  };
  const auto resolved = op::resolve_object_listing_cursors(preplan, resolver);
  const auto plan = op::plan_object_listing(resolved);
  const auto& listing_residuals = op::residuals(plan);
  const std::vector entries {
    first_version,
    second_version,
    third_version
  };
  const auto page = op::list_objects(plan, entries);

  CHECK(!op::ready_to_plan(preplan));
  CHECK(op::ready_to_plan(resolved));
  REQUIRE(listing_residuals.marker);
  REQUIRE(listing_residuals.end_marker);
  CHECK(first_version.epoch == *listing_residuals.marker->epoch);
  CHECK(third_version.epoch == *listing_residuals.end_marker->epoch);
  REQUIRE(1 == std::size(page.objects));
  CHECK("version-2" == page.objects[0].object.instance);
}

TEST_CASE("SALad object listing resolver preserves unresolved missing cursors",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto preplan = op::prepare_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "logs/2026/a.txt",
      .instance = "missing-version",
      .exact_instance = true
    },
    .end_marker = {
      .name = "logs/2026/z.txt",
      .instance = "missing-end-version",
      .exact_instance = true
    },
    .ns = "metadata",
    .include_versions = true
  });
  const fake_cursor_resolver resolver;
  const auto resolved = op::resolve_object_listing_cursors(preplan, resolver);

  CHECK(!op::ready_to_plan(resolved));
  REQUIRE(resolved.requirements.marker);
  REQUIRE(resolved.requirements.end_marker);
  CHECK("missing-version" == resolved.requirements.marker->instance);
  CHECK("missing-end-version" == resolved.requirements.end_marker->instance);
  CHECK_THROWS_AS(op::plan_object_listing(resolved), std::invalid_argument);
}

TEST_CASE("SALad listing planner records residual name bounds for cross-namespace scans",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_query query {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/03/paris.jpg"
    },
    .end_marker = {
      .name = "2026/12/"
    },
    .ns = "ignored-when-not-enforced",
    .enforce_ns = false
  };
  const data::object_name metadata_object {
    .bucket = bucket,
    .name = "2026/03/rome.jpg",
    .ns = "metadata"
  };
  const data::object_name other_namespace_object {
    .bucket = bucket,
    .name = "2026/03/rome.jpg",
    .ns = "thumbnails"
  };
  const data::object_name wrong_prefix {
    .bucket = bucket,
    .name = "2027/01/oslo.jpg",
    .ns = "metadata"
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_residuals = op::residuals(plan);
  const auto& listing_scan = op::scan(plan);

  CHECK(op::object_listing_index::current == op::index(plan));
  REQUIRE(listing_residuals.prefix);
  REQUIRE(listing_residuals.marker);
  REQUIRE(listing_residuals.end_marker);
  CHECK(query.prefix == *listing_residuals.prefix);
  CHECK(query.marker == *listing_residuals.marker);
  CHECK(query.end_marker == *listing_residuals.end_marker);
  CHECK(interval::contains(listing_scan,
                           bytes_of(key::current_index_key(metadata_object))));
  CHECK(interval::contains(listing_scan,
                           bytes_of(key::current_index_key(other_namespace_object))));
  CHECK(interval::contains(listing_scan,
                           bytes_of(key::current_index_key(wrong_prefix))));
}

TEST_CASE("SALad listing planner uses version index and keeps object markers residual",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_query query {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/03/paris.jpg"
    },
    .ns = "metadata",
    .include_versions = true
  };
  const auto version = samples::sample_bucket_index_entry(bucket,
                                                         "2026/03/rome.jpg");
  const data::object_name current {
    .bucket = bucket,
    .name = version.object.name,
    .ns = version.object.ns
  };
  const auto plan = op::plan_object_listing(query);
  const auto& listing_residuals = op::residuals(plan);

  CHECK(op::object_listing_index::version == op::index(plan));
  CHECK(op::policy(plan).include_versions);
  CHECK(listing_residuals.prefix == query.prefix);
  CHECK(listing_residuals.marker);
  CHECK(!listing_residuals.end_marker);
  CHECK(interval::contains(op::scan(plan), bytes_of(key::version_index_key(version))));
  CHECK(!interval::contains(op::scan(plan), bytes_of(key::current_index_key(current))));
}

TEST_CASE("SALad listing planner produces empty current scans for crossed bounds",
          "[rgw][salad][listing]")
{
  const data::object_list_query query {
    .bucket = samples::sample_bucket(),
    .prefix = "2026/",
    .marker = {
      .name = "2026/12/"
    },
    .end_marker = {
      .name = "2026/03/"
    },
    .ns = "metadata"
  };

  CHECK(interval::is_empty_expression(op::scan(op::plan_object_listing(query))));
}

TEST_CASE("SALad read-only scan source feeds current-index pages",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto other_bucket = bucket;
  other_bucket.name = "videos";
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/02/b.jpg"
    },
    .end_marker = {
      .name = "2026/05/"
    },
    .ns = "metadata",
    .limit = 10
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/01/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/02/b.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/03/c.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/04/d.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/05/e.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/03/thumb.jpg",
                                                           "thumbnails")),
    current_index_entry(samples::sample_bucket_index_entry(other_bucket,
                                                           "2026/03/c.jpg")),
    version_index_entry(samples::sample_bucket_index_entry(bucket, "2026/03/c.jpg"))
  };

  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("2026/03/c.jpg" == page.objects[0].object.name);
  CHECK("2026/04/d.jpg" == page.objects[1].object.name);
  CHECK(std::empty(page.common_prefixes));
  CHECK(!page.truncated);
}

TEST_CASE("SALad read-only scan source produces RGW-shaped listing pages",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 2
  });
  auto videos_bucket = bucket;
  videos_bucket.name = "videos";
  std::vector entries {
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "a.txt")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2026/a.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2026/b.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2027/a.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/readme.txt")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(videos_bucket,
                                               "photos/2026/a.jpg"))
  };
  const auto page = list_scanned_entries(plan, entries);

  CHECK(std::empty(page.objects));
  REQUIRE(2 == std::size(page.common_prefixes));
  CHECK("photos/2026/" == page.common_prefixes[0].prefix);
  CHECK("photos/2027/" == page.common_prefixes[1].prefix);
  CHECK(page.truncated);
  CHECK("photos/2027/" == page.next_marker.name);
  CHECK(page.next_marker.instance.empty());
}

TEST_CASE("SALad scan source maps SAL bucket-list contract fields",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .marker = {
      .name = "photos/2026/"
    },
    .ns = "metadata",
    .limit = 3
  });
  std::vector entries {
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2026/a.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2026/b.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/2027/a.jpg")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/readme.txt")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/z-last.txt")),
    op::object_listing_scan_entry_for(
      plan, samples::sample_bucket_index_entry(bucket, "photos/zz-extra.txt"))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("photos/2027/" == page.common_prefixes[0].prefix);
  CHECK("photos/readme.txt" == page.objects[0].object.name);
  CHECK("photos/z-last.txt" == page.objects[1].object.name);
  CHECK(page.truncated);
  CHECK("photos/z-last.txt" == page.next_marker.name);
  CHECK(page.next_marker.instance.empty());
}

TEST_CASE("SALad captured RGW listing fixture matches delimiter pagination",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto fixture = rgw_delimiter_pagination_capture_fixture(bucket);

  check_rgw_capture_metadata(fixture.metadata,
                             s3tests_delimiter_pagination_capture_count);
  CHECK(s3tests_delimiter_pagination_capture_count ==
        check_rgw_listing_capture_fixture(bucket, fixture));
}

TEST_CASE("SALad captured RGW listing fixture matches delimiter variants",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  std::size_t checked_cases = 0;

  for (const auto& expected : s3tests_alternative_delimiter_expectations) {
    const auto fixture =
      rgw_alternative_delimiter_capture_fixture(bucket, expected);
    check_rgw_capture_metadata(fixture.metadata, 2);
    checked_cases += check_rgw_listing_capture_fixture(bucket, fixture);
  }

  CHECK(s3tests_alternative_delimiter_capture_count == checked_cases);
  CHECK(rgw_listing_capture_case_count ==
        s3tests_delimiter_pagination_capture_count + checked_cases);
}

TEST_CASE("SALad read-only scan source preserves cross-namespace residual work",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto other_bucket = bucket;
  other_bucket.name = "videos";
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/02/b.jpg"
    },
    .end_marker = {
      .name = "2026/05/"
    },
    .ns = "not-pushed",
    .enforce_ns = false
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2025/12/old.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/02/b.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/03/c.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/04/d.jpg",
                                                           "thumbnails")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "2026/05/e.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(other_bucket,
                                                           "2026/03/c.jpg"))
  };

  const auto scanned_count = listing_scan_match_count(plan, entries);
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(5 == scanned_count);
  REQUIRE(2 == std::size(page.objects));
  CHECK("2026/03/c.jpg" == page.objects[0].object.name);
  CHECK("2026/04/d.jpg" == page.objects[1].object.name);
  CHECK("thumbnails" == page.objects[1].object.ns);
}

TEST_CASE("SALad canonical KV source preserves cross-namespace residual work",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto other_bucket = bucket;
  other_bucket.name = "videos";
  op::object_listing_kv_source source {
    .rows = {
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "2025/12/old.jpg")),
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "2026/02/b.jpg")),
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "2026/03/c.jpg")),
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "2026/04/d.jpg",
                                           "thumbnails")),
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "2026/05/e.jpg")),
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(other_bucket, "2026/03/c.jpg"))
    }
  };
  op::sort_object_listing_kv_rows(source.rows);

  const auto page = op::read_object_listing(
    source,
    data::object_list_request {
      .bucket = bucket,
      .prefix = "2026/",
      .marker = {
        .name = "2026/02/b.jpg"
      },
      .end_marker = {
        .name = "2026/05/"
      },
      .ns = "not-pushed",
      .enforce_ns = false
    });

  REQUIRE(2 == std::size(page.objects));
  CHECK("2026/03/c.jpg" == page.objects[0].object.name);
  CHECK("metadata" == page.objects[0].object.ns);
  CHECK("2026/04/d.jpg" == page.objects[1].object.name);
  CHECK("thumbnails" == page.objects[1].object.ns);
  CHECK(source.object_listing_metrics().scanned <
        static_cast<data::object_count>(std::size(source.rows)));
}

TEST_CASE("SALad listing preserves borrowed rows and consumes owned rows",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata"
  });
  std::vector entries {
    current_index_entry(
      samples::sample_bucket_index_entry(bucket, "photos/a.jpg")),
    current_index_entry(
      samples::sample_bucket_index_entry(bucket, "photos/b.jpg"))
  };

  const auto borrowed = op::list_objects_from_scan(plan, entries);

  REQUIRE(2 == std::size(borrowed.objects));
  CHECK("photos/a.jpg" == entries[0].entry.object.name);
  CHECK("photos/b.jpg" == entries[1].entry.object.name);

  const auto consumed = op::list_objects_from_scan(plan, std::move(entries));

  REQUIRE(2 == std::size(consumed.objects));
  CHECK("photos/a.jpg" == consumed.objects[0].object.name);
  CHECK("photos/b.jpg" == consumed.objects[1].object.name);
}

TEST_CASE("SALad canonical KV source rejects key/value mismatches",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto mismatched = op::object_listing_kv_row_for(
    op::object_listing_index::current,
    samples::sample_bucket_index_entry(bucket, "photos/c.jpg"));
  mismatched.storage_key = key::current_index_key(data::object_name {
    .bucket = bucket,
    .name = "photos/b.jpg",
    .ns = "metadata"
  });
  op::object_listing_kv_source source {
    .rows = {
      op::object_listing_kv_row_for(
        op::object_listing_index::current,
        samples::sample_bucket_index_entry(bucket, "photos/a.jpg")),
      std::move(mismatched)
    }
  };
  op::sort_object_listing_kv_rows(source.rows);

  const auto page = op::read_object_listing(
    source,
    data::object_list_request {
      .bucket = bucket,
      .prefix = "photos/",
      .ns = "metadata"
    });

  REQUIRE(1 == std::size(page.objects));
  CHECK("photos/a.jpg" == page.objects.front().object.name);
}

TEST_CASE("SALad read-only scan source keeps version-index records separate",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto first_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::current, "version-2");
  const auto second_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1");
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "logs/2026/",
    .ns = "metadata",
    .include_versions = true
  });
  std::vector entries {
    current_index_entry(first_version),
    version_index_entry(first_version),
    version_index_entry(second_version),
    version_index_entry(samples::sample_bucket_index_entry(
      bucket, "logs/2025/a.txt", "metadata",
      data::version_visibility::noncurrent)),
    version_index_entry(samples::sample_bucket_index_entry(
      bucket, "logs/2026/b.txt", "metadata",
      data::version_visibility::hidden))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("logs/2026/a.txt" == page.objects[0].object.name);
  CHECK("version-1" == page.objects[0].object.instance);
  CHECK("logs/2026/a.txt" == page.objects[1].object.name);
  CHECK("version-2" == page.objects[1].object.instance);
}

TEST_CASE("SALad canonical KV source resolves exact version cursors and delete markers",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  auto newest = version_entry(bucket, "logs/2026/a.txt",
                              data::version_visibility::current,
                              "version-3", 3);
  auto marker = version_entry(bucket, "logs/2026/a.txt",
                              data::version_visibility::noncurrent,
                              "version-2", 2);
  auto delete_marker = version_entry(bucket, "logs/2026/a.txt",
                                     data::version_visibility::noncurrent,
                                     "version-1", 1);
  delete_marker.kind = data::object_kind::delete_marker;
  delete_marker.exists = false;
  op::object_listing_kv_source source {
    .rows = {
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(newest)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(marker)),
      op::object_listing_kv_row_for(op::object_listing_index::version,
                                    std::move(delete_marker))
    }
  };
  op::sort_object_listing_kv_rows(source.rows);

  const auto page = op::read_object_listing(
    source,
    data::object_list_request {
      .bucket = bucket,
      .marker = {
        .name = "logs/2026/a.txt",
        .instance = "version-2",
        .exact_instance = true
      },
      .ns = "metadata",
      .include_versions = true
    });

  REQUIRE(1 == std::size(page.objects));
  CHECK("version-1" == page.objects.front().object.instance);
  CHECK(data::object_kind::delete_marker == page.objects.front().kind);
  CHECK(data::version_visibility::noncurrent == page.objects.front().visibility);
}

TEST_CASE("SALad version listing residual cursors compare name and instance",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto first_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-1", 3);
  const auto second_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::noncurrent, "version-2", 2);
  const auto third_version =
    version_entry(bucket, "logs/2026/a.txt",
                  data::version_visibility::current, "version-3", 1);
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "logs/2026/",
    .marker = {
      .name = "logs/2026/a.txt",
      .instance = "version-1",
      .exact_instance = true,
      .epoch = first_version.epoch
    },
    .end_marker = {
      .name = "logs/2026/a.txt",
      .instance = "version-3",
      .exact_instance = true,
      .epoch = third_version.epoch
    },
    .ns = "metadata",
    .include_versions = true
  });
  const std::vector entries {
    first_version,
    second_version,
    third_version
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  CHECK("logs/2026/a.txt" == page.objects[0].object.name);
  CHECK("version-2" == page.objects[0].object.instance);
}

TEST_CASE("SALad object listing filters current visible entries",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata"
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "a"),
    samples::sample_bucket_index_entry(bucket, "b", "metadata",
                                       data::version_visibility::noncurrent),
    samples::sample_bucket_index_entry(bucket, "c", "metadata",
                                       data::version_visibility::hidden),
    samples::sample_bucket_index_entry(bucket, "d", "metadata",
                                       data::version_visibility::current, false),
    samples::sample_bucket_index_entry(bucket, "e", "metadata",
                                       data::version_visibility::current, true,
                                       data::object_kind::delete_marker),
    samples::sample_bucket_index_entry(bucket, "f")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("a" == page.objects[0].object.name);
  CHECK("f" == page.objects[1].object.name);
  CHECK(std::empty(page.common_prefixes));
  CHECK(!page.truncated);
}

TEST_CASE("SALad object listing applies residual object-name filters",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "2026/",
    .marker = {
      .name = "2026/03/paris.jpg"
    },
    .end_marker = {
      .name = "2026/12/"
    },
    .ns = "ignored",
    .enforce_ns = false
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "2025/12/old.jpg"),
    samples::sample_bucket_index_entry(bucket, "2026/03/paris.jpg"),
    samples::sample_bucket_index_entry(bucket, "2026/03/rome.jpg"),
    samples::sample_bucket_index_entry(bucket, "2026/04/oslo.jpg", "thumbnails"),
    samples::sample_bucket_index_entry(bucket, "2026/12/zurich.jpg")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("2026/03/rome.jpg" == page.objects[0].object.name);
  CHECK("2026/04/oslo.jpg" == page.objects[1].object.name);
}

TEST_CASE("SALad object listing groups delimiter common prefixes",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata"
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "photos/2026/a.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/2026/b.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/2027/a.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/readme.txt")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  REQUIRE(2 == std::size(page.common_prefixes));
  CHECK("photos/readme.txt" == page.objects[0].object.name);
  CHECK("photos/2026/" == page.common_prefixes[0].prefix);
  CHECK("photos/2027/" == page.common_prefixes[1].prefix);
}

TEST_CASE("SALad object listing counts repeated common prefixes once",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 1
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "photos/2026/a.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/2026/b.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/2027/a.jpg")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("photos/2026/" == page.common_prefixes[0].prefix);
  CHECK(std::empty(page.objects));
  CHECK(page.truncated);
  CHECK("photos/2026/" == page.next_marker.name);
  CHECK(page.next_marker.instance.empty());
}

TEST_CASE("SALad object listing skips a marker common-prefix group",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .marker = {
      .name = "photos/2026/"
    },
    .ns = "metadata"
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/2026/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/2026/b.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/2027/a.jpg"))
  };
  const auto page = list_scanned_entries(plan, entries);

  CHECK(std::empty(page.objects));
  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("photos/2027/" == page.common_prefixes[0].prefix);
}

TEST_CASE("SALad object listing treats end-marker common-prefix bounds as exclusive",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .end_marker = {
      .name = "photos/2026/"
    },
    .ns = "metadata"
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/2025/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/2026/a.jpg")),
    current_index_entry(samples::sample_bucket_index_entry(bucket,
                                                           "photos/readme.txt"))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("photos/2025/" == page.common_prefixes[0].prefix);
  CHECK(std::empty(page.objects));
}

TEST_CASE("SALad object listing groups arbitrary S3 delimiters",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .delimiter = "%",
    .ns = "metadata"
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "b%ar"),
    samples::sample_bucket_index_entry(bucket, "b%az"),
    samples::sample_bucket_index_entry(bucket, "c%ab"),
    samples::sample_bucket_index_entry(bucket, "foo")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  REQUIRE(2 == std::size(page.common_prefixes));
  CHECK("foo" == page.objects[0].object.name);
  CHECK("b%" == page.common_prefixes[0].prefix);
  CHECK("c%" == page.common_prefixes[1].prefix);
}

TEST_CASE("SALad object listing resumes after arbitrary delimiter prefixes",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .delimiter = "%",
    .marker = {
      .name = "b%"
    },
    .ns = "metadata"
  });
  std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "b%ar")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "b%az")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "c%ab")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "foo"))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(1 == std::size(page.objects));
  REQUIRE(1 == std::size(page.common_prefixes));
  CHECK("foo" == page.objects[0].object.name);
  CHECK("c%" == page.common_prefixes[0].prefix);
}

TEST_CASE("SALad unordered listing applies key bounds and preserves scanned order",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "a"
    },
    .end_marker = {
      .name = "d"
    },
    .ns = "metadata",
    .order = data::listing_order::unordered
  });
  const std::vector entries {
    current_index_entry(samples::sample_bucket_index_entry(bucket, "c")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "e")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "b")),
    current_index_entry(samples::sample_bucket_index_entry(bucket, "a"))
  };
  const auto page = op::list_objects_from_scan(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("c" == page.objects[0].object.name);
  CHECK("b" == page.objects[1].object.name);
}

TEST_CASE("SALad object listing scans canonical object version records",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();

  SECTION("current listing")
  {
    const auto plan = op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .prefix = "photos/",
      .ns = "metadata"
    });
    std::vector entries {
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(
          samples::sample_bucket_index_entry(bucket, "photos/c.jpg"))),
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(
          samples::sample_bucket_index_entry(bucket, "docs/readme.txt"))),
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(
          samples::sample_bucket_index_entry(bucket, "photos/a.jpg")))
    };
    sort_by_index_key(entries);

    const auto page = op::list_objects_from_scan(plan, entries);

    CHECK(std::vector<std::string_view> { "photos/a.jpg", "photos/c.jpg" } ==
          object_names(page));
  }

  SECTION("version listing")
  {
    auto older = version_entry(bucket, "photos/a.jpg",
                              data::version_visibility::noncurrent,
                              "version-older", 3);
    auto newer = version_entry(bucket, "photos/a.jpg",
                              data::version_visibility::current,
                              "version-newer", 9);
    const auto plan = op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .prefix = "photos/",
      .ns = "metadata",
      .include_versions = true
    });
    std::vector entries {
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(std::move(older))),
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(std::move(newer))),
      op::object_listing_scan_entry_for(
        plan, op::object_version_record_for(
          samples::sample_bucket_index_entry(bucket, "docs/readme.txt")))
    };
    sort_by_index_key(entries);

    const auto page = op::list_objects_from_scan(plan, entries);

    REQUIRE(2 == std::size(page.objects));
    CHECK("version-newer" == page.objects[0].object.instance);
    CHECK(9 == page.objects[0].epoch);
    CHECK("version-older" == page.objects[1].object.instance);
    CHECK(3 == page.objects[1].epoch);
  }
}

TEST_CASE("SALad object listing applies limits and next markers",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata",
    .limit = 2
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "a"),
    samples::sample_bucket_index_entry(bucket, "b"),
    samples::sample_bucket_index_entry(bucket, "c")
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("a" == page.objects[0].object.name);
  CHECK("b" == page.objects[1].object.name);
  CHECK(page.truncated);
  CHECK("b" == page.next_marker.name);
}

TEST_CASE("SALad object listing can emit directly into caller sinks",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 2
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "photos/a.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/raw/a.jpg"),
    samples::sample_bucket_index_entry(bucket, "photos/z.jpg")
  };
  std::vector<std::string> objects;
  std::vector<std::string> prefixes;

  const auto summary = op::list_objects_into(
    plan,
    entries,
    op::detail::object_listing_accessor<> {},
    [&objects](const data::bucket_index_entry& object,
               const data::bucket_index_entry& entry) {
      CHECK(object.object.name == entry.object.name);
      objects.push_back(object.object.name);
    },
    [&prefixes](const data::common_prefix& prefix) {
      prefixes.push_back(prefix.prefix);
    });

  CHECK(objects == std::vector<std::string> { "photos/a.jpg" });
  CHECK(prefixes == std::vector<std::string> { "photos/raw/" });
  CHECK(summary.truncated);
  CHECK(summary.next_marker.name == "photos/raw/");
  CHECK(2 == summary.emitted);
}

TEST_CASE("SALad object listing does not consume borrowed rvalue ranges",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata"
  });
  std::vector entries {
    samples::sample_bucket_index_entry(bucket, "a"),
    samples::sample_bucket_index_entry(bucket, "b")
  };
  const auto original = entries;
  auto borrowed = std::span {entries};
  const auto page = op::list_objects(plan, std::move(borrowed));

  CHECK(entries == original);
  CHECK(2 == std::size(page.objects));

  std::vector scanned {
    current_index_entry(bucket, "a"),
    current_index_entry(bucket, "b")
  };
  auto borrowed_scan = std::span {scanned};
  const auto scanned_page = op::list_objects_from_scan(
    plan, std::move(borrowed_scan));

  CHECK("a" == scanned[0].entry.object.name);
  CHECK("b" == scanned[1].entry.object.name);
  CHECK(2 == std::size(scanned_page.objects));
}

TEST_CASE("SALad object listing distinguishes unbounded and explicit zero limits",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "a"),
    samples::sample_bucket_index_entry(bucket, "b")
  };
  const auto unbounded = op::list_objects(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata"
    }),
    entries);
  const auto empty = op::list_objects(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata",
      .limit = 0
    }),
    entries);

  REQUIRE(2 == std::size(unbounded.objects));
  CHECK(!unbounded.truncated);
  CHECK(std::empty(empty.objects));
  CHECK(std::empty(empty.common_prefixes));
  CHECK(!empty.truncated);
  CHECK(empty.next_marker.name.empty());
}

TEST_CASE("SALad object listing scan budget bounds plain limited pages",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto bounded = op::object_listing_scan_budget_for(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata",
      .limit = 2
    }));
  const auto empty = op::object_listing_scan_budget_for(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata",
      .limit = 0
    }));
  const auto grouped = op::object_listing_scan_budget_for(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .delimiter = "/",
      .ns = "metadata",
      .limit = 2
    }));
  const auto unbounded = op::object_listing_scan_budget_for(
    op::plan_object_listing(data::object_list_query {
      .bucket = bucket,
      .ns = "metadata"
    }));

  REQUIRE(bounded.max_emit_candidates);
  CHECK(3 == *bounded.max_emit_candidates);
  CHECK(3 == bounded.kv_row_limit());
  CHECK(empty.empty());
  CHECK(0 == empty.kv_row_limit());
  CHECK_FALSE(grouped.max_emit_candidates);
  CHECK_FALSE(unbounded.max_emit_candidates);
}

TEST_CASE("SALad version listing includes visible versions and delete markers",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .ns = "metadata",
    .include_versions = true
  });
  const std::vector entries {
    samples::sample_bucket_index_entry(bucket, "a", "metadata",
                                       data::version_visibility::current),
    samples::sample_bucket_index_entry(bucket, "a", "metadata",
                                       data::version_visibility::noncurrent),
    samples::sample_bucket_index_entry(bucket, "b", "metadata",
                                       data::version_visibility::current, false,
                                       data::object_kind::delete_marker),
    samples::sample_bucket_index_entry(bucket, "c", "metadata",
                                       data::version_visibility::hidden)
  };
  const auto page = op::list_objects(plan, entries);

  REQUIRE(3 == std::size(page.objects));
  CHECK(data::object_kind::normal == page.objects[0].kind);
  CHECK(data::version_visibility::noncurrent == page.objects[1].visibility);
  CHECK(data::object_kind::delete_marker == page.objects[2].kind);
}

TEST_CASE("SALad version listing key markers include that object's versions",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "testobj"
    },
    .ns = "metadata",
    .include_versions = true
  });
  std::vector entries {
    version_index_entry(version_entry(bucket, "testobj",
                                      data::version_visibility::current,
                                      "version-3", 3)),
    version_index_entry(version_entry(bucket, "testobj",
                                      data::version_visibility::noncurrent,
                                      "version-2", 2)),
    version_index_entry(version_entry(bucket, "testobj",
                                      data::version_visibility::noncurrent,
                                      "version-1", 1)),
    version_index_entry(version_entry(bucket, "testobj-1",
                                      data::version_visibility::current,
                                      "version-3", 3)),
    version_index_entry(version_entry(bucket, "testobj-1",
                                      data::version_visibility::noncurrent,
                                      "version-2", 2))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(5 == std::size(page.objects));
  CHECK("testobj" == page.objects[0].object.name);
  CHECK("version-3" == page.objects[0].object.instance);
  CHECK("testobj" == page.objects[1].object.name);
  CHECK("version-2" == page.objects[1].object.instance);
  CHECK("testobj" == page.objects[2].object.name);
  CHECK("version-1" == page.objects[2].object.instance);
  CHECK("testobj-1" == page.objects[3].object.name);
  CHECK("version-3" == page.objects[3].object.instance);
  CHECK("testobj-1" == page.objects[4].object.name);
  CHECK("version-2" == page.objects[4].object.instance);
}

TEST_CASE("SALad version listing key end-markers exclude all versions of that object",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .end_marker = {
      .name = "testobj-1"
    },
    .ns = "metadata",
    .include_versions = true
  });
  std::vector entries {
    version_index_entry(version_entry(bucket, "testobj",
                                      data::version_visibility::current,
                                      "version-3", 3)),
    version_index_entry(version_entry(bucket, "testobj",
                                      data::version_visibility::noncurrent,
                                      "version-2", 2)),
    version_index_entry(version_entry(bucket, "testobj-1",
                                      data::version_visibility::current,
                                      "version-3", 3)),
    version_index_entry(version_entry(bucket, "testobj-1",
                                      data::version_visibility::noncurrent,
                                      "version-2", 2))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("testobj" == page.objects[0].object.name);
  CHECK("version-3" == page.objects[0].object.instance);
  CHECK("testobj" == page.objects[1].object.name);
  CHECK("version-2" == page.objects[1].object.instance);
}

TEST_CASE("SALad version listing markers compare by resolved epoch before instance",
          "[rgw][salad][listing]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket,
    .marker = {
      .name = "a",
      .instance = "a-middle",
      .exact_instance = true,
      .epoch = 2
    },
    .ns = "metadata",
    .include_versions = true
  });
  std::vector entries {
    version_index_entry(version_entry(bucket, "a",
                                      data::version_visibility::current,
                                      "z-new", 3)),
    version_index_entry(version_entry(bucket, "a",
                                      data::version_visibility::noncurrent,
                                      "a-middle", 2)),
    version_index_entry(version_entry(bucket, "a",
                                      data::version_visibility::noncurrent,
                                      "z-same-epoch", 2)),
    version_index_entry(version_entry(bucket, "a",
                                      data::version_visibility::noncurrent,
                                      "m-old", 1))
  };
  const auto page = list_scanned_entries(plan, entries);

  REQUIRE(2 == std::size(page.objects));
  CHECK("z-same-epoch" == page.objects[0].object.instance);
  CHECK(2 == page.objects[0].epoch);
  CHECK("m-old" == page.objects[1].object.instance);
  CHECK(1 == page.objects[1].epoch);
}

TEST_CASE("Listing source sinks need no canonical emitter for borrowed Datum views",
          "[salad][listing][projection]")
{
  const auto bucket = samples::sample_bucket();
  const std::array entries {compact_listing_entry {
    .object = {.bucket = bucket, .name = "plain"},
    .exists = true,
    .visibility = data::version_visibility::current}};
  const auto plan = op::plan_object_listing(data::object_list_query {.bucket = bucket});
  auto views = entries | std::views::transform([](const auto& entry) {
    return datum::view_of {entry};
  });
  const op::detail::object_listing_accessor<> accessor;
  using view_type = datum::view_of<compact_listing_entry>;
  static_assert(!op::detail::object_listing_emitter<decltype(accessor), view_type&>);

  struct sink_type final {
    unsigned observed = 0;
    sink_type() = default;
    sink_type(const sink_type&) = delete;

    const data::object_identity& operator()(const view_type& entry)
    {
      ++observed;
      return entry.object;
    }
  } sink;
  const auto summary = op::list_objects_into(plan, views, accessor, sink,
    [](const data::common_prefix&) { FAIL("A plain object has no common-prefix result"); });
  CHECK(1 == summary.emitted);
  CHECK_FALSE(summary.truncated);
  CHECK(1 == sink.observed);
  CHECK("plain" == entries.front().object.name);
}

TEST_CASE("Listing borrows a mutable noncopyable projection and propagates its errors",
          "[salad][listing][projection]")
{
  const auto bucket = samples::sample_bucket();
  const std::array entries {samples::sample_bucket_index_entry(bucket, "plain", "")};
  const auto plan = op::plan_object_listing(data::object_list_query {.bucket = bucket});
  struct projection_type final {
    unsigned observations = 0;
    bool fail_read = false;
    projection_type() = default;
    projection_type(const projection_type&) = delete;

    const data::bucket_index_entry& operator()(const data::bucket_index_entry& entry)
    {
      ++observations;
      if (fail_read) {
        throw std::runtime_error {"projection failed"};
      }
      return entry;
    }
  } project;
  const op::detail::object_listing_accessor accessor {std::ref(project)};
  CHECK(0 == project.observations);
  const auto page = op::list_objects(plan, entries, accessor);
  REQUIRE(1 == page.objects.size());
  CHECK(0 < project.observations);
  project.fail_read = true;
  CHECK_THROWS_AS(op::list_objects(plan, entries, accessor), std::runtime_error);
}

TEST_CASE("Listing source contracts need observations without storage keys",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  const auto record = op::object_version_record_for(
    samples::sample_bucket_index_entry(bucket, "plain"));
  struct row final { const data::object_version_record& entry; };
  struct source_type final {
    std::array<row, 1> rows;
    auto scan(const op::object_listing_plan&) { return std::span {rows}; }
  } source {{{record}}};
  static_assert(op::object_listing_scan_source<source_type>);
  const auto page = op::list_objects_from_scan_source(
    op::plan_object_listing(data::object_list_query {.bucket = bucket}), source);

  REQUIRE(1 == std::size(page.objects));
  CHECK(record.object == page.objects.front().object);
  CHECK("plain" == record.object.name);
}

TEST_CASE("Listing invokes rvalue-only canonical and prefix sinks without consuming sources",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket, .delimiter = "/"});
  std::vector rows {
    op::object_listing_scan_entry_for(plan, op::object_version_record_for(
      samples::sample_bucket_index_entry(bucket, "group/a"))),
    op::object_listing_scan_entry_for(plan, op::object_version_record_for(
      samples::sample_bucket_index_entry(bucket, "plain")))};
  using row_type = decltype(rows)::value_type;
  struct object_sink_type final {
    unsigned observed = 0;
    object_sink_type() = default;
    object_sink_type(const object_sink_type&) = delete;

    const std::string& operator()(data::bucket_index_entry&& value, const row_type& source)
    {
      ++observed;
      CHECK(value.object == source.entry.object);
      return source.entry.object.name;
    }
  } object_sink;
  unsigned prefixes = 0;
  const auto summary = op::list_objects_into(
    plan, rows | std::views::as_rvalue, op::detail::default_listing_scan_accessor,
    object_sink, [&prefixes](data::common_prefix&& prefix) {
      ++prefixes;
      CHECK("group/" == prefix.prefix);
    });

  CHECK(2 == summary.emitted);
  CHECK_FALSE(summary.truncated);
  CHECK(1 == object_sink.observed);
  CHECK(1 == prefixes);
  CHECK("plain" == rows.back().entry.object.name);
}

TEST_CASE("Listing interop borrows noncopyable callbacks and propagates their failures",
          "[salad][listing][interop][contract]")
{
  const auto bucket = samples::sample_bucket();
  const data::object_list_page page {
    .objects = {samples::sample_bucket_index_entry(bucket, "alpha"),
      samples::sample_bucket_index_entry(bucket, "beta", "metadata",
        data::version_visibility::current, false, data::object_kind::delete_marker)},
    .common_prefixes = {{"group/"}}};
  struct versions_sink final {
    unsigned observed = 0;
    bool fail = false;
    versions_sink() = default;
    versions_sink(const versions_sink&) = delete;

    void operator()(const interop::s3_list_versions_entry_view&)
    {
      ++observed;
      if (fail) { throw std::runtime_error {"version sink failed"}; }
    }
  } versions;
  interop::for_each_s3_list_versions_entry(page, versions, versions);
  CHECK(2 == versions.observed);
  versions.fail = true;
  CHECK_THROWS_AS(interop::for_each_s3_list_versions_entry(page, versions, versions),
                  std::runtime_error);

  struct swift_sink final {
    unsigned objects = 0;
    unsigned prefixes = 0;
    bool fail = false;
    swift_sink() = default;
    swift_sink(const swift_sink&) = delete;

    const data::bucket_index_entry& operator()(const data::bucket_index_entry& entry)
    {
      ++objects;
      if (fail) { throw std::runtime_error {"object sink failed"}; }
      return entry;
    }
    const data::common_prefix& operator()(const data::common_prefix& prefix)
    {
      ++prefixes;
      return prefix;
    }
  } swift;
  interop::for_each_swift_listing_entry(page, "", swift, swift);
  CHECK(2 == swift.objects);
  CHECK(1 == swift.prefixes);
  swift.fail = true;
  CHECK_THROWS_AS(interop::for_each_swift_listing_entry(page, "", swift, swift),
                  std::runtime_error);
}

TEST_CASE("Listing keys and planning require only their actual source operations",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  const auto entry = samples::sample_bucket_index_entry(bucket, "plain");
  struct key_record final {
    const data::object_identity& object;
    data::version_epoch epoch;
  };
  static_assert(op::detail::object_listing_key_record<key_record>);
  static_assert(!op::detail::object_listing_key_record<int>);
  const auto selected = op::object_listing_scan_entry_for(
    op::object_listing_index::version, key_record {entry.object, entry.epoch});
  CHECK(op::object_listing_storage_key_for(op::object_listing_index::version, entry) ==
        selected.storage_key);

  auto other_namespace = op::object_version_record_for(entry);
  other_namespace.object.ns = "other-namespace";
  other_namespace.epoch = 9;
  const std::array records {other_namespace, op::object_version_record_for(entry)};
  record_cursor_resolver resolver {records};
  static_assert(!op::object_listing_scan_source<record_cursor_resolver>);
  const auto plan = op::plan_object_listing_from_source(resolver, data::object_list_query {
    .bucket = bucket, .marker = {.name = "plain", .instance = "version-1", .exact_instance = true},
    .ns = "metadata", .include_versions = true});
  REQUIRE(op::residuals(plan).marker);
  CHECK(entry.epoch == op::residuals(plan).marker->epoch);
  CHECK(1 == resolver.resolutions);
}

namespace {

template <typename EntryT>
struct immovable_rows final
{
  std::vector<EntryT> rows;

  explicit immovable_rows(std::vector<EntryT> values) : rows(std::move(values))
  {}
  immovable_rows(const immovable_rows&) = delete;
  immovable_rows(immovable_rows&&) = delete;

  auto begin() { return std::begin(rows); }
  auto end() { return std::end(rows); }

};

} // anonymous namespace

TEST_CASE("Listing borrows range objects while preserving record ownership",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  const auto name = std::string(128, 'p');
  const auto plan = op::plan_object_listing(
    data::object_list_query {.bucket = bucket, .ns = "metadata"});

  SECTION("an immovable range supplies direct records") {
    immovable_rows source {std::vector {samples::sample_bucket_index_entry(bucket, name)}};
    static_assert(std::ranges::input_range<decltype(source)>);
    static_assert(!std::move_constructible<decltype(source)>);
    const auto *name_bytes = source.rows.front().object.name.data();
    const auto page = op::list_objects(plan, std::move(source));
    REQUIRE(1 == std::size(page.objects));
    CHECK(name == page.objects.front().object.name);
    CHECK(name_bytes == page.objects.front().object.name.data());
  }

  SECTION("an immovable range supplies scan rows") {
    immovable_rows source {std::vector {op::object_listing_scan_entry_for(
      plan, op::object_version_record_for(samples::sample_bucket_index_entry(bucket, name)))}};
    const auto *name_bytes = source.rows.front().entry.object.name.data();
    const auto page = op::list_objects_from_scan(plan, std::move(source));
    REQUIRE(1 == std::size(page.objects));
    CHECK(name == page.objects.front().object.name);
    CHECK(name_bytes == page.objects.front().object.name.data());
  }

  SECTION("a move-only view may be borrowed as an lvalue") {
    auto source = std::vector {op::object_listing_scan_entry_for(
      plan, op::object_version_record_for(samples::sample_bucket_index_entry(bucket, name)))} |
      std::views::transform([observations = std::make_unique<unsigned>(0)](auto& row) -> auto& {
        ++*observations;
        return row;
      });
    static_assert(!std::copy_constructible<decltype(source)>);
    const auto *name_bytes = (*std::begin(source)).entry.object.name.data();
    const auto borrowed = op::list_objects_from_scan(plan, source);
    REQUIRE(1 == std::size(borrowed.objects));
    CHECK(name == (*std::begin(source)).entry.object.name);
    CHECK(name_bytes != borrowed.objects.front().object.name.data());
    const auto transferred = op::list_objects_from_scan(plan, std::move(source));
    REQUIRE(1 == std::size(transferred.objects));
    CHECK(name == transferred.objects.front().object.name);
    CHECK(name_bytes == transferred.objects.front().object.name.data());
  }
}

TEST_CASE("Borrowed listing ranges need no rvalue projection",
          "[salad][listing][contract]")
{
  using row_type = op::object_listing_scan_entry<data::object_version_record>;
  struct borrowed_projection final
  {
    const data::object_version_record& operator()(const row_type& row) const
    {
      return row.entry;
    }

    const data::object_version_record& operator()(row_type&&) const = delete;
  };
  const auto bucket = samples::sample_bucket();
  const auto plan = op::plan_object_listing(
    data::object_list_query {.bucket = bucket, .ns = "metadata"});
  std::array rows {op::object_listing_scan_entry_for(
    plan, op::object_version_record_for(samples::sample_bucket_index_entry(bucket, "plain")))};
  const op::detail::object_listing_accessor accessor {borrowed_projection {}};
  static_assert(op::detail::object_listing_emitter<decltype(accessor), row_type&>);
  static_assert(!op::detail::object_listing_emitter<decltype(accessor), row_type&&>);
  const auto direct = op::list_objects(plan, rows, accessor);
  const auto filtered = op::list_objects_from_scan(plan, rows, accessor);

  REQUIRE(1 == std::size(direct.objects));
  REQUIRE(1 == std::size(filtered.objects));
  CHECK(direct.objects == filtered.objects);
  CHECK("plain" == rows.front().entry.object.name);
}

namespace {

struct adl_listing_rows final
{
  std::vector<data::bucket_index_entry> rows;
  unsigned observations = 0;
  unsigned advances = 0;

  // Standard range access uses ADL despite these unrelated member names.
  enum { begin, end };

  struct iterator final
  {
    using value_type = data::bucket_index_entry;
    using difference_type = std::ptrdiff_t;
    using iterator_concept = std::input_iterator_tag;

    adl_listing_rows *source = nullptr;

    std::size_t position = 0;

    value_type& operator*() const
    {
      ++source->observations;
      return source->rows[position];
    }

    iterator& operator++()
    {
      ++source->advances;
      ++position;
      return *this;
    }

    void operator++(int) { ++*this; }

    bool operator==(std::default_sentinel_t) const
    {
      return position == std::size(source->rows);
    }

  };

  friend iterator begin(adl_listing_rows& source) { return {&source}; }
  friend std::default_sentinel_t end(adl_listing_rows&) { return {}; }

};

} // anonymous namespace

TEST_CASE("Listing honors standard range access and stops before advancing a rejected row",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  data::object_list_query query {.bucket = bucket, .ns = "metadata", .limit = 1};
  adl_listing_rows source;
  static_assert(std::ranges::input_range<adl_listing_rows>);
  static_assert(!std::ranges::range<const adl_listing_rows>);

  SECTION("a candidate beyond the page limit remains unconsumed") {
    source.rows = {samples::sample_bucket_index_entry(bucket, "alpha"),
                   samples::sample_bucket_index_entry(bucket, "beta")};
    const auto page = op::list_objects(op::plan_object_listing(query), source);
    REQUIRE(1 == std::size(page.objects));
    CHECK("alpha" == page.objects.front().object.name);
    CHECK(page.truncated);
    CHECK(2 == source.observations);
    CHECK(1 == source.advances);
  }

  SECTION("repeated common prefixes consume no additional page slot") {
    query.delimiter = "/";
    source.rows = {samples::sample_bucket_index_entry(bucket, "group/a"),
                   samples::sample_bucket_index_entry(bucket, "group/b"),
                   samples::sample_bucket_index_entry(bucket, "plain")};
    const auto page = op::list_objects(op::plan_object_listing(query), source);
    CHECK(std::empty(page.objects));
    REQUIRE(1 == std::size(page.common_prefixes));
    CHECK("group/" == page.common_prefixes.front().prefix);
    CHECK(page.truncated);
    CHECK(3 == source.observations);
    CHECK(2 == source.advances);
  }

  SECTION("a zero limit never observes the source") {
    query.limit = 0;
    source.rows = {samples::sample_bucket_index_entry(bucket, "alpha")};
    const auto page = op::list_objects(op::plan_object_listing(query), source);
    CHECK(std::empty(page.objects));
    CHECK_FALSE(page.truncated);
    CHECK(0 == source.observations);
    CHECK(0 == source.advances);
  }
}

TEST_CASE("Listing consumes separate windows without replaying policy or moving its sinks",
          "[salad][listing][contract]")
{
  const auto bucket = samples::sample_bucket();
  const auto name = "b-" + std::string(128, 'n');
  const auto plan = op::plan_object_listing(data::object_list_query {
    .bucket = bucket, .delimiter = "/", .ns = "metadata", .limit = 2});
  auto rows = std::vector {
    samples::sample_bucket_index_entry(bucket, "a/one"),
    samples::sample_bucket_index_entry(bucket, "a/two"),
    samples::sample_bucket_index_entry(bucket, name),
    samples::sample_bucket_index_entry(bucket, "c/three")};
  const auto *owned_name = rows[2].object.name.data();
  std::vector<data::bucket_index_entry> objects;
  std::vector<std::string> prefixes;
  auto object_sink = [calls = std::make_unique<unsigned>(0), &objects](auto row) mutable {
    ++*calls;
    objects.push_back(std::move(row));
  };
  auto prefix_sink = [&prefixes](data::common_prefix prefix) {
    prefixes.push_back(std::move(prefix.prefix));
  };
  const op::detail::object_listing_accessor accessor;
  op::object_listing_consumer consumer {plan, accessor, object_sink, prefix_sink};
  using consumer_type = decltype(consumer);

  static_assert(!std::constructible_from<consumer_type, op::object_listing_plan,
    decltype(accessor)&, decltype(object_sink)&, decltype(prefix_sink)&>);
  static_assert(!std::constructible_from<consumer_type, decltype(plan)&,
    decltype(accessor), decltype(object_sink)&, decltype(prefix_sink)&>);
  static_assert(!std::constructible_from<consumer_type, decltype(plan)&,
    decltype(accessor)&, decltype(object_sink)&, decltype(prefix_sink)>);

  const auto first = datum::visit_range(std::span {rows}.first(1), std::ref(consumer));
  CHECK(1 == first.accepted);
  CHECK_FALSE(first.stopped());
  const auto second = datum::visit_range(std::span {rows}.subspan(1, 2) | std::views::as_rvalue,
    std::ref(consumer));
  CHECK(1 == second.accepted);
  CHECK_FALSE(second.stopped());
  REQUIRE(1 == objects.size());
  CHECK(owned_name == objects.front().object.name.data());
  CHECK(std::vector<std::string> {"a/"} == prefixes);

  SECTION("a later distinct result proves truncation") {
    const auto last = datum::visit_range(std::span {rows}.last(1), std::ref(consumer));
    CHECK(datum::acceptance::reject_and_stop == last.stop);
    CHECK(0 == last.accepted);
    CHECK(datum::acceptance::reject_and_stop == consumer(rows.front()));
    const auto summary = std::move(consumer).finish();
    CHECK(summary.truncated);
    CHECK(name == summary.next_marker.name);
    CHECK(2 == summary.emitted);
    CHECK(1 == objects.size());
    CHECK(1 == prefixes.size());
  }

  SECTION("ending exactly at the limit remains complete") {
    const auto summary = std::move(consumer).finish();
    CHECK_FALSE(summary.truncated);
    CHECK(summary.next_marker.name.empty());
    CHECK(2 == summary.emitted);
  }
}
