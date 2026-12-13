// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <datum/interval/query.h>
#include <datum/key.h>
#include <datum/record.h>

#include "common/container_concepts.h"

#include <catch2/catch_test_macros.hpp>

#include "codec/zpp.h"
#include "render/format.h"

#include "test_rgw_salad_samples.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <format>
#include <ranges>
#include <string>
#include <type_traits>
#include <vector>

namespace datum = ceph::salad::datum;

namespace {

using consumer_interval = datum::interval::query<datum::key::byte_string_domain>;
using consumer_batch = datum::interval::static_interval_set<datum::key::byte_string_domain, 2>;
static_assert(ceph::concepts::can_append<consumer_batch, consumer_interval>);
static_assert(!ceph::concepts::reservable_container<consumer_batch>);

} // anonymous namespace

namespace rgw::salad::test {

struct observed_secret final {
  int& observations;

  std::array<std::byte, 3> bytes;

public:
  auto begin() const
  {
    ++observations;
    return std::cbegin(bytes);
  }

  auto end() const
  {
    return std::cend(bytes);
  }

  auto size() const noexcept
  {
    return std::size(bytes);
  }
};

struct reflected_record final {
  int id;
  const std::string& borrowed;

  observed_secret secret;
};

struct unregistered_record final {
  int value;
};

struct observing_binary_archive final {
  std::array<std::int64_t, 2> values {};
  std::size_t observations = 0;
  bool fail = false;

  static constexpr auto kind()
  {
    return zpp::bits::kind::out;
  }

  template <typename T>
  constexpr zpp::bits::errc operator()(const T& value)
  {
    values[observations++] = static_cast<std::int64_t>(value);
    return fail ? zpp::bits::errc {std::errc::invalid_argument}
                : zpp::bits::errc {};
  }
};

enum struct reflected_state {
  initial = -7,
  active = 3,
  active_alias = active,
  finished = 1024
};

} // namespace rgw::salad::test

namespace ceph::salad::datum::render {

namespace samples = rgw::salad::test;

template <>
struct display_schema<samples::reflected_record> final
 : reflected_display_schema<^^samples::reflected_record, 3,
     ^^samples::reflected_record::secret>
{};

template <>
struct enum_schema<samples::reflected_state> final
 : reflected_enum_schema<samples::reflected_state>
{};

} // namespace ceph::salad::datum::render

namespace salad = rgw::salad::data;
namespace render = datum::render;
namespace samples = rgw::salad::test;

template <typename T>
T binary_round_trip(const T& value)
{
  const auto bytes = datum::to_bytes(value);
  CHECK(!bytes.empty());

  return datum::from_bytes<T>(bytes);
}

template <typename T>
void check_binary_round_trip(const T& value)
{
  const auto decoded = binary_round_trip(value);

  CHECK(datum::to_bytes(value) == datum::to_bytes(decoded));
}

template <render::displayable T>
void check_format_apis(const T& value)
{
  CHECK(std::format("{}", value) == fmt::format("{}", value));
}

consteval bool display_is_constexpr()
{
  constexpr salad::version_clock extent {
    .pool = 12,
    .epoch = 34
  };
  std::array<char, 64> output;
  const auto last = render::format_to(std::begin(output), extent);

  return "version_clock{pool=12, epoch=34}" == std::string_view {
    std::data(output), static_cast<std::size_t>(last - std::begin(output))};
}

template <typename T>
concept aggregate_data = std::is_aggregate_v<T> &&
                         std::is_default_constructible_v<T>;

static_assert(aggregate_data<salad::version_clock>);
static_assert(aggregate_data<salad::bucket_identity>);
static_assert(aggregate_data<salad::owner_identity>);
static_assert(aggregate_data<salad::object_name>);
static_assert(aggregate_data<salad::object_identity>);
static_assert(aggregate_data<salad::version_token>);
static_assert(aggregate_data<salad::storage_write_tags>);
static_assert(aggregate_data<salad::object_storage_hints>);
static_assert(aggregate_data<salad::bucket_index_layout>);
static_assert(aggregate_data<salad::object_listing_fields>);
static_assert(aggregate_data<salad::object_version_record>);
static_assert(aggregate_data<salad::object_storage_state>);
static_assert(aggregate_data<salad::object_attr>);
static_assert(aggregate_data<salad::object_metadata_record>);
static_assert(aggregate_data<salad::object_current_pointer>);
static_assert(aggregate_data<salad::bucket_index_entry>);
static_assert(aggregate_data<salad::object_list_query>);
static_assert(aggregate_data<salad::object_list_cursor>);
static_assert(aggregate_data<salad::object_list_request>);
static_assert(aggregate_data<salad::common_prefix>);
static_assert(aggregate_data<salad::object_list_page>);

static_assert(datum::binary_record<salad::bucket_identity>);
static_assert(datum::binary_record<salad::metadata_source_scope>);
static_assert(datum::binary_record<salad::owner_identity>);
static_assert(datum::binary_record<salad::object_name>);
static_assert(datum::binary_record<salad::object_identity>);
static_assert(datum::binary_record<salad::version_clock>);
static_assert(datum::binary_record<salad::version_token>);
static_assert(datum::binary_record<salad::storage_write_tags>);
static_assert(datum::binary_record<salad::object_storage_hints>);
static_assert(datum::binary_record<salad::bucket_index_layout>);
static_assert(datum::binary_record<salad::object_listing_fields>);
static_assert(datum::binary_record<salad::object_version_record>);
static_assert(datum::binary_record<salad::object_storage_state>);
static_assert(datum::binary_record<salad::object_attr>);
static_assert(datum::binary_record<salad::object_metadata_record>);
static_assert(datum::binary_record<salad::object_current_pointer>);
static_assert(datum::binary_record<salad::bucket_index_entry>);
static_assert(datum::binary_record<salad::object_list_query>);
static_assert(datum::binary_record<salad::object_list_cursor>);
static_assert(datum::binary_record<salad::object_list_request>);
static_assert(datum::binary_record<salad::common_prefix>);
static_assert(datum::binary_record<salad::object_list_page>);
static_assert(2 == datum::binary_member_count<salad::metadata_source_scope>);
static_assert(12 == datum::binary_member_count<salad::object_listing_fields>);

static_assert([] {
  const salad::version_clock value {.pool = 7, .epoch = 41};
  const auto bytes = datum::to_bytes(value);
  return datum::from_bytes<salad::version_clock>(bytes) == value;
}());

static_assert([] {
  salad::object_listing_fields value {};
  value.mtime = salad::object_time {std::chrono::nanoseconds {-123}};
  for (const auto expiry : std::array {
         std::optional<salad::object_time> {}, std::optional {value.mtime}}) {
    value.restore_expiry = expiry;
    const auto bytes = datum::to_bytes(value);
    if (datum::from_bytes<salad::object_listing_fields>(bytes) != value) {
      return false;
    }
  }
  return true;
}());

static_assert(datum::valid_binary_fields<salad::bucket_identity>(
  datum::binary_fields<&salad::bucket_identity::instance,
    &salad::bucket_identity::tenant, &salad::bucket_identity::name> {}));
static_assert(!datum::valid_binary_fields<salad::bucket_identity>(
  datum::binary_fields<&salad::bucket_identity::tenant,
    &salad::bucket_identity::name> {}));
static_assert(!datum::valid_binary_fields<salad::bucket_identity>(
  datum::binary_fields<&salad::bucket_identity::tenant,
    &salad::bucket_identity::name, &salad::bucket_identity::name> {}));
static_assert(!datum::valid_binary_fields<salad::bucket_identity>(
  datum::binary_fields<&salad::bucket_identity::tenant,
    &salad::bucket_identity::name, &salad::owner_identity::id> {}));

static_assert([] {
  samples::observing_binary_archive archive;
  salad::version_clock clock {.pool = -7, .epoch = 42};
  const auto result = datum::serialize_schema(archive, clock,
    datum::binary_fields<&salad::version_clock::epoch,
      &salad::version_clock::pool> {});
  return !zpp::bits::failure(result) && 2 == archive.observations &&
         std::array<std::int64_t, 2> {42, -7} == archive.values;
}());
static_assert([] {
  samples::observing_binary_archive archive {.fail = true};
  salad::version_clock clock {.pool = -7, .epoch = 42};
  const auto result = datum::serialize_schema(archive, clock,
    datum::binary_schema<salad::version_clock>::fields {});
  return zpp::bits::failure(result) && 1 == archive.observations &&
         std::array<std::int64_t, 2> {-7, 0} == archive.values;
}());

static_assert(render::displayable<salad::version_clock>);
static_assert(render::displayable<salad::bucket_identity>);
static_assert(render::displayable<salad::owner_identity>);
static_assert(render::displayable<salad::metadata_source_scope>);
static_assert(render::displayable<salad::object_name>);
static_assert(render::displayable<salad::object_identity>);
static_assert(render::displayable<salad::version_token>);
static_assert(render::displayable<salad::storage_write_tags>);
static_assert(render::displayable<salad::object_storage_hints>);
static_assert(render::displayable<salad::bucket_index_layout>);
static_assert(render::displayable<salad::object_listing_fields>);
static_assert(render::displayable<salad::object_version_record>);
static_assert(render::displayable<salad::object_storage_state>);
static_assert(render::displayable<salad::object_attr>);
static_assert(render::displayable<salad::object_metadata_record>);
static_assert(render::displayable<salad::object_current_pointer>);
static_assert(render::displayable<salad::bucket_index_entry>);
static_assert(render::displayable<salad::object_list_query>);
static_assert(render::displayable<salad::object_list_cursor>);
static_assert(render::displayable<salad::object_list_request>);
static_assert(render::displayable<salad::common_prefix>);
static_assert(render::displayable<salad::object_list_page>);
static_assert(render::displayable<salad::bucket_index_kind>);
static_assert(render::displayable<salad::listing_order>);
static_assert(render::displayable<salad::version_visibility>);
static_assert(render::displayable<salad::object_kind>);
static_assert(render::displayable<salad::object_category>);
static_assert(render::displayable<salad::restore_status>);

static_assert(datum::serializable<salad::owner_identity>);
static_assert(datum::serializable<salad::metadata_source_scope>);
static_assert(datum::serializable<salad::object_version_record>);
static_assert(datum::serializable<salad::object_metadata_record>);

static_assert(std::formattable<salad::object_version_record, char>);
static_assert(fmt::is_formattable<salad::object_version_record>::value);
static_assert(display_is_constexpr());
static_assert(!render::displayable<samples::unregistered_record>);
static_assert("active" == render::enum_schema<samples::reflected_state>::name(
  samples::reflected_state::active_alias));
static_assert(std::empty(render::enum_schema<samples::reflected_state>::name(
  static_cast<samples::reflected_state>(-9))));

TEST_CASE("SALad reflected diagnostics borrow views without observing secrets",
          "[rgw][salad]")
{
  std::string borrowed {"first"};
  int observations = 0;
  const samples::reflected_record record {
    .id = 42,
    .borrowed = borrowed,
    .secret = {.observations = observations, .bytes = {}}
  };

  CHECK("reflected_record{id=42, borrowed=\"first\", secret=<redacted:3 bytes>}" ==
    std::format("{}", record));
  borrowed = "second";
  CHECK("reflected_record{id=42, borrowed=\"second\", secret=<redacted:3 bytes>}" ==
    fmt::format("{}", record));
  CHECK(0 == observations);

  const salad::object_listing_fields listing {.user_data = "private metadata"};
  const auto displayed = std::format("{}", listing);
  CHECK(std::string::npos == displayed.find("private metadata"));
  CHECK(std::string::npos != displayed.find("user_data=<redacted:16 bytes>"));
}

TEST_CASE("SALad reflected enums preserve sparse values and unknown diagnostics",
          "[rgw][salad]")
{
  CHECK("initial" == std::format("{}", samples::reflected_state::initial));
  CHECK("active" == std::format("{}", samples::reflected_state::active_alias));
  CHECK("finished" == fmt::format("{}", samples::reflected_state::finished));
  CHECK("unknown(-9)" == std::format(
    "{}", static_cast<samples::reflected_state>(-9)));
}

TEST_CASE("SALad data records are plain composable values", "[rgw][salad]")
{
  const salad::bucket_identity bucket {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };

  const salad::object_name name {
    .bucket = bucket,
    .name = "2026/image.jpg",
    .ns = "metadata"
  };

  const salad::object_identity object {
    .bucket = name.bucket,
    .name = name.name,
    .ns = name.ns,
    .instance = "version-1"
  };

  const salad::object_version_record version {
    .object = object,
    .visibility = salad::version_visibility::current,
    .exists = true,
    .listing = {
      .category = salad::object_category::main,
      .size = 1024,
      .accounted_size = 1024,
      .owner = {
        .id = "owner-a",
        .display_name = "Owner A"
      },
      .etag = "etag-a",
      .content_type = "image/jpeg"
    }
  };

  CHECK("tenant-a" == version.object.bucket.tenant);
  CHECK("photos" == version.object.bucket.name);
  CHECK("2026/image.jpg" == version.object.name);
  CHECK("metadata" == version.object.ns);
  CHECK(salad::version_visibility::current == version.visibility);
  CHECK(salad::object_category::main == version.listing.category);
  CHECK(1024 == version.listing.size);
  CHECK("owner-a" == version.listing.owner.id);
}

TEST_CASE("SALad canonical data is directly formattable", "[rgw][salad]")
{
  const auto owner = samples::sample_owner();
  const auto expected =
    "owner_identity{id=\"owner-a\", display_name=\"Owner A\"}";

  CHECK(expected == std::format("{}", owner));
  CHECK(expected == fmt::format("{}", owner));

  const auto metadata = samples::sample_object_metadata_record();
  const auto standard = std::format("{}", metadata.version);
  const auto ceph = fmt::format("{}", metadata.version);

  CHECK(standard == ceph);
  CHECK(std::string::npos != standard.find("object_version_record{"));
  CHECK(std::string::npos != standard.find("visibility=current"));
  CHECK(std::string::npos != standard.find("kind=normal"));
  CHECK(std::string::npos != standard.find("category=main"));
  CHECK(std::string::npos != standard.find("exists=true"));
}

TEST_CASE("SALad canonical display writes directly to fixed storage",
          "[rgw][salad]")
{
  constexpr salad::version_clock extent {
    .pool = 12,
    .epoch = 34
  };
  std::array<char, 64> output;
  const auto last = render::format_to(std::begin(output), extent);
  const auto displayed = std::string_view {
    std::data(output), static_cast<std::size_t>(last - std::begin(output))};

  CHECK("version_clock{pool=12, epoch=34}" == displayed);
}

TEST_CASE("SALad canonical display schemas cover every public data value",
          "[rgw][salad]")
{
  check_format_apis(salad::version_clock {});
  check_format_apis(samples::sample_owner());
  check_format_apis(samples::sample_bucket());
  check_format_apis(salad::metadata_source_scope {});
  check_format_apis(samples::sample_object_name());
  check_format_apis(samples::sample_object());
  check_format_apis(salad::version_token {});
  check_format_apis(salad::storage_write_tags {});
  check_format_apis(salad::object_storage_hints {});
  check_format_apis(salad::bucket_index_layout {});
  check_format_apis(salad::object_listing_fields {});
  check_format_apis(samples::sample_object_metadata_record().version);
  check_format_apis(samples::sample_storage_state());
  check_format_apis(salad::object_attr {});
  check_format_apis(samples::sample_object_metadata_record());
  check_format_apis(salad::object_current_pointer {});
  check_format_apis(salad::bucket_index_entry {});
  check_format_apis(salad::object_list_cursor {});
  check_format_apis(salad::object_list_request {});
  check_format_apis(salad::object_list_query {});
  check_format_apis(salad::common_prefix {});
  check_format_apis(salad::object_list_page {});

  check_format_apis(salad::bucket_index_kind::normal);
  check_format_apis(salad::listing_order::ordered);
  check_format_apis(salad::version_visibility::current);
  check_format_apis(salad::object_kind::normal);
  check_format_apis(salad::object_category::main);
  check_format_apis(salad::restore_status::ongoing);
}

TEST_CASE("SALad display safely bounds text, binary data and ranges",
          "[rgw][salad]")
{
  auto attribute = salad::object_attr {
    .name = {},
    .value = std::vector<std::byte>(40, std::byte {0xAB})
  };
  attribute.name.assign("x\n\0tail", 7);
  const auto displayed = fmt::format("{}", attribute);

  CHECK(std::string::npos == displayed.find('\n'));
  CHECK(std::string::npos != displayed.find("name=\"x\\n\\x00tail\""));
  CHECK(std::string::npos == displayed.find("ABABAB"));
  CHECK(std::string::npos != displayed.find("value=<redacted:40 bytes>"));

  const auto bounded_text = fmt::format(
    "{}", salad::common_prefix {.prefix = std::string(200, 'x')});
  CHECK(std::string::npos != bounded_text.find("xxx...\""));

  const auto bounded_binary = fmt::format("{}", salad::storage_write_tags {
    .object_tag = std::vector<std::byte>(40, std::byte {0xAB})
  });
  CHECK(std::string::npos != bounded_binary.find("hex\"ABABAB"));
  CHECK(std::string::npos != bounded_binary.find("...\""));

  salad::object_list_page page;
  page.common_prefixes.resize(20, salad::common_prefix {.prefix = "p"});
  const auto range = std::format("{}", page);

  CHECK(std::string::npos != range.find(", ...]"));

  CHECK("unknown(255)" == fmt::format(
    "{}", static_cast<salad::object_kind>(0xFF)));
}

TEST_CASE("SALad bucket index entries reuse listing facts", "[rgw][salad]")
{
  const salad::object_listing_fields listing {
    .category = salad::object_category::main,
    .size = 64,
    .accounted_size = 128,
    .owner = {
      .id = "owner-a",
      .display_name = "Owner A"
    },
    .etag = "etag-a",
    .storage_class = "STANDARD"
  };

  const salad::bucket_index_entry entry {
    .object = {
      .bucket = {
        .tenant = "tenant-a",
        .name = "photos",
        .instance = "bucket-instance"
      },
      .name = "2026/image.jpg",
      .instance = "version-1"
    },
    .exists = true,
    .visibility = salad::version_visibility::current,
    .listing = listing
  };

  CHECK(entry.exists);
  CHECK(64 == entry.listing.size);
}

TEST_CASE("SALad object storage records keep boundary facts explicit",
          "[rgw][salad]")
{
  const salad::object_identity object {
    .bucket = {
      .name = "photos",
      .instance = "bucket-instance"
    },
    .name = "2026/image.jpg",
    .instance = "version-1"
  };

  const salad::object_storage_state storage {
    .object = object,
    .storage_version = {
      .pool = 4,
      .epoch = 42
    },
    .version = {
      .read_version = "read-version",
      .write_version = "write-version"
    },
    .tags = {
      .write_tag = "write-tag",
      .synthetic = true
    },
    .hints = {
      .compressed = true,
      .head_data_bytes = 256
    },
    .source_zone = 7,
    .placement_group_version = 99
  };

  CHECK("write-version" == storage.version.write_version);
  CHECK(storage.tags.synthetic);
  CHECK(storage.hints.compressed);
  CHECK(256 == storage.hints.head_data_bytes);
}

TEST_CASE("SALad listing data separates query from page result", "[rgw][salad]")
{
  const salad::object_list_query query {
    .bucket = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .prefix = "2026/",
    .delimiter = "/",
    .marker = {
      .name = "2026/01/"
    },
    .include_versions = true,
    .order = salad::listing_order::ordered,
    .limit = 1000
  };

  const salad::object_list_page page {
    .objects = {
      salad::bucket_index_entry {
        .object = {
          .bucket = query.bucket,
          .name = "2026/02/image.jpg",
          .instance = "version-1"
        },
        .exists = true,
        .visibility = salad::version_visibility::current
      }
    },
    .common_prefixes = {
      salad::common_prefix { .prefix = "2026/03/" }
    },
    .truncated = true,
    .next_marker = {
      .name = "2026/02/image.jpg",
      .instance = "version-1"
    }
  };

  CHECK("2026/" == query.prefix);
  CHECK(query.include_versions);
  REQUIRE(query.limit);
  CHECK(1000 == *query.limit);
  CHECK(1 == std::size(page.objects));
  CHECK(1 == std::size(page.common_prefixes));
  CHECK(page.truncated);
}

TEST_CASE("SALad listing request separates protocol cursors from normalized query",
          "[rgw][salad]")
{
  const salad::object_list_request request {
    .bucket = samples::sample_bucket(),
    .prefix = "2026/",
    .delimiter = "/",
    .marker = {
      .name = "2026/01/"
    },
    .continuation = {
      .name = "2026/02/",
      .instance = "version-1"
    },
    .start_after = "2026/00/",
    .ns = "metadata",
    .include_versions = true,
    .limit = 100
  };

  CHECK("2026/" == request.prefix);
  CHECK("2026/02/" == request.continuation.name);
  CHECK("version-1" == request.continuation.instance);
  CHECK("2026/00/" == request.start_after);
}

TEST_CASE("SALad data round trips through binary codec boundary", "[rgw][salad]")
{
  const auto storage = samples::sample_storage_state();
  const auto decoded = binary_round_trip(storage);

  CHECK(storage.object == decoded.object);
  CHECK(storage.storage_version.epoch == decoded.storage_version.epoch);
  CHECK(storage.version.write_version == decoded.version.write_version);
  CHECK(storage.tags.object_tag == decoded.tags.object_tag);
  CHECK(storage.tags.synthetic == decoded.tags.synthetic);
  CHECK(storage.hints.compressed == decoded.hints.compressed);
  CHECK(storage.placement_group_version == decoded.placement_group_version);

  datum::binary_buffer bytes;
  datum::to_bytes(storage, bytes);

  salad::object_storage_state output;
  datum::from_bytes(bytes, output);
  CHECK(decoded.object == output.object);
}

TEST_CASE("SALad binary codec covers nested base data shapes", "[rgw][salad]")
{
  struct aggregate_scope_wire final {
    std::string cluster_fsid;
    std::string zone_id;
  };

  const salad::metadata_source_scope scope {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
  const aggregate_scope_wire old_wire {
    .cluster_fsid = scope.cluster_fsid,
    .zone_id = scope.zone_id
  };

  check_binary_round_trip(scope);
  CHECK(datum::to_bytes(old_wire) == datum::to_bytes(scope));

  check_binary_round_trip(samples::sample_object_name());
  auto metadata = samples::sample_object_metadata_record();
  metadata.multipart_parts_count = 2;
  const auto decoded_metadata = binary_round_trip(metadata);

  CHECK(metadata.storage.object == decoded_metadata.storage.object);
  CHECK(metadata.version.listing.etag ==
        decoded_metadata.version.listing.etag);
  CHECK(metadata.multipart_parts_count ==
        decoded_metadata.multipart_parts_count);
  REQUIRE(std::size(metadata.attrs) == std::size(decoded_metadata.attrs));
  CHECK(metadata.attrs.front().name == decoded_metadata.attrs.front().name);
  CHECK(metadata.attrs.front().value == decoded_metadata.attrs.front().value);

  const salad::object_list_page page {
    .objects = {
      salad::bucket_index_entry {
        .object = metadata.version.object,
        .exists = true,
        .visibility = salad::version_visibility::current,
        .listing = metadata.version.listing
      }
    },
    .common_prefixes = {
      salad::common_prefix { .prefix = "2026/" }
    },
    .truncated = true,
    .next_marker = {
      .name = "2026/image.jpg",
      .instance = "version-1"
    }
  };

  check_binary_round_trip(page);
}

TEST_CASE("SALad explicit schemas remain usable inside aggregate wire envelopes",
          "[rgw][salad]")
{
  struct envelope final {
    using serialize [[maybe_unused]] = zpp::bits::members<1>;
    salad::object_metadata_record metadata;
  };

  auto metadata = samples::sample_object_metadata_record();
  metadata.version.listing.mtime = salad::object_time {std::chrono::nanoseconds {-12345}};
  metadata.version.listing.restore_expiry =
    salad::object_time {std::chrono::nanoseconds {98765}};
  const envelope value {std::move(metadata)};
  const auto bytes = datum::to_bytes(value);
  CHECK(bytes == datum::to_bytes(value.metadata));
  const auto decoded = datum::from_bytes<envelope>(bytes);
  CHECK(value.metadata.version.listing.mtime == decoded.metadata.version.listing.mtime);
  CHECK(value.metadata.version.listing.restore_expiry ==
        decoded.metadata.version.listing.restore_expiry);
  CHECK(bytes == datum::to_bytes(decoded));
}

TEST_CASE("SALAD binary codec reports malformed input through runtime_error", "[rgw][salad]")
{
  auto bytes = datum::to_bytes(samples::sample_owner());
  bytes.pop_back();

  CHECK_THROWS_AS(datum::from_bytes<salad::owner_identity>(bytes), std::runtime_error);
}


TEST_CASE("Datum generated views and fixed byte endpoints accept SALAD records", "[salad][datum]")
{
  struct listing_view : datum::view_of<salad::object_version_record> {
    using datum::view_of<salad::object_version_record>::view_of;
  };
  salad::object_version_record source{
    .object = {.name = "photos/image.jpg"},
    .exists = true,
    .listing = {.size = 1024, .etag = "etag-a"},
    .epoch = 42
  };
  const listing_view view{source};
  static_assert(!std::constructible_from<listing_view, salad::object_version_record&&>);
  static_assert(std::same_as<decltype(view.listing), const salad::object_listing_fields&>);
  CHECK(&view.listing == &source.listing);
  CHECK(&view.object == &source.object);
  CHECK(view.epoch == 42);
  std::array<std::uint8_t, 4096> storage;
  const auto bytes = datum::to_bytes(source, std::span{storage});
  CHECK(std::ranges::equal(bytes, datum::to_bytes(source)));
  CHECK((datum::decode_bounded<salad::object_version_record, 4096>(bytes, 4096) == source));
}
