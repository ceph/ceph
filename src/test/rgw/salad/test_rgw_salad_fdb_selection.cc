#include "salad/implementation/listing_codec.h"
#include "salad/integration/libfdb_catalog_head.h"
#include "salad/integration/libfdb_listing.h"

#include "test_rgw_salad_samples.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_predicate.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;
namespace listing = rgw::salad::integration::libfdb_listing_detail;
namespace fdb = ceph::libfdb;
namespace op = rgw::salad::operation;
namespace data = rgw::salad::data;
namespace samples = rgw::salad::test;
namespace catalog_read = rgw::salad::integration::libfdb_async_detail;
namespace projection = rgw::salad::integration::libfdb_metadata_projection_detail;
namespace integration = rgw::salad::integration;

namespace {

// Only ordered bounds are required; no owning query or expression helpers.
struct borrowed_key_bounds final
{
  using domain_type = datum::key::byte_string_domain;

  const std::string& lower_key;
  const std::string& upper_key;

  auto lower() const { return datum::interval::boundary_ref<domain_type>::open(lower_key); }
  auto upper() const { return datum::interval::boundary_ref<domain_type>::closed(upper_key); }
};

} // anonymous namespace

TEST_CASE("Datum FDB selections own binary bounds and retain native options",
          "[salad][datum][fdb-selection]")
{
  const std::string lower {"bucket\0a", 8};
  const std::string upper {"bucket\0z", 8};
  const fdb::query::query_options options {
    .result_limit = 17,
    .target_bytes = 4096,
    .reverse_order = true,
    .streaming_mode = FDB_STREAMING_MODE_EXACT
  };
  const auto selection = [&] {
    const std::string first = lower;
    const std::string last = upper;
    const borrowed_key_bounds source {first, last};
    return datum::fdb::select(source, options);
  }();

  CHECK(lower == selection.begin_key);
  CHECK(upper == selection.end_key);
  CHECK_FALSE(selection.begin_inclusive);
  CHECK(selection.end_inclusive);
  CHECK(options == selection.options);
}

TEST_CASE("SALAD retains its row-limit policy around shared FDB bound conversion",
          "[salad][datum][fdb-selection]")
{
  const auto source = datum::key::byte_query::closed_open("bucket/a", "bucket/z");
  const auto unlimited = listing::select_for(source, std::nullopt);
  CHECK(0 == unlimited.options.result_limit);
  CHECK(FDB_STREAMING_MODE_ITERATOR == unlimited.options.streaming_mode);

  const auto bounded = listing::select_for(source, 42);
  CHECK(42 == bounded.options.result_limit);
  CHECK(FDB_STREAMING_MODE_WANT_ALL == bounded.options.streaming_mode);
  CHECK(bounded.begin_inclusive);
  CHECK_FALSE(bounded.end_inclusive);

  const auto maximum = listing::select_for(source, std::numeric_limits<std::size_t>::max());
  CHECK(std::numeric_limits<int>::max() == maximum.options.result_limit);
}

TEST_CASE("Shared FDB selection rejects unbounded Datum authority",
          "[salad][datum][fdb-selection]")
{
  CHECK_THROWS_AS(datum::fdb::select(datum::key::byte_query::universal()),
                  std::invalid_argument);
  CHECK_THROWS_AS(datum::fdb::select(datum::key::after<datum::key::byte_string_domain>("bucket/a")),
                  std::invalid_argument);
  CHECK_THROWS_AS(datum::fdb::select(datum::key::before<datum::key::byte_string_domain>("bucket/z")),
                  std::invalid_argument);
}

TEST_CASE("FDB listing decoding trusts published metadata and owns response fields",
          "[salad][listing][fdb-selection]")
{
  for (const auto index : {op::object_listing_index::current,
                           op::object_listing_index::version}) {
    auto entry = samples::sample_bucket_index_entry(
      samples::sample_bucket(), std::string(128, 'p'), "");
    entry.listing.category = data::object_category::main;
    // Native listing accepts decoded metadata without reapplying the writer's
    // projection policy. Additional metadata does not invalidate a listing row.
    entry.listing.content_type = "image/jpeg";
    REQUIRE_FALSE(op::canonical_bucket_index_projection(entry));
    const auto logical = op::object_listing_storage_key_for(index, entry);
    auto bytes = fdb::to::convert(op::metadata_source_listing_state {
      op::metadata_source_listing_projected {entry}});
    auto decoded = listing::decode_listing_row(bytes);
    std::ranges::fill(bytes, 0);

    CHECK(logical == op::object_listing_storage_key_for(index, decoded));
    CHECK(std::string(128, 'p') == decoded.object.name);
    CHECK(entry.listing.etag == decoded.listing.etag);
    CHECK(entry.listing.owner == decoded.listing.owner);
  }
}

TEST_CASE("FDB listing decoding rejects non-listing representations",
          "[salad][listing][fdb-selection]")
{
  const auto entry = samples::sample_bucket_index_entry(
    samples::sample_bucket(), "photo.jpg", "");
  const auto version = op::metadata_source_version_for(entry);
  const auto fallback = fdb::to::convert(op::metadata_source_listing_state {
    op::metadata_source_listing_fallback {
      .version = version, .reason = op::metadata_projection_rejection::manifest_object}});
  CHECK_THROWS_MATCHES(listing::decode_listing_row(fallback),
    std::system_error, Catch::Matchers::Predicate<std::system_error>([](const auto& error) {
      return std::errc::resource_unavailable_try_again == error.code();
    }));
  const auto removed = fdb::to::convert(op::metadata_source_listing_state {
    op::metadata_source_listing_removed {.version = version}});
  CHECK_THROWS_AS(listing::decode_listing_row(removed), std::runtime_error);
}

TEST_CASE("FDB final listing sink preserves fields, grouping, visibility and continuation",
          "[salad][listing][fdb-selection]")
{
  std::vector<data::object_version_record> rows;
  for (unsigned index = 0; index < 8; ++index) {
    auto row = samples::sample_bucket_index_entry(samples::sample_bucket(),
      "folder-" + std::to_string(index / 3) + "/" + std::string(64, 'n') + std::to_string(index), "");
    row.listing = {
      .accounted_size = 100 + index,
      .mtime = data::object_time {std::chrono::seconds {index}},
      .owner = samples::sample_owner(),
      .etag = std::string(32, 'e'),
      .content_type = "application/octet-stream",
      .storage_class = "ARCHIVE",
      .user_data = std::string(16'384, 'u'),
      .appendable = true,
      .restore = data::restore_status::complete,
      .restore_expiry = data::object_time {std::chrono::seconds {99}}
    };
    rows.push_back(op::object_version_record_for(std::move(row)));
  }
  rows[1].visibility = data::version_visibility::hidden;
  rows[2].exists = false;
  rows[4].kind = data::object_kind::delete_marker;

  for (const bool versions : {false, true}) {
    for (const std::string delimiter : {"", "/"}) {
      for (const int limit : {0, 1, 4, 8}) {
        const auto plan = op::plan_object_listing(data::object_list_query {
          .bucket = samples::sample_bucket(), .delimiter = delimiter,
          .include_versions = versions, .limit = limit
        });
        const auto expected = op::list_objects(plan, rows);
        auto candidates = rows | std::views::transform([](const auto& row) {
          const auto bytes = fdb::to::convert(op::metadata_source_listing_state {
            op::metadata_source_listing_projected {op::object_listing_entry_for(row)}});
          return listing::decode_listing_row(bytes);
        });
        op::object_listing_page actual;
        const listing::listing_page_sink sink {actual};
        auto summary = op::list_objects_into(plan, candidates,
          listing::listing_accessor, sink, sink);
        actual.next_marker = std::move(summary.next_marker);
        actual.truncated = summary.truncated;
        CHECK(expected.truncated == actual.truncated);
        CHECK(expected.next_marker == actual.next_marker);
        REQUIRE(expected.objects.size() == actual.rows.size());
        REQUIRE(expected.common_prefixes.size() == actual.common_prefixes.size());
        for (std::size_t index = 0; index < actual.common_prefixes.size(); ++index) {
          CHECK(expected.common_prefixes[index].prefix == actual.common_prefixes[index]);
        }
        for (std::size_t index = 0; index < actual.rows.size(); ++index) {
          const auto& source = expected.objects[index];
          const auto& row = actual.rows[index];
          CHECK(source.object.name == row.name);
          CHECK(source.object.instance == row.instance);
          CHECK(source.listing.etag == row.etag);
          CHECK(source.listing.storage_class == row.storage_class);
          CHECK(source.listing.owner == row.owner);
          CHECK(source.listing.restore_expiry == row.restore_expiry);
          CHECK(source.listing.mtime == row.mtime);
          CHECK(source.listing.accounted_size == row.size);
          CHECK(source.visibility == row.visibility);
          CHECK(source.kind == row.kind);
          CHECK(source.listing.restore == row.restore);
          CHECK(source.listing.appendable == row.appendable);
        }
      }
    }
  }
}

TEST_CASE("FDB listing decoder rejects incomplete and oversized representations",
          "[salad][listing][fdb-selection]")
{
  auto row = samples::sample_bucket_index_entry(samples::sample_bucket(), "binary", "v1");
  row.listing.content_type = "unique-content-marker";
  row.listing.user_data = "unique-user-marker";
  row.listing.etag = std::string {"a\0b", 3};
  row.listing.mtime = data::object_time {std::chrono::nanoseconds {-123456789}};
  const auto valid = fdb::to::convert(op::metadata_source_listing_state {
    op::metadata_source_listing_projected {row}});
  const auto decoded = listing::decode_listing_row(valid);
  CHECK(row.listing.etag == decoded.listing.etag);
  CHECK(row.listing.mtime == decoded.listing.mtime);

  for (auto length = 0uz; length < valid.size(); ++length) {
    CHECK_THROWS(listing::decode_listing_row(std::span {valid}.first(length)));
  }

  auto bytes = valid;
  bytes.push_back(0);
  CHECK_THROWS_AS(listing::decode_listing_row(bytes), std::invalid_argument);
  bytes = valid;
  bytes.front() = 255;
  CHECK_THROWS(listing::decode_listing_row(bytes));

  for (const std::string marker : {"unique-content-marker", "unique-user-marker"}) {
    bytes = valid;
    const auto found = std::ranges::search(bytes, marker);
    REQUIRE_FALSE(found.empty());
    const auto offset = found.begin() - bytes.begin();
    REQUIRE(4 <= offset);
    std::fill_n(bytes.begin() + offset - 4, 4, std::uint8_t {255});
    CHECK_THROWS(listing::decode_listing_row(bytes));
  }

  bytes.resize(1 + fdb::limits::maximum_value_bytes);
  CHECK_THROWS_AS(listing::decode_listing_row(bytes), std::length_error);
  static_assert(datum::owning_value<listing::listing_row>);
}

TEST_CASE("FDB listing decoder rejects noncanonical boolean bytes",
          "[salad][listing][fdb-selection]")
{
  for (auto field = 0; field < 4; ++field) {
    auto row = data::bucket_index_entry {};
    row.object = {.bucket = samples::sample_bucket(), .name = "booleans"};
    const auto encode = [&row] {
      return fdb::to::convert(op::metadata_source_listing_state {
        op::metadata_source_listing_projected {row}});
    };
    const auto before = encode();

    if (0 == field) {
      row.exists = true;
    }
    if (1 == field) {
      row.common_prefix = true;
    }
    if (2 == field) {
      row.listing.appendable = true;
    }
    if (3 == field) {
      row.listing.restore_expiry = data::object_time {std::chrono::nanoseconds {123}};
    }

    auto after = encode();
    CHECK_NOTHROW(listing::decode_listing_row(before));
    CHECK_NOTHROW(listing::decode_listing_row(after));
    const auto first = std::ranges::mismatch(before, after);
    REQUIRE(before.end() != first.in1);
    REQUIRE(after.end() != first.in2);
    REQUIRE(0 == *first.in1);
    REQUIRE(1 == *first.in2);
    after[first.in1 - before.begin()] = 2;
    CHECK_THROWS_AS(listing::decode_listing_row(after), std::invalid_argument);
  }
}

TEST_CASE("FDB catalog reads require eligibility without reauditing publication",
          "[salad][fdb-selection][catalog-authority]")
{
  const op::metadata_capture_name capture {
    .scope = {.cluster_fsid = "cluster", .zone_id = "zone"},
    .bucket = samples::sample_bucket(),
    .name = "published-capture"
  };
  const op::metadata_convergence_request request {
    .capture = capture, .role = op::metadata_activation_role::advisory
  };
  projection::projection_rows rows {
    .state = integration::libfdb_metadata_projection_state {
      .request = request,
      .phase = integration::libfdb_metadata_projection_phase::activation_pending,
      .record = 99,
      .completed_units = 3,
      .total_units = 1
    },
    .proof = integration::libfdb_metadata_projection_proof_header {.request = request}
  };
  CHECK_THROWS(projection::validate_projection_rows(rows, request));
  CHECK_NOTHROW(catalog_read::require_readable_projection(rows, capture));

  SECTION("both bound records are required") {
    auto incomplete = rows;
    incomplete.state.reset();
    CHECK_THROWS_AS(catalog_read::require_readable_projection(incomplete, capture),
                    std::runtime_error);
    incomplete = rows;
    incomplete.proof.reset();
    CHECK_THROWS_AS(catalog_read::require_readable_projection(incomplete, capture),
                    std::runtime_error);
  }

  SECTION("decoder schemas remain required") {
    ++rows.state->schema_version;
    CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture),
                    projection::incompatible_schema);
    --rows.state->schema_version;

    using proof_type = integration::libfdb_metadata_projection_proof_header;
    for (const auto field : {&proof_type::schema_version, &proof_type::source_schema,
                             &proof_type::projection_schema, &proof_type::frontier_schema}) {
      ++((*rows.proof).*field);
      CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture),
                      projection::incompatible_schema);
      --((*rows.proof).*field);
    }
  }

  SECTION("capture and capability must match") {
    auto other = capture;
    other.bucket.instance += "-other";
    CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, other), std::runtime_error);
    rows.proof->request.capture.name += "-other";
    CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture), std::runtime_error);
    rows.proof->request = request;
    rows.state->request.role = op::metadata_activation_role::shadow;
    rows.proof->request = rows.state->request;
    CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture), std::runtime_error);
  }

  SECTION("nonreadable phases and fallback remain unavailable") {
    using phase = integration::libfdb_metadata_projection_phase;
    for (const auto unavailable : {phase::materializing, phase::verifying, phase::comparing,
                                   phase::active, phase::quarantined}) {
      rows.state->phase = unavailable;
      CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture), std::runtime_error);
    }
    rows.state->phase = phase::activation_pending;
    rows.state->fallback_exact_rows = 1;
    CHECK_THROWS_AS(catalog_read::require_readable_projection(rows, capture), std::runtime_error);
  }
}

TEST_CASE("FDB HEAD trusts published fields without producer canonicalization",
          "[salad][fdb-selection][head]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.ns.clear();
  metadata.storage.object.ns.clear();
  metadata.storage.hints.compressed = false;
  metadata.attrs.clear();
  auto projected = op::project_object_metadata(std::move(metadata));
  REQUIRE(projected);
  projected->version.listing.content_type = "image/jpeg";
  projected->storage.object.name += "-producer-audit";
  projected->attrs = {
    {.name = "user.rgw.x-amz-meta-z", .value = {std::byte {1}}},
    {.name = "user.rgw.x-amz-meta-a", .value = {std::byte {2}}}
  };
  REQUIRE_FALSE(op::canonical_object_metadata_projection(*projected));
  ceph::salad::rgw::object_head decoded;
  ceph::libfdb::from::convert(ceph::libfdb::to::convert(
    op::metadata_source_head_state{
      op::metadata_source_head_projected{.metadata = std::move(*projected)}}), decoded);
  const auto result = integration::libfdb_catalog_head_detail::result_for(
    std::move(decoded));

  REQUIRE(result.found());
  CHECK("image/jpeg" == result.metadata->version.listing.content_type);
  REQUIRE(2 == std::size(result.metadata->attrs));
  CHECK(1 == result.metadata->attrs.at("user.rgw.x-amz-meta-z")[0]);
  CHECK(2 == result.metadata->attrs.at("user.rgw.x-amz-meta-a")[0]);
}

TEST_CASE("FDB HEAD classifies published existence and delete markers",
          "[salad][fdb-selection][head]")
{
  for (const auto kind : {rgw::salad::data::object_kind::normal,
                          rgw::salad::data::object_kind::delete_marker}) {
    for (const auto exists : {false, true}) {
      const auto result = integration::libfdb_catalog_head_detail::result_for(
        ceph::salad::domain::rgw::object_head {ceph::salad::domain::rgw::object_metadata {
          .version = {.kind = kind, .exists = exists}}});
      if (rgw::salad::data::object_kind::delete_marker == kind) {
        CHECK(op::object_metadata_status::delete_marker == result.status);
      }
      if (rgw::salad::data::object_kind::normal == kind) {
        CHECK(exists == result.found());
      }
      CHECK(result.found() == result.metadata.has_value());
    }
  }
}

TEST_CASE("FDB metadata-only HEAD defers physical data-pool resolution",
          "[salad][fdb-selection][head]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.ns.clear();
  metadata.storage.object.ns.clear();
  metadata.storage.hints.compressed = false;
  auto projected = op::project_object_metadata(std::move(metadata));
  REQUIRE(projected);
  const auto object = rgw::salad::key::name_of(projected->version.object);
  ceph::salad::rgw::object_head decoded;
  fdb::from::convert(fdb::to::convert(op::metadata_source_head_state {
    op::metadata_source_head_projected {.metadata = *projected}}), decoded);
  const op::metadata_capture_name capture {
    .scope = {.cluster_fsid = "cluster", .zone_id = "zone"},
    .bucket = object.bucket,
    .name = "published-capture"
  };
  const op::metadata_convergence_request request {
    .capture = capture, .role = op::metadata_activation_role::advisory
  };
  integration::libfdb_metadata_projection_state state {
    .request = request,
    .phase = integration::libfdb_metadata_projection_phase::activation_pending
  };
  integration::libfdb_metadata_projection_proof_header proof {.request = request};
  const auto read = [&](const integration::data_pool_lookup lookup) {
    return integration::libfdb_catalog_head_detail::read_result_for(
      lookup, capture, state, proof, decoded);
  };

  const auto attributes = read(integration::data_pool_lookup::deferred);
  REQUIRE(attributes.result);
  CHECK(attributes.result->found());
  CHECK_FALSE(attributes.storage_pool);
  CHECK_THROWS_AS(read(integration::data_pool_lookup::required), std::runtime_error);

  proof.data_pools.push_back({
    .id = projected->storage.storage_version.pool,
    .name = "payload-pool"
  });
  const auto payload = read(integration::data_pool_lookup::required);
  REQUIRE(payload.storage_pool);
  CHECK("payload-pool" == payload.storage_pool->name);
  CHECK_FALSE(read(integration::data_pool_lookup::deferred).storage_pool);

  ++state.schema_version;
  CHECK_THROWS(read(integration::data_pool_lookup::deferred));
  CHECK_THROWS(read(integration::data_pool_lookup::required));
}

TEST_CASE("Native FDB metadata codec preserves the stored HEAD representation",
          "[salad][fdb-selection][head][codec]")
{
  for (const bool empty : {false, true}) {
    auto metadata = samples::sample_object_metadata_record();
    metadata.attrs.clear();
    if (!empty) {
      metadata.attrs = {
        {.name = "user.rgw.binary", .value = {std::byte{0}, std::byte{255}, std::byte{'a'}}},
        {.name = "user.rgw.empty", .value = {}}};
    }
    metadata.multipart_parts_count = empty ? std::nullopt : std::optional<std::uint32_t>{3};
    const op::metadata_source_head_state expected{
      op::metadata_source_head_projected{.metadata = std::move(metadata)}};
    auto bytes = fdb::to::convert(expected);
    ceph::salad::rgw::object_head decoded;
    fdb::from::convert(bytes, decoded);
    CHECK(fdb::to::convert(decoded) == bytes);
    op::metadata_source_head_state restored;
    fdb::from::convert(fdb::to::convert(decoded), restored);
    CHECK(restored == expected);

    bytes.clear();
    bytes.shrink_to_fit();
    fdb::from::convert(fdb::to::convert(decoded), restored);
    CHECK(restored == expected);
  }

  for (const auto& expected : {
      op::metadata_source_head_state{op::metadata_source_head_fallback{}},
      op::metadata_source_head_state{op::metadata_source_head_delete_marker{}}}) {
    const auto bytes = fdb::to::convert(expected);
    ceph::salad::rgw::object_head decoded;
    fdb::from::convert(bytes, decoded);
    CHECK(fdb::to::convert(decoded) == bytes);
  }
}

TEST_CASE("Native FDB attrs preserve duplicate semantics and encode native fragments",
          "[salad][fdb-selection][head][codec]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.attrs = {
    {.name = "user.rgw.acl", .value = {std::byte{'a'}}},
    {.name = "user.rgw.acl", .value = {}}};
  const auto bytes = fdb::to::convert(op::metadata_source_head_state{
    op::metadata_source_head_projected{.metadata = metadata}});
  ceph::salad::rgw::object_head decoded;
  fdb::from::convert(bytes, decoded);
  auto& native = std::get<ceph::salad::rgw::object_metadata>(decoded);
  REQUIRE(1 == native.attrs.size());
  auto& value = native.attrs.at("user.rgw.acl");
  CHECK(value.length() == 0);
  value.append(ceph::buffer::ptr{"a\0", 2});
  value.append(ceph::buffer::ptr{"b\xff", 2});
  REQUIRE(2 == value.get_num_buffers());
  metadata.attrs = {{.name = "user.rgw.acl",
    .value = {std::byte{'a'}, std::byte{0}, std::byte{'b'}, std::byte{255}}}};
  CHECK(fdb::to::convert(decoded) == fdb::to::convert(op::metadata_source_head_state{
    op::metadata_source_head_projected{.metadata = std::move(metadata)}}));
}

TEST_CASE("Native FDB codec rejects incomplete HEAD rows",
          "[salad][fdb-selection][head][codec]")
{
  const auto bytes = fdb::to::convert(op::metadata_source_head_state{
    op::metadata_source_head_projected{.metadata = samples::sample_object_metadata_record()}});
  for (const auto size : {0uz, 1uz, 4uz, bytes.size() / 2, bytes.size() - 1}) {
    ceph::salad::rgw::object_head decoded;
    CHECK_THROWS_AS(fdb::from::convert(std::span{bytes}.first(size), decoded),
                    fdb::libfdb_exception);
  }
}

TEST_CASE("Direct receipt decoding retains authority failure priority",
          "[salad][fdb-selection][catalog-authority][codec]")
{
  namespace authority = integration::libfdb_catalog_authority_detail;
  authority::catalog_receipt malformed;
  CHECK_NOTHROW(malformed("x", 1));
  const op::catalog_authority_binding<op::foundationdb_catalog_store> binding{
    .generation = {.value = 17}};
  const auto stale = Catch::Matchers::Predicate<std::system_error>([](const auto& error) {
    return error.code() == std::error_code{ESTALE, std::generic_category()};
  }, "inactive generation remains ESTALE before malformed receipt");
  CHECK_THROWS_MATCHES(authority::require_active_catalog_receipt(
    std::nullopt, malformed, binding), std::system_error, stale);
  const authority::active_catalog_generation active{.active_generation = binding.generation};
  CHECK_THROWS_AS(authority::require_active_catalog_receipt(active, malformed, binding),
                  std::runtime_error);
}

TEST_CASE("FDB continuation ranges retain exclusive bounds and bounded streaming",
          "[salad][fdb-selection][listing]")
{
  const data::object_list_query query {
    .bucket = samples::sample_bucket(),
    .prefix = "photos/",
    .marker = {.name = "photos/b"},
    .end_marker = {.name = "photos/d"},
    .limit = 10
  };
  const auto plan = op::plan_object_listing(query);
  REQUIRE(listing::can_push_row_limit(query));
  const auto selected = listing::select_for(op::scan(plan),
    op::object_listing_scan_budget_for(plan).max_emit_candidates);

  CHECK(11 == selected.options.result_limit);
  CHECK(FDB_STREAMING_MODE_WANT_ALL == selected.options.streaming_mode);
  CHECK_FALSE(selected.begin_inclusive);
  CHECK_FALSE(selected.end_inclusive);
  CHECK(datum::key::key_view(rgw::salad::key::current_index_key(
    query.bucket, query.ns, query.marker.name)) == selected.begin_key);
  CHECK(datum::key::key_view(rgw::salad::key::current_index_key(
    query.bucket, query.ns, query.end_marker.name)) == selected.end_key);

  auto residual = query;
  residual.include_versions = true;
  CHECK_FALSE(listing::can_push_row_limit(residual));
  residual = query;
  residual.marker.exact_instance = true;
  CHECK_FALSE(listing::can_push_row_limit(residual));
  residual = query;
  residual.enforce_ns = false;
  CHECK_FALSE(listing::can_push_row_limit(residual));
  residual = query;
  residual.delimiter = "/";
  residual.marker.name = "photos/album/";
  CHECK_FALSE(listing::can_push_row_limit(residual));
}

TEST_CASE("Combined FDB activation retains authority error ordering",
          "[salad][fdb-selection][catalog-authority][combined]")
{
  namespace authority = integration::libfdb_catalog_authority_detail;
  const op::catalog_authority_binding<op::foundationdb_catalog_store> binding {
    .generation = {.value = 17}};
  const authority::active_catalog_generation active {.active_generation = binding.generation};
  const op::prepared_catalog_generation receipt {
    .transition = {.value = 41}, .generation = binding.generation,
    .source_revision = {.bytes = "capture"}, .current_head = true};
  auto bytes = fdb::to::convert(integration::libfdb_value_detail::paired_record_view {active, &receipt});
  authority::catalog_activation decoded;
  CHECK_NOTHROW(fdb::from::convert(bytes, decoded));
  REQUIRE(decoded.receipt);
  CHECK(receipt == std::move(*decoded.receipt).take());
  bytes.pop_back();
  CHECK_NOTHROW(fdb::from::convert(bytes, decoded));
  REQUIRE(decoded.receipt);
  CHECK_FALSE(decoded.receipt->decoded);
  auto stale = binding;
  ++stale.generation.value;
  CHECK_THROWS_MATCHES(authority::require_active_catalog_receipt(decoded.active, decoded.receipt, stale),
    std::system_error, Catch::Matchers::Predicate<std::system_error>([](const auto& error) {
      return std::error_code {ESTALE, std::generic_category()} == error.code();
    }, "stale binding precedes malformed inline receipt"));
  CHECK_THROWS_AS(authority::require_active_catalog_receipt(decoded.active, decoded.receipt, binding),
    std::runtime_error);
}

TEST_CASE("Combined projection codecs retain fields and reject unknown envelopes",
          "[salad][fdb-selection][combined][codec]")
{
  const integration::libfdb_metadata_projection_state state {
    .phase = integration::libfdb_metadata_projection_phase::quarantined,
    .quarantine_reason = "stopped"};
  const integration::libfdb_metadata_projection_proof_header proof {.source_epoch = "epoch"};
  auto bytes = fdb::to::convert(integration::libfdb_value_detail::paired_record_view {state, &proof});
  projection::projection_rows rows;
  fdb::from::convert(bytes, rows);
  CHECK(state == rows.state);
  CHECK(proof == rows.proof);
  CHECK_FALSE(rows.external_proof);
  for (const auto size : {0uz, 1uz, bytes.size() / 2, bytes.size() - 1}) {
    CHECK_THROWS(fdb::from::convert(std::span {bytes}.first(size), rows));
  }
  const auto unsupported = fdb::to::convert(std::uint16_t {0x8002});
  CHECK_THROWS_AS(fdb::from::convert(unsupported, rows), projection::incompatible_schema);
  const auto split = fdb::to::convert(state);
  fdb::from::convert(split, rows);
  CHECK(rows.split_storage);
  CHECK(rows.external_proof);
  CHECK_FALSE(rows.proof);
}
