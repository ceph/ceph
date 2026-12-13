#include "operation/publication_read.h"

#include <catch2/catch_test_macros.hpp>

#include <map>
#include <ranges>
#include <system_error>
#include <type_traits>
#include <vector>

namespace pub = rgw::salad::publication;
namespace op = rgw::salad::operation;
namespace idx = rgw::salad::index;
namespace data = rgw::salad::data;

namespace {

std::string encoded_listing()
{
  return idx::pack(data::object_listing_fields {
    .category = data::object_category::main,
    .size = 17,
    .accounted_size = 17,
    .owner = {.id = "owner", .display_name = "Owner"},
    .etag = "etag",
    .storage_class = "STANDARD"
  });
}

op::object_listing_page list(data::object_list_query query)
{
  pub::listing page {query};
  const auto encoded = encoded_listing();
  for (const auto name : {"a", "a/0", "a/1", "a/2", "a0", "b", "b/0", "z"}) {
    page.offer(idx::listing_key(name), encoded);
  }

  return std::move(page).finish();
}

std::vector<std::string> names(const op::object_listing_page& page)
{
  return page.rows | std::views::transform(&op::object_listing_row::name) |
    std::ranges::to<std::vector>();
}

} // anonymous namespace

TEST_CASE("Direct listing reuses page policy without version ids or epochs", "[publication][listing]")
{
  static_assert(!std::is_move_constructible_v<pub::listing>);
  static_assert(!std::is_copy_constructible_v<pub::listing>);
  data::object_list_query query {.bucket = {"tenant", "bucket", "instance"}, .limit = 100};
  const auto all = list(query);
  CHECK(query.bucket == all.bucket);
  CHECK(std::vector<std::string> {"a", "a/0", "a/1", "a/2", "a0", "b", "b/0", "z"} == names(all));
  CHECK_FALSE(all.truncated);
  CHECK(all.next_marker.name.empty());
  REQUIRE(8 == all.rows.size());
  CHECK("Owner" == all.rows.front().owner.display_name);
  CHECK("etag" == all.rows.front().etag);
  CHECK(17 == all.rows.front().size);

  SECTION("Object cursors retain the last emitted row and request one lookahead") {
    query.limit = 2;
    auto page = list(query);
    CHECK(std::vector<std::string> {"a", "a/0"} == names(page));
    REQUIRE(page.truncated);
    CHECK("a/0" == page.next_marker.name);
    CHECK_FALSE(page.next_marker.epoch);
    CHECK_FALSE(page.next_marker.exact_instance);
    query.marker = page.next_marker;
    page = list(query);
    CHECK(std::vector<std::string> {"a/1", "a/2"} == names(page));
  }

  SECTION("Delimiter groups count once and seek to their exclusive prefix bound") {
    query.delimiter = "/";
    query.limit = 2;
    auto page = list(query);
    CHECK(std::vector<std::string> {"a"} == names(page));
    CHECK(std::vector<std::string> {"a/"} == page.common_prefixes);
    REQUIRE(page.truncated);
    CHECK("a/" == page.next_marker.name);
    query.marker = page.next_marker;
    page = list(query);
    CHECK(std::vector<std::string> {"a0", "b"} == names(page));
    REQUIRE(page.truncated);
    CHECK(page.common_prefixes.empty());
    query.marker = page.next_marker;
    page = list(query);
    CHECK(std::vector<std::string> {"z"} == names(page));
    CHECK(std::vector<std::string> {"b/"} == page.common_prefixes);
    CHECK_FALSE(page.truncated);
  }

  SECTION("A key equal to the prefix is included and end-marker is excluded") {
    query.prefix = "a";
    query.end_marker.name = "a0";
    const auto page = list(query);
    CHECK(std::vector<std::string> {"a", "a/0", "a/1", "a/2"} == names(page));
    CHECK_FALSE(page.truncated);
  }

  SECTION("Zero limit emits nothing and decodes no unrelated L row") {
    query.limit = 0;
    pub::listing page {query};
    CHECK(page.done());
    CHECK_NOTHROW(page.offer("La", "corruption"));
    auto result = std::move(page).finish();
    CHECK(result.rows.empty());
    CHECK_FALSE(result.truncated);
  }

  SECTION("The native page budget is bounded independently of the request caller") {
    query.limit = pub::maximum_listing_results;
    CHECK_NOTHROW(pub::listing {query});
    query.limit = 1 + pub::maximum_listing_results;
    CHECK_THROWS_AS(pub::listing {query}, std::system_error);
    query.limit = -1;
    CHECK(list(query).rows.empty());
  }

  SECTION("Current rows cannot silently accept version state") {
    query.include_versions = true;
    CHECK_THROWS_AS(pub::listing {query}, std::system_error);
    query.include_versions = false;
    query.marker.exact_instance = true;
    CHECK_THROWS_AS(pub::listing {query}, std::system_error);
  }
}

TEST_CASE("Direct listing seeks preserve byte boundaries and reject corrupt selected rows", "[publication][listing]")
{
  data::object_list_query query {.delimiter = "/", .limit = 100};
  pub::listing page {query};
  page.offer("La/0", encoded_listing());
  CHECK("La0" == page.lower_bound());
  CHECK(page.lower_inclusive());
  page.offer("La0", encoded_listing());
  const auto result = std::move(page).finish();
  CHECK(std::vector<std::string> {"a0"} == names(result));
  CHECK(std::vector<std::string> {"a/"} == result.common_prefixes);

  pub::listing corrupt {query};
  CHECK_THROWS_AS(corrupt.offer("La", "corruption"), std::system_error);
  CHECK_THROWS_AS(corrupt.offer("L", encoded_listing()), std::system_error);
  const auto encoded = encoded_listing();
  CHECK_THROWS_AS(corrupt.offer("La", encoded + "trailing"), std::system_error);
}

TEST_CASE("Selected statistics normalize native framed and FDB atomic counters", "[publication][statistics]")
{
  const std::array<std::uint64_t, 4> totals {257, 0x123456789ABCDEF0, 514, 4096};
  const auto framed = idx::pack(totals);
  CHECK(totals == pub::decode_statistics(std::optional<std::string_view> {framed}));
  CHECK(std::array<std::uint64_t, 4> {} == pub::decode_statistics(std::nullopt));
  std::array<std::string, 4> raw;
  std::array<std::optional<std::string_view>, 4> rows;
  for (auto field = 0uz; field < raw.size(); ++field) {
    for (auto byte = 0uz; byte < 8; ++byte) {
      raw[field].push_back(static_cast<char>(totals[field] >> (8 * byte)));
    }
    rows[field] = raw[field];
  }
  CHECK(totals == pub::decode_statistics(rows));
  rows[0].reset();
  CHECK(0 == pub::decode_statistics(rows)[0]);
  rows[1] = "short";
  CHECK_THROWS_AS(pub::decode_statistics(rows), std::system_error);
  CHECK_THROWS_AS(pub::decode_statistics(std::optional<std::string_view> {"corruption"}), std::system_error);
}

TEST_CASE("Selected reads validate their durable descriptor", "[publication][authority]")
{
  const pub::descriptor expected {1, 7, "salad-direct-v1/test"};
  const auto encoded = pub::pack(expected);
  CHECK_NOTHROW(pub::verify_descriptor(encoded, expected));
  CHECK_THROWS_AS(pub::verify_descriptor(std::nullopt, expected), std::system_error);
  CHECK_THROWS_AS(pub::verify_descriptor("corrupt", expected), std::system_error);
  auto changed = expected;
  ++changed.generation;
  CHECK_THROWS_AS(pub::verify_descriptor(encoded, changed), std::system_error);
}

TEST_CASE("Native list frames retain the narrow request and owning page", "[publication][wire]")
{
  const pub::listing_request request {
    .catalog = {1, 7, "salad-direct-v1/test"},
    .query = {.bucket = {"tenant", "bucket", "instance"}, .prefix = "a", .limit = 2}
  };
  const auto encoded = pub::pack(request);
  const auto decoded = pub::unpack<pub::listing_request>(encoded);
  CHECK(request.catalog == decoded.catalog);
  CHECK(request.query.bucket == decoded.query.bucket);
  CHECK("a" == decoded.query.prefix);
  CHECK(2 == decoded.query.limit);
  CHECK_THROWS_AS(pub::unpack<pub::listing_request>(encoded+"trailing"), std::system_error);
  CHECK_THROWS_AS(pub::unpack<op::object_listing_page>(encoded), std::system_error);
  const auto page = list(request.query);
  REQUIRE(page.truncated);
  const auto wire = pub::pack(page);
  const auto copy = pub::unpack<op::object_listing_page>(wire);
  CHECK(page.bucket == copy.bucket);
  CHECK(names(page) == names(copy));
  CHECK(page.next_marker == copy.next_marker);
  CHECK(page.truncated == copy.truncated);
  CHECK_THROWS_AS(pub::unpack<op::object_listing_page>(wire.substr(0,wire.size()-1)), std::system_error);
  auto invalid = copy;
  invalid.next_marker.epoch = 1;
  CHECK_THROWS_AS(pub::pack(invalid), std::system_error);
}

TEST_CASE("Native page decoding bounds allocations while allowing a complete page", "[publication][wire]")
{
  op::object_listing_page page;
  auto bomb = pub::pack(page);
  // Header, three empty bucket strings, then the row count:
  REQUIRE(24 < bomb.size());
  for (auto i = 20uz; i < 24; ++i) { bomb[i] = static_cast<char>(0xFF); }
  CHECK_THROWS_AS(pub::unpack<op::object_listing_page>(bomb), std::system_error);
  for (auto i = 0; i < 200; ++i) {
    page.rows.push_back(op::object_listing_row {
      .name = std::to_string(i) + std::string(700,'n'),
      .etag = std::string(32,'e'),
      .storage_class = "STANDARD",
      .owner = {.id = "owner", .display_name = std::string(256,'o')},
      .visibility = data::version_visibility::current
    });
  }
  const auto encoded = pub::pack(page);
  REQUIRE(100'000 < encoded.size());
  const auto copy = pub::unpack<op::object_listing_page>(encoded);
  CHECK(names(page) == names(copy));
  CHECK(200 == copy.rows.size());
  CHECK(page.rows.back().owner == copy.rows.back().owner);
}
