// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "index_mutation_test.h"
#include "render/index_mutation.h"

#include <limits>
#include <map>

namespace {

template <typename T>
concept preparable_batch = requires(T&& value) { idx::prepare(std::forward<T>(value)); };

static_assert(preparable_batch<idx::batch&>);
static_assert(preparable_batch<const idx::batch&>);
static_assert(!preparable_batch<idx::batch>);
static_assert(!preparable_batch<const idx::batch>);

} // anonymous namespace

TEST_CASE("Index transition guards revision, generation and exact deltas", "[salad][index]")
{
  const auto request = put("key", "attempt");
  const idx::mutation_state absent;
  const auto prepared = op::plan_index_mutation(17, idx::view_of(absent), idx::view_of(17, request));
  REQUIRE(prepared);
  CHECK(1 == prepared->revision);
  CHECK(1 == prepared->entries_delta);
  CHECK(10 == prepared->size_delta);
  CHECK(20 == prepared->accounted_size_delta);
  const idx::mutation_state committed {.revision = 1, .generation = 17, .token = "attempt",
    .present = true, .size = 10, .accounted_size = 20};
  CHECK(op::index_mutation_error::revision_conflict == op::plan_index_mutation(
    17, idx::view_of(committed), idx::view_of(17, request)).error());
  CHECK(op::index_mutation_error::stale_generation == op::plan_index_mutation(
    18, idx::view_of(committed), idx::view_of(17, request)).error());
  auto different = request;
  const idx::mutation_state exhausted {
    .revision = std::numeric_limits<std::uint64_t>::max(), .generation = 17};
  different.expected_revision = exhausted.revision;
  CHECK(op::index_mutation_error::revision_exhausted == op::plan_index_mutation(
    17, idx::view_of(exhausted), idx::view_of(17, different)).error());
}

TEST_CASE("A retained batch receipt prevents A B A replay from republishing A", "[salad][index]")
{
  auto original = make_batch("A", {put("key", "A")});
  original.commands[0].expected_revision.reset();
  const auto prepared = idx::prepare(original);
  REQUIRE(prepared.has_value());
  const idx::batch_observation snapshot {.generation = 17,
    .attempt = idx::receipt {.fingerprint = prepared->fingerprint},
    .cells = {{.revision = 2, .generation = 17, .token = "B",
      .present = true, .size = 20, .accounted_size = 40}}};
  const auto replay = idx::plan(snapshot, *prepared);
  REQUIRE(replay.has_value());
  CHECK(replay->result.replayed);
  CHECK(replay->commands.empty());
  CHECK(64 > idx::pack(*snapshot.attempt).size());
  original.commands[0].replacement->payload = "changed-command";
  const auto changed = idx::prepare(original);
  CHECK(-EINVAL == idx::plan(snapshot, *changed).error());
}

TEST_CASE("Index wire rejects unsupported shapes and preserves bounded replies", "[salad][index]")
{
  const auto requests = make_batch("wire", {put("a", "first"), put("b", "second")});
  const auto roundtrip = idx::unpack<idx::batch>(idx::pack(requests));
  REQUIRE(idx::prepare(roundtrip));
  CHECK("immutable/first" == roundtrip.commands[0].replacement->payload);
  CHECK(idx::minimum_reply_bytes == idx::pack(idx::reply {}).size());
  CHECK(std::string("\x08\x07\x06\x05\x04\x03\x02\x01", 8) ==
    idx::pack(std::uint64_t {0x0102030405060708}).substr(6));
  CHECK(-E2BIG == idx::prepare(requests, std::numeric_limits<std::size_t>::max()).error());
  CHECK(idx::receipt_key(255, std::string(256, '\xFF')) < idx::receipt_bound(256));
  CHECK_FALSE(idx::receipt_key(256, "first") < idx::receipt_bound(256));
  CHECK(idx::receipt_key(65'535, "last") < idx::receipt_bound(65'536));
  auto invalid = requests;
  invalid.commands[1].name = "a";
  CHECK_FALSE(idx::prepare(invalid));
  invalid = requests;
  invalid.commands[0].replacement->listing.category = data::object_category::shadow;
  CHECK_FALSE(idx::prepare(invalid));
  invalid = requests;
  invalid.commands[0].replacement->listing.restore = static_cast<data::restore_status>(255);
  CHECK_FALSE(idx::prepare(invalid));
  invalid = requests;
  invalid.commands[0].replacement->metadata.clear();
  invalid.commands[0].replacement->metadata.append(std::string(89'999, 'x'));
  CHECK(-E2BIG == idx::prepare(invalid).error());
  invalid = requests;
  invalid.commands.resize(65, requests.commands[0]);
  CHECK_FALSE(idx::prepare(invalid));
  CHECK_THROWS_AS(idx::unpack<idx::batch>(idx::pack(invalid)), std::invalid_argument);
  invalid.commands.clear();
  CHECK_FALSE(idx::prepare(invalid));
  CHECK_THROWS_AS(idx::unpack<idx::batch>(idx::pack(invalid)), std::invalid_argument);
  auto corrupt = idx::pack(requests);
  corrupt[0] = 5;
  CHECK_THROWS_AS(idx::unpack<idx::batch>(corrupt), std::invalid_argument);
}

TEST_CASE("Index wire rejects noncanonical boolean and optional tags", "[salad][index]")
{
  auto reply = idx::pack(idx::reply {});
  reply[6] = 2;
  CHECK_THROWS_AS(idx::unpack<idx::reply>(reply), std::invalid_argument);
  auto completion = idx::pack(std::pair {std::int32_t {0}, idx::reply {}});
  completion.back() = 2;
  CHECK_THROWS_AS((idx::unpack<std::pair<std::int32_t, idx::reply>>(completion)),
    std::invalid_argument);
  auto command = idx::pack(put("key", "attempt"));
  command[6] = 2;
  CHECK_THROWS_AS(idx::unpack<idx::command>(command), std::invalid_argument);
  auto listing = idx::pack(data::object_listing_fields {});
  listing.back() = 2;
  CHECK_THROWS_AS(idx::unpack<data::object_listing_fields>(listing), std::invalid_argument);
  listing = idx::pack(data::object_listing_fields {});
  listing[listing.size() - 3] = 2;
  CHECK_THROWS_AS(idx::unpack<data::object_listing_fields>(listing), std::invalid_argument);
}

TEST_CASE("Receipt projection preserves exact transport size and canonical fields", "[salad][index]")
{
  for (const auto size : std::array {0u, 1u, 31u, 32u, 33u, 16'384u}) {
    auto request = make_batch("projection", {put("a", "a"), put("b", "b"), {.name = "gone"}});
    for (auto& command : request.commands) {
      if (command.replacement) {
        command.replacement->metadata.clear();
        command.replacement->metadata.append(std::string(size, 'x'));
      }
    }
    const auto prepared = idx::prepare(request);
    REQUIRE(prepared);
    const auto [projection, wire_bytes] = idx::receipt_projection(request, prepared->metadata);
    const auto wire = idx::prepare_wire(request);
    REQUIRE(wire);
    CHECK(wire_bytes == wire->size());
    CHECK(wire_bytes == idx::pack(request).size());
    const auto decoded = idx::unpack<idx::batch>(*wire);
    CHECK(size == decoded.commands[0].replacement->metadata.size());
    CHECK_FALSE(decoded.commands[2].replacement.has_value());
  }
  CHECK(-E2BIG == idx::check_budget({}, std::numeric_limits<std::uint64_t>::max(), 0).error());
}

TEST_CASE("Mutation image separates control reads from large head metadata", "[salad][index]")
{
  auto request = make_batch("narrow", {put("key", "new", 1, 4096)});
  request.commands[0].replacement->metadata.append(std::string(16'384, 'x'));
  const auto prepared = idx::prepare(request);
  REQUIRE(prepared);
  const idx::batch_observation observed {.generation = 17,
    .cells = {{.revision = 1, .generation = 17, .token = "old",
      .present = true, .size = 1024, .accounted_size = 2048, .payload = "immutable/old"}}};
  const auto planned = idx::plan(observed, *prepared);
  REQUIRE(planned);
  CHECK((std::array<std::uint64_t, 4> {0, 3072, 6144, 4096}) == planned->stats_delta);
  std::map<std::string, std::string> image;
  for (auto&& row : idx::puts(*prepared, *planned)) {
    image.emplace(std::move(row.key), row.bytes());
  }
  CHECK(4 == image.size());
  CHECK(256 > image.at("Ckey").size());
  CHECK(16'384 < image.at("Mkey").size());
  const auto state = idx::unpack<idx::mutation_state>(image.at("Ckey"));
  auto entry = idx::unpack<data::object_listing_fields>(image.at("Lkey"));
  const auto metadata = image.at("Mkey");
  CHECK(2 == idx::join_head(state, entry, metadata).revision);
  CHECK("immutable/new" == state.payload);
  entry.size = 1;
  CHECK_THROWS_MATCHES(idx::join_head(state, entry, metadata),
    std::system_error, has_errno(EIO));
  CHECK_THROWS_MATCHES(idx::join_head(std::nullopt, entry, metadata),
    std::system_error, has_errno(EIO));
  entry.size = state.size;
  CHECK_THROWS_MATCHES(idx::join_head(state, entry, std::nullopt),
    std::system_error, has_errno(EIO));
  std::string corrupt;
  corrupt.append(std::string(metadata.size(), 'y'));
  CHECK_THROWS_MATCHES(idx::join_head(state, entry, corrupt),
    std::system_error, has_errno(EIO));

  const idx::batch_observation current {.generation = 17, .cells = {state}};
  request.token = "same-metadata";
  request.commands[0].expected_revision = 2;
  const auto same_prepared = idx::prepare(request);
  const auto same = idx::plan(current, *same_prepared);
  REQUIRE(same);
  CHECK(0 == same->metadata_writes);
  CHECK(0 == same->metadata_erases);
  CHECK(3 == std::ranges::distance(idx::puts(*same_prepared, *same)));
  request.commands[0].replacement->metadata.append("changed");
  const auto changed_prepared = idx::prepare(request);
  const auto changed = idx::plan(current, *changed_prepared);
  REQUIRE(changed);
  CHECK(1 == changed->metadata_writes);
  request.commands[0].replacement->metadata.clear();
  const auto empty_prepared = idx::prepare(request);
  const auto emptied = idx::plan(current, *empty_prepared);
  REQUIRE(emptied);
  CHECK(0 == emptied->metadata_writes);
  CHECK(1 == emptied->metadata_erases);
  CHECK(1 == std::ranges::distance(idx::erasures(*empty_prepared, *emptied)));
  CHECK_FALSE(fmt::format("{}", idx::view_of(state)).empty());
  CHECK_FALSE(fmt::format("{}", idx::view_of(17, request.commands[0])).empty());
  CHECK_FALSE(fmt::format("{}", planned->commands[0]).empty());
  CHECK("revision_conflict" == fmt::format("{}", op::index_mutation_error::revision_conflict));
}

TEST_CASE("Batch delta accumulation uses unsigned modular arithmetic", "[salad][index]")
{
  constexpr auto limit = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
  auto request = make_batch("large-delta", {put("a", "a"), put("b", "b")});
  for (auto& command : request.commands) {
    command.replacement->listing.size = limit;
    command.replacement->listing.accounted_size = 0;
  }
  const auto prepared = idx::prepare(request);
  REQUIRE(prepared);
  const auto planned = idx::plan({.generation = 17, .cells = {{}, {}}}, *prepared);
  REQUIRE(planned);
  CHECK(std::numeric_limits<std::uint64_t>::max() - 1 == planned->stats_delta[1]);
  CHECK(2 == planned->stats_delta[0]);
}

TEST_CASE("Neutral index values retain every listing field and binary metadata", "[salad][index]")
{
  auto request = make_batch("all-fields", {put("binary", "all-fields")});
  auto& value = *request.commands[0].replacement;
  value.listing.mtime = data::object_time {std::chrono::nanoseconds {-123456789}};
  value.listing.owner = {.id = "owner", .display_name = "Owner"};
  value.listing.content_type = "application/octet-stream";
  value.listing.storage_class = "STANDARD";
  value.listing.user_data = "custom";
  value.listing.appendable = true;
  value.listing.restore = data::restore_status::complete;
  value.listing.restore_expiry = data::object_time {std::chrono::nanoseconds {987654321}};
  value.metadata.assign("a\0b\xFF", 4);
  const auto encoded = idx::pack(request);
  const auto decoded = idx::unpack<idx::batch>(encoded);
  REQUIRE(decoded.commands[0].replacement);
  CHECK(value.listing == decoded.commands[0].replacement->listing);
  CHECK(value.metadata == decoded.commands[0].replacement->metadata);
  CHECK(value.payload == decoded.commands[0].replacement->payload);
  CHECK(idx::prepare(request)->fingerprint == idx::prepare(decoded)->fingerprint);
  auto malformed = encoded;
  malformed[2] ^= 1;
  CHECK_THROWS_AS(idx::unpack<idx::batch>(malformed), std::invalid_argument);
  CHECK_THROWS_AS(idx::unpack<idx::batch>(encoded + "trailing"), std::invalid_argument);
  CHECK_THROWS_AS(idx::unpack<idx::batch>(encoded.substr(0, encoded.size() - 1)), std::invalid_argument);
}
