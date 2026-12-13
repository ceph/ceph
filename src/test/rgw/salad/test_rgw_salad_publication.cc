#include "render/publication.h"
#include "codec/publication.h"
#include "codec/payload.h"
#include "codec/index_mutation.h"

#include <catch2/catch_test_macros.hpp>

#include <limits>
#include <map>
#include <string>
#include <utility>

namespace pub = rgw::salad::publication;
namespace p = rgw::salad::payload;
namespace idx = rgw::salad::index;
namespace data = rgw::salad::data;

namespace {

enum struct action { prepare, publish };

pub::prepared put(std::string token, std::string body, std::optional<std::uint64_t> revision = {})
{
  p::prepared_body bytes {7, "salad-direct-v1/test", std::move(body), "content"};

  return {17, std::move(token), "object", revision, pub::replacement {
    .listing = {.category = data::object_category::main, .size = 7, .accounted_size = 7,
      .etag = "etag"}, .body = bytes.description(), .metadata = "complete HEAD data"}};
}

struct catalog final
{
  std::map<std::string, std::string> values {
    {"G", pub::pack(pub::descriptor {17, 7, "salad-direct-v1/test"})}};

  template <std::size_t Count>
  std::array<std::optional<std::string_view>, Count> read(
    const std::array<std::string, Count>& keys) const
  {
    std::array<std::optional<std::string_view>, Count> result;
    for (auto i = 0uz; i < keys.size(); ++i) {
      if (const auto found = values.find(keys[i]); values.end() != found) {
        result[i] = found->second;
      }
    }
    return result;
  }

  pub::reply apply(const pub::prepared& request, const action operation,
    const std::uint64_t version = 0)
  {
    const auto preparation = action::prepare == operation;
    const auto keys = preparation ? pub::prepare_keys(*request.intent()) : pub::read_keys(request);
    const auto observed = preparation ? pub::decode_preparation(*request.intent(), read(keys)) :
      pub::decode_observation(request, version, read(keys));
    auto planned = preparation ? pub::prepare(*request.intent(), observed) :
      pub::plan(request, version, observed);
    if (!planned) { idx::require_success(planned.error()); }
    for (const auto& row : pub::puts(request, *planned)) {
      values.insert_or_assign(row.key, row.bytes());
    }
    if (planned->objects) {
      const auto image = request.image();
      for (const auto& key : idx::erasures(image, *planned->objects)) { values.erase(key); }
    }
    return planned->result;
  }

  pub::reply update(const pub::prepared_metadata& request)
  {
    const auto planned = pub::plan(request, read(pub::read_keys(request)));
    idx::require_success(planned ? 0 : planned.error());
    for (const auto& row : planned->controls) { values.insert_or_assign(row.key, row.bytes()); }
    return planned->result;
  }

  auto claim(const p::intent& request)
  {
    auto planned = pub::claim(request, pub::decode_claim(request, read(pub::claim_keys(request))));
    if (planned) {
      for (const auto& row : planned->controls) { values.insert_or_assign(row.key, row.bytes()); }
    }
    return planned;
  }

};

} // anonymous namespace

TEST_CASE("Direct publication preserves creator ownership and historical success", "[salad][publication]")
{
  catalog store;
  const auto first = put("first", "body/first", 0);
  CHECK(store.apply(first, action::prepare).fresh);
  CHECK_FALSE(store.apply(first, action::prepare).fresh);
  const auto published = store.apply(first, action::publish, 123);
  CHECK(0 == published.status);
  CHECK(1 == published.revision);
  CHECK_FALSE(store.claim(*first.intent()));
  const auto second = put("second", "body/second", 1);
  CHECK(store.apply(second, action::prepare).fresh);
  CHECK(2 == store.apply(second, action::publish, 124).revision);
  const auto claimed = store.claim(*first.intent());
  REQUIRE(claimed);
  CHECK(p::permits_reclamation(claimed->result.observed));
  const auto before = store.values;
  const auto replay = store.apply(first, action::publish, 0);
  CHECK(replay.replayed);
  CHECK(1 == replay.revision);
  CHECK(before == store.values);
  const auto current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  CHECK("second" == current.token);
  CHECK(2 == current.revision);

  const pub::prepared erase {17, "delete", "object", 2, {}};
  CHECK(3 == store.apply(erase, action::publish).revision);
  CHECK_FALSE(store.values.contains("Lobject"));
  CHECK_FALSE(store.values.contains("Mobject"));
  CHECK(store.claim(*second.intent()));
  CHECK(store.apply(erase, action::publish).replayed);
}

TEST_CASE("Cancellation keeps late creator drain durable without publishing", "[salad][publication]")
{
  catalog store;
  const auto request = put("first", "body/first");
  REQUIRE(store.apply(request, action::prepare).fresh);
  const auto canceled = store.claim(*request.intent());
  REQUIRE(canceled);
  CHECK_FALSE(p::permits_reclamation(canceled->result.observed));
  const auto finished = store.apply(request, action::publish, 123);
  CHECK(-ECANCELED == finished.status);
  CHECK(finished.replayed);
  CHECK_FALSE(store.values.contains("Cobject"));
  const auto drained = store.claim(*request.intent());
  REQUIRE(drained);
  CHECK(p::permits_reclamation(drained->result.observed));
  const auto reuse = put("different-token", "body/first");
  CHECK_THROWS(store.apply(reuse, action::prepare));
}

TEST_CASE("CAS rejection records outcome and creator completion together", "[salad][publication]")
{
  catalog store;
  const auto wrong = put("wrong-revision", "body/wrong", 1);
  REQUIRE(store.apply(wrong, action::prepare).fresh);
  const auto rejected = store.apply(wrong, action::publish, 123);
  CHECK(-ECANCELED == rejected.status);
  CHECK_FALSE(store.values.contains("Cobject"));
  const auto collected = store.claim(*wrong.intent());
  REQUIRE(collected);
  CHECK(p::permits_reclamation(collected->result.observed));
  CHECK(store.apply(wrong, action::publish).replayed);
}

TEST_CASE("Historical admission precedes obsolete rows and typed frames reject corruption", "[salad][publication]")
{
  catalog store;
  const auto request = put("first", "body/first");
  REQUIRE(store.apply(request, action::prepare).fresh);
  REQUIRE(0 == store.apply(request, action::publish, 1).status);
  store.values["Cobject"] = "corrupt obsolete current";
  store.values[pub::intent_key("body/first")] = "corrupt obsolete intent";
  store.values[pub::ownership_key("body/first")] = "corrupt obsolete ownership";
  CHECK(store.apply(request, action::publish).replayed);
  store.values["G"] = pub::pack(pub::descriptor {18, 7, "salad-direct-v1/test"});
  CHECK_THROWS(store.apply(request, action::publish));

  const auto encoded = pub::pack(pub::wire_request {request.request(), 42});
  CHECK(encoded == pub::pack_request(request, 42));
  const auto decoded = pub::unpack<pub::wire_request>(encoded);
  const pub::prepared restored {decoded.mutation};
  CHECK(42 == decoded.creation_version);
  CHECK(request.image().fingerprint == restored.image().fingerprint);
  CHECK(pub::pack(pub::reply {}).size() <= 64);
  CHECK_FALSE(fmt::format("{}", request).empty());
  CHECK_FALSE(fmt::format("{}", decoded).empty());
  CHECK_FALSE(fmt::format("{}", pub::reply {}).empty());
  CHECK_FALSE(fmt::format("{}", pub::receipt {.revision = 1}).empty());
  CHECK_FALSE(fmt::format("{}", pub::descriptor {17, 7, "salad-direct-v1/test"}).empty());
  CHECK_FALSE(fmt::format("{}", pub::claim_reply {}).empty());
  CHECK(pub::pack(pub::claim_reply {.observed = {.phase = p::state::claimed}}).size() <= 64);
  CHECK_THROWS(pub::unpack<pub::receipt>(encoded));
  auto malformed = pub::pack(pub::reply {});
  malformed[20] = 2;
  CHECK_THROWS(pub::unpack<pub::reply>(malformed));
  for (auto length = 0uz; length < encoded.size(); ++length) {
    CHECK_THROWS(pub::unpack<pub::wire_request>(std::string_view {encoded}.substr(0, length)));
  }
}

TEST_CASE("Direct HEAD reads enforce profile and snapshot coherence", "[salad][publication]")
{
  catalog store;
  const auto request = put("first", "body/first");
  REQUIRE(store.apply(request, action::prepare).fresh);
  REQUIRE(0 == store.apply(request, action::publish, 1).status);
  const std::array keys {std::string {"G"}, std::string {"Cobject"}, std::string {"Lobject"},
    std::string {"Mobject"}, std::string {}};
  const auto head = [&](const pub::descriptor* expected = nullptr) {
    const auto views = store.read(keys);
    return pub::decode_head(std::span {views}.first<4>(), expected);
  };
  CHECK(head().current);
  pub::descriptor expected {17, 7, "salad-direct-v1/test"};
  CHECK(head(&expected).current);
  ++expected.generation;
  CHECK_THROWS(head(&expected));
  --expected.generation;
  ++expected.pool;
  CHECK_THROWS(head(&expected));
  --expected.pool;
  expected.ns += "other";
  CHECK_THROWS(head(&expected));
  expected = {};
  CHECK_THROWS(head(&expected));
  const auto original = store.values;
  store.values.erase("Mobject");
  CHECK_THROWS(head());
  store.values = original;
  store.values["Mobject"] = "corrupt HEAD data!";
  CHECK_THROWS(head());
  store.values = original;
  auto entry = idx::unpack<data::object_listing_fields>(store.values.at("Lobject"));
  entry.user_data = "unused duplication";
  store.values["Lobject"] = idx::pack(entry);
  CHECK_THROWS(head());
  store.values = original;
  auto current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  auto body = p::unpack<p::reference>(current.payload);
  ++body.pool;
  current.payload = p::pack(body);
  store.values["Cobject"] = idx::pack(current);
  CHECK_THROWS(head());
}

TEST_CASE("Collection protects physical location and validates ownership receipt coherence", "[salad][publication]")
{
  catalog store;
  const auto request = put("first", "body/first");
  REQUIRE(store.apply(request, action::prepare).fresh);
  REQUIRE(0 == store.apply(request, action::publish, 1).status);
  store.values[pub::ownership_key("body/first")] = p::pack(*p::retire_published(1));
  auto current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  auto body = p::unpack<p::reference>(current.payload);
  body.digest[0] ^= 1;
  current.payload = p::pack(body);
  store.values["Cobject"] = idx::pack(current);
  const auto protected_body = store.claim(*request.intent());
  REQUIRE_FALSE(protected_body);
  CHECK(-EBUSY == protected_body.error());
  store.values.erase("Cobject");
  store.values[pub::ownership_key("body/first")] = p::pack(p::ownership {});
  const auto malformed = store.claim(*request.intent());
  REQUIRE_FALSE(malformed);
  CHECK(-EIO == malformed.error());
}

TEST_CASE("Stored corruption and request admission keep distinct error contracts", "[salad][publication]")
{
  catalog store;
  const auto request = put("first", "body/first");
  const auto original = store.values.at("G");
  for (auto i = 8uz; i < 16; ++i) { store.values["G"][i] = 0; }
  try
   {
    store.apply(request, action::prepare);
    FAIL("malformed stored generation must fail");
   }
  catch (const std::system_error& error)
   {
    CHECK(EIO == error.code().value());
   }
  store.values["G"] = original;
  auto fingerprint = request.image().fingerprint;
  fingerprint[0] ^= 1;
  store.values[idx::receipt_key(17, "first")] = pub::pack(pub::receipt {
    .fingerprint = fingerprint, .revision = 1});
  try
   {
    store.apply(request, action::prepare);
    FAIL("another request fingerprint must fail admission");
   }
  catch (const std::system_error& error)
   {
    CHECK(EINVAL == error.code().value());
   }
}

TEST_CASE("Retiring G fences admitted creators while retaining uncertain ownership", "[publication][retirement]")
{
  catalog stored;
  const pub::descriptor expected {17, 7, "salad-direct-v1/test"};
  const auto pending = put("pending", "body/pending");
  REQUIRE(stored.apply(pending, action::prepare).fresh);
  const auto before = stored.values;
  const auto rejected = pub::retire(stored.values.at("G"), expected, false);
  REQUIRE_FALSE(rejected);
  CHECK(-ENOTEMPTY == rejected.error());
  CHECK(before == stored.values);
  const auto retired = pub::retire(stored.values.at("G"), expected, true);
  REQUIRE(retired);
  REQUIRE(retired->has_value());
  stored.values["G"] = **retired;
  CHECK(pub::is_retired_catalog(stored.values.at("G")));
  CHECK(expected == pub::unpack<pub::retired_catalog>(stored.values.at("G")).catalog);
  CHECK_THROWS_AS(pub::unpack<pub::descriptor>(stored.values.at("G")), std::system_error);
  CHECK_THROWS_AS(pub::read_catalog(stored.values.at("G")), std::system_error);
  const auto replay = pub::retire(stored.values.at("G"), expected, false);
  REQUIRE(replay);
  CHECK_FALSE(replay->has_value());
  auto stale = expected;
  ++stale.generation;
  CHECK(-ESTALE == pub::retire(stored.values.at("G"), stale, true).error());
  const auto retained = stored.values;
  CHECK_THROWS_AS(stored.apply(put("later", "body/later"), action::prepare), std::system_error);
  CHECK(retained == stored.values);
  const auto observed = pub::decode_claim(*pending.intent(), stored.read(pub::claim_keys(*pending.intent())));
  CHECK(observed.retired);
  CHECK_FALSE(observed.ownership->creator_quiescent);
  CHECK(-ESHUTDOWN == pub::prepare(*pending.intent(), observed).error());
  const auto claim = pub::claim(*pending.intent(), observed);
  REQUIRE(claim);
  CHECK_FALSE(p::permits_reclamation(claim->result.observed));
  const auto late = stored.apply(pending, action::publish, 19);
  CHECK(-ESHUTDOWN == late.status);
  CHECK(0 == late.revision);
  CHECK_FALSE(stored.values.contains(idx::cell_key("object")));
  const auto completed = pub::decode_claim(*pending.intent(), stored.read(pub::claim_keys(*pending.intent())));
  CHECK(completed.retired);
  CHECK(completed.ownership->creator_quiescent);
  CHECK(p::permits_reclamation(*completed.ownership));
  const auto duplicate = stored.apply(pending, action::publish, 19);
  CHECK(duplicate.replayed);
  CHECK(-ESHUTDOWN == duplicate.status);
}

TEST_CASE("Metadata CAS advances logical state without changing physical ownership or listing",
  "[salad][publication][metadata]")
{
  catalog store;
  const auto first = put("first", "body/first", 0);
  REQUIRE(store.apply(first, action::prepare).fresh);
  REQUIRE(1 == store.apply(first, action::publish, 123).revision);
  const auto original = store.values;
  const pub::metadata_update update {17, "metadata", "object", 1, "new authorized attributes"};
  const auto wire = pub::pack(update);
  const pub::prepared_metadata prepared {pub::unpack<pub::metadata_update>(wire)};
  CHECK_FALSE(fmt::format("{}", update).empty());
  CHECK_FALSE(fmt::format("{}", prepared).empty());
  const auto result = store.update(prepared);
  REQUIRE(0 == result.status);
  CHECK(2 == result.revision);
  CHECK_FALSE(result.replayed);
  const auto current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  CHECK(2 == current.revision);
  CHECK("metadata" == current.token);
  CHECK(update.metadata == store.values.at("Mobject"));
  CHECK(current.metadata_fingerprint == idx::metadata_fingerprint(update.metadata));
  CHECK(original.at("Lobject") == store.values.at("Lobject"));
  CHECK(original.at(pub::intent_key("body/first")) == store.values.at(pub::intent_key("body/first")));
  CHECK(original.at(pub::ownership_key("body/first")) == store.values.at(pub::ownership_key("body/first")));
  CHECK(original.at(idx::receipt_key(17, "first")) == store.values.at(idx::receipt_key(17, "first")));
  CHECK_FALSE(store.claim(*first.intent()));
  const auto receipt_key = idx::receipt_key(17, "metadata");
  const auto receipt = store.values.at(receipt_key);
  store.values.erase(receipt_key);
  const auto incomplete = store.values;
  CHECK_THROWS(store.update(prepared));
  CHECK(incomplete == store.values);
  store.values[receipt_key] = receipt;
  const pub::prepared erase {17, "erase", "object", 2, {}};
  REQUIRE(3 == store.apply(erase, action::publish).revision);
  CHECK(original.at(pub::ownership_key("body/first")) == store.values.at(pub::ownership_key("body/first")));
  const auto claimed = store.claim(*first.intent());
  REQUIRE(claimed);
  CHECK(1 == claimed->result.observed.revision);
  CHECK(p::permits_reclamation(claimed->result.observed));
  const auto retained = store.values;
  const auto replay = store.update(prepared);
  CHECK(replay.replayed);
  CHECK(2 == replay.revision);
  CHECK(retained == store.values);
  CHECK(store.apply(first, action::publish).replayed);
  CHECK(retained == store.values);
  for (auto length = 0uz; length < wire.size(); ++length) {
    CHECK_THROWS(pub::unpack<pub::metadata_update>(std::string_view {wire}.substr(0, length)));
  }
  CHECK_THROWS(pub::unpack<pub::wire_request>(wire));
}

TEST_CASE("Metadata receipts bind authorized snapshots and retain conflicts",
  "[salad][publication][metadata]")
{
  catalog store;
  const auto first = put("first", "body/first");
  REQUIRE(store.apply(first, action::prepare).fresh);
  REQUIRE(1 == store.apply(first, action::publish, 123).revision);
  const pub::prepared_metadata stale {{17, "stale", "object", 7, "stale attributes"}};
  CHECK(-ECANCELED == store.update(stale).status);
  const auto retained = store.values;
  CHECK(-ECANCELED == store.update(stale).status);
  CHECK(store.update(stale).replayed);
  CHECK(retained == store.values);
  CHECK_THROWS(store.update(pub::prepared_metadata {{17, "stale", "object", 7, "other attributes"}}));
  CHECK_THROWS(store.update(pub::prepared_metadata {{17, "first", "object", 1, "attributes"}}));
  CHECK_THROWS(pub::prepared_metadata(pub::metadata_update {17, "invalid", "object", 0, "attributes"}));
  CHECK_THROWS(pub::prepared_metadata(pub::metadata_update {17, "invalid", "object", 1, {}}));
  const pub::prepared_metadata update {{17, "metadata", "object", 1, "attributes"}};
  REQUIRE(2 == store.update(update).revision);
  store.values["Cobject"] = "corrupt obsolete current";
  CHECK(store.update(update).replayed);
  store.values["G"] = pub::pack(pub::retired_catalog {{17, 7, "salad-direct-v1/test"}});
  CHECK_THROWS(store.update(update));
}

TEST_CASE("Metadata CAS refuses corrupt scope and durably records exhausted revisions",
  "[salad][publication][metadata]")
{
  catalog store;
  const auto first = put("first", "body/first");
  REQUIRE(store.apply(first, action::prepare).fresh);
  REQUIRE(1 == store.apply(first, action::publish, 123).revision);
  const pub::prepared_metadata update {{17, "metadata", "object", 1, "attributes"}};
  const auto original = store.values;
  auto current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  auto body = p::unpack<p::reference>(current.payload);
  ++body.pool;
  current.payload = p::pack(body);
  store.values["Cobject"] = idx::pack(current);
  CHECK_THROWS(store.update(update));
  CHECK_FALSE(store.values.contains(idx::receipt_key(17, "metadata")));
  store.values = original;
  current = idx::unpack<idx::mutation_state>(store.values.at("Cobject"));
  current.revision = std::numeric_limits<std::uint64_t>::max();
  store.values["Cobject"] = idx::pack(current);
  const pub::prepared_metadata exhausted {{17, "exhausted", "object", current.revision, "attributes"}};
  CHECK(-EOVERFLOW == store.update(exhausted).status);
  CHECK(store.update(exhausted).replayed);
  CHECK(original.at("Mobject") == store.values.at("Mobject"));
  CHECK(original.at("Lobject") == store.values.at("Lobject"));
}


TEST_CASE("Grouped direct erases preserve independent outcomes and historical receipts",
  "[salad][publication][erase]")
{
  catalog store;
  pub::erase_batch batch {17, "grouped-delete", {}};
  for (auto i = 0uz; i < 64; ++i) {
    const auto name = std::to_string(i);
    p::prepared_body body {7, "salad-direct-v1/test", "body/" + name, "content"};
    const pub::prepared request {17, "create/" + name, name, 0, pub::replacement {
      .listing = {.category = data::object_category::main, .size = 7, .accounted_size = 7,
        .etag = "etag"}, .body = body.description(), .metadata = "HEAD"}};
    REQUIRE(store.apply(request, action::prepare).fresh);
    REQUIRE(0 == store.apply(request, action::publish, 123 + i).status);
    batch.commands.push_back({name, {}});
  }
  batch.commands[1].expected_revision = 99;
  auto overflow = idx::unpack<idx::mutation_state>(store.values.at(idx::cell_key("2")));
  overflow.revision = std::numeric_limits<std::uint64_t>::max();
  store.values[idx::cell_key("2")] = idx::pack(overflow);
  store.values[idx::cell_key("3")] = "corrupt";
  store.values[idx::cell_key("4")] = idx::pack(idx::mutation_state {
    .revision = std::numeric_limits<std::uint64_t>::max(), .generation = 17, .token = "old-delete"});
  const pub::prepared_erase request {batch};
  const auto keys = pub::read_keys(request);
  auto observe = [&] {
    std::vector<std::optional<std::string_view>> rows(keys.size());
    for (auto i = 0uz; i < keys.size(); ++i) {
      if (const auto found = store.values.find(keys[i]); std::end(store.values) != found) {
        rows[i] = found->second;
      }
    }
    return rows;
  };
  const auto planned = pub::plan(request, observe());
  REQUIRE(planned);
  CHECK(64 == planned->result.count);
  CHECK(2 == planned->result.conflicts);
  CHECK(4 == planned->result.exhausted);
  CHECK(8 == planned->result.corrupt);
  CHECK(420 == planned->result.erased_bytes);
  CHECK(61 == planned->controls.size());
  CHECK(120 == planned->erasures.size());
  CHECK(std::uint64_t(0) - 60 == planned->stats_delta[0]);
  CHECK(std::uint64_t(0) - 420 == planned->stats_delta[1]);
  CHECK(64 >= pub::pack(planned->result).size());
  CHECK_FALSE(fmt::format("{}", request).empty());
  CHECK_FALSE(fmt::format("{}", batch).empty());
  CHECK_FALSE(fmt::format("{}", batch.commands.front()).empty());
  CHECK_FALSE(fmt::format("{}", planned->result).empty());
  CHECK_FALSE(fmt::format("{}", *planned).empty());
  CHECK_FALSE(fmt::format("{}", pub::erase_receipt {.result = planned->result}).empty());
  for (const auto& row : planned->controls) {
    CHECK_FALSE(row.key.starts_with("I"));
    CHECK_FALSE(row.key.starts_with("P"));
    store.values.insert_or_assign(row.key, row.bytes());
  }
  for (auto i = 0uz; i < 64; ++i) { store.values[idx::cell_key(std::to_string(i))] = "replacement"; }
  const auto replay = pub::plan(request, observe());
  REQUIRE(replay);
  CHECK(replay->result.replayed);
  CHECK(420 == replay->result.erased_bytes);
  CHECK(2 == replay->result.conflicts);
  CHECK(replay->controls.empty());
  CHECK(replay->erasures.empty());
  const auto receipt_key = idx::receipt_key(batch.generation, batch.token);
  const auto good_receipt = store.values.at(receipt_key);
  store.values[receipt_key] = "corrupt receipt";
  CHECK(-EIO == pub::plan(request, observe()).error());
  store.values[receipt_key] = pub::pack(pub::erase_receipt {
    .fingerprint = request.fingerprint(), .result = {.count = 1}});
  CHECK(-EIO == pub::plan(request, observe()).error());
  store.values[receipt_key] = good_receipt;
  batch.commands[0].expected_revision = 4;
  const pub::prepared_erase changed {batch};
  CHECK(-EINVAL == pub::plan(changed, observe()).error());
  const auto retired = pub::retire(store.values.at("G"), {17, 7, "salad-direct-v1/test"}, true);
  REQUIRE(retired);
  REQUIRE(*retired);
  store.values["G"] = **retired;
  CHECK(-ESHUTDOWN == pub::plan(request, observe()).error());
}

TEST_CASE("Grouped direct erases bound framing and avoid missing-object revision clocks",
  "[salad][publication][erase]")
{
  catalog store;
  pub::erase_batch batch {17, "missing-delete", {{"missing", {}}, {"tombstone", {}}}};
  store.values[idx::cell_key("tombstone")] = idx::pack(idx::mutation_state {
    .revision = std::numeric_limits<std::uint64_t>::max(), .generation = 17, .token = "old"});
  const pub::prepared_erase request {batch};
  const auto tombstone = std::string_view {store.values.at(idx::cell_key("tombstone"))};
  const std::array<std::optional<std::string_view>, 4> rows {
    store.values.at("G"), std::nullopt, std::nullopt, tombstone};
  const auto planned = pub::plan(request, rows);
  REQUIRE(planned);
  CHECK(1 == planned->controls.size());
  CHECK(planned->erasures.empty());
  CHECK(0 == planned->result.exhausted);
  CHECK(0 == planned->result.erased_bytes);
  CHECK(std::array<std::uint64_t, 4> {} == planned->stats_delta);
  batch.commands[0].expected_revision = 1;
  const pub::prepared_erase fenced {batch};
  CHECK(1 == pub::plan(fenced, rows)->result.conflicts);
  batch.commands.push_back({"missing", {}});
  CHECK_THROWS(pub::prepared_erase {batch});
  batch.commands.clear();
  CHECK_THROWS(pub::prepared_erase {batch});
  for (auto i = 0; i < 65; ++i) { batch.commands.push_back({std::to_string(i), {}}); }
  CHECK_THROWS(pub::prepared_erase {batch});
  batch.commands.resize(64);
  CHECK_NOTHROW(pub::prepared_erase {batch});
  for (auto& command : batch.commands) { command.name.append(4090, 'x'); }
  CHECK_THROWS(pub::prepared_erase {batch});
  CHECK_FALSE(pub::has_valid_fields(pub::erase_reply {}));
  CHECK_FALSE(pub::has_valid_fields(pub::erase_reply {.count = 1, .conflicts = 2}));
  CHECK_FALSE(pub::has_valid_fields(pub::erase_reply {.count = 1, .conflicts = 1, .corrupt = 1}));
  CHECK_FALSE(pub::has_valid_fields(pub::erase_reply {.count = 1, .erased_bytes = 65537}));
  CHECK(pub::has_valid_fields(pub::erase_reply {.count = 64, .conflicts = std::uint64_t {1} << 63}));
  auto wire = pub::pack(pub::erase_reply {.count = 64});
  wire.pop_back();
  CHECK_THROWS(pub::unpack<pub::erase_reply>(wire));

}
