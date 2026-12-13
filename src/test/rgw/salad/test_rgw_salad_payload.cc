#include "operation/payload.h"
#include "codec/payload.h"
#include "operation/index_batch.h"
#include "render/payload.h"

#include <catch2/catch_test_macros.hpp>

#include <stdexcept>
#include <string>
#include <utility>

namespace p = rgw::salad::payload;
namespace idx = rgw::salad::index;

namespace {

p::intent request()
{
  p::prepared_body body {7, "salad-direct-v1/test", "body/first", "content"};

  return {.generation = 17, .token = "attempt", .name = "logical-object",
    .fingerprint = idx::fingerprint_bytes("request"), .body = body.description()};
}

} // anonymous namespace

TEST_CASE("Payload intent admission never repeats an existing creation", "[salad][payload]")
{
  const auto original = request();
  CHECK(p::preparation::fresh == *p::prepare(17, original, {}, {}));
  CHECK(-ESTALE == p::prepare(18, original, {}, {}).error());
  CHECK(-EIO == p::prepare(17, original, original, {}).error());

  for (const auto phase : {p::state::prepared, p::state::live, p::state::retired, p::state::claimed}) {
    const p::ownership observed {.phase = phase, .creator_quiescent = true,
      .revision = p::state::prepared == phase ? 0u : 1u};
    CHECK(p::preparation::existing == *p::prepare(17, original, original, observed));
  }

  auto changed = original;
  changed.token = "other-creator";
  CHECK(-EEXIST == p::prepare(17, changed, original, p::ownership {}).error());
  changed = original;
  changed.fingerprint[0] ^= 1;
  CHECK(-EEXIST == p::prepare(17, changed, original, p::ownership {}).error());
  changed = original;
  changed.generation = 0;
  CHECK(-EIO == p::prepare(17, original, changed, p::ownership {}).error());
  changed = original;
  changed.body.digest[0] ^= 1;
  CHECK(p::same_location(original.body, changed.body));
  changed.body.object += "-other";
  CHECK_FALSE(p::same_location(original.body, changed.body));
}

TEST_CASE("Payload collection waits for positive creator completion", "[salad][payload]")
{
  const auto original = request();
  const p::creation_receipt completed {.body = original.body, .version = 123};
  const auto claimed = p::claim({}, false);
  REQUIRE(claimed);
  CHECK_FALSE(p::permits_reclamation(*claimed));
  const auto drained = p::finish_creation(original, *claimed, completed);
  REQUIRE(drained);
  CHECK(p::state::claimed == drained->phase);
  CHECK(-ECANCELED == p::publish(*drained, 1).error());
  CHECK(p::permits_reclamation(*drained));

  const auto live = p::finish_creation(original, {}, completed).and_then([](const auto drained) {
    return p::publish(drained, 1);
  });
  REQUIRE(live);
  CHECK(-EBUSY == p::claim(*live, true).error());
  CHECK(-EBUSY == p::claim(*live, false).error());
  CHECK(-EIO == p::publish(*live, 2).error());
  CHECK(-EINVAL == p::publish({}, 1).error());
  const auto retired = p::retire_published(live->revision);
  REQUIRE(retired);
  CHECK_FALSE(p::permits_reclamation(*retired));
  CHECK(-EBUSY == p::claim(*retired, true).error());
  const auto ready = p::claim(*retired, false);
  REQUIRE(ready);
  CHECK(p::permits_reclamation(*ready));
  CHECK(*ready == *p::claim(*ready, false));

  auto wrong = completed;
  wrong.body.object = "body/other";
  CHECK(-EINVAL == p::finish_creation(original, {}, wrong).error());
  wrong = completed;
  wrong.version = 0;
  CHECK(-EINVAL == p::finish_creation(original, {}, wrong).error());
}

TEST_CASE("Payload frames are typed bounded and canonical", "[salad][payload]")
{
  const auto original = request();
  CHECK(original == p::unpack<p::intent>(p::pack(original)));
  CHECK(original.body == p::unpack<p::reference>(p::pack(original.body)));
  const p::creation_receipt created {.body = original.body, .version = 42};
  CHECK(created == p::unpack<p::creation_receipt>(p::pack(created)));
  const p::collection_claim claim {.request = original,
    .observed = {.phase = p::state::claimed, .creator_quiescent = true, .revision = 4}};
  CHECK(claim == p::unpack<p::collection_claim>(p::pack(claim)));

  const auto valid = p::pack(p::ownership {});
  for (auto length = 0uz; length < valid.size(); ++length) {
    CHECK_THROWS(p::unpack<p::ownership>(std::string_view {valid}.substr(0, length)));
  }
  auto malformed = valid;
  malformed[9] = 2;
  CHECK_THROWS_AS(p::unpack<p::ownership>(malformed), std::invalid_argument);
  malformed = valid;
  malformed[8] = static_cast<char>(255);
  CHECK_THROWS_AS(p::unpack<p::ownership>(malformed), std::invalid_argument);
  malformed = valid;
  malformed.push_back(0);
  CHECK_THROWS_AS(p::unpack<p::ownership>(malformed), std::invalid_argument);
  CHECK_THROWS_AS(p::unpack<p::reference>(valid), std::invalid_argument);
  malformed = valid;
  malformed[2] = 6;
  CHECK_THROWS_AS(p::unpack<p::ownership>(malformed), std::invalid_argument);

  CHECK_THROWS_AS(p::prepared_body(7, "", "body/empty-scope", ""), std::invalid_argument);
  CHECK_THROWS_AS(p::prepared_body(7, "salad-direct-v1/test", "native-object", ""),
    std::invalid_argument);
  CHECK_THROWS_AS(p::prepared_body(7, "salad-direct-v1/test", "body/oversize",
    std::string(1 + p::maximum_body_bytes, 'x')), std::invalid_argument);
  CHECK_FALSE(fmt::format("{}", claim).empty());
  CHECK("fresh" == fmt::format("{}", p::preparation::fresh));
}

TEST_CASE("Prepared payload moves its immutable bytes and hashes empty content", "[salad][payload]")
{
  std::string bytes(1024, 'x');
  bytes[17] = 0;
  p::prepared_body body {7, "salad-direct-v1/test", "body/binary", std::move(bytes)};
  const auto expected = body.description();
  const auto data = body.bytes().data();
  auto moved = std::move(body);
  CHECK(expected == moved.description());
  CHECK(data == moved.bytes().data());
  CHECK(0 == moved.bytes()[17]);
  CHECK_FALSE(p::has_valid_fields(body.description()));
  CHECK_FALSE(fmt::format("{}", moved).empty());
  p::prepared_body assigned {7, "salad-direct-v1/test", "body/assignment", "other"};
  assigned = std::move(moved);
  CHECK(expected == assigned.description());
  CHECK_FALSE(p::has_valid_fields(moved.description()));
  CHECK(data == assigned.bytes().data());
  const auto empty = idx::fingerprint_bytes("");
  CHECK(0xE3 == empty[0]);
  CHECK(0xB0 == empty[1]);
  CHECK(idx::fingerprint {} == idx::metadata_fingerprint(""));
}
