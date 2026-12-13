#ifndef CEPH_TEST_RGW_SALAD_PUBLICATION_H
 #define CEPH_TEST_RGW_SALAD_PUBLICATION_H

#include "operation/publication.h"
#include "operation/erase_batch.h"
#include "codec/payload.h"

#include <catch2/catch_test_macros.hpp>

#include <future>
#include <variant>

namespace publication_test {

namespace pub = rgw::salad::publication;
namespace p = rgw::salad::payload;
namespace idx = rgw::salad::index;
namespace data = rgw::salad::data;

inline pub::prepared put(const pub::descriptor& scope, const std::string& token,
  const std::string& body, const std::optional<std::uint64_t> revision = {})
{
  return {scope.generation, token, "logical", revision, pub::replacement {
    .listing = {.category = data::object_category::main, .size = 7, .accounted_size = 7,
      .etag = token},
    .body = {.pool = scope.pool, .ns = scope.ns, .object = "body/" + body,
      .size = 7, .digest = idx::fingerprint_bytes("content")},
    .metadata = "complete HEAD attributes"}};
}

// The same persisted protocol runs against each real metadata provider. Native
// qualification supplies actual exclusive-create completions and physical removal:
template <typename Provider, typename Create, typename Remove>
void qualify(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  store.initialize(scope);
  store.initialize(scope);
  auto other_scope = scope;
  ++other_scope.generation;
  CHECK_THROWS(store.initialize(other_scope));

  const auto first = put(scope, "first", "first", 0);
  CHECK_THROWS(store.publish(first, p::creation_receipt {.body = first.intent()->body, .version = 19}));
  REQUIRE(store.prepare(first).fresh);
  CHECK_FALSE(store.prepare(first).fresh);
  const auto first_created = create(*first.intent());
  const auto published = store.publish(first, first_created);
  REQUIRE(0 == published.status);
  CHECK(1 == published.revision);
  const auto head = store.read("logical");
  REQUIRE(head.current);
  CHECK(first.intent()->body == p::unpack<p::reference>(head.current->payload));
  CHECK("complete HEAD attributes" == head.current->metadata);
  CHECK_THROWS(store.claim(*first.intent()));

  const auto second = put(scope, "second", "second", 1);
  REQUIRE(store.prepare(second).fresh);
  const auto second_created = create(*second.intent());
  CHECK(2 == store.publish(second, second_created).revision);
  const auto claimed = store.claim(*first.intent());
  REQUIRE(p::permits_reclamation(claimed.observed));
  remove(claimed);
  const auto replayed = store.publish(first, first_created);
  CHECK(replayed.replayed);
  CHECK(1 == replayed.revision);
  CHECK("second" == store.read("logical").token);

  const pub::prepared erase {scope.generation, "delete", "logical", 2, {}};
  CHECK(3 == store.erase(erase).revision);
  CHECK_FALSE(store.read("logical").current);
  CHECK(store.erase(erase).replayed);
  remove(store.claim(*second.intent()));

  const auto canceled = put(scope, "canceled", "canceled");
  REQUIRE(store.prepare(canceled).fresh);
  const auto pending = store.claim(*canceled.intent());
  CHECK_FALSE(p::permits_reclamation(pending.observed));
  const auto late = create(*canceled.intent());
  const auto rejected = store.publish(canceled, late);
  CHECK(-ECANCELED == rejected.status);
  CHECK(rejected.replayed);
  const auto drained = store.claim(*canceled.intent());
  REQUIRE(p::permits_reclamation(drained.observed));
  remove(drained);
  CHECK_FALSE(store.read("logical").current);

  const auto conflict = put(scope, "conflict", "conflict", 2);
  REQUIRE(store.prepare(conflict).fresh);
  const auto conflict_created = create(*conflict.intent());
  CHECK(-ECANCELED == store.publish(conflict, conflict_created).status);
  remove(store.claim(*conflict.intent()));
  CHECK(store.publish(conflict, conflict_created).replayed);
  CHECK_FALSE(store.read("logical").current);

  const auto reuse = put(scope, "other-token", "first");
  CHECK_THROWS(store.prepare(reuse));

  const auto before_metadata = store.read("logical").revision;
  const auto owner = put(scope, "metadata-owner", "metadata-owner", before_metadata);
  REQUIRE(store.prepare(owner).fresh);
  const auto owner_created = create(*owner.intent());
  const auto owner_revision = store.publish(owner, owner_created).revision;
  const auto counters = store.statistics(scope);
  const auto listing = store.page(scope);
  REQUIRE(1 == listing.rows.size());
  const pub::prepared_metadata update {{scope.generation, "metadata-first", "logical",
    owner_revision, "new authorized attributes"}};
  const auto updated = store.update(update);
  REQUIRE(0 == updated.status);
  CHECK(owner_revision + 1 == updated.revision);
  CHECK(counters == store.statistics(scope));
  const auto after_metadata = store.read("logical");
  REQUIRE(after_metadata.current);
  CHECK(owner.intent()->body == p::unpack<p::reference>(after_metadata.current->payload));
  CHECK("new authorized attributes" == after_metadata.current->metadata);
  CHECK(listing.rows.front().etag == store.page(scope).rows.front().etag);
  CHECK_THROWS(store.claim(*owner.intent()));
  const pub::prepared_metadata stale {{scope.generation, "metadata-stale", "logical",
    owner_revision, "obsolete attributes"}};
  CHECK(-ECANCELED == store.update(stale).status);
  CHECK(store.update(stale).replayed);
  CHECK_THROWS(store.update(pub::prepared_metadata {{scope.generation, "metadata-first", "logical",
    owner_revision, "different attributes"}}));
  const pub::prepared erased_metadata {scope.generation, "metadata-erase", "logical", updated.revision, {}};
  REQUIRE(0 == store.erase(erased_metadata).status);
  const auto original_owner = store.claim(*owner.intent());
  CHECK(owner_revision == original_owner.observed.revision);
  REQUIRE(p::permits_reclamation(original_owner.observed));
  remove(original_owner);
  CHECK(store.update(update).replayed);
  CHECK_FALSE(store.read("logical").current);
  CHECK(0 == store.statistics(scope)[0]);
}

template <typename Provider, typename Create, typename Remove>
void race(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  for (auto i = 0; i < 8; ++i) {
    const auto before = store.read("logical").revision;
    const auto token = "race-" + std::to_string(i);
    const auto request = put(scope, token, token, before);
    REQUIRE(store.prepare(request).fresh);
    const auto created = create(*request.intent());
    auto publishing = std::async(std::launch::async, [&] { return store.publish(request, created); });
    auto collecting = std::async(std::launch::async, [&]() -> std::variant<p::collection_claim, int> {
      try
       {
        return store.claim(*request.intent());
       }
      catch (const std::system_error& error)
       {
        return -error.code().value();
       }
    });
    const auto published = publishing.get();
    const auto claimed = collecting.get();
    if (0 == published.status) {
      REQUIRE(std::holds_alternative<int>(claimed));
      CHECK(-EBUSY == std::get<int>(claimed));
      CHECK(token == store.read("logical").token);
      const pub::prepared erase {scope.generation, "delete-" + token, "logical",
        published.revision, {}};
      CHECK(0 == store.erase(erase).status);
    }
    if (0 != published.status) {
      CHECK(-ECANCELED == published.status);
      REQUIRE(std::holds_alternative<p::collection_claim>(claimed));
      CHECK_FALSE(p::permits_reclamation(std::get<p::collection_claim>(claimed).observed));
      CHECK(before == store.read("logical").revision);
    }
    const auto drained = store.claim(*request.intent());
    REQUIRE(p::permits_reclamation(drained.observed));
    remove(drained);
    CHECK_FALSE(store.read("logical").current);
  }
}

template <typename Provider, typename Create, typename Remove>
void metadata_race(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  const auto before = store.read("logical").revision;
  const auto owner = put(scope, "metadata-race-owner", "metadata-race-owner", before);
  REQUIRE(store.prepare(owner).fresh);
  const auto created = create(*owner.intent());
  const auto published = store.publish(owner, created);
  REQUIRE(0 == published.status);
  const pub::prepared_metadata first {{scope.generation, "metadata-race-first", "logical",
    published.revision, "first attributes"}};
  const pub::prepared_metadata second {{scope.generation, "metadata-race-second", "logical",
    published.revision, "second attributes"}};
  auto writing = std::async(std::launch::async, [&] { return store.update(first); });
  const auto other = store.update(second);
  const auto completed = writing.get();
  CHECK(((0 == completed.status && -ECANCELED == other.status) ||
    (-ECANCELED == completed.status && 0 == other.status)));
  const auto winner = store.read("logical");
  REQUIRE(winner.current);
  CHECK(published.revision + 1 == winner.revision);
  CHECK((0 == completed.status ? "first attributes" : "second attributes") == winner.current->metadata);
  CHECK(store.update(first).replayed);
  CHECK(store.update(second).replayed);
  CHECK_THROWS(store.claim(*owner.intent()));
  const pub::prepared erased {scope.generation, "metadata-race-erase", "logical", winner.revision, {}};
  const pub::prepared_metadata late {{scope.generation, "metadata-race-late", "logical",
    winner.revision, "late attributes"}};
  auto erasing = std::async(std::launch::async, [&] { return store.erase(erased); });
  const auto changed = store.update(late);
  const auto deleted = erasing.get();
  CHECK(((0 == changed.status && -ECANCELED == deleted.status) ||
    (-ECANCELED == changed.status && 0 == deleted.status)));
  if (0 == changed.status) {
    const pub::prepared cleanup {scope.generation, "metadata-race-cleanup", "logical", changed.revision, {}};
    REQUIRE(0 == store.erase(cleanup).status);
  }
  const auto claimed = store.claim(*owner.intent());
  CHECK(published.revision == claimed.observed.revision);
  REQUIRE(p::permits_reclamation(claimed.observed));
  remove(claimed);
  CHECK_FALSE(store.read("logical").current);
}

template <typename Provider, typename Create, typename Remove>
void retirement(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  const auto current = store.read("logical");
  if (current.current) {
    CHECK_THROWS(store.retire(scope));
    const pub::prepared erased {scope.generation, "retirement-delete", "logical", current.revision, {}};
    REQUIRE(0 == store.erase(erased).status);
  }
  CHECK(0 == store.statistics(scope)[0]);
  CHECK(store.page(scope).rows.empty());
  const auto revision = store.read("logical").revision;
  const auto first = put(scope, "retirement-positive", "retirement-positive", revision);
  const auto second = put(scope, "retirement-claimed", "retirement-claimed", revision);
  REQUIRE(store.prepare(first).fresh);
  REQUIRE(store.prepare(second).fresh);
  const auto first_created = create(*first.intent());
  const auto second_created = create(*second.intent());
  store.retire(scope);
  CHECK_NOTHROW(store.retire(scope));
  CHECK_THROWS(store.read("logical"));
  CHECK_THROWS(store.statistics(scope));
  CHECK_THROWS(store.page(scope));
  CHECK_THROWS(store.prepare(put(scope, "after-retirement", "after-retirement")));
  const auto uncertain = store.claim(*second.intent());
  CHECK_FALSE(p::permits_reclamation(uncertain.observed));
  const auto closed = store.publish(first, first_created);
  CHECK(-ESHUTDOWN == closed.status);
  CHECK(0 == closed.revision);
  CHECK(-ECANCELED == store.publish(second, second_created).status);
  const auto first_claim = store.claim(*first.intent());
  const auto second_claim = store.claim(*second.intent());
  REQUIRE(p::permits_reclamation(first_claim.observed));
  REQUIRE(p::permits_reclamation(second_claim.observed));
  remove(first_claim);
  remove(second_claim);
  const auto replay = store.publish(first, first_created);
  CHECK(replay.replayed);
  CHECK(-ESHUTDOWN == replay.status);
}


template <typename Provider, typename Create, typename Remove>
void bulk(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  const auto before = store.statistics(scope);
  std::vector<pub::prepared> owners;
  pub::erase_batch batch {scope.generation, "bulk-delete", {}};
  for (auto i = 0uz; i < 63; ++i) {
    const auto name = "bulk/" + std::to_string(i);
    p::prepared_body body {scope.pool, scope.ns, "body/" + name, "content"};
    owners.emplace_back(scope.generation, "create/" + name, name, 0, pub::replacement {
      .listing = {.category = data::object_category::main, .size = 7, .accounted_size = 7,
        .etag = name}, .body = body.description(), .metadata = "HEAD"});
    const auto& owner = owners.back();
    REQUIRE(store.prepare(owner).fresh);
    REQUIRE(0 == store.publish(owner, create(*owner.intent())).status);
    batch.commands.push_back({name, i == 1 ? std::optional<std::uint64_t> {99} : std::nullopt});
  }
  const pub::prepared_metadata edit {{scope.generation, "bulk-edit", "bulk/0", 1, "edited HEAD"}};
  REQUIRE(2 == store.update(edit).revision);
  batch.commands.push_back({"bulk/missing", {}});
  const pub::prepared_erase request {batch};
  const auto result = store.erase(request);
  REQUIRE(64 == result.count);
  CHECK(2 == result.conflicts);
  CHECK(0 == result.exhausted);
  CHECK(0 == result.corrupt);
  CHECK(434 == result.erased_bytes);
  const auto after = store.statistics(scope);
  CHECK(before[0] + 1 == after[0]);
  CHECK(before[1] + 7 == after[1]);
  CHECK(before[2] + 7 == after[2]);
  CHECK(before[3] + 4096 == after[3]);
  for (auto i = 0uz; i < owners.size(); ++i) {
    if (1 == i) { CHECK(store.read(batch.commands[i].name).current); continue; }
    CHECK_FALSE(store.read(batch.commands[i].name).current);
    remove(store.claim(*owners[i].intent()));
  }
  p::prepared_body body {scope.pool, scope.ns, "body/bulk/replacement", "content"};
  const pub::prepared replacement {scope.generation, "bulk-replacement", "bulk/0", 3,
    pub::replacement {.listing = {.category = data::object_category::main, .size = 7,
      .accounted_size = 7, .etag = "replacement"}, .body = body.description(), .metadata = "HEAD"}};
  REQUIRE(store.prepare(replacement).fresh);
  REQUIRE(0 == store.publish(replacement, create(*replacement.intent())).status);
  const auto replay = store.erase(request);
  CHECK(replay.replayed);
  CHECK(434 == replay.erased_bytes);
  CHECK(2 == replay.conflicts);
  CHECK(store.read("bulk/0").current);
  const pub::prepared_erase cleanup {{scope.generation, "bulk-cleanup",
    {{"bulk/0", 4}, {"bulk/1", 1}, {"bulk/missing", {}}}}};
  const auto cleaned = store.erase(cleanup);
  CHECK(0 == cleaned.conflicts);
  CHECK(0 == cleaned.corrupt);
  CHECK(14 == cleaned.erased_bytes);
  CHECK(before == store.statistics(scope));
  remove(store.claim(*replacement.intent()));
  remove(store.claim(*owners[1].intent()));
}


template <typename Provider, typename Create, typename Remove>
void bulk_race(Provider& store, const pub::descriptor& scope, Create&& create, Remove&& remove)
{
  for (auto round = 0; round < 8; ++round) {
    const auto name = "bulk-race/" + std::to_string(round);
    p::prepared_body body {scope.pool, scope.ns, "body/" + name, "content"};
    const pub::prepared owner {scope.generation, "create/" + name, name, 0, pub::replacement {
      .listing = {.category = data::object_category::main, .size = 7, .accounted_size = 7,
        .etag = name}, .body = body.description(), .metadata = "HEAD"}};
    REQUIRE(store.prepare(owner).fresh);
    const auto created = create(*owner.intent());
    const pub::prepared_erase deletion {{scope.generation, "delete/" + name, {{name, {}}}}};
    auto publishing = std::async(std::launch::async, [&] { return store.publish(owner, created); });
    const auto erased = store.erase(deletion);
    REQUIRE(0 == publishing.get().status);
    CHECK(0 == erased.conflicts);
    const auto head = store.read(name);
    CHECK((head.current ? 0 : 7) == erased.erased_bytes);
    CHECK(store.erase(deletion).replayed);
    CHECK(head.revision == store.read(name).revision);
    if (head.current) {
      const pub::prepared_erase cleanup {{scope.generation, "cleanup/" + name,
        {{name, head.revision}}}};
      REQUIRE(7 == store.erase(cleanup).erased_bytes);
    }
    remove(store.claim(*owner.intent()));
  }
}

} // namespace publication_test

#endif // CEPH_TEST_RGW_SALAD_PUBLICATION_H
