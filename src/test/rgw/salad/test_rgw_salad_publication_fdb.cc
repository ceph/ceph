#include "salad/integration/libfdb_publication.h"
#include "publication_test.h"
#include "include/scope_guard.h"

#include <catch2/catch_session.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#ifdef SALAD_TEST_RADOS_PAYLOAD
#include "salad/integration/rados_payload.h"
#include "include/scope_guard.h"
#include <atomic>

namespace {
std::atomic<bool> lose_body_ack = false;
}

extern "C" int SALAD_PUBLICATION_RETURN_REAL(librados::AioCompletion*);

extern "C" int SALAD_PUBLICATION_RETURN_WRAPPER(librados::AioCompletion *completion)
{
  const auto result = SALAD_PUBLICATION_RETURN_REAL(completion);
  if (0 <= result && lose_body_ack.exchange(false)) { return -ETIMEDOUT; }

  return result;
}
#endif

namespace integration = rgw::salad::integration;
namespace pub = rgw::salad::publication;
namespace p = rgw::salad::payload;
namespace idx = rgw::salad::index;

namespace {

template <typename T>
T complete(stdexec::task<T> task)
{
  auto result = stdexec::sync_wait(std::move(task));
  idx::require_success(result ? 0 : -ECANCELED);

  return std::get<0>(std::move(*result));
}

struct adapter final
{
  integration::libfdb_publication& native;

  void initialize(const pub::descriptor& value) { complete(native.initialize(value)); }
  void retire(const pub::descriptor& value) { complete(native.retire(value)); }
  auto statistics(const pub::descriptor& value) { return complete(native.read_statistics(value)); }
  auto page(const pub::descriptor& value) { return complete(native.read_page({.limit = 1000}, value)); }

  pub::reply prepare(const pub::prepared& value) { return complete(native.prepare(value)); }
  pub::reply publish(const pub::prepared& value, const p::creation_receipt& created)
  { return complete(native.publish(value, created)); }
  pub::reply update(const pub::prepared_metadata& value)
  { return complete(native.update(value)); }
  pub::reply erase(const pub::prepared& value) { return complete(native.erase(value)); }
  pub::erase_reply erase(const pub::prepared_erase& value) { return complete(native.erase(value)); }
  p::collection_claim claim(const p::intent& value) { return complete(native.claim(value)); }
  idx::cell read(std::string name) { return complete(native.read(std::move(name))); }

};

} // anonymous namespace

TEST_CASE("FoundationDB atomic direct publication protocol", "[.live][salad][publication][fdb]")
{
  const auto config = std::getenv("SALAD_INDEX_FDB_CLUSTER");
  const auto prefix = std::getenv("SALAD_INDEX_FDB_PREFIX");
  if (!config || !prefix) { SKIP("Select a disposable FDB cluster and reserved catalog identity"); }
  auto database = ceph::libfdb::create_database(ceph::libfdb::connection_source {
    std::filesystem::path {config}});
  const auto unique = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  integration::libfdb_publication native {database, std::string {prefix} + unique,
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {90}}};
  adapter store {native};
  const pub::descriptor scope {17, 7, "salad-direct-v1/qualification-" + unique};
  CHECK_THROWS(complete(native.verify(scope)));
  // This fixture qualifies real metadata transactions. Native body primitives have
  // their own live suite; these positive completions are explicit test observations:
  publication_test::qualify(store, scope, [](const p::intent& intent) {
    return p::creation_receipt {.body = intent.body, .version = 123};
  }, [](const p::collection_claim& claimed) { CHECK(p::permits_reclamation(claimed.observed)); });
  publication_test::race(store, scope, [](const p::intent& intent) {
    return p::creation_receipt {.body = intent.body, .version = 124};
  }, [](const p::collection_claim& claimed) { CHECK(p::permits_reclamation(claimed.observed)); });
  CHECK(0 == complete(native.verify(scope)));
  CHECK_NOTHROW(complete(native.read("logical", &scope)));
  auto changed_scope = scope;
  changed_scope.generation += 1;
  CHECK_THROWS(complete(native.verify(changed_scope)));
  CHECK_THROWS(complete(native.read("logical", &changed_scope)));
  changed_scope = scope;
  ++changed_scope.pool;
  CHECK_THROWS(complete(native.read("logical", &changed_scope)));
  changed_scope = scope;
  changed_scope.ns += "other";
  CHECK_THROWS(complete(native.read("logical", &changed_scope)));

  std::stop_source stopped;
  stopped.request_stop();
  integration::libfdb_publication canceled {database, std::string {prefix} + unique,
    {.stop = stopped.get_token()}};
  CHECK_THROWS(complete(canceled.read("logical")));
  const pub::prepared_erase canceled_erase {{scope.generation, "canceled-bulk", {{"logical", {}}}}};
  CHECK_THROWS(complete(canceled.erase(canceled_erase)));
  publication_test::retirement(store, scope, [](const p::intent& intent) {
    return p::creation_receipt {.body = intent.body, .version = 125};
  }, [](const p::collection_claim& claimed) { CHECK(p::permits_reclamation(claimed.observed)); });
}

#ifdef SALAD_TEST_RADOS_PAYLOAD
TEST_CASE("FoundationDB publication owns real RADOS bodies", "[.live][salad][publication][fdb][native-body]")
{
  const auto fdb_config = std::getenv("SALAD_INDEX_FDB_CLUSTER");
  const auto prefix = std::getenv("SALAD_INDEX_FDB_PREFIX");
  const auto rados_config = std::getenv("SALAD_INDEX_RADOS_CONF");
  const auto pool_name = std::getenv("SALAD_INDEX_RADOS_POOL");
  if (!fdb_config || !prefix || !rados_config || !pool_name) {
    SKIP("Select private FDB and RADOS fixtures for combined qualification");
  }
  auto database = ceph::libfdb::create_database(ceph::libfdb::connection_source {
    std::filesystem::path {fdb_config}});
  librados::Rados cluster;
  REQUIRE(0 == cluster.init(nullptr));
  REQUIRE(0 == cluster.conf_read_file(rados_config));
  const char *arguments[] {"--no-mon-config"};
  REQUIRE(0 == cluster.conf_parse_argv(1, arguments));
  REQUIRE(0 == cluster.connect());
  librados::IoCtx pool;
  REQUIRE(0 == cluster.ioctx_create(pool_name, pool));
  const auto unique = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  integration::libfdb_publication native {database, std::string {prefix} + unique,
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {90}}};
  adapter store {native};
  const pub::descriptor scope {17, pool.get_id(), "salad-direct-v1/combined-" + unique};
  integration::rados_payload bodies {pool, scope.ns};
  std::vector<std::string> objects;
  librados::IoCtx cleanup;
  cleanup.dup(pool);
  cleanup.set_namespace(scope.ns);
  const auto teardown = make_scope_guard([&] {
    // All test-owned creators have returned, including the injected lost reply:
    for (const auto& object : objects) { cleanup.remove(object); }
  });
  const auto create = [&](const p::intent& intent) {
    objects.push_back(intent.body.object);
    auto body = bodies.prepare(intent.body.object, "content");
    auto created = bodies.create(std::move(body), p::preparation::fresh);
    REQUIRE(created);
    CHECK("content" == *bodies.read(intent.body));
    return *created;
  };
  const auto remove = [&](const p::collection_claim& claimed) {
    REQUIRE(bodies.remove(claimed));
    CHECK(-ENOENT == bodies.read(claimed.request.body).error());
  };
  publication_test::qualify(store, scope, create, remove);
  publication_test::race(store, scope, create, remove);
  publication_test::metadata_race(store, scope, create, remove);
  // Intervening C cells remain unrelated to the exact-key bulk read:
  for (auto i = 0; i < 80; ++i) {
    const auto name = "bulk/00/noise/" + std::to_string(i);
    const pub::prepared tombstone {scope.generation, "noise/" + name, name, 0, {}};
    REQUIRE(0 == store.erase(tombstone).status);
  }
  publication_test::bulk(store, scope, create, remove);
  CHECK(1 == store.read("bulk/00/noise/0").revision);
  publication_test::bulk_race(store, scope, create, remove);

  const auto unknown_request = publication_test::put(scope, "unknown", "unknown");
  REQUIRE(store.prepare(unknown_request).fresh);
  objects.push_back(unknown_request.intent()->body.object);
  auto bytes = bodies.prepare(unknown_request.intent()->body.object, "content");
  lose_body_ack = true;
  const auto unknown = bodies.create(std::move(bytes), p::preparation::fresh);
  REQUIRE_FALSE(unknown);
  CHECK(rgw::salad::operation::mutation_failure_kind::indeterminate == unknown.error().kind);
  CHECK("content" == *bodies.read(unknown_request.intent()->body));
  const auto retained = store.claim(*unknown_request.intent());
  CHECK_FALSE(p::permits_reclamation(retained.observed));
  CHECK_FALSE(bodies.remove(retained));
  CHECK_FALSE(store.read("logical").current);
}
#endif

TEST_CASE("FDB runtime point batches own ordered rows and preserve read modes",
  "[.live][salad][publication][fdb][bulk-points]")
{
  namespace lfdb = ceph::libfdb;
  namespace fdbx = lfdb::experimental;
  const auto config = std::getenv("SALAD_INDEX_FDB_CLUSTER");
  const auto reserved = std::getenv("SALAD_INDEX_FDB_PREFIX");
  if (!config || !reserved) { SKIP("Select private FDB and a reserved test prefix"); }
  auto database = lfdb::create_database(lfdb::connection_source {std::filesystem::path {config}});
  const auto prefix = std::string {reserved} + "points/" +
    std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "/";
  const auto teardown = make_scope_guard([&] {
    lfdb::erase(database, lfdb::select {prefix, prefix + "z"});
  });
  const auto put = [&](const auto& transaction, const std::string& key) {
    constexpr std::array<std::uint8_t, 1> value {42};
    lfdb::set(transaction, key, lfdb::preencoded(value));
  };
  const auto seed = lfdb::make_transaction(database);
  put(seed, prefix + "a");
  put(seed, prefix + "m");
  REQUIRE(lfdb::commit(seed));
  std::vector<std::string> keys;
  const std::array suffixes {"a", "x", "m"};
  for (auto i = 0; i < 301; ++i) { keys.push_back(prefix + suffixes[i % 3]); }
  auto transaction = lfdb::make_transaction(database);
  auto completed = stdexec::sync_wait(fdbx::get(lfdb::raw, transaction, keys));
  REQUIRE(completed);
  auto rows = std::move(std::get<0>(*completed));
  transaction.reset();
  REQUIRE(keys.size() == rows.size());
  for (auto i = 0uz; i < rows.size(); ++i) {
    CHECK((1 != i % 3) == rows[i].has_value());
    if (rows[i]) { CHECK(42 == rows[i].bytes()->front()); }
  }
  auto empty = stdexec::sync_wait(fdbx::get(lfdb::raw, lfdb::make_transaction(database),
    std::vector<std::string> {}));
  REQUIRE(empty);
  CHECK(std::get<0>(*empty).empty());
  auto reusable = fdbx::get(lfdb::raw, lfdb::make_transaction(database),
    std::vector {prefix + "a"});
  auto first_recipe = reusable;
  auto second_recipe = reusable;
  auto first_copy = stdexec::sync_wait(std::move(first_recipe));
  auto second_copy = stdexec::sync_wait(std::move(second_recipe));
  REQUIRE(first_copy);
  REQUIRE(second_copy);
  CHECK(std::get<0>(*first_copy).front());
  CHECK(std::get<0>(*second_copy).front());
  std::stop_source stopped;
  stopped.request_stop();
  auto canceled = stdexec::sync_wait(stdexec::write_env(fdbx::get(lfdb::raw,
    lfdb::make_transaction(database), keys), stdexec::prop {stdexec::get_stop_token,
      stopped.get_token()}));
  CHECK_FALSE(canceled);
  CHECK_THROWS_AS(stdexec::sync_wait(fdbx::get(lfdb::raw, lfdb::transaction_handle {}, keys)),
    lfdb::libfdb_exception);
  const auto forbidden = std::string(1, static_cast<char>(255)) + "salad-forbidden";
  CHECK_THROWS_AS(stdexec::sync_wait(fdbx::get(lfdb::raw, lfdb::make_transaction(database),
    std::vector {prefix + "a", forbidden, prefix + "m"})), lfdb::libfdb_exception);
  for (const auto mode : {lfdb::read_mode::serializable, lfdb::read_mode::snapshot}) {
    for (const auto requested_writer : {false, true}) {
      lfdb::erase(database, prefix + "x");
      auto first = lfdb::make_transaction(database);
      auto observed = stdexec::sync_wait(fdbx::get(lfdb::raw, first,
        std::vector {prefix + "a", prefix + "x"}, mode));
      REQUIRE(observed);
      CHECK_FALSE(std::get<0>(*observed)[1]);
      const auto writer = lfdb::make_transaction(database);
      put(writer, prefix + (requested_writer ? "x" : "m"));
      REQUIRE(lfdb::commit(writer));
      put(first, prefix + "receipt");
      const auto result = lfdb::commit(first);
      const auto conflicts = requested_writer && lfdb::read_mode::serializable == mode;
      if (!conflicts) { CHECK(result); }
      if (conflicts) {
        REQUIRE_FALSE(result);
        CHECK(lfdb::commit_status::not_committed == result.error().status.commit);
        REQUIRE(std::holds_alternative<lfdb::fdb_error>(result.error().cause));
        CHECK(lfdb::fdb_error_code::not_committed ==
          std::get<lfdb::fdb_error>(result.error().cause).code);
      }
    }
  }
}


int main(int argc, char **argv)
{
  const auto result = Catch::Session().run(argc, argv);
  ceph::libfdb::shutdown_libfdb();
  return result;
}
