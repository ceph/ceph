#include "salad/integration/rados_publication.h"
#include "salad/integration/rados_payload.h"
#include "publication_test.h"
#include "include/scope_guard.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <utility>

namespace integration = rgw::salad::integration;
namespace pub = rgw::salad::publication;
namespace p = rgw::salad::payload;
namespace op = rgw::salad::operation;
namespace idx = rgw::salad::index;

namespace {

std::atomic<bool> lose_ack = false;

template <typename T>
T take(op::mutation_result<T> result)
{
  idx::require_success(result ? 0 : result.error().code);
  if constexpr (!std::same_as<T, void>) { return std::move(*result); }
}

struct adapter final
{
  integration::rados_publication& native;

  optional_yield y;

  void initialize(const pub::descriptor& value) { take(native.initialize(value, y)); }
  void retire(const pub::descriptor& value) { take(native.retire(value, y)); }
  auto statistics(const pub::descriptor& value)
  {
    auto result = native.read_statistics(value, y);
    idx::require_success(result ? 0 : result.error());
    return *result;
  }
  auto page(const pub::descriptor& value)
  {
    auto result = native.read_page({.limit = 1000}, value, y);
    idx::require_success(result ? 0 : result.error());
    return std::move(*result);
  }

  pub::reply prepare(const pub::prepared& value)
  {
    auto result = take(native.prepare(value, y));
    idx::require_success(result.status);
    return result;
  }
  pub::reply publish(const pub::prepared& value, const p::creation_receipt& created)
  { return take(native.publish(value, created, y)); }
  pub::reply update(const pub::prepared_metadata& value)
  { return take(native.update(value, y)); }
  pub::reply erase(const pub::prepared& value) { return take(native.erase(value, y)); }
  pub::erase_reply erase(const pub::prepared_erase& value) { return take(native.erase(value, y)); }
  p::collection_claim claim(const p::intent& value) { return take(native.claim(value, y)); }
  idx::cell read(std::string name)
  {
    auto result = native.read(name, y);
    idx::require_success(result ? 0 : result.error());
    return std::move(*result);
  }

};

} // anonymous namespace

extern "C" int SALAD_PUBLICATION_RETURN_REAL(librados::AioCompletion*);

extern "C" int SALAD_PUBLICATION_RETURN_WRAPPER(librados::AioCompletion *completion)
{
  const auto result = SALAD_PUBLICATION_RETURN_REAL(completion);
  if (0 <= result && lose_ack.exchange(false)) { return -ETIMEDOUT; }

  return result;
}

TEST_CASE("RADOS atomic publication owns real sealed payloads", "[.live][salad][publication][rados]")
{
  const auto config = std::getenv("SALAD_INDEX_RADOS_CONF");
  const auto pool_name = std::getenv("SALAD_INDEX_RADOS_POOL");
  if (!config || !pool_name) { SKIP("Select a disposable native cluster and existing pool"); }
  librados::Rados cluster;
  REQUIRE(0 == cluster.init(nullptr));
  REQUIRE(0 == cluster.conf_read_file(config));
  const char *arguments[] {"--no-mon-config"};
  REQUIRE(0 == cluster.conf_parse_argv(1, arguments));
  REQUIRE(0 == cluster.connect());
  librados::IoCtx pool;
  REQUIRE(0 == cluster.ioctx_create(pool_name, pool));
  const auto unique = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  const auto run = [&](const optional_yield y, const std::string& suffix) {
    const auto catalog = "qualification-" + unique + suffix;
    const pub::descriptor scope {17, pool.get_id(), "salad-direct-v1/" + catalog};
    integration::rados_publication native {pool, catalog};
    CHECK(-ENOENT == native.verify(scope, y).error());
    integration::rados_payload bodies {pool, scope.ns};
    adapter store {native, y};
    std::vector<std::string> objects;
    librados::IoCtx cleanup;
    cleanup.dup(pool);
    const auto teardown = make_scope_guard([&] {
      cleanup.set_namespace(scope.ns);
      for (const auto& object : objects) { cleanup.remove(object); }
      cleanup.set_namespace("salad-direct-catalog-v1");
      cleanup.remove("catalog/" + catalog);
      cleanup.remove("catalog/" + catalog + "-unowned");
    });
    cleanup.set_namespace("salad-direct-catalog-v1");
    librados::ObjectWriteOperation existing;
    existing.create(true);
    ceph::buffer::list marker;
    marker.append("unowned", 7);
    existing.setxattr("owner", marker);
    REQUIRE(0 == cleanup.operate("catalog/" + catalog + "-unowned", &existing));
    integration::rados_publication unowned {pool, catalog + "-unowned"};
    const auto rejected_adoption = unowned.initialize(scope, y);
    REQUIRE_FALSE(rejected_adoption);
    CHECK(-EEXIST == rejected_adoption.error().code);

    const auto create = [&](const p::intent& intent) {
      objects.push_back(intent.body.object);
      auto body = bodies.prepare(intent.body.object, "content");
      CHECK(body.description() == intent.body);
      const auto created = take(bodies.create(std::move(body), p::preparation::fresh, y));
      CHECK("content" == *bodies.read(intent.body, y));
      return created;
    };
    const auto remove = [&](const p::collection_claim& claimed) {
      take(bodies.remove(claimed, y));
      CHECK(-ENOENT == bodies.read(claimed.request.body, y).error());
    };
    publication_test::qualify(store, scope, create, remove);
    CHECK(native.verify(scope, y));
    CHECK(native.read("logical", y, &scope));
    auto changed_scope = scope;
    changed_scope.generation += 1;
    CHECK(-ESTALE == native.verify(changed_scope, y).error());
    CHECK(-ESTALE == native.read("logical", y, &changed_scope).error());
    changed_scope = scope;
    ++changed_scope.pool;
    CHECK(-ESTALE == native.read("logical", y, &changed_scope).error());
    changed_scope = scope;
    changed_scope.ns += "other";
    CHECK(-ESTALE == native.read("logical", y, &changed_scope).error());
    adapter concurrent {native, null_yield};
    publication_test::race(concurrent, scope, create, remove);
    publication_test::metadata_race(concurrent, scope, create, remove);
    publication_test::bulk(store, scope, create, remove);
    publication_test::bulk_race(concurrent, scope, create, remove);
    const pub::prepared_erase lost {{scope.generation, "bulk-lost-ack", {{"bulk/absent", {}}}}};
    lose_ack = true;
    const auto lost_reply = native.erase(lost);
    REQUIRE_FALSE(lost_reply);
    CHECK(op::mutation_failure_kind::indeterminate == lost_reply.error().kind);
    CHECK(store.erase(lost).replayed);

    // Losing the client reply after real atomic metadata commit needs reconciliation:
    const auto previous = store.read("logical").revision;
    const auto uncertain = publication_test::put(scope, "unknown", "unknown", previous);
    REQUIRE(store.prepare(uncertain).fresh);
    objects.push_back(uncertain.intent()->body.object);
    auto bytes = bodies.prepare(uncertain.intent()->body.object, "content");
    const auto created = take(bodies.create(std::move(bytes), p::preparation::fresh, y));
    // The synchronous native completion edge supplies the deterministic fault hook:
    lose_ack = true;
    const auto unknown = native.publish(uncertain, created);
    REQUIRE_FALSE(unknown);
    CHECK(op::mutation_failure_kind::indeterminate == unknown.error().kind);
    const auto reconciled = store.publish(uncertain, created);
    CHECK(reconciled.replayed);
    CHECK(1 + previous == reconciled.revision);
    CHECK("unknown" == store.read("logical").token);
    publication_test::retirement(store, scope, create, remove);
  };
  run(null_yield, "sync");
  boost::asio::io_context context;
  std::exception_ptr failure;
  boost::asio::spawn(context, [&](boost::asio::yield_context yield) {
    run(optional_yield {yield}, "yield");
  }, [&](std::exception_ptr error) { failure = error; });
  context.run();
  if (failure) { std::rethrow_exception(failure); }
}
