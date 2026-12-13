#include "salad/integration/rados_payload.h"
#include "operation/index_batch.h"
#include "include/scope_guard.h"

#include <catch2/catch_test_macros.hpp>

#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <future>
#include <string>
#include <utility>
#include <vector>

namespace p = rgw::salad::payload;
namespace op = rgw::salad::operation;
namespace idx = rgw::salad::index;
namespace integration = rgw::salad::integration;

namespace {

std::atomic<bool> lose_ack = false;

} // anonymous namespace

extern "C" int SALAD_PAYLOAD_RETURN_REAL(librados::AioCompletion*);

extern "C" int SALAD_PAYLOAD_RETURN_WRAPPER(librados::AioCompletion *completion)
{
  const auto result = SALAD_PAYLOAD_RETURN_REAL(completion);
  if (0 <= result && lose_ack.exchange(false)) {
    return -ETIMEDOUT;
  }

  return result;
}

TEST_CASE("Sealed RADOS payloads retain identity and creator completion", "[.live][salad][payload][rados]")
{
  const auto config = std::getenv("SALAD_INDEX_RADOS_CONF");
  const auto pool_name = std::getenv("SALAD_INDEX_RADOS_POOL");
  if (!config || !pool_name) {
    SKIP("Select a disposable RADOS configuration and existing pool");
  }
  librados::Rados cluster;
  REQUIRE(0 == cluster.init(nullptr));
  REQUIRE(0 == cluster.conf_read_file(config));
  const char *arguments[] {"--no-mon-config"};
  REQUIRE(0 == cluster.conf_parse_argv(1, arguments));
  REQUIRE(0 == cluster.connect());
  librados::IoCtx pool;
  REQUIRE(0 == cluster.ioctx_create(pool_name, pool));
  const auto original_namespace = pool.get_namespace();
  const auto scope = "salad-direct-v1/qualification-" + std::to_string(
    std::chrono::steady_clock::now().time_since_epoch().count());
  integration::rados_payload store {pool, scope};
  CHECK(original_namespace == pool.get_namespace());
  librados::IoCtx inspection;
  inspection.dup(pool);
  inspection.set_namespace(scope);
  std::vector<std::string> objects;
  const auto cleanup = make_scope_guard([&] {
    for (const auto& object : objects) {
      const auto status = inspection.remove(object);
      CHECK((0 == status || -ENOENT == status));
    }
  });
  const auto intent_for = [](const p::reference& body) {
    return p::intent {.generation = 17, .token = body.object, .name = "logical-object",
      .fingerprint = idx::fingerprint_bytes(body.object), .body = body};
  };
  const auto qualify = [&](const optional_yield y, const std::string& suffix) {
    const auto object = "body/" + suffix;
    objects.push_back(object);
    auto body = store.prepare(object, std::string {"a\0b", 3});
    const auto reference = body.description();
    const auto request = intent_for(reference);
    const auto claimed = p::claim({}, false);
    REQUIRE(claimed);
    const auto blocked = store.remove({request, *claimed}, y);
    REQUIRE_FALSE(blocked);
    CHECK(op::mutation_failure_kind::not_committed == blocked.error().kind);

    const auto created = store.create(std::move(body), p::preparation::fresh, y);
    REQUIRE(created);
    CHECK(0 < created->version);
    const auto content = store.read(reference, y);
    REQUIRE(content);
    CHECK(std::string("a\0b", 3) == *content);

    auto duplicate = store.prepare(object, "replacement");
    const auto rejected = store.create(std::move(duplicate), p::preparation::fresh, y);
    REQUIRE_FALSE(rejected);
    CHECK(-EEXIST == rejected.error().code);
    CHECK(op::mutation_failure_kind::not_committed == rejected.error().kind);
    CHECK(*content == *store.read(reference, y));

    auto forged = reference;
    forged.digest[0] ^= 1;
    CHECK(-ESTALE == store.read(forged, y).error());
    forged = reference;
    forged.ns += "-other";
    CHECK(-EINVAL == store.read(forged, y).error());

    const auto completed_claim = p::finish_creation(request, *claimed, *created);
    REQUIRE(completed_claim);
    CHECK(store.remove({request, *completed_claim}, y));
    CHECK(store.remove({request, *completed_claim}, y));
    CHECK(-ENOENT == store.read(reference, y).error());

    auto replay = store.prepare(object, "replacement");
    CHECK_FALSE(store.create(std::move(replay), p::preparation::existing, y));
    CHECK(-ENOENT == store.read(reference, y).error());
  };
  qualify(null_yield, "synchronous");
  boost::asio::io_context context;
  std::exception_ptr failure;
  boost::asio::spawn(context, [&](boost::asio::yield_context yield) {
    qualify(optional_yield {yield}, "yielding");
  }, [&](std::exception_ptr error) { failure = error; });
  context.run();
  if (failure) {
    std::rethrow_exception(failure);
  }

  auto uncertain = store.prepare("body/uncertain", "written-before-lost-reply");
  const auto uncertain_ref = uncertain.description();
  objects.push_back(uncertain_ref.object);
  lose_ack = true;
  const auto unknown = store.create(std::move(uncertain), p::preparation::fresh);
  REQUIRE_FALSE(unknown);
  CHECK(-ETIMEDOUT == unknown.error().code);
  CHECK(op::mutation_failure_kind::indeterminate == unknown.error().kind);
  REQUIRE(store.read(uncertain_ref));
  const auto unknown_claim = p::claim({}, false);
  REQUIRE(unknown_claim);
  CHECK_FALSE(store.remove({intent_for(uncertain_ref), *unknown_claim}));

  auto corrupt = store.prepare("body/corrupt", "original");
  const auto corrupt_ref = corrupt.description();
  objects.push_back(corrupt_ref.object);
  REQUIRE(store.create(std::move(corrupt), p::preparation::fresh));
  ceph::buffer::list altered;
  altered.append("modified", 8);
  REQUIRE(0 <= inspection.write_full(corrupt_ref.object, altered));
  CHECK(-EIO == store.read(corrupt_ref).error());

  auto first_body = store.prepare("body/concurrent-first", "first");
  auto second_body = store.prepare("body/concurrent-second", "second");
  objects.push_back(first_body.description().object);
  objects.push_back(second_body.description().object);
  auto first = std::async(std::launch::async, [&store, body = std::move(first_body)]() mutable {
    return store.create(std::move(body), p::preparation::fresh);
  });
  auto second = std::async(std::launch::async, [&store, body = std::move(second_body)]() mutable {
    return store.create(std::move(body), p::preparation::fresh);
  });
  for (auto *pending : {&first, &second}) {
    const auto receipt = pending->get();
    REQUIRE(receipt);
    librados::ObjectReadOperation guarded;
    guarded.assert_version(receipt->version);
    ceph::buffer::list ignored;
    CHECK(0 == inspection.operate(receipt->body.object, &guarded, &ignored));
  }
}
