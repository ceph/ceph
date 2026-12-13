#ifndef TEST_RGW_SALAD_INDEX_MUTATION_H
 #define TEST_RGW_SALAD_INDEX_MUTATION_H

#include "operation/index_batch.h"
#include "codec/index_mutation.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_predicate.hpp>

#include <atomic>
#include <barrier>
#include <chrono>
#include <thread>

namespace idx = rgw::salad::index;
namespace op = rgw::salad::operation;
namespace data = rgw::salad::data;

namespace {

idx::command put(std::string name, std::string token, const std::uint64_t expected = 0,
  const std::uint64_t size = 10)
{
  idx::value value;
  value.listing.category = rgw::salad::data::object_category::main;
  value.listing.size = size;
  value.listing.accounted_size = size * 2;
  value.listing.etag = token;
  value.payload = "immutable/" + token;
  value.metadata.append("encoded-head-metadata");
  return {.expected_revision = expected, .name = std::move(name), .replacement = std::move(value)};
}

idx::batch make_batch(std::string token, std::vector<idx::command> commands,
  const std::uint64_t generation = 17)
{
  return {.generation = generation, .token = std::move(token), .commands = std::move(commands)};
}

auto has_errno(const int code)
{
  return Catch::Matchers::Predicate<std::system_error>([code](const auto& error) {
    return error.code() == std::error_code {code, std::generic_category()};
  }, "native errno");
}

inline std::string unique_name()
{
  return "salad-native-index-" + std::to_string(
    std::chrono::steady_clock::now().time_since_epoch().count());
}

template <typename Provider>
void qualify(Provider& provider)
{
  provider.initialize(17);
  provider.initialize(17);
  CHECK_THROWS_MATCHES(provider.initialize(18), std::system_error, has_errno(EEXIST));
  const auto initial = make_batch("initial", {put("a", "first"), put("b", "second", 0, 20)});
  CHECK(0 == provider.apply(initial).replayed);
  CHECK(provider.apply(initial).replayed);
  CHECK(1 == provider.read("a").revision);
  REQUIRE(provider.listing("a").has_value());
  CHECK(10 == provider.listing("a")->size);
  CHECK((std::array<std::uint64_t, 4> {2, 30, 60, 8192}) == provider.stats());

  auto conflict = make_batch("conflict", {put("new", "must-abort"), put("a", "stale")});
  CHECK_THROWS_MATCHES(provider.apply(conflict), std::system_error, has_errno(ECANCELED));
  CHECK(0 == provider.read("new").revision);
  CHECK_FALSE(provider.listing("new").has_value());
  CHECK((std::array<std::uint64_t, 4> {2, 30, 60, 8192}) == provider.stats());

  auto changed_replay = initial;
  changed_replay.commands[0].replacement->metadata.append("different");
  CHECK_THROWS_MATCHES(provider.apply(changed_replay), std::system_error, has_errno(EINVAL));
  changed_replay = initial;
  const auto metadata_size = changed_replay.commands[0].replacement->metadata.size();
  changed_replay.commands[0].replacement->metadata.clear();
  changed_replay.commands[0].replacement->metadata.append(std::string(metadata_size, 'y'));
  CHECK_THROWS_MATCHES(provider.apply(changed_replay), std::system_error, has_errno(EINVAL));
  CHECK(1 == provider.read("a").revision);

  const auto replacement = make_batch("overwrite", {put("a", "overwrite", 1, 7)});
  CHECK(0 == provider.apply(replacement).replayed);
  CHECK(1 == provider.apply(replacement).replayed);
  CHECK((std::array<std::uint64_t, 4> {2, 27, 54, 8192}) == provider.stats());

  const auto deletion = make_batch("delete", {{.expected_revision = 2, .name = "a"}});
  CHECK(0 == provider.apply(deletion).replayed);
  CHECK(1 == provider.apply(deletion).replayed);
  CHECK(3 == provider.read("a").revision);
  CHECK_FALSE(provider.read("a").current.has_value());
  CHECK_FALSE(provider.listing("a").has_value());
  CHECK_THROWS_MATCHES(provider.apply(make_batch("old-create", {put("a", "old-create")})),
    std::system_error, has_errno(ECANCELED));
  CHECK((std::array<std::uint64_t, 4> {1, 20, 40, 4096}) == provider.stats());

  CHECK(provider.apply(initial).replayed);
  CHECK(3 == provider.read("a").revision);
  CHECK_FALSE(provider.read("a").current.has_value());
  const auto recreated = make_batch("recreated", {put("a", "recreated", 3, 7)});
  CHECK_FALSE(provider.apply(recreated).replayed);
  CHECK(provider.apply(deletion).replayed);
  REQUIRE(provider.read("a").current.has_value());
  CHECK(4 == provider.read("a").revision);
  CHECK("recreated" == provider.read("a").current->listing.etag);
  CHECK_FALSE(provider.apply(make_batch("delete-recreated", {
    {.expected_revision = 4, .name = "a"}})).replayed);
  CHECK(provider.observe_attempt(initial).has_value());
  CHECK_THROWS_MATCHES(provider.apply(make_batch("initial", {put("different", "reuse")})),
    std::system_error, has_errno(EINVAL));
  CHECK(0 == provider.read("different").revision);
  CHECK_THROWS_MATCHES(provider.prune_receipts(18), std::system_error, has_errno(EINVAL));
  provider.prune_receipts(17);
  CHECK(provider.observe_attempt(initial).has_value());

  // Independent callers race the same logical revision; exactly one may publish:
  std::barrier start {3};
  std::atomic<int> successes = 0;
  std::atomic<int> conflicts = 0;
  std::atomic<int> other_errors = 0;
  auto race = [&](const char* token) {
    start.arrive_and_wait();
    try
     {
      provider.apply(make_batch(token, {put("race", token)}));
      ++successes;
     }
    catch (const std::system_error& error)
     {
      if (error.code() == std::error_code {ECANCELED, std::generic_category()}) {
        ++conflicts;
        return;
      }
      ++other_errors;
     }
    catch (...)
     {
      ++other_errors;
     }
  };
  std::jthread first {race, "race-one"};
  std::jthread second {race, "race-two"};
  start.arrive_and_wait();
  first.join();
  second.join();
  CHECK(1 == successes);
  CHECK(1 == conflicts);
  CHECK(0 == other_errors);
  CHECK(1 == provider.read("race").revision);
  CHECK((std::array<std::uint64_t, 4> {2, 30, 60, 8192}) == provider.stats());

  auto bulk = make_batch("bulk", {});
  for (auto i = 0; i < 64; ++i) {
    bulk.commands.push_back(put("bulk/" + std::to_string(i), "bulk-token-" + std::to_string(i)));
  }
  CHECK(0 == provider.apply(bulk).replayed);
  CHECK(provider.apply(bulk).replayed);
  CHECK((std::array<std::uint64_t, 4> {66, 670, 1340, 270336}) == provider.stats());

  auto unconditional = make_batch("unconditional", {put("b", "unconditional", 0, 20)});
  unconditional.commands[0].expected_revision.reset();
  CHECK(0 == provider.apply(unconditional).replayed);
  CHECK(1 == provider.apply(unconditional).replayed);
  CHECK(2 == provider.read("b").revision);
  unconditional.commands[0].expected_revision = 1;
  CHECK_THROWS_MATCHES(provider.apply(unconditional),
    std::system_error, has_errno(EINVAL));

  provider.fence(17, 18);
  provider.fence(17, 18);
  CHECK_THROWS_MATCHES(provider.apply(bulk), std::system_error, has_errno(ESTALE));
  CHECK_THROWS_MATCHES(provider.fence(17, 19), std::system_error, has_errno(ESTALE));
  auto after_fence = make_batch("initial", {put("after-fence", "new-generation")}, 18);
  CHECK_FALSE(provider.apply(after_fence).replayed);
  CHECK((std::array<std::uint64_t, 4> {67, 680, 1360, 274432}) == provider.stats());
  auto reused_generation = make_batch("unconditional", {put("b", "epoch-reuse", 0, 20)}, 18);
  reused_generation.commands[0].expected_revision.reset();
  CHECK_FALSE(provider.apply(reused_generation).replayed);
  CHECK(3 == provider.read("b").revision);
  CHECK(provider.observe_attempt(initial).has_value());
  provider.prune_receipts(18);
  CHECK_FALSE(provider.observe_attempt(initial).has_value());
  CHECK_FALSE(provider.observe_attempt(bulk).has_value());
  CHECK(provider.observe_attempt(after_fence).has_value());
  CHECK_THROWS_MATCHES(provider.apply(initial), std::system_error, has_errno(ESTALE));
  CHECK_THROWS_MATCHES(provider.prune_receipts(19), std::system_error, has_errno(EINVAL));
  CHECK(5 == provider.read("a").revision);
  CHECK_FALSE(provider.read("a").current.has_value());

  const auto totals = provider.stats();
  const auto missing = make_batch("missing-delete", {{.name = "missing-delete"}}, 18);
  CHECK_FALSE(provider.apply(missing).replayed);
  CHECK(provider.apply(missing).replayed);
  CHECK(1 == provider.read("missing-delete").revision);
  CHECK_FALSE(provider.read("missing-delete").current.has_value());
  CHECK_FALSE(provider.listing("missing-delete").has_value());
  CHECK_THROWS_MATCHES(provider.apply(make_batch("missing-create", {
    put("missing-delete", "missing-create")}, 18)), std::system_error, has_errno(ECANCELED));
  CHECK(totals == provider.stats());

  for (auto revision = 0u; revision < 5; ++revision) {
    auto command = put("metadata", "metadata-" + std::to_string(revision), revision);
    command.replacement->metadata.clear();
    if (revision != 3) {
      command.replacement->metadata.append(std::string(16'384, revision < 2 ? 'a' : 'b'));
    }
    const auto expected = command.replacement->metadata;
    const auto update = make_batch("metadata-" + std::to_string(revision), {command}, 18);
    CHECK_FALSE(provider.apply(update).replayed);
    CHECK(provider.apply(update).replayed);
    REQUIRE(provider.read("metadata").current.has_value());
    CHECK(provider.read("metadata").current->metadata == expected);
    CHECK(revision + 1 == provider.read("metadata").revision);
  }
  CHECK_FALSE(provider.apply(make_batch("metadata-delete", {
    {.expected_revision = 5, .name = "metadata"}}, 18)).replayed);
  CHECK_FALSE(provider.read("metadata").current.has_value());
  CHECK(totals == provider.stats());

  CHECK_FALSE(provider.apply(make_batch("metadata-race-seed", {
    put("metadata-race", "metadata-race-seed")}, 18)).replayed);
  std::atomic<int> failed = 0;
  std::vector<std::jthread> writers;
  for (auto worker = 0; worker < 8; ++worker) {
    writers.emplace_back([&, worker] {
      try
       {
        for (auto sequence = 0; sequence < 8; ++sequence) {
          const auto token = "metadata-race-" + std::to_string(worker) + "-" +
            std::to_string(sequence);
          auto command = put("metadata-race", token);
          command.expected_revision.reset();
          command.replacement->metadata.clear();
          command.replacement->metadata.append(token);
          provider.apply(make_batch(token, {std::move(command)}, 18));
        }
       }
      catch (...)
       {
        ++failed;
       }
    });
  }
  writers.clear();
  REQUIRE(0 == failed);
  const auto winner = provider.read("metadata-race");
  REQUIRE(winner.current.has_value());
  CHECK(65 == winner.revision);
  CHECK("immutable/" + winner.token == winner.current->payload);
  CHECK(winner.token == winner.current->listing.etag);
  CHECK(winner.token == winner.current->metadata);
  CHECK_FALSE(provider.apply(make_batch("metadata-race-delete", {
    {.expected_revision = 65, .name = "metadata-race"}}, 18)).replayed);
  CHECK(totals == provider.stats());
}

} // anonymous namespace


#endif // TEST_RGW_SALAD_INDEX_MUTATION_H
