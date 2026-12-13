// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_predicate.hpp>

#include "keyspace/catalog_authority.h"
#include "operation/catalog_binding_cache.h"
#include "operation/catalog_placement.h"
#include "operation/catalog_authority_service.h"
#include "operation/catalog_source_revision.h"
#include "render/catalog_authority_io.h"

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <format>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <variant>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

using rados_binding = operation::catalog_authority_binding<
  operation::rados_catalog_store>;
using foundationdb_binding = operation::catalog_authority_binding<
  operation::foundationdb_catalog_store>;

struct memory_catalog_store final {
  static constexpr std::string_view id = "memory";
};

struct duplicate_memory_catalog_store final {
  static constexpr std::string_view id = "memory";
};

struct invalid_catalog_store final {
  static constexpr std::string_view id = "Not Canonical";
};

static_assert(operation::catalog_store<operation::rados_catalog_store>);
static_assert(operation::catalog_store<
              operation::foundationdb_catalog_store>);
static_assert(operation::catalog_store<memory_catalog_store>);
static_assert(!operation::catalog_store<invalid_catalog_store>);
static_assert(!operation::catalog_store_set<
                memory_catalog_store,
                duplicate_memory_catalog_store>::has_unique_ids());
static_assert(!operation::catalog_store<int>);
static_assert(!std::same_as<rados_binding, foundationdb_binding>);
static_assert(std::is_copy_constructible_v<
              operation::validated::catalog_authority>);
static_assert(!std::is_move_constructible_v<
              operation::validated::catalog_authority>);
static_assert(datum::serializable<operation::catalog_store_id> &&
              render::displayable<operation::catalog_store_id>);
static_assert(datum::serializable<operation::catalog_authority_generation> &&
              render::displayable<operation::catalog_authority_generation>);
static_assert(datum::serializable<operation::catalog_transition_identity> &&
              render::displayable<operation::catalog_transition_identity>);
static_assert(datum::serializable<operation::catalog_execution_epoch> &&
              render::displayable<operation::catalog_execution_epoch>);
static_assert(datum::serializable<operation::catalog_revision> &&
              render::displayable<operation::catalog_revision>);
static_assert(render::displayable<operation::catalog_binding_hint>);
static_assert(!datum::serializable<operation::catalog_binding_hint>);
static_assert(render::displayable<operation::catalog_mutation_progress>);
static_assert(!datum::serializable<operation::catalog_mutation_progress>);
static_assert(datum::serializable<operation::catalog_authority_transition> &&
              render::displayable<operation::catalog_authority_transition>);
static_assert(datum::serializable<operation::prepared_catalog_generation> &&
              render::displayable<operation::prepared_catalog_generation>);
static_assert(datum::serializable<operation::stable_catalog_authority> &&
              render::displayable<operation::stable_catalog_authority>);
static_assert(datum::serializable<operation::copying_catalog_authority> &&
              render::displayable<operation::copying_catalog_authority>);
static_assert(datum::serializable<operation::fenced_catalog_authority> &&
              render::displayable<operation::fenced_catalog_authority>);
static_assert(datum::serializable<operation::activating_catalog_authority> &&
              render::displayable<operation::activating_catalog_authority>);
static_assert(datum::serializable<operation::quarantined_catalog_authority> &&
              render::displayable<operation::quarantined_catalog_authority>);
static_assert(datum::serializable<operation::catalog_authority_record> &&
              render::displayable<operation::catalog_authority_record>);
static_assert(datum::serializable<
                operation::catalog_backend_generation<
                  operation::rados_catalog_store>> &&
              render::displayable<
                operation::catalog_backend_generation<
                  operation::rados_catalog_store>>);
static_assert(render::displayable<operation::catalog_authority_status>);
static_assert(render::displayable<operation::catalog_binding_failure>);
static_assert(render::displayable<operation::validated::catalog_authority>);
static_assert(!datum::serializable<operation::validated::catalog_authority>);
static_assert(render::displayable<operation::catalog_authority_observation>);
template <operation::catalog_store SourceT = operation::rados_catalog_store,
          operation::catalog_store TargetT =
            operation::foundationdb_catalog_store>
constexpr operation::catalog_authority_transition authority_transition(
  const std::uint64_t identity,
  const std::uint64_t source_generation)
{
  return {
    .identity = {identity},
    .source_store = operation::catalog_store_id_for<SourceT>(),
    .target_store = operation::catalog_store_id_for<TargetT>(),
    .source_generation = {source_generation},
    .target_generation = {1 + source_generation}
  };
}

template <operation::catalog_store StoreT>
constexpr operation::stable_catalog_authority stable_authority(
  const std::uint64_t generation,
  const std::uint64_t last_transition)
{
  return {
    .store = operation::catalog_store_id_for<StoreT>(),
    .generation = {generation},
    .last_transition = {last_transition}
  };
}

template <operation::catalog_store StoreT>
constexpr operation::catalog_operation_binding operation_binding(
  const std::uint64_t generation)
{
  return {
    .store = operation::catalog_store_id_for<StoreT>(),
    .generation = {generation}
  };
}

static_assert([] {
  const auto capture = operation::catalog_source_capture_for(
    {
      .cluster_fsid = "cluster-a",
      .zone_id = "zone-a"
    },
    {
      .name = "photos",
      .instance = "bucket-instance"
    },
    authority_transition(49, 41));

  return "catalog-source-49-41-42" == capture.name;
}());

static_assert([] {
  operation::quarantined_catalog_authority authority {
    .previous = operation::copying_catalog_authority {
      .transition = authority_transition<
        operation::foundationdb_catalog_store,
        operation::rados_catalog_store>(49, 41)
    },
    .reason = "source changed"
  };

  const auto status = operation::catalog_authority_detail::status_for(
    authority);

  return operation::catalog_authority_phase::quarantined == status.phase &&
         "source changed" == status.quarantine_reason;
}());

operation::catalog_revision authority_revision(
  std::initializer_list<std::uint8_t> bytes)
{
  return {std::string {std::begin(bytes), std::end(bytes)}};
}

operation::prepared_catalog_generation prepared_generation(
  const std::uint64_t source_generation,
  const std::uint64_t transition = 0)
{
  return {
    .transition = {
      transition ? transition : 1 + source_generation
    },
    .generation = {1 + source_generation},
    .source_revision = authority_revision({0x01, 0x23, 0x45, 0x67})
  };
}

TEST_CASE("catalog authority values have one safe diagnostic display")
{
  const operation::catalog_authority_record authority {
    .state = operation::copying_catalog_authority {
      .transition = authority_transition(7, 3),
      .copied_revision = authority_revision({0x00, 0xFF})
    }
  };
  const auto standard = std::format("{}", authority);

  CHECK(standard == fmt::format("{}", authority));
  CHECK(std::string::npos != standard.find("copying_catalog_authority{"));
  CHECK(std::string::npos != standard.find("bytes=\"\\x00\\xFF\""));

  const operation::catalog_authority_storage_value stored {
    .bytes = datum::to_bytes(authority),
    .object_version = 42
  };
  const auto storage = fmt::format("{}", stored);

  CHECK(std::string::npos != storage.find("bytes=<redacted:"));
  CHECK(std::string::npos != storage.find("object_version=42"));
  CHECK("quarantined" == fmt::format(
    "{}", operation::catalog_binding_failure::quarantined));

  const auto hint = operation::catalog_binding_hint {
    .binding = {
      .store = {"foundationdb"},
      .generation = {7}
    },
    .authority_version = 42,
    .projection_revision = operation::catalog_revision {"revision-9"}
  };
  const auto displayed_hint = fmt::format("{}", hint);

  CHECK(std::string::npos != displayed_hint.find(
          "store=catalog_store_id{value=\"foundationdb\"}"));
  CHECK(std::string::npos != displayed_hint.find("authority_version=42"));

  CHECK(std::string::npos != fmt::format(
          "{}", operation::catalog_mutation_progress {
            .capture = "capture-3",
            .applied_through = {19}
          }).find("applied_through=metadata_source_event_position{value=19}"));

  const operation::catalog_authority_observation observation {
    .authority = operation::validated::catalog_authority::from(authority),
    .object_version = 42
  };

  CHECK(std::string::npos != fmt::format("{}", observation).find(
    "authority=catalog_authority_record{"));

}

struct memory_authority_storage final {
  std::optional<operation::catalog_authority_storage_value> stored;
  std::optional<operation::catalog_authority_record> concurrent_commit;
  operation::catalog_execution_epoch execution {73};
  std::size_t conflicts = 0;
  std::size_t commits = 0;
  bool unavailable = false;

  operation::catalog_execution_epoch execution_epoch() const noexcept
  {
    return execution;
  }

  auto read_catalog_authority()
    -> std::optional<operation::catalog_authority_storage_value>
  {
    if (unavailable) {
      throw std::system_error {
        std::make_error_code(std::errc::io_error),
        "catalog authority storage is unavailable"
      };
    }

    return stored;
  }

  auto commit_catalog_authority(
    const std::optional<std::uint64_t> expected_version,
    const operation::validated::catalog_authority& authority)
    -> std::optional<std::uint64_t>
  {
    if (unavailable) {
      throw std::system_error {
        std::make_error_code(std::errc::io_error),
        "catalog authority storage is unavailable"
      };
    }

    if (0 < conflicts) {
      --conflicts;

      if (concurrent_commit) {
        const auto next_version = 1 + stored.transform([](const auto& value) {
          return value.object_version;
        }).value_or(0);
        stored = operation::catalog_authority_storage_value {
          .bytes = datum::to_bytes(*concurrent_commit),
          .object_version = next_version
        };
        concurrent_commit.reset();
      }

      return std::nullopt;
    }

    const auto current_version = stored.transform([](const auto& value) {
      return value.object_version;
    });

    if (expected_version != current_version) {
      return std::nullopt;
    }

    const auto next_version = 1 + current_version.value_or(0);
    stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(authority.get()),
      .object_version = next_version
    };
    ++commits;

    return next_version;
  }
};

static_assert(operation::writable_catalog_authority_storage<
              memory_authority_storage>);

template <operation::catalog_store TargetT,
          operation::catalog_store SourceT = std::conditional_t<
            std::same_as<TargetT, operation::rados_catalog_store>,
            operation::foundationdb_catalog_store,
            operation::rados_catalog_store>>
struct memory_catalog_migration final {
  using source_type = SourceT;
  using target_type = TargetT;

  std::optional<operation::catalog_revision> copied;
  std::optional<operation::catalog_revision> drained_revision;
  std::optional<operation::catalog_authority_generation> resumed_generation;
  bool wrong_preparation = false;
  bool disable_failure = false;
  std::vector<std::string> calls;
  std::vector<operation::catalog_execution_epoch> executions;

  void record(
    std::string call,
    const operation::catalog_execution_epoch execution)
  {
    calls.emplace_back(std::move(call));
    executions.emplace_back(execution);
  }

  auto copy_target(
    const operation::catalog_authority_transition&,
    const operation::catalog_execution_epoch execution,
    const std::stop_token) -> std::optional<operation::catalog_revision>
  {
    record("copy", execution);

    return copied;
  }

  auto drain_quiesced_source(
    const operation::catalog_authority_transition&,
    const operation::catalog_execution_epoch execution,
    const std::stop_token) -> std::optional<operation::catalog_revision>
  {
    record("drain", execution);

    return drained_revision;
  }

  operation::prepared_catalog_generation prepare_target(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision,
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    record("prepare", execution);

    return {
      .transition = transition.identity,
      .generation = {
        transition.target_generation.value + wrong_preparation
      },
      .source_revision = revision
    };
  }

  void disable_source(
    const operation::catalog_authority_transition&,
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    record("disable", execution);
  }

  void disable_sinks(
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    record("disable sinks", execution);

    if (disable_failure) {
      throw std::runtime_error {"cannot disable sinks"};
    }
  }

  void restore_source(
    const operation::catalog_authority_transition&,
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    record("restore", execution);
  }

  void activate_target(
    const operation::catalog_authority_transition&,
    const operation::prepared_catalog_generation&,
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    record("activate", execution);
  }

  void resume(
    const auto& binding,
    const operation::catalog_transition_identity,
    const operation::catalog_execution_epoch execution,
    const std::stop_token)
  {
    resumed_generation = binding.generation;
    record("resume", execution);
  }
};

static_assert(operation::catalog_authority_migration<
              memory_catalog_migration<
                operation::foundationdb_catalog_store>>);
static_assert(!operation::catalog_authority_migration<
              memory_catalog_migration<memory_catalog_store,
                                       duplicate_memory_catalog_store>>);

TEST_CASE("catalog authority legal states survive durable round trips")
{
  const auto prepared_for_foundationdb = prepared_generation(0);
  const auto prepared_for_rados = prepared_generation(1);
  const std::vector<operation::catalog_authority_record> records {
    {
      .state = stable_authority<operation::rados_catalog_store>(0, 0)
    },
    {
      .state = operation::copying_catalog_authority {
        .transition = authority_transition(1, 0)
      }
    },
    {
      .state = operation::fenced_catalog_authority {
        authority_transition(1, 0),
        prepared_for_foundationdb
      }
    },
    {
      .state = operation::activating_catalog_authority {
        authority_transition(1, 0),
        prepared_for_foundationdb
      }
    },
    {
      .state = stable_authority<
        operation::foundationdb_catalog_store>(1, 1)
    },
    {
      .state = operation::copying_catalog_authority {
        .transition = authority_transition<
          operation::foundationdb_catalog_store,
          operation::rados_catalog_store>(2, 1),
        .copied_revision = authority_revision({0xAA, 0xBB})
      }
    },
    {
      .state = operation::fenced_catalog_authority {
        authority_transition<operation::foundationdb_catalog_store,
                             operation::rados_catalog_store>(2, 1),
        prepared_for_rados
      }
    },
    {
      .state = operation::activating_catalog_authority {
        authority_transition<operation::foundationdb_catalog_store,
                             operation::rados_catalog_store>(2, 1),
        prepared_for_rados
      }
    },
    {
      .state = operation::quarantined_catalog_authority {
        .previous = operation::copying_catalog_authority {
          .transition = authority_transition<
            operation::foundationdb_catalog_store,
            operation::rados_catalog_store>(2, 1),
          .copied_revision = authority_revision({0xAA, 0xBB})
        },
        .reason = "target preparation contradicts its control record"
      }
    }
  };

  for (const auto& record : records) {
    operation::validate_catalog_authority_record(record);

    const auto bytes = datum::to_bytes(record);
    const auto decoded =
      datum::from_bytes<operation::catalog_authority_record>(bytes);

    CHECK(record == decoded);
    operation::validate_catalog_authority_record(decoded);
  }
}

TEST_CASE("catalog authority rejects superseded experimental schemas")
{
  for (const auto schema : std::array<std::uint8_t, 2> {2, 3}) {
    auto bytes = datum::to_bytes(operation::catalog_authority_record {});
    bytes[0] = schema;
    CHECK_THROWS_AS(operation::decode_catalog_authority_record(bytes),
                    std::invalid_argument);
  }

  auto prepared = datum::to_bytes(prepared_generation(7));
  prepared[0] = 2;
  CHECK_THROWS_AS(operation::decode_prepared_catalog_generation(prepared),
                  std::invalid_argument);
}

TEST_CASE("catalog authority decoding admits one immutable validated record")
{
  operation::catalog_authority_record record {
    .state = stable_authority<operation::foundationdb_catalog_store>(7, 7)
  };
  const auto decoded = operation::decode_catalog_authority_record(datum::to_bytes(record));
  static_assert(std::same_as<std::remove_cvref_t<decltype(decoded)>,
                            operation::validated::catalog_authority>);
  CHECK(record == decoded.get());

  std::get<operation::stable_catalog_authority>(record.state).last_transition.value = 6;
  CHECK_THROWS_AS(operation::decode_catalog_authority_record(datum::to_bytes(record)),
                  std::invalid_argument);
}

TEST_CASE("catalog store dispatch admits a third registered backend")
{
  using stores = operation::catalog_store_set<
    operation::rados_catalog_store,
    operation::foundationdb_catalog_store,
    memory_catalog_store>;

  static_assert(stores::has_unique_ids());

  const auto binding = operation_binding<memory_catalog_store>(17);
  const auto selected = stores::dispatch(binding, [](const auto typed) {
    using store_type = typename decltype(typed)::store_type;

    return std::pair {
      operation::catalog_store_name<store_type>(), typed.generation.value
    };
  });

  CHECK("memory" == selected.first);
  CHECK(17 == selected.second);

  const operation::catalog_operation_binding unknown {
    .store = {.value = "unknown"},
    .generation = {17}
  };
  CHECK_FALSE(stores::contains(unknown.store));
  CHECK_THROWS_MATCHES(
    stores::dispatch(unknown, [](const auto) { return 0; }),
    std::system_error,
    Catch::Matchers::Predicate<std::system_error>([](const auto& error) {
      return std::make_error_code(std::errc::not_supported) == error.code();
    }));

  const operation::catalog_authority_record unknown_authority {
    .state = operation::stable_catalog_authority {
      .store = {.value = "unknown"},
      .generation = {17},
      .last_transition = {17}
    }
  };
  const auto decoded = operation::decode_catalog_authority_record(
    datum::to_bytes(unknown_authority));
  const auto unknown_selected = operation::catalog_operation_binding_for(decoded);

  REQUIRE(unknown_selected);
  CHECK("unknown" == unknown_selected->store.value);
  CHECK_FALSE(stores::contains(unknown_selected->store));
}

TEST_CASE("validated catalog authority severs mutable aliases")
{
  const auto expected_revision = std::string(128, 'r');
  const auto expected_reason = std::string(256, 'q');
  operation::catalog_authority_record record {
    .state = operation::quarantined_catalog_authority {
      .previous = operation::copying_catalog_authority {
        .transition = authority_transition<
          operation::foundationdb_catalog_store,
          operation::rados_catalog_store>(2, 1),
        .copied_revision = operation::catalog_revision {
          .bytes = expected_revision
        }
      },
      .reason = expected_reason
    }
  };
  const auto authority = operation::validated::catalog_authority::from(record);

  auto& quarantine = std::get<operation::quarantined_catalog_authority>(
    record.state);
  auto& copying = std::get<operation::copying_catalog_authority>(
    quarantine.previous);
  copying.copied_revision->bytes = "altered";
  quarantine.reason = "altered";

  const auto& admitted = std::get<operation::quarantined_catalog_authority>(
    authority.get().state);
  const auto& admitted_copy =
    std::get<operation::copying_catalog_authority>(admitted.previous);

  REQUIRE(admitted_copy.copied_revision);
  CHECK(expected_revision == admitted_copy.copied_revision->bytes);
  CHECK(expected_reason == admitted.reason);
}

TEST_CASE("absent authority retains the unenrolled RADOS default")
{
  memory_authority_storage storage;
  const auto observed = operation::observe_catalog_authority(storage);
  const auto status = operation::status_for(observed);
  const auto binding =
    operation::catalog_operation_binding_for(observed.authority);

  CHECK_FALSE(observed.enrolled());
  CHECK_FALSE(observed.object_version);
  CHECK_FALSE(status.enrolled());
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("rados" == status.effective_store);
  CHECK("rados" == status.desired_store);
  CHECK(0 == status.effective_generation.value);
  CHECK_FALSE(status.ordinary_operations_fenced());
  REQUIRE(binding);
  REQUIRE(operation::names_catalog_store<operation::rados_catalog_store>(
    *binding));
  CHECK(0 == binding->generation.value);
}

TEST_CASE("catalog binding cache invalidates one exact authority version")
{
  operation::catalog_binding_cache cache;
  const operation::catalog_binding_hint first {
    .binding = operation_binding<operation::rados_catalog_store>(3),
    .authority_version = 8
  };
  const operation::catalog_binding_hint different {
    .binding = operation_binding<operation::rados_catalog_store>(4),
    .authority_version = 9
  };

  CHECK_FALSE(cache.find("photos"));
  cache.remember("photos", first);
  REQUIRE(cache.find("photos"));
  CHECK(first == *cache.find("photos"));

  cache.remember_projection_revision(
    "photos", first, operation::catalog_revision {.bytes = "capture-3"});
  const auto refined = cache.find("photos");
  REQUIRE(refined);
  REQUIRE(refined->projection_revision);
  CHECK("capture-3" == refined->projection_revision->bytes);

  cache.reject("photos", different);
  REQUIRE(cache.find("photos"));
  // A refinement is not part of route identity:
  cache.reject("photos", first);
  CHECK_FALSE(cache.find("photos"));

  // A late control read cannot revive a rejected backend generation:
  cache.remember("photos", first);
  CHECK_FALSE(cache.find("photos"));

  cache.remember("photos", different);
  REQUIRE(cache.find("photos"));
  CHECK(different == *cache.find("photos"));

  cache.remember_projection_revision(
    "photos", first, operation::catalog_revision {.bytes = "stale"});
  CHECK_FALSE(cache.find("photos")->projection_revision);

  cache.remember("photos", first);
  CHECK(different == *cache.find("photos"));

  const operation::catalog_binding_hint unenrolled {
    .binding = operation_binding<operation::rados_catalog_store>(0)
  };
  cache.remember("unenrolled", unenrolled);
  cache.reject("unenrolled", unenrolled);
  cache.remember("unenrolled", unenrolled);
  CHECK_FALSE(cache.find("unenrolled"));

  auto enrolled = unenrolled;
  enrolled.authority_version = 1;
  cache.remember("unenrolled", enrolled);
  REQUIRE(cache.find("unenrolled"));
  CHECK(enrolled == *cache.find("unenrolled"));
}

TEST_CASE("catalog binding cache bounds process-local routing hints")
{
  operation::catalog_binding_cache cache {2};
  const operation::catalog_binding_hint hint {
    .binding = operation_binding<operation::rados_catalog_store>(0)
  };

  cache.remember("first", hint);
  cache.remember("second", hint);
  cache.remember("third", hint);

  CHECK(2 == std::size(cache));
  CHECK(cache.find("third"));
  CHECK_THROWS_AS(operation::catalog_binding_cache {0}, std::invalid_argument);
}

TEST_CASE("concurrent catalog binding refresh retains the newest version")
{
  constexpr auto refresh_count = 16u;
  operation::catalog_binding_cache cache;

  {
    std::vector<std::jthread> refreshes;
    refreshes.reserve(refresh_count);

    for (auto generation = 1u; generation <= refresh_count; ++generation) {
      refreshes.emplace_back([&cache, generation] {
        cache.remember("photos", {
          .binding = operation_binding<operation::rados_catalog_store>(
            generation),
          .authority_version = generation
        });
      });
    }
  }

  const auto newest = cache.find("photos");

  REQUIRE(newest);
  CHECK(refresh_count == newest->authority_version);
  CHECK(refresh_count == newest->binding.generation.value);
}

TEST_CASE("Catalog placement binds physical head and index sources")
{
  operation::catalog_placement captured {
    .bucket_marker = "marker", .index_generation = 2,
    .index = {.kind = data::bucket_index_kind::normal, .shards = 3},
    .index_pool = {.id = 7, .name = "index", .ns = "index-ns"},
    .data_pools = {{.id = 11, .name = "data", .ns = "head-ns"}}
  };
  operation::catalog_placement_view loaded {
    .bucket_marker = "marker", .index_generation = 2, .index = captured.index,
    .index_pool = {7, "index-ns"}, .head_pool = {11, "head-ns"}
  };
  bool expected = false;
  SECTION("matching native placement") { expected = true; }
  SECTION("pool names are diagnostic after numeric identity is resolved") {
    captured.index_pool.name = "renamed-index";
    captured.data_pools.front().name = "renamed-data";
    expected = true;
  }
  SECTION("another bucket marker") { loaded.bucket_marker = "other"; }
  SECTION("another index generation") { ++loaded.index_generation; }
  SECTION("another shard count") { ++loaded.index.shards; }
  SECTION("another index pool") { ++loaded.index_pool.id; }
  SECTION("another index namespace") { loaded.index_pool.ns = "other"; }
  SECTION("another head pool") { ++loaded.head_pool.id; }
  SECTION("another head namespace") { loaded.head_pool.ns = "other"; }
  SECTION("a previously registered head source remains covered") {
    captured.data_pools.push_back({.id = 12, .name = "old", .ns = "old-ns"});
    loaded.head_pool = {12, "old-ns"};
    expected = true;
  }
  CHECK(expected == captured.accepts(loaded));
}

TEST_CASE("Placement cache retains immutable generation facts rather than admission verdicts")
{
  const data::metadata_source_scope scope {"cluster", "zone"};
  const data::bucket_identity bucket {"tenant", "bucket", "instance"};
  operation::catalog_placement placement {
    .bucket_marker = "marker", .index_generation = 2,
    .index = {.kind = data::bucket_index_kind::normal, .shards = 3},
    .index_pool = {.id = 7, .name = "index", .ns = "index-ns"},
    .data_pools = {{.id = 11, .name = "data", .ns = "head-ns"}}
  };
  operation::catalog_placement_view loaded {
    .bucket_marker = "marker", .index_generation = 2, .index = placement.index,
    .index_pool = {7, "index-ns"}, .head_pool = {11, "head-ns"}
  };
  operation::catalog_placement_cache cache {2};
  CHECK_FALSE(cache.find(scope, bucket, {1}));
  const auto retained = cache.remember(scope, bucket, {1}, placement);
  CHECK(retained->accepts(loaded));
  loaded.head_pool.ns = "changed";
  CHECK_FALSE(cache.find(scope, bucket, {1})->accepts(loaded));
  loaded.head_pool.ns = "head-ns";
  CHECK(cache.find(scope, bucket, {1})->accepts(loaded));

  placement.data_pools.front().ns = "replacement";
  CHECK(retained == cache.remember(scope, bucket, {1}, placement));
  CHECK_FALSE(cache.find({"cluster", "other-zone"}, bucket, {1}));
  CHECK_FALSE(cache.find(scope, {"tenant", "other", "instance"}, {1}));
  CHECK_FALSE(cache.find(scope, bucket, {2}));
  cache.remember(scope, bucket, {2}, placement);
  cache.remember(scope, bucket, {3}, placement);
  CHECK_FALSE(cache.find(scope, bucket, {1}));
  CHECK(retained->accepts(loaded));
  CHECK_THROWS_AS(operation::catalog_placement_cache {0}, std::invalid_argument);
}

TEST_CASE("Concurrent placement admission retains one immutable snapshot")
{
  operation::catalog_placement_cache cache;
  const data::metadata_source_scope scope {"cluster", "zone"};
  const data::bucket_identity bucket {"tenant", "bucket", "instance"};
  std::array<std::shared_ptr<const operation::catalog_placement>, 6> values;
  {
    std::vector<std::jthread> threads;
    for (auto index = 0uz; index < values.size(); ++index) {
      threads.emplace_back([&cache, &scope, &bucket, &values, index] {
        values[index] = cache.remember(scope, bucket, {1}, {});
      });
    }
  }
  REQUIRE(values.front());
  for (const auto& value : values) { CHECK(values.front() == value); }
}

TEST_CASE("catalog status reports direction and durable progress")
{
  const operation::catalog_authority_record record {
    .state = operation::copying_catalog_authority {
      .transition = authority_transition<
        operation::foundationdb_catalog_store,
        operation::rados_catalog_store>(8, 4),
      .copied_revision = authority_revision({0xDE, 0xAD, 0xBE, 0xEF})
    }
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(record),
      .object_version = 91
    }
  };

  const auto observed = operation::observe_catalog_authority(storage);
  const auto status = operation::status_for(observed);
  const auto binding =
    operation::catalog_operation_binding_for(observed.authority);

  CHECK(observed.enrolled());
  CHECK(91 == observed.object_version);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK("foundationdb" == status.effective_store);
  CHECK("rados" == status.desired_store);
  CHECK(4 == status.effective_generation.value);
  REQUIRE(status.target_generation);
  CHECK(5 == status.target_generation->value);
  REQUIRE(status.transition);
  CHECK(8 == status.transition->value);
  REQUIRE(status.source_revision);
  CHECK(authority_revision({0xDE, 0xAD, 0xBE, 0xEF}) ==
        *status.source_revision);
  CHECK_FALSE(status.ordinary_operations_fenced());
  REQUIRE(binding);
  REQUIRE(operation::names_catalog_store<
    operation::foundationdb_catalog_store>(*binding));
  CHECK(4 == binding->generation.value);
}

TEST_CASE("catalog admission closes during cutover and quarantine")
{
  const auto prepared = prepared_generation(6, 9);
  const std::array records {
    operation::catalog_authority_record {
      .state = operation::fenced_catalog_authority {
        authority_transition(9, 6),
        prepared
      }
    },
    operation::catalog_authority_record {
      .state = operation::activating_catalog_authority {
        authority_transition(9, 6),
        prepared
      }
    },
    operation::catalog_authority_record {
      .state = operation::quarantined_catalog_authority {
        .previous = operation::fenced_catalog_authority {
          authority_transition(9, 6),
          prepared
        },
        .reason = "backend evidence is contradictory"
      }
    }
  };
  const std::array failures {
    operation::catalog_binding_failure::fenced,
    operation::catalog_binding_failure::activating,
    operation::catalog_binding_failure::quarantined
  };

  for (auto i = std::size_t {0}; i < std::size(records); ++i) {
    auto authority = operation::validated::catalog_authority::from(
      operation::catalog_authority_record {records[i]});
    const operation::catalog_authority_observation observation {
      .authority = authority,
      .object_version = 1
    };
    const auto status = operation::status_for(observation);
    const auto binding = operation::catalog_operation_binding_for(authority);

    CHECK(status.ordinary_operations_fenced());
    REQUIRE_FALSE(binding);
    CHECK(failures[i] == binding.error());
  }
}

TEST_CASE("catalog authority rejects malformed durable state")
{
  operation::catalog_authority_record invalid_store {
    .state = operation::stable_catalog_authority {
      .store = {.value = "Not Canonical"}
    }
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(invalid_store),
    std::invalid_argument);

  operation::catalog_authority_record invalid_stable {
    .state = stable_authority<operation::rados_catalog_store>(2, 1)
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(invalid_stable),
    std::invalid_argument);

  auto invalid_transition = authority_transition(0, 0);
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_transition(invalid_transition),
    std::invalid_argument);

  invalid_transition = authority_transition(1, 0);
  invalid_transition.target_generation = {3};
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_transition(invalid_transition),
    std::invalid_argument);

  invalid_transition = authority_transition(1, 0);
  invalid_transition.target_store = invalid_transition.source_store;
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_transition(invalid_transition),
    std::invalid_argument);

  invalid_transition = authority_transition(
    1, std::numeric_limits<std::uint64_t>::max());
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_transition(invalid_transition),
    std::invalid_argument);

  CHECK_THROWS_AS(
    operation::validate_catalog_revision({}), std::invalid_argument);

  operation::catalog_revision oversized {
    .bytes = std::string(1 + operation::maximum_catalog_revision_bytes, 'x')
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_revision(oversized), std::invalid_argument);

  auto prepared = prepared_generation(3);
  prepared.schema_version = 0;
  CHECK_THROWS_AS(
    operation::validate_prepared_catalog_generation(prepared),
    std::invalid_argument);

  prepared = prepared_generation(3, 7);
  operation::catalog_authority_record mismatched_transition {
    .state = operation::fenced_catalog_authority {
      authority_transition(8, 3),
      prepared
    }
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(mismatched_transition),
    std::invalid_argument);

  prepared = prepared_generation(3, 8);
  prepared.generation = {5};
  operation::catalog_authority_record mismatched_preparation {
    .state = operation::fenced_catalog_authority {
      authority_transition(8, 3),
      prepared
    }
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(mismatched_preparation),
    std::invalid_argument);

  operation::catalog_backend_generation<operation::rados_catalog_store>
    backend;
  backend.schema_version = 0;
  CHECK_THROWS_AS(
    operation::validate_catalog_backend_generation(backend),
    std::invalid_argument);

  operation::catalog_authority_record unknown_schema;
  unknown_schema.schema_version = 0;
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(unknown_schema),
    std::invalid_argument);

  operation::catalog_authority_record empty_quarantine {
    .state = operation::quarantined_catalog_authority {}
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(empty_quarantine),
    std::invalid_argument);

  operation::catalog_authority_record nul_quarantine {
    .state = operation::quarantined_catalog_authority {
      .reason = std::string {"invalid\0reason", 14}
    }
  };
  CHECK_THROWS_AS(
    operation::validate_catalog_authority_record(nul_quarantine),
    std::invalid_argument);
}

TEST_CASE("stored corruption and unavailability never become RADOS absence")
{
  operation::catalog_authority_record unknown_schema;
  unknown_schema.schema_version = 0;
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(unknown_schema),
      .object_version = 1
    }
  };

  CHECK_THROWS_AS(
    operation::observe_catalog_authority(storage), std::invalid_argument);

  storage.stored->bytes = datum::to_bytes(
    operation::catalog_authority_record {});
  storage.stored->bytes.pop_back();
  CHECK_THROWS_AS(
    operation::observe_catalog_authority(storage), std::runtime_error);

  storage.stored->bytes = datum::to_bytes(
    operation::catalog_authority_record {});
  storage.stored->bytes.push_back(0);
  CHECK_THROWS_AS(
    operation::observe_catalog_authority(storage), std::runtime_error);

  storage.unavailable = true;
  CHECK_THROWS_AS(
    operation::observe_catalog_authority(storage), std::system_error);
}

TEST_CASE("catalog authority key names a zone and bucket instance")
{
  const data::bucket_identity bucket {
    .tenant = "tenant",
    .name = "photos",
    .instance = "instance-a"
  };
  auto other = bucket;
  other.instance = "instance-b";

  const auto first = key::catalog_authority_control_object_key(
    "zone-a", bucket);
  const auto other_bucket = key::catalog_authority_control_object_key(
    "zone-a", other);
  const auto other_zone = key::catalog_authority_control_object_key(
    "zone-b", bucket);

  CHECK(datum::key::key_view(first) != datum::key::key_view(other_bucket));
  CHECK(datum::key::key_view(first) != datum::key::key_view(other_zone));
}

TEST_CASE("catalog backend authority keys isolate buckets and receipts")
{
  const data::metadata_source_scope scope {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
  const data::bucket_identity bucket {
    .tenant = "tenant",
    .name = "photos",
    .instance = "instance-a"
  };
  auto other = bucket;
  other.instance = "instance-b";

  const auto active = key::catalog_authority_backend_active_key(
    scope, bucket);
  const auto active_receipt =
    key::catalog_authority_backend_active_receipt_key(scope, bucket);
  const auto execution = key::catalog_authority_backend_execution_key(
    scope, bucket);
  const auto prepared = key::catalog_authority_backend_prepared_key(
    scope, bucket, 1);
  const auto next_prepared = key::catalog_authority_backend_prepared_key(
    scope, bucket, 2);
  const auto other_bucket = key::catalog_authority_backend_active_key(
    scope, other);

  CHECK(datum::key::key_view(active) != datum::key::key_view(active_receipt));
  CHECK(datum::key::key_view(active) != datum::key::key_view(execution));
  CHECK(datum::key::key_view(prepared) != datum::key::key_view(next_prepared));
  CHECK(datum::key::key_view(active) != datum::key::key_view(other_bucket));
}

TEST_CASE("catalog backend generation accepts only its active generation")
{
  const rados_binding generation_zero {
    operation::catalog_authority_generation {0}
  };
  const rados_binding generation_one {
    operation::catalog_authority_generation {1}
  };
  operation::catalog_backend_generation<operation::rados_catalog_store>
    backend;

  CHECK_FALSE(operation::accepts_catalog_generation(
    backend, generation_zero));

  backend.active_generation = operation::catalog_authority_generation {0};
  CHECK(operation::accepts_catalog_generation(backend, generation_zero));
  CHECK_FALSE(operation::accepts_catalog_generation(backend, generation_one));
}

TEST_CASE("catalog authority service advances the complete cutover protocol")
{
  using target_type = operation::foundationdb_catalog_store;

  memory_authority_storage storage;
  memory_catalog_migration<target_type> migration;
  operation::basic_catalog_authority_service service {storage};
  const operation::catalog_transition_identity identity {1};

  auto status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK("rados" == status.effective_store);
  CHECK("foundationdb" == status.desired_store);
  CHECK(1 == status.object_version);
  CHECK(std::empty(migration.calls));

  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK(std::vector<std::string> {"copy"} == migration.calls);
  CHECK(1 == storage.commits);

  migration.calls.clear();
  migration.copied = authority_revision({0x12, 0x34});
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  REQUIRE(status.source_revision);
  CHECK(*migration.copied == *status.source_revision);
  CHECK(std::vector<std::string> {"copy"} == migration.calls);

  migration.calls.clear();
  migration.drained_revision.reset();
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK(std::vector<std::string> {"drain"} == migration.calls);

  migration.calls.clear();
  migration.drained_revision = migration.copied;
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::fenced == status.phase);
  CHECK(status.ordinary_operations_fenced());
  CHECK((std::vector<std::string> {"drain", "prepare", "disable"}) ==
        migration.calls);

  migration.calls.clear();
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::activating == status.phase);
  CHECK(std::empty(migration.calls));

  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("foundationdb" == status.effective_store);
  CHECK(1 == status.effective_generation.value);
  REQUIRE(status.transition);
  CHECK(identity == *status.transition);
  CHECK((std::vector<std::string> {"activate", "resume"}) ==
        migration.calls);
  REQUIRE(migration.resumed_generation);
  CHECK(1 == migration.resumed_generation->value);
  CHECK(std::ranges::all_of(migration.executions, [&](const auto epoch) {
    return storage.execution == epoch;
  }));

  migration.calls.clear();
  const auto commits = storage.commits;
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK(std::vector<std::string> {"resume"} == migration.calls);
  CHECK(commits == storage.commits);
}

TEST_CASE("catalog authority service composes an unlisted third backend")
{
  const auto revision = authority_revision({0x44});
  memory_authority_storage storage;
  memory_catalog_migration<memory_catalog_store> to_memory {
    .copied = revision,
    .drained_revision = revision
  };
  operation::basic_catalog_authority_service service {storage};

  for (auto step = 0; step < 5; ++step) {
    std::ignore = service.advance(to_memory, {1});
  }

  auto status = service.inspect();
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("memory" == status.effective_store);
  CHECK(1 == status.effective_generation.value);

  memory_catalog_migration<operation::foundationdb_catalog_store,
                           memory_catalog_store> to_foundationdb {
    .copied = revision,
    .drained_revision = revision
  };

  for (auto step = 0; step < 5; ++step) {
    std::ignore = service.advance(to_foundationdb, {2});
  }

  status = service.inspect();
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("foundationdb" == status.effective_store);
  CHECK(2 == status.effective_generation.value);
}

TEST_CASE("catalog authority service retries central control conflicts")
{
  memory_authority_storage storage {
    .conflicts = 2
  };
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage, 3};

  const auto status = service.advance(migration, {4});

  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK(1 == storage.commits);
  CHECK(1 == status.object_version);
  CHECK(std::empty(migration.calls));
}

TEST_CASE("catalog authority service recognizes a concurrently committed step")
{
  const auto transition = authority_transition(4, 0);
  memory_authority_storage storage {
    .concurrent_commit = operation::catalog_authority_record {
      .state = operation::copying_catalog_authority {
        .transition = transition
      }
    },
    .conflicts = 1
  };
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage, 1};

  const auto status = service.advance(migration, transition.identity);

  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK(1 == status.object_version);
  CHECK(0 == storage.commits);
  CHECK(std::empty(migration.calls));
}

TEST_CASE("catalog authority service preserves the winning copy revision")
{
  using target_type = operation::foundationdb_catalog_store;

  const auto transition = authority_transition(4, 0);
  const auto first_revision = authority_revision({0x01});
  const auto winning_revision = authority_revision({0x02});
  const operation::catalog_authority_record copying {
    .state = operation::copying_catalog_authority {
      .transition = transition
    }
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(copying),
      .object_version = 1
    },
    .concurrent_commit = operation::catalog_authority_record {
      .state = operation::copying_catalog_authority {
        .transition = transition,
        .copied_revision = winning_revision
      }
    },
    .conflicts = 1
  };
  memory_catalog_migration<target_type> migration {
    .copied = first_revision
  };
  operation::basic_catalog_authority_service service {storage};

  const auto status = service.advance(migration, transition.identity);

  REQUIRE(status.source_revision);
  CHECK(winning_revision == *status.source_revision);
  CHECK(0 == storage.commits);
  CHECK(std::vector<std::string> {"copy"} == migration.calls);
}

TEST_CASE("catalog authority service invalidates only its stale copy")
{
  using target_type = operation::foundationdb_catalog_store;

  const auto transition = authority_transition(4, 0);
  const auto stale_revision = authority_revision({0x01});
  const auto source_revision = authority_revision({0x02});
  const auto winning_revision = authority_revision({0x03});
  const operation::catalog_authority_record copying {
    .state = operation::copying_catalog_authority {
      .transition = transition,
      .copied_revision = stale_revision
    }
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(copying),
      .object_version = 1
    },
    .concurrent_commit = operation::catalog_authority_record {
      .state = operation::copying_catalog_authority {
        .transition = transition,
        .copied_revision = winning_revision
      }
    },
    .conflicts = 1
  };
  memory_catalog_migration<target_type> migration {
    .drained_revision = source_revision
  };
  operation::basic_catalog_authority_service service {storage};

  const auto status = service.advance(migration, transition.identity);

  REQUIRE(status.source_revision);
  CHECK(winning_revision == *status.source_revision);
  CHECK(0 == storage.commits);
  CHECK(std::vector<std::string> {"drain"} == migration.calls);
}

TEST_CASE("catalog authority service quarantines conflicting transition evidence")
{
  const auto conflicting = authority_transition(4, 1);
  memory_authority_storage storage {
    .concurrent_commit = operation::catalog_authority_record {
      .state = operation::copying_catalog_authority {
        .transition = conflicting
      }
    },
    .conflicts = 1
  };
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage};

  const auto status = service.advance(migration, {4});

  CHECK(operation::catalog_authority_phase::quarantined == status.phase);
  CHECK(1 == storage.commits);
  CHECK(std::vector<std::string> {"disable sinks"} == migration.calls);
}

TEST_CASE("catalog authority service observes a concurrent quarantine")
{
  const operation::catalog_authority_record quarantine {
    .state = operation::quarantined_catalog_authority {
      .previous = stable_authority<operation::rados_catalog_store>(0, 0),
      .reason = "another executor found contradictory evidence"
    }
  };
  memory_authority_storage storage {
    .concurrent_commit = quarantine,
    .conflicts = 1
  };
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage};

  const auto status = service.advance(migration, {4});

  CHECK(operation::catalog_authority_phase::quarantined == status.phase);
  CHECK("another executor found contradictory evidence" ==
        status.quarantine_reason);
  CHECK(0 == storage.commits);
  CHECK(std::empty(migration.calls));
}

TEST_CASE("catalog authority service disables every sink before quarantine")
{
  memory_authority_storage storage;
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage};

  const auto status = service.quarantine(migration, "contradictory evidence");

  CHECK(operation::catalog_authority_phase::quarantined == status.phase);
  CHECK("contradictory evidence" == status.quarantine_reason);
  CHECK(std::vector<std::string> {"disable sinks"} == migration.calls);
  CHECK(1 == storage.commits);

  migration.calls.clear();
  const auto replay = service.quarantine(migration, "ignored on replay");

  CHECK(operation::catalog_authority_phase::quarantined == replay.phase);
  CHECK("contradictory evidence" == replay.quarantine_reason);
  CHECK(std::empty(migration.calls));
  CHECK(1 == storage.commits);
}

TEST_CASE("catalog authority service does not quarantine an active sink")
{
  memory_authority_storage storage;
  memory_catalog_migration<operation::foundationdb_catalog_store> migration {
    .disable_failure = true
  };
  operation::basic_catalog_authority_service service {storage};

  CHECK_THROWS_AS(
    service.quarantine(migration, "contradictory evidence"),
    std::runtime_error);
  CHECK_FALSE(storage.stored);
  CHECK(0 == storage.commits);
  CHECK(std::vector<std::string> {"disable sinks"} == migration.calls);
}

TEST_CASE("catalog authority service recaptures a source changed before drain")
{
  using target_type = operation::foundationdb_catalog_store;

  const auto first_revision = authority_revision({0x01});
  const auto drained_revision = authority_revision({0x02});
  memory_authority_storage storage;
  memory_catalog_migration<target_type> migration {
    .copied = first_revision,
    .drained_revision = drained_revision
  };
  operation::basic_catalog_authority_service service {storage};
  const operation::catalog_transition_identity identity {5};

  static_cast<void>(service.advance(migration, identity));
  auto status = service.advance(migration, identity);
  REQUIRE(status.source_revision);
  CHECK(first_revision == *status.source_revision);

  migration.calls.clear();
  status = service.advance(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK_FALSE(status.source_revision);
  CHECK(std::vector<std::string> {"drain"} == migration.calls);

  migration.calls.clear();
  migration.copied = drained_revision;
  status = service.advance(migration, identity);
  REQUIRE(status.source_revision);
  CHECK(drained_revision == *status.source_revision);
  CHECK(std::vector<std::string> {"copy"} == migration.calls);
}

TEST_CASE("catalog authority service runs the same protocol back to RADOS")
{
  using target_type = operation::rados_catalog_store;

  const operation::catalog_authority_record initial {
    .state = stable_authority<
      operation::foundationdb_catalog_store>(1, 1)
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(initial),
      .object_version = 8
    }
  };
  const auto revision = authority_revision({0x45, 0x67});
  memory_catalog_migration<target_type> migration {
    .copied = revision,
    .drained_revision = revision
  };
  operation::basic_catalog_authority_service service {storage};
  const operation::catalog_transition_identity identity {2};

  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));
  const auto status = service.advance(migration, identity);

  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("rados" == status.effective_store);
  CHECK(2 == status.effective_generation.value);
  CHECK((std::vector<std::string> {
           "copy", "drain", "prepare", "disable", "activate", "resume"
         }) == migration.calls);
  REQUIRE(migration.resumed_generation);
  CHECK(2 == migration.resumed_generation->value);
}

TEST_CASE("catalog authority service bounds control conflicts")
{
  memory_authority_storage storage {
    .conflicts = 2
  };
  memory_catalog_migration<operation::foundationdb_catalog_store> migration;
  operation::basic_catalog_authority_service service {storage, 2};

  CHECK_THROWS_AS(service.advance(migration, {6}), std::runtime_error);
  CHECK_FALSE(storage.stored);
  CHECK(0 == storage.commits);
}

TEST_CASE("catalog authority service aborts before authority transfer")
{
  using target_type = operation::foundationdb_catalog_store;

  memory_authority_storage storage;
  memory_catalog_migration<target_type> migration {
    .copied = authority_revision({0x56, 0x78})
  };
  operation::basic_catalog_authority_service service {storage};
  const operation::catalog_transition_identity identity {2};

  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));
  migration.calls.clear();

  auto status = service.abort(migration, identity);
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("rados" == status.effective_store);
  CHECK((std::vector<std::string> {"restore", "resume"}) ==
        migration.calls);
  REQUIRE(migration.resumed_generation);
  CHECK(0 == migration.resumed_generation->value);

  migration.calls.clear();
  status = service.abort(migration, identity);
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK(std::vector<std::string> {"resume"} == migration.calls);
}

TEST_CASE("catalog authority service cancels a completed fence before abort")
{
  using target_type = operation::foundationdb_catalog_store;

  memory_authority_storage storage;
  memory_catalog_migration<target_type> migration {
    .copied = authority_revision({0x9A, 0xBC}),
    .drained_revision = authority_revision({0x9A, 0xBC})
  };
  operation::basic_catalog_authority_service service {storage};
  const operation::catalog_transition_identity identity {3};

  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));
  static_cast<void>(service.advance(migration, identity));

  migration.calls.clear();
  auto status = service.abort(migration, identity);
  CHECK(operation::catalog_authority_phase::copying == status.phase);
  CHECK(std::empty(migration.calls));

  status = service.abort(migration, identity);
  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK((std::vector<std::string> {"restore", "resume"}) ==
        migration.calls);
}

TEST_CASE("catalog authority service recognizes a concurrently completed abort")
{
  using target_type = operation::foundationdb_catalog_store;

  const auto transition = authority_transition(3, 0);
  const operation::catalog_authority_record fenced {
    .state = operation::fenced_catalog_authority {
      .transition = transition,
      .prepared = prepared_generation(0, 3)
    }
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(fenced),
      .object_version = 4
    },
    .concurrent_commit = operation::catalog_authority_record {
      .state = operation::stable_catalog_authority {
        .store = operation::catalog_store_id_for<
          operation::rados_catalog_store>(),
        .generation = transition.source_generation,
        .last_transition = transition.identity
      }
    },
    .conflicts = 1
  };
  memory_catalog_migration<target_type> migration;
  operation::basic_catalog_authority_service service {storage, 1};

  const auto status = service.abort(migration, transition.identity);

  CHECK(operation::catalog_authority_phase::stable == status.phase);
  CHECK("rados" == status.effective_store);
  CHECK(0 == storage.commits);
  CHECK(std::vector<std::string> {"resume"} == migration.calls);
}

TEST_CASE("catalog authority service rejects unsafe requests")
{
  using target_type = operation::foundationdb_catalog_store;

  memory_authority_storage storage;
  memory_catalog_migration<target_type> migration;

  CHECK_THROWS_AS(
    (operation::basic_catalog_authority_service {storage, 0}),
    std::invalid_argument);

  storage.execution = {};
  CHECK_THROWS_AS(
    (operation::basic_catalog_authority_service {storage}),
    std::invalid_argument);
  storage.execution = {73};

  operation::basic_catalog_authority_service service {storage};
  CHECK_THROWS_AS(service.advance(migration, {0}), std::invalid_argument);

  std::stop_source cancellation;
  cancellation.request_stop();
  CHECK_THROWS_AS(
    service.advance(migration, {1}, cancellation.get_token()),
    std::system_error);

  static_cast<void>(service.advance(migration, {1}));
  migration.copied = authority_revision({0xDE, 0xAD});
  static_cast<void>(service.advance(migration, {1}));
  migration.drained_revision = migration.copied;
  migration.wrong_preparation = true;

  const auto status = service.advance(migration, {1});

  CHECK(operation::catalog_authority_phase::quarantined == status.phase);
  CHECK((std::vector<std::string> {
           "copy", "drain", "prepare", "disable sinks"
         }) == migration.calls);
}

TEST_CASE("catalog authority service cannot abort after authority transfer")
{
  using target_type = operation::foundationdb_catalog_store;

  const auto transition = authority_transition(7, 2);
  const operation::catalog_authority_record record {
    .state = operation::activating_catalog_authority {
      .transition = transition,
      .prepared = prepared_generation(2, 7)
    }
  };
  memory_authority_storage storage {
    .stored = operation::catalog_authority_storage_value {
      .bytes = datum::to_bytes(record),
      .object_version = 13
    }
  };
  memory_catalog_migration<target_type> migration;
  operation::basic_catalog_authority_service service {storage};

  CHECK_THROWS_AS(
    service.abort(migration, transition.identity), std::logic_error);
  CHECK(std::empty(migration.calls));
  CHECK(operation::catalog_authority_phase::activating ==
        service.inspect().phase);
}
