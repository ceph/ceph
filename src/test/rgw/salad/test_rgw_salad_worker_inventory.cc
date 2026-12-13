// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/fmt.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_projection_inventory.h"
#include "codec/zpp.h"
#include "render/metadata_projection_inventory.h"
#include "worker/metadata_projection.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace operation = rgw::salad::operation;
namespace render = datum::render;
namespace worker = rgw::salad::worker;

static_assert(datum::serializable<
                operation::metadata_projection_generation> &&
              render::displayable<
                operation::metadata_projection_generation>);
static_assert(datum::serializable<
                operation::metadata_projection_inventory> &&
              render::displayable<
                operation::metadata_projection_inventory>);

namespace {

constexpr data::metadata_source_scope source_scope()
{
  return {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
}

constexpr data::bucket_identity source_bucket()
{
  return {
    .tenant = "tenant",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

struct compile_time_inventory_storage final {
  operation::metadata_source_rows read_metadata_source_rows(
    const std::set<std::string>&)
  {
    return {};
  }

  bool commit(const operation::metadata_journal_commit&)
  {
    return false;
  }
};

static_assert([] {
  compile_time_inventory_storage storage;
  operation::basic_metadata_projection_inventory inventory {
    storage, source_scope(), source_bucket()
  };

  const auto request = inventory.request_for({
    .number = 42,
    .role = operation::metadata_activation_role::authoritative
  });

  return "projection-42" == request.capture.name &&
         operation::metadata_activation_role::authoritative == request.role;
}());

operation::metadata_source_lifecycle_state stable_lifecycle()
{
  const operation::metadata_source_revision revision {
    .version = 1,
    .tag = "bucket-revision"
  };
  const operation::metadata_source_lifecycle_source source {
    .description = {
      .scope = source_scope(),
      .epoch = "epoch-a",
      .bucket = source_bucket(),
      .bucket_marker = "bucket-marker",
      .bucket_instance_revision = revision,
      .placement_configuration_revision = {
        .version = 2,
        .tag = "placement-revision"
      },
      .index = {
        .kind = data::bucket_index_kind::normal,
        .shards = 2
      },
      .index_pool = {
        .id = 7,
        .name = "index"
      },
      .data_pools = {
        {
          .id = 8,
          .name = "data"
        }
      }
    },
    .partition_naming =
      operation::metadata_source_partition_naming::numbered
  };

  return {
    .scope = source_scope(),
    .bucket = source_bucket(),
    .phase = operation::metadata_source_lifecycle_phase::stable,
    .operation = source.description.epoch,
    .authority_revision = revision,
    .operation_revision = 1,
    .current = source
  };
}

operation::metadata_source_lifecycle_state retired_lifecycle()
{
  auto state = stable_lifecycle();
  state.phase = operation::metadata_source_lifecycle_phase::retired;
  state.operation_kind =
    operation::metadata_source_lifecycle_operation::removal;
  state.current.reset();

  return state;
}

struct memory_inventory_storage final {
  std::optional<std::uint64_t> object_version = 1;
  std::map<std::string, datum::binary_buffer> rows;
  std::size_t conflicts = 0;
  std::size_t lost_commit_responses = 0;
  std::size_t commit_attempts = 0;
  std::function<void()> before_commit;

  memory_inventory_storage()
  {
    const auto lifecycle_key = key::metadata_source_lifecycle_state_key();
    rows.emplace(
      datum::key::key_view(lifecycle_key),
      datum::to_bytes(stable_lifecycle()));
  }

  operation::metadata_source_rows read_metadata_source_rows(
    const std::set<std::string>& keys) const
  {
    operation::metadata_source_rows result {
      .object_version = object_version
    };

    for (const auto& storage_key : keys) {
      if (const auto found = rows.find(storage_key);
          std::ranges::end(rows) != found) {
        result.values.emplace(*found);
      }
    }

    return result;
  }

  bool commit(const operation::metadata_journal_commit& commit)
  {
    ++commit_attempts;

    if (before_commit) {
      auto change = std::exchange(before_commit, {});
      change();
    }

    if (0 != conflicts) {
      --conflicts;

      return false;
    }

    if (commit.expected_object_version != object_version) {
      return false;
    }

    for (const auto& row : commit.writes) {
      rows.insert_or_assign(row.key, row.value);
    }

    for (const auto& removal : commit.removals) {
      rows.erase(removal);
    }

    object_version = 1 + object_version.value_or(0);

    if (0 != lost_commit_responses) {
      --lost_commit_responses;

      return false;
    }

    return true;
  }
};

using inventory_service =
  operation::basic_metadata_projection_inventory<memory_inventory_storage>;

operation::metadata_activation_witness active_witness(
  const operation::metadata_convergence_request& request)
{
  auto lifecycle = stable_lifecycle();
  auto epoch = lifecycle.current->description;
  epoch.partitions = {
    {.ordinal = 0, .object = "partition-0"},
    {.ordinal = 1, .object = "partition-1"}
  };

  operation::metadata_source_frontier frontier {
    .token = request.capture.name,
    .cut = request.capture.name,
    .source_epoch = epoch.epoch,
    .partitions = {
      {.partition = epoch.partitions[0], .baseline_pages = 1},
      {.partition = epoch.partitions[1], .baseline_pages = 1}
    }
  };
  auto checked_epoch = operation::validated::source_epoch::from(epoch);

  operation::metadata_activation_witness witness {
    .capture = request.capture,
    .role = request.role,
    .frontier = operation::validated::source_frontier::from(
      checked_epoch, frontier)
  };

  operation::validate_metadata_activation_witness(witness);

  return witness;
}

struct scheduled_projection_worker final {
  operation::metadata_convergence_progress generation {
    .state = operation::metadata_convergence_capturing {}
  };
  operation::metadata_convergence_progress release {
    .state = operation::metadata_convergence_retired {}
  };
  operation::metadata_continuous_progress continuous;
  std::optional<operation::metadata_convergence_request> generation_request;
  std::optional<operation::metadata_convergence_request> release_request;
  std::optional<std::uint32_t> partition;
  std::size_t generation_calls = 0;
  std::size_t partition_calls = 0;
  std::size_t release_calls = 0;

  operation::metadata_convergence_result advance_generation(
    const operation::metadata_convergence_request& request,
    const std::stop_token)
  {
    ++generation_calls;
    generation_request = request;

    return generation;
  }

  operation::metadata_continuous_result advance_partition(
    const operation::metadata_activation_witness&,
    const std::uint32_t selected,
    const std::stop_token)
  {
    ++partition_calls;
    partition = selected;

    return continuous;
  }

  operation::metadata_convergence_result release_generation(
    const operation::metadata_convergence_request& request,
    const std::stop_token)
  {
    ++release_calls;
    release_request = request;

    return release;
  }
};

static_assert(operation::metadata_source_lifecycle_storage<
  memory_inventory_storage>);
static_assert(operation::metadata_projection_inventory_service<
  inventory_service>);
static_assert(worker::metadata_projection_worker<scheduled_projection_worker>);

} // namespace

TEST_CASE("SALad projection inventories have canonical displays",
          "[rgw][salad][worker][inventory][display]")
{
  const auto inventory = operation::metadata_projection_inventory {
    .last_generation = 9,
    .current = operation::metadata_projection_generation {
      .number = 9,
      .role = operation::metadata_activation_role::authoritative
    },
    .pending_releases = {
      {
        .number = 8,
        .role = operation::metadata_activation_role::shadow
      }
    }
  };
  const auto rendered = fmt::format("{}", inventory);

  CHECK(std::string::npos != rendered.find(
          "metadata_projection_inventory{"));
  CHECK(std::string::npos != rendered.find("role=authoritative"));
  CHECK(std::string::npos != rendered.find("role=shadow"));
}

TEST_CASE("SALad projection inventory allocates one durable current generation",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  storage.lost_commit_responses = 1;
  inventory_service inventory {storage, source_scope(), source_bucket()};

  const auto first = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(first);
  REQUIRE(first->current);
  CHECK(1 == first->current->number);
  CHECK(1 == first->last_generation);
  CHECK(std::empty(first->pending_releases));
  CHECK(1 == storage.commit_attempts);

  const auto replay = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(replay);
  CHECK(*first == *replay);
  CHECK(1 == storage.commit_attempts);

  const auto request = inventory.request_for(*first->current);

  CHECK("projection-1" == request.capture.name);
  CHECK(source_scope() == request.capture.scope);
  CHECK(source_bucket() == request.capture.bucket);
  CHECK(operation::metadata_activation_role::shadow == request.role);
}

TEST_CASE("SALad projection inventory serializes competing replacements",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service first_worker {storage, source_scope(), source_bucket()};
  inventory_service second_worker {storage, source_scope(), source_bucket()};
  const auto initial = first_worker.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(initial);
  REQUIRE(initial->current);

  storage.conflicts = 1;
  const auto replaced = first_worker.replace_current(
    *initial->current, operation::metadata_activation_role::authoritative);
  const auto duplicate = second_worker.replace_current(
    *initial->current, operation::metadata_activation_role::authoritative);

  REQUIRE(replaced);
  REQUIRE(duplicate);
  REQUIRE(replaced->current);
  CHECK(2 == replaced->current->number);
  CHECK(operation::metadata_activation_role::authoritative ==
        replaced->current->role);
  REQUIRE(1 == std::size(replaced->pending_releases));
  CHECK(*initial->current == *std::begin(replaced->pending_releases));
  CHECK(*replaced == *duplicate);
}

TEST_CASE("SALad projection inventory retains generations until release",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto created = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(created);
  REQUIRE(created->current);
  const auto generation = *created->current;
  const auto lifecycle_key = key::metadata_source_lifecycle_state_key();
  storage.rows.insert_or_assign(
    std::string {datum::key::key_view(lifecycle_key)},
    datum::to_bytes(retired_lifecycle()));
  const auto source = operation::metadata_source_lifecycle_detail::progress_for(retired_lifecycle());
  const auto retiring = inventory.retire_current(source);
  const auto replay = inventory.retire_current(source);

  REQUIRE(retiring);
  REQUIRE_FALSE(retiring->current);
  REQUIRE(1 == std::size(retiring->pending_releases));
  CHECK(generation == *std::begin(retiring->pending_releases));
  REQUIRE(replay);
  CHECK(*retiring == *replay);

  const auto released = inventory.complete_release(generation);
  const auto released_replay = inventory.complete_release(generation);

  REQUIRE(released);
  CHECK(std::empty(released->pending_releases));
  REQUIRE(released_replay);
  CHECK(*released == *released_replay);
}

TEST_CASE("SALad projection inventory bounds unreleased generations",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  operation::metadata_projection_inventory state {
    .last_generation =
      1 + operation::maximum_metadata_projection_pending_releases,
    .current = operation::metadata_projection_generation {
      .number =
        1 + operation::maximum_metadata_projection_pending_releases,
      .role = operation::metadata_activation_role::shadow
    }
  };
  state.pending_releases.reserve(
    operation::maximum_metadata_projection_pending_releases);

  for (auto number = std::uint64_t {1};
       number <= operation::maximum_metadata_projection_pending_releases;
       ++number) {
    state.pending_releases.push_back({
      .number = number,
      .role = operation::metadata_activation_role::shadow
    });
  }

  const auto inventory_key = key::metadata_projection_inventory_state_key();
  storage.rows.insert_or_assign(
    std::string {datum::key::key_view(inventory_key)}, datum::to_bytes(state));
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto result = inventory.replace_current(
    *state.current, operation::metadata_activation_role::shadow);

  REQUIRE_FALSE(result);
  CHECK(operation::metadata_source_lifecycle_failure_kind::retirement_backlog ==
        result.error().kind);
  CHECK(0 == storage.commit_attempts);
}

TEST_CASE("SALad projection inventory requires stable native authority",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  const auto lifecycle_key = key::metadata_source_lifecycle_state_key();
  storage.rows.insert_or_assign(
    std::string {datum::key::key_view(lifecycle_key)},
    datum::to_bytes(retired_lifecycle()));
  inventory_service inventory {storage, source_scope(), source_bucket()};

  const auto result = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE_FALSE(result);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == result.error().kind);
  CHECK(0 == storage.commit_attempts);
}

TEST_CASE("SALad projection driver creates and advances one generation",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const operation::metadata_source_lifecycle_progress lifecycle {
    .phase = operation::metadata_source_lifecycle_phase::stable
  };

  const auto result = driver.advance(lifecycle, 0);

  REQUIRE(result);
  const auto *progress =
    std::get_if<operation::metadata_convergence_progress>(&*result);

  REQUIRE(progress);
  CHECK(std::holds_alternative<operation::metadata_convergence_capturing>(
    progress->state));
  REQUIRE(operations.generation_request);
  CHECK("projection-1" == operations.generation_request->capture.name);

  const auto durable = inventory.inspect();

  REQUIRE(durable);
  REQUIRE(durable->current);
  CHECK(1 == durable->current->number);
}

TEST_CASE("SALad projection worker reports bounded operational status",
          "[rgw][salad][worker]")
{
  using enum worker::metadata_projection_condition;

  const worker::metadata_projection_work_result synchronized_result =
    worker::metadata_projection_work_progress {
      operation::metadata_continuous_progress {
        .status = operation::metadata_continuous_status::synchronized
      }
    };
  CHECK(synchronized ==
        worker::metadata_projection_status_for(synchronized_result).condition);

  const worker::metadata_projection_work_result inactive_result =
    worker::metadata_projection_work_progress {
      operation::metadata_projection_inventory {}
    };
  CHECK(inactive ==
        worker::metadata_projection_status_for(inactive_result).condition);

  const worker::metadata_projection_work_result lagging_result =
    worker::metadata_projection_work_progress {
      operation::metadata_projection_inventory {
        .current = operation::metadata_projection_generation {.number = 1}
      }
    };
  CHECK(lagging ==
        worker::metadata_projection_status_for(lagging_result).condition);

  operation::metadata_projection_inventory inventory {
    .pending_releases = {{ .number = 1 }, { .number = 2 }}
  };
  const worker::metadata_projection_work_result cleanup_result =
    worker::metadata_projection_work_progress {std::move(inventory)};
  const auto cleanup_status =
    worker::metadata_projection_status_for(cleanup_result);

  CHECK(cleanup == cleanup_status.condition);
  CHECK(2 == cleanup_status.cleanup_pending);

  const worker::metadata_projection_work_result schema_failure =
    std::unexpected {worker::metadata_projection_work_failure {
      operation::metadata_generation_failure {
        .kind = operation::metadata_generation_failure_kind::
          schema_incompatible,
        .reason = "unsupported projection schema"
      }
    }};
  CHECK(schema_incompatible ==
        worker::metadata_projection_status_for(schema_failure).condition);

  const worker::metadata_projection_work_result ordinary_failure =
    std::unexpected {worker::metadata_projection_work_failure {
      operation::metadata_source_lifecycle_failure {
        .kind = operation::metadata_source_lifecycle_failure_kind::source_unavailable,
        .reason = "unavailable"
      }
    }};
  CHECK(failed ==
        worker::metadata_projection_status_for(ordinary_failure).condition);

  const worker::metadata_projection_work_result cancellation =
    std::unexpected {worker::metadata_projection_work_failure {
      operation::metadata_continuous_failure {
        .kind = operation::metadata_continuous_failure_kind::cancelled,
        .reason = "stopped"
      }
    }};
  CHECK(cancelled ==
        worker::metadata_projection_status_for(cancellation).condition);
}

TEST_CASE("SALad projection driver preserves quarantine until replacement",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto initial = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(initial);
  REQUIRE(initial->current);

  scheduled_projection_worker operations;
  operations.generation.state = operation::metadata_convergence_quarantined {
    .reason = "source authority changed"
  };
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const operation::metadata_source_lifecycle_progress lifecycle {
    .phase = operation::metadata_source_lifecycle_phase::stable
  };

  const auto quarantined = driver.advance(lifecycle, 0);

  REQUIRE(quarantined);
  const auto *progress =
    std::get_if<operation::metadata_convergence_progress>(&*quarantined);

  REQUIRE(progress);
  CHECK(progress->quarantined());
  const auto status = worker::metadata_projection_status_for(quarantined);

  CHECK(worker::metadata_projection_condition::quarantined == status.condition);
  CHECK(1 == status.cleanup_pending);
  CHECK_FALSE(operations.release_request);

  const auto replacement = inventory.inspect();

  REQUIRE(replacement);
  REQUIRE(replacement->current);
  REQUIRE(1 == std::size(replacement->pending_releases));
  CHECK(2 == replacement->current->number);
  CHECK(*initial->current == *std::begin(replacement->pending_releases));

  const auto current_request = inventory.request_for(*replacement->current);
  operations.generation.state = operation::metadata_convergence_active {
    .witness = active_witness(current_request)
  };
  const auto released = driver.advance(lifecycle, 0);

  REQUIRE(released);
  const auto *clean =
    std::get_if<operation::metadata_projection_inventory>(&*released);

  REQUIRE(clean);
  CHECK(std::empty(clean->pending_releases));
  REQUIRE(operations.release_request);
  CHECK("projection-1" == operations.release_request->capture.name);
  CHECK_FALSE(operations.partition);
}

TEST_CASE("SALad projection driver rotates active partition work",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto current = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(current);
  REQUIRE(current->current);

  scheduled_projection_worker operations;
  const auto request = inventory.request_for(*current->current);
  operations.generation.state = operation::metadata_convergence_active {
    .witness = active_witness(request)
  };
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const operation::metadata_source_lifecycle_progress lifecycle {
    .phase = operation::metadata_source_lifecycle_phase::stable
  };

  const auto result = driver.advance(lifecycle, 5);

  REQUIRE(result);
  CHECK(std::holds_alternative<operation::metadata_continuous_progress>(
    *result));
  REQUIRE(operations.partition);
  CHECK(1 == *operations.partition);
  CHECK_FALSE(operations.release_request);
}

TEST_CASE("SALad projection driver retires work with its source",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto current = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(current);
  REQUIRE(current->current);

  const auto lifecycle_key = key::metadata_source_lifecycle_state_key();
  storage.rows.insert_or_assign(
    std::string {datum::key::key_view(lifecycle_key)},
    datum::to_bytes(retired_lifecycle()));
  scheduled_projection_worker operations;
  operations.release.state = operation::metadata_convergence_releasing {};
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const operation::metadata_source_lifecycle_progress lifecycle {
    .phase = operation::metadata_source_lifecycle_phase::retired,
    .operation_revision = 1
  };

  const auto releasing = driver.advance(lifecycle, 0);

  REQUIRE(releasing);
  CHECK(std::holds_alternative<operation::metadata_convergence_progress>(
    *releasing));
  auto retained = inventory.inspect();

  REQUIRE(retained);
  CHECK_FALSE(retained->current);
  REQUIRE(1 == std::size(retained->pending_releases));
  REQUIRE(operations.release_request);
  CHECK("projection-1" == operations.release_request->capture.name);
  CHECK_FALSE(operations.generation_request);

  operations.release.state = operation::metadata_convergence_retired {};
  const auto retired = driver.advance(lifecycle, 0);

  REQUIRE(retired);
  retained = inventory.inspect();
  REQUIRE(retained);
  CHECK(std::empty(retained->pending_releases));
}

TEST_CASE("SALad projection driver cannot retire after source restabilization",
          "[rgw][salad][worker][inventory]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto current = inventory.ensure_current(
    operation::metadata_activation_role::shadow);

  REQUIRE(current);
  REQUIRE(current->current);

  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const operation::metadata_source_lifecycle_progress stale_observation {
    .phase = operation::metadata_source_lifecycle_phase::retired,
    .operation_revision = 1
  };

  const auto result = driver.advance(stale_observation, 0);

  REQUIRE_FALSE(result);
  const auto *failure =
    std::get_if<operation::metadata_source_lifecycle_failure>(
      &result.error());

  REQUIRE(failure);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == failure->kind);
  const auto durable = inventory.inspect();

  REQUIRE(durable);
  CHECK(current->current == durable->current);
  CHECK_FALSE(operations.release_request);
}

TEST_CASE("Catalog ownership retires independent materialization across restart and lost replies",
          "[rgw][salad][worker][inventory][ownership]")
{
  for (const auto role : {operation::metadata_activation_role::shadow,
                          operation::metadata_activation_role::authoritative}) {
    memory_inventory_storage storage;
    inventory_service inventory {storage, source_scope(), source_bucket()};
    const auto current = inventory.ensure_current(role);
    REQUIRE(current);
    REQUIRE(current->current);
    const auto source = operation::metadata_source_lifecycle_detail::progress_for(stable_lifecycle());
    scheduled_projection_worker operations;
    operations.release.state = operation::metadata_convergence_releasing {};
    worker::basic_metadata_projection_driver driver {inventory, operations, role};
    storage.lost_commit_responses = 1;

    REQUIRE(driver.advance(source, 0, true));
    const auto retiring = inventory.inspect();
    REQUIRE(retiring);
    CHECK_FALSE(retiring->current);
    CHECK(std::vector {*current->current} == retiring->pending_releases);
    CHECK(0 == operations.generation_calls);
    CHECK(0 == operations.partition_calls);
    REQUIRE(operations.release_request);
    CHECK("projection-1" == operations.release_request->capture.name);

    inventory_service resumed_inventory {storage, source_scope(), source_bucket()};
    scheduled_projection_worker resumed_operations;
    worker::basic_metadata_projection_driver resumed {
      resumed_inventory, resumed_operations, role
    };
    storage.lost_commit_responses = 1;
    REQUIRE(resumed.advance(source, 1, true));
    const auto cleaned = resumed_inventory.inspect();
    REQUIRE(cleaned);
    CHECK_FALSE(cleaned->current);
    CHECK(cleaned->pending_releases.empty());
    CHECK(1 == cleaned->last_generation);
    CHECK(0 == resumed_operations.generation_calls);
    CHECK(0 == resumed_operations.partition_calls);
    CHECK(1 == resumed_operations.release_calls);

    const auto commits = storage.commit_attempts;
    for (auto round = 2u; round != 7u; ++round) {
      REQUIRE(resumed.advance(source, round, true));
    }
    CHECK(commits == storage.commit_attempts);
    CHECK(1 == resumed_operations.release_calls);
    CHECK(0 == resumed_operations.generation_calls);
  }
}

TEST_CASE("Catalog ownership never allocates an independent generation",
          "[rgw][salad][worker][inventory][ownership]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const auto source = operation::metadata_source_lifecycle_detail::progress_for(stable_lifecycle());

  REQUIRE(driver.advance(source, 0, true));
  const auto state = inventory.inspect();
  REQUIRE(state);
  CHECK(0 == state->last_generation);
  CHECK_FALSE(state->current);
  CHECK(state->pending_releases.empty());
  CHECK(0 == storage.commit_attempts);
  CHECK(0 == operations.generation_calls);
  CHECK(0 == operations.partition_calls);
  CHECK(0 == operations.release_calls);

  REQUIRE(driver.advance(source, 1));
  CHECK(1 == operations.generation_calls);
}

TEST_CASE("Retirement fences a native source revision change during its commit",
          "[rgw][salad][worker][inventory][ownership][race]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto current = inventory.ensure_current(operation::metadata_activation_role::shadow);
  REQUIRE(current);
  const auto source = operation::metadata_source_lifecycle_detail::progress_for(stable_lifecycle());
  storage.before_commit = [&] {
    auto changed = stable_lifecycle();
    ++changed.operation_revision;
    storage.rows.insert_or_assign(
      std::string {datum::key::key_view(key::metadata_source_lifecycle_state_key())},
      datum::to_bytes(changed));
    ++*storage.object_version;
  };
  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const auto result = driver.advance(source, 0, true);
  REQUIRE_FALSE(result);
  const auto *failure = std::get_if<operation::metadata_source_lifecycle_failure>(&result.error());
  REQUIRE(failure);
  CHECK(operation::metadata_source_lifecycle_failure_kind::transition_incomplete == failure->kind);
  const auto durable = inventory.inspect();
  REQUIRE(durable);
  CHECK(*current == *durable);
  CHECK(0 == operations.release_calls);
  CHECK(0 == operations.generation_calls);
}

TEST_CASE("Cancelled catalog retirement leaves its current generation untouched",
          "[rgw][salad][worker][inventory][ownership][cancellation]")
{
  memory_inventory_storage storage;
  inventory_service inventory {storage, source_scope(), source_bucket()};
  const auto current = inventory.ensure_current(operation::metadata_activation_role::shadow);
  REQUIRE(current);
  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  std::stop_source stopped;
  stopped.request_stop();
  const auto source = operation::metadata_source_lifecycle_detail::progress_for(stable_lifecycle());
  REQUIRE_FALSE(driver.advance(source, 0, true, stopped.get_token()));
  const auto durable = inventory.inspect();
  REQUIRE(durable);
  CHECK(*current == *durable);
  CHECK(0 == operations.release_calls);
}

TEST_CASE("Catalog retirement drains a full release backlog before queueing current work",
          "[rgw][salad][worker][inventory][ownership][bounded]")
{
  memory_inventory_storage storage;
  constexpr auto maximum = operation::maximum_metadata_projection_pending_releases;
  operation::metadata_projection_inventory state {
    .last_generation = maximum + 1,
    .current = operation::metadata_projection_generation {.number = maximum + 1}
  };
  for (auto number = std::uint64_t {1}; number <= maximum; ++number) {
    state.pending_releases.push_back({.number = number});
  }
  storage.rows.insert_or_assign(
    std::string {datum::key::key_view(key::metadata_projection_inventory_state_key())},
    datum::to_bytes(state));
  inventory_service inventory {storage, source_scope(), source_bucket()};
  scheduled_projection_worker operations;
  worker::basic_metadata_projection_driver driver {inventory, operations};
  const auto source = operation::metadata_source_lifecycle_detail::progress_for(stable_lifecycle());

  for (auto round = std::size_t {0}; round <= maximum; ++round) {
    REQUIRE(driver.advance(source, round, true));
    CHECK(round + 1 == operations.release_calls);
    const auto durable = inventory.inspect();
    REQUIRE(durable);
    CHECK(durable->pending_releases.size() <= maximum);
  }
  const auto durable = inventory.inspect();
  REQUIRE(durable);
  CHECK_FALSE(durable->current);
  CHECK(durable->pending_releases.empty());
  CHECK(maximum + 1 == durable->last_generation);
  CHECK(0 == operations.generation_calls);
}
