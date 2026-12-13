// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_continuous_convergence.h"
#include "operation/metadata_projection_inventory.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>

namespace rgw::salad::worker {

// This is the process-neutral worker boundary: every call performs one
// bounded, restartable operation; discovery and scheduling remain outside it.
template <operation::metadata_capture_service SourceT, typename TargetT>
requires operation::metadata_generation_target_for<TargetT, SourceT> &&
         operation::metadata_continuous_source<SourceT> &&
         operation::metadata_continuous_target<TargetT>
class basic_metadata_projection_worker final {
  SourceT& source;
  TargetT& target;

 public:
  basic_metadata_projection_worker(SourceT& source, TargetT& target)
    : source(source), target(target)
  {}

  [[nodiscard]] operation::metadata_convergence_result advance_generation(
    const operation::metadata_convergence_request& request,
    const std::stop_token cancellation = {})
  {
    operation::basic_metadata_convergence_service service {source, target};

    return service.advance(request, cancellation);
  }

  [[nodiscard]] operation::metadata_continuous_result advance_partition(
    const operation::metadata_activation_witness& witness,
    const std::uint32_t partition,
    const std::stop_token cancellation = {})
  try
  {
    operation::validate_metadata_activation_witness(witness);

    operation::metadata_continuous_request request {
      .generation = {
        .capture = witness.capture,
        .role = witness.role
      },
      .epoch = witness.epoch(),
      .partition = partition
    };
    const auto checked = operation::validated::continuous_request::from(
      request);
    operation::basic_metadata_continuous_service service {source, target};

    return service.advance(checked, cancellation);
  } catch (const std::logic_error& error) {
    return std::unexpected(operation::metadata_continuous_failure {
      .kind = operation::metadata_continuous_failure_kind::invalid_request,
      .reason = error.what()
    });
  } catch (const std::runtime_error& error) {
    return std::unexpected(operation::metadata_continuous_failure {
      .kind = operation::metadata_continuous_failure_kind::malformed_state,
      .reason = error.what()
    });
  }

  [[nodiscard]] operation::metadata_convergence_result release_generation(
    const operation::metadata_convergence_request& request,
    const std::stop_token cancellation = {})
  {
    operation::basic_metadata_convergence_service service {source, target};

    return service.release(request, cancellation);
  }
};

template <typename WorkerT>
concept metadata_projection_worker = requires(
  WorkerT& worker,
  const operation::metadata_convergence_request& request,
  const operation::metadata_activation_witness& witness,
  const std::uint32_t partition,
  const std::stop_token cancellation)
{
  { worker.advance_generation(request, cancellation) } ->
    std::same_as<operation::metadata_convergence_result>;
  { worker.advance_partition(witness, partition, cancellation) } ->
    std::same_as<operation::metadata_continuous_result>;
  { worker.release_generation(request, cancellation) } ->
    std::same_as<operation::metadata_convergence_result>;
};

using metadata_projection_work_progress =
  std::variant<operation::metadata_projection_inventory,
               operation::metadata_convergence_progress,
               operation::metadata_continuous_progress>;
using metadata_projection_work_failure =
  std::variant<operation::metadata_source_lifecycle_failure,
               operation::metadata_convergence_failure,
               operation::metadata_continuous_failure>;
using metadata_projection_work_result =
  std::expected<metadata_projection_work_progress,
                metadata_projection_work_failure>;

// This describes the last bounded operation. It is operational status, not
// authority evidence; only a read-bound proof may authorize a projected read:
enum struct metadata_projection_condition : std::uint8_t {
  inactive,
  synchronized,
  lagging,
  cleanup,
  quarantined,
  failed,
  schema_incompatible,
  cancelled
};

struct metadata_projection_status final {
  metadata_projection_condition condition =
    metadata_projection_condition::inactive;
  // Exact for inventory results; otherwise this is a known lower bound:
  std::size_t cleanup_pending = 0;

  constexpr bool operator==(
    const metadata_projection_status&) const = default;
};

namespace metadata_projection_detail {

inline metadata_projection_work_result completed(auto progress)
{
  return metadata_projection_work_progress {std::move(progress)};
}

inline metadata_projection_work_result failed(auto failure)
{
  return std::unexpected {
    metadata_projection_work_failure {std::move(failure)}
  };
}

inline metadata_projection_work_result malformed_lifecycle(std::string reason)
{
  return failed(operation::metadata_source_lifecycle_failure {
    .kind = operation::metadata_source_lifecycle_failure_kind::malformed_state,
    .reason = std::move(reason)
  });
}

constexpr metadata_projection_status status_for(
  const operation::metadata_projection_inventory& inventory)
{
  if (!std::empty(inventory.pending_releases)) {
    return {
      .condition = metadata_projection_condition::cleanup,
      .cleanup_pending = std::size(inventory.pending_releases)
    };
  }

  return {
    .condition = inventory.current
      ? metadata_projection_condition::lagging
      : metadata_projection_condition::inactive
  };
}

constexpr metadata_projection_status status_for(
  const operation::metadata_convergence_progress& progress)
{
  if (progress.quarantined()) {
    return {
      .condition = metadata_projection_condition::quarantined,
      .cleanup_pending = 1
    };
  }

  if (progress.retired()) {
    return {};
  }

  if (std::holds_alternative<operation::metadata_convergence_releasing>(
        progress.state)) {
    return {
      .condition = metadata_projection_condition::cleanup,
      .cleanup_pending = 1
    };
  }

  return {.condition = metadata_projection_condition::lagging};
}

constexpr metadata_projection_status status_for(
  const operation::metadata_continuous_progress& progress)
{
  using enum operation::metadata_continuous_status;

  switch (progress.status) {
  default:
    return {.condition = metadata_projection_condition::failed};
  case synchronized:
    return {.condition = metadata_projection_condition::synchronized};
  case advanced:
  case source_pending:
    return {.condition = metadata_projection_condition::lagging};
  case quarantined:
    return {
      .condition = metadata_projection_condition::quarantined,
      .cleanup_pending = 1
    };
  }
}

constexpr metadata_projection_status status_for(
  const operation::metadata_source_lifecycle_failure& failure)
{
  if (operation::metadata_source_lifecycle_failure_kind::cancelled ==
      failure.kind) {
    return {.condition = metadata_projection_condition::cancelled};
  }

  return {.condition = metadata_projection_condition::failed};
}

constexpr metadata_projection_status status_for(
  const operation::metadata_convergence_failure& failure)
{
  if (const auto *generation =
        std::get_if<operation::metadata_generation_failure>(&failure)) {
    if (operation::metadata_generation_failure_kind::schema_incompatible ==
        generation->kind) {
      return {
        .condition = metadata_projection_condition::schema_incompatible
      };
    }

    if (operation::metadata_generation_failure_kind::cancelled ==
        generation->kind) {
      return {.condition = metadata_projection_condition::cancelled};
    }
  }

  if (const auto *capture =
        std::get_if<operation::metadata_capture_failure>(&failure);
      capture && operation::metadata_capture_failure_kind::cancelled ==
        capture->kind) {
    return {.condition = metadata_projection_condition::cancelled};
  }

  return {.condition = metadata_projection_condition::failed};
}

constexpr metadata_projection_status status_for(
  const operation::metadata_continuous_failure& failure)
{
  using enum operation::metadata_continuous_failure_kind;

  if (schema_incompatible == failure.kind) {
    return {.condition = metadata_projection_condition::schema_incompatible};
  }

  if (cancelled == failure.kind) {
    return {.condition = metadata_projection_condition::cancelled};
  }

  return {.condition = metadata_projection_condition::failed};
}

} // namespace metadata_projection_detail

[[nodiscard]] constexpr metadata_projection_status metadata_projection_status_for(
  const metadata_projection_work_result& result)
{
  if (result) {
    return std::visit([](const auto& progress) {
      return metadata_projection_detail::status_for(progress);
    }, *result);
  }

  return std::visit([](const auto& failure) {
    return metadata_projection_detail::status_for(failure);
  }, result.error());
}

// This composes one bucket's durable inventory with its bounded operations.
// Process lifetime, discovery, timing, and round selection remain outside it:
template <operation::metadata_projection_inventory_service InventoryT,
          metadata_projection_worker WorkerT>
class basic_metadata_projection_driver final {
  InventoryT& inventory;
  WorkerT& worker;
  operation::metadata_activation_role role;

 public:
  basic_metadata_projection_driver(
    InventoryT& inventory,
    WorkerT& worker,
    const operation::metadata_activation_role role =
      operation::metadata_activation_role::shadow)
    : inventory(inventory), worker(worker), role(role)
  {
    if (!operation::valid_metadata_activation_role(role)) {
      throw std::invalid_argument {
        "SALad metadata projection driver requires a valid role"
      };
    }
  }

  [[nodiscard]] metadata_projection_work_result advance(
    const operation::metadata_source_lifecycle_progress& lifecycle,
    const std::uint64_t partition_round,
    const bool catalog_owned = false,
    const std::stop_token cancellation = {})
  {
    using enum operation::metadata_source_lifecycle_phase;

    switch (lifecycle.phase) {
    default:
      return metadata_projection_detail::malformed_lifecycle(
        "metadata projection driver received an invalid source phase");
    case stable:
      return catalog_owned
        ? retire(lifecycle, cancellation)
        : advance_stable(partition_round, cancellation);
    case changing:
    case removing:
    case retired:
      return retire(lifecycle, cancellation);
    }
  }

 private:
  // Retirement also serves a stable source whose catalog owns materialization:
  [[nodiscard]] metadata_projection_work_result retire(
    const operation::metadata_source_lifecycle_progress& lifecycle,
    const std::stop_token cancellation = {})
  {
    auto state = inventory.retire_current(lifecycle, cancellation);

    if (!state) {
      return metadata_projection_detail::failed(std::move(state.error()));
    }

    if (std::empty(state->pending_releases)) {
      return metadata_projection_detail::completed(std::move(*state));
    }

    return release(*state, cancellation);
  }

  metadata_projection_work_result advance_stable(
    const std::uint64_t partition_round,
    const std::stop_token cancellation)
  {
    auto state = inventory.ensure_current(role, cancellation);

    if (!state) {
      return metadata_projection_detail::failed(std::move(state.error()));
    }

    if (!state->current) {
      return metadata_projection_detail::malformed_lifecycle(
        "stable source did not allocate a current projection");
    }

    const auto current = *state->current;
    const auto request = inventory.request_for(current);
    auto progress = worker.advance_generation(request, cancellation);

    if (!progress) {
      return metadata_projection_detail::failed(std::move(progress.error()));
    }

    if (progress->quarantined() || progress->retired()) {
      auto replaced = inventory.replace_current(current, role, cancellation);

      if (!replaced) {
        return metadata_projection_detail::failed(
          std::move(replaced.error()));
      }

      if (progress->quarantined()) {
        return metadata_projection_detail::completed(std::move(*progress));
      }

      return metadata_projection_detail::completed(std::move(*replaced));
    }

    if (const auto *active =
          std::get_if<operation::metadata_convergence_active>(
            &progress->state)) {
      return advance_active(
        *state, active->witness, partition_round, cancellation);
    }

    return metadata_projection_detail::completed(std::move(*progress));
  }

  metadata_projection_work_result advance_active(
    const operation::metadata_projection_inventory& state,
    const operation::metadata_activation_witness& witness,
    const std::uint64_t partition_round,
    const std::stop_token cancellation)
  {
    if (!std::empty(state.pending_releases)) {
      return release(state, cancellation);
    }

    if (std::empty(witness.epoch()->partitions)) {
      return metadata_projection_detail::failed(
        operation::metadata_continuous_failure {
          .kind = operation::metadata_continuous_failure_kind::malformed_state,
          .reason = "active projection has no source partitions"
        });
    }

    const auto partition = static_cast<std::uint32_t>(
      partition_round % std::size(witness.epoch()->partitions));
    auto advanced = worker.advance_partition(
      witness, partition, cancellation);

    if (!advanced) {
      return metadata_projection_detail::failed(std::move(advanced.error()));
    }

    return metadata_projection_detail::completed(std::move(*advanced));
  }

  metadata_projection_work_result release(
    const operation::metadata_projection_inventory& state,
    const std::stop_token cancellation)
  {
    const auto generation = *std::begin(state.pending_releases);
    const auto request = inventory.request_for(generation);
    auto released = worker.release_generation(request, cancellation);

    if (!released) {
      return metadata_projection_detail::failed(std::move(released.error()));
    }

    if (!released->retired()) {
      return metadata_projection_detail::completed(std::move(*released));
    }

    auto completed = inventory.complete_release(generation, cancellation);

    if (!completed) {
      return metadata_projection_detail::failed(
        std::move(completed.error()));
    }

    return metadata_projection_detail::completed(std::move(*completed));
  }
};

} // namespace rgw::salad::worker
