// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_PROJECTION_INVENTORY_H
 #define RGW_SALAD_OPERATION_METADATA_PROJECTION_INVENTORY_H

#include <datum/codec/zpp.h>
#include <datum/key.h>

#include "keyspace/metadata_source_lifecycle.h"
#include "operation/metadata_convergence_service.h"
#include "operation/metadata_source_lifecycle_service.h"

#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <limits>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_projection_inventory_schema_version =
  1;
inline constexpr std::size_t maximum_metadata_projection_pending_releases =
  16;
inline constexpr std::size_t default_metadata_projection_inventory_attempts =
  16;

struct metadata_projection_generation final {
  std::uint64_t number = 0;
  metadata_activation_role role = metadata_activation_role::shadow;

  constexpr bool operator==(
    const metadata_projection_generation&) const = default;
};

struct metadata_projection_inventory final {
  std::uint16_t schema_version =
    metadata_projection_inventory_schema_version;
  std::uint64_t last_generation = 0;
  std::optional<metadata_projection_generation> current;
  std::vector<metadata_projection_generation> pending_releases;

  constexpr bool operator==(
    const metadata_projection_inventory&) const = default;
};

using metadata_projection_inventory_result =
  std::expected<metadata_projection_inventory,
                metadata_source_lifecycle_failure>;

template <typename InventoryT>
concept metadata_projection_inventory_service = requires(
  InventoryT& inventory,
  const InventoryT& observed,
  const metadata_projection_generation& generation,
  const metadata_source_lifecycle_progress& source,
  const metadata_activation_role role,
  const std::stop_token cancellation)
{
  { observed.request_for(generation) } ->
    std::same_as<metadata_convergence_request>;
  { inventory.ensure_current(role, cancellation) } ->
    std::same_as<metadata_projection_inventory_result>;
  { inventory.replace_current(generation, role, cancellation) } ->
    std::same_as<metadata_projection_inventory_result>;
  { inventory.retire_current(source, cancellation) } ->
    std::same_as<metadata_projection_inventory_result>;
  { inventory.complete_release(generation, cancellation) } ->
    std::same_as<metadata_projection_inventory_result>;
};

auto serialize(const metadata_projection_generation& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_projection_inventory& value)
  -> decltype(datum::checked_members<4>(value));

constexpr bool valid_metadata_projection_generation(
  const metadata_projection_generation& generation) noexcept
{
  return 0 != generation.number &&
         valid_metadata_activation_role(generation.role);
}

constexpr void validate_metadata_projection_inventory(
  const metadata_projection_inventory& inventory)
{
  if (metadata_projection_inventory_schema_version !=
        inventory.schema_version ||
      maximum_metadata_projection_pending_releases <
        std::size(inventory.pending_releases)) {
    throw std::invalid_argument {
      "SALad metadata projection inventory is invalid"
    };
  }

  auto previous = std::uint64_t {0};

  for (const auto& generation : inventory.pending_releases) {
    if (!valid_metadata_projection_generation(generation) ||
        generation.number <= previous ||
        inventory.last_generation < generation.number) {
      throw std::invalid_argument {
        "SALad metadata projection release inventory is invalid"
      };
    }

    previous = generation.number;
  }

  if (inventory.current &&
      (!valid_metadata_projection_generation(*inventory.current) ||
       inventory.last_generation != inventory.current->number ||
       inventory.current->number <= previous)) {
    throw std::invalid_argument {
      "SALad current metadata projection generation is invalid"
    };
  }

  if (0 == inventory.last_generation &&
      (inventory.current || !std::empty(inventory.pending_releases))) {
    throw std::invalid_argument {
      "SALad metadata projection inventory has no generation"
    };
  }
}

// This record carries scheduling identity only. Capture and FDB state remain
// the progress authorities; object-version checks serialize duplicate workers:
template <metadata_source_lifecycle_storage StorageT>
class basic_metadata_projection_inventory final {
  struct source_requirement final {
    std::optional<metadata_source_lifecycle_phase> phase =
      metadata_source_lifecycle_phase::stable;
    std::optional<std::uint64_t> operation_revision;
  };

  struct inventory_rows final {
    std::optional<std::uint64_t> object_version;
    metadata_projection_inventory inventory;
    metadata_source_lifecycle_progress source;
  };

  StorageT& storage;
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  std::size_t maximum_attempts;

 public:
  constexpr basic_metadata_projection_inventory(
    StorageT& storage,
    data::metadata_source_scope scope,
    data::bucket_identity bucket,
    const std::size_t maximum_attempts =
      default_metadata_projection_inventory_attempts)
    : storage(storage),
      scope(std::move(scope)),
      bucket(std::move(bucket)),
      maximum_attempts(maximum_attempts)
  {
    if (!valid_metadata_source_scope(this->scope) ||
        !valid_metadata_source_bucket(this->bucket) ||
        0 == maximum_attempts) {
      throw std::invalid_argument {
        "SALad metadata projection inventory requires a source identity and conflict attempt"
      };
    }
  }

  [[nodiscard]] metadata_projection_inventory_result inspect(
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_projection_inventory_result {
      if (cancellation.stop_requested()) {
        return cancelled();
      }

      auto rows = read_inventory();

      if (!rows) {
        return std::unexpected(std::move(rows.error()));
      }

      return std::move(rows->inventory);
    });
  }

  [[nodiscard]] constexpr metadata_convergence_request request_for(
    const metadata_projection_generation& generation) const
  {
    if (!valid_metadata_projection_generation(generation)) {
      throw std::invalid_argument {
        "SALad metadata projection generation request is invalid"
      };
    }

    return {
      .capture = {
        .scope = scope,
        .bucket = bucket,
        .name = "projection-" + datum::key::decimal_segment(generation.number)
      },
      .role = generation.role
    };
  }

  [[nodiscard]] metadata_projection_inventory_result ensure_current(
    const metadata_activation_role role,
    const std::stop_token cancellation = {})
  {
    if (!valid_metadata_activation_role(role)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata projection inventory requires a valid role");
    }

    return update(cancellation, [role](auto& state) -> transition_result {
      if (state.current && role == state.current->role) {
        return {};
      }

      if (state.current) {
        auto queued = queue_current(state);

        if (!queued) {
          return queued;
        }
      }

      state.current = next_generation(state, role);

      return {};
    });
  }

  [[nodiscard]] metadata_projection_inventory_result replace_current(
    const metadata_projection_generation& expected,
    const metadata_activation_role role,
    const std::stop_token cancellation = {})
  {
    if (!valid_metadata_projection_generation(expected) ||
        !valid_metadata_activation_role(role)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata projection replacement is invalid");
    }

    return update(cancellation,
      [&expected, role](auto& state) -> transition_result {
      if (!state.current || expected != *state.current) {
        return {};
      }

      auto queued = queue_current(state);

      if (!queued) {
        return queued;
      }

      state.current = next_generation(state, role);

      return {};
    });
  }

  [[nodiscard]] metadata_projection_inventory_result retire_current(
    const metadata_source_lifecycle_progress& source,
    const std::stop_token cancellation = {})
  {
    return update(cancellation,
      [](auto& state) -> transition_result {
      if (!state.current ||
          maximum_metadata_projection_pending_releases == std::size(state.pending_releases)) {
        return {};
      }

      auto queued = queue_current(state);

      if (!queued) {
        return queued;
      }

      return {};
    }, {.phase = source.phase, .operation_revision = source.operation_revision});
  }

  [[nodiscard]] metadata_projection_inventory_result complete_release(
    const metadata_projection_generation& released,
    const std::stop_token cancellation = {})
  {
    if (!valid_metadata_projection_generation(released)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata projection release is invalid");
    }

    return update(cancellation,
      [&released](auto& state) -> transition_result {
      const auto found = std::ranges::find(
        state.pending_releases, released);

      if (std::ranges::end(state.pending_releases) != found) {
        state.pending_releases.erase(found);
      }

      return {};
    }, {.phase = std::nullopt});
  }

 private:
  using inventory_rows_result =
    std::expected<inventory_rows, metadata_source_lifecycle_failure>;
  using transition_result =
    std::expected<void, metadata_source_lifecycle_failure>;

  static transition_result queue_current(
    metadata_projection_inventory& state)
  {
    if (maximum_metadata_projection_pending_releases ==
        std::size(state.pending_releases)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::retirement_backlog,
        "metadata projection release backlog must advance first");
    }

    state.pending_releases.push_back(*state.current);
    state.current.reset();

    return {};
  }

  static metadata_projection_generation next_generation(
    metadata_projection_inventory& state,
    const metadata_activation_role role)
  {
    if (std::numeric_limits<std::uint64_t>::max() ==
        state.last_generation) {
      throw std::overflow_error {
        "SALad metadata projection generation overflow"
      };
    }

    ++state.last_generation;

    return {
      .number = state.last_generation,
      .role = role
    };
  }

  static std::unexpected<metadata_source_lifecycle_failure> cancelled()
  {
    return metadata_source_lifecycle_detail::failure(
      metadata_source_lifecycle_failure_kind::cancelled,
      "metadata projection inventory operation was cancelled");
  }

  inventory_rows_result read_inventory()
  {
    const auto lifecycle_key = key::metadata_source_lifecycle_state_key();
    const auto inventory_key = key::metadata_projection_inventory_state_key();
    auto rows = storage.read_metadata_source_rows({
      std::string {datum::key::key_view(lifecycle_key)},
      std::string {datum::key::key_view(inventory_key)}
    });

    if (!rows.object_version) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::not_found,
        "metadata projection inventory has no source lifecycle");
    }

    const auto lifecycle = metadata_source_value<
      metadata_source_lifecycle_state>(rows, lifecycle_key);

    if (!lifecycle) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::malformed_state,
        "metadata projection inventory has no lifecycle state");
    }

    validate_metadata_source_lifecycle_state(*lifecycle);

    if (scope != lifecycle->scope || bucket != lifecycle->bucket) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::authority_mismatch,
        "metadata projection inventory belongs to another source");
    }

    auto inventory = metadata_source_value<metadata_projection_inventory>(
      rows, inventory_key).value_or(metadata_projection_inventory {});
    validate_metadata_projection_inventory(inventory);

    return inventory_rows {
      .object_version = rows.object_version,
      .inventory = std::move(inventory),
      .source = metadata_source_lifecycle_detail::progress_for(*lifecycle)
    };
  }

  metadata_projection_inventory_result update(
    const std::stop_token cancellation,
    auto&& transition,
    const source_requirement required_source = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_projection_inventory_result {
      for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
           ++attempt) {
        if (cancellation.stop_requested()) {
          return cancelled();
        }

        auto rows = read_inventory();

        if (!rows) {
          return std::unexpected(std::move(rows.error()));
        }

        if ((required_source.phase && *required_source.phase != rows->source.phase) ||
            (required_source.operation_revision &&
             *required_source.operation_revision != rows->source.operation_revision)) {
          return metadata_source_lifecycle_detail::failure(
            metadata_source_lifecycle_failure_kind::transition_incomplete,
            "metadata projection inventory source changed");
        }

        auto next = rows->inventory;
        auto transitioned = transition(next);

        if (!transitioned) {
          return std::unexpected(std::move(transitioned.error()));
        }

        if (rows->inventory == next) {
          return next;
        }

        validate_metadata_projection_inventory(next);

        if (cancellation.stop_requested()) {
          return cancelled();
        }

        const auto commit =
          metadata_source_storage_detail::metadata_source_commit_for(
            rows->object_version,
            std::pair {
              key::metadata_projection_inventory_state_key(), next
            });

        if (storage.commit(commit)) {
          return next;
        }
      }

      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::conflict_retry_limit,
        "metadata projection inventory exceeded its conflict retry limit");
    });
  }
};

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_PROJECTION_INVENTORY_H
