// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_SOURCE_LIFECYCLE_H
 #define RGW_SALAD_OPERATION_METADATA_SOURCE_LIFECYCLE_H

#include <datum/codec/zpp.h>

#include "operation/metadata_source_cut.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_source_lifecycle_schema_version = 3;
inline constexpr std::size_t maximum_metadata_source_retirements = 16;

enum struct metadata_source_lifecycle_phase : std::uint8_t {
  stable,
  changing,
  removing,
  retired
};

enum struct metadata_source_lifecycle_operation : std::uint8_t {
  creation,
  change,
  removal
};

enum struct metadata_source_retirement_progress : std::uint8_t {
  none,
  blocked,
  advanced
};

enum struct metadata_source_partition_naming : std::uint8_t {
  single,
  numbered
};

enum struct metadata_source_removal_observation : std::uint8_t {
  present,
  removed
};

enum struct metadata_source_retirement_outcome : std::uint8_t {
  blocked,
  retired
};

// Native partition names are deterministic, so the ledger retains their
// compact recipe while the capture interface returns the materialized list:
struct metadata_source_lifecycle_source final {
  metadata_source_epoch description;
  metadata_source_partition_naming partition_naming =
    metadata_source_partition_naming::numbered;

  constexpr bool operator==(
    const metadata_source_lifecycle_source&) const = default;
};

struct metadata_source_lifecycle_observation final {
  metadata_source_epoch source;
  metadata_source_partition_naming partition_naming =
    metadata_source_partition_naming::numbered;
};

struct metadata_source_lifecycle_state final {
  std::uint16_t schema_version = metadata_source_lifecycle_schema_version;
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  metadata_source_lifecycle_phase phase =
    metadata_source_lifecycle_phase::changing;
  metadata_source_lifecycle_operation operation_kind =
    metadata_source_lifecycle_operation::creation;
  std::string operation;
  metadata_source_revision authority_revision;
  std::uint64_t operation_revision = 0;
  std::optional<metadata_source_lifecycle_source> current;
  std::vector<metadata_source_lifecycle_source> retirements;

  constexpr bool operator==(
    const metadata_source_lifecycle_state&) const = default;
};

struct metadata_source_lifecycle_progress final {
  metadata_source_lifecycle_phase phase =
    metadata_source_lifecycle_phase::changing;
  std::uint64_t operation_revision = 0;
  std::size_t retained_sources = 0;
  metadata_source_retirement_progress retirement =
    metadata_source_retirement_progress::none;

  constexpr bool operator==(
    const metadata_source_lifecycle_progress&) const = default;
};

struct metadata_source_lifecycle_status final {
  metadata_source_lifecycle_phase phase =
    metadata_source_lifecycle_phase::changing;
  metadata_source_lifecycle_operation operation_kind =
    metadata_source_lifecycle_operation::creation;
  std::string operation;

  constexpr bool operator==(
    const metadata_source_lifecycle_status&) const = default;
};

enum struct metadata_source_lifecycle_failure_kind : std::uint8_t {
  invalid_request,
  not_found,
  conflicting_transition,
  authority_mismatch,
  transition_incomplete,
  retirement_backlog,
  source_unavailable,
  malformed_state,
  conflict_retry_limit,
  cancelled
};

struct metadata_source_lifecycle_failure final {
  metadata_source_lifecycle_failure_kind kind =
    metadata_source_lifecycle_failure_kind::source_unavailable;
  std::string reason;

  constexpr bool operator==(
    const metadata_source_lifecycle_failure&) const = default;
};

using metadata_source_lifecycle_state_result =
  std::expected<metadata_source_lifecycle_state,
                metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_result =
  std::expected<metadata_source_lifecycle_progress,
                metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_status_result =
  std::expected<metadata_source_lifecycle_status,
                metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_observation_result =
  std::expected<metadata_source_lifecycle_observation,
                metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_source_result =
  std::expected<metadata_source_lifecycle_source,
                metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_confirmation_result =
  std::expected<void, metadata_source_lifecycle_failure>;
using metadata_source_lifecycle_epoch_result =
  std::expected<validated::source_epoch,
                metadata_source_lifecycle_failure>;
using metadata_source_authority_result =
  std::expected<metadata_source_authority,
                metadata_source_lifecycle_failure>;
using metadata_source_removal_result =
  std::expected<metadata_source_removal_observation,
                metadata_source_lifecycle_failure>;
using metadata_source_retirement_result =
  std::expected<metadata_source_retirement_outcome,
                metadata_source_lifecycle_failure>;

auto serialize(const metadata_source_lifecycle_source& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_lifecycle_state& value)
  -> decltype(datum::checked_members<10>(value));

constexpr bool valid_metadata_source_lifecycle_operation(
  const std::string_view operation) noexcept
{
  return valid_metadata_source_component(
    operation, maximum_metadata_source_identity_bytes);
}

constexpr void validate_metadata_source_partition_naming(
  const metadata_source_partition_naming naming,
  const std::uint32_t partitions)
{
  switch (naming) {
  default:
    throw std::invalid_argument {
      "SALad metadata source has invalid partition naming"
    };
  case metadata_source_partition_naming::single:
    if (1 != partitions) {
      throw std::invalid_argument {
        "SALad single-object source does not have one partition"
      };
    }
    break;
  case metadata_source_partition_naming::numbered:
    break;
  }
}

constexpr void validate_metadata_source_lifecycle_source(
  const metadata_source_lifecycle_source& source)
{
  if (!source.description.partitions.empty()) {
    throw std::invalid_argument {
      "SALad lifecycle source contains materialized partition names"
    };
  }

  validate_metadata_source_epoch_description(source.description);
  validate_metadata_source_partition_naming(
    source.partition_naming, source.description.index.shards);
}

constexpr void validate_metadata_source_lifecycle_observation(
  const metadata_source_lifecycle_observation& observation)
{
  validate_metadata_source_epoch(observation.source);
  validate_metadata_source_partition_naming(
    observation.partition_naming, observation.source.index.shards);
}

constexpr metadata_source_lifecycle_source metadata_source_lifecycle_source_for(
  const metadata_source_epoch& source,
  const metadata_source_partition_naming partition_naming)
{
  // Copy the bounded description directly; copying and clearing the epoch
  // would needlessly copy its complete partition list:
  return {
    .description = {
      .schema_version = source.schema_version,
      .projection_schema = source.projection_schema,
      .scope = source.scope,
      .epoch = source.epoch,
      .bucket = source.bucket,
      .bucket_marker = source.bucket_marker,
      .bucket_instance_revision = source.bucket_instance_revision,
      .placement_configuration_revision =
        source.placement_configuration_revision,
      .index_generation = source.index_generation,
      .index = source.index,
      .index_pool = source.index_pool,
      .data_pools = source.data_pools
    },
    .partition_naming = partition_naming
  };
}

constexpr metadata_source_lifecycle_source metadata_source_lifecycle_source_for(
  const metadata_source_lifecycle_observation& observation)
{
  return metadata_source_lifecycle_source_for(
    observation.source, observation.partition_naming);
}

// A RADOS pool may be renamed; the bucket instance and marker, pool ID and
// namespace, layout, and generation identify the physical source membership:
constexpr bool same_metadata_source_membership(
  const metadata_source_lifecycle_source& left,
  const metadata_source_lifecycle_source& right) noexcept
{
  const auto& left_source = left.description;
  const auto& right_source = right.description;

  if (left_source.bucket.instance != right_source.bucket.instance ||
      left_source.bucket_marker != right_source.bucket_marker ||
      left_source.index_pool.id != right_source.index_pool.id ||
      left_source.index_pool.ns != right_source.index_pool.ns ||
      left.partition_naming != right.partition_naming) {
    return false;
  }

  if (metadata_source_partition_naming::single == left.partition_naming) {
    return true;
  }

  return left_source.index_generation == right_source.index_generation &&
         left_source.index == right_source.index;
}

constexpr void validate_metadata_source_lifecycle_state(
  const metadata_source_lifecycle_state& state)
{
  if (metadata_source_lifecycle_schema_version != state.schema_version) {
    throw std::runtime_error {
      "SALad metadata source lifecycle has an unsupported schema"
    };
  }

  if (!valid_metadata_source_scope(state.scope) ||
      !valid_metadata_source_bucket(state.bucket) ||
      !valid_metadata_source_lifecycle_operation(state.operation) ||
      0 == state.operation_revision ||
      maximum_metadata_source_retirements < state.retirements.size()) {
    throw std::invalid_argument {
      "SALad metadata source lifecycle state is invalid"
    };
  }

  validate_metadata_source_revision(state.authority_revision);

  switch (state.operation_kind) {
  default:
    throw std::invalid_argument {
      "SALad metadata source lifecycle has an invalid operation kind"
    };
  case metadata_source_lifecycle_operation::creation:
  case metadata_source_lifecycle_operation::change:
  case metadata_source_lifecycle_operation::removal:
    break;
  }

  switch (state.phase) {
  default:
    throw std::invalid_argument {
      "SALad metadata source lifecycle has an invalid phase"
    };
  case metadata_source_lifecycle_phase::stable:
    if (!state.current ||
        state.current->description.epoch != state.operation ||
        state.current->description.bucket_instance_revision !=
          state.authority_revision ||
        metadata_source_lifecycle_operation::removal ==
          state.operation_kind ||
        (metadata_source_lifecycle_operation::creation ==
           state.operation_kind &&
         !state.retirements.empty())) {
      throw std::invalid_argument {
        "SALad stable metadata source lifecycle has invalid operation state"
      };
    }
    break;
  case metadata_source_lifecycle_phase::changing:
    if (metadata_source_lifecycle_operation::removal == state.operation_kind ||
        (metadata_source_lifecycle_operation::creation ==
           state.operation_kind &&
         (state.current || !state.retirements.empty())) ||
        (metadata_source_lifecycle_operation::change ==
           state.operation_kind &&
         !state.current)) {
      throw std::invalid_argument {
        "SALad changing metadata source lifecycle has invalid operation state"
      };
    }

    if (state.current &&
        state.current->description.bucket_instance_revision ==
          state.authority_revision) {
      throw std::invalid_argument {
        "SALad changing lifecycle already has its intended authority"
      };
    }
    break;
  case metadata_source_lifecycle_phase::removing:
    if (metadata_source_lifecycle_operation::removal !=
          state.operation_kind ||
        (!state.current && state.retirements.empty())) {
      throw std::invalid_argument {
        "SALad removing metadata source lifecycle has invalid operation state"
      };
    }
    break;
  case metadata_source_lifecycle_phase::retired:
    if (metadata_source_lifecycle_operation::removal !=
          state.operation_kind ||
        state.current || !state.retirements.empty()) {
      throw std::invalid_argument {
        "SALad retired metadata source lifecycle retains source state"
      };
    }
    break;
  }

  if (state.current) {
    validate_metadata_source_lifecycle_source(*state.current);

    if (state.current->description.scope != state.scope ||
        state.current->description.bucket != state.bucket) {
      throw std::invalid_argument {
        "SALad metadata source lifecycle names another current source"
      };
    }
  }

  for (const auto& [index, retirement] : state.retirements | std::views::enumerate) {
    validate_metadata_source_lifecycle_source(retirement);

    if (retirement.description.scope != state.scope ||
        retirement.description.bucket != state.bucket) {
      throw std::invalid_argument {
        "SALad metadata source retirement names another source"
      };
    }

    if (state.current &&
        same_metadata_source_membership(*state.current, retirement)) {
      throw std::invalid_argument {
        "SALad current metadata source is also pending retirement"
      };
    }

    if (state.current &&
        state.current->description.epoch == retirement.description.epoch) {
      throw std::invalid_argument {
        "SALad current metadata source repeats a retiring epoch"
      };
    }

    if (std::ranges::any_of(state.retirements | std::views::take(index),
          [&retirement](const auto& previous) {
            return retirement.description.epoch == previous.description.epoch ||
                   same_metadata_source_membership(retirement, previous);
          })) {
      throw std::invalid_argument {"SALad metadata source lifecycle repeats a retirement"};
    }
  }
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_SOURCE_LIFECYCLE_H
