// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "keyspace/metadata_source_lifecycle.h"
#include "operation/metadata_source_lifecycle.h"
#include "operation/metadata_source_storage.h"

#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::size_t default_metadata_source_lifecycle_attempts = 16;

template <typename StorageT>
concept metadata_source_lifecycle_storage = requires(
  StorageT& storage,
  const std::set<std::string>& keys,
  const metadata_journal_commit& commit)
{
  { storage.read_metadata_source_rows(keys) } ->
    std::same_as<metadata_source_rows>;
  { storage.commit(commit) } -> std::same_as<bool>;
};

// A stable observation uses native bucket/placement state and initialized index
// members. Native mutation sites may supply their already loaded snapshots
// Each batched retirement must atomically refuse a retained member; partial
// batches must be safe to replay:
template <typename BackendT>
concept metadata_source_lifecycle_backend = requires(
  BackendT& backend,
  const data::bucket_identity& bucket,
  std::optional<std::string_view> previous_epoch,
  const std::string_view source_epoch,
  const metadata_source_lifecycle_source& retirement,
  std::stop_token cancellation)
{
  { backend.observe_stable(
      bucket, previous_epoch, source_epoch, cancellation) } ->
    std::same_as<metadata_source_lifecycle_observation_result>;
  { backend.observe_removal(bucket, cancellation) } ->
    std::same_as<metadata_source_removal_result>;
  { backend.retire_source(bucket, retirement, cancellation) } ->
    std::same_as<metadata_source_retirement_result>;
};

namespace metadata_source_lifecycle_detail {

constexpr std::unexpected<metadata_source_lifecycle_failure> failure(
  const metadata_source_lifecycle_failure_kind kind,
  std::string reason)
{
  return std::unexpected {metadata_source_lifecycle_failure {
    .kind = kind,
    .reason = std::move(reason)
  }};
}

inline std::optional<metadata_source_lifecycle_failure>
observation_interruption_for(
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  if (cancellation.stop_requested()) {
    return metadata_source_lifecycle_failure {
      .kind = metadata_source_lifecycle_failure_kind::cancelled,
      .reason = "metadata source observation was cancelled"
    };
  }

  if (std::chrono::steady_clock::time_point::max() != deadline &&
      deadline <= std::chrono::steady_clock::now()) {
    return metadata_source_lifecycle_failure {
      .kind = metadata_source_lifecycle_failure_kind::source_unavailable,
      .reason = "metadata source observation exceeded its time budget"
    };
  }

  return std::nullopt;
}

template <typename FunctionT>
auto invoke(FunctionT&& function) -> std::invoke_result_t<FunctionT> try
{
  return std::invoke(std::forward<FunctionT>(function));
} catch (const std::system_error& e) {
  return failure(
    metadata_source_lifecycle_failure_kind::source_unavailable, e.what());
} catch (const std::logic_error& e) {
  return failure(
    metadata_source_lifecycle_failure_kind::malformed_state, e.what());
} catch (const std::runtime_error& e) {
  return failure(
    metadata_source_lifecycle_failure_kind::malformed_state, e.what());
}

constexpr metadata_source_lifecycle_progress progress_for(
  const metadata_source_lifecycle_state& state,
  const metadata_source_retirement_progress retirement =
    metadata_source_retirement_progress::none)
{
  return {
    .phase = state.phase,
    .operation_revision = state.operation_revision,
    .retained_sources = state.retirements.size(),
    .retirement = retirement
  };
}

constexpr bool matches_operation(
  const metadata_source_lifecycle_state& state,
  const metadata_source_lifecycle_operation kind,
  const std::string_view operation) noexcept
{
  return kind == state.operation_kind && operation == state.operation;
}

constexpr bool matches_stable_operation(
  const metadata_source_lifecycle_state& state,
  const std::string_view operation) noexcept
{
  return matches_operation(
           state, metadata_source_lifecycle_operation::creation, operation) ||
         matches_operation(
           state, metadata_source_lifecycle_operation::change, operation);
}

constexpr metadata_source_lifecycle_state_result begin_creation(
  const std::optional<metadata_source_lifecycle_state>& observed,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view operation,
  const metadata_source_revision& authority_revision)
{
  if (!observed) {
    return metadata_source_lifecycle_state {
      .scope = scope,
      .bucket = bucket,
      .operation_kind = metadata_source_lifecycle_operation::creation,
      .operation = std::string {operation},
      .authority_revision = authority_revision
    };
  }

  if (matches_operation(
        *observed,
        metadata_source_lifecycle_operation::creation,
        operation) &&
      (metadata_source_lifecycle_phase::changing == observed->phase ||
       metadata_source_lifecycle_phase::stable == observed->phase)) {
    if (authority_revision != observed->authority_revision) {
      return failure(
        metadata_source_lifecycle_failure_kind::authority_mismatch,
        "reopened metadata source creation expects another revision");
    }

    return *observed;
  }

  return failure(
    metadata_source_lifecycle_failure_kind::conflicting_transition,
    "metadata source lifecycle already exists for this bucket instance");
}

constexpr metadata_source_lifecycle_state_result begin_existing_transition(
  const std::optional<metadata_source_lifecycle_state>& observed,
  const std::string_view operation,
  const metadata_source_revision& authority_revision,
  const metadata_source_lifecycle_operation kind,
  const metadata_source_lifecycle_phase active_phase,
  const metadata_source_lifecycle_phase completed_phase)
{
  if (!observed) {
    return failure(
      metadata_source_lifecycle_failure_kind::not_found,
      "metadata source transition has no stable lifecycle evidence");
  }

  if (matches_operation(*observed, kind, operation) &&
      (active_phase == observed->phase ||
       completed_phase == observed->phase)) {
    if (authority_revision != observed->authority_revision) {
      return failure(
        metadata_source_lifecycle_failure_kind::authority_mismatch,
        "reopened metadata source transition expects another revision");
    }

    return *observed;
  }

  if (metadata_source_lifecycle_phase::stable != observed->phase) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source lifecycle is already changing");
  }

  if (maximum_metadata_source_retirements <=
      observed->retirements.size()) {
    return failure(
      metadata_source_lifecycle_failure_kind::retirement_backlog,
      "metadata source retirement backlog must advance first");
  }

  auto next = *observed;
  next.phase = active_phase;
  next.operation_kind = kind;
  next.operation = operation;
  next.authority_revision = authority_revision;

  return next;
}

constexpr metadata_source_lifecycle_state_result begin_change(
  const std::optional<metadata_source_lifecycle_state>& observed,
  const std::string_view operation,
  const metadata_source_revision& authority_revision)
{
  return begin_existing_transition(
    observed,
    operation,
    authority_revision,
    metadata_source_lifecycle_operation::change,
    metadata_source_lifecycle_phase::changing,
    metadata_source_lifecycle_phase::stable);
}

constexpr metadata_source_lifecycle_state_result continue_change(
  const std::optional<metadata_source_lifecycle_state>& observed,
  const std::string_view operation,
  const metadata_source_revision& current_revision,
  const metadata_source_revision& authority_revision)
{
  if (!observed) {
    return failure(
      metadata_source_lifecycle_failure_kind::not_found,
      "metadata source continuation has no durable change intent");
  }

  if (!matches_operation(
        *observed, metadata_source_lifecycle_operation::change, operation) ||
      metadata_source_lifecycle_phase::changing != observed->phase) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source lifecycle is not continuing this change");
  }

  if (authority_revision == observed->authority_revision) {
    return *observed;
  }

  if (current_revision != observed->authority_revision) {
    return failure(
      metadata_source_lifecycle_failure_kind::authority_mismatch,
      "metadata source continuation does not follow its intended revision");
  }

  auto next = *observed;
  next.authority_revision = authority_revision;

  return next;
}

constexpr metadata_source_lifecycle_state_result begin_removal(
  const std::optional<metadata_source_lifecycle_state>& observed,
  const std::string_view operation,
  const metadata_source_revision& expected)
{
  return begin_existing_transition(
    observed,
    operation,
    expected,
    metadata_source_lifecycle_operation::removal,
    metadata_source_lifecycle_phase::removing,
    metadata_source_lifecycle_phase::retired);
}

constexpr metadata_source_lifecycle_state_result publish_stable(
  const metadata_source_lifecycle_state& observed,
  const std::string_view operation,
  const metadata_source_lifecycle_observation& observation)
{
  const auto& source = observation.source;
  auto compact = metadata_source_lifecycle_source_for(observation);

  if (!matches_stable_operation(observed, operation)) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source transition identity changed before completion");
  }

  // Metadata setters can advance the native revision without changing the source
  // Keep the revision that declared this source, rather than churning its epoch:
  compact.description.bucket_instance_revision = observed.authority_revision;

  if (metadata_source_lifecycle_phase::stable == observed.phase) {
    if (observed.current == compact) {
      return observed;
    }

    return failure(
      metadata_source_lifecycle_failure_kind::authority_mismatch,
      "completed metadata source transition reopened with another source");
  }

  if (metadata_source_lifecycle_phase::changing != observed.phase) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source lifecycle is not awaiting stable evidence");
  }

  if (source.bucket != observed.bucket || source.epoch != operation) {
    return failure(
      metadata_source_lifecycle_failure_kind::authority_mismatch,
      "stable metadata source observation has another identity");
  }

  if (source.bucket_instance_revision.tag != observed.authority_revision.tag) {
    return failure(
      metadata_source_lifecycle_failure_kind::authority_mismatch,
      "native metadata source has another revision");
  }

  if (source.bucket_instance_revision.version < observed.authority_revision.version) {
    return failure(
      metadata_source_lifecycle_failure_kind::transition_incomplete,
      "native metadata source has not reached its intended revision");
  }

  for (const auto& retirement : observed.retirements) {
    if (same_metadata_source_membership(compact, retirement)) {
      return failure(
        metadata_source_lifecycle_failure_kind::authority_mismatch,
        "stable metadata source observation reuses retiring members");
    }
  }

  auto next = observed;

  if (next.current &&
      !same_metadata_source_membership(*next.current, compact)) {
    if (maximum_metadata_source_retirements <= next.retirements.size()) {
      return failure(
        metadata_source_lifecycle_failure_kind::retirement_backlog,
        "metadata source transition cannot retain its previous membership");
    }

    next.retirements.push_back(*next.current);
  }

  next.phase = metadata_source_lifecycle_phase::stable;
  next.current = std::move(compact);

  return next;
}

constexpr metadata_source_lifecycle_state_result record_removal(
  const metadata_source_lifecycle_state& observed,
  const std::string_view operation)
{
  if (!matches_operation(
        observed,
        metadata_source_lifecycle_operation::removal,
        operation)) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source removal identity changed before completion");
  }

  if (metadata_source_lifecycle_phase::retired == observed.phase ||
      !observed.current) {
    return observed;
  }

  if (metadata_source_lifecycle_phase::removing != observed.phase) {
    return failure(
      metadata_source_lifecycle_failure_kind::conflicting_transition,
      "metadata source lifecycle is not awaiting removal evidence");
  }

  if (maximum_metadata_source_retirements <= observed.retirements.size()) {
    return failure(
      metadata_source_lifecycle_failure_kind::retirement_backlog,
      "metadata source removal cannot retain its current membership");
  }

  auto next = observed;
  next.retirements.push_back(*next.current);
  next.current.reset();

  return next;
}

constexpr metadata_source_lifecycle_state record_retired_source(
  metadata_source_lifecycle_state state,
  const metadata_source_lifecycle_source& retirement)
{
  if (state.retirements.empty() ||
      state.retirements.front() != retirement) {
    throw std::runtime_error {
      "SALad metadata source retirement changed unexpectedly"
    };
  }

  state.retirements.erase(std::begin(state.retirements));

  if (metadata_source_lifecycle_phase::removing == state.phase &&
      !state.current && state.retirements.empty()) {
    state.phase = metadata_source_lifecycle_phase::retired;
  }

  return state;
}

} // namespace metadata_source_lifecycle_detail

template <metadata_source_lifecycle_storage StorageT,
          metadata_source_lifecycle_backend BackendT>
class basic_metadata_source_lifecycle final {
  struct lifecycle_rows final {
    std::optional<std::uint64_t> object_version;
    std::optional<metadata_source_lifecycle_state> state;
  };

  StorageT& storage;
  BackendT& backend;
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  std::size_t maximum_attempts;

 public:
  explicit basic_metadata_source_lifecycle(
    StorageT& storage,
    BackendT& backend,
    data::metadata_source_scope scope,
    data::bucket_identity bucket,
    const std::size_t maximum_attempts =
      default_metadata_source_lifecycle_attempts)
    : storage(storage),
      backend(backend),
      scope(std::move(scope)),
      bucket(std::move(bucket)),
      maximum_attempts(maximum_attempts)
  {
    if (!valid_metadata_source_scope(this->scope) ||
        !valid_metadata_source_bucket(this->bucket) ||
        0 == maximum_attempts) {
      throw std::invalid_argument {
        "SALad metadata source lifecycle requires a source identity and conflict attempt"
      };
    }
  }

  metadata_source_lifecycle_result begin_creation(
    const std::string_view operation,
    const metadata_source_revision& authority_revision,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_result {
      if (!valid_metadata_source_revision(authority_revision)) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::invalid_request,
          "metadata source creation requires a valid authority revision");
      }

      return update(
        operation,
        cancellation,
        [&](const auto& observed) {
          return metadata_source_lifecycle_detail::begin_creation(
            observed, scope, bucket, operation, authority_revision);
        });
    });
  }

  metadata_source_lifecycle_result begin_change(
    const std::string_view operation,
    const metadata_source_revision& authority_revision,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_result {
      if (!valid_metadata_source_revision(authority_revision)) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::invalid_request,
          "metadata source change requires a valid intended revision");
      }

      return update(
        operation,
        cancellation,
        [&](const auto& observed) {
          return metadata_source_lifecycle_detail::begin_change(
            observed, operation, authority_revision);
        });
    });
  }

  metadata_source_lifecycle_result continue_change(
    const std::string_view operation,
    const metadata_source_revision& current_revision,
    const metadata_source_revision& authority_revision,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_result {
      if (!valid_metadata_source_revision(current_revision) ||
          !valid_metadata_source_revision(authority_revision) ||
          current_revision == authority_revision) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::invalid_request,
          "metadata source continuation requires distinct valid revisions");
      }

      return update(
        operation,
        cancellation,
        [&](const auto& observed) {
          return metadata_source_lifecycle_detail::continue_change(
            observed, operation, current_revision, authority_revision);
        });
    });
  }

  metadata_source_lifecycle_result publish_stable(
    const std::string_view operation,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&] {
      return complete_stable(operation, cancellation);
    });
  }

  metadata_source_lifecycle_result begin_removal(
    const std::string_view operation,
    const metadata_source_revision& expected,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_result {
      if (!valid_metadata_source_revision(expected)) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::invalid_request,
          "metadata source removal requires a valid authority revision");
      }

      return update(
        operation,
        cancellation,
        [&](const auto& observed) {
          return metadata_source_lifecycle_detail::begin_removal(
            observed, operation, expected);
        });
    });
  }

  metadata_source_lifecycle_result confirm_removal(
    const std::string_view operation,
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&] {
      return complete_removed(operation, cancellation);
    });
  }

  metadata_source_lifecycle_result advance_retirement(
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&] {
      return retire_next(cancellation);
    });
  }

  metadata_source_lifecycle_result recover(
    const std::stop_token cancellation = {})
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_result {
      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source lifecycle recovery was cancelled");
      }

      const auto rows = read_lifecycle();

      if (!rows.state) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::not_found,
          "metadata source lifecycle does not exist");
      }

      switch (rows.state->phase) {
      default:
        throw std::runtime_error {
          "SALad metadata source lifecycle has an invalid recovery phase"
        };
      case metadata_source_lifecycle_phase::changing:
        return complete_stable(rows.state->operation, cancellation);
      case metadata_source_lifecycle_phase::removing:
        if (!rows.state->current) {
          return retire_next(cancellation);
        }

        return complete_removed(rows.state->operation, cancellation);
      case metadata_source_lifecycle_phase::stable:
        return retire_next(cancellation);
      case metadata_source_lifecycle_phase::retired:
        return metadata_source_lifecycle_detail::progress_for(*rows.state);
      }
    });
  }

  metadata_source_lifecycle_status_result status()
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_status_result {
      const auto rows = read_lifecycle();

      if (!rows.state) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::not_found,
          "metadata source lifecycle does not exist");
      }

      return metadata_source_lifecycle_status {
        .phase = rows.state->phase,
        .operation_kind = rows.state->operation_kind,
        .operation = rows.state->operation
      };
    });
  }

  metadata_source_lifecycle_epoch_result open_epoch(
    const std::stop_token cancellation = {},
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max())
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_epoch_result {
      for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
           ++attempt) {
        if (auto interruption =
              metadata_source_lifecycle_detail::observation_interruption_for(
                cancellation, deadline)) {
          return std::unexpected(std::move(*interruption));
        }

        const auto rows = read_lifecycle();

        if (!rows.state ||
            metadata_source_lifecycle_phase::stable != rows.state->phase ||
            !rows.state->current) {
          const auto kind = rows.state
            ? metadata_source_lifecycle_failure_kind::transition_incomplete
            : metadata_source_lifecycle_failure_kind::not_found;

          return metadata_source_lifecycle_detail::failure(
            kind,
            "metadata source lifecycle is not stable");
        }

        const auto source_epoch = std::string_view {
          rows.state->current->description.epoch
        };

        if (auto interruption =
              metadata_source_lifecycle_detail::observation_interruption_for(
                cancellation, deadline)) {
          return std::unexpected(std::move(*interruption));
        }

        auto observed = backend.observe_stable(
          bucket, source_epoch, source_epoch, cancellation);

        if (!observed) {
          return std::unexpected(std::move(observed.error()));
        }

        observed->source.bucket_instance_revision =
          rows.state->current->description.bucket_instance_revision;
        observed->source.placement_configuration_revision =
          rows.state->current->description.placement_configuration_revision;

        const auto& declared = rows.state->current->description;
        const auto& index_pool = observed->source.index_pool;
        if (1 == observed->source.data_pools.size() &&
            same_metadata_source_pool(declared.index_pool, {index_pool.id, index_pool.ns}) &&
            metadata_source_pools_cover(declared.data_pools, observed->source.data_pools) &&
            (index_pool != declared.index_pool || observed->source.data_pools != declared.data_pools)) {
          validate_metadata_source_pool(index_pool);
          validate_metadata_source_pool(observed->source.data_pools.front());
          // Retain registered physical sources; names and unused tail classes do not retarget them:
          if (index_pool != declared.index_pool) {
            observed->source.index_pool = declared.index_pool;
          }
          if (observed->source.data_pools != declared.data_pools) {
            observed->source.data_pools = declared.data_pools;
          }
        }

        auto epoch = metadata_source_cut_detail::consume_source_epoch(
          std::move(observed->source));
        validate_metadata_source_partition_naming(
          observed->partition_naming, epoch->index.shards);

        if (*rows.state->current !=
            metadata_source_lifecycle_source_for(
              *epoch, observed->partition_naming)) {
          return metadata_source_lifecycle_detail::failure(
            metadata_source_lifecycle_failure_kind::authority_mismatch,
            "native metadata source no longer matches stable lifecycle evidence");
        }

        if (auto interruption =
              metadata_source_lifecycle_detail::observation_interruption_for(
                cancellation, deadline)) {
          return std::unexpected(std::move(*interruption));
        }

        const auto confirmed = read_lifecycle();

        if (auto interruption =
              metadata_source_lifecycle_detail::observation_interruption_for(
                cancellation, deadline)) {
          return std::unexpected(std::move(*interruption));
        }

        if (rows.object_version == confirmed.object_version &&
            rows.state == confirmed.state) {
          return epoch;
        }
      }

      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::conflict_retry_limit,
        "metadata source observation exceeded its conflict retry limit");
    });
  }

  // Read the compact stable source binding without materializing or probing
  // every partition. A caller needing data-plane evidence must still sample
  // its selected partition, recheck native authority, and finally confirm this
  // lifecycle binding:
  metadata_source_lifecycle_source_result open_stable_source(
    const std::stop_token cancellation = {},
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max())
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_source_result {
      if (auto interruption =
            metadata_source_lifecycle_detail::observation_interruption_for(
              cancellation, deadline)) {
        return std::unexpected(std::move(*interruption));
      }

      const auto rows = read_lifecycle();

      if (!rows.state ||
          metadata_source_lifecycle_phase::stable != rows.state->phase ||
          !rows.state->current) {
        const auto kind = rows.state
          ? metadata_source_lifecycle_failure_kind::transition_incomplete
          : metadata_source_lifecycle_failure_kind::not_found;

        return metadata_source_lifecycle_detail::failure(
          kind,
          "metadata source lifecycle is not stable");
      }

      validate_metadata_source_lifecycle_source(*rows.state->current);

      if (auto interruption =
            metadata_source_lifecycle_detail::observation_interruption_for(
              cancellation, deadline)) {
        return std::unexpected(std::move(*interruption));
      }

      return *rows.state->current;
    });
  }

  // Confirm at the caller's final admission boundary that the compact source
  // remains the stable lifecycle source:
  metadata_source_lifecycle_confirmation_result confirm_stable_source(
    const metadata_source_lifecycle_source& source,
    const std::stop_token cancellation = {},
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max())
  {
    return metadata_source_lifecycle_detail::invoke([&]
      -> metadata_source_lifecycle_confirmation_result {
      if (auto interruption =
            metadata_source_lifecycle_detail::observation_interruption_for(
              cancellation, deadline)) {
        return std::unexpected(std::move(*interruption));
      }

      const auto rows = read_lifecycle();

      if (!rows.state ||
          metadata_source_lifecycle_phase::stable != rows.state->phase ||
          !rows.state->current) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::transition_incomplete,
          "metadata source lifecycle is no longer stable");
      }

      if (*rows.state->current != source) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::authority_mismatch,
          "metadata source lifecycle changed during admission");
      }

      return {};
    });
  }

 private:
  lifecycle_rows read_lifecycle()
  {
    const auto state_key = key::metadata_source_lifecycle_state_key();
    auto rows = storage.read_metadata_source_rows({
      std::string {datum::key::key_view(state_key)}
    });
    auto state = metadata_source_value<metadata_source_lifecycle_state>(
      rows, state_key);

    if (state) {
      validate_metadata_source_lifecycle_state(*state);

      if (state->scope != scope || state->bucket != bucket) {
        throw std::runtime_error {
          "SALad metadata source ledger belongs to another source"
        };
      }
    }

    return {
      .object_version = rows.object_version,
      .state = std::move(state)
    };
  }

  bool commit_state(
    const lifecycle_rows& observed,
    metadata_source_lifecycle_state& state)
  {
    if (std::numeric_limits<std::uint64_t>::max() ==
        state.operation_revision) {
      throw std::overflow_error {
        "SALad metadata source lifecycle revision overflow"
      };
    }

    ++state.operation_revision;
    validate_metadata_source_lifecycle_state(state);

    const auto commit =
      metadata_source_storage_detail::metadata_source_commit_for(
        observed.object_version,
        std::pair {
          key::metadata_source_lifecycle_state_key(), state
        });

    return storage.commit(commit);
  }

  metadata_source_lifecycle_result update(
    const std::string_view operation,
    const std::stop_token cancellation,
    auto&& transition)
  {
    if (!valid_metadata_source_lifecycle_operation(operation)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata source lifecycle request has an invalid identity");
    }

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source lifecycle request was cancelled");
      }

      auto rows = read_lifecycle();
      auto next = std::invoke(transition, rows.state);

      if (!next) {
        return std::unexpected(std::move(next.error()));
      }

      if (rows.state && *rows.state == *next) {
        return metadata_source_lifecycle_detail::progress_for(*next);
      }

      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source lifecycle request was cancelled");
      }

      if (commit_state(rows, *next)) {
        return metadata_source_lifecycle_detail::progress_for(*next);
      }
    }

    return metadata_source_lifecycle_detail::failure(
      metadata_source_lifecycle_failure_kind::conflict_retry_limit,
      "metadata source lifecycle exceeded its conflict retry limit");
  }

  metadata_source_lifecycle_result complete_stable(
    const std::string_view operation,
    const std::stop_token cancellation)
  {
    if (!valid_metadata_source_lifecycle_operation(operation)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata source completion has an invalid identity");
    }

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source completion was cancelled");
      }

      auto rows = read_lifecycle();

      if (!rows.state) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::not_found,
          "metadata source completion has no transition intent");
      }

      const auto matching_operation =
        metadata_source_lifecycle_detail::matches_stable_operation(
          *rows.state, operation);

      if (metadata_source_lifecycle_phase::stable == rows.state->phase &&
          matching_operation) {
        return metadata_source_lifecycle_detail::progress_for(*rows.state);
      }

      if (metadata_source_lifecycle_phase::changing != rows.state->phase ||
          !matching_operation) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::conflicting_transition,
          "metadata source transition identity changed before completion");
      }

      const auto previous_epoch = rows.state->current
        ? std::optional<std::string_view> {
            rows.state->current->description.epoch
          }
        : std::nullopt;
      auto observed = backend.observe_stable(
        bucket, previous_epoch, operation, cancellation);

      if (!observed) {
        return std::unexpected(std::move(observed.error()));
      }

      validate_metadata_source_lifecycle_observation(*observed);
      auto next = metadata_source_lifecycle_detail::publish_stable(
        *rows.state, operation, *observed);

      if (!next) {
        return std::unexpected(std::move(next.error()));
      }

      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source completion was cancelled");
      }

      if (commit_state(rows, *next)) {
        return metadata_source_lifecycle_detail::progress_for(*next);
      }
    }

    return metadata_source_lifecycle_detail::failure(
      metadata_source_lifecycle_failure_kind::conflict_retry_limit,
      "metadata source completion exceeded its conflict retry limit");
  }

  metadata_source_lifecycle_result complete_removed(
    const std::string_view operation,
    const std::stop_token cancellation)
  {
    if (!valid_metadata_source_lifecycle_operation(operation)) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::invalid_request,
        "metadata source removal completion has an invalid identity");
    }

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source removal completion was cancelled");
      }

      auto rows = read_lifecycle();

      if (!rows.state) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::not_found,
          "metadata source removal has no durable intent");
      }

      if (!metadata_source_lifecycle_detail::matches_operation(
            *rows.state,
            metadata_source_lifecycle_operation::removal,
            operation)) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::conflicting_transition,
          "metadata source lifecycle is not removing this operation");
      }

      if (metadata_source_lifecycle_phase::retired == rows.state->phase ||
          (metadata_source_lifecycle_phase::removing == rows.state->phase &&
           !rows.state->current)) {
        return metadata_source_lifecycle_detail::progress_for(*rows.state);
      }

      if (metadata_source_lifecycle_phase::removing != rows.state->phase) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::conflicting_transition,
          "metadata source lifecycle is not awaiting removal evidence");
      }

      auto observed = backend.observe_removal(bucket, cancellation);

      if (!observed) {
        return std::unexpected(std::move(observed.error()));
      }

      if (metadata_source_removal_observation::present == *observed) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::transition_incomplete,
          "native bucket-instance authority is still present");
      }

      auto next = metadata_source_lifecycle_detail::record_removal(
        *rows.state, operation);

      if (!next) {
        return std::unexpected(std::move(next.error()));
      }

      if (cancellation.stop_requested()) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::cancelled,
          "metadata source removal completion was cancelled");
      }

      if (commit_state(rows, *next)) {
        return metadata_source_lifecycle_detail::progress_for(*next);
      }
    }

    return metadata_source_lifecycle_detail::failure(
      metadata_source_lifecycle_failure_kind::conflict_retry_limit,
      "metadata source removal exceeded its conflict retry limit");
  }

  metadata_source_lifecycle_result retire_next(
    const std::stop_token cancellation)
  {
    if (cancellation.stop_requested()) {
      return metadata_source_lifecycle_detail::failure(
        metadata_source_lifecycle_failure_kind::cancelled,
        "metadata source retirement was cancelled");
    }

    auto attempted = std::optional<std::string> {};

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      auto rows = read_lifecycle();

      if (!rows.state) {
        return metadata_source_lifecycle_detail::failure(
          metadata_source_lifecycle_failure_kind::not_found,
          "metadata source lifecycle does not exist");
      }

      if (rows.state->retirements.empty()) {
        return metadata_source_lifecycle_detail::progress_for(
          *rows.state,
          attempted
            ? metadata_source_retirement_progress::advanced
            : metadata_source_retirement_progress::none);
      }

      const auto& retirement = rows.state->retirements.front();

      if (attempted && *attempted != retirement.description.epoch) {
        return metadata_source_lifecycle_detail::progress_for(
          *rows.state, metadata_source_retirement_progress::advanced);
      }

      attempted = retirement.description.epoch;
      auto retired = backend.retire_source(bucket, retirement, cancellation);

      if (!retired) {
        return std::unexpected(std::move(retired.error()));
      }

      if (metadata_source_retirement_outcome::blocked == *retired) {
        return metadata_source_lifecycle_detail::progress_for(
          *rows.state, metadata_source_retirement_progress::blocked);
      }

      auto next = metadata_source_lifecycle_detail::record_retired_source(
        *rows.state, retirement);

      if (commit_state(rows, next)) {
        return metadata_source_lifecycle_detail::progress_for(
          next, metadata_source_retirement_progress::advanced);
      }
    }

    return metadata_source_lifecycle_detail::failure(
      metadata_source_lifecycle_failure_kind::conflict_retry_limit,
      "metadata source retirement exceeded its conflict retry limit");
  }
};

template <typename ServiceT>
concept metadata_source_lifecycle_service = requires(
  ServiceT& service,
  const std::string_view operation,
  const metadata_source_revision& current_revision,
  const metadata_source_revision& authority_revision,
  std::stop_token cancellation)
{
  { service.begin_creation(operation, authority_revision, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.begin_change(
      operation, authority_revision, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.continue_change(
      operation, current_revision, authority_revision, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.publish_stable(operation, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.begin_removal(operation, current_revision, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.confirm_removal(operation, cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.advance_retirement(cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.recover(cancellation) } ->
    std::same_as<metadata_source_lifecycle_result>;
  { service.status() } ->
    std::same_as<metadata_source_lifecycle_status_result>;
  { service.open_epoch(cancellation) } ->
    std::same_as<metadata_source_lifecycle_epoch_result>;
};

} // namespace rgw::salad::operation
