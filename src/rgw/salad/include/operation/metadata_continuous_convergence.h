// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_convergence_service.h"

#include <algorithm>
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
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

struct metadata_continuous_request final {
  metadata_convergence_request generation;
  validated::source_epoch epoch;
  std::uint32_t partition = 0;

  bool operator==(const metadata_continuous_request&) const = default;
};

struct metadata_continuous_position final {
  metadata_source_work_position work_closed_through;
  metadata_source_event_position events_applied_through;

  constexpr bool operator==(
    const metadata_continuous_position&) const = default;
};

// Each event is a complete canonical update. Applying the events and the
// resulting position in one target transaction makes a repeated batch safe:
struct metadata_continuous_batch final {
  metadata_source_epoch_partition partition;
  metadata_continuous_position before;
  metadata_source_work_position work_closed_through;
  metadata_source_event_position source_event_high_water;
  metadata_source_event_position through;
  std::vector<metadata_capture_event_record> events;

  constexpr bool operator==(const metadata_continuous_batch&) const = default;
};

struct metadata_continuous_source_pending final {
  constexpr bool operator==(const metadata_continuous_source_pending&) const =
    default;
};

using metadata_continuous_source_progress =
  std::variant<metadata_continuous_source_pending, metadata_continuous_batch>;

enum struct metadata_continuous_failure_kind : std::uint8_t {
  invalid_request,
  source_unavailable,
  target_unavailable,
  authority_mismatch,
  source_invalidated,
  projection_ineligible,
  malformed_state,
  cancelled,
  schema_incompatible,
  outcome_unknown,
  may_complete_later
};

struct metadata_continuous_failure final {
  metadata_continuous_failure_kind kind =
    metadata_continuous_failure_kind::source_unavailable;
  std::string reason;

  constexpr bool operator==(
    const metadata_continuous_failure&) const = default;
};

using metadata_continuous_source_result =
  std::expected<metadata_continuous_source_progress,
                metadata_continuous_failure>;
using metadata_continuous_position_result =
  std::expected<metadata_continuous_position, metadata_continuous_failure>;

struct metadata_continuous_retention final {
  // Another bounded call is required to finish physical event collection:
  bool collection_pending = false;

  constexpr bool operator==(
    const metadata_continuous_retention&) const = default;
};

using metadata_continuous_retention_result =
  std::expected<metadata_continuous_retention, metadata_continuous_failure>;
using metadata_continuous_effect_result =
  std::expected<void, metadata_continuous_failure>;

// Source pending covers unresolved native work and bounded collection backlog:
enum struct metadata_continuous_status : std::uint8_t {
  synchronized,
  advanced,
  source_pending,
  quarantined
};

struct metadata_continuous_progress final {
  metadata_continuous_status status =
    metadata_continuous_status::synchronized;
  metadata_continuous_position position;
  std::size_t events_covered = 0;

  constexpr bool operator==(
    const metadata_continuous_progress&) const = default;
};

using metadata_continuous_result =
  std::expected<metadata_continuous_progress, metadata_continuous_failure>;

inline void validate_metadata_continuous_request(
  const metadata_continuous_request& request)
{
  if (!valid_metadata_convergence_request(request.generation) ||
      std::size(request.epoch->partitions) <= request.partition) {
    throw std::invalid_argument {
      "SALad continuous metadata request is invalid"
    };
  }

  if (request.generation.capture.scope != request.epoch->scope ||
      request.generation.capture.bucket != request.epoch->bucket) {
    throw std::invalid_argument {
      "SALad continuous metadata request names another source"
    };
  }
}

namespace validated {

// A checked request owns a copy; source aliases cannot change its binding:
class continuous_request final {
  const metadata_continuous_request value;

  explicit continuous_request(const metadata_continuous_request& candidate)
    : value(candidate)
  {}

public:
  continuous_request(const continuous_request&) = default;
  continuous_request(continuous_request&&) = delete;
  continuous_request& operator=(const continuous_request&) = delete;
  continuous_request& operator=(continuous_request&&) = delete;

  bool operator==(const continuous_request&) const = default;

  static continuous_request from(const metadata_continuous_request& candidate)
  {
    validate_metadata_continuous_request(candidate);
    return continuous_request {candidate};
  }

  const metadata_continuous_request& get() const& noexcept
  {
    return value;
  }

  const metadata_continuous_request& get() const&& = delete;
};

} // namespace validated

namespace detail {

inline void validate_metadata_continuous_batch(
  const metadata_continuous_request& request,
  const metadata_continuous_batch& batch)
{
  validate_metadata_source_epoch_partition(batch.partition);

  if (batch.partition != request.epoch->partitions[request.partition] ||
      batch.work_closed_through < batch.before.work_closed_through ||
      batch.through < batch.before.events_applied_through ||
      batch.source_event_high_water < batch.through ||
      std::size(batch.events) > maximum_metadata_capture_page_records) {
    throw std::invalid_argument {
      "SALad continuous metadata batch is inconsistent"
    };
  }

  validate_metadata_capture_event_sequence(
    batch.events, batch.before.events_applied_through, batch.through);
  validate_metadata_capture_event_source(
    batch.events, request.epoch->bucket);
}

} // namespace detail

inline void validate_metadata_continuous_batch(
  const metadata_continuous_request& request,
  const metadata_continuous_batch& batch)
{
  validate_metadata_continuous_request(request);
  detail::validate_metadata_continuous_batch(request, batch);
}

namespace validated {

class continuous_update;

} // namespace validated

namespace detail {

validated::continuous_update consume_continuous_update(
  const validated::continuous_request& request,
  metadata_continuous_batch&& batch);

} // namespace detail

namespace validated {

// Owns a source batch checked against one validated request:
class continuous_update final {
  continuous_request bound_request;
  const metadata_continuous_batch bound_batch;

  friend validated::continuous_update detail::consume_continuous_update(
    const validated::continuous_request&, metadata_continuous_batch&&);

  continuous_update(
    const continuous_request& request,
    const metadata_continuous_batch& batch)
    : bound_request(request), bound_batch(batch)
  {}

  continuous_update(
    const continuous_request& request,
    metadata_continuous_batch&& batch)
    : bound_request(request), bound_batch(std::move(batch))
  {}

 public:
  continuous_update(const continuous_update&) = delete;
  continuous_update(continuous_update&&) = delete;

  continuous_update& operator=(const continuous_update&) = delete;
  continuous_update& operator=(continuous_update&&) = delete;

  [[nodiscard]] static continuous_update from(
    const continuous_request& request,
    const metadata_continuous_batch& batch)
  {
    detail::validate_metadata_continuous_batch(request.get(), batch);

    // The copy severs aliases into the event vector after validation.
    return continuous_update {request, batch};
  }

  [[nodiscard]] const metadata_continuous_request& request() const noexcept
  {
    return bound_request.get();
  }

  [[nodiscard]] const metadata_continuous_batch& batch() const noexcept
  {
    return bound_batch;
  }
};

} // namespace validated

namespace detail {

// The service exclusively owns batches returned by its trusted source, so it
// can transfer their storage after validation without preserving aliases:
inline validated::continuous_update consume_continuous_update(
  const validated::continuous_request& request,
  metadata_continuous_batch&& batch)
{
  detail::validate_metadata_continuous_batch(request.get(), batch);

  return validated::continuous_update {request, std::move(batch)};
}

} // namespace detail

template <typename SourceT>
concept metadata_continuous_source = requires(
  SourceT& source,
  const validated::continuous_request& request,
  const metadata_continuous_position& position,
  std::stop_token cancellation)
{
  { source.advance(request, position, cancellation) } ->
    std::same_as<metadata_continuous_source_result>;
  { source.retain(request, position, cancellation) } ->
    std::same_as<metadata_continuous_retention_result>;
};

template <typename TargetT>
concept metadata_continuous_target = requires(
  TargetT& target,
  const validated::continuous_request& request,
  const validated::continuous_update& update,
  const std::string& reason,
  std::stop_token cancellation)
{
  { target.observe(request, cancellation) } ->
    std::same_as<metadata_continuous_position_result>;
  { target.apply(update, cancellation) } ->
    std::same_as<metadata_continuous_position_result>;
  { target.quarantine(request, reason, cancellation) } ->
    std::same_as<metadata_continuous_effect_result>;
};

template <metadata_continuous_source SourceT,
          metadata_continuous_target TargetT>
class basic_metadata_continuous_service final {
  SourceT& source;
  TargetT& target;

 public:
  basic_metadata_continuous_service(SourceT& source, TargetT& target)
    : source(source), target(target)
  {}

  [[nodiscard]] metadata_continuous_result advance(
    const metadata_continuous_request& request,
    const std::stop_token cancellation = {})
  try
  {
    return advance(
      validated::continuous_request::from(request), cancellation);
  } catch (const std::logic_error& error) {
    return std::unexpected(metadata_continuous_failure {
      .kind = metadata_continuous_failure_kind::invalid_request,
      .reason = error.what()
    });
  } catch (const std::runtime_error& error) {
    return std::unexpected(metadata_continuous_failure {
      .kind = metadata_continuous_failure_kind::malformed_state,
      .reason = error.what()
    });
  }

  [[nodiscard]] metadata_continuous_result advance(
    const validated::continuous_request& checked_request,
    const std::stop_token cancellation = {})
  try
  {
    auto current = target.observe(checked_request, cancellation);

    if (!current) {
      return std::unexpected(std::move(current.error()));
    }

    auto retained = source.retain(checked_request, *current, cancellation);

    if (!retained) {
      return handle_source_failure(
        checked_request, *current, std::move(retained.error()), cancellation);
    }

    auto next = source.advance(checked_request, *current, cancellation);

    if (!next) {
      return handle_source_failure(
        checked_request, *current, std::move(next.error()), cancellation);
    }

    if (std::holds_alternative<metadata_continuous_source_pending>(*next)) {
      return metadata_continuous_progress {
        .status = metadata_continuous_status::source_pending,
        .position = *current
      };
    }

    auto batch = std::get<metadata_continuous_batch>(std::move(*next));

    if (batch.before != *current) {
      return std::unexpected(metadata_continuous_failure {
        .kind = metadata_continuous_failure_kind::malformed_state,
        .reason = "continuous metadata source began at another position"
      });
    }

    const auto update = detail::consume_continuous_update(
      checked_request, std::move(batch));
    const auto& checked_batch = update.batch();

    if (checked_batch.work_closed_through <= current->work_closed_through &&
        checked_batch.source_event_high_water <=
          current->events_applied_through) {
      return metadata_continuous_progress {
        .status = retained->collection_pending
          ? metadata_continuous_status::source_pending
          : metadata_continuous_status::synchronized,
        .position = *current
      };
    }

    auto applied = target.apply(update, cancellation);

    if (!applied) {
      if (metadata_continuous_failure_kind::projection_ineligible ==
            applied.error().kind) {
        return quarantine_generation(
          checked_request, *current, applied.error().reason, cancellation);
      }

      return std::unexpected(std::move(applied.error()));
    }

    if (applied->work_closed_through < current->work_closed_through ||
        applied->events_applied_through < current->events_applied_through) {
      return std::unexpected(metadata_continuous_failure {
        .kind = metadata_continuous_failure_kind::malformed_state,
        .reason = "continuous metadata target progress regressed"
      });
    }

    retained = source.retain(checked_request, *applied, cancellation);

    if (!retained) {
      return handle_source_failure(
        checked_request, *applied, std::move(retained.error()), cancellation);
    }

    const auto projection_synchronized =
      checked_batch.work_closed_through <= applied->work_closed_through &&
      checked_batch.source_event_high_water <= applied->events_applied_through;
    auto status = metadata_continuous_status::advanced;

    if (projection_synchronized) {
      status = retained->collection_pending
        ? metadata_continuous_status::source_pending
        : metadata_continuous_status::synchronized;
    }

    const auto events_covered = std::min(
      checked_batch.through.value, applied->events_applied_through.value);

    return metadata_continuous_progress {
      .status = status,
      .position = *applied,
      .events_covered = static_cast<std::size_t>(
        events_covered - current->events_applied_through.value)
    };
  } catch (const std::logic_error& error) {
    return std::unexpected(metadata_continuous_failure {
      .kind = metadata_continuous_failure_kind::malformed_state,
      .reason = error.what()
    });
  } catch (const std::runtime_error& error) {
    return std::unexpected(metadata_continuous_failure {
      .kind = metadata_continuous_failure_kind::malformed_state,
      .reason = error.what()
    });
  }

 private:
  metadata_continuous_result quarantine_generation(
    const validated::continuous_request& request,
    const metadata_continuous_position position,
    const std::string& reason,
    const std::stop_token cancellation)
  {
    auto quarantined = target.quarantine(request, reason, cancellation);

    if (!quarantined) {
      return std::unexpected(std::move(quarantined.error()));
    }

    return metadata_continuous_progress {
      .status = metadata_continuous_status::quarantined,
      .position = position
    };
  }

  metadata_continuous_result handle_source_failure(
    const validated::continuous_request& request,
    const metadata_continuous_position position,
    metadata_continuous_failure failure,
    const std::stop_token cancellation)
  {
    if (metadata_continuous_failure_kind::source_invalidated != failure.kind) {
      return std::unexpected(std::move(failure));
    }

    return quarantine_generation(
      request, position, failure.reason, cancellation);
  }
};

} // namespace rgw::salad::operation
