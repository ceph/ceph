// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_source_producer.h"

#include <algorithm>
#include <concepts>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>

namespace rgw::salad::operation {

enum struct metadata_source_repair_status : std::uint8_t {
  ready,
  deferred,
  exhausted,
  terminal
};

enum struct metadata_source_repair_failure_kind : std::uint8_t {
  retry,
  invalidate
};

struct metadata_source_repair_failure final {
  metadata_source_repair_failure_kind kind =
    metadata_source_repair_failure_kind::retry;
  std::string reason;
};

struct metadata_source_repair_policy final {
  std::uint32_t maximum_attempts = 8;

  // Backoff intervals use nanoseconds:
  std::uint64_t initial_backoff = 1'000'000'000;
  std::uint64_t maximum_backoff = 60'000'000'000;
};

struct metadata_source_repair_plan final {
  metadata_source_work work;
  metadata_source_repair_status status =
    metadata_source_repair_status::ready;
};

using metadata_source_repair_result =
  std::expected<metadata_source_work_transition,
                metadata_source_repair_failure>;

struct metadata_source_repair_pass final {
  metadata_source_partition_state partition;
  metadata_source_work_position after;
  metadata_source_work_position next;
  std::uint32_t examined = 0;
  std::uint32_t waiting = 0;
  std::uint32_t resolved = 0;
  std::uint32_t deferred = 0;
  std::uint32_t invalidated = 0;
  bool truncated = false;
};

template <typename PartitionT>
concept metadata_source_repair_partition = requires(
  PartitionT& partition,
  metadata_source_work_position after,
  std::uint32_t maximum,
  const metadata_source_work& work,
  std::uint64_t retry_after,
  std::string reason)
{
  { partition.read_open(after, maximum) } ->
    std::same_as<metadata_source_work_page>;
  { partition.defer(work, retry_after) } ->
    std::same_as<metadata_source_work_transition>;
  { partition.invalidate(work, std::move(reason)) } ->
    std::same_as<metadata_source_work_transition>;
};

template <typename ResolverT>
concept metadata_source_repair_resolver = requires(
  ResolverT& resolve,
  const metadata_source_work& work)
{
  { std::invoke(resolve, work) } ->
    std::same_as<metadata_source_repair_result>;
};

constexpr bool same_metadata_source_work_identity(
  const metadata_source_work& left,
  const metadata_source_work& right) noexcept
{
  return left.schema_version == right.schema_version &&
         left.position == right.position && left.token == right.token &&
         left.object == right.object && left.locator == right.locator &&
         left.kind == right.kind;
}

constexpr void validate_metadata_source_work_transition(
  const metadata_source_work& expected,
  const metadata_source_partition_state& previous,
  const metadata_source_work_transition& transition)
{
  validate_metadata_source_partition_state(transition.partition);
  validate_metadata_source_work(transition.work);
  if (!same_metadata_source_work_identity(expected, transition.work) ||
      transition.partition.work_high_water < previous.work_high_water ||
      transition.partition.event_high_water < previous.event_high_water ||
      transition.partition.invalidation_generation <
        previous.invalidation_generation ||
      (transition.partition.invalidation_generation ==
         previous.invalidation_generation &&
       transition.partition.invalidation_reason !=
         previous.invalidation_reason) ||
      transition.partition.work_high_water < transition.work.position) {
    throw std::runtime_error {
      "SALad metadata source repair returned an invalid transition"
    };
  }

  if (const auto *published =
        std::get_if<metadata_source_work_published>(&transition.work.state);
      published &&
      ((!transition.replayed &&
        published->event <= previous.event_high_water) ||
       transition.partition.event_high_water < published->event)) {
    throw std::runtime_error {
      "SALad metadata source repair returned an uncommitted publication"
    };
  }

  if (std::holds_alternative<metadata_source_work_no_op>(
        transition.work.state) && !transition.replayed) {
    throw std::runtime_error {
      "SALad metadata source repair invented a no-op result"
    };
  }

  if (const auto *invalidated =
        std::get_if<metadata_source_work_invalidated>(
          &transition.work.state);
      invalidated &&
      ((!transition.replayed &&
        invalidated->generation <= previous.invalidation_generation) ||
       transition.partition.invalidation_generation <
         invalidated->generation ||
       (transition.partition.invalidation_generation ==
          invalidated->generation &&
        transition.partition.invalidation_reason != invalidated->reason))) {
    throw std::runtime_error {
      "SALad metadata source repair returned an uncommitted invalidation"
    };
  }
}

constexpr void validate_metadata_source_repair_policy(
  const metadata_source_repair_policy& policy)
{
  if (0 == policy.maximum_attempts ||
      maximum_metadata_source_repair_attempts < policy.maximum_attempts ||
      0 == policy.initial_backoff ||
      policy.maximum_backoff < policy.initial_backoff) {
    throw std::invalid_argument {
      "SALad metadata source repair policy is invalid"
    };
  }
}

constexpr metadata_source_repair_status metadata_source_repair_status_for(
  const metadata_source_work& work,
  const metadata_source_repair_policy& policy,
  const std::uint64_t now)
{
  validate_metadata_source_work(work);
  validate_metadata_source_repair_policy(policy);

  if (metadata_source_work_terminal(work)) {
    return metadata_source_repair_status::terminal;
  }

  if (policy.maximum_attempts <= work.attempts) {
    return metadata_source_repair_status::exhausted;
  }

  if (now < work.retry_after) {
    return metadata_source_repair_status::deferred;
  }

  return metadata_source_repair_status::ready;
}

constexpr std::uint64_t metadata_source_repair_backoff(
  const metadata_source_repair_policy& policy,
  const std::uint32_t attempts) noexcept
{
  auto delay = policy.initial_backoff;
  for (auto attempt = std::uint32_t {1};
       attempt < attempts && delay < policy.maximum_backoff;
       ++attempt) {
    delay = policy.maximum_backoff - delay < delay
      ? policy.maximum_backoff
      : 2 * delay;
  }

  return std::min(delay, policy.maximum_backoff);
}

constexpr metadata_source_repair_plan defer_metadata_source_repair(
  metadata_source_work work,
  const metadata_source_repair_policy& policy,
  const std::uint64_t now)
{
  if (metadata_source_repair_status::ready !=
      metadata_source_repair_status_for(work, policy, now)) {
    throw std::logic_error {
      "SALad metadata source repair is not ready"
    };
  }

  ++work.attempts;
  const auto delay = metadata_source_repair_backoff(policy, work.attempts);
  work.retry_after = std::numeric_limits<std::uint64_t>::max() - now < delay
    ? std::numeric_limits<std::uint64_t>::max()
    : now + delay;
  const auto status = policy.maximum_attempts <= work.attempts
    ? metadata_source_repair_status::exhausted
    : metadata_source_repair_status::deferred;

  return {
    .work = std::move(work),
    .status = status
  };
}

inline metadata_source_work_transition invalidate_metadata_source_repair(
  metadata_source_repair_partition auto& partition,
  const metadata_source_work& work,
  const metadata_source_partition_state& previous,
  std::string reason)
{
  if (!valid_metadata_source_component(
        reason, maximum_metadata_source_invalidation_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source repair has an invalid failure reason"
    };
  }

  auto transition = partition.invalidate(work, std::move(reason));
  validate_metadata_source_work_transition(work, previous, transition);
  if (transition.work.attempts != work.attempts ||
      !std::holds_alternative<metadata_source_work_invalidated>(
        transition.work.state)) {
    throw std::runtime_error {
      "SALad metadata source repair invalidation was not terminal"
    };
  }

  return transition;
}

inline metadata_source_repair_pass repair_metadata_source_partition(
  metadata_source_repair_partition auto& partition,
  metadata_source_repair_resolver auto&& resolve,
  const std::uint64_t now,
  const metadata_source_repair_policy& policy = {},
  const metadata_source_work_position after = {},
  const std::uint32_t maximum =
    maximum_metadata_source_work_page_records)
{
  validate_metadata_source_repair_policy(policy);
  if (0 == maximum || maximum_metadata_source_work_page_records < maximum) {
    throw std::invalid_argument {
      "SALad metadata source repair has an invalid page limit"
    };
  }

  auto page = partition.read_open(after, maximum);
  validate_metadata_source_work_page(page);
  metadata_source_repair_pass pass {
    .partition = page.partition,
    .after = after,
    .next = page.truncated ? page.next : metadata_source_work_position {},
    .truncated = page.truncated
  };

  for (const auto& work : page.work) {
    ++pass.examined;
    const auto status = metadata_source_repair_status_for(work, policy, now);

    if (metadata_source_repair_status::deferred == status) {
      ++pass.waiting;
      continue;
    }

    if (metadata_source_repair_status::exhausted == status) {
      auto transition = invalidate_metadata_source_repair(
        partition, work, pass.partition,
        "metadata source repair attempt limit exceeded");
      pass.partition = std::move(transition.partition);
      ++pass.invalidated;
      continue;
    }

    if (metadata_source_repair_status::terminal == status) {
      throw std::runtime_error {
        "SALad metadata source returned terminal work as open"
      };
    }

    auto result = std::invoke(resolve, work);
    if (result) {
      validate_metadata_source_work_transition(
        work, pass.partition, *result);
      if ((!result->replayed &&
           result->work.attempts != work.attempts) ||
          (result->replayed &&
           result->work.attempts < work.attempts) ||
          !metadata_source_work_terminal(result->work)) {
        throw std::runtime_error {
          "SALad metadata source repair did not reach a terminal result"
        };
      }

      pass.partition = std::move(result->partition);
      if (std::holds_alternative<metadata_source_work_invalidated>(
            result->work.state)) {
        ++pass.invalidated;
        continue;
      }

      ++pass.resolved;
      continue;
    }

    auto failure = std::move(result.error());
    switch (failure.kind) {
    default:
      throw std::runtime_error {
        "SALad metadata source repair returned an invalid failure kind"
      };
    case metadata_source_repair_failure_kind::retry:
      break;
    case metadata_source_repair_failure_kind::invalidate: {
      auto transition = invalidate_metadata_source_repair(
        partition, work, pass.partition, std::move(failure.reason));
      pass.partition = std::move(transition.partition);
      ++pass.invalidated;
      continue;
    }
    }

    const auto deferred = defer_metadata_source_repair(work, policy, now);
    if (metadata_source_repair_status::exhausted == deferred.status) {
      auto transition = invalidate_metadata_source_repair(
        partition, work, pass.partition,
        failure.reason.empty()
          ? "metadata source repair attempt limit exceeded"
          : std::move(failure.reason));
      pass.partition = std::move(transition.partition);
      ++pass.invalidated;
      continue;
    }

    auto transition = partition.defer(work, deferred.work.retry_after);
    validate_metadata_source_work_transition(
      work, pass.partition, transition);
    if (transition.work != deferred.work) {
      throw std::runtime_error {
        "SALad metadata source repair persisted another retry"
      };
    }

    pass.partition = std::move(transition.partition);
    ++pass.deferred;
  }

  return pass;
}

} // namespace rgw::salad::operation
