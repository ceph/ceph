// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_CAPTURE_H
 #define RGW_SALAD_OPERATION_METADATA_CAPTURE_H

#include <datum/codec/zpp.h>

#include "operation/metadata_capture_materialization.h"

#include <concepts>
#include <cstdint>
#include <expected>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <variant>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

struct metadata_capture_name final {
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  std::string name;

  constexpr bool operator==(const metadata_capture_name&) const = default;
};

auto serialize(const metadata_capture_name& value)
  -> decltype(datum::checked_members<3>(value));

struct metadata_capture_working final {
  constexpr bool operator==(const metadata_capture_working&) const = default;
};

struct metadata_capture_ready final {
  // The frontier owns the epoch against which it was validated:
  validated::source_frontier frontier;

  [[nodiscard]] const validated::source_epoch& epoch() const& noexcept
  {
    return frontier.epoch();
  }

  const validated::source_epoch& epoch() const&& = delete;

  bool operator==(const metadata_capture_ready&) const = default;
};

struct metadata_capture_ineligible final {
  std::string reason;

  constexpr bool operator==(
    const metadata_capture_ineligible&) const = default;
};

struct metadata_capture_invalidated final {
  std::string reason;

  constexpr bool operator==(
    const metadata_capture_invalidated&) const = default;
};

struct metadata_capture_releasing final {
  constexpr bool operator==(
    const metadata_capture_releasing&) const = default;
};

struct metadata_capture_retired final {
  constexpr bool operator==(const metadata_capture_retired&) const = default;
};

// Durable outcomes remain values; an inability to observe or advance them is
// reported separately as a failure:
using metadata_capture_state =
  std::variant<metadata_capture_working,
               metadata_capture_ready,
               metadata_capture_invalidated,
               metadata_capture_releasing,
               metadata_capture_retired>;

// One advance() call performs bounded work. A working result tells the caller
// to reschedule the same name; terminal results retain their owned proof or
// invalidation reason without exposing the internal capture phases:
struct metadata_capture_progress final {
  metadata_capture_state state;

  [[nodiscard]] constexpr bool working() const noexcept
  {
    return std::holds_alternative<metadata_capture_working>(state);
  }

  [[nodiscard]] constexpr bool ready() const noexcept
  {
    return std::holds_alternative<metadata_capture_ready>(state);
  }

  [[nodiscard]] constexpr bool invalidated() const noexcept
  {
    return std::holds_alternative<metadata_capture_invalidated>(state);
  }

  [[nodiscard]] constexpr bool releasing() const noexcept
  {
    return std::holds_alternative<metadata_capture_releasing>(state);
  }

  [[nodiscard]] constexpr bool retired() const noexcept
  {
    return std::holds_alternative<metadata_capture_retired>(state);
  }

  [[nodiscard]] constexpr auto frontier() const& noexcept
    -> std::optional<const metadata_source_frontier&>
  {
    if (const auto *ready = std::get_if<metadata_capture_ready>(&state)) {
      return *ready->frontier;
    }

    return std::nullopt;
  }

  auto frontier() const&& = delete;

  [[nodiscard]] constexpr auto epoch() const& noexcept
    -> std::optional<const metadata_source_epoch&>
  {
    if (const auto *ready = std::get_if<metadata_capture_ready>(&state)) {
      return *ready->epoch();
    }

    return std::nullopt;
  }

  auto epoch() const&& = delete;

  [[nodiscard]] constexpr auto invalidation_reason() const& noexcept
    -> std::optional<std::string_view>
  {
    if (const auto *invalidated =
          std::get_if<metadata_capture_invalidated>(&state)) {
      return invalidated->reason;
    }

    return std::nullopt;
  }

  auto invalidation_reason() const&& = delete;

  bool operator==(const metadata_capture_progress&) const = default;
};

enum struct metadata_capture_failure_kind : std::uint8_t {
  invalid_request,
  conflicting_request,
  unsupported_source,
  source_unavailable,
  malformed_state,
  not_ready,
  conflict_retry_limit,
  cancelled
};

struct metadata_capture_failure final {
  metadata_capture_failure_kind kind =
    metadata_capture_failure_kind::source_unavailable;
  std::string reason;

  constexpr bool operator==(const metadata_capture_failure&) const = default;
};

using metadata_capture_result =
  std::expected<metadata_capture_progress, metadata_capture_failure>;
using metadata_capture_validation =
  std::variant<metadata_capture_ready, metadata_capture_ineligible>;
using metadata_capture_validation_result =
  std::expected<metadata_capture_validation, metadata_capture_failure>;
using metadata_capture_baseline_page_result =
  std::expected<metadata_capture_baseline_page, metadata_capture_failure>;
using metadata_capture_event_page_result =
  std::expected<metadata_capture_event_page, metadata_capture_failure>;

constexpr bool valid_metadata_capture_name(
  const metadata_capture_name& capture) noexcept
{
  return valid_metadata_source_scope(capture.scope) &&
         valid_metadata_source_bucket(capture.bucket) &&
         valid_metadata_source_component(
           capture.name, maximum_metadata_source_identity_bytes);
}

template <typename ServiceT>
concept metadata_capture_service = requires(
  ServiceT& service,
  const metadata_capture_name& capture,
  std::stop_token cancellation)
{
  // The service opens and durably binds the stable native epoch. Callers must
  // not obtain or preserve topology separately:
  { service.advance(capture) } ->
    std::same_as<metadata_capture_result>;
  { service.advance(capture, cancellation) } ->
    std::same_as<metadata_capture_result>;
  { service.release(capture) } ->
    std::same_as<metadata_capture_result>;
  { service.release(capture, cancellation) } ->
    std::same_as<metadata_capture_result>;
  { service.validate(capture) } ->
    std::same_as<metadata_capture_validation_result>;
  { service.validate(capture, cancellation) } ->
    std::same_as<metadata_capture_validation_result>;
  { service.read_baseline_page(capture, std::uint32_t {},
                               std::uint64_t {}) } ->
    std::same_as<metadata_capture_baseline_page_result>;
  { service.read_event_page(capture, std::uint32_t {},
                            std::uint64_t {}) } ->
    std::same_as<metadata_capture_event_page_result>;
};

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_CAPTURE_H
