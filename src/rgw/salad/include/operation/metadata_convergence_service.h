// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_CONVERGENCE_SERVICE_H
 #define RGW_SALAD_OPERATION_METADATA_CONVERGENCE_SERVICE_H

#include <datum/codec/zpp.h>

#include "operation/metadata_capture.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_activation_schema_version = 2;
inline constexpr std::size_t maximum_metadata_quarantine_reason_bytes =
  maximum_metadata_source_invalidation_bytes;

enum struct metadata_activation_role : std::uint8_t {
  shadow,
  advisory,
  authoritative
};

struct metadata_convergence_request final {
  metadata_capture_name capture;
  metadata_activation_role role = metadata_activation_role::shadow;

  constexpr bool operator==(
    const metadata_convergence_request&) const = default;
};

auto serialize(const metadata_convergence_request& value)
  -> decltype(datum::checked_members<2>(value));

// The frontier's bound epoch owns the complete projection domain. The witness
// therefore binds the generation to its schema, bucket, native topology, and
// exact frontier:
struct metadata_activation_witness final {
  std::uint16_t schema_version = metadata_activation_schema_version;
  metadata_capture_name capture;
  metadata_activation_role role = metadata_activation_role::shadow;
  validated::source_frontier frontier;

  [[nodiscard]] const validated::source_epoch& epoch() const& noexcept
  {
    return frontier.epoch();
  }

  const validated::source_epoch& epoch() const&& = delete;

  bool operator==(const metadata_activation_witness&) const = default;
};

// Work units count capture-page passes. Bounded raw comparison follows them,
// but its FDB page count is not knowable before the scans:
struct metadata_convergence_work final {
  std::uint64_t completed_units = 0;
  std::uint64_t remaining_units = 0;
  std::size_t transaction_retries = 0;

  constexpr bool operator==(const metadata_convergence_work&) const = default;
};

struct metadata_convergence_capturing final {
  constexpr bool operator==(
    const metadata_convergence_capturing&) const = default;
};

struct metadata_convergence_materializing final {
  metadata_convergence_work work;

  constexpr bool operator==(
    const metadata_convergence_materializing&) const = default;
};

struct metadata_convergence_verifying final {
  metadata_convergence_work work;

  constexpr bool operator==(
    const metadata_convergence_verifying&) const = default;
};

struct metadata_convergence_activation_pending final {
  constexpr bool operator==(
    const metadata_convergence_activation_pending&) const = default;
};

struct metadata_convergence_active final {
  metadata_activation_witness witness;

  bool operator==(
    const metadata_convergence_active&) const = default;
};

struct metadata_convergence_quarantined final {
  std::string reason;

  constexpr bool operator==(
    const metadata_convergence_quarantined&) const = default;
};

struct metadata_convergence_releasing final {
  metadata_convergence_work work;

  constexpr bool operator==(
    const metadata_convergence_releasing&) const = default;
};

struct metadata_convergence_retired final {
  constexpr bool operator==(
    const metadata_convergence_retired&) const = default;
};

using metadata_generation_progress =
  std::variant<metadata_convergence_materializing,
               metadata_convergence_verifying,
               metadata_convergence_activation_pending,
               metadata_convergence_active,
               metadata_convergence_quarantined,
               metadata_convergence_releasing,
               metadata_convergence_retired>;

using metadata_convergence_state =
  std::variant<metadata_convergence_capturing,
               metadata_convergence_materializing,
               metadata_convergence_verifying,
               metadata_convergence_activation_pending,
               metadata_convergence_active,
               metadata_convergence_quarantined,
               metadata_convergence_releasing,
               metadata_convergence_retired>;

struct metadata_convergence_progress final {
  metadata_convergence_state state;

  [[nodiscard]] constexpr bool active() const noexcept
  {
    return std::holds_alternative<metadata_convergence_active>(state);
  }

  [[nodiscard]] constexpr bool quarantined() const noexcept
  {
    return std::holds_alternative<metadata_convergence_quarantined>(state);
  }

  [[nodiscard]] constexpr bool retired() const noexcept
  {
    return std::holds_alternative<metadata_convergence_retired>(state);
  }

  bool operator==(
    const metadata_convergence_progress&) const = default;
};

enum struct metadata_generation_failure_kind : std::uint8_t {
  target_unavailable,
  malformed_state,
  transaction_retry_limit,
  cancelled,
  schema_incompatible,
  outcome_unknown,
  may_complete_later
};

struct metadata_generation_failure final {
  metadata_generation_failure_kind kind =
    metadata_generation_failure_kind::target_unavailable;
  std::string reason;

  constexpr bool operator==(
    const metadata_generation_failure&) const = default;
};

struct metadata_convergence_request_failure final {
  std::string reason;

  constexpr bool operator==(
    const metadata_convergence_request_failure&) const = default;
};

using metadata_convergence_failure =
  std::variant<metadata_convergence_request_failure,
               metadata_capture_failure,
               metadata_generation_failure>;
using metadata_generation_result =
  std::expected<metadata_generation_progress, metadata_convergence_failure>;
using metadata_convergence_result =
  std::expected<metadata_convergence_progress, metadata_convergence_failure>;

constexpr bool valid_metadata_activation_role(
  const metadata_activation_role role) noexcept
{
  switch (role) {
  default:
    return false;
  case metadata_activation_role::shadow:
  case metadata_activation_role::advisory:
  case metadata_activation_role::authoritative:
    return true;
  }
}

constexpr void validate_metadata_activation_role(
  const metadata_activation_role role)
{
  if (!valid_metadata_activation_role(role)) {
    throw std::invalid_argument {
      "SALad metadata activation role is invalid"
    };
  }
}

constexpr bool valid_metadata_convergence_request(
  const metadata_convergence_request& request) noexcept
{
  return valid_metadata_capture_name(request.capture) &&
         valid_metadata_activation_role(request.role);
}

constexpr bool valid_metadata_quarantine_reason(
  const std::string_view reason) noexcept
{
  return !reason.empty() &&
         valid_metadata_source_text(
           reason, maximum_metadata_quarantine_reason_bytes);
}

inline void validate_metadata_activation_witness(
  const metadata_activation_witness& witness)
{
  if (metadata_activation_schema_version != witness.schema_version ||
      !valid_metadata_activation_role(witness.role) ||
      !valid_metadata_capture_name(witness.capture)) {
    throw std::invalid_argument {
      "SALad metadata activation witness is invalid"
    };
  }

  if (witness.capture.scope != witness.epoch()->scope ||
      witness.capture.bucket != witness.epoch()->bucket ||
      witness.capture.name != witness.frontier->token ||
      witness.capture.name != witness.frontier->cut) {
    throw std::invalid_argument {
      "SALad metadata activation witness has inconsistent identity"
    };
  }
}

template <typename TargetT, typename CaptureT>
concept metadata_generation_target_for =
  metadata_capture_service<CaptureT> && requires(
  TargetT& target,
  CaptureT& captures,
  const metadata_convergence_request& request,
  const metadata_capture_ready& capture,
  const metadata_activation_witness& witness,
  const std::string& reason,
  std::stop_token cancellation)
{
  { target.advance(request, capture, captures, cancellation) } ->
    std::same_as<metadata_generation_result>;
  { target.activate(witness, cancellation) } ->
    std::same_as<metadata_generation_result>;
  { target.quarantine(request, reason, cancellation) } ->
    std::same_as<metadata_generation_result>;
  { target.release(request, cancellation) } ->
    std::same_as<metadata_generation_result>;
};

namespace metadata_convergence_detail {

inline metadata_convergence_result source_failure(
  metadata_capture_failure failure)
{
  return std::unexpected(metadata_convergence_failure {
    std::in_place_type<metadata_capture_failure>, std::move(failure)
  });
}

inline metadata_convergence_result target_failure(
  metadata_generation_failure failure)
{
  return std::unexpected(metadata_convergence_failure {
    std::in_place_type<metadata_generation_failure>, std::move(failure)
  });
}

inline metadata_convergence_result invalid_target_progress(
  std::string reason)
{
  return target_failure({
    .kind = metadata_generation_failure_kind::malformed_state,
    .reason = std::move(reason)
  });
}

inline metadata_convergence_result progress_for(
  metadata_generation_progress progress)
{
  return std::visit([](auto&& state) -> metadata_convergence_result {
    return metadata_convergence_progress {
      .state = std::forward<decltype(state)>(state)
    };
  }, std::move(progress));
}

inline metadata_activation_witness activation_witness_for(
  const metadata_convergence_request& request,
  const metadata_capture_ready& capture)
{
  metadata_activation_witness witness {
    .capture = request.capture,
    .role = request.role,
    .frontier = capture.frontier
  };

  validate_metadata_activation_witness(witness);

  return witness;
}

} // namespace metadata_convergence_detail

template <metadata_capture_service CaptureT, typename TargetT>
requires metadata_generation_target_for<TargetT, CaptureT>
class basic_metadata_convergence_service final {
  CaptureT& captures;
  TargetT& target;

 public:
  basic_metadata_convergence_service(CaptureT& captures, TargetT& target)
    : captures(captures), target(target)
  {}

  [[nodiscard]] metadata_convergence_result advance(
    const metadata_convergence_request& request,
    const std::stop_token cancellation = {})
  {
    if (!valid_metadata_convergence_request(request)) {
      return std::unexpected(metadata_convergence_failure {
        std::in_place_type<metadata_convergence_request_failure>,
        "metadata convergence request is invalid"
      });
    }

    auto captured = captures.advance(request.capture, cancellation);

    if (!captured) {
      return metadata_convergence_detail::source_failure(
        std::move(captured.error()));
    }

    if (captured->working()) {
      return metadata_convergence_progress {
        .state = metadata_convergence_capturing {}
      };
    }

    if (captured->invalidated()) {
      return quarantine(
        request, std::string {*captured->invalidation_reason()}, cancellation);
    }

    if (captured->releasing()) {
      return metadata_convergence_progress {
        .state = metadata_convergence_releasing {}
      };
    }

    if (captured->retired()) {
      return metadata_convergence_progress {
        .state = metadata_convergence_retired {}
      };
    }

    const auto *ready = std::get_if<metadata_capture_ready>(&captured->state);

    if (!ready) {
      return metadata_convergence_detail::source_failure({
        .kind = metadata_capture_failure_kind::malformed_state,
        .reason = "ready metadata capture has incomplete proof"
      });
    }

    auto generated = target.advance(
      request, *ready, captures, cancellation);

    if (!generated) {
      return std::unexpected(std::move(generated.error()));
    }

    if (std::holds_alternative<metadata_convergence_releasing>(*generated) ||
        std::holds_alternative<metadata_convergence_retired>(*generated)) {
      return metadata_convergence_detail::invalid_target_progress(
        "metadata target returned cleanup progress while advancing");
    }

    if (!std::holds_alternative<metadata_convergence_activation_pending>(
          *generated) &&
        !std::holds_alternative<metadata_convergence_active>(*generated)) {
      return metadata_convergence_detail::progress_for(
        std::move(*generated));
    }

    return finish_activation(request, *ready, *generated, cancellation);
  }

  [[nodiscard]] metadata_convergence_result release(
    const metadata_convergence_request& request,
    const std::stop_token cancellation = {})
  {
    if (!valid_metadata_convergence_request(request)) {
      return std::unexpected(metadata_convergence_failure {
        std::in_place_type<metadata_convergence_request_failure>,
        "metadata convergence request is invalid"
      });
    }

    auto released_target = target.release(request, cancellation);

    if (!released_target) {
      return std::unexpected(std::move(released_target.error()));
    }

    if (!std::holds_alternative<metadata_convergence_releasing>(
          *released_target) &&
        !std::holds_alternative<metadata_convergence_retired>(
          *released_target)) {
      return metadata_convergence_detail::invalid_target_progress(
        "metadata target returned non-cleanup progress while releasing");
    }

    if (!std::holds_alternative<metadata_convergence_retired>(
          *released_target)) {
      return metadata_convergence_detail::progress_for(
        std::move(*released_target));
    }

    auto released_capture = captures.release(request.capture, cancellation);

    if (!released_capture) {
      return metadata_convergence_detail::source_failure(
        std::move(released_capture.error()));
    }

    if (!released_capture->releasing() && !released_capture->retired()) {
      return metadata_convergence_detail::source_failure({
        .kind = metadata_capture_failure_kind::malformed_state,
        .reason = "metadata capture returned non-cleanup progress while releasing"
      });
    }

    if (released_capture->retired()) {
      return metadata_convergence_progress {
        .state = metadata_convergence_retired {}
      };
    }

    return metadata_convergence_progress {
      .state = metadata_convergence_releasing {}
    };
  }

 private:
  metadata_convergence_result quarantine(
    const metadata_convergence_request& request,
    std::string reason,
    const std::stop_token cancellation)
  {
    auto quarantined = target.quarantine(request, reason, cancellation);

    if (!quarantined) {
      return std::unexpected(std::move(quarantined.error()));
    }

    if (!std::holds_alternative<metadata_convergence_quarantined>(
          *quarantined)) {
      return metadata_convergence_detail::invalid_target_progress(
        "metadata target did not enter quarantine");
    }

    return metadata_convergence_detail::progress_for(
      std::move(*quarantined));
  }

  metadata_convergence_result finish_activation(
    const metadata_convergence_request& request,
    const metadata_capture_ready& captured,
    const metadata_generation_progress& generated,
    const std::stop_token cancellation)
  {
    auto validation = captures.validate(request.capture, cancellation);

    if (!validation) {
      return metadata_convergence_detail::source_failure(
        std::move(validation.error()));
    }

    if (const auto *ineligible =
          std::get_if<metadata_capture_ineligible>(&*validation)) {
      return quarantine(request, ineligible->reason, cancellation);
    }

    const auto& ready = std::get<metadata_capture_ready>(*validation);

    if (captured != ready) {
      return metadata_convergence_detail::source_failure({
        .kind = metadata_capture_failure_kind::malformed_state,
        .reason = "metadata capture proof changed during convergence"
      });
    }

    auto witness = metadata_convergence_detail::activation_witness_for(
      request, ready);

    if (const auto *active =
          std::get_if<metadata_convergence_active>(&generated)) {
      if (active->witness != witness) {
        return metadata_convergence_detail::target_failure({
          .kind = metadata_generation_failure_kind::malformed_state,
          .reason = "active metadata generation has another witness"
        });
      }

      return metadata_convergence_detail::progress_for(generated);
    }

    auto activated = target.activate(witness, cancellation);

    if (!activated) {
      return std::unexpected(std::move(activated.error()));
    }

    if (!std::holds_alternative<metadata_convergence_active>(*activated)) {
      return metadata_convergence_detail::invalid_target_progress(
        "metadata target did not activate");
    }

    return metadata_convergence_detail::progress_for(
      std::move(*activated));
  }
};

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_CONVERGENCE_SERVICE_H
