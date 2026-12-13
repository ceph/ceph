// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_CATALOG_AUTHORITY_H
 #define RGW_SALAD_OPERATION_CATALOG_AUTHORITY_H

#include <datum/codec/zpp.h>

#include "operation/catalog_binding.h"
#include "operation/catalog_authority_types.h"

#include <compare>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t catalog_authority_schema_version = 4;
inline constexpr std::uint16_t catalog_backend_schema_version = 2;
inline constexpr std::uint16_t prepared_catalog_schema_version = 3;
inline constexpr std::size_t maximum_catalog_revision_bytes = 1'024;
inline constexpr std::size_t maximum_catalog_quarantine_reason_bytes = 4'096;
inline constexpr std::size_t maximum_catalog_authority_record_bytes = 8'192;

// This monotonically increasing token fences backend work from an executor
// whose distributed lock has expired:
struct catalog_execution_epoch final {
  std::uint64_t value = 0;

  constexpr auto operator<=>(const catalog_execution_epoch&) const = default;
};

struct catalog_authority_transition final {
  catalog_transition_identity identity;
  catalog_store_id source_store;
  catalog_store_id target_store;
  catalog_authority_generation source_generation;
  catalog_authority_generation target_generation;

  constexpr bool operator==(const catalog_authority_transition&) const =
    default;
};

// The same receipt is stored at the target and named by fenced/activating
// control states. It proves which transition prepared the target generation
// from which source revision; it does not activate that generation:
struct prepared_catalog_generation final {
  std::uint16_t schema_version = prepared_catalog_schema_version;
  catalog_transition_identity transition;
  catalog_authority_generation generation;
  catalog_revision source_revision;
  bool current_head = false;

  constexpr bool operator==(const prepared_catalog_generation&) const =
    default;
};

// Each final storage sink checks this local state before accepting a catalog
// operation; no active generation means that the backend is fenced:
template <catalog_store StoreT>
struct catalog_backend_generation final {
  using store_type = StoreT;

  std::uint16_t schema_version = catalog_backend_schema_version;
  std::optional<catalog_authority_generation> active_generation;

  constexpr bool operator==(const catalog_backend_generation&) const = default;
};

struct stable_catalog_authority final {
  catalog_store_id store = catalog_store_id_for<rados_catalog_store>();
  catalog_authority_generation generation;
  catalog_transition_identity last_transition;

  constexpr bool operator==(const stable_catalog_authority&) const = default;
};

struct copying_catalog_authority final {
  catalog_authority_transition transition;
  std::optional<catalog_revision> copied_revision;

  constexpr bool operator==(const copying_catalog_authority&) const = default;
};

struct fenced_catalog_authority final {
  catalog_authority_transition transition;
  prepared_catalog_generation prepared;

  constexpr bool operator==(const fenced_catalog_authority&) const = default;
};

struct activating_catalog_authority final {
  catalog_authority_transition transition;
  prepared_catalog_generation prepared;

  constexpr bool operator==(const activating_catalog_authority&) const =
    default;
};

using nonquarantined_catalog_authority =
  std::variant<stable_catalog_authority,
               copying_catalog_authority,
               fenced_catalog_authority,
               activating_catalog_authority>;

struct quarantined_catalog_authority final {
  nonquarantined_catalog_authority previous;
  std::string reason;

  constexpr bool operator==(const quarantined_catalog_authority&) const =
    default;
};

using catalog_authority_state =
  std::variant<stable_catalog_authority,
               copying_catalog_authority,
               fenced_catalog_authority,
               activating_catalog_authority,
               quarantined_catalog_authority>;

struct catalog_authority_record final {
  std::uint16_t schema_version = catalog_authority_schema_version;
  catalog_authority_state state = stable_catalog_authority {};

  constexpr bool operator==(const catalog_authority_record&) const = default;
};

auto serialize(const catalog_store_id& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const catalog_authority_generation& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const catalog_transition_identity& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const catalog_execution_epoch& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const catalog_revision& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const catalog_authority_transition& value)
  -> decltype(datum::checked_members<5>(value));

auto serialize(const prepared_catalog_generation& value)
  -> decltype(datum::checked_members<5>(value));

template <catalog_store StoreT>
auto serialize(const catalog_backend_generation<StoreT>& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const stable_catalog_authority& value)
  -> decltype(datum::checked_members<3>(value));

auto serialize(const copying_catalog_authority& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const fenced_catalog_authority& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const activating_catalog_authority& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const quarantined_catalog_authority& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const catalog_authority_record& value)
  -> decltype(datum::checked_members<2>(value));

constexpr void validate_catalog_store_id(const catalog_store_id& store)
{
  if (!valid_catalog_store_id(store.value)) {
    throw std::invalid_argument {
      "SALad catalog store identity must contain 1-64 canonical bytes"
    };
  }
}

constexpr void validate_catalog_revision(const catalog_revision& revision)
{
  if (std::empty(revision.bytes) ||
      maximum_catalog_revision_bytes < std::size(revision.bytes)) {
    throw std::invalid_argument {
      "SALad catalog revision must contain 1-1024 bytes"
    };
  }
}

constexpr void validate_catalog_execution_epoch(
  const catalog_execution_epoch epoch)
{
  if (0 == epoch.value) {
    throw std::invalid_argument {
      "SALad catalog execution requires a nonzero epoch"
    };
  }
}

constexpr void validate_catalog_authority_transition(
  const catalog_authority_transition& transition)
{
  validate_catalog_store_id(transition.source_store);
  validate_catalog_store_id(transition.target_store);

  if (transition.source_store == transition.target_store ||
      0 == transition.identity.value ||
      std::numeric_limits<std::uint64_t>::max() ==
        transition.source_generation.value ||
      transition.identity.value < transition.target_generation.value ||
      1 + transition.source_generation.value !=
        transition.target_generation.value) {
    throw std::invalid_argument {
      "SALad catalog authority transition is invalid"
    };
  }
}

constexpr void validate_prepared_catalog_generation(
  const prepared_catalog_generation& prepared)
{
  if (prepared_catalog_schema_version != prepared.schema_version ||
      0 == prepared.transition.value || 0 == prepared.generation.value) {
    throw std::invalid_argument {
      "SALad prepared catalog generation is invalid"
    };
  }

  validate_catalog_revision(prepared.source_revision);
}

constexpr bool preparation_matches(
  const prepared_catalog_generation& prepared,
  const catalog_authority_transition& transition) noexcept
{
  return transition.identity == prepared.transition &&
         transition.target_generation == prepared.generation;
}

// An active generation may only lose an advertised capability. Its durable
// preparation identity and source proof remain immutable:
constexpr bool active_receipt_descends_from(
  const prepared_catalog_generation& active,
  const prepared_catalog_generation& prepared) noexcept
{
  return active.transition == prepared.transition &&
         active.generation == prepared.generation &&
         active.source_revision == prepared.source_revision &&
         (!active.current_head || prepared.current_head);
}

template <catalog_store StoreT>
constexpr void validate_catalog_backend_generation(
  const catalog_backend_generation<StoreT>& backend)
{
  if (catalog_backend_schema_version != backend.schema_version) {
    throw std::invalid_argument {
      "SALad catalog backend generation has an unsupported schema"
    };
  }
}

constexpr void validate_catalog_authority_state(
  const stable_catalog_authority& stable)
{
  validate_catalog_store_id(stable.store);

  if (stable.last_transition.value < stable.generation.value) {
    throw std::invalid_argument {
      "SALad stable catalog authority has an invalid transition history"
    };
  }
}

constexpr void validate_catalog_authority_state(
  const copying_catalog_authority& copying)
{
  validate_catalog_authority_transition(copying.transition);

  if (copying.copied_revision) {
    validate_catalog_revision(*copying.copied_revision);
  }
}

constexpr void validate_catalog_authority_state(
  const fenced_catalog_authority& fenced)
{
  validate_catalog_authority_transition(fenced.transition);
  validate_prepared_catalog_generation(fenced.prepared);

  if (!preparation_matches(fenced.prepared, fenced.transition)) {
    throw std::invalid_argument {
      "SALad catalog fence names another preparation"
    };
  }
}

constexpr void validate_catalog_authority_state(
  const activating_catalog_authority& activating)
{
  validate_catalog_authority_transition(activating.transition);
  validate_prepared_catalog_generation(activating.prepared);

  if (!preparation_matches(activating.prepared, activating.transition)) {
    throw std::invalid_argument {
      "SALad catalog activation names another preparation"
    };
  }
}

constexpr void validate_nonquarantined_catalog_authority(
  const nonquarantined_catalog_authority& state)
{
  std::visit([](const auto& value) {
    validate_catalog_authority_state(value);
  }, state);
}

constexpr void validate_catalog_authority_state(
  const quarantined_catalog_authority& quarantined)
{
  validate_nonquarantined_catalog_authority(quarantined.previous);

  if (std::empty(quarantined.reason) ||
      maximum_catalog_quarantine_reason_bytes <
        std::size(quarantined.reason) ||
      std::string_view::npos !=
        std::string_view {quarantined.reason}.find('\0')) {
    throw std::invalid_argument {
      "SALad quarantined catalog authority requires a valid reason"
    };
  }
}

constexpr void validate_catalog_authority_record(
  const catalog_authority_record& authority)
{
  if (catalog_authority_schema_version != authority.schema_version) {
    throw std::invalid_argument {
      "SALad catalog authority has an unsupported schema"
    };
  }

  std::visit([](const auto& state) {
    validate_catalog_authority_state(state);
  }, authority.state);
}

namespace validated {

// Admission copies the record so mutable aliases cannot change its authority:
class catalog_authority final {
  const catalog_authority_record value;

  explicit constexpr catalog_authority(const catalog_authority_record& candidate)
    : value(candidate)
  {}

public:
  constexpr catalog_authority(const catalog_authority&) = default;
  catalog_authority(catalog_authority&&) = delete;
  catalog_authority& operator=(const catalog_authority&) = delete;
  catalog_authority& operator=(catalog_authority&&) = delete;

  constexpr bool operator==(const catalog_authority&) const = default;

  static constexpr catalog_authority from(const catalog_authority_record& candidate)
  {
    validate_catalog_authority_record(candidate);
    return catalog_authority {candidate};
  }

  constexpr const catalog_authority_record& get() const& noexcept
  {
    return value;
  }

  const catalog_authority_record& get() const&& = delete;
};

} // namespace validated

template <catalog_store StoreT>
constexpr bool accepts_catalog_generation(
  const catalog_backend_generation<StoreT>& backend,
  const catalog_authority_binding<StoreT>& binding) noexcept
{
  return backend.active_generation == binding.generation;
}

enum struct catalog_binding_failure : std::uint8_t {
  fenced,
  activating,
  quarantined
};

using catalog_binding_result =
  std::expected<catalog_operation_binding, catalog_binding_failure>;

namespace catalog_authority_detail {

inline constexpr catalog_binding_result binding_for(
  const stable_catalog_authority& state)
{
  return catalog_operation_binding {
    .store = state.store,
    .generation = state.generation
  };
}

inline constexpr catalog_binding_result binding_for(
  const copying_catalog_authority& state)
{
  return catalog_operation_binding {
    .store = state.transition.source_store,
    .generation = state.transition.source_generation
  };
}

inline constexpr catalog_binding_result binding_for(
  const fenced_catalog_authority&)
{
  return std::unexpected {catalog_binding_failure::fenced};
}

inline constexpr catalog_binding_result binding_for(
  const activating_catalog_authority&)
{
  return std::unexpected {catalog_binding_failure::activating};
}

inline constexpr catalog_binding_result binding_for(
  const quarantined_catalog_authority&)
{
  return std::unexpected {catalog_binding_failure::quarantined};
}

} // namespace catalog_authority_detail

inline constexpr catalog_binding_result catalog_operation_binding_for(
  const validated::catalog_authority& authority)
{
  return std::visit([](const auto& state) {
    return catalog_authority_detail::binding_for(state);
  }, authority.get().state);
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_CATALOG_AUTHORITY_H
