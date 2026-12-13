// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_authority.h"
#include "operation/catalog_authority_status.h"
#include "codec/zpp.h"

#include <concepts>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <variant>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

struct catalog_authority_contradiction final : std::logic_error {
  using std::logic_error::logic_error;
};

namespace catalog_authority_detail {

constexpr catalog_authority_status status_for(
  const stable_catalog_authority& state)
{
  return {
    .effective_store = state.store.value,
    .desired_store = state.store.value,
    .effective_generation = state.generation,
    .transition = 0 == state.last_transition.value
      ? std::nullopt
      : std::optional {state.last_transition}
  };
}

constexpr catalog_authority_status status_for(
  const copying_catalog_authority& state)
{
  return {
    .effective_store = state.transition.source_store.value,
    .desired_store = state.transition.target_store.value,
    .effective_generation = state.transition.source_generation,
    .target_generation = state.transition.target_generation,
    .transition = state.transition.identity,
    .source_revision = state.copied_revision,
    .phase = catalog_authority_phase::copying
  };
}

constexpr catalog_authority_status status_for(
  const fenced_catalog_authority& state)
{
  const auto& transition = state.transition;

  return {
    .effective_store = transition.source_store.value,
    .desired_store = transition.target_store.value,
    .effective_generation = transition.source_generation,
    .target_generation = transition.target_generation,
    .transition = transition.identity,
    .source_revision = state.prepared.source_revision,
    .phase = catalog_authority_phase::fenced
  };
}

constexpr catalog_authority_status status_for(
  const activating_catalog_authority& state)
{
  const auto& transition = state.transition;

  return {
    .effective_store = transition.target_store.value,
    .desired_store = transition.target_store.value,
    .effective_generation = transition.target_generation,
    .target_generation = transition.target_generation,
    .transition = transition.identity,
    .source_revision = state.prepared.source_revision,
    .phase = catalog_authority_phase::activating
  };
}

constexpr catalog_authority_status status_for(
  const quarantined_catalog_authority& state)
{
  auto status = std::visit([](const auto& previous) {
    return status_for(previous);
  }, state.previous);

  status.phase = catalog_authority_phase::quarantined;
  status.quarantine_reason = state.reason;

  return status;
}

} // namespace catalog_authority_detail

inline prepared_catalog_generation decode_prepared_catalog_generation(
  const datum::binary_view bytes)
try
{
  zpp::bits::in in(bytes);
  std::uint16_t schema = 0;
  in(schema).or_throw();

  if (prepared_catalog_schema_version == schema) {
    auto current = datum::from_bytes<prepared_catalog_generation>(bytes);
    validate_prepared_catalog_generation(current);

    return current;
  }

  throw std::invalid_argument {
    "SALad prepared catalog generation has an unsupported schema"
  };
}
catch (const std::system_error& error)
{
  throw std::runtime_error {error.what()};
}

inline validated::catalog_authority decode_catalog_authority_record(
  const datum::binary_view bytes)
try
{
  zpp::bits::in in(bytes);
  std::uint16_t schema = 0;
  in(schema).or_throw();

  if (catalog_authority_schema_version == schema) {
    return validated::catalog_authority::from(
      datum::from_bytes<catalog_authority_record>(bytes));
  }

  throw std::invalid_argument {
    "SALad catalog authority has an unsupported schema"
  };
}
catch (const std::system_error& error)
{
  throw std::runtime_error {error.what()};
}

// Authority control has one fixed RADOS home. This narrow compile-time seam
// keeps exact decoding and generation-zero absence policy independently testable:
struct catalog_authority_storage_value final {
  datum::binary_buffer bytes;
  std::uint64_t object_version = 0;
};

template <typename StorageT>
concept catalog_authority_storage =
  requires(StorageT& storage) {
    { storage.read_catalog_authority() } ->
      std::same_as<std::optional<catalog_authority_storage_value>>;
  };

struct catalog_authority_observation final {
  validated::catalog_authority authority;
  std::optional<std::uint64_t> object_version;

  [[nodiscard]] constexpr bool enrolled() const noexcept
  {
    return object_version.has_value();
  }
};

template <catalog_authority_storage StorageT>
catalog_authority_observation observe_catalog_authority(StorageT& storage)
{
  const auto stored = storage.read_catalog_authority();

  if (!stored) {
    return {
      .authority = validated::catalog_authority::from(
        catalog_authority_record {})
    };
  }

  return {
    .authority = decode_catalog_authority_record(stored->bytes),
    .object_version = stored->object_version
  };
}

inline catalog_authority_status status_for(
  const catalog_authority_observation& observation)
{
  auto status = std::visit([](const auto& state) {
    return catalog_authority_detail::status_for(state);
  }, observation.authority.get().state);

  status.object_version = observation.object_version;

  return status;
}

} // namespace rgw::salad::operation
