// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"
#include "operation/catalog_authority_types.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

namespace rgw::salad::operation {

enum struct catalog_authority_phase : std::uint8_t {
  stable,
  copying,
  fenced,
  activating,
  quarantined
};

constexpr std::string_view catalog_authority_phase_name(
  const catalog_authority_phase phase)
{
  switch (phase) {
  default:
    throw std::invalid_argument {
      "SALad catalog authority phase is invalid"
    };
  case catalog_authority_phase::stable:
    return "stable";
  case catalog_authority_phase::copying:
    return "copying";
  case catalog_authority_phase::fenced:
    return "fenced";
  case catalog_authority_phase::activating:
    return "activating";
  case catalog_authority_phase::quarantined:
    return "quarantined";
  }
}

// This owning, cold-path projection is suitable for status and administration:
struct catalog_authority_status final {
  std::optional<std::uint64_t> object_version;
  std::string effective_store;
  std::string desired_store;
  catalog_authority_generation effective_generation;
  std::optional<catalog_authority_generation> target_generation;
  std::optional<catalog_transition_identity> transition;
  std::optional<catalog_revision> source_revision;
  std::string quarantine_reason;
  catalog_authority_phase phase = catalog_authority_phase::stable;

  [[nodiscard]] constexpr bool enrolled() const noexcept
  {
    return object_version.has_value();
  }

  [[nodiscard]] constexpr bool ordinary_operations_fenced() const noexcept
  {
    return catalog_authority_phase::stable != phase &&
           catalog_authority_phase::copying != phase;
  }
};

} // namespace rgw::salad::operation
