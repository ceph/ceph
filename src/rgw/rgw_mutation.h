// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>

namespace rgw {

// Whether an authoritative storage mutation may have crossed its commit point:
enum struct mutation_state : std::uint8_t {
  not_committed,
  indeterminate,
  committed,
  // Native storage committed, but authoritative catalog publication is unconfirmed:
  publication_pending
};

[[nodiscard]] constexpr bool native_commit_known(const mutation_state state) noexcept
{
  return mutation_state::committed == state || mutation_state::publication_pending == state;
}

} // namespace rgw
