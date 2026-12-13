// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <compare>
#include <cstdint>
#include <string>

namespace rgw::salad::operation {

struct catalog_transition_identity final {
  std::uint64_t value = 0;

  constexpr auto operator<=>(const catalog_transition_identity&) const =
    default;
};

// This bounded byte string names a backend-specific source frontier. The
// detailed completeness proof remains in its native source/projection records:
struct catalog_revision final {
  std::string bytes;

  constexpr bool operator==(const catalog_revision&) const = default;
};

} // namespace rgw::salad::operation
