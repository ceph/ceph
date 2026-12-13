// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>
#include <utility>

namespace rgw::salad::operation {

struct object_byte_range final {
  std::int64_t first = 0;
  std::int64_t last = -1;

  friend constexpr bool operator==(
    const object_byte_range&, const object_byte_range&) = default;
};

// Normalize RGW's inclusive range representation without consulting storage:
[[nodiscard]] constexpr auto bounded_range_for(
  const std::uint64_t object_size,
  object_byte_range requested) noexcept
  -> std::optional<object_byte_range>
{
  if (!std::in_range<std::int64_t>(object_size)) {
    return std::nullopt;
  }

  const auto size = static_cast<std::int64_t>(object_size);
  const auto last_byte = size - 1;

  if (requested.first < 0) {
    requested.first = std::max(
      std::int64_t {0}, requested.first + size);
    requested.last = last_byte;
  }

  if (0 <= requested.first && requested.last < 0) {
    requested.last = last_byte;
  }

  if (0 < object_size) {
    if (size <= requested.first) {
      return std::nullopt;
    }

    requested.last = std::min(requested.last, last_byte);
  }

  return requested;
}

} // namespace rgw::salad::operation
