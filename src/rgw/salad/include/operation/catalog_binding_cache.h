// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "catalog_binding.h"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

namespace rgw::salad::operation {

// Process-local hints avoid rereading central authority on the usual path;
// rejected versions prevent a late authority read from reviving a fenced route:
class catalog_binding_cache final {
  struct entry final {
    std::optional<catalog_binding_hint> hint;
    std::optional<std::uint64_t> rejected_version;
    bool rejected = false;
  };

  mutable std::shared_mutex mutex;
  std::unordered_map<std::string, entry> entries;
  const std::size_t capacity;

  static bool follows(
    const std::optional<std::uint64_t> candidate,
    const std::optional<std::uint64_t> previous) noexcept
  {
    return candidate && (!previous || *previous < *candidate);
  }

  static bool names_same_route(
    const catalog_binding_hint& lhs,
    const catalog_binding_hint& rhs) noexcept
  {
    return lhs.binding == rhs.binding &&
           lhs.authority_version == rhs.authority_version;
  }

 public:
  static constexpr std::size_t default_capacity = 4'096;

  explicit catalog_binding_cache(const std::size_t capacity = default_capacity)
    : capacity(capacity)
  {
    if (0 == capacity) {
      throw std::invalid_argument {
        "SALad catalog binding cache requires nonzero capacity"
      };
    }

    entries.reserve(capacity);
  }

  [[nodiscard]] std::optional<catalog_binding_hint> find(
    const std::string& key) const
  {
    std::shared_lock lock {mutex};
    const auto found = entries.find(key);

    return std::end(entries) == found ? std::nullopt : found->second.hint;
  }

  void remember(std::string key, catalog_binding_hint candidate)
  {
    std::lock_guard lock {mutex};
    const auto found = entries.find(key);

    if (std::end(entries) != found) {
      auto& current = found->second;

      if (current.rejected &&
          !follows(candidate.authority_version,
                   current.rejected_version)) {
        return;
      }

      if (current.hint &&
          !follows(candidate.authority_version,
                   current.hint->authority_version)) {
        return;
      }

      current = {.hint = std::move(candidate)};

      return;
    }

    if (capacity <= std::size(entries)) {
      entries.erase(std::begin(entries));
    }

    entries.emplace(std::move(key), entry {.hint = std::move(candidate)});
  }

  void reject(const std::string& key, const catalog_binding_hint& rejected)
  {
    std::lock_guard lock {mutex};
    const auto found = entries.find(key);

    if (std::end(entries) == found || !found->second.hint ||
        !names_same_route(*found->second.hint, rejected)) {
      return;
    }

    found->second = {
      .rejected_version = rejected.authority_version,
      .rejected = true
    };
  }

  void remember_projection_revision(
    const std::string& key,
    const catalog_binding_hint& expected,
    catalog_revision revision)
  {
    std::lock_guard lock {mutex};
    const auto found = entries.find(key);

    if (std::end(entries) == found || !found->second.hint ||
        !names_same_route(*found->second.hint, expected)) {
      return;
    }

    found->second.hint->projection_revision = std::move(revision);
  }

  [[nodiscard]] std::size_t size() const
  {
    std::shared_lock lock {mutex};

    return std::size(entries);
  }
};

} // namespace rgw::salad::operation
