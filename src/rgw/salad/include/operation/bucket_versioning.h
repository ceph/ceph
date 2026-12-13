// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <expected>
#include <optional>

namespace rgw::salad::operation {

enum struct bucket_versioning_state {
  unversioned,
  enabled,
  suspended
};

// This is the complete state needed to answer or change bucket versioning:
struct bucket_versioning_snapshot final {
  bucket_versioning_state state = bucket_versioning_state::unversioned;
  bool mfa_delete = false;
  bool object_lock = false;

  constexpr bool operator==(const bucket_versioning_snapshot&) const = default;
};

struct bucket_versioning_change final {
  std::optional<bucket_versioning_state> state;
  std::optional<bool> mfa_delete;
};

enum struct bucket_versioning_rejection {
  object_lock_requires_versioning,
  mfa_required
};

struct bucket_versioning_plan final {
  bucket_versioning_snapshot next;
  bool write_required = false;
};

[[nodiscard]] constexpr bool versioned(
  const bucket_versioning_snapshot& snapshot) noexcept
{
  return bucket_versioning_state::unversioned != snapshot.state;
}

[[nodiscard]] constexpr bool versioning_enabled(
  const bucket_versioning_snapshot& snapshot) noexcept
{
  return bucket_versioning_state::enabled == snapshot.state;
}

// Planning is pure so every backend can enforce the same preconditions before
// committing against its own revision or transaction primitive:
[[nodiscard]] constexpr auto plan_bucket_versioning_change(
  const bucket_versioning_snapshot& current,
  const bucket_versioning_change& change,
  const bool mfa_verified) noexcept
  -> std::expected<bucket_versioning_plan, bucket_versioning_rejection>
{
  if (change.state && current.object_lock &&
      bucket_versioning_state::enabled != *change.state) {
    return std::unexpected {
      bucket_versioning_rejection::object_lock_requires_versioning
    };
  }

  const auto mfa_changes = change.mfa_delete &&
                           current.mfa_delete != *change.mfa_delete;
  const auto versioning_changes = change.state &&
                                  current.state != *change.state;

  if (!mfa_verified &&
      (mfa_changes || (current.mfa_delete && versioning_changes))) {
    return std::unexpected {bucket_versioning_rejection::mfa_required};
  }

  auto next = current;

  if (mfa_changes) {
    next.mfa_delete = *change.mfa_delete;
  }

  if (change.state) {
    next.state = *change.state;
  }

  return bucket_versioning_plan {
    .next = next,
    .write_required = mfa_changes || change.state.has_value()
  };
}

} // namespace rgw::salad::operation
