// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/mutation.h"
#include "domain.h"

#include "common/dout_fmt.h"
#include "rgw_mutation.h"

#include <cerrno>
#include <expected>
#include <optional>
#include <string_view>

namespace ceph::salad::domain::rgw {

namespace operation = native::salad::operation;

// A confirmed commit carries a separate deferred error; every other outcome
// remains a mutation failure, even if the backend returned a nonnegative code:
[[nodiscard]] constexpr auto mutation_outcome_for(
  const native::mutation_state mutation, const int code) noexcept
  -> std::expected<std::optional<int>, operation::mutation_error>
{
  if (native::mutation_state::committed == mutation) {
    return code < 0 ? std::optional {code} : std::nullopt;
  }

  return std::unexpected {operation::mutation_error {
    .code = code < 0 ? code : -EIO,
    .kind = native::mutation_state::not_committed == mutation
      ? operation::mutation_failure_kind::not_committed
      : operation::mutation_failure_kind::indeterminate
  }};
}

inline int report_mutation_failure(const DoutPrefixProvider& dpp,
                                   const std::string_view action,
                                   const operation::mutation_error& failure)
{
  if (operation::mutation_failure_kind::indeterminate == failure.kind) {
    ldpp_dout_fmt(&dpp, 1, "SALad {} outcome is indeterminate: ret={}", action, failure.code);
  }

  return failure.code;
}

inline void report_deferred_effect_failure(const DoutPrefixProvider& dpp,
                                           const std::string_view action,
                                           const std::optional<int>& failure)
{
  if (failure) {
    ldpp_dout_fmt(&dpp, 1, "SALad {} committed with deferred effects: ret={}", action, *failure);
  }
}

} // namespace ceph::salad::domain::rgw
