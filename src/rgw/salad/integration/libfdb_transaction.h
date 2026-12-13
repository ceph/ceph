// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_TRANSACTION_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_TRANSACTION_H

#include "fdb/transaction.h"
#include "libfdb_failure.h"

#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <stop_token>
#include <stdexcept>
#include <system_error>
#include <type_traits>
#include <utility>

namespace rgw::salad::integration::libfdb_transaction_detail {

struct control final {
  std::stop_token stop;
  std::optional<std::chrono::steady_clock::time_point> deadline;
};

template <typename ValueT>
struct transaction_value final {
  ValueT value;
  std::size_t replay_count = 0;
};

inline bool deadline_expired(const control& budget) noexcept
{
  return budget.deadline && *budget.deadline <= std::chrono::steady_clock::now();
}

inline void check_control(const control& budget)
{
  if (budget.stop.stop_requested()) {
    throw std::system_error {std::make_error_code(std::errc::operation_canceled)};
  }

  if (deadline_expired(budget)) {
    throw std::system_error {std::make_error_code(std::errc::timed_out)};
  }
}

inline ceph::libfdb::transaction_options options_for(const control& budget)
{
  check_control(budget);

  ceph::libfdb::transaction_options options;
  options.reserve(budget.deadline ? 2 : 1);
  // An absolute deadline already bounds retries; a second count cap can reject hot keys early:
  options.emplace_back(FDB_TR_OPTION_RETRY_LIMIT, std::int64_t {budget.deadline ? -1 : 9});

  if (budget.deadline) {
    const auto remaining = *budget.deadline - std::chrono::steady_clock::now();
    constexpr auto maximum = std::chrono::milliseconds {std::numeric_limits<int>::max()};

    if (remaining <= std::chrono::steady_clock::duration::zero()) {
      throw std::system_error {std::make_error_code(std::errc::timed_out)};
    }

    if (maximum < remaining) {
      throw std::invalid_argument {"SALAD transaction deadline exceeds the FDB timeout limit"};
    }

    options.emplace_back(FDB_TR_OPTION_TIMEOUT,
      std::chrono::ceil<std::chrono::milliseconds>(remaining).count());
  }

  return options;
}

template <typename FnT>
using transaction_return_t = std::remove_cvref_t<std::invoke_result_t<
  FnT&, ceph::libfdb::transaction_handle&>>;

// Keep request budgets around the library's single structured transaction owner:
template <typename FnT>
requires ceph::libfdb::detail::transaction_op<FnT>
auto run(const ceph::libfdb::database_handle& database, const control& budget, FnT&& fn)
{
  auto policy = ceph::libfdb::retry_if {[&budget](const auto&) {
    check_control(budget);
    return true;
  }};
  auto result = ceph::libfdb::make_transactor(database, options_for(budget))(
    std::move(policy), [&](ceph::libfdb::transaction_handle& txn) {
      check_control(budget);

      if constexpr (std::same_as<transaction_return_t<FnT>, void>) {
        std::invoke(fn, txn);
        check_control(budget);
      }

      if constexpr (!std::same_as<transaction_return_t<FnT>, void>) {
        auto value = std::invoke(fn, txn);
        check_control(budget);
        return value;
      }
    });

  return libfdb_failure::take_result(std::move(result));
}

template <typename FnT>
requires ceph::libfdb::detail::transaction_op<FnT> and
         (!std::same_as<transaction_return_t<FnT>, void>)
auto transact(const ceph::libfdb::database_handle& database, const control& budget, FnT&& fn)
  -> transaction_value<transaction_return_t<FnT>>
{
  auto result = run(database, budget, std::forward<FnT>(fn));

  return {
    .value = std::move(result.value),
    .replay_count = result.status.attempts - 1
  };
}

template <typename FnT>
requires ceph::libfdb::detail::transaction_op<FnT> and
         std::same_as<transaction_return_t<FnT>, void>
void transact(const ceph::libfdb::database_handle& database, const control& budget, FnT&& fn)
{
  static_cast<void>(run(database, budget, std::forward<FnT>(fn)));
}

} // namespace rgw::salad::integration::libfdb_transaction_detail

#endif // RGW_SALAD_INTEGRATION_LIBFDB_TRANSACTION_H
