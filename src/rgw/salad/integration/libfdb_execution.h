// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_EXECUTION_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_EXECUTION_H

#include "libfdb_transaction.h"
#include "fdb/experimental/concurrency.h"
#include "salad/implementation/asio_pool.h"

namespace rgw::salad::integration::libfdb_async_detail {

namespace fdbx = ceph::libfdb::experimental;

inline auto scheduler()
{
  // Native and RGW completion adapters share one bounded application pool:
  static domain::rgw::asio_pool pool {2};
  return pool.get_scheduler();
}

template <typename Fn>
auto checked_body(Fn& fn, ceph::libfdb::transaction_handle txn,
  const libfdb_transaction_detail::control& budget)
  -> std::invoke_result_t<Fn&, ceph::libfdb::transaction_handle&>
{
  libfdb_transaction_detail::check_control(budget);
  auto value = co_await std::invoke(fn, txn);
  libfdb_transaction_detail::check_control(budget);
  co_return value;
}

template <ceph::libfdb::commit_after_op Completion, typename Fn>
auto transaction_sender(const ceph::libfdb::database_handle& database,
  const libfdb_transaction_detail::control& budget, Fn& fn)
{
  auto policy = ceph::libfdb::retry_if {[&budget](const auto&) {
    libfdb_transaction_detail::check_control(budget);
    return true;
  }};
  auto body = [&budget, &fn](ceph::libfdb::transaction_handle& txn) {
    return stdexec::starts_on(scheduler(), checked_body(fn, txn, budget));
  };
  return fdbx::transact<Completion>(ceph::libfdb::with_result, std::move(policy), database,
    libfdb_transaction_detail::options_for(budget), std::move(body));
}

} // namespace rgw::salad::integration::libfdb_async_detail

#endif // RGW_SALAD_INTEGRATION_LIBFDB_EXECUTION_H
