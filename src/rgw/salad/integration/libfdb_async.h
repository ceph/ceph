// SALAD's bounded application scheduler and native libfdb terminal boundary.
#pragma once

#include "libfdb_execution.h"
#include "rgw/ceph_fdb_execution.h"
#include <tuple>
#include <utility>

namespace rgw::salad::integration::libfdb_async_detail {

template <typename T>
T wait_task(stdexec::task<T> task, const optional_yield y)
{
  const auto executor = scheduler();

  return fdbx::wait(stdexec::continues_on(stdexec::starts_on(executor, std::move(task)),
    executor), y);
}

template <ceph::libfdb::commit_after_op Completion = ceph::libfdb::commit_after_op::commit,
          typename FnT>
auto transact(const ceph::libfdb::database_handle& database,
              const libfdb_transaction_detail::control& budget,
              const optional_yield y, FnT&& fn)
{
  auto result = fdbx::wait(transaction_sender<Completion>(database, budget, fn), y, budget.stop);
  auto completed = libfdb_failure::take_result(std::move(result));
  static_assert(std::tuple_size_v<decltype(completed.value)> == 1);
  using value_t = std::tuple_element_t<0, decltype(completed.value)>;
  static_assert(not ceph::libfdb::detail::invocation_result_traits<value_t>::controlled,
                "SALAD native bodies return plain owning values");
  return libfdb_transaction_detail::transaction_value {
    .value = std::get<0>(std::move(completed.value)),
    .replay_count = completed.status.attempts - 1
  };
}

} // namespace rgw::salad::integration::libfdb_async_detail
