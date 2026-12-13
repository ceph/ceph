/*
 * Adapted from NVIDIA stdexec's exec/asio/asio_thread_pool.hpp.
 * Copyright (c) 2023 Ben FrantzDale
 * Copyright (c) 2021-2023 Facebook, Inc. and its affiliates.
 * Copyright (c) 2026 NVIDIA Corporation
 *
 * Licensed under the Apache License Version 2.0 with LLVM Exceptions
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   https://llvm.org/LICENSE.txt
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include "domain.h"
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <exec/thread_pool_base.hpp>
#include <cstdint>

namespace ceph::salad::domain::rgw {

// NVIDIA owns the scheduler protocol. This host supplies Ceph's Boost queue;
// explicit sizing also works with BOOST_ASIO_NO_TS_EXECUTORS, unlike the
// upstream Asio wrapper's automatically sized constructor.
class asio_pool final : public exec::thread_pool_base<asio_pool>
{
  boost::asio::thread_pool pool;
  std::uint32_t workers;

 public:
  explicit asio_pool(const std::uint32_t workers) : pool(workers), workers(workers) {}

  auto available_parallelism() const noexcept -> std::uint32_t { return workers; }

  static constexpr auto forward_progress_guarantee() noexcept
    -> stdexec::forward_progress_guarantee
  {
    return stdexec::forward_progress_guarantee::parallel;
  }

  void enqueue(exec::static_thread_pool::task_base* task,
               const std::uint32_t worker = 0) noexcept
  {
    boost::asio::post(pool, [task, worker] { task->execute_(task, worker); });
  }
};

} // namespace ceph::salad::domain::rgw
