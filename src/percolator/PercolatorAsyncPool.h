// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// Private to librados-percolator: the worker pool behind Client::run_async()
// and friends (implemented in PercolatorAsync.cc). Client::Impl holds one by
// value; ~Client() calls shutdown() before any member is destroyed.

#pragma once

#include <functional>
#include <memory>
#include <mutex>

#include "rados/librados_percolator.hpp"

namespace rados::percolator {

struct Client::AsyncPool {
  // Phase two of a request: invokes the user completion.
  using BoundCompletion = std::function<void()>;
  // Phase one: called with 0 to do the work, or with a negative errno to skip
  // it and complete with that error. Must not throw.
  using Task = std::function<BoundCompletion(int)>;

  struct State; // shared with the workers

  AsyncPool() = default;
  ~AsyncPool();                    // shutdown(), in case it was not called
  AsyncPool(const AsyncPool&) = delete;
  AsyncPool& operator=(const AsyncPool&) = delete;

  // Accept `task` (0) or refuse it (-EBUSY, -ESHUTDOWN, -EAGAIN). `cfg` sizes
  // the pool on first use.
  int submit(const ClientConfig& cfg, Task task);
  AsyncPoolStats stats(const ClientConfig& cfg);
  // Stop accepting, finish running requests, complete queued ones with
  // -ESHUTDOWN, and wait for every completion (see PercolatorAsync.cc).
  // Idempotent. Nothing is allocated if the pool was never used.
  void shutdown() noexcept;

 private:
  State* state(const ClientConfig& cfg); // nullptr once shut down
  std::once_flag once_;
  std::shared_ptr<State> st_;
};

} // namespace rados::percolator
