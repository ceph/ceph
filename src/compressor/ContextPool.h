// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
// SPDX-License-Identifier: LGPL-2.1-or-later
/*
 * Copyright (c) 2026 Clyso Technologies Inc.
 */

#pragma once

#include <cstddef>
#include <memory>
#include <mutex>
#include <vector>

namespace ceph::compressor {

// idle compression contexts kept for reuse: retained memory is bounded by
// MaxIdle, not by the number of threads
template <typename T, typename Deleter, std::size_t MaxIdle = 16>
class ContextPool {
public:
  using ptr = std::unique_ptr<T, Deleter>;

  ptr get() {
    std::lock_guard l{lock};
    if (idle.empty()) {
      return nullptr;
    }
    ptr p = std::move(idle.back());
    idle.pop_back();
    return p;
  }

  void put(ptr p) {
    if (!p) {
      return;
    }
    std::lock_guard l{lock};
    if (idle.size() < MaxIdle) {
      idle.push_back(std::move(p));
    }
  }

private:
  std::mutex lock;
  std::vector<ptr> idle;
};

} // namespace ceph::compressor
