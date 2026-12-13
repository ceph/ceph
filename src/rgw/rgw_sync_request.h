// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#ifndef CEPH_RGW_SYNC_REQUEST_H
 #define CEPH_RGW_SYNC_REQUEST_H

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <utility>

#include "include/ceph_assert.h"
#include "include/scope_guard.h"

namespace rgw {

// Lifecycle controls run outside admitted scopes; nested callbacks retain their generation:
class sync_request_gate final
{
  enum struct state { running, paused, stopped };

public:
  class scope final
  {
    friend class sync_request_gate;

    sync_request_gate *owner = nullptr;

    scope *previous = nullptr;

  private:
    explicit scope(sync_request_gate& gate)
    {
      const auto nested = gate.entered_here();
      std::unique_lock lock {gate.mutex};

      ++gate.waiting;
      auto queued = make_scope_guard([&gate] {
        --gate.waiting;
        if (state::stopped == gate.lifecycle && 0 == gate.waiting) {
          gate.condition.notify_all();
        }
      });

      gate.condition.wait(lock, [&gate, nested] {
        return state::paused != gate.lifecycle || nested;
      });
      if (state::stopped == gate.lifecycle && !nested) {
        return;
      }

      ++gate.active;
      owner = &gate;
      previous = std::exchange(current, this);
    }

  public:
    scope(const scope&) = delete;

    scope& operator=(const scope&) = delete;

    ~scope()
    {
      if (!owner) {
        return;
      }

      ceph_assert(current == this);
      current = previous;

      std::lock_guard lock {owner->mutex};
      if (0 == --owner->active) {
        owner->condition.notify_all();
      }
    }

  public:
    explicit operator bool() const noexcept { return nullptr != owner; }

  };

private:
  inline static thread_local scope *current = nullptr;

  std::mutex mutex;

  std::condition_variable condition;

  std::size_t active = 0;
  std::size_t waiting = 0;

  state lifecycle = state::running;

  bool entered_here() const noexcept
  {
    for (auto *entry = current; entry; entry = entry->previous) {
      if (entry->owner == this) {
        return true;
      }
    }

    return false;
  }

public:
  sync_request_gate() = default;

public:
  [[nodiscard]] scope enter() { return scope {*this}; }

  void pause()
  {
    std::unique_lock lock {mutex};
    if (state::stopped != lifecycle) {
      lifecycle = state::paused;
    }

    condition.wait(lock, [this] { return 0 == active; });
  }

  void resume()
  {
    {
      std::lock_guard lock {mutex};
      if (state::paused != lifecycle) {
        return;
      }

      lifecycle = state::running;
    }

    condition.notify_all();
  }

  void stop()
  {
    std::unique_lock lock {mutex};
    lifecycle = state::stopped;
    condition.notify_all();

    condition.wait(lock, [this] { return 0 == active && 0 == waiting; });
  }

};

} // namespace rgw

#endif
