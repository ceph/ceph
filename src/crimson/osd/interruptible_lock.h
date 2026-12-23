// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>

#include <seastar/core/shared_mutex.hh>

namespace crimson::osd {

using lock_guard_t = std::unique_lock<seastar::shared_mutex>;

/**
 * lock_interruptible
 *
 * Waits for the mutex. If there is an interruption meanwhile, the one that
 * waits is given the lock all the same, and notices the interruption only after
 * that. It must not keep the lock then. So the lock comes as a guard, which is
 * dropped with the result. Do not wait for mutex.lock() itself.
 */
template <typename Interruptor>
auto lock_interruptible(seastar::shared_mutex &mutex)
{
  return Interruptor::make_interruptible(seastar::get_unique_lock(mutex));
}

}
