// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include "common/ceph_mutex.h"
#include "common/ceph_time.h"

#ifdef CEPH_DEBUG_MUTEX
#include <thread> // for std::this_thread::get_id()
#endif

#include <atomic>
#include <cstdint>
#include <string>

#include <boost/intrusive/list.hpp>

namespace ceph {
/**
 * fair_mutex
 *
 * A FIFO mutex: threads acquire the lock in the order they called lock(),
 * avoiding the starvation that std::mutex can exhibit under sustained
 * contention.
 *
 * Design
 * ------
 * A boolean records whether the lock is held.  Threads that cannot acquire
 * immediately enqueue a stack-allocated waiter on a boost::intrusive::list
 * and block on its condition variable until they reach the front of the
 * queue and the lock is free.  A small RAII helper unlinks the waiter if
 * wait() returns early.  unlock() clears the held flag and, if the queue
 * is non-empty, wakes the head waiter with notify_one(), so there is no
 * thundering herd.
 *
 * A thread must queue not only when the lock is held, but also when the
 * lock is free but waiters are already present: after unlock() the lock is
 * reserved for the head of the queue until that waiter takes it.
 *
 * When to use
 * -----------
 * - A heavily contended lock where many threads block and fairness
 *   matters, e.g. a daemon-wide lock that serializes unrelated work.
 * - Hot paths where std::mutex would let one thread monopolize the lock
 *   while others spin or sleep in the kernel wait queue indefinitely.
 *
 * When not to use
 * ---------------
 * - Low or brief contention: std::mutex is simpler and usually faster
 *   when few threads compete or hold times are short.
 * - Recursive locking: fair_mutex is not recursive; a second lock() from
 *   the same thread deadlocks.
 *
 * Satisfies the BasicLockable requirements; intended as a drop-in
 * replacement for ceph::mutex where FIFO ordering is required.
 */
class fair_mutex {
public:
  /// cumulative wait/hold accounting; only advances while tracking is enabled
  struct stats {
    uint64_t acquisitions = 0;
    /// total time spent blocked in lock(), in nanoseconds
    uint64_t wait_ns = 0;
    /// total time the mutex was held, in nanoseconds
    uint64_t held_ns = 0;
  };

  fair_mutex(const std::string& name)
    : mutex{ceph::make_mutex(name)}
  {}

  ~fair_mutex() = default;
  fair_mutex(const fair_mutex&) = delete;
  fair_mutex& operator=(const fair_mutex&) = delete;

  void
  lock()
  {
    const bool track = track_stats.load(std::memory_order_relaxed);
    const auto start = track ? mono_clock::now() : mono_clock::zero();
    std::unique_lock lock(mutex);
    if (locked || !waiters.empty()) {
      linked_waiter lw{waiters};
      lw.get().cv.wait(lock, [&] {
        return &waiters.front() == &lw.get() && !locked;
      });
    }
    locked = true;
    _set_locked_by();
    _account_acquired(track, start);
  }

  bool
  try_lock()
  {
    const bool track = track_stats.load(std::memory_order_relaxed);
    std::lock_guard lock(mutex);
    if (locked || !waiters.empty()) {
      return false;
    }
    locked = true;
    _set_locked_by();
    /* an uncontended acquisition, so there is no wait to account for */
    _account_acquired(track, mono_clock::zero());
    return true;
  }

  void
  unlock()
  {
    std::lock_guard lock(mutex);
    if (!mono_clock::is_zero(locked_at)) {
      held_ns.fetch_add((mono_clock::now() - locked_at).count(),
                        std::memory_order_relaxed);
      locked_at = mono_clock::zero();
    }
    locked = false;
    _reset_locked_by();
    if (!waiters.empty()) {
      waiters.front().cv.notify_one();
    }
  }

  bool
  is_locked() const
  {
    return locked;
  }

  /**
   * Enable or disable wait/hold time accounting.
   *
   * Disabled by default: when disabled lock() does not read the clock at
   * all, so the only cost is a relaxed load of a bool. Enabling it costs
   * three clock reads and three relaxed increments per acquisition, which is
   * why it is opt-in -- see mds_enable_phase_tracker, the one caller that
   * turns it on.
   */
  void set_track_stats(bool b) {
    track_stats.store(b, std::memory_order_relaxed);
  }
  bool get_track_stats() const {
    return track_stats.load(std::memory_order_relaxed);
  }

  /// a snapshot of the counters; safe to call without holding the mutex
  stats get_stats() const {
    stats s;
    s.acquisitions = acquisitions.load(std::memory_order_relaxed);
    s.wait_ns = wait_ns.load(std::memory_order_relaxed);
    s.held_ns = held_ns.load(std::memory_order_relaxed);
    return s;
  }

#ifdef CEPH_DEBUG_MUTEX
  bool
  is_locked_by_me() const
  {
    return is_locked() && locked_by == std::this_thread::get_id();
  }

private:
  void
  _set_locked_by()
  {
    locked_by = std::this_thread::get_id();
  }

  void
  _reset_locked_by()
  {
    locked_by = {};
  }
#else

private:
  void
  _set_locked_by()
  {}

  void
  _reset_locked_by()
  {}
#endif

private:
  /* called with `mutex` held, right after the mutex was acquired. `start` is
   * when the caller began waiting, or zero if it never did. */
  void _account_acquired(bool track, const mono_time& start) {
    if (!track) {
      return;
    }
    const auto now = mono_clock::now();
    if (!mono_clock::is_zero(start)) {
      wait_ns.fetch_add((now - start).count(), std::memory_order_relaxed);
    }
    acquisitions.fetch_add(1, std::memory_order_relaxed);
    locked_at = now;
  }

  struct waiter : boost::intrusive::list_base_hook<> {
    ceph::condition_variable cv;
  };

  using waiter_list =
      boost::intrusive::list<waiter, boost::intrusive::constant_time_size<false>>;

  class linked_waiter {
  public:
    explicit linked_waiter(waiter_list& waiters_) : waiters(waiters_)
    {
      waiters.push_back(w);
    }

    ~linked_waiter()
    {
      if (w.is_linked()) {
        waiters.erase(waiters.iterator_to(w));
      }
    }

    linked_waiter(const linked_waiter&) = delete;
    linked_waiter& operator=(const linked_waiter&) = delete;

    waiter& get()
    {
      return w;
    }

  private:
    waiter_list& waiters;
    waiter w;
  };

  bool locked = false;
  waiter_list waiters;
  ceph::mutex mutex;
  std::atomic<bool> track_stats = false;
  /* `locked_at` is only ever read or written with `mutex` held; it is left at
   * zero when tracking is off, which is also how unlock() knows whether the
   * current acquisition was accounted for. */
  mono_time locked_at = mono_clock::zero();
  std::atomic<uint64_t> acquisitions = 0;
  std::atomic<uint64_t> wait_ns = 0;
  std::atomic<uint64_t> held_ns = 0;
#ifdef CEPH_DEBUG_MUTEX
  std::thread::id locked_by = {};
#endif
};
} // namespace ceph
