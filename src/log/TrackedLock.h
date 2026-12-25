// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LOG_TRACKEDLOCK_H
#define CEPH_LOG_TRACKEDLOCK_H

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <system_error>

#include <pthread.h>

namespace ceph {
namespace logging {

/**
 * A std::mutex that records the thread that holds it.
 *
 * Only TrackedLock can lock the mutex, so each lock records the holder.
 * The holder names a thread only while that thread holds the mutex, or
 * waits on a condition variable through TrackedLock::wait(). The value 0
 * means "no holder".
 *
 * The type uses std::mutex, not ceph::mutex, because ceph::mutex cannot
 * tell if a different thread holds it:
 * - A release build keeps no holder in ceph::mutex. There,
 *   ceph_mutex_is_locked_by_me() is always true.
 * - mutex_debug::is_locked_by_me() answers only for the calling thread.
 *   The fatal signal handler asks about a different thread.
 * - lockdep cannot track the log locks. lockdep_will_lock() writes to the
 *   log while it holds lockdep_mutex.
 */
class TrackedMutex {
public:
  TrackedMutex() = default;
  TrackedMutex(const TrackedMutex&) = delete;
  TrackedMutex& operator=(const TrackedMutex&) = delete;

  /**
   * true if the given thread holds the mutex
   *
   * Lock-free and async-signal-safe. For a different thread T, the caller
   * must synchronize with T first:
   * - after its last lock operation on the mutex, T writes an atomic with
   *   a release store (or stronger), and does no more lock operations, for
   *   example because T is stopped in a signal handler;
   * - the caller reads that atomic with an acquire load (or stronger)
   *   before the call.
   * Then the caller sees the last holder store of T or a later store. Only
   * a thread that holds the mutex can make a later store.
   *
   * The answer is not exact. The holder store and the lock operation are
   * separate steps. Thus T holds the mutex, and the holder does not name
   * T, in three short windows:
   * - after TrackedLock takes the mutex, before it stores T;
   * - in wait(), after cond.wait() takes the mutex again, before the store
   *   of T;
   * - in unlock() and in the destructor, after the store of 0, before the
   *   release of the mutex.
   * If T stops in such a window, for example in a signal handler, the
   * answer is false. A caller that then takes the mutex waits for all
   * time, thus it must bound that wait. During a condition wait, the
   * answer can be true while T does not hold the mutex.
   *
   * @param thread the thread to examine; 0 gives false
   */
  bool is_held_by(pthread_t thread) const noexcept {
    return thread != 0 &&
      thread == m_holder.load(std::memory_order_relaxed);
  }

private:
  friend class TrackedLock;

  using holder_t = std::atomic<pthread_t>;
  static_assert(holder_t::is_always_lock_free,
                "a signal handler reads the holder");

  std::mutex m_mutex;
  holder_t m_holder{};
};

/**
 * A lock on a TrackedMutex. It records the holder of the mutex.
 *
 * The lock writes the calling thread to the holder after it takes the
 * mutex. It writes 0 to the holder before it releases the mutex.
 *
 * wait() writes the calling thread to the holder again when the wait
 * ends, because a different thread can take the mutex during the wait and
 * write 0 when it releases it. During the wait, the holder can still name
 * the waiting thread. This answer is conservative.
 *
 * Like std::unique_lock, lock() and unlock() throw std::system_error when
 * the lock is in the wrong state, and wait() does the same when the lock
 * does not hold the mutex. Then the holder does not change.
 */
class TrackedLock {
public:
  explicit TrackedLock(TrackedMutex& mutex)
    : m_mutex(mutex), m_lock(mutex.m_mutex), m_self(pthread_self())
  {
    m_mutex.m_holder.store(m_self, std::memory_order_relaxed);
  }

  ~TrackedLock()
  {
    // When the lock does not hold the mutex, a different thread can hold
    // it. Do not write the holder then.
    if (m_lock.owns_lock()) {
      m_mutex.m_holder.store(0, std::memory_order_relaxed);
    }
  }

  TrackedLock(const TrackedLock&) = delete;
  TrackedLock& operator=(const TrackedLock&) = delete;
  TrackedLock(TrackedLock&&) = delete;
  TrackedLock& operator=(TrackedLock&&) = delete;

  void lock()
  {
    // throws before it locks if the lock holds the mutex
    m_lock.lock();
    m_mutex.m_holder.store(m_self, std::memory_order_relaxed);
  }

  void unlock()
  {
    if (m_lock.owns_lock()) {
      m_mutex.m_holder.store(0, std::memory_order_relaxed);
    }
    // throws if the lock does not hold the mutex
    m_lock.unlock();
  }

  /// Wait on cond. Record this thread as the holder again after the wait.
  void wait(std::condition_variable& cond)
  {
    if (!m_lock.owns_lock()) {
      throw std::system_error(
        std::make_error_code(std::errc::operation_not_permitted));
    }
    cond.wait(m_lock);
    m_mutex.m_holder.store(m_self, std::memory_order_relaxed);
  }

private:
  TrackedMutex& m_mutex;
  std::unique_lock<std::mutex> m_lock;
  const pthread_t m_self;
};

} // namespace logging
} // namespace ceph

#endif
