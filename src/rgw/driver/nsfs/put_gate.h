// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <utility>

#include <boost/asio/post.hpp>

#include "common/async/yield_context.h"
#include "common/async/yield_waiter.h"

namespace rgw { namespace sal { namespace nsfs {

/* How many PUTs may have a new file open at a time.
 *
 * GPFS closes a new file more slowly the more of them are open on the
 * node, whoever opened them.  Measured 2026-12-26 with 4 KiB files made
 * by 32 threads of a plain C program, no gateway and no io_uring:
 *
 *   new files open      32       64      160      256
 *   files/s         11-14k      11k     5.5k     4.0k
 *   a close         1.0 ms   2.0 ms   4.5 ms   6.6 ms
 *
 * So a gateway's PUT rate falls as its clients increase.  XFS does not do
 * this, and a limit of 48 costs it 4-6% from 160 clients on, so only GPFS
 * has one (FSStrategy::put_max_open_files()).  A PUT that takes
 * a slot opens, writes, publishes and closes its file while it has it,
 * and never waits for its client then (NSFSAtomicWriter::complete()).
 *
 * The slot goes to whoever has waited longest.  A coroutine that waits is
 * suspended and holds no thread;  without one the thread waits. */
class PutGate {
  struct Waiter {
    ceph::async::yield_waiter<int> suspended;
    std::condition_variable cv;
    bool is_coroutine{false};
    bool granted{false};
  };

  const unsigned limit;
  mutable std::mutex mtx;
  unsigned used{0};
  unsigned most{0};
  std::deque<std::shared_ptr<Waiter>> queue;

  void release() {
    std::unique_lock l{mtx};
    if (queue.empty()) {
      --used;
      return;
    }
    /* handed over, so `used` stays as it is */
    auto w = std::move(queue.front());
    queue.pop_front();
    w->granted = true;
    if (! w->is_coroutine) {
      w->cv.notify_one();
      return;
    }
    auto ex = w->suspended.get_executor();
    l.unlock();
    /* posted, so that it never runs on the stack of the PUT that lets go.
     * Empty if a cancellation resumed it first. */
    boost::asio::post(ex, [w] {
      if (w->suspended) {
        w->suspended.complete(boost::system::error_code{}, 0);
      }
    });
  }

public:
  /* 0:  no limit */
  explicit PutGate(unsigned limit) : limit(limit) {}
  PutGate(const PutGate&) = delete;
  PutGate& operator=(const PutGate&) = delete;

  class Slot {
    friend class PutGate;
    PutGate* gate{nullptr};
  public:
    Slot() = default;
    Slot(const Slot&) = delete;
    Slot& operator=(const Slot&) = delete;
    ~Slot() {
      if (gate) {
        gate->release();
      }
    }
  };

  bool enabled() const { return limit > 0; }

  /* 0, or -ECANCELED where the waiting coroutine was cancelled */
  int acquire(Slot& slot, optional_yield y) {
    if (! enabled()) {
      return 0;
    }
    std::unique_lock l{mtx};
    if (used < limit) {
      most = std::max(most, ++used);
      slot.gate = this;
      return 0;
    }
    auto w = std::make_shared<Waiter>();
    queue.push_back(w);
    if (y) {
      w->is_coroutine = true;
      boost::system::error_code ec;
      w->suspended.async_wait(l, y.get_yield_context()[ec]);
      if (! w->granted) {
        std::erase(queue, w);
        return -ECANCELED;
      }
    } else {
      w->cv.wait(l, [&w] { return w->granted; });
    }
    slot.gate = this;
    return 0;
  }

  unsigned in_use() const {
    std::lock_guard l{mtx};
    return used;
  }
  /* the most slots ever taken at a time */
  unsigned most_used() const {
    std::lock_guard l{mtx};
    return most;
  }
  size_t waiting() const {
    std::lock_guard l{mtx};
    return queue.size();
  }
};

} } } // namespace rgw::sal::nsfs
