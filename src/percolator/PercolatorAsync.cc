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

// Non-blocking submission API of librados-percolator: a bounded pool of
// library threads runs the (blocking) transaction logic, so that callers on an
// event loop never block their own thread.
//
// Each request is a two-phase task. Phase one runs on a worker and does the
// work (or, during shutdown or after too long in the queue, nothing); it
// returns phase two, the bound user completion. The worker counts the request
// as no longer outstanding before it runs phase two, so a completion that
// submits a follow-up request does not count against the bound itself.
//
// Workers share the pool state through a shared_ptr: a completion may destroy
// the Client, and the worker running it then leaves on its own after the
// completion returns, touching only the state it co-owns.

#include "PercolatorAsyncPool.h"

#include <chrono>
#include <condition_variable>
#include <deque>
#include <errno.h>
#include <exception>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace rados::percolator {

namespace {

constexpr uint32_t kDefaultAsyncThreads = 16;
constexpr uint32_t kDefaultAsyncQueueMax = 64;

using Clock = std::chrono::steady_clock;

} // anonymous namespace

struct Client::AsyncPool::State {
  struct Item {
    Task task;
    Clock::time_point accepted;
  };
  std::mutex mu;
  std::condition_variable cv;
  std::deque<Item> queue;
  std::vector<std::thread> threads;
  uint32_t max_threads = kDefaultAsyncThreads;
  uint32_t queue_max = kDefaultAsyncQueueMax;
  Clock::duration queue_timeout{0}; // 0 = no limit
  uint32_t idle = 0;         // workers blocked waiting for work
  uint32_t running = 0;      // tasks in phase one
  uint32_t outstanding = 0;  // accepted, phase two not yet started
  bool stopping = false;
  uint64_t submitted = 0;
  uint64_t rejected_busy = 0;
  uint64_t completed = 0;
  uint64_t completion_exceptions = 0;
  uint64_t queue_timeouts = 0;

  // The code phase one of a request popped now runs with.
  int code_for(const Item& item) {
    if (stopping) return -ESHUTDOWN;
    if (queue_timeout.count() > 0 && Clock::now() - item.accepted > queue_timeout) {
      ++queue_timeouts;
      return -ETIMEDOUT;
    }
    return 0;
  }

  static void worker(std::shared_ptr<State> st) {
    std::unique_lock<std::mutex> lk(st->mu);
    for (;;) {
      ++st->idle;
      st->cv.wait(lk, [&] { return st->stopping || !st->queue.empty(); });
      --st->idle;
      if (st->queue.empty()) {
        break; // stopping, and every queued request has been completed
      }
      Item item = std::move(st->queue.front());
      st->queue.pop_front();
      const int code = st->code_for(item);
      ++st->running;
      lk.unlock();

      BoundCompletion done;
      try {
        done = item.task(code);
      } catch (...) {
        // Tasks catch everything themselves; only a failure to build the
        // bound completion (allocation) can land here, and then the
        // completion cannot be called. Keep the pool alive.
      }
      item.task = nullptr;

      lk.lock();
      --st->running;
      --st->outstanding;
      lk.unlock();
      bool threw = false;
      if (done) {
        try {
          done();
        } catch (...) {
          threw = true;
        }
      }
      // Destroy the completion (and whatever it captured) before reporting it
      // as done, so that nothing of it outlives ~Client().
      done = nullptr;
      lk.lock();
      ++st->completed;
      if (threw) ++st->completion_exceptions;
    }
  }
};

Client::AsyncPool::~AsyncPool() {
  shutdown();
}

Client::AsyncPool::State* Client::AsyncPool::state(const ClientConfig& cfg) {
  std::call_once(once_, [&] {
    auto st = std::make_shared<State>();
    st->max_threads = cfg.async_threads ? cfg.async_threads : kDefaultAsyncThreads;
    st->queue_max = cfg.async_queue_max ? cfg.async_queue_max : kDefaultAsyncQueueMax;
    st->queue_timeout = std::chrono::milliseconds(cfg.async_queue_timeout_ms);
    st_ = std::move(st);
  });
  return st_.get();
}

int Client::AsyncPool::submit(const ClientConfig& cfg, Task task) {
  State* st = state(cfg);
  if (!st) return -ESHUTDOWN; // shut down before first use
  std::lock_guard<std::mutex> lk(st->mu);
  if (st->stopping) return -ESHUTDOWN;
  if (st->outstanding >= st->max_threads + st->queue_max) {
    ++st->rejected_busy;
    return -EBUSY;
  }
  st->queue.push_back(State::Item{std::move(task), Clock::now()});
  if (st->queue.size() > st->idle && st->threads.size() < st->max_threads) {
    try {
      st->threads.emplace_back(&State::worker, st_);
    } catch (...) {
      // No thread was started (std::system_error) or the vector could not
      // grow (std::bad_alloc); either way `threads` is unchanged.
      if (st->threads.empty()) {
        st->queue.pop_back();
        return -EAGAIN;
      }
      // Some workers exist; they will get to it.
    }
  }
  ++st->outstanding;
  ++st->submitted;
  st->cv.notify_one();
  return 0;
}

AsyncPoolStats Client::AsyncPool::stats(const ClientConfig& cfg) {
  AsyncPoolStats s;
  State* st = state(cfg);
  if (!st) return s;
  std::lock_guard<std::mutex> lk(st->mu);
  s.threads = static_cast<uint32_t>(st->threads.size());
  s.running = st->running;
  s.queued = static_cast<uint32_t>(st->queue.size());
  s.submitted = st->submitted;
  s.rejected_busy = st->rejected_busy;
  s.completed = st->completed;
  s.completion_exceptions = st->completion_exceptions;
  s.queue_timeouts = st->queue_timeouts;
  return s;
}

void Client::AsyncPool::shutdown() noexcept {
  // Marks the pool as used if it never was: later submissions then find no
  // state and are refused, and nothing is allocated.
  std::call_once(once_, [] {});
  std::shared_ptr<State> st = st_;
  if (!st) return;
  std::vector<std::thread> threads;
  {
    std::lock_guard<std::mutex> lk(st->mu);
    st->stopping = true;
    threads.swap(st->threads);
  }
  st->cv.notify_all();
  // Workers finish their current request, then complete every queued one
  // with -ESHUTDOWN before they exit.
  const auto self = std::this_thread::get_id();
  bool on_worker = false;
  for (auto& t : threads) {
    if (t.get_id() == self) {
      // A completion is destroying the Client: this worker cannot join
      // itself. It leaves on its own once that completion returns.
      on_worker = true;
      t.detach();
    } else {
      t.join();
    }
  }
  if (on_worker) {
    // Every other worker has exited; complete what is left from here (also a
    // library thread) so nothing remains once ~Client() returns.
    std::unique_lock<std::mutex> lk(st->mu);
    while (!st->queue.empty()) {
      Task task = std::move(st->queue.front().task);
      st->queue.pop_front();
      lk.unlock();
      BoundCompletion done;
      bool threw = false;
      try {
        done = task(-ESHUTDOWN);
        task = nullptr;
        if (done) done();
      } catch (...) {
        threw = true;
      }
      done = nullptr;
      lk.lock();
      --st->outstanding;
      ++st->completed;
      if (threw) ++st->completion_exceptions;
    }
  }
}

AsyncPoolStats Client::async_stats() const {
  return async_pool().stats(config());
}

int Client::run_async(TxnBody body,
                      TxnCompletion on_complete,
                      int max_retries,
                      TxnOptions opts) {
  return run_async(std::move(body), TxnOnCommit{}, std::move(on_complete),
                   max_retries, opts);
}

int Client::run_async(TxnBody body,
                      TxnOnCommit on_commit,
                      TxnCompletion on_complete,
                      int max_retries,
                      TxnOptions opts) {
  if (!body || !on_complete) return -EINVAL;
  AsyncPool::Task task = [this, body = std::move(body), oc = std::move(on_commit),
               cb = std::move(on_complete),
               max_retries, opts](int code) mutable -> AsyncPool::BoundCompletion {
    int r = code;
    TxnStats stats{}; // outcome ABORTED unless run() says otherwise
    if (code == 0) {
      try {
        // A throwing body abandons the attempt before commit: nothing is
        // written, the outcome is ABORTED.
        auto guarded = [&body](Txn& txn) -> int {
          try {
            return body(txn);
          } catch (...) {
            return -EIO;
          }
        };
        // on_commit runs here, on the worker, in phase one (no pool lock
        // held), only for the committed attempt. Its exception is not the
        // library's: the transaction is committed, so the outcome stays.
        bool oc_threw = false;
        auto commit_cb = [&oc, &oc_threw](Txn& txn) {
          if (!oc) return;
          try {
            oc(txn);
          } catch (...) {
            oc_threw = true;
          }
        };
        r = run(guarded, commit_cb, max_retries, opts, &stats);
        if (oc_threw && r == 0) r = -EIO;
      } catch (...) {
        // Thrown by the library itself (e.g. allocation failure), possibly
        // during commit: the outcome cannot be known.
        r = -EIO;
        stats.outcome = TxnOutcome::UNKNOWN;
      }
    }
    return [cb = std::move(cb), r, stats]() { cb(r, stats); };
  };
  return async_pool().submit(config(), std::move(task));
}

int Client::snapshot_get_async(const std::string& pool,
                               const std::string& oid,
                               const std::string& key,
                               SnapshotGetCompletion on_complete) {
  if (!on_complete) return -EINVAL;
  AsyncPool::Task task = [this, pool, oid, key,
               cb = std::move(on_complete)](int code) mutable -> AsyncPool::BoundCompletion {
    int r = code;
    auto res = std::make_shared<SnapshotGetResult>();
    if (code == 0) {
      try {
        r = snapshot_get(pool, oid, key, res->value, res->found,
                         &res->read_ts, &res->commit_ts);
      } catch (...) {
        r = -EIO;
      }
    }
    return [cb = std::move(cb), r, res]() { cb(r, std::move(*res)); };
  };
  return async_pool().submit(config(), std::move(task));
}

int Client::snapshot_log_list_async(const std::string& pool,
                                    const std::string& oid,
                                    const std::string& seq_key,
                                    uint64_t after,
                                    uint32_t max_items,
                                    LogListCompletion on_complete) {
  if (!on_complete) return -EINVAL;
  AsyncPool::Task task = [this, pool, oid, seq_key, after, max_items,
               cb = std::move(on_complete)](int code) mutable -> AsyncPool::BoundCompletion {
    int r = code;
    auto res = std::make_shared<LogListResult>();
    if (code == 0) {
      try {
        r = snapshot_log_list(pool, oid, seq_key, after, max_items, *res);
      } catch (...) {
        r = -EIO;
      }
    }
    return [cb = std::move(cb), r, res]() { cb(r, std::move(*res)); };
  };
  return async_pool().submit(config(), std::move(task));
}

int Client::snapshot_scan_async(const std::string& pool,
                                const std::string& oid,
                                const std::string& prefix,
                                uint32_t max_items,
                                SnapshotScanCompletion on_complete) {
  if (!on_complete) return -EINVAL;
  AsyncPool::Task task = [this, pool, oid, prefix, max_items,
               cb = std::move(on_complete)](int code) mutable -> AsyncPool::BoundCompletion {
    int r = code;
    auto res = std::make_shared<SnapshotScanResult>();
    if (code == 0) {
      try {
        r = snapshot_scan(pool, oid, prefix, res->items, max_items,
                          &res->read_ts, &res->more);
      } catch (...) {
        r = -EIO;
      }
    }
    return [cb = std::move(cb), r, res]() { cb(r, std::move(*res)); };
  };
  return async_pool().submit(config(), std::move(task));
}

} // namespace rados::percolator
