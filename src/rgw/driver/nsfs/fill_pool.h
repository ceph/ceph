// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "common/Thread.h"

namespace rgw { namespace sal { namespace nsfs {

/* The threads a listing-cache fill builds its rows on.
 *
 * A fill makes one row per file, from a statx, an open, the file's
 * attributes and a close (Directory::fill_cache()).  Done an entry at a
 * time on the thread that asked for the listing, that is as fast as the
 * filesystem answers one caller, and a clustered filesystem answers one
 * caller slowly.  Measured 2026-12-21 over 200,000 files in one
 * directory, the syscalls alone:
 *
 *                     GPFS            ext4
 *   one thread        54-117 us       11 us    an entry
 *     of it the open  40-98 us        2.7 us
 *   16 threads        12 us           2.3 us
 *   32 threads        11 us           2.7 us, at twice the CPU of 16
 *   io_uring          16-21 us        9-10 us
 *
 * io_uring is not what this uses.  Its getxattr always runs on an io-wq
 * worker and refuses a direct descriptor, so an open cannot be chained to
 * the reads that follow it, and batches of 64 to 256 entries cost three
 * times the CPU of one thread on GPFS and three to six times on ext4,
 * for less than the threads give.
 *
 * Plain:  a queue and threads, started by the driver before it serves a
 * request and stopped when it finalizes.  The threads are the gateway's
 * and never an identity's, which is what a fill's reads are
 * (File::open()), and each takes CAP_DAC_READ_SEARCH on its first read as
 * any thread does (hold_thread_capabilities()).  Started there, and not
 * by the first fill, so that no thread is made by one holding a raised
 * capability, which it would inherit.
 *
 * A task only builds rows.  It never submits and never waits on another,
 * so a walk that waits on its tasks cannot wait on itself. */
class FillPool {
  /* start() and shutdown(), one at a time */
  std::mutex lifecycle;
  std::mutex mtx;
  std::condition_variable work;
  std::deque<std::function<void()>> queue;
  std::vector<std::thread> threads;
  /* threads.size(), for a fill to ask without the lock */
  std::atomic<size_t> nthreads{0};
  /* drivers that started it:  one, but for a process that makes two */
  unsigned users{0};
  bool stopping{false};

  void worker() {
    for (;;) {
      std::function<void()> fn;
      {
	std::unique_lock lock(mtx);
	work.wait(lock, [this] { return stopping || !queue.empty(); });
	if (queue.empty()) {
	  return;
	}
	fn = std::move(queue.front());
	queue.pop_front();
      }
      fn();
    }
  }

public:
  FillPool() = default;
  ~FillPool() { shutdown(); }

  FillPool(const FillPool&) = delete;
  FillPool& operator=(const FillPool&) = delete;

  /* `n` threads, where none are running;  0 leaves the fill on its
   * caller's thread */
  void start(unsigned n) {
    std::lock_guard life(lifecycle);
    std::lock_guard lock(mtx);
    ++users;
    if (!threads.empty() || (n == 0)) {
      return;
    }
    stopping = false;
    threads.reserve(n);
    for (unsigned i = 0; i < n; ++i) {
      threads.push_back(make_named_thread("nsfs_fill", [this] { worker(); }));
    }
    nthreads = threads.size();
  }

  /* the last stop() joins the threads, after the tasks already queued */
  void stop() {
    {
      std::lock_guard lock(mtx);
      if ((users == 0) || (--users > 0)) {
	return;
      }
    }
    shutdown();
  }

  void shutdown() {
    std::lock_guard life(lifecycle);
    std::vector<std::thread> joining;
    {
      std::lock_guard lock(mtx);
      stopping = true;
      joining.swap(threads);
      nthreads = 0;
    }
    work.notify_all();
    for (auto& t : joining) {
      if (t.joinable()) {
	t.join();
      }
    }
  }

  /* how many threads build rows;  0 where the pool is not running */
  size_t size() const { return nthreads.load(std::memory_order_relaxed); }

  /* false where no thread will run `fn`, which is then the caller's */
  bool submit(std::function<void()> fn) {
    {
      std::lock_guard lock(mtx);
      if (threads.empty()) {
	return false;
      }
      queue.push_back(std::move(fn));
    }
    work.notify_one();
    return true;
  }
};

/* fn(i) for every i below `n`, `chunk` of them at a time, on the pool's
 * threads and on this one;  returns when all are done.  `fn` must not
 * throw.
 *
 * This thread works too, and waits only for chunks a thread has taken, so
 * a pool busy with a fill delays it by nothing it has queued:  a task
 * that starts after the last chunk was taken returns without touching
 * this frame. */
template <typename F>
void pooled_for_each(FillPool& pool, size_t n, size_t chunk, F&& fn)
{
  const size_t chunks = (n + chunk - 1) / chunk;
  struct Shared {
    std::atomic<size_t> next{0};
    std::mutex m;
    std::condition_variable cv;
    size_t done{0};			/* chunks, under m */
  };
  auto s = std::make_shared<Shared>();
  auto work = [s, f = &fn, n, chunk, chunks] {
    size_t mine = 0;
    for (size_t c; (c = s->next.fetch_add(1)) < chunks; ++mine) {
      const size_t end = std::min(n, (c + 1) * chunk);
      for (size_t i = c * chunk; i < end; ++i) {
	(*f)(i);
      }
    }
    if (mine > 0) {
      std::lock_guard l{s->m};
      s->done += mine;
      if (s->done == chunks) {
	s->cv.notify_all();
      }
    }
  };
  const size_t helpers = (chunks > 1) ? std::min(pool.size(), chunks - 1) : 0;
  try {
    for (size_t i = 0; (i < helpers) && pool.submit(work); ++i) {
    }
  } catch (const std::exception&) {
    /* fewer helpers:  this thread takes what they do not */
  }
  work();
  std::unique_lock l{s->m};
  s->cv.wait(l, [&] { return s->done == chunks; });
}

/* the process's, started and stopped by NSFSDriver */
inline FillPool& fill_pool()
{
  static FillPool pool;
  return pool;
}

} } } // namespace rgw::sal::nsfs
