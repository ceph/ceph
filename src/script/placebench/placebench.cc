// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Copyright (C) 2026 Clyso Technologies Inc.
// SPDX-License-Identifier: LGPL-2.1-or-later
//
// placebench: does cpu placement matter for OSD-like threads?
//
//   placebench copycrc  <secs> <bytes>        each thread: copy a buffer, crc32c it
//   placebench smallops <secs>                each thread: crc32c of a 4 KiB L1-resident block
//   placebench pingpong <secs>                2 threads bounce a cache line (hand-off latency)
//   placebench pollwork <secs> <pause>        thread 0: crc32c of 4 KiB blocks; the others
//                                             busy-poll an empty queue, as idle reactors do
//                                             (pause=1: with the pause instruction)
//   placebench pipeline <secs> <bytes>        threads in a ring pass work items through SPSC
//                                             queues; each hop does a crc over <bytes>
//
// Thread i is pinned to the i-th cpu of PB_CPUS (comma list), or of the
// process's affinity mask when PB_CPUS is unset. Prints one
// line: "<mode> threads=N ops=... rate=... unit".
//
// Build: g++ -O2 -march=native -pthread -o placebench placebench.cc

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>
#include <sched.h>

#if defined(__x86_64__) && defined(__SSE4_2__)
#include <nmmintrin.h>
#include <immintrin.h>
#define PB_PAUSE() _mm_pause()
static uint32_t crc32c(uint32_t crc, const uint8_t* p, size_t n)
{
  uint64_t c = crc;
  for (; n >= 8; n -= 8, p += 8) {
    uint64_t v;
    std::memcpy(&v, p, 8);
    c = _mm_crc32_u64(c, v);
  }
  for (; n; --n, ++p) {
    c = _mm_crc32_u8(static_cast<uint32_t>(c), *p);
  }
  return static_cast<uint32_t>(c);
}
#else
#define PB_PAUSE() do {} while (0)
static uint32_t crc32c(uint32_t crc, const uint8_t* p, size_t n)
{
  for (; n; --n, ++p) {
    crc ^= *p;
    for (int k = 0; k < 8; ++k) {
      crc = (crc >> 1) ^ (0x82f63b78u & (0u - (crc & 1u)));
    }
  }
  return crc;
}
#endif

using clk = std::chrono::steady_clock;

static std::vector<int> allowed_cpus()
{
  // PB_CPUS="0,16,1,17" sets the thread order explicitly
  if (const char* e = std::getenv("PB_CPUS")) {
    std::vector<int> v;
    for (const char* p = e; *p;) {
      v.push_back(std::atoi(p));
      while (*p && *p != ',') ++p;
      if (*p == ',') ++p;
    }
    return v;
  }
  cpu_set_t set;
  CPU_ZERO(&set);
  sched_getaffinity(0, sizeof(set), &set);
  std::vector<int> v;
  for (int i = 0; i < CPU_SETSIZE; ++i) {
    if (CPU_ISSET(i, &set)) {
      v.push_back(i);
    }
  }
  return v;
}

static void pin(int cpu)
{
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
}

static std::atomic<bool> stop{false};
static volatile uint32_t sink;

struct alignas(64) Counter { std::atomic<uint64_t> v{0}; };

static void run_for(double secs)
{
  std::this_thread::sleep_for(std::chrono::duration<double>(secs));
  stop = true;
}

// --- copycrc / smallops ---------------------------------------------------

static void copycrc_worker(int cpu, size_t bytes, Counter* out)
{
  pin(cpu);
  std::vector<uint8_t> src(bytes), dst(bytes);
  for (size_t i = 0; i < bytes; ++i) src[i] = static_cast<uint8_t>(i * 131 + cpu);
  uint64_t n = 0;
  uint32_t c = 0;
  while (!stop.load(std::memory_order_relaxed)) {
    std::memcpy(dst.data(), src.data(), bytes);
    c = crc32c(c, dst.data(), bytes);
    src[n % bytes] ^= 1;   // keep the compiler honest
    ++n;
  }
  sink = c;
  out->v = n;
}

// --- pollwork ---------------------------------------------------------------

struct alignas(64) Queue { std::atomic<uint64_t> head{0}; };
static Queue empty_queue;

static void poller(int cpu, bool pause, Counter* out)
{
  pin(cpu);
  uint64_t n = 0;
  while (!stop.load(std::memory_order_relaxed)) {
    if (empty_queue.head.load(std::memory_order_acquire) != 0) {
      break;   // never: the queue stays empty
    }
    if (pause) PB_PAUSE();
    ++n;
  }
  out->v = n;
}

// --- pingpong ---------------------------------------------------------------

struct alignas(64) Line { std::atomic<uint64_t> v{0}; };

static void pingpong(int cpu, Line* line, uint64_t parity, Counter* out)
{
  pin(cpu);
  uint64_t n = 0;
  while (!stop.load(std::memory_order_relaxed)) {
    uint64_t cur = line->v.load(std::memory_order_acquire);
    if ((cur & 1) == parity) {
      line->v.store(cur + 1, std::memory_order_release);
      ++n;
    }
  }
  out->v = n;
}

// --- pipeline -----------------------------------------------------------------

struct alignas(64) Spsc {
  static constexpr size_t N = 256;
  alignas(64) std::atomic<uint64_t> head{0};
  alignas(64) std::atomic<uint64_t> tail{0};
  alignas(64) uint32_t slots[N];
  bool push(uint32_t v) {
    uint64_t h = head.load(std::memory_order_relaxed);
    if (h - tail.load(std::memory_order_acquire) == N) return false;
    slots[h % N] = v;
    head.store(h + 1, std::memory_order_release);
    return true;
  }
  bool pop(uint32_t* v) {
    uint64_t t = tail.load(std::memory_order_relaxed);
    if (t == head.load(std::memory_order_acquire)) return false;
    *v = slots[t % N];
    tail.store(t + 1, std::memory_order_release);
    return true;
  }
};

static void pipeline_worker(int cpu, Spsc* in, Spsc* out, size_t bytes,
                            int seed_items, Counter* cnt)
{
  pin(cpu);
  std::vector<uint8_t> buf(bytes, static_cast<uint8_t>(cpu));
  for (int i = 0; i < seed_items; ++i) out->push(i);
  uint64_t n = 0;
  uint32_t v;
  while (!stop.load(std::memory_order_relaxed)) {
    if (!in->pop(&v)) continue;
    v = crc32c(v, buf.data(), bytes);
    while (!out->push(v) && !stop.load(std::memory_order_relaxed)) {}
    ++n;
  }
  cnt->v = n;
}

int main(int argc, char** argv)
{
  if (argc < 3) {
    std::fprintf(stderr, "usage: %s copycrc|smallops|pingpong|pipeline <secs> [bytes]\n", argv[0]);
    return 2;
  }
  const std::string mode = argv[1];
  const double secs = std::atof(argv[2]);
  const size_t bytes = argc > 3 ? std::strtoull(argv[3], nullptr, 0)
                                 : (mode == "pollwork" ? 0 : 4096);
  const auto cpus = allowed_cpus();
  const size_t nt = mode == "pingpong" ? 2 : cpus.size();
  if (cpus.size() < nt) {
    std::fprintf(stderr, "need %zu cpus in the affinity mask\n", nt);
    return 2;
  }
  std::vector<Counter> counts(nt);
  std::vector<std::thread> threads;
  std::vector<Line> lines(1);
  std::vector<Spsc> rings(nt);
  const auto t0 = clk::now();

  if (mode == "copycrc" || mode == "smallops") {
    const size_t b = mode == "smallops" ? 4096 : bytes;
    for (size_t i = 0; i < nt; ++i)
      threads.emplace_back(copycrc_worker, cpus[i], b, &counts[i]);
  } else if (mode == "pollwork") {
    if (nt < 2) {
      std::fprintf(stderr, "pollwork needs 2 or more cpus\n");
      return 2;
    }
    threads.emplace_back(copycrc_worker, cpus[0], 4096, &counts[0]);
    for (size_t i = 1; i < nt; ++i)
      threads.emplace_back(poller, cpus[i], bytes != 0, &counts[i]);
  } else if (mode == "pingpong") {
    threads.emplace_back(pingpong, cpus[0], &lines[0], 0, &counts[0]);
    threads.emplace_back(pingpong, cpus[1], &lines[0], 1, &counts[1]);
  } else if (mode == "pipeline") {
    for (size_t i = 0; i < nt; ++i)
      threads.emplace_back(pipeline_worker, cpus[i], &rings[i],
                           &rings[(i + 1) % nt], bytes, 64, &counts[i]);
  } else {
    std::fprintf(stderr, "unknown mode %s\n", mode.c_str());
    return 2;
  }
  run_for(secs);
  for (auto& t : threads) t.join();
  const double el = std::chrono::duration<double>(clk::now() - t0).count();
  uint64_t total = 0;
  for (auto& c : counts) total += c.v;

  if (mode == "copycrc") {
    std::printf("copycrc threads=%zu bytes=%zu ops=%lu rate=%.2f GB/s\n",
                nt, bytes, (unsigned long)total, total * (double)bytes / el / 1e9);
  } else if (mode == "smallops") {
    std::printf("smallops threads=%zu ops=%lu rate=%.0f kops/s\n",
                nt, (unsigned long)total, total / el / 1e3);
  } else if (mode == "pollwork") {
    std::printf("pollwork pollers=%zu pause=%d ops=%lu rate=%.0f kops/s\n",
                nt - 1, bytes != 0, (unsigned long)counts[0].v.load(),
                counts[0].v / el / 1e3);
  } else if (mode == "pingpong") {
    std::printf("pingpong cpus=%d,%d roundtrips=%lu rate=%.1f ns/handoff\n",
                cpus[0], cpus[1], (unsigned long)total,
                total ? el * 1e9 / total : 0.0);
  } else {
    std::printf("pipeline threads=%zu bytes=%zu ops=%lu rate=%.0f kops/s\n",
                nt, bytes, (unsigned long)total, total / el / 1e3);
  }
  return 0;
}
