// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_PRIORITY_CACHE_H
#define CEPH_PRIORITY_CACHE_H

#include <stdint.h>
#include <chrono>
#include <string>
#include <vector>
#include <memory>
#include <unordered_map>
#include "common/perf_counters.h"
#include "include/ceph_assert.h"

namespace PriorityCache {
  // Reserve 16384 slots for PriorityCache perf counters
  const int PERF_COUNTER_LOWER_BOUND = 1073741824;
  const int PERF_COUNTER_MAX_BOUND = 1073758208;

  enum MallocStats {
    M_FIRST = PERF_COUNTER_LOWER_BOUND,
    M_TARGET_BYTES,
    M_MAPPED_BYTES,
    M_UNMAPPED_BYTES,
    M_HEAP_BYTES,
    M_CACHE_BYTES,
    M_LAST,
  };

  enum Priority {
    PRI0,
    PRI1,
    PRI2,
    PRI3,
    PRI4,
    PRI5,
    PRI6,
    PRI7,
    PRI8,
    PRI9,
    PRI10,
    PRI11,
    LAST = PRI11,
  };

  enum Extra {
    E_RESERVED = Priority::LAST+1,
    E_COMMITTED,
    E_LAST = E_COMMITTED,
  };

  int64_t get_chunk(uint64_t usage, uint64_t total_bytes);

  /* How tune_memory() gives free heap memory back to the OS.
   *
   * With free_reserve_ratio and max_bytes both zero (the default) all free
   * memory is released in a single call each time, which holds the
   * allocator's page heap lock for the whole release.
   *
   * Otherwise free memory is kept for reuse while there is room for it
   * below the memory target, and released once the memory in use gets
   * close to the target:
   *
   *   max_free_kept = min(free_reserve_ratio * target, MAX_FREE_RESERVE)
   *   free_to_keep  = min(target - in_use - max_free_kept, max_free_kept)
   *
   * (0 when the first term is negative), where in_use is mapped memory
   * minus free memory.  The second term keeps
   * a margin below the target that free memory may not fill, so that the
   * cache autotuner, which grows the caches only while mapped memory is
   * below the target, keeps growing them into that space.  An OSD whose
   * caches have grown to the target therefore keeps no free memory.
   *
   * Free memory above free_to_keep is released, at most max_bytes per call
   * (0 means no limit) unless mapped memory is above the target, in which
   * case at least the excess is released.  The release is done in
   * chunk_bytes pieces (0 means one piece, otherwise at least
   * MIN_RELEASE_CHUNK) with a pause between pieces so that other threads can
   * take the lock.  The allocator releases whole free spans, so a free span
   * larger than a piece is still released, under the lock, at once.
   * release_all_at_once() mode ignores chunk_bytes and pause; to release all
   * free memory in pieces, set free_reserve_ratio to 0 and max_bytes to a
   * large value.
   */
  constexpr uint64_t MIN_RELEASE_CHUNK = 1ull << 20;
  constexpr uint64_t MAX_FREE_RESERVE = 512ull << 20;

  struct HeapReleaseParams {
    double free_reserve_ratio = 0;
    uint64_t max_bytes = 0;
    uint64_t chunk_bytes = 0;
    std::chrono::microseconds pause{0};

    bool release_all_at_once() const {
      return free_reserve_ratio <= 0 && max_bytes == 0;
    }
  };

  // Free memory to leave unreleased, given the memory in use (mapped minus
  // free).
  uint64_t get_free_to_keep(const HeapReleaseParams& params, uint64_t target,
                            uint64_t in_use);

  // Bytes to ask the allocator to release this time.
  uint64_t get_bytes_to_release(const HeapReleaseParams& params,
                                uint64_t target, uint64_t mapped,
                                uint64_t free_bytes, uint64_t free_to_keep);

  struct PriCache {
    virtual ~PriCache();

    /* Ask the cache to request memory for the given priority. Note that the
     * cache may ultimately be allocated less memory than it requests here.
     */
    virtual int64_t request_cache_bytes(PriorityCache::Priority pri, uint64_t total_cache) const = 0;

    // Get the number of bytes currently allocated to the given priority.
    virtual int64_t get_cache_bytes(PriorityCache::Priority pri) const = 0;

    // Get the number of bytes currently allocated to all priorities.
    virtual int64_t get_cache_bytes() const = 0;

    // Allocate bytes for a given priority.
    virtual void set_cache_bytes(PriorityCache::Priority pri, int64_t bytes) = 0;

    // Allocate additional bytes for a given priority.
    virtual void add_cache_bytes(PriorityCache::Priority pri, int64_t bytes) = 0;

    /* Commit the current number of bytes allocated to the cache.  Space is
     * allocated in chunks based on the allocation size and current total size
     * of memory available for caches. */
    virtual int64_t commit_cache_size(uint64_t total_cache) = 0;

    /* Get the current number of bytes allocated to the cache. this may be
     * larger than the value returned by get_cache_bytes as it includes extra
     * space for future growth. */
    virtual int64_t get_committed_size() const = 0;

    // Get the ratio of available memory this cache should target.
    virtual double get_cache_ratio() const = 0;

    // Set the ratio of available memory this cache should target.
    virtual void set_cache_ratio(double ratio) = 0;

    // Get the name of this cache.
    virtual std::string get_cache_name() const = 0;

    // Rotate the bins
    virtual void shift_bins() = 0;

    // Import user bins (from PRI1 to LAST-1)
    virtual void import_bins(const std::vector<uint64_t> &bins) = 0;

    // Set bins (PRI0 and LAST should be ignored)
    virtual void set_bins(PriorityCache::Priority pri, uint64_t end_bin) = 0;

    // Get bins
    virtual uint64_t get_bins(PriorityCache::Priority pri) const = 0;
  };

  class Manager {
    CephContext* cct = nullptr;
    PerfCounters* logger;
    std::unordered_map<std::string, PerfCounters*> loggers;
    std::unordered_map<std::string, std::vector<int>> indexes;
    std::unordered_map<std::string, std::shared_ptr<PriCache>> caches;

    // Start perf counter slots after the malloc stats.
    int cur_index = MallocStats::M_LAST;

    uint64_t min_mem = 0;
    uint64_t max_mem = 0;
    uint64_t target_mem = 0;
    uint64_t tuned_mem = 0;
    bool reserve_extra;
    std::string name;
    HeapReleaseParams release_params;

    void release_free_memory();
  public:
    Manager(CephContext *c, uint64_t min, uint64_t max, uint64_t target,
            bool reserve_extra, const std::string& name = std::string(),
            const HeapReleaseParams& release_params = HeapReleaseParams());
    ~Manager();
    void set_min_memory(uint64_t min) {
      min_mem = min;
    }
    void set_max_memory(uint64_t max) {
      max_mem = max;
    }
    void set_target_memory(uint64_t target) {
      target_mem = target;
    }
    void set_heap_release_params(const HeapReleaseParams& p) {
      release_params = p;
    }
    uint64_t get_tuned_mem() const {
      return tuned_mem;
    }
    void insert(const std::string& name, const std::shared_ptr<PriCache> c,
                bool enable_perf_counters);
    void erase(const std::string& name);
    void clear();
    void tune_memory();
    void balance();
    void shift_bins();
  private:
    void balance_priority(int64_t *mem_avail, Priority pri);
  };
}

#endif
