// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef ROCKSDB_BINNED_2Q_CACHE
#define ROCKSDB_BINNED_2Q_CACHE

#include <string>
#include <mutex>
#include <boost/circular_buffer.hpp>

#include "ShardedCache.h"
#include "BinnedLRUCache.h"  // the handle and its hash table are shared
#include "common/dout.h"
#include "include/ceph_assert.h"
#include "common/ceph_context.h"
#include "common/admin_socket.h"
#include "common/ceph_time.h"

namespace rocksdb_cache {

// A binned LRU cache with a probation part, after 2Q (Johnson and Shasha,
// 1994): a new block waits on probation until it has shown that it is used
// again, and only then enters the main pool. One pass over many keys goes
// through probation and leaves the main pool alone. Selected with
// rocksdb_cache_type = binned_2q; binned_lru (BinnedLRUCache) is not changed.
// The handle (BinnedLRUHandle) and its hash table are shared with it.

std::shared_ptr<rocksdb::Cache> NewBinned2QCache(
    CephContext *c,
    const std::string& name,
    size_t capacity,
    int num_shard_bits = -1,
    bool strict_capacity_limit = false,
    double high_pri_pool_ratio = 0.0);

// Handle state of the binned_2q cache, kept in spare bits of
// BinnedLRUHandle::flags (binned_lru uses bits 1, 2, 4 and 8).
inline bool InProbation(const BinnedLRUHandle* e) { return e->flags & 16; }
inline void SetInProbation(BinnedLRUHandle* e, bool v) {
  if (v) { e->flags |= 16; } else { e->flags &= ~16; }
}
// used once in an age bin later than the one it came in
inline bool HasLaterHit(const BinnedLRUHandle* e) { return e->flags & 32; }
inline void SetLaterHit(BinnedLRUHandle* e, bool v) {
  if (v) { e->flags |= 32; } else { e->flags &= ~32; }
}
// inserted and not yet released by its inserter
inline bool IsNew(const BinnedLRUHandle* e) { return e->flags & 64; }
inline void SetNew(BinnedLRUHandle* e, bool v) {
  if (v) { e->flags |= 64; } else { e->flags &= ~64; }
}

// the statistics of binned_lru, and the bytes on probation
enum stat2q_e : int {
  l_probation = stat_cnt,  // bytes of entries used only once so far
  stat2q_cnt
};

struct Binned2QShardStats {
  uint64_t val[stat2q_cnt] = {0};
  uint64_t& operator[](int idx) {
    return val[idx];
  }

  static constexpr char const* stat_name[stat2q_cnt] = {
    "capacity",
    "usage",
    "pinned",
    "elems",
    "inserts",
    "lookups",
    "hits",
    "misses",
    "probation",
  };
  static constexpr char const* stat_descr[stat2q_cnt] = {
    "capacity assigned",
    "current usage",
    "currently pinned size (in use)",
    "number of elems in shard",
    "inserts into shard",
    "lookups for an element",
    "lookup successful",
    "lookup failure",
    "bytes of entries used only once so far",
  };
  void add(const Binned2QShardStats& other) {
    for (int j = 0; j < stat2q_cnt; j++) {
      val[j] += other.val[j];
    }
  }
  void sub(const Binned2QShardStats& other) {
    for (int j = 0; j < stat2q_cnt; j++) {
      val[j] -= other.val[j];
    }
  }
};

// A single shard of sharded cache.
class alignas(CACHE_LINE_SIZE) Binned2QCacheShard : public CacheShard {
 public:
  Binned2QCacheShard(CephContext *c, size_t capacity, bool strict_capacity_limit,
                double high_pri_pool_ratio);
  virtual ~Binned2QCacheShard();

  // Separate from constructor so caller can easily make an array of Binned2QCache
  // if current usage is more than new capacity, the function will attempt to
  // free the needed space
  virtual void SetCapacity(size_t capacity) override;

  // Set the flag to reject insertion if cache if full.
  virtual void SetStrictCapacityLimit(bool strict_capacity_limit) override;

  // Set percentage of capacity reserved for high-pri cache entries.
  void SetHighPriPoolRatio(double high_pri_pool_ratio);

  // Set the share of capacity that blocks used only once may hold
  // (rocksdb_cache_probation_ratio); probation beyond it is trimmed.
  void SetProbationRatio(double probation_ratio);

  // Like Cache methods, but with an extra "hash" parameter.
  virtual rocksdb::Status Insert(const rocksdb::Slice& key, uint32_t hash,
                        rocksdb::Cache::ObjectPtr value,
                        const rocksdb::Cache::CacheItemHelper* helper,
                        size_t charge,
                        rocksdb::Cache::Handle** handle,
                        rocksdb::Cache::Priority priority) override;
#if CEPH_ROCKSDB_SINCE(8, 1)
  virtual rocksdb::Cache::Handle* CreateStandalone(
      const rocksdb::Slice& key, uint32_t hash,
      rocksdb::Cache::ObjectPtr value,
      const rocksdb::Cache::CacheItemHelper* helper,
      size_t charge, bool allow_uncharged) override;
#endif
  virtual rocksdb::Cache::Handle* Lookup(const rocksdb::Slice& key, uint32_t hash) override;
  virtual bool Ref(rocksdb::Cache::Handle* handle) override;
  virtual bool Release(rocksdb::Cache::Handle* handle,
                       bool force_erase = false) override;
  virtual void Erase(const rocksdb::Slice& key, uint32_t hash) override;

  // Although in some platforms the update of size_t is atomic, to make sure
  // GetUsage() and GetPinnedUsage() work correctly under any platform, we'll
  // protect them with mutex_.

  virtual size_t GetUsage() const override;
  virtual size_t GetPinnedUsage() const override;

  virtual void ApplyToAllCacheEntries(
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value,
                             size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>& callback,
    bool thread_safe) override;

  virtual void EraseUnRefEntries() override;

  virtual std::string GetPrintableOptions() const override;

  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      rocksdb::Cache::Handle* handle) const override;

  void TEST_GetLRUList(BinnedLRUHandle** lru, BinnedLRUHandle** lru_low_pri);

  //  Retrieves number of elements in LRU, for unit test purpose only
  //  not threadsafe
  size_t TEST_GetLRUSize();

  //  Retrieves high pri pool ratio
  double GetHighPriPoolRatio() const;

  // Retrieves high pri pool usage
  size_t GetHighPriPoolUsage() const;

  // Rotate the bins
  void shift_bins();

  // Get the bin count
  uint32_t get_bin_count() const;

  // Set the bin count
  void set_bin_count(uint32_t count);

  // Get the byte counts for a range of age bins
  uint64_t sum_bins(uint32_t start, uint32_t end) const;

  Binned2QShardStats GetStats();
  void ClearStats();
  void print_bins(std::stringstream& out) const;

 private:
  CephContext *cct;
  void LRU_Remove(BinnedLRUHandle* e);
  void LRU_Insert(BinnedLRUHandle* e);
  // Link e right after pos in the list.
  void LRU_InsertAfter(BinnedLRUHandle* pos, BinnedLRUHandle* e);

  // Overflow the last entry in high-pri pool to low-pri pool until size of
  // high-pri pool is no larger than the size specify by high_pri_pool_pct.
  void MaintainPoolSize();

  // Just reduce the reference count by 1.
  // Return true if last reference
  bool Unref(BinnedLRUHandle* e);

  // Free some space following strict LRU policy until enough space
  // to hold (usage_ + charge) is freed or the lru list is empty
  // This function is not thread safe - it needs to be executed while
  // holding the mutex_
  // for_probation: the entry the room is made for will go on probation
  void EvictFromLRU(size_t charge, BinnedLRUHandle*& deleted,
                    bool for_probation = false);

  // Evict one unreferenced entry from the list onto the deleted chain.
  void EvictEntry(BinnedLRUHandle* old, BinnedLRUHandle*& deleted);

  // Trim probation to its share, oldest first.
  void MaintainProbationSize(BinnedLRUHandle*& deleted);

  int FreeDeleted(BinnedLRUHandle* deleted);

  // Initialized before use.
  size_t capacity_;

  // Memory size for entries in high-pri pool.
  size_t high_pri_pool_usage_;

  // Whether to reject insertion if cache reaches its full capacity.
  bool strict_capacity_limit_;

  // Ratio of capacity reserved for high priority cache entries.
  double high_pri_pool_ratio_;

  // High-pri pool size, equals to capacity * high_pri_pool_ratio.
  // Remember the value to avoid recomputing each time.
  double high_pri_pool_capacity_;

  // Dummy head of LRU list.
  // lru.prev is newest entry, lru.next is oldest entry.
  // LRU contains items which can be evicted, ie reference only by cache
  BinnedLRUHandle lru_;

  // Pointer to head of low-pri pool in LRU list.
  BinnedLRUHandle* lru_low_pri_;

  // Newest entry on probation. Entries used once so far sit at the tail of
  // the list, below every other low-pri entry, and their total is bounded by
  // probation_capacity_ (rocksdb_cache_probation_ratio of the capacity).
  BinnedLRUHandle* lru_probation_;
  size_t probation_usage_;
  double probation_ratio_;
  size_t probation_capacity_;

  // Info about the shard
  Binned2QShardStats stats;
  // ------------^^^^^^^^^^^^^-----------
  // Not frequently modified data members
  // ------------------------------------
  //
  // We separate data members that are updated frequently from the ones that
  // are not frequently updated so that they don't share the same cache line
  // which will lead into false cache sharing
  //
  // ------------------------------------
  // Frequently modified data members
  // ------------vvvvvvvvvvvvv-----------
  BinnedLRUHandleTable table_;

  // Memory size for entries residing in the cache
  size_t usage_;

  // Memory size for entries residing only in the LRU list
  size_t lru_usage_;

  // mutex_ protects the following state.
  // We don't count mutex_ as the cache's internal state so semantically we
  // don't mind mutex_ invoking the non-const actions.
  mutable std::mutex mutex_;

  // Circular buffer of byte counters for age binning
  boost::circular_buffer<std::shared_ptr<uint64_t>> age_bins;
};

class Binned2QCache : public ShardedCache {
 public:
  Binned2QCache(CephContext *c, const std::string& name, size_t capacity, int num_shard_bits,
      bool strict_capacity_limit, double high_pri_pool_ratio);
  virtual ~Binned2QCache();
  virtual const char* Name() const override { return "Binned2QCache"; }
  virtual CacheShard* GetShard(int shard) override;
  virtual const CacheShard* GetShard(int shard) const override;
  virtual rocksdb::Cache::ObjectPtr Value(Handle* handle) override;
  virtual size_t GetCharge(Handle* handle) const override;
  virtual uint32_t GetHash(Handle* handle) const override;
  virtual void DisownData() override;
  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      Handle* handle) const override;
#if CEPH_ROCKSDB_SINCE(9, 7)
  // here rather than in ShardedCache: reporting the key needs the handle
  // layout
  virtual void ApplyToHandle(
      rocksdb::Cache* cache, Handle* handle,
      const std::function<void(const rocksdb::Slice& key,
                               rocksdb::Cache::ObjectPtr value,
                               size_t charge,
                               const rocksdb::Cache::CacheItemHelper* helper)>&
          callback) override;
#endif
  //  Retrieves number of elements in LRU, for unit test purpose only
  size_t TEST_GetLRUSize();
  // Sets the high pri pool ratio
  void SetHighPriPoolRatio(double high_pri_pool_ratio);
  // Sets the share of each shard that blocks used only once may hold
  // (rocksdb_cache_probation_ratio); 0 admits every block at once
  void SetProbationRatio(double probation_ratio);
  //  Retrieves high pri pool ratio
  double GetHighPriPoolRatio() const;
  // Retrieves high pri pool usage
  size_t GetHighPriPoolUsage() const;

  // PriorityCache
  virtual int64_t request_cache_bytes(
      PriorityCache::Priority pri, uint64_t total_cache) const;
  virtual int64_t commit_cache_size(uint64_t total_cache);
  virtual int64_t get_committed_size() const {
    return GetCapacity();
  }
  virtual void shift_bins();
  uint64_t sum_bins(uint32_t start, uint32_t end) const;
  uint32_t get_bin_count() const;
  void set_bin_count(uint32_t count);

  virtual std::string get_cache_name() const {
    return "RocksDB Binned 2Q Cache";
  }

 private:
  void SetupPerfCounters();
  void UpdatePerfCounters();
  void printshard(int shard_no, std::stringstream& out);
 private:
  CephContext *cct;
  std::string name;
  Binned2QCacheShard* shards_;
  int num_shards_ = 0;
  PerfCounters* perfstats = nullptr;
  Binned2QShardStats prev_stats;
  class SocketHook;
  friend class SocketHook;
  AdminSocketHook* asok_hook = nullptr;
  double probation_ratio_applied = 0;  ///< what the shards have; 0 = off
  ceph::mono_time last_rotation;       ///< when shift_bins() last ran
  ceph::timespan rotation_gap{0};      ///< time between the last two; 0 = not known
  void rotated(ceph::mono_time now);

 public:
  /// Turn probation off when the age bins stopped rotating: with no later
  /// bin a block on probation could never be promoted. Called from
  /// commit_cache_size(), which the tuner keeps calling; public for tests.
  void check_rotation(ceph::mono_time now);
  /// shift_bins() at a given time, for tests
  void shift_bins_at(ceph::mono_time now);
};

}  // namespace rocksdb_cache

#endif // ROCKSDB_BINNED_LRU_CACHE
