// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS
#include "common/admin_socket.h"
#include "common/pretty_binary.h"
#include <fmt/format.h>
#endif

#include "BinnedLRUCache.h"

#include <stdio.h>
#include <stdlib.h>
#include <string>
#include "common/debug.h"
#include "common/perf_counters_collection.h"

#define dout_context cct
#define dout_subsys ceph_subsys_rocksdb
#undef dout_prefix
#define dout_prefix *_dout << "rocksdb: "

namespace rocksdb_cache {

BinnedLRUHandleTable::BinnedLRUHandleTable() : list_(nullptr), length_(0), elems_(0) {
  Resize();
}

BinnedLRUHandleTable::~BinnedLRUHandleTable() {
  ApplyToAllCacheEntries([](BinnedLRUHandle* h) {
    if (h->refs == 1) {
      h->Free();
    }
  });
  delete[] list_;
}

BinnedLRUHandle* BinnedLRUHandleTable::Lookup(const rocksdb::Slice& key, uint32_t hash) {
  return *FindPointer(key, hash);
}

BinnedLRUHandle* BinnedLRUHandleTable::Insert(BinnedLRUHandle* h) {
  BinnedLRUHandle** ptr = FindPointer(h->key(), h->hash);
  BinnedLRUHandle* old = *ptr;
  h->next_hash = (old == nullptr ? nullptr : old->next_hash);
  *ptr = h;
  if (old == nullptr) {
    ++elems_;
    if (elems_ > length_) {
      // Since each cache entry is fairly large, we aim for a small
      // average linked list length (<= 1).
      Resize();
    }
  }
  return old;
}

BinnedLRUHandle* BinnedLRUHandleTable::Remove(const rocksdb::Slice& key, uint32_t hash) {
  BinnedLRUHandle** ptr = FindPointer(key, hash);
  BinnedLRUHandle* result = *ptr;
  if (result != nullptr) {
    *ptr = result->next_hash;
    --elems_;
  }
  return result;
}

BinnedLRUHandle** BinnedLRUHandleTable::FindPointer(const rocksdb::Slice& key, uint32_t hash) {
  BinnedLRUHandle** ptr = &list_[hash & (length_ - 1)];
  while (*ptr != nullptr && ((*ptr)->hash != hash || key != (*ptr)->key())) {
    ptr = &(*ptr)->next_hash;
  }
  return ptr;
}

void BinnedLRUHandleTable::Resize() {
  uint32_t new_length = 16;
  while (new_length < elems_ * 1.5) {
    new_length *= 2;
  }
  BinnedLRUHandle** new_list = new BinnedLRUHandle*[new_length];
  memset(new_list, 0, sizeof(new_list[0]) * new_length);
  uint32_t count = 0;
  for (uint32_t i = 0; i < length_; i++) {
    BinnedLRUHandle* h = list_[i];
    while (h != nullptr) {
      BinnedLRUHandle* next = h->next_hash;
      uint32_t hash = h->hash;
      BinnedLRUHandle** ptr = &new_list[hash & (new_length - 1)];
      h->next_hash = *ptr;
      *ptr = h;
      h = next;
      count++;
    }
  }
  ceph_assert(elems_ == count);
  delete[] list_;
  list_ = new_list;
  length_ = new_length;
}

BinnedLRUCacheShard::BinnedLRUCacheShard(CephContext *c, size_t capacity, bool strict_capacity_limit,
                             double high_pri_pool_ratio)
    : cct(c),
      capacity_(0),
      high_pri_pool_usage_(0),
      strict_capacity_limit_(strict_capacity_limit),
      high_pri_pool_ratio_(high_pri_pool_ratio),
      high_pri_pool_capacity_(0),
      usage_(0),
      lru_usage_(0),
      age_bins(1) {
  shift_bins();
  // Make empty circular linked list
  lru_.next = &lru_;
  lru_.prev = &lru_;
  lru_low_pri_ = &lru_;
  lru_probation_ = &lru_;
  probation_usage_ = 0;
  probation_ratio_ = 0;  // off until the owner sets it: see SetProbationRatio()
  probation_capacity_ = 0;
  SetCapacity(capacity);
}

BinnedLRUCacheShard::~BinnedLRUCacheShard() {}

bool BinnedLRUCacheShard::Unref(BinnedLRUHandle* e) {
  ceph_assert(e->refs > 0);
  e->refs--;
  return e->refs == 0;
}

// Call deleter and free

void BinnedLRUCacheShard::EraseUnRefEntries() {
  BinnedLRUHandle* deleted = nullptr;
  {
    std::lock_guard<std::mutex> l(mutex_);
    while (lru_.next != &lru_) {
      EvictEntry(lru_.next, deleted);
    }
  }

  FreeDeleted(deleted);
}

void BinnedLRUCacheShard::ApplyToAllCacheEntries(
  const std::function<void(const rocksdb::Slice& key,
                           rocksdb::Cache::ObjectPtr value,
                           size_t charge,
                           const rocksdb::Cache::CacheItemHelper* helper)>& callback,
  bool thread_safe)
{
  if (thread_safe) {
    mutex_.lock();
  }
  table_.ApplyToAllCacheEntries(
    [callback](BinnedLRUHandle* h) {
      callback(h->key(), h->value, h->charge, h->helper);
    });
  if (thread_safe) {
    mutex_.unlock();
  }
}

void BinnedLRUCacheShard::TEST_GetLRUList(BinnedLRUHandle** lru, BinnedLRUHandle** lru_low_pri) {
  *lru = &lru_;
  *lru_low_pri = lru_low_pri_;
}

size_t BinnedLRUCacheShard::TEST_GetLRUSize() {
  BinnedLRUHandle* lru_handle = lru_.next;
  size_t lru_size = 0;
  while (lru_handle != &lru_) {
    lru_size++;
    lru_handle = lru_handle->next;
  }
  return lru_size;
}

double BinnedLRUCacheShard::GetHighPriPoolRatio() const {
  std::lock_guard<std::mutex> l(mutex_);
  return high_pri_pool_ratio_;
}

size_t BinnedLRUCacheShard::GetHighPriPoolUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  return high_pri_pool_usage_;
}

void BinnedLRUCacheShard::LRU_Remove(BinnedLRUHandle* e) {
  ceph_assert(e->next != nullptr);
  ceph_assert(e->prev != nullptr);
  if (lru_low_pri_ == e) {
    lru_low_pri_ = e->prev;
  }
  if (lru_probation_ == e) {
    lru_probation_ = e->prev;
  }
  e->next->prev = e->prev;
  e->prev->next = e->next;
  e->prev = e->next = nullptr;
  lru_usage_ -= e->charge;
  if (e->InHighPriPool()) {
    ceph_assert(high_pri_pool_usage_ >= e->charge);
    high_pri_pool_usage_ -= e->charge;
  } else if (e->InProbation()) {
    ceph_assert(probation_usage_ >= e->charge);
    probation_usage_ -= e->charge;
  } else {
    ceph_assert(*(e->age_bin) >= e->charge);
    *(e->age_bin) -= e->charge;
  }
}

void BinnedLRUCacheShard::LRU_InsertAfter(BinnedLRUHandle* pos,
                                          BinnedLRUHandle* e) {
  e->next = pos->next;
  e->prev = pos;
  e->prev->next = e;
  e->next->prev = e;
}

// RocksDB inserts index and filter blocks with high priority only when
// cache_index_and_filter_blocks_with_high_priority is set, which is not
// Ceph's default: tell them by the role of the entry.
static bool IsIndexOrFilter(const BinnedLRUHandle* e) {
  if (!e->helper) {
    return false;
  }
  switch (e->helper->role) {
  case rocksdb::CacheEntryRole::kFilterBlock:
  case rocksdb::CacheEntryRole::kFilterMetaBlock:
  case rocksdb::CacheEntryRole::kIndexBlock:
    return true;
  default:
    return false;
  }
}

void BinnedLRUCacheShard::LRU_Insert(BinnedLRUHandle* e) {
  ceph_assert(e->next == nullptr);
  ceph_assert(e->prev == nullptr);
  bool is_new = e->IsNew();  // first time in the list, hit or not meanwhile
  e->SetNew(false);

  if (high_pri_pool_ratio_ > 0 && e->IsHighPri()) {
    // Inset "e" to head of LRU list.
    e->age_bin = age_bins.front();
    LRU_InsertAfter(lru_.prev, e);
    e->SetInHighPriPool(true);
    e->SetInProbation(false);
    high_pri_pool_usage_ += e->charge;
    MaintainPoolSize();
  } else if (probation_ratio_ > 0 && !e->IsHighPri() &&
             !IsIndexOrFilter(e) && e->charge <= probation_capacity_ &&
             (is_new ||
              (e->InProbation() &&
               (e->age_bin == age_bins.front() || !e->HasLaterHit())))) {
    // Index and filter blocks, used by every read of their SST file, blocks
    // inserted with high priority and blocks larger than probation's share,
    // which could not stay there long enough to prove themselves, skip
    // probation; a block held while the share shrank below its size joins
    // the main pool too.
    // (Still) on probation, at the tail of the list: not used since it came
    // in, used again within its stamp's age bin (one op touching the same
    // block repeatedly), or used in a later bin for the first time. A block
    // that straddles two scan chunks sees exactly one later use, so only the
    // second one, in yet another bin, promotes. Probation bytes are not
    // binned, so the tuner sees them at the lowest priority.
    if (!e->InProbation()) {
      e->age_bin = age_bins.front();
      e->SetInProbation(true);
      e->SetLaterHit(false);
    } else if (e->age_bin != age_bins.front()) {
      // back in the list after a use in a later bin (every entry that
      // leaves the list was looked up, so the hit bit says nothing here)
      e->SetLaterHit(true);
      e->age_bin = age_bins.front();  // the next use must be later than this
    }
    LRU_InsertAfter(lru_probation_, e);
    e->SetInHighPriPool(false);
    if (lru_low_pri_ == lru_probation_) {
      lru_low_pri_ = e;  // nothing above probation: e is the newest low-pri entry
    }
    lru_probation_ = e;
    probation_usage_ += e->charge;
  } else {
    // Insert "e" to the head of low-pri pool. Note that when
    // high_pri_pool_ratio is 0, head of low-pri pool is also head of LRU list.
    e->age_bin = age_bins.front();
    LRU_InsertAfter(lru_low_pri_, e);
    e->SetInHighPriPool(false);
    e->SetInProbation(false);
    lru_low_pri_ = e;
    *(e->age_bin) += e->charge;
  }
  lru_usage_ += e->charge;
}

uint64_t BinnedLRUCacheShard::sum_bins(uint32_t start, uint32_t end) const {
  std::lock_guard<std::mutex> l(mutex_);
  auto size = age_bins.size();
  if (size < start) {
    return 0;
  }
  uint64_t bytes = 0;
  end = (size < end) ? size : end;
  for (auto i = start; i < end; i++) {
    bytes += *(age_bins[i]);
  }
  return bytes;
}

void BinnedLRUCacheShard::MaintainPoolSize() {
  while (high_pri_pool_usage_ > high_pri_pool_capacity_) {
    // Overflow last entry in high-pri pool to low-pri pool.
    lru_low_pri_ = lru_low_pri_->next;
    ceph_assert(lru_low_pri_ != &lru_);
    lru_low_pri_->SetInHighPriPool(false);
    high_pri_pool_usage_ -= lru_low_pri_->charge;
    *(lru_low_pri_->age_bin) += lru_low_pri_->charge;
  }
}

void BinnedLRUCacheShard::EvictEntry(BinnedLRUHandle* old,
                                     BinnedLRUHandle*& deleted) {
  ceph_assert(old->InCache());
  ceph_assert(old->refs == 1);  // LRU list contains elements which may be evicted
  stats[l_elems]--;
  LRU_Remove(old);
  table_.Remove(old->key(), old->hash);
  old->SetInCache(false);
  Unref(old);
  usage_ -= old->charge;
  ceph_assert(!old->next);
  old->next = deleted;
  deleted = old;
}

void BinnedLRUCacheShard::EvictFromLRU(size_t charge,
                                 BinnedLRUHandle*& deleted,
                                 bool for_probation) {

  while (usage_ + charge > capacity_ && lru_.next != &lru_) {
    BinnedLRUHandle* victim = lru_.next;
    if (for_probation && victim->InProbation() &&
        probation_usage_ < probation_capacity_ / 2 &&
        probation_usage_ + charge <= probation_capacity_) {
      // keep room for new blocks to prove themselves: while probation is
      // below half its share, take the main pool's oldest entry instead,
      // unless the new block would overflow the share anyway, in which
      // case the oldest probation block goes and nothing is evicted twice.
      // Room for a block that skips probation (high priority, oversized)
      // and a capacity cut take the oldest blocks, probation's first.
      BinnedLRUHandle* oldest_main = lru_probation_->next;
      if (oldest_main != &lru_ && !oldest_main->InHighPriPool()) {
        victim = oldest_main;
      }
    }
    EvictEntry(victim, deleted);
  }
}

// Probation beyond its share goes, oldest first, even while the shard as a
// whole fits: one pass over many blocks must not grow the cache.
void BinnedLRUCacheShard::MaintainProbationSize(BinnedLRUHandle*& deleted) {
  while (probation_usage_ > probation_capacity_ && lru_.next != &lru_ &&
         lru_.next->InProbation()) {
    EvictEntry(lru_.next, deleted);
  }
}

int BinnedLRUCacheShard::FreeDeleted(BinnedLRUHandle* deleted) {
  int del = 0;
  while (deleted) {
    auto* entry = deleted;
    deleted = deleted->next;
    entry->Free();
    del++;
  }
  return del;
}

void BinnedLRUCacheShard::SetProbationRatio(double probation_ratio) {
  std::lock_guard<std::mutex> l(mutex_);
  probation_ratio_ = probation_ratio;
  probation_capacity_ = capacity_ * probation_ratio_;
  // a smaller share throws nothing away: the newest blocks on probation,
  // which sit just below the main pool, join it as its oldest until
  // probation fits
  while (probation_usage_ > probation_capacity_ && lru_probation_ != &lru_) {
    BinnedLRUHandle* e = lru_probation_;
    ceph_assert(e->InProbation());
    lru_probation_ = e->prev;
    e->SetInProbation(false);
    probation_usage_ -= e->charge;
    e->age_bin = age_bins.back();  // binned from now, as the oldest: not reused yet
    *(e->age_bin) += e->charge;
  }
}

void BinnedLRUCacheShard::SetCapacity(size_t capacity) {
  BinnedLRUHandle* deleted = nullptr;
  {
    std::lock_guard<std::mutex> l(mutex_);
    capacity_ = capacity;
    high_pri_pool_capacity_ = capacity_ * high_pri_pool_ratio_;
    probation_capacity_ = capacity_ * probation_ratio_;
    EvictFromLRU(0, deleted);
    MaintainProbationSize(deleted);
  }
  // we free the entries here outside of mutex for
  // performance reasons
  FreeDeleted(deleted);
}

ShardStats BinnedLRUCacheShard::GetStats() {
  std::lock_guard<std::mutex> l(mutex_);
  stats[l_capacity] = capacity_;
  stats[l_usage] = usage_;
  stats[l_pinned] = usage_ - lru_usage_;
  stats[l_probation] = probation_usage_;
  stats[l_misses] = stats[l_lookups] - stats[l_hits];
  return stats;
}

void BinnedLRUCacheShard::ClearStats() {
  std::lock_guard<std::mutex> l(mutex_);
  for (int i = l_inserts; i <= l_misses; i++) {
    stats[i] = 0;
  }
}

void BinnedLRUCacheShard::print_bins(std::stringstream& out) const
{
  for (const auto& i : age_bins) {
    out << *i << " ";
  }
  out << std::endl;
}

void BinnedLRUCacheShard::SetStrictCapacityLimit(bool strict_capacity_limit) {
  std::lock_guard<std::mutex> l(mutex_);
  strict_capacity_limit_ = strict_capacity_limit;
}

rocksdb::Cache::Handle* BinnedLRUCacheShard::Lookup(const rocksdb::Slice& key, uint32_t hash) {
  std::lock_guard<std::mutex> l(mutex_);
  stats[l_lookups]++;
  BinnedLRUHandle* e = table_.Lookup(key, hash);
  if (e != nullptr) {
    ceph_assert(e->InCache());
    if (e->refs == 1) {
      LRU_Remove(e);
    }
    e->refs++;
    e->SetHit();
    stats[l_hits]++;
  }
  return e;
}

bool BinnedLRUCacheShard::Ref(rocksdb::Cache::Handle* h) {
  BinnedLRUHandle* handle = static_cast<BinnedLRUHandle*>(h);
  std::lock_guard<std::mutex> l(mutex_);
  if (handle->InCache() && handle->refs == 1) {
    LRU_Remove(handle);
  }
  handle->refs++;
  return true;
}

void BinnedLRUCacheShard::SetHighPriPoolRatio(double high_pri_pool_ratio) {
  std::lock_guard<std::mutex> l(mutex_);
  high_pri_pool_ratio_ = high_pri_pool_ratio;
  high_pri_pool_capacity_ = capacity_ * high_pri_pool_ratio_;
  MaintainPoolSize();
}

bool BinnedLRUCacheShard::Release(rocksdb::Cache::Handle* handle, bool force_erase) {
  if (handle == nullptr) {
    return false;
  }
  BinnedLRUHandle* e = static_cast<BinnedLRUHandle*>(handle);
  bool last_reference = false;
  BinnedLRUHandle* deleted = nullptr;
  {
    std::lock_guard<std::mutex> l(mutex_);
    last_reference = Unref(e);
    if (last_reference) {
      usage_ -= e->charge;
      stats[l_elems]--;
    }
    if (e->refs == 1 && e->InCache()) {
      // The item is still in cache, and nobody else holds a reference to it
      if (usage_ > capacity_ || force_erase) {
        // the cache is full
        // The LRU list must be empty since the cache is full
        ceph_assert(!(usage_ > capacity_) || lru_.next == &lru_);
        // take this opportunity and remove the item
        table_.Remove(e->key(), e->hash);
        e->SetInCache(false);
        Unref(e);
        usage_ -= e->charge;
        last_reference = true;
        stats[l_elems]--;
      } else {
        // put the item on the list to be potentially freed
        LRU_Insert(e);
        // blocks read through a handle enter the list here: keep probation
        // within its share
        MaintainProbationSize(deleted);
      }
    }
  }

  // free outside of mutex
  FreeDeleted(deleted);
  if (last_reference) {
    e->Free();
  }
  return last_reference;
}

rocksdb::Status BinnedLRUCacheShard::Insert(const rocksdb::Slice& key, uint32_t hash,
                             rocksdb::Cache::ObjectPtr value,
                             const rocksdb::Cache::CacheItemHelper* helper,
                             size_t charge,
                             rocksdb::Cache::Handle** handle, rocksdb::Cache::Priority priority) {
  auto e = new BinnedLRUHandle();
  rocksdb::Status s;
  BinnedLRUHandle* deleted = nullptr;

  e->value = value;
  e->helper = helper;
  e->charge = charge;
  e->key_length = key.size();
  e->key_data = new char[e->key_length];
  e->flags = 0;
  e->hash = hash;
  e->refs = (handle == nullptr
                 ? 1
                 : 2);  // One from BinnedLRUCache, one for the returned handle
  e->next = e->prev = nullptr;
  e->SetInCache(true);
  e->SetPriority(priority);
  e->SetNew(true);
  std::copy_n(key.data(), e->key_length, e->key_data);

  {
    std::lock_guard<std::mutex> l(mutex_);
    stats[l_elems]++;
    stats[l_inserts]++;
    // Free the space following strict LRU policy until enough space
    // is freed or the lru list is empty
    EvictFromLRU(charge, deleted,
                 probation_ratio_ > 0 && !e->IsHighPri() &&
                 !IsIndexOrFilter(e) && charge <= probation_capacity_);

    if (usage_ - lru_usage_ + charge > capacity_ &&
        (strict_capacity_limit_ || handle == nullptr)) {
      if (handle == nullptr) {
        // Don't insert the entry but still return ok, as if the entry inserted
        // into cache and get evicted immediately.
        ceph_assert(!e->next);
        e->next = deleted;
        deleted = e;
      } else {
        delete e;
        *handle = nullptr;
        s = rocksdb::Status::Incomplete("Insert failed due to LRU cache being full.");
      }
    } else {
      // insert into the cache
      // note that the cache might get larger than its capacity if not enough
      // space was freed
      BinnedLRUHandle* old = table_.Insert(e);
      usage_ += e->charge;
      if (old != nullptr) {
        old->SetInCache(false);
        if (Unref(old)) {
          usage_ -= old->charge;
          // old is on LRU because it's in cache and its reference count
          // was just 1 (Unref returned 0)
          LRU_Remove(old);
          ceph_assert(!old->next);
          old->next = deleted;
          deleted = old;
        }
      }
      if (handle == nullptr) {
        LRU_Insert(e);
        MaintainProbationSize(deleted);
      } else {
        *handle = e;
      }
      s = rocksdb::Status::OK();
    }
  }

  // we free the entries here outside of mutex for
  // performance reasons
  FreeDeleted(deleted);

  return s;
}

#if CEPH_ROCKSDB_SINCE(8, 1)
rocksdb::Cache::Handle* BinnedLRUCacheShard::CreateStandalone(
    const rocksdb::Slice& key, uint32_t hash, rocksdb::Cache::ObjectPtr value,
    const rocksdb::Cache::CacheItemHelper* helper, size_t charge,
    bool allow_uncharged) {
  // Allocate up front, as Insert() does, so that a throwing allocation cannot
  // leave the accounting below committed with no handle to release it. Never
  // enters the hash table, so Lookup() cannot find it; the returned handle
  // holds the only reference and Release() frees it.
  auto e = new BinnedLRUHandle();
  e->value = value;
  e->helper = helper;
  e->charge = charge;
  e->key_length = key.size();
  e->key_data = new char[e->key_length];
  e->flags = 0;
  e->hash = hash;
  e->refs = 1;
  e->next = e->prev = nullptr;
  e->SetInCache(false);
  std::copy_n(key.data(), e->key_length, e->key_data);

  BinnedLRUHandle* deleted = nullptr;
  bool ok = true;
  {
    std::lock_guard l(mutex_);
    EvictFromLRU(charge, deleted);
    if (usage_ - lru_usage_ + charge > capacity_ && strict_capacity_limit_) {
      if (allow_uncharged) {
        e->charge = 0;  // hand one back anyway, with GetCharge() == 0
      } else {
        ok = false;
      }
    }
    if (ok) {
      usage_ += e->charge;
      // Release() drops l_elems for any last reference, so count it here too
      stats[l_elems]++;
      // set so age_bin is never null; the charge is not binned, as the entry
      // stays off the LRU list
      e->age_bin = age_bins.front();
    }
  }

  FreeDeleted(deleted);  // outside the mutex, as Insert() does
  if (!ok) {
    delete[] e->key_data;
    delete e;
    return nullptr;
  }
  return e;
}
#endif

void BinnedLRUCacheShard::Erase(const rocksdb::Slice& key, uint32_t hash) {
  BinnedLRUHandle* e;
  bool last_reference = false;
  {
    std::lock_guard<std::mutex> l(mutex_);
    stats[l_elems]--;
    e = table_.Remove(key, hash);
    if (e != nullptr) {
      last_reference = Unref(e);
      if (last_reference) {
        usage_ -= e->charge;
      }
      if (last_reference && e->InCache()) {
        LRU_Remove(e);
      }
      e->SetInCache(false);
    }
  }

  // mutex not held here
  // last_reference will only be true if e != nullptr
  if (last_reference) {
    e->Free();
  }
}

size_t BinnedLRUCacheShard::GetUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  return usage_;
}

size_t BinnedLRUCacheShard::GetPinnedUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  ceph_assert(usage_ >= lru_usage_);
  return usage_ - lru_usage_;
}

void BinnedLRUCacheShard::shift_bins() {
  std::lock_guard<std::mutex> l(mutex_);
  age_bins.push_front(std::make_shared<uint64_t>(0));
}

uint32_t BinnedLRUCacheShard::get_bin_count() const {
  std::lock_guard<std::mutex> l(mutex_);
  return age_bins.capacity();
}

void BinnedLRUCacheShard::set_bin_count(uint32_t count) {
  std::lock_guard<std::mutex> l(mutex_);
  age_bins.set_capacity(count);
}

std::string BinnedLRUCacheShard::GetPrintableOptions() const {
  const int kBufferSize = 200;
  char buffer[kBufferSize];
  {
    std::lock_guard<std::mutex> l(mutex_);
    snprintf(buffer, kBufferSize, "    high_pri_pool_ratio: %.3lf\n",
             high_pri_pool_ratio_);
  }
  return std::string(buffer);
}

const rocksdb::Cache::CacheItemHelper*
BinnedLRUCacheShard::GetCacheItemHelper(rocksdb::Cache::Handle* h) const
{
  auto* handle = static_cast<BinnedLRUHandle*>(h);
  return handle->helper;
}

#undef dout_context
#define dout_context cache.cct

class BinnedLRUCache::SocketHook : public AdminSocketHook {
  BinnedLRUCache& cache;

public:
  SocketHook( BinnedLRUCache& _cache)
  : cache(_cache)
  {
    AdminSocket *admin_socket = cache.cct->get_admin_socket();
    if (admin_socket) {
      int r = admin_socket->register_command(
        std::string("rocksdb show cache ") + cache.name + std::string(" name=shard_no,type=CephInt,req=false"),
        this, "show details of cache " + cache.name);
      if (r != 0) {
        dout(1) << __func__ << " cannot register SocketHook" << dendl;
        return;
      }
      r = admin_socket->register_command(
        std::string("rocksdb reset cache ") + cache.name,
        this, "clear stats of cache " + cache.name);
      ceph_assert(r == 0);
    }
  };
  ~SocketHook() {
    AdminSocket *admin_socket = cache.cct->get_admin_socket();
    if (admin_socket) {
      admin_socket->unregister_commands(this);
    }
  };
  int call(std::string_view command,
           const cmdmap_t& cmdmap,
           const bufferlist& inbl,
           Formatter *f,
           std::ostream& ss,
           bufferlist& out)
  {
    int r = 0;
    if (command == std::string("rocksdb show cache ") + cache.name) {
      int64_t shard_no;
      std::stringstream outstr;
      if (!ceph::common::cmd_getval(cmdmap, "shard_no", shard_no)) {
        outstr << fmt::format("{:>5}", "shard");
        for (int j = 0; j < stat_cnt; j++) {
          outstr << fmt::format("{:>10}", ShardStats::stat_name[j]);
        }
        outstr << std::endl;
        for (int i = 0; i < cache.num_shards_; i++) {
          outstr << fmt::format("{:>5}", i);
          ShardStats s = cache.shards_[i].GetStats();
          for (int j = 0; j < stat_cnt; j++) {
            outstr << fmt::format("{:>10}", s[j]);
          }
          outstr << std::endl;
        }
      } else {
        cache.printshard(shard_no, outstr);
      }
      out.append(outstr.str());
    } else if(command == std::string("rocksdb reset cache ") + cache.name) {
      for (int i = 0; i < cache.num_shards_; i++) {
        cache.shards_[i].ClearStats();
      }
    } else {
     ss << "Invalid command" << std::endl;
      r = -ENOSYS;
    }
    return r;
  };
};

#undef dout_context
#define dout_context cct

BinnedLRUCache::BinnedLRUCache(
  CephContext *c,
  const std::string& name,
  size_t capacity,
  int num_shard_bits,
  bool strict_capacity_limit,
  double high_pri_pool_ratio)
  : ShardedCache(capacity, num_shard_bits, strict_capacity_limit)
  , cct(c)
  , name(name)
{
  num_shards_ = 1 << num_shard_bits;
  // TODO: Switch over to use mempool
  int rc = posix_memalign((void**) &shards_, 
                          CACHE_LINE_SIZE, 
                          sizeof(BinnedLRUCacheShard) * num_shards_);
  if (rc != 0) {
    throw std::bad_alloc();
  } 
  size_t per_shard = (capacity + (num_shards_ - 1)) / num_shards_;
  for (int i = 0; i < num_shards_; i++) {
    new (&shards_[i])
        BinnedLRUCacheShard(c, per_shard, strict_capacity_limit, high_pri_pool_ratio);
  }
  SetupPerfCounters();
  asok_hook = new SocketHook(*this);
}

void BinnedLRUCache::SetupPerfCounters()
{
  int l_first = 0;
  int l_last = l_first + 1 + stat_cnt;
  PerfCountersBuilder b(cct, std::string("rocksdb-cache-") + name, l_first, l_last);
  for (uint32_t j = l_capacity; j < stat_cnt; j++) {
    b.add_u64(1 + j, ShardStats::stat_name[j], ShardStats::stat_descr[j],
      nullptr, PerfCountersBuilder::PRIO_USEFUL);
  }
  perfstats = b.create_perf_counters();
  cct->get_perfcounters_collection()->add(perfstats);
}

BinnedLRUCache::~BinnedLRUCache() {
  for (int i = 0; i < num_shards_; i++) {
    shards_[i].~BinnedLRUCacheShard();
  }
  aligned_free(shards_);
  cct->get_perfcounters_collection()->remove(perfstats);
  delete perfstats;
  perfstats = nullptr;
  delete asok_hook;
  asok_hook = nullptr;
}

CacheShard* BinnedLRUCache::GetShard(int shard) {
  return reinterpret_cast<CacheShard*>(&shards_[shard]);
}

const CacheShard* BinnedLRUCache::GetShard(int shard) const {
  return reinterpret_cast<CacheShard*>(&shards_[shard]);
}

rocksdb::Cache::ObjectPtr BinnedLRUCache::Value(Handle* handle) {
  return static_cast<const BinnedLRUHandle*>(handle)->value;
}

size_t BinnedLRUCache::GetCharge(Handle* handle) const {
  return static_cast<const BinnedLRUHandle*>(handle)->charge;
}

uint32_t BinnedLRUCache::GetHash(Handle* handle) const {
  return static_cast<const BinnedLRUHandle*>(handle)->hash;
}

void BinnedLRUCache::DisownData() {
// Do not drop data if compile with ASAN to suppress leak warning.
#ifndef __SANITIZE_ADDRESS__
  shards_ = nullptr;
#endif  // !__SANITIZE_ADDRESS__
}

const rocksdb::Cache::CacheItemHelper*
BinnedLRUCache::GetCacheItemHelper(Handle* handle) const
{
  return static_cast<const BinnedLRUHandle*>(handle)->helper;
}

#if CEPH_ROCKSDB_SINCE(9, 7)
void BinnedLRUCache::ApplyToHandle(
    rocksdb::Cache* /*cache*/, Handle* handle,
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value, size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>&
        callback)
{
  // the handle need only be layout compatible, so "cache" is unused
  auto h = static_cast<BinnedLRUHandle*>(handle);
  callback(h->key(), h->value, h->charge, h->helper);
}
#endif

size_t BinnedLRUCache::TEST_GetLRUSize() {
  size_t lru_size_of_all_shards = 0;
  for (int i = 0; i < num_shards_; i++) {
    lru_size_of_all_shards += shards_[i].TEST_GetLRUSize();
  }
  return lru_size_of_all_shards;
}

void BinnedLRUCache::SetHighPriPoolRatio(double high_pri_pool_ratio) {
  for (int i = 0; i < num_shards_; i++) {
    shards_[i].SetHighPriPoolRatio(high_pri_pool_ratio);
  }
}

void BinnedLRUCache::SetProbationRatio(double probation_ratio) {
  for (int i = 0; i < num_shards_; i++) {
    shards_[i].SetProbationRatio(probation_ratio);
  }
}

double BinnedLRUCache::GetHighPriPoolRatio() const {
  double result = 0.0;
  if (num_shards_ > 0) {
    result = shards_[0].GetHighPriPoolRatio();
  }
  return result;
}

size_t BinnedLRUCache::GetHighPriPoolUsage() const {
  // We will not lock the cache when getting the usage from shards.
  size_t usage = 0;
  for (int s = 0; s < num_shards_; s++) {
    usage += shards_[s].GetHighPriPoolUsage();
  }
  return usage;
}

// PriCache

int64_t BinnedLRUCache::request_cache_bytes(PriorityCache::Priority pri, uint64_t total_cache) const
{
  int64_t assigned = get_cache_bytes(pri);
  int64_t request = 0;

  switch(pri) {
  // PRI0 is for rocksdb's high priority items (indexes/filters)
  case PriorityCache::Priority::PRI0:
    {
      // Because we want the high pri cache to grow independently of the low
      // pri cache, request a chunky allocation independent of the other
      // priorities.
      request = PriorityCache::get_chunk(GetHighPriPoolUsage(), total_cache);
      break;
    }
  case PriorityCache::Priority::LAST:
    {
      auto max = get_bin_count();
      request = GetUsage();
      request -= GetHighPriPoolUsage();
      request -= sum_bins(0, max);
      break;
    }
  default:
    {
      ceph_assert(pri > 0 && pri < PriorityCache::Priority::LAST);
      auto prev_pri = static_cast<PriorityCache::Priority>(pri - 1);
      uint64_t start = get_bins(prev_pri);
      uint64_t end = get_bins(pri);
      request = sum_bins(start, end);
      break;
    }
  }
  request = (request > assigned) ? request - assigned : 0;
  ldout(cct, 10) << __func__ << " Priority: " << static_cast<uint32_t>(pri)
                 << " Request: " << request << dendl;
  return request;
}

int64_t BinnedLRUCache::commit_cache_size(uint64_t total_bytes)
{
  size_t old_bytes = GetCapacity();
  int64_t new_bytes = PriorityCache::get_chunk(
      get_cache_bytes(), total_bytes);
  ldout(cct, 10) << __func__ << " old: " << old_bytes
                 << " new: " << new_bytes << dendl;
  SetCapacity((size_t) new_bytes);

  double ratio = 0;
  if (new_bytes > 0) {
    int64_t pri0_bytes = get_cache_bytes(PriorityCache::Priority::PRI0);
    ratio = (double) pri0_bytes / new_bytes;
  }
  ldout(cct, 5) << __func__ << " High Pri Pool Ratio set to " << ratio << dendl;
  SetHighPriPoolRatio(ratio);

  // not related to cache size, but called periodically
  UpdatePerfCounters();
  return new_bytes;
}

void BinnedLRUCache::UpdatePerfCounters() {
  ShardStats stats;
  for (int i = 0; i < num_shards_; i++) {
    ShardStats s = shards_[i].GetStats();
    stats.add(s);
  }
  //set these
  for (int j = l_capacity ; j <= l_elems; j++) {
    perfstats->set(1 + j, stats[j]);
  }
  perfstats->set(1 + l_probation, stats[l_probation]);
  //increment these, so one can reset perf counters
  ShardStats tmp = stats;
  tmp.sub(prev_stats);
  for (int j = l_inserts; j <= l_misses; j++) {
    perfstats->inc(1 + j, tmp[j]);
  }
  prev_stats = stats;
}

void BinnedLRUCache::printshard(int shard_no, std::stringstream& out) {
  if (shard_no < num_shards_) {
    shards_[shard_no].print_bins(out);
  }
}

void BinnedLRUCache::shift_bins() {
  for (int s = 0; s < num_shards_; s++) {
    shards_[s].shift_bins();
  }
}

uint64_t BinnedLRUCache::sum_bins(uint32_t start, uint32_t end) const {
  uint64_t bytes = 0;
  for (int s = 0; s < num_shards_; s++) {
    bytes += shards_[s].sum_bins(start, end);
  }
  return bytes;
}

uint32_t BinnedLRUCache::get_bin_count() const {
  uint32_t result = 0;
  if (num_shards_ > 0) {
    result = shards_[0].get_bin_count();
  }
  return result;
}

void BinnedLRUCache::set_bin_count(uint32_t count) {
  for (int s = 0; s < num_shards_; s++) {
    shards_[s].set_bin_count(count);
  }
}

std::shared_ptr<rocksdb::Cache> NewBinnedLRUCache(
    CephContext *c,
    const std::string& name,
    size_t capacity,
    int num_shard_bits,
    bool strict_capacity_limit,
    double high_pri_pool_ratio) {
  if (num_shard_bits >= 20) {
    return nullptr;  // the cache cannot be sharded into too many fine pieces
  }
  if (high_pri_pool_ratio < 0.0 || high_pri_pool_ratio > 1.0) {
    // invalid high_pri_pool_ratio
    return nullptr;
  }
  if (num_shard_bits < 0) {
    num_shard_bits = GetDefaultCacheShardBits(capacity);
  }
  return std::make_shared<BinnedLRUCache>(
      c, name, capacity, num_shard_bits, strict_capacity_limit, high_pri_pool_ratio);
}

}  // namespace rocksdb_cache
