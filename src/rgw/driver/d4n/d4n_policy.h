/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#pragma once

#include <boost/asio/awaitable.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/post.hpp>

#include <boost/heap/fibonacci_heap.hpp>
#include <boost/system/detail/errc.hpp>

#include <expected>
#include <memory>
#include <future>
#include <map>

#include "d4n_directory.h"
#include "rgw_sal_d4n.h"
#include "rgw_cache_driver.h"
#include "d4n_directory_redis.h"
#include "d4n_directory_fdb.h"

namespace rgw::sal {
  class CoroutinePool;
  class D4NFilterDriver;
}

namespace rgw::d4n {
class Directory;
class BucketDirectory;
class ObjectDirectory;
class BlockDirectory;
class CacheBlock;

class BucketDirectory;
class ObjectDirectory;
class BlockDirectory;
class CacheBlock;

class BucketDirectory;
class ObjectDirectory;
class BlockDirectory;
class CacheBlock;

namespace asio = boost::asio;
namespace sys = boost::system;

static std::string empty = std::string();

constexpr double EVICTION_WATERMARK = 0.75;  // 75% - start background eviction
constexpr double TARGET_WATERMARK = 0.65;    // 65% - target after eviction
constexpr auto EVICTION_CHECK_INTERVAL = std::chrono::seconds(5);  // Check every 5 seconds whether data needs to be evicted from cache
constexpr uint64_t EVICTION_BATCH_SIZE = 100 * 1024 * 1024;  // 100MB eviction batches
constexpr int MAX_CLEANING_RETRY = 3; //maximum number of cleaning retries for a dirty entry

enum RefCount {
  NOOP = 0,
  INCR = 1,
  DECR = 2,
};

enum class State { // state machine for dirty objects in the cache
  INIT,
  IN_PROGRESS, // object is being written to the backend
  INVALID // object is to be deleted during cleanup 
};

class CachePolicy {
  protected:
    struct Entry : public boost::intrusive::list_base_hook<> {
      std::string key;
      uint64_t offset;
      uint64_t len;
      std::string version;
      bool dirty;
      uint64_t refcount{0};
      rgw_owner user;
      std::string bucketName;

      Entry(const std::string& key, uint64_t offset, uint64_t len, const std::string& version, bool dirty, uint64_t refcount, rgw_owner user, std::string bucketName) : key(key), offset(offset), 
                    len(len), version(version), dirty(dirty), refcount(refcount), user(user), bucketName(bucketName)
      {}
    };

    struct ObjEntry {
      std::string key;
      std::string version;
      bool delete_marker;
      uint64_t size;
      ceph::real_time creationTime;
      rgw_owner user;
      std::string etag;
      std::string bucket_name;
      std::string bucket_id;
      rgw_obj_key obj_key;
      std::string bucket_tenant; // set only by restore: runtime write-back takes the owner's tenant
      ObjEntry() = default;
      ObjEntry(const std::string& key, const std::string& version, bool delete_marker, uint64_t size,
		ceph::real_time creationTime, const rgw_owner& user, const std::string& etag,
		const std::string& bucket_name, const std::string& bucket_id, const rgw_obj_key& obj_key) : key(key), version(version), delete_marker(delete_marker), size(size),
									      creationTime(creationTime), user(user), etag(etag),
									      bucket_name(bucket_name), bucket_id(bucket_id), obj_key(obj_key) {}
    };

    rgw::cache::CacheDriver* cacheDriver;

  public:
    CachePolicy(rgw::cache::CacheDriver* cacheDriver) : cacheDriver(cacheDriver) {}
    virtual ~CachePolicy() = default; 

    virtual int init(CephContext* cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::D4NFilterDriver* _driver) {
      return 0; 
    }

    virtual int exist_key(const std::string& key) = 0;
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) = 0;
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) = 0;
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, const rgw_owner user, const std::string& bucketName, uint8_t op, optional_yield y, rgw::d4n::CacheBlock* block, std::string& restore_val=empty) = 0;
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size,
			    ceph::real_time creationTime, const rgw_owner& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) = 0;
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) = 0;
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) = 0;
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) = 0;
    virtual void cleaning(const DoutPrefixProvider* dpp, optional_yield y) = 0;
};

class LFUDAPolicy : public CachePolicy {
  private:
    template<typename T>
    struct EntryComparator {
      bool operator()(T* const e1, T* const e2) const {
        // order the min heap using localWeight, refcount and dirty flag so that dirty blocks and blocks with positive refcount are at the bottom
        if ((e1->dirty && e2->dirty) || (!e1->dirty && !e2->dirty) || (e1->refcount > 0 && e2->refcount > 0)) {
	        return e1->localWeight > e2->localWeight;
        } else if (e1->dirty && !e2->dirty){
          return true;
        } else if (!e1->dirty && e2->dirty) {
          return false;
        } else if (e1->refcount > 0 && e2->refcount == 0) {
          return true;
        } else if (e1->refcount == 0 && e2->refcount > 0) {
          return false;
        } else {
          return e1->localWeight > e2->localWeight;
        }
      }
    }; 

    template<typename T>
    struct ObjectComparator {
      bool operator()(T* const e1, T* const e2) const {
        // order the min heap using next_retry_time (which is initialized to creationTime)
        // This automatically handles retry deferral without explicit wait logic
        return e1->next_retry_time > e2->next_retry_time;
      }
    };

    struct LFUDAEntry : public Entry {
      int localWeight;
      using handle_type = boost::heap::fibonacci_heap<LFUDAEntry*, boost::heap::compare<EntryComparator<LFUDAEntry>>>::handle_type;
      handle_type handle;

      LFUDAEntry(const std::string& key, uint64_t offset, uint64_t len, const std::string& version, bool dirty, uint64_t refcount, rgw_owner user, int localWeight, std::string bucketName) :
																																Entry(key, offset, len, version, dirty, refcount, user, bucketName), 
																																localWeight(localWeight) {}
      
      void set_handle(handle_type handle_) { handle = handle_; }
    };

    struct LFUDAObjEntry;
    using ObjectVersions = std::multimap<ceph::real_time, LFUDAObjEntry*>;

    struct LFUDAObjEntry : public ObjEntry {
      using handle_type = boost::heap::fibonacci_heap<LFUDAObjEntry*, boost::heap::compare<ObjectComparator<LFUDAObjEntry>>>::handle_type;
      handle_type handle;
      ObjectVersions::iterator version_position;
      int retry_count = 0;  // Initialize to 0 to track retry attempts
      ceph::real_time next_retry_time;  // Earliest time to retry after transient error (preserves creationTime for version ordering)

      LFUDAObjEntry(const std::string& key, const std::string& version, bool deleteMarker, uint64_t size,
                     ceph::real_time creationTime, const rgw_owner& user, const std::string& etag,
                     const std::string& bucket_name, const std::string& bucket_id, const rgw_obj_key& obj_key) : ObjEntry(key, version, deleteMarker, size,
									    creationTime, user, etag, bucket_name, bucket_id, obj_key),
                                                                                                                             next_retry_time(creationTime) {}

      void set_handle(handle_type handle_) { handle = handle_; }
    };

    using Heap = boost::heap::fibonacci_heap<LFUDAEntry*, boost::heap::compare<EntryComparator<LFUDAEntry>>>;
    using Object_Heap = boost::heap::fibonacci_heap<LFUDAObjEntry*, boost::heap::compare<ObjectComparator<LFUDAObjEntry>>>;
    Heap entries_heap;
    Object_Heap object_heap; //This heap contains dirty objects ordered by their creation time, used for cleaning method
    std::unordered_map<std::string, LFUDAEntry*> entries_map;
    std::unordered_map<std::string, std::pair<LFUDAObjEntry*, State> > o_entries_map; //Contains only dirty objects, used for look-up
    // Bucket-qualified object -> all pending versions, including the one queued or in progress.
    std::unordered_map<std::string, ObjectVersions> per_obj_versions;
    std::mutex lfuda_lock;
    std::mutex lfuda_cleaning_lock;
    std::optional<ceph::async::async_cond<>> cond;
    std::condition_variable state_cond;
    std::condition_variable lw_cond;
    inline static std::atomic<bool> quit{false};
    inline static std::atomic<bool> lw_quit{false};

    int age = 1, weightSum = 0, postedSum = 0;

    Directory& dir;
    BlockDirectory& blockDir;
    ObjectDirectory& objDir;
    BucketDirectory& bucketDir;
    Lease* lease;

    optional_yield y = null_yield;

    rgw::sal::D4NFilterDriver* driver;
	
    std::optional<asio::steady_timer> rthread_timer;
    std::thread tc;
    std::thread lwthread;
    //data structure for accumulating updated blocks
    std::unordered_map<std::string, uint64_t> updated_blocks;
    static constexpr size_t LOCALWEIGHT_BATCH_SIZE = 10000;
    std::atomic<uint64_t> cache_capacity;
    std::atomic<uint64_t> eviction_watermark_bytes;
    std::atomic<uint64_t> target_bytes;
    std::promise<void> eviction_done_promise;
    std::future<void> eviction_done_future = eviction_done_promise.get_future();
    std::optional<boost::asio::steady_timer> eviction_timer;

    std::unique_ptr<boost::asio::thread_pool> cleaning_thread_pool;
    std::unique_ptr<rgw::sal::CoroutinePool> cleaning_coroutine_pool;
    //variables needed to trigger cleaning also when cache fills up to EVICTION_WATERMARK
    std::atomic<bool> above_watermark{false};
    // Each cleaning() coroutine owns its own timer (registered here).
    // shared_ptr keeps each timer alive until any in-flight posted cancel has run.
    std::mutex watermark_timers_lock;
    std::vector<std::shared_ptr<boost::asio::steady_timer>> watermark_timers;
    // Cancel every registered cleaning timer to wake the coroutines early (e.g. when
    // the cache crosses the eviction watermark, or on shutdown). Each cancel is posted
    // onto the timer's own executor so it runs on the thread that owns the timer.
    void wake_cleaning_timers() {
      std::lock_guard<std::mutex> l(watermark_timers_lock);
      for (auto& t : watermark_timers) {
        boost::asio::post(t->get_executor(), [t]{ t->cancel(); });
      }
    }
    //queue to maintain failed entries
    std::deque<LFUDAObjEntry> failed_entries;

    int get_victim_block(const DoutPrefixProvider* dpp, CacheBlock* victim, optional_yield y);
    int age_sync(const DoutPrefixProvider* dpp, optional_yield y); 
    int local_weight_sync(const DoutPrefixProvider* dpp, optional_yield y); 
    //asio::awaitable<void> redis_sync(const DoutPrefixProvider* dpp, optional_yield y);

    void rthread_stop() {
      std::lock_guard l{lfuda_lock};

      if (rthread_timer) {
	rthread_timer->cancel();
      }
    }
    LFUDAEntry* find_entry(const std::string& key) {
      auto it = entries_map.find(key); 
      if (it == entries_map.end())
        return nullptr;
      return it->second;
    }
    int perform_background_eviction(const DoutPrefixProvider* dpp, uint64_t bytes_to_free, optional_yield y);
    virtual void background_eviction_worker(const DoutPrefixProvider* dpp, optional_yield y);
    int do_delete(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, int interval, optional_yield y);
    int do_writeback(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, optional_yield y);
    static std::string object_key(const LFUDAObjEntry& entry);
    // Call with lfuda_cleaning_lock held and no version of this object queued or in progress.
    void queue_oldest(const ObjectVersions& versions);
    // Add a dirty version to both maps; return nullptr if it is already tracked.
    LFUDAObjEntry* create_obj_entry(const DoutPrefixProvider* dpp, const std::string& dirty_obj_key, const std::string& version,
                                              bool deleteMarker, uint64_t size, ceph::real_time creationTime,
                                              const rgw_owner& user, const std::string& etag,
                                              const std::string& bucket_name, const std::string& bucket_id,
                                              const rgw_obj_key& obj_key, State state,
                                              const std::string& bucket_tenant = {});

  protected:
    asio::awaitable<void> directory_sync(const DoutPrefixProvider* dpp, optional_yield y);

  public:
    LFUDAPolicy(Directory& dir,
             BlockDirectory& blockDir,
             ObjectDirectory& objDir,
             BucketDirectory& bucketDir,
             Lease* lease,
	     rgw::cache::CacheDriver* cacheDriver,
	     optional_yield y) :
				 CachePolicy(cacheDriver),
				 dir(dir),
			         blockDir(blockDir),
    				 objDir(objDir),
    				 bucketDir(bucketDir),
				 lease(lease),
				 y(y)
    {
    }

    ~LFUDAPolicy() override;

    virtual int init(CephContext *cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::D4NFilterDriver *_driver) override;
    virtual int exist_key(const std::string& key) override;
    int getMinAvgWeight(const DoutPrefixProvider* dpp, int* minAvgWeight, std::string* cache_address, optional_yield y);
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) override;
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) override;
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, const rgw_owner user, const std::string& bucketName, uint8_t op, optional_yield y, rgw::d4n::CacheBlock* block, std::string& restore_val=empty) override;
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    virtual bool _erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y);
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size,
			    ceph::real_time creationTime, const rgw_owner& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    // Retire an entry popped by cleaning(), then promote the next version of the same object.
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) override;
    virtual void cleaning(const DoutPrefixProvider* dpp, optional_yield y) override;
    LFUDAObjEntry* find_obj_entry(const std::string& key) {
      auto it = o_entries_map.find(key);
      if (it == o_entries_map.end()) {
        return nullptr;
      }
      return it->second.first;
    }
    void save_y(optional_yield y) { this->y = y; }
    void localweight_writer(const DoutPrefixProvider* dpp);
    int get_age() { return age; }

  private:
    // True requests deletion of the backend object after confirmed completion.
    std::expected<bool, int> stage_writeback_directory(const DoutPrefixProvider *dpp,
        LFUDAObjEntry& entry, rgw::sal::Object& object, Transaction& txn, optional_yield y);
    int mark_data_blocks_dir_clean(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, optional_yield y,
                                   std::optional<Transaction> txn);
    int mark_local_blocks_clean(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, optional_yield y);
};

class LRUPolicy : public CachePolicy {
  private:
    typedef boost::intrusive::list<Entry> List;

    std::unordered_map<std::string, Entry*> entries_map;
    std::unordered_map<std::string, ObjEntry*> o_entries_map;
    std::mutex lru_lock;
    List entries_lru_list;

    bool _erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y);

  public:
    LRUPolicy(rgw::cache::CacheDriver* cacheDriver) : CachePolicy(cacheDriver) {}

    virtual int init(CephContext* cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::D4NFilterDriver* _driver) { return 0; }
    virtual int exist_key(const std::string& key) override;
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) override;
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) override { return false; }
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, const rgw_owner user, const std::string& bucketName, uint8_t op, optional_yield y, rgw::d4n::CacheBlock* block, std::string& restore_val=empty) override;
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size,
			    ceph::real_time creationTime, const rgw_owner& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
    			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) override { return false; }
    virtual void cleaning(const DoutPrefixProvider* dpp, optional_yield y) override {}
};

class PolicyDriver {
  private:
    std::string policyName;
    std::unique_ptr<CachePolicy> cachePolicy;

  public:
    PolicyDriver(Directory& dir,
             BlockDirectory& blockDir,
             ObjectDirectory& objDir,
             BucketDirectory& bucketDir,
             Lease* lease,
	     rgw::cache::CacheDriver* cacheDriver,
	     const std::string& _policyName,
	     optional_yield y) : policyName(_policyName)
    {
      if (policyName == "lfuda") {
	cachePolicy = std::make_unique<LFUDAPolicy>(dir,
             blockDir,
             objDir,
             bucketDir,
             lease,
	     cacheDriver, y);
      } else if (policyName == "lru") {
	cachePolicy = std::make_unique<LRUPolicy>(cacheDriver);
      }
    }

    ~PolicyDriver() = default;

    CachePolicy* get_cache_policy() { return cachePolicy.get(); }
    std::string get_policy_name() { return policyName; }
};

} // namespace rgw::d4n
