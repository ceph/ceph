// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_restore.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_restore_rados.h"
#include "driver/rados/rgw_restore_events.h"
#endif
#include <algorithm>
#include <functional>
#include <iostream>
#include <map>
#include <string.h>
#include <tuple>
#include <utility>

#include <fmt/chrono.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/variant.hpp>

#include "include/scope_guard.h"
#include "include/function2.hpp"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Formatter.h"
#include "common/containers.h"
#include "common/split.h"
#include <common/errno.h>
#include "include/random.h"
#include "cls/lock/cls_lock_client.h"
#include "rgw_perf_counters.h"
#include "rgw_common.h"
#include "rgw_bucket.h"
#include "rgw_restore_waiter.h"
#include "rgw_zone.h"
#include "rgw_string.h"
#include "rgw_multi.h"
#include "rgw_sal.h"
#include "common/dout.h"
#include "common/dout_fmt.h"

#include "fmt/format.h"

#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"
#include "services/svc_tier_rados.h"
#include "common/ceph_time.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw_restore


constexpr int32_t hours_in_a_day = 24;
constexpr int32_t secs_in_a_day = hours_in_a_day * 60 * 60;
static constexpr size_t listing_max_entries = 1000;

using namespace std;
using namespace rgw::sal;

namespace rgw::restore {

auto cloud_tier_for(sal::ZoneGroup& zonegroup, rgw_placement_rule placement,
                    const sal::Attrs& attrs)
  -> std::expected<std::unique_ptr<sal::PlacementTier>, int>
{
  if (const auto storage = attrs.find(RGW_ATTR_STORAGE_CLASS); storage != attrs.end()) {
    placement.storage_class = storage->second.to_str();
  }
  std::unique_ptr<sal::PlacementTier> tier;
  if (const int ret = zonegroup.get_placement_tier(placement, &tier); ret < 0) {
    return std::unexpected(ret);
  }
  if (!tier || !tier->is_tier_type_s3()) {
    return std::unexpected(-EINVAL);
  }

  return tier;
}

static constexpr std::array queue_prefixes {restore_oid_prefix,
  std::string_view {"restore.intent.v2"}, std::string_view {"restore.intent.v3"},
  std::string_view {"restore.intent.v4"}};

static std::string restore_id = "rgw restore";
static std::string restore_req_id = "0";

void Restore::send_notification(const DoutPrefixProvider* dpp,
                              rgw::sal::Driver* driver,
                              rgw::sal::Object* obj,
                              rgw::sal::Bucket* bucket,
                              const std::string& etag,
                              uint64_t size,
                              const std::string& version_id,
                              const rgw::notify::EventTypeList& event_types,
                              optional_yield y) {
  // notification supported only for RADOS driver for now
  auto notify = driver->get_notification(
      dpp, obj, nullptr, event_types, bucket, restore_id,
      const_cast<std::string&>(bucket->get_tenant()), restore_req_id, y);

  if (!notify) {
    return;
  }

  int ret = notify->publish_reserve(dpp, nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: notify publish_reserve failed with error: "
                      << ret << " for restore object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
    return;
  }
  ret = notify->publish_commit(dpp, size, ceph::real_clock::now(), etag,
                               version_id);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: notify publish_commit failed with error: "
                      << ret << " for lc object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
  }
}

int Restore::initialize(CephContext *_cct, rgw::sal::Driver* _driver, RGWRados* native) {
  int ret = 0;
  cct = _cct;
  driver = _driver;
  native_store = native;

  // Initialize waiter registry
  if (!waiter_registry) {
    waiter_registry = std::make_shared<RestoreWaiterRegistry>();
  }

  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": initializing Restore handle" << dendl;
  /* max_objs indicates the number of shards or objects
   * used to store Restore Entries */
  max_objs = cct->_conf->rgw_restore_max_objs;
  if (max_objs > HASH_PRIME)
    max_objs = HASH_PRIME;

  for (size_t version = 0; version < queues.size(); ++version) {
    auto& queue = queues[version];
    queue.backend.reset();
    queue.names.clear();
    if (version > 0) {
#ifndef WITH_RADOSGW_RADOS
      continue;
#else
      if (!native_store) {
        continue;
      }
      if (!durable_admission_enabled()) {
        // Disabled writers still recover older durable work after restart.
        uint64_t size = 0;
        time_t mtime = 0;
        const int found = native_store->get_restore_pool_ctx()->stat(
          fmt::format("{}.0", queue_prefixes[version]), &size, &mtime);
        if (found == -ENOENT) {
          continue;
        }
        if (found < 0) {
          return found;
        }
      }
#endif
    }
    for (int i = 0; i < max_objs; ++i) {
      queue.names.push_back(fmt::format("{}.{}", queue_prefixes[version], i));
    }
    queue.backend = driver->get_restore();
    if (!queue.backend) {
      return -EINVAL;
    }
    ret = queue.backend->initialize(this, null_yield, max_objs, queue.names);
    if (ret < 0) {
      queue.backend.reset();
      return ret;
    }
  }
  return 0;
}

void Restore::finalize()
{
  native_store = nullptr;
  for (auto& queue : queues) {
    queue.backend.reset();
    queue.names.clear();
  }
  previous_drained = false;
  if (waiter_registry) {
    waiter_registry->shutdown();
    waiter_registry.reset();
  }
  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": finalize Restore handle" << dendl;
}

static inline std::ostream& operator<<(std::ostream &os, RestoreEntry& ent) {
  os << "<ent: bucket=";
  os << ent.bucket;
  os << "; obj_key=";
  os << ent.obj_key;
  os << "; days=";
  os << ent.days;
  os << "; zone_id=";
  os << ent.zone_id;
  os << "; status=";
  os << rgw_restore_status_dump(ent.status);
  os << ">";

  return os;
}

void Restore::RestoreWorker::stop()
{
  std::lock_guard l{lock};
  cond.notify_all();
}

bool Restore::going_down()
{
  return down_flag;
}

void Restore::start_processor()
{
  worker = std::make_unique<Restore::RestoreWorker>(this, cct, this);
  worker->create("rgw_restore");
}

void Restore::stop_processor()
{
  down_flag = true;
  if (worker) {
    worker->stop();
    worker->join();
  }
  worker.reset(nullptr);
}

void Restore::wake_worker()
{
  if (worker) {
    std::lock_guard lock(worker->lock);
    worker->cond.notify_one();
  }
}

unsigned Restore::get_subsys() const
{
  return dout_subsys;
}

std::ostream& Restore::gen_prefix(std::ostream& out) const
{
  return out << "restore: ";
}

/* Hash based on both <bucket, obj> */
int Restore::choose_oid(const RestoreEntry& e) {
  int index;
  const auto& name = e.bucket.name + e.obj_key.name + e.obj_key.instance;
  index = ((ceph_str_hash_linux(name.data(), name.size())) % HASH_PRIME % max_objs);
  return static_cast<int>(index);
}

void *Restore::RestoreWorker::entry() {
  do {
    ceph_timespec start = ceph::real_clock::to_ceph_timespec(real_clock::now());
    int r = 0;
    r = restore->process(this, null_yield);
    if (r < 0) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ": ERROR: restore process() returned error r=" << r << dendl;	    
    }
    if (restore->going_down())
      break;
    ceph_timespec end = ceph::real_clock::to_ceph_timespec(real_clock::now());
    auto d = end - start;
    end = d;
    int secs = cct->_conf->rgw_restore_processor_period;

    if (secs < d)
      continue; // next round

    std::unique_lock locker{lock};
    cond.wait_for(locker, std::chrono::seconds(secs));
  } while (!restore->going_down());

  return NULL;

}

int Restore::process(RestoreWorker* worker, optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (native_store && queues.back().backend) {
    if (const int ret = reap_completions(*this, *native_store, completion_cursor, y); ret < 0) {
      ldpp_dout_fmt(this, 5, "Restore completion reclamation will retry: {}", ret);
    }
  }
#endif
  int max_secs = cct->_conf->rgw_restore_lock_max_time;

  const int start = ceph::util::generate_random_number(0, max_objs - 1);
  for (int i = 0; i < max_objs; i++) {
    int index = (i + start) % max_objs;
    int ret = process(index, max_secs, y);
    if (ret < 0)
      return ret;
  }
  return 0;
}

// unique_lock expects an unlock() taking no arguments, but
// RadosRestoreSerializer::unlock() requires two. create an adapter that binds these
// additional args
struct RestoreLockAdapter {
  rgw::sal::RestoreSerializer& serializer;
  const DoutPrefixProvider* dpp = nullptr;
  optional_yield y;

  void unlock() {
    serializer.unlock(dpp, y);
  }
};

// Process a shard, persisting pending entries before trimming the records read.
int Restore::process(int index, int max_secs, optional_yield y)
{
  int result = 0;
  for (auto& queue : queues) {
    if (!queue.backend) {
      continue;
    }
    // Failure or contention in one namespace must not starve the others.
    const int ret = process(*queue.backend, index, queue.names[index], max_secs, y);
    if (result >= 0 && ret < 0) {
      result = ret;
    }
  }
  return result;
}

int Restore::process(sal::Restore& queue, const int index, const std::string& oid,
                      const int max_secs, optional_yield y)
{
  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": process entered index="
                     << index << ", max_secs=" << max_secs << dendl;

  std::vector<RestoreEntry> pending_entries;

  auto serializer = queue.get_serializer(
      std::string(restore_index_lock_name), oid, worker->thr_name());
  utime_t deadline = ceph_clock_now();

  /* max_secs should be greater than zero. We don't want a zero max_secs
   * to be translated as no timeout, since we'd then need to break the
   * lock and that would require a manual intervention. In this case
   * we can just wait it out. */

  if (max_secs <= 0)
    return -EAGAIN;

  deadline += max_secs;
  const ceph::timespan time = std::chrono::seconds(max_secs);
  int ret = serializer->try_lock(this, time, y);
  if (ret == -EBUSY || ret == -EEXIST) {
    // Already locked by another restore processor.
    ldpp_dout(this, 0) << __PRETTY_FUNCTION__ << ": failed to acquire lock on "
                      << oid << dendl;
    return -EBUSY;
  }
  if (ret < 0)
    return 0;

  auto lock_adapter = RestoreLockAdapter{*serializer, this, y};
  std::unique_lock<RestoreLockAdapter> lock(lock_adapter, std::adopt_lock);
  std::string marker;
  std::string next_marker;
  bool truncated = false;

  do {
    int max = 100;
    std::vector<RestoreEntry> entries;

    ret = queue.list(this, y, index, marker, &next_marker, max, entries, &truncated);
    ldpp_dout(this, 20) << __PRETTY_FUNCTION__ <<
      ": list on shard:" << oid << " returned:" << ret <<
      ", entries.size=" << entries.size() << ", truncated=" << truncated <<
      ", marker='" << marker << "'" <<
      ", next_marker='" << next_marker << "'" << dendl;

    if (ret < 0)
      return ret;

    if (entries.empty()) {
      return 0;
    }

    marker = next_marker;
    for (auto& entry : entries) {
      ret = process_restore_entry(entry, y);

      const bool delivery_pending = ret < 0 && entry.intent && entry.intent->completion_head &&
        entry.status == RGWRestoreStatus::CloudRestored;
      if (delivery_pending) {
        ldpp_dout_fmt(this, 1, "Restore completion delivery pending for {}/{}: {}",
                      entry.bucket.name, entry.obj_key.name, ret);
      }
      if ((!ret && entry.status == RGWRestoreStatus::RestoreAlreadyInProgress) || delivery_pending) {
        ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": re-pushing entry: '" << entry
                           << "' on shard:" << oid << dendl;
        pending_entries.push_back(std::move(entry));
      }

      // Skip the entry of object/bucket which no longer exists
      if (ret < 0 && ret != -ENOENT && !delivery_pending)
        return ret;

      // Leave the original records available if this pass stops early.
      if (ceph_clock_now() >= deadline || going_down()) {
        return ret;
      }
    }
  } while (truncated);

  // An append error may still have committed some records. Retain the originals
  // until the entire append is acknowledged; a later pass may see duplicates.
  if (!pending_entries.empty()) {
    ret = queue.add_entries(this, y, index, pending_entries);
    if (ret < 0) {
      ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: failed to requeue entries on "
                         << oid << ": " << ret << dendl;
      return ret;
    }
  }

  // The marker bounds the records read, excluding the newly appended entries.
  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": trimming till marker: '" << marker
                     << "' on shard:" << oid << dendl;
  ret = queue.trim_entries(this, y, index, marker);
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: failed to trim entries on "
                       << oid << ": " << ret << dendl;
  }
  return ret;
}

int Restore::process_restore_entry(RestoreEntry& entry, optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (native_store) {
    RGWObjectCtx context {driver};
    const int processed = rgw::restore::process_restore_entry(
      this, *native_store, context, entry, y);
    // A missing event queue/destination is a retained delivery error, not head absence.
    const int result = entry.intent && entry.intent->completion_head && processed == -ENOENT
      ? -EIO : processed;
    if (waiter_registry && (result < 0 || entry.status == RGWRestoreStatus::CloudRestored)) {
      waiter_registry->notify_completion(
        entry.bucket, entry.obj_key, entry.status == RGWRestoreStatus::CloudRestored,
        entry.status == RGWRestoreStatus::CloudRestored ? 0 : result);
    }
    return result;
  }
#endif
  if (entry.intent) {
    return -ENOTSUP;
  }
  int ret = 0;
  std::unique_ptr<sal::Bucket> bucket;
  std::unique_ptr<sal::Object> obj;
  std::optional<uint64_t> days = entry.days;
  RGWRestoreStatus restore_status = RGWRestoreStatus::None;

  // mark in_progress as false if the entry is being processed first time
  bool in_progress = ((entry.status == RGWRestoreStatus::None) ? false : true);

  // Ensure its the same source zone processing temp entries as we do not
  // replicate temp restored copies
  if (days) { // temp copy
    auto& zone_id = entry.zone_id;
    if (driver->get_zone()->get_id() != zone_id) {
      // XXX: Do we need to check if the zone is still valid
      return 0; // skip processing this entry in this zone
    }
  }

  // fill in the details from entry
  // bucket, obj, days, state=in_progress
  ret = driver->load_bucket(this, entry.bucket, &bucket, null_yield);
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: get_bucket for "
                       << entry.bucket << " failed: " << ret << dendl;
    return ret;
  }
  obj = bucket->get_object(entry.obj_key);

  ret = obj->load_obj_state(this, null_yield, true);

  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: get_object for "
	   	       << entry.obj_key	  
		       << " failed" << dendl;
    return ret;
  }

  ldpp_dout(this, 10) << "Restore:: Processing restore entry of object(" << obj->get_key() << ") entry: " << entry << dendl;

  auto& attrs = obj->get_attrs();
  const auto decoded_status = read_restore_status(attrs);
  if (!decoded_status) {
    return decoded_status.error();
  }
  restore_status = *decoded_status;
  // check if its still in Progress state
  if (restore_status != RGWRestoreStatus::RestoreAlreadyInProgress) {
    ldpp_dout(this, 5) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key()
	   	       << " not in progress state" << dendl;

    entry.status = restore_status;  
    return 0;
  }

  auto tier = cloud_tier_for(
    driver->get_zone()->get_zonegroup(), bucket->get_placement_rule(), attrs);
  if (!tier) {
    // Only missing buckets/objects may be trimmed. A missing tier is a
    // configuration failure: retain the entry so repair can resume the restore.
    ret = tier.error() == -ENOENT ? -EINVAL : tier.error();
    ldpp_dout(this, -1) << "ERROR: failed to resolve cloud Restore tier for " << entry.obj_key
                       << ", ret=" << ret << dendl;
    goto done;
  }

  uint64_t size;
  // now go ahead with restoring object
  ret = obj->restore_obj_from_cloud(
    bucket.get(), tier->get(), cct, days, in_progress, size, this, y);
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Restore of object(" << obj->get_key() << ") failed" << ret << dendl;	  
    // An error may follow head publication. Retain the queued work without
    // overwriting the head's restore status with an unproven failure.
    // Cloud/index absence is not proof of a missing local bucket or object.
    if (ret == -ENOENT) {
      ret = -EIO;
    }
    goto done;
  }

  if (in_progress) {
    ldpp_dout(this, 15) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key() << " is still in progress" << dendl;
    entry.status = RGWRestoreStatus::RestoreAlreadyInProgress;
  } else {
    ldpp_dout(this, 15) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key() << " succeeded" << dendl;
    entry.status = RGWRestoreStatus::CloudRestored;
    
    string etag;
    const auto attr_iter = attrs.find(RGW_ATTR_ETAG);
    if (attr_iter != attrs.end()) {
      etag = rgw_bl_str(attr_iter->second);
    }

    // send notification in case the restore is successfully completed
    send_notification(this, driver, obj.get(), bucket.get(), etag, size,
                      obj->get_key().instance,
                      {rgw::notify::ObjectRestoreCompleted}, y);
  }

done:
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Restore of entry:'" << entry << "' failed" << ret << dendl;	  
    entry.status = RGWRestoreStatus::RestoreAlreadyInProgress;
  }

  // Notify any waiting GET requests
  if (waiter_registry && !in_progress) {
    bool success = (ret >= 0);
    waiter_registry->notify_completion(
      entry.bucket,
      entry.obj_key,
      success,
      ret
    );
  }

  return ret;
}

time_t Restore::thread_stop_at()
{
  uint64_t interval = (cct->_conf->rgw_restore_debug_interval > 0)
    ? cct->_conf->rgw_restore_debug_interval : secs_in_a_day;

  return time(nullptr) + interval;
}

int Restore::set_cloud_restore_status(const DoutPrefixProvider* dpp,
			   rgw::sal::Object* pobj, optional_yield y,
                                   const RGWRestoreStatus& restore_status)
{
  int ret = -1;

  if (!pobj)
    return ret;

  pobj->set_atomic(true);

  bufferlist bl;
  using ceph::encode;
  encode(restore_status, bl);

  ret = pobj->modify_obj_attrs(RGW_ATTR_RESTORE_STATUS, bl, y, dpp, false);

  return ret;
}


/*
 * As per AWS spec (https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html), 
 * After restoring an archived object, you can update the restoration period by reissuing the
 * request with a new period. Amazon S3 updates the restoration period relative to the current time.
 * You cannot update the restoration period when Amazon S3 is actively processing your current restore
 * request for the object.
 */
int Restore::update_cloud_restore_exp_date(rgw::sal::Object& object,
                                          const std::optional<uint64_t> days,
                                          const DoutPrefixProvider *dpp, const optional_yield y)
{
  const auto cur_time = real_clock::now();

  int ret = object.get_obj_attrs(y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read object attrs " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  auto& attrs = object.get_attrs();
  try {
    if (!is_temporary_restore(attrs)) {
      return 0;
    }
  } catch (const buffer::error&) {
    return -EIO;
  }
  const auto expiration = days
    ? restore_expiration(cur_time, *days, cct->_conf->rgw_restore_debug_interval) : std::nullopt;
  if (!expiration) {
    return -EINVAL;
  }
  encode_restore_expiration(attrs, *expiration, cur_time);

  object.set_atomic(true);


  ret = object.set_obj_attrs(dpp, &attrs, nullptr, y, 0);

  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update restore expiry date ret=" << ret << dendl;
    return ret;
  }

  ldpp_dout(dpp, 5) << "Updated Restore expiry time to: " << *expiration << " , cur_time: " << cur_time << ", restore_interval: " << cct->_conf->rgw_restore_debug_interval  << dendl;
  object.set_atomic(false);


  return ret;
}

bool Restore::durable_admission_enabled() const
{
  return native_store && cct->_conf.get_val<bool>("rgw_restore_durable_admission");
}

int Restore::restore_obj_from_cloud(RestoreEntry entry, RGWBucketInfo& bucket,
                                    const DoutPrefixProvider& dpp, optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (!durable_admission_enabled() || !queues.back().backend || !queues.front().backend || max_objs <= 0 ||
      !entry.intent || !entry.intent->completion_head || !entry.intent->source_epoch ||
      entry.bucket != bucket.bucket) {
    return -EINVAL;
  }
  // Activation requires capable head mutators and all three older namespaces drained.
  if (!previous_drained.load()) {
    for (size_t version = 0; version + 1 < queues.size(); ++version) {
      auto& queue = queues[version];
      if (!queue.backend) {
        continue;
      }
      for (int i = 0; i < max_objs; ++i) {
        std::vector<RestoreEntry> previous;
        const int ret = queue.backend->list(&dpp, y, i, {}, nullptr, 1, previous, nullptr);
        if (ret < 0) {
          return ret;
        }
        if (!previous.empty()) {
          return -EAGAIN;
        }
      }
    }
    previous_drained = true;
  }
  // Reject invalid intent before making any queue or object mutation.
  const std::map<std::string, bufferlist> source {{RGW_ATTR_ID_TAG, entry.intent->source_tag}};
  if (const auto valid = restore_admission_status(entry, source); !valid) {
    return valid.error();
  }
  entry.status = RGWRestoreStatus::None;
  const int index = choose_oid(entry);
  std::vector<RestoreEntry> entries;
  entries.push_back(std::move(entry));
  const int queued = queues.back().backend->add_entries(&dpp, y, index, entries);
  // A lost append acknowledgement may still leave recoverable work for the worker.
  wake_worker();
  if (queued < 0) {
    return queued;
  }
  return admit_restore_entry(&dpp, *native_store, bucket, entries.front(), y);
#else
  return -ENOTSUP;
#endif
}

int Restore::restore_obj_from_cloud(
    RestoreEntry entry, const std::string_view tier_type,
    fu2::function_view<int(RGWRestoreStatus)> update_status,
    const DoutPrefixProvider& dpp, optional_yield y)
{
  if (!queues.front().backend || max_objs <= 0 || entry.intent) {
    return -EINVAL;
  }

  entry.status = RGWRestoreStatus::None;
  const int index = choose_oid(entry);
  ldpp_dout(&dpp, 10) << "Adding Restore entry " << entry
                     << " to shard " << queues.front().names[index] << dendl;
  std::vector<RestoreEntry> entries;
  entries.push_back(std::move(entry));

  if (const int ret = update_status(RGWRestoreStatus::RestoreAlreadyInProgress); ret < 0) {
    return ret;
  }
  if (const int ret = queues.front().backend->add_entries(&dpp, y, index, entries); ret < 0) {
    // FIFO errors cannot distinguish an absent append from a lost acknowledgement.
    return ret;
  }
  if (tier_type == "cloud-s3") {
    wake_worker();
  }

  return 0;
}

int Restore::restore_obj_from_cloud(rgw::sal::Bucket* pbucket,
	       			                      rgw::sal::Object* pobj,
                       			        rgw::sal::PlacementTier* tier,
                     				        std::optional<uint64_t> days,
                    				        const DoutPrefixProvider* dpp,
                    				        optional_yield y)
{
  int ret = 0;

  if (!pbucket || !pobj) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: Invalid bucket/object. Restore failed" << dendl;	  
    return -EINVAL;
  }

  auto notify = driver->get_notification(
      dpp, pobj, nullptr,
      {rgw::notify::ObjectRestoreInitiated},
      pbucket, restore_id,
      const_cast<std::string&>(pbucket->get_tenant()), restore_req_id, y);

  if (notify) {
    int ret = notify->publish_reserve(dpp, nullptr);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: notify publish_reserve failed with error: "
      	                << ret << " for restore object: " << pobj->get_name()
        	              << " for event_types: rgw::notify::ObjectRestoreInitiated" << dendl;
      return ret;
    }
  }

  RestoreEntry entry {
    .bucket = pbucket->get_key(),
    .obj_key = pobj->get_key(),
    .days = days,
    .zone_id = driver->get_zone()->get_id()
  };
  auto update_status = [this, pobj, y](const RGWRestoreStatus status) {
    return set_cloud_restore_status(this, pobj, y, status);
  };
#ifdef WITH_RADOSGW_RADOS
  if (durable_admission_enabled()) {
    auto& bucket = pbucket->get_info();
    if (!bucket.versioned() && entry.obj_key.have_null_instance()) {
      entry.obj_key.instance.clear();
    }
    const auto policy = cloud_tier_for(
      native_store->svc.zone->get_zonegroup(), bucket.placement_rule, pobj->get_attrs());
    if (!policy) {
      return policy.error();
    }
    auto intent = make_restore_intent(
      *dpp, *native_store, native_store->svc.zone->get_zonegroup(), bucket, entry.obj_key,
      pobj->get_attrs(), policy->get(), y);
    if (!intent) {
      return intent.error();
    }
    entry.intent = std::move(*intent);
    ret = restore_obj_from_cloud(std::move(entry), bucket, *dpp, y);
  }
#endif
  if (!durable_admission_enabled()) {
    ret = restore_obj_from_cloud(
      std::move(entry), tier ? std::string_view {tier->get_tier_type()} : std::string_view {},
      update_status, *dpp, y);
  }
  if (ret < 0) {
    return ret;
  }

  if (notify) {
    auto& attrs = pobj->get_attrs();
    string etag;
    auto attr_iter = attrs.find(RGW_ATTR_ETAG);
    if (attr_iter != attrs.end()) {
      etag = rgw_bl_str(attr_iter->second);
    }

    ret = notify->publish_commit(dpp, pobj->get_size(), ceph::real_clock::now(), etag,
		    		 pobj->get_key().instance);
    if (ret < 0) {
      ldpp_dout(dpp, 5) << "WARNING: notify publish_commit failed with error: "
                        << ret << " for lc object: " << pobj->get_name()
                        << " for event_types: rgw::notify::ObjectRestoreInitiated" << dendl;
    }
  }


  return ret;
}

int Restore::list(const DoutPrefixProvider* dpp, RestoreEntry& entry,
                  std::optional<string> restore_status_filter,
                  std::string& err_msg, RGWFormatterFlusher& flusher, optional_yield y)
{
  int ret = 0;
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ret = driver->load_bucket(dpp, entry.bucket, &bucket, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not init bucket: " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;
  params.list_versions = bucket->versioned();
  params.allow_unordered = true;
  flusher.start(0);
  auto f = flusher.get_formatter();
  f->open_object_section("restore_list");
  do {
    ret = bucket->list(dpp, params, listing_max_entries, results, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: driver->list_objects(): " << cpp_strerror(-ret) << dendl;
      return ret;
    }
    for (vector<rgw_bucket_dir_entry>::iterator iter = results.objs.begin(); iter != results.objs.end(); ++iter) {
      std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(iter->key.name);
      if (obj) {
        ret = obj->get_obj_attrs(y, dpp);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "ERROR: failed to stat object, returned error: " << cpp_strerror(-ret) << dendl;
          return -ret;
        }
        for (map<string, bufferlist>::iterator getattriter = obj->get_attrs().begin(); getattriter != obj->get_attrs().end(); ++getattriter) {
          bufferlist& bl = getattriter->second;
          if (getattriter->first == RGW_ATTR_RESTORE_STATUS) {
            RGWRestoreStatus rs;
            {
              using ceph::decode;
              try {
                decode(rs, bl);
              } catch (const JSONDecoder::err& e) {
                ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
                return EINVAL;
              }
            }
            if (restore_status_filter) {
              if (restore_status_filter == rgw::restore::rgw_restore_status_dump(rs)) {
                f->dump_string(iter->key.name, rgw::restore::rgw_restore_status_dump(rs));
              }
            } else {
              f->dump_string(iter->key.name, rgw::restore::rgw_restore_status_dump(rs));
            }
          }
        }
      }
    }
  } while (results.is_truncated);
  f->close_section();
  flusher.flush();

  return ret;
}

int Restore::status(const DoutPrefixProvider* dpp, RestoreEntry& entry,
                    std::string& err_msg, RGWFormatterFlusher& flusher,
                    optional_yield y)
{
  int ret = 0;
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ret = driver->load_bucket(dpp, entry.bucket, &bucket, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not init bucket: " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  if (!entry.obj_key.name.empty()) {
    flusher.start(0);
    auto f = flusher.get_formatter();
    f->open_object_section("object restore status");
    f->dump_string("name", entry.obj_key.name);
    std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(entry.obj_key);
    ret = obj->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to stat object, returned error: " << cpp_strerror(-ret) << dendl;
      return -ret;
    }
    map<string, bufferlist>::iterator iter;
    for (iter = obj->get_attrs().begin(); iter != obj->get_attrs().end(); ++iter) {
      bufferlist& bl = iter->second;
      {
        using ceph::decode;
        if (iter->first == RGW_ATTR_RESTORE_STATUS) {
          RGWRestoreStatus rs;
          try {
            decode(rs, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_string("RestoreStatus", rgw::restore::rgw_restore_status_dump(rs));
        } else if (iter->first == RGW_ATTR_RESTORE_TYPE) {
          RGWRestoreType rt;
          try {
            decode(rt, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_string("RestoreType", rgw::restore::rgw_restore_type_dump(rt));
        } else if (iter->first == RGW_ATTR_RESTORE_EXPIRY_DATE) {
          ceph::real_time restore_expiry_date;
          try {
            decode(restore_expiry_date, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          encode_json("RestoreExpiryDate", restore_expiry_date, f);
        } else if (iter->first == RGW_ATTR_RESTORE_TIME) {
          ceph::real_time restore_time;
          try {
            decode(restore_time, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          encode_json("RestoreTime", restore_time, f);
        } else if (iter->first == RGW_ATTR_RESTORE_VERSIONED_EPOCH) {
          uint64_t versioned_epoch;
          try {
            decode(versioned_epoch, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_unsigned("RestoreVersionedEpoch", versioned_epoch);
        }
      }
    }
    f->close_section();
    flusher.flush();
  }

  return ret;
}

} // namespace rgw::restore
