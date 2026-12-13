// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <array>
#include <atomic>
#include <expected>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>

#include "common/debug.h"

#include "include/types.h"
#include "include/function2.hpp"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/iso_8601.h"
#include "common/Thread.h"
#include "rgw_common.h"
#include "cls/rgw/cls_rgw_types.h"
#include "rgw_sal.h"
#include "rgw_restore_waiter.h"
#include "rgw_restore_types.h"

#define HASH_PRIME 7877
#define MAX_ID_LEN 255
static constexpr std::string_view restore_oid_prefix = "restore";
static constexpr std::string_view restore_index_lock_name = "restore_process";

class RGWRados;

namespace rgw::restore {

// The selected storage class overrides the bucket rule; only S3 cloud tiers succeed.
auto cloud_tier_for(sal::ZoneGroup& zonegroup, rgw_placement_rule placement,
                    const sal::Attrs& attrs)
  -> std::expected<std::unique_ptr<sal::PlacementTier>, int>;


class Restore : public DoutPrefixProvider {
  CephContext *cct;
  rgw::sal::Driver* driver;
  RGWRados* native_store = nullptr;
  struct queue_handle final {
    std::unique_ptr<rgw::sal::Restore> backend;
    std::vector<std::string> names;
  };
  std::array<queue_handle, 4> queues;
  std::string completion_cursor;
  int max_objs{0};
  std::atomic<bool> previous_drained = false;
  std::atomic<bool> down_flag = { false };
  std::shared_ptr<RestoreWaiterRegistry> waiter_registry;

  class RestoreWorker : public Thread
  {
    const DoutPrefixProvider *dpp;
    CephContext *cct;
    rgw::restore::Restore *restore;
    ceph::mutex lock = ceph::make_mutex("RestoreWorker");
    ceph::condition_variable cond;

  public:

    using lock_guard = std::lock_guard<std::mutex>;
    using unique_lock = std::unique_lock<std::mutex>;

    RestoreWorker(const DoutPrefixProvider* _dpp, CephContext *_cct, rgw::restore::Restore *_restore) : dpp(_dpp), cct(_cct), restore(_restore) {}
    rgw::restore::Restore* get_restore() { return restore; }
    std::string thr_name() {
      return std::string{"restore_thrd: "}; // + std::to_string(ix);
    }
    void *entry() override;
    void stop();

    friend class Restore;
    friend class RGWRados;
  }; // RestoreWorker

  std::unique_ptr<Restore::RestoreWorker> worker;

  int process(sal::Restore& queue, int index, const std::string& oid,
              int max_secs, optional_yield y);

public:
  ~Restore() {
    stop_processor();
    finalize();
  }

  friend class RGWRados;

  Restore() : cct(nullptr), driver(nullptr), max_objs(0) {}

  int initialize(CephContext *_cct, rgw::sal::Driver* _driver, RGWRados* native = nullptr);
  void finalize();

  bool going_down();
  void start_processor();
  void stop_processor();
  void wake_worker();
  std::shared_ptr<RestoreWaiterRegistry> get_waiter_registry() const { return waiter_registry; }

  CephContext *get_cct() const override { return cct; }
  rgw::sal::Restore* get_restore() const { return queues.front().backend.get(); }
  unsigned get_subsys() const;

  std::ostream& gen_prefix(std::ostream& out) const;

  int process(RestoreWorker* worker, optional_yield y);
  int choose_oid(const rgw::restore::RestoreEntry& e);
  int process(int index, int max_secs, optional_yield y);
  int process_restore_entry(rgw::restore::RestoreEntry& entry, optional_yield y);
  time_t thread_stop_at();

  /** Set the restore status for the given object */
  int set_cloud_restore_status(const DoutPrefixProvider* dpp, rgw::sal::Object* pobj,
		  	   optional_yield y,
			   const rgw::restore::RGWRestoreStatus& restore_status);

  /** Update expiry date for temp restored copies */
  int update_cloud_restore_exp_date(rgw::sal::Object& object, std::optional<uint64_t> days,
                                   const DoutPrefixProvider *dpp, optional_yield y);

  // Borrow update_status for this call. An enqueue error can follow a committed
  // append, so retain Pending status and never reset or retry on that error.
  int restore_obj_from_cloud(RestoreEntry entry, std::string_view tier_type,
                             fu2::function_view<int(rgw::restore::RGWRestoreStatus)> update_status,
                             const DoutPrefixProvider& dpp, optional_yield y);

  bool durable_admission_enabled() const;

  // Persist the complete request before conditionally admitting its source generation.
  int restore_obj_from_cloud(RestoreEntry entry, RGWBucketInfo& bucket,
                             const DoutPrefixProvider& dpp, optional_yield y);

  /** Given <bucket, obj>, restore the object from the cloud-tier. In case the
   * object cannot be restored immediately, save that restore state(/entry) 
   * to be procesed later by RestoreWorker thread. */
  int restore_obj_from_cloud(rgw::sal::Bucket* pbucket, rgw::sal::Object* pobj,
		  	     rgw::sal::PlacementTier* tier,
			     std::optional<uint64_t> days,
			     const DoutPrefixProvider* dpp,
			     optional_yield y);

  /**
   * Send notification incase of restore events
   */

  void send_notification(const DoutPrefixProvider* dpp,
                              rgw::sal::Driver* driver,
                              rgw::sal::Object* obj,
                              rgw::sal::Bucket* bucket,
                              const std::string& etag,
                              uint64_t size,
                              const std::string& version_id,
                              const rgw::notify::EventTypeList& event_types,
                              optional_yield y);
  // list restore status of objects in the bucket
  int list(const DoutPrefixProvider* dpp, RestoreEntry& entry,
           std::optional<std::string> restore_status_filter, std::string& err_msg,
           RGWFormatterFlusher& flusher, optional_yield y);

  // restore status of an object in a bucket
  int status(const DoutPrefixProvider* dpp, RestoreEntry& entry,
             std::string& err_msg, RGWFormatterFlusher& flusher,
             optional_yield y);
};

} // namespace rgw::restore
