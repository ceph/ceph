// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_restore_types.h"
#include "rgw_multipart_layout.h"
#include "rgw_restore_events.h"
#include "rgw_read_range.h"
#include "include/compat.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <errno.h>
#include <stdlib.h>
#include <sys/types.h>
#include <new>
#include <ranges>
#include <sstream>
#include <fmt/format.h>

#include <boost/algorithm/string.hpp>
#include <boost/asio/steady_timer.hpp>
#include <string_view>

#include <boost/container/flat_set.hpp>
#include <boost/format.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>

#include "common/ceph_json.h"

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/Throttle.h"
#include "common/BackTrace.h"
#include "common/ceph_time.h"
#include "common/async/blocked_completion.h"

#include "rgw_asio_thread.h"
#include "rgw_cksum.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_cache.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h" /* for dumping s3policy in debug log */
#include "rgw_aio_throttle.h"
#include "driver/rados/rgw_bucket.h"
#include "rgw_rest_conn.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_crypt.h"
#include "rgw_datalog.h"
#include "rgw_op.h"
#include "rgw_putobj_processor.h"
#include "rgw_cloud_tier.h"
#include "rgw_restore.h"

#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_client.h"
#include "osd/osd_types.h"

#include "neorados/cls/version.h"

#include "rgw_tools.h"
#include "rgw_coroutine.h"
#include "rgw_compression.h"
#include "rgw_crypt.h"
#include "rgw_etag_verifier.h"
#include "rgw_worker.h"
#include "rgw_notify.h"
#include "rgw_bl_rados.h"
#include "rgw_http_errors.h"
#include "rgw_multipart_meta_filter.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_multipart_observation.h"
#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "cls/typed_client.h"
#include "datum/compare.h"

#undef fork // fails to compile RGWPeriod::fork() below

#include "common/Clock.h"

#include <string>
#include <iostream>
#include <vector>
#include <atomic>
#include <iterator>
#include <list>
#include <map>
#include <utility>
#include "include/random.h"

#include "rgw_gc.h"
#include "rgw_lc.h"

#include "rgw_object_expirer_core.h"
#include "rgw_sync.h"
#include "rgw_sync_counters.h"
#include "rgw_sync_trace.h"
#include "rgw_trim_datalog.h"
#include "rgw_trim_mdlog.h"
#include "rgw_data_sync.h"
#include "rgw_realm_watcher.h"
#include "rgw_reshard.h"
#include "rgw_cr_rados.h"
#include "topic_migration.h"

#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"
#include "services/svc_quota.h"
#include "services/svc_sync_modules.h"
#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_cache.h"
#include "services/svc_bucket.h"
#include "services/svc_mdlog.h"
#include "services/svc_bilog_rados.h"

#include "compressor/Compressor.h"

#include "rgw_d3n_datacache.h"

#include "salad/attachment/rados/metadata_projection_background.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/attachment/rados/rgw_catalog_mutation.h"
#include "salad/attachment/rados/rgw_metadata_outbox_hook.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/rgw_rados.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

namespace salad_op = rgw::salad::operation;
namespace salad_attachment = rgw::salad::attachment;

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace librados;

#define ldout_bitx(_bitx, _dpp, _level) if(_bitx) { ldpp_dout(_dpp, 0) << "BITX: "
#define ldout_bitx_c(_bitx, _ctx, _level) if(_bitx) { ldout(_ctx, 0) << "BITX: "
#define dendl_bitx                      dendl ; }

static string shadow_ns = "shadow";
static string default_bucket_index_pool_suffix = "rgw.buckets.index";
static string default_storage_extra_pool_suffix = "rgw.buckets.non-ec";

static RGWObjCategory main_category = RGWObjCategory::Main;
#define RGW_USAGE_OBJ_PREFIX "usage."

static int capture_salad_catalog_generation(
  const DoutPrefixProvider *dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone,
  const rgw_bucket& bucket,
  const bool catalog_enrolled,
  std::optional<std::uint64_t>& generation)
{
  const auto observed =
    salad_attachment::rados_catalog_generation_for_bucket(
      *dpp, y, rados, zone, bucket, catalog_enrolled);

  if (!observed) {
    return observed.error();
  }

  generation = *observed;

  return 0;
}

static int ensure_salad_catalog_generation(
  const DoutPrefixProvider *dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone,
  const RGWBucketInfo& bucket,
  bool& bound,
  std::optional<std::uint64_t>& generation)
{
  if (bound) {
    return 0;
  }

  const auto result = capture_salad_catalog_generation(
    dpp, y, rados, zone, bucket.bucket,
    bucket.salad_catalog_enrolled(), generation);

  if (result < 0) {
    return result;
  }

  bound = true;

  return 0;
}

static int capture_salad_catalog_binding(
  const DoutPrefixProvider *dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  std::optional<salad_op::catalog_operation_binding>& binding,
  rgw_rados_ref *observed_head)
{
  auto result = salad_attachment::catalog_binding_for_object(
    *dpp, y, rados, zone, bucket, object, observed_head);

  if (!result) {
    return result.error();
  }

  binding = std::move(*result);

  return 0;
}

static int ensure_salad_catalog_binding(
  const DoutPrefixProvider *dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  bool& bound,
  std::optional<salad_op::catalog_operation_binding>& binding,
  rgw_rados_ref *observed_head)
{
  if (bound) {
    return 0;
  }

  const auto result = capture_salad_catalog_binding(
    dpp, y, rados, zone, bucket, object, binding, observed_head);

  if (result < 0) {
    return result;
  }

  bound = true;
  return 0;
}

static auto rados_generation_of(
  const std::optional<
    salad_op::catalog_operation_binding>& binding) noexcept
  -> std::optional<std::uint64_t>
{
  using store_type = salad_op::rados_catalog_store;

  if (!binding ||
      !salad_op::names_catalog_store<store_type>(*binding)) {
    return std::nullopt;
  }

  return binding->generation.value;
}

static bool foundationdb_catalog_selected(
  const std::optional<
    salad_op::catalog_operation_binding>& binding) noexcept
{
  using store_type = salad_op::foundationdb_catalog_store;

  return binding && salad_op::names_catalog_store<store_type>(*binding);
}

template <typename ValueT, typename MakeValueT>
static int prepare_salad_metadata(
  const DoutPrefixProvider *dpp,
  std::optional<ValueT>& value,
  MakeValueT&& make_value) noexcept
try
{
  value = std::forward<MakeValueT>(make_value)();

  return 0;
}
catch (const std::exception& error)
{
  ldpp_dout(dpp, 0) << "ERROR: cannot prepare SALad metadata operation: "
                    << error.what() << dendl;

  return -EIO;
}
catch (...)
{
  ldpp_dout(dpp, 0) << "ERROR: cannot prepare SALad metadata operation"
                    << dendl;

  return -EIO;
}

// reads attribute as std::string
static inline void read_attr(std::map<std::string, bufferlist>& attrs,
			     const std::string& attr_name,
			     std::string& dest,
			     bool* found = nullptr) {
  auto i = attrs.find(attr_name);
  if (i != attrs.end()) {
    dest = rgw_bl_str(i->second);
  }
  if (found) *found = i != attrs.end();
}

// reads attribute as bufferlist
static inline void read_attr(std::map<std::string, bufferlist>& attrs,
			     const std::string& attr_name,
			     bufferlist& dest,
			     bool* found = nullptr) {
  auto i = attrs.find(attr_name);
  if (i != attrs.cend()) {
    dest = i->second; // copy
  }
  if (found) {
    *found = i != attrs.end();
  }
}

/**
 * Decode restore status and expiry date from an attrs map for the bucket index.
 * Tries primary first; if a key is missing and fallback is non-null, tries fallback.
 */
static void decode_restore_index_fields(
    const rgw::sal::Attrs& primary,
    const rgw::sal::Attrs* fallback,
    uint8_t& restore_status,
    ceph::real_time& restore_expiry_date)
{
  restore_status = 0;
  restore_expiry_date = {};

  bufferlist rs_bl;
  if (auto it = primary.find(RGW_ATTR_RESTORE_STATUS); it != primary.end()) {
    rs_bl = it->second;
  } else if (fallback) {
    if (auto it2 = fallback->find(RGW_ATTR_RESTORE_STATUS); it2 != fallback->end()) {
      rs_bl = it2->second;
    }
  }
  if (rs_bl.length()) {
    try {
      rgw::restore::RGWRestoreStatus rs;
      auto bl_iter = rs_bl.cbegin();
      decode(rs, bl_iter);
      restore_status = static_cast<uint8_t>(rs);
    } catch (buffer::error&) {}
  }

  bufferlist re_bl;
  if (auto it = primary.find(RGW_ATTR_RESTORE_EXPIRY_DATE); it != primary.end()) {
    re_bl = it->second;
  } else if (fallback) {
    if (auto it2 = fallback->find(RGW_ATTR_RESTORE_EXPIRY_DATE); it2 != fallback->end()) {
      re_bl = it2->second;
    }
  }
  if (re_bl.length()) {
    try {
      auto bl_iter = re_bl.cbegin();
      decode(restore_expiry_date, bl_iter);
    } catch (buffer::error&) {}
  }
}

rgw_raw_obj rgw_obj_select::get_raw_obj(RGWRados* store) const
{
  if (!is_raw) {
    rgw_raw_obj r;
    store->obj_to_raw(placement_rule, obj, &r);
    return r;
  }
  return raw_obj;
}

void RGWObjVersionTracker::prepare_op_for_read(ObjectReadOperation* op)
{
  obj_version* check_objv = version_for_check();

  if (check_objv) {
    cls_version_check(*op, *check_objv, VER_COND_EQ);
  }

  cls_version_read(*op, &read_version);
}

void RGWObjVersionTracker::prepare_read(neorados::ReadOp& op) {
  namespace version = neorados::cls::version;
  auto check_objv = version_for_check();

  if (check_objv) {
    op.exec(version::check(*check_objv, VER_COND_EQ));
  }

  op.exec(version::read(&read_version));
}

void RGWObjVersionTracker::prepare_write(neorados::WriteOp& op) {
  namespace version = neorados::cls::version;
  auto check_objv = version_for_check();
  auto modify_version = version_for_write();

  if (check_objv) {
    op.exec(version::check(*check_objv, VER_COND_EQ));
  }

  if (modify_version) {
    op.exec(version::set(*modify_version));
  } else {
    op.exec(version::inc());
  }
}

void RGWObjVersionTracker::prepare_op_for_write(ObjectWriteOperation *op)
{
  obj_version* check_objv = version_for_check();
  obj_version* modify_version = version_for_write();

  if (check_objv) {
    cls_version_check(*op, *check_objv, VER_COND_EQ);
  }

  if (modify_version) {
    cls_version_set(*op, *modify_version);
  } else {
    cls_version_inc(*op);
  }
}

void RGWObjVersionTracker::apply_write()
{
  const bool checked = (read_version.ver != 0);
  const bool incremented = (write_version.ver == 0);

  if (checked && incremented) {
    // apply cls_version_inc() so our next operation can recheck it
    ++read_version.ver;
  } else {
    read_version = write_version;
  }
  write_version = obj_version();
}

RGWObjStateManifest *RGWObjectCtx::get_state(const rgw_obj& obj) {
  RGWObjStateManifest *result;
  typename std::map<rgw_obj, RGWObjStateManifest>::iterator iter;
  lock.lock_shared();
  assert (!obj.empty());
  iter = objs_state.find(obj);
  if (iter != objs_state.end()) {
    result = &iter->second;
    lock.unlock_shared();
  } else {
    lock.unlock_shared();
    lock.lock();
    result = &objs_state[obj];
    lock.unlock();
  }
  return result;
}

void RGWObjectCtx::set_compressed(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.compressed = true;
}

void RGWObjectCtx::set_atomic(const rgw_obj& obj, bool atomic) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.is_atomic = atomic;
}
void RGWObjectCtx::set_prefetch_data(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.prefetch_data = true;
}

void RGWObjectCtx::invalidate(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  auto iter = objs_state.find(obj);
  if (iter == objs_state.end()) {
    return;
  }
  bool is_atomic = iter->second.state.is_atomic;
  bool prefetch_data = iter->second.state.prefetch_data;
  bool compressed = iter->second.state.compressed;

  objs_state.erase(iter);

  if (is_atomic || prefetch_data) {
    auto& sm = objs_state[obj];
    sm.state.is_atomic = is_atomic;
    sm.state.prefetch_data = prefetch_data;
    sm.state.compressed = compressed;
  }
}

class RGWMetaNotifierManager : public RGWCoroutinesManager {
  RGWRados* store;
  RGWHTTPManager http_manager;

public:
  RGWMetaNotifierManager(RGWRados *_driver) : RGWCoroutinesManager(_driver->ctx(), _driver->get_cr_registry()), store(_driver),
                                             http_manager(store->ctx(), completion_mgr) {
    http_manager.start();
  }

  int notify_all(const DoutPrefixProvider *dpp, map<rgw_zone_id, RGWRESTConn *>& conn_map, set<int>& shards) {
    rgw_http_param_pair pairs[] = { { "type", "metadata" },
                                    { "notify", NULL },
                                    { NULL, NULL } };

    list<RGWCoroutinesStack *> stacks;
    for (auto iter = conn_map.begin(); iter != conn_map.end(); ++iter) {
      RGWRESTConn *conn = iter->second;
      RGWCoroutinesStack *stack = new RGWCoroutinesStack(store->ctx(), this);
      stack->call(new RGWPostRESTResourceCR<set<int>, int>(store->ctx(), conn, &http_manager, "/admin/log", pairs, shards, NULL));

      stacks.push_back(stack);
    }
    return run(dpp, stacks);
  }
};

class RGWDataNotifierManager : public RGWCoroutinesManager {
  RGWRados* store;
  RGWHTTPManager http_manager;

public:
  RGWDataNotifierManager(RGWRados *_driver) : RGWCoroutinesManager(_driver->ctx(), _driver->get_cr_registry()), store(_driver),
                                             http_manager(store->ctx(), completion_mgr) {
    http_manager.start();
  }

  int notify_all(const DoutPrefixProvider *dpp, map<rgw_zone_id, RGWRESTConn *>& conn_map,
		bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& shards) {

    list<RGWCoroutinesStack *> stacks;
    const char *source_zone = store->svc.zone->get_zone_params().get_id().c_str();
    for (auto iter = conn_map.begin(); iter != conn_map.end(); ++iter) {
      RGWRESTConn *conn = iter->second;
      RGWCoroutinesStack *stack = new RGWCoroutinesStack(store->ctx(), this);
      stack->call(new RGWDataPostNotifyCR(store, http_manager, shards, source_zone, conn));
      stacks.push_back(stack);
    }

    return run(dpp, stacks);
  }
};

/* class RGWRadosThread */

void RGWRadosThread::start()
{
  worker = new Worker(cct, this);
  worker->create(thread_name.c_str());
}

void RGWRadosThread::stop()
{
  set_down_flag();
  stop_process();
  if (worker) {
    worker->signal();
    worker->join();
  }
  delete worker;
  worker = NULL;
}

void *RGWRadosThread::Worker::entry() {
  uint64_t msec = processor->interval_msec();
  auto interval = std::chrono::milliseconds(msec);

  do {
    auto start = ceph::real_clock::now();

    int r = processor->process(this);
    if (r < 0) {
      ldpp_dout(this, 0) << "ERROR: processor->process() returned error r=" << r << dendl;
    }

    if (processor->going_down())
      break;

    auto end = ceph::real_clock::now() - start;

    uint64_t cur_msec = processor->interval_msec();
    if (cur_msec != msec) { /* was it reconfigured? */
      msec = cur_msec;
      interval = std::chrono::milliseconds(msec);
    }

    if (cur_msec > 0) {
      if (interval <= end)
        continue; // next round

      auto wait_time = interval - end;
      wait_interval(wait_time);
    } else {
      wait();
    }
  } while (!processor->going_down());

  return NULL;
}

class RGWMetaNotifier : public RGWRadosThread {
  RGWMetaNotifierManager notify_mgr;
  RGWMetadataLog *const log;

  uint64_t interval_msec() override {
    return cct->_conf->rgw_md_notify_interval_msec;
  }
  void stop_process() override {
    notify_mgr.stop();
  }
public:
  RGWMetaNotifier(RGWRados *_driver, RGWMetadataLog* log)
    : RGWRadosThread(_driver, "meta-notifier"), notify_mgr(_driver), log(log) {}

  int process(const DoutPrefixProvider *dpp) override;
};

int RGWMetaNotifier::process(const DoutPrefixProvider *dpp)
{
  set<int> shards;

  log->read_clear_modified(shards);

  if (shards.empty()) {
    return 0;
  }

  for (set<int>::iterator iter = shards.begin(); iter != shards.end(); ++iter) {
    ldpp_dout(dpp, 20) << __func__ << "(): notifying mdlog change, shard_id=" << *iter << dendl;
  }

  notify_mgr.notify_all(dpp, store->svc.zone->get_zone_conn_map(), shards);

  return 0;
}

class RGWDataNotifier : public RGWRadosThread {
  RGWDataNotifierManager notify_mgr;
  bc::flat_set<rgw_data_notify_entry> entry;

  uint64_t interval_msec() override {
    return cct->_conf.get_val<int64_t>("rgw_data_notify_interval_msec");
  }
  void stop_process() override {
    notify_mgr.stop();
  }
public:
  RGWDataNotifier(RGWRados *_driver) : RGWRadosThread(_driver, "data-notifier"), notify_mgr(_driver) {}

  int process(const DoutPrefixProvider *dpp) override;
};

int RGWDataNotifier::process(const DoutPrefixProvider *dpp)
{
  auto data_log = store->svc.datalog_rados;
  if (!data_log) {
    return 0;
  }

  auto shards = data_log->read_clear_modified();

  if (shards.empty()) {
    return 0;
  }

  for (const auto& [shard_id, entries] : shards) {
    bc::flat_set<rgw_data_notify_entry>::iterator it;
    for (const auto& entry : entries) {
      ldpp_dout(dpp, 20) << __func__ << "(): notifying datalog change, shard_id="
        << shard_id << ":" << entry.gen << ":" << entry.key << dendl;
    }
  }

  notify_mgr.notify_all(dpp, store->svc.zone->get_zone_data_notify_to_map(), shards);

  return 0;
}

class RGWSyncProcessorThread : public RGWRadosThread {
public:
  RGWSyncProcessorThread(RGWRados *_driver, const string& thread_name = "radosgw") : RGWRadosThread(_driver, thread_name) {}
  RGWSyncProcessorThread(RGWRados *_driver) : RGWRadosThread(_driver) {}
  ~RGWSyncProcessorThread() override {}
  int init(const DoutPrefixProvider *dpp) override = 0 ;
  int process(const DoutPrefixProvider *dpp) override = 0;
};

class RGWMetaSyncProcessorThread : public RGWSyncProcessorThread
{
  RGWMetaSyncStatusManager sync;
  rgw::sal::ConfigStore *cfgstore{nullptr};

  uint64_t interval_msec() override {
    return 0; /* no interval associated, it'll run once until stopped */
  }
  void stop_process() override {
    sync.stop();
  }
public:
  RGWMetaSyncProcessorThread(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                             rgw::sal::ConfigStore *_cfgstore)
    : RGWSyncProcessorThread(_driver->getRados(), "meta-sync"), sync(_driver, async_rados), cfgstore(_cfgstore) {}

  void wakeup_sync_shards(set<int>& shard_ids) {
    for (set<int>::iterator iter = shard_ids.begin(); iter != shard_ids.end(); ++iter) {
      sync.wakeup(*iter);
    }
  }
  RGWMetaSyncStatusManager* get_manager() { return &sync; }

  int init(const DoutPrefixProvider *dpp) override {
    int ret = sync.init(dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: sync.init() returned " << ret << dendl;
      return ret;
    }
    return 0;
  }

  int process(const DoutPrefixProvider *dpp) override {
    sync.run(dpp, null_yield, cfgstore);
    return 0;
  }
};

class RGWDataSyncProcessorThread : public RGWSyncProcessorThread
{
  PerfCountersRef counters;
  RGWDataSyncStatusManager sync;
  bool initialized;
  rgw::sal::ConfigStore *cfgstore{nullptr};

  uint64_t interval_msec() override {
    if (initialized) {
      return 0; /* no interval associated, it'll run once until stopped */
    } else {
#define DATA_SYNC_INIT_WAIT_SEC 20
      return DATA_SYNC_INIT_WAIT_SEC * 1000;
    }
  }
  void stop_process() override {
    sync.stop();
  }
public:
  RGWDataSyncProcessorThread(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                             const RGWZone* source_zone, rgw::sal::ConfigStore *_cfgstore)
    : RGWSyncProcessorThread(_driver->getRados(), "data-sync"),
      counters(sync_counters::build(store->ctx(), std::string("data-sync-from-") + source_zone->name)),
      sync(_driver, async_rados, source_zone->id, counters.get()),
      initialized(false), cfgstore(_cfgstore) {}

  void wakeup_sync_shards(bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& entries) {
    for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter = entries.begin(); iter != entries.end(); ++iter) {
      sync.wakeup(iter->first, iter->second);
    }
  }

  RGWDataSyncStatusManager* get_manager() { return &sync; }

  int init(const DoutPrefixProvider *dpp) override {
    return 0;
  }

  int process(const DoutPrefixProvider *dpp) override {
    while (!initialized) {
      if (going_down()) {
        return 0;
      }
      int ret = sync.init(dpp);
      if (ret >= 0) {
        initialized = true;
        break;
      }
      /* we'll be back! */
      return 0;
    }
    sync.run(dpp, cfgstore);
    return 0;
  }
};

class RGWSyncLogTrimThread : public RGWSyncProcessorThread, DoutPrefixProvider
{
  RGWCoroutinesManager crs;
  rgw::sal::RadosStore* store;
  rgw::BucketTrimManager *bucket_trim;
  RGWHTTPManager http;
  const utime_t trim_interval;

  uint64_t interval_msec() override { return 0; }
  void stop_process() override { crs.stop(); }
public:
  RGWSyncLogTrimThread(rgw::sal::RadosStore* store, rgw::BucketTrimManager *bucket_trim,
                       int interval)
    : RGWSyncProcessorThread(store->getRados(), "sync-log-trim"),
      crs(store->ctx(), store->getRados()->get_cr_registry()), store(store),
      bucket_trim(bucket_trim),
      http(store->ctx(), crs.get_completion_mgr()),
      trim_interval(interval, 0)
  {}

  int init(const DoutPrefixProvider *dpp) override {
    return http.start();
  }
  int process(const DoutPrefixProvider *dpp) override {
    list<RGWCoroutinesStack*> stacks;
    auto metatrimcr = create_meta_log_trim_cr(this, static_cast<rgw::sal::RadosStore*>(store), &http,
					      cct->_conf->rgw_md_log_max_shards,
					      trim_interval);
    if (!metatrimcr) {
      ldpp_dout(dpp, -1) << "Bailing out of trim thread!" << dendl;
      return -EINVAL;
    }
    auto meta = new RGWCoroutinesStack(store->ctx(), &crs);
    meta->call(metatrimcr);

    stacks.push_back(meta);

    if (store->svc()->zone->sync_module_exports_data()) {
      auto data = new RGWCoroutinesStack(store->ctx(), &crs);
      data->call(create_data_log_trim_cr(dpp, static_cast<rgw::sal::RadosStore*>(store), &http,
                                         cct->_conf->rgw_data_log_num_shards,
                                         trim_interval));
      stacks.push_back(data);

      auto bucket = new RGWCoroutinesStack(store->ctx(), &crs);
      bucket->call(bucket_trim->create_bucket_trim_cr(&http));
      stacks.push_back(bucket);
    }

    crs.run(dpp, stacks);
    return 0;
  }

  // implements DoutPrefixProvider
  CephContext *get_cct() const override { return store->ctx(); }
  unsigned get_subsys() const override
  {
    return dout_subsys;
  }

  std::ostream& gen_prefix(std::ostream& out) const override
  {
    return out << "sync log trim: ";
  }

};

void RGWRados::wakeup_meta_sync_shards(set<int>& shard_ids)
{
  std::lock_guard l{meta_sync_thread_lock};
  if (meta_sync_processor_thread) {
    meta_sync_processor_thread->wakeup_sync_shards(shard_ids);
  }
}

void RGWRados::wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& entries)
{
  ldpp_dout(dpp, 20) << __func__ << ": source_zone=" << source_zone << ", entries=" << entries << dendl;
  for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter = entries.begin(); iter != entries.end(); ++iter) {
    ldpp_dout(dpp, 20) << __func__ << "(): updated shard=" << iter->first << dendl;
    bc::flat_set<rgw_data_notify_entry>& entries = iter->second;
    for (const auto& [key, gen] : entries) {
      ldpp_dout(dpp, 20) << __func__ << ": source_zone=" << source_zone << ", key=" << key
			 << ", gen=" << gen << dendl;
    }
  }

  std::lock_guard l{data_sync_thread_lock};
  auto iter = data_sync_processor_threads.find(source_zone);
  if (iter == data_sync_processor_threads.end()) {
    ldpp_dout(dpp, 10) << __func__ << ": couldn't find sync thread for zone " << source_zone << ", skipping async data sync processing" << dendl;
    return;
  }

  RGWDataSyncProcessorThread *thread = iter->second;
  ceph_assert(thread);
  thread->wakeup_sync_shards(entries);
}

RGWMetaSyncStatusManager* RGWRados::get_meta_sync_manager()
{
  std::lock_guard l{meta_sync_thread_lock};
  if (meta_sync_processor_thread) {
    return meta_sync_processor_thread->get_manager();
  }
  return nullptr;
}

RGWDataSyncStatusManager* RGWRados::get_data_sync_manager(const rgw_zone_id& source_zone)
{
  std::lock_guard l{data_sync_thread_lock};
  auto thread = data_sync_processor_threads.find(source_zone);
  if (thread == data_sync_processor_threads.end()) {
    return nullptr;
  }
  return thread->second->get_manager();
}

int RGWRados::get_required_alignment(const DoutPrefixProvider *dpp, const rgw_pool& pool, uint64_t *alignment)
{
  IoCtx ioctx;
  int r = open_pool_ctx(dpp, pool, ioctx, false, true);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_pool_ctx() returned " << r << dendl;
    return r;
  }

  bool req;
  r = ioctx.pool_requires_alignment2(&req);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: ioctx.pool_requires_alignment2() returned "
      << r << dendl;
    return r;
  }

  if (!req) {
    *alignment = 0;
    return 0;
  }

  uint64_t align;
  r = ioctx.pool_required_alignment2(&align);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: ioctx.pool_required_alignment2() returned "
      << r << dendl;
    return r;
  }
  if (align != 0) {
    ldpp_dout(dpp, 20) << "required alignment=" << align << dendl;
  }
  *alignment = align;
  return 0;
}

void RGWRados::get_max_aligned_size(uint64_t size, uint64_t alignment, uint64_t *max_size)
{
  if (alignment == 0) {
    *max_size = size;
    return;
  }

  if (size <= alignment) {
    *max_size = alignment;
    return;
  }

  *max_size = size - (size % alignment);
}

int RGWRados::get_max_chunk_size(const rgw_pool& pool, uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment)
{
  uint64_t alignment;
  int r = get_required_alignment(dpp, pool, &alignment);
  if (r < 0) {
    return r;
  }

  if (palignment) {
    *palignment = alignment;
  }

  uint64_t config_chunk_size = cct->_conf->rgw_max_chunk_size;

  get_max_aligned_size(config_chunk_size, alignment, max_chunk_size);

  ldpp_dout(dpp, 20) << "max_chunk_size=" << *max_chunk_size << dendl;

  return 0;
}

int RGWRados::get_max_chunk_size(const rgw_placement_rule& placement_rule, const rgw_obj& obj,
                                 uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment)
{
  rgw_pool pool;
  if (!get_obj_data_pool(placement_rule, obj, &pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get data pool for object " << obj << dendl;
    return -EIO;
  }
  return get_max_chunk_size(pool, max_chunk_size, dpp, palignment);
}

[[nodiscard]] int add_datalog_entry(const DoutPrefixProvider* dpp,
				    RGWDataChangesLog* datalog,
				    const RGWBucketInfo& bucket_info,
				    const std::string& hash_key,
				    uint32_t shard_id, optional_yield y)
{
  const auto& logs = bucket_info.layout.logs;
  if (logs.empty()) {
    return 0;
  }
  const auto& log = logs.back();
  int effective_shard;
  if (log.layout.type == rgw::BucketLogType::FIFO) {
    effective_shard = RGWSI_BucketIndex_RADOS::bucket_shard_index(
        hash_key, log.layout.fifo.num_shards);
  } else {
    effective_shard = shard_id;
  }
  int r = datalog->add_entry(dpp, bucket_info, log, effective_shard, y);
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed writing data log" << dendl;
  }
  // DataLog error *is* fatal so that if we fail to write to the
  // semaphore set we return an error.
  return r;
}

class RGWIndexCompletionManager;
static void obj_complete_cb(completion_t cb, void *arg) noexcept;

struct complete_op_data {
  ceph::mutex lock = ceph::make_mutex("complete_op_data");
  AioCompletion *rados_completion{nullptr};
  int manager_shard_id{-1};
  RGWIndexCompletionManager *manager{nullptr};
  rgw_obj obj;
  RGWModifyOp op;
  string tag;
  rgw_bucket_entry_ver ver;
  cls_rgw_obj_key key;
  rgw_bucket_dir_entry_meta dir_meta;
  list<cls_rgw_obj_key> remove_objs;
  bool log_op;
  uint16_t bilog_op;
  rgw_zone_set zones_trace;
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;

  bool stopped{false};
};

class RGWIndexCompletionManager {
  friend class RGWRados;
  friend void obj_complete_cb(completion_t cb, void *arg) noexcept;

  RGWRados* const store;
  const uint32_t num_shards;
  ceph::containers::tiny_vector<ceph::mutex> locks;
  std::vector<set<complete_op_data *>> completions;
  std::vector<complete_op_data *> retry_completions;

  std::condition_variable cond;
  std::mutex retry_completions_lock;
  std::size_t pending_callbacks{0};
  bool _stop{false};
  std::thread retry_thread;

  // used to distribute the completions and the locks they use across
  // their respective vectors; it will get incremented and can wrap
  // around back to 0 without issue
  std::atomic<uint32_t> cur_shard {0};

  void process();
  
  bool add_completion(complete_op_data *completion);

  void discard_completion(complete_op_data *completion)
  {
    {
      std::lock_guard completion_lock {completion->lock};
      std::lock_guard shard_lock {locks[completion->manager_shard_id]};
      completions[completion->manager_shard_id].erase(completion);
    }

    delete completion;
    finish_completion_callback();
  }

  void finish_completion_callback() noexcept
  {
    {
      std::lock_guard lock {retry_completions_lock};
      ceph_assert(0 < pending_callbacks);
      --pending_callbacks;
    }

    cond.notify_all();
  }
  
  void stop()
  {
    if (retry_thread.joinable()) {
      {
        std::lock_guard lock {retry_completions_lock};
        _stop = true;
      }

      cond.notify_all();
      retry_thread.join();
    }

    for (uint32_t i = 0; i < num_shards; ++i) {
      for (;;) {
        std::unique_lock shard_lock {locks[i]};

        if (std::empty(completions[i])) {
          break;
        }

        auto *const completion = *std::begin(completions[i]);
        std::unique_lock completion_lock {
          completion->lock, std::try_to_lock
        };

        if (!completion_lock.owns_lock()) {
          shard_lock.unlock();
          std::this_thread::yield();
          continue;
        }

        completion->stopped = true;
        completions[i].erase(completion);
      }
    }

    std::vector<complete_op_data *> abandoned_retries;
    {
      std::unique_lock lock {retry_completions_lock};
      cond.wait(lock, [this] { return 0 == pending_callbacks; });
      retry_completions.swap(abandoned_retries);
    }

    for (auto *completion : abandoned_retries) {
      delete completion;
    }

    completions.clear();
  }
  
  uint32_t next_shard() {
    return cur_shard++ % num_shards;
  }

public:
  RGWIndexCompletionManager(RGWRados *_driver) :
    store(_driver),
    num_shards(store->ctx()->_conf->rgw_thread_pool_size),
    locks{ceph::make_lock_container<ceph::mutex>(
      num_shards,
      [](const size_t i) {
        return ceph::make_mutex("RGWIndexCompletionManager::lock::" +
				std::to_string(i));
      })},
    completions(num_shards),
    retry_thread(&RGWIndexCompletionManager::process, this)
    {}

  ~RGWIndexCompletionManager() {
    stop();
  }

  bool create_completion(const rgw_obj& obj,
                         RGWModifyOp op, const string& tag,
                         rgw_bucket_entry_ver& ver,
                         const cls_rgw_obj_key& key,
                         const rgw_bucket_dir_entry_meta& dir_meta,
                         list<cls_rgw_obj_key> *remove_objs, bool log_op,
                         uint16_t bilog_op,
                         rgw_zone_set *zones_trace,
                         const rgw_cls_salad_outbox_entry* salad_outbox,
                         complete_op_data **result);

  bool handle_completion(completion_t cb, complete_op_data *arg);

  CephContext* ctx() {
    return store->ctx();
  }
};

static void obj_complete_cb(completion_t cb, void *arg) noexcept
{
  auto *const raw_completion = static_cast<complete_op_data *>(arg);
  auto *const manager = raw_completion->manager;
  const auto finish_callback = make_scope_guard([manager] {
    manager->finish_completion_callback();
  });
  auto completion = std::unique_ptr<complete_op_data> {raw_completion};

  try {
    std::lock_guard lock {completion->lock};

    if (!completion->stopped &&
        !manager->handle_completion(cb, completion.get())) {
      std::ignore = completion.release();
    }
  } catch (...) {
    // No exception may cross the C callback boundary. The ordinary failure
    // points occur after handle_completion() relinquishes set ownership:
  }
}

void RGWIndexCompletionManager::process()
{
  DoutPrefix dpp(store->ctx(), dout_subsys, "rgw index completion thread: ");
  for (;;) {
    std::vector<complete_op_data *> comps;

    {
      std::unique_lock l{retry_completions_lock};
      cond.wait(l, [this](){return _stop || !retry_completions.empty();});
      if (_stop) {
        return;
      }
      retry_completions.swap(comps);
    }

    for (auto c : comps) {
      std::unique_ptr<complete_op_data> up{c};
      // Wait until the callback has handed off sole ownership:
      {
        const std::scoped_lock callback_finished {c->lock};
      }

      ldpp_dout(&dpp, 20) << __func__ << "(): handling completion for key=" << c->key << dendl;

      RGWRados::BucketShard bs(store);
      RGWBucketInfo bucket_info;

      int r = bs.init(c->obj.bucket, c->obj, &bucket_info, &dpp, null_yield);
      if (r < 0) {
        ldpp_dout(&dpp, 0) << "ERROR: " << __func__ << "(): failed to initialize BucketShard, obj=" << c->obj << " r=" << r << dendl;
        /* not much to do */
        continue;
      }

      r = store->guard_reshard(&dpp, &bs, c->obj, bucket_info,
			     [&](RGWRados::BucketShard *bs) -> int {
			       const bool bitx = ctx()->_conf->rgw_bucket_index_transaction_instrumentation;
			       ldout_bitx(bitx, &dpp, 10) <<
				 "ENTERING " << __func__ << ": bucket-shard=" << bs <<
				 " obj=" << c->obj << " tag=" << c->tag <<
				 " op=" << c->op << ", remove_objs=" << c->remove_objs << dendl_bitx;
			       ldout_bitx(bitx, &dpp, 25) <<
				 "BACKTRACE: " << __func__ << ": " << ClibBackTrace(1) << dendl_bitx;

			       librados::ObjectWriteOperation o;
			       o.assert_exists();
			       cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
			       cls_rgw_bucket_complete_op(
				 o, c->op, c->tag, c->ver, c->key, c->dir_meta,
				 &c->remove_objs, c->log_op, c->bilog_op,
				 &c->zones_trace, c->obj.key.get_loc(),
				 c->salad_outbox ? &*c->salad_outbox : nullptr);
			       int ret = bs->bucket_obj.operate(&dpp, std::move(o), null_yield);
			       ldout_bitx(bitx, &dpp, 10) <<
				 "EXITING " << __func__ << ": ret=" << dendl_bitx;
			       return ret;
                             }, null_yield);
      if (r < 0) {
        ldpp_dout(&dpp, 0) << "ERROR: " << __func__ << "(): bucket index completion failed, obj=" << c->obj << " r=" << r << dendl;
        /* ignoring error, can't do anything about it */
        continue;
      }

      if (c->log_op) {
        /* this null_yield can stay for now since we're in our own
         * thread */
        std::ignore = add_datalog_entry(&dpp, store->svc.datalog_rados,
                                        bucket_info, c->obj.get_hash_object(),
                                        bs.shard_id, null_yield);
        /* if there is an error we can ignore it, as a) there's
         * nothing we can do and b) it's already logged in
         * add_datalog_entry */
      }
    }
  }
}

bool RGWIndexCompletionManager::create_completion(const rgw_obj& obj,
                                                  RGWModifyOp op, const string& tag,
                                                  rgw_bucket_entry_ver& ver,
                                                  const cls_rgw_obj_key& key,
                                                  const rgw_bucket_dir_entry_meta& dir_meta,
                                                  list<cls_rgw_obj_key> *remove_objs, bool log_op,
                                                  uint16_t bilog_op,
                                                  rgw_zone_set *zones_trace,
                                                  const rgw_cls_salad_outbox_entry* salad_outbox,
                                                  complete_op_data **result)
{
  auto entry = std::make_unique<complete_op_data>();

  const auto shard_id = next_shard();

  entry->manager_shard_id = shard_id;
  entry->manager = this;
  entry->obj = obj;
  entry->op = op;
  entry->tag = tag;
  entry->ver = ver;
  entry->key = key;
  entry->dir_meta = dir_meta;
  entry->log_op = log_op;
  entry->bilog_op = bilog_op;

  if (remove_objs) {
    entry->remove_objs = *remove_objs;
  }

  if (zones_trace) {
    entry->zones_trace = *zones_trace;
  } else {
    entry->zones_trace.insert(store->svc.zone->get_zone().id, obj.bucket.get_key());
  }
  if (salad_outbox) {
    entry->salad_outbox = *salad_outbox;
  }

  entry->rados_completion = librados::Rados::aio_create_completion(
    entry.get(), obj_complete_cb);

  {
    std::lock_guard retry_lock {retry_completions_lock};

    if (_stop) {
      entry->rados_completion->release();
      return false;
    }

    std::lock_guard shard_lock {locks[shard_id]};
    const auto inserted = completions[shard_id].insert(entry.get()).second;
    ceph_assert(inserted);
    ++pending_callbacks;
  }

  *result = entry.release();

  return true;
}

bool RGWIndexCompletionManager::add_completion(complete_op_data *completion) {
  {
    std::lock_guard l{retry_completions_lock};

    if (_stop) {
      return false;
    }

    retry_completions.push_back(completion);
  }

  cond.notify_all();

  return true;
}

bool RGWIndexCompletionManager::handle_completion(completion_t cb, complete_op_data *arg)
{
  const auto shard_id = arg->manager_shard_id;
  auto registered = false;

  {
    std::lock_guard l{locks[shard_id]};
    auto& comps = completions[shard_id];
    const auto iter = comps.find(arg);

    if (std::end(comps) != iter) {
      comps.erase(iter);
      registered = true;
    }
  }

  // Set ownership is relinquished before any operation which may throw:
  if (!registered) {
    ldout(arg->manager->ctx(), 0) << __func__
      << "(): cannot find completion for obj=" << arg->key << dendl;

    return true;
  }

  const auto r = rados_aio_get_return_value(cb);
  if (r != -ERR_BUSY_RESHARDING) {
    ldout(arg->manager->ctx(), 20) << __func__ << "(): completion " << 
      (r == 0 ? "ok" : "failed with " + to_string(r)) << 
      " for obj=" << arg->key << dendl;

    return true;
  }

  if (!add_completion(arg)) {
    return true;
  }

  return false;
}

void RGWRados::finalize()
{
  // Replacing a jthread requests stop and joins before RADOS teardown:
  salad_metadata_projection = std::jthread {};

  if (run_sync_thread) {
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread->set_down_flag();
    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      thread->set_down_flag();
    }
    if (sync_log_trimmer) {
      sync_log_trimmer->set_down_flag();
    }
  }

  /* Before joining any sync threads, drain outstanding requests &
   * mark the async_processor as going_down() */
  if (svc.async_processor) {
    svc.async_processor->stop();
  }

  if (run_sync_thread) {
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread->stop();

    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      thread->stop();
    }
    if (sync_log_trimmer) {
      sync_log_trimmer->stop();
    }
  }
  if (run_sync_thread) {
    // https://github.com/ceph/ceph/commit/9106e8ad3121a503bf49a7334367849756bd1291
    // coverity[missing_lock:SUPPRESS]
    delete meta_sync_processor_thread;
    meta_sync_processor_thread = NULL;
    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      delete thread;
    }
    data_sync_processor_threads.clear();
    delete sync_log_trimmer;
    sync_log_trimmer = nullptr;
    bucket_trim = boost::none;
  }
  if (meta_notifier) {
    meta_notifier->stop();
    delete meta_notifier;
  }
  if (data_notifier) {
    data_notifier->stop();
    delete data_notifier;
  }
  delete sync_tracer;
  
  if (use_restore_thread) {
    restore->stop_processor();
  }
  restore = NULL;

  delete lc;
  lc = NULL; 

  delete gc;
  gc = NULL;

  delete obj_expirer;
  obj_expirer = NULL;

  RGWQuotaHandler::free_handler(quota_handler);
  if (cr_registry) {
    cr_registry->put();
  }

  if (run_bucket_logging_thread) {
    rgw::bucketlogging::shutdown();
  }

  delete index_completion_manager;
  index_completion_manager = nullptr;

  svc.shutdown();

  delete binfo_cache;
  delete obj_tombstone_cache;
  delete topic_cache;
  if (d3n_data_cache)
    delete d3n_data_cache;

  if (reshard_wait.get()) {
    reshard_wait->stop();
    reshard_wait.reset();
  }

  if (run_reshard_thread) {
    reshard->stop_processor();
  }
  delete reshard;

  if (run_notification_thread) {
    rgw::notify::shutdown();
    v1_topic_migration.stop();
  }

}

/** 
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
int RGWRados::init_rados()
{
  int ret = 0;

  ret = rados.init_with_context(cct);
  if (ret < 0) {
    return ret;
  }
  ret = rados.connect();
  if (ret < 0) {
    return ret;
  }

  // Connecting may load monitor configuration; freeze the startup policy afterwards:
  salad_metadata_journal = cct->_conf.get_val<bool>("rgw_salad_metadata_journal");

  auto crs = std::unique_ptr<RGWCoroutinesManagerRegistry>{
    new RGWCoroutinesManagerRegistry(cct)};
  ret = crs->hook_to_admin_command("cr dump");
  if (ret < 0) {
    return ret;
  }

  cr_registry = crs.release();

  if (use_datacache) {
    d3n_data_cache = new D3nDataCache();
    d3n_data_cache->init(cct);
  }

  return ret;
}

int RGWRados::register_to_service_map(const DoutPrefixProvider *dpp, const string& daemon_type, const map<string, string>& meta)
{
  string name = cct->_conf->name.get_id();
  if (name.compare(0, 4, "rgw.") == 0) {
    name = name.substr(4);
  }
  map<string,string> metadata = meta;
  metadata["num_handles"] = "1"s;
  metadata["zonegroup_id"] = svc.zone->get_zonegroup().get_id();
  metadata["zonegroup_name"] = svc.zone->get_zonegroup().get_name();
  metadata["zone_name"] = svc.zone->zone_name();
  metadata["zone_id"] = svc.zone->zone_id().id;
  metadata["realm_name"] = svc.zone->get_realm().get_name();
  metadata["realm_id"] = svc.zone->get_realm().get_id();
  metadata["id"] = name;
  auto service_unique_id = cct->_conf.get_val<std::string>("service_unique_id");
  if (!service_unique_id.empty()) {
    metadata["service_unique_id"] = std::move(service_unique_id);
  }
  int ret = rados.service_daemon_register(
    daemon_type,
    stringify(rados.get_instance_id()),
    metadata);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: service_daemon_register() returned ret=" << ret << ": " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  return 0;
}

int RGWRados::update_service_map(const DoutPrefixProvider *dpp, std::map<std::string, std::string>&& status)
{
  int ret = rados.service_daemon_update_status(std::move(status));
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: service_daemon_update_status() returned ret=" << ret << ": " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  return 0;
}

/**
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
int RGWRados::init_complete(const DoutPrefixProvider *dpp, optional_yield y,
                            rgw::sal::ConfigStore *cfgstore,
                            const bool background_tasks)
{
  int ret;

  /*
   * create sync module instance even if we don't run sync thread, might need it for radosgw-admin
   */
  sync_module = svc.sync_modules->get_sync_module();

  ret = open_root_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_gc_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_lc_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_restore_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_restore_pool_neo_ctx(dpp);
  if (ret < 0)
    return ret;
  
  ret = open_objexp_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_reshard_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_notif_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_logging_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_vector_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  pools_initialized = true;

  index_completion_manager = new RGWIndexCompletionManager(this);

  if (use_gc) {
    gc = new RGWGC();
    gc->initialize(cct, this, y);
  } else {
    ldpp_dout(dpp, 5) << "note: GC not initialized" << dendl;
  }

  obj_expirer = new RGWObjectExpirer(*this);

  if (use_gc_thread && use_gc) {
    gc->start_processor();
    obj_expirer->start_processor();
  }

  auto& current_period = svc.zone->get_current_period();
  auto& zonegroup = svc.zone->get_zonegroup();
  auto& zone_params = svc.zone->get_zone_params();
  auto& zone = svc.zone->get_zone();

  binfo_cache = new RGWChainedCacheImpl<bucket_info_entry>;
  binfo_cache->init(svc.cache);

  topic_cache = new RGWChainedCacheImpl<pubsub_bucket_topics_entry>;
  topic_cache->init(svc.cache);

  lc = new RGWLC();
  lc->initialize(cct, this->driver);

  restore = make_unique<rgw::restore::Restore>();
  ret = restore->initialize(cct, this->driver, this);

  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize restore thread" << dendl;
    return ret;
  }

  quota_handler = RGWQuotaHandler::generate_handler(
      this->driver, quota_threads, rgw::salad::bind_owner_buckets(*this));

  bucket_index_max_shards = (cct->_conf->rgw_override_bucket_index_max_shards ? cct->_conf->rgw_override_bucket_index_max_shards :
                             zone.bucket_index_max_shards);
  if (bucket_index_max_shards > get_max_bucket_shards()) {
    bucket_index_max_shards = get_max_bucket_shards();
    ldpp_dout(dpp, 1) << __func__ << " bucket index max shards is too large, reset to value: "
      << get_max_bucket_shards() << dendl;
  }
  ldpp_dout(dpp, 20) << __func__ << " bucket index max shards: " << bucket_index_max_shards << dendl;

  bool need_tombstone_cache = !svc.zone->get_zone_data_notify_to_map().empty(); /* have zones syncing from us */

  if (need_tombstone_cache) {
    obj_tombstone_cache = new tombstone_cache_t(cct->_conf->rgw_obj_tombstone_cache_size);
  }

  reshard_wait = std::make_shared<RGWReshardWait>();

  reshard = new RGWReshard(this->driver);

  // disable reshard thread based on zone/zonegroup support
  run_reshard_thread = run_reshard_thread && svc.zone->can_reshard();

  /* no point of running sync thread if we don't have a master zone configured
    or there is no rest_master_conn */
  if (!svc.zone->need_to_sync()) {
    run_sync_thread = false;
  }

  if (svc.zone->is_meta_master()) {
    auto md_log = svc.mdlog->get_log(current_period.get_id());
    meta_notifier = new RGWMetaNotifier(this, md_log);
    meta_notifier->start();
  }

  /* init it anyway, might run sync through radosgw-admin explicitly */
  sync_tracer = new RGWSyncTraceManager(cct, cct->_conf->rgw_sync_trace_history_size);
  sync_tracer->init(this);
  ret = sync_tracer->hook_to_admin_command();
  if (ret < 0) {
    return ret;
  }

  if (run_sync_thread) {
    for (const auto &pt: zonegroup.placement_targets) {
      if (zone_params.placement_pools.find(pt.second.name)
          == zone_params.placement_pools.end()){
        ldpp_dout(dpp, 0) << "WARNING: This zone does not contain the placement target "
                      << pt.second.name << " present in zonegroup" << dendl;
      }
    }
    auto async_processor = svc.async_processor;
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread = new RGWMetaSyncProcessorThread(this->driver, async_processor, cfgstore);
    ret = meta_sync_processor_thread->init(dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize meta sync thread" << dendl;
      return ret;
    }
    meta_sync_processor_thread->start();

    // configure the bucket trim manager
    rgw::BucketTrimConfig config;
    rgw::configure_bucket_trim(cct, config);

    bucket_trim.emplace(this->driver, config);
    ret = bucket_trim->init();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start bucket trim manager" << dendl;
      return ret;
    }
    svc.datalog_rados->set_observer(&*bucket_trim);

    std::lock_guard dl{data_sync_thread_lock};
    for (auto source_zone : svc.zone->get_data_sync_source_zones()) {
      ldpp_dout(dpp, 5) << "starting data sync thread for zone " << source_zone->name << dendl;
      auto *thread = new RGWDataSyncProcessorThread(this->driver, svc.async_processor, source_zone, cfgstore);
      ret = thread->init(dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to initialize data sync thread" << dendl;
        return ret;
      }
      thread->start();
      data_sync_processor_threads[rgw_zone_id(source_zone->id)] = thread;
    }
    auto interval = cct->_conf->rgw_sync_log_trim_interval;
    if (interval > 0) {
      sync_log_trimmer = new RGWSyncLogTrimThread(this->driver, &*bucket_trim, interval);
      ret = sync_log_trimmer->init(dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to initialize sync log trim thread" << dendl;
        return ret;
      }
      sync_log_trimmer->start();
    }
  }
  if (cct->_conf->rgw_data_notify_interval_msec) {
    data_notifier = new RGWDataNotifier(this);
    data_notifier->start();
  }

  if (use_lc_thread)
    lc->start_processor();

  if (use_restore_thread)
    restore->start_processor();

  if (run_reshard_thread)  {
    reshard->start_processor();
  }

  if (run_bucket_logging_thread) {
    if (!rgw::bucketlogging::init(dpp, this->driver, *svc.site)) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize bucket logging manager" << dendl;
    }
      ldpp_dout(dpp, 0) << "INFO: initialized bucket logging manager" << dendl;
  }
  if (run_notification_thread) {
    if (!rgw::notify::init(dpp, driver, *svc.site)) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize notification manager" << dendl;
    }

    using namespace rgw;
    if (svc.site->is_meta_master() &&
        all_zonegroups_support(*svc.site, zone_features::notification_v2)) {
      boost::asio::spawn(v1_topic_migration, [this] (boost::asio::yield_context yield) {
            DoutPrefix dpp{cct, dout_subsys, "v1 topic migration: "};
            rgwrados::topic_migration::migrate(&dpp, driver, v1_topic_migration, yield);
          }, [] (std::exception_ptr eptr) {
            if (eptr) std::rethrow_exception(eptr);
          });
      // TODO: we run this on a separate thread so shutdown can cancel it with
      // v1_topic_migration.stop(), but we could run it on the global thread
      // pool and cancel spawn() with a cancellation_signal instead
      v1_topic_migration.start(1);
    }
  }

  if (dpp) {
    salad_metadata_projection =
      salad_attachment::start_metadata_projection_background(
        *this, *dpp, background_tasks, salad_metadata_projection_running);
  }

  return ret;
}

int RGWRados::init_svc(bool raw, const DoutPrefixProvider *dpp,
           bool background_tasks, // Ignored when `raw`
           const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore)
{
  if (raw) {
    return svc.init_raw(cct, driver, use_cache, null_yield, dpp, site, cfgstore);
  }

  return svc.init(cct, driver, use_cache, run_sync_thread, background_tasks, null_yield, dpp, site, cfgstore);
}

/** 
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
int RGWRados::init_begin(CephContext* _cct, const DoutPrefixProvider *dpp,
			 bool background_tasks,
       const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore)
{
  set_context(_cct);
  auto ret = init_rados();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize librados (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  ret = init_svc(false, dpp, background_tasks, site, cfgstore);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to init services (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  ret = ctl.init(&svc, driver, *get_rados_handle(), dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to init ctls (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  host_id = svc.zone_utils->gen_host_id();

  return 0;
}

/**
 * Open the pool used as root for this gateway
 * Returns: 0 on success, -ERR# otherwise.
 */
int RGWRados::open_root_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().domain_root, root_pool_ctx, true, true);
}

int RGWRados::open_gc_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().gc_pool, gc_pool_ctx, true, true);
}

int RGWRados::open_lc_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().lc_pool, lc_pool_ctx, true, true);
}

int RGWRados::open_restore_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().restore_pool, restore_pool_ctx, true, true);
}

int RGWRados::open_restore_pool_neo_ctx(const DoutPrefixProvider *dpp)
{
  maybe_warn_about_blocking(dpp);
  try {
    restore_pool_neo_ctx = rgw::init_iocontext(dpp, driver->get_neorados(),
		                       svc.zone->get_zone_params().restore_pool,
				       rgw::create, ceph::async::use_blocked);

  } catch (const boost::system::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ": Failed to initialized ioctx: "
	   	       << e.what()
	      	       << ", for restore pool" << dendl;
    return ceph::from_error_code(e.code());
  }
  return 0;
}


int RGWRados::open_objexp_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, objexp_pool_ctx, true, true);
}

int RGWRados::open_reshard_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().reshard_pool, reshard_pool_ctx, true, true);
}

int RGWRados::open_notif_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().notif_pool, notif_pool_ctx, true, true);
}

int RGWRados::open_logging_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().bucket_logging_pool, logging_pool_ctx, true, true);
}

int RGWRados::open_pool_ctx(const DoutPrefixProvider *dpp, const rgw_pool& pool, librados::IoCtx& io_ctx,
			    bool mostly_omap, bool bulk)
{
  constexpr bool create = true; // create the pool if it doesn't exist
  return rgw_init_ioctx(dpp, get_rados_handle(), pool, io_ctx, create, mostly_omap, bulk);
}

int RGWRados::open_vector_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().vector_pool, vector_pool_ctx, true, true);
}

/**** logs ****/

struct log_list_state {
  string prefix;
  librados::IoCtx io_ctx;
  librados::NObjectIterator obit;
};

int RGWRados::log_list_init(const DoutPrefixProvider *dpp, const string& prefix, RGWAccessHandle *handle)
{
  log_list_state *state = new log_list_state;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, state->io_ctx);
  if (r < 0) {
    delete state;
    return r;
  }
  try {
    state->prefix = prefix;
    state->obit = state->io_ctx.nobjects_begin();
    *handle = (RGWAccessHandle)state;
    return 0;
  } catch (const std::system_error& e) {
    r = -e.code().value();
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

int RGWRados::log_list_next(RGWAccessHandle handle, string *name)
{
  log_list_state *state = static_cast<log_list_state *>(handle);
  while (true) {
    if (state->obit == state->io_ctx.nobjects_end()) {
      delete state;
      return -ENOENT;
    }
    if (state->prefix.length() &&
	state->obit->get_oid().find(state->prefix) != 0) {
      state->obit++;
      continue;
    }
    *name = state->obit->get_oid();
    state->obit++;
    break;
  }
  return 0;
}

int RGWRados::log_remove(const DoutPrefixProvider *dpp, const string& name)
{
  librados::IoCtx io_ctx;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, io_ctx);
  if (r < 0)
    return r;
  return io_ctx.remove(name);
}

struct log_show_state {
  librados::IoCtx io_ctx;
  bufferlist bl;
  bufferlist::const_iterator p;
  string name;
  uint64_t pos;
  bool eof;
  log_show_state() : pos(0), eof(false) {}
};

int RGWRados::log_show_init(const DoutPrefixProvider *dpp, const string& name, RGWAccessHandle *handle)
{
  log_show_state *state = new log_show_state;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, state->io_ctx);
  if (r < 0) {
    delete state;
    return r;
  }
  state->name = name;
  *handle = (RGWAccessHandle)state;
  return 0;
}

int RGWRados::log_show_next(const DoutPrefixProvider *dpp, RGWAccessHandle handle, rgw_log_entry *entry)
{
  log_show_state *state = static_cast<log_show_state *>(handle);
  off_t off = state->p.get_off();

  ldpp_dout(dpp, 10) << "log_show_next pos " << state->pos << " bl " << state->bl.length()
	   << " off " << off
	   << " eof " << (int)state->eof
	   << dendl;
  // read some?
  unsigned chunk = 1024*1024;
  if ((state->bl.length() - off) < chunk/2 && !state->eof) {
    bufferlist more;
    int r = state->io_ctx.read(state->name, more, chunk, state->pos);
    if (r < 0)
      return r;
    state->pos += r;
    bufferlist old;
    try {
      old.substr_of(state->bl, off, state->bl.length() - off);
    } catch (buffer::error& err) {
      return -EINVAL;
    }
    state->bl = std::move(old);
    state->bl.claim_append(more);
    state->p = state->bl.cbegin();
    if ((unsigned)r < chunk)
      state->eof = true;
    ldpp_dout(dpp, 10) << " read " << r << dendl;
  }

  if (state->p.end())
    return 0;  // end of file
  try {
    decode(*entry, state->p);
  }
  catch (const buffer::error &e) {
    return -EINVAL;
  }
  return 1;
}

/**
 * usage_log_hash: get usage log key hash, based on name and index
 *
 * Get the usage object name. Since a user may have more than 1
 * object holding that info (multiple shards), we use index to
 * specify that shard number. Once index exceeds max shards it
 * wraps.
 * If name is not being set, results for all users will be returned
 * and index will wrap only after total shards number.
 *
 * @param cct [in] ceph context
 * @param name [in] user name
 * @param hash [out] hash value
 * @param index [in] shard index number 
 */
static void usage_log_hash(CephContext *cct, const string& name, string& hash, uint32_t index)
{
  uint32_t val = index;

  if (!name.empty()) {
    int max_user_shards = cct->_conf->rgw_usage_max_user_shards;
    val %= max_user_shards;
    val += ceph_str_hash_linux(name.c_str(), name.size());
  }
  char buf[17];
  int max_shards = cct->_conf->rgw_usage_max_shards;
  snprintf(buf, sizeof(buf), RGW_USAGE_OBJ_PREFIX "%u", (unsigned)(val % max_shards));
  hash = buf;
}

int RGWRados::log_usage(const DoutPrefixProvider *dpp, map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y)
{
  uint32_t index = 0;

  map<string, rgw_usage_log_info> log_objs;

  string hash;
  string last_user;

  /* restructure usage map, zone by object hash */
  map<rgw_user_bucket, RGWUsageBatch>::iterator iter;
  for (iter = usage_info.begin(); iter != usage_info.end(); ++iter) {
    const rgw_user_bucket& ub = iter->first;
    RGWUsageBatch& info = iter->second;

    if (ub.user.empty()) {
      ldpp_dout(dpp, 0) << "WARNING: RGWRados::log_usage(): user name empty (bucket=" << ub.bucket << "), skipping" << dendl;
      continue;
    }

    if (ub.user != last_user) {
      /* index *should* be random, but why waste extra cycles
         in most cases max user shards is not going to exceed 1,
         so just incrementing it */
      usage_log_hash(cct, ub.user, hash, index++);
    }
    last_user = ub.user;
    vector<rgw_usage_log_entry>& v = log_objs[hash].entries;

    for (auto miter = info.m.begin(); miter != info.m.end(); ++miter) {
      v.push_back(miter->second);
    }
  }

  map<string, rgw_usage_log_info>::iterator liter;

  for (liter = log_objs.begin(); liter != log_objs.end(); ++liter) {
    int r = cls_obj_usage_log_add(dpp, liter->first, liter->second, y);
    if (r < 0)
      return r;
  }
  return 0;
}

int RGWRados::read_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const string& bucket_name, uint64_t start_epoch, uint64_t end_epoch,
                         uint32_t max_entries, bool *is_truncated, RGWUsageIter& usage_iter, map<rgw_user_bucket,
			 rgw_usage_log_entry>& usage)
{
  uint32_t num = max_entries;
  string hash, first_hash;
  string user_str = user.to_str();
  usage_log_hash(cct, user_str, first_hash, 0);

  if (usage_iter.index) {
    usage_log_hash(cct, user_str, hash, usage_iter.index);
  } else {
    hash = first_hash;
  }

  usage.clear();

  do {
    map<rgw_user_bucket, rgw_usage_log_entry> ret_usage;
    map<rgw_user_bucket, rgw_usage_log_entry>::iterator iter;

    int ret =  cls_obj_usage_log_read(dpp, hash, user_str, bucket_name, start_epoch, end_epoch, num,
                                    usage_iter.read_iter, ret_usage, is_truncated);
    if (ret == -ENOENT)
      goto next;

    if (ret < 0)
      return ret;

    num -= ret_usage.size();

    for (iter = ret_usage.begin(); iter != ret_usage.end(); ++iter) {
      usage[iter->first].aggregate(iter->second);
    }

next:
    if (!*is_truncated) {
      usage_iter.read_iter.clear();
      usage_log_hash(cct, user_str, hash, ++usage_iter.index);
    }
  } while (num && !*is_truncated && hash != first_hash);
  return 0;
}

int RGWRados::trim_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const string& bucket_name, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  uint32_t index = 0;
  string hash, first_hash;
  string user_str = user.to_str();
  usage_log_hash(cct, user_str, first_hash, index);

  hash = first_hash;
  do {
    int ret =  cls_obj_usage_log_trim(dpp, hash, user_str, bucket_name, start_epoch, end_epoch, y);

    if (ret < 0 && ret != -ENOENT)
      return ret;

    usage_log_hash(cct, user_str, hash, ++index);
  } while (hash != first_hash);

  return 0;
}


int RGWRados::clear_usage(const DoutPrefixProvider *dpp, optional_yield y)
{
  auto max_shards = cct->_conf->rgw_usage_max_shards;
  int ret=0;
  for (unsigned i=0; i < max_shards; i++){
    string oid = RGW_USAGE_OBJ_PREFIX + to_string(i);
    ret = cls_obj_usage_log_clear(dpp, oid, y);
    if (ret < 0){
      ldpp_dout(dpp,0) << "usage clear on oid="<< oid << "failed with ret=" << ret << dendl;
      return ret;
    }
  }
  return ret;
}

int RGWRados::decode_policy(const DoutPrefixProvider *dpp,
			    ceph::buffer::list& bl,
			    ACLOwner *owner)
{
  auto i = bl.cbegin();
  RGWAccessControlPolicy policy;
  try {
    policy.decode_owner(i);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }
  *owner = policy.get_owner();
  return 0;
}

int RGWRados::Bucket::update_bucket_id(const string& new_bucket_id, const DoutPrefixProvider *dpp, optional_yield y)
{
  rgw_bucket bucket = bucket_info.bucket;
  bucket.update_bucket_id(new_bucket_id);

  bucket_info.objv_tracker.clear();
  int ret = store->get_bucket_instance_info(bucket, bucket_info, nullptr, nullptr, y, dpp);
  if (ret < 0) {
    return ret;
  }

  return 0;
}


/**
 * Get ordered listing of the objects in a bucket.
 *
 * max_p: maximum number of results to return
 * bucket: bucket to list contents of
 * prefix: only return results that match this prefix
 * delim: do not include results that match this string.
 *     Any skipped results will have the matching portion of their name
 *     inserted in common_prefixes with a "true" mark.
 * marker: if filled in, begin the listing with this object.
 * end_marker: if filled in, end the listing with this object.
 * result: the objects are put in here.
 * common_prefixes: if delim is filled in, any matching prefixes are
 * placed here.
 * is_truncated: if number of objects in the bucket is bigger than
 * max, then truncated.
 */
int RGWRados::Bucket::List::list_objects_ordered(
  const DoutPrefixProvider *dpp,
  int64_t max_p,
  std::vector<rgw_bucket_dir_entry> *result,
  std::map<std::string, bool> *common_prefixes,
  bool *is_truncated,
  optional_yield y)
{
  CephContext *cct = store->ctx();
  const auto& current_index = bucket_info.layout.current_index;

  int count = 0;
  bool truncated = true;
  bool cls_filtered = false;
  const int64_t max = // protect against memory issues and negative vals
    std::min(bucket_list_objects_absolute_max, std::max(int64_t(0), max_p));
  int read_ahead = std::max(cct->_conf->rgw_list_bucket_min_readahead, max);

  result->clear();

  // use a local marker; either the marker will have a previous entry
  // or it will be empty; either way it's OK to copy
  rgw_obj_key marker_obj(params.marker.name,
			 params.marker.instance,
			 params.ns.empty() ? params.marker.ns : params.ns);
  rgw_obj_index_key cur_marker;
  marker_obj.get_index_key(&cur_marker);

  rgw_obj_key end_marker_obj(params.end_marker.name,
			     params.end_marker.instance,
			     params.ns.empty() ? params.end_marker.ns : params.ns);
  rgw_obj_index_key cur_end_marker;
  end_marker_obj.get_index_key(&cur_end_marker);
  const bool cur_end_marker_valid = !params.end_marker.empty();

  rgw_obj_key prefix_obj(params.prefix);
  prefix_obj.set_ns(params.ns);
  std::string cur_prefix = prefix_obj.get_index_key_name();
  std::string after_delim_s; /* needed in !params.delim.empty() AND later */
  // Custom filters need real index rows before delimiter grouping. CLS
  // common-prefix rows no longer carry the names/metadata they require.
  const std::string no_delimiter;
  const auto& cls_delimiter = params.access_list_filter ? no_delimiter : params.delim;

  // Delimiter ranges refer to the accepted logical name. A multipart upload
  // id/metadata suffix must not make a marker skip other uploads of that key.
  const auto delimiter_index_name = [&](const rgw_obj_index_key& key) {
    if (!params.access_list_filter || key.empty()) {
      return key.name;
    }
    rgw_obj_key logical {key};
    std::string filtered;
    if (!params.access_list_filter(logical.name, filtered)) {
      return std::string {};
    }
    logical.name = std::move(filtered);
    return logical.get_index_key_name();
  };

  if (!params.delim.empty()) {
    after_delim_s = cls_rgw_after_delim(params.delim);
    /* if marker points at a common prefix, fast forward it into its
     * upper bound string */
    const auto marker_name = std::empty(params.after_key)
      ? delimiter_index_name(cur_marker)
      : rgw_obj_key {std::string {params.after_key}, {}, params.ns}.get_index_key_name();
    int delim_pos = marker_name.find(params.delim, cur_prefix.size());
    if (delim_pos >= 0) {
      string s = marker_name.substr(0, delim_pos);
      s.append(after_delim_s);
      cur_marker = s;
    }
  }

  // we'll stop after this many attempts as long we return at least
  // one entry; but we will also go beyond this number of attempts
  // until we return at least one entry
  constexpr uint16_t SOFT_MAX_ATTEMPTS = 8;

  rgw_obj_index_key prev_marker;
  for (uint16_t attempt = 1; /* empty */; ++attempt) {
    ldpp_dout(dpp, 20) << __func__ <<
      ": starting attempt " << attempt << dendl;

    if (attempt > 1 && prev_marker == cur_marker) {
      // we've failed to make forward progress
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" marker failed to make forward progress; attempt=" << attempt <<
	", prev_marker=" << prev_marker <<
	", cur_marker=" << cur_marker << dendl;
      break;
    }
    prev_marker = cur_marker;

    ent_map_t ent_map;
    int r = store->cls_bucket_list_ordered(dpp,
                                           bucket_info,
                                           current_index,
                                           shard_id,
					   cur_marker,
					   cur_prefix,
                                           cls_delimiter,
					   read_ahead + 1 - count,
					   params.list_versions,
					   attempt,
					   ent_map,
					   &truncated,
					   &cls_filtered,
					   &cur_marker,
                                           y,
					   params.force_check_filter,
                                           salad_catalog_generation);
    if (r < 0) {
      return r;
    }

    if (params.access_list_filter) {
      cls_filtered = false;
    }

    for (auto eiter = ent_map.begin(); eiter != ent_map.end(); ++eiter) {
      rgw_bucket_dir_entry& entry = eiter->second;
      const auto& index_key = entry.key;
      rgw_obj_key obj;

      ldpp_dout(dpp, 20) << __func__ <<
	": considering entry " << entry.key << dendl;

      // Unescaped names already are public names; decode only the native namespace/escape form:
      const bool encoded_name = index_key.name.starts_with('_');
      if (encoded_name && !rgw_obj_key::parse_raw_oid(index_key.name, &obj)) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " could not parse object name: " << index_key.name << dendl;
        continue;
      }

      bool matched_ns = (obj.ns == params.ns);
      if (!params.list_versions && !entry.is_visible()) {
        ldpp_dout(dpp, 10) << __func__ <<
	  ": skipping not visible entry \"" << entry.key << "\"" << dendl;
        continue;
      }

      if (params.enforce_ns && !matched_ns) {
        if (!params.ns.empty()) {
          /* we've iterated past the namespace we're searching -- done now */
          truncated = false;
	  ldpp_dout(dpp, 10) << __func__ <<
	    ": finished due to getting past requested namespace \"" <<
	    params.ns << "\"" << dendl;
          goto done;
        } else if (!obj.ns.empty()) {
	  // We're in the namespace range and we're enforcing an empty
	  // namespace, therefore we can skip past a congtiguous chunk
	  // of namespaced entries. Namespaces are demarcated in the
	  // index key by underscores before and after the namespace
	  // name (e.g., "_somenamespace_somekey"). Also, regular
	  // entries might begin with an underscore, in which case
	  // they're escaped with another underscore (e.g., "_foobar"
	  // is encoded as "__foobar"). We also have to account for
	  // the fact that in lexical ordering there are characters
	  // both before underscore (e.g., uppercase letters) and
	  // after (e.g., lowercase letters). So that means there can
	  // be five distinct and meaningful regions in the lexical
	  // ordering of entries, which we'll use examples to help
	  // illustrate:

	  // 1. FOOBAR (regular pre-underscore)
	  // 2. _BAZ_foobar (namespaced, with namespace pre-underscore)
	  // 3. __foobar (regular with escaped underscore)
	  // 4. _baz_foobar (namespaced, with namespace post-underscore)
	  // 5. foobar (regular, post-underscore)

	  // So if we're skipping namespaces and recognize we're in
	  // region 2, we must skip to region 3. And if we recognize
	  // we're in region 4, we skip to region 5.
	  rgw_obj_index_key potential_marker;
	  if (obj.ns[0] < '_') {
	    // We're in region 2, so need to skip to region 3. The
	    // caret (^) is the ASCII character that preceeds
	    // underscore, so we'll set the marker to the
	    // caret/circumflex followed by 0xFF, so the key after can
	    // be in the double underscore range.
	    potential_marker = rgw_obj_index_key("_^\xFF");
	  } else {
	    // we're passed the escaped underscore region (i.e.,
	    // starting with two underscores), so we can skip past the
	    // underscore region
	    potential_marker = rgw_obj_index_key("_\xFF");
	  }

	  if (cur_marker < potential_marker) {
	    ldpp_dout(dpp, 20) << __func__ <<
	      ": skipping past region of namespaced entries, starting with \"" <<
	      entry.key << "\"" << dendl;
	    cur_marker = potential_marker;
	    break; // leave inner loop (for) and allow another cls call
	  }
	}

        // we're skipping past namespaced objects
	ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping past individual namespaced entry \"" << entry.key <<
	  "\"" << dendl;
        continue;
      }

      if (cur_end_marker_valid && cur_end_marker <= index_key) {
        truncated = false;
	ldpp_dout(dpp, 10) << __func__ <<
	  ": finished due to getting end marker of \"" << cur_end_marker <<
	  "\" with \"" << entry.key << "\"" << dendl;
        goto done;
      }

      if (count < max) {
	params.marker = index_key;
	next_marker = index_key;
      }

      if (params.access_list_filter) {
        std::string filtered_name = index_key.name;
        if (!params.access_list_filter(encoded_name ? obj.name : index_key.name, filtered_name)) {
          ldpp_dout(dpp, 20) << __func__ <<
            ": skipping past filtered out entry \"" << entry.key << "\"" << dendl;
          continue;
        }
        obj.name = std::move(filtered_name);
      }
      const auto& object_name = encoded_name || params.access_list_filter ? obj.name : index_key.name;

      if (!std::empty(params.after_key) && object_name <= params.after_key) {
        continue;
      }

      if (params.prefix.size() &&
	  0 != object_name.compare(0, params.prefix.size(), params.prefix)) {
	ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping object \"" << entry.key <<
	  "\" that doesn't match prefix \"" << params.prefix << "\"" << dendl;
        continue;
      }

      if (!params.delim.empty()) {
	const int delim_pos = object_name.find(params.delim, params.prefix.size());
	if (delim_pos >= 0) {
	  // run either the code where delimiter filtering is done a)
	  // in the OSD/CLS or b) here.
	  if (cls_filtered) {
	    // NOTE: this condition is for the newer versions of the
	    // OSD that does filtering on the CLS side should only
	    // find one delimiter at the end if it finds any after the
	    // prefix
	    if (delim_pos !=
		int(object_name.length() - params.delim.length())) {
	      ldpp_dout(dpp, 0) << "WARNING: " << __func__ <<
		" found delimiter in place other than the end of "
		"the prefix; obj.name=" << object_name <<
		", prefix=" << params.prefix << dendl;
	    }
	    if (common_prefixes) {
	      if (count >= max) {
		truncated = true;
		ldpp_dout(dpp, 10) << __func__ <<
		  ": stopping early with common prefix \"" << entry.key <<
		  "\" because requested number (" << max <<
		  ") reached (cls filtered)" << dendl;
		goto done;
	      }

	      (*common_prefixes)[object_name] = true;
	      count++;
	    }

	    ldpp_dout(dpp, 20) << __func__ <<
	      ": finished entry with common prefix \"" << entry.key <<
	      "\" so continuing loop (cls filtered)" << dendl;
	    continue;
	  } else {
	    // NOTE: this condition is for older versions of the OSD
	    // that do not filter on the CLS side, so the following code
	    // must do the filtering; once we reach version 16 of ceph,
	    // this code can be removed along with the conditional that
	    // can lead this way

	    /* extract key -with trailing delimiter- for CommonPrefix */
	    string prefix_key =
	      object_name.substr(0, delim_pos + params.delim.length());

	    if (common_prefixes &&
		common_prefixes->find(prefix_key) == common_prefixes->end()) {
	      if (count >= max) {
		truncated = true;
		ldpp_dout(dpp, 10) << __func__ <<
		  ": stopping early with common prefix \"" << entry.key <<
		  "\" because requested number (" << max <<
		  ") reached (not cls filtered)" << dendl;
		goto done;
	      }
	      next_marker = prefix_key;
	      (*common_prefixes)[prefix_key] = true;

	      count++;
	    }

	    ldpp_dout(dpp, 20) << __func__ <<
	      ": finished entry with common prefix \"" << entry.key <<
	      "\" so continuing loop (not cls filtered)" << dendl;
	    continue;
	  } // if we're running an older OSD version
	} // if a delimiter was found after prefix
      } // if a delimiter was passed in

      if (count >= max) {
        truncated = true;
	ldpp_dout(dpp, 10) << __func__ <<
	  ": stopping early with entry \"" << entry.key <<
	  "\" because requested number (" << max <<
	  ") reached" << dendl;
        goto done;
      }

      ldpp_dout(dpp, 20) << __func__ <<
	": adding entry " << entry.key << " to result" << dendl;

      // Reserve only when emitting a row, bounded by this batch and the remaining limit:
      if (result->size() == result->capacity()) {
        result->reserve(result->size() + std::min<std::size_t>(max - count, ent_map.end() - eiter));
      }
      result->emplace_back(std::move(entry));
      count++;
    } // eiter for loop

    // Older OSDs and custom name filters group delimiters in this reader.
    if (!cls_filtered && !params.delim.empty()) {
      const auto marker_name = delimiter_index_name(cur_marker);
      int marker_delim_pos =
	marker_name.find(params.delim, cur_prefix.size());
      if (marker_delim_pos >= 0) {
	std::string skip_after_delim =
	  marker_name.substr(0, marker_delim_pos);
        skip_after_delim.append(after_delim_s);

        ldpp_dout(dpp, 20) << __func__ <<
	  ": skip_after_delim=" << skip_after_delim << dendl;

        if (skip_after_delim > cur_marker.name) {
          cur_marker = skip_after_delim;
          ldpp_dout(dpp, 20) << __func__ <<
	    ": setting cur_marker=" << cur_marker.name <<
	    "[" << cur_marker.instance << "]" << dendl;
        }
      }
    } // if older osd didn't do delimiter filtering

    ldpp_dout(dpp, 10) << __func__ <<
      ": end of outer loop, truncated=" << truncated <<
      ", count=" << count << ", attempt=" << attempt << dendl;

    if (!truncated || count >= (max + 1) / 2) {
      // if we finished listing, or if we're returning at least half the
      // requested entries, that's enough; S3 and swift protocols allow
      // returning fewer than max entries
      ldpp_dout(dpp, 10) << __func__ <<
	": exiting attempt loop because we reached end (" << truncated <<
	") or we're returning half the requested entries (" << count <<
	" of " << max << ")" << dendl;
      break;
    } else if (attempt > SOFT_MAX_ATTEMPTS && count >= 1) {
      // if we've made at least 8 attempts and we have some, but very
      // few, results, return with what we have
      ldpp_dout(dpp, 10) << __func__ <<
	": exiting attempt loop because we made " << attempt <<
	" attempts and we're returning " << count << " entries" << dendl;
      break;
    }
  } // for (uint16_t attempt...

done:

  if (is_truncated) {
    *is_truncated = truncated;
  }

  return 0;
} // list_objects_ordered


/**
 * Get listing of the objects in a bucket and allow the results to be out
 * of order.
 *
 * Even though there are key differences with the ordered counterpart,
 * the parameters are the same to maintain some compatability.
 *
 * max: maximum number of results to return
 * bucket: bucket to list contents of
 * prefix: only return results that match this prefix
 * delim: should not be set; if it is we should have indicated an error
 * marker: if filled in, begin the listing with this object.
 * end_marker: if filled in, end the listing with this object.
 * result: the objects are put in here.
 * common_prefixes: this is never filled with an unordered list; the param
 *                  is maintained for compatibility
 * is_truncated: if number of objects in the bucket is bigger than max, then
 *               truncated.
 */
int RGWRados::Bucket::List::list_objects_unordered(const DoutPrefixProvider *dpp,
                                                   int64_t max_p,
						   std::vector<rgw_bucket_dir_entry>* result,
						   std::map<std::string, bool>* common_prefixes,
						   bool* is_truncated,
                                                   optional_yield y)
{
  const auto& current_index = bucket_info.layout.current_index;

  int count = 0;
  bool truncated = true;

  const int64_t max = // protect against memory issues and negative vals
    std::min(bucket_list_objects_absolute_max, std::max(int64_t(0), max_p));

  // read a few extra in each call to cls_bucket_list_unordered in
  // case some are filtered out due to namespace matching, versioning,
  // filtering, etc.
  const int64_t max_read_ahead = 100;
  const uint32_t read_ahead = uint32_t(max + std::min(max, max_read_ahead));

  result->clear();

  // use a local marker; either the marker will have a previous entry
  // or it will be empty; either way it's OK to copy
  rgw_obj_key marker_obj(params.marker.name,
			 params.marker.instance,
			 params.ns.empty() ? params.marker.ns : params.ns);
  rgw_obj_index_key cur_marker;
  marker_obj.get_index_key(&cur_marker);

  rgw_obj_key end_marker_obj(params.end_marker.name,
			     params.end_marker.instance,
			     params.ns.empty() ? params.end_marker.ns : params.ns);
  rgw_obj_index_key cur_end_marker;
  end_marker_obj.get_index_key(&cur_end_marker);
  const bool cur_end_marker_valid = !params.end_marker.empty();

  rgw_obj_key prefix_obj(params.prefix);
  prefix_obj.set_ns(params.ns);
  std::string cur_prefix = prefix_obj.get_index_key_name();

  while (truncated && count <= max) {
    std::vector<rgw_bucket_dir_entry> ent_list;
    ent_list.reserve(read_ahead);

    int r = store->cls_bucket_list_unordered(dpp,
                                             bucket_info,
                                             current_index,
                                             shard_id,
					     cur_marker,
					     cur_prefix,
					     read_ahead,
					     params.list_versions,
					     ent_list,
					     &truncated,
					     &cur_marker,
                                             y,
                                             params.force_check_filter,
                                             salad_catalog_generation);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" cls_bucket_list_unordered returned " << r << " for " <<
	bucket_info.bucket << dendl;
      return r;
    }

    // NB: while regions of ent_list will be sorted, we have no
    // guarantee that all items will be sorted since they can cross
    // shard boundaries

    for (auto& entry : ent_list) {
      rgw_obj_index_key index_key = entry.key;
      rgw_obj_key obj(index_key);

      if (count < max) {
	params.marker.set(index_key);
	next_marker.set(index_key);
      }

      /* note that parse_raw_oid() here will not set the correct
       * object's instance, as rgw_obj_index_key encodes that
       * separately. We don't need to set the instance because it's
       * not needed for the checks here and we end up using the raw
       * entry for the return vector
       */
      bool valid = rgw_obj_key::parse_raw_oid(index_key.name, &obj);
      if (!valid) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " could not parse object name: " << obj.name << dendl;
        continue;
      }

      if (!params.list_versions && !entry.is_visible()) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because not listing versions and entry not visible" << dendl;
        continue;
      }

      if (params.enforce_ns && obj.ns != params.ns) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because namespace does not match" << dendl;
        continue;
      }

      if (cur_end_marker_valid && cur_end_marker <= index_key) {
	// we're not guaranteed items will come in order, so we have
	// to loop through all
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because after end_marker" << dendl;
	continue;
      }

      if (params.access_list_filter &&
	  !params.access_list_filter(obj.name, index_key.name)) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because doesn't match filter" << dendl;
        continue;
      }

      if (params.access_list_filter) {
        obj.name = std::move(index_key.name);
      }

      if (!std::empty(params.after_key) && obj.name <= params.after_key) {
        continue;
      }

      if (params.prefix.size() &&
	  (0 != obj.name.compare(0, params.prefix.size(), params.prefix))) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because doesn't match prefix" << dendl;
	continue;
      }

      if (count >= max) {
        truncated = true;
        goto done;
      }

      result->emplace_back(std::move(entry));
      count++;
    } // for (auto& entry : ent_list)
  } // while (truncated && count <= max)

done:

  if (is_truncated) {
    *is_truncated = truncated;
  }

  return 0;
} // list_objects_unordered


/**
 * create a rados pool, associated meta info
 * returns 0 on success, -ERR# otherwise.
 */
int RGWRados::create_pool(const DoutPrefixProvider *dpp, const rgw_pool& pool)
{
  librados::IoCtx io_ctx;
  constexpr bool create = true;
  return rgw_init_ioctx(dpp, get_rados_handle(), pool, io_ctx, create);
}

void RGWRados::create_bucket_id(string *bucket_id)
{
  *bucket_id = fmt::format("{}.{}.{}", svc.zone->get_zone_params().get_id(),
			   instance_id(), next_bucket_id());
}

constexpr int MAX_CREATE_RETRIES= 20; /* need to bound retries */

int RGWRados::create_bucket(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            const rgw_bucket& bucket,
                            const rgw_owner& owner,
                            const std::string& zonegroup_id,
                            const rgw_placement_rule& placement_rule,
                            const RGWZonePlacementInfo* zone_placement,
                            const std::map<std::string, bufferlist>& attrs,
                            bool obj_lock_enabled,
                            const std::optional<std::string>& swift_ver_location,
                            const std::optional<RGWQuotaInfo>& quota,
                            std::optional<ceph::real_time> creation_time,
                            std::optional<rgw::BucketIndexType> index_type,
                            std::optional<uint32_t> index_shards,
                            obj_version* pep_objv,
                            RGWBucketInfo& info)
{
  int ret = 0;

  for (int i = 0; i < MAX_CREATE_RETRIES; i++) {
    RGWObjVersionTracker& objv_tracker = info.objv_tracker;
    objv_tracker.read_version.clear();
    objv_tracker.generate_new_write_ver(cct);

    if (bucket.marker.empty()) {
      create_bucket_id(&info.bucket.marker);
      info.bucket.bucket_id = info.bucket.marker;
    } else {
      info.bucket = bucket;
    }

    info.owner = owner;
    info.zonegroup = zonegroup_id;
    info.placement_rule = placement_rule;
    info.swift_versioning = swift_ver_location.has_value();
    if (swift_ver_location) {
      info.swift_ver_location = *swift_ver_location;
    }
    if (obj_lock_enabled) {
      info.flags |= BUCKET_VERSIONED | BUCKET_OBJ_LOCK_ENABLED;
    }

    if (zone_placement) {
      if (!index_type) {
        index_type = zone_placement->index_type;
      }
      init_default_bucket_layout(cct, info.layout, svc.zone->get_zone(),
                                 index_type, index_shards);
    }

    info.requester_pays = false;
    if (creation_time) {
      info.creation_time = *creation_time;
    } else {
      info.creation_time = ceph::real_clock::now();
    }
    if (quota) {
      info.quota = *quota;
    }

    if (zone_placement) {
      ret = svc.bi->init_index(dpp, y, info, info.layout.current_index);
      if (ret < 0) {
        return ret;
      }
    }

    constexpr bool exclusive = true;
    ret = put_linked_bucket_info(info, exclusive, ceph::real_time(), pep_objv, &attrs, true, dpp, y, ctl.bucket);
    if (ret == -ECANCELED) {
      ret = -EEXIST;
    }
    if (ret == -EEXIST) {
       /* we need to reread the info and return it, caller will have a use for it */
      RGWBucketInfo orig_info;
      int r = get_bucket_info(&svc, bucket.tenant, bucket.name, orig_info, NULL, y, dpp, ctl.bucket);
      if (r < 0) {
        if (r == -ENOENT) {
          continue;
        }
        ldpp_dout(dpp, 0) << "get_bucket_info returned " << r << dendl;
        return r;
      }

      /* only remove it if it's a different bucket instance */
      if (orig_info.bucket.bucket_id != bucket.bucket_id) {
        if (zone_placement) {
          r = svc.bi->clean_index(dpp, y, info, info.layout.current_index);
          if (r < 0) {
            ldpp_dout(dpp, 0) << "WARNING: could not remove bucket index (r=" << r << ")" << dendl;
          }
        }
        r = ctl.bucket->remove_bucket_instance_info(info.bucket, info, y, dpp);
        if (r < 0) {
          ldpp_dout(dpp, 0) << "WARNING: " << __func__ << "(): failed to remove bucket instance info: bucket instance=" << info.bucket.get_key() << ": r=" << r << dendl;
          /* continue anyway */
        }
      }

      info = std::move(orig_info);
      /* ret == -EEXIST here */
    }
    return ret;
  }

  /* this is highly unlikely */
  ldpp_dout(dpp, 0) << "ERROR: could not create bucket, continuously raced with bucket creation and removal" << dendl;
  return -ENOENT;
}

int RGWRados::create_vector_bucket(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            const rgw_bucket& bucket,
                            const rgw_owner& owner,
                            const std::string& zonegroup_id,
                            const RGWZonePlacementInfo* zone_placement,
                            const rgw_placement_rule& placement_rule,
                            const std::map<std::string, bufferlist>& attrs,
                            const std::optional<RGWQuotaInfo>& quota,
                            std::optional<ceph::real_time> creation_time,
                            std::optional<rgw::BucketIndexType> index_type,
                            std::optional<uint32_t> index_shards,
                            obj_version* pep_objv,
                            RGWBucketInfo& info)
{
  ldpp_dout(dpp, 20) << "s3vector --- RGWRados::create_vector_bucket called" << dendl;
  int ret = 0;

  for (int i = 0; i < MAX_CREATE_RETRIES; i++) {
    RGWObjVersionTracker& objv_tracker = info.objv_tracker;
    objv_tracker.read_version.clear();
    objv_tracker.generate_new_write_ver(cct);

    if (bucket.marker.empty()) {
      create_bucket_id(&info.bucket.marker);
      info.bucket.bucket_id = info.bucket.marker;
    } else {
      info.bucket = bucket;
    }

    info.owner = owner;
    info.zonegroup = zonegroup_id;
    info.placement_rule = placement_rule;

    if (zone_placement) {
      if (!index_type) {
        index_type = zone_placement->index_type;
      }
    } else {
      index_type = rgw::BucketIndexType::Indexless;
    }
    init_default_bucket_layout(cct, info.layout, svc.zone->get_zone(),
                               index_type, index_shards);
    info.flags |= BUCKET_VECTOR | BUCKET_DATASYNC_DISABLED;

    if (zone_placement) {
      ret = svc.bi->init_index(dpp, y, info, info.layout.current_index);
      if (ret < 0) {
        return ret;
      }
    }

    if (creation_time) {
      info.creation_time = *creation_time;
    } else {
      info.creation_time = ceph::real_clock::now();
    }
    if (quota) {
      info.quota = *quota;
    }

    constexpr bool exclusive = true;
    ret = put_linked_bucket_info(info, exclusive, ceph::real_time(), pep_objv, &attrs, true, dpp, y, ctl.vector_bucket);
    if (ret == -ECANCELED) {
      ret = -EEXIST;
    }
    if (ret == -EEXIST) {
       /* we need to reread the info and return it, caller will have a use for it */
      RGWBucketInfo orig_info;
      int r = get_bucket_info(&svc, bucket.tenant, bucket.name, orig_info, NULL, y, dpp, ctl.vector_bucket);
      if (r < 0) {
        if (r == -ENOENT) {
          continue;
        }
        ldpp_dout(dpp, 0) << "get s3vector bucket info returned " << r << dendl;
        return r;
      }

      /* only remove it if it's a different bucket instance */
      if (orig_info.bucket.bucket_id != info.bucket.bucket_id) {
        r = ctl.vector_bucket->remove_bucket_instance_info(info.bucket, info, y, dpp);
        if (r < 0) {
          ldpp_dout(dpp, 0) << "WARNING: " << __func__ << "(): failed to remove s3vector bucket instance info: bucket instance=" << info.bucket.get_key() << ": r=" << r << dendl;
          /* continue anyway */
        }
      }

      if (orig_info.bucket.bucket_id != info.bucket.bucket_id && zone_placement) {
        std::ignore = svc.bi->clean_index(dpp, y, info, info.layout.current_index);
      }
      info = std::move(orig_info);
      /* ret == -EEXIST here */
    }
    return ret;
  }

  /* this is highly unlikely */
  ldpp_dout(dpp, 0) << "ERROR: could not create s3vector bucket, continuously raced with bucket creation and removal" << dendl;
  return -ENOENT;
}

bool RGWRados::obj_to_raw(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_raw_obj *raw_obj)
{
  get_obj_bucket_and_oid_loc(obj, raw_obj->oid, raw_obj->loc);

  return get_obj_data_pool(placement_rule, obj, &raw_obj->pool);
}

std::string RGWRados::get_cluster_fsid(const DoutPrefixProvider *dpp, optional_yield y)
{
  std::string s;
  rados.cluster_fsid(&s);
  return s;
}

int RGWRados::get_obj_head_ioctx(const DoutPrefixProvider *dpp,
				 const RGWBucketInfo& bucket_info,
				 const rgw_obj& obj,
				 librados::IoCtx *ioctx)
{
  std::string oid, key;
  get_obj_bucket_and_oid_loc(obj, oid, key);

  rgw_pool pool;
  if (!get_obj_data_pool(bucket_info.placement_rule, obj, &pool)) {
    ldpp_dout(dpp, 0) << "ERROR: cannot get data pool for obj=" << obj <<
      ", probably misconfiguration" << dendl;
    return -EIO;
  }

  int r = open_pool_ctx(dpp, pool, *ioctx, false, true);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: unable to open data-pool=" << pool.to_str() <<
      " for obj=" << obj << " with error-code=" << r << dendl;
    return r;
  }

  ioctx->locator_set_key(key);

  return 0;
}

int RGWRados::get_obj_head_ref(const DoutPrefixProvider *dpp,
                               const rgw_placement_rule& target_placement_rule,
                               const rgw_obj& obj,
                               rgw_rados_ref *ref)
{
  rgw_raw_obj raw;
  get_obj_bucket_and_oid_loc(obj, raw.oid, raw.loc);
  if (!get_obj_data_pool(target_placement_rule, obj, &raw.pool)) {
    ldpp_dout(dpp, 0) << "ERROR: cannot get data pool for obj=" << obj
		      << ", probably misconfiguration" << dendl;
    return -EIO;
  }
  auto r = rgw_get_rados_ref(dpp, get_rados_handle(), raw, ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed opening data pool (pool="
		      << raw.pool << "); r=" << r << dendl;
    return r;
  }
  return 0;
}

int RGWRados::get_obj_head_ref(const DoutPrefixProvider *dpp,
                               const RGWBucketInfo& bucket_info,
                               const rgw_obj& obj,
                               rgw_rados_ref *ref)
{
  return get_obj_head_ref(dpp, bucket_info.placement_rule, obj, ref);
}

int RGWRados::get_raw_obj_ref(const DoutPrefixProvider *dpp, rgw_raw_obj obj, rgw_rados_ref* ref)
{
  if (obj.oid.empty()) {
    obj.oid = obj.pool.to_str();
    obj.pool = svc.zone->get_zone_params().domain_root;
  }
  int r = rgw_get_rados_ref(dpp, get_rados_handle(), std::move(obj), ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed opening pool (pool=" << obj.pool << "); r=" << r << dendl;
    return r;
  }

  return 0;
}

int RGWRados::get_system_obj_ref(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, rgw_rados_ref *ref)
{
  return get_raw_obj_ref(dpp, obj, ref);
}

/*
 * fixes an issue where head objects were supposed to have a locator created, but ended
 * up without one
 */
int RGWRados::fix_head_obj_locator(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, bool copy_obj, bool remove_bad, rgw_obj_key& key, optional_yield y)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  string oid;
  string locator;

  rgw_obj obj(bucket, key);

  get_obj_bucket_and_oid_loc(obj, oid, locator);

  if (locator.empty()) {
    ldpp_dout(dpp, 20) << "object does not have a locator, nothing to fix" << dendl;
    return 0;
  }

  librados::IoCtx ioctx;

  int ret = get_obj_head_ioctx(dpp, bucket_info, obj, &ioctx);
  if (ret < 0) {
    cerr << "ERROR: get_obj_head_ioctx() returned ret=" << ret << std::endl;
    return ret;
  }
  ioctx.locator_set_key(string()); /* override locator for this object, use empty locator */

  uint64_t size;
  bufferlist data;

  struct timespec mtime_ts;
  map<string, bufferlist> attrs;
  librados::ObjectReadOperation op;
  op.getxattrs(&attrs, NULL);
  op.stat2(&size, &mtime_ts, NULL);
#define HEAD_SIZE 512 * 1024
  op.read(0, HEAD_SIZE, &data, NULL);

  ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), &data, y);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: rgw_rados_operate(oid=" << oid << ") returned ret=" << ret << dendl;
    return ret;
  }

  if (size > HEAD_SIZE) {
    ldpp_dout(dpp, -1) << "ERROR: returned object size (" << size << ") > HEAD_SIZE (" << HEAD_SIZE << ")" << dendl;
    return -EIO;
  }

  if (size != data.length()) {
    ldpp_dout(dpp, -1) << "ERROR: returned object size (" << size << ") != data.length() (" << data.length() << ")" << dendl;
    return -EIO;
  }

  if (copy_obj) {
    librados::ObjectWriteOperation wop;

    wop.mtime2(&mtime_ts);

    map<string, bufferlist>::iterator iter;
    for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
      wop.setxattr(iter->first.c_str(), iter->second);
    }

    wop.write(0, data);

    ioctx.locator_set_key(locator);
    rgw_rados_operate(dpp, ioctx, oid, std::move(wop), y);
  }

  if (remove_bad) {
    ioctx.locator_set_key(string());

    ret = ioctx.remove(oid);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to remove original bad object" << dendl;
      return ret;
    }
  }

  return 0;
}

int RGWRados::move_rados_obj(const DoutPrefixProvider *dpp,
                             librados::IoCtx& src_ioctx,
			     const string& src_oid, const string& src_locator,
		             librados::IoCtx& dst_ioctx,
			     const string& dst_oid, const string& dst_locator, optional_yield y)
{

#define COPY_BUF_SIZE (4 * 1024 * 1024)
  bool done = false;
  uint64_t chunk_size = COPY_BUF_SIZE;
  uint64_t ofs = 0;
  int ret = 0;
  real_time mtime;
  struct timespec mtime_ts;
  uint64_t size = 0; // set by stat2() on the first loop iteration

  if (src_oid == dst_oid && src_locator == dst_locator) {
    return 0;
  }

  src_ioctx.locator_set_key(src_locator);
  dst_ioctx.locator_set_key(dst_locator);

  do {
    bufferlist data;
    ObjectReadOperation rop;
    ObjectWriteOperation wop;

    if (ofs == 0) {
      rop.stat2(&size, &mtime_ts, NULL);
      mtime = real_clock::from_timespec(mtime_ts);
    }
    rop.read(ofs, chunk_size, &data, NULL);
    ret = rgw_rados_operate(dpp, src_ioctx, src_oid, std::move(rop), &data, y);
    if (ret < 0) {
      goto done_err;
    }

    if (data.length() == 0) {
      break;
    }

    if (ofs == 0) {
      wop.create(true); /* make it exclusive */
      wop.mtime2(&mtime_ts);
      mtime = real_clock::from_timespec(mtime_ts);
    }
    wop.write(ofs, data);
    ret = rgw_rados_operate(dpp, dst_ioctx, dst_oid, std::move(wop), y);
    if (ret < 0) {
      goto done_err;
    }
    ofs += data.length();
    done = data.length() != chunk_size;
  } while (!done);

  if (ofs != size) {
    ldpp_dout(dpp, -1) << "ERROR: " << __func__ << ": copying " << src_oid << " -> " << dst_oid
               << ": expected " << size << " bytes to copy, ended up with " << ofs << dendl;
    ret = -EIO;
    goto done_err;
  }

  src_ioctx.remove(src_oid);

  return 0;

done_err:
  // TODO: clean up dst_oid if we created it
  ldpp_dout(dpp, -1) << "ERROR: failed to copy " << src_oid << " -> " << dst_oid << dendl;
  return ret;
}

/*
 * fixes an issue where head objects were supposed to have a locator created, but ended
 * up without one
 */
int RGWRados::fix_tail_obj_locator(const DoutPrefixProvider *dpp,
                                   RGWBucketInfo& bucket_info, rgw_obj_key& key,
                                   bool fix, bool *need_fix, optional_yield y)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  rgw_obj obj(bucket, key);

  if (need_fix) {
    *need_fix = false;
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  RGWObjState *astate = nullptr;
  RGWObjManifest* manifest = nullptr;
  RGWObjectCtx octx(this->driver);
  r = get_obj_state(dpp, &octx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0)
    return r;

  if (manifest) {
    RGWObjManifest::obj_iterator miter;
    for (miter = manifest->obj_begin(dpp); miter != manifest->obj_end(dpp); ++miter) {
      rgw_raw_obj raw_loc = miter.get_location().get_raw_obj(this);
      rgw_obj loc;
      string oid;
      string locator;

      RGWSI_Tier_RADOS::raw_obj_to_obj(manifest->get_tail_placement().bucket, raw_loc, &loc);

      if (loc.key.ns.empty()) {
	/* continue, we're only interested in tail objects */
	continue;
      }

      auto& ioctx = ref.ioctx;

      get_obj_bucket_and_oid_loc(loc, oid, locator);
      ref.ioctx.locator_set_key(locator);

      ldpp_dout(dpp, 20) << __func__ << ": key=" << key << " oid=" << oid << " locator=" << locator << dendl;

      r = ioctx.stat(oid, NULL, NULL);
      if (r != -ENOENT) {
	continue;
      }

      string bad_loc;
      prepend_bucket_marker(bucket, loc.key.name, bad_loc);

      /* create a new ioctx with the bad locator */
      librados::IoCtx src_ioctx;
      src_ioctx.dup(ioctx);
      src_ioctx.locator_set_key(bad_loc);

      r = src_ioctx.stat(oid, NULL, NULL);
      if (r != 0) {
	/* cannot find a broken part */
	continue;
      }
      ldpp_dout(dpp, 20) << __func__ << ": found bad object part: " << loc << dendl;
      if (need_fix) {
        *need_fix = true;
      }
      if (fix) {
        r = move_rados_obj(dpp, src_ioctx, oid, bad_loc, ioctx, oid, locator, y);
        if (r < 0) {
          ldpp_dout(dpp, -1) << "ERROR: copy_rados_obj() on oid=" << oid << " returned r=" << r << dendl;
        }
      }
    }
  }

  return 0;
}

int RGWRados::BucketShard::init(const rgw_bucket& _bucket,
				const rgw_obj& obj,
				RGWBucketInfo* bucket_info_out,
                                const DoutPrefixProvider *dpp, optional_yield y)
{
  bucket = _bucket;

  RGWBucketInfo bucket_info;
  RGWBucketInfo* bucket_info_p =
    bucket_info_out ? bucket_info_out : &bucket_info;

  int ret = store->get_bucket_instance_info(bucket, *bucket_info_p, NULL, NULL, y, dpp);
  if (ret < 0) {
    return ret;
  }
  salad_catalog_enrolled = bucket_info_p->salad_catalog_enrolled();

  string oid;

  ret = store->svc.bi_rados->open_bucket_index_shard(dpp, *bucket_info_p, obj.get_hash_object(), &bucket_obj, &shard_id);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}

int RGWRados::BucketShard::init(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                const rgw_obj& obj, optional_yield y)
{
  bucket = bucket_info.bucket;
  salad_catalog_enrolled = bucket_info.salad_catalog_enrolled();

  int ret = store->svc.bi_rados->open_bucket_index_shard(dpp, bucket_info,
							 obj.get_hash_object(),
							 &bucket_obj,
							 &shard_id);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}

int RGWRados::BucketShard::init(const DoutPrefixProvider *dpp,
				const RGWBucketInfo& bucket_info,
                                const rgw::bucket_index_layout_generation& index,
                                int sid, optional_yield y)
{
  bucket = bucket_info.bucket;
  shard_id = sid;
  salad_catalog_enrolled = bucket_info.salad_catalog_enrolled();

  int ret = store->svc.bi_rados->open_bucket_index_shard(dpp, bucket_info, index,
                                                         shard_id, &bucket_obj);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}


/* Execute @handler on last item in bucket listing for bucket specified
 * in @bucket_info. @obj_prefix and @obj_delim narrow down the listing
 * to objects matching these criterias. */
int RGWRados::on_last_entry_in_listing(const DoutPrefixProvider *dpp,
                                       RGWBucketInfo& bucket_info,
                                       const std::string& obj_prefix,
                                       const std::string& obj_delim,
                                       std::function<int(const rgw_bucket_dir_entry&)> handler, optional_yield y)
{
  RGWRados::Bucket target(this, bucket_info);
  RGWRados::Bucket::List list_op(&target);

  list_op.params.prefix = obj_prefix;
  list_op.params.delim = obj_delim;

  ldpp_dout(dpp, 20) << "iterating listing for bucket=" << bucket_info.bucket.name
                 << ", obj_prefix=" << obj_prefix
                 << ", obj_delim=" << obj_delim
                 << dendl;

  bool is_truncated = false;

  boost::optional<rgw_bucket_dir_entry> last_entry;
  /* We need to rewind to the last object in a listing. */
  do {
    /* List bucket entries in chunks. */
    static constexpr int MAX_LIST_OBJS = 100;
    std::vector<rgw_bucket_dir_entry> entries(MAX_LIST_OBJS);

    int ret = list_op.list_objects(dpp, MAX_LIST_OBJS, &entries, nullptr,
                                   &is_truncated, y);
    if (ret < 0) {
      return ret;
    } else if (!entries.empty()) {
      last_entry = entries.back();
    }
  } while (is_truncated);

  if (last_entry) {
    return handler(*last_entry);
  }

  /* Empty listing - no items we can run handler on. */
  return 0;
}

bool RGWRados::swift_versioning_enabled(const RGWBucketInfo& bucket_info) const
{
  return bucket_info.has_swift_versioning() &&
    bucket_info.swift_ver_location.size();
}

int RGWRados::swift_versioning_copy(RGWObjectCtx& obj_ctx,
                                    const ACLOwner& owner,
                                    const rgw_user& remote_user,
                                    RGWBucketInfo& bucket_info,
                                    const rgw_obj& obj,
                                    const DoutPrefixProvider *dpp,
                                    optional_yield y)
{
  if (! swift_versioning_enabled(bucket_info)) {
    return 0;
  }

  obj_ctx.set_atomic(obj, true);

  RGWObjState * state = nullptr;
  RGWObjManifest *manifest = nullptr;
  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &state, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  if (!state->exists) {
    return 0;
  }

  const string& src_name = obj.get_oid();
  struct timespec ts = ceph::real_clock::to_timespec(state->mtime);
  auto buf = fmt::format("{:03x}{}/{}.{:06}", int(src_name.size()),
			src_name, static_cast<long long>(ts.tv_sec),
			ts.tv_nsec / 1000);

  RGWBucketInfo dest_bucket_info;

  r = get_bucket_info(&svc, bucket_info.bucket.tenant, bucket_info.swift_ver_location, dest_bucket_info, NULL, y, dpp, ctl.bucket, NULL);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to read dest bucket info: r=" << r << dendl;
    if (r == -ENOENT) {
      return -ERR_PRECONDITION_FAILED;
    }
    return r;
  }

  if (dest_bucket_info.owner != bucket_info.owner) {
    return -ERR_PRECONDITION_FAILED;
  }

  rgw_obj dest_obj(dest_bucket_info.bucket, buf);

  if (dest_bucket_info.versioning_enabled()){
    gen_rand_obj_instance_name(&dest_obj);
  }

  obj_ctx.set_atomic(dest_obj, true);

  rgw_zone_id no_zone;

  jspan_context no_trace{false, false};

  r = copy_obj(obj_ctx,
               obj_ctx,  /* src and dest share an obj_ctx */
               owner,
               remote_user,
               NULL, /* req_info *info */
               no_zone,
               dest_obj,
               obj,
               dest_bucket_info,
               bucket_info,
               bucket_info.placement_rule,
               NULL, /* time_t *src_mtime */
               NULL, /* time_t *mtime */
               NULL, /* const time_t *mod_ptr */
               NULL, /* const time_t *unmod_ptr */
               false, /* bool high_precision_time */
               NULL, /* const char *if_match */
               NULL, /* const char *if_nomatch */
               NULL, /* const char *dest_if_match */
               NULL, /* const char *dest_if_nomatch */
               RGWRados::ATTRSMOD_NONE,
               true, /* bool copy_if_newer */
               state->attrset,
               RGWObjCategory::Main,
               0, /* uint64_t olh_epoch */
               real_time(), /* time_t delete_at */
               NULL, /* string *version_id */
               NULL, /* string *ptag */
               NULL, /* string *petag */
               NULL, /* void (*progress_cb)(off_t, void *) */
               NULL, /* void *progress_data */
               NULL, /* rgw::DataProcessorFactory *dp_factory */
               dpp,
               y,
               no_trace);
  if (r == -ECANCELED || r == -ENOENT) {
    /* Has already been overwritten, meaning another rgw process already
     * copied it out */
    return 0;
  }

  return r;
}

int RGWRados::swift_versioning_restore(RGWObjectCtx& obj_ctx,
                                       const ACLOwner& owner,
                                       const rgw_user& remote_user,
                                       RGWBucketInfo& bucket_info,
                                       rgw_obj& obj,
                                       bool& restored,
                                       const DoutPrefixProvider *dpp, optional_yield y)
{
  if (! swift_versioning_enabled(bucket_info)) {
    return 0;
  }

  /* Bucket info of the bucket that stores previous versions of our object. */
  RGWBucketInfo archive_binfo;

  int ret = get_bucket_info(&svc, bucket_info.bucket.tenant,
                            bucket_info.swift_ver_location,
			    archive_binfo, nullptr, y, dpp, ctl.bucket, nullptr);
  if (ret < 0) {
    return ret;
  }

  /* Abort the operation if the bucket storing our archive belongs to someone
   * else. This is a limitation in comparison to Swift as we aren't taking ACLs
   * into consideration. For we can live with that.
   *
   * TODO: delegate this check to un upper layer and compare with ACLs. */
  if (bucket_info.owner != archive_binfo.owner) {
    return -EPERM;
  }

  /* This code will be executed on latest version of the object. */
  const auto handler = [&](const rgw_bucket_dir_entry& entry) -> int {
    rgw_zone_id no_zone;

    /* We don't support object versioning of Swift API on those buckets that
     * are already versioned using the S3 mechanism. This affects also bucket
     * storing archived objects. Otherwise the delete operation would create
     * a deletion marker. */
    if (archive_binfo.versioned()) {
      restored = false;
      return -ERR_PRECONDITION_FAILED;
    }

    /* We are requesting ATTRSMOD_NONE so the attr attribute is perfectly
     * irrelevant and may be safely skipped. */
    std::map<std::string, ceph::bufferlist> no_attrs;

    rgw_obj archive_obj(archive_binfo.bucket, entry.key);

    if (bucket_info.versioning_enabled()){
      gen_rand_obj_instance_name(&obj);
    }

    obj_ctx.set_atomic(archive_obj, true);
    obj_ctx.set_atomic(obj, true);

    jspan_context no_trace{false, false};

    int ret = copy_obj(obj_ctx,
                       obj_ctx,  /* src and dest share an obj_ctx */
                       owner,
                       remote_user,
                       nullptr,       /* req_info *info */
                       no_zone,
                       obj,           /* dest obj */
                       archive_obj,   /* src obj */
                       bucket_info,   /* dest bucket info */
                       archive_binfo, /* src bucket info */
                       bucket_info.placement_rule,  /* placement_rule */
                       nullptr,       /* time_t *src_mtime */
                       nullptr,       /* time_t *mtime */
                       nullptr,       /* const time_t *mod_ptr */
                       nullptr,       /* const time_t *unmod_ptr */
                       false,         /* bool high_precision_time */
                       nullptr,       /* const char *if_match */
                       nullptr,       /* const char *if_nomatch */
                       nullptr,       /* const char *dest_if_match */
                       nullptr,       /* const char *dest_if_nomatch */
                       RGWRados::ATTRSMOD_NONE,
                       true,          /* bool copy_if_newer */
                       no_attrs,
                       RGWObjCategory::Main,
                       0,             /* uint64_t olh_epoch */
                       real_time(),   /* time_t delete_at */
                       nullptr,       /* string *version_id */
                       nullptr,       /* string *ptag */
                       nullptr,       /* string *petag */
                       nullptr,       /* void (*progress_cb)(off_t, void *) */
                       nullptr,       /* void *progress_data */
                       nullptr,       /* rgw::DataProcessorFactory *dp_factory */
                       dpp,
                       y,
                       no_trace);
    if (ret == -ECANCELED || ret == -ENOENT) {
      /* Has already been overwritten, meaning another rgw process already
       * copied it out */
      return 0;
    } else if (ret < 0) {
      return ret;
    } else {
      restored = true;
    }

    /* Need to remove the archived copy. */
    ret = delete_obj(dpp, obj_ctx, archive_binfo, archive_obj,
                     archive_binfo.versioning_status(), y, false);

    return ret;
  };

  const std::string& obj_name = obj.get_oid();
  const auto prefix = boost::str(boost::format("%03x%s") % obj_name.size()
                                                         % obj_name);

  return on_last_entry_in_listing(dpp, archive_binfo, prefix, std::string(),
                                  handler, y);
}

// RADOS version assertions report either mismatch direction; match an ID-tag failure:
static int atomic_test_error(const int result)
{
  return -ERANGE == result || -EOVERFLOW == result ? -ECANCELED : result;
}

int RGWRados::Object::Write::_do_write_meta(uint64_t size, uint64_t accounted_size,
                                           map<string, bufferlist>& attrs,
                                           bool assume_noent, void *_index_op,
                                           const req_context& rctx,
                                           jspan_context& trace, bool log_op)
{
  RGWRados::Bucket::UpdateIndex *index_op = static_cast<RGWRados::Bucket::UpdateIndex *>(_index_op);
  RGWRados *store = target->get_store();
  auto& mutation_state = result.mutation_state;
  int post_commit_error = 0;
  const bool accept_superseded = !meta.appendable && !meta.head_version;
  // Capture the source predicate before any yielding state/index work.
  auto initialization_version = meta.multipart_reservation;

  ObjectWriteOperation op;
#ifdef WITH_LTTNG
  const req_state* s =  get_req_state();
  string req_id;
  if (!s) {
    // fake req_id
    req_id = store->svc.zone_utils->unique_id(store->driver->get_new_req_id());
  } else {
    req_id = s->req_id;
  }
#endif

  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  int r = target->get_state(rctx.dpp, &state, &manifest, false, rctx.y, assume_noent);
  if (r < 0)
    return r;

  rgw_obj& obj = target->get_obj();

  if (obj.get_oid().empty()) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: " << __func__ << "(): cannot write object with empty name" << dendl;
    return -EIO;
  }

  rgw_rados_ref ref;
  r = store->get_obj_head_ref(rctx.dpp, target->get_meta_placement_rule(), obj, &ref);
  if (r < 0)
    return r;

  bool is_olh = state->is_olh;

  bool reset_obj = (meta.flags & PUT_OBJ_CREATE) != 0;
  const bool exclusive = (meta.flags & PUT_OBJ_EXCL) != 0;
  const bool retained_head = rgw::restore::publication_tombstone(state->size, state->attrset);
  // Only visible journal records consume a full acknowledged attribute snapshot:
  const bool capture_metadata = store->salad_metadata_journal_enabled() && obj.key.ns.empty() &&
    !target->get_bucket_info().is_indexless() &&
    (RGWObjCategory::Main == meta.category || RGWObjCategory::CloudTiered == meta.category);
  ceph::buffer::list stored_pg_version;
  if (initialization_version && (!meta.multipart || meta.flags ||
      !initialization_version->ver || initialization_version->tag.empty())) {
    return -EINVAL;
  }
  if (meta.multipart && !exclusive && !initialization_version) {
    return -EINVAL;
  }
  if (meta.multipart && (!state->is_atomic || meta.ptag || index_op->is_prepared() ||
                         !index_op->get_optag()->empty() || attrs.contains(RGW_ATTR_ID_TAG) ||
                         attrs.contains(::rgw::multipart::metadata_reservation_attribute) ||
                         (meta.rmattrs && (meta.rmattrs->contains(RGW_ATTR_ID_TAG) ||
                           meta.rmattrs->contains(::rgw::multipart::metadata_reservation_attribute))))) {
    return -EINVAL; // Each creation binds one fresh atomic submission.
  }
  if (exclusive) {
    if (retained_head) {
      op.assert_version(state->epoch);
    }
    op.create(!retained_head);
  }
  if (initialization_version) {
    op.assert_exists();
    cls_version_check(op, *initialization_version, VER_COND_EQ);
    bufferlist marker;
    marker.append(::rgw::multipart::metadata_reservation_value);
    op.cmpxattr(::rgw::multipart::metadata_reservation_attribute, LIBRADOS_CMPXATTR_OP_EQ, marker);
    op.rmxattr(::rgw::multipart::metadata_reservation_attribute);
  }

  const string *ptag = meta.ptag;
  if (!ptag && !index_op->get_optag()->empty()) {
    ptag = index_op->get_optag();
  }

  target->manifest = manifest;
  target->state = state;
  RGWObjState* current_state = target->state;
  RGWObjState no_current_version;
  if ((!target->obj.key.instance.empty() || is_olh) &&
      (meta.if_match || meta.if_nomatch)) {
    r = target->get_current_version_state(rctx.dpp, current_state, rctx.y);
    if (r == -ENOENT) {
      current_state = &no_current_version;
    } else if (r < 0) {
      return r;
    }
  }

  r = target->check_preconditions(rctx.dpp, std::nullopt, real_clock::zero(), false, meta.if_match, meta.if_nomatch, *current_state, rctx.y);
  if (r < 0) {
    return r;
  }
  bool guard = ((target->manifest) || (target->state->obj_tag.length() != 0)) && (!target->state->fake_tag);
  bool set_attr_id_tag = guard && target->obj.key.instance.empty() && (meta.if_nomatch == nullptr || meta.if_nomatch != "*"sv);
  // Append supplies a version fallback; read-bound writes retain their explicit observation.
  auto head_version = meta.head_version;
  if (!head_version && meta.appendable && state->exists && !set_attr_id_tag) {
    head_version = state->epoch;
  }
  if (head_version) {
    if (0 == *head_version) {
      return -EIO;
    }
    op.assert_exists();
    op.assert_version(*head_version);
  }

  r = target->prepare_atomic_modification(rctx.dpp, op,
        reset_obj && (!exclusive || retained_head), ptag, meta.modify_tail,
        set_attr_id_tag, rctx.y);
  if (r < 0)
    return r;

  if (meta.multipart) {
    // Even a zero-part upload needs a version that abort can check.
    cls_version_inc(op);
  }

  if (real_clock::is_zero(meta.set_mtime)) {
    meta.set_mtime = real_clock::now();
  }

  if (target->get_bucket_info().obj_lock_enabled() && target->get_bucket_info().obj_lock.has_rule() && meta.flags == PUT_OBJ_CREATE) {
    auto iter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
    if (iter == attrs.end()) {
      real_time lock_until_date = target->get_bucket_info().obj_lock.get_lock_until_date(meta.set_mtime);
      string mode = target->get_bucket_info().obj_lock.get_mode();
      RGWObjectRetention obj_retention(mode, lock_until_date);
      bufferlist bl;
      obj_retention.encode(bl);
      attrs.emplace(RGW_ATTR_OBJECT_RETENTION, std::move(bl));
    }
  }

  if (state->is_olh) {
    op.setxattr(RGW_ATTR_OLH_ID_TAG, state->olh_tag);
  }

  struct timespec mtime_ts = real_clock::to_timespec(meta.set_mtime);
  op.mtime2(&mtime_ts);

  if (meta.data) {
    /* if we want to overwrite the data, we also want to overwrite the
       xattrs, so just remove the object */
    op.write_full(*meta.data);
    if (state->compressed) {
      uint32_t alloc_hint_flags = librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE;
      op.set_alloc_hint2(0, 0, alloc_hint_flags);
    }
  }

  string etag;
  string content_type;
  string storage_class;

  map<string, bufferlist>::iterator iter;
  if (meta.rmattrs) {
    for (iter = meta.rmattrs->begin(); iter != meta.rmattrs->end(); ++iter) {
      const string& name = iter->first;
      if (name.starts_with(rgw::restore::publication_prefix)) {
        continue;
      }
      op.rmxattr(name.c_str());
    }
  }

  if (meta.manifest) {
    storage_class = meta.manifest->get_tail_placement().placement_rule.storage_class;

    /* remove existing manifest attr */
    iter = attrs.find(RGW_ATTR_MANIFEST);
    if (iter != attrs.end())
      attrs.erase(iter);

    bufferlist bl;
    encode(*meta.manifest, bl);
    attrs.emplace(RGW_ATTR_MANIFEST, std::move(bl));
  }

  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    if (!bl.length())
      continue;

    if (name.starts_with(rgw::restore::publication_prefix)) {
      const auto proof = rgw::restore::decode_publication_proof(bl);
      if (!proof) {
        return proof.error();
      }
      // Preserve the destination's existing proofs through CLS removal; never
      // import a source object's history as a newly committed publication.
      if (proof->publication != state->write_tag) {
        continue;
      }
      const auto attempt = std::string_view {name}.substr(
        std::char_traits<char>::length(rgw::restore::publication_prefix));
      const std::map<std::string, buffer::list> single {{name, bl}};
      if (const auto valid = rgw::restore::retained_publication(ref.obj, attempt, single); !valid) {
        return valid.error();
      }
    }
    op.setxattr(name.c_str(), bl);

    if (name.compare(RGW_ATTR_ETAG) == 0) {
      etag = rgw_bl_str(bl);
    } else if (name.compare(RGW_ATTR_CONTENT_TYPE) == 0) {
      content_type = rgw_bl_str(bl);
    }
  }
  if (attrs.find(RGW_ATTR_PG_VER) == attrs.end()) {
    if (capture_metadata) {
      cls_rgw_obj_store_pg_ver(op, RGW_ATTR_PG_VER, stored_pg_version);
    }
    if (!capture_metadata) {
      cls_rgw_obj_store_pg_ver(op, RGW_ATTR_PG_VER);
    }
  }

  if (attrs.find(RGW_ATTR_SOURCE_ZONE) == attrs.end()) {
    bufferlist bl;
    encode(store->svc.zone->get_zone_short_id(), bl);
    op.setxattr(RGW_ATTR_SOURCE_ZONE, bl);
  }

  // Restore may replace the index projection below, so retain the head value:
  const auto stored_storage_class = storage_class;

  if (!std::empty(stored_storage_class)) {
    bufferlist bl;
    bl.append(stored_storage_class);
    op.setxattr(RGW_ATTR_STORAGE_CLASS, bl);
  }

  /* For temporary restored copies, storage-class returned
   * in GET/list-objects should correspond to original
   * cloudtier storage class. For GET its handled in its REST
   * response by verifying RESTORE_TYPE in attrs. But the same
   * cannot be done for list-objects response and hence this
   * needs to be updated in bi entry itself.
   */
  auto attr_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);
  if (attr_iter != attrs.end()) {
    rgw::restore::RGWRestoreType rt;
    bufferlist bl = attr_iter->second;
    auto iter = bl.cbegin();
    decode(rt, iter);

    if (rt == rgw::restore::RGWRestoreType::Temporary) {
      // temporary restore; set storage-class to cloudtier storage class
      auto c_iter = attrs.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);

      if (c_iter != attrs.end()) {
        storage_class = rgw_bl_str(c_iter->second);
      }
    }
  }

  // extract restore fields for bucket index
  uint8_t idx_restore_status = 0;
  ceph::real_time idx_restore_expiry_date;
  decode_restore_index_fields(attrs, nullptr,
                              idx_restore_status, idx_restore_expiry_date);

  if (!op.size())
    return 0;

  uint64_t epoch;
  int64_t poolid;
  bool orig_exists;
  uint64_t orig_size;
  
  if (!reset_obj) {    //Multipart upload, it has immutable head. 
    orig_exists = false;
    orig_size = 0;
  } else {
    orig_exists = state->exists;
    orig_size = state->accounted_size;
  }

  bool versioned_target = (meta.olh_epoch && *meta.olh_epoch > 0) ||
                          !obj.key.instance.empty();

  bool versioned_op = (target->versioning_enabled() || is_olh || versioned_target);

  if (versioned_op) {
    index_op->set_bilog_flags(RGW_BILOG_FLAG_VERSIONED_OP);
  }

  if (!index_op->is_prepared()) {
    tracepoint(rgw_rados, prepare_enter, req_id.c_str());
    r = index_op->prepare(rctx.dpp, initialization_version ? CLS_RGW_OP_INITIALIZE :
                          meta.multipart ? CLS_RGW_OP_CREATE : CLS_RGW_OP_ADD,
                          &state->write_tag, rctx.y, meta.multipart,
                          initialization_version ? ref.ioctx.get_id() : -1,
                          initialization_version ? ref.obj.pool.ns : string {});
    tracepoint(rgw_rados, prepare_exit, req_id.c_str());
    if (r < 0)
      return r;
  }

  auto& ioctx = ref.ioctx;

  tracepoint(rgw_rados, operate_enter, req_id.c_str());
  mutation_state = MutationState::indeterminate;
  const auto pg_version_reply = capture_metadata && !attrs.contains(RGW_ATTR_PG_VER);
  r = rgw_rados_operate(rctx.dpp, ref.ioctx, ref.obj.oid, std::move(op), rctx.y,
                       pg_version_reply ? librados::OPERATION_RETURNVEC : 0, &trace, &epoch);
  if (head_version || (exclusive && retained_head)) {
    r = atomic_test_error(r);
  }
  tracepoint(rgw_rados, operate_exit, req_id.c_str());
  if (r < 0) { /* we can expect to get -ECANCELED if object was replaced under,
                or -ENOENT if was removed, or -EEXIST if it did not exist
                before and now it does */
    if (-ETIMEDOUT != r) {
      mutation_state = MutationState::not_committed;
    }

    if (r == -EEXIST && assume_noent && !exclusive && !initialization_version && accept_superseded) {
      target->invalidate_state();
      return r;
    }
    goto done_cancel;
  }

  poolid = ioctx.get_id();

  r = target->complete_atomic_modification(rctx.dpp, meta.keep_tail, rctx.y);
  if (r < 0) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: complete_atomic_modification returned r=" << r << dendl;
  }

  // A missing scalar reply cannot turn a known head ACK into a cancelled write:
  if (pg_version_reply && sizeof(uint64_t) != stored_pg_version.length()) {
    return -EIO;
  }

  /**
   * For AEAD encryption (GCM), set bucket index sizes:
   *   index_size = encrypted bytes on disk (for size_utilized)
   *   index_accounted_size = plaintext bytes (for quota/listings)
   *
   * This is consistent with compression behavior where:
   *   index_size = compressed bytes, index_accounted_size = uncompressed bytes
   *
   * For non-AEAD (CBC or unencrypted), both remain as passed in.
   */
  uint64_t index_size, index_accounted_size;
  {
    index_size = size;
    index_accounted_size = accounted_size;
    uint64_t original_size = 0;
    if (rgw_get_aead_original_size(rctx.dpp, attrs, &original_size)) {
      index_accounted_size = original_size;
    }
  }

  tracepoint(rgw_rados, complete_enter, req_id.c_str());
  {
    auto committed_attrs = reset_obj || !capture_metadata
      ? std::map<std::string, ceph::buffer::list> {}
      : state->attrset;
    uint64_t head_data_bytes = 0;

    if (capture_metadata) {
      if (reset_obj) {
        for (const auto& [name, value] : state->attrset) {
          if (name.starts_with(RGW_ATTR_OLH_PREFIX)) {
            committed_attrs.emplace(name, value);
          }
        }
      }

      if (state->is_atomic) {
        ceph::buffer::list tag;

        tag.append(state->write_tag.c_str(), 1 + std::size(state->write_tag));
        committed_attrs.insert_or_assign(RGW_ATTR_ID_TAG, tag);

        if (meta.modify_tail) {
          committed_attrs.insert_or_assign(RGW_ATTR_TAIL_TAG, std::move(tag));
        }
      }

      if (state->is_olh) {
        committed_attrs.insert_or_assign(RGW_ATTR_OLH_ID_TAG, state->olh_tag);
      }

      if (meta.rmattrs) {
        for (const auto& attr : *meta.rmattrs) {
          committed_attrs.erase(attr.first);
        }
      }

      for (const auto& [name, value] : attrs) {
        if (value.length()) {
          committed_attrs.insert_or_assign(name, value);
        }
      }

      if (!attrs.contains(RGW_ATTR_PG_VER)) {
        committed_attrs.insert_or_assign(RGW_ATTR_PG_VER, std::move(stored_pg_version));
      }

      if (!attrs.contains(RGW_ATTR_SOURCE_ZONE)) {
        ceph::buffer::list value;

        encode(store->svc.zone->get_zone_short_id(), value);
        committed_attrs.insert_or_assign(RGW_ATTR_SOURCE_ZONE, std::move(value));
      }

      if (!std::empty(stored_storage_class)) {
        ceph::buffer::list value;

        value.append(stored_storage_class);
        committed_attrs.insert_or_assign(RGW_ATTR_STORAGE_CLASS, std::move(value));
      }

      head_data_bytes = reset_obj
        ? std::uint64_t {0}
        : manifest ? manifest->get_head_size() : state->size;

      if (meta.manifest) {
        head_data_bytes = meta.manifest->get_head_size();
      }

      if (meta.data) {
        head_data_bytes = meta.data->length();
      }
    }

    const RGWRados::Bucket::UpdateIndex::CommittedMetadata committed {
      .attrs = committed_attrs,
      .pool = poolid,
      .epoch = epoch,
      .head_data_bytes = head_data_bytes
    };

    r = index_op->complete(
      rctx.dpp, committed, index_size, index_accounted_size, meta.set_mtime,
      etag, content_type, storage_class, meta.owner, meta.category,
      meta.remove_objs, rctx.y, meta.user_data, meta.appendable, log_op,
      idx_restore_status, idx_restore_expiry_date,
      versioned_op && meta.olh_epoch, &mutation_state);
  }
  tracepoint(rgw_rados, complete_exit, req_id.c_str());
  if (r < 0 && !rgw::native_commit_known(mutation_state)) {
    // The head committed; retain pending index work rather than cancel it as a no-op:
    return r;
  }

  post_commit_error = r;

  if (meta.mtime) {
    *meta.mtime = meta.set_mtime;
  }

  /* note that index_op was using state so we couldn't invalidate it earlier */
  target->invalidate_state();
  state = NULL;

  if (versioned_op && meta.olh_epoch) {
    bool add_log = log_op && store->svc.zone->need_to_log_data();
    auto olh_mutation = MutationState::not_committed;

    // The exact version exists, but it is not current until OLH linking:
    mutation_state = MutationState::indeterminate;

    r = store->set_olh(
      rctx.dpp, target->get_ctx(), target->get_bucket_info(), obj, false,
      nullptr, *meta.olh_epoch, real_time(), false, rctx.y,
      meta.zones_trace, add_log, false, &olh_mutation);

    if (0 <= r || rgw::native_commit_known(olh_mutation)) {
      mutation_state = 0 <= r ? MutationState::committed : olh_mutation;
    }

    if (r < 0) {
      return r;
    }
  }

  if (!real_clock::is_zero(meta.delete_at)) {
    rgw_obj_index_key obj_key;
    obj.key.get_index_key(&obj_key);

    r = store->obj_expirer->hint_add(rctx.dpp, meta.delete_at, obj.bucket.tenant, obj.bucket.name,
                                     obj.bucket.bucket_id, obj_key);
    if (r < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: objexp_hint_add() returned r=" << r << ", object will not get removed" << dendl;
      /* ignoring error, nothing we can do at this point */
    }
  }
  meta.canceled = false;

  /* update quota cache */
  if (meta.completeMultipart){
    store->quota_handler->update_stats(meta.bucket_owner, obj.bucket, (orig_exists ? 0 : 1),
                                     0, orig_size);
  }
  else {
    store->quota_handler->update_stats(meta.bucket_owner, obj.bucket, (orig_exists ? 0 : 1),
                                     accounted_size, orig_size);
  }
  return post_commit_error;

done_cancel:
  // if r == -ETIMEDOUT, rgw can't determine whether or not the rados op succeeded
  // we shouldn't be calling index_op->cancel() in this case
  // Instead, we should leave that pending entry in the index so than bucket listing can recover with check_disk_state() and cls_rgw_suggest_changes()
  if (r != -ETIMEDOUT) {
    int ret = index_op->cancel(rctx.dpp, meta.remove_objs, rctx.y, log_op);
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: index_op.cancel() returned ret=" << ret << dendl;
    }

    meta.canceled = true;
  }

  if (exclusive || initialization_version) {
    return r;
  }

  // Plain PUT accepts superseded writes. Append and read-bound writes retain their
  // observed generation; an index error after head ACK is not such a conflict.
  const bool generation_conflict = r == -ECANCELED || r == -ENOENT || r == -EEXIST;
  const bool append_conflict = meta.appendable && generation_conflict &&
    mutation_state == MutationState::not_committed;
  if (accept_superseded && !meta.if_match && !meta.if_nomatch && generation_conflict) {
    if (meta.mtime) {
      *meta.mtime = meta.set_mtime;
    }
    return 0;
  }

  if (meta.if_match && strcmp(meta.if_match, "*") == 0) {
    if (r == -ENOENT) {
      return -ERR_PRECONDITION_FAILED;
    }
    if (accept_superseded && r == -ECANCELED) {
      return 0;
    }
  }

  if (meta.if_nomatch && strcmp(meta.if_nomatch, "*") == 0) {
    if (r == -EEXIST) {
      return -ERR_PRECONDITION_FAILED;
    }
    if (accept_superseded && r == -ENOENT) {
      return 0;
    }
  }

  return append_conflict ? -ERR_OPERATION_ABORTED : r;
}

int RGWRados::Object::Write::write_meta(uint64_t size, uint64_t accounted_size,
                                        map<string, bufferlist>& attrs, const req_context& rctx,
                                        jspan_context& trace, bool log_op)
{
  result.mutation_state = MutationState::not_committed;

  RGWBucketInfo& bucket_info = target->get_bucket_info();

  RGWRados::Bucket bop(target->get_store(), bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, target->get_obj());
  index_op.set_zones_trace(meta.zones_trace);
  
  const bool initialization = meta.multipart_reservation.has_value();
  const bool accept_superseded = !meta.appendable && !meta.head_version;
  // A read-bound write names an existing head, including distinct null/OLH cache aliases.
  bool assume_noent = !meta.head_version && !meta.if_match && !meta.if_nomatch;
  int r = 0;
  if (assume_noent) {
    r = _do_write_meta(size, accounted_size, attrs, assume_noent, (void *)&index_op, rctx, trace, log_op);
    if (r == -EEXIST && MutationState::not_committed == result.mutation_state &&
        !(meta.flags & PUT_OBJ_EXCL) && !initialization && accept_superseded) {
      assume_noent = false;
    }
  }
  if (!assume_noent) {
    r = _do_write_meta(size, accounted_size, attrs, assume_noent, (void *)&index_op, rctx, trace, log_op);
  }
  return r;
}

class RGWRadosPutObj : public RGWHTTPStreamRWRequest::ReceiveCB
{
  const DoutPrefixProvider *dpp;
  CephContext* cct;
  rgw::DataProcessor *filter;
  boost::optional<RGWPutObj_Compress>& compressor;
  bool try_etag_verify;
  rgw::putobj::etag_verifier_ptr etag_verifier;
  boost::optional<rgw::putobj::ChunkProcessor> buffering;
  CompressorRef& plugin;
  void (*progress_cb)(off_t, void *);
  void *progress_data;
  bufferlist extra_data_bl, manifest_bl;
  std::optional<RGWCompressionInfo> compression_info;
  uint64_t extra_data_left{0};
  bool need_to_process_attrs{true};
  uint64_t data_len{0};
  map<string, bufferlist> src_attrs;
  uint64_t ofs{0};
  uint64_t lofs{0}; /* logical ofs */
  std::function<int(map<string, bufferlist>&)> attrs_handler;
  /*
    src_bucket_perms, if provided, serves as a fallback mechanism to validate the
    source bucket's ACL before initiating the fetch operation. It ensures
    backward compatibility with legacy implementations where the `rgwx-perm-check-uid`
    arg might not be honored, and the destination zone does not return the
    `x-rgw-perm-checked` header, which confirms that the source object's
    permissions were validated against the specified `rgwx-perm-check-uid`.

    @todo drop src_bucket_perms and src_obj in T+2 release.
  */
 const rgw_obj& src_obj;
 const RGWUserPermHandler::Bucket* const src_bucket_perms;

public:
  RGWRadosPutObj(const DoutPrefixProvider *dpp,
                 CephContext* cct,
                 CompressorRef& plugin,
                 boost::optional<RGWPutObj_Compress>& compressor,
                 rgw::DataProcessor *p,
                 void (*_progress_cb)(off_t, void *),
                 void *_progress_data,
                 std::function<int(map<string, bufferlist>&)> _attrs_handler,
                 const rgw_obj& src_obj,
                 const RGWUserPermHandler::Bucket* _src_bucket_perms = nullptr) :
                       dpp(dpp),
                       cct(cct),
                       filter(p),
                       compressor(compressor),
                       try_etag_verify(cct->_conf->rgw_sync_obj_etag_verify),
                       plugin(plugin),
                       progress_cb(_progress_cb),
                       progress_data(_progress_data),
                       attrs_handler(std::move(_attrs_handler)),
                       src_obj(src_obj),
                       src_bucket_perms(_src_bucket_perms) {}


  int process_attrs(void) {
    bool encrypted = false;
    if (extra_data_bl.length()) {
      JSONParser jp;
      if (!jp.parse(extra_data_bl.c_str(), extra_data_bl.length())) {
        ldpp_dout(dpp, 0) << "failed to parse response extra data. len=" << extra_data_bl.length() << " data=" << extra_data_bl.c_str() << dendl;
        return -EIO;
      }

      JSONDecoder::decode_json("attrs", src_attrs, &jp);

      encrypted = src_attrs.count(RGW_ATTR_CRYPT_MODE);
      if (encrypted) {
        // we won't have access to the decrypted data for checksumming
        try_etag_verify = false;
      }

      // if the object is both compressed and encrypted, it was transferred
      // in its encrypted+compressed form. we need to preserve the original
      // RGW_ATTR_COMPRESSION instead of falling back to default compression
      // settings
      auto iter = src_attrs.find(RGW_ATTR_COMPRESSION);
      if (iter != src_attrs.end() && !encrypted) {
        const bufferlist bl = std::move(iter->second);
        src_attrs.erase(iter); // don't preserve source compression info

        if (try_etag_verify) {
          // if we're trying to verify etags, we need to convert compressed
          // ranges in the manifest back into logical multipart part offsets
          RGWCompressionInfo info;
          bool compressed = false;
          int r = rgw_compression_info_from_attr(bl, compressed, info);
          if (r < 0) {
            ldpp_dout(dpp, 4) << "failed to decode compression info, "
                "disabling etag verification" << dendl;
            try_etag_verify = false;
          } else if (compressed) {
            compression_info = std::move(info);
          }
        }
      }

      /* We need the manifest to recompute the ETag for verification */
      iter = src_attrs.find(RGW_ATTR_MANIFEST);
      if (iter != src_attrs.end()) {
        manifest_bl = std::move(iter->second);
        src_attrs.erase(iter);

        // if the source object was encrypted, preserve the part lengths from
        // the original object's manifest in RGW_ATTR_CRYPT_PARTS. if the object
        // already replicated and has the RGW_ATTR_CRYPT_PARTS attr, preserve it
        if (src_attrs.count(RGW_ATTR_CRYPT_MODE) &&
            !src_attrs.count(RGW_ATTR_CRYPT_PARTS)) {
          std::vector<uint64_t> parts_len;
          int r = RGWGetObj_BlockDecrypt::read_manifest_parts(dpp, manifest_bl,
                                                              parts_len);
          if (r < 0) {
            ldpp_dout(dpp, 4) << "failed to read part lengths from the manifest" << dendl;
          } else {
            // store the encoded part lenghts in RGW_ATTR_CRYPT_PARTS
            bufferlist parts_bl;
            encode(parts_len, parts_bl);
            src_attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
          }
        }
      }

      // filter out olh attributes
      iter = src_attrs.lower_bound(RGW_ATTR_OLH_PREFIX);
      while (iter != src_attrs.end()) {
        if (!boost::algorithm::starts_with(iter->first, RGW_ATTR_OLH_PREFIX)) {
          break;
        }
        iter = src_attrs.erase(iter);
      }
    }

    int ret = attrs_handler(src_attrs);
    if (ret < 0) {
      return ret;
    }

    // do not compress if object is encrypted
    if (plugin && !encrypted) {
      compressor = boost::in_place(cct, plugin, filter);
      // add a filter that buffers data so we don't try to compress tiny blocks.
      // libcurl reads in 16k at a time, and we need at least 64k to get a good
      // compression ratio
      constexpr unsigned buffer_size = 512 * 1024;
      buffering = boost::in_place(&*compressor, buffer_size);
      filter = &*buffering;
    }

    if (try_etag_verify) {
      ret = rgw::putobj::create_etag_verifier(dpp, cct, filter, manifest_bl,
                                              compression_info,
                                              etag_verifier);
      if (ret < 0) {
        ldpp_dout(dpp, 4) << "failed to initial etag verifier, "
            "disabling etag verification" << dendl;
      } else {
        filter = etag_verifier.get();
      }
    }

    need_to_process_attrs = false;

    return 0;
  }

  int handle_data(bufferlist& bl, bool *pause) override {
    if (progress_cb) {
      progress_cb(data_len, progress_data);
    }
    if (extra_data_left) {
      uint64_t extra_len = bl.length();
      if (extra_len > extra_data_left)
        extra_len = extra_data_left;

      bufferlist extra;
      bl.splice(0, extra_len, &extra);
      extra_data_bl.append(extra);

      extra_data_left -= extra_len;
      if (extra_data_left == 0) {
        int res = process_attrs();
        if (res < 0)
          return res;
      }
      ofs += extra_len;
      if (bl.length() == 0) {
        return 0;
      }
    }
    if (need_to_process_attrs) {
      /* need to call process_attrs() even if we don't get any attrs,
       * need it to call attrs_handler().
       */
      int res = process_attrs();
      if (res < 0) {
        return res;
      }
    }

    ceph_assert(uint64_t(ofs) >= extra_data_len);

    uint64_t size = bl.length();
    ofs += size;

    const uint64_t lofs = data_len;
    data_len += size;

    return filter->process(std::move(bl), lofs);
  }

  int flush() {
    if (extra_data_left) {
      return -EIO;
    }
    // Empty bodies still initialize the writer and its filters exactly once.
    if (need_to_process_attrs) {
      const int ret = process_attrs();
      if (ret < 0) {
        return ret;
      }
    }
    return filter->process({}, data_len);
  }

  bufferlist& get_extra_data() { return extra_data_bl; }

  map<string, bufferlist>& get_attrs() { return src_attrs; }

  void set_extra_data_len(uint64_t len) override {
    extra_data_left = len;
    RGWHTTPStreamRWRequest::ReceiveCB::set_extra_data_len(len);
  }

  uint64_t get_data_len() {
    return data_len;
  }

  std::string get_verifier_etag() {
    if (etag_verifier) {
      etag_verifier->calculate_etag();
      return etag_verifier->get_calculated_etag();
    } else {
      return "";
    }
  }

  int handle_headers(const map<string, string>& headers, int http_status) override {
    if (http_status == 503) {
      return -EBUSY;
    }

    if (src_bucket_perms && http_status != 403 && http_status != 401) {
      auto iter = headers.find("RGWX_PERM_CHECKED");
      // if the header is not present, we need to check the ACL
      // of the source bucket against the fallback UID
      if (iter == headers.end()) {
        // old ACL should still win s3:ReplicateObject
        if (!src_bucket_perms->verify_bucket_permission(src_obj.key, rgw::IAM::s3ReplicateObject)) {
          ldpp_dout(dpp, 4) << "ERROR: " << __func__ << "(): fallback permission check denied" << dendl;
          return -EACCES;
        }
      }
    }

    return 0;
  }
};

/*
 * prepare attrset depending on attrs_mod.
 */
static void set_copy_attrs(map<string, bufferlist>& src_attrs,
                           map<string, bufferlist>& attrs,
                           RGWRados::AttrsMod attrs_mod)
{
  switch (attrs_mod) {
  case RGWRados::ATTRSMOD_NONE:
    {
      auto tags = attrs.extract(RGW_ATTR_TAGS);
      attrs = src_attrs;
      if (!tags.empty()) {
        attrs[RGW_ATTR_TAGS] = std::move(tags.mapped());
      }
    }
    break;
  case RGWRados::ATTRSMOD_REPLACE:
    if (!attrs[RGW_ATTR_ETAG].length()) {
      attrs[RGW_ATTR_ETAG] = src_attrs[RGW_ATTR_ETAG];
    }
    if (!attrs[RGW_ATTR_TAIL_TAG].length()) {
      auto ttiter = src_attrs.find(RGW_ATTR_TAIL_TAG);
      if (ttiter != src_attrs.end()) {
        attrs[RGW_ATTR_TAIL_TAG] = src_attrs[RGW_ATTR_TAIL_TAG];
      }
    }
    // the tag-set is copied from the source unless the request replaced it
    if (attrs.find(RGW_ATTR_TAGS) == attrs.end()) {
      auto titer = src_attrs.find(RGW_ATTR_TAGS);
      if (titer != src_attrs.end()) {
        attrs[RGW_ATTR_TAGS] = titer->second;
      }
    }
    break;
  case RGWRados::ATTRSMOD_MERGE:
    for (map<string, bufferlist>::iterator it = src_attrs.begin(); it != src_attrs.end(); ++it) {
      if (attrs.find(it->first) == attrs.end()) {
       attrs[it->first] = it->second;
      }
    }
    break;
  }
}

int RGWRados::rewrite_obj(RGWBucketInfo& dest_bucket_info, const rgw_obj& obj, const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWObjectCtx octx(this->driver);
  rgw::sal::Attrs attrset;
  uint64_t obj_size;
  ceph::real_time mtime;
  RGWRados::Object op_target(this, dest_bucket_info, octx, obj);
  RGWRados::Object::Read read_op(&op_target);

  read_op.params.attrs = &attrset;
  read_op.params.obj_size = &obj_size;
  read_op.params.lastmod = &mtime;

  int ret = read_op.prepare(y, dpp);
  if (ret < 0)
    return ret;

  attrset.erase(RGW_ATTR_ID_TAG);
  attrset.erase(RGW_ATTR_TAIL_TAG);
  attrset.erase(RGW_ATTR_STORAGE_CLASS);
  attrset.erase(RGW_ATTR_SHARE_MANIFEST);
  attrset.erase(RGW_ATTR_BLAKE3);

  ACLOwner owner;
  if (auto i = attrset.find(RGW_ATTR_ACL); i != attrset.end()) {
    (void) decode_policy(dpp, i->second, &owner);
  }

  return copy_obj_data(octx, owner, dest_bucket_info,
                       dest_bucket_info.placement_rule,
                       read_op, obj_size - 1, obj, NULL, mtime,
                       attrset, 0, real_time(), NULL, NULL, NULL, NULL, dpp, y);
}


int RGWRados::reindex_obj(rgw::sal::Driver* driver,
			  RGWBucketInfo& bucket_info,
			  const rgw_obj& head_obj,
			  const DoutPrefixProvider* dpp,
			  optional_yield y)
{
  // used for trimming pending entries; max value means all versions trimmed
  const uint64_t max_ver = std::numeric_limits<uint64_t>::max();
  // used for linking an olh
  const std::string empty_op_tag = "";

  int ret;
  RGWObjectCtx obj_ctx(driver);

  // aids in printing out name of bucket/object
  auto p = [](const rgw_obj& o) -> std::string {
    std::stringstream ss;
    ss << o.bucket.name << ':' << o.key;
    return ss.str();
  };

  // since the code for linking a versioned object and adding a delete
  // marker is so similar, we bring the common OLH-handling code into
  // this lambda
  auto link_helper = [&](const bool is_delete_marker,
			 rgw_bucket_dir_entry_meta& meta,
			 const std::string& log_tag) -> int {
    int ret = 0;

    // convert the head object name into the OLH object by removing
    // the instance info
    rgw_obj olh_obj = head_obj;
    olh_obj.key.instance.clear();

    RGWObjState* olh_state { nullptr };
    RGWObjManifest* olh_manifest { nullptr }; // we don't use, but must send in
    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj,
			&olh_state, &olh_manifest,
			false, // don't follow olh
			y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag << " get_obj_state on OLH object " <<
	olh_obj.key << " returned: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // In order to update the data in the OLH object we're calling
    // bucket_index_link_olh followed by bucket_index_trim_olh_log
    // since that churns metadata less than a call to set_olh
    // would. bucket_index_link_olh does leave entries in the OLH
    // object's pending log since normally OLH updates are paired with
    // other ops, but we remove such entries below.
    ret = bucket_index_link_olh(dpp,
				bucket_info,
				*olh_state,
				head_obj,
				is_delete_marker,
				empty_op_tag,
				&meta,
				0, // zero olh_epoch means calculated in CLS
				ceph::real_clock::zero(), // unmod_since
				true, // high_precision_time
				y,
				nullptr, // zones trace
				false); // log data change
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag << " set_index_link_olh returned: " <<
	cpp_strerror(-ret) << dendl;
      return ret;
    }

    // bucket_)index_link_olh leaves a pending_log entry in the OLH;
    // this trims it out
    ret = bucket_index_trim_olh_log(dpp,
				    bucket_info,
				    *olh_state,
				    head_obj,
				    max_ver,
				    y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag <<
	" bucket_index_trim_olh_log returned: " <<
	cpp_strerror(-ret) << dendl;
      return ret;
    }

    return 0;
  }; // link_helper lambda

  librados::IoCtx head_obj_ctx;
  ret = get_obj_head_ioctx(dpp, bucket_info, head_obj, &head_obj_ctx);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": get_obj_head_ioctx for " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  const int64_t pool_id = head_obj_ctx.get_id();
  const bool is_versioned = bucket_info.versioned();
  const bool has_instance = ! head_obj.key.instance.empty();

  ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": reindexing " <<
    p(head_obj) << dendl;

  RGWObjState *head_state { nullptr };
  RGWObjManifest *head_manifest { nullptr };

  // if head_obj does not exist does not return -ENOENT but instead
  // sets head_state->exists to false
  ret = get_obj_state(dpp, &obj_ctx, bucket_info, head_obj,
		      &head_state, &head_manifest,
		      false, // don't follow olh
		      y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": get_obj_state on " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  if (! head_state->exists && is_versioned && has_instance) {
    // head object does not exist if it's a delete marker; handle here
    // and return
    ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": indexing " <<
      p(head_obj) << " as delete marker" << dendl;

    // empty metadata object is fine for delete marker
    rgw_bucket_dir_entry_meta meta;

    return link_helper(true, meta, "set delete marker");
  } else if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": unable to complete stat of " << p(head_obj) << "; returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  // data we'll pull from head object xattrs
  std::string etag;
  std::string content_type;
  std::string storage_class;
  bool found_acl = false;
  bufferlist acl_bl;
  bool found_olh_info { false };
  bufferlist olh_info_bl;
  bool appendable { false };
  bufferlist part_num_bl;

  rgw::sal::Attrs& attr_set = head_state->attrset;
  read_attr(attr_set, RGW_ATTR_ETAG, etag);
  read_attr(attr_set, RGW_ATTR_CONTENT_TYPE, content_type);
  read_attr(attr_set, RGW_ATTR_STORAGE_CLASS, storage_class);
  read_attr(attr_set, RGW_ATTR_ACL, acl_bl, &found_acl);
  read_attr(attr_set, RGW_ATTR_OLH_INFO, olh_info_bl, &found_olh_info);
  read_attr(attr_set, RGW_ATTR_APPEND_PART_NUM, part_num_bl, &appendable);

  // extract restore fields for bucket index
  uint8_t idx_restore_status = 0;
  ceph::real_time idx_restore_expiry_date;
  decode_restore_index_fields(attr_set, nullptr,
                              idx_restore_status, idx_restore_expiry_date);

  // check for a pure OLH object and if so exit early
  if (found_olh_info) {
    try {
      auto iter = olh_info_bl.cbegin();
      RGWOLHInfo info;
      decode(info, iter);
      if (! info.target.key.instance.empty()) {
	// since there is a listed instance this appears to be a pure
	// OLH (i.e., no data); we won't index as we index actual
	// objects with data and set the OLH then
	ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": " <<
	  p(head_obj) << " appears to be a pure OLH object; ignoring" << dendl;
	return 0;
      }
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": unable to decode OLH info for " << p(head_obj) << dendl;
      return -EIO;
    }
  }

  ACLOwner owner;
  if (found_acl) {
    (void) decode_policy(dpp, acl_bl, &owner);
  }

  rgw_rados_ref bucket_ref;
  ret = svc.bi_rados->open_bucket_index_shard(dpp, 
					      bucket_info, 
					      head_obj.get_hash_object(), 
					      &bucket_ref, 
					      nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to determine bucket index shard"
                      << dendl;
    return ret;
  }

  // validate bucket index shard existence before attempting reindex
  ret = bucket_ref.ioctx.stat(bucket_ref.obj.oid, NULL, NULL);
  if (ret == -ENOENT) {
    ldpp_dout(dpp, 10) << "INFO: bucket index shard " << bucket_ref.obj.oid
                       << " missing, creating..." << dendl;
    int create_ret = svc.bi_rados->init_index(dpp, 
					      y, 
					      bucket_info, 
					      bucket_info.layout.current_index, 
					      false);

    if (create_ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to create bucket index" << dendl;
      return create_ret;
    }
  } else if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to stat bucket index shard: "
                      << cpp_strerror(-ret) << dendl;
    return ret;
  }

  Bucket bkt(this, bucket_info);
  RGWRados::Bucket::UpdateIndex update_idx(&bkt, head_obj);

  // Preserve the object category
  const RGWObjCategory category = (head_manifest && head_manifest->is_tier_type_s3()) ?
				  RGWObjCategory::CloudTiered : RGWObjCategory::Main;

  // note: we can skip calling prepare() since there's no transaction
  // and we don't specify a write tag (i.e., transaction tag)
  const RGWRados::Bucket::UpdateIndex::CommittedMetadata committed {
    .attrs = attr_set,
    .pool = pool_id,
    .epoch = head_state->epoch,
    .head_data_bytes = head_manifest
      ? head_manifest->get_head_size()
      : head_state->size
  };

  ret = update_idx.complete(dpp,
			    committed,
			    head_state->size,
			    head_state->accounted_size,
			    head_state->mtime,
			    etag,
			    content_type,
			    storage_class,
			    owner,
			    category, // RGWObjCategory category,
			    nullptr, // remove_objs list
			    y,
			    nullptr, // user data string
			    appendable,
			    true, // log_op
			    idx_restore_status,
			    idx_restore_expiry_date);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": update index complete for " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  if (bucket_info.versioned()) {
    ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": since " <<
      bucket_info.bucket << " appears to be versioned, setting OLH for " <<
      p(head_obj) << dendl;

    // write OLH and instance entries
    rgw_bucket_dir_entry_meta meta;
    meta.category = category;
    meta.mtime = head_state->mtime;
    meta.size = head_state->size;
    meta.accounted_size = head_state->accounted_size;
    meta.etag = etag;
    meta.content_type = content_type;
    meta.appendable = appendable;
    meta.restore_status = idx_restore_status;
    meta.restore_expiry_date = idx_restore_expiry_date;

    ret = link_helper(false, meta, "linking version");
  } // if bucket is versioned

  return ret;
} // RGWRados::reindex_obj


struct obj_time_weight {
  real_time mtime;
  uint32_t zone_short_id;
  uint64_t pg_ver;
  bool high_precision;

  obj_time_weight() : zone_short_id(0), pg_ver(0), high_precision(false) {}

  bool compare_low_precision(const obj_time_weight& rhs) {
    struct timespec l = ceph::real_clock::to_timespec(mtime);
    struct timespec r = ceph::real_clock::to_timespec(rhs.mtime);
    l.tv_nsec = 0;
    r.tv_nsec = 0;
    if (l > r) {
      return false;
    }
    if (l < r) {
      return true;
    }
    if (!zone_short_id || !rhs.zone_short_id) {
      /* don't compare zone ids, if one wasn't provided */
      return false;
    }
    if (zone_short_id != rhs.zone_short_id) {
      return (zone_short_id < rhs.zone_short_id);
    }
    return (pg_ver < rhs.pg_ver);

  }

  bool operator<(const obj_time_weight& rhs) {
    if (!high_precision || !rhs.high_precision) {
      return compare_low_precision(rhs);
    }
    if (mtime > rhs.mtime) {
      return false;
    }
    if (mtime < rhs.mtime) {
      return true;
    }
    if (!zone_short_id || !rhs.zone_short_id) {
      /* don't compare zone ids, if one wasn't provided */
      return false;
    }
    if (zone_short_id != rhs.zone_short_id) {
      return (zone_short_id < rhs.zone_short_id);
    }
    return (pg_ver < rhs.pg_ver);
  }

  void init(const real_time& _mtime, uint32_t _short_id, uint64_t _pg_ver) {
    mtime = _mtime;
    zone_short_id = _short_id;
    pg_ver = _pg_ver;
  }

  void init(RGWObjState *state) {
    mtime = state->mtime;
    zone_short_id = state->zone_short_id;
    pg_ver = state->pg_ver;
    bufferlist bl;
    if (state->get_attr(RGW_ATTR_INTERNAL_MTIME, bl)) {
      try {
        auto iter = bl.cbegin();
        real_time internal_mtime;
        decode(internal_mtime, iter);
        if (internal_mtime > mtime) {
          mtime = internal_mtime;
        }
      } catch (buffer::error& err) {
      }
    }
  }
};

inline ostream& operator<<(ostream& out, const obj_time_weight &o) {
  out << o.mtime;

  if (o.zone_short_id != 0 || o.pg_ver != 0) {
    out << "[zid=" << o.zone_short_id << ", pgv=" << o.pg_ver << "]";
  }

  return out;
}

class RGWGetExtraDataCB : public RGWHTTPStreamRWRequest::ReceiveCB {
  bufferlist extra_data;
public:
  RGWGetExtraDataCB() {}
  int handle_data(bufferlist& bl, bool *pause) override {
    int bl_len = (int)bl.length();
    if (extra_data.length() < extra_data_len) {
      off_t max = extra_data_len - extra_data.length();
      if (max > bl_len) {
        max = bl_len;
      }
      bl.splice(0, max, &extra_data);
    }
    return bl_len;
  }

  bufferlist& get_extra_data() {
    return extra_data;
  }
};

int RGWRados::stat_remote_obj(const DoutPrefixProvider *dpp,
               RGWObjectCtx& obj_ctx,
               const rgw_owner* user_id,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& src_obj,
               const RGWBucketInfo *src_bucket_info,
               real_time *src_mtime,
               uint64_t *psize,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               map<string, bufferlist> *pattrs,
               map<string, string> *pheaders,
               string *version_id,
               string *ptag,
               string *petag, optional_yield y)
{
  /* source is in a different zonegroup, copy from there */

  RGWRESTStreamRWRequest *in_stream_req;
  string tag;
  map<string, bufferlist> src_attrs;
  append_rand_alpha(cct, tag, tag, 32);
  obj_time_weight set_mtime_weight;
  set_mtime_weight.high_precision = high_precision_time;

  RGWRESTConn *conn;
  if (source_zone.empty()) {
    if (!src_bucket_info || src_bucket_info->zonegroup.empty()) {
      /* source is in the master zonegroup */
      conn = svc.zone->get_master_conn();
    } else {
      auto& zonegroup_conn_map = svc.zone->get_zonegroup_conn_map();
      map<string, RGWRESTConn *>::iterator iter = zonegroup_conn_map.find(src_bucket_info->zonegroup);
      if (iter == zonegroup_conn_map.end()) {
        ldpp_dout(dpp, 0) << "could not find zonegroup connection to zonegroup: " << source_zone << dendl;
        return -ENOENT;
      }
      conn = iter->second;
    }
  } else {
    auto& zone_conn_map = svc.zone->get_zone_conn_map();
    auto iter = zone_conn_map.find(source_zone);
    if (iter == zone_conn_map.end()) {
      ldpp_dout(dpp, 0) << "could not find zone connection to zone: " << source_zone << dendl;
      return -ENOENT;
    }
    conn = iter->second;
  }

  RGWGetExtraDataCB cb;
  map<string, string> req_headers;
  real_time set_mtime;

  const real_time *pmod = mod_ptr;

  obj_time_weight dest_mtime_weight;

  constexpr bool prepend_meta = true;
  constexpr bool get_op = true;
  constexpr bool rgwx_stat = true;
  constexpr bool sync_manifest = true;
  constexpr bool skip_decrypt = true;
  constexpr bool sync_cloudtiered = true;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    int ret = conn->get_obj(dpp, user_id, nullptr, info, src_obj, pmod, unmod_ptr,
                            dest_mtime_weight.zone_short_id, dest_mtime_weight.pg_ver,
                            prepend_meta, get_op, rgwx_stat,
                            sync_manifest, skip_decrypt, nullptr, sync_cloudtiered,
                            true, &cb, &in_stream_req);
    if (ret < 0) {
      return ret;
    }

    ret = conn->complete_request(dpp, in_stream_req, nullptr, &set_mtime, psize,
                                 nullptr, pheaders, y);
    if (ret < 0) {
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to fetch object from remote. retries=" << tries << dendl;
        continue;
      }
      return ret;
    }
    break;
  }

  bufferlist& extra_data_bl = cb.get_extra_data();
  if (extra_data_bl.length()) {
    JSONParser jp;
    if (!jp.parse(extra_data_bl.c_str(), extra_data_bl.length())) {
      ldpp_dout(dpp, 0) << "failed to parse response extra data. len=" << extra_data_bl.length() << " data=" << extra_data_bl.c_str() << dendl;
      return -EIO;
    }

    JSONDecoder::decode_json("attrs", src_attrs, &jp);

    src_attrs.erase(RGW_ATTR_MANIFEST); // not interested in original object layout
  }

  if (src_mtime) {
    *src_mtime = set_mtime;
  }

  if (petag) {
    map<string, bufferlist>::iterator iter = src_attrs.find(RGW_ATTR_ETAG);
    if (iter != src_attrs.end()) {
      bufferlist& etagbl = iter->second;
      *petag = etagbl.to_str();
      while (petag->size() > 0 && (*petag)[petag->size() - 1] == '\0') {
        *petag = petag->substr(0, petag->size() - 1);
      }
    }
  }

  if (pattrs) {
    *pattrs = std::move(src_attrs);
  }

  return 0;
}

int RGWFetchObjFilter_Default::filter(CephContext *cct,
                                      const rgw_obj_key& source_key,
                                      const RGWBucketInfo& dest_bucket_info,
                                      std::optional<rgw_placement_rule> dest_placement_rule,
                                      const map<string, bufferlist>& obj_attrs,
				      std::optional<rgw_user> *poverride_owner,
                                      const rgw_placement_rule **prule)
{
  const rgw_placement_rule *ptail_rule = (dest_placement_rule ? &(*dest_placement_rule) : nullptr);
  if (!ptail_rule) {
    auto iter = obj_attrs.find(RGW_ATTR_STORAGE_CLASS);
    if (iter != obj_attrs.end()) {
      dest_rule.storage_class = iter->second.to_str();
      dest_rule.inherit_from(dest_bucket_info.placement_rule);
      ptail_rule = &dest_rule;
    } else {
      ptail_rule = &dest_bucket_info.placement_rule;
    }
  }
  *prule = ptail_rule;
  return 0;
}

int RGWRados::fetch_remote_obj(RGWObjectCtx& dest_obj_ctx,
               const rgw_owner* user_id,
               const rgw_user* perm_check_uid,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& dest_obj,
               const rgw_obj& src_obj,
               RGWBucketInfo& dest_bucket_info,
               RGWBucketInfo *src_bucket_info,
               std::optional<rgw_placement_rule> dest_placement_rule,
               real_time *src_mtime,
               real_time *mtime,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               AttrsMod attrs_mod,
               bool copy_if_newer,
               rgw::sal::Attrs& attrs,
               RGWObjCategory category,
               std::optional<uint64_t> olh_epoch,
	       real_time delete_at,
               string *ptag,
               string *petag,
               void (*progress_cb)(off_t, void *),
               void *progress_data,
               const req_context& rctx,
               RGWFetchObjFilter *filter,
               bool stat_follow_olh,
               const rgw_obj& stat_dest_obj,
               std::optional<rgw_zone_set_entry> source_trace_entry,
               rgw_zone_set *zones_trace,
               std::optional<uint64_t>* bytes_transferred,
               bool keep_tags)
{
  /* source is in a different zonegroup, copy from there */

  RGWRESTStreamRWRequest *in_stream_req;
  string tag;
  int i;
  append_rand_alpha(cct, tag, tag, 32);
  obj_time_weight set_mtime_weight;
  set_mtime_weight.high_precision = high_precision_time;
  int ret;
  const string fetched_obj = fmt::format(
    "object(src={}:{}, dest={}:{})", src_obj.bucket.bucket_id, src_obj.key.name,
    dest_obj.bucket.bucket_id, dest_obj.key.name
  );

  // use an empty owner until we decode RGW_ATTR_ACL
  ACLOwner owner;
  RGWAccessControlPolicy policy;

  rgw::BlockingAioThrottle aio(cct->_conf->rgw_put_obj_min_window_size);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};
  AtomicObjectProcessor processor(&aio, this, dest_bucket_info, nullptr,
                                  owner, dest_obj_ctx, dest_obj, olh_epoch,
				  tag, rctx.dpp, rctx.y, no_trace);
  RGWRESTConn *conn;
  auto& zone_conn_map = svc.zone->get_zone_conn_map();
  auto& zonegroup_conn_map = svc.zone->get_zonegroup_conn_map();
  if (source_zone.empty()) {
    if (!src_bucket_info || src_bucket_info->zonegroup.empty()) {
      /* source is in the master zonegroup */
      conn = svc.zone->get_master_conn();
    } else {
      map<string, RGWRESTConn *>::iterator iter = zonegroup_conn_map.find(src_bucket_info->zonegroup);
      if (iter == zonegroup_conn_map.end()) {
        ldpp_dout(rctx.dpp, 0) << "could not find zonegroup connection to zonegroup: " << source_zone << dendl;
        return -ENOENT;
      }
      conn = iter->second;
    }
  } else {
    auto iter = zone_conn_map.find(source_zone);
    if (iter == zone_conn_map.end()) {
      ldpp_dout(rctx.dpp, 0) << "could not find zone connection to zone: " << source_zone << dendl;
      return -ENOENT;
    }
    conn = iter->second;
  }

  boost::optional<RGWPutObj_Compress> compressor;
  CompressorRef plugin;

  RGWFetchObjFilter_Default source_filter;
  if (!filter) {
    filter = &source_filter;
  }

  std::optional<rgw_user> override_owner;

  // load src bucket perm handler for backward compatibility
  // @todo drop me in t+2 release.
  std::optional<RGWUserPermHandler::Bucket> src_bucket_perms;
  if (perm_check_uid) {
    std::unique_ptr<rgw::sal::Bucket> src_bucket;
    ret = driver->load_bucket(rctx.dpp, src_obj.bucket, &src_bucket, rctx.y);
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to load src bucket=" << src_obj << " ret=" << ret << dendl;
      return ret;
    }

    RGWUserPermHandler user_perms(rctx.dpp, driver, cct, *perm_check_uid);
    ret = user_perms.init();
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to init user perms for: " << src_obj << " ret=" << ret << dendl;
      return ret;
    }

    src_bucket_perms.emplace();
    ret = user_perms.init_bucket(src_bucket->get_info(), src_bucket->get_attrs(), &*src_bucket_perms);
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to init bucket perms for: " << src_obj << " ret=" << ret << dendl;
      return ret;
    }
  }

  RGWRadosPutObj cb(rctx.dpp, cct, plugin, compressor, &processor, progress_cb, progress_data,
                    [&](map<string, bufferlist>& obj_attrs) {
                      const rgw_placement_rule *ptail_rule;

                      int ret = filter->filter(cct,
                                               src_obj.key,
                                               dest_bucket_info,
                                               dest_placement_rule,
                                               obj_attrs,
					       &override_owner,
                                               &ptail_rule);
                      if (ret < 0) {
                        ldpp_dout(rctx.dpp, 5) << "Aborting fetch: source " << fetched_obj
                          << " filter returned ret=" << ret << dendl;
                        return ret;
                      }

                      processor.set_tail_placement(*ptail_rule);

                      const auto& compression_type = svc.zone->get_zone_params().get_compression_type(*ptail_rule);
                      if (compression_type != "none") {
                        plugin = Compressor::create(cct, compression_type);
                        if (!plugin) {
                          ldpp_dout(rctx.dpp, 1) << "Cannot load plugin for compression type "
                                        << compression_type << dendl;
                        }
                      }

                      ret = processor.prepare(rctx.y);
                      if (ret < 0) {
                        return ret;
                      }
                      return 0;
                    }, src_obj, src_bucket_perms ? &*src_bucket_perms : nullptr);

  string etag;
  real_time set_mtime;
  uint64_t accounted_size = 0;

  RGWObjState *dest_state = NULL;
  RGWObjManifest *manifest = nullptr;

  const real_time *pmod = mod_ptr;

  obj_time_weight dest_mtime_weight;
  rgw_zone_set_entry dst_zone_trace(svc.zone->get_zone().id, dest_bucket_info.bucket.get_key());

  if (copy_if_newer) {
    /* need to get mtime for destination */
    ret = get_obj_state(rctx.dpp, &dest_obj_ctx, dest_bucket_info, stat_dest_obj, &dest_state, &manifest, stat_follow_olh, rctx.y);
    if (ret < 0)
      goto set_err_state;

    if (!real_clock::is_zero(dest_state->mtime)) {
      dest_mtime_weight.init(dest_state);
      pmod = &dest_mtime_weight.mtime;
    }
  }

  static constexpr bool prepend_meta = true;
  static constexpr bool get_op = true;
  static constexpr bool rgwx_stat = false;
  static constexpr bool sync_manifest = true;
  static constexpr bool skip_decrypt = true;
  static constexpr bool sync_cloudtiered = true;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    ret = conn->get_obj(rctx.dpp, user_id, perm_check_uid, info, src_obj, pmod, unmod_ptr,
                        dest_mtime_weight.zone_short_id, dest_mtime_weight.pg_ver, prepend_meta, get_op, rgwx_stat,
                        sync_manifest, skip_decrypt, &dst_zone_trace,
                        sync_cloudtiered, true,
                        &cb, &in_stream_req);
    if (ret < 0) {
      goto set_err_state;
    }

    ret = conn->complete_request(rctx.dpp, in_stream_req, &etag, &set_mtime,
                                 &accounted_size, nullptr, nullptr, rctx.y);
    if (ret < 0) {
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(rctx.dpp, 20) << __func__ << "(): failed to fetch " << fetched_obj
                                << " from remote. retries=" << tries << dendl;
        continue;
      }
      goto set_err_state;
    }
    break;
  }
  ret = cb.flush();
  if (ret < 0) {
    goto set_err_state;
  }
  if (cb.get_data_len() != accounted_size) {
    ret = -EIO;
    ldpp_dout(rctx.dpp, 0) << "ERROR: " << fetched_obj
        << " truncated during fetching, expected " << accounted_size
        << " bytes but received " << cb.get_data_len() << dendl;
    goto set_err_state;
  }

  if (compressor && compressor->is_compressed()) {
    bufferlist tmp;
    RGWCompressionInfo cs_info;
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = accounted_size;
    cs_info.compressor_message = compressor->get_compressor_message();
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    cb.get_attrs()[RGW_ATTR_COMPRESSION] = tmp;
  } else if (auto c = cb.get_attrs().find(RGW_ATTR_COMPRESSION);
             c != cb.get_attrs().end()) {
    // if the object was transferred in its compressed+encrypted form, use its
    // original uncompressed size
    try {
      RGWCompressionInfo info;
      auto p = c->second.cbegin();
      decode(info, p);
      accounted_size = info.orig_size;
    } catch (const buffer::error&) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: could not decode compression attr for "
          "replicated " << fetched_obj << dendl;
      // decode error isn't fatal, but we might put the wrong size in the index
    }
  }

  // decode the ACLOwner from RGW_ATTR_ACL for the bucket index
  if (auto i = cb.get_attrs().find(RGW_ATTR_ACL); i != cb.get_attrs().end()) {
    ret = decode_policy(rctx.dpp, i->second, &owner);
    if (ret < 0) {
      return ret;
    }
  }

  if (override_owner) {
    RGWUserInfo owner_info;
    if (ctl.user->get_info_by_uid(rctx.dpp, *override_owner, &owner_info, rctx.y) < 0) {
      ldpp_dout(rctx.dpp, 10) << "owner info does not exist" << dendl;
      return -EINVAL;
    }

    owner.id = *override_owner;
    owner.display_name = owner_info.display_name;

    policy.create_default(owner_info.user_id, owner_info.display_name);

    bufferlist bl;
    policy.encode(bl);
    cb.get_attrs()[RGW_ATTR_ACL] = std::move(bl);
  }

  processor.set_owner(owner);

  if (source_zone.empty()) { /* need to preserve expiration if copy in the same zonegroup */
    cb.get_attrs().erase(RGW_ATTR_DELETE_AT);
  } else {
    map<string, bufferlist>::iterator iter = cb.get_attrs().find(RGW_ATTR_DELETE_AT);
    if (iter != cb.get_attrs().end()) {
      try {
        decode(delete_at, iter->second);
      } catch (buffer::error& err) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: failed to decode delete_at field in intra zone copy" << dendl;
      }
    }
  }

  if (src_mtime) {
    *src_mtime = set_mtime;
  }

  if (petag) {
    const auto iter = cb.get_attrs().find(RGW_ATTR_ETAG);
    if (iter != cb.get_attrs().end()) {
      *petag = iter->second.to_str();
    }
  }

  //erase the append attr
  cb.get_attrs().erase(RGW_ATTR_APPEND_PART_NUM);

  if (source_trace_entry) { // replication attrs only if we are replicating
    { // add x-amz-replication-status=REPLICA
      auto& bl = cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_STATUS];
      bl.clear(); // overwrite source's status
      bl.append("REPLICA");
    }
    { // update replication trace
      std::vector<rgw_zone_set_entry> trace;
      if (auto i = cb.get_attrs().find(RGW_ATTR_OBJ_REPLICATION_TRACE);
          i != cb.get_attrs().end()) {
        try {
          decode(trace, i->second);
        } catch (const buffer::error&) {}
      }
      // add the source entry to the end
      trace.push_back(*source_trace_entry);

      bufferlist bl;
      encode(trace, bl);
      cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_TRACE] = std::move(bl);
    }
    {
      // add x-amz-replicated-at
      bufferlist bl;
      ceph::real_time timestamp = real_clock::now();
      encode(timestamp, bl);
      cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_TIMESTAMP] = std::move(bl);
    }
  } else {
    // remove replication attrs
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_STATUS);
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_TRACE);
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_TIMESTAMP);
  }

  if (source_zone.empty()) {
    set_copy_attrs(cb.get_attrs(), attrs, attrs_mod);
  } else {
    attrs = cb.get_attrs();
  }

  if (!keep_tags) {
    attrs.erase(RGW_ATTR_TAGS);
  }
  attrs.erase(RGW_ATTR_TAIL_TAG);
  attrs.erase(RGW_ATTR_SHARE_MANIFEST);
  attrs.erase(RGW_ATTR_BLAKE3);

  if (copy_if_newer) {
    uint64_t pg_ver = 0;
    auto i = attrs.find(RGW_ATTR_PG_VER);
    if (i != attrs.end() && i->second.length() > 0) {
      auto iter = i->second.cbegin();
      try {
        decode(pg_ver, iter);
      } catch (buffer::error& err) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: failed to decode pg ver attribute, ignoring" << dendl;
        /* non critical error */
      }
    }
    set_mtime_weight.init(set_mtime, svc.zone->get_zone_short_id(), pg_ver);
  }

  /* Perform ETag verification is we have computed the object's MD5 sum at our end */
  if (const auto& verifier_etag = cb.get_verifier_etag();
      !verifier_etag.empty()) {
    string trimmed_etag = etag;

    /* Remove the leading and trailing double quotes from etag */
    trimmed_etag.erase(std::remove(trimmed_etag.begin(), trimmed_etag.end(),'\"'),
      trimmed_etag.end());

    if (verifier_etag != trimmed_etag) {
      ret = -EIO;
      ldpp_dout(rctx.dpp, 0) << "ERROR: source and destination objects don't match: " << fetched_obj
        << ". Expected etag:" << trimmed_etag << " Computed etag:" << verifier_etag << dendl;
      goto set_err_state;
    }
  }

#define MAX_COMPLETE_RETRY 100
  for (i = 0; i < MAX_COMPLETE_RETRY; i++) {
    bool canceled = false;
    ret = processor.complete(accounted_size, etag, mtime, set_mtime,
                             attrs, rgw::cksum::no_cksum, delete_at, dest_if_match, dest_if_nomatch,
			     nullptr, zones_trace, &canceled, rctx,
			     true);
    if (ret < 0) {
      goto set_err_state;
    }

    if (copy_if_newer && canceled) {
      ldpp_dout(rctx.dpp, 20) << "raced with another write of obj: " << fetched_obj << dendl;
      dest_obj_ctx.invalidate(dest_obj); /* object was overwritten */
      ret = get_obj_state(rctx.dpp, &dest_obj_ctx, dest_bucket_info, stat_dest_obj, &dest_state, &manifest, stat_follow_olh, rctx.y);
      if (ret < 0) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: " << __func__ << ": get_err_state() returned ret=" << ret
                               << " " <<  fetched_obj << dendl;
        goto set_err_state;
      }
      dest_mtime_weight.init(dest_state);
      dest_mtime_weight.high_precision = high_precision_time;
      if (!dest_state->exists ||
        dest_mtime_weight < set_mtime_weight) {
        ldpp_dout(rctx.dpp, 20) << "retrying writing " << fetched_obj
                                << " mtime=" << set_mtime << " dest_state->mtime=" << dest_state->mtime
                                << " dest_state->exists=" << dest_state->exists << dendl;
        continue;
      } else {
        ldpp_dout(rctx.dpp, 20) << "not retrying writing " << fetched_obj
                                 << " mtime=" << set_mtime << " dest_state->mtime=" << dest_state->mtime
                                 << " dest_state->exists=" << dest_state->exists << dendl;
      }
    }
    break;
  }

  if (i == MAX_COMPLETE_RETRY) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: retried " << fetched_obj
      << " completion too many times, something is wrong!" << dendl;
    ret = -EIO;
    goto set_err_state;
  }

  if (bytes_transferred) {
    *bytes_transferred = cb.get_data_len();
  }
  return 0;
set_err_state:
  if (copy_if_newer && ret == -ERR_NOT_MODIFIED) {
    // we may have already fetched during sync of OP_ADD, but were waiting
    // for OP_LINK_OLH to call set_olh() with a real olh_epoch
    if (olh_epoch && *olh_epoch > 0) {
      constexpr bool log_data_change = true;
      ret = set_olh(rctx.dpp, dest_obj_ctx, dest_bucket_info, dest_obj, false, nullptr,
                    *olh_epoch, real_time(), false, rctx.y, zones_trace, log_data_change);
    } else {
      // we already have the latest copy
      ret = 0;
    }
  }
  return ret;
}


int RGWRados::copy_obj_to_remote_dest(const DoutPrefixProvider *dpp,
                                      RGWObjState *astate,
                                      map<string, bufferlist>& src_attrs,
                                      RGWRados::Object::Read& read_op,
                                      const rgw_user& user_id,
                                      const rgw_obj& dest_obj,
                                      real_time *mtime, optional_yield y)
{
  string etag;

  RGWRESTStreamS3PutObj *out_stream_req;

  auto rest_master_conn = svc.zone->get_master_conn();

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    int ret = rest_master_conn->put_obj_async_init(dpp, user_id, dest_obj, src_attrs, &out_stream_req);
    if (ret < 0) {
      return ret;
    }

    out_stream_req->set_send_length(astate->size);

    ret = RGWHTTP::send(out_stream_req);
    if (ret < 0) {
      delete out_stream_req;
      return ret;
    }

    ret = read_op.iterate(dpp, 0, astate->size - 1, out_stream_req->get_out_cb(), y);
    if (ret < 0) {
      delete out_stream_req;
      return ret;
    }

    ret = rest_master_conn->complete_request(dpp, out_stream_req, etag, mtime, y);
    if (ret < 0) {
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to put_obj_async_init. retries=" << tries << dendl;
        continue;
      }
      return ret;
    }
    break;
  }

  return 0;
}

/**
 * Copy an object.
 * dest_obj: the object to copy into
 * src_obj: the object to copy from
 * attrs: usage depends on attrs_mod parameter
 * attrs_mod: the modification mode of the attrs, may have the following values:
 *            ATTRSMOD_NONE - the attributes of the source object will be
 *                            copied without modifications, attrs parameter is ignored;
 *            ATTRSMOD_REPLACE - new object will have the attributes provided by attrs
 *                               parameter, source object attributes are not copied;
 *            ATTRSMOD_MERGE - any conflicting meta keys on the source object's attributes
 *                             are overwritten by values contained in attrs parameter.
 * err: stores any errors resulting from the get of the original object
 * Returns: 0 on success, -ERR# otherwise.
 */
int RGWRados::copy_obj(RGWObjectCtx& src_obj_ctx,
	       RGWObjectCtx& dest_obj_ctx,
               const ACLOwner& owner,
               const rgw_user& remote_user,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& dest_obj,
               const rgw_obj& src_obj,
               RGWBucketInfo& dest_bucket_info,
               RGWBucketInfo& src_bucket_info,
               const rgw_placement_rule& dest_placement,
               real_time *src_mtime,
               real_time *mtime,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               AttrsMod attrs_mod,
               bool copy_if_newer,
               rgw::sal::Attrs& attrs,
               RGWObjCategory category,
               uint64_t olh_epoch,
	       real_time delete_at,
               string *version_id,
               string *ptag,
               string *petag,
               void (*progress_cb)(off_t, void *),
               void *progress_data,
               rgw::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               jspan_context& trace,
               rgw::mutation_state *mutation_state)
{
  if (mutation_state) {
    *mutation_state = rgw::mutation_state::not_committed;
  }

  int ret;
  uint64_t obj_size;
  rgw_obj shadow_obj = dest_obj;
  string shadow_oid;

  bool remote_src;
  bool remote_dest;

  bool stat_follow_olh = false;
  rgw_obj stat_dest_obj = dest_obj;

  append_rand_alpha(cct, dest_obj.get_oid(), shadow_oid, 32);
  shadow_obj.init_ns(dest_obj.bucket, shadow_oid, shadow_ns);

  auto& zonegroup = svc.zone->get_zonegroup();

  remote_dest = !zonegroup.equals(dest_bucket_info.zonegroup);
  remote_src = !zonegroup.equals(src_bucket_info.zonegroup);

  if (remote_src && remote_dest) {
    ldpp_dout(dpp, 0) << "ERROR: can't copy object when both src and dest buckets are remote" << dendl;
    return -EINVAL;
  }

  // XXX: destination conditionals are not forwarded to a remote zonegroup yet
  if (remote_dest && (dest_if_match || dest_if_nomatch)) {
    ldpp_dout(dpp, 10) << "destination If-Match/If-None-Match not supported when the dest bucket is remote" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }

  // Native remote-copy completion does not report a local commit state:
  if (mutation_state && (remote_src || !source_zone.empty() || remote_dest)) {
    return -ENOTSUP;
  }

  ldpp_dout(dpp, 5) << "Copy object " << src_obj.bucket << ":" << src_obj.get_oid() << " => " << dest_obj.bucket << ":" << dest_obj.get_oid() << dendl;

  if (remote_src || !source_zone.empty()) {
    RGWCopyObj *op = static_cast<RGWCopyObj *>(progress_data);
    auto& progress_tracker = op->get_progress_tracker();

    int ret = 0;
    boost::asio::spawn(driver->get_io_context(),
      [&](boost::asio::yield_context yield) {
        const req_context rctx{dpp, yield, nullptr};
        const rgw_owner remote_user_owner(remote_user);
        ret = fetch_remote_obj(dest_obj_ctx, &remote_user_owner, &remote_user, info, source_zone,
                   dest_obj, src_obj, dest_bucket_info, &src_bucket_info,
                   dest_placement, src_mtime, mtime, mod_ptr,
                   unmod_ptr, high_precision_time,
                   if_match, if_nomatch, dest_if_match, dest_if_nomatch,
                   attrs_mod, copy_if_newer, attrs, category,
                   olh_epoch, delete_at, ptag, petag, progress_cb, progress_data, rctx,
                   nullptr /* filter */, stat_follow_olh, stat_dest_obj, std::nullopt);

        progress_tracker.done = true;
        progress_tracker.cv.notify_one();
      }, [] (std::exception_ptr eptr) {
        if (eptr) std::rethrow_exception(eptr);
      });

    op->progress_cb_handler();

    return ret;
  }

  map<string, bufferlist> src_attrs;
  RGWRados::Object src_op_target(this, src_bucket_info, src_obj_ctx, src_obj);
  RGWRados::Object::Read read_op(&src_op_target);

  read_op.conds.mod_ptr = mod_ptr;
  read_op.conds.unmod_ptr = unmod_ptr;
  read_op.conds.high_precision_time = high_precision_time;
  read_op.conds.if_match = if_match;
  read_op.conds.if_nomatch = if_nomatch;
  read_op.params.attrs = &src_attrs;
  read_op.params.lastmod = src_mtime;
  read_op.params.obj_size = &obj_size;

  ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  src_attrs[RGW_ATTR_ACL] = attrs[RGW_ATTR_ACL];
  src_attrs.erase(RGW_ATTR_DELETE_AT);

  src_attrs.erase(RGW_ATTR_OBJECT_RETENTION);
  src_attrs.erase(RGW_ATTR_OBJECT_LEGAL_HOLD);
  map<string, bufferlist>::iterator rt = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  if (rt != attrs.end())
    src_attrs[RGW_ATTR_OBJECT_RETENTION] = rt->second;
  map<string, bufferlist>::iterator lh = attrs.find(RGW_ATTR_OBJECT_LEGAL_HOLD);
  if (lh != attrs.end())
    src_attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = lh->second;

  if (!dest_bucket_info.versioning_enabled()) {
    src_attrs.erase(RGW_ATTR_OLH_ID_TAG);
    src_attrs.erase(RGW_ATTR_OLH_INFO);
    src_attrs.erase(RGW_ATTR_OLH_VER);
  }

  src_attrs.erase(RGW_ATTR_STORAGE_CLASS);

  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_TRACE);
  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_TIMESTAMP);
  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_STATUS);

  /**
   * Drop encryption key-related attributes — they will be regenerated by
   * copy_obj_data() if encryption is requested.
   *
   * CRYPT_ORIGINAL_SIZE and CRYPT_PARTS are intentionally preserved here.
   * In the zero-copy path (!copy_data), the object's raw bytes are not
   * rewritten, so the encryption state (ciphertext layout, sizes) is
   * unchanged and these size attributes remain valid. In the copy_data
   * path, they are erased separately once the data is rewritten as a
   * single stream.
   *
   * CRYPT_PART_NUMS must be erased because copy writes data as a single
   * stream (part 0), so stale part numbers from a multipart source would
   * cause wrong key derivation.
   */
  src_attrs.erase(RGW_ATTR_CRYPT_KEYSEL);
  src_attrs.erase(RGW_ATTR_CRYPT_CONTEXT);
  src_attrs.erase(RGW_ATTR_CRYPT_MODE);
  src_attrs.erase(RGW_ATTR_CRYPT_KEYID);
  src_attrs.erase(RGW_ATTR_CRYPT_KEYMD5);
  src_attrs.erase(RGW_ATTR_CRYPT_DATAKEY);
  src_attrs.erase(RGW_ATTR_CRYPT_SALT);
  src_attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);

  set_copy_attrs(src_attrs, attrs, attrs_mod);
  attrs.erase(RGW_ATTR_ID_TAG);
  attrs.erase(RGW_ATTR_PG_VER);
  attrs.erase(RGW_ATTR_SOURCE_ZONE);
  map<string, bufferlist>::iterator cmp = src_attrs.find(RGW_ATTR_COMPRESSION);
  if (cmp != src_attrs.end())
    attrs[RGW_ATTR_COMPRESSION] = cmp->second;

  RGWObjManifest manifest;
  RGWObjState *astate = NULL;
  RGWObjManifest *amanifest = nullptr;

  constexpr bool follow_olh = true;
  ret = get_obj_state(dpp, &src_obj_ctx, src_bucket_info, src_obj,
                      &astate, &amanifest, follow_olh, y);
  if (ret < 0) {
    return ret;
  }

  vector<rgw_raw_obj> ref_objs;

  if (remote_dest) {
    /* dest is in a different zonegroup, copy it there */
    return copy_obj_to_remote_dest(dpp, astate, attrs, read_op, remote_user, dest_obj, mtime, y);
  }
  uint64_t max_chunk_size;

  ret = get_max_chunk_size(dest_bucket_info.placement_rule, dest_obj, &max_chunk_size, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get max_chunk_size() for bucket " << dest_obj.bucket << dendl;
    return ret;
  }

  rgw_pool src_pool;
  rgw_pool dest_pool;

  const rgw_placement_rule *src_rule{nullptr};

  if (amanifest) {
    src_rule = &amanifest->get_tail_placement().placement_rule;
    ldpp_dout(dpp, 20) << __func__ << "(): manifest src_rule=" << src_rule->to_str() << dendl;
  }

  if (!src_rule || src_rule->empty()) {
    src_rule = &src_bucket_info.placement_rule;
  }

  if (!get_obj_data_pool(*src_rule, src_obj, &src_pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to locate data pool for " << src_obj << dendl;
    return -EIO;
  }

  if (!get_obj_data_pool(dest_placement, dest_obj, &dest_pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to locate data pool for " << dest_obj << dendl;
    return -EIO;
  }

  ldpp_dout(dpp, 20) << __func__ << "(): src_rule=" << src_rule->to_str() << " src_pool=" << src_pool
                             << " dest_rule=" << dest_placement.to_str() << " dest_pool=" << dest_pool << dendl;

  bool copy_data = (!amanifest) ||
    (*src_rule != dest_placement) ||
    (src_pool != dest_pool);

  bool copy_first = false;
  if (amanifest) {
    if (!amanifest->has_tail()) {
      copy_data = true;
    } else {
      uint64_t head_size = amanifest->get_head_size();

      if (head_size > 0) {
        if (head_size > max_chunk_size) {
          copy_data = true;
        } else {
          copy_first = true;
        }
      }
    }
  }

  if (dp_factory && dp_factory->need_copy_data()) {
    copy_data = true;
  }

  // no tail tag means no owner, and an appendable copy would append under the source's prefix
  if (dest_obj != src_obj && (!astate->tail_tag.length() ||
                              astate->attrset.count(RGW_ATTR_APPEND_PART_NUM))) {
    copy_data = true;
  }

  if (petag) {
    const auto iter = attrs.find(RGW_ATTR_ETAG);
    if (iter != attrs.end()) {
      *petag = iter->second.to_str();
    }
  }

  if (copy_data) { /* refcounting tail wouldn't work here, just copy the data */
    attrs.erase(RGW_ATTR_TAIL_TAG);
    attrs.erase(RGW_ATTR_SHARE_MANIFEST);
    attrs.erase(RGW_ATTR_BLAKE3);
    // Data is rewritten as a single stream; drop stale multipart boundaries
    attrs.erase(RGW_ATTR_CRYPT_PARTS);
    attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);
    attrs.erase(RGW_ATTR_CRYPT_PREFETCH_ALIGN);
    return copy_obj_data(
      dest_obj_ctx, owner, dest_bucket_info, dest_placement, read_op,
      obj_size - 1, dest_obj, mtime, real_time(), attrs, olh_epoch,
      delete_at, petag, dest_if_match, dest_if_nomatch, dp_factory, dpp, y, astate->accounted_size, true, nullptr,
      mutation_state);
  }

  /* This has been in for 2 years, so we can safely assume amanifest is not NULL */
  RGWObjManifest::obj_iterator miter = amanifest->obj_begin(dpp);

  if (copy_first) { // we need to copy first chunk, not increase refcount
    ++miter;
  }

  bufferlist first_chunk;

  const bool copy_itself = (dest_obj == src_obj);
  RGWObjManifest *pmanifest; 
  ldpp_dout(dpp, 20) << "dest_obj=" << dest_obj << " src_obj=" << src_obj << " copy_itself=" << (int)copy_itself << dendl;

  RGWRados::Object dest_op_target(this, dest_bucket_info, dest_obj_ctx, dest_obj);
  RGWRados::Object::Write write_op(&dest_op_target);

  string tag;

  if (ptag) {
    tag = *ptag;
  }

  if (tag.empty()) {
    append_rand_alpha(cct, tag, tag, 32);
  }

  const req_context rctx{dpp, y, nullptr};
  std::unique_ptr<rgw::Aio> aio;
  rgw::AioResultList all_results;
  if (!copy_itself) {
    aio = rgw::make_throttle(cct->_conf->rgw_max_copy_obj_concurrent_io, y);
    attrs.erase(RGW_ATTR_TAIL_TAG);
    attrs.erase(RGW_ATTR_SHARE_MANIFEST);
    attrs.erase(RGW_ATTR_BLAKE3);
    manifest = *amanifest;
    const rgw_bucket_placement& tail_placement = manifest.get_tail_placement();
    if (tail_placement.bucket.name.empty()) {
      manifest.set_tail_placement(tail_placement.placement_rule, src_obj.bucket);
    }
    string ref_tag;
    const string src_tag = astate->tail_tag.to_str();
    for (; miter != amanifest->obj_end(dpp); ++miter) {
      ObjectWriteOperation op;
      ref_tag = tag + '\0';
      cls_refcount_get(op, ref_tag, true, src_tag);

      rgw_rados_ref obj;
      ret = rgw_get_rados_ref(dpp, driver->getRados()->get_rados_handle(),
			      miter.get_location().get_raw_obj(this),
			      &obj);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "failed to open rados context for " << obj << dendl;
        goto done_ret;
      }

      static constexpr uint64_t cost = 1; // 1 throttle unit per request
      static constexpr uint64_t id = 0; // ids unused
      rgw::AioResultList completed =
	aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), y),
		 cost, id);
      ret = rgw::check_for_errors(completed);
      all_results.splice(all_results.end(), completed);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to copy obj=" << obj << ", the error code = " << ret << dendl;
        goto done_ret;
      }
    }

    rgw::AioResultList completed = aio->drain();
    ret = rgw::check_for_errors(completed);
    all_results.splice(all_results.end(), completed);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to drain ios, the error code = " << ret <<dendl;
      goto done_ret;
    }

    pmanifest = &manifest;
  } else {
    pmanifest = amanifest;
  }

  if (copy_first) {
    ret = read_op.read(0, max_chunk_size, first_chunk, y, dpp);
    if (ret < 0) {
      goto done_ret;
    }

    pmanifest->set_head(dest_bucket_info.placement_rule, dest_obj, first_chunk.length());
  } else {
    pmanifest->set_head(dest_bucket_info.placement_rule, dest_obj, 0);
  }

  write_op.meta.data = &first_chunk;
  write_op.meta.manifest = pmanifest;
  write_op.meta.ptag = &tag;
  write_op.meta.owner = owner;
  write_op.meta.bucket_owner = dest_bucket_info.owner;
  write_op.meta.mtime = mtime;
  write_op.meta.flags = PUT_OBJ_CREATE;
  write_op.meta.category = category;
  write_op.meta.olh_epoch = olh_epoch;
  write_op.meta.delete_at = delete_at;
  write_op.meta.if_match = dest_if_match;
  write_op.meta.if_nomatch = dest_if_nomatch;
  write_op.meta.modify_tail = !copy_itself;
  write_op.meta.keep_tail = copy_itself;
  write_op.meta.report_mutation_state = nullptr != mutation_state;

  {
    auto conclude_copy = make_scope_guard([&] {
      if (mutation_state) {
        *mutation_state = write_op.result.mutation_state;
      }
    });

    ret = write_op.write_meta(obj_size, astate->accounted_size, attrs, rctx, trace);
  }

  if (ret < 0) {
    // Once the mutation may have committed, dropping the acquired tail
    // references can corrupt a live destination. A possible leak on an
    // indeterminate outcome is recoverable; missing live data is not:
    if (rgw::mutation_state::not_committed != write_op.result.mutation_state) {
      return ret;
    }

    goto done_ret;
  }

  return 0;

done_ret:
  if (!copy_itself) {

    /* wait all pending op done */
    rgw::AioResultList completed = aio->drain();
    all_results.splice(all_results.end(), completed);

    /* rollback reference */
    string ref_tag = tag + '\0';
    int ret2 = 0;
    for (auto& r : all_results) {
      if (r.result < 0) {
        continue; // skip errors
      }
      rgw_rados_ref obj;
      ret2 = rgw_get_rados_ref(dpp, get_rados_handle(), r.obj, &obj);
      if (ret2 < 0) {
        continue;
      }
      obj.ioctx.set_pool_full_try();  // allow deletion at pool quota limit

      ObjectWriteOperation op;
      cls_refcount_put(op, ref_tag, true);

      static constexpr uint64_t cost = 1; // 1 throttle unit per request
      static constexpr uint64_t id = 0; // ids unused
      rgw::AioResultList completed =
	aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), y),
		 cost, id);
      ret2 = rgw::check_for_errors(completed);
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: cleanup after error failed to drop reference on obj=" << r.obj << dendl;
      }
    }
    completed = aio->drain();
    ret2 = rgw::check_for_errors(completed);
    if (ret2 < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to drain rollback ios, the error code = " << ret2 <<dendl;
    }
  }
  return ret;
}


int RGWRados::copy_obj_data(RGWObjectCtx& obj_ctx,
               const ACLOwner& owner,
               RGWBucketInfo& dest_bucket_info,
               const rgw_placement_rule& dest_placement,
	       RGWRados::Object::Read& read_op, off_t end,
               const rgw_obj& dest_obj,
	       real_time *mtime,
	       real_time set_mtime,
               rgw::sal::Attrs& attrs,
               uint64_t olh_epoch,
	       real_time delete_at,
               string *petag,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               rgw::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               uint64_t src_accounted_size,
               bool log_op,
               bool *pcanceled,
               rgw::mutation_state *mutation_state)
{
  string tag;
  append_rand_alpha(cct, tag, tag, 32);

  auto aio = rgw::make_throttle(cct->_conf->rgw_put_obj_min_window_size, y);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};
  AtomicObjectProcessor aoproc(aio.get(), this, dest_bucket_info,
                               &dest_placement, owner,
                               obj_ctx, dest_obj, olh_epoch, tag, dpp, y, no_trace);

  DataProcessorFilter aoproc_filter(&aoproc);
  RGWGetObj_Filter *filter = &aoproc_filter;
  if (dp_factory) {
    const auto bound = dp_factory->set_writer(aoproc, attrs, dpp, y);
    if (!bound) {
      return bound.error();
    }

    filter = &bound->get();
  }

  int ret = aoproc.prepare(y);
  if (ret < 0)
    return ret;

  off_t ofs = 0;

  ret = read_op.iterate(dpp, ofs, end, filter, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read object data ret=" << ret << dendl;
    return ret;
  }

  // set ofs to the total bytes read
  // `end` is always the last byte offset, so add 1
  ofs = end + 1;

  // flush
  ret = filter->flush();
  if (ret < 0) {
    return ret;
  }

  const auto transformed_size = dp_factory
    ? dp_factory->finalize_attrs(attrs) : std::nullopt;

  string etag;
  auto iter = attrs.find(RGW_ATTR_ETAG);
  if (iter != attrs.end()) {
    bufferlist& bl = iter->second;
    etag = bl.to_str();
    if (petag) {
      *petag = etag;
    }
  }

  uint64_t accounted_size;
  {
    bool compressed{false};
    RGWCompressionInfo cs_info;
    ret = rgw_compression_info_from_attrset(attrs, compressed, cs_info);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to read compression info" << dendl;
      return ret;
    }
    // The bucket index accounted_size must be the object's logical (uncompressed)
    // size. When the destination is compressed we take it from the compression info.
    // Otherwise `ofs` is the number of RAW bytes read from the source: but if the source
    // itself is compressed, the ofs is the *compressed* size, not the logical
    // size. So, prefer the source's known logical size.
    accounted_size = compressed ? cs_info.orig_size
                                : (src_accounted_size ? src_accounted_size : ofs);
  }

  accounted_size = transformed_size.value_or(accounted_size);

  // for testing: hold the copy after reading the source and before writing
  // the head, to reproduce a race with a concurrent overwrite
  if (cct->_conf->rgw_inject_delay_sec > 0 &&
      std::string_view(cct->_conf->rgw_inject_delay_pattern) == "delay_copy_obj_data_complete") {
    ldpp_dout(dpp, 0) << __func__ << ": injecting delay of " << cct->_conf->rgw_inject_delay_sec
                      << "s for " << dest_obj << dendl;
    const auto delay = ceph::make_timespan(cct->_conf->rgw_inject_delay_sec);
    if (y) {
      auto yield = y.get_yield_context();
      boost::asio::steady_timer timer{yield.get_executor(), delay};
      boost::system::error_code ec;
      timer.async_wait(yield[ec]);
    } else {
      std::this_thread::sleep_for(delay);
    }
  }

  const req_context rctx{dpp, y, nullptr};
  return aoproc.complete(accounted_size, etag, mtime, set_mtime, attrs,
			    rgw::cksum::no_cksum, delete_at,
                            dest_if_match, dest_if_nomatch, nullptr, nullptr, pcanceled, rctx,
                            log_op, mutation_state);
}

int fixup_manifest_to_parts_len(const DoutPrefixProvider *dpp, rgw::sal::Attrs &src_attrs) {
  auto iter = src_attrs.find(RGW_ATTR_MANIFEST);
  if (iter == src_attrs.end()) {
    return 0;
  }

  bufferlist &manifest_bl { iter->second };

  // if the source object was encrypted, preserve the part lengths from
  // the original object's manifest in RGW_ATTR_CRYPT_PARTS. if the object
  // already replicated and has the RGW_ATTR_CRYPT_PARTS attr, preserve it
  if (src_attrs.count(RGW_ATTR_CRYPT_MODE) &&
      !src_attrs.count(RGW_ATTR_CRYPT_PARTS)) {
    std::vector<uint64_t> parts_len;
    int r = RGWGetObj_BlockDecrypt::read_manifest_parts(dpp, manifest_bl,
							parts_len);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to read part lengths from the manifest r=" << r << dendl;
      return r;
    }
    // store the encoded part lenghts in RGW_ATTR_CRYPT_PARTS
    bufferlist parts_bl;
    encode(parts_len, parts_bl);
    src_attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
  }

  return 0;
}

/*
 * DataProcessorFactory for lifecycle transitions.
 *
 * Thin subclass of RGWRecompressDPF that supplies a pre-fetched
 * decrypt key and zone compression config. The encrypt key is
 * built fresh at set_writer() time so AEAD modes get a new salt
 * (avoids GCM nonce reuse on re-encrypted plaintext).
 */
class RGWTransitionDPF : public RGWRecompressDPF {
  RGWObjectCtx& obj_ctx;
  rgw_obj& obj;
  std::string dest_compression;
  bool compress_encrypted_enabled;

  /* pre-fetched by transition_obj() and passed to constructor */
  std::unique_ptr<BlockCrypt> prefetched_decrypt;

protected:
  int get_decrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        const rgw::sal::Attrs& src_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    *crypt = std::move(prefetched_decrypt);
    return 0;
  }

  int get_encrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        rgw::sal::Attrs& dest_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    return rgw_prepare_reencrypt_object(dpp, cct, dest_attrs,
                                        obj.bucket.bucket_id,
                                        obj.key.name, y, crypt);
  }

  const std::string& get_dest_compression() override { return dest_compression; }

  bool supports_compress_encrypted() override {
    return compress_encrypted_enabled;
  }

  void mark_compressed() override { obj_ctx.set_compressed(obj); }

public:
  RGWTransitionDPF(CephContext* cct_,
                   uint64_t& obj_size,
                   const rgw::sal::Attrs& src_attrs,
                   RGWObjectCtx& obj_ctx_,
                   rgw_obj& obj_,
                   const std::string& dest_compression_,
                   bool compress_encrypted,
                   std::unique_ptr<BlockCrypt> decrypt)
    : RGWRecompressDPF(cct_, obj_size, src_attrs),
      obj_ctx(obj_ctx_), obj(obj_),
      dest_compression(dest_compression_),
      compress_encrypted_enabled(compress_encrypted),
      prefetched_decrypt(std::move(decrypt))
  {}
};

int RGWRados::transition_obj(RGWObjectCtx& obj_ctx,
                             RGWBucketInfo& bucket_info,
                             rgw_obj obj,
                             const rgw_placement_rule& placement_rule,
                             const real_time& mtime,
                             uint64_t olh_epoch,
                             const DoutPrefixProvider *dpp,
                             optional_yield y,
                             bool log_op)
{
  rgw::sal::Attrs attrs;
  real_time read_mtime;
  uint64_t obj_size;

  obj_ctx.set_atomic(obj, true);
  RGWRados::Object op_target(this, bucket_info, obj_ctx, obj);
  RGWRados::Object::Read read_op(&op_target);

  read_op.params.attrs = &attrs;
  read_op.params.lastmod = &read_mtime;
  read_op.params.obj_size = &obj_size;

  int ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  ret = fixup_manifest_to_parts_len(dpp, attrs);
  if (ret < 0) {
    return ret;
  }

  if (read_mtime != mtime) {
    /* raced */
    ldpp_dout(dpp, 0) << __func__ << " ERROR: failed to transition obj(" << obj.key << ") read_mtime = " << read_mtime << " doesn't match mtime = " << mtime << dendl;
    return -ECANCELED;
  }

  // bi expects empty instance for the entries created when bucket versioning
  // is not enabled or suspended.
  if (obj.key.instance == "null") {
    obj.key.instance.clear();
  }
  attrs.erase(RGW_ATTR_ID_TAG);
  attrs.erase(RGW_ATTR_TAIL_TAG);
  attrs.erase(RGW_ATTR_SHARE_MANIFEST);
  attrs.erase(RGW_ATTR_BLAKE3);

  ACLOwner owner;
  if (auto i = attrs.find(RGW_ATTR_ACL); i != attrs.end()) {
    (void) decode_policy(dpp, i->second, &owner);
  }

  rgw::DataProcessorFactory* dp_factory = nullptr;
  std::optional<RGWTransitionDPF> transition_dpf;

  const auto& compression_type =
      svc.zone->get_zone_params().get_compression_type(placement_rule);

  bool src_compressed = false;
  RGWCompressionInfo cs_info;
  ret = rgw_compression_info_from_attrset(attrs, src_compressed, cs_info);
  if (ret < 0)
    return ret;

  /*
   * Determine the effective destination compression. If the source
   * is encrypted and the zonegroup doesn't support compress_encrypted,
   * force "none" to avoid incompatible layouts.
   */
  std::string dest_compression = compression_type;
  bool is_encrypted = attrs.count(RGW_ATTR_CRYPT_MODE);
  if (is_encrypted &&
      !svc.zone->get_zonegroup().supports(
          rgw::zone_features::compress_encrypted)) {
    dest_compression = "none";
  }

  /*
   * Skip when the source already matches the destination config.
   * "random" never matches because the stored codec is concrete
   * (e.g. "zlib") while the config string stays "random".
   */
  bool need_recompress = !rgw_compression_matches(cs_info.compression_type, dest_compression);

  /*
   * Retrieve the decryption key when the source is encrypted
   * and compression needs to change. The re-encryption path will
   * fetch the same key again from the backend (after regenerating
   * the GCM salt for AEAD modes) — a second KMS/SSE-S3 round-trip
   * per transitioned object.
   */
  std::unique_ptr<BlockCrypt> decrypt_crypt;

  if (obj_size == 0) {
    ldpp_dout(dpp, 20) << __func__ << " " << obj
        << " is empty, skipping recompression" << dendl;
    need_recompress = false;
  }

  if (need_recompress && is_encrypted) {
    ret = rgw_prepare_decrypt_object(
        dpp, cct, attrs,
        bucket_info.bucket.bucket_id, obj.key.name,
        y, &decrypt_crypt);
    if (ret == -ENOTSUP) {
      ldpp_dout(dpp, 10) << __func__ << " cannot decrypt "
          << obj << ", copying as-is" << dendl;
    } else if (ret < 0) {
      return ret;
    }

    if (!decrypt_crypt) {
      if (src_compressed && !svc.zone->get_zonegroup().supports(
              rgw::zone_features::compress_encrypted)) {
        ldpp_dout(dpp, 0) << "ERROR: " << obj
            << " is encrypted+compressed but cannot decrypt;"
            " refusing to copy incompatible layout when"
            " compress_encrypted is disabled" << dendl;
        return -ENOTSUP;
      }
      ldpp_dout(dpp, 10) << __func__ << " " << obj
          << " encrypted but cannot decrypt, copying as-is" << dendl;
      need_recompress = false;
    } else {
      ldpp_dout(dpp, 10) << __func__ << " re-encrypting "
          << obj << " for recompression" << dendl;
    }
  }

  bool compress_encrypted = svc.zone->get_zonegroup().supports(
      rgw::zone_features::compress_encrypted);

  if (need_recompress) {
    transition_dpf.emplace(cct, obj_size, attrs,
                           obj_ctx, obj,
                           dest_compression,
                           compress_encrypted,
                           std::move(decrypt_crypt));
    dp_factory = &*transition_dpf;
  } else if (!is_encrypted) {
    ldpp_dout(dpp, 20) << __func__
        << " compression already matches dest config ("
        << dest_compression << "), skipping" << dendl;
  } else {
    ldpp_dout(dpp, 20) << __func__
        << " encrypted, compression already matches, copying as-is"
        << dendl;
  }

  bool canceled = false;
  ret = copy_obj_data(obj_ctx,
                      owner,
                      bucket_info,
                      placement_rule,
                      read_op,
                      obj_size - 1,
                      obj,
                      nullptr /* pmtime */,
                      mtime,
                      attrs,
                      olh_epoch,
                      real_time(),
                      nullptr /* petag */,
                      nullptr /* dest_if_match */,
                      nullptr /* dest_if_nomatch */,
                      dp_factory,
                      dpp,
                      y,
                      0, /* src_accounted_size: unknown here, keep ofs-based size */
                      log_op,
                      &canceled);
  if (ret < 0) {
    return ret;
  }
  if (canceled) {
    // the object was overwritten or removed while it was transitioning
    return -ECANCELED;
  }

  return 0;
}

int RGWRados::restore_obj_from_cloud(const rgw::cloud_tier::object_source& source,
                             const rgw_placement_rule& source_placement,
                             RGWObjectCtx& obj_ctx,
                             RGWBucketInfo& dest_bucket_info,
                             const rgw_obj& dest_obj,
                             RGWObjTier& tier_config,
                             std::optional<uint64_t> days,
			     bool& in_progress,
			     uint64_t& size,
                             const DoutPrefixProvider *dpp,
                             optional_yield y, const std::string_view restore_attempt,
                             const rgw::restore::completion_delivery *completion) {

  if (days && *days == 0) {
    return -EINVAL;
  }

  //XXX: read below from attrs .. check transition_obj()
  ACLOwner owner;
  rgw::sal::Attrs attrs;
  real_time mtime;
  const req_context rctx{dpp, y, nullptr};
  int ret = 0;
  bufferlist t, t_tier;
  string tag;
  if (restore_attempt.empty()) {
    append_rand_alpha(cct, tag, tag, 32);
  }
  if (!restore_attempt.empty()) {
    tag = std::string {restore_attempt} + ".restored." + gen_rand_alphanumeric(cct, 32);
  }
  auto aio = rgw::make_throttle(cct->_conf->rgw_put_obj_min_window_size, y);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};

  // bi expects empty instance for the entries created when
  // bucket versioning is not enabled or suspended.
  rgw_obj dest_obj_bi = dest_obj;
  if (dest_obj_bi.key.instance == "null") {
    dest_obj_bi.key.instance.clear();
  }

  uint64_t olh_epoch = 0; // read it from attrs fetched from cloud below
  /*
   * Versioned restores still re-link at their original epoch: complete()
   * re-arms it from RGW_ATTR_RESTORE_VERSIONED_EPOCH. The nullopt covers
   * objects with no recorded epoch (null versions, non-versioned), where
   * an engaged 0 would mean "next epoch" and promote over the real latest.
   */
  rgw::putobj::AtomicObjectProcessor processor(aio.get(), this, dest_bucket_info, nullptr,
                                  owner, obj_ctx, dest_obj_bi, std::nullopt, tag, dpp, y, no_trace);
 
  void (*progress_cb)(off_t, void *) = NULL;
  void *progress_data = NULL;
  boost::optional<RGWPutObj_Compress> compressor;
  CompressorRef plugin;
  const auto& placement = tier_config.tier_placement;
  rgw_placement_rule dest_placement(dest_bucket_info.placement_rule, placement.restore_storage_class);

  // check if the dest placement is still valid
  if (!svc.zone->get_zone_params().valid_placement(dest_placement)) {
    ret = -EINVAL;
    ldpp_dout(dpp, 0) << "ERROR: non existent restore storage class:"
                      << placement.restore_storage_class
		      << ". Restore of object(" << dest_obj << ") , failed, ret="
		      << ret << dendl;
    return ret;
  }

  uint64_t source_head_version = 0;
  RGWRadosPutObj cb(dpp, cct, plugin, compressor, &processor, progress_cb, progress_data,
                    [&](const auto&) {
                      processor.set_tail_placement(dest_placement);

                      return processor.prepare(rctx.y, source_head_version);
                    }, dest_obj);

  // fetch mtime of the object and other attrs of the object
  // to check for restore_status
  RGWRados::Object op_target(this, dest_bucket_info, obj_ctx, dest_obj);
  RGWRados::Object::Read read_op(&op_target);
  read_op.params.lastmod = &mtime;
  read_op.params.attrs = &attrs;
  read_op.params.epoch = &source_head_version;

  ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "Restoring object(" << dest_obj << ") , read_op failed ret=" << ret << dendl;
    return ret;
  }

  if (source_head_version == 0) {
    return -EIO;
  }
  if (!restore_attempt.empty()) {
    const auto tag = attrs.find(RGW_ATTR_ID_TAG);
    const auto status = rgw::restore::read_restore_status(attrs);
    if (tag == attrs.end() || !rgw::restore::restore_attempt_tag_matches(
          restore_attempt, rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress, tag->second) || !status ||
        *status != rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress) {
      // Read::prepare may select a different cache entry for an explicit null version.
      // Recheck ownership before fetching; publication also asserts this head's version.
      return -ECANCELED;
    }
  }
  const auto acl = attrs.find(RGW_ATTR_ACL);
  if (acl == attrs.end()) {
    return -EIO;
  }
  ret = decode_policy(dpp, acl->second, &owner);
  if (ret < 0) {
    return -EIO;
  }
  processor.set_owner(std::move(owner));
  // Retain the observed RGW identity across cloud header projection.
  bufferlist source_etag;
  if (const auto found = attrs.find(RGW_ATTR_ETAG); found != attrs.end()) {
    source_etag = found->second;
  }

  // For Permanent restore, `log_op` depends on flag set on the bucket->get_info().flags
  bool log_op = (dest_bucket_info.flags & rgw::sal::FLAG_LOG_OP);

  uint64_t accounted_size = 0;
  string etag;
  real_time set_mtime;
  std::map<std::string, std::string> headers;
  const rgw::cloud_tier::object_response response {
    headers, &set_mtime, etag, accounted_size, attrs, &cb
  };
  ldpp_dout(dpp, 20) << "Fetching from cloud, object:" << dest_obj << dendl;
  if (tier_config.tier_placement.tier_type == "cloud-s3-glacier") {
    ldpp_dout(dpp, 20) << "Restoring  object:" << dest_obj << " from the cloud" << dendl;
    RGWZoneGroupTierS3Glacier& glacier_params = tier_config.tier_placement.s3_glacier;
    ret = rgw::cloud_tier::restore_object(
      dpp, source, days, glacier_params, in_progress, response, y);
  } else {
    ldpp_dout(dpp, 20) << "Fetching  object:" << dest_obj << "from the cloud" <<  dendl;
    ret = retry_on_transient_error(y, dpp, cct, __func__, [&]() {
      return rgw::cloud_tier::read_object(dpp, source, false, response, y);
    });
    in_progress = false;
  }

  if (ret < 0) { 
    ldpp_dout(dpp, 20) << "Fetching from cloud failed, object:" << dest_obj << dendl;
    return ret; 
  }

  if (in_progress) {
    ldpp_dout(dpp, 20) << "Restoring object:" << dest_obj << " still in progress; returning " << dendl;
    return ret;
  }

  ret = cb.flush();
  if (ret < 0) {
    return ret;
  }
  //set same old mtime as that of transition time
  set_mtime = mtime;
  if (cb.get_data_len() != accounted_size) {
    ret = -EIO;
    ldpp_dout(dpp, -1) << "ERROR: object truncated during fetching, expected "
        << accounted_size << " bytes but received " << cb.get_data_len() << dendl;
    return ret;
  }

  if (source_etag.length()) {
    etag = rgw_bl_str(source_etag);
    attrs.insert_or_assign(RGW_ATTR_ETAG, std::move(source_etag));
  }

  const auto logical = rgw::multipart::read_layout(attrs);
  if (!logical) {
    return logical.error();
  }
  if (*logical) {
    if (const int error = rgw::multipart::check_layout(**logical, attrs, accounted_size);
        error < 0) {
      return error;
    }
  }

  {
    if (!olh_epoch) {
      const auto aiter = attrs.find("x-amz-meta-rgwx-versioned-epoch");
      if (aiter != std::end(attrs)) {
        std::optional<uint64_t> olh_ep = ceph::parse<uint64_t>(rgw_bl_str(aiter->second));
        if (olh_ep) {
          olh_epoch = *olh_ep;
        }
        attrs.erase(aiter);
      }
    }
    if (olh_epoch) { // needed for only versioned objects
      bufferlist bl;
      encode(olh_epoch, bl);
      attrs[RGW_ATTR_RESTORE_VERSIONED_EPOCH] = std::move(bl);
    }
  }
  attrs.erase(RGW_ATTR_TAIL_TAG);

  {
    bufferlist bl;
    encode(rgw::restore::RGWRestoreStatus::CloudRestored, bl);
    attrs[RGW_ATTR_RESTORE_STATUS] = std::move(bl);
  }

  ceph::real_time restore_time = real_clock::now();
  {
    bufferlist bl;
    encode(restore_time, bl);
    attrs[RGW_ATTR_RESTORE_TIME] = attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(bl);
  }

  real_time delete_at = real_time();
  if (days) { //temp copy; do not change mtime and set expiry date
    const auto expiration = rgw::restore::restore_expiration(
      restore_time, *days, cct->_conf->rgw_restore_debug_interval);
    if (!expiration) {
      return -EINVAL;
    }
    const auto expiration_date = *expiration;

    delete_at = expiration_date;

    ldpp_dout(dpp, 5) << "Setting Restore expiration time to: " << expiration_date << " , restore_time: " << restore_time << ", restore_interval: " << cct->_conf->rgw_restore_debug_interval  << dendl;
    {
      bufferlist bl;
      encode(expiration_date, bl);
      attrs[RGW_ATTR_RESTORE_EXPIRY_DATE] = std::move(bl);
      attrs[RGW_ATTR_DELETE_AT] = attrs[RGW_ATTR_RESTORE_EXPIRY_DATE];
    }
    {
      bufferlist bl;
      bl.clear();
      using ceph::encode;
      encode(rgw::restore::RGWRestoreType::Temporary, bl);
      attrs[RGW_ATTR_RESTORE_TYPE] = std::move(bl);
      ldpp_dout(dpp, 20) << "Temporary restore, object:" << dest_obj << dendl;
    }
    {
      string sc = source_placement.get_storage_class();
      bufferlist bl;
      bl.append(sc.c_str(), sc.size());
      attrs[RGW_ATTR_CLOUDTIER_STORAGE_CLASS] = std::move(bl);
      ldpp_dout(dpp, 20) << "Setting RGW_ATTR_CLOUDTIER_STORAGE_CLASS: " << sc << dendl;
    }
    // set tier-config only for temp restored objects, as
    // permanent copies will be treated as regular objects
    {
      t.append(placement.tier_type);
      encode(tier_config, t_tier);
      attrs[RGW_ATTR_CLOUD_TIER_TYPE] = t;
      attrs[RGW_ATTR_CLOUD_TIER_CONFIG] = t_tier;
    }

    // The temporary cloud restore object should not sync to other site
    log_op = false;

  } else { // permanent restore
    {
      bufferlist bl;
      bl.clear();
      using ceph::encode;
      encode(rgw::restore::RGWRestoreType::Permanent, bl);
      attrs[RGW_ATTR_RESTORE_TYPE] = std::move(bl);
      ldpp_dout(dpp, 20) << "Permanent restore, object:" << dest_obj << dendl;
    }
    // bucket->get_info().flags doesn't seem to be having rgw::sal::FLAG_LOG_OP    // set by default. Hence set it explicity
    // XXX: Do we need to check if sync is disabled for bucket.
    log_op = true;
  }

  {
    string sc = dest_placement.get_storage_class(); //"STANDARD";
    bufferlist bl;
    bl.append(sc.c_str(), sc.size());
    attrs[RGW_ATTR_STORAGE_CLASS] = std::move(bl);
  }

  for (auto& iter: attrs) {
    ldpp_dout(dpp, 30) << "Restore attrs set: " << iter.first << dendl;
  }
  if (!restore_attempt.empty()) {
    // Source attributes must not overwrite the writer's fresh operation tags.
    attrs.erase(RGW_ATTR_ID_TAG);
    attrs.erase(RGW_ATTR_TAIL_TAG);
  }
  // XXX: handle COMPLETE_RETRY like in fetch_remote_obj
  if (completion) {
    ret = rgw::restore::prepare_completion(
      *dpp, *this, *completion, tag, accounted_size, restore_time, etag,
      dest_obj.key.instance, y);
    if (ret < 0) {
      return ret;
    }
    if (completion->entry.intent->source_epoch) {
      const rgw::restore::publication_proof proof {
        *completion->entry.intent->completion_head, tag
      };
      encode(proof, attrs[rgw::restore::publication_name(completion->entry.intent->attempt)]);
    }
  }
  bool canceled = false;
  rgw_zone_set zone_set{};
  ret = processor.complete(accounted_size, etag, &mtime, set_mtime,
                           attrs, rgw::cksum::no_cksum, delete_at , nullptr, nullptr, nullptr,
                           (rgw_zone_set *)&zone_set, &canceled, rctx, log_op);
  if (ret < 0) {
    return ret;
  }

  if (canceled) {
    // A superseded PUT is not an acknowledged Restore.
    return -EIO;
  }

  // A failed journal ACK must not skip the existing post-publication index work.
  const int confirmed = completion
    ? rgw::restore::confirm_completion(*dpp, *this, completion->entry, tag, y) : 0;

  if (dest_obj.key.have_null_instance()) {
    /*
     * Keep a sole null version current: promote only when the OLH does
     * not already resolve to a real version, never demoting the latest.
     */
    rgw_obj head = dest_obj;
    head.key.instance.clear();
    RGWObjState* st = nullptr;
    if (get_obj_state(dpp, &obj_ctx, dest_bucket_info, head, &st, nullptr, true, y) >= 0 &&
        (!st->exists || st->obj.key.instance.empty() || st->obj.key.have_null_instance())) {
      set_olh(dpp, obj_ctx, dest_bucket_info, dest_obj_bi, false, nullptr,
              olh_epoch, real_time(), false, y, nullptr, log_op);
    }
  }

  /*
   * complete() doesn't write the separate version list entry; refresh it
   * so the listing reflects the restored size. No-op for non-versioned
   * entries.
   */
  int r = bucket_index_refresh_instance(dpp, dest_bucket_info, dest_obj_bi, y);
  if (r == -EOPNOTSUPP) {
    ldpp_dout(dpp, 4) << "WARNING: bucket_refresh_instance not supported by OSD; "
                      << "listing metadata for " << dest_obj << " may be stale" << dendl;
  } else if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to refresh listing entry for " << dest_obj
                      << ": " << r << dendl;
    return r;
  }

  // set size to be used to send bucket notification
  size = accounted_size;
  return confirmed;
}

int RGWRados::check_bucket_empty(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, optional_yield y)
{
  const auto& zonegroup = svc.site->get_zonegroup();
  if (bucket_info.zonegroup != zonegroup.id) {
    // don't check on this zone, the bucket's data belongs to another zonegroup
    return 0;
  }

  constexpr uint NUM_ENTRIES = 1000u;

  rgw_obj_index_key marker;
  string prefix;
  bool is_truncated;

  do {
    std::vector<rgw_bucket_dir_entry> ent_list;
    ent_list.reserve(NUM_ENTRIES);

    int r = cls_bucket_list_unordered(dpp,
                                      bucket_info,
                                      bucket_info.layout.current_index,
                                      RGW_NO_SHARD,
				      marker,
				      prefix,
				      NUM_ENTRIES,
				      true,
				      ent_list,
				      &is_truncated,
				      &marker,
                                      y);
    if (r < 0) {
      return r;
    }

    string ns;
    for (auto const& dirent : ent_list) {
      rgw_obj_key obj;

      if (rgw_obj_key::oid_to_key_in_ns(dirent.key.name, &obj, ns)) {
        return -ENOTEMPTY;
      }
    }
  } while (is_truncated);

  return 0;
}

int RGWRados::store_delete_bucket_info_flag(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, optional_yield y, const DoutPrefixProvider *dpp) {
  const rgw_bucket& bucket = bucket_info.bucket;
  static constexpr auto max_retries = 10;
  rgw::bucket_log_layout_generation index_log;
  int shards_num;
  int retries = 0;
  int r = 0;
  do {
    bucket_info.flags |= BUCKET_DELETED;
    index_log = bucket_info.layout.logs.back();
    shards_num = rgw::num_shards(index_log);
    const auto& log = bucket_info.layout.logs.back();
    bucket_info.layout.logs.push_back({log.gen+1, {rgw::BucketLogType::Deleted}});
    r = ctl.bucket->store_bucket_instance_info(bucket, bucket_info, y, dpp, RGWBucketCtl::BucketInstance::PutParams()
                                                                    .set_exclusive(false)
                                                                    .set_mtime(real_time())
                                                                    .set_attrs(&attrs)
                                                                    .set_orig_info(&bucket_info));
    if (r == -ECANCELED) {
      //racing write. re-read bucket info
      int ret = get_bucket_instance_info(bucket, bucket_info, nullptr, &attrs, y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 5) << "ERROR: failed to get bucket instance info for bucket=" << bucket.name << " ret=" << ret << dendl;
        r = ret;
        break;
      }
    }

  } while (r == -ECANCELED && ++retries < max_retries);

  if (r == 0) {
    for (int i = 0; i < shards_num; ++i) {
      ldpp_dout(dpp, 10) << "adding to data_log shard_id: " << i << " of gen:" << index_log.gen << dendl;
      int ret = svc.datalog_rados->add_entry(dpp, bucket_info, index_log, i,
                                                  null_yield);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << "WARNING: failed writing data log for bucket="
        << bucket_info.bucket << ", shard_id=" << i << "of generation="
        << index_log.gen << dendl;
        } // datalog error is not fatal
  }
  }

  return r;
}

int get_zone_ids(const DoutPrefixProvider *dpp,
				        rgw::sal::RadosStore* const driver,
                const rgw_zone_id source_zone,
                const rgw_bucket& bucket,
                std::vector<rgw_zone_id>& zids,
                optional_yield y)
{
  RGWBucketSyncPolicyHandlerRef source_handler;
  int ret = driver->get_sync_policy_handler(dpp, source_zone, bucket, &source_handler, y);
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "failed to get bucket sync policy handler (r=" << ret << ")" << dendl;
    return ret;
  }

  auto all_dests = source_handler->get_all_dests();
  rgw_zone_id last_zid;
  for (auto& diter : all_dests) {
    const auto& zid = diter.first;
    if (zid == last_zid) {
      continue;
    }
    last_zid = zid;
    zids.push_back(zid);
  }
  return 0;
}

int list_remote_buckets(const DoutPrefixProvider *dpp,
				               rgw::sal::RadosStore* const driver,
                       const rgw_zone_id source_zone,
                       std::vector<rgw_zone_id> zids,
                       const rgw_bucket& bucket,
                       optional_yield y)
{
  std::vector<bucket_unordered_list_result> peer_status;
  peer_status.resize(zids.size());

  RGWCoroutinesManager crs(driver->ctx(), driver->getRados()->get_cr_registry());
  RGWHTTPManager http(driver->ctx(), crs.get_completion_mgr());
  int ret = http.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }

  ret = crs.run(dpp, new RGWStatRemoteBucketCR(dpp, driver, source_zone, bucket, &http, zids, peer_status));
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed to fetch remote bucket stats " << cpp_strerror(ret) << dendl;
    return ret;
  }

  for (const auto& list_result: peer_status) {
    if (!list_result.entries.empty()) {
      return -ENOTEMPTY;
    }
  }
  return 0;
}

int check_remote_bucket_empty(const DoutPrefixProvider* dpp,
                              rgw::sal::RadosStore* const driver,
                              const rgw_zone_id source_zone,
                              RGWBucketInfo& bucket_info,
                              std::map<rgw_zone_id, RGWZone> zones,
                              const rgw_sync_policy_info* zg_sync_policy,
                              optional_yield y)
{
  std::vector<rgw_zone_id> zids;
  int ret = get_zone_ids(dpp, driver, source_zone, bucket_info.bucket, zids, y);
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "failed to get remote zones (r=" << ret << ")" << dendl;
    return ret;
  }

  /* when sync policy is configured to be unidirectional or some zones
     opted out of sync or due to object filtering with prefix or tags,
     the source and destination buckets can diverge. check for all such
     cases, list the buckets in those zones and return enotempty */

  bool is_zg_policy_directional = false;
  if (zg_sync_policy) {
    is_zg_policy_directional = zg_sync_policy->is_directional();
  }

  bool is_bucket_policy_directional = false;
  bool bucket_has_filter = false;
  auto bucket_sync_policy = bucket_info.sync_policy;
  if (bucket_sync_policy) {
    is_bucket_policy_directional = bucket_sync_policy->is_directional();
    bucket_has_filter = bucket_sync_policy->has_filter();
  }

  if (is_zg_policy_directional || is_bucket_policy_directional ||
      bucket_has_filter) {
    ldpp_dout(dpp, 10) << "sync policy exists. listing remote zones" << dendl;
    return list_remote_buckets(dpp, driver, source_zone, zids, bucket_info.bucket, y);
  }

  std::vector<rgw_zone_id> opt_out_zones; // zones not participating in sync
  for (const auto& z : zones) {
    if (std::find(zids.begin(), zids.end(), z.first) == zids.end()) {
      if (z.first == source_zone) {
        continue;
      }
      opt_out_zones.push_back(z.first);
    }
  }

  if (!opt_out_zones.empty()) {
    ldpp_dout(dpp, 10) << "sync policy exists. listing remote zones" << dendl;
    return list_remote_buckets(dpp, driver, source_zone, opt_out_zones, bucket_info.bucket, y);
  }
  return 0;
}

/**
 * Delete a bucket.
 * bucket: the name of the bucket to delete
 * Returns 0 on success, -ERR# otherwise.
 */
int RGWRados::delete_bucket(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp, bool check_empty)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0)
    return r;
  
  if (check_empty) {
    r = check_bucket_empty(dpp, bucket_info, y);
    if (r < 0) {
      return r;
    }
  }

  // check if asymmetric replication policy exists either at zonegroup or bucket level.
  // if objects still exist in remote zones, don't delete the bucket.
  if (svc.zone->is_syncing_bucket_meta()) {
    const rgw_zone_id source_zone = svc.zone->get_zone_params().get_id();
    int r = check_remote_bucket_empty(dpp, driver, source_zone, bucket_info,
                                      svc.zone->get_zonegroup().zones,
                                      &svc.zone->get_zonegroup().sync_policy, y);
    if (r == -ENOTEMPTY) {
      ldpp_dout(dpp, 0) << "ERROR: cannot delete bucket. objects exist in the bucket on another zone " << dendl;
      return r;
    } else if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list remote buckets" << dendl;
      // don't return.
    }
  }

  bool remove_ep = true;

  if (objv_tracker.read_version.empty()) {
    RGWBucketEntryPoint ep;
    r = ctl.bucket->read_bucket_entrypoint_info(bucket_info.bucket,
                                                &ep,
						null_yield,
                                                dpp,
                                                RGWBucketCtl::Bucket::GetParams()
                                                .set_objv_tracker(&objv_tracker));
    if (r < 0 ||
        (!bucket_info.bucket.bucket_id.empty() &&
         ep.bucket.bucket_id != bucket_info.bucket.bucket_id)) {
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: read_bucket_entrypoint_info() bucket=" << bucket_info.bucket << " returned error: r=" << r << dendl;
        /* we have no idea what caused the error, will not try to remove it */
      }
      /* 
       * either failed to read bucket entrypoint, or it points to a different bucket instance than
       * requested
       */
      remove_ep = false;
    }
  }
 
  if (remove_ep) {
    r = ctl.bucket->remove_bucket_entrypoint_info(bucket_info.bucket, y, dpp,
                                                  RGWBucketCtl::Bucket::RemoveParams()
                                                  .set_objv_tracker(&objv_tracker));
    if (r < 0)
      return r;
  }

  /* if the bucket is not synced we can remove the meta file */
  if (!svc.zone->is_syncing_bucket_meta()) {
    r = ctl.bucket->remove_bucket_instance_info(bucket, bucket_info, y, dpp);
    if (r < 0) {
      return r;
    }

    /* remove bucket index objects asynchronously by best effort */
    std::ignore = svc.bi->clean_index(dpp, y, bucket_info, bucket_info.layout.current_index);
  } else {
    // set 'deleted' flag for multisite replication to handle bucket instance removal
    r = store_delete_bucket_info_flag(bucket_info, attrs, y, dpp);
    if (r < 0) {
      // no need to treat this as an error
      ldpp_dout(dpp, 0) << "WARNING: failed to store bucket info flag 'deleted' on bucket: " << bucket.name << " r=" << r << dendl;
    } else {
      ldpp_dout(dpp, 20) << "INFO: setting bucket info flag to deleted for bucket: " << bucket.name << dendl;
    }
  }

  return 0;
}

int RGWRados::delete_vector_bucket(RGWBucketInfo& bucket_info, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 20) << "s3vector --- RGWRados::delete_vector_bucket called" << dendl;
  const rgw_bucket& bucket = bucket_info.bucket;

  bool remove_ep = true;

  int r;
  if (objv_tracker.read_version.empty()) {
    RGWBucketEntryPoint ep;
    r = ctl.vector_bucket->read_bucket_entrypoint_info(bucket_info.bucket,
                                                &ep,
						y,
                                                dpp,
                                                RGWBucketCtl::Bucket::GetParams()
                                                .set_objv_tracker(&objv_tracker));
    if (r < 0 ||
        (!bucket_info.bucket.bucket_id.empty() &&
         ep.bucket.bucket_id != bucket_info.bucket.bucket_id)) {
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: read_bucket_entrypoint_info() s3vector bucket=" << bucket_info.bucket << " returned error: r=" << r << dendl;
        /* we have no idea what caused the error, will not try to remove it */
      }
      /*
       * either failed to read bucket entrypoint, or it points to a different bucket instance than
       * requested
       */
      remove_ep = false;
    }
  }

  if (remove_ep) {
    r = ctl.vector_bucket->remove_bucket_entrypoint_info(bucket_info.bucket, y, dpp,
                                                  RGWBucketCtl::Bucket::RemoveParams()
                                                  .set_objv_tracker(&objv_tracker));
    if (r < 0)
      return r;
  }

  /*
   * vector buckets are never synced between zones
   * the meta file could always be removed right away
   */
  r = ctl.vector_bucket->remove_bucket_instance_info(bucket, bucket_info, y, dpp);
  if (r < 0) {
    return r;
  }

  if (bucket_info.layout.current_index.layout.type != rgw::BucketIndexType::Indexless) {
    std::ignore = svc.bi->clean_index(dpp, y, bucket_info, bucket_info.layout.current_index);
  }

  return 0;
}

// TODO add vector bucket support
int RGWRados::set_bucket_owner(rgw_bucket& bucket, ACLOwner& owner, const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWBucketInfo info;
  map<string, bufferlist> attrs;
  int r;

  if (bucket.bucket_id.empty()) {
    r = get_bucket_info(&svc, bucket.tenant, bucket.name, info, NULL, y, dpp, ctl.bucket, &attrs);
  } else {
    r = get_bucket_instance_info(bucket, info, nullptr, &attrs, y, dpp);
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "NOTICE: get_bucket_info on bucket=" << bucket.name << " returned err=" << r << dendl;
    return r;
  }

  info.owner = owner.id;

  r = put_bucket_instance_info(info, false, real_time(), &attrs, dpp, y, ctl.bucket);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "NOTICE: put_bucket_info on bucket=" << bucket.name << " returned err=" << r << dendl;
    return r;
  }

  return 0;
}


// TODO add vector bucket support
int RGWRados::set_buckets_enabled(vector<rgw_bucket>& buckets, bool enabled, const DoutPrefixProvider *dpp, optional_yield y)
{
  int ret = 0;

  vector<rgw_bucket>::iterator iter;

  for (iter = buckets.begin(); iter != buckets.end(); ++iter) {
    rgw_bucket& bucket = *iter;
    if (enabled) {
      ldpp_dout(dpp, 20) << "enabling bucket name=" << bucket.name << dendl;
    } else {
      ldpp_dout(dpp, 20) << "disabling bucket name=" << bucket.name << dendl;
    }

    RGWBucketInfo info;
    map<string, bufferlist> attrs;
    int r = get_bucket_info(&svc, bucket.tenant, bucket.name, info, NULL, y, dpp, ctl.bucket, &attrs);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: get_bucket_info on bucket=" << bucket.name << " returned err=" << r << ", skipping bucket" << dendl;
      ret = r;
      continue;
    }
    if (enabled) {
      info.flags &= ~BUCKET_SUSPENDED;
    } else {
      info.flags |= BUCKET_SUSPENDED;
    }

    r = put_bucket_instance_info(info, false, real_time(), &attrs, dpp, y, ctl.bucket);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: put_bucket_info on bucket=" << bucket.name << " returned err=" << r << ", skipping bucket" << dendl;
      ret = r;
      continue;
    }
  }
  return ret;
}

// TODO add vector bucket support
int RGWRados::bucket_suspended(const DoutPrefixProvider *dpp, rgw_bucket& bucket, bool *suspended, optional_yield y)
{
  RGWBucketInfo bucket_info;
  int ret = get_bucket_info(&svc, bucket.tenant, bucket.name, bucket_info, NULL, y, dpp, ctl.bucket);
  if (ret < 0) {
    return ret;
  }

  *suspended = bucket_info.bucket_suspended();
  return 0;
}

int RGWRados::Object::complete_atomic_modification(const DoutPrefixProvider *dpp, bool keep_tail, optional_yield y)
{
  int r = get_state(dpp, &state, &manifest, false, y);
  if (r < 0)
    return r;
  if ((!manifest) || keep_tail)
    return 0;

  cls_rgw_obj_chain chain;
  store->update_gc_chain(dpp, obj, *manifest, &chain);

  if (chain.empty()) {
    return 0;
  }

  string tag = (state->tail_tag.length() > 0 ? state->tail_tag.to_str() : state->obj_tag.to_str());
  if (store->gc == nullptr) {
    ldpp_dout(dpp, 0) << "deleting objects inline since gc isn't initialized" << dendl;
    //Delete objects inline just in case gc hasn't been initialised, prevents crashes
    store->delete_objs_inline(dpp, chain, tag, y);
  } else {
    auto [ret, leftover_chain] = store->gc->send_split_chain(chain, tag, y); // do it synchronously
    if (ret < 0 && leftover_chain) {
      //Delete objects inline if send chain to gc fails
      store->delete_objs_inline(dpp, *leftover_chain, tag, y);
    }
  }
  return 0;
}

void RGWRados::update_gc_chain(const DoutPrefixProvider *dpp, rgw_obj head_obj, RGWObjManifest& manifest, cls_rgw_obj_chain *chain)
{
  RGWObjManifest::obj_iterator iter;
  rgw_raw_obj raw_head;
  obj_to_raw(manifest.get_head_placement_rule(), head_obj, &raw_head);
  for (iter = manifest.obj_begin(dpp); iter != manifest.obj_end(dpp); ++iter) {
    const rgw_raw_obj& mobj = iter.get_location().get_raw_obj(this);
    if (mobj == raw_head)
      continue;
    cls_rgw_obj_key key(mobj.oid);
    chain->push_obj(mobj.pool.to_str(), key, mobj.loc);
  }
}

std::tuple<int, std::optional<cls_rgw_obj_chain>> RGWRados::send_chain_to_gc(cls_rgw_obj_chain& chain, const string& tag, optional_yield y)
{
  if (chain.empty()) {
    return {0, std::nullopt};
  }

  return gc->send_split_chain(chain, tag, y);
}

void RGWRados::delete_objs_inline(const DoutPrefixProvider *dpp, cls_rgw_obj_chain& chain,
                                  const string& tag, optional_yield y)
{
  if (chain.objs.empty()) {
    return;
  }

  // initialize an IoCtx for the first object's pool. RGWObjManifest uses the
  // same pool for all tail objects
  auto obj = chain.objs.begin();

  librados::IoCtx ioctx;
  int ret = rgw_init_ioctx(dpp, get_rados_handle(), obj->pool, ioctx);
  if (ret < 0) {
    return;
  }
  ioctx.set_pool_full_try();  // allow deletion at pool quota limit

  // issue deletions in parallel, up to max_aio at a time
  auto aio = rgw::make_throttle(cct->_conf->rgw_multi_obj_del_max_aio, y);
  static constexpr uint64_t cost = 1; // 1 throttle unit per request
  static constexpr uint64_t id = 0; // ids unused

  for (; obj != chain.objs.end(); ++obj) {
    ObjectWriteOperation op;
    cls_refcount_put(op, tag, true);

    rgw_raw_obj raw;
    raw.pool = std::move(obj->pool);
    raw.oid = std::move(obj->key.name);
    raw.loc = std::move(obj->loc);

    auto completed = aio->get(std::move(raw), rgw::Aio::librados_op(
            ioctx, std::move(op), y), cost, id);
    std::ignore = rgw::check_for_errors(completed);
  }

  auto completed = aio->drain();
  std::ignore = rgw::check_for_errors(completed);
}

static void accumulate_raw_stats(const rgw_bucket_dir_header& header,
                                 map<RGWObjCategory, RGWStorageStats>& stats)
{
  for (const auto& pair : header.stats) {
    const RGWObjCategory category = static_cast<RGWObjCategory>(pair.first);
    const rgw_bucket_category_stats& header_stats = pair.second;

    RGWStorageStats& s = stats[category];

    s.category = category;
    s.size += header_stats.total_size;
    s.size_rounded += header_stats.total_size_rounded;
    s.size_utilized += header_stats.actual_size;
    s.num_objects += header_stats.num_entries;
  }
}

int RGWRados::bucket_check_index(const DoutPrefixProvider *dpp, optional_yield y,
                                 const RGWBucketInfo& bucket_info,
				 map<RGWObjCategory, RGWStorageStats> *existing_stats,
				 map<RGWObjCategory, RGWStorageStats> *calculated_stats)
{
  std::map<int, bufferlist> buffers;
  int ret = svc.bi_rados->check_index(dpp, y, bucket_info, buffers);
  if (ret < 0) {
    return ret;
  }

  try {
    // decode and accumulate the results
    for (const auto& kv : buffers) {
      rgw_cls_check_index_ret result;
      cls_rgw_bucket_check_index_decode(kv.second, result);

      accumulate_raw_stats(result.existing_header, *existing_stats);
      accumulate_raw_stats(result.calculated_header, *calculated_stats);
    }
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return 0;
}

static int resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                      optional_yield y, RGWRados* store,
                                      RGWBucketInfo& bucket_info,
                                      RGWObjectCtx& obj_ctx,
                                      const RGWObjState& state)
{
  // only overwrite if the tag hasn't changed
  obj_ctx.set_atomic(state.obj, true);

  // use set_attrs() to update the mtime in a bucket index transaction so the
  // change is recorded in bilog and datalog entries. this will cause any peer
  // zones to resync the object
  auto add_attrs = std::map<std::string, bufferlist>{
    { RGW_ATTR_PREFIX "resync-encrypted-multipart", bufferlist{} },
  };

  return store->set_attrs(dpp, &obj_ctx, bucket_info, state.obj,
                          add_attrs, nullptr, y, true);
}

static void try_resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                           optional_yield y, RGWRados* store,
                                           RGWBucketInfo& bucket_info,
                                           RGWObjectCtx& obj_ctx,
                                           const rgw_bucket_dir_entry& dirent,
                                           Formatter* f)
{
  const auto obj = rgw_obj{bucket_info.bucket, dirent.key};

  RGWObjState* astate = nullptr;
  RGWObjManifest* manifest = nullptr;
  constexpr bool follow_olh = false; // dirent will have version ids
  int ret = store->get_obj_state(dpp, &obj_ctx, bucket_info, obj,
                                 &astate, &manifest, follow_olh, y);
  if (ret < 0) {
    ldpp_dout(dpp, 4) << obj << " does not exist" << dendl;
    return;
  }

  // check whether the object is encrypted
  if (auto i = astate->attrset.find(RGW_ATTR_CRYPT_MODE);
      i == astate->attrset.end()) {
    ldpp_dout(dpp, 4) << obj << " is not encrypted" << dendl;
    return;
  }

  // check whether the object is multipart
  if (!manifest) {
    ldpp_dout(dpp, 4) << obj << " has no manifest so is not multipart" << dendl;
    return;
  }
  const RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
  if (end.get_cur_part_id() == 0) {
    ldpp_dout(dpp, 4) << obj << " manifest is not multipart" << dendl;
    return;
  }

  ret = resync_encrypted_multipart(dpp, y, store, bucket_info,
                                   obj_ctx, *astate);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update " << obj
        << ": " << cpp_strerror(ret) << dendl;
    return;
  }

  f->open_object_section("object");
  encode_json("name", obj.key.name, f);
  if (!obj.key.instance.empty()) {
    encode_json("version", obj.key.instance, f);
  }
  encode_json("mtime", astate->mtime, f);
  f->close_section(); // "object"
}

int RGWRados::bucket_resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                                optional_yield y,
                                                rgw::sal::RadosStore* driver,
                                                RGWBucketInfo& bucket_info,
                                                const std::string& marker,
                                                RGWFormatterFlusher& flusher)
{
  RGWRados::Bucket target(this, bucket_info);
  RGWRados::Bucket::List list_op(&target);

  list_op.params.marker.name = marker;
  list_op.params.enforce_ns = true; // only empty ns
  list_op.params.list_versions = true;
  list_op.params.allow_unordered = true;

  /* List bucket entries in chunks. */
  static constexpr int MAX_LIST_OBJS = 100;
  std::vector<rgw_bucket_dir_entry> entries;
  entries.reserve(MAX_LIST_OBJS);

  int processed = 0;
  bool is_truncated = true;

  Formatter* f = flusher.get_formatter();
  f->open_array_section("progress");

  do {
    int ret = list_op.list_objects(dpp, MAX_LIST_OBJS, &entries, nullptr,
                                   &is_truncated, y);
    if (ret < 0) {
      return ret;
    }

    f->open_object_section("batch");
    f->open_array_section("modified");

    for (const auto& dirent : entries) {
      RGWObjectCtx obj_ctx{driver};
      try_resync_encrypted_multipart(dpp, y, this, bucket_info,
                                     obj_ctx, dirent, f);
    }

    f->close_section(); // "modified"

    processed += entries.size();
    encode_json("total processed", processed, f);
    encode_json("marker", list_op.get_next_marker().name, f);
    f->close_section(); // "batch"

    flusher.flush(); // flush after each 'chunk'
  } while (is_truncated);

  f->close_section(); // "progress" array
  return 0;
}

void RGWRados::remove_rgw_head_obj(ObjectWriteOperation& op)
{
  list<string> prefixes;
  prefixes.push_back(RGW_ATTR_OLH_PREFIX);
  prefixes.push_back(rgw::restore::publication_prefix);
  cls_rgw_remove_obj(op, prefixes);
}

void RGWRados::cls_obj_check_prefix_exist(ObjectOperation& op, const string& prefix, bool fail_if_exist)
{
  cls_rgw_obj_check_attrs_prefix(op, prefix, fail_if_exist);
}

void RGWRados::cls_obj_check_mtime(ObjectOperation& op, const real_time& mtime, bool high_precision_time, RGWCheckMTimeType type)
{
  cls_rgw_obj_check_mtime(op, mtime, high_precision_time, type);
}

struct tombstone_entry {
  ceph::real_time mtime;
  uint32_t zone_short_id;
  uint64_t pg_ver;

  tombstone_entry() = default;
  explicit tombstone_entry(const RGWObjState& state)
    : mtime(state.mtime), zone_short_id(state.zone_short_id),
      pg_ver(state.pg_ver) {}
};

/**
 * Delete an object.
 * bucket: name of the bucket storing the object
 * obj: name of the object to delete
 * force: if b.i. entry exists but head object does not, still remove entry
 * Returns: 0 on success, -ERR# otherwise.
 */
int RGWRados::Object::Delete::delete_obj(optional_yield y,
					 const DoutPrefixProvider* dpp,
					 bool log_op,
					 const bool force,
					 const bool skip_olh_obj_update)
{
  RGWRados *store = target->get_store();
  const rgw_obj& src_obj = target->get_obj();
  const string& instance = src_obj.key.instance;
  rgw_obj obj = target->get_obj();
  auto *const mutation_state = &result.mutation_state;

  if (mutation_state) {
    *mutation_state = Delete::MutationState::not_committed;
  }

  if (instance == "null") {
    obj.key.instance.clear();
  }

  bool explicit_marker_version = (!params.marker_version_id.empty());

  if (params.versioning_status & BUCKET_VERSIONED || explicit_marker_version) {
    bool add_log = log_op && store->svc.zone->need_to_log_data();

    if (instance.empty() || explicit_marker_version) {
      rgw_obj marker = obj;
      marker.key.instance.clear();

      if (!params.marker_version_id.empty()) {
        if (params.marker_version_id != "null") {
          marker.key.set_instance(params.marker_version_id);
        }
      } else if ((params.versioning_status & BUCKET_VERSIONS_SUSPENDED) == 0) {
	store->gen_rand_obj_instance_name(&marker);
      }

      result.version_id = marker.key.instance;
      if (result.version_id.empty()) {
        result.version_id = "null";
      }
      result.delete_marker = true;

      struct rgw_bucket_dir_entry_meta meta;

      meta.owner = to_string(params.obj_owner.id);
      meta.owner_display_name = params.obj_owner.display_name;

      if (real_clock::is_zero(params.mtime)) {
        meta.mtime = real_clock::now();
      } else {
        meta.mtime = params.mtime;
      }

      int r = target->get_state(dpp, &target->state, &target->manifest, false, y);
      if (r < 0)
        return r;
      RGWObjState* current_state = target->state;
      if (params.if_match || params.size_match ||
          !real_clock::is_zero(params.last_mod_time_match)) {
        r = target->get_current_version_state(dpp, current_state, y);
      }
      if (r == -ENOENT) {
        current_state = target->state;
      } else if (r < 0) {
        return r;
      }

      r = target->check_preconditions(dpp, params.size_match, params.last_mod_time_match, params.high_precision_time,
                                        params.if_match, nullptr, *current_state, y);
      if (r < 0) {
        return r;
      }

      r = store->set_olh(dpp, target->get_ctx(), target->get_bucket_info(), marker, true,
                             &meta, params.olh_epoch, params.unmod_since, params.high_precision_time,
                             y, params.zones_trace, add_log,
                             skip_olh_obj_update, mutation_state);
      if (r < 0) {
        return r;
      }
    } else {
      rgw_bucket_dir_entry dirent;

      int r = store->bi_get_instance(dpp, target->get_bucket_info(), obj, &dirent, y);
      if (r < 0) {
        return r;
      }

      using namespace std::string_literals;
      if (params.if_match && params.if_match != "*"sv) {
        string if_match = rgw_string_unquote(params.if_match);
        ldpp_dout(dpp, 10) << "checking precondtion if_match: " << if_match << ", etag: " << dirent.meta.etag << dendl;
        if(dirent.meta.etag != if_match) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      if (params.size_match.has_value()) {
        ldpp_dout(dpp, 10) << "checking precondtion size_match: " << params.size_match << ", size: " << dirent.meta.size << dendl;
        if (params.size_match != dirent.meta.size) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      if (!real_clock::is_zero(params.last_mod_time_match)) {
        struct timespec ctime = ceph::real_clock::to_timespec(dirent.meta.mtime);
        struct timespec last_mod_time = ceph::real_clock::to_timespec(params.last_mod_time_match);
        if (!params.high_precision_time) {
          ctime.tv_nsec = 0;
          last_mod_time.tv_nsec = 0;
        }

        ldpp_dout(dpp, 10) << "checking precondtion If-Match-Last-Modified-Time: " << params.last_mod_time_match
                           << ", Last-Modified: " << ctime << ", with high_precision_time:" << params.high_precision_time << dendl;
        if (ctime != last_mod_time) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      result.delete_marker = dirent.is_delete_marker();
      r = store->unlink_obj_instance(
	dpp, target->get_ctx(), target->get_bucket_info(), obj,
	params.olh_epoch, y, params.bilog_flags,
	params.null_verid, params.zones_trace, add_log, force,
        skip_olh_obj_update, mutation_state);
      if (r < 0) {
        return r;
      }
      result.version_id = instance;
    }

    if (add_log) {
      BucketShard *bs = nullptr;
      int r = target->get_bucket_shard(&bs, dpp, y);
      if (r < 0) {
        ldpp_dout(dpp, 5) << "failed to get BucketShard object: r=" << r
                          << dendl;
        return r;
      }

      r = add_datalog_entry(dpp, store->svc.datalog_rados,
			    target->get_bucket_info(),
			    target->get_obj().get_hash_object(),
			    bs->shard_id, y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "failed to write datalog for object: r=" << r << dendl;
        return r;
      }
    }

    return 0;
  } // if versioned bucket

  std::optional<RGWRados::Bucket> admitted_bucket;
  std::optional<RGWRados::Bucket::UpdateIndex> admitted_index;
  if (target->get_bucket_info().salad_catalog_enrolled()) {
    admitted_index.emplace(&admitted_bucket.emplace(store, target->get_bucket_info()), obj);
    // Establish authority before interpreting native head absence as a no-op:
    if (const int admitted = admitted_index->bind_salad_catalog(dpp, y); admitted < 0) {
      return admitted;
    }
  }

  rgw_rados_ref ref;
  int r = store->get_obj_head_ref(dpp, target->get_bucket_info(), obj, &ref);
  if (r < 0) {
    return r;
  }

  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  r = target->get_state(dpp, &state, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  if (!state->exists) {
    if (!force) {
      target->invalidate_state();
      return -ENOENT;
    } else {
      ldpp_dout(dpp, 5) << "WARNING: head for \"" << src_obj <<
                        "\" does not exist; will continue with deleting bucket "
                        "index entry(ies)" << dendl;
    }
  }

  ObjectWriteOperation op;
  if (!real_clock::is_zero(params.unmod_since)) {
    struct timespec ctime = ceph::real_clock::to_timespec(state->mtime);
    struct timespec unmod = ceph::real_clock::to_timespec(params.unmod_since);
    if (!params.high_precision_time) {
      ctime.tv_nsec = 0;
      unmod.tv_nsec = 0;
    }

    ldpp_dout(dpp, 10) << "If-UnModified-Since: " << params.unmod_since << " Last-Modified: " << ctime << dendl;
    if (ctime > unmod) {
      return -ERR_PRECONDITION_FAILED;
    }

    /* only delete object if mtime is less than or equal to params.unmod_since */
    store->cls_obj_check_mtime(op, params.unmod_since, params.high_precision_time, CLS_RGW_CHECK_TIME_MTIME_LE);
  }
  uint64_t obj_accounted_size = state->accounted_size;

  if (params.abortmp) {
    obj_accounted_size = params.parts_accounted_size;
  }

  if (!real_clock::is_zero(params.expiration_time)) {
    bufferlist bl;
    real_time delete_at;

    if (state->get_attr(RGW_ATTR_DELETE_AT, bl)) {
      try {
        auto iter = bl.cbegin();
        decode(delete_at, iter);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode RGW_ATTR_DELETE_AT" << dendl;
	return -EIO;
      }

      if (params.expiration_time != delete_at) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  if (!state->exists) {
    if (!force) {
      target->invalidate_state();
      return -ENOENT;
    } else {
      ldpp_dout(dpp, 5) << "WARNING: head for \"" << src_obj <<
	"\" does not exist; will continue with deleting bucket "
	"index entry(ies)" << dendl;
    }
  }

  r = target->check_preconditions(dpp, params.size_match, params.last_mod_time_match, params.high_precision_time,
                                    params.if_match, nullptr, *state, y);
  if (!real_clock::is_zero(params.last_mod_time_match)) {
    /* only delete object if mtime is equal to params.last_mod_time_match */
    store->cls_obj_check_mtime(op, params.last_mod_time_match, params.high_precision_time, CLS_RGW_CHECK_TIME_MTIME_EQ);
  }
  if (r < 0) {
    return r;
  }

  RGWBucketInfo& bucket_info = target->get_bucket_info();

  auto& bop = admitted_bucket ? *admitted_bucket : admitted_bucket.emplace(store, bucket_info);
  auto& index_op = admitted_index ? *admitted_index : admitted_index.emplace(&bop, obj);

  index_op.set_zones_trace(params.zones_trace);
  index_op.set_bilog_flags(params.bilog_flags);

  if (params.null_verid) {
    index_op.set_bilog_flags(params.bilog_flags | RGW_BILOG_NULL_VERSION);
  }

  const bool fenced_retirement = RGW_OBJ_NS_MULTIPART == obj.key.ns &&
    obj.key.name.ends_with(::rgw::multipart::metadata_suffix) &&
    params.check_objv && params.check_objv->ver && !params.check_objv->tag.empty() &&
    (!params.remove_objs || std::ranges::all_of(*params.remove_objs, [](const auto& key) {
      return key.name.starts_with(::rgw::multipart::metadata_index_prefix) &&
        !key.name.ends_with(::rgw::multipart::metadata_suffix);
    }));
  // Own the predicate before preparing; it must not advance across an observer barrier.
  auto retirement_version = fenced_retirement ? std::optional {*params.check_objv} : std::nullopt;
  // A different deletion submission must never adopt an earlier RETIRE tag with a newer predicate.
  const auto retirement_tag = fenced_retirement ? gen_rand_alphanumeric(store->ctx(), 32) : string {};
  r = index_op.prepare(dpp, fenced_retirement ? CLS_RGW_OP_RETIRE : CLS_RGW_OP_DEL,
                       fenced_retirement ? &retirement_tag : &state->write_tag, y, std::nullopt,
                       fenced_retirement ? ref.ioctx.get_id() : -1,
                       fenced_retirement ? ref.obj.pool.ns : string {});
  if (r < 0) {
    return r;
  }

  if (params.multipart_lock) {
    params.multipart_lock->get().assert_locked(op);
  }
  store->remove_rgw_head_obj(op);

  if (retirement_version) {
    cls_version_check(op, *retirement_version, VER_COND_EQ);
  } else if (params.check_objv != nullptr) {
    cls_version_check(op, *params.check_objv, VER_COND_EQ);
  }

  auto& ioctx = ref.ioctx;
  ioctx.set_pool_full_try(); // allow deletion at pool quota limit
  version_t epoch = 0;
  if (mutation_state) {
    *mutation_state = Delete::MutationState::indeterminate;
  }

  r = rgw_rados_operate(dpp, ioctx, ref.obj.oid, std::move(op), y, 0, nullptr, &epoch);

  if (r < 0 && -ETIMEDOUT != r && mutation_state) {
    *mutation_state = Delete::MutationState::not_committed;
  }

  /* raced with another operation, object state is indeterminate */
  const bool need_invalidate = (r == -ECANCELED);

  int64_t poolid = ioctx.get_id();
  if (r == -ETIMEDOUT) {
    // rgw can't determine whether or not the delete succeeded, shouldn't be calling either of complete_del() or cancel()
    // leaving that pending entry in the index so that bucket listing can recover with check_disk_state() and cls_rgw_suggest_changes()
    ldpp_dout(dpp, 0) << "ERROR: rgw_rados_operate returned r=" << r << dendl;
  } else if (r >= 0 || r == -ENOENT) {
    if (mutation_state) {
      *mutation_state = Delete::MutationState::indeterminate;
    }

    tombstone_cache_t *obj_tombstone_cache = store->get_tombstone_cache();
    if (obj_tombstone_cache) {
      tombstone_entry entry{*state};
      obj_tombstone_cache->add(obj, entry);
    }
    r = index_op.complete_del(
      dpp, poolid, epoch, state->mtime, params.remove_objs, y, log_op,
      std::nullopt, mutation_state);

    int ret = target->complete_atomic_modification(dpp, false, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: complete_atomic_modification returned ret=" << ret << dendl;
    }
    /* other than that, no need to propagate error */
  } else {
    int ret = index_op.cancel(dpp, params.remove_objs, y, log_op);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: index_op.cancel() returned ret=" << ret << dendl;
    }
  }

  if (need_invalidate) {
    target->invalidate_state();
  }

  if (r < 0 && !rgw::native_commit_known(*mutation_state)) {
    return r;
  }

  /* update quota cache */
  store->quota_handler->update_stats(params.bucket_owner, obj.bucket, -1, 0, obj_accounted_size);

  return r;
}

int RGWRados::delete_obj(const DoutPrefixProvider *dpp,
                         RGWObjectCtx& obj_ctx,
                         const RGWBucketInfo& bucket_info,
                         const rgw_obj& obj,
                         int versioning_status, optional_yield y,// versioning flags defined in enum RGWBucketFlags
                         bool null_verid,
                         uint16_t bilog_flags,
                         const real_time& expiration_time,
                         rgw_zone_set *zones_trace,
                         bool log_op,
                         const bool force, // force removal even if head object is broken
                         const bool skip_olh_obj_update) // true for all deletes (except the last one) initiated by a multi-object delete op
{
  RGWRados::Object del_target(this, bucket_info, obj_ctx, obj);
  RGWRados::Object::Delete del_op(&del_target);

  del_op.params.bucket_owner = bucket_info.owner;
  del_op.params.versioning_status = versioning_status;
  del_op.params.bilog_flags = bilog_flags;
  del_op.params.expiration_time = expiration_time;
  del_op.params.zones_trace = zones_trace;
  del_op.params.null_verid = null_verid;

  return del_op.delete_obj(y, dpp, log_op, force, skip_olh_obj_update);
}

int RGWRados::delete_raw_obj(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  ObjectWriteOperation op;

  op.remove();
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0)
    return r;

  return 0;
}

int RGWRados::delete_obj_index(const rgw_obj& obj, ceph::real_time mtime,
			       const DoutPrefixProvider *dpp, optional_yield y,
                               std::optional<uint64_t> salad_catalog_generation)
{
  std::string oid, key;
  get_obj_bucket_and_oid_loc(obj, oid, key);

  RGWBucketInfo bucket_info;
  int ret = get_bucket_instance_info(obj.bucket, bucket_info, NULL, NULL, y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "() get_bucket_instance_info(bucket=" << obj.bucket << ") returned ret=" << ret << dendl;
    return ret;
  }

  RGWRados::Bucket bop(this, bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

  return index_op.complete_del(
    dpp, -1 /* pool */, 0, mtime, nullptr, y, true /* log_op */,
    salad_catalog_generation);
}

static void generate_fake_tag(const DoutPrefixProvider *dpp, RGWRados* store, map<string, bufferlist>& attrset, RGWObjManifest& manifest, bufferlist& manifest_bl, bufferlist& tag_bl)
{
  string tag;

  RGWObjManifest::obj_iterator mi = manifest.obj_begin(dpp);
  if (mi != manifest.obj_end(dpp)) {
    if (manifest.has_tail()) // first object usually points at the head, let's skip to a more unique part
      ++mi;
    tag = mi.get_location().get_raw_obj(store).oid;
    tag.append("_");
  }

  unsigned char md5[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  hash.Update((const unsigned char *)manifest_bl.c_str(), manifest_bl.length());

  map<string, bufferlist>::iterator iter = attrset.find(RGW_ATTR_ETAG);
  if (iter != attrset.end()) {
    bufferlist& bl = iter->second;
    hash.Update((const unsigned char *)bl.c_str(), bl.length());
  }

  hash.Final(md5);
  buf_to_hex(md5, std::back_inserter(tag));

  ldpp_dout(dpp, 10) << "generate_fake_tag new tag=" << tag << dendl;

  tag_bl.append(tag.c_str(), tag.size() + 1);
}

static bool is_olh(map<string, bufferlist>& attrs)
{
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_OLH_VER);
  return (iter != attrs.end());
}

static bool has_olh_tag(map<string, bufferlist>& attrs)
{
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_OLH_ID_TAG);
  return (iter != attrs.end());
}

int RGWRados::get_olh_target_state(const DoutPrefixProvider *dpp, RGWObjectCtx&
				   obj_ctx, RGWBucketInfo& bucket_info,
				   const rgw_obj& obj, RGWObjState *olh_state,
				   RGWObjStateManifest **psm, optional_yield y)
{
  ceph_assert(olh_state->is_olh);

  rgw_obj target;
  int r = RGWRados::follow_olh(dpp, bucket_info, obj_ctx, olh_state,
                               obj, &target, y); /* might return -EAGAIN */
  if (r < 0) {
    return r;
  }

  // if prefetch was requested, apply it to the target too
  if (olh_state->prefetch_data) {
    obj_ctx.set_prefetch_data(target);
  }

  return get_obj_state(dpp, &obj_ctx, bucket_info, target, psm, false, y);
}

int RGWRados::get_obj_state_impl(const DoutPrefixProvider *dpp, RGWObjectCtx *octx,
                                 RGWBucketInfo& bucket_info, const rgw_obj& obj,
                                 RGWObjStateManifest** psm, bool follow_olh,
                                 optional_yield y, bool assume_noent,
                                 const rgw_placement_rule *placement_rule)
{
  if (obj.empty()) {
    return -EINVAL;
  }

  bool need_follow_olh = follow_olh && obj.key.instance.empty();

  RGWObjStateManifest *sm = octx->get_state(obj);
  RGWObjState *s = &(sm->state);
  ldpp_dout(dpp, 20) << "get_obj_state: octx=" << (void *)octx << " obj=" << obj << " state=" << (void *)s << " s->prefetch_data=" << s->prefetch_data << dendl;
  *psm = sm;
  if (s->has_attrs) {
    if (s->is_olh && need_follow_olh) {
      return get_olh_target_state(dpp, *octx, bucket_info, obj, s, psm, y);
    }
    return 0;
  }

  s->obj = obj;

  rgw_raw_obj raw_obj;
  // use the caller's placement rule if given (e.g. a multipart part's tail placement)
  obj_to_raw(placement_rule ? *placement_rule : bucket_info.placement_rule, obj, &raw_obj);

  int r = -ENOENT;

  if (!assume_noent) {
    r = RGWRados::raw_obj_stat(dpp, raw_obj, &s->size, &s->mtime, &s->epoch, &s->attrset, (s->prefetch_data ? &s->data : NULL), &s->objv_tracker, y);
  }

  if (r == -ENOENT) {
    s->exists = false;
    s->has_attrs = true;
    tombstone_entry entry;
    if (obj_tombstone_cache && obj_tombstone_cache->find(obj, entry)) {
      s->mtime = entry.mtime;
      s->zone_short_id = entry.zone_short_id;
      s->pg_ver = entry.pg_ver;
      ldpp_dout(dpp, 20) << __func__ << "(): found obj in tombstone cache: obj=" << obj
          << " mtime=" << s->mtime << " pgv=" << s->pg_ver << dendl;
    } else {
      s->mtime = real_time();
    }
    return 0;
  }
  if (r < 0)
    return r;

  s->exists = true;
  s->has_attrs = true;
  s->accounted_size = s->size;
  if (rgw::restore::publication_tombstone(s->size, s->attrset)) {
    s->exists = false;
    return 0;
  }

  auto iter = s->attrset.find(RGW_ATTR_ETAG);
  if (iter != s->attrset.end()) {
    /* get rid of extra null character at the end of the etag, as we used to store it like that */
    bufferlist& bletag = iter->second;
    if (bletag.length() > 0 && bletag[bletag.length() - 1] == '\0') {
      bufferlist newbl;
      bletag.splice(0, bletag.length() - 1, &newbl);
      bletag = std::move(newbl);
    }
  }

  iter = s->attrset.find(RGW_ATTR_COMPRESSION);
  const bool compressed = (iter != s->attrset.end());
  if (compressed) {
    // use uncompressed size for accounted_size
    try {
      RGWCompressionInfo info;
      auto p = iter->second.cbegin();
      decode(info, p);
      s->accounted_size = info.orig_size; 
    } catch (buffer::error&) {
      ldpp_dout(dpp, 0) << "ERROR: could not decode compression info for object: " << obj << dendl;
      return -EIO;
    }
  }

  if (iter = s->attrset.find(RGW_ATTR_SHADOW_OBJ); iter != s->attrset.end()) {
    const bufferlist& bl = iter->second;
    auto it = bl.begin();
    it.copy(bl.length(), s->shadow_obj);
    s->shadow_obj[bl.length()] = '\0';
  }
  if (iter = s->attrset.find(RGW_ATTR_ID_TAG); iter != s->attrset.end()) {
    s->obj_tag = iter->second;
  }
  if (iter = s->attrset.find(RGW_ATTR_TAIL_TAG); iter != s->attrset.end()) {
    s->tail_tag = iter->second;
  }

  if (iter = s->attrset.find(RGW_ATTR_MANIFEST); iter != s->attrset.end()) {
    bufferlist manifest_bl = iter->second;
    auto miter = manifest_bl.cbegin();
    try {
      sm->manifest.emplace();
      decode(*sm->manifest, miter);
      sm->manifest->set_head(bucket_info.placement_rule, obj, s->size); /* patch manifest to reflect the head we just read, some manifests might be
                                             broken due to old bugs */
      s->size = sm->manifest->get_obj_size();
      if (!compressed)
        s->accounted_size = s->size;
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: couldn't decode manifest" << dendl;
      return -EIO;
    }
    ldpp_dout(dpp, 10) << "manifest: total_size = " << sm->manifest->get_obj_size() << dendl;
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>() && \
	sm->manifest->has_explicit_objs()) {
      RGWObjManifest::obj_iterator mi;
      for (mi = sm->manifest->obj_begin(dpp); mi != sm->manifest->obj_end(dpp); ++mi) {
        ldpp_dout(dpp, 20) << "manifest: ofs=" << mi.get_ofs() << " loc=" << mi.get_location().get_raw_obj(this) << dendl;
      }
    }

    if (!s->obj_tag.length()) {
      /*
       * Uh oh, something's wrong, object with manifest should have tag. Let's
       * create one out of the manifest, would be unique
       */
      generate_fake_tag(dpp, this, s->attrset, *sm->manifest, manifest_bl, s->obj_tag);
      s->fake_tag = true;
    }
  }

  /**
   * For AEAD encryption: adjust accounted_size to original plaintext size.
   * This ensures Content-Length headers and range requests use plaintext size.
   * Helpers return false for non-AEAD modes (including CBC), so this is a no-op
   * outside of AEAD.
   * Must be after manifest handling since manifest->get_obj_size() returns
   * encrypted size and re-sets accounted_size.
   */
  if (!compressed && s->accounted_size == s->size) {
    uint64_t original_size = 0;
    if (rgw_get_aead_original_size(dpp, s->attrset, &original_size)) {
      s->accounted_size = original_size;
    } else {
      uint64_t decrypted_size = 0;
      if (rgw_get_aead_decrypted_size(dpp, s->attrset, s->size, &decrypted_size)) {
        s->accounted_size = decrypted_size;
      }
    }
  }
  if (iter = s->attrset.find(RGW_ATTR_PG_VER); iter != s->attrset.end()) {
    const bufferlist& pg_ver_bl = iter->second;
    if (pg_ver_bl.length()) {
      auto pgbl = pg_ver_bl.cbegin();
      try {
        decode(s->pg_ver, pgbl);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode pg ver attr for object " << s->obj << ", non-critical error, ignoring" << dendl;
      }
    }
  }
  if (iter = s->attrset.find(RGW_ATTR_SOURCE_ZONE); iter != s->attrset.end()) {
    const bufferlist& zone_short_id_bl = iter->second;
    if (zone_short_id_bl.length()) {
      auto zbl = zone_short_id_bl.cbegin();
      try {
        decode(s->zone_short_id, zbl);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode zone short id attr for object " << s->obj << ", non-critical error, ignoring" << dendl;
      }
    }
  }
  if (s->obj_tag.length()) {
    ldpp_dout(dpp, 20) << "get_obj_state: setting s->obj_tag to " << s->obj_tag.c_str() << dendl;
  } else {
    ldpp_dout(dpp, 20) << "get_obj_state: s->obj_tag was set empty" << dendl;
  }

  /* an object might not be olh yet, but could have olh id tag, so we should set it anyway if
   * it exist, and not only if is_olh() returns true
   */
  if (iter = s->attrset.find(RGW_ATTR_OLH_ID_TAG); iter != s->attrset.end()) {
    s->olh_tag = iter->second;
  }

  if (is_olh(s->attrset)) {
    s->is_olh = true;

    ldpp_dout(dpp, 20) << __func__ << ": setting s->olh_tag to " << string(s->olh_tag.c_str(), s->olh_tag.length()) << dendl;

    if (need_follow_olh) {
      return get_olh_target_state(dpp, *octx, bucket_info, obj, s, psm, y);
    } else if (obj.key.have_null_instance() && !sm->manifest) {
      // read null version, and the head object only have olh info
      s->exists = false;
      return -ENOENT;
    }
  }

  return 0;
}

int RGWRados::get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *octx,
                            RGWBucketInfo& bucket_info, const rgw_obj& obj,
                            RGWObjStateManifest** psm, bool follow_olh,
                            optional_yield y, bool assume_noent,
                            const rgw_placement_rule *placement_rule)
{
  int ret;
  unsigned attempts = 0;

  do {
    ret = get_obj_state_impl(dpp, octx, bucket_info, obj, psm,
                             follow_olh, y, assume_noent, placement_rule);
  } while (ret == -EAGAIN && ++attempts < 5);

  return ret == -EAGAIN ? -ERR_SERVICE_UNAVAILABLE : ret;
}

int RGWRados::get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *rctx,
                            RGWBucketInfo& bucket_info, const rgw_obj& obj,
                            RGWObjState** pstate, RGWObjManifest** pmanifest,
                            bool follow_olh, optional_yield y, bool assume_noent)
{
  RGWObjStateManifest* sm = nullptr;
  int r = get_obj_state(dpp, rctx, bucket_info, obj, &sm,
                        follow_olh, y, assume_noent);
  if (pstate) {
    *pstate = &sm->state;
  }
  if (r < 0) {
    return r;
  }
  if (pmanifest) {
    if (sm->manifest) {
      *pmanifest = &(*sm->manifest);
    } else {
      *pmanifest = nullptr;
    }
  }
  return 0;
}

int RGWRados::Object::get_manifest(const DoutPrefixProvider *dpp, RGWObjManifest **pmanifest, optional_yield y)
{
  RGWObjState *astate;
  int r = get_state(dpp, &astate, pmanifest, true, y);
  if (r < 0) {
    return r;
  }

  return 0;
}

int RGWRados::Object::Read::get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& dest, optional_yield y)
{
  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  int r = source->get_state(dpp, &state, &manifest, true, y);
  if (r < 0)
    return r;
  if (!state->exists)
    return -ENOENT;
  if (!state->get_attr(name, dest))
    return -ENODATA;

  return 0;
}

int RGWRados::Object::Stat::stat_async(const DoutPrefixProvider *dpp)
{
  RGWObjectCtx& ctx = source->get_ctx();
  rgw_obj& obj = source->get_obj();
  RGWRados *store = source->get_store();

  RGWObjStateManifest *sm = ctx.get_state(obj);
  result.obj = obj;
  if (sm->state.has_attrs) {
    state.ret = 0;
    result.size = sm->state.size;
    result.mtime = ceph::real_clock::to_timespec(sm->state.mtime);
    result.attrs = sm->state.attrset;
    result.manifest = sm->manifest;
    return 0;
  }

  string oid;
  string loc;
  get_obj_bucket_and_oid_loc(obj, oid, loc);

  int r = store->get_obj_head_ioctx(dpp, source->get_bucket_info(), obj, &state.io_ctx);
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  op.stat2(&result.size, &result.mtime, NULL);
  op.getxattrs(&result.attrs, NULL);
  state.completion = librados::Rados::aio_create_completion(nullptr, nullptr);
  state.io_ctx.locator_set_key(loc);
  r = state.io_ctx.aio_operate(oid, state.completion, &op, NULL);
  if (r < 0) {
    ldpp_dout(dpp, 5) << __func__
						   << ": ERROR: aio_operate() returned ret=" << r
						   << dendl;
    return r;
  }

  return 0;
}


int RGWRados::Object::Stat::wait(const DoutPrefixProvider *dpp)
{
  if (!state.completion) {
    return state.ret;
  }

  state.completion->wait_for_complete();
  state.ret = state.completion->get_return_value();
  state.completion->release();

  if (state.ret != 0) {
    return state.ret;
  }

  return finish(dpp);
}

int RGWRados::Object::Stat::finish(const DoutPrefixProvider *dpp)
{
  map<string, bufferlist>::iterator iter = result.attrs.find(RGW_ATTR_MANIFEST);
  if (iter != result.attrs.end()) {
    bufferlist& bl = iter->second;
    auto biter = bl.cbegin();
    try {
      result.manifest.emplace();
      decode(*result.manifest, biter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": failed to decode manifest"  << dendl;
      return -EIO;
    }
  }

  return 0;
}

int RGWRados::append_atomic_test(const DoutPrefixProvider *dpp, RGWObjectCtx* octx,
                                 RGWBucketInfo& bucket_info, const rgw_obj& obj,
                                 ObjectOperation& op, RGWObjState **pstate,
				 RGWObjManifest** pmanifest, optional_yield y)
{
  if (!octx)
    return 0;

  int r = get_obj_state(dpp, octx, bucket_info, obj, pstate, pmanifest, false, y);
  if (r < 0)
    return r;

  return append_atomic_test(dpp, *pstate, op);
}

int RGWRados::append_atomic_test(const DoutPrefixProvider *dpp,
                                 const RGWObjState* state,
                                 librados::ObjectOperation& op)
{
  if (!state->is_atomic) {
    ldpp_dout(dpp, 20) << "state for obj=" << state->obj << " is not atomic, not appending atomic test" << dendl;
    return 0;
  }

  if (state->obj_tag.length() > 0 && !state->fake_tag) {// check for backward compatibility
    op.cmpxattr(RGW_ATTR_ID_TAG, LIBRADOS_CMPXATTR_OP_EQ, state->obj_tag);
  } else if (state->epoch != 0) {
    op.assert_version(state->epoch);
  } else {
    ldpp_dout(dpp, 20) << "state has no observed generation, not appending atomic test" << dendl;
  }
  return 0;
}

int RGWRados::Object::get_state(const DoutPrefixProvider *dpp, RGWObjState **pstate, RGWObjManifest **pmanifest, bool follow_olh, optional_yield y, bool assume_noent)
{
  return store->get_obj_state(dpp, &ctx, bucket_info, obj, pstate, pmanifest, follow_olh, y, assume_noent);
}

void RGWRados::Object::invalidate_state()
{
  ctx.invalidate(obj);
}

int RGWRados::Object::get_current_version_state(const DoutPrefixProvider *dpp, RGWObjState*& current_state, optional_yield y)
{
  // objects in versioning-enabled buckets don't get overwritten.
  // preconditions refer to the current version instead
  current_state = state;
  rgw_obj current_obj = obj;
  current_obj.key.instance.clear();
  constexpr bool follow_olh = true; // look up current version
  int r = store->get_obj_state(dpp, &ctx, bucket_info, current_obj,
                           &current_state, nullptr, follow_olh, y);
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to load current version or no current object version for preconditions on " << current_obj << dendl;
    current_state = nullptr;
    return r;
  } else {
    ldpp_dout(dpp, 4) << "loaded current object " << current_state->obj
                      << " for preconditions" << dendl;
  }

  return 0;
}

int RGWRados::Object::check_preconditions(const DoutPrefixProvider *dpp, std::optional<uint64_t> size_match,
                                            ceph::real_time last_mod_time_match, bool high_precision_time,
                                            const char *if_match, const char *if_nomatch, RGWObjState& current_state, optional_yield y)
{
  if (size_match.has_value()) {
    ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions size_match: " << size_match.value() << ", size: " << current_state.size << dendl;
      if (current_state.size != size_match) {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  if (!real_clock::is_zero(last_mod_time_match)) {
    struct timespec ctime = ceph::real_clock::to_timespec(current_state.mtime);
    struct timespec last_mod_time = ceph::real_clock::to_timespec(last_mod_time_match);
    if (!high_precision_time) {
      ctime.tv_nsec = 0;
      last_mod_time.tv_nsec = 0;
    }

    ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions If-Match-Last-Modified-Time: " << last_mod_time_match
                       << ", Last-Modified: " << ctime << ", with high_precision_time:" << high_precision_time << dendl;
    if (ctime != last_mod_time) {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  using namespace std::string_literals;
  if (if_match) {
    if (if_match == "*"sv) {
      // test the object is existing
      if (!current_state.exists) {
        return -ENOENT;
      }
    } else {
      bufferlist bl;
      if (current_state.get_attr(RGW_ATTR_ETAG, bl)) {
        string if_match_str = rgw_string_unquote(if_match);
        string etag = string(bl.c_str(), bl.length());
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match: " << if_match_str << ", etag: " << etag << dendl;
        if (if_match_str != etag) {
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match object has no etag" << dendl;
        return (!current_state.exists)? -ENOENT: -ERR_PRECONDITION_FAILED;
      }
    }
  }

  if (if_nomatch) {
    if (if_nomatch == "*"sv) {
      // test the object is NOT existing
      if (current_state.exists) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      bufferlist bl;
      if (current_state.get_attr(RGW_ATTR_ETAG, bl)) {
        string if_nomatch_str = rgw_string_unquote(if_nomatch);
        string etag = string(bl.c_str(), bl.length());
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match: " << if_nomatch_str << ", etag: " << etag << dendl;
        if (if_nomatch_str == etag) {
          return -ERR_PRECONDITION_FAILED;
        }
      }
    }
  }

  return 0;
}

int RGWRados::Object::prepare_atomic_modification(const DoutPrefixProvider *dpp, ObjectWriteOperation& op, bool reset_obj,
                                                  const string *ptag, bool modify_tail, bool set_attr_id_tag, optional_yield y)
{
  if (!state->is_atomic) {
    ldpp_dout(dpp, 20) << "prepare_atomic_modification: state is not atomic. state=" << (void *) state << dendl;

    if (reset_obj) {
      op.create(false);
      store->remove_rgw_head_obj(op); // we're not dropping reference here, actually removing object
    }

    return 0;
  }

  if (set_attr_id_tag) {
    /* first verify that the object wasn't replaced under */
    op.cmpxattr(RGW_ATTR_ID_TAG, LIBRADOS_CMPXATTR_OP_EQ, state->obj_tag);
    // FIXME: need to add FAIL_NOTEXIST_OK for racing deletion
  }

  if (reset_obj) {
    if (state->exists || rgw::restore::publication_tombstone(state->size, state->attrset)) {
      op.create(false);
      store->remove_rgw_head_obj(op);
    } else {
      op.create(true);
    }
  }

  if (ptag) {
    state->write_tag = *ptag;
  } else {
    append_rand_alpha(store->ctx(), state->write_tag, state->write_tag, 32);
  }
  bufferlist bl;
  bl.append(state->write_tag.c_str(), state->write_tag.size() + 1);

  ldpp_dout(dpp, 10) << "setting object write_tag=" << state->write_tag << dendl;

  op.setxattr(RGW_ATTR_ID_TAG, bl);
  if (modify_tail) {
    op.setxattr(RGW_ATTR_TAIL_TAG, bl);
  }

  return 0;
}

/**
 * Set an attr on an object.
 * bucket: name of the bucket holding the object
 * obj: name of the object to set the attr on
 * name: the attr to set
 * bl: the contents of the attr
 * Returns: 0 on success, -ERR# otherwise.
 */
int RGWRados::set_attr(const DoutPrefixProvider *dpp, RGWObjectCtx* octx, RGWBucketInfo& bucket_info, const rgw_obj& obj, const char *name, bufferlist& bl, optional_yield y)
{
  map<string, bufferlist> attrs;
  attrs[name] = bl;
  return set_attrs(dpp, octx, bucket_info, obj, attrs, NULL, y, true);
}

int RGWRados::set_attrs(const DoutPrefixProvider *dpp, RGWObjectCtx* octx, RGWBucketInfo& bucket_info, const rgw_obj& src_obj,
                        map<string, bufferlist>& attrs,
                        map<string, bufferlist>* rmattrs,
                        optional_yield y,
                        bool log_op,
                        ceph::real_time set_mtime)
{
  return set_attrs(dpp, octx, bucket_info, src_obj, attrs, rmattrs, y, log_op, set_mtime, {});
}

int RGWRados::set_attrs(const DoutPrefixProvider *dpp, RGWObjectCtx* octx,
                        RGWBucketInfo& bucket_info, const rgw_obj& src_obj,
                        map<string, bufferlist>& attrs, map<string, bufferlist>* rmattrs,
                        optional_yield y, bool log_op, ceph::real_time set_mtime,
                        const std::string_view write_tag)
{
  return set_attrs(dpp, octx, bucket_info, src_obj, attrs, rmattrs,
                   y, log_op, set_mtime, write_tag, nullptr);
}

int RGWRados::set_attrs(const DoutPrefixProvider *dpp, RGWObjectCtx* octx,
                        RGWBucketInfo& bucket_info, const rgw_obj& src_obj,
                        map<string, bufferlist>& attrs, map<string, bufferlist>* rmattrs,
                        optional_yield y, bool log_op, ceph::real_time set_mtime,
                        const std::string_view write_tag, rgw_rados_ref* const observed_head)
{
  rgw_obj obj = src_obj;
  if (obj.key.instance == "null") {
    obj.key.instance.clear();
  }

  std::optional<rgw_rados_ref> resolved_head;
  auto& ref = observed_head ? *observed_head : resolved_head.emplace();
  auto r = 0;
  if (!observed_head) {
    r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
    if (r < 0) {
      return r;
    }
  }

  ObjectWriteOperation op;
  RGWObjState *state = NULL;
  RGWObjManifest *manifest = nullptr;

  r = append_atomic_test(dpp, octx, bucket_info, obj, op, &state, &manifest, y);
  if (r < 0)
    return r;

  if (!write_tag.empty() && (!state || !state->exists || !state->is_atomic ||
      state->fake_tag || state->obj_tag.length() == 0 || 0 == state->epoch)) {
    return -EINVAL;
  }
  if (!write_tag.empty()) {
    op.assert_version(state->epoch);
  }

  // ensure null version object exist
  if (src_obj.key.instance == "null" && !manifest) {
    return -ENOENT;
  }

  map<string, bufferlist>::iterator iter;
  if (rmattrs) {
    for (iter = rmattrs->begin(); iter != rmattrs->end(); ++iter) {
      const string& name = iter->first;
      if (name.starts_with(rgw::restore::publication_prefix)) {
        if (write_tag.empty()) {
          continue;
        }
        // Only an explicit physical-version-fenced native mutation can retire
        // a proof, and it must compare the exact value it acknowledged.
        op.cmpxattr(name.c_str(), LIBRADOS_CMPXATTR_OP_EQ, iter->second);
      }
      op.rmxattr(name.c_str());
    }
  }

  const rgw_bucket& bucket = obj.bucket;

  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    if (name.starts_with(rgw::restore::publication_prefix)) {
      continue;
    }
    if (!bl.length())
      continue;

    op.setxattr(name.c_str(), bl);

    if (name.compare(RGW_ATTR_DELETE_AT) == 0) {
      real_time ts;
      try {
        decode(ts, bl);

        rgw_obj_index_key obj_key;
        obj.key.get_index_key(&obj_key);

        obj_expirer->hint_add(dpp, ts, bucket.tenant, bucket.name, bucket.bucket_id, obj_key);
      } catch (buffer::error& err) {
	ldpp_dout(dpp, 0) << "ERROR: failed to decode " RGW_ATTR_DELETE_AT << " attr" << dendl;
      }
    }
  }

  if (!op.size())
    return 0;

  // remove replication-trace attr to be able to re-replicate an object when metadata changes
  bufferlist bl;
  const string replication_trace = RGW_ATTR_OBJ_REPLICATION_TRACE;
  bool removed_attr{false};
  r = state->get_attr(replication_trace, bl);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "ERROR: cannot remove attr " << replication_trace.c_str() << dendl;
  } else {
    op.rmxattr(replication_trace.c_str());
    removed_attr = true;
  }

  bl.clear();

  RGWRados::Bucket bop(this, bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, obj, observed_head);

  if (state) {
    string tag {write_tag};
    if (tag.empty()) {
      append_rand_alpha(cct, tag, tag, 32);
    }
    state->write_tag = tag;
    r = index_op.prepare(dpp, CLS_RGW_OP_ADD, &state->write_tag, y);

    if (r < 0)
      return r;

    bl.append(tag.c_str(), tag.size() + 1);
    op.setxattr(RGW_ATTR_ID_TAG,  bl);
  }


  /* As per https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html, 
   * the only way for users to modify object metadata is to make a copy of the object and
   * set the metadata.
   * Hence do not update mtime for any other attr changes */
  real_time mtime = state->mtime;
  if (set_mtime != ceph::real_clock::zero()) {
    mtime = set_mtime;
  }
  if (log_op) {
    // make a tiny adjustment to the existing mtime so that fetch_remote_obj()
    // won't return ERR_NOT_MODIFIED when syncing the modified object
    mtime += ceph::timespan{std::chrono::nanoseconds{1}};
  }
  struct timespec mtime_ts = real_clock::to_timespec(mtime);
  op.mtime2(&mtime_ts);
  auto& ioctx = ref.ioctx;
  version_t epoch = 0;
  r = atomic_test_error(rgw_rados_operate(
    dpp, ioctx, ref.obj.oid, std::move(op), y, 0, nullptr, &epoch));
  if (state) {
    if (r >= 0) {
      auto committed_attrs = state->attrset;

      if (rmattrs) {
        for (const auto& attr : *rmattrs) {
          if (write_tag.empty() && attr.first.starts_with(rgw::restore::publication_prefix)) {
            continue;
          }
          committed_attrs.erase(attr.first);
        }
      }

      for (const auto& [name, value] : attrs) {
        if (name.starts_with(rgw::restore::publication_prefix)) {
          continue;
        }
        if (value.length()) {
          committed_attrs.insert_or_assign(name, value);
        }
      }

      if (removed_attr) {
        committed_attrs.erase(replication_trace);
      }

      committed_attrs.insert_or_assign(RGW_ATTR_ID_TAG, bl);

      ACLOwner owner;

      if (iter = committed_attrs.find(RGW_ATTR_ACL);
          iter != std::end(committed_attrs)) {
        (void) decode_policy(dpp, iter->second, &owner);
      }

      std::string etag;

      if (iter = committed_attrs.find(RGW_ATTR_ETAG);
          iter != std::end(committed_attrs)) {
        etag = rgw_bl_str(iter->second);
      }

      std::string content_type;

      if (iter = committed_attrs.find(RGW_ATTR_CONTENT_TYPE);
          iter != std::end(committed_attrs)) {
        content_type = rgw_bl_str(iter->second);
      }

      string storage_class;

      if (iter = committed_attrs.find(RGW_ATTR_STORAGE_CLASS);
          iter != std::end(committed_attrs)) {
        storage_class = rgw_bl_str(iter->second);
      }

      int64_t poolid = ioctx.get_id();

      /*
       * Retain Object category as CloudTiered while restore is in
       * progress or failed or if its temporarily restored copy.
       * Check new attrs first, fall back to existing attrs for partial updates.
       */
      RGWObjCategory category = RGWObjCategory::Main;
      bufferlist rs_bl, rt_bl;

      if (auto it = committed_attrs.find(RGW_ATTR_RESTORE_STATUS);
          it != std::end(committed_attrs)) {
        rs_bl = it->second;
      }

      if (rs_bl.length()) {
        try {
          using ceph::decode;
          rgw::restore::RGWRestoreStatus st = rgw::restore::RGWRestoreStatus::None;
          auto bl_iter = rs_bl.cbegin();

          decode(st, bl_iter);

          if (st != rgw::restore::RGWRestoreStatus::CloudRestored) {
            category = RGWObjCategory::CloudTiered;
          } else { // check if its temporary copy
            if (auto it = committed_attrs.find(RGW_ATTR_RESTORE_TYPE);
                it != std::end(committed_attrs)) {
              rt_bl = it->second;
            }

            if (rt_bl.length()) {
              rgw::restore::RGWRestoreType rt;

              decode(rt, rt_bl);

              if (rt == rgw::restore::RGWRestoreType::Temporary) {
                category = RGWObjCategory::CloudTiered;
                // temporary restore; set storage-class to cloudtier storage class
                bufferlist sc_bl;

                if (auto it = committed_attrs.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
                    it != std::end(committed_attrs)) {
                  sc_bl = it->second;
                }

                if (sc_bl.length()) {
                  storage_class = rgw_bl_str(sc_bl);
                }
              }
            }
          }
        } catch (buffer::error& err) {
        }
      }

      // extract restore fields for index, with partial-update fallback
      uint8_t idx_restore_status = 0;
      ceph::real_time idx_restore_expiry_date;
      decode_restore_index_fields(committed_attrs, nullptr,
                                  idx_restore_status, idx_restore_expiry_date);

      ldpp_dout(dpp, 20) << "Setting obj category:" << category << ", storage_class:" << storage_class << dendl;
      const RGWRados::Bucket::UpdateIndex::CommittedMetadata committed {
        .attrs = committed_attrs,
        .pool = poolid,
        .epoch = epoch,
        .head_data_bytes = manifest ? manifest->get_head_size() : state->size
      };

      r = index_op.complete(dpp, committed, state->size, state->accounted_size,
                            mtime, etag, content_type, storage_class, owner,
                            category, nullptr, y, nullptr, false, log_op,
                            idx_restore_status, idx_restore_expiry_date);

      if (r >= 0) {
        state->obj_tag.swap(bl);
        state->fake_tag = false;
        state->epoch = epoch;
        state->attrset = std::move(committed_attrs);
        state->mtime = mtime;
      }
    } else {
      int ret = index_op.cancel(dpp, nullptr, y, log_op);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: complete_update_index_cancel() returned ret=" << ret << dendl;
      }
    }
  }
  if (r < 0)
    return r;

  return 0;
} /* RGWRados::set_attrs() */

int RGWRados::get_part_obj_state(const DoutPrefixProvider* dpp, optional_yield y,
				 RGWRados* store, RGWBucketInfo& bucket_info,
				 RGWObjectCtx* rctx, RGWObjManifest* manifest,
				 int part_num, int* parts_count, bool prefetch,
				 RGWObjState** pstate, RGWObjManifest** pmanifest)
{
  if (!manifest) {
    return -ERR_INVALID_PART;
  }
  // navigate to the requested part in the manifest
  RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
  const int last_part_id = end.get_cur_part_id();
  if (last_part_id == 0) { // not multipart
    ldpp_dout(dpp, 20) << "object does not have a multipart manifest" << dendl;
    return -ERR_INVALID_PART;
  }
  if (parts_count) {
    // when a multipart upload only contains a single part, the last part id
    // is off by one. don't let parts_count go to 0
    *parts_count = std::max(1, last_part_id - 1);
  }
  ldpp_dout(dpp, 20) << "seeking to part #" << part_num
      << " in the object manifest" << dendl;
  RGWObjManifest::obj_iterator iter = manifest->obj_find_part(dpp, part_num);
  if (iter == end) { // part number not found
    ldpp_dout(dpp, 20) << "failed to find part #" << part_num
        << " in the object manifest" << dendl;
    return -ERR_INVALID_PART;
  }
  auto head_obj = iter.get_location().get_head_obj();
  if (!head_obj) { // iterator points to a tail object
    ldpp_dout(dpp, 20) << "object manifest for part #" << part_num
        << " points to a tail object" << dendl;
    return -ERR_INVALID_PART;
  }
  const auto part_offset = iter.get_ofs();

  // read the part's head object
  if (prefetch) {
    rctx->set_prefetch_data(*head_obj);
  }
  RGWObjStateManifest* sm = nullptr;
  constexpr bool follow_olh = false; // parts aren't versioned
  // the part head is written with the upload's tail placement
  const rgw_placement_rule& part_placement = manifest->get_tail_placement().placement_rule;
  int r = store->get_obj_state(dpp, rctx, bucket_info, *head_obj,
                               &sm, follow_olh, y, false, &part_placement);
  if (r < 0) {
    return r;
  }

  // for backward compatibility:
  //   parts written before tracker #49128 (v16.2.8) have their head attrs in a zero-size object
  //   in the bucket's default pool, and their data in the tail placement's pool without attrs
  if (part_placement != bucket_info.placement_rule &&
      (!sm->state.exists || !sm->state.attrset.count(RGW_ATTR_ETAG))) {
    rctx->invalidate(*head_obj);
    r = store->get_obj_state(dpp, rctx, bucket_info, *head_obj,
                             &sm, follow_olh, y);
    if (r < 0) {
      return r;
    }
  }

  *pstate = &sm->state;

  // if the part has its own manifest, use it directly
  if (sm->manifest) {
    *pmanifest = &*sm->manifest;
    return 0;
  }

  // create a new manifest for just this part
  sm->manifest.emplace();
  RGWObjManifest& part_manifest = *sm->manifest;
  part_manifest.set_multipart_part_rule(iter.get_stripe_size(), part_num);

  if (auto& prefix = iter.get_cur_override_prefix(); !prefix.empty()) {
    // the part was reuploaded with a different prefix
    part_manifest.set_prefix(prefix);
  } else {
    part_manifest.set_prefix(manifest->get_prefix());
  }

  rgw::object_layout::mutator layout;
  r = layout.start(*store->ctx(), part_manifest,
                   manifest->get_head_placement_rule(),
                   std::cref(manifest->get_tail_placement().placement_rule),
                   head_obj->bucket, *head_obj);
  if (r < 0) {
    return r;
  }

  // copy each of the part's stripes into the new manifest. the final call to
  // advance() uses the starting offset of the next part
  do {
    ++iter;
    r = layout.advance(iter.get_ofs() - part_offset);
    if (r < 0) {
      return r;
    }
  } while (iter != end && iter.get_cur_part_id() == part_num);

  // update the object size
  sm->state.size = part_manifest.get_obj_size();
  if (!sm->state.attrset.count(RGW_ATTR_COMPRESSION)) {
    sm->state.accounted_size = sm->state.size;
  }

  *pmanifest = &part_manifest;
  return 0;
}

int RGWRados::Object::Read::prepare(optional_yield y, const DoutPrefixProvider *dpp)
{
  state.logical_part.reset();
  state.part_data_available = true;
  params.parts_count.reset();
  RGWRados *store = source->get_store();
  CephContext *cct = store->ctx();
  RGWObjectCtx& obj_ctx = source->get_ctx();

  bufferlist etag;

  map<string, bufferlist>::iterator iter;

  bool part_prefetch = false;
  if (params.part_num) {
    // prefetch from the part's head object instead of the multipart head
    auto sm = obj_ctx.get_state(source->get_obj());
    part_prefetch = std::exchange(sm->state.prefetch_data, false);
  }

  RGWObjState *astate;
  RGWObjManifest *manifest = nullptr;
  int r = source->get_state(dpp, &astate, &manifest, true, y);
  if (r < 0)
    return r;

  const auto logical_layout = rgw::multipart::read_layout(astate->attrset);
  if (!logical_layout) {
    return logical_layout.error();
  }
  if (*logical_layout) {
    const auto& layout = **logical_layout;
    params.parts_count = layout.parts.size();
    if (params.part_num) {
      const bool cold = manifest && manifest->is_tier_type_s3() &&
        0 == manifest->get_obj_size();
      const auto size = cold ? std::optional<std::uint64_t>{} : astate->size;
      if (const int ret = rgw::multipart::check_layout(layout, astate->attrset, size); ret < 0) {
        return ret;
      }
      state.logical_part = layout.extent(*params.part_num);
      if (!state.logical_part) {
        return -ERR_INVALID_PART;
      }
      state.part_data_available = !cold;
    }
  }

  if (!*logical_layout && manifest /* params.parts_count */) {
      RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
      auto cur_part_id = end.get_cur_part_id();
      if (cur_part_id != 0 ) {
	/* end.get_cur_part_id() returns 0 for non-multipart manifests */
	params.parts_count = (cur_part_id == 1) ? 1 : cur_part_id - 1;
      }
  }

  if (!astate->exists) {
    return -ENOENT;
  }

  if (params.objv_tracker) {
    *params.objv_tracker = astate->objv_tracker;
  }

  RGWBucketInfo& bucket_info = source->get_bucket_info();

  if (params.part_num && !state.logical_part) {
    map<string, bufferlist> src_attrset;
    for (auto& iter : astate->attrset) {
      if (boost::algorithm::starts_with(iter.first, RGW_ATTR_CRYPT_PREFIX)) {
        ldpp_dout(dpp, 4) << "get src crypt attr: " << iter.first << dendl;
        src_attrset[iter.first] = iter.second;
      } else if (iter.first == RGW_ATTR_ETAG) {
        ldpp_dout(dpp, 4) << "copy src etag attr: " << iter.first << dendl;
        src_attrset[iter.first] = iter.second;
      }
    }
    int parts_count = 0;
    // use the manifest to redirect to the requested part number
    r = get_part_obj_state(dpp, y, store, bucket_info, &source->get_ctx(),
                           manifest, *params.part_num, &parts_count,
                           part_prefetch, &astate, &manifest);
    if (r == -ERR_INVALID_PART && *params.part_num == 1) {
      // for non-multipart uploads, treat requests for the first part as a
      // request for the entire range. this behavior is expected by the java
      // sdk's TransferManager.download()
      ldpp_dout(dpp, 4) << "requested part #" << *params.part_num
          << ": " << cpp_strerror(r) << dendl;
    } else if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to read part #" << *params.part_num
          << ": " << cpp_strerror(r) << dendl;
      return -ERR_INVALID_PART;
    } else if (!astate->exists) {
      ldpp_dout(dpp, 4) << "part #" << *params.part_num
          << " does not exist" << dendl;
      return -ERR_INVALID_PART;
    } else {
      params.parts_count = parts_count;
    }

    for (auto& iter : src_attrset) {
      /*
       * Skip object-level crypt attrs (ORIGINAL_SIZE, PARTS) that describe the
       * whole object and would break a single-part read. PART_NUMS passes
       * through; it carries the per-part (num, salt) needed to derive this
       * part's key.
       */
      if (iter.first == RGW_ATTR_CRYPT_ORIGINAL_SIZE ||
          iter.first == RGW_ATTR_CRYPT_PARTS) {
        ldpp_dout(dpp, 4) << "skip crypt attr for part read: " << iter.first << dendl;
        continue;
      }
      ldpp_dout(dpp, 4) << "copy crypt attr: " << iter.first << dendl;
      if (astate->attrset.find(iter.first) == astate->attrset.end()) {
        astate->attrset[iter.first] = std::move(iter.second);
      }
    }
    auto etag_iter = src_attrset.find(RGW_ATTR_ETAG);
    if (etag_iter != src_attrset.end()) {
      ldpp_dout(dpp, 4) << "overwrite etag to " << etag_iter->second << dendl;
      astate->attrset[RGW_ATTR_ETAG] = etag_iter->second;
    }
  }

  state.obj = astate->obj;
  store->obj_to_raw(bucket_info.placement_rule, state.obj, &state.head_obj);

  state.cur_pool = state.head_obj.pool;
  state.cur_ioctx = &state.io_ctxs[state.cur_pool];

  r = store->get_obj_head_ioctx(dpp, bucket_info, state.obj, state.cur_ioctx);
  if (r < 0) {
    return r;
  }
  if (params.target_obj) {
    *params.target_obj = state.obj;
  }
  if (params.attrs) {
    *params.attrs = astate->attrset;
    if (state.logical_part) {
      params.attrs->erase(RGW_ATTR_CKSUM);
      for (const auto& part : (**logical_layout).parts) {
        if (std::cmp_equal(part.number, *params.part_num) && part.checksum) {
          encode(*part.checksum, (*params.attrs)[RGW_ATTR_CKSUM]);
          break;
        }
      }
    }
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
      for (iter = params.attrs->begin(); iter != params.attrs->end(); ++iter) {
        ldpp_dout(dpp, 20) << "Read xattr rgw_rados: " << iter->first << dendl;
      }
    }
  }

  if (params.lastmod) {
    *params.lastmod = astate->mtime;
  }

  /* Convert all times go GMT to make them compatible */
  if (conds.mod_ptr || conds.unmod_ptr) {
    obj_time_weight src_weight;
    src_weight.init(astate);
    src_weight.high_precision = conds.high_precision_time;

    obj_time_weight dest_weight;
    dest_weight.high_precision = conds.high_precision_time;

    if (conds.mod_ptr && !conds.if_nomatch) {
      dest_weight.init(*conds.mod_ptr, conds.mod_zone_id, conds.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-Modified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      if (!(dest_weight < src_weight)) {
        return -ERR_NOT_MODIFIED;
      }
    }

    if (conds.unmod_ptr && !conds.if_match) {
      dest_weight.init(*conds.unmod_ptr, conds.mod_zone_id, conds.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-UnModified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      if (dest_weight < src_weight) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  if (conds.if_match || conds.if_nomatch) {
    r = get_attr(dpp, RGW_ATTR_ETAG, etag, y);
    if (r < 0)
      return r;

    if (conds.if_match) {
      string if_match_str = rgw_string_unquote(conds.if_match);
      if (if_match_str.compare("*") != 0) {
        ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-Match: " << if_match_str << dendl;
        if (if_match_str.compare(0, std::string::npos, etag.c_str(), etag.length()) != 0) {
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << dendl;
      }
    }

    if (conds.if_nomatch) {
      string if_nomatch_str = rgw_string_unquote(conds.if_nomatch);
      if (if_nomatch_str.compare("*") == 0) {
        ldpp_dout(dpp, 10) << "If-NoMatch: " << if_nomatch_str << dendl;
        return -ERR_NOT_MODIFIED;
      }
      ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-NoMatch: " << if_nomatch_str << dendl;
      if (if_nomatch_str.compare(0, std::string::npos, etag.c_str(), etag.length()) == 0) {
        return -ERR_NOT_MODIFIED;
      }
    }
  }

  if (params.obj_size) {
    *params.obj_size = state.logical_part ? state.logical_part->length : astate->size;
  }
  if (params.epoch) {
    *params.epoch = astate->epoch;
  }

  return 0;
}

int RGWRados::Object::Read::range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end)
{
  return ::rgw::range_to_ofs(obj_size, ofs, end);
}

int RGWRados::Bucket::UpdateIndex::guard_reshard(const DoutPrefixProvider *dpp, const rgw_obj& obj_instance, BucketShard **pbs, std::function<int(BucketShard *)> call, optional_yield y)
{
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;
  int r = 0;

#define NUM_RESHARD_RETRIES 10
  for (int i = 0; i < NUM_RESHARD_RETRIES; ++i) {
    int ret = get_bucket_shard(&bs, dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to get BucketShard object. obj=" << 
        obj_instance.key << ". ret=" << ret << dendl;
      return ret;
    }

    r = call(bs);
    if (r == -ENOENT) {
      ldpp_dout(dpp, 10) << "ENOENT in guard_reshard(), likely bucket resharding, retrying" << dendl;
      invalidate_bs();
      continue;
    }

    if (r != -ERR_BUSY_RESHARDING) {
      break;
    }

    ldpp_dout(dpp, 10) <<
      "NOTICE: resharding operation on bucket index detected, blocking. obj=" << 
      obj_instance.key << dendl;

    r = store->block_while_resharding(bs, obj_instance, target->bucket_info, y, dpp);
    if (r == -ERR_BUSY_RESHARDING) {
      ldpp_dout(dpp, 10) << __func__ <<
	" NOTICE: block_while_resharding() still busy. obj=" <<
        obj_instance.key << dendl;
      continue;
    } else if (r < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: block_while_resharding() failed. obj=" <<
        obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
      return r;
    }

    ldpp_dout(dpp, 20) << "reshard completion identified. obj=" << obj_instance.key << dendl;
    i = 0; /* resharding is finished, make sure we can retry */
    invalidate_bs();
  } // for loop

  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: bucket shard callback failed. obj=" << 
      obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
    return r;
  }

  if (pbs) {
    *pbs = bs;
  }

  if (target->bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord) {
    store->check_reshard_logrecord_status(target->bucket_info, y, dpp);
  }

  return 0;
}

int RGWRados::Bucket::UpdateIndex::bind_salad_catalog(
  const DoutPrefixProvider *dpp,
  const optional_yield y)
{
  auto *store = target->get_store();
  return ensure_salad_catalog_binding(
    dpp, y, *store->get_rados_handle(), *store->svc.zone,
    target->bucket_info, obj, salad_catalog_bound,
    salad_catalog_binding, observed_head);
}

auto RGWRados::Bucket::UpdateIndex::rados_catalog_generation() const noexcept
  -> std::optional<uint64_t>
{
  return rados_generation_of(salad_catalog_binding);
}

int RGWRados::Bucket::UpdateIndex::prepare(const DoutPrefixProvider *dpp, RGWModifyOp op, const string *write_tag,
                                           optional_yield y,
                                           const std::optional<::rgw::multipart::listing_descriptor>& multipart,
                                           const int64_t source_pool, const std::string& source_namespace)
{
  if (blind) {
    return CLS_RGW_OP_OBSERVE == op ? -EOPNOTSUPP : 0;
  }
  RGWRados *store = target->get_store();

  const auto binding = bind_salad_catalog(dpp, y);

  if (binding < 0) {
    return binding;
  }

  if (write_tag && write_tag->length()) {
    optag = string(write_tag->c_str(), write_tag->length());
  } else {
    if (optag.empty()) {
      append_rand_alpha(store->ctx(), optag, optag, 32);
    }
  }

  std::optional<rgw_cls_salad_source_identity> salad_source;
  if (store->salad_metadata_journal_enabled() && obj.key.ns.empty()) {
    const auto kind = CLS_RGW_OP_ADD == op
      ? rgw_cls_salad_source_work_kind::write
      : rgw_cls_salad_source_work_kind::remove;
    const auto result = prepare_salad_metadata(dpp, salad_source, [&] {
      return salad_attachment::metadata_source_identity_for(
        optag, target->bucket_info.bucket, obj.key, kind);
    });
    if (result < 0) {
      return result;
    }
  }

  int r = guard_reshard(dpp, obj, nullptr, [&](BucketShard *bs) -> int {
				   return store->cls_obj_prepare_op(
				     dpp, *bs, op, optag, obj, y,
				     salad_source,
                                     rados_catalog_generation(), multipart, source_pool, source_namespace,
                                     obj.key.ns.empty() &&
                                       foundationdb_catalog_selected(salad_catalog_binding));
				 }, y);
  if (r < 0) {
    return r;
  }

  prepared = true;
  multipart_role = op;
  return 0;
}

auto RGWRados::Bucket::UpdateIndex::complete(
  const DoutPrefixProvider *dpp,
  const ::rgw::multipart::multipart_upload_observation& observation,
  const optional_yield y) -> std::expected<::rgw::multipart::multipart_publication, int>
try
{
  if (blind || !prepared || CLS_RGW_OP_OBSERVE != multipart_role) {
    return std::unexpected {-EINVAL};
  }
  using publication = ::rgw::multipart::multipart_publication;
  if (const auto *absent = std::get_if<
        ::rgw::multipart::multipart_upload_observation::absent>(&observation.source)) {
    ::cls::rgw::multipart_absence_request request;
    obj.key.get_index_key(&request.key);
    request.observer = optag;
    request.pool = absent->pool;
    request.source_namespace = absent->source_namespace;
    ceph::buffer::list output;
    const auto status = guard_reshard(dpp, obj, nullptr, [&](BucketShard *shard) {
      output.clear(); // A reshard retry must decode only its own operation's reply.
      librados::ObjectWriteOperation operation;
      operation.assert_exists();
      cls_rgw_guard_bucket_resharding(operation, -ERR_BUSY_RESHARDING);
      cls_rgw_bucket_salad_catalog_guard(operation, rados_catalog_generation());
      ::cls::append_raw(operation, ::cls::rgw::multipart_absence, request, &output, nullptr);
      return shard->bucket_obj.operate(dpp, std::move(operation), y, librados::OPERATION_RETURNVEC);
    }, y);
    auto reply = ::cls::decode_reply<::cls::rgw::multipart_absence_protocol>(status, output);
    if (!reply) {
      return std::unexpected {reply.error()};
    }
    prepared = false;
    return publication {.outcome = publication::absent {.pending = reply->pending}};
  }
  const auto& present = std::get<
    ::rgw::multipart::multipart_upload_observation::present>(observation.source);
  auto entry = present.index_entry(obj.key);
  if (!entry) {
    return std::unexpected {entry.error()};
  }

  rgw_cls_multipart_complete_ret reply;
  const auto completed = guard_reshard(dpp, obj, nullptr, [&](BucketShard *shard) {
    if (present.version_fenced) {
      return target->get_store()->cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_PUBLISH_FENCED>>(
        dpp, target->bucket_info, *shard, obj, optag,
        entry->ver.pool, entry->ver.epoch, *entry, RGWObjCategory::MultiMeta,
        nullptr, bilog_flags, y, zones_trace, false, nullptr,
        rados_catalog_generation(), true, std::ref(reply));
    }
    return target->get_store()->cls_obj_complete_add(
      dpp, target->bucket_info, *shard, obj, optag,
      entry->ver.pool, entry->ver.epoch, *entry, RGWObjCategory::MultiMeta,
      nullptr, bilog_flags, y, zones_trace, false, nullptr,
      rados_catalog_generation(), true, std::ref(reply));
  }, y);
  if (0 > completed) {
    return std::unexpected {completed};
  }
  prepared = false;
  return publication {.outcome = publication::present {
    .completion = reply, .entry = std::move(*entry)
  }};
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

int RGWRados::Bucket::UpdateIndex::complete(const DoutPrefixProvider *dpp,
                                            const CommittedMetadata& committed,
                                            uint64_t size, uint64_t accounted_size,
                                            const ceph::real_time& ut, const string& etag,
                                            const string& content_type, const string& storage_class,
                                            const ACLOwner& owner,
                                            RGWObjCategory category,
                                            list<rgw_obj_index_key> *remove_objs,
					    optional_yield y,
					    const string *user_data,
                                            bool appendable,
                                            bool log_op,
					    uint8_t restore_status,
					    ceph::real_time restore_expiry_date,
                                            const bool defer_salad_outbox,
                                            Object::MutationState *mutation_state)
{
  if (blind) {
    if (mutation_state) {
      *mutation_state = Object::MutationState::committed;
    }

    return 0;
  }

  if (mutation_state) {
    *mutation_state = Object::MutationState::indeterminate;
  }

  const auto poolid = committed.pool;
  const auto epoch = committed.epoch;
  RGWRados *store = target->get_store();

  int ret = bind_salad_catalog(dpp, y);

  if (ret < 0) {
    return ret;
  }

  const auto catalog_generation = rados_catalog_generation();
  // Multipart metadata is not published until its index completion is acknowledged.
  const bool synchronous = salad_catalog_selected() || RGWObjCategory::MultiMeta == category;

  rgw_bucket_dir_entry ent;
  obj.key.get_index_key(&ent.key);
  ent.meta.category = category;
  ent.meta.size = size;
  ent.meta.accounted_size = accounted_size;
  ent.meta.mtime = ut;
  ent.meta.etag = etag;
  ent.meta.storage_class = storage_class;
  if (user_data)
    ent.meta.user_data = *user_data;

  ent.meta.owner = to_string(owner.id);
  ent.meta.owner_display_name = owner.display_name;
  ent.meta.content_type = content_type;
  ent.meta.appendable = appendable;
  ent.meta.restore_status = restore_status;
  ent.meta.restore_expiry_date = restore_expiry_date;

  const bool add_log = log_op && store->svc.zone->need_to_log_data();
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;

  if (store->salad_metadata_journal_enabled() && !optag.empty() &&
      obj.key.ns.empty()) {
    const auto visible_category = RGWObjCategory::Main == category ||
      RGWObjCategory::CloudTiered == category;
    if (!visible_category) {
      ret = prepare_salad_metadata(dpp, salad_outbox, [&] {
        return salad_attachment::metadata_no_op_outbox_for(
          optag, target->bucket_info.bucket, obj.key,
          rgw_cls_salad_source_work_kind::write);
      });
      if (ret < 0) {
        return ret;
      }
    }

    if (visible_category) {
      if (0 == epoch) {
        return -EIO;
      }

      const auto versioned = target->bucket_info.versioned() ||
        0 != (bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP);
      ret = prepare_salad_metadata(dpp, salad_outbox, [&] {
        return salad_attachment::metadata_upsert_outbox_for(
          optag, target->bucket_info.bucket, obj.key, ent.meta,
          committed.attrs, poolid, epoch, committed.head_data_bytes,
          versioned && !defer_salad_outbox, defer_salad_outbox);
      });
      if (ret < 0) {
        return ret;
      }
    }
  }

  if (foundationdb_catalog_selected(salad_catalog_binding) &&
      std::empty(obj.key.ns) && !salad_outbox) {
    return -EIO;
  }

  ceph::buffer::list completion;
  auto *reply = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
    ? &completion : nullptr;

  auto complete = [&](BucketShard *shard) {
    if (CLS_RGW_OP_INITIALIZE == multipart_role) {
      return store->cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_INITIALIZE>>(
        dpp, target->bucket_info, *shard, obj, optag, poolid, epoch, ent,
        category, remove_objs, bilog_flags, y, zones_trace, log_op,
        salad_outbox ? &*salad_outbox : nullptr, catalog_generation, true);
    }
    if (CLS_RGW_OP_CREATE == multipart_role) {
      return store->cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CREATE>>(
        dpp, target->bucket_info, *shard, obj, optag, poolid, epoch, ent,
        category, remove_objs, bilog_flags, y, zones_trace, log_op,
        salad_outbox ? &*salad_outbox : nullptr, catalog_generation, true);
    }
    return store->cls_obj_complete_add(
      dpp, target->bucket_info, *shard, obj, optag, poolid, epoch, ent,
      category, remove_objs, bilog_flags, y, zones_trace, log_op,
      salad_outbox ? &*salad_outbox : nullptr, catalog_generation,
      synchronous, std::nullopt, reply);
  };

  BucketShard *bs = nullptr;
  ret = run_completion(dpp, synchronous, bs, complete, y);
  if (ret < 0) {
    return ret;
  }

  if (mutation_state) {
    *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
      ? Object::MutationState::publication_pending : Object::MutationState::committed;
  }

  const auto datalog_result = add_log
    ? add_datalog_entry(
        dpp, store->svc.datalog_rados, target->bucket_info,
        obj.get_hash_object(), bs->shard_id, y)
    : 0;

  if (salad_catalog_binding && salad_outbox) {
    ret = salad_attachment::apply_catalog_mutation({
      .dpp = *dpp,
      .y = y,
      .cluster = *store->get_rados_handle(),
      .zone = *store->svc.zone,
      .bucket = target->bucket_info.bucket,
      .source = bs->bucket_obj.ioctx,
      .source_object = bs->bucket_obj.obj.oid,
      .source_partition = bs->shard_id,
      .binding = *salad_catalog_binding,
      .token = optag,
      .completion = reply,
      .allow_awaiting_join = defer_salad_outbox,
      .defer_source_cleanup = store->salad_metadata_projection_running.load(std::memory_order_relaxed)
    });

    if (ret < 0) {
      return ret;
    }
  }

  if (mutation_state) {
    *mutation_state = Object::MutationState::committed;
  }

  return datalog_result;
}

int RGWRados::Bucket::UpdateIndex::complete_del(const DoutPrefixProvider *dpp,
                                                int64_t poolid, uint64_t epoch,
                                                real_time& removed_mtime,
                                                list<rgw_obj_index_key> *remove_objs,
                                                optional_yield y,
                                                bool log_op,
                                                std::optional<uint64_t>
                                                  catalog_generation,
                                                Object::MutationState
                                                  *mutation_state)
{
  if (blind) {
    if (mutation_state) {
      *mutation_state = Object::Delete::MutationState::committed;
    }

    return 0;
  }
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;

  if (!catalog_generation) {
    const auto binding = bind_salad_catalog(dpp, y);

    if (binding < 0) {
      return binding;
    }

    catalog_generation = rados_catalog_generation();
  }

  // Retire multipart metadata only after its index removal is acknowledged.
  const bool synchronous = salad_catalog_selected() || catalog_generation.has_value() ||
    (RGW_OBJ_NS_MULTIPART == obj.key.ns &&
     obj.key.name.ends_with(::rgw::multipart::metadata_suffix));

  int ret;
  const bool add_log = log_op && store->svc.zone->need_to_log_data();
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;

  if (store->salad_metadata_journal_enabled() &&
      !optag.empty() && obj.key.ns.empty()) {
    ret = prepare_salad_metadata(dpp, salad_outbox, [&] {
      if (!target->bucket_info.versioned() &&
          0 == (bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP)) {
        return salad_attachment::metadata_remove_outbox_for(
          optag, target->bucket_info.bucket, obj.key, true);
      }

      return salad_attachment::metadata_no_op_outbox_for(
        optag, target->bucket_info.bucket, obj.key,
        rgw_cls_salad_source_work_kind::remove);
    });
    if (ret < 0) {
      return ret;
    }
  }

  if (foundationdb_catalog_selected(salad_catalog_binding) &&
      std::empty(obj.key.ns) && !salad_outbox) {
    return -EIO;
  }

  ceph::buffer::list completion;
  auto *reply = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
    ? &completion : nullptr;

  auto complete = [&](BucketShard *shard) {
    if (CLS_RGW_OP_RETIRE == multipart_role) {
      rgw_bucket_dir_entry entry;
      obj.key.get_index_key(&entry.key);
      entry.meta.mtime = removed_mtime;
      return store->cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_RETIRE>>(
        dpp, target->bucket_info, *shard, obj, optag, poolid, epoch, entry,
        RGWObjCategory::None, remove_objs, bilog_flags, y, zones_trace, log_op,
        salad_outbox ? &*salad_outbox : nullptr, catalog_generation, true);
    }
    return store->cls_obj_complete_del(
      dpp, target->bucket_info, *shard, optag, poolid, epoch, obj,
      removed_mtime, remove_objs, bilog_flags, y, zones_trace, log_op,
      salad_outbox ? &*salad_outbox : nullptr, catalog_generation,
      synchronous, reply);
  };

  ret = run_completion(dpp, synchronous, bs, complete, y);
  if (ret < 0) {
    if (-ETIMEDOUT == ret && mutation_state) {
      *mutation_state = Object::Delete::MutationState::indeterminate;
    }

    return ret;
  }

  if (mutation_state) {
    *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
      ? Object::Delete::MutationState::publication_pending
      : Object::Delete::MutationState::committed;
  }

  const auto datalog_result = add_log
    ? add_datalog_entry(
        dpp, store->svc.datalog_rados, target->bucket_info,
        obj.get_hash_object(), bs->shard_id, y)
    : 0;

  if (salad_catalog_binding && salad_outbox) {
    ret = salad_attachment::apply_catalog_mutation({
      .dpp = *dpp,
      .y = y,
      .cluster = *store->get_rados_handle(),
      .zone = *store->svc.zone,
      .bucket = target->bucket_info.bucket,
      .source = bs->bucket_obj.ioctx,
      .source_object = bs->bucket_obj.obj.oid,
      .source_partition = bs->shard_id,
      .binding = *salad_catalog_binding,
      .token = optag,
      .completion = reply,
      .defer_source_cleanup = store->salad_metadata_projection_running.load(std::memory_order_relaxed)
    });

    if (ret < 0) {
      return ret;
    }
  }

  if (mutation_state) {
    *mutation_state = Object::Delete::MutationState::committed;
  }

  return datalog_result;
}


int RGWRados::Bucket::UpdateIndex::cancel(const DoutPrefixProvider *dpp,
                                          list<rgw_obj_index_key> *remove_objs,
                                          optional_yield y,
                                          bool log_op)
{
  if (blind) {
    return 0;
  }
  if (CLS_RGW_OP_OBSERVE == multipart_role) {
    if (remove_objs && !remove_objs->empty()) {
      return -EINVAL;
    }
    return cancel_observation(dpp, optag, y);
  }
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;

  int ret = bind_salad_catalog(dpp, y);

  if (ret < 0) {
    return ret;
  }

  const bool add_log = log_op && store->svc.zone->need_to_log_data();

  auto cancel = [&](BucketShard *shard) {
    if (is_multipart_creation(multipart_role) || CLS_RGW_OP_RETIRE == multipart_role) {
      if (is_multipart_creation(multipart_role) && remove_objs && !remove_objs->empty()) {
        return -EINVAL;
      }
      rgw_bucket_dir_entry entry;
      obj.key.get_index_key(&entry.key);
      const auto cancel_source = [&]<RGWModifyOp role>() {
        return store->cls_obj_complete_op<CLSRGWCompleteModifyOp<role>>(
          dpp, target->bucket_info, *shard, obj, optag, -1, 0, entry,
          RGWObjCategory::None, remove_objs, 0, y, nullptr, false,
          nullptr, rados_catalog_generation(), true);
      };
      if (CLS_RGW_OP_INITIALIZE == multipart_role) {
        return cancel_source.template operator()<CLS_RGW_OP_CANCEL_INITIALIZE>();
      }
      if (CLS_RGW_OP_CREATE == multipart_role) {
        return cancel_source.template operator()<CLS_RGW_OP_CANCEL_CREATE>();
      }
      return cancel_source.template operator()<CLS_RGW_OP_CANCEL_RETIRE>();
    }
    return store->cls_obj_complete_cancel(
      dpp, target->bucket_info, *shard, optag, obj, remove_objs,
      bilog_flags, y, zones_trace, log_op, rados_catalog_generation(),
      salad_catalog_selected());
  };

  ret = guard_reshard(dpp, obj, &bs, cancel, y);

  if (add_log && bs) {
    /*
     * need to update data log anyhow, so that whoever follows needs to update its internal markers
     * for following the specific bucket shard log. Otherwise they end up staying behind, and users
     * have no way to tell that they're all caught up
     */
    const auto log_result = add_datalog_entry(
      dpp, store->svc.datalog_rados,
      target->bucket_info, obj.get_hash_object(), bs->shard_id, y);
    if (0 <= ret) {
      ret = log_result;
    }
  }

  return ret;
}

int RGWRados::Bucket::UpdateIndex::cancel_observation(
  const DoutPrefixProvider *dpp, const std::string& tag, const optional_yield y)
{
  if (blind) {
    return -EOPNOTSUPP;
  }
  if (tag.empty()) {
    return -EINVAL;
  }
  if (const auto bound = bind_salad_catalog(dpp, y); 0 > bound) {
    return bound;
  }
  return guard_reshard(dpp, obj, nullptr, [&](BucketShard *shard) {
    return target->get_store()->cls_obj_cancel_multipart_observer(
      dpp, target->bucket_info, *shard, tag, obj, y, rados_catalog_generation());
  }, y);
}

/*
 * Read up through index `end` inclusive. Number of bytes read is up
 * to `end - ofs + 1`.
 */
int RGWRados::Object::Read::read(int64_t ofs, int64_t end,
				 bufferlist& bl, optional_yield y,
				 const DoutPrefixProvider *dpp)
{
  if (state.logical_part) {
    if (!state.part_data_available) {
      return -ERR_INVALID_OBJECT_STATE;
    }
    if (0 == state.logical_part->length) {
      return 0;
    }
    if (const int ret = rgw::multipart::map_part_range(*state.logical_part, ofs, end); ret < 0) {
      return ret;
    }
  }
  RGWRados *store = source->get_store();

  rgw_raw_obj read_obj;
  uint64_t read_ofs = ofs;
  uint64_t len, read_len;
  bool reading_from_head = true;
  ObjectReadOperation op;

  bool merge_bl = false;
  bufferlist *pbl = &bl;
  bufferlist read_bl;
  uint64_t max_chunk_size;

  RGWObjState *astate;
  RGWObjManifest *manifest = nullptr;
  int r = source->get_state(dpp, &astate, &manifest, true, y);
  if (r < 0)
    return r;

  if (astate->size == 0) {
    end = 0;
  } else if (end >= (int64_t)astate->size) {
    end = astate->size - 1;
  }

  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;

  if (manifest && manifest->has_tail()) {
    /* now get the relevant object part */
    RGWObjManifest::obj_iterator iter = manifest->obj_find(dpp, ofs);

    uint64_t stripe_ofs = iter.get_stripe_ofs();
    read_obj = iter.get_location().get_raw_obj(store);
    len = std::min(len, iter.get_stripe_size() - (ofs - stripe_ofs));
    read_ofs = iter.location_ofs() + (ofs - stripe_ofs);
    reading_from_head = (read_obj == state.head_obj);
  } else {
    read_obj = state.head_obj;
  }

  r = store->get_max_chunk_size(read_obj.pool, &max_chunk_size, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get max_chunk_size() for pool " << read_obj.pool << dendl;
    return r;
  }

  if (len > max_chunk_size)
    len = max_chunk_size;


  read_len = len;

  if (reading_from_head) {
    /* only when reading from the head object do we need to do the atomic test */
    r = store->append_atomic_test(dpp, &source->get_ctx(), source->get_bucket_info(), state.obj, op, &astate, &manifest, y);
    if (r < 0)
      return r;

    // astate can be modified by append_atomic_test
    // coverity[check_after_deref:SUPPRESS]
    if (astate && astate->prefetch_data) {
      if (!ofs && astate->data.length() >= len) {
        bl = astate->data;
        return bl.length();
      }

      if (ofs < astate->data.length()) {
        unsigned copy_len = std::min((uint64_t)astate->data.length() - ofs, len);
        astate->data.begin(ofs).copy(copy_len, bl);
        read_len -= copy_len;
        read_ofs += copy_len;
        if (!read_len)
	  return bl.length();

        merge_bl = true;
        pbl = &read_bl;
      }
    }
  }

  ldpp_dout(dpp, 20) << "rados->read obj-ofs=" << ofs << " read_ofs=" << read_ofs << " read_len=" << read_len << dendl;
  op.read(read_ofs, read_len, pbl, NULL);

  if (state.cur_pool != read_obj.pool) {
    auto iter = state.io_ctxs.find(read_obj.pool);
    if (iter == state.io_ctxs.end()) {
      state.cur_ioctx = &state.io_ctxs[read_obj.pool];
      r = store->open_pool_ctx(dpp, read_obj.pool, *state.cur_ioctx, false, true);
      if (r < 0) {
        ldpp_dout(dpp, 20) << "ERROR: failed to open pool context for pool=" << read_obj.pool << " r=" << r << dendl;
        return r;
      }
    } else {
      state.cur_ioctx = &iter->second;
    }
    state.cur_pool = read_obj.pool;
  }

  state.cur_ioctx->locator_set_key(read_obj.loc);

  r = atomic_test_error(rgw_rados_operate(
    dpp, *state.cur_ioctx, read_obj.oid, std::move(op), nullptr, y));
  ldpp_dout(dpp, 20) << "rados->read r=" << r << " bl.length=" << bl.length() << dendl;

  if (r < 0) {
    return r;
  }

  if (merge_bl) {
    bl.append(read_bl);
  }

  return bl.length();
}

int get_obj_data::flush(rgw::AioResultList&& results) {
  int r = atomic_test_error(rgw::check_for_errors(results));
  if (r < 0) {
    return r;
  }
  std::list<bufferlist> bl_list;

  auto cmp = [](const auto& lhs, const auto& rhs) { return lhs.id < rhs.id; };
  results.sort(cmp); // merge() requires results to be sorted first
  completed.merge(results, cmp); // merge results in sorted order

  while (!completed.empty() && completed.front().id == offset) {
    auto bl = std::move(completed.front().data);

    bl_list.push_back(bl);
    offset += bl.length();
    int r = client_cb->handle_data(bl, 0, bl.length());
    if (r < 0) {
      return r;
    }

    if (rgwrados->get_use_datacache()) {
      const std::lock_guard l(d3n_get_data.d3n_lock);
      auto oid = completed.front().obj.oid;
      if (bl.length() <= g_conf()->rgw_get_obj_max_req_size && !d3n_bypass_cache_write) {
        lsubdout(g_ceph_context, rgw_datacache, 10) << "D3nDataCache: " << __func__ << "(): bl.length <= rgw_get_obj_max_req_size (default 4MB) - write to datacache, bl.length=" << bl.length() << dendl;
        rgwrados->d3n_data_cache->put(bl, bl.length(), oid);
      } else {
        lsubdout(g_ceph_context, rgw_datacache, 10) << "D3nDataCache: " << __func__ << "(): not writing to datacache - bl.length > rgw_get_obj_max_req_size (default 4MB), bl.length=" << bl.length() << " or d3n_bypass_cache_write=" << d3n_bypass_cache_write << dendl;
      }
    }
    completed.pop_front_and_dispose(std::default_delete<rgw::AioResultEntry>{});
  }
  return 0;
}

static int _get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                               const rgw_raw_obj& read_obj, off_t obj_ofs,
                               off_t read_ofs, off_t len, bool is_head_obj,
                               RGWObjState *astate, void *arg)
{
  struct get_obj_data* d = static_cast<struct get_obj_data*>(arg);
  return d->rgwrados->get_obj_iterate_cb(dpp, read_obj, obj_ofs, read_ofs, len,
                                      is_head_obj, astate, arg);
}

int RGWRados::get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                                 const rgw_raw_obj& read_obj, off_t obj_ofs,
                                 off_t read_ofs, off_t len, bool is_head_obj,
                                 RGWObjState *astate, void *arg)
{
  return RGWRados::get_obj_iterate_cb(
    dpp, read_obj, obj_ofs, read_ofs, len, is_head_obj, astate, arg, nullptr);
}

int RGWRados::get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                                 const rgw_raw_obj& read_obj, off_t obj_ofs,
                                 off_t read_ofs, off_t len, bool is_head_obj,
                                 RGWObjState *astate, void *arg,
                                 rgw_rados_ref *const observed_head)
{
  ObjectReadOperation op;
  struct get_obj_data* d = static_cast<struct get_obj_data*>(arg);

  if (is_head_obj) {
    /* only when reading from the head object do we need to do the atomic test */
    int r = append_atomic_test(dpp, astate, op);
    if (r < 0)
      return r;

    // astate can be modified by append_atomic_test
    // coverity[check_after_deref:SUPPRESS]
    if (astate &&
        obj_ofs < astate->data.length()) {
      unsigned chunk_len = std::min((uint64_t)astate->data.length() - obj_ofs, (uint64_t)len);

      r = d->client_cb->handle_data(astate->data, obj_ofs, chunk_len);
      if (r < 0)
        return r;

      len -= chunk_len;
      d->offset += chunk_len;
      read_ofs += chunk_len;
      obj_ofs += chunk_len;
      if (!len)
	  return 0;
    }
  }

  std::optional<rgw_rados_ref> resolved;
  auto& obj = observed_head ? *observed_head : resolved.emplace();
  if (!observed_head) {
    const int r = rgw_get_rados_ref(dpp, d->rgwrados->get_rados_handle(), read_obj, &obj);
    if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to open rados context for " << read_obj << dendl;
      return r;
    }
  }

  ldpp_dout(dpp, 20) << "rados->get_obj_iterate_cb oid=" << read_obj.oid << " obj-ofs=" << obj_ofs << " read_ofs=" << read_ofs << " len=" << len << dendl;
  op.read(read_ofs, len, nullptr, nullptr);

  const uint64_t cost = len;
  const uint64_t id = obj_ofs; // use logical object offset for sorting replies

  auto completed = d->aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), d->yield), cost, id);

  return d->flush(std::move(completed));
}

int RGWRados::Object::Read::iterate(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, RGWGetDataCB *cb,
                                    optional_yield y)
{
  if (state.logical_part) {
    if (!state.part_data_available) {
      return -ERR_INVALID_OBJECT_STATE;
    }
    if (0 == state.logical_part->length) {
      return 0;
    }
    if (const int ret = rgw::multipart::map_part_range(*state.logical_part, ofs, end); ret < 0) {
      return ret;
    }
  }
  RGWRados *store = source->get_store();
  CephContext *cct = store->ctx();
  const uint64_t chunk_size = cct->_conf->rgw_get_obj_max_req_size;
  const uint64_t window_size = cct->_conf->rgw_get_obj_window_size;

  auto aio = rgw::make_throttle(window_size, y);
  get_obj_data data(store, cb, &*aio, ofs, y);

  if (state.obj.empty()) {
    state.obj = source->get_obj();
  }

  int r = store->iterate_obj(dpp, source->get_ctx(), source->get_bucket_info(), state.obj,
                             ofs, end, chunk_size, _get_obj_iterate_cb, &data, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "iterate_obj() failed with " << r << dendl;
    data.cancel(); // drain completions without writing back to client
    return r;
  }

  return data.drain();
}

int RGWRados::iterate_obj(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx,
                          RGWBucketInfo& bucket_info, const rgw_obj& obj,
                          off_t ofs, off_t end, uint64_t max_chunk_size,
                          iterate_obj_cb cb, void *arg, optional_yield y)
{
  rgw_raw_obj head_obj;
  rgw_raw_obj read_obj;
  uint64_t read_ofs = ofs;
  uint64_t len;
  bool reading_from_head = true;
  RGWObjState *astate = NULL;
  RGWObjManifest *manifest = nullptr;

  obj_to_raw(bucket_info.placement_rule, obj, &head_obj);

  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;

  if (manifest) {
    /* now get the relevant object stripe */
    RGWObjManifest::obj_iterator iter = manifest->obj_find(dpp, ofs);

    RGWObjManifest::obj_iterator obj_end = manifest->obj_end(dpp);

    for (; iter != obj_end && ofs <= end; ++iter) {
      off_t stripe_ofs = iter.get_stripe_ofs();
      off_t next_stripe_ofs = stripe_ofs + iter.get_stripe_size();

      while (ofs < next_stripe_ofs && ofs <= end) {
        read_obj = iter.get_location().get_raw_obj(this);
        uint64_t read_len = std::min(len, iter.get_stripe_size() - (ofs - stripe_ofs));
        read_ofs = iter.location_ofs() + (ofs - stripe_ofs);

        if (read_len > max_chunk_size) {
          read_len = max_chunk_size;
        }

        reading_from_head = (read_obj == head_obj);
        r = cb(dpp, read_obj, ofs, read_ofs, read_len, reading_from_head, astate, arg);
	if (r < 0) {
	  return r;
        }

	len -= read_len;
        ofs += read_len;
      }
    }
  } else {
    while (ofs <= end) {
      read_obj = head_obj;
      uint64_t read_len = std::min(len, max_chunk_size);

      r = cb(dpp, read_obj, ofs, ofs, read_len, reading_from_head, astate, arg);
      if (r < 0) {
	return r;
      }

      len -= read_len;
      ofs += read_len;
    }
  }

  return 0;
}

int RGWRados::obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, ObjectWriteOperation&& op, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
}

int RGWRados::obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, ObjectReadOperation&& op, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  bufferlist outbl;

  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), &outbl, y);
}

void RGWRados::olh_cancel_modification(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                       RGWObjState& state, const rgw_obj& olh_obj,
                                       const std::string& op_tag, optional_yield y)
{
  if (cct->_conf->rgw_debug_inject_olh_cancel_modification_err) {
    // simulate the scenario where we fail to remove the pending xattr
    return;
  }

  // for testing: hold the rollback, to reproduce a race with a concurrent
  // overwrite of the head
  if (cct->_conf->rgw_inject_delay_sec > 0 &&
      std::string_view(cct->_conf->rgw_inject_delay_pattern) == "delay_olh_cancel_modification") {
    ldpp_dout(dpp, 0) << __func__ << ": injecting delay of " << cct->_conf->rgw_inject_delay_sec
                      << "s for " << olh_obj << dendl;
    const auto delay = ceph::make_timespan(cct->_conf->rgw_inject_delay_sec);
    if (y) {
      auto yield = y.get_yield_context();
      boost::asio::steady_timer timer{yield.get_executor(), delay};
      boost::system::error_code ec;
      timer.async_wait(yield[ec]);
    } else {
      std::this_thread::sleep_for(delay);
    }
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, olh_obj, &ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " get_obj_head_ref() returned " << r << dendl;
    return;
  }
  string attr_name = RGW_ATTR_OLH_PENDING_PREFIX;
  attr_name.append(op_tag);

  // first remove the relevant pending prefix
  auto remove_pending = [&] (const real_time& mtime, const bufferlist& obj_tag) {
    ObjectWriteOperation op;
    bucket_index_guard_olh_op(dpp, state, op);
    // pin mtime only if the head object wasn't overwritten (RGW_ATTR_ID_TAG unchanged)
    op.cmpxattr(RGW_ATTR_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, obj_tag);
    struct timespec mtime_ts = real_clock::to_timespec(mtime);
    op.mtime2(&mtime_ts);
    op.rmxattr(attr_name.c_str());
    return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  };

  // try to preserve the head object's original mtime
  r = remove_pending(state.mtime, state.obj_tag);
  // if received -ECANCELED, the head may have been overwritten
  // then try to preserve its current mtime instead
  constexpr int max_retries = 3;
  for (int i = 0; r == -ECANCELED && i < max_retries; i++) {
    real_time mtime;
    map<string, bufferlist> attrs;
    r = raw_obj_stat(dpp, ref.obj, nullptr, &mtime, nullptr, &attrs, nullptr, nullptr, y);
    if (r < 0) {
      break;
    }
    if (!attrs[RGW_ATTR_OLH_ID_TAG].contents_equal(state.olh_tag)) {
      // olh itself removed/re-created, no need to retry anymore
      r = -ECANCELED;
      break;
    }
    r = remove_pending(mtime, attrs[RGW_ATTR_ID_TAG]);
  }

  if (r < 0) {
    if (r != -ENOENT && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " removing olh pending xattr returned " << r << dendl;
    }
    return;
  }
    
  if (auto iter = state.attrset.find(RGW_ATTR_OLH_INFO); iter == state.attrset.end()) {
    // attempt to remove the OLH object if there are no pending ops,
    // its olh info attr is empty, and its tag hasn't changed
    ObjectWriteOperation rm_op;
    bucket_index_guard_olh_op(dpp, state, rm_op);
    rm_op.cmpxattr(RGW_ATTR_OLH_INFO, CEPH_OSD_CMPXATTR_OP_EQ, bufferlist());
    cls_obj_check_prefix_exist(rm_op, RGW_ATTR_OLH_PENDING_PREFIX, true);
    list<string> retained {rgw::restore::publication_prefix};
    cls_rgw_remove_obj(rm_op, retained);
    r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(rm_op), y);
  }
  if (r < 0 && (r != -ENOENT && r != -ECANCELED)) {
    ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " olh rm rgw_rados_operate() returned " << r << dendl;
  }
}

void RGWRados::generate_olh_modification(OLHModification& modification) const
{
  if (modification.intent) {
    modification.tag = std::move(modification.intent->outbox.source.token);
    modification.intent.reset();
  }
  modification.pending.time = real_clock::now();
  const utime_t started {modification.pending.time};
  modification.tag.resize(OLHModification::tag_size + 1);
  // The fixed-width timestamp sorts pending attributes by operation start time:
  fmt::format_to(modification.tag.data(), "{:016x}", static_cast<uint64_t>(started.sec()));
  gen_rand_alphanumeric_lower(
    cct, modification.tag.data() + 16, modification.tag.size() - 16);
  modification.tag.pop_back();
}

int RGWRados::prepare_olh_modification(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& target,
  OLHModification& modification, const RGWModifyOp operation,
  const rgw_bucket_dir_entry_meta *meta, optional_yield y)
{
  if (!foundationdb_catalog_selected(modification.binding) || !target.key.ns.empty()) {
    return 0;
  }
  generate_olh_modification(modification);

  std::optional<rgw_cls_salad_outbox_entry> outbox;
  auto result = prepare_salad_metadata(dpp, outbox, [&] {
    if (CLS_RGW_OP_UNLINK_INSTANCE == operation) {
      return salad_attachment::metadata_remove_outbox_for(
        std::move(modification.tag), bucket_info.bucket, target.key, false);
    }
    return salad_attachment::metadata_link_outbox_for(
      std::move(modification.tag), bucket_info.bucket, target.key,
      meta ? std::optional {std::cref(*meta)} : std::nullopt,
      CLS_RGW_OP_LINK_OLH_DM == operation);
  });
  if (result < 0) {
    return result;
  }

  auto& intent = modification.intent.emplace(*this, std::move(*outbox));
  result = intent.shard.init(dpp, bucket_info, target, y);
  if (result < 0) {
    return result;
  }

  librados::ObjectWriteOperation request;
  request.assert_exists();
  cls_rgw_guard_bucket_resharding(request, -ERR_BUSY_RESHARDING);
  cls_rgw_bucket_salad_catalog_guard(request, rados_generation_of(modification.binding));
  cls_rgw_bucket_prepare_op(
    request, operation, modification.operation_tag(),
    cls_rgw_obj_key {target.key.get_index_key_name(), target.key.instance},
    target.key.get_loc(), intent.outbox.source, true);
  return intent.shard.bucket_obj.operate(dpp, std::move(request), y);
}

int RGWRados::cancel_olh_intent(
  const DoutPrefixProvider *dpp, const rgw_obj& target,
  OLHModification& modification, optional_yield y)
{
  if (!modification.intent) {
    return 0;
  }

  auto& shard = modification.intent->shard;
  librados::ObjectWriteOperation request;
  request.assert_exists();
  cls_rgw_guard_bucket_resharding(request, -ERR_BUSY_RESHARDING);
  cls_rgw_bucket_salad_catalog_guard(request, rados_generation_of(modification.binding));
  cls_rgw_bucket_complete_op(
    request, CLS_RGW_OP_CANCEL, modification.operation_tag(), {},
    cls_rgw_obj_key {target.key.get_index_key_name(), target.key.instance}, {}, nullptr,
    false, 0, nullptr, target.key.get_loc());
  return rgw_rados_operate(dpp, shard.bucket_obj.ioctx, shard.bucket_obj.obj.oid,
                           std::move(request), y);
}

int RGWRados::olh_init_modification_impl(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state,
  const rgw_obj& olh_obj, std::string *op_tag, optional_yield y)
{
  OLHModification modification {.tag = std::move(*op_tag), .pending = {}};
  generate_olh_modification(modification);
  const auto result = olh_init_modification_impl(
    dpp, bucket_info, state, olh_obj, modification, y);
  *op_tag = std::move(modification.tag);
  return result;
}

int RGWRados::olh_init_modification_impl(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state,
  const rgw_obj& olh_obj, const OLHModification& modification, optional_yield y)
{
  constexpr auto tag_size = OLHModification::tag_size;
  ObjectWriteOperation op;

  ceph_assert(olh_obj.key.instance.empty());

  bool has_tag = (state.exists && has_olh_tag(state.attrset));

  if (!state.exists) {
    if (rgw::restore::publication_tombstone(state.size, state.attrset)) {
      op.assert_version(state.epoch);
      op.create(false);
    }
    if (!rgw::restore::publication_tombstone(state.size, state.attrset)) {
      op.create(true);
    }
  } else {
    op.assert_exists();
    struct timespec mtime_ts = real_clock::to_timespec(state.mtime);
    op.mtime2(&mtime_ts);
  }

  /*
   * 3 possible cases: olh object doesn't exist, it exists as an olh, it exists as a regular object.
   * If it exists as a regular object we'll need to transform it into an olh. We'll do it in two
   * steps, first change its tag and set the olh pending attrs. Once write is done we'll need to
   * truncate it, remove extra attrs, and send it to the garbage collection. The bucket index olh
   * log will reflect that.
   *
   * Need to generate separate olh and obj tags, as olh can be colocated with object data. obj_tag
   * is used for object data instance, olh_tag for olh instance.
   */
  if (has_tag) {
    /* guard against racing writes */
    bucket_index_guard_olh_op(dpp, state, op);
  } else if (state.exists) {
    // This is the case where a null versioned object already exists for this key
    // but it hasn't been initialized as an OLH object yet. We immediately add
    // the RGW_ATTR_OLH_INFO attr so that the OLH points back to itself and
    // therefore effectively makes this an unobservable modification.
    op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, bufferlist());
    RGWOLHInfo info;
    info.target = olh_obj;
    info.removed = false;
    bufferlist bl;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }

  if (!has_tag) {
    /* obj tag */
    std::array<char, tag_size + 1> random_tag;
    gen_rand_alphanumeric_lower(cct, random_tag.data(), random_tag.size());

    bufferlist bl;
    bl.append(random_tag.data(), tag_size);
    op.setxattr(RGW_ATTR_ID_TAG, bl);

    state.attrset[RGW_ATTR_ID_TAG] = bl;
    state.obj_tag = bl;

    /* olh tag */
    gen_rand_alphanumeric_lower(cct, random_tag.data(), random_tag.size());

    bufferlist olh_bl;
    olh_bl.append(random_tag.data(), tag_size);
    op.setxattr(RGW_ATTR_OLH_ID_TAG, olh_bl);

    state.attrset[RGW_ATTR_OLH_ID_TAG] = olh_bl;
    state.olh_tag = olh_bl;
    state.is_olh = true;

    bufferlist verbl;
    op.setxattr(RGW_ATTR_OLH_VER, verbl);
  }

  bufferlist bl;
  encode(modification.pending, bl);
  auto attr_name = fmt::format("{}{}", RGW_ATTR_OLH_PENDING_PREFIX, modification.operation_tag());

  ldpp_dout(dpp, 20) << __func__ << " adding olh pending attr: " << attr_name << dendl;
  op.setxattr(attr_name.c_str(), bl);

  int ret = obj_operate(dpp, bucket_info, olh_obj, std::move(op), y);
  if (ret < 0) {
    return ret;
  }

  state.exists = true;
  state.attrset[attr_name] = bl;

  return 0;
}

int RGWRados::olh_init_modification(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state,
  const rgw_obj& obj, std::string *op_tag, optional_yield y)
{
  OLHModification modification {.tag = std::move(*op_tag), .pending = {}};
  generate_olh_modification(modification);
  const auto result = olh_init_modification(dpp, bucket_info, state, obj, modification, y);
  *op_tag = std::move(modification.tag);
  return result;
}

int RGWRados::olh_init_modification(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state,
  const rgw_obj& obj, const OLHModification& modification, optional_yield y)
{
  const auto result = olh_init_modification_impl(
    dpp, bucket_info, state, obj, modification, y);
  return -EEXIST == result ? -ECANCELED : atomic_test_error(result);
}

int RGWRados::guard_reshard(const DoutPrefixProvider *dpp,
                            BucketShard *bs,
			    const rgw_obj& obj_instance,
			    RGWBucketInfo& bucket_info,
			    std::function<int(BucketShard *)> call, optional_yield y)
{
  rgw_obj obj;
  const rgw_obj *pobj = &obj_instance;
  int r = 0;

  for (int i = 0; i < NUM_RESHARD_RETRIES; ++i) {
    r = bs->init(pobj->bucket, *pobj, nullptr /* no RGWBucketInfo */, dpp, y);
    if (r < 0) {
      ldpp_dout(dpp, 5) << "bs.init() returned ret=" << r << dendl;
      return r;
    }

    r = call(bs);
    if (r == -ENOENT) {
      ldpp_dout(dpp, 10) << "ENOENT in guard_reshard(), likely bucket resharding, retrying" << dendl;
      continue;
    }
    if (r != -ERR_BUSY_RESHARDING) {
      break;
    }

    ldpp_dout(dpp, 10) <<
      "NOTICE: resharding operation on bucket index detected, blocking. obj=" <<
      obj_instance.key << dendl;

    r = block_while_resharding(bs, obj_instance, bucket_info, y, dpp);
    if (r == -ERR_BUSY_RESHARDING) {
      ldpp_dout(dpp, 10) << __func__ <<
	" NOTICE: block_while_resharding() still busy. obj=" <<
        obj_instance.key << dendl;
      continue;
    } else if (r < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: block_while_resharding() failed. obj=" <<
        obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
      return r;
    }

    ldpp_dout(dpp, 20) << "reshard completion identified" << dendl;
    i = 0; /* resharding is finished, make sure we can retry */
  } // for loop

  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: bucket shard callback failed. obj=" << 
      obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
    return r;
  }

  if (bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord) {
    check_reshard_logrecord_status(bucket_info, y, dpp);
  }

  return 0;
}

int RGWRados::check_reshard_logrecord_status(RGWBucketInfo& bucket_info, optional_yield y,
                                             const DoutPrefixProvider *dpp)
{
  real_time now = real_clock::now();
  double r = rand() / (double)RAND_MAX;
  double reshard_progress_judge_interval = cct->_conf.get_val<uint64_t>("rgw_reshard_progress_judge_interval");
  // avoid getting reshard_lock simultaneously by mass differrent operation
  reshard_progress_judge_interval +=
    reshard_progress_judge_interval * cct->_conf.get_val<double>("rgw_reshard_progress_judge_ratio") * r;
  if (now - bucket_info.layout.judge_reshard_lock_time >= make_timespan(reshard_progress_judge_interval)) {

    map<string, bufferlist> bucket_attrs;
    int ret = get_bucket_info(&svc, bucket_info.bucket.tenant, bucket_info.bucket.name,
                              bucket_info, nullptr, y, dpp, ctl.bucket, &bucket_attrs);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
        " ERROR: failed to refresh bucket info : " << cpp_strerror(-ret) << dendl;
      return ret;
    }
    if (bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord &&
        now - bucket_info.layout.judge_reshard_lock_time >= make_timespan(reshard_progress_judge_interval))
      return recover_reshard_logrecord(bucket_info, bucket_attrs, y, dpp);
  }
  return 0;
}

int RGWRados::recover_reshard_logrecord(RGWBucketInfo& bucket_info,
                                            map<string, bufferlist>& bucket_attrs,
                                            optional_yield y,
                                            const DoutPrefixProvider *dpp)
{
  RGWBucketReshardLock reshard_lock(this->driver, bucket_info, true);
  int ret = reshard_lock.lock(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ <<
      " INFO: failed to take reshard lock for bucket " <<
      bucket_info.bucket.bucket_id << "; expected if resharding underway" << dendl;
    // update the judge time
    bucket_info.layout.judge_reshard_lock_time = real_clock::now();
    ret = put_bucket_instance_info(bucket_info, false, real_time(), &bucket_attrs, dpp, y, ctl.bucket);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "RGWReshard::" << __func__ <<
        " ERROR: error putting bucket instance info: " << cpp_strerror(-ret) << dendl;
    }
  } else {
    ldpp_dout(dpp,20) << __func__ << ": reshard lock success, " <<
      "that means the reshard has failed for bucekt " << bucket_info.bucket.bucket_id << dendl;
    // clear the RESHARD_IN_PROGRESS status after reshard failed, set bucket instance status
    // to CLS_RGW_RESHARD_NONE, also clear the reshard log entries
    ret = RGWBucketReshard::clear_resharding(this->driver, bucket_info, bucket_attrs, dpp, y);
    reshard_lock.unlock();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
        " ERROR: failed to clear resharding flags for bucket " <<
        bucket_info.bucket.bucket_id << dendl;
    } else {
      ldpp_dout(dpp, 5) << __func__ <<
        " INFO: apparently successfully cleared resharding flags for "
        "bucket " << bucket_info.bucket.bucket_id << dendl;
    } // if clear resharding succeeded
  } // if taking of lock succeeded
  return 0;
}

static int get_reshard_status(const DoutPrefixProvider* dpp, optional_yield y,
                              librados::IoCtx& ioctx, const std::string& oid,
                              cls_rgw_bucket_instance_entry& entry)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  cls_rgw_get_bucket_resharding(op, bl);

  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }
  try {
    cls_rgw_get_bucket_resharding_decode(bl, entry);
    return 0;
  } catch (const buffer::error&) {
    return -EIO;
  }
}

int RGWRados::block_while_resharding(RGWRados::BucketShard *bs,
                                     const rgw_obj& obj_instance,
                                     RGWBucketInfo& bucket_info,
                                     optional_yield y,
                                     const DoutPrefixProvider *dpp)
{
  int ret = 0;
  cls_rgw_bucket_instance_entry entry;

  // gets loaded by fetch_new_bucket_info; can be used by
  // clear_resharding
  std::map<std::string, bufferlist> bucket_attrs;

  // since we want to run this recovery code from two distinct places,
  // let's just put it in a lambda so we can easily re-use; if the
  // lambda successfully fetches a new bucket id, it sets
  // new_bucket_id and returns 0, otherwise it returns a negative
  // error code
  auto fetch_new_bucket_info =
    [this, bs, &obj_instance, &bucket_info, &bucket_attrs, &y, dpp](const std::string& log_tag) -> int {
    int ret = get_bucket_info(&svc, bs->bucket.tenant, bs->bucket.name,
			      bucket_info, nullptr, y, dpp, ctl.bucket, &bucket_attrs);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to refresh bucket info after reshard at " <<
	log_tag << ": " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    ret = bs->init(dpp, bucket_info, obj_instance, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to refresh bucket shard generation after reshard at " <<
	log_tag << ": " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    const auto gen = bucket_info.layout.logs.empty() ? -1 : bucket_info.layout.logs.back().gen;
    ldpp_dout(dpp, 20) << __func__ <<
      " INFO: refreshed bucket info after reshard at " <<
      log_tag << ". new shard_id=" << bs->shard_id << ". gen=" << gen << dendl;

    return 0;
  }; // lambda fetch_new_bucket_info

  constexpr int num_retries = 10;
  for (int i = 1; i <= num_retries; i++) { // nb: 1-based for loop
    auto& ref = bs->bucket_obj;
    ret = get_reshard_status(dpp, y, ref.ioctx, ref.obj.oid, entry);
    if (ret == -ENOENT) {
      ret = fetch_new_bucket_info("get_bucket_resharding_failed");
      if (ret < 0) {
	ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " failed to refresh bucket info after reshard when get bucket "
	  "resharding failed, error: " << cpp_strerror(-ret) << dendl;
	return ret;
      }
    } else if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to get bucket resharding : " << cpp_strerror(-ret) <<
	dendl;
      return ret;
    }

    if (!entry.resharding()) {
      ret = fetch_new_bucket_info("get_bucket_resharding_succeeded");
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
          " failed to refresh bucket info after reshard when get bucket "
          "resharding succeeded, error: " << cpp_strerror(-ret) << dendl;
      }
      return ret;
    }

    ldpp_dout(dpp, 20) << __func__ << " NOTICE: reshard still in progress; " <<
      (i < num_retries ? "retrying" : "too many retries") << dendl;

    if (i == num_retries) {
      break;
    }

    // If bucket is erroneously marked as resharding (e.g., crash or
    // other error) then fix it. If we can take the bucket reshard
    // lock then it means no other resharding should be taking place,
    // and we're free to clear the flags.
    {
      // since we expect to do this rarely, we'll do our work in a
      // block and erase our work after each try

      RGWObjectCtx obj_ctx(this->driver);
      const rgw_bucket& b = bs->bucket;
      std::string bucket_id = b.get_key();
      RGWBucketReshardLock reshard_lock(this->driver, bucket_info, true);
      ret = reshard_lock.lock(dpp);
      if (ret == -ENOENT) {
	continue;
      } else if (ret < 0) {
	ldpp_dout(dpp, 20) << __func__ <<
	  " ERROR: failed to take reshard lock for bucket " <<
	  bucket_id << "; expected if resharding underway" << dendl;

        // the reshard may have finished, so refresh bucket_obj to avoid
        // acquiring reshard lock conflicts
        ret = fetch_new_bucket_info("trying_to_refresh_bucket_info");
        if (ret < 0) {
          ldpp_dout(dpp, 0) << __func__ <<
            " ERROR: failed to refresh bucket_obj for bucket " <<
            bs->bucket.name << dendl;
          return ret;
        }
      } else {
	ldpp_dout(dpp, 10) << __func__ <<
	  " INFO: was able to take reshard lock for bucket " <<
	  bucket_id << dendl;
        // the reshard may have finished, so call clear_resharding()
        // with its current bucket info; ALSO this will load
        // bucket_attrs for call to clear_resharding below
        ret = fetch_new_bucket_info("trying_to_clear_resharding");
        if (ret < 0) {
	  reshard_lock.unlock();
	  ldpp_dout(dpp, 0) << __func__ <<
	    " ERROR: failed to update bucket info before clear resharding for bucket " <<
	    bucket_id << dendl;
          continue; // try again
        }

	ret = RGWBucketReshard::clear_resharding(this->driver, bucket_info, bucket_attrs, dpp, y);
	reshard_lock.unlock();
	if (ret == -ENOENT) {
	  ldpp_dout(dpp, 5) << __func__ <<
	    " INFO: no need to reset reshard flags; old shards apparently"
	    " removed after successful resharding of bucket " <<
	    bucket_id << dendl;
	  continue; // immediately test again
	} else if (ret < 0) {
	  ldpp_dout(dpp, 0) << __func__ <<
	    " ERROR: failed to clear resharding flags for bucket " <<
	    bucket_id << ", " << cpp_strerror(-ret) << dendl;
	  // wait and then test again
	} else {
	  ldpp_dout(dpp, 5) << __func__ <<
	    " INFO: apparently successfully cleared resharding flags for "
	    "bucket " << bucket_id << dendl;
	  continue; // if we apparently succeed immediately test again
	} // if clear resharding succeeded
      } // if taking of lock succeeded
    } // block to encapsulate recovery from incomplete reshard

    ret = reshard_wait->wait(dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: bucket is still resharding, please retry" << dendl;
      return ret;
    }
  } // for loop

  ldpp_dout(dpp, 0) << __func__ <<
    " ERROR: bucket is still resharding, please retry" << dendl;
  return -ERR_BUSY_RESHARDING;
}

int RGWRados::bucket_index_link_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info,
                                    RGWObjState& olh_state, const rgw_obj& obj_instance,
                                    bool delete_marker, const string& op_tag,
                                    struct rgw_bucket_dir_entry_meta *meta,
                                    uint64_t olh_epoch,
                                    real_time unmod_since, bool high_precision_time,
                                    optional_yield y,
                                    rgw_zone_set *_zones_trace,
                                    bool log_data_change,
                                    Object::Delete::MutationState
                                      *mutation_state)
{
  OLHModification modification;
  const auto admission = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, obj_instance,
    modification.binding, nullptr);
  if (admission < 0) {
    return admission;
  }

  return bucket_index_link_olh(
    modification, dpp, bucket_info, olh_state, obj_instance, delete_marker, op_tag, meta,
    olh_epoch, unmod_since, high_precision_time, y, _zones_trace, log_data_change,
    mutation_state);
}

int RGWRados::bucket_index_link_olh(
  OLHModification& modification,
  const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, RGWObjState& olh_state,
  const rgw_obj& obj_instance, bool delete_marker, const std::string& op_tag,
  rgw_bucket_dir_entry_meta *meta, uint64_t olh_epoch, ceph::real_time unmod_since,
  bool high_precision_time, optional_yield y, rgw_zone_set *_zones_trace,
  bool log_data_change, Object::Delete::MutationState *mutation_state)
{
  const auto& salad_catalog_binding = modification.binding;
  const auto salad_catalog_generation = rados_generation_of(salad_catalog_binding);

  int r = 0;
  // Direct index callers retain pool creation; owned head attempts already opened it:
  if (modification.operation_tag().empty()) {
    rgw_rados_ref ref;
    r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
    if (r < 0) {
      return r;
    }
  }

  rgw_zone_set zones_trace;
  if (log_data_change && svc.zone->need_to_log_data()) {
    if (_zones_trace) {
      zones_trace = *_zones_trace;
    }
    zones_trace.insert(svc.zone->get_zone().id, bucket_info.bucket.get_key());
  }

  BucketShard native_shard(this);
  auto& bs = modification.intent ? modification.intent->shard : native_shard;
  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(),
                      obj_instance.key.instance);

  std::optional<rgw_cls_salad_outbox_entry> native_outbox;
  const auto *salad_outbox = modification.intent ? &modification.intent->outbox : nullptr;
  if (!salad_outbox && salad_metadata_journal_enabled() && !op_tag.empty() &&
      obj_instance.key.ns.empty()) {
    r = prepare_salad_metadata(dpp, native_outbox, [&] {
      return salad_attachment::metadata_link_outbox_for(
        op_tag, bucket_info.bucket, obj_instance.key,
        meta ? std::optional {std::cref(*meta)} : std::nullopt,
        delete_marker);
    });
    if (r < 0) {
      return r;
    }
    salad_outbox = &*native_outbox;
  }

  if (foundationdb_catalog_selected(salad_catalog_binding) &&
      std::empty(obj_instance.key.ns) && !salad_outbox) {
    return -EIO;
  }

  buffer::list epoch_out_bl;
  unsigned completion_prefix_bytes = 0;

  auto do_op = [&](auto& op_issuer, auto& bilog) -> int {
    // issue the cls op first. only push to the FIFO on success so that a
    // crash between the cls op and the FIFO push leaves the secondary behind
    // rather than ahead with a diverged OLH pointer
    //
    // CLS returns the epoch it committed in the output bufferlist. use that
    // to record the same epoch in the FIFO bilog entry
    auto submit = [&](BucketShard *shard) -> int {
      auto& ref = shard->bucket_obj;
      librados::ObjectWriteOperation op;
      op.assert_exists();
      cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
      cls_rgw_bucket_salad_catalog_guard(op, salad_catalog_generation);
      epoch_out_bl.clear();
      op_issuer.link_olh(op, olh_state.olh_tag, delete_marker, meta, olh_epoch,
                         unmod_since, high_precision_time, &epoch_out_bl,
                         salad_outbox, modification.intent.has_value());
      if (mutation_state) {
        *mutation_state = Object::Delete::MutationState::indeterminate;
      }
      const auto result = rgw_rados_operate(
        dpp, ref.ioctx, ref.obj.oid, std::move(op), y, librados::OPERATION_RETURNVEC);
      if (result < 0 && -ETIMEDOUT != result && mutation_state) {
        *mutation_state = Object::Delete::MutationState::not_committed;
      }
      return result;
    };
    const auto ret = modification.intent ? submit(&bs)
      : guard_reshard(dpp, &bs, obj_instance, bucket_info, submit, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "link_olh() returned r=" << ret << dendl;
      return ret;
    }

    if (mutation_state) {
      *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
        ? Object::Delete::MutationState::publication_pending
        : Object::Delete::MutationState::committed;
    }

    std::optional<uint64_t> committed_epoch {olh_epoch};
    try {
      auto cursor = epoch_out_bl.cbegin();
      if (modification.intent) {
        decode(committed_epoch, cursor);
        completion_prefix_bytes = epoch_out_bl.length() - cursor.get_remaining();
      }
      if (!modification.intent) {
        decode(*committed_epoch, cursor);
      }
    } catch (const ceph::buffer::error&) {
      if (modification.intent) {
        return -EIO;
      }
      ldpp_dout(dpp, 0) << "WARNING: failed to decode committed epoch from link_olh" << dendl;
    }
    if (committed_epoch && 0 == *committed_epoch) {
      return 0;
    }
    if constexpr (!std::is_same_v<std::remove_cvref_t<decltype(bilog)>, BILogNopHandler>) {
      if (!committed_epoch) {
        return -EIO;
      }
      bilog.add_maybe_flush(*committed_epoch, key, op_tag, delete_marker,
                            meta ? meta->mtime : ceph::real_clock::now(), zones_trace);
      const auto result = bilog.flush(y);
      if (result < 0) {
        return result;
      }
    }
    return 0;
  };

  if (delete_marker) {
    r = with_bilog<CLSRGWLinkOLH<true>>(dpp, do_op, bucket_info,
                                        log_data_change,
                                        key, op_tag, &zones_trace,
                                        static_cast<uint16_t>(RGW_BILOG_FLAG_VERSIONED_OP));
  } else {
    r = with_bilog<CLSRGWLinkOLH<false>>(dpp, do_op, bucket_info,
                                         log_data_change,
                                         key, op_tag, &zones_trace,
                                         static_cast<uint16_t>(RGW_BILOG_FLAG_VERSIONED_OP));
  }
  if (r < 0) {
    return r;
  }

  if (mutation_state) {
    *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
      ? Object::Delete::MutationState::publication_pending
      : Object::Delete::MutationState::committed;
  }

  const auto datalog_result = log_data_change
    ? add_datalog_entry(
        dpp, svc.datalog_rados, bucket_info,
        obj_instance.get_hash_object(), bs.shard_id, y)
    : 0;

  if (salad_catalog_binding && salad_outbox) {
    r = salad_attachment::apply_catalog_mutation({
      .dpp = *dpp,
      .y = y,
      .cluster = *get_rados_handle(),
      .zone = *svc.zone,
      .bucket = bucket_info.bucket,
      .source = bs.bucket_obj.ioctx,
      .source_object = bs.bucket_obj.obj.oid,
      .source_partition = bs.shard_id,
      .binding = *salad_catalog_binding,
      .token = op_tag,
      .completion = modification.intent ? &epoch_out_bl : nullptr,
      .completion_prefix_bytes = completion_prefix_bytes,
      .defer_source_cleanup = salad_metadata_projection_running.load(std::memory_order_relaxed)
    });

    if (r < 0) {
      return r;
    }
  }

  if (mutation_state) {
    *mutation_state = Object::Delete::MutationState::committed;
  }

  return datalog_result;
}

int RGWRados::bucket_index_refresh_instance(const DoutPrefixProvider *dpp,
                                            RGWBucketInfo& bucket_info,
                                            const rgw_obj& obj_instance,
                                            optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);

  return guard_reshard(dpp, &bs, obj_instance, bucket_info,
                       [&](BucketShard *bs) -> int {
                         cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), obj_instance.key.instance);
                         auto& ref = bs->bucket_obj;
                         librados::ObjectWriteOperation op;
                         op.assert_exists(); // bucket index shard must exist
                         cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
                         cls_rgw_bucket_refresh_instance(op, key);
                         return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
                       }, y);
}

void RGWRados::bucket_index_guard_olh_op(const DoutPrefixProvider *dpp, RGWObjState& olh_state, ObjectOperation& op)
{
  ldpp_dout(dpp, 20) << __func__ << "(): olh_state.olh_tag=" << string(olh_state.olh_tag.c_str(), olh_state.olh_tag.length()) << dendl;
  op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, olh_state.olh_tag);
}

int RGWRados::bucket_index_unlink_instance(const DoutPrefixProvider *dpp,
                                           RGWBucketInfo& bucket_info,
                                           const rgw_obj& obj_instance,
                                           const string& op_tag, const string& olh_tag,
                                           uint64_t olh_epoch, optional_yield y,
                                           uint16_t bilog_flags,
                                           rgw_zone_set *_zones_trace,
                                           bool log_op,
                                           Object::Delete::MutationState
                                             *mutation_state)
{
  OLHModification modification;
  const auto admission = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, obj_instance,
    modification.binding, nullptr);
  if (admission < 0) {
    return admission;
  }

  return bucket_index_unlink_instance(
    modification, dpp, bucket_info, obj_instance, op_tag, olh_tag, olh_epoch, y,
    bilog_flags, _zones_trace, log_op, mutation_state);
}

int RGWRados::bucket_index_unlink_instance(
  OLHModification& modification,
  const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw_obj& obj_instance,
  const std::string& op_tag, const std::string& olh_tag, uint64_t olh_epoch,
  optional_yield y, uint16_t bilog_flags, rgw_zone_set *_zones_trace, bool log_op,
  Object::Delete::MutationState *mutation_state)
{
  const auto& salad_catalog_binding = modification.binding;
  const auto salad_catalog_generation = rados_generation_of(salad_catalog_binding);

  int r = 0;
  // Direct index callers retain pool creation; owned head attempts already opened it:
  if (modification.operation_tag().empty()) {
    rgw_rados_ref ref;
    r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
    if (r < 0) {
      return r;
    }
  }

  rgw_zone_set zones_trace;
  if (log_op && svc.zone->need_to_log_data()) {
    if (_zones_trace) {
      zones_trace = *_zones_trace;
    }
    zones_trace.insert(svc.zone->get_zone().id, bucket_info.bucket.get_key());
  }

  BucketShard native_shard(this);
  auto& bs = modification.intent ? modification.intent->shard : native_shard;

  std::optional<rgw_cls_salad_outbox_entry> native_outbox;
  const auto *salad_outbox = modification.intent ? &modification.intent->outbox : nullptr;
  if (!salad_outbox && salad_metadata_journal_enabled() && !op_tag.empty() &&
      obj_instance.key.ns.empty()) {
    r = prepare_salad_metadata(dpp, native_outbox, [&] {
      return salad_attachment::metadata_remove_outbox_for(
        op_tag, bucket_info.bucket, obj_instance.key, false);
    });
    if (r < 0) {
      return r;
    }
    salad_outbox = &*native_outbox;
  }

  if (foundationdb_catalog_selected(salad_catalog_binding) &&
      std::empty(obj_instance.key.ns) && !salad_outbox) {
    return -EIO;
  }

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(),
                        obj_instance.key.instance);
  buffer::list epoch_out_bl;
  unsigned completion_prefix_bytes = 0;
  r = with_bilog<CLSRGWUnlinkInstance>(dpp,
      [&](auto& op_issuer, auto& bilog) -> int {
        // cls op first, FIFO push on success only (same as
        // bucket_index_link_olh to avoid secondary OLH pointer divergence).
        auto submit = [&](BucketShard *shard) -> int {
          auto& ref = shard->bucket_obj;
          librados::ObjectWriteOperation op;
          op.assert_exists();
          cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
          cls_rgw_bucket_salad_catalog_guard(op, salad_catalog_generation);
          epoch_out_bl.clear();
          op_issuer.unlink_instance(op, olh_tag, olh_epoch, &epoch_out_bl,
                                    salad_outbox, modification.intent.has_value());
          if (mutation_state) {
            *mutation_state = Object::Delete::MutationState::indeterminate;
          }
          const auto result = rgw_rados_operate(
            dpp, ref.ioctx, ref.obj.oid, std::move(op), y, librados::OPERATION_RETURNVEC);
          if (result < 0 && -ETIMEDOUT != result && mutation_state) {
            *mutation_state = Object::Delete::MutationState::not_committed;
          }
          return result;
        };
        const auto ret = modification.intent ? submit(&bs)
          : guard_reshard(dpp, &bs, obj_instance, bucket_info, submit, y);
        if (ret < 0) {
          ldpp_dout(dpp, 20) << "unlink_instance() returned r=" << ret << dendl;
          return ret;
        }

        if (mutation_state) {
          *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
            ? Object::Delete::MutationState::publication_pending
            : Object::Delete::MutationState::committed;
        }

        std::optional<uint64_t> committed_epoch {olh_epoch};
        try {
          auto cursor = epoch_out_bl.cbegin();
          if (modification.intent) {
            decode(committed_epoch, cursor);
            completion_prefix_bytes = epoch_out_bl.length() - cursor.get_remaining();
          }
          if (!modification.intent) {
            decode(*committed_epoch, cursor);
          }
        } catch (const ceph::buffer::error&) {
          if (modification.intent) {
            return -EIO;
          }
          ldpp_dout(dpp, 0) << "WARNING: failed to decode committed epoch from unlink_instance"
                            << dendl;
        }
        if (committed_epoch && 0 == *committed_epoch) {
          return 0;
        }
        if constexpr (!std::is_same_v<std::remove_cvref_t<decltype(bilog)>, BILogNopHandler>) {
          if (!committed_epoch) {
            return -EIO;
          }
          bilog.add_maybe_flush(*committed_epoch, ceph::real_clock::now(), op_issuer);
          const auto result = bilog.flush(y);
          if (result < 0) {
            return result;
          }
        }
        return 0;
      },
      bucket_info,
      log_op,
      key, op_tag, &zones_trace, bilog_flags);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "rgw_rados_operate() after unlink_instance() returned r=" << r << dendl;
    return r;
  }

  if (mutation_state) {
    *mutation_state = foundationdb_catalog_selected(salad_catalog_binding) && salad_outbox
      ? Object::Delete::MutationState::publication_pending
      : Object::Delete::MutationState::committed;
  }

  if (salad_catalog_binding && salad_outbox) {
    r = salad_attachment::apply_catalog_mutation({
      .dpp = *dpp,
      .y = y,
      .cluster = *get_rados_handle(),
      .zone = *svc.zone,
      .bucket = bucket_info.bucket,
      .source = bs.bucket_obj.ioctx,
      .source_object = bs.bucket_obj.obj.oid,
      .source_partition = bs.shard_id,
      .binding = *salad_catalog_binding,
      .token = op_tag,
      .completion = modification.intent ? &epoch_out_bl : nullptr,
      .completion_prefix_bytes = completion_prefix_bytes,
      .defer_source_cleanup = salad_metadata_projection_running.load(std::memory_order_relaxed)
    });

    if (r < 0) {
      return r;
    }
  }

  if (mutation_state) {
    *mutation_state = Object::Delete::MutationState::committed;
  }

  return 0;
} // bucket_index_unlink_instance

int RGWRados::bucket_index_read_olh_log(const DoutPrefixProvider *dpp,
                                        RGWBucketInfo& bucket_info, RGWObjState& state,
                                        const rgw_obj& obj_instance, uint64_t ver_marker,
                                        std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> > *log,
                                        bool *is_truncated, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);
  int ret =
    bs.init(obj_instance.bucket, obj_instance, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  auto& shard_ref = bs.bucket_obj;
  ObjectReadOperation op;

  rgw_cls_read_olh_log_ret log_ret;
  int op_ret = 0;
  cls_rgw_get_olh_log(op, key, ver_marker, olh_tag, log_ret, op_ret);
  bufferlist outbl;
  r =  rgw_rados_operate(dpp, shard_ref.ioctx, shard_ref.obj.oid, std::move(op), &outbl, y);
  if (r < 0) {
    return r;
  }
  if (op_ret < 0) {
    ldpp_dout(dpp, 20) << "cls_rgw_get_olh_log() returned op_ret=" << op_ret << dendl;
    return op_ret;
  }

  *log = std::move(log_ret.log);
  *is_truncated = log_ret.is_truncated;

  return 0;
}

// a multisite sync bug resulted in the OLH head attributes being overwritten by
// the attributes from another zone, causing link_olh() to fail endlessly due to
// olh_tag mismatch. this attempts to detect this case and reconstruct the OLH
// attributes from the bucket index. see http://tracker.ceph.com/issues/37792
int RGWRados::repair_olh(const DoutPrefixProvider *dpp, RGWObjState* state, const RGWBucketInfo& bucket_info,
                         const rgw_obj& obj, optional_yield y)
{
  // fetch the current olh entry from the bucket index
  rgw_bucket_olh_entry olh;
  int r = bi_get_olh(dpp, bucket_info, obj, &olh, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "repair_olh failed to read olh entry for " << obj << dendl;
    return r;
  }
  if (olh.tag == rgw_bl_str(state->olh_tag)) { // mismatch already resolved?
    return 0;
  }

  ldpp_dout(dpp, 4) << "repair_olh setting olh_tag=" << olh.tag
      << " key=" << olh.key << " delete_marker=" << olh.delete_marker << dendl;

  // rewrite OLH_ID_TAG and OLH_INFO from current olh
  ObjectWriteOperation op;
  // assert this is the same olh tag we think we're fixing
  bucket_index_guard_olh_op(dpp, *state, op);
  // preserve existing mtime
  struct timespec mtime_ts = ceph::real_clock::to_timespec(state->mtime);
  op.mtime2(&mtime_ts);
  {
    bufferlist bl;
    bl.append(olh.tag.c_str(), olh.tag.size());
    op.setxattr(RGW_ATTR_OLH_ID_TAG, bl);
  }
  {
    RGWOLHInfo info;
    info.target = rgw_obj(bucket_info.bucket, olh.key);
    info.removed = olh.delete_marker;
    bufferlist bl;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }
  rgw_rados_ref ref;
  r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "repair_olh failed to write olh attributes with "
        << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
} // RGWRados::repair_olh

int RGWRados::bucket_index_trim_olh_log(const DoutPrefixProvider *dpp,
                                        RGWBucketInfo& bucket_info,
                                        RGWObjState& state,
                                        const rgw_obj& obj_instance, uint64_t ver, optional_yield y)
{
  std::optional<std::uint64_t> salad_catalog_generation;
  std::optional<salad_op::catalog_operation_binding>
    salad_catalog_binding;
  const auto generation_result = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, obj_instance,
    salad_catalog_binding, nullptr);

  if (generation_result < 0) {
    return generation_result;
  }

  salad_catalog_generation = rados_generation_of(salad_catalog_binding);

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);
  int ret =
    bs.init(obj_instance.bucket, obj_instance, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
		      [&](BucketShard *pbs) -> int {
			ObjectWriteOperation op;
			op.assert_exists(); // bucket index shard must exist
			cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
                        cls_rgw_bucket_salad_catalog_guard(
                          op, salad_catalog_generation);
			cls_rgw_trim_olh_log(op, key, ver, olh_tag);
                        return pbs->bucket_obj.operate(dpp, std::move(op), y);
                      }, y);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "cls_rgw_trim_olh_log() returned r=" << ret << dendl;
    return ret;
  }

  return 0;
}

int RGWRados::bucket_index_clear_olh(const DoutPrefixProvider *dpp,
                                     RGWBucketInfo& bucket_info,
                                     const std::string& olh_tag,
                                     const rgw_obj& obj_instance, optional_yield y)
{
  std::optional<std::uint64_t> salad_catalog_generation;
  std::optional<salad_op::catalog_operation_binding>
    salad_catalog_binding;
  const auto generation_result = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, obj_instance,
    salad_catalog_binding, nullptr);

  if (generation_result < 0) {
    return generation_result;
  }

  salad_catalog_generation = rados_generation_of(salad_catalog_binding);

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  int ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
			  [&](BucketShard *pbs) -> int {
			    ObjectWriteOperation op;
			    op.assert_exists(); // bucket index shard must exist
			    auto& ref = bs.bucket_obj;
			    cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
                            cls_rgw_bucket_salad_catalog_guard(
                              op, salad_catalog_generation);
			    cls_rgw_clear_olh(op, key, olh_tag);
                            return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
                          }, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "rgw_rados_operate() after cls_rgw_clear_olh() returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

static int decode_olh_info(const DoutPrefixProvider *dpp, CephContext* cct, const bufferlist& bl, RGWOLHInfo *olh)
{
  try {
    auto biter = bl.cbegin();
    decode(*olh, biter);
    return 0;
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode olh info" << dendl;
    return -EIO;
  }
}

int RGWRados::apply_olh_log(const DoutPrefixProvider *dpp,
			    RGWObjectCtx& obj_ctx,
			    RGWObjState& state,
			    RGWBucketInfo& bucket_info,
			    const rgw_obj& obj,
			    bufferlist& olh_tag,
			    std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> >& log,
			    uint64_t *plast_ver,
			    optional_yield y,
			    bool null_verid,
			    rgw_zone_set* zones_trace,
			    bool log_op,
			    const bool force)
{
  if (log.empty()) {
    return 0;
  }

  librados::ObjectWriteOperation op;

  uint64_t last_ver = log.rbegin()->first;
  *plast_ver = last_ver;

  map<uint64_t, vector<rgw_bucket_olh_log_entry> >::iterator iter = log.begin();

  op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, olh_tag);
  op.cmpxattr(RGW_ATTR_OLH_VER, CEPH_OSD_CMPXATTR_OP_GTE, last_ver);

  bufferlist ver_bl;
  string last_ver_s = to_string(last_ver);
  ver_bl.append(last_ver_s.c_str(), last_ver_s.size());
  op.setxattr(RGW_ATTR_OLH_VER, ver_bl);

  struct timespec mtime_ts = real_clock::to_timespec(state.mtime);
  op.mtime2(&mtime_ts);

  bool need_to_link = false;
  uint64_t link_epoch = 0;
  cls_rgw_obj_key key;
  bool delete_marker = false;
  std::string link_op_tag;  // op_tag of the LINK_OLH entry
  set<cls_rgw_obj_key> remove_instances;
  bool need_to_remove = false;

  // decode current epoch and instance
  auto olh_ver = state.attrset.find(RGW_ATTR_OLH_VER);
  if (olh_ver != state.attrset.end()) {
    std::string str = olh_ver->second.to_str();
    std::string err;
    link_epoch = strict_strtoll(str.c_str(), 10, &err);
  }
  auto olh_info = state.attrset.find(RGW_ATTR_OLH_INFO);
  if (olh_info != state.attrset.end()) {
    RGWOLHInfo info;
    int r = decode_olh_info(dpp, cct, olh_info->second, &info);
    if (r < 0) {
      return r;
    }
    info.target.key.get_index_key(&key);
    delete_marker = info.removed;
  }

  for (iter = log.begin(); iter != log.end(); ++iter) {
    vector<rgw_bucket_olh_log_entry>::iterator viter = iter->second.begin();
    for (; viter != iter->second.end(); ++viter) {
      rgw_bucket_olh_log_entry& entry = *viter;

      ldpp_dout(dpp, 20) << "olh_log_entry: epoch=" << iter->first << " op=" << (int)entry.op
                     << " key=" << entry.key.name << "[" << entry.key.instance << "] "
                     << (entry.delete_marker ? "(delete)" : "") << dendl;

      if (link_epoch == entry.epoch)
        ldpp_dout(dpp, 1) << "apply_olh_log epoch collision detected for " << entry.key
                          << "; incoming op: " << entry.op << "(" << entry.op_tag << ")" << dendl;

      switch (entry.op) {
      case CLS_RGW_OLH_OP_REMOVE_INSTANCE:
        remove_instances.insert(entry.key);
        break;
      case CLS_RGW_OLH_OP_LINK_OLH:
        // only overwrite a link of the same epoch if its key sorts before
        // or there is a CLS_RGW_OLH_OP_UNLINK_OLH before this op in this batch
        if (need_to_remove || link_epoch < entry.epoch || key.instance.empty() ||
            key.instance > entry.key.instance) {
          ldpp_dout(dpp, 20) << "apply_olh_log applying key=" << entry.key << " epoch=" << iter->first << " delete_marker=" << entry.delete_marker
              << " over current=" << key << " epoch=" << link_epoch << " delete_marker=" << delete_marker << dendl;

          if (need_to_remove) {
            // cancel the instance removal if it's linked again -- e.g. coming from a multisite remote zone
            remove_instances.erase(entry.key);
          }
          need_to_link = true;
          need_to_remove = false;
          key = entry.key;
          link_epoch = entry.epoch;
          delete_marker = entry.delete_marker;
          link_op_tag = entry.op_tag;
        } else {
          ldpp_dout(dpp, 20) << "apply_olh skipping key=" << entry.key<< " epoch=" << iter->first << " delete_marker=" << entry.delete_marker
              << " before current=" << key << " epoch=" << link_epoch << " delete_marker=" << delete_marker << dendl;
        }
        break;
      case CLS_RGW_OLH_OP_UNLINK_OLH:
        need_to_remove = true;
        need_to_link = false;
        break;
      case CLS_RGW_OLH_OP_STALE:
        break;
      default:
        ldpp_dout(dpp, 0) << "ERROR: apply_olh_log: invalid op: " << (int)entry.op << dendl;
        return -EIO;
      }
      string attr_name = RGW_ATTR_OLH_PENDING_PREFIX;
      attr_name.append(entry.op_tag);
      op.rmxattr(attr_name.c_str());
    }
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  const rgw_bucket& bucket = obj.bucket;

  bufferlist bl;
  if (need_to_link) {
    rgw_obj target(bucket, key);
    RGWOLHInfo info;
    info.target = target;
    info.removed = delete_marker;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }

  /* first remove object instances */
  for (set<cls_rgw_obj_key>::iterator liter = remove_instances.begin();
       liter != remove_instances.end(); ++liter) {
    const cls_rgw_obj_key& key = *liter;
    rgw_obj obj_instance(bucket, key);
    int ret = delete_obj(dpp, obj_ctx, bucket_info, obj_instance, 0, y,
			 null_verid, RGW_BILOG_FLAG_VERSIONED_OP,
			 ceph::real_time(), zones_trace, log_op, force, true /* skip_olh_obj_update */);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: delete_obj() returned " << ret << " obj_instance=" << obj_instance << dendl;
      return ret;
    }
  }

  /* update olh object */
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0) {
    if (r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not apply olh update to oid \"" << ref.obj.oid << "\", r=" << r << dendl;
    }
    return r;
  }

  // apply the same changes to the cached olh state
  state.attrset[RGW_ATTR_OLH_VER] = ver_bl;
  if (need_to_link) {
    state.attrset[RGW_ATTR_OLH_INFO] = bl;
  }
  for (const auto& [epoch, entries] : log) {
    for (const auto& entry : entries) {
      state.attrset.erase(RGW_ATTR_OLH_PENDING_PREFIX + entry.op_tag);
    }
  }

  if (need_to_remove) {
    string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());
    r = clear_olh(dpp, obj_ctx, obj, bucket_info, ref, olh_tag, last_ver, y);
    if (r < 0 && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: could not clear olh, r=" << r << dendl;
      return r;
    }
  } else {
    r = bucket_index_trim_olh_log(dpp, bucket_info, state, obj, last_ver, y);
    if (r < 0 && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: could not trim olh log, r=" << r << dendl;
      return r;
    }
  }

  return 0;
}

int RGWRados::clear_olh(const DoutPrefixProvider *dpp,
                        RGWObjectCtx& obj_ctx,
                        const rgw_obj& obj,
                        RGWBucketInfo& bucket_info,
                        const std::string& tag,
                        const uint64_t ver,
                        optional_yield y) {
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }
  return clear_olh(dpp, obj_ctx, obj, bucket_info, ref, tag, ver, y);
}

int RGWRados::clear_olh(const DoutPrefixProvider *dpp,
                        RGWObjectCtx& obj_ctx,
                        const rgw_obj& obj,
                        RGWBucketInfo& bucket_info,
                        rgw_rados_ref& ref,
                        const std::string& tag,
                        const uint64_t ver,
                        optional_yield y) {
  ObjectWriteOperation rm_op;

  RGWObjManifest *manifest = nullptr;
  RGWObjState *s = nullptr;

  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &s, &manifest, false, y);
  if (r < 0) {
    return r;
  }
  map<string, bufferlist> pending_entries;
  rgw_filter_attrset(s->attrset, RGW_ATTR_OLH_PENDING_PREFIX, &pending_entries);

  map<string, bufferlist> rm_pending_entries;
  check_pending_olh_entries(dpp, pending_entries, &rm_pending_entries);

  if (!rm_pending_entries.empty()) {
    r = remove_olh_pending_entries(dpp, bucket_info, *s, obj, rm_pending_entries, y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: rm_pending_entries returned ret=" << r << dendl;
      return r;
    }
  }

  bufferlist tag_bl;
  tag_bl.append(tag.c_str(), tag.length());
  rm_op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, tag_bl);
  rm_op.cmpxattr(RGW_ATTR_OLH_VER, CEPH_OSD_CMPXATTR_OP_EQ, ver);
  cls_obj_check_prefix_exist(rm_op, RGW_ATTR_OLH_PENDING_PREFIX, true); /* fail if found one of these, pending modification */
  list<string> retained {rgw::restore::publication_prefix};
  cls_rgw_remove_obj(rm_op, retained);

  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(rm_op), y);
  if (r == -ECANCELED) {
    return r; /* someone else made a modification in the meantime */
  }
  // apply the same change to the cached olh state
  s->exists = false;
  s->is_olh = false;
  /* 
   * only clear if was successful, otherwise we might clobber pending operations on this object
   */
  r = bucket_index_clear_olh(dpp, bucket_info, tag, obj, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not clear bucket index olh entries r=" << r << dendl;
    return r;
  }
  return 0;
}

/*
 * read olh log and apply it
 */
int RGWRados::update_olh(const DoutPrefixProvider* dpp,
			 RGWObjectCtx& obj_ctx,
			 RGWObjState* state,
			 RGWBucketInfo& bucket_info,
			 const rgw_obj& obj, optional_yield y,
			 rgw_zone_set* zones_trace,
			 bool null_verid,
			 bool log_op,
			 const bool force)
{
  map<uint64_t, vector<rgw_bucket_olh_log_entry> > log;
  bool is_truncated;
  uint64_t ver_marker = 0;

  do {
    int ret = bucket_index_read_olh_log(dpp, bucket_info, *state, obj, ver_marker, &log, &is_truncated, y);
    if (ret < 0) {
      return ret;
    }
    ret = apply_olh_log(dpp, obj_ctx, *state, bucket_info, obj,
			state->olh_tag, log, &ver_marker, y,
			null_verid, zones_trace, log_op, force);
    if (ret < 0) {
      return ret;
    }
  } while (is_truncated);

  return 0;
}

int RGWRados::set_olh(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx,
		      RGWBucketInfo& bucket_info,
		      const rgw_obj& target_obj, bool delete_marker,
		      rgw_bucket_dir_entry_meta *meta,
                      uint64_t olh_epoch, real_time unmod_since, bool high_precision_time,
                      optional_yield y, rgw_zone_set *zones_trace, bool log_data_change,
                      bool skip_olh_obj_update,
                      Object::Delete::MutationState *mutation_state)
{
  auto local_mutation = Object::Delete::MutationState::not_committed;
  auto& olh_mutation = mutation_state ? *mutation_state : local_mutation;

  OLHModification modification;
  const auto admission = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, target_obj,
    modification.binding, nullptr);
  if (admission < 0) {
    return admission;
  }

  rgw_obj olh_obj = target_obj;
  olh_obj.key.instance.clear();

  RGWObjState *state = NULL;
  RGWObjManifest *manifest = nullptr;

  int ret = 0;
  int i;

#define MAX_ECANCELED_RETRY 100
  for (i = 0; i < MAX_ECANCELED_RETRY; i++) {
    if (ret == -ECANCELED) {
      obj_ctx.invalidate(olh_obj);
    }

    ret = prepare_olh_modification(
      dpp, bucket_info, target_obj, modification,
      delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH, meta, y);
    if (ret < 0 && -EALREADY != ret) {
      return ret;
    }
    const auto& op_tag = modification.operation_tag();
    if (-EALREADY == ret) {
      // Resume the original index outcome without submitting another physical head mutation:
      olh_mutation = Object::Delete::MutationState::indeterminate;
      RGWObjState replay_state;
      const auto replayed = bucket_index_link_olh(
        modification, dpp, bucket_info, replay_state, target_obj, delete_marker,
        op_tag, meta, olh_epoch, unmod_since, high_precision_time, y, zones_trace,
        log_data_change, &olh_mutation);
      if (Object::Delete::MutationState::not_committed == olh_mutation) {
        olh_mutation = Object::Delete::MutationState::indeterminate;
      }
      return replayed;
    }

    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj, &state, &manifest, false, y);
    if (ret < 0) {
      const auto cancelled = cancel_olh_intent(dpp, target_obj, modification, y);
      return cancelled < 0 ? cancelled : ret;
    }

    if (!modification.intent) {
      generate_olh_modification(modification);
    }
    ret = olh_init_modification(dpp, bucket_info, *state, olh_obj, modification, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "olh_init_modification() target_obj=" << target_obj << " delete_marker=" << (int)delete_marker << " returned " << ret << dendl;
      if (modification.intent && -ETIMEDOUT == ret) {
        olh_mutation = Object::Delete::MutationState::indeterminate;
        return ret;
      }
      const auto cancelled = cancel_olh_intent(dpp, target_obj, modification, y);
      if (cancelled < 0) {
        return cancelled;
      }
      if (ret == -ECANCELED) {
        continue;
      }
      return ret;
    }
    if (cct->_conf->rgw_debug_inject_set_olh_err) {
      // fail here to simulate the scenario of an unlinked object instance
      ret = -cct->_conf->rgw_debug_inject_set_olh_err;
    } else {
      ret = bucket_index_link_olh(
        modification, dpp, bucket_info, *state, target_obj, delete_marker,
        op_tag, meta, olh_epoch, unmod_since, high_precision_time, y, zones_trace,
        log_data_change, &olh_mutation);
    }
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "bucket_index_link_olh() target_obj=" << target_obj << " delete_marker=" << (int)delete_marker << " returned " << ret << dendl;
      if (modification.intent &&
          (Object::Delete::MutationState::not_committed == olh_mutation ||
           Object::Delete::MutationState::indeterminate == olh_mutation)) {
        // The head changed; retain both pending marker and intent for recovery:
        olh_mutation = Object::Delete::MutationState::indeterminate;
        return ret;
      }
      const auto mutation_may_have_committed =
        Object::Delete::MutationState::not_committed != olh_mutation;

      if (!mutation_may_have_committed) {
        olh_cancel_modification(
          dpp, bucket_info, *state, olh_obj, op_tag, y);
        if (ret == -ECANCELED) {
          // the bucket index rejected the link_olh() due to olh tag mismatch;
          // attempt to reconstruct olh head attributes based on the bucket index
          int r2 = repair_olh(dpp, state, bucket_info, olh_obj, y);
          if (r2 < 0 && r2 != -ECANCELED) {
            return r2;
          }
          continue;
        }
      }

      // it's possible that the pending xattr from this op prevented the olh
      // object from being cleaned by another thread that was deleting the last
      // existing version. We invoke a best-effort update_olh here to handle this case.
      if (! skip_olh_obj_update) {
        int r = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y, zones_trace, false /* null_verid */, log_data_change);
        if (r < 0 && r != -ECANCELED) {
          ldpp_dout(dpp, 20) << "update_olh() target_obj=" << olh_obj << " returned " << r << dendl;
        }
      }
      return ret;
    }
    break;
  }

  if (i == MAX_ECANCELED_RETRY) {
    ldpp_dout(dpp, 0) << "ERROR: exceeded max ECANCELED retries, aborting (EIO)" << dendl;
    return -EIO;
  }

  // exit early if we're skipping the olh update and just updating the index
  if (skip_olh_obj_update) {
    ldpp_dout(dpp, 20) << "skip update_olh() target_obj=" << olh_obj << dendl;
    return 0;
  }

  ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y, zones_trace, false /* null_verid */, log_data_change);
  if (ret == -ECANCELED) { /* already did what we needed, no need to retry, raced with another user */
    ret = 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "update_olh() target_obj=" << target_obj << " returned " << ret << dendl;
    return ret;
  }

  return 0;
}

int RGWRados::unlink_obj_instance(const DoutPrefixProvider* dpp,
				  RGWObjectCtx& obj_ctx,
				  RGWBucketInfo& bucket_info,
				  const rgw_obj& target_obj,
                                  uint64_t olh_epoch,
				  optional_yield y,
				  uint16_t bilog_flags,
				  bool null_verid,
				  rgw_zone_set* zones_trace,
				  bool log_op,
				  const bool force,
				  const bool skip_olh_obj_update,
                                  Object::Delete::MutationState *mutation_state)
{
  auto local_mutation = Object::Delete::MutationState::not_committed;
  auto& olh_mutation = mutation_state ? *mutation_state : local_mutation;

  OLHModification modification;
  const auto admission = capture_salad_catalog_binding(
    dpp, y, *get_rados_handle(), *svc.zone, bucket_info, target_obj,
    modification.binding, nullptr);
  if (admission < 0) {
    return admission;
  }

  rgw_obj olh_obj = target_obj;
  olh_obj.key.instance.clear();

  RGWObjState *state = NULL;
  RGWObjManifest *manifest = NULL;

  int ret = 0;
  int i;

  for (i = 0; i < MAX_ECANCELED_RETRY; i++) {
    if (ret == -ECANCELED) {
      obj_ctx.invalidate(olh_obj);
    }

    ret = prepare_olh_modification(
      dpp, bucket_info, target_obj, modification, CLS_RGW_OP_UNLINK_INSTANCE, nullptr, y);
    if (ret < 0 && -EALREADY != ret) {
      return ret;
    }
    const auto& op_tag = modification.operation_tag();
    if (-EALREADY == ret) {
      // Resume the original index outcome without submitting another physical head mutation:
      olh_mutation = Object::Delete::MutationState::indeterminate;
      const auto replayed = bucket_index_unlink_instance(
        modification, dpp, bucket_info, target_obj, op_tag, {}, olh_epoch, y,
        bilog_flags, zones_trace, log_op, &olh_mutation);
      if (Object::Delete::MutationState::not_committed == olh_mutation) {
        olh_mutation = Object::Delete::MutationState::indeterminate;
      }
      return replayed;
    }

    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj, &state, &manifest, false, y);
    if (ret < 0) {
      const auto cancelled = cancel_olh_intent(dpp, target_obj, modification, y);
      return cancelled < 0 ? cancelled : ret;
    }

    if (!modification.intent) {
      generate_olh_modification(modification);
    }
    ret = olh_init_modification(dpp, bucket_info, *state, olh_obj, modification, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "olh_init_modification() target_obj=" << target_obj << " returned " << ret << dendl;
      if (modification.intent && -ETIMEDOUT == ret) {
        olh_mutation = Object::Delete::MutationState::indeterminate;
        return ret;
      }
      const auto cancelled = cancel_olh_intent(dpp, target_obj, modification, y);
      if (cancelled < 0) {
        return cancelled;
      }
      if (ret == -ECANCELED) {
        continue;
      }
      return ret;
    }

    string olh_tag(state->olh_tag.c_str(), state->olh_tag.length());
    
    if (cct->_conf->rgw_debug_inject_latency_bi_unlink) {
      // simulates queue latency for unlink ops to validate behavior with
      // concurrent delete requests for the same object version instance
      std::this_thread::sleep_for(cct->_conf->rgw_debug_inject_latency_bi_unlink * std::chrono::seconds{1});
    }

    if (null_verid) {
      bilog_flags = bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP | RGW_BILOG_NULL_VERSION;
    } else {
      bilog_flags = bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP;
    }

    ret = bucket_index_unlink_instance(
      modification, dpp, bucket_info, target_obj, op_tag, olh_tag,
      olh_epoch, y, bilog_flags, zones_trace, log_op, &olh_mutation);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "bucket_index_unlink_instance() target_obj=" <<
	target_obj << " returned " << ret << dendl;
      if (modification.intent &&
          (Object::Delete::MutationState::not_committed == olh_mutation ||
           Object::Delete::MutationState::indeterminate == olh_mutation)) {
        // The head changed; retain both pending marker and intent for recovery:
        olh_mutation = Object::Delete::MutationState::indeterminate;
        return ret;
      }
      const auto mutation_may_have_committed =
        Object::Delete::MutationState::not_committed != olh_mutation;

      if (!mutation_may_have_committed) {
        olh_cancel_modification(
          dpp, bucket_info, *state, olh_obj, op_tag, y);
        if (ret == -ECANCELED) {
          continue;
        }
      }

      // it's possible that the pending xattr from this op prevented the olh
      // object from being cleaned by another thread that was deleting the last
      // existing version. We invoke a best-effort update_olh here to handle this case.
      if (! skip_olh_obj_update) {
        int r = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y,
                           zones_trace, null_verid, log_op, force);
        if (r < 0 && r != -ECANCELED) {
          ldpp_dout(dpp, 20) << "update_olh() target_obj=" << olh_obj << " returned " << r << dendl;
        }
      }
      return ret;
    } // if error in bucket_index_unlink_instance call
    break;
  } // cancel retry loop

  if (i == MAX_ECANCELED_RETRY) {
    ldpp_dout(dpp, 0) << "ERROR: exceeded max ECANCELED retries, aborting (EIO)" << dendl;
    return -EIO;
  }

  if (skip_olh_obj_update) {
    ldpp_dout(dpp, 20) << "skip update_olh() target_obj=" << olh_obj << dendl;
    return 0;
  }

  ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y,
		   zones_trace, null_verid, log_op, force);
  if (ret == -ECANCELED) { /* already did what we needed, no need to retry, raced with another user */
    return 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "update_olh() target_obj=" << target_obj << " returned " << ret << dendl;
    return ret;
  }

  return 0;
}

void RGWRados::gen_rand_obj_instance_name(rgw_obj_key *target_key)
{
#define OBJ_INSTANCE_LEN 32
  char buf[OBJ_INSTANCE_LEN + 1];

  gen_rand_alphanumeric_no_underscore(cct, buf, OBJ_INSTANCE_LEN); /* don't want it to get url escaped,
                                                                      no underscore for instance name due to the way we encode the raw keys */

  target_key->set_instance(buf);
}

void RGWRados::gen_rand_obj_instance_name(rgw_obj *target_obj)
{
  gen_rand_obj_instance_name(&target_obj->key);
}

int RGWRados::get_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw_obj& obj, RGWOLHInfo *olh, optional_yield y)
{
  map<string, bufferlist> attrset;

  ObjectReadOperation op;
  op.getxattrs(&attrset, NULL);

  int r = obj_operate(dpp, bucket_info, obj, std::move(op), y);
  if (r < 0) {
    return r;
  }

  auto iter = attrset.find(RGW_ATTR_OLH_INFO);
  if (iter == attrset.end()) { /* not an olh */
    return -EINVAL;
  }

  return decode_olh_info(dpp, cct, iter->second, olh);
}

void RGWRados::check_pending_olh_entries(const DoutPrefixProvider *dpp,
					 map<string, bufferlist>& pending_entries,
                                         map<string, bufferlist> *rm_pending_entries)
{
  map<string, bufferlist>::iterator iter = pending_entries.begin();

  real_time now = real_clock::now();

  while (iter != pending_entries.end()) {
    auto biter = iter->second.cbegin();
    RGWOLHPendingInfo pending_info;
    try {
      decode(pending_info, biter);
    } catch (buffer::error& err) {
      /* skipping bad entry, we could remove it but it might hide a bug */
      ldpp_dout(dpp, 0) << "ERROR: failed to decode pending entry " << iter->first << dendl;
      ++iter;
      continue;
    }

    map<string, bufferlist>::iterator cur_iter = iter;
    ++iter;
    if (now - pending_info.time >= make_timespan(cct->_conf->rgw_olh_pending_timeout_sec)) {
      (*rm_pending_entries)[cur_iter->first] = cur_iter->second;
      pending_entries.erase(cur_iter);
    } else {
      /* entries names are sorted by time (rounded to a second) */
      break;
    }
  }
}

int RGWRados::remove_olh_pending_entries(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, map<string, bufferlist>& pending_attrs, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, olh_obj, &ref);
  if (r < 0) {
    return r;
  }

  // trim no more than 1000 entries per osd op
  constexpr int max_entries = 1000;

  // read the head's current mtime and ID_TAG: the caller's state can be stale, e.g. in
  // clear_olh() it's cached from before apply_olh_log() removed the null version's data
  real_time mtime;
  map<string, bufferlist> attrs;
  r = raw_obj_stat(dpp, ref.obj, nullptr, &mtime, nullptr, &attrs, nullptr, nullptr, y);
  if (r == -ENOENT) {
    return 0;
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not stat oid \"" << ref.obj.oid << "\", r=" << r << dendl;
    return r;
  }
  struct timespec mtime_ts = real_clock::to_timespec(mtime);
  // a head without the tag (e.g. its data was removed by apply_olh_log()) compares as empty
  // cmpxattr below also checks that the tag is still absent
  bufferlist obj_tag;
  if (auto it = attrs.find(RGW_ATTR_ID_TAG); it != attrs.end()) {
    obj_tag = it->second;
  }

  auto i = pending_attrs.begin();
  while (i != pending_attrs.end()) {
    ObjectWriteOperation op;
    bucket_index_guard_olh_op(dpp, state, op);
    // preserve the head object's mtime, unless it was overwritten since we read it
    op.cmpxattr(RGW_ATTR_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, obj_tag);
    op.mtime2(&mtime_ts);

    for (int n = 0; n < max_entries && i != pending_attrs.end(); ++n, ++i) {
      op.rmxattr(i->first.c_str());
    }

    r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
    if (r == -ENOENT || r == -ECANCELED) {
      /* raced with some other change, shouldn't sweat about it */
      return 0;
    }
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not apply olh update to oid \"" << ref.obj.oid << "\", r=" << r << dendl;
      return r;
    }
  }
  return 0;
}

int RGWRados::follow_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, RGWObjectCtx& obj_ctx, RGWObjState *state, const rgw_obj& olh_obj, rgw_obj *target, optional_yield y)
{
  map<string, bufferlist> pending_entries;
  rgw_filter_attrset(state->attrset, RGW_ATTR_OLH_PENDING_PREFIX, &pending_entries);

  map<string, bufferlist> rm_pending_entries;
  check_pending_olh_entries(dpp, pending_entries, &rm_pending_entries);

  if (!rm_pending_entries.empty()) {
    int ret = remove_olh_pending_entries(dpp, bucket_info, *state, olh_obj, rm_pending_entries, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "ERROR: rm_pending_entries returned ret=" << ret << dendl;
      return ret;
    }
  }
  if (!pending_entries.empty()) {
    ldpp_dout(dpp, 20) << __func__ << "(): found pending entries, need to update_olh() on bucket=" << olh_obj.bucket << dendl;

    int ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y);
    if (ret == -ECANCELED) {
      // ECANCELED can mean the olh tag changed in the bucket index or object,
      // or another replay advanced the olh version. If a version was linked,
      // reread the olh head and replay again instead of treating it as removed.
      if (state->attrset.find(RGW_ATTR_OLH_INFO) == state->attrset.end()) {
        return -ENOENT; // no version was ever linked
      }
      // callers hold pointers to this state, so reset it in place rather than invalidate()
      RGWObjState fresh;
      fresh.is_atomic = state->is_atomic;
      fresh.prefetch_data = state->prefetch_data;
      fresh.compressed = state->compressed;
      *state = fresh;
      obj_ctx.get_state(olh_obj)->manifest.reset();
      return -EAGAIN;
    }
    if (ret < 0) {
      return ret;
    }
    // later follows in this request resolve the same version
    for (const auto& [name, bl] : pending_entries) {
      state->attrset.erase(name);
    }
  }

  auto iter = state->attrset.find(RGW_ATTR_OLH_VER);
  if (iter == state->attrset.end()) {
    return -EINVAL;
  }
  iter = state->attrset.find(RGW_ATTR_OLH_INFO);
  if (!state->exists || iter == state->attrset.end()) {
    return -ENOENT; // the replay removed the olh head, or no version was linked
  }

  RGWOLHInfo olh;
  int ret = decode_olh_info(dpp, cct, iter->second, &olh);
  if (ret < 0) {
    return ret;
  }

  if (olh.removed) {
    /* the object is a delete marker */
    state->is_dm = true;
    return -ENOENT;
  }

  *target = olh.target;

  return 0;
}

int RGWRados::raw_obj_stat(const DoutPrefixProvider *dpp,
                           rgw_raw_obj& obj, uint64_t *psize, real_time *pmtime, uint64_t *epoch,
                           map<string, bufferlist> *attrs, bufferlist *first_chunk,
                           RGWObjVersionTracker *objv_tracker, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  return raw_obj_stat(dpp, ref, psize, pmtime, epoch, attrs, first_chunk, objv_tracker, y);
}

int RGWRados::raw_obj_stat(const DoutPrefixProvider *dpp,
                           rgw_rados_ref& ref, uint64_t *psize, real_time *pmtime, uint64_t *epoch,
                           map<string, bufferlist> *attrs, bufferlist *first_chunk,
                           RGWObjVersionTracker *objv_tracker, optional_yield y)
{
  map<string, bufferlist> unfiltered_attrset;
  uint64_t size = 0;
  struct timespec mtime_ts;

  ObjectReadOperation op;
  if (objv_tracker) {
    objv_tracker->prepare_op_for_read(&op);
  }
  if (attrs) {
    op.getxattrs(&unfiltered_attrset, NULL);
  }
  if (psize || pmtime) {
    op.stat2(&size, &mtime_ts, NULL);
  }
  if (first_chunk) {
    op.read(0, cct->_conf->rgw_max_chunk_size, first_chunk, NULL);
  }

  bufferlist outbl;
  const int r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), &outbl, y, 0, nullptr, epoch);
  if (r < 0)
    return r;

  if (psize)
    *psize = size;
  if (pmtime)
    *pmtime = ceph::real_clock::from_timespec(mtime_ts);
  if (attrs) {
    rgw_filter_attrset(unfiltered_attrset, RGW_ATTR_PREFIX, attrs);
  }

  return 0;
}

int RGWRados::get_bucket_stats(const DoutPrefixProvider *dpp, optional_yield y,
			       RGWBucketInfo& bucket_info,
			       const rgw::bucket_index_layout_generation& idx_layout,
			       int shard_id, string *bucket_ver, string *master_ver,
			       map<RGWObjCategory, RGWStorageStats>& stats,
			       string *max_marker, bool *syncstopped)
{
  vector<rgw_bucket_dir_header> headers;
  map<int, string> bucket_instance_ids;
  int r = svc.bi_rados->cls_bucket_head(dpp, bucket_info, idx_layout, shard_id,
                                        &headers, &bucket_instance_ids, y);
  if (r < 0) {
    return r;
  }

  ceph_assert(headers.size() == bucket_instance_ids.size());

  auto iter = headers.begin();
  map<int, string>::iterator viter = bucket_instance_ids.begin();
  BucketIndexShardsManager ver_mgr;
  BucketIndexShardsManager master_ver_mgr;
  BucketIndexShardsManager marker_mgr;
  char buf[64];
  for(; iter != headers.end(); ++iter, ++viter) {
    accumulate_raw_stats(*iter, stats);
    snprintf(buf, sizeof(buf), "%lu", (unsigned long)iter->ver);
    ver_mgr.add(viter->first, string(buf));
    snprintf(buf, sizeof(buf), "%lu", (unsigned long)iter->master_ver);
    master_ver_mgr.add(viter->first, string(buf));
    if (shard_id >= 0) {
      *max_marker = iter->max_marker;
    } else {
      marker_mgr.add(viter->first, iter->max_marker);
    }
    if (syncstopped != NULL)
      *syncstopped = iter->syncstopped;
  }
  ver_mgr.to_string(bucket_ver);
  master_ver_mgr.to_string(master_ver);
  if (shard_id < 0) {
    marker_mgr.to_string(max_marker);
  }
  return 0;
}

class RGWGetBucketStatsContext : public RGWGetDirHeader_CB {
  boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb;
  uint32_t pendings;
  RGWStorageStats stats;
  int ret_code;
  bool should_cb;
  ceph::mutex lock = ceph::make_mutex("RGWGetBucketStatsContext");

public:
  RGWGetBucketStatsContext(boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb, uint32_t _pendings)
    : cb(std::move(cb)), pendings(_pendings), stats(), ret_code(0), should_cb(true)
  {}

  void handle_response(int r, const rgw_bucket_dir_header& header) override {
    std::lock_guard l{lock};
    if (should_cb) {
      if (r >= 0) {
        for (const auto& [c, s] : header.stats) {
          stats.size += s.total_size;
          stats.size_rounded += s.total_size_rounded;
          stats.size_utilized += s.actual_size;
          stats.num_objects += s.num_entries;
        }
      } else {
        ret_code = r;
      }

      // Are we all done?
      if (--pendings == 0) {
        cb->handle_response(ret_code, stats);
        cb.reset();
      }
    }
  }

  void unset_cb() {
    std::lock_guard l{lock};
    should_cb = false;
  }
};

int RGWRados::get_bucket_stats_async(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw::bucket_index_layout_generation& idx_layout, int shard_id, boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb)
{
  int num_aio = 0;
  boost::intrusive_ptr headercb = new RGWGetBucketStatsContext(std::move(cb), bucket_info.layout.current_index.layout.normal.num_shards ? : 1);
  int r = cls_bucket_head_async(dpp, bucket_info, idx_layout, shard_id, headercb, &num_aio);
  if (r < 0) {
    if (num_aio) {
      headercb->unset_cb();
    }
  }
  return r;
}

int RGWRados::get_bucket_instance_info(const string& meta_key,
				       RGWBucketInfo& info,
                                       real_time *pmtime,
				       map<string, bufferlist> *pattrs,
				       optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  rgw_bucket bucket;
  rgw_bucket_parse_bucket_key(cct, meta_key, &bucket, nullptr);

  return get_bucket_instance_info(bucket, info, pmtime, pattrs, y, dpp);
}

int RGWRados::get_bucket_instance_info(const rgw_bucket& bucket, RGWBucketInfo& info,
                                       real_time *pmtime, map<string, bufferlist> *pattrs, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  return ctl.bucket->read_bucket_instance_info(bucket, &info,
					       y,
                                               dpp,
					       RGWBucketCtl::BucketInstance::GetParams()
					       .set_mtime(pmtime)
					       .set_attrs(pattrs));
}

int RGWRados::get_bucket_info(RGWServices *svc,
                              const string& tenant, const string& bucket_name,
                              RGWBucketInfo& info,
                              real_time *pmtime,
                              optional_yield y,
                              const DoutPrefixProvider *dpp, RGWBucketCtl* bucket_ctl, map<string, bufferlist> *pattrs)
{
  rgw_bucket bucket;
  bucket.tenant = tenant;
  bucket.name = bucket_name;
  return bucket_ctl->read_bucket_info(bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(pmtime)
				      .set_attrs(pattrs));
}

int RGWRados::try_refresh_bucket_info(RGWBucketInfo& info,
                                      ceph::real_time *pmtime,
                                      const DoutPrefixProvider *dpp, optional_yield y,
                                      map<string, bufferlist> *pattrs,
                                      RGWBucketCtl* bucket_ctl)
{
  rgw_bucket bucket = info.bucket;
  bucket.bucket_id.clear();

  auto rv = info.objv_tracker.read_version;

  return bucket_ctl->read_bucket_info(bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(pmtime)
				      .set_attrs(pattrs)
				      .set_refresh_version(rv));
}

int RGWRados::put_bucket_instance_info(RGWBucketInfo& info, bool exclusive,
                              real_time mtime, const map<string, bufferlist> *pattrs,
                              const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl)
{
  return bucket_ctl->store_bucket_instance_info(info.bucket, info, y, dpp,
						RGWBucketCtl::BucketInstance::PutParams()
						.set_exclusive(exclusive)
						.set_mtime(mtime)
						.set_attrs(pattrs));
}

int RGWRados::put_linked_bucket_info(RGWBucketInfo& info, bool exclusive, real_time mtime, obj_version *pep_objv,
                                     const map<string, bufferlist> *pattrs, bool create_entry_point,
                                     const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl)
{
  bool create_head = !info.has_instance_obj || create_entry_point;

  int ret = put_bucket_instance_info(info, exclusive, mtime, pattrs, dpp, y, bucket_ctl);
  if (ret < 0) {
    return ret;
  }

  if (!create_head)
    return 0; /* done! */

  RGWBucketEntryPoint entry_point;
  entry_point.bucket = info.bucket;
  entry_point.owner = info.owner;
  entry_point.creation_time = info.creation_time;
  entry_point.linked = true;
  RGWObjVersionTracker ot;
  if (pep_objv && !pep_objv->tag.empty()) {
    ot.write_version = *pep_objv;
  } else {
    ot.generate_new_write_ver(cct);
    if (pep_objv) {
      *pep_objv = ot.write_version;
    }
  }
  ret = bucket_ctl->store_bucket_entrypoint_info(info.bucket, entry_point, y, dpp, RGWBucketCtl::Bucket::PutParams()
						                          .set_exclusive(exclusive)
									  .set_objv_tracker(&ot)
									  .set_mtime(mtime));
  if (ret < 0)
    return ret;

  return 0;
}

int RGWRados::append_async(const DoutPrefixProvider *dpp, rgw_raw_obj& obj, size_t size, bufferlist& bl)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }
  librados::Rados *rad = get_rados_handle();
  librados::AioCompletion *completion = rad->aio_create_completion(nullptr, nullptr);

  r = ref.ioctx.aio_append(ref.obj.oid, completion, bl, size);
  completion->release();
  return r;
}

int RGWRados::pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, RGWPoolIterCtx& ctx)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  int r = open_pool_ctx(dpp, pool, io_ctx, false, false);
  if (r < 0)
    return r;

  iter = io_ctx.nobjects_begin();

  return 0;
}

int RGWRados::pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& cursor, RGWPoolIterCtx& ctx)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  int r = open_pool_ctx(dpp, pool, io_ctx, false, false);
  if (r < 0)
    return r;

  librados::ObjectCursor oc;
  if (!oc.from_str(cursor)) {
    ldpp_dout(dpp, 10) << "failed to parse cursor: " << cursor << dendl;
    return -EINVAL;
  }

  try {
    iter = io_ctx.nobjects_begin(oc);
    return 0;
  } catch (const std::system_error& e) {
    r = -e.code().value();
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

string RGWRados::pool_iterate_get_cursor(RGWPoolIterCtx& ctx)
{
  return ctx.iter.get_cursor().to_str();
}

static int do_pool_iterate(const DoutPrefixProvider *dpp, CephContext* cct, RGWPoolIterCtx& ctx, uint32_t num,
                           vector<rgw_bucket_dir_entry>& objs,
                           bool *is_truncated, const rgw::AccessListFilter& filter)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  if (iter == io_ctx.nobjects_end())
    return -ENOENT;

  uint32_t i;

  for (i = 0; i < num && iter != io_ctx.nobjects_end(); ++i, ++iter) {
    rgw_bucket_dir_entry e;

    string oid = iter->get_oid();
    ldpp_dout(dpp, 20) << "RGWRados::pool_iterate: got " << oid << dendl;

    // fill it in with initial values; we may correct later
    if (filter && !filter(oid, oid))
      continue;

    e.key = oid;
    objs.push_back(e);
  }

  if (is_truncated)
    *is_truncated = (iter != io_ctx.nobjects_end());

  return objs.size();
}

int RGWRados::pool_iterate(const DoutPrefixProvider *dpp, RGWPoolIterCtx& ctx, uint32_t num, vector<rgw_bucket_dir_entry>& objs,
                           bool *is_truncated, const rgw::AccessListFilter& filter)
{
  // catch exceptions from NObjectIterator::operator++()
  try {
    return do_pool_iterate(dpp, cct, ctx, num, objs, is_truncated, filter);
  } catch (const std::system_error& e) {
    int r = -e.code().value();
    ldpp_dout(dpp, 10) << "NObjectIterator threw exception " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "NObjectIterator threw exception " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

int RGWRados::list_raw_objects_init(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& marker, RGWListRawObjsCtx *ctx)
{
  if (!ctx->initialized) {
    int r = pool_iterate_begin(dpp, pool, marker, ctx->iter_ctx);
    if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list objects pool_iterate_begin() returned r=" << r << dendl;
      return r;
    }
    ctx->initialized = true;
  }
  return 0;
}

int RGWRados::list_raw_objects_next(const DoutPrefixProvider *dpp, const string& prefix_filter, int max,
                                    RGWListRawObjsCtx& ctx, list<string>& oids,
                                    bool *is_truncated)
{
  if (!ctx.initialized) {
    return -EINVAL;
  }
  auto filter = rgw::AccessListFilterPrefix(prefix_filter);
  vector<rgw_bucket_dir_entry> objs;
  int r = pool_iterate(dpp, ctx.iter_ctx, max, objs, is_truncated, filter);
  if (r < 0) {
    if(r != -ENOENT)
      ldpp_dout(dpp, 10) << "failed to list objects pool_iterate returned r=" << r << dendl;
    return r;
  }

  vector<rgw_bucket_dir_entry>::iterator iter;
  for (iter = objs.begin(); iter != objs.end(); ++iter) {
    oids.push_back(iter->key.name);
  }

  return oids.size();
}

int RGWRados::list_raw_objects(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& prefix_filter,
			       int max, RGWListRawObjsCtx& ctx, list<string>& oids,
			       bool *is_truncated)
{
  if (!ctx.initialized) {
    int r = list_raw_objects_init(dpp, pool, string(), &ctx);
    if (r < 0) {
      return r;
    }
  }

  return list_raw_objects_next(dpp, prefix_filter, max, ctx, oids, is_truncated);
}

string RGWRados::list_raw_objs_get_cursor(RGWListRawObjsCtx& ctx)
{
  return pool_iterate_get_cursor(ctx.iter_ctx);
}

int RGWRados::bi_get_instance(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                              rgw_bucket_dir_entry *dirent, optional_yield y)
{
  rgw_cls_bi_entry bi_entry;
  int r = bi_get(dpp, bucket_info, obj, BIIndexType::Instance, &bi_entry, y);
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: bi_get() returned r=" << r << dendl;
  }
  if (r < 0) {
    return r;
  }
  auto iter = bi_entry.data.cbegin();
  try {
    decode(*dirent, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode bi_entry()" << dendl;
    return -EIO;
  }

  return 0;
}

int RGWRados::bi_get_olh(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                         rgw_bucket_olh_entry *olh, optional_yield y)
{
  rgw_cls_bi_entry bi_entry;
  int r = bi_get(dpp, bucket_info, obj, BIIndexType::OLH, &bi_entry, y);
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: bi_get() returned r=" << r << dendl;
  }
  if (r < 0) {
    return r;
  }
  auto iter = bi_entry.data.cbegin();
  try {
    decode(*olh, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode bi_entry()" << dendl;
    return -EIO;
  }

  return 0;
}

int RGWRados::bi_get(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                     BIIndexType index_type, rgw_cls_bi_entry *entry, optional_yield y)
{
  BucketShard bs(this);
  int ret = bs.init(dpp, bucket_info, obj, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  cls_rgw_obj_key key(obj.key.get_index_key_name(), obj.key.instance);

  auto& ref = bs.bucket_obj;

  return cls_rgw_bi_get(ref.ioctx, ref.obj.oid, index_type, key, entry);
}

void RGWRados::bi_put(ObjectWriteOperation& op, BucketShard& bs, rgw_cls_bi_entry& entry, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  cls_rgw_bi_put(op, ref.obj.oid, entry);
}

int RGWRados::bi_put(const DoutPrefixProvider *dpp, BucketShard& bs,
                     rgw_cls_bi_entry& entry, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  librados::ObjectWriteOperation op;
  std::optional<std::uint64_t> catalog_generation;
  const auto generation_result = capture_salad_catalog_generation(
    dpp, y, *get_rados_handle(), *svc.zone,
    bs.bucket, bs.salad_catalog_enrolled, catalog_generation);

  if (generation_result < 0) {
    return generation_result;
  }

  cls_rgw_bucket_salad_catalog_guard(op, catalog_generation);

  if (salad_metadata_journal_enabled()) {
    cls_rgw_bucket_salad_source_invalidate(
      op, "direct bucket-index write");
  }
  cls_rgw_bi_put(op, ref.obj.oid, entry);
  const auto ret = ref.ioctx.operate(ref.obj.oid, &op);
  if (ret < 0)
    return ret;

  return 0;
}

int RGWRados::bi_put(const DoutPrefixProvider *dpp,
                     const RGWBucketInfo& bucket_info,
                     rgw_obj& obj, rgw_cls_bi_entry& entry, optional_yield y)
{
  // make sure incomplete multipart uploads are hashed correctly
  if (obj.key.ns == RGW_OBJ_NS_MULTIPART) {
    RGWMPObj mp;
    mp.from_meta(obj.key.name);
    obj.index_hash_source = mp.get_key();
  }
  BucketShard bs(this);

  int ret = bs.init(dpp, bucket_info, obj, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  return bi_put(dpp, bs, entry, y);
}

int RGWRados::bi_list(const DoutPrefixProvider *dpp, rgw_bucket& bucket,
		      const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated,
		      bool reshardlog, optional_yield y)
{
  rgw_obj obj(bucket, obj_name_filter);
  BucketShard bs(this);
  int ret = bs.init(bucket, obj, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  auto& ref = bs.bucket_obj;
  ret = cls_rgw_bi_list(ref.ioctx, ref.obj.oid, obj_name_filter, marker, max, entries, is_truncated, reshardlog);
  if (ret == -ENOENT) {
    *is_truncated = false;
  }
  if (ret < 0)
    return ret;

  return 0;
}

int RGWRados::bi_list(BucketShard& bs, const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  int ret = cls_rgw_bi_list(ref.ioctx, ref.obj.oid, obj_name_filter, marker, max, entries, is_truncated, reshardlog);
  if (ret < 0)
    return ret;

  return 0;
}

int RGWRados::bi_list(const DoutPrefixProvider *dpp,
		      const RGWBucketInfo& bucket_info, int shard_id, const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog, optional_yield y)
{
  BucketShard bs(this);
  int ret = bs.init(dpp, bucket_info,
		    bucket_info.layout.current_index,
		    shard_id, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  return bi_list(bs, obj_name_filter, marker, max, entries, is_truncated, reshardlog, y);
}

int RGWRados::bi_remove(const DoutPrefixProvider *dpp, BucketShard& bs,
                        optional_yield y)
{
  auto& ref = bs.bucket_obj;
  librados::ObjectWriteOperation op;
  bool retain_source = false;
  std::optional<std::uint64_t> catalog_generation;
  const auto generation_result = capture_salad_catalog_generation(
    dpp, y, *get_rados_handle(), *svc.zone,
    bs.bucket, bs.salad_catalog_enrolled, catalog_generation);

  if (generation_result < 0) {
    return generation_result;
  }

  cls_rgw_bucket_salad_catalog_guard(op, catalog_generation);

  if (salad_metadata_journal_enabled()) {
    cls_rgw_bucket_salad_source_retire(op);
    retain_source = true;
  }

  if (!retain_source) {
    op.remove();
  }

  int ret = ref.ioctx.operate(ref.obj.oid, &op);
  if (ret == -ENOENT) {
    ret = 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.index_ctx.remove(" << bs.bucket_obj << ") returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

int RGWRados::gc_operate(const DoutPrefixProvider *dpp, string& oid, librados::ObjectWriteOperation&& op, optional_yield y)
{
  return rgw_rados_operate(dpp, gc_pool_ctx, oid, std::move(op), y);
}

int RGWRados::gc_aio_operate(const string& oid, librados::AioCompletion *c,
                             librados::ObjectWriteOperation *op)
{
  return gc_pool_ctx.aio_operate(oid, c, op);
}

int RGWRados::gc_operate(const DoutPrefixProvider *dpp, string& oid, librados::ObjectReadOperation&& op, bufferlist *pbl, optional_yield y)
{
  return rgw_rados_operate(dpp, gc_pool_ctx, oid, std::move(op), pbl, y);
}

int RGWRados::list_gc_objs(int& index, string& marker, uint32_t max, bool expired_only, std::list<cls_rgw_gc_obj_info>& result, bool& truncated, bool& processing_queue, std::optional<int> shard_id)
{
  return gc->list(index, marker, max, expired_only, result, truncated, processing_queue, shard_id);
}

int RGWRados::process_gc(bool expired_only, optional_yield y, std::optional<int> shard_id)
{
  return gc->process(expired_only, y, shard_id);
}

int RGWRados::process_lc(const std::unique_ptr<rgw::sal::Bucket>& optional_bucket)
{
  RGWLC lc;
  lc.initialize(cct, this->driver);
  RGWLC::LCWorker worker(&lc, cct, &lc, 0);
  auto ret = lc.process(&worker, optional_bucket, true /* once */);
  lc.stop_processor(); // sets down_flag, but returns immediately
  return ret;
}

bool RGWRados::process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y)
{
  return obj_expirer->inspect_all_shards(dpp, utime_t(), ceph_clock_now(), y);
}

int RGWRados::cls_obj_prepare_op(
  const DoutPrefixProvider *dpp, BucketShard& bs, RGWModifyOp op,
  string& tag, rgw_obj& obj, optional_yield y,
  const std::optional<rgw_cls_salad_source_identity>& salad_source,
  const std::optional<uint64_t> salad_catalog_generation,
  const std::optional<::rgw::multipart::listing_descriptor>& multipart,
  const int64_t source_pool, const std::string& source_namespace,
  const bool require_catalog_reply)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket-shard=" << bs << " obj=" << obj << " tag=" << tag << " op=" << op << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  ObjectWriteOperation o;
  o.assert_exists(); // bucket index shard must exist

  cls_rgw_obj_key key(obj.key.get_index_key_name(), obj.key.instance);
  cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
  cls_rgw_bucket_salad_catalog_guard(o, salad_catalog_generation);

  cls_rgw_bucket_prepare_op(
    o, op, tag, key, obj.key.get_loc(), salad_source, multipart, source_pool, source_namespace,
    require_catalog_reply);
  int ret = bs.bucket_obj.operate(dpp, std::move(o), y);
  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << ": ret=" << ret << dendl_bitx;
  return ret;
}

// bilog batch factory
RGWBILogUpdateBatch RGWRados::get_or_create_fifo_bilog_batch(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info)
{
  ceph_assert(!bucket_info.layout.logs.empty());
  const auto& log_layout = bucket_info.layout.logs.back();
  ceph_assert(log_layout.layout.type == rgw::BucketLogType::FIFO);

  auto neo = svc.bilog_rados->get_rados_neo();
  const auto key = std::make_pair(bucket_info.bucket.bucket_id, log_layout.gen);

  // cached path
  {
    std::shared_lock rl(fifo_bilog_cache_lock_);
    if (auto it = fifo_bilog_cache_.find(key); it != fifo_bilog_cache_.end()) {
      return RGWBILogUpdateBatch(dpp, neo, it->second);
    }
  }

  librados::IoCtx log_ioctx;
  int r = rgw_init_ioctx(dpp, get_rados_handle(),
                         svc.zone->get_zone_params().log_pool,
                         log_ioctx, true, false);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__
                      << ": failed to open log pool: " << cpp_strerror(r) << dendl;
    return RGWBILogUpdateBatch(dpp, neo, nullptr);
  }

  neorados::IOContext neo_loc(log_ioctx.get_id());
  const auto& fifo_layout = log_layout.layout.fifo;
  auto fifo = std::make_shared<RGWBILogFIFO>(
      neo, neo_loc,
      bucket_info.bucket.bucket_id,
      log_layout.gen,
      fifo_layout.num_shards);

  {
    std::unique_lock wl(fifo_bilog_cache_lock_);
    auto [it, inserted] = fifo_bilog_cache_.emplace(key, fifo);
    if (!inserted) { // check for racing insertion
      fifo = it->second;
    }
  }

  return RGWBILogUpdateBatch(dpp, neo, std::move(fifo));
}

template <class CLSRGWBucketModifyOpT>
int RGWRados::cls_obj_complete_op(const DoutPrefixProvider* dpp,
                                  const RGWBucketInfo& bucket_info,
                                  BucketShard& bs, const rgw_obj& obj, const string& tag,
                                  int64_t pool, uint64_t epoch,
                                  rgw_bucket_dir_entry& ent, RGWObjCategory category,
                                  list<rgw_obj_index_key>* remove_objs, uint16_t bilog_flags,
                                  optional_yield y, rgw_zone_set* _zones_trace,
                                  bool log_op,
                                  const rgw_cls_salad_outbox_entry* salad_outbox,
                                  std::optional<uint64_t> salad_catalog_generation,
                                  const bool wait_for_completion,
                                  const std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> multipart_reply,
                                  ceph::buffer::list *salad_reply)
{
  if (ent.multipart.has_value() != multipart_reply.has_value() ||
      (salad_reply && (!salad_outbox || multipart_reply))) {
    return -EINVAL;
  }
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx_c(bitx, cct, 10) << "ENTERING " << __func__ << ": bucket-shard=" << bs <<
    " obj=" << obj << " tag=" << tag <<
    ", remove_objs=" << (remove_objs ? *remove_objs : std::list<rgw_obj_index_key>()) <<
    ", log_op=" << log_op << dendl_bitx;
  ldout_bitx_c(bitx, cct, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  std::optional<rgw_bucket_dir_entry_meta> adjusted_meta;
  if (category != ent.meta.category) {
    adjusted_meta.emplace(ent.meta);
    adjusted_meta->category = category;
  }
  const auto& dir_meta = adjusted_meta ? *adjusted_meta : ent.meta;

  rgw_zone_set zones_trace;
  if (log_op && svc.zone->need_to_log_data()) {
    if (_zones_trace) {
      zones_trace = *_zones_trace;
    }
    zones_trace.insert(svc.zone->get_zone().id, bs.bucket.get_key());
  }

  rgw_bucket_entry_ver ver;
  ver.pool = pool;
  ver.epoch = epoch;
  cls_rgw_obj_key key(ent.key.name, ent.key.instance);

  return with_bilog<CLSRGWBucketModifyOpT>(
    dpp,
    [&](auto& op_issuer, auto& bilog_handler) {
      if constexpr (!std::is_same_v<std::remove_cvref_t<decltype(bilog_handler)>, BILogNopHandler>) {
        // Record the FIFO entry before the CLS op:
        rgw_bucket_dir_entry bilog_ent = ent;
        bilog_ent.ver = ver;
        bilog_handler.add_maybe_flush(complete_modify_op(op_issuer.op), bilog_ent, zones_trace);
        int flush_r = bilog_handler.flush(y);
        if (flush_r < 0) {
          ldout_bitx_c(bitx, cct, 0) << "ERROR: " << __func__
              << ": failed to flush bilog entry: " << cpp_strerror(flush_r) << dendl_bitx;
          return flush_r;
        }
      }

      ObjectWriteOperation o;
      o.assert_exists(); // bucket index shard must exist
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      cls_rgw_bucket_salad_catalog_guard(o, salad_catalog_generation);

      // op_issuer.log_op is true for InIndex (writes in-index bilog),
      // false for FIFO (suppressed — FIFO batch handles it above).
      ceph::buffer::list publication_bytes;
      const auto publication = multipart_reply
        ? std::optional {rgw_cls_multipart_publication {
            *ent.multipart, publication_bytes, ent.tag,
            op_issuer.op == CLS_RGW_OP_PUBLISH_FENCED && ent.multipart_source_namespace
              ? std::optional<std::string_view> {*ent.multipart_source_namespace} : std::nullopt}}
        : std::nullopt;
      op_issuer.complete_op(
        o, ver, dir_meta, remove_objs, obj.key.get_loc(), salad_outbox, publication, salad_reply);

      if (op_issuer.op != complete_modify_op(op_issuer.op) || multipart_reply || salad_reply ||
          wait_for_completion || salad_catalog_generation.has_value()) {
        const int ret = bs.bucket_obj.operate(
          dpp, std::move(o), y, multipart_reply || salad_reply ? librados::OPERATION_RETURNVEC : 0);
        ldout_bitx_c(bitx, cct, 10) << "EXITING " << __func__
                                    << ": ret=" << ret << dendl_bitx;

        // Decode catalog replies only after the caller records native acknowledgement:
        if (0 > ret || !multipart_reply) {
          return ret;
        }
        auto decoded = cls_rgw_decode_multipart_reply(ret, publication_bytes, ver);
        if (!decoded) {
          return decoded.error();
        }
        multipart_reply->get() = std::move(*decoded);
        return ret;
      }

      complete_op_data *arg;
      if (!index_completion_manager->create_completion(
            obj, op_issuer.op, tag, ver, key, dir_meta, remove_objs,
            op_issuer.log_op, bilog_flags, &zones_trace, salad_outbox,
            &arg)) {
        return -ESHUTDOWN;
      }

      librados::AioCompletion *completion = arg->rados_completion;
      int ret = bs.bucket_obj.aio_operate(arg->rados_completion, &o);
      completion->release();

      if (ret < 0) {
        // A failed submission does not invoke the completion callback:
        index_completion_manager->discard_completion(arg);
      }

      ldout_bitx_c(bitx, cct, 10) << "EXITING " << __func__ << ": ret=" << ret << dendl_bitx;
      return ret;
    },
    bucket_info,
    log_op,
    key, tag, &zones_trace, bilog_flags);
}

// Explicit instantiations for native completion and role-bound multipart operations.
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_RETIRE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL_RETIRE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_PUBLISH_FENCED>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_INITIALIZE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL_INITIALIZE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CREATE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL_CREATE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_DEL>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);

template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_OBSERVE>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, const string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool,
    const rgw_cls_salad_outbox_entry*, std::optional<uint64_t>, bool,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list*);

int RGWRados::cls_obj_complete_add(const DoutPrefixProvider* dpp,
                                   const RGWBucketInfo& bucket_info,
                                   BucketShard& bs, const rgw_obj& obj, string& tag,
                                   int64_t pool, uint64_t epoch,
                                   rgw_bucket_dir_entry& ent, RGWObjCategory category,
                                   list<rgw_obj_index_key>* remove_objs, uint16_t bilog_flags,
                                   optional_yield y, rgw_zone_set* zones_trace,
                                   bool log_op,
                                   const rgw_cls_salad_outbox_entry* salad_outbox,
                                   const std::optional<uint64_t>
                                     salad_catalog_generation,
                                   const bool wait_for_completion,
                                   const std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> multipart_reply,
                                   ceph::buffer::list *salad_reply)
{
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD>>(
    dpp, bucket_info, bs, obj, tag, pool, epoch,
    ent, category, remove_objs, bilog_flags, y, zones_trace, log_op,
    salad_outbox, salad_catalog_generation, wait_for_completion, multipart_reply, salad_reply);
}

int RGWRados::cls_obj_complete_del(const DoutPrefixProvider* dpp,
                                   const RGWBucketInfo& bucket_info,
                                   BucketShard& bs, string& tag,
                                   int64_t pool, uint64_t epoch,
                                   rgw_obj& obj,
                                   real_time& removed_mtime,
                                   list<rgw_obj_index_key>* remove_objs,
                                   uint16_t bilog_flags, optional_yield y,
                                   rgw_zone_set* zones_trace,
                                   bool log_op,
                                   const rgw_cls_salad_outbox_entry* salad_outbox,
                                   std::optional<uint64_t>
                                     salad_catalog_generation,
                                   const bool wait_for_completion,
                                   ceph::buffer::list *salad_reply)
{
  rgw_bucket_dir_entry ent;
  ent.meta.mtime = removed_mtime;
  obj.key.get_index_key(&ent.key);
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_DEL>>(
    dpp, bucket_info, bs, obj, tag, pool, epoch,
    ent, RGWObjCategory::None, remove_objs, bilog_flags, y, zones_trace,
    log_op, salad_outbox, salad_catalog_generation, wait_for_completion, std::nullopt, salad_reply);
}

int RGWRados::cls_obj_complete_cancel(const DoutPrefixProvider* dpp,
                                      const RGWBucketInfo& bucket_info,
                                      BucketShard& bs, string& tag, rgw_obj& obj,
                                      list<rgw_obj_index_key>* remove_objs,
                                      uint16_t bilog_flags, optional_yield y,
                                      rgw_zone_set* zones_trace, bool log_op,
                                      std::optional<uint64_t>
                                        salad_catalog_generation,
                                      const bool wait_for_completion)
{
  rgw_bucket_dir_entry ent;
  obj.key.get_index_key(&ent.key);
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL>>(
    dpp, bucket_info, bs, obj, tag,
    -1 /* pool id */, 0, ent,
    RGWObjCategory::None, remove_objs, bilog_flags, y, zones_trace, log_op,
    nullptr, salad_catalog_generation, wait_for_completion);
}


int RGWRados::cls_obj_cancel_multipart_observer(
  const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
  BucketShard& shard, const std::string& tag, const rgw_obj& obj,
  const optional_yield y, const std::optional<uint64_t> salad_catalog_generation)
{
  rgw_bucket_dir_entry entry;
  obj.key.get_index_key(&entry.key);
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_OBSERVE>>(
    dpp, bucket_info, shard, obj, tag, -1, 0, entry,
    RGWObjCategory::None, nullptr, 0, y, nullptr, false,
    nullptr, salad_catalog_generation, true);
}

// returns 0 if there is an error in calculation
uint32_t RGWRados::calc_ordered_bucket_list_per_shard(uint32_t num_entries,
						      uint32_t num_shards)
{
  if (num_shards == 0) {
    // we'll get a floating point exception since we divide by
    // num_shards
    return 0;
  }

  // We want to minimize the chances that when num_shards >>
  // num_entries that we return much fewer than num_entries to the
  // client. Given all the overhead of making a cls call to the osd,
  // returning a few entries is not much more work than returning one
  // entry. This minimum might be better tuned based on future
  // experiments where num_shards >> num_entries. (Note: ">>" should
  // be interpreted as "much greater than".)
  constexpr uint32_t min_read = 8;

  // The following is based on _"Balls into Bins" -- A Simple and
  // Tight Analysis_ by Raab and Steger. We add 1 as a way to handle
  // cases when num_shards >> num_entries (it almost serves as a
  // ceiling calculation). We also assume alpha is 1.0 and extract it
  // from the calculation. Future work could involve memoizing some of
  // the transcendental functions to minimize repeatedly re-calling
  // them with the same parameters, which we expect to be the case the
  // majority of the time.
  uint32_t calc_read =
    1 +
    static_cast<uint32_t>((num_entries / num_shards) +
			  sqrt((2 * num_entries) *
			       log(num_shards) / num_shards));

  return std::max(min_read, calc_read);
}


int RGWRados::cls_bucket_list_ordered(const DoutPrefixProvider *dpp,
                                      RGWBucketInfo& bucket_info,
                                      const rgw::bucket_index_layout_generation& idx_layout,
                                      const int shard_id,
				      const rgw_obj_index_key& start_after,
				      const std::string& prefix,
				      const std::string& delimiter,
				      const uint32_t num_entries,
				      const bool list_versions,
				      const uint16_t expansion_factor,
				      ent_map_t& m,
				      bool* is_truncated,
				      bool* cls_filtered,
				      rgw_obj_index_key* last_entry,
                                      optional_yield y,
				      RGWBucketListNameFilter force_check_filter,
                                      std::optional<uint64_t> salad_catalog_generation)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  bool salad_catalog_bound = salad_catalog_generation.has_value();

  /* expansion_factor allows the number of entries to read to grow
   * exponentially; this is used when earlier reads are producing too
   * few results, perhaps due to filtering or to a series of
   * namespaced entries */

  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": " << bucket_info.bucket <<
    " start_after=\"" << start_after.to_string() <<
    "\", prefix=\"" << prefix <<
    ", delimiter=\"" << delimiter <<
    "\", shard_id=" << shard_id <<
    "\", num_entries=" << num_entries <<
    ", shard_id=" << shard_id <<
    ", list_versions=" << list_versions <<
    ", expansion_factor=" << expansion_factor <<
    ", force_check_filter is " <<
    (force_check_filter ? "set" : "unset") << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  m.clear();

  librados::IoCtx index_pool;
  // key   - oid (for different shards if there is any)
  // value - list result for the corresponding oid (shard), it is filled by
  //         the AIO callback
  std::map<int, std::string> shard_oids;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout,
					  &index_pool, &shard_oids,
					  nullptr);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      ": open_bucket_index for " << bucket_info.bucket << " failed" << dendl;
    return r;
  }

  const uint32_t shard_count = shard_oids.size();
  if (shard_count == 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": the bucket index shard count appears to be 0, "
      "which is an illegal value" << dendl;
    return -ERR_INVALID_BUCKET_STATE;
  }

  uint32_t num_entries_per_shard;
  if (expansion_factor == 0) {
    num_entries_per_shard =
      calc_ordered_bucket_list_per_shard(num_entries, shard_count);
  } else if (expansion_factor <= 11) {
    // we'll max out the exponential multiplication factor at 1024 (2<<10)
    num_entries_per_shard =
      std::min(num_entries,
	       (uint32_t(1 << (expansion_factor - 1)) *
		calc_ordered_bucket_list_per_shard(num_entries, shard_count)));
  } else {
    num_entries_per_shard = num_entries;
  }

  if (num_entries_per_shard == 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": unable to calculate the number of entries to read from each "
      "bucket index shard" << dendl;
    return -ERR_INVALID_BUCKET_STATE;
  }

  ldpp_dout(dpp, 10) << __func__ <<
    ": request from each of " << shard_count <<
    " shard(s) for " << num_entries_per_shard << " entries to get " <<
    num_entries << " total entries" << dendl;

  auto& ioctx = index_pool;

  // XXX: check_disk_state() relies on ioctx.get_last_version() but that
  // returns 0 because CLSRGWIssueBucketList doesn't make any synchonous calls
  rgw_bucket_entry_ver index_ver;
  index_ver.pool = ioctx.get_id();

  std::map<int, rgw_cls_list_ret> shard_list_results;
  cls_rgw_obj_key start_after_key(start_after.name, start_after.instance);
  r = svc.bi_rados->list_objects(dpp, y, ioctx, shard_oids, start_after_key,
                                 prefix, delimiter, num_entries_per_shard,
                                 list_versions, shard_list_results,
                                 salad_catalog_generation);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      ": CLSRGWIssueBucketList for " << bucket_info.bucket <<
      " failed" << dendl;
    return r;
  }

  // to manage the iterators through each shard's list results
  struct ShardTracker {
    const size_t shard_idx;
    rgw_cls_list_ret& result;
    const std::string& oid_name;
    RGWRados::ent_map_t::iterator cursor;
    RGWRados::ent_map_t::iterator end;

    // manages an iterator through a shard and provides other
    // accessors
    ShardTracker(size_t _shard_idx,
		 rgw_cls_list_ret& _result,
		 const std::string& _oid_name):
      shard_idx(_shard_idx),
      result(_result),
      oid_name(_oid_name),
      cursor(_result.dir.m.begin()),
      end(_result.dir.m.end())
    {}

    inline const std::string& entry_name() const {
      return cursor->first;
    }
    rgw_bucket_dir_entry& dir_entry() const {
      return cursor->second;
    }
    inline bool is_truncated() const {
      return result.is_truncated;
    }
    inline ShardTracker& advance() {
      ++cursor;
      // return a self-reference to allow for chaining of calls, such
      // as x.advance().at_end()
      return *this;
    }
    inline bool at_end() const {
      return cursor == end;
    }
  }; // ShardTracker

  // one tracker per shard requested (may not be all shards)
  std::vector<ShardTracker> results_trackers;
  results_trackers.reserve(shard_list_results.size());
  std::size_t available_entries = 0;
  for (auto& r : shard_list_results) {
    results_trackers.emplace_back(r.first, r.second, shard_oids[r.first]);
    available_entries += std::min<std::size_t>(num_entries - available_entries, r.second.dir.m.size());

    // if any *one* shard's result is truncated, the entire result is
    // truncated
    *is_truncated = *is_truncated || r.second.is_truncated;

    // unless *all* are shards are cls_filtered, the entire result is
    // not filtered
    *cls_filtered = *cls_filtered && r.second.cls_filtered;
  }
  m.reserve(available_entries);

  // Borrow immutable shard-map keys; mapped rows are moved during the merge.
  // Tickets preserve the multimap's enqueue order for equal keys:
  struct Candidate final
  {
    std::string_view name;

    std::size_t tracker_idx;

    std::uint64_t ticket;
  };
  namespace datum = ceph::salad::datum;
  const auto later = datum::order_by(
    datum::descending(&Candidate::name), datum::descending(&Candidate::ticket));
  std::vector<Candidate> candidates;
  if (0 != available_entries) {
    candidates.reserve(results_trackers.size());
  }
  std::uint64_t next_ticket = 0;
  for (const auto& [idx, tracker] : std::views::enumerate(results_trackers)) {
    if (!tracker.at_end()) {
      candidates.push_back({tracker.entry_name(), static_cast<std::size_t>(idx), next_ticket++});
    }
  }
  std::ranges::make_heap(candidates, later);

  std::vector<size_t> vidx;
  vidx.reserve(shard_list_results.size());

  rgw_bucket_dir_entry*
    last_entry_visited = nullptr; // to set last_entry (marker)
  std::map<std::string, bufferlist> updates;
  uint32_t count = 0;
  while (count < num_entries && !candidates.empty()) {
    r = 0;
    // Tracker positions need not match shard numbers in a partial shard request:
    auto& tracker = results_trackers.at(candidates.front().tracker_idx);

    const std::string& name = tracker.entry_name();
    rgw_bucket_dir_entry& dirent = tracker.dir_entry();

    ldpp_dout(dpp, 20) << __func__ << ": currently processing " <<
      dirent.key << " from shard " << tracker.shard_idx << dendl;

    const bool force_check =
      force_check_filter && force_check_filter(dirent.key.name);

    if ((!dirent.exists &&
	 !dirent.is_delete_marker() &&
	 !dirent.is_common_prefix()) ||
        !dirent.pending_map.empty() ||
        force_check) {
      r = ensure_salad_catalog_generation(
        dpp, y, *get_rados_handle(), *svc.zone, bucket_info,
        salad_catalog_bound, salad_catalog_generation);
      if (r < 0) {
        return r;
      }

      /* there are uncommitted ops. We need to check the current
       * state, and if the tags are old we need to do clean-up as
       * well. */
      ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
	" calling check_disk_state bucket=" << bucket_info.bucket <<
	" entry=" << dirent.key << dendl_bitx;
      r = check_disk_state(dpp, bucket_info, index_ver, dirent, dirent,
			   updates[tracker.oid_name], y, true,
                           salad_catalog_generation);
      if (r < 0 && r != -ENOENT) {
	ldpp_dout(dpp, 0) << __func__ <<
	  ": check_disk_state for \"" << dirent.key <<
	  "\" failed with r=" << r << dendl;
	return r;
      }
    } else {
      r = 0;
    }

    // at this point either r >= 0 or r == -ENOENT
    if (r >= 0) { // i.e., if r != -ENOENT
      ldpp_dout(dpp, 10) << __func__ << ": got " <<
	dirent.key << dendl;

      auto [it, inserted] = m.insert_or_assign(name, std::move(dirent));
      last_entry_visited = &it->second;
      if (inserted) {
	++count;
      } else {
	ldpp_dout(dpp, 0) << "WARNING: " << __func__ <<
	  " reassigned map value at \"" << name <<
	  "\", which should not happen" << dendl;
      }
    } else {
      ldpp_dout(dpp, 10) << __func__ << ": skipping " <<
	dirent.key.name << "[" << dirent.key.instance << "]" << dendl;
      last_entry_visited = &tracker.dir_entry();
    }

    // Remove every equal head in enqueue order before advancing any shard:
    vidx.clear();
    bool need_to_stop = false;
    while (!candidates.empty() && candidates.front().name == name) {
      std::ranges::pop_heap(candidates, later);
      vidx.push_back(candidates.back().tracker_idx);
      candidates.pop_back();
    }
    for (auto idx : vidx) {
      auto& tracker_match = results_trackers.at(idx);
      tracker_match.advance();
      if (!tracker_match.at_end()) {
        candidates.push_back({tracker_match.entry_name(), idx, next_ticket++});
        std::ranges::push_heap(candidates, later);
      }
      if (tracker_match.at_end() && tracker_match.is_truncated()) {
        need_to_stop = true;
        break;
      }
    }
    if (need_to_stop) {
      // once we exhaust one shard that is truncated, we need to stop,
      // as we cannot be certain that one of the next entries needs to
      // come from that shard; S3 and swift protocols allow returning
      // fewer than what was requested
      ldpp_dout(dpp, 10) << __func__ <<
	": stopped accumulating results at count=" << count <<
	", dirent=\"" << last_entry_visited->key <<
	"\", because its shard is truncated and exhausted" << dendl;
      break;
    }
  } // while we haven't provided requested # of result entries

  // suggest updates if there are any
  for (auto& miter : updates) {
    if (miter.second.length()) {
      ObjectWriteOperation o;
      o.assert_exists();
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      cls_rgw_bucket_salad_catalog_guard(o, salad_catalog_generation);

      if (salad_metadata_journal_enabled()) {
        cls_rgw_bucket_salad_source_invalidate(
          o, "opportunistic bucket-index repair");
      }
      cls_rgw_suggest_changes(o, miter.second);
      // we don't care if we lose suggested updates, send them off blindly
      AioCompletion *c =
	librados::Rados::aio_create_completion(nullptr, nullptr);

      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
	": doing dir_suggest on " << miter.first << dendl_bitx;
      ioctx.aio_operate(miter.first, c, &o);
      c->release();
    }
  } // updates loop

  // determine truncation by checking if all the returned entries are
  // consumed or not
  *is_truncated = false;
  for (const auto& t : results_trackers) {
    if (!t.at_end() || t.is_truncated()) {
      *is_truncated = true;
      break;
    }
  }

  ldpp_dout(dpp, 20) << __func__ <<
    ": returning, count=" << count << ", is_truncated=" << *is_truncated <<
    dendl;

  if (*is_truncated && count < num_entries) {
    ldpp_dout(dpp, 10) << __func__ <<
      ": requested " << num_entries << " entries but returning " <<
      count << ", which is truncated" << dendl;
  }

  if (last_entry_visited != nullptr && last_entry) {
    *last_entry = last_entry_visited->key;
    ldpp_dout(dpp, 20) << __func__ <<
      ": returning, last_entry=" << *last_entry << dendl;
  } else {
    ldpp_dout(dpp, 20) << __func__ <<
      ": returning, last_entry NOT SET" << dendl;
  }

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::cls_bucket_list_ordered


// A helper function to retrieve the hash source from an incomplete
// multipart entry by removing everything from the second to last
// period on.
static int parse_index_hash_source(const std::string& oid_wo_ns, std::string *index_hash_source) {
  std::size_t found = oid_wo_ns.rfind('.');
  if (found == std::string::npos || found < 1) {
    return -EINVAL;
  }
  found = oid_wo_ns.rfind('.', found - 1);
  if (found == std::string::npos || found < 1) {
    return -EINVAL;
  }
  *index_hash_source = oid_wo_ns.substr(0, found);
  return 0;
}


int RGWRados::cls_bucket_list_unordered(const DoutPrefixProvider *dpp,
                                        RGWBucketInfo& bucket_info,
                                        const rgw::bucket_index_layout_generation& idx_layout,
                                        int shard_id,
					const rgw_obj_index_key& start_after,
					const std::string& prefix,
					uint32_t num_entries,
					bool list_versions,
					std::vector<rgw_bucket_dir_entry>& ent_list,
					bool *is_truncated,
					rgw_obj_index_key *last_entry,
                                        optional_yield y,
					RGWBucketListNameFilter force_check_filter,
                                        std::optional<uint64_t>
                                          salad_catalog_generation) {
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  bool salad_catalog_bound = salad_catalog_generation.has_value();

  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": " << bucket_info.bucket <<
    " start_after=\"" << start_after <<
    "\", prefix=\"" << prefix <<
    "\", shard_id=" << shard_id <<
    "\", num_entries=" << num_entries <<
    ", list_versions=" << list_versions <<
    (force_check_filter ? "set" : "unset") << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  ent_list.clear();

  *is_truncated = false;
  librados::IoCtx index_pool;

  std::map<int, std::string> oids;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout, &index_pool, &oids, nullptr);
  if (r < 0) {
    return r;
  }

  auto& ioctx = index_pool;

  const uint32_t num_shards = oids.size();

  rgw_obj_index_key marker = start_after;
  uint32_t current_shard;
  if (shard_id >= 0) {
    current_shard = shard_id;
  } else if (start_after.empty()) {
    current_shard = 0u;
  } else {
    // at this point we have a marker (start_after) that has something
    // in it, so we need to get to the bucket shard index, so we can
    // start reading from there


    // now convert the key (oid) to an rgw_obj_key since that will
    // separate out the namespace, name, and instance
    rgw_obj_key obj_key;
    bool parsed = rgw_obj_key::parse_raw_oid(start_after.name, &obj_key);
    if (!parsed) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" received an invalid start marker: \"" << start_after << "\"" <<
	dendl;
      return -EINVAL;
    } else if (obj_key.name.empty()) {
      // if the name is empty that means the object name came in with
      // a namespace only, and therefore we need to start our scan at
      // the first bucket index shard
      current_shard = 0u;
    } else {
      // so now we have the key used to compute the bucket index shard
      // and can extract the specific shard from it
      if (obj_key.ns == RGW_OBJ_NS_MULTIPART) {
        // Use obj_key.ns == RGW_OBJ_NS_MULTIPART instead of
        // the implementation relying on MultipartMetaFilter
        // because MultipartMetaFilter only checks .meta suffix, which may
        // exclude data multiparts but include some regular objects with .meta suffix
        // by mistake.
        string index_hash_source;
        r = parse_index_hash_source(obj_key.name, &index_hash_source);
        if (r < 0) {
	  ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	    " parse_index_hash_source unable to parse \"" << obj_key.name <<
	    "\", r=" << r << dendl;
          return r;
        }
        current_shard = svc.bi_rados->bucket_shard_index(index_hash_source, num_shards);
      } else {
        current_shard = svc.bi_rados->bucket_shard_index(obj_key.name, num_shards);
      }
    }
  }

  rgw_bucket_entry_ver index_ver;
  index_ver.pool = ioctx.get_id();

  uint32_t count = 0u;
  std::map<std::string, bufferlist> updates;
  rgw_obj_index_key last_added_entry;

  while (count <= num_entries &&
	 ((shard_id >= 0 && current_shard == uint32_t(shard_id)) ||
	  current_shard < num_shards)) {
    const std::string& oid = oids[current_shard];
    rgw_cls_list_ret result;

    librados::ObjectReadOperation op;
    const std::string empty_delimiter;

    // Keep the previous marker to detect real progress
    const auto prev_marker = marker;

    cls_rgw_bucket_list_op(op, marker, prefix, empty_delimiter,
			   num_entries,
                           list_versions, &result);
    r = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y, 0, nullptr, &index_ver.epoch);
    if (r == RGWBIAdvanceAndRetryError) {
      // CLS could not return any visible entries in this round,
      // but it advanced the marker; retry with the new marker.

      // Copy marker from cls type into rgw index key (avoid type-mismatch assignment)
      marker.name = result.marker.name;
      marker.instance = result.marker.instance;

      // AdvanceAndRetry expected the marker to advance; no progress observed. Return -EIO.
      if (prev_marker == marker) {
        ldpp_dout(dpp, 0)
          << "ERROR: " << __func__
          << ": RGW_UNORDERED_LIST_NO_MARKER_PROGRESS_ON_ADVANCE_AND_RETRY"
          << " oid=" << oid
          << " prev_marker=" << prev_marker
          << " marker=" << marker
          << dendl;
        return -EIO;
      }

      ldpp_dout(dpp, 10)
        << __func__
        << ": RGWBIAdvanceAndRetryError"
        << " on oid=" << oid
        << "; prev_marker=" << prev_marker
        << " -> marker=" << marker
        << "; advancing marker and retrying"
        << dendl;
      continue;
    }
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": error in rgw_rados_operate (bucket list op), r=" << r << dendl;
      return r;
    }

    for (auto& entry : result.dir.m) {
      rgw_bucket_dir_entry& dirent = entry.second;

      bool force_check = force_check_filter &&
	force_check_filter(dirent.key.name);
      if ((!dirent.exists && !dirent.is_delete_marker()) ||
	  !dirent.pending_map.empty() ||
	  force_check) {
	r = ensure_salad_catalog_generation(
          dpp, y, *get_rados_handle(), *svc.zone, bucket_info,
          salad_catalog_bound, salad_catalog_generation);
	if (r < 0) {
	  return r;
	}

	/* there are uncommitted ops. We need to check the current state,
	 * and if the tags are old we need to do cleanup as well. */
	ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
	  ": calling check_disk_state bucket=" << bucket_info.bucket <<
	  " entry=" << dirent.key << dendl_bitx;
	r = check_disk_state(
          dpp, bucket_info, index_ver, dirent, dirent, updates[oid], y,
          true, salad_catalog_generation);
	if (r < 0 && r != -ENOENT) {
	  ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	    ": error in check_disk_state, r=" << r << dendl;
	  return r;
	}
      } else {
        r = 0;
      }

      // at this point either r >= 0 or r == -ENOENT
      if (r >= 0) { // i.e., if r != -ENOENT
	ldpp_dout(dpp, 10) << __func__ << ": got " <<
	  dirent.key << dendl;

	if (count < num_entries) {
	  marker = last_added_entry = dirent.key; // double assign
	  ent_list.emplace_back(std::move(dirent));
	  ++count;
	} else {
	  *is_truncated = true;
	  ldpp_dout(dpp, 10) << "INFO: " << __func__ <<
	    ": reached max entries (" << num_entries << ") to return at \"" <<
	    dirent.key << "\"" << dendl;
	  goto check_updates;
	}
      } else { // r == -ENOENT
	// in the case of -ENOENT, make sure we're advancing marker
	// for possible next call to CLSRGWIssueBucketList
	marker = dirent.key;
      }
    } // entry for loop

    if (!result.is_truncated) {
      // if we reached the end of the shard read next shard
      ++current_shard;
      marker = rgw_obj_index_key();
    }
  } // shard loop

check_updates:

  // suggest updates if there is any
  std::map<std::string, bufferlist>::iterator miter = updates.begin();
  for (; miter != updates.end(); ++miter) {
    if (miter->second.length()) {
      ObjectWriteOperation o;
      o.assert_exists();
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      cls_rgw_bucket_salad_catalog_guard(o, salad_catalog_generation);

      if (salad_metadata_journal_enabled()) {
        cls_rgw_bucket_salad_source_invalidate(
          o, "opportunistic bucket-index repair");
      }
      cls_rgw_suggest_changes(o, miter->second);
      // we don't care if we lose suggested updates, send them off blindly
      AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);

      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
	" doing dir_suggest on " << miter->first << dendl_bitx;
      ioctx.aio_operate(miter->first, c, &o);
      c->release();
    }
  }

  if (last_entry && !ent_list.empty()) {
    *last_entry = last_added_entry;
  }

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::cls_bucket_list_unordered


int RGWRados::cls_obj_usage_log_add(const DoutPrefixProvider *dpp, const string& oid,
				    rgw_usage_log_info& info, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  ObjectWriteOperation op;
  cls_rgw_usage_log_add(op, info);

  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  return r;
}

int RGWRados::cls_obj_usage_log_read(const DoutPrefixProvider *dpp, const string& oid, const string& user, const string& bucket,
                                     uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
                                     string& read_iter, map<rgw_user_bucket, rgw_usage_log_entry>& usage,
				     bool *is_truncated)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  *is_truncated = false;

  r = cls_rgw_usage_log_read(ref.ioctx, ref.obj.oid, user, bucket, start_epoch, end_epoch,
			     max_entries, read_iter, usage, is_truncated);

  return r;
}

static int cls_rgw_usage_log_trim_repeat(const DoutPrefixProvider *dpp, rgw_rados_ref ref, const string& user, const string& bucket, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  bool done = false;
  do {
    librados::ObjectWriteOperation op;
    cls_rgw_usage_log_trim(op, user, bucket, start_epoch, end_epoch);
    int r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
    if (r == -ENODATA)
      done = true;
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

int RGWRados::cls_obj_usage_log_trim(const DoutPrefixProvider *dpp, const string& oid, const string& user, const string& bucket,
                                    uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  r = cls_rgw_usage_log_trim_repeat(dpp, ref, user, bucket, start_epoch, end_epoch, y);
  return r;
}

int RGWRados::cls_obj_usage_log_clear(const DoutPrefixProvider *dpp, string& oid, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }
  librados::ObjectWriteOperation op;
  cls_rgw_usage_log_clear(op);
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  return r;
}


// note: this removes entries from the rados bucket index objects
// without going through CLS; this is known to be called from
// "radosgw-admin unlink" and "radosgw-admin bucket check --fix"
int RGWRados::remove_objs_from_index(const DoutPrefixProvider *dpp,
				     RGWBucketInfo& bucket_info,
				     const std::list<rgw_obj_index_key>& entry_key_list)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket=" << bucket_info.bucket <<
    " entry_key_list.size()=" << entry_key_list.size() << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  const auto& current_index = bucket_info.get_current_index();
  if (is_layout_indexless(current_index)) {
    return -EINVAL;
  }
  const uint32_t num_shards = current_index.layout.normal.num_shards;

  std::optional<std::uint64_t> catalog_generation;
  const auto generation_result = capture_salad_catalog_generation(
    dpp, null_yield, *get_rados_handle(), *svc.zone, bucket_info.bucket,
    bucket_info.salad_catalog_enrolled(), catalog_generation);
  if (generation_result < 0) {
    return generation_result;
  }

  librados::IoCtx index_pool;
  std::map<int, std::string> index_oids;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, std::nullopt,
					  bucket_info.layout.current_index,
					  &index_pool, &index_oids, nullptr);
  if (r < 0) {
    ldout_bitx(bitx, dpp, 0) << "ERROR: " << __func__ <<
      " open_bucket_index returned " << r << dendl_bitx;
    return r;
  }

  // split up removals by shard
  std::map<int, std::set<std::string>> sharded_removals;
  for (const auto& entry_key : entry_key_list) {
    const rgw_obj_key obj_key(entry_key);
    const uint32_t shard = [&obj_key, num_shards]() -> uint32_t {
      int32_t temp = RGWSI_BucketIndex_RADOS::bucket_shard_index(obj_key, num_shards);
      return (-1 == temp) ? 0 : (uint32_t) temp;
    }();


    // entry_key already combines namespace and name, so we first have
    // to break that apart before we can then combine with instance
    std::string name;
    std::string ns; // namespace
    rgw_obj_key::parse_index_key(entry_key.name, &name, &ns);
    rgw_obj_key full_key(name, entry_key.instance, ns);
    std::string combined_key = full_key.get_oid();

    sharded_removals[shard].insert(combined_key);

    ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
      ": removal from bucket index, bucket=" << bucket_info.bucket <<
      " key=" << combined_key << " designated for shard " << shard <<
      dendl_bitx;
  }

  for (const auto& removals : sharded_removals) {
    const int shard = removals.first;
    const std::string& oid = index_oids[shard];

    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
      ": removal from bucket index, bucket=" << bucket_info.bucket <<
      ", shard=" << shard << ", oid=" << oid << ", num_keys=" <<
      removals.second.size() << dendl_bitx;

    librados::ObjectWriteOperation operation;
    cls_rgw_bucket_salad_catalog_guard(operation, catalog_generation);

    if (salad_metadata_journal_enabled()) {
      cls_rgw_bucket_salad_source_invalidate(
        operation, "direct bucket-index key removal");
    }
    operation.omap_rm_keys(removals.second);
    r = index_pool.operate(oid, &operation);
    if (r < 0) {
      ldout_bitx(bitx, dpp, 0) << "ERROR: " << __func__ <<
	": omap_rm_keys returned ret=" << r <<
	dendl_bitx;
      return r;
    }
  }

  ldout_bitx(bitx, dpp, 5) <<
    "EXITING " << __func__ << " and returning " << r << dendl_bitx;

  return r;
}

int RGWRados::check_disk_state(const DoutPrefixProvider *dpp,
                               RGWBucketInfo& bucket_info,
                               const rgw_bucket_entry_ver& index_ver,
                               rgw_bucket_dir_entry& list_state,
                               rgw_bucket_dir_entry& object,
                               bufferlist& suggested_updates,
                               optional_yield y,
                               bool log_op,
                               std::optional<uint64_t>
                                 salad_catalog_generation)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket=" <<
    bucket_info.bucket << " dir_entry=" << list_state.key << dendl_bitx;

  // for InIndex buckets, CLS writes the bilog entry when
  // processing the suggestion (CEPH_RGW_DIR_SUGGEST_LOG_OP flag).
  // for FIFO buckets we suppress that flag and write the entry ourselves.
  const bool is_inindex =
    bucket_info.layout.logs.empty() ||
    bucket_info.layout.logs.back().layout.type != rgw::BucketLogType::FIFO;
  uint8_t suggest_flag = (is_inindex && svc.zone->need_to_log_data() ? CEPH_RGW_DIR_SUGGEST_LOG_OP : 0);

  std::string loc;

  rgw_obj obj(bucket_info.bucket, list_state.key);

  string temp_key;
  if (MultipartMetaFilter(list_state.key.name, temp_key)) {
    obj.in_extra_data = true;
  }

  string oid;
  get_obj_bucket_and_oid_loc(obj, oid, loc);

  if (loc != list_state.locator) {
    ldpp_dout(dpp, 0) << "WARNING: generated locator (" << loc << ") is different from listed locator (" << list_state.locator << ")" << dendl;
  }

  RGWObjState *astate = NULL;
  RGWObjManifest *manifest = nullptr;
  RGWObjectCtx octx(this->driver);
  int r = get_obj_state(dpp, &octx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0)
    return r;

  if (RGW_OBJ_NS_MULTIPART == obj.key.ns && obj.key.name.ends_with(".meta") &&
      astate->attrset.contains(::rgw::multipart::metadata_reservation_attribute)) {
    return astate->size ? -EIO : -ENOENT;
  }

  list_state.pending_map.clear(); // we don't need this and it inflates size
  if (!list_state.is_delete_marker() && !astate->exists) {
    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": disk state exists" << dendl_bitx;
      /* object doesn't exist right now -- hopefully because it's
       * marked as !exists and got deleted */
    if (list_state.exists) {
      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": index list state exists" << dendl_bitx;
      /* FIXME: what should happen now? Work out if there are any
       * non-bad ways this could happen (there probably are, but annoying
       * to handle!) */
    }

    // encode a suggested removal of that key
    list_state.ver = index_ver;
    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": encoding remove of " << list_state.key << " on suggested_updates" << dendl_bitx;
    cls_rgw_encode_suggestion(CEPH_RGW_REMOVE | suggest_flag, list_state, suggested_updates);
    // FIFO: write the DEL bilog entry from the client side (CLS won't do it).
    with_bilog<void>(dpp, [&](auto& bilog_handler) {
      bilog_handler.add_maybe_flush(CLS_RGW_OP_DEL, list_state, rgw_zone_set{});
      int r = bilog_handler.flush(y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__
                          << ": failed to flush DEL bilog entry for "
                          << list_state.key << ": " << cpp_strerror(r) << dendl;
        // continue: the index correction is more important than the bilog entry
      }
    }, bucket_info, log_op);
    return -ENOENT;
  }

  string etag;
  string content_type;
  string storage_class;
  ACLOwner owner;
  bool appendable = false;

  object.meta.size = astate->size;
  object.meta.accounted_size = astate->accounted_size;
  object.meta.mtime = astate->mtime;

  map<string, bufferlist>::iterator iter = astate->attrset.find(RGW_ATTR_ETAG);
  if (iter != astate->attrset.end()) {
    etag = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_CONTENT_TYPE);
  if (iter != astate->attrset.end()) {
    content_type = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_STORAGE_CLASS);
  if (iter != astate->attrset.end()) {
    storage_class = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_ACL);
  if (iter != astate->attrset.end()) {
    r = decode_policy(dpp, iter->second, &owner);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "WARNING: could not decode policy for object: " << obj << dendl;
    }
  }
  iter = astate->attrset.find(RGW_ATTR_APPEND_PART_NUM);
  if (iter != astate->attrset.end()) {
    appendable = true;
  }

  if (manifest) {
    RGWObjManifest::obj_iterator miter;
    for (miter = manifest->obj_begin(dpp); miter != manifest->obj_end(dpp); ++miter) {
      const rgw_raw_obj& raw_loc = miter.get_location().get_raw_obj(this);
      rgw_obj loc;
      RGWSI_Tier_RADOS::raw_obj_to_obj(manifest->get_obj().bucket, raw_loc, &loc);

      if (loc.key.ns == RGW_OBJ_NS_MULTIPART) {
	ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << " removing manifest part from index loc=" << loc << dendl_bitx;
	r = delete_obj_index(loc, astate->mtime, dpp, y,
                             salad_catalog_generation);
	if (r < 0) {
	  ldout_bitx(bitx, dpp, 0) <<
	    "WARNING: " << __func__ << ": delete_obj_index returned r=" << r << dendl_bitx;
	}
      }
    }
  }

  object.meta.etag = etag;
  object.meta.content_type = content_type;
  object.meta.storage_class = storage_class;
  object.meta.owner = to_string(owner.id);
  object.meta.owner_display_name = owner.display_name;
  object.meta.appendable = appendable;

  // encode suggested updates

  list_state.meta.size = object.meta.size;
  list_state.meta.accounted_size = object.meta.accounted_size;
  list_state.meta.mtime = object.meta.mtime;
  // Preserve the cloud-tiered category when reconciling the index entry from
  // the head object.
  list_state.meta.category = (manifest && manifest->is_tier_type_s3()) ?
			     RGWObjCategory::CloudTiered : main_category;
  list_state.meta.etag = etag;
  list_state.meta.appendable = appendable;
  list_state.meta.content_type = content_type;
  list_state.meta.storage_class = storage_class;

  librados::IoCtx head_obj_ctx; // initialize to data pool so we can get pool id
  r = get_obj_head_ioctx(dpp, bucket_info, obj, &head_obj_ctx);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      " WARNING: unable to find head object data pool for \"" <<
      obj << "\", not updating version pool/epoch" << dendl;
  } else {
    list_state.ver.pool = head_obj_ctx.get_id();
    list_state.ver.epoch = astate->epoch;
  }

  if (astate->obj_tag.length() > 0) {
    list_state.tag = astate->obj_tag.c_str();
  }

  list_state.meta.owner = to_string(owner.id);
  list_state.meta.owner_display_name = owner.display_name;

  list_state.exists = true;

  ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
    ": encoding update of " << list_state.key << " on suggested_updates" << dendl_bitx;
  cls_rgw_encode_suggestion(CEPH_RGW_UPDATE | suggest_flag, list_state, suggested_updates);
  // FIFO: write the ADD bilog entry from the client side (CLS won't do it).
  with_bilog<void>(dpp, [&](auto& bilog_handler) {
    bilog_handler.add_maybe_flush(CLS_RGW_OP_ADD, list_state, rgw_zone_set{});
    int r = bilog_handler.flush(y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__
                        << ": failed to flush ADD bilog entry for "
                        << list_state.key << ": " << cpp_strerror(r) << dendl;
      // continue: the index correction is more important than the bilog entry
    }
  }, bucket_info, log_op);

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::check_disk_state

int RGWRados::cls_bucket_head_async(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                    const rgw::bucket_index_layout_generation& idx_layout, int shard_id,
                                    boost::intrusive_ptr<RGWGetDirHeader_CB> cb, int *num_aio)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout, &index_pool, &bucket_objs, nullptr);
  if (r < 0)
    return r;

  for (auto& pair : bucket_objs) {
    r = cls_rgw_get_dir_header_async(index_pool, pair.second, cb);
    if (r < 0) {
      return r;
    }
    (*num_aio)++;
  }
  return 0;
}


// uses information that the store has easy access to transition to the shard calculatoin logic
void RGWRados::calculate_preferred_shards(const DoutPrefixProvider* dpp,
					  bool is_versioned,
					  const uint64_t num_objs,
					  const uint32_t num_source_shards,
					  const uint32_t min_layout_shards,
					  bool& need_resharding,
					  uint32_t* suggested_num_shards)
{
  const uint32_t max_dynamic_shards =
    uint32_t(cct->_conf.get_val<uint64_t>("rgw_max_dynamic_shards"));
  uint64_t max_objs_per_shard =
    cct->_conf.get_val<uint64_t>("rgw_max_objs_per_shard");

  if (is_versioned) {
    // Since each versioned bucket requires 4 entries for the first object
    // and 2 additional entries for each additional object, we want to
    // trigger resharding sooner.
    max_objs_per_shard /= 3;
  }

  // make sure it's at least 1, as in some testing scenarios it's artificially low
  constexpr uint64_t min_max_objs_per_shard = 1;
  max_objs_per_shard = std::max(min_max_objs_per_shard, max_objs_per_shard);

  const bool is_multisite = svc.zone->need_to_log_data();

  RGWBucketReshard::calculate_preferred_shards(dpp,
					       max_dynamic_shards,
					       min_layout_shards,
					       max_objs_per_shard,
					       is_multisite,
					       num_objs,
					       num_source_shards,
					       need_resharding,
					       suggested_num_shards);
}


// Check whether a bucket is a candidate for dynamic resharding and if
// so, add it to the reshard queue (log).
//
// We implement dynamic reshard reduction (where the number of shards
// can be reduced) in the following manner. In addition to the maximum
// number of desired entries per shard, we now set a minimum
int RGWRados::check_bucket_shards(const RGWBucketInfo& bucket_info,
				  uint64_t num_objs,
                                  const DoutPrefixProvider* dpp, optional_yield y)
{
  // The reshard queue resolves names through the S3 entrypoint namespace.
  if (bucket_info.is_vector()) {
    return 0;
  }
  if (! cct->_conf.get_val<bool>("rgw_dynamic_resharding")) {
    return 0;
  }

  if (! is_layout_reshardable(bucket_info.layout)) {
    return 0;
  }

  // TODO: consider per-bucket sync policy here?

  bool need_resharding = false;
  uint32_t suggested_num_shards = 0;
  const bool is_versioned = bucket_info.versioned();
  const uint32_t num_source_shards =
    rgw::current_num_shards(bucket_info.layout);
  const uint32_t min_layout_shards =
    rgw::current_min_layout_shards(bucket_info.layout);

  calculate_preferred_shards(dpp, is_versioned, num_objs,
			     num_source_shards, min_layout_shards,
			     need_resharding, &suggested_num_shards);
  if (! need_resharding) {
    return 0;
  }

  // final verification, so we don't reduce number of shards
  const bool may_reduce =
    uint32_t(cct->_conf.get_val<bool>("rgw_dynamic_resharding_may_reduce"));
  if (! may_reduce && suggested_num_shards <= num_source_shards) {
    return 0;
  }

  ldpp_dout(dpp, 1) << "RGWRados::" << __func__ <<
    " bucket " << bucket_info.bucket.name <<
    " needs resharding; current num shards " << num_source_shards <<
    "; new num shards " << suggested_num_shards << dendl;

  return add_bucket_to_reshard(dpp, bucket_info, suggested_num_shards, y);
}

int RGWRados::add_bucket_to_reshard(const DoutPrefixProvider *dpp,
				    const RGWBucketInfo& bucket_info,
				    uint32_t new_num_shards,
				    optional_yield y)
{
  RGWReshard reshard(this->driver, dpp);

  const uint32_t num_source_shards = rgw::current_num_shards(bucket_info.layout);
  const bool may_reduce =
    uint32_t(cct->_conf.get_val<bool>("rgw_dynamic_resharding_may_reduce"));
  new_num_shards = std::min(new_num_shards, get_max_bucket_shards());

  if ((! may_reduce && new_num_shards < num_source_shards) ||
      new_num_shards == num_source_shards) {
    ldpp_dout(dpp, 10) << "WARNING: " << __func__ <<
      ": rejecting resharding request for bucket name=" <<
      bucket_info.bucket.name << ", shard count=" << num_source_shards <<
      ", new shard count=" << new_num_shards <<
      ", rgw_dynamic_resharding_may_reduce=" << may_reduce << dendl;
    return 0;
  }

  cls_rgw_reshard_entry entry;
  entry.time = real_clock::now();
  entry.tenant = bucket_info.bucket.tenant;
  entry.bucket_name = bucket_info.bucket.name;
  entry.bucket_id = bucket_info.bucket.bucket_id;
  entry.old_num_shards = num_source_shards;
  entry.new_num_shards = new_num_shards;
  entry.initiator = cls_rgw_reshard_initiator::Dynamic;

  return reshard.add(dpp, entry, y);
}

int RGWRados::check_quota(const DoutPrefixProvider *dpp, const rgw_owner& bucket_owner, rgw_bucket& bucket,
                          RGWQuota& quota,
			  uint64_t obj_size, optional_yield y,
			  bool check_size_only)
{
  // if we only check size, then num_objs will set to 0
  if(check_size_only)
    return quota_handler->check_quota(dpp, bucket_owner, bucket, quota, 0, obj_size, y);

  return quota_handler->check_quota(dpp, bucket_owner, bucket, quota, 1, obj_size, y);
}

int RGWRados::get_target_shard_id(const rgw::bucket_index_normal_layout& layout, const string& obj_key,
                                  int *shard_id)
{
  int r = 0;
  switch (layout.hash_type) {
    case rgw::BucketHashType::Mod:
      if (!layout.num_shards) {
        if (shard_id) {
          *shard_id = -1;
        }
      } else {
        uint32_t sid = svc.bi_rados->bucket_shard_index(obj_key, layout.num_shards);
        if (shard_id) {
          *shard_id = (int)sid;
        }
      }
      break;
    default:
      r = -ENOTSUP;
  }
  return r;
}

uint64_t RGWRados::instance_id()
{
  return get_rados_handle()->get_instance_id();
}

uint64_t RGWRados::next_bucket_id()
{
  std::lock_guard l{bucket_id_lock};
  return ++max_bucket_id;
}

librados::Rados* RGWRados::get_rados_handle()
{
  return &rados;
}

int RGWRados::delete_tail_obj_aio(const DoutPrefixProvider *dpp,
                                  const rgw_raw_obj& obj,
                                  const std::string& tag,
                                  list<librados::AioCompletion *>& handles)
{
  rgw_rados_ref ref;
  int ret = get_raw_obj_ref(dpp, obj, &ref);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get obj ref with ret=" << ret << dendl;
    return ret;
  }

  ObjectWriteOperation op;
  cls_refcount_put(op, tag, true);

  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  ret = ref.ioctx.aio_operate(ref.obj.oid, c, &op);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: AioOperate failed with ret=" << ret << dendl;
    c->release();
    return ret;
  }

  handles.push_back(c);

  return 0;
}

int RGWRados::delete_obj_aio(const DoutPrefixProvider *dpp, const rgw_obj& obj,
                             RGWBucketInfo& bucket_info, RGWObjState *astate,
                             list<librados::AioCompletion *>& handles, bool keep_index_consistent,
                             optional_yield y)
{
  rgw_rados_ref ref;
  int ret = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get obj ref with ret=" << ret << dendl;
    return ret;
  }

  if (keep_index_consistent) {
    RGWRados::Bucket bop(this, bucket_info);
    RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

    ret = index_op.prepare(dpp, CLS_RGW_OP_DEL, &astate->write_tag, y);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to prepare index op with ret=" << ret << dendl;
      return ret;
    }
  }

  ObjectWriteOperation op;
  list<string> prefixes;
  prefixes.push_back(rgw::restore::publication_prefix);
  cls_rgw_remove_obj(op, prefixes);

  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  ret = ref.ioctx.aio_operate(ref.obj.oid, c, &op);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: AioOperate failed with ret=" << ret << dendl;
    c->release();
    return ret;
  }

  handles.push_back(c);

  if (keep_index_consistent) {
    ret = delete_obj_index(obj, astate->mtime, dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to delete obj index with ret=" << ret << dendl;
      return ret;
    }
  }
  return ret;
} // delete_obj_aio

list<objexp_hint_entry> objexp_hint_entry::generate_test_instances()
{
  list<objexp_hint_entry> o;
  objexp_hint_entry it;
  it.tenant = "tenant1";
  it.bucket_name = "bucket1";
  it.bucket_id = "1234";
  it.obj_key = rgw_obj_key("obj");
  o.push_back(std::move(it));
  o.emplace_back();
  return o;
}

void objexp_hint_entry::dump(Formatter *f) const
{
  f->open_object_section("objexp_hint_entry");
  encode_json("tenant", tenant, f);
  encode_json("bucket_name", bucket_name, f);
  encode_json("bucket_id", bucket_id, f);
  encode_json("rgw_obj_key", obj_key, f);
  utime_t ut(exp_time);
  encode_json("exp_time", ut, f);
  f->close_section();
}

list<RGWOLHInfo> RGWOLHInfo::generate_test_instances()
{
  list<RGWOLHInfo> o;
  RGWOLHInfo olh;
  olh.removed = false;
  o.push_back(olh);
  o.emplace_back();
  return o;
}

void RGWOLHInfo::dump(Formatter *f) const
{
  encode_json("target", target, f);
  encode_json("removed", removed, f);
}

void RGWOLHPendingInfo::dump(Formatter *f) const
{
  utime_t ut(time);
  encode_json("time", ut, f);
}

list<RGWOLHPendingInfo> RGWOLHPendingInfo::generate_test_instances()
{
  list<RGWOLHPendingInfo> o;
  RGWOLHPendingInfo it;
  it.time = ceph::real_clock::zero();
  o.push_back(std::move(it));
  return o;
}
