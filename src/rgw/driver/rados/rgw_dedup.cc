// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/rados/rados_types.hpp"
#include "include/rados/buffer.h"
#include "include/rados/librados.hpp"
#include "rgw_tools.h"
#include "svc_zone.h"
#include "common/config.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_cache.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h" /* for dumping s3policy in debug log */
#include "rgw_aio_throttle.h"
#include "driver/rados/rgw_bucket.h"
#include "rgw_sal_config.h"
#include "rgw_lib.h"
#include "rgw_placement_types.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_sal_rados.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_client.h"
#include "fmt/ranges.h"
#include "osd/osd_types.h"
#include "common/ceph_crypto.h"
#include "rgw_compression_types.h"
#include "compressor/Compressor.h"

#include <filesystem>
#include <algorithm>
#include <iostream>
#include <fstream>
#include <stdlib.h>
#include <time.h>
#include <sstream>
#include <errno.h>
#include <dirent.h>
#include <stdexcept>
#include <limits>
#include <climits>
#include <cinttypes>
#include <cstring>
#include <span>
#include <mutex>
#include <thread>

//using namespace std::chrono_literals;
using namespace librados;
using namespace std;
using namespace rgw::dedup;

#include "rgw_dedup_remap.h"
#include "rgw_sal_rados.h"
#include "rgw_dedup_table.h"
#include "rgw_dedup_utils.h"
#include "rgw_dedup.h"
#include "rgw_dedup_store.h"
#include "rgw_dedup_cluster.h"
#include "rgw_dedup_epoch.h"
#include "rgw_percolator_dedup.h"
#include "rgw_perf_counters.h"
#include "include/ceph_assert.h"

static constexpr auto dout_subsys = ceph_subsys_rgw_dedup;

namespace rgw::dedup {
  static inline constexpr unsigned MAX_STORAGE_CLASS_IDX = 128;
  using storage_class_idx_t = uint8_t;

  // Derive accounted_size from object-head attributes the same way the
  // write-path computes it (see RGWRados::Object::Write::_do_write_meta):
  // We cannot use p_obj->get_accounted_size() because the stat path patches
  // it via the manifest (set_head / get_obj_size).
  static int64_t derive_accounted_size(const DoutPrefixProvider *dpp,
                                       const bufferlist &compression_bl,
                                       std::string *p_compression_type = nullptr)
  {
    RGWCompressionInfo cs_info;
    auto bl_iter = compression_bl.cbegin();
    try {
      decode(cs_info, bl_iter);
    } catch (buffer::error&) {
      ldpp_dout(dpp, 5) << __func__
                        << "::ERR: failed to decode compression info" << dendl;
      return -EINVAL;
    }
    if (p_compression_type) {
      *p_compression_type = cs_info.compression_type;
    }
    return cs_info.orig_size;
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]] static int print_manifest(CephContext              *cct,
                                             const DoutPrefixProvider *dpp,
                                             RGWRados                 *rados,
                                             const RGWObjManifest     &manifest)
  {
    bool debug = cct->_conf->subsys.should_gather<ceph_subsys_rgw_dedup, 20>();
    if (!debug) {
      return 0;
    }

    unsigned idx = 0;
    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      ldpp_dout(dpp, 20) << idx << "] " << raw_obj.oid << dendl;
    }
    ldpp_dout(dpp, 20) << "==============================================" << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  void Background::DedupWatcher::handle_notify(uint64_t notify_id, uint64_t cookie,
                                               uint64_t notifier_id, bufferlist &bl)
  {
    ldpp_dout(parent->dpp, 10) << __func__ << "::notify_id=" << notify_id
                               << "::cookie=" << cookie
                               << "::notifier_id=" << notifier_id << dendl;
    if (parent->d_watch_handle != cookie) {
      ldpp_dout(parent->dpp, 1) << __func__ << "::ERR: wrong cookie=" << cookie
                                << "::d_watch_handle=" << parent->d_watch_handle
                                << dendl;
      return;
    }
    parent->handle_notify(notify_id, cookie, bl);
  }

  //---------------------------------------------------------------------------
  void Background::DedupWatcher::handle_error(uint64_t cookie, int err)
  {
    if (parent->d_watch_handle != cookie) {
      ldpp_dout(parent->dpp, 1) << __func__ << "::ERR: wrong cookie=" << cookie
                                << "::d_watch_handle=" << parent->d_watch_handle
                                << dendl;
      return;
    }
    ldpp_dout(parent->dpp, 1) << __func__ << "::error=" << err << dendl;

    parent->unwatch_reload(parent->dpp);
    parent->watch_reload(parent->dpp);
  }

  //---------------------------------------------------------------------------
  void control_t::reset()
  {
    this->dedup_type         = dedup_req_type_t::DEDUP_TYPE_NONE;
    this->started            = false;
    this->dedup_exec         = false;
    this->shutdown_req       = false;
    this->shutdown_done      = false;
    this->local_pause_req    = false;
    this->local_paused       = false;
    this->remote_abort_req   = false;
    this->remote_aborted     = false;
    this->remote_pause_req   = false;
    this->remote_paused      = false;
    this->remote_restart_req = false;
    this->bucket_index_throttle.disable();
    this->metadata_access_throttle.disable();
  }

  //---------------------------------------------------------------------------
  void encode(const control_t& ctl, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    encode(static_cast<int32_t>(ctl.dedup_type), bl);
    encode(ctl.started, bl);
    encode(ctl.dedup_exec, bl);
    encode(ctl.shutdown_req, bl);
    encode(ctl.shutdown_done, bl);
    encode(ctl.local_pause_req, bl);
    encode(ctl.local_paused, bl);
    encode(ctl.remote_abort_req, bl);
    encode(ctl.remote_aborted, bl);
    encode(ctl.remote_pause_req, bl);
    encode(ctl.remote_paused, bl);
    encode(ctl.remote_restart_req, bl);
    encode(ctl.bucket_index_throttle, bl);
    encode(ctl.metadata_access_throttle, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  void decode(control_t& ctl, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    int32_t dedup_type;
    decode(dedup_type, bl);
    ctl.dedup_type = static_cast<dedup_req_type_t> (dedup_type);
    decode(ctl.started, bl);
    decode(ctl.dedup_exec, bl);
    decode(ctl.shutdown_req, bl);
    decode(ctl.shutdown_done, bl);
    decode(ctl.local_pause_req, bl);
    decode(ctl.local_paused, bl);
    decode(ctl.remote_abort_req, bl);
    decode(ctl.remote_aborted, bl);
    decode(ctl.remote_pause_req, bl);
    decode(ctl.remote_paused, bl);
    decode(ctl.remote_restart_req, bl);
    decode(ctl.bucket_index_throttle, bl);
    decode(ctl.metadata_access_throttle, bl);
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const control_t &ctl)
  {
    out << ctl.dedup_type;
    if (ctl.started) {
      out << "::started";
    }
    if (ctl.dedup_exec) {
      out << "::dedup_exec";
    }
    if (ctl.shutdown_req) {
      out << "::shutdown_req";
    }
    if (ctl.shutdown_done) {
      out << "::shutdown_done";
    }
    if (ctl.local_pause_req) {
      out << "::local_pause_req";
    }
    if (ctl.local_paused) {
      out << "::local_paused";
    }
    if (ctl.remote_abort_req) {
      out << "::remote_abort_req";
    }
    if (ctl.remote_aborted) {
      out << "::remote_aborted";
    }
    if (ctl.remote_pause_req) {
      out << "::remote_pause_req";
    }
    if (ctl.remote_paused) {
      out << "::remote_paused";
    }
    if (ctl.remote_restart_req) {
      out << "::remote_restart_req";
    }

    if (!ctl.bucket_index_throttle.is_disabled()) {
      out << "::bucket_index_throttle=" << ctl.bucket_index_throttle.get_max_calls_per_second();
    }
    if (!ctl.metadata_access_throttle.is_disabled()) {
      out << "::metadata_throttle=" << ctl.metadata_access_throttle.get_max_calls_per_second();
    }

    return out;
  }

  //===========================================================================
  // rgw::dedup::Background
  //===========================================================================
  //---------------------------------------------------------------------------
  static void display_ioctx_state(const DoutPrefixProvider *dpp,
                                  const librados::IoCtx &ioctx,
                                  const char *caller)
  {
    if (ioctx.is_valid()) {
      ldpp_dout(dpp, 5) << caller << "::valid ioctx, instance_id="
                        << ioctx.get_instance_id() << dendl;
    }
    else {
      ldpp_dout(dpp, 5) << caller << "::invalid ioctx" << dendl;
    }
  }

  //---------------------------------------------------------------------------
  // Atomically remove a single stale SLAB object if its slab_epoch xattr does
  // not match the current scan's epoch_time (or if untagged). Non-slab objects
  // are strictly ignored so shared pools are never harmed (#74945, #75114).
  static int remove_slab_oid_if_stale(librados::IoCtx          &ioctx,
                                      const std::string        &oid,
                                      const bufferlist         &epoch_bl,
                                      bool                      has_epoch)
  {
    if (!rgw::percolator::is_legal_dedup_slab_oid(oid)) {
      return -EINVAL;
    }
    if (!has_epoch) {
      int ret = ioctx.remove(oid);
      return (ret == -ENOENT) ? 0 : ret;
    }

    librados::ObjectWriteOperation op;
    // Check and remove in one OSD op: a SLAB can be rewritten by the current run.
    op.cmpxattr(rgw::percolator::DEDUP_SLAB_EPOCH_XATTR,
                CEPH_OSD_CMPXATTR_OP_NE, epoch_bl);
    op.remove();
    int ret = ioctx.operate(oid, &op);
    if (ret == -ENODATA) {
      // Untagged legacy/crashed SLAB has no slab_epoch xattr; safe to remove.
      ret = ioctx.remove(oid);
    }
    return (ret == -ENOENT) ? 0 : ret;
  }

  //---------------------------------------------------------------------------
  // Deterministically remove ONLY stale SLAB objects left by prior/aborted/
  // expired scans without EVER deleting the dedup RADOS pool (#74945, #75114).
  static void remove_stale_slabs(const DoutPrefixProvider *dpp,
                                 librados::IoCtx          &ioctx,
                                 const control_t          &ctl,
                                 const utime_t            &epoch_time,
                                 const std::string        &active_scan_id,
                                 rgw::sal::RadosStore     *store)
  {
    if (!ioctx.is_valid()) {
      return;
    }

    unsigned deleted_count = 0, failed_count = 0;
    const bool has_epoch = !epoch_time.is_zero();
    bufferlist epoch_bl;
    if (has_epoch) {
      epoch_time.encode(epoch_bl);
    }

    // 1. Percolator deterministic slab registry reap: atomically identifies
    //    slabs owned by completed/aborted/expired scans and removes only those.
    CephContext* cct = store ? store->ctx() : dpp->get_cct();
    if (rgw::percolator::dedup_enabled(cct) && store) {
      std::shared_ptr<rgw::percolator::DedupCoordinator> perc;
      int pr = store->getRados()->get_percolator_dedup(dpp, perc);
      if (pr < 0 || !perc) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator coordinator unavailable "
                          << "for stale slab reap ret=" << pr
                          << "; aborting reap for safety" << dendl;
        return;
      }
      std::vector<std::string> stale_slabs;
      pr = perc->reap_stale_slabs(active_scan_id, stale_slabs);
      if (pr < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: percolator reap_stale_slabs failed ret="
                          << pr << "::" << cpp_strerror(-pr)
                          << "; aborting reap for safety" << dendl;
        return;
      }
      for (const std::string& oid : stale_slabs) {
        if (!rgw::percolator::is_legal_dedup_slab_oid(oid)) {
          continue;
        }
        int ret = remove_slab_oid_if_stale(ioctx, oid, epoch_bl, has_epoch);
        if (ret == -ECANCELED || ret == -ENOENT) {
          continue;
        }
        if (ret != 0) {
          ldpp_dout(dpp, 5) << __func__ << "::percolator reap failed to remove "
                            << oid << "::" << cpp_strerror(-ret) << dendl;
          failed_count++;
          continue;
        }
        deleted_count++;
      }
    }

    // 2. Pool listing sweep for any legacy/unregistered stale SLABs (strictly
    //    filtered by legal slab OID format and slab_epoch xattr; never deletes
    //    the pool or any non-slab objects).
    std::vector<std::string> candidate_oids;
    try {
      for (auto it = ioctx.nobjects_begin();
           it != ioctx.nobjects_end() && !ctl.should_stop() && !ctl.should_pause();
           ++it) {
        const std::string oid = it->get_oid();
        if (rgw::percolator::is_legal_dedup_slab_oid(oid)) {
          candidate_oids.push_back(oid);
        }
      }
    } catch (const std::system_error& e) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed iterating dedup pool "
                        << ioctx.get_pool_name() << ": " << e.what() << dendl;
      return;
    }

    for (const std::string& oid : candidate_oids) {
      if (ctl.should_stop() || ctl.should_pause()) {
        break;
      }
      int ret = remove_slab_oid_if_stale(ioctx, oid, epoch_bl, has_epoch);
      if (ret == -ECANCELED || ret == -ENOENT) {
        // written by the current run or removed by another RGW
        continue;
      }
      if (ret != 0) {
        ldpp_dout(dpp, 5) << __func__ << "::failed to remove " << oid
                          << "::" << cpp_strerror(-ret) << dendl;
        failed_count++;
        continue;
      }
      deleted_count++;
    }

    ldpp_dout(dpp, 10) << __func__ << "::deleted=" << deleted_count
                       << "::failed=" << failed_count << dendl;
  }

  //---------------------------------------------------------------------------
  static int64_t create_pool(rgw::sal::RadosStore     *store,
                             const DoutPrefixProvider *dpp,
                             const std::string        &pool_name)
  {
#if 0
    // using Replica-1 for the intermediate data
    // since it can be regenerated in case of a failure
    std::string replica_count(std::to_string(1));
#else
    // temporary solution until we find a way to disable the health warn on replica1
    std::string replica_count(std::to_string(2));
#endif
    std::string output;
    std::string command = R"(
    {
      "prefix": "osd pool create",
      "pool": ")" + pool_name +
      R"(",
      "pool_type": "replicated",
      "size": )" + replica_count +
      R"(
    })";

    auto rados_handle = store->getRados()->get_rados_handle();
    int ret = rados_handle->mon_command(std::move(command), {}, nullptr, &output);
    if (output.length()) {
      if (output != "pool 'rgw_dedup_pool' already exists") {
        ldpp_dout(dpp, 10) << __func__ << "::" << output << dendl;
      }
    }
    if (ret != 0 && ret != -EEXIST) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to create pool "
                        << pool_name << " with: "
                        << cpp_strerror(-ret) << ", ret=" << ret << dendl;
      return ret;
    }
    const rgw_pool& dedup_pool = store->svc()->zone->get_zone_params().dedup_pool;
    return rados_handle->pool_lookup(dedup_pool.name.c_str());
  }

  //---------------------------------------------------------------------------
  static int init_dedup_pool_ioctx(rgw::sal::RadosStore     *store,
                                   const DoutPrefixProvider *dpp,
                                   librados::IoCtx          &ioctx)
  {
    const rgw_pool& dedup_pool = store->svc()->zone->get_zone_params().dedup_pool;
    std::string pool_name(dedup_pool.name.c_str());
    auto rados_handle = store->getRados()->get_rados_handle();
    int64_t pool_id = rados_handle->pool_lookup(dedup_pool.name.c_str());
    if (pool_id >= 0) {
      ldpp_dout(dpp, 10) << __func__ << "::pool " << dedup_pool.name
                         << " already exists, pool_id=" << pool_id << dendl;
    }
    else {
      pool_id = create_pool(store, dpp, pool_name);
      if (pool_id >= 0) {
        ldpp_dout(dpp, 10) << __func__ << "::pool " << dedup_pool.name
                           << " was created, pool_id=" << pool_id << dendl;
      }
      else {
        return pool_id;
      }
    }

    int ret = rgw_init_ioctx(dpp, rados_handle, dedup_pool, ioctx);
    if (unlikely(ret < 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed rgw_init_ioctx() ret=" << ret
                        << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }

    ret = ioctx.application_enable("rgw", false);
    if (ret == 0) {
      ldpp_dout(dpp, 10) << __func__ << "::pool " << dedup_pool.name
                         << " was associated with dedup app" << dendl;
    }
    else {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to enable pool "
                        << dedup_pool.name << " with: "
                        << cpp_strerror(-ret) << ", ret=" << ret << dendl;
    }
    return ret;
  }

  //---------------------------------------------------------------------------
  const std::string& Background::get_placement_compression_type(const rgw_placement_rule &rule)
  {
    const std::string key = rule.to_str();
    // check if we have a cache compression_type for this rule
    auto it = d_placement_compression_type.find(key);
    if (it != d_placement_compression_type.end()) {
      return it->second;
    }

    // no local cache, check zoneparams
    const std::string& comp_type = store->svc()->zone->get_zone_params().get_compression_type(rule);

    // store in local cache to speedup next access
    auto result = d_placement_compression_type.emplace(key, comp_type);
    return result.first->second;
  }

  //---------------------------------------------------------------------------
  // Detect whether the data pool supports truncate (needed for split-head).
  // EC pools without allow_ec_overwrites reject TRUNCATE with -EOPNOTSUPP.
  // We only check the default placement pool because the BI filter applies
  // exclusively to RGW_STORAGE_CLASS_STANDARD objects, which always reside
  // in the default placement's data pool. Non-default storage classes have
  // an empty head and skip the filter entirely.
  static int detect_pool_alignment(rgw::sal::RadosStore* store,
                                   const DoutPrefixProvider* dpp,
                                   bool* p_pool_supports_truncate /* OUT-PARAM */)
  {
    auto p_rados_handle = store->getRados()->get_rados_handle();

    *p_pool_supports_truncate = true;
    const auto& zone_params = store->svc()->zone->get_zone_params();
    const auto& zonegroup = store->svc()->zone->get_zonegroup();
    const std::string& default_placement_name = zonegroup.default_placement.name;
    auto it = zone_params.placement_pools.find(default_placement_name);
    if (it != zone_params.placement_pools.end()) {
      const rgw_pool& data_pool = it->second.get_standard_data_pool();
      if (!data_pool.name.empty()) {
        librados::IoCtx data_ioctx;
        int ret = rgw_init_ioctx(dpp, p_rados_handle, data_pool, data_ioctx);
        if (ret < 0) {
          ldpp_dout(dpp, 5) << __func__ << "::failed to open default data pool "
                            << data_pool.name << ": " << cpp_strerror(-ret) << dendl;
          return ret;
        }

        bool requires_alignment = false;
        ret = data_ioctx.pool_requires_alignment2(&requires_alignment);
        if (ret < 0) {
          ldpp_dout(dpp, 1) << __func__ << "::ERR: pool_requires_alignment2() failed on "
                            << data_pool.name << ": " << cpp_strerror(-ret) << dendl;
          return ret;
        }

        if (requires_alignment) {
          *p_pool_supports_truncate = false;
          ldpp_dout(dpp, 5) << __func__ << "::default data pool " << data_pool.name
                            << " is EC without allow_ec_overwrites, "
                            << "disabling split-head" << dendl;
        }
      }
      else {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: empty data-pool name for default-placement("
                          << default_placement_name << ")" << dendl;
        return -ENOENT;
      }
    }
    else {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: default_placement("
                        << default_placement_name << ") has no valid pool" << dendl;
      return -ENOENT;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::init_rados_access_handles(bool init_pool)
  {
    store = dynamic_cast<rgw::sal::RadosStore*>(driver);
    if (!store) {
      ldpp_dout(dpp, 0) << "ERR: failed dynamic_cast to RadosStore" << dendl;
      // this is the return code used in rgw_bucket.cc
      return -ENOTSUP;
    }

    rados = store->getRados();
    rados_handle = rados->get_rados_handle();

    if (init_pool) {
      int ret = init_dedup_pool_ioctx(store, dpp, d_dedup_cluster_ioctx);
      display_ioctx_state(dpp, d_dedup_cluster_ioctx, __func__);
      return ret;
    }
    return 0;
  }

  //---------------------------------------------------------------------------
  Background::Background(rgw::sal::Driver* _driver, CephContext* _cct) :
    driver(_driver),
    dp(_cct, dout_subsys, "dedup background: "),
    dpp(&dp),
    cct(_cct),
    d_cluster(dpp, cct, driver),
    d_watcher_ctx(this)
  {
    d_head_object_size = cct->_conf->rgw_max_chunk_size;
    d_min_obj_size_for_dedup = cct->_conf->rgw_dedup_min_obj_size_for_dedup;
    d_split_head = cct->_conf->rgw_dedup_split_obj_head;
    d_skip_compressed = cct->_conf->rgw_dedup_skip_compressed;
    ldpp_dout(dpp, 10) << "Config Vals::d_head_object_size=" << d_head_object_size
                       << "::d_min_obj_size_for_dedup=" << d_min_obj_size_for_dedup
                       << "::d_split_head=" << d_split_head
                       << "::d_skip_compressed=" << d_skip_compressed
                       << dendl;

    int ret = init_rados_access_handles(false);
    if (ret != 0) {
      derr << __func__ << "::ERR: failed init_rados_access_handles() ret="
           << ret << "::" << cpp_strerror(-ret) << dendl;
      throw std::runtime_error("Failed init_rados_access_handles()");
    }

    d_heart_beat_last_update = ceph_clock_now();
    d_heart_beat_max_elapsed_sec = 3;
  }

  //------------------------------------------------------------------------------
  uint64_t Background::__calc_deduped_bytes(uint16_t num_parts, uint64_t size_bytes)
  {
    return calc_deduped_bytes(d_head_object_size, d_min_obj_size_for_dedup,
                              d_split_head, num_parts, size_bytes);
  }

  //---------------------------------------------------------------------------
  int Background::add_disk_rec_from_bucket_idx(disk_block_array_t     &disk_arr,
                                               const rgw::sal::Bucket *p_bucket,
                                               const parsed_etag_t    *p_parsed_etag,
                                               const std::string      &obj_name,
                                               const std::string      &instance,
                                               uint64_t                obj_size,
                                               const std::string      &storage_class,
                                               worker_stats_t         *p_worker_stats)
  {
    disk_record_t rec(p_bucket, obj_name, p_parsed_etag, instance, obj_size, storage_class);
    // First pass using only ETAG and size taken from bucket-index
    rec.s.flags.set_fastlane();

    size_t rec_len = rec.length();
    if (rec_len > p_worker_stats->max_bidx_record_length) {
      p_worker_stats->max_bidx_record_length = rec_len;
    }
    p_worker_stats->total_bidx_record_length += rec_len;

    auto p_disk = disk_arr.get_shard_block_seq(p_parsed_etag->md5_low);
    disk_block_seq_t::record_info_t rec_info;
    int ret = p_disk->add_record(d_dedup_cluster_ioctx, &rec, &rec_info);
    if (unlikely(ret != 0)) {
      return ret;
    }
    ldpp_dout(dpp, 20) << __func__ << "::" << p_bucket->get_name() << "/"
                       << obj_name << " was written to block_idx="
                       << rec_info.block_id << " rec_id=" << (int)rec_info.rec_id
                       << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::add_record_to_dedup_table(dedup_table_t *p_table,
                                            const disk_record_t *p_rec,
                                            disk_block_id_t block_id,
                                            record_id_t rec_id,
                                            md5_stats_t *p_stats,
                                            remapper_t *remapper)
  {
    uint32_t size_4k_units = byte_size_to_disk_blocks(p_rec->s.obj_bytes_size);
    storage_class_idx_t sc_idx = remapper->remap(p_rec->stor_class, dpp,
                                                 &p_stats->failed_map_overflow);
    if (unlikely(sc_idx == remapper_t::NULL_IDX)) {
      return -EOVERFLOW;
    }
    key_t key(p_rec->s.md5_high, p_rec->s.md5_low, size_4k_units,
              p_rec->s.num_parts, sc_idx);
    bool has_shared_manifest = p_rec->s.flags.has_shared_manifest();
    ldpp_dout(dpp, 20) << __func__ << "::bucket=" << p_rec->bucket_name
                       << ", obj=" << p_rec->obj_name << ", block_id="
                       << (uint32_t)block_id << ", rec_id=" << (uint32_t)rec_id
                       << ", shared_manifest=" << has_shared_manifest
                       << "::num_parts=" << p_rec->s.num_parts
                       << "::size_4k_units=" << key.size_4k_units
                       << "::ETAG=" << std::hex << p_rec->s.md5_high
                       << p_rec->s.md5_low << std::dec << dendl;

    int ret = p_table->add_entry(&key, block_id, rec_id, has_shared_manifest,
                                 COMPRESSION_MATCH_NONE, &p_stats->big_objs_stat);
    if (ret == 0) {
      p_stats->loaded_objects ++;
      ldpp_dout(dpp, 20) << __func__ << "::" << p_rec->bucket_name << "/"
                         << p_rec->obj_name << " was added successfully to table"
                         << "::loaded_objects=" << p_stats->loaded_objects << dendl;
    }
    else {
      // We allocate memory for the dedup on startup based on the existing obj count
      // If the system grew significantly since that point we won't be able to
      // accommodate all the objects in the hash-table.
      // Please keep in mind that it is very unlikely since duplicates objects will
      // consume a single entry and since we skip small objects so in reality
      // I expect the allocation to be more than sufficient.
      //
      // However, if we filled up the system there is still value is continuing
      // with this process since we might find duplicates to existing object (which
      // don't take extra space)

      int level = 15;
      if (p_stats->failed_table_load % 0x10000 == 0) {
        level = 5;
      }
      else if (p_stats->failed_table_load % 0x100 == 0) {
        level = 10;
      }
      ldpp_dout(dpp, level) << __func__ << "::Failed p_table->add_entry (overflow)"
                            << "::loaded_objects=" << p_stats->loaded_objects
                            << "::failed_table_load=" << p_stats->failed_table_load
                            << dendl;

      p_stats->failed_table_load++;
    }
    return ret;
  }

#ifdef FULL_DEDUP_SUPPORT
  //---------------------------------------------------------------------------
  static inline std::string build_oid(const std::string& bucket_id,
                                      const std::string& obj_name)
  {
    std::string oid;
    oid.reserve(bucket_id.size() + 1 + obj_name.size());
    oid.append(bucket_id).append("_").append(obj_name);
    return oid;
  }

  //---------------------------------------------------------------------------
  static inline int get_ioctx(const DoutPrefixProvider* const dpp,
                              rgw::sal::Driver* driver,
                              rgw::sal::RadosStore* store,
                              const disk_record_t *p_rec,
                              librados::IoCtx *p_ioctx /*OUT*/,
                              std::string *p_oid /*OUT*/)
  {
    rgw_bucket rb{p_rec->tenant_name, p_rec->bucket_name, p_rec->bucket_id};
    unique_ptr<rgw::sal::Bucket> bucket;
    {
      int ret = driver->load_bucket(dpp, rb, &bucket, null_yield);
      if (unlikely(ret != 0)) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: driver->load_bucket(): "
                          << cpp_strerror(-ret) << dendl;
        return ret;
      }
    }

    string dummy_locator;
    const rgw_obj_index_key key(p_rec->obj_name, p_rec->instance);
    rgw_obj obj(bucket->get_key(), key);
    get_obj_bucket_and_oid_loc(obj, *p_oid, dummy_locator);
    RGWBucketInfo& bucket_info = bucket->get_info();
    return store->get_obj_head_ioctx(dpp, bucket_info, obj, p_ioctx);

  }

  //---------------------------------------------------------------------------
  static inline bool invalid_tail_placement(const rgw_bucket_placement& tail_placement)
  {
    return (tail_placement.bucket.name.empty() || tail_placement.placement_rule.name.empty());
  }

  //---------------------------------------------------------------------------
  static int get_first_tail_obj_params(const DoutPrefixProvider *dpp,
                                       RGWRados *rados,
                                       const RGWObjManifest &manifest,
                                       librados::IoCtx *p_tail_ioctx, /*OUT*/
                                       std::string *p_tail_oid /*OUT*/)
  {
    auto p = manifest.obj_begin(dpp);
    const rgw_obj_select& os = p.get_location();
    rgw_raw_obj raw_obj = os.get_raw_obj(rados);
    rgw_rados_ref obj;
    int ret = rgw_get_rados_ref(dpp, rados->get_rados_handle(), raw_obj, &obj);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << __func__ << "::failed rgw_get_rados_ref() for oid="
                        << raw_obj.oid << ", err is " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    *p_tail_ioctx = obj.ioctx;
    *p_tail_oid   = raw_obj.oid;

    return 0;
  }

  //---------------------------------------------------------------------------
  void Background::remove_created_tail_object(const disk_record_t *p_rec,
                                              const RGWObjManifest &manifest,
                                              md5_stats_t *p_stats /*IN-OUT*/)
  {
    librados::IoCtx tail_ioctx;
    std::string tail_oid;
    int ret = get_first_tail_obj_params(dpp, rados, manifest, &tail_ioctx, &tail_oid);
    if (unlikely(ret != 0)) {
      return;
    }

    p_stats->rollback_tail_obj++;
    ret = tail_ioctx.remove(tail_oid);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << __func__ << "::" << tail_oid
                         << " was successfully removed" << dendl;
    }
    else {
      ldpp_dout(dpp, 10) << __func__ << "::failed ioctx.remove( " << tail_oid
                         << " ), ret=" << ret << "::" << cpp_strerror(-ret) <<dendl;
    }
  }

  //---------------------------------------------------------------------------
  inline bool Background::should_split_head(const RGWObjManifest& manifest,
                                            md5_stats_t *p_stats)
  {
    if (!d_pool_supports_truncate) {
      // we can't split-head without atomic truncate
      p_stats->split_head_skip_no_truncate++;
      return false;
    }

    // Split-head is only applicable for single-part objects with a non-empty head.
    // To avoid issues with manifests created via append (specifically for Alibaba Cloud OSS),
    //    we should disable split-head whenever the manifest contains an override_prefix in the rules.
    //    We also reject manifests with multiple rules which are exclusively an
    //    artifact of the OSS AppendObject operation.
    // The head_size should either represent the full object or be equal to the stripe_max_size.

    bool     success   = false;
    uint64_t head_size = manifest.get_head_size();
    uint64_t obj_size  = manifest.get_obj_size();
    RGWObjManifestRule rule;
    if (manifest.get_rule(0, &rule)) {
      success = (d_split_head        && // split-head was not disabled from yaml
                 rule.part_size == 0 && // not a multi-part object
                 head_size > 0       && // non-empty head
                 !manifest.has_explicit_objs()    && // not an explicit manifest
                 rule.override_prefix.empty()     && // not Alibaba Cloud OSS
                 manifest.get_rules().size() == 1 && // not Alibaba Cloud OSS
                 (head_size == rule.stripe_max_size || head_size == obj_size));

      if (unlikely(!success)) {
        ldpp_dout(dpp, 20) << __func__ << "::skip::d_split_head=" << d_split_head
                           << "::obj_size=" << obj_size
                           << "::head_size=" << head_size
                           << "::rule.part_size=" << rule.part_size
                           << "::rule.stripe_max_size=" << rule.stripe_max_size
                           << "::rule.override_prefix=" << rule.override_prefix
                           << dendl;
      }
    } // don't split head if can't get rule

    return success;
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]] static bool empty_rgw_bucket(const rgw_bucket &b)
  {
    return (b.tenant.empty()    &&
            b.name.empty()      &&
            b.marker.empty()    &&
            b.bucket_id.empty() &&
            b.explicit_placement.data_pool.empty()       &&
            b.explicit_placement.data_extra_pool.empty() &&
            b.explicit_placement.index_pool.empty());
  }

  static constexpr uint64_t cost = 1; // 1 throttle unit per request
  static constexpr uint64_t id = 0; // ids unused
  //---------------------------------------------------------------------------
  [[maybe_unused]]static void show_ref_tags(const DoutPrefixProvider* dpp, std::string &oid, rgw_rados_ref &obj)
  {
    unsigned idx = 0;
    std::list<std::string> refs;
    std::string wildcard_tag;
    int ret = cls_refcount_read(obj.ioctx, oid, &refs, true);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << "::ERR: manifest::failed cls_refcount_read()"
                        << " idx=" << idx << dendl;
      return;
    }

    for (list<string>::iterator iter = refs.begin(); iter != refs.end(); ++iter) {
      ldpp_dout(dpp, 20) << __func__ << "::manifest::" << oid << "::" << idx
                         << "::TAG=" << *iter << dendl;
    }
  }

  //---------------------------------------------------------------------------
  int Background::free_tail_objs_by_manifest(const string         &ref_tag,
                                             const string         &oid,
                                             const RGWObjManifest &manifest,
                                             const string         &bucket_id,
                                             const string         &obj_name,
                                             const string         &instance)
  {
    std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
    if (rgw::percolator::dedup_enabled(cct) && !bucket_id.empty() && !obj_name.empty()) {
      int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
      if (pr < 0 || !perc_coord) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator coordinator unavailable "
                          << "ret=" << pr << "; preserving tails for safety" << dendl;
        return pr < 0 ? pr : -ERR_SERVICE_UNAVAILABLE;
      }
    }

    unsigned idx = 0;
    std::unique_ptr<rgw::Aio> aio = rgw::make_throttle(cct->_conf->rgw_max_copy_obj_concurrent_io, null_yield);
    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      if (oid == raw_obj.oid) {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"] Skip HEAD OBJ: "
                           << raw_obj.oid << dendl;
        continue;
      }

      if (perc_coord) {
        bool should_delete_tail = false;
        int pr = perc_coord->release_tail(
            bucket_id, obj_name, raw_obj.oid, should_delete_tail, instance);
        if (pr < 0) {
          ldpp_dout(dpp, 5) << __func__ << "::percolator release_tail("
                            << raw_obj.oid << ") failed ret=" << pr
                            << "; preserving tail for safety" << dendl;
          continue;
        }
        if (!should_delete_tail) {
          ldpp_dout(dpp, 10) << __func__ << "::percolator tail " << raw_obj.oid
                             << " still referenced by another owner, skipping delete"
                             << dendl;
          continue;
        }
      }

      rgw_rados_ref obj;
      int ret = rgw_get_rados_ref(dpp, rados_handle, raw_obj, &obj);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "ERR: manifest::failed to open context "
                          << obj << dendl;
        continue;
      }
      ldpp_dout(dpp, 20) << __func__ << "::removing tail object: " << raw_obj.oid << dendl;
      d_ctl.metadata_access_throttle.acquire();
      ObjectWriteOperation op;
      rgw::AioResultList completed;
      cls_refcount_put(op, ref_tag, true);
      completed = aio->get(obj.obj,
                           rgw::Aio::librados_op(obj.ioctx, std::move(op), null_yield),
                           cost, id);
    }
    rgw::AioResultList completed = aio->drain();
    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::rollback_ref_by_manifest(const string         &ref_tag,
                                           const string         &oid,
                                           const RGWObjManifest &manifest)
  {
    ldpp_dout(dpp, 20) << __func__ << "::" << oid << dendl;
    unsigned idx = 0;
    int ret_code = 0;
    std::unique_ptr<rgw::Aio> aio = rgw::make_throttle(cct->_conf->rgw_max_copy_obj_concurrent_io, null_yield);
    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      if (oid == raw_obj.oid) {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"] Skip HEAD OBJ: "
                           << raw_obj.oid << dendl;
        continue;
      }

      rgw_rados_ref obj;
      int local_ret = rgw_get_rados_ref(dpp, rados_handle, raw_obj, &obj);
      if (local_ret < 0) {
        ret_code = local_ret;
        ldpp_dout(dpp, 1) << __func__ << "::ERR: manifest::failed to open context "
                          << obj << dendl;
        // skip bad objects, nothing we can do
        continue;
      }

      ObjectWriteOperation op;
      d_ctl.metadata_access_throttle.acquire();
      ldpp_dout(dpp, 20) << __func__ << "::dec ref-count on tail object: " << raw_obj.oid << dendl;
      cls_refcount_put(op, ref_tag, true);
      rgw::AioResultList completed = aio->get(obj.obj,
                                              rgw::Aio::librados_op(obj.ioctx, std::move(op), null_yield),
                                              cost, id);
    }
    rgw::AioResultList completed = aio->drain();
    return ret_code;
  }

  //---------------------------------------------------------------------------
  int Background::inc_ref_count_by_manifest(const string         &ref_tag,
                                            const string         &oid,
                                            const RGWObjManifest &manifest,
                                            const string         &src_tag)
  {
    std::unique_ptr<rgw::Aio> aio = rgw::make_throttle(cct->_conf->rgw_max_copy_obj_concurrent_io, null_yield);
    rgw::AioResultList all_results;
    int ret = 0;
    unsigned idx = 0;
    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      if (oid == raw_obj.oid) {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"] Skip HEAD OBJ: " << raw_obj.oid << dendl;
        continue;
      }

      rgw_rados_ref obj;
      ret = rgw_get_rados_ref(dpp, rados_handle, raw_obj, &obj);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: manifest::failed to open context "
                          << raw_obj.oid << dendl;
        break;
      }

      ObjectWriteOperation op;
      cls_refcount_get(op, ref_tag, true, src_tag);
      d_ctl.metadata_access_throttle.acquire();
      ldpp_dout(dpp, 20) << __func__ << "::inc ref-count on tail object: "
                         << obj.obj.oid << "::" << raw_obj.to_str() << dendl;
      rgw::AioResultList completed = aio->get(obj.obj,
                                              rgw::Aio::librados_op(obj.ioctx, std::move(op), null_yield),
                                              cost, id);
      ret = rgw::check_for_errors(completed);
      all_results.splice(all_results.end(), completed);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed refcount_get() obj=" << obj
                          << ", ret=" << ret << " err is " << cpp_strerror(-ret) << dendl;
        break;
      }
    }

    if (ret == 0) {
      rgw::AioResultList completed = aio->drain();
      ret = rgw::check_for_errors(completed);
      all_results.splice(all_results.end(), completed);
      if (ret == 0) {
        return 0;
      }
      else {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: manifest: failed to drain ios ret="
                          << ret <<dendl;
      }
    }

    /* wait all pending op done */
    rgw::AioResultList completed = aio->drain();
    all_results.splice(all_results.end(), completed);
    int ret2 = 0;
    for (auto& aio_res : all_results) {
      if (aio_res.result < 0) {
        ldpp_dout(dpp, 10) << __func__ << "::skip failed refcount inc: "
                           << aio_res.obj.oid << dendl;
        continue; // skip errors
      }
      rgw_rados_ref obj;
      ret2 = rgw_get_rados_ref(dpp, rados_handle, aio_res.obj, &obj);
      if (ret2 < 0) {
        continue;
      }

      ObjectWriteOperation op;
      cls_refcount_put(op, ref_tag, true);
      ldpp_dout(dpp, 10) << __func__ << "::rollback refcount inc on: "
                         << aio_res.obj.oid << dendl;
      rgw::AioResultList completed = aio->get(obj.obj,
                                              rgw::Aio::librados_op(obj.ioctx, std::move(op), null_yield),
                                              cost, id);
      ret2 = rgw::check_for_errors(completed);
      if (ret2 < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: cleanup after error failed to drop reference on obj="
                          << aio_res.obj << dendl;
      }
    }
    completed = aio->drain();
    ret2 = rgw::check_for_errors(completed);
    if (ret2 < 0) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to drain rollback ios, ret="
                        << ret2 << dendl;
    }

    return ret;
  }

  //---------------------------------------------------------------------------
  static void dedup_object_log(const DoutPrefixProvider *dpp,
                               const disk_record_t *p_src_rec,
                               const disk_record_t *p_tgt_rec,
                               uint64_t             src_head_size,
                               uint64_t             tgt_head_size,
                               const bufferlist    &etag_bl)
  {
    ldpp_dout(dpp, 20) << __func__ << "::DEDUP SRC:"
                       << p_src_rec->bucket_name << "/" << p_src_rec->obj_name
                       << "(" << src_head_size << ") ::TGT:"
                       << p_tgt_rec->bucket_name << "/" << p_tgt_rec->obj_name
                       << "(" << tgt_head_size << ")" << dendl;
    ldpp_dout(dpp, 20) << __func__ << "::num_parts=" << p_tgt_rec->s.num_parts
                       << "::ETAG=" << etag_bl.to_str() << dendl;
  }

  //---------------------------------------------------------------------------
  /* The target (TGT) manifest must inherit the source (SRC) manifest, as both share
   *  the same tail objects.
   * However, the TGT head object needs to maintain its unique identity, including
   *  its head-placement-rule and head-object parameters, which are stored in
   * `rgw_obj`.
   *
   * The size of the TGT head object must be adjusted to match the SRC head size.
   * This is straightforward when Split-Head is enabled, as both heads can be set to
   *  zero and all data is stored in the tail.
   *
   * A potential issue arises if the SRC and TGT have different head sizes and
   *  Split-Head is not used.
   * While this scenario is unlikely in practice (as head-size is almost always 4MB),
   *  if it were to occur, we should abort the deduplication process to prevent data
   *  inconsistencies.
   */
  static void adjust_target_manifest(const RGWObjManifest &src_manifest,
                                     const RGWObjManifest &tgt_manifest,
                                     bufferlist           &new_manifest_bl)
  {
    // first create new_manifest from the src_manifest
    RGWObjManifest new_manifest(src_manifest);

    // then, adjust head-object parameters to match the tgt_manifest
    const uint64_t src_head_size = src_manifest.get_head_size();
    const auto& tgt_placement_rule = tgt_manifest.get_head_placement_rule();
    const rgw_obj &tgt_head_obj = tgt_manifest.get_obj();

    new_manifest.set_head(tgt_placement_rule, tgt_head_obj, src_head_size);
    encode(new_manifest, new_manifest_bl);
  }

  //---------------------------------------------------------------------------
  static struct timespec record_to_timespec(const disk_record_t& rec)
  {
    return {
      .tv_sec  = static_cast<time_t>(rec.s.mtime_sec),
      .tv_nsec = static_cast<long>(rec.s.mtime_nsec),
    };
  }

  //---------------------------------------------------------------------------
  static void init_cmp_pairs(const DoutPrefixProvider *dpp,
                             const disk_record_t *p_rec,
                             const bufferlist &etag_bl,
                             bufferlist &hash_bl, // OUT PARAM
                             librados::ObjectWriteOperation *p_op)
  {
    p_op->cmpxattr(RGW_ATTR_ETAG, CEPH_OSD_CMPXATTR_OP_EQ, etag_bl);
    bufferlist ref_tag_bl;
    ref_tag_bl.append(p_rec->ref_tag);
    if (p_rec->s.flags.is_ref_tag_from_tail()) {
      p_op->cmpxattr(RGW_ATTR_TAIL_TAG, CEPH_OSD_CMPXATTR_OP_EQ, ref_tag_bl);
    }
    else {
      p_op->cmpxattr(RGW_ATTR_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, ref_tag_bl);
    }

    // Guard against any write that landed on this object since it was scanned,
    // even one that doesn't rotate ID_TAG/TAIL_TAG (e.g. a zero-copy self-copy
    // with modify_tail=false, #72579). write_meta() always re-stamps mtime via
    // op.mtime2(), so an exact-match check here catches races the tag
    // comparisons above can miss.
    struct timespec mtime_ts = record_to_timespec(*p_rec);
    cls_rgw_obj_check_mtime(*p_op, ceph::real_clock::from_timespec(mtime_ts),
                            true /* high_precision_time */,
                            CLS_RGW_CHECK_TIME_MTIME_EQ);

    // BLAKE3 hash has 256 bit splitted into multiple 64bit units
    for (unsigned i = 0; i < HASH_UNITS; i++) {
      ceph::encode(p_rec->s.hash[i], hash_bl);
    }

    if (!p_rec->s.flags.hash_calculated()) {
      ldpp_dout(dpp, 20) << __func__ << "::CMP HASH " << p_rec->obj_name << dendl;
      p_op->cmpxattr(RGW_ATTR_BLAKE3, CEPH_OSD_CMPXATTR_OP_EQ, hash_bl);
    }
  }

  //---------------------------------------------------------------------------
  static inline void build_manifest_hash_bl(const bufferlist &manifest_bl,
                                            bufferlist &manifest_hash_bl)
  {
    bufferlist hash_bl;
    crypto::digest<crypto::SHA1>(manifest_bl).encode(hash_bl);
    // Use a shorter hash (64bit instead of 160bit)
    hash_bl.splice(0, 8, &manifest_hash_bl);
  }

  //---------------------------------------------------------------------------
  int Background::dedup_object(disk_record_t                *p_src_rec,
                               disk_record_t                *p_tgt_rec,
                               const RGWObjManifest         &src_manifest,
                               const RGWObjManifest         &tgt_manifest,
                               md5_stats_t                  *p_stats,
                               const dedup_table_t::value_t *p_src_val,
                               uint64_t                      src_start_ts,
                               uint64_t                      tgt_start_ts)
  {
    const uint64_t src_head_size = src_manifest.get_head_size();
    const uint64_t tgt_head_size = tgt_manifest.get_head_size();
    bufferlist etag_bl;
    etag_to_bufferlist(p_tgt_rec->s.md5_high, p_tgt_rec->s.md5_low, p_tgt_rec->s.num_parts, &etag_bl);
    bool should_print_debug = cct->_conf->subsys.should_gather<ceph_subsys_rgw_dedup, 20>();
    if (unlikely(should_print_debug)) {
      dedup_object_log(dpp, p_src_rec, p_tgt_rec, src_head_size, tgt_head_size, etag_bl);
    }

    std::string src_oid, tgt_oid;
    librados::IoCtx src_ioctx, tgt_ioctx;
    int ret = get_ioctx(dpp, driver, store, p_src_rec, &src_ioctx, &src_oid);
    if (unlikely(ret != 0)) {
      // can't remove created tail object without an ioctx handle
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed SRC get_ioctx()" << dendl;
      return ret;
    }

    ret = get_ioctx(dpp, driver, store, p_tgt_rec, &tgt_ioctx, &tgt_oid);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed TGT get_ioctx()" << dendl;
      if (p_src_rec->s.flags.is_split_head()) {
        remove_created_tail_object(p_src_rec, src_manifest, p_stats);
      }
      return ret;
    }

    // we don't dedup head-objects so head-size must match (unless split-head)
    // see explanation in adjust_target_manifest()
    if (unlikely(src_head_size != 0 && src_head_size != tgt_head_size)) {
      ldpp_dout(dpp, 5) << __func__ << "::abort! src_head_size=" << src_head_size
                        << "::tgt_head_size=" << tgt_head_size << dendl;
      if (p_src_rec->s.flags.is_split_head()) {
        remove_created_tail_object(p_src_rec, src_manifest, p_stats);
      }
      // TBD: can we create a test case (requires control over head-object-size)??
      return -ECANCELED;
    }

    // Guard tail sharing atomically over librados-percolator (#72579): verify
    // SRC has not been modified/deleted since src_start_ts, verify TGT is live,
    // and increment perc.dedup.tail refcount + owner:<tgt> in ONE Percolator Txn.
    std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
    std::vector<std::string> perc_shared_tails;
    if (rgw::percolator::dedup_enabled(cct)) {
      int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
      if (pr < 0 || !perc_coord) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator coordinator unavailable "
                          << "ret=" << pr << "; aborting dedup for safety" << dendl;
        if (p_src_rec->s.flags.is_split_head()) {
          remove_created_tail_object(p_src_rec, src_manifest, p_stats);
        }
        return pr < 0 ? pr : -ERR_SERVICE_UNAVAILABLE;
      }
      for (auto p = src_manifest.obj_begin(dpp); p != src_manifest.obj_end(dpp); ++p) {
        rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
        if (src_oid == raw_obj.oid) {
          continue;
        }
        perc_shared_tails.push_back(raw_obj.oid);
      }
      if (!perc_shared_tails.empty()) {
        pr = perc_coord->try_share_tails(
            p_src_rec->bucket_id, p_src_rec->obj_name,
            p_tgt_rec->bucket_id, p_tgt_rec->obj_name,
            perc_shared_tails, src_start_ts,
            p_src_rec->instance, p_tgt_rec->instance,
            tgt_start_ts);
        if (pr < 0) {
          ldpp_dout(dpp, 5) << __func__ << "::percolator try_share_tails aborted "
                            << p_src_rec->bucket_name << "/" << p_src_rec->obj_name
                            << " -> " << p_tgt_rec->bucket_name << "/" << p_tgt_rec->obj_name
                            << " ret=" << pr << "::" << cpp_strerror(-pr) << dendl;
          if (p_src_rec->s.flags.is_split_head()) {
            remove_created_tail_object(p_src_rec, src_manifest, p_stats);
          }
          return pr;
        }
      }
    }

    auto rollback_percolator_shares = [&](bool release_src_split_tail) {
      if (!perc_coord || perc_shared_tails.empty()) {
        return;
      }
      for (const auto& t_oid : perc_shared_tails) {
        bool ignored_del = false;
        (void)perc_coord->release_tail(
            p_tgt_rec->bucket_id, p_tgt_rec->obj_name,
            t_oid, ignored_del, p_tgt_rec->instance);
        if (release_src_split_tail) {
          (void)perc_coord->release_tail(
              p_src_rec->bucket_id, p_src_rec->obj_name,
              t_oid, ignored_del, p_src_rec->instance);
        }
      }
    };

    const string &ref_tag = p_tgt_rec->ref_tag;
    ldpp_dout(dpp, 20) << __func__ << "::ref_tag=" << ref_tag << dendl;
    const string src_tag = p_src_rec->s.flags.is_ref_tag_from_tail() ?
      p_src_rec->ref_tag : string();
    // src_manifest was updated in split-head case to include the new_tail
    ret = inc_ref_count_by_manifest(ref_tag, src_oid, src_manifest, src_tag);
    if (unlikely(ret != 0)) {
      rollback_percolator_shares(p_src_rec->s.flags.is_split_head());
      if (p_src_rec->s.flags.is_split_head()) {
        remove_created_tail_object(p_src_rec, src_manifest, p_stats);
      }
      return ret;
    }

    bufferlist manifest_hash_bl;
    build_manifest_hash_bl(p_src_rec->manifest_bl, manifest_hash_bl);

    if (!p_src_val->has_shared_manifest()) {
      // When SRC OBJ A has two or more dups (B, C) we set SHARED_MANIFEST
      // after deduping B and update it in dedup_table, but don't update the
      // disk-record (as require an expensive random-disk-write).
      // When deduping C we can trust the shared_manifest state in the table and
      // skip a redundant update to SRC object attribute
      librados::ObjectWriteOperation src_op;
      {
        bufferlist src_hash_bl;
        init_cmp_pairs(dpp, p_src_rec, etag_bl, src_hash_bl, &src_op);
        // SRC compression attr is fixed at object creation;
        // Any real rewrite rotates ref_tag, caught by init_cmp_pairs() above.
        src_op.setxattr(RGW_ATTR_SHARE_MANIFEST, manifest_hash_bl);
        if (p_src_rec->s.flags.hash_calculated() && !p_src_val->has_valid_hash()){
          src_op.setxattr(RGW_ATTR_BLAKE3, src_hash_bl);
          ldpp_dout(dpp, 20) << __func__ <<"::Set SRC Strong Hash in CLS"<< dendl;
          p_stats->set_hash_attrs++;
        }
      }

      if (p_src_rec->s.flags.is_split_head()) {
        ldpp_dout(dpp, 20) << __func__ <<"::SRC-Split (truncate)" << dendl;
        src_op.setxattr(RGW_ATTR_MANIFEST, p_src_rec->manifest_bl);
        src_op.truncate(0);
        p_stats->split_head_src++;
      }

      // preserve object timestamp
      struct timespec src_ts = record_to_timespec(*p_src_rec);
      src_op.mtime2(&src_ts);

      d_ctl.metadata_access_throttle.acquire();
      ldpp_dout(dpp, 20) << __func__ <<"::send SRC CLS"<< dendl;
      ret = src_ioctx.operate(src_oid, &src_op);
      if (unlikely(ret != 0)) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed src_ioctx.operate("
                          << src_oid << "), err is " << cpp_strerror(-ret)<<dendl;
        rollback_ref_by_manifest(ref_tag, src_oid, src_manifest);
        rollback_percolator_shares(p_src_rec->s.flags.is_split_head());
        if (p_src_rec->s.flags.is_split_head()) {
          remove_created_tail_object(p_src_rec, src_manifest, p_stats);
        }
        return ret;
      }
    }

    librados::ObjectWriteOperation tgt_op;
    {
      bufferlist tgt_hash_bl;
      init_cmp_pairs(dpp, p_tgt_rec, etag_bl, tgt_hash_bl, &tgt_op);
      tgt_op.setxattr(RGW_ATTR_SHARE_MANIFEST, manifest_hash_bl);
      bufferlist new_manifest_bl;
      adjust_target_manifest(src_manifest, tgt_manifest, new_manifest_bl);
      tgt_op.setxattr(RGW_ATTR_MANIFEST, new_manifest_bl);
      if (p_tgt_rec->s.flags.hash_calculated()) {
        tgt_op.setxattr(RGW_ATTR_BLAKE3, tgt_hash_bl);
        ldpp_dout(dpp, 20) << __func__ <<"::Set TGT Strong Hash in CLS"<< dendl;
        p_stats->set_hash_attrs++;
      }

      // Mirror SRC compression state on TGT.
      // TGT now shares SRC's tail objects so its compression state must match.
      if (p_src_rec->compression_bl.length() > 0) {
        tgt_op.setxattr(RGW_ATTR_COMPRESSION, p_src_rec->compression_bl);
        if (p_tgt_rec->compression_bl.length() == 0) {
          p_stats->set_compression_on_tgt++;
        }
      }
      else {
        if (p_tgt_rec->compression_bl.length() > 0) {
          tgt_op.rmxattr(RGW_ATTR_COMPRESSION);
          p_stats->clear_compression_on_tgt++;
        }
      }
    }

    // If failed before this point and split-head -> remove the new tail-object
    if (src_head_size == 0 && tgt_head_size > 0) {
      ldpp_dout(dpp, 20) << __func__ <<"::TGT-Split OP (truncate)" << dendl;
      p_tgt_rec->s.flags.set_split_head();
      tgt_op.truncate(0);
      p_stats->split_head_tgt++;
    }

    // preserve object timestamp
    struct timespec tgt_ts = record_to_timespec(*p_tgt_rec);
    tgt_op.mtime2(&tgt_ts);

    d_ctl.metadata_access_throttle.acquire();
    ldpp_dout(dpp, 20) << __func__ << "::send TGT CLS" << dendl;
    ret = tgt_ioctx.operate(tgt_oid, &tgt_op);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed tgt_ioctx.operate("
                        << tgt_oid << "), err is " << cpp_strerror(-ret) << dendl;
      rollback_ref_by_manifest(ref_tag, src_oid, src_manifest);
      rollback_percolator_shares(/*release_src_split_tail=*/false);
      return ret;
    }

    // free tail objects based on TGT manifest
    free_tail_objs_by_manifest(ref_tag, tgt_oid, tgt_manifest,
                               p_tgt_rec->bucket_id, p_tgt_rec->obj_name,
                               p_tgt_rec->instance);

    return ret;
  }

  //---------------------------------------------------------------------------
  // Decompress each compression block on-the-fly and feed decompressed data
  // to the blake3 hasher. The compressed stream is fed incrementally via
  // feed_compressed_data(); once a full compression block is available it is
  // decompressed and hashed immediately so memory stays bounded.
  struct streaming_decompressor_t {
    CompressorRef compressor;
    RGWCompressionInfo cs_info;  // owned copy
    blake3_hasher *hmac;
    const DoutPrefixProvider *dpp;

    bufferlist pending;        // partial compressed block accumulated so far
    uint64_t   raw_ofs  = 0;   // running offset in compressed stream
    size_t     blk_idx  = 0;   // next compression block to process

    //---------------------------------------------------------------------------
    streaming_decompressor_t(CompressorRef _comp,
                             RGWCompressionInfo &&_cs,
                             blake3_hasher *_hmac,
                             const DoutPrefixProvider *_dpp)
      : compressor(std::move(_comp)), cs_info(std::move(_cs)),
        hmac(_hmac), dpp(_dpp) {}

    //---------------------------------------------------------------------------
    int feed_compressed_data(bufferlist &bl)
    {
      uint64_t len = bl.length();
      pending.claim_append(bl);
      raw_ofs += len;
      return drain_ready_blocks();
    }

    //---------------------------------------------------------------------------
    int drain_ready_blocks()
    {
      // A global offset of pending[0] before trim
      uint64_t pending_start = raw_ofs - pending.length();

      while (blk_idx < cs_info.blocks.size()) {
        const auto &block = cs_info.blocks[blk_idx];
        uint64_t block_end = block.new_ofs + block.len;
        if (raw_ofs < block_end) {
          break; // not enough data yet for this block
        }

        // short lived bl holding a single decompressed block
        bufferlist decompressed_bl;
        // offset inside pending bl where this block starts
        uint64_t local_ofs = block.new_ofs - pending_start;
        auto block_itr = pending.cbegin(local_ofs);
        int ret = compressor->decompress(block_itr, block.len, decompressed_bl,
                                         cs_info.compressor_message);
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "streaming_decompressor_t::ERR: decompression"
            " failed, ret=" << ret << dendl;
          return ret;
        }

        // push decompressed block to blake3 and release bl
        for (const auto& bptr : decompressed_bl.buffers()) {
          blake3_hasher_update(hmac, (const uint8_t *)bptr.c_str(), bptr.length());
        }
        blk_idx++;
      }

      // discard data that has been fully consumed by all processed blocks
      if (blk_idx > 0) {
        auto & prev_block = cs_info.blocks[blk_idx - 1];
        uint64_t consumed_end = prev_block.new_ofs + prev_block.len;
        if (consumed_end > pending_start) {
          uint64_t trim = consumed_end - pending_start;
          if (trim <= pending.length()) {
            pending.splice(0, trim);
          }
        }
      }
      return 0;
    }

    //---------------------------------------------------------------------------
    int finish()
    {
      int ret = drain_ready_blocks();
      if (ret < 0) {
        return ret;
      }

      if (blk_idx != cs_info.blocks.size()) {
        ldpp_dout(dpp, 1) << "streaming_decompressor_t::ERR: not all blocks"
          " decompressed, processed=" << blk_idx
                          << " total=" << cs_info.blocks.size() << dendl;
        return -EIO;
      }
      return 0;
    }
  };

  //---------------------------------------------------------------------------
  int Background::calc_object_blake3(const RGWObjManifest &manifest,
                                     disk_record_t *p_rec,
                                     uint8_t *p_hash,
                                     const bufferlist *p_head_bl)
  {
    // validate input
    if (p_head_bl && p_head_bl->length() == 0) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: empty p_head_bl for obj="
                        << p_rec->obj_name << dendl;
      return -EINVAL;
    }

    // setup compressor if needed
    bool is_compressed = false;
    RGWCompressionInfo cs_info;
    CompressorRef compressor;
    if (p_rec->compression_bl.length() > 0) {
      try {
        auto bl_iter = p_rec->compression_bl.cbegin();
        decode(cs_info, bl_iter);
        if (cs_info.compression_type != "none" && !cs_info.blocks.empty()) {
          is_compressed = true;
          compressor = Compressor::create(cct, cs_info.compression_type);
          if (!compressor) {
            ldpp_dout(dpp, 1) << __func__ << "::ERR: Cannot load compressor of type "
                              << cs_info.compression_type << " for obj="
                              << p_rec->obj_name << dendl;
            return -EIO;
          }
        }
      } catch (buffer::error&) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed RGWCompressionInfo decode for obj="
                          << p_rec->obj_name << dendl;
        return -EINVAL;
      }
    }

    ldpp_dout(dpp, 20) << __func__ << "::p_rec->obj_name=" << p_rec->obj_name
                       << "::compressed=" << is_compressed << dendl;

    blake3_hasher hmac;
    blake3_hasher_init(&hmac);
    blake3_hasher *p_hmac = &hmac;

    std::unique_ptr<streaming_decompressor_t> decompressor;
    if (compressor) {
      decompressor = std::make_unique<streaming_decompressor_t>(compressor, std::move(cs_info), p_hmac, dpp);
      if (p_head_bl) {
        // copy before feeding: feed_compressed_data() uses claim_append()
        // which would empty the caller's bufferlist; split_head_object()
        // needs p_head_bl intact to write the new tail object afterwards
        bufferlist head_copy;
        head_copy.append(*p_head_bl);
        int ret = decompressor->feed_compressed_data(head_copy);
        if (ret < 0) {
          return ret;
        }
      }
    }
    else if (p_head_bl) {
      for (const auto& bptr : p_head_bl->buffers()) {
        blake3_hasher_update(p_hmac, (const uint8_t *)bptr.c_str(), bptr.length());
      }
    }

    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p) {
      uint64_t offset = p.get_stripe_ofs();
      const rgw_obj_select& os = p.get_location();
      // p_head_bl is non-null only when non-empty (see above); head already hashed
      if (offset == 0 && p_head_bl) {
        continue;
      }
      rgw_raw_obj raw_obj = os.get_raw_obj(rados);
      rgw_rados_ref obj;
      int ret = rgw_get_rados_ref(dpp, rados_handle, raw_obj, &obj);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed rgw_get_rados_ref() for obj="
                          << p_rec->obj_name << ", oid=" << raw_obj.oid
                          << ", offset=" << offset
                          << ", err=" << cpp_strerror(-ret) << dendl;
        return ret;
      }

      librados::IoCtx ioctx = obj.ioctx;
      bufferlist bl;
      ret = ioctx.read(raw_obj.oid, bl, 0, 0);
      if (unlikely(ret <= 0)) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to read oid=" << raw_obj.oid
                          << " for obj=" << p_rec->obj_name << ", offset=" << offset
                          << ", ret=" << ret
                          << ", err=" << cpp_strerror(-ret) << dendl;
        return ret;
      }
      if (decompressor) {
        ret = decompressor->feed_compressed_data(bl);
        if (ret < 0) {
          return ret;
        }
      }
      else {
        for (const auto& bptr : bl.buffers()) {
          blake3_hasher_update(p_hmac, (const uint8_t *)bptr.c_str(), bptr.length());
        }
      }
    }

    if (decompressor) {
      int ret = decompressor->finish();
      if (ret < 0) {
        return ret;
      }
    }

    blake3_hasher_finalize(p_hmac, p_hash, BLAKE3_OUT_LEN);
    p_rec->s.flags.set_hash_calculated();
    p_rec->s.flags.set_has_valid_hash();
    return 0;
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]]static void __attribute__ ((noinline))
  print_record(const DoutPrefixProvider* dpp,
               const disk_record_t *p_tgt_rec,
               disk_block_id_t      block_id,
               record_id_t          rec_id,
               md5_shard_t          md5_shard)
  {
    ldpp_dout(dpp, 20) << __func__ << "::bucket=" << p_tgt_rec->bucket_name
                       << ", obj=" << p_tgt_rec->obj_name
                       << ", bytes_size=" << p_tgt_rec->s.obj_bytes_size
                       << ", block_id=" << block_id
                       << ", rec_id=" << (int)rec_id << "\n"
                       << ", md5_shard=" << (int)md5_shard
                       << "::num_parts=" << p_tgt_rec->s.num_parts
                       << "::ETAG=" << std::hex << p_tgt_rec->s.md5_high
                       << p_tgt_rec->s.md5_low << std::dec << dendl;
  }

  //---------------------------------------------------------------------------
  static void set_explicit_tail_placement(const DoutPrefixProvider* dpp,
                                          RGWObjManifest *p_manifest,// IN-OUT PARAM
                                          md5_stats_t *p_stats)
  {
    p_stats->manifest_no_tail_placement++;
    ldpp_dout(dpp, 20) << __func__ << "::invalid_tail_placement -> update" << dendl;
    const rgw_bucket_placement& tail_placement = p_manifest->get_tail_placement();
    const rgw_bucket *p_bucket = &tail_placement.bucket;

    if (tail_placement.bucket.name.empty()) {
      // bucket was not set in tail_placement, force the head bucket explicitly
      const rgw_obj& head_obj = p_manifest->get_obj();
      p_bucket = &head_obj.bucket;
    }

    if (tail_placement.placement_rule.name.empty()) {
      // explicitly use the head_placement_rule for tail objects and update bucket
      // if needed
      const auto &head_placement_rule = p_manifest->get_head_placement_rule();
      p_manifest->set_tail_placement(head_placement_rule, *p_bucket);
    }
    else {
      // otherwise, keep the tail_placement_rule in place (but still update bucket)
      p_manifest->set_tail_placement(tail_placement.placement_rule, *p_bucket);
    }
  }

  //---------------------------------------------------------------------------
  int Background::add_obj_attrs_to_record(disk_record_t         *p_rec,
                                          const rgw::sal::Attrs &attrs,
                                          rgw_placement_rule    *p_tail_rule, /*OUT*/
                                          md5_stats_t           *p_stats, /*IN-OUT*/
                                          const ceph::real_time& mtime) /*IN-OUT*/
  {
    struct timespec ts = ceph::real_clock::to_timespec(mtime);
    p_rec->s.mtime_sec  = ts.tv_sec;
    p_rec->s.mtime_nsec = ts.tv_nsec;

    // if TAIL_TAG exists -> use it as ref-tag, eitherwise take ID_TAG
    auto itr = attrs.find(RGW_ATTR_TAIL_TAG);
    if (itr != attrs.end()) {
      p_rec->s.flags.set_ref_tag_from_tail();
      p_rec->ref_tag = itr->second.to_str();
    }
    else {
      itr = attrs.find(RGW_ATTR_ID_TAG);
      if (itr != attrs.end()) {
        p_rec->ref_tag = itr->second.to_str();
      }
      else {
        ldpp_dout(dpp, 5) << __func__ << "::No TAIL_TAG and no ID_TAG" << dendl;
        return -EINVAL;
      }
    }
    p_rec->s.ref_tag_len = p_rec->ref_tag.length();

    // clear bufferlist first
    p_rec->manifest_bl.clear();

    bool need_to_split_head = false;
    RGWObjManifest manifest;
    itr = attrs.find(RGW_ATTR_MANIFEST);
    if (itr != attrs.end()) {
      const bufferlist &bl = itr->second;
      try {
        auto bl_iter = bl.cbegin();
        decode(manifest, bl_iter);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1)  << __func__
                           << "::ERROR: unable to decode manifest" << dendl;
        return -EINVAL;
      }

      if (unlikely(manifest.has_explicit_objs())) {
        // we don't support dedup of explicit_objs manifest
        p_stats->ingress_skip_explicit_objs++;
        ldpp_dout(dpp, 20)  << __func__ << "::explicit_objs can't be dedup" << dendl;
        return -ENOTSUP;
      }

      RGWObjManifestRule rule;
      if (attrs.count(RGW_ATTR_APPEND_PART_NUM)                     ||
          !manifest.get_rule(0, &rule)                              ||
          // if not a multi-part must have exactly 1 rule
          (rule.part_size == 0 && manifest.get_rules().size() != 1) ||
          !rule.override_prefix.empty()) {
        // we don't support dedup of Alibaba Cloud OSS using AppendObject API
        p_stats->ingress_skip_alibaba++;
        ldpp_dout(dpp, 10)  << __func__ << "::Alibaba Cloud OSS can't be dedup"
                            << "::rules.size()=" << manifest.get_rules().size()
                            << "::get_rule ret=" << manifest.get_rule(0, &rule)
                            << "::override_prefix=" << rule.override_prefix << dendl;
        return -ENOTSUP;
      }

      need_to_split_head = should_split_head(manifest, p_stats);

      // force explicit tail_placement as the dedup could be on another bucket
      const rgw_bucket_placement& tail_placement = manifest.get_tail_placement();
      if (unlikely(invalid_tail_placement(tail_placement))) {
        set_explicit_tail_placement(dpp, &manifest, p_stats);
        encode(manifest, p_rec->manifest_bl);
      }
      else {
        p_rec->manifest_bl = bl;
      }
      p_rec->s.manifest_len = p_rec->manifest_bl.length();
      *p_tail_rule = manifest.get_tail_placement().placement_rule;
    }
    else {
      ldpp_dout(dpp, 5)  << __func__ << "::ERROR: no manifest" << dendl;
      return -EINVAL;
    }

    const auto& sc_from_tail = p_tail_rule->get_storage_class();
    // p_rec holds the storage_class value taken from the bucket-index/obj-attr
    if (unlikely(sc_from_tail != p_rec->stor_class)) {
      ldpp_dout(dpp, 5) << __func__ << "::ERROR::manifest tail storage_class="
                        << sc_from_tail << " != p_rec->stor_class="
                        << p_rec->stor_class << dendl;
      p_stats->different_storage_class++;
      return -EINVAL;
    }

    itr = attrs.find(RGW_ATTR_SHARE_MANIFEST);
    if (itr != attrs.end()) {
      uint64_t hash = 0;
      try {
        auto bl_iter = itr->second.cbegin();
        ceph::decode(hash, bl_iter);
        p_rec->s.shared_manifest = hash;
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: bad shared_manifest" << dendl;
        return -EINVAL;
      }
      ldpp_dout(dpp, 20) << __func__ << "::Set Shared_Manifest::OBJ_NAME="
                         << p_rec->obj_name << "::shared_manifest=0x" << std::hex
                         << p_rec->s.shared_manifest << std::dec << dendl;
      p_rec->s.flags.set_shared_manifest();
    }
    else {
      memset(&p_rec->s.shared_manifest, 0, sizeof(p_rec->s.shared_manifest));
    }

    itr = attrs.find(RGW_ATTR_BLAKE3);
    if (itr != attrs.end()) {
      try {
        auto bl_iter = itr->second.cbegin();
        // BLAKE3 hash has 256 bit splitted into multiple 64bit units
        for (unsigned i = 0; i < HASH_UNITS; i++) {
          uint64_t val;
          ceph::decode(val, bl_iter);
          p_rec->s.hash[i] = val;
        }
        p_rec->s.flags.set_has_valid_hash();
        p_stats->valid_hash_attrs++;
        return 0;
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed HASH decode" << dendl;
        return -EINVAL;
      }
    }

    // if arrived here we need to calculate string hash
    p_stats->invalid_hash_attrs++;
    memset(p_rec->s.hash, 0, sizeof(p_rec->s.hash));

    if (!need_to_split_head) {
      ldpp_dout(dpp, 20) << __func__ << "::CALC Object Strong Hash::"
                         << p_rec->obj_name << dendl;
      return calc_object_blake3(manifest, p_rec, (uint8_t*)p_rec->s.hash);
    }
    // else, differ strong-hash calculation for next step and piggy back split-head
    return 0;
  }

  //---------------------------------------------------------------------------
  // We purged all entries not marked for-dedup (i.e. singleton bit is set) from the table
  //   so all entries left are sources of dedup with multiple copies.
  // Need to read attributes from the Head-Object and output them to a new SLAB
  int Background::read_object_attribute(dedup_table_t    *p_table,
                                        disk_record_t    *p_rec,
                                        disk_block_id_t   old_block_id,
                                        record_id_t       old_rec_id,
                                        md5_shard_t       md5_shard,
                                        md5_stats_t      *p_stats /* IN-OUT */,
                                        disk_block_seq_t *p_disk,
                                        remapper_t       *remapper)
  {
    bool should_print_debug = cct->_conf->subsys.should_gather<ceph_subsys_rgw_dedup, 20>();
    if (unlikely(should_print_debug)) {
      print_record(dpp, p_rec, old_block_id, old_rec_id, md5_shard);
    }
    p_stats->processed_objects ++;

    uint32_t size_4k_units = byte_size_to_disk_blocks(p_rec->s.obj_bytes_size);
    uint64_t ondisk_byte_size = disk_blocks_to_byte_size(size_4k_units);
    storage_class_idx_t sc_idx = remapper->remap(p_rec->stor_class, dpp,
                                                 &p_stats->failed_map_overflow);
    if (unlikely(sc_idx == remapper_t::NULL_IDX)) {
      return -EOVERFLOW;
    }
    key_t key_from_bucket_index(p_rec->s.md5_high, p_rec->s.md5_low, size_4k_units,
                                p_rec->s.num_parts, sc_idx);
    dedup_table_t::value_t src_val;
    int ret = p_table->get_val(&key_from_bucket_index, &src_val);
    if (ret != 0) {
      if (!dedupable_object(p_rec->multipart_object(), d_min_obj_size_for_dedup, ondisk_byte_size)) {
        // record has no valid entry in table because it is a too small
        // It was loaded to table for calculation and then purged
        p_stats->skipped_purged_small++;
        ldpp_dout(dpp, 20) << __func__ << "::skipped purged small obj::"
                           << p_rec->obj_name << "::" << ondisk_byte_size << dendl;
        // help small object tests pass - avoid complication differentiating between
        // small objects ( < 64KB,  >= 64KB <= 4MB, > 4MB
        p_stats->processed_objects--;
      }
      else {
        // record has no valid entry in table because it is a singleton
        p_stats->skipped_singleton++;
        p_stats->skipped_singleton_bytes += ondisk_byte_size;
        ldpp_dout(dpp, 20) << __func__ << "::skipped singleton::"
                           << p_rec->obj_name << std::dec << dendl;
      }
      return 0;
    }

    // limit the number of ref_count in the SRC-OBJ to MAX_COPIES_PER_OBJ
    // check <= because we also count the SRC-OBJ
    if (src_val.get_count() <= MAX_COPIES_PER_OBJ) {
      disk_block_id_t src_block_id = src_val.get_src_block_id();
      record_id_t     src_rec_id   = src_val.get_src_rec_id();
      // update the number of identical copies we got
      ldpp_dout(dpp, 20) << __func__ << "::Obj " << p_rec->obj_name
                         << " has " << src_val.get_count() << " copies" << dendl;
      p_table->inc_count(&key_from_bucket_index, src_block_id, src_rec_id);
    }
    else {
      // We don't want more than @MAX_COPIES_PER_OBJ to prevent OMAP overload
      p_stats->skipped_too_many_copies++;
      ldpp_dout(dpp, 10) << __func__ << "::Obj " << p_rec->obj_name
                         << " has too many copies already" << dendl;
      return 0;
    }

    // Every object after this point was counted as a dedup potential
    // If we conclude that it can't be dedup it should be accounted for
    rgw_bucket b{p_rec->tenant_name, p_rec->bucket_name, p_rec->bucket_id};
    unique_ptr<rgw::sal::Bucket> bucket;
    ret = driver->load_bucket(dpp, b, &bucket, null_yield);
    if (unlikely(ret != 0)) {
      // could happen when the bucket is removed between passes
      p_stats->ingress_failed_load_bucket++;
      ldpp_dout(dpp, 15) << __func__ << "::Failed driver->load_bucket(): "
                         << cpp_strerror(-ret) << dendl;
      return 0;
    }
    const rgw_obj_index_key roi_key(p_rec->obj_name, p_rec->instance);
    unique_ptr<rgw::sal::Object> p_obj = bucket->get_object(roi_key);
    if (unlikely(!p_obj)) {
      // could happen when the object is removed between passes
      p_stats->ingress_failed_get_object++;
      ldpp_dout(dpp, 15) << __func__ << "::Failed bucket->get_object("
                         << p_rec->obj_name << ")" << dendl;
      return 0;
    }

    d_ctl.metadata_access_throttle.acquire();
    ret = p_obj->get_obj_attrs(null_yield, dpp);
    if (unlikely(ret < 0)) {
      p_stats->ingress_failed_get_obj_attrs++;
      ldpp_dout(dpp, 10) << __func__ << "::ERR: failed to stat object(" << p_rec->obj_name
                         << "), returned error: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    const rgw::sal::Attrs& attrs = p_obj->get_attrs();
    if (src_val.has_shared_manifest() && (attrs.find(RGW_ATTR_SHARE_MANIFEST) != attrs.end())) {
      // A shared_manifest object can't be a dedup target
      // We only need to keep a single shared_manifest object
      // to be used as a dedup-source (which we already got)
      p_stats->skipped_shared_manifest++;
      uint64_t dedupable_objects_bytes = __calc_deduped_bytes(p_rec->s.num_parts,
                                                              ondisk_byte_size);
      p_stats->shared_manifest_dedup_bytes += dedupable_objects_bytes;
      ldpp_dout(dpp, 20) << __func__ << "::(1)skipped shared_manifest, SRC::block_id="
                         << src_val.get_src_block_id()
                         << "::rec_id=" << (int)src_val.get_src_rec_id() << dendl;
      return 0;
    }

    if (attrs.find(RGW_ATTR_CRYPT_MODE) != attrs.end()) {
      p_stats->ingress_skip_encrypted++;
      p_stats->ingress_skip_encrypted_bytes += ondisk_byte_size;
      ldpp_dout(dpp, 20) <<__func__ << "::Skipping encrypted object "
                         << p_rec->obj_name << dendl;
      return 0;
    }

    std::string obj_compression_type = "none";
    int64_t accounted_size = p_obj->get_size();
    {
      p_rec->compression_bl.clear();
      p_rec->s.compression_len = 0;

      auto comp_itr = attrs.find(RGW_ATTR_COMPRESSION);
      if (comp_itr != attrs.end() && comp_itr->second.length() > 0) {
        if (d_skip_compressed) {
          p_stats->ingress_skip_compressed++;
          p_stats->ingress_skip_compressed_bytes += ondisk_byte_size;
          ldpp_dout(dpp, 20) <<__func__ << "::Skipping compressed object "
                             << p_rec->obj_name << dendl;
          return 0;
        }
        p_rec->compression_bl = comp_itr->second;
        p_rec->s.compression_len = p_rec->compression_bl.length();
        p_stats->ingress_compressed++;
        p_stats->ingress_compressed_bytes += ondisk_byte_size;
        ldpp_dout(dpp, 20) <<__func__ << "::compressed object "
                           << p_rec->obj_name << dendl;

        accounted_size = derive_accounted_size(dpp, p_rec->compression_bl,
                                               &obj_compression_type);
        if (unlikely(accounted_size < 0)) {
          ldpp_dout(dpp, 5) << __func__
                            << "::ERR: derive_accounted_size failed for "
                            << p_rec->obj_name << dendl;
          return accounted_size;
        }
      }
    }

    // extract ETAG and compare with values taken from the bucket-index
    parsed_etag_t parsed_etag;
    auto itr = attrs.find(RGW_ATTR_ETAG);
    if (itr != attrs.end()) {
      if (unlikely(!parse_etag_string(itr->second.to_str(), &parsed_etag))) {
        p_stats->ingress_corrupted_etag++;
        ldpp_dout(dpp, 10) << __func__ << "::ERROR: corrupted etag::" << p_rec->obj_name << dendl;
        return -EINVAL;
      }
    }
    else {
      p_stats->ingress_corrupted_etag++;
      ldpp_dout(dpp, 10)  << __func__ << "::ERROR: no etag" << p_rec->obj_name << dendl;
      return -EINVAL;
    }

    std::string storage_class;
    itr = attrs.find(RGW_ATTR_STORAGE_CLASS);
    if (itr != attrs.end()) {
      storage_class = itr->second.to_str();
    }
    else {
      storage_class = RGW_STORAGE_CLASS_STANDARD;
    }

    // p_rec holds an the storage_class value taken from the bucket-index
    if (unlikely(storage_class != p_rec->stor_class)) {
      ldpp_dout(dpp, 5) << __func__ << "::ERROR::ATTR storage_class="
                        << storage_class << " != " << "::bucket-index storage_class="
                        << p_rec->stor_class << dendl;
      p_stats->different_storage_class++;
      return -EINVAL;
    }

    // no need to check for remap success as we compare keys bellow
    sc_idx = remapper->remap(storage_class, dpp, &p_stats->failed_map_overflow);
    // Cross-check etag, num_parts, storage_class and size from object-head
    // against bucket-index.  accounted_size was derived above from the
    // compression attr (orig_size) or physical size - matching the write-path
    // logic, so it is safe to compare against the bucket-index value.
    key_t key_from_obj(parsed_etag.md5_high, parsed_etag.md5_low,
                       byte_size_to_disk_blocks(accounted_size),
                       parsed_etag.num_parts, sc_idx);
    if (unlikely(key_from_obj != key_from_bucket_index)) {
      ldpp_dout(dpp, 15) <<__func__ << "::Skipping changed object "
                         << p_rec->obj_name << dendl;
      p_stats->ingress_skip_changed_objs++;
      return 0;
    }

    // reset flags
    p_rec->s.flags.clear();
    rgw_placement_rule tail_rule;
    // safe to use p_obj->get_mtime() after p_obj->get_obj_attrs() was called
    ret = add_obj_attrs_to_record(p_rec, attrs, &tail_rule, p_stats,
                                  p_obj->get_mtime());
    if (unlikely(ret != 0)) {
      // don't trace errors for unsupported manifest
      if (ret == -ENOTSUP) {
        return 0;
      }

      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed add_obj_attrs_to_record() ret="
                        << ret << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // Determine how well this object's compression state matches the placement
    const auto& placement_comp_type = get_placement_compression_type(tail_rule);
    compression_match_level_t comp_match = COMPRESSION_MATCH_NONE;
    if (obj_compression_type == placement_comp_type) {
      comp_match = COMPRESSION_MATCH_EXACT;
    } else if (obj_compression_type != "none" && placement_comp_type != "none") {
      comp_match = COMPRESSION_MATCH_PARTIAL;
    }

    size_t rec_len = p_rec->length();
    if (rec_len > p_stats->max_attrs_record_length) {
      p_stats->max_attrs_record_length = rec_len;
    }
    p_stats->total_attrs_record_length += rec_len;
    p_stats->attrs_record_count++;

    disk_block_seq_t::record_info_t rec_info;
    ret = p_disk->add_record(d_dedup_cluster_ioctx, p_rec, &rec_info, p_stats);
    if (ret == 0) {
      // set the disk_block_id_t to this unless the existing disk_block_id is marked as shared-manifest
      if (unlikely(rec_info.rec_id >= MAX_REC_IN_BLOCK)) {
        p_stats->illegal_rec_id++;
      }
      ldpp_dout(dpp, 20)  << __func__ << "::" << p_rec->bucket_name << "/"
                          << p_rec->obj_name << " was written to block_idx="
                          << rec_info.block_id << "::rec_id=" << (int)rec_info.rec_id
                          << "::shared_manifest="
                          << p_rec->s.flags.has_shared_manifest() << dendl;
      p_table->update_entry(&key_from_bucket_index, rec_info.block_id,
                            rec_info.rec_id, p_rec->s.flags.has_shared_manifest(),
                            comp_match);
    }
    else {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: Failed p_disk->add_record()"<< dendl;
      if (ret == -EINVAL) {
        p_stats->ingress_corrupted_obj_attrs++;
      }
    }
    return ret;
  }

  //---------------------------------------------------------------------------
  static int write_hash_object_attribute(const DoutPrefixProvider* const dpp,
                                         rgw::sal::Driver* driver,
                                         rgw::sal::RadosStore *store,
                                         const disk_record_t *p_rec,
                                         md5_stats_t *p_stats)
  {
    bufferlist etag_bl;
    bufferlist hash_bl;
    librados::ObjectWriteOperation op;
    etag_to_bufferlist(p_rec->s.md5_high, p_rec->s.md5_low, p_rec->s.num_parts,
                       &etag_bl);
    init_cmp_pairs(dpp, p_rec, etag_bl, hash_bl /*OUT*/, &op);
    op.setxattr(RGW_ATTR_BLAKE3, hash_bl);

    std::string oid;
    librados::IoCtx ioctx;
    int ret = get_ioctx(dpp, driver, store, p_rec, &ioctx, &oid);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed get_ioctx()" << dendl;
      return ret;
    }

    ret = ioctx.operate(oid, &op);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed ioctx.operate("
                        << oid << "), err is " << cpp_strerror(-ret) << dendl;
    }
    ldpp_dout(dpp, 20) << __func__ <<"::Write Strong Hash to " << p_rec->obj_name
                       << dendl;
    p_stats->set_hash_attrs++;
    return ret;
  }

  //---------------------------------------------------------------------------
  static bool compare_strong_hash(const DoutPrefixProvider *const dpp,
                                  const disk_record_t *p_src_rec,
                                  const disk_record_t *p_tgt_rec,
                                  md5_stats_t *p_stats)
  {
    if (unlikely(0 != memcmp(p_src_rec->s.hash, p_tgt_rec->s.hash, sizeof(p_src_rec->s.hash)))) {
      p_stats->hash_mismatch++;
      ldpp_dout(dpp, 10) << __func__ << "::HASH mismatch" << dendl;
      return false;
    }
    ldpp_dout(dpp, 20) << __func__ << "::SRC-TGT Strong-Hash match" << dendl;
    // all is good
    return true;
  }

  //---------------------------------------------------------------------------
  // Fetch attributes from the RADOS head object that are NOT stored in the
  // disk record (or were dropped from it).
  //
  // Always fetched:
  //   RGW_ATTR_MANIFEST  -- required; returns -ENOENT if missing.
  //   RGW_ATTR_BLAKE3    -- if present, populates p_rec->s.hash and sets
  //                         has_valid_hash().  Missing BLAKE3 returns -ENOENT
  //                         when blake3_expected is true (caller decides).
  //
  // Conditionally fetched (when has_remote_attrs()):
  //   RGW_ATTR_COMPRESSION -- restores compression_bl that was dropped from
  //                           the disk record to stay within MAX_REC_SIZE.
  //
  // Callers & expected state:
  //   1. check_and_set_strong_hash() for SRC on 2nd+ TGT -- BLAKE3 and
  //      manifest were written to the head object during a previous dedup;
  //      the disk record is stale.
  //   2. try_deduping_record() for SRC/TGT with remote_attrs -- manifest
  //      and compression were too large for the disk record and need to be
  //      fetched before parse_manifests().
  //
  // Uses a single ioctx.getxattrs() call (all attrs returned in one round
  // trip), so fetching compression adds zero extra RADOS cost.
  static int fetch_head_obj_attrs(const DoutPrefixProvider *const dpp,
                                  rgw::sal::Driver *driver,
                                  rgw::sal::RadosStore *store,
                                  disk_record_t *p_rec,
                                  bool blake3_expected)
  {
    librados::IoCtx ioctx;
    std::string oid;
    int ret = get_ioctx(dpp, driver, store, p_rec, &ioctx, &oid);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed get_ioctx() for "
                        << p_rec->bucket_name << "/" << p_rec->obj_name
                        << ", err is " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    std::map<std::string, bufferlist> attrset;
    ret = ioctx.getxattrs(oid, attrset);
    if (unlikely(ret < 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed ioctx.getxattrs("
                        << oid << ") for " << p_rec->bucket_name << "/"
                        << p_rec->obj_name << ", err is " << cpp_strerror(-ret)
                        << dendl;
      return ret;
    }

    auto itr = attrset.find(RGW_ATTR_BLAKE3);
    if (itr != attrset.end()) {
      try {
        auto bl_iter = itr->second.cbegin();
        // BLAKE3 hash has 256 bit splitted into multiple 64bit units
        for (unsigned i = 0; i < HASH_UNITS; i++) {
          uint64_t val;
          ceph::decode(val, bl_iter);
          p_rec->s.hash[i] = val;
        }
        p_rec->s.flags.set_has_valid_hash();
        // the hash was taken directly from the object attributes and not calculated
        p_rec->s.flags.clear_hash_calculated();
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed HASH decode" << dendl;
        return -EINVAL;
      }
    }
    else if (blake3_expected) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: No HASH attribute" << dendl;
      return -ENOENT;
    }

    itr = attrset.find(RGW_ATTR_MANIFEST);
    if (itr != attrset.end()) {
      ldpp_dout(dpp, 20) << __func__ << "::Got Manifest " << p_rec->obj_name << dendl;
      p_rec->manifest_bl = itr->second;
      p_rec->s.manifest_len = p_rec->manifest_bl.length();
    }
    else {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: No Manifest attribute" << dendl;
      return -ENOENT;
    }

    if (p_rec->s.flags.has_remote_attrs()) {
      itr = attrset.find(RGW_ATTR_COMPRESSION);
      if (itr != attrset.end()) {
        p_rec->compression_bl = itr->second;
        p_rec->s.compression_len = p_rec->compression_bl.length();
      }
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  static int set_manifest_for_split_head(const DoutPrefixProvider *const dpp,
                                         RGWObjManifest *p_manifest /*IN-OUT*/)
  {
    // Set head-size to zero in the manifest with start_ofs set to zero
    // This means no data is stored in the head-object and the first tail-object
    //      holds the first data byte
    uint64_t tail_ofs = 0;
    p_manifest->set_head_size(0);
    p_manifest->set_max_head_size(0);
    RGWObjManifestRule rule;
    if (p_manifest->get_rule(0, &rule)) {
      ldpp_dout(dpp, 20) << "OLD Rule::start_part_num="<< rule.start_part_num
                         << "::start_ofs=" << rule.start_ofs
                         << "::part_size=" << rule.part_size
                         << "::stripe_max_size=" << rule.stripe_max_size
                         << "::override_prefix=" << rule.override_prefix << dendl;
      p_manifest->clear_rules();
      p_manifest->set_trivial_rule(tail_ofs, rule.stripe_max_size);
      return 0;
    }
    else {
      // No Rules, probably explicit_objs - should never happen (was checked before)
      return -ENOENT;
    }
  }

  //---------------------------------------------------------------------------
  int Background::split_head_object(disk_record_t *p_src_rec, // IN-OUT PARAM
                                    RGWObjManifest &src_manifest, // IN/OUT PARAM
                                    const disk_record_t *p_tgt_rec,
                                    md5_stats_t *p_stats /* IN-OUT */)
  {
    ldpp_dout(dpp, 20) << __func__ << "::" << p_src_rec->obj_name << "::"
                       << p_src_rec->s.obj_bytes_size << dendl;

    uint64_t head_size = src_manifest.get_head_size();
    bufferlist bl;
    std::string head_oid;
    librados::IoCtx ioctx;
    int ret = get_ioctx(dpp, driver, store, p_src_rec, &ioctx, &head_oid);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed get_ioctx()" << dendl;
      return ret;
    }

    // read the full rados head-object
    ldpp_dout(dpp, 20) << __func__ << "::ioctx.read(" << head_oid << ")" << dendl;
    ret = ioctx.read(head_oid, bl, 0, 0);
    if (unlikely(ret != (int)head_size)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to read " << head_oid
                        << ", ret=" << ret << ", error is " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // we might have a valid hash left from a failed dedup (mismatch SRC/TGT)
    if (!p_src_rec->s.flags.has_valid_hash()) {
      ldpp_dout(dpp, 20) << __func__ << "::calc BLK3 for SRC "
                         << p_src_rec->obj_name << dendl;
      uint8_t *p_hash = (uint8_t*)p_src_rec->s.hash;
      ret = calc_object_blake3(src_manifest, p_src_rec, p_hash, &bl);
      if (unlikely(ret != 0)) {
        return ret;
      }

      // cancel split-head operation if strong hash differ
      if (unlikely(!compare_strong_hash(dpp, p_src_rec, p_tgt_rec, p_stats))) {
        return -ECANCELED;
      }
    }

    ret = set_manifest_for_split_head(dpp, &src_manifest);
    if (unlikely(ret != 0)) {
      return ret;
    }

    librados::IoCtx tail_ioctx;
    std::string tail_oid;
    ret = get_first_tail_obj_params(dpp, rados, src_manifest, &tail_ioctx, &tail_oid);
    if (unlikely(ret != 0)) {
      return ret;
    }

    bool exclusive = true; // block overwrite
    ret = tail_ioctx.create(tail_oid, exclusive);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << __func__ << "::successfully created: " << tail_oid << dendl;
    }
    else if (ret == -EEXIST) {
      // should not happen as we take the prefix with unused counter 0
      // better to skip this dedup opportunity
      ldpp_dout(dpp, 1) << __func__ << "::ERR object " << tail_oid << " exists!" << dendl;
      p_stats->failed_split_head_creat++;
      return ret;
    }
    else{
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: failed to create " << tail_oid
                        <<" with: "<< cpp_strerror(-ret) << ", ret=" << ret <<dendl;
      return ret;
    }

    ret = tail_ioctx.write_full(tail_oid, bl);
    if (unlikely(ret < 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: failed to write " << tail_oid
                        << " with: " << cpp_strerror(-ret) << dendl;
      // don't leave orphan object behind
      int ret_rmv = tail_ioctx.remove(tail_oid);
      if (ret_rmv != 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: failed to remove " << tail_oid
                          << " with: " << cpp_strerror(-ret_rmv) << dendl;
      }
      return ret;
    }
    else {
      ldpp_dout(dpp, 20) << __func__ << "::wrote tail obj:" << tail_oid << "::ret="
                         << ret << dendl;
    }

    bufferlist manifest_bl;
    encode(src_manifest, manifest_bl);
    p_src_rec->manifest_bl = manifest_bl;
    p_src_rec->s.manifest_len = p_src_rec->manifest_bl.length();
    p_src_rec->s.flags.set_split_head();
    return ret;
  }

  //---------------------------------------------------------------------------
  bool Background::check_and_set_strong_hash(disk_record_t *p_src_rec,
                                             disk_record_t *p_tgt_rec,
                                             RGWObjManifest &src_manifest,
                                             const RGWObjManifest &tgt_manifest,
                                             const dedup_table_t::value_t *p_src_val,
                                             md5_stats_t *p_stats)
  {
    int ret = 0;
    // if we don't have a valid strong hash already -> read data and calculate it!
    if (!p_tgt_rec->s.flags.has_valid_hash()) {
      ldpp_dout(dpp, 20) << __func__ << "::CALC TGT Strong Hash::"
                         << p_tgt_rec->obj_name << dendl;
      ret = calc_object_blake3(tgt_manifest, p_tgt_rec, (uint8_t*)p_tgt_rec->s.hash);
      if (unlikely(ret != 0)) {
        return false;
      }
    }

    // SRC hash could have been calculated and stored in obj-attributes before
    // This will happen when we got multiple targets (second time and up with same SRC)
    if (!p_src_rec->s.flags.has_valid_hash() && p_src_val->has_valid_hash()) {
      // read the manifest and strong hash from the head-object attributes
      ldpp_dout(dpp, 20) << __func__ << "::Fetch SRC strong hash from head-object::"
                         << p_src_rec->obj_name << dendl;
      if (unlikely(fetch_head_obj_attrs(dpp, driver, store, p_src_rec, true) != 0)) {
        return false;
      }
      try {
        auto bl_iter = p_src_rec->manifest_bl.cbegin();
        decode(src_manifest, bl_iter);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1)  << __func__ << "::ERR: failed manifest decode" << dendl;
        return false;
      }
    }

    // check hash before trying to split head (can be skipped if not equal)
    if (p_src_rec->s.flags.has_valid_hash()) {
      if (unlikely(!compare_strong_hash(dpp, p_src_rec, p_tgt_rec, p_stats))) {
        return false;
      }
    }

    // we might still need to split-head here when hash is valid
    // can happen if we failed compare before (md5-collison) and stored the src hash
    // in the obj-attributes
    if (should_split_head(src_manifest, p_stats)) {
      ret = split_head_object(p_src_rec, src_manifest, p_tgt_rec, p_stats);
      // compare_strong_hash() is called internally by split_head_object()
      return (ret == 0);
    }
    else if (!p_src_rec->s.flags.has_valid_hash()) {
      // object not targeted for split_head it should have a valid hash -> skip it
      ldpp_dout(dpp, 5)  << __func__
                         << "::ERR: object not targeted for split_head has no hash" << dendl;
      p_stats->invalid_hash_no_split_head++;
      return false;
    }

    return true;
  }

  //---------------------------------------------------------------------------
  static int parse_manifests(const DoutPrefixProvider *dpp,
                             const disk_record_t *p_src_rec,
                             const disk_record_t *p_tgt_rec,
                             RGWObjManifest      *p_src_manifest,
                             RGWObjManifest      *p_tgt_manifest)
  {
    bool valid_src_manifest = false;
    try {
      auto bl_iter = p_src_rec->manifest_bl.cbegin();
      decode(*p_src_manifest, bl_iter);
      valid_src_manifest = true;
      bl_iter = p_tgt_rec->manifest_bl.cbegin();
      decode(*p_tgt_manifest, bl_iter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: bad "
                        << (valid_src_manifest? "TGT" : "SRC")
                        << " manifest" << dendl;
      return -EINVAL;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  static bool has_shared_tail_objects(const DoutPrefixProvider *dpp,
                                      RGWRados             *rados,
                                      const disk_record_t  *p_src_rec,
                                      const disk_record_t  *p_tgt_rec,
                                      const RGWObjManifest &src_manifest,
                                      const RGWObjManifest &tgt_manifest,
                                      md5_stats_t          *p_stats)
  {
    // The only case leading to this scenario is server-side-copy

    // server-side-copy can only share tail-objects
    // since no tail-objects exists -> no sharing could be possible
    if (!tgt_manifest.has_tail()) {
      return false;
    }

    // tail object with non-explicit manifest are simply prefix plus running count
    if (!tgt_manifest.has_explicit_objs() && !src_manifest.has_explicit_objs()) {
      return (tgt_manifest.get_prefix() == src_manifest.get_prefix());
    }

    // Build a vector with all tail-objects on the SRC and then iterate over
    // the TGT tail-objects looking for a single tail-object in both manifets.
    // It is enough to scan the first few tail-objects

    constexpr unsigned MAX_OBJ_TO_COMPARE = 4;
    std::string src_oid = build_oid(p_src_rec->bucket_id, p_src_rec->obj_name);
    std::string tgt_oid = build_oid(p_tgt_rec->bucket_id, p_tgt_rec->obj_name);
    std::vector<std::string> vec;
    unsigned idx = 0;
    for (auto p = src_manifest.obj_begin(dpp); p != src_manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      if (src_oid != raw_obj.oid) {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"]" << raw_obj.oid << dendl;
        vec.push_back(raw_obj.oid);
      }
      else {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"] Skip HEAD OBJ: "
                           << raw_obj.oid << dendl;
      }
      if (idx >= MAX_OBJ_TO_COMPARE) {
        break;
      }
    }

    idx = 0;
    for (auto p = tgt_manifest.obj_begin(dpp); p != tgt_manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      if (tgt_oid != raw_obj.oid) {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"]" << raw_obj.oid << dendl;
        // Search for the tail_obj in the vector
        // should be one of the first entries (first or second)
        auto itr = std::find(vec.begin(), vec.end(), raw_obj.oid);
        if (unlikely(itr != vec.end())) {
          ldpp_dout(dpp, 10) << __func__ << "::tail obj " << raw_obj.oid
                             << " exists on both SRC and TGT Objects -> Abort DEDUP!"<< dendl;
          p_stats->skip_shared_tail_objs ++;
          return true;
        }
      }
      else {
        ldpp_dout(dpp, 20) << __func__ << "::[" << idx <<"] Skip HEAD OBJ: "
                           << raw_obj.oid << dendl;
      }
      if (idx >= MAX_OBJ_TO_COMPARE) {
        break;
      }
    }

    return false;
  }

  //---------------------------------------------------------------------------
  // We purged all entries not marked for-dedup (i.e. singleton bit is set) from the table
  //   so all entries left are sources of dedup with multiple copies.
  // If the record is marked as Shared-Manifest-Object -> skip it
  // if the record's key doesn’t exist in table -> skip it (it is a singleton and it was purged)
  // If the record block-index matches the hashtable entry -> skip it (it is the SRC object)
  // All other entries are Dedicated-Manifest-Objects with a valid SRC object

  // we can withstand most errors moving to the next object
  // only report an error if we recived a stop scan request!
  //
  int Background::try_deduping_record(dedup_table_t   *p_table,
                                      disk_record_t   *p_tgt_rec,
                                      disk_block_id_t  block_id,
                                      record_id_t      rec_id,
                                      md5_shard_t      md5_shard,
                                      md5_stats_t     *p_stats, /* IN-OUT */
                                      remapper_t      *remapper)
  {
    bool should_print_debug = cct->_conf->subsys.should_gather<ceph_subsys_rgw_dedup, 20>();
    if (unlikely(should_print_debug)) {
      print_record(dpp, p_tgt_rec, block_id, rec_id, md5_shard);
    }
    uint32_t size_4k_units = byte_size_to_disk_blocks(p_tgt_rec->s.obj_bytes_size);
    storage_class_idx_t sc_idx = remapper->remap(p_tgt_rec->stor_class, dpp,
                                                 &p_stats->failed_map_overflow);
    if (unlikely(sc_idx == remapper_t::NULL_IDX)) {
      ldpp_dout(dpp, 5) << __func__ << "::invalid_storage_class_mapping for "
                        << p_tgt_rec->stor_class << "::" << p_tgt_rec->obj_name << dendl;
      p_stats->invalid_storage_class_mapping++;
      return 0;
    }
    key_t key(p_tgt_rec->s.md5_high, p_tgt_rec->s.md5_low, size_4k_units,
              p_tgt_rec->s.num_parts, sc_idx);
    dedup_table_t::value_t src_val;
    int ret = p_table->get_val(&key, &src_val);
    if (unlikely(ret != 0)) {
      // record has no valid entry in table because it is a singleton
      // should never happened since we purged all singletons before
      ldpp_dout(dpp, 5) << __func__ << "::skipped singleton::" << p_tgt_rec->bucket_name
                        << "/" << p_tgt_rec->obj_name << "::num_parts=" << p_tgt_rec->s.num_parts
                        << "::ETAG=" << std::hex << p_tgt_rec->s.md5_high
                        << p_tgt_rec->s.md5_low << std::dec << dendl;
      p_stats->singleton_after_purge++;
      return 0;
    }

    disk_block_id_t src_block_id = src_val.get_src_block_id();
    record_id_t     src_rec_id   = src_val.get_src_rec_id();
    if (block_id == src_block_id && rec_id == src_rec_id) {
      // the table entry point to this record which means it is a dedup source so nothing to do
      p_stats->skipped_source_record++;
      ldpp_dout(dpp, 20) << __func__ << "::(2)skipped source-record, block_id="
                         << block_id << "::rec_id=" << (int)rec_id << dendl;
      return 0;
    }

    // should never happen
    if (p_tgt_rec->s.flags.has_shared_manifest()) {
      // record holds a shared_manifest object so can't be a dedup target
      ldpp_dout(dpp, 1) << __func__ << "::(3)skipped shared_manifest, block_id="
                        << block_id << "::rec_id=" << (int)rec_id << dendl;
      p_stats->shared_manifest_after_purge++;
      return 0;
    }

    // ceph store full blocks so need to round up and multiply by block_size
    uint64_t ondisk_byte_size = disk_blocks_to_byte_size(size_4k_units);
    uint64_t dedupable_objects_bytes = __calc_deduped_bytes(p_tgt_rec->s.num_parts,
                                                            ondisk_byte_size);

    // This records is a dedup target with source record on source_block_id
    disk_record_t src_rec, *p_src_rec = &src_rec;
    ret = load_record(d_dedup_cluster_ioctx, p_tgt_rec, p_src_rec, src_block_id,
                      src_rec_id, md5_shard, dpp, p_stats);
    if (unlikely(ret != 0)) {
      p_stats->failed_src_load++;
      // we can withstand most errors moving to the next object
      ldpp_dout(dpp, 5) << __func__ << "::ERR: Failed load_record("
                        << src_block_id << ", " << (int)src_rec_id << ")" << dendl;
      return 0;
    }

    if (p_src_rec->s.flags.has_remote_attrs()) {
      const bool blake3_expected = p_src_rec->s.flags.has_valid_hash() || src_val.has_valid_hash();
      ret = fetch_head_obj_attrs(dpp, driver, store, p_src_rec, blake3_expected);
      if (unlikely(ret != 0)) {
        p_stats->failed_remote_attrs_fetch++;
        ldpp_dout(dpp, 1) << __func__
                          << "::ERR: failed fetch remote attrs for SRC "
                          << p_src_rec->bucket_name << "/" << p_src_rec->obj_name
                          << ", err is " << cpp_strerror(-ret) << " ret=" << ret << dendl;
        return 0;
      }
    }

    ldpp_dout(dpp, 20) << __func__ << "::SRC:" << p_src_rec->bucket_name << "/"
                       << p_src_rec->obj_name << "::TGT:" << p_tgt_rec->bucket_name
                       << "/" << p_tgt_rec->obj_name << dendl;
    // verify that SRC and TGT records don't refer to the same physical object
    // This could happen in theory if we read the same objects twice
    if (p_src_rec->ref_tag == p_tgt_rec->ref_tag) {
      p_stats->duplicate_records++;
      ldpp_dout(dpp, 10) << __func__ << "::WARN::REF_TAG::Duplicate records for "
                         << p_src_rec->obj_name << "::" << p_src_rec->ref_tag <<"::"
                         << p_tgt_rec->obj_name << dendl;
      return 0;
    }

    // the hash table size is rounded to the nearest 4KB and will wrap after 16G
    if (unlikely(p_src_rec->s.obj_bytes_size != p_tgt_rec->s.obj_bytes_size)) {
      p_stats->size_mismatch++;
      ldpp_dout(dpp, 10) << __func__ << "::WARN: different byte size for objects::"
                         << p_src_rec->obj_name << "::" << p_src_rec->s.obj_bytes_size
                         << "::" << p_tgt_rec->obj_name << "::"
                         << p_tgt_rec->s.obj_bytes_size << dendl;
      return 0;
    }

    if (p_tgt_rec->s.flags.has_remote_attrs()) {
      ret = fetch_head_obj_attrs(dpp, driver, store, p_tgt_rec,
                                 p_tgt_rec->s.flags.has_valid_hash());
      if (unlikely(ret != 0)) {
        p_stats->failed_remote_attrs_fetch++;
        ldpp_dout(dpp, 1) << __func__
                          << "::ERR: failed fetch remote attrs for TGT "
                          << p_tgt_rec->bucket_name << "/" << p_tgt_rec->obj_name
                          << ", err is " << cpp_strerror(-ret) << " ret=" << ret << dendl;
        return 0;
      }
    }

    RGWObjManifest src_manifest, tgt_manifest;
    ret = parse_manifests(dpp, p_src_rec, p_tgt_rec, &src_manifest, &tgt_manifest);
    if (unlikely(ret != 0)) {
      return 0;
    }

    // make sure objects were not created by server-side-copy
    if (unlikely(has_shared_tail_objects(dpp, rados, p_src_rec, p_tgt_rec, src_manifest, tgt_manifest, p_stats))) {
      return 0;
    }

    // Capture Percolator SI snapshot timestamps for SRC and TGT BEFORE reading
    // object data / splitting heads so any concurrent foreground PUT, COPY, or
    // DELETE triggers a WW-conflict in try_share_tails() (#72579).
    uint64_t src_start_ts = 0;
    uint64_t tgt_start_ts = 0;
    if (rgw::percolator::dedup_enabled(cct)) {
      std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
      int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
      if (pr < 0 || !perc_coord) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator coordinator unavailable "
                          << "ret=" << pr << "; failing closed for "
                          << p_src_rec->bucket_name << "/" << p_src_rec->obj_name << dendl;
        p_stats->failed_dedup++;
        return 0;
      }
      rgw::percolator::DedupObjSnapshot src_snap;
      int sr = perc_coord->read_obj_snapshot(
          p_src_rec->bucket_id, p_src_rec->obj_name, p_src_rec->instance, src_snap);
      if (sr < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator read_obj_snapshot failed for SRC "
                          << p_src_rec->bucket_name << "/" << p_src_rec->obj_name
                          << " ret=" << sr << dendl;
        p_stats->failed_dedup++;
        return 0;
      }
      if ((!src_snap.found && src_snap.commit_ts > 0) ||
          (src_snap.found && !rgw::percolator::detail::is_obj_coord_live(src_snap.state_bl))) {
        ldpp_dout(dpp, 10) << __func__ << "::percolator: SRC deleted, skipping dedup for "
                           << p_src_rec->bucket_name << "/" << p_src_rec->obj_name << dendl;
        return 0;
      }
      src_start_ts = src_snap.start_ts;

      rgw::percolator::DedupObjSnapshot tgt_snap;
      int tr = perc_coord->read_obj_snapshot(
          p_tgt_rec->bucket_id, p_tgt_rec->obj_name, p_tgt_rec->instance, tgt_snap);
      if (tr < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: Percolator read_obj_snapshot failed for TGT "
                          << p_tgt_rec->bucket_name << "/" << p_tgt_rec->obj_name
                          << " ret=" << tr << dendl;
        p_stats->failed_dedup++;
        return 0;
      }
      if ((!tgt_snap.found && tgt_snap.commit_ts > 0) ||
          (tgt_snap.found && !rgw::percolator::detail::is_obj_coord_live(tgt_snap.state_bl))) {
        ldpp_dout(dpp, 10) << __func__ << "::percolator: TGT deleted, skipping dedup for "
                           << p_tgt_rec->bucket_name << "/" << p_tgt_rec->obj_name << dendl;
        return 0;
      }
      tgt_start_ts = tgt_snap.start_ts;
    }

    bool success = check_and_set_strong_hash(p_src_rec, p_tgt_rec, src_manifest,
                                             tgt_manifest, &src_val, p_stats);
    if (unlikely(!success)) {
      if (p_src_rec->s.flags.hash_calculated() && !src_val.has_valid_hash()) {
        // set hash attributes on head objects to save calc next time
        ldpp_dout(dpp, 20) << __func__ <<"::failed: store valid SRC hash" << dendl;
        ret = write_hash_object_attribute(dpp, driver, store, p_src_rec, p_stats);
        if (ret == 0) {
          ldpp_dout(dpp, 20) << __func__ <<"::mark valid_hash in table" << dendl;
          p_table->set_src_mode(&key, src_block_id, src_rec_id, false, true);
        }
      }
      if (p_tgt_rec->s.flags.hash_calculated()) {
        ldpp_dout(dpp, 20) << __func__ <<"::failed: store valid TGT hash" << dendl;
        write_hash_object_attribute(dpp, driver, store, p_tgt_rec, p_stats);
      }
      return 0;
    }

    ret = dedup_object(p_src_rec, p_tgt_rec, src_manifest, tgt_manifest, p_stats,
                       &src_val, src_start_ts, tgt_start_ts);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << __func__ << "::dedup success " << p_src_rec->obj_name << dendl;
      p_stats->deduped_objects++;
      p_stats->deduped_objects_bytes += dedupable_objects_bytes;
      if (p_src_rec->compression_bl.length() > 0 &&
          p_tgt_rec->compression_bl.length() > 0) {
        // count dedup ops between compressed SRC and compressed TGT
        p_stats->deduped_compressed_objects++;
      }
      if (p_tgt_rec->s.flags.is_split_head()) {
        ldpp_dout(dpp, 20) << __func__ <<"::TGT-Split: dedup_bytes="
                           << ondisk_byte_size << dendl;
        p_stats->split_head_dedup_bytes += ondisk_byte_size;
      }

      // mark the SRC object as a providor of a shared manifest
      if (!src_val.has_shared_manifest()) {
        ldpp_dout(dpp, 20) << __func__ << "::mark shared_manifest+valid_hash"<< dendl;
        p_stats->set_shared_manifest_src++;
        // We always set strong hash on SRC during dedup so mark in table!
        p_table->set_src_mode(&key, src_block_id, src_rec_id, true, true);
      }
      else {
        ldpp_dout(dpp, 20) << __func__ << "::SRC object already marked as shared_manifest" << dendl;
      }
    }
    else {
      ldpp_dout(dpp, 10) << __func__ << "::ERR: Failed dedup for "
                         << p_src_rec->bucket_name << "/" << p_src_rec->obj_name << dendl;
      p_stats->failed_dedup++;
    }

    return 0;
  }

#endif // #ifdef FULL_DEDUP_SUPPORT
  //---------------------------------------------------------------------------
  const char* Background::dedup_step_name(dedup_step_t step)
  {
    static const char* names[] = {"STEP_NONE",
                                  "STEP_BUCKET_INDEX_INGRESS",
                                  "STEP_BUILD_TABLE",
                                  "STEP_READ_ATTRIBUTES",
                                  "STEP_REMOVE_DUPLICATES"};
    static const char* undefined_step = "UNDEFINED_STEP";
    if (step >= STEP_NONE && step <= STEP_REMOVE_DUPLICATES) {
      return names[step];
    }
    else {
      return undefined_step;
    }
  }

  //---------------------------------------------------------------------------
  int Background::process_all_slabs(dedup_table_t *p_table,
                                    dedup_step_t step,
                                    md5_shard_t md5_shard,
                                    work_shard_t worker_id,
                                    uint32_t *p_slab_count,
                                    md5_stats_t *p_stats, /* IN-OUT */
                                    disk_block_seq_t *p_disk_block_seq,
                                    remapper_t *remapper)
  {
    char block_buff[sizeof(disk_block_t)];
    const int MAX_OBJ_LOAD_FAILURE = 3;
    const int MAX_BAD_BLOCKS = 2;
    bool      has_more = true;
    uint32_t  seq_number = 0;
    int       failure_count = 0;
    ldpp_dout(dpp, 20) << __func__ << "::" << dedup_step_name(step) << "::worker_id="
                       << worker_id << ", md5_shard=" << md5_shard << dendl;
    *p_slab_count = 0;
    while (has_more) {
      bufferlist bl;
      int ret = load_slab(d_dedup_cluster_ioctx, bl, md5_shard, worker_id, seq_number, dpp);
      if (unlikely(ret < 0)) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR::Failed loading object!! md5_shard=" << md5_shard
                          << ", worker_id=" << worker_id << ", seq_number=" << seq_number
                          << ", failure_count=" << failure_count << dendl;
        // skip to the next SLAB stopping after 3 bad objects
        if (failure_count++ < MAX_OBJ_LOAD_FAILURE) {
          seq_number += DISK_BLOCK_COUNT;
          continue;
        }
        else {
          return ret;
        }
      }

      p_stats->ingress_slabs++;
      (*p_slab_count)++;
      failure_count = 0;
      unsigned slab_rec_count = 0;
      auto bl_itr = bl.cbegin();
      for (uint32_t block_num = 0; block_num < DISK_BLOCK_COUNT; block_num++, seq_number++) {
        disk_block_id_t disk_block_id(worker_id, seq_number);
        const char *p = get_next_data_ptr(bl_itr, block_buff, sizeof(block_buff),
                                          dpp);
        disk_block_t *p_disk_block = (disk_block_t*)p;
        disk_block_header_t *p_header = p_disk_block->get_header();
        p_header->deserialize();
        if (unlikely(p_header->verify(disk_block_id, dpp) != 0)) {
          p_stats->failed_block_load++;
          // move to next block until reaching a valid block
          if (failure_count++ < MAX_BAD_BLOCKS) {
            continue;
          }
          else {
            ldpp_dout(dpp, 1) << __func__ << "::Skipping slab with too many bad blocks::"
                              << (int)md5_shard << ", worker_id=" << (int)worker_id
                              << ", seq_number=" << seq_number << dendl;
            failure_count = 0;
            break;
          }
        }

        if (p_header->rec_count == 0) {
          ldpp_dout(dpp, 20) << __func__ << "::Block #" << block_num
                             << " has an empty header, no more blocks" << dendl;
          has_more = false;
          break;
        }

        for (unsigned rec_id = 0; rec_id < p_header->rec_count; rec_id++) {
          unsigned offset = p_header->rec_offsets[rec_id];
          // We deserialize the record inside the CTOR
          disk_record_t rec(p + offset);
          ret = rec.validate(__func__, dpp, disk_block_id, rec_id, nullptr, p_stats);
          if (unlikely(ret != 0)) {
            p_stats->failed_rec_load++;
            return ret;
          }

          if (step == STEP_BUILD_TABLE) {
            add_record_to_dedup_table(p_table, &rec, disk_block_id, rec_id, p_stats, remapper);
            slab_rec_count++;
          }
#ifdef FULL_DEDUP_SUPPORT
          else if (step == STEP_READ_ATTRIBUTES) {
            read_object_attribute(p_table, &rec, disk_block_id, rec_id, md5_shard,
                                  p_stats, p_disk_block_seq, remapper);
            slab_rec_count++;
          }
          else if (step == STEP_REMOVE_DUPLICATES) {
            try_deduping_record(p_table, &rec, disk_block_id, rec_id, md5_shard,
                                p_stats, remapper);
            slab_rec_count++;
          }
#endif // #ifdef FULL_DEDUP_SUPPORT
          else {
            ceph_abort("unexpected step");
          }
        }

        check_and_update_md5_heartbeat(md5_shard, p_stats->loaded_objects,
                                       p_stats->processed_objects);
        if (unlikely(d_ctl.should_pause())) {
          handle_pause_req(__func__);
        }
        if (unlikely(d_ctl.should_stop())) {
          return -ECANCELED;
        }

        has_more = (p_header->offset == BLOCK_MAGIC);
        if (!has_more) {
          ldpp_dout(dpp, 20) << __func__ << "::No more blocks! block_id=" << disk_block_id
                             << ", rec_count=" << p_header->rec_count << dendl;
          if (unlikely(p_header->offset != LAST_BLOCK_MAGIC)) {
            p_stats->missing_last_block_marker++;
          }
          break;
        }
      }
      ldpp_dout(dpp, 20) <<__func__ << "::slab seq_number=" << seq_number
                         << ", rec_count=" << slab_rec_count << dendl;
    }
    return 0;
  }

  //---------------------------------------------------------------------------
  static void __attribute__ ((noinline))
  show_ingress_bucket_idx_obj(const DoutPrefixProvider *dpp,
                              const parsed_etag_t &parsed_etag,
                              const string &bucket_name,
                              const string &obj_name)
  {
    ldpp_dout(dpp, 20) << __func__ << "::(1)::" << bucket_name << "/" << obj_name
                       << "::num_parts=" << parsed_etag.num_parts
                       << "::ETAG=" << std::hex << parsed_etag.md5_high
                       << parsed_etag.md5_low << std::dec << dendl;
  }

  //---------------------------------------------------------------------------
  int Background::ingress_bucket_idx_single_object(disk_block_array_t         &disk_arr,
                                                   const rgw::sal::Bucket     *p_bucket,
                                                   const rgw_bucket_dir_entry &entry,
                                                   worker_stats_t             *p_worker_stats /*IN-OUT*/)
  {
    parsed_etag_t parsed_etag;
    if (unlikely(!parse_etag_string(entry.meta.etag, &parsed_etag))) {
      p_worker_stats->ingress_corrupted_etag++;
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: corrupted etag:" << entry.meta.etag
                        << "::" << p_bucket->get_name() << "/" << entry.key.name << dendl;
      return -EINVAL;
    }

    if (unlikely((cct->_conf->subsys.should_gather<ceph_subsys_rgw_dedup, 20>()))) {
      show_ingress_bucket_idx_obj(dpp, parsed_etag, p_bucket->get_name(), entry.key.name);
    }

    // ceph store full blocks so need to round up and multiply by block_size
    // use accounted_size which is the logical (uncompressed) size
    // this ensures compressed and uncompressed copies of the same data match
    uint64_t ondisk_byte_size = calc_on_disk_byte_size(entry.meta.accounted_size);
    p_worker_stats->ingress_obj++;
    p_worker_stats->ingress_obj_bytes += ondisk_byte_size;

    // We limit dedup to objects from the same storage_class
    const std::string& storage_class =
      rgw_placement_rule::get_canonical_storage_class(entry.meta.storage_class);
    if (!d_filter.allow_storage_class(storage_class)) {
      ldpp_dout(dpp, 20) << __func__ << "::skip storage_class (filter): "
                         << storage_class << dendl;
      p_worker_stats->ingress_skip_filtered_storage_class++;
      return 0;
    }
    if (storage_class == RGW_STORAGE_CLASS_STANDARD) {
      p_worker_stats->default_storage_class_objs++;
      p_worker_stats->default_storage_class_objs_bytes += ondisk_byte_size;
    }
    else {
      ldpp_dout(dpp, 20) << __func__ << "::" << entry.key.name
                         << "::storage_class:" << entry.meta.storage_class << dendl;
      p_worker_stats->non_default_storage_class_objs++;
      p_worker_stats->non_default_storage_class_objs_bytes += ondisk_byte_size;
    }

    const bool multipart_object = (parsed_etag.num_parts > 0);
    if (entry.meta.size <= d_head_object_size       &&
        !d_pool_supports_truncate                   &&
        storage_class == RGW_STORAGE_CLASS_STANDARD &&
        !multipart_object) {
      // small objects dedup uses split-head which is dependent on truncate support
      ldpp_dout(dpp, 20) << __func__ << "::ingress_skip_no_truncate_support::"
                         << entry.meta.size << dendl;
      p_worker_stats->ingress_skip_no_truncate_support++;
      p_worker_stats->ingress_skip_no_truncate_support_bytes += ondisk_byte_size;
      return 0;
    }

    if (ondisk_byte_size < d_min_obj_size_for_dedup) {
      if (!multipart_object) {
        // dedup is only applied to objects larger than the configured minimum size
        // `rgw_dedup_min_obj_size_for_dedup`
        p_worker_stats->ingress_skip_too_small++;
        p_worker_stats->ingress_skip_too_small_bytes += ondisk_byte_size;
        return 0;
      }
      else {
        // multipart objects are always good candidates for dedup
        // the head object is empty and data is stored only in tail objs
        p_worker_stats->small_multipart_obj++;
      }
    }
    // multipart/single_part counters are for objects being fully processed
    if (multipart_object) {
      p_worker_stats->multipart_objs++;
    }
    else {
      p_worker_stats->single_part_objs++;
    }

    return add_disk_rec_from_bucket_idx(disk_arr, p_bucket, &parsed_etag,
                                        entry.key.name, entry.key.instance,
                                        entry.meta.accounted_size, storage_class,
                                        p_worker_stats);
  }

  //---------------------------------------------------------------------------
  void Background::check_and_update_heartbeat(unsigned shard_id, uint64_t count_a,
                                              uint64_t count_b, const char *prefix)
  {
    utime_t now = ceph_clock_now();
    utime_t time_elapsed = now - d_heart_beat_last_update;
    if (unlikely(time_elapsed.tv.tv_sec >= d_heart_beat_max_elapsed_sec)) {
      ldpp_dout(dpp, 20) << __func__ << "::max_elapsed_sec="
                         << d_heart_beat_max_elapsed_sec << dendl;
      d_heart_beat_last_update = now;
      d_cluster.update_shard_token_heartbeat(store, shard_id, count_a, count_b,
                                             prefix);
    }
  }

  //---------------------------------------------------------------------------
  void Background::check_and_update_worker_heartbeat(work_shard_t worker_id,
                                                     int64_t ingress_obj_count)
  {
    check_and_update_heartbeat(worker_id, ingress_obj_count, 0, WORKER_SHARD_PREFIX);
  }

  //---------------------------------------------------------------------------
  void Background::check_and_update_md5_heartbeat(md5_shard_t md5_id,
                                                  uint64_t load_count,
                                                  uint64_t dedup_count)
  {
    check_and_update_heartbeat(md5_id, load_count, dedup_count, MD5_SHARD_PREFIX);
  }

  //---------------------------------------------------------------------------
  static uint32_t move_to_next_bucket_index_shard(const DoutPrefixProvider* dpp,
                                                  unsigned current_shard,
                                                  unsigned num_work_shards,
                                                  const std::string &bucket_name,
                                                  rgw_obj_index_key *p_marker /* OUT-PARAM */)
  {
    uint32_t next_shard = current_shard + num_work_shards;
    ldpp_dout(dpp, 20) << __func__ << "::" << bucket_name << "::curr_shard="
                       << current_shard << ", next shard=" << next_shard << dendl;
    *p_marker = rgw_obj_index_key(); // reset marker to an empty index
    return next_shard;
  }

  // This function process bucket-index shards of a given @bucket
  // The bucket-index-shards are stored in a group of @oids
  // The @oids are using a simple map from the shard-id to the oid holding bucket-indices
  // We start by processing all bucket-indices owned by this @worker-id
  // Once we are done with a given bucket-index shard we skip to the next
  //      bucket-index-shard owned by this worker-id
  // if (bucket_index_shard % work_id) == 0) -> read and process bucket_index_shard
  // else -> skip bucket_index_shard and don't read it
  //---------------------------------------------------------------------------
  int Background::process_bucket_shards(disk_block_array_t     &disk_arr,
                                        const rgw::sal::Bucket *bucket,
                                        std::map<int, string>  &oids,
                                        librados::IoCtx        &ioctx,
                                        work_shard_t            worker_id,
                                        work_shard_t            num_work_shards,
                                        worker_stats_t         *p_worker_stats /*IN-OUT*/)
  {
    const uint32_t num_shards = oids.size();
    uint32_t current_shard = worker_id;
    rgw_obj_index_key marker; // start with an empty marker
    const string null_prefix, null_delimiter;
    const bool list_versions = true;
    const int max_entries = 1000;
    uint32_t obj_count = 0;

    while (current_shard < num_shards ) {
      check_and_update_worker_heartbeat(worker_id, p_worker_stats->ingress_obj);
      if (unlikely(d_ctl.should_pause())) {
        handle_pause_req(__func__);
      }
      if (unlikely(d_ctl.should_stop())) {
        return -ECANCELED;
      }

      const string& oid = oids[current_shard];
      rgw_cls_list_ret result;
      librados::ObjectReadOperation op;
      d_ctl.bucket_index_throttle.acquire();
      // get bucket-indices of @current_shard
      cls_rgw_bucket_list_op(op, marker, null_prefix, null_delimiter, max_entries,
                             list_versions, &result);
      int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, null_yield);
      if (unlikely(ret < 0)) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed rgw_rados_operate() ret="
                          << ret << "::" << cpp_strerror(-ret) << dendl;
        current_shard = move_to_next_bucket_index_shard(dpp, current_shard, num_work_shards,
                                                        bucket->get_name(), &marker);
        continue;
      }
      obj_count += result.dir.m.size();
      for (auto& entry : result.dir.m) {
        const rgw_bucket_dir_entry& dirent = entry.second;
        // make sure to advance marker in all cases!
        marker = rgw_list_resume_marker(dirent, list_versions);
        ldpp_dout(dpp, 20) << __func__ << "::dirent = " << bucket->get_name() << "/"
                           << marker.name << "::instance=" << marker.instance << dendl;
        if (unlikely((!dirent.exists && !dirent.is_delete_marker()) || !dirent.pending_map.empty())) {
          // TBD: should we bailout ???
          ldpp_dout(dpp, 1) << __func__ << "::ERR: bad dirent::" << bucket->get_name()
                            << "/" << marker.name << "::instance=" << marker.instance << dendl;
          continue;
        }
        else if (unlikely(dirent.is_delete_marker())) {
          ldpp_dout(dpp, 20) << __func__ << "::skip delete_marker::" << bucket->get_name()
                             << "/" << marker.name << "::instance=" << marker.instance << dendl;
          continue;
        }
        ret = ingress_bucket_idx_single_object(disk_arr, bucket, dirent, p_worker_stats);
      }
      // TBD: advance marker only once here!
      if (result.is_truncated) {
        ldpp_dout(dpp, 15) << __func__ << "::[" << current_shard
                           << "]result.is_truncated::count=" << obj_count << dendl;
      }
      else {
        // we reached the end of this shard -> move to the next shard
        current_shard = move_to_next_bucket_index_shard(dpp, current_shard, num_work_shards,
                                                        bucket->get_name(), &marker);
        ldpp_dout(dpp, 15) << __func__ << "::move_to_next_bucket_index_shard::count="
                           << obj_count << "::new_shard=" << current_shard << dendl;
      }
    }
    ldpp_dout(dpp, 15) << __func__ << "::Finished processing Bucket "
                       << bucket->get_name() << ", num_shards=" << num_shards
                       << ", obj_count=" << obj_count << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::ingress_bucket_objects_single_shard(disk_block_array_t &disk_arr,
                                                      const rgw_bucket   &bucket_rec,
                                                      work_shard_t       worker_id,
                                                      work_shard_t       num_work_shards,
                                                      worker_stats_t     *p_worker_stats /*IN-OUT*/)
  {
    unique_ptr<rgw::sal::Bucket> bucket;
    int ret = driver->load_bucket(dpp, bucket_rec, &bucket, null_yield);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: driver->load_bucket(): "
                        << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // the objects of vector buckets are LanceDB files, and are excluded from dedup
    if (bucket->get_info().is_vector()) {
      ldpp_dout(dpp, 10) << __func__ << "::skip vector bucket: "
                         << bucket->get_name() << dendl;
      return 0;
    }

    const std::string bucket_id = bucket->get_key().get_key();
    RGWBucketInfo bucket_info;
    ret = rados->get_bucket_instance_info(bucket_id, bucket_info,
                                          nullptr, nullptr, null_yield, dpp);
    if (unlikely(ret < 0)) {
      if (ret == -ENOENT) {
        // probably a race condition with bucket removal
        ldpp_dout(dpp, 10) << __func__ << "::ret == -ENOENT" << dendl;
        return 0;
      }
      ldpp_dout(dpp, 5) << __func__ << "::ERROR: get_bucket_instance_info(), ret="
                        << ret << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }
    const rgw::bucket_index_layout_generation idx_layout = bucket_info.layout.current_index;
    librados::IoCtx ioctx;
    // objects holding the bucket-listings
    std::map<int, std::string> oids;
    ret = store->svc()->bi_rados->open_bucket_index(dpp, bucket_info, std::nullopt,
                                                    idx_layout, &ioctx, &oids, nullptr);
    if (ret >= 0) {
      // process all the shards in this bucket owned by the worker_id
      return process_bucket_shards(disk_arr, bucket.get(), oids, ioctx, worker_id,
                                   num_work_shards, p_worker_stats);
    }
    else {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: open_bucket_index() ret="
                        << ret << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }
  }

  //---------------------------------------------------------------------------
  static void display_table_stat_counters(const DoutPrefixProvider* dpp,
                                          const md5_stats_t *p_stats)
  {
    uint64_t obj_count_in_shard = (p_stats->big_objs_stat.singleton_count +
                                   p_stats->big_objs_stat.unique_count +
                                   p_stats->big_objs_stat.duplicate_count);

    ldpp_dout(dpp, 10) << "\n>>>>>" << __func__ << "::FINISHED STEP_BUILD_TABLE\n"
                       << "::total_count="      << obj_count_in_shard
                       << "::loaded_objects="   << p_stats->loaded_objects
                       << p_stats->big_objs_stat << dendl;
  }

  //---------------------------------------------------------------------------
  int Background::objects_dedup_single_md5_shard(dedup_table_t *p_table,
                                                 md5_shard_t md5_shard,
                                                 md5_stats_t *p_stats,
                                                 work_shard_t num_work_shards)
  {
    remapper_t remapper(MAX_STORAGE_CLASS_IDX);
    // make sure that the standard storage_class is always in the mapper!
    storage_class_idx_t sc_idx = remapper.remap(RGW_STORAGE_CLASS_STANDARD, dpp,
                                                &p_stats->failed_map_overflow);
    ceph_assert(sc_idx != remapper_t::NULL_IDX);
    std::vector<uint32_t> slab_count_arr(num_work_shards);
    // first load all etags to hashtable to find dedups
    // the entries come from bucket-index and got minimal info (etag, size)
    for (work_shard_t worker_id = 0; worker_id < num_work_shards; worker_id++) {
      process_all_slabs(p_table, STEP_BUILD_TABLE, md5_shard, worker_id,
                        slab_count_arr.data()+worker_id, p_stats, nullptr, &remapper);
      if (unlikely(d_ctl.should_stop())) {
        ldpp_dout(dpp, 5) << __func__ << "::STEP_BUILD_TABLE::STOPPED\n" << dendl;
        return -ECANCELED;
      }
    }
    p_table->count_duplicates(&p_stats->big_objs_stat);
    display_table_stat_counters(dpp, p_stats);

    ldpp_dout(dpp, 10) << __func__ << "::MD5 Loop::" << d_ctl.dedup_type << dendl;
    if (d_ctl.dedup_type != dedup_req_type_t::DEDUP_TYPE_EXEC) {
      for (work_shard_t worker_id = 0; worker_id < num_work_shards; worker_id++) {
        remove_slabs(worker_id, md5_shard, slab_count_arr[worker_id]);
      }
      return 0;
    }

#ifndef FULL_DEDUP_SUPPORT
    // we don't support full dedup with this release
    return 0;
#endif

    p_table->remove_singletons_and_redistribute_keys();
    // The SLABs holds minimal data set brought from the bucket-index
    // Objects participating in DEDUP need to read attributes from the Head-Object
    // TBD  - find a better name than num_work_shards for the combined output
    {
      disk_block_t arr[DISK_BLOCK_COUNT];
      worker_stats_t wstat;
      disk_block_seq_t disk_block_seq(dpp, arr, num_work_shards, md5_shard, &wstat);
      for (work_shard_t worker_id = 0; worker_id < num_work_shards; worker_id++) {
        process_all_slabs(p_table, STEP_READ_ATTRIBUTES, md5_shard, worker_id,
                          slab_count_arr.data()+worker_id, p_stats, &disk_block_seq, &remapper);
        if (unlikely(d_ctl.should_stop())) {
          ldpp_dout(dpp, 5) << __func__ << "::STEP_READ_ATTRIBUTES::STOPPED\n" << dendl;
          return -ECANCELED;
        }
        // we finished processing output SLAB from @worker_id -> remove them
        remove_slabs(worker_id, md5_shard, slab_count_arr[worker_id]);
      }
      disk_block_seq.flush_disk_records(d_dedup_cluster_ioctx, p_stats);
    }

    ldpp_dout(dpp, 10) << __func__ << "::STEP_REMOVE_DUPLICATES::started..." << dendl;
    uint32_t slab_count = 0;
    process_all_slabs(p_table, STEP_REMOVE_DUPLICATES, md5_shard, num_work_shards,
                      &slab_count, p_stats, nullptr, &remapper);
    if (unlikely(d_ctl.should_stop())) {
      ldpp_dout(dpp, 5) << __func__ << "::STEP_REMOVE_DUPLICATES::STOPPED\n" << dendl;
      return -ECANCELED;
    }
    ldpp_dout(dpp, 10) << __func__ << "::STEP_REMOVE_DUPLICATES::finished..." << dendl;
    // remove the special SLAB holding aggragted data
    remove_slabs(num_work_shards, md5_shard, slab_count);
    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::read_bucket_stats(const rgw_bucket &bucket_rec,
                                    uint64_t         *p_num_obj,
                                    uint64_t         *p_size)
  {
    unique_ptr<rgw::sal::Bucket> bucket;
    int ret = driver->load_bucket(dpp, bucket_rec, &bucket, null_yield);
    if (unlikely(ret != 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: driver->load_bucket(): "
                        << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // the objects of vector buckets are LanceDB files, and are excluded from dedup
    if (bucket->get_info().is_vector()) {
      ldpp_dout(dpp, 10) << __func__ << "::skip vector bucket: "
                         << bucket->get_name() << dendl;
      return 0;
    }

    const auto& index = bucket->get_info().get_current_index();
    if (is_layout_indexless(index)) {
      ldpp_dout(dpp, 1) << __func__
                        << "::ERR, indexless buckets do not maintain stats; bucket="
                        << bucket->get_name() << dendl;
      return -EINVAL;
    }

    std::map<RGWObjCategory, RGWStorageStats> stats;
    std::string bucket_ver, master_ver;
    std::string max_marker;
    ret = bucket->read_stats(dpp, null_yield, index, RGW_NO_SHARD, &bucket_ver,
                             &master_ver, stats, &max_marker);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR getting bucket stats bucket="
                        << bucket->get_name() << " ret=" << ret << dendl;
      return ret;
    }

    for (auto itr = stats.begin(); itr != stats.end(); ++itr) {
      RGWStorageStats& s = itr->second;
      ldpp_dout(dpp, 20) << __func__ << "::" << bucket->get_name() << "::"
                         << to_string(itr->first) << "::num_obj=" << s.num_objects
                         << "::size=" << s.size << dendl;
      *p_num_obj += s.num_objects;
      *p_size    += s.size;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  static inline void reset_bucket_counters(uint64_t *p_all_buckets_obj_count,
                                           uint64_t *p_all_buckets_obj_size)
  {
    // reset counters to mark that we don't have the info
    *p_all_buckets_obj_count = 0;
    *p_all_buckets_obj_size  = 0;
  }

  //---------------------------------------------------------------------------
  int Background::collect_all_buckets_stats()
  {
    int ret = 0;
    std::string section("bucket.instance");
    std::string marker;
    constexpr int max_keys = 1000;

    d_all_buckets_obj_count = 0;
    d_all_buckets_obj_size  = 0;

    bool has_more = true;
    while (has_more) {
      void *handle = nullptr;
      ret = driver->meta_list_keys_init(dpp, section, marker, &handle);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: Failed meta_list_keys_init: "
                          << cpp_strerror(-ret) << dendl;
        reset_bucket_counters(&d_all_buckets_obj_count, &d_all_buckets_obj_size);
        return ret;
      }
      std::list<std::string> entries;
      ret = driver->meta_list_keys_next(dpp, handle, max_keys, entries, &has_more);
      if (ret == 0) {
        marker = driver->meta_get_marker(handle);
      }
      driver->meta_list_keys_complete(handle);

      if (ret != 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: failed driver->meta_list_keys_next()" << dendl;
        reset_bucket_counters(&d_all_buckets_obj_count, &d_all_buckets_obj_size);
        return ret;
      }
      for (auto& entry : entries) {
        ldpp_dout(dpp, 20) <<__func__ << "::bucket_name=" << entry << dendl;
        rgw_bucket bucket;
        ret = rgw_bucket_parse_bucket_key(cct, entry, &bucket, nullptr);
        if (unlikely(ret < 0)) {
          ldpp_dout(dpp, 1) << __func__ << "::ERR: Failed rgw_bucket_parse_bucket_key: "
                            << cpp_strerror(-ret) << dendl;
          reset_bucket_counters(&d_all_buckets_obj_count, &d_all_buckets_obj_size);
          return ret;
        }
        ldpp_dout(dpp, 20) <<__func__ << "::bucket=" << bucket << dendl;
        if (!d_filter.allow_bucket(bucket.name)) {
          ldpp_dout(dpp, 10) << __func__ << "::skip bucket (filter): "
                             << bucket.name << dendl;
          continue;
        }
        ret = read_bucket_stats(bucket, &d_all_buckets_obj_count,
                                &d_all_buckets_obj_size);
        if (unlikely(ret != 0)) {
          reset_bucket_counters(&d_all_buckets_obj_count, &d_all_buckets_obj_size);
          return ret;
        }
      }
    }

    ldpp_dout(dpp, 10) <<__func__
                       << "::all_buckets_obj_count=" << d_all_buckets_obj_count
                       << "::all_buckets_obj_size=" << d_all_buckets_obj_size
                       << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::objects_ingress_single_work_shard(work_shard_t worker_id,
                                                    work_shard_t num_work_shards,
                                                    md5_shard_t num_md5_shards,
                                                    worker_stats_t *p_worker_stats,
                                                    uint8_t *raw_mem,
                                                    uint64_t raw_mem_size)
  {
    int ret = 0;
    std::string section("bucket.instance");
    std::string marker;
    constexpr int max_keys = 1000;

    disk_block_array_t disk_arr(dpp, raw_mem, raw_mem_size, worker_id,
                                p_worker_stats, num_md5_shards);
    bool has_more = true;
    while (has_more) {
      if (unlikely(d_ctl.should_stop())) {
        ret = -ECANCELED;
        break;
      }

      void *handle = nullptr;
      ret = driver->meta_list_keys_init(dpp, section, marker, &handle);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: Failed meta_list_keys_init: "
                          << cpp_strerror(-ret) << dendl;
        break;
      }
      std::list<std::string> entries;
      ret = driver->meta_list_keys_next(dpp, handle, max_keys, entries, &has_more);
      if (ret == 0) {
        marker = driver->meta_get_marker(handle);
      }
      driver->meta_list_keys_complete(handle);

      if (ret != 0) {
        ldpp_dout(dpp, 1) << __func__ << "::failed driver->meta_list_keys_next()" << dendl;
        break;
      }
      ldpp_dout(dpp, 20) <<__func__ << "::entries.size()=" << entries.size() << dendl;
      for (auto& entry : entries) {
        ldpp_dout(dpp, 20) <<__func__ << "::bucket_name=" << entry << dendl;
        rgw_bucket bucket;
        int parse_ret = rgw_bucket_parse_bucket_key(cct, entry, &bucket, nullptr);
        if (unlikely(parse_ret < 0)) {
          ldpp_dout(dpp, 1) << __func__ << "::ERR: Failed rgw_bucket_parse_bucket_key: "
                            << cpp_strerror(-parse_ret) << dendl;
          continue;
        }
        ldpp_dout(dpp, 20) <<__func__ << "::bucket=" << bucket << dendl;
        if (!d_filter.allow_bucket(bucket.name)) {
          ldpp_dout(dpp, 10) << __func__ << "::worker_id=" << worker_id
                             << "::skip bucket (filter): " << bucket.name << dendl;
          p_worker_stats->ingress_skip_filtered_bucket++;
          continue;
        }
        int ingress_ret = ingress_bucket_objects_single_shard(disk_arr, bucket, worker_id,
                                                              num_work_shards, p_worker_stats);
        if (unlikely(ingress_ret != 0)) {
          if (d_ctl.should_stop()) {
            ret = -ECANCELED;
            has_more = false;   // break from external loop
            break; // internal loop
          }
          ldpp_dout(dpp, 1) << __func__ << "::Failed ingress_bucket_objects_single_shard()" << dendl;
          continue;
        }
      }
    }

    ldpp_dout(dpp, 20) <<__func__ << "::flush_output_buffers() worker_id="
                       << worker_id << dendl;
    disk_arr.flush_output_buffers(dpp, d_dedup_cluster_ioctx);
    return ret;
  }

  //---------------------------------------------------------------------------
  int Background::remove_slabs(unsigned worker_id, unsigned md5_shard, uint32_t slab_count)
  {
    unsigned failure_count = 0;
    std::vector<std::string> removed_oids;
    removed_oids.reserve(slab_count);

    for (uint32_t slab_id = 0; slab_id < slab_count; slab_id++) {
      uint32_t seq_number = disk_block_id_t::slab_id_to_seq_num(slab_id);
      disk_block_id_t block_id(worker_id, seq_number);
      std::string oid(block_id.get_slab_name(md5_shard));
      ldpp_dout(dpp, 20) << __func__ << "::calling ioctx->remove(" << oid << ")" << dendl;
      int ret = d_dedup_cluster_ioctx.remove(oid);
      if (ret != 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << __func__ << "::ERR Failed ioctx->remove(" << oid << ")" << dendl;
        failure_count++;
      } else {
        removed_oids.push_back(std::move(oid));
      }
    }

    if (rgw::percolator::dedup_enabled(cct) && !d_active_scan_id.empty() && !removed_oids.empty()) {
      std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
      int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
      if (pr == 0 && perc_coord) {
        pr = perc_coord->unregister_slabs(d_active_scan_id, removed_oids);
        if (pr < 0) {
          ldpp_dout(dpp, 5) << __func__ << "::WARNING: percolator unregister_slabs failed ret="
                            << pr << "::" << cpp_strerror(-pr) << dendl;
        }
      }
    }

    return failure_count;
  }

  //---------------------------------------------------------------------------
  int Background::f_ingress_work_shard(unsigned worker_id,
                                       uint8_t *raw_mem,
                                       uint64_t raw_mem_size,
                                       work_shard_t num_work_shards,
                                       md5_shard_t num_md5_shards)
  {
    ldpp_dout(dpp, 20) << __func__ << "::worker_id=" << worker_id << dendl;
    utime_t start_time = ceph_clock_now();
    worker_stats_t worker_stats;
    int ret = objects_ingress_single_work_shard(worker_id, num_work_shards, num_md5_shards,
                                                &worker_stats,raw_mem, raw_mem_size);
    if (ret == 0) {
      worker_stats.duration = ceph_clock_now() - start_time;
      worker_stats.bidx_throttle_sleep_events = d_ctl.bucket_index_throttle.get_sleep_events();
      worker_stats.bidx_throttle_sleep_time_usec = d_ctl.bucket_index_throttle.get_sleep_time_usec();
      d_cluster.mark_work_shard_token_completed(store, worker_id, &worker_stats);
      ldpp_dout(dpp, 10) << "stat counters [worker]:\n" << worker_stats << dendl;
      ldpp_dout(dpp, 10) << "Shard Process Duration   = "
                         << worker_stats.duration << dendl;
    }
    //ldpp_dout(dpp, 0) << __func__ << "::sleep for 2 seconds\n" << dendl;
    //std::this_thread::sleep_for(std::chrono::seconds(2));
    //std::this_thread::sleep_forstd::chrono::microseconds(usec_timeout);
    return ret;
  }

  //---------------------------------------------------------------------------
  int Background::f_dedup_md5_shard(unsigned md5_shard,
                                    uint8_t *raw_mem,
                                    uint64_t raw_mem_size,
                                    work_shard_t num_work_shards,
                                    md5_shard_t num_md5_shards)
  {
    utime_t start_time = ceph_clock_now();
    md5_stats_t md5_stats;
    //DEDUP_DYN_ALLOC
    dedup_table_t table(dpp, d_head_object_size, d_min_obj_size_for_dedup,
                        d_split_head, raw_mem, raw_mem_size);
    int ret = objects_dedup_single_md5_shard(&table, md5_shard, &md5_stats, num_work_shards);
    if (ret == 0) {
      md5_stats.duration = ceph_clock_now() - start_time;
      md5_stats.md_throttle_sleep_events = d_ctl.metadata_access_throttle.get_sleep_events();
      md5_stats.md_throttle_sleep_time_usec = d_ctl.metadata_access_throttle.get_sleep_time_usec();

      d_cluster.mark_md5_shard_token_completed(store, md5_shard, &md5_stats);
      ldpp_dout(dpp, 10) << "stat counters [md5]:\n" << md5_stats << dendl;
      ldpp_dout(dpp, 10) << "Shard Process Duration   = "
                         << md5_stats.duration << dendl;
    }
    return ret;
  }

  //---------------------------------------------------------------------------
  int Background::process_all_shards(bool ingress_work_shards,
                                     int (Background::*func)(unsigned, uint8_t*, uint64_t, work_shard_t, md5_shard_t),
                                     uint8_t *raw_mem,
                                     uint64_t raw_mem_size,
                                     work_shard_t num_work_shards,
                                     md5_shard_t num_md5_shards)
  {
    while (true) {
      d_heart_beat_last_update = ceph_clock_now();
      uint16_t shard_id;
      if (ingress_work_shards) {
        shard_id = d_cluster.get_next_work_shard_token(store, num_work_shards);
      }
      else {
        shard_id = d_cluster.get_next_md5_shard_token(store, num_md5_shards);
      }

      // start with a common error handler
      if (shard_id != NULL_SHARD) {
        ldpp_dout(dpp, 10) << __func__ << "::Got shard_id=" << shard_id << dendl;
        int ret = (this->*func)(shard_id, raw_mem, raw_mem_size, num_work_shards,
                                num_md5_shards);
        if (unlikely(ret != 0)) {
          if (d_ctl.should_stop()) {
            ldpp_dout(dpp, 5) << __func__ << "::stop execution" << dendl;
            return -ECANCELED;
          }
          else {
            ldpp_dout(dpp, 5) << __func__ << "::Skip shard #" << shard_id << dendl;
          }
        }
      }
      else {
        ldpp_dout(dpp, 10) << __func__ << "::finished processing all shards" <<dendl;
        break;
      }
    } // while loop
    return 0;
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]]static int collect_pool_stats(const DoutPrefixProvider* const dpp,
                                                RGWRados* rados,
                                                uint64_t *p_num_objects,
                                                uint64_t *p_num_objects_bytes)
  {
    *p_num_objects       = 0;
    *p_num_objects_bytes = 0;
    list<string> vec;
    vec.push_back("default.rgw.buckets.data");
    map<string,librados::pool_stat_t> stats;
    auto rados_handle = rados->get_rados_handle();
    int ret = rados_handle->get_pool_stats(vec, stats);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << ":ERROR: fetching pool stats: "
                        << cpp_strerror(-ret) << dendl;
      return ret;
    }

    for (auto i = stats.begin(); i != stats.end(); ++i) {
      const char *pool_name = i->first.c_str();
      librados::pool_stat_t& s = i->second;
      // TBD: add support for EC
      // We need to find the user byte size without the added protection
      double replica_level = (double)s.num_object_copies / s.num_objects;
      *p_num_objects       = s.num_objects;
      *p_num_objects_bytes = s.num_bytes / replica_level;
      ldpp_dout(dpp, 10) <<__func__ << "::" << pool_name << "::num_objects="
                         << s.num_objects << "::num_copies=" << s.num_object_copies
                         << "::num_bytes=" << s.num_bytes << "/" << *p_num_objects_bytes << dendl;
    }
    return 0;
  }

  //-------------------------------------------------------------------------------
  //  32B per object-entry in the hashtable
  //  2MB per shard-buffer
  //=============||==============||=========||===================================||
  // Obj Count   || shard count  || memory  ||         calculation               ||
  // ------------||--------------||---------||---------------------------------- ||
  //     1M      ||      4       ||     8MB ||    8MB/32 =  0.25M *   4 =     1M ||
  //     4M      ||      8       ||    16MB ||   16MB/32 =  0.50M *   8 =     4M ||
  //-------------------------------------------------------------------------------
  //    16M      ||     16       ||    32MB ||   32MB/32 =  1.00M *  16 =    16M ||
  //-------------------------------------------------------------------------------
  //    64M      ||     32       ||    64MB ||   64MB/32 =  2.00M *  32 =    64M ||
  //   256M      ||     64       ||   128MB ||  128MB/32 =  4.00M *  64 =   256M ||
  //  1024M(  1G)||    128       ||   256MB ||  256MB/32 =  8.00M * 128 =  1024M ||
  //  4096M(  4G)||    256       ||   512MB ||  512MB/32 = 16M.00 * 256 =  4096M ||
  //-------------------------------------------------------------------------------
  // 16384M( 16G)||    512       ||  1024MB || 1024MB/32 = 32M.00 * 512 = 16384M ||
  // 65536M( 64G)||   1024       ||  2048MB || 2048MB/32 = 64M.00 *1024 = 65536M ||
  //262144M(256G)||   2048       ||  4096MB || 4096MB/32 =128M.00 *2048 =262144M ||
  //-------------||--------------||---------||-----------------------------------||
  //   > 256G    ||  REJECTED    ||   N/A   || Pool exceeds max supported size   ||
  //=============||==============||=========||===================================||

  static md5_shard_t calc_num_md5_shards(uint64_t obj_count)
  {
    // create headroom by allocating space for a 20% bigger system
    // NOTE: all thresholds below compare against the inflated obj_count,
    // not the raw count reported by pool stats.
    obj_count = obj_count + (obj_count/5);

    uint64_t M = 1024 * 1024;
    if (obj_count < 1*M) {
      // less than 1M objects -> use 4 shards (8MB)
      return 4;
    }
    else if (obj_count < 4*M) {
      // less than 4M objects -> use 8 shards (16MB)
      return 8;
    }
    else if (obj_count < 16*M) {
      // less than 16M objects -> use 16 shards (32MB)
      return 16;
    }
    else if (obj_count < 64*M) {
      // less than 64M objects -> use 32 shards (64MB)
      return 32;
    }
    else if (obj_count < 256*M) {
      // less than 256M objects -> use 64 shards (128MB)
      return 64;
    }
    else if (obj_count < 1024*M) {
      // less than 1024M objects -> use 128 shards (256MB)
      return 128;
    }
    else if (obj_count < 4*1024*M) {
      // less than   4B objects -> use 256 shards (512MB)
      return 256;
    }
    else if (obj_count < 16*1024*M) {
      // less than  16B objects -> use 512 shards (1GB)
      return 512;
    }
    else if (obj_count < 64*1024*M) {
      // less than  64B objects -> use 1024 shards (2GB)
      return 1024;
    }
    else if (obj_count < 256*1024*M) {
      // less than 256B objects -> use 2048 shards (4GB)
      return 2048;
    }
    else {
      // Dedup supports systems with up-to ~213 billion user objects per-pool
      // With headroom that translates to about 256B objects
      return MD5_SHARD_HARD_LIMIT + 1;
    }
  }

  //---------------------------------------------------------------------------
  int Background::setup(dedup_epoch_t *p_epoch)
  {
    int ret = collect_all_buckets_stats();
    if (unlikely(ret != 0)) {
      return ret;
    }

    md5_shard_t num_md5_shards = calc_num_md5_shards(d_all_buckets_obj_count);
    if (num_md5_shards > MD5_SHARD_HARD_LIMIT) {
      derr << __func__ << "::Pool has too many objects: ("
           << d_all_buckets_obj_count << ") Max supported is 213 billion" << dendl;
      return -EOVERFLOW;
    }

    num_md5_shards = std::min(num_md5_shards, MAX_MD5_SHARD);
    num_md5_shards = std::max(num_md5_shards, MIN_MD5_SHARD);
    work_shard_t num_work_shards = num_md5_shards;
    num_work_shards = std::min(num_work_shards, MAX_WORK_SHARD);
    num_work_shards = std::max(num_work_shards, MIN_WORK_SHARD);

    ldpp_dout(dpp, 5) << __func__ << "::obj_count=" <<d_all_buckets_obj_count
                      << "::num_md5_shards=" << num_md5_shards
                      << "::num_work_shards=" << num_work_shards << dendl;
    // init handles and create the dedup_pool
    ret = init_rados_access_handles(true);
    if (ret != 0) {
      derr << __func__ << "::failed init_rados_access_handles() ret="
           << ret << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }
    display_ioctx_state(dpp, d_dedup_cluster_ioctx, __func__);

    ret = d_cluster.reset(store, p_epoch, num_work_shards, num_md5_shards);
    if (ret != 0) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed cluster.init()" << dendl;
      return ret;
    }
    d_active_scan_id = rgw::percolator::dedup_make_scan_id(
        p_epoch->serial, p_epoch->time);
    std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
    if (rgw::percolator::dedup_enabled(cct)) {
      int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
      if (pr < 0 || !perc_coord) {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: Percolator coordinator unavailable ret="
                          << pr << dendl;
        d_active_scan_id.clear();
        return pr < 0 ? pr : -ERR_SERVICE_UNAVAILABLE;
      }
    }
    rgw::percolator::set_dedup_scan_context(d_active_scan_id, p_epoch->time, perc_coord);
    remove_stale_slabs(dpp, d_dedup_cluster_ioctx, d_ctl,
                       d_cluster.get_epoch_time(), d_active_scan_id, store);

    if (unlikely(p_epoch->num_work_shards > MAX_WORK_SHARD)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: p_epoch->num_work_shards="
                        << p_epoch->num_work_shards
                        << " is larger than MAX_WORK_SHARD ("
                        << MAX_WORK_SHARD << ")" << dendl;
      return -EOVERFLOW;
    }
    if (unlikely(p_epoch->num_md5_shards > MAX_MD5_SHARD)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: p_epoch->num_md5_shards="
                        << p_epoch->num_md5_shards
                        << " is larger than MAX_MD5_SHARD ("
                        << MAX_MD5_SHARD << ")" << dendl;
      return -EOVERFLOW;
    }

    ldpp_dout(dpp, 10) <<__func__ << "::" << *p_epoch << dendl;
    d_ctl.dedup_type = p_epoch->dedup_type;
    // TBD: replace with a stat-counter
#ifdef FULL_DEDUP_SUPPORT
    ceph_assert(d_ctl.dedup_type == dedup_req_type_t::DEDUP_TYPE_EXEC ||
                d_ctl.dedup_type == dedup_req_type_t::DEDUP_TYPE_ESTIMATE);
#else
    ceph_assert(d_ctl.dedup_type == dedup_req_type_t::DEDUP_TYPE_ESTIMATE);
#endif
    ldpp_dout(dpp, 10) << __func__ << "::" << d_ctl.dedup_type << dendl;

    return 0;
  }

  //---------------------------------------------------------------------------
  int Background::watch_reload(const DoutPrefixProvider* dpp)
  {
    return cluster::watch_reload(store, dpp, &d_watch_handle, &d_watcher_ctx);
  }

  //---------------------------------------------------------------------------
  int Background::unwatch_reload(const DoutPrefixProvider* dpp)
  {
    if (d_watch_handle == 0) {
      // nothing to unwatch
      ldpp_dout(dpp, 1) << "dedup_bg::unwatch_reload(): nothing to watch"
                        << dendl;
      return 0;
    }

    ldpp_dout(dpp, 5) << "dedup_bg::unwatch_reload(): watch_handle="
                      << d_watch_handle << dendl;

    int ret = cluster::unwatch_reload(store, dpp, d_watch_handle);
    if (ret == 0) {
      ldpp_dout(dpp, 5) << "dedup_bg::unwatch_reload():Stopped watching "
                        << "::d_watch_handle=" << d_watch_handle << dendl;
      d_watch_handle = 0;
    }
    return ret;
  }

  //---------------------------------------------------------------------------
  void Background::handle_notify(uint64_t notify_id, uint64_t cookie, bufferlist &bl)
  {
    int ret = 0;
    int32_t urgent_msg = URGENT_MSG_NONE;
    auto bl_iter = bl.cbegin();
    try {
      ceph::decode(urgent_msg, bl_iter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: bad urgent_msg" << dendl;
      cluster::ack_notify(store, dpp, &d_ctl, notify_id, cookie, -EINVAL);
      return;
    }
    ldpp_dout(dpp, 5) << __func__ << "::" << get_urgent_msg_names(urgent_msg) << dendl;

    throttle_msg_t throttle_msg;
    if (urgent_msg == URGENT_MSG_THROTTLE) {
      try {
        decode(throttle_msg, bl_iter);
        ldpp_dout(dpp, 5) << __func__ << "::" << throttle_msg << dendl;
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: bad throttle_msg" << dendl;
        cluster::ack_notify(store, dpp, &d_ctl, notify_id, cookie, -EINVAL);
        return;
      }
    }

    // use lock to prevent concurrent pause/resume requests
    std::unique_lock cond_lock(d_cond_mutex); // [------>open lock block
    if (unlikely(d_ctl.local_urgent_req())) {
      // can't operate when the system is paused/shutdown
      cond_lock.unlock(); // close lock block------>]
      ldpp_dout(dpp, 5) << __func__
                        << "::system is paused/shutdown -> cancel notification" << dendl;
      cluster::ack_notify(store, dpp, &d_ctl, notify_id, cookie, -EBUSY);
      return;
    }

    switch(urgent_msg) {
    case URGENT_MSG_ABORT:
      if (d_ctl.dedup_exec) {
        d_ctl.remote_abort_req = true;
        d_cond.notify_all();
        d_cond.wait(cond_lock, [this]{return d_ctl.remote_aborted || d_ctl.local_urgent_req();});
        d_ctl.remote_aborted ? ret = 0 : ret = -EBUSY;
      }
      else {
        ldpp_dout(dpp, 5) << __func__ << "::inactive dedup->nothing to do" << dendl;
      }
      break;
    case URGENT_MSG_RESTART:
      if (!d_ctl.dedup_exec) {
        // Decode optional filter
        try {
          bool has_filter = false;
          ceph::decode(has_filter, bl_iter);
          if (has_filter) {
            decode(d_filter, bl_iter);
            ldpp_dout(dpp, 5) << __func__ << "::RESTART with filter" << dendl;
          }
          else {
            d_filter = dedup_filter_t{};
          }
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 1) << __func__ << "::ERROR: bad URGENT_MSG_RESTART" << dendl;
          cluster::ack_notify(store, dpp, &d_ctl, notify_id, cookie, -EINVAL);
          return;
        }

        d_ctl.remote_restart_req = true;
        d_cond.notify_all();
      }
      else {
        ldpp_dout(dpp, 5) << __func__ << "::\ncan't restart active dedup\n"<< dendl;
        ret = -EEXIST;
      }
      break;
    case URGENT_MSG_PASUE:
      if (d_ctl.dedup_exec && !d_ctl.remote_paused) {
        d_ctl.remote_pause_req = true;
        d_cond.notify_all();
        d_cond.wait(cond_lock, [this]{return d_ctl.remote_paused || d_ctl.local_urgent_req();});
        d_ctl.remote_paused ? ret = 0 : ret = -EBUSY;
      }
      else {
        if (d_ctl.remote_paused) {
          ldpp_dout(dpp, 5) << __func__ << "::dedup is already paused" << dendl;
        }
        else {
          ldpp_dout(dpp, 5) << __func__ << "::inactive dedup->nothing to do" << dendl;
        }
      }
      break;
    case URGENT_MSG_RESUME:
      if (d_ctl.remote_pause_req || d_ctl.remote_paused) {
        d_ctl.remote_pause_req = false;
        d_ctl.remote_paused = false;
        d_cond.notify_all();
      }
      else {
        ldpp_dout(dpp, 5) << __func__ << "::dedup is not paused->nothing to do" << dendl;
      }
      break;
    case URGENT_MSG_THROTTLE:
      for (auto action : throttle_msg.vec) {
        if (action.op_type == BUCKET_INDEX_OP) {
          d_ctl.bucket_index_throttle.set_max_calls_per_sec(action.limit);
        }
        else if (action.op_type == METADATA_ACCESS_OP) {
          d_ctl.metadata_access_throttle.set_max_calls_per_sec(action.limit);
        }
        else if (action.op_type == STAT) {
          ldpp_dout(dpp, 10) << __func__ << "::Throttle STAT" << dendl;
        }
        else {
          ldpp_dout(dpp, 1) << __func__ << "::unexpected throttle_msg "
                            << action.op_type << dendl;
          ret = -EINVAL;
        }
      }
      break;
    default:
      ldpp_dout(dpp, 1) << __func__ << "::unexpected urgent_msg: "
                        << get_urgent_msg_names(urgent_msg) << dendl;
      ret = -EINVAL;
    }

    cond_lock.unlock(); // close lock block------>]
    cluster::ack_notify(store, dpp, &d_ctl, notify_id, cookie, ret);
  }

  //---------------------------------------------------------------------------
  void Background::start()
  {
    const DoutPrefixProvider* const dpp = &dp;
    ldpp_dout(dpp, 10) <<  __FILE__ << "::" <<__func__ << dendl;
    {
      std::unique_lock pause_lock(d_cond_mutex);
      if (d_ctl.started) {
        // start the thread only once
        ldpp_dout(dpp, 1) << "dedup_bg already started" << dendl;
        return;
      }
      d_ctl.started = true;
    }
    d_runner = std::thread(&Background::run, this);
  }

  //------------------------- --------------------------------------------------
  void Background::shutdown()
  {
    ldpp_dout(dpp, 5) <<__func__ << "::dedup_bg shutdown()" << dendl;
    std::unique_lock cond_lock(d_cond_mutex);
    bool nested_call = false;
    if (d_ctl.shutdown_req) {
      // should never happen!
      ldpp_dout(dpp, 1) <<__func__ << "dedup_bg nested call" << dendl;
      nested_call = true;
    }
    d_ctl.shutdown_req = true;
    d_cond.notify_all();
    ldpp_dout(dpp, 1) <<__func__ << "dedup_bg shutdown waiting..." << dendl;
    d_cond.wait(cond_lock, [this]{return d_ctl.shutdown_done;});
    //cond_lock.unlock();

    if (nested_call) {
      ldpp_dout(dpp, 1) <<__func__ << "::nested call:: repeat notify" << dendl;
      d_cond.notify_all();
    }

    if (d_runner.joinable()) {
      ldpp_dout(dpp, 5) <<__func__ << "::dedup_bg wait join()" << dendl;
      d_runner.join();
      ldpp_dout(dpp, 5) <<__func__ << "::dedup_bg finished join()" << dendl;
    }
    else {
      ldpp_dout(dpp, 5) <<__func__ << "::dedup_bg not joinable()" << dendl;
    }

    d_ctl.reset();
  }

  //---------------------------------------------------------------------------
  void Background::pause()
  {
    display_ioctx_state(dpp, d_dedup_cluster_ioctx, "dedup_bg->pause() request");
    std::unique_lock cond_lock(d_cond_mutex);

    if (d_ctl.local_paused || d_ctl.shutdown_done) {
      cond_lock.unlock();
      ldpp_dout(dpp, 1) <<  __FILE__ << "::" <<__func__
                        << "::dedup_bg is already paused/stopped" << dendl;
      return;
    }

    bool nested_call = false;
    if (d_ctl.local_pause_req) {
      // should never happen!
      ldpp_dout(dpp, 1) <<__func__ << "::nested call" << dendl;
      nested_call = true;
    }
    d_ctl.local_pause_req = true;
    d_cond.notify_all();
    d_cond.wait(cond_lock, [this]{return d_ctl.local_paused||d_ctl.shutdown_done;});
    if (nested_call) {
      ldpp_dout(dpp, 1) << "dedup_bg::nested call:: repeat notify" << dendl;
      d_cond.notify_all();
    }

    // destory open watch request and pool handle before pause() is completed
    unwatch_reload(dpp);
    d_dedup_cluster_ioctx.close();
    ldpp_dout(dpp, 5) << "dedup_bg paused" << dendl;
  }

  //---------------------------------------------------------------------------
  void Background::resume(rgw::sal::Driver* _driver)
  {
    ldpp_dout(dpp, 5) << "dedup_bg->resume()" << dendl;
    // use lock to prevent concurrent pause/resume requests
    std::unique_lock cond_lock(d_cond_mutex);

    if (!d_ctl.local_paused) {
      cond_lock.unlock();
      ldpp_dout(dpp, 5) << "dedup_bg::resume thread is not paused!" << dendl;
      if (_driver != driver) {
        ldpp_dout(dpp, 1) << "dedup_bg attempt to change driver on an active system was refused" << dendl;
      }
      return;
    }

    driver = _driver;
    // can pool change its uid between pause/resume ???
    int ret = init_rados_access_handles(false);
    if (ret != 0) {
      derr << "dedup_bg::resume() failed init_rados_access_handles() ret="
           << ret << "::" << cpp_strerror(-ret) << dendl;
      throw std::runtime_error("Failed init_rados_access_handles()");
    }
    display_ioctx_state(dpp, d_dedup_cluster_ioctx, "dedup_bg->resume() done");

    // pause()/resume() can modify placement compression state
    d_placement_compression_type.clear();

    // create new watch request using the new pool handle
    watch_reload(dpp);
    d_ctl.local_pause_req = false;
    d_ctl.local_paused    = false;

    // wake up threads blocked after seeing pause state
    d_cond.notify_all();
    ldpp_dout(dpp, 5) << "dedup_bg was resumed" << dendl;
  }

  //---------------------------------------------------------------------------
  void Background::handle_pause_req(const char *caller)
  {
    ldpp_dout(dpp, 5) << __func__ << "::caller=" << caller << dendl;
    ldpp_dout(dpp, 5) << __func__ << "::" << d_ctl << dendl;
    while (d_ctl.local_pause_req || d_ctl.local_paused || d_ctl.remote_pause_req || d_ctl.remote_paused) {
      std::unique_lock cond_lock(d_cond_mutex);
      if (d_ctl.should_stop()) {
        ldpp_dout(dpp, 5) << __func__ << "::should_stop!" << dendl;
        return;
      }

      if (d_ctl.local_pause_req) {
        d_ctl.local_pause_req = false;
        d_ctl.local_paused    = true;
      }

      if (d_ctl.remote_pause_req) {
        d_ctl.remote_pause_req = false;
        d_ctl.remote_paused    = true;
      }

      d_cond.notify_all();

      if (d_ctl.local_paused) {
        ldpp_dout(dpp, 10) << __func__ << "::wait on d_ctl.local_paused" << dendl;
        d_cond.wait(cond_lock, [this]{return !d_ctl.local_paused || d_ctl.should_stop() ;});
      }

      if (d_ctl.remote_paused) {
        ldpp_dout(dpp, 10) << __func__ << "::wait on d_ctl.remote_paused" << dendl;
        d_cond.wait(cond_lock, [this]{return !d_ctl.remote_paused || d_ctl.should_stop() || d_ctl.local_pause_req;});
      }
    } // while loop

    ldpp_dout(dpp, 5) << "Dedup background thread resumed!" << dendl;
  }

  //---------------------------------------------------------------------------
  void Background::work_shards_barrier(work_shard_t num_work_shards)
  {
    // Wait for other worker to finish ingress step
    // We can move to the next step even if some token are in failed state
    const unsigned MAX_WAIT_SEC = 120; // wait 2 minutes for failing members
    unsigned ttl = 3;
    unsigned time_elapsed = 0;

    while (true) {
      int ret = d_cluster.all_work_shard_tokens_completed(store, num_work_shards);
      // we start incrementing time_elapsed only after all valid tokens finish
      if (ret == 0 || (time_elapsed > MAX_WAIT_SEC) ) {
        break;
      }

      ldpp_dout(dpp, 10) << __func__ << "::Wait for object ingress completion, ttl="
                         << ttl << " seconds" << dendl;
      {
        // limit the scope of cond_lock
        std::unique_lock cond_lock(d_cond_mutex);
        d_cond.wait_for(cond_lock, std::chrono::seconds(ttl),
                        [this]{return d_ctl.should_stop() || d_ctl.should_pause();});
      }

      if (unlikely(d_ctl.should_pause())) {
        handle_pause_req(__func__);
      }
      if (unlikely(d_ctl.should_stop())) {
        return;
      }

      if (ret != -EAGAIN) {
        // All incomplete tokens are corrupted or in time out state
        // Give them an extra 120 seconds just in case ...
        time_elapsed += ttl;
      }
      // else there are still good tokens in process, wait for them
    }

    ldpp_dout(dpp, 10) << "\n\n==Object Ingress step was completed on all shards==\n"
                       << dendl;
    if (unlikely(d_ctl.should_pause())) {
      handle_pause_req(__func__);
    }
  }

  //---------------------------------------------------------------------------
  static bool all_md5_shards_completed(cluster *p_cluster,
                                       rgw::sal::RadosStore *store,
                                       md5_shard_t num_md5_shards)
  {
    return (p_cluster->all_md5_shard_tokens_completed(store, num_md5_shards) == 0);
  }

  //---------------------------------------------------------------------------
  void Background::md5_shards_barrier(md5_shard_t num_md5_shards)
  {
    // Wait for others to finish step
    unsigned ttl = 3;
    // require that everything completed successfully before completing scan & reaping slabs
    while (!all_md5_shards_completed(&d_cluster, store, num_md5_shards)) {
      ldpp_dout(dpp, 10) << __func__ << "::Wait for md5 completion, ttl="
                         << ttl << " seconds" << dendl;
      {
        // limit the scope of cond_lock
        std::unique_lock cond_lock(d_cond_mutex);
        d_cond.wait_for(cond_lock, std::chrono::seconds(ttl),
                        [this]{return d_ctl.should_stop() || d_ctl.should_pause();});
      }

      if (unlikely(d_ctl.should_pause())) {
        handle_pause_req(__func__);
      }
      if (unlikely(d_ctl.should_stop())) {
        return;
      }
    }

    ldpp_dout(dpp, 10) << "\n\n==MD5 processing was completed on all shards!==\n"
                       << dendl;
    if (unlikely(d_ctl.should_pause())) {
      handle_pause_req(__func__);
    }
  }

  //---------------------------------------------------------------------------
  void Background::run()
  {
    const auto rc = ceph_pthread_setname("dedup_bg");
    ldpp_dout(dpp, 5) << __func__ << "ceph_pthread_setname() ret=" << rc << dendl;

    // 256x8KB=2MB
    const uint64_t PER_SHARD_BUFFER_SIZE = DISK_BLOCK_COUNT *sizeof(disk_block_t);
    ldpp_dout(dpp, 20) <<__func__ << "::dedup::main loop" << dendl;
    bool has_default_placement_pool = false;

    while (!d_ctl.shutdown_req) {
      if (unlikely(d_ctl.should_pause())) {
        handle_pause_req(__func__);
        if (unlikely(d_ctl.should_stop())) {
          ldpp_dout(dpp, 5) <<__func__ << "::stop req after a pause" << dendl;
          d_ctl.dedup_exec = false;
        }
      }

      if (d_ctl.dedup_exec) {
        struct ScanCtxCleanup {
          std::string& scan_id;
          ~ScanCtxCleanup() {
            rgw::percolator::clear_dedup_scan_context();
            scan_id.clear();
          }
        } scan_ctx_guard{d_active_scan_id};

        dedup_epoch_t epoch;
        if (setup(&epoch) != 0) {
          ldpp_dout(dpp, 1) << __func__ << "::failed setup()" << dendl;
          return;
        }

        d_placement_compression_type.clear();
        const rgw_pool& dedup_pool = store->svc()->zone->get_zone_params().dedup_pool;
        int64_t pool_id = rados_handle->pool_lookup(dedup_pool.name.c_str());
        if (pool_id < 0) {
          ldpp_dout(dpp, 1) << __func__ << "::bad pool_id" << dendl;
          return;
        }

        if (!has_default_placement_pool) {
          int ret = detect_pool_alignment(store, dpp, &d_pool_supports_truncate);
          if (ret == 0) {
            has_default_placement_pool = true;
          }
          else if (ret != -ENOENT) {
            ldpp_dout(dpp, 1) << __func__ << "::ERR: Failed detect_pool_alignment -> exit" << dendl;
            return;
          }
          else {
            ldpp_dout(dpp, 1) << __func__ << "::default placement pool does not exist"
                              << " -> There is nothing to dedup yet" << dendl;
          }
        }

        if (has_default_placement_pool) {
          work_shard_t num_work_shards = epoch.num_work_shards;
          md5_shard_t  num_md5_shards  = epoch.num_md5_shards;
          const uint64_t RAW_MEM_SIZE = PER_SHARD_BUFFER_SIZE * num_md5_shards;
          ldpp_dout(dpp, 5) <<__func__ << "::RAW_MEM_SIZE=" << RAW_MEM_SIZE
                            << "::num_work_shards=" << num_work_shards
                            << "::num_md5_shards=" << num_md5_shards << dendl;
          // DEDUP_DYN_ALLOC
          auto raw_mem = std::make_unique<uint8_t[]>(RAW_MEM_SIZE);
          if (raw_mem == nullptr) {
            ldpp_dout(dpp, 1) << "failed slab memory allocation - size=" << RAW_MEM_SIZE << dendl;
            return;
          }

          bool scan_completed = false;
          process_all_shards(true, &Background::f_ingress_work_shard, raw_mem.get(),
                             RAW_MEM_SIZE, num_work_shards, num_md5_shards);
          if (!d_ctl.should_stop()) {
            // Wait for all other workers to finish ingress step
            work_shards_barrier(num_work_shards);
            if (!d_ctl.should_stop()) {
              process_all_shards(false, &Background::f_dedup_md5_shard, raw_mem.get(),
                                 RAW_MEM_SIZE, num_work_shards, num_md5_shards);
              // Wait for all other md5 shards to finish
              md5_shards_barrier(num_md5_shards);
              if (!d_ctl.should_stop()) {
                scan_completed = true;
                // Deterministically complete scan and remove ONLY stale/scan
                // SLABs — NEVER delete the dedup RADOS pool (#74945, #75114).
                if (rgw::percolator::dedup_enabled(cct) && !d_active_scan_id.empty()) {
                  std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
                  int pr = store->getRados()->get_percolator_dedup(dpp, perc_coord);
                  if (pr == 0 && perc_coord) {
                    std::vector<std::string> scan_slabs;
                    pr = perc_coord->complete_scan(d_active_scan_id, &scan_slabs);
                    if (pr < 0) {
                      ldpp_dout(dpp, 5) << __func__ << "::percolator complete_scan failed ret="
                                        << pr << "::" << cpp_strerror(-pr) << dendl;
                    } else if (d_dedup_cluster_ioctx.is_valid()) {
                      for (const std::string& oid : scan_slabs) {
                        if (!rgw::percolator::is_legal_dedup_slab_oid(oid)) {
                          continue;
                        }
                        int r = d_dedup_cluster_ioctx.remove(oid);
                        if (r < 0 && r != -ENOENT) {
                          ldpp_dout(dpp, 5) << __func__ << "::failed removing scan slab "
                                            << oid << "::" << cpp_strerror(-r) << dendl;
                        }
                      }
                    }
                  }
                }
                remove_stale_slabs(dpp, d_dedup_cluster_ioctx, d_ctl,
                                   d_cluster.get_epoch_time(), /*active_scan_id=*/"", store);
              }
            }
            else {
              ldpp_dout(dpp, 5) <<__func__ << "::stop req from barrier" << dendl;
            }
          }
          else {
            ldpp_dout(dpp, 5) <<__func__ << "::stop req from ingress_work_shard" << dendl;
          }

          if (!scan_completed && rgw::percolator::dedup_enabled(cct) && !d_active_scan_id.empty()) {
            std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
            if (store->getRados()->get_percolator_dedup(dpp, perc_coord) == 0 && perc_coord) {
              (void)perc_coord->abort_active_scan(d_active_scan_id);
            }
          }
        }
        else if (rgw::percolator::dedup_enabled(cct) && !d_active_scan_id.empty()) {
          std::shared_ptr<rgw::percolator::DedupCoordinator> perc_coord;
          if (store->getRados()->get_percolator_dedup(dpp, perc_coord) == 0 && perc_coord) {
            (void)perc_coord->complete_scan(d_active_scan_id);
          }
        }
      } // dedup_exec

      std::unique_lock cond_lock(d_cond_mutex);
      d_ctl.dedup_exec = false;
      if (d_ctl.remote_abort_req) {
        d_ctl.remote_aborted = true;

        d_ctl.remote_abort_req = false;
        d_ctl.remote_paused = false;
        d_cond.notify_all();
        ldpp_dout(dpp, 5) << __func__ << "::Dedup was aborted on a remote req" << dendl;
      }
      d_cond.wait(cond_lock, [this]{return d_ctl.remote_restart_req || d_ctl.should_stop() || d_ctl.should_pause();});
      if (!d_ctl.should_stop() && !d_ctl.should_pause()) {
        if (d_cluster.can_start_new_scan(store)) {
          d_ctl.dedup_exec = true;
          d_ctl.remote_aborted = false;
          d_ctl.remote_paused = false;
          d_ctl.remote_restart_req = false;
          d_cond.notify_all();
        }
      }else if (d_ctl.should_stop()) {
        ldpp_dout(dpp, 5) << "main loop::should_stop::" << d_ctl << dendl;
      }
      else {
        ldpp_dout(dpp, 5) << "main loop::should_pause::" << d_ctl << dendl;
      }
    }
    d_ctl.shutdown_done = true;
    d_cond.notify_all();
    // shutdown
    ldpp_dout(dpp, 5) << __func__ << "::Dedup background thread stopped" << dendl;
  }

}; //namespace rgw::dedup
