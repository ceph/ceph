// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <array>
#include <errno.h>
#include <iostream>
#include <sstream>
#include <string>


#include "auth/Crypto.h"

#include "common/armor.h"
#include "common/ceph_json.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/Formatter.h"
#include "common/errno.h"

#include "global/global_init.h"

#include "include/utime.h"
#include "include/str_list.h"

#include "rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_log.h"
#include "rgw_formats.h"
#include "rgw_usage.h"
#include "rgw_object_expirer_core.h"
#include "rgw_zone.h"
#include "rgw_notify.h"
#include "rgw_restore_types.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"
#include "services/svc_bi_rados.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/timeindex/cls_timeindex_client.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

static string objexp_lock_name = "gc_process";

static string objexp_hint_get_shardname(int shard_num)
{
  char buf[64];
  snprintf(buf, sizeof(buf), "obj_delete_at_hint.%010u", (unsigned)shard_num);
  return buf;
}

static int objexp_key_shard(const rgw_obj_index_key& key, int num_shards)
{
  string obj_key = key.name + key.instance;
  return RGWSI_BucketIndex_RADOS::bucket_shard_index(obj_key, num_shards);
}

static string objexp_hint_get_keyext(const string& tenant_name,
                                     const string& bucket_name,
                                     const string& bucket_id,
                                     const rgw_obj_key& obj_key) {
  return tenant_name + (tenant_name.empty() ? "" : ":") + bucket_name + ":" + bucket_id +
    ":" + obj_key.name + ":" + obj_key.instance;
}

static void objexp_get_shard(int shard_num,
                             string *shard)
{
  *shard = objexp_hint_get_shardname(shard_num);
}

static int objexp_hint_parse(const DoutPrefixProvider *dpp, CephContext *cct, cls_timeindex_entry &ti_entry,
                             objexp_hint_entry *hint_entry)
{
  try
   {
    auto iter = ti_entry.value.cbegin();
    decode(*hint_entry, iter);
    if (!iter.end()) {
      return -EIO;
    }
   }
  catch (const buffer::error&)
   {
    ldpp_dout(dpp, 0) << "ERROR: couldn't decode object expiration hint" << dendl;
    return -EIO;
   }

  return 0;
}

int RGWObjExpStore::objexp_hint_add(const DoutPrefixProvider *dpp, 
                              const ceph::real_time& delete_at,
                              const string& tenant_name,
                              const string& bucket_name,
                              const string& bucket_id,
                              const rgw_obj_index_key& obj_key)
{
  const string keyext = objexp_hint_get_keyext(tenant_name, bucket_name,
          bucket_id, obj_key);
  objexp_hint_entry he = {
      .tenant = tenant_name,
      .bucket_name = bucket_name,
      .bucket_id = bucket_id,
      .obj_key = obj_key,
      .exp_time = delete_at };
  bufferlist hebl;
  encode(he, hebl);
  librados::ObjectWriteOperation op;
  cls_timeindex_add(op, utime_t(delete_at), keyext, hebl);

  string shard_name = objexp_hint_get_shardname(objexp_key_shard(obj_key, cct->_conf->rgw_objexp_hints_num_shards));
  rgw_rados_ref obj;
  int r = rgw_get_rados_ref(dpp, store.get_rados_handle(),
			    { store.svc.zone->get_zone_params().log_pool,
			      shard_name },
			    &obj);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open obj=" << obj << " (r=" << r << ")" << dendl;
    return r;
  }
  return obj.operate(dpp, std::move(op), null_yield);
}

int RGWObjExpStore::objexp_hint_list(const DoutPrefixProvider *dpp, 
                               const string& oid,
                               const ceph::real_time& start_time,
                               const ceph::real_time& end_time,
                               const int max_entries,
                               const string& marker,
                               list<cls_timeindex_entry>& entries, /* out */
                               string *out_marker,                 /* out */
                               bool *truncated)                    /* out */
{
  librados::ObjectReadOperation op;
  cls_timeindex_list(op, utime_t(start_time), utime_t(end_time), marker, max_entries, entries,
        out_marker, truncated);

  rgw_rados_ref obj;
  int r = rgw_get_rados_ref(dpp, store.get_rados_handle(),
			    { store.svc.zone->get_zone_params().log_pool,
			      oid }, &obj);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open obj=" << obj << " (r=" << r << ")" << dendl;
    return r;
  }
  bufferlist obl;
  int ret = obj.operate(dpp, std::move(op), &obl, null_yield);

  if ((ret < 0 ) && (ret != -ENOENT)) {
    return ret;
  }

  if ((ret == -ENOENT) && truncated) {
    *truncated = false;
  }

  return 0;
}

static int cls_timeindex_trim_repeat(const DoutPrefixProvider *dpp, 
                                rgw_rados_ref ref,
                                const string& oid,
                                const utime_t& from_time,
                                const utime_t& to_time,
                                const string& from_marker,
                                const string& to_marker, optional_yield y)
{
  bool done = false;
  do {
    librados::ObjectWriteOperation op;
    cls_timeindex_trim(op, from_time, to_time, from_marker, to_marker);
    int r = rgw_rados_operate(dpp, ref.ioctx, oid, std::move(op), null_yield);
    if (r == -ENODATA)
      done = true;
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

int RGWObjExpStore::objexp_hint_trim(const DoutPrefixProvider *dpp, 
                               const string& oid,
                               const ceph::real_time& start_time,
                               const ceph::real_time& end_time,
                               const string& from_marker,
                               const string& to_marker, optional_yield y)
{
  rgw_rados_ref ref;
  auto ret = rgw_get_rados_ref(dpp, store.get_rados_handle(),
			       {store.svc.zone->get_zone_params().log_pool, oid},
			       &ref);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open oid="
		      << oid << " (r=" << ret << ")" << dendl;
    return ret;
  }
  ret = cls_timeindex_trim_repeat(dpp, ref, oid, utime_t(start_time), utime_t(end_time),
				  from_marker, to_marker, y);
  if ((ret < 0 ) && (ret != -ENOENT)) {
    return ret;
  }

  return 0;
}

int RGWObjectExpirer::garbage_single_object(const DoutPrefixProvider *dpp, objexp_hint_entry& hint)
{
  RGWBucketInfo bucket;
  map<string, bufferlist> bucket_attrs;
  const rgw_bucket identity {hint.tenant, hint.bucket_name, hint.bucket_id};
  const auto params = RGWBucketCtl::BucketInstance::GetParams().set_attrs(&bucket_attrs);
  const int loaded = hint.bucket_id.empty()
    ? store.ctl.bucket->read_bucket_info(identity, &bucket, null_yield, dpp, params)
    : store.ctl.bucket->read_bucket_instance_info(identity, &bucket, null_yield, dpp, params);
  if (loaded < 0) {
    return loaded == -ENOENT ? -ERR_PRECONDITION_FAILED : loaded;
  }

  rgw_obj_key key = hint.obj_key;
  if (key.instance.empty() && bucket.versioned()) {
    key.instance = "null";
  }
  rgw_obj object {bucket.bucket, key};
  if (key.have_null_instance()) {
    object.key.instance.clear();
  }
  RGWObjectCtx context {nullptr};
  context.set_atomic(object, true);
  RGWObjState *state = nullptr;
  RGWObjManifest *manifest = nullptr;
  const int observed = store.get_obj_state(
    dpp, &context, bucket, object, &state, &manifest, false, null_yield);
  if (observed < 0) {
    return observed;
  }
  if (!state->exists) {
    return -ERR_PRECONDITION_FAILED;
  }
  const auto deadline = state->attrset.find(RGW_ATTR_DELETE_AT);
  if (deadline == state->attrset.end()) {
    return -ERR_PRECONDITION_FAILED;
  }

  try
   {
    utime_t delete_at;
    auto input = deadline->second.cbegin();
    decode(delete_at, input);
    if (!input.end()) {
      return -EIO;
    }
    if (delete_at.is_zero() || delete_at > ceph_clock_now() ||
        delete_at.to_real_time() != hint.exp_time) {
      return -ERR_PRECONDITION_FAILED;
    }

    auto restore_type = rgw::restore::RGWRestoreType::None;
    if (const auto found = state->attrset.find(RGW_ATTR_RESTORE_TYPE);
        found != state->attrset.end()) {
      auto input = found->second.cbegin();
      decode(restore_type, input);
      if (!input.end() || rgw::restore::rgw_restore_type_dump(restore_type).empty()) {
        return -EIO;
      }
    }
    if (restore_type != rgw::restore::RGWRestoreType::Temporary) {
      // Keep the explicit null identity: an empty instance would create a delete marker.
      RGWRados::Object target {&store, bucket, context, rgw_obj {bucket.bucket, key}};
      RGWRados::Object::Delete deletion {&target};
      deletion.params.bucket_owner = bucket.owner;
      deletion.params.versioning_status = bucket.versioning_status();
      deletion.params.null_verid = key.have_null_instance();
      deletion.params.expiration_time = hint.exp_time;
      ldpp_dout(dpp, 20) << "Object expiration native: delete " << key << dendl;
      return deletion.delete_obj(null_yield, dpp, true, false, false);
    }

    if (!manifest || !manifest->is_tier_type_s3()) {
      return -EIO;
    }
    const auto acl = state->attrset.find(RGW_ATTR_ACL);
    if (acl == state->attrset.end()) {
      return -EIO;
    }
    RGWAccessControlPolicy policy;
    auto owner_input = acl->second.cbegin();
    policy.decode_owner(owner_input);

    RGWObjTier tier;
    manifest->get_tier_config(&tier);
    const rgw_placement_rule placement {manifest->get_head_placement_rule(), tier.name};
    RGWObjManifest stub;
    stub.set_tier_type(manifest->get_tier_type());
    stub.set_tier_config(tier);
    stub.set_head(placement, object, 0);
    stub.set_tail_placement(placement, object.bucket);
    stub.set_obj_size(0);

    auto attrs = state->attrset;
    RGWRados::Object target {&store, bucket, context, object};
    target.set_versioning_disabled(!bucket.versioning_enabled());
    RGWRados::Object::Write publication {&target};
    bufferlist empty;
    publication.meta.modify_tail = true;
    publication.meta.flags = PUT_OBJ_CREATE;
    publication.meta.category = RGWObjCategory::CloudTiered;
    publication.meta.data = &empty;
    publication.meta.manifest = &stub;
    publication.meta.set_mtime = state->mtime;
    publication.meta.owner = policy.get_owner();
    publication.meta.bucket_owner = bucket.owner;
    publication.meta.head_version = state->epoch;
    if (const auto found = attrs.find(RGW_ATTR_RESTORE_VERSIONED_EPOCH); found != attrs.end()) {
      uint64_t epoch;
      auto input = found->second.cbegin();
      decode(epoch, input);
      if (!input.end()) {
        return -EIO;
      }
      publication.meta.olh_epoch = epoch;
    }

    string etag;
    if (const auto found = attrs.find(RGW_ATTR_ETAG); found != attrs.end()) {
      etag = rgw_bl_str(found->second);
    }
    rgw::notify::reservation_t notification {
      *dpp, store, bucket, bucket_attrs, key, attrs,
      "rgw restore", bucket.bucket.tenant, "0", null_yield
    };
    attrs.erase(RGW_ATTR_RESTORE_STATUS);
    attrs.erase(RGW_ATTR_RESTORE_TYPE);
    attrs.erase(RGW_ATTR_RESTORE_TIME);
    attrs.erase(RGW_ATTR_RESTORE_EXPIRY_DATE);
    attrs.erase(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
    attrs.erase(RGW_ATTR_RESTORE_VERSIONED_EPOCH);
    attrs.erase(RGW_ATTR_DELETE_AT);
    bufferlist storage_class;
    storage_class.append(tier.name);
    attrs[RGW_ATTR_STORAGE_CLASS] = std::move(storage_class);
    bufferlist internal_mtime;
    const auto now = ceph::real_clock::now();
    encode(now, internal_mtime);
    attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(internal_mtime);

    ldpp_dout(dpp, 20) << "Object expiration native: temporary Restore " << key << dendl;
    jspan_context trace {false, false};
    const req_context rctx {dpp, null_yield, nullptr};
    const int published = publication.write_meta(0, 0, attrs, rctx, trace, false);
    if (published < 0) {
      return published;
    }
    const std::array events {rgw::notify::ObjectRestoreExpired};
    int delivered = rgw::notify::publish_reserve(dpp, events, notification, nullptr);
    if (delivered >= 0) {
      delivered = rgw::notify::publish_commit(nullptr, 0, now, etag, key.instance, notification, dpp);
    }
    if (delivered < 0) {
      // Preserve the existing best-effort event policy; durable intent remains separate work.
      ldpp_dout(dpp, -1) << "Object expiration notification failed: " << key
                         << ", ret=" << delivered << dendl;
    }
    return 0;
   }
  catch (const buffer::error&)
   {
    ldpp_dout(dpp, 0) << "ERROR: invalid expiration metadata for " << key << dendl;
    return -EIO;
   }
}

void RGWObjectExpirer::garbage_chunk(const DoutPrefixProvider *dpp, 
                                  list<cls_timeindex_entry>& entries,      /* in  */
                                  bool& need_trim)                         /* out */
{
  need_trim = false;

  for (list<cls_timeindex_entry>::iterator iter = entries.begin();
       iter != entries.end();
       ++iter)
  {
    objexp_hint_entry hint;
    ldpp_dout(dpp, 15) << "got removal hint for: " << iter->key_ts.sec() \
        << " - " << iter->key_ext << dendl;

    int ret = objexp_hint_parse(dpp, store.ctx(), *iter, &hint);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "cannot parse removal hint for " << hint.obj_key << dendl;
      return;
    }

    /* PRECOND_FAILED simply means that our hint is not valid.
     * We can silently ignore that and move forward. */
    ret = garbage_single_object(dpp, hint);
    if (ret == -ERR_PRECONDITION_FAILED) {
      ldpp_dout(dpp, 15) << "not actual hint for object: " << hint.obj_key << dendl;
    }
    if (ret < 0 && ret != -ERR_PRECONDITION_FAILED) {
      ldpp_dout(dpp, 1) << "cannot remove expired object: " << hint.obj_key << dendl;
      need_trim = false;
      return;
    }
  }

  need_trim = !entries.empty();
}

int RGWObjectExpirer::trim_chunk(const DoutPrefixProvider *dpp,
                                  const string& shard,
                                  const utime_t& from,
                                  const utime_t& to,
                                  const string& from_marker,
                                  const string& to_marker, optional_yield y)
{
  ldpp_dout(dpp, 20) << "trying to trim removal hints to=" << to
                          << ", to_marker=" << to_marker << dendl;

  real_time rt_from = from.to_real_time();
  real_time rt_to = to.to_real_time();

  int ret = exp_store.objexp_hint_trim(dpp, shard, rt_from, rt_to,
                                       from_marker, to_marker, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR during trim: " << ret << dendl;
  }

  return ret;
}

bool RGWObjectExpirer::process_single_shard(const DoutPrefixProvider *dpp, 
                                            const string& shard,
                                            const utime_t& last_run,
                                            const utime_t& round_start, optional_yield y)
{
  string marker;
  string out_marker;
  bool truncated = false;
  bool done = true;

  CephContext *cct = store.ctx();
  int num_entries = cct->_conf->rgw_objexp_chunk_size;

  int max_secs = cct->_conf->rgw_objexp_gc_interval;
  if (max_secs <= 0 || num_entries <= 0) {
    return false;
  }
  utime_t end = ceph_clock_now();
  end += max_secs;

  rados::cls::lock::Lock l(objexp_lock_name);

  utime_t time(max_secs, 0);
  l.set_duration(time);

  int ret = l.lock_exclusive(&store.objexp_pool_ctx, shard);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << "(): failed to acquire lock on " << shard << dendl;
    return false;
  }

  do {
    real_time rt_last = last_run.to_real_time();
    real_time rt_start = round_start.to_real_time();

    list<cls_timeindex_entry> entries;
    ret = exp_store.objexp_hint_list(dpp, shard, rt_last, rt_start,
                                     num_entries, marker, entries,
                                     &out_marker, &truncated);
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "cannot get removal hints from shard: " << shard
                     << dendl;
      done = false;
      break;
    }

    bool need_trim;
    garbage_chunk(dpp, entries, need_trim);

    if (!entries.empty() && !need_trim) {
      done = false;
      break;
    }
    if (need_trim && trim_chunk(dpp, shard, last_run, round_start, marker, out_marker, y) < 0) {
      done = false;
      break;
    }

    utime_t now = ceph_clock_now();
    if (now >= end) {
      done = false;
      break;
    }

    marker = out_marker;
  } while (truncated);

  const int unlocked = l.unlock(&store.objexp_pool_ctx, shard);
  return done && unlocked >= 0;
}

/* Returns true if all shards have been processed successfully. */
bool RGWObjectExpirer::inspect_all_shards(const DoutPrefixProvider *dpp, 
                                          const utime_t& last_run,
                                          const utime_t& round_start, optional_yield y)
{
  CephContext * const cct = store.ctx();
  int num_shards = cct->_conf->rgw_objexp_hints_num_shards;
  bool all_done = true;

  for (int i = 0; i < num_shards; i++) {
    string shard;
    objexp_get_shard(i, &shard);

    ldpp_dout(dpp, 20) << "processing shard = " << shard << dendl;

    if (! process_single_shard(dpp, shard, last_run, round_start, y)) {
      all_done = false;
    }
  }

  return all_done;
}

bool RGWObjectExpirer::going_down()
{
  return down_flag;
}

void RGWObjectExpirer::start_processor()
{
  worker = new OEWorker(store.ctx(), this);
  worker->create("rgw_obj_expirer");
}

void RGWObjectExpirer::stop_processor()
{
  down_flag = true;
  if (worker) {
    worker->stop();
    worker->join();
  }
  delete worker;
  worker = NULL;
}

void *RGWObjectExpirer::OEWorker::entry() {
  utime_t last_run;
  do {
    utime_t start = ceph_clock_now();
    ldpp_dout(this, 2) << "object expiration: start" << dendl;
    if (oe->inspect_all_shards(this, last_run, start, null_yield)) {
      /* All shards have been processed properly. Next time we can start
       * from this moment. */
      last_run = start;
    }
    ldpp_dout(this, 2) << "object expiration: stop" << dendl;


    if (oe->going_down())
      break;

    utime_t end = ceph_clock_now();
    end -= start;
    int secs = cct->_conf->rgw_objexp_gc_interval;

    if (secs <= end.sec())
      continue; // next round

    secs -= end.sec();

    std::unique_lock l{lock};
    cond.wait_for(l, std::chrono::seconds(secs));
  } while (!oe->going_down());

  return NULL;
}

void RGWObjectExpirer::OEWorker::stop()
{
  std::lock_guard l{lock};
  cond.notify_all();
}

CephContext *RGWObjectExpirer::OEWorker::get_cct() const 
{ 
  return cct; 
}

unsigned RGWObjectExpirer::OEWorker::get_subsys() const 
{
    return dout_subsys;
}

std::ostream& RGWObjectExpirer::OEWorker::gen_prefix(std::ostream& out) const 
{ 
  return out << "rgw object expirer Worker thread: "; 
}
