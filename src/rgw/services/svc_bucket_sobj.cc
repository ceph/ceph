// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include "svc_bucket_sobj.h"
#include "svc_zone.h"
#include "svc_sys_obj.h"
#include "svc_sys_obj_cache.h"
#include "svc_bi.h"
#include "svc_mdlog.h"
#include "svc_sync_modules.h"

#include "rgw_bucket.h"
#include "rgw_metadata_lister.h"
#include "rgw_string.h"
#include "driver/rados/rgw_tools.h"
#include "driver/rados/rgw_percolator_bucket.h"
#include "rgw_zone.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// convert bucket instance oids back to the tenant/ format for metadata keys.
// it's safe to parse 'tenant:' only for oids, because they won't contain the
// optional :shard at the end
std::string RGWSI_Bucket_SObj::instance_meta_key_to_oid(const std::string& metadata_key) const
{
  const auto& prefix = instance_oid_prefix();
  std::string oid = string_cat_reserve(prefix, metadata_key);

  // replace tenant/ with tenant:
  auto c = oid.find('/', prefix.size());
  if (c != string::npos) {
    oid[c] = ':';
  }

  return oid;
}

// convert bucket instance oids back to the tenant/ format for metadata keys.
// it's safe to parse 'tenant:' only for oids, because they won't contain the
// optional :shard at the end
std::string RGWSI_Bucket_SObj::instance_oid_to_meta_key(const std::string& oid) const
{
  const auto prefix_size = instance_oid_prefix().size();
  if (oid.size() < prefix_size) { /* just sanity check */
    return string();
  }

  std::string key = oid.substr(prefix_size);

  // find first : (could be tenant:bucket or bucket:instance)
  auto c = key.find(':');
  if (c != string::npos) {
    // if we find another :, the first one was for tenant
    if (key.find(':', c + 1) != string::npos) {
      key[c] = '/';
    }
  }

  return key;
}

RGWSI_Bucket_SObj::RGWSI_Bucket_SObj(CephContext *cct): RGWSI_Bucket(cct) {
}

RGWSI_Bucket_SObj::~RGWSI_Bucket_SObj() {
}

void RGWSI_Bucket_SObj::init(RGWSI_Zone *_zone_svc, RGWSI_SysObj *_sysobj_svc,
                             RGWSI_SysObj_Cache *_cache_svc, RGWSI_BucketIndex *_bi,
                             RGWSI_MDLog* mdlog_svc,
                             RGWSI_SyncModules *_sync_modules_svc,
                             RGWSI_Bucket_Sync *_bucket_sync_svc)
{
  svc.bucket = this;
  svc.zone = _zone_svc;
  svc.sysobj = _sysobj_svc;
  svc.cache = _cache_svc;
  svc.bi = _bi;
  svc.mdlog = mdlog_svc;
  svc.sync_modules = _sync_modules_svc;
  svc.bucket_sync = _bucket_sync_svc;
}

int RGWSI_Bucket_SObj::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  binfo_cache.reset(new RGWChainedCacheImpl<bucket_info_cache_entry>);
  binfo_cache->init(svc.cache);
  return 0;
}


class BucketEntrypointLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // bucket entrypoints and instances share a namespace, so filter out the
    // instances based on prefix
    constexpr auto filter = [] (const std::string& oid) {
                              return oid.starts_with('.');
                            };
    // 'oids' is mutable so we can move its elements instead of copying
    std::remove_copy_if(std::make_move_iterator(oids.begin()),
                        std::make_move_iterator(oids.end()),
                        std::back_inserter(keys), filter);
  }
};

const std::string& RGWSI_Bucket_SObj::instance_oid_prefix() const
{
  static const std::string instance_oid_prefix = ".bucket.meta.";
  return instance_oid_prefix;
}

const rgw_pool& RGWSI_Bucket_SObj::get_entrypoint_pool() const
{
  return svc.zone->get_zone_params().domain_root;
}

const rgw_pool& RGWSI_Bucket_SObj::get_instance_pool() const
{
  // Bucket ids distinguish S3 and vector instances, even for the same name.
  // Only their entrypoints need separate namespaces.
  return svc.zone->get_zone_params().domain_root;
}

int RGWSI_Bucket_SObj::create_entrypoint_lister(
    const DoutPrefixProvider* dpp,
    const std::string& marker,
    std::unique_ptr<RGWMetadataLister>& lister)
{
  const rgw_pool& pool = get_entrypoint_pool();
  auto p = std::make_unique<BucketEntrypointLister>(svc.sysobj->get_pool(pool));
  int r = p->init(dpp, marker, ""); // empty prefix
  if (r < 0) {
    return r;
  }
  lister = std::move(p);
  return 0;
}

const rgw_pool& RGWSI_VectorBucket_SObj::get_entrypoint_pool() const
{
  return svc.zone->get_zone_params().vector_pool;
}

class BucketInstanceLister : public RGWMetadataLister {
  const RGWSI_Bucket_SObj* const bucket_sobj;
 public:
  BucketInstanceLister(RGWSI_SysObj::Pool pool, const RGWSI_Bucket_SObj* _bucket_sobj) :
    RGWMetadataLister(pool),
    bucket_sobj(_bucket_sobj) {}
  ~BucketInstanceLister() override = default;

  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // transform instance oids to metadata keys
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   [this](const std::string& oid) {
                     return bucket_sobj->instance_oid_to_meta_key(oid);
                   });
  }
};

int RGWSI_Bucket_SObj::create_instance_lister(
    const DoutPrefixProvider* dpp,
    const std::string& marker,
    std::unique_ptr<RGWMetadataLister>& lister)
{
  const rgw_pool& pool = get_instance_pool();
  auto p = std::make_unique<BucketInstanceLister>(svc.sysobj->get_pool(pool), this);
  int r = p->init(dpp, marker, instance_oid_prefix());
  if (r < 0) {
    return r;
  }
  lister = std::move(p);
  return 0;
}

int RGWSI_Bucket_SObj::read_bucket_entrypoint_info(const string& key,
                                                   RGWBucketEntryPoint *entry_point,
                                                   RGWObjVersionTracker *objv_tracker,
                                                   real_time *pmtime,
                                                   map<string, bufferlist> *pattrs,
                                                   optional_yield y,
                                                   const DoutPrefixProvider *dpp,
                                                   rgw_cache_entry_info *cache_info,
                                                   boost::optional<obj_version> refresh_version)
{
  const rgw_pool& pool = get_entrypoint_pool();

  if (rgw::percolator::bucket_reshard_enabled(cct) &&
      pool == svc.zone->get_zone_params().domain_root) {
    std::shared_ptr<rados::percolator::Client> cli;
    std::string perc_pool;
    int cr = rgw::percolator::get_bucket_client(cct, cli, perc_pool);
    if (cr < 0 || !cli) {
      ldpp_dout(dpp, 0) << "ERROR: percolator client unavailable in read_bucket_entrypoint_info("
                        << key << "): " << cr << dendl;
      return (cr < 0) ? cr : -ERR_SERVICE_UNAVAILABLE;
    }
    std::string tenant, name;
    rgw::percolator::parse_entrypoint_meta_key(key, tenant, name);
    rgw::percolator::ReadState st = rgw::percolator::ReadState::ABSENT;
    int pr = rgw::percolator::read_bucket_ep(
        *cli, perc_pool, tenant, name, entry_point, pattrs, pmtime, st);
    if (pr < 0) {
      ldpp_dout(dpp, 0) << "ERROR: percolator read_bucket_ep(" << key
                        << ") failed: " << pr << dendl;
      return pr;
    }
    if (st == rgw::percolator::ReadState::FOUND) {
      if (objv_tracker) {
        objv_tracker->clear();
      }
      return 0;
    }
    if (st == rgw::percolator::ReadState::DELETED) {
      return -ENOENT;
    }
    // ReadState::ABSENT -> upgrade-safe fallback to legacy RADOS object
  }

  bufferlist bl;
  int ret = rgw_get_system_obj(svc.sysobj, pool, key, bl,
                               objv_tracker, pmtime, y, dpp,
                               pattrs, cache_info, refresh_version);
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    decode(*entry_point, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode buffer info, caught buffer::error" << dendl;
    return -EIO;
  }
  return 0;
}


int RGWSI_Bucket_SObj::complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv) {
  return svc.mdlog->complete_entry(dpp, y, section, key, objv);
}

int RGWSI_Bucket_SObj::store_bucket_entrypoint_info(const string& key,
                                                    RGWBucketEntryPoint& info,
                                                    bool exclusive,
                                                    real_time mtime,
                                                    const map<string, bufferlist> *pattrs,
                                                    RGWObjVersionTracker *objv_tracker,
                                                    optional_yield y,
                                                    const DoutPrefixProvider *dpp)
{
  bufferlist bl;
  encode(info, bl);

  const rgw_pool& pool = get_entrypoint_pool();
  int ret = rgw_put_system_obj(dpp, svc.sysobj, pool, key, bl, exclusive,
                               objv_tracker, mtime, y, pattrs);
  if (ret < 0) {
    return ret;
  }

  return complete_entry(dpp, y, "bucket", key, objv_tracker);
}

int RGWSI_Bucket_SObj::remove_bucket_entrypoint_info(const string& key,
                                                     RGWObjVersionTracker *objv_tracker,
                                                     optional_yield y,
                                                     const DoutPrefixProvider *dpp)
{
  const rgw_pool& pool = get_entrypoint_pool();
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, key, objv_tracker, y);
  if (ret < 0) {
    return ret;
  }

  return complete_entry(dpp, y, "bucket", key, objv_tracker);
}

int RGWSI_Bucket_SObj::read_bucket_instance_info(const string& key,
                                                 RGWBucketInfo *info,
                                                 real_time *pmtime, map<string, bufferlist> *pattrs,
                                                 optional_yield y,
                                                 const DoutPrefixProvider *dpp,
                                                 rgw_cache_entry_info *cache_info,
                                                 boost::optional<obj_version> refresh_version)
{
  string cache_key("bi/");
  cache_key.append(key);

  if (rgw::percolator::bucket_reshard_enabled(cct) &&
      get_entrypoint_pool() == svc.zone->get_zone_params().domain_root) {
    const std::string bucket_id = rgw::percolator::parse_bi_meta_key_bucket_id(key);
    if (!bucket_id.empty()) {
      std::shared_ptr<rados::percolator::Client> cli;
      std::string perc_pool;
      int cr = rgw::percolator::get_bucket_client(cct, cli, perc_pool);
      if (cr < 0 || !cli) {
        ldpp_dout(dpp, 0) << "ERROR: percolator client unavailable in read_bucket_instance_info("
                          << key << "): " << cr << dendl;
        return (cr < 0) ? cr : -ERR_SERVICE_UNAVAILABLE;
      }
      rgw::percolator::ReadState st = rgw::percolator::ReadState::ABSENT;
      int pr = rgw::percolator::read_bucket_inst(
          *cli, perc_pool, bucket_id, info, pattrs, pmtime, st);
      if (pr < 0) {
        ldpp_dout(dpp, 0) << "ERROR: percolator read_bucket_inst(" << key
                          << ") failed: " << pr << dendl;
        return pr;
      }
      if (st == rgw::percolator::ReadState::FOUND) {
        return 0;
      }
      if (st == rgw::percolator::ReadState::DELETED) {
        binfo_cache->invalidate(cache_key);
        return -ENOENT;
      }
      // ReadState::ABSENT -> upgrade-safe fallback to legacy RADOS/cache
    }
  }

  if (auto e = binfo_cache->find(cache_key)) {
    if (refresh_version &&
        e->info.objv_tracker.read_version.compare(&(*refresh_version))) {
      ldpp_dout(dpp, -1) << "WARNING: The bucket info cache is inconsistent. This is "
        << "a failure that should be debugged. I am a nice machine, "
        << "so I will try to recover." << dendl;
      binfo_cache->invalidate(cache_key);
    } else {
      *info = e->info;
      if (pattrs)
	*pattrs = e->attrs;
      if (pmtime)
	*pmtime = e->mtime;
      return 0;
    }
  }

  bucket_info_cache_entry e;
  rgw_cache_entry_info ci;

  int ret = do_read_bucket_instance_info(key, &e.info, &e.mtime, &e.attrs,
                                         &ci, refresh_version, y, dpp);
  *info = e.info;

  if (ret < 0) {
    if (ret != -ENOENT) {
      ldpp_dout(dpp, -1) << "ERROR: do_read_bucket_instance_info failed: " << ret << dendl;
    } else {
      ldpp_dout(dpp, 20) << "do_read_bucket_instance_info, bucket instance not found (key=" << key << ")" << dendl;
    }
    return ret;
  }

  if (pmtime) {
    *pmtime = e.mtime;
  }
  if (pattrs) {
    *pattrs = e.attrs;
  }
  if (cache_info) {
    *cache_info = ci;
  }

  /* chain to only bucket instance and *not* bucket entrypoint */
  if (!binfo_cache->put(dpp, svc.cache, cache_key, &e, {&ci})) {
    ldpp_dout(dpp, 20) << "couldn't put binfo cache entry, might have raced with data changes" << dendl;
  }

  if (refresh_version &&
      refresh_version->compare(&info->objv_tracker.read_version)) {
    ldpp_dout(dpp, -1) << "WARNING: The OSD has the same version I have. Something may "
               << "have gone squirrelly. An administrator may have forced a "
               << "change; otherwise there is a problem somewhere." << dendl;
  }

  return 0;
}

int RGWSI_Bucket_SObj::do_read_bucket_instance_info(const string& key,
                                                    RGWBucketInfo *info,
                                                    real_time *pmtime, map<string, bufferlist> *pattrs,
                                                    rgw_cache_entry_info *cache_info,
                                                    boost::optional<obj_version> refresh_version,
                                                    optional_yield y,
                                                    const DoutPrefixProvider *dpp)
{
  const rgw_pool& pool = get_instance_pool();
  const std::string oid = instance_meta_key_to_oid(key);
  bufferlist bl;
  RGWObjVersionTracker objv;

  int ret = rgw_get_system_obj(svc.sysobj, pool, oid, bl, &objv, pmtime, y,
                               dpp, pattrs, cache_info, refresh_version);
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    decode(*info, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode buffer info, caught buffer::error" << dendl;
    return -EIO;
  }
  info->objv_tracker = objv;
  return 0;
}

int RGWSI_Bucket_SObj::read_bucket_info(const rgw_bucket& bucket,
                                        RGWBucketInfo *info,
                                        real_time *pmtime,
                                        map<string, bufferlist> *pattrs,
                                        boost::optional<obj_version> refresh_version,
                                        optional_yield y,
                                        const DoutPrefixProvider *dpp)
{
  rgw_cache_entry_info cache_info;

  if (!bucket.bucket_id.empty()) {
    return read_bucket_instance_info(get_bi_meta_key(bucket), info,
                                     pmtime, pattrs, y, dpp,
                                     &cache_info, refresh_version);
  }

  string bucket_entry = get_entrypoint_meta_key(bucket);
  string cache_key("b/");
  cache_key.append(bucket_entry);

  if (rgw::percolator::bucket_reshard_enabled(cct) &&
      get_entrypoint_pool() == svc.zone->get_zone_params().domain_root) {
    std::shared_ptr<rados::percolator::Client> cli;
    std::string perc_pool;
    int cr = rgw::percolator::get_bucket_client(cct, cli, perc_pool);
    if (cr < 0 || !cli) {
      ldpp_dout(dpp, 0) << "ERROR: percolator client unavailable in read_bucket_info("
                        << bucket_entry << "): " << cr << dendl;
      return (cr < 0) ? cr : -ERR_SERVICE_UNAVAILABLE;
    }

    enum class PercBucketReadResult {
      ABSENT,
      FOUND,
      DELETED,
    };
    PercBucketReadResult res = PercBucketReadResult::ABSENT;
    RGWBucketInfo perc_info;
    map<string, bufferlist> perc_attrs;
    real_time perc_mtime;

    int pr = rgw::percolator::bucket_run_read_txn(
        *cli, [&](rados::percolator::Txn& txn) -> int {
          res = PercBucketReadResult::ABSENT;
          bufferlist ep_bl;
          rgw::percolator::ReadState ep_st = rgw::percolator::ReadState::ABSENT;
          int gr = rgw::percolator::txn_get_state(
              txn, perc_pool, rgw::percolator::bucket_ep_oid(bucket),
              "ep", ep_bl, ep_st);
          if (gr < 0) {
            return gr;
          }
          if (ep_st == rgw::percolator::ReadState::DELETED) {
            res = PercBucketReadResult::DELETED;
            return 0;
          }
          if (ep_st == rgw::percolator::ReadState::FOUND) {
            RGWBucketEntryPoint ep;
            gr = rgw::percolator::decode_ep_record(ep_bl, &ep);
            if (gr < 0) {
              return gr;
            }
            if (ep.has_bucket_info) {
              perc_info = ep.old_bucket_info;
              perc_info.bucket.tenant = bucket.tenant;
              res = PercBucketReadResult::FOUND;
              return 0;
            }
            if (!ep.bucket.bucket_id.empty()) {
              bufferlist inst_bl;
              rgw::percolator::ReadState inst_st = rgw::percolator::ReadState::ABSENT;
              gr = rgw::percolator::txn_get_state(
                  txn, perc_pool, rgw::percolator::bucket_inst_oid(ep.bucket.bucket_id),
                  "inst", inst_bl, inst_st);
              if (gr < 0) {
                return gr;
              }
              if (inst_st == rgw::percolator::ReadState::FOUND) {
                gr = rgw::percolator::decode_inst_record(
                    inst_bl, &perc_info, pattrs ? &perc_attrs : nullptr,
                    pmtime ? &perc_mtime : nullptr);
                if (gr < 0) {
                  return gr;
                }
                res = PercBucketReadResult::FOUND;
                return 0;
              }
              if (inst_st == rgw::percolator::ReadState::DELETED) {
                res = PercBucketReadResult::DELETED;
                return 0;
              }
            }
          }
          return 0;
        });
    if (pr < 0) {
      return pr;
    }
    if (res == PercBucketReadResult::DELETED) {
      binfo_cache->invalidate(cache_key);
      info->bucket = bucket;
      return -ENOENT;
    }
    if (res == PercBucketReadResult::FOUND) {
      *info = std::move(perc_info);
      if (pattrs) {
        *pattrs = std::move(perc_attrs);
      }
      if (pmtime) {
        *pmtime = perc_mtime;
      }
      return 0;
    }
    // ReadState::ABSENT -> upgrade-safe fallback to legacy RADOS/cache
  }

  if (auto e = binfo_cache->find(cache_key)) {
    bool found_version = (bucket.bucket_id.empty() ||
                          bucket.bucket_id == e->info.bucket.bucket_id);

    if (!found_version ||
        (refresh_version &&
         e->info.objv_tracker.read_version.compare(&(*refresh_version)))) {
      ldpp_dout(dpp, -1) << "WARNING: The bucket info cache is inconsistent. This is "
        << "a failure that should be debugged. I am a nice machine, "
        << "so I will try to recover." << dendl;
      binfo_cache->invalidate(cache_key);
    } else {
      *info = e->info;
      if (pattrs)
	*pattrs = e->attrs;
      if (pmtime)
	*pmtime = e->mtime;
      return 0;
    }
  }

  RGWBucketEntryPoint entry_point;
  real_time ep_mtime;
  RGWObjVersionTracker ot;
  rgw_cache_entry_info entry_cache_info;
  int ret = read_bucket_entrypoint_info(bucket_entry, &entry_point, &ot,
                                        &ep_mtime, pattrs, y, dpp,
                                        &entry_cache_info, refresh_version);
  if (ret < 0) {
    /* only init these fields */
    info->bucket = bucket;
    return ret;
  }

  if (entry_point.has_bucket_info) {
    *info = entry_point.old_bucket_info;
    info->bucket.tenant = bucket.tenant;
    ldpp_dout(dpp, 20) << "rgw_get_bucket_info: old bucket info, bucket=" << info->bucket << " owner " << info->owner << dendl;
    return 0;
  }

  /* data is in the bucket instance object, we need to get attributes from there, clear everything
   * that we got
   */
  if (pattrs) {
    pattrs->clear();
  }

  ldpp_dout(dpp, 20) << "rgw_get_bucket_info: bucket instance: " << entry_point.bucket << dendl;


  /* read bucket instance info */

  bucket_info_cache_entry e;

  ret = read_bucket_instance_info(get_bi_meta_key(entry_point.bucket),
                                  &e.info, &e.mtime, &e.attrs, y, dpp,
                                  &cache_info, refresh_version);
  *info = e.info;
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: read_bucket_instance_from_oid failed: " << ret << dendl;
    info->bucket = bucket;
    // XXX and why return anything in case of an error anyway?
    return ret;
  }

  if (pmtime)
    *pmtime = e.mtime;
  if (pattrs)
    *pattrs = e.attrs;

  /* chain to both bucket entry point and bucket instance */
  if (!binfo_cache->put(dpp, svc.cache, cache_key, &e, {&entry_cache_info, &cache_info})) {
    ldpp_dout(dpp, 20) << "couldn't put binfo cache entry, might have raced with data changes" << dendl;
  }

  if (refresh_version &&
      refresh_version->compare(&info->objv_tracker.read_version)) {
    ldpp_dout(dpp, -1) << "WARNING: The OSD has the same version I have. Something may "
               << "have gone squirrelly. An administrator may have forced a "
               << "change; otherwise there is a problem somewhere." << dendl;
  }

  return 0;
}


int RGWSI_Bucket_SObj::store_bucket_instance_info(const string& key,
                                                  RGWBucketInfo& info,
                                                  std::optional<RGWBucketInfo *> orig_info,
                                                  bool exclusive,
                                                  real_time mtime,
                                                  const map<string, bufferlist> *pattrs,
                                                  optional_yield y,
                                                  const DoutPrefixProvider *dpp)
{
  bufferlist bl;
  encode(info, bl);

  /*
   * we might need some special handling if overwriting
   */
  RGWBucketInfo shared_bucket_info;
  if (!orig_info && !exclusive) {  /* if exclusive, we're going to fail when try
                                      to overwrite, so the whole check here is moot */
    /*
     * we're here because orig_info wasn't passed in
     * we don't have info about what was there before, so need to fetch first
     */
    int r  = read_bucket_instance_info(key, &shared_bucket_info,
                                       nullptr, nullptr, y, dpp,
                                       nullptr, boost::none);
    if (r < 0) {
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_bucket_instance_info() of key=" << key << " returned r=" << r << dendl;
        return r;
      }
    } else {
      orig_info = &shared_bucket_info;
    }
  }

  if (orig_info && *orig_info && !exclusive) {
    int r = svc.bi->handle_overwrite(dpp, info, *(orig_info.value()), y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): svc.bi->handle_overwrite() of key=" << key << " returned r=" << r << dendl;
      return r;
    }
  }

  const rgw_pool& pool = get_instance_pool();
  const std::string oid = instance_meta_key_to_oid(key);
  int ret = rgw_put_system_obj(dpp, svc.sysobj, pool, oid, bl, exclusive,
                               &info.objv_tracker, mtime, y, pattrs);
  if (ret >= 0) {
    // Shared instance storage also allows writes through the S3 bucket service.
    // Vector metadata must remain local regardless of which service wrote it.
    if (info.is_vector()) {
      return 0;
    }
    int r = complete_entry(dpp, y, "bucket.instance",
                                      key, &info.objv_tracker);
    if (r < 0) {
      return r;
    }

    r = svc.bucket_sync->handle_bi_update(dpp, info, orig_info.value_or(nullptr), y);
    if (r < 0) {
      return r;
    }
  } else if (ret == -EEXIST) {
    /* well, if it's exclusive we shouldn't overwrite it, because we might race with another
     * bucket operation on this specific bucket (e.g., being synced from the master), but
     * since bucket instance meta object is unique for this specific bucket instance, we don't
     * need to return an error.
     * A scenario where we'd get -EEXIST here, is in a multi-zone config, we're not on the
     * master, creating a bucket, sending bucket creation to the master, we create the bucket
     * locally, while in the sync thread we sync the new bucket.
     */
    ret = 0;
  }

  if (ret < 0) {
    return ret;
  }

  return ret;
}

int RGWSI_Bucket_SObj::remove_bucket_instance_info(const string& key,
                                                   const RGWBucketInfo& info,
                                                   RGWObjVersionTracker *objv_tracker,
                                                   optional_yield y,
                                                   const DoutPrefixProvider *dpp)
{
  const rgw_pool& pool = get_instance_pool();
  const std::string oid = instance_meta_key_to_oid(key);
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, oid, objv_tracker, y);
  if (ret < 0 &&
      ret != -ENOENT) {
    return ret;
  }

  if (info.is_vector()) {
    return 0;
  }

  int r = svc.bucket_sync->handle_bi_removal(dpp, info, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update bucket instance sync index: r=" << r << dendl;
    /* returning success as index is just keeping hints, so will keep extra hints,
     * but bucket removal succeeded
     */
  }

  return 0;
}

int RGWSI_Bucket_SObj::read_bucket_stats(const RGWBucketInfo& bucket_info,
                                         RGWBucketEnt *ent,
                                         optional_yield y,
                                         const DoutPrefixProvider *dpp)
{
  ent->count = 0;
  ent->size = 0;
  ent->size_rounded = 0;

  vector<rgw_bucket_dir_header> headers;

  int r = svc.bi->read_stats(dpp, bucket_info, ent, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_stats returned r=" << r << dendl;
    return r;
  }

  return 0;
}

int RGWSI_Bucket_SObj::read_bucket_stats(const rgw_bucket& bucket,
                                         RGWBucketEnt *ent,
                                         optional_yield y,
                                         const DoutPrefixProvider *dpp)
{
  RGWBucketInfo bucket_info;
  int ret = read_bucket_info(bucket, &bucket_info, &ent->modification_time, nullptr, boost::none, y, dpp);
  if (ret < 0) {
    return ret;
  }

  return read_bucket_stats(bucket_info, ent, y, dpp);
}

int RGWSI_Bucket_SObj::read_buckets_stats(std::vector<RGWBucketEnt>& buckets,
                                          optional_yield y,
                                          const DoutPrefixProvider *dpp)
{
  for (auto& ent : buckets) {
    int r = read_bucket_stats(ent.bucket, &ent, y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_bucket_stats returned r=" << r << dendl;
      return r;
    }
  }

  return buckets.size();
}

int RGWSI_VectorBucket_SObj::complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv) {
  // vector buckets are not synced between the zones of a zonegroup, so their
  // changes are not written to the metadata log
  return 0;
}
