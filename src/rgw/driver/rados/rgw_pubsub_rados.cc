// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_pubsub_rados.h"

#include <cerrno>
#include <string>
#include <utility>

#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_cache.h"
#include "services/svc_zone.h"

#include "rgw_common.h"
#include "rgw_pubsub.h"
#include "rgw_rados.h"
#include "rgw_tools.h"
#include "rgw_zone.h"
#include "rgw_zone_features.h"
#include "topic.h"

namespace rgw::pubsub::rados {
namespace {

int read_topic_v2(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  std::string_view tenant,
  std::string_view name,
  rgw_pubsub_topic& topic,
  RGWObjVersionTracker *objv_tracker,
  optional_yield y)
{
  const auto& zone = rados.svc.zone->get_zone_params();
  const auto key = get_topic_metadata_key(tenant, name);

  return rgwrados::topic::read(
    &dpp, y, *rados.svc.sysobj, rados.svc.cache, zone, key,
    topic, *rados.ctl.meta.topic_cache, nullptr, objv_tracker);
}

} // namespace

std::string bucket_topics_oid(const RGWBucketInfo& bucket)
{
  const auto& key = bucket.bucket;

  return std::string {topics_prefix} + key.tenant +
    std::string {bucket_topics_infix} + key.name + "/" + key.marker;
}

std::string account_topics_oid(const std::string_view tenant)
{
  auto oid = std::string {topics_prefix};
  oid.append(tenant);

  return oid;
}

int read_bucket_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const RGWBucketInfo& bucket,
  rgw_pubsub_bucket_topics& topics,
  RGWObjVersionTracker *objv_tracker,
  optional_yield y)
{
  const auto oid = bucket_topics_oid(bucket);
  const auto cache_key =
    rados.svc.zone->get_zone_params().log_pool.to_str() + oid;
  auto *const cache = rados.get_topic_cache();

  if (auto entry = cache->find(cache_key)) {
    topics = entry->info;
    return 0;
  }

  bufferlist data;
  rgw_cache_entry_info cache_info;
  const auto ret = rgw_get_system_obj(
    rados.svc.sysobj,
    rados.svc.zone->get_zone_params().log_pool,
    oid, data, objv_tracker, nullptr, y, &dpp, nullptr, &cache_info);

  if (ret < 0) {
    return ret;
  }

  auto cursor = data.cbegin();

  try {
    decode(topics, cursor);
  } catch (const buffer::error& e) {
    ldpp_dout(&dpp, 20)
      << "failed to decode bucket notifications from oid: " << oid
      << ". for bucket: " << bucket.bucket.name
      << ". error: " << e.what() << dendl;
    return -EIO;
  }

  pubsub_bucket_topics_entry entry;
  entry.info = topics;

  if (!cache->put(&dpp, rados.svc.cache, cache_key, &entry, {&cache_info})) {
    ldpp_dout(&dpp, 10)
      << "couldn't put bucket topics cache entry" << dendl;
  }

  return 0;
}

int read_account_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const std::string_view tenant,
  rgw_pubsub_topics& topics,
  RGWObjVersionTracker *objv_tracker,
  optional_yield y)
{
  const auto oid = account_topics_oid(tenant);
  bufferlist data;
  const auto ret = rgw_get_system_obj(
    rados.svc.sysobj,
    rados.svc.zone->get_zone_params().log_pool,
    oid, data, objv_tracker, nullptr, y, &dpp, nullptr);

  if (ret < 0) {
    return ret;
  }

  auto cursor = data.cbegin();

  try {
    decode(topics, cursor);
  } catch (const buffer::error& e) {
    ldpp_dout(&dpp, 20)
      << "failed to decode topics from oid: " << oid
      << ". error: " << e.what() << dendl;
    return -EIO;
  }

  return 0;
}

int stat_account_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const std::string_view tenant,
  optional_yield y)
{
  return rgw_stat_system_obj(
    &dpp, rados.svc.sysobj,
    rados.svc.zone->get_zone_params().log_pool,
    account_topics_oid(tenant), nullptr, nullptr, nullptr, y, nullptr);
}

int read_topic(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const std::string_view tenant,
  const std::string_view name,
  rgw_pubsub_topic& topic,
  optional_yield y)
{
  if (all_zonegroups_support(*rados.svc.site, zone_features::notification_v2) &&
      -ENOENT == stat_account_topics(rados, dpp, tenant, y)) {
    return read_topic_v2(
      rados, dpp, tenant, name, topic, nullptr, y);
  }

  rgw_pubsub_topics topics;
  const auto ret = read_account_topics(
    rados, dpp, tenant, topics, nullptr, y);

  if (ret < 0) {
    return ret;
  }

  const auto topic_entry = topics.topics.find(std::string {name});
  if (topic_entry == std::end(topics.topics)) {
    return -ENOENT;
  }

  topic = topic_entry->second;
  return 0;
}

} // namespace rgw::pubsub::rados
