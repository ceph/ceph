// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_restore_rados.h"
#include "rgw_restore_events.h"

#include "rgw_cloud_tier.h"
#include "rgw_bucket.h"
#include "rgw_notify.h"
#include "rgw_obj_manifest.h"
#include "rgw_rados.h"
#include "rgw_rest_conn.h"
#include "rgw_zone.h"
#include "services/svc_zone.h"

#include <array>
#include <cerrno>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#define dout_subsys ceph_subsys_rgw

namespace rgw::restore {

namespace {

auto restore_source_for(const RGWZoneGroup& zonegroup, const RGWBucketInfo& bucket,
                         const rgw_obj_key& key, const RGWZoneGroupPlacementTier& tier)
  -> std::expected<rgw_obj, int>
{
  const auto& owner = bucket.owner;
  const std::string *owner_id = std::get_if<rgw_account_id>(&owner);
  if (const auto user = std::get_if<rgw_user>(&owner)) {
    owner_id = &user->id;
  }
  if (!owner_id) {
    return std::unexpected(-EIO);
  }
  const auto& s3 = tier.t.s3;
  rgw_bucket remote_bucket;
  remote_bucket.name = s3.make_target_bucket_name(
    zonegroup.get_name(), tier.storage_class, bucket.bucket.name, bucket.bucket.tenant, *owner_id);
  return rgw_obj {remote_bucket, rgw_obj_key {cloud_tier::target_object_name(
    bucket.bucket, key, key.instance.empty(), s3.target_by_bucket, tier.retain_current_version)}};
}

} // anonymous namespace

auto make_restore_intent(CephContext& cct, const RGWZoneGroup& zonegroup,
                         const RGWBucketInfo& bucket, const rgw_obj_key& key,
                         const std::map<std::string, bufferlist>& attrs,
                         const RGWZoneGroupPlacementTier& tier)
  -> std::expected<restore_intent, int>
{
  const auto tag = attrs.find(RGW_ATTR_ID_TAG);
  if (tag == attrs.end() || tag->second.length() == 0 || !tier.is_tier_type_s3() ||
      zonegroup.get_id().empty() || bucket.bucket.bucket_id.empty() || key.name.empty()) {
    return std::unexpected(-EINVAL);
  }
  auto source = restore_source_for(zonegroup, bucket, key, tier);
  if (!source) {
    return std::unexpected(source.error());
  }
  return restore_intent {
    std::string {restore_attempt_prefix} + gen_rand_alphanumeric(&cct, 32), tag->second, tier,
    std::move(*source), rgw_placement_rule {bucket.placement_rule, tier.storage_class},
    zonegroup.get_id()
  };
}

auto cloud_tier_for(const RGWZoneGroup& zonegroup, rgw_placement_rule placement,
                    const std::map<std::string, bufferlist>& attrs)
  -> std::expected<std::reference_wrapper<const RGWZoneGroupPlacementTier>, int>
{
  if (const auto storage = attrs.find(RGW_ATTR_STORAGE_CLASS); storage != attrs.end()) {
    placement.storage_class = storage->second.to_str();
  }
  const auto target = zonegroup.placement_targets.find(placement.name);
  if (target == zonegroup.placement_targets.end()) {
    return std::unexpected(-ENOENT);
  }
  const auto tier = target->second.tier_targets.find(placement.storage_class);
  if (tier == target->second.tier_targets.end()) {
    return std::unexpected(-ENOENT);
  }
  if (!tier->second.is_tier_type_s3()) {
    return std::unexpected(-EINVAL);
  }
  return std::cref(tier->second);
}

auto make_restore_intent(const DoutPrefixProvider& dpp, RGWRados& store,
                         const RGWZoneGroup& zonegroup,
                         const RGWBucketInfo& bucket, const rgw_obj_key& key,
                         const std::map<std::string, bufferlist>& attrs,
                         const RGWZoneGroupPlacementTier& tier, optional_yield y)
  -> std::expected<restore_intent, int>
{
  auto intent = make_restore_intent(*store.ctx(), zonegroup, bucket, key, attrs, tier);
  if (!intent) {
    return intent;
  }
  rgw_obj object {bucket.bucket, key};
  if (object.key.have_null_instance()) {
    object.key.instance.clear();
  }
  intent->completion_head.emplace();
  if (!store.obj_to_raw(bucket.placement_rule, object, &*intent->completion_head)) {
    return std::unexpected(-EINVAL);
  }
  std::map<std::string, buffer::list> observed;
  std::uint64_t epoch = 0;
  const int ret = store.raw_obj_stat(&dpp, *intent->completion_head,
    nullptr, nullptr, &epoch, &observed, nullptr, nullptr, y);
  if (ret < 0) {
    return std::unexpected(ret);
  }
  const auto tag = observed.find(RGW_ATTR_ID_TAG);
  if (0 == epoch || std::end(observed) == tag || tag->second != intent->source_tag) {
    return std::unexpected(-ECANCELED);
  }
  intent->source_epoch = epoch;
  return intent;
}

int restore_object(const DoutPrefixProvider *dpp, RGWRados& store,
                    const RGWZoneGroupPlacementTier& tier, const object_target target,
                    const std::optional<std::uint64_t> days, bool& in_progress,
                    std::uint64_t& size, optional_yield y)
{
  if (!tier.is_tier_type_s3()) {
    return -EINVAL;
  }

  const rgw_obj object {target.bucket.bucket, target.key};
  if (target.completion) {
    auto canonical = object;
    if (canonical.key.have_null_instance()) {
      canonical.key.instance.clear();
    }
    rgw_raw_obj head;
    if (!store.obj_to_raw(target.bucket.placement_rule, canonical, &head) ||
        head != *target.intent->completion_head) {
      return -EAGAIN;
    }
  }
  RGWObjState *state = nullptr;
  RGWObjManifest *manifest = nullptr;
  const int observed = store.get_obj_state(
    dpp, &target.context, target.bucket, object, &state, &manifest, true, y);
  if (observed < 0) {
    return observed;
  }
  if (!state->exists) {
    return -ENOENT;
  }

  RGWObjTier tier_config;
  if (manifest) {
    manifest->get_tier_config(&tier_config);
  }
  // The caller supplies current v1 policy or the durable request's frozen policy.
  tier_config.tier_placement = tier;

  const auto& zonegroup = store.svc.zone->get_zonegroup();
  const auto& s3 = tier.t.s3;
  auto remote = target.intent
    ? std::expected<rgw_obj, int> {target.intent->source}
    : restore_source_for(zonegroup, target.bucket, target.key, tier);
  if (!remote) {
    return remote.error();
  }
  S3RESTConn connection(store.ctx(), "cloudid", {s3.endpoint}, s3.key,
    target.intent ? target.intent->zonegroup_id : zonegroup.get_id(), s3.region, s3.host_style);
  const cloud_tier::object_source source {connection, *remote};
  const auto source_placement = target.intent
    ? target.intent->source_placement
    : rgw_placement_rule {target.bucket.placement_rule, tier.storage_class};

  ldpp_dout(dpp, 20) << "Restoring object(" << target.key << ") from the cloud endpoint("
                     << s3.endpoint << ")" << dendl;
  const int ret = store.restore_obj_from_cloud(
    source, source_placement, target.context, target.bucket, object,
    tier_config, days, in_progress, size, dpp, y,
    target.intent ? target.intent->attempt : std::string_view {}, target.completion);
  if (ret < 0) {
    // The atomic writer owns head publication, including uncertain error outcomes.
    ldpp_dout(dpp, 0) << "Restoring object(" << target.key << ") from the cloud endpoint("
                      << s3.endpoint << ") failed, ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "Successfully restored object(" << target.key
                     << ") from the cloud endpoint(" << s3.endpoint << ")" << dendl;
  return ret;
}

namespace {

int admit_restore_entry(const DoutPrefixProvider *dpp, RGWRados& store,
                        RGWBucketInfo& bucket, RGWObjectCtx& context, RGWObjState& state,
                        RestoreEntry& entry, optional_yield y)
{
  const auto status = restore_admission_status(entry, state.attrset);
  if (!status) {
    return status.error();
  }
  if (!*status) {
    entry.status = RGWRestoreStatus::None;
    return -ECANCELED;
  }
  if (**status != RGWRestoreStatus::None) {
    entry.status = **status;
    return 0;
  }
  if (entry.intent->source_epoch && state.epoch != *entry.intent->source_epoch) {
    return -ECANCELED;
  }

  rgw_obj object {bucket.bucket, entry.obj_key};
  if (object.key.have_null_instance()) {
    object.key.instance.clear();
  }
  context.set_atomic(object, true);
  std::map<std::string, bufferlist> attrs;
  ceph::encode(RGWRestoreStatus::RestoreAlreadyInProgress, attrs[RGW_ATTR_RESTORE_STATUS]);
  // Duplicate admissions have distinct native index transactions, sharing only the attempt.
  const auto tag = entry.intent->attempt + ".pending." + gen_rand_alphanumeric(store.ctx(), 32);
  const int ret = store.set_attrs(
    dpp, &context, bucket, object, attrs, nullptr, y, false, ceph::real_clock::zero(),
    tag);
  if (ret < 0) {
    return ret;
  }
  entry.status = RGWRestoreStatus::RestoreAlreadyInProgress;
  return 0;
}

} // anonymous namespace

int admit_restore_entry(const DoutPrefixProvider *dpp, RGWRados& store,
                        RGWBucketInfo& bucket, RestoreEntry& entry, optional_yield y)
{
  RGWObjectCtx context {nullptr};
  rgw_obj object {bucket.bucket, entry.obj_key};
  if (object.key.have_null_instance()) {
    object.key.instance.clear();
  }
  RGWObjStateManifest *observed = nullptr;
  int ret = store.get_obj_state(dpp, &context, bucket, object, &observed, false, y);
  if (ret < 0) {
    return ret;
  }
  if (!observed->state.exists) {
    return -ENOENT;
  }
  const int admitted = admit_restore_entry(dpp, store, bucket, context, observed->state, entry, y);
  if (admitted >= 0 || (admitted != -ECANCELED && admitted != -ENOENT && admitted != -EEXIST)) {
    return admitted;
  }

  // The worker may have won admission. Observe once; never replay the mutation.
  context.invalidate(object);
  ret = store.get_obj_state(dpp, &context, bucket, object, &observed, false, y);
  if (ret < 0) {
    return ret;
  }
  if (!observed->state.exists) {
    return admitted;
  }
  const auto owned = restore_admission_status(entry, observed->state.attrset);
  if (!owned) {
    return owned.error();
  }
  if (*owned && **owned != RGWRestoreStatus::None) {
    entry.status = **owned;
    return 0;
  }
  return admitted;
}

int process_restore_entry(const DoutPrefixProvider *dpp, RGWRados& store,
                          RGWObjectCtx& context, RestoreEntry& entry, optional_yield y)
{
  if (entry.days && store.svc.zone->zone_id().id != entry.zone_id) {
    return 0;
  }
  const bool durable_events = entry.intent && entry.intent->completion_head;
  if (durable_events) {
    bool needs_fetch = false;
    const int ret = process_completion(*dpp, store, entry, needs_fetch, y);
    if (ret < 0 || !needs_fetch) {
      return ret;
    }
  }
  bool in_progress = entry.status != RGWRestoreStatus::None;
  RGWBucketInfo bucket;
  std::map<std::string, bufferlist> bucket_attrs;
  const auto params = RGWBucketCtl::BucketInstance::GetParams().set_attrs(&bucket_attrs);
  const int loaded = entry.bucket.bucket_id.empty()
    ? store.ctl.bucket->read_bucket_info(entry.bucket, &bucket, y, dpp, params)
    : store.ctl.bucket->read_bucket_instance_info(entry.bucket, &bucket, y, dpp, params);
  if (loaded < 0) {
    ldpp_dout(dpp, -1) << "Restore native bucket lookup failed: " << entry.bucket
                       << ", ret=" << loaded << dendl;
    return durable_events && loaded == -ENOENT ? -EIO : loaded;
  }

  rgw_obj object {bucket.bucket, entry.obj_key};
  if (entry.intent && object.key.have_null_instance()) {
    object.key.instance.clear();
  }
  RGWObjState *state = nullptr;
  const int observed = store.get_obj_state(
    dpp, &context, bucket, object, &state, nullptr, !entry.intent, y);
  if (observed < 0) {
    return durable_events && observed == -ENOENT ? -EIO : observed;
  }
  if (!state->exists) {
    return durable_events ? -EAGAIN : -ENOENT;
  }
  if (entry.intent) {
    const auto status = restore_admission_status(entry, state->attrset);
    if (!status) {
      return status.error();
    }
    if (!*status) {
      if (durable_events) {
        // Reconcile the fresh raw head and any candidate prepared during this lookup.
        bool needs_fetch = false;
        const int ret = process_completion(*dpp, store, entry, needs_fetch, y);
        return ret < 0 || !needs_fetch ? ret : -EAGAIN;
      }
      // A replacement, including a metadata mutation, cannot inherit this request.
      entry.status = RGWRestoreStatus::None;
      return 0;
    }
    const int admitted = admit_restore_entry(dpp, store, bucket, context, *state, entry, y);
    if (admitted < 0) {
      // A CAS race retains the record; a fresh pass will observe the winning generation.
      return admitted == -ENOENT ? -EIO : admitted;
    }
  }
  if (!entry.intent) {
    const auto tag = state->attrset.find(RGW_ATTR_ID_TAG);
    if (tag != state->attrset.end() &&
        tag->second.to_str().starts_with(restore_attempt_prefix)) {
      // A v1 entry has no authority over a v2 attempt's request policy.
      entry.status = RGWRestoreStatus::None;
      return 0;
    }
  }
  const auto restored = read_restore_status(state->attrset);
  if (!restored) {
    return restored.error();
  }
  if (*restored != RGWRestoreStatus::RestoreAlreadyInProgress) {
    if (durable_events) {
      bool needs_fetch = false;
      const int ret = process_completion(*dpp, store, entry, needs_fetch, y);
      return ret < 0 || !needs_fetch ? ret : -EAGAIN;
    }
    entry.status = *restored;
    return 0;
  }
  entry.status = RGWRestoreStatus::RestoreAlreadyInProgress;

  const auto tier = entry.intent
    ? std::expected<std::reference_wrapper<const RGWZoneGroupPlacementTier>, int> {
        std::cref(entry.intent->tier)}
    : cloud_tier_for(store.svc.zone->get_zonegroup(), bucket.placement_rule, state->attrset);
  if (!tier) {
    // Only local lookup absence may discard the queued entry.
    return tier.error() == -ENOENT ? -EINVAL : tier.error();
  }

  std::string etag;
  if (const auto found = state->attrset.find(RGW_ATTR_ETAG); found != state->attrset.end()) {
    etag = rgw_bl_str(found->second);
  }
  // Capture object facts before the atomic backend can invalidate the context.
  notify::reservation_t notification {
    *dpp, store, bucket, bucket_attrs, entry.obj_key, state->attrset,
    "rgw restore", bucket.bucket.tenant, "0", y
  };
  const completion_delivery completion {entry, notification};
  ldpp_dout(dpp, 20) << "Restore native worker: bucket=" << bucket.bucket
                     << " object=" << entry.obj_key << dendl;
  std::uint64_t size = 0;
  auto selected_key = entry.obj_key;
  if (entry.intent && bucket.versioned() && selected_key.instance.empty()) {
    // The queue retains the request's waiter identity; the backend needs an exact null selector.
    selected_key.instance = "null";
  }
  const int fetched = restore_object(
    dpp, store, tier->get(),
    {bucket, context, selected_key, entry.intent ? &*entry.intent : nullptr,
     durable_events ? &completion : nullptr},
    entry.days, in_progress, size, y);
  if (fetched < 0) {
    if (durable_events) {
      bool needs_fetch = false;
      const int reconciled = process_completion(*dpp, store, entry, needs_fetch, y);
      if (!needs_fetch || reconciled < 0) {
        return reconciled;
      }
    }
    // Neither an error nor cloud/index absence proves the local head is absent.
    return fetched == -ENOENT ? -EIO : fetched;
  }
  if (in_progress) {
    return 0;
  }
  entry.status = RGWRestoreStatus::CloudRestored;
  if (durable_events) {
    bool needs_fetch = false;
    return process_completion(*dpp, store, entry, needs_fetch, y);
  }

  const std::array events {notify::ObjectRestoreCompleted};
  int delivered = notify::publish_reserve(dpp, events, notification, nullptr);
  if (delivered >= 0) {
    delivered = notify::publish_commit(
      nullptr, size, ceph::real_clock::now(), etag, entry.obj_key.instance, notification, dpp);
  }
  if (delivered < 0) {
    // Preserve v1/v2 best-effort delivery; only v3 has a prepared completion journal.
    ldpp_dout(dpp, -1) << "Restore completion notification failed: object=" << entry.obj_key
                       << ", ret=" << delivered << dendl;
  }
  return 0;
}

} // namespace rgw::restore
