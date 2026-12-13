// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/ceph_json.h"
#include "common/ceph_crypto.h"
#include "global/global_context.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_notify.h"
#include "driver/rados/rgw_user.h"
#include "include/scope_guard.h"
#include "rgw_acl_s3.h"
#include "rgw_auth_s3.h"
#include "rgw_auth_registry.h"
#include "rgw_client_io.h"
#include "rgw_dmclock_scheduler.h"
#include "rgw_lua.h"
#include "rgw_lua_background.h"
#include "rgw_lua_data_filter.h"
#include "rgw_perf_counters.h"
#include "rgw_process.h"
#include "rgw_process_env.h"
#include "rgw_quota_types.h"
#include "rgw_ratelimit.h"
#include "rgw_request.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_swift.h"
#include "rgw_sal_filter.h"
#include "rgw_tag.h"
#include "rgw_tracer.h"
#include "rgw_zone.h"
#include "salad/attachment/request.h"
#include "salad/attachment/s3/bucket_policy_status.h"
#include "salad/attachment/s3/delete_bucket_metadata.h"
#include "salad/attachment/s3/delete_object_tagging.h"
#include "salad/attachment/s3/put_bucket_metadata.h"
#include "salad/attachment/s3/bucket_configuration.h"
#include "salad/attachment/rados/rgw_bucket_configuration.h"
#include "salad/attachment/s3/put_object_metadata.h"
#include "salad/attachment/s3/put_object_acl.h"
#include "salad/implementation/object_mutation.h"
#include "salad/attachment/rados/rgw_bucket_public_access.h"
#include "salad/attachment/rados/rgw_bucket_tags.h"
#include "salad/attachment/rados/rgw_bucket_versioning.h"
#include "salad/attachment/s3/get_bucket_acl.h"
#include "salad/attachment/s3/get_bucket_encryption.h"
#include "salad/attachment/s3/get_bucket_location.h"
#include "salad/attachment/s3/get_bucket_logging.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/s3/get_bucket_object_lock.h"
#include "salad/attachment/s3/get_bucket_ownership_controls.h"
#include "salad/attachment/s3/get_bucket_policy.h"
#include "salad/attachment/s3/get_bucket_replication.h"
#include "salad/attachment/s3/get_bucket_tagging.h"
#include "salad/attachment/s3/get_bucket_versioning.h"
#include "salad/attachment/s3/get_bucket_website.h"
#include "salad/attachment/s3/get_public_access_block.h"
#include "salad/attachment/s3/head_bucket.h"
#include "salad/attachment/sal/rgw_attachment.h"
#include "salad/attachment/rados/rgw_list_objects.h"
#include "salad/attachment/rados/rgw_object_metadata.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/include/operation/catalog_binding_cache.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "salad/integration/request_user.h"
#include "salad/implementation/counters.h"
#include "salad/implementation/bucket_replication.h"
#include "salad/implementation/lua_scripts.h"
#include "salad/implementation/rados_resources.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/request_preparation.h"
#include "salad/implementation/object_metadata.h"
#include "salad/implementation/policy.h"
#include "salad/attachment/s3/list_multipart_uploads.h"
#include "salad/attachment/s3/list_parts.h"
#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"

#include <ctime>
#include <array>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

#include <catch2/catch_test_macros.hpp>
#include "common/ceph_json.h"
#include <catch2/generators/catch_generators.hpp>

int rate_limit(rgw::sal::Driver *driver, req_state *state);

namespace rgw::op_counters {
extern PerfCounters* global_op_counters;
}

namespace {

using BucketObservation = std::function<
  std::expected<rgw::salad::integration::rados_request_resources, int>(
    const DoutPrefixProvider&, const rgw_bucket&)>;

std::map<RGWRados*, BucketObservation> bucket_observations;
using MetadataObservation = std::function<rgw::salad::integration::rgw_object_metadata_attempt(
  const DoutPrefixProvider&, const rgw_obj_key&,
  rgw::salad::integration::object_metadata_route_features)>;
std::map<RGWRados*, MetadataObservation> metadata_observations;
using UploadObservation = std::function<std::expected<rgw::multipart::upload_listing_page, int>(
  const DoutPrefixProvider&, const rgw::multipart::upload_listing_request&)>;
std::map<RGWRados*, UploadObservation> upload_observations;
using PartsPreparation = std::function<int(const DoutPrefixProvider&,
  const rgw::salad::integration::rados_multipart_target&)>;
std::map<RGWRados*, PartsPreparation> parts_preparations;
using AbortEffect = std::function<rgw::salad::operation::multipart_abort_result(
  const DoutPrefixProvider&, const rgw::salad::integration::rados_multipart_target&, optional_yield)>;
std::map<RGWRados*, AbortEffect> abort_effects;
std::map<const RGWRados*, bool> multipart_routes;
std::map<const RGWRados*, std::function<bool(
  rgw::salad::integration::object_write_route_features)>> write_routes;
std::map<RGWRados*, std::function<int(const DoutPrefixProvider&, const RGWQuota&, std::uint64_t)>>
  write_quota_checks;
using MultipartTags = std::function<std::expected<std::optional<bufferlist>, int>(
  const DoutPrefixProvider&, const rgw_obj_key&)>;
std::map<RGWRados*, MultipartTags> multipart_tags;
using BucketMutation = std::function<int(const DoutPrefixProvider&, RGWBucketInfo&,
  rgw::salad::integration::rados_bucket_attrs&, std::string_view)>;
std::map<RGWRados*, BucketMutation> bucket_mutations;
std::function<void(const rgw::salad::integration::rados_bucket_tags_update&)> inspect_tag_update;
std::function<void(const rgw::salad::integration::rados_bucket_public_access_update&)> inspect_public_update;
std::function<void(const rgw::salad::integration::rados_bucket_versioning_update&)> inspect_version_update;
std::function<void(const RGWBucketInfo&, const rgw::salad::integration::rados_bucket_attrs&)>
  inspect_configuration_update;
std::map<RGWSI_Zone*, bool> writeable_zones;
std::function<int(RGWOp&, rgw::sal::Driver*, req_state&,
  rgw::salad::integration::rgw_object_metadata_result&, const std::string&,
  const std::optional<ceph::buffer::list>&)> object_attribute_mutation;
using CatalogPage = std::expected<rgw::salad::operation::object_listing_page, int>;
std::function<CatalogPage(bool, int)> catalog_page;

struct CompletionEffect final
{
  RGWRados *backend = nullptr;
  std::map<std::string, bufferlist> attrs;
  rgw_obj_key published;

  unsigned locks = 0;
  unsigned reads = 0;
  unsigned commits = 0;
  unsigned observations = 0;
  unsigned reservations = 0;
  unsigned publications = 0;

  int lock_error = 0;
  int read_error = 0;
  int commit_error = 0;
  int reserve_error = 0;
  int publish_error = 0;
  int observe_error = 0;

  rgw::salad::operation::mutation_failure_kind failure_kind =
    rgw::salad::operation::mutation_failure_kind::not_committed;
  std::optional<int> post_commit_error;

  std::string observed_etag = "59adb24ef3cdbe0297f05b395827453f-1";
};

CompletionEffect *completion_effect = nullptr;
std::map<const RGWSI_Zone*, const RGWZoneParams*> observed_zone_params;
std::map<RGWRados*, std::function<rgw::salad::operation::multipart_upload_result(
  const DoutPrefixProvider&, const rgw::salad::integration::rados_multipart_init_request&,
  optional_yield)>> initiation_effects;

std::map<const RGWSI_Zone*, std::function<const RGWPeriod&()>> quota_periods;
std::map<RGWUserCtl*, std::function<int(const rgw_user&, RGWUserInfo&)>> quota_users;
std::map<RGWSI_SysObj*, std::function<int(std::string_view, RGWAccountInfo&)>> quota_accounts;

} // anonymous namespace

extern "C" int RGW_NATIVE_WRITE_QUOTA_REAL(const DoutPrefixProvider&, RGWRados&,
  RGWBucketInfo&, RGWQuota&, std::uint64_t, optional_yield);
extern "C" int RGW_NATIVE_WRITE_QUOTA_WRAPPER(const DoutPrefixProvider& dpp, RGWRados& rados,
  RGWBucketInfo& bucket, RGWQuota& quota, const std::uint64_t size, const optional_yield y)
{
  if (const auto found = write_quota_checks.find(&rados); write_quota_checks.end() != found) {
    return found->second(dpp, quota, size);
  }
  return RGW_NATIVE_WRITE_QUOTA_REAL(dpp, rados, bucket, quota, size, y);
}

extern "C" const RGWPeriod& RGW_NATIVE_QUOTA_PERIOD_REAL(const RGWSI_Zone*);
extern "C" const RGWPeriod& RGW_NATIVE_QUOTA_PERIOD_WRAPPER(const RGWSI_Zone *zone)
{
  if (const auto found = quota_periods.find(zone); quota_periods.end() != found) {
    return found->second();
  }

  return RGW_NATIVE_QUOTA_PERIOD_REAL(zone);
}

extern "C" int RGW_NATIVE_QUOTA_USER_REAL(RGWUserCtl*, const DoutPrefixProvider*,
  const rgw_user&, RGWUserInfo*, optional_yield, const RGWUserCtl::GetParams&);
extern "C" int RGW_NATIVE_QUOTA_USER_WRAPPER(RGWUserCtl *users, const DoutPrefixProvider *dpp,
  const rgw_user& uid, RGWUserInfo *info, const optional_yield y, const RGWUserCtl::GetParams& params)
{
  if (const auto found = quota_users.find(users); quota_users.end() != found) {
    return found->second(uid, *info);
  }

  return RGW_NATIVE_QUOTA_USER_REAL(users, dpp, uid, info, y, params);
}

extern "C" int RGW_NATIVE_QUOTA_ACCOUNT_REAL(const DoutPrefixProvider*, optional_yield,
  RGWSI_SysObj&, const RGWZoneParams&, std::string_view, RGWAccountInfo&,
  std::map<std::string, bufferlist>&, ceph::real_time&, RGWObjVersionTracker&);
extern "C" int RGW_NATIVE_QUOTA_ACCOUNT_WRAPPER(const DoutPrefixProvider *dpp, const optional_yield y,
  RGWSI_SysObj& sysobj, const RGWZoneParams& zone, const std::string_view id, RGWAccountInfo& info,
  std::map<std::string, bufferlist>& attrs, ceph::real_time& mtime, RGWObjVersionTracker& version)
{
  if (const auto found = quota_accounts.find(&sysobj); quota_accounts.end() != found) {
    return found->second(id, info);
  }

  return RGW_NATIVE_QUOTA_ACCOUNT_REAL(dpp, y, sysobj, zone, id, info, attrs, mtime, version);
}

extern "C" const RGWZoneParams& RGW_NATIVE_ZONE_PARAMS_REAL(const RGWSI_Zone*);
extern "C" const RGWZoneParams& RGW_NATIVE_ZONE_PARAMS_WRAPPER(const RGWSI_Zone* zone)
{
  if (const auto found = observed_zone_params.find(zone); found != observed_zone_params.end()) {
    return *found->second;
  }
  return RGW_NATIVE_ZONE_PARAMS_REAL(zone);
}

extern "C" auto RGW_NATIVE_INIT_REAL(const DoutPrefixProvider&, RGWRados&,
  const rgw::salad::integration::rados_multipart_init_request&, optional_yield)
  -> rgw::salad::operation::multipart_upload_result;
extern "C" auto RGW_NATIVE_INIT_WRAPPER(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rgw::salad::integration::rados_multipart_init_request& request, optional_yield y)
  -> rgw::salad::operation::multipart_upload_result
{
  if (const auto found = initiation_effects.find(&rados); found != initiation_effects.end()) {
    return found->second(dpp, request, y);
  }
  return RGW_NATIVE_INIT_REAL(dpp, rados, request, y);
}

extern "C" bool RGW_NATIVE_COMPLETE_RAW_REAL(
  RGWRados*, const rgw_placement_rule&, const rgw_obj&, rgw_raw_obj*);
extern "C" bool RGW_NATIVE_COMPLETE_RAW_WRAPPER(
  RGWRados *rados, const rgw_placement_rule& placement, const rgw_obj& object, rgw_raw_obj *raw)
{
  if (completion_effect && completion_effect->backend == rados) {
    raw->oid = object.key.name;
    return true;
  }
  return RGW_NATIVE_COMPLETE_RAW_REAL(rados, placement, object, raw);
}

extern "C" bool RGW_NATIVE_COMPLETE_POOL_REAL(
  RGWRados*, const rgw_placement_rule&, const rgw_obj&, rgw_pool*);
extern "C" bool RGW_NATIVE_COMPLETE_POOL_WRAPPER(
  RGWRados *rados, const rgw_placement_rule& placement, const rgw_obj& object, rgw_pool *pool)
{
  if (completion_effect && completion_effect->backend == rados) {
    pool->name = "metadata";
    return true;
  }
  return RGW_NATIVE_COMPLETE_POOL_REAL(rados, placement, object, pool);
}

extern "C" int RGW_NATIVE_COMPLETE_IOCTX_REAL(
  const DoutPrefixProvider*, librados::Rados*, const rgw_pool&, librados::IoCtx&, bool, bool, bool);
extern "C" int RGW_NATIVE_COMPLETE_IOCTX_WRAPPER(
  const DoutPrefixProvider *dpp, librados::Rados *rados, const rgw_pool& pool,
  librados::IoCtx& ioctx, bool create, bool omap, bool raw)
{
  if (completion_effect && "metadata" == pool.name) {
    return 0;
  }
  return RGW_NATIVE_COMPLETE_IOCTX_REAL(dpp, rados, pool, ioctx, create, omap, raw);
}

extern "C" int RGW_NATIVE_COMPLETE_LOCK_REAL(
  rgw::multipart::multipart_metadata_lock*, ceph::timespan);
extern "C" int RGW_NATIVE_COMPLETE_LOCK_WRAPPER(
  rgw::multipart::multipart_metadata_lock *lock, ceph::timespan duration)
{
  if (completion_effect) {
    ++completion_effect->locks;
    return completion_effect->lock_error;
  }
  return RGW_NATIVE_COMPLETE_LOCK_REAL(lock, duration);
}

extern "C" auto RGW_NATIVE_COMPLETE_READ_REAL(
  const DoutPrefixProvider&, RGWRados&, RGWBucketInfo&, const RGWMPObj&, optional_yield)
  -> std::expected<rgw::multipart::multipart_upload_state, int>;
extern "C" auto RGW_NATIVE_COMPLETE_READ_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, RGWBucketInfo& bucket, const RGWMPObj& upload, optional_yield y)
  -> std::expected<rgw::multipart::multipart_upload_state, int>
{
  if (!completion_effect || completion_effect->backend != &rados) {
    return RGW_NATIVE_COMPLETE_READ_REAL(dpp, rados, bucket, upload, y);
  }
  ++completion_effect->reads;
  CHECK("upload-native" == upload.get_upload_id());
  if (completion_effect->read_error) {
    return std::unexpected {completion_effect->read_error};
  }
  return rgw::multipart::multipart_upload_state {
    .attrs = completion_effect->attrs,
    .mtime = ceph::real_time {std::chrono::seconds {7}}
  };
}

extern "C" auto RGW_NATIVE_COMPLETE_COMMIT_REAL(
  rgw::salad::integration::rados_multipart_complete_session*, const DoutPrefixProvider&,
  const rgw::salad::integration::rados_multipart_complete_request&, jspan_context&, optional_yield)
  -> rgw::salad::integration::rados_multipart_complete_result;
extern "C" auto RGW_NATIVE_COMPLETE_COMMIT_WRAPPER(
  rgw::salad::integration::rados_multipart_complete_session *session, const DoutPrefixProvider& dpp,
  const rgw::salad::integration::rados_multipart_complete_request& request,
  jspan_context& trace, optional_yield y) -> rgw::salad::integration::rados_multipart_complete_result
{
  if (!completion_effect) {
    return RGW_NATIVE_COMPLETE_COMMIT_REAL(session, dpp, request, trace, y);
  }
  auto& effect = *completion_effect;
  ++effect.commits;
  const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(bool(y));
  CHECK("object" == request.object.name);
  CHECK((request.part_etags == std::map<int, std::string> {
    {1, "d41d8cd98f00b204e9800998ecf8427e"}}));
  CHECK("request" == request.tag);
  effect.published = request.object;
  if (effect.commit_error) {
    return std::unexpected {rgw::salad::operation::multipart_complete_error {
      .code = effect.commit_error, .kind = effect.failure_kind
    }};
  }
  return rgw::salad::integration::rados_multipart_complete_receipt {
    .receipt = {
      .object = rgw::salad::plumbing::rgw_bridge::object_identity_for(
        state.get_bucket_info()->bucket, request.object),
      .upload_time = rgw::salad::plumbing::rgw_bridge::convert_time(
        ceph::real_time {std::chrono::seconds {7}}),
      .upload_id = "upload-native",
      .etag = effect.observed_etag,
      .size = 257,
      .post_commit_error = effect.post_commit_error
    },
    .attrs = session->attrs()
  };
}

extern "C" auto RGW_NATIVE_COMPLETE_OBSERVE_REAL(
  const DoutPrefixProvider&, RGWRados&, RGWBucketInfo&, const rgw_obj_key&, optional_yield)
  -> std::expected<rgw::salad::integration::rados_multipart_completed_object, int>;
extern "C" auto RGW_NATIVE_COMPLETE_OBSERVE_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, RGWBucketInfo& bucket, const rgw_obj_key& object, optional_yield y)
  -> std::expected<rgw::salad::integration::rados_multipart_completed_object, int>
{
  if (!completion_effect || completion_effect->backend != &rados) {
    return RGW_NATIVE_COMPLETE_OBSERVE_REAL(dpp, rados, bucket, object, y);
  }
  auto& effect = *completion_effect;
  ++effect.observations;
  if (effect.observe_error) {
    return std::unexpected {effect.observe_error};
  }
  rgw::salad::integration::rados_multipart_completed_object observed {
    .object = rgw_obj_key {object.name, "existing-version"},
    .size = 257,
    .mtime = ceph::real_time {std::chrono::seconds {7}}
  };
  observed.attrs[RGW_ATTR_ETAG].append(effect.observed_etag);
  return observed;
}

extern "C" int RGW_NATIVE_COMPLETE_RESERVE_REAL(const DoutPrefixProvider*,
  std::span<const rgw::notify::EventType>, rgw::notify::reservation_t&, const RGWObjTags*);
extern "C" int RGW_NATIVE_COMPLETE_RESERVE_WRAPPER(const DoutPrefixProvider *dpp,
  std::span<const rgw::notify::EventType> events, rgw::notify::reservation_t& reservation,
  const RGWObjTags *tags)
{
  if (!completion_effect) {
    return RGW_NATIVE_COMPLETE_RESERVE_REAL(dpp, events, reservation, tags);
  }
  ++completion_effect->reservations;
  REQUIRE(1 == events.size());
  CHECK(rgw::notify::ObjectCreatedCompleteMultipartUpload == events.front());
  CHECK("tenant" == reservation.user_tenant);
  CHECK(nullptr == reservation.object);
  CHECK(nullptr == reservation.sal_bucket);
  REQUIRE(nullptr != reservation.s);
  CHECK_FALSE(reservation.s->user);
  return completion_effect->reserve_error;
}

extern "C" int RGW_NATIVE_COMPLETE_PUBLISH_REAL(rgw::sal::Object*, std::uint64_t,
  const ceph::real_time&, const std::string&, const std::string&,
  rgw::notify::reservation_t&, const DoutPrefixProvider*);
extern "C" int RGW_NATIVE_COMPLETE_PUBLISH_WRAPPER(rgw::sal::Object *object,
  std::uint64_t size, const ceph::real_time& mtime, const std::string& etag,
  const std::string& version, rgw::notify::reservation_t& reservation, const DoutPrefixProvider *dpp)
{
  if (!completion_effect) {
    return RGW_NATIVE_COMPLETE_PUBLISH_REAL(object, size, mtime, etag, version, reservation, dpp);
  }
  ++completion_effect->publications;
  CHECK(nullptr == object);
  CHECK(257 == size);
  CHECK(version == completion_effect->published.instance);
  CHECK("tenant" == reservation.user_tenant);
  CHECK(etag == completion_effect->observed_etag);
  return completion_effect->publish_error;
}

extern "C" auto RGW_NATIVE_ABORT_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_multipart_target& target,
  optional_yield y) noexcept -> rgw::salad::operation::multipart_abort_result
{
  return abort_effects.at(&rados)(dpp, target, y);
}

extern "C" bool RGW_NATIVE_MULTIPART_ROUTE_WRAPPER(const RGWRados& rados,
  const rgw::salad::integration::multipart_route_features features) noexcept
{
  const auto found = multipart_routes.find(&rados);
  return multipart_routes.end() != found && found->second &&
    rgw::salad::integration::supports_multipart_route(features);
}

extern "C" bool RGW_NATIVE_WRITE_ROUTE_REAL(const RGWRados&,
  rgw::salad::integration::object_write_route_features) noexcept;
extern "C" bool RGW_NATIVE_WRITE_ROUTE_WRAPPER(const RGWRados& rados,
  const rgw::salad::integration::object_write_route_features features) noexcept
{
  if (const auto found = write_routes.find(&rados); write_routes.end() != found) {
    return found->second(features);
  }

  return RGW_NATIVE_WRITE_ROUTE_REAL(rados, features);
}

extern "C" auto RGW_NATIVE_MULTIPART_TAGS_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, RGWBucketInfo&, const rgw_obj_key& object, optional_yield) noexcept
  -> std::expected<std::optional<bufferlist>, int>
{
  return multipart_tags.at(&rados)(dpp, object);
}

extern "C" auto RGW_NATIVE_BUCKET_TAGS_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_bucket_tags_update& update,
  optional_yield) -> std::expected<void, int>
{
  CHECK(update.value.has_value() == (dynamic_cast<const RGWOp&>(dpp).get_req_state()->op == OP_PUT));
  if (inspect_tag_update) {
    inspect_tag_update(update);
  }
  const auto status = bucket_mutations.at(&rados)(dpp, update.bucket, update.attrs, RGW_ATTR_TAGS);
  if (status < 0) {
    return std::unexpected {status};
  }
  return {};
}

extern "C" auto RGW_NATIVE_PUBLIC_ACCESS_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_bucket_public_access_update& update,
  optional_yield) -> std::expected<rgw::salad::operation::bucket_public_access_state, int>
{
  CHECK(update.value.has_value() == (dynamic_cast<const RGWOp&>(dpp).get_req_state()->op == OP_PUT));
  if (inspect_public_update) {
    inspect_public_update(update);
  }
  const auto status = bucket_mutations.at(&rados)(dpp, update.bucket, update.attrs, RGW_ATTR_PUBLIC_ACCESS);
  if (status < 0) {
    return std::unexpected {status};
  }
  return rgw::salad::operation::bucket_public_access_state {};
}

extern "C" bool RGW_NATIVE_ZONE_WRITEABLE_WRAPPER(RGWSI_Zone* zone)
{
  return writeable_zones.at(zone);
}

extern "C" auto RGW_NATIVE_CONFIGURATION_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_bucket_configuration_update& update,
  optional_yield) -> std::expected<void, int>
{
  const auto applied = ceph::salad::domain::rgw::apply_bucket_configuration(
    update.change, update.bucket, update.attrs, update.error_message);
  if (applied < 0) {
    return std::unexpected {applied};
  }
  if (inspect_configuration_update) {
    inspect_configuration_update(update.bucket, update.attrs);
  }
  const auto status = bucket_mutations.at(&rados)(dpp, update.bucket, update.attrs, "configuration");
  if (status < 0) {
    return std::unexpected {status};
  }
  return {};
}

extern "C" auto RGW_NATIVE_VERSIONING_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_bucket_versioning_update& update,
  optional_yield) -> std::expected<rgw::salad::operation::bucket_versioning_snapshot, int>
{
  if (inspect_version_update) {
    inspect_version_update(update);
  }
  const auto status = bucket_mutations.at(&rados)(dpp, update.bucket, update.attrs, {});
  if (status < 0) {
    return std::unexpected {status};
  }
  return rgw::salad::operation::bucket_versioning_snapshot {.state = *update.change.state};
}

extern "C" int RGW_NATIVE_ATTRIBUTE_WRAPPER(RGWOp& operation, rgw::sal::Driver* driver,
  req_state& state, rgw::salad::integration::rgw_object_metadata_result& metadata,
  std::string name, std::optional<ceph::buffer::list> value, optional_yield)
{
  REQUIRE(object_attribute_mutation);
  return object_attribute_mutation(operation, driver, state, metadata, name, value);
}

extern "C" auto RGW_NATIVE_BUCKET_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw_bucket& requested, optional_yield)
  -> std::expected<rgw::salad::integration::rados_request_resources, int>
{
  const auto found = bucket_observations.find(&rados);
  if (bucket_observations.end() == found) {
    return std::unexpected(-EIO);
  }
  return found->second(dpp, requested);
}

extern "C" auto RGW_NATIVE_PAGE_WRAPPER(const rgw::salad::catalog_listing_session*,
  std::string_view, std::string_view, const rgw_obj_key&, const rgw_obj_key&,
  bool versions, int maximum) -> CatalogPage
{
  REQUIRE(catalog_page);
  return catalog_page(versions, maximum);
}

extern "C" auto RGW_NATIVE_METADATA_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, rgw::salad::object_metadata_route, RGWBucketInfo&,
  const rgw_obj_key& key, rgw::salad::integration::object_metadata_route_features features,
  const std::shared_ptr<rgw::salad::operation::catalog_binding_cache>&, optional_yield)
  -> rgw::salad::integration::rgw_object_metadata_attempt
{
  const auto found = metadata_observations.find(&rados);
  REQUIRE(metadata_observations.end() != found);
  return found->second(dpp, key, features);
}

extern "C" auto RGW_NATIVE_UPLOADS_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const RGWBucketInfo&, const rgw::multipart::upload_listing_request& request,
  optional_yield) -> std::expected<rgw::multipart::upload_listing_page, int>
{
  const auto found = upload_observations.find(&rados);
  REQUIRE(upload_observations.end() != found);
  return found->second(dpp, request);
}

extern "C" auto RGW_NATIVE_PARTS_WRAPPER(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rgw::salad::integration::rados_multipart_target& target,
  optional_yield) -> std::expected<rgw::salad::integration::rados_multipart_listing_session, int>
{
  const auto found = parts_preparations.find(&rados);
  REQUIRE(parts_preparations.end() != found);
  return std::unexpected {found->second(dpp, target)};
}

namespace {

template<class Work>
auto with_request_yield(Work&& work)
{
  boost::asio::io_context executor;
  std::optional<std::invoke_result_t<Work&, optional_yield>> result;
  std::exception_ptr error;
  boost::asio::spawn(executor, [&work, &result](boost::asio::yield_context yield) {
    result.emplace(std::invoke(work, optional_yield {yield}));
  }, [&error](std::exception_ptr captured) { error = captured; });
  executor.run();
  if (error) {
    std::rethrow_exception(error);
  }
  REQUIRE(result.has_value());
  return std::move(*result);
}

struct NativeScheduler final : rgw::dmclock::Scheduler
{
  unsigned scheduled = 0;
  unsigned completed = 0;
  int error = 0;

  void request_complete() override { ++completed; }

private:
  int schedule_request_impl(const rgw::dmclock::client_id&,
    const rgw::dmclock::ReqParams&, const rgw::dmclock::Time&,
    const rgw::dmclock::Cost&, optional_yield) override
  {
    ++scheduled;
    return error;
  }
};

struct NativeClient final : rgw::io::RestfulClient
{
  RGWEnv environment;

  std::map<std::string, std::string> headers;

  std::string body;

  unsigned completions = 0;
  unsigned body_attempts = 0;
  bool fail_body = false;
  std::optional<std::string> input;
  std::size_t received = 0;

  int status = 0;

public:
  int init_env(CephContext *) override { return 0; }
  RGWEnv& get_env() noexcept override { return environment; }
  size_t complete_request() override { ++completions; return body.size(); }
  size_t send_100_continue() override { return 0; }
  size_t send_status(int value, const char *) override { status = value; return 0; }
  size_t send_header(const std::string_view& name, const std::string_view& value) override
  {
    headers.emplace(name, value);
    return 0;
  }

  size_t send_content_length(uint64_t value) override
  {
    headers.emplace("Content-Length", std::to_string(value));
    return 0;
  }

  size_t complete_header() override { return 0; }
  size_t recv_body(char *destination, const size_t maximum) override
  {
    REQUIRE(input.has_value());
    const auto length = input->copy(destination, maximum, received);
    received += length;
    return length;
  }
  size_t send_body(const char *data, size_t size) override
  {
    ++body_attempts;
    if (fail_body) {
      throw rgw::io::Exception(EPIPE, std::system_category());
    }
    body.append(data, size);
    return size;
  }
  void flush() override {}

};

class NativeRequest
{
protected:
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  scope_guard<std::function<void()>> restore_context {
    std::in_place, [prior = std::exchange(TOPNSPC::global::g_ceph_context, &context)] {
      TOPNSPC::global::g_ceph_context = prior;
    }};

  RGWProcessEnv env;

  RGWREST rest;

  ActiveRateLimiter limiter {&context};

  NativeClient client;

  RGWRestfulIO io {&context, &client};

  rgw::salad::request_user observed;

  RGWRateLimitInfo limits;
  RGWRateLimitInfo bucket_limits;

  unsigned user_reads = 0;
  unsigned pages = 0;
  unsigned object_pages = 0;
  unsigned upload_pages = 0;
  int upload_error = 0;
  rgw::multipart::upload_listing_page upload_page;
  std::function<void(const rgw::multipart::upload_listing_request&)> inspect_upload_request;

  int user_error = 0;
  int page_error = 0;

  bool change_route = false;

  std::map<rgw::lua::context, std::string> lua_scripts;
  std::vector<rgw::lua::context> lua_hooks;
  int lua_read_error = 0;
  std::string lua_package_path;

  unsigned lua_configurations = 0;

  std::string account_name;

  std::function<void()> during_page;

  std::unique_ptr<rgw::SiteConfig> site;
  std::unique_ptr<RGWRados> backend;
  std::unique_ptr<RGWSI_Zone> zone;
  unsigned bucket_updates = 0;
  int bucket_update_error = 0;
  unsigned object_updates = 0;
  int object_update_error = 0;
  unsigned aborts = 0;
  int abort_error = 0;
  rgw::salad::operation::mutation_failure_kind abort_failure_kind =
    rgw::salad::operation::mutation_failure_kind::not_committed;
  std::optional<int> abort_post_commit_error;
  unsigned destination_tag_reads = 0;
  std::expected<std::optional<bufferlist>, int> destination_tags;
  CompletionEffect completion;
  RGWZoneParams initiation_params;
  unsigned initiations = 0;
  int initiation_error = 0;
  std::optional<int> initiation_post_commit_error;
  std::function<void(const rgw::salad::integration::rados_multipart_init_request&)> inspect_initiation;

  RGWPeriod write_period;

  unsigned write_quota_calls = 0;

  std::function<void(const req_state&, const RGWQuota&, std::uint64_t)> inspect_write_quota;

  unsigned id_reads = 0;
  unsigned bucket_reads = 0;
  int bucket_error = 0;
  rgw::salad::integration::rados_request_resources bucket_resources;
  unsigned metadata_reads = 0;
  int metadata_error = 0;
  bool metadata_decline = false;
  std::optional<std::string> requested_name;
  rgw::salad::integration::rgw_object_metadata_result metadata;

public:
  NativeRequest()
  {
    for (const auto& [name, value] : std::map<std::string, std::string> {
        {"rgw_salad_profile", "none"},
        {"rgw_enable_static_website", "true"},
        {"rgw_list_buckets_max_chunk", "2"}, {"rgw_resolve_cname", "false"},
        {"rgw_user_counters_cache", "true"}, {"rgw_bucket_counters_cache", "true"}}) {
      REQUIRE(0 == context._conf.set_val(name, value));
    }
    context._conf.apply_changes(nullptr);
    REQUIRE(context._conf.get_val<bool>("rgw_lua_enable"));
    client.environment.init(&context);
    REQUIRE(0 == rgw_perf_start(&context));
    tracing::rgw::tracer.init(&context, "rgw-native-test");
    limiter.start();
    rest.register_default_mgr(new RGWRESTMgr_S3(false, false, false, false, false, false));
    env.rest = &rest;
    env.ratelimiting = &limiter;
    // Deliberately provide neither a SAL Driver, User, nor authentication registry:
    REQUIRE(nullptr == env.driver);
    observed.info.user_id = rgw_user {"tenant", "owner"};
    observed.info.display_name = "native owner";
    observed.info.type = TYPE_RGW;
    observed.info.access_keys["ACCESS"].key = "native-secret";
    env.native_requests.user = [this](const DoutPrefixProvider *, const optional_yield&,
                                     std::string_view key, rgw::salad::request_user& out) {
      ++user_reads;
      CHECK("ACCESS" == key);
      out.info = observed.info;
      out.attrs = observed.attrs;
      out.account = observed.account;
      out.account_attrs = observed.account_attrs;
      out.policies.insert(out.policies.end(), observed.policies.begin(), observed.policies.end());
      if (change_route) {
        REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "ordinary-s3"));
        context._conf.apply_changes(nullptr);
      }
      return user_error;
    };
    env.native_requests.ids = [this](uint64_t) {
      ++id_reads;
      return rgw::salad::request_ids {"request", "transaction", "host"};
    };
    env.native_requests.limits = [this](RGWRateLimitInfo& bucket, RGWRateLimitInfo& user,
                                        RGWRateLimitInfo&, RGWRateLimitInfo&) {
      bucket = bucket_limits;
      user = limits;
    };
    env.native_requests.lua.read = [this](const DoutPrefixProvider *dpp, const optional_yield&,
      const std::string& tenant, rgw::lua::context phase)
      -> std::tuple<rgw::lua::LuaCodeType, int> {
      lua_hooks.push_back(phase);
      const auto& state = dynamic_cast<const req_state&>(*dpp);
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      if (state.auth.identity) {
        CHECK("tenant" == tenant);
      }
      if (lua_read_error < 0) {
        return {std::string {}, lua_read_error};
      }
      if (const auto script = lua_scripts.find(phase); script != lua_scripts.end()) {
        return {script->second, 0};
      }
      return {std::string {}, -ENOENT};
    };
    env.native_requests.lua.configure_path = [this](lua_State *L) {
      ++lua_configurations;
      rgw::lua::set_package_path(L, lua_package_path);
    };
    env.owner_buckets = [this](const DoutPrefixProvider *dpp, const optional_yield&,
                               const rgw::salad::owner_bucket_request& request,
                               std::vector<RGWBucketEnt>& rows, std::string& cursor) {
      ++pages;
      const auto *operation = dynamic_cast<const RGWOp *>(dpp);
      REQUIRE(operation);
      CHECK_FALSE(operation->get_req_state()->user);
      if (during_page) {
        during_page();
      }
      CHECK(request.owner == (observed.account ? rgw_owner {observed.account->id}
                                             : rgw_owner {observed.info.user_id}));
      CHECK("tenant" == request.tenant);
      CHECK(rgw::salad::owner_bucket_details::cached == request.details);
      rows.clear();
      cursor.clear();
      const unsigned first = request.marker.empty() ? 0 : unsigned(request.marker.back() - '0') + 1;
      for (unsigned i = first; i < 3 && rows.size() < request.maximum; ++i) {
        rows.emplace_back().bucket.name = "bucket" + std::to_string(i);
      }
      if (first + rows.size() < 3) {
        cursor = rows.back().bucket.name;
      }
      return page_error;
    };
  }

  ~NativeRequest()
  {
    completion_effect = nullptr;
    initiation_effects.erase(backend.get());
    observed_zone_params.erase(zone.get());
    catalog_page = {};
    bucket_observations.erase(backend.get());
    metadata_observations.erase(backend.get());
    upload_observations.erase(backend.get());
    parts_preparations.erase(backend.get());
    abort_effects.erase(backend.get());
    multipart_routes.erase(backend.get());
    write_routes.erase(backend.get());
    write_quota_checks.erase(backend.get());
    quota_periods.erase(zone.get());
    multipart_tags.erase(backend.get());
    bucket_mutations.erase(backend.get());
    writeable_zones.erase(zone.get());
    object_attribute_mutation = {};
    inspect_tag_update = {};
    inspect_public_update = {};
    inspect_version_update = {};
    inspect_configuration_update = {};
    if (backend && zone) {
      backend->svc.zone = nullptr;
    }
    rgw_perf_stop(&context);
  }

public:
  void sign(const std::string& query = {}, const bool v4 = true,
            const std::string& path = "/", const char *method = "GET",
            const RGWOpType request_type = RGW_OP_UNKNOWN)
  {
    client.environment.set("REQUEST_METHOD", method);
    client.environment.set("REQUEST_URI", path);
    client.environment.set("QUERY_STRING", query);
    client.environment.set("HTTP_HOST", "localhost");
    const auto now = ceph::real_clock::now();
    const auto timestamp = ceph::real_clock::to_time_t(now);
    std::tm broken_down;
    gmtime_r(&timestamp, &broken_down);
    char date[32];
    std::strftime(date, sizeof(date), "%Y%m%dT%H%M%SZ", &broken_down);
    client.environment.set("HTTP_X_AMZ_DATE", date);
    const auto scope = rgw::auth::s3::gen_v4_scope(now, "us-east-1", "s3");
    auto signed_headers = std::string {"host"};

    for (const auto& [header, value] : client.environment.get_map()) {
      if (!header.starts_with("HTTP_X_AMZ_") || header == "HTTP_X_AMZ_CONTENT_SHA256") {
        continue;
      }
      auto name = header.substr(5);
      lowercase_dash_transform(name, name.begin(), true);
      signed_headers.append(";").append(name);
    }
    const auto prefix = v4 ? "AWS4-HMAC-SHA256 Credential=ACCESS/" + scope +
      ", SignedHeaders=" + signed_headers + ", Signature=" : std::string {"AWS ACCESS:"};
    client.environment.set("HTTP_AUTHORIZATION", prefix + std::string(64, '0'));
    req_state state {&context, env, &client.environment, 0};
    state.op_type = std::string_view {method} == "POST" && query.starts_with("uploadId=")
      ? RGW_OP_COMPLETE_MULTIPART : std::string_view {method} == "PUT"
      ? path == "/bucket/object" ? query.starts_with("tagging") ? RGW_OP_PUT_OBJ_TAGGING
        : query.starts_with("acl") ? RGW_OP_PUT_ACLS
        : query.starts_with("retention") ? RGW_OP_PUT_OBJ_RETENTION : RGW_OP_PUT_OBJ_LEGAL_HOLD
        : query.starts_with("versioning") ? RGW_OP_SET_BUCKET_VERSIONING
        : query.starts_with("tagging") ? RGW_OP_PUT_BUCKET_TAGGING : RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK
      : RGW_OP_LIST_BUCKETS;
    if (request_type != RGW_OP_UNKNOWN) {
      state.op_type = request_type;
    }
    state.prot_flags = RGW_REST_S3;
    REQUIRE(0 == RGWREST::preprocess(&state, &io));
    state.info.args.set(query);
    REQUIRE(0 == state.info.args.parse(&state));
    state.info.init_meta_info(&state, &state.has_bad_meta, state.prot_flags);
    rgw::auth::s3::AWSGeneralAbstractor abstractor {&context};
    const auto auth = abstractor.get_auth_data(&state);
    const auto signature = auth.signature_factory(&context, "native-secret", auth.string_to_sign);
    client.environment.set("HTTP_AUTHORIZATION", prefix + std::string(signature.c_str(), signature.size()));
  }

  int run(rgw::dmclock::Scheduler* scheduler = nullptr, uint64_t* rdma_bytes = nullptr,
          const optional_yield y = null_yield)
  {
    RGWRestfulIO request_io {&context, &client};
    RGWRequest request {17};
    int status = 0;
    const auto ret = process_request(env, &request, "", &request_io, y, scheduler,
      &account_name, nullptr, &status, rdma_bytes);
    CHECK(status == client.status);
    CHECK(1 == client.completions);
    CHECK(nullptr == env.driver);
    return ret;
  }

  void payload(std::string body, const bool signed_body = true)
  {
    client.environment.set("CONTENT_LENGTH", std::to_string(body.size()));
    if (signed_body) {
      ceph::crypto::SHA256 digest;
      std::array<unsigned char, ceph::crypto::SHA256::digest_size> result;
      digest.Update(reinterpret_cast<const unsigned char*>(body.data()), body.size());
      digest.Final(result.data());
      std::string encoded;
      for (const auto value : result) {
        encoded += fmt::format("{:02x}", value);
      }
      client.environment.set("HTTP_X_AMZ_CONTENT_SHA256", encoded);
    }
    client.input.emplace(std::move(body));
  }

  void prepare_object_listing()
  {
    site = rgw::SiteConfig::make_fake();
    env.site = site.get();
    backend = std::make_unique<RGWRados>();
    env.salad_rados = *backend;
    bucket_resources.bucket.bucket = rgw_bucket {"tenant", "bucket"};
    bucket_resources.bucket.owner = observed.info.user_id;
    bucket_resources.bucket.zonegroup = site->get_zonegroup().get_id();
    bucket_resources.bucket.layout.current_index.layout.type = rgw::BucketIndexType::Indexless;
    bucket_observations[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw_bucket& requested)
      -> std::expected<rgw::salad::integration::rados_request_resources, int> {
      ++bucket_reads;
      const auto& state = dynamic_cast<const req_state&>(dpp);
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK("tenant" == requested.tenant);
      CHECK("bucket" == requested.name);
      if (bucket_error < 0) {
        return std::unexpected(bucket_error);
      }
      return bucket_resources;
    };
  }

  void prepare_bucket_mutation()
  {
    prepare_object_listing();
    zone = std::make_unique<RGWSI_Zone>(&context, nullptr, site.get());
    backend->svc.zone = zone.get();
    writeable_zones[zone.get()] = true;
    bucket_mutations[backend.get()] = [this](const DoutPrefixProvider& dpp,
      RGWBucketInfo& bucket, rgw::salad::integration::rados_bucket_attrs& attrs,
      const std::string_view attribute) {
      ++bucket_updates;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(&bucket == state.get_bucket_info());
      CHECK(&attrs == &state.bucket_attrs);
      CHECK("keep" == attrs.at("unrelated").to_str());
      if (state.info.args.exists("versioning")) {
        CHECK(attribute.empty());
      }
      if (!state.info.args.exists("versioning")) {
        CHECK(attribute == (state.info.args.exists("tagging") ? RGW_ATTR_TAGS : RGW_ATTR_PUBLIC_ACCESS));
      }
      if (bucket_update_error < 0) {
        return bucket_update_error;
      }
      if (state.op == OP_DELETE) {
        attrs.erase(std::string {attribute});
      }
      return 0;
    };
    bucket_resources.bucket_attrs["unrelated"].append("keep");
  }

  void prepare_abort()
  {
    prepare_bucket_mutation();
    REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", "true"));
    context._conf.apply_changes(nullptr);
    multipart_routes[backend.get()] = true;
    abort_effects[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw::salad::integration::rados_multipart_target& target, optional_yield y)
      -> rgw::salad::operation::multipart_abort_result {
      ++aborts;
      const auto& operation = dynamic_cast<const RGWOp&>(dpp);
      const auto& state = *operation.get_req_state();
      CHECK(bool(y));
      CHECK(RGW_OP_ABORT_MULTIPART == state.op_type);
      CHECK("abort_multipart" == std::string_view {operation.name()});
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(&target.bucket == state.get_bucket_info());
      CHECK("object" == target.object.name);
      CHECK("upload-native" == target.upload_id);
      if (abort_error) {
        return std::unexpected {rgw::salad::operation::multipart_abort_error {
          .code = abort_error, .kind = abort_failure_kind
        }};
      }
      return rgw::salad::operation::multipart_abort_receipt {
        .upload_id = target.upload_id, .post_commit_error = abort_post_commit_error
      };
    };
    multipart_tags[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw_obj_key& object) -> std::expected<std::optional<bufferlist>, int> {
      ++destination_tag_reads;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK("object" == object.name);
      return destination_tags;
    };
  }

  void prepare_completion()
  {
    prepare_abort();
    backend->set_context(&context);
    completion.backend = backend.get();
    completion_effect = &completion;
    payload("<CompleteMultipartUpload>\n<Part><PartNumber>1</PartNumber>"
      "<ETag>d41d8cd98f00b204e9800998ecf8427e</ETag></Part></CompleteMultipartUpload>");
  }

  void prepare_initiation()
  {
    prepare_abort();
    backend->set_context(&context);
    bucket_resources.bucket.placement_rule.name = "placement";
    initiation_params.placement_pools["placement"].storage_classes.set_storage_class(
      "COLD", nullptr, nullptr);
    observed_zone_params[zone.get()] = &initiation_params;
    initiation_effects[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw::salad::integration::rados_multipart_init_request& request, optional_yield y)
      -> rgw::salad::operation::multipart_upload_result {
      ++initiations;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(bool(y));
      CHECK("object" == request.object.name);
      CHECK("placement" == request.placement.name);
      REQUIRE(request.actor.has_value());
      CHECK(request.owner == state.owner);
      if (inspect_initiation) {
        inspect_initiation(request);
      }
      if (initiation_error) {
        return std::unexpected {rgw::salad::operation::mutation_error {
          .code = initiation_error, .kind = rgw::salad::operation::mutation_failure_kind::not_committed
        }};
      }
      return rgw::salad::operation::multipart_upload_receipt {
        .object = rgw::salad::plumbing::rgw_bridge::object_identity_for(
          request.bucket.bucket, request.object),
        .mtime = rgw::salad::plumbing::rgw_bridge::convert_time(
          ceph::real_time {std::chrono::seconds {7}}),
        .upload_id = "upload-native", .post_commit_error = initiation_post_commit_error
      };
    };
  }

  void prepare_put()
  {
    prepare_initiation();
    observed.info.op_mask = RGW_OP_TYPE_MODIFY;
    REQUIRE(0 == context._conf.set_val("rgw_salad_route_put_object", "true"));
    context._conf.apply_changes(nullptr);
    write_routes[backend.get()] = [](const auto features) {
      return rgw::salad::integration::supports_object_write_route(features);
    };
    quota_periods[zone.get()] = [this]() -> const RGWPeriod& { return write_period; };
    write_quota_checks[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const RGWQuota& quota, const std::uint64_t size) {
      ++write_quota_calls;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK(RGW_OP_PUT_OBJ == state.op_type);
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(0 == client.received);
      if (inspect_write_quota) {
        inspect_write_quota(state, quota, size);
      }
      return -EDQUOT;
    };
  }

  std::string put_body(const std::string_view query)
  {
    if (query == "tagging") {
      return "<Tagging><TagSet><Tag><Key>scope</Key><Value>native</Value></Tag></TagSet></Tagging>";
    }
    if (query == "publicAccessBlock") {
      return "<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls>"
        "<IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy>"
        "<RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>";
    }
    return "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  }

  void prepare_configuration_write()
  {
    prepare_bucket_mutation();
    bucket_resources.bucket.flags |= BUCKET_VERSIONED;
    bucket_mutations[backend.get()] = [this](const DoutPrefixProvider& dpp,
      RGWBucketInfo& bucket, rgw::salad::integration::rados_bucket_attrs& attrs,
      std::string_view) {
      ++bucket_updates;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(&bucket == state.get_bucket_info());
      CHECK(&attrs == &state.bucket_attrs);
      CHECK("keep" == attrs.at("unrelated").to_str());
      return bucket_update_error;
    };
  }

  static std::string configuration_body(const std::string_view query)
  {
    if (query == "policy") {
      return R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]})";
    }
    if (query == "acl") {
      return {};
    }
    if (query == "encryption") {
      return "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>"
        "<SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule>"
        "</ServerSideEncryptionConfiguration>";
    }
    if (query == "ownershipControls") {
      return "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership>"
        "</Rule></OwnershipControls>";
    }
    if (query == "website") {
      return "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument>"
        "</WebsiteConfiguration>";
    }
    return "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule>"
      "<DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days></DefaultRetention></Rule>"
      "</ObjectLockConfiguration>";
  }

  void prepare_upload_listing()
  {
    prepare_object_listing();
    upload_observations[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw::multipart::upload_listing_request& request)
      -> std::expected<rgw::multipart::upload_listing_page, int> {
      ++upload_pages;
      const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(0 == metadata_reads);
      if (inspect_upload_request) {
        inspect_upload_request(request);
      }
      if (upload_error) {
        return std::unexpected {upload_error};
      }
      return std::move(upload_page);
    };
  }

  void prepare_normal_listing()
  {
    prepare_object_listing();
    bucket_resources.bucket.layout.current_index.layout.type = rgw::BucketIndexType::Normal;
    env.salad_catalog_bindings =
      std::make_shared<rgw::salad::operation::catalog_binding_cache>();
    env.owner_buckets = {};
    catalog_page = [this](bool versions, int maximum) -> CatalogPage {
      ++object_pages;
      CHECK(2 == maximum);
      if (page_error < 0) {
        return std::unexpected(page_error);
      }
      rgw::salad::operation::object_listing_page page;
      auto& row = page.rows.emplace_back();
      row.name = "alpha";
      row.instance = versions ? "version-1" : "";
      row.etag = "etag";
      row.storage_class = "STANDARD";
      row.owner.id = "tenant$owner";
      row.owner.display_name = "native owner";
      row.size = 7;
      row.visibility = rgw::salad::data::version_visibility::current;
      return page;
    };
  }

  void prepare_metadata_views()
  {
    prepare_object_listing();
    env.owner_buckets = {};
    bucket_resources.bucket.flags |= BUCKET_OBJ_LOCK_ENABLED;
    metadata.status = rgw::salad::integration::rgw_object_metadata_status::found;
    metadata.version_id = "selected-version";
    metadata.size = 17;
    metadata.lastmod = ceph::real_clock::from_time_t(1600000000);
    RGWAccessControlPolicy acl;
    acl.create_default(observed.info.user_id, "object <owner>");
    acl.encode(metadata.attrs[RGW_ATTR_ACL]);
    RGWObjTags tags;
    tags.add_tag("scope", "object<&>");
    tags.encode(metadata.attrs[RGW_ATTR_TAGS]);
    RGWObjectRetention retention {"GOVERNANCE", ceph::real_clock::from_time_t(1600000000)};
    retention.encode(metadata.attrs[RGW_ATTR_OBJECT_RETENTION]);
    RGWObjectLegalHold hold {"ON"};
    hold.encode(metadata.attrs[RGW_ATTR_OBJECT_LEGAL_HOLD]);
    metadata_observations[backend.get()] = [this](const DoutPrefixProvider& dpp,
      const rgw_obj_key& key, rgw::salad::integration::object_metadata_route_features features)
      -> rgw::salad::integration::rgw_object_metadata_attempt {
      ++metadata_reads;
      const auto *operation = dynamic_cast<const RGWOp *>(&dpp);
      REQUIRE(operation);
      const auto *state = operation->get_req_state();
      CHECK_FALSE(state->user);
      CHECK_FALSE(state->bucket);
      CHECK_FALSE(state->object);
      CHECK(key == state->object_key);
      if (requested_name) {
        CHECK(*requested_name == key.name);
      }
      CHECK(rgw::salad::integration::metadata_purpose::attribute_view == features.purpose);
      CHECK_FALSE(features.read_data);
      CHECK_FALSE(features.prefetch_data);
      CHECK_FALSE(features.part_number);
      CHECK_FALSE(features.object_parts);
      CHECK((state->op == OP_PUT || state->op == OP_DELETE) == features.write_attribute);
      if (metadata_decline) {
        return {};
      }
      if (metadata_error < 0) {
        return {.attempt = {rgw::salad::serve_status::failed, metadata_error}};
      }
      return {.attempt = {rgw::salad::serve_status::served, 0}, .result = std::move(metadata)};
    };
  }

  void prepare_object_mutation()
  {
    prepare_metadata_views();
    zone = std::make_unique<RGWSI_Zone>(&context, nullptr, site.get());
    backend->svc.zone = zone.get();
    writeable_zones[zone.get()] = true;
    object_attribute_mutation = [this](RGWOp& operation, rgw::sal::Driver* driver,
      req_state& state, rgw::salad::integration::rgw_object_metadata_result& selected,
      const std::string& name, const std::optional<ceph::buffer::list>& value) {
      ++object_updates;
      CHECK_FALSE(driver);
      CHECK_FALSE(state.user);
      CHECK_FALSE(state.bucket);
      CHECK_FALSE(state.object);
      CHECK(value.has_value() == (state.op == OP_PUT));
      const auto type = operation.get_type();
      CHECK((type == RGW_OP_PUT_OBJ_RETENTION ? RGW_ATTR_OBJECT_RETENTION
        : type == RGW_OP_PUT_OBJ_LEGAL_HOLD ? RGW_ATTR_OBJECT_LEGAL_HOLD
        : type == RGW_OP_PUT_ACLS ? RGW_ATTR_ACL : RGW_ATTR_TAGS) == name);
      if (value) {
        auto position = value->cbegin();
        if (type == RGW_OP_PUT_OBJ_TAGGING) {
          RGWObjTags tags;
          tags.decode(position);
          const auto found = tags.get_tags().find("scope");
          REQUIRE(found != tags.get_tags().end());
          CHECK("native" == found->second);
        }
        if (type == RGW_OP_PUT_OBJ_LEGAL_HOLD) {
          RGWObjectLegalHold hold;
          hold.decode(position);
          CHECK("OFF" == hold.get_status());
        }
        if (type == RGW_OP_PUT_OBJ_RETENTION) {
          RGWObjectRetention retention;
          retention.decode(position);
          CHECK("GOVERNANCE" == retention.get_mode());
        }
        if (type == RGW_OP_PUT_ACLS) {
          RGWAccessControlPolicy acl;
          acl.decode(position);
          RGWAccessControlPolicy prior;
          auto previous = selected.attrs.at(RGW_ATTR_ACL).cbegin();
          prior.decode(previous);
          CHECK(acl.get_owner().id == prior.get_owner().id);
        }
      }
      CHECK(selected.found());
      REQUIRE(state.resolved_object.has_value());
      CHECK("selected-version" == state.resolved_object->key.instance);
      CHECK(17 == state.resolved_object->size);
      return object_update_error;
    };
  }

  std::string object_put_body(const std::string_view query)
  {
    if (query == "acl") {
      return "<AccessControlPolicy><Owner><ID>" + observed.info.user_id.to_str() +
        "</ID></Owner><AccessControlList><Grant><Grantee "
        "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"><ID>" +
        observed.info.user_id.to_str() + "</ID></Grantee><Permission>FULL_CONTROL</Permission>"
        "</Grant></AccessControlList></AccessControlPolicy>";
    }
    if (query == "tagging") { return put_body(query); }
    if (query == "legal-hold") { return "<LegalHold><Status>OFF</Status></LegalHold>"; }
    return "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2036-01-01T00:00:00Z</RetainUntilDate></Retention>";
  }

};

TEST_CASE_METHOD(NativeRequest, "unenrolled catalog access needs no authority backend",
                 "[rgw][native-request][catalog]")
{
  RGWSI_Zone zone {&context, nullptr, site.get()};
  librados::Rados disconnected;
  RGWBucketInfo bucket;
  req_state state {&context, env, &client.environment, 0};

  auto binding = rgw::salad::attachment::catalog_binding_for_bucket(
    state, null_yield, disconnected, zone, bucket);
  REQUIRE(binding.has_value());
  CHECK_FALSE(binding->has_value());

  auto generation = rgw::salad::attachment::rados_catalog_generation_for_bucket(
    state, null_yield, disconnected, zone, bucket);
  REQUIRE(generation.has_value());
  CHECK_FALSE(generation->has_value());

  auto shard_generation = rgw::salad::attachment::rados_catalog_generation_for_bucket(
    state, null_yield, disconnected, zone, bucket.bucket, false);
  REQUIRE(shard_generation.has_value());
  CHECK_FALSE(shard_generation->has_value());
}

TEST_CASE_METHOD(NativeRequest, "native object views retain one selected observation without SAL handles",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const std::string view = GENERATE("acl", "tagging", "retention", "legal-hold");
  const std::string version = GENERATE("", "&versionId=version-1", "&versionId=null");
  const auto json = GENERATE(false, true);
  sign(view + version + (json ? "&format=json" : ""), GENERATE(false, true), "/bucket/object");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == metadata_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
  if (view == "acl") {
    CHECK(client.body.contains("object &lt;owner&gt;"));
    CHECK_FALSE(client.body.contains("native owner"));
    CHECK(std::stoull(client.headers.at("Content-Length")) == client.body.size());
  }
  if (view == "tagging") {
    CHECK(client.body.contains(json ? "object<&>" : "object&lt;&amp;&gt;"));
  }
  if (view == "retention") {
    CHECK(client.body.contains("GOVERNANCE"));
    CHECK(client.body.contains("2020-09-13T12:26:40"));
  }
  if (view == "legal-hold") {
    CHECK(client.body.contains("ON"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native multipart upload inventory returns one owning page without SAL preparation",
                 "[rgw][native-request][multipart-uploads]")
{
  prepare_upload_listing();
  const auto json = GENERATE(false, true);
  const auto encoded = GENERATE(false, true);
  const auto enabled = GENERATE(false, true);
  REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", enabled ? "true" : "false"));
  context._conf.apply_changes(nullptr);
  auto& row = upload_page.uploads.emplace_back();
  row.key = "folder/a & b";
  row.upload_id = "raw.id.with.dots";
  row.owner.id = rgw_user {"tenant", "owner"};
  row.owner.display_name = "native owner";
  row.descriptor.emplace();
  row.descriptor->creation.initiated = ceph::real_time {std::chrono::seconds {99}};
  row.descriptor->creation.actor = rgw::multipart::initiator {"actor", "actor name"};
  row.descriptor->storage_class = "ARCHIVE";
  row.descriptor->checksum_type = rgw::cksum::Type::crc32;
  upload_page.uploads.push_back({
    .key = "folder/second", .upload_id = "raw.second", .owner = row.owner
  });
  upload_page.common_prefixes.emplace("folder/z/", true);
  upload_page.next_key_marker = "exact returned key";
  upload_page.next_upload_id_marker = "MPUv2.exact-returned-marker";
  upload_page.truncated = true;
  inspect_upload_request = [](const auto& request) {
    CHECK("folder/" == request.prefix);
    CHECK("/" == request.delimiter);
    CHECK("previous" == request.key_marker);
    CHECK("MPUv2.previous-marker" == request.upload_id_marker);
    CHECK(7 == request.maximum);
  };
  sign(std::string {"uploads&prefix=folder%2F&delimiter=%2F&max-uploads=7&key-marker=previous&upload-id-marker=MPUv2.previous-marker"}
    + (json ? "&format=json" : "") + (encoded ? "&encoding-type=url" : ""),
    GENERATE(false, true), "/bucket");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == upload_pages);
  CHECK(0 == metadata_reads);
  CHECK(0 == object_pages);
  CHECK(client.body.contains("MPUv2.exact-returned-marker"));
  CHECK(client.body.contains(encoded ? "exact%20returned%20key" : "exact returned key"));
  CHECK(client.body.contains("ARCHIVE"));
  CHECK(client.body.contains("CRC32"));
  CHECK(client.body.contains("Initiator"));
  if (json) {
    JSONParser parsed;
    REQUIRE(parsed.parse(std::data(client.body), std::size(client.body)));
    auto* uploads = parsed.find_obj("Uploads");
    REQUIRE(uploads);
    REQUIRE(uploads->is_array());
    auto member = uploads->find_first();
    REQUIRE_FALSE(member.end());
    REQUIRE((*member)->is_object());
    auto* first_key = (*member)->find_obj("Key");
    REQUIRE(first_key);
    CHECK((encoded ? "folder/a%20%26%20b" : "folder/a & b") == first_key->get_data());
    ++member;
    REQUIRE_FALSE(member.end());
    REQUIRE((*member)->is_object());
    auto* second_id = (*member)->find_obj("UploadId");
    REQUIRE(second_id);
    CHECK("raw.second" == second_id->get_data());
    ++member;
    CHECK(member.end());
    auto* prefixes = parsed.find_obj("CommonPrefixes");
    REQUIRE(prefixes);
    CHECK(prefixes->is_array());
    auto prefix = prefixes->find_first();
    REQUIRE_FALSE(prefix.end());
    CHECK((*prefix)->is_object());
  }
}

TEST_CASE_METHOD(NativeRequest, "native upload inventory keeps limits errors and continuation budgets scoped to the reader",
                 "[rgw][native-request][multipart-uploads]")
{
  prepare_upload_listing();
  const auto form = GENERATE(0, 1, 2, 3, 4, 5);
  REQUIRE(0 == context._conf.set_val("rgw_max_listing_results", "1234"));
  context._conf.apply_changes(nullptr);
  const std::string query = form == 0 ? "uploads&max-uploads=-1"
    : form == 1 ? "uploads&max-uploads=50000" : form == 2 ? "uploads&max-uploads=bad"
    : form == 3 ? "uploads&encoding-type=bad" : "uploads";
  if (form == 4 || form == 5) {
    upload_error = form == 4 ? -EAGAIN : -EIO;
  }
  inspect_upload_request = [form](const auto& request) {
    CHECK((form == 0 ? 0 : form == 1 ? 1234 : 1000) == request.maximum);
    CHECK(0 < request.maximum_continuation_bytes);
  };
  sign(query, true, "/bucket");
  client.environment.set("RGW_REQUEST_TARGET_LIMIT", "16384");
  CHECK((form == 2 || form == 3 ? -EINVAL : form == 4 ? -EBUSY
    : form == 5 ? -EIO : 0) == run());
  CHECK((form == 2 || form == 3 ? 400 : form == 4 ? 503 : form == 5 ? 500 : 200) == client.status);
  CHECK((form == 2 || form == 3 ? 0 : 1) == upload_pages);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "native upload inventory retains bucket tag authorization before source I/O",
                 "[rgw][native-request][multipart-uploads]")
{
  prepare_upload_listing();
  const auto matching = GENERATE(false, true);
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:ListBucketMultipartUploads","Resource":"*",)"
    R"("Condition":{"StringEquals":{"s3:ResourceTag/project":"salad"}}}]})");
  RGWObjTags tags;
  tags.add_tag("project", matching ? "salad" : "other");
  tags.encode(bucket_resources.bucket_attrs[RGW_ATTR_TAGS]);
  sign("uploads", true, "/bucket");
  CHECK((matching ? -EACCES : 0) == run());
  CHECK((matching ? 403 : 200) == client.status);
  CHECK((matching ? 0 : 1) == upload_pages);
}

TEST_CASE_METHOD(NativeRequest, "mixed upload query requests defer before native effects",
                 "[rgw][native-request][multipart-uploads]")
{
  prepare_upload_listing();
  sign(GENERATE("uploads&acl", "uploads&policy", "uploads&max-keys=2", "uploads&versionId=old"),
    true, "/bucket");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == upload_pages);
}

TEST_CASE_METHOD(NativeRequest, "native ListParts accepts source failures without SAL handles or fallback",
                 "[rgw][native-request][list-parts]")
{
  prepare_object_listing();
  const auto failure = GENERATE(-EIO, -ETIMEDOUT, -ECANCELED, -ENOENT);
  unsigned preparations = 0;
  if (-ENOENT == failure) {
    bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  }
  parts_preparations[backend.get()] = [&](const DoutPrefixProvider& dpp, const auto& target) {
    ++preparations;
    const auto& state = *dynamic_cast<const RGWOp&>(dpp).get_req_state();
    CHECK_FALSE(state.user);
    CHECK_FALSE(state.bucket);
    CHECK_FALSE(state.object);
    CHECK("object" == target.object.name);
    CHECK("upload-native" == target.upload_id);
    return failure;
  };
  REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", "false"));
  sign("uploadId=upload-native", GENERATE(false, true), "/bucket/object", GENERATE("GET", "HEAD"));
  CHECK((-ENOENT == failure ? -EACCES : failure) == run());
  CHECK(1 == preparations);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == upload_pages);
  if (-ENOENT == failure) {
    CHECK(403 == client.status);
  }
}

TEST_CASE_METHOD(NativeRequest, "ListParts defers mixed query forms before effects",
                 "[rgw][native-request][list-parts]")
{
  prepare_object_listing();
  sign(GENERATE("uploadId=", "uploadId=id&acl", "uploadId=id&tagging",
    "uploadId=id&versionId=old", "uploadId=id&max-keys=2"), true, "/bucket/object");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "native AbortMultipart owns admission and completion without SAL handles",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  const auto projected = GENERATE(false, true);
  for (const auto name : {"rgw_salad_metadata_journal", "rgw_salad_fdb_metadata_projection",
                         "rgw_salad_fdb_metadata_authoritative_head"}) {
    REQUIRE(0 == context._conf.set_val(name, projected ? "true" : "false"));
  }
  REQUIRE(0 == context._conf.set_val("rgw_salad_catalog_store", projected ? "foundationdb" : "rados"));
  context._conf.apply_changes(nullptr);
  if (GENERATE(false, true)) {
    abort_post_commit_error = -EIO;
  }
  sign("uploadId=upload-native", GENERATE(false, true), "/bucket/object", "DELETE");
  NativeScheduler scheduler;
  CHECK(0 == with_request_yield([&](optional_yield y) { return run(&scheduler, nullptr, y); }));
  CHECK(204 == client.status);
  CHECK(client.body.empty());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == aborts);
  CHECK(0 == metadata_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == bucket_updates);
  CHECK(0 == object_updates);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native AbortMultipart never falls back after an executor failure",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  abort_error = GENERATE(-ERR_NO_SUCH_UPLOAD, -EIO, -ETIMEDOUT, -ECANCELED, -EBUSY);
  abort_failure_kind = GENERATE(rgw::salad::operation::mutation_failure_kind::not_committed,
    rgw::salad::operation::mutation_failure_kind::indeterminate);
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  CHECK(abort_error == with_request_yield([&](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(1 == aborts);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == metadata_reads);
  CHECK(400 <= client.status);
  if (-ERR_NO_SUCH_UPLOAD == abort_error) {
    CHECK(404 == client.status);
    CHECK(client.body.contains("NoSuchUpload"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native AbortMultipart rejects admission failures before mutation",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  int expected = -EACCES;
  SECTION("An explicit bucket-policy deny") {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:AbortMultipartUpload","Resource":"*"}]})");
  }
  SECTION("A different bucket owner without an IAM grant") {
    bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  }
  SECTION("A read-only user operation mask") {
    observed.info.op_mask = RGW_OP_TYPE_READ;
    expected = -EPERM;
  }
  SECTION("A read-only zone") {
    writeable_zones[zone.get()] = false;
    expected = -EPERM;
  }
  SECTION("An unavailable bucket") {
    bucket_error = -ENOENT;
    expected = -ERR_NO_SUCH_BUCKET;
  }
  SECTION("A mismatched expected bucket owner") {
    client.environment.set("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER", "other");
  }
  SECTION("A failed scheduler admission") {
    expected = -ERR_RATE_LIMITED;
  }
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  NativeScheduler scheduler;
  if (-ERR_RATE_LIMITED == expected) {
    scheduler.error = -EAGAIN;
  }
  CHECK(expected == with_request_yield([&](optional_yield y) { return run(&scheduler, nullptr, y); }));
  CHECK(0 == aborts);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "native AbortMultipart rejects an altered payload claim before effects",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  payload("");
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  client.environment.set("HTTP_X_AMZ_CONTENT_SHA256", std::string(64, '1'));
  CHECK(0 > with_request_yield([&](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(400 <= client.status);
  CHECK(0 == bucket_reads);
  CHECK(0 == aborts);
}

TEST_CASE_METHOD(NativeRequest, "native AbortMultipart observes destination tags only for IAM conditions",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  const auto outcome = GENERATE(0, 1, 2, 3);
  bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:AbortMultipartUpload","Resource":"*",)"
    R"("Condition":{"StringEquals":{"s3:ExistingObjectTag/scope":"native"}}}]})");
  RGWObjTags tags;
  tags.add_tag("scope", 0 == outcome ? "native" : "other");
  destination_tags->emplace();
  tags.encode(**destination_tags);
  int expected = 0 == outcome ? 0 : -EACCES;
  if (2 == outcome) {
    destination_tags = std::unexpected {-EIO};
    expected = -EIO;
  }
  if (3 == outcome) {
    REQUIRE(0 == context._conf.set_val("rgw_salad_catalog_store", "foundationdb"));
    context._conf.apply_changes(nullptr);
    expected = -ENOTSUP;
  }
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  CHECK(expected == with_request_yield([&](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK((0 == outcome ? 1 : 0) == aborts);
  CHECK((3 == outcome ? 0 : 1) == destination_tag_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "AbortMultipart defers unsupported query and request contexts before effects",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  std::string query = "uploadId=upload-native";
  std::function<void()> after_sign;
  SECTION("An empty upload ID") { query = "uploadId="; }
  SECTION("Mixed tagging") { query += "&tagging"; }
  SECTION("A selected object version") { query += "&versionId=old"; }
  SECTION("A part number") { query += "&partNumber=1"; }
  SECTION("Listing arguments") { query += "&max-parts=2"; }
  SECTION("A nonempty body") { after_sign = [&] { payload("not an abort body"); }; }
  SECTION("Chunked framing") {
    after_sign = [&] { client.environment.set("HTTP_TRANSFER_ENCODING", "chunked"); };
  }
  SECTION("A disabled route") {
    REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", "false"));
    context._conf.apply_changes(nullptr);
  }
  SECTION("Backend synchronization requires the enclosing route") {
    multipart_routes[backend.get()] = false;
  }
  SECTION("A missing native zone capability") { backend->svc.zone = nullptr; }
  sign(query, true, "/bucket/object", "DELETE");
  if (after_sign) {
    after_sign();
  }
  const auto result = with_request_yield([&](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    return rgw::salad::try_process_request(state, user, "", io, y,
      nullptr, nullptr, nullptr, nullptr);
  });
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == aborts);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "AbortMultipart retains required bucket-logging context before Lua hooks",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING].append("enclosing logging context");
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  const auto result = with_request_yield([&](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    const auto result = rgw::salad::try_process_request(state, user, "", io, y,
      nullptr, nullptr, nullptr, nullptr);
    CHECK_FALSE(state.user);
    CHECK_FALSE(state.bucket);
    CHECK_FALSE(state.object);
    CHECK(state.salad_native_bucket != nullptr);
    return result;
  });
  CHECK_FALSE(result.handled());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(lua_hooks.empty());
  CHECK(0 == aborts);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "AbortMultipart requires asynchronous native admission",
                 "[rgw][native-request][abort-multipart]")
{
  prepare_abort();
  sign("uploadId=upload-native", true, "/bucket/object", "DELETE");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == aborts);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart verifies and publishes without SAL handles",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  const auto versioned = GENERATE(false, true);
  const auto account = GENERATE(false, true);
  if (versioned) {
    bucket_resources.bucket.flags |= BUCKET_VERSIONED;
  }
  if (account) {
    observed.account.emplace();
    observed.account->id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    bucket_resources.bucket.owner = observed.account->id;
    observed.policies.emplace_back(&context, nullptr,
      R"({"Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]})", false);
  }
  sign("uploadId=upload-native", GENERATE(false, true), "/bucket/object", "POST");
  NativeScheduler scheduler;
  REQUIRE(0 == with_request_yield([this, &scheduler](optional_yield y) {
    return run(&scheduler, nullptr, y);
  }));
  CHECK(200 == client.status);
  CHECK(client.body.contains("CompleteMultipartUploadResult"));
  CHECK(client.body.contains(completion.observed_etag));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == completion.locks);
  CHECK(1 == completion.reads);
  CHECK(1 == completion.commits);
  CHECK(1 == completion.reservations);
  CHECK(1 == completion.publications);
  CHECK(0 == metadata_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(client.input->size() == client.received);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
  if (versioned) {
    CHECK(!completion.published.instance.empty());
    CHECK(completion.published.instance == client.headers.at("x-amz-version-id"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native initiation supplies placement ownership and attributes without SAL handles",
                 "[rgw][native-request][init-multipart]")
{
  prepare_initiation();
  const std::string storage = GENERATE("", "COLD");
  const auto checksum = GENERATE(false, true);
  const auto enforced = GENERATE(false, true);
  const auto account = GENERATE(false, true);
  if (account) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    bucket_resources.bucket.owner = observed.account->id;
    observed.policies.emplace_back(&context, nullptr,
      R"({"Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]})", false);
  }
  if (enforced) {
    encode(rgw::s3::OwnershipControls {rgw::s3::ObjectOwnership::BucketOwnerEnforced},
      bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  }
  client.environment.set("HTTP_X_AMZ_STORAGE_CLASS", storage);
  client.environment.set("HTTP_X_AMZ_ACL", "bucket-owner-full-control");
  client.environment.set("HTTP_X_AMZ_TAGGING", "scope=native");
  if (checksum) {
    client.environment.set("HTTP_X_AMZ_CHECKSUM_ALGORITHM", "CRC32");
  }
  inspect_initiation = [this, storage, checksum](const auto& request) {
    CHECK((storage.empty() ? "STANDARD" : storage) == request.placement.get_storage_class());
    CHECK((checksum ? rgw::cksum::Type::crc32 : rgw::cksum::Type::none) == request.checksum);
    REQUIRE(request.actor.has_value());
    CHECK(!request.actor->id.empty());
    RGWAccessControlPolicy acl;
    auto position = request.attrs.at(RGW_ATTR_ACL).cbegin();
    acl.decode(position);
    CHECK(acl.get_owner().id == request.bucket.owner);
    RGWObjTags tags;
    position = request.attrs.at(RGW_ATTR_TAGS).cbegin();
    tags.decode(position);
    const auto tag = tags.get_tags().find("scope");
    REQUIRE(tag != tags.get_tags().end());
    CHECK("native" == tag->second);
  };
  sign("uploads", GENERATE(false, true), "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  NativeScheduler scheduler;
  REQUIRE(0 == with_request_yield([this, &scheduler](optional_yield y) {
    return run(&scheduler, nullptr, y);
  }));
  CHECK(200 == client.status);
  CHECK(client.body.contains("InitiateMultipartUploadResult"));
  CHECK(client.body.contains("upload-native"));
  CHECK(1 == initiations);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == client.received);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native write placement uses header facts followed by prerequest Lua",
                 "[rgw][native-request][init-multipart][put-preparation]")
{
  prepare_initiation();
  const std::string storage = GENERATE("", "COLD", "unknown");
  client.environment.set("HTTP_X_AMZ_STORAGE_CLASS", "COLD");
  lua_scripts[rgw::lua::context::preRequest] = fmt::format(R"(
    assert(Request.HTTP.StorageClass == "COLD")
    Request.HTTP.StorageClass = "{}"
  )", storage);
  inspect_initiation = [storage](const auto& request) {
    CHECK((storage.empty() ? "STANDARD" : storage) == request.placement.get_storage_class());
  };
  sign("uploads", true, "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);

  CHECK(("unknown" == storage ? -EINVAL : 0) ==
    with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(("unknown" == storage ? 0 : 1) == initiations);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "disabled plain PUT defers before authentication and body work",
                 "[rgw][native-request][put-preparation]")
{
  prepare_initiation();
  payload(GENERATE("", "payload"));
  const std::string query = GENERATE("", "probe=%61");
  sign(query, true, "/bucket/object", "PUT", RGW_OP_PUT_OBJ);
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  NativeScheduler scheduler;

  const auto result = rgw::salad::try_process_request(state, user, "", io, null_yield,
    &scheduler, nullptr, nullptr, nullptr);

  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == client.received);
  CHECK(0 == client.completions);
  CHECK(0 == scheduler.scheduled);
  CHECK(lua_hooks.empty());
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE_METHOD(NativeRequest, "native plain PUT reaches its existing quota boundary without SAL handles",
                 "[rgw][native-request][put-admission]")
{
  prepare_put();
  const std::string body = GENERATE("", "payload");
  const auto signed_body = GENERATE(false, true);
  const auto account = GENERATE(false, true);
  const auto enforced = GENERATE(false, true);
  if (account) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    bucket_resources.bucket.owner = observed.account->id;
    observed.policies.emplace_back(&context, nullptr,
      R"({"Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]})", false);
  }
  if (enforced) {
    encode(rgw::s3::OwnershipControls {rgw::s3::ObjectOwnership::BucketOwnerEnforced},
      bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  }
  client.environment.set("HTTP_X_AMZ_STORAGE_CLASS", "COLD");
  client.environment.set("HTTP_X_AMZ_ACL", "bucket-owner-full-control");
  payload(body, signed_body);
  inspect_write_quota = [body, enforced, signed_body](const req_state& state,
    const RGWQuota&, const std::uint64_t size) {
    CHECK(body.size() == size);
    CHECK("COLD" == state.dest_placement.get_storage_class());
    CHECK((signed_body && !body.empty()) == bool(state.auth.completer));
    if (enforced) {
      CHECK(rgw::s3::ObjectOwnership::BucketOwnerEnforced == state.bucket_object_ownership);
    }
  };
  sign("", true, "/bucket/object", "PUT", RGW_OP_PUT_OBJ);
  NativeScheduler scheduler;
  rgw::salad::request_user user;
  req_state state {&context, env, &client.environment, 17};

  const auto result = rgw::salad::try_process_request(state, user, "", io, null_yield,
    &scheduler, nullptr, nullptr, nullptr);

  REQUIRE(result.handled());
  CHECK(-EDQUOT == result.ret);
  CHECK(1 == client.completions);
  CHECK(1 == write_quota_calls);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == client.received);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "unsupported plain PUT shapes defer before observations or body work",
                 "[rgw][native-request][put-admission]")
{
  prepare_put();
  payload("payload");
  const std::string shape = GENERATE("v2", "length", "query", "part", "append", "rdma",
    "decoded", "trailer", "encoding", "streaming", "crypto", "default-key", "capability", "transfer");
  const std::string query = "query" == shape ? "probe=%61" : "part" == shape
    ? "uploadId=upload&partNumber=1" : "append" == shape ? "append&position=0" : "";
  sign(query, "v2" != shape, "/bucket/object", "PUT", RGW_OP_PUT_OBJ);
  if ("length" == shape) { client.environment.remove("CONTENT_LENGTH"); }
  if ("rdma" == shape) { client.environment.set("HTTP_X_AMZ_RDMA_TOKEN", "token"); }
  if ("decoded" == shape) { client.environment.set("HTTP_X_AMZ_DECODED_CONTENT_LENGTH", "7"); }
  if ("trailer" == shape) { client.environment.set("HTTP_X_AMZ_TRAILER", "x-amz-checksum-crc32"); }
  if ("encoding" == shape) { client.environment.set("HTTP_CONTENT_ENCODING", "gzip, aws-chunked"); }
  if ("streaming" == shape) {
    client.environment.set("HTTP_X_AMZ_CONTENT_SHA256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD");
  }
  if ("crypto" == shape) { client.environment.set("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION", "AES256"); }
  if ("default-key" == shape) {
    REQUIRE(0 == context._conf.set_val("rgw_crypt_default_encryption_key", "deferred"));
    context._conf.apply_changes(nullptr);
  }
  if ("capability" == shape) { write_routes[backend.get()] = [](const auto) { return false; }; }
  if ("transfer" == shape) { client.environment.set("HTTP_TRANSFER_ENCODING", "chunked"); }
  rgw::salad::request_user user;
  req_state state {&context, env, &client.environment, 17};
  NativeScheduler scheduler;

  const auto result = rgw::salad::try_process_request(state, user, "", io, null_yield,
    &scheduler, nullptr, nullptr, nullptr);

  CAPTURE(shape);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == write_quota_calls);
  CHECK(0 == metadata_reads);
  CHECK(0 == client.received);
  CHECK(0 == client.completions);
  CHECK(0 == scheduler.scheduled);
  CHECK(lua_hooks.empty());
}

TEST_CASE_METHOD(NativeRequest, "plain PUT retains bucket contexts before hooks and body consumption",
                 "[rgw][native-request][put-admission]")
{
  prepare_put();
  payload("payload");
  const std::string context_kind = GENERATE("logging", "crypto", "swift", "system");
  if ("logging" == context_kind) {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING].append("enclosing context");
  }
  if ("crypto" == context_kind) {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY].append("enclosing context");
  }
  if ("swift" == context_kind) { bucket_resources.bucket.swift_versioning = true; }
  if ("system" == context_kind) { observed.info.system = true; }
  sign("", true, "/bucket/object", "PUT", RGW_OP_PUT_OBJ);
  rgw::salad::request_user user;
  req_state state {&context, env, &client.environment, 17};

  const auto result = rgw::salad::try_process_request(state, user, "", io, null_yield,
    nullptr, nullptr, nullptr, nullptr);

  CHECK_FALSE(result.handled());
  CHECK(1 == user_reads);
  CHECK(("system" == context_kind ? 0 : 1) == bucket_reads);
  CHECK(("system" != context_kind) == bool(state.salad_native_bucket));
  CHECK(state.auth.completer);
  CHECK(lua_hooks.empty());
  CHECK(0 == write_quota_calls);
  CHECK(0 == client.received);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "accepted plain PUT failures remain terminal before streaming",
                 "[rgw][native-request][put-admission]")
{
  prepare_put();
  payload("payload");
  int expected = -EACCES;
  SECTION("Parameter failure precedes IAM denial") {
    client.environment.set("HTTP_X_AMZ_ACL", "private");
    client.environment.set("HTTP_X_AMZ_GRANT_READ",
      "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"");
    expected = -ERR_INVALID_REQUEST;
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})");
  }
  SECTION("IAM denial") {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})");
  }
  SECTION("Post-auth hook denial") {
    lua_scripts[rgw::lua::context::postAuth] = "return -1";
    expected = -EPERM;
  }
  SECTION("Capability change after admission") {
    const auto calls = std::make_shared<unsigned>(0);
    write_routes[backend.get()] = [calls](const auto) { return 0 == (*calls)++; };
    expected = -ENOTSUP;
  }
  sign("", true, "/bucket/object", "PUT", RGW_OP_PUT_OBJ);
  rgw::salad::request_user user;
  req_state state {&context, env, &client.environment, 17};

  const auto result = rgw::salad::try_process_request(state, user, "", io, null_yield,
    nullptr, nullptr, nullptr, nullptr);

  REQUIRE(result.handled());
  CHECK(expected == result.ret);
  CHECK(1 == client.completions);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == write_quota_calls);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "native initiation preserves explicit self and group grant policies",
                 "[rgw][native-request][init-multipart][init-grants]")
{
  prepare_initiation();
  const auto account = GENERATE(false, true);
  const auto group = GENERATE(false, true);
  const auto full_control = GENERATE(false, true);
  if (account) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.account->name = "native account";
    observed.info.account_id = observed.account->id;
    bucket_resources.bucket.owner = observed.account->id;
    observed.policies.emplace_back(&context, nullptr,
      R"({"Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]})", false);
  }
  auto grantees = fmt::format("id=\"{}\"", to_string(bucket_resources.bucket.owner));
  if (group) {
    grantees += ",uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"";
  }
  client.environment.set(full_control ? "HTTP_X_AMZ_GRANT_FULL_CONTROL" : "HTTP_X_AMZ_GRANT_READ",
    grantees);
  inspect_initiation = [group, full_control](const auto& request) {
    RGWAccessControlPolicy policy;
    auto position = request.attrs.at(RGW_ATTR_ACL).cbegin();
    policy.decode(position);
    CHECK(policy.get_owner().id == request.owner.id);
    CHECK(policy.get_owner().display_name == request.owner.display_name);
    REQUIRE((group ? 2 : 1) == policy.get_acl().get_grant_map().size());
    for (const auto& [id, grant] : policy.get_acl().get_grant_map()) {
      CHECK((full_control ? RGW_PERM_FULL_CONTROL : RGW_PERM_READ) ==
        grant.get_permission().get_permissions());
      if (const auto *user = grant.get_user()) {
        CHECK(user->id == request.owner.id);
        CHECK(user->name == request.owner.display_name);
        continue;
      }
      REQUIRE(grant.get_group());
      CHECK(ACL_GROUP_ALL_USERS == grant.get_group()->type);
    }
  };
  sign("uploads", GENERATE(false, true), "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  REQUIRE(0 == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(200 == client.status);
  CHECK(1 == initiations);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "native initiation rejects invalid grants before creating an upload",
                 "[rgw][native-request][init-multipart][init-grants]")
{
  prepare_initiation();
  const auto v4 = GENERATE(false, true);
  int expected = -EINVAL;
  SECTION("Malformed grant") { client.environment.set("HTTP_X_AMZ_GRANT_READ", "malformed"); }
  SECTION("Unknown grantee type") { client.environment.set("HTTP_X_AMZ_GRANT_READ", "unknown=owner"); }
  SECTION("Unknown group") { client.environment.set("HTTP_X_AMZ_GRANT_READ", "uri=unknown"); }
  SECTION("Mixed canned and explicit grants") {
    client.environment.set("HTTP_X_AMZ_ACL", "private");
    client.environment.set("HTTP_X_AMZ_GRANT_READ", "id=unobserved");
    expected = -ERR_INVALID_REQUEST;
  }
  SECTION("Authorization precedes grant resolution") {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})");
    client.environment.set("HTTP_X_AMZ_GRANT_READ", "id=unobserved");
    expected = -EACCES;
  }
  sign("uploads", v4, "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  CHECK(expected == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == initiations);
  CHECK(0 == metadata_reads);
  CHECK(0 == destination_tag_reads);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "native initiation preserves admission and terminal outcomes",
                 "[rgw][native-request][init-multipart]")
{
  prepare_initiation();
  int expected = 0;
  unsigned writes = 0;
  SECTION("Invalid storage placement") {
    client.environment.set("HTTP_X_AMZ_STORAGE_CLASS", "unknown");
    expected = -EINVAL;
  }
  SECTION("Enforced ownership rejects a public canned ACL") {
    encode(rgw::s3::OwnershipControls {rgw::s3::ObjectOwnership::BucketOwnerEnforced},
      bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
    client.environment.set("HTTP_X_AMZ_ACL", "public-read");
    expected = -ERR_ACLS_NOT_SUPPORTED;
  }
  SECTION("An IAM deny") {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})");
    expected = -EACCES;
  }
  SECTION("Native initiation fails") { initiation_error = expected = -EIO; writes = 1; }
  SECTION("An acknowledged initiation has a deferred error") {
    initiation_post_commit_error = -EIO;
    writes = 1;
  }
  sign("uploads", true, "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  CHECK(expected == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(writes == initiations);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "initiation defers unsupported request shapes before observations",
                 "[rgw][native-request][init-multipart]")
{
  prepare_initiation();
  std::string query = "uploads";
  bool asynchronous = true;
  SECTION("Encryption headers") { client.environment.set("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION", "AES256"); }
  SECTION("A body") { payload("unexpected"); }
  SECTION("A selected version") { query += "&versionId=old"; }
  SECTION("Mixed multipart commands") { query += "&uploadId=other"; }
  SECTION("Synchronous execution") { asynchronous = false; }
  SECTION("Route disabled") {
    REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", "false"));
    context._conf.apply_changes(nullptr);
  }
  sign(query, true, "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  const auto result = with_request_yield([this, asynchronous](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    return rgw::salad::try_process_request(state, user, "", io,
      asynchronous ? y : optional_yield {null_yield}, nullptr, nullptr, nullptr, nullptr);
  });
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == initiations);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "initiation retains required enclosing context before hooks",
                 "[rgw][native-request][init-multipart]")
{
  prepare_initiation();
  bucket_resources.bucket_attrs[GENERATE(RGW_ATTR_BUCKET_LOGGING,
    RGW_ATTR_BUCKET_ENCRYPTION_POLICY)].append("enclosing context");
  sign("uploads", true, "/bucket/object", "POST", RGW_OP_INIT_MULTIPART);
  const auto result = with_request_yield([this](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    auto result = rgw::salad::try_process_request(state, user, "", io, y,
      nullptr, nullptr, nullptr, nullptr);
    CHECK(state.salad_native_bucket);
    return result;
  });
  CHECK_FALSE(result.handled());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(lua_hooks.empty());
  CHECK(0 == initiations);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "shared buffered readers retain signed payload verification results",
                 "[rgw][native-request][body-auth-result]")
{
  struct BufferedInput final : RGWOp {
    using RGWOp::get_json_input;
    using RGWOp::read_all_input;
    int verify_permission(optional_yield) override { return 0; }
    void execute(optional_yield) override {}
    const char* name() const override { return "buffered-input-test"; }
  } operation;
  struct ObservedCompletion final : rgw::auth::Completer {
    rgw::auth::Completer::cmplptr_t original;
    unsigned& calls;
    ObservedCompletion(rgw::auth::Completer::cmplptr_t original, unsigned& calls)
      : original(std::move(original)), calls(calls)
    {}
    bool complete() override { ++calls; return original->complete(); }
    void modify_request_state(const DoutPrefixProvider* dpp, req_state* state) override
    {
      original->modify_request_state(dpp, state);
    }
  };
  const auto json = GENERATE(false, true);
  const auto type = GENERATE(RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK, RGW_OP_PERIOD_POST);
  CAPTURE(json, type);
  unsigned calls = 0;
  unsigned expected_calls = 1;
  std::uint64_t maximum = 1024;
  int expected = 0;
  bool change_after_signing = false;
  std::string body = "{\n\"enabled\":true,\"max_size\":1024,\"max_objects\":7}";
  SECTION("A matching signed body") {}
  SECTION("Changed whitespace preserves JSON but fails authentication") {
    change_after_signing = true;
    expected = -ERR_AMZ_CONTENT_SHA256_MISMATCH;
  }
  SECTION("A read bound fails before payload completion") {
    maximum = 1;
    expected = -ERANGE;
    expected_calls = 0;
  }
  SECTION("JSON parse errors retain their existing precedence") {
    body = "{incomplete";
    expected = json ? -EINVAL : 0;
    expected_calls = json ? 0 : 1;
  }
  payload(body);
  const auto admin = type == RGW_OP_PERIOD_POST;
  sign("", true, admin ? "/admin/realm/period" : "/bucket", admin ? "POST" : "PUT", type);
  if (change_after_signing) {
    client.input->at(client.input->find('\n')) = ' ';
  }
  rgw::salad::request_user user;
  req_state state {&context, env, &client.environment, 17};
  state.op_type = type;
  state.prot_flags = RGW_REST_S3;
  REQUIRE(0 == RGWREST::preprocess(&state, &io));
  state.info.init_meta_info(&state, &state.has_bad_meta, state.prot_flags);
  REQUIRE(0 == salad::rgw::authenticate_request(
    state, user, salad::rgw::request_payload::buffered));
  REQUIRE(state.auth.completer);
  state.auth.completer = std::make_shared<ObservedCompletion>(state.auth.completer, calls);
  operation.init(nullptr, &state, nullptr);
  int result = 0;
  if (json) {
    RGWQuotaInfo quota;
    bool empty = true;
    result = operation.get_json_input(&context, &state, quota, maximum, &empty);
    if (result == 0) {
      CHECK_FALSE(empty);
      CHECK(quota.enabled);
      CHECK(1024 == quota.max_size);
      CHECK(7 == quota.max_objects);
    }
  }
  if (!json) {
    auto [status, data] = operation.read_all_input(&state, maximum);
    result = status;
    CHECK(data.length() == client.received);
  }
  CHECK(expected == result);
  CHECK(expected_calls == calls);
  CHECK(bool(state.auth.completer) == (0 == calls));
  CHECK(client.received == (-ERANGE == expected ? 0 : body.size()));
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart preserves terminal preparation and publication failures",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  int expected = -EIO;
  unsigned locks = 1, reads = 1, reservations = 0, commits = 0;
  SECTION("Lock acquisition fails") {
    completion.lock_error = expected = -EBUSY;
    reads = 0;
  }
  SECTION("Upload metadata cannot be read") { completion.read_error = -EIO; }
  SECTION("Notification reservation fails") {
    completion.reserve_error = expected = -ENOSPC;
    reservations = 1;
  }
  SECTION("A conditional publication is rejected") {
    completion.commit_error = expected = -ECANCELED;
    reservations = commits = 1;
  }
  SECTION("Publication outcome is uncertain") {
    completion.commit_error = expected = -ETIMEDOUT;
    completion.failure_kind = rgw::salad::operation::mutation_failure_kind::indeterminate;
    reservations = commits = 1;
  }
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  CHECK(expected == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(locks == completion.locks);
  CHECK(reads == completion.reads);
  CHECK(reservations == completion.reservations);
  CHECK(commits == completion.commits);
  CHECK(0 == completion.publications);
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart retains acknowledged commits despite effect failures",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  SECTION("Post-commit cleanup reports an error") { completion.post_commit_error = -EIO; }
  SECTION("Notification publication reports an error") { completion.publish_error = -EIO; }
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  CHECK(0 == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(200 == client.status);
  CHECK(1 == completion.commits);
  CHECK(1 == completion.publications);
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart rejects bad bodies before acquiring the upload lock",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  bool change_after_signing = false;
  int expected = -ERR_MALFORMED_XML;
  SECTION("A malformed completion document") { payload("<incomplete"); }
  SECTION("An empty completion document") { payload(""); }
  SECTION("Signed whitespace changes preserve XML but fail payload verification") {
    change_after_signing = true;
    expected = -ERR_AMZ_CONTENT_SHA256_MISMATCH;
  }
  SECTION("The declared document exceeds the configured bound") {
    REQUIRE(0 == context._conf.set_val("rgw_max_put_param_size", "1"));
    context._conf.apply_changes(nullptr);
    expected = -ERANGE;
  }
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  if (change_after_signing) {
    client.input->at(client.input->find('\n')) = ' ';
  }
  CHECK(expected == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(0 == completion.locks);
  CHECK(0 == completion.reads);
  CHECK(0 == completion.commits);
  CHECK(0 == completion.reservations);
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart authorizes before consuming the body",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  int expected = -EACCES;
  SECTION("An explicit IAM deny") {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})");
  }
  SECTION("The user has no write operation mask") {
    observed.info.op_mask = RGW_OP_TYPE_READ;
    expected = -EPERM;
  }
  SECTION("An account user has no granting policy") {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    bucket_resources.bucket.owner = observed.account->id;
  }
  SECTION("The scheduler rejects admission") { expected = -ERR_RATE_LIMITED; }
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  NativeScheduler scheduler;
  if (-ERR_RATE_LIMITED == expected) {
    scheduler.error = -EAGAIN;
  }
  CHECK(expected == with_request_yield([this, &scheduler](optional_yield y) {
    return run(&scheduler, nullptr, y);
  }));
  CHECK(0 == client.received);
  CHECK(0 == completion.locks);
  CHECK(0 == completion.commits);
}

TEST_CASE_METHOD(NativeRequest, "native CompleteMultipart retries retain the selected completed object",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  completion.lock_error = -ENOENT;
  int expected = 0;
  SECTION("The current object matches the requested part ETags") {}
  SECTION("A different object cannot satisfy the retry") {
    completion.observed_etag = "different";
    expected = -ERR_NO_SUCH_UPLOAD;
  }
  SECTION("A failed object observation cannot satisfy the retry") {
    completion.observe_error = expected = -ETIMEDOUT;
  }
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  CHECK(expected == with_request_yield([this](optional_yield y) { return run(nullptr, nullptr, y); }));
  CHECK(1 == completion.locks);
  CHECK(1 == completion.observations);
  CHECK(0 == completion.reads);
  CHECK(0 == completion.commits);
  CHECK(0 == completion.publications);
  if (0 == expected) {
    CHECK("existing-version" == client.headers.at("x-amz-version-id"));
    CHECK(client.body.contains(completion.observed_etag));
  }
}

TEST_CASE_METHOD(NativeRequest, "CompleteMultipart defers unsupported contexts before observations",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  std::string query = "uploadId=upload-native";
  bool chunked = false;
  bool asynchronous = true;
  SECTION("An empty upload ID") { query = "uploadId="; }
  SECTION("Mixed query fields") { query += "&tagging"; }
  SECTION("A requested object version") { query += "&versionId=old"; }
  SECTION("A part-number operation") { query += "&partNumber=1"; }
  SECTION("Synchronous execution") { asynchronous = false; }
  SECTION("Chunked framing") { chunked = true; }
  SECTION("The native route is disabled") {
    REQUIRE(0 == context._conf.set_val("rgw_salad_route_multipart", "false"));
    context._conf.apply_changes(nullptr);
  }
  SECTION("Backend synchronization requires the enclosing route") {
    multipart_routes[backend.get()] = false;
  }
  sign(query, true, "/bucket/object", "POST");
  if (chunked) {
    client.environment.set("HTTP_TRANSFER_ENCODING", "chunked");
  }
  const auto result = with_request_yield([this, asynchronous](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    return rgw::salad::try_process_request(state, user, "", io,
      asynchronous ? y : optional_yield {null_yield}, nullptr, nullptr, nullptr, nullptr);
  });
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == client.received);
  CHECK(0 == completion.locks);
}

TEST_CASE_METHOD(NativeRequest, "CompleteMultipart retains required logging context before body or hooks",
                 "[rgw][native-request][complete-multipart]")
{
  prepare_completion();
  bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING].append("enclosing logging context");
  sign("uploadId=upload-native", true, "/bucket/object", "POST");
  const auto result = with_request_yield([this](optional_yield y) {
    req_state state {&context, env, &client.environment, 17};
    rgw::salad::request_user user;
    return rgw::salad::try_process_request(state, user, "", io, y,
      nullptr, nullptr, nullptr, nullptr);
  });
  CHECK_FALSE(result.handled());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == client.received);
  CHECK(lua_hooks.empty());
  CHECK(0 == completion.locks);
}

TEST_CASE_METHOD(NativeRequest, "native object ACL HEAD has GET length and no response body",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const std::string version = GENERATE("", "&versionId=version-1", "&versionId=null");
  sign("acl" + version, GENERATE(false, true), "/bucket/object", "HEAD");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(client.body.empty());
  CHECK(100 < std::stoull(client.headers.at("Content-Length")));
  CHECK(1 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "absent object tags do not publish unrelated prepared IAM tags",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  metadata.attrs.erase(RGW_ATTR_TAGS);
  sign("tagging", true, "/bucket/object");
  req_state state {&context, env, &client.environment, 17};
  state.tagset.add_tag("unrelated", "bucket");
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK(result.handled());
  CHECK(0 == result.ret);
  CHECK(200 == client.status);
  CHECK_FALSE(client.body.contains("unrelated"));
  CHECK_FALSE(client.body.contains("<Tag>"));
}

TEST_CASE_METHOD(NativeRequest, "native object views reuse the S3 decoded name and name limits",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const auto form = GENERATE(0, 1, 2, 3, 4);
  std::string path = "/bucket/dir%2Fobject%20%3C%26%3E";
  requested_name = "dir/object <&>";
  if (1 == form) {
    path = "/bucket/dir/object/";
    requested_name = "dir/object/";
  }
  if (2 == form) {
    path = "/bucket/%CF%80";
    requested_name = "\xcf\x80";
  }
  if (3 <= form) {
    requested_name = std::string(3 == form ? 1024 : 1025, 'x');
    path = fmt::format("/bucket/{}", *requested_name);
  }
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, path);
  CHECK((4 == form ? -ERR_INVALID_OBJECT_NAME : 0) == run());
  CHECK((4 == form ? 0 : 1) == bucket_reads);
  CHECK((4 == form ? 0 : 1) == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "native attribute views distinguish absent malformed and unlocked records",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const std::string view = GENERATE("tagging", "retention", "legal-hold");
  const auto content = GENERATE(0, 1, 2);
  const auto locked = GENERATE(false, true);
  const auto attribute = view == "tagging" ? RGW_ATTR_TAGS
    : view == "retention" ? RGW_ATTR_OBJECT_RETENTION : RGW_ATTR_OBJECT_LEGAL_HOLD;
  if (!locked) {
    bucket_resources.bucket.flags &= ~BUCKET_OBJ_LOCK_ENABLED;
  }
  if (0 == content) {
    metadata.attrs.erase(attribute);
  }
  if (1 == content) {
    metadata.attrs[attribute] = {};
  }
  const auto expected = view != "tagging" && !locked ? -ERR_INVALID_REQUEST
    : content == 1 ? -EIO
    : view != "tagging" && content == 0 ? -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION : 0;
  sign(view, true, "/bucket/object");
  CHECK(expected == run());
  CHECK((0 == expected) == (200 == client.status));
  CHECK(1 == metadata_reads);
  if (expected < 0) {
    CHECK_FALSE(client.body.contains("<Tagging"));
    CHECK_FALSE(client.body.contains("<Retention"));
    CHECK_FALSE(client.body.contains("<LegalHold"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native object misses preserve list permission privacy",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  metadata.status = GENERATE(rgw::salad::integration::rgw_object_metadata_status::missing,
    rgw::salad::integration::rgw_object_metadata_status::delete_marker);
  const auto deny_listing = GENERATE(false, true);
  observed.info.admin = GENERATE(false, true);
  if (deny_listing) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*"}]})", false);
  }
  const auto expected = deny_listing && !observed.info.admin ? -EACCES : -ENOENT;
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, "/bucket/missing");
  CHECK(expected == run());
  CHECK((expected == -EACCES ? 403 : 404) == client.status);
  if (-ENOENT == expected) {
    CHECK((metadata.status == rgw::salad::integration::rgw_object_metadata_status::delete_marker
      ? "true" : "false") == client.headers.at("x-amz-delete-marker"));
  }
  if (-EACCES == expected) {
    CHECK_FALSE(client.headers.contains("x-amz-delete-marker"));
  }
  CHECK(1 == metadata_reads);
  CHECK(0 == pages);
  CHECK_FALSE(client.body.contains("<Tagging"));
}

TEST_CASE_METHOD(NativeRequest, "accepted object view failures never prepare a SAL fallback",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  metadata_error = GENERATE(-EIO, -EAGAIN, -ENODATA);
  metadata_decline = GENERATE(false, true);
  const auto expected = metadata_decline ? -ENOTSUP : metadata_error == -ENODATA ? -EACCES : metadata_error;
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, "/bucket/object");
  CHECK(expected == run());
  CHECK(1 == metadata_reads);
  CHECK(0 == pages);
  CHECK(1 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "mandatory view observation is terminal for enclosing consumers too",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  metadata_decline = true;
  sign("tagging", true, "/bucket/object");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto attempt = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK(attempt.handled());
  CHECK(-ENOTSUP == attempt.ret);
  rgw::salad::attachment::s3::get_object_tagging operation;
  operation.init(nullptr, &state, nullptr);
  // The normal handler distinguishes nullopt (prepare compatibility) from an
  // error. Do not let the pure entry's value_or() conceal a wrong decline here.
  const auto enclosing = salad::rgw::observe_object_permissions(operation, state, {}, null_yield);
  REQUIRE(enclosing.has_value());
  CHECK(-ENOTSUP == *enclosing);
}

TEST_CASE_METHOD(NativeRequest, "native object views use selected object tags for IAM",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const auto allowed = GENERATE(false, true);
  RGWAccessControlPolicy acl;
  acl.create_default(rgw_user {"tenant", "other"}, "other");
  metadata.attrs[RGW_ATTR_ACL] = {};
  acl.encode(metadata.attrs[RGW_ATTR_ACL]);
  bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  auto policy = fmt::format(R"({{"Version":"2012-10-17","Statement":[{{"Effect":"Allow",)"
    R"("Principal":"*","Action":"s3:GetObject*","Resource":"*","Condition":)"
    R"({{"StringEquals":{{"s3:ExistingObjectTag/scope":"{}"}}}}}}]}})", allowed ? "object<&>" : "wrong");
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, "/bucket/object");
  CHECK((allowed ? 0 : -EACCES) == run());
  CHECK((allowed ? 200 : 403) == client.status);
  CHECK(1 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "object tagging retains a failed IAM tag decode for its response",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  observed.info.admin = true;
  metadata.attrs[RGW_ATTR_TAGS] = {};
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObjectTagging","Resource":"*","Condition":{"StringEquals":{"s3:ExistingObjectTag/scope":"x"}}}]})");
  sign("tagging", true, "/bucket/object");
  CHECK(-EIO == run());
  CHECK(500 == client.status);
  CHECK_FALSE(client.body.contains("<Tagging"));
}

TEST_CASE_METHOD(NativeRequest, "native account object views require policy and reuse account observations",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  const auto allowed = GENERATE(false, true);
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  observed.info.account_id = observed.account->id;
  bucket_resources.bucket.owner = observed.account->id;
  RGWAccessControlPolicy acl;
  acl.create_default(observed.account->id, "account");
  metadata.attrs[RGW_ATTR_ACL] = {};
  acl.encode(metadata.attrs[RGW_ATTR_ACL]);
  if (allowed) {
    observed.policies.emplace_back(&context, nullptr,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject*","Resource":"*"}]})", false);
  }
  // As in bucket account tests, no native account service exists for a reread.
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, "/bucket/object");
  CHECK((allowed ? 0 : -EACCES) == run());
  CHECK((allowed ? 200 : 403) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "object view admission leaves other operations and mixed query preparation alone",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  sign(GENERATE("", "attributes", "tagging&acl", "tagging&uploadId=upload",
    "retention&layout", "legal-hold&partNumber=1"), true, "/bucket/object");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(client.body.empty());
}

TEST_CASE_METHOD(NativeRequest, "unported object queries skip native REST preparation",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  sign(GENERATE("", "versionId=selected", "attributes", "partNumber=1"),
    true, "/bucket/object");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK_FALSE(state.salad_rest_preprocessed);
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "object tagging borrows enclosing attributes without consuming their map",
                 "[rgw][native-request][object-views]")
{
  prepare_metadata_views();
  req_state state {&context, env, &client.environment, 17};
  state.dialect = "s3";
  state.op = OP_GET;
  state.info.method = "GET";
  rgw::salad::attachment::s3::get_object_tagging operation;
  operation.init(nullptr, &state, nullptr);
  operation.bind_prepared(metadata.attrs);
  RGWObjTags changed;
  changed.add_tag("after-binding", "borrowed");
  metadata.attrs[RGW_ATTR_TAGS] = {};
  changed.encode(metadata.attrs[RGW_ATTR_TAGS]);
  operation.execute(null_yield);
  CHECK(0 == operation.get_ret());
  const auto found = state.tagset.get_tags().find("after-binding");
  REQUIRE(std::end(state.tagset.get_tags()) != found);
  CHECK("borrowed" == found->second);
  CHECK(metadata.attrs.contains(RGW_ATTR_ACL));
  CHECK(metadata.attrs.contains(RGW_ATTR_TAGS));
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "native object observations supply Lua selected identity size and time",
                 "[rgw][native-request][object-views][lua]")
{
  prepare_metadata_views();
  const auto check = R"(
    if RGW.Request.Object.Name ~= "object" or
       RGW.Request.Object.Instance ~= "selected-version" or
       RGW.Request.Object.Size ~= 17 or
       string.sub(RGW.Request.Object.MTime, 1, 10) ~= "2020-09-13" then
      return -1
    end
  )";
  lua_scripts[rgw::lua::context::postAuth] = check;
  lua_scripts[rgw::lua::context::postRequest] = check;
  sign(GENERATE("acl", "tagging", "retention", "legal-hold"), true, "/bucket/object");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(1 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "normal object factories select the mandatory view owners",
                 "[rgw][native-request][object-views][factory]")
{
  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  class Handler final : public RGWHandler_REST_Obj_S3
  {
  public:
    using RGWHandler_REST_Obj_S3::RGWHandler_REST_Obj_S3;
    std::unique_ptr<RGWOp> select(req_state& state, const bool head)
    {
      s = &state;
      if (head) {
        return std::unique_ptr<RGWOp> {op_head()};
      }
      return std::unique_ptr<RGWOp> {op_get()};
    }

  } handler {registry};

  req_state state {&context, env, &client.environment, 17};
  const std::string query = GENERATE("acl", "tagging", "retention", "legal-hold", "uploadId=upload-native");
  state.object_key.name = "object";
  state.info.args.set(query);
  REQUIRE(0 == state.info.args.parse(&state));
  auto selected = handler.select(state, false);
  REQUIRE(selected);
  CHECK((query == "acl") == bool(dynamic_cast<rgw::salad::attachment::s3::get_object_acl *>(selected.get())));
  CHECK((query == "tagging") == bool(dynamic_cast<rgw::salad::attachment::s3::get_object_tagging *>(selected.get())));
  CHECK((query == "retention") == bool(dynamic_cast<rgw::salad::attachment::s3::get_object_retention *>(selected.get())));
  CHECK((query == "legal-hold") == bool(dynamic_cast<rgw::salad::attachment::s3::get_object_legal_hold *>(selected.get())));
  CHECK((query == "uploadId=upload-native") == bool(dynamic_cast<rgw::salad::attachment::s3::list_parts *>(selected.get())));
  if (query == "acl") {
    selected = handler.select(state, true);
    CHECK(dynamic_cast<rgw::salad::attachment::s3::get_object_acl *>(selected.get()));
  }
  if (query == "uploadId=upload-native") {
    selected = handler.select(state, true);
    CHECK(dynamic_cast<rgw::salad::attachment::s3::list_parts *>(selected.get()));
  }
}

TEST_CASE_METHOD(NativeRequest, "native object serving completes signed requests without SAL handles",
                 "[rgw][native-request][object-listing]")
{
  prepare_normal_listing();
  const auto query = GENERATE("max-keys=2", "list-type=2&fetch-owner=true&max-keys=2",
    "versions&max-keys=2");
  page_error = GENERATE(0, -EIO);
  sign(query, GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(page_error == run(&scheduler));
  CHECK((page_error ? 500 : 200) == client.status);
  CHECK(1 == object_pages);
  CHECK(0 == pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  if (!page_error) {
    CHECK(client.body.contains("alpha"));
  }
  const auto counters = salad::rgw::lookup_counters("owner", "tenant", "bucket", "tenant");
  REQUIRE(counters.user_counters);
  REQUIRE(counters.bucket_counters);
  REQUIRE(rgw::op_counters::global_op_counters);
  CHECK(1 == counters.user_counters->get(l_rgw_op_list_obj));
  CHECK(1 == counters.bucket_counters->get(l_rgw_op_list_obj));
  CHECK(1 == rgw::op_counters::global_op_counters->get(l_rgw_op_list_obj));
}

TEST_CASE_METHOD(NativeRequest, "native policy status uses retained policy and ACL without SAL handles",
                 "[rgw][native-request][policy-status]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  const auto source = GENERATE(0, 1, 2, 3);
  if (source == 1 || source == 2) {
    auto policy = std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow",)"
      R"("Principal":"*","Action":"s3:ListBucket","Resource":"*")"};
    if (source == 2) {
      policy += R"(,"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/32"}})";
    }
    policy += "}]}";
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  }
  if (source == 3) {
    RGWAccessControlPolicy acl;
    const ACLOwner owner {observed.info.user_id, observed.info.display_name};
    std::string message;
    REQUIRE(0 == rgw::s3::create_canned_acl(owner, owner, rgw::s3::ObjectOwnership::ObjectWriter,
      "public-read", acl, message));
    acl.encode(bucket_resources.bucket_attrs[RGW_ATTR_ACL]);
  }
  sign(GENERATE("policyStatus", "policyStatus&format=json"), GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK(client.body.contains(source == 1 || source == 3 ? "true" : "false"));
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native object PUT retains its selected metadata and propagates final write errors",
                 "[rgw][native-request][object-metadata-put]")
{
  prepare_object_mutation();
  REQUIRE(0 == context._conf.set_val("rgw_salad_route_object_metadata", "false"));
  context._conf.apply_changes(nullptr);
  const std::string query = GENERATE("tagging", "retention", "legal-hold", "acl");
  object_update_error = GENERATE(0, -EIO, -ECANCELED);
  const std::string version = GENERATE("", "&versionId=selected-version", "&versionId=null");
  payload(object_put_body(query));
  sign(query + version, GENERATE(false, true), "/bucket/object", "PUT");
  const auto result = run();
  const auto expected = (query == "tagging" || query == "acl") && object_update_error == -ECANCELED
    ? -ERR_OPERATION_ABORTED : object_update_error;
  CHECK((expected ? expected == result : 0 <= result));
  CHECK((expected ? 200 != client.status : 200 == client.status));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == metadata_reads);
  CHECK(1 == object_updates);
  CHECK(0 == bucket_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object PUT authenticates and parses before mutation",
                 "[rgw][native-request][object-metadata-put]")
{
  prepare_object_mutation();
  const std::string query = GENERATE("tagging", "retention", "legal-hold", "acl");
  const auto failure = GENERATE(0, 1, 2);
  payload(failure == 1 ? "<unclosed" : object_put_body(query));
  sign(query, true, "/bucket/object", "PUT");
  if (failure == 0) { client.input->back() = '!'; }
  if (failure == 2) { client.input->pop_back(); }
  CHECK((failure == 0 ? -ERR_AMZ_CONTENT_SHA256_MISMATCH
    : failure == 1 && query != "acl" ? -ERR_MALFORMED_XML : -EINVAL) == run());
  CHECK(400 == client.status);
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object PUT preserves missing-key privacy and rejects before effects",
                 "[rgw][native-request][object-metadata-put]")
{
  prepare_object_mutation();
  const std::string query = GENERATE("tagging", "retention", "legal-hold", "acl");
  metadata.status = rgw::salad::integration::rgw_object_metadata_status::missing;
  const auto deny_listing = GENERATE(false, true);
  if (deny_listing) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*"}]})", false);
  }
  payload(object_put_body(query));
  sign(query, true, "/bucket/object", "PUT");
  CHECK((deny_listing ? -EACCES : -ENOENT) == run());
  CHECK((deny_listing ? 403 : 404) == client.status);
  CHECK(0 == client.received);
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native retention preserves governance and compliance shortening rules",
                 "[rgw][native-request][object-metadata-put][retention]")
{
  prepare_object_mutation();
  const auto compliance = GENERATE(false, true);
  const auto bypass = GENERATE(false, true);
  const auto allowed = GENERATE(false, true);
  RGWObjectRetention prior {compliance ? "COMPLIANCE" : "GOVERNANCE",
    ceph::real_clock::from_time_t(2208988800)};
  metadata.attrs[RGW_ATTR_OBJECT_RETENTION] = {};
  prior.encode(metadata.attrs[RGW_ATTR_OBJECT_RETENTION]);
  client.environment.set("HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION", bypass ? "TrUe" : "false");
  if (!allowed) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:BypassGovernanceRetention","Resource":"*"}]})", false);
  }
  payload(object_put_body("retention"));
  sign("retention", true, "/bucket/object", "PUT");
  const auto succeeds = !compliance && bypass && allowed;
  const auto result = run();
  CHECK((succeeds ? 0 <= result : -EACCES == result));
  CHECK((succeeds ? 1 : 0) == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native retention rejects invalid dates and corrupt stored retention",
                 "[rgw][native-request][object-metadata-put][retention]")
{
  prepare_object_mutation();
  const auto corrupt = GENERATE(false, true);
  if (corrupt) {
    metadata.attrs[RGW_ATTR_OBJECT_RETENTION] = {};
    metadata.attrs[RGW_ATTR_OBJECT_RETENTION].append("unreadable");
  }
  payload(corrupt ? object_put_body("retention")
    : "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2020-01-01T00:00:00Z</RetainUntilDate></Retention>");
  sign("retention", true, "/bucket/object", "PUT");
  CHECK((corrupt ? -EIO : -EINVAL) == run());
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object metadata PUT defers mixed operations before authentication",
                 "[rgw][native-request][object-metadata-put]")
{
  prepare_object_mutation();
  const std::string query = GENERATE("tagging&acl", "retention&legal-hold", "tagging&uploadId=upload", "versioning");
  payload(object_put_body("tagging"));
  sign(query, true, "/bucket/object", "PUT");
  rgw::salad::request_user prepared;
  req_state state {&context, env, &client.environment, 17};
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == object_updates);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "prepared object PUT reads attributes only for its required facts",
                 "[rgw][native-request][object-metadata-put][provider]")
{
  class Object final : public rgw::sal::FilterObject
  {
  public:
    rgw::sal::Attrs attrs;
    unsigned reads = 0;
    unsigned writes = 0;
    bool atomic = false;
    int result = 0;
    Object() : FilterObject(nullptr)
    {}
    bool empty() const override { return false; }
    rgw::sal::Attrs& get_attrs() override { return attrs; }
    const rgw::sal::Attrs& get_attrs() const override { return attrs; }
    uint64_t get_size() const override { return 17; }
    void set_atomic(bool value) override { atomic = value; }
    int get_obj_attrs(optional_yield, const DoutPrefixProvider*) override { ++reads; return 0; }
    int modify_obj_attrs(const char* name, bufferlist& value, optional_yield,
      const DoutPrefixProvider*, uint32_t) override
    {
      ++writes;
      attrs[name] = value;
      return result;
    }

  };
  const std::string query = GENERATE("tagging", "retention", "legal-hold", "acl");
  payload(query == "acl" ? "" : object_put_body(query), false);
  sign(query, false, "/bucket/object", "PUT");
  req_state state {&context, env, &client.environment, 17};
  state.ratelimit_data = limiter.get_active();
  REQUIRE(0 == RGWREST::preprocess(&state, &io));
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.salad_native_bucket->flags |= BUCKET_OBJ_LOCK_ENABLED;
  state.dialect = "s3";
  state.object_acl.create_default(observed.info.user_id, observed.info.display_name);
  if (query == "acl") { state.canned_acl = "private"; }
  auto object = std::make_unique<Object>();
  auto& provider = *object;
  provider.result = GENERATE(0, -ECANCELED, -EIO);
  provider.attrs["unrelated"].append("keep");
  state.object = std::move(object);
  std::unique_ptr<RGWOp> operation;
  if (query == "tagging") { operation = std::make_unique<rgw::salad::attachment::s3::put_object_tagging>(); }
  if (query == "retention") { operation = std::make_unique<rgw::salad::attachment::s3::put_object_retention>(); }
  if (query == "legal-hold") { operation = std::make_unique<rgw::salad::attachment::s3::put_object_legal_hold>(); }
  if (query == "acl") { operation = std::make_unique<rgw::salad::attachment::s3::put_object_acl>(); }
  operation->init(nullptr, &state, nullptr);
  auto expected_reads = query == "acl" ? 0u : 1u;
  if (query == "acl") {
    state.object_key.name = "object";
    state.salad_native_bucket->owner = observed.info.user_id;
    state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
    state.owner = state.auth.identity->get_aclowner();
    state.perm_mask = state.auth.identity->get_perm_mask();
    if (GENERATE(false, true)) {
      state.iam_identity_policies.emplace_back(&context, &observed.info.user_id.tenant,
        R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObjectAcl","Resource":"*","Condition":{"StringEquals":{"s3:ExistingObjectTag/scope":"native"}}}]})", false);
      RGWObjTags tags;
      tags.add_tag("scope", "native");
      tags.encode(provider.attrs[RGW_ATTR_TAGS]);
      ++expected_reads;
    }
    CHECK(0 == operation->verify_permission(null_yield));
    CHECK(expected_reads == provider.reads);
    CHECK((0 != expected_reads) == state.env.contains("s3:ExistingObjectTag/scope"));
  }
  operation->execute(null_yield);
  CHECK(((query == "tagging" || query == "acl") && provider.result == -ECANCELED
    ? -ERR_OPERATION_ABORTED : provider.result) == operation->get_ret());
  CHECK(expected_reads == provider.reads);
  CHECK(1 == provider.writes);
  CHECK((query == "tagging" || query == "acl") == provider.atomic);
  CHECK("keep" == provider.attrs.at("unrelated").to_str());
}

TEST_CASE_METHOD(NativeRequest, "normal object PUT factories select mandatory SALAD owners",
                 "[rgw][native-request][object-metadata-put][factory]")
{
  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  class Handler final : public RGWHandler_REST_Obj_S3
  {
  public:
    using RGWHandler_REST_Obj_S3::RGWHandler_REST_Obj_S3;
    std::unique_ptr<RGWOp> select(req_state& state)
    {
      s = &state;
      return std::unique_ptr<RGWOp> {op_put()};
    }

  } handler {registry};
  req_state state {&context, env, &client.environment, 17};
  const std::string query = GENERATE("tagging", "retention", "legal-hold", "acl");
  state.info.args.set(query);
  REQUIRE(0 == state.info.args.parse(&state));
  auto operation = handler.select(state);
  REQUIRE(operation);
  CHECK((query == "tagging") == bool(dynamic_cast<rgw::salad::attachment::s3::put_object_tagging*>(operation.get())));
  CHECK((query == "retention") == bool(dynamic_cast<rgw::salad::attachment::s3::put_object_retention*>(operation.get())));
  CHECK((query == "legal-hold") == bool(dynamic_cast<rgw::salad::attachment::s3::put_object_legal_hold*>(operation.get())));
  CHECK((query == "acl") == bool(dynamic_cast<rgw::salad::attachment::s3::put_object_acl*>(operation.get())));
}

TEST_CASE_METHOD(NativeRequest, "native object ACL header updates need no body or SAL handles",
                 "[rgw][native-request][object-acl-put]")
{
  prepare_object_mutation();
  const auto grant = GENERATE(false, true);
  const auto framed = GENERATE(false, true);
  const std::string version = GENERATE("", "&versionId=selected-version", "&versionId=null");
  if (framed) { payload(""); }
  client.environment.set(grant ? "HTTP_X_AMZ_GRANT_READ" : "HTTP_X_AMZ_ACL",
    grant ? "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"" : "private");
  sign("acl" + version, GENERATE(false, true), "/bucket/object", "PUT");
  CHECK(0 <= run());
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == metadata_reads);
  CHECK(1 == object_updates);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativeRequest, "ACL body admission retains framing and XML bounds",
                 "[rgw][native-request][object-acl-put]")
{
  prepare_object_mutation();
  if (GENERATE(false, true)) {
    client.environment.set("HTTP_TRANSFER_ENCODING", "invalid-encoding");
    req_state state {&context, env, &client.environment, 17};
    auto body = salad::rgw::read_request_body(state, 4096, salad::rgw::request_body::optional);
    REQUIRE_FALSE(body.has_value());
    CHECK(-ERR_LENGTH_REQUIRED == body.error());
    CHECK(0 == object_updates);
    return;
  }
  payload(object_put_body("acl"));
  REQUIRE(0 == context._conf.set_val("rgw_max_put_param_size", "1"));
  context._conf.apply_changes(nullptr);
  sign("acl", true, "/bucket/object", "PUT");
  CHECK(-ERR_MALFORMED_XML == run());
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object ACL rejects incompatible ownership public grants and headers",
                 "[rgw][native-request][object-acl-put]")
{
  prepare_object_mutation();
  const auto failure = GENERATE(0, 1, 2, 3, 4, 5);
  payload(failure == 4 ? object_put_body("acl") : "");
  client.environment.set("HTTP_X_AMZ_ACL", "public-read");
  if (failure == 0) {
    encode(rgw::s3::OwnershipControls {rgw::s3::ObjectOwnership::BucketOwnerEnforced},
      bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:PutObjectAcl","Resource":"*"}]})");
  }
  if (failure == 1) {
    PublicAccessBlockConfiguration block;
    block.BlockPublicAcls = true;
    block.encode(bucket_resources.bucket_attrs[RGW_ATTR_PUBLIC_ACCESS]);
  }
  if (failure == 2) {
    REQUIRE(0 == context._conf.set_val("rgw_acl_grants_max_num", "1"));
    context._conf.apply_changes(nullptr);
  }
  if (failure == 3) {
    client.environment.set("HTTP_X_AMZ_GRANT_READ", "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"");
  }
  if (failure == 5) { client.environment.set("HTTP_X_AMZ_ACL", "invalid-canned-acl"); }
  sign("acl", true, "/bucket/object", "PUT");
  const auto expected = failure == 0 ? -ERR_ACLS_NOT_SUPPORTED : failure == 1 ? -EACCES
    : failure == 2 ? -ERR_LIMIT_EXCEEDED : failure == 3 ? -ERR_INVALID_REQUEST : -EINVAL;
  CHECK(expected == run());
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object ACL IAM uses header tags and the exact version action",
                 "[rgw][native-request][object-acl-put]")
{
  prepare_object_mutation();
  const auto allowed = GENERATE(false, true);
  const auto versioned = GENERATE(false, true);
  const auto grant = GENERATE(false, true);
  const auto condition = grant ? "s3:x-amz-grant-read" : "s3:x-amz-acl";
  const auto header = grant ? "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"" : "private";
  RGWAccessControlPolicy acl;
  acl.create_default(rgw_user {"tenant", "other"}, "other");
  metadata.attrs[RGW_ATTR_ACL] = {};
  acl.encode(metadata.attrs[RGW_ATTR_ACL]);
  bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(fmt::format(
    R"({{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*",)"
    R"("Action":"{}","Resource":"*","Condition":{{"StringEquals":{{"{}":{},)"
    R"("s3:ExistingObjectTag/scope":"object<&>"}}}}}}]}})",
    versioned ? "s3:PutObjectVersionAcl" : "s3:PutObjectAcl", condition,
    grant ? R"("uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"")"
      : allowed ? R"("private")" : R"("wrong")"));
  if (grant && !allowed) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:PutObject*Acl","Resource":"*"}]})", false);
  }
  client.environment.set(grant ? "HTTP_X_AMZ_GRANT_READ" : "HTTP_X_AMZ_ACL", header);
  payload("");
  sign(versioned ? "acl&versionId=selected-version" : "acl", true, "/bucket/object", "PUT");
  const auto result = run();
  CHECK((allowed ? 0 <= result : -EACCES == result));
  CHECK((allowed ? 1 : 0) == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "object ACL route is object-only and cannot retry failed reads through SAL",
                 "[rgw][native-request][object-acl-put]")
{
  using rgw::salad::attachment::s3::object_metadata_update_route_for;
  CHECK_FALSE(object_metadata_update_route_for(RGW_OP_PUT_ACLS, false).has_value());
  const auto selected = object_metadata_update_route_for(RGW_OP_PUT_ACLS, true);
  REQUIRE(selected.has_value());
  CHECK(rgw::salad::request_route::put_object_acl == *selected);
  prepare_object_mutation();
  metadata_decline = GENERATE(false, true);
  metadata_error = -EIO;
  client.environment.set("HTTP_X_AMZ_ACL", "private");
  sign("acl", true, "/bucket/object", "PUT");
  CHECK((metadata_decline ? -ENOTSUP : -EIO) == run());
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object tag deletion retains its selected metadata",
                 "[rgw][native-request][object-tag-delete]")
{
  prepare_object_mutation();
  object_update_error = GENERATE(0, -EIO, -ECANCELED);
  const std::string version = GENERATE("", "&versionId=selected-version", "&versionId=null");
  sign("tagging" + version, GENERATE(false, true), "/bucket/object", "DELETE");
  const auto result = run();
  CHECK((object_update_error ? object_update_error == result : 0 <= result));
  CHECK((object_update_error ? 204 != client.status : 204 == client.status));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == metadata_reads);
  CHECK(1 == object_updates);
  CHECK(0 == bucket_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object tag deletion cannot retry failed observations through SAL",
                 "[rgw][native-request][object-tag-delete]")
{
  prepare_object_mutation();
  metadata_error = GENERATE(-EIO, -EAGAIN, -ENODATA);
  metadata_decline = GENERATE(false, true);
  const auto expected = metadata_decline ? -ENOTSUP : metadata_error == -ENODATA ? -EACCES : metadata_error;
  sign("tagging", true, "/bucket/object", "DELETE");
  CHECK(expected == run());
  CHECK(1 == metadata_reads);
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native object tag deletion preserves absence privacy",
                 "[rgw][native-request][object-tag-delete]")
{
  prepare_object_mutation();
  metadata.status = rgw::salad::integration::rgw_object_metadata_status::missing;
  const auto deny_listing = GENERATE(false, true);
  if (deny_listing) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*"}]})", false);
  }
  sign("tagging", true, "/bucket/missing", "DELETE");
  CHECK((deny_listing ? -EACCES : -ENOENT) == run());
  CHECK((deny_listing ? 403 : 404) == client.status);
  CHECK(1 == metadata_reads);
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "object mutation logging without configuration needs no SAL driver",
                 "[rgw][native-request][object-tag-delete]")
{
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::attachment::s3::delete_object_tagging operation;
  operation.init(nullptr, &state, nullptr);
  CHECK(0 == salad::rgw::log_object_mutation(operation, nullptr, state, metadata, null_yield));
}

TEST_CASE_METHOD(NativeRequest, "object tag deletion uses observed tags and the version-specific IAM action",
                 "[rgw][native-request][object-tag-delete]")
{
  prepare_object_mutation();
  const auto allowed = GENERATE(false, true);
  const auto versioned = GENERATE(false, true);
  RGWAccessControlPolicy acl;
  acl.create_default(rgw_user {"tenant", "other"}, "other");
  metadata.attrs[RGW_ATTR_ACL] = {};
  acl.encode(metadata.attrs[RGW_ATTR_ACL]);
  bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  const auto action = versioned ? "s3:DeleteObjectVersionTagging" : "s3:DeleteObjectTagging";
  const auto policy = fmt::format(R"({{"Version":"2012-10-17","Statement":[{{"Effect":"Allow",)"
    R"("Principal":"*","Action":"{}","Resource":"*","Condition":)"
    R"({{"StringEquals":{{"s3:ExistingObjectTag/scope":"{}"}}}}}}]}})", action,
    allowed ? "object<&>" : "wrong");
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  sign(versioned ? "tagging&versionId=selected-version" : "tagging", true, "/bucket/object", "DELETE");
  const auto result = run();
  CHECK((allowed ? 0 <= result : -EACCES == result));
  CHECK((allowed ? 204 : 403) == client.status);
  CHECK(1 == metadata_reads);
  CHECK((allowed ? 1 : 0) == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "object tag deletion honors write admission before metadata reads",
                 "[rgw][native-request][object-tag-delete]")
{
  prepare_object_mutation();
  if (GENERATE(false, true)) {
    observed.info.op_mask = RGW_OP_TYPE_READ;
  }
  if (observed.info.op_mask != RGW_OP_TYPE_READ) {
    writeable_zones[zone.get()] = false;
  }
  sign("tagging", true, "/bucket/object", "DELETE");
  CHECK(-EPERM == run());
  CHECK(403 == client.status);
  CHECK(0 == metadata_reads);
  CHECK(0 == object_updates);
}

TEST_CASE_METHOD(NativeRequest, "native bucket PUT authenticates its body and uses no SAL handles",
                 "[rgw][native-request][bucket-put]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("tagging", "publicAccessBlock", "versioning");
  inspect_tag_update = [](const auto& update) {
    REQUIRE(update.value.has_value());
    const auto& tags = update.value->get().get_tags();
    REQUIRE(1 == tags.size());
    CHECK("scope" == tags.begin()->first);
    CHECK("native" == tags.begin()->second);
  };
  inspect_public_update = [](const auto& update) {
    REQUIRE(update.value.has_value());
    CHECK(update.value->block_public_acls);
    CHECK_FALSE(update.value->ignore_public_acls);
    CHECK(update.value->block_public_policy);
    CHECK_FALSE(update.value->restrict_public_buckets);
  };
  inspect_version_update = [](const auto& update) {
    REQUIRE(update.change.state.has_value());
    CHECK(rgw::salad::operation::bucket_versioning_state::enabled == *update.change.state);
    CHECK_FALSE(update.change.mfa_delete.has_value());
  };
  payload(put_body(query));
  sign(query + GENERATE("", "&format=json"), GENERATE(false, true), "/bucket", "PUT");
  NativeScheduler scheduler;
  CHECK(0 <= run(&scheduler));
  CHECK(200 == client.status);
  CHECK(client.body.empty());
  CHECK(client.received == client.input->size());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == bucket_updates);
  CHECK(0 == metadata_reads);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
}

TEST_CASE_METHOD(NativeRequest, "native bucket PUT rejects corrupt, malformed and incomplete bodies",
                 "[rgw][native-request][bucket-put]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("tagging", "publicAccessBlock", "versioning");
  const auto failure = GENERATE(0, 1, 2, 3);
  payload(failure == 1 ? "<unclosed" : put_body(query));
  sign(query, true, "/bucket", "PUT");
  if (failure == 0) { client.input->back() = '!'; }
  if (failure == 2) { client.input->pop_back(); }
  if (failure == 3) {
    REQUIRE(0 == context._conf.set_val("rgw_max_put_param_size", "1"));
    context._conf.apply_changes(nullptr);
  }
  const auto expected = failure == 0 ? -ERR_AMZ_CONTENT_SHA256_MISMATCH
    : failure == 1 ? (query == "versioning" ? -EINVAL : -ERR_MALFORMED_XML)
    : failure == 2 ? -EINVAL : -ERANGE;
  CHECK(expected == run());
  CHECK((failure == 3 ? 416 : 400) == client.status);
  CHECK(0 == bucket_updates);
}

TEST_CASE_METHOD(NativeRequest, "native bucket PUT enforces admission before reading and makes errors terminal",
                 "[rgw][native-request][bucket-put]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("tagging", "publicAccessBlock", "versioning");
  const auto failure = GENERATE(0, 1, 2, 3);
  if (failure == 0) { writeable_zones[zone.get()] = false; }
  if (failure == 1) { observed.info.op_mask = RGW_OP_TYPE_READ; }
  if (failure == 2) { bucket_update_error = -EIO; }
  if (failure == 3) {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutBucket*","Resource":"*"}]})");
  }
  payload(put_body(query));
  sign(query, true, "/bucket", "PUT");
  CHECK((failure == 2 ? -EIO : failure == 3 ? -EACCES : -EPERM) == run());
  CHECK((failure == 2 ? 500 : 403) == client.status);
  CHECK((failure == 2 ? 1 : 0) == bucket_updates);
  CHECK((failure == 2 ? client.input->size() : 0) == client.received);
}

TEST_CASE_METHOD(NativeRequest, "native versioning rejects object-lock suspension and unverified MFA changes",
                 "[rgw][native-request][bucket-put]")
{
  prepare_bucket_mutation();
  const auto locked = GENERATE(false, true);
  bucket_resources.bucket.flags |= BUCKET_VERSIONED;
  if (locked) { bucket_resources.bucket.flags |= BUCKET_OBJ_LOCK_ENABLED; }
  payload(locked ? "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
    : "<VersioningConfiguration><Status>Enabled</Status><MfaDelete>Enabled</MfaDelete></VersioningConfiguration>");
  sign("versioning", true, "/bucket", "PUT");
  CHECK((locked ? -ERR_INVALID_BUCKET_STATE : -ERR_MFA_REQUIRED) == run());
  CHECK(0 == bucket_updates);
}

TEST_CASE_METHOD(NativeRequest, "native configuration writes authenticate once without SAL handles",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  const std::string query = GENERATE("policy", "acl", "encryption", "ownershipControls",
    "website", "object-lock");
  const auto v4 = GENERATE(false, true);
  if (query == "acl") {
    client.environment.set("HTTP_X_AMZ_ACL", "private");
  }
  inspect_configuration_update = [&](const RGWBucketInfo& bucket, const auto& attrs) {
    if (query == "policy") {
      CHECK(configuration_body(query) == attrs.at(RGW_ATTR_IAM_POLICY).to_str());
    }
    if (query == "acl") {
      RGWAccessControlPolicy policy;
      auto position = attrs.at(RGW_ATTR_ACL).cbegin();
      policy.decode(position);
      CHECK(policy.get_owner().id == rgw_owner {observed.info.user_id});
    }
    if (query == "encryption") {
      CHECK(attrs.at(RGW_ATTR_BUCKET_ENCRYPTION_POLICY).length() > 0);
    }
    if (query == "ownershipControls") {
      rgw::s3::OwnershipControls ownership;
      auto position = attrs.at(RGW_ATTR_OWNERSHIP_CONTROLS).cbegin();
      decode(ownership, position);
      CHECK(ownership.object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced);
    }
    if (query == "website") {
      CHECK(bucket.has_website);
      CHECK(bucket.website_conf.index_doc_suffix == "index.html");
    }
    if (query == "object-lock") {
      CHECK(bucket.obj_lock_enabled());
      CHECK(bucket.obj_lock.has_rule());
    }
  };
  payload(configuration_body(query), v4);
  sign(query + GENERATE("", "&format=json"), v4, "/bucket", "PUT");
  NativeScheduler scheduler;
  CHECK(run(&scheduler) >= 0);
  CHECK(client.status == (query == "policy" ? 204 : 200));
  CHECK(user_reads == 1);
  CHECK(bucket_reads == 1);
  CHECK(bucket_updates == 1);
  CHECK(metadata_reads == 0);
  CHECK(scheduler.scheduled == 1);
  CHECK(scheduler.completed == 1);
}

TEST_CASE_METHOD(NativeRequest, "native configuration parsing and payload errors never reach storage",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  const std::string query = GENERATE("policy", "acl", "encryption", "ownershipControls",
    "website", "object-lock");
  const auto corrupt_signature = GENERATE(false, true);
  payload(query == "policy" ? "{invalid" : "<unclosed");
  sign(query, true, "/bucket", "PUT");
  if (corrupt_signature) {
    client.input->back() = '!';
  }
  CHECK(run() < 0);
  CHECK(client.status == 400);
  CHECK(bucket_updates == 0);
}

TEST_CASE_METHOD(NativeRequest, "native configuration admission precedes body consumption and errors are terminal",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  const std::string query = GENERATE("policy", "acl", "encryption", "ownershipControls",
    "website", "object-lock");
  const auto failure = GENERATE(0, 1, 2);
  if (query == "acl") {
    client.environment.set("HTTP_X_AMZ_ACL", "private");
  }
  if (failure == 0) {
    writeable_zones[zone.get()] = false;
  }
  if (failure == 1) {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutBucket*","Resource":"*"}]})");
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS];
  }
  if (failure == 2) {
    bucket_update_error = -EIO;
  }
  payload(configuration_body(query));
  sign(query, true, "/bucket", "PUT");
  CHECK(run() == (failure == 0 ? -EPERM : failure == 1 ? -EACCES : -EIO));
  CHECK(client.status == (failure == 2 ? 500 : 403));
  CHECK(bucket_updates == (failure == 2 ? 1 : 0));
  CHECK(client.received == (failure == 2 ? client.input->size() : 0));
}

TEST_CASE_METHOD(NativeRequest, "native bucket ACL enforces ownership and public-access restrictions",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  const auto enforced = GENERATE(false, true);
  if (enforced) {
    rgw::s3::OwnershipControls ownership;
    ownership.object_ownership = rgw::s3::ObjectOwnership::BucketOwnerEnforced;
    encode(ownership, bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  }
  if (!enforced) {
    PublicAccessBlockConfiguration block;
    block.BlockPublicAcls = true;
    block.encode(bucket_resources.bucket_attrs[RGW_ATTR_PUBLIC_ACCESS]);
  }
  client.environment.set("HTTP_X_AMZ_ACL", enforced ? "private" : "public-read");
  payload("");
  sign("acl", true, "/bucket", "PUT");
  CHECK(run() == (enforced ? -ERR_ACLS_NOT_SUPPORTED : -EACCES));
  CHECK(bucket_updates == 0);
  CHECK(client.received == 0);
}

TEST_CASE_METHOD(NativeRequest, "ownership enforcement rejects a nonprivate ACL before writing",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  RGWAccessControlPolicy acl;
  const ACLOwner owner {observed.info.user_id, observed.info.display_name};
  std::string message;
  REQUIRE(0 == rgw::s3::create_canned_acl(owner, owner, rgw::s3::ObjectOwnership::ObjectWriter,
    "public-read", acl, message));
  acl.encode(bucket_resources.bucket_attrs[RGW_ATTR_ACL]);
  payload(configuration_body("ownershipControls"));
  sign("ownershipControls", true, "/bucket", "PUT");
  CHECK(run() == -ERR_INVALID_BUCKET_ACL);
  CHECK(bucket_updates == 0);
  CHECK(bucket_reads == 1);
}

TEST_CASE_METHOD(NativeRequest, "native configuration deletion removes its complete selected state",
                 "[rgw][native-request][bucket-configuration]")
{
  prepare_configuration_write();
  const std::string query = GENERATE("policy", "encryption", "ownershipControls", "website");
  auto& attrs = bucket_resources.bucket_attrs;
  if (query == "policy") {
    attrs[RGW_ATTR_IAM_POLICY].append(configuration_body(query));
    attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS];
  }
  if (query == "encryption") {
    attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY].append("stored");
    attrs[RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID].append("stored-key");
  }
  if (query == "ownershipControls") {
    rgw::s3::OwnershipControls ownership;
    encode(ownership, attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  }
  if (query == "website") {
    bucket_resources.bucket.has_website = true;
    bucket_resources.bucket.website_conf.index_doc_suffix = "index.html";
  }
  inspect_configuration_update = [&](const RGWBucketInfo& bucket, const auto& after) {
    if (query == "policy") {
      CHECK_FALSE(after.contains(RGW_ATTR_IAM_POLICY));
      CHECK_FALSE(after.contains(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS));
    }
    if (query == "encryption") {
      CHECK_FALSE(after.contains(RGW_ATTR_BUCKET_ENCRYPTION_POLICY));
      CHECK_FALSE(after.contains(RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID));
    }
    if (query == "ownershipControls") {
      CHECK_FALSE(after.contains(RGW_ATTR_OWNERSHIP_CONTROLS));
    }
    if (query == "website") {
      CHECK_FALSE(bucket.has_website);
      CHECK(bucket.website_conf.index_doc_suffix.empty());
    }
  };
  payload("");
  sign(query, true, "/bucket", "DELETE");
  CHECK(run() >= 0);
  CHECK(client.status == 204);
  CHECK(bucket_updates == 1);
  CHECK(bucket_reads == 1);
}

TEST_CASE_METHOD(NativeRequest, "prepared configuration updates retain provider persistence and raced fields",
                 "[rgw][native-request][bucket-configuration][provider]")
{
  class Bucket final : public rgw::sal::FilterBucket
  {
  public:
    rgw::sal::Attrs attrs;
    RGWBucketInfo info;
    unsigned writes = 0;
    unsigned attribute_writes = 0;
    unsigned refreshes = 0;

  public:
    Bucket() : FilterBucket(nullptr) { info.flags = BUCKET_VERSIONED; }

    rgw::sal::Attrs& get_attrs() override { return attrs; }
    RGWBucketInfo& get_info() override { return info; }
    int put_info(const DoutPrefixProvider*, bool, ceph::real_time, optional_yield) override
    {
      return persist();
    }
    int merge_and_store_attrs(const DoutPrefixProvider*, rgw::sal::Attrs& next, optional_yield) override
    {
      ++attribute_writes;
      CHECK(&next == &attrs);
      return persist();
    }
    int try_refresh_info(const DoutPrefixProvider*, ceph::real_time*, optional_yield) override
    {
      ++refreshes;
      attrs["unrelated"].clear();
      attrs["unrelated"].append("concurrent update");
      return 0;
    }

  private:
    int persist()
    {
      if (++writes == 1) {
        return -ECANCELED;
      }
      CHECK(attrs.at("unrelated").to_str() == "concurrent update");
      return 0;
    }
  };
  site = rgw::SiteConfig::make_fake();
  env.site = site.get();
  const std::string query = GENERATE("policy", "encryption", "ownershipControls", "website", "object-lock");
  payload(configuration_body(query), false);
  sign(query, false, "/bucket", "PUT");
  req_state state {&context, env, &client.environment, 17};
  REQUIRE(0 == RGWREST::preprocess(&state, &io));
  state.bucket_exists = true;
  state.bucket_owner = {observed.info.user_id, observed.info.display_name};
  auto bucket = std::make_unique<Bucket>();
  auto& provider = *bucket;
  provider.attrs["unrelated"].append("original");
  state.bucket = std::move(bucket);
  std::unique_ptr<RGWOp> operation;
  namespace s3 = rgw::salad::attachment::s3;
  if (query == "policy") { operation = std::make_unique<s3::put_bucket_policy>(); }
  if (query == "encryption") { operation = std::make_unique<s3::put_bucket_encryption>(); }
  if (query == "ownershipControls") { operation = std::make_unique<s3::put_bucket_ownership>(); }
  if (query == "website") { operation = std::make_unique<s3::put_bucket_website>(); }
  if (query == "object-lock") { operation = std::make_unique<s3::put_bucket_object_lock>(); }
  REQUIRE(operation);
  operation->init(nullptr, &state, nullptr);
  operation->execute(null_yield);
  CHECK(operation->get_ret() == 0);
  CHECK(provider.writes == 2);
  CHECK(provider.refreshes == 1);
  CHECK(provider.attribute_writes == ((query == "policy" || query == "encryption") ? 2 : 0));
  CHECK(provider.attrs.at("unrelated").to_str() == "concurrent update");
}

TEST_CASE_METHOD(NativeRequest, "normal bucket PUT factories select mandatory SALAD owners",
                 "[rgw][native-request][bucket-put][factory]")
{
  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  class Handler final : public RGWHandler_REST_Bucket_S3
  {
  public:
    using RGWHandler_REST_Bucket_S3::RGWHandler_REST_Bucket_S3;
    std::unique_ptr<RGWOp> select(req_state& state)
    {
      s = &state;
      return std::unique_ptr<RGWOp> {op_put()};
    }

  } handler {registry, false};
  req_state state {&context, env, &client.environment, 17};
  const std::string query = GENERATE("tagging", "publicAccessBlock", "versioning", "acl");
  state.info.args.set(query);
  REQUIRE(0 == state.info.args.parse(&state));
  auto operation = handler.select(state);
  REQUIRE(operation);
  CHECK((query == "tagging") == bool(dynamic_cast<rgw::salad::attachment::s3::put_bucket_tagging*>(operation.get())));
  CHECK((query == "publicAccessBlock") == bool(dynamic_cast<rgw::salad::attachment::s3::put_public_access_block*>(operation.get())));
  CHECK((query == "versioning") == bool(dynamic_cast<rgw::salad::attachment::s3::put_bucket_versioning*>(operation.get())));
  CHECK((query == "acl") == bool(dynamic_cast<rgw::salad::attachment::s3::put_bucket_acl*>(operation.get())));
  CHECK_FALSE(dynamic_cast<rgw::salad::attachment::s3::put_object_acl*>(operation.get()));
}

TEST_CASE_METHOD(NativeRequest, "prepared bucket PUT reapplies its field without overwriting raced attributes",
                 "[rgw][native-request][bucket-put][provider]")
{
  class Bucket final : public rgw::sal::FilterBucket
  {
  public:
    rgw::sal::Attrs attrs;
    RGWBucketInfo info;
    unsigned writes = 0;
    unsigned refreshes = 0;

    Bucket() : FilterBucket(nullptr)
    {}
    rgw::sal::Attrs& get_attrs() override { return attrs; }
    RGWBucketInfo& get_info() override { return info; }
    int merge_and_store_attrs(const DoutPrefixProvider*, rgw::sal::Attrs& next, optional_yield) override
    {
      CHECK(1 == next.size());
      CHECK((next.contains(RGW_ATTR_TAGS) || next.contains(RGW_ATTR_PUBLIC_ACCESS)));
      ++writes;
      if (writes == 1) { return -ECANCELED; }
      CHECK("concurrent update" == attrs.at("unrelated").to_str());
      for (const auto& [name, value] : next) {
        attrs.insert_or_assign(name, value);
      }
      return 0;
    }
    int try_refresh_info(const DoutPrefixProvider*, ceph::real_time*, optional_yield) override
    {
      ++refreshes;
      attrs["unrelated"] = {};
      attrs["unrelated"].append("concurrent update");
      return 0;
    }

  };
  site = rgw::SiteConfig::make_fake();
  env.site = site.get();
  const std::string query = GENERATE("tagging", "publicAccessBlock");
  payload(put_body(query), false);
  sign(query, false, "/bucket", "PUT");
  req_state state {&context, env, &client.environment, 17};
  state.ratelimit_data = limiter.get_active();
  REQUIRE(0 == RGWREST::preprocess(&state, &io));
  auto bucket = std::make_unique<Bucket>();
  auto& provider = *bucket;
  provider.attrs["unrelated"].append("old value");
  state.bucket = std::move(bucket);
  std::unique_ptr<RGWOp> operation;
  if (query == "tagging") { operation = std::make_unique<rgw::salad::attachment::s3::put_bucket_tagging>(); }
  if (query != "tagging") { operation = std::make_unique<rgw::salad::attachment::s3::put_public_access_block>(); }
  operation->init(nullptr, &state, nullptr);
  operation->execute(null_yield);
  CHECK(0 == operation->get_ret());
  CHECK(2 == provider.writes);
  CHECK(1 == provider.refreshes);
  CHECK("concurrent update" == provider.attrs.at("unrelated").to_str());
}

TEST_CASE_METHOD(NativeRequest, "prepared versioning rechecks constraints after a raced refresh",
                 "[rgw][native-request][bucket-put][provider]")
{
  class Bucket final : public rgw::sal::FilterBucket
  {
  public:
    RGWBucketInfo info;
    unsigned writes = 0;
    unsigned refreshes = 0;
    bool locked = false;

    Bucket() : FilterBucket(nullptr)
    {}
    RGWBucketInfo& get_info() override { return info; }
    int put_info(const DoutPrefixProvider*, bool, ceph::real_time, optional_yield) override
    {
      ++writes;
      return -ECANCELED;
    }
    int try_refresh_info(const DoutPrefixProvider*, ceph::real_time*, optional_yield) override
    {
      ++refreshes;
      info.flags = BUCKET_VERSIONED | (locked ? BUCKET_OBJ_LOCK_ENABLED : BUCKET_MFA_ENABLED);
      return 0;
    }

  };
  site = rgw::SiteConfig::make_fake();
  env.site = site.get();
  payload("<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>", false);
  sign("versioning", false, "/bucket", "PUT");
  req_state state {&context, env, &client.environment, 17};
  state.ratelimit_data = limiter.get_active();
  REQUIRE(0 == RGWREST::preprocess(&state, &io));
  auto bucket = std::make_unique<Bucket>();
  auto& provider = *bucket;
  provider.info.flags = BUCKET_VERSIONED;
  provider.locked = GENERATE(false, true);
  state.bucket_exists = true;
  state.bucket = std::move(bucket);
  rgw::salad::attachment::s3::put_bucket_versioning operation;
  operation.init(nullptr, &state, nullptr);
  operation.execute(null_yield);
  CHECK((provider.locked ? -ERR_INVALID_BUCKET_STATE : -ERR_MFA_REQUIRED) == operation.get_ret());
  CHECK(1 == provider.writes);
  CHECK(1 == provider.refreshes);
}

TEST_CASE_METHOD(NativeRequest, "native bucket deletes retain one observation and no SAL handles",
                 "[rgw][native-request][bucket-delete]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("tagging", "publicAccessBlock");
  const auto attribute = query == "tagging" ? RGW_ATTR_TAGS : RGW_ATTR_PUBLIC_ACCESS;
  if (GENERATE(false, true)) {
    bucket_resources.bucket_attrs[attribute].append("unreadable-configuration");
  }
  REQUIRE(0 != context._conf.set_val("rgw_salad_route_bucket_tags", "false"));
  REQUIRE(0 != context._conf.set_val("rgw_salad_route_public_access_block", "false"));
  context._conf.apply_changes(nullptr);
  sign(query + GENERATE("", "&format=json"), GENERATE(false, true), "/bucket", "DELETE");
  NativeScheduler scheduler;
  CHECK(0 <= run(&scheduler));
  CHECK(204 == client.status);
  CHECK(client.body.empty());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == bucket_updates);
  CHECK(0 == object_pages);
  CHECK(0 == metadata_reads);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
}

TEST_CASE_METHOD(NativeRequest, "native bucket deletes reject before mutation and propagate write errors",
                 "[rgw][native-request][bucket-delete]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("tagging", "publicAccessBlock");
  const auto failure = GENERATE(0, 1, 2, 3, 4, 5);
  auto expected = -EPERM;
  if (failure == 0) { writeable_zones[zone.get()] = false; }
  if (failure == 1) { observed.info.op_mask = RGW_OP_TYPE_READ; }
  if (failure == 2) {
    bucket_error = -ENOENT;
    expected = -ERR_NO_SUCH_BUCKET;
  }
  if (failure == 3) {
    bucket_update_error = -EIO;
    expected = -EIO;
  }
  if (failure == 4) {
    const std::string deny = R"({"Version":"2012-10-17","Statement":[)"
      R"({"Effect":"Deny","Principal":"*","Action":"s3:PutBucket*)"
      R"(","Resource":"*"}]})";
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(deny);
    expected = -EACCES;
  }
  sign(query, true, "/bucket", "DELETE");
  if (failure == 5) {
    auto auth = std::string {client.environment.get("HTTP_AUTHORIZATION")};
    auth.back() = auth.back() == '0' ? '1' : '0';
    client.environment.set("HTTP_AUTHORIZATION", auth);
    expected = -ERR_SIGNATURE_NO_MATCH;
  }
  CHECK(expected == run());
  CHECK((failure == 2 ? 404 : failure == 3 ? 500 : 403) == client.status);
  CHECK((failure == 3 ? 1 : 0) == bucket_updates);
  CHECK((failure == 5 ? 0 : 1) == bucket_reads);
}

TEST_CASE_METHOD(NativeRequest, "native bucket deletion validates signed empty payloads before writing",
                 "[rgw][native-request][bucket-delete]")
{
  prepare_bucket_mutation();
  client.environment.set("HTTP_X_AMZ_CONTENT_SHA256",
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  sign(GENERATE("tagging", "publicAccessBlock"), true, "/bucket", "DELETE");
  const auto invalid = GENERATE(false, true);
  if (invalid) {
    client.environment.set("HTTP_X_AMZ_CONTENT_SHA256", std::string(64, '0'));
  }
  const auto result = run();
  CHECK((invalid ? -ERR_AMZ_CONTENT_SHA256_MISMATCH == result : 0 <= result));
  CHECK((invalid ? 400 : 204) == client.status);
  CHECK((invalid ? 0 : 1) == bucket_updates);
}

TEST_CASE_METHOD(NativeRequest, "native DELETE admission preserves mixed queries and other operations",
                 "[rgw][native-request][bucket-delete]")
{
  prepare_bucket_mutation();
  const std::string query = GENERATE("", "tagging&policy", "publicAccessBlock&cors",
    "tagging&publicAccessBlock", "tagging&encryption", "acl", "uploadId=upload");
  sign(query, true, "/bucket", "DELETE");
  rgw::salad::request_user prepared;
  req_state state {&context, env, &client.environment, 17};
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == bucket_updates);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "normal bucket DELETE factories select mandatory owners",
                 "[rgw][native-request][bucket-delete][factory]")
{
  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  class Handler final : public RGWHandler_REST_Bucket_S3
  {
  public:
    using RGWHandler_REST_Bucket_S3::RGWHandler_REST_Bucket_S3;
    std::unique_ptr<RGWOp> select(req_state& state)
    {
      s = &state;
      return std::unique_ptr<RGWOp> {op_delete()};
    }

  } handler {registry, false};
  req_state state {&context, env, &client.environment, 17};
  const std::string query = GENERATE("tagging", "publicAccessBlock");
  state.info.args.set(query);
  REQUIRE(0 == state.info.args.parse(&state));
  auto operation = handler.select(state);
  REQUIRE(operation);
  CHECK((query == "tagging") == bool(dynamic_cast<
    rgw::salad::attachment::s3::delete_bucket_tagging*>(operation.get())));
  CHECK((query == "publicAccessBlock") == bool(dynamic_cast<
    rgw::salad::attachment::s3::delete_public_access_block*>(operation.get())));
}

TEST_CASE_METHOD(NativeRequest, "prepared bucket deletes reapply only their field after a raced refresh",
                 "[rgw][native-request][bucket-delete][provider]")
{
  class Bucket final : public rgw::sal::FilterBucket
  {
  public:
    rgw::sal::Attrs attrs;
    std::string removed;
    unsigned writes = 0;
    unsigned refreshes = 0;
    int final_status = 0;

    Bucket()
      : FilterBucket(nullptr)
    {}
    rgw::sal::Attrs& get_attrs() override { return attrs; }
    int put_info(const DoutPrefixProvider*, bool exclusive, ceph::real_time, optional_yield) override
    {
      CHECK_FALSE(exclusive);
      CHECK_FALSE(attrs.contains(removed));
      CHECK(attrs.contains("unrelated"));
      return ++writes == 1 ? -ECANCELED : final_status;
    }

    int try_refresh_info(const DoutPrefixProvider*, ceph::real_time*, optional_yield) override
    {
      ++refreshes;
      attrs[removed].append("raced value");
      attrs["unrelated"] = {};
      attrs["unrelated"].append("concurrent update");
      return 0;
    }

  };
  site = rgw::SiteConfig::make_fake();
  env.site = site.get();
  req_state state {&context, env, &client.environment, 17};
  auto bucket = std::make_unique<Bucket>();
  auto& provider = *bucket;
  const auto tagging = GENERATE(false, true);
  provider.removed = tagging ? RGW_ATTR_TAGS : RGW_ATTR_PUBLIC_ACCESS;
  provider.attrs[provider.removed].append("initial value");
  provider.attrs["unrelated"].append("initial value");
  provider.final_status = GENERATE(0, -EIO);
  state.bucket = std::move(bucket);
  std::unique_ptr<RGWOp> operation;
  if (tagging) {
    operation = std::make_unique<rgw::salad::attachment::s3::delete_bucket_tagging>();
  }
  if (!tagging) {
    operation = std::make_unique<rgw::salad::attachment::s3::delete_public_access_block>();
  }
  operation->init(nullptr, &state, nullptr);
  operation->execute(null_yield);
  CHECK(provider.final_status == operation->get_ret());
  CHECK(2 == provider.writes);
  CHECK(1 == provider.refreshes);
  CHECK_FALSE(provider.attrs.contains(provider.removed));
  CHECK("concurrent update" == provider.attrs.at("unrelated").to_str());
}

TEST_CASE_METHOD(NativeRequest, "native policy returns retained bytes without SAL handles",
                 "[rgw][native-request][get-policy]")
{
  prepare_object_listing();
  const std::string bytes = "{\n  \"Version\":\"2012-10-17\", \"Statement\": [{"
    "\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:ListBucket\","
    "\"Resource\":\"*\"}]\n}\n";
  auto& policy = bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY];
  policy.append(bytes.substr(0, 23));
  policy.append(bytes.substr(23));
  sign(GENERATE("policy", "policy&format=json"), GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(bytes == client.body);
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains("application/json"));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native policy preserves absent empty and repair reads",
                 "[rgw][native-request][get-policy]")
{
  prepare_object_listing();
  const auto source = GENERATE(0, 1, 2);
  observed.info.admin = GENERATE(false, true);
  if (source != 0) {
    auto& policy = bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY];
    if (source == 2) {
      policy.append("invalid-policy");
    }
  }
  sign("policy", GENERATE(false, true), "/bucket");
  const auto expected = source != 0 && !observed.info.admin ? 403 : source == 2 ? 200 : 404;
  const auto result = run();
  CHECK((expected == 200 ? result == 0 : result < 0));
  CHECK(expected == client.status);
  if (expected == 200) {
    CHECK("invalid-policy" == client.body);
  } else if (expected == 404) {
    CHECK(client.body.contains("NoSuchBucketPolicy"));
  }
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native policy preserves root owner and remove-self-access rules",
                 "[rgw][native-request][get-policy]")
{
  prepare_object_listing();
  const auto account = GENERATE(false, true);
  const auto root = GENERATE(false, true);
  const auto remove_self_access = GENERATE(false, true);
  if (account) {
    observed.account.emplace();
    observed.account->id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    observed.info.type = root ? TYPE_ROOT : TYPE_RGW;
    bucket_resources.bucket.owner = observed.account->id;
  } else if (!root) {
    observed.info.access_keys["ACCESS"].subuser = "reader";
    observed.info.subusers["reader"].perm_mask = RGW_PERM_READ;
  }
  bucket_resources.bucket_attrs.erase(RGW_ATTR_ACL);
  if (remove_self_access) {
    bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS].append("true");
  }
  const std::string bytes =
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:GetBucketPolicy","Resource":"*"}]})";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(bytes);
  sign("policy", GENERATE(false, true), "/bucket");
  const auto allowed = root && !remove_self_access;
  CHECK((allowed ? 0 : -EACCES) == run());
  CHECK((allowed ? 200 : 403) == client.status);
  if (allowed) {
    CHECK(bytes == client.body);
  }
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
}

TEST_CASE("native ACL XML escapes owner and canonical grantee values",
          "[rgw][native-request][acl-codec]")
{
  RGWAccessControlPolicy policy;
  policy.set_owner({rgw_user {"tenant", "owner<&>"}, "Owner<&>"});
  ACLGrant grant;
  grant.set_canon(rgw_user {"tenant", "grantee<&>"}, "Grantee<&>", RGW_PERM_READ);
  policy.get_acl().add_grant(grant);
  std::ostringstream out;
  rgw::s3::write_policy_xml(policy, out);
  const auto xml = std::move(out).str();
  RGWXMLParser parser;
  REQUIRE(parser.init());
  REQUIRE(parser.parse(xml.c_str(), xml.size(), 1));
  auto *root = parser.find_first("AccessControlPolicy");
  REQUIRE(root);
  auto *owner = root->find_first("Owner");
  REQUIRE(owner);
  REQUIRE(owner->find_first("ID"));
  REQUIRE(owner->find_first("DisplayName"));
  CHECK("tenant$owner<&>" == owner->find_first("ID")->get_data());
  CHECK("Owner<&>" == owner->find_first("DisplayName")->get_data());
  auto *acl = root->find_first("AccessControlList");
  REQUIRE(acl);
  auto *entry = acl->find_first("Grant");
  REQUIRE(entry);
  auto *grantee = entry->find_first("Grantee");
  REQUIRE(grantee);
  REQUIRE(grantee->find_first("ID"));
  REQUIRE(grantee->find_first("DisplayName"));
  CHECK("tenant$grantee<&>" == grantee->find_first("ID")->get_data());
  CHECK("Grantee<&>" == grantee->find_first("DisplayName")->get_data());
}

TEST_CASE_METHOD(NativeRequest, "native HeadBucket borrows user quota facts and preserves owner-only headers",
                 "[rgw][native-request][head-bucket]")
{
  prepare_object_listing();
  const auto owner = GENERATE(0, 1, 2);
  const auto user_quota = GENERATE(false, true);
  const auto bucket_quota = GENERATE(false, true);
  observed.info.max_buckets = GENERATE(-1, 0, 20);
  if (1 == owner) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    observed.info.type = TYPE_ROOT;
    bucket_resources.bucket.owner = observed.account->id;
  }
  if (2 == owner) {
    observed.info.admin = true;
    bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  }
  observed.info.quota.user_quota.enabled = user_quota;
  observed.info.quota.user_quota.max_size = 1024;
  observed.info.quota.user_quota.max_objects = -1;
  bucket_resources.bucket.quota.enabled = bucket_quota;
  bucket_resources.bucket.quota.max_size = 2048;
  bucket_resources.bucket.quota.max_objects = 7;
  sign("", GENERATE(false, true), "/bucket", "HEAD");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(client.body.empty());
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK_FALSE(client.headers.contains("X-RGW-Object-Count"));
  CHECK_FALSE(client.headers.contains("X-RGW-Bytes-Used"));
  const auto is_owner = 2 != owner;
  CHECK(is_owner == client.headers.contains("X-RGW-Quota-Max-Buckets"));
  CHECK((is_owner && user_quota) == client.headers.contains("X-RGW-Quota-User-Size"));
  CHECK((is_owner && user_quota) == client.headers.contains("X-RGW-Quota-User-Objects"));
  CHECK((is_owner && bucket_quota) == client.headers.contains("X-RGW-Quota-Bucket-Size"));
  CHECK((is_owner && bucket_quota) == client.headers.contains("X-RGW-Quota-Bucket-Objects"));
  if (is_owner) {
    CHECK(std::to_string(observed.info.max_buckets) == client.headers.at("X-RGW-Quota-Max-Buckets"));
  }
  if (is_owner && user_quota) {
    CHECK("1024" == client.headers.at("X-RGW-Quota-User-Size"));
    CHECK("-1" == client.headers.at("X-RGW-Quota-User-Objects"));
  }
  if (is_owner && bucket_quota) {
    CHECK("2048" == client.headers.at("X-RGW-Quota-Bucket-Size"));
    CHECK("7" == client.headers.at("X-RGW-Quota-Bucket-Objects"));
  }
}

TEST_CASE_METHOD(NativeRequest, "HeadBucket reserves statistics and unsupported query forms for their enclosing paths",
                 "[rgw][native-request][head-bucket]")
{
  prepare_object_listing();
  sign(GENERATE("read-stats", "uploads", "acl&location", "location", "tagging"), true,
    GENERATE("/", "/bucket", "/bucket/object"), "HEAD");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(client.body.empty());
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "normal S3 HeadBucket factory preserves the separate statistics consumer",
                 "[rgw][native-request][head-bucket][factory]")
{
  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  class Handler final : public RGWHandler_REST_Bucket_S3
  {
  public:
    using RGWHandler_REST_Bucket_S3::RGWHandler_REST_Bucket_S3;
    std::unique_ptr<RGWOp> select(req_state& state, const bool head = true)
    {
      s = &state;
      return std::unique_ptr<RGWOp> {head ? op_head() : op_get()};
    }

  } handler {registry, false};

  req_state state {&context, env, &client.environment, 17};
  const auto query = GENERATE("", "read-stats", "acl", "uploads");
  state.info.args.set(query);
  REQUIRE(0 == state.info.args.parse(&state));
  const auto operation = handler.select(state);
  REQUIRE(operation);
  CHECK((std::string_view {query} == "read-stats") ==
    bool(dynamic_cast<RGWStatBucket_ObjStore_S3 *>(operation.get())));
  CHECK((std::string_view {query}.empty()) ==
    bool(dynamic_cast<rgw::salad::attachment::s3::head_bucket *>(operation.get())));
  CHECK((std::string_view {query} == "acl") ==
    bool(dynamic_cast<rgw::salad::attachment::s3::get_bucket_acl *>(operation.get())));
  CHECK((std::string_view {query} == "uploads") ==
    bool(dynamic_cast<rgw::salad::attachment::s3::list_multipart_uploads *>(operation.get())));
  if (std::string_view {query} == "uploads") {
    CHECK(dynamic_cast<rgw::salad::attachment::s3::list_multipart_uploads *>(
      handler.select(state, false).get()));
  }
}

TEST_CASE_METHOD(NativeRequest, "native bucket tagging decodes once before response commitment",
                 "[rgw][native-request][get-tagging]")
{
  prepare_object_listing();
  const auto mode = GENERATE(0, 1, 2, 3, 4, 5);
  if (1 == mode || 2 == mode || 5 == mode) {
    RGWObjTags tags {50};
    if (2 == mode) {
      tags.add_tag("z", "last<&>");
      tags.add_tag("a", "first");
      tags.add_tag("a", "duplicate");
      tags.add_tag("empty", "");
    }
    if (5 == mode) {
      for (int index = 0; index < 50; ++index) {
        tags.add_tag("key-" + std::to_string(index), "value");
      }
    }
    tags.encode(bucket_resources.bucket_attrs[RGW_ATTR_TAGS]);
  }
  if (3 == mode) {
    bucket_resources.bucket_attrs[RGW_ATTR_TAGS].append("project=salad&hello=a%26b");
  }
  if (4 == mode) {
    bucket_resources.bucket_attrs[RGW_ATTR_TAGS].append(std::string(1, '\0'));
  }
  const auto json = GENERATE(false, true);
  sign(json ? "tagging&format=json" : "tagging", GENERATE(false, true), "/bucket");
  const auto expected = 0 == mode ? 404 : 4 == mode ? 500 : 200;
  CAPTURE(mode, json);
  CHECK((200 == expected ? 0 == run() : 0 > run()));
  CHECK(expected == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
  if (200 != expected) {
    CHECK_FALSE(client.body.contains(json ? "\"TagSet\"" : "<TagSet"));
    return;
  }
  CHECK(client.body.contains("TagSet"));
  CHECK(!json == client.body.contains(XMLNS_AWS_S3));
  if (2 == mode) {
    CHECK(client.body.find("first") < client.body.find("duplicate"));
    CHECK(client.body.find("duplicate") < client.body.find("last"));
    CHECK(client.body.contains(json ? "last<&>" : "last&lt;&amp;&gt;"));
    CHECK(client.body.contains("empty"));
  }
  if (3 == mode) {
    CHECK(client.body.contains("salad"));
    CHECK(client.body.contains(json ? "a&b" : "a&amp;b"));
  }
  if (5 == mode) {
    CHECK(client.body.contains("key-49"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native public access GET retains absent corrupt and all flag combinations",
                 "[rgw][native-request][get-public-access]")
{
  prepare_object_listing();
  const auto flags = GENERATE(-2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
  PublicAccessBlockConfiguration configuration;
  if (0 <= flags) {
    configuration = {bool(flags & 1), bool(flags & 2), bool(flags & 4), bool(flags & 8)};
    configuration.encode(bucket_resources.bucket_attrs[RGW_ATTR_PUBLIC_ACCESS]);
  }
  if (-1 == flags) {
    bucket_resources.bucket_attrs[RGW_ATTR_PUBLIC_ACCESS] = {};
  }
  const auto json = GENERATE(false, true);
  sign(json ? "publicAccessBlock&format=json" : "publicAccessBlock", GENERATE(false, true), "/bucket");
  const auto expected = -2 == flags ? 404 : -1 == flags ? 500 : 200;
  CAPTURE(flags, json);
  CHECK((200 == expected ? 0 == run() : 0 > run()));
  CHECK(expected == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
  if (200 != expected) {
    CHECK_FALSE(client.body.contains(json ? "\"PublicAccessBlockConfiguration\""
      : "<PublicAccessBlockConfiguration"));
    return;
  }
  CHECK_FALSE(client.body.contains(XMLNS_AWS_S3));
  JSONParser parser;
  if (json) {
    REQUIRE(parser.parse(client.body.c_str(), client.body.size()));
  }
  for (const auto& [name, value] : std::map<std::string, bool> {
      {"BlockPublicAcls", configuration.BlockPublicAcls},
      {"IgnorePublicAcls", configuration.IgnorePublicAcls},
      {"BlockPublicPolicy", configuration.BlockPublicPolicy},
      {"RestrictPublicBuckets", configuration.RestrictPublicBuckets}}) {
    const auto wire_value = value ? "true" : "false";
    if (json) {
      bool decoded = false;
      JSONDecoder::decode_json(name.c_str(), decoded, &parser, true);
      CHECK(value == decoded);
      continue;
    }
    CHECK(client.body.contains('<' + name + '>' + wire_value + "</" + name + '>'));
  }
}

TEST_CASE_METHOD(NativeRequest, "native bucket ACL preserves the native XML codec in every requested format",
                 "[rgw][native-request][get-bucket-acl]")
{
  prepare_object_listing();
  const auto stored = GENERATE(false, true);
  RGWAccessControlPolicy policy;
  const ACLOwner owner {observed.info.user_id, "Owner<&>"};
  std::string message;
  REQUIRE(0 == rgw::s3::create_canned_acl(owner, owner, rgw::s3::ObjectOwnership::ObjectWriter,
    stored ? "public-read" : "private", policy, message));
  if (stored) {
    policy.encode(bucket_resources.bucket_attrs[RGW_ATTR_ACL]);
  }
  const auto json = GENERATE(false, true);
  sign(json ? "acl&format=json" : "acl", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(client.body.contains("AccessControlPolicy"));
  CHECK(client.body.contains("FULL_CONTROL"));
  REQUIRE(client.headers.contains("Content-Length"));
  CHECK(std::to_string(client.body.size()) == client.headers.at("Content-Length"));
  CHECK(stored == client.body.contains("AllUsers"));
  CHECK(stored == client.body.contains("Owner&lt;&amp;&gt;"));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
}

TEST_CASE_METHOD(NativeRequest, "bucket ACL HEAD advertises the GET length without sending XML bytes",
                 "[rgw][native-request][get-bucket-acl]")
{
  prepare_object_listing();
  RGWAccessControlPolicy policy;
  const ACLOwner owner {observed.info.user_id, "Owner<&>"};
  std::string message;
  REQUIRE(0 == rgw::s3::create_canned_acl(owner, owner, rgw::s3::ObjectOwnership::ObjectWriter,
    "private", policy, message));
  policy.encode(bucket_resources.bucket_attrs[RGW_ATTR_ACL]);
  const auto json = GENERATE(false, true);
  const auto query = json ? "acl&format=json" : "acl";
  sign(query, GENERATE(false, true), "/bucket", "HEAD");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(client.body.empty());
  CHECK(0 == client.body_attempts);
  REQUIRE(client.headers.contains("Content-Length"));
  std::ostringstream representation;
  rgw::s3::write_policy_xml(policy, representation);
  constexpr std::string_view declaration = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
  const auto expected_length = representation.view().size() + (json ? 0 : declaration.size());
  CHECK(std::to_string(expected_length) == client.headers.at("Content-Length"));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
}

TEST_CASE_METHOD(NativeRequest, "native bucket readers retain exact IAM actions and tag conditions",
                 "[rgw][native-request][bucket-read-permission]")
{
  prepare_object_listing();
  const std::string query = GENERATE("acl", "tagging", "publicAccessBlock", "head", "logging");
  const auto exact_action = GENERATE(false, true);
  const auto conditional = GENERATE(false, true);
  const auto matching = GENERATE(false, true);
  observed.info.admin = GENERATE(false, true);
  const auto action = !exact_action ? "s3:GetBucketWebsite" : query == "acl" ? "s3:GetBucketAcl"
    : query == "tagging" ? "s3:GetBucketTagging"
    : query == "head" ? "s3:ListBucket" : query == "logging" ? "s3:GetBucketLogging"
    : "s3:GetBucketPublicAccessBlock";
  auto policy = std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny",)"}
    + R"("Principal":"*","Resource":"*","Action":")" + action + '"';
  if (conditional) {
    policy += R"(,"Condition":{"StringEquals":{"s3:ResourceTag/project":"salad"}})";
  }
  policy += "}]}";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  RGWObjTags tags;
  tags.add_tag("project", matching ? "salad" : "other");
  tags.encode(bucket_resources.bucket_attrs[RGW_ATTR_TAGS]);
  PublicAccessBlockConfiguration {}.encode(bucket_resources.bucket_attrs[RGW_ATTR_PUBLIC_ACCESS]);
  sign(query == "head" ? "" : query, GENERATE(false, true), "/bucket",
    query == "head" ? "HEAD" : "GET");
  const auto denied = exact_action && (!conditional || matching) && !observed.info.admin;
  CAPTURE(query, exact_action, conditional, matching, observed.info.admin);
  CHECK((denied ? -EACCES : 0) == run());
  CHECK((denied ? 403 : 200) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
}

TEST_CASE_METHOD(NativeRequest, "bucket IAM preparation selects resource facts across all policy sources",
                 "[rgw][native-request][bucket-read-permission]")
{
  req_state state {&context, env, &client.environment, 17};
  const auto source = GENERATE(0, 1, 2);
  const auto condition = GENERATE(0, 1, 2, 3);
  const auto corrupt = GENERATE(false, true);
  constexpr std::array<std::string_view, 4> conditions {
    "",
    R"(,"Condition":{"StringEquals":{"s3:ExistingObjectTag/project":"salad"}})",
    R"(,"Condition":{"StringEquals":{"s3:ResourceTag/project":"salad"}})",
    R"(,"Condition":{"StringEquals":{"s3:prefix":"${s3:ResourceTag/project}"}})"
  };
  auto policy = std::string {
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*")"};
  policy += conditions[condition];
  policy += "}]}";
  if (source == 0) {
    state.iam_policy.emplace(&context, &observed.info.user_id.tenant, policy, false);
  }
  if (source == 1) {
    state.iam_identity_policies.emplace_back(&context, &observed.info.user_id.tenant, policy, false);
  }
  if (source == 2) {
    state.session_policies.emplace_back(&context, &observed.info.user_id.tenant, policy, false);
  }

  state.env.emplace("unrelated", "keep");
  state.tagset.add_tag("prior", "keep");
  auto& encoded = state.bucket_attrs[RGW_ATTR_TAGS];
  if (corrupt) {
    encoded.append(std::string(1, '\0'));
  }
  if (!corrupt) {
    RGWObjTags tags;
    tags.add_tag("project", "salad");
    tags.encode(encoded);
  }

  CAPTURE(source, condition, corrupt);
  const auto status = salad::rgw::prepare_bucket_iam_tags(state, state);
  if (condition < 2) {
    CHECK_FALSE(status.has_value());
    CHECK(state.tagset.get_tags().contains("prior"));
  }
  if (condition >= 2) {
    REQUIRE(status.has_value());
    CHECK((corrupt ? -EIO : 0) == *status);
  }
  CHECK((condition >= 2 && !corrupt) == state.env.contains("s3:ResourceTag/project"));
  CHECK_FALSE(state.env.contains("s3:ExistingObjectTag/project"));
  CHECK("keep" == state.env.find("unrelated")->second);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativeRequest, "bucket tag response reuses IAM decode success and failure",
                 "[rgw][native-request][get-tagging][bucket-read-permission]")
{
  prepare_object_listing();
  req_state state {&context, env, &client.environment, 17};
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>(bucket_resources.bucket);
  state.bucket_exists = true;
  state.bucket_owner = {observed.info.user_id, observed.info.display_name};
  state.bucket_acl.create_default(observed.info.user_id, observed.info.display_name);
  state.user_acl.create_default(observed.info.user_id, observed.info.display_name);
  state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  state.owner = state.auth.identity->get_aclowner();
  state.perm_mask = state.auth.identity->get_perm_mask();
  state.iam_policy.emplace(&context, &observed.info.user_id.tenant,
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:GetBucketTagging","Resource":"*",)"
    R"("Condition":{"StringEquals":{"s3:ResourceTag/project":"other"}}}]})", false);
  const auto corrupt = GENERATE(false, true);
  auto& encoded = state.bucket_attrs[RGW_ATTR_TAGS];
  if (corrupt) {
    encoded.append(std::string(1, '\0'));
  }
  if (!corrupt) {
    RGWObjTags tags;
    tags.add_tag("project", "salad");
    tags.encode(encoded);
  }
  rgw::salad::attachment::s3::get_bucket_tagging operation;
  operation.init(nullptr, &state, nullptr);
  REQUIRE(0 == operation.verify_permission(null_yield));

  encoded.clear();
  if (corrupt) {
    RGWObjTags tags;
    tags.add_tag("project", "replacement");
    tags.encode(encoded);
  }
  if (!corrupt) {
    encoded.append(std::string(1, '\0'));
  }
  operation.execute(null_yield);
  CHECK((corrupt ? -EIO : 0) == operation.get_ret());
  if (!corrupt) {
    REQUIRE(state.tagset.get_tags().contains("project"));
    CHECK("salad" == state.tagset.get_tags().find("project")->second);
  }
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE_METHOD(NativeRequest, "bucket ACL checks existence before policy preparation",
                 "[rgw][native-request][bucket-read-permission]")
{
  req_state state {&context, env, &client.environment, 17};
  state.bucket_exists = false;
  state.bucket_attrs[RGW_ATTR_TAGS].append(std::string(1, '\0'));
  rgw::salad::attachment::s3::get_bucket_acl operation;
  operation.init(nullptr, &state, nullptr);
  CHECK(-ERR_NO_SUCH_BUCKET == operation.verify_permission(null_yield));
  CHECK_FALSE(state.auth.identity);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE_METHOD(NativeRequest, "native logging reads empty configuration and rejects valued subresources",
                 "[rgw][native-request][get-logging]")
{
  prepare_object_listing();
  const auto invalid = GENERATE(false, true);
  const auto json = GENERATE(false, true);
  auto query = std::string {invalid ? "logging=value" : "logging"};
  if (json) {
    query += "&format=json";
  }
  sign(query, GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK((invalid ? -EINVAL : 0) == run(&scheduler));
  CHECK((invalid ? 400 : 200) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK_FALSE(client.headers.contains("Last-Modified"));
  CHECK_FALSE(client.body.contains("LoggingEnabled"));
  if (invalid) {
    CHECK(client.body.contains("InvalidArgument"));
    CHECK_FALSE(client.body.contains("BucketLoggingStatus"));
    return;
  }
  CHECK(!json == client.body.contains("BucketLoggingStatus"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
}

TEST_CASE_METHOD(NativeRequest, "logging reader retains native configuration and optional timestamp semantics",
                 "[rgw][native-request][get-logging]")
{
  prepare_object_listing();
  const auto corrupt = GENERATE(false, true);
  const auto journal = GENERATE(false, true);
  const auto partitioned = GENERATE(false, true);
  const auto timestamp = GENERATE(0, 1, 2);
  const auto json = GENERATE(false, true);
  ::rgw::bucketlogging::configuration stored;
  stored.enabled = true;
  stored.target_bucket = "tenant/target<&>";
  stored.target_prefix = "logs<&>/";
  stored.obj_roll_time = 300;
  stored.records_batch_size = 5;
  stored.logging_type = journal ? ::rgw::bucketlogging::LoggingType::Journal
    : ::rgw::bucketlogging::LoggingType::Standard;
  stored.obj_key_format = partitioned ? ::rgw::bucketlogging::KeyFormat::Partitioned
    : ::rgw::bucketlogging::KeyFormat::Simple;
  stored.date_source = ::rgw::bucketlogging::PartitionDateSource::EventTime;
  stored.key_filter.prefix_rule = "data/";
  stored.key_filter.suffix_rule = ".log";
  if (corrupt) {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING] = {};
  }
  if (!corrupt) {
    encode(stored, bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING]);
  }
  if (1 == timestamp) {
    const auto value = ceph::real_time {std::chrono::seconds {1600000000}};
    encode(value, bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING_MTIME]);
  }
  if (2 == timestamp) {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING_MTIME] = {};
  }
  sign(json ? "logging&format=json" : "logging", true, "/bucket");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user prepared;
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  if (corrupt || !journal) {
    // Configured delivery retains its enclosing service and prepared bucket facts:
    CHECK_FALSE(result.handled());
    CHECK(lua_hooks.empty());
    rgw::salad::attachment::s3::get_bucket_logging operation;
    operation.init(nullptr, &state, nullptr);
    operation.execute(null_yield);
    CHECK((corrupt ? -EIO : 0) == operation.get_ret());
    operation.complete();
  }
  if (!corrupt && journal) {
    // Journal-only GETs need no delivery context and complete through the native owner:
    CHECK(result.served());
    CHECK((lua_hooks == std::vector<rgw::lua::context> {
      rgw::lua::context::preRequest, rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
  }
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK((corrupt ? 500 : 200) == client.status);
  CHECK(1 == bucket_reads);
  CHECK(1 == user_reads);
  CHECK(0 == object_pages);
  CHECK(0 == pages);
  CHECK((!corrupt && 1 == timestamp) == client.headers.contains("Last-Modified"));
  if (corrupt) {
    CHECK_FALSE(client.body.contains("LoggingEnabled"));
    CHECK_FALSE(client.body.contains("BucketLoggingStatus"));
    return;
  }
  CHECK(client.body.contains("LoggingEnabled"));
  CHECK(client.body.contains(json ? "target<&>" : "target&lt;&amp;&gt;"));
  CHECK(client.body.contains(json ? "logs<&>/" : "logs&lt;&amp;&gt;/"));
  CHECK(client.body.contains(journal ? "Journal" : "Standard"));
  CHECK(client.body.contains(partitioned ? "PartitionedPrefix" : "SimplePrefix"));
  CHECK(journal == client.body.contains("data/"));
  CHECK(journal == client.body.contains(".log"));
  if (1 == timestamp) {
    CHECK("Sun, 13 Sep 2020 12:26:40 GMT" == client.headers.at("Last-Modified"));
  }
}

TEST_CASE_METHOD(NativeRequest, "bucket and object ACL dispatch preserve Swift's empty response",
                 "[rgw][native-request][get-bucket-acl][swift]")
{
  class Strategy final : public rgw::auth::Strategy
  {
  public:
    const char *get_name() const noexcept override { return "test"; }

  } strategy;

  class BucketACL final : public RGWHandler_REST_Bucket_SWIFT
  {
    bool is_acl_op() const override { return true; }

  public:
    using RGWHandler_REST_Bucket_SWIFT::RGWHandler_REST_Bucket_SWIFT;
    using RGWHandler_REST_Bucket_SWIFT::get_obj_op;
    using RGWHandler_REST_Bucket_SWIFT::op_put;

  } bucket_handler {strategy};

  class ObjectACL final : public RGWHandler_REST_Obj_SWIFT
  {
    bool is_acl_op() const override { return true; }

  public:
    using RGWHandler_REST_Obj_SWIFT::RGWHandler_REST_Obj_SWIFT;
    using RGWHandler_REST_Obj_SWIFT::get_obj_op;
    using RGWHandler_REST_Obj_SWIFT::op_put;

  } object_handler {strategy};

  req_state state {&context, env, &client.environment, 17};
  state.dialect = "swift";
  const auto get_data = GENERATE(false, true);
  std::unique_ptr<RGWOp> bucket {bucket_handler.get_obj_op(get_data)};
  REQUIRE(dynamic_cast<rgw::salad::attachment::s3::get_bucket_acl *>(bucket.get()));
  bucket->init(nullptr, &state, nullptr);
  bucket->execute(null_yield);
  bucket->complete();
  CHECK(client.body.empty());
  CHECK(client.headers.empty());
  std::unique_ptr<RGWOp> object {object_handler.get_obj_op(get_data)};
  CHECK(dynamic_cast<rgw::salad::attachment::s3::get_object_acl *>(object.get()));
  state.object_key.name = "object";
  state.object_acl.create_default(rgw_user {"tenant", "object-owner"}, "object");
  state.bucket_acl.create_default(rgw_user {"tenant", "bucket-owner"}, "bucket");
  object->init(nullptr, &state, nullptr);
  object->execute(null_yield);
  object->complete();
  CHECK(client.body.empty());
  CHECK(client.headers.empty());
  std::unique_ptr<RGWOp> bucket_put {bucket_handler.op_put()};
  REQUIRE(dynamic_cast<RGWPutBucketACLs *>(bucket_put.get()));
  bucket_put->init(nullptr, &state, nullptr);
  bucket_put->send_response();
  std::unique_ptr<RGWOp> object_put {object_handler.op_put()};
  REQUIRE(dynamic_cast<rgw::salad::attachment::s3::put_object_acl *>(object_put.get()));
  object_put->init(nullptr, &state, nullptr);
  object_put->send_response();
  CHECK(client.body.empty());
  CHECK(client.headers.empty());
}

TEST_CASE_METHOD(NativeRequest, "native replication renders retained groups without SAL handles",
                 "[rgw][native-request][get-replication]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  REQUIRE(0 == context._conf.set_val("rgw_expose_bucket", "true"));
  context._conf.apply_changes(nullptr);
  const auto mode = GENERATE(0, 1, 2, 3, 4);
  if (0 != mode) {
    auto& policy = bucket_resources.bucket.sync_policy.emplace();
    if (2 == mode) {
      auto& ignored = policy.groups["unrelated-group"];
      ignored.status = rgw_sync_policy_group::Status::ENABLED;
      ignored.pipes.emplace_back().id = "ignored-rule";
    }
    if (3 <= mode) {
      auto& zonegroup = const_cast<RGWZoneGroup&>(site->get_zonegroup());
      zonegroup.zones[rgw_zone_id {"zone-a"}].name = "zeta-zone";
      zonegroup.zones[rgw_zone_id {"zone-b"}].name = "alpha-zone";
      auto& enabled = policy.groups[salad::rgw::replication_enabled_group];
      enabled.status = 3 == mode ? rgw_sync_policy_group::Status::ENABLED
        : rgw_sync_policy_group::Status::FORBIDDEN;
      for (const auto id : {"enabled-first", "enabled-last"}) {
        auto& pipe = enabled.pipes.emplace_back();
        pipe.id = id;
        pipe.params.priority = 1 == enabled.pipes.size() ? 12 : -3;
        pipe.source.zones.emplace(std::initializer_list<rgw_zone_id> {
          rgw_zone_id {"zone-a"}, rgw_zone_id {"missing-zone"}, rgw_zone_id {"zone-b"}});
        pipe.dest.zones = pipe.source.zones;
        pipe.dest.bucket = rgw_bucket {"tenant", "destination<&>"};
        pipe.params.dest.storage_class = "STANDARD_IA";
        pipe.params.dest.acl_translation.emplace().owner = rgw_user {"tenant", "destination-owner"};
        pipe.params.source.filter.prefix = "objects/";
        pipe.params.source.filter.tags.emplace("project", "salad");
      }
      auto& disabled = policy.groups[salad::rgw::replication_disabled_group];
      disabled.status = 3 == mode ? rgw_sync_policy_group::Status::ALLOWED
        : rgw_sync_policy_group::Status::ENABLED;
      auto& pipe = disabled.pipes.emplace_back();
      pipe.id = "disabled-rule";
      pipe.params.priority = 2;
      pipe.dest.bucket = rgw_bucket {"", "arn:aws-cn:s3:region:account:old-destination"};
    }
  }
  const auto json = GENERATE(false, true);
  CAPTURE(mode, json);
  sign(json ? "replication&format=json" : "replication", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  REQUIRE(client.headers.contains("Bucket"));
  CHECK(url_encode("tenant/bucket") == client.headers.at("Bucket"));
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
  CHECK(!json == client.body.contains("ReplicationConfiguration"));
  CHECK(!json == client.body.contains(XMLNS_AWS_S3));
  CHECK(client.body.contains("Role"));
  CHECK((3 <= mode) == client.body.contains("Rule"));
  CHECK_FALSE(client.body.contains("ignored-rule"));
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));

  if (mode < 3) {
    return;
  }

  CHECK(client.body.find("enabled-first") < client.body.find("enabled-last"));
  CHECK(client.body.find("enabled-last") < client.body.find("disabled-rule"));
  CHECK(client.body.find("zeta-zone") < client.body.find("alpha-zone"));
  CHECK_FALSE(client.body.contains("missing-zone"));
  CHECK(client.body.contains("And"));
  CHECK(client.body.contains("objects/"));
  CHECK(client.body.contains("tenant$destination-owner"));
  CHECK(client.body.contains("STANDARD_IA"));
  CHECK(client.body.contains(json ? "arn:aws:s3::tenant:destination<&>"
    : "arn:aws:s3::tenant:destination&lt;&amp;&gt;"));
  CHECK(client.body.contains("arn:aws-cn:s3:region:account:old-destination"));
  CHECK_FALSE(client.body.contains("arn:aws:s3:::arn:"));
  CHECK(client.body.contains("Enabled"));
  CHECK(client.body.contains("Disabled"));
}

TEST_CASE_METHOD(NativeRequest, "native replication retains exact IAM actions tags and admin behavior",
                 "[rgw][native-request][get-replication]")
{
  prepare_object_listing();
  const auto exact_action = GENERATE(false, true);
  const auto conditional = GENERATE(false, true);
  const auto matching = GENERATE(false, true);
  observed.info.admin = GENERATE(false, true);
  const auto action = exact_action ? "s3:GetReplicationConfiguration" : "s3:GetBucketWebsite";
  auto policy = std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny",)"}
    + R"("Principal":"*","Resource":"*","Action":")" + action + '"';
  if (conditional) {
    policy += R"(,"Condition":{"StringEquals":{"s3:ResourceTag/project":"salad"}})";
  }
  policy += "}]}";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  RGWObjTags tags;
  tags.add_tag("project", matching ? "salad" : "other");
  tags.encode(bucket_resources.bucket_attrs[RGW_ATTR_TAGS]);
  sign("replication", GENERATE(false, true), "/bucket");
  const auto denied = exact_action && (!conditional || matching) && !observed.info.admin;
  CAPTURE(exact_action, conditional, matching, observed.info.admin);
  CHECK((denied ? -EACCES : 0) == run());
  CHECK((denied ? 403 : 200) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native website renders retained records without SAL handles",
                 "[rgw][native-request][get-website]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  REQUIRE(0 == context._conf.set_val("rgw_expose_bucket", "true"));
  context._conf.apply_changes(nullptr);
  const auto mode = GENERATE(0, 1, 2, 3, 4);
  bucket_resources.bucket.has_website = 0 != mode;
  auto& config = bucket_resources.bucket.website_conf;
  if (0 == mode || 2 == mode || 4 == mode) {
    config.index_doc_suffix = "index<&>.html";
    config.error_doc = "error.html";
  }
  if (3 == mode) {
    config.redirect_all.hostname = "redirect.example.test";
    config.redirect_all.protocol = "https";
  }
  if (4 == mode) {
    for (const auto prefix : {"docs/", "images/"}) {
      auto& rule = config.routing_rules.rules.emplace_back();
      rule.condition.key_prefix_equals = prefix;
      rule.condition.http_error_code_returned_equals = 404;
      rule.redirect_info.redirect.hostname = "redirect.example.test";
      rule.redirect_info.redirect.protocol = "https";
      rule.redirect_info.redirect.http_redirect_code = 301;
      rule.redirect_info.replace_key_prefix_with = "new/";
    }
  }
  const auto json = GENERATE(false, true);
  CAPTURE(mode, json);
  sign(json ? "website&format=json" : "website", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK((0 == mode ? -ERR_NO_SUCH_WEBSITE_CONFIGURATION : 0) == run(&scheduler));
  CHECK((0 == mode ? 404 : 200) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  REQUIRE(client.headers.contains("Bucket"));
  CHECK(url_encode("tenant/bucket") == client.headers.at("Bucket"));
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));

  if (0 == mode) {
    CHECK(client.body.contains("NoSuchWebsiteConfiguration"));
    CHECK_FALSE(client.body.contains("index"));
    return;
  }

  CHECK(!json == client.body.contains("WebsiteConfiguration"));
  CHECK(!json == client.body.contains(XMLNS_AWS_S3));
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
  CHECK((2 == mode || 4 == mode) == client.body.contains("IndexDocument"));
  if (2 == mode || 4 == mode) {
    CHECK(client.body.contains(json ? "index<&>.html" : "index&lt;&amp;&gt;.html"));
    CHECK(client.body.contains("error.html"));
  }
  CHECK((3 == mode) == client.body.contains("RedirectAllRequestsTo"));
  CHECK((4 == mode) == client.body.contains("RoutingRules"));
  if (4 == mode) {
    CHECK(client.body.contains("docs/"));
    CHECK(client.body.contains("images/"));
    CHECK(client.body.contains("HttpRedirectCode"));
    CHECK(client.body.contains("ReplaceKeyPrefixWith"));
    CHECK(client.body.contains("redirect.example.test"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native object lock borrows retained configuration and flag authority",
                 "[rgw][native-request][get-object-lock]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  REQUIRE(0 == context._conf.set_val("rgw_expose_bucket", "true"));
  context._conf.apply_changes(nullptr);
  const auto mode = GENERATE(0, 1, 2, 3, 4, 5);
  const auto enabled = 0 != mode && 5 != mode;
  if (enabled) {
    bucket_resources.bucket.flags |= BUCKET_OBJ_LOCK_ENABLED;
  }
  if (2 <= mode) {
    const std::string_view data = 4 == mode ? R"({"enabled":false,"rule_exist":false})"
      : 3 == mode ? R"({"enabled":true,"rule_exist":true,"rule":{)"
          R"("defaultRetention":{"mode":"COMPLIANCE","days":0,"years":2}}})"
      : R"({"enabled":true,"rule_exist":true,"rule":{)"
          R"("defaultRetention":{"mode":"GOVERNANCE","days":7,"years":0}}})";
    JSONParser parser;
    REQUIRE(parser.parse(data.data(), data.size()));
    bucket_resources.bucket.obj_lock.decode_json(&parser);
  }
  const auto json = GENERATE(false, true);
  CAPTURE(mode, json);
  sign(json ? "object-lock&format=json" : "object-lock", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK((enabled ? 0 : -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION) == run(&scheduler));
  CHECK((enabled ? 200 : 404) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  REQUIRE(client.headers.contains("Bucket"));
  CHECK(url_encode("tenant/bucket") == client.headers.at("Bucket"));
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));

  if (!enabled) {
    CHECK(client.body.contains("ObjectLockConfigurationNotFoundError"));
    CHECK_FALSE(client.body.contains("GOVERNANCE"));
    return;
  }

  CHECK(!json == client.body.contains("ObjectLockConfiguration"));
  CHECK_FALSE(client.body.contains("xmlns="));
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
  CHECK((4 != mode) == client.body.contains("ObjectLockEnabled"));
  CHECK((2 == mode || 3 == mode) == client.body.contains("DefaultRetention"));
  if (2 == mode) {
    CHECK(client.body.contains("GOVERNANCE"));
    CHECK(client.body.contains(json ? "\"Days\":7" : "<Days>7</Days>"));
    CHECK_FALSE(client.body.contains("Years"));
  }
  if (3 == mode) {
    CHECK(client.body.contains("COMPLIANCE"));
    CHECK(client.body.contains(json ? "\"Years\":2" : "<Years>2</Years>"));
    CHECK_FALSE(client.body.contains("Days"));
  }
}

TEST_CASE_METHOD(NativeRequest, "native website and object lock retain exact IAM actions",
                 "[rgw][native-request][get-website][get-object-lock]")
{
  prepare_object_listing();
  const std::string query = GENERATE("website", "object-lock");
  const auto denied = GENERATE(false, true);
  const auto action = (query == "website") == denied ? "s3:GetBucketWebsite"
    : "s3:GetBucketObjectLockConfiguration";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"}
    + R"("Action":")" + action + R"(","Resource":"*"}]})");
  sign(query, GENERATE(false, true), "/bucket");
  CHECK((denied ? -EACCES : query == "website" ? -ERR_NO_SUCH_WEBSITE_CONFIGURATION
    : -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION) == run());
  CHECK((denied ? 403 : 404) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native website and object lock retain resource tag conditions",
                 "[rgw][native-request][get-website][get-object-lock]")
{
  prepare_object_listing();
  const std::string query = GENERATE("website", "object-lock");
  const auto matching = GENERATE(false, true);
  const auto action = query == "website" ? "s3:GetBucketWebsite"
    : "s3:GetBucketObjectLockConfiguration";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"}
    + R"("Action":")" + action + R"(","Resource":"*","Condition":{"StringEquals":)"
      R"({"s3:ResourceTag/project":"salad"}}}]})");
  RGWObjTags tags;
  tags.add_tag("project", matching ? "salad" : "other");
  tags.encode(bucket_resources.bucket_attrs[RGW_ATTR_TAGS]);
  sign(query, GENERATE(false, true), "/bucket");
  CHECK((matching ? -EACCES : query == "website" ? -ERR_NO_SUCH_WEBSITE_CONFIGURATION
    : -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION) == run());
  CHECK((matching ? 403 : 404) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "disabled website API defers before effects and has no S3 operation",
                 "[rgw][native-request][get-website]")
{
  prepare_object_listing();
  REQUIRE(0 == context._conf.set_val("rgw_enable_static_website", "false"));
  context._conf.apply_changes(nullptr);
  sign(GENERATE("website", "website&acl"), GENERATE(false, true), "/bucket");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(0 == id_reads);
  CHECK(0 == client.completions);
  CHECK(client.body.empty());
  CHECK(lua_hooks.empty());
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);

  rgw::sal::FilterDriver driver {nullptr};
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  RGWHandler_REST_Bucket_S3 handler {registry, false};
  REQUIRE(0 == handler.init(&driver, &state, &io));
  std::unique_ptr<RGWOp> operation {handler.get_op()};
  CHECK_FALSE(operation);
}

TEST_CASE_METHOD(NativeRequest, "native encryption returns retained configurations without SAL handles",
                 "[rgw][native-request][get-encryption]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  const auto mode = GENERATE(0, 1, 2, 3, 4);
  const auto configuration = [&] {
    if (3 == mode) {
      return RGWBucketEncryptionConfig {std::vector<std::string> {"SSE-C", "NONE"}};
    }
    if (4 == mode) {
      return RGWBucketEncryptionConfig {};
    }
    return RGWBucketEncryptionConfig {0 == mode ? "AES256" : "aws:kms",
      0 == mode ? "" : "key<&id", 2 == mode};
  }();
  auto& encoded = bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY];
  configuration.encode(encoded);
  if (GENERATE(false, true)) {
    encoded.append("trailing-bytes");
  }
  // Object ownership is irrelevant to bucket authorization and this response:
  bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS].append("corrupt");
  const auto json = GENERATE(false, true);
  CAPTURE(mode, json);
  sign(json ? "encryption&format=json" : "encryption", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(!json == client.body.contains("ServerSideEncryptionConfiguration"));
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
  CHECK((4 != mode) == client.body.contains("Rule"));
  if (mode < 3) {
    CHECK(client.body.contains(0 == mode ? "AES256" : "aws:kms"));
    CHECK((0 != mode) == client.body.contains("KMSMasterKeyID"));
    CHECK((2 == mode) == client.body.contains("BucketKeyEnabled"));
  }
  if (1 == mode || 2 == mode) {
    CHECK(client.body.contains(json ? "key<&id" : "key&lt;&amp;id"));
  }
  if (3 == mode) {
    CHECK(client.body.contains("BlockedEncryptionTypes"));
    CHECK(client.body.contains("SSE-C"));
    CHECK(client.body.contains("NONE"));
    CHECK_FALSE(client.body.contains("ApplyServerSideEncryptionByDefault"));
  }
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native ownership returns retained modes using the existing codec",
                 "[rgw][native-request][get-ownership]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  using rgw::s3::ObjectOwnership;
  const auto mode = GENERATE(ObjectOwnership::BucketOwnerEnforced,
    ObjectOwnership::BucketOwnerPreferred, ObjectOwnership::ObjectWriter,
    static_cast<ObjectOwnership>(255));
  auto& encoded = bucket_resources.bucket_attrs[RGW_ATTR_OWNERSHIP_CONTROLS];
  encode(rgw::s3::OwnershipControls {mode}, encoded);
  if (GENERATE(false, true)) {
    encoded.append("trailing-bytes");
  }
  const auto json = GENERATE(false, true);
  CAPTURE(mode, json);
  sign(json ? "ownershipControls&format=json" : "ownershipControls",
    GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(!json == client.body.contains("OwnershipControls"));
  CHECK(client.body.contains("ObjectOwnership"));
  const auto expected = ObjectOwnership::BucketOwnerEnforced == mode ? "BucketOwnerEnforced"
    : ObjectOwnership::BucketOwnerPreferred == mode ? "BucketOwnerPreferred"
    : ObjectOwnership::ObjectWriter == mode ? "ObjectWriter" : "invalid";
  CHECK(client.body.contains(expected));
  REQUIRE(client.headers.contains("Content-Type"));
  CHECK(client.headers.at("Content-Type").contains(json ? "json" : "xml"));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native encryption and ownership preserve missing and malformed responses",
                 "[rgw][native-request][get-encryption][get-ownership]")
{
  prepare_object_listing();
  const std::string query = GENERATE("encryption", "ownershipControls");
  const auto source = GENERATE(0, 1, 2, 3);
  observed.info.admin = GENERATE(false, true);
  if (0 != source) {
    auto& encoded = bucket_resources.bucket_attrs[query == "encryption"
      ? RGW_ATTR_BUCKET_ENCRYPTION_POLICY : RGW_ATTR_OWNERSHIP_CONTROLS];
    if (2 == source) {
      encoded.append("\1", 1);
    }
    if (3 == source) {
      bufferlist valid;
      if (query == "encryption") {
        RGWBucketEncryptionConfig {"AES256"}.encode(valid);
      }
      if (query == "ownershipControls") {
        encode(rgw::s3::OwnershipControls {}, valid);
      }
      encoded.append(valid.to_str().substr(0, valid.length() - 1));
    }
  }
  const auto json = GENERATE(false, true);
  CAPTURE(query, source, json, observed.info.admin);
  sign(query + (json ? "&format=json" : ""), GENERATE(false, true), "/bucket");
  CHECK((0 == source ? -ENOENT : -EIO) == run());
  CHECK((0 == source ? 404 : 500) == client.status);
  const auto error = 0 != source ? "UnknownError" : query == "encryption"
    ? "ServerSideEncryptionConfigurationNotFoundError" : "OwnershipControlsNotFoundError";
  CHECK(client.body.contains(error));
  if (0 == source) {
    CHECK(client.body.contains(query == "encryption"
      ? "The server side encryption configuration was not found"
      : "The bucket ownership controls were not found"));
  }
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native encryption and ownership retain their exact IAM actions",
                 "[rgw][native-request][get-encryption][get-ownership]")
{
  prepare_object_listing();
  const std::string query = GENERATE("encryption", "ownershipControls");
  const auto denied = GENERATE(false, true);
  CAPTURE(query, denied);
  const auto action = (query == "encryption") == denied ? "s3:GetBucketEncryption"
    : "s3:GetBucketOwnershipControls";
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    std::string {R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"}
    + R"("Action":")" + action + R"(","Resource":"*"}]})");
  sign(query, GENERATE(false, true), "/bucket");
  CHECK((denied ? -EACCES : -ENOENT) == run());
  CHECK((denied ? 403 : 404) == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "provider-fixed location overrides site and period values",
                 "[rgw][native-request][get-location]")
{
  prepare_object_listing();
  const std::string fixed = GENERATE("default", "");
  env.native_requests.fixed_bucket_location = fixed;
  auto& local = const_cast<RGWZoneGroup&>(site->get_zonegroup());
  local.api_name = "different-site-region";
  const auto json = GENERATE(false, true);
  sign(json ? "location&format=json" : "location", GENERATE(false, true), "/bucket");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(client.body.contains(json ? '"' + fixed + '"' : '>' + fixed + "</LocationConstraint>"));
  CHECK_FALSE(client.body.contains(local.api_name));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
}

TEST_CASE_METHOD(NativeRequest, "native location borrows local and remote zonegroup values",
                 "[rgw][native-request][get-location]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  const auto scenario = GENERATE(0, 1, 2, 3, 4);
  auto& local = const_cast<RGWZoneGroup&>(site->get_zonegroup());
  local.id = "local-zonegroup";
  local.api_name = scenario == 4 ? "" : "local-region";
  bucket_resources.bucket.zonegroup = local.id;
  bucket_resources.bucket.placement_rule.name = "fast-placement";
  if (scenario == 1) {
    auto& period = const_cast<std::optional<RGWPeriod>&>(site->get_period());
    period.emplace();
    period->id = "test-period";
    RGWZoneGroup remote;
    remote.id = "remote-zonegroup";
    remote.api_name = "remote-region";
    period->period_map.zonegroups.emplace("remote-zonegroup", std::move(remote));
    bucket_resources.bucket.zonegroup = "remote-zonegroup";
  } else if (scenario == 2 || scenario == 3) {
    bucket_resources.bucket.zonegroup = scenario == 2 ? "unresolved-id" : "default";
  }
  const std::string expected = scenario == 0 ? "local-region" : scenario == 1 ? "remote-region"
    : scenario == 2 ? "unresolved-id" : "";
  const auto json = GENERATE(false, true);
  sign(json ? "location&format=json" : "location", GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  REQUIRE(client.headers.contains("x-rgw-bucket-placement-target"));
  CHECK("fast-placement" == client.headers.at("x-rgw-bucket-placement-target"));
  if (json) {
    // JSONFormatter emits this top-level response as a string scalar.
    CHECK_FALSE(client.body.contains("LocationConstraint"));
  } else {
    CHECK(client.body.contains("LocationConstraint"));
  }
  CHECK(client.body.contains(json ? '"' + expected + '"' : '>' + expected + "</LocationConstraint>"));
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native location retains its IAM action denial",
                 "[rgw][native-request][get-location]")
{
  prepare_object_listing();
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:GetBucketLocation","Resource":"*"}]})");
  sign("location", true, "/bucket");
  CHECK(-EACCES == run());
  CHECK(403 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native versioning reads retained flags without SAL handles",
                 "[rgw][native-request][get-versioning]")
{
  prepare_object_listing();
  env.owner_buckets = {};
  const auto flags = GENERATE(0, BUCKET_VERSIONED, BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED);
  const auto mfa = GENERATE(false, true);
  bucket_resources.bucket.flags = flags | (mfa ? BUCKET_MFA_ENABLED : 0);
  sign(GENERATE("versioning", "versioning&format=json"), GENERATE(false, true), "/bucket");
  NativeScheduler scheduler;
  CHECK(0 == run(&scheduler));
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  if (flags == 0) {
    CHECK_FALSE(client.body.contains("Status"));
    CHECK_FALSE(client.body.contains("MfaDelete"));
  } else {
    CHECK(client.body.contains(flags & BUCKET_VERSIONS_SUSPENDED ? "Suspended" : "Enabled"));
    CHECK(client.body.contains("MfaDelete"));
    if (!mfa) {
      CHECK(client.body.contains("Disabled"));
    } else {
      CHECK_FALSE(client.body.contains("Disabled"));
    }
  }
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
}

TEST_CASE_METHOD(NativeRequest, "native versioning retains its IAM action denial",
                 "[rgw][native-request][get-versioning]")
{
  prepare_object_listing();
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:GetBucketVersioning","Resource":"*"}]})");
  sign("versioning", true, "/bucket");
  CHECK(-EACCES == run());
  CHECK(403 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native policy status retains authorization failures without fallback",
                 "[rgw][native-request][policy-status]")
{
  prepare_object_listing();
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(GENERATE(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",)"
    R"("Action":"s3:GetBucketPolicyStatus","Resource":"*"}]})",
    "invalid-policy"));
  sign("policyStatus", true, "/bucket");
  CHECK(-EACCES == run());
  CHECK(403 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "bucket configuration defers required enclosing services before effects",
                 "[rgw][native-request][policy-status][get-versioning][get-location][get-policy]")
{
  prepare_object_listing();
  const std::string_view service = GENERATE("logging", "system", "opa", "cors");
  if (service == "logging") {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING] = {};
  }
  if (service == "system") {
    observed.info.system = true;
  }
  if (service == "opa") {
    REQUIRE(0 == context._conf.set_val("rgw_use_opa_authz", "true"));
    context._conf.apply_changes(nullptr);
  }
  if (service == "cors") {
    client.environment.set("HTTP_ORIGIN", "https://example.test");
  }
  sign(GENERATE("policyStatus", "versioning", "location", "policy", "encryption",
    "ownershipControls", "website", "object-lock", "replication", "acl", "tagging", "publicAccessBlock", "logging"), true, "/bucket");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK((service == "logging" ? 1 : 0) == bucket_reads);
  CHECK((service == "logging" || service == "system" ? 1 : 0) == user_reads);
  CHECK(client.body.empty());
  CHECK(0 == client.completions);
  CHECK(lua_hooks.empty());
}

TEST_CASE_METHOD(NativeRequest, "mixed bucket configuration queries defer before native effects",
                 "[rgw][native-request][policy-status][get-versioning][get-location][get-policy]")
{
  prepare_object_listing();
  sign(GENERATE("policyStatus&acl", "policyStatus&logging", "policyStatus&uploads",
    "policyStatus&versioning", "policyStatus&tagging", "versioning&acl",
    "versioning&logging", "versioning&policyStatus", "location&logging", "location&acl",
    "location&versioning", "location&policyStatus", "location&encryption", "policy&acl",
    "policy&logging", "policy&policyStatus", "policy&location", "encryption&ownershipControls",
    "encryption&acl", "encryption&logging", "encryption&policy", "ownershipControls&acl",
    "ownershipControls&logging", "ownershipControls&versioning", "website&acl", "website&logging",
    "website&object-lock", "website&versioning", "object-lock&acl", "object-lock&logging",
    "object-lock&policyStatus", "replication&acl", "replication&website", "replication&logging",
    "replication&object-lock", "replication&versioning", "acl&tagging", "tagging&publicAccessBlock", "publicAccessBlock&acl", "tagging&policy", "publicAccessBlock&logging"), true, "/bucket");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
  CHECK(client.body.empty());
  CHECK(0 == client.completions);
  CHECK(lua_hooks.empty());
}

TEST_CASE_METHOD(NativeRequest, "native Lua binding accepts absent providers and script pools",
                 "[rgw][native-request][lua]")
{
  CHECK_FALSE(rgw::salad::bind_request_lua(nullptr));
  CHECK_FALSE(rgw::salad::bind_background_lua(nullptr));
  CHECK_FALSE(rgw::salad::lua_package_path(nullptr));
  RGWRados disconnected;
  auto scripts = std::make_shared<salad::rgw::lua_scripts>(disconnected, "native-lua");
  auto binding = salad::rgw::bind_lua_scripts(scripts);
  req_state state {&context, env, &client.environment, 17};
  const auto [code, ret] = binding.read(&state, null_yield, "tenant", rgw::lua::context::preRequest);
  CHECK(0 == ret);
  REQUIRE(std::holds_alternative<std::string>(code));
  CHECK(std::get<std::string>(code).empty());
  auto source = salad::rgw::bind_lua_background(*scripts);
  std::string text;
  CHECK(0 == source.read(&state, "script.prerequest.tenant", text));
  CHECK(text.empty());
  rgw::lua::lua_state_guard vm {0, 0, &state};
  auto *L = vm.get();
  REQUIRE(L);
  rgw::lua::open_standard_libs(L);
  binding.configure_path(L);
  lua_getglobal(L, "package");
  lua_getfield(L, -1, "path");
  CHECK(std::string_view {lua_tostring(L, -1)}.contains("native-lua"));
  lua_pop(L, 2);
  scripts->package_path("refreshed-lua");
  CHECK("refreshed-lua" == scripts->package_path_snapshot());
  source.configure_path(L);
  lua_getglobal(L, "package");
  lua_getfield(L, -1, "path");
  CHECK(std::string_view {lua_tostring(L, -1)}.contains("refreshed-lua"));
  lua_pop(L, 2);
}

TEST_CASE_METHOD(NativeRequest, "default Lua hooks preserve native owner and object requests",
                 "[rgw][native-request][lua]")
{
  const auto objects = GENERATE(false, true);
  if (objects) {
    prepare_normal_listing();
  }
  lua_scripts[rgw::lua::context::preRequest] = R"(
    assert(Request.User.Id == "owner")
    assert(Request.User.Tenant == "tenant")
    assert(Request.Bucket.Id == nil)
    Request.HTTP.Metadata["phase"] = "pre"
  )";
  lua_scripts[rgw::lua::context::postAuth] = R"(
    assert(Request.HTTP.Metadata["phase"] == "pre")
    if Request.DecodedURI == "/bucket" then
      assert(Request.Bucket.Name == "bucket")
      assert(Request.Bucket.Id ~= nil)
    end
    Request.HTTP.Metadata["phase"] = "authorized"
  )";
  lua_scripts[rgw::lua::context::postRequest] = R"(
    assert(Request.HTTP.Metadata["phase"] == "authorized")
    Request.HTTP.Metadata["phase"] = "complete"
  )";
  sign(objects ? "max-keys=2" : "max-buckets=2", true, objects ? "/bucket" : "/");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);

  REQUIRE(result.handled());
  CHECK(0 == result.ret);
  CHECK(200 == client.status);
  CHECK("complete" == state.info.x_meta_map.at("phase"));
  CHECK((lua_hooks == std::vector {rgw::lua::context::preRequest,
    rgw::lua::context::postAuth, rgw::lua::context::postRequest}));
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK_FALSE(env.lua.manager);
  CHECK(nullptr == env.driver);
}

TEST_CASE_METHOD(NativeRequest, "Lua can deny native listings without losing the post hook",
                 "[rgw][native-request][lua]")
{
  const auto objects = GENERATE(false, true);
  if (objects) {
    prepare_normal_listing();
  }
  const auto phase = GENERATE(rgw::lua::context::preRequest, rgw::lua::context::postAuth);
  lua_scripts[phase] = "return RGW_ABORT_REQUEST";
  lua_scripts[rgw::lua::context::postRequest] =
    "Request.HTTP.Metadata['after-denial'] = 'complete'";
  sign(objects ? "max-keys=2" : "max-buckets=2", true, objects ? "/bucket" : "/");
  req_state state {&context, env, &client.environment, 17};
  rgw::salad::request_user user;
  const auto result = rgw::salad::try_process_request(state, user, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);

  REQUIRE(result.handled());
  CHECK(-EPERM == result.ret);
  CHECK(403 == client.status);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
  CHECK("complete" == state.info.x_meta_map.at("after-denial"));
  CHECK(rgw::lua::context::postRequest == lua_hooks.back());
}

TEST_CASE_METHOD(NativeRequest, "Lua read and execution failures preserve Ceph request behavior",
                 "[rgw][native-request][lua]")
{
  const auto objects = GENERATE(false, true);
  if (objects) {
    prepare_normal_listing();
  }
  if (GENERATE(false, true)) {
    lua_read_error = -EIO;
  }
  lua_scripts[rgw::lua::context::preRequest] = "error('controlled Lua failure')";
  sign(objects ? "max-keys=2" : "max-buckets=2", true, objects ? "/bucket" : "/");
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(3 == lua_hooks.size());
}

TEST_CASE_METHOD(NativeRequest, "disabling Lua does not disable native listing",
                 "[rgw][native-request][lua]")
{
  REQUIRE(0 == context._conf.set_val("rgw_lua_enable", "false"));
  context._conf.apply_changes(nullptr);
  env.native_requests.lua = {};
  sign();
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(lua_hooks.empty());
}

TEST_CASE_METHOD(NativeRequest, "native scheduling rejects and completes once",
                 "[rgw][native-request]")
{
  const auto object_listing = GENERATE(false, true);
  if (object_listing) {
    prepare_normal_listing();
  }
  NativeScheduler scheduler;
  scheduler.error = -EAGAIN;
  sign(object_listing ? "max-keys=2" : "", true, object_listing ? "/bucket" : "/");
  CHECK(-ERR_RATE_LIMITED == run(&scheduler));
  CHECK(503 == client.status);
  CHECK(1 == scheduler.scheduled);
  CHECK(1 == scheduler.completed);
  CHECK(0 == pages);
  CHECK(0 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native object publication stops on a failed body write",
                 "[rgw][native-request][object-listing]")
{
  prepare_normal_listing();
  catalog_page = [](bool, int maximum) -> CatalogPage {
    CHECK(1000 == maximum);
    rgw::salad::operation::object_listing_page page;
    page.rows.resize(1000);
    for (auto& row : page.rows) {
      row.name = "alpha";
      row.visibility = rgw::salad::data::version_visibility::current;
    }
    return page;
  };
  client.fail_body = true;
  sign(GENERATE("max-keys=1000", "list-type=2&max-keys=1000", "versions&max-keys=1000"),
    true, "/bucket");
  CHECK(-EPIPE == run());
  CHECK(200 == client.status);
  CHECK(client.body.empty());
  CHECK(1 == client.body_attempts);
}

TEST_CASE_METHOD(NativeRequest, "native listing validates signed empty payload hashes",
                 "[rgw][native-request][object-listing]")
{
  prepare_normal_listing();
  const auto invalid = GENERATE(false, true);
  client.environment.set("HTTP_X_AMZ_CONTENT_SHA256",
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  sign("max-keys=2", true, "/bucket");
  if (invalid) {
    client.environment.set("HTTP_X_AMZ_CONTENT_SHA256", std::string(64, '0'));
  }
  CHECK((invalid ? -ERR_AMZ_CONTENT_SHA256_MISMATCH : 0) == run());
  CHECK((invalid ? 400 : 200) == client.status);
  CHECK((invalid ? 0 : 1) == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native owner serving handles a complete signed request without SAL",
                 "[rgw][native-request]")
{
  sign(GENERATE("", "max-buckets=1", "format=json"), GENERATE(false, true));
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(client.body.contains("bucket0"));
  CHECK("tenant$owner" == account_name);
  CHECK("transaction" == client.headers.at("x-amz-request-id"));
  const auto counters = rgw::op_counters::get(observed.info.user_id);
  REQUIRE(counters.user_counters);
  CHECK(1 == counters.user_counters->get(l_rgw_op_list_buckets));
}

TEST_CASE_METHOD(NativeRequest, "native owner admission remains frozen through authentication and pages",
                 "[rgw][native-request]")
{
  change_route = GENERATE(false, true);
  during_page = [this] {
    REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "ordinary-s3"));
    context._conf.apply_changes(nullptr);
  };
  sign();
  CHECK(0 == run());
  CHECK(2 == pages);
  CHECK(client.body.contains("bucket2"));
}

TEST_CASE_METHOD(NativeRequest, "native owner output failure preserves errno and stops reading",
                 "[rgw][native-request]")
{
  const auto phase = GENERATE(0, 1, 2);
  const auto json = GENERATE(false, true);

  if (1 == phase) {
    REQUIRE(0 == context._conf.set_val("rgw_list_buckets_max_chunk", "512"));
    context._conf.apply_changes(nullptr);
    env.owner_buckets = [this](const DoutPrefixProvider *, const optional_yield&,
                               const rgw::salad::owner_bucket_request&,
                               std::vector<RGWBucketEnt>& rows, std::string& cursor) {
      ++pages;
      REQUIRE(1 == pages);
      rows.resize(512);
      for (auto& row : rows) {
        row.bucket.name.assign(63, 'b');
      }
      cursor = "more";
      return 0;
    };
  }
  if (2 == phase) {
    observed.info.display_name.assign(20'000, 'o');
  }

  client.fail_body = true;
  sign(json ? "format=json" : "");

  CHECK(-EPIPE == run());
  CHECK((0 == phase && !json ? 2 : 1) == pages);
  CHECK(1 == client.body_attempts);
  CHECK(1 == client.completions);
  CHECK(client.body.empty());
}

TEST_CASE_METHOD(NativeRequest, "completed owner serving needs no experimental profile",
                 "[rgw][native-request]")
{
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "none"));
  context._conf.apply_changes(nullptr);
  sign();
  CHECK(0 == run());
  CHECK(200 == client.status);
  CHECK(2 == pages);
  CHECK(client.body.contains("bucket2"));
}

TEST_CASE_METHOD(NativeRequest, "native owner serving rejects authentication and metadata failures without fallback",
                 "[rgw][native-request]")
{
  const auto failure = GENERATE(0, 1, 2, 3, 4);
  sign();
  if (0 == failure) {
    client.environment.set("HTTP_AUTHORIZATION", "AWS4-HMAC-SHA256 Credential=ACCESS/invalid");
  }
  if (1 == failure) {
    observed.info.access_keys["ACCESS"].key = "wrong-secret";
  }
  if (2 == failure) {
    user_error = -EIO;
  }
  if (3 == failure) {
    page_error = -EIO;
  }
  if (4 == failure) {
    client.environment.set("HTTP_X_AMZ_DATE", "20000101T000000Z");
  }
  CHECK(0 > run());
  CHECK(400 <= client.status);
  CHECK((3 == failure ? 1 : 0) == pages);
  CHECK_FALSE(client.body.contains("<Bucket><Name>"));
  CHECK((3 == failure ? "tenant$owner" : "") == account_name);
}

TEST_CASE_METHOD(NativeRequest, "native owner serving enforces suspension operation masks and IAM denial",
                 "[rgw][native-request]")
{
  const auto denial = GENERATE(0, 1, 2);
  if (0 == denial) {
    observed.info.suspended = true;
  }
  if (1 == denial) {
    observed.info.op_mask = 0;
  }
  if (2 == denial) {
    observed.policies.emplace_back(&context, &observed.info.user_id.tenant,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListAllMyBuckets","Resource":"*"}]})", false);
  }
  sign();
  CHECK(0 > run());
  CHECK(403 == client.status);
  CHECK(0 == pages);
}

TEST_CASE_METHOD(NativeRequest, "native owner serving requires account policy authorization",
                 "[rgw][native-request]")
{
  const auto allowed = GENERATE(false, true);
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  observed.account->name = "account";
  observed.info.account_id = observed.account->id;
  if (allowed) {
    observed.policies.emplace_back(&context, nullptr,
      R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*"}]})", false);
  }
  sign();
  const auto result = run();
  CHECK((allowed ? 200 : 403) == client.status);
  CHECK(allowed == (0 == result));
  CHECK((allowed ? 2 : 0) == pages);
}

TEST_CASE_METHOD(NativeRequest, "native owner serving applies native user rate limits",
                 "[rgw][native-request]")
{
  limits.enabled = true;
  limits.max_read_ops = 1;
  limits.max_list_ops = 1;
  sign();
  CHECK(0 == run());
  client.body.clear();
  client.headers.clear();
  client.completions = 0;
  CHECK(0 > run());
  CHECK(503 == client.status);
  CHECK(client.headers.contains("Retry-After"));
  CHECK(2 == pages);
}

TEST_CASE_METHOD(NativeRequest, "corrupt native rate policies fail before owner enumeration",
                 "[rgw][native-request]")
{
  observed.attrs[RGW_ATTR_RATELIMIT] = {};
  sign();
  CHECK(-EIO == run());
  CHECK(500 == client.status);
  CHECK_FALSE(client.headers.contains("Retry-After"));
  CHECK(0 == pages);
  CHECK(1 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "native object admission preserves indexless rejection without SAL",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  sign(GENERATE("", "list-type=2&fetch-owner=true", "versions", "max-keys=0"),
    GENERATE(false, true), "/bucket");
  CHECK(-ERR_METHOD_NOT_ALLOWED == run());
  CHECK(405 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
  CHECK("tenant$owner" == account_name);
  const auto counters = rgw::op_counters::get(observed.info.user_id);
  REQUIRE(counters.user_counters);
  CHECK(0 == counters.user_counters->get(l_rgw_op_list_obj));
}

TEST_CASE_METHOD(NativeRequest, "native bucket admission checks existence ownership and policies",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  const auto failure = GENERATE(0, 1, 2, 3, 4, 5);
  if (failure == 0) {
    bucket_error = -ENOENT;
  }
  if (failure == 1) {
    bucket_resources.bucket.owner = rgw_user {"tenant", "other"};
  }
  if (failure == 2) {
    bucket_resources.bucket_attrs[RGW_ATTR_ACL] = {};
  }
  if (failure == 3) {
    client.environment.set("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER", "different");
  }
  if (failure == 4) {
    bucket_resources.bucket_attrs[RGW_ATTR_RATELIMIT] = {};
  }
  if (failure == 5) {
    bucket_resources.bucket.zonegroup = "other-zonegroup";
  }
  const std::string query = GENERATE("list-type=2", "policyStatus", "versioning", "location", "policy",
    "encryption", "ownershipControls", "website", "object-lock", "replication", "acl", "tagging", "publicAccessBlock", "head", "logging");
  CAPTURE(failure, query);
  sign(query == "head" ? "" : query, true, "/bucket", query == "head" ? "HEAD" : "GET");
  // GetBucketPolicy's existing root-owner bypass skips the expected-owner check.
  const auto expected = failure == 0 || (failure == 3 && query == "policy") ? 404 :
    failure == 2 || failure == 4 ? 500 :
    failure == 5 ? (query == "location" ? 200 : 301) : 403;
  const auto result = run();
  CHECK((expected == 200 ? result == 0 : result < 0));
  CHECK(expected == client.status);
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
}

TEST_CASE_METHOD(NativeRequest, "native object parser errors are not overridden by administrators",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  observed.info.admin = true;
  sign("max-keys=invalid", true, "/bucket");
  CHECK(-EINVAL == run());
  CHECK(400 == client.status);
}

TEST_CASE_METHOD(NativeRequest, "unported object request services reject before native admission",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  const auto scenario = GENERATE(0, 1, 2, 3, 4, 5);
  if (scenario == 0) {
    env.salad_rados.reset();
  }
  if (scenario == 1) {
    bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING] = {};
  }
  if (scenario == 2) {
    observed.info.system = true;
  }
  const auto query = scenario == 3 ? "allow-unordered=true" :
    scenario == 4 ? "versions&list-type=2" : scenario == 5 ? "format=json" : "";
  sign(query, true, "/bucket");
  RGWRequest request {17};
  NativeScheduler scheduler;
  rgw::salad::request_user prepared;
  req_state state {&context, env, &client.environment, request.id};
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, &scheduler, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(client.body.empty());
  CHECK(0 == client.completions);
  CHECK(0 == pages);
  CHECK((scenario == 1 ? 1 : 0) == bucket_reads);
  CHECK((scenario == 1 || scenario == 2 ? 1 : 0) == id_reads);
  CHECK(0 == scheduler.scheduled);
  CHECK(0 == scheduler.completed);
  CHECK(lua_hooks.empty());
}

TEST_CASE_METHOD(NativeRequest, "deferred requests reuse parsing authentication and bucket facts",
                 "[rgw][native-request][object-listing]")
{
  struct Driver final : rgw::sal::FilterDriver
  {
    struct Zone final : rgw::sal::RadosZone
    {
      Zone() : RadosZone(nullptr, nullptr) {}
      bool get_redirect_endpoint(std::string*) override { return false; }

    } retained_zone;

    unsigned users = 0;
    unsigned buckets = 0;
    Driver() : FilterDriver(nullptr) {}
    bool valid_placement(const rgw_placement_rule&) override { return true; }
    rgw::sal::Zone *get_zone() override { return &retained_zone; }
    std::unique_ptr<rgw::sal::User> get_user(const rgw_user& id) override {
      ++users;
      return std::make_unique<rgw::sal::RadosUser>(nullptr, id);
    }
    std::unique_ptr<rgw::sal::Bucket> get_bucket(const RGWBucketInfo& info) override {
      ++buckets;
      return std::make_unique<rgw::sal::RadosBucket>(nullptr, info);
    }
  } driver;
  prepare_object_listing();
  const auto system = GENERATE(false, true);
  observed.info.system = system;
  observed.info.access_keys["ACCESS"].subuser = "reader";
  observed.info.subusers["reader"].perm_mask = RGW_PERM_READ;
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  observed.info.account_id = observed.account->id;
  observed.account_attrs["account-fact"].append("retained");
  observed.policies.emplace_back(&context, nullptr,
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]})", false);
  bucket_resources.bucket_attrs[RGW_ATTR_BUCKET_LOGGING].append("logging");
  env.driver = &driver;
  const std::string metadata(256, 'm');
  client.environment.set("HTTP_X_AMZ_META_TEST", metadata);
  const std::string query = GENERATE("list-type=2", "policyStatus", "versioning", "location", "policy",
    "encryption", "ownershipControls", "website", "object-lock", "replication", "acl", "tagging", "publicAccessBlock", "head", "logging",
    "put:tagging", "put:publicAccessBlock", "put:versioning");
  const auto put = query.starts_with("put:");
  const auto request_query = put ? query.substr(4) : query;
  if (put) { payload(put_body(request_query)); }
  const auto v4 = GENERATE(false, true);
  sign(query == "head" ? "" : request_query, v4, "/bucket",
    put ? "PUT" : query == "head" ? "HEAD" : "GET");
  rgw::salad::request_user prepared;
  RGWRequest request {17};
  req_state state {&context, env, &client.environment, request.id};
  NativeScheduler scheduler;
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, &scheduler, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(1 == user_reads);
  CHECK((system ? 0 : 1) == bucket_reads);
  CHECK(0 == driver.users);
  CHECK(0 == driver.buckets);
  CHECK(0 == scheduler.scheduled);
  CHECK(state.salad_rest_preprocessed);
  CHECK(state.salad_s3_initialized);
  REQUIRE(state.auth.identity->get_account().has_value());
  CHECK(nullptr == salad::rgw::retained_account(state));
  const auto* formatter = state.formatter;
  CHECK(rgw::salad::prepare_sal_request(state, prepared));
  CHECK(1 == driver.users);
  CHECK(0 == driver.buckets);
  CHECK_FALSE(state.bucket);
  rgw::salad::prepare_sal_bucket(state);
  rgw::salad::prepare_sal_bucket(state);
  CHECK((system ? 0 : 1) == driver.buckets);
  CHECK(state.auth.identity->get_aclowner().id == state.owner.id);
  CHECK(system == state.system_request);
  CHECK(system == state.auth.identity->is_admin());
  CHECK(RGW_PERM_READ == state.perm_mask);
  REQUIRE(state.auth.identity->get_account().has_value());
  CHECK(&*state.auth.identity->get_account() == salad::rgw::retained_account(state));
  CHECK(observed.info.account_id == state.auth.identity->get_account()->id);
  CHECK(1 == state.iam_identity_policies.size());
  CHECK(1 == state.env.count("aws:userid"));
  CHECK(0 == state.env.count("aws:username"));
  REQUIRE(state.salad_account_attrs);
  CHECK("retained" == state.salad_account_attrs->at("account-fact").to_str());
  CHECK(state.user->get_id() == observed.info.user_id);
  CHECK_FALSE(state.salad_native_bucket);
  CHECK(metadata == state.info.x_meta_map.at("x-amz-meta-test"));
  client.environment.set("HTTP_X_AMZ_META_TEST", "do-not-reparse");
  rgw::auth::ImplicitTenants tenants {context._conf};
  rgw::auth::StrategyRegistry registry {&context, tenants, &driver};
  int init_error = 0;
  RGWRESTMgr *manager = nullptr;
  auto* handler = rest.get_handler(&driver, &state, registry, "", &io, &manager, &init_error);
  REQUIRE(0 == init_error);
  REQUIRE(handler);
  auto release_handler = make_scope_guard([&] { rest.put_handler(handler); });
  if (query != "list-type=2") {
    std::unique_ptr<RGWOp> operation {handler->get_op()};
    REQUIRE(operation);
    if (query == "policyStatus") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::bucket_policy_status *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_POLICY_STATUS == operation->get_type());
    }
    if (query == "versioning") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_versioning *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_VERSIONING == operation->get_type());
    }
    if (query == "location") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_location *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_LOCATION == operation->get_type());
    }
    if (query == "policy") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_policy *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_POLICY == operation->get_type());
    }
    if (query == "encryption") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_encryption *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_ENCRYPTION == operation->get_type());
    }
    if (query == "ownershipControls") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_ownership_controls *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_OWNERSHIP_CONTROLS == operation->get_type());
    }
    if (query == "website") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_website *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_WEBSITE == operation->get_type());
    }
    if (query == "object-lock") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_object_lock *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_OBJ_LOCK == operation->get_type());
    }
    if (query == "replication") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_replication *>(operation.get()));
      CHECK(RGW_OP_GET_BUCKET_REPLICATION == operation->get_type());
    }
    if (query == "acl") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_acl *>(operation.get()));
    }
    if (query == "tagging") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_tagging *>(operation.get()));
    }
    if (query == "publicAccessBlock") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_public_access_block *>(operation.get()));
    }
    if (query == "head") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::head_bucket *>(operation.get()));
    }
    if (query == "logging") {
      CHECK(dynamic_cast<rgw::salad::attachment::s3::get_bucket_logging *>(operation.get()));
    }
  }
  CHECK(formatter == state.formatter);
  CHECK(metadata == state.info.x_meta_map.at("x-amz-meta-test"));
  CHECK(state.object_key.empty());
  CHECK("bucket" == state.init_state.url_bucket);
  rgw_build_iam_environment(&state);
  CHECK(1 == state.env.count("aws:userid"));
  CHECK(1 == state.env.count("aws:username"));
  if (!system) {
    CHECK("logging" == state.bucket->get_attrs().at(RGW_ATTR_BUCKET_LOGGING).to_str());
    if (query == "logging") {
      rgw::salad::attachment::s3::get_bucket_logging operation;
      operation.init(&driver, &state, nullptr);
      CHECK(0 == rgw_build_bucket_policies(operation, &driver, &state, null_yield));
      CHECK(1 == bucket_reads);
      CHECK_FALSE(state.salad_native_bucket);
      CHECK("logging" == state.bucket_attrs.at(RGW_ATTR_BUCKET_LOGGING).to_str());
    }
  }
  CHECK_FALSE(rgw::salad::prepare_sal_request(state, prepared));
  if (put) {
    CHECK(0 == client.received);
    CHECK(v4 == bool(state.auth.completer));
    auto body = salad::rgw::read_request_body(state, 4096);
    REQUIRE(body.has_value());
    CHECK(put_body(request_query) == body->to_str());
    CHECK_FALSE(state.auth.completer);
    CHECK(client.input->size() == client.received);
  }
  CHECK(1 == user_reads);
  CHECK((system ? 0 : 1) == bucket_reads);
  CHECK(0 == client.completions);
}

TEST_CASE_METHOD(NativeRequest, "native same-account listing reuses public access attributes",
                 "[rgw][native-request][object-listing]")
{
  prepare_normal_listing();
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  observed.info.account_id = observed.account->id;
  bucket_resources.bucket.owner = observed.account->id;
  observed.policies.emplace_back(&context, nullptr,
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]})", false);
  PublicAccessBlockConfiguration config;
  config.RestrictPublicBuckets = true;
  encode(config, observed.account_attrs[RGW_ATTR_PUBLIC_ACCESS]);
  // No native sysobj/zone service is installed: an extra account read would fail.
  sign("max-keys=2", true, "/bucket");
  rgw::salad::request_user prepared;
  RGWRequest request {17};
  req_state state {&context, env, &client.environment, request.id};
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK(result.handled());
  CHECK(0 == result.ret);
  CHECK(state.public_access_block.RestrictPublicBuckets);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK(200 == client.status);
  CHECK(1 == user_reads);
  CHECK(1 == bucket_reads);
  CHECK(1 == object_pages);
}

TEST_CASE_METHOD(NativeRequest, "native envelope errors finish without SAL preparation",
                 "[rgw][native-request]")
{
  sign();
  client.environment.set("CONTENT_LENGTH", GENERATE("invalid", "-1"));
  CHECK(-EINVAL == run());
  CHECK(400 == client.status);
  CHECK(0 == user_reads);
  CHECK(0 == pages);
}

TEST_CASE_METHOD(NativeRequest, "bodyless native completion clears RDMA accounting",
                 "[rgw][native-request]")
{
  sign();
  uint64_t rdma_bytes = 99;
  CHECK(0 == run(nullptr, &rdma_bytes));
  CHECK(0 == rdma_bytes);
}

TEST_CASE_METHOD(NativeRequest, "disabled native rate policies need no accounting keys",
                 "[rgw][native-request][rate-limit]")
{
  const auto with_bucket = GENERATE(false, true);
  const auto with_account = GENERATE(false, true);
  req_state state {&context, env, &client.environment, 17};
  state.info.method = "PUT";
  state.ratelimit_data = limiter.get_active();
  state.ratelimit_retry_after = 7;
  observed.info.user_id.id = std::string(64, 'u');
  if (with_bucket) {
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
    state.salad_native_bucket->bucket.marker = std::string(64, 'b');
  }
  if (with_account) {
    observed.account.emplace().id = "RGW12345678901234567";
  }

  CHECK(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  CHECK(0 == state.ratelimit_retry_after);
  CHECK(state.ratelimit_user_name.empty());
  CHECK(state.ratelimit_bucket_marker.empty());
  state.ratelimit_data->decrease_bytes(
    "PUT", state.ratelimit_user_name, 4096, &state.user_ratelimit);
  state.ratelimit_data->decrease_bytes(
    "PUT", state.ratelimit_bucket_marker, 4096, &state.bucket_ratelimit);
  CHECK(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
}

TEST_CASE_METHOD(NativeRequest, "disabled native limits still reject corrupt policy overrides",
                 "[rgw][native-request][rate-limit]")
{
  enum struct level { user, account, bucket };
  const auto source = GENERATE(level::user, level::account, level::bucket);
  req_state state {&context, env, &client.environment, 17};
  state.info.method = "PUT";
  state.ratelimit_data = limiter.get_active();
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  if (level::user == source) {
    observed.attrs[RGW_ATTR_RATELIMIT].append("bad");
  }
  if (level::account == source) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.account_attrs[RGW_ATTR_RATELIMIT].append("bad");
  }
  if (level::bucket == source) {
    state.bucket_attrs[RGW_ATTR_RATELIMIT].append("bad");
  }

  CHECK(-EIO == ceph::salad::domain::rgw::admit_request_rate(state, observed));
}

TEST_CASE_METHOD(NativeRequest, "an enabled native policy still admits and charges its own level",
                 "[rgw][native-request][rate-limit]")
{
  enum struct level { user, account, bucket };
  const auto source = GENERATE(level::user, level::account, level::bucket);
  req_state state {&context, env, &client.environment, 17};
  state.info.method = "PUT";
  state.ratelimit_data = limiter.get_active();
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.salad_native_bucket->bucket.marker = "limited-bucket";
  RGWRateLimitInfo policy;
  policy.enabled = true;
  policy.max_write_ops = 1;
  if (level::user == source) {
    encode(policy, observed.attrs[RGW_ATTR_RATELIMIT]);
  }
  if (level::account == source) {
    observed.account.emplace().id = "RGW12345678901234567";
    encode(policy, observed.account_attrs[RGW_ATTR_RATELIMIT]);
  }
  if (level::bucket == source) {
    encode(policy, state.bucket_attrs[RGW_ATTR_RATELIMIT]);
  }

  REQUIRE(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  CHECK(-ERR_RATE_LIMITED == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  CHECK(0 < state.ratelimit_retry_after);
}

TEST_CASE_METHOD(NativeRequest, "native notification snapshots preserve metadata string boundaries",
                 "[rgw][native-request][notification]")
{
  prepare_bucket_mutation();
  const auto& [bytes, expected] = GENERATE(
    (std::pair {std::string {}, std::string {}}),
    (std::pair {std::string {"plain"}, std::string {"plain"}}),
    (std::pair {std::string {"value\0", 6}, std::string {"value"}}),
    (std::pair {std::string {"before\0after", 12}, std::string {"before"}}),
    (std::pair {std::string {"\0after", 6}, std::string {}}),
    (std::pair {std::string(256, 'm') + '\0', std::string(256, 'm')}));
  const auto split = bytes.size() / 2;
  rgw::sal::Attrs attrs;
  auto& encoded = attrs[RGW_ATTR_META_PREFIX "review"];
  encoded.append(buffer::copy(bytes.data(), split));
  encoded.append(buffer::copy(bytes.data() + split, bytes.size() - split));
  if (bytes.size() > 1) {
    REQUIRE(2 == encoded.get_num_buffers());
  }
  attrs[RGW_ATTR_ETAG].append("unrelated");
  RGWObjTags tags;
  tags.add_tag("color", "green");
  encode(tags, attrs[RGW_ATTR_TAGS]);
  req_state state {&context, env, &client.environment, 17};
  const rgw_obj_key object {"object"};
  rgw::notify::reservation_t reservation {
    state, *backend, bucket_resources.bucket, bucket_resources.bucket_attrs,
    object, attrs, "owner", "tenant", "request", null_yield
  };

  REQUIRE(reservation.topics.empty());
  REQUIRE(1 == reservation.x_meta_map.size());
  CHECK(expected == reservation.x_meta_map.at("x-amz-meta-review"));
  CHECK(tags.get_tags() == reservation.attribute_tags);
  CHECK(reservation.metadata_fetched_from_attributes);
  CHECK(reservation.tags_fetched_from_attributes);

  attrs.clear();
  attrs[RGW_ATTR_META_PREFIX "replacement"].append("updated");
  rgw::notify::capture_object_attributes(reservation, attrs);
  REQUIRE(1 == reservation.x_meta_map.size());
  CHECK("updated" == reservation.x_meta_map.at("x-amz-meta-replacement"));
  CHECK(reservation.attribute_tags.empty());
}

TEST_CASE_METHOD(NativeRequest, "native account limits reuse observed attributes",
                 "[rgw][native-request][rate-limit]")
{
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  RGWRateLimitInfo account_limit;
  account_limit.enabled = true;
  account_limit.max_read_ops = 1;
  encode(account_limit, observed.account_attrs[RGW_ATTR_RATELIMIT]);
  RGWRequest request {17};
  req_state state {&context, env, &client.environment, request.id};
  state.ratelimit_data = limiter.get_active();
  state.info.method = "GET";
  REQUIRE(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  observed.info.user_id.id = "another-user";
  CHECK(-ERR_RATE_LIMITED == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  CHECK(0 < state.ratelimit_retry_after);
  CHECK(0 == user_reads);
  CHECK(0 == bucket_reads);
}

TEST_CASE_METHOD(NativeRequest, "native user rejection refunds the account token",
                 "[rgw][native-request][rate-limit]")
{
  limits.enabled = true;
  limits.max_read_ops = 1;
  RGWRequest request {17};
  req_state state {&context, env, &client.environment, request.id};
  state.ratelimit_data = limiter.get_active();
  state.info.method = "GET";
  REQUIRE(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  observed.account.emplace();
  observed.account->id = "RGW12345678901234567";
  encode(limits, observed.account_attrs[RGW_ATTR_RATELIMIT]);
  REQUIRE(-ERR_RATE_LIMITED ==
    ceph::salad::domain::rgw::admit_request_rate(state, observed));
  observed.info.user_id.id = "another-user";
  CHECK(0 == ceph::salad::domain::rgw::admit_request_rate(state, observed));
}

TEST_CASE_METHOD(NativeRequest, "native account limits reject malformed observed policy",
                 "[rgw][native-request][rate-limit]")
{
  observed.account.emplace();
  observed.account_attrs[RGW_ATTR_RATELIMIT].append("bad");
  RGWRequest request {17};
  req_state state {&context, env, &client.environment, request.id};
  state.ratelimit_data = limiter.get_active();
  state.info.method = "GET";
  CHECK(-EIO == ceph::salad::domain::rgw::admit_request_rate(state, observed));
  CHECK(0 == user_reads);
}

TEST_CASE("vector and SALAD enrollment flags remain independent on the wire", "[rgw][native-request]")
{
  static_assert(0 == (BUCKET_VECTOR & BUCKET_SALAD_CATALOG_ENROLLED));
  RGWBucketInfo bucket;
  bucket.flags = GENERATE(int(BUCKET_VECTOR), int(BUCKET_SALAD_CATALOG_ENROLLED),
    BUCKET_VECTOR | BUCKET_SALAD_CATALOG_ENROLLED);
  bufferlist encoded;
  encode(bucket, encoded);
  RGWBucketInfo decoded;
  auto cursor = encoded.cbegin();
  decode(decoded, cursor);
  CHECK(bucket.is_vector() == decoded.is_vector());
  CHECK(bucket.salad_catalog_enrolled() == decoded.salad_catalog_enrolled());
}

TEST_CASE_METHOD(NativeRequest, "native bucket rejection refunds the admitted user token",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  limits.enabled = bucket_limits.enabled = true;
  limits.max_read_ops = limits.max_list_ops = 1;
  bucket_limits.max_read_ops = bucket_limits.max_list_ops = 1;
  bucket_resources.bucket.bucket.marker = "shared";
  sign("list-type=2", true, "/bucket");
  CHECK(-ERR_METHOD_NOT_ALLOWED == run());

  observed.info.user_id.id = "other";
  bucket_resources.bucket.owner = observed.info.user_id;
  client.body.clear();
  client.headers.clear();
  client.completions = 0;
  sign("list-type=2", true, "/bucket");
  CHECK(-ERR_RATE_LIMITED == run());
  CHECK(503 == client.status);

  bucket_resources.bucket.bucket.marker = "different";
  client.body.clear();
  client.headers.clear();
  client.completions = 0;
  CHECK(-ERR_METHOD_NOT_ALLOWED == run());
  CHECK(405 == client.status);
}

TEST_CASE_METHOD(NativeRequest, "native catalog binding failure cannot fall back through SAL",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  bucket_resources.bucket.layout.current_index.layout.type = rgw::BucketIndexType::Normal;
  REQUIRE_FALSE(env.salad_catalog_bindings);
  sign("list-type=2", true, "/bucket");
  CHECK(-EAGAIN == run());
  CHECK(1 == bucket_reads);
  CHECK(0 == pages);
}

TEST_CASE_METHOD(NativeRequest, "native listing rejects corrupt required IAM resource tags",
                 "[rgw][native-request][object-listing]")
{
  prepare_object_listing();
  observed.info.admin = GENERATE(false, true);
  bucket_resources.bucket_attrs[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",)"
    R"("Action":"s3:ListBucket","Resource":"*","Condition":{"StringEquals":)"
    R"({"s3:ResourceTag/x":"y"}}}]})");
  bucket_resources.bucket_attrs[RGW_ATTR_TAGS] = {};
  sign("list-type=2", true, "/bucket");
  CHECK(-EIO == run());
  CHECK(500 == client.status);
}

namespace {

struct QuotaOperation final : RGWOp
{
  uint32_t mask = RGW_OP_TYPE_WRITE;

public:
  using RGWOp::init_quota;
  using RGWOp::quota;

  int verify_permission(optional_yield) override { return 0; }
  void execute(optional_yield) override {}
  const char *name() const override { return "quota-test"; }
  uint32_t op_mask() override { return mask; }
};

RGWQuotaInfo quota_info(const bool enabled, const int64_t size)
{
  RGWQuotaInfo info;
  info.enabled = enabled;
  info.max_size = size;
  info.max_objects = size + 1;
  info.check_on_raw = 0 == size % 3;

  return info;
}

auto quota_values(const RGWQuotaInfo& info)
{
  return std::tuple {info.enabled, info.max_size, info.max_objects, info.check_on_raw};
}

struct PutInitialization final : RGWPutObj_ObjStore_S3
{
  using RGWOp::quota;
  using RGWPutObj::if_match;
  using RGWPutObj::if_nomatch;
  using RGWPutObj::native_write;
  using RGWPutObj::obj_tags;
  using RGWPutObj::policy;
  using RGWPutObj::supplied_md5_b64;
};

struct NativePutInitialization : NativeRequest
{
  req_state state {&context, env, &client.environment, 17};

  RGWPeriod period;

  PutInitialization operation;

  unsigned route_checks = 0;
  unsigned default_reads = 0;

  bool route_supported = true;

public:
  NativePutInitialization()
  {
    prepare_bucket_mutation();
    backend->set_context(&context);
    observed.info.op_mask = RGW_OP_TYPE_MODIFY;
    observed.info.quota = {quota_info(true, 20), quota_info(true, 30)};
    state.dialect = "s3";
    state.op_type = RGW_OP_PUT_OBJ;
    state.length = "32";
    state.content_length = 32;
    state.object_key = rgw_obj_key {"object"};
    state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
    state.owner = state.auth.identity->get_aclowner();
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>(bucket_resources.bucket);
    state.bucket_owner = state.owner;
    state.salad_native_bucket->owner = state.owner.id;
    period.get_config().quota = {quota_info(true, 10), quota_info(true, 12)};
    quota_periods[zone.get()] = [this]() -> const RGWPeriod& {
      ++default_reads;
      return period;
    };
    write_routes[backend.get()] = [this](
      const rgw::salad::integration::object_write_route_features features) {
      ++route_checks;
      return route_supported && rgw::salad::integration::supports_object_write_route(features);
    };
  }

  ~NativePutInitialization()
  {
    quota_periods.erase(zone.get());
  }

};

} // anonymous namespace

TEST_CASE_METHOD(NativeRequest, "native quota preparation preserves exact owners errors and precedence",
                 "[rgw][native-request][quota-preparation]")
{
  prepare_bucket_mutation();
  backend->set_context(&context);
  enum struct owner_source { user, other_tenant, other_namespace, account, other_account };
  using enum owner_source;

  const auto source = GENERATE(user, other_tenant, other_namespace, account, other_account);
  const auto error = GENERATE(0, -EIO);
  const auto user_enabled = GENERATE(false, true);
  const auto owner_bucket_enabled = GENERATE(false, true);
  const auto bucket_enabled = GENERATE(false, true);
  const auto defaults_enabled = GENERATE(false, true);
  observed.info.op_mask = RGW_OP_TYPE_MODIFY;
  observed.info.quota = {quota_info(user_enabled, 20), quota_info(owner_bucket_enabled, 30)};
  observed.account.emplace().id = "RGW12345678901234567";
  observed.account->quota = quota_info(user_enabled, 40);
  observed.account->bucket_quota = quota_info(owner_bucket_enabled, 50);

  RGWUserInfo foreign_user = observed.info;
  foreign_user.user_id.tenant = "other-tenant";
  if (other_namespace == source) {
    foreign_user.user_id = observed.info.user_id;
    foreign_user.user_id.ns = "other-namespace";
  }
  foreign_user.quota = {quota_info(user_enabled, 60), quota_info(owner_bucket_enabled, 70)};
  RGWAccountInfo foreign_account = *observed.account;
  foreign_account.id = "RGW12345678901234568";
  foreign_account.quota = quota_info(user_enabled, 80);
  foreign_account.bucket_quota = quota_info(owner_bucket_enabled, 90);

  RGWZoneParams params;
  observed_zone_params[zone.get()] = &params;
  RGWPeriod period;
  period.get_config().quota = {quota_info(defaults_enabled, 10), quota_info(defaults_enabled, 12)};
  RGWUserCtl users {zone.get(), nullptr};
  RGWSI_SysObj sysobj {&context};
  backend->ctl.user = &users;
  backend->svc.sysobj = &sysobj;
  unsigned owner_user_reads = 0;
  unsigned owner_account_reads = 0;
  unsigned default_reads = 0;
  quota_periods[zone.get()] = [&]() -> const RGWPeriod& { ++default_reads; return period; };
  quota_users[&users] = [&](const rgw_user& id, RGWUserInfo& info) {
    ++owner_user_reads;
    CHECK(id == foreign_user.user_id);
    info = foreign_user;
    return error;
  };
  quota_accounts[&sysobj] = [&](const std::string_view id, RGWAccountInfo& info) {
    ++owner_account_reads;
    CHECK(id == foreign_account.id);
    info = foreign_account;
    return error;
  };
  const auto cleanup = make_scope_guard([&] {
    quota_periods.erase(zone.get());
    observed_zone_params.erase(zone.get());
    quota_users.erase(&users);
    quota_accounts.erase(&sysobj);
    backend->ctl.user = nullptr;
    backend->svc.sysobj = nullptr;
  });

  req_state state {&context, env, &client.environment, 17};
  state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>(bucket_resources.bucket);
  state.salad_native_bucket->quota = quota_info(bucket_enabled, 100);
  const rgw_owner owner = account == source ? rgw_owner {observed.account->id}
    : other_account == source ? rgw_owner {foreign_account.id}
    : user == source ? rgw_owner {observed.info.user_id} : rgw_owner {foreign_user.user_id};
  state.bucket_owner.id = owner;
  state.salad_native_bucket->owner = owner;
  QuotaOperation operation;
  operation.init(nullptr, &state, nullptr);

  const auto matched = user == source || account == source;
  const auto result = operation.init_quota();
  CHECK((matched ? 0 : error) == result);
  CHECK((other_tenant == source || other_namespace == source ? 1 : 0) == owner_user_reads);
  CHECK((other_account == source ? 1 : 0) == owner_account_reads);
  CHECK((0 <= result ? 1 : 0) == default_reads);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  if (result < 0) {
    CHECK_FALSE(operation.quota.user_quota.enabled);
    CHECK_FALSE(operation.quota.bucket_quota.enabled);
    return;
  }

  const RGWQuota owner_quota = user == source ? observed.info.quota
    : account == source ? RGWQuota {observed.account->quota, observed.account->bucket_quota}
    : other_account == source ? RGWQuota {foreign_account.quota, foreign_account.bucket_quota}
    : foreign_user.quota;
  const auto& expected_user = user_enabled
    ? owner_quota.user_quota : period.get_config().quota.user_quota;
  const auto& expected_bucket = bucket_enabled ? state.salad_native_bucket->quota
    : owner_bucket_enabled ? owner_quota.bucket_quota : period.get_config().quota.bucket_quota;
  CHECK(quota_values(expected_user) == quota_values(operation.quota.user_quota));
  CHECK(quota_values(expected_bucket) == quota_values(operation.quota.bucket_quota));
}

TEST_CASE_METHOD(NativeRequest, "quota preparation borrows the applied provider user before local facts",
                 "[rgw][native-request][quota-preparation]")
{
  struct Driver final : rgw::sal::FilterDriver
  {
    RGWQuota defaults {quota_info(true, 10), quota_info(true, 12)};

    unsigned reads = 0;

    bool unchanged = false;

  public:
    Driver()
      : FilterDriver(nullptr)
    {}

  public:
    void get_quota(RGWQuota& quotas) override
    {
      ++reads;
      if (unchanged) {
        return;
      }

      quotas = defaults;
    }

  } driver;
  const auto account_owner = GENERATE(false, true);
  const auto unchanged = GENERATE(false, true);
  driver.unchanged = unchanged;
  observed.info.quota = {quota_info(true, 20), quota_info(true, 30)};
  observed.info.op_mask = 0;
  observed.account.emplace().id = "RGW12345678901234567";
  observed.account->quota = quota_info(true, 40);
  observed.account->bucket_quota = quota_info(true, 50);

  RGWUserInfo applied = observed.info;
  applied.op_mask = RGW_OP_TYPE_MODIFY;
  applied.quota = {quota_info(!unchanged, 60), quota_info(!unchanged, 70)};
  observed.account->quota.enabled = !unchanged;
  observed.account->bucket_quota.enabled = !unchanged;
  req_state state {&context, env, &client.environment, 17};
  state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  state.user = std::make_unique<rgw::sal::RadosUser>(nullptr, applied);
  state.bucket_owner.id = account_owner ? rgw_owner {observed.account->id} : rgw_owner {applied.user_id};
  RGWBucketInfo bucket;
  bucket.owner = state.bucket_owner.id;
  state.bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, bucket);
  state.salad_account_attrs = &observed.account_attrs;
  QuotaOperation operation;
  operation.init(&driver, &state, nullptr);
  const RGWQuota initial {quota_info(true, 100), quota_info(true, 110)};
  operation.quota = initial;

  CHECK(0 == operation.init_quota());
  CHECK(1 == driver.reads);
  const RGWQuota expected = unchanged ? initial : account_owner
    ? RGWQuota {observed.account->quota, observed.account->bucket_quota} : applied.quota;
  CHECK(quota_values(expected.user_quota) == quota_values(operation.quota.user_quota));
  CHECK(quota_values(expected.bucket_quota) == quota_values(operation.quota.bucket_quota));
}

TEST_CASE_METHOD(NativeRequest, "quota preparation skips unneeded admission without a provider",
                 "[rgw][native-request][quota-preparation]")
{
  req_state state {&context, env, &client.environment, 17};
  QuotaOperation operation;
  operation.init(nullptr, &state, nullptr);
  SECTION("System request") { state.system_request = true; }
  SECTION("No bucket") {
    state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  }
  SECTION("User cannot modify") {
    observed.info.op_mask = RGW_OP_TYPE_READ;
    state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  }
  SECTION("Observed read") {
    operation.mask = RGW_OP_TYPE_READ;
    operation.accept_salad_metadata_status(rgw::salad::integration::rgw_object_metadata_status::found);
  }
  CHECK(0 == operation.init_quota());
  CHECK_FALSE(operation.quota.user_quota.enabled);
  CHECK_FALSE(operation.quota.bucket_quota.enabled);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
}

TEST_CASE_METHOD(NativePutInitialization, "plain native PUT initialization preserves parser and quota policy",
                 "[rgw][native-request][put-initialization]")
{
  struct Handler final : RGWHandler
  {
    bool quotas = true;

    unsigned checks = 0;

  public:
    int read_permissions(RGWOp*, optional_yield) override { return 0; }
    int authorize(const DoutPrefixProvider*, optional_yield) override { return 0; }
    int postauth_init(optional_yield) override { return 0; }
    bool supports_quota() override { ++checks; return quotas; }

  } handler;
  enum struct quota_policy { native, enabled, disabled };
  using enum quota_policy;

  const auto selected = GENERATE(native, enabled, disabled);
  const auto account_owner = GENERATE(false, true);
  handler.quotas = disabled != selected;
  if (account_owner) {
    observed.account.emplace().id = "RGW12345678901234567";
    observed.info.account_id = observed.account->id;
    observed.account->quota = quota_info(true, 40);
    observed.account->bucket_quota = quota_info(true, 50);
    state.owner = state.auth.identity->get_aclowner();
    state.bucket_owner.id = observed.account->id;
    state.salad_native_bucket->owner = observed.account->id;
  }
  client.environment.set("HTTP_IF_MATCH", "\"existing\"");
  client.environment.set("HTTP_IF_NONE_MATCH", "\"other\"");
  client.environment.set("HTTP_CONTENT_MD5", "1B2M2Y8AsgTpgAmY7PhCfg==");
  client.environment.set("HTTP_X_AMZ_TAGGING", "category=plain");
  state.canned_acl = "private";
  operation.init(nullptr, &state, native == selected ? nullptr : &handler);

  CHECK(0 == operation.init_processing(null_yield));
  CHECK(0 == operation.get_ret());
  CHECK(operation.native_write);
  CHECK(1 == route_checks);
  CHECK((native == selected ? 0 : 1) == handler.checks);
  CHECK((disabled == selected ? 0 : 1) == default_reads);
  if (disabled != selected) {
    const RGWQuota expected = account_owner
      ? RGWQuota {observed.account->quota, observed.account->bucket_quota} : observed.info.quota;
    CHECK(quota_values(expected.user_quota) == quota_values(operation.quota.user_quota));
    CHECK(quota_values(expected.bucket_quota) == quota_values(operation.quota.bucket_quota));
  }
  if (disabled == selected) {
    CHECK_FALSE(operation.quota.user_quota.enabled);
    CHECK_FALSE(operation.quota.bucket_quota.enabled);
  }
  CHECK(operation.policy.get_owner().id == state.owner.id);
  CHECK("\"existing\"" == std::string_view {operation.if_match});
  CHECK("\"other\"" == std::string_view {operation.if_nomatch});
  CHECK("1B2M2Y8AsgTpgAmY7PhCfg==" == std::string_view {operation.supplied_md5_b64});
  const RGWObjTags::tag_map_t expected_tags {{"category", "plain"}};
  CHECK(expected_tags == operation.obj_tags.get_tags());
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == client.received);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativePutInitialization, "shared write headers feed native PUT policy without a provider",
                 "[rgw][native-request][put-initialization][put-preparation]")
{
  int expected = 0;
  state.canned_acl = "private";
  state.info.storage_class = "prepared";
  SECTION("Absent headers retain prepared facts") {}
  SECTION("Canned policy and placement headers") {
    client.environment.set("HTTP_X_AMZ_ACL", "bucket-owner-full-control");
    client.environment.set("HTTP_X_AMZ_STORAGE_CLASS", "COLD");
  }
  SECTION("Explicit self grant") {
    state.canned_acl.clear();
    client.environment.set("HTTP_X_AMZ_GRANT_FULL_CONTROL",
      fmt::format("id=\"{}\"", to_string(state.owner.id)));
  }
  SECTION("Mixed grant and canned policy is rejected") {
    client.environment.set("HTTP_X_AMZ_GRANT_READ",
      "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"");
    expected = -ERR_INVALID_REQUEST;
  }
  rgw::salad::integration::prepare_s3_write_headers(state);
  operation.init(nullptr, &state, nullptr);

  CHECK(expected == operation.init_processing(null_yield));
  CHECK((client.environment.exists("HTTP_X_AMZ_STORAGE_CLASS") ? "COLD" : "prepared") ==
    state.info.storage_class);
  if (0 == expected) {
    CHECK(operation.policy.get_owner().id == state.owner.id);
    REQUIRE(1 == operation.policy.get_acl().get_grant_map().size());
    CHECK(RGW_PERM_FULL_CONTROL ==
      operation.policy.get_acl().get_grant_map().begin()->second.get_permission().get_permissions());
  }
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
  CHECK(0 == client.received);
}

TEST_CASE_METHOD(NativePutInitialization, "native PUT initialization rejects parameters and preserves declined observations",
                 "[rgw][native-request][put-initialization]")
{
  int expected = -EINVAL;
  unsigned checks = 0;
  SECTION("Missing length") { state.length = nullptr; expected = -ERR_LENGTH_REQUIRED; }
  SECTION("Blocked public ACL") {
    state.public_access_block.BlockPublicAcls = true;
    state.canned_acl = "public-read";
    expected = -EACCES;
  }
  SECTION("Mixed ACL headers") {
    state.has_acl_header = true;
    state.canned_acl = "private";
    expected = -ERR_INVALID_REQUEST;
  }
  SECTION("Incomplete retention headers") {
    client.environment.set("HTTP_X_AMZ_OBJECT_LOCK_MODE", "GOVERNANCE");
  }
  SECTION("Native backend declines") { route_supported = false; expected = -ENOTSUP; checks = 1; }
  SECTION("Unsupported target") { state.system_request = true; expected = -ENOTSUP; checks = 1; }
  operation.init(nullptr, &state, nullptr);
  const auto *bucket = state.salad_native_bucket.get();

  CHECK(expected == operation.init_processing(null_yield));
  CHECK(checks == route_checks);
  CHECK(0 == default_reads);
  CHECK(bucket == state.salad_native_bucket.get());
  CHECK_FALSE(operation.native_write);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == client.received);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativePutInitialization, "native PUT quota lookup errors are terminal before body consumption",
                 "[rgw][native-request][put-initialization]")
{
  const rgw_user foreign {"other-tenant", observed.info.user_id.id};
  state.bucket_owner.id = foreign;
  state.salad_native_bucket->owner = foreign;
  RGWUserCtl users {zone.get(), nullptr};
  backend->ctl.user = &users;
  unsigned owner_reads = 0;
  quota_users[&users] = [&foreign, &owner_reads](const rgw_user& id, RGWUserInfo&) {
    CHECK(id == foreign);
    ++owner_reads;
    return -EIO;
  };
  const auto cleanup = make_scope_guard([this, &users] {
    quota_users.erase(&users);
    backend->ctl.user = nullptr;
  });
  operation.init(nullptr, &state, nullptr);

  CHECK(-EIO == operation.init_processing(null_yield));
  CHECK(-EIO == operation.get_ret());
  CHECK(operation.native_write);
  CHECK(1 == route_checks);
  CHECK(1 == owner_reads);
  CHECK(0 == default_reads);
  CHECK_FALSE(state.user);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == client.received);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE_METHOD(NativePutInitialization, "data Lua preserves selected source context and stream outcomes",
                 "[rgw][native-request][native-data-lua]")
{
  struct ScriptManager final : rgw::sal::FilterLuaManager
  {
    unsigned& reads;

    std::string key;
    std::string code;

    int error = 0;

  public:
    explicit ScriptManager(unsigned& reads)
      : FilterLuaManager(nullptr),
        reads(reads)
    {}

  public:
    auto get_script_or_bytecode(const DoutPrefixProvider *, optional_yield,
      const std::string& requested) -> std::tuple<rgw::lua::LuaCodeType, int> override
    {
      ++reads;
      CHECK(key == requested);
      return {code, error};
    }

  };
  struct WriteSink final : rgw::DataProcessor
  {
    std::string data;

    std::uint64_t offset = 0;

    unsigned calls = 0;

    int error = 0;

  public:
    int process(buffer::list&& bytes, const std::uint64_t position) override
    {
      ++calls;
      data = bytes.to_str();
      offset = position;
      return error;
    }

  } writer;
  struct ReadSink final : RGWGetObj_Filter
  {
    std::string data;

    unsigned calls = 0;

    int error = 0;

  public:
    int handle_data(buffer::list& bytes, const off_t offset, const off_t length) override
    {
      ++calls;
      data = bytes.to_str().substr(offset, length);
      return error;
    }

  } reader;
  enum struct outcome { script, missing, read_failure, runtime_failure, downstream_failure, binding_unavailable };
  using enum outcome;

  const auto native = GENERATE(false, true);
  const auto data_context = GENERATE(rgw::lua::context::getData, rgw::lua::context::putData);
  const auto selected = GENERATE(script, missing, read_failure, runtime_failure,
    downstream_failure, binding_unavailable);
  const auto native_source = native && binding_unavailable != selected;
  state.bucket_tenant = "tenant";
  lua_package_path = "salad-native-data-20261207";
  if (!native) {
    state.salad_native_bucket.reset();
    RGWUserInfo applied;
    applied.user_id = rgw_user {"provider-tenant", "provider-user"};
    state.user = std::make_unique<rgw::sal::RadosUser>(nullptr, applied);
  }
  if (binding_unavailable == selected) {
    env.native_requests.lua.configure_path = nullptr;
  }
  state.info.x_meta_map["expect-user"] = native ? "owner" : "provider-user";
  state.info.x_meta_map["expect-tenant"] = native ? "tenant" : "provider-tenant";
  state.info.x_meta_map["source"] = native_source ? "native" : "provider";
  const std::string code = runtime_failure == selected ? "error('intentional data hook failure')" : R"(
    assert(Request.User.Id == Request.HTTP.Metadata["expect-user"])
    assert(Request.User.Tenant == Request.HTTP.Metadata["expect-tenant"])
    local native_path = package.path:find("salad-native-data-20261207", 1, true)
    if Request.HTTP.Metadata["source"] == "native" then
      assert(native_path)
    else
      assert(not native_path)
    end
    assert(#Data == 7)
    assert(Offset == 0 or Offset == 7)
    Request.HTTP.Metadata["data-hook"] = "executed"
  )";
  if (missing != selected) {
    lua_scripts[data_context] = code;
  }
  if (read_failure == selected) {
    lua_read_error = -EIO;
  }
  unsigned provider_reads = 0;
  auto manager = std::make_unique<ScriptManager>(provider_reads);
  manager->key = fmt::format("script.{}.tenant", rgw::lua::to_string(data_context));
  manager->code = code;
  manager->error = missing == selected ? -ENOENT : read_failure == selected ? -EIO : 0;
  env.lua.manager = std::move(manager);
  if (native && script == selected) {
    env.lua.manager.reset();
  }
  operation.init(nullptr, &state, nullptr);
  RGWGetObj_ObjStore_S3 get_operation;
  get_operation.init(nullptr, &state, nullptr);
  std::unique_ptr<rgw::sal::DataProcessor> put_filter;
  std::unique_ptr<RGWGetObj_Filter> get_filter;
  const auto result = rgw::lua::context::getData == data_context
    ? get_operation.get_lua_filter(&get_filter, &reader)
    : operation.get_lua_filter(&put_filter, &writer);

  REQUIRE((read_failure == selected ? -EIO : 0) == result);
  CHECK((native_source ? 0 : 1) == provider_reads);
  if (native_source) {
    CHECK((lua_hooks == std::vector {data_context}));
  }
  if (!native_source) {
    CHECK(lua_hooks.empty());
  }
  if (missing == selected || read_failure == selected) {
    CHECK_FALSE(put_filter);
    CHECK_FALSE(get_filter);
    CHECK(0 == lua_configurations);
    CHECK(0 == writer.calls);
    CHECK(0 == reader.calls);
    return;
  }

  writer.error = reader.error = downstream_failure == selected ? -EIO : 0;
  buffer::list bytes;
  bytes.append("payload");
  if (rgw::lua::context::getData == data_context) {
    REQUIRE(get_filter);
    CHECK(reader.error == get_filter->handle_data(bytes, 0, bytes.length()));
    CHECK(1 == reader.calls);
    CHECK("payload" == reader.data);
    CHECK(0 == writer.calls);
  }
  if (rgw::lua::context::putData == data_context) {
    REQUIRE(put_filter);
    CHECK(writer.error == put_filter->process(std::move(bytes), 7));
    CHECK(1 == writer.calls);
    CHECK(7 == writer.offset);
    CHECK("payload" == writer.data);
    CHECK(0 == reader.calls);
  }
  CHECK((native_source ? 1 : 0) == lua_configurations);
  const auto hook = state.info.x_meta_map.find("data-hook");
  if (runtime_failure == selected) {
    CHECK(std::end(state.info.x_meta_map) == hook);
  }
  if (runtime_failure != selected) {
    REQUIRE(std::end(state.info.x_meta_map) != hook);
    CHECK("executed" == hook->second);
  }
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK(0 == client.received);
  CHECK(0 == bucket_reads);
  CHECK(0 == metadata_reads);
}

TEST_CASE("quota observations apply only to the actual account owner", "[rgw][native-request]")
{
  struct Driver final : rgw::sal::FilterDriver
  {
    RGWAccountInfo loaded;

    unsigned reads = 0;

    int error = 0;

  public:
    Driver()
      : FilterDriver(nullptr)
    {}

  public:
    int load_account_by_id(const DoutPrefixProvider *, optional_yield, std::string_view id,
                           RGWAccountInfo& info, rgw::sal::Attrs&, RGWObjVersionTracker&) override
    {
      ++reads;
      CHECK(loaded.id == id);
      info = loaded;

      return error;
    }

  } driver;

  RGWAccountInfo observed;
  observed.id = "RGW12345678901234567";
  observed.quota.enabled = true;
  observed.quota.max_size = 1;
  observed.quota.max_objects = 7;
  observed.quota.check_on_raw = true;
  observed.bucket_quota.enabled = true;
  observed.bucket_quota.max_size = 2;
  observed.bucket_quota.max_objects = 8;
  driver.loaded = observed;
  driver.loaded.id = "RGW12345678901234568";
  driver.loaded.quota.max_size = 3;
  driver.loaded.bucket_quota.max_size = 4;
  driver.error = GENERATE(0, -EIO);
  const auto source = GENERATE(0, 1, 2);
  const auto& owner = 0 == source ? observed.id : driver.loaded.id;
  RGWQuota quotas;
  const auto ret = get_owner_quota_info(nullptr, null_yield, &driver, rgw_owner {owner}, quotas,
                                        2 == source ? nullptr : &observed);

  CHECK((0 == source ? 0 : driver.error) == ret);
  CHECK((0 == source ? 0 : 1) == driver.reads);
  if (ret < 0) {
    CHECK_FALSE(quotas.user_quota.enabled);
    CHECK_FALSE(quotas.bucket_quota.enabled);
    return;
  }

  CHECK(quotas.user_quota.enabled);
  CHECK(quotas.bucket_quota.enabled);
  CHECK(quotas.user_quota.check_on_raw);
  CHECK(7 == quotas.user_quota.max_objects);
  CHECK(8 == quotas.bucket_quota.max_objects);
  CHECK((0 == source ? 1 : 3) == quotas.user_quota.max_size);
  CHECK((0 == source ? 2 : 4) == quotas.bucket_quota.max_size);
}

struct RatePolicyDriver final : rgw::sal::FilterDriver
{
  RatePolicyDriver()
    : FilterDriver(nullptr)
  {}

public:
  void get_ratelimit(RGWRateLimitInfo&, RGWRateLimitInfo& user,
                     RGWRateLimitInfo&, RGWRateLimitInfo&) override
  {
    user.enabled = true;
    user.max_read_ops = 1;
  }

};

struct RatePolicyUser final : rgw::sal::FilterUser
{
  rgw_user id {"owner"};

  rgw::sal::Attrs attrs;

public:
  RatePolicyUser()
    : FilterUser(nullptr)
  {}

public:
  const rgw_user& get_id() const override { return id; }
  rgw::sal::Attrs& get_attrs() override { return attrs; }

};

TEST_CASE_METHOD(NativeRequest, "shared request admission preserves policy errors before taking tokens",
                 "[rgw][native-request]")
{
  const auto corrupt_bucket = GENERATE(false, true);
  RatePolicyDriver driver;
  req_state state {&context, env, &client.environment, 1};
  state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  state.op_type = RGW_OP_GET_OBJ;
  state.user = std::make_unique<RatePolicyUser>();
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  if (corrupt_bucket) {
    state.bucket_attrs[RGW_ATTR_RATELIMIT] = {};
  }

  if (!corrupt_bucket) {
    state.user->get_attrs()[RGW_ATTR_RATELIMIT] = {};
  }

  // No limiter is supplied: both decoders must finish before any token access:
  REQUIRE_FALSE(state.ratelimit_data);
  CHECK(-EIO == rate_limit(&driver, &state));
  CHECK(0 == state.ratelimit_retry_after);

  state.system_request = true;
  state.user.reset();
  CHECK(0 == rate_limit(nullptr, &state));
  state.system_request = false;
  state.op_type = RGW_OP_GET_HEALTH_CHECK;
  CHECK(0 == rate_limit(nullptr, &state));
}

TEST_CASE_METHOD(NativeRequest, "shared request admission retains native limiter rejection",
                 "[rgw][native-request]")
{
  RatePolicyDriver driver;
  req_state state {&context, env, &client.environment, 1};
  state.auth.identity = rgw::auth::make_local_identity(observed.info, observed.account, "");
  state.op_type = RGW_OP_GET_OBJ;
  state.user = std::make_unique<RatePolicyUser>();
  state.ratelimit_data = limiter.get_active();
  state.info.method = "GET";
  REQUIRE(0 == rate_limit(&driver, &state));
  CHECK(-ERR_RATE_LIMITED == rate_limit(&driver, &state));
  CHECK(0 < state.ratelimit_retry_after);
}

TEST_CASE_METHOD(NativeRequest, "native counter lookup preserves RGW keys without a SAL user",
                 "[rgw][native-request]")
{
  const auto tenant = GENERATE(std::string {}, std::string {"tenant"});
  const auto native = salad::rgw::lookup_counters("owner", tenant, "bucket", tenant);
  REQUIRE(native.user_counters);
  REQUIRE(native.bucket_counters);

  const auto user_key = tenant.empty()
    ? ceph::perf_counters::key_create("rgw_op_per_user", {{"user", "owner"}})
    : ceph::perf_counters::key_create("rgw_op_per_user", {{"user", "owner"}, {"tenant", tenant}});
  const auto bucket_key = tenant.empty()
    ? ceph::perf_counters::key_create("rgw_op_per_bucket", {{"bucket", "bucket"}})
    : ceph::perf_counters::key_create("rgw_op_per_bucket", {{"bucket", "bucket"}, {"tenant", tenant}});
  CHECK(user_key == native.user_counters->get_name());
  CHECK(bucket_key == native.bucket_counters->get_name());
  CHECK(native.user_counters == rgw::op_counters::get(rgw_user {tenant, "owner"}).user_counters);

  req_state state {&context, env, &client.environment, 1};
  state.bucket_name = "bucket";
  state.bucket_tenant = tenant;
  REQUIRE_FALSE(state.user);
  const auto projected = rgw::op_counters::get(&state);
  CHECK_FALSE(projected.user_counters);
  CHECK(native.bucket_counters == projected.bucket_counters);

  const auto empty = salad::rgw::lookup_counters({}, tenant, {}, tenant);
  CHECK_FALSE(empty.user_counters);
  CHECK_FALSE(empty.bucket_counters);
}

TEST_CASE_METHOD(NativeRequest, "native route token checks observe configuration reload",
                 "[rgw][native-request]")
{
  const auto apis = GENERATE(false, true);
  const auto *key = apis ? "rgw_enable_apis" : "rgw_s3_auth_order";
  REQUIRE(0 == context._conf.set_val(key, apis ? "swift" : "sts"));
  context._conf.apply_changes(nullptr);
  sign();

  {
    RGWRequest request {17};
    rgw::salad::request_user prepared;
    req_state state {&context, env, &client.environment, request.id};
    const auto result = rgw::salad::try_process_request(state, prepared, "", io,
      null_yield, nullptr, nullptr, nullptr, nullptr);
    CHECK_FALSE(result.handled());
    CHECK(0 == user_reads);
  }

  REQUIRE(0 == context._conf.set_val(key, apis ? "swift; s3=admin\t" : "sts, local"));
  context._conf.apply_changes(nullptr);
  CHECK(0 == run());
  CHECK(1 == user_reads);
  CHECK(200 == client.status);
}

TEST_CASE_METHOD(NativeRequest, "unsupported owner serving configurations retain SAL selection before work",
                 "[rgw][native-request]")
{
  const auto unsupported = GENERATE(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
  sign(6 == unsupported ? "rgwx-uid=somebody" : "");
  if (0 == unsupported) {
    env.native_requests = {};
  }
  if (1 == unsupported) {
    REQUIRE(0 == context._conf.set_val("rgw_use_opa_authz", "true"));
  }
  if (2 == unsupported) {
    REQUIRE(0 == context._conf.set_val("rgw_s3_auth_use_keystone", "true"));
  }
  if (3 == unsupported) {
    client.environment.set("REQUEST_URI", "/bucket");
  }
  if (4 == unsupported) {
    env.owner_buckets = nullptr;
  }
  if (5 == unsupported) {
    REQUIRE(0 == context._conf.set_val("rgw_enable_apis", "swift"));
  }
  if (7 == unsupported) {
    client.environment.set("HTTP_ORIGIN", "https://example.test");
  }
  if (8 == unsupported) {
    REQUIRE(0 == context._conf.set_val("rgw_s3_auth_order", "sts"));
  }
  if (9 == unsupported) {
    client.environment.set("HTTP_TRANSFER_ENCODING", "chunked");
  }
  if (10 == unsupported) {
    client.environment.set("HTTP_X_AMZ_COPY_SOURCE", "/bucket/object");
  }
  context._conf.apply_changes(nullptr);
  RGWRequest request {17};
  rgw::salad::request_user prepared;
  req_state state {&context, env, &client.environment, request.id};
  const auto result = rgw::salad::try_process_request(state, prepared, "", io,
    null_yield, nullptr, nullptr, nullptr, nullptr);
  CHECK_FALSE(result.handled());
  CHECK(0 == user_reads);
  CHECK(0 == id_reads);
  CHECK(0 == pages);
  CHECK(0 == client.status);
  CHECK(0 == client.completions);
}

} // anonymous namespace
