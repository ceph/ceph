// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_bucket_create.h"
#include "salad/implementation/diagnostics.h"
#include "salad/integration/owner_bucket_pages.h"

#include "rgw_acl.h"
#include "salad/attachment/rados/direct_bucket.h"
#include "operation/direct_bucket.h"
#include "driver/rados/rgw_tools.h"
#include "driver/rados/account.h"
#include "driver/rados/buckets.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <string>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace {

inline constexpr unsigned maximum_bucket_create_retries = 20;

auto owner_buckets_object(RGWRados& rados, const rgw_owner& owner)
{
  return std::visit([&rados](const auto& identity) {
    return rgwrados::buckets::get_owner_buckets_obj(
      *rados.svc.user, *rados.svc.zone, identity);
  }, owner);
}

bool same_bucket_acl(const rados_bucket_attrs& lhs,
                     const rados_bucket_attrs& rhs)
{
  const auto lhs_acl = lhs.find(RGW_ATTR_ACL);
  const auto rhs_acl = rhs.find(RGW_ATTR_ACL);

  if (std::end(lhs) == lhs_acl || std::end(rhs) == rhs_acl) {
    return std::end(lhs) == lhs_acl && std::end(rhs) == rhs_acl;
  }

  RGWAccessControlPolicy lhs_policy;
  RGWAccessControlPolicy rhs_policy;
  auto lhs_input = std::cbegin(lhs_acl->second);
  auto rhs_input = std::cbegin(rhs_acl->second);

  lhs_policy.decode(lhs_input);
  rhs_policy.decode(rhs_input);

  return lhs_policy == rhs_policy;
}

// Compare the immutable properties of a replay or race winner:
bool matches_bucket_creation(
  const RGWBucketInfo& bucket,
  const rados_bucket_attrs& attrs,
  const rados_bucket_create_request& request)
{
  return bucket.zonegroup == request.zonegroup_id &&
         bucket.placement_rule == request.placement_rule &&
         bucket.obj_lock_enabled() == request.object_lock_enabled &&
         same_bucket_acl(attrs, request.attrs) &&
         (!request.index_type ||
          *request.index_type == bucket.layout.current_index.layout.type) &&
         (!request.index_shards ||
          *request.index_shards ==
            bucket.layout.current_index.layout.normal.num_shards);
}

auto create_bound_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_bucket_create_request& request, const optional_yield y)
  -> std::expected<RGWBucketInfo, int>
{
  if (!request.zone_placement || request.object_lock_enabled ||
      (request.index_type && rgw::BucketIndexType::Indexless != *request.index_type) ||
      request.index_shards || request.placement_rule.get_storage_class() != RGW_STORAGE_CLASS_STANDARD ||
      std::ranges::any_of(request.attrs, [](const auto& attr) { return RGW_ATTR_ACL != attr.first; })) {
    return std::unexpected(-ENOTSUP);
  }
  if (!rados.svc.zone || !rados.svc.user || !rados.get_rados_handle()) {
    return std::unexpected(-EIO);
  }
  const auto& zone = *rados.svc.zone;
  if (1 != zone.get_zonegroup().zones.size() || zone.need_to_sync() ||
      !zone.get_current_period().is_single_zonegroup() || request.zonegroup_id != zone.get_zonegroup().id) {
    return std::unexpected(-ENOTSUP);
  }
  const auto reconcile = [&dpp, &rados, &request, y](const attachment::direct_bucket_resources& current)
    -> std::expected<RGWBucketInfo, int> {
    if (current.native.bucket.owner != request.owner ||
        !matches_bucket_creation(current.native.bucket, current.native.bucket_attrs, request)) {
      return std::unexpected(-EEXIST);
    }
    const auto repaired = attachment::enroll_direct_bucket(dpp, rados,
      current.binding, current.native.bucket, current.native.bucket_attrs, y);

    return std::unexpected(repaired ? -ERR_BUCKET_EXISTS : repaired.error().code);
  };
  const auto existing = attachment::find_direct_bucket(dpp, rados, request.bucket, y);
  if (!existing && -ENOENT != existing.error()) { return std::unexpected(existing.error()); }
  if (existing && *existing) { return reconcile(**existing); }
  if (existing) {
    const auto ordinary = resolve_rados_request_resources(dpp, rados, request.bucket, y);
    if (ordinary) {
      return std::unexpected(ordinary->bucket.owner == request.owner &&
        matches_bucket_creation(ordinary->bucket, ordinary->bucket_attrs, request)
          ? -ERR_BUCKET_EXISTS : -EEXIST);
    }
    if (-ENOENT != ordinary.error()) { return std::unexpected(ordinary.error()); }
  }
  const auto& placement = request.zone_placement->get();
  const auto& physical_pool = placement.get_data_pool(request.placement_rule.get_storage_class());
  const auto backend = dpp.get_cct()->_conf.get_val<std::string>("rgw_salad_catalog_store");
  if (!physical_pool.ns.empty() || ("rados" == backend && !placement.index_pool.ns.empty())) {
    return std::unexpected(-ENOTSUP);
  }
  auto& cluster = *rados.get_rados_handle();
  librados::IoCtx physical;
  auto status = rgw_init_ioctx(&dpp, &cluster, physical_pool, physical, true);
  if (status < 0) { return std::unexpected(status); }
  auto metadata_pool = std::int64_t {-1};
  if ("rados" == backend) {
    librados::IoCtx metadata;
    status = rgw_init_ioctx(&dpp, &cluster, placement.index_pool, metadata, true, true);
    if (status < 0) { return std::unexpected(status); }
    metadata_pool = metadata.get_id();
  }
  RGWBucketInfo bucket;
  bucket.bucket = request.bucket;
  rados.create_bucket_id(&bucket.bucket.bucket_id);
  bucket.bucket.marker = bucket.bucket.bucket_id;
  bucket.owner = request.owner;
  bucket.zonegroup = request.zonegroup_id;
  bucket.placement_rule = request.placement_rule;
  bucket.creation_time = ceph::real_clock::now();
  bucket.flags = BUCKET_DATASYNC_DISABLED;
  bucket.has_instance_obj = true;
  bucket.layout.current_index.layout.type = rgw::BucketIndexType::Indexless;
  std::string fsid;
  status = cluster.cluster_fsid(&fsid);
  if (status < 0) { return std::unexpected(status); }
  direct::bucket_binding binding {
    .bucket = {bucket.bucket.tenant, bucket.bucket.name, bucket.bucket.bucket_id},
    .cluster_fsid = std::move(fsid),
    .backend = "rados" == backend ? direct::catalog_backend::rados : direct::catalog_backend::foundationdb,
    .metadata_pool = metadata_pool,
    .storage = {1, physical.get_id(), {}}
  };
  binding.storage.ns = std::string {payload::namespace_prefix} + direct::scope_identity(binding);
  const auto enrolled = attachment::enroll_direct_bucket(dpp, rados, binding, bucket, request.attrs, y);
  if (enrolled) { return bucket; }
  if (-EEXIST != enrolled.error().code) { return std::unexpected(enrolled.error().code); }
  const auto winner = attachment::find_direct_bucket(dpp, rados, request.bucket, y);
  if (winner && *winner) { return reconcile(**winner); }
  if (!winner && -ENOENT != winner.error()) { return std::unexpected(winner.error()); }

  return std::unexpected(-EEXIST);
}

} // namespace

auto read_rados_bucket_creation_constraints(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_owner& owner,
  const std::int32_t user_maximum_buckets,
  const optional_yield y) noexcept
  -> std::expected<rados_bucket_creation_constraints, int>
try
{
  if (std::holds_alternative<rgw_user>(owner)) {
    return rados_bucket_creation_constraints {
      .maximum_buckets = user_maximum_buckets
    };
  }

  const auto& account = std::get<rgw_account_id>(owner);
  RGWAccountInfo info;
  rados_bucket_attrs attrs;
  ceph::real_time mtime;
  RGWObjVersionTracker version;

  const auto ret = rgwrados::account::read(
    &dpp, y, *rados.svc.sysobj, rados.svc.zone->get_zone_params(),
    account, info, attrs, mtime, version);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return rados_bucket_creation_constraints {
    .account_attrs = std::move(attrs),
    .maximum_buckets = info.max_buckets
  };
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto check_rados_bucket_limit(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rgw_owner& owner,
  const std::string_view tenant,
  const std::int32_t maximum_buckets,
  const std::uint64_t chunk_size,
  const optional_yield y) noexcept -> std::expected<void, int>
try
{
  const auto result = check_owner_bucket_limit(
    bind_owner_buckets(rados), &dpp, y, owner, std::string {tenant}, maximum_buckets, chunk_size);

  if (result < 0) {
    return std::unexpected(result);
  }

  return {};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto create_rados_bucket(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_create_request& request,
  const optional_yield y) noexcept
  -> std::expected<RGWBucketInfo, int>
try
{
  if ("direct-s3" == dpp.get_cct()->_conf.get_val<std::string>("rgw_salad_profile")) {
    return create_bound_bucket(dpp, rados, request, y);
  }
  const auto zone_placement = request.zone_placement
    ? &request.zone_placement->get()
    : nullptr;
  auto& cluster = *rados.get_rados_handle();
  const auto owner_object = owner_buckets_object(rados, request.owner);

  for (auto attempt = 0u;
       attempt != maximum_bucket_create_retries;
       ++attempt) {
    auto bucket = RGWBucketInfo {};
    bucket.bucket = request.bucket;

    auto ret = rados.create_bucket(
      &dpp, y, request.bucket, request.owner, request.zonegroup_id,
      request.placement_rule, zone_placement, request.attrs,
      request.object_lock_enabled, {}, {}, {}, request.index_type,
      request.index_shards, nullptr, bucket);

    const auto existed = -EEXIST == ret;

    if (existed) {
      rados_bucket_attrs existing_attrs;
      RGWBucketInfo existing;

      ret = rados.ctl.bucket->read_bucket_instance_info(
        bucket.bucket, &existing, y, &dpp,
        RGWBucketCtl::BucketInstance::GetParams {}
          .set_attrs(&existing_attrs));

      if (-ENOENT == ret) {
        continue;
      }

      if (ret < 0) {
        ldpp_dout_fmt(
          &dpp, 5, "SALad failed to read an existing bucket instance: {}",
          ret);

        return std::unexpected {ret};
      }

      bucket = std::move(existing);

      if (bucket.owner != request.owner) {
        return std::unexpected {-ERR_BUCKET_EXISTS};
      }

      if (!matches_bucket_creation(bucket, existing_attrs, request)) {
        return std::unexpected {-EEXIST};
      }
    }

    if (!existed && ret < 0) {
      ldpp_dout_fmt(&dpp, 5, "SALad failed to create a bucket: {}", ret);

      return std::unexpected {ret};
    }

    ret = rgwrados::buckets::add(
      &dpp, y, cluster, owner_object, bucket.bucket, bucket.creation_time);

    if (ret < 0) {
      // Keep the published instance available for a safe retry. Deleting it
      // here could race with another creator which adopted and linked it:
      ldpp_dout_fmt(
        &dpp, 5, "SALad failed to link a bucket to its owner: {}", ret);

      return std::unexpected {ret};
    }

    RGWBucketEntryPoint entrypoint;
    RGWObjVersionTracker version;

    const auto entrypoint_status = rados.ctl.bucket->read_bucket_entrypoint_info(
      bucket.bucket, &entrypoint, y, &dpp,
      RGWBucketCtl::Bucket::GetParams {}.set_objv_tracker(&version));

    if (entrypoint_status < 0 && -ENOENT != entrypoint_status) {
      ldpp_dout_fmt(
        &dpp, 5, "SALad failed to verify a bucket entrypoint: {}",
        entrypoint_status);

      return std::unexpected {entrypoint_status};
    }

    if (-ENOENT == entrypoint_status || !entrypoint.linked ||
        entrypoint.owner != request.owner ||
        entrypoint.bucket.bucket_id != bucket.bucket.bucket_id) {
      const auto cleanup = rgwrados::buckets::remove(
        &dpp, y, cluster, owner_object, bucket.bucket);

      if (cleanup < 0) {
        ldpp_dout_fmt(
          &dpp, 5, "SALad failed to clean a stale owner link: {}", cleanup);

        return std::unexpected {cleanup};
      }

      continue;
    }

    if (existed) {
      return std::unexpected {-ERR_BUCKET_EXISTS};
    }

    return bucket;
  }

  return std::unexpected {-EAGAIN};
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad bucket creation failed");

  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
