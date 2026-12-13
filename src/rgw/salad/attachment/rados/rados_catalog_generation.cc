// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/implementation/diagnostics.h"
#include "salad/attachment/rados/catalog_stores.h"
#include "salad/attachment/fdb_metadata_config.h"

#include "salad/integration/rados_catalog_authority.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"
#include "salad/attachment/yield_stop.h"

#include "keyspace/catalog_authority.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/integration/libfdb_metadata_runtime.h"
#endif

#include "plumbing/rgw_bridge.h"

#include "rgw_common.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_zone.h"
#include "common/dout_fmt.h"
#include "include/rados/librados.hpp"
#include "services/svc_zone.h"

#include <cerrno>
#include <chrono>
#include <system_error>

namespace rgw::salad::attachment {

namespace datum = ceph::salad::datum;

namespace {

auto validate_catalog_binding(
  const DoutPrefixProvider& dpp,
  const operation::catalog_operation_binding& binding) -> std::expected<void, int>
{
  if (!catalog_stores::contains(binding.store)) {
    return std::unexpected(-ENOTSUP);
  }

  const auto foundationdb = operation::names_catalog_store<
    operation::foundationdb_catalog_store>(binding);

  if (foundationdb && !fdb_metadata_projection_enabled(dpp.get_cct()->_conf)) {
    return std::unexpected(-ENOTSUP);
  }

#ifndef WITH_RADOSGW_FDB
  if (foundationdb) {
    return std::unexpected(-ENOTSUP);
  }
#else
  if (foundationdb && !integration::fdb_metadata_database()) {
    return std::unexpected(-EAGAIN);
  }
#endif

  return {};
}

auto admit_object_placement(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& cluster,
  const RGWZoneParams& zone,
  const RGWBucketInfo& bucket,
  const data::bucket_identity& identity,
  const operation::catalog_operation_binding& binding,
  rgw_rados_ref *observed_head) -> std::expected<void, int>
{
#ifndef WITH_RADOSGW_FDB
  return std::unexpected(-ENOTSUP);
#else
  const auto placement = rgw::salad::rados::placement_for(bucket, zone);
  if (!placement || placement->index.empty() || (!observed_head && placement->head.empty()) ||
      rgw::BucketIndexType::Normal != bucket.layout.current_index.layout.type) {
    return std::unexpected(-ERR_SERVICE_UNAVAILABLE);
  }

  const auto index_id = cluster.pool_lookup(placement->index.name.c_str());
  const auto head_id = observed_head
    ? observed_head->ioctx.get_id() : cluster.pool_lookup(placement->head.name.c_str());
  if (index_id < 0 || head_id < 0) {
    return std::unexpected(-ERR_SERVICE_UNAVAILABLE);
  }

  std::string cluster_fsid;
  if (const auto ret = cluster.cluster_fsid(&cluster_fsid); ret < 0) {
    return std::unexpected(ret);
  }
  auto database = integration::fdb_metadata_database();
  if (!database) {
    return std::unexpected(-EAGAIN);
  }
  const yield_stop_bridge cancellation {y};
  const auto admitted = integration::admit_fdb_catalog_placement(
    std::move(database), {.cluster_fsid = std::move(cluster_fsid), .zone_id = zone.get_id()},
    identity, operation::bind_catalog_store<operation::foundationdb_catalog_store>(binding),
    {
      .bucket_marker = bucket.bucket.marker,
      .index_generation = bucket.layout.current_index.gen,
      .index = {.kind = data::bucket_index_kind::normal,
                .shards = rgw::num_shards(bucket.layout.current_index)},
      .index_pool = {index_id, placement->index.ns},
      .head_pool = {head_id, observed_head ? observed_head->obj.pool.ns : placement->head.ns}
    },
    std::chrono::steady_clock::now() + std::chrono::seconds {5}, cancellation.token(), y);
  if (!admitted && -ESTALE == admitted.error()) {
    ldpp_dout_fmt(&dpp, 5,
      "SALAD object placement differs from FDB generation: bucket={} generation={}",
      bucket.bucket.name, binding.generation.value);
    return std::unexpected(-ERR_SERVICE_UNAVAILABLE);
  }

  return admitted;
#endif
}

auto observe_catalog_binding_for(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const rgw_bucket& bucket,
  const bool catalog_enrolled,
  const RGWBucketInfo *loaded_bucket = nullptr,
  rgw_rados_ref *observed_head = nullptr)
  -> std::expected<std::optional<operation::catalog_binding_hint>, int>
try
{
  if (!catalog_enrolled) {
    return std::optional<operation::catalog_binding_hint> {};
  }

  const auto identity = plumbing::rgw_bridge::bucket_identity_for(bucket);
  const auto& zone = zone_service.get_zone_params();
  librados::IoCtx domain_root;
  const auto opened = rados.ioctx_create(
    zone.domain_root.name.c_str(), domain_root);

  if (opened < 0) {
    return std::unexpected(opened);
  }

  domain_root.set_namespace(zone.domain_root.ns);

  auto storage = integration::rados_catalog_authority_storage {
    dpp, y, domain_root, zone.get_id(), identity
  };

  const auto authority = operation::observe_catalog_authority(storage);

  if (!authority.enrolled()) {
    return std::optional<operation::catalog_binding_hint> {};
  }

  auto binding = operation::catalog_operation_binding_for(authority.authority);

  if (!binding) {
    const auto error = operation::catalog_binding_failure::quarantined ==
                         binding.error() ? -EIO : -EAGAIN;

    return std::unexpected(error);
  }

  if (auto valid = validate_catalog_binding(dpp, *binding); !valid) {
    return std::unexpected(valid.error());
  }

  if (loaded_bucket &&
      operation::names_catalog_store<operation::foundationdb_catalog_store>(*binding)) {
    if (auto admitted = admit_object_placement(
          dpp, y, rados, zone, *loaded_bucket, identity, *binding, observed_head); !admitted) {
      return std::unexpected(admitted.error());
    }
  }

  return std::optional {operation::catalog_binding_hint {
    .binding = std::move(*binding),
    .authority_version = authority.object_version
  }};
}
catch (const std::system_error& error)
{
  ldpp_dout_fmt(&dpp, 5, "SALad catalog-binding lookup failed: {}",
                error.what());

  return std::unexpected(-error.code().value());
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad catalog-binding lookup failed");

  return std::unexpected(-EIO);
 }

auto rados_catalog_generation_for(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const rgw_bucket& bucket,
  const bool catalog_enrolled)
  -> std::expected<std::optional<std::uint64_t>, int>
{
  auto selected = observe_catalog_binding_for(
    dpp, y, rados, zone_service, bucket, catalog_enrolled);

  if (!selected) {
    return std::unexpected(selected.error());
  }

  if (!*selected) {
    return std::optional<std::uint64_t> {};
  }

  if (!operation::names_catalog_store<operation::rados_catalog_store>(
        (*selected)->binding)) {
    return std::unexpected(-ESTALE);
  }

  return std::optional {(*selected)->binding.generation.value};
}

} // namespace

auto select_catalog_binding_for_bucket(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket,
  operation::catalog_binding_cache& cache)
  -> std::expected<catalog_binding_selection, int>
{
  const auto identity = plumbing::rgw_bridge::bucket_identity_for(
    bucket.bucket);
  const auto& zone = zone_service.get_zone_params();
  auto authority_key = datum::key::take_key(key::catalog_authority_control_object_key(
    zone.get_id(), identity));

  auto hint = cache.find(authority_key);

  // Enrollment turns the synthetic generation-zero route into durable state.
  // Do not let a pre-enrollment cache entry hide its authority record:
  if (hint && (!bucket.salad_catalog_enrolled() || hint->authority_version)) {
    if (auto valid = validate_catalog_binding(dpp, hint->binding); !valid) {
      return std::unexpected(valid.error());
    }

    return catalog_binding_selection {
      .key = std::move(authority_key),
      .hint = std::move(*hint)
    };
  }

  auto selected = observe_catalog_binding_for(
    dpp, y, rados, zone_service, bucket.bucket,
    bucket.salad_catalog_enrolled());

  if (!selected) {
    return std::unexpected(selected.error());
  }

  if (!*selected && !bucket.salad_catalog_enrolled()) {
    selected = std::optional {operation::catalog_binding_hint {
      .binding = {
        .store = operation::catalog_store_id_for<
          operation::rados_catalog_store>(),
        .generation = {}
      }
    }};
  }

  if (!*selected) {
    return std::unexpected(-EAGAIN);
  }

  cache.remember(authority_key, **selected);

  return catalog_binding_selection {
    .key = std::move(authority_key),
    .hint = std::move(**selected)
  };
}

auto catalog_binding_for_bucket(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket)
  -> std::expected<std::optional<operation::catalog_operation_binding>, int>
{
  auto selected = observe_catalog_binding_for(
    dpp, y, rados, zone_service, bucket.bucket,
    bucket.salad_catalog_enrolled());

  if (!selected) {
    return std::unexpected(selected.error());
  }

  if (!*selected) {
    return std::optional<operation::catalog_operation_binding> {};
  }

  return std::optional {std::move((*selected)->binding)};
}

auto catalog_binding_for_object(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  rgw_rados_ref *observed_head)
  -> std::expected<std::optional<operation::catalog_operation_binding>, int>
{
  auto selected = observe_catalog_binding_for(
    dpp, y, rados, zone_service, bucket.bucket, bucket.salad_catalog_enrolled(),
    object.key.ns.empty() ? &bucket : nullptr, observed_head);

  return std::move(selected).transform([](auto hint) {
    return std::move(hint).transform([](auto value) { return std::move(value.binding); });
  });
}

auto rados_catalog_generation_for_bucket(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& bucket)
  -> std::expected<std::optional<std::uint64_t>, int>
{
  return rados_catalog_generation_for(
    dpp, y, rados, zone_service, bucket.bucket,
    bucket.salad_catalog_enrolled());
}

auto rados_catalog_generation_for_bucket(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const rgw_bucket& bucket,
  const bool catalog_enrolled)
  -> std::expected<std::optional<std::uint64_t>, int>
{
  return rados_catalog_generation_for(
    dpp, y, rados, zone_service, bucket, catalog_enrolled);
}

} // namespace rgw::salad::attachment
