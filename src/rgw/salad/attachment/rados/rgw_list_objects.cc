// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_list_objects.h"
#include "salad/implementation/diagnostics.h"

#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/attachment/rados/catalog_stores.h"
#include "salad/attachment/serve.h"
#include "salad/attachment/yield_stop.h"
#include "salad/integration/rados_object_listing.h"

#include "operation/catalog_binding_cache.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/integration/libfdb_metadata_runtime.h"
#endif

#include "plumbing/rgw_bridge.h"

#include "common/dout_fmt.h"
#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"
#include "rgw_common.h"

#include <cerrno>
#include <chrono>
#include <string>
#include <system_error>
#include <utility>

namespace rgw::salad {

using route_clock = ceph::coarse_mono_clock;

namespace {

auto read_catalog_page(
  const operation::catalog_authority_binding<
    operation::rados_catalog_store> binding,
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  data::object_list_query request,
  const optional_yield y,
  const std::chrono::steady_clock::time_point)
  -> std::expected<operation::object_listing_page, int>
{
  auto source = integration::rados_object_listing_source {
    .dpp = dpp,
    .rados = rados,
    .bucket = bucket,
    .catalog_binding = binding,
    .y = y
  };

  return operation::read_object_listing_page(source, std::move(request));
}

auto read_catalog_page(
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const DoutPrefixProvider&,
  RGWRados& rados,
  const RGWBucketInfo&,
  data::object_list_query request,
  const optional_yield y,
  const std::chrono::steady_clock::time_point deadline)
  -> std::expected<operation::object_listing_page, int>
{
#ifdef WITH_RADOSGW_FDB
  auto database = integration::fdb_metadata_database();

  if (!database) {
    return std::unexpected(-EAGAIN);
  }

  std::string cluster_fsid;
  const auto read_fsid =
    rados.get_rados_handle()->cluster_fsid(&cluster_fsid);

  if (read_fsid < 0) {
    return std::unexpected(read_fsid);
  }

  auto scope = data::metadata_source_scope {
    .cluster_fsid = std::move(cluster_fsid),
    .zone_id = rados.svc.zone->get_zone_params().get_id()
  };
  const attachment::yield_stop_bridge cancellation {y};

  return integration::read_fdb_catalog_object_listing(
    std::move(database), std::move(scope), binding, std::move(request),
    deadline, cancellation.token(), y);
#else
  return std::unexpected(-ENOTSUP);
#endif
}

} // namespace

catalog_listing_session::catalog_listing_session(
  const DoutPrefixProvider& dpp,
  std::shared_ptr<operation::catalog_binding_cache> bindings,
  RGWRados& rados,
  RGWBucketInfo& native_bucket,
  optional_yield y)
  : dpp(dpp),
    bindings(std::move(bindings)),
    rados(rados),
    native_bucket(native_bucket),
    y(std::move(y))
{
}

auto select_catalog_listing(
  const DoutPrefixProvider& dpp,
  const std::optional<std::reference_wrapper<RGWRados>>& rados,
  std::shared_ptr<operation::catalog_binding_cache> bindings,
  RGWBucketInfo& bucket,
  const object_listing_route_features features,
  optional_yield y) noexcept
  -> std::expected<std::optional<catalog_listing_session>, int>
try
{
  const auto request_supported = supports_object_listing_route(features);
  const auto catalog_enrolled = bucket.salad_catalog_enrolled();

  if (!rados || bucket.is_vector()) {
    return std::optional<catalog_listing_session> {};
  }

  if (!catalog_enrolled && !request_supported) {
    return std::optional<catalog_listing_session> {};
  }

  if (catalog_enrolled && !request_supported) {
    // Enrollment is durable, so an unsupported request may use compatibility
    // listing only while RADOS remains authoritative:
    auto selected = attachment::catalog_binding_for_bucket(
      dpp, y, *rados->get().get_rados_handle(), *rados->get().svc.zone,
      bucket);

    if (!selected) {
      return std::unexpected(selected.error());
    }

    if (!*selected) {
      return std::unexpected(-EAGAIN);
    }

    if (!operation::names_catalog_store<operation::rados_catalog_store>(
          **selected)) {
      return std::unexpected(-ENOTSUP);
    }

    return std::optional<catalog_listing_session> {};
  }

  if (!bindings) {
    return std::unexpected(-EAGAIN);
  }

  return std::optional<catalog_listing_session> {
    std::in_place, dpp, std::move(bindings), rados->get(),
    bucket, std::move(y)
  };
}
catch (...)
{
  return std::unexpected(-EIO);
}

std::expected<operation::object_listing_page, int>
catalog_listing_session::read_page(
  const std::string_view prefix,
  const std::string_view delimiter,
  const rgw_obj_key& marker,
  const rgw_obj_key& end_marker,
  const bool list_versions,
  const int max) const noexcept
try
{
  const auto diagnostics = route_diagnostics_enabled(dpp);
  const auto started = diagnostics ? route_clock::now()
                                   : route_clock::time_point {};
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds {5};

  auto selected = attachment::select_catalog_binding_for_bucket(
    dpp, y, *rados.get_rados_handle(), *rados.svc.zone,
    native_bucket, *bindings);

  if (!selected) {
    return std::unexpected(selected.error());
  }

  const auto& binding = *selected;
  auto request = data::object_list_query {
    .bucket = plumbing::rgw_bridge::bucket_identity_for(native_bucket.bucket),
    .prefix = std::string {prefix},
    .delimiter = std::string {delimiter},
    .marker = {
      .name = marker.name,
      .instance = marker.instance,
      .exact_instance = !std::empty(marker.instance)
    },
    .end_marker = {
      .name = end_marker.name,
      .instance = end_marker.instance,
      .exact_instance = !std::empty(end_marker.instance)
    },
    .include_versions = list_versions,
    .limit = static_cast<data::object_count>(max)
  };

  auto selected_backend = std::string_view {};
  auto page = attachment::catalog_stores::dispatch(
    binding.hint.binding,
    [&](auto selected) {
      using store_type = typename decltype(selected)::store_type;
      selected_backend = operation::catalog_store_name<store_type>();

      return read_catalog_page(
        selected, dpp, rados, native_bucket, std::move(request), y,
        deadline);
    });

  if (!page) {
    if (-ESTALE == page.error()) {
      bindings->reject(binding.key, binding.hint);
    }

    return std::unexpected(page.error());
  }

  if (diagnostics) {
    ldpp_dout_fmt(
      &dpp, route_diagnostic_dout_level,
      "SALad ListObjects served: backend={} bucket={} prefix={} "
      "delimiter={} marker={} max={} versions={} rows={} prefixes={} "
      "truncated={} next_marker={} total_us={}",
      selected_backend, page->bucket.name, prefix, delimiter, marker.name,
      max, list_versions, std::size(page->rows),
      std::size(page->common_prefixes), page->truncated,
      page->next_marker.name,
      route_elapsed_us(started, route_clock::now()));
  }

  return page;
}
catch (const std::system_error& error)
{
  ldpp_dout_fmt(&dpp, 5, "SALad ListObjects failed: {}",
                error.what());

  return std::unexpected(-error.code().value());
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad ListObjects failed");

  return std::unexpected(-EIO);
 }

} // namespace rgw::salad
