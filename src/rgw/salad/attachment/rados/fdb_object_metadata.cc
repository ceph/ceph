// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/fdb_object_metadata.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/attachment/rados/catalog_stores.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/integration/libfdb_catalog_head.h"
#include "salad/integration/libfdb_database.h"

#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"
#include "rgw_zone.h"
#endif

#include <cerrno>
#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <variant>

namespace rgw::salad {

namespace {

namespace op = rgw::salad::operation;

#ifdef WITH_RADOSGW_FDB
namespace integration = rgw::salad::integration;
#endif

} // namespace

auto read_authoritative_fdb_object_metadata(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  op::catalog_binding_cache& bindings,
  const attachment::catalog_binding_selection& selected,
  const op::object_metadata_request& request,
  const bool resolve_data_pool,
  const std::chrono::steady_clock::duration timeout,
  const std::stop_token cancellation,
  const optional_yield y) noexcept
  -> std::expected<std::optional<authoritative_fdb_object_metadata>, int>
try
{
#ifdef WITH_RADOSGW_FDB
  const auto *const object = std::get_if<data::object_name>(&request.object);

  if (nullptr == object || op::metadata_projection_rejection_for(request)) {
    return std::unexpected(-EINVAL);
  }

  if (nullptr == dpp.get_cct() || nullptr == rados.get_rados_handle() ||
      !rados.svc.zone) {
    return std::unexpected(-EAGAIN);
  }

  if (op::names_catalog_store<op::rados_catalog_store>(
        selected.hint.binding)) {
    return std::optional<authoritative_fdb_object_metadata> {};
  }

  if (!op::names_catalog_store<op::foundationdb_catalog_store>(
        selected.hint.binding)) {
    return std::unexpected(-ENOTSUP);
  }

  // Enrollment is durable, so a local configuration change cannot restore
  // RADOS authority. An RGW missing the complete FDB mode must fail closed:
  if (!attachment::fdb_metadata_authoritative_head_enabled(dpp.get_cct()->_conf)) {
    return std::unexpected(-EAGAIN);
  }

  auto database = integration::fdb_metadata_database();

  if (!database) {
    return std::unexpected(-EAGAIN);
  }

  const auto binding = op::bind_catalog_store<op::foundationdb_catalog_store>(
    selected.hint.binding);
  std::string cluster_fsid;
  const auto read_fsid = rados.get_rados_handle()->cluster_fsid(&cluster_fsid);

  if (read_fsid < 0) {
    return std::unexpected(read_fsid);
  }

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  const auto control = integration::libfdb_transaction_detail::control {
    .stop = cancellation,
    .deadline = deadline
  };
  auto result = [&] {
    try {
      return integration::libfdb_catalog_head_source {
        std::move(database),
        {
          .cluster_fsid = std::move(cluster_fsid),
          .zone_id = rados.svc.zone->get_zone_params().get_id()
        },
        binding,
        control, y
      }.read(resolve_data_pool ? integration::data_pool_lookup::required
                               : integration::data_pool_lookup::deferred,
             *object, selected.hint.projection_revision);
    } catch (const std::system_error& error) {
      if (error.code() == std::error_condition {ESTALE, std::generic_category()}) {
        bindings.reject(selected.key, selected.hint);
      }

      throw;
    }
  }();

  if (selected.hint.projection_revision != result.projection_revision) {
    bindings.remember_projection_revision(
      selected.key, selected.hint, std::move(result.projection_revision));
  }

  if (!result.result) {
    return std::optional<authoritative_fdb_object_metadata> {};
  }

  return std::optional {authoritative_fdb_object_metadata {
    .metadata = std::move(*result.result),
    .storage_pool = std::move(result.storage_pool)
  }};
#else
  return std::unexpected(-ENOTSUP);
#endif
}
catch (...)
{
#ifdef WITH_RADOSGW_FDB
  return std::unexpected(integration::libfdb_failure::errno_for(std::current_exception()));
#endif
  return std::unexpected(-EIO);
}

} // namespace rgw::salad
