// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/catalog_authority_admin.h"

#include "salad/integration/rados_catalog_authority.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/attachment/rados/catalog_authority_migration.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/integration/libfdb_catalog_authority.h"
#include "salad/integration/libfdb_database.h"
#include "salad/integration/rados_metadata_capture.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"

#include "fdb/interface.h"
#endif

#include "plumbing/rgw_bridge.h"

#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_reshard.h"
#include "driver/rados/rgw_sal_rados.h"
#include "include/rados/librados.hpp"
#include "include/scope_guard.h"
#include "services/svc_bi_rados.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace rgw::salad::attachment {

namespace {

using catalog_status_result = std::expected<catalog_authority_admin_status, int>;

librados::IoCtx open_domain_root(RGWRados& rados)
{
  const auto& pool = rados.svc.zone->get_zone_params().domain_root;
  librados::IoCtx io;
  const auto result = rados.get_rados_handle()->ioctx_create(
    pool.name.c_str(), io);

  if (result < 0) {
    throw std::system_error {
      std::error_code {-result, std::generic_category()},
      "open SALad catalog authority pool"
    };
  }

  io.set_namespace(pool.ns);

  return io;
}

auto authority_storage(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const librados::IoCtx& domain_root)
{
  return integration::rados_catalog_authority_storage {
    dpp, null_yield, domain_root,
    rados.svc.zone->get_zone_params().get_id(),
    plumbing::rgw_bridge::bucket_identity_for(bucket.bucket)
  };
}

#ifdef WITH_RADOSGW_FDB

data::metadata_source_scope metadata_scope(RGWRados& rados)
{
  std::string cluster_fsid;
  const auto result = rados.get_rados_handle()->cluster_fsid(&cluster_fsid);

  if (result < 0) {
    throw std::system_error {
      std::error_code {-result, std::generic_category()},
      "read SALad catalog source cluster identity"
    };
  }

  return {
    .cluster_fsid = std::move(cluster_fsid),
    .zone_id = rados.svc.zone->get_zone_params().get_id()
  };
}

bool target_is_foundationdb(
  const operation::catalog_authority_status& status,
  const bool configured_foundationdb)
{
  if (operation::catalog_authority_phase::stable == status.phase) {
    return configured_foundationdb;
  }

  return operation::catalog_store_name<
    operation::foundationdb_catalog_store>() == status.desired_store;
}

template <typename MigrationT>
operation::catalog_authority_status invoke_admin_action(
  operation::basic_catalog_authority_service<
    integration::rados_catalog_authority_execution>& service,
  MigrationT& migration,
  const catalog_authority_admin_request& request)
{
  switch (request.action) {
  default:
    throw std::invalid_argument {
      "SALad catalog authority action is invalid"
    };
  case catalog_authority_admin_action::advance:
    return service.advance(migration, request.transition);
  case catalog_authority_admin_action::abort:
    return service.abort(migration, request.transition);
  }
}

#endif

void report_admin_error(
  const DoutPrefixProvider& dpp,
  const std::string_view reason)
{
  ldpp_dout(&dpp, 0) << "ERROR: SALad catalog authority: "
                     << reason << dendl;
}

catalog_status_result map_admin_error(
  const DoutPrefixProvider& dpp,
  auto&& operation) noexcept
try
{
  return operation();
}
catch (const std::system_error& error)
{
  report_admin_error(dpp, error.what());

#ifdef WITH_RADOSGW_FDB
  return std::unexpected(integration::libfdb_failure::errno_for(std::current_exception()));
#endif
  return std::unexpected(-error.code().value());
}
catch (const std::invalid_argument& error)
{
  report_admin_error(dpp, error.what());

  return std::unexpected(-EINVAL);
}
catch (const std::logic_error& error)
{
  report_admin_error(dpp, error.what());

  return std::unexpected(-EBUSY);
}
catch (const std::exception& error)
{
  report_admin_error(dpp, error.what());

  return std::unexpected(-EIO);
}
catch (...)
{
  report_admin_error(dpp, "unknown failure");

  return std::unexpected(-EIO);
}

} // namespace

auto inspect_catalog_authority(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket) -> catalog_status_result
{
  return map_admin_error(dpp, [&] {
    auto domain_root = open_domain_root(rados);
    auto storage = authority_storage(dpp, rados, bucket, domain_root);

    return catalog_authority_admin_status {
      .authority = operation::status_for(
        operation::observe_catalog_authority(storage)),
      .bucket_enrolled = bucket.salad_catalog_enrolled()
    };
  });
}

auto manage_catalog_authority(
  const DoutPrefixProvider& dpp,
  rgw::sal::RadosStore& store,
  const RGWBucketInfo& bucket,
  const catalog_authority_admin_request request) -> catalog_status_result
{
#ifndef WITH_RADOSGW_FDB
  return std::unexpected(-ENOTSUP);
#else
  return map_admin_error(dpp, [&]() -> catalog_status_result {
    if (!request.fleet_quiesced || 0 == request.transition.value) {
      throw std::invalid_argument {
        "SALad catalog migration requires a quiesced fleet and nonzero "
        "transition identity"
      };
    }

    auto& rados = *store.getRados();

    integration::initialize_fdb_metadata_runtime(
      rados.ctx()->_conf.get_val<std::string>(
        "rgw_salad_fdb_cluster_file"));
    auto shutdown = make_scope_guard([] {
      integration::shutdown_fdb_metadata_runtime();
      ceph::libfdb::shutdown_libfdb();
    });

    auto database = integration::fdb_metadata_database();

    if (!database) {
      throw std::system_error {
        std::make_error_code(std::errc::resource_unavailable_try_again),
        "SALad FoundationDB runtime is unavailable"
      };
    }

    RGWBucketReshardLock reshard_lock {&store, bucket, true};
    const auto locked = reshard_lock.lock(&dpp);

    if (locked < 0) {
      throw std::system_error {
        std::error_code {-locked, std::generic_category()},
        "freeze SALad catalog topology"
      };
    }

    auto unlock = make_scope_guard([&reshard_lock] {
      reshard_lock.unlock();
    });

    std::unique_ptr<rgw::sal::Bucket> refreshed;
    const auto loaded = store.load_bucket(
      &dpp, bucket.bucket, &refreshed, null_yield);

    if (loaded < 0) {
      throw std::system_error {
        std::error_code {-loaded, std::generic_category()},
        "refresh SALad catalog topology"
      };
    }

    auto& current_bucket = refreshed->get_info();
    if (current_bucket.is_vector() || current_bucket.is_indexless()) {
      return catalog_status_result {std::unexpected(-EOPNOTSUPP)};
    }


    auto domain_root = open_domain_root(rados);
    auto storage = authority_storage(dpp, rados, current_bucket, domain_root);
    auto execution = storage.acquire_execution(std::chrono::seconds {30});

    if (!execution) {
      return catalog_status_result {std::unexpected(execution.error())};
    }

    operation::basic_catalog_authority_service service {*execution};
    const auto identity =
      plumbing::rgw_bridge::bucket_identity_for(current_bucket.bucket);
    integration::libfdb_catalog_authority foundationdb {
      database, metadata_scope(rados), identity
    };
    integration::rados_metadata_source_lifecycle lifecycle {
      *rados.get_rados_handle(),
      rados.svc.zone->get_zone_params().domain_root,
      rados.svc.zone->get_zone_params().get_pool(rados.ctx()),
      rados.svc.zone->get_zone_params().get_id()
    };
    const auto status = service.inspect();
    const auto configured_foundationdb =
      fdb_metadata_switches_for(rados.ctx()->_conf).foundationdb_catalog;
    const auto target_foundationdb = target_is_foundationdb(
      status, configured_foundationdb);
    constexpr auto foundationdb_store = operation::catalog_store_name<
      operation::foundationdb_catalog_store>();
    const auto transition_requested =
      catalog_authority_admin_action::advance == request.action &&
      operation::catalog_authority_phase::stable == status.phase &&
      target_foundationdb != (foundationdb_store == status.effective_store);
    const auto requires_enrollment =
      transition_requested ||
      operation::catalog_authority_phase::stable != status.phase ||
      foundationdb_store == status.effective_store ||
      foundationdb_store == status.desired_store;

    if (requires_enrollment && !current_bucket.salad_catalog_enrolled()) {
      current_bucket.flags |= BUCKET_SALAD_CATALOG_ENROLLED;
      const auto enrolled = refreshed->put_info(
        &dpp, false, ceph::real_clock::now(), null_yield);

      if (enrolled < 0) {
        throw std::system_error {
          std::error_code {-enrolled, std::generic_category()},
          "persist SALad catalog enrollment"
        };
      }
    }

    if (target_foundationdb) {
      const auto switches = fdb_metadata_switches_for(rados.ctx()->_conf);

      if (!fdb_metadata_authoritative_head_enabled(switches)) {
        throw std::system_error {
          std::error_code {ENOTSUP, std::generic_category()},
          "SALad FoundationDB catalog authority requires its durable "
          "native journal, projection host, and authority-bound HEAD reader"
        };
      }

      integration::rados_metadata_capture captures {
        domain_root, *rados.get_rados_handle(), lifecycle, identity
      };
      rados_to_libfdb_catalog_migration migration {
        dpp, null_yield,
        *rados.svc.bi_rados, current_bucket, captures, foundationdb
      };

      return catalog_authority_admin_status {
        .authority = invoke_admin_action(service, migration, request),
        .bucket_enrolled = current_bucket.salad_catalog_enrolled()
      };
    }

    libfdb_to_retained_rados_catalog_migration migration {
      dpp, null_yield,
      *rados.svc.bi_rados, current_bucket, foundationdb, lifecycle,
      *rados.get_rados_handle()
    };

    return catalog_authority_admin_status {
      .authority = invoke_admin_action(service, migration, request),
      .bucket_enrolled = current_bucket.salad_catalog_enrolled()
    };
  });
#endif
}

} // namespace rgw::salad::attachment
