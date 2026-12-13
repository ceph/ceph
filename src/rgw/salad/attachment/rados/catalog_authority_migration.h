// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_authority_service.h"
#include "salad/attachment/rados/rados_catalog_transition.h"
#include "salad/attachment/rados/fdb_catalog_catch_up.h"
#include "salad/integration/libfdb_catalog_authority.h"
#include "salad/integration/rados_metadata_capture.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"

#include "common/dout_fmt.h"

#include <chrono>
#include <concepts>
#include <exception>
#include <expected>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>

namespace rgw::salad::attachment {

namespace catalog_authority_migration_detail {

inline void require_rados_success(const int result, const char *operation)
{
  if (result < 0) {
    throw std::system_error {
      std::error_code {-result, std::generic_category()}, operation
    };
  }
}

inline auto require_capture_result(
  std::expected<std::optional<operation::catalog_revision>,
                operation::metadata_capture_failure> result)
  -> std::optional<operation::catalog_revision>
{
  if (result) {
    return std::move(*result);
  }

  if (operation::metadata_capture_failure_kind::cancelled ==
        result.error().kind) {
    throw std::system_error {
      std::make_error_code(std::errc::operation_canceled),
      std::move(result.error().reason)
    };
  }

  throw std::runtime_error {std::move(result.error().reason)};
}

inline void confirm_catalog_binding(
  const auto& binding,
  const DoutPrefixProvider& dpp,
  const optional_yield yield,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  integration::libfdb_catalog_authority& foundationdb,
  const operation::catalog_execution_epoch execution,
  const std::stop_token cancellation)
{
  using binding_type = std::remove_cvref_t<decltype(binding)>;
  using store_type = typename binding_type::store_type;

  if constexpr (std::same_as<
                  store_type, operation::foundationdb_catalog_store>) {
    foundationdb.confirm_active(
      binding.generation, execution, cancellation);

    return;
  }

  require_rados_success(
    confirm_rados_catalog_generation(
      dpp, yield, bucket_index, bucket, execution, binding.generation),
    "confirm authoritative RADOS catalog");
}

inline void disable_catalog_sinks(
  const DoutPrefixProvider& dpp,
  const optional_yield yield,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  integration::libfdb_catalog_authority& foundationdb,
  const operation::catalog_execution_epoch execution,
  const std::stop_token cancellation)
{
  std::exception_ptr failure;

  try {
    require_rados_success(
      disable_rados_catalog(
        dpp, yield, bucket_index, bucket, execution),
      "disable RADOS catalog for quarantine");
  } catch (...) {
    failure = std::current_exception();
  }

  try {
    foundationdb.disable(execution, cancellation);
  } catch (const integration::libfdb_failure::error& error) {
    if (failure && error.details().status.has_unknown_commit()) {
      ldpp_dout_fmt(&dpp, 0, "RADOS catalog disable also failed: {}",
                    integration::libfdb_failure::exception_message(failure));
      throw;
    }

    if (failure) {
      ldpp_dout_fmt(&dpp, 0, "FDB catalog disable also failed: {}", error.what());
    }

    if (!failure) {
      failure = std::current_exception();
    }
  } catch (...) {
    if (failure) {
      ldpp_dout_fmt(&dpp, 0, "FDB catalog disable also failed: {}",
                    integration::libfdb_failure::exception_message(std::current_exception()));
    }

    if (!failure) {
      failure = std::current_exception();
    }
  }

  if (failure) {
    std::rethrow_exception(failure);
  }
}

} // namespace catalog_authority_migration_detail

// This stopped-fleet adapter composes the two backend-local final sinks. The
// administrative attachment owns authority selection and fleet quiescence:
class rados_to_libfdb_catalog_migration final {
  const DoutPrefixProvider& dpp;
  optional_yield yield;
  RGWSI_BucketIndex_RADOS& bucket_index;
  const RGWBucketInfo& bucket;
  integration::rados_metadata_capture& captures;
  integration::libfdb_catalog_authority& foundationdb;

 public:
  using source_type = operation::rados_catalog_store;
  using target_type = operation::foundationdb_catalog_store;

  rados_to_libfdb_catalog_migration(
    const DoutPrefixProvider& dpp,
    optional_yield yield,
    RGWSI_BucketIndex_RADOS& bucket_index,
    const RGWBucketInfo& bucket,
    integration::rados_metadata_capture& captures,
    integration::libfdb_catalog_authority& foundationdb)
    : dpp(dpp),
      yield(yield),
      bucket_index(bucket_index),
      bucket(bucket),
      captures(captures),
      foundationdb(foundationdb)
  {}

  auto copy_target(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
    -> std::optional<operation::catalog_revision>
  {
    return foundationdb.copy_target(
      transition, execution, captures, cancellation);
  }

  auto drain_quiesced_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch,
    std::stop_token cancellation)
    -> std::optional<operation::catalog_revision>
  {
    return catalog_authority_migration_detail::require_capture_result(
      captures.advance_catalog_source_after_quiescence(
        transition, cancellation));
  }

  operation::prepared_catalog_generation prepare_target(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    return foundationdb.prepare_target(
      transition, revision, execution, cancellation);
  }

  void disable_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token)
  {
    catalog_authority_migration_detail::require_rados_success(
      transition_rados_catalog_generation(
        dpp, yield, bucket_index, bucket, execution,
        transition.source_generation.value, std::nullopt),
      "disable authoritative RADOS catalog");
  }

  void disable_sinks(
    const operation::catalog_execution_epoch execution,
    const std::stop_token cancellation)
  {
    catalog_authority_migration_detail::disable_catalog_sinks(
      dpp, yield, bucket_index, bucket, foundationdb,
      execution, cancellation);
  }

  void restore_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token)
  {
    catalog_authority_migration_detail::require_rados_success(
      transition_rados_catalog_generation(
        dpp, yield, bucket_index, bucket, execution,
        std::nullopt, transition.source_generation.value),
      "restore authoritative RADOS catalog");
  }

  void activate_target(
    const operation::catalog_authority_transition& transition,
    const operation::prepared_catalog_generation& prepared,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    foundationdb.activate_target(
      transition, prepared, execution, cancellation);
  }

  void resume(
    const auto& binding,
    operation::catalog_transition_identity,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    catalog_authority_migration_detail::confirm_catalog_binding(
      binding, dpp, yield, bucket_index, bucket, foundationdb,
      execution, cancellation);
  }
};

// The RADOS image maintained alongside FDB is the reverse-copy target. Its
// preparation is accepted only for the revision carried by FDB's active
// receipt:
class libfdb_to_retained_rados_catalog_migration final {
  const DoutPrefixProvider& dpp;
  optional_yield yield;
  RGWSI_BucketIndex_RADOS& bucket_index;
  const RGWBucketInfo& bucket;
  integration::libfdb_catalog_authority& foundationdb;
  integration::rados_metadata_source_lifecycle& lifecycle;
  librados::Rados& cluster;

  void require_converged_source(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_execution_epoch execution,
    const std::stop_token cancellation)
  {
    // Validate the active FDB receipt before modifying its retained RADOS image:
    std::ignore = foundationdb.source_revision(
      transition, execution, cancellation);

    const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds {30};
    auto converged = catch_up_fdb_catalog_bucket(
      foundationdb.database_handle(), foundationdb.source_scope(),
      foundationdb.bucket_identity(),
      {.generation = transition.source_generation}, lifecycle, cluster,
      deadline, cancellation);

    if (!converged) {
      catalog_authority_migration_detail::require_rados_success(
        converged.error(), "converge FDB catalog before RADOS activation");
    }
  }

 public:
  using source_type = operation::foundationdb_catalog_store;
  using target_type = operation::rados_catalog_store;

  libfdb_to_retained_rados_catalog_migration(
    const DoutPrefixProvider& dpp,
    optional_yield yield,
    RGWSI_BucketIndex_RADOS& bucket_index,
    const RGWBucketInfo& bucket,
    integration::libfdb_catalog_authority& foundationdb,
    integration::rados_metadata_source_lifecycle& lifecycle,
    librados::Rados& cluster)
    : dpp(dpp),
      yield(yield),
      bucket_index(bucket_index),
      bucket(bucket),
      foundationdb(foundationdb),
      lifecycle(lifecycle),
      cluster(cluster)
  {}

  auto copy_target(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
    -> std::optional<operation::catalog_revision>
  {
    require_converged_source(transition, execution, cancellation);

    return foundationdb.source_revision(
      transition, execution, cancellation);
  }

  auto drain_quiesced_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
    -> std::optional<operation::catalog_revision>
  {
    require_converged_source(transition, execution, cancellation);

    return foundationdb.source_revision(
      transition, execution, cancellation);
  }

  operation::prepared_catalog_generation prepare_target(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision,
    operation::catalog_execution_epoch execution,
    std::stop_token)
  {
    operation::prepared_catalog_generation prepared {
      .transition = transition.identity,
      .generation = transition.target_generation,
      .source_revision = revision,
      .current_head = true
    };
    operation::validate_prepared_catalog_generation(prepared);
    catalog_authority_migration_detail::require_rados_success(
      prepare_rados_catalog_generation(
        dpp, yield, bucket_index, bucket, execution, prepared),
      "prepare authoritative RADOS catalog");

    return prepared;
  }

  void disable_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    foundationdb.disable_source(transition, execution, cancellation);
  }

  void disable_sinks(
    const operation::catalog_execution_epoch execution,
    const std::stop_token cancellation)
  {
    catalog_authority_migration_detail::disable_catalog_sinks(
      dpp, yield, bucket_index, bucket, foundationdb,
      execution, cancellation);
  }

  void restore_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    foundationdb.restore_source(transition, execution, cancellation);
  }

  void activate_target(
    const operation::catalog_authority_transition& transition,
    const operation::prepared_catalog_generation& prepared,
    operation::catalog_execution_epoch execution,
    std::stop_token)
  {
    operation::validate_prepared_catalog_generation(prepared);

    if (!operation::preparation_matches(prepared, transition)) {
      throw std::invalid_argument {
        "SALad RADOS activation receipt names another transition"
      };
    }

    catalog_authority_migration_detail::require_rados_success(
      transition_rados_catalog_generation(
        dpp, yield, bucket_index, bucket, execution,
        std::nullopt, transition.target_generation.value, prepared),
      "activate authoritative RADOS catalog");
  }

  void resume(
    const auto& binding,
    operation::catalog_transition_identity,
    operation::catalog_execution_epoch execution,
    std::stop_token cancellation)
  {
    catalog_authority_migration_detail::confirm_catalog_binding(
      binding, dpp, yield, bucket_index, bucket, foundationdb,
      execution, cancellation);
  }
};

static_assert(operation::catalog_authority_migration<
              rados_to_libfdb_catalog_migration>);
static_assert(operation::catalog_authority_migration<
              libfdb_to_retained_rados_catalog_migration>);

} // namespace rgw::salad::attachment
