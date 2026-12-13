// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/libfdb_catalog_listing.h"
#include "salad/integration/libfdb_catalog_head.h"
#include "salad/integration/libfdb_catalog_mutation.h"
#include "salad/integration/libfdb_metadata_runtime.h"

#include "common/dout_fmt.h"
#include "global/global_context.h"

#include <cerrno>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace rgw::salad::integration {

namespace {

auto invoke_fdb_catalog(auto&& operation)
  -> std::expected<decltype(operation()), int>
try
{
  return operation();
}
catch (...)
{
  const auto failure = std::current_exception();
  const auto status = libfdb_failure::errno_for(failure);
  if (g_ceph_context) {
    const NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
    ldpp_dout_fmt(&dpp, 1, "SALAD FoundationDB catalog operation failed: {} (ret={})",
                  libfdb_failure::exception_message(failure), status);
  }
  return std::unexpected(status);
}

operation::catalog_placement_cache placements;

} // namespace

} // namespace rgw::salad::integration

namespace rgw::salad::fdb {

auto placement_for(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation_token,
  const optional_yield y)
  -> std::expected<std::shared_ptr<const operation::catalog_placement>, int>
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected(-ECANCELED);
  }
  if (deadline <= std::chrono::steady_clock::now()) {
    return std::unexpected(-ETIMEDOUT);
  }

  return integration::invoke_fdb_catalog([&] {
    auto placement = integration::placements.find(scope, bucket, binding.generation);
    if (!placement) {
      auto observed = integration::libfdb_catalog_head_source {
        std::move(database), scope, binding,
        {.stop = cancellation_token, .deadline = deadline}, y
      }.placement(bucket);
      placement = integration::placements.remember(
        scope, bucket, binding.generation, std::move(observed));
    }

    return placement;
  });
}

} // namespace rgw::salad::fdb

namespace rgw::salad::integration {

auto admit_fdb_catalog_placement(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  const operation::catalog_placement_view loaded,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y) -> std::expected<void, int>
{
  auto accepted = fdb::placement_for(
    std::move(database), scope, bucket, binding, deadline, cancellation, y);
  if (!accepted) {
    return std::unexpected(accepted.error());
  }
  if (!(*accepted)->accepts(loaded)) {
    return std::unexpected(-ESTALE);
  }

  return {};
}

auto read_fdb_catalog_object_listing(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  data::object_list_query request,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y)
  -> std::expected<operation::object_listing_page, int>
{
  const libfdb_transaction_detail::control control {
    .stop = cancellation,
    .deadline = deadline
  };

  return invoke_fdb_catalog([&] {
    auto result = libfdb_catalog_listing_source {
      std::move(database), std::move(scope), binding, control, y
    }.read_page(std::move(request));

    if (deadline <= std::chrono::steady_clock::now()) {
      throw std::system_error {
        std::make_error_code(std::errc::timed_out),
        "SALad catalog listing deadline expired"
      };
    }

    return result;
  });
}

auto apply_fdb_catalog_mutation(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& partition,
  const std::span<const operation::metadata_capture_event_record> events,
  const operation::metadata_source_event_position target,
  const std::string_view token,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y)
  -> std::expected<operation::catalog_mutation_progress, int>
{
  const libfdb_transaction_detail::control control {
    .stop = cancellation,
    .deadline = deadline
  };

  return invoke_fdb_catalog([&] {
    using mutation = libfdb_catalog_mutation_sink;

    return mutation {
      std::move(database), std::move(scope), std::move(bucket), binding, control, y
    }.apply<mutation::replay_authority::active_generation>(partition, events, target, token);
  });
}

auto observe_fdb_catalog_mutation(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& partition,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y)
  -> std::expected<operation::catalog_mutation_progress, int>
{
  const libfdb_transaction_detail::control control {
    .stop = cancellation,
    .deadline = deadline
  };

  return invoke_fdb_catalog([&] {
    return libfdb_catalog_mutation_sink {
      std::move(database), std::move(scope), std::move(bucket), binding, control, y
    }.observe(partition);
  });
}

} // namespace rgw::salad::integration
