// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_metadata_route.h"

#include "common/ceph_context.h"
#include "common/ceph_time.h"
#include "common/async/yield_context.h"
#include "common/dout_fmt.h"
#include "common/options.h"
#include "common/perf_counters.h"
#include "include/scope_guard.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/attachment/rados/fdb_object_metadata.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/attachment/rados/rgw_object_metadata.h"
#include "salad/attachment/rados/rgw_object_read_internal.h"
#include "salad/attachment/yield_stop.h"
#include "salad/integration/rados_catalog_guard.h"
#include "salad/integration/rados_object_metadata.h"
#include "model/data.h"
#include "operation/read_source.h"
#include "plumbing/rgw_bridge.h"

#include "rgw_common.h"
#include "rgw_perf_counters.h"

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>

namespace {

namespace attachment = rgw::salad::attachment;
namespace salad_api = rgw::salad;

namespace data = rgw::salad::data;
namespace bridge = rgw::salad::plumbing::rgw_bridge;
namespace integration = rgw::salad::integration;
namespace op = rgw::salad::operation;

using route_clock = ceph::coarse_mono_clock;
using salad_api::route_diagnostic_dout_level;
using salad_api::route_diagnostics_enabled;

salad_api::serve_attempt served_attempt(const int ret = 0) noexcept
{
  return {
    .status = salad_api::serve_status::served,
    .ret = ret
  };
}

salad_api::serve_attempt failed_attempt(const int ret = -EIO) noexcept
{
  return {
    .status = salad_api::serve_status::failed,
    .ret = ret
  };
}

void observe_authoritative_fdb_head_fallback() noexcept
{
  if (nullptr == perfcounter) {
    return;
  }

  perfcounter->inc(l_rgw_salad_fdb_head_fallback);
}

void observe_authoritative_fdb_head_fallback(const int reason) noexcept
{
  observe_authoritative_fdb_head_fallback();

  if (nullptr == perfcounter) {
    return;
  }

  perfcounter->inc(reason);
}

constexpr int fdb_head_failure_counter_for(const int error) noexcept
{
  switch (error) {
  default:
    return l_rgw_salad_fdb_head_source_unavailable;
  case -EINVAL:
    return l_rgw_salad_fdb_head_invalid_request;
  case -ESTALE:
    return l_rgw_salad_fdb_head_authority_mismatch;
  case -EIO:
    return l_rgw_salad_fdb_head_malformed_state;
  case -ECANCELED:
    return l_rgw_salad_fdb_head_cancelled;
  case -ETIMEDOUT:
    return l_rgw_salad_fdb_head_timed_out;
  case -ENOTSUP:
    return l_rgw_salad_fdb_head_schema_incompatible;
  }
}

salad_api::serve_attempt complete_object_metadata_route(
  op::metadata_result<integration::rgw_object_metadata_result> route,
  integration::rgw_object_metadata_result& result)
{
  if (!route.found()) {
    result = {
      .status = op::object_metadata_status::delete_marker == route.status
        ? integration::rgw_object_metadata_status::delete_marker
        : integration::rgw_object_metadata_status::missing
    };

    return served_attempt(integration::rgw_ret_for(route));
  }

  result = std::move(*route.metadata);

  return served_attempt();
}

std::chrono::steady_clock::time_point object_read_deadline(
  const DoutPrefixProvider& dpp)
{
  const auto timeout = dpp.get_cct()->_conf.get_val<std::uint64_t>(
    "rgw_salad_object_read_timeout_msec");

  if (0 == timeout) {
    return std::chrono::steady_clock::time_point::max();
  }

  const auto now = std::chrono::steady_clock::now();
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::time_point::max() - now).count();

  if (static_cast<std::uint64_t>(remaining) <= timeout) {
    return std::chrono::steady_clock::time_point::max();
  }

  return now + std::chrono::milliseconds {static_cast<std::int64_t>(timeout)};
}

salad_api::serve_attempt try_read_authoritative_fdb_metadata(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& native_bucket,
  op::catalog_binding_cache& bindings,
  const attachment::catalog_binding_selection& selected,
  const op::object_metadata_request& request,
  integration::rgw_object_metadata_result& result,
  const integration::object_metadata_route_features request_features,
  const std::chrono::milliseconds timeout,
  const bool diagnostics,
  const optional_yield y) noexcept
try
{
  auto *const counters = perfcounter;
  const auto started = route_clock::now();

  if (nullptr != counters) {
    counters->inc(l_rgw_salad_fdb_head_attempt);
  }

  const auto record_latency = make_scope_guard([counters, started] {
    if (nullptr != counters) {
      counters->tinc(
        l_rgw_salad_fdb_head_lat, route_clock::now() - started);
    }
  });

  const attachment::yield_stop_bridge cancellation {y};
  const auto needs_read_session = request_features.read_data ||
    request_features.part_number || request_features.object_parts || request_features.write_attribute;
  auto candidate = salad_api::read_authoritative_fdb_object_metadata(
    dpp, rados, bindings, selected, request, needs_read_session, timeout,
    cancellation.token(), y);

  if (!candidate) {
    observe_authoritative_fdb_head_fallback(
      fdb_head_failure_counter_for(candidate.error()));

    if (diagnostics) {
      ldpp_dout_fmt(
        &dpp, route_diagnostic_dout_level,
        "SALad authority-bound FDB metadata failed: error={}",
        candidate.error());
    }

    return failed_attempt(candidate.error());
  }

  if (!*candidate) {
    observe_authoritative_fdb_head_fallback();

    return {};
  }

  // Proven absence is complete for every request shape. A found object may
  // still require native-only data or response fields:
  auto metadata = std::move((**candidate).metadata);
  const auto requires_native_response =
    request_features.requires_native_response ||
    (integration::metadata_purpose::response == request_features.purpose &&
     !std::empty(dpp.get_cct()->_conf->rgw_extended_http_attrs));

  if (requires_native_response && metadata.found()) {
    observe_authoritative_fdb_head_fallback(
      l_rgw_salad_fdb_head_response_rejected);

    return failed_attempt(-ENOTSUP);
  }

  std::optional<integration::rados_object_session> read_session;

  if (needs_read_session && metadata.found()) {
    if (!(**candidate).storage_pool) {
      observe_authoritative_fdb_head_fallback(
        l_rgw_salad_fdb_head_response_rejected);

      return failed_attempt(-EIO);
    }

    read_session.emplace(
      integration::detail::rados_object_session_factory::bind(
        rados, native_bucket, *metadata.metadata,
        std::move(*(**candidate).storage_pool),
        request_features.prefetch_data,
        request_features.part_number,
        object_read_deadline(dpp)));
  }

  auto response = integration::projected_response_for(
    std::move(metadata), request_features.purpose);

  if (!response) {
    observe_authoritative_fdb_head_fallback(
      l_rgw_salad_fdb_head_response_rejected);

    if (diagnostics) {
      ldpp_dout_fmt(
        &dpp, route_diagnostic_dout_level,
        "SALad authoritative FDB metadata rejected: response_fallback={}",
        std::to_underlying(response.error()));
    }

    return failed_attempt(-ENOTSUP);
  }

  const auto attempt = complete_object_metadata_route(
    std::move(*response), result);
  result.source = integration::rgw_object_metadata_source::foundationdb;

  if (result.found() && read_session) {
    result.snapshot = std::move(*read_session);
  }

  if (nullptr != counters) {
    counters->inc(l_rgw_salad_fdb_head_served);
  }

  return attempt;
} catch (const std::exception& error) {
  observe_authoritative_fdb_head_fallback(
    l_rgw_salad_fdb_head_failed);

  if (diagnostics) {
    ldpp_dout_fmt(&dpp, route_diagnostic_dout_level,
                  "SALad authoritative FDB metadata failed: {}",
                  error.what());
  }

  return failed_attempt();
} catch (...) {
  observe_authoritative_fdb_head_fallback(
    l_rgw_salad_fdb_head_failed);

  if (diagnostics) {
    ldpp_dout_fmt(&dpp, route_diagnostic_dout_level,
                  "SALad authoritative FDB metadata failed");
  }

  return failed_attempt();
}

class rados_object_metadata_source final {
  const DoutPrefixProvider& dpp;
  integration::detail::rados_object_read_state& native_read;
  const data::bucket_identity& canonical_bucket;
  bool prefetch_data;
  optional_yield y;
  std::optional<op::catalog_authority_binding<op::rados_catalog_store>>
    catalog_binding;
  std::optional<RGWObjStateManifest&> selected;
  int source_error = 0;
  op::read_source_metrics metrics;

  template <typename ProjectT>
  using projected_metadata_t = std::remove_cvref_t<std::invoke_result_t<
    ProjectT&, RGWObjState&&>>;

  static bool matches(const RGWObjState& state,
                      const data::object_name& object) noexcept
  {
    return state.obj.key.name == object.name &&
           state.obj.key.ns == object.ns;
  }

  static bool matches(const RGWObjState& state,
                      const data::object_identity& object) noexcept
  {
    return state.obj.key.name == object.name &&
           state.obj.key.ns == object.ns &&
           state.obj.key.instance == object.instance;
  }

  template <typename ObjectT, typename ProjectT>
  requires op::owning_metadata_projection<ProjectT, RGWObjState&&>
  auto project_state(RGWObjState& state,
                     const ObjectT& expected,
                     ProjectT&& project) const
  {
    using result_type = projected_metadata_t<ProjectT>;

    if (!matches(state, expected)) {
      return op::metadata_result<result_type> {
        .status = op::object_metadata_status::invalid
      };
    }

    if (state.is_dm) {
      return op::metadata_result<result_type> {
        .status = op::object_metadata_status::delete_marker
      };
    }

    if (!state.exists) {
      return op::metadata_result<result_type> {
        .status = op::object_metadata_status::invalid
      };
    }

    return op::metadata_result<result_type> {
      .status = op::object_metadata_status::found,
      .metadata = std::invoke(project, std::move(state))
    };
  }

 public:
  rados_object_metadata_source(
    const DoutPrefixProvider& dpp,
    integration::detail::rados_object_read_state& state,
    const data::bucket_identity& canonical_bucket,
    const bool prefetch_data,
    const optional_yield y,
    std::optional<op::catalog_authority_binding<op::rados_catalog_store>>
      catalog_binding = std::nullopt)
    : dpp(dpp),
      native_read(state),
      canonical_bucket(canonical_bucket),
      prefetch_data(prefetch_data),
      y(y),
      catalog_binding(std::move(catalog_binding))
  {
  }

  template <typename ProjectT>
  requires op::owning_metadata_projection<ProjectT, RGWObjState&&>
  auto read_current(const data::object_name& object, ProjectT&& project)
  {
    ++metrics.current_lookups;

    const auto state = read_state(true);

    if (!state) {
      if (0 == source_error) {
        ++metrics.current_misses;
      }

      using result_type = projected_metadata_t<ProjectT>;
      return op::metadata_result<result_type> {
        .status = source_error < 0 ? op::object_metadata_status::invalid
                                   : op::object_metadata_status::current_missing
      };
    }

    return project_state(
      *state, object, std::forward<ProjectT>(project));
  }

  template <typename ProjectT>
  requires op::owning_metadata_projection<ProjectT, RGWObjState&&>
  auto read_exact(const data::object_identity& object, ProjectT&& project)
  {
    ++metrics.version_lookups;

    const auto state = read_state(false);

    if (!state) {
      if (0 == source_error) {
        ++metrics.version_misses;
      }

      using result_type = projected_metadata_t<ProjectT>;
      return op::metadata_result<result_type> {
        .status = source_error < 0 ? op::object_metadata_status::invalid
                                   : op::object_metadata_status::version_missing
      };
    }

    return project_state(
      *state, object, std::forward<ProjectT>(project));
  }

  op::object_metadata_result
  read_current(const data::object_name& object)
  {
    return read_current(object, [this](const auto& metadata) {
      return integration::object_metadata_record_for(
        canonical_bucket, metadata, multipart_parts_count());
    });
  }

  op::object_metadata_result
  read_exact(const data::object_identity& object)
  {
    return read_exact(object, [this](const auto& metadata) {
      return integration::object_metadata_record_for(
        canonical_bucket, metadata, multipart_parts_count());
    });
  }

  int error() const noexcept
  {
    return source_error;
  }

  op::read_source_metrics object_metadata_metrics() const noexcept
  {
    return metrics;
  }

  std::optional<std::uint32_t> multipart_parts_count() const
  {
    if (!selected) {
      return std::nullopt;
    }
    if (selected->state.attrset.contains(rgw::multipart::layout_attribute)) {
      return integration::multipart_parts_count_for(selected->state.attrset);
    }
    if (!selected->manifest) {
      return std::nullopt;
    }

    return integration::multipart_parts_count_for(*selected->manifest);
  }

  auto data_fallback_reason()
    -> std::optional<integration::object_metadata_fallback_reason>
  {
    if (!selected) {
      return integration::object_metadata_fallback_reason::unbound_data;
    }

    auto& state = *selected;

    if (state.manifest && state.manifest->is_tier_type_s3()) {
      return integration::object_metadata_fallback_reason::cloud_tier;
    }

    if (!integration::detail::has_bound_head(state)) {
      return integration::object_metadata_fallback_reason::unbound_data;
    }

    return std::nullopt;
  }

 private:
  auto read_state(const bool follow_current)
    -> std::optional<RGWObjState&>
  {
    if (catalog_binding) {
      ++metrics.backend_round_trips;
      const auto guarded = integration::guard_rados_catalog_object(
        dpp, native_read.rados, native_read.bucket, native_read.requested,
        *catalog_binding, y);

      if (!guarded) {
        source_error = guarded.error();
        return std::nullopt;
      }
    }

    ++metrics.backend_round_trips;
    native_read.selected_state.reset();

    RGWObjStateManifest *state = nullptr;
    native_read.context.set_atomic(native_read.requested, true);

    if (prefetch_data) {
      native_read.context.set_prefetch_data(native_read.requested);
    }

    const auto ret = native_read.rados.get_obj_state(
      &dpp, &native_read.context, native_read.bucket,
      native_read.requested, &state,
      follow_current, y);

    if (-ENOENT == ret) {
      if (nullptr == state) {
        selected.reset();

        return std::nullopt;
      }

      selected = *state;
      native_read.selected = state->state.obj;
      native_read.selected_state = *state;
      native_read.context.set_atomic(*native_read.selected, true);

      return state->state.is_dm
        ? std::optional<RGWObjState&> {state->state}
        : std::nullopt;
    }

    if (ret < 0) {
      source_error = ret;
      return std::nullopt;
    }

    if (nullptr == state || !state->state.exists) {
      return std::nullopt;
    }

    selected = *state;
    native_read.selected = state->state.obj;
    native_read.selected_state = *state;
    native_read.context.set_atomic(*native_read.selected, true);

    return state->state;
  }
};

static_assert(op::object_metadata_read_source<rados_object_metadata_source>);

} // namespace

namespace rgw::salad {

bool authoritative_fdb_metadata_enabled(
  const DoutPrefixProvider& dpp) noexcept
try
{
  auto *const cct = dpp.get_cct();

  if (nullptr == cct) {
    return false;
  }

  return attachment::fdb_metadata_authoritative_head_enabled(cct->_conf);
} catch (...) {
  return false;
}

auto select_object_metadata_route(
  const DoutPrefixProvider& dpp,
  const RGWBucketInfo& bucket,
  const integration::object_metadata_route_features request_features,
  const request_route metadata_route) noexcept
  -> std::expected<std::optional<object_metadata_route>, int>
try
{
  // An enrolled bucket must resolve durable authority even when this RGW's
  // local SALAD route is disabled:
  const auto resolve_catalog_authority = bucket.salad_catalog_enrolled() ||
    authoritative_fdb_metadata_enabled(dpp);
  const auto route = request_features.read_data || request_features.part_number
    ? request_route::get_object
    : metadata_route;
  const auto rados = route_enabled(dpp, route);

  const auto unsupported = integration::fallback_reason_for(request_features);

  if ((!resolve_catalog_authority && !rados) ||
      (unsupported && !resolve_catalog_authority)) {
    return std::optional<object_metadata_route> {};
  }

  return std::optional {object_metadata_route {
    .bucket = plumbing::rgw_bridge::bucket_snapshot_for(bucket),
    .resolve_catalog_authority = resolve_catalog_authority,
    .rados = rados
  }};
}
catch (...)
{
  return std::unexpected(-EIO);
}

auto try_read_object_metadata(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  object_metadata_route selection,
  RGWBucketInfo& native_bucket,
  const rgw_obj_key& request_key,
  integration::object_metadata_route_features request_features,
  const std::shared_ptr<operation::catalog_binding_cache>& bindings,
  optional_yield y) noexcept -> integration::rgw_object_metadata_attempt
try {
  integration::rgw_object_metadata_result result;
  const auto diagnostics = route_diagnostics_enabled(dpp);
  const auto request = integration::object_metadata_request_for(
    std::move(selection.bucket.identity), request_key);
  std::optional<attachment::catalog_binding_selection> selected_catalog;

  if (selection.resolve_catalog_authority) {
    if (!bindings || nullptr == rados.get_rados_handle() || !rados.svc.zone) {
      return {.attempt = failed_attempt(-EAGAIN)};
    }

    auto selected = attachment::select_catalog_binding_for_bucket(
      dpp, y, *rados.get_rados_handle(), *rados.svc.zone,
      native_bucket, *bindings);

    if (!selected) {
      return {.attempt = failed_attempt(selected.error())};
    }

    selected_catalog = std::move(*selected);
  }

  // Compatibility paths cannot validate this frozen generation at their storage
  // operation. Once authority resolution is required, unsupported request
  // shapes must fail closed rather than cross an unguarded boundary:
  if (selected_catalog &&
      integration::fallback_reason_for(request_features)) {
    return {.attempt = failed_attempt(-ENOTSUP)};
  }

  // Resolve FDB's durable current-HEAD capability even when this request
  // needs native-only response fields. An authoritative FDB result must fail
  // closed rather than fall through to a different backend:
  if (selection.resolve_catalog_authority &&
      std::holds_alternative<data::object_name>(request.object) &&
      op::names_catalog_store<op::foundationdb_catalog_store>(
        selected_catalog->hint.binding)) {
    const auto timeout = std::chrono::milliseconds {
      dpp.get_cct()->_conf.get_val<std::uint64_t>(
        "rgw_salad_fdb_metadata_read_timeout_msec")
    };
    const auto fdb_attempt = try_read_authoritative_fdb_metadata(
      dpp, rados, native_bucket, *bindings, *selected_catalog,
      request, result, request_features, timeout, diagnostics, y);

    if (fdb_attempt.handled()) {
      if (diagnostics) {
        ldpp_dout_fmt(&dpp, route_diagnostic_dout_level,
                      "SALad authoritative FDB metadata served: bucket={} "
                      "object={} status={}",
                      native_bucket.bucket.name, request_key.name,
                      std::to_underlying(result.status));
      }

      return {
        .attempt = fdb_attempt,
        .result = std::move(result)
      };
    }
  }

  // Once durable authority resolution admits this request, its native RADOS
  // outcome is terminal; a local route switch cannot delegate it to SAL:
  if (!selection.rados && !selection.resolve_catalog_authority) {
    return {};
  }

  // Share the request's canonical bucket with the synchronous native source:
  const auto& canonical_bucket = std::visit(
    [](const auto& object) -> const data::bucket_identity& {
      return object.bucket;
    },
    request.object);
  std::optional<op::catalog_authority_binding<op::rados_catalog_store>>
    rados_binding;

  if (selected_catalog &&
      op::names_catalog_store<op::rados_catalog_store>(
        selected_catalog->hint.binding)) {
    rados_binding = op::bind_catalog_store<op::rados_catalog_store>(
      selected_catalog->hint.binding);
  }

  const auto read_native = [&](
    integration::detail::rados_object_read_state& state) {
    const auto prefetch_complete_data = request_features.prefetch_data &&
                                        !request_features.part_number;
    rados_object_metadata_source source {
      dpp, state, canonical_bucket, prefetch_complete_data, y,
      rados_binding
    };
    // Source inspection completes admission for the selected request shape:
    auto route = integration::try_object_metadata_for(source, request, request_features);

    if (source.error() < 0) {
      if (-ESTALE == source.error() && bindings && selected_catalog) {
        bindings->reject(selected_catalog->key, selected_catalog->hint);
      }

      ldpp_dout_fmt(&dpp, 5,
                    "SALad object-metadata source failed: bucket={} "
                    "object={} ret={}",
                    native_bucket.bucket.name, request_key.name,
                    source.error());
      return failed_attempt(source.error());
    }

    if (!route) {
      if (diagnostics) {
        ldpp_dout_fmt(
          &dpp, route_diagnostic_dout_level,
          "SALad object-metadata serve skipped: bucket={} object={} "
          "fallback={}",
          native_bucket.bucket.name, request_key.name,
          static_cast<unsigned>(std::to_underlying(route.error())));
      }

      return salad_api::serve_attempt {};
    }

    if (request_features.write_attribute && route->found()) {
      const auto& snapshot = state.selected_state->state;

      if (!integration::detail::has_bound_generation(snapshot)) {
        return salad_api::serve_attempt {};
      }
    }

    if (request_features.read_data && route->found()) {
      if (const auto fallback = source.data_fallback_reason()) {
        if (diagnostics) {
          ldpp_dout_fmt(
            &dpp, route_diagnostic_dout_level,
            "SALad object-data serve skipped: bucket={} object={} "
            "fallback={}",
            native_bucket.bucket.name, request_key.name,
            static_cast<unsigned>(std::to_underlying(*fallback)));
        }

        return salad_api::serve_attempt {};
      }
    }

    const auto attempt = complete_object_metadata_route(
      std::move(*route), result);

    if (result.found() && integration::metadata_purpose::response == request_features.purpose) {
      // Projection consumed the native attribute map. Part reads retain the
      // small set of native layout inputs under this same head observation.
      if (result.attrs.contains(rgw::multipart::layout_attribute)) {
        for (const auto name : {rgw::multipart::layout_attribute,
                               RGW_ATTR_CRYPT_MODE, RGW_ATTR_COMPRESSION}) {
          if (const auto value = result.attrs.find(name); std::end(result.attrs) != value) {
            state.selected_state->state.attrset.emplace(name, value->second);
          }
        }
      }
      result.multipart_parts_count = source.multipart_parts_count();
    }

    if (diagnostics) {
      const auto metrics = source.object_metadata_metrics();
      ldpp_dout_fmt(&dpp, route_diagnostic_dout_level,
                    "SALad object-metadata serve: bucket={} object={} "
                    "instance={} size={} attrs={} backend_round_trips={}",
                    native_bucket.bucket.name, request_key.name,
                    result.version_id,
                    result.size, std::size(result.attrs),
                    metrics.backend_round_trips);
    }

    return attempt;
  };

  if (request_features.read_data || request_features.part_number ||
      request_features.object_parts || request_features.write_attribute) {
    auto state = std::make_unique<
      integration::detail::rados_object_read_state>(
        rados, native_bucket, request_key, request_features.prefetch_data,
        request_features.part_number, object_read_deadline(dpp));
    const auto attempt = read_native(*state);

    if (attempt.served() && result.found()) {
      result.snapshot =
        integration::detail::rados_object_session_factory::bind(
          std::move(state));
    }

    return {
      .attempt = attempt,
      .result = std::move(result)
    };
  }

  integration::detail::rados_object_read_state state {
    rados, native_bucket, request_key, false, false,
    std::chrono::steady_clock::time_point::max()
  };

  return {
    .attempt = read_native(state),
    .result = std::move(result)
  };
} catch (const std::exception& e) {
  ldpp_dout_fmt(&dpp, 5, "SALad object-metadata serve failed: {}", e.what());

  return {.attempt = failed_attempt()};
} catch (...) {
  ldpp_dout_fmt(&dpp, 5, "SALad object-metadata serve failed");

  return {.attempt = failed_attempt()};
}

} // namespace rgw::salad
