// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/fdb_catalog_catch_up.h"
#include "salad/attachment/rados/catalog_stores.h"
#include "salad/attachment/rados/rgw_catalog_mutation.h"
#include "salad/attachment/yield_stop.h"

#ifdef WITH_RADOSGW_FDB
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "salad/integration/libfdb_metadata_runtime.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"
#include "salad/integration/rgw_metadata_source_work.h"
#include "plumbing/rgw_bridge.h"

#include "include/rados/librados.hpp"
#include "services/svc_zone.h"
#include "rgw_zone.h"
#endif

#include "common/dout_fmt.h"

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::attachment {

#ifdef WITH_RADOSGW_FDB

auto catch_up_fdb_catalog_partition(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& source_member,
  integration::rgw_metadata_source_partition& source,
  const operation::metadata_source_event_position target,
  const std::span<const operation::metadata_capture_event_record> initial,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y)
  -> std::expected<operation::catalog_mutation_progress, int>
{
  auto progress = [&] {
    if (std::empty(initial)) {
      return integration::observe_fdb_catalog_mutation(
        database, scope, bucket, binding, source_member, deadline, cancellation, y);
    }

    const auto& last = initial.back();
    return integration::apply_fdb_catalog_mutation(
      database, scope, bucket, binding, source_member, initial, last.position,
      last.event.token, deadline, cancellation, y);
  }();

  if (!progress) {
    return std::unexpected(progress.error());
  }

  std::vector<operation::metadata_capture_event_record> recovery;

  while (progress->applied_through < target) {
    if (deadline <= std::chrono::steady_clock::now()) {
      return std::unexpected(-ETIMEDOUT);
    }

    if (cancellation.stop_requested()) {
      return std::unexpected(-ECANCELED);
    }

    try
     {
      recovery = source.read_events(
        progress->applied_through, target, bucket);
     }
    catch (const std::runtime_error&)
     {
      // Another completion may advance the catalog and collect the source rows:
      auto observed = integration::observe_fdb_catalog_mutation(
        database, scope, bucket, binding, source_member, deadline, cancellation, y);

      if (!observed) {
        return std::unexpected(observed.error());
      }

      if (observed->applied_through <= progress->applied_through) {
        throw;
      }

      progress = std::move(observed);
      continue;
     }

    const auto& last = recovery.back();
    auto applied = integration::apply_fdb_catalog_mutation(
      database, scope, bucket, binding, source_member, recovery, last.position,
      last.event.token, deadline, cancellation, y);

    if (!applied) {
      return std::unexpected(applied.error());
    }

    if (applied->applied_through <= progress->applied_through) {
      return std::unexpected(-EAGAIN);
    }

    progress = std::move(applied);
  }

  return progress;
}

auto catch_up_fdb_catalog_bucket(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  integration::rados_metadata_source_lifecycle& lifecycle,
  librados::Rados& cluster,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const optional_yield y) -> std::expected<void, int>
{
  auto opened = lifecycle.open_epoch(bucket, cancellation, deadline);

  if (!opened) {
    return std::unexpected(
      integration::metadata_source_lifecycle_errno(opened.error().kind));
  }

  const auto& epoch = **opened;

  if (std::empty(epoch.partitions)) {
    return std::unexpected(-EIO);
  }

  librados::IoCtx source_io;
  const auto opened_pool = cluster.ioctx_create2(epoch.index_pool.id, source_io);

  if (opened_pool < 0) {
    return std::unexpected(opened_pool);
  }

  source_io.set_namespace(epoch.index_pool.ns);

  for (const auto& source_member : epoch.partitions) {
    auto source = integration::rgw_metadata_source_partition {
      source_io, source_member.object, y
    };
    const auto source_state = source.observe();

    if (!std::empty(source_state.invalidation_reason)) {
      return std::unexpected(-ESTALE);
    }

    auto caught_up = catch_up_fdb_catalog_partition(
      database, scope, bucket, binding, source_member, source,
      source_state.event_high_water, {}, deadline, cancellation, y);

    if (!caught_up) {
      return std::unexpected(caught_up.error());
    }

    const auto collected = rados::collect_catalog_source(
      source, {.scope = scope, .bucket = bucket, .name = caught_up->capture},
      caught_up->applied_through, deadline, cancellation);

    if (!collected) {
      return std::unexpected(collected.error());
    }
  }

  return {};
}

#endif

namespace {

int apply_catalog_mutation_to(
  const operation::catalog_authority_binding<
    operation::rados_catalog_store>,
  catalog_mutation_request&)
{
  return 0;
}

int apply_catalog_mutation_to(
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  catalog_mutation_request& request)
{
  const auto source_partition = request.source_partition;

  if (source_partition < -1) {
    return -EINVAL;
  }

#ifndef WITH_RADOSGW_FDB
  return -ENOTSUP;
#else
  const auto y = request.y;
  auto& cluster = request.cluster;
  auto& zone = request.zone;
  const auto& bucket = request.bucket;
  const auto& source = request.source;
  const auto& source_object = request.source_object;
  const auto& token = request.token;

  const yield_stop_bridge cancellation {y};
  const auto stop = cancellation.token();
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds {5};

  if (stop.stop_requested()) {
    return -ECANCELED;
  }

  operation::metadata_source_event_position target;
  std::optional<operation::metadata_capture_event_record> initial;
  auto awaiting_join = false;

  if (request.completion) {
    cls::rgw::salad::completion_reply reply;
    auto cursor = request.completion->cbegin(request.completion_prefix_bytes);
    reply.decode(cursor);
    if (!cursor.end()) {
      return -EIO;
    }

    using state = rgw_cls_salad_source_work_state;
    if (state::no_op == reply.state) {
      return 0;
    }
    if (state::awaiting_join == reply.state && request.allow_awaiting_join) {
      return 0;
    }
    awaiting_join = state::awaiting_join == reply.state;
    if (state::open == reply.state) {
      return -EAGAIN;
    }
    if (!awaiting_join && (state::published != reply.state || 0 == reply.event_position)) {
      return -EIO;
    }

    target = operation::metadata_source_event_position {reply.event_position};
    if (reply.event) {
      initial.emplace(operation::metadata_capture_event_record {
        .position = target,
        .event = integration::rgw_metadata_source_event_for(*reply.event)
      });
    }
  }

  auto partition = integration::rgw_metadata_source_partition {
    source, source_object, y
  };
  auto bucket_identity =
    plumbing::rgw_bridge::bucket_identity_for(bucket);

  if (!request.completion) {
    auto detail = partition.read_published_work(token);
    if (!detail.work) {
      return -EIO;
    }

    const auto& state = detail.work->state;
    if (std::holds_alternative<operation::metadata_source_work_no_op>(state)) {
      return 0;
    }
    awaiting_join = std::holds_alternative<operation::metadata_source_work_awaiting_join>(state);
    if (awaiting_join && request.allow_awaiting_join) {
      return 0;
    }
    if (std::holds_alternative<operation::metadata_source_work_open>(state)) {
      return -EAGAIN;
    }
    if ((!awaiting_join &&
         !std::holds_alternative<operation::metadata_source_work_published>(state)) ||
        detail.work->object.bucket != bucket_identity || detail.work->token != token) {
      return -EIO;
    }

    if (!awaiting_join) {
      target = std::get<operation::metadata_source_work_published>(state).event;
    }
    if (detail.event) {
      initial.emplace(operation::metadata_capture_event_record {
        .position = target,
        .event = std::move(*detail.event)
      });
    }
  }

  auto database = integration::fdb_metadata_database();

  if (!database) {
    return -EAGAIN;
  }

  std::string cluster_fsid;
  const auto read_fsid = cluster.cluster_fsid(&cluster_fsid);

  if (read_fsid < 0) {
    return read_fsid;
  }

  auto scope = data::metadata_source_scope {
    .cluster_fsid = std::move(cluster_fsid),
    .zone_id = zone.get_zone_params().get_id()
  };
  if (awaiting_join) {
    auto detail = partition.read_work(token);
    if (!detail.work || detail.work->object.bucket != bucket_identity || detail.work->token != token) {
      return -EIO;
    }
    if (std::holds_alternative<operation::metadata_source_work_awaiting_join>(detail.work->state)) {
      auto placement = fdb::placement_for(database, scope, bucket_identity, binding, deadline, stop, y);
      if (!placement) {
        return placement.error();
      }
      auto joined = rados::join_metadata_work(
        cluster, partition, bucket_identity, **placement, std::move(detail), deadline, stop);
      if (!joined) {
        ldpp_dout_fmt(&request.dpp, 1, "SALAD foreground metadata join deferred: {}",
                      joined.error().reason);
        return operation::metadata_source_repair_failure_kind::retry == joined.error().kind
          ? -EAGAIN : -ESTALE;
      }
      detail.work = std::move(joined->work);
    }
    if (std::holds_alternative<operation::metadata_source_work_no_op>(detail.work->state)) {
      return 0;
    }
    const auto published = std::get_if<operation::metadata_source_work_published>(&detail.work->state);
    if (!published) {
      return -EAGAIN;
    }
    target = published->event;
  }

  if (!initial && (request.completion || awaiting_join)) {
    if (stop.stop_requested()) {
      return -ECANCELED;
    }
    if (deadline <= std::chrono::steady_clock::now()) {
      return -ETIMEDOUT;
    }

    try {
      auto events = partition.read_events(
        {.value = target.value - 1}, target, bucket_identity, 1);
      initial.emplace(std::move(events.front()));
    }
    catch (const std::runtime_error&) {
      // A concurrent completion may have published and collected this event:
      // Retain the frontier-based recovery path when the target is unavailable
    }
  }

  const auto events = initial
    ? std::span<const operation::metadata_capture_event_record> {&*initial, 1}
    : std::span<const operation::metadata_capture_event_record> {};

  const operation::metadata_source_epoch_partition source_member {
    .ordinal = source_partition < 0
      ? 0u
      : static_cast<std::uint32_t>(source_partition),
    .object = source_object
  };
  auto progress = catch_up_fdb_catalog_partition(
    std::move(database), scope, bucket_identity, binding,
    source_member, partition, target, events, deadline, stop, y);

  if (!progress) {
    return progress.error();
  }

  if (request.defer_source_cleanup) {
    return 0;
  }

  const auto collected = rados::collect_catalog_source(
    partition, {.scope = std::move(scope), .bucket = std::move(bucket_identity),
                .name = std::move(progress->capture)}, progress->applied_through,
    deadline, stop, 1);

  if (!collected) {
    ldpp_dout_fmt(&request.dpp, 1,
      "SALad catalog published with deferred source cleanup: ret={}", collected.error());
  }

  return 0;
#endif
}

} // namespace

int apply_catalog_mutation(catalog_mutation_request request) noexcept
try
{
  return catalog_stores::dispatch(request.binding, [&](const auto binding) {
    return apply_catalog_mutation_to(binding, request);
  });
}
catch (const std::system_error& error)
{
  ldpp_dout_fmt(
    &request.dpp, 0, "SALad catalog mutation failed: {}", error.what());

  return -error.code().value();
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(
    &request.dpp, 0, "SALad catalog mutation failed: {}", error.what());

  return -EIO;
}
catch (...)
{
  ldpp_dout_fmt(&request.dpp, 0, "SALad catalog mutation failed");

  return -EIO;
}

} // namespace rgw::salad::attachment

namespace rgw::salad::rados {

#ifdef WITH_RADOSGW_FDB

auto collect_catalog_source(
  integration::rgw_metadata_source_partition& source,
  const operation::metadata_capture_name& capture,
  const operation::metadata_source_event_position applied_through,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation,
  const std::uint32_t maximum_pages) noexcept
  -> std::expected<catalog_source_collection, int>
try
 {
  if (0 == maximum_pages) {
    return std::unexpected(-EINVAL);
  }

  auto progress = catalog_source_collection {.more = 0 != applied_through.value};
  if (!progress.more) {
    return progress;
  }

  if (cancellation.stop_requested()) {
    return std::unexpected(-ECANCELED);
  }

  if (deadline <= std::chrono::steady_clock::now()) {
    return progress;
  }

  const auto retained = source.advance_retention(
    integration::rgw_metadata_retention_consumer(capture), applied_through);

  if (!retained) {
    return std::unexpected(-ESTALE);
  }

  while (progress.more && progress.pages < maximum_pages) {
    if (cancellation.stop_requested()) {
      return std::unexpected(-ECANCELED);
    }

    if (deadline <= std::chrono::steady_clock::now()) {
      break;
    }

    progress.more = source.collect(*retained);
    ++progress.pages;
  }

  return progress;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

#endif

} // namespace rgw::salad::rados
