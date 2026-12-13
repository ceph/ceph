// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_copy.h"
#include "salad/implementation/diagnostics.h"
#include "salad/implementation/mutation.h"

#include "common/dout_fmt.h"
#include "driver/rados/rgw_rados.h"
#include "rgw_data_processor.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <memory>
#include <optional>
#include <utility>

namespace rgw::salad::integration {

namespace detail {

struct rados_object_copy_source_state final {
  RGWRados& rados;
  rados_request_resources resources;

  const rgw_obj requested;
  RGWObjectCtx context {nullptr};
  // Ceph's read-only tier query requires a mutable manifest reference.
  std::optional<RGWObjStateManifest&> selected;

public:
  rados_object_copy_source_state(
    RGWRados& rados, rados_request_resources resources,
    const rgw_obj_key& requested)
    : rados(rados),
      resources(std::move(resources)),
      requested(this->resources.bucket.bucket, requested)
  {
    context.set_atomic(this->requested, true);
    context.set_prefetch_data(this->requested);
  }
};

RGWRados::AttrsMod native_metadata_mode(const object_copy_metadata mode)
{
  switch (mode) {
  default:
  case object_copy_metadata::copy:
    return RGWRados::ATTRSMOD_NONE;
  case object_copy_metadata::replace:
    return RGWRados::ATTRSMOD_REPLACE;
  case object_copy_metadata::merge:
    return RGWRados::ATTRSMOD_MERGE;
  }
}

struct rados_object_copy_state final {
  rados_object_copy_source_state& source;
  RGWBucketInfo& destination_bucket;
  rgw_obj destination;
  ACLOwner destination_owner;
  rgw_placement_rule destination_placement;
  std::map<std::string, ceph::buffer::list>& destination_attrs;
  std::optional<ceph::real_time> modified_since;
  std::optional<ceph::real_time> unmodified_since;
  std::optional<std::string> if_match;
  std::optional<std::string> if_none_match;
  rgw::DataProcessorFactory& transform;
  std::string operation_tag;
  jspan_context& trace;
  RGWRados::AttrsMod metadata;
  ceph::real_time delete_at;
  std::uint64_t olh_epoch = 0;
  RGWObjectCtx destination_context {nullptr};
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  ceph::real_time mtime;
  std::string etag;

  explicit rados_object_copy_state(const rados_object_copy_request& request)
    : source(*request.source.state),
      destination_bucket(request.destination_bucket),
      destination(request.destination_bucket.bucket, request.destination_object),
      destination_owner(request.destination_owner),
      destination_placement(request.destination_placement),
      destination_attrs(request.destination_attrs),
      modified_since(request.source_conditions.if_modified_since
        ? std::optional {plumbing::rgw_bridge::convert_time(
            *request.source_conditions.if_modified_since)}
        : std::nullopt),
      unmodified_since(request.source_conditions.if_unmodified_since
        ? std::optional {plumbing::rgw_bridge::convert_time(
            *request.source_conditions.if_unmodified_since)}
        : std::nullopt),
      if_match(request.source_conditions.if_match),
      if_none_match(request.source_conditions.if_none_match),
      transform(request.transform),
      operation_tag(request.operation_tag),
      trace(request.trace),
      metadata(native_metadata_mode(request.metadata)),
      delete_at(request.delete_at),
      olh_epoch(request.olh_epoch)
  {
  }
};

struct rados_object_copy_session_factory final {
  static rados_object_copy_session bind(
    std::unique_ptr<rados_object_copy_state> state)
  {
    return rados_object_copy_session {std::move(state)};
  }
};

operation::object_write_result finish_copy(
  std::unique_ptr<rados_object_copy_state> state,
  const int ret) noexcept
{
  const auto outcome = domain::rgw::mutation_outcome_for(state->mutation, ret);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  return operation::object_write_receipt {
    .object = plumbing::rgw_bridge::object_identity_for(
      std::move(state->destination)),
    .mtime = plumbing::rgw_bridge::convert_time(state->mtime),
    .etag = std::move(state->etag),
    // Transforms change representation bytes, not the selected logical size.
    .size = state->source.selected->state.accounted_size,
    .disposition = operation::object_write_disposition::committed,
    .post_commit_error = *outcome
  };
}

operation::object_write_result finish_copy_exception(
  std::unique_ptr<rados_object_copy_state> state) noexcept
{
  if (!rgw::native_commit_known(state->mutation)) {
    state->mutation = rgw::mutation_state::indeterminate;
  }

  return finish_copy(std::move(state), -EIO);
}

} // namespace detail

rados_object_copy_source::rados_object_copy_source(
  RGWRados& rados, rados_request_resources resources,
  const rgw_obj_key& requested)
  : state(std::make_unique<detail::rados_object_copy_source_state>(
      rados, std::move(resources), requested))
{
}

rados_object_copy_source::rados_object_copy_source(
  rados_object_copy_source&&) noexcept = default;

rados_object_copy_source::~rados_object_copy_source() = default;

rados_object_copy_source& rados_object_copy_source::operator=(
  rados_object_copy_source&&) noexcept = default;

rados_request_resources& rados_object_copy_source::resources() noexcept
{
  return state->resources;
}

RGWObjectCtx& rados_object_copy_source::context() noexcept
{
  return state->context;
}

rados_object_copy_observation
rados_object_copy_source::observation() const noexcept
{
 #ifdef __cpp_contracts
  contract_assert(state && state->selected);
 #else
  ceph_assert(state && state->selected);
 #endif

  auto& snapshot = *state->selected;

  return {
    .object = snapshot.state.obj,
    .attrs = snapshot.state.attrset,
    .mtime = snapshot.state.mtime,
    .size = snapshot.state.size,
    .accounted_size = snapshot.state.accounted_size,
    .cloud_tiered = snapshot.manifest && snapshot.manifest->is_tier_type_s3()
  };
}

int rados_object_copy_source::observe(
  const DoutPrefixProvider& dpp, const optional_yield y) noexcept
try
{
  if (state->selected) {
    return 0;
  }

  RGWObjStateManifest *snapshot = nullptr;
  const auto ret = state->rados.get_obj_state(
    &dpp, &state->context, state->resources.bucket, state->requested,
    &snapshot, true, y);

  if (ret < 0) {
    return ret;
  }

  if (!snapshot || !snapshot->state.exists) {
    return -ENOENT;
  }

  // The context owns this state and its manifest; copy uses a separate
  // destination context, including when source and destination names match.
  state->context.set_atomic(snapshot->state.obj, true);
  state->selected = *snapshot;

  return 0;
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad copy source observation failed");

  return -EIO;
 }

int rados_object_copy_source::read(
  const DoutPrefixProvider& dpp, const std::int64_t first, const std::int64_t last,
  RGWGetDataCB& callback, const optional_yield y) noexcept
try
{
  if (const auto ret = observe(dpp, y); ret < 0) {
    return ret;
  }
  if (observation().cloud_tiered) {
    return -ERR_INVALID_OBJECT_STATE;
  }
  RGWRados::Object object {
    &state->rados, state->resources.bucket, state->context, state->selected->state.obj
  };
  RGWRados::Object::Read operation {&object};
  if (const auto ret = operation.prepare(y, &dpp); ret < 0) {
    return ret;
  }
  return operation.iterate(&dpp, first, last, &callback, y);
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad copy source read failed");
  return -EIO;
 }

bool supports_rados_object_copy(
  const RGWRados& rados,
  const object_copy_route_features features,
  const RGWBucketInfo& source_bucket,
  const RGWBucketInfo& destination_bucket) noexcept
{
  if (!supports_object_copy_route(features) ||
      rados.svc.zone->need_to_log_data()) {
    return false;
  }

  const auto& zonegroup = rados.svc.zone->get_zonegroup();

  return zonegroup.equals(source_bucket.zonegroup) &&
         zonegroup.equals(destination_bucket.zonegroup);
}

rados_object_copy_session::rados_object_copy_session(
  std::unique_ptr<detail::rados_object_copy_state> state) noexcept
  : state(std::move(state))
{
}

rados_object_copy_session::rados_object_copy_session(
  rados_object_copy_session&&) noexcept = default;

rados_object_copy_session::~rados_object_copy_session() = default;

rados_object_copy_session& rados_object_copy_session::operator=(
  rados_object_copy_session&&) noexcept = default;

void rados_object_copy_session::set_compressed() noexcept
{
 #ifdef __cpp_contracts
  contract_assert(state);
 #else
  ceph_assert(state);
 #endif

  state->destination_context.set_compressed(state->destination);
}

operation::object_write_result rados_object_copy_session::execute(
  const DoutPrefixProvider& dpp, const optional_yield y) && noexcept
try
{
 #ifdef __cpp_contracts
  contract_assert(state);
 #else
  ceph_assert(state);
 #endif

  const rgw_user unused_remote_user;
  const rgw_zone_id local_source;
  auto& copy = *state;
  const auto ret = copy.source.rados.copy_obj(
    copy.source.context, copy.destination_context,
    copy.destination_owner, unused_remote_user, nullptr, local_source,
    copy.destination, copy.source.selected->state.obj, copy.destination_bucket,
    copy.source.resources.bucket, copy.destination_placement, nullptr,
    &copy.mtime,
    copy.modified_since ? &*copy.modified_since : nullptr,
    copy.unmodified_since ? &*copy.unmodified_since : nullptr,
    false,
    copy.if_match ? copy.if_match->c_str() : nullptr,
    copy.if_none_match ? copy.if_none_match->c_str() : nullptr,
    nullptr, nullptr, copy.metadata, false, copy.destination_attrs, RGWObjCategory::Main,
    copy.olh_epoch, copy.delete_at, nullptr, &copy.operation_tag, &copy.etag,
    nullptr, nullptr, &copy.transform,
    &dpp, y, copy.trace, &copy.mutation);

  return detail::finish_copy(std::move(state), ret);
}
catch (...)
 {
  auto outcome = detail::finish_copy_exception(std::move(state));
  domain::rgw::log_current_exception(dpp, "SALad object copy failed");

  return outcome;
 }

auto prepare_rados_object_copy(
  const DoutPrefixProvider& dpp,
  const rados_object_copy_request& request) noexcept
  -> std::expected<rados_object_copy_session, int>
try
{
 #ifdef __cpp_contracts
  contract_assert(!request.source.observation().object.key.empty() &&
                  !request.destination_object.empty());
 #else
  ceph_assert(!request.source.observation().object.key.empty() &&
              !request.destination_object.empty());
 #endif

  auto state = std::make_unique<detail::rados_object_copy_state>(request);

  return detail::rados_object_copy_session_factory::bind(std::move(state));
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object-copy preparation failed");

  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
