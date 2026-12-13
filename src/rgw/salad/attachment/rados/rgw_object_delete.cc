// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_delete.h"
#include "salad/implementation/diagnostics.h"
#include "salad/implementation/mutation.h"

#include "common/dout_fmt.h"
#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <memory>
#include <utility>

namespace rgw::salad::integration {

namespace detail {

struct rados_object_delete_state final {
  RGWObjectCtx context {nullptr};
  RGWRados::Object object;
  RGWRados::Object::Delete deletion;
  RGWObjState *metadata = nullptr;

  rados_object_delete_state(RGWRados& rados,
                            RGWBucketInfo& bucket,
                            const rgw_obj_key& key)
    : object(&rados, bucket, context, rgw_obj {bucket.bucket, key}),
      deletion(&object)
  {
  }
};

struct rados_object_delete_session_factory final {
  static rados_object_delete_session bind(
    std::unique_ptr<rados_object_delete_state> state)
  {
    return rados_object_delete_session {std::move(state)};
  }
};

operation::object_delete_result finish_delete(
  std::unique_ptr<rados_object_delete_state> state, const int ret) noexcept
{
  const auto outcome = domain::rgw::mutation_outcome_for(state->deletion.result.mutation_state, ret);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  return operation::object_delete_receipt {
    .delete_marker = state->deletion.result.delete_marker,
    .version_id = std::move(state->deletion.result.version_id),
    .post_commit_error = *outcome
  };
}

} // namespace detail

bool supports_rados_object_delete(
  const RGWRados& rados,
  const object_delete_route_features features) noexcept
{
  return supports_object_delete_route(features) &&
         !rados.svc.zone->need_to_log_data();
}

rados_object_delete_session::rados_object_delete_session(
  std::unique_ptr<detail::rados_object_delete_state> state) noexcept
  : state(std::move(state))
{
}

rados_object_delete_session::rados_object_delete_session(
  rados_object_delete_session&&) noexcept = default;

rados_object_delete_session::~rados_object_delete_session() = default;

rados_object_delete_session& rados_object_delete_session::operator=(
  rados_object_delete_session&&) noexcept = default;

bool rados_object_delete_session::found() const noexcept
{
  return state && state->metadata && state->metadata->exists &&
         !state->metadata->is_dm;
}

std::uint64_t rados_object_delete_session::size() const noexcept
{
  return found() ? state->metadata->size : 0;
}

ceph::real_time rados_object_delete_session::mtime() const noexcept
{
  return state && state->metadata ? state->metadata->mtime : ceph::real_time {};
}

std::string rados_object_delete_session::etag() const
{
  if (!found()) {
    return {};
  }

  const auto attr = state->metadata->attrset.find(RGW_ATTR_ETAG);

  return std::end(state->metadata->attrset) == attr
    ? std::string {}
    : attr->second.to_str();
}

auto rados_object_delete_session::attrs() const noexcept
  -> const std::map<std::string, ceph::buffer::list>&
{
  static const std::map<std::string, ceph::buffer::list> empty;

  return state && state->metadata ? state->metadata->attrset : empty;
}

operation::object_delete_result rados_object_delete_session::erase(
  const DoutPrefixProvider& dpp,
  const rados_object_delete_request& request,
  const optional_yield y) && noexcept
try
{
  if (!state) {
    return std::unexpected {operation::object_delete_error {
      .code = -EINVAL,
      .kind = operation::mutation_failure_kind::not_committed
    }};
  }

  auto& params = state->deletion.params;

  params.bucket_owner = request.bucket_owner;
  params.obj_owner = request.object_owner;
  params.versioning_status = request.versioning_status;
  params.null_verid = request.null_version;
  params.unmod_since = request.unmodified_since;
  params.last_mod_time_match = request.last_modified_match;
  params.size_match = request.size_match;
  params.if_match = request.etag_match;
  params.report_mutation_state = true;

  const auto ret = state->deletion.delete_obj(
    y, &dpp, true, false, request.skip_olh_update);

  return detail::finish_delete(std::move(state), ret);
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object delete failed");

  return detail::finish_delete(std::move(state), -EIO);
 }

void complete_rados_object_delete(const DoutPrefixProvider& dpp, RGWRados& rados,
  RGWBucketInfo& bucket, const rgw_obj_key& key, const optional_yield y) noexcept
try
{
  RGWObjectCtx context {nullptr};
  const rgw_obj object {bucket.bucket, key};
  RGWObjState* state = nullptr;
  const auto loaded = rados.get_obj_state(
    &dpp, &context, bucket, object, &state, nullptr, false, y);
  if (loaded < 0) {
    domain::rgw::report_deferred_effect_failure(dpp, "MultiDelete OLH read", loaded);
    return;
  }
  if (!state->is_olh) {
    return;
  }
  const auto pending = state->attrset.lower_bound(RGW_ATTR_OLH_PENDING_PREFIX);
  if (pending == state->attrset.end() ||
      !pending->first.starts_with(RGW_ATTR_OLH_PENDING_PREFIX)) {
    return;
  }
  const auto result = rados.update_olh(&dpp, context, state, bucket, object, y);
  if (result < 0 && -ECANCELED != result) {
    domain::rgw::report_deferred_effect_failure(dpp, "MultiDelete OLH apply", result);
  }
}
catch (...) {
  domain::rgw::log_current_exception(dpp, "MultiDelete OLH completion failed");
}

auto prepare_rados_object_delete(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_object_delete_target& target,
  const optional_yield y) noexcept
  -> std::expected<std::optional<rados_object_delete_session>, int>
try
{
  if (!supports_rados_object_delete(rados, target.features)) {
    return std::optional<rados_object_delete_session> {};
  }

  auto state = std::make_unique<detail::rados_object_delete_state>(
    rados, target.bucket, target.object);

  auto& requested = state->object.get_obj();
  std::optional<rgw_obj> null_version;
  if ("null" == requested.key.instance) {
    null_version.emplace(requested);
    null_version->key.instance.clear();
  }

  const auto& selected = null_version ? *null_version : requested;
  state->context.set_atomic(selected, true);

  const auto follow_current = std::empty(target.object.instance);
  RGWObjStateManifest *metadata = nullptr;
  const auto ret = rados.get_obj_state(
    &dpp, &state->context, target.bucket, selected, &metadata,
    follow_current, y);

  if (ret < 0 && -ENOENT != ret) {
    return std::unexpected {ret};
  }

  if (metadata) {
    state->metadata = &metadata->state;
  }

  return std::optional {
    detail::rados_object_delete_session_factory::bind(std::move(state))
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object-delete preparation failed");

  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
