// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "object_metadata.h"
#include "policy.h"

#include "rgw_acl_s3.h"
#include "rgw_auth.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/s3/put_object_metadata.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_rados.h"
#include "salad/attachment/rados/direct_object.h"
#endif

#include <algorithm>
#include <array>
#include <cerrno>
#include <string_view>
#include <utility>

namespace ceph::salad::domain::rgw {

#ifdef WITH_RADOSGW_RADOS
namespace {

int accept_object_metadata(RGWOp& operation, req_state& state,
  native::salad::integration::rgw_object_metadata_result result, const bool native_attribute)
{
  namespace s3 = native::salad::attachment::s3;
  auto& bucket = *state.get_bucket_info();
  const auto type = operation.get_type();
  const auto view = s3::object_view_for(type);
  if (native_attribute) {
    state.bucket_object_ownership = native::s3::get_object_ownership(state.bucket_attrs);
  }

  const auto accept = [&] {
    if (RGW_OP_RESTORE_OBJ != type) {
      operation.accept_salad_metadata_status(result.status);
    }
    operation.accept_salad_metadata(std::move(result));
  };
  if (!result.found()) {
    accept();
    if (RGW_OP_RESTORE_OBJ == type) {
      return 0;
    }
    return missing_object_result(operation, state, bucket, state.bucket_attrs,
      state.iam_policy, state.object_key.name);
  }
  if (native_attribute) {
    // Lua and configured delivery need the selected identity and size, without
    // reconstructing a SAL Object. Authorization still uses the requested key:
    rgw_obj_key selected;
    selected.name = state.object_key.name;
    selected.instance = std::move(result.version_id);
    selected.ns = state.object_key.ns;
    state.resolved_object = rgw_resolved_object {
      .key = std::move(selected),
      .size = result.size,
      .mtime = result.lastmod
    };
  }

  if (RGW_OP_RESTORE_OBJ != type) {
    if (const auto ret = read_acl(operation, result.attrs, state.bucket_owner.id,
          state.object_acl, state.bucket_owner.display_name); ret < 0) {
      return ret;
    }
  }
  if (RGW_OP_PUT_OBJ_TAGGING == type) {
    if (std::get<0>(rgw_check_policy_condition(&operation, &state, true))) {
      std::ignore = add_iam_tags(state, state.tagset, state.env, result.attrs, true, false);
    }
  }
  if (view || RGW_OP_PUT_ACLS == type || RGW_OP_DELETE_OBJ_TAGGING == type ||
      RGW_OP_PUT_OBJ_RETENTION == type || RGW_OP_PUT_OBJ_LEGAL_HOLD == type ||
      RGW_OP_GET_OBJ_ATTRS == type) {
    const auto [existing_tags, resource_tags] = rgw_check_policy_condition(&operation, &state);
    if (existing_tags || resource_tags) {
      const auto status = add_iam_tags(state, state.tagset, state.env,
        result.attrs, existing_tags, resource_tags);
      if (s3::object_view::tagging == view) {
        static_cast<s3::get_object_tagging&>(operation).observe_tags(status);
      }
    }
  }

  accept();
  return 0;
}

} // anonymous namespace

#endif

std::optional<int> observe_object_permissions(RGWOp& operation, req_state& state,
  native::salad::integration::object_metadata_route_features features, optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  namespace integration = native::salad::integration;
  namespace api = native::salad;
  namespace s3 = api::attachment::s3;
  if (state.object_key.empty() || !state.bucket_exists || !state.penv.salad_rados) {
    return std::nullopt;
  }

  auto& bucket = *state.get_bucket_info();
  const auto type = operation.get_type();
  const auto view = s3::object_view_for(operation.get_type());
  const auto delete_tags = RGW_OP_DELETE_OBJ_TAGGING == type;
  const auto update_route = s3::object_metadata_update_route_for(type, !state.object_key.empty());
  const auto native_attribute = view.has_value() || delete_tags || update_route.has_value();
  if (native_attribute) {
    features.purpose = integration::metadata_purpose::attribute_view;
  }
  auto selection = api::select_object_metadata_route(operation, bucket, features,
    update_route ? *update_route : delete_tags ? api::request_route::delete_object_tagging
      : view ? api::request_route::object_metadata_views : api::request_route::object_metadata);
  if (!selection) {
    return selection.error();
  }
  if (!*selection) {
    return std::nullopt;
  }
  if (!state.auth.identity->is_admin() && (**selection).bucket.suspended) {
    return -ERR_BUCKET_SUSPENDED;
  }

  const auto authority_bound = (**selection).resolve_catalog_authority;
  auto [attempt, result] = api::try_read_object_metadata(operation,
    state.penv.salad_rados->get(), std::move(**selection), bucket,
    state.object_key, features, state.penv.salad_catalog_bindings, y);
  if (!attempt.handled()) {
    // Once a mandatory attribute operation selects its source, every outcome
    // is final, including enclosing authentication services:
    return authority_bound || native_attribute ? std::optional {-ENOTSUP} : std::nullopt;
  }
  if (!attempt.served()) {
    return attempt.ret;
  }

  return accept_object_metadata(operation, state, std::move(result), native_attribute);
#else
  return std::nullopt;
#endif
}

#ifdef WITH_RADOSGW_RADOS
int observe_object_permissions(RGWOp& operation, req_state& state,
  native::salad::direct::bucket_binding binding, const optional_yield y)
{
  namespace api = native::salad;
  namespace integration = api::integration;
  if (!state.penv.salad_rados || state.object_key.name.empty() ||
      !state.object_key.instance.empty() || !state.object_key.ns.empty() || state.system_request) {
    return -ERR_NOT_IMPLEMENTED;
  }
  if (state.info.env->exists_prefix("HTTP_X_AMZ_CHECKSUM_") ||
      state.info.env->exists("HTTP_X_AMZ_SDK_CHECKSUM_ALGORITHM")) {
    return -ERR_NOT_IMPLEMENTED;
  }
  static constexpr std::array<std::string_view, 5> arguments {"acl", "tagging", "format", "pretty", "x-id"};
  for (const auto& [name, value] : state.info.args.get_params()) {
    if (!std::ranges::contains(arguments, std::string_view {name})) {
      return -ERR_NOT_IMPLEMENTED;
    }
  }
  auto head = api::attachment::read_direct_object(*state.penv.salad_rados->get().get_rados_handle(),
    binding, state.object_key.name, y);
  if (!head) {
    if (-ESHUTDOWN == head.error()) { return -ERR_NO_SUCH_BUCKET; }
    if (-EAGAIN == head.error() || -ETIMEDOUT == head.error()) { return -ERR_SERVICE_UNAVAILABLE; }
    return head.error();
  }
  integration::rgw_object_metadata_result result;
  result.source = api::direct::catalog_backend::foundationdb == binding.backend
    ? integration::rgw_object_metadata_source::foundationdb : integration::rgw_object_metadata_source::rados;
  if (head->current) {
    result.status = integration::rgw_object_metadata_status::found;
    result.size = head->current->listing.size;
    result.lastmod = ceph::real_time {head->current->listing.mtime.time_since_epoch()};
    result.conditional_lastmod = result.lastmod;
    result.attrs = std::move(head->current->attrs);
    result.snapshot = api::direct::object_snapshot {std::move(binding), state.object_key.name, head->revision};
  }

  return accept_object_metadata(operation, state, std::move(result), true);
}
#endif

} // namespace ceph::salad::domain::rgw
