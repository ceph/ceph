// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "request_preparation.h"

#include "rados_resources.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_zone.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/s3/put_object_metadata.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_multipart.h"
#include "salad/attachment/rados/rgw_object_copy.h"
#include "salad/attachment/rados/rgw_object_delete.h"
#include "salad/attachment/rados/rgw_object_write.h"
#endif

#include <memory>
#include <string_view>
#include <utility>

namespace rgw::salad::integration {

namespace salad_api = rgw::salad;
namespace salad_s3 = rgw::salad::attachment::s3;

void prepare_s3_write_headers(req_state& state)
{
  if (const auto *acl = state.info.env->get("HTTP_X_AMZ_ACL")) {
    state.canned_acl = acl;
  }
  state.has_acl_header = state.info.env->exists_prefix("HTTP_X_AMZ_GRANT");

  if (const auto *storage_class = state.info.env->get("HTTP_X_AMZ_STORAGE_CLASS")) {
    state.info.storage_class = storage_class;
  }
}

bool native_object_candidate(const req_state& state) noexcept
{
  return (RGW_OP_GET_OBJ == state.op_type || RGW_OP_DELETE_OBJ == state.op_type ||
#ifdef WITH_RADOSGW_RADOS
     ((RGW_OP_PUT_OBJ == state.op_type || RGW_OP_COPY_OBJ == state.op_type ||
       salad_s3::object_metadata_update_route_for(state.op_type, !state.object_key.empty()).has_value() ||
       RGW_OP_DELETE_OBJ_TAGGING == state.op_type) &&
      state.penv.salad_rados) ||
     (salad_s3::object_view_for(state.op_type).has_value() &&
      !state.info.args.exists("uploadId") && state.penv.salad_rados) ||
#endif
     RGW_OP_LIST_MULTIPART == state.op_type ||
     RGW_OP_INIT_MULTIPART == state.op_type ||
     RGW_OP_ABORT_MULTIPART == state.op_type ||
     RGW_OP_COMPLETE_MULTIPART == state.op_type) &&
    0 == (state.prot_flags & RGW_REST_WEBSITE);
}

#ifdef WITH_RADOSGW_RADOS
auto multipart_route_features_for(const req_state& state) noexcept
  -> multipart_route_features
{
  return {
    .s3 = "s3" == state.dialect,
    .system_request = state.system_request,
    .cache_request = state.info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
    .website = 0 != (state.prot_flags & RGW_REST_WEBSITE)
  };
}

bool uses_vault_managed_bucket_key(const req_state& state) noexcept
{
  if ("vault" != state.cct->_conf->rgw_crypt_sse_s3_backend) {
    return false;
  }

  const auto encryption = state.info.crypt_attribute_map.find(
    "x-amz-server-side-encryption");

  return std::end(state.info.crypt_attribute_map) != encryption &&
         "AES256" == encryption->second;
}

auto object_write_route_features_for(
  const req_state& state) noexcept
  -> object_write_route_features
{
  return {
    .s3 = "s3" == state.dialect,
    .multipart = state.info.args.exists("uploadId"),
    .append = state.info.args.exists("append"),
    .copy = !std::string_view {
      state.info.env->get("HTTP_X_AMZ_COPY_SOURCE", "")
    }.empty(),
    .dlo = state.info.env->exists("HTTP_X_OBJECT_MANIFEST"),
    .slo = state.info.args.exists("multipart-manifest"),
    .system_request = state.system_request,
    .cache_request = state.info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
    .website = 0 != (state.prot_flags & RGW_REST_WEBSITE),
    .swift_versioning = state.get_bucket_info() && state.get_bucket_info()->has_swift_versioning(),
    .vault_managed_bucket_key = uses_vault_managed_bucket_key(state),
    .swift = "swift" == state.dialect
  };
}

auto object_copy_route_features_for(const req_state& state, const bool local_source,
                                    const bool copy_if_newer) noexcept
  -> object_copy_route_features
{
  return {
    .s3 = "s3" == state.dialect,
    .local_source = local_source,
    .system_request = state.system_request,
    .cache_request = state.info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
    .website = 0 != (state.prot_flags & RGW_REST_WEBSITE),
    .swift_versioning = state.get_bucket_info()->has_swift_versioning(),
    .copy_if_newer = copy_if_newer,
    .vault_managed_bucket_key = uses_vault_managed_bucket_key(state)
  };
}

auto object_metadata_route_features_for(
  RGWOp& op, const req_state& s)
  -> std::optional<object_metadata_route_features>
{
  const auto type = op.get_type();
  const bool s3 = "s3" == s.dialect;
  const auto select_object = OP_POST == s.op && s.info.args.exists("select-type");
  const auto get_object = RGW_OP_GET_OBJ == type &&
    (OP_HEAD == s.op || OP_GET == s.op || select_object);
  const auto get_object_attributes =
    RGW_OP_GET_OBJ_ATTRS == type && OP_GET == s.op && !s.object_key.empty();
  const auto get_object_metadata =
    (salad_api::attachment::s3::object_view_for(type).has_value() || get_object_attributes) &&
    (OP_GET == s.op || (OP_HEAD == s.op && RGW_OP_GET_ACLS == type)) &&
    !s.object_key.empty();

  const auto write_attribute =
    (((RGW_OP_PUT_OBJ_TAGGING == type ||
       RGW_OP_PUT_OBJ_RETENTION == type ||
       RGW_OP_PUT_ACLS == type ||
       RGW_OP_PUT_OBJ_LEGAL_HOLD == type) && OP_PUT == s.op) ||
     (RGW_OP_DELETE_OBJ_TAGGING == type && OP_DELETE == s.op) ||
     (RGW_OP_RESTORE_OBJ == type && OP_POST == s.op)) &&
    !s.object_key.empty();

  const bool swift_read = "swift" == s.dialect && get_object &&
    (OP_GET == s.op || OP_HEAD == s.op);
  if ((!get_object && !get_object_metadata && !write_attribute) ||
      (!s3 && !swift_read) || 0 != (s.prot_flags & RGW_REST_WEBSITE) ||
      s.info.args.exists("uploadId")) {
    return std::nullopt;
  }

  std::uint16_t requested_attributes = 0;

  if (get_object_attributes) {
    if (const auto object_attributes =
          s.info.env->get_optional("HTTP_X_AMZ_OBJECT_ATTRIBUTES")) {
      requested_attributes = RGWGetObjAttrs::recognize_attrs(
        *object_attributes);
    }
  }

  const auto requests_attribute = [requested_attributes](
    const RGWGetObjAttrs::ReqAttributes attribute) {
      return requested_attributes & RGWGetObjAttrs::as_flag(attribute);
    };

  const bool auth_probe = s.info.env->exists("HTTP_X_RGW_AUTH");
  const bool read_data = get_object && OP_HEAD != s.op && !auth_probe;
  return object_metadata_route_features {
    .read_data = read_data,
    .prefetch_data = read_data && (!select_object || !s.cct->_conf->rgw_disable_s3select) &&
                     !s.info.env->exists("HTTP_RANGE") &&
                     !(s3 && s.info.args.exists("torrent")),
    .part_number = s3 && get_object && s.info.args.exists("partNumber"),
    .object_parts = get_object_attributes && requests_attribute(
      RGWGetObjAttrs::ReqAttributes::ObjectParts),
    .write_attribute = write_attribute,
    .system_request = s.system_request,
    .cache_request = s.info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
    .auth_probe = auth_probe,
    .torrent = s3 && get_object && s.info.args.exists("torrent"),
    .requires_native_response = get_object_attributes &&
      s.info.env->exists_prefix(
        "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_")
  };
}

namespace {

bool uses_native_request_resources(
  RGWOp& op, const req_state& s)
{
  using route = salad_api::request_route;

  if (!s.penv.salad_rados || s.bucket_name.empty() || "s3" != s.dialect) {
    return false;
  }

  const auto type = op.get_type();
  const auto bucket_route = [&]() -> std::optional<route> {
    switch (type) {
    default: return std::nullopt;
    case RGW_OP_GET_BUCKET_VERSIONING: return route::get_bucket_versioning;
    case RGW_OP_SET_BUCKET_VERSIONING: return route::put_bucket_versioning;
    case RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK: return route::get_public_access_block;
    case RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK: return route::delete_public_access_block;
    case RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK: return route::public_access_block;
    case RGW_OP_GET_BUCKET_TAGGING: return route::get_bucket_tagging;
    case RGW_OP_DELETE_BUCKET_TAGGING: return route::delete_bucket_tagging;
    case RGW_OP_PUT_BUCKET_TAGGING: return route::bucket_tags;
    case RGW_OP_GET_BUCKET_LOCATION: return route::get_bucket_location;
    case RGW_OP_GET_BUCKET_POLICY_STATUS: return route::bucket_policy_status;
    case RGW_OP_GET_BUCKET_POLICY: return route::bucket_policy;
    case RGW_OP_GET_BUCKET_ENCRYPTION: return route::bucket_encryption;
    case RGW_OP_GET_BUCKET_OWNERSHIP_CONTROLS: return route::bucket_ownership;
    case RGW_OP_GET_BUCKET_WEBSITE: return route::bucket_website;
    case RGW_OP_GET_BUCKET_OBJ_LOCK: return route::bucket_object_lock;
    case RGW_OP_GET_BUCKET_LOGGING: return route::bucket_logging;
    case RGW_OP_GET_BUCKET_REPLICATION: return route::bucket_replication;
    case RGW_OP_DELETE_BUCKET: return route::delete_bucket;
    case RGW_OP_STAT_BUCKET:
      return s.info.args.exists("read-stats") ? std::nullopt : std::optional {route::head_bucket};
    case RGW_OP_GET_ACLS:
      return s.object_key.empty() ? std::optional {route::bucket_acl} : std::nullopt;
    }
  }();
  if (bucket_route) {
    return salad_api::route_enabled(op, *bucket_route);
  }

  const auto metadata_features = object_metadata_route_features_for(op, s);
  const auto metadata_route = metadata_features &&
    (metadata_features->read_data || metadata_features->part_number)
      ? route::get_object : route::object_metadata;
  const auto metadata_route_selected = metadata_features &&
    (salad_s3::object_view_for(type).has_value() ||
     RGW_OP_DELETE_OBJ_TAGGING == type ||
     salad_s3::object_metadata_update_route_for(type, !s.object_key.empty()).has_value() ||
     salad_api::route_enabled(op, metadata_route) ||
     salad_api::authoritative_fdb_metadata_enabled(op));

  if (metadata_features && RGW_OP_GET_OBJ != type) {
    return metadata_route_selected && !fallback_reason_for(*metadata_features);
  }

  if ((RGW_OP_PUT_OBJ == type && OP_PUT == s.op && !s.object_key.name.empty()) ||
      (RGW_OP_POST_OBJ == type && OP_POST == s.op)) {
    if (RGW_OP_PUT_OBJ == type && s.info.args.exists("uploadId")) {
      const auto native_part =
        !s.info.args.get("uploadId").empty() &&
        salad_api::route_enabled(op, route::multipart) &&
        supports_rados_multipart_route(
          s.penv.salad_rados->get(), multipart_route_features_for(s)) &&
        supports_multipart_part_route(object_write_route_features_for(s));

      return native_part;
    }

    const auto native_put =
      salad_api::route_enabled(op, route::put_object) &&
      supports_rados_object_write(
        s.penv.salad_rados->get(), object_write_route_features_for(s));

    return native_put;
  }

  if (RGW_OP_DELETE_OBJ == type || RGW_OP_DELETE_MULTI_OBJ == type) {
    const auto features = object_delete_route_features {
      .s3 = "s3" == s.dialect,
      .system_request = s.system_request,
      .cache_request = s.info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
      .website = 0 != (s.prot_flags & RGW_REST_WEBSITE)
    };
    const auto selected_route = RGW_OP_DELETE_OBJ == type ? route::delete_object : route::multi_delete;

    return salad_api::route_enabled(op, selected_route) &&
      supports_rados_object_delete(s.penv.salad_rados->get(), features);
  }

  if (RGW_OP_COPY_OBJ == type) {
    return salad_api::route_enabled(op, route::copy_object) &&
           s.local_source && !s.system_request &&
           !s.info.env->exists("HTTP_X_RGW_CACHE_REQUEST") &&
           0 == (s.prot_flags & RGW_REST_WEBSITE);
  }

  if (RGW_OP_LIST_BUCKET_MULTIPARTS == type) {
    return true;
  }

  if (RGW_OP_LIST_MULTIPART == type) {
    return supports_rados_multipart_route(
      s.penv.salad_rados->get(), multipart_route_features_for(s));
  }

  if (RGW_OP_INIT_MULTIPART == type ||
      RGW_OP_ABORT_MULTIPART == type || RGW_OP_COMPLETE_MULTIPART == type) {
    return salad_api::route_enabled(op, route::multipart) &&
           supports_rados_multipart_route(
             s.penv.salad_rados->get(), multipart_route_features_for(s));
  }

  const auto selected = metadata_route_selected &&
                        !fallback_reason_for(*metadata_features) &&
                        RGW_OP_GET_OBJ == type;

  return selected;
}

} // anonymous namespace

auto prepare_rados_request_resources(
  RGWOp& op,
  req_state& state,
  const rgw_bucket& requested,
  const optional_yield y) -> std::expected<resource_preparation, int>
{
  if (!uses_native_request_resources(op, state)) {
    return resource_preparation::declined;
  }
  // Keep an earlier observation, including after its compatibility handle is attached:
  if (const auto* retained = state.get_bucket_info(); retained &&
      retained->bucket.tenant == requested.tenant &&
      retained->bucket.name == requested.name &&
      (requested.bucket_id.empty() || retained->bucket.bucket_id == requested.bucket_id)) {
    return resource_preparation::retained;
  }

  auto resolved = resolve_rados_request_resources(
    op, state.penv.salad_rados->get(), requested, y);

  if (!resolved) {
    return std::unexpected {resolved.error()};
  }

  auto resources = std::move(*resolved);
  state.salad_native_bucket =
    std::make_unique<RGWBucketInfo>(std::move(resources.bucket));

  state.bucket_mtime = resources.bucket_mtime;
  state.bucket_attrs = std::move(resources.bucket_attrs);

  return resource_preparation::observed;
}

#endif

} // namespace rgw::salad::integration
