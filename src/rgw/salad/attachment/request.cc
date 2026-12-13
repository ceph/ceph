// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "request.h"
#include "model/direct_bucket.h"

#include "common/dout_fmt.h"
#include "global/global_context.h"
#include "include/str_list.h"
#include "rgw_auth.h"
#include "rgw_auth_s3.h"
#include "rgw_bucket.h"
#include "rgw_client_io.h"
#include "rgw_lua.h"
#include "rgw_lua_request.h"
#include "rgw_dmclock_scheduler.h"
#include "rgw_perf_counters.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_tracer.h"
#include "rgw_zone.h"
#include "salad/integration/request_user.h"
#include "salad/attachment/s3/bucket_policy_status.h"
#include "salad/attachment/s3/delete_bucket_metadata.h"
#include "salad/attachment/s3/delete_object_tagging.h"
#include "salad/attachment/s3/put_bucket_metadata.h"
#include "salad/attachment/s3/bucket_configuration.h"
#include "salad/attachment/s3/put_object_metadata.h"
#include "salad/attachment/s3/put_object_acl.h"
#include "salad/attachment/s3/get_bucket_acl.h"
#include "salad/attachment/s3/get_bucket_encryption.h"
#include "salad/attachment/s3/get_bucket_location.h"
#include "salad/attachment/s3/get_bucket_object_lock.h"
#include "salad/attachment/s3/get_bucket_ownership_controls.h"
#include "salad/attachment/s3/get_bucket_policy.h"
#include "salad/attachment/s3/get_bucket_replication.h"
#include "salad/attachment/s3/get_bucket_tagging.h"
#include "salad/attachment/s3/get_bucket_versioning.h"
#include "salad/attachment/s3/get_bucket_website.h"
#include "salad/attachment/s3/get_public_access_block.h"
#include "salad/attachment/s3/head_bucket.h"
#include "salad/attachment/s3/get_bucket_logging.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/s3/list_multipart_uploads.h"
#include "salad/attachment/s3/list_parts.h"
#include "salad/implementation/bucket_logging.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/rados_resources.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/request_preparation.h"
#include "salad/implementation/object_metadata.h"

#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/account.h"
#include "driver/rados/rgw_rados.h"
#include "salad/attachment/rados/direct_bucket.h"
#include "salad/attachment/s3/direct_object.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "services/svc_zone.h"
#endif

#include <concepts>
#include <expected>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#define dout_subsys ceph_subsys_rgw

namespace rgw::salad {

namespace {

using attachment::s3::bucket_policy_status;
using attachment::s3::delete_bucket_tagging;
using attachment::s3::delete_public_access_block;
using attachment::s3::delete_object_tagging;
using attachment::s3::put_bucket_tagging;
using attachment::s3::put_public_access_block;
using attachment::s3::put_bucket_versioning;
using attachment::s3::put_object_tagging;
using attachment::s3::put_object_retention;
using attachment::s3::put_object_legal_hold;
using attachment::s3::put_object_acl;
using attachment::s3::get_bucket_acl;
using attachment::s3::get_bucket_encryption;
using attachment::s3::get_bucket_location;
using attachment::s3::get_bucket_logging;
using attachment::s3::get_bucket_object_lock;
using attachment::s3::get_bucket_ownership_controls;
using attachment::s3::get_bucket_policy;
using attachment::s3::get_bucket_replication;
using attachment::s3::get_bucket_tagging;
using attachment::s3::get_bucket_versioning;
using attachment::s3::get_bucket_website;
using attachment::s3::get_public_access_block;
using attachment::s3::head_bucket;
using attachment::s3::get_object_acl;
using attachment::s3::get_object_tagging;
using attachment::s3::get_object_retention;
using attachment::s3::get_object_legal_hold;
using attachment::s3::object_view;
using attachment::s3::list_multipart_uploads;
using attachment::s3::list_parts;

bool contains_configured_token(const std::string_view values, const char *delimiters,
                               const std::string_view token)
{
  bool found = false;
  ceph::for_each_substr(values, delimiters, [&](const std::string_view value) {
    found = found || token == value;
  });

  return found;
}

int execute_lua(req_state& state, const request_user& observed, RGWOp& operation,
                const lua::context context)
{
  if (!state.cct->_conf.get_val<bool>("rgw_lua_enable")) {
    return 0;
  }
  const auto& scripts = state.penv.native_requests.lua;
  if (!scripts) {
    return -EIO;
  }
  const auto [code, ret] = scripts.read(&state, state.yield, state.bucket_tenant, context);
  if (-ENOENT == ret) {
    return 0;
  }
  if (ret < 0) {
    ldpp_dout_fmt(&operation, 5, "WARNING: failed to read Lua script. error: {}", ret);
    return 0;
  }
  int result = 0;
  const rgw_user empty;
  const auto* user = observed.authenticated ? &observed.info.user_id : &empty;
  if (const auto ret = lua::request::execute(state.penv.rest, state.penv.olog.get(),
        &state, &operation, code, result, scripts.configure_path, user); ret < 0) {
    ldpp_dout_fmt(&operation, 5, "WARNING: failed to execute Lua script. error: {}", ret);
  }
  return -EPERM == result ? result : 0;
}

bool supports_native_request(const RGWProcessEnv& env, const RGWEnv& request,
                             const std::string& prefix, const DoutPrefixProvider& dpp)
{
  if (!env.native_requests || !env.ratelimiting || !env.rest ||
      !prefix.empty()) {
    return false;
  }

  const std::string_view uri {request.get("REQUEST_URI", "")};
  const std::string_view method {request.get("REQUEST_METHOD", "")};
  if ((method != "GET" && method != "HEAD" && method != "DELETE" && method != "PUT" && method != "POST") ||
      uri.empty() || uri.front() != '/') {
    return false;
  }

  const auto path = uri.substr(0, uri.find('?'));
  const auto separator = path.find('/', 1);
  if (separator != path.npos && separator + 1 < path.size()) {
    // Avoid preprocessing ordinary object reads. This is only a cheap admission
    // filter; Ceph's canonical parser below decides which operation is selected.
    // Encoded names remain candidates, so this does not duplicate URL decoding.
    const auto possible_view = [method](const std::string_view query) {
      return query.contains('%') || query.contains("acl") ||
        (method == "POST" && query.contains("uploads")) ||
        ((method == "GET" || method == "HEAD" || method == "DELETE" || method == "POST") &&
         query.contains("uploadId")) ||
        (method == "DELETE" && query.contains("tagging")) ||
        (method == "PUT" && (query.contains("tagging") || query.contains("retention") || query.contains("legal-hold"))) ||
        (method == "GET" && (query.contains("tagging") ||
          query.contains("retention") || query.contains("legal-hold")));
    };
    const bool possible_put = "PUT" == method && route_enabled(dpp, request_route::put_object);
    const bool possible_read = ("GET" == method || "HEAD" == method) &&
      route_enabled(dpp, request_route::get_object);
    const bool possible_erase = "DELETE" == method &&
      route_enabled(dpp, request_route::delete_object);
    if (!possible_put && !possible_read && !possible_erase && !possible_view(request.get("QUERY_STRING", "")) &&
        !possible_view(uri.substr(path.size()))) {
      return false;
    }
  }

  const auto *authorization = request.get("HTTP_AUTHORIZATION");
  if (!authorization ||
      !(std::string_view {authorization}.starts_with("AWS ") ||
        std::string_view {authorization}.starts_with("AWS4-HMAC-SHA256 ")) ||
      request.exists("HTTP_X_AMZ_SECURITY_TOKEN") ||
      request.exists("HTTP_X_AMZ_S3SESSION_TOKEN") ||
      request.exists("HTTP_X_AMZ_ACCOUNT_ID") || request.exists("HTTP_ORIGIN") ||
      request.exists("HTTP_TRANSFER_ENCODING") ||
      request.exists("HTTP_X_AMZ_MFA") || request.exists("HTTP_X_RGW_CACHE_REQUEST") ||
      request.exists("HTTP_RGWX_SHARD_ID")) {
    return false;
  }

  const auto& conf = dpp.get_cct()->_conf;
  if ((conf.get_val<bool>("rgw_lua_enable") && !env.native_requests.lua) ||
      request.get_enable_ops_log() || request.get_enable_usage_log() ||
      conf.get_val<bool>("rgw_use_opa_authz") ||
      !conf.get_val<bool>("rgw_s3_auth_use_rados") ||
      conf.get_val<bool>("rgw_s3_auth_use_keystone") ||
      conf.get_val<bool>("rgw_s3_auth_use_ldap")) {
    return false;
  }

  if (!conf.with_val<std::string>("rgw_enable_apis", [](const auto& value) {
        return contains_configured_token(value, ";,= \t", "s3");
      })) {
    return false;
  }

  if (!conf.with_val<std::string>("rgw_s3_auth_order", [](const auto& value) {
        return contains_configured_token(value, ", ", "local");
      })) {
    return false;
  }

  return true;
}

#ifdef WITH_RADOSGW_RADOS
bool supports_plain_put(const req_state& state)
{
  const auto& request = *state.info.env;
  if (!state.length ||
      !std::string_view {request.get("HTTP_AUTHORIZATION", "")}.starts_with("AWS4-HMAC-SHA256 ") ||
      request.exists("HTTP_X_AMZ_RDMA_TOKEN") ||
      request.exists("HTTP_X_AMZ_DECODED_CONTENT_LENGTH") || request.exists("HTTP_X_AMZ_TRAILER") ||
      !state.info.crypt_attribute_map.empty() ||
      contains_configured_token(request.get("HTTP_CONTENT_ENCODING", ""), ", ", "aws-chunked") ||
      rgw::auth::s3::is_v4_payload_streamed(rgw::auth::s3::get_v4_exp_payload_hash(state.info)) ||
      !route_enabled(state, request_route::put_object)) {
    return false;
  }

  if (!state.cct->_conf.with_val<std::string>("rgw_crypt_default_encryption_key",
        [](const auto& key) { return key.empty(); })) {
    return false;
  }

  for (const auto& [name, value] : state.info.args.get_params()) {
    if ("format" != name && "pretty" != name && "x-id" != name) { return false; }
  }
  const auto& rados = state.penv.salad_rados->get();
  return rados.svc.zone && integration::supports_rados_object_write(
    rados, integration::object_write_route_features_for(state));
}
#endif

std::expected<bool, int> prepare_bucket(req_state& state, const request_user& observed,
  RGWOp& operation, std::optional<direct::bucket_binding>& direct_binding)
{
#ifdef WITH_RADOSGW_RADOS
  if (!state.penv.site || !state.penv.salad_rados) {
    return std::unexpected(-EIO);
  }

  auto& rados = state.penv.salad_rados->get();
  const auto type = operation.get_type();
  const bool prepares_write = RGW_OP_INIT_MULTIPART == type || RGW_OP_PUT_OBJ == type ||
    RGW_OP_COPY_OBJ == type;
  const rgw_bucket requested {state.bucket_tenant, state.bucket_name};
  auto direct = attachment::find_direct_bucket(state, rados, requested, state.yield);
  if (!direct) {
    return std::unexpected(-ENOTSUP == direct.error() ? -ERR_NOT_IMPLEMENTED : direct.error());
  }
  if (RGW_OP_COPY_OBJ == type) {
    const auto source = static_cast<attachment::s3::copy_direct_object&>(operation).prepare_source(
      static_cast<bool>(*direct), state.yield);
    if (source < 0) { return std::unexpected(source); }
    if (0 == source) { return false; }
  }
  static constexpr std::array bucket_reads {RGW_OP_GET_ACLS, RGW_OP_GET_BUCKET_LOCATION,
    RGW_OP_GET_BUCKET_VERSIONING, RGW_OP_GET_BUCKET_POLICY, RGW_OP_GET_BUCKET_POLICY_STATUS,
    RGW_OP_GET_BUCKET_TAGGING, RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK, RGW_OP_GET_BUCKET_ENCRYPTION,
    RGW_OP_GET_BUCKET_OWNERSHIP_CONTROLS, RGW_OP_GET_BUCKET_OBJ_LOCK, RGW_OP_GET_BUCKET_LOGGING,
    RGW_OP_GET_BUCKET_REPLICATION, RGW_OP_GET_BUCKET_WEBSITE};
  static constexpr std::array bucket_writes {RGW_OP_PUT_ACLS, RGW_OP_PUT_BUCKET_POLICY,
    RGW_OP_DELETE_BUCKET_POLICY, RGW_OP_PUT_BUCKET_TAGGING, RGW_OP_DELETE_BUCKET_TAGGING,
    RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK, RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK};

  const auto object_metadata = !state.object_key.empty() &&
    (RGW_OP_GET_ACLS == type || RGW_OP_GET_OBJ_TAGGING == type || RGW_OP_PUT_ACLS == type ||
      RGW_OP_PUT_OBJ_TAGGING == type || RGW_OP_DELETE_OBJ_TAGGING == type);
  if (*direct && ((RGW_OP_GET_OBJ != type && RGW_OP_PUT_OBJ != type && RGW_OP_COPY_OBJ != type &&
      RGW_OP_DELETE_OBJ != type && RGW_OP_STAT_BUCKET != type && RGW_OP_LIST_BUCKET != type &&
      RGW_OP_DELETE_BUCKET != type && RGW_OP_DELETE_MULTI_OBJ != type && !object_metadata &&
      !(state.object_key.empty() && (std::ranges::contains(bucket_reads, type) ||
        std::ranges::contains(bucket_writes, type)))) ||
      state.cct->_conf.get_val<bool>("rgw_lua_enable"))) {
    return std::unexpected(-ERR_NOT_IMPLEMENTED);
  }
  if (!*direct && (RGW_OP_DELETE_MULTI_OBJ == type || RGW_OP_GET_OBJ == type ||
      RGW_OP_DELETE_OBJ == type || RGW_OP_DELETE_BUCKET == type ||
      (RGW_OP_PUT_OBJ == type && !supports_plain_put(state)))) {
    return false;
  }
  auto resources = [&]() -> std::expected<integration::rados_request_resources, int> {
    if (*direct) {
      direct_binding = std::move((**direct).binding);
      return std::move((**direct).native);
    }

    return integration::resolve_rados_request_resources(state, rados, requested, state.yield);
  }();
  const auto accept = [&] {
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>(std::move(resources->bucket));
    state.bucket_attrs = std::move(resources->bucket_attrs);
    state.bucket_mtime = resources->bucket_mtime;
    state.bucket_exists = true;
  };

  // Native completion emits no Standard logging record. Select required
  // enclosing effects from the observed attributes before any Lua hook:
  if (resources && domain::rgw::needs_bucket_logging_context(
        resources->bucket_attrs, operation.op_mask())) {
    if (RGW_OP_COPY_OBJ == type) { return std::unexpected(-ERR_NOT_IMPLEMENTED); }
    accept();
    return false;
  }
  if (resources &&
      ((prepares_write && resources->bucket_attrs.contains(RGW_ATTR_BUCKET_ENCRYPTION_POLICY)) ||
       (prepares_write && resources->bucket.has_swift_versioning()))) {
    if (RGW_OP_COPY_OBJ == type) { return std::unexpected(-ERR_NOT_IMPLEMENTED); }
    accept();
    return false;
  }
  auto ret = execute_lua(state, observed, operation, lua::context::preRequest);
  if (ret < 0) {
    return std::unexpected(ret);
  }
  if (!resources) {
    return std::unexpected(-ENOENT == resources.error() ? -ERR_NO_SUCH_BUCKET : resources.error());
  }
  accept();

  const auto& bucket = *state.salad_native_bucket;

  // Expected ownership constrains the selected resource before IAM root/admin shortcuts:
  if (direct_binding) {
    if (const auto expected = state.info.env->get("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER")) {
      const auto *user = std::get_if<rgw_user>(&bucket.owner);
      const std::string_view owner = user ? user->id : std::get<rgw_account_id>(bucket.owner);
      if (owner != expected) { return std::unexpected(-EACCES); }
    }
  }

  if (!state.auth.identity->is_admin() && bucket.bucket_suspended()) {
    return std::unexpected(-ERR_BUCKET_SUSPENDED);
  }
  ret = domain::rgw::read_acl(state, state.bucket_attrs, bucket.owner, state.bucket_acl);
  if (ret < 0) {
    return std::unexpected(ret);
  }
  state.bucket_owner = state.bucket_acl.get_owner();

  const auto& site = *state.penv.site;
  const auto& zonegroup = site.get_zonegroup();
  if (const auto* remote = find_zonegroup_by_id(zonegroup, site.get_period(), bucket.zonegroup)) {
    state.zonegroup_endpoint = get_zonegroup_endpoint(*remote);
    state.zonegroup_name = remote->get_name();
  }
  if (!zonegroup.equals(bucket.zonegroup) && type != RGW_OP_GET_BUCKET_LOCATION) {
    return std::unexpected(-ERR_PERMANENT_REDIRECT);
  }

  state.public_access_block = domain::rgw::read_public_access(state.bucket_attrs);
  if ((type == RGW_OP_PUT_ACLS && state.object_key.empty()) || prepares_write) {
    state.bucket_object_ownership = rgw::s3::get_object_ownership(state.bucket_attrs);
  }
  if (prepares_write && !direct_binding) {
    state.dest_placement.storage_class = state.info.storage_class;
    state.dest_placement.inherit_from(bucket.placement_rule);
    if (!rados.svc.zone->get_zone_params().valid_placement(state.dest_placement)) {
      return std::unexpected(-EINVAL);
    }
  }
  if (const auto* account_id = std::get_if<rgw_account_id>(&bucket.owner)) {
    std::map<std::string, ceph::buffer::list> attrs;
    const auto* account_attrs = &observed.account_attrs;
    if (!observed.account || observed.account->id != *account_id) {
      RGWAccountInfo account;
      ceph::real_time mtime;
      RGWObjVersionTracker version;
      ret = rgwrados::account::read(&state, state.yield, *rados.svc.sysobj,
        rados.svc.zone->get_zone_params(), *account_id, account, attrs, mtime, version);
      if (ret < 0) {
        return std::unexpected(ret);
      }
      account_attrs = &attrs;
    }
    state.public_access_block = config_union(state.public_access_block,
      domain::rgw::read_public_access(*account_attrs));
  }
  try
   {
    state.iam_policy = get_iam_policy_from_attr(state.cct, state.bucket_attrs, state.bucket_tenant);
   }
  catch (const std::exception& error)
   {
    ldpp_dout_fmt(&state, 0, "native bucket policy read failed: {}", error.what());
    if (!state.auth.identity->is_admin()) {
      return std::unexpected(-EACCES);
    }
   }
  return true;
#else
  return std::unexpected(-ENOTSUP);
#endif
}

void initialize_request_ids(req_state& state)
{
  auto ids = state.penv.native_requests.ids(state.id);
  state.req_id = std::move(ids.request);
  state.trans_id = std::move(ids.transaction);
  state.host_id = std::move(ids.host);
}

serve_attempt complete_request(req_state& state, const request_user& observed,
  RGWRestfulIO& client, int ret, const std::string_view feature, std::string *user_name,
  ceph::coarse_real_clock::duration *latency, int *http_status, RGWOp *operation = nullptr)
{
  if (state.req_id.empty()) {
    initialize_request_ids(state);
  }
  // An accepted request completes here; no result or error falls back to SAL:
  ldpp_dout_fmt(&state, 30, "serving route=native feature={}",
    feature);
  perfcounter->inc(l_rgw_req);

  if (!state.content_started && ret < 0) {
    if (-ENOENT == ret && operation && operation->has_salad_metadata_result()) {
      dump_header(&state, "x-amz-delete-marker",
        operation->salad_metadata_is_delete_marker() ? "true" : "false");
    }
    abort_early(&state, nullptr, ret, nullptr, state.yield);
  }
  if (state.trace) {
    state.trace->SetAttribute(tracing::rgw::OP_RESULT, ret);
    state.trace->SetAttribute(tracing::rgw::HOST_ID, state.host_id);
    state.trace->SetAttribute(tracing::rgw::USER_ID, observed.info.user_id.id);
    if (const auto* bucket = state.get_bucket_info()) {
      state.trace->SetAttribute(tracing::rgw::BUCKET_NAME, bucket->bucket.name);
    }
    if (!state.object_key.empty()) {
      state.trace->SetAttribute(tracing::rgw::OBJECT_NAME, state.object_key.name);
    }
  }

  if (operation) {
    std::ignore = execute_lua(state, observed, *operation, lua::context::postRequest);
  }

  try
   {
    client.complete_request();
   }
  catch (const io::Exception& error)
   {
    ret = -error.code().value();
   }

  if (user_name && state.auth.identity && !observed.info.user_id.empty()) {
    *user_name = observed.info.user_id.to_str();
  }
  if (latency) {
    *latency = state.time_elapsed();
  }
  if (http_status) {
    *http_status = state.err.http_ret;
  }

  return {ret < 0 ? serve_status::failed : serve_status::served, ret};
}

} // anonymous namespace

serve_attempt try_process_request(req_state& state, request_user& observed,
  const std::string& frontend_prefix, RGWRestfulIO& client, optional_yield y,
  dmclock::Scheduler *scheduler, std::string *user_name,
  ceph::coarse_real_clock::duration *latency, int *http_status)
{
  const auto& env = state.penv;
  const DoutPrefix dpp {g_ceph_context, ceph_subsys_rgw, "native request: "};
  if (!supports_native_request(env, client.get_env(), frontend_prefix, dpp)) {
    return {};
  }

  state.yield = y;
  state.ratelimit_data = env.ratelimiting->get_active();
  int ret = RGWREST::preprocess(&state, &client);
  if (ret < 0) {
    return complete_request(state, observed, client, ret, "request", user_name, latency, http_status);
  }
  state.salad_rest_preprocessed = true;
  const auto put_request = std::string_view {state.info.method} == "PUT";
  const auto post_request = std::string_view {state.info.method} == "POST";
  if ((!put_request && !post_request && state.content_length != 0) ||
      !dynamic_cast<RGWRESTMgr_S3 *>(env.rest->get_manager(&state, frontend_prefix)) ||
      0 != (state.prot_flags & RGW_REST_WEBSITE)) {
    return {};
  }

  // The established S3 parser can identify a bucket without creating SAL handles:
  auto relative = std::string_view {state.relative_uri};
  if (!relative.starts_with('/')) {
    return {};
  }
  relative.remove_prefix(1);
  if (relative.ends_with('/')) {
    relative.remove_suffix(1);
  }
  const auto bucket_request = !relative.empty();
  const auto delete_request = std::string_view {state.info.method} == "DELETE";
  const auto head_request = std::string_view {state.info.method} == "HEAD";
  if ((head_request || delete_request || put_request || post_request) && !bucket_request) {
    return {};
  }
  if (!bucket_request && !env.owner_buckets) {
    return {};
  }
#ifdef WITH_RADOSGW_RADOS
  if (bucket_request && (!env.salad_rados ||
      (env.site && !env.site->get_zone().redirect_zone.empty()))) {
    return {};
  }
#else
  if (bucket_request) {
    return {};
  }
#endif
  state.dialect = "s3";
  state.prot_flags = RGW_REST_S3;
  const auto initialized = RGWHandler_REST_S3::init_from_header(nullptr, &state,
    RGWFormat::XML, true);
  if (initialized < 0) {
    return complete_request(state, observed, client, initialized, "request",
      user_name, latency, http_status);
  }
  state.info.init_meta_info(&state, &state.has_bad_meta, state.prot_flags);
  state.salad_s3_initialized = true;
  const auto object_request = !state.object_key.empty();
  const auto abort_upload = delete_request && object_request &&
    !state.info.args.get("uploadId").empty();
  const auto complete_upload = post_request && object_request &&
    !state.info.args.get("uploadId").empty();
  const auto init_upload = post_request && object_request && state.info.args.exists("uploads");
  const auto multipart_control = abort_upload || complete_upload || init_upload;
  const auto erase_objects = post_request && !object_request && state.info.args.exists("delete") &&
    route_enabled(dpp, request_route::multi_delete);
  if (post_request && !complete_upload && !init_upload && !erase_objects) {
    return {};
  }
  if (init_upload && (state.content_length != 0 || !state.info.crypt_attribute_map.empty())) {
    return {};
  }
  const auto delete_object_tags = delete_request && object_request && state.info.args.exists("tagging");
  const auto put_object_tags = put_request && object_request && state.info.args.exists("tagging");
  const auto put_object_retention_request = put_request && object_request && state.info.args.exists("retention");
  const auto put_object_legal_hold_request = put_request && object_request && state.info.args.exists("legal-hold");
  const auto put_object_acl_request = put_request && object_request && state.info.args.exists("acl");
  const auto put_object_attribute = put_object_tags || put_object_retention_request ||
    put_object_legal_hold_request || put_object_acl_request;
  const auto copy_object = put_request && object_request && !put_object_attribute &&
    state.info.env->exists("HTTP_X_AMZ_COPY_SOURCE");
  const bool put_object = put_request && object_request && !put_object_attribute && !copy_object;
  const auto view = [&]() -> std::optional<object_view> {
    if (!object_request || delete_request || put_request || post_request) { return std::nullopt; }
    if (state.info.args.exists("acl")) { return object_view::acl; }
    if (state.info.args.exists("uploadId")) { return std::nullopt; }
    if (state.info.args.exists("tagging")) { return object_view::tagging; }
    if (state.info.args.exists("retention")) { return object_view::retention; }
    if (state.info.args.exists("legal-hold")) { return object_view::legal_hold; }
    return std::nullopt;
  }();
  const auto parts = !delete_request && !put_request && !post_request && object_request && !view &&
    state.info.args.exists("uploadId") &&
    !state.info.args.get("uploadId").empty();
  const auto erase_object = delete_request && object_request && !delete_object_tags &&
    !state.info.args.exists("uploadId") && route_enabled(dpp, request_route::delete_object);
  const auto read_object = object_request && !delete_request && !put_request && !post_request &&
    !view && !parts && route_enabled(dpp, request_route::get_object);
  if (object_request && !put_object && !copy_object && !multipart_control && !delete_object_tags &&
      !put_object_attribute && !parts && !read_object && !erase_object &&
      (!view || (head_request && object_view::acl != view))) {
    return {};
  }
  const auto bucket_operation = bucket_request && !object_request;
  const auto policy_status = bucket_operation && state.info.args.exists("policyStatus");
  const auto versioning = bucket_operation && state.info.args.exists("versioning");
  const auto location = bucket_operation && state.info.args.exists("location");
  const auto policy = bucket_operation && state.info.args.exists("policy");
  const auto encryption = bucket_operation && state.info.args.exists("encryption");
  const auto ownership = bucket_operation && state.info.args.exists("ownershipControls");
  const auto website = bucket_operation && state.info.args.sub_resource_exists("website");
  const auto object_lock = bucket_operation && state.info.args.exists("object-lock");
  const auto replication = bucket_operation && state.info.args.exists("replication");
  const auto acl = bucket_operation && state.info.args.exists("acl");
  const auto tagging = bucket_operation && state.info.args.exists("tagging");
  const auto public_access = bucket_operation && state.info.args.exists("publicAccessBlock");
  const auto logging = bucket_operation && state.info.args.sub_resource_exists("logging");
  const auto uploads = bucket_operation && !head_request && state.info.args.exists("uploads");
  const auto head = bucket_operation && head_request && !acl;
  const auto erase_bucket = delete_request && bucket_operation && !tagging && !public_access &&
    !policy && !encryption && !ownership && !website && route_enabled(dpp, request_route::delete_bucket);
  if (delete_request && !abort_upload && !delete_object_tags && !erase_object && !erase_bucket && (object_request ||
      (!tagging && !public_access && !policy && !encryption && !ownership && !website))) {
    return {};
  }
  if (put_request && !put_object && !copy_object && !put_object_attribute && (object_request ||
      (!versioning && !tagging && !public_access && !policy && !acl &&
       !encryption && !ownership && !website && !object_lock))) {
    return {};
  }
  if (website && !state.cct->_conf->rgw_enable_static_website) {
    return {};
  }

  const auto bucket_configuration = policy_status || versioning || location || policy ||
    encryption || ownership || website || object_lock || replication || acl || tagging || public_access ||
    head || logging || uploads;
  const auto feature = erase_objects ? "multi_delete" : erase_bucket ? "delete_bucket"
    : erase_object ? "delete_object" : read_object ? "get_object"
    : copy_object ? "copy_object" : put_object ? "put_object"
    : put_object_tags ? "put_object_tagging"
    : put_object_retention_request ? "put_object_retention"
    : put_object_legal_hold_request ? "put_object_legal_hold"
    : put_object_acl_request ? "put_object_acl"
    : put_request ? versioning ? "put_bucket_versioning"
    : tagging ? "put_bucket_tagging" : policy ? "put_bucket_policy" : acl ? "put_bucket_acl"
    : encryption ? "put_bucket_encryption" : ownership ? "put_bucket_ownership_controls"
    : website ? "put_bucket_website" : object_lock ? "put_bucket_object_lock" : "put_public_access_block"
    : abort_upload ? "abort_multipart" : complete_upload ? "complete_multipart" : init_upload ? "init_multipart"
    : delete_object_tags ? "delete_object_tagging" : delete_request
    ? tagging ? "delete_bucket_tagging" : policy ? "delete_bucket_policy"
    : encryption ? "delete_bucket_encryption" : ownership ? "delete_bucket_ownership_controls"
    : website ? "delete_bucket_website" : "delete_public_access_block"
    : parts ? "list_parts" : view ? object_view::acl == view ? "get_object_acl"
    : object_view::tagging == view ? "get_object_tagging"
    : object_view::retention == view ? "get_object_retention" : "get_object_legal_hold"
    : !bucket_request ? "list_buckets" : head ? "head_bucket"
    : uploads ? "list_multipart_uploads"
    : logging ? "get_bucket_logging" : location ? "get_bucket_location"
    : versioning ? "get_bucket_versioning"
    : policy_status ? "bucket_policy_status" : policy ? "get_bucket_policy"
    : encryption ? "get_bucket_encryption"
    : ownership ? "get_bucket_ownership_controls" : website ? "get_bucket_website"
    : object_lock ? "get_bucket_object_lock"
    : replication ? "get_bucket_replication" : acl ? "get_bucket_acl"
    : tagging ? "get_bucket_tagging" : public_access ? "get_public_access_block" : "list_objects";
  if (!state.info.args.get_sys_params().empty() ||
      (bucket_request && !bucket_configuration && !view && !parts && !multipart_control &&
       !delete_object_tags && !put_object_attribute && !read_object && RGWFormat::XML != state.format)) {
    return {};
  }
  for (const auto& [name, value] : state.info.args.get_params()) {
    if (read_object || put_object || copy_object || erase_object || "x-id" == name) {
      continue;
    }
    if (head_request && !parts && name != "acl" && name != "format" && name != "pretty" &&
        !(view && name == "versionId")) {
      return {};
    }
    const auto owner_argument = name == "max-buckets" || name == "continuation-token";
    const auto object_argument = name == "prefix" || name == "delimiter" ||
      name == "max-keys" || name == "marker" || name == "key-marker" ||
      name == "version-id-marker" || name == "versions" || name == "list-type" ||
      name == "continuation-token" || name == "start-after" || name == "fetch-owner" ||
      name == "encoding-type";
    const auto supported_argument = put_object ? false
      : erase_objects ? name == "delete"
      : multipart_control ? name == (init_upload ? "uploads" : "uploadId") : put_object_attribute
      ? name == "versionId" || (put_object_tags ? name == "tagging"
          : put_object_retention_request ? name == "retention"
          : put_object_legal_hold_request ? name == "legal-hold" : name == "acl")
      : put_request
      ? (versioning ? name == "versioning" : tagging ? name == "tagging"
         : policy ? name == "policy" : acl ? name == "acl" : encryption ? name == "encryption"
         : ownership ? name == "ownershipControls" : website ? name == "website"
         : object_lock ? name == "object-lock" : name == "publicAccessBlock")
      : delete_request
      ? (delete_object_tags ? name == "tagging" || name == "versionId"
         : tagging ? name == "tagging" : policy ? name == "policy" : encryption ? name == "encryption"
         : ownership ? name == "ownershipControls" : website ? name == "website" : name == "publicAccessBlock")
      : parts ? name == "uploadId" ||
      name == "part-number-marker" || name == "max-parts"
      : view ? name == "versionId" ||
      (object_view::acl == view && name == "acl") ||
      (object_view::tagging == view && name == "tagging") ||
      (object_view::retention == view && name == "retention") ||
      (object_view::legal_hold == view && name == "legal-hold")
      : uploads ? name == "uploads" || name == "prefix" || name == "delimiter" ||
        name == "max-uploads" || name == "key-marker" || name == "upload-id-marker" ||
        name == "encoding-type"
      : head ? false : logging ? name == "logging"
      : location ? name == "location"
      : versioning ? name == "versioning"
      : policy ? name == "policy"
      : policy_status ? name == "policyStatus"
      : encryption ? name == "encryption"
      : ownership ? name == "ownershipControls"
      : website ? name == "website"
      : object_lock ? name == "object-lock"
      : replication ? name == "replication"
      : acl ? name == "acl"
      : tagging ? name == "tagging"
      : public_access ? name == "publicAccessBlock"
      : bucket_request ? object_argument : owner_argument;
    if (name != "format" && name != "pretty" && !supported_argument) {
      return {};
    }
  }
  const auto v2 = "2" == state.info.args.get("list-type");
  if (bucket_request && v2 && state.info.args.exists("versions")) {
    return {};
  }

#ifdef WITH_RADOSGW_RADOS
  if (multipart_control && (!y || !route_enabled(dpp, request_route::multipart) ||
      !env.salad_rados->get().svc.zone || !integration::supports_rados_multipart_route(
        env.salad_rados->get(), integration::multipart_route_features_for(state)))) {
    return {};
  }
#endif

  if (init_upload || put_object || copy_object) {
    integration::prepare_s3_write_headers(state);
  }
  initialize_request_ids(state);

#ifdef WITH_RADOSGW_RADOS
  using PutObject = attachment::s3::put_direct_object;
  using ListBucket = attachment::s3::list_direct_bucket<RGWListBucket_ObjStore_S3>;
  using ListBucketV2 = attachment::s3::list_direct_bucket<RGWListBucket_ObjStore_S3v2>;
#else
  using PutObject = RGWPutObj_ObjStore_S3;
  using ListBucket = RGWListBucket_ObjStore_S3;
  using ListBucketV2 = RGWListBucket_ObjStore_S3v2;
#endif
  using Operations = std::variant<RGWListBuckets_ObjStore_S3, ListBucket,
    ListBucketV2, bucket_policy_status, get_bucket_versioning, get_bucket_location,
    get_bucket_policy, get_bucket_encryption, get_bucket_ownership_controls,
    get_bucket_website, get_bucket_object_lock, get_bucket_replication, get_bucket_acl,
    get_bucket_tagging, get_public_access_block, head_bucket, get_bucket_logging,
    get_object_acl, get_object_tagging, get_object_retention, get_object_legal_hold,
    list_multipart_uploads, list_parts, delete_bucket_tagging, delete_public_access_block,
    delete_object_tagging, put_bucket_tagging, put_public_access_block, put_bucket_versioning,
    put_object_tagging, put_object_retention, put_object_legal_hold, put_object_acl,
    attachment::s3::put_bucket_policy, attachment::s3::delete_bucket_policy,
    attachment::s3::put_bucket_acl, attachment::s3::put_bucket_encryption,
    attachment::s3::delete_bucket_encryption, attachment::s3::put_bucket_ownership,
    attachment::s3::delete_bucket_ownership, attachment::s3::put_bucket_website,
    attachment::s3::delete_bucket_website, attachment::s3::put_bucket_object_lock,
    RGWAbortMultipart_ObjStore_S3, RGWCompleteMultipart_ObjStore_S3, RGWInitMultipart_ObjStore_S3,
    PutObject
#ifdef WITH_RADOSGW_RADOS
    , attachment::s3::get_direct_object, attachment::s3::delete_direct_object,
      attachment::s3::delete_direct_bucket, attachment::s3::delete_direct_objects,
      attachment::s3::copy_direct_object
#endif
    >;
  auto operations = [&]() -> Operations {
#ifdef WITH_RADOSGW_RADOS
    if (copy_object) {
      return Operations {std::in_place_type<attachment::s3::copy_direct_object>};
    }
    if (erase_objects) {
      return Operations {std::in_place_type<attachment::s3::delete_direct_objects>};
    }
    if (erase_bucket) {
      return Operations {std::in_place_type<attachment::s3::delete_direct_bucket>};
    }
    if (erase_object) {
      return Operations {std::in_place_type<attachment::s3::delete_direct_object>};
    }
    if (read_object) {
      return Operations {std::in_place_type<attachment::s3::get_direct_object>, !head_request};
    }
#endif
    if (put_object) { return Operations {std::in_place_type<PutObject>}; }
    if (abort_upload) { return Operations {std::in_place_type<RGWAbortMultipart_ObjStore_S3>}; }
    if (complete_upload) { return Operations {std::in_place_type<RGWCompleteMultipart_ObjStore_S3>}; }
    if (init_upload) { return Operations {std::in_place_type<RGWInitMultipart_ObjStore_S3>}; }
    if (put_object_tags) { return Operations {std::in_place_type<put_object_tagging>}; }
    if (put_object_retention_request) { return Operations {std::in_place_type<put_object_retention>}; }
    if (put_object_legal_hold_request) { return Operations {std::in_place_type<put_object_legal_hold>}; }
    if (put_object_acl_request) { return Operations {std::in_place_type<put_object_acl>}; }
    if (put_request && policy) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_policy>};
    }
    if (put_request && acl) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_acl>};
    }
    if (put_request && encryption) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_encryption>};
    }
    if (put_request && ownership) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_ownership>};
    }
    if (put_request && website) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_website>};
    }
    if (put_request && object_lock) {
      return Operations {std::in_place_type<attachment::s3::put_bucket_object_lock>};
    }
    if (put_request && versioning) {
      return Operations {std::in_place_type<put_bucket_versioning>};
    }
    if (put_request && tagging) {
      return Operations {std::in_place_type<put_bucket_tagging>};
    }
    if (put_request) {
      return Operations {std::in_place_type<put_public_access_block>};
    }
    if (delete_object_tags) {
      return Operations {std::in_place_type<delete_object_tagging>};
    }
    if (delete_request && policy) {
      return Operations {std::in_place_type<attachment::s3::delete_bucket_policy>};
    }
    if (delete_request && encryption) {
      return Operations {std::in_place_type<attachment::s3::delete_bucket_encryption>};
    }
    if (delete_request && ownership) {
      return Operations {std::in_place_type<attachment::s3::delete_bucket_ownership>};
    }
    if (delete_request && website) {
      return Operations {std::in_place_type<attachment::s3::delete_bucket_website>};
    }
    if (delete_request && tagging) {
      return Operations {std::in_place_type<delete_bucket_tagging>};
    }
    if (delete_request) {
      return Operations {std::in_place_type<delete_public_access_block>};
    }
    if (parts) {
      return Operations {std::in_place_type<list_parts>};
    }
    if (object_view::acl == view) {
      return Operations {std::in_place_type<get_object_acl>};
    }
    if (object_view::tagging == view) {
      return Operations {std::in_place_type<get_object_tagging>};
    }
    if (object_view::retention == view) {
      return Operations {std::in_place_type<get_object_retention>};
    }
    if (object_view::legal_hold == view) {
      return Operations {std::in_place_type<get_object_legal_hold>};
    }
    if (!bucket_request) {
      return Operations {std::in_place_type<RGWListBuckets_ObjStore_S3>};
    }
    if (head) {
      return Operations {std::in_place_type<head_bucket>, observed.info};
    }
    if (uploads) {
      return Operations {std::in_place_type<list_multipart_uploads>};
    }
    if (logging) {
      return Operations {std::in_place_type<get_bucket_logging>};
    }
    if (location) {
      return Operations {std::in_place_type<get_bucket_location>};
    }
    if (versioning) {
      return Operations {std::in_place_type<get_bucket_versioning>};
    }
    if (policy_status) {
      return Operations {std::in_place_type<bucket_policy_status>};
    }
    if (policy) {
      return Operations {std::in_place_type<get_bucket_policy>};
    }
    if (encryption) {
      return Operations {std::in_place_type<get_bucket_encryption>};
    }
    if (ownership) {
      return Operations {std::in_place_type<get_bucket_ownership_controls>};
    }
    if (website) {
      return Operations {std::in_place_type<get_bucket_website>};
    }
    if (object_lock) {
      return Operations {std::in_place_type<get_bucket_object_lock>};
    }
    if (replication) {
      return Operations {std::in_place_type<get_bucket_replication>};
    }
    if (acl) {
      return Operations {std::in_place_type<get_bucket_acl>};
    }
    if (tagging) {
      return Operations {std::in_place_type<get_bucket_tagging>};
    }
    if (public_access) {
      return Operations {std::in_place_type<get_public_access_block>};
    }
    if (v2) {
      return Operations {std::in_place_type<ListBucketV2>};
    }
    return Operations {std::in_place_type<ListBucket>};
  }();
  auto& operation = std::visit([](auto& selected) -> RGWOp& { return selected; }, operations);
  state.op_type = operation.get_type();
  operation.init(nullptr, &state, nullptr);
  std::optional<direct::bucket_binding> direct_binding;
  dmclock::SchedulerCompleter scheduled;
  ret = 0;
  const auto schedule = [&] {
    if (!scheduler) {
      return 0;
    }
    auto result = scheduler->schedule_request(operation.dmclock_client(), {},
      req_state::Clock::to_double(state.time), operation.dmclock_cost(), y);
    scheduled = std::move(result.second);
    return -EAGAIN == result.first ? -ERR_RATE_LIMITED : result.first;
  };

  try
   {
    if (!bucket_request) {
      ret = schedule();
    }
    if (0 <= ret) {
      ret = domain::rgw::authenticate_request(state, observed,
        put_request || complete_upload || erase_objects ? domain::rgw::request_payload::buffered
          : domain::rgw::request_payload::empty);
      // Extended system requests defer before bucket observation or a response:
      if (0 <= ret && bucket_request && state.system_request) {
        return {};
      }
    }
    if (0 <= ret) {
      ret = rgw_validate_tenant_name(state.auth.identity->get_tenant());
    }
    if (0 <= ret) {
      ret = rgw_parse_url_bucket(state.init_state.url_bucket,
        state.auth.identity->get_tenant(), state.bucket_tenant, state.bucket_name);
      if (0 <= ret) {
        ret = rgw_validate_tenant_name(state.bucket_tenant);
      }
      state.trace_enabled = tracing::rgw::tracer.is_enabled();
    }
    if (0 <= ret && observed.info.suspended) {
      ret = -ERR_USER_SUSPENDED;
    }
    if (0 <= ret && (read_object || erase_object || put_object || copy_object || view || parts || multipart_control ||
                    delete_object_tags || put_object_attribute)) {
      ret = RGWHandler_REST::validate_object_name(state.object_key.name);
    }
    if (0 <= ret && bucket_request) {
      const auto prepared = prepare_bucket(state, observed, operation, direct_binding);
      if (prepared && !*prepared) {
        return {};
      }
      ret = prepared ? 0 : prepared.error();
#ifdef WITH_RADOSGW_RADOS
      if (0 <= ret && direct_binding &&
          (read_object || put_object || copy_object || erase_object || erase_objects ||
           RGW_OP_LIST_BUCKET == operation.get_type() ||
           RGW_OP_DELETE_BUCKET == operation.get_type())) {
        ret = std::visit([&](auto& selected) {
          if constexpr (requires { selected.bind_direct(env.salad_rados->get(), *direct_binding); }) {
            selected.bind_direct(env.salad_rados->get(), std::move(*direct_binding));
            return 0;
          }

          if constexpr (requires { selected.bind_direct(
              *env.salad_rados->get().get_rados_handle(), *direct_binding); }) {
            selected.bind_direct(*env.salad_rados->get().get_rados_handle(),
              std::move(*direct_binding));
            return 0;
          }

          return -EIO;
        }, operations);
      }
#endif
    }
    if (0 <= ret && !bucket_request) {
      ret = execute_lua(state, observed, operation, lua::context::preRequest);
    }
    if (0 <= ret && bucket_request) {
      ret = schedule();
    }
    if (0 <= ret) {
      state.trace = tracing::rgw::tracer.start_trace(operation.name(), state.trace_enabled);
      state.trace->SetAttribute(tracing::rgw::TRANS_ID, state.trans_id);
    }
    if (0 <= ret && (put_object || copy_object || erase_object || erase_objects)) {
      ret = operation.init_processing(y);
    }
    if (0 <= ret && (observed.info.op_mask & operation.op_mask()) != operation.op_mask()) {
      ret = -EPERM;
    }
#ifdef WITH_RADOSGW_RADOS
    if (0 <= ret && (operation.op_mask() & RGW_OP_TYPE_MODIFY)) {
      const auto zone = env.salad_rados->get().svc.zone;
      ret = zone ? (zone->zone_is_writeable() ? 0 : -EPERM) : -EIO;
    }
#endif
    if (0 <= ret) {
      rgw_build_iam_environment(&state);
#ifdef WITH_RADOSGW_RADOS
      if (read_object) {
        ret = std::get<attachment::s3::get_direct_object>(operations).observe_permissions(y);
      }
#endif
      if (parts) {
        ret = std::get<list_parts>(operations).observe_permissions(y).value_or(-ENOTSUP);
        if (-ENODATA == ret) {
          ret = -EACCES;
        }
      }
      if (view || delete_object_tags || put_object_attribute) {
        const integration::object_metadata_route_features features {
          .write_attribute = delete_object_tags || put_object_attribute
        };
#ifdef WITH_RADOSGW_RADOS
        if (direct_binding) {
          ret = domain::rgw::observe_object_permissions(operation, state, std::move(*direct_binding), y);
        }
#endif
        if (!direct_binding) {
          ret = domain::rgw::observe_object_permissions(operation, state, features, y).value_or(-ENOTSUP);
        }
        if (-ENODATA == ret) {
          ret = -EACCES;
        }
      }
    }
    if (0 <= ret) {
      ret = operation.verify_permission(y);
      if ((ret == -EACCES || ret == -EPERM || ret == -ERR_AUTHORIZATION) &&
          state.auth.identity->is_admin()) {
        ret = 0;
      }
    }
    if (0 <= ret) {
      ret = operation.verify_params();
    }
    if (0 <= ret) {
      operation.pre_exec();
      ret = domain::rgw::admit_request_rate(state, observed);
    }
    if (0 <= ret) {
      ret = execute_lua(state, observed, operation, lua::context::postAuth);
    }
    if (0 <= ret) {
      std::visit([&]<class Op>(Op& selected) {
        if constexpr (std::same_as<Op, RGWListBuckets_ObjStore_S3>) {
          selected.execute_native(env.owner_buckets, observed.info.user_id, y);
          return;
        }

        if constexpr (std::derived_from<Op, RGWListBucket>) {
          selected.execute_native(observed.info.user_id, y);
          return;
        }

        if constexpr (requires { selected.execute_native(y, direct_binding); }) {
          selected.execute_native(y, direct_binding);
          return;
        }

        if constexpr (requires { selected.execute_native(y); }) {
          selected.execute_native(y);
          return;
        }

        selected.execute(y);
      }, operations);
      operation.complete();
      ret = operation.get_ret();
    }
   }
  catch (const int error)
   {
    ret = error;
   }
  catch (const buffer::error&)
   {
    ret = -EIO;
   }
  catch (const ceph::crypto::DigestException&)
   {
    ret = -ERR_INVALID_SECRET_KEY;
   }
  catch (const IAM::PolicyParseException&)
   {
    ret = -EPERM;
   }
  catch (const std::exception& error)
   {
    ldpp_dout_fmt(&state, 1, "native request failed: {}", error.what());
    ret = -EIO;
   }

  return complete_request(state, observed, client, ret, feature,
    user_name, latency, http_status, &operation);
}

} // namespace rgw::salad
