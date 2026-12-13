// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_permissions.h"
#include "rgw_s3_metadata.h"
#include "rgw_restore_types.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/counters.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/mutation.h"
#include "salad/implementation/object_metadata.h"
#include "salad/implementation/request_preparation.h"
#include "salad/attachment/sal/rgw_attachment.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/s3/put_object_metadata.h"
#include "salad/attachment/s3/list_parts.h"
#include "salad/implementation/multipart.h"
#include "salad/attachment/sal/owner_buckets.h"
#include <span>
#include <tuple>
#include <cerrno>
#include <array>
#include <concepts>
#include <charconv>
#include <memory>
#include <cstdlib>
#include <sstream>
#include <utility>
#include <exception>
#include <expected>
#include <optional>
#include <string_view>
#include <system_error>

#include <unistd.h>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>
#include <fmt/format.h>

#include "common/dout.h"
#include "rgw_multipart_marker.h"
#include "rgw_read_range.h"
#include "include/scope_guard.h"
#include "common/XMLFormatter.h"
#include "common/Clock.h"
#include "common/armor.h"
#include "common/async/spawn_throttle.h"
#include "common/errno.h"
#include "common/mime.h"
#include "common/utf8.h"
#include "common/ceph_json.h"
#include "common/static_ptr.h"
#include "common/perf_counters_key.h"
#include "rgw_cksum.h"
#include "rgw_multipart_layout.h"
#include "rgw_cksum_digest.h"
#include "rgw_common.h"
#include "common/split.h"
#include "rgw_tracer.h"

#include "rgw_zone.h"
#include "rgw_op.h"
#include "salad/implementation/tagging.h"
#include "rgw_rest.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_acl_swift.h"
#include "driver/rados/rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_log.h"
#include "rgw_multi.h"
#include "rgw_multi_del.h"
#include "rgw_cors.h"
#include "rgw_cors_s3.h"
#include "rgw_rest_conn.h"
#include "rgw_rest_s3.h"
#include "rgw_tar.h"
#include "rgw_client_io.h"
#include "rgw_compression.h"
#include "rgw_role.h"
#include "rgw_tag_s3.h"
#include "rgw_crypt.h"
#include "rgw_perf_counters.h"
#include "rgw_process_env.h"
#include "rgw_notify_event_type.h"
#include "rgw_sal.h"
#include "rgw_torrent.h"
#include "rgw_cksum_pipe.h"
#include "rgw_lua_data_filter.h"
#include "rgw_lua.h"
#include "rgw_lua_request.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_bucket_sync.h"
#include "rgw_bucket_logging.h"
#include "rgw_restore.h"
#include "rgw_restore_waiter.h"

#include "salad/attachment/fdb_metadata_config.h"
// Narrow SALad RGW-edge attachments; implementation is isolated in
// src/rgw/salad so this file does not absorb the experimental machinery.
#include "salad/include/model/data.h"
#include "salad/include/operation/object_access.h"
#include "salad/include/operation/object_read.h"
#include "salad/include/operation/multipart.h"
#include "salad/include/operation/object_listing.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "salad/attachment/serve.h"
#include "salad/attachment/rados/rgw_object_metadata_route.h"
#include "salad/attachment/sal/rgw_attachment.h"
#ifdef WITH_RADOSGW_RADOS
 #include "driver/rados/account.h"
#include "driver/rados/rgw_notify.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_restore_rados.h"
#include "salad/attachment/rados/rgw_bucket_create.h"
#include "salad/attachment/rados/direct_bucket.h"
#include "salad/attachment/rados/rgw_bucket_create_route.h"
#include "salad/attachment/rados/rgw_bucket_delete.h"
#include "salad/attachment/rados/rgw_bucket_public_access.h"
#include "salad/attachment/rados/rgw_bucket_tags.h"
#include "salad/attachment/rados/rgw_bucket_versioning.h"
#include "salad/attachment/rados/rgw_list_objects.h"
#include "salad/attachment/rados/rgw_object_copy.h"
#include "salad/attachment/rados/rgw_object_delete.h"
#include "salad/attachment/rados/rgw_multipart.h"
#include "driver/rados/rgw_multipart.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/implementation/rados_resources.h"
#include "salad/implementation/object_mutation.h"
#endif

#include "services/svc_zone.h"
#include "services/svc_quota.h"
#include "services/svc_sys_obj.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/rgw/cls_rgw_client.h"


#include "include/ceph_assert.h"

#include "compressor/Compressor.h"

#ifdef WITH_ARROW_FLIGHT
#include "rgw_flight.h"
#include "rgw_flight_frontend.h"
#endif

#include "rgw_cuobj.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/rgw_op.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif


namespace datum = ceph::salad::datum;
namespace salad_op = rgw::salad::operation;
namespace salad_integration = rgw::salad::integration;
namespace salad_attachment = rgw::salad::attachment;
namespace salad_data = rgw::salad::data;
namespace salad_api = rgw::salad;

namespace salad_bridge = rgw::salad::plumbing::rgw_bridge;

namespace {

#ifdef WITH_RADOSGW_RADOS
using salad_integration::multipart_route_features_for;
using salad_integration::object_copy_route_features_for;
using salad_integration::object_write_route_features_for;
using salad_integration::uses_vault_managed_bucket_key;

RGWBucketInfo& rados_bucket_for(req_state& state) noexcept
{
  return state.salad_native_bucket
    ? *state.salad_native_bucket
    : state.bucket->get_info();
}

auto rados_multipart_target_for(
  req_state& state,
  const std::string& upload_id) noexcept
  -> salad_integration::rados_multipart_target
{
  return {
    .bucket = rados_bucket_for(state),
    .object = state.object_key,
    .upload_id = upload_id
  };
}

int read_rados_owner_quota(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rgw_owner& owner, RGWQuota& quotas, const optional_yield y)
{
  return std::visit(fu2::overload(
    [&](const rgw_user& uid) {
      RGWUserInfo info;
      const auto ret = rados.ctl.user->get_info_by_uid(&dpp, uid, &info, y);
      if (0 <= ret) {
        quotas = info.quota;
      }

      return ret;
    },
    [&](const rgw_account_id& id) {
      RGWAccountInfo info;
      std::map<std::string, bufferlist> attrs;
      RGWObjVersionTracker version;
      ceph::real_time mtime;
      const auto ret = rgwrados::account::read(&dpp, y, *rados.svc.sysobj,
        rados.svc.zone->get_zone_params(), id, info, attrs, mtime, version);
      if (0 <= ret) {
        quotas = {info.quota, info.bucket_quota};
      }

      return ret;
    }), owner);
}

#endif

int check_object_write_quota(
  DoutPrefixProvider& dpp,
  req_state& state,
  RGWQuota& quota,
  const std::uint64_t size,
  const optional_yield y,
  const bool native_target = false)
{
#ifdef WITH_RADOSGW_RADOS
  if ((native_target || state.salad_native_bucket) && state.penv.salad_rados) {
    return salad_integration::check_rados_object_write_quota(
      dpp, state.penv.salad_rados->get(), rados_bucket_for(state),
      quota, size, y);
  }
#endif

  return state.bucket->check_quota(&dpp, quota, size, y);
}

} // namespace

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace librados;
using ceph::crypto::MD5;
using boost::optional;
using boost::none;

using rgw::ARN;
using rgw::IAM::Effect;
using rgw::IAM::Policy;

static string mp_ns = RGW_OBJ_NS_MULTIPART;
static string shadow_ns = RGW_OBJ_NS_SHADOW;

static void forward_req_info(const DoutPrefixProvider *dpp, CephContext *cct, req_info& info, const std::string& bucket_name);

// this probably should belong in the rgw_iam_policy_keywords, I'll get it to it
// at some point
static constexpr auto S3_EXISTING_OBJTAG = "s3:ExistingObjectTag";
static constexpr auto S3_RESOURCE_TAG = "s3:ResourceTag";
static constexpr auto S3_RUNTIME_RESOURCE_VAL = "${s3:ResourceTag";

// try to parse the xml <Error> response body
bool parse_aws_s3_error(const std::string& input, rgw_err& err)
{
  RGWXMLParser parser;
  if (!parser.init()) {
    return false;
  }
  if (!parser.parse(input.c_str(), input.length(), 1)) {
    return false;
  }
  auto error = parser.find_first("Error");
  if (!error) {
    return false;
  }
  if (auto code = error->find_first("Code"); code) {
    err.err_code = code->get_data();
  }
  if (auto message = error->find_first("Message"); message) {
    err.message = message->get_data();
  }
  return true;
}

// try to parse the json error response body.
static bool parse_json_error(const std::string& input, rgw_err& err)
{
  JSONParser parser;
  if (!parser.parse(input.c_str(), input.length())) {
    return false;
  }
  JSONObj* error = parser.find_obj("Error");
  if (!error) {
    error = &parser;
  }
  if (auto code = error->find_obj("Code"); code) {
    err.err_code = code->get_data();
  }
  if (auto message = error->find_obj("Message"); message) {
    err.message = message->get_data();
  }
  return true;
}

// parse the error response body. s3/iam/sts use xml, but the admin api
// uses json
static bool parse_error_response(const std::string& input, rgw_err& err)
{
  const auto pos = input.find_first_not_of(" \t\r\n");
  if (pos == std::string::npos) {
    return false;
  }
  switch (input[pos]) {
    case '<':
      return parse_aws_s3_error(input, err);
    case '{':
    case '[':
      return parse_json_error(input, err);
    default:
      return false;
  }
}

int rgw_forward_request_to_master(const DoutPrefixProvider* dpp,
                                  const rgw::SiteConfig& site,
                                  const rgw_owner& effective_owner,
                                  bufferlist* indata, JSONParser* jp,
                                  const req_info& req, rgw_err& err,
                                  optional_yield y)
{
  const auto& period = site.get_period();
  if (!period) {
    return 0; // not multisite
  }
  if (site.is_meta_master()) {
    return 0; // don't need to forward metadata requests
  }
  const auto& pmap = period->period_map;
  auto zg = pmap.zonegroups.find(pmap.master_zonegroup);
  if (zg == pmap.zonegroups.end()) {
    return -EINVAL;
  }
  auto z = zg->second.zones.find(zg->second.master_zone);
  if (z == zg->second.zones.end()) {
    return -EINVAL;
  }
  const RGWAccessKey& creds = site.get_zone_params().system_key;

  bufferlist data;
  if (indata == nullptr) {
    // forward() needs an input bufferlist to set the content-length
    indata = &data;
  }

  // use the master zone's endpoints
  auto conn = RGWRESTConn{dpp->get_cct(), z->second.id, z->second.endpoints,
                          creds, site.get_zonegroup().id, zg->second.api_name};
  bufferlist outdata;
  constexpr size_t max_response_size = 128 * 1024; // we expect a very small response
  auto result = conn.forward(dpp, effective_owner, req,
                             max_response_size, indata, &outdata, y);
  if (!result) {
    return result.error();
  }
  err.http_ret = *result;
  if (err.is_err() && outdata.length()) { // 4xx or 5xx
    std::ignore = parse_error_response(rgw_bl_str(outdata), err);
  }
  int ret = rgw_http_error_to_errno(err.http_ret);
  if (ret < 0) {
    return ret;
  }
  if (jp && !jp->parse(outdata.c_str(), outdata.length())) {
    ldpp_dout(dpp, 0) << "failed parsing response from master zonegroup" << dendl;
    return -EINVAL;
  }
  return 0;
}

int RGWGetObj::parse_range(void)
{
  int r = -ERANGE;
  string rs(range_str);
  string ofs_str;
  string end_str;

  ignore_invalid_range = s->cct->_conf->rgw_ignore_get_invalid_range;
  partial_content = false;

  size_t pos = rs.find("bytes=");
  if (pos == string::npos) {
    pos = 0;
    while (isspace(rs[pos]))
      pos++;
    int end = pos;
    while (isalpha(rs[end]))
      end++;
    if (strncasecmp(rs.c_str(), "bytes", end - pos) != 0)
      return 0;
    while (isspace(rs[end]))
      end++;
    if (rs[end] != '=')
      return 0;
    rs = rs.substr(end + 1);
  } else {
    rs = rs.substr(pos + 6); /* size of("bytes=")  */
  }
  pos = rs.find('-');
  if (pos == string::npos)
    goto done;

  partial_content = true;

  ofs_str = rs.substr(0, pos);
  end_str = rs.substr(pos + 1);
  if (end_str.length()) {
    end = atoll(end_str.c_str());
    if (end < 0)
      goto done;
  }

  if (ofs_str.length()) {
    ofs = atoll(ofs_str.c_str());
  } else { // RFC2616 suffix-byte-range-spec
    ofs = -end;
    end = -1;
  }

  if (end >= 0 && end < ofs)
    goto done;

  range_parsed = true;
  return 0;

done:
  if (ignore_invalid_range) {
    partial_content = false;
    ofs = 0;
    end = -1;
    range_parsed = false; // allow retry
    r = 0;
  }

  return r;
}


static int get_user_policy_from_attr(const DoutPrefixProvider *dpp,
				     const map<string, bufferlist>& attrs,
				     RGWAccessControlPolicy& policy    /* out */)
{
  auto i = attrs.find(RGW_ATTR_ACL);
  if (i == attrs.end()) {
    return -ENOENT;
  }
  return salad::rgw::decode_acl(*dpp, i->second, policy);
}

static auto evaluate_object_conditions(
  const salad_op::object_conditions_view& conditions,
  const rgw::sal::Attrs& attrs, const ceph::real_time mtime)
  -> salad_op::object_condition_outcome
{
  std::optional<std::string> etag;
  if (conditions.if_match || conditions.if_none_match) {
    if (const auto found = attrs.find(RGW_ATTR_ETAG); found != attrs.end()) {
      etag.emplace(found->second.to_str());
    }
  }
  return salad_op::evaluate_object_conditions(conditions, {
    .last_modified = std::chrono::sys_time {
      std::chrono::duration_cast<std::chrono::nanoseconds>(mtime.time_since_epoch())
    },
    .etag = etag ? std::optional {std::string_view {*etag}} : std::nullopt
  });
}

static int read_copy_source_conditions(
  const RGWEnv& env, salad_op::object_conditions_view& conditions)
{
  if (const auto match = env.get("HTTP_X_AMZ_COPY_SOURCE_IF_MATCH")) {
    conditions.if_match = match;
  }
  if (const auto match = env.get("HTTP_X_AMZ_COPY_SOURCE_IF_NONE_MATCH")) {
    conditions.if_none_match = match;
  }
  const auto read_time = [&env](const char *header, auto& result) {
    if (const auto field = env.get(header)) {
      ceph::real_time time;
      if (parse_time(field, &time) < 0) { return -EINVAL; }
      result = std::chrono::sys_time {
        std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch())
      };
    }
    return 0;
  };
  if (const auto ret = read_time("HTTP_X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE",
                                  conditions.if_modified_since); ret < 0) {
    return ret;
  }
  return read_time("HTTP_X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE", conditions.if_unmodified_since);
}

static int get_obj_policy_from_attr(const DoutPrefixProvider *dpp,
				    const ACLOwner& bucket_owner,
				    RGWAccessControlPolicy& policy,
                                    string *storage_class,
				    rgw::sal::Object* obj,
                                    optional_yield y, const bool copy_source = false)
{
  bufferlist bl;
  int ret = 0;

  ceph::real_time mtime;
  rgw_obj selected;
  std::unique_ptr<rgw::sal::Object::ReadOp> rop = obj->get_read_op();

  rop->params.lastmod = &mtime;
  if (copy_source) { rop->params.target_obj = &selected; }
  ret = rop->prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }
  obj->set_mtime(mtime);
  if (copy_source && !selected.key.empty() && selected.key.instance != obj->get_instance()) {
    obj->set_instance(selected.key.instance);
  }

  ret = rop->get_attr(dpp, RGW_ATTR_ACL, bl, y);
  if (ret >= 0) {
    ret = salad::rgw::decode_acl(*dpp, bl, policy);
    if (ret < 0)
      return ret;
  } else if (ret == -ENODATA) {
    /* object exists, but policy is broken */
    ldpp_dout(dpp, 0) << "WARNING: couldn't find acl header for object, generating default" << dendl;
    policy.create_default(bucket_owner.id, bucket_owner.display_name);
    ret = 0;
  }

  if (storage_class) {
    bufferlist scbl;
    int r = rop->get_attr(dpp, RGW_ATTR_STORAGE_CLASS, scbl, y);
    if (r >= 0) {
      *storage_class = scbl.to_str();
    } else {
      storage_class->clear();
    }
  }

  return ret;
}

static int read_public_access_conf(const DoutPrefixProvider *dpp,
                                   optional_yield y, rgw::sal::Driver* driver,
                                   const rgw_owner& bucket_owner,
                                   const std::map<std::string, bufferlist>& bucket_attrs,
                                   PublicAccessBlockConfiguration& config,
                                   const std::map<std::string, bufferlist>* observed_attrs = nullptr)
{
  auto bucket_config = salad::rgw::read_public_access(bucket_attrs);

  const auto* account_id = std::get_if<rgw_account_id>(&bucket_owner);
  if (!account_id) {
    config = std::move(bucket_config);
    return 0;
  }

  if (observed_attrs) {
    config = config_union(bucket_config, salad::rgw::read_public_access(*observed_attrs));
    return 0;
  }

  // if the bucket owner is an account, check for account-level config
  RGWAccountInfo account_info;
  std::map<std::string, bufferlist> account_attrs;
  RGWObjVersionTracker objv; // ignored
  int r = driver->load_account_by_id(dpp, y, *account_id, account_info,
                                     account_attrs, objv);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: " << __func__ <<  " failed to load bucket "
        "owner's account=" << *account_id << " with " << cpp_strerror(r) << dendl;
    return r;
  }

  auto account_config = salad::rgw::read_public_access(account_attrs);
  config = config_union(bucket_config, account_config);
  return 0;
}

static int read_bucket_policy(const DoutPrefixProvider *dpp,
                              req_state *s,
                              const RGWBucketInfo& bucket_info,
                              const map<string, bufferlist>& bucket_attrs,
                              RGWAccessControlPolicy& policy,
                              const rgw_bucket& bucket)
{
  if (!s->auth.identity->is_admin() && bucket_info.bucket_suspended()) {
    ldpp_dout(dpp, 0) << "NOTICE: bucket " << bucket_info.bucket.name
        << " is suspended" << dendl;
    return -ERR_BUCKET_SUSPENDED;
  }

  if (bucket.name.empty()) {
    return 0;
  }

  return salad::rgw::read_acl(*dpp, bucket_attrs, bucket_info.owner, policy);
}

static int read_obj_policy(const DoutPrefixProvider *dpp, 
                           rgw::sal::Driver* driver,
                           req_state *s,
                           RGWBucketInfo& bucket_info,
                           map<string, bufferlist>& bucket_attrs,
                           RGWAccessControlPolicy& acl,
                           string *storage_class,
                           boost::optional<Policy>& policy,
                           rgw::sal::Bucket* bucket,
                           rgw::sal::Object* object,
                           optional_yield y,
                           bool copy_src=false)
{
  string upload_id;
  upload_id = s->info.args.get("uploadId");
  std::unique_ptr<rgw::sal::Object> mpobj;
  rgw_obj obj;

  if (!s->auth.identity->is_admin() && bucket_info.bucket_suspended()) {
    ldpp_dout(dpp, 0) << "NOTICE: bucket " << bucket_info.bucket.name
        << " is suspended" << dendl;
    return -ERR_BUCKET_SUSPENDED;
  }

  // when getting policy info for copy-source obj, upload_id makes no sense.
  // 'copy_src' is used to make this function backward compatible.
  if (!upload_id.empty() && !copy_src) {
    /* multipart upload */
    std::unique_ptr<rgw::sal::MultipartUpload> upload;
    upload = bucket->get_multipart_upload(object->get_name(), upload_id);
    mpobj = upload->get_meta_obj();
    mpobj->set_in_extra_data(true);
    object = mpobj.get();
  }
  policy = get_iam_policy_from_attr(s->cct, bucket_attrs, s->bucket_tenant);

  int ret = get_obj_policy_from_attr(
    dpp, copy_src ? ACLOwner {bucket_info.owner, {}} : s->bucket_owner,
    acl, storage_class, object, s->yield, copy_src);
  if (ret == -ENOENT) {
    return salad::rgw::missing_object_result(
      *dpp, *s, bucket_info, bucket_attrs, policy, object->get_name());
  }
  if (ret >= 0 && copy_src) {
    s->resolved_source_object = rgw_resolved_object {
      .key = object->get_key(),
      .size = object->get_size(),
      .mtime = object->get_mtime()
    };
  }

  return ret;
}

#ifdef WITH_RADOSGW_RADOS
static int read_obj_policy(
  const DoutPrefixProvider *dpp, rgw::sal::Driver *driver, req_state *s,
  salad_integration::rados_object_copy_source& source,
  const std::string& requested_key, RGWAccessControlPolicy& acl,
  boost::optional<Policy>& policy, const optional_yield y)
{
  auto& resources = source.resources();
  auto& bucket = resources.bucket;
  if (!s->auth.identity->is_admin() && bucket.bucket_suspended()) {
    return -ERR_BUCKET_SUSPENDED;
  }
  policy = get_iam_policy_from_attr(s->cct, resources.bucket_attrs, s->bucket_tenant);
  auto ret = source.observe(*dpp, y);
  if (-ENOENT == ret) {
    return salad::rgw::missing_object_result(
      *dpp, *s, bucket, resources.bucket_attrs, policy, requested_key);
  }
  if (ret < 0) {
    return ret;
  }
  const auto selected = source.observation();
  ret = salad::rgw::read_acl(*dpp, selected.attrs, bucket.owner, acl);
  if (ret >= 0) {
    s->resolved_source_object = rgw_resolved_object {
      .key = selected.object.key,
      .size = selected.size,
      .mtime = selected.mtime
    };
  }
  return ret;
}
#endif

// try to read swift account acls from the owning user
static int get_swift_owner_account_acl(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       rgw::sal::Driver* driver,
                                       const ACLOwner& owner,
                                       RGWAccessControlPolicy& policy)
{
  // only rgw_user owners support swift acls
  const rgw_user* uid = std::get_if<rgw_user>(&owner.id);
  if (uid == nullptr) {
    return 0;
  }
  if (uid->empty()) {
    return 0;
  }

  std::unique_ptr<rgw::sal::User> user = driver->get_user(*uid);
  int ret = user->read_attrs(dpp, y);
  if (!ret) {
    ret = get_user_policy_from_attr(dpp,
                                    user->get_attrs(), policy);
  }
  if (-ENOENT == ret) {
    /* In already existing clusters users won't have ACL. In such case
     * assuming that only account owner has the rights seems to be
     * reasonable. That allows to have only one verification logic.
     * NOTE: there is small compatibility kludge for global, empty tenant:
     *  1. if we try to reach an existing bucket, its owner is considered
     *     as account owner.
     *  2. otherwise account owner is identity stored in s->owner. */
    policy.create_default(owner.id, owner.display_name);
    ret = 0;
  }
  return ret;
}


/**
 * Get the AccessControlPolicy for an user, bucket or object off of disk.
 * s: The req_state to draw information from.
 * only_bucket: If true, reads the user and bucket ACLs rather than the object ACL.
 * Returns: 0 on success, -ERR# otherwise.
 */
int rgw_build_bucket_policies(RGWOp& op, rgw::sal::Driver *driver,
                              req_state *s, optional_yield y)
{
  const auto *const dpp = &op;
  int ret = 0;

  string bi = s->info.args.get(RGW_SYS_PARAM_PREFIX "bucket-instance");
  if (!bi.empty()) {
    // note: overwrites s->bucket_name, may include a tenant/
    ret = rgw_bucket_parse_bucket_instance(bi, &s->bucket_name, &s->bucket_instance_id, &s->bucket_instance_shard_id);
    if (ret < 0) {
      return ret;
    }
  }

  const RGWZoneGroup& zonegroup = s->penv.site->get_zonegroup();

  /* check if copy source is within the current domain */
  if (!s->src_bucket_name.empty()) {
#ifdef WITH_RADOSGW_RADOS
    if (auto *copy = dynamic_cast<RGWCopyObj*>(&op);
        copy && s->penv.salad_rados && "s3" == s->dialect &&
        salad_api::route_enabled(op, salad_api::request_route::copy_object)) {
      auto resolved = salad_integration::resolve_rados_request_resources(
        op, s->penv.salad_rados->get(),
        rgw_bucket(s->src_tenant_name, s->src_bucket_name), y);
      ret = resolved ? 0 : resolved.error();
      if (resolved) {
        s->local_source = zonegroup.equals(resolved->bucket.zonegroup);
        copy->retain_native_source(
          s->penv.salad_rados->get(), std::move(*resolved));
      }
    } else
#endif
    {
      std::unique_ptr<rgw::sal::Bucket> src_bucket;
      ret = driver->load_bucket(dpp, rgw_bucket(s->src_tenant_name,
                                                s->src_bucket_name),
                                &src_bucket, y);
      if (ret == 0) {
        s->local_source = zonegroup.equals(src_bucket->get_info().zonegroup);
        if (auto* copy = dynamic_cast<RGWCopyObj*>(&op)) {
          copy->retain_source_bucket(std::move(src_bucket));
        }
      }
    }
  }

  // ACLOwner for swift's s->user_acl. may be retargeted to s->bucket_owner
  const ACLOwner* acct_acl_user = &s->owner;

  if (!s->bucket_name.empty()) {
    s->bucket_exists = true;

    const auto requested = rgw_bucket {
      s->bucket_tenant,
      s->bucket_name,
      s->bucket_instance_id
    };

#ifdef WITH_RADOSGW_RADOS
    // Native request resources feed SALAD operations and hydrate compatibility
    // handles for the untouched outer request machinery from the same read:
    if (const auto bound =
          salad_integration::bind_rados_request_resources(
            op, *driver, *s, requested, y);
        !bound) {
      ret = bound.error();
    }

#endif

    /* This is the only place that s->bucket is created. It should never be
     * overwritten. */
    if (!s->get_bucket_info() && 0 == ret) {
      ret = driver->load_bucket(
        dpp, requested, &s->bucket, y);
    }

#ifdef WITH_RADOSGW_RADOS
    if (RGW_OP_COPY_OBJ == op.get_type() && s->bucket) {
      salad_integration::bind_compatibility_object(*driver, *s);
    }
#endif

    if (ret < 0) {
      if (ret != -ENOENT) {
	string bucket_log;
	bucket_log = rgw_make_bucket_entry_name(s->bucket_tenant, s->bucket_name);
	ldpp_dout(dpp, 0) << "NOTICE: couldn't get bucket from bucket_name (name="
	  << bucket_log << ")" << dendl;
	return ret;
      }
      s->bucket_exists = false;
      if (s->op_type == RGW_OP_OPTIONS_CORS) {
        ldpp_dout(dpp, 0) << "NOTICE: RGW_OP_OPTIONS_CORS shouldn't return -ERR_NO_SUCH_BUCKET in case we have a global CORS!" << dendl;
        return 0;
      }
      return -ERR_NO_SUCH_BUCKET;
    }
    if (s->bucket && !rgw::sal::Object::empty(s->object.get())) {
      s->object->set_bucket(s->bucket.get());
    }

    auto& bucket_info = *s->get_bucket_info();

    if (s->bucket) {
      s->bucket_mtime = s->bucket->get_modification_time();
      s->bucket_attrs = s->bucket->get_attrs();
    }

    ret = read_bucket_policy(dpp, s, bucket_info,
			     s->bucket_attrs,
			     s->bucket_acl, bucket_info.bucket);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "failed to read bucket policy, err: "
          << cpp_strerror(ret) << dendl;
      return ret;
    }

    s->bucket_owner = s->bucket_acl.get_owner();
    acct_acl_user = &s->bucket_owner;

    const std::string& bucket_zonegroup_id = bucket_info.zonegroup;

    /* the zonegroup that holds the bucket, which is where any redirect has to
     * point. using the local zonegroup here would send the client back to the
     * endpoint it just used, and clients that follow redirects would loop */
    const RGWZoneGroup* bucket_zonegroup = rgw::find_zonegroup_by_id(
        zonegroup, s->penv.site->get_period(), bucket_zonegroup_id);
    if (bucket_zonegroup) {
      s->zonegroup_endpoint = rgw::get_zonegroup_endpoint(*bucket_zonegroup);
      s->zonegroup_name = bucket_zonegroup->get_name();
    }

    if (!zonegroup.equals(bucket_zonegroup_id)) {
      ldpp_dout(dpp, 0) << "NOTICE: request for data in a different zonegroup ("
          << bucket_zonegroup_id << " != "
          << zonegroup.get_id() << ")" << dendl;
      /* we now need to make sure that the operation actually requires copy source, that is
       * it's a copy operation
       */
      if (driver->get_zone()->get_zonegroup().is_master_zonegroup() && s->system_request) {
        /*If this is the master, don't redirect*/
      } else if (s->op_type == RGW_OP_GET_BUCKET_LOCATION ) {
        /* If op is get bucket location, don't redirect */
      } else if (!s->local_source ||
          (s->op != OP_PUT && s->op != OP_COPY) ||
          rgw::sal::Object::empty(s->object.get())) {
        if (s->zonegroup_endpoint.empty()) {
          ldpp_dout(dpp, 0) << "NOTICE: no endpoint found for zonegroup "
              << bucket_zonegroup_id << ", responding without a redirect "
              "location" << dendl;
        }
        return -ERR_PERMANENT_REDIRECT;
      }
    }

    /* init dest placement */
    s->dest_placement.storage_class = s->info.storage_class;
    s->dest_placement.inherit_from(bucket_info.placement_rule);

    if (!driver->valid_placement(s->dest_placement)) {
      ldpp_dout(dpp, 0) << "NOTICE: invalid dest placement: " << s->dest_placement.to_str() << dendl;
      return -EINVAL;
    }

    const std::map<std::string, bufferlist>* account_attrs = nullptr;
    if (const auto* account_id = std::get_if<rgw_account_id>(&bucket_info.owner);
        account_id && s->user && s->user->get_info().account_id == *account_id) {
      account_attrs = s->salad_account_attrs;
    }
    ret = read_public_access_conf(dpp, y, driver,
                                  bucket_info.owner,
                                  s->bucket_attrs,
                                  s->public_access_block, account_attrs);
    if (ret < 0) {
      return ret;
    }
    s->bucket_object_ownership = rgw::s3::get_object_ownership(s->bucket_attrs);
  }

  /* handle user ACL only for those APIs which support it */
  if (s->dialect == "swift" && !s->user->get_id().empty()) {
    ret = get_swift_owner_account_acl(dpp, y, driver, *acct_acl_user, s->user_acl);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: couldn't get user attrs for handling ACL "
          "(user_id=" << s->user->get_id() << ", ret=" << ret << ")" << dendl;
      return ret;
    }
  }

  try {
    s->iam_policy = get_iam_policy_from_attr(s->cct, s->bucket_attrs, s->bucket_tenant);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 0) << "Error reading IAM Policy: " << e.what() << dendl;

    // This really shouldn't happen. We parse the policy when it's given to us,
    // so a parsing failure here means we broke backward compatibility. The only
    // sensible thing to do in this case is to deny access, because the policy
    // may have.
    //
    // However, the only way for an administrator to repair such a bucket is to
    // send a PutBucketPolicy or DeleteBucketPolicy request as an admin/system
    // user. We can allow such requests, because even if the policy denied
    // access, admin/system users override that error from verify_permission().
    if (!s->auth.identity->is_admin()) {
      ret = -EACCES;
    }
  }

  bool success = driver->get_zone()->get_redirect_endpoint(&s->redirect_zone_endpoint);
  if (success) {
    ldpp_dout(dpp, 20) << "redirect_zone_endpoint=" << s->redirect_zone_endpoint << dendl;
  }

  return ret;
}

/**
 * Get the AccessControlPolicy for a bucket or object off of disk.
 * s: The req_state to draw information from.
 * only_bucket: If true, reads the bucket ACL rather than the object ACL.
 * Returns: 0 on success, -ERR# otherwise.
 */
int rgw_build_object_policies(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
			      req_state *s, bool prefetch_data, optional_yield y)
{
  if (rgw::sal::Object::empty(s->object)) {
    return 0;
  }
  if (!s->bucket_exists) {
    return -ERR_NO_SUCH_BUCKET;
  }

  s->object->set_atomic(true);
  if (prefetch_data) {
    s->object->set_prefetch_data();
  }

  return read_obj_policy(dpp, driver, s, s->bucket->get_info(), s->bucket_attrs,
                         s->object_acl, nullptr, s->iam_policy, s->bucket.get(),
                         s->object.get(), y);
}

static int rgw_iam_remove_objtags(req_state *s,
                                  const rgw::sal::Attrs& attrs,
                                  const bool has_existing_obj_tag,
                                  const bool has_resource_tag) {
  if (!has_existing_obj_tag && !has_resource_tag) {
    return 0;
  }
  auto tags = attrs.find(RGW_ATTR_TAGS);
  if (tags != attrs.end()) {
    RGWObjTags tagset;
    try {
      auto bliter = tags->second.cbegin();
      tagset.decode(bliter);
    } catch (buffer::error& err) {
      ldpp_dout(s, 0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
      return -EIO;
    }
    for (auto& tag: tagset.get_tags()) {
      if (has_existing_obj_tag) {
        vector<std::unordered_multimap<string, string>::iterator> iters;
        string key = "s3:ExistingObjectTag/" + tag.first;
        auto result = s->env.equal_range(key);
        for (auto& it = result.first; it != result.second; ++it)
        {
          if (tag.second == it->second) {
            iters.emplace_back(it);
          }
        }
        for (auto& it : iters) {
          s->env.erase(it);
        }
      }//end if has_existing_obj_tag
      if (has_resource_tag) {
        vector<std::unordered_multimap<string, string>::iterator> iters;
        string key = "s3:ResourceTag/" + tag.first;
        auto result = s->env.equal_range(key);
        for (auto& it = result.first; it != result.second; ++it)
        {
          if (tag.second == it->second) {
            iters.emplace_back(it);
          }
        }
        for (auto& it : iters) {
          s->env.erase(it);
        }
      }//end if has_resource_tag
    }
  }
  return 0;
}

static int rgw_iam_remove_objtags(const DoutPrefixProvider *dpp, req_state* s, rgw::sal::Object* object, bool has_existing_obj_tag, bool has_resource_tag) {
  if (!has_existing_obj_tag && !has_resource_tag) {
    return 0;
  }
  object->set_atomic(true);
  if (const int ret = object->get_obj_attrs(s->yield, dpp); ret < 0) {
    return ret;
  }

  return rgw_iam_remove_objtags(
    s, object->get_attrs(), has_existing_obj_tag, has_resource_tag);
}

void rgw_add_to_iam_environment(rgw::IAM::Environment& e, std::string_view key, std::string_view val){
  // This variant just adds non empty key pairs to IAM env., values can be empty
  // in certain cases like tagging
  if (!key.empty())
    e.emplace(key,val);
}

static int rgw_iam_add_objtags(const DoutPrefixProvider *dpp, req_state* s, rgw::sal::Object* object, bool has_existing_obj_tag, bool has_resource_tag) {
  return salad::rgw::add_iam_tags(*dpp, *s, *object, has_existing_obj_tag, has_resource_tag);
}

static int rgw_iam_add_objtags(const DoutPrefixProvider *dpp, req_state* s, bool has_existing_obj_tag, bool has_resource_tag) {
  if (!rgw::sal::Object::empty(s->object.get())) {
    return rgw_iam_add_objtags(dpp, s, s->object.get(), has_existing_obj_tag, has_resource_tag);
  }
  return 0;
}

int rgw_iam_add_buckettags(const DoutPrefixProvider *, req_state *s) {
  return salad::rgw::add_iam_tags(*s, s->tagset, s->env, s->bucket_attrs, false, true);
}

static void rgw_iam_add_crypt_attrs(rgw::IAM::Environment& e,
                                    const meta_map_t& attrs)
{
  constexpr auto encrypt_attr = "x-amz-server-side-encryption";
  constexpr auto s3_encrypt_attr = "s3:x-amz-server-side-encryption";
  if (auto h = attrs.find(encrypt_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_encrypt_attr, h->second);
  }

  constexpr auto customer_algo_attr = "x-amz-server-side-encryption-customer-algorithm";
  constexpr auto s3_customer_algo_attr = "s3:x-amz-server-side-encryption-customer-algorithm";
  if (auto h = attrs.find(customer_algo_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_customer_algo_attr, h->second);
  }

  constexpr auto kms_attr = "x-amz-server-side-encryption-aws-kms-key-id";
  constexpr auto s3_kms_attr = "s3:x-amz-server-side-encryption-aws-kms-key-id";
  if (auto h = attrs.find(kms_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_kms_attr, h->second);
  }
}

std::tuple<bool, bool> rgw_check_policy_condition(
  const boost::optional<rgw::IAM::Policy>& iam_policy,
  std::span<const rgw::IAM::Policy> identity_policies,
  std::span<const rgw::IAM::Policy> session_policies,
  const bool check_obj_exist_tag)
{
  bool has_existing_obj_tag = false;
  bool has_resource_tag = false;
  const auto inspect = [&](const rgw::IAM::Policy& policy) {
    has_existing_obj_tag = has_existing_obj_tag ||
      (check_obj_exist_tag && policy.has_partial_conditional(S3_EXISTING_OBJTAG));
    has_resource_tag = has_resource_tag || policy.has_partial_conditional(S3_RESOURCE_TAG) ||
      policy.has_partial_conditional_value(S3_RUNTIME_RESOURCE_VAL);
    return (!check_obj_exist_tag || has_existing_obj_tag) && has_resource_tag;
  };

  if (iam_policy) {
    inspect(*iam_policy);
  }
  for (const auto policies : {identity_policies, session_policies}) {
    for (const auto& policy : policies) {
      if (inspect(policy)) { break; }
    }
  }
  return {has_existing_obj_tag, has_resource_tag};
}

std::tuple<bool, bool> rgw_check_policy_condition(
  const DoutPrefixProvider *, req_state *s, const bool check_obj_exist_tag)
{
  return rgw_check_policy_condition(
    s->iam_policy, s->iam_identity_policies, s->session_policies, check_obj_exist_tag);
}

void rgw_build_iam_environment(req_state* s)
{
  const auto& m = s->info.env->get_map();
  auto t = ceph::real_clock::now();
  s->env.emplace("aws:CurrentTime", ceph::to_iso_8601(t));
  s->env.emplace("aws:EpochTime", std::to_string(ceph::real_clock::to_time_t(t)));
  // TODO: This is fine for now, but once we have STS we'll need to
  // look and see. Also this won't work with the IdentityApplier
  // model, since we need to know the actual credential.
  s->env.emplace("aws:PrincipalType", "User");

  auto i = m.find("HTTP_REFERER");
  if (i != m.end()) {
    s->env.emplace("aws:Referer", i->second);
  }

  if (rgw_transport_is_secure(s->cct, *s->info.env)) {
    s->env.emplace("aws:SecureTransport", "true");
  }

  const auto remote_addr_param = s->cct->_conf->rgw_remote_addr_param;
  if (remote_addr_param.length()) {
    i = m.find(remote_addr_param);
  } else {
    i = m.find("REMOTE_ADDR");
  }
  if (i != m.end()) {
    const string* ip = &(i->second);
    string temp;
    if (remote_addr_param == "HTTP_X_FORWARDED_FOR") {
      const auto comma = ip->find(',');
      if (comma != string::npos) {
	temp.assign(*ip, 0, comma);
	ip = &temp;
      }
    }
    s->env.emplace("aws:SourceIp", *ip);
  }

  i = m.find("HTTP_USER_AGENT"); {
  if (i != m.end())
    s->env.emplace("aws:UserAgent", i->second);
  }

  if (s->user) {
    // What to do about aws::userid? One can have multiple access
    // keys so that isn't really suitable. Do we have a durable
    // identifier that can persist through name changes?
    s->env.emplace("aws:username", s->user->get_id().id);
  }

  if (s->auth.identity) {
    s->env.emplace("rgw:subuser", s->auth.identity->get_subuser().c_str());
  }

  i = m.find("HTTP_X_AMZ_SECURITY_TOKEN");
  if (i != m.end()) {
    s->env.emplace("sts:authentication", "true");
  } else {
    s->env.emplace("sts:authentication", "false");
  }
}

void handle_replication_status_header(
    const DoutPrefixProvider *dpp, optional_yield y,
    rgw::sal::Attrs& attrs,
    req_state* s,
    const ceph::real_time &obj_mtime) {
  auto attr_iter = attrs.find(RGW_ATTR_OBJ_REPLICATION_STATUS);
  if (attr_iter != attrs.end() && attr_iter->second.to_str() == "PENDING") {
    if (s->object->is_sync_completed(dpp, y, obj_mtime)) {
      s->object->set_atomic(true);
      rgw::sal::Attrs setattrs, rmattrs;
      bufferlist bl;
      bl.append("COMPLETED");
      setattrs[RGW_ATTR_OBJ_REPLICATION_STATUS] = bl;
      int ret = s->object->set_obj_attrs(dpp, &setattrs, &rmattrs, y, 0);
      s->object->set_atomic(false);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to set object replication status to COMPLETED ret=" << ret << dendl;
        return;
      }

      ldpp_dout(dpp, 20) << *s->object << " has amz-replication-status header set to COMPLETED" << dendl;

      attrs[RGW_ATTR_OBJ_REPLICATION_STATUS] = std::move(bl); // update the attrs so that the status is reflected in the response
    }
  }
}

/*
 * GET on CloudTiered objects either it will synced to other zones.
 * In all other cases, it will try to fetch the object from remote cloud endpoint.
 *
 * @return:
 * Note - return status may differ based on whether it is RESTORE op or
 *        READTHROUGH/GET op.
 *        for e.g, ERR_INVALID_OBJECT_STATE is sent for non cloud-transitioned
 *        incase of restore op and ERR_REQUEST_TIMEOUT is applicable only for
 *        read-through etc.
 *  `<0` :  failed to process; s->err.message & op_ret set accrodingly
 *  `0`  :  restore request initiated
 *  `1`  :  restore is already in progress
 *  `2`  :  already restored
 */
static int wait_for_restore_completion(req_state* s, const DoutPrefixProvider *dpp,
                                        int64_t timeout_ms,
                                        std::shared_ptr<rgw::restore::RestoreWaiter> waiter = nullptr,
                                        std::shared_ptr<rgw::restore::RestoreWaiterRegistry> registry = nullptr,
                                        optional_yield y = null_yield)
{
  if (timeout_ms <= 0 || (!waiter && !registry)) {
    ldpp_dout(dpp, 5) << "restore is still in progress, please check restore status and retry" << dendl;
    s->err.message = "restore is still in progress";
    return -ERR_REQUEST_TIMEOUT;
  }

  // If waiter not provided, register one now (for RestoreAlreadyInProgress case)
  std::unique_ptr<rgw::restore::WaiterGuard> guard;
  if (!waiter) {
    waiter = registry->register_waiter(
      s->bucket->get_key(),
      s->object->get_key()
    );
    if (!waiter) {
      ldpp_dout(dpp, 5) << "restore waiter unavailable, returning timeout" << dendl;
      s->err.message = "restore is still in progress";
      return -ERR_REQUEST_TIMEOUT;
    }
    guard = std::make_unique<rgw::restore::WaiterGuard>(
      registry,
      waiter
    );
  }

  const auto start_time = ceph::real_clock::now();
  constexpr int64_t poll_interval_ms = 200;  // Poll RADOS every 200ms for cross-instance restores
  int64_t remaining_ms = timeout_ms;

  auto elapsed_ms = [start_time]() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
      ceph::real_clock::now() - start_time).count();
  };

  while (remaining_ms > 0) {
    // Try waiting on condition variable for notification
    const int64_t wait_time_ms = (poll_interval_ms < remaining_ms) ? poll_interval_ms : remaining_ms;

    const bool notified = waiter->wait_for(std::chrono::milliseconds(wait_time_ms), y);

    if (notified) {
      // Got notification from restore processor
      if (waiter->failed.load(std::memory_order_acquire)) {
        const int result = waiter->result.load(std::memory_order_acquire);
        ldpp_dout(dpp, 0) << "Restore failed after " << elapsed_ms() << "ms (notified)" << dendl;
        s->err.message = "restore operation failed";
        return result < 0 ? result : -EIO;
      }
      ldpp_dout(dpp, 10) << "Restore completed successfully in " << elapsed_ms() << "ms (notified)" << dendl;
      return static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored);
    }

    // No notification - poll RADOS to check status (for cross-instance restores)
    // Invalidate cache to force fresh read from RADOS
    s->object->invalidate();
    int ret = s->object->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 5) << "Failed to read object attrs during restore wait: " << ret << dendl;
      // Continue waiting - transient error
      remaining_ms = timeout_ms - elapsed_ms();
      continue;
    }

    const rgw::sal::Attrs& attrs = s->object->get_attrs();
    auto attr_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
    if (attr_iter != attrs.end()) {
      rgw::restore::RGWRestoreStatus restore_status;
      auto iter = attr_iter->second.cbegin();
      decode(restore_status, iter);

      if (restore_status == rgw::restore::RGWRestoreStatus::CloudRestored) {
        ldpp_dout(dpp, 10) << "Restore completed successfully in " << elapsed_ms() << "ms (polled)" << dendl;
        return static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored);
      }
      if (restore_status == rgw::restore::RGWRestoreStatus::RestoreFailed) {
        ldpp_dout(dpp, 0) << "Restore failed after " << elapsed_ms() << "ms (polled)" << dendl;
        s->err.message = "restore operation failed";
        return -EIO;
      }
      // else RestoreAlreadyInProgress - continue waiting
    }

    // Update remaining time based on actual elapsed time
    remaining_ms = timeout_ms - elapsed_ms();
  }

  // Timeout reached
  ldpp_dout(dpp, 5) << "Restore timeout after " << elapsed_ms() << "ms, still in progress" << dendl;
  s->err.message = "restore is still in progress";
  return -ERR_REQUEST_TIMEOUT;
}

int handle_cloudtier_obj(req_state* s, const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
                         rgw::sal::Attrs& attrs, bool sync_cloudtiered, std::optional<uint64_t> days,
                         bool read_through, optional_yield y)
{
  namespace restore = rgw::restore;
  namespace sal = rgw::sal;

  int op_ret = 0;
  ldpp_dout(dpp, 20) << "reached handle cloud tier " << dendl;
  restore::Restore *restore_handle = driver ? driver->get_rgwrestore() : nullptr;
  auto waiter_registry = restore_handle ? restore_handle->get_waiter_registry() : nullptr;
  auto attr_iter = attrs.find(RGW_ATTR_MANIFEST);
  if (attr_iter == attrs.end()) {
    if (!read_through) {
      op_ret = -ERR_INVALID_OBJECT_STATE;
      s->err.message = "only cloud tier object can be restored";
      return op_ret;
    } else { //ignore for read-through
      return 0;
    }
  }
  RGWObjManifest m;
  try { 
    decode(m, attr_iter->second);
    if (!m.is_tier_type_s3()) {
      ldpp_dout(dpp, 20) << "not a cloud tier object " <<  s->object->get_key().name << dendl;
      if (!read_through) {
        op_ret = -ERR_INVALID_OBJECT_STATE;
        s->err.message = "only cloud tier object can be restored";
        return op_ret;
      } else { //ignore for read-through
        return 0;
      }
    }
    RGWObjTier tier_config;
    m.get_tier_config(&tier_config);
    if (sync_cloudtiered) {
      bufferlist t, t_tier;
      t.append(m.get_tier_type());
      attrs[RGW_ATTR_CLOUD_TIER_TYPE] = t;
      encode(tier_config, t_tier);
      attrs[RGW_ATTR_CLOUD_TIER_CONFIG] = t_tier;
      return op_ret;
    }
    attr_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
    rgw::restore::RGWRestoreStatus restore_status = rgw::restore::RGWRestoreStatus::None;
    if (attr_iter != attrs.end()) {
      bufferlist bl = attr_iter->second;
      auto iter = bl.cbegin();
      decode(restore_status, iter);
    }

    // Non-versioned bucket: only the implicit version exists. Versionless
    // requests on versioned buckets need no handling here; s->object
    // already carries the OLH-resolved current version from the head read.
    if (!s->bucket->versioned() && s->object->have_instance()) {
      if (!s->object->get_key().have_null_instance()) {
        s->err.message = "versionId is not allowed for a non-versioned bucket";
        return -ERR_INVALID_REQUEST;
      }
      s->object->set_instance("");
    }

    if (restore_status == rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress) {
      if (read_through) {
        // For glacier tier, fail immediately as restores can take hours/days
        int64_t timeout_ms = (tier_config.tier_placement.tier_type == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        return wait_for_restore_completion(s, dpp, timeout_ms, nullptr, waiter_registry, y);
      } else {
       	// for restore-op, corresponds to RESTORE_ALREADY_IN_PROGRESS
        return static_cast<int>(rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress);
      } 
    } else if (restore_status == rgw::restore::RGWRestoreStatus::CloudRestored) {
      // corresponds to CLOUD_RESTORED
      if (!read_through) { //update expiry date iff its temp restored copy
        op_ret = driver->get_rgwrestore()->update_cloud_restore_exp_date(
          *s->object, days, dpp, y);

        if (op_ret < 0) {
	        ldpp_dout(dpp, 20) << "Updating expiry-date of restored object " << s->object->get_key() << " failed - " << op_ret << dendl;
          s->err.message = "failed to update expiry-date of the restored object";
          return op_ret;
        }
      }
      return static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored);
    } else { // first time restore or previous restore failed.
      // Restore the object.
      auto resolved_tier = restore::cloud_tier_for(
        driver->get_zone()->get_zonegroup(), s->bucket->get_placement_rule(), attrs);
      if (!resolved_tier) {
        op_ret = resolved_tier.error();
        if (op_ret == -EINVAL) {
          s->err.message = "failed to restore object";
        }
        ldpp_dout(dpp, -1) << "failed to resolve cloud Restore tier, ret=" << op_ret << dendl;
        return op_ret;
      }
      auto tier = std::move(*resolved_tier);

      if (read_through) {
        if (tier->allow_read_through()) {
          days = tier->get_read_through_restore_days();
        } else { //read-through is not enabled
          op_ret = -ERR_INVALID_OBJECT_STATE;
          s->err.message = "Read through is not enabled for this config";
          return op_ret;
        }
      }

      // For read-through, register waiter BEFORE initiating restore
      std::shared_ptr<restore::RestoreWaiter> waiter;
      std::unique_ptr<restore::WaiterGuard> guard;

      if (read_through && waiter_registry) {
        // For glacier tier, fail immediately as restores can take hours/days
        int64_t timeout_ms = (tier->get_tier_type() == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        if (timeout_ms > 0) {
          waiter = waiter_registry->register_waiter(
            s->bucket->get_key(),
            s->object->get_key()
          );
          guard = std::make_unique<restore::WaiterGuard>(
            waiter_registry,
            waiter
          );
        }
      }

      op_ret = driver->get_rgwrestore()->restore_obj_from_cloud(s->bucket.get(),
		      s->object.get(), tier.get(), days, dpp, y);

      if (op_ret < 0) {
	ldpp_dout(dpp, 0) << "Restore of object " << s->object->get_key() << " failed" << op_ret << dendl;
        s->err.message = "failed to restore object";
        return op_ret;
      }

      ldpp_dout(dpp, 20) << "Restore of object " << s->object->get_key() << " initiated" << dendl;

      if (read_through) {
        // For glacier tier, fail immediately as restores can take hours/days
        int64_t timeout_ms = (tier->get_tier_type() == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        return wait_for_restore_completion(s, dpp, timeout_ms, waiter, waiter_registry, y);
      }
      return op_ret;
    }
  } catch (const buffer::end_of_buffer&) {
    //empty manifest; it's not cloud-tiered
    if (!read_through) {
      op_ret = -ERR_INVALID_OBJECT_STATE;
      s->err.message = "only cloud tier object can be restored";
    }
  } catch (const std::exception& e) {
  }
  return op_ret;
}

void rgw_bucket_object_pre_exec(req_state *s)
{
  if (s->expect_cont)
    dump_continue(s);

  dump_bucket_from_state(s);
}

int RGWGetObj::verify_permission(optional_yield y)
{
  // S3 parameters are otherwise parsed during execute(), after the IAM action is chosen.
  get_torrent = s->dialect == "s3" && s->info.args.exists("torrent");
  const bool native_metadata = has_salad_metadata();

  if (!native_metadata) {
    s->object->set_atomic(true);

    if (prefetch_data()) {
      s->object->set_prefetch_data();
    }
  }

  const auto has_permission = [&](const rgw::IAM::action_t requested_action) {
    return native_metadata
      ? verify_object_permission(this, s, s->object_key, requested_action)
      : verify_object_permission(this, s, requested_action);
  };

  auto [has_s3_existing_tag, has_s3_resource_tag] =
    rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag) {
    std::ignore = native_metadata
      ? salad::rgw::add_iam_tags(*s, s->tagset, s->env, attrs,
                                has_s3_existing_tag, has_s3_resource_tag)
      : rgw_iam_add_objtags(this, s,
                            has_s3_existing_tag, has_s3_resource_tag);
  }

  // for system requests, assume replication context and validate replication permissions.
  // non-impersonated or standard system requests will be handled in rgw_process_authenticated().
  const bool is_replication_request = s->system_request;
  const auto& bucket = *s->get_bucket_info();

  if (bucket.obj_lock_enabled()) {
    get_retention = has_permission(rgw::IAM::s3GetObjectRetention);
    if (is_replication_request && !get_retention) {
      s->err.message = "missing s3:GetObjectRetention permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }

    get_legal_hold = has_permission(rgw::IAM::s3GetObjectLegalHold);
    if (is_replication_request && !get_legal_hold) {
      s->err.message = "missing s3:GetObjectLegalHold permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }
  }

  if (is_replication_request) {
    // check for s3:GetObject(Version)Acl permission
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObjectAcl : rgw::IAM::s3GetObjectVersionAcl;
    if (!has_permission(action)) {
      s->err.message = fmt::format("missing {} permission", rgw::IAM::action_bit_string(action));
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }

    // check for s3:GetObjectForReplication permission
    // for versioned buckets, sync requests include `versionId`; for non-versioned, they don't.
    // so s3:GetObjectForReplication doesn't help to be introduced as it doesn't add any value.
    action = rgw::IAM::s3GetObjectVersionForReplication;
    if (has_permission(action)) {
      return 0;
    }

    // fallback to s3:GetObject(Version) permission
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObject : rgw::IAM::s3GetObjectVersion;

    // sse-kms is not supported by s3:GetObject(Version) permission
    bufferlist bl;
    if (s->object->get_attr(RGW_ATTR_CRYPT_MODE, bl) && bl.to_str() == "SSE-KMS") {
      s->err.message = "object is encrypted with SSE-KMS, missing s3:GetObjectVersionForReplication permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }
  } else if (get_torrent) {
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObjectTorrent : rgw::IAM::s3GetObjectVersionTorrent;
  } else {
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObject : rgw::IAM::s3GetObjectVersion;
  }

  if (!has_permission(action)) {
    s->err.message = fmt::format("missing {} permission", rgw::IAM::action_bit_string(action));

    if (is_replication_request) {
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;
    }

    return -EACCES;
  }

  return 0;
}

RGWOp::~RGWOp(){};

void RGWOp::accept_salad_metadata_status(
  const salad_integration::rgw_object_metadata_status status) noexcept
{
  salad_object_metadata_status = status;
}

bool RGWOp::has_salad_metadata_result() const noexcept
{
  return salad_object_metadata_status.has_value();
}

bool RGWOp::salad_metadata_is_delete_marker() const noexcept
{
  return salad_integration::rgw_object_metadata_status::delete_marker ==
         salad_object_metadata_status;
}

int RGWOp::verify_op_mask()
{
  uint32_t required_mask = op_mask();

  ldpp_dout(this, 20) << "required_mask= " << required_mask
      << " user.op_mask=" << s->user->get_info().op_mask << dendl;

  if ((s->user->get_info().op_mask & required_mask) != required_mask) {
    return -EPERM;
  }

  if (!s->system_request && (required_mask & RGW_OP_TYPE_MODIFY) && !driver->get_zone()->is_writeable()) {
    ldpp_dout(this, 5) << "NOTICE: modify request to a read-only zone by a "
        "non-system user, permission denied"  << dendl;
    return -EPERM;
  }

  return 0;
}

int RGWPutBucketReplication::verify_permission(optional_yield y) {
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutReplicationConfiguration)) {
    return -EACCES;
  }

  return 0;
}

void RGWPutBucketReplication::execute(optional_yield y) {

  op_ret = get_params(y);
  if (op_ret < 0) 
    return;

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    auto sync_policy = (s->bucket->get_info().sync_policy ? *s->bucket->get_info().sync_policy : rgw_sync_policy_info());

    for (auto& group : sync_policy_groups) {
      sync_policy.groups[group.id] = group;
    }

    s->bucket->get_info().set_sync_policy(std::move(sync_policy));

    int ret = s->bucket->put_info(this, false, real_time(), y);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: put_bucket_instance_info (bucket=" << s->bucket << ") returned ret=" << ret << dendl;
      return ret;
    }

    return 0;
  }, y);
}

void RGWDeleteBucketReplication::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

int RGWDeleteBucketReplication::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteReplicationConfiguration)) {
    return -EACCES;
  }

  return 0;
}

void RGWDeleteBucketReplication::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    if (!s->bucket->get_info().sync_policy) {
      return 0;
    }

    rgw_sync_policy_info sync_policy = *s->bucket->get_info().sync_policy;

    update_sync_policy(&sync_policy);

    s->bucket->get_info().set_sync_policy(std::move(sync_policy));

    int ret = s->bucket->put_info(this, false, real_time(), y);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: put_bucket_instance_info (bucket=" << s->bucket << ") returned ret=" << ret << dendl;
      return ret;
    }

    return 0;
  }, y);
}

int RGWOp::do_aws4_auth_completion()
{
  ldpp_dout(this, 5) << "NOTICE: call to do_aws4_auth_completion"  << dendl;
  if (s->auth.completer) {
    /* TODO(rzarzynski): yes, we're really called twice on PUTs. Only first
     * call passes, so we disable second one. This is old behaviour, sorry!
     * Plan for tomorrow: seek and destroy. */
    auto completer = std::move(s->auth.completer);

    try {
      if (!completer->complete()) {
        return -ERR_AMZ_CONTENT_SHA256_MISMATCH;
      }
    } catch (const rgw::io::Exception& e) {
      return -e.code().value();
    }

    ldpp_dout(this, 10) << "v4 auth ok -- do_aws4_auth_completion" << dendl;
  }

  return 0;
}

int get_owner_quota_info(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                rgw::sal::Driver* driver,
                                const rgw_owner& owner,
                                RGWQuota& quotas,
                                const RGWAccountInfo *observed_account)
{
  return std::visit(fu2::overload(
      [&] (const rgw_user& uid) {
        auto user = driver->get_user(uid);
        int r = user->load_user(dpp, y);
        if (r >= 0) {
          quotas = user->get_info().quota;
        }
        return r;
      },
      [&] (const rgw_account_id& account_id) {
        if (observed_account && account_id == observed_account->id) {
          quotas = {observed_account->quota, observed_account->bucket_quota};

          return 0;
        }

        RGWAccountInfo info;
        rgw::sal::Attrs attrs; // ignored
        RGWObjVersionTracker objv; // ignored
        int r = driver->load_account_by_id(dpp, y, account_id, info, attrs, objv);
        if (r >= 0) {
          quotas.user_quota = info.quota;
          quotas.bucket_quota = info.bucket_quota;
        }
        return r;
      }), owner);
}

int RGWOp::init_quota()
{
  // An observed read has no quota admission or accounting work:
  if (has_salad_metadata_result() && 0 == (op_mask() & RGW_OP_TYPE_MODIFY)) {
    return 0;
  }

  /* no quota enforcement for system requests */
  if (s->system_request)
    return 0;

  const auto& requester = rgw::auth::request_user_info(*s);
  if (!(requester.op_mask & RGW_OP_TYPE_MODIFY)) {
    return 0;
  }

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    return 0;
  }

  RGWQuota user_quotas;
  const auto *account = salad::rgw::retained_account(*s);

#ifdef WITH_RADOSGW_RADOS
  const auto native_rados = s->salad_native_bucket ? s->penv.salad_rados : std::nullopt;
  if (native_rados) {
    const auto& observed = s->auth.identity->get_account();
    account = observed ? &*observed : nullptr;
  }
#endif

  const auto read_owner = [&] {
    if (const auto *uid = std::get_if<rgw_user>(&s->bucket_owner.id);
        uid && requester.user_id == *uid) {
      user_quotas = requester.quota;
      return 0;
    }
    if (const auto *id = std::get_if<rgw_account_id>(&s->bucket_owner.id);
        id && account && account->id == *id) {
      user_quotas = {account->quota, account->bucket_quota};
      return 0;
    }

#ifdef WITH_RADOSGW_RADOS
    if (native_rados) {
      return read_rados_owner_quota(*this, native_rados->get(), s->bucket_owner.id,
        user_quotas, s->yield);
    }
#endif

    return get_owner_quota_info(this, s->yield, driver, s->bucket_owner.id, user_quotas);
  };

  if (const auto ret = read_owner(); ret < 0) {
    return ret;
  }

  [&] {
#ifdef WITH_RADOSGW_RADOS
    if (native_rados) {
      quota = native_rados->get().svc.zone->get_current_period().get_config().quota;
      return;
    }
#endif

    driver->get_quota(quota);
  }();

  if (bucket->quota.enabled) {
    quota.bucket_quota = bucket->quota;
  } else if (user_quotas.bucket_quota.enabled) {
    quota.bucket_quota = user_quotas.bucket_quota;
  }

  if (user_quotas.user_quota.enabled) {
    quota.user_quota = user_quotas.user_quota;
  }

  return 0;
}

int RGWOp::read_bucket_cors()
{
  bufferlist bl;

  map<string, bufferlist>::iterator aiter = s->bucket_attrs.find(RGW_ATTR_CORS);
  if (aiter == s->bucket_attrs.end()) {
    ldpp_dout(this, 20) << "no CORS configuration attr found" << dendl;
    return 0; /* no CORS configuration found */
  }

  cors_exist = true;

  bl = aiter->second;

  auto iter = bl.cbegin();
  try {
    bucket_cors.decode(iter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: could not decode CORS, caught buffer::error" << dendl;
    return -EIO;
  }
  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    RGWCORSConfiguration_S3 *s3cors = static_cast<RGWCORSConfiguration_S3 *>(&bucket_cors);
    ldpp_dout(this, 15) << "Read RGWCORSConfiguration";
    s3cors->to_xml(*_dout);
    *_dout << dendl;
  }
  return 0;
}

int RGWOp::read_global_cors()
{
  string allow_origins, allow_headers, allow_methods, expose_headers;
  int ret = g_conf().get_val("rgw_gcors_allow_origins", &allow_origins);
  if (ret < 0 || allow_origins.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow origins found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  ret = g_conf().get_val("rgw_gcors_allow_headers", &allow_headers);
  if (ret < 0 || allow_headers.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow headers found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  ret = g_conf().get_val("rgw_gcors_allow_methods", &allow_methods);
  if (ret < 0 || allow_methods.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow methods found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  g_conf().get_val("rgw_gcors_expose_headers", &expose_headers);
  if (RGWCORSRule::create_rule(allow_origins.c_str(), allow_headers.c_str(), expose_headers.c_str(), allow_methods.c_str(),
                               optional_global_cors) < 0) {
    ldpp_dout(this, 20) << "no global CORS configuration found" << dendl;
    return 0;
  }

  cors_exist = true;

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    XMLFormatter f;
    RGWCORSRule_S3 *s3cors = static_cast<RGWCORSRule_S3 *>(&(*optional_global_cors));
    ldpp_dout(this, 15) << "Read global RGWCORSRule";
    s3cors->to_xml(f);
    f.flush(*_dout);
    *_dout << dendl;
  }
  return 0;
}

/** CORS 6.2.6.
 * If any of the header field-names is not a ASCII case-insensitive match for
 * any of the values in list of headers do not set any additional headers and
 * terminate this set of steps.
 * */
static void get_cors_response_headers(const DoutPrefixProvider *dpp, RGWCORSRule *rule, const char *req_hdrs, string& hdrs, string& exp_hdrs, unsigned *max_age) {
  if (req_hdrs) {
    list<string> hl;
    get_str_list(req_hdrs, hl);
    for(list<string>::iterator it = hl.begin(); it != hl.end(); ++it) {
      if (!rule->is_header_allowed((*it).c_str(), (*it).length())) {
        ldpp_dout(dpp, 5) << "Header " << (*it) << " is not registered in this rule" << dendl;
      } else {
        ldpp_dout(dpp, 20) << "Header " << (*it) << " is registered in this rule" << dendl;
        if (hdrs.length() > 0) hdrs.append(",");
        hdrs.append((*it));
      }
    }
  }
  rule->format_exp_headers(exp_hdrs);
  *max_age = rule->get_max_age();
}

/**
 * Generate the CORS header response
 *
 * This is described in the CORS standard, section 6.2.
 */
bool RGWOp::generate_cors_headers(string& origin, string& method, string& headers, string& exp_headers, unsigned *max_age)
{
  /* CORS 6.2.1. */
  const char *orig = s->info.env->get("HTTP_ORIGIN");
  if (!orig) {
    return false;
  }

  /* Custom: */
  cors_exist = false;
  origin = orig;

  read_global_cors();
  op_ret = read_bucket_cors();
  if (!cors_exist) {
    ldpp_dout(this, 2) << "No global CORS or bucket CORS configuration set yet" << dendl;
    return false;
  }

  /* CORS 6.2.2–6.2.5: first rule matching origin, method, and preflight headers. */
  const char *req_meth = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_METHOD");
  if (!req_meth) {
    req_meth = s->info.method;
  }
  const char *req_hdrs = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_HEADERS");

  RGWCORSRule *rule = bucket_cors.match_rule(orig, req_meth, req_hdrs);
  auto is_allowed_to_generate_rule_cors_header = [this, &origin, &method, &headers, &exp_headers, &max_age, req_meth, req_hdrs] (RGWCORSRule *rule) {
    if (!rule)
      return false;

    /*
     * Set the Allowed-Origin header to a asterisk if this is allowed in the rule
     * and no Authorization was send by the client
     *
     * The origin parameter specifies a URI that may access the resource.  The browser must enforce this.
     * For requests without credentials, the server may specify "*" as a wildcard,
     * thereby allowing any origin to access the resource.
     */
    const char *authorization = s->info.env->get("HTTP_AUTHORIZATION");
    if (!authorization && rule->has_wildcard_origin())
      origin = "*";

    /* CORS 6.2.3. */
    if (req_meth) {
      method = req_meth;
    }

    /* CORS 6.2.6. */
    get_cors_response_headers(this, rule, req_hdrs, headers, exp_headers, max_age);

    return true;
  };

  if (is_allowed_to_generate_rule_cors_header(rule)) {
    return true;
  }

  if (optional_global_cors.has_value() &&
      optional_global_cors->matches(orig, req_meth, req_hdrs) &&
      is_allowed_to_generate_rule_cors_header(&(*optional_global_cors))) {
    return true;
  }

  return false;
}

int RGWOp::verify_cors_match()
{
  if (get_type() == RGW_OP_OPTIONS_CORS) {
    return 0;
  }

  const char *orig = s->info.env->get("HTTP_ORIGIN");
  if (!orig || !*orig) {
    return 0;
  }

  // if we have global/bucket cors config, it will set cors_exist=true
  cors_exist = false;
  read_global_cors();
  read_bucket_cors();

  if (!cors_exist) {
    /* No CORS configuration at all — nothing to enforce. */
    ldpp_dout(this, 20) << "verify_cors_origin: no CORS config, skipping verification" << dendl;
    return 0;
  }

  const char *req_meth = s->info.method;
  if (!req_meth || strcmp(req_meth, "") == 0) {
    return 0;
  }

  RGWCORSRule *rule = bucket_cors.match_rule(orig, req_meth, nullptr);
  if (rule) {
    ldpp_dout(this, 10) << "verify_cors_match: origin=" << orig
                        << " method=" << req_meth << " allowed by bucket CORS rule" << dendl;
    return 0;
  }

  if (optional_global_cors.has_value() &&
      optional_global_cors->matches(orig, req_meth, nullptr)) {
    ldpp_dout(this, 10) << "verify_cors_match: origin=" << orig
                        << " method=" << req_meth << " allowed by global CORS rule" << dendl;
    return 0;
  }

  ldpp_dout(this, 5) << "verify_cors_match: origin=" << orig
                     << " method=" << req_meth
                     << " rejected — not in CORS AllowedMethods" << dendl;
  return -EACCES;
}

int rgw_policy_from_attrset(const DoutPrefixProvider *dpp, CephContext *cct, map<string, bufferlist>& attrset, RGWAccessControlPolicy *policy)
{
  map<string, bufferlist>::iterator aiter = attrset.find(RGW_ATTR_ACL);
  if (aiter == attrset.end())
    return -EIO;

  bufferlist& bl = aiter->second;
  auto iter = bl.cbegin();
  try {
    policy->decode(iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }
  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(dpp, 15) << __func__ << " Read AccessControlPolicy";
    rgw::s3::write_policy_xml(*policy, *_dout);
    *_dout << dendl;
  }
  return 0;
}

int RGWGetObj::read_user_manifest_part(rgw::sal::Bucket* bucket,
                                       const rgw_bucket_dir_entry& ent,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       const off_t start_ofs,
                                       const off_t end_ofs,
                                       bool swift_slo)
{
  ldpp_dout(this, 20) << "user manifest obj=" << ent.key.name
      << "[" << ent.key.instance << "]" << dendl;
  RGWGetObj_CB cb(this);
  RGWGetObj_Filter* filter = &cb;
  boost::optional<RGWGetObj_Decompress> decompress;

  int64_t cur_ofs = start_ofs;
  int64_t cur_end = end_ofs;

  std::unique_ptr<rgw::sal::Object> part = bucket->get_object(ent.key);

  RGWAccessControlPolicy obj_policy;

  ldpp_dout(this, 20) << "reading obj=" << part << " ofs=" << cur_ofs
      << " end=" << cur_end << dendl;

  part->set_atomic(true);
  part->set_prefetch_data();

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = part->get_read_op();

  if (!swift_slo) {
    /* SLO etag is optional */
    read_op->params.if_match = ent.meta.etag.c_str();
  }

  op_ret = read_op->prepare(s->yield, this);
  if (op_ret < 0)
    return op_ret;
  op_ret = part->range_to_ofs(ent.meta.accounted_size, cur_ofs, cur_end);
  if (op_ret < 0)
    return op_ret;
  bool need_decompress;
  op_ret = rgw_compression_info_from_attrset(part->get_attrs(), need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info" << dendl;
    return -EIO;
  }

  if (need_decompress)
  {
    if (cs_info.orig_size != ent.meta.accounted_size) {
      // hmm.. something wrong, object not as expected, abort!
      ldpp_dout(this, 0) << "ERROR: expected cs_info.orig_size=" << cs_info.orig_size
          << ", actual read size=" << ent.meta.size << dendl;
      return -EIO;
    }
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }
  else
  {
    /*
     * AEAD on-disk size includes auth tags; use the stored plaintext
     * size for comparison against the bucket index entry.
     */
    uint64_t obj_size = part->get_size();
    uint64_t original_size = 0;
    if (rgw_get_aead_original_size(this, part->get_attrs(), &original_size)) {
      obj_size = original_size;
    }
    if (obj_size != ent.meta.size) {
      // hmm.. something wrong, object not as expected, abort!
      ldpp_dout(this, 0) << "ERROR: expected obj_size=" << obj_size
          << ", actual read size=" << ent.meta.size << dendl;
      return -EIO;
    }
  }

  op_ret = rgw_policy_from_attrset(s, s->cct, part->get_attrs(), &obj_policy);
  if (op_ret < 0)
    return op_ret;

  /* We can use global user_acl because LOs cannot have segments
   * stored inside different accounts. */
  if (s->auth.identity->is_admin()) {
    ldpp_dout(this, 2) << "overriding permissions due to admin operation" << dendl;
  } else if (!verify_object_permission(this, s, part->get_obj(), s->user_acl,
				       bucket_acl, obj_policy, bucket_policy,
				       s->iam_identity_policies, s->session_policies, action)) {
    return -EPERM;
  }
  if (ent.meta.size == 0) {
    return 0;
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_get_obj_b, cur_end - cur_ofs);
  filter->fixup_range(cur_ofs, cur_end);
  op_ret = read_op->iterate(this, cur_ofs, cur_end, filter, s->yield);
  if (op_ret >= 0)
	  op_ret = filter->flush();
  return op_ret;
}

static int iterate_user_manifest_parts(const DoutPrefixProvider *dpp, 
                                       CephContext * const cct,
                                       rgw::sal::Driver* const driver,
                                       const off_t ofs,
                                       const off_t end,
                                       rgw::sal::Bucket* bucket,
                                       const string& obj_prefix,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       uint64_t * const ptotal_len,
                                       uint64_t * const pobj_size,
                                       string * const pobj_sum,
                                       int (*cb)(rgw::sal::Bucket* bucket,
                                                 const rgw_bucket_dir_entry& ent,
                                                 const RGWAccessControlPolicy& bucket_acl,
                                                 const boost::optional<Policy>& bucket_policy,
                                                 off_t start_ofs,
                                                 off_t end_ofs,
                                                 void *param,
                                                 bool swift_slo),
                                       void * const cb_param,
				       optional_yield y)
{
  uint64_t obj_ofs = 0, len_count = 0;
  bool found_start = false, found_end = false, handled_end = false;
  string delim;

  utime_t start_time = ceph_clock_now();

  rgw::sal::Bucket::ListParams params;
  params.prefix = obj_prefix;
  params.delim = delim;

  rgw::sal::Bucket::ListResults results;
  MD5 etag_sum;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  etag_sum.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  do {
    static constexpr auto MAX_LIST_OBJS = 100u;
    int r = bucket->list(dpp, params, MAX_LIST_OBJS, results, y);
    if (r < 0) {
      return r;
    }

    for (rgw_bucket_dir_entry& ent : results.objs) {
      const uint64_t cur_total_len = obj_ofs;
      const uint64_t obj_size = ent.meta.accounted_size;
      uint64_t start_ofs = 0, end_ofs = obj_size;

      if ((ptotal_len || cb) && !found_start && cur_total_len + obj_size > (uint64_t)ofs) {
	start_ofs = ofs - obj_ofs;
	found_start = true;
      }

      obj_ofs += obj_size;
      if (pobj_sum) {
        etag_sum.Update((const unsigned char *)ent.meta.etag.c_str(),
                        ent.meta.etag.length());
      }

      if ((ptotal_len || cb) && !found_end && obj_ofs > (uint64_t)end) {
	end_ofs = end - cur_total_len + 1;
	found_end = true;
      }

      rgw::op_counters::CountersContainer counters;
      rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat,
                            (ceph_clock_now() - start_time));

      if (found_start && !handled_end) {
        len_count += end_ofs - start_ofs;

        if (cb) {
          r = cb(bucket, ent, bucket_acl, bucket_policy, start_ofs, end_ofs,
		 cb_param, false /* swift_slo */);
          if (r < 0) {
            return r;
          }
        }
      }

      handled_end = found_end;
      start_time = ceph_clock_now();
    }
  } while (results.is_truncated);

  if (ptotal_len) {
    *ptotal_len = len_count;
  }
  if (pobj_size) {
    *pobj_size = obj_ofs;
  }
  if (pobj_sum) {
    complete_etag(etag_sum, pobj_sum);
  }

  return 0;
}

struct rgw_slo_part {
  RGWAccessControlPolicy *bucket_acl = nullptr;
  Policy* bucket_policy = nullptr;
  rgw::sal::Bucket* bucket;
  string obj_name;
  uint64_t size = 0;
  string etag;
};

static int iterate_slo_parts(const DoutPrefixProvider *dpp,
                             CephContext *cct,
                             rgw::sal::Driver* driver,
                             off_t ofs,
                             off_t end,
                             map<uint64_t, rgw_slo_part>& slo_parts,
                             int (*cb)(rgw::sal::Bucket* bucket,
                                       const rgw_bucket_dir_entry& ent,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       off_t start_ofs,
                                       off_t end_ofs,
                                       void *param,
                                       bool swift_slo),
                             void *cb_param)
{
  bool found_start = false, found_end = false;

  if (slo_parts.empty()) {
    return 0;
  }

  utime_t start_time = ceph_clock_now();

  map<uint64_t, rgw_slo_part>::iterator iter = slo_parts.upper_bound(ofs);
  if (iter != slo_parts.begin()) {
    --iter;
  }

  uint64_t obj_ofs = iter->first;

  for (; iter != slo_parts.end() && !found_end; ++iter) {
    rgw_slo_part& part = iter->second;
    rgw_bucket_dir_entry ent;

    ent.key.name = part.obj_name;
    ent.meta.accounted_size = ent.meta.size = part.size;
    ent.meta.etag = part.etag;

    uint64_t cur_total_len = obj_ofs;
    uint64_t start_ofs = 0, end_ofs = ent.meta.size - 1;

    if (!found_start && cur_total_len + ent.meta.size > (uint64_t)ofs) {
      start_ofs = ofs - obj_ofs;
      found_start = true;
    }

    obj_ofs += ent.meta.size;

    if (!found_end && obj_ofs > (uint64_t)end) {
      end_ofs = end - cur_total_len;
      found_end = true;
    }

    rgw::op_counters::CountersContainer counters;
    rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat,
                          (ceph_clock_now() - start_time));

    if (found_start) {
      if (cb) {
        ldpp_dout(dpp, 20) << "iterate_slo_parts()"
                          << " obj=" << part.obj_name
                          << " start_ofs=" << start_ofs
                          << " end_ofs=" << end_ofs
                          << dendl;

	// SLO is a Swift thing, and Swift has no knowledge of S3 Policies.
        int r = cb(part.bucket, ent, *part.bucket_acl,
		   (part.bucket_policy ?
		    boost::optional<Policy>(*part.bucket_policy) : none),
		   start_ofs, end_ofs, cb_param, true /* swift_slo */);
	if (r < 0)
          return r;
      }
    }

    start_time = ceph_clock_now();
  }

  return 0;
}

static int get_obj_user_manifest_iterate_cb(rgw::sal::Bucket* bucket,
                                            const rgw_bucket_dir_entry& ent,
                                            const RGWAccessControlPolicy& bucket_acl,
                                            const boost::optional<Policy>& bucket_policy,
                                            const off_t start_ofs,
                                            const off_t end_ofs,
                                            void * const param,
                                            bool swift_slo = false)
{
  RGWGetObj *op = static_cast<RGWGetObj *>(param);
  return op->read_user_manifest_part(
    bucket, ent, bucket_acl, bucket_policy, start_ofs, end_ofs, swift_slo);
}

int RGWGetObj::handle_user_manifest(const char *prefix, optional_yield y)
{
  const std::string_view prefix_view(prefix);
  ldpp_dout(this, 2) << "RGWGetObj::handle_user_manifest() prefix="
                   << prefix_view << dendl;

  const size_t pos = prefix_view.find('/');
  if (pos == string::npos) {
    return -EINVAL;
  }

  const std::string& auth_tenant = s->auth.identity->get_tenant();
  const std::string bucket_name = url_decode(prefix_view.substr(0, pos));
  const std::string obj_prefix = url_decode(prefix_view.substr(pos + 1));

  RGWAccessControlPolicy _bucket_acl;
  RGWAccessControlPolicy *bucket_acl;
  boost::optional<Policy> _bucket_policy;
  boost::optional<Policy>* bucket_policy;
  RGWBucketInfo bucket_info;
  std::unique_ptr<rgw::sal::Bucket> ubucket;
  rgw::sal::Bucket* pbucket = NULL;
  int r = 0;

  if (bucket_name.compare(s->bucket->get_name()) != 0) {
    map<string, bufferlist> bucket_attrs;
    r = driver->load_bucket(this, rgw_bucket(auth_tenant, bucket_name),
                            &ubucket, y);
    if (r < 0) {
      ldpp_dout(this, 0) << "could not get bucket info for bucket="
		       << bucket_name << dendl;
      return r;
    }
    bucket_acl = &_bucket_acl;
    r = read_bucket_policy(
      this, s, ubucket->get_info(), bucket_attrs, *bucket_acl, ubucket->get_key());
    if (r < 0) {
      ldpp_dout(this, 0) << "failed to read bucket policy" << dendl;
      return r;
    }
    _bucket_policy = get_iam_policy_from_attr(s->cct, bucket_attrs, auth_tenant);
    bucket_policy = &_bucket_policy;
    pbucket = ubucket.get();
  } else {
    pbucket = s->bucket.get();
    bucket_acl = &s->bucket_acl;
    bucket_policy = &s->iam_policy;
  }

  /* dry run to find out:
   * - total length (of the parts we are going to send to client),
   * - overall DLO's content size,
   * - md5 sum of overall DLO's content (for etag of Swift API). */
  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        nullptr, &s->obj_size, &lo_etag,
	nullptr /* cb */, nullptr /* cb arg */, y);
  if (r < 0) {
    return r;
  }
  set_response_size(s->obj_size);

  r = s->object->range_to_ofs(s->obj_size, ofs, end);
  if (r < 0) {
    return r;
  }

  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        &total_len, nullptr, nullptr,
	nullptr, nullptr, y);
  if (r < 0) {
    return r;
  }

  if (!get_data) {
    bufferlist bl;
    send_response_data(bl, 0, 0);
    return 0;
  }

  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        nullptr, nullptr, nullptr,
	get_obj_user_manifest_iterate_cb, (void *)this, y);
  if (r < 0) {
    return r;
  }

  if (!total_len) {
    bufferlist bl;
    send_response_data(bl, 0, 0);
  }

  return r;
}

int RGWGetObj::handle_slo_manifest(bufferlist& bl, optional_yield y)
{
  RGWSLOInfo slo_info;
  auto bliter = bl.cbegin();
  try {
    decode(slo_info, bliter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode slo manifest" << dendl;
    return -EIO;
  }
  ldpp_dout(this, 2) << "RGWGetObj::handle_slo_manifest()" << dendl;

  vector<RGWAccessControlPolicy> allocated_acls;
  map<string, pair<RGWAccessControlPolicy *, boost::optional<Policy>>> policies;
  map<string, std::unique_ptr<rgw::sal::Bucket>> buckets;
  const std::string& auth_tenant = s->auth.identity->get_tenant();

  map<uint64_t, rgw_slo_part> slo_parts;

  MD5 etag_sum;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  etag_sum.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  total_len = 0;

  for (const auto& entry : slo_info.entries) {
    const string& path = entry.path;

    /* If the path starts with slashes, strip them all. */
    const size_t pos_init = path.find_first_not_of('/');
    /* According to the documentation of std::string::find following check
     * is not necessary as we should get the std::string::npos propagation
     * here. This might be true with the accuracy to implementation's bugs.
     * See following question on SO:
     * http://stackoverflow.com/questions/1011790/why-does-stdstring-findtext-stdstringnpos-not-return-npos
     */
    if (pos_init == string::npos) {
      return -EINVAL;
    }

    const size_t pos_sep = path.find('/', pos_init);
    if (pos_sep == string::npos) {
      return -EINVAL;
    }

    string bucket_name = path.substr(pos_init, pos_sep - pos_init);
    string obj_name = path.substr(pos_sep + 1);

    rgw::sal::Bucket* bucket;
    RGWAccessControlPolicy *bucket_acl;
    Policy* bucket_policy;

    if (bucket_name.compare(s->bucket->get_name()) != 0) {
      const auto& piter = policies.find(bucket_name);
      if (piter != policies.end()) {
        bucket_acl = piter->second.first;
        bucket_policy = piter->second.second.get_ptr();
	bucket = buckets[bucket_name].get();
      } else {
	RGWAccessControlPolicy& _bucket_acl = allocated_acls.emplace_back();

	std::unique_ptr<rgw::sal::Bucket> tmp_bucket;
	int r = driver->load_bucket(this, rgw_bucket(auth_tenant, bucket_name),
                                    &tmp_bucket, y);
        if (r < 0) {
          ldpp_dout(this, 0) << "could not get bucket info for bucket="
			   << bucket_name << dendl;
          return r;
        }
        bucket = tmp_bucket.get();
        bucket_acl = &_bucket_acl;
        r = read_bucket_policy(
          this, s, tmp_bucket->get_info(), tmp_bucket->get_attrs(), *bucket_acl, tmp_bucket->get_key());
        if (r < 0) {
          ldpp_dout(this, 0) << "failed to read bucket ACL for bucket "
                           << bucket << dendl;
          return r;
	}
	auto _bucket_policy = get_iam_policy_from_attr(
	  s->cct, tmp_bucket->get_attrs(), auth_tenant);
        bucket_policy = _bucket_policy.get_ptr();
	buckets[bucket_name].swap(tmp_bucket);
        policies[bucket_name] = make_pair(bucket_acl, _bucket_policy);
      }
    } else {
      bucket = s->bucket.get();
      bucket_acl = &s->bucket_acl;
      bucket_policy = s->iam_policy.get_ptr();
    }

    rgw_slo_part part;
    part.bucket_acl = bucket_acl;
    part.bucket_policy = bucket_policy;
    part.bucket = bucket;
    part.obj_name = obj_name;
    part.size = entry.size_bytes;
    part.etag = entry.etag;
    ldpp_dout(this, 20) << "slo_part: bucket=" << part.bucket
                      << " obj=" << part.obj_name
                      << " size=" << part.size
                      << " etag=" << part.etag
                      << dendl;

    etag_sum.Update((const unsigned char *)entry.etag.c_str(),
                    entry.etag.length());

    slo_parts[total_len] = part;
    total_len += part.size;
  } /* foreach entry */

  complete_etag(etag_sum, &lo_etag);

  set_response_size(slo_info.total_size);
  ldpp_dout(this, 20) << "s->obj_size=" << s->obj_size << dendl;

  int r = s->object->range_to_ofs(total_len, ofs, end);
  if (r < 0) {
    return r;
  }

  total_len = end - ofs + 1;
  ldpp_dout(this, 20) << "Requested: ofs=" << ofs
                    << " end=" << end
                    << " total=" << total_len
                    << dendl;

  r = iterate_slo_parts(this, s->cct, driver, ofs, end, slo_parts,
        get_obj_user_manifest_iterate_cb, (void *)this);
  if (r < 0) {
    return r;
  }

  return 0;
}

int RGWGetObj::get_data_cb(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  /* garbage collection related handling:
   * defer_gc disabled for https://tracker.ceph.com/issues/47866 */
  return send_response_data(bl, bl_ofs, bl_len);
}

template <typename LuaFilterT, typename BaseFilterT>
requires std::derived_from<LuaFilterT, BaseFilterT>
static int make_lua_data_filter(req_state * const s,
                                const DoutPrefixProvider * const dpp,
                                const rgw::lua::context ctx,
                                std::unique_ptr<BaseFilterT>& filter,
                                BaseFilterT * const cb)
{
  const auto [script, rc] =
#ifdef WITH_RADOSGW_RADOS
    s->salad_native_bucket && s->penv.native_requests.lua
      ? s->penv.native_requests.lua.read(s, s->yield, s->bucket_tenant, ctx)
      :
#endif
    rgw::lua::read_script_or_bytecode(
      s, s->penv.lua.manager.get(), s->bucket_tenant, s->yield, ctx);

  if (-ENOENT == rc) {
    return 0;
  }

  if (rc < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to read data script. error: " << rc << dendl;
    return rc;
  }

  filter = std::make_unique<LuaFilterT>(s, script, cb);
  return 0;
}

int RGWGetObj::get_lua_filter(std::unique_ptr<RGWGetObj_Filter>* filter, RGWGetObj_Filter* cb)
{
  return make_lua_data_filter<rgw::lua::RGWGetObjFilter>(
    s, this, rgw::lua::context::getData, *filter, cb);
}

bool RGWGetObj::prefetch_data()
{
  /* HEAD request, stop prefetch*/
  if (!get_data || s->info.env->exists("HTTP_X_RGW_AUTH")) {
    return false;
  }

  range_str = s->info.env->get("HTTP_RANGE");
  // TODO: add range prefetch
  if (range_str) {
    parse_range();
    return false;
  }

  return get_data;
}

void RGWGetObj::set_response_size(const uint64_t size)
{
  s->obj_size = size;

  if (s->resolved_object) {
    s->resolved_object->size = size;
  }

  if (has_salad_metadata()) {
    return;
  }

  s->object->set_obj_size(size);
}

void RGWGetObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetObj::accept_salad_metadata(
  salad_integration::rgw_object_metadata_result&& result)
{
  salad_metadata_status = result.status;
  salad_metadata_source = result.source;
#ifdef WITH_RADOSGW_RADOS
  salad_read_session.reset();
  if (auto *session = std::get_if<salad_integration::rados_object_session>(&result.snapshot)) {
    salad_read_session.emplace(std::move(*session));
  }
#endif

  if (!result.found()) {
    return;
  }

  version_id = std::move(result.version_id);
  total_len = result.size;
  lastmod = result.lastmod;
  salad_conditional_lastmod = result.conditional_lastmod;
  attrs = std::move(result.attrs);
  multipart_parts_count = result.multipart_parts_count;

  s->resolved_object = rgw_resolved_object {
    .key = rgw_obj_key {
      s->object_key.name, version_id, s->object_key.ns
    },
    .mtime = lastmod
  };
  set_response_size(total_len);
  encrypted_obj_size = total_len;
}

int RGWGetObj::evaluate_salad_conditions() const
{
  const auto outcome = ::evaluate_object_conditions(
    {
      .if_match = salad_bridge::optional_string_view(
        if_match),
      .if_none_match =
        salad_bridge::optional_string_view(if_nomatch),
      .if_modified_since =
        salad_bridge::optional_object_time(mod_ptr),
      .if_unmodified_since =
        salad_bridge::optional_object_time(unmod_ptr)
    }, attrs, salad_conditional_lastmod);

  switch (outcome) {
  default:
    std::unreachable();
  case salad_op::object_condition_outcome::satisfied:
    return 0;
  case salad_op::object_condition_outcome::not_modified:
    return -ERR_NOT_MODIFIED;
  case salad_op::object_condition_outcome::precondition_failed:
    return -ERR_PRECONDITION_FAILED;
  }
}

#ifdef WITH_RADOSGW_RADOS
int RGWGetObj::select_salad_part(const optional_yield y)
{
  if (!multipart_part_num) {
    return 0;
  }

  if (!salad_read_session) {
    ldpp_dout(this, 0) << "SALAD object part requested without a read session"
                       << dendl;

    return -EIO;
  }

  auto selected = salad_read_session->select_part(*this, *multipart_part_num, y);

  if (!selected) {
    return rgw::salad::attachment::s3::object_read_error(selected.error());
  }

  if (selected->parts_count.has_value() != multipart_parts_count.has_value()) {
    return -ERR_OPERATION_ABORTED;
  }

  if (selected->parts_count &&
      !std::cmp_equal(*selected->parts_count, *multipart_parts_count)) {
    return -ERR_OPERATION_ABORTED;
  }

  if (selected->parts_count) {
    // Native part responses omit the parent version header. The resolved
    // object still retains that selected version for authorization and hooks.
    version_id.clear();
  }
  if (selected->attrs) {
    auto part_attrs = std::move(*selected->attrs);

    for (auto& [name, value] : attrs) {
      if (!name.starts_with(RGW_ATTR_CRYPT_PREFIX)) {
        continue;
      }

      if (RGW_ATTR_CRYPT_ORIGINAL_SIZE == name || RGW_ATTR_CRYPT_PARTS == name) {
        continue;
      }

      part_attrs.try_emplace(name, std::move(value));
    }

    if (const auto etag = attrs.find(RGW_ATTR_ETAG); std::end(attrs) != etag) {
      part_attrs.insert_or_assign(RGW_ATTR_ETAG, std::move(etag->second));
    }

    attrs = std::move(part_attrs);
  }
  if (selected->parts_count && !selected->attrs) {
    attrs.erase(RGW_ATTR_CKSUM);
    if (selected->checksum) {
      attrs.emplace(RGW_ATTR_CKSUM, std::move(*selected->checksum));
    }
  }

  set_response_size(selected->size);
  total_len = selected->size;
  encrypted_obj_size = selected->size;

  return 0;
}
#endif

bool RGWGetObj::has_salad_metadata() const noexcept
{
  return salad_integration::rgw_object_metadata_status::found ==
         salad_metadata_status;
}

static inline void rgw_cond_decode_objtags(
  req_state *s,
  const std::map<std::string, buffer::list> &attrs)
{
  const auto& tags = attrs.find(RGW_ATTR_TAGS);
  if (tags != attrs.end()) {
    try {
      bufferlist::const_iterator iter{&tags->second};
      s->tagset.decode(iter);
    } catch (buffer::error& err) {
      ldpp_dout(s, 0)
	<< "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
    }
  }
}

/**
 * Calculate the correct object size for AEAD modes.
 *
 * Used for range request and Content-Length handling. When compression is
 * present, stays in the compressed domain and avoids using ORIGINAL_SIZE
 * since the compressed->encrypted pipeline differs from plaintext->encrypted.
 */
static bool rgw_calc_aead_obj_size(const DoutPrefixProvider* dpp,
                                   const std::map<std::string, bufferlist>& attrs,
                                   uint64_t encrypted_size,
                                   bool has_compression,
                                   uint64_t* out_size)
{
  if (!out_size) {
    return false;
  }
  if (!has_compression &&
      rgw_get_aead_original_size(dpp, attrs, out_size)) {
    return true;
  }
  return rgw_get_aead_decrypted_size(dpp, attrs, encrypted_size, out_size);
}

void RGWGetObj::execute(optional_yield y)
{
  bufferlist bl;
  gc_invalidate_time = ceph_clock_now();
  gc_invalidate_time += (s->cct->_conf->rgw_gc_obj_min_wait / 2);

  bool need_decompress = false;
  int64_t ofs_x = 0, end_x = 0;
  bool encrypted = false;

  RGWGetObj_CB cb(this);
  RGWGetObj_Filter* filter = (RGWGetObj_Filter *)&cb;
  boost::optional<RGWGetObj_Decompress> decompress;
#ifdef WITH_ARROW_FLIGHT
  boost::optional<rgw::flight::FlightGetObj_Filter> flight_filter;
#endif
  std::unique_ptr<RGWGetObj_Filter> decrypt;
  std::unique_ptr<RGWGetObj_Filter> run_lua;
  map<string, bufferlist>::iterator attr_iter;

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_get_obj, 1);

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op;
  std::string etag;
  const bool cache_request =
    s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST").has_value();
  const bool native_metadata = has_salad_metadata();

  const auto normalize_range = [&] {
#ifdef WITH_RADOSGW_RADOS
    if (native_metadata) {
      const auto range = salad_op::bounded_range_for(
        s->obj_size,
        {
          .first = ofs,
          .last = end
        });

      if (!range) {
        return -ERANGE;
      }

      ofs = range->first;
      end = range->last;

      return 0;
    }
#endif

    return s->object->range_to_ofs(s->obj_size, ofs, end);
  };

  const auto iterate_bytes = [&] {
#ifdef WITH_RADOSGW_RADOS
    if (native_metadata) {
      if (!salad_read_session) {
        ldpp_dout(this, 0)
          << "SALAD object data requested without a read session" << dendl;
        return -EIO;
      }

      const auto extent = datum::byte_extent {
        .offset = static_cast<salad_data::byte_count>(ofs_x),
        .length = 1 + static_cast<salad_data::byte_count>(end_x) -
                  static_cast<salad_data::byte_count>(ofs_x)
      };

      return rgw::salad::attachment::s3::object_read_error(
        salad_read_session->iterate(*this, extent, *filter, s->yield));
    }
#endif

    return read_op->iterate(this, ofs_x, end_x, filter, s->yield);
  };

  op_ret = get_params(y);
  if (op_ret < 0)
    goto done_err;

  op_ret = init_common();
  if (op_ret < 0)
    goto done_err;

  if (native_metadata) {
    // Operation parameters are parsed after permission-stage source
    // selection, so catch FDB-only response gaps here:
    if (salad_metadata_source &&
        salad_integration::rgw_object_metadata_source::foundationdb ==
          *salad_metadata_source &&
        salad_metadata_status &&
        salad_integration::rgw_object_metadata_status::found ==
          *salad_metadata_status &&
        (if_match || if_nomatch || mod_ptr || unmod_ptr)) {
      op_ret = -ENOTSUP;

      goto done_err;
    }

    op_ret = evaluate_salad_conditions();

    if (op_ret < 0) {
      goto done_err;
    }
  }

#ifdef WITH_RADOSGW_RADOS
  if (native_metadata) {
    op_ret = select_salad_part(y);

    if (op_ret < 0) {
      goto done_err;
    }
  }
#endif

  if (!native_metadata) {
    read_op = s->object->get_read_op();

    read_op->params.mod_ptr = mod_ptr;
    read_op->params.unmod_ptr = unmod_ptr;
    // System requests compare the complete timestamp and version weight:
    read_op->params.high_precision_time = s->system_request;
    read_op->params.mod_zone_id = mod_zone_id;
    read_op->params.mod_pg_ver = mod_pg_ver;
    read_op->params.if_match = if_match;
    read_op->params.if_nomatch = if_nomatch;
    read_op->params.lastmod = &lastmod;

    if (multipart_part_num) {
      read_op->params.part_num = &*multipart_part_num;
    }

    if (cache_request) {
      s->object->set_cache_request();
    }

    op_ret = read_op->prepare(s->yield, this);
    version_id = s->object->get_instance();
    s->obj_size = s->object->get_size();
    // Preserve encrypted size before transforms change the response size:
    encrypted_obj_size = s->obj_size;
    attrs = s->object->get_attrs();
    multipart_parts_count = read_op->params.parts_count;
    if (multipart_part_num && attrs.contains(rgw::multipart::layout_attribute)) {
      version_id.clear();
    }

    if (op_ret < 0) {
      goto done_err;
    }
  }

  /* STAT ops don't need data, and do no i/o */
  if (get_type() == RGW_OP_STAT_OBJ) {
    return;
  }
  
  if (s->info.env->exists("HTTP_X_RGW_AUTH")) {
    total_len = 0;
    op_ret = 0;
    if (native_metadata) {
      ldpp_dout(this, 20) << "SALad object auth probe native: " << s->object_key << dendl;
    }
    op_ret = send_response_data(bl, 0, 0);
    return;
  }
  /* start gettorrent */
  if (get_torrent) {
    attr_iter = attrs.find(RGW_ATTR_CRYPT_MODE);
    if (attr_iter != attrs.end()) {
      std::string crypt_mode = attr_iter->second.to_str();
      // Block torrents for any SSE-C mode (SSE-C-AES256, SSE-C-AES256-GCM, etc.)
      if (crypt_mode.compare(0, 5, "SSE-C") == 0) {
        ldpp_dout(this, 0) << "ERROR: torrents are not supported for objects "
            "encrypted with SSE-C" << dendl;
        op_ret = -EINVAL;
        goto done_err;
      }
    }
    // read torrent info from attr
    bufferlist torrentbl;
#ifdef WITH_RADOSGW_RADOS
    if (native_metadata) {
      bufferlist info;
      const auto found = attrs.find(RGW_ATTR_TORRENT);
      if (found != attrs.end()) {
        info = found->second;
      }
      if (found == attrs.end()) {
        if (!salad_read_session) {
          op_ret = -EIO;
          goto done_err;
        }
        auto legacy = salad_read_session->torrent_info(*this, y);
        if (!legacy) {
          op_ret = rgw::salad::attachment::s3::object_read_error(legacy.error());
          goto done_err;
        }
        info = std::move(*legacy);
      }
      op_ret = rgw_encode_torrent_file(this, std::move(info), torrentbl);
      ldpp_dout(this, 20) << "SALad GetObjectTorrent native: " << s->object_key << dendl;
    }
    if (!native_metadata)
#endif
    {
      op_ret = rgw_read_torrent_file(this, s->object.get(), torrentbl, y);
    }
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to get_torrent_file ret= " << op_ret
                       << dendl;
      goto done_err;
    }
    total_len = torrentbl.length();
    op_ret = send_response_data(torrentbl, 0, torrentbl.length());
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to send_response_data ret= " << op_ret << dendl;
      goto done_err;
    }
    return;
  }
  /* end gettorrent */

  // run lua script on decompressed and decrypted data - first filter runs last
  op_ret = get_lua_filter(&run_lua, filter);
  if (run_lua != nullptr) {
    filter = run_lua.get();
  }
  if (op_ret < 0) {
    goto done_err;
  }

#ifdef WITH_ARROW_FLIGHT
  if (s->penv.flight_store) {
    if (ofs == 0) {
      // insert a GetObj_Filter to monitor and create flight
      flight_filter.emplace(s, filter);
      filter = &*flight_filter;
    }
  } else {
    ldpp_dout(this, 0) << "ERROR: flight_store not created in " << __func__ << dendl;
  }
#endif


  op_ret = rgw_compression_info_from_attrset(attrs, need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info, cannot decompress" << dendl;
    goto done_err;
  }

  // where encryption and compression are combined, compression was applied to
  // the data before encryption. if the system header rgwx-skip-decrypt is
  // present, we have to skip the decompression filter too
  encrypted = attrs.count(RGW_ATTR_CRYPT_MODE);

  if (need_decompress && (!encrypted || !skip_decrypt)) {
    set_response_size(cs_info.orig_size);
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }

  if (!native_metadata) {
    handle_replication_status_header(this, y, attrs, s, lastmod);
  }

  attr_iter = attrs.find(RGW_ATTR_OBJ_REPLICATION_TRACE);
  if (attr_iter != attrs.end()) {
    try {
      std::vector<rgw_zone_set_entry> zones;
      auto p = attr_iter->second.cbegin();
      decode(zones, p);
      for (const auto& zone: zones) {
        if (zone == dst_zone_trace) {
          op_ret = -ERR_NOT_MODIFIED;
          ldpp_dout(this, 4) << "Object already has been copied to this destination. Returning "
            << op_ret << dendl;
          goto done_err;
        }
      }
    } catch (const buffer::error&) {}
  }

  if (get_type() == RGW_OP_GET_OBJ && get_data && !native_metadata) {
    std::optional<uint64_t> days;
    op_ret = handle_cloudtier_obj(s, this, driver, attrs, sync_cloudtiered, days, true, y);
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "Cannot get cloud tiered object: " << *s->object
                       <<". Failing with " << op_ret << dendl;
      goto done_err;
    }
    // If restore completed (via wait), invalidate cache and reload attrs
    if (op_ret == static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored)) {
      // Invalidate cached state to force fresh read from RADOS with updated manifest
      s->object->invalidate();

      op_ret = s->object->get_obj_attrs(y, this);
      if (op_ret < 0) {
        ldpp_dout(this, 0) << "ERROR: failed to reload attrs after restore" << dendl;
        goto done_err;
      }
      attrs = s->object->get_attrs();
      s->obj_size = s->object->get_size();
      if (multipart_part_num && attrs.contains(rgw::multipart::layout_attribute)) {
        // The cold part view referred to a stub. Bind its logical range to the
        // restored parent's fresh manifest and physical generation.
        op_ret = read_op->prepare(y, this);
        if (op_ret < 0) {
          goto done_err;
        }
        attrs = s->object->get_attrs();
        s->obj_size = s->object->get_size();
        encrypted_obj_size = s->obj_size;
        multipart_parts_count = read_op->params.parts_count;
      }
    }
  }

  attr_iter = attrs.find(RGW_ATTR_USER_MANIFEST);
  if (attr_iter != attrs.end() && !skip_manifest) {
    op_ret = handle_user_manifest(attr_iter->second.c_str(), y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to handle user manifest ret="
		       << op_ret << dendl;
      goto done_err;
    }
    return;
  }

  attr_iter = attrs.find(RGW_ATTR_SLO_MANIFEST);
  if (attr_iter != attrs.end() && !skip_manifest) {
    is_slo = true;
    op_ret = handle_slo_manifest(attr_iter->second, y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to handle slo manifest ret=" << op_ret
		       << dendl;
      goto done_err;
    }
    return;
  }

  /**
   * For AEAD encryption: use original size for Content-Length/ranges.
   * Key rule: compression active => never use AEAD decrypted fallback.
   * Use encrypted_obj_size (saved earlier) as the raw encrypted input.
   */
  if (encrypted && !skip_decrypt) {
    if (need_decompress) {
      // compression active: cs_info.orig_size already set obj_size
    } else {
      // no compression: try ORIGINAL_SIZE, then decrypted fallback
      uint64_t size = 0;
      if (rgw_calc_aead_obj_size(this, attrs, encrypted_obj_size, false, &size)) {
        set_response_size(size);
      }
    }
  }

  // for range requests with obj size 0
  if (range_str && !(s->obj_size)) {
    total_len = 0;
    op_ret = -ERANGE;
    goto done_err;
  }

  op_ret = normalize_range();

  if (op_ret < 0)
    goto done_err;
  total_len = (ofs <= end ? end + 1 - ofs : 0);

  /* Check whether the object has expired. Swift API documentation
   * stands that we should return 404 Not Found in such case. */
  if (need_object_expiration()) {
    const bool expired = [&] {
      if (!native_metadata) {
        return s->object->is_expired();
      }
      const auto attr = attrs.find(RGW_ATTR_DELETE_AT);
      if (std::end(attrs) == attr) {
        return false;
      }
      try
       {
        utime_t deadline;
        auto input = attr->second.cbegin();
        decode(deadline, input);
        return !deadline.is_zero() && deadline <= ceph_clock_now();
       }
      catch (const buffer::error&)
       {
        ldpp_dout(this, 0) << "ERROR: failed to decode " RGW_ATTR_DELETE_AT " attr" << dendl;
        return false;
       }
    }();
    if (expired) {
      op_ret = -ENOENT;
      goto done_err;
    }
  }

  /* Decode S3 objtags, if any */
  rgw_cond_decode_objtags(s, attrs);

  start = ofs;

  attr_iter = attrs.find(RGW_ATTR_MANIFEST);
  op_ret = this->get_decrypt_filter(&decrypt, filter,
                                    attr_iter != attrs.end() ? &(attr_iter->second) : nullptr);
  if (decrypt != nullptr) {
    filter = decrypt.get();
  }
  if (op_ret < 0) {
    goto done_err;
  }

  ofs_x = ofs;
  end_x = end;
  filter->fixup_range(ofs_x, end_x);


  if (!get_data || ofs > end) {
    send_response_data(bl, 0, 0);
    if (!get_data) {
      rgw::op_counters::inc(counters, l_rgw_op_head_obj, 1);
      rgw::op_counters::tinc(counters, l_rgw_op_head_obj_lat, s->time_elapsed());
    }
    return;
  }

  rgw::op_counters::inc(counters, l_rgw_op_get_obj_b, end-ofs);

  op_ret = iterate_bytes();

  if (op_ret >= 0)
    op_ret = filter->flush();

  rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat, s->time_elapsed());

  if (op_ret < 0) {
    goto done_err;
  }

  op_ret = send_response_data(bl, 0, 0);
  if (op_ret < 0) {
    goto done_err;
  }
  return;

done_err:
  send_response_data_error(y);
}

int RGWGetObj::init_common()
{
  if (range_str) {
    /* range parsed error when prefetch */
    if (!range_parsed) {
      int r = parse_range();
      if (r < 0)
        return r;
    }
  }
  if (if_mod) {
    if (parse_time(if_mod, &mod_time) < 0)
      return -EINVAL;
    mod_ptr = &mod_time;
  }

  if (if_unmod) {
    if (parse_time(if_unmod, &unmod_time) < 0)
      return -EINVAL;
    unmod_ptr = &unmod_time;
  }

  return 0;
}

int RGWListBuckets::verify_permission(optional_yield y)
{
  rgw::Partition partition = rgw::Partition::aws;
  rgw::Service service = rgw::Service::s3;

  const std::string& tenant = s->auth.identity->get_tenant();
  if (!verify_user_permission(this, s, ARN(partition, service, "", tenant, "*"), rgw::IAM::s3ListAllMyBuckets, false)) {
    return -EACCES;
  }

  return 0;
}

int RGWGetUsage::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  return 0;
}

void RGWListBuckets::execute(optional_yield y)
{
  execute_listing(s->penv.owner_buckets, nullptr, y);
}

void RGWListBuckets::execute_native(const rgw::salad::owner_bucket_reader& reader,
                                    const rgw_user& user, optional_yield y)
{
  execute_listing(reader, &user, y);
}

void RGWGetUsage::execute(optional_yield y)
{
  uint64_t start_epoch = 0;
  uint64_t end_epoch = (uint64_t)-1;
  op_ret = get_params(y);
  if (op_ret < 0)
    return;
    
  if (!start_date.empty()) {
    op_ret = utime_t::parse_date(start_date, &start_epoch, NULL);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to parse start date" << dendl;
      return;
    }
  }
    
  if (!end_date.empty()) {
    op_ret = utime_t::parse_date(end_date, &end_epoch, NULL);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to parse end date" << dendl;
      return;
    }
  }
     
  uint32_t max_entries = 1000;

  bool is_truncated = true;

  RGWUsageIter usage_iter;

  while (is_truncated) {
    if (s->bucket) {
      op_ret = s->bucket->read_usage(this, start_epoch, end_epoch, max_entries, &is_truncated,
				     usage_iter, usage);
    } else {
      op_ret = s->user->read_usage(this, start_epoch, end_epoch, max_entries, &is_truncated,
				   usage_iter, usage);
    }
    if (op_ret == -ENOENT) {
      op_ret = 0;
      is_truncated = false;
    }

    if (op_ret < 0) {
      return;
    }
  }

  op_ret = rgw_sync_all_stats(this, y, driver, s->penv.owner_buckets, s->user->get_id(),
                              s->user->get_tenant());
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to sync user stats" << dendl;
    return;
  }

  op_ret = rgw_user_get_all_buckets_stats(
      this, driver, s->user.get(), s->penv.owner_buckets, buckets_usage, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get user's buckets stats" << dendl;
    return;
  }

  ceph::real_time synced; // ignored
  ceph::real_time updated; // ignored
  op_ret = driver->load_stats(this, y, s->user->get_id(),
                              stats, synced, updated);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: can't read user header"  << dendl;
    return;
  }
  
  return;
}

int RGWStatAccount::verify_permission(optional_yield y)
{
  if (!verify_user_permission_no_policy(this, s, RGW_PERM_READ)) {
    return -EACCES;
  }

  return 0;
}

int RGWStatBucket::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // This (a HEAD request on a bucket) is governed by the s3:ListBucket permission.
  if (!verify_bucket_permission(this, s, rgw::IAM::s3ListBucket)) {
    return -EACCES;
  }

  return 0;
}

void RGWStatBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// read the bucket's stats for RGWObjCategory::Main
static int load_bucket_stats(const DoutPrefixProvider* dpp, optional_yield y,
                             rgw::sal::Bucket& bucket, RGWStorageStats& stats)
{
  const auto& index = bucket.get_info().layout.current_index;
  std::string bver, mver; // ignored
  std::map<RGWObjCategory, RGWStorageStats> categories;

  int r = bucket.read_stats(dpp, y, index, -1, &bver, &mver, categories);
  if (r < 0) {
    return r;
  }
  stats = categories[RGWObjCategory::Main];
  return 0;
}

void RGWStatBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  op_ret = load_bucket_stats(this, y, *s->bucket, stats);
}

int RGWListBucket::verify_permission(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return op_ret;
  }
  if (!prefix.empty())
    s->env.emplace("s3:prefix", prefix);

  if (!delimiter.empty())
    s->env.emplace("s3:delimiter", delimiter);

  s->env.emplace("s3:max-keys", std::to_string(max));

  // expose rgw's allow-unordered extension to policy evaluation
  s->env.emplace("rgw:allow-unordered", allow_unordered ? "true" : "false");

  if (const auto tags = salad::rgw::prepare_bucket_iam_tags(*this, *s);
      tags && *tags < 0) {
    return *tags;
  }

  if (!verify_bucket_permission(this,
                                s,
				list_versions ?
				rgw::IAM::s3ListBucketVersions :
				rgw::IAM::s3ListBucket)) {
    return -EACCES;
  }

  return 0;
}

int RGWListBucket::parse_max_keys()
{
  // Bound max value of max-keys to configured value for security
  // Bound min value of max-keys to '0'
  // Some S3 clients explicitly send max-keys=0 to detect if the bucket is
  // empty without listing any items.
  return parse_value_and_bound(max_keys, max, 0,
			g_conf().get_val<uint64_t>("rgw_max_listing_results"),
			default_max);
}

RGWListBucket::RGWListBucket() = default;

RGWListBucket::~RGWListBucket() = default;

void RGWListBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWListBucket::execute(optional_yield y)
{
  execute_listing(nullptr, y);
}

void RGWListBucket::execute_native(const rgw_user& user, optional_yield y)
{
  execute_listing(&user, y);
}

void RGWListBucket::execute_listing(const rgw_user* native_user, optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  auto* observed_bucket = s->get_bucket_info();
  if (!observed_bucket) {
    op_ret = -EIO;
    return;
  }
  auto& bucket_info = *observed_bucket;

  if (const auto& current_index = bucket_info.layout.current_index;
      current_index.layout.type == rgw::BucketIndexType::Indexless) {
    s->err.message = "Indexless buckets cannot be listed";
    op_ret = -ERR_METHOD_NOT_ALLOWED;
    return;
  }

  if (allow_unordered && !delimiter.empty()) {
    ldpp_dout(this, 0) <<
      "ERROR: unordered bucket listing requested with a delimiter" << dendl;
    op_ret = -EINVAL;
    return;
  }

  if (need_container_stats()) {
    stats.emplace();
    if (int ret = load_bucket_stats(this, y, *s->bucket, *stats); ret < 0) {
      stats = std::nullopt; // just don't return stats
    }
  }

#ifdef WITH_RADOSGW_RADOS
  // Freeze route admission and its backend for this request:
  const auto route_features = salad_api::object_listing_route_features {
    .s3_xml = "s3" == s->dialect && RGWFormat::XML == s->format,
    .website = 0 != (s->prot_flags & RGW_REST_WEBSITE),
    .system_request = s->system_request,
    .unordered = allow_unordered,
    .explicit_shard = 0 <= shard_id,
    .cache_request = s->info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
    .v2_versions = list_versions && "2" == s->info.args.get("list-type")
  };
  salad_page.reset();
  auto selected_listing = salad_api::select_catalog_listing(
    *this, s->penv.salad_rados, s->penv.salad_catalog_bindings,
    bucket_info, route_features, y);

  if (!selected_listing) {
    op_ret = selected_listing.error();
    return;
  }

  auto& salad_listing = *selected_listing;
  if (salad_listing) {
    auto page = salad_listing->read_page(
      prefix, delimiter, marker, end_marker, list_versions, max);

    if (!page) {
      op_ret = page.error();
    }

    if (page) {
      salad_page = std::make_unique<
        salad_op::object_listing_page>(std::move(*page));
    }
  }
#else
  constexpr auto salad_listing = std::optional<int> {};
#endif

  if (!salad_listing) {
    if (!s->bucket) {
      op_ret = -ENOTSUP;
      return;
    }
    rgw::sal::Bucket::ListParams params;
    rgw::sal::Bucket::ListResults results;
    params.prefix = prefix;
    params.delim = delimiter;
    params.marker = marker;
    params.end_marker = end_marker;
    params.list_versions = list_versions;
    params.allow_unordered = allow_unordered;
    params.shard_id = shard_id;

    if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST")) {
      s->bucket->set_cache_request();
    }

    op_ret = s->bucket->list(this, params, max, results, y);

    if (op_ret >= 0) {
      next_marker = results.next_marker;
      is_truncated = results.is_truncated;
      objs = std::move(results.objs);
      common_prefixes = std::move(results.common_prefixes);
    }
  }

  auto counters = native_user
    ? salad::rgw::lookup_counters(native_user->id, native_user->tenant,
        s->bucket_name, s->bucket_tenant)
    : rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_list_obj, 1);
  rgw::op_counters::tinc(counters, l_rgw_op_list_obj_lat, s->time_elapsed());
}

static int get_account_max_buckets(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   rgw::sal::Driver* driver,
                                   const rgw_account_id& id,
                                   int32_t& max_buckets)
{
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  int ret = driver->load_account_by_id(dpp, y, id, info, attrs, objv);
  if (ret < 0) {
    ldpp_dout(dpp, 4) << "failed to load account owner: " << cpp_strerror(ret) << dendl;
    return ret;
  }

  max_buckets = info.max_buckets;
  return 0;
}

// list the user's buckets to check whether they're at their maximum
static int check_owner_max_buckets(const DoutPrefixProvider* dpp,
                                   rgw::sal::Driver* driver, req_state* s,
                                   optional_yield y)
{
  int32_t remaining = 0;

  const rgw_account_id* account = std::get_if<rgw_account_id>(&s->owner.id);
  if (account) {
    int ret = get_account_max_buckets(dpp, y, driver, *account, remaining);
    if (ret < 0) {
      return ret;
    }
  } else {
    remaining = s->user->get_max_buckets();
  }

  const uint64_t chunk_size = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;
  const std::string& tenant = s->auth.identity->get_tenant();

  return rgw::salad::check_owner_bucket_limit(s->penv.owner_buckets, *driver, dpp, y,
                                              s->owner.id, tenant, remaining, chunk_size);
}

int RGWCreateBucket::verify_permission(optional_yield y)
{
  /* This check is mostly needed for S3 that doesn't support account ACL.
   * Swift doesn't allow to delegate any permission to an anonymous user,
   * so it will become an early exit in such case. */
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  rgw_bucket bucket;
  bucket.name = s->bucket_name;
  bucket.tenant = s->bucket_tenant;
  ARN arn = ARN(bucket);
  if (!verify_user_permission(this, s, arn, rgw::IAM::s3CreateBucket, false)) {
    return -EACCES;
  }

  std::optional<std::int32_t> native_maximum_buckets;
#ifdef WITH_RADOSGW_RADOS
  const auto route_features =
    salad_integration::bucket_create_route_features {
      .s3 = "s3" == s->dialect,
      .metadata_master = s->penv.site->is_meta_master(),
      .system_request = s->system_request,
      .acl_grant_headers = s->has_acl_header
    };
  native_rados_create = s->penv.salad_rados &&
                        salad_integration::supports_bucket_create_route(
                          route_features) &&
                        salad_api::route_enabled(
                          *this,
                          salad_api::request_route::create_bucket);

  if ("direct-s3" == s->cct->_conf.get_val<std::string>("rgw_salad_profile") && !native_rados_create) {
    return -ERR_NOT_IMPLEMENTED;
  }

  if (native_rados_create) {
    auto constraints =
      salad_integration::read_rados_bucket_creation_constraints(
        *this, s->penv.salad_rados->get(), s->owner.id,
        s->user->get_max_buckets(), y);

    if (!constraints) {
      ldpp_dout(this, 1) << "ERROR: failed to load bucket owner's native "
                            "creation constraints: "
                         << cpp_strerror(constraints.error()) << dendl;
      return -EACCES;
    }

    auto bucket_config = salad::rgw::read_public_access(s->bucket_attrs);
    auto account_config =
      salad::rgw::read_public_access(constraints->account_attrs);
    s->public_access_block = config_union(bucket_config, account_config);
    native_maximum_buckets = constraints->maximum_buckets;
  }
#endif

  if (!native_maximum_buckets) {
    // CreateBucket doesn't call rgw_build_bucket_policies() to initialize
    // this:
    const auto r = read_public_access_conf(
      this, y, driver, s->owner.id, s->bucket_attrs,
      s->public_access_block);

    if (r < 0) {
      return -EACCES;
    }
  }

  // reject public canned acls
  if (s->public_access_block.BlockPublicAcls &&
      (s->canned_acl == "public-read" ||
       s->canned_acl == "public-read-write" ||
       s->canned_acl == "authenticated-read")) {
    return -EACCES;
  }

  if (object_ownership) {
    // x-amz-object-ownership requires s3:PutBucketOwnershipControls permission
    if (!verify_user_permission(this, s, arn, rgw::IAM::s3PutBucketOwnershipControls, false)) {
      return -EACCES;
    }
  }

  if (s->auth.identity->get_tenant() != s->bucket_tenant) {
    //AssumeRole is meant for cross account access
    if (s->auth.identity->get_identity_type() != TYPE_ROLE) {
      ldpp_dout(this, 10) << "user cannot create a bucket in a different tenant"
                        << " (user_id.tenant=" << s->user->get_tenant()
                        << " requested=" << s->bucket_tenant << ")"
                        << dendl;
      return -EACCES;
    }
  }

#ifdef WITH_RADOSGW_RADOS
  if (native_maximum_buckets) {
    const auto limit = salad_integration::check_rados_bucket_limit(
      *this, s->penv.salad_rados->get(), s->owner.id,
      s->auth.identity->get_tenant(), *native_maximum_buckets,
      s->cct->_conf->rgw_list_buckets_max_chunk, y);

    if (limit) { return 0; }
    if (-ERR_TOO_MANY_BUCKETS == limit.error()) {
      const auto existing = rgw::salad::attachment::find_direct_bucket(*this,
        s->penv.salad_rados->get(), rgw_bucket {s->bucket_tenant, s->bucket_name}, y);
      if (existing && *existing && (**existing).native.bucket.owner == s->owner.id) { return 0; }
    }
    return limit.error();
  }
#endif

  return check_owner_max_buckets(this, driver, s, y);
}

void RGWCreateBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

static void prepare_add_del_attrs(const map<string, bufferlist>& orig_attrs,
                                  map<string, bufferlist>& out_attrs,
                                  map<string, bufferlist>& out_rmattrs)
{
  for (const auto& kv : orig_attrs) {
    const string& name = kv.first;

    /* Check if the attr is user-defined metadata item. */
    if (name.compare(0, sizeof(RGW_ATTR_META_PREFIX) - 1,
                     RGW_ATTR_META_PREFIX) == 0) {
      /* For the objects all existing meta attrs have to be removed. */
      out_rmattrs[name] = kv.second;
    } else if (out_attrs.find(name) == std::end(out_attrs)) {
      out_attrs[name] = kv.second;
    }
  }
}

/* Fuse resource metadata basing on original attributes in @orig_attrs, set
 * of _custom_ attribute names to remove in @rmattr_names and attributes in
 * @out_attrs. Place results in @out_attrs.
 *
 * NOTE: it's supposed that all special attrs already present in @out_attrs
 * will be preserved without any change. Special attributes are those which
 * names start with RGW_ATTR_META_PREFIX. They're complement to custom ones
 * used for X-Account-Meta-*, X-Container-Meta-*, X-Amz-Meta and so on.  */
static void prepare_add_del_attrs(const map<string, bufferlist>& orig_attrs,
                                  const set<string>& rmattr_names,
                                  map<string, bufferlist>& out_attrs)
{
  for (const auto& kv : orig_attrs) {
    const string& name = kv.first;

    /* Check if the attr is user-defined metadata item. */
    if (name.compare(0, strlen(RGW_ATTR_META_PREFIX),
                     RGW_ATTR_META_PREFIX) == 0) {
      /* For the buckets all existing meta attrs are preserved,
         except those that are listed in rmattr_names. */
      if (rmattr_names.find(name) != std::end(rmattr_names)) {
        const auto aiter = out_attrs.find(name);

        if (aiter != std::end(out_attrs)) {
          out_attrs.erase(aiter);
        }
      } else {
        /* emplace() won't alter the map if the key is already present.
         * This behaviour is fully intensional here. */
        out_attrs.emplace(kv);
      }
    } else if (out_attrs.find(name) == std::end(out_attrs)) {
      out_attrs[name] = kv.second;
    }
  }
}


static void populate_with_generic_attrs(const req_state * const s,
                                        map<string, bufferlist>& out_attrs)
{
  for (const auto& kv : s->generic_attrs) {
    bufferlist& attrbl = out_attrs[kv.first];
    const string& val = kv.second;
    attrbl.clear();
    attrbl.append(val.c_str(), val.size() + 1);
  }
}


static int filter_out_quota_info(std::map<std::string, bufferlist>& add_attrs,
                                 const std::set<std::string>& rmattr_names,
                                 RGWQuotaInfo& quota,
                                 bool * quota_extracted = nullptr)
{
  bool extracted = false;

  /* Put new limit on max objects. */
  auto iter = add_attrs.find(RGW_ATTR_QUOTA_NOBJS);
  std::string err;
  if (std::end(add_attrs) != iter) {
    quota.max_objects =
      static_cast<int64_t>(strict_strtoll(iter->second.c_str(), 10, &err));
    if (!err.empty()) {
      return -EINVAL;
    }
    add_attrs.erase(iter);
    extracted = true;
  }

  /* Put new limit on bucket (container) size. */
  iter = add_attrs.find(RGW_ATTR_QUOTA_MSIZE);
  if (iter != add_attrs.end()) {
    quota.max_size =
      static_cast<int64_t>(strict_strtoll(iter->second.c_str(), 10, &err));
    if (!err.empty()) {
      return -EINVAL;
    }
    add_attrs.erase(iter);
    extracted = true;
  }

  for (const auto& name : rmattr_names) {
    /* Remove limit on max objects. */
    if (name.compare(RGW_ATTR_QUOTA_NOBJS) == 0) {
      quota.max_objects = -1;
      extracted = true;
    }

    /* Remove limit on max bucket size. */
    if (name.compare(RGW_ATTR_QUOTA_MSIZE) == 0) {
      quota.max_size = -1;
      extracted = true;
    }
  }

  /* Swift requires checking on raw usage instead of the 4 KiB rounded one. */
  quota.check_on_raw = true;
  quota.enabled = quota.max_size > 0 || quota.max_objects > 0;

  if (quota_extracted) {
    *quota_extracted = extracted;
  }

  return 0;
}


static void filter_out_website(std::map<std::string, ceph::bufferlist>& add_attrs,
                               const std::set<std::string>& rmattr_names,
                               RGWBucketWebsiteConf& ws_conf)
{
  std::string lstval;

  /* Let's define a mapping between each custom attribute and the memory where
   * attribute's value should be stored. The memory location is expressed by
   * a non-const reference. */
  const auto mapping  = {
    std::make_pair(RGW_ATTR_WEB_INDEX,     std::ref(ws_conf.index_doc_suffix)),
    std::make_pair(RGW_ATTR_WEB_ERROR,     std::ref(ws_conf.error_doc)),
    std::make_pair(RGW_ATTR_WEB_LISTINGS,  std::ref(lstval)),
    std::make_pair(RGW_ATTR_WEB_LIST_CSS,  std::ref(ws_conf.listing_css_doc)),
    std::make_pair(RGW_ATTR_SUBDIR_MARKER, std::ref(ws_conf.subdir_marker))
  };

  for (const auto& kv : mapping) {
    const char * const key = kv.first;
    auto& target = kv.second;

    auto iter = add_attrs.find(key);

    if (std::end(add_attrs) != iter) {
      /* The "target" is a reference to ws_conf. */
      target = iter->second.c_str();
      add_attrs.erase(iter);
    }

    if (rmattr_names.count(key)) {
      target = std::string();
    }
  }

  if (! lstval.empty()) {
    ws_conf.listing_enabled = boost::algorithm::iequals(lstval, "true");
  }
}

int select_bucket_placement(const DoutPrefixProvider* dpp,
                                   const RGWZoneGroup& zonegroup,
                                   const RGWUserInfo& user,
                                   rgw_placement_rule& rule)
{
  std::string_view selected = "requested";

  // select placement: requested rule > user default > zonegroup default
  if (rule.name.empty()) {
    selected = "user-default";
    rule.inherit_from(user.default_placement);
    if (rule.name.empty()) {
      selected = "zonegroup-default";
      rule.inherit_from(zonegroup.default_placement);
      if (rule.name.empty()) {
        ldpp_dout(dpp, 0) << "ERROR: misconfigured zonegroup " << zonegroup.id
            << ", default placement should not be empty" << dendl;
        return -ERR_ZONEGROUP_DEFAULT_PLACEMENT_MISCONFIGURATION;
      }
    }
  }

  // look up the zonegroup placement target
  auto target = zonegroup.placement_targets.find(rule.name);
  if (target == zonegroup.placement_targets.end()) {
    ldpp_dout(dpp, 0) << "could not find " << selected << " placement target "
        << rule.name << " within zonegroup" << dendl;
    return -ERR_INVALID_LOCATION_CONSTRAINT;
  }

  // check the user's permission tags
  if (!target->second.user_permitted(user.placement_tags)) {
    ldpp_dout(dpp, 0) << "user not permitted to use placement rule "
        << target->first << dendl;
    return -EPERM;
  }

  ldpp_dout(dpp, 20) << "using " << selected << " placement target "
      << rule.name << dendl;
  return 0;
}

int put_swift_bucket_metadata(const DoutPrefixProvider* dpp,
                              req_state* s,
                              RGWAccessControlPolicy& policy,
                              bool const has_policy,
                              uint32_t policy_rw_mask,
                              const RGWCORSConfiguration& cors_config,
                              bool const has_cors,
                              std::optional<std::string> swift_ver_location,
                              const std::set<std::string>& rmattr_names,
                              optional_yield y) {
  std::map<std::string, ceph::bufferlist> attrs;
  int op_ret = rgw_get_request_metadata(dpp, s->cct, s->info, attrs, false);
  if (op_ret < 0) {
    return op_ret;
  }

  return retry_raced_bucket_write(
      dpp, s->bucket.get(),
      [s, has_policy, policy_rw_mask, &policy, cors_config, has_cors, &attrs,
       dpp, rmattr_names, swift_ver_location] {
        /* Encode special metadata first as we're using std::map::emplace under
         * the hood. This method will add the new items only if the map doesn't
         * contain such keys yet. */
        if (has_policy) {
          if (s->dialect.compare("swift") == 0) {
            rgw::swift::merge_policy(policy_rw_mask, s->bucket_acl, policy);
          }
          buffer::list bl;
          policy.encode(bl);
          attrs.emplace(RGW_ATTR_ACL, std::move(bl));
        }

        if (has_cors) {
          buffer::list bl;
          cors_config.encode(bl);
          attrs.emplace(RGW_ATTR_CORS, std::move(bl));
        }

        /* It's supposed that following functions WILL NOT change any
         * special attributes (like RGW_ATTR_ACL) if they are already
         * present in attrs. */
        prepare_add_del_attrs(s->bucket_attrs, rmattr_names, attrs);
        populate_with_generic_attrs(s, attrs);

        /* According to the Swift's behaviour and its container_quota
         * WSGI middleware implementation: anyone with write permissions
         * is able to set the bucket quota. This stays in contrast to
         * account quotas that can be set only by clients holding
         * reseller admin privileges. */
        int ret = filter_out_quota_info(attrs, rmattr_names,
                                        s->bucket->get_info().quota);
        if (ret < 0) {
          return ret;
        }

        if (swift_ver_location) {
          s->bucket->get_info().swift_ver_location = *swift_ver_location;
          s->bucket->get_info().swift_versioning =
              (!swift_ver_location->empty());
        }

        /* Web site of Swift API. */
        filter_out_website(attrs, rmattr_names,
                           s->bucket->get_info().website_conf);
        s->bucket->get_info().has_website =
            !s->bucket->get_info().website_conf.is_empty();

        /* Setting attributes also stores the provided bucket info. Due
         * to this fact, the new quota settings can be serialized with
         * the same call. */
        s->bucket->set_attrs(attrs);
        constexpr bool exclusive = false;  // overwrite
        constexpr ceph::real_time no_set_mtime{};
        return s->bucket->put_info(dpp, exclusive, no_set_mtime, s->yield);
      },
      y);
}

static void set_default_bucket_encryption(
    CephContext* cct, rgw::sal::Attrs& attrs)
{
  if (cct->_conf->rgw_s3_block_sse_c_by_default) {
    RGWBucketEncryptionConfig config(
        std::vector<std::string>{"SSE-C"});
    config.encode(attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY]);
  }
}

void RGWCreateBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  const rgw::SiteConfig& site = *s->penv.site;
  const std::optional<RGWPeriod>& period = site.get_period();
  const RGWZoneGroup& my_zonegroup = site.get_zonegroup();
  const std::string rgwx_zonegroup = s->info.args.get(RGW_SYS_PARAM_PREFIX "zonegroup");
  const RGWZoneGroup* bucket_zonegroup = &my_zonegroup;

  // Validate LocationConstraint if it's provided and enforcement is strict
  if (!location_constraint.empty() && !relaxed_region_enforcement) {
    if (period) {
      auto location_iter = period->period_map.zonegroups_by_api.find(location_constraint);
      if (location_iter == period->period_map.zonegroups_by_api.end()) {
        ldpp_dout(this, 0) << "location constraint (" << location_constraint
            << ") can't be found." << dendl;
        op_ret = -ERR_INVALID_LOCATION_CONSTRAINT;
        s->err.message = fmt::format("The {} location constraint is not valid.",
                                     location_constraint);
        return;
      }
      bucket_zonegroup = &location_iter->second;
    } else if (location_constraint != my_zonegroup.api_name) { // if we don't have a period, we can only use the current zonegroup - so check if the location matches by api name here
      ldpp_dout(this, 0) << "location constraint (" << location_constraint
          << ") doesn't match zonegroup (" << my_zonegroup.api_name << ")" << dendl;
      op_ret = -ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION;
      s->err.message = fmt::format("The {} location constraint is incompatible "
                                   "for the region specific endpoint this request was sent to.",
                                   location_constraint);
      return;
    }
  }
  // If it's a system request, use the provided zonegroup if available
  else if (s->system_request && !rgwx_zonegroup.empty()) {
    if (period) {
      auto zonegroup_iter = period->period_map.zonegroups.find(rgwx_zonegroup);
      if (zonegroup_iter == period->period_map.zonegroups.end()) {
        ldpp_dout(this, 0) << "could not find zonegroup " << rgwx_zonegroup
            << " in current period" << dendl;
        op_ret = -ENOENT;
        return;
      }
      bucket_zonegroup = &zonegroup_iter->second;
    }
  }

  const bool enforce_location_match =
    !period ||               // No period: no multisite, so no need to enforce location match.
    !s->system_request ||    // All user requests are enforced to match zonegroup's location.
    !my_zonegroup.is_master; // but if it's a system request (forwarded) only allow remote creation on master zonegroup.
  if (enforce_location_match && !my_zonegroup.equals(bucket_zonegroup->get_id())) {
    ldpp_dout(this, 0) << "location constraint (" << bucket_zonegroup->api_name
        << ") doesn't match zonegroup (" << my_zonegroup.api_name << ")" << dendl;
    op_ret = -ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION;
    s->err.message = fmt::format("The {} location constraint is incompatible "
                                 "for the region specific endpoint this request was sent to.",
                                 bucket_zonegroup->api_name);
    return;
  }

  // Set the final zonegroup ID
  createparams.zonegroup_id = bucket_zonegroup->id;

  // select and validate the placement target
  op_ret = select_bucket_placement(this, *bucket_zonegroup, s->user->get_info(),
                                   createparams.placement_rule);
  if (op_ret < 0) {
    return;
  }

  if (my_zonegroup.equals(bucket_zonegroup->get_id())) {
    // look up the zone placement pool
    createparams.zone_placement = rgw::find_zone_placement(
        this, site.get_zone_params(), createparams.placement_rule);
    if (!createparams.zone_placement) {
      op_ret = -ERR_INVALID_LOCATION_CONSTRAINT;
      return;
    }
  }

  std::optional<std::reference_wrapper<const RGWBucketInfo>> existing_info;
  std::optional<std::reference_wrapper<const map<string, bufferlist>>>
    existing_attrs;
  auto bucket_lookup_complete = false;
#ifdef WITH_RADOSGW_RADOS
  std::optional<salad_integration::rados_request_resources>
    native_resources;

  const auto native_status = [](const int status) {
    if (-ESHUTDOWN == status) { return -ERR_OPERATION_ABORTED; }
    if (-ENOTSUP == status) { return -ERR_NOT_IMPLEMENTED; }
    if (-EAGAIN == status || -ETIMEDOUT == status || -EINPROGRESS == status) {
      return -ERR_SERVICE_UNAVAILABLE;
    }
    return status;
  };
  std::optional<rgw::salad::direct::bucket_binding> direct_creation_binding;

  if (native_rados_create) {
    auto resolved = [this, y, &direct_creation_binding]()
      -> std::expected<salad_integration::rados_request_resources, int> {
      auto& rados = s->penv.salad_rados->get();
      const rgw_bucket requested {s->bucket_tenant, s->bucket_name};
      auto direct = rgw::salad::attachment::find_direct_bucket(*this, rados, requested, y);
      if (!direct) { return std::unexpected(direct.error()); }
      if (*direct) {
        direct_creation_binding = std::move((**direct).binding);
        return std::move((**direct).native);
      }
      return salad_integration::resolve_rados_request_resources(*this, rados, requested, y);
    }();

    if (!resolved && -ENOENT != resolved.error()) {
      op_ret = resolved.error();
      return;
    }

    if (resolved) {
      native_resources = std::move(*resolved);
      existing_info = std::cref(native_resources->bucket);
      existing_attrs = std::cref(native_resources->bucket_attrs);
    }

    s->bucket_exists = resolved.has_value();
    bucket_lookup_complete = true;
  }
#endif

  if (!bucket_lookup_complete) {
    // Read the bucket info if it exists:
    op_ret = driver->load_bucket(
      this, rgw_bucket {s->bucket_tenant, s->bucket_name}, &s->bucket, y);

    if (op_ret < 0 && -ENOENT != op_ret) {
      return;
    }

    s->bucket_exists = -ENOENT != op_ret;
    ceph_assert(s->bucket); // creates handle even on ENOENT

    if (s->bucket_exists) {
      existing_info = std::cref(s->bucket->get_info());
      existing_attrs = std::cref(s->bucket->get_attrs());
    }
  }

  if (s->bucket_exists) {
    ceph_assert(existing_info);
    ceph_assert(existing_attrs);
    const auto& info = existing_info->get();

    if (!s->system_request && createparams.zonegroup_id != info.zonegroup) {
      s->err.message = "Cannot modify existing bucket's zonegroup";
      op_ret = -EEXIST;
      return;
    }

    if (!createparams.swift_ver_location) {
      createparams.swift_ver_location = info.swift_ver_location;
    }

    // don't allow changes to placement
    if (createparams.placement_rule != info.placement_rule) {
      s->err.message = "Cannot modify existing bucket's placement rule";
      op_ret = -EEXIST;
      return;
    }

    // prevent re-creation with different index type or shard count
    if ((createparams.index_type && *createparams.index_type !=
         info.layout.current_index.layout.type) ||
        (createparams.index_shards && *createparams.index_shards !=
         info.layout.current_index.layout.normal.num_shards)) {
      s->err.message =
          "Cannot modify existing bucket's index type or shard count";
      op_ret = -EEXIST;
      return;
    }

    // don't allow changes to object lock
    if (createparams.obj_lock_enabled != info.obj_lock_enabled()) {
      s->err.message = "Cannot modify existing bucket's object lock";
      op_ret = -EEXIST;
      return;
    }

    // don't allow changes to the acl policy
    RGWAccessControlPolicy old_policy;
    int r = salad::rgw::read_acl(
      *this, existing_attrs->get(), info.owner, old_policy);
    if (r >= 0 && old_policy != policy) {
      s->err.message = "Cannot modify existing access control policy";
      op_ret = -EEXIST;
      return;
    }

#ifdef WITH_RADOSGW_RADOS
    if (direct_creation_binding) {
      if (info.owner != s->owner.id) {
        op_ret = -EEXIST;
        return;
      }
      const auto repaired = rgw::salad::attachment::enroll_direct_bucket(*this,
        s->penv.salad_rados->get(), *direct_creation_binding, info, existing_attrs->get(), y);
      op_ret = repaired ? -ERR_BUCKET_EXISTS : native_status(repaired.error().code);
      return;
    }
#endif

    // For s3::CreateBucket just return back if bucket exists, as we do not allow
    // any changes in bucket config param. need_metadata_upload() is always false
    // for S3, so use the check to decide if its s3 request and not swift request.
    auto reconcile_native_create = false;
#ifdef WITH_RADOSGW_RADOS
    reconcile_native_create = native_rados_create;
#endif

    if (!need_metadata_upload() && !reconcile_native_create) {
      op_ret = -ERR_BUCKET_EXISTS;
      return;
    }

    if (need_metadata_upload()) {
      // For swift, update the bucket metadata and do not call createbucket.
      op_ret = put_swift_bucket_metadata(
          this, s, policy, has_policy, policy_rw_mask, cors_config, has_cors,
          createparams.swift_ver_location, rmattr_names, y);
      return;
    }
  }

  s->bucket_owner = policy.get_owner();
  createparams.owner = s->bucket_owner.id;

  buffer::list aclbl;
  policy.encode(aclbl);
  createparams.attrs[RGW_ATTR_ACL] = std::move(aclbl);

  if (has_cors) {
    buffer::list corsbl;
    cors_config.encode(corsbl);
    createparams.attrs[RGW_ATTR_CORS] = std::move(corsbl);
  }

  if (object_ownership) {
    rgw::s3::OwnershipControls controls;
    controls.object_ownership = *object_ownership;
    encode(controls, createparams.attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  } // TODO: config option to set default ownership when not requested

  if (need_metadata_upload()) {
    /* It's supposed that following functions WILL NOT change any special
     * attributes (like RGW_ATTR_ACL) if they are already present in attrs. */
    op_ret = rgw_get_request_metadata(this, s->cct, s->info,
                                      createparams.attrs, false);
    if (op_ret < 0) {
      return;
    }
    prepare_add_del_attrs(s->bucket_attrs, rmattr_names, createparams.attrs);
    populate_with_generic_attrs(s, createparams.attrs);

    RGWQuotaInfo quota;
    op_ret = filter_out_quota_info(createparams.attrs, rmattr_names, quota);
    if (op_ret < 0) {
      return;
    }
    createparams.quota = quota;

    /* Web site of Swift API. */
    RGWBucketInfo& info = s->bucket->get_info();
    filter_out_website(createparams.attrs, rmattr_names, info.website_conf);
    info.has_website = !info.website_conf.is_empty();
  }

  set_default_bucket_encryption(s->cct, createparams.attrs);

#ifdef WITH_RADOSGW_RADOS
  const auto metadata_master = native_rados_create
    ? site.is_meta_master()
    : driver->is_meta_master();
#else
  const auto metadata_master = driver->is_meta_master();
#endif

  if (!metadata_master) {
    // apply bucket creation on the master zone first
    JSONParser jp;
    op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                           &in_data, &jp, s->info, s->err, y);
    if (op_ret < 0) {
      return;
    }

    RGWBucketInfo master_info;
    JSONDecoder::decode_json("bucket_info", master_info, &jp);

    // update params with info from the master
    createparams.marker = master_info.bucket.marker;
    createparams.bucket_id = master_info.bucket.bucket_id;
    createparams.zonegroup_id = master_info.zonegroup;
    createparams.obj_lock_enabled = master_info.obj_lock_enabled();
    createparams.quota = master_info.quota;
    createparams.creation_time = master_info.creation_time;
  }

  ldpp_dout(this, 10) << "user=" << s->user
                      << " bucket=" << s->bucket_name << dendl;
#ifdef WITH_RADOSGW_RADOS
  if (native_rados_create) {
    const auto key = rgw_bucket {s->bucket_tenant, s->bucket_name};
    const auto zone_placement = createparams.zone_placement
      ? std::optional<std::reference_wrapper<const RGWZonePlacementInfo>> {
          std::cref(*createparams.zone_placement)
        }
      : std::nullopt;
    const auto request =
      salad_integration::rados_bucket_create_request {
        .bucket = key,
        .owner = createparams.owner,
        .zonegroup_id = createparams.zonegroup_id,
        .placement_rule = createparams.placement_rule,
        .zone_placement = zone_placement,
        .attrs = createparams.attrs,
        .object_lock_enabled = createparams.obj_lock_enabled,
        .index_type = createparams.index_type,
        .index_shards = createparams.index_shards
      };
    auto created = salad_integration::create_rados_bucket(
      *this, s->penv.salad_rados->get(), request, y);

    if (!created) {
      op_ret = native_status(created.error());
      return;
    }

    s->salad_native_bucket =
      std::make_unique<RGWBucketInfo>(std::move(*created));
    s->bucket_attrs = std::move(createparams.attrs);
    op_ret = 0;
    return;
  }
#endif

  op_ret = s->bucket->create(this, createparams, y);

  /* continue if EEXIST and create_bucket will fail below.  this way we can
   * recover from a partial create by retrying it. */
  ldpp_dout(this, 20) << "Bucket::create() returned ret=" << op_ret << " bucket=" << s->bucket << dendl;
} /* RGWCreateBucket::execute() */

int RGWDeleteBucket::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteBucket)) {
    return -EACCES;
  }

  return 0;
}

void RGWDeleteBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteBucket::execute(optional_yield y)
{
  if (s->bucket_name.empty()) {
    op_ret = -EINVAL;
    return;
  }

  if (!s->bucket_exists) {
    ldpp_dout(this, 0) << "ERROR: bucket " << s->bucket_name << " not found" << dendl;
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    auto& bucket = *s->salad_native_bucket;
    const auto features = salad_integration::bucket_delete_route_features {
      .s3 = "s3" == s->dialect,
      .metadata_master = s->penv.site->is_meta_master(),
      .system_request = s->system_request,
      .local_bucket =
        s->penv.site->get_zonegroup().get_id() == bucket.zonegroup,
      .notification_v2 = rgw::all_zonegroups_support(
        *s->penv.site, rgw::zone_features::notification_v2)
    };
    auto deleted = salad_integration::try_delete_rados_bucket(
      *this, s->penv.salad_rados->get(), bucket, s->bucket_attrs,
      features, y);

    if (!deleted) {
      op_ret = deleted.error();
      return;
    }

    if (*deleted) {
      salad::rgw::report_deferred_effect_failure(
        *this, "DeleteBucket", (**deleted).post_commit_error);
      op_ret = 0;

      auto counters = rgw::op_counters::get(s);
      rgw::op_counters::inc(counters, l_rgw_op_del_bucket, 1);
      rgw::op_counters::tinc(
        counters, l_rgw_op_del_bucket_lat, s->time_elapsed());

      return;
    }

    salad_integration::bind_compatibility_bucket(*driver, *s);
  }
#endif

  const bool own_bucket = s->penv.site->get_zonegroup().get_id() == s->bucket->get_info().zonegroup;

  if (own_bucket) {
    // only if we own the bucket
    op_ret = s->bucket->sync_owner_stats(this, y, nullptr);
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "WARNING: failed to sync user stats before bucket delete: op_ret= " << op_ret << dendl;
    }

    op_ret = s->bucket->check_empty(this, y);
    if (op_ret < 0) {
      return;
    }
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      /* adjust error, we want to return with NoSuchBucket and not
       * NoSuchKey */
      op_ret = -ERR_NO_SUCH_BUCKET;
    }
    return;
  }

  if (own_bucket) {
    op_ret = rgw_remove_sse_s3_bucket_key(s, y);
    if (op_ret != 0) {
        // do nothing; it will already have been logged
    }
  }

  op_ret = s->bucket->remove(this, false, y);
  if (op_ret < 0 && op_ret == -ECANCELED) {
      // lost a race, either with mdlog sync or another delete bucket operation.
      // in either case, we've already called ctl.bucket->unlink_bucket()
      op_ret = 0;
  }


  auto ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Standard,
      s->object.get(),
      s,
      canonical_name(),
      "",
      s->object ? s->object->get_size() : 0,
      this,
      y,
      true,
      false,
      true);
  if (ret  < 0) {
    ldpp_dout(this, 5) << "WARNING: in Standard mode, bucket delete operation ignores bucket logging failure: " << ret << dendl;
 }
  log_op = false;

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_bucket, 1);
  rgw::op_counters::tinc(counters, l_rgw_op_del_bucket_lat, s->time_elapsed());

  return;
}

int RGWPutObj::init_processing(optional_yield y) {
  copy_source = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE", "");
  copy_source_range = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_RANGE");
  int ret;
#ifdef WITH_RADOSGW_RADOS
  ceph::real_time source_bucket_mtime;
#endif

  /* handle x-amz-copy-source */
  if (!copy_source.empty()) {
    std::string source_bucket;
    rgw_obj_key source_key;
    if (!RGWCopyObj::parse_copy_location(copy_source, source_bucket, source_key, s)) {
      ret = -EINVAL;
      ldpp_dout(this, 5) << "x-amz-copy-source bad format" << dendl;
      return ret;
    }
    ret = rgw_parse_url_bucket(source_bucket, s->auth.identity->get_tenant(),
                               copy_source_tenant_name, copy_source_bucket_name);
    if (ret < 0) {
      ldpp_dout(this, 5) << "source bucket name is empty" << dendl;
      return -EINVAL;
    }
    copy_source_object_name = std::move(source_key.name);
    copy_source_version_id = std::move(source_key.instance);
    const rgw_bucket requested {copy_source_tenant_name, copy_source_bucket_name};
#ifdef WITH_RADOSGW_RADOS
    if (s->penv.salad_rados && !s->info.args.get("uploadId").empty() &&
        salad_api::route_enabled(*this, salad_api::request_route::multipart) &&
        salad_integration::supports_rados_multipart_route(
          s->penv.salad_rados->get(), multipart_route_features_for(*s))) {
      auto resources = salad_integration::resolve_rados_request_resources(
        *this, s->penv.salad_rados->get(), requested, y);
      ret = resources ? 0 : resources.error();
      if (resources) {
        copy_source_bucket_info = std::move(resources->bucket);
        copy_source_bucket_attrs = std::move(resources->bucket_attrs);
        source_bucket_mtime = resources->bucket_mtime;
      }
    } else
#endif
    {
      std::unique_ptr<rgw::sal::Bucket> bucket;
      ret = driver->load_bucket(this, requested, &bucket, y);
      if (ret == 0) {
        copy_source_bucket_info = bucket->get_info();
        copy_source_bucket_attrs = bucket->get_attrs();
#ifdef WITH_RADOSGW_RADOS
        source_bucket_mtime = bucket->get_modification_time();
#endif
      }
    }
    if (ret < 0) {
      ldpp_dout(this, 5) << "failed to read copy source bucket: " << ret << dendl;
      if (ret == -ENOENT) {
        ret = -ERR_NO_SUCH_BUCKET;
      }
      return ret;
    }

    /* handle x-amz-copy-source-range */
    if (copy_source_range) {
      std::string_view range {copy_source_range};
      if (!range.starts_with("bytes=")) {
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format" << dendl;
        return -EINVAL;
      }
      range.remove_prefix(6);
      const auto separator = range.find('-');
      if (separator == std::string_view::npos) {
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format" << dendl;
        return -EINVAL;
      }
      const auto parse_offset = [](const std::string_view text, off_t& value) {
        if (text.empty() || text.front() < '0' || text.front() > '9') {
          return false;
        }
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        return parsed.ec == std::errc {} && parsed.ptr == text.data() + text.size();
      };
      if (!parse_offset(range.substr(0, separator), copy_source_range_fst) ||
          !parse_offset(range.substr(separator + 1), copy_source_range_lst)) {
        ldpp_dout(this, 5) << "x-amz-copy-source-range requires bounded decimal offsets" << dendl;
        return -EINVAL;
      }
      if (copy_source_range_fst > copy_source_range_lst) {
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format first number bigger than second" << dendl;
        return -ERANGE;
      }
    }
  } /* copy_source */

  // reject public canned acls
  if (s->public_access_block.BlockPublicAcls &&
      (s->canned_acl == "public-read" ||
       s->canned_acl == "public-read-write" ||
       s->canned_acl == "authenticated-read")) {
    return -EACCES;
  }

  ret = get_params(y);
  if (ret < 0) {
    ldpp_dout(this, 20) << "get_params() returned ret=" << ret << dendl;
    return ret;
  }

  if (s->dialect == "s3" && !copy_source.empty() && !multipart_upload_id.empty()) {
    ret = read_copy_source_conditions(*s->info.env, copy_source_conditions);
    if (ret < 0) { return ret; }
  }

#ifdef WITH_RADOSGW_RADOS
  if (!copy_source.empty() && !multipart_upload_id.empty() && !append &&
      !dlo_manifest && !slo_info && s->penv.salad_rados && s->get_bucket_info() &&
      salad_api::route_enabled(*this, salad_api::request_route::multipart) &&
      salad_integration::supports_rados_object_copy(
        s->penv.salad_rados->get(), object_copy_route_features_for(*s, true),
        copy_source_bucket_info, *s->get_bucket_info())) {
    native_copy_source.emplace(s->penv.salad_rados->get(),
      salad_integration::rados_request_resources {
        .bucket = std::move(copy_source_bucket_info),
        .bucket_attrs = std::move(copy_source_bucket_attrs),
        .bucket_mtime = source_bucket_mtime
      }, rgw_obj_key {copy_source_object_name, copy_source_version_id});
  }
  if (const auto native_rados = s->penv.salad_rados;
      native_rados && (s->salad_native_bucket ||
        ("swift" == s->dialect && s->bucket &&
         salad_api::route_enabled(*this, salad_api::request_route::put_object)))) {
    auto features = object_write_route_features_for(*s);
    features.multipart = !multipart_upload_id.empty();
    features.append = append;
    features.copy = !copy_source.empty();
    features.dlo = nullptr != dlo_manifest;
    features.slo = nullptr != slo_info;
    native_write = !s->info.env->exists("HTTP_X_AMZ_RDMA_TOKEN") &&
      (features.multipart
      ? salad_integration::supports_multipart_part_route(features) &&
        (!features.copy || native_copy_source.has_value())
      : supports_rados_object_write(native_rados->get(), features));

    if (!native_write && driver) {
      salad_integration::bind_compatibility_bucket(*driver, *s);
      // Freeze the compatibility route: later helpers must not select native
      // bucket operations.
      s->salad_native_bucket.reset();
    }
  }

  if (!native_write) {
    if (!driver) {
      return -ENOTSUP;
    }

    salad_integration::bind_compatibility_object(*driver, *s);
  }

  // Native write initialization prepares quotas without a dialect handler:
  if (!dialect_handler) {
    op_ret = init_quota();
    return op_ret;
  }
#endif

  return RGWOp::init_processing(y);
}

RGWBucketInfo& RGWPutObj::source_bucket_info()
{
#ifdef WITH_RADOSGW_RADOS
  if (native_copy_source) { return native_copy_source->resources().bucket; }
#endif
  return copy_source_bucket_info;
}

rgw::sal::Attrs& RGWPutObj::source_bucket_attrs()
{
#ifdef WITH_RADOSGW_RADOS
  if (native_copy_source) { return native_copy_source->resources().bucket_attrs; }
#endif
  return copy_source_bucket_attrs;
}

int RGWPutObj::verify_permission(optional_yield y)
{
  std::unique_ptr<rgw::sal::Bucket> cs_bucket;
  std::unique_ptr<rgw::sal::Object> cs_object;
  if (! copy_source.empty()) {

    RGWAccessControlPolicy cs_acl;
    boost::optional<Policy> policy;
    int ret;
#ifdef WITH_RADOSGW_RADOS
    if (native_copy_source) {
      ret = read_obj_policy(
        this, driver, s, *native_copy_source, copy_source_object_name, cs_acl, policy, y);
    }
    if (!native_copy_source)
#endif
    {
      cs_bucket = driver->get_bucket(source_bucket_info());
      cs_object = cs_bucket->get_object(rgw_obj_key {
        copy_source_object_name, copy_source_version_id
      });
      cs_object->set_atomic(true);
      cs_object->set_prefetch_data();
      ret = read_obj_policy(this, driver, s, source_bucket_info(), source_bucket_attrs(),
                            cs_acl, nullptr, policy, cs_bucket.get(), cs_object.get(), y, true);
    }
    if (ret < 0) {
      return ret;
    }

    RGWAccessControlPolicy cs_bucket_acl;
    ret = salad::rgw::read_acl(
      *this, source_bucket_attrs(), source_bucket_info().owner, cs_bucket_acl);
    if (ret < 0) {
      return ret;
    }

    // add source object tags for permission evaluation
    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(
      policy, s->iam_identity_policies, s->session_policies);
    if (has_s3_existing_tag || has_s3_resource_tag) {
#ifdef WITH_RADOSGW_RADOS
      if (native_copy_source) {
        salad::rgw::add_iam_tags(*s, s->tagset, s->env, native_copy_source->observation().attrs,
                                has_s3_existing_tag, has_s3_resource_tag);
      }
      if (!native_copy_source)
#endif
      {
        rgw_iam_add_objtags(this, s, cs_object.get(), has_s3_existing_tag, has_s3_resource_tag);
      }
    }

    const auto action = copy_source_version_id.empty() ?
        rgw::IAM::s3GetObject :
        rgw::IAM::s3GetObjectVersion;

    const auto selected =
#ifdef WITH_RADOSGW_RADOS
      native_copy_source ? native_copy_source->observation().object :
#endif
      cs_object->get_obj();
    if (!verify_object_permission(this, s, selected,
                                  s->user_acl, cs_bucket_acl, cs_acl,
                                  policy, s->iam_identity_policies,
                                  s->session_policies, action)) {
      return -EACCES;
    }

#ifdef WITH_RADOSGW_RADOS
    if (native_copy_source) {
      rgw_iam_remove_objtags(s, native_copy_source->observation().attrs,
                            has_s3_existing_tag, has_s3_resource_tag);
    }
    if (!native_copy_source)
#endif
    {
      rgw_iam_remove_objtags(this, s, cs_object.get(), has_s3_existing_tag, has_s3_resource_tag);
    }
  }

  salad::rgw::add_acl_conditions(*s);

  salad::rgw::add_request_tags(*s, obj_tags);

  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  // Add bucket tags for authorization
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    return -ERR_NO_SUCH_BUCKET;
  }

  const auto arn = ARN {rgw_obj {bucket->bucket, s->object_key}};
  if (!verify_bucket_permission(this, s, arn, rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  if ("s3" == s->dialect &&
      (!obj_tags.get_tags().empty() || s->info.env->exists("HTTP_X_AMZ_TAGGING")) &&
      !verify_bucket_permission(this, s, arn, rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }

  if ("s3" == s->dialect && (salad::rgw::specific_entity_tag(if_match) ||
      salad::rgw::specific_entity_tag(if_nomatch))) {
    const rgw_obj target {bucket->bucket, s->object_key};
#ifdef WITH_RADOSGW_RADOS
    if (native_write) {
      RGWObjectCtx context {nullptr};
      RGWObjStateManifest *observed = nullptr;
      auto& native_bucket = rados_bucket_for(*s);
      const auto status = s->penv.salad_rados->get().get_obj_state(this, &context,
        native_bucket, target, &observed, true, y);
      if (status < 0 && -ENOENT != status) { return status; }
      const rgw::sal::Attrs empty;
      const auto& observed_attrs = observed && observed->state.exists ? observed->state.attrset : empty;
      if (const auto permission = salad::rgw::authorize_object_read(*this, *s, target,
          observed_attrs); permission < 0) { return permission; }
      if (observed && observed->state.exists && !native_bucket.versioned()) {
        if (0 == observed->state.epoch) { return -EIO; }
        native_authorized_version = observed->state.epoch;
      }
    }
    if (!native_write)
#endif
    {
      s->object->set_atomic(true);
      const auto status = s->object->load_obj_state(this, y, true);
      if (status < 0 && -ENOENT != status) { return status; }
      if (const auto permission = salad::rgw::authorize_object_read(*this, *s, target,
          s->object->get_attrs()); permission < 0) { return permission; }
    }
  }

  // Both resources are authorized before returning source condition details.
  if (!copy_source.empty()) {
#ifdef WITH_RADOSGW_RADOS
    if (native_copy_source) {
      const auto source = native_copy_source->observation();
      const auto ret = check_copy_source_conditions(source.attrs, source.mtime);
      if (ret < 0) { return ret; }
      if (source.cloud_tiered) {
        s->err.message = "This object was transitioned to cloud-s3";
        return -ERR_INVALID_OBJECT_STATE;
      }
      return 0;
    }
#endif
    return check_copy_source_conditions(cs_object->get_attrs(), cs_object->get_mtime());
  }
  return 0;
}

int RGWPutObj::check_copy_source_conditions(
  const rgw::sal::Attrs& source_attrs, const ceph::real_time source_mtime) const
{
  // Copy failures use 412, including conditions that return 304 for a GET.
  return ::evaluate_object_conditions(copy_source_conditions, source_attrs, source_mtime) ==
         salad_op::object_condition_outcome::satisfied
    ? 0 : -ERR_PRECONDITION_FAILED;
}


void RGWPutObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

class RGWPutObj_CB : public RGWGetObj_Filter
{
  RGWPutObj *op;
public:
  explicit RGWPutObj_CB(RGWPutObj *_op) : op(_op) {}
  ~RGWPutObj_CB() override {}

  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    return op->get_data_cb(bl, bl_ofs, bl_len);
  }
};

int RGWPutObj::get_data_cb(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  if (static_cast<uint64_t>(ofs) + bl_aux.length() + bl_len > s->cct->_conf->rgw_max_put_size) {
    return -ERR_TOO_LARGE;
  }
  bl.begin(bl_ofs).copy(bl_len, bl_aux);

  return bl_len;
}

int RGWPutObj::get_data(const off_t fst, const off_t lst, bufferlist& bl)
{
  RGWPutObj_CB cb(this);
  RGWGetObj_Filter* filter = &cb;
  boost::optional<RGWGetObj_Decompress> decompress;
  std::unique_ptr<RGWGetObj_Filter> decrypt;
  RGWCompressionInfo cs_info;
  map<string, bufferlist> attrs;
  int ret = 0;

  uint64_t obj_size;
  ceph::real_time source_mtime;
  int64_t new_ofs, new_end;

  new_ofs = fst;
  new_end = lst;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  std::unique_ptr<rgw::sal::Object> obj;
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op;
  std::reference_wrapper<rgw::sal::Attrs> selected_attrs {attrs};
#ifdef WITH_RADOSGW_RADOS
  if (native_copy_source) {
    const auto selected = native_copy_source->observation();
    obj_size = selected.size;
    source_mtime = selected.mtime;
    // Decryption may modify attrs; keep the authorization snapshot immutable.
    attrs = selected.attrs;
  }
  if (!native_copy_source)
#endif
  {
    bucket = driver->get_bucket(source_bucket_info());
    obj = bucket->get_object(s->resolved_source_object
      ? s->resolved_source_object->key : rgw_obj_key {copy_source_object_name, copy_source_version_id});
    read_op = obj->get_read_op();
    read_op->params.lastmod = &source_mtime;
    ret = read_op->prepare(s->yield, this);
    if (ret < 0) { return ret; }
    obj_size = obj->get_size();
    selected_attrs = std::ref(obj->get_attrs());
  }
  auto& source_attrs = selected_attrs.get();
  ret = check_copy_source_conditions(source_attrs, source_mtime);
  if (ret < 0) { return ret; }
  uint64_t encrypted_size = obj_size; // capture before any mutation

  bool need_decompress;
  op_ret = rgw_compression_info_from_attrset(source_attrs, need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info" << dendl;
    return -EIO;
  }

  bool partial_content = true;
  if (need_decompress)
  {
    obj_size = cs_info.orig_size;
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }

  auto attr_iter = source_attrs.find(RGW_ATTR_MANIFEST);
  op_ret = this->get_decrypt_filter(&decrypt,
                                    filter,
                                    source_attrs,
                                    attr_iter != source_attrs.end() ? &(attr_iter->second) : nullptr);
  if (decrypt != nullptr) {
    filter = decrypt.get();
  }
  if (op_ret < 0) {
    return op_ret;
  }

  /**
   * For AEAD encryption: adjust obj_size for range validation.
   * Key rule: compression active => never use AEAD decrypted fallback.
   */
  if (decrypt != nullptr) {
    if (need_decompress) {
      // compression active: cs_info.orig_size already set obj_size
    } else {
      // no compression: try ORIGINAL_SIZE, then decrypted fallback (safe)
      uint64_t size = 0;
      if (rgw_calc_aead_obj_size(this, source_attrs, encrypted_size,
                                source_attrs.count(RGW_ATTR_COMPRESSION), &size)) {
        obj_size = size;
      }
    }
  }

  ret = ::rgw::range_to_ofs(obj_size, new_ofs, new_end);
  if (ret < 0)
    return ret;

  ret = filter->fixup_range(new_ofs, new_end);
  if (ret < 0) { return ret; }
  ret =
#ifdef WITH_RADOSGW_RADOS
    native_copy_source ? native_copy_source->read(*this, new_ofs, new_end, *filter, s->yield) :
#endif
    read_op->iterate(this, new_ofs, new_end, filter, s->yield);

  if (ret >= 0)
    ret = filter->flush();

  bl.claim_append(bl_aux);

  return ret;
}

// special handling for compression type = "random" with multipart uploads
static CompressorRef get_compressor_plugin(const req_state *s,
                                           const std::string& compression_type)
{
  if (compression_type != "random") {
    return Compressor::create(s->cct, compression_type);
  }

  bool is_multipart{false};
  const auto& upload_id = s->info.args.get("uploadId", &is_multipart);

  if (!is_multipart) {
    return Compressor::create(s->cct, compression_type);
  }

  // use a hash of the multipart upload id so all parts use the same plugin
  const auto alg = std::hash<std::string>{}(upload_id) % Compressor::COMP_ALG_LAST;
  if (alg == Compressor::COMP_ALG_NONE) {
    return nullptr;
  }
  return Compressor::create(s->cct, alg);
}

auto RGWPutObj::get_torrent_filter(rgw::sal::DataProcessor* cb)
    -> std::optional<RGWPutObj_Torrent>
{
  auto& conf = get_cct()->_conf;
  if (!conf->rgw_torrent_flag) {
    return std::nullopt; // torrent generation disabled
  }
  const auto max_len = conf->rgw_torrent_max_size;
  const auto piece_len = conf->rgw_torrent_sha_unit;
  if (!max_len || !piece_len) {
    return std::nullopt; // invalid configuration
  }
  if (crypt_http_responses.count("x-amz-server-side-encryption-customer-algorithm")) {
    return std::nullopt; // downloading the torrent would require customer keys
  }
  return RGWPutObj_Torrent{cb, max_len, piece_len};
}

int RGWPutObj::get_lua_filter(std::unique_ptr<rgw::sal::DataProcessor>* filter, rgw::sal::DataProcessor* cb)
{
  return make_lua_data_filter<rgw::lua::RGWPutObjFilter>(
    s, this, rgw::lua::context::putData, *filter, cb);
}

void RGWPutObj::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  const bool native_target = native_write;
  rgw_obj_key write_key = native_target ? s->object_key : rgw_obj_key {};
  auto write_trace = s->trace->GetContext();
#else
  constexpr bool native_target = false;
#endif
  char supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1];
  std::string supplied_md5;
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  bufferlist bl, aclbl, bs;
  int len;
  
  off_t fst;
  off_t lst;

  auto counters = rgw::op_counters::get(s);

  bool need_calc_md5 = (dlo_manifest == NULL) && (slo_info == NULL);
  rgw::op_counters::inc(counters, l_rgw_op_put_obj, 1);

  // report latency on return
  auto put_lat = make_scope_guard([&] {
      rgw::op_counters::tinc(counters, l_rgw_op_put_obj_lat, s->time_elapsed());
  });

  op_ret = -EINVAL;
  if (!native_target && rgw::sal::Object::empty(s->object.get())) {
    return;
  }

  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "get_system_versioning_params() returned ret="
		      << op_ret << dendl;
    return;
  }

  if (supplied_md5_b64) {
    need_calc_md5 = true;

    ldpp_dout(this, 15) << "supplied_md5_b64=" << supplied_md5_b64 << dendl;
    op_ret = ceph_unarmor(supplied_md5_bin, &supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1],
                       supplied_md5_b64, supplied_md5_b64 + strlen(supplied_md5_b64));
    ldpp_dout(this, 15) << "ceph_armor ret=" << op_ret << dendl;
    if (op_ret != CEPH_CRYPTO_MD5_DIGESTSIZE) {
      op_ret = -ERR_INVALID_DIGEST;
      return;
    }

    supplied_md5.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
    buf_to_hex(std::span{supplied_md5_bin, CEPH_CRYPTO_MD5_DIGESTSIZE}, std::back_inserter(supplied_md5));
    ldpp_dout(this, 15) << "supplied_md5=" << supplied_md5 << dendl;
  }

  if (!chunked_upload) { /* with chunked upload we don't know how big is the upload.
                            we also check sizes at the end anyway */
    op_ret = check_object_write_quota(
      *this, *s, quota, s->content_length, y, native_target);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "check_quota() returned ret=" << op_ret << dendl;
      return;
    }
  }

  if (supplied_etag) {
    supplied_md5 = supplied_etag;
  }

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  const bool multipart = !multipart_upload_id.empty();

  if (!multipart && append && bucket->versioned()) {
    op_ret = -ERR_INVALID_BUCKET_STATE;
    return;
  }

  /* Handle object versioning of Swift API. */
  if (!multipart && !native_target) {
    op_ret = s->object->swift_versioning_copy(s->owner, s->user->get_id(),
                                              this, s->yield);
    if (op_ret < 0) {
      return;
    }
  }

  // make reservation for notification if needed
  std::unique_ptr<rgw::sal::Notification> legacy_notification;

#ifdef WITH_RADOSGW_RADOS
  std::optional<rgw::notify::reservation_t> native_notification;

  if (native_target && !multipart) {
    auto& reservation = native_notification.emplace(
      *this, s->penv.salad_rados->get(), *s, rados_bucket_for(*s),
      s->bucket_attrs, write_key, attrs, obj_tags, y);
    const std::array event_types {rgw::notify::ObjectCreatedPut};
    op_ret = rgw::notify::publish_reserve(
      this, event_types, reservation, &obj_tags);
  }

  if (!native_target)
#endif
  {
    legacy_notification = driver->get_notification(
      s->object.get(), s->src_object.get(), s,
      rgw::notify::ObjectCreatedPut, y);

    if (!multipart) {
      op_ret = legacy_notification->publish_reserve(this, &obj_tags);
    }
  }

  if (op_ret < 0) {
    return;
  }

  // create the object processor
  std::unique_ptr<rgw::sal::Writer> processor;
#ifdef WITH_RADOSGW_RADOS
  std::optional<salad_integration::rados_object_write_session>
    write_session;
  std::optional<salad_integration::rados_multipart_part_session>
    multipart_part_session;
  std::optional<salad_op::object_write_receipt>
    write_receipt;
  auto release_multipart_attrs = make_scope_guard([this] {
    native_multipart_attrs.reset();
  });
#endif

  rgw_placement_rule *pdest_placement = &s->dest_placement;

#ifdef WITH_RADOSGW_RADOS
  if (!native_target) {
    s->object->set_trace(std::move(write_trace));
  }
#else
  s->object->set_trace(s->trace->GetContext());
#endif

  if (multipart) {
#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      auto prepared = salad_integration::prepare_rados_multipart_part(
          *this, s->penv.salad_rados->get(),
          salad_integration::rados_multipart_part_request {
            .bucket = rados_bucket_for(*s),
            .object = write_key,
            .upload_id = multipart_upload_id,
            .owner = s->owner,
            .part_number = static_cast<std::uint32_t>(multipart_part_num),
            .part_number_text = multipart_part_str,
            .trace = write_trace
          },
          y);

      if (!prepared) {
        op_ret = prepared.error();
        return;
      }

      multipart_part_session.emplace(std::move(*prepared));
      native_multipart_attrs = std::ref(multipart_part_session->attrs());
      s->dest_placement = multipart_part_session->placement();
      pdest_placement = &s->dest_placement;
      multipart_cksum_type = multipart_part_session->checksum();
      multipart_cksum_flags = multipart_part_session->checksum_flags();
      multipart_trace = tracing::rgw::tracer.add_span(
        name(), multipart_part_session->upload_trace());
    }
#endif

    if (!native_target) {
      auto upload = s->bucket->get_multipart_upload(
        s->object->get_name(), multipart_upload_id);
      op_ret = upload->get_info(this, s->yield, &pdest_placement);

      if (op_ret < 0) {
        if (-ENOENT != op_ret) {
          ldpp_dout(this, 0)
            << "ERROR: get_multipart_info returned " << op_ret << ": "
            << cpp_strerror(-op_ret) << dendl;
        }

        if (-ENOENT == op_ret) {
          ldpp_dout(this, 20)
            << "failed to get multipart info (returned " << op_ret << ": "
            << cpp_strerror(-op_ret)
            << "): probably raced with upload complete / cancel" << dendl;
        }

        return;
      }

      multipart_cksum_type = upload->cksum_type;
      multipart_cksum_flags = upload->cksum_flags;
      multipart_trace = tracing::rgw::tracer.add_span(
        name(), upload->get_trace());

      /* upload will go out of scope, so copy the dest placement for later use */
      s->dest_placement = *pdest_placement;
      pdest_placement = &s->dest_placement;
      processor = upload->get_writer(
        this, s->yield, s->object.get(), s->owner, pdest_placement,
        multipart_part_num, multipart_part_str);
    }

    s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, multipart_upload_id);
    ldpp_dout(this, 20)
      << "dest_placement for part=" << *pdest_placement << dendl;
  } else {
    if (!append && bucket->versioning_enabled()) {
      if (!version_id.empty()) {
#ifdef WITH_RADOSGW_RADOS
        if (native_target) {
          write_key.instance = version_id;
        }

        if (!native_target)
#endif
        {
          s->object->set_instance(version_id);
        }
      } else {
#ifdef WITH_RADOSGW_RADOS
        if (native_target) {
          salad_integration::generate_rados_object_instance(
            s->penv.salad_rados->get(), write_key);
          version_id = write_key.instance;
        }

        if (!native_target)
#endif
        {
          s->object->gen_rand_obj_instance_name();
          version_id = s->object->get_instance();
        }
      }
    }

#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      const auto request = salad_integration::rados_object_write_request {
        .bucket = rados_bucket_for(*s),
        .object = write_key,
        .owner = s->owner,
        .tail_placement = *pdest_placement,
        .operation_tag = s->req_id,
        .trace = write_trace,
        .olh_epoch = olh_epoch,
        .expected_head_version = native_authorized_version
      };
      auto prepared = append
        ? salad_integration::prepare_rados_object_write(
            *this, s->penv.salad_rados->get(), request, position, cur_accounted_size, y)
        : salad_integration::prepare_rados_object_write(
            *this, s->penv.salad_rados->get(), request, y);

      if (!prepared) {
        op_ret = prepared.error();
        return;
      }

      write_session.emplace(std::move(*prepared));
      s->resolved_object = rgw_resolved_object {.key = std::move(write_key)};
      if ("swift" == s->dialect) {
        ldpp_dout(this, 20) << "SALad Swift PUT native: " << s->resolved_object->key << dendl;
      }
    }
#endif

    if (!native_target) {
      processor = append
        ? driver->get_append_writer(
            this, s->yield, s->object.get(), s->owner, pdest_placement,
            s->req_id, position, &cur_accounted_size)
        : driver->get_atomic_writer(
            this, s->yield, s->object.get(), s->owner, pdest_placement, olh_epoch, s->req_id);
    }
  }

  if (!native_target &&
      s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST")) {
    s->object->set_cache_request();
  }

  if (!native_target) {
    op_ret = processor->prepare(s->yield);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "processor->prepare() returned ret=" << op_ret
			<< dendl;
      return;
    }
  }
  if ((! copy_source.empty()) && !copy_source_range) {
#ifdef WITH_RADOSGW_RADOS
    if (native_copy_source) {
      const auto selected = native_copy_source->observation();
      lst = selected.accounted_size - 1;
    }
    if (!native_copy_source)
#endif
    {
      auto bucket = driver->get_bucket(source_bucket_info());
      auto obj = bucket->get_object(s->resolved_source_object
        ? s->resolved_source_object->key : rgw_obj_key {copy_source_object_name, copy_source_version_id});

      op_ret = obj->load_obj_state(this, s->yield);
      if (op_ret < 0) {
        ldpp_dout(this, 0) << "ERROR: get copy source obj state returned with error" << op_ret << dendl;
        return;
      }
      bufferlist bl;
      if (obj->get_attr(RGW_ATTR_MANIFEST, bl)) {
        RGWObjManifest m;
        try{
          decode(m, bl);
          if (m.is_tier_type_s3()) {
            op_ret = -ERR_INVALID_OBJECT_STATE;
            s->err.message = "This object was transitioned to cloud-s3";
            ldpp_dout(this, 4) << "Cannot copy cloud tiered object. Failing with "
                           << op_ret << dendl;
            return;
          }
        } catch (const buffer::end_of_buffer&) {
          // ignore empty manifest; it's not cloud-tiered
        } catch (const std::exception& e) {
          ldpp_dout(this, 1) << "WARNING: failed to decode object manifest for "
              << *s->object << ": " << e.what() << dendl;
        }
      }

      if (!obj->exists()){
        op_ret = -ENOENT;
        return;
      }
      lst = obj->get_accounted_size() - 1;
    }
  } else {
    lst = copy_source_range_lst;
  }
  fst = copy_source_range_fst;

  // no filters by default
  rgw::DataProcessor *filter = processor.get();
#ifdef WITH_RADOSGW_RADOS
  if (multipart_part_session) {
    filter = &*multipart_part_session;
  }

  if (write_session) {
    filter = &*write_session;
  }
#endif

  const auto& compression_type =
#ifdef WITH_RADOSGW_RADOS
    native_target
      ? s->penv.salad_rados->get().svc.zone->get_zone_params().get_compression_type(*pdest_placement)
      :
#endif
    driver->get_compression_type(*pdest_placement);
  CompressorRef plugin;
  std::optional<RGWPutObj_Compress> compressor;
  std::optional<RGWPutObj_Torrent> torrent;

  /* XXX Cksum::DigestVariant was designed to avoid allocation, but going with
   * factory method to avoid issues with move assignment when wrapped */
  std::unique_ptr<rgw::putobj::RGWPutObj_Cksum> cksum_filter;
  std::unique_ptr<rgw::sal::DataProcessor> encrypt;
  std::unique_ptr<rgw::sal::DataProcessor> run_lua;

  /* data processor filters--last filter runs first */
  if (!append) { // compression and encryption only apply to full object uploads
    op_ret = get_encrypt_filter(&encrypt, filter);
    if (op_ret < 0) {
      return;
    }
    if (encrypt != nullptr) {
      filter = &*encrypt;
    }
    // a zonegroup feature is required to combine compression and encryption
    const RGWZoneGroup& zonegroup = s->penv.site->get_zonegroup();
    const bool compress_encrypted = zonegroup.supports(rgw::zone_features::compress_encrypted);
    if (compression_type != "none" &&
        (encrypt == nullptr || compress_encrypted)) {
      plugin = get_compressor_plugin(s, compression_type);
      if (!plugin) {
        ldpp_dout(this, 1) << "Cannot load plugin for compression type "
            << compression_type << dendl;
      } else {
        compressor.emplace(s->cct, plugin, filter);
        filter = &*compressor;
        // always send incompressible hint when rgw is itself doing compression
#ifdef WITH_RADOSGW_RADOS
        if (native_target) {
          if (multipart) {
            multipart_part_session->set_compressed();
          }

          if (!multipart) {
            write_session->set_compressed();
          }
        }
#endif

        if (!native_target) {
          s->object->set_compressed();
        }
      }
    }
    if (torrent = get_torrent_filter(filter); torrent) {
      filter = &*torrent;
    }
    /* checksum lua filters must run before compression and encryption
     * filters, checksum first (probably?) */
    op_ret = get_lua_filter(&run_lua, filter);
    if (op_ret < 0) {
      return;
    }
    if (run_lua) {
      filter = &*run_lua;
    }
    /* optional streaming checksum */
    try {
      cksum_filter =
	rgw::putobj::RGWPutObj_Cksum::Factory(
               filter, *s->info.env,
	       multipart_cksum_type,
	       multipart_cksum_flags);
    } catch (const rgw::io::Exception& e) {
      op_ret = -e.code().value();
      return;
    }

    if (cksum_filter) {
      filter = &*cksum_filter;
    }
  } /* !append */

  std::string rdma_descr;
  bool rdma_put = false;
  auto* cuobj_srv = RGWCuObjServer::get_instance();
  // An RDMA token without a usable cuObject server was already rejected in
  // RGWPutObj_ObjStore_S3::get_params().
  if (cuobj_srv && cuobj_srv->is_available() && copy_source.empty()) {
    auto rdma_token = s->info.env->get_optional("HTTP_X_AMZ_RDMA_TOKEN");
    if (rdma_token) {
      rdma_descr = *rdma_token;
      rdma_put = true;
    }
  }

  if (rdma_put) {
    size_t total = RGWCuObjServer::parse_rdma_descriptor_size(rdma_descr);
    if (total == 0) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: failed to parse size from RDMA descriptor" << dendl;
      op_ret = -EINVAL;
      return;
    }
    ldpp_dout(this, 20) << "rgw_cuobj: RDMA PUT size=" << total
                        << " from descriptor" << dendl;
    auto* rbuf = cuobj_srv->acquire_buffer(total);
    if (!rbuf) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: no RDMA buffer available for "
                         << total << " bytes" << dendl;
      op_ret = -ERR_SERVICE_UNAVAILABLE;
      return;
    }

    ssize_t rdma_ret = cuobj_srv->rdma_read_from_client(s->object->get_name(), rbuf, 0, total, rdma_descr);
    if (rdma_ret < 0) {
      cuobj_srv->release_buffer(rbuf);
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: RDMA read failed: " << rdma_ret << dendl;
      op_ret = (rdma_ret == -EINVAL) ? -EINVAL : -EIO;
      return;
    }
    if (static_cast<size_t>(rdma_ret) != total) {
      cuobj_srv->release_buffer(rbuf);
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: short RDMA read: " << rdma_ret
                        << " of " << total << " bytes" << dendl;
      op_ret = -EIO;
      return;
    }

    tracepoint(rgw_op, before_data_transfer, s->req_id.c_str());
    uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
    uint64_t data_ofs = 0;
    uint64_t rdma_total = static_cast<uint64_t>(rdma_ret);
    while (data_ofs < rdma_total) {
      size_t clen = std::min(chunk_size, rdma_total - data_ofs);
      bufferlist data;
      data.append(static_cast<char*>(rbuf->ptr) + data_ofs, clen);

      if (need_calc_md5) {
        hash.Update(reinterpret_cast<const unsigned char*>(data.c_str()), data.length());
      }

      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        cuobj_srv->release_buffer(rbuf);
        ldpp_dout(this, 0) << "rgw_cuobj: ERROR: filter->process() returned ret=" << op_ret << dendl;
        return;
      }
      ofs += clen;
      data_ofs += clen;
    }
    tracepoint(rgw_op, after_data_transfer, s->req_id.c_str(), ofs);

    op_ret = filter->process({}, ofs);
    cuobj_srv->release_buffer(rbuf);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: filter->process() returned ret=" << op_ret << dendl;
      return;
    }
    s->obj_size = ofs;
    s->rdma_bytes_transferred = ofs;
    if (!native_target) {
      s->object->set_obj_size(ofs);
    }
  } else {
    tracepoint(rgw_op, before_data_transfer, s->req_id.c_str());
    do {
      bufferlist data;
      if (fst > lst)
        break;
      if (copy_source.empty()) {
        len = get_data(data);
      } else {
        off_t cur_lst = min<off_t>(fst + s->cct->_conf->rgw_max_chunk_size - 1, lst);
        op_ret = get_data(fst, cur_lst, data);
        if (op_ret < 0)
          return;
        len = data.length();
        s->content_length += len;
        fst += len;
      }
      if (len < 0) {
        op_ret = len;
        ldpp_dout(this, 20) << "get_data() returned ret=" << op_ret << dendl;
        return;
      } else if (len == 0) {
        break;
      }

      if (need_calc_md5) {
        for (const auto& fragment : data.buffers()) {
          hash.Update(reinterpret_cast<const unsigned char*>(fragment.c_str()), fragment.length());
        }
      }

      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "processor->process() returned ret="
            << op_ret << dendl;
        return;
      }

      ofs += len;
    } while (len > 0);
    tracepoint(rgw_op, after_data_transfer, s->req_id.c_str(), ofs);

    // flush any data in filters
    op_ret = filter->process({}, ofs);
    if (op_ret < 0) {
      return;
    }

    if (!chunked_upload && ofs != s->content_length) {
      op_ret = -ERR_REQUEST_TIMEOUT;
      return;
    }
    s->obj_size = ofs;
    if (!native_target) {
      s->object->set_obj_size(ofs);
    }
  }

  if (native_target && !multipart) {
    s->resolved_object->size = ofs;
  }

  /* For AEAD modes, ensure ORIGINAL_SIZE is set now that final size is known.
   * This handles cases where size was unknown at encryption setup:
   * - Chunked uploads without x-amz-decoded-content-length
   * - Copy-source-range operations
   * Without this, bucket index would get size=0 for chunked AEAD uploads. */
  {
    const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
    if (is_aead_mode(mode)) {
      if (attrs.find(RGW_ATTR_CRYPT_ORIGINAL_SIZE) == attrs.end()) {
        set_attr(attrs, RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::to_string(s->obj_size));
      }
    }
  }

  rgw::op_counters::inc(counters, l_rgw_op_put_obj_b, s->obj_size);

  op_ret = do_aws4_auth_completion();
  if (op_ret < 0) {
    return;
  }

  op_ret = check_object_write_quota(*this, *s, quota, s->obj_size, y, native_target);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "second check_quota() returned op_ret=" << op_ret << dendl;
    return;
  }

  hash.Final(m);

  if (compressor && compressor->is_compressed()) {
    bufferlist tmp;
    RGWCompressionInfo cs_info;
    assert(plugin != nullptr);
    // plugin exists when the compressor does
    // coverity[dereference:SUPPRESS]
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = s->obj_size;
    cs_info.compressor_message = compressor->get_compressor_message();
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    attrs[RGW_ATTR_COMPRESSION] = tmp;
    ldpp_dout(this, 20) << "storing " << RGW_ATTR_COMPRESSION
        << " with type=" << cs_info.compression_type
        << ", orig_size=" << cs_info.orig_size
        << ", compressor_message=" << cs_info.compressor_message
        << ", blocks=" << cs_info.blocks.size() << dendl;
  }
  if (torrent) {
    auto bl = torrent->bencode_torrent(s->object_key.name);
    if (bl.length()) {
      ldpp_dout(this, 20) << "storing " << bl.length()
         << " bytes of torrent info in " << RGW_ATTR_TORRENT << dendl;
      attrs[RGW_ATTR_TORRENT] = std::move(bl);
    }
  }

  etag.clear();
  etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(m, std::back_inserter(etag));

  if (supplied_md5_b64 && (etag != supplied_md5)) {
    op_ret = -ERR_BAD_DIGEST;
    return;
  }

  policy.encode(aclbl);
  emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

  if (dlo_manifest) {
    op_ret = encode_dlo_manifest_attr(dlo_manifest, attrs);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "bad user manifest: " << dlo_manifest << dendl;
      return;
    }
  }

  const auto exports_object = [&]() -> std::expected<bool, int> {
#ifdef WITH_RADOSGW_RADOS
    if ((native_target || s->salad_native_bucket) && s->penv.salad_rados) {
      return salad_integration::rados_bucket_exports_object(
        *this, s->penv.salad_rados->get(), rados_bucket_for(*s),
        s->object_key.name, obj_tags, s->yield);
    }
#endif

    RGWBucketSyncPolicyHandlerRef policy;
    if (const auto ret = driver->get_sync_policy_handler(
          this, std::nullopt, s->bucket->get_key(), &policy, s->yield); ret < 0) {
      return std::unexpected {ret};
    }

    return policy && policy->bucket_exports_object(s->object->get_name(), obj_tags);
  }();

  if (!exports_object) {
    op_ret = exports_object.error();
    ldpp_dout(this, 0)
      << "failed to read sync policy for bucket: " << bucket->bucket << dendl;
    return;
  }

  if (*exports_object) {
    bufferlist repl_bl;
    repl_bl.append("PENDING");
    emplace_attr(RGW_ATTR_OBJ_REPLICATION_STATUS, std::move(repl_bl));
  }

  if (slo_info) {
    bufferlist manifest_bl;
    encode(*slo_info, manifest_bl);
    emplace_attr(RGW_ATTR_SLO_MANIFEST, std::move(manifest_bl));
  }

  if (supplied_etag && etag.compare(supplied_etag) != 0) {
    op_ret = -ERR_UNPROCESSABLE_ENTITY;
    return;
  }
  bl.append(etag.c_str(), etag.size());
  emplace_attr(RGW_ATTR_ETAG, std::move(bl));

  if (cksum_filter) {
    const auto& hdr = cksum_filter->header();

    auto expected_ck = cksum_filter->expected(*s->info.env);
    auto cksum_verify =
      cksum_filter->verify(*s->info.env); // valid or no supplied cksum
    cksum = get<1>(cksum_verify);
    if ((!expected_ck) ||
	std::get<0>(cksum_verify)) {
      buffer::list cksum_bl;

      ldpp_dout_fmt(this, 16,
		    "{} checksum verified "
		    "\n\tcomputed={} == \n\texpected={}",
		    (hdr.second) ? hdr.second : "(no supplied checksum header)",
		    cksum->to_armor(),
		    (!!expected_ck) ? expected_ck : "(checksum unavailable)");

      cksum->encode(cksum_bl);
      emplace_attr(RGW_ATTR_CKSUM, std::move(cksum_bl));
    } else {
      /* content checksum mismatch */
      auto computed_ck = cksum->to_armor();

      ldpp_dout_fmt(this, 4,
		    "{} content checksum mismatch"
		    "\n\tcalculated={} != \n\texpected={}",
		    hdr.second,
		    computed_ck,
		    (!!expected_ck) ? expected_ck : "(checksum unavailable)");

      op_ret = -ERR_BAD_DIGEST;
      return;
    }
  }

  populate_with_generic_attrs(s, attrs);
  if ("s3" == s->dialect) {
    rgw::s3::retain_user_metadata(s->info.x_meta_map);
  }
  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);

  if (op_ret < 0) {
    return;
  }
  encode_delete_at_attr(delete_at, attrs);
  encode_obj_tags_attr(obj_tags, attrs);
  rgw_cond_decode_objtags(s, attrs);

  /* Add a custom metadata to expose the information whether an object
   * is an SLO or not. Appending the attribute must be performed AFTER
   * processing any input from user in order to prohibit overwriting. */
  if (slo_info) {
    bufferlist slo_userindicator_bl;
    slo_userindicator_bl.append("True", 4);
    emplace_attr(RGW_ATTR_SLO_UINDICATOR, std::move(slo_userindicator_bl));
  }
  if (obj_legal_hold) {
    bufferlist obj_legal_hold_bl;
    obj_legal_hold->encode(obj_legal_hold_bl);
    emplace_attr(RGW_ATTR_OBJECT_LEGAL_HOLD, std::move(obj_legal_hold_bl));
  }
  if (obj_retention) {
    bufferlist obj_retention_bl;
    obj_retention->encode(obj_retention_bl);
    emplace_attr(RGW_ATTR_OBJECT_RETENTION, std::move(obj_retention_bl));
  }

#ifdef WITH_RADOSGW_RADOS
  if (native_target && !multipart && !native_notification->topics.empty()) {
    rgw::notify::capture_object_attributes(*native_notification, attrs);
  }
#endif
 
  if (!multipart) {
#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      op_ret = rgw::bucketlogging::log_record(
        driver, rgw::bucketlogging::LoggingType::Journal, nullptr, s,
        canonical_name(), etag, s->obj_size, this, y, false, false, false);
    }
#endif

    if (!native_target) {
      op_ret = rgw::bucketlogging::log_record(
        driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s,
        canonical_name(), etag, s->object->get_size(), this, y, false, false, false);
    }

    if (op_ret < 0) {
      return;
    }
  }

  // don't track the individual parts of multipart uploads. they replicate in
  // full after CompleteMultipart
  const uint32_t complete_flags = multipart ? 0 : rgw::sal::FLAG_LOG_OP;

  tracepoint(rgw_op, processor_complete_enter, s->req_id.c_str());
  const req_context rctx{this, s->yield, s->trace.get()};

#ifdef WITH_RADOSGW_RADOS
  if (native_target) {
    const auto write_user_data = user_data.empty()
      ? std::optional<std::reference_wrapper<const std::string>> {}
      : std::optional {std::cref(user_data)};

    if (multipart) {
      const auto completion =
        salad_integration::rados_multipart_part_completion {
          .attrs = attrs,
          .checksum = cksum,
          .context = rctx,
          .etag = etag,
          .user_data = write_user_data,
          .if_match = if_match,
          .if_none_match = if_nomatch,
          .set_mtime = real_time(),
          .delete_at = delete_at ? *delete_at : real_time(),
          .size = s->obj_size,
          .flags = complete_flags
        };
      auto outcome = std::move(*multipart_part_session).complete(
        *this, completion);

      if (!outcome) {
        op_ret = salad::rgw::report_mutation_failure(
          *this, "multipart part", outcome.error());
      }

      if (outcome) {
        op_ret = 0;
        mtime = salad_bridge::convert_time(
          outcome->mtime);

        salad::rgw::report_deferred_effect_failure(
          *this, "multipart part", outcome->post_commit_error);
      }
    }

    if (!multipart) {
      const auto completion =
        salad_integration::rados_object_write_completion {
        .attrs = attrs,
        .checksum = cksum,
        .context = rctx,
        .etag = etag,
        .user_data = write_user_data,
        .if_match = if_match,
        .if_none_match = if_nomatch,
        .set_mtime = real_time(),
        .delete_at = delete_at ? *delete_at : real_time(),
        .size = s->obj_size,
        .log_operation = 0 != (complete_flags & rgw::sal::FLAG_LOG_OP)
      };
      auto outcome = std::move(*write_session).complete(*this, completion);

      if (!outcome) {
        op_ret = salad::rgw::report_mutation_failure(
          *this, "PutObject", outcome.error());
        if (native_authorized_version &&
            salad_op::mutation_failure_kind::not_committed == outcome.error().kind &&
            (-ECANCELED == op_ret || -ERANGE == op_ret || -EOVERFLOW == op_ret || -ENOENT == op_ret)) {
          op_ret = -ERR_OPERATION_ABORTED;
        }
      }

      if (outcome) {
        op_ret = 0;
        write_receipt.emplace(std::move(*outcome));
        mtime = salad_bridge::convert_time(
          write_receipt->mtime);
        s->resolved_object->mtime = mtime;
        s->resolved_object->size = write_receipt->size;
        if (append) {
          cur_accounted_size = write_receipt->size;
        }

        salad::rgw::report_deferred_effect_failure(
          *this, "PutObject", write_receipt->post_commit_error);
      }
    }
  }

#endif

  if (!native_target) {
    op_ret = processor->complete(
      s->obj_size, etag, &mtime, real_time(), attrs, cksum,
      delete_at ? *delete_at : real_time(), if_match, if_nomatch,
      user_data.empty() ? nullptr : &user_data, nullptr, nullptr, rctx,
      complete_flags);
  }
  tracepoint(rgw_op, processor_complete_exit, s->req_id.c_str());
  if (op_ret < 0) {
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (native_target) {
    if (multipart) {
      return;
    }

    ceph_assert(write_receipt);
    ceph_assert(native_notification);

    if (salad_op::object_write_disposition::committed ==
        write_receipt->disposition) {
      const auto notified = rgw::notify::publish_commit(
        nullptr, write_receipt->size,
        salad_bridge::convert_time(write_receipt->mtime),
        write_receipt->etag, write_receipt->object.instance,
        *native_notification, this);

      if (notified < 0) {
        ldpp_dout_fmt(
          this, 1,
          "Notification publication failed after SALad PutObject committed: {}",
          notified);
      }
    }

    version_id = std::move(write_receipt->object.instance);

    return;
  }
#endif

  auto ret = legacy_notification->publish_commit(this, s->obj_size, mtime, etag, s->object->get_instance());
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }
} /* RGWPutObj::execute() */

int RGWPostObj::init_processing(optional_yield y)
{
  /* Read in the data from the POST form. */
  int ret = get_params(y);
  if (ret < 0) {
    return ret;
  }

  ret = verify_params();
  if (ret < 0) {
    return ret;
  }

#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && !supports_rados_object_write(
        s->penv.salad_rados->get(), object_write_route_features_for(*s))) {
    salad_integration::bind_compatibility_bucket(*driver, *s);
    salad_integration::bind_compatibility_object(*driver, *s);
    s->salad_native_bucket.reset();
  }
#endif

  return RGWOp::init_processing(y);
}

int RGWPostObj::verify_permission(optional_yield y)
{
  rgw_add_to_iam_environment(s->env, "s3:x-amz-acl", s->canned_acl);
  salad::rgw::add_request_tags(*s, s->tagset);
  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);
  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s, false);
  if (resource_tags) {
    rgw_iam_add_buckettags(this, s);
  }

  ldpp_dout(this, 20) << "user policy count=" << s->iam_identity_policies.size() << dendl;

  const auto destination = s->object ? ARN(s->object->get_obj())
    : ARN(s->get_bucket_info()->bucket, s->object_key.name);
  if (!verify_bucket_permission(this, s, destination,
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  if ("s3" == s->dialect && !s->tagset.get_tags().empty() &&
      !verify_bucket_permission(this, s, destination, rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }

  return 0;
}

void RGWPostObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWPostObj::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  const bool native_swift_target =
    "swift" == s->dialect && s->bucket && s->penv.salad_rados &&
    salad_api::route_enabled(*this, salad_api::request_route::put_object) &&
    supports_rados_object_write(
      s->penv.salad_rados->get(), object_write_route_features_for(*s));
  const bool native_target = native_swift_target || (s->salad_native_bucket && !s->bucket);
  auto* native_bucket = native_target ? &rados_bucket_for(*s) : nullptr;
  auto write_trace = s->trace->GetContext();
#else
  constexpr bool native_target = false;
#endif

  std::string supplied_md5;

  std::optional<std::map<std::string, bufferlist>> form_attrs;
  if ("swift" == s->dialect) {
    form_attrs.emplace(attrs);
  }

  /* Start iteration over data fields. It's necessary as Swift's FormPost
   * is capable to handle multiple files in single form. */
  do {
    ofs = 0;
    s->obj_size = 0;
    cksum.reset();
    if (form_attrs) {
      attrs = *form_attrs;
    }
    const auto filename = get_current_filename();
    unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
    MD5 hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    ceph::buffer::list bl, aclbl;

    // The HTTP length includes form fields; account the file after streaming.
    op_ret = check_object_write_quota(*this, *s, quota, 0, y, native_target);
    if (op_ret < 0) {
      return;
    }

    if (supplied_md5_b64) {
      char supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1];
      ldpp_dout(this, 15) << "supplied_md5_b64=" << supplied_md5_b64 << dendl;
      op_ret = ceph_unarmor(supplied_md5_bin, &supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1],
                            supplied_md5_b64, supplied_md5_b64 + strlen(supplied_md5_b64));
      ldpp_dout(this, 15) << "ceph_armor ret=" << op_ret << dendl;
      if (op_ret != CEPH_CRYPTO_MD5_DIGESTSIZE) {
        op_ret = -ERR_INVALID_DIGEST;
        return;
      }

      supplied_md5.clear();
      supplied_md5.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
      buf_to_hex(std::span{supplied_md5_bin, CEPH_CRYPTO_MD5_DIGESTSIZE}, std::back_inserter(supplied_md5));
      ldpp_dout(this, 15) << "supplied_md5=" << supplied_md5 << dendl;
    }

    std::unique_ptr<rgw::sal::Object> obj;
    std::unique_ptr<rgw::sal::Writer> processor;
    // Each form file needs a distinct tail tag, including repeated destination names.
    std::string tag;
    append_rand_alpha(s->cct, s->req_id, tag, 32);
#ifdef WITH_RADOSGW_RADOS
    std::optional<salad_integration::rados_object_write_session> writer;
    std::optional<rgw::notify::reservation_t> native_notification;
    if (native_target) {
      auto key = native_swift_target ? rgw_obj_key {filename} : s->object_key;
      key.name = filename;
      if (native_bucket->versioning_enabled()) {
        salad_integration::generate_rados_object_instance(s->penv.salad_rados->get(), key);
      }
      auto& reservation = native_notification.emplace(
        *this, s->penv.salad_rados->get(), *s, *native_bucket,
        s->bucket_attrs, key, attrs, y);
      const std::array events {rgw::notify::ObjectCreatedPost};
      op_ret = rgw::notify::publish_reserve(this, events, reservation, nullptr);
      if (op_ret < 0) {
        return;
      }
      auto prepared = salad_integration::prepare_rados_object_write(
        *this, s->penv.salad_rados->get(),
        salad_integration::rados_object_write_request {
          .bucket = *native_bucket,
          .object = key,
          .owner = s->owner,
          .tail_placement = s->dest_placement,
          .operation_tag = tag,
          .trace = write_trace
        }, y);
      if (!prepared) {
        op_ret = prepared.error();
        return;
      }
      writer.emplace(std::move(*prepared));
      s->object_key = key;
      s->resolved_object = rgw_resolved_object {.key = std::move(key)};
      ldpp_dout(this, 20) << "SALad Browser POST native writer: object="
                        << s->object_key.name << dendl;
    }
#endif
    std::unique_ptr<rgw::sal::Notification> res;
    if (!native_target) {
      rgw_obj_key key;
      key.name = filename;
      obj = s->bucket->get_object(key);
      if (s->bucket->versioning_enabled()) {
        obj->gen_rand_obj_instance_name();
      }
      res = driver->get_notification(obj.get(), s->src_object.get(), s,
                                     rgw::notify::ObjectCreatedPost, y);
      op_ret = res->publish_reserve(this);
      if (op_ret < 0) {
        return;
      }
      processor = driver->get_atomic_writer(
        this, s->yield, obj.get(), s->owner, &s->dest_placement, 0, tag);
      op_ret = processor->prepare(s->yield);
      if (op_ret < 0) {
        return;
      }
    }

    CompressorRef plugin;
    boost::optional<RGWPutObj_Compress> compressor;
    std::unique_ptr<rgw::putobj::RGWPutObj_Cksum> cksum_filter;
    std::unique_ptr<rgw::sal::DataProcessor> encrypt;

    /* No filters by default. */
    rgw::sal::DataProcessor *filter = processor.get();
#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      filter = &*writer;
    }
#endif

    /* last filter runs first */
    op_ret = get_encrypt_filter(&encrypt, filter);
    if (op_ret < 0) {
      return;
    }
    if (encrypt != nullptr) {
      filter = encrypt.get();
    } else {
      const auto& compression_type = driver->get_compression_type(s->dest_placement);
      if (compression_type != "none") {
        plugin = Compressor::create(s->cct, compression_type);
        if (!plugin) {
          ldpp_dout(this, 1) << "Cannot load plugin for compression type "
                           << compression_type << dendl;
        } else {
          compressor.emplace(s->cct, plugin, filter);
          filter = &*compressor;
#ifdef WITH_RADOSGW_RADOS
          if (native_target) {
            writer->set_compressed();
          }
#endif
        }
      }
    }

    /* XXX no lua filter? */

    /* optional streaming checksum */
    try {
      cksum_filter =
	rgw::putobj::RGWPutObj_Cksum::Factory(
               filter, *s->info.env, rgw::cksum::Type::none /* no override */,
	       rgw::cksum::Cksum::FLAG_CKSUM_NONE);
    } catch (const rgw::io::Exception& e) {
      op_ret = -e.code().value();
      return;
    }
    if (cksum_filter) {
      filter = &*cksum_filter;
    }

    bool again;
    do {
      ceph::bufferlist data;
      int len = get_data(data, again);

      if (len < 0) {
        op_ret = len;
        return;
      }

      if (!len) {
        break;
      }

      for (const auto& fragment : data.buffers()) {
        hash.Update(reinterpret_cast<const unsigned char *>(fragment.c_str()), fragment.length());
      }
      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        return;
      }

      ofs += len;

      if (ofs > max_len) {
        op_ret = -ERR_TOO_LARGE;
        return;
      }
    } while (again);

    // flush
    op_ret = filter->process({}, ofs);
    if (op_ret < 0) {
      return;
    }

    if (ofs < min_len) {
      op_ret = -ERR_TOO_SMALL;
      return;
    }

    s->obj_size = ofs;
    if (!native_target) {
      s->object->set_obj_size(ofs);
      obj->set_obj_size(ofs);
    }
#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      s->resolved_object->size = ofs;
    }
#endif

    /* For AEAD modes, always overwrite ORIGINAL_SIZE with the actual file
     * payload size. set_gcm_plaintext_size() stored s->content_length which,
     * for POST form uploads, is the entire HTTP body (form fields + boundaries
     * + file data) — not just the file payload. */
    {
      const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
      if (is_aead_mode(mode)) {
        set_attr(attrs, RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::to_string(s->obj_size));
      }
    }

    op_ret = check_object_write_quota(*this, *s, quota, s->obj_size, y, native_target);
    if (op_ret < 0) {
      return;
    }

    hash.Final(m);
    etag.clear();
    etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
    buf_to_hex(m, std::back_inserter(etag));

    if (supplied_md5_b64 && etag != supplied_md5) {
      op_ret = -ERR_BAD_DIGEST;
      return;
    }

    bl.append(etag.c_str(), etag.size());
    emplace_attr(RGW_ATTR_ETAG, std::move(bl));

    policy.encode(aclbl);
    emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

    const std::string content_type = get_current_content_type();
    if (! content_type.empty()) {
      ceph::bufferlist ct_bl;
      ct_bl.append(content_type.c_str(), content_type.size() + 1);
      emplace_attr(RGW_ATTR_CONTENT_TYPE, std::move(ct_bl));
    }

    if (compressor && compressor->is_compressed()) {
      ceph::bufferlist tmp;
      RGWCompressionInfo cs_info;
      assert(plugin != nullptr);
      // plugin exists when the compressor does
      // coverity[dereference:SUPPRESS]
      cs_info.compression_type = plugin->get_type_name();
      cs_info.orig_size = s->obj_size;
      cs_info.compressor_message = compressor->get_compressor_message();
      cs_info.blocks = std::move(compressor->get_compression_blocks());
      encode(cs_info, tmp);
      emplace_attr(RGW_ATTR_COMPRESSION, std::move(tmp));
    }

    if (cksum_filter) {
      auto cksum_verify =
          cksum_filter->verify(*s->info.env); // valid or no supplied cksum
      cksum = get<1>(cksum_verify);
      if (std::get<0>(cksum_verify)) {
        buffer::list cksum_bl;
        cksum->encode(cksum_bl);
        emplace_attr(RGW_ATTR_CKSUM, std::move(cksum_bl));
      } else {
        /* content checksum mismatch */
        const auto &hdr = cksum_filter->header();

        ldpp_dout_fmt(this, 4,
		      "{} content checksum mismatch"
		      "\n\tcalculated={} != \n\texpected={}",
		      hdr.second,
		      cksum->to_armor(),
		      cksum_filter->expected(*s->info.env));

        op_ret = -ERR_BAD_DIGEST;
        return;
      }
    }

    const req_context rctx{this, s->yield, s->trace.get()};
    op_ret = rgw::bucketlogging::log_record(
      driver, rgw::bucketlogging::LoggingType::Journal, obj.get(), s,
      canonical_name(), etag, s->obj_size, this, y, false, false, false);
    if (op_ret < 0) {
      return;
    }
#ifdef WITH_RADOSGW_RADOS
    if (native_target) {
      if (!native_notification->topics.empty()) {
        rgw::notify::capture_object_attributes(*native_notification, attrs);
      }
      auto completed = std::move(*writer).complete(
        *this, salad_integration::rados_object_write_completion {
          .attrs = attrs,
          .checksum = cksum,
          .context = rctx,
          .etag = etag,
          .delete_at = delete_at ? *delete_at : real_time(),
          .size = s->obj_size
        });
      if (!completed) {
        op_ret = salad::rgw::report_mutation_failure(*this, "Browser POST", completed.error());
        return;
      }
      op_ret = 0;
      const auto mtime = salad_bridge::convert_time(completed->mtime);
      s->resolved_object->mtime = mtime;
      salad::rgw::report_deferred_effect_failure(*this, "Browser POST", completed->post_commit_error);
      if (salad_op::object_write_disposition::committed == completed->disposition) {
        const auto notified = rgw::notify::publish_commit(
          nullptr, completed->size, mtime, completed->etag, completed->object.instance,
          *native_notification, this);
        salad::rgw::report_deferred_effect_failure(*this, "Browser POST notification",
                                      notified < 0 ? std::optional {notified} : std::nullopt);
      }
      continue;
    }
#endif
    real_time mtime;
    op_ret = processor->complete(s->obj_size, etag, &mtime, real_time(),
				 attrs, cksum,
				 (delete_at ? *delete_at : real_time()),
				 nullptr, nullptr, nullptr, nullptr, nullptr,
				 rctx, rgw::sal::FLAG_LOG_OP);
    if (op_ret < 0) {
      return;
    }
    s->object->set_mtime(mtime);
    s->object->set_instance(obj->get_instance());

    const int notified = res->publish_commit(this, ofs, mtime, etag, obj->get_instance());
    if (notified < 0) {
      ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: "
                        << notified << dendl;
    }
  } while (is_next_file_to_upload());
} /* RGWPostObj::execute() */

void RGWPutMetadataAccount::filter_out_temp_url(map<string, bufferlist>& add_attrs,
                                                const set<string>& rmattr_names,
                                                map<int, string>& temp_url_keys)
{
  map<string, bufferlist>::iterator iter;

  iter = add_attrs.find(RGW_ATTR_TEMPURL_KEY1);
  if (iter != add_attrs.end()) {
    temp_url_keys[0] = iter->second.c_str();
    add_attrs.erase(iter);
  }

  iter = add_attrs.find(RGW_ATTR_TEMPURL_KEY2);
  if (iter != add_attrs.end()) {
    temp_url_keys[1] = iter->second.c_str();
    add_attrs.erase(iter);
  }

  for (const string& name : rmattr_names) {
    if (name.compare(RGW_ATTR_TEMPURL_KEY1) == 0) {
      temp_url_keys[0] = string();
    }
    if (name.compare(RGW_ATTR_TEMPURL_KEY2) == 0) {
      temp_url_keys[1] = string();
    }
  }
}

int RGWPutMetadataAccount::init_processing(optional_yield y)
{
  /* First, go to the base class. At the time of writing the method was
   * responsible only for initializing the quota. This isn't necessary
   * here as we are touching metadata only. I'm putting this call only
   * for the future. */
  op_ret = RGWOp::init_processing(y);
  if (op_ret < 0) {
    return op_ret;
  }

  op_ret = get_params(y);
  if (op_ret < 0) {
    return op_ret;
  }

  op_ret = s->user->read_attrs(this, y);
  if (op_ret < 0) {
    return op_ret;
  }
  orig_attrs = s->user->get_attrs();

  if (has_policy) {
    bufferlist acl_bl;
    policy.encode(acl_bl);
    attrs.emplace(RGW_ATTR_ACL, std::move(acl_bl));
  }

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs, false);
  if (op_ret < 0) {
    return op_ret;
  }
  prepare_add_del_attrs(orig_attrs, rmattr_names, attrs);
  populate_with_generic_attrs(s, attrs);

  /* Try extract the TempURL-related stuff now to allow verify_permission
   * evaluate whether we need FULL_CONTROL or not. */
  filter_out_temp_url(attrs, rmattr_names, temp_url_keys);

  /* The same with quota except a client needs to be reseller admin. */
  op_ret = filter_out_quota_info(attrs, rmattr_names, new_quota,
                                 &new_quota_extracted);
  if (op_ret < 0) {
    return op_ret;
  }

  return 0;
}

int RGWPutMetadataAccount::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  if (!verify_user_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  /* Altering TempURL keys requires FULL_CONTROL. */
  if (!temp_url_keys.empty() && s->perm_mask != RGW_PERM_FULL_CONTROL) {
    return -EPERM;
  }

  /* We are failing this intensionally to allow system user/reseller admin
   * override in rgw_process.cc. This is the way to specify a given RGWOp
   * expect extra privileges.  */
  if (new_quota_extracted) {
    return -EACCES;
  }

  return 0;
}

void RGWPutMetadataAccount::execute(optional_yield y)
{
  /* Params have been extracted earlier. See init_processing(). */
  op_ret = s->user->load_user(this, y);
  if (op_ret < 0) {
    return;
  }

  /* Handle the TempURL-related stuff. */
  if (!temp_url_keys.empty()) {
    for (auto& pair : temp_url_keys) {
      s->user->get_info().temp_url_keys[pair.first] = std::move(pair.second);
    }
  }

  /* Handle the quota extracted at the verify_permission step. */
  if (new_quota_extracted) {
    s->user->get_info().quota.user_quota = std::move(new_quota);
  }

  /* We are passing here the current (old) user info to allow the function
   * optimize-out some operations. */
  s->user->set_attrs(attrs);
  op_ret = s->user->store_user(this, y, false, &s->user->get_info());
}

int RGWPutMetadataBucket::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

void RGWPutMetadataBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWPutMetadataBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }
  if (!placement_rule.empty() &&
      placement_rule != s->bucket->get_placement_rule()) {
    op_ret = -EEXIST;
    return;
  }

  op_ret = put_swift_bucket_metadata(this, s, policy, has_policy,
                                     policy_rw_mask, cors_config, has_cors,
                                     swift_ver_location, rmattr_names, y);
}

int RGWPutMetadataObject::verify_permission(optional_yield y)
{
  // This looks to be something specific to Swift. We could add
  // operations like swift:PutMetadataObject to the Policy Engine.
  if (!verify_object_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

void RGWPutMetadataObject::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWPutMetadataObject::execute(optional_yield y)
{
  rgw::sal::Attrs attrs, rmattrs;

  s->object->set_atomic(true);

  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return;
  }

  /* check if obj exists, read orig attrs */
  op_ret = s->object->get_obj_attrs(s->yield, s);
  if (op_ret < 0) {
    return;
  }

  /* Check whether the object has expired. Swift API documentation
   * stands that we should return 404 Not Found in such case. */
  if (need_object_expiration() && s->object->is_expired()) {
    op_ret = -ENOENT;
    return;
  }

  /* Filter currently existing attributes. */
  prepare_add_del_attrs(s->object->get_attrs(), attrs, rmattrs);
  populate_with_generic_attrs(s, attrs);
  encode_delete_at_attr(delete_at, attrs);

  if (dlo_manifest) {
    op_ret = encode_dlo_manifest_attr(dlo_manifest, attrs);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "bad user manifest: " << dlo_manifest << dendl;
      return;
    }
  }

  op_ret = s->object->set_obj_attrs(this, &attrs, &rmattrs, s->yield, rgw::sal::FLAG_LOG_OP);
}

int RGWRestoreObj::init_processing(optional_yield y)
{
  if (const auto ret = get_params(y); ret < 0) {
    return ret;
  }
  if (const auto ret = RGWOp::init_processing(y); ret < 0) {
    return ret;
  }

#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket) {
    namespace sal = rgw::sal;

    const auto compatibility = [this] {
      // The retained session borrows this bucket:
      salad_metadata.reset();
      salad_integration::bind_compatibility_bucket(*driver, *s);
      salad_integration::bind_compatibility_object(*driver, *s);
      s->salad_native_bucket.reset();
      op_ret = 0;
    };
    const auto features = salad_integration::object_metadata_route_features_for(*this, *s);
    ceph_assert(features);
    const auto observation = salad::rgw::observe_object_permissions(
      *this, *s, *features, y);
    if (observation && *observation < 0) {
      return *observation;
    }
    if (!observation) {
      compatibility();
    }
    if (salad_metadata) {
      op_ret = salad_metadata->found() ? -ERR_INVALID_OBJECT_STATE : -ENOENT;
      try {
        const auto found = salad_metadata->attrs.find(RGW_ATTR_MANIFEST);
        if (found != salad_metadata->attrs.end()) {
          RGWObjManifest manifest;
          auto input = found->second.cbegin();
          decode(manifest, input);
          if (manifest.is_tier_type_s3()) {
            auto status = rgw::restore::RGWRestoreStatus::None;
            if (const auto attr = salad_metadata->attrs.find(RGW_ATTR_RESTORE_STATUS);
                attr != salad_metadata->attrs.end()) {
              auto encoded = attr->second.cbegin();
              decode(status, encoded);
            }
            op_ret = status == rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress ||
                     status == rgw::restore::RGWRestoreStatus::CloudRestored
              ? static_cast<int>(status) : 0;
          }
        }
      } catch (const buffer::error&) {
        op_ret = -EIO;
      }
      accept_salad_metadata_status(salad_metadata->status);
      auto key = s->object_key;
      key.instance = salad_metadata->version_id;
      s->resolved_object = rgw_resolved_object {
        .key = std::move(key), .size = salad_metadata->size, .mtime = salad_metadata->lastmod
      };
      ldpp_dout(this, 20) << "SALad Restore native metadata: object=" << s->object_key.name
                        << " action=" << op_ret << dendl;
    }
  }
#endif

  return 0;
}

int RGWRestoreObj::verify_permission(optional_yield y)
{
  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s);
  if (existing_tags || resource_tags) {
    const auto ret =
#ifdef WITH_RADOSGW_RADOS
      salad_metadata
      ? salad::rgw::add_iam_tags(*s, s->tagset, s->env, salad_metadata->attrs, existing_tags, resource_tags)
      :
#endif
      rgw_iam_add_objtags(this, s, existing_tags, resource_tags);
    if (ret < 0 && ret != -ENOENT) {
      return ret;
    }
  }

  const auto target = ARN(s->get_bucket_info()->bucket, s->object_key.name);
  if (!verify_bucket_permission(this, s, target,
                                rgw::IAM::s3RestoreObject)) {
    return -EACCES;
  }

  return 0;
}

void RGWRestoreObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWRestoreObj::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (salad_metadata) {
    namespace notify = rgw::notify;
    namespace restore = rgw::restore;
    namespace sal = rgw::sal;

    if (op_ret < 0 || op_ret == static_cast<int>(rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress)) {
      if (op_ret == -ERR_INVALID_OBJECT_STATE) {
        s->err.message = "only cloud tier object can be restored";
      }
      return;
    }
    try {
      if (op_ret == 0) {
        auto *const service = driver->get_rgwrestore();
        if (!service) {
          op_ret = -EIO;
          return;
        }
        auto& bucket = *s->get_bucket_info();
        auto resolved_tier = restore::cloud_tier_for(
          s->penv.salad_rados->get().svc.zone->get_zonegroup(), bucket.placement_rule,
          salad_metadata->attrs);
        if (!resolved_tier) {
          op_ret = resolved_tier.error();
          if (op_ret == -EINVAL) {
            s->err.message = "failed to restore object";
          }
          return;
        }
        const auto& tier = resolved_tier->get();

        auto key = s->resolved_object->key;
        if (!bucket.versioned() && key.have_null_instance()) {
          key.instance.clear();
        }
        restore::RestoreEntry entry {
          .bucket = bucket.bucket,
          .obj_key = key,
          .days = expiry_days,
          .zone_id = driver->get_zone()->get_id()
        };
        std::string etag;
        if (const auto attr = salad_metadata->attrs.find(RGW_ATTR_ETAG);
            attr != salad_metadata->attrs.end()) {
          etag = rgw_bl_str(attr->second);
        }
        notify::reservation_t notification {
          *this, s->penv.salad_rados->get(), bucket, s->bucket_attrs, key,
          salad_metadata->attrs, "rgw restore", bucket.bucket.tenant, "0", y
        };
        const std::array events {notify::ObjectRestoreInitiated};
        op_ret = notify::publish_reserve(this, events, notification, nullptr);
        if (op_ret < 0) {
          return;
        }
        auto update_status = [this, y](const rgw::restore::RGWRestoreStatus status) {
          sal::Attrs attrs;
          encode(status, attrs[RGW_ATTR_RESTORE_STATUS]);
          return salad::rgw::mutate_object_attributes(
            *this, driver, *s, *salad_metadata, std::move(attrs), {}, y, false);
        };
        if (service->durable_admission_enabled()) {
          auto intent = restore::make_restore_intent(
            *this, s->penv.salad_rados->get(),
            s->penv.salad_rados->get().svc.zone->get_zonegroup(), bucket, key,
            salad_metadata->attrs, tier, y);
          if (!intent) {
            op_ret = intent.error();
            return;
          }
          entry.intent = std::move(*intent);
          op_ret = salad::rgw::log_object_mutation(*this, driver, *s, *salad_metadata, y);
          if (op_ret < 0) {
            return;
          }
          op_ret = service->restore_obj_from_cloud(std::move(entry), bucket, *this, y);
        }
        if (!service->durable_admission_enabled()) {
          op_ret = service->restore_obj_from_cloud(
            std::move(entry), tier.tier_type, update_status, *this, y);
        }
        if (op_ret < 0) {
          return;
        }
        op_ret = notify::publish_commit(
          nullptr, salad_metadata->size, ceph::real_clock::now(), etag, key.instance,
          notification, this);
        return;
      }
      if (!restore::is_temporary_restore(salad_metadata->attrs)) {
        return;
      }
      const auto now = ceph::real_clock::now();
      restore_expiration = expiry_days ? restore::restore_expiration(
        now, *expiry_days, s->cct->_conf->rgw_restore_debug_interval) : std::nullopt;
      if (!restore_expiration) {
        op_ret = -EINVAL;
        return;
      }
      sal::Attrs attrs;
      restore::encode_restore_expiration(attrs, *restore_expiration, now);
      op_ret = salad::rgw::mutate_object_attributes(
        *this, driver, *s, *salad_metadata, std::move(attrs), {}, y, false);
      if (op_ret >= 0) {
        op_ret = static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored);
      }
      return;
    } catch (const buffer::error&) {
      op_ret = -EIO;
      return;
    }
  }
#endif

  s->object->set_atomic(true);
  op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    ldpp_dout(this, 1) << "failed to fetch get_obj_attrs op ret = " << op_ret << dendl;
    return;
  }
  auto& attrs = s->object->get_attrs();
  op_ret = handle_cloudtier_obj(s, this, driver, attrs, false, expiry_days, false, y);
  if (op_ret == static_cast<int>(rgw::restore::RGWRestoreStatus::CloudRestored)) {
    try {
      if (rgw::restore::is_temporary_restore(attrs)) {
        if (const auto attr = attrs.find(RGW_ATTR_RESTORE_EXPIRY_DATE); attr != attrs.end()) {
          auto input = attr->second.cbegin();
          decode(restore_expiration.emplace(), input);
        }
      }
    } catch (const buffer::error&) {
      op_ret = -EIO;
    }
  }
  ldpp_dout(this, 20) << "Restore completed of object: " << *s->object
                    << " with op ret: " << op_ret << dendl;
}

int RGWDeleteObj::handle_slo_manifest(bufferlist& bl, optional_yield y)
{
  RGWSLOInfo slo_info;
  auto bliter = bl.cbegin();
  try {
    decode(slo_info, bliter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode slo manifest" << dendl;
    return -EIO;
  }

  try {
    deleter = std::unique_ptr<RGWBulkDelete::Deleter>(\
          new RGWBulkDelete::Deleter(this, driver, s));
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  }

  list<RGWBulkDelete::acct_path_t> items;
  for (const auto& iter : slo_info.entries) {
    const string& path_str = iter.path;

    const size_t pos_init = path_str.find_first_not_of('/');
    if (std::string_view::npos == pos_init) {
      return -EINVAL;
    }

    const size_t sep_pos = path_str.find('/', pos_init);
    if (std::string_view::npos == sep_pos) {
      return -EINVAL;
    }

    RGWBulkDelete::acct_path_t path;

    path.bucket_name = url_decode(path_str.substr(pos_init, sep_pos - pos_init));
    path.obj_key = url_decode(path_str.substr(sep_pos + 1));

    items.push_back(path);
  }

  /* Request removal of the manifest object itself. */
  RGWBulkDelete::acct_path_t path;
  path.bucket_name = s->bucket_name;
  path.obj_key = s->object->get_key();
  items.push_back(path);

  int ret = deleter->delete_chunk(items, y);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

#ifdef WITH_RADOSGW_RADOS
struct RGWDeleteObj::native_delete_state final {
  salad_integration::rados_object_delete_session session;
  std::optional<rgw::notify::reservation_t> notification;

  explicit native_delete_state(
    salad_integration::rados_object_delete_session session)
    : session(std::move(session))
  {
  }
};
#endif

RGWDeleteObj::RGWDeleteObj()
  : delete_marker(false),
    multipart_delete(false),
    no_precondition_error(false),
    deleter(nullptr),
    bypass_perm(true),
    bypass_governance_mode(false)
{
}

RGWDeleteObj::~RGWDeleteObj() = default;

int RGWDeleteObj::init_processing(optional_yield y)
{
  const auto ret = get_params(y);
  if (ret) {
    return ret;
  }

#ifdef WITH_RADOSGW_RADOS
  if (const auto native_rados = s->penv.salad_rados;
      native_rados && (s->salad_native_bucket ||
        ("swift" == s->dialect && s->bucket &&
         salad_api::route_enabled(*this, salad_api::request_route::delete_object)))) {
    auto& bucket = rados_bucket_for(*s);
    const auto features = salad_integration::object_delete_route_features {
      .s3 = "s3" == s->dialect,
      .swift = "swift" == s->dialect,
      .multipart = multipart_delete,
      .expiration = need_object_expiration(),
      .system_request = s->system_request,
      .cache_request = s->info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
      .website = 0 != (s->prot_flags & RGW_REST_WEBSITE),
      .swift_versioning = bucket.has_swift_versioning()
    };
    auto selected_delete = salad_integration::prepare_rados_object_delete(
      *this, native_rados->get(),
      salad_integration::rados_object_delete_target {
        .bucket = bucket,
        .object = s->object_key,
        .features = features
      },
      y);

    if (!selected_delete) {
      return selected_delete.error();
    }

    if (*selected_delete) {
      native_delete = std::make_unique<native_delete_state>(
        std::move(**selected_delete));
    }
  }

  if (!native_delete) {
    salad_integration::bind_compatibility_bucket(*driver, *s);
    salad_integration::bind_compatibility_object(*driver, *s);
  }
#endif

  return RGWOp::init_processing(y);
}

int RGWDeleteObj::verify_permission(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  const auto *const delete_session = native_delete
    ? &native_delete->session
    : nullptr;
#endif
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag) {
#ifdef WITH_RADOSGW_RADOS
    std::ignore = delete_session
      ? salad::rgw::add_iam_tags(*s, s->tagset, s->env, delete_session->attrs(),
          has_s3_existing_tag, has_s3_resource_tag)
      : rgw_iam_add_objtags(
          this, s, has_s3_existing_tag, has_s3_resource_tag);
#else
    std::ignore = rgw_iam_add_objtags(
      this, s, has_s3_existing_tag, has_s3_resource_tag);
#endif
  }

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    return -ERR_NO_SUCH_BUCKET;
  }

  const auto arn = ARN {rgw_obj {bucket->bucket, s->object_key}};
  const auto action = s->object_key.instance.empty() ?
      rgw::IAM::s3DeleteObject :
      rgw::IAM::s3DeleteObjectVersion;

  if (!verify_bucket_permission(this, s, arn, action)) {
    return -EACCES;
  }

  if ("s3" == s->dialect && salad::rgw::specific_entity_tag(if_match)) {
    const rgw_obj target {bucket->bucket, s->object_key};
#ifdef WITH_RADOSGW_RADOS
    if (delete_session) {
      if (const auto permission = salad::rgw::authorize_object_read(*this, *s, target,
          delete_session->attrs()); permission < 0) { return permission; }
    }
    if (!delete_session)
#endif
    {
      s->object->set_atomic(true);
      const auto status = s->object->load_obj_state(this, y, true);
      if (status < 0 && -ENOENT != status) { return status; }
      if (const auto permission = salad::rgw::authorize_object_read(*this, *s, target,
          s->object->get_attrs()); permission < 0) { return permission; }
    }
  }

  if (bucket->obj_lock_enabled() && bypass_governance_mode) {
    // require s3BypassGovernanceRetention for x-amz-bypass-governance-retention
    bypass_perm = verify_bucket_permission(this, s, arn, rgw::IAM::s3BypassGovernanceRetention);
  }

  if (bucket->mfa_enabled() &&
      !s->object_key.instance.empty() &&
      !s->mfa_verified) {
    ldpp_dout(this, 5) << "NOTICE: object delete request with a versioned object, mfa auth not provided" << dendl;
    return -ERR_MFA_REQUIRED;
  }

  return 0;
}

void RGWDeleteObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteObj::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  auto *const delete_session = native_delete
    ? &native_delete->session
    : nullptr;
  const bool native_target = nullptr != delete_session;
  bool delete_committed = false;
  std::optional<utime_t> native_expiration;
#else
  constexpr bool native_target = false;
#endif
  if (!native_target && rgw::sal::Object::empty(s->object.get())) {
    op_ret = -EINVAL;
    return;
  }

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  uint64_t obj_size = 0;
  std::string etag;
  const bool null_verid = "null" == s->object_key.instance;
  {
    int state_loaded = -1;
    bool check_obj_lock = !s->object_key.instance.empty() &&
                          bucket->obj_lock_enabled();

#ifdef WITH_RADOSGW_RADOS
    if (delete_session) {
      const auto found = delete_session->found();
      state_loaded = found ? 0 : -ENOENT;
      op_ret = state_loaded;

      if (found) {
        obj_size = delete_session->size();
        etag = delete_session->etag();
        if (need_object_expiration()) {
          // erase() consumes the observed state; retain the deadline value.
          const auto& attrs = delete_session->attrs();
          if (const auto attr = attrs.find(RGW_ATTR_DELETE_AT);
              std::end(attrs) != attr) {
            try
             {
              utime_t deadline;
              auto input = attr->second.cbegin();
              decode(deadline, input);
              if (!deadline.is_zero()) {
                native_expiration = deadline;
              }
             }
            catch (const buffer::error&)
             {
              ldpp_dout(this, 0) << "ERROR: failed to decode "
                RGW_ATTR_DELETE_AT " attr" << dendl;
             }
          }
        }
      }
    }

    if (!delete_session)
#endif
    {
      op_ret = state_loaded = s->object->load_obj_state(this, s->yield, true);
      if (0 == op_ret) {
        obj_size = s->object->get_size();
        etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
      }
    }

    if (op_ret < 0) {
      if (need_object_expiration() || multipart_delete) {
        return;
      }

      if (check_obj_lock) {
        /* check if obj exists, read orig attrs */
        if (-ENOENT != op_ret) {
          return;
        }

        /* object maybe delete_marker, skip check_obj_lock*/
        check_obj_lock = false;
      }
    }

    // ignore return value from get_obj_attrs in all other cases
    op_ret = 0;
    if (check_obj_lock) {
      ceph_assert(state_loaded == 0);
#ifdef WITH_RADOSGW_RADOS
      const auto& attrs = delete_session
        ? delete_session->attrs()
        : s->object->get_attrs();
#else
      const auto& attrs = s->object->get_attrs();
#endif
      const auto object_lock_response = verify_object_lock(
        this, attrs, bypass_perm, bypass_governance_mode);
      if (object_lock_response != 0) {
        op_ret = object_lock_response;
        if (op_ret == -EACCES) {
          s->err.message = "forbidden by object lock";
        }
        return;
      }
    }

    if (multipart_delete) {
      if (state_loaded < 0) {
        op_ret = -ERR_NOT_SLO_MANIFEST;
        return;
      }

      bufferlist slo_attr;
      if (!s->object->get_attr(RGW_ATTR_SLO_MANIFEST, slo_attr)) {
        op_ret = -ERR_NOT_SLO_MANIFEST;
        return;
      }

      op_ret = handle_slo_manifest(slo_attr, y);
      if (op_ret < 0) {
        ldpp_dout(this, 0)
          << "ERROR: failed to handle slo manifest ret=" << op_ret << dendl;
      }

      return;
    }
  }

  // make reservation for notification if needed
  const auto versioned_object = bucket->versioning_enabled();
  const auto event_type = versioned_object && s->object_key.instance.empty() ?
    rgw::notify::ObjectRemovedDeleteMarkerCreated :
    rgw::notify::ObjectRemovedDelete;

  std::unique_ptr<rgw::sal::Notification> legacy_notification;

#ifdef WITH_RADOSGW_RADOS
  if (delete_session) {
    auto& reservation = native_delete->notification.emplace(
      *this, s->penv.salad_rados->get(), *s,
      rados_bucket_for(*s), s->bucket_attrs, s->object_key,
      delete_session->attrs(), y);
    const std::array event_types {event_type};
    op_ret = rgw::notify::publish_reserve(
      this, event_types, reservation, nullptr);
  }

  if (!delete_session)
#endif
  {
    legacy_notification = driver->get_notification(
      s->object.get(), s->src_object.get(), s, event_type, y);
    op_ret = legacy_notification->publish_reserve(this);
  }

  if (op_ret < 0) {
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (!delete_session)
#endif
  {
    s->object->set_atomic(true);
  }

  bool ver_restored = false;
#ifdef WITH_RADOSGW_RADOS
  if (!delete_session)
#endif
  {
    op_ret = s->object->swift_versioning_restore(
      s->owner, s->user->get_id(), ver_restored, this, y);
  }
  if (op_ret < 0) {
    return;
  }

  if (!ver_restored) {
    uint64_t epoch = 0;

    /* Swift's versioning mechanism hasn't found any previous version of
     * the object that could be restored. This means we should proceed
     * with the regular delete path. */
    op_ret = get_system_versioning_params(s, &epoch, &version_id);
    if (op_ret < 0) {
      return;
    }

#ifdef WITH_RADOSGW_RADOS
    if (delete_session) {
      const auto request = salad_integration::rados_object_delete_request {
        .bucket_owner = s->bucket_owner.id,
        .object_owner = s->owner,
        .versioning_status = bucket->versioning_status(),
        .null_version = null_verid,
        .unmodified_since = unmod_since,
        .last_modified_match = last_mod_time_match,
        .size_match = size_match,
        .etag_match = if_match
      };

      if ("swift" == s->dialect) {
        ldpp_dout(this, 20) << "SALad Swift DELETE native: " << s->object_key << dendl;
      }
      auto outcome = std::move(*delete_session).erase(*this, request, y);

      if (!outcome) {
        op_ret = salad::rgw::report_mutation_failure(*this, "DeleteObject", outcome.error());
      }

      if (outcome) {
        op_ret = 0;
        delete_committed = true;
        delete_marker = outcome->delete_marker;
        version_id = std::move(outcome->version_id);

        salad::rgw::report_deferred_effect_failure(
            *this, "DeleteObject", outcome->post_commit_error);
      }
    }
#endif

#ifdef WITH_RADOSGW_RADOS
    if (!delete_session)
#endif
    {
      std::unique_ptr<rgw::sal::Object::DeleteOp> del_op =
        s->object->get_delete_op();
      del_op->params.obj_owner = s->owner;
      del_op->params.bucket_owner = s->bucket_owner.id;
      del_op->params.versioning_status =
          s->bucket->get_info().versioning_status();
      del_op->params.unmod_since = unmod_since;
      del_op->params.last_mod_time_match = last_mod_time_match;
      del_op->params.high_precision_time = s->system_request;
      del_op->params.olh_epoch = epoch;
      del_op->params.marker_version_id = version_id;
      del_op->params.null_verid = null_verid;
      del_op->params.size_match = size_match;
      del_op->params.if_match = if_match;

      if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST")) {
        s->object->set_cache_request();
      }

      op_ret = del_op->delete_obj(this, y, rgw::sal::FLAG_LOG_OP);
      if (op_ret >= 0) {
        delete_marker = del_op->result.delete_marker;
        version_id = del_op->result.version_id;
      }
    }

    /* Check whether the object has expired. Swift API documentation
     * stands that we should return 404 Not Found in such case. */
    if (need_object_expiration() &&
#ifdef WITH_RADOSGW_RADOS
        (delete_session
          ? native_expiration && *native_expiration <= ceph_clock_now()
          : s->object->is_expired())) {
#else
        s->object->is_expired()) {
#endif
      op_ret = -ENOENT;
      return;
    }
  }

  if (op_ret == 0) {
    auto *const logging_object = native_target ? nullptr : s->object.get();
    if (auto ret = rgw::bucketlogging::log_record(
          driver, rgw::bucketlogging::LoggingType::Journal, logging_object, s,
          canonical_name(), etag, obj_size, this, y, false, false, false);
        ret < 0) {
      // don't reply with an error in case of failed delete logging
      ldpp_dout(this, 5)
        << "WARNING: DELETE operation ignores bucket logging failure: "
        << ret << dendl;
    }
  }

  if (-ECANCELED == op_ret ||
      (-ERR_PRECONDITION_FAILED == op_ret && no_precondition_error)) {
    op_ret = 0;
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, obj_size);
  rgw::op_counters::tinc(counters, l_rgw_op_del_obj_lat, s->time_elapsed());

  if (op_ret < 0) {
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (delete_session && !delete_committed) {
    return;
  }
#endif

  // send request to notification manager
  int ret = 0;

#ifdef WITH_RADOSGW_RADOS
  if (delete_session) {
    ret = rgw::notify::publish_commit(
      nullptr, obj_size, ceph::real_clock::now(), etag, version_id,
      *native_delete->notification, this);
  }

  if (!delete_session)
#endif
  {
    ret = legacy_notification->publish_commit(
      this, obj_size, ceph::real_clock::now(), etag, version_id);
  }

  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: "
                       << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }
}

static bool copy_dest_requests_encryption(req_state* s)
{
  for (const auto& attr : {"x-amz-server-side-encryption-customer-algorithm",
                            "x-amz-server-side-encryption"}) {
    if (s->info.crypt_attribute_map.count(attr)) {
      return true;
    }
  }
  /*
   * rgw_crypt_default_encryption_key produces an RGW-AUTO encrypt
   * filter without any explicit SSE header (bucket-level encryption
   * already synthesizes the header upstream and is covered above).
   */
  if (!s->cct->_conf->rgw_crypt_default_encryption_key.empty()) {
    return true;
  }
  return false;
}

class RGWCopyObjDPF : public RGWRecompressDPF {
  req_state* s;
  const rgw_bucket& source_bucket;
  std::string normalized_dest_compression;
  std::map<std::string, std::string>& crypt_http_responses;
#ifdef WITH_RADOSGW_RADOS
  salad_integration::rados_object_copy_session* native_copy = nullptr;
#endif

protected:
  int get_decrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        const rgw::sal::Attrs& src_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    // copy: rgw_s3_prepare_decrypt takes non-const attrs
    auto mutable_attrs = src_attrs;
    const rgw_crypt_src_identity source_identity {
      source_bucket.marker, source_bucket.name, s->src_object_key.name
    };
    return rgw_s3_prepare_decrypt(s, y, mutable_attrs, crypt,
                                  nullptr, true /* copy_source */, 0,
                                  &source_identity);
  }

  int get_encrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        rgw::sal::Attrs& dest_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    // strip all old crypt attrs — CopyObj may change key/mode
    auto it = dest_attrs.lower_bound(RGW_ATTR_CRYPT_PREFIX);
    while (it != dest_attrs.end() &&
           it->first.compare(0, sizeof(RGW_ATTR_CRYPT_PREFIX) - 1,
                             RGW_ATTR_CRYPT_PREFIX) == 0) {
      it = dest_attrs.erase(it);
    }
    std::unique_ptr<BlockCrypt> block_crypt;
    int ret = rgw_s3_prepare_encrypt(s, y, dest_attrs, &block_crypt,
                                     crypt_http_responses);
    if (ret < 0) return ret;
    *crypt = std::move(block_crypt);
    return 0;
  }

  const std::string& get_dest_compression() override {
    return normalized_dest_compression;
  }

  bool supports_compress_encrypted() override {
    return s->penv.site->get_zonegroup().supports(
        rgw::zone_features::compress_encrypted);
  }

  // stable codec for multipart copies
  CompressorRef create_compressor(const std::string& type) override {
    return get_compressor_plugin(s, type);
  }

  void mark_compressed() override {
#ifdef WITH_RADOSGW_RADOS
    if (native_copy) {
      native_copy->set_compressed();
      return;
    }
#endif
    s->object->set_compressed();
  }

  void on_obj_size_changed(uint64_t new_size) override {
    // The base updates the shared logical size; compatibility objects also
    // expose it to their request hooks.
    if (s->src_object) {
      s->src_object->set_obj_size(new_size);
    }
    if (s->resolved_source_object) {
      s->resolved_source_object->size = new_size;
    }
  }

  bool dest_requests_encryption() const {
    return copy_dest_requests_encryption(s);
  }

public:
#ifdef WITH_RADOSGW_RADOS
  void bind_native_copy(
    salad_integration::rados_object_copy_session& session) noexcept
  {
    native_copy = &session;
  }
#endif
  RGWCopyObjDPF(req_state* s_,
                const rgw_bucket& source_bucket,
                uint64_t& obj_size,
                const rgw::sal::Attrs& src_attrs,
                const std::string& dest_compression,
                std::map<std::string, std::string>& crypt_http_responses_)
    : RGWRecompressDPF(s_->cct, obj_size, src_attrs),
      s(s_),
      source_bucket(source_bucket),
      normalized_dest_compression(dest_compression),
      crypt_http_responses(crypt_http_responses_)
  {}

  bool need_copy_data() override {
    // source is encrypted
    if (src_attrs.count(RGW_ATTR_CRYPT_MODE)) return true;

    // destination encryption requires slow path
    if (dest_requests_encryption()) return true;

    // compression change: preserve fast path for same-codec copies
    bool src_compressed = false;
    RGWCompressionInfo cs_info;
    if (rgw_compression_info_from_attrset(src_attrs, src_compressed,
                                          cs_info) < 0) {
      return true;
    }
    return !rgw_compression_matches(cs_info.compression_type, normalized_dest_compression);
  }
};

bool RGWCopyObj::parse_copy_location(const std::string_view& url_src,
				     string& bucket_name,
				     rgw_obj_key& key,
                                     req_state* s)
{
  std::string_view name_str;
  std::string_view params_str;

  // search for ? before url-decoding so we don't accidentally match %3F
  size_t pos = url_src.find('?');
  if (pos == string::npos) {
    name_str = url_src;
  } else {
    name_str = url_src.substr(0, pos);
    params_str = url_src.substr(pos + 1);
  }

  if (name_str.empty()) {
    return false;
  }
  if (name_str[0] == '/') // trim leading slash
    name_str.remove_prefix(1);

  std::string dec_src = url_decode(name_str);

  pos = dec_src.find('/');
  if (pos == string::npos)
    return false;

  bucket_name = dec_src.substr(0, pos);
  key.name = dec_src.substr(pos + 1);

  if (key.name.empty()) {
    return false;
  }

  if (! params_str.empty()) {
    RGWHTTPArgs args;
    args.set(std::string(params_str));
    args.parse(s);

    key.instance = args.get("versionId", NULL);
  }

  return true;
}

int RGWCopyObj::init_processing(optional_yield y)
{
  op_ret = RGWOp::init_processing(y);
  if (op_ret < 0) {
    return op_ret;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return op_ret;

  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    return op_ret;
  }

#ifdef WITH_RADOSGW_RADOS
  if (!native_source && !src_bucket && s->penv.salad_rados &&
      salad_api::route_enabled(*this, salad_api::request_route::copy_object)) {
    auto resolved = salad_integration::resolve_rados_request_resources(
      *this, s->penv.salad_rados->get(),
      rgw_bucket(s->src_tenant_name, s->src_bucket_name), y);
    if (!resolved) {
      return -ENOENT == resolved.error()
        ? -ERR_NO_SUCH_BUCKET : resolved.error();
    }
    retain_native_source(s->penv.salad_rados->get(), std::move(*resolved));
  }
  if (!native_source)
#endif
  {
    if (!src_bucket) {
      op_ret = driver->load_bucket(this, rgw_bucket(s->src_tenant_name,
                                                   s->src_bucket_name),
                                  &src_bucket, y);
      if (op_ret < 0) {
        if (op_ret == -ENOENT) {
          op_ret = -ERR_NO_SUCH_BUCKET;
        }
        return op_ret;
      }
    }
  }
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && !s->bucket) {
    const auto features = object_copy_route_features_for(
      *s, s->local_source && source_zone.empty(), copy_if_newer);
    if (dest_if_match || dest_if_nomatch || !native_source || !salad_integration::supports_rados_object_copy(
          s->penv.salad_rados->get(), features, source_bucket_info(),
          *s->salad_native_bucket)) {
      salad_integration::bind_compatibility_bucket(*driver, *s);
    }
  }
  if (s->bucket) {
    salad_integration::bind_compatibility_object(*driver, *s);
  }
  if (native_source && (!s->salad_native_bucket || s->bucket)) {
    auto& resources = native_source->resources();
    src_bucket = driver->get_bucket(resources.bucket);
    src_bucket->get_modification_time() = resources.bucket_mtime;
    src_bucket->get_attrs() = std::move(resources.bucket_attrs);
    native_source.reset();
  }
#endif
  if (src_bucket) {
    if (!s->src_object) {
      s->src_object = src_bucket->get_object(s->src_object_key);
    }
    s->src_object->set_bucket(src_bucket.get());
  }
  return 0;
}

RGWBucketInfo& RGWCopyObj::source_bucket_info()
{
#ifdef WITH_RADOSGW_RADOS
  if (native_source) {
    return native_source->resources().bucket;
  }
#endif
  return src_bucket->get_info();
}

rgw::sal::Attrs& RGWCopyObj::source_bucket_attrs()
{
#ifdef WITH_RADOSGW_RADOS
  if (native_source) {
    return native_source->resources().bucket_attrs;
  }
#endif
  return src_bucket->get_attrs();
}

const rgw::sal::Attrs& RGWCopyObj::source_attrs() const
{
#ifdef WITH_RADOSGW_RADOS
  if (native_source) {
    return native_source->observation().attrs;
  }
#endif
  return s->src_object->get_attrs();
}

int RGWCopyObj::verify_permission(optional_yield y)
{
  RGWAccessControlPolicy src_acl;
  boost::optional<Policy> src_policy;

  /* get buckets info (source and dest) */
  if (s->local_source &&  source_zone.empty()) {
    rgw_placement_rule src_placement;

    /* check source object permissions */
#ifdef WITH_RADOSGW_RADOS
    if (native_source) {
      op_ret = read_obj_policy(
        this, driver, s, *native_source, s->src_object_key.name, src_acl, src_policy, y);
      if (op_ret < 0) {
        return op_ret;
      }
      if (const auto storage = source_attrs().find(RGW_ATTR_STORAGE_CLASS);
          std::end(source_attrs()) != storage) {
        src_placement.storage_class = storage->second.to_str();
      }
    } else
#endif
    {
      s->src_object->set_atomic(true);
      s->src_object->set_prefetch_data();
      op_ret = read_obj_policy(this, driver, s, src_bucket->get_info(),
                               src_bucket->get_attrs(), src_acl,
                               &src_placement.storage_class, src_policy,
                               src_bucket.get(), s->src_object.get(), y, true);
    }
    if (op_ret < 0) {
      return op_ret;
    }

    /* follow up on previous checks that required reading source object head */
    if (need_to_check_storage_class) {
      src_placement.inherit_from(source_bucket_info().placement_rule);

      op_ret  = check_storage_class(src_placement);
      if (op_ret < 0) {
        return op_ret;
      }
    }

    RGWAccessControlPolicy src_bucket_acl;
    op_ret = salad::rgw::read_acl(
      *this, source_bucket_attrs(), source_bucket_info().owner, src_bucket_acl);
    if (op_ret < 0) {
      return op_ret;
    }

    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(
      src_policy, s->iam_identity_policies, s->session_policies);
    if (has_s3_existing_tag || has_s3_resource_tag)
      salad::rgw::add_iam_tags(*s, s->tagset, s->env, source_attrs(), has_s3_existing_tag, has_s3_resource_tag);

    const auto action = s->src_object_key.instance.empty() ?
        rgw::IAM::s3GetObject :
        rgw::IAM::s3GetObjectVersion;

    const auto& source_key =
#ifdef WITH_RADOSGW_RADOS
      native_source ? native_source->observation().object.key :
#endif
      s->src_object->get_key();
    if (!verify_bucket_permission(this, s, ARN(rgw_obj {source_bucket_info().bucket, source_key}),
                                  s->user_acl, src_bucket_acl,
                                  src_policy, s->iam_identity_policies,
                                  s->session_policies, action)) {
      return -EACCES;
    }

    rgw_iam_remove_objtags(s, source_attrs(), has_s3_existing_tag, has_s3_resource_tag);
  }

  if (s->object) {
    s->object->set_atomic(true);
  }

  auto& destination_attrs = s->bucket
    ? s->bucket->get_attrs() : s->bucket_attrs;
  const ARN destination_arn {rgw_obj {s->get_bucket_info()->bucket, s->object_key}};

  boost::optional<Policy> compatibility_policy;
  if (s->bucket) {
    auto& destination = s->bucket->get_info();
    RGWAccessControlPolicy destination_acl;
    op_ret = read_bucket_policy(this, s, destination,
                               destination_attrs, destination_acl, destination.bucket);
    if (op_ret < 0) {
      return op_ret;
    }
    compatibility_policy = get_iam_policy_from_attr(s->cct, destination_attrs, s->bucket_tenant);
  }
  // Native preparation already decoded this retained bucket snapshot:
  const auto& destination_policy = s->bucket ? compatibility_policy : s->iam_policy;

  //Add destination bucket tags for authorization
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(
    destination_policy, s->iam_identity_policies, s->session_policies);
  if (has_s3_resource_tag)
    salad::rgw::add_iam_tags(*s, s->tagset, s->env, destination_attrs, false, true);

  rgw_add_to_iam_environment(s->env, "s3:x-amz-copy-source", copy_source);
  if (md_directive)
    rgw_add_to_iam_environment(s->env, "s3:x-amz-metadata-directive",
                               *md_directive);

  /*
   * The destination object is tagged whether the tag-set is replaced (from the
   * request) or copied (from the source), so both paths must authorize object
   * tagging and expose the tags to policy conditions. For a copied tag-set the
   * source is read here to learn whether the destination will carry tags.
   */
  if (!obj_tags && copy_source_tags &&
      s->local_source && source_zone.empty()) {
    if (s->src_object) {
      op_ret = s->src_object->get_obj_attrs(y, this);
    }
    if (op_ret < 0) {
      return op_ret;
    }
    const auto& src_attrs = source_attrs();
    auto titer = src_attrs.find(RGW_ATTR_TAGS);
    if (titer != src_attrs.end()) {
      RGWObjTags tagset;
      try {
        auto bliter = titer->second.cbegin();
        tagset.decode(bliter);
      } catch (buffer::error& err) {
        ldpp_dout(s, 0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
        return -EIO;
      }
      obj_tags = std::move(tagset);
    }
  }

  if (obj_tags) {
    salad::rgw::add_request_tags(*s, *obj_tags);
  }

  if (!verify_bucket_permission(this, s, destination_arn,
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  // writing or clearing object tags requires the tagging permission too
  if (obj_tags &&
      !verify_bucket_permission(this, s, destination_arn,
                                rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }

  op_ret = init_dest_policy();
  if (op_ret < 0) {
    return op_ret;
  }

  return 0;
}


int RGWCopyObj::init_common()
{
  if (if_mod) {
    if (parse_time(if_mod, &mod_time) < 0) {
      op_ret = -EINVAL;
      return op_ret;
    }
    mod_ptr = &mod_time;
  }

  if (if_unmod) {
    if (parse_time(if_unmod, &unmod_time) < 0) {
      op_ret = -EINVAL;
      return op_ret;
    }
    unmod_ptr = &unmod_time;
  }

  bufferlist aclbl;
  dest_policy.encode(aclbl);
  emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

  if ("s3" == s->dialect) {
    rgw::s3::retain_user_metadata(s->info.x_meta_map);
  }
  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return op_ret;
  }
  populate_with_generic_attrs(s, attrs);

  if (obj_tags) {
    obj_tags->encode(attrs[RGW_ATTR_TAGS]);
  }

  return 0;
}

static void copy_obj_progress_cb(off_t ofs, void *param)
{
  RGWCopyObj *op = static_cast<RGWCopyObj *>(param);
  op->progress_cb(ofs);
}

void RGWCopyObj::progress_cb(off_t ofs)
{
  if (!s->cct->_conf->rgw_copy_obj_progress)
    return;

  if (ofs - last_ofs <
      static_cast<off_t>(s->cct->_conf->rgw_copy_obj_progress_every_bytes)) {
    return;
  }

  std::lock_guard<std::mutex> l(progress_tracker->mtx);
  progress_tracker->ofs_queue.push(ofs);
  progress_tracker->cv.notify_one();

  last_ofs = ofs;
}

void RGWCopyObj::progress_cb_handler()
{
  std::unique_lock<std::mutex> l(progress_tracker->mtx);
  while(!progress_tracker->done || !progress_tracker->ofs_queue.empty()) {
    progress_tracker->cv.wait(l, [&]() {
      return progress_tracker->done || !progress_tracker->ofs_queue.empty();
    });

    while (!progress_tracker->ofs_queue.empty()) {
      auto ofs = progress_tracker->ofs_queue.front();
      progress_tracker->ofs_queue.pop();
      l.unlock();
      send_partial_response(ofs);
      l.lock();
    }
  }
}

void RGWCopyObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWCopyObj::execute(optional_yield y)
{
  if (init_common() < 0)
    return;

  // expose the resolved destination tags to the notification event payload
  if (obj_tags) {
    s->tagset = *obj_tags;
  }

#ifdef WITH_RADOSGW_RADOS
  const bool native_target = s->salad_native_bucket && !s->bucket;
  const auto& native_rados = s->penv.salad_rados;
  auto destination = s->object_key;
  jspan_context copy_trace {false, false};
  std::optional<rgw::notify::reservation_t> native_notification;

  if (native_target) {
    if (!version_id.empty()) {
      destination.instance = version_id;
    } else if (s->salad_native_bucket->versioning_enabled()) {
      salad_integration::generate_rados_object_instance(
        native_rados->get(), destination);
    }

    const auto& notification_attrs = rgw::sal::ATTRSMOD_REPLACE == attrs_mod
      ? attrs : source_attrs();
    auto& reservation = native_notification.emplace(
      *this, native_rados->get(), *s, *s->salad_native_bucket,
      s->bucket_attrs, destination, notification_attrs, y);
    const std::array events {rgw::notify::ObjectCreatedCopy};
    op_ret = rgw::notify::publish_reserve(
      this, events, reservation, obj_tags ? &*obj_tags : nullptr);
    s->resolved_object = rgw_resolved_object {.key = destination};
  } else
#endif
  {
    if (!version_id.empty()) {
      s->object->set_instance(version_id);
    } else if (s->bucket->versioning_enabled()) {
      s->object->gen_rand_obj_instance_name();
    }
    s->object->set_atomic(true);
  }

  std::unique_ptr<rgw::sal::Notification> res;
#ifdef WITH_RADOSGW_RADOS
  if (!native_target)
#endif
  {
    res = driver->get_notification(
      s->object.get(), s->src_object.get(), s,
      rgw::notify::ObjectCreatedCopy, y);
    op_ret = res->publish_reserve(this, obj_tags ? &*obj_tags : nullptr);
  }
  if (op_ret < 0) {
    return;
  }

  if (s->src_object) {
    s->src_object->set_atomic(true);
  }

  encode_delete_at_attr(delete_at, attrs);

  if (obj_retention) {
    bufferlist obj_retention_bl;
    obj_retention->encode(obj_retention_bl);
    emplace_attr(RGW_ATTR_OBJECT_RETENTION, std::move(obj_retention_bl));
  }
  if (obj_legal_hold) {
    bufferlist obj_legal_hold_bl;
    obj_legal_hold->encode(obj_legal_hold_bl);
    emplace_attr(RGW_ATTR_OBJECT_LEGAL_HOLD, std::move(obj_legal_hold_bl));
  }

  uint64_t obj_size = 0;
  uint64_t accounted_size = 0;
  {
    if (s->src_object) {
      op_ret = s->src_object->load_obj_state(this, s->yield, true);
      if (op_ret < 0) {
        return;
      }
    }
    obj_size =
#ifdef WITH_RADOSGW_RADOS
      native_source ? native_source->observation().size :
#endif
      s->src_object->get_size();
    accounted_size =
#ifdef WITH_RADOSGW_RADOS
      native_source ? native_source->observation().accounted_size :
#endif
      s->src_object->get_accounted_size();

    bool cloud_tiered = false;
#ifdef WITH_RADOSGW_RADOS
    if (native_source) {
      cloud_tiered = native_source->observation().cloud_tiered;
    } else
#endif
    if (const auto manifest = source_attrs().find(RGW_ATTR_MANIFEST);
        std::end(source_attrs()) != manifest) {
      RGWObjManifest m;
      try{
        decode(m, manifest->second);
        cloud_tiered = m.is_tier_type_s3();
      } catch (const buffer::end_of_buffer&) {
        // ignore empty manifest; it's not cloud-tiered
      } catch (const std::exception& e) {
        ldpp_dout(this, 1) << "WARNING: failed to decode object manifest for "
            << s->object_key << ": " << e.what() << dendl;
      }
    }


    if (cloud_tiered && 0 == obj_size) {
      op_ret = -ERR_INVALID_OBJECT_STATE;
      s->err.message = "This object was transitioned to cloud-s3";
      ldpp_dout(this, 4) << "Cannot copy cloud tiered object. Failing with "
                       << op_ret << dendl;
      return;
    }

    if (!s->system_request) { // no quota enforcement for system requests
      if (accounted_size > static_cast<size_t>(s->cct->_conf->rgw_max_put_size)) {
        op_ret = -ERR_TOO_LARGE;
        return;
      }
      // enforce quota against the destination bucket owner
      op_ret = check_object_write_quota(
        *this, *s, quota, accounted_size, y);

      if (op_ret < 0) {
        return;
      }
    }
  }

  bool high_precision_time = (s->system_request);

  /* Handle object versioning of Swift API. In case of copying to remote this
   * should fail gently (op_ret == 0) as the dst_obj will not exist here. */
  if (s->object) {
    op_ret = s->object->swift_versioning_copy(s->owner, s->user->get_id(),
                                             this, s->yield);
    if (op_ret < 0) {
      return;
    }
  }

  if (const auto source_etag = source_attrs().find(RGW_ATTR_ETAG);
      std::end(source_attrs()) != source_etag) {
    etag = source_etag->second.to_str();
  }
  const auto journal_size = s->local_source && source_zone.empty()
    ? accounted_size : obj_size;
  op_ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal,
      s->object.get(), s, canonical_name(), etag, journal_size, this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  if (!obj_tags && copy_source_tags && attrs_mod == rgw::sal::ATTRSMOD_REPLACE) {
    if (const auto tags = source_attrs().find(RGW_ATTR_TAGS);
        std::end(source_attrs()) != tags) {
      attrs[RGW_ATTR_TAGS] = tags->second;
    }
  }

  /*
   * Compute the normalized destination compression for CopyObject.
   * When the effective destination will be encrypted and the zonegroup
   * doesn't support compress_encrypted, force "none" to prevent
   * writing an incompatible compressed+encrypted layout.
   */
  const auto& raw_dest_compression =
      driver->get_compression_type(s->dest_placement);
  std::string dest_compression = raw_dest_compression;

  if (copy_dest_requests_encryption(s) &&
      !s->penv.site->get_zonegroup().supports(
          rgw::zone_features::compress_encrypted)) {
    dest_compression = "none";
  }

  RGWCopyObjDPF copy_obj_dpf(s, source_bucket_info().bucket, obj_size, source_attrs(),
                              dest_compression, crypt_http_responses);

#ifdef WITH_RADOSGW_RADOS
  if (native_target) {
    auto metadata = salad_integration::object_copy_metadata::copy;

    switch (attrs_mod) {
    default:
    case rgw::sal::ATTRSMOD_NONE:
      break;
    case rgw::sal::ATTRSMOD_REPLACE:
      metadata = salad_integration::object_copy_metadata::replace;
      break;
    case rgw::sal::ATTRSMOD_MERGE:
      metadata = salad_integration::object_copy_metadata::merge;
      break;
    }

    const auto conditions = salad_op::object_conditions_view {
      .if_match = salad_bridge::optional_string_view(
        if_match),
      .if_none_match =
        salad_bridge::optional_string_view(if_nomatch),
      .if_modified_since =
        salad_bridge::optional_object_time(mod_ptr),
      .if_unmodified_since =
        salad_bridge::optional_object_time(unmod_ptr)
    };
    const auto request =
      salad_integration::rados_object_copy_request {
        .source = *native_source,
        .destination_bucket = rados_bucket_for(*s),
        .destination_object = destination,
        .destination_owner = s->owner,
        .destination_placement = s->dest_placement,
        .destination_attrs = attrs,
        .source_conditions = conditions,
        .transform = copy_obj_dpf,
        .operation_tag = s->req_id,
        .trace = copy_trace,
        .metadata = metadata,
        .delete_at = delete_at ? *delete_at : ceph::real_time {},
        .olh_epoch = olh_epoch
      };
    auto copy_session = salad_integration::prepare_rados_object_copy(
      *this, request);

    if (!copy_session) {
      op_ret = copy_session.error();
      return;
    }

    copy_obj_dpf.bind_native_copy(*copy_session);
    auto outcome = std::move(*copy_session).execute(*this, y);

    if (!outcome) {
      op_ret = salad::rgw::report_mutation_failure(
        *this, "CopyObject", outcome.error());
    }

    if (outcome) {
      op_ret = 0;
      mtime = salad_bridge::convert_time(
        outcome->mtime);
      etag = std::move(outcome->etag);
      version_id = std::move(outcome->object.instance);
      obj_size = outcome->size;
      s->resolved_object->size = obj_size;
      s->resolved_object->mtime = mtime;
      if (!native_notification->topics.empty()) {
        rgw::notify::capture_object_attributes(*native_notification, attrs);
      }

      salad::rgw::report_deferred_effect_failure(
        *this, "CopyObject", outcome->post_commit_error);
    }
  } else
#endif
  {
    op_ret = s->src_object->copy_object(
      s->owner, s->user->get_id(), &s->info, source_zone,
      s->object.get(), s->bucket.get(), src_bucket.get(), s->dest_placement,
      &src_mtime, &mtime, mod_ptr, unmod_ptr, high_precision_time, if_match,
      if_nomatch, dest_if_match, dest_if_nomatch, attrs_mod, copy_if_newer, attrs, RGWObjCategory::Main,
      olh_epoch, delete_at, version_id.empty() ? nullptr : &version_id,
      &s->req_id, &etag, copy_obj_progress_cb, this, &copy_obj_dpf, this,
      s->yield);
    if (op_ret >= 0) {
      version_id = s->object->get_instance();
      // Cloning and transforming a local source preserve its logical size.
      if (s->local_source && source_zone.empty()) {
        obj_size = accounted_size;
      }
    }
  }

  if (op_ret == -ERR_NOT_MODIFIED && s->dialect == "s3" && !s->system_request) {
    op_ret = -ERR_PRECONDITION_FAILED;
  }

  int ret;
#ifdef WITH_RADOSGW_RADOS
  if (native_source) {
    ret = rgw::bucketlogging::log_record(
      driver, rgw::bucketlogging::LoggingType::Standard,
      source_bucket_info(), source_bucket_attrs(),
      native_source->observation().object.key, s, "REST.COPY.OBJECT_GET",
      etag, obj_size, this, y, true);
  } else
#endif
  {
    ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Standard, s->src_object.get(), s, "REST.COPY.OBJECT_GET", etag, obj_size, this, y, true, true, false);
  }
  if (ret < 0) {
    ldpp_dout(this, 5) << "WARNING: COPY operation ignores bucket logging failure of the GET part: " << ret << dendl;
  }
  if (op_ret < 0) {
    return;
  }

  // send request to notification manager
#ifdef WITH_RADOSGW_RADOS
  if (native_target) {
    ret = rgw::notify::publish_commit(
      nullptr, obj_size, mtime, etag, version_id, *native_notification, this);
  } else
#endif
  {
    ret = res->publish_commit(this, obj_size, mtime, etag, version_id);
  }
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_copy_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_copy_obj_b, obj_size);
  rgw::op_counters::tinc(counters, l_rgw_op_copy_obj_lat, s->time_elapsed());
}

int RGWPutBucketACLs::verify_permission(optional_yield y)
{
  salad::rgw::add_acl_conditions(*s);
  op_ret = rgw_iam_add_buckettags(this, s);
  return verify_bucket_permission(this, s, rgw::IAM::s3PutBucketAcl) ? 0 : -EACCES;
}

uint16_t RGWGetObjAttrs::recognize_attrs(const std::string& hdr, uint16_t deflt)
{
  auto attrs{deflt};
  auto sa = ceph::split(hdr, ",");
  for (auto& k : sa) {
    if (boost::iequals(k, "etag")) {
      attrs |= as_flag(ReqAttributes::Etag);
    }
    if (boost::iequals(k, "checksum")) {
      attrs |= as_flag(ReqAttributes::Checksum);
    }
    if (boost::iequals(k, "objectparts")) {
      attrs |= as_flag(ReqAttributes::ObjectParts);
    }
    if (boost::iequals(k, "objectsize")) {
      attrs |= as_flag(ReqAttributes::ObjectSize);
    }
    if (boost::iequals(k, "storageclass")) {
      attrs |= as_flag(ReqAttributes::StorageClass);
    }
  }
  return attrs;
} /* RGWGetObjAttrs::recognize_attrs */

// The owned page is forward-declared in rgw_op.h, so these definitions need
// the complete SALAD type here:
RGWGetObjAttrs::RGWGetObjAttrs()
{
  RGWGetObj::get_data = false; // it's extra false
}

RGWGetObjAttrs::~RGWGetObjAttrs() = default;

int RGWGetObjAttrs::verify_permission(optional_yield y)
{
  bool perm = false;
  auto [has_s3_existing_tag, has_s3_resource_tag] =
    rgw_check_policy_condition(this, s);

  if (!s->object_key.empty()) {

    auto iam_action1 = s->object_key.instance.empty() ?
      rgw::IAM::s3GetObject :
      rgw::IAM::s3GetObjectVersion;

    auto iam_action2 = s->object_key.instance.empty() ?
      rgw::IAM::s3GetObjectAttributes :
      rgw::IAM::s3GetObjectVersionAttributes;

    if ((has_s3_existing_tag || has_s3_resource_tag) &&
        !has_salad_metadata_result()) {
      std::ignore = rgw_iam_add_objtags(
        this, s, has_s3_existing_tag, has_s3_resource_tag);
    }

    perm = (verify_object_permission(this, s, iam_action1) &&
	    verify_object_permission(this, s, iam_action2));
  }

  if (! perm) {
    return -EACCES;
  }

  return 0;
}

void RGWGetObjAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetObjAttrs::execute(optional_yield y)
{
  RGWGetObj::execute(y);

#ifdef WITH_RADOSGW_RADOS
  if (op_ret < 0 || !has_salad_metadata() ||
      !(requested_attributes & as_flag(ReqAttributes::ObjectParts)) ||
      !multipart_parts_count || *multipart_parts_count <= 0) {
    return;
  }

  if (!salad_read_session) {
    op_ret = -EIO;

    return;
  }

  if (max_parts.value_or(1000) < 0 || marker.value_or(0) < 0) {
    op_ret = -ERR_INVALID_PART;

    return;
  }

  auto page = std::make_unique<salad_op::multipart_part_page>();
  const auto populated = salad_read_session->parts(*this,
    static_cast<std::uint32_t>(max_parts.value_or(1000)),
    static_cast<std::uint32_t>(marker.value_or(0)), *page, y);

  if (!populated) {
    op_ret = rgw::salad::attachment::s3::object_read_error(populated.error());

    return;
  }

  if (static_cast<std::uint32_t>(*multipart_parts_count) != *populated) {
    op_ret = -EIO;

    return;
  }

  multipart_parts_count = static_cast<int>(*populated);
  salad_object_parts = std::move(page);
#endif
} /* RGWGetObjAttrs::execute */

int RGWGetLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3GetLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

int RGWPutLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3PutLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

int RGWDeleteLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3PutLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

void RGWPutBucketACLs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWPutLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWPutBucketACLs::execute(optional_yield y)
{
  if (s->bucket_object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
    s->err.message = "Cannot set ACLs when ObjectOwnership is BucketOwnerEnforced.";
    op_ret = -ERR_ACLS_NOT_SUPPORTED;
    return;
  }

  const auto& existing_policy = s->bucket_acl;
  const ACLOwner& existing_owner = existing_policy.get_owner();

  op_ret = get_params(y);
  if (op_ret < 0) {
    if (op_ret == -ERANGE) {
      ldpp_dout(this, 4) << "The size of request xml data is larger than the max limitation, data size = "
                       << s->length << dendl;
      op_ret = -ERR_MALFORMED_XML;
      s->err.message = "The XML you provided was larger than the maximum " +
                       std::to_string(s->cct->_conf->rgw_max_put_param_size) +
                       " bytes allowed.";
    }
    return;
  }

  char* buf = data.c_str();
  ldpp_dout(this, 15) << "read len=" << data.length() << " data=" << (buf ? buf : "") << dendl;

  if (!s->canned_acl.empty() && data.length() > 0) {
    op_ret = -EINVAL;
    return;
  }

  RGWAccessControlPolicy new_policy;
  const auto header_policy = !s->canned_acl.empty() || s->has_acl_header;
  if (header_policy) {
    op_ret = get_policy_from_state(existing_owner, new_policy);
  }
  if (!header_policy) {
    op_ret = rgw::s3::parse_policy(this, y, driver, {data.c_str(), data.length()},
                                   new_policy, s->err.message);
  }
  if (op_ret < 0)
    return;

  op_ret = salad::rgw::validate_acl_update(*this, *s, existing_owner, new_policy);
  if (op_ret < 0) { return; }

  // Forward bucket ACL requests to the metadata master zone:
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                           &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(this, 15) << "Old AccessControlPolicy";
    rgw::s3::write_policy_xml(existing_policy, *_dout);
    *_dout << dendl;

    ldpp_dout(this, 15) << "New AccessControlPolicy:";
    rgw::s3::write_policy_xml(new_policy, *_dout);
    *_dout << dendl;
  }

  if (s->public_access_block.BlockPublicAcls &&
      new_policy.is_public(this)) {
    op_ret = -EACCES;
    return;
  }

  bufferlist bl;
  new_policy.encode(bl);

  auto attrs = s->bucket_attrs;
  attrs[RGW_ATTR_ACL] = std::move(bl);
  op_ret = s->bucket->merge_and_store_attrs(this, attrs, y);
  if (op_ret == -ECANCELED) {
    op_ret = 0; /* lost a race, but it's ok because acls are immutable */
  }
}

void RGWPutLC::execute(optional_yield y)
{
  if (const auto& current_index = s->bucket->get_info().layout.current_index;
      current_index.layout.type == rgw::BucketIndexType::Indexless) {
    s->err.message = "Indexless buckets do not support lifecycle policy";
    op_ret = -ERR_METHOD_NOT_ALLOWED;
    return;
  }

  bufferlist bl;

  RGWLifecycleConfiguration_S3 config(s->cct);
  RGWXMLParser parser;
  RGWLifecycleConfiguration_S3 new_config(s->cct);

  // amazon says that Content-MD5 is required for this op specifically, but MD5
  // is not a security primitive and FIPS mode makes it difficult to use. if the
  // client provides the header we'll try to verify its checksum, but the header
  // itself is no longer required
  std::optional<std::string> content_md5_bin;

  content_md5 = s->info.env->get("HTTP_CONTENT_MD5");
  if (content_md5 != nullptr) {
    try {
      content_md5_bin = rgw::from_base64(std::string_view(content_md5));
    } catch (...) {
      s->err.message = "Request header Content-MD5 contains character "
                       "that is not base64 encoded.";
      ldpp_dout(this, 5) << s->err.message << dendl;
      op_ret = -ERR_BAD_DIGEST;
      return;
    }
  }

  if (!parser.init()) {
    op_ret = -EINVAL;
    return;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  char* buf = data.c_str();
  ldpp_dout(this, 15) << "read len=" << data.length() << " data=" << (buf ? buf : "") << dendl;

  if (content_md5_bin) {
    MD5 data_hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    data_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    unsigned char data_hash_res[CEPH_CRYPTO_MD5_DIGESTSIZE];
    data_hash.Update(reinterpret_cast<const unsigned char*>(buf), data.length());
    data_hash.Final(data_hash_res);

    if (memcmp(data_hash_res, content_md5_bin->c_str(), CEPH_CRYPTO_MD5_DIGESTSIZE) != 0) {
      op_ret = -ERR_BAD_DIGEST;
      s->err.message = "The Content-MD5 you specified did not match what we received.";
      ldpp_dout(this, 5) << s->err.message
                       << " Specified content md5: " << content_md5
                       << ", calculated content md5: " << data_hash_res
                       << dendl;
      return;
    }
  }

  if (!parser.parse(buf, data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("LifecycleConfiguration", config, &parser);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "Bad lifecycle configuration: " << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  op_ret = config.rebuild(new_config);
  if (op_ret < 0)
    return;

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    XMLFormatter xf;
    new_config.dump_xml(&xf);
    stringstream ss;
    xf.flush(ss);
    ldpp_dout(this, 15) << "New LifecycleConfiguration:" << ss.str() << dendl;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = driver->get_rgwlc()->set_bucket_config(this, y, s->bucket.get(),
                                                  s->bucket_attrs, &new_config);
  if (op_ret < 0) {
    return;
  }
  return;
}

void RGWDeleteLC::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // remove RGW_ATTR_LC and remove the bucket from the 'lc list'
  constexpr bool update_attrs = true;
  op_ret = driver->get_rgwlc()->remove_bucket_config(this, y, s->bucket.get(),
                                                     update_attrs);
  if (op_ret < 0) {
    return;
  }
  return;
}

int RGWGetCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

void RGWGetCORS::execute(optional_yield y)
{
  op_ret = read_bucket_cors();
  if (op_ret < 0)
    return ;

  if (!cors_exist) {
    ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket" << dendl;
    op_ret = -ERR_NO_CORS_FOUND;
    return;
  }
}

int RGWPutCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

void RGWPutCORS::execute(optional_yield y)
{
  rgw_raw_obj obj;

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      rgw::sal::Attrs attrs(s->bucket_attrs);
      attrs[RGW_ATTR_CORS] = cors_bl;
      return s->bucket->merge_and_store_attrs(this, attrs, s->yield);
    }, y);
}

int RGWDeleteCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // No separate delete permission
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

void RGWDeleteCORS::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      op_ret = read_bucket_cors();
      if (op_ret < 0)
	return op_ret;

      if (!cors_exist) {
	ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket" << dendl;
	op_ret = -ENOENT;
	return op_ret;
      }

      rgw::sal::Attrs& attrs = s->bucket->get_attrs();
      attrs.erase(RGW_ATTR_CORS);
      op_ret = s->bucket->put_info(this, false, real_time(), s->yield);
      if (op_ret < 0) {
	ldpp_dout(this, 0) << "RGWLC::RGWDeleteCORS() failed to set attrs on bucket=" << s->bucket->get_name()
			 << " returned err=" << op_ret << dendl;
      }
      return op_ret;
    }, y);
}

void RGWOptionsCORS::get_response_params(string& hdrs, string& exp_hdrs, unsigned *max_age) {
  get_cors_response_headers(this, rule, req_hdrs, hdrs, exp_hdrs, max_age);
}

int RGWOptionsCORS::validate_cors_request(RGWCORSConfiguration *cc) {
  rule = cc->match_rule(origin, req_meth, req_hdrs);
  if (!rule) {
    ldpp_dout(this, 10) << "no CORS rule matching origin=" << origin
                        << " method=" << req_meth << dendl;
    return -ENOENT;
  }

  return 0;
}

int RGWOptionsCORS::validate_global_cors_request(RGWCORSRule *global_cors_rule) {
  ldpp_dout(this, 20) << "Validating request with global CORS" << dendl;
  rule = global_cors_rule;
  if (!rule || !rule->matches(origin, req_meth, req_hdrs)) {
    ldpp_dout(this, 10) << "no global CORS rule matching origin=" << origin
                        << " method=" << req_meth << dendl;
    return -ENOENT;
  }

  return 0;
}

void RGWOptionsCORS::execute(optional_yield y)
{
  op_ret = read_bucket_cors();
  read_global_cors();
  if (!cors_exist) {
      ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket nor globally" << dendl;
      return;
  }

  origin = s->info.env->get("HTTP_ORIGIN");
  if (!origin) {
    ldpp_dout(this, 0) << "Missing mandatory Origin header" << dendl;
    op_ret = -EINVAL;
    return;
  }
  req_meth = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_METHOD");
  if (!req_meth) {
    ldpp_dout(this, 0) << "Missing mandatory Access-control-request-method header" << dendl;
    op_ret = -EINVAL;
    return;
  }
  if (!cors_exist) {
    ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket" << dendl;
    op_ret = -ENOENT;
    return;
  }
  req_hdrs = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_HEADERS");
  op_ret = validate_cors_request(&bucket_cors);
  if ((op_ret < 0 || !rule) && optional_global_cors.has_value()) {
    op_ret = validate_global_cors_request(&(*optional_global_cors)) ;
  }
  if (op_ret < 0 || !rule) {
    origin = req_meth = NULL;
    return;
  }
}

int RGWGetRequestPayment::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketRequestPayment)) {
    return -EACCES;
  }

  return 0;
}

void RGWGetRequestPayment::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetRequestPayment::execute(optional_yield y)
{
  requester_pays = s->bucket->get_info().requester_pays;
}

int RGWSetRequestPayment::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketRequestPayment)) {
    return -EACCES;
  }

  return 0;
}

void RGWSetRequestPayment::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWSetRequestPayment::execute(optional_yield y)
{

  op_ret = get_params(y);
  if (op_ret < 0)
    return;
  
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  s->bucket->get_info().requester_pays = requester_pays;
  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
		     << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}

int RGWInitMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (s->bucket) {
    salad_integration::bind_compatibility_object(*driver, *s);
  }
  if (const auto ret = salad::rgw::add_multipart_destination_tags(
        *this, *s, has_s3_existing_tag, has_s3_resource_tag); ret < 0) {
    return ret;
  }

  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  if (!verify_bucket_permission(this, s,
                                ARN(rgw_obj(s->get_bucket_info()->bucket, s->object_key)),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}

void RGWInitMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWInitMultipart::execute(optional_yield y)
{
  multipart_trace = tracing::rgw::tracer.start_trace(tracing::rgw::MULTIPART, s->trace_enabled);
  bufferlist aclbl, tracebl;

  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  if (s->object_key.empty())
    return;

  bool use_native_multipart = false;
#ifdef WITH_RADOSGW_RADOS
  use_native_multipart = s->salad_native_bucket && !s->bucket;
  if (use_native_multipart &&
      !salad_integration::supports_multipart_initiation_route(
        multipart_route_features_for(*s), uses_vault_managed_bucket_key(*s))) {
    salad_integration::bind_compatibility_bucket(*driver, *s);
    salad_integration::bind_compatibility_object(*driver, *s);
    use_native_multipart = false;
  }
#endif

  if (multipart_trace) {
    tracing::encode(multipart_trace->GetContext(), tracebl);
    attrs[RGW_ATTR_TRACE] = tracebl;
  }

  policy.encode(aclbl);
  attrs[RGW_ATTR_ACL] = aclbl;

  populate_with_generic_attrs(s, attrs);

  /* select encryption mode */
  op_ret = prepare_encryption(attrs);
  if (op_ret != 0)
    return;

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return;
  }

  encode_obj_tags_attr(obj_tags, attrs);
  rgw_cond_decode_objtags(s, attrs);

  auto initiator = salad::rgw::multipart_initiator_for(
    *s->auth.identity, s->user.get());

#ifdef WITH_RADOSGW_RADOS
  if (use_native_multipart) {
    jspan_context write_trace {false, false};
    auto initiated = salad_integration::initiate_rados_multipart(
      *this, s->penv.salad_rados->get(),
      salad_integration::rados_multipart_init_request {
        .bucket = rados_bucket_for(*s),
        .object = s->object_key,
        .owner = s->owner,
        .actor = initiator,
        .placement = s->dest_placement,
        .attrs = attrs,
        .retention = obj_retention,
        .legal_hold = obj_legal_hold,
        .trace = write_trace,
        .checksum = cksum_algo,
        .checksum_flags = cksum_flags
      },
      y);

    if (!initiated) {
      op_ret = salad::rgw::report_mutation_failure(
        *this, "multipart initiation", initiated.error());
      return;
    }

    op_ret = 0;
    mtime = salad_bridge::convert_time(initiated->mtime);
    upload_id = std::move(initiated->upload_id);
    salad::rgw::report_deferred_effect_failure(
      *this, "multipart initiation", initiated->post_commit_error);
  }
#endif

  if (!use_native_multipart) {
    auto upload = s->bucket->get_multipart_upload(
      s->object->get_name(), upload_id);

    upload->obj_legal_hold = obj_legal_hold;
    upload->obj_retention = obj_retention;
    upload->initiator = std::move(initiator);
    upload->cksum_type = cksum_algo;
    /* cksum_flags have been validated against algorithm, so, e.g., if
     * FLAG_COMPOSITE is set, the algorithm can be used with a composite/
     * digest checksum (e.g., it's not CRC64NVME) */
    upload->cksum_flags = cksum_flags;

    op_ret = upload->init(
      this, s->yield, s->owner, s->dest_placement, attrs);

    if (0 == op_ret) {
      upload_id = upload->get_upload_id();
      mtime = upload->get_mtime();
    }
  }

  s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, upload_id);
  multipart_trace->UpdateName(tracing::rgw::MULTIPART + upload_id);

} /* RGWInitMultipart::execute() */

int RGWCompleteMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
#ifdef WITH_RADOSGW_RADOS
  if (!y) {
    salad_integration::bind_compatibility_bucket(*driver, *s);
  }
#endif
  if (s->bucket) {
    salad_integration::bind_compatibility_object(*driver, *s);
  }
  if (const auto ret = salad::rgw::add_multipart_destination_tags(
        *this, *s, has_s3_existing_tag, has_s3_resource_tag); ret < 0) {
    return ret;
  }

  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  if (!verify_bucket_permission(this, s,
                                ARN(rgw_obj(s->get_bucket_info()->bucket, s->object_key)),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}

void RGWCompleteMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

static inline int
try_sum_part_cksums(const DoutPrefixProvider *dpp,
		    CephContext *cct,
		    rgw::sal::MultipartUpload* upload,
		    RGWMultiCompleteUpload* parts,
		    std::optional<rgw::cksum::Cksum>& out_cksum,
		    std::optional<std::string>& armored_cksum,
		    optional_yield y)
{
  /* 1. need checksum-algorithm header (if invalid, fail)
     2. conditional on have-checksum,
     3. need digest for supplied algo
     4. iterate over parts, confirm each has same algo, if not, fail
     5. for each part-checksum, accumlate bytes into new checksum
     6. return armored and append "-<nparts>"
     7. verify -- if invalid, fail */

    /* rgw_sal.h says that list_parts is called for the side effect of loading
     * the parts of an upload into "cache"--the api is strange and truncated
     * flag suggests that it needs to be called multiple times to handle large
     * uploads--but does not explain how that affects the hidden cache;  I'm
     * assuming it turns over? */

  int op_ret = 0;
  bool truncated = false;
  int marker = 0;
  auto num_parts = int(parts->parts.size());

  rgw::cksum::Type& cksum_type = upload->cksum_type;
  uint16_t cksum_flags = upload->cksum_flags;

  int again_count{0};
 again:
  op_ret = upload->list_parts(dpp, cct, num_parts, marker,
			      &marker, &truncated, y);
  if (op_ret < 0) {
    return op_ret;
  }

  if (truncated) {

    ldpp_dout_fmt(dpp, 20,
		  "WARNING: {} upload->list_parts {} {} truncated, "
		  "again_count={}!",
		  __func__, num_parts, marker, again_count);

    truncated = false;
    ++again_count;
    goto again;
  }

  if (cksum_type == rgw::cksum::Type::none) [[unlikely]] {
    /* ordinary, no-checksum case */
    return 0;
  }

  auto cksum_combiner = rgw::cksum::CombinerFactory(cksum_type, cksum_flags);

  /* returns the parts (currently?) in cache */
  auto parts_ix{0};
  auto& parts_map = upload->get_parts();
  for (auto& part : parts_map) {
    ++parts_ix;
    auto& part_cksum = part.second->get_cksum();

    if (! part_cksum) {
      ldpp_dout_fmt(dpp, 0,
		    "ERROR: multipart part checksum not present (ix=={})",
		    parts_ix);
      op_ret = -ERR_INVALID_REQUEST;
      return op_ret;
    }

    ldpp_dout_fmt(dpp, 16,
		  "INFO: {} iterate part: {} {} {}",
		  __func__, parts_ix, part_cksum->type_string(),
		  part_cksum->to_armor());

    if ((part_cksum->type != cksum_type)) {
      /* if parts have inconsistent checksum, fail now */

      ldpp_dout_fmt(dpp, 14,
		    "ERROR: multipart part checksum type mismatch\n\tcomplete "
		    "multipart header={} part={}",
		    to_string(part_cksum->type), to_string(cksum_type));

      op_ret = -ERR_INVALID_REQUEST;
      return op_ret;
    }

    /* the checksum of the final object is a checksum (of the same type,
     * presumably) of the concatenated checksum bytes of the parts, plus
     * "-<num-parts>.  See
     * https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html#large-object-checksums
     */
    cksum_combiner->append(*part_cksum, part.second->get_size());

  } /* all-parts */

  /* we cannot verify this checksum, only compute it */
  out_cksum = cksum_combiner->final();

  armored_cksum = [&]() -> std::string {
    std::string armor = out_cksum->to_armor();
    if (out_cksum->composite()) {
      armor += fmt::format("-{}", num_parts);
    }
    return armor;
  }();

  ldpp_dout_fmt(dpp, 16,
		"INFO: {} combined checksum {} {}",
		__func__,
		out_cksum->type_string(),
		out_cksum->to_armor(),
		*armored_cksum);

  return op_ret;
} /* try_sum_part_chksums */

void RGWCompleteMultipart::execute(optional_yield y)
{
  RGWMultiCompleteUpload* parts;
  RGWMultiXMLParser parser;
  std::unique_ptr<rgw::sal::MultipartUpload> upload;
  off_t ofs = 0;
  uint64_t olh_epoch = 0;

  op_ret = get_params(y);
  if (op_ret < 0)
    return;
  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    return;
  }

  if (!data.length()) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  if (!parser.init()) {
    op_ret = -EIO;
    return;
  }

  if (!parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  parts = static_cast<RGWMultiCompleteUpload *>(parser.find_first("CompleteMultipartUpload"));
  if (!parts || parts->parts.empty()) {
    // CompletedMultipartUpload is incorrect but some versions of some libraries use it, see PR #41700
    parts = static_cast<RGWMultiCompleteUpload *>(parser.find_first("CompletedMultipartUpload"));
  }

  if (!parts || parts->parts.empty()) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  if ((int)parts->parts.size() >
      s->cct->_conf->rgw_multipart_part_upload_limit) {
    op_ret = -ERANGE;
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && !s->bucket) {
    auto& rados = s->penv.salad_rados->get();
    auto& bucket = *s->salad_native_bucket;
    auto prepared = salad_integration::prepare_rados_multipart_completion(
      *this, rados, rados_multipart_target_for(*s, upload_id), y);

    if (!prepared) {
      op_ret = prepared.error();
      if (-ERR_NO_SUCH_UPLOAD == op_ret && check_previously_completed(parts)) {
        ldpp_dout(this, 4)
          << "NOTICE: This multipart completion is already completed" << dendl;
        op_ret = 0;
        return;
      }
      if (-ERR_NO_SUCH_UPLOAD == op_ret) {
        s->err.message = "The specified multipart upload does not exist.";
      }
      return;
    }

    auto completion = std::move(*prepared);
    op_ret = verify_encryption(completion.attrs(), completion.checksum_type());
    if (op_ret < 0) {
      return;
    }

    s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, upload_id);
    jspan_context trace_context(false, false);
    extract_span_context(completion.attrs(), trace_context);
    multipart_trace = tracing::rgw::tracer.add_span(name(), trace_context);

    auto object = s->object_key;
    if (bucket.versioning_enabled()) {
      if (version_id.empty()) {
        salad_integration::generate_rados_object_instance(rados, object);
        version_id = object.instance;
      } else {
        object.instance = version_id;
      }
    }

    rgw::notify::reservation_t notification {
      *this, rados, *s, bucket, s->bucket_attrs, object, completion.attrs(), y
    };
    const std::array events {rgw::notify::ObjectCreatedCompleteMultipartUpload};
    op_ret = rgw::notify::publish_reserve(this, events, notification, nullptr);
    if (op_ret < 0) {
      return;
    }

    s->resolved_object = rgw_resolved_object {.key = object};
    op_ret = rgw::bucketlogging::log_record(
      driver, rgw::bucketlogging::LoggingType::Journal, nullptr, s,
      canonical_name(), "", 0, this, y, false, false, false);
    if (op_ret < 0) {
      return;
    }

    const std::string_view supplied_checksum = rgw::cksum::Type::none != completion.checksum_type()
      ? rgw::putobj::find_hdr_cksum(*s->info.env).second
      : std::string_view {};
    jspan_context write_trace {false, false};
    auto outcome = std::move(completion).complete(
      *this,
      salad_integration::rados_multipart_complete_request {
        .part_etags = parts->parts,
        .object = object,
        .owner = s->owner,
        .tag = s->req_id,
        .supplied_checksum = supplied_checksum,
        .if_match = if_match,
        .if_none_match = if_nomatch,
        .olh_epoch = olh_epoch
      },
      write_trace, y);
    if (!outcome) {
      op_ret = salad::rgw::report_mutation_failure(*this, "multipart completion", outcome.error());
      return;
    }

    op_ret = 0;
    ofs = outcome->receipt.size;
    s->obj_size = ofs;
    etag = std::move(outcome->receipt.etag);
    upload_time = salad_bridge::convert_time(outcome->receipt.upload_time);
    cksum = std::move(outcome->checksum);
    armored_cksum = std::move(outcome->receipt.checksum);
    s->resolved_object->size = ofs;
    if (!notification.topics.empty()) {
      rgw::notify::capture_object_attributes(notification, outcome->attrs);
    }
    salad::rgw::report_deferred_effect_failure(
      *this, "multipart completion", outcome->receipt.post_commit_error);

    if (const auto published = rgw::notify::publish_commit(
          nullptr, ofs, upload_time, etag, object.instance, notification, this);
        published < 0) {
      ldpp_dout_fmt(this, 1, "publishing multipart notification failed: {}", published);
    }
    return;
  }
#endif

  upload = s->bucket->get_multipart_upload(s->object->get_name(), upload_id);

  rgw_placement_rule* dest_placement;
  op_ret = upload->get_info(this, s->yield, &dest_placement);

  ldpp_dout(this, 16) <<
    fmt::format("INFO: {}->get_multipart_upload for obj {}, {} cksum_type {}",
		s->bucket->get_name(),
		s->object->get_name(), upload_id,
		(!!upload) ? to_string(upload->cksum_type) : "nil")
		<< dendl;

  if (op_ret < 0) {
    /* XXX this fails consistently when !checksum */
    ldpp_dout(this, 0) <<
      "WARNING: MultipartUpload::get_info() for placement failed "
		       << "ret=" << op_ret << dendl;
    if (upload->cksum_type != rgw::cksum::Type::none) {
      op_ret =  -ERR_INTERNAL_ERROR;
      return;
    }
  }

  RGWCompressionInfo cs_info;
  bool compressed = false;
  uint64_t accounted_size = 0;

  list<rgw_obj_index_key> remove_objs; /* objects to be removed from index listing */

  std::unique_ptr<rgw::sal::Object> meta_obj = upload->get_meta_obj();
  meta_obj->set_in_extra_data(true);
  meta_obj->set_hash_source(s->object->get_name());

  /* take a cls lock on meta_obj to prevent racing completions (or retries)
     from deleting the parts*/
  int max_lock_secs_mp =
    s->cct->_conf.get_val<int64_t>("rgw_mp_lock_max_time");
  const ceph::timespan dur = std::chrono::seconds(max_lock_secs_mp);

  serializer = meta_obj->get_serializer(this, y, "RGWCompleteMultipart");
  op_ret = serializer->try_lock(this, dur, y);
  if (op_ret == -ENOENT) {
    // CompleteMultipartUpload should be idempotent - return success if the
    // upload already completed. but note that this check isn't reliable in
    // cases where the upload completed successfully but was later overwritten
    // or deleted
    if (check_previously_completed(parts)) {
      ldpp_dout(this, 4) << "NOTICE: This multipart completion is already completed" << dendl;
      op_ret = 0;
      return;
    }
    s->err.message = "The specified multipart upload does not exist.";
    op_ret = -ERR_NO_SUCH_UPLOAD;
    return;
  }
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "failed to acquire lock" << dendl;
    op_ret = -ERR_INTERNAL_ERROR;
    s->err.message = "This multipart completion is already in progress";
    return;
  }

  op_ret = meta_obj->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << meta_obj
		     << " ret=" << op_ret << dendl;
    return;
  }

  op_ret = verify_encryption(meta_obj->get_attrs(), upload->cksum_type);
  if (op_ret < 0) {
    return;
  }
  s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, upload_id);
  jspan_context trace_ctx(false, false);
  extract_span_context(meta_obj->get_attrs(), trace_ctx);
  multipart_trace = tracing::rgw::tracer.add_span(name(), trace_ctx);

  /* checksum computation */
  if (upload->cksum_type != rgw::cksum::Type::none) {
    op_ret = try_sum_part_cksums(this, s->cct, upload.get(), parts, cksum,
				 armored_cksum, y);
    if (op_ret < 0) {
      ldpp_dout(this, 16) << "ERROR: try_sum_part_cksums failed, obj="
			  << meta_obj << " ret=" << op_ret << dendl;
      return;
    }
  }

  if (s->bucket->versioning_enabled()) {
    if (!version_id.empty()) {
      s->object->set_instance(version_id);
    } else {
      s->object->gen_rand_obj_instance_name();
      version_id = s->object->get_instance();
    }
  }

  auto& target_attrs = meta_obj->get_attrs();

  if (cksum) {
    /* validate computed checksum against supplied checksum, if present */
    auto [hdr_cksum, supplied_cksum] =
      rgw::putobj::find_hdr_cksum(*(s->info.env));

      ldpp_dout_fmt(this, 10,
		    "INFO: client supplied checksum {}: {} ",
		    hdr_cksum.header_name(), supplied_cksum);

    /* in late 2024, we observed some minio SDK clients assert a checksum that
     * was a cryptographically valid *digest*, but omitted the part count;
     *
     * in addition, from 2025, AWS specifies that multipart uploads using CRC
     * checksums may (CRC32, CRC32c) or must (CRC64NVME) be computed as full
     * object checksums [1], so perhaps should not suffix a part count.
     *
     * for the present, it appears safe to accept both forms regardless of the
     * checksum algorithm.
     *
     * [1] https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
     */

    if (! supplied_cksum.empty()) {
      const std::string_view acm = *armored_cksum;
      const std::string_view scm = supplied_cksum;
      if (scm != acm) {
        auto c_len = acm.length();
        if (cksum->composite()) {
          auto parts_suffix = fmt::format("-{}", parts->parts.size());
          c_len -= parts_suffix.length();
        }
        auto c_res = scm.compare(0, c_len, acm, 0, c_len);
        if (c_res != 0) {
          ldpp_dout_fmt(this, 4,
                        "{} content checksum mismatch"
                        "\n\tcalculated={} != \n\texpected={}",
                        hdr_cksum.header_name(), armored_cksum, supplied_cksum);
          op_ret = -ERR_BAD_DIGEST;
          return;
        }
      }
    }

    buffer::list cksum_bl;
    cksum->encode(cksum_bl);
    target_attrs.emplace(RGW_ATTR_CKSUM, std::move(cksum_bl));
  } /* cksum */

  s->object->set_attrs(target_attrs);

  // make reservation for notification if needed
  std::unique_ptr<rgw::sal::Notification> res;
  res = driver->get_notification(
	    s->object.get(), nullptr, s,
	    rgw::notify::ObjectCreatedCompleteMultipartUpload, y);
  op_ret = res->publish_reserve(this);
  if (op_ret < 0) {
    return;
  }

  RGWObjVersionTracker& objv_tracker = meta_obj->get_version_tracker();

  using prefix_map_t = rgw::sal::MultipartUpload::prefix_map_t;
  prefix_map_t processed_prefixes; 

  // no etag and size before completion
  op_ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s, canonical_name(), "", 0, this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  if (!serializer->is_locked()) {
    // lock renewal failed, it's not safe to commit the head object
    op_ret = -ERR_INTERNAL_ERROR;
    s->err.message = "This multipart completion is already in progress";
    return;
  }

  op_ret =
    upload->complete(this, y, s->cct, parts->parts, remove_objs, accounted_size,
                     compressed, cs_info, ofs, s->req_id, s->owner, olh_epoch,
                     s->object.get(), processed_prefixes, if_match, if_nomatch);

  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: upload complete failed ret=" << op_ret << dendl;
    return;
  }

  s->obj_size = ofs;

  remove_objs.clear();

  // use cls_version_check() when deleting the meta object to detect part uploads that raced
  // with upload->complete(). any parts that finish after that won't be part of the final
  // upload, so they need to be gc'd and removed from the bucket index before retrying
  // deletion of the multipart meta object
  static constexpr auto MAX_DELETE_RETRIES = 15u;
  for (auto i = 0u; i < MAX_DELETE_RETRIES; i++) {
    // remove the upload meta object ; the meta object is not versioned
    // when the bucket is, as that would add an unneeded delete marker
    int ret = meta_obj->delete_object(this, y, rgw::sal::FLAG_PREVENT_VERSIONING, &remove_objs, &objv_tracker);
    if (ret != -ECANCELED || i == MAX_DELETE_RETRIES - 1) {
      if (ret >= 0) {
        /* serializer's exclusive lock is released */
        serializer->clear_locked();
      } else {
        ldpp_dout(this, 1) << "ERROR: failed to remove object " << meta_obj << ", ret: " << ret << dendl;
      }
      break;
    }

    ldpp_dout(this, 20) << "deleting meta_obj is cancelled due to mismatch cls_version: " << objv_tracker << dendl;
    objv_tracker.clear();

    ret = meta_obj->get_obj_attrs(s->yield, this);
    if (ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to get obj attrs, obj=" << meta_obj
			 << " ret=" << ret << dendl;

      if (ret != -ENOENT) {
	ldpp_dout(this, 0) << "ERROR: failed to remove object " << meta_obj << dendl;
      }
      break;
    }

    ret = upload->cleanup_orphaned_parts(this, s->cct, y, meta_obj->get_obj(), remove_objs, processed_prefixes);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to cleanup orphaned parts. ret=" << ret << dendl;
    }
  }

  const ceph::real_time upload_time = upload->get_mtime();
  etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();

  // send request to notification manager
  auto ret = res->publish_commit(this, ofs, upload_time, etag, s->object->get_instance());
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }
} // RGWCompleteMultipart::execute

bool RGWCompleteMultipart::check_previously_completed(const RGWMultiCompleteUpload* parts)
{
  // re-calculate the etag from the parts and compare to the existing object
  std::optional<std::reference_wrapper<const rgw::sal::Attrs>> stored_attrs;
#ifdef WITH_RADOSGW_RADOS
  std::optional<salad_integration::rados_multipart_completed_object> observed;
  if (s->salad_native_bucket && !s->bucket) {
    auto result = salad_integration::read_rados_multipart_completed_object(
      *this, s->penv.salad_rados->get(), *s->salad_native_bucket, s->object_key, s->yield);
    if (!result) {
      op_ret = -ENOENT == result.error() ? -ERR_NO_SUCH_UPLOAD : result.error();
      return false;
    }
    observed.emplace(std::move(*result));
    stored_attrs = std::cref(observed->attrs);
  }
#endif
  if (!stored_attrs) {
    int ret = s->object->get_obj_attrs(s->yield, this);
    if (ret < 0) {
      ldpp_dout(this, 0) << __func__ << "() ERROR: get_obj_attrs() returned ret=" << ret << dendl;
      return false;
    }
    stored_attrs = std::cref(s->object->get_attrs());
  }
  const auto& sattrs = stored_attrs->get();
  const auto found_etag = sattrs.find(RGW_ATTR_ETAG);
  if (found_etag == sattrs.end()) {
    return false;
  }
  string oetag = found_etag->second.to_str();

  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  for (const auto& [index, part] : parts->parts) {
    std::string partetag = rgw_string_unquote(part);
    char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
    if (hex_to_buf(partetag.c_str(), petag, std::ssize(petag)) != std::ssize(petag)) {
      return false;
    }
    hash.Update((const unsigned char *)petag, sizeof(petag));
    ldpp_dout(this, 20)
      << __func__ << "() re-calculating multipart etag: part: "
      << index << ", etag: " << partetag << dendl;
  }

  unsigned char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
  std::string final_etag_str;
  final_etag_str.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16);
  hash.Final(final_etag);
  buf_to_hex(final_etag, std::back_inserter(final_etag_str));
  fmt::format_to(std::back_inserter(final_etag_str), "-{}", parts->parts.size());

  if (oetag.compare(final_etag_str) != 0) {
    ldpp_dout(this, 1) << __func__ << "() NOTICE: etag mismatch: object etag:"
                                  << oetag << ", re-calculated etag:" << final_etag_str << dendl;
    return false;
  }
  ldpp_dout(this, 5) << __func__
                     << "() object etag and re-calculated etag match, etag: "
                     << oetag << dendl;
  etag = oetag;
#ifdef WITH_RADOSGW_RADOS
  if (observed) {
    version_id = observed->object.instance;
    s->obj_size = observed->size;
    s->resolved_object = rgw_resolved_object {
      .key = std::move(observed->object), .size = observed->size, .mtime = observed->mtime
    };
  } else
#endif
  {
    version_id = s->object->get_instance();
  }

  /* assign cksum and armored_cksum */
  auto iter = sattrs.find(RGW_ATTR_CKSUM);
  if (iter != sattrs.end()) {
    auto bliter = iter->second.cbegin();
    try {
      rgw::cksum::Cksum tcksum;
      tcksum.decode(bliter);
      cksum = std::move(tcksum);

      armored_cksum = cksum->to_armor();
      if (cksum->composite()) {
        armored_cksum->append(etag, CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
      }
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: could not decode stored cksum, caught buffer::error" << dendl;
    }
  }

  return true;
}

void RGWCompleteMultipart::complete()
{
  /* release exclusive lock iff not already */
  if (unlikely(serializer.get() && serializer->is_locked())) {
    int r = serializer->unlock(this, s->yield);
    if (r < 0) {
      ldpp_dout(this, 0) << "WARNING: failed to unlock " << *serializer.get() << dendl;
    }
  }

  send_response();
}

int RGWAbortMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
#ifdef WITH_RADOSGW_RADOS
  if (!y) {
    salad_integration::bind_compatibility_bucket(*driver, *s);
  }
#endif
  if (s->bucket) {
    salad_integration::bind_compatibility_object(*driver, *s);
  }
  if (const auto ret = salad::rgw::add_multipart_destination_tags(
        *this, *s, has_s3_existing_tag, has_s3_resource_tag); ret < 0) {
    return ret;
  }

  if (!verify_bucket_permission(this, s,
                                ARN(rgw_obj(s->get_bucket_info()->bucket, s->object_key)),
                                rgw::IAM::s3AbortMultipartUpload)) {
    return -EACCES;
  }

  return 0;
}

void RGWAbortMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWAbortMultipart::execute(optional_yield y)
{
  op_ret = -EINVAL;
  const auto upload_id = s->info.args.get("uploadId");

  if (std::empty(upload_id) || s->object_key.empty()) {
    return;
  }

#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && !s->bucket) {
    auto result = salad_integration::abort_rados_multipart(
      *this, s->penv.salad_rados->get(),
      rados_multipart_target_for(*s, upload_id),
      y);

    if (!result) {
      op_ret = salad::rgw::report_mutation_failure(*this, "multipart abort", result.error());
      return;
    }

    op_ret = 0;
    salad::rgw::report_deferred_effect_failure(*this, "multipart abort", result->post_commit_error);
    return;
  }
#endif

  std::unique_ptr<rgw::sal::Object> meta_obj;
  std::unique_ptr<rgw::sal::MultipartUpload> upload;

  upload = s->bucket->get_multipart_upload(s->object->get_name(), upload_id);
  meta_obj = upload->get_meta_obj();
  meta_obj->set_in_extra_data(true);
  meta_obj->get_obj_attrs(s->yield, this);

  jspan_context trace_ctx(false, false);
  if (tracing::rgw::tracer.is_enabled()) {
    // read meta object attributes for trace info
    extract_span_context(meta_obj->get_attrs(), trace_ctx);
  }
  multipart_trace = tracing::rgw::tracer.add_span(name(), trace_ctx);

  int max_lock_secs_mp =
    s->cct->_conf.get_val<int64_t>("rgw_mp_lock_max_time");
  const ceph::timespan dur = std::chrono::seconds(max_lock_secs_mp);
  auto serializer = meta_obj->get_serializer(this, y, "RGWCompleteMultipart");
  op_ret = serializer->try_lock(this, dur, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      op_ret = -ERR_NO_SUCH_UPLOAD;
    }
    return;
  }
  op_ret = upload->abort(this, s->cct, y);
  serializer->unlock(this, y);
}

void RGWGetHealthCheck::execute(optional_yield y)
{
  if (!g_conf()->rgw_healthcheck_disabling_path.empty() &&
      (::access(g_conf()->rgw_healthcheck_disabling_path.c_str(), F_OK) == 0)) {
    /* Disabling path specified & existent in the filesystem. */
    op_ret = -ERR_SERVICE_UNAVAILABLE; /* 503 */
  } else {
    op_ret = 0; /* 200 OK */
  }
}

int RGWDeleteMultiObj::init_processing(optional_yield y)
{
  const auto ret = get_params(y);
  if (ret) {
    return ret;
  }

#ifdef WITH_RADOSGW_RADOS
  if (const auto native_rados = s->penv.salad_rados;
      native_rados && s->salad_native_bucket) {
    const auto& native_bucket = *s->salad_native_bucket;

    // Bucket state is available now; freeze the final route before members run:
    const auto features = salad_integration::object_delete_route_features {
      .s3 = "s3" == s->dialect,
      .system_request = s->system_request,
      .cache_request = s->info.env->exists("HTTP_X_RGW_CACHE_REQUEST"),
      .website = 0 != (s->prot_flags & RGW_REST_WEBSITE),
      .swift_versioning = native_bucket.has_swift_versioning()
    };
    native_delete = salad_api::route_enabled(
      *this, salad_api::request_route::multi_delete) &&
      supports_rados_object_delete(native_rados->get(), features);

    if (!native_delete) {
      salad_integration::bind_compatibility_bucket(*driver, *s);
    }
  }
#endif

  return RGWOp::init_processing(y);
}

int RGWDeleteMultiObj::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  const auto *const bucket = s->get_bucket_info();
  if (!bucket) {
    return -ERR_NO_SUCH_BUCKET;
  }

  if (bucket->obj_lock_enabled() && bypass_governance_mode) {
    // require s3BypassGovernanceRetention for x-amz-bypass-governance-retention
    bypass_perm = verify_bucket_permission(this, s, rgw::IAM::s3BypassGovernanceRetention);
  }

  return 0;
}

void RGWDeleteMultiObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteMultiObj::write_ops_log_entry(rgw_log_entry& entry) const {
  int num_err = 0;
  int num_ok = 0;
  for (auto iter = ops_log_entries.begin();
       iter != ops_log_entries.end();
       ++iter) {
    if (iter->error) {
      num_err++;
    } else {
      num_ok++;
    }
  }
  entry.delete_multi_obj_meta.num_err = num_err;
  entry.delete_multi_obj_meta.num_ok = num_ok;
  entry.delete_multi_obj_meta.objects = std::move(ops_log_entries);
}

int RGWDeleteMultiObj::run_lua_script(rgw::lua::context ctx,
                                      const rgw::sal::Object* multi_delete_obj,
                                      optional_yield y,
                                      const rgw_resolved_object* native_object)
{
  const auto& scripts = s->penv.native_requests.lua;
  if (native_object && !scripts) {
    return -EIO;
  }
  const auto [code, read_error] = native_object
    ? scripts.read(s, y, s->bucket_tenant, ctx)
    : rgw::lua::read_script_or_bytecode(
        s, s->penv.lua.manager.get(), s->bucket_tenant, y, ctx);
  if (-ENOENT == read_error) {
    return 0;
  }
  if (read_error < 0) {
    ldpp_dout(this, 5) << "WARNING: failed to read " << rgw::lua::to_string(ctx)
                     << " script. error: " << read_error << dendl;
    return 0;
  }
  int result = 0;
  const auto ret = native_object
    ? rgw::lua::request::execute(s->penv.rest, s->penv.olog.get(), s, this,
        code, result, scripts.configure_path, &s->user->get_id(), nullptr, native_object)
    : rgw::lua::request::execute(s->penv.rest, s->penv.olog.get(), s, this,
        code, result, multi_delete_obj);
  if (ret < 0) {
    ldpp_dout(this, 5) << "WARNING: failed to execute " << rgw::lua::to_string(ctx)
                     << " script. error: " << ret << dendl;
  }
  return result;
}

namespace {

struct MultiDeleteObjectPrefix final : DoutPrefixPipe {
  const rgw_obj_key& target;

  MultiDeleteObjectPrefix(const DoutPrefixProvider& dpp,
                          const rgw_obj_key& target)
    : DoutPrefixPipe(dpp), target(target)
  {
  }

  void add_prefix(std::ostream& out) const override
  {
    out << target << ' ';
  }
};

} // namespace

#ifdef WITH_RADOSGW_RADOS
void RGWDeleteMultiObj::handle_native_object(
  const RGWMultiDelObject& object,
  const optional_yield y,
  const bool skip_olh_obj_update)
{
  using Clock = ceph::coarse_real_clock;

  const auto started_at = Clock::now();
  rgw_resolved_object lua_object {
    .key = rgw_obj_key {object.get_key(), object.get_version_id()}
  };
  const auto& target = lua_object.key;

  MultiDeleteObjectPrefix prefix {*this, target};

  if (target.empty()) {
    send_partial_response(target, false, "", -EINVAL);

    return;
  }

  ceph_assert(s->penv.salad_rados);
  ceph_assert(s->salad_native_bucket);
  auto& bucket = *s->salad_native_bucket;

  const auto action = target.instance.empty()
    ? rgw::IAM::s3DeleteObject
    : rgw::IAM::s3DeleteObjectVersion;
  const auto arn = ARN {rgw_obj {bucket.bucket, target}};

  if (!verify_bucket_permission(&prefix, s, arn, action)) {
    send_partial_response(target, false, "", -EACCES);

    return;
  }

  auto& rados = s->penv.salad_rados->get();
  auto prepared = salad_integration::prepare_rados_object_delete(
    prefix, rados,
    salad_integration::rados_object_delete_target {
      .bucket = bucket,
      .object = target,
      .features = {
        .s3 = true,
        .swift_versioning = bucket.has_swift_versioning()
      }
    },
    y);

  if (!prepared) {
    send_partial_response(target, false, "", prepared.error());

    return;
  }

  if (!*prepared) {
    send_partial_response(target, false, "", -ENOTSUP);

    return;
  }

  auto session = std::move(**prepared);
  const auto obj_size = session.size();
  const auto etag = session.etag();
  const auto& attrs = session.attrs();
  if (salad::rgw::specific_entity_tag(object.get_if_match())) {
    if (const auto permission = salad::rgw::authorize_object_read(prefix, *s,
        rgw_obj {bucket.bucket, target}, attrs); permission < 0) {
      send_partial_response(target, false, "", permission);
      return;
    }
  }
  const auto check_obj_lock = !target.instance.empty() &&
                              bucket.obj_lock_enabled() && session.found();

  if (check_obj_lock) {
    const auto lock_status = verify_object_lock(
      &prefix, attrs, bypass_perm, bypass_governance_mode);

    if (lock_status) {
      send_partial_response(target, false, "", lock_status);

      return;
    }
  }

  const auto event_type = bucket.versioning_enabled() &&
                          target.instance.empty()
    ? rgw::notify::ObjectRemovedDeleteMarkerCreated
    : rgw::notify::ObjectRemovedDelete;
  auto notification = rgw::notify::reservation_t {
    prefix, rados, *s, bucket, s->bucket_attrs, target, attrs, y
  };
  const std::array event_types {event_type};
  auto ret = rgw::notify::publish_reserve(
    &prefix, event_types, notification, nullptr);

  if (ret < 0) {
    send_partial_response(target, false, "", ret);

    return;
  }

  lua_object.size = obj_size;
  lua_object.mtime = session.mtime();
  const auto script_result = run_lua_script(
    rgw::lua::context::postAuth, nullptr, y, &lua_object);
  auto delete_marker = false;
  auto committed = false;
  std::string version_id;
  ret = 0;

  if (-EPERM != script_result) {
    auto outcome = std::move(session).erase(
      prefix,
      salad_integration::rados_object_delete_request {
        .bucket_owner = s->bucket_owner.id,
        .object_owner = s->owner,
        .versioning_status = bucket.versioning_status(),
        .null_version = "null" == target.instance,
        .skip_olh_update = skip_olh_obj_update,
        .last_modified_match = object.get_last_mod_time(),
        .size_match = object.get_size_match(),
        .etag_match = object.get_if_match()
      },
      y);
    if (outcome) {
      committed = true;
      delete_marker = outcome->delete_marker;
      version_id = std::move(outcome->version_id);
      salad::rgw::report_deferred_effect_failure(
        prefix, "MultiDeleteObject", outcome->post_commit_error);
      ret = 0;
    }

    if (!outcome) {
      ret = salad::rgw::report_mutation_failure(
        prefix, "MultiDeleteObject", outcome.error());

      if (-ENOENT == ret &&
          salad_op::mutation_failure_kind::not_committed ==
            outcome.error().kind) {
        ret = 0;
      }
    }
  }

  std::ignore = run_lua_script(
    rgw::lua::context::postRequest, nullptr, y, &lua_object);

  if (auto logged = rgw::bucketlogging::log_record(
        driver, rgw::bucketlogging::LoggingType::Any, target, s,
        canonical_name(), etag, obj_size, &prefix, y, true, false, false);
      logged < 0) {
    ldpp_dout(&prefix, 5)
      << "WARNING: multi DELETE operation ignores bucket logging failure: "
      << logged << dendl;
  }

  if (committed) {
    const auto published = rgw::notify::publish_commit(
      nullptr, obj_size, ceph::real_clock::now(), etag, version_id,
      notification, &prefix);

    if (published < 0) {
      ldpp_dout(&prefix, 1)
        << "ERROR: publishing notification failed, with error: "
        << published << dendl;
    }
  }

  send_partial_response(target, delete_marker, version_id, ret);

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, obj_size);
  rgw::op_counters::tinc(
    counters, l_rgw_op_del_obj_lat, Clock::now() - started_at);
}
#endif

void RGWDeleteMultiObj::handle_individual_object(const RGWMultiDelObject& object,
                                                 optional_yield y,
                                                 const bool skip_olh_obj_update)
{
#ifdef WITH_RADOSGW_RADOS
  if (native_delete) {
    handle_native_object(object, y, skip_olh_obj_update);

    return;
  }
#endif

  auto* bucket = s->bucket.get();
  const string& key = object.get_key();
  const string& instance = object.get_version_id();
  rgw_obj_key o(key, instance);
  // add the object key to the dout prefix so we can trace concurrent calls
  struct ObjectPrefix : public DoutPrefixPipe {
    const rgw_obj_key& o;
    ObjectPrefix(const DoutPrefixProvider& dpp, const rgw_obj_key& o)
        : DoutPrefixPipe(dpp), o(o) {}
    void add_prefix(std::ostream& out) const override {
      out << o << ' ';
    }
  } prefix{*this, o};
  const DoutPrefixProvider* dpp = &prefix;

  using Clock = ceph::coarse_real_clock;
  const auto started_at = Clock::now();

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(o);
  if (o.empty()) {
    send_partial_response(o, false, "", -EINVAL);
    return;
  }

  // verify object delete permission
  const auto action = o.instance.empty() ?
      rgw::IAM::s3DeleteObject :
      rgw::IAM::s3DeleteObjectVersion;
  if (!verify_bucket_permission(dpp, s, ARN(obj->get_obj()), s->user_acl,
                                s->bucket_acl, s->iam_policy,
                                s->iam_identity_policies,
                                s->session_policies, action)) {
    send_partial_response(o, false, "", -EACCES);
    return;
  }

  uint64_t obj_size = 0;
  std::string etag;

  if (!rgw::sal::Object::empty(obj.get())) {
    int state_loaded = -1;
    bool check_obj_lock = obj->have_instance() && bucket->get_info().obj_lock_enabled();
    const auto ret = state_loaded = obj->load_obj_state(dpp, y, true);

    if (ret < 0) {
      if (ret == -ENOENT) {
        // object maybe delete_marker, skip check_obj_lock
        check_obj_lock = false;
      } else if (check_obj_lock) {
        // Something went wrong.
        send_partial_response(o, false, "", ret);
        return;
      }
    } else {
      obj_size = obj->get_size();
      etag = obj->get_attrs()[RGW_ATTR_ETAG].to_str();
    }

    if (check_obj_lock) {
      ceph_assert(state_loaded == 0);
      int object_lock_response = verify_object_lock(dpp, obj->get_attrs(), bypass_perm, bypass_governance_mode);
      if (object_lock_response != 0) {
        send_partial_response(o, false, "", object_lock_response);
        return;
      }
    }
  }

  if (salad::rgw::specific_entity_tag(object.get_if_match())) {
    if (const auto permission = salad::rgw::authorize_object_read(*dpp, *s,
        obj->get_obj(), obj->get_attrs()); permission < 0) {
      send_partial_response(o, false, "", permission);
      return;
    }
  }

  // make reservation for notification if needed
  const auto versioned_object = s->bucket->versioning_enabled();
  const auto event_type = versioned_object && o.instance.empty() ?
                          rgw::notify::ObjectRemovedDeleteMarkerCreated :
                          rgw::notify::ObjectRemovedDelete;
  std::unique_ptr<rgw::sal::Notification> res
          = driver->get_notification(obj.get(), s->src_object.get(), s, event_type, y);
  int r = res->publish_reserve(dpp);
  if (r < 0) {
    send_partial_response(o, false, "", r);
    return;
  }

  obj->set_atomic(true);

  std::string version_id; // empty
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
  del_op->params.versioning_status = obj->get_bucket()->get_info().versioning_status();
  del_op->params.obj_owner = s->owner;
  del_op->params.bucket_owner = s->bucket_owner.id;
  del_op->params.marker_version_id = version_id;
  del_op->params.last_mod_time_match = object.get_last_mod_time();
  del_op->params.if_match = object.get_if_match();
  del_op->params.size_match = object.get_size_match();

  // allow skipping deletion of the current object when the Lua postAuth script returns RGW_ABORT_REQUEST
  int script_return_code = run_lua_script(rgw::lua::context::postAuth, obj.get(), y);
  if (script_return_code != -EPERM) {
    r = del_op->delete_obj(dpp, y,
                          rgw::sal::FLAG_LOG_OP | (skip_olh_obj_update ? rgw::sal::FLAG_SKIP_UPDATE_OLH : 0));
    if (r == -ENOENT) {
      r = 0;
    }
  }
  std::ignore = run_lua_script(rgw::lua::context::postRequest, obj.get(), y);

  if (auto ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Any, obj.get(), s, canonical_name(), etag, obj_size, this, y, true, false, false); ret < 0) {
    // don't reply with an error in case of failed delete logging
    ldpp_dout(this, 5) << "WARNING: multi DELETE operation ignores bucket logging failure: " << ret << dendl;
  }

  if (r == 0) {
    // send request to notification manager
    int ret = res->publish_commit(dpp, obj_size, ceph::real_clock::now(), etag, version_id);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
      // too late to rollback operation, hence op_ret is not set here
    }
  }
  
  send_partial_response(o, del_op->result.delete_marker, del_op->result.version_id, r);

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, obj_size);
  rgw::op_counters::tinc(counters, l_rgw_op_del_obj_lat, Clock::now() - started_at);
}

void RGWDeleteMultiObj::handle_objects(const std::vector<RGWMultiDelObject>& objects,
                                       uint32_t max_aio,
                                       boost::asio::yield_context yield)
{
  std::vector<rgw::multi_delete::Item> items;
  items.reserve(std::size(objects));

  for (size_t i = 0; i < std::size(objects); ++i) {
    items.push_back(rgw::multi_delete::Item{
      rgw_obj_key(objects[i].get_key(), objects[i].get_version_id()),
      i
    });
  }

  rgw::multi_delete::dispatch(
      items,
      s->get_bucket_info()->versioned(),
      max_aio,
      yield,
      [this, &objects] (const rgw::multi_delete::Item& item,
                        bool skip_update_olh,
                        boost::asio::yield_context y) {
        handle_individual_object(objects[item.index], y, skip_update_olh);
      },
      [this] (const rgw_obj_key& key, boost::asio::yield_context y) {
#ifdef WITH_RADOSGW_RADOS
        if (native_delete) {
          salad_integration::complete_rados_object_delete(*this,
            s->penv.salad_rados->get(), *s->salad_native_bucket, key, y);
          return;
        }
#endif
        s->bucket->get_object(key)->update_olh(this, y, rgw::sal::FLAG_LOG_OP);
      },
      [this] {
        rgw_flush_formatter(s, s->formatter);
      });
}

void RGWDeleteMultiObj::execute(optional_yield y)
{
  const char* buf = data.c_str();
  if (!buf) {
    op_ret = -EINVAL;
    return;
  }

  RGWMultiDelXMLParser parser;
  if (!parser.init()) {
    op_ret = -EINVAL;
    return;
  }

  if (!parser.parse(buf, data.length(), 1)) {
    s->err.message = "Failed to parse xml input";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  auto multi_delete = static_cast<RGWMultiDelDelete *>(parser.find_first("Delete"));
  if (!multi_delete) {
    s->err.message = "Missing require element Delete";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  if (multi_delete->objects.empty()) {
    s->err.message = "Missing required element Object";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  constexpr int DEFAULT_MAX_NUM = 1000;
  int max_num = s->cct->_conf->rgw_delete_multi_obj_max_num;
  if (max_num < 0) {
    max_num = DEFAULT_MAX_NUM;
  }
  const int multi_delete_object_num = multi_delete->objects.size();
  if (multi_delete_object_num > max_num) {
    s->err.message = fmt::format("Object count limit {} exceeded", max_num);
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  if (multi_delete->is_quiet())
    quiet = true;

  if (s->get_bucket_info()->mfa_enabled()) {
    bool has_versioned = false;
    for (const auto& object : multi_delete->objects) {
      const string& instance = object.get_version_id();
      if (!instance.empty()) {
        has_versioned = true;
        break;
      }
    }
    if (has_versioned && !s->mfa_verified) {
      ldpp_dout(this, 5) << "NOTICE: multi-object delete request with a versioned object, mfa auth not provided" << dendl;
      op_ret = -ERR_MFA_REQUIRED;
      return;
    }
  }

  begin_response();

  // process up to max_aio object deletes in parallel
  const uint32_t max_aio = std::max<uint32_t>(1, s->cct->_conf->rgw_multi_obj_del_max_aio);

  // if we're not already running in a coroutine, spawn one
  if (!y) {
    auto& objects = multi_delete->objects;

    boost::asio::io_context context;
    boost::asio::spawn(context,
        [this, &objects, max_aio] (boost::asio::yield_context yield) {
          handle_objects(objects, max_aio, yield);
        },
        [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
    context.run();
  } else {
    // use the existing coroutine's yield context
    handle_objects(multi_delete->objects, max_aio,
                   y.get_yield_context());
  }

  /*  set the return code to zero, errors at this point will be
  dumped to the response */
  op_ret = 0;

  // will likely segfault if begin_response() has not been called
  end_response();
}

void RGWDeleteMultiObj::send_response()
{
  // if we haven't already written a response, send the error response
  send_status();
}

bool RGWBulkDelete::Deleter::verify_permission(RGWBucketInfo& binfo,
                                               map<string, bufferlist>& battrs,
                                               ACLOwner& bucket_owner /* out */,
					       optional_yield y)
{
  RGWAccessControlPolicy bacl;
  int ret = read_bucket_policy(dpp, s, binfo, battrs, bacl, binfo.bucket);
  if (ret < 0) {
    return false;
  }

  auto policy = get_iam_policy_from_attr(s->cct, battrs, binfo.bucket.tenant);

  bucket_owner = bacl.get_owner();

  /* We can use global user_acl because each BulkDelete request is allowed
   * to work on entities from a single account only. */
  return verify_bucket_permission(dpp, s, binfo.bucket, s->user_acl,
				  bacl, policy, s->iam_identity_policies, s->session_policies, rgw::IAM::s3DeleteBucket);
}

bool RGWBulkDelete::Deleter::delete_single(const acct_path_t& path, optional_yield y)
{
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ACLOwner bowner;
  RGWObjVersionTracker ot;

  int ret = driver->load_bucket(dpp, rgw_bucket(s->auth.identity->get_tenant(),
                                                path.bucket_name),
                                &bucket, y);
  if (ret < 0) {
    goto binfo_fail;
  }

  if (!verify_permission(bucket->get_info(), bucket->get_attrs(), bowner, y)) {
    ret = -EACCES;
    goto auth_fail;
  }

  if (!path.obj_key.empty()) { // object deletion
    ACLOwner bucket_owner;

    bucket_owner.id = bucket->get_info().owner;
    std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(path.obj_key);
    obj->set_atomic(true);

    std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
    del_op->params.versioning_status = obj->get_bucket()->get_info().versioning_status();
    del_op->params.obj_owner = bowner;
    del_op->params.bucket_owner = bucket_owner.id;

    ret = del_op->delete_obj(dpp, y, rgw::sal::FLAG_LOG_OP);
    if (ret < 0) {
      goto delop_fail;
    }
  } else { // bucket deletion
    if (!driver->is_meta_master()) {
      // apply bucket deletion on the master zone first
      req_info req = s->info;
      forward_req_info(dpp, s->cct, req, path.bucket_name);

      rgw_err err; // unused
      ret = rgw_forward_request_to_master(dpp, *s->penv.site, s->owner.id,
                                          nullptr, nullptr, req, err, y);
      if (ret < 0) {
        goto delop_fail;
      }
    }
    ret = bucket->remove(dpp, false, s->yield);
    if (ret < 0) {
      goto delop_fail;
    }
  }

  num_deleted++;
  return true;

binfo_fail:
    if (-ENOENT == ret) {
      ldpp_dout(dpp, 20) << "cannot find bucket = " << path.bucket_name << dendl;
      num_unfound++;
    } else {
      ldpp_dout(dpp, 20) << "cannot get bucket info, ret = " << ret << dendl;

      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;

auth_fail:
    ldpp_dout(dpp, 20) << "wrong auth for " << path << dendl;
    {
      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;

delop_fail:
    if (-ENOENT == ret) {
      ldpp_dout(dpp, 20) << "cannot find entry " << path << dendl;
      num_unfound++;
    } else {
      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;
}

bool RGWBulkDelete::Deleter::delete_chunk(const std::list<acct_path_t>& paths, optional_yield y)
{
  ldpp_dout(dpp, 20) << "in delete_chunk" << dendl;
  for (auto path : paths) {
    ldpp_dout(dpp, 20) << "bulk deleting path: " << path << dendl;
    delete_single(path, y);
  }

  return true;
}

int RGWBulkDelete::verify_permission(optional_yield y)
{
  return 0;
}

void RGWBulkDelete::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWBulkDelete::execute(optional_yield y)
{
  deleter = std::unique_ptr<Deleter>(new Deleter(this, driver, s));

  bool is_truncated = false;
  do {
    list<RGWBulkDelete::acct_path_t> items;

    int ret = get_data(items, &is_truncated);
    if (ret < 0) {
      return;
    }

    ret = deleter->delete_chunk(items, y);
  } while (!op_ret && is_truncated);

  return;
}


constexpr std::array<int, 2> RGWBulkUploadOp::terminal_errors;

int RGWBulkUploadOp::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  if (! verify_user_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  if (s->auth.identity->get_tenant() != s->bucket_tenant) {
    ldpp_dout(this, 10) << "user cannot create a bucket in a different tenant"
        << " (authorized user tenant=" << s->auth.identity->get_tenant()
        << " requested=" << s->bucket_tenant << ")" << dendl;
    return -EACCES;
  }

  if (s->user->get_max_buckets() < 0) {
    return -EPERM;
  }

  return 0;
}

void RGWBulkUploadOp::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

boost::optional<std::pair<std::string, rgw_obj_key>>
RGWBulkUploadOp::parse_path(const std::string_view& path)
{
  /* We need to skip all slashes at the beginning in order to preserve
   * compliance with Swift. */
  const size_t start_pos = path.find_first_not_of('/');

  if (std::string_view::npos != start_pos) {
    /* Separator is the first slash after the leading ones. */
    const size_t sep_pos = path.substr(start_pos).find('/');

    if (std::string_view::npos != sep_pos) {
      const auto bucket_name = path.substr(start_pos, sep_pos - start_pos);
      const auto obj_name = path.substr(sep_pos + 1);

      return std::make_pair(std::string(bucket_name),
                            rgw_obj_key(std::string(obj_name)));
    } else {
      /* It's guaranteed here that bucket name is at least one character
       * long and is different than slash. */
      return std::make_pair(std::string(path.substr(start_pos)),
                            rgw_obj_key());
    }
  }

  return none;
}

std::pair<std::string, std::string>
RGWBulkUploadOp::handle_upload_path(req_state *s)
{
  std::string bucket_path, file_prefix;
  if (! s->init_state.url_bucket.empty()) {
    file_prefix = bucket_path = s->init_state.url_bucket + "/";
    if (!rgw::sal::Object::empty(s->object.get())) {
      const std::string& object_name = s->object->get_name();

      /* As rgw_obj_key::empty() already verified emptiness of s->object->get_name(),
       * we can safely examine its last element. */
      if (object_name.back() == '/') {
        file_prefix.append(object_name);
      } else {
        file_prefix.append(object_name).append("/");
      }
    }
  }
  return std::make_pair(bucket_path, file_prefix);
}

int RGWBulkUploadOp::handle_dir_verify_permission(optional_yield y)
{
  return check_owner_max_buckets(this, driver, s, y);
}

static void forward_req_info(const DoutPrefixProvider *dpp, CephContext *cct, req_info& info, const std::string& bucket_name)
{
  /* the request of container or object level will contain bucket name.
   * only at account level need to append the bucket name */
  if (info.script_uri.find(bucket_name) != std::string::npos) {
    return;
  }

  ldpp_dout(dpp, 20) << "append the bucket: "<< bucket_name << " to req_info" << dendl;
  info.script_uri.append("/").append(bucket_name);
  info.request_uri_aws4 = info.request_uri = info.script_uri;
  info.effective_uri = "/" + bucket_name;
}

void RGWBulkUploadOp::init(rgw::sal::Driver* const driver,
                           req_state* const s,
                           RGWHandler* const h)
{
  RGWOp::init(driver, s, h);
}

int RGWBulkUploadOp::handle_dir(const std::string_view path, optional_yield y)
{
  ldpp_dout(this, 20) << "got directory=" << path << dendl;

  int ret = handle_dir_verify_permission(y);
  if (ret < 0) {
    return ret;
  }

  std::string bucket_name;
  rgw_obj_key object_junk;
  std::tie(bucket_name, object_junk) =  *parse_path(path);

  rgw_bucket new_bucket;
  new_bucket.tenant = s->bucket_tenant; /* ignored if bucket exists */
  new_bucket.name = bucket_name;

  // load the bucket
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ret = driver->load_bucket(this, new_bucket, &bucket, y);

  // return success if it exists
  if (ret != -ENOENT) {
    return ret;
  }
  ceph_assert(bucket); // creates handle even on ENOENT

  const auto& zonegroup = s->penv.site->get_zonegroup();

  rgw::sal::Bucket::CreateParams createparams;
  createparams.owner = s->user->get_id();
  createparams.zonegroup_id = zonegroup.id;
  createparams.placement_rule.storage_class = s->info.storage_class;
  op_ret = select_bucket_placement(this, zonegroup, s->user->get_info(),
                                   createparams.placement_rule);
  createparams.zone_placement = rgw::find_zone_placement(
      this, s->penv.site->get_zone_params(), createparams.placement_rule);

  {
    // create a default acl
    RGWAccessControlPolicy policy;
    policy.create_default(s->owner.id, s->owner.display_name);
    ceph::bufferlist aclbl;
    policy.encode(aclbl);
    createparams.attrs[RGW_ATTR_ACL] = std::move(aclbl);
  }

  set_default_bucket_encryption(s->cct, createparams.attrs);

  if (!driver->is_meta_master()) {
    // apply bucket creation on the master zone first
    bufferlist in_data;
    JSONParser jp;
    req_info req = s->info;
    forward_req_info(this, s->cct, req, bucket_name);

    ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                        &in_data, &jp, req, s->err, y);
    if (ret < 0) {
      return ret;
    }

    RGWBucketInfo master_info;
    JSONDecoder::decode_json("bucket_info", master_info, &jp);

    // update params with info from the master
    createparams.marker = master_info.bucket.marker;
    createparams.bucket_id = master_info.bucket.bucket_id;
    createparams.obj_lock_enabled = master_info.obj_lock_enabled();
    createparams.quota = master_info.quota;
    createparams.creation_time = master_info.creation_time;
  }

  return bucket->create(this, createparams, y);
}


bool RGWBulkUploadOp::handle_file_verify_permission(RGWBucketInfo& binfo,
						    const rgw_obj& obj,
                                                    std::map<std::string, ceph::bufferlist>& battrs,
                                                    ACLOwner& bucket_owner /* out */,
						    optional_yield y)
{
  RGWAccessControlPolicy bacl;
  op_ret = read_bucket_policy(this, s, binfo, battrs, bacl, binfo.bucket);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "cannot read_policy() for bucket" << dendl;
    return false;
  }

  auto policy = get_iam_policy_from_attr(s->cct, battrs, binfo.bucket.tenant);

  return verify_bucket_permission(this, s, ARN(obj), s->user_acl, bacl, policy,
                                  s->iam_identity_policies, s->session_policies,
                                  rgw::IAM::s3PutObject);
}

int RGWBulkUploadOp::handle_file(const std::string_view path,
                                 const size_t size,
                                 AlignedStreamGetter& body, optional_yield y)
{

  ldpp_dout(this, 20) << "got file=" << path << ", size=" << size << dendl;

  if (size > static_cast<size_t>(s->cct->_conf->rgw_max_put_size)) {
    op_ret = -ERR_TOO_LARGE;
    return op_ret;
  }

  std::string bucket_name;
  rgw_obj_key object;
  std::tie(bucket_name, object) = *parse_path(path);

  std::unique_ptr<rgw::sal::Bucket> bucket;
  ACLOwner bowner;

  op_ret = driver->load_bucket(this, rgw_bucket(s->auth.identity->get_tenant(),
                                                bucket_name),
                               &bucket, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      ldpp_dout(this, 20) << "non existent directory=" << bucket_name << dendl;
    }
    return op_ret;
  }

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(object);

  if (! handle_file_verify_permission(bucket->get_info(),
				      obj->get_obj(),
				      bucket->get_attrs(), bowner, y)) {
    ldpp_dout(this, 20) << "object creation unauthorized" << dendl;
    op_ret = -EACCES;
    return op_ret;
  }

  op_ret = bucket->check_quota(this, quota, size, y);
  if (op_ret < 0) {
    return op_ret;
  }

  if (bucket->versioning_enabled()) {
    obj->gen_rand_obj_instance_name();
  }

  rgw_placement_rule dest_placement = s->dest_placement;
  dest_placement.inherit_from(bucket->get_placement_rule());

  std::unique_ptr<rgw::sal::Writer> processor;
  // every file needs a tail tag of its own, not the req_id shared by the whole upload
  std::string tag;
  append_rand_alpha(s->cct, s->req_id, tag, 32);
  processor = driver->get_atomic_writer(this, s->yield, obj.get(), bowner,
				       &s->dest_placement, 0, tag);
  op_ret = processor->prepare(s->yield);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "cannot prepare processor due to ret=" << op_ret << dendl;
    return op_ret;
  }

  /* No filters by default. */
  rgw::sal::DataProcessor *filter = processor.get();

  const auto& compression_type = driver->get_compression_type(dest_placement);
  CompressorRef plugin;
  boost::optional<RGWPutObj_Compress> compressor;
  if (compression_type != "none") {
    plugin = Compressor::create(s->cct, compression_type);
    if (! plugin) {
      ldpp_dout(this, 1) << "Cannot load plugin for rgw_compression_type "
          << compression_type << dendl;
    } else {
      compressor.emplace(s->cct, plugin, filter);
      filter = &*compressor;
    }
  }

  /* Upload file content. */
  ssize_t len = 0;
  size_t ofs = 0;
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  do {
    ceph::bufferlist data;
    len = body.get_at_most(s->cct->_conf->rgw_max_chunk_size, data);

    ldpp_dout(this, 20) << "body=" << data.c_str() << dendl;
    if (len < 0) {
      op_ret = len;
      return op_ret;
    } else if (len > 0) {
      hash.Update((const unsigned char *)data.c_str(), data.length());
      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "filter->process() returned ret=" << op_ret << dendl;
        return op_ret;
      }

      ofs += len;
    }

  } while (len > 0);

  // flush
  op_ret = filter->process({}, ofs);
  if (op_ret < 0) {
    return op_ret;
  }

  if (ofs != size) {
    ldpp_dout(this, 10) << "real file size different from declared" << dendl;
    op_ret = -EINVAL;
    return op_ret;
  }

  op_ret = bucket->check_quota(this, quota, size, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "quota exceeded for path=" << path << dendl;
    return op_ret;
  }

  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
  hash.Final(m);
  ceph::bufferlist etag_bl;
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 1, [&](auto iter) {
    iter = buf_to_hex(m, iter);
    *iter++ = '\0';
    return iter;
  });

  /* Create metadata: ETAG. */
  std::map<std::string, ceph::bufferlist> attrs;
  attrs.emplace(RGW_ATTR_ETAG, etag_bl);

  /* Create metadata: ACLs. */
  RGWAccessControlPolicy policy;
  policy.create_default(s->owner.id, s->owner.display_name);
  ceph::bufferlist aclbl;
  policy.encode(aclbl);
  attrs.emplace(RGW_ATTR_ACL, std::move(aclbl));

  /* Create metadata: compression info. */
  if (compressor && compressor->is_compressed()) {
    ceph::bufferlist tmp;
    RGWCompressionInfo cs_info;
    assert(plugin != nullptr);
    // plugin exists when the compressor does
    // coverity[dereference:SUPPRESS]
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = size;
    cs_info.compressor_message = compressor->get_compressor_message();
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    attrs.emplace(RGW_ATTR_COMPRESSION, std::move(tmp));
  }

  /* XXX I don't think bulk upload can support checksums */

  /* Complete the transaction. */
  const req_context rctx{this, s->yield, s->trace.get()};
  op_ret = processor->complete(size, etag_bl.c_str(), nullptr, ceph::real_time(),
			       attrs, rgw::cksum::no_cksum,
			       ceph::real_time() /* delete_at */,
			       nullptr, nullptr, nullptr, nullptr, nullptr,
			       rctx, rgw::sal::FLAG_LOG_OP);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "processor::complete returned op_ret=" << op_ret << dendl;
  }

  return op_ret;
}

void RGWBulkUploadOp::execute(optional_yield y)
{
  ceph::bufferlist buffer(64 * 1024);

  ldpp_dout(this, 20) << "start" << dendl;

  /* Create an instance of stream-abstracting class. Having this indirection
   * allows for easy introduction of decompressors like gzip and bzip2. */
  auto stream = create_stream();
  if (! stream) {
    return;
  }

  /* Handling the $UPLOAD_PATH accordingly to the Swift's Bulk middleware. See: 
   * https://github.com/openstack/swift/blob/2.13.0/swift/common/middleware/bulk.py#L31-L41 */
  std::string bucket_path, file_prefix;
  std::tie(bucket_path, file_prefix) = handle_upload_path(s);

  auto status = rgw::tar::StatusIndicator::create();
  do {
    op_ret = stream->get_exactly(rgw::tar::TAR_BLOCK_SIZE, buffer);
    if (op_ret < 0) {
      ldpp_dout(this, 2) << "cannot read header" << dendl;
      return;
    }

    /* We need to re-interpret the buffer as a TAR block. Exactly two blocks
     * must be tracked to detect out end-of-archive. It occurs when both of
     * them are empty (zeroed). Tracing this particular inter-block dependency
     * is responsibility of the rgw::tar::StatusIndicator class. */
    boost::optional<rgw::tar::HeaderView> header;
    std::tie(status, header) = rgw::tar::interpret_block(status, buffer);

    if (! status.empty() && header) {
      /* This specific block isn't empty (entirely zeroed), so we can parse
       * it as a TAR header and dispatch. At the moment we do support only
       * regular files and directories. Everything else (symlinks, devices)
       * will be ignored but won't cease the whole upload. */
      switch (header->get_filetype()) {
        case rgw::tar::FileType::NORMAL_FILE: {
          ldpp_dout(this, 2) << "handling regular file" << dendl;

          std::string filename;
	  if (bucket_path.empty())
	    filename = header->get_filename();
	  else
	    filename = file_prefix + std::string(header->get_filename());
	  auto body = AlignedStreamGetter(0, header->get_filesize(),
                                          rgw::tar::TAR_BLOCK_SIZE, *stream);
          op_ret = handle_file(filename,
                               header->get_filesize(),
                               body, y);
          if (! op_ret) {
            /* Only regular files counts. */
            num_created++;
          } else {
            failures.emplace_back(op_ret, std::string(filename));
          }
          break;
        }
        case rgw::tar::FileType::DIRECTORY: {
          ldpp_dout(this, 2) << "handling regular directory" << dendl;

          std::string_view dirname = bucket_path.empty() ? header->get_filename() : bucket_path;
          op_ret = handle_dir(dirname, y);
          if (op_ret < 0 && op_ret != -ERR_BUCKET_EXISTS) {
            failures.emplace_back(op_ret, std::string(dirname));
          }
          break;
        }
        default: {
          /* Not recognized. Skip. */
          op_ret = 0;
          break;
        }
      }

      /* In case of any problems with sub-request authorization Swift simply
       * terminates whole upload immediately. */
      if (boost::algorithm::contains(std::initializer_list<int>{ op_ret },
                                     terminal_errors)) {
        ldpp_dout(this, 2) << "terminating due to ret=" << op_ret << dendl;
        break;
      }
    } else {
      ldpp_dout(this, 2) << "an empty block" << dendl;
      op_ret = 0;
    }

    buffer.clear();
  } while (! status.eof());

  return;
}

RGWBulkUploadOp::AlignedStreamGetter::~AlignedStreamGetter()
{
  const size_t aligned_length = length + (-length % alignment);
  ceph::bufferlist junk;

  DecoratedStreamGetter::get_exactly(aligned_length - position, junk);
}

ssize_t RGWBulkUploadOp::AlignedStreamGetter::get_at_most(const size_t want,
                                                          ceph::bufferlist& dst)
{
  const size_t max_to_read = std::min(want, length - position);
  const auto len = DecoratedStreamGetter::get_at_most(max_to_read, dst);
  if (len > 0) {
    position += len;
  }
  return len;
}

ssize_t RGWBulkUploadOp::AlignedStreamGetter::get_exactly(const size_t want,
                                                          ceph::bufferlist& dst)
{
  const auto len = DecoratedStreamGetter::get_exactly(want, dst);
  if (len > 0) {
    position += len;
  }
  return len;
}

int RGWGetAttrs::verify_permission(optional_yield y)
{
  s->object->set_atomic(true);

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  auto iam_action = s->object_key.instance.empty() ?
    rgw::IAM::s3GetObject :
    rgw::IAM::s3GetObjectVersion;

  if (!verify_object_permission(this, s, iam_action)) {
    return -EACCES;
  }

  return 0;
}

void RGWGetAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetAttrs::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0)
    return;

  s->object->set_atomic(true);

  op_ret = s->object->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
        << " ret=" << op_ret << dendl;
    return;
  }

  /* XXX RGWObject::get_obj_attrs() does not support filtering (yet) */
  auto& obj_attrs = s->object->get_attrs();
  if (attrs.size() != 0) {
    /* return only attrs requested */
    for (auto& att : attrs) {
      auto iter = obj_attrs.find(att.first);
      if (iter != obj_attrs.end()) {
	att.second = iter->second;
      }
    }
  } else {
    /* return all attrs */
    for  (auto& att : obj_attrs) {
      attrs.insert(get_attrs_t::value_type(att.first, att.second));;
    }
  }

  return;
 }

int RGWRMAttrs::verify_permission(optional_yield y)
{
  // This looks to be part of the RGW-NFS machinery and has no S3 or
  // Swift equivalent.
  bool perm;
  if (!rgw::sal::Object::empty(s->object.get())) {
    perm = verify_object_permission_no_policy(this, s, RGW_PERM_WRITE);
  } else {
    perm = verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

void RGWRMAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWRMAttrs::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0)
    return;

  s->object->set_atomic(true);

  op_ret = s->object->set_obj_attrs(this, nullptr, &attrs, y, rgw::sal::FLAG_LOG_OP);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to delete obj attrs, obj=" << s->object
		       << " ret=" << op_ret << dendl;
  }
  return;
}

int RGWSetAttrs::verify_permission(optional_yield y)
{
  // This looks to be part of the RGW-NFS machinery and has no S3 or
  // Swift equivalent.
  bool perm;
  if (!rgw::sal::Object::empty(s->object.get())) {
    perm = verify_object_permission_no_policy(this, s, RGW_PERM_WRITE);
  } else {
    perm = verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

void RGWSetAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWSetAttrs::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  if (!rgw::sal::Object::empty(s->object.get())) {
    rgw::sal::Attrs a(attrs);
    op_ret = s->object->set_obj_attrs(this, &a, nullptr, y, rgw::sal::FLAG_LOG_OP);
  } else {
    op_ret = s->bucket->merge_and_store_attrs(this, attrs, y);
  }

} /* RGWSetAttrs::execute() */

void RGWGetObjLayout::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetObjLayout::execute(optional_yield y)
{
}


int RGWConfigBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

void RGWConfigBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWConfigBucketMetaSearch::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "NOTICE: get_params() returned ret=" << op_ret << dendl;
    return;
  }

  s->bucket->get_info().mdsearch_config = mdsearch_config;

  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
        << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}

int RGWGetBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_READ)) {
    return -EACCES;
  }

  return 0;
}

void RGWGetBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

int RGWDelBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

void RGWDelBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDelBucketMetaSearch::execute(optional_yield y)
{
  s->bucket->get_info().mdsearch_config.clear();

  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
        << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}

static int finish_read_permissions(RGWOp *op,
                                   req_state *s,
                                   const bool only_bucket,
                                   int ret)
{
  if (ret >= 0) {
    return ret;
  }

  ldpp_dout(op, 10) << "read_permissions on " << s->bucket << ":"
                    << s->object << " only_bucket=" << only_bucket
                    << " ret=" << ret << dendl;

  if (-ENODATA == ret) {
    ret = -EACCES;
  }

  if (s->auth.identity->is_anonymous() && -EACCES == ret) {
    ret = -EPERM;
  }

  return ret;
}

RGWHandler::~RGWHandler()
{
}

int RGWHandler::init(rgw::sal::Driver* _driver,
                     req_state *_s,
                     rgw::io::BasicClient *cio)
{
  driver = _driver;
  s = _s;

  return 0;
}

int RGWHandler::do_init_permissions(RGWOp& op, optional_yield y)
{
  int ret = rgw_build_bucket_policies(op, driver, s, y);
  if (ret < 0) {
    ldpp_dout(&op, 10) << "init_permissions on " << s->bucket
        << " failed, ret=" << ret << dendl;
    return ret==-ENODATA ? -EACCES : ret;
  }

  rgw_build_iam_environment(s);
  return ret;
}

int RGWHandler::do_read_permissions(RGWOp *op, bool only_bucket, optional_yield y)
{
  if (only_bucket) {
    /* already read bucket info */
    return 0;
  }

#ifdef WITH_RADOSGW_RADOS
  if (RGW_OP_LIST_MULTIPART == op->get_type()) {
    if (const auto ret = static_cast<salad_api::attachment::s3::list_parts&>(*op).observe_permissions(y)) {
      return finish_read_permissions(op, s, only_bucket, *ret);
    }
    salad_integration::bind_compatibility_bucket(*driver, *s);
    salad_integration::bind_compatibility_object(*driver, *s);
  }

  if (const auto features =
        salad_integration::object_metadata_route_features_for(*op, *s)) {
    if (const auto ret =
          salad::rgw::observe_object_permissions(*op, *s, *features, y)) {
      return finish_read_permissions(op, s, only_bucket, *ret);
    }

    salad_integration::bind_compatibility_bucket(*driver, *s);
    salad_integration::bind_compatibility_object(*driver, *s);
  }
#endif

  const auto ret = rgw_build_object_policies(op, driver, s, op->prefetch_data(), y);
  if (0 <= ret) {
    salad_api::attachment::s3::bind_prepared_object_view(*op, *s);
  }
  return finish_read_permissions(op, s, only_bucket, ret);
}

int RGWOp::error_handler(int err_no, string *error_content, optional_yield y) {
  return dialect_handler->error_handler(err_no, error_content, y);
}

int RGWHandler::error_handler(int err_no, string *error_content, optional_yield) {
  // This is the do-nothing error handler
  return err_no;
}

std::ostream& RGWOp::gen_prefix(std::ostream& out) const
{
  // append <dialect>:<op name> to the prefix
  return s->gen_prefix(out) << s->dialect << ':' << name() << ' ';
}

void RGWDefaultResponseOp::send_response() {
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s);
}

void RGWGetClusterStat::execute(optional_yield y)
{
  op_ret = driver->cluster_stat(stats_op);
}

void rgw_slo_entry::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("path", path, obj);
  JSONDecoder::decode_json("etag", etag, obj);
  JSONDecoder::decode_json("size_bytes", size_bytes, obj);
}

int get_decrypt_filter(
  std::unique_ptr<RGWGetObj_Filter>* filter,
  RGWGetObj_Filter* cb,
  req_state* s,
  std::map<std::string, bufferlist>& attrs,
  bufferlist* manifest_bl,
  std::map<std::string, std::string>* crypt_http_responses,
  bool copy_source,
  uint32_t part_num,
  off_t encrypted_total_size,
  const rgw_crypt_src_identity* src_identity)
{
  std::unique_ptr<BlockCrypt> block_crypt;
  int res = rgw_s3_prepare_decrypt(s, s->yield, attrs, &block_crypt,
                                   crypt_http_responses, copy_source, part_num,
                                   src_identity);
  if (res < 0) {
    return res;
  }
  if (block_crypt == nullptr) {
    return 0;
  }

  // GET tolerates malformed key metadata, but never uses a partially decoded vector.
  auto part_keys = rgw_crypt_read_part_keys(s, attrs).value_or(
    std::vector<std::pair<uint32_t, std::string>> {});

  /*
   * GET ?partNumber=N receives the full pair vector; reduce it to the requested
   * part so the salt/key derivation is correct and the vector matches the
   * single-part manifest.
   */
  if (part_num > 0 && !part_keys.empty()) {
    size_t idx = part_keys.size();
    for (size_t k = 0; k < part_keys.size(); k++) {
      if (part_keys[k].first == static_cast<uint32_t>(part_num)) { idx = k; break; }
    }
    if (idx == part_keys.size()) {
      return -ERR_INVALID_PART;
    }
    auto sel = std::move(part_keys[idx]);
    part_keys.clear();
    part_keys.push_back(std::move(sel));
  }

  /*
   * No CRYPT_PART_NUMS attr but a part was requested: derive from part_num with
   * an empty salt.
   */
  if (part_keys.empty() && part_num > 0) {
    part_keys.push_back({static_cast<uint32_t>(part_num), {}});
  }

  auto decoded_parts = rgw_crypt_read_part_lengths(s, attrs, manifest_bl);
  if (!decoded_parts) {
    return decoded_parts.error();
  }
  auto parts_len = std::move(*decoded_parts);

  /**
   * For AEAD ciphers (GCM), we need encrypted_total_size to properly clamp
   * range requests to the actual on-disk object size. AEAD ciphers expand
   * data (block_size != encrypted_block_size due to auth tags).
   *
   * Derivation priority:
   *   1. parts_len sum - most accurate, already in encrypted domain
   *   2. CRYPT_ORIGINAL_SIZE - convert plaintext to encrypted size
   *
   * Skip derivation for compressed objects: compression changes the input
   * to encryption, so plaintext_to_encrypted(ORIGINAL_SIZE) would be wrong.
   * Compressed objects rely on the decompression filter for size handling.
   */
  if (encrypted_total_size == 0 &&
      block_crypt->get_block_size() != block_crypt->get_encrypted_block_size()) {
    if (!parts_len.empty()) {
      for (uint64_t part_len : parts_len) {
        encrypted_total_size += part_len;
      }
    } else if (!attrs.count(RGW_ATTR_COMPRESSION)) {
      uint64_t orig_size = 0;
      if (rgw_get_aead_original_size(s, attrs, &orig_size)) {
        encrypted_total_size = aead_plaintext_to_encrypted_size(orig_size);
      }
    }
  }

  const bool has_compression = attrs.count(RGW_ATTR_COMPRESSION);
  *filter = std::make_unique<RGWGetObj_BlockDecrypt>(
      s, s->cct, cb, std::move(block_crypt),
      std::move(parts_len), std::move(part_keys), encrypted_total_size,
      has_compression, s->yield);
  return 0;
}
