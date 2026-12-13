// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "policy.h"

#include "common/ceph_context.h"
#include "common/dout_fmt.h"
#include "include/scope_guard.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_tag.h"
#ifdef WITH_RADOSGW_RADOS
 #include "salad/attachment/rados/rgw_object_acl.h"
#endif

#include <cerrno>
#include <iterator>
#include <tuple>
#include <utility>

namespace ceph::salad::domain::rgw {

std::optional<int> prepare_bucket_iam_tags(const DoutPrefixProvider& dpp, req_state& state)
{
  if (!std::get<1>(rgw_check_policy_condition(&dpp, &state, false))) {
    return std::nullopt;
  }

  return add_iam_tags(state, state.tagset, state.env, state.bucket_attrs, false, true);
}

int authorize_bucket(const DoutPrefixProvider& dpp, req_state& state, const std::uint64_t action)
{
  // Other operations leave tag-decode errors to the existing IAM/ACL decision:
  std::ignore = prepare_bucket_iam_tags(dpp, state);
  return verify_bucket_permission(&dpp, &state, action) ? 0 : -EACCES;
}

namespace {

template <typename Decision>
int with_object_tags(const DoutPrefixProvider& dpp, req_state& state,
  const std::map<std::string, ceph::buffer::list>& attrs, Decision&& decide)
{
  const auto object_tag = [](const auto& fact) {
    return fact.first.starts_with("s3:ExistingObjectTag/") ||
      fact.first.starts_with("s3:ResourceTag/");
  };
  native::IAM::Environment saved;
  for (auto it = std::begin(state.env); std::end(state.env) != it;) {
    const auto current = it++;
    if (object_tag(*current)) { saved.insert(state.env.extract(current)); }
  }
  // Permission evaluation is synchronous; restore enclosing facts before any caller yields:
  const auto restore = make_scope_guard([&state, &saved, &object_tag] {
    std::erase_if(state.env, object_tag);
    state.env.merge(saved);
  });
  const auto [existing, resource] = rgw_check_policy_condition(&dpp, &state);
  if (existing || resource) {
    RGWObjTags tags;
    if (const auto status = add_iam_tags(dpp, tags, state.env, attrs, existing, resource);
        status < 0) { return status; }
  }

  return std::forward<Decision>(decide)();
}

} // anonymous namespace

int authorize_object_delete(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs)
{
  return with_object_tags(dpp, state, attrs, [&] {
    return verify_bucket_permission(&dpp, &state, native::ARN {object}, native::IAM::s3DeleteObject)
      ? 0 : -EACCES;
  });
}

int authorize_object_read(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs,
  const RGWAccessControlPolicy& acl)
{
  return with_object_tags(dpp, state, attrs, [&] {
    const auto action = object.key.instance.empty()
      ? native::IAM::s3GetObject : native::IAM::s3GetObjectVersion;
    return verify_object_permission(&dpp, &state, object, state.user_acl, state.bucket_acl,
      acl, state.iam_policy, state.iam_identity_policies, state.session_policies, action) ? 0 : -EACCES;
  });
}

int authorize_object_read(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs)
{
  RGWAccessControlPolicy acl;
  if (const auto status = read_acl(dpp, attrs, state.bucket_owner.id, acl,
      state.bucket_owner.display_name); status < 0) { return status; }

  return authorize_object_read(dpp, state, object, attrs, acl);
}

void add_acl_conditions(req_state& state)
{
  state.env.emplace("s3:x-amz-acl", state.canned_acl);
  if (!state.has_acl_header) { return; }

  static constexpr std::pair<const char *, const char *> headers[] {
    {"HTTP_X_AMZ_GRANT_READ", "s3:x-amz-grant-read"},
    {"HTTP_X_AMZ_GRANT_WRITE", "s3:x-amz-grant-write"},
    {"HTTP_X_AMZ_GRANT_READ_ACP", "s3:x-amz-grant-read-acp"},
    {"HTTP_X_AMZ_GRANT_WRITE_ACP", "s3:x-amz-grant-write-acp"},
    {"HTTP_X_AMZ_GRANT_FULL_CONTROL", "s3:x-amz-grant-full-control"}
  };
  for (const auto& [header, condition] : headers) {
    if (const auto value = state.info.env->get(header)) {
      state.env.emplace(condition, value);
    }
  }
}

int create_s3_acl(req_state& state, native::sal::Driver *driver,
  RGWAccessControlPolicy& policy, const ACLOwner& owner)
{
  if (state.has_acl_header) {
#ifdef WITH_RADOSGW_RADOS
    if (state.salad_native_bucket && !state.bucket) {
      return native::salad::integration::object_acl_policy_for(
        state, state.penv.salad_rados->get(), state, owner, {}, policy, state.yield);
    }
#endif
    if (!state.canned_acl.empty()) { return -ERR_INVALID_REQUEST; }
    return native::s3::create_policy_from_headers(&state, state.yield, driver, owner,
      *state.info.env, policy);
  }
  return native::s3::create_canned_acl(owner, state.bucket_owner,
    state.bucket_object_ownership, state.canned_acl, policy, state.err.message);
}

int validate_acl_update(const DoutPrefixProvider& dpp, req_state& state,
  const ACLOwner& existing_owner, const RGWAccessControlPolicy& policy)
{
  const auto& next_owner = policy.get_owner();
  if (!existing_owner.empty() && existing_owner.id != next_owner.id &&
      !(state.auth.identity->is_owner_of(existing_owner.id) &&
        state.auth.identity->is_owner_of(next_owner.id))) {
    state.err.message = "Cannot modify ACL Owner";
    return -EPERM;
  }

  const auto configured = state.cct->_conf->rgw_acl_grants_max_num;
  const auto maximum = configured < 0 ? 100 : configured;
  const auto count = policy.get_acl().get_grant_map().size();
  if (std::cmp_greater(count, maximum)) {
    ldpp_dout(&dpp, 4) << "An acl can have up to " << maximum
      << " grants, request acl grants num: " << count << dendl;
    state.err.message = "The request is rejected, because the acl grants number you requested is larger than the maximum "
      + std::to_string(maximum) + " grants allowed in an acl.";
    return -ERR_LIMIT_EXCEEDED;
  }
  return 0;
}

int decode_acl(const DoutPrefixProvider& dpp, const ceph::buffer::list& encoded,
               RGWAccessControlPolicy& policy)
{
  try
   {
    auto position = encoded.cbegin();
    policy.decode(position);
   }
  catch (const ceph::buffer::error&)
   {
    ldpp_dout_fmt(&dpp, 0, "ERROR: could not decode policy, caught buffer::error");
    return -EIO;
   }

  if (dpp.get_cct()->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(&dpp, 15) << "Read AccessControlPolicy";
    native::s3::write_policy_xml(policy, *_dout);
    *_dout << dendl;
  }

  return 0;
}

int read_acl(const DoutPrefixProvider& dpp,
             const std::map<std::string, ceph::buffer::list>& attrs,
             const rgw_owner& owner, RGWAccessControlPolicy& policy,
             const std::string& display_name)
{
  if (const auto found = attrs.find(RGW_ATTR_ACL); attrs.end() != found) {
    return decode_acl(dpp, found->second, policy);
  }

  ldpp_dout_fmt(&dpp, 0, "WARNING: couldn't find acl header, generating default");
  policy.create_default(owner, display_name);

  return 0;
}

int missing_object_result(const DoutPrefixProvider& dpp, req_state& state,
  const RGWBucketInfo& bucket, const std::map<std::string, ceph::buffer::list>& attrs,
  const boost::optional<native::IAM::Policy>& policy, const std::string& object_name)
{
  RGWAccessControlPolicy bucket_policy;
  if (const auto ret = read_acl(dpp, attrs, bucket.owner, bucket_policy); ret < 0) {
    return ret;
  }
  if (state.auth.identity->is_admin()) {
    return -ENOENT;
  }

  state.env.emplace("s3:prefix", object_name);
  if (verify_bucket_permission(&dpp, &state, bucket.bucket, state.user_acl,
      bucket_policy, policy, state.iam_identity_policies, state.session_policies,
      native::IAM::s3ListBucket)) {
    return -ENOENT;
  }

  return -EACCES;
}

void send_acl_response(RGWOp& operation, const std::string_view encoded)
{
  auto& state = *operation.get_req_state();
  if ("s3" != state.dialect) {
    return;
  }
  if (const auto ret = operation.get_ret(); ret) {
    set_req_state_err(&state, ret);
  }
  dump_errno(&state);
  dump_start(&state);
  // end_header() flushes the optional XML declaration once. HEAD advertises the
  // complete GET representation and sends no body; GET needs no buffering copy.
  end_header(&state, &operation, to_mime_type(state.format),
    encoded.size() + state.formatter->get_len());
  if (OP_HEAD != state.op) {
    dump_body(&state, encoded.data(), encoded.size());
  }
}

PublicAccessBlockConfiguration read_public_access(
  const std::map<std::string, ceph::buffer::list>& attrs)
{
  if (const auto found = attrs.find(RGW_ATTR_PUBLIC_ACCESS); attrs.end() != found) {
    try
     {
      PublicAccessBlockConfiguration configuration;
      auto position = found->second.cbegin();
      configuration.decode(position);

      return configuration;
     }
    catch (const ceph::buffer::error&)
     {}
  }

  return {};
}

int add_iam_tags(const DoutPrefixProvider& dpp, RGWObjTags& tags, native::IAM::Environment& env,
                 const ceph::buffer::list& encoded, const bool existing_object, const bool resource)
{
  try
   {
    auto position = encoded.cbegin();
    tags.decode(position);
   }
  catch (const ceph::buffer::error&)
   {
    ldpp_dout_fmt(&dpp, 0, "ERROR: caught buffer::error, couldn't decode TagSet");
    return -EIO;
   }

  for (const auto& [name, value] : tags.get_tags()) {
    if (existing_object) {
      env.emplace("s3:ExistingObjectTag/" + name, value);
    }

    if (resource) {
      env.emplace("s3:ResourceTag/" + name, value);
    }
  }

  return 0;
}

int add_iam_tags(const DoutPrefixProvider& dpp, RGWObjTags& tags, native::IAM::Environment& env,
                 const std::map<std::string, ceph::buffer::list>& attrs,
                 const bool existing_object, const bool resource)
{
  if (const auto found = attrs.find(RGW_ATTR_TAGS); attrs.end() != found) {
    return add_iam_tags(dpp, tags, env, found->second, existing_object, resource);
  }

  return 0;
}

int add_iam_tags(const DoutPrefixProvider& dpp, req_state& state, native::sal::Object& object,
                 const bool existing_object, const bool resource)
{
  object.set_atomic(true);
  if (const auto status = object.get_obj_attrs(state.yield, &dpp); status < 0) {
    return status;
  }
  return add_iam_tags(dpp, state.tagset, state.env, object.get_attrs(), existing_object, resource);
}

} // namespace ceph::salad::domain::rgw
