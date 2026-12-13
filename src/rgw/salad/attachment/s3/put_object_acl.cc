// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "put_object_acl.h"

#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "salad/implementation/object_mutation.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/request_admission.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_object_acl.h"
#endif

namespace rgw::salad::attachment::s3 {

void put_object_acl::init(rgw::sal::Driver *driver, req_state *state, RGWHandler *handler)
{
  RGWObjectMetadataMutation::init(driver, state, handler);
  if ("s3" != state->dialect) { return; }

  if (const auto canned = state->info.env->get("HTTP_X_AMZ_ACL");
      canned && state->canned_acl.empty()) {
    state->canned_acl = canned;
  }
  state->has_acl_header = state->has_acl_header ||
    state->info.env->exists_prefix("HTTP_X_AMZ_GRANT");
}

int put_object_acl::verify_permission(optional_yield)
{
  domain::rgw::add_acl_conditions(*s);
  if (!has_salad_metadata_result() && !rgw::sal::Object::empty(s->object.get())) {
    const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s);
    if (existing_tags || resource_tags) {
      std::ignore = domain::rgw::add_iam_tags(*this, *s, *s->object, existing_tags, resource_tags);
    }
  }
  const auto action = s->object_key.instance.empty()
    ? IAM::s3PutObjectAcl : IAM::s3PutObjectVersionAcl;
  return verify_object_permission(this, s, s->object_key, action) ? 0 : -EACCES;
}

void put_object_acl::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void put_object_acl::execute(optional_yield y)
{
  if (s->bucket_object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
    s->err.message = "Cannot set ACLs when ObjectOwnership is BucketOwnerEnforced.";
    op_ret = -ERR_ACLS_NOT_SUPPORTED;
    return;
  }

  auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size,
    "s3" == s->dialect ? domain::rgw::request_body::optional : domain::rgw::request_body::required);
  if (!body) {
    op_ret = body.error();
    if (-ERANGE == op_ret) {
      op_ret = -ERR_MALFORMED_XML;
      s->err.message = "The XML you provided was larger than the maximum " +
        std::to_string(s->cct->_conf->rgw_max_put_param_size) + " bytes allowed.";
    }
    return;
  }
  if (!s->canned_acl.empty() && body->length()) { op_ret = -EINVAL; return; }

  const auto& owner = s->object_acl.get_owner();
  RGWAccessControlPolicy policy;
  const auto parse = [&] {
#ifdef WITH_RADOSGW_RADOS
    if (salad_metadata) {
      return integration::object_acl_policy_for(*this, s->penv.salad_rados->get(), *s,
        owner, {body->c_str(), body->length()}, policy, y);
    }
#endif
    if (!s->canned_acl.empty() || s->has_acl_header) {
      // Swift's XML ACL extension has no S3 canned/header policy conversion:
      if ("s3" != s->dialect) { return 0; }
      return domain::rgw::create_s3_acl(*s, driver, policy, owner);
    }
    return rgw::s3::parse_policy(this, y, driver,
      {body->c_str(), body->length()}, policy, s->err.message);
  };
  op_ret = parse();
  if (op_ret < 0) { return; }
  op_ret = domain::rgw::validate_acl_update(*this, *s, owner, policy);
  if (op_ret < 0) { return; }
  if (s->public_access_block.BlockPublicAcls && policy.is_public(this)) {
    op_ret = -EACCES;
    return;
  }

  bufferlist encoded;
  policy.encode(encoded);
#ifdef WITH_RADOSGW_RADOS
  if (salad_metadata) {
    op_ret = domain::rgw::mutate_object_attribute(
      *this, driver, *s, *salad_metadata, RGW_ATTR_ACL, std::move(encoded), y);
    if (-ECANCELED == op_ret) { op_ret = -ERR_OPERATION_ABORTED; }
    return;
  }
#endif
  if (rgw::sal::Object::empty(s->object.get())) { op_ret = -EINVAL; return; }
  op_ret = domain::rgw::log_object_mutation(*this, driver, *s, *s->object, y);
  if (op_ret < 0) { return; }
  s->object->set_atomic(true);
  op_ret = s->object->modify_obj_attrs(RGW_ATTR_ACL, encoded, y, this);
  if (-ECANCELED == op_ret) { op_ret = -ERR_OPERATION_ABORTED; }
}

void put_object_acl::send_response()
{
  if ("s3" != s->dialect) { return; }
  if (op_ret) { set_req_state_err(s, op_ret); }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

} // namespace rgw::salad::attachment::s3
