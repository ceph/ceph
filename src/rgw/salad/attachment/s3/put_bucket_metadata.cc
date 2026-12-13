// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "put_bucket_metadata.h"

#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_zone.h"
#include "salad/implementation/bucket_versioning.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/tagging.h"

#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_bucket_public_access.h"
#include "salad/attachment/rados/rgw_bucket_tags.h"
#include "salad/attachment/rados/rgw_bucket_versioning.h"
#endif

#include <functional>
#include <utility>

namespace rgw::salad::attachment::s3 {

namespace {

struct versioning_input
{
  std::string status;
  std::optional<std::string> mfa;

  void decode_xml(XMLObj* object)
  {
    RGWXMLDecoder::decode_xml("Status", status, object);
    std::string value;
    if (RGWXMLDecoder::decode_xml("MfaDelete", value, object)) {
      mfa.emplace(std::move(value));
    }
  }

};

} // namespace

int put_bucket_tagging::verify_permission(optional_yield)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3PutBucketTagging);
}

std::optional<RGWObjTags> put_bucket_tagging::prepare_request(optional_yield y)
{
  auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size);
  if (!body) {
    op_ret = body.error();
    return std::nullopt;
  }
  RGWObjTags tags {50};
  op_ret = domain::rgw::parse_tagging_request(*body, tags);
  if (op_ret < 0) {
    return std::nullopt;
  }
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
    &*body, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    return std::nullopt;
  }
  return tags;
}

#ifdef WITH_RADOSGW_RADOS
void put_bucket_tagging::execute_native(const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  const auto tags = prepare_request(y);
  if (!tags) {
    return;
  }

  const auto updated = integration::update_rados_bucket_tags(*this, s->penv.salad_rados->get(),
    {*s->salad_native_bucket, s->bucket_attrs, std::cref(*tags)}, y, binding);
  op_ret = updated ? 0 : updated.error();
}
#endif

void put_bucket_tagging::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

int put_public_access_block::verify_permission(optional_yield)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3PutBucketPublicAccessBlock);
}

std::optional<PublicAccessBlockConfiguration> put_public_access_block::prepare_request(
  optional_yield y)
{
  auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size);
  if (!body) {
    op_ret = body.error();
    return std::nullopt;
  }
  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    op_ret = -EINVAL;
    return std::nullopt;
  }
  if (!parser.parse(body->c_str(), body->length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return std::nullopt;
  }
  PublicAccessBlockConfiguration configuration;
  try
   {
    RGWXMLDecoder::decode_xml("PublicAccessBlockConfiguration", configuration, &parser, true);
   }
  catch (const RGWXMLDecoder::err&)
   {
    op_ret = -ERR_MALFORMED_XML;
    return std::nullopt;
   }
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
    &*body, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    return std::nullopt;
  }
  return configuration;
}

#ifdef WITH_RADOSGW_RADOS
void put_public_access_block::execute_native(const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  const auto configuration = prepare_request(y);
  if (!configuration) {
    return;
  }

  const auto updated = integration::update_rados_bucket_public_access(*this, s->penv.salad_rados->get(),
    {*s->salad_native_bucket, s->bucket_attrs, integration::bucket_public_access_for(*configuration)},
    y, binding);
  op_ret = updated ? 0 : updated.error();
}
#endif

void put_public_access_block::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

int put_bucket_versioning::verify_permission(optional_yield)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3PutBucketVersioning);
}

void put_bucket_versioning::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

int put_bucket_versioning::reject(const operation::bucket_versioning_rejection rejection)
{
  if (operation::bucket_versioning_rejection::object_lock_requires_versioning == rejection) {
    s->err.message = "bucket versioning cannot be disabled on buckets with object lock enabled";
    return -ERR_INVALID_BUCKET_STATE;
  }
  return -ERR_MFA_REQUIRED;
}

std::optional<operation::bucket_versioning_change> put_bucket_versioning::prepare_request(
  const RGWBucketInfo *bucket, optional_yield y)
{
  auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size);
  if (!body) {
    op_ret = body.error();
    return std::nullopt;
  }
  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    op_ret = -EIO;
    return std::nullopt;
  }
  versioning_input input;
  try
   {
    if (!parser.parse(body->c_str(), body->length(), 1) ||
        !RGWXMLDecoder::decode_xml("VersioningConfiguration", input, &parser)) {
      op_ret = -EINVAL;
      return std::nullopt;
    }
   }
  catch (const RGWXMLDecoder::err&)
   {
    op_ret = -EINVAL;
    return std::nullopt;
   }
  if ((input.status != "Enabled" && input.status != "Suspended") ||
      (input.mfa && *input.mfa != "Enabled" && *input.mfa != "Disabled")) {
    op_ret = -EINVAL;
    return std::nullopt;
  }
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return std::nullopt;
  }
  const operation::bucket_versioning_change change {
    .state = input.status == "Enabled" ? operation::bucket_versioning_state::enabled
      : operation::bucket_versioning_state::suspended,
    .mfa_delete = input.mfa ? std::optional {*input.mfa == "Enabled"} : std::nullopt
  };
  const auto plan = operation::plan_bucket_versioning_change(
    domain::rgw::bucket_versioning_snapshot_for(*bucket), change, s->mfa_verified);
  if (!plan) {
    op_ret = reject(plan.error());
    return std::nullopt;
  }
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
    &*body, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    return std::nullopt;
  }
  return change;
}

#ifdef WITH_RADOSGW_RADOS
void put_bucket_versioning::execute_native(optional_yield y)
{
  const auto change = prepare_request(s->salad_native_bucket.get(), y);
  if (!change) {
    return;
  }

  const auto updated = integration::update_rados_bucket_versioning(*this, s->penv.salad_rados->get(),
    {*s->salad_native_bucket, s->bucket_attrs, *change, s->mfa_verified}, y);
  op_ret = updated ? 0 : updated.error();
}
#endif

void put_bucket_versioning::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

} // namespace rgw::salad::attachment::s3
