// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "put_object_metadata.h"

#include "common/Clock.h"
#include "rgw_rest.h"
#include "salad/implementation/object_mutation.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/tagging.h"

#include <boost/algorithm/string/predicate.hpp>

namespace rgw::salad::attachment::s3 {

namespace {

int check_retention(req_state& state, const rgw::sal::Attrs& attrs,
  const RGWObjectRetention& next, const bool bypass)
{
  const auto found = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  if (found == attrs.end()) { return 0; }
  RGWObjectRetention prior;
  try
   {
    auto position = found->second.cbegin();
    prior.decode(position);
   }
  catch (const buffer::error&)
   {
    return -EIO;
   }
  if (ceph::real_clock::to_time_t(next.get_retain_until_date()) <
      ceph::real_clock::to_time_t(prior.get_retain_until_date())) {
    if (prior.get_mode() != "GOVERNANCE" || !bypass) {
      state.err.message = "proposed retain-until date shortens an existing retention period and governance bypass check failed";
      return -EACCES;
    }
    return 0;
  }
  if (prior.get_mode() == next.get_mode()) { return 0; }
  if (next.get_mode() == "GOVERNANCE") {
    state.err.message = "can't change retention mode from COMPLIANCE to GOVERNANCE";
    return -EACCES;
  }
  if (!bypass) {
    state.err.message = "can't change retention mode from GOVERNANCE without governance bypass";
    return -EACCES;
  }
  return 0;
}

} // namespace

template<object_metadata_field Field>
int put_object_metadata<Field>::verify_permission(const optional_yield y)
{
  constexpr auto tagging = Field == object_metadata_field::tagging;
  if constexpr (tagging) {
    if (!requested_tags) {
      auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size);
      if (!body) { return body.error(); }
      RGWObjTags tags;
      if (const auto status = domain::rgw::parse_tagging_request(*body, tags); status < 0) {
        return status;
      }
      domain::rgw::add_request_tags(*s, tags);
      requested_tags.emplace(std::move(tags));
    }
  }

  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s, tagging);
  if (!has_salad_metadata_result() && (existing_tags || (!tagging && resource_tags))) {
    std::ignore = domain::rgw::add_iam_tags(*this, *s, *s->object,
      existing_tags, !tagging && resource_tags);
  }
  if constexpr (tagging) {
    if (resource_tags) { rgw_iam_add_buckettags(this, s); }
  }
  const auto action = tagging ? s->object_key.instance.empty()
    ? IAM::s3PutObjectTagging : IAM::s3PutObjectVersionTagging
    : Field == object_metadata_field::retention ? IAM::s3PutObjectRetention : IAM::s3PutObjectLegalHold;
  if (!verify_object_permission(this, s, s->object_key, action)) { return -EACCES; }
  if constexpr (Field == object_metadata_field::retention) {
    const auto header = s->info.env->get("HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION");
    bypass_authorized = header && boost::algorithm::iequals(url_decode(header), "true") &&
      verify_object_permission(this, s, s->object_key, IAM::s3BypassGovernanceRetention);
  }
  return 0;
}

template<object_metadata_field Field>
void put_object_metadata<Field>::pre_exec()
{
  if constexpr (Field != object_metadata_field::tagging) { rgw_bucket_object_pre_exec(s); }
}

template<object_metadata_field Field>
void put_object_metadata<Field>::execute(optional_yield y)
{
  if constexpr (Field != object_metadata_field::tagging) {
    if (!s->get_bucket_info()->obj_lock_enabled()) {
      s->err.message = Field == object_metadata_field::retention
        ? "object retention can't be set if bucket object lock not configured"
        : "object legal hold can't be set if bucket object lock not enabled";
      op_ret = -ERR_INVALID_REQUEST;
      return;
    }
  }
  bufferlist encoded;
  std::optional<RGWObjectRetention> retention;
  if constexpr (Field == object_metadata_field::tagging) {
    if (!requested_tags) { op_ret = -EIO; return; }
    requested_tags->encode(encoded);
  }
  if constexpr (Field != object_metadata_field::tagging) {
    auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size);
    if (!body) { op_ret = body.error(); return; }
    RGWXMLDecoder::XMLParser parser;
    if (!parser.init()) { op_ret = -EINVAL; return; }
    if (!parser.parse(body->c_str(), body->length(), 1)) { op_ret = -ERR_MALFORMED_XML; return; }
    try
     {
      if constexpr (Field == object_metadata_field::retention) {
        retention.emplace();
        RGWXMLDecoder::decode_xml("Retention", *retention, &parser, true);
        if (ceph::real_clock::to_time_t(retention->get_retain_until_date()) < ceph_clock_now()) {
          s->err.message = "the retain-until date must be in the future";
          op_ret = -EINVAL;
          return;
        }
        retention->encode(encoded);
      }
      if constexpr (Field == object_metadata_field::legal_hold) {
        RGWObjectLegalHold hold;
        RGWXMLDecoder::decode_xml("LegalHold", hold, &parser, true);
        hold.encode(encoded);
      }
     }
    catch (const RGWXMLDecoder::err&)
     {
      op_ret = -ERR_MALFORMED_XML;
      return;
     }
  }
  const auto* attrs = [&]() -> const rgw::sal::Attrs* {
#ifdef WITH_RADOSGW_RADOS
    if (salad_metadata) { return &salad_metadata->attrs; }
#endif
    if (rgw::sal::Object::empty(s->object.get())) { op_ret = -EINVAL; return nullptr; }
    op_ret = s->object->get_obj_attrs(y, this);
    return op_ret < 0 ? nullptr : &s->object->get_attrs();
  }();
  if (!attrs) { return; }
  if constexpr (Field == object_metadata_field::retention) {
    op_ret = check_retention(*s, *attrs, *retention, bypass_authorized);
    if (op_ret < 0) { return; }
  }
  const auto attribute = Field == object_metadata_field::tagging ? RGW_ATTR_TAGS
    : Field == object_metadata_field::retention ? RGW_ATTR_OBJECT_RETENTION : RGW_ATTR_OBJECT_LEGAL_HOLD;
#ifdef WITH_RADOSGW_RADOS
  if (salad_metadata) {
    op_ret = domain::rgw::mutate_object_attribute(
      *this, driver, *s, *salad_metadata, attribute, std::move(encoded), y);
    if constexpr (Field == object_metadata_field::tagging) {
      if (op_ret == -ECANCELED) { op_ret = -ERR_OPERATION_ABORTED; }
    }
    return;
  }
#endif
  op_ret = domain::rgw::log_object_mutation(*this, driver, *s, *s->object, y);
  if (op_ret < 0) { return; }
  if constexpr (Field == object_metadata_field::tagging) { s->object->set_atomic(true); }
  op_ret = s->object->modify_obj_attrs(attribute, encoded, y, this);
  if constexpr (Field == object_metadata_field::tagging) {
    if (op_ret == -ECANCELED) { op_ret = -ERR_OPERATION_ABORTED; }
  }
}

template<object_metadata_field Field>
void put_object_metadata<Field>::send_response()
{
  if (op_ret) { set_req_state_err(s, op_ret); }
  dump_errno(s);
  if constexpr (Field == object_metadata_field::tagging) {
    end_header(s, this, to_mime_type(s->format));
    dump_start(s);
    return;
  }
  end_header(s, this);
}

template class put_object_metadata<object_metadata_field::tagging>;
template class put_object_metadata<object_metadata_field::retention>;
template class put_object_metadata<object_metadata_field::legal_hold>;

} // namespace rgw::salad::attachment::s3
