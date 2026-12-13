// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "delete_object_tagging.h"

#include "rgw_rest.h"
#include "salad/implementation/object_mutation.h"
#include "salad/implementation/policy.h"

namespace rgw::salad::attachment::s3 {

void delete_object_tagging::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

int delete_object_tagging::verify_permission(optional_yield y)
{
  if (rgw::sal::Object::empty(s->object.get()) && !has_salad_metadata_result()) {
    return 0;
  }
  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s);
  if ((existing_tags || resource_tags) && !has_salad_metadata_result()) {
    std::ignore = domain::rgw::add_iam_tags(*this, *s, *s->object, existing_tags, resource_tags);
  }
  const auto action = s->object_key.instance.empty()
    ? IAM::s3DeleteObjectTagging : IAM::s3DeleteObjectVersionTagging;
  return verify_object_permission(this, s, s->object_key, action) ? 0 : -EACCES;
}

void delete_object_tagging::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (salad_metadata) {
    op_ret = domain::rgw::mutate_object_attribute(
      *this, driver, *s, *salad_metadata, RGW_ATTR_TAGS, std::nullopt, y);
    return;
  }
#endif
  if (rgw::sal::Object::empty(s->object.get())) {
    return;
  }
  op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    return;
  }
  op_ret = domain::rgw::log_object_mutation(*this, driver, *s, *s->object, y);
  if (op_ret < 0) {
    return;
  }
  op_ret = s->object->delete_obj_attrs(this, RGW_ATTR_TAGS, y);
}

void delete_object_tagging::send_response()
{
  if (!op_ret) {
    op_ret = STATUS_NO_CONTENT;
  }
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

} // namespace rgw::salad::attachment::s3
