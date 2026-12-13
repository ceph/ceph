// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_policy.h"

#include "common/dout.h"
#include "rgw_rest.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_policy::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_root_of(s->bucket_owner.id) &&
      !s->bucket_attrs.contains(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS)) {
    return 0;
  }
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketPolicy);
}

void get_bucket_policy::execute(optional_yield y)
{
  const auto attribute = s->bucket_attrs.find(RGW_ATTR_IAM_POLICY);
  if (attribute == s->bucket_attrs.end() || attribute->second.length() == 0) {
    op_ret = -ERR_NO_SUCH_BUCKET_POLICY;
    s->err.message = "The bucket policy does not exist";
    ldpp_dout(this, 20) << s->err.message << ", bucket=" << s->bucket_name << dendl;
    return;
  }
  policy = &attribute->second;
}

void get_bucket_policy::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, "application/json");
  if (policy) {
    dump_body(s, *policy);
  } else {
    dump_body(s, "", 0);
  }
}

} // namespace rgw::salad::attachment::s3
