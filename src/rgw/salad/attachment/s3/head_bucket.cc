// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "head_bucket.h"

#include "rgw_rest.h"
#include "rgw_sal.h"
#include "salad/implementation/bucket_quota.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int head_bucket::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3ListBucket);
}

void head_bucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void head_bucket::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }
  if (!user) {
    // Enclosing authentication services supply their already loaded user here.
    user = &s->user->get_info();
  }
}

void head_bucket::send_response()
{
  if (0 <= op_ret) {
    domain::rgw::dump_bucket_quota_headers(*s, *user);
  }
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
  dump_start(s);
}

} // namespace rgw::salad::attachment::s3
