// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_acl.h"

#include "rgw_acl_s3.h"
#include "rgw_rest.h"
#include "salad/implementation/policy.h"

#include <cerrno>
#include <sstream>
#include <utility>

namespace rgw::salad::attachment::s3 {

int get_bucket_acl::verify_permission(optional_yield y)
{
  if (!s->bucket_exists) {
    return -ERR_NO_SUCH_BUCKET;
  }
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketAcl);
}

void get_bucket_acl::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void get_bucket_acl::execute(optional_yield y)
{
  // Swift's ACL operation has no response body.
  if ("s3" != s->dialect) {
    return;
  }

  std::ostringstream out;
  rgw::s3::write_policy_xml(s->bucket_acl, out);
  encoded = std::move(out).str();
}

void get_bucket_acl::send_response()
{
  domain::rgw::send_acl_response(*this, encoded);
}

} // namespace rgw::salad::attachment::s3
