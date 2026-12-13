// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "bucket_policy_status.h"

#include "rgw_rest.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int bucket_policy_status::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketPolicyStatus);
}

void bucket_policy_status::execute(optional_yield y)
{
  public_policy = (s->iam_policy && IAM::is_public(this, *s->iam_policy)) ||
                  s->bucket_acl.is_public(this);
}

void bucket_policy_status::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  s->formatter->open_object_section_in_ns("PolicyStatus", XMLNS_AWS_S3);
  // Preserve the lowercase boolean representation expected by S3 clients.
  s->formatter->dump_bool("IsPublic", public_policy);
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
