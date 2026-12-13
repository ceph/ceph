// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_versioning.h"

#include "rgw_rest.h"
#include "salad/implementation/bucket_versioning.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_versioning::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketVersioning);
}

void get_bucket_versioning::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void get_bucket_versioning::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }
  versioning = domain::rgw::bucket_versioning_snapshot_for(*s->get_bucket_info());
}

void get_bucket_versioning::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  s->formatter->open_object_section_in_ns("VersioningConfiguration", XMLNS_AWS_S3);
  if (operation::versioned(versioning)) {
    s->formatter->dump_string("Status",
      operation::versioning_enabled(versioning) ? "Enabled" : "Suspended");
    s->formatter->dump_string("MfaDelete", versioning.mfa_delete ? "Enabled" : "Disabled");
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
