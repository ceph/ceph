// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_location.h"

#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_zone.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_location::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketLocation);
}

void get_bucket_location::send_response()
{
  dump_errno(s);
  if (const auto* bucket = s->get_bucket_info()) {
    dump_header(s, "x-rgw-bucket-placement-target", bucket->placement_rule.name);
  }
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
  if (op_ret < 0) {
    return;
  }

  const auto& bucket = *s->get_bucket_info();
  const char* api_name = "default" == bucket.zonegroup ? "" : bucket.zonegroup.c_str();
  if (const auto& fixed = s->penv.native_requests.fixed_bucket_location; fixed) {
    api_name = fixed->c_str();
  } else {
    const auto& site = *s->penv.site;
    if (const auto* zonegroup = find_zonegroup_by_id(
          site.get_zonegroup(), site.get_period(), bucket.zonegroup)) {
      api_name = zonegroup->api_name.c_str();
    }
  }
  s->formatter->dump_format_ns("LocationConstraint", XMLNS_AWS_S3, "%s", api_name);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
