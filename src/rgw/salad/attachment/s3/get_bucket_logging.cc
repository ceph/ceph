// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_logging.h"

#include "common/dout_fmt.h"
#include "rgw_rest.h"
#include "salad/implementation/bucket_logging.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_logging::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketLogging);
}

void get_bucket_logging::execute(optional_yield y)
{
  op_ret = domain::rgw::check_bucket_logging_request(*s);
  if (op_ret < 0) {
    return;
  }

  const auto attribute = s->bucket_attrs.find(RGW_ATTR_BUCKET_LOGGING);
  if (s->bucket_attrs.end() == attribute) {
    return;
  }

  try
   {
    configuration.enabled = true;
    auto position = attribute->second.cbegin();
    configuration.decode(position);
   }
  catch (const buffer::error&)
   {
    ldpp_dout_fmt(this, 1, "failed to decode bucket logging configuration");
    op_ret = -EIO;
    return;
   }

  const auto modified = s->bucket_attrs.find(RGW_ATTR_BUCKET_LOGGING_MTIME);
  if (s->bucket_attrs.end() == modified) {
    return;
  }
  try
   {
    ceph::real_time value;
    decode(value, modified->second);
    mtime = value;
   }
  catch (const buffer::error&)
   {
    // Configuration remains readable when its optional timestamp is corrupt.
    ldpp_dout_fmt(this, 5, "failed to decode bucket logging modification time");
   }
}

void get_bucket_logging::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  if (mtime) {
    dump_last_modified(s, *mtime);
  }
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
  if (op_ret) {
    return;
  }

  s->formatter->open_object_section_in_ns("BucketLoggingStatus", XMLNS_AWS_S3);
  configuration.dump_xml(s->formatter);
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
