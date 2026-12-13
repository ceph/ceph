// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_tagging.h"

#include "common/dout_fmt.h"
#include "rgw_rest.h"
#include "rgw_tag_s3.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_tagging::verify_permission(optional_yield y)
{
  if (const auto status = domain::rgw::prepare_bucket_iam_tags(*this, *s)) {
    tags_error = *status;
    tags_decoded = true;
  }

  return verify_bucket_permission(this, s, IAM::s3GetBucketTagging) ? 0 : -EACCES;
}

void get_bucket_tagging::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void get_bucket_tagging::execute(optional_yield y)
{
  const auto attribute = s->bucket_attrs.find(RGW_ATTR_TAGS);
  if (s->bucket_attrs.end() == attribute) {
    op_ret = -ERR_NO_SUCH_TAG_SET;
    return;
  }
  if (tags_decoded) {
    op_ret = tags_error;
    return;
  }

  try
   {
    auto position = attribute->second.cbegin();
    s->tagset.decode(position);
   }
  catch (const buffer::error&)
   {
    ldpp_dout_fmt(this, 0, "failed to decode bucket tags");
    op_ret = -EIO;
   }
}

void get_bucket_tagging::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (op_ret) {
    return;
  }

  s->formatter->open_object_section_in_ns("Tagging", XMLNS_AWS_S3);
  s->formatter->open_object_section("TagSet");
  RGWObjTagSet_S3::dump_xml(s->tagset, s->formatter);
  s->formatter->close_section();
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
