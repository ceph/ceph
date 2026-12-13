// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_ownership_controls.h"

#include "common/dout_fmt.h"
#include "rgw_rest.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_ownership_controls::verify_permission(optional_yield y)
{
  return verify_bucket_permission(this, s, IAM::s3GetBucketOwnershipControls) ? 0 : -EACCES;
}

void get_bucket_ownership_controls::execute(optional_yield y)
{
  const auto attribute = s->bucket_attrs.find(RGW_ATTR_OWNERSHIP_CONTROLS);
  if (s->bucket_attrs.end() == attribute) {
    op_ret = -ENOENT;
    s->err.message = "The bucket ownership controls were not found";
    return;
  }

  auto position = attribute->second.cbegin();
  try
   {
    decode(controls, position);
   }
  catch (const buffer::error& error)
   {
    ldpp_dout_fmt(this, 0, "failed to decode RGW_ATTR_OWNERSHIP_CONTROLS: {}", error.what());
    op_ret = -EIO;
   }
}

void get_bucket_ownership_controls::send_response()
{
  if (op_ret) {
    set_req_state_err(s, -ENOENT == op_ret ? -ERR_NO_SUCH_OWNERSHIP_CONTROLS : op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (op_ret) {
    return;
  }

  encode_xml("OwnershipControls", XMLNS_AWS_S3, controls, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
