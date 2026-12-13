// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_encryption.h"

#include "common/dout_fmt.h"
#include "rgw_rest.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_bucket_encryption::verify_permission(optional_yield y)
{
  return verify_bucket_permission(this, s, IAM::s3GetBucketEncryption) ? 0 : -EACCES;
}

void get_bucket_encryption::execute(optional_yield y)
{
  const auto attribute = s->bucket_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
  if (s->bucket_attrs.end() == attribute) {
    op_ret = -ENOENT;
    s->err.message = "The server side encryption configuration was not found";
    ldpp_dout_fmt(this, 20, "{}: bucket={}", s->err.message, s->bucket_name);
    return;
  }

  auto position = attribute->second.cbegin();
  try
   {
    configuration.decode(position);
   }
  catch (const buffer::error&)
   {
    ldpp_dout_fmt(this, 0, "failed to decode bucket encryption configuration");
    op_ret = -EIO;
   }
}

void get_bucket_encryption::send_response()
{
  if (op_ret) {
    set_req_state_err(s, -ENOENT == op_ret ? ERR_NO_SUCH_BUCKET_ENCRYPTION_CONFIGURATION : op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (op_ret) {
    return;
  }

  encode_xml("ServerSideEncryptionConfiguration", XMLNS_AWS_S3, configuration, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
