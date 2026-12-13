// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_public_access_block.h"

#include "common/dout_fmt.h"
#include "rgw_rest.h"
#include "salad/implementation/policy.h"

#include <cerrno>

namespace rgw::salad::attachment::s3 {

int get_public_access_block::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetBucketPublicAccessBlock);
}

void get_public_access_block::execute(optional_yield y)
{
  const auto attribute = s->bucket_attrs.find(RGW_ATTR_PUBLIC_ACCESS);
  if (s->bucket_attrs.end() == attribute) {
    op_ret = -ERR_NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION;
    s->err.message = "The public access block configuration was not found";
    return;
  }

  try
   {
    auto position = attribute->second.cbegin();
    configuration.decode(position);
   }
  catch (const buffer::error&)
   {
    ldpp_dout_fmt(this, 0, "failed to decode public-access-block configuration");
    op_ret = -EIO;
   }
}

void get_public_access_block::send_response()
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

  configuration.dump_xml(s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
