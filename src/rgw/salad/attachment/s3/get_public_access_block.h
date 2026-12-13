// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_GET_PUBLIC_ACCESS_BLOCK_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_GET_PUBLIC_ACCESS_BLOCK_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class get_public_access_block final : public RGWOp
{
  PublicAccessBlockConfiguration configuration;

public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char *name() const override { return "get_bucket_public_access_block"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method);
  }

  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }

};

} // namespace rgw::salad::attachment::s3

#endif
