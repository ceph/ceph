// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_GET_BUCKET_REPLICATION_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_GET_BUCKET_REPLICATION_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class get_bucket_replication final : public RGWOp
{
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char *name() const override { return "get_bucket_replication"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.REPLICATION", s->info.method);
  }

  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_REPLICATION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

};

} // namespace rgw::salad::attachment::s3

#endif
