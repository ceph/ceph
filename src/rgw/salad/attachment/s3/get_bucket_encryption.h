// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_GET_BUCKET_ENCRYPTION_H
#define CEPH_RGW_SALAD_ATTACHMENT_S3_GET_BUCKET_ENCRYPTION_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class get_bucket_encryption final : public RGWOp {
  RGWBucketEncryptionConfig configuration;

public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char* name() const override { return "get_bucket_encryption"; }
  std::string canonical_name() const override {
    return fmt::format("REST.{}.ENCRYPTION", s->info.method);
  }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_ENCRYPTION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

} // namespace rgw::salad::attachment::s3

#endif
