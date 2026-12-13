// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_HEAD_BUCKET_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_HEAD_BUCKET_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class head_bucket final : public RGWOp
{
  // Native authentication fills this observation before execution; it outlives completion.
  const RGWUserInfo *user = nullptr;

public:
  head_bucket() = default;
  explicit head_bucket(const RGWUserInfo& observed) noexcept : user {&observed} {}
  head_bucket(const RGWUserInfo&&) = delete;

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char *name() const override { return "stat_bucket"; }
  RGWOpType get_type() override { return RGW_OP_STAT_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

};

} // namespace rgw::salad::attachment::s3

#endif
