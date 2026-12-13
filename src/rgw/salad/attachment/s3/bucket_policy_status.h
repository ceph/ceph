// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class bucket_policy_status final : public RGWOp {
  bool public_policy = false;

public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char* name() const override { return "get_bucket_policy_status"; }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_POLICY_STATUS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }
};

} // namespace rgw::salad::attachment::s3
