// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class get_bucket_policy final : public RGWOp {
  // Request-owned until completion; dump_body may consolidate its buffer segments.
  buffer::list* policy = nullptr;

public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char* name() const override { return "get_bucket_policy"; }
  std::string canonical_name() const override {
    return fmt::format("REST.{}.BUCKETPOLICY", s->info.method);
  }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_POLICY; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

} // namespace rgw::salad::attachment::s3
