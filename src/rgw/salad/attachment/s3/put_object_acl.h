// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_PUT_OBJECT_ACL_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_PUT_OBJECT_ACL_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class put_object_acl final : public RGWObjectMetadataMutation
{
public:
  void init(rgw::sal::Driver *driver, req_state *state, RGWHandler *handler) override;
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;

  const char *name() const override { return "put_acls"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ACL", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_ACLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

};

} // namespace rgw::salad::attachment::s3

#endif
