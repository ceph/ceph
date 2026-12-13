// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_DELETE_OBJECT_TAGGING_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_DELETE_OBJECT_TAGGING_H

#include "rgw_op.h"

namespace rgw::salad::attachment::s3 {

class delete_object_tagging final : public RGWObjectMetadataMutation
{
public:
  void pre_exec() override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;

  const char *name() const override { return "delete_obj_tags"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.OBJECT_TAGGING", s->info.method);
  }

  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  RGWOpType get_type() override { return RGW_OP_DELETE_OBJ_TAGGING; }

};

} // namespace rgw::salad::attachment::s3

#endif
