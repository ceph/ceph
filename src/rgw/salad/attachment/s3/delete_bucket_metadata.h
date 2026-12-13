// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_DELETE_BUCKET_METADATA_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_DELETE_BUCKET_METADATA_H

#include "rgw_op.h"
#include "model/direct_bucket.h"

#include <optional>

namespace rgw::salad::attachment::s3 {

enum struct bucket_metadata_field { tagging, public_access };

template <bucket_metadata_field Field>
class delete_bucket_metadata final : public RGWOp
{
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
#ifdef WITH_RADOSGW_RADOS
  void execute_native(optional_yield y,
    const std::optional<direct::bucket_binding>& binding = {});
#endif
  void send_response() override;

  const char *name() const override
  {
    return Field == bucket_metadata_field::tagging
      ? "delete_bucket_tags" : "delete_bucket_public_access_block";
  }

  std::string canonical_name() const override
  {
    if constexpr (Field == bucket_metadata_field::public_access) {
      return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method);
    }

    return RGWOp::canonical_name();
  }

  RGWOpType get_type() override
  {
    return Field == bucket_metadata_field::tagging
      ? RGW_OP_DELETE_BUCKET_TAGGING : RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK;
  }

  uint32_t op_mask() override
  {
    return Field == bucket_metadata_field::tagging ? RGW_OP_TYPE_DELETE : RGW_OP_TYPE_WRITE;
  }

private:
  bool prepare_request(optional_yield y);

};

using delete_bucket_tagging = delete_bucket_metadata<bucket_metadata_field::tagging>;
using delete_public_access_block = delete_bucket_metadata<bucket_metadata_field::public_access>;

} // namespace rgw::salad::attachment::s3

#endif
