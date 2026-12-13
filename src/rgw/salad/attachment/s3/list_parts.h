// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_LIST_PARTS_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_LIST_PARTS_H

#include "rgw_op.h"
#include "salad/include/operation/multipart.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_multipart.h"
#endif

#include <optional>
#include <string>

namespace rgw::salad::attachment::s3 {

class list_parts final : public RGWOp
{
  std::string upload_id;
  int max_parts = 1000;
  int marker = 0;
  ACLOwner owner;
  operation::multipart_part_page page;
#ifdef WITH_RADOSGW_RADOS
  std::optional<integration::rados_multipart_listing_session> native_upload;
#endif

  int get_params();

public:
  list_parts() = default;
  list_parts(const list_parts&) = delete;
  list_parts& operator=(const list_parts&) = delete;
  list_parts(list_parts&&) = default;
  list_parts& operator=(list_parts&&) = default;

  // Declines only before observation when an enclosing provider is required.
  std::optional<int> observe_permissions(optional_yield y);
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char *name() const override { return "list_multipart"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOAD", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_MULTIPART; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

};

} // namespace rgw::salad::attachment::s3

#endif
