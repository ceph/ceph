// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_LIST_MULTIPART_UPLOADS_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_LIST_MULTIPART_UPLOADS_H

#include "rgw_op.h"
#include "rgw_multipart_listing.h"

#include <string>

namespace rgw::salad::attachment::s3 {

void write_multipart_upload(req_state& state, const multipart::upload_listing_entry& upload,
                            bool encode_url);

class list_multipart_uploads final : public RGWOp
{
  std::string prefix;
  std::string marker_key;
  std::string marker_upload_id;
  std::string delimiter;
  int max_uploads = 1000;
  bool encode_url = false;
  multipart::upload_listing_page page;

  int get_params();

public:
  list_multipart_uploads() = default;
  list_multipart_uploads(const list_multipart_uploads&) = delete;
  list_multipart_uploads& operator=(const list_multipart_uploads&) = delete;
  list_multipart_uploads(list_multipart_uploads&&) = default;
  list_multipart_uploads& operator=(list_multipart_uploads&&) = default;

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;
  const char *name() const override { return "list_bucket_multiparts"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOADS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_BUCKET_MULTIPARTS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

};

} // namespace rgw::salad::attachment::s3

#endif
