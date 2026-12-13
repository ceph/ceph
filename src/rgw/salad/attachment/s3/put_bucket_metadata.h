// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_PUT_BUCKET_METADATA_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_PUT_BUCKET_METADATA_H

#include "rgw_op.h"
#include "model/direct_bucket.h"
#include "operation/bucket_versioning.h"

#include <optional>

namespace rgw::salad::attachment::s3 {

class put_bucket_tagging final : public RGWOp
{
public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
#ifdef WITH_RADOSGW_RADOS
  void execute_native(optional_yield y,
    const std::optional<direct::bucket_binding>& binding = {});
#endif
  void send_response() override;

  const char *name() const override { return "put_bucket_tags"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.TAGGING", s->info.method);
  }

  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_TAGGING; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

private:
  std::optional<RGWObjTags> prepare_request(optional_yield y);

};

class put_public_access_block final : public RGWOp
{
public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
#ifdef WITH_RADOSGW_RADOS
  void execute_native(optional_yield y,
    const std::optional<direct::bucket_binding>& binding = {});
#endif
  void send_response() override;

  const char *name() const override { return "put_bucket_public_access_block"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method);
  }

  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

private:
  std::optional<PublicAccessBlockConfiguration> prepare_request(optional_yield y);

};

class put_bucket_versioning final : public RGWOp
{
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
#ifdef WITH_RADOSGW_RADOS
  void execute_native(optional_yield y);
#endif
  void send_response() override;

  const char *name() const override { return "set_bucket_versioning"; }
  std::string canonical_name() const override
  {
    return fmt::format("REST.{}.VERSIONING", s->info.method);
  }

  RGWOpType get_type() override { return RGW_OP_SET_BUCKET_VERSIONING; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

private:
  std::optional<operation::bucket_versioning_change> prepare_request(
    const RGWBucketInfo *bucket, optional_yield y);

  int reject(operation::bucket_versioning_rejection rejection);

};

} // namespace rgw::salad::attachment::s3

#endif
