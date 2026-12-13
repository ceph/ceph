// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_BUCKET_CONFIGURATION_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_BUCKET_CONFIGURATION_H

#include "rgw_op.h"
#include "model/direct_bucket.h"
#include "include/function2.hpp"
#include "salad/implementation/bucket_configuration.h"

#include <cstdint>
#include <optional>
#include <string_view>

namespace rgw::salad::attachment::s3 {

enum class bucket_configuration_field { policy, acl, encryption, ownership, website, object_lock };

struct bucket_configuration_operation final {
  const char *name;
  const char *canonical_suffix;
  RGWOpType type;
  std::uint64_t action;
};

template <bucket_configuration_field Field, bool Remove = false>
class bucket_configuration final : public RGWOp
{
  static_assert(!Remove || (Field != bucket_configuration_field::acl &&
    Field != bucket_configuration_field::object_lock));

  static constexpr bucket_configuration_operation definition()
  {
    using enum bucket_configuration_field;
    if constexpr (Field == policy) {
      return {Remove ? "delete_bucket_policy" : "put_bucket_policy", "BUCKETPOLICY",
        Remove ? RGW_OP_DELETE_BUCKET_POLICY : RGW_OP_PUT_BUCKET_POLICY,
        Remove ? IAM::s3DeleteBucketPolicy : IAM::s3PutBucketPolicy};
    }
    if constexpr (Field == acl) {
      return {"put_acls", "ACL", RGW_OP_PUT_ACLS, IAM::s3PutBucketAcl};
    }
    if constexpr (Field == encryption) {
      return {Remove ? "delete_bucket_encryption" : "put_bucket_encryption", "ENCRYPTION",
        Remove ? RGW_OP_DELETE_BUCKET_ENCRYPTION : RGW_OP_PUT_BUCKET_ENCRYPTION,
        IAM::s3PutBucketEncryption};
    }
    if constexpr (Field == ownership) {
      return {Remove ? "delete_bucket_ownership_controls" : "put_bucket_ownership_controls",
        nullptr, Remove ? RGW_OP_DELETE_BUCKET_OWNERSHIP_CONTROLS : RGW_OP_PUT_BUCKET_OWNERSHIP_CONTROLS,
        IAM::s3PutBucketOwnershipControls};
    }
    if constexpr (Field == website) {
      return {Remove ? "delete_bucket_website" : "set_bucket_website", "WEBSITE",
        RGW_OP_SET_BUCKET_WEBSITE, Remove ? IAM::s3DeleteBucketWebsite : IAM::s3PutBucketWebsite};
    }
    if constexpr (Field == object_lock) {
      return {"put_bucket_object_lock", "OBJECT_LOCK", RGW_OP_PUT_BUCKET_OBJ_LOCK,
        IAM::s3PutBucketObjectLockConfiguration};
    }
  }

public:
  void init(rgw::sal::Driver *driver, req_state *state, RGWHandler *handler) override;
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
#ifdef WITH_RADOSGW_RADOS
  void execute_native(optional_yield y,
    const std::optional<direct::bucket_binding>& binding = {});
#endif
  void send_response() override;

  const char *name() const override { return definition().name; }
  std::string canonical_name() const override
  {
    if (const auto suffix = definition().canonical_suffix) {
      return fmt::format("REST.{}.{}", s->info.method, suffix);
    }
    return RGWOp::canonical_name();
  }
  RGWOpType get_type() override { return definition().type; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

private:
  using acl_parser = fu2::function_view<int(std::string_view, RGWAccessControlPolicy&) const>;
  std::optional<domain::rgw::bucket_configuration_change> prepare_request(
    optional_yield y, acl_parser parse_acl = {});
};

using put_bucket_policy = bucket_configuration<bucket_configuration_field::policy>;
using delete_bucket_policy = bucket_configuration<bucket_configuration_field::policy, true>;
using put_bucket_acl = bucket_configuration<bucket_configuration_field::acl>;
using put_bucket_encryption = bucket_configuration<bucket_configuration_field::encryption>;
using delete_bucket_encryption = bucket_configuration<bucket_configuration_field::encryption, true>;
using put_bucket_ownership = bucket_configuration<bucket_configuration_field::ownership>;
using delete_bucket_ownership = bucket_configuration<bucket_configuration_field::ownership, true>;
using put_bucket_website = bucket_configuration<bucket_configuration_field::website>;
using delete_bucket_website = bucket_configuration<bucket_configuration_field::website, true>;
using put_bucket_object_lock = bucket_configuration<bucket_configuration_field::object_lock>;

} // namespace rgw::salad::attachment::s3

#endif
