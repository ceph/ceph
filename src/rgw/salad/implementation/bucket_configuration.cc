// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "bucket_configuration.h"

#include "rgw_common.h"
#include "rgw_iam_policy.h"
#include "rgw_public_access.h"
#include "common/ceph_context.h"
#include "common/dout.h"

#include <concepts>

namespace ceph::salad::domain::rgw {

void apply_bucket_attributes(const bucket_attribute_change& change,
  native::salad::integration::rados_bucket_attrs& attrs)
{
  for (const auto& key : change.removed) {
    attrs.erase(key);
  }

  for (const auto& [key, encoded] : change.assigned) {
    attrs.insert_or_assign(key, encoded);
  }
}

int check_bucket_public_access(const DoutPrefixProvider& dpp, const RGWBucketInfo& bucket,
  const native::salad::integration::rados_bucket_attrs& attrs, const bucket_attribute_change& change)
try
 {
  if (!change.assigned.contains(RGW_ATTR_ACL) && !change.assigned.contains(RGW_ATTR_IAM_POLICY)) {
    return 0;
  }
  const auto configured = attrs.find(RGW_ATTR_PUBLIC_ACCESS);
  if (attrs.end() == configured) { return 0; }

  PublicAccessBlockConfiguration access;
  auto input = configured->second.cbegin();
  access.decode(input);
  if (!input.end()) { return -EIO; }

  if (const auto acl = change.assigned.find(RGW_ATTR_ACL);
      access.BlockPublicAcls && change.assigned.end() != acl) {
    RGWAccessControlPolicy policy;
    auto input = acl->second.cbegin();
    policy.decode(input);
    if (!input.end()) { return -EIO; }
    if (policy.is_public(&dpp)) { return -EACCES; }
  }

  if (const auto document = change.assigned.find(RGW_ATTR_IAM_POLICY);
      access.BlockPublicPolicy && change.assigned.end() != document) {
    const native::IAM::Policy policy {dpp.get_cct(), &bucket.bucket.tenant, document->second.to_str(),
      dpp.get_cct()->_conf.get_val<bool>("rgw_policy_reject_invalid_principals")};
    if (native::IAM::is_public(&dpp, policy)) { return -EACCES; }
  }

  return 0;
 }
catch (const ceph::buffer::error&)
 {
  return -EIO;
 }
catch (const native::IAM::PolicyParseException&)
 {
  return -EINVAL;
 }

int apply_bucket_configuration(const bucket_configuration_change& change,
  RGWBucketInfo& bucket, native::salad::integration::rados_bucket_attrs& attrs,
  std::string& error)
{
  return std::visit([&]<typename Change>(const Change& value) {
    if constexpr (std::same_as<Change, bucket_attribute_change>) {
      apply_bucket_attributes(value, attrs);
    }

    if constexpr (std::same_as<Change, bucket_ownership_change>) {
      if (value.required_acl) {
        if (const auto acl = attrs.find(RGW_ATTR_ACL); acl != attrs.end()) {
          RGWAccessControlPolicy current;
          try
           {
            auto position = acl->second.cbegin();
            current.decode(position);
           }
          catch (const ceph::buffer::error&)
           {
            return -EIO;
           }
          if (current != *value.required_acl) {
            error = "The bucket's ACL must be made private before setting BucketOwnerEnforced.";
            return -ERR_INVALID_BUCKET_ACL;
          }
        }
      }
      attrs.insert_or_assign(RGW_ATTR_OWNERSHIP_CONTROLS, value.encoded);
    }

    if constexpr (std::same_as<Change, bucket_website_change>) {
      bucket.has_website = value.value.has_value();
      if (!value.value) {
        bucket.website_conf = {};
        return 0;
      }
      bucket.website_conf = *value.value;
    }

    if constexpr (std::same_as<Change, RGWObjectLock>) {
      if (!bucket.obj_lock_enabled()) {
        if (!bucket.versioning_enabled()) {
          error = "Object lock cannot be enabled unless the bucket has versioning enabled";
          return -ERR_INVALID_BUCKET_STATE;
        }
        bucket.flags |= BUCKET_OBJ_LOCK_ENABLED;
      }
      bucket.obj_lock = value;
    }

    return 0;
  }, change);
}

bool changes_bucket_info(const bucket_configuration_change& change) noexcept
{
  return std::holds_alternative<bucket_website_change>(change) ||
    std::holds_alternative<RGWObjectLock>(change);
}

} // namespace ceph::salad::domain::rgw
