// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_CONFIGURATION_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_CONFIGURATION_H

#include "domain.h"
#include "rgw_acl.h"
#include "rgw_object_lock.h"
#include "rgw_website.h"
#include "salad/implementation/rados_update.h"

#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace ceph::salad::domain::rgw {

struct bucket_attribute_change final {
  native::salad::integration::rados_bucket_attrs assigned;
  std::vector<std::string> removed;
};

struct bucket_ownership_change final {
  ceph::buffer::list encoded;
  std::optional<RGWAccessControlPolicy> required_acl;
};

struct bucket_website_change final {
  std::optional<RGWBucketWebsiteConf> value;
};

using bucket_configuration_change = std::variant<bucket_attribute_change,
  bucket_ownership_change, bucket_website_change, RGWObjectLock>;

// Apply to the latest conditional-write snapshot, preserving unrelated fields:
void apply_bucket_attributes(const bucket_attribute_change& change,
  native::salad::integration::rados_bucket_attrs& attrs);

// Recheck bucket restrictions against every refreshed attribute snapshot:
int check_bucket_public_access(const DoutPrefixProvider& dpp, const RGWBucketInfo& bucket,
  const native::salad::integration::rados_bucket_attrs& attrs, const bucket_attribute_change& change);

int apply_bucket_configuration(const bucket_configuration_change& change,
  RGWBucketInfo& bucket, native::salad::integration::rados_bucket_attrs& attrs,
  std::string& error);

bool changes_bucket_info(const bucket_configuration_change& change) noexcept;

} // namespace ceph::salad::domain::rgw

#endif
