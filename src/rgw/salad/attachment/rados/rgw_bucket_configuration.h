// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_RADOS_BUCKET_CONFIGURATION_H
 #define CEPH_RGW_SALAD_ATTACHMENT_RADOS_BUCKET_CONFIGURATION_H

#include "salad/implementation/bucket_configuration.h"
#include "model/direct_bucket.h"

#include <expected>
#include <optional>

class DoutPrefixProvider;
class RGWRados;

namespace rgw::salad::integration {

struct rados_bucket_configuration_update final
{
  RGWBucketInfo& bucket;

  rados_bucket_attrs& attrs;

  const domain::rgw::bucket_configuration_change& change;

  std::string& error_message;
};

std::expected<void, int> update_rados_bucket_configuration(const DoutPrefixProvider& dpp,
  RGWRados& rados, const rados_bucket_configuration_update& update, optional_yield y,
  const std::optional<direct::bucket_binding>& binding = {});

std::expected<void, int> update_rados_bucket_attributes(const DoutPrefixProvider& dpp,
  RGWRados& rados, RGWBucketInfo& bucket, rados_bucket_attrs& attrs,
  const domain::rgw::bucket_attribute_change& change, optional_yield y,
  const std::optional<direct::bucket_binding>& binding = {});

} // namespace rgw::salad::integration

#endif
