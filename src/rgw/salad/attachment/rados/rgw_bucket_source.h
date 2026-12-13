// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_BUCKET_SOURCE_H
#define RGW_SALAD_ATTACHMENT_RADOS_RGW_BUCKET_SOURCE_H

#include "rgw_common.h"

namespace rgw::salad::attachment {

// Native metadata setters do not change the source of object catalog records
// Reshard progress must still join the pending source transition:
inline bool changes_bucket_metadata_source(
  const RGWBucketInfo& previous,
  const RGWBucketInfo& intended)
{
  const auto& old_placement = previous.bucket.explicit_placement;
  const auto& new_placement = intended.bucket.explicit_placement;

  if (previous.bucket != intended.bucket ||
      previous.is_vector() != intended.is_vector() ||
      previous.bucket_deleted() != intended.bucket_deleted() ||
      previous.salad_catalog_enrolled() != intended.salad_catalog_enrolled() ||
      previous.bucket.marker != intended.bucket.marker ||
      previous.layout.current_index != intended.layout.current_index ||
      previous.layout.target_index || intended.layout.target_index ||
      rgw::BucketReshardState::None != previous.layout.resharding ||
      rgw::BucketReshardState::None != intended.layout.resharding ||
      old_placement.data_pool != new_placement.data_pool) {
    return true;
  }

  // Match native source placement: explicit pools or all classes of the rule
  // Internal extra-data pools and the default storage class are not members:
  if (!old_placement.data_pool.empty()) {
    return old_placement.index_pool != new_placement.index_pool;
  }

  return previous.placement_rule.name != intended.placement_rule.name;
}

} // namespace rgw::salad::attachment

#endif // RGW_SALAD_ATTACHMENT_RADOS_RGW_BUCKET_SOURCE_H
