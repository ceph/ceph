// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "domain.h"
#include "operation/bucket_versioning.h"
#include "rgw_common.h"

namespace ceph::salad::domain::rgw {

[[nodiscard]] inline auto bucket_versioning_snapshot_for(const RGWBucketInfo& bucket) noexcept
  -> native::salad::operation::bucket_versioning_snapshot
{
  using native::salad::operation::bucket_versioning_state;
  return {
    .state = !bucket.versioned() ? bucket_versioning_state::unversioned
      : bucket.versioning_enabled() ? bucket_versioning_state::enabled
                                   : bucket_versioning_state::suspended,
    .mfa_delete = bucket.mfa_enabled(),
    .object_lock = bucket.obj_lock_enabled()
  };
}

} // namespace ceph::salad::domain::rgw
