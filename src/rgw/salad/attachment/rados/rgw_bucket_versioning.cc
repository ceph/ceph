// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_bucket_versioning.h"

#include "common/errno.h"
#include "driver/rados/rgw_rados.h"

namespace rgw::salad::integration {

namespace {

void apply_bucket_versioning_snapshot(
  RGWBucketInfo& bucket,
  const operation::bucket_versioning_snapshot& snapshot) noexcept
{
  if (snapshot.mfa_delete) {
    bucket.flags |= BUCKET_MFA_ENABLED;
  }

  if (!snapshot.mfa_delete) {
    bucket.flags &= ~BUCKET_MFA_ENABLED;
  }

  using enum operation::bucket_versioning_state;

  switch (snapshot.state) {
    case unversioned:
      bucket.flags &= ~(BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED);
      break;
    case enabled:
      bucket.flags |= BUCKET_VERSIONED;
      bucket.flags &= ~BUCKET_VERSIONS_SUSPENDED;
      break;
    case suspended:
      bucket.flags |= BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED;
      break;
  }
}

} // namespace

int bucket_versioning_error_code(
  const operation::bucket_versioning_rejection rejection) noexcept
{
  using enum operation::bucket_versioning_rejection;

  switch (rejection) {
    default:
    case object_lock_requires_versioning:
      return -ERR_INVALID_BUCKET_STATE;
    case mfa_required:
      return -ERR_MFA_REQUIRED;
  }
}

auto update_rados_bucket_versioning(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_bucket_versioning_update& update,
  const optional_yield y) noexcept
  -> std::expected<operation::bucket_versioning_snapshot, int>
{
  return detail::update_rados_bucket<operation::bucket_versioning_snapshot>(
    dpp, rados, update.bucket, update.attrs, y,
    [&](RGWBucketInfo& bucket, rados_bucket_attrs&)
      -> std::expected<detail::rados_bucket_update<
                         operation::bucket_versioning_snapshot>, int> {
      const auto plan = operation::plan_bucket_versioning_change(
        domain::rgw::bucket_versioning_snapshot_for(bucket),
        update.change, update.mfa_verified);

      if (!plan) {
        return std::unexpected {bucket_versioning_error_code(plan.error())};
      }

      if (plan->write_required) {
        apply_bucket_versioning_snapshot(bucket, plan->next);
      }

      return detail::rados_bucket_update<
        operation::bucket_versioning_snapshot> {
          .value = plan->next,
          .write_required = plan->write_required
        };
    },
    [&](RGWBucketInfo& bucket, const rados_bucket_attrs& attrs) {
      return rados.put_bucket_instance_info(
        bucket, false, ceph::real_time {}, &attrs, &dpp, y,
        rados.ctl.bucket);
    });
}

} // namespace rgw::salad::integration
