// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/ceph_time.h"

#include <cstdint>

class DoutPrefixProvider;

namespace rgw::salad {

enum struct serve_status {
  served,
  unsupported,
  failed
};

enum struct request_route {
  list_buckets,
  create_bucket,
  delete_bucket,
  list_objects,
  object_metadata,
  get_object,
  delete_object,
  multi_delete,
  put_object,
  copy_object,
  multipart,
  put_bucket_versioning,
  public_access_block,
  bucket_tags,
  head_bucket,
  bucket_acl,
  bucket_policy_status,
  bucket_policy,
  bucket_encryption,
  bucket_ownership,
  bucket_website,
  bucket_object_lock,
  bucket_logging,
  bucket_replication,
  get_bucket_versioning,
  get_bucket_location,
  get_bucket_tagging,
  get_public_access_block,
  object_metadata_views,
  list_multipart_uploads,
  list_parts,
  delete_bucket_tagging,
  delete_public_access_block,
  delete_object_tagging,
  put_object_tagging,
  put_object_retention,
  put_object_legal_hold,
  put_object_acl
};

struct serve_attempt final {
  serve_status status = serve_status::unsupported;
  int ret = 0;

  constexpr bool handled() const noexcept
  {
    return serve_status::unsupported != status;
  }

  constexpr bool served() const noexcept
  {
    return serve_status::served == status;
  }
};

inline constexpr auto route_diagnostic_dout_level = 30;

std::int64_t route_elapsed_us(ceph::coarse_mono_clock::time_point begin,
                              ceph::coarse_mono_clock::time_point end) noexcept;

[[nodiscard]] bool route_diagnostics_enabled(const DoutPrefixProvider& dpp) noexcept;

[[nodiscard]] bool route_enabled(const DoutPrefixProvider& dpp, request_route route) noexcept;

} // namespace rgw::salad
