// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "bucket_quota.h"

#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_rest.h"

namespace ceph::salad::domain::rgw {

void dump_bucket_quota_headers(req_state& state, const RGWUserInfo& user)
{
  const auto& bucket = *state.get_bucket_info();
  if (!state.auth.identity->is_owner_of(bucket.owner)) {
    return;
  }

  dump_header(&state, "X-RGW-Quota-Max-Buckets", static_cast<long long>(user.max_buckets));
  if (user.quota.user_quota.enabled) {
    dump_header(&state, "X-RGW-Quota-User-Size", static_cast<long long>(user.quota.user_quota.max_size));
    dump_header(&state, "X-RGW-Quota-User-Objects", static_cast<long long>(user.quota.user_quota.max_objects));
  }
  if (bucket.quota.enabled) {
    dump_header(&state, "X-RGW-Quota-Bucket-Size", static_cast<long long>(bucket.quota.max_size));
    dump_header(&state, "X-RGW-Quota-Bucket-Objects", static_cast<long long>(bucket.quota.max_objects));
  }
}

} // namespace ceph::salad::domain::rgw
