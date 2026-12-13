// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#ifndef CEPH_RGW_SALAD_OWNER_BUCKETS_H
 #define CEPH_RGW_SALAD_OWNER_BUCKETS_H

#include "rgw_owner_fwd.h"
#include "include/buffer_fwd.h"
#include "salad/integration/owner_bucket_metadata.h"

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <vector>

class DoutPrefixProvider;
class optional_yield;
class RGWRados;
struct RGWBucketEnt;
struct RGWUserInfo;
struct rgw_user;

namespace rgw::salad {

// Inputs remain borrowed until the synchronous or yielding page operation returns:
struct owner_bucket_request final {
  const rgw_owner& owner;

  const std::string& tenant;

  const std::string& marker;
  const std::string& end_marker;

  uint64_t maximum;

  owner_bucket_details details;
};

// The construction owner keeps the selected native resource alive until readers drain:
using owner_bucket_reader = std::move_only_function<int(
  const DoutPrefixProvider *, const optional_yield&, const owner_bucket_request&,
  std::vector<RGWBucketEnt>&, std::string&) const>;

// Optional account-response facts; S3 directory enumeration does not invoke this reader:
using owner_user_reader = std::move_only_function<int(
  const DoutPrefixProvider *, const optional_yield&, const rgw_user&, RGWUserInfo&,
  std::map<std::string, ceph::buffer::list>&) const>;

int read_owner_buckets(const owner_bucket_reader& reader,
                       const DoutPrefixProvider *dpp, const optional_yield& y,
                       const owner_bucket_request& request,
                       std::vector<RGWBucketEnt>& buckets, std::string& next_marker);

owner_bucket_reader bind_owner_buckets(RGWRados& rados);
owner_user_reader bind_owner_user(RGWRados& rados);

} // namespace rgw::salad

#endif
