// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "owner_bucket_pages.h"

#include "rgw_common.h"

#include <algorithm>
#include <cerrno>
#include <exception>
#include <optional>
#include <utility>

namespace rgw::salad {

int read_owner_buckets(const owner_bucket_reader& reader,
                       const DoutPrefixProvider *dpp, const optional_yield& y,
                       const owner_bucket_request& request,
                       std::vector<RGWBucketEnt>& buckets, std::string& next_marker)
try
 {
  if (!reader) {
    return -EINVAL;
  }

  const bool aliases_lower = &request.marker == &next_marker;
  const bool aliases_upper = &request.end_marker == &next_marker;
  std::optional<std::string> saved_cursor;
  if (aliases_lower || aliases_upper) {
    saved_cursor.emplace(next_marker);
  }

  const auto& lower = aliases_lower ? *saved_cursor : request.marker;
  const auto& upper = aliases_upper ? *saved_cursor : request.end_marker;
  const owner_bucket_request selection {
    request.owner, request.tenant, lower, upper, request.maximum, request.details};

  if (const int ret = reader(dpp, y, selection, buckets, next_marker); ret < 0) {
    return ret;
  }

  if (buckets.size() > request.maximum ||
      (!next_marker.empty() && (0 == request.maximum || next_marker <= lower))) {
    return -EIO;
  }
  return 0;
 }
catch (const std::exception& error)
 {
  if (dpp) {
    ldpp_dout(dpp, 5) << "owner bucket page failed: " << error.what() << dendl;
  }
  return -EIO;
 }

std::generator<owner_bucket_page> owner_bucket_pages(
  owner_bucket_reader reader, const DoutPrefixProvider *dpp, optional_yield y,
  rgw_owner owner, std::string tenant,
  const uint64_t maximum, const owner_bucket_details details)
{
  if (!reader || 0 == maximum) {
    co_yield std::unexpected {-EINVAL};
    co_return;
  }

  std::vector<RGWBucketEnt> buckets;

  std::string marker;
  std::string next_marker;
  const std::string end_marker;

  for (;;) {
    const owner_bucket_request request {owner, tenant, marker, end_marker, maximum, details};
    if (const int ret = read_owner_buckets(reader, dpp, y, request, buckets, next_marker);
        ret < 0) {
      co_yield std::unexpected {ret};
      co_return;
    }

    co_yield std::span {buckets};
    if (next_marker.empty()) {
      co_return;
    }
    marker = std::move(next_marker);
  }
}

int check_owner_bucket_limit(const owner_bucket_reader& reader,
                             const DoutPrefixProvider *dpp, optional_yield y,
                             const rgw_owner& owner, const std::string& tenant,
                             const int32_t maximum, const uint64_t page_size)
{
  if (maximum < 0) {
    return -EPERM;
  }
  if (0 == maximum) {
    return 0;
  }
  if (!reader || 0 == page_size) {
    return -EINVAL;
  }

  uint64_t remaining = maximum;

  std::vector<RGWBucketEnt> buckets;

  std::string marker;
  std::string next_marker;
  const std::string end_marker;

  for (;;) {
    const owner_bucket_request request {owner, tenant, marker, end_marker,
      std::min(page_size, remaining), owner_bucket_details::cached};
    if (const int ret = read_owner_buckets(reader, dpp, y, request, buckets, next_marker);
        ret < 0) {
      return ret;
    }

    if (buckets.size() >= remaining) {
      return -ERR_TOO_MANY_BUCKETS;
    }
    remaining -= buckets.size();

    if (next_marker.empty()) {
      return 0;
    }
    marker = std::move(next_marker);
  }
}

} // namespace rgw::salad
