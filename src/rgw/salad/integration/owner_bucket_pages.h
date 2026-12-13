// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#ifndef CEPH_RGW_SALAD_OWNER_BUCKET_PAGES_H
 #define CEPH_RGW_SALAD_OWNER_BUCKET_PAGES_H

#include "owner_buckets.h"

#include <expected>
#include <generator>
#include <span>

namespace rgw::salad {

using owner_bucket_page = std::expected<std::span<RGWBucketEnt>, int>;

// Walk the full directory with a frozen owner/tenant; spans last until the next increment:
std::generator<owner_bucket_page> owner_bucket_pages(
  owner_bucket_reader reader, const DoutPrefixProvider *dpp, optional_yield y,
  rgw_owner owner, std::string tenant,
  uint64_t maximum, owner_bucket_details details);

int check_owner_bucket_limit(const owner_bucket_reader& reader,
                             const DoutPrefixProvider *dpp, optional_yield y,
                             const rgw_owner& owner, const std::string& tenant,
                             int32_t maximum, uint64_t page_size);

} // namespace rgw::salad

#endif
