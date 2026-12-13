// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#ifndef CEPH_RGW_SALAD_SAL_OWNER_BUCKETS_H
 #define CEPH_RGW_SALAD_SAL_OWNER_BUCKETS_H

#include "salad/integration/owner_bucket_pages.h"

namespace rgw::sal {

class Driver;
struct BucketList;

} // namespace rgw::sal

namespace rgw::salad {

struct owner_bucket_selection final {
  owner_bucket_reader read;
  bool native = false;
};

// A bound native capability is authoritative; SAL remains for other backplanes:
owner_bucket_selection select_owner_buckets(
  const owner_bucket_reader& reader, rgw::sal::Driver& driver, const DoutPrefixProvider *dpp);

// Keep legacy dispatch and result adaptation at one named boundary:
int read_owner_buckets(const owner_bucket_reader& reader, rgw::sal::Driver& driver,
                       const DoutPrefixProvider *dpp, const rgw_owner& owner,
                       const std::string& tenant, const std::string& marker,
                       const std::string& end_marker, uint64_t maximum,
                       owner_bucket_details details,
                       rgw::sal::BucketList& result, optional_yield y);

std::generator<owner_bucket_page> owner_bucket_pages(
  const owner_bucket_reader& reader, rgw::sal::Driver& driver,
  const DoutPrefixProvider *dpp, optional_yield y,
  rgw_owner owner, std::string tenant,
  uint64_t maximum, owner_bucket_details details);

int check_owner_bucket_limit(const owner_bucket_reader& reader, rgw::sal::Driver& driver,
                             const DoutPrefixProvider *dpp, optional_yield y,
                             const rgw_owner& owner, const std::string& tenant,
                             int32_t maximum, uint64_t page_size);

} // namespace rgw::salad

#endif
