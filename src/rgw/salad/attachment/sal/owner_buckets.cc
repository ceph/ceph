// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "owner_buckets.h"

#include "rgw_sal.h"
#include "common/dout.h"

#include <functional>
#include <utility>

namespace rgw::salad {

namespace {

owner_bucket_reader bind_sal_owner_buckets(rgw::sal::Driver& driver)
{
  return [&driver](const DoutPrefixProvider *dpp, const optional_yield& y,
                    const owner_bucket_request& request,
                    std::vector<RGWBucketEnt>& rows, std::string& cursor) {
    rgw::sal::BucketList listing {std::move(rows), std::move(cursor)};
    const int ret = driver.list_buckets(dpp, request.owner, request.tenant,
        request.marker, request.end_marker, request.maximum,
        owner_bucket_details::live_stats == request.details, listing, y);
    rows = std::move(listing.buckets);
    cursor = std::move(listing.next_marker);
    return ret;
  };
}

} // anonymous namespace

owner_bucket_selection select_owner_buckets(
  const owner_bucket_reader& reader, rgw::sal::Driver& driver, const DoutPrefixProvider *dpp)
{
  const bool native = bool(reader);

  if (dpp) {
    ldpp_dout(dpp, 30) << "owner-buckets route=" << (native ? "native" : "sal") << dendl;
  }

  if (native) {
    return {std::cref(reader), true};
  }

  return {bind_sal_owner_buckets(driver), false};
}

int read_owner_buckets(const owner_bucket_reader& reader, rgw::sal::Driver& driver,
                       const DoutPrefixProvider *dpp, const rgw_owner& owner,
                       const std::string& tenant, const std::string& marker,
                       const std::string& end_marker, const uint64_t maximum,
                       const owner_bucket_details details,
                       rgw::sal::BucketList& result, optional_yield y)
{
  const owner_bucket_request request {owner, tenant, marker, end_marker, maximum, details};
  return read_owner_buckets(select_owner_buckets(reader, driver, dpp).read, dpp, y,
                            request, result.buckets, result.next_marker);
}

std::generator<owner_bucket_page> owner_bucket_pages(
  const owner_bucket_reader& reader, rgw::sal::Driver& driver,
  const DoutPrefixProvider *dpp, optional_yield y,
  rgw_owner owner, std::string tenant,
  const uint64_t maximum, const owner_bucket_details details)
{
  return owner_bucket_pages(select_owner_buckets(reader, driver, dpp).read, dpp, std::move(y),
                            std::move(owner), std::move(tenant), maximum, details);
}

int check_owner_bucket_limit(const owner_bucket_reader& reader, rgw::sal::Driver& driver,
                             const DoutPrefixProvider *dpp, optional_yield y,
                             const rgw_owner& owner, const std::string& tenant,
                             const int32_t maximum, const uint64_t page_size)
{
  return check_owner_bucket_limit(select_owner_buckets(reader, driver, dpp).read, dpp, y,
                                   owner, tenant, maximum, page_size);
}

} // namespace rgw::salad
