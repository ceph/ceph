// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rados_object_index.h"

#include <utility>

namespace ceph::salad::domain::rgw {

namespace {

int read_object_index(const DoutPrefixProvider& dpp, RGWRados::Bucket::List& listing,
  RGWRados::Bucket::List::Params params, const int maximum, object_index_result result,
  const optional_yield y)
{
  listing.params = std::move(params);
  const auto ret = listing.list_objects(&dpp, maximum, &result.rows, &result.prefixes,
    &result.truncated, y);
  if (ret >= 0) {
    result.next_marker = std::move(listing.get_next_marker());
  }
  return ret;
}

} // anonymous namespace

int read_object_index(const DoutPrefixProvider& dpp, RGWRados::Bucket& target,
  RGWRados::Bucket::List::Params params, const int maximum, object_index_result result,
  const optional_yield y, const std::optional<std::uint64_t> catalog_generation)
{
  RGWRados::Bucket::List listing {&target, catalog_generation};
  return read_object_index(dpp, listing, std::move(params), maximum, result, y);
}

int read_object_index(const DoutPrefixProvider& dpp, RGWRados& rados, RGWBucketInfo& bucket,
  RGWRados::Bucket::List::Params params, const int maximum, object_index_result result,
  const optional_yield y, const std::optional<std::uint64_t> catalog_generation)
{
  RGWRados::Bucket::List listing {&rados, bucket, RGW_NO_SHARD, catalog_generation};
  return read_object_index(dpp, listing, std::move(params), maximum, result, y);
}

} // namespace ceph::salad::domain::rgw
