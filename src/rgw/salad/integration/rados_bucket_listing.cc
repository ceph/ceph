// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_bucket_listing.h"

#include "plumbing/rgw_bridge.h"

#include "driver/rados/bucket_listing.h"

#include <cerrno>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

std::expected<operation::bucket_listing_page, int>
rados_bucket_listing_source::read_page(
  const operation::bucket_listing_request& request)
{
  if (0 == request.limit) {
    return operation::bucket_listing_page {};
  }

  std::vector<RGWBucketEnt> rows;
  std::string next_marker;
  const auto ret = rgwrados::buckets::list(
    &dpp, y, rados, object, tenant, request.marker, request.end_marker,
    request.limit, rows, next_marker);

  if (ret < 0) {
    return std::unexpected(ret);
  }

  const auto truncated = !std::empty(next_marker);

  return operation::bucket_listing_page {
    .buckets = rows | std::views::transform([](RGWBucketEnt& row) {
      return operation::bucket_listing_row {
        .name = std::move(row.bucket.name),
        .creation_time = plumbing::rgw_bridge::convert_time(row.creation_time)
      };
    }) | std::ranges::to<std::vector>(),
    .next_marker = std::move(next_marker),
    .truncated = truncated
  };
}

} // namespace rgw::salad::integration
