// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_object_listing.h"
#include "salad/implementation/rados_object_index.h"

#include "plumbing/rgw_bridge.h"

#include "driver/rados/rgw_rados.h"

#include <cerrno>
#include <iterator>
#include <map>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace {

std::pair<std::string, std::string> take_public_key(cls_rgw_obj_key& key)
{
  if (!key.name.starts_with('_')) {
    return {std::move(key.name), std::move(key.instance)};
  }

  std::string name;
  std::string name_space;
  rgw_obj_key::parse_index_key(key.name, &name, &name_space);

  return {std::move(name), std::move(key.instance)};
}

operation::object_listing_row take_listing_row(rgw_bucket_dir_entry& row)
{
  auto [name, instance] = take_public_key(row.key);

  return {
    .name = std::move(name),
    .instance = std::move(instance),
    .etag = std::move(row.meta.etag),
    .storage_class = std::move(row.meta.storage_class),
    .owner = {
      .id = std::move(row.meta.owner),
      .display_name = std::move(row.meta.owner_display_name)
    },
    .restore_expiry = plumbing::rgw_bridge::restore_expiry_for(
      row.meta.restore_expiry_date),
    .mtime = plumbing::rgw_bridge::convert_time(row.meta.mtime),
    .size = row.meta.accounted_size,
    .visibility = plumbing::rgw_bridge::visibility_for(row),
    .kind = plumbing::rgw_bridge::object_kind_for(row),
    .restore = plumbing::rgw_bridge::restore_status_for(
      row.meta.restore_status),
    .appendable = row.meta.appendable
  };
}

} // anonymous namespace

auto rados_object_listing_source::read_page(
  data::object_list_query request)
  -> std::expected<operation::object_listing_page, int>
{
  if (!request.limit) {
    return std::unexpected(-EINVAL);
  }

  operation::object_listing_page page {
    .bucket = std::move(request.bucket)
  };

  RGWRados::Bucket::List::Params params;
  params.prefix = std::move(request.prefix);
  params.delim = std::move(request.delimiter);
  params.marker.name = std::move(request.marker.name);
  params.marker.instance = std::move(request.marker.instance);
  params.end_marker.name = std::move(request.end_marker.name);
  params.end_marker.instance = std::move(request.end_marker.instance);
  params.ns = std::move(request.ns);
  params.enforce_ns = request.enforce_ns;
  params.list_versions = request.include_versions;
  params.allow_unordered =
    data::listing_order::unordered == request.order;

  std::vector<rgw_bucket_dir_entry> rows;
  std::map<std::string, bool> prefixes;
  rgw_obj_key next;
  const auto ret = domain::rgw::read_object_index(dpp, rados, bucket, std::move(params),
    *request.limit, {rows, prefixes, next, page.truncated}, y, catalog_binding.generation.value);
  if (ret < 0) {
    return std::unexpected(ret);
  }

  page.rows = rows | std::views::transform(take_listing_row) | std::ranges::to<std::vector>();

  page.common_prefixes.reserve(std::size(prefixes));
  // Extract local map nodes to preserve order without copying their keys:
  while (!std::empty(prefixes)) {
    auto prefix = prefixes.extract(std::begin(prefixes));
    page.common_prefixes.emplace_back(std::move(prefix.key()));
  }

  const auto exact_instance = !std::empty(next.instance);

  // Preserve cursor precision before moving the native marker strings:
  page.next_marker = {
    .name = std::move(next.name),
    .instance = std::move(next.instance),
    .exact_instance = exact_instance
  };

  return page;
}

} // namespace rgw::salad::integration
