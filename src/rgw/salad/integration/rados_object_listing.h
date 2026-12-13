// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_authority.h"
#include "operation/object_listing.h"

#include "common/async/yield_context.h"

#include <expected>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::integration {

// Read an authoritative object-listing page through native RADOS machinery:
struct rados_object_listing_source final {
  const DoutPrefixProvider& dpp;
  RGWRados& rados;
  RGWBucketInfo& bucket;
  operation::catalog_authority_binding<operation::rados_catalog_store>
    catalog_binding;
  optional_yield y;

  auto read_page(data::object_list_query request)
    -> std::expected<operation::object_listing_page, int>;
};

static_assert(operation::object_listing_page_source<
  rados_object_listing_source>);

} // namespace rgw::salad::integration
