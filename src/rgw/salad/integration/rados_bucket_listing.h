// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/bucket_listing_page.h"

#include "common/async/yield_context.h"
#include "include/rados/librados_fwd.hpp"

#include <expected>
#include <string_view>

class DoutPrefixProvider;
struct rgw_raw_obj;

namespace rgw::salad::integration {

// Authoritative owner-bucket pages read directly from RADOS:
struct rados_bucket_listing_source final {
  const DoutPrefixProvider& dpp;
  librados::Rados& rados;
  const rgw_raw_obj& object;
  std::string_view tenant;
  optional_yield y;

  std::expected<operation::bucket_listing_page, int> read_page(
    const operation::bucket_listing_request& request);
};

static_assert(operation::bucket_listing_page_source<
  rados_bucket_listing_source>);

} // namespace rgw::salad::integration
