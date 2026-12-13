// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/include/model/data.h"

#include <concepts>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

namespace rgw::salad::operation {

struct bucket_listing_row final {
  std::string name;
  data::object_time creation_time = {};
};

struct bucket_listing_page final {
  std::vector<bucket_listing_row> buckets;
  std::string next_marker;
  bool truncated = false;
};

// The request is non-owning and valid only for the synchronous read:
struct bucket_listing_request final {
  const std::string& marker;
  const std::string& end_marker;
  std::uint64_t limit = 0;
};

template <typename ResultT>
concept bucket_listing_page_result =
  std::same_as<ResultT, bucket_listing_page> ||
  (requires { typename ResultT::error_type; } &&
   std::same_as<ResultT, std::expected<bucket_listing_page,
                                      typename ResultT::error_type>>);

template <typename SourceT>
concept bucket_listing_page_source =
  requires(SourceT& source, const bucket_listing_request& request) {
    { source.read_page(request) } -> bucket_listing_page_result;
  };

template <bucket_listing_page_source SourceT>
constexpr auto read_bucket_listing_page(
  SourceT& source, const bucket_listing_request& request)
  noexcept(noexcept(source.read_page(request)))
{
  return source.read_page(request);
}

} // namespace rgw::salad::operation
