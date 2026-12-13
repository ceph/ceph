// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

#include <concepts>
#include <expected>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

// The operation result owns only fields needed to publish an object listing:
struct object_listing_row final {
  std::string name;
  std::string instance;
  std::string etag;
  std::string storage_class;
  data::owner_identity owner;
  std::optional<data::object_time> restore_expiry;
  data::object_time mtime = {};
  data::byte_count size = 0;
  data::version_visibility visibility = data::version_visibility::hidden;
  data::object_kind kind = data::object_kind::normal;
  data::restore_status restore = data::restore_status::none;
  bool appendable = false;
};

struct object_listing_page final {
  data::bucket_identity bucket;
  std::vector<object_listing_row> rows;
  std::vector<std::string> common_prefixes;
  data::object_list_cursor next_marker;
  bool truncated = false;
};

// A backend may return its page directly or in expected with its own error type:
template <typename ResultT>
concept object_listing_page_result =
  std::same_as<ResultT, object_listing_page> ||
  (requires { typename ResultT::error_type; } &&
   std::same_as<ResultT, std::expected<object_listing_page,
                                      typename ResultT::error_type>>);

template <typename SourceT>
concept object_listing_page_source =
  requires(SourceT& source, data::object_list_query request) {
    { source.read_page(std::move(request)) } -> object_listing_page_result;
  };

template <object_listing_page_source SourceT>
constexpr auto read_object_listing_page(
  SourceT& source, data::object_list_query request)
  noexcept(noexcept(source.read_page(std::move(request))))
{
  return source.read_page(std::move(request));
}

} // namespace rgw::salad::operation
