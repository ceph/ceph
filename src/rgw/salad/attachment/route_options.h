// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/attachment/serve.h"

#include <array>
#include <cstddef>
#include <iterator>
#include <meta>
#include <ranges>
#include <string_view>
#include <utility>

namespace rgw::salad::detail {

[[nodiscard]] constexpr bool mandatory_route(const request_route route) noexcept
{
  return request_route::list_buckets == route || request_route::list_objects == route ||
         request_route::bucket_policy == route || request_route::bucket_policy_status == route ||
         request_route::bucket_encryption == route || request_route::bucket_ownership == route ||
         request_route::bucket_website == route || request_route::bucket_object_lock == route ||
         request_route::bucket_replication == route ||
         request_route::get_bucket_versioning == route ||
         request_route::get_bucket_location == route || request_route::bucket_acl == route ||
         request_route::get_bucket_tagging == route || request_route::get_public_access_block == route ||
         request_route::head_bucket == route || request_route::bucket_logging == route ||
         request_route::object_metadata_views == route || request_route::list_multipart_uploads == route ||
         request_route::list_parts == route || request_route::delete_bucket_tagging == route ||
         request_route::delete_public_access_block == route || request_route::delete_object_tagging == route ||
         request_route::put_bucket_versioning == route || request_route::bucket_tags == route ||
         request_route::public_access_block == route || request_route::put_object_tagging == route ||
         request_route::put_object_retention == route || request_route::put_object_legal_hold == route ||
         request_route::put_object_acl == route;
}

inline constexpr auto development_route_options = [] consteval {
  std::array<std::string_view,
    std::size(std::meta::enumerators_of(^^request_route))> options;
  std::size_t index = 0;

  for (const auto enumerator : std::meta::enumerators_of(^^request_route)) {
    const auto route = std::meta::extract<request_route>(enumerator);

    if (!std::cmp_equal(
          std::to_underlying(route),
          index)) {
      throw "Request routes must be contiguous from zero";
    }

    if (mandatory_route(route)) {
      ++index;
      continue;
    }

    options[index++] = std::define_static_string(std::views::concat(
      std::string_view {"rgw_salad_route_"},
      std::meta::identifier_of(enumerator)));
  }

  return options;
}();

[[nodiscard]] constexpr std::string_view development_option_for(
  const request_route route) noexcept
{
  const auto index = static_cast<std::size_t>(std::to_underlying(route));

  return index < std::size(development_route_options)
    ? development_route_options[index] : std::string_view {};
}

} // namespace rgw::salad::detail
