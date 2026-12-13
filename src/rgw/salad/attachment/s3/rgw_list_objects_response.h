// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/include/operation/object_listing.h"

#include <concepts>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <type_traits>

namespace rgw::salad::attachment::s3 {

enum struct object_listing_response_kind : std::uint8_t {
  v1,
  v2,
  versions
};

struct object_listing_response_options final {
  std::string_view prefix;
  std::string_view delimiter;
  std::string_view marker;
  std::string_view version_marker;
  std::string_view continuation_token;
  std::string_view start_after;
  int max = 0;
  object_listing_response_kind kind = object_listing_response_kind::v1;
  bool url_encode = false;
  bool fetch_owner = false;
  bool fetch_restore_status = false;
  bool continuation_token_present = false;
  bool start_after_present = false;
};

namespace detail {

// This bridge borrows its erased context only for the synchronous call:
using xml_write_function = void (*)(const void *, std::string_view);

void write_object_listing_xml(
  const operation::object_listing_page& page,
  const object_listing_response_options& options,
  const void *context,
  xml_write_function emit);

} // namespace detail

// Publish coalesced XML fragments without exposing RGW or backend row types.
// Each fragment view remains valid only for the duration of its callback:
template <typename EmitT>
requires std::is_object_v<std::remove_reference_t<EmitT>> &&
         std::invocable<const std::remove_reference_t<EmitT>&,
                        std::string_view>
void write_object_listing_xml(
  const operation::object_listing_page& page,
  const object_listing_response_options& options,
  EmitT&& emit)
{
  detail::write_object_listing_xml(
    page, options, std::addressof(emit),
    [](const void *context, const std::string_view fragment) {
      std::invoke(*static_cast<const std::remove_reference_t<EmitT> *>(context),
                  fragment);
    });
}

} // namespace rgw::salad::attachment::s3
