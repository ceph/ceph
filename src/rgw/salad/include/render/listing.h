// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_LISTING_H
 #define RGW_SALAD_RENDER_LISTING_H

#include <datum/render/fmt.h>

#include "operation/bucket_listing_page.h"
#include "operation/listing.h"
#include "operation/object_listing.h"
#include "render/data.h"
#include "render/read_source.h"

#include <string_view>
#include <tuple>

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::object_listing_residuals> final
 : reflected_display_schema<^^op::object_listing_residuals, 3>
{};

template <>
struct display_schema<op::object_listing_policy> final
 : reflected_display_schema<^^op::object_listing_policy, 5>
{};

template <>
struct display_schema<op::object_listing_control> final
 : reflected_display_schema<^^op::object_listing_control, 2>
{};

template <>
struct display_schema<op::object_listing_resolution_requirements> final
 : reflected_display_schema<^^op::object_listing_resolution_requirements, 2>
{};

template <>
struct display_schema<op::object_listing_preplan> final
 : reflected_display_schema<^^op::object_listing_preplan, 2>
{};

template <>
struct display_schema<op::object_listing_summary> final
 : reflected_display_schema<^^op::object_listing_summary, 3>
{};

template <>
struct display_schema<op::object_listing_scan_budget> final
 : reflected_display_schema<^^op::object_listing_scan_budget, 1>
{};

template <>
struct display_schema<op::bucket_listing_row> final
 : reflected_display_schema<^^op::bucket_listing_row, 2>
{};

template <>
struct display_schema<op::bucket_listing_page> final
 : reflected_display_schema<^^op::bucket_listing_page, 3>
{};

template <>
struct display_schema<op::bucket_listing_request> final
 : reflected_display_schema<^^op::bucket_listing_request, 3>
{};

template <>
struct display_schema<op::object_listing_row> final
 : reflected_display_schema<^^op::object_listing_row, 12>
{};

template <>
struct display_schema<op::object_listing_page> final
 : reflected_display_schema<^^op::object_listing_page, 5>
{};

template <>
struct display_schema<op::object_listing_plan> final
{
  static constexpr std::string_view name = "object_listing_plan";
  static constexpr auto fields = std::tuple {
    field<[](const auto& value) {
      return datum::interval::interval_count(op::scan(value));
    }>("scan_intervals"),
    field<[](const auto& value) -> const auto& {
      return op::residuals(value);
    }>("residuals"),
    field<[](const auto& value) -> const auto& {
      return op::control(value);
    }>("control")};
};

template <typename EntryT>
struct display_schema<op::object_listing_scan_entry<EntryT>> final
 : reflected_display_schema<^^op::object_listing_scan_entry<EntryT>, 2>
{
  static constexpr std::string_view name = "object_listing_scan_entry";
  static constexpr auto fields = std::tuple {
    field<[](const auto& value) { return datum::key::key_view(value.storage_key); }>("storage_key"),
    field<&op::object_listing_scan_entry<EntryT>::entry>("entry")};
};

template <>
struct enum_schema<op::object_listing_index> final
 : reflected_enum_schema<op::object_listing_index>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_LISTING_H
