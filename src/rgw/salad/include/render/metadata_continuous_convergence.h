// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_CONTINUOUS_CONVERGENCE_H
 #define RGW_SALAD_RENDER_METADATA_CONTINUOUS_CONVERGENCE_H

#include "operation/metadata_continuous_convergence.h"
#include "render/metadata_convergence_service.h"

#include <string_view>
#include <tuple>

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_projection<op::validated::continuous_request> final {
  static const auto& get(const op::validated::continuous_request& value) noexcept
  {
    return value.get();
  }
};

template <>
struct display_schema<op::metadata_continuous_request> final
 : reflected_display_schema<^^op::metadata_continuous_request, 3>
{};

template <>
struct display_schema<op::metadata_continuous_position> final
 : reflected_display_schema<^^op::metadata_continuous_position, 2>
{};

template <>
struct display_schema<op::metadata_continuous_batch> final
 : reflected_display_schema<^^op::metadata_continuous_batch, 6>
{};

template <>
struct display_schema<op::metadata_continuous_source_pending> final
 : reflected_display_schema<^^op::metadata_continuous_source_pending, 0>
{};

template <>
struct display_schema<op::metadata_continuous_failure> final
 : reflected_display_schema<^^op::metadata_continuous_failure, 2>
{};

template <>
struct display_schema<op::metadata_continuous_retention> final
 : reflected_display_schema<^^op::metadata_continuous_retention, 1>
{};

template <>
struct display_schema<op::metadata_continuous_progress> final
 : reflected_display_schema<^^op::metadata_continuous_progress, 3>
{};

template <>
struct display_schema<op::validated::continuous_update> final
{
  static constexpr std::string_view name = "metadata_continuous_update";
  static constexpr auto fields = std::tuple {
    field<[](const auto& update) -> const auto& { return update.request(); }>("request"),
    field<[](const auto& update) -> const auto& { return update.batch(); }>("batch")};
};

template <>
struct enum_schema<op::metadata_continuous_failure_kind> final
 : reflected_enum_schema<op::metadata_continuous_failure_kind>
{};

template <>
struct enum_schema<op::metadata_continuous_status> final
 : reflected_enum_schema<op::metadata_continuous_status>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_CONTINUOUS_CONVERGENCE_H
