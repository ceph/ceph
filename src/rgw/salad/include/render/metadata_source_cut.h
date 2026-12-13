// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_SOURCE_CUT_H
 #define RGW_SALAD_RENDER_METADATA_SOURCE_CUT_H

#include <datum/render/fmt.h>

#include "operation/metadata_source_cut.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_source_work_position> final
 : reflected_display_schema<^^op::metadata_source_work_position, 1>
{};

template <>
struct display_schema<op::metadata_source_event_position> final
 : reflected_display_schema<^^op::metadata_source_event_position, 1>
{};

template <>
struct display_schema<op::metadata_source_revision> final
 : reflected_display_schema<^^op::metadata_source_revision, 2>
{};

template <>
struct display_schema<op::metadata_source_pool> final
 : reflected_display_schema<^^op::metadata_source_pool, 3>
{};

template <>
struct display_schema<op::metadata_source_epoch_partition> final
 : reflected_display_schema<^^op::metadata_source_epoch_partition, 2>
{};

template <>
struct display_schema<op::metadata_source_epoch> final
 : reflected_display_schema<^^op::metadata_source_epoch, 13>
{};

template <>
struct display_schema<op::metadata_source_epoch_description_view> final
 : reflected_display_schema<^^op::metadata_source_epoch_description_view, 12>
{};

template <>
struct display_schema<op::metadata_source_authority> final
 : reflected_display_schema<^^op::metadata_source_authority, 4>
{};

template <>
struct display_schema<op::metadata_source_partition_progress> final
 : reflected_display_schema<^^op::metadata_source_partition_progress, 14>
{};

template <>
struct display_schema<op::metadata_source_partition_frontier> final
 : reflected_display_schema<^^op::metadata_source_partition_frontier, 8>
{};

template <>
struct display_schema<op::metadata_source_frontier> final
 : reflected_display_schema<^^op::metadata_source_frontier, 6>
{};

template <>
struct display_schema<op::metadata_source_cut_state> final
 : reflected_display_schema<^^op::metadata_source_cut_state, 6>
{};

template <>
struct enum_schema<op::metadata_source_topology_phase> final
 : reflected_enum_schema<op::metadata_source_topology_phase>
{};

template <>
struct enum_schema<op::metadata_source_cut_phase> final
 : reflected_enum_schema<op::metadata_source_cut_phase>
{};

template <>
struct enum_schema<op::metadata_source_cut_status> final
 : reflected_enum_schema<op::metadata_source_cut_status>
{};

template <>
struct display_projection<op::validated::source_epoch> final {
  static const op::metadata_source_epoch& get(
    const op::validated::source_epoch& value) noexcept
  {
    return *value;
  }
};

template <>
struct display_projection<op::validated::source_frontier> final {
  static const op::metadata_source_frontier& get(
    const op::validated::source_frontier& value) noexcept
  {
    return *value;
  }
};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_SOURCE_CUT_H
