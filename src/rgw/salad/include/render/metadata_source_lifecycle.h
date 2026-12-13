// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_SOURCE_LIFECYCLE_H
 #define RGW_SALAD_RENDER_METADATA_SOURCE_LIFECYCLE_H

#include "operation/metadata_source_lifecycle.h"
#include "render/metadata_source_cut.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_source_lifecycle_source> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_source, 2>
{};

template <>
struct display_schema<op::metadata_source_lifecycle_observation> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_observation, 2>
{};

template <>
struct display_schema<op::metadata_source_lifecycle_state> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_state, 10>
{};

template <>
struct display_schema<op::metadata_source_lifecycle_progress> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_progress, 4>
{};

template <>
struct display_schema<op::metadata_source_lifecycle_status> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_status, 3>
{};

template <>
struct display_schema<op::metadata_source_lifecycle_failure> final
 : reflected_display_schema<^^op::metadata_source_lifecycle_failure, 2>
{};

template <>
struct enum_schema<op::metadata_source_lifecycle_phase> final
 : reflected_enum_schema<op::metadata_source_lifecycle_phase>
{};

template <>
struct enum_schema<op::metadata_source_lifecycle_operation> final
 : reflected_enum_schema<op::metadata_source_lifecycle_operation>
{};

template <>
struct enum_schema<op::metadata_source_retirement_progress> final
 : reflected_enum_schema<op::metadata_source_retirement_progress>
{};

template <>
struct enum_schema<op::metadata_source_partition_naming> final
 : reflected_enum_schema<op::metadata_source_partition_naming>
{};

template <>
struct enum_schema<op::metadata_source_removal_observation> final
 : reflected_enum_schema<op::metadata_source_removal_observation>
{};

template <>
struct enum_schema<op::metadata_source_retirement_outcome> final
 : reflected_enum_schema<op::metadata_source_retirement_outcome>
{};

template <>
struct enum_schema<op::metadata_source_lifecycle_failure_kind> final
 : reflected_enum_schema<op::metadata_source_lifecycle_failure_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_SOURCE_LIFECYCLE_H
