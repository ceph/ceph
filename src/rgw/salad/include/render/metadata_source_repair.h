// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_SOURCE_REPAIR_H
 #define RGW_SALAD_RENDER_METADATA_SOURCE_REPAIR_H

#include "operation/metadata_source_repair.h"
#include "render/metadata_source_producer.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_source_repair_failure> final
 : reflected_display_schema<^^op::metadata_source_repair_failure, 2>
{};

template <>
struct display_schema<op::metadata_source_repair_policy> final
 : reflected_display_schema<^^op::metadata_source_repair_policy, 3>
{};

template <>
struct display_schema<op::metadata_source_repair_plan> final
 : reflected_display_schema<^^op::metadata_source_repair_plan, 2>
{};

template <>
struct display_schema<op::metadata_source_repair_pass> final
 : reflected_display_schema<^^op::metadata_source_repair_pass, 9>
{};

template <>
struct enum_schema<op::metadata_source_repair_status> final
 : reflected_enum_schema<op::metadata_source_repair_status>
{};

template <>
struct enum_schema<op::metadata_source_repair_failure_kind> final
 : reflected_enum_schema<op::metadata_source_repair_failure_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_SOURCE_REPAIR_H
