// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_SOURCE_PRODUCER_H
 #define RGW_SALAD_RENDER_METADATA_SOURCE_PRODUCER_H

#include "operation/metadata_source_baseline.h"
#include "render/metadata_projection.h"
#include "render/metadata_source_cut.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_source_version> final
 : reflected_display_schema<^^op::metadata_source_version, 4>
{};

template <>
struct display_schema<op::metadata_source_baseline_record> final
 : reflected_display_schema<^^op::metadata_source_baseline_record, 2>
{};

template <>
struct display_schema<op::metadata_source_listing_projected> final
 : reflected_display_schema<^^op::metadata_source_listing_projected, 1>
{};

template <>
struct display_schema<op::metadata_source_listing_fallback> final
 : reflected_display_schema<^^op::metadata_source_listing_fallback, 2>
{};

template <>
struct display_schema<op::metadata_source_listing_removed> final
 : reflected_display_schema<^^op::metadata_source_listing_removed, 1>
{};

template <>
struct display_schema<op::metadata_source_head_projected> final
 : reflected_display_schema<^^op::metadata_source_head_projected, 1>
{};

template <>
struct display_schema<op::metadata_source_head_fallback> final
 : reflected_display_schema<^^op::metadata_source_head_fallback, 2>
{};

template <>
struct display_schema<op::metadata_source_head_delete_marker> final
 : reflected_display_schema<^^op::metadata_source_head_delete_marker, 1>
{};

template <>
struct display_schema<op::metadata_source_current_projected> final
 : reflected_display_schema<^^op::metadata_source_current_projected, 2>
{};

template <>
struct display_schema<op::metadata_source_current_removed> final
 : reflected_display_schema<^^op::metadata_source_current_removed, 0>
{};

template <>
struct display_schema<op::metadata_source_object_change> final
 : reflected_display_schema<^^op::metadata_source_object_change, 3>
{};

template <>
struct display_schema<op::metadata_source_event> final
 : reflected_display_schema<^^op::metadata_source_event, 3>
{};

template <>
struct display_schema<op::metadata_source_partition_state> final
 : reflected_display_schema<^^op::metadata_source_partition_state, 5>
{};

template <>
struct display_schema<op::metadata_source_work_open> final
 : reflected_display_schema<^^op::metadata_source_work_open, 0>
{};

template <>
struct display_schema<op::metadata_source_work_awaiting_join> final
 : reflected_display_schema<^^op::metadata_source_work_awaiting_join, 0>
{};

template <>
struct display_schema<op::metadata_source_work_published> final
 : reflected_display_schema<^^op::metadata_source_work_published, 1>
{};

template <>
struct display_schema<op::metadata_source_work_no_op> final
 : reflected_display_schema<^^op::metadata_source_work_no_op, 0>
{};

template <>
struct display_schema<op::metadata_source_work_invalidated> final
 : reflected_display_schema<^^op::metadata_source_work_invalidated, 2>
{};

template <>
struct display_schema<op::metadata_source_work> final
 : reflected_display_schema<^^op::metadata_source_work, 9>
{};

template <>
struct display_schema<op::metadata_source_work_transition> final
 : reflected_display_schema<^^op::metadata_source_work_transition, 3>
{};

template <>
struct display_schema<op::metadata_source_work_page> final
 : reflected_display_schema<^^op::metadata_source_work_page, 5>
{};

template <>
struct display_schema<op::metadata_source_publication> final
 : reflected_display_schema<^^op::metadata_source_publication, 4>
{};

template <>
struct enum_schema<op::metadata_source_work_kind> final
 : reflected_enum_schema<op::metadata_source_work_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_SOURCE_PRODUCER_H
