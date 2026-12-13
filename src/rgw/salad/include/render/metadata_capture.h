// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_CAPTURE_H
 #define RGW_SALAD_RENDER_METADATA_CAPTURE_H

#include "operation/metadata_capture_service.h"
#include "render/metadata_source_producer.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_capture_name> final
 : reflected_display_schema<^^op::metadata_capture_name, 3>
{};

template <>
struct display_schema<op::metadata_capture_manifest> final
 : reflected_display_schema<^^op::metadata_capture_manifest, 7>
{};

template <>
struct display_schema<op::metadata_capture_baseline_page> final
 : reflected_display_schema<^^op::metadata_capture_baseline_page, 6>
{};

template <>
struct display_schema<op::metadata_capture_event_record> final
 : reflected_display_schema<^^op::metadata_capture_event_record, 2>
{};

template <>
struct display_schema<op::metadata_capture_event_page> final
 : reflected_display_schema<^^op::metadata_capture_event_page, 6>
{};

template <>
struct display_schema<op::metadata_capture_working> final
 : reflected_display_schema<^^op::metadata_capture_working, 0>
{};

template <>
struct display_schema<op::metadata_capture_ready> final
 : reflected_display_schema<^^op::metadata_capture_ready, 1>
{};

template <>
struct display_schema<op::metadata_capture_ineligible> final
 : reflected_display_schema<^^op::metadata_capture_ineligible, 1>
{};

template <>
struct display_schema<op::metadata_capture_invalidated> final
 : reflected_display_schema<^^op::metadata_capture_invalidated, 1>
{};

template <>
struct display_schema<op::metadata_capture_releasing> final
 : reflected_display_schema<^^op::metadata_capture_releasing, 0>
{};

template <>
struct display_schema<op::metadata_capture_retired> final
 : reflected_display_schema<^^op::metadata_capture_retired, 0>
{};

template <>
struct display_schema<op::metadata_capture_progress> final
 : reflected_display_schema<^^op::metadata_capture_progress, 1>
{};

template <>
struct display_schema<op::metadata_capture_failure> final
 : reflected_display_schema<^^op::metadata_capture_failure, 2>
{};

template <>
struct display_schema<op::metadata_capture_authority_lost> final
 : reflected_display_schema<^^op::metadata_capture_authority_lost, 1>
{};

template <>
struct display_schema<op::metadata_capture_partition_advance> final
 : reflected_display_schema<^^op::metadata_capture_partition_advance, 2>
{};

template <>
struct enum_schema<op::metadata_capture_failure_kind> final
 : reflected_enum_schema<op::metadata_capture_failure_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_CAPTURE_H
