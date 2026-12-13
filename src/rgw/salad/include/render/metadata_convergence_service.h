// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_CONVERGENCE_SERVICE_H
 #define RGW_SALAD_RENDER_METADATA_CONVERGENCE_SERVICE_H

#include "operation/metadata_convergence_service.h"
#include "render/metadata_capture.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_convergence_request> final
 : reflected_display_schema<^^op::metadata_convergence_request, 2>
{};

template <>
struct display_schema<op::metadata_activation_witness> final
 : reflected_display_schema<^^op::metadata_activation_witness, 4>
{};

template <>
struct display_schema<op::metadata_convergence_work> final
 : reflected_display_schema<^^op::metadata_convergence_work, 3>
{};

template <>
struct display_schema<op::metadata_convergence_capturing> final
 : reflected_display_schema<^^op::metadata_convergence_capturing, 0>
{};

template <>
struct display_schema<op::metadata_convergence_materializing> final
 : reflected_display_schema<^^op::metadata_convergence_materializing, 1>
{};

template <>
struct display_schema<op::metadata_convergence_verifying> final
 : reflected_display_schema<^^op::metadata_convergence_verifying, 1>
{};

template <>
struct display_schema<op::metadata_convergence_activation_pending> final
 : reflected_display_schema<^^op::metadata_convergence_activation_pending, 0>
{};

template <>
struct display_schema<op::metadata_convergence_active> final
 : reflected_display_schema<^^op::metadata_convergence_active, 1>
{};

template <>
struct display_schema<op::metadata_convergence_quarantined> final
 : reflected_display_schema<^^op::metadata_convergence_quarantined, 1>
{};

template <>
struct display_schema<op::metadata_convergence_releasing> final
 : reflected_display_schema<^^op::metadata_convergence_releasing, 1>
{};

template <>
struct display_schema<op::metadata_convergence_retired> final
 : reflected_display_schema<^^op::metadata_convergence_retired, 0>
{};

template <>
struct display_schema<op::metadata_convergence_progress> final
 : reflected_display_schema<^^op::metadata_convergence_progress, 1>
{};

template <>
struct display_schema<op::metadata_generation_failure> final
 : reflected_display_schema<^^op::metadata_generation_failure, 2>
{};

template <>
struct display_schema<op::metadata_convergence_request_failure> final
 : reflected_display_schema<^^op::metadata_convergence_request_failure, 1>
{};

template <>
struct enum_schema<op::metadata_activation_role> final
 : reflected_enum_schema<op::metadata_activation_role>
{};

template <>
struct enum_schema<op::metadata_generation_failure_kind> final
 : reflected_enum_schema<op::metadata_generation_failure_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_CONVERGENCE_SERVICE_H
