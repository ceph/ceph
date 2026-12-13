// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_MUTATION_H
 #define RGW_SALAD_RENDER_METADATA_MUTATION_H

#include "operation/metadata_mutation.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_exact_upsert> final
 : reflected_display_schema<^^op::metadata_exact_upsert, 1>
{};

template <>
struct display_schema<op::metadata_exact_remove> final
 : reflected_display_schema<^^op::metadata_exact_remove, 1>
{};

template <>
struct display_schema<op::metadata_current_set> final
 : reflected_display_schema<^^op::metadata_current_set, 1>
{};

template <>
struct display_schema<op::metadata_current_clear> final
 : reflected_display_schema<^^op::metadata_current_clear, 1>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_MUTATION_H
