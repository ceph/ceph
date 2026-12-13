// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_PROJECTION_H
 #define RGW_SALAD_RENDER_METADATA_PROJECTION_H

#include <datum/render/fmt.h>

#include "operation/metadata_projection.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct enum_schema<op::metadata_projection_rejection> final
 : reflected_enum_schema<op::metadata_projection_rejection>
{};

template <>
struct enum_schema<op::metadata_projection_disposition> final
 : reflected_enum_schema<op::metadata_projection_disposition>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_PROJECTION_H
