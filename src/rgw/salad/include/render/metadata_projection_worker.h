// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_PROJECTION_WORKER_H
 #define RGW_SALAD_RENDER_METADATA_PROJECTION_WORKER_H

#include <datum/render/fmt.h>

#include "worker/metadata_projection.h"

namespace ceph::salad::datum::render {

namespace worker = rgw::salad::worker;

template <>
struct display_schema<worker::metadata_projection_status> final
 : reflected_display_schema<^^worker::metadata_projection_status, 2>
{};

template <>
struct enum_schema<worker::metadata_projection_condition> final
 : reflected_enum_schema<worker::metadata_projection_condition>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_PROJECTION_WORKER_H
