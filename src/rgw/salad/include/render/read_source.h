// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_READ_SOURCE_H
 #define RGW_SALAD_RENDER_READ_SOURCE_H

#include <datum/render/fmt.h>

#include "operation/read_source.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::read_source_metrics> final
 : reflected_display_schema<^^op::read_source_metrics, 7>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_READ_SOURCE_H
