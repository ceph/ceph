// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_PROJECTION_INVENTORY_H
 #define RGW_SALAD_RENDER_METADATA_PROJECTION_INVENTORY_H

#include "operation/metadata_projection_inventory.h"
#include "render/metadata_convergence_service.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_projection_generation> final
 : reflected_display_schema<^^op::metadata_projection_generation, 2>
{};

template <>
struct display_schema<op::metadata_projection_inventory> final
 : reflected_display_schema<^^op::metadata_projection_inventory, 4>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_PROJECTION_INVENTORY_H
