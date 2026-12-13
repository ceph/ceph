// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_RESOURCE_SNAPSHOT_H
 #define RGW_SALAD_RENDER_RESOURCE_SNAPSHOT_H

#include <datum/render/fmt.h>

#include "operation/resource_snapshot.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::user_principal_identity> final
 : reflected_display_schema<^^op::user_principal_identity, 3>
{};

template <>
struct display_schema<op::account_principal_identity> final
 : reflected_display_schema<^^op::account_principal_identity, 1>
{};

template <>
struct display_schema<op::principal_snapshot> final
 : reflected_display_schema<^^op::principal_snapshot, 2>
{};

template <>
struct display_schema<op::bucket_snapshot> final
 : reflected_display_schema<^^op::bucket_snapshot, 2>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_RESOURCE_SNAPSHOT_H
