// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_BUCKET_CONTROL_H
 #define RGW_SALAD_RENDER_BUCKET_CONTROL_H

#include <datum/render/fmt.h>

#include "operation/bucket_public_access.h"
#include "operation/bucket_tags.h"
#include "operation/bucket_versioning.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::bucket_public_access> final
 : reflected_display_schema<^^op::bucket_public_access, 4>
{};

template <>
struct display_schema<op::bucket_tag> final
 : reflected_display_schema<^^op::bucket_tag, 2>
{};

template <>
struct display_schema<op::bucket_versioning_snapshot> final
 : reflected_display_schema<^^op::bucket_versioning_snapshot, 3>
{};

template <>
struct display_schema<op::bucket_versioning_change> final
 : reflected_display_schema<^^op::bucket_versioning_change, 2>
{};

template <>
struct display_schema<op::bucket_versioning_plan> final
 : reflected_display_schema<^^op::bucket_versioning_plan, 2>
{};

template <>
struct enum_schema<op::bucket_versioning_state> final
 : reflected_enum_schema<op::bucket_versioning_state>
{};

template <>
struct enum_schema<op::bucket_versioning_rejection> final
 : reflected_enum_schema<op::bucket_versioning_rejection>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_BUCKET_CONTROL_H
