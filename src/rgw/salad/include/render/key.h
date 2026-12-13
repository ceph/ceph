// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_KEY_H
 #define RGW_SALAD_RENDER_KEY_H

#include <datum/render/datum.h>
#include <datum/render/key.h>

#include "keyspace/metadata_projection.h"
#include "keyspace/metadata_source_lifecycle.h"
#include "keyspace/object.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace salad_key = rgw::salad::key;

template <>
struct display_schema<salad_key::version_index_entry_key> final
 : reflected_display_schema<^^salad_key::version_index_entry_key, 2>
{};

template <>
struct display_schema<salad_key::metadata_source_lifecycle_identity> final
 : reflected_display_schema<^^salad_key::metadata_source_lifecycle_identity, 2>
{};

template <>
struct enum_schema<salad_key::metadata_projection_row_set> final
 : reflected_enum_schema<salad_key::metadata_projection_row_set>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_KEY_H
