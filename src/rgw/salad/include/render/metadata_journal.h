// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_JOURNAL_H
 #define RGW_SALAD_RENDER_METADATA_JOURNAL_H

#include "operation/metadata_journal_storage.h"
#include "render/metadata_mutation.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_journal_write> final
 : reflected_display_schema<^^op::metadata_journal_write, 2,
     ^^op::metadata_journal_write::value>
{};

template <>
struct display_schema<op::metadata_journal_commit> final
 : reflected_display_schema<^^op::metadata_journal_commit, 3>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_JOURNAL_H
