// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_OBJECT_H
 #define RGW_SALAD_RENDER_OBJECT_H

#include <datum/render/fmt.h>

#include "operation/metadata.h"
#include "operation/multipart.h"
#include "operation/object_access.h"
#include "operation/object_delete.h"
#include "operation/object_read.h"
#include "operation/object_write.h"
#include "render/data.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::object_conditions_view> final
 : reflected_display_schema<^^op::object_conditions_view, 4>
{};

template <>
struct display_schema<op::object_representation_view> final
 : reflected_display_schema<^^op::object_representation_view, 2>
{};

template <>
struct display_schema<op::object_metadata_request> final
 : reflected_display_schema<^^op::object_metadata_request, 1>
{};

template <>
struct display_schema<op::object_metadata_view> final
 : reflected_display_schema<^^op::object_metadata_view, 4>
{};

template <>
struct display_schema<op::object_metadata_result> final
 : reflected_display_schema<^^op::object_metadata_result, 2>
{};

template <>
struct display_schema<op::object_byte_range> final
 : reflected_display_schema<^^op::object_byte_range, 2>
{};

template <>
struct display_schema<op::mutation_error> final
 : reflected_display_schema<^^op::mutation_error, 2>
{};

template <>
struct display_schema<op::object_write_receipt> final
 : reflected_display_schema<^^op::object_write_receipt, 6>
{};

template <>
struct display_schema<op::object_delete_receipt> final
 : reflected_display_schema<^^op::object_delete_receipt, 3>
{};

template <>
struct display_schema<op::multipart_upload_receipt> final
 : reflected_display_schema<^^op::multipart_upload_receipt, 4>
{};

template <>
struct display_schema<op::multipart_part_receipt> final
 : reflected_display_schema<^^op::multipart_part_receipt, 7>
{};

template <>
struct display_schema<op::multipart_abort_receipt> final
 : reflected_display_schema<^^op::multipart_abort_receipt, 3>
{};

template <>
struct display_schema<op::multipart_complete_receipt> final
 : reflected_display_schema<^^op::multipart_complete_receipt, 7>
{};

template <>
struct display_schema<op::multipart_checksum> final
 : reflected_display_schema<^^op::multipart_checksum, 2>
{};

template <>
struct display_schema<op::multipart_checksum_spec> final
 : reflected_display_schema<^^op::multipart_checksum_spec, 2>
{};

template <>
struct display_schema<op::multipart_part> final
 : reflected_display_schema<^^op::multipart_part, 5>
{};

template <>
struct display_schema<op::multipart_part_page> final
 : reflected_display_schema<^^op::multipart_part_page, 5>
{};

template <>
struct enum_schema<op::object_condition_outcome> final
 : reflected_enum_schema<op::object_condition_outcome>
{};

template <>
struct enum_schema<op::object_metadata_status> final
 : reflected_enum_schema<op::object_metadata_status>
{};

template <>
struct enum_schema<op::mutation_failure_kind> final
 : reflected_enum_schema<op::mutation_failure_kind>
{};

template <>
struct enum_schema<op::object_write_disposition> final
 : reflected_enum_schema<op::object_write_disposition>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_OBJECT_H
