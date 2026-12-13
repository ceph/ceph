// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_DATA_H
 #define RGW_SALAD_RENDER_DATA_H

#include <datum/render/display.h>

#include "model/data.h"

namespace ceph::salad::datum::render {

namespace data = rgw::salad::data;

template <>
struct display_schema<data::owner_identity> final
 : reflected_display_schema<^^data::owner_identity, 2>
{};

template <>
struct display_schema<data::bucket_identity> final
 : reflected_display_schema<^^data::bucket_identity, 3>
{};

template <>
struct display_schema<data::metadata_source_scope> final
 : reflected_display_schema<^^data::metadata_source_scope, 2>
{};

template <>
struct display_schema<data::object_name> final
 : reflected_display_schema<^^data::object_name, 3>
{};

template <>
struct display_schema<data::object_identity> final
 : reflected_display_schema<^^data::object_identity, 4>
{};

template <>
struct display_schema<data::version_clock> final
 : reflected_display_schema<^^data::version_clock, 2>
{};

template <>
struct display_schema<data::version_token> final
 : reflected_display_schema<^^data::version_token, 2>
{};

template <>
struct display_schema<data::storage_write_tags> final
 : reflected_display_schema<^^data::storage_write_tags, 4>
{};

template <>
struct display_schema<data::object_storage_hints> final
 : reflected_display_schema<^^data::object_storage_hints, 5>
{};

template <>
struct display_schema<data::bucket_index_layout> final
 : reflected_display_schema<^^data::bucket_index_layout, 2>
{};

template <>
struct display_schema<data::object_listing_fields> final
 : reflected_display_schema<^^data::object_listing_fields, 12,
     ^^data::object_listing_fields::user_data>
{};

template <>
struct display_schema<data::object_version_record> final
 : reflected_display_schema<^^data::object_version_record, 6>
{};

template <>
struct display_schema<data::object_storage_state> final
 : reflected_display_schema<^^data::object_storage_state, 7>
{};

template <>
struct display_schema<data::object_attr> final
 : reflected_display_schema<^^data::object_attr, 2,
     ^^data::object_attr::value>
{};

template <>
struct display_schema<data::object_metadata_record> final
 : reflected_display_schema<^^data::object_metadata_record, 4>
{};

template <>
struct display_schema<data::object_current_pointer> final
 : reflected_display_schema<^^data::object_current_pointer, 4>
{};

template <>
struct display_schema<data::bucket_index_entry> final
 : reflected_display_schema<^^data::bucket_index_entry, 7>
{};

template <>
struct display_schema<data::object_list_cursor> final
 : reflected_display_schema<^^data::object_list_cursor, 4>
{};

template <>
struct display_schema<data::object_list_request> final
 : reflected_display_schema<^^data::object_list_request, 12>
{};

template <>
struct display_schema<data::object_list_query> final
 : reflected_display_schema<^^data::object_list_query, 10>
{};

template <>
struct display_schema<data::common_prefix> final
 : reflected_display_schema<^^data::common_prefix, 1>
{};

template <>
struct display_schema<data::object_list_page> final
 : reflected_display_schema<^^data::object_list_page, 4>
{};

template <>
struct enum_schema<data::bucket_index_kind> final
 : reflected_enum_schema<data::bucket_index_kind>
{};

template <>
struct enum_schema<data::listing_order> final
 : reflected_enum_schema<data::listing_order>
{};

template <>
struct enum_schema<data::version_visibility> final
 : reflected_enum_schema<data::version_visibility>
{};

template <>
struct enum_schema<data::object_kind> final
 : reflected_enum_schema<data::object_kind>
{};

template <>
struct enum_schema<data::object_category> final
 : reflected_enum_schema<data::object_category>
{};

template <>
struct enum_schema<data::restore_status> final
 : reflected_enum_schema<data::restore_status>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_DATA_H
