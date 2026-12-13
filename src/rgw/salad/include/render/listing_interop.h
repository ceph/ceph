// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_LISTING_INTEROP_H
 #define RGW_SALAD_RENDER_LISTING_INTEROP_H

#include "interop/s3/listing.h"
#include "interop/swift/listing.h"
#include "render/listing.h"

namespace ceph::salad::datum::render {

namespace interop = rgw::salad::interop;

template <>
struct display_schema<interop::s3_version_position_view> final
 : reflected_display_schema<^^interop::s3_version_position_view, 2>
{};

template <>
struct display_schema<interop::s3_object_listing_response_position_view> final
 : reflected_display_schema<^^interop::s3_object_listing_response_position_view, 1>
{};

template <>
struct display_schema<interop::s3_object_listing_v2_response_position_view> final
 : reflected_display_schema<^^interop::s3_object_listing_v2_response_position_view, 1>
{};

template <>
struct display_schema<interop::s3_list_versions_entry_view> final
 : reflected_display_schema<^^interop::s3_list_versions_entry_view, 5>
{};

template <>
struct display_schema<interop::s3_object_listing_request_view> final
 : reflected_display_schema<^^interop::s3_object_listing_request_view, 11>
{};

template <>
struct enum_schema<interop::s3_list_versions_entry_kind> final
 : reflected_enum_schema<interop::s3_list_versions_entry_kind>
{};

template <>
struct enum_schema<interop::swift_listing_entry_kind> final
 : reflected_enum_schema<interop::swift_listing_entry_kind>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_LISTING_INTEROP_H
