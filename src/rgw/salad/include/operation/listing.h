// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_LISTING_H
 #define RGW_SALAD_OPERATION_LISTING_H

// Public object-listing umbrella:
#include "operation/listing_page.h"
#include "operation/listing_plan.h"
#include "operation/listing_scan.h"

namespace rgw::salad::operation {

template <typename SourceT>
concept object_listing_read_source =
  object_listing_scan_source<SourceT> &&
  object_listing_cursor_resolver<SourceT>;

template <object_listing_cursor_resolver SourceT, typename QueryT>
requires requires(const QueryT& query) { prepare_object_listing(query); }
constexpr object_listing_plan
plan_object_listing_from_source(SourceT& source, const QueryT& query)
{
  // Resolve source-owned cursor state before lowering to scan intervals:
  return plan_object_listing(
    resolve_object_listing_cursors(prepare_object_listing(query), source));
}

template <object_listing_read_source SourceT, typename QueryT>
requires requires(SourceT& source, const QueryT& query) {
  plan_object_listing_from_source(source, query);
}
constexpr data::object_list_page read_object_listing(SourceT& source, const QueryT& query)
{
  return list_objects_from_scan_source(
    plan_object_listing_from_source(source, query), source);
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_LISTING_H
