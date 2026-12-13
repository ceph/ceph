// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_METADATA_SOURCE_STORAGE_H
 #define RGW_SALAD_RENDER_METADATA_SOURCE_STORAGE_H

#include <datum/render/fmt.h>

#include "operation/metadata_source_storage.h"

#include <iterator>
#include <string_view>
#include <tuple>

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::metadata_source_rows> final {
  static constexpr std::string_view name = "metadata_source_rows";
  static constexpr auto fields = std::tuple {
    field<&op::metadata_source_rows::object_version>("object_version"),
    field<[](const op::metadata_source_rows& rows) {
      return std::size(rows.values);
    }>("value_count")
  };
};

template <>
struct display_schema<op::metadata_source_scan> final {
  static constexpr std::string_view name = "metadata_source_scan";
  static constexpr auto fields = std::tuple {
    field<&op::metadata_source_scan::object_version>("object_version"),
    field<[](const op::metadata_source_scan& scan) {
      return std::size(scan.values);
    }>("value_count"),
    field<&op::metadata_source_scan::truncated>("truncated")
  };
};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_METADATA_SOURCE_STORAGE_H
