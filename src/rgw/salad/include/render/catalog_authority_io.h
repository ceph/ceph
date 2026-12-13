// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_CATALOG_AUTHORITY_IO_H
 #define RGW_SALAD_RENDER_CATALOG_AUTHORITY_IO_H

#include "operation/catalog_authority_io.h"
#include "render/catalog_authority.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_projection<op::validated::catalog_authority> final {
  static constexpr const auto& get(const op::validated::catalog_authority& value) noexcept
  {
    return value.get();
  }
};

template <>
struct display_schema<op::catalog_authority_storage_value> final
 : reflected_display_schema<^^op::catalog_authority_storage_value, 2,
     ^^op::catalog_authority_storage_value::bytes>
{};

template <>
struct display_schema<op::catalog_authority_observation> final
 : reflected_display_schema<^^op::catalog_authority_observation, 2>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_CATALOG_AUTHORITY_IO_H
