// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

namespace rgw::salad::operation {

constexpr bool current_pointer_visible(const bool exists,
                                       const data::version_visibility visibility) noexcept
{
  return exists && data::version_visibility::current == visibility;
}

constexpr bool current_pointer_visible(const data::object_version_record& version) noexcept
{
  return current_pointer_visible(version.exists, version.visibility);
}

constexpr bool current_listing_visible(const bool exists,
                                       const data::version_visibility visibility,
                                       const data::object_kind kind) noexcept
{
  return exists &&
         data::version_visibility::current == visibility &&
         data::object_kind::normal == kind;
}

constexpr bool current_listing_visible(const data::bucket_index_entry& entry) noexcept
{
  return current_listing_visible(entry.exists, entry.visibility, entry.kind);
}

constexpr bool version_listing_visible(const bool exists,
                                       const data::version_visibility visibility,
                                       const data::object_kind kind) noexcept
{
  return data::version_visibility::hidden != visibility &&
         (exists || data::object_kind::delete_marker == kind);
}

constexpr bool version_listing_visible(const data::bucket_index_entry& entry) noexcept
{
  return version_listing_visible(entry.exists, entry.visibility, entry.kind);
}

} // namespace rgw::salad::operation
