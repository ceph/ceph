// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_LAYOUT_H
 #define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_LAYOUT_H

#include "driver/rados/rgw_object_layout_accessor.h"
#include "salad/include/model/data.h"

#include <datum/extent.h>

#include <cstddef>
#include <iterator>

class RGWRados;
struct RGWBucketInfo;
struct RGWObjStateManifest;

namespace rgw::salad::integration::detail {

namespace datum = ceph::salad::datum;

struct rados_object_extent final {
  rgw_raw_obj source;
  datum::byte_mapping geometry;
  bool head = false;
};

class rados_object_layout final {
  RGWRados& rados;
  rgw::object_layout::accessor positions;
  rgw_raw_obj head;
  const rgw_obj& logical_head;
  const rgw_placement_rule& head_placement;
  const rgw_raw_obj *observed_head;

 public:
  class iterator final {
    const rados_object_layout *layout = nullptr;
    rgw::object_layout::accessor::iterator position;

    iterator(const rados_object_layout& layout,
             rgw::object_layout::accessor::iterator position) noexcept;

    friend class rados_object_layout;

   public:
    using value_type = rados_object_extent;
    using difference_type = std::ptrdiff_t;
    using iterator_concept = std::input_iterator_tag;

    iterator() = default;

    value_type operator*() const;

    iterator& operator++() noexcept;
    void operator++(int) noexcept;

    bool operator==(const iterator&) const noexcept = default;
  };

  rados_object_layout(RGWRados& rados,
                      const RGWBucketInfo& bucket,
                      const RGWObjStateManifest& state,
                      const rgw_raw_obj *observed_head = nullptr);

  iterator end() const noexcept;
  iterator find(data::byte_count offset) const noexcept;
};

static_assert(std::input_iterator<rados_object_layout::iterator>);

} // namespace rgw::salad::integration::detail

#endif // RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_LAYOUT_H
