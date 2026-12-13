// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_layout.h"

#include "driver/rados/rgw_rados.h"

#include <utility>

namespace rgw::salad::integration::detail {

rados_object_layout::rados_object_layout(
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const RGWObjStateManifest& state,
  const rgw_raw_obj *observed_head)
  : rados(rados),
    positions(state.manifest
      ? rgw::object_layout::accessor {*state.manifest}
      : rgw::object_layout::accessor {state.state.size}),
    logical_head(state.state.obj),
    head_placement(state.manifest
      ? state.manifest->get_head_placement_rule() : bucket.placement_rule),
    observed_head(observed_head)
{
  if (observed_head) {
    return;
  }

  if (state.manifest) {
    rados.obj_to_raw(state.manifest->get_head_placement_rule(),
                     state.manifest->get_obj(), &head);

    return;
  }

  rados.obj_to_raw(bucket.placement_rule, state.state.obj, &head);
}

rados_object_layout::iterator::iterator(
  const rados_object_layout& layout,
  rgw::object_layout::accessor::iterator position) noexcept
  : layout(&layout),
    position(std::move(position))
{
}

auto rados_object_layout::iterator::operator*() const -> value_type
{
  const auto mapped = *position;
  const auto location = position.location();

  // Select the observed head before any current-placement resolution:
  if (layout->observed_head &&
      (!location || location->get().refers_to(layout->logical_head, layout->head_placement))) {
    return {
      .source = *layout->observed_head,
      .geometry = {{mapped.logical_first, mapped.length}, mapped.physical_first},
      .head = true
    };
  }

  auto source = location
    ? location->get().get_raw_obj(&layout->rados)
    : layout->head;
  const auto& head = layout->observed_head ? *layout->observed_head : layout->head;
  const auto is_head = head == source;

  return {
    .source = std::move(source),
    .geometry = {{mapped.logical_first, mapped.length}, mapped.physical_first},
    .head = is_head
  };
}

auto rados_object_layout::iterator::operator++() noexcept -> iterator&
{
  ++position;

  return *this;
}

void rados_object_layout::iterator::operator++(int) noexcept
{
  ++*this;
}

auto rados_object_layout::end() const noexcept -> iterator
{
  return iterator {*this, std::end(positions)};
}

auto rados_object_layout::find(const data::byte_count offset) const noexcept
  -> iterator
{
  return iterator {*this, positions.find(offset)};
}

} // namespace rgw::salad::integration::detail
