// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "driver/rados/rgw_object_layout.h"
#include "driver/rados/rgw_object_layout_accessor.h"

#include "common/random_string.h"
#include "driver/rados/rgw_rados.h"

#include <cerrno>
#include <string>
#include <iterator>

namespace rgw::object_layout {

accessor::accessor(const std::uint64_t size) noexcept
  : size(size)
{
}

accessor::accessor(const RGWObjManifest& manifest) noexcept
  : manifest(std::cref(manifest)),
    size(manifest.get_obj_size())
{
}

auto accessor::begin() const noexcept -> iterator
{
  return iterator {*this, 0};
}

auto accessor::end() const noexcept -> iterator
{
  return iterator {*this, size};
}

auto accessor::find(const std::uint64_t offset) const noexcept -> iterator
{
  return iterator {*this, offset};
}

accessor::iterator::iterator(
  const accessor& layout,
  const std::uint64_t offset) noexcept
  : manifest(layout.manifest
      ? &layout.manifest->get()
      : nullptr),
    size(layout.size),
    position(manifest
      ? manifest->obj_find(nullptr, offset)
      : RGWObjManifest::obj_iterator {}),
    unmanifested_first(size <= offset ? size : 0)
{
}

auto accessor::iterator::operator*() const noexcept -> value_type
{
  if (!manifest) {
    return {
      .logical_first = unmanifested_first,
      .physical_first = unmanifested_first,
      .length = size - unmanifested_first
    };
  }

  return {
    .logical_first = position.get_stripe_ofs(),
    .physical_first = position.location_ofs(),
    .length = position.get_stripe_size()
  };
}

auto accessor::iterator::location() const
  -> std::optional<std::reference_wrapper<const rgw_obj_select>>
{
  if (!manifest) {
    return std::nullopt;
  }

  return std::cref(position.get_location());
}

bool accessor::iterator::operator==(const iterator& other) const noexcept
{
  if (manifest != other.manifest || size != other.size) {
    return false;
  }

  return manifest
    ? position == other.position
    : unmanifested_first == other.unmanifested_first;
}

auto accessor::iterator::operator++() noexcept -> iterator&
{
  if (manifest) {
    ++position;

    return *this;
  }

  unmanifested_first = size;

  return *this;
}

void accessor::iterator::operator++(int) noexcept
{
  ++*this;
}

int mutator::start(
  CephContext& context,
  RGWObjManifest& manifest,
  const rgw_placement_rule& head_placement,
  const std::optional<std::reference_wrapper<const rgw_placement_rule>>
    tail_placement,
  const rgw_bucket& bucket,
  const rgw_obj& object)
{
  this->manifest = std::ref(manifest);

  auto effective_tail = tail_placement
    ? tail_placement->get()
    : head_placement;
  effective_tail.inherit_from(head_placement);
  manifest.set_tail_placement(effective_tail, bucket);

  manifest.set_head(head_placement, object, 0);
  last_offset = 0;

  if (std::empty(manifest.get_prefix())) {
    char random[33];
    gen_rand_alphanumeric(&context, random, sizeof(random) - 1);

    auto prefix = std::string {"."};
    prefix.append(random);
    prefix.append("_");
    manifest.set_prefix(prefix);
  }

  if (!manifest.get_rule(0, &rule)) {
    return -EIO;
  }

  current_stripe_size = manifest.get_head_size()
    ? manifest.get_head_size()
    : rule.stripe_max_size;
  current_stripe = 0;

  manifest.set_tail_instance(object.key.instance);

  return 0;
}

int mutator::advance(const std::uint64_t offset)
{
  if (offset < last_offset) {
    return -EINVAL;
  }

  auto& manifest = this->manifest->get();
  const auto maximum_head = manifest.get_max_head_size();
  last_offset = offset;
  manifest.set_obj_size(offset);

  if (offset < maximum_head) {
    manifest.set_head_size(offset);

    return 0;
  }

  manifest.set_head_size(maximum_head);
  current_stripe = static_cast<int>(
    (offset - maximum_head) / rule.stripe_max_size);
  current_stripe_size = rule.stripe_max_size;

  if (0 == rule.start_part_num && maximum_head) {
    ++current_stripe;
  }

  return 0;
}

rgw_raw_obj mutator::current_object(RGWRados& rados) const
{
  return location(manifest->get(), rule.start_part_num,
                  current_stripe, last_offset).get_raw_obj(&rados);
}

} // namespace rgw::object_layout
