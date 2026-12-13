// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_obj_manifest.h"

#include <ranges>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <functional>

namespace rgw::object_layout {

// A normalized mapping from an object's logical bytes to one physical object:
struct extent final {
  std::uint64_t logical_first;
  std::uint64_t physical_first;
  std::uint64_t length;

  bool operator==(const extent&) const = default;
};

// Traverse an existing object's layout without exposing its durable manifest
// rules. Object locations remain lazy because many consumers need only the
// byte mapping:
class accessor final : public std::ranges::view_interface<accessor> {
  std::optional<std::reference_wrapper<const RGWObjManifest>> manifest;
  std::uint64_t size = 0;

 public:
  class iterator final {
    const RGWObjManifest *manifest = nullptr;
    std::uint64_t size = 0;
    RGWObjManifest::obj_iterator position;
    std::uint64_t unmanifested_first = 0;

    iterator(const accessor& layout, std::uint64_t offset) noexcept;

    friend class accessor;

   public:
    using value_type = extent;
    using difference_type = std::ptrdiff_t;
    using iterator_concept = std::input_iterator_tag;

    iterator() = default;

    value_type operator*() const noexcept;

    // The location belongs to this iterator and remains valid only until its
    // next increment:
    std::optional<std::reference_wrapper<const rgw_obj_select>> location() const;

    iterator& operator++() noexcept;
    void operator++(int) noexcept;

    bool operator==(const iterator& other) const noexcept;
  };

  explicit accessor(std::uint64_t size) noexcept;
  // The manifest is not owned and must outlive every resulting iterator:
  explicit accessor(const RGWObjManifest& manifest) noexcept;
  accessor(RGWObjManifest&&) = delete;
  accessor(const RGWObjManifest&&) = delete;

  iterator begin() const noexcept;
  iterator end() const noexcept;
  iterator find(std::uint64_t offset) const noexcept;
};

static_assert(std::input_iterator<accessor::iterator>);
static_assert(std::ranges::view<accessor>);
static_assert(std::ranges::input_range<accessor>);

} // namespace rgw::object_layout

template <>
inline constexpr bool std::ranges::enable_borrowed_range<
  rgw::object_layout::accessor> = true;

static_assert(std::ranges::borrowed_range<rgw::object_layout::accessor>);
