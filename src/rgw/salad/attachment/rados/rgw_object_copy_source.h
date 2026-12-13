// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/implementation/rados_resources.h"

#include <cstdint>
#include <map>
#include <memory>
#include <string>

class DoutPrefixProvider;
class RGWRados;
class RGWObjectCtx;
class RGWGetDataCB;
struct rgw_obj;
struct rgw_obj_key;

namespace rgw::salad::integration {

namespace detail {
struct rados_object_copy_state;
struct rados_object_copy_source_state;
}

struct rados_object_copy_observation final {
  const rgw_obj& object;
  const std::map<std::string, ceph::buffer::list>& attrs;
  ceph::real_time mtime;
  std::uint64_t size;
  std::uint64_t accounted_size;
  bool cloud_tiered;
};

// Bucket values and the selected head/manifest remain owned through policy,
// transforms, execution and source logging. Observation never reselects a head.
class rados_object_copy_source final {
  std::unique_ptr<detail::rados_object_copy_source_state> state;

  friend struct detail::rados_object_copy_state;

public:
  rados_object_copy_source(
    RGWRados& rados, rados_request_resources resources,
    const rgw_obj_key& requested);
  rados_object_copy_source(rados_object_copy_source&&) noexcept;
  rados_object_copy_source(const rados_object_copy_source&) = delete;

  ~rados_object_copy_source();

  rados_object_copy_source& operator=(
    rados_object_copy_source&&) noexcept;
  rados_object_copy_source& operator=(
    const rados_object_copy_source&) = delete;

  [[nodiscard]] rados_request_resources& resources() noexcept;
  [[nodiscard]] RGWObjectCtx& context() noexcept;
  [[nodiscard]] rados_object_copy_observation observation() const noexcept;

  [[nodiscard]] int observe(
    const DoutPrefixProvider& dpp, optional_yield y) noexcept;

  // Native byte offsets have already been adjusted by the caller's read filters.
  // The callback is borrowed until this synchronous read finishes, including yields.
  [[nodiscard]] int read(
    const DoutPrefixProvider& dpp, std::int64_t first, std::int64_t last,
    RGWGetDataCB& callback, optional_yield y) noexcept;
};

} // namespace rgw::salad::integration
