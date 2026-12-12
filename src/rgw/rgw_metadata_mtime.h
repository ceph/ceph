// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#pragma once

#include <algorithm>
#include <chrono>
#include <optional>
#include "common/ceph_time.h"

namespace rgw::metadata {

// Logged attribute updates need a replication clock independent of public
// Last-Modified. Advance past both clocks, even when wall time moves backwards.
inline std::optional<ceph::real_time> next_internal_mtime(
    ceph::real_time public_mtime, ceph::real_time previous,
    ceph::real_time now)
{
  const auto floor = std::max(public_mtime, previous);
  if (floor == ceph::real_time::max()) {
    return std::nullopt;
  }
  return std::max(now, floor + std::chrono::nanoseconds{1});
}

} // namespace rgw::metadata
