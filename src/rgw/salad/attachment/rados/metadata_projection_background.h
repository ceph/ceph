// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <thread>

class DoutPrefixProvider;
class RGWRados;

namespace rgw::salad::attachment {

// The callable borrows running until the returned thread has joined:
[[nodiscard]] std::jthread start_metadata_projection_background(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  bool background_tasks,
  std::atomic<bool>& running) noexcept;

} // namespace rgw::salad::attachment
