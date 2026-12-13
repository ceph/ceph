// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>

namespace rgw::s3 {

// Protocol controls are consumed separately from persistent user metadata:
void retain_user_metadata(auto& metadata)
{
  const auto controls = std::ranges::remove_if(metadata, [](const auto& entry) {
    return !entry.first.starts_with("x-amz-meta-");
  });
  metadata.erase(controls.begin(), controls.end());
}

} // namespace rgw::s3
