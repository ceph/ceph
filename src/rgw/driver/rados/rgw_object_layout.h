// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_obj_manifest.h"

#include <cstdint>
#include <optional>
#include <functional>
#include <string_view>

namespace rgw::object_layout {

// Resolve one position without exposing the durable record's naming rules to
// readers and writers:
rgw_obj_select location(const RGWObjManifest& manifest,
                        int part,
                        int stripe,
                        std::uint64_t logical_offset,
                        std::string_view override_prefix = {});

// Incrementally mutate a single-rule RADOS object layout while maintaining the
// byte-compatible manifest record required by existing objects and mixed-version
// clusters:
class mutator final {
  std::optional<std::reference_wrapper<RGWObjManifest>> manifest;
  std::uint64_t last_offset = 0;
  int current_stripe = 0;
  std::uint64_t current_stripe_size = 0;
  RGWObjManifestRule rule;

 public:
  int start(CephContext& context,
            RGWObjManifest& manifest,
            const rgw_placement_rule& head_placement,
            std::optional<std::reference_wrapper<const rgw_placement_rule>>
              tail_placement,
            const rgw_bucket& bucket,
            const rgw_obj& object);

  int advance(std::uint64_t offset);

  rgw_raw_obj current_object(RGWRados& rados) const;

  std::uint64_t stripe_capacity() const noexcept
  {
    return current_stripe_size;
  }
};

} // namespace rgw::object_layout
