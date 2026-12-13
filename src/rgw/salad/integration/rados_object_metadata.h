// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "plumbing/rgw_bridge.h"

#include "driver/rados/rgw_obj_manifest.h"
#include "rgw_common.h"
#include "rgw_multipart_layout.h"
#include "rgw_restore_types.h"

#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace rgw::salad::integration {

inline std::optional<std::uint32_t> multipart_parts_count_for(
  const RGWObjManifest& manifest)
{
  const auto last_part = manifest.obj_end(nullptr).get_cur_part_id();

  if (0 == last_part) {
    return std::nullopt;
  }

  return static_cast<std::uint32_t>(1 == last_part ? 1 : last_part - 1);
}

inline std::optional<std::uint32_t> multipart_parts_count_for(
  const std::map<std::string, buffer::list>& attrs)
{
  const auto logical = rgw::multipart::read_layout(attrs);
  if (!logical) {
    throw buffer::malformed_input {"invalid completed multipart layout"};
  }
  if (*logical) {
    return (**logical).parts.size();
  }
  const auto encoded = attrs.find(RGW_ATTR_MANIFEST);

  if (std::end(attrs) == encoded) {
    return std::nullopt;
  }

  RGWObjManifest manifest;
  auto input = std::cbegin(encoded->second);

  decode(manifest, input);

  return multipart_parts_count_for(manifest);
}

// Manifests describe physical layout. The projection stores only the small
// multipart count needed by metadata responses:
inline std::vector<data::object_attr> metadata_source_attrs_for(
  const std::map<std::string, buffer::list>& attrs)
{
  std::vector<data::object_attr> result;
  result.reserve(std::size(attrs));

  for (const auto& [name, value] : attrs) {
    if (RGW_ATTR_MANIFEST == name || rgw::multipart::layout_attribute == name ||
        name.starts_with(rgw::restore::publication_prefix)) {
      continue;
    }

    result.push_back({
      .name = name,
      .value = plumbing::rgw_bridge::attr_value_for(value)
    });
  }

  return result;
}

} // namespace rgw::salad::integration
