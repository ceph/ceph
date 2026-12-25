// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#pragma once

#include <optional>
#include <span>
#include <string>
#include <vector>
#include "common/ceph_json.h"

namespace rgw::auth::sts::detail {

// Returned keys are owned by the parsed JWKS and must not outlive it.
// Keep the all-key fallback when the token has no kid or no key matches.
inline std::vector<const ceph_json::value*> select_jwks_keys(
    std::span<const ceph_json::value> keys, const std::optional<std::string>& token_kid)
{
  std::vector<const ceph_json::value*> all_keys;
  std::vector<const ceph_json::value*> matching_keys;
  for (const auto& key : keys) {
    all_keys.push_back(&key);
    if (!token_kid) {
      continue;
    }
    const auto kid = ceph_json::field<std::string>(key, "kid");
    if (!kid || *kid != *token_kid) {
      continue;
    }
    if (const auto use = ceph_json::field<std::string>(key, "use");
        use && *use != "sig") {
      continue;
    }
    matching_keys.push_back(&key);
  }
  if (!matching_keys.empty()) {
    return matching_keys;
  }
  return all_keys;
}

} // namespace rgw::auth::sts::detail
