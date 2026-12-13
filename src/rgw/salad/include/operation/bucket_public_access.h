// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>

namespace rgw::salad::operation {

struct bucket_public_access final {
  bool block_public_acls = false;
  bool ignore_public_acls = false;
  bool block_public_policy = false;
  bool restrict_public_buckets = false;

  constexpr bool operator==(const bucket_public_access&) const = default;
};

// An absent value means that the bucket has no public-access configuration:
using bucket_public_access_state = std::optional<bucket_public_access>;

} // namespace rgw::salad::operation
