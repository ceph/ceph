// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <string>
#include <vector>

namespace rgw::salad::operation {

struct bucket_tag final {
  std::string key;
  std::string value;

  friend bool operator==(const bucket_tag&, const bucket_tag&) = default;
};

using bucket_tags = std::vector<bucket_tag>;

// An absent value means that the bucket has no tag set; an empty sequence is
// a present, empty tag set:
using bucket_tags_state = std::optional<bucket_tags>;

} // namespace rgw::salad::operation
