// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "domain.h"
#include "driver/rados/rgw_rados.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace ceph::salad::domain::rgw {

// Borrow caller storage through the synchronous/yielding read, preserving capacity
// and complete native records for extended and internal consumers:
struct object_index_result final {
  std::vector<rgw_bucket_dir_entry>& rows;
  std::map<std::string, bool>& prefixes;
  rgw_obj_key& next_marker;
  bool& truncated;
};

int read_object_index(const DoutPrefixProvider& dpp, RGWRados::Bucket& target,
  RGWRados::Bucket::List::Params params, int maximum, object_index_result result,
  optional_yield y, std::optional<std::uint64_t> catalog_generation = {});

int read_object_index(const DoutPrefixProvider& dpp, RGWRados& rados, RGWBucketInfo& bucket,
  RGWRados::Bucket::List::Params params, int maximum, object_index_result result,
  optional_yield y, std::optional<std::uint64_t> catalog_generation = {});

} // namespace ceph::salad::domain::rgw
