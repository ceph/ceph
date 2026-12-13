// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"
#include "operation/mutation.h"

#include <cstdint>
#include <optional>
#include <string>

namespace rgw::salad::operation {

enum struct object_write_disposition : std::uint8_t {
  committed,
  superseded
};

// A successful native write may either cross its commit boundary or lose a
// concurrent race which RGW deliberately accepts as a successful PUT:
struct object_write_receipt final {
  data::object_identity object;
  data::object_time mtime;
  std::string etag;
  data::byte_count size = 0;
  object_write_disposition disposition = object_write_disposition::committed;
  std::optional<int> post_commit_error;
};

using object_write_error = mutation_error;
using object_write_result = mutation_result<object_write_receipt>;

} // namespace rgw::salad::operation
