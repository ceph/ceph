// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/mutation.h"

#include <optional>
#include <string>

namespace rgw::salad::operation {

// A receipt proves that the authoritative delete committed. Derived work can
// remain recoverable without inviting the caller to repeat the deletion:
struct object_delete_receipt final {
  bool delete_marker = false;
  std::string version_id;
  std::optional<int> post_commit_error;
};

using object_delete_error = mutation_error;
using object_delete_result = mutation_result<object_delete_receipt>;

} // namespace rgw::salad::operation
