// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"

#include "common/async/yield_context.h"
#include "include/rados/librados_fwd.hpp"
#include "include/buffer_fwd.h"

#include <string>

class DoutPrefixProvider;
class RGWSI_Zone;
struct rgw_bucket;

namespace rgw::salad::attachment {

struct catalog_mutation_request final {
  const DoutPrefixProvider& dpp;
  optional_yield y;
  librados::Rados& cluster;
  RGWSI_Zone& zone;
  const rgw_bucket& bucket;
  const librados::IoCtx& source;
  const std::string& source_object;
  int source_partition;
  const operation::catalog_operation_binding& binding;
  const std::string& token;
  const ceph::buffer::list *completion = nullptr;

  // Skip the native result prefix already decoded by the caller:
  unsigned completion_prefix_bytes = 0;

  // An intermediate version completion may continue into its OLH link:
  bool allow_awaiting_join = false;

  // Only a running recovery worker may own deferred source collection:
  bool defer_source_cleanup = false;
};

// Applies the final canonical event emitted by one native index completion to
// the catalog backend frozen for that operation:
[[nodiscard]] int apply_catalog_mutation(catalog_mutation_request request) noexcept;

} // namespace rgw::salad::attachment
