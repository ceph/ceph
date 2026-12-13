// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"

#include "common/async/yield_context.h"

#include <expected>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;
struct rgw_obj;

namespace rgw::salad::integration {

// Validate the cached RADOS generation on the bucket-index shard selected by
// this object. Catalog transitions require request traffic to be quiesced, so
// this guard may safely precede the ordinary native HEAD operation:
auto guard_rados_catalog_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const rgw_obj& object,
  const operation::catalog_authority_binding<
    operation::rados_catalog_store>& binding,
  optional_yield y) -> std::expected<void, int>;

} // namespace rgw::salad::integration
