// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_H

#include "domain.h"
#include "model/direct_bucket.h"
#include "salad/attachment/rados/rgw_object_metadata_route.h"

#include <optional>

class RGWOp;
struct req_state;

namespace ceph::salad::domain::rgw {

// Call after bucket policy preparation; reuse its policy and attribute snapshot
// The native observation owns attributes through completion. Unsupported enclosing
// requests may decline before response/effects; accepted errors are final:
std::optional<int> observe_object_permissions(RGWOp& operation, req_state& state,
  native::salad::integration::object_metadata_route_features features, optional_yield y);

#ifdef WITH_RADOSGW_RADOS
int observe_object_permissions(RGWOp& operation, req_state& state,
  native::salad::direct::bucket_binding binding, optional_yield y);
#endif

} // namespace ceph::salad::domain::rgw

#endif
