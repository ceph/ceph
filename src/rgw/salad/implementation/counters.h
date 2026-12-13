// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_COUNTERS_H
 #define RGW_SALAD_IMPLEMENTATION_COUNTERS_H

#include "domain.h"

#include "rgw_perf_counters.h"

#include <string>

namespace ceph::salad::domain::rgw {

native::op_counters::CountersContainer lookup_counters(
  const std::string& user, const std::string& user_tenant,
  const std::string& bucket = {}, const std::string& bucket_tenant = {});

} // namespace ceph::salad::domain::rgw

#endif // RGW_SALAD_IMPLEMENTATION_COUNTERS_H
