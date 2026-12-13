// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "counters.h"

#include <memory>
#include <string_view>

namespace rgw::op_counters {

// The existing RGW process owns these caches and their lifetime:
extern ceph::perf_counters::PerfCountersCache *user_counters_cache;
extern ceph::perf_counters::PerfCountersCache *bucket_counters_cache;
extern const std::string rgw_user_op_counters_key;
extern const std::string rgw_bucket_op_counters_key;

} // namespace rgw::op_counters

namespace ceph::salad::domain::rgw {

namespace {

std::shared_ptr<PerfCounters> lookup(ceph::perf_counters::PerfCountersCache *cache,
                                    const std::string& group, const std::string_view label,
                                    const std::string& name, const std::string& tenant)
{
  if (!cache || name.empty()) {
    return {};
  }

  const auto key = tenant.empty()
    ? ceph::perf_counters::key_create(group, {{label, name}})
    : ceph::perf_counters::key_create(group, {{label, name}, {"tenant", tenant}});

  return cache->get(key);
}

} // anonymous namespace

native::op_counters::CountersContainer lookup_counters(
  const std::string& user, const std::string& user_tenant,
  const std::string& bucket, const std::string& bucket_tenant)
{
  using namespace native::op_counters;

  return {
    lookup(user_counters_cache, rgw_user_op_counters_key, "user", user, user_tenant),
    lookup(bucket_counters_cache, rgw_bucket_op_counters_key, "bucket", bucket, bucket_tenant)
  };
}

} // namespace ceph::salad::domain::rgw
