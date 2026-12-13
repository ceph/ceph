// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <string_view>

#include "common/async/yield_context.h"

class DoutPrefixProvider;
class RGWRados;
class RGWObjVersionTracker;

struct RGWBucketInfo;
struct rgw_pubsub_bucket_topics;
struct rgw_pubsub_topic;
struct rgw_pubsub_topics;

namespace rgw::pubsub::rados {

inline constexpr std::string_view topics_prefix = "pubsub.";
inline constexpr std::string_view bucket_topics_infix = ".bucket.";

std::string bucket_topics_oid(const RGWBucketInfo& bucket);
std::string account_topics_oid(std::string_view tenant);

int read_bucket_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const RGWBucketInfo& bucket,
  rgw_pubsub_bucket_topics& topics,
  RGWObjVersionTracker *objv_tracker,
  optional_yield y);

int read_account_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  std::string_view tenant,
  rgw_pubsub_topics& topics,
  RGWObjVersionTracker *objv_tracker,
  optional_yield y);

int stat_account_topics(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  std::string_view tenant,
  optional_yield y);

int read_topic(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  std::string_view tenant,
  std::string_view name,
  rgw_pubsub_topic& topic,
  optional_yield y);

} // namespace rgw::pubsub::rados
