// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "bucket_listing.h"
#include "account.h"
#include "cls/typed_client.h"
#include "cls/user/cls_user_protocol.h"
#include "common/async/yield_context.h"
#include "rgw_common.h"
#include "rgw_tools.h"
#include "rgw_rados.h"
#include "salad/integration/owner_bucket_metadata.h"
#include "salad/integration/owner_buckets.h"
#include "services/svc_bucket.h"
#include "services/svc_user.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <iterator>
#include <optional>
#include <utility>

#define dout_subsys ceph_subsys_rgw

namespace rgwrados::buckets {

rgw_raw_obj get_owner_buckets_obj(RGWSI_User& user,
                                  RGWSI_Zone&,
                                  const rgw_user& owner)
{
  return user.get_buckets_obj(owner);
}

rgw_raw_obj get_owner_buckets_obj(RGWSI_User&,
                                  RGWSI_Zone& zone,
                                  const rgw_account_id& owner)
{
  return rgwrados::account::get_buckets_obj(
    zone.get_zone_params(), owner);
}

int list(const DoutPrefixProvider *dpp, optional_yield y,
         librados::Rados& rados, const rgw_raw_obj& obj,
         const std::string_view tenant, const std::string& start_marker,
         const std::string& end_marker, uint64_t max,
         std::vector<RGWBucketEnt>& buckets, std::string& next_marker)
{
  // Preserve the input before clearing a potentially aliased continuation output:
  std::string marker = start_marker;
  std::optional<std::string> saved_end_marker;
  const std::string& upper_bound = &end_marker == &next_marker
    ? saved_end_marker.emplace(end_marker) : end_marker;

  buckets.clear();
  next_marker.clear();

  if (0 == max) {
    return 0;
  }

  rgw_rados_ref ref;
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  for (;;) {
    const uint64_t count = max - std::size(buckets);
    cls_user_list_buckets_op request;
    request.marker = std::move(marker);
    request.end_marker = upper_bound;
    request.max_entries = count;
    std::optional<::cls::user::list_buckets_protocol::completion_type> completed;
    librados::ObjectReadOperation op;
    ::cls::append(op, ::cls::user::list_buckets, request,
        [&completed](auto result) noexcept { completed.emplace(std::move(result)); });

    ::ceph::buffer::list bl;
    int r = ref.operate(dpp, std::move(op), &bl, y);
    if (r == -ENOENT) {
      return 0;
    }
    if (r < 0) {
      return r;
    }
    if (!completed) {
      return -EIO;
    }
    if (!*completed) {
      return completed->error();
    }

    auto& page = completed->value();
    auto& entries = page.entries;

    if (std::size(entries) > count ||
        (page.truncated && (page.marker.empty() || page.marker <= request.marker))) {
      return -EIO;
    }

    if (buckets.empty()) {
      buckets.reserve(std::size(entries));
    }

    for (auto& entry : entries) {
      buckets.emplace_back(tenant, std::move(entry));
    }

    if (!page.truncated) {
      return 0;
    }

    marker = std::move(page.marker);
    if (std::size(buckets) == max) {
      next_marker = std::move(marker);

      return 0;
    }
  }
}

int list(const DoutPrefixProvider *dpp, optional_yield y, RGWRados& rados,
         const rgw::salad::owner_bucket_request& request,
         std::vector<RGWBucketEnt>& buckets, std::string& next_marker)
{
  const auto object = std::visit([&rados](const auto& owner) {
    return get_owner_buckets_obj(*rados.svc.user, *rados.svc.zone, owner);
  }, request.owner);
  if (const int ret = list(dpp, y, *rados.get_rados_handle(), object, request.tenant,
                           request.marker, request.end_marker, request.maximum,
                           buckets, next_marker); ret < 0) {
    return ret;
  }
  if (rgw::salad::owner_bucket_details::cached == request.details || std::empty(buckets)) {
    return 0;
  }

  if (const int enriched = rgw::salad::enrich_owner_buckets(
          dpp, y, *rados.svc.bucket, request.details, buckets);
      enriched < 0 && -ENOENT != enriched) {
    ldpp_dout(dpp, 0) << "ERROR: could not get metadata or stats for buckets" << dendl;
    return enriched;
  }
  return 0;
}

} // namespace rgwrados::buckets

namespace rgw::salad {

owner_bucket_reader bind_owner_buckets(RGWRados& rados)
{
  return [&rados](const DoutPrefixProvider *dpp, const optional_yield& y,
                   const owner_bucket_request& request,
                   std::vector<RGWBucketEnt>& buckets, std::string& next_marker) {
    return rgwrados::buckets::list(dpp, y, rados, request, buckets, next_marker);
  };
}

owner_user_reader bind_owner_user(RGWRados& rados)
{
  return [&rados](const DoutPrefixProvider *dpp, const optional_yield& y,
                  const rgw_user& owner, RGWUserInfo& info,
                  std::map<std::string, ceph::buffer::list>& attrs) {
    if (!rados.svc.user) {
      return -EIO;
    }

    return rados.svc.user->read_user_info(
      owner, &info, nullptr, nullptr, nullptr, &attrs, y, dpp);
  };
}

int enrich_owner_buckets(const DoutPrefixProvider *dpp, optional_yield y,
                         RGWSI_Bucket& metadata, const owner_bucket_details details,
                         std::vector<RGWBucketEnt>& buckets)
{
  if (owner_bucket_details::cached == details || std::empty(buckets)) {
    return 0;
  }

  if (owner_bucket_details::live_stats == details) {
    const auto ret = metadata.read_buckets_stats(buckets, y, dpp);

    return 0 > ret ? ret : 0;
  }

  for (auto& row : buckets) {
    RGWBucketInfo info;
    ceph::real_time modification_time;
    if (const auto ret = metadata.read_bucket_info(
          row.bucket, &info, &modification_time, nullptr, boost::none, y, dpp); 0 > ret) {
      if (-ENOENT == ret) {
        continue;
      }
      return ret;
    }

    row.placement_rule = std::move(info.placement_rule);
    row.modification_time = modification_time;
  }

  return 0;
}

} // namespace rgw::salad
