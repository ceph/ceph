// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 * Copyright contributors to the Ceph project
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "rgw_op.h"

#include "include/scope_guard.h"
#include "rgw_perf_counters.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "salad/attachment/sal/owner_buckets.h"

#include <algorithm>
#include <exception>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#define dout_subsys ceph_subsys_rgw

namespace {

std::set<std::string> owner_policy_names(rgw::sal::Driver& driver)
{
  std::set<std::string> names;
  driver.get_zone()->get_zonegroup().get_placement_target_names(names);
  return names;
}

void accumulate_owner_usage(RGWUsageStats& total,
                            std::map<std::string, RGWUsageStats>& policies,
                            const std::span<const RGWBucketEnt> buckets)
{
  for (const auto& entry : buckets) {
    total.bytes_used += entry.size;
    total.bytes_used_rounded += entry.size_rounded;
    total.objects_count += entry.count;

    if (entry.placement_rule.name.empty()) {
      continue;
    }

    auto& policy = policies[entry.placement_rule.to_str()];
    policy.bytes_used += entry.size;
    policy.bytes_used_rounded += entry.size_rounded;
    policy.objects_count += entry.count;
    ++policy.buckets_count;
  }
  total.buckets_count += buckets.size();
}

} // anonymous namespace

bool RGWListBuckets::supports_native_account_metadata() const
{
  if (!s->penv.owner_user || !s->penv.site ||
      !std::holds_alternative<rgw_user>(s->owner.id) || s->auth.identity->is_anonymous()) {
    return false;
  }

  const auto identity_type = s->auth.identity->get_identity_type();
  if (TYPE_NONE != identity_type && TYPE_RGW != identity_type) {
    return false;
  }

  return s->account_name.empty() || rgw_user {s->account_name} == std::get<rgw_user>(s->owner.id);
}

int RGWListBuckets::prepare_account_metadata(optional_yield y)
{
  if (!native_owner_listing || !supports_native_account_metadata()) {
    if (const int ret = s->user->read_attrs(this, y); ret < 0) {
      return ret;
    }

    for (const auto& policy : owner_policy_names(*driver)) {
      policies_stats[policy] = {};
    }

    return 0;
  }

  native_account = std::make_unique<account_snapshot>();
  const int ret = s->penv.owner_user(this, y, std::get<rgw_user>(s->owner.id),
    native_account->info, native_account->attrs);

  if (ret < 0) {
    return ret;
  }

  for (const auto& [name, target] : s->penv.site->get_zonegroup().placement_targets) {
    policies_stats[name] = {};
  }

  return 0;
}

const RGWUserInfo& RGWListBuckets::account_info() const
{
  if (native_account) {
    return native_account->info;
  }

  return s->user->get_info();
}

const std::string& RGWListBuckets::account_display_name() const
{
  if (native_account) {
    return native_account->info.display_name;
  }

  return s->user->get_display_name();
}

int32_t RGWListBuckets::account_max_buckets() const
{
  if (native_account) {
    return native_account->info.max_buckets;
  }

  return s->user->get_max_buckets();
}

std::map<std::string, bufferlist>& RGWListBuckets::account_attrs()
{
  if (native_account) {
    return native_account->attrs;
  }

  return s->user->get_attrs();
}

void RGWListBuckets::execute_listing(const rgw::salad::owner_bucket_reader& reader,
                                     const rgw_user *native_user, optional_yield y)
{
  bool done = false;
  bool started = false;
  uint64_t total_count = 0;

  const uint64_t max_buckets = s->cct->_conf->rgw_list_buckets_max_chunk;

  auto counters = native_user ? rgw::op_counters::get(*native_user) : rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_list_buckets, 1);

  auto g = make_scope_guard([this, &started, exceptions = std::uncaught_exceptions()] {
      if (exceptions != std::uncaught_exceptions()) {
        return;
      }
      if (!started) {
        send_response_begin(false);
      }
      if (!started || 0 <= op_ret) {
        send_response_end();
      }
    });

  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  const bool account_metadata = supports_account_metadata();
  const auto selected = native_user
    ? rgw::salad::owner_bucket_selection {std::cref(reader), true}
    : rgw::salad::select_owner_buckets(reader, *driver, this);
  native_owner_listing = selected.native;

  if (account_metadata) {
    op_ret = prepare_account_metadata(y);
    if (op_ret < 0) {
      return;
    }
  }

  const auto details = should_get_stats() ? rgw::salad::owner_bucket_details::live_stats
      : native_account ? rgw::salad::owner_bucket_details::metadata
                       : rgw::salad::owner_bucket_details::cached;

  // Account headers cover the whole owner, independently of the response window:
  std::string account_marker;
  const std::string account_end_marker;
  auto& page_marker = account_metadata ? account_marker : marker;
  const auto& page_end_marker = account_metadata ? account_end_marker : end_marker;

  std::vector<RGWBucketEnt> buckets;
  std::string next_marker;
  do
   {
    if (limit == 0 && !account_metadata) {
      break;
    }

    uint64_t read_count = max_buckets;
    if (limit > 0 && !account_metadata) {
      read_count = std::min(limit - total_count, max_buckets);
    }

    if (s->auth.identity->is_anonymous()) {
      ldpp_dout(this, 20) << "skipping list_buckets() for anonymous user" << dendl;
      page_marker.clear();
      break;
    }

    const auto& tenant = native_account ? std::get<rgw_user>(s->owner.id).tenant
                                       : s->auth.identity->get_tenant();
    const rgw::salad::owner_bucket_request request {
      s->owner.id, tenant, page_marker, page_end_marker, read_count, details};
    op_ret = rgw::salad::read_owner_buckets(selected.read, this, y, request, buckets, next_marker);

    if (op_ret < 0) {
      /* hmm.. something wrong here.. the user was authenticated, so it
         should exist */
      ldpp_dout(this, 10) << "WARNING: failed on list_buckets owner="
			<< s->owner.id << dendl;
      break;
    }

    page_marker = std::move(next_marker);
    is_truncated = !page_marker.empty();
    if (account_metadata || !native_owner_listing) {
      accumulate_owner_usage(global_stats, policies_stats, buckets);
    }

    const auto result_count = std::size(buckets);
    total_count += result_count;
    done = !account_metadata && limit >= 0 && std::cmp_greater_equal(total_count, limit);

    if (!account_metadata && !started) {
      send_response_begin(0 != result_count);
      started = true;
    }

    if (!handle_listing_chunk(buckets)) {
      break;
    }
   }
  while (!page_marker.empty() && !done);

  rgw::op_counters::tinc(counters, l_rgw_op_list_buckets_lat, s->time_elapsed());
}

void RGWStatAccount::execute(optional_yield y)
{
  uint64_t max_buckets = s->cct->_conf->rgw_list_buckets_max_chunk;

  // Account headers include configured policies with no buckets:
  for (const auto& policy : owner_policy_names(*driver)) {
    policies_stats.emplace(policy, decltype(policies_stats)::mapped_type());
  }

  op_ret = 0;
  for (auto page : rgw::salad::owner_bucket_pages(s->penv.owner_buckets, *driver, this, y,
      s->owner.id, s->auth.identity->get_tenant(), max_buckets,
      rgw::salad::owner_bucket_details::live_stats)) {
    if (!page) {
      op_ret = page.error();
      /* hmm.. something wrong here.. the user was authenticated, so it
         should exist */
      ldpp_dout(this, 10) << "WARNING: failed on list_buckets owner="
			<< s->owner.id << " ret=" << op_ret << dendl;
      return;
    }

    accumulate_owner_usage(global_stats, policies_stats, *page);
  }
}
