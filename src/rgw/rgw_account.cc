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

#include "rgw_account.h"

#include <algorithm>
#include <fmt/format.h>

#include "common/random_string.h"
#include "common/utf8.h"
#include "include/scope_guard.h"

#include "rgw_arn.h"
#include "rgw_oidc_provider.h"
#include "rgw_quota.h"
#include "rgw_role.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::account {

// account ids start with 'RGW' followed by 17 numeric digits
static constexpr std::string_view id_prefix = "RGW";
static constexpr std::size_t id_len = 20;

std::string generate_id(CephContext* cct)
{
  // fill with random numeric digits
  std::string id = gen_rand_numeric(cct, id_len);
  // overwrite the prefix bytes
  std::copy(id_prefix.begin(), id_prefix.end(), id.begin());
  return id;
}

bool validate_id(std::string_view id, std::string* err_msg)
{
  if (id.size() != id_len) {
    if (err_msg) {
      *err_msg = fmt::format("account id must be {} bytes long", id_len);
    }
    return false;
  }
  if (id.compare(0, id_prefix.size(), id_prefix) != 0) {
    if (err_msg) {
      *err_msg = fmt::format("account id must start with {}", id_prefix);
    }
    return false;
  }
  auto suffix = id.substr(id_prefix.size());
  // all remaining bytes must be digits
  constexpr auto digit = [] (int c) { return std::isdigit(c); };
  if (!std::all_of(suffix.begin(), suffix.end(), digit)) {
    if (err_msg) {
      *err_msg = "account id must end with numeric digits";
    }
    return false;
  }
  return true;
}

bool validate_name(std::string_view name, std::string* err_msg)
{
  if (name.empty()) {
    if (err_msg) {
      *err_msg = "account name must not be empty";
    }
    return false;
  }
  // must not contain the tenant delimiter $
  if (name.find('$') != name.npos) {
    if (err_msg) {
      *err_msg = "account name must not contain $";
    }
    return false;
  }
  // must not contain the metadata section delimeter :
  if (name.find(':') != name.npos) {
    if (err_msg) {
      *err_msg = "account name must not contain :";
    }
    return false;
  }
  // must be valid utf8
  if (check_utf8(name.data(), name.size()) != 0) {
    if (err_msg) {
      *err_msg = "account name must be valid utf8";
    }
    return false;
  }
  return true;
}

ARN root_arn(std::string id)
{
  const std::string region; // empty
  return {Partition::aws, Service::iam, region, std::move(id), "root"};
}


int create(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  // validate account name if specified
  if (!op_state.account_name.empty() &&
      !validate_name(op_state.account_name, &err_msg)) {
    return -EINVAL;
  }

  // users in the account must share its tenant, so it has to be a valid
  // tenant name for them
  if (rgw_validate_tenant_name(op_state.tenant) < 0) {
    err_msg = "tenant name may only contain alphanumeric and _ characters";
    return -EINVAL;
  }

  auto info = RGWAccountInfo{
    .tenant = op_state.tenant,
    .name = op_state.account_name,
    .email = op_state.email,
  };

  if (op_state.max_users) {
    info.max_users = *op_state.max_users;
  }
  if (op_state.max_roles) {
    info.max_roles = *op_state.max_roles;
  }
  if (op_state.max_groups) {
    info.max_groups = *op_state.max_groups;
  }
  if (op_state.max_access_keys) {
    info.max_access_keys = *op_state.max_access_keys;
  }
  if (op_state.max_buckets) {
    info.max_buckets = *op_state.max_buckets;
  }

  const ConfigProxy& conf = dpp->get_cct()->_conf;
  rgw_apply_default_account_quota(info.quota, conf);
  rgw_apply_default_bucket_quota(info.bucket_quota, conf);

  // account id is optional, but must be valid
  if (op_state.account_id.empty()) {
    info.id = generate_id(dpp->get_cct());
  } else if (!validate_id(op_state.account_id, &err_msg)) {
    return -EINVAL;
  } else {
    info.id = op_state.account_id;
  }

  constexpr RGWAccountInfo* old_info = nullptr;
  constexpr bool exclusive = true;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  objv.generate_new_write_ver(dpp->get_cct());

  int ret = driver->store_account(dpp, y, exclusive, info,
                                  old_info, attrs, objv);
  if (ret < 0) {
    return ret;
  }

  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

int modify(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  if (ret < 0) {
    return ret;
  }
  const RGWAccountInfo old_info = info;

  if (!op_state.tenant.empty() && op_state.tenant != info.tenant) {
    err_msg = "cannot modify account tenant";
    return -EINVAL;
  }

  if (!op_state.account_name.empty()) {
    // name must be valid
    if (!validate_name(op_state.account_name, &err_msg)) {
      return -EINVAL;
    }
    info.name = op_state.account_name;
  }

  if (!op_state.email.empty()) {
    info.email = op_state.email;
  }

  if (op_state.max_users) {
    info.max_users = *op_state.max_users;
  }
  if (op_state.max_roles) {
    info.max_roles = *op_state.max_roles;
  }
  if (op_state.max_groups) {
    info.max_groups = *op_state.max_groups;
  }
  if (op_state.max_access_keys) {
    info.max_access_keys = *op_state.max_access_keys;
  }
  if (op_state.max_buckets) {
    info.max_buckets = *op_state.max_buckets;
  }

  RGWQuotaInfo* pquota = nullptr;
  if (op_state.quota_scope == "account") {
    pquota = &info.quota;
  } else if (op_state.quota_scope == "bucket") {
    pquota = &info.bucket_quota;
  }
  if (pquota) {
    if (op_state.quota_max_size) {
      pquota->max_size = *op_state.quota_max_size;
    }
    if (op_state.quota_max_objects) {
      pquota->max_objects = *op_state.quota_max_objects;
    }
    if (op_state.quota_enabled) {
      pquota->enabled = *op_state.quota_enabled;
    }
  }

  constexpr bool exclusive = false;

  ret = driver->store_account(dpp, y, exclusive, info, &old_info, attrs, objv);
  if (ret < 0) {
    return ret;
  }

  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

int remove(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  if (ret < 0) {
    return ret;
  }

  // make sure the account is empty
  constexpr std::string_view path_prefix; // empty
  constexpr uint32_t max_items = 100;

  rgw::sal::BucketList vector_buckets;
  do {
    // the vector buckets of an account are kept in the namespace of the account
    ret = driver->list_vector_buckets(dpp, info.id, info.id,
                                      vector_buckets.next_marker, "",
                                      max_items, vector_buckets, y);
    if (ret < 0) {
      err_msg = "Unable to list account vector buckets";
      return ret;
    }

    if (!vector_buckets.buckets.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all vector buckets are removed.";
      return -EEXIST; // change to code that maps to 409: conflict
    }

    for (const auto& ent : vector_buckets.buckets) {
      std::unique_ptr<rgw::sal::VectorBucket> vector_bucket;
      ret = driver->load_vector_bucket(dpp, ent.bucket, &vector_bucket, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to load vector bucket {}", ent.bucket.name);
        return ret;
      }

      // the indexes hold the data of the vector bucket, and are purged with it
      constexpr bool delete_indexes = true;
      ret = vector_bucket->remove(dpp, delete_indexes, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete vector bucket {}", ent.bucket.name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account vector bucket {}", ent.bucket.name);
    }
  } while (!vector_buckets.next_marker.empty());

  rgw::sal::UserList users;
  do {
    ret = driver->list_account_users(dpp, y, info.id, info.tenant, path_prefix,
                                     users.next_marker, max_items, users);
    if (ret < 0) {
      err_msg = "Unable to list account users";
      return ret;
    }
    if (!users.users.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all users are removed.";
      return -ENOTEMPTY;
    }

    for (const auto& info : users.users) {
      auto user = driver->get_user(info.user_id);
      ret = user->remove_user(dpp, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete user {}", info.user_id.to_str());
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account user {}", info.user_id.to_str());
    }
  } while (!users.next_marker.empty());

  constexpr bool need_stats = false;
  rgw::sal::BucketList buckets;
  do {
    ret = driver->list_buckets(dpp, info.id, info.tenant,
                               buckets.next_marker, "",
                               max_items, need_stats, buckets, y);
    if (ret < 0) {
      err_msg = "Unable to list account buckets";
      return ret;
    }

    if (!buckets.buckets.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all buckets are removed.";
      return -EEXIST; // change to code that maps to 409: conflict
    }

    for (const auto& ent : buckets.buckets) {
      std::unique_ptr<rgw::sal::Bucket> bucket;
      ret = driver->load_bucket(dpp, ent.bucket, &bucket, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to load bucket {}", ent.bucket.name);
        return ret;
      }

      constexpr bool delete_objects = true;
      ret = bucket->remove(dpp, delete_objects, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete bucket {}", ent.bucket.name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account bucket {}", ent.bucket.name);
    }
  } while (!buckets.next_marker.empty());

  rgw::sal::RoleList roles;
  do {
    ret = driver->list_account_roles(dpp, y, info.id, path_prefix,
                                     roles.next_marker, max_items, roles);
    if (ret < 0) {
      err_msg = "Unable to list account roles";
      return ret;
    }
    if (!roles.roles.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all roles are removed.";
      return -ENOTEMPTY;
    }

    for (const auto& info : roles.roles) {
      auto role = driver->get_role(info);
      ret = role->delete_obj(dpp, y);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete role {}", info.arn);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account role {}", info.arn);
    }
  } while (!roles.next_marker.empty());

  rgw::sal::GroupList groups;
  do {
    ret = driver->list_account_groups(dpp, y, info.id, path_prefix,
                                      groups.next_marker, max_items, groups);
    if (ret < 0) {
      err_msg = "Unable to list account groups";
      return ret;
    }
    if (!groups.groups.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all groups are removed.";
      return -ENOTEMPTY;
    }

    for (const auto& info : groups.groups) {
      RGWObjVersionTracker objv;
      ret = driver->remove_group(dpp, y, info, objv);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete group {}", info.id);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account group {}", info.id);
    }
  } while (!groups.next_marker.empty());

  std::vector<RGWOIDCProviderInfo> providers;
  ret = driver->get_oidc_providers(dpp, y, info.id, providers);
  if (ret < 0) {
    err_msg = "Unable to list account oidc providers";
    return ret;
  }
  if (!providers.empty() && !op_state.purge_data) {
    err_msg = "The account cannot be deleted until all OpenIDConnectProviders are removed.";
    return -ENOTEMPTY;
  }

  for (const auto& oidc : providers) {
    const auto url = url_remove_prefix(oidc.provider_url); // strip scheme://
    ret = driver->delete_oidc_provider(dpp, y, info.id, url);
    if (ret < 0) {
      err_msg = fmt::format("unable to delete oidc provider {}", oidc.provider_url);
      return ret;
    }
    ldpp_dout_fmt(dpp, 1, "Deleted account oidc provider {}", oidc.provider_url);
  }

  rgw::sal::TopicList topics;
  do {
    ret = driver->list_account_topics(dpp, y, info.tenant,
                                      topics.next_marker, max_items, topics);
    if (ret < 0) {
      err_msg = "Unable to list account topics";
      return ret;
    }
    if (!topics.topics.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all topics are removed.";
      return -ENOTEMPTY;
    }

    for (const auto& topic_name : topics.topics) {
      RGWObjVersionTracker objv;
      ret = driver->remove_topic_v2(topic_name, info.tenant, objv, y, dpp);
      if (ret < 0) {
        err_msg = fmt::format("unable to delete topic {}", topic_name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account topic {}", topic_name);
    }
  } while (!topics.next_marker.empty());

  return driver->delete_account(dpp, y, info, objv);
}

int info(const DoutPrefixProvider* dpp,
         rgw::sal::Driver* driver,
         AdminOpState& op_state,
         std::string& err_msg,
         RGWFormatterFlusher& flusher,
         optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  if (ret < 0) {
    return ret;
  }

  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

int stats(const DoutPrefixProvider* dpp,
          rgw::sal::Driver* driver,
          AdminOpState& op_state,
          bool sync_stats,
          bool reset_stats,
          std::string& err_msg,
          RGWFormatterFlusher& flusher,
          optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs; // ignored
  RGWObjVersionTracker objv; // ignored

  if (!op_state.account_id.empty()) {
    // look up account by id
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  } else if (!op_state.account_name.empty()) {
    // look up account by tenant/name
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else {
    err_msg = "requires account id or name";
    return -EINVAL;
  }
  if (ret < 0) {
    err_msg = "failed to load account";
    return ret;
  }

  const rgw_owner owner = rgw_account_id{info.id};

  if (sync_stats) {
    ret = rgw_sync_all_stats(dpp, y, driver, owner, info.tenant);
    if (ret < 0) {
      err_msg = "failed to sync account stats";
      return ret;
    }
  } else if (reset_stats) {
    ret = driver->reset_stats(dpp, y, owner);
    if (ret < 0) {
      err_msg = "failed to reset account stats";
      return ret;
    }
  }

  RGWStorageStats stats;
  ceph::real_time last_synced;
  ceph::real_time last_updated;
  ret = driver->load_stats(dpp, y, owner, stats,
                           last_synced, last_updated);
  if (ret < 0) {
    return ret;
  }

  flusher.start(0);
  auto f = flusher.get_formatter();
  f->open_object_section("AccountStats");
  encode_json("stats", stats, f);
  encode_json("last_synced", last_synced, f);
  encode_json("last_updated", last_updated, f);
  f->close_section(); // AccountStats
  flusher.flush();

  return 0;
}

// dump an account's info and storage stats as a single object. returns
// -ENOENT if the account doesn't exist
static int dump_info_and_stats(const DoutPrefixProvider* dpp,
                               rgw::sal::Driver* driver,
                               std::string_view account_id,
                               ceph::Formatter* f, optional_yield y)
{
  RGWAccountInfo info;
  rgw::sal::Attrs attrs; // ignored
  RGWObjVersionTracker objv; // ignored
  int ret = driver->load_account_by_id(dpp, y, account_id, info, attrs, objv);
  if (ret < 0) {
    return ret;
  }

  RGWStorageStats stats;
  ceph::real_time last_synced;
  ceph::real_time last_updated;
  ret = driver->load_stats(dpp, y, rgw_account_id{info.id}, stats,
                           last_synced, last_updated);
  if (ret < 0) {
    return ret;
  }

  f->open_object_section("account");
  encode_json("info", info, f);
  encode_json("stats", stats, f);
  encode_json("last_synced", last_synced, f);
  encode_json("last_updated", last_updated, f);
  f->close_section(); // account
  return 0;
}

int list_stats(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
               const std::string& marker, bool max_entries_specified,
               int max_entries, std::string& err_msg,
               RGWFormatterFlusher& flusher, optional_yield y)
{
  void* handle = nullptr;
  int ret = driver->meta_list_keys_init(dpp, "account", marker, &handle);
  if (ret < 0) {
    err_msg = "failed to list accounts";
    return ret;
  }
  auto complete = make_scope_guard([driver, handle] {
    driver->meta_list_keys_complete(handle);
  });

  Formatter* formatter = flusher.get_formatter();
  flusher.start(0);

  if (max_entries_specified) {
    formatter->open_object_section("result");
  }
  formatter->open_array_section("accounts");

  constexpr int max_chunk = 1000;
  bool truncated = false;
  int listed = 0; // keys read, for pagination
  int count = 0; // accounts dumped
  int left = 0;
  do {
    std::list<std::string> keys;
    left = max_entries_specified ? max_entries - listed : max_chunk;
    ret = driver->meta_list_keys_next(dpp, handle, left, keys, &truncated);
    if (ret == -ENOENT) {
      truncated = false;
      break;
    } else if (ret < 0) {
      err_msg = "failed to list accounts";
      return ret;
    }

    for (const auto& account_id : keys) {
      ret = dump_info_and_stats(dpp, driver, account_id, formatter, y);
      if (ret == -ENOENT) {
        // account was removed since it was listed
      } else if (ret < 0) {
        err_msg = fmt::format("failed to read account {}", account_id);
        return ret;
      } else {
        ++count;
      }
      ++listed;
    }
    flusher.flush();
  } while (truncated && left > 0);

  formatter->close_section(); // accounts

  if (max_entries_specified) {
    encode_json("truncated", truncated, formatter);
    encode_json("count", count, formatter);
    if (truncated) {
      encode_json("marker", driver->meta_get_marker(handle), formatter);
    }
    formatter->close_section(); // result
  }
  flusher.flush();

  return 0;
}

int list_users(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
               AdminOpState& op_state, const std::string& path_prefix,
               const std::string& marker, bool max_entries_specified,
               int max_entries, bool root_only, std::string& err_msg,
               RGWFormatterFlusher& flusher, optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs; // ignored
  RGWObjVersionTracker objv; // ignored

  if (!op_state.account_id.empty()) {
    // look up account by id
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  } else if (!op_state.account_name.empty()) {
    // look up account by tenant/name
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else {
    err_msg = "requires account id or name";
    return -EINVAL;
  }
  if (ret < 0) {
    err_msg = "failed to load account";
    return ret;
  }

  rgw::sal::UserList listing;
  listing.next_marker = marker;

  Formatter* formatter = flusher.get_formatter();
  flusher.start(0);

  int32_t remaining = std::numeric_limits<int32_t>::max();
  if (max_entries_specified) {
    remaining = max_entries;
    formatter->open_object_section("result");
  }
  formatter->open_array_section("keys");

  do {
    constexpr int32_t max_chunk = 100;
    int32_t count = std::min(max_chunk, remaining);

    ret = driver->list_account_users(dpp, y, info.id, info.tenant,
                                     path_prefix, listing.next_marker,
                                     count, listing);
    if (ret == -ENOENT) {
      ret = 0;
    } else if (ret < 0) {
      err_msg = "failed to list users";
      return ret;
    }

    for (const auto& user : listing.users) {
      if (root_only && user.type != TYPE_ROOT) {
        continue; // skip non-root users if requested
      }
      encode_json("key", user.user_id, formatter);
    }
    flusher.flush();

    remaining -= listing.users.size();
  } while (!listing.next_marker.empty() && remaining > 0);

  formatter->close_section(); // keys

  if (max_entries_specified) {
    if (!listing.next_marker.empty()) {
      encode_json("marker", listing.next_marker, formatter);
    }
    formatter->close_section(); // result
  }
  flusher.flush();
  return 0;
}

} // namespace rgw::account
