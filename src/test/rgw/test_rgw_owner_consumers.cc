// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/JSONFormatter.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_user.h"
#include "rgw_account.h"
#include "rgw_auth.h"
#include "rgw_oidc_provider.h"
#include "rgw_sal_filter.h"
#include "rgw_zone.h"
#include "salad/integration/owner_buckets.h"
#include "salad/attachment/sal/owner_buckets.h"

#include <algorithm>
#include <array>
#include <deque>
#include <map>
#include <ranges>
#include <sstream>

#include <fmt/format.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace {

namespace sal = rgw::sal;
namespace salad = rgw::salad;

struct ConsumerDriver;

struct ConsumerUser final : sal::FilterUser
{
  ConsumerDriver& driver;

  RGWUserInfo info;

  RGWObjVersionTracker version;

  sal::Attrs attrs;

public:
  ConsumerUser(ConsumerDriver& driver, const rgw_user& owner);

public:
  RGWUserInfo& get_info() override { return info; }
  const RGWUserInfo& get_info() const override { return info; }
  const rgw_user& get_id() const override { return info.user_id; }
  const std::string& get_tenant() override { return info.user_id.tenant; }
  const std::string& get_ns() override { return info.user_id.ns; }
  void clear_ns() override { info.user_id.ns.clear(); }
  std::string& get_display_name() override { return info.display_name; }
  RGWObjVersionTracker& get_version_tracker() override { return version; }
  sal::Attrs& get_attrs() override { return attrs; }
  int load_user(const DoutPrefixProvider *, optional_yield) override;
  int store_user(const DoutPrefixProvider *, optional_yield, bool, RGWUserInfo *) override;
  int remove_user(const DoutPrefixProvider *, optional_yield) override;
  void print(std::ostream& out) const override { out << info.user_id; }

};

struct ConsumerBucket final : sal::FilterBucket
{
  ConsumerDriver& driver;

  RGWBucketInfo info;

  sal::Attrs attrs;

public:
  ConsumerBucket(ConsumerDriver& driver, const rgw_bucket& key);

public:
  rgw_bucket& get_key() override { return info.bucket; }
  RGWBucketInfo& get_info() override { return info; }
  const std::string& get_name() const override { return info.bucket.name; }
  const std::string& get_tenant() const override { return info.bucket.tenant; }
  sal::Attrs& get_attrs() override { return attrs; }
  int sync_owner_stats(const DoutPrefixProvider *, optional_yield, RGWBucketEnt *) override;
  int check_bucket_shards(const DoutPrefixProvider *, uint64_t count, optional_yield) override;
  int remove(const DoutPrefixProvider *, bool children, optional_yield) override;
  int chown(const DoutPrefixProvider *, const rgw_owner&, const std::string&, optional_yield) override;
  int set_acl(const DoutPrefixProvider *, RGWAccessControlPolicy&, optional_yield) override;
  int list(const DoutPrefixProvider *, ListParams&, int, ListResults&, optional_yield) override;
  int read_stats(const DoutPrefixProvider *, optional_yield,
      const rgw::bucket_index_layout_generation&, int, std::string *, std::string *,
      std::map<RGWObjCategory, RGWStorageStats>&, std::string *, bool *) override;
  void print(std::ostream& out) const override { out << info.bucket; }

};

struct ConsumerDriver final : sal::FilterDriver
{
  CephContext& context;

  std::vector<std::string> names {"aa", "bb", "cc", "dd", "ee"};

  std::vector<std::string> events;

  std::map<std::string, std::deque<int>> faults;

  std::vector<rgw_owner> owners;

  std::vector<std::string> markers;

  std::vector<RGWUserInfo> stored_users;

  bool expected_enabled = false;

  bool repeat_marker = false;
  bool oversized_page = false;

public:
  explicit ConsumerDriver(CephContext& context)
    : FilterDriver(nullptr),
      context(context)
  {}

public:
  CephContext *ctx() override { return &context; }

  int effect(const std::string& operation, const std::string& name = "")
  {
    const auto key = operation + ":" + name;
    events.push_back(key);
    auto selected = faults.find(key);
    if (selected == faults.end()) {
      selected = faults.find(operation);
    }
    if (selected == faults.end() || selected->second.empty()) {
      return 0;
    }
    const int ret = selected->second.front();
    selected->second.pop_front();
    return ret;
  }

  std::unique_ptr<sal::User> get_user(const rgw_user& owner) override
  {
    return std::make_unique<ConsumerUser>(*this, owner);
  }

  int load_bucket(const DoutPrefixProvider *, const rgw_bucket& key,
                   std::unique_ptr<sal::Bucket> *bucket, optional_yield) override
  {
    if (const int ret = effect("load", key.name); ret < 0) {
      return ret;
    }
    *bucket = std::make_unique<ConsumerBucket>(*this, key);
    return 0;
  }

  int list_buckets(const DoutPrefixProvider *, const rgw_owner&, const std::string&,
                    const std::string&, const std::string&, uint64_t, bool,
                    sal::BucketList&, optional_yield) override
  {
    FAIL("native-bound consumers must not enumerate through SAL");
    return -EIO;
  }

  int list_vector_buckets(const DoutPrefixProvider *, const rgw_owner&, const std::string&,
                           const std::string&, const std::string&, uint64_t,
                           sal::BucketList& result, optional_yield) override
  {
    result.buckets.clear();
    result.next_marker.clear();
    return effect("vectors");
  }

  int complete_flush_stats(const DoutPrefixProvider *, optional_yield,
                            const rgw_owner& owner) override
  {
    CHECK(bool(owners.front() == owner));
    return effect("flush");
  }

  int set_buckets_enabled(const DoutPrefixProvider *, std::vector<rgw_bucket>& buckets,
                           bool enabled, optional_yield) override
  {
    CHECK(expected_enabled == enabled);
    for (const auto& bucket : buckets) {
      CHECK("id-" + bucket.name == bucket.bucket_id);
      CHECK("physical-" + bucket.name == bucket.marker);
      if (const int ret = effect("enable", bucket.name); ret < 0) {
        return ret;
      }
    }
    return 0;
  }

  int load_account_by_id(const DoutPrefixProvider *, optional_yield,
                          std::string_view id, RGWAccountInfo& info, sal::Attrs&,
                          RGWObjVersionTracker&) override
  {
    info.id = id;
    info.tenant = "tenant";
    info.name = "account-name";
    return effect("account", std::string {id});
  }

  int list_account_users(const DoutPrefixProvider *, optional_yield,
      std::string_view, std::string_view, std::string_view, std::string_view,
      uint32_t, sal::UserList& result) override
  {
    result = {};
    return effect("account-users");
  }

  int list_account_roles(const DoutPrefixProvider *, optional_yield,
      std::string_view, std::string_view, std::string_view, uint32_t,
      sal::RoleList& result) override
  {
    result = {};
    return effect("account-roles");
  }

  int list_account_groups(const DoutPrefixProvider *, optional_yield,
      std::string_view, std::string_view, std::string_view, uint32_t,
      sal::GroupList& result) override
  {
    result = {};
    return effect("account-groups");
  }

  int get_oidc_providers(const DoutPrefixProvider *, optional_yield, std::string_view,
                          std::vector<RGWOIDCProviderInfo>& result) override
  {
    result.clear();
    return effect("account-oidc");
  }

  int delete_account(const DoutPrefixProvider *, optional_yield,
                      const RGWAccountInfo&, RGWObjVersionTracker&) override
  {
    return effect("account-remove");
  }

  int list_account_topics(const DoutPrefixProvider *, optional_yield,
      std::string_view, std::string_view, uint32_t, sal::TopicList& result) override
  {
    result = {};
    return effect("account-topics");
  }

  salad::owner_bucket_reader reader()
  {
    return [this](const DoutPrefixProvider *, const optional_yield&,
        const salad::owner_bucket_request& request,
        std::vector<RGWBucketEnt>& rows, std::string& cursor) {
      owners.push_back(request.owner);
      markers.push_back(request.marker);
      CHECK(bool(salad::owner_bucket_details::cached == request.details));
      if (const int ret = effect("page", request.marker); ret < 0) {
        return ret;
      }

      rows.clear();
      auto position = std::ranges::upper_bound(names, request.marker);
      for (; position != names.end() && rows.size() < request.maximum + oversized_page; ++position) {
        if (!request.end_marker.empty() && *position >= request.end_marker) {
          break;
        }
        auto& row = rows.emplace_back();
        row.bucket = rgw_bucket {request.tenant, *position, "id-" + *position};
        row.bucket.marker = "physical-" + *position;
        row.creation_time = ceph::real_time {std::chrono::seconds {42}};
        row.count = 3;
        row.size = 17;
        row.size_rounded = 4096;
      }
      cursor.clear();
      if (position != names.end() &&
          (request.end_marker.empty() || *position < request.end_marker)) {
        cursor = rows.back().bucket.name;
        if (repeat_marker && !request.marker.empty()) {
          cursor = request.marker;
        }
      }
      return 0;
    };
  }

};

ConsumerUser::ConsumerUser(ConsumerDriver& driver, const rgw_user& owner)
  : FilterUser(nullptr),
    driver(driver)
{
  info.user_id = owner;
  info.display_name = "owner";
}

int ConsumerUser::load_user(const DoutPrefixProvider *, optional_yield)
{
  return driver.effect("user-load", info.user_id.to_str());
}

int ConsumerUser::store_user(const DoutPrefixProvider *, optional_yield, bool, RGWUserInfo *)
{
  if (const int ret = driver.effect("user-store", info.user_id.to_str()); ret < 0) {
    return ret;
  }
  driver.stored_users.push_back(info);
  return 0;
}

int ConsumerUser::remove_user(const DoutPrefixProvider *, optional_yield)
{
  return driver.effect("user-remove", info.user_id.to_str());
}

ConsumerBucket::ConsumerBucket(ConsumerDriver& driver, const rgw_bucket& key)
  : FilterBucket(nullptr),
    driver(driver)
{
  info.bucket = key;
  info.layout.current_index.layout.normal.num_shards = 1;
}

int ConsumerBucket::sync_owner_stats(const DoutPrefixProvider *, optional_yield, RGWBucketEnt *row)
{
  REQUIRE(nullptr != row);
  CHECK(info.bucket == row->bucket);
  CHECK(17 == row->size);
  if (const int ret = driver.effect("sync", info.bucket.name); ret < 0) {
    return ret;
  }
  row->count = 7;
  return 0;
}

int ConsumerBucket::check_bucket_shards(const DoutPrefixProvider *, uint64_t count, optional_yield)
{
  CHECK(7 == count);
  return driver.effect("shards", info.bucket.name);
}

int ConsumerBucket::remove(const DoutPrefixProvider *, bool children, optional_yield)
{
  CHECK(children);
  if (const int ret = driver.effect("remove", info.bucket.name); ret < 0) {
    return ret;
  }
  std::erase(driver.names, info.bucket.name);
  return 0;
}

int ConsumerBucket::chown(const DoutPrefixProvider *, const rgw_owner&, const std::string&,
                          optional_yield)
{
  if (const int ret = driver.effect("chown", info.bucket.name); ret < 0) {
    return ret;
  }
  std::erase(driver.names, info.bucket.name);
  return 0;
}

int ConsumerBucket::set_acl(const DoutPrefixProvider *, RGWAccessControlPolicy&, optional_yield)
{
  return driver.effect("acl", info.bucket.name);
}

int ConsumerBucket::list(const DoutPrefixProvider *, ListParams&, int, ListResults& result,
                         optional_yield)
{
  result.objs.clear();
  result.next_marker = {};
  result.is_truncated = false;
  return driver.effect("objects", info.bucket.name);
}

int ConsumerBucket::read_stats(const DoutPrefixProvider *, optional_yield,
    const rgw::bucket_index_layout_generation&, int, std::string *, std::string *,
    std::map<RGWObjCategory, RGWStorageStats>& stats, std::string *, bool *)
{
  stats[RGWObjCategory::Main].num_objects = 200000;
  return driver.effect("bucket-stats", info.bucket.name);
}

class OwnerConsumers
{
protected:
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  DoutPrefix prefix {&context, ceph_subsys_rgw, "owner consumer: "};

  ConsumerDriver driver {context};
  salad::owner_bucket_reader reader {driver.reader()};

  const rgw_user owner {"tenant", "owner", "namespace"};

public:
  OwnerConsumers()
  {
    REQUIRE(0 == context._conf.set_val("rgw_list_buckets_max_chunk", "2"));
    REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "none"));
    context._conf.apply_changes(nullptr);
  }

public:
  void init_user(RGWUser& user, RGWUserAdminOpState& state)
  {
    state.set_user_id(owner);
    REQUIRE(0 == user.init(&prefix, &driver, state, null_yield));
    driver.events.clear();
  }

  auto effects(const std::string& operation)
  {
    return driver.events | std::views::filter([&operation](const auto& event) {
      return event.starts_with(operation + ":");
    }) | std::ranges::to<std::vector>();
  }

  void check_owner(const rgw_owner& expected)
  {
    REQUIRE_FALSE(driver.owners.empty());
    CHECK(std::ranges::all_of(driver.owners, [&expected](const auto& actual) {
      return expected == actual;
    }));
  }

};

TEST_CASE_METHOD(OwnerConsumers, "owner statistics preserve mutable rows shard policy and final flush",
                 "[rgw][owner-consumers][statistics]")
{
  const auto fault = GENERATE("none", "load:cc", "shards:cc", "sync:cc", "page:bb", "flush");
  driver.faults[fault] = {-EACCES};
  const int result = rgw_sync_all_stats(&prefix, null_yield, &driver, reader, owner, owner.tenant);
  const bool fatal = std::string_view {fault} == "sync:cc" || std::string_view {fault} == "page:bb"
                      || std::string_view {fault} == "flush";
  CHECK((fatal ? -EACCES : 0) == result);
  check_owner(owner);
  if (std::string_view {fault} == "sync:cc" || std::string_view {fault} == "page:bb") {
    CHECK(effects("flush").empty());
    CHECK(driver.markers == std::vector<std::string> {"", "bb"});
    return;
  }
  CHECK(driver.markers == std::vector<std::string> {"", "bb", "dd"});
  CHECK(effects("flush") == std::vector<std::string> {"flush:"});
  CHECK(effects("shards").size() == (std::string_view {fault} == "load:cc" ? 4 : 5));
}

TEST_CASE_METHOD(OwnerConsumers, "cached owner reports preserve every row and earlier pages on error",
                 "[rgw][owner-consumers][statistics]")
{
  const auto fail = GENERATE(false, true);
  if (fail) {
    driver.faults["page:bb"] = {-EIO};
  }
  auto user = driver.get_user(owner);
  std::map<std::string, bucket_meta_entry> usage;
  CHECK((fail ? -EIO : 0) == rgw_user_get_all_buckets_stats(
      &prefix, &driver, user.get(), reader, usage, null_yield));
  CHECK(usage.size() == (fail ? 2 : 5));
  for (const auto& [name, row] : usage) {
    CHECK(17 == row.size);
    CHECK(4096 == row.size_rounded);
    CHECK(3 == row.count);
    CHECK(ceph::real_time {std::chrono::seconds {42}} == row.creation_time);
  }
  CHECK(effects("load").empty());
  CHECK(effects("sync").empty());
  CHECK(effects("flush").empty());
  check_owner(owner);
}

TEST_CASE_METHOD(OwnerConsumers, "user purge traverses a shrinking ordinary directory after vector work",
                 "[rgw][owner-consumers][user]")
{
  const auto fault = GENERATE("none", "vectors", "page:bb", "load:cc", "remove:cc");
  RGWUser user;
  RGWUserAdminOpState state {&driver};
  init_user(user, state);
  state.set_purge_data(true);
  driver.faults[fault] = {-EACCES};
  std::string error;
  const int result = user.remove(&prefix, reader, state, null_yield, &error);
  CHECK((std::string_view {fault} == "none" ? 0 : -EACCES) == result);
  REQUIRE_FALSE(driver.events.empty());
  CHECK("vectors:" == driver.events.front());
  if (std::string_view {fault} == "vectors") {
    CHECK(driver.markers.empty());
    return;
  }
  check_owner(owner);
  if (std::string_view {fault} != "none") {
    CHECK(effects("user-remove").empty());
    return;
  }
  CHECK(driver.names.empty());
  CHECK(5 == effects("remove").size());
  CHECK(1 == effects("user-remove").size());
  CHECK(driver.markers == std::vector<std::string> {"", "bb", "dd"});
}

TEST_CASE_METHOD(OwnerConsumers, "user removal without purge rejects a nonempty native directory",
                 "[rgw][owner-consumers][user]")
{
  RGWUser user;
  RGWUserAdminOpState state {&driver};
  init_user(user, state);
  std::string error;
  CHECK(-EEXIST == user.remove(&prefix, reader, state, null_yield, &error));
  CHECK(1 == driver.markers.size());
  CHECK(effects("remove").empty());
  CHECK(effects("user-remove").empty());
}

TEST_CASE_METHOD(OwnerConsumers, "user suspension retains full moved bucket identities and errors",
                 "[rgw][owner-consumers][user]")
{
  const auto fault = GENERATE("none", "page:bb", "enable:cc");
  RGWUser user;
  RGWUserAdminOpState state {&driver};
  init_user(user, state);
  state.set_suspension(1);
  driver.faults[fault] = {-EACCES};
  std::string error;
  CHECK((std::string_view {fault} == "none" ? 0 : -EACCES)
        == user.modify(&prefix, reader, state, null_yield, &error));
  check_owner(owner);
  if (std::string_view {fault} != "none") {
    CHECK(driver.stored_users.empty());
    return;
  }
  CHECK(5 == effects("enable").size());
  REQUIRE(1 == driver.stored_users.size());
  CHECK(1 == driver.stored_users.front().suspended);
}

TEST_CASE_METHOD(OwnerConsumers, "user rename preserves ACL chown object and load-failure behavior",
                 "[rgw][owner-consumers][user]")
{
  const auto fault = GENERATE("none", "page:bb", "load:cc", "acl:cc", "chown:cc", "objects:cc");
  RGWUser user;
  RGWUserAdminOpState state {&driver};
  init_user(user, state);
  const rgw_user renamed {"tenant", "new-owner", "namespace"};
  state.set_new_user_id(renamed);
  driver.faults[fault] = {-EACCES};
  std::string error;
  CHECK((std::string_view {fault} == "none" ? 0 : -EACCES)
        == user.rename(state, null_yield, &prefix, reader, &error));
  check_owner(owner);
  if (std::string_view {fault} != "none") {
    REQUIRE(1 == driver.stored_users.size());
    if (std::string_view {fault} == "load:cc") {
      CHECK(error.find("cc") != std::string::npos);
    }
    return;
  }
  CHECK(driver.names.empty());
  CHECK(5 == effects("acl").size());
  CHECK(5 == effects("chown").size());
  CHECK(5 == effects("objects").size());
  REQUIRE(2 == driver.stored_users.size());
  CHECK(renamed == driver.stored_users.back().user_id);
}

TEST_CASE_METHOD(OwnerConsumers, "federated namespace probes distinguish buckets absence and errors",
                 "[rgw][owner-consumers][authentication]")
{
  const auto situation = GENERATE(0, 1, 2);
  driver.faults["user-load"] = {-ENOENT, -ENOENT};
  if (0 == situation) {
    driver.names.clear();
  }
  if (2 == situation) {
    driver.faults["page:"] = {-EIO};
  }
  const std::unordered_multimap<std::string, std::string> claims {{"sub", "federated"}};
  rgw::auth::WebIdentityApplier applier {&context, &driver, "role", "session", "tenant",
      claims, boost::none, boost::none, std::nullopt, reader};
  auto user = applier.load_acct_info(&prefix);
  REQUIRE(user);
  check_owner(rgw_user {"tenant", "federated"});
  CHECK(1 == driver.markers.size());
  CHECK(user->get_id().ns == (0 == situation ? "oidc" : ""));
  CHECK(driver.stored_users.size() == (2 == situation ? 0 : 1));
}

TEST_CASE_METHOD(OwnerConsumers, "account adoption retains owner traversal missing buckets and retries",
                 "[rgw][owner-consumers][user]")
{
  const auto situation = GENERATE(0, 1, 2, 3, 4, 5);
  RGWUser user;
  RGWUserAdminOpState state {&driver};
  init_user(user, state);
  state.account_id = "RGW12345678901234567";
  if (1 == situation) {
    driver.faults["load:cc"] = {-ENOENT};
  }
  if (2 == situation) {
    driver.faults["load:cc"] = {-EACCES};
  }
  if (3 == situation) {
    driver.faults["chown:cc"] = {-ECANCELED, 0};
  }
  if (4 == situation) {
    driver.faults["chown:cc"] = std::deque<int>(10, -ECANCELED);
  }
  if (5 == situation) {
    driver.faults["page:bb"] = {-EIO};
  }
  const std::array expected {0, 0, -EACCES, 0, -ECANCELED, -EIO};
  const std::array chown_counts {5, 4, 2, 6, 12, 2};
  std::string error;
  const int result = user.modify(&prefix, reader, state, null_yield, &error);
  CHECK(expected[situation] == result);
  CHECK(effects("chown").size() == chown_counts[situation]);
  check_owner(owner);
  if (result < 0) {
    CHECK(driver.stored_users.empty());
    return;
  }
  REQUIRE(1 == driver.stored_users.size());
  CHECK(state.account_id == driver.stored_users.front().account_id);
  CHECK(driver.names == (1 == situation ? std::vector<std::string> {"cc"}
                                        : std::vector<std::string> {}));
}

TEST_CASE_METHOD(OwnerConsumers, "account removal preserves refusal purge and surrounding cleanup",
                 "[rgw][owner-consumers][account]")
{
  const auto purge = GENERATE(false, true);
  if (purge) {
    driver.names = std::views::iota(0, 205) | std::views::transform([](const auto index) {
      return fmt::format("bucket-{:03}", index);
    }) | std::ranges::to<std::vector>();
  }
  rgw::account::AdminOpState state;
  state.account_id = "RGW12345678901234567";
  state.purge_data = purge;
  RGWNullFlusher flusher;
  std::string error;
  CHECK((purge ? 0 : -EEXIST) == rgw::account::remove(
      &prefix, &driver, reader, state, error, flusher, null_yield));
  check_owner(rgw_account_id {state.account_id});
  CHECK(1 == effects("vectors").size());
  CHECK(1 == effects("account-users").size());
  if (!purge) {
    CHECK(effects("remove").empty());
    CHECK(effects("account-remove").empty());
    return;
  }
  CHECK(driver.names.empty());
  CHECK(205 == effects("remove").size());
  CHECK(driver.markers == std::vector<std::string> {"", "bucket-099", "bucket-199"});
  CHECK(1 == effects("account-roles").size());
  CHECK(1 == effects("account-groups").size());
  CHECK(1 == effects("account-oidc").size());
  CHECK(1 == effects("account-topics").size());
  CHECK("account-remove:" == driver.events.back());
}

TEST_CASE_METHOD(OwnerConsumers, "owner mapping diagnostics preserve optional repair and load skips",
                 "[rgw][owner-consumers][admin]")
{
  const auto fix = GENERATE(false, true);
  driver.faults["load:cc"] = {-EACCES};
  check_bad_owner_bucket_mapping(
      &driver, reader, owner, "owner", owner.tenant, fix, null_yield, &prefix);
  check_owner(owner);
  CHECK(5 == effects("load").size());
  CHECK(effects("chown").size() == (fix ? 4 : 0));
  CHECK(driver.markers == std::vector<std::string> {"", "bb", "dd"});
}

TEST_CASE_METHOD(OwnerConsumers, "administrative owner output retains requested windows and continuation",
                 "[rgw][owner-consumers][admin]")
{
  const auto maximum = GENERATE(1u, 2u, 3u, 4u, 6u);
  RGWBucketAdminOpState state;
  state.set_user_id(owner);
  state.marker = "aa";
  state.max_entries = maximum;
  ceph::JSONFormatter formatter {false};
  std::ostringstream output;
  RGWStreamFlusher flusher {&formatter, output};
  const auto site = rgw::SiteConfig::make_fake();
  REQUIRE(0 == RGWBucketAdminOp::info(
      &driver, reader, *site, state, flusher, null_yield, &prefix));
  check_owner(owner);
  JSONParser parser;
  const auto body = output.str();
  REQUIRE(parser.parse(body.c_str(), body.size()));
  std::vector<std::string> names;
  bool truncated = false;
  uint64_t count = 0;
  JSONDecoder::decode_json("buckets", names, &parser);
  JSONDecoder::decode_json("truncated", truncated, &parser);
  JSONDecoder::decode_json("count", count, &parser);
  CHECK(count == std::min(maximum, 4u));
  CHECK(names == std::vector<std::string>(driver.names.begin() + 1,
                                         driver.names.begin() + 1 + count));
  CHECK(truncated == (maximum < 4));
  if (truncated) {
    std::string cursor;
    JSONDecoder::decode_json("marker", cursor, &parser);
    CHECK(names.back() == cursor);
  }
}

TEST_CASE_METHOD(OwnerConsumers, "administrative shard checks retain per-bucket skips and page errors",
                 "[rgw][owner-consumers][admin]")
{
  const auto fault = GENERATE("none", "load:cc", "bucket-stats:cc", "page:bb");
  driver.faults[fault] = {-EACCES};
  RGWBucketAdminOpState state;
  ceph::JSONFormatter formatter {false};
  std::ostringstream output;
  RGWStreamFlusher flusher {&formatter, output};
  const int result = RGWBucketAdminOp::limit_check(
      &driver, reader, state, {owner.to_str()}, flusher, null_yield, &prefix);
  CHECK((std::string_view {fault} == "page:bb" ? -EACCES : 0) == result);
  check_owner(owner);
  if (std::string_view {fault} == "page:bb") {
    CHECK(driver.markers == std::vector<std::string> {"", "bb"});
    return;
  }
  CHECK(5 == effects("load").size());
  CHECK(effects("bucket-stats").size() == (std::string_view {fault} == "load:cc" ? 4 : 5));
}

TEST_CASE_METHOD(OwnerConsumers, "single owner pages preserve aliased input bounds",
                 "[rgw][owner-consumers][admin]")
{
  const auto upper_alias = GENERATE(false, true);
  sal::BucketList result;
  const std::string lower {"bb"};
  const std::string upper {"dd"};
  result.next_marker = upper_alias ? upper : lower;
  REQUIRE(0 == salad::read_owner_buckets(reader, driver, &prefix, owner, owner.tenant,
      upper_alias ? lower : result.next_marker, upper_alias ? result.next_marker : upper,
      1, salad::owner_bucket_details::cached, result, null_yield));
  REQUIRE(1 == result.buckets.size());
  CHECK("cc" == result.buckets.front().bucket.name);
  CHECK(result.next_marker.empty());
}

TEST_CASE_METHOD(OwnerConsumers, "administrative pages reject invalid bounds before formatting results",
                 "[rgw][owner-consumers][admin]")
{
  const auto oversize = GENERATE(false, true);
  driver.repeat_marker = !oversize;
  driver.oversized_page = oversize;
  RGWBucketAdminOpState state;
  state.set_user_id(owner);
  state.marker = "aa";
  state.max_entries = 6;
  ceph::JSONFormatter formatter {false};
  std::ostringstream output;
  RGWStreamFlusher flusher {&formatter, output};
  const auto site = rgw::SiteConfig::make_fake();
  CHECK(-EIO == RGWBucketAdminOp::info(
      &driver, reader, *site, state, flusher, null_yield, &prefix));
  CHECK(1 == driver.markers.size());
  CHECK(output.str().empty());
}

} // anonymous namespace
