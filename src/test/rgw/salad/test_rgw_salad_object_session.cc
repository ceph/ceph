// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_restore_types.h"
#include "rgw_torrent.h"
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include "common/dout.h"
#include "common/config.h"
#include "include/scope_guard.h"
#include "rgw_aio.h"
#include "common/ceph_context.h"
#include "driver/rados/rgw_notify.h"
#include "driver/rados/rgw_restore_rados.h"
#include "rgw_zone.h"
#include "rgw_op.h"
#include "salad/implementation/tagging.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/policy.h"
#include "rgw_restore.h"
#include "rgw_sal_filter.h"
#include "rgw_process_env.h"
#include "salad/attachment/rados/rgw_multipart.h"
#include "salad/attachment/s3/list_parts.h"
#include "salad/attachment/s3/put_object_acl.h"
#include "salad/attachment/s3/get_object_metadata.h"
#include "salad/attachment/rados/rgw_object_read_internal.h"
#include "salad/implementation/object_metadata_codec.h"
#include "salad/include/operation/metadata_projection.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"

namespace datum = ceph::salad::datum;

namespace integration = rgw::salad::integration;
namespace notify = rgw::notify;
namespace restore = rgw::restore;
namespace sal = rgw::sal;

static_assert(!std::is_copy_constructible_v<integration::rados_object_session>);
static_assert(std::is_nothrow_move_constructible_v<integration::rados_object_session>);

TEST_CASE("Restore expiration preserves day width and rejects stored timestamp overflow",
          "[salad][restore]")
{
  const auto now = ceph::real_time {std::chrono::seconds {42}};
  CHECK(std::optional {now + std::chrono::hours {24}} == rgw::restore::restore_expiration(now, 1, -1));
  CHECK(std::optional {now + std::chrono::hours {24}} == rgw::restore::restore_expiration(now, 1, 0));
  CHECK(std::optional {now + std::chrono::seconds {1200}} == rgw::restore::restore_expiration(now, 2, 600));
  CHECK(std::optional {now + std::chrono::seconds {uint64_t {1} << 31}} ==
        rgw::restore::restore_expiration(now, uint64_t {1} << 31, 1));
  CHECK_FALSE(rgw::restore::restore_expiration(now, 0, -1));
  CHECK_FALSE(rgw::restore::restore_expiration(now, uint64_t {1} << 31, -1));
  CHECK_FALSE(rgw::restore::restore_expiration(now, std::numeric_limits<uint64_t>::max(), 1));
  CHECK_FALSE(rgw::restore::restore_expiration(ceph::real_time::max(), 1, 1));
  const auto available = uint64_t {UINT32_MAX} - 42;
  CHECK(rgw::restore::restore_expiration(now, available, 1).has_value());
  CHECK_FALSE(rgw::restore::restore_expiration(now, available + 1, 1));
}

namespace {

struct tier_effect final
{
  int result = 0;
  bool provide = true;
  bool s3 = true;
  bool throw_lookup = false;
  bool throw_check = false;
  unsigned lookups = 0;
  unsigned checks = 0;
  unsigned destroyed = 0;
  rgw_placement_rule seen;
};

struct selected_tier final : sal::FilterPlacementTier
{
  tier_effect& effect;

  explicit selected_tier(tier_effect& observed)
    : sal::FilterPlacementTier(nullptr), effect(observed)
  {}

  ~selected_tier() override { ++effect.destroyed; }

  bool is_tier_type_s3() override
  {
    ++effect.checks;
    if (effect.throw_check) {
      throw std::runtime_error {"injected tier check exception"};
    }
    return effect.s3;
  }

};

struct tier_zonegroup final : sal::FilterZoneGroup
{
  tier_effect& effect;

  explicit tier_zonegroup(tier_effect& observed)
    : sal::FilterZoneGroup(nullptr), effect(observed)
  {}

  int get_placement_tier(const rgw_placement_rule& rule,
                         std::unique_ptr<sal::PlacementTier> *tier) override
  {
    ++effect.lookups;
    effect.seen = rule;
    if (effect.provide) {
      *tier = std::make_unique<selected_tier>(effect);
    }
    if (effect.throw_lookup) {
      throw std::runtime_error {"injected tier lookup exception"};
    }
    return effect.result;
  }

};

struct restore_effect final
{
  int init_error = 0;
  int status_error = 0;
  int enqueue_error = 0;
  int admission_error = 0;
  int list_error = 0;
  int lock_error = 0;
  std::atomic<unsigned> v1_lists = 0;
  std::atomic<unsigned> intent_lists = 0;
  std::atomic<unsigned> completion_lists = 0;
  bool v1_busy = false;
  bool v2_busy = false;
  bool v3_busy = false;
  int bucket_error = -ENOENT;
  bool throw_status = false;
  bool throw_enqueue = false;
  bool commit_on_error = false;
  unsigned status_calls = 0;
  unsigned enqueue_calls = 0;
  unsigned admission_calls = 0;
  unsigned bucket_calls = 0;
  int shards = 0;
  int shard = -1;
  rgw::restore::RGWRestoreStatus status = rgw::restore::RGWRestoreStatus::None;
  rgw_bucket loaded_bucket;
  std::vector<std::string> events;
  std::vector<restore::RestoreEntry> queued;
  std::vector<std::string> queues;
};

restore_effect *admission_effect = nullptr;

struct restore_serializer final : sal::RestoreSerializer
{
  int error;

  explicit restore_serializer(const int result) : error(result) {}

  int try_lock(const DoutPrefixProvider *, ceph::timespan, optional_yield) override { return error; }
  int unlock(const DoutPrefixProvider *, optional_yield) override { return 0; }
  void print(std::ostream& out) const override { out << "test restore serializer"; }
};

struct restore_queue final : sal::FilterRestore
{
  restore_effect& effect;
  bool intent_queue = false;
  bool completion_queue = false;
  bool proof_queue = false;

  explicit restore_queue(restore_effect& observed)
    : sal::FilterRestore(nullptr), effect(observed)
  {}

  int initialize(const DoutPrefixProvider *, optional_yield, const int shards,
                 std::vector<std::string>& names) override
  {
    effect.shards = shards;
    CHECK(static_cast<std::size_t>(shards) == names.size());
    if (!names.empty()) {
      effect.queues.push_back(names.front());
      intent_queue = names.front().starts_with("restore.intent.");
      completion_queue = names.front().starts_with("restore.intent.v3.");
      proof_queue = names.front().starts_with("restore.intent.v4.");
    }
    return effect.init_error;
  }

  int list(const DoutPrefixProvider *, optional_yield, int, const std::string&,
           std::string *, uint32_t, std::vector<restore::RestoreEntry>& entries,
           bool *) override
  {
    if (completion_queue) {
      ++effect.completion_lists;
      if (effect.v3_busy) {
        entries.emplace_back();
      }
      return 0;
    }
    if (proof_queue) {
      return 0;
    }
    if (intent_queue) {
      ++effect.intent_lists;
      if (effect.v2_busy) {
        entries.emplace_back();
      }
      return 0;
    }
    ++effect.v1_lists;
    if (effect.v1_busy) {
      entries.emplace_back();
    }
    return effect.list_error;
  }

  std::unique_ptr<sal::RestoreSerializer> get_serializer(
    const std::string&, const std::string&, const std::string&) override
  {
    return std::make_unique<restore_serializer>(intent_queue ? 0 : effect.lock_error);
  }

  int add_entries(const DoutPrefixProvider *, optional_yield, const int index,
                  const std::vector<restore::RestoreEntry>& entries) override
  {
    effect.events.emplace_back("enqueue");
    ++effect.enqueue_calls;
    effect.shard = index;
    if (!intent_queue) {
      CHECK(rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress == effect.status);
    }
    if (intent_queue) {
      CHECK(0 == effect.admission_calls);
      REQUIRE(1 == entries.size());
      CHECK(entries.front().intent.has_value());
    }
    if ((!effect.enqueue_error && !effect.throw_enqueue) || effect.commit_on_error) {
      effect.queued = entries;
    }
    if (effect.throw_enqueue) {
      throw std::runtime_error {"injected enqueue exception"};
    }
    return effect.enqueue_error;
  }

};

struct restore_driver final : sal::FilterDriver
{
  restore_effect& effect;

  explicit restore_driver(restore_effect& observed)
    : sal::FilterDriver(nullptr), effect(observed)
  {}

  std::unique_ptr<sal::Restore> get_restore() override
  {
    return std::make_unique<restore_queue>(effect);
  }

  int load_bucket(const DoutPrefixProvider *, const rgw_bucket& bucket,
                  std::unique_ptr<sal::Bucket> *, optional_yield) override
  {
    ++effect.bucket_calls;
    effect.loaded_bucket = bucket;
    return effect.bucket_error;
  }

};

struct restore_fixture final
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  restore_effect effect;
  restore_driver driver {effect};
  restore::Restore service;

  auto update_status()
  {
    return [this, calls = std::make_unique<unsigned>(0)](const rgw::restore::RGWRestoreStatus status)
             mutable -> int& {
      CHECK(0 == (*calls)++);
      ++effect.status_calls;
      effect.events.emplace_back("status");
      if (effect.throw_status) {
        throw std::runtime_error {"injected status exception"};
      }
      if (!effect.status_error) {
        effect.status = status;
      }
      return effect.status_error;
    };
  }

};

} // anonymous namespace

TEST_CASE("Restore worker preserves bucket lookup errors without a bucket handle",
          "[salad][restore][worker]")
{
  restore_fixture f;
  sal::FilterDriver filtered {&f.driver};
  sal::Driver *driver = &f.driver;
  SECTION("direct driver") {}
  SECTION("filtered driver") { driver = &filtered; }

  REQUIRE(0 == f.service.initialize(&f.context, driver));
  restore::RestoreEntry entry {
    .bucket = rgw_bucket {"tenant", "restore-bucket", "instance"},
    .obj_key = rgw_obj_key {"object"}
  };
  for (const int error : {-ENOENT, -EIO, -EACCES, -ETIMEDOUT}) {
    f.effect.bucket_error = error;
    f.effect.bucket_calls = 0;

    CHECK(error == f.service.process_restore_entry(entry, null_yield));
    CHECK(1 == f.effect.bucket_calls);
    CHECK(entry.bucket.tenant == f.effect.loaded_bucket.tenant);
    CHECK(entry.bucket.name == f.effect.loaded_bucket.name);
    CHECK(entry.bucket.bucket_id == f.effect.loaded_bucket.bucket_id);
    CHECK(rgw::restore::RGWRestoreStatus::None == entry.status);
    CHECK(0 == f.effect.status_calls);
    CHECK(0 == f.effect.enqueue_calls);
  }
}

TEST_CASE("Restore tier resolution needs only the selected placement and tier capability",
          "[salad][restore][tier]")
{
  for (const auto storage : {std::optional<std::string> {}, std::optional<std::string> {""},
                            std::optional<std::string> {"CLOUD"},
                            std::optional<std::string> {"ARCHIVE"}}) {
    for (const int acknowledged : {0, 7}) {
      tier_effect effect {.result = acknowledged};
      tier_zonegroup group {effect};
      const rgw_placement_rule bucket {"bucket-placement", "bucket-class"};
      sal::Attrs attrs;
      if (storage) {
        attrs[RGW_ATTR_STORAGE_CLASS].append(*storage);
      }
      {
        auto tier = restore::cloud_tier_for(group, bucket, attrs);
        static_assert(!std::is_copy_constructible_v<decltype(tier)>);
        REQUIRE(tier.has_value());
        CHECK(tier->get());
        CHECK(1 == effect.lookups);
        CHECK(1 == effect.checks);
        CHECK(0 == effect.destroyed);
        CHECK("bucket-placement" == effect.seen.name);
        CHECK(storage.value_or("bucket-class") == effect.seen.storage_class);
        CHECK("bucket-class" == bucket.storage_class);
        CHECK((storage ? 1u : 0u) == attrs.size());
        if (storage) {
          CHECK(*storage == attrs.at(RGW_ATTR_STORAGE_CLASS).to_str());
        }
      }
      CHECK(1 == effect.destroyed);
    }
  }
}

TEST_CASE("Restore tier failures preserve errors and release acquired handles without retry",
          "[salad][restore][tier]")
{
  tier_effect effect;
  int expected = -EINVAL;
  SECTION("missing placement") { expected = effect.result = -ENOENT; }
  SECTION("service I/O failure") { expected = effect.result = -EIO; }
  SECTION("missing returned handle") { effect.provide = false; }
  SECTION("a non-S3 tier") { effect.s3 = false; }
  SECTION("lookup throws after producing a handle") { effect.throw_lookup = true; }
  SECTION("tier check throws") { effect.throw_check = true; }

  tier_zonegroup group {effect};
  if (effect.throw_lookup || effect.throw_check) {
    CHECK_THROWS_AS(restore::cloud_tier_for(group, {}, {}), std::runtime_error);
  }
  if (!effect.throw_lookup && !effect.throw_check) {
    const auto result = restore::cloud_tier_for(group, {}, {});
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
  }
  CHECK(1 == effect.lookups);
  CHECK((effect.result < 0 || !effect.provide || effect.throw_lookup ? 0u : 1u) == effect.checks);
  CHECK((effect.provide ? 1u : 0u) == effect.destroyed);
}

TEST_CASE("Restore enqueue borrows a minimal status callback and preserves its wire entry",
          "[salad][restore][enqueue]")
{
  for (const auto version : {"", "null", "selected-version"}) {
    for (const auto days : {std::optional<uint64_t> {}, std::optional<uint64_t> {1},
                           std::optional<uint64_t> {uint64_t {1} << 40}}) {
      for (const auto tier : {"cloud-s3", "cloud-s3-glacier", ""}) {
        restore_fixture f;
        REQUIRE(0 == f.service.initialize(&f.context, &f.driver));
        auto update = f.update_status();
        static_assert(!std::is_copy_constructible_v<decltype(update)>);
        restore::RestoreEntry entry {
          .bucket = rgw_bucket {"tenant", "restore-bucket", "instance"},
          .obj_key = rgw_obj_key {"key", version, "namespace"},
          .days = days,
          .zone_id = "zone",
          .status = rgw::restore::RGWRestoreStatus::RestoreFailed
        };
        const auto shard = f.service.choose_oid(entry);
        REQUIRE(0 == f.service.restore_obj_from_cloud(std::move(entry), tier, update,
                                                     f.dpp, null_yield));
        CHECK((std::vector<std::string> {"status", "enqueue"}) == f.effect.events);
        CHECK(1 == f.effect.status_calls);
        CHECK(1 == f.effect.enqueue_calls);
        CHECK(shard == f.effect.shard);
        CHECK(0 <= shard);
        CHECK(shard < f.effect.shards);
        REQUIRE(1 == f.effect.queued.size());
        const auto& queued = f.effect.queued.front();
        CHECK("tenant" == queued.bucket.tenant);
        CHECK("restore-bucket" == queued.bucket.name);
        CHECK("instance" == queued.bucket.bucket_id);
        CHECK("key" == queued.obj_key.name);
        CHECK(version == queued.obj_key.instance);
        CHECK("namespace" == queued.obj_key.ns);
        CHECK(days == queued.days);
        CHECK("zone" == queued.zone_id);
        CHECK(rgw::restore::RGWRestoreStatus::None == queued.status);
        ceph::buffer::list wire;
        encode(queued, wire);
        restore::RestoreEntry decoded;
        CHECK(rgw::restore::RGWRestoreStatus::None == decoded.status);
        auto input = wire.cbegin();
        decode(decoded, input);
        CHECK(queued.bucket == decoded.bucket);
        CHECK(queued.obj_key == decoded.obj_key);
        CHECK(queued.days == decoded.days);
        CHECK(queued.zone_id == decoded.zone_id);
        CHECK(queued.status == decoded.status);
        CHECK(input.end());
      }
    }
  }
}

TEST_CASE("Restore enqueue errors never roll back or retry an uncertain append",
          "[salad][restore][enqueue]")
{
  restore_fixture f;
  SECTION("status rejects the mutation") { f.effect.status_error = -ECANCELED; }
  SECTION("status throws") { f.effect.throw_status = true; }
  SECTION("append reports an error before committing") { f.effect.enqueue_error = -EIO; }
  SECTION("append reports an error after committing") {
    f.effect.enqueue_error = -EIO;
    f.effect.commit_on_error = true;
  }
  SECTION("append throws before committing") { f.effect.throw_enqueue = true; }
  SECTION("append throws after committing") {
    f.effect.throw_enqueue = true;
    f.effect.commit_on_error = true;
  }

  REQUIRE(0 == f.service.initialize(&f.context, &f.driver));
  auto update = f.update_status();
  auto enqueue = [&f, &update] {
    return f.service.restore_obj_from_cloud({}, "cloud-s3", update, f.dpp, null_yield);
  };
  if (f.effect.throw_status || f.effect.throw_enqueue) {
    CHECK_THROWS_AS(enqueue(), std::runtime_error);
  }
  if (!f.effect.throw_status && !f.effect.throw_enqueue) {
    CHECK((f.effect.status_error ? f.effect.status_error : f.effect.enqueue_error) == enqueue());
  }
  const auto status_failed = f.effect.status_error || f.effect.throw_status;
  CHECK(1 == f.effect.status_calls);
  CHECK((status_failed ? 0u : 1u) == f.effect.enqueue_calls);
  CHECK((status_failed ? rgw::restore::RGWRestoreStatus::None
                      : rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress) == f.effect.status);
  CHECK((f.effect.commit_on_error ? 1u : 0u) == f.effect.queued.size());
  CHECK((status_failed ? std::vector<std::string> {"status"}
                      : std::vector<std::string> {"status", "enqueue"}) == f.effect.events);
}

TEST_CASE("Restore enqueue rejects an unavailable queue before object mutation",
          "[salad][restore][enqueue]")
{
  restore_fixture f;
  SECTION("failed queue initialization") { f.effect.init_error = -EIO; }
  SECTION("no queue shards") {
    REQUIRE(0 == f.context._conf.set_val("rgw_restore_max_objs", "0"));
    f.context._conf.apply_changes(nullptr);
  }
  CHECK(f.effect.init_error == f.service.initialize(&f.context, &f.driver));
  if (f.effect.init_error) {
    CHECK_FALSE(f.service.get_restore());
  }
  auto update = f.update_status();
  CHECK(-EINVAL == f.service.restore_obj_from_cloud({}, "cloud-s3", update, f.dpp, null_yield));
  CHECK(f.effect.events.empty());
  CHECK(0 == f.effect.status_calls);
  CHECK(0 == f.effect.enqueue_calls);
}

TEST_CASE("Native service notifications own their identity and attribute snapshot",
          "[salad][restore][notification]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  rados.set_context(&context);
  RGWBucketInfo bucket;
  sal::Attrs bucket_attrs;
  rgw_obj_key key {"selected", "null"};
  sal::Attrs attrs;
  std::string user = "rgw restore";
  std::string tenant = "bucket-tenant";
  std::string request = "0";
  bool has_tags = true;
  SECTION("encoded tags and metadata") {
    RGWObjTags tags;
    tags.add_tag("stage", "allowed");
    encode(tags, attrs[RGW_ATTR_TAGS]);
  }
  SECTION("absent tags") { has_tags = false; }
  SECTION("malformed tags") {
    has_tags = false;
    attrs[RGW_ATTR_TAGS].append("=invalid");
  }
  attrs[RGW_ATTR_META_PREFIX "decision"].append(std::string {"allowed\0ignored", 15});
  attrs[RGW_ATTR_ETAG].append("unrelated-etag");

  notify::reservation_t notification {
    dpp, rados, bucket, bucket_attrs, key, attrs, user, tenant, request, null_yield
  };
  CHECK(&dpp == notification.dpp);
  CHECK(&rados == &notification.rados);
  CHECK(&bucket == &notification.bucket_info);
  CHECK(&bucket_attrs == &notification.bucket_attrs);
  CHECK_FALSE(notification.s);
  CHECK_FALSE(notification.object);
  CHECK_FALSE(notification.src_object);
  CHECK_FALSE(notification.sal_bucket);
  CHECK_FALSE(notification.tagset.has_value());
  CHECK(notification.metadata_fetched_from_attributes);
  CHECK(notification.tags_fetched_from_attributes);
  CHECK(notification.topics.empty());

  auto moved_attrs = std::move(attrs);
  moved_attrs.clear();
  attrs = std::move(moved_attrs);
  key.name.clear();
  user.clear();
  tenant.clear();
  request.clear();
  CHECK("selected" == notification.object_name);
  CHECK("rgw restore" == notification.user_id);
  CHECK("bucket-tenant" == notification.user_tenant);
  CHECK("0" == notification.req_id);
  REQUIRE(1 == notification.x_meta_map.size());
  CHECK("allowed" == notification.x_meta_map.at("x-amz-meta-decision"));
  if (has_tags) {
    REQUIRE(1 == notification.attribute_tags.size());
    const auto stage = notification.attribute_tags.find("stage");
    REQUIRE(notification.attribute_tags.end() != stage);
    CHECK("allowed" == stage->second);
  }
  if (!has_tags) {
    CHECK(notification.attribute_tags.empty());
  }
}

namespace {

struct mutation_effect final {
  RGWObjectCtx *context = nullptr;
  const rgw::salad::data::version_epoch *retained_epoch = nullptr;
  std::string version;
  std::string attribute = RGW_ATTR_TAGS;
  bool erase_attribute = false;
  bool encoded_acl = false;
  bool batch = false;
  bool epoch_only = false;
  bool head_only = false;
  unsigned writes = 0;
  int error = 0;
  int exception = 0;

  librados::Rados *physical_client = nullptr;

  librados::IoCtx *opened_io = nullptr;

  std::int64_t physical_pool = 7;

  std::string physical_namespace = "recorded-ns";
  std::string expected_key = "key";
  std::string opened_namespace;
  std::string opened_locator;

  unsigned physical_opens = 0;

  int open_error = 0;
};

mutation_effect effect;

struct read_guard_effect final {
  bool active = false;
  int error = -EIO;
  unsigned guards = 0;
  unsigned reads = 0;
  std::string tag;
  version_t epoch = 0;
  std::stop_source *cancel_during_read = nullptr;
};

read_guard_effect read_guard;

struct tag_read_effect final {
  bool active = false;
  bool exists = true;
  bool delete_marker = false;
  bool null_state = false;
  bool atomic = false;
  bool follow_current = false;
  bool throw_error = false;
  int error = 0;
  unsigned reads = 0;
  std::string key;
  std::optional<ceph::buffer::list> tags;
};

tag_read_effect tag_read;

struct native_admission_effect final {
  bool active = false;
  bool exists = true;
  int write_error = 0;
  unsigned reads = 0;
  unsigned writes = 0;
  std::string instance;
  std::string attempt;
  sal::Attrs attrs;
  std::optional<sal::Attrs> after_error;
  std::vector<std::string> operation_tags;
};

native_admission_effect native_admission;

struct session_rados final : RGWRados {
  int get_obj_iterate_cb(const DoutPrefixProvider *, const rgw_raw_obj&,
                        off_t, off_t, off_t, bool, RGWObjState *, void *) override;
  int get_obj_iterate_cb(const DoutPrefixProvider *, const rgw_raw_obj&,
                        off_t, off_t, off_t, bool, RGWObjState *, void *, rgw_rados_ref *) override;
};

struct fixture final {
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  session_rados rados;
  RGWBucketInfo bucket;
  std::map<std::string, ceph::buffer::list> authorized_attrs;

public:
  auto session(const std::string& version, const bool catalog_witness = false,
               const bool part_request = false)
  {
    effect = {.version = version};
    rados.set_context(&context);
    bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
    auto state = std::make_unique<integration::detail::rados_object_read_state>(
      rados, bucket, rgw_obj_key {"key"}, false, part_request,
      std::chrono::steady_clock::time_point::max());
    effect.context = &state->context;
    if (catalog_witness) {
      effect.physical_client = rados.get_rados_handle();
      state->asserted_pool = rgw::salad::operation::metadata_source_pool {
        .id = 7, .name = "recorded-pool", .ns = effect.physical_namespace
      };
      state->asserted_epoch = 7;
      state->attributes_observed = true;
      effect.retained_epoch = &state->asserted_epoch;
    }
    state->selected.emplace(bucket.bucket, rgw_obj_key {"key", version});
    state->context.set_atomic(*state->selected, true);
    auto& retained = *state->context.get_state(*state->selected);
    retained.state.obj = *state->selected;
    retained.state.exists = true;
    retained.state.has_attrs = true;
    retained.state.zone_short_id = 17;
    retained.state.pg_ver = 29;
    retained.state.epoch = 7;
    retained.state.mtime = ceph::real_time {std::chrono::seconds {42}};
    retained.state.attrset[RGW_ATTR_ACL].append("authorized-acl");
    retained.state.attrset[RGW_ATTR_TAGS].append("authorized-tags");
    retained.state.attrset[RGW_ATTR_OBJECT_RETENTION].append("authorized-retention");
    retained.state.obj_tag.append("authorized-generation");
    if ("null" == version) {
      retained.manifest.emplace().set_obj_size(123);
    }
    state->selected_state = retained;
    authorized_attrs = std::move(retained.state.attrset);

    return integration::detail::rados_object_session_factory::bind(std::move(state));
  }

  ~fixture()
  {
    effect.physical_client = nullptr;
    effect.opened_io = nullptr;
  }

  int mutate(integration::rados_object_session&& selected, std::string name,
             std::optional<ceph::buffer::list> value)
  {
    std::map<std::string, ceph::buffer::list> attrs;
    std::map<std::string, ceph::buffer::list> removed;
    if (value) {
      attrs.emplace(std::move(name), std::move(*value));
    }
    if (!value) {
      removed.emplace(std::move(name), ceph::buffer::list {});
    }
    auto updated = std::move(selected).set_attributes(
      dpp, authorized_attrs, std::move(attrs), std::move(removed), null_yield);

    return updated ? 0 : updated.error();
  }
};

} // namespace

namespace rgw::salad::integration::detail {
int load_asserted_state(const DoutPrefixProvider&, rados_object_read_state&, optional_yield,
                        bool, std::stop_token);
}

extern "C" int SALAD_READ_GUARD_ATOMIC_REAL(
  RGWRados *, const DoutPrefixProvider *, const RGWObjState *, librados::ObjectOperation&);
extern "C" int SALAD_READ_GUARD_ATOMIC_WRAPPER(
  RGWRados *rados, const DoutPrefixProvider *dpp, const RGWObjState *state,
  librados::ObjectOperation& operation)
{
  if (read_guard.active) {
    ++read_guard.guards;
    REQUIRE(state);
    CHECK(state->is_atomic);
    CHECK_FALSE(state->fake_tag);
    read_guard.tag = state->obj_tag.to_str();
    read_guard.epoch = state->epoch;
  }
  return SALAD_READ_GUARD_ATOMIC_REAL(rados, dpp, state, operation);
}

extern "C" int SALAD_READ_GUARD_IO_REAL(
  const DoutPrefixProvider *, librados::IoCtx&, const std::string&,
  librados::ObjectReadOperation&&, buffer::list *, optional_yield, int,
  const jspan_context *, version_t *);
extern "C" int SALAD_READ_GUARD_IO_WRAPPER(
  const DoutPrefixProvider *dpp, librados::IoCtx& io, const std::string& object,
  librados::ObjectReadOperation&& operation, buffer::list *output, optional_yield y,
  int flags, const jspan_context *span, version_t *version)
{
  if (!read_guard.active) {
    return SALAD_READ_GUARD_IO_REAL(
      dpp, io, object, std::move(operation), output, y, flags, span, version);
  }
  ++read_guard.reads;
  if (read_guard.cancel_during_read) {
    read_guard.cancel_during_read->request_stop();
  }
  return read_guard.error;
}

extern "C" int SALAD_PHYSICAL_OPEN_REAL(librados::Rados *, std::int64_t, librados::IoCtx&);
extern "C" void SALAD_PHYSICAL_NAMESPACE_REAL(librados::IoCtx *, const std::string&);
extern "C" void SALAD_PHYSICAL_LOCATOR_REAL(librados::IoCtx *, const std::string&);

extern "C" int SALAD_PHYSICAL_OPEN_WRAPPER(
  librados::Rados *client, const std::int64_t pool, librados::IoCtx& io)
{
  if (client != effect.physical_client) {
    return SALAD_PHYSICAL_OPEN_REAL(client, pool, io);
  }
  ++effect.physical_opens;
  CHECK(effect.physical_pool == pool);
  effect.opened_io = &io;
  return effect.open_error;
}

extern "C" void SALAD_PHYSICAL_NAMESPACE_WRAPPER(
  librados::IoCtx *io, const std::string& name)
{
  if (io != effect.opened_io) {
    return SALAD_PHYSICAL_NAMESPACE_REAL(io, name);
  }
  effect.opened_namespace = name;
}

extern "C" void SALAD_PHYSICAL_LOCATOR_WRAPPER(
  librados::IoCtx *io, const std::string& locator)
{
  if (io != effect.opened_io) {
    return SALAD_PHYSICAL_LOCATOR_REAL(io, locator);
  }
  effect.opened_locator = locator;
}

// The production session executes; only the final native storage effect is wrapped.
extern "C" int SALAD_OBJECT_SESSION_MUTATE_WRAPPER(
  RGWRados *, const DoutPrefixProvider *, RGWObjectCtx *context,
  RGWBucketInfo& bucket, const rgw_obj& selected,
  std::map<std::string, ceph::buffer::list>& attrs,
  std::map<std::string, ceph::buffer::list> *removed, optional_yield,
  const bool log_op, const ceph::real_time mtime)
{
  ++effect.writes;
  CHECK(effect.context == context);
  CHECK("tag-bucket" == bucket.bucket.name);
  CHECK(effect.expected_key == selected.key.name);
  CHECK(effect.version == selected.key.instance);
  auto physical = selected;
  if ("null" == physical.key.instance) {
    physical.key.instance.clear();
  }
  auto& complete = *context->get_state(physical);
  auto& observed = complete.state;
  const auto repeated = 1 < effect.writes;
  CHECK(observed.is_atomic);
  CHECK(observed.has_attrs);
  CHECK(17 == observed.zone_short_id);
  CHECK(29 == observed.pg_ver);
  if (effect.epoch_only) {
    CHECK(observed.obj_tag.length() == 0);
    CHECK_FALSE(observed.fake_tag);
  }
  if (!effect.epoch_only) {
    CHECK((repeated ? "acknowledged-generation" : "authorized-generation") ==
          observed.obj_tag.to_str());
  }
  if (effect.head_only) {
    CHECK_FALSE(complete.manifest.has_value());
    CHECK(17 == observed.size);
    CHECK(123 == observed.accounted_size);
  }
  CHECK("authorized-acl" == observed.attrset.at(RGW_ATTR_ACL).to_str());
  CHECK((repeated && !effect.batch ? "replacement-value" : "authorized-tags") ==
        observed.attrset.at(RGW_ATTR_TAGS).to_str());
  CHECK("authorized-retention" ==
        observed.attrset.at(RGW_ATTR_OBJECT_RETENTION).to_str());
  CHECK(log_op == !effect.batch);
  CHECK(ceph::real_time {std::chrono::seconds {42} +
        std::chrono::nanoseconds {effect.batch ? 0 : effect.writes}} == mtime);
  CHECK(6 + effect.writes == observed.epoch);
  if ("null" == selected.key.instance) {
    REQUIRE(complete.manifest.has_value());
    CHECK(123 == complete.manifest->get_obj_size());
  }

  if (effect.erase_attribute) {
    CHECK(std::empty(attrs));
    REQUIRE(removed);
    CHECK(1 == std::size(*removed));
    CHECK(removed->contains(effect.attribute));
  }

  if (!effect.erase_attribute) {
    CHECK_FALSE(removed);
    REQUIRE((effect.batch ? 3 : 1) == std::size(attrs));
    if (effect.batch) {
      CHECK(attrs.contains(RGW_ATTR_RESTORE_EXPIRY_DATE));
      CHECK(attrs.contains(RGW_ATTR_DELETE_AT));
      CHECK(attrs.contains(RGW_ATTR_INTERNAL_MTIME));
    }
    if (effect.encoded_acl) {
      RGWAccessControlPolicy policy;
      auto input = attrs.at(RGW_ATTR_ACL).cbegin();
      policy.decode(input);
      CHECK(policy.get_owner().id == rgw_owner {rgw_user {"fixture"}});
      CHECK(1 == policy.get_acl().get_grant_map().size());
    } else if (!effect.batch) {
      CHECK("replacement-value" == attrs.at(effect.attribute).to_str());
    }
  }

  if (1 == effect.exception) {
    throw std::runtime_error {"indeterminate native mutation"};
  }

  if (2 == effect.exception) {
    throw 7;
  }

  if (3 == effect.exception) {
    throw std::bad_alloc {};
  }

  if (4 == effect.exception) {
    throw std::system_error {std::make_error_code(std::errc::permission_denied)};
  }

  if (5 == effect.exception) {
    throw std::invalid_argument {"invalid native mutation"};
  }

  // Model the native primitive's acknowledged state for consecutive calls:
  if (0 == effect.error) {
    if (removed) {
      for (const auto& [name, value] : *removed) {
        observed.attrset.erase(name);
      }
    }
    for (const auto& [name, value] : attrs) {
      if (value.length()) {
        observed.attrset.insert_or_assign(name, value);
      }
    }
    observed.obj_tag.clear();
    observed.obj_tag.append("acknowledged-generation");
    observed.fake_tag = false;
    ++observed.epoch;
    observed.mtime = mtime;
    observed.attrset.insert_or_assign(RGW_ATTR_ID_TAG, observed.obj_tag);
  }

  return effect.error;
}

TEST_CASE("Attribute mutations retain the authorized version, attrs and atomic generation",
          "[rgw][salad][object-session]")
{
  for (const auto& version : std::to_array<std::string>({"selected", "old", "", "null"})) {
    for (const auto attribute : {RGW_ATTR_ACL, RGW_ATTR_TAGS, RGW_ATTR_OBJECT_LEGAL_HOLD,
                                 RGW_ATTR_OBJECT_RETENTION}) {
      for (const auto erase_attribute : {false, true}) {
        fixture f;
        auto original = f.session(version);
        auto moved = std::move(original);
        effect.attribute = attribute;
        effect.erase_attribute = erase_attribute;
        std::optional<ceph::buffer::list> value;

        if (!erase_attribute) {
          value.emplace().append("replacement-value");
        }

        CHECK(0 == f.mutate(std::move(moved), attribute, std::move(value)));
        CHECK(1 == effect.writes);
      }
    }
  }
}

TEST_CASE("Native attribute errors and unwinds are terminal after one attempted effect",
          "[rgw][salad][object-session]")
{
  for (const auto attribute : {RGW_ATTR_ACL, RGW_ATTR_TAGS, RGW_ATTR_OBJECT_LEGAL_HOLD,
                               RGW_ATTR_OBJECT_RETENTION}) {
    for (const auto error : {-ECANCELED, -EIO, -ETIMEDOUT, -ERANGE}) {
      fixture f;
      auto session = f.session("authorized");
      effect.attribute = attribute;
      effect.erase_attribute = true;
      effect.error = error;
      CHECK(error == f.mutate(std::move(session), attribute, std::nullopt));
      CHECK(1 == effect.writes);
    }

    for (const auto exception : {1, 2, 3, 4, 5}) {
      fixture f;
      auto session = f.session("authorized");
      effect.attribute = attribute;
      effect.erase_attribute = true;
      effect.exception = exception;
      CHECK(-EIO == f.mutate(std::move(session), attribute, std::nullopt));
      CHECK(1 == effect.writes);
    }
  }
}

TEST_CASE("Native restore expiry changes all attrs in one selected-version effect",
          "[rgw][salad][object-session][restore]")
{
  for (const auto& version : std::to_array<std::string>({"selected", "old", "", "null"})) {
    for (const auto error : {0, -ECANCELED, -ETIMEDOUT, -ERANGE}) {
      fixture f;
      auto selected = f.session(version);
      effect.batch = true;
      effect.error = error;
      std::map<std::string, ceph::buffer::list> attrs;
      for (const auto attribute : {RGW_ATTR_RESTORE_EXPIRY_DATE, RGW_ATTR_DELETE_AT,
                                   RGW_ATTR_INTERNAL_MTIME}) {
        attrs[attribute].append("encoded-time");
      }
      const auto updated = std::move(selected).set_attributes(
        f.dpp, f.authorized_attrs, std::move(attrs), {}, null_yield, false);
      CHECK(error == (updated ? 0 : updated.error()));
      CHECK(1 == effect.writes);
    }
  }
}

extern "C" int SALAD_OBJECT_SESSION_BOUND_REAL(
  RGWRados *, const DoutPrefixProvider *, RGWObjectCtx *, RGWBucketInfo&, const rgw_obj&,
  std::map<std::string, ceph::buffer::list>&, std::map<std::string, ceph::buffer::list> *,
  optional_yield, bool, ceph::real_time, std::string_view, rgw_rados_ref *);

extern "C" int SALAD_OBJECT_SESSION_BOUND_WRAPPER(
  RGWRados *rados, const DoutPrefixProvider *dpp, RGWObjectCtx *context,
  RGWBucketInfo& bucket, const rgw_obj& object,
  std::map<std::string, ceph::buffer::list>& attrs,
  std::map<std::string, ceph::buffer::list> *removed, const optional_yield y,
  const bool log_op, const ceph::real_time mtime, const std::string_view write_tag,
  rgw_rados_ref *physical)
{
  CHECK(std::empty(write_tag));
  if (effect.physical_client) {
    REQUIRE(physical);
    CHECK(&physical->ioctx == effect.opened_io);
    CHECK(effect.physical_namespace == effect.opened_namespace);
    std::string oid;
    std::string locator;
    get_obj_bucket_and_oid_loc(object, oid, locator);
    CHECK(oid == physical->obj.oid);
    CHECK(locator == effect.opened_locator);
    if ("_key" == effect.expected_key) {
      CHECK_FALSE(std::empty(effect.opened_locator));
    }
    CHECK(effect.writes + 1 == effect.physical_opens);
  }
  if (!effect.physical_client) {
    CHECK_FALSE(physical);
  }
  return SALAD_OBJECT_SESSION_MUTATE_WRAPPER(
    rados, dpp, context, bucket, object, attrs, removed, y, log_op, mtime);
}

TEST_CASE("The native observed-head writer bypasses placement resolution",
          "[rgw][salad][object-session][fdb]")
{
  fixture f;
  auto retained = f.session("");
  tag_read = {};
  const rgw_obj object {f.bucket.bucket, rgw_obj_key {"key"}};
  f.bucket.placement_rule.name = "unresolvable-placement";
  f.bucket.bucket.explicit_placement.data_pool = rgw_pool {"different-pool", "different-ns"};
  f.rados.svc.zone = nullptr;
  // A cached nonatomic no-op reaches the real native body without requiring a connected client:
  effect.context->get_state(object)->state.is_atomic = false;
  rgw_rados_ref physical;
  std::map<std::string, ceph::buffer::list> attrs;
  CHECK(0 == SALAD_OBJECT_SESSION_BOUND_REAL(
    &f.rados, &f.dpp, effect.context, f.bucket, object, attrs, nullptr,
    null_yield, false, {}, {}, &physical));
  CHECK(0 == effect.writes);
}

TEST_CASE("FDB mutations consume a failed physical binding without invoking the writer",
          "[rgw][salad][object-session][fdb]")
{
  for (const auto error : {-ENOENT, -EACCES, -EIO}) {
    fixture f;
    auto session = f.session("", true);
    effect.open_error = error;
    auto result = std::move(session).set_attributes(f.dpp, f.authorized_attrs, {}, {}, null_yield);
    REQUIRE_FALSE(result);
    CHECK(error == result.error());
    CHECK(1 == effect.physical_opens);
    CHECK(0 == effect.writes);
    auto repeated = std::move(session).set_attributes(f.dpp, f.authorized_attrs, {}, {}, null_yield);
    REQUIRE_FALSE(repeated);
    CHECK(-EINVAL == repeated.error());
    CHECK(1 == effect.physical_opens);
  }
}

TEST_CASE("An FDB part session cannot mutate with its parent's physical witness",
          "[rgw][salad][object-session][fdb]")
{
  fixture f;
  auto session = f.session("", true, true);
  auto result = std::move(session).set_attributes(f.dpp, f.authorized_attrs, {}, {}, null_yield);
  REQUIRE_FALSE(result);
  CHECK(-ENOTSUP == result.error());
  CHECK(0 == effect.physical_opens);
  CHECK(0 == effect.writes);
}

TEST_CASE("Attribute mutation consumes an expired or incomplete native observation without writing",
          "[rgw][salad][object-session][fdb]")
{
  for (const auto expired : {false, true}) {
    fixture f;
    effect = {};
    f.rados.set_context(&f.context);
    auto state = std::make_unique<integration::detail::rados_object_read_state>(
      f.rados, f.bucket, rgw_obj_key {"key"}, false, false,
      expired ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point::max());
    state->asserted_pool.emplace();
    // A cached data-read observation cannot stand in for the full native attribute snapshot:
    state->selected = state->requested;
    state->selected_state = *state->context.get_state(state->requested);
    auto session = integration::detail::rados_object_session_factory::bind(std::move(state));
    auto result = std::move(session).set_attributes(f.dpp, f.authorized_attrs, {}, {}, null_yield);
    REQUIRE_FALSE(result);
    CHECK((expired ? -ETIMEDOUT : -EINVAL) == result.error());
    auto repeated = std::move(session).set_attributes(f.dpp, f.authorized_attrs, {}, {}, null_yield);
    REQUIRE_FALSE(repeated);
    CHECK(-EINVAL == repeated.error());
    CHECK(0 == effect.writes);
  }
}

TEST_CASE("FDB storage witness retains distinct physical and accounted sizes without listing copies",
          "[rgw][salad][object-session][fdb]")
{
  fixture f;
  f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
  ceph::salad::domain::rgw::object_metadata metadata;
  metadata.storage = {
    .object = {.bucket = {.tenant = "tenant", .name = "tag-bucket", .instance = "instance"},
               .name = "key", .instance = "version"},
    .storage_version = {.pool = 7, .epoch = 19}
  };
  metadata.version.listing = {.size = 17, .accounted_size = 123};
  integration::detail::rados_object_read_state state {
    f.rados, f.bucket, metadata, {.id = 7}, false, false,
    std::chrono::steady_clock::time_point::max()
  };
  CHECK(state.catalog_size == 17);
  CHECK(state.accounted_size == 123);
  CHECK(state.asserted_epoch == 19);
  CHECK(state.requested.key.instance == "version");
}

TEST_CASE("Published head geometry selects attribute layout reads without losing native facts",
          "[rgw][salad][object-session][fdb][projection]")
{
  fixture f;
  f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
  for (const auto head_bytes : {0u, 4u, 17u}) {
    for (const std::string version : {"", "version", "null"}) {
      for (const bool multipart : {false, true}) {
        CAPTURE(head_bytes, version, multipart);
        const rgw::salad::data::object_identity object {
          .bucket = {.tenant = "tenant", .name = "tag-bucket", .instance = "instance"},
          .name = "key", .instance = version
        };
        auto projected = rgw::salad::operation::project_object_metadata(
          rgw::salad::data::object_metadata_record {
            .version = {
              .object = object,
              .visibility = rgw::salad::data::version_visibility::current,
              .exists = true,
              .listing = {.category = rgw::salad::data::object_category::main,
                          .size = 17, .accounted_size = 123}
            },
            .storage = {.object = object, .storage_version = {.pool = 7, .epoch = 19},
                        .hints = {.head_data_bytes = head_bytes}},
            .multipart_parts_count = multipart ? std::optional {2u} : std::nullopt
          });
        REQUIRE(projected);
        const auto metadata = datum::from_bytes<ceph::salad::domain::rgw::object_metadata>(
          datum::to_bytes(*projected));
        integration::detail::rados_object_read_state state {
          f.rados, f.bucket, metadata, {.id = 7}, false, false,
          std::chrono::steady_clock::time_point::max()
        };
        CHECK(head_bytes == metadata.storage.hints.head_data_bytes);
        CHECK((0 != head_bytes) == metadata.storage.hints.has_head_data);
        CHECK((17 == head_bytes && !multipart && "null" != version) == state.head_only_attributes);
      }
    }
  }
}

TEST_CASE("FDB cold reads retain native tags, legacy epochs and cancellation after failed I/O",
          "[rgw][salad][object-session][fdb][read-guard]")
{
  for (const bool tagged : {false, true}) {
    for (const bool cancel_during_read : {false, true}) {
      for (const int failure : {-EIO, -ECANCELED}) {
        CAPTURE(tagged, cancel_during_read, failure);
        fixture f;
        f.rados.set_context(&f.context);
        f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
        ceph::salad::domain::rgw::object_metadata metadata;
        metadata.storage = {
          .object = {.bucket = {.tenant = "tenant", .name = "tag-bucket", .instance = "instance"},
                     .name = "key", .instance = "null"},
          .storage_version = {.pool = 7, .epoch = 19}
        };
        if (tagged) {
          metadata.attrs[RGW_ATTR_ID_TAG].append(buffer::copy("bound-", 6));
          metadata.attrs[RGW_ATTR_ID_TAG].append(buffer::copy("generation\0", 11));
        }
        auto projected = rgw::salad::operation::project_object_metadata(
          rgw::salad::data::object_metadata_record {
            .version = {
              .object = metadata.storage.object,
              .visibility = rgw::salad::data::version_visibility::current,
              .exists = true,
              .listing = {.category = rgw::salad::data::object_category::main}
            },
            .storage = metadata.storage,
            .attrs = rgw::salad::plumbing::rgw_bridge::object_attrs_for(metadata.attrs)
          });
        REQUIRE(projected);
        metadata = datum::from_bytes<ceph::salad::domain::rgw::object_metadata>(
          datum::to_bytes(*projected));
        auto state = std::make_unique<integration::detail::rados_object_read_state>(
          f.rados, f.bucket, metadata,
          rgw::salad::operation::metadata_source_pool {.id = 7}, false, false,
          std::chrono::steady_clock::time_point::max());
        REQUIRE_FALSE(state->selected_state.has_value());
        metadata.attrs.clear();
        metadata.attrs[RGW_ATTR_ID_TAG].append("different-generation");
        effect = {.physical_client = f.rados.get_rados_handle()};
        std::stop_source cancellation;
        read_guard = {.active = true, .error = failure,
                      .cancel_during_read = cancel_during_read ? &cancellation : nullptr};
        auto deactivate = make_scope_guard([] { read_guard.active = false; });
        for (const auto iteration : {1u, 2u}) {
          const auto result = integration::detail::load_asserted_state(
            f.dpp, *state, null_yield, false, cancellation.get_token());
          const auto expected = cancel_during_read ? -ECANCELED
            : tagged && -ECANCELED == failure ? -ESTALE : failure;
          CHECK(expected == result);
          const auto expected_reads = cancel_during_read ? 1u : iteration;
          CHECK(expected_reads == read_guard.guards);
          CHECK(expected_reads == read_guard.reads);
          CHECK(19 == read_guard.epoch);
          CHECK((tagged ? std::string {"bound-generation\0", 17} : std::string {}) == read_guard.tag);
          CHECK(state->asserted_tag.length() == 0);
          REQUIRE_FALSE(state->selected_state.has_value());
        }
        if (!cancel_during_read) {
          // An acknowledged mutation can move the cached null-version state:
          state->asserted_epoch = 23;
          state->asserted_tag.append("acknowledged-generation");
          const auto result = integration::detail::load_asserted_state(
            f.dpp, *state, null_yield, false, cancellation.get_token());
          CHECK((-ECANCELED == failure ? -ESTALE : failure) == result);
          CHECK(3 == read_guard.guards);
          CHECK(3 == read_guard.reads);
          CHECK(23 == read_guard.epoch);
          CHECK("acknowledged-generation" == read_guard.tag);
          CHECK(state->asserted_tag.length() == 0);
        }
      }
    }
  }
}

TEST_CASE("FDB whole-head attributes use the catalog snapshot without a native observation",
          "[rgw][salad][object-session][fdb]")
{
  const auto tagged = GENERATE(false, true);
  for (const auto& version : std::to_array<std::string>({"", "selected"})) {
    for (const auto error : {0, -ECANCELED, -ENOENT, -EIO, -ETIMEDOUT}) {
      const auto key = 0 == error ? "_key" : "key";
      CAPTURE(version, error, tagged);
      fixture f;
      f.rados.set_context(&f.context);
      f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
      f.bucket.bucket.explicit_placement.data_pool = rgw_pool {"wrong-pool", "wrong-ns"};
      ceph::salad::domain::rgw::object_metadata metadata;
      metadata.storage = {
        .object = {.bucket = {.tenant = "tenant", .name = "tag-bucket", .instance = "instance"},
                   .name = key, .instance = version},
        .storage_version = {.pool = 7, .epoch = 7},
        .hints = {.head_data_bytes = 17},
        .source_zone = 17,
        .placement_group_version = 29
      };
      metadata.version.listing = {
        .size = 17, .accounted_size = 123,
        .mtime = rgw::salad::data::object_time {std::chrono::seconds {42}}
      };
      if (tagged) {
        metadata.attrs[RGW_ATTR_ID_TAG].append("authorized-generation");
      }
      auto state = std::make_unique<integration::detail::rados_object_read_state>(
        f.rados, f.bucket, metadata,
        rgw::salad::operation::metadata_source_pool {.id = 7, .ns = "recorded-ns"},
        false, false, std::chrono::steady_clock::time_point::max());
      REQUIRE(state->head_only_attributes);
      REQUIRE_FALSE(state->selected_state.has_value());
      effect = {.context = &state->context, .retained_epoch = &state->asserted_epoch,
                .version = version, .epoch_only = !tagged, .head_only = true, .error = error};
      effect.physical_client = f.rados.get_rados_handle();
      const auto *const retained_state = state.get();
      effect.expected_key = key;
      for (const auto& [name, value] : std::to_array<std::pair<const char *, const char *>>({
             {RGW_ATTR_ACL, "authorized-acl"}, {RGW_ATTR_TAGS, "authorized-tags"},
             {RGW_ATTR_OBJECT_RETENTION, "authorized-retention"}})) {
        f.authorized_attrs[name].append(value);
      }
      auto selected = integration::detail::rados_object_session_factory::bind(std::move(state));
      std::map<std::string, ceph::buffer::list> attrs;
      attrs[RGW_ATTR_TAGS].append("replacement-value");
      auto updated = std::move(selected).set_attributes(
        f.dpp, f.authorized_attrs, std::move(attrs), {}, null_yield);
      CHECK(1 == effect.writes);
      if (error < 0) {
        REQUIRE_FALSE(updated);
        CHECK((-ECANCELED == error || -ENOENT == error ? -ESTALE : error) == updated.error());
        continue;
      }
      REQUIRE(updated);
      CHECK(8 == *effect.retained_epoch);
      CHECK("acknowledged-generation" == retained_state->asserted_tag.to_str());
      CHECK("replacement-value" == f.authorized_attrs.at(RGW_ATTR_TAGS).to_str());
      CHECK("authorized-acl" == f.authorized_attrs.at(RGW_ATTR_ACL).to_str());
    }
  }
}

TEST_CASE("FDB attribute seeding retains native layout requirements",
          "[rgw][salad][object-session][fdb]")
{
  fixture f;
  f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
  ceph::salad::domain::rgw::object_metadata metadata;
  metadata.storage = {
    .object = {.bucket = {.tenant = "tenant", .name = "tag-bucket", .instance = "instance"},
               .name = "key"},
    .storage_version = {.pool = 7, .epoch = 7},
    .hints = {.head_data_bytes = 17}
  };
  metadata.version.listing.size = 17;
  SECTION("striped") { metadata.storage.hints.head_data_bytes = 4; }
  SECTION("compressed") { metadata.storage.hints.compressed = true; }
  SECTION("multipart") { metadata.multipart_parts_count = 1; }
  SECTION("null version") { metadata.storage.object.instance = "null"; }
  integration::detail::rados_object_read_state state {
    f.rados, f.bucket, metadata, {.id = 7}, false, false,
    std::chrono::steady_clock::time_point::max()
  };
  CHECK_FALSE(state.head_only_attributes);
}

TEST_CASE("Acknowledged attribute updates retain a fenced selected-version continuation",
          "[rgw][salad][object-session][continuation]")
{
  struct empty_reader final : RGWGetDataCB
  {
    int handle_data(bufferlist&, off_t, off_t) override
    {
      FAIL("An empty extent must not consume data");
      return -EIO;
    }

  } reader;

  for (const auto& version : std::to_array<std::string>({"selected", "old", "", "null"})) {
    for (const auto log_op : {false, true}) {
      for (const auto error : {0, -ECANCELED, -ETIMEDOUT, -EIO, -ERANGE}) {
        CAPTURE(version, log_op, error);
        fixture f;
        auto selected = f.session(version);
        effect.batch = !log_op;
        std::map<std::string, ceph::buffer::list> attrs;
        if (log_op) {
          attrs[RGW_ATTR_TAGS].append("replacement-value");
        }
        if (!log_op) {
          for (const auto attribute : {RGW_ATTR_RESTORE_EXPIRY_DATE, RGW_ATTR_DELETE_AT,
                                       RGW_ATTR_INTERNAL_MTIME}) {
            attrs[attribute].append("encoded-time");
          }
        }
        auto first = std::move(selected).set_attributes(
          f.dpp, f.authorized_attrs, std::move(attrs), {}, null_yield, log_op);
        REQUIRE(first);
        CHECK("acknowledged-generation" == f.authorized_attrs.at(RGW_ATTR_ID_TAG).to_str());
        CHECK(-EINVAL == selected.iterate(f.dpp, {}, reader, null_yield));

        effect.erase_attribute = true;
        effect.error = error;
        std::map<std::string, ceph::buffer::list> removed {{RGW_ATTR_TAGS, {}}};
        auto second = std::move(*first).set_attributes(
          f.dpp, f.authorized_attrs, {}, std::move(removed), null_yield, log_op);
        CHECK(2 == effect.writes);
        CHECK(-EINVAL == first->iterate(f.dpp, {}, reader, null_yield));
        if (error < 0) {
          REQUIRE_FALSE(second);
          CHECK(error == second.error());
          continue;
        }

        REQUIRE(second);
        CHECK_FALSE(f.authorized_attrs.contains(RGW_ATTR_TAGS));
        CHECK("authorized-acl" == f.authorized_attrs.at(RGW_ATTR_ACL).to_str());
        CHECK(0 == second->iterate(f.dpp, {}, reader, null_yield));
      }
    }
  }
}

TEST_CASE("FDB mutation continuation retains its native guard after each acknowledgement",
          "[rgw][salad][object-session][fdb][continuation]")
{
  fixture f;
  auto selected = f.session("", true);
  std::map<std::string, ceph::buffer::list> attrs;
  attrs[RGW_ATTR_TAGS].append("replacement-value");
  auto first = std::move(selected).set_attributes(
    f.dpp, f.authorized_attrs, std::move(attrs), {}, null_yield);
  REQUIRE(first);
  CHECK(8 == *effect.retained_epoch);

  effect.erase_attribute = true;
  std::map<std::string, ceph::buffer::list> removed {{RGW_ATTR_TAGS, {}}};
  auto second = std::move(*first).set_attributes(
    f.dpp, f.authorized_attrs, {}, std::move(removed), null_yield);
  REQUIRE(second);
  CHECK(9 == *effect.retained_epoch);
  CHECK_FALSE(f.authorized_attrs.contains(RGW_ATTR_TAGS));
}

TEST_CASE("Native ACL request reports a rejected generation instead of success",
          "[rgw][salad][object-session][acl]")
{
  for (const auto error : {0, -ECANCELED, -ESTALE, -EIO, -ETIMEDOUT}) {
    fixture f;
    auto session = f.session("authorized");
    RGWProcessEnv process;
    process.salad_rados = std::ref(f.rados);
    RGWEnv environment;
    req_state request {&f.context, process, &environment, 0};
    request.salad_native_bucket = std::make_unique<RGWBucketInfo>(f.bucket);
    request.object_key = rgw_obj_key {"key"};
    request.info.method = "PUT";
    request.dialect = "s3";
    request.canned_acl = "private";
    request.bucket_object_ownership = rgw::s3::ObjectOwnership::ObjectWriter;
    request.object_acl.create_default(rgw_user {"fixture"}, "fixture");
    request.bucket_owner = request.object_acl.get_owner();
    // Logging is disabled; a concrete compatibility driver supplies the outer
    // request context, but no driver method participates in this mutation.
    rgw::sal::FilterDriver driver {nullptr};
    rgw::salad::attachment::s3::put_object_acl operation;
    operation.init(&driver, &request, nullptr);
    operation.accept_salad_metadata_status(integration::rgw_object_metadata_status::found);
    operation.accept_salad_metadata({
      .status = integration::rgw_object_metadata_status::found,
      .version_id = "authorized",
      .attrs = std::move(f.authorized_attrs),
      .snapshot = std::move(session)
    });
    effect.attribute = RGW_ATTR_ACL;
    effect.encoded_acl = true;
    effect.error = error;
    operation.execute(null_yield);
    CHECK((-ECANCELED == error || -ESTALE == error ? -ERR_OPERATION_ABORTED : error) ==
          operation.get_ret());
    CHECK(1 == effect.writes);
  }
}

extern "C" int SALAD_OBJECT_TAG_READ_REAL(
  RGWRados *, const DoutPrefixProvider *, RGWObjectCtx *, RGWBucketInfo&,
  const rgw_obj&, RGWObjStateManifest **, bool, optional_yield, bool,
  const rgw_placement_rule *);

extern "C" int SALAD_OBJECT_TAG_READ_WRAPPER(
  RGWRados *rados, const DoutPrefixProvider *dpp, RGWObjectCtx *context,
  RGWBucketInfo& bucket, const rgw_obj& destination,
  RGWObjStateManifest **observed, const bool follow_current,
  const optional_yield y, const bool assume_noent,
  const rgw_placement_rule *placement)
{
  if (native_admission.active) {
    ++native_admission.reads;
    CHECK_FALSE(follow_current);
    CHECK(native_admission.instance == destination.key.instance);
    auto *state = context->get_state(destination);
    state->state.obj = destination;
    state->state.exists = native_admission.exists;
    state->state.has_attrs = true;
    state->state.fake_tag = false;
    state->state.epoch = 17;
    state->state.attrset = native_admission.attrs;
    if (const auto tag = native_admission.attrs.find(RGW_ATTR_ID_TAG);
        tag != native_admission.attrs.end()) {
      state->state.obj_tag = tag->second;
    }
    *observed = state;
    return 0;
  }
  if (!tag_read.active) {
    return SALAD_OBJECT_TAG_READ_REAL(
      rados, dpp, context, bucket, destination, observed,
      follow_current, y, assume_noent, placement);
  }
  ++tag_read.reads;
  tag_read.key = destination.key.name;
  tag_read.follow_current = follow_current;
  auto *const retained = context->get_state(destination);
  tag_read.atomic = retained->state.is_atomic;
  if (tag_read.throw_error) {
    throw std::runtime_error {"native tag observation failed"};
  }
  if (tag_read.error) {
    return tag_read.error;
  }
  retained->state.exists = tag_read.exists;
  retained->state.is_dm = tag_read.delete_marker;
  if (tag_read.tags) {
    retained->state.attrset[RGW_ATTR_TAGS] = *tag_read.tags;
  }
  *observed = tag_read.null_state ? nullptr : retained;
  return 0;
}

namespace {

struct tag_read_fixture final {
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  RGWBucketInfo bucket;

  tag_read_fixture()
  {
    tag_read = {.active = true};
    rados.set_context(&context);
    bucket.bucket = rgw_bucket {"tenant", "tag-policy-bucket", "instance"};
  }

  ~tag_read_fixture() { tag_read.active = false; }

  auto read()
  {
    return integration::read_rados_multipart_destination_tags(
      dpp, rados, bucket, rgw_obj_key {"destination"}, null_yield);
  }
};

struct initiate_operation final : RGWInitMultipart {
  int get_params(optional_yield) override { return 0; }
  void send_response() override {}
};

} // namespace

TEST_CASE("Native MPU destination tag observation owns data and reports failures",
          "[rgw][salad][multipart][tags]")
{
  for (const auto& text : {std::string {}, std::string {"small tags"},
                           std::string(256, 't')}) {
    tag_read_fixture f;
    tag_read.tags.emplace().append(text);
    auto tags = f.read();
    REQUIRE(tags);
    REQUIRE(*tags);
    tag_read.tags.reset();
    CHECK(text == (**tags).to_str());
    CHECK(1 == tag_read.reads);
    CHECK("destination" == tag_read.key);
    CHECK(tag_read.atomic);
    CHECK(tag_read.follow_current);
  }
  for (const auto absent : {0, 1, 2, 3}) {
    tag_read_fixture f;
    tag_read.exists = 1 != absent;
    tag_read.delete_marker = 2 == absent;
    tag_read.error = 3 == absent ? -ENOENT : 0;
    auto tags = f.read();
    REQUIRE(tags);
    CHECK_FALSE(*tags);
    CHECK(1 == tag_read.reads);
  }
  for (const auto error : {-EIO, -ETIMEDOUT, -ECANCELED}) {
    tag_read_fixture f;
    tag_read.error = error;
    const auto tags = f.read();
    REQUIRE_FALSE(tags);
    CHECK(error == tags.error());
    CHECK(1 == tag_read.reads);
  }
  for (const auto null_state : {false, true}) {
    tag_read_fixture f;
    tag_read.null_state = null_state;
    tag_read.throw_error = !null_state;
    const auto tags = f.read();
    REQUIRE_FALSE(tags);
    CHECK(-EIO == tags.error());
    CHECK(1 == tag_read.reads);
  }
}

TEST_CASE("Native MPU permission stops on tag read or decode failure",
          "[rgw][salad][multipart][tags][permission]")
{
  for (const auto failure : {0, -EIO, -ETIMEDOUT, -ECANCELED, -ENOTSUP}) {
    tag_read_fixture f;
    tag_read.error = failure;
    if (!failure) {
      // Arbitrary text can be a valid URL-encoded tag. An empty
      // attribute cannot decode as either the native or URL-encoded representation.
      tag_read.tags.emplace();
    }
    if (-ENOTSUP == failure) {
      REQUIRE(0 == f.context._conf.set_val("rgw_salad_catalog_store", "foundationdb"));
    }
    RGWProcessEnv process;
    process.salad_rados = std::ref(f.rados);
    RGWEnv environment;
    req_state request {&f.context, process, &environment, 0};
    request.salad_native_bucket = std::make_unique<RGWBucketInfo>(f.bucket);
    request.bucket_name = f.bucket.bucket.name;
    request.object_key = rgw_obj_key {"destination"};
    request.iam_policy.emplace(&f.context, nullptr, R"({
      "Version":"2012-10-17","Statement":[{
        "Effect":"Allow","Principal":"*","Action":"s3:PutObject",
        "Resource":"*","Condition":{"StringEquals":{"s3:ExistingObjectTag/gate":"yes"}}
      }]})", false);
    rgw::sal::FilterDriver driver {nullptr};
    initiate_operation initiate;
    rgw::salad::attachment::s3::list_parts listing;
    for (RGWOp *const operation : std::array<RGWOp *, 2> {&initiate, &listing}) {
      operation->init(&driver, &request, nullptr);
      CHECK((failure ? failure : -EIO) == operation->verify_permission(null_yield));
      CHECK_FALSE(request.bucket);
      CHECK_FALSE(request.object);
    }
    CHECK((-ENOTSUP == failure ? 0u : 2u) == tag_read.reads);
    CHECK((-ENOTSUP == failure ? "" : "destination") == tag_read.key);
  }
}

namespace {

struct read_effect final : rgw::Aio
{
  get_obj_data *pending = nullptr;
  std::vector<datum::byte_mapping> submitted;
  unsigned outstanding = 0;
  unsigned cancelled = 0;
  bool throw_on_second = false;
  unsigned raw_resolutions = 0;
  unsigned location_resolutions = 0;
  std::vector<rgw_raw_obj> sources;
  std::vector<bool> head_flags;
  std::vector<bool> bound_heads;
  int error = 0;

public:
  rgw::AioResultList get(rgw_raw_obj, OpFunc&&, uint64_t, uint64_t) override
  {
    FAIL("Native read submissions should be intercepted before backend I/O");
    return {};
  }

  void put(rgw::AioResult&) override { FAIL("Unexpected backend completion"); }
  rgw::AioResultList poll() override { return {}; }

  rgw::AioResultList wait() override
  {
    outstanding = 0;
    return {};
  }

  rgw::AioResultList drain() override
  {
    REQUIRE(pending);
    CHECK(pending->client_cb);
    ++cancelled;
    outstanding = 0;
    return {};
  }
};

read_effect *active_read = nullptr;

} // anonymous namespace

extern "C" bool SALAD_OBJECT_RAW_REAL(
  RGWRados *, const rgw_placement_rule&, const rgw_obj&, rgw_raw_obj *);
extern "C" bool SALAD_OBJECT_RAW_WRAPPER(
  RGWRados *rados, const rgw_placement_rule& placement, const rgw_obj& object, rgw_raw_obj *raw)
{
  if (!active_read) {
    return SALAD_OBJECT_RAW_REAL(rados, placement, object, raw);
  }
  *raw = rgw_raw_obj {};
  ++active_read->raw_resolutions;
  raw->oid = "session-head";
  return true;
}

extern "C" rgw_raw_obj SALAD_OBJECT_LOCATION_REAL(const rgw_obj_select *, RGWRados *);
extern "C" rgw_raw_obj SALAD_OBJECT_LOCATION_WRAPPER(
  const rgw_obj_select *location, RGWRados *rados)
{
  if (!active_read) {
    return SALAD_OBJECT_LOCATION_REAL(location, rados);
  }
  rgw_raw_obj raw;
  ++active_read->location_resolutions;
  raw.oid = "session-head";
  return raw;
}

int session_rados::get_obj_iterate_cb(
  const DoutPrefixProvider *dpp, const rgw_raw_obj& object,
  const off_t logical, const off_t physical, const off_t length, const bool head,
  RGWObjState *state, void *context)
{
  if (!active_read) {
    return RGWRados::get_obj_iterate_cb(
      dpp, object, logical, physical, length, head, state, context);
  }
  auto& pending = *static_cast<get_obj_data *>(context);
  active_read->sources.push_back(object);
  active_read->head_flags.push_back(head);
  active_read->bound_heads.push_back(false);
  pending.aio = active_read;
  active_read->pending = &pending;
  active_read->submitted.push_back({
    {static_cast<uint64_t>(logical), static_cast<uint64_t>(length)},
    static_cast<uint64_t>(physical)});
  if (active_read->throw_on_second && 2 == active_read->submitted.size()) {
    throw std::overflow_error {"injected native read failure"};
  }
  ++active_read->outstanding;
  return active_read->error;
}

int session_rados::get_obj_iterate_cb(
  const DoutPrefixProvider *dpp, const rgw_raw_obj& object,
  const off_t logical, const off_t physical, const off_t length, const bool head,
  RGWObjState *state, void *context, rgw_rados_ref *observed_head)
{
  if (!active_read) {
    return RGWRados::get_obj_iterate_cb(
      dpp, object, logical, physical, length, head, state, context, observed_head);
  }
  REQUIRE(observed_head);
  CHECK(head);
  CHECK(&observed_head->ioctx == effect.opened_io);
  CHECK(observed_head->obj == object);
  const int ret = get_obj_iterate_cb(dpp, object, logical, physical, length, head, state, context);
  active_read->bound_heads.back() = true;

  return ret;
}

TEST_CASE("Captured head reads retain their physical address and I/O context",
          "[salad][object-session][read-geometry]")
{
  bool manifested = false;
  bool with_tail = false;
  bool same_name_tail = false;
  SECTION("a whole head is split into bounded reads") {}
  SECTION("an explicit layout refers to the same head twice") { manifested = true; }
  SECTION("a manifest tail retains native location resolution") { manifested = with_tail = true; }
  SECTION("a same-name tail in another namespace remains a tail") {
    manifested = with_tail = same_name_tail = true;
  }

  fixture f;
  auto session = f.session("", true);
  auto& retained = *effect.context->get_state(rgw_obj {f.bucket.bucket, rgw_obj_key {"key"}});
  f.bucket.bucket.explicit_placement.data_pool = rgw_pool {"wrong-pool", "wrong-namespace"};
  const auto chunk = uint64_t {f.context._conf->rgw_get_obj_max_req_size};
  retained.state.size = chunk + 1;
  if (manifested) {
    std::map<uint64_t, RGWObjManifestPart> parts;
    parts[0].loc = retained.state.obj;
    parts[0].size = chunk;
    parts[chunk].loc = retained.state.obj;
    if (with_tail) {
      parts[chunk].loc.key.name = same_name_tail ? "key" : "tail";
      parts[chunk].loc.key.ns = same_name_tail ? "shadow" : "";
    }
    parts[chunk].size = 1;
    retained.manifest.emplace();
    retained.manifest->set_explicit(chunk + 1, parts);
    retained.manifest->set_head(f.bucket.placement_rule, retained.state.obj, chunk);
  }

  read_effect reads;
  active_read = &reads;
  const auto restore_read = make_scope_guard([] { active_read = nullptr; });
  struct consumer final : RGWGetDataCB {
    int handle_data(buffer::list&, off_t, off_t) override { return 0; }
  } consume;
  REQUIRE(0 == session.iterate(f.dpp, {0, chunk + 1}, consume, null_yield));
  REQUIRE(2 == reads.sources.size());
  CHECK(1 == effect.physical_opens);
  CHECK(0 == reads.raw_resolutions);
  CHECK((with_tail ? 1u : 0u) == reads.location_resolutions);
  CHECK("recorded-pool" == reads.sources.front().pool.name);
  CHECK(effect.physical_namespace == reads.sources.front().pool.ns);
  CHECK(reads.head_flags.front());
  CHECK(reads.bound_heads.front());
  CHECK(!with_tail == reads.head_flags.back());
  CHECK(!with_tail == reads.bound_heads.back());
}

TEST_CASE("A selected native head cannot inherit another physical head's catalog witness",
          "[salad][object-session][read-geometry]")
{
  fixture f;
  effect = {};
  f.rados.set_context(&f.context);
  f.bucket.bucket = rgw_bucket {"tenant", "tag-bucket", "instance"};
  auto state = std::make_unique<integration::detail::rados_object_read_state>(
    f.rados, f.bucket, rgw_obj_key {"key"}, false, true,
    std::chrono::steady_clock::time_point::max());
  state->asserted_pool = rgw::salad::operation::metadata_source_pool {
    .id = 7, .name = "recorded-pool", .ns = effect.physical_namespace
  };
  state->asserted_epoch = 7;
  effect.physical_client = f.rados.get_rados_handle();
  auto selected = state->requested;
  SECTION("same name in another namespace") { selected.key.ns = "multipart"; }
  SECTION("another bucket marker") { selected.bucket.marker = "other-marker"; }
  SECTION("extra-data head") { selected.in_extra_data = true; }
  SECTION("another explicit head pool") {
    selected.bucket.explicit_placement.data_pool = rgw_pool {"other", "other-ns"};
  }
  state->selected = selected;
  state->context.set_atomic(selected, true);
  auto& retained = *state->context.get_state(selected);
  retained.state.obj = selected;
  retained.state.exists = true;
  retained.state.epoch = 7;
  retained.state.size = 1;
  state->selected_state = retained;
  auto session = integration::detail::rados_object_session_factory::bind(std::move(state));
  read_effect reads;
  active_read = &reads;
  const auto restore_read = make_scope_guard([] { active_read = nullptr; });
  struct consumer final : RGWGetDataCB {
    int handle_data(buffer::list&, off_t, off_t) override { return 0; }
  } consume;
  REQUIRE(0 == session.iterate(f.dpp, {0, 1}, consume, null_yield));
  REQUIRE(1 == reads.sources.size());
  CHECK_FALSE(reads.bound_heads.front());
  CHECK(0 == effect.physical_opens);
  CHECK(1 == reads.raw_resolutions);
}

TEST_CASE("Borrowed head identity preserves namespace, placement and physical key aliases",
          "[salad][object-session][read-geometry]")
{
  rgw_bucket bucket {"tenant", "bucket", "instance"};
  bucket.marker = "marker";
  const rgw_obj head {bucket, rgw_obj_key {"key"}};
  const rgw_placement_rule rule {"placement", "STANDARD"};
  rgw_obj source = head;
  bool expected = false;
  bool other_class = false;
  SECTION("the selected head") { expected = true; }
  SECTION("the null physical version is the unversioned head") {
    source.key.instance = "null";
    expected = true;
  }
  SECTION("another object namespace") { source.key.ns = "shadow"; }
  SECTION("another object version") { source.key.instance = "version"; }
  SECTION("another bucket marker") { source.bucket.marker = "other"; }
  SECTION("an extra-data source") { source.in_extra_data = true; }
  SECTION("an explicit pool override") {
    source.bucket.explicit_placement.data_pool = rgw_pool {"other", "ns"};
  }
  SECTION("another storage class") { other_class = true; }
  rgw_obj_select selected {source};
  selected.set_placement_rule(other_class ? rgw_placement_rule {"placement", "COLD"} : rule);
  CHECK(expected == selected.refers_to(head, rule));
}

TEST_CASE("Native capture observes head placement independently of tail classes",
          "[salad][object-session][placement]")
{
  RGWBucketInfo bucket;
  bucket.placement_rule = rgw_placement_rule {"placement", "STANDARD"};
  RGWZoneParams zone;
  auto& placement = zone.placement_pools["placement"];
  placement.index_pool = rgw_pool {"index", "index-ns"};
  const rgw_pool head {"data", "head-ns"};
  placement.storage_classes.set_storage_class("STANDARD", &head, nullptr);
  const rgw_pool tail {"data", "tail-ns"};
  placement.storage_classes.set_storage_class("COLD", &tail, nullptr);
  const auto view = rgw::salad::rados::placement_for(bucket, zone);
  REQUIRE(view);
  CHECK(&view->index == &placement.index_pool);
  CHECK(&view->head == &placement.get_data_pool("STANDARD"));
  CHECK("head-ns" == view->head.ns);
  CHECK("tail-ns" == placement.get_data_pool("COLD").ns);

  bucket.bucket.explicit_placement.data_pool = rgw_pool {"explicit", "head"};
  bucket.bucket.explicit_placement.index_pool = rgw_pool {"explicit-index", "index"};
  bucket.placement_rule.name = "missing";
  const auto explicit_view = rgw::salad::rados::placement_for(bucket, zone);
  REQUIRE(explicit_view);
  CHECK(&explicit_view->head == &bucket.bucket.explicit_placement.data_pool);
  CHECK(&explicit_view->index == &bucket.bucket.explicit_placement.index_pool);
}

TEST_CASE("Both physical version mismatch directions become explicit S3 conflicts",
          "[salad][object-session][read-errors]")
{
  for (const auto error : {-ENOENT, -ERANGE, -EOVERFLOW}) {
    const auto stale = integration::detail::asserted_operation_error(error);
    CHECK(-ESTALE == stale);
    const auto conflict = rgw::salad::attachment::s3::object_read_error(stale);
    CHECK(-ERR_OPERATION_ABORTED == conflict);
    rgw_err response;
    set_req_state_err(response, conflict, 0);
    CHECK(409 == response.http_ret);
    CHECK("OperationAborted" == response.err_code);
  }
  for (const auto error : {-ECANCELED, -EIO, -ETIMEDOUT, -ENODATA}) {
    CHECK(error == integration::detail::asserted_operation_error(error));
    CHECK(error == rgw::salad::attachment::s3::object_read_error(error));
  }
}

TEST_CASE("Native byte geometry preserves chunk positions and drains exceptional exits",
          "[salad][read-geometry]")
{
  std::optional<uint64_t> invalid_backing_offset;
  bool zero_chunk = false;
  bool throw_on_second = false;
  SECTION("a bounded head remains in the same logical and physical coordinates") {}
  SECTION("a later callback throws after an earlier submission") { throw_on_second = true; }
  SECTION("a later backing extent overflows after an earlier submission") {
    invalid_backing_offset = std::numeric_limits<uint64_t>::max();
  }
  SECTION("a backing coordinate exceeds the native signed callback") {
    invalid_backing_offset = static_cast<uint64_t>(std::numeric_limits<off_t>::max()) + 1;
  }
  SECTION("a zero configured chunk is rejected") { zero_chunk = true; }

  fixture f;
  auto session = f.session("");
  auto& retained = *effect.context->get_state(rgw_obj {f.bucket.bucket, rgw_obj_key {"key"}});
  const auto chunk = uint64_t {f.context._conf->rgw_get_obj_max_req_size};
  retained.state.size = chunk + 1;
  if (invalid_backing_offset) {
    std::map<uint64_t, RGWObjManifestPart> parts;
    parts[0].loc = retained.state.obj;
    parts[0].size = chunk;
    parts[chunk].loc = retained.state.obj;
    parts[chunk].loc_ofs = *invalid_backing_offset;
    parts[chunk].size = 1;
    retained.manifest.emplace();
    retained.manifest->set_explicit(chunk + 1, parts);
    retained.manifest->set_head(f.bucket.placement_rule, retained.state.obj, chunk);
  }

  if (zero_chunk) {
    REQUIRE(0 == f.context._conf.set_val("rgw_get_obj_max_req_size", "0"));
    f.context._conf.apply_changes(nullptr);
  }

  read_effect reads;
  reads.throw_on_second = throw_on_second;
  active_read = &reads;
  const auto restore_read = make_scope_guard([] { active_read = nullptr; });
  struct consumer final : RGWGetDataCB {
    int handle_data(buffer::list&, off_t, off_t) override { return 0; }
  } consume;
  const auto result = session.iterate(f.dpp, {0, chunk + 1}, consume, null_yield);

  if (zero_chunk) {
    CHECK(-EINVAL == result);
    CHECK(reads.submitted.empty());
    CHECK(0 == reads.cancelled);
    CHECK(0 == reads.outstanding);
    return;
  }
  CHECK((throw_on_second || invalid_backing_offset ? -EIO : 0) == result);
  REQUIRE((invalid_backing_offset ? 1u : 2u) == reads.submitted.size());
  CHECK((datum::byte_mapping {{0, chunk}, 0}) == reads.submitted.front());
  if (!invalid_backing_offset) {
    CHECK((datum::byte_mapping {{chunk, 1}, chunk}) == reads.submitted.back());
  }
  CHECK((throw_on_second || invalid_backing_offset ? 1u : 0u) == reads.cancelled);
  CHECK(0 == reads.outstanding);
}

TEST_CASE("Torrent integer fields retain configured size width", "[salad][torrent][wire]")
{
  bufferlist encoded;
  bencode(uint64_t {5} << 30, encoded);
  CHECK("i5368709120e" == encoded.to_str());
  encoded.clear();
  bencode("length", std::numeric_limits<uint64_t>::max(), encoded);
  CHECK("6:lengthi18446744073709551615e" == encoded.to_str());
}

TEST_CASE("Torrent output validates native stored fragments", "[salad][torrent][wire]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  const std::string prefix = "13:creation datei42e4:infod6:lengthi3e4:name1:k12:piece lengthi4e6:pieces";
  bufferlist info;
  bufferlist output;
  SECTION("current fragment") {
    info.append(prefix + "20:" + std::string(20, 'h') + "e");
    REQUIRE(0 == rgw_encode_torrent_file(&dpp, std::move(info), output));
    CHECK(output.to_str().ends_with(std::string(20, 'h') + "ee"));
  }
  SECTION("legacy fragment already closes the dictionary") {
    info.append(prefix + "20:" + std::string(20, 'h') + "ee");
    REQUIRE(0 == rgw_encode_torrent_file(&dpp, std::move(info), output));
    CHECK(output.to_str().ends_with(std::string(20, 'h') + "ee"));
  }
  SECTION("historical piece-count prefix is repaired in the response") {
    info.append(prefix + "1:" + std::string(20, 'h') + "e");
    REQUIRE(0 == rgw_encode_torrent_file(&dpp, std::move(info), output));
    CHECK(output.to_str().ends_with("6:pieces20:" + std::string(20, 'h') + "ee"));
  }
  SECTION("unknown hash-length mismatch is malformed") {
    info.append(prefix + "2:" + std::string(20, 'h') + "e");
    CHECK(-EIO == rgw_encode_torrent_file(&dpp, std::move(info), output));
    CHECK(output.length() == 0);
  }
  SECTION("truncated hashes") {
    info.append(prefix + "20:" + std::string(19, 'h') + "e");
    CHECK(-EIO == rgw_encode_torrent_file(&dpp, std::move(info), output));
    CHECK(output.length() == 0);
  }
}

extern "C" int SALAD_RESTORE_ADMISSION_REAL(
  const DoutPrefixProvider *, RGWRados&, RGWBucketInfo&, restore::RestoreEntry&, optional_yield);
extern "C" int SALAD_RESTORE_ADMISSION_WRAPPER(
  const DoutPrefixProvider *dpp, RGWRados& rados, RGWBucketInfo& bucket,
  restore::RestoreEntry& entry, const optional_yield y)
{
  if (!admission_effect) {
    return SALAD_RESTORE_ADMISSION_REAL(dpp, rados, bucket, entry, y);
  }
  auto& effect = *admission_effect;
  ++effect.admission_calls;
  effect.events.emplace_back("admit");
  REQUIRE(1 == effect.queued.size());
  CHECK(effect.queued.front().intent->attempt == entry.intent->attempt);
  CHECK(restore::RGWRestoreStatus::None == entry.status);
  return effect.admission_error;
}

TEST_CASE("Durable Restore enqueues original intent before admitting its source",
          "[salad][restore][intent][enqueue]")
{
  restore_fixture f;
  RGWRados native;
  native.set_context(&f.context);
  REQUIRE(0 == f.context._conf.set_val("rgw_restore_durable_admission", "true"));
  f.context._conf.apply_changes(nullptr);
  REQUIRE(0 == f.service.initialize(&f.context, &f.driver, &native));
  CHECK((std::vector<std::string> {"restore.0", "restore.intent.v2.0", "restore.intent.v3.0",
                                  "restore.intent.v4.0"}) == f.effect.queues);
  REQUIRE(f.service.durable_admission_enabled());
  admission_effect = &f.effect;
  const auto reset = make_scope_guard([] { admission_effect = nullptr; });
  int expected = 0;
  bool enqueued = true;
  bool admitted = true;
  bool throws = false;
  SECTION("success") {}
  SECTION("append not acknowledged") { expected = f.effect.enqueue_error = -EIO; admitted = false; }
  SECTION("append committed but acknowledgement lost") {
    expected = f.effect.enqueue_error = -ETIMEDOUT;
    f.effect.commit_on_error = true;
    admitted = false;
  }
  SECTION("append throws after committing") {
    f.effect.throw_enqueue = f.effect.commit_on_error = true;
    throws = true;
    admitted = false;
  }
  SECTION("admission reply lost") { expected = f.effect.admission_error = -ETIMEDOUT; }
  SECTION("admission generation race") { expected = f.effect.admission_error = -ECANCELED; }
  SECTION("v1 still draining") {
    f.effect.v1_busy = true;
    expected = -EAGAIN;
    enqueued = admitted = false;
  }
  SECTION("v2 still draining") {
    f.effect.v2_busy = true;
    expected = -EAGAIN;
    enqueued = admitted = false;
  }
  SECTION("v3 still draining") {
    f.effect.v3_busy = true;
    expected = -EAGAIN;
    enqueued = admitted = false;
  }
  SECTION("v1 drain lookup failed") {
    expected = f.effect.list_error = -EACCES;
    enqueued = admitted = false;
  }
  RGWBucketInfo bucket;
  bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
  sal::Attrs attrs;
  attrs[RGW_ATTR_ID_TAG].append("original-source");
  RGWZoneGroupPlacementTier policy;
  policy.tier_type = "cloud-s3";
  policy.storage_class = "ORIGINAL";
  policy.t.s3.endpoint = "http://original-source.invalid";
  RGWZoneGroup zonegroup;
  zonegroup.set_id("original-zonegroup");
  zonegroup.set_name("original-name");
  auto intent = restore::make_restore_intent(
    f.context, zonegroup, bucket, rgw_obj_key {"key", "selected-version"}, attrs, policy);
  REQUIRE(intent);
  intent->completion_head = rgw_raw_obj {rgw_pool {"fixture-data"}, "fixture-head"};
  intent->source_epoch = 17;
  const auto attempt = intent->attempt;
  restore::RestoreEntry entry {
    .bucket = bucket.bucket,
    .obj_key = rgw_obj_key {"key", "selected-version"},
    .days = uint64_t {1} << 40,
    .zone_id = "original-zone",
    .intent = std::move(*intent)
  };
  policy.t.s3.endpoint = "http://changed-source.invalid";
  attrs[RGW_ATTR_ID_TAG].clear();
  attrs[RGW_ATTR_ID_TAG].append("changed-source");
  if (throws) {
    CHECK_THROWS_AS(f.service.restore_obj_from_cloud(std::move(entry), bucket, f.dpp, null_yield),
                    std::runtime_error);
  }
  if (!throws) {
    CHECK(expected == f.service.restore_obj_from_cloud(std::move(entry), bucket, f.dpp, null_yield));
  }
  CHECK(0 == f.effect.status_calls);
  CHECK(unsigned(enqueued) == f.effect.enqueue_calls);
  CHECK(unsigned(admitted) == f.effect.admission_calls);
  if (admitted) {
    CHECK((std::vector<std::string> {"enqueue", "admit"}) == f.effect.events);
  }
  if (!admitted && enqueued) {
    CHECK((std::vector<std::string> {"enqueue"}) == f.effect.events);
  }
  if (!f.effect.queued.empty()) {
    const auto& original = f.effect.queued.front();
    CHECK(attempt == original.intent->attempt);
    CHECK("original-source" == original.intent->source_tag.to_str());
    CHECK("http://original-source.invalid" == original.intent->tier.t.s3.endpoint);
    CHECK(std::optional<uint64_t> {uint64_t {1} << 40} == original.days);
    CHECK("original-zone" == original.zone_id);
    CHECK("selected-version" == original.obj_key.instance);
    CHECK(restore::RGWRestoreStatus::None == original.status);
  }
}


extern "C" int SALAD_RESTORE_ADMISSION_MUTATE_REAL(
  RGWRados *, const DoutPrefixProvider *, RGWObjectCtx *, RGWBucketInfo&, const rgw_obj&,
  sal::Attrs&, sal::Attrs *, optional_yield, bool, ceph::real_time, std::string_view);
extern "C" int SALAD_RESTORE_ADMISSION_MUTATE_WRAPPER(
  RGWRados *rados, const DoutPrefixProvider *dpp, RGWObjectCtx *context, RGWBucketInfo& bucket,
  const rgw_obj& object, sal::Attrs& attrs, sal::Attrs *removed, const optional_yield y,
  const bool log_op, const ceph::real_time mtime, const std::string_view tag)
{
  if (!native_admission.active) {
    return SALAD_RESTORE_ADMISSION_MUTATE_REAL(
      rados, dpp, context, bucket, object, attrs, removed, y, log_op, mtime, tag);
  }
  ++native_admission.writes;
  CHECK_FALSE(log_op);
  CHECK_FALSE(removed);
  CHECK(ceph::real_clock::zero() == mtime);
  auto& observed = context->get_state(object)->state;
  CHECK(observed.is_atomic);
  CHECK(native_admission.attrs == observed.attrset);
  CHECK(native_admission.attrs.at(RGW_ATTR_ID_TAG) == observed.obj_tag);
  REQUIRE(1 == attrs.size());
  CHECK(restore::RGWRestoreStatus::RestoreAlreadyInProgress == *restore::read_restore_status(attrs));
  bufferlist written_tag;
  written_tag.append(tag.data(), tag.size());
  written_tag.append('\0');
  CHECK(restore::restore_attempt_tag_matches(
    native_admission.attempt, restore::RGWRestoreStatus::RestoreAlreadyInProgress, written_tag));
  native_admission.operation_tags.emplace_back(tag);
  if (native_admission.write_error) {
    if (native_admission.after_error) {
      native_admission.attrs = *native_admission.after_error;
    }
    return native_admission.write_error;
  }
  native_admission.attrs.insert_or_assign(RGW_ATTR_ID_TAG, written_tag);
  native_admission.attrs.insert_or_assign(RGW_ATTR_RESTORE_STATUS, attrs.at(RGW_ATTR_RESTORE_STATUS));
  observed.attrset = native_admission.attrs;
  observed.obj_tag = written_tag;
  return 0;
}

TEST_CASE("Native Restore admission observes a winning attempt without replaying a mutation",
        "[salad][restore][intent][native][race]")
{
  const auto version = GENERATE("", "null", "selected-version");
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  rados.set_context(&context);
  RGWBucketInfo bucket;
  bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
  RGWZoneGroup zonegroup;
  zonegroup.set_id("zonegroup");
  RGWZoneGroupPlacementTier policy;
  policy.tier_type = "cloud-s3";
  policy.storage_class = "CLOUD";
  sal::Attrs original;
  original[RGW_ATTR_ID_TAG].append("original-source");
  auto intent = restore::make_restore_intent(
    context, zonegroup, bucket, rgw_obj_key {"key", version}, original, policy);
  REQUIRE(intent.has_value());
  restore::RestoreEntry entry {
    .bucket = bucket.bucket, .obj_key = rgw_obj_key {"key", version}, .intent = *intent
  };
  native_admission = {.active = true, .instance = std::string_view {version} == "null" ? "" : version,
                      .attempt = intent->attempt, .attrs = original};
  const auto reset = make_scope_guard([] { native_admission = {}; });
  int expected = 0;
  unsigned reads = 1;
  unsigned writes = 1;
  bool distinct_operations = false;
  auto winner = restore::RGWRestoreStatus::RestoreAlreadyInProgress;
  SECTION("first admission") {}
  SECTION("duplicate source observations choose distinct index-operation tags") {
    distinct_operations = true;
  }
  SECTION("duplicate already Pending") { writes = 0; }
  SECTION("duplicate already published") { writes = 0; winner = restore::RGWRestoreStatus::CloudRestored; }
  SECTION("worker wins admission") { native_admission.write_error = -ECANCELED; reads = 2; }
  SECTION("worker publishes before race observation") {
    native_admission.write_error = -ECANCELED; reads = 2; winner = restore::RGWRestoreStatus::CloudRestored;
  }
  SECTION("unknown admission reply") { expected = native_admission.write_error = -ETIMEDOUT; }
  SECTION("matching physical source version") {
    entry.intent->completion_head = rgw_raw_obj {rgw_pool {"fixture"}, "head"};
    entry.intent->source_epoch = 17;
  }
  SECTION("stale physical source version with the same source tag") {
    entry.intent->completion_head = rgw_raw_obj {rgw_pool {"fixture"}, "head"};
    entry.intent->source_epoch = 16;
    expected = -ECANCELED;
    reads = 2;
    writes = 0;
  }
  SECTION("a different attempt wins") { expected = native_admission.write_error = -ECANCELED; reads = 2; }
  sal::Attrs committed = original;
  ceph::encode(winner, committed[RGW_ATTR_RESTORE_STATUS]);
  committed[RGW_ATTR_ID_TAG].clear();
  committed[RGW_ATTR_ID_TAG].append(intent->attempt +
    (winner == restore::RGWRestoreStatus::CloudRestored ? ".restored." : ".pending.") + std::string(32, 'w'));
  committed[RGW_ATTR_ID_TAG].append('\0');
  if (expected == -ECANCELED) {
    committed[RGW_ATTR_ID_TAG].clear();
    committed[RGW_ATTR_ID_TAG].append("another-attempt");
  }
  if (writes == 0 && !entry.intent->source_epoch) {
    native_admission.attrs = committed;
  }
  if (native_admission.write_error) {
    native_admission.after_error = committed;
  }
  CHECK(expected == restore::admit_restore_entry(&dpp, rados, bucket, entry, null_yield));
  CHECK(reads == native_admission.reads);
  CHECK(writes == native_admission.writes);
  if (expected == 0) {
    CHECK(winner == entry.status);
  }
  if (distinct_operations) {
    native_admission.attrs = original;
    entry.status = restore::RGWRestoreStatus::None;
    CHECK(0 == restore::admit_restore_entry(&dpp, rados, bucket, entry, null_yield));
    REQUIRE(2 == native_admission.operation_tags.size());
    CHECK(native_admission.operation_tags[0] != native_admission.operation_tags[1]);
  }
  if (expected == -ETIMEDOUT) {
    // The queue still contains the original request; the next observation can resume it.
    CHECK(0 == restore::admit_restore_entry(&dpp, rados, bucket, entry, null_yield));
    CHECK(1 == native_admission.writes);
    CHECK(restore::RGWRestoreStatus::RestoreAlreadyInProgress == entry.status);
  }
}

// This worker fixture supplies in-memory queues, without a native Restore pool.
// Reclamation has separate owned-cluster coverage; retain the real queue loop here.
extern "C" int SALAD_RESTORE_REAPER_WRAPPER(
  const DoutPrefixProvider&, RGWRados&, std::string&, optional_yield)
{
  return 0;
}


TEST_CASE("Restore worker services durable intent despite a failing or locked v1 shard",
          "[salad][restore][intent][worker]")
{
  restore_fixture f;
  RGWRados native;
  native.set_context(&f.context);
  REQUIRE(0 == f.context._conf.set_val("rgw_restore_durable_admission", "true"));
  REQUIRE(0 == f.context._conf.set_val("rgw_restore_max_objs", "1"));
  REQUIRE(0 == f.context._conf.set_val("rgw_restore_processor_period", "1"));
  f.context._conf.apply_changes(nullptr);
  SECTION("v1 read fails") { f.effect.list_error = -EIO; }
  SECTION("v1 shard is locked") { f.effect.lock_error = -EBUSY; }
  REQUIRE(0 == f.service.initialize(&f.context, &f.driver, &native));
  f.service.start_processor();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5};
  while (f.effect.completion_lists.load() == 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds {1});
  }
  f.service.stop_processor();
  CHECK(f.effect.intent_lists.load() > 0);
  CHECK(f.effect.completion_lists.load() > 0);
  if (f.effect.lock_error) {
    CHECK(0 == f.effect.v1_lists.load());
  }
  if (!f.effect.lock_error) {
    CHECK(f.effect.v1_lists.load() > 0);
  }
}

TEST_CASE("Requested tags expose both values and keys to real IAM conditions",
          "[rgw][salad][tags][policy]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state request {&context, process, &environment, 0};
  const std::string tenant;
  const rgw::IAM::Policy policy {&context, &tenant,
    R"({"Statement":[{"Effect":"Deny","Action":"s3:PutObjectTagging","Resource":"*","Condition":{"StringEquals":{"s3:RequestObjectTag/color":"red"}}},{"Effect":"Deny","Action":"s3:PutObjectTagging","Resource":"*","Condition":{"ForAnyValue:StringEquals":{"s3:RequestObjectTagKeys":["forbidden"]}}}]})",
    false};
  for (const auto& [name, value, denied] : std::array {
      std::tuple {"color", "green", false}, std::tuple {"color", "red", true},
      std::tuple {"forbidden", "yes", true}}) {
    request.env.clear();
    ceph::buffer::list body;
    body.append(fmt::format("<Tagging><TagSet><Tag><Key>{}</Key><Value>{}</Value></Tag></TagSet></Tagging>",
      name, value));
    RGWObjTags tags;
    REQUIRE(0 == ceph::salad::domain::rgw::parse_tagging_request(body, tags));
    ceph::salad::domain::rgw::add_request_tags(request, tags);
    const rgw::ARN resource {rgw_obj {rgw_bucket {"", "bucket", "instance"}, rgw_obj_key {"object"}}};
    boost::optional<rgw::auth::Principal> principal;
    CHECK((denied ? rgw::IAM::Effect::Deny : rgw::IAM::Effect::Pass) ==
      policy.eval(request.env, boost::none, rgw::IAM::s3PutObjectTagging, resource, principal));
  }
}

TEST_CASE("Content MD5 validation rejects mismatched and malformed control digests",
          "[rgw][salad][checksum]")
{
  const std::array<unsigned char, 16> digest {};
  CHECK(0 == ceph::salad::domain::rgw::verify_content_md5(digest, "AAAAAAAAAAAAAAAAAAAAAA=="));
  CHECK(-ERR_BAD_DIGEST == ceph::salad::domain::rgw::verify_content_md5(
    digest, "kAFQmDzST7DWlj99KOF/cg=="));
  CHECK(-ERR_INVALID_DIGEST == ceph::salad::domain::rgw::verify_content_md5(digest, "bad"));

  ceph::buffer::ptr first {ceph::buffer::create(1)};
  first.copy_in(0, 1, "a");
  ceph::buffer::ptr second {ceph::buffer::create(2)};
  second.copy_in(0, 2, "bc");
  ceph::buffer::list body;
  body.append(first);
  body.append(second);
  REQUIRE(2 == body.get_num_buffers());
  CHECK(0 == ceph::salad::domain::rgw::verify_content_md5(body, "kAFQmDzST7DWlj99KOF/cg=="));
  CHECK(-ERR_BAD_DIGEST == ceph::salad::domain::rgw::verify_content_md5(
    body, "AAAAAAAAAAAAAAAAAAAAAA=="));
  CHECK(-ERR_INVALID_DIGEST == ceph::salad::domain::rgw::verify_content_md5(body, "bad"));
}

TEST_CASE("Conditional read authorization restores enclosing tag facts on decode failure",
          "[rgw][salad][policy][conditional]")
{
  namespace policy = ceph::salad::domain::rgw;
  STATIC_REQUIRE_FALSE(policy::specific_entity_tag(nullptr));
  STATIC_REQUIRE_FALSE(policy::specific_entity_tag("*"));
  STATIC_REQUIRE(policy::specific_entity_tag("\"etag\""));
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state request {&context, process, &environment, 0};
  const std::string tenant;
  request.iam_policy.emplace(&context, &tenant,
    R"({"Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*","Condition":{"StringEquals":{"s3:ExistingObjectTag/lock":"yes"}}}]})",
    false);
  request.env.emplace("s3:ResourceTag/project", "bucket");
  request.env.emplace("s3:ExistingObjectTag/lock", "enclosing");
  request.env.emplace("s3:RequestObjectTag/color", "green");
  const auto original = request.env;
  rgw::sal::Attrs attrs;
  attrs.emplace(RGW_ATTR_TAGS, ceph::buffer::list {});
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  const rgw_obj object {rgw_bucket {"", "bucket", "instance"}, rgw_obj_key {"object"}};
  const RGWAccessControlPolicy acl;
  CHECK(-EIO == policy::authorize_object_read(dpp, request, object, attrs, acl));
  CHECK(original == request.env);
  CHECK(request.tagset.get_tags().empty());
}
