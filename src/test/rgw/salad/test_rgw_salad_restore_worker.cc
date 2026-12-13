// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_restore_types.h"
#include "rgw_multipart_layout.h"
#include "salad/attachment/rados/rgw_object_read_internal.h"
#include "salad/integration/rados_object_metadata.h"
#include "salad/include/operation/multipart.h"
#include "driver/rados/rgw_restore_rados.h"
#include "driver/rados/rgw_notify.h"
#include "driver/rados/rgw_rados.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "driver/rados/rgw_object_expirer_core.h"
#include "cls/timeindex/cls_timeindex_types.h"
#include "rgw_zone.h"
#include "common/ceph_context.h"
#include "rgw_restore.h"
#include "rgw_sal_filter.h"
#include "include/scope_guard.h"

#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

namespace restore = rgw::restore;
namespace sal = rgw::sal;

struct worker_state final {
  sal::Attrs attrs;
  int error = -EIO;
  int object_error = 0;
  bool published = false;
  unsigned fetches = 0;
  unsigned status_writes = 0;
  unsigned notifications = 0;

  worker_state()
  {
    status(rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress);
  }

  void status(const rgw::restore::RGWRestoreStatus value)
  {
    bufferlist encoded;
    encode(value, encoded);
    attrs.insert_or_assign(RGW_ATTR_RESTORE_STATUS, std::move(encoded));
  }

  auto status() const
  {
    auto input = attrs.at(RGW_ATTR_RESTORE_STATUS).cbegin();
    rgw::restore::RGWRestoreStatus result;
    decode(result, input);
    return result;
  }
};

struct worker_tier final : sal::FilterPlacementTier {
  worker_tier() : sal::FilterPlacementTier(nullptr) {}

  bool is_tier_type_s3() override { return true; }
};

struct worker_zonegroup final : sal::FilterZoneGroup {
  worker_zonegroup() : sal::FilterZoneGroup(nullptr) {}

  int get_placement_tier(const rgw_placement_rule&,
                         std::unique_ptr<sal::PlacementTier> *tier) override
  {
    *tier = std::make_unique<worker_tier>();
    return 0;
  }
};

struct worker_zone final : sal::Zone {
  worker_zonegroup group;

  sal::ZoneGroup& get_zonegroup() override { return group; }

  std::unique_ptr<sal::Zone> clone() override
  { throw std::logic_error {"unexpected zone clone"}; }
  const std::string& get_id() override
  { throw std::logic_error {"unexpected zone identity"}; }
  const std::string& get_name() const override
  { throw std::logic_error {"unexpected zone name"}; }
  bool is_writeable() override
  { throw std::logic_error {"unexpected zone write capability"}; }
  bool get_redirect_endpoint(std::string *) override
  { throw std::logic_error {"unexpected zone redirect"}; }
  const std::string& get_current_period_id() override
  { throw std::logic_error {"unexpected zone period"}; }
  const RGWAccessKey& get_system_key() override
  { throw std::logic_error {"unexpected zone key"}; }
  const std::string& get_realm_name() override
  { throw std::logic_error {"unexpected realm name"}; }
  const std::string& get_realm_id() override
  { throw std::logic_error {"unexpected realm identity"}; }
  const std::string_view get_tier_type() override
  { throw std::logic_error {"unexpected zone tier"}; }
  RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override
  { throw std::logic_error {"unexpected sync policy"}; }
};

struct worker_object final : sal::FilterObject {
  worker_state& state;
  rgw_obj_key key;

  worker_object(worker_state& state, const rgw_obj_key& key)
    : sal::FilterObject(nullptr), state(state), key(key)
  {}

  rgw_obj_key& get_key() override { return key; }
  sal::Attrs& get_attrs() override { return state.attrs; }
  int load_obj_state(const DoutPrefixProvider *, optional_yield, bool) override
  {
    return state.object_error;
  }
  void set_atomic(bool) override {}

  int restore_obj_from_cloud(sal::Bucket *, sal::PlacementTier *, CephContext *,
                             std::optional<uint64_t>, bool& in_progress, uint64_t& size,
                             const DoutPrefixProvider *, optional_yield) override
  {
    ++state.fetches;
    in_progress = false;
    size = 71;
    if (state.published || state.error == 0) {
      state.status(rgw::restore::RGWRestoreStatus::CloudRestored);
    }
    return state.error;
  }

  int modify_obj_attrs(const char *name, bufferlist& value, optional_yield,
                       const DoutPrefixProvider *, uint32_t) override
  {
    ++state.status_writes;
    state.attrs[name] = value;
    return 0;
  }
};

struct worker_bucket final : sal::FilterBucket {
  worker_state& state;
  rgw_placement_rule placement {"default", "GLACIER"};
  std::string tenant;

  explicit worker_bucket(worker_state& state) : sal::FilterBucket(nullptr), state(state) {}

  std::unique_ptr<sal::Object> get_object(const rgw_obj_key& key) override
  {
    return std::make_unique<worker_object>(state, key);
  }
  rgw_placement_rule& get_placement_rule() override { return placement; }
  const std::string& get_tenant() const override { return tenant; }
};

struct worker_queue final : sal::FilterRestore {
  worker_queue() : sal::FilterRestore(nullptr) {}

  int initialize(const DoutPrefixProvider *, optional_yield, int,
                  std::vector<std::string>&) override
  {
    return 0;
  }
};

struct worker_driver final : sal::FilterDriver {
  worker_state& state;
  worker_zone zone;

  explicit worker_driver(worker_state& state) : sal::FilterDriver(nullptr), state(state) {}

  std::unique_ptr<sal::Restore> get_restore() override
  {
    return std::make_unique<worker_queue>();
  }
  sal::Zone *get_zone() override { return &zone; }
  int load_bucket(const DoutPrefixProvider *, const rgw_bucket&,
                  std::unique_ptr<sal::Bucket> *bucket, optional_yield) override
  {
    *bucket = std::make_unique<worker_bucket>(state);
    return 0;
  }
  std::unique_ptr<sal::Notification> get_notification(
      const DoutPrefixProvider *, sal::Object *, sal::Object *,
      const rgw::notify::EventTypeList&, sal::Bucket *, std::string&, std::string&,
      std::string&, optional_yield) override
  {
    ++state.notifications;
    return {};
  }
};

struct worker_fixture final {
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  worker_state state;
  worker_driver driver {state};
  restore::Restore service;
  restore::RestoreEntry entry {
    .bucket = rgw_bucket {"tenant", "restore-bucket", "instance"},
    .obj_key = rgw_obj_key {"object"}
  };
};

} // anonymous namespace

TEST_CASE("Restore backend errors preserve pending or published head state",
          "[salad][restore][worker][recovery]")
{
  bool published = false;
  SECTION("before head publication") {}
  SECTION("after head publication") { published = true; }

  for (const int error : {-EIO, -ETIMEDOUT, -ECANCELED, -ENOENT}) {
    worker_fixture f;
    f.state.error = error;
    f.state.published = published;
    REQUIRE(0 == f.service.initialize(&f.context, &f.driver));

    const int expected = error == -ENOENT ? -EIO : error;
    CHECK(expected == f.service.process_restore_entry(f.entry, null_yield));
    CHECK(1 == f.state.fetches);
    CHECK(0 == f.state.status_writes);
    CHECK(0 == f.state.notifications);
    CHECK(rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress == f.entry.status);
    CHECK((published ? rgw::restore::RGWRestoreStatus::CloudRestored
                     : rgw::restore::RGWRestoreStatus::RestoreAlreadyInProgress) == f.state.status());
  }
}

TEST_CASE("Restore worker retries a backend error using the retained pending state",
          "[salad][restore][worker][recovery]")
{
  worker_fixture f;
  REQUIRE(0 == f.service.initialize(&f.context, &f.driver));
  REQUIRE(-EIO == f.service.process_restore_entry(f.entry, null_yield));

  f.state.error = 0;
  CHECK(0 == f.service.process_restore_entry(f.entry, null_yield));
  CHECK(2 == f.state.fetches);
  CHECK(0 == f.state.status_writes);
  CHECK(rgw::restore::RGWRestoreStatus::CloudRestored == f.state.status());
  CHECK(rgw::restore::RGWRestoreStatus::CloudRestored == f.entry.status);
  CHECK(1 == f.state.notifications);
}

TEST_CASE("Restore worker can discard a missing local object",
          "[salad][restore][worker][recovery]")
{
  worker_fixture f;
  f.state.object_error = -ENOENT;
  REQUIRE(0 == f.service.initialize(&f.context, &f.driver));
  CHECK(-ENOENT == f.service.process_restore_entry(f.entry, null_yield));
  CHECK(0 == f.state.fetches);
  CHECK(0 == f.state.status_writes);
  CHECK(0 == f.state.notifications);
}

TEST_CASE("Restore status keeps its one-byte wire contract and rejects invalid metadata",
          "[salad][restore][wire]")
{
  using status = restore::RGWRestoreStatus;
  const std::array values {status::None, status::RestoreAlreadyInProgress,
                           status::CloudRestored, status::RestoreFailed};
  sal::Attrs attrs;
  REQUIRE(status::None == *restore::read_restore_status(attrs));
  for (std::size_t i = 0; i < values.size(); ++i) {
    bufferlist encoded;
    ceph::encode(values[i], encoded);
    REQUIRE(1 == encoded.length());
    CHECK(i == static_cast<unsigned char>(encoded[0]));
    attrs.insert_or_assign(RGW_ATTR_RESTORE_STATUS, std::move(encoded));
    REQUIRE(restore::read_restore_status(attrs));
    CHECK(values[i] == *restore::read_restore_status(attrs));
  }
  for (const auto& malformed : {std::string {}, std::string {char(255)},
                               std::string {char(1), char(0)}}) {
    bufferlist encoded;
    encoded.append(malformed);
    attrs.insert_or_assign(RGW_ATTR_RESTORE_STATUS, std::move(encoded));
    const auto result = restore::read_restore_status(attrs);
    REQUIRE_FALSE(result);
    CHECK(-EIO == result.error());
  }
}

TEST_CASE("Restore native tier lookup borrows configuration selected by object metadata",
          "[salad][restore][tier][native]")
{
  RGWZoneGroup group;
  auto& cloud = group.placement_targets["default"].tier_targets["CLOUD"];
  cloud.tier_type = "cloud-s3";
  cloud.storage_class = "CLOUD";
  auto& standard = group.placement_targets["default"].tier_targets["STANDARD"];
  standard.tier_type = "unsupported";
  const rgw_placement_rule placement {"default", "STANDARD"};
  sal::Attrs attrs;
  CHECK(-EINVAL == restore::cloud_tier_for(std::as_const(group), placement, attrs).error());
  attrs[RGW_ATTR_STORAGE_CLASS].append("CLOUD");
  const auto selected = restore::cloud_tier_for(std::as_const(group), placement, attrs);
  REQUIRE(selected);
  CHECK(&cloud == &selected->get());
  CHECK("STANDARD" == placement.storage_class);
  CHECK(-ENOENT == restore::cloud_tier_for(
    std::as_const(group), {"absent", "CLOUD"}, attrs).error());
  attrs.clear();
  CHECK(-ENOENT == restore::cloud_tier_for(
    std::as_const(group), {"default", "absent"}, attrs).error());
}

TEST_CASE("Restore worker retains malformed status without fetching or rewriting the head",
          "[salad][restore][worker][recovery]")
{
  worker_fixture f;
  f.state.attrs[RGW_ATTR_RESTORE_STATUS].clear();
  REQUIRE(0 == f.service.initialize(&f.context, &f.driver));
  CHECK(-EIO == f.service.process_restore_entry(f.entry, null_yield));
  CHECK(0 == f.state.fetches);
  CHECK(0 == f.state.status_writes);
  CHECK(0 == f.state.notifications);
}

TEST_CASE("Object expiration retains malformed hint batches", "[salad][expiration][recovery]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  rados.set_context(&context);
  RGWObjectExpirer expirer {rados};
  std::list<cls_timeindex_entry> entries;
  bool need_trim = true;
  SECTION("empty batch") {}
  SECTION("empty encoded hint") { entries.emplace_back(); }
  SECTION("truncated encoded hint") {
    entries.emplace_back().value.append("invalid");
  }
  SECTION("trailing data after valid hint") {
    objexp_hint_entry hint;
    encode(hint, entries.emplace_back().value);
    entries.back().value.append("extra");
  }
  const auto count = entries.size();
  expirer.garbage_chunk(&dpp, entries, need_trim);
  CHECK_FALSE(need_trim);
  CHECK(count == entries.size());
}

namespace {

restore::RestoreEntry prepared_restore()
{
  restore::RestoreEntry entry {
    .bucket = rgw_bucket {"tenant", "bucket", "instance"},
    .obj_key = rgw_obj_key {"object", "selected-version", "namespace"},
    .days = uint64_t {1} << 40,
    .zone_id = "original-zone",
    .intent = restore::restore_intent {}
  };
  auto& intent = *entry.intent;
  intent.attempt = std::string {restore::restore_attempt_prefix} + std::string(32, 'a');
  intent.source_tag.append("original-source");
  intent.tier.tier_type = "cloud-s3";
  intent.tier.storage_class = "CLOUD";
  intent.tier.restore_storage_class = "RESTORE";
  intent.tier.t.s3.endpoint = "http://original-source.invalid";
  intent.tier.t.s3.key.id = "fixture-id";
  intent.tier.t.s3.key.key = "fixture-secret";
  intent.tier.retain_current_version = true;
  intent.source = rgw_obj {rgw_bucket {"", "remote", ""}, rgw_obj_key {"remote-key"}};
  intent.source_placement = rgw_placement_rule {"original-placement", "CLOUD"};
  intent.zonegroup_id = "original-zonegroup";
  return entry;
}

// The pre-v2 decoder establishes that the new compatibility floor rejects old workers.
void decode_v1_restore(const bufferlist& wire)
{
  auto bl = wire.cbegin();
  restore::RestoreEntry entry;
  DECODE_START(1, bl);
  decode(entry.bucket, bl);
  decode(entry.obj_key, bl);
  decode(entry.days, bl);
  decode(entry.zone_id, bl);
  decode(entry.status, bl);
  DECODE_FINISH(bl);
}

} // anonymous namespace

TEST_CASE("Restore intent preserves original policy and keeps v1 bytes unchanged",
          "[salad][restore][intent][wire]")
{
  auto entry = prepared_restore();
  bufferlist wire;
  encode(entry, wire);
  const auto restored = restore::decode_restore_entry(wire);
  REQUIRE(restored);
  REQUIRE(restored->intent.has_value());
  CHECK(entry.bucket == restored->bucket);
  CHECK(entry.obj_key == restored->obj_key);
  CHECK(entry.days == restored->days);
  CHECK(entry.zone_id == restored->zone_id);
  CHECK(entry.intent->attempt == restored->intent->attempt);
  CHECK(entry.intent->source_tag == restored->intent->source_tag);
  CHECK(entry.intent->source == restored->intent->source);
  CHECK(entry.intent->source_placement == restored->intent->source_placement);
  CHECK(entry.intent->zonegroup_id == restored->intent->zonegroup_id);
  bufferlist original_policy, recovered_policy;
  encode(entry.intent->tier, original_policy);
  encode(restored->intent->tier, recovered_policy);
  CHECK(original_policy == recovered_policy);
  CHECK_THROWS_AS(decode_v1_restore(wire), buffer::error);

  entry.intent.reset();
  wire.clear();
  encode(entry, wire);
  // Reproduce the persisted v1 producer, independently of RestoreEntry::encode.
  bufferlist original;
  {
    ENCODE_START(1, 1, original);
    encode(entry.bucket, original);
    encode(entry.obj_key, original);
    encode(entry.days, original);
    encode(entry.zone_id, original);
    encode(entry.status, original);
    ENCODE_FINISH(original);
  }
  CHECK(original == wire);
  CHECK_NOTHROW(decode_v1_restore(wire));
  REQUIRE(restore::decode_restore_entry(wire));
  CHECK_FALSE(restore::decode_restore_entry(wire)->intent.has_value());
}

TEST_CASE("Restore intent classifies ownership before interpreting head status",
          "[salad][restore][intent][generation]")
{
  const auto entry = prepared_restore();
  sal::Attrs attrs;
  bufferlist attempt;
  attempt.append(entry.intent->attempt + ".pending." + std::string(32, 'p'));
  attempt.append('\0');
  for (const auto status : {restore::RGWRestoreStatus::None,
                            restore::RGWRestoreStatus::RestoreAlreadyInProgress,
                            restore::RGWRestoreStatus::CloudRestored,
                            restore::RGWRestoreStatus::RestoreFailed}) {
    attrs.clear();
    encode(status, attrs[RGW_ATTR_RESTORE_STATUS]);
    attrs[RGW_ATTR_ID_TAG] = entry.intent->source_tag;
    const auto original = restore::restore_admission_status(entry, attrs);
    if (status == restore::RGWRestoreStatus::None || status == restore::RGWRestoreStatus::RestoreFailed) {
      REQUIRE(original);
      REQUIRE(original->has_value());
      CHECK(restore::RGWRestoreStatus::None == **original);
    }
    if (status != restore::RGWRestoreStatus::None && status != restore::RGWRestoreStatus::RestoreFailed) {
      REQUIRE_FALSE(original);
      CHECK(-EAGAIN == original.error());
    }
    attrs[RGW_ATTR_ID_TAG] = attempt;
    if (status == restore::RGWRestoreStatus::CloudRestored) {
      attrs[RGW_ATTR_ID_TAG].clear();
      attrs[RGW_ATTR_ID_TAG].append(entry.intent->attempt + ".restored." + std::string(32, 'r'));
      attrs[RGW_ATTR_ID_TAG].append('\0');
    }
    const auto admitted = restore::restore_admission_status(entry, attrs);
    if (status == restore::RGWRestoreStatus::RestoreAlreadyInProgress || status == restore::RGWRestoreStatus::CloudRestored) {
      REQUIRE(admitted);
      REQUIRE(admitted->has_value());
      CHECK(status == **admitted);
    }
    if (status != restore::RGWRestoreStatus::RestoreAlreadyInProgress && status != restore::RGWRestoreStatus::CloudRestored) {
      REQUIRE_FALSE(admitted);
      CHECK(-EIO == admitted.error());
    }
    attrs[RGW_ATTR_ID_TAG].clear();
    attrs[RGW_ATTR_ID_TAG].append("replacement-or-copy-generation");
    attrs[RGW_ATTR_RESTORE_STATUS].append("malformed");
    const auto replaced = restore::restore_admission_status(entry, attrs);
    REQUIRE(replaced);
    CHECK_FALSE(replaced->has_value());
  }
  attrs[RGW_ATTR_ID_TAG] = attempt;
  CHECK_FALSE(restore::restore_admission_status(entry, attrs));
  attrs.erase(RGW_ATTR_ID_TAG);
  REQUIRE(restore::restore_admission_status(entry, attrs));
  CHECK_FALSE(restore::restore_admission_status(entry, attrs)->has_value());
}

TEST_CASE("Restore FIFO decoding retains invalid and unsupported intent records",
          "[salad][restore][intent][wire]")
{
  auto entry = prepared_restore();
  SECTION("invalid attempt") { entry.intent->attempt = "unbound"; }
  SECTION("missing source generation") { entry.intent->source_tag.clear(); }
  SECTION("wrong tier kind") { entry.intent->tier.tier_type = "rados"; }
  SECTION("missing remote bucket") { entry.intent->source.bucket.name.clear(); }
  SECTION("missing remote key") { entry.intent->source.key.name.clear(); }
  SECTION("missing zonegroup identity") { entry.intent->zonegroup_id.clear(); }
  SECTION("missing bucket instance") { entry.bucket.bucket_id.clear(); }
  SECTION("missing local key") { entry.obj_key.name.clear(); }
  SECTION("invalid days") { entry.days = 0; }
  SECTION("unknown entry status") { entry.status = static_cast<restore::RGWRestoreStatus>(255); }
  SECTION("truncated, trailing, and future records") {}
  bufferlist wire;
  encode(entry, wire);
  const auto valid = restore::decode_restore_entry(wire);
  if (valid) {
    auto trailing = wire;
    trailing.append('x');
    CHECK_FALSE(restore::decode_restore_entry(trailing));
    auto bytes = wire.to_str();
    bytes[0] = 5;
    bytes[1] = 5;
    bufferlist future;
    future.append(bytes);
    CHECK_FALSE(restore::decode_restore_entry(future));
    const auto original = wire.to_str();
    for (std::size_t length = 0; length < wire.length(); ++length) {
      bufferlist truncated;
      truncated.append(original.data(), length);
      CHECK_FALSE(restore::decode_restore_entry(truncated));
    }
    return;
  }
  CHECK(-EIO == valid.error());
}


TEST_CASE("Restore native operation tags distinguish attempt, phase, and complete nonce",
          "[salad][restore][intent][generation]")
{
  const auto entry = prepared_restore();
  for (const auto status : {restore::RGWRestoreStatus::RestoreAlreadyInProgress,
                            restore::RGWRestoreStatus::CloudRestored}) {
    const auto phase = status == restore::RGWRestoreStatus::CloudRestored ? ".restored." : ".pending.";
    bufferlist tag;
    tag.append(entry.intent->attempt + phase + std::string(32, 'n'));
    CHECK_FALSE(restore::restore_attempt_tag_matches(entry.intent->attempt, status, tag));
    tag.append('\0');
    CHECK(restore::restore_attempt_tag_matches(entry.intent->attempt, status, tag));
    CHECK_FALSE(restore::restore_attempt_tag_matches(entry.intent->attempt + "other", status, tag));
    CHECK_FALSE(restore::restore_attempt_tag_matches(
      entry.intent->attempt, restore::RGWRestoreStatus::None, tag));
    CHECK_FALSE(restore::restore_attempt_tag_matches(
      entry.intent->attempt, status == restore::RGWRestoreStatus::CloudRestored
        ? restore::RGWRestoreStatus::RestoreAlreadyInProgress : restore::RGWRestoreStatus::CloudRestored, tag));
    auto attrs = sal::Attrs {{RGW_ATTR_ID_TAG, tag}};
    ceph::encode(status == restore::RGWRestoreStatus::CloudRestored
      ? restore::RGWRestoreStatus::RestoreAlreadyInProgress : restore::RGWRestoreStatus::CloudRestored,
      attrs[RGW_ATTR_RESTORE_STATUS]);
    CHECK_FALSE(restore::restore_admission_status(entry, attrs).has_value());
    tag.append('x');
    CHECK_FALSE(restore::restore_attempt_tag_matches(entry.intent->attempt, status, tag));
  }
}

TEST_CASE("Restore completion intent preserves v2 bytes and requires a v3 worker",
          "[salad][restore][completion][wire]")
{
  auto entry = prepared_restore();
  bufferlist v2;
  encode(entry, v2);
  bufferlist previous;
  {
    ENCODE_START(2, 2, previous);
    encode(entry.bucket, previous);
    encode(entry.obj_key, previous);
    encode(entry.days, previous);
    encode(entry.zone_id, previous);
    encode(entry.status, previous);
    encode(entry.intent->attempt, previous);
    encode(entry.intent->source_tag, previous);
    encode(entry.intent->tier, previous);
    encode(entry.intent->source, previous);
    encode(entry.intent->source_placement, previous);
    encode(entry.intent->zonegroup_id, previous);
    ENCODE_FINISH(previous);
  }
  CHECK(v2 == previous);
  entry.intent->completion_head = rgw_raw_obj {rgw_pool {"frozen-pool"}, "frozen-head", "locator"};
  bufferlist wire;
  encode(entry, wire);
  const auto recovered = restore::decode_restore_entry(wire);
  REQUIRE(recovered);
  REQUIRE(recovered->intent->completion_head);
  CHECK(recovered->intent->completion_head->pool == entry.intent->completion_head->pool);
  CHECK(recovered->intent->completion_head->oid == "frozen-head");
  CHECK(recovered->intent->completion_head->loc == "locator");
  CHECK_THROWS_AS([&] {
    auto input = wire.cbegin();
    DECODE_START(2, input);
    DECODE_FINISH(input);
  }(), buffer::error);
  const auto original = wire.to_str();
  for (std::size_t size = 0; size < original.size(); ++size) {
    bufferlist truncated;
    truncated.append(original.data(), size);
    CHECK_FALSE(restore::decode_restore_entry(truncated));
  }
  entry.intent->completion_head->oid.clear();
  wire.clear();
  encode(entry, wire);
  CHECK_FALSE(restore::decode_restore_entry(wire));
}

TEST_CASE("Prepared Restore events retain native payload identity and delivery policy",
          "[salad][restore][completion][wire]")
{
  rgw::notify::prepared_event prepared;
  prepared.queue = "frozen-topic.3";
  auto& entry = prepared.entry;
  entry.push_endpoint = "http://owned.invalid/old-route";
  entry.push_endpoint_args = "verify-ssl=false";
  entry.arn_topic = "frozen-arn";
  entry.time_to_live = 37;
  entry.max_retries = 19;
  entry.retry_sleep_duration = 11;
  entry.event.id = "stable-event-id";
  entry.event.eventName = "ObjectRestore:Completed";
  entry.event.object_key = "original-key";
  entry.event.object_size = 1234567;
  entry.event.object_etag = "original-multipart-etag-2";
  entry.event.object_versionId = "original-version";
  entry.event.configurationId = "original-configuration";
  bufferlist wire;
  encode(prepared, wire);
  rgw::notify::prepared_event recovered;
  auto input = wire.cbegin();
  decode(recovered, input);
  REQUIRE(input.end());
  CHECK(recovered.queue == prepared.queue);
  bufferlist original_native, recovered_native;
  encode(prepared.entry, original_native);
  encode(recovered.entry, recovered_native);
  CHECK(original_native == recovered_native);
  CHECK(recovered.entry.event.id == "stable-event-id");
  CHECK(recovered.entry.push_endpoint == "http://owned.invalid/old-route");
}

TEST_CASE("Restore physical admission preserves older wire records and requires a v4 worker",
          "[salad][restore][completion][wire]")
{
  auto entry = prepared_restore();
  entry.intent->completion_head = rgw_raw_obj {rgw_pool {"frozen-pool"}, "head", "locator"};
  bufferlist v3;
  encode(entry, v3);
  bufferlist previous;
  {
    ENCODE_START(3, 3, previous);
    encode(entry.bucket, previous);
    encode(entry.obj_key, previous);
    encode(entry.days, previous);
    encode(entry.zone_id, previous);
    encode(entry.status, previous);
    encode(entry.intent->attempt, previous);
    encode(entry.intent->source_tag, previous);
    encode(entry.intent->tier, previous);
    encode(entry.intent->source, previous);
    encode(entry.intent->source_placement, previous);
    encode(entry.intent->zonegroup_id, previous);
    encode(*entry.intent->completion_head, previous);
    ENCODE_FINISH(previous);
  }
  CHECK(v3 == previous);
  entry.intent->source_epoch = 918273;
  bufferlist wire;
  encode(entry, wire);
  const auto recovered = restore::decode_restore_entry(wire);
  REQUIRE(recovered.has_value());
  REQUIRE(recovered->intent.has_value());
  CHECK(recovered->intent->source_epoch == 918273);
  CHECK((recovered->intent->completion_head == entry.intent->completion_head));
  CHECK_THROWS_AS([&] {
    auto input = wire.cbegin();
    DECODE_START(3, input);
    DECODE_FINISH(input);
  }(), buffer::error);
  const auto original = wire.to_str();
  for (std::size_t size = 0; size < original.size(); ++size) {
    bufferlist truncated;
    truncated.append(original.data(), size);
    CHECK_FALSE(restore::decode_restore_entry(truncated).has_value());
  }
  auto trailing = wire;
  trailing.append('x');
  CHECK_FALSE(restore::decode_restore_entry(trailing).has_value());
  entry.intent->source_epoch = 0;
  wire.clear();
  encode(entry, wire);
  CHECK_FALSE(restore::decode_restore_entry(wire).has_value());
}

TEST_CASE("Retained Restore publication is bound to its raw head and complete attempt tag",
          "[salad][restore][completion][generation]")
{
  const auto entry = prepared_restore();
  const rgw_raw_obj head {rgw_pool {"pool:namespace"}, "head", "locator"};
  const auto name = restore::publication_name(entry.intent->attempt);
  restore::publication_proof proof {
    head, entry.intent->attempt + ".restored." + std::string(32, 'r')
  };
  sal::Attrs attrs;
  const auto absent = restore::retained_publication(head, entry.intent->attempt, attrs);
  REQUIRE(absent.has_value());
  CHECK_FALSE(absent->has_value());
  encode(proof, attrs[name]);
  const auto retained = restore::retained_publication(head, entry.intent->attempt, attrs);
  REQUIRE(retained.has_value());
  REQUIRE(retained->has_value());
  CHECK(**retained == proof.publication);
  CHECK(restore::publication_tombstone(0, attrs));
  CHECK_FALSE(restore::publication_tombstone(1, attrs));
  CHECK_FALSE(restore::publication_tombstone(0, {}));
  // A real empty object has ordinary attributes; its proof is not a deletion.
  attrs[RGW_ATTR_ETAG].append("empty-etag");
  CHECK_FALSE(restore::publication_tombstone(0, attrs));
  CHECK(restore::retained_publication(head, entry.intent->attempt, attrs).has_value());
  for (const auto replacement : {
         rgw_raw_obj {rgw_pool {"other"}, "head", "locator"},
         rgw_raw_obj {rgw_pool {"pool:other"}, "head", "locator"},
         rgw_raw_obj {head.pool, "other", "locator"},
         rgw_raw_obj {head.pool, "head", "other"}}) {
    CHECK_FALSE(restore::retained_publication(replacement, entry.intent->attempt, attrs).has_value());
  }
  for (const auto publication : {
         entry.intent->attempt + ".pending." + std::string(32, 'p'),
         entry.intent->attempt + ".restored.short",
         entry.intent->attempt + ".restored." + std::string(33, 'r'),
         entry.intent->attempt + "other.restored." + std::string(32, 'r')}) {
    proof.publication = publication;
    attrs[name].clear();
    encode(proof, attrs[name]);
    CHECK_FALSE(restore::retained_publication(head, entry.intent->attempt, attrs).has_value());
  }
  proof.publication = entry.intent->attempt + ".restored." + std::string(32, 'r');
  attrs[name].clear();
  encode(proof, attrs[name]);
  const auto wire = attrs.at(name).to_str();
  for (std::size_t size = 0; size < wire.size(); ++size) {
    bufferlist truncated;
    truncated.append(wire.data(), size);
    CHECK_FALSE(restore::decode_publication_proof(truncated).has_value());
  }
  attrs[name].append('x');
  CHECK_FALSE(restore::retained_publication(head, entry.intent->attempt, attrs).has_value());
}

namespace {

struct notification_ack final {
  int reserve_error = 0;
  int commit_error = 0;
  bool malformed_reply = false;
  uint64_t reserved_bytes = 0;
  unsigned calls = 0;
};

notification_ack *notification_outcome = nullptr;

} // anonymous namespace

extern "C" void SALAD_NOTIFICATION_reserve_REAL(
  librados::ObjectWriteOperation&, uint64_t, uint32_t, buffer::list *, int *);
extern "C" void SALAD_NOTIFICATION_reserve_WRAPPER(
  librados::ObjectWriteOperation& operation, uint64_t size, uint32_t count,
  buffer::list *output, int *result)
{
  SALAD_NOTIFICATION_reserve_REAL(operation, size, count, output, result);
  if (!notification_outcome) {
    return;
  }
  CHECK(count == 1);
  notification_outcome->reserved_bytes = size;
  if (notification_outcome->malformed_reply) {
    output->append("invalid-reply");
    return;
  }
  cls_2pc_queue_reserve_ret reply {42};
  encode(reply, *output);
}

extern "C" int SALAD_NOTIFICATION_operate_REAL(
  const DoutPrefixProvider *, librados::IoCtx&, const std::string&,
  librados::ObjectWriteOperation&&, optional_yield, int, const jspan_context *, version_t *);
extern "C" int SALAD_NOTIFICATION_operate_WRAPPER(
  const DoutPrefixProvider *dpp, librados::IoCtx& pool, const std::string& oid,
  librados::ObjectWriteOperation&& operation, optional_yield y, int flags,
  const jspan_context *trace, version_t *version)
{
  if (!notification_outcome) {
    return SALAD_NOTIFICATION_operate_REAL(dpp, pool, oid, std::move(operation), y,
                                           flags, trace, version);
  }
  CHECK(oid == "frozen-topic.3");
  auto& result = *notification_outcome;
  if (result.calls++ == 0) {
    CHECK(flags == librados::OPERATION_RETURNVEC);
    return result.reserve_error;
  }
  CHECK(flags == 0);
  return result.commit_error;
}

TEST_CASE("Persistent prepared notification reports the actual queue commit ACK",
          "[salad][restore][completion][ack]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados native;
  native.set_context(&context);
  rgw::notify::prepared_event event;
  event.queue = "frozen-topic.3";
  event.entry.event.id = "same-event-on-retry";
  notification_ack outcome;
  notification_outcome = &outcome;
  const auto reset = make_scope_guard([] { notification_outcome = nullptr; });
  int expected = 0;
  unsigned calls = 2;
  SECTION("commit acknowledged") {}
  SECTION("reserve failed") { expected = outcome.reserve_error = -EIO; calls = 1; }
  SECTION("queue full") { outcome.reserve_error = -ENOSPC; expected = -ERR_RATE_LIMITED; calls = 1; }
  SECTION("reserve reply malformed") { outcome.malformed_reply = true; expected = -EIO; calls = 1; }
  SECTION("commit failed") { expected = outcome.commit_error = -EIO; }
  SECTION("commit acknowledgement lost") { expected = outcome.commit_error = -ETIMEDOUT; }
  SECTION("queue deleted before commit") { expected = outcome.commit_error = -ENOENT; }
  buffer::list original;
  encode(event, original);
  CHECK(expected == rgw::notify::publish_commit(native, event, dpp, null_yield));
  CHECK(outcome.calls == calls);
  buffer::list payload;
  encode(event.entry, payload);
  CHECK(outcome.reserved_bytes == payload.length());
  buffer::list after;
  encode(event, after);
  CHECK(after == original);
  if (calls == 2 && expected < 0) {
    outcome.calls = 0;
    outcome.commit_error = 0;
    CHECK(0 == rgw::notify::publish_commit(native, event, dpp, null_yield));
    CHECK(outcome.calls == 2);
    CHECK(event.entry.event.id == "same-event-on-retry");
  }
}


TEST_CASE("Completed multipart layout preserves native identities and checked geometry",
          "[multipart][restore][layout]")
{
  namespace mp = rgw::multipart;
  namespace geometry = ceph::salad::datum;
  mp::completed_layout layout {{{1, 5242880, {}}, {7, 4194218, {}}, {9, 0, {}}}};
  CHECK(layout.byte_size() == 9437098);
  CHECK((layout.extent(7) == geometry::byte_extent {5242880, 4194218}));
  CHECK((layout.extent(9) == geometry::byte_extent {9437098, 0}));
  CHECK_FALSE((layout.extent(2)).has_value());
  buffer::list encoded;
  encode(layout, encoded);
  std::map<std::string, buffer::list> attrs {{mp::layout_attribute, encoded}};
  auto decoded = mp::read_layout(attrs);
  REQUIRE((decoded).has_value());
  REQUIRE((*decoded).has_value());
  CHECK((**decoded).parts.size() == 3);
  CHECK(((**decoded).extent(7) == layout.extent(7)));
  CHECK(mp::check_layout(**decoded, attrs, 9437098) == 0);
  CHECK(mp::check_layout(**decoded, attrs, 0) == -EIO);
  CHECK(mp::check_layout(**decoded, attrs, std::nullopt) == 0);
  attrs[RGW_ATTR_COMPRESSION].append("transformed");
  CHECK(mp::check_layout(**decoded, attrs, 9437098) == -ENOTSUP);
  attrs.erase(RGW_ATTR_COMPRESSION);
  attrs[RGW_ATTR_CRYPT_MODE].append("transformed");
  CHECK(mp::check_layout(**decoded, attrs, 9437098) == -ENOTSUP);
  attrs.erase(RGW_ATTR_CRYPT_MODE);
  attrs[mp::layout_attribute].append("trailing");
  CHECK_FALSE((mp::read_layout(attrs)).has_value());
  attrs[mp::layout_attribute].clear();
  CHECK_FALSE((mp::read_layout(attrs)).has_value());
  attrs.clear();
  REQUIRE((mp::read_layout(attrs)).has_value());
  CHECK_FALSE((*mp::read_layout(attrs)).has_value());
}

TEST_CASE("Completed multipart layout rejects ambiguous identities and arithmetic overflow",
          "[multipart][restore][layout]")
{
  namespace mp = rgw::multipart;
  mp::completed_layout layout {{{1, 3, {}}, {2, 5, {}}}};
  SECTION("duplicate identity") { layout.parts[1].number = 1; }
  SECTION("descending identity") { layout.parts[0].number = 3; }
  SECTION("zero identity") { layout.parts[0].number = 0; }
  SECTION("excessive identity") { layout.parts[1].number = 10001; }
  SECTION("no parts") { layout.parts.clear(); }
  SECTION("too many parts") { layout.parts.resize(10001); }
  SECTION("logical size overflow") {
    layout.parts[0].size = std::numeric_limits<std::uint64_t>::max();
  }
  SECTION("absent checksum algorithm") { layout.parts[0].checksum.emplace(); }
  CHECK_THROWS_AS(layout.byte_size(), buffer::malformed_input);
}

TEST_CASE("Completed multipart wire bounds are checked before allocation or digest copy",
          "[multipart][restore][layout][checksum]")
{
  namespace mp = rgw::multipart;
  buffer::list encoded;
  SECTION("huge part count") {
    ENCODE_START(1, 1, encoded);
    encode(std::uint32_t {0xffffffff}, encoded);
    ENCODE_FINISH(encoded);
  }
  SECTION("truncated part") {
    ENCODE_START(1, 1, encoded);
    encode(std::uint32_t {1}, encoded);
    ENCODE_FINISH(encoded);
  }
  SECTION("unsupported compatible version") {
    ENCODE_START(2, 2, encoded);
    encode(std::uint32_t {0}, encoded);
    ENCODE_FINISH(encoded);
  }
  SECTION("invalid native checksum algorithm") {
    buffer::list checksum;
    ENCODE_START(2, 1, checksum);
    encode(std::uint16_t {65535}, checksum);
    encode(std::uint16_t {4}, checksum);
    checksum.append("1234");
    ENCODE_FINISH(checksum);
    rgw::cksum::Cksum value;
    auto input = checksum.cbegin();
    CHECK_THROWS_AS(decode(value, input), buffer::malformed_input);
    return;
  }
  SECTION("invalid native checksum length") {
    buffer::list checksum;
    ENCODE_START(2, 1, checksum);
    encode(std::uint16_t(rgw::cksum::Type::crc32), checksum);
    encode(std::uint16_t {65535}, checksum);
    ENCODE_FINISH(checksum);
    rgw::cksum::Cksum value;
    auto input = checksum.cbegin();
    CHECK_THROWS_AS(decode(value, input), buffer::malformed_input);
    return;
  }
  std::map<std::string, buffer::list> attrs {{mp::layout_attribute, encoded}};
  CHECK_FALSE((mp::read_layout(attrs)).has_value());
}

TEST_CASE("Logical multipart ranges compose with physical byte mappings",
          "[multipart][restore][layout][datum]")
{
  namespace mp = rgw::multipart;
  namespace geometry = ceph::salad::datum;
  const geometry::byte_extent part {5242880, 4194218};
  std::int64_t first = 0;
  std::int64_t last = -1;
  SECTION("complete part") {}
  SECTION("suffix") { first = -11; }
  SECTION("open range") { first = 5; }
  SECTION("bounded range") { first = 5; last = 15; }
  SECTION("unrepresentable parent endpoint") {
    CHECK(mp::map_part_range({std::numeric_limits<std::uint64_t>::max(), 1},
                            first, last) == -ERANGE);
    return;
  }
  SECTION("past part end") {
    first = part.length;
    CHECK(mp::map_part_range(part, first, last) == -ERANGE);
    return;
  }
  const auto relative_first = first < 0 ? part.length - 11 : first;
  const auto relative_last = last < 0 ? part.length - 1 : last;
  REQUIRE(mp::map_part_range(part, first, last) == 0);
  CHECK(std::cmp_equal(first, part.offset + relative_first));
  CHECK(std::cmp_equal(last, part.offset + relative_last));
  const auto clipped = geometry::clip(
    geometry::byte_mapping {{5242870, 100}, 7},
    geometry::byte_extent {static_cast<std::uint64_t>(first),
                          static_cast<std::uint64_t>(last - first) + 1});
  if (relative_first < 90) {
    REQUIRE((clipped).has_value());
    CHECK(clipped->backing_offset == 17 + relative_first);
  }
  if (90 <= relative_first) {
    CHECK_FALSE((clipped).has_value());
  }
  CHECK(mp::map_part_range({9, 0}, first, last) == 0);
  CHECK(last == -1);
}

TEST_CASE("Logical multipart selection retains parent observation and pages actual part identities",
          "[salad][multipart][restore][layout]")
{
  namespace mp = rgw::multipart;
  namespace integration = rgw::salad::integration;
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  rados.set_context(&context);
  RGWBucketInfo bucket;
  bucket.bucket = rgw_bucket {"tenant", "layout", "instance"};
  auto state = std::make_unique<integration::detail::rados_object_read_state>(
    rados, bucket, rgw_obj_key {"key", "exact-version"}, false, false,
    std::chrono::steady_clock::time_point::max());
  auto& observed = *state->context.get_state(state->requested);
  observed.state.obj = state->requested;
  observed.state.exists = true;
  observed.state.is_atomic = true;
  observed.state.epoch = 19;
  observed.state.size = 12;
  mp::completed_layout layout {{{1, 5, {}}, {7, 7, {}}, {9, 0, {}}}};
  layout.parts[1].checksum.emplace(rgw::cksum::Type::crc32, "1234",
                                   rgw::cksum::Cksum::CtorStyle::raw);
  encode(layout, observed.state.attrset[mp::layout_attribute]);
  CHECK(integration::multipart_parts_count_for(observed.state.attrset) == 3);
  CHECK(integration::metadata_source_attrs_for(observed.state.attrset).empty());
  state->selected = state->requested;
  state->selected_state = observed;
  auto session = integration::detail::rados_object_session_factory::bind(std::move(state));
  auto selected = session.select_part(dpp, 7, null_yield);
  REQUIRE((selected).has_value());
  CHECK(selected->size == 7);
  CHECK(selected->parts_count == 3);
  CHECK_FALSE((selected->attrs).has_value());
  REQUIRE((selected->checksum).has_value());
  rgw::cksum::Cksum selected_checksum;
  auto checksum_input = selected->checksum->cbegin();
  decode(selected_checksum, checksum_input);
  CHECK(selected_checksum.type == rgw::cksum::Type::crc32);
  CHECK(selected_checksum.raw() == "1234");
  rgw::salad::operation::multipart_part_page page;
  auto count = session.parts(dpp, 1, 1, page, null_yield);
  REQUIRE((count).has_value());
  CHECK(*count == 3);
  REQUIRE(page.parts.size() == 1);
  CHECK(page.parts[0].number == 7);
  CHECK(page.parts[0].size == 7);
  REQUIRE((page.parts[0].checksum).has_value());
  CHECK(page.parts[0].checksum->element == "ChecksumCRC32");
  CHECK(page.parts[0].checksum->value == selected_checksum.to_armor());
  CHECK(page.next_marker == 7);
  CHECK(page.truncated);
  count = session.parts(dpp, 1, 7, page, null_yield);
  REQUIRE((count).has_value());
  REQUIRE(page.parts.size() == 1);
  CHECK(page.parts[0].number == 9);
  CHECK(page.parts[0].size == 0);
  CHECK(page.next_marker == 9);
  CHECK_FALSE(page.truncated);
  CHECK_FALSE((session.select_part(dpp, 2, null_yield)).has_value());
}


TEST_CASE("Native multipart checksum decoding retains version one and two compatibility",
          "[multipart][restore][layout][checksum]")
{
  for (const std::uint8_t version : {1, 2}) {
    buffer::list original;
    ENCODE_START(version, 1, original);
    encode(std::uint16_t(rgw::cksum::Type::crc32), original);
    encode(std::uint16_t {4}, original);
    original.append("1234");
    if (2 == version) {
      encode(rgw::cksum::Cksum::FLAG_V2, original);
    }
    ENCODE_FINISH(original);
    rgw::cksum::Cksum decoded;
    auto input = original.cbegin();
    decode(decoded, input);
    CHECK(input.end());
    CHECK(decoded.type == rgw::cksum::Type::crc32);
    CHECK(decoded.raw() == "1234");
    CHECK(decoded.flags == (1 == version ? 0 : rgw::cksum::Cksum::FLAG_V2));
    if (2 == version) {
      buffer::list encoded;
      encode(decoded, encoded);
      CHECK(encoded == original);
    }
  }
}
