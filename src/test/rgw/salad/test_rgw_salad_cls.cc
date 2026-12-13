// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/cls_rgw/test_cls_rgw_fixture.h"
#include "cls/rgw/cls_rgw_salad_completion.h"

#include <fmt/format.h>

#include <algorithm>
#include <iterator>
#include <list>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>

using namespace std;
using namespace librados;

TEST_P(TestClsRgw, salad_native_category_none_delete_marker_is_captured)
{
  const std::string bucket_oid = "bucket-salad-native-delete-marker";
  const cls_rgw_obj_key key {"object", "marker-version"};
  const std::string token = "marker-operation";
  const rgw_cls_salad_source_identity source {
    .token = token, .bucket_name = "bucket", .bucket_instance = "bucket-instance",
    .object_name = key.name, .object_instance = key.instance,
    .kind = rgw_cls_salad_source_work_kind::link
  };

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  ObjectWriteOperation prepare;
  cls_rgw_bucket_prepare_op(prepare, CLS_RGW_OP_LINK_OLH_DM, token, key, {}, source, true);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &prepare));

  // Native DeleteObject leaves the marker category at None:
  rgw_bucket_dir_entry_meta meta;
  ASSERT_EQ(RGWObjCategory::None, meta.category);
  meta.owner = "owner";
  meta.mtime = ceph::real_clock::now();
  rgw_cls_salad_outbox_entry outbox {.source = source};
  outbox.mutations.append("marker-metadata");
  outbox.resolve_exact_epoch = true;

  buffer::list reply;
  ObjectWriteOperation link;
  cls_rgw_bucket_link_olh(link, key, {}, true, token, &meta, 17, {}, false,
                         false, {}, &reply, &outbox, true);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &link, librados::OPERATION_RETURNVEC));
  cls::rgw::salad::olh_completion_reply result;
  auto cursor = reply.cbegin();
  ASSERT_NO_THROW(result.decode(cursor));
  EXPECT_TRUE(cursor.end());
  ASSERT_TRUE(result.epoch.has_value());
  EXPECT_EQ(17, *result.epoch);
  EXPECT_EQ(rgw_cls_salad_source_work_state::published, result.completion.state);

  rgw_cls_salad_source_work_get_ret work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(ioctx, bucket_oid, token, work));
  ASSERT_TRUE(work.work.has_value());
  RecordProperty("source_invalidation_reason", work.work->invalidation_reason);
  EXPECT_TRUE(work.work->invalidation_reason.empty());
  EXPECT_EQ(0, work.partition.invalidation_generation);
  EXPECT_EQ(rgw_cls_salad_source_work_state::published, work.work->state);
  EXPECT_EQ(result.completion.event_position, work.work->event_position);

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(ioctx, bucket_oid, {}, 1, events));
  ASSERT_EQ(1, events.records.size());
  const auto& event = events.records.front().event;
  EXPECT_EQ(rgw_cls_salad_current_action::set, event.current_action);
  EXPECT_TRUE(event.current_delete_marker);
  ASSERT_EQ(1, event.exact_changes.size());
  EXPECT_EQ(RGWObjCategory::None, event.exact_changes.front().meta.category);
}

namespace {

struct v1_salad_catalog_preparation final {
  uint16_t schema_version = 1;
  uint64_t transition = 0;
  uint64_t generation = 0;
  std::string source_revision;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(transition, bl);
    ceph::encode(generation, bl);
    ceph::encode(source_revision, bl);
    ENCODE_FINISH(bl);
  }
};

} // namespace

TEST(ClsRgwSaladTypes, v1_catalog_preparation_lacks_head_capability)
{
  buffer::list bytes;
  v1_salad_catalog_preparation {
    .transition = 41,
    .generation = 1,
    .source_revision = "rados-capture-1"
  }.encode(bytes);

  auto input = std::cbegin(bytes);
  rgw_cls_salad_catalog_preparation decoded;
  decode(decoded, input);

  EXPECT_EQ(rgw_cls_salad_catalog_preparation::schema,
            decoded.schema_version);
  EXPECT_EQ(41, decoded.transition);
  EXPECT_EQ(1, decoded.generation);
  EXPECT_EQ("rados-capture-1", decoded.source_revision);
  EXPECT_FALSE(decoded.current_head);
}

TEST(ClsRgwSaladTypes, v1_catalog_schema_cannot_claim_head_capability)
{
  buffer::list bytes;
  rgw_cls_salad_catalog_preparation {
    .schema_version = 1,
    .transition = 41,
    .generation = 1,
    .source_revision = "rados-capture-1",
    .current_head = true
  }.encode(bytes);

  auto input = std::cbegin(bytes);
  rgw_cls_salad_catalog_preparation decoded;
  decode(decoded, input);

  EXPECT_EQ(rgw_cls_salad_catalog_preparation::schema,
            decoded.schema_version);
  EXPECT_FALSE(decoded.current_head);

  bytes.clear();
  v1_salad_catalog_preparation {
    .schema_version = rgw_cls_salad_catalog_preparation::schema,
    .transition = 41,
    .generation = 1,
    .source_revision = "rados-capture-1"
  }.encode(bytes);

  input = std::cbegin(bytes);
  decoded.current_head = true;
  decode(decoded, input);

  EXPECT_FALSE(decoded.current_head);
}

TEST_P(TestClsRgw, salad_outbox_stages_versioned_completion)
{
  const std::string bucket_oid = "bucket-salad-outbox";
  const cls_rgw_obj_key object { "object", "version-1" };
  const std::string complete_tag = "complete-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  buffer::list canonical_mutations;
  canonical_mutations.append("canonical-mutations");
  rgw_cls_salad_outbox_entry staged {
    .source = {
      .token = complete_tag,
      .bucket_name = "bucket",
      .bucket_instance = "bucket-instance",
      .object_name = object.name,
      .object_instance = object.instance
    },
    .mutations = std::move(canonical_mutations),
    .defer_until_link = true
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, complete_tag, object,
                {}, staged.source);
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, complete_tag, object,
                {}, staged.source);

  auto conflicting_source = staged.source;
  conflicting_source.bucket_name = "another-bucket";
  ObjectWriteOperation conflicting_prepare;
  cls_rgw_bucket_prepare_op(
    conflicting_prepare, CLS_RGW_OP_ADD, complete_tag, object, {},
    conflicting_source);
  EXPECT_EQ(-EINVAL, ioctx.operate(bucket_oid, &conflicting_prepare));

  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 7;
  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  metadata.size = 1'024;
  metadata.accounted_size = metadata.size;

  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, complete_tag, version, object, metadata,
    nullptr, false, 0, nullptr, {}, &staged);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  ObjectWriteOperation replay_staged_complete;
  cls_rgw_bucket_complete_op(
    replay_staged_complete, CLS_RGW_OP_ADD, complete_tag, version,
    object, metadata, nullptr, false, 0, nullptr, {}, &staged);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &replay_staged_complete));

  auto mismatched = staged;
  mismatched.mutations.append("different");
  ObjectWriteOperation mismatched_complete;
  cls_rgw_bucket_complete_op(
    mismatched_complete, CLS_RGW_OP_ADD, complete_tag, version,
    object, metadata, nullptr, false, 0, nullptr, {}, &mismatched);
  EXPECT_EQ(-EINVAL, ioctx.operate(bucket_oid, &mismatched_complete));

  rgw_cls_salad_outbox_list_ret page;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, page));
  ASSERT_TRUE(page.records.empty());

  rgw_cls_salad_source_work_list_ret open_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_list(
    ioctx, bucket_oid, 0, 10, open_work));
  ASSERT_EQ(1, open_work.work.size());
  EXPECT_EQ(1, open_work.partition.work_high_water);
  EXPECT_EQ(complete_tag, open_work.work.front().identity.token);
  EXPECT_EQ(rgw_cls_salad_source_work_state::awaiting_join,
            open_work.work.front().state);

  rgw_cls_salad_source_work_get_ret staged_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, complete_tag, staged_work));
  ASSERT_TRUE(staged_work.work);
  ASSERT_TRUE(staged_work.staged);
  EXPECT_FALSE(staged_work.event);
  EXPECT_TRUE(staged_work.staged->defer_until_link);

  auto link = staged;
  link.source.token = "link-tag";
  link.source.kind = rgw_cls_salad_source_work_kind::link;
  link.mutations.clear();
  link.defer_until_link = false;
  buffer::list olh_tag;
  olh_tag.append("olh-tag");
  const rgw_zone_set zones;
  ASSERT_EQ(0, cls_rgw_bucket_link_olh(
    ioctx, bucket_oid, object, olh_tag, false, link.source.token, &metadata,
    version.epoch, ceph::real_time {}, true, false, zones, &link));

  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, page));
  ASSERT_EQ(1, page.records.size());
  const auto& event = page.records.front().event;
  EXPECT_EQ(link.source.token, event.source.token);
  EXPECT_TRUE(event.mutations.contents_equal(staged.mutations));
  EXPECT_TRUE(event.resolve_exact_epoch);
  EXPECT_EQ(version.epoch, event.exact_epoch);
  ASSERT_EQ(2, event.exact_changes.size());
  EXPECT_EQ(rgw_cls_salad_source_exact_action::remove,
            event.exact_changes.front().action);
  EXPECT_EQ(rgw_cls_salad_source_exact_action::upsert,
            event.exact_changes.back().action);
  EXPECT_EQ(version.epoch, event.exact_changes.back().versioned_epoch);
  EXPECT_EQ(rgw_cls_salad_current_action::set, event.current_action);
  EXPECT_EQ(object.instance, event.current_instance);
  EXPECT_FALSE(event.defer_until_link);

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_list(
    ioctx, bucket_oid, 0, 10, open_work));
  EXPECT_TRUE(open_work.work.empty());
  EXPECT_EQ(2, open_work.partition.work_high_water);
  EXPECT_EQ(1, open_work.partition.event_high_water);

  rgw_cls_salad_source_work_get_ret work_without_event;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, complete_tag, work_without_event));
  EXPECT_FALSE(work_without_event.event);

  rgw_cls_salad_source_work_get_ret completed_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, complete_tag, completed_work, true));
  ASSERT_TRUE(completed_work.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::published,
            completed_work.work->state);
  EXPECT_EQ(1, completed_work.work->event_position);
  EXPECT_FALSE(completed_work.staged);
  ASSERT_TRUE(completed_work.event);
  EXPECT_EQ(event.source, completed_work.event->source);
  EXPECT_TRUE(event.mutations.contents_equal(
    completed_work.event->mutations));
  EXPECT_EQ(event.exact_changes.size(),
            completed_work.event->exact_changes.size());

  ObjectWriteOperation replay_complete;
  cls_rgw_bucket_complete_op(
    replay_complete, CLS_RGW_OP_ADD, complete_tag, version, object, metadata,
    nullptr, false, 0, nullptr, {}, &staged);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &replay_complete));
  EXPECT_EQ(0, cls_rgw_bucket_link_olh(
    ioctx, bucket_oid, object, olh_tag, false, link.source.token, &metadata,
    version.epoch, ceph::real_time {}, true, false, zones, &link));

  rgw_cls_salad_outbox_ack_ret acknowledged;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, page.records.front().marker, 10, acknowledged));
  EXPECT_FALSE(acknowledged.truncated);
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, page));
  EXPECT_TRUE(page.records.empty());

  rgw_cls_salad_source_work_get_ret collected_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, complete_tag, collected_work, true));
  ASSERT_TRUE(collected_work.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::published,
            collected_work.work->state);
  EXPECT_FALSE(collected_work.event);
}

TEST_P(TestClsRgw, salad_catalog_generation_transitions_and_guards_atomically)
{
  const std::string bucket_oid = "bucket-salad-catalog-generation";
  const std::string backend_key =
    std::string(1, static_cast<char>(0x80)) + "3007_";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  ObjectReadOperation current;
  cls_rgw_bucket_salad_catalog_guard(current, 0);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &current, nullptr));

  ObjectReadOperation stale;
  cls_rgw_bucket_salad_catalog_guard(stale, 1);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &stale, nullptr));

  const auto transition = [&](const uint64_t execution_epoch,
                              std::optional<uint64_t> expected,
                              std::optional<uint64_t> desired) {
    ObjectWriteOperation transition_operation;
    cls_rgw_bucket_salad_catalog_transition(
      transition_operation, expected, desired, execution_epoch);

    return ioctx.operate(bucket_oid, &transition_operation);
  };

  EXPECT_EQ(-EINVAL, transition(0, 0, std::nullopt));
  ASSERT_EQ(0, transition(31, 0, std::nullopt));
  EXPECT_EQ(0, transition(31, 0, std::nullopt));

  ObjectReadOperation fenced;
  cls_rgw_bucket_salad_catalog_guard(fenced, 0);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &fenced, nullptr));

  EXPECT_EQ(-ESTALE, transition(31, 0, 17));
  ASSERT_EQ(0, transition(31, std::nullopt, 17));
  EXPECT_EQ(0, transition(31, std::nullopt, 17));

  ObjectReadOperation active;
  cls_rgw_bucket_salad_catalog_guard(active, 17);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &active, nullptr));

  ObjectReadOperation superseded;
  cls_rgw_bucket_salad_catalog_guard(superseded, 16);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &superseded, nullptr));

  ASSERT_EQ(0, transition(31, 17, std::nullopt));
  ASSERT_EQ(0, transition(31, std::nullopt, 18));
  EXPECT_EQ(-ESTALE, transition(31, 17, 19));

  // A takeover adopts an already completed value, then rejects the former
  // executor even if it resumes with an otherwise valid transition:
  ASSERT_EQ(0, transition(32, std::nullopt, 18));
  EXPECT_EQ(-ESTALE, transition(31, 18, std::nullopt));
  ASSERT_EQ(0, transition(32, 18, std::nullopt));
  ASSERT_EQ(0, transition(32, std::nullopt, 18));

  ObjectReadOperation current_generation;
  cls_rgw_bucket_salad_catalog_guard(current_generation, 18);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &current_generation, nullptr));

  const auto store = [&](const rgw_cls_salad_catalog_generation& record) {
    buffer::list encoded;
    encode(record, encoded);
    std::map<std::string, buffer::list> values;
    values.emplace(backend_key, std::move(encoded));

    ObjectWriteOperation store_operation;
    store_operation.omap_set(values);

    return ioctx.operate(bucket_oid, &store_operation);
  };

  const std::string rejected_key = "must-not-be-written";
  buffer::list rejected_value;
  rejected_value.append("wrong generation");
  std::map<std::string, buffer::list> rejected_values;
  rejected_values.emplace(rejected_key, std::move(rejected_value));

  ObjectWriteOperation rejected_write;
  cls_rgw_bucket_salad_catalog_guard(rejected_write, 17);
  rejected_write.omap_set(rejected_values);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &rejected_write));

  std::set<std::string> rejected_keys {rejected_key};
  std::map<std::string, buffer::list> stored_values;
  ASSERT_EQ(0, ioctx.omap_get_vals_by_keys(
    bucket_oid, rejected_keys, &stored_values));
  EXPECT_FALSE(stored_values.contains(rejected_key));

  rgw_cls_salad_catalog_generation unknown;
  unknown.schema_version = 0;
  ASSERT_EQ(0, store(unknown));
  EXPECT_EQ(-EIO, transition(33, 18, 19));

  ObjectReadOperation unsupported;
  cls_rgw_bucket_salad_catalog_guard(unsupported, 18);
  EXPECT_EQ(-EIO, ioctx.operate(bucket_oid, &unsupported, nullptr));

  buffer::list malformed;
  malformed.append("not an encoded generation");
  std::map<std::string, buffer::list> malformed_value;
  malformed_value.emplace(backend_key, std::move(malformed));
  ASSERT_EQ(0, ioctx.omap_set(bucket_oid, malformed_value));

  ObjectReadOperation corrupt;
  cls_rgw_bucket_salad_catalog_guard(corrupt, 18);
  EXPECT_EQ(-EIO, ioctx.operate(bucket_oid, &corrupt, nullptr));
}

TEST_P(TestClsRgw, salad_catalog_generation_initialization_is_replay_safe)
{
  const std::string bucket_oid = "bucket-salad-catalog-initialization";
  const std::string unenrolled_oid = "bucket-salad-catalog-unenrolled-index";

  ObjectWriteOperation missing;
  cls_rgw_bucket_salad_catalog_transition(
    missing, 0, std::nullopt, 1);
  EXPECT_EQ(-ENOENT, ioctx.operate(bucket_oid, &missing));
  EXPECT_EQ(-ENOENT, ioctx.stat(bucket_oid, nullptr, nullptr));

  ObjectWriteOperation initialize_unenrolled;
  cls_rgw_bucket_init_index(initialize_unenrolled);
  ASSERT_EQ(0, ioctx.operate(unenrolled_oid, &initialize_unenrolled));

  ObjectWriteOperation accept_unenrolled;
  cls_rgw_bucket_init_index_with_generation(accept_unenrolled, 0);
  EXPECT_EQ(0, ioctx.operate(unenrolled_oid, &accept_unenrolled));

  ObjectWriteOperation reject_wrong_initial_generation;
  cls_rgw_bucket_init_index_with_generation(reject_wrong_initial_generation, 1);
  EXPECT_EQ(-ESTALE,
            ioctx.operate(unenrolled_oid, &reject_wrong_initial_generation));

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index_with_generation(initialize, 23);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  ObjectReadOperation current;
  cls_rgw_bucket_salad_catalog_guard(current, 23);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &current, nullptr));

  ObjectWriteOperation replay;
  cls_rgw_bucket_init_index_with_generation(replay, 23);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &replay));

  ObjectWriteOperation stale;
  cls_rgw_bucket_init_index_with_generation(stale, 24);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &stale));

  const std::string rejected_key = "must-not-be-written";
  buffer::list rejected_value;
  rejected_value.append("wrong generation");
  std::map<std::string, buffer::list> rejected_values;
  rejected_values.emplace(rejected_key, std::move(rejected_value));

  ObjectWriteOperation rejected_write;
  cls_rgw_bucket_init_index_with_generation(rejected_write, 24);
  rejected_write.omap_set(rejected_values);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &rejected_write));

  std::set<std::string> rejected_keys {rejected_key};
  std::map<std::string, buffer::list> stored_values;
  ASSERT_EQ(0, ioctx.omap_get_vals_by_keys(
    bucket_oid, rejected_keys, &stored_values));
  EXPECT_FALSE(stored_values.contains(rejected_key));

  const std::string corrupt_oid = "bucket-salad-catalog-corrupt-index";
  buffer::list corrupt_header;
  corrupt_header.append("not an index header");
  ASSERT_EQ(0, ioctx.omap_set_header(corrupt_oid, corrupt_header));

  ObjectWriteOperation corrupt;
  cls_rgw_bucket_init_index_with_generation(corrupt, 23);
  EXPECT_EQ(-EIO, ioctx.operate(corrupt_oid, &corrupt));
}

TEST_P(TestClsRgw, salad_catalog_preparation_gates_target_activation)
{
  const std::string bucket_oid = "bucket-salad-catalog-preparation";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  ObjectWriteOperation disable;
  cls_rgw_bucket_salad_catalog_transition(
    disable, 0, std::nullopt, 40);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &disable));

  const rgw_cls_salad_catalog_preparation prepared {
    .transition = 41,
    .generation = 1,
    .source_revision = "rados-capture-1",
    .current_head = true
  };
  const auto prepare = [&](const rgw_cls_salad_catalog_preparation& receipt,
                           const uint64_t execution) {
    ObjectWriteOperation preparation_operation;
    cls_rgw_bucket_salad_catalog_prepare(
      preparation_operation, receipt, execution);

    return ioctx.operate(bucket_oid, &preparation_operation);
  };

  ASSERT_EQ(0, prepare(prepared, 40));
  EXPECT_EQ(0, prepare(prepared, 40));

  auto conflicting = prepared;
  conflicting.source_revision = "another-capture";
  EXPECT_EQ(-ESTALE, prepare(conflicting, 40));

  ObjectWriteOperation wrong_activation;
  cls_rgw_bucket_salad_catalog_transition(
    wrong_activation, std::nullopt, 1, 40, conflicting);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &wrong_activation));

  auto stale_transition = prepared;
  ++stale_transition.transition;
  ObjectWriteOperation stale_transition_activation;
  cls_rgw_bucket_salad_catalog_transition(
    stale_transition_activation, std::nullopt, 1, 40, stale_transition);
  EXPECT_EQ(-ESTALE,
            ioctx.operate(bucket_oid, &stale_transition_activation));

  ObjectWriteOperation quarantine_disable;
  cls_rgw_bucket_salad_catalog_disable(quarantine_disable, 40);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &quarantine_disable));

  ObjectWriteOperation activation_without_receipt;
  cls_rgw_bucket_salad_catalog_transition(
    activation_without_receipt, std::nullopt, 1, 40, prepared);
  EXPECT_EQ(-ESTALE,
            ioctx.operate(bucket_oid, &activation_without_receipt));
  ASSERT_EQ(0, prepare(prepared, 40));

  ObjectWriteOperation activate;
  cls_rgw_bucket_salad_catalog_transition(
    activate, std::nullopt, 1, 40, prepared);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &activate));

  ObjectWriteOperation replay_activation;
  cls_rgw_bucket_salad_catalog_transition(
    replay_activation, std::nullopt, 1, 40, prepared);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &replay_activation));

  ObjectReadOperation active;
  cls_rgw_bucket_salad_catalog_guard(active, 1);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &active, nullptr));

  ObjectWriteOperation stale;
  cls_rgw_bucket_salad_catalog_transition(
    stale, 1, std::nullopt, 39);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &stale));
}

TEST_P(TestClsRgw, salad_catalog_generation_fences_visible_completion)
{
  const std::string bucket_oid = "bucket-salad-catalog-completion";
  const cls_rgw_obj_key object {"object"};

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index_with_generation(initialize, 31);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  const auto prepare = [&](const RGWModifyOp op,
                           const uint64_t generation,
                           const std::string& tag,
                           const rgw_cls_salad_source_identity& source) {
    ObjectWriteOperation operation;
    cls_rgw_bucket_salad_catalog_guard(operation, generation);
    cls_rgw_bucket_prepare_op(
      operation, op, tag, object, {}, source);

    return ioctx.operate(bucket_oid, &operation);
  };
  const auto complete = [&](const RGWModifyOp op,
                            const uint64_t generation,
                            const std::string& tag, const uint64_t epoch,
                            rgw_bucket_dir_entry_meta& metadata,
                            const rgw_cls_salad_outbox_entry& outbox) {
    rgw_bucket_entry_ver version;
    version.pool = ioctx.get_id();
    version.epoch = epoch;

    ObjectWriteOperation operation;
    cls_rgw_bucket_salad_catalog_guard(operation, generation);
    cls_rgw_bucket_complete_op(
      operation, op, tag, version, object, metadata,
      nullptr, false, 0, nullptr, {}, &outbox);

    return ioctx.operate(bucket_oid, &operation);
  };

  const auto source_for = [&object](
    const std::string& token,
    const rgw_cls_salad_source_work_kind kind =
      rgw_cls_salad_source_work_kind::write) {
    return rgw_cls_salad_source_identity {
      .token = token,
      .bucket_name = "bucket",
      .bucket_instance = "bucket-instance",
      .object_name = object.name,
      .kind = kind
    };
  };
  const auto outbox_for = [&](rgw_cls_salad_source_identity source) {
    rgw_cls_salad_outbox_entry outbox {
      .source = std::move(source)
    };
    outbox.mutations.append("catalog-mutation");

    return outbox;
  };

  rgw_bucket_dir_entry_meta original;
  original.category = RGWObjCategory::Main;
  original.size = 1'024;
  original.accounted_size = original.size;
  const auto original_source = source_for("original");
  const auto original_outbox = outbox_for(original_source);
  ASSERT_EQ(0, prepare(
    CLS_RGW_OP_ADD, 31, "original", original_source));
  ASSERT_EQ(0, complete(
    CLS_RGW_OP_ADD, 31, "original", 1, original, original_outbox));

  rgw_bucket_dir_entry_meta replacement = original;
  replacement.size = 2'048;
  replacement.accounted_size = replacement.size;
  const auto replacement_source = source_for("replacement");
  const auto replacement_outbox = outbox_for(replacement_source);
  ASSERT_EQ(0, prepare(
    CLS_RGW_OP_ADD, 31, "replacement", replacement_source));
  ASSERT_EQ(0, complete(
    CLS_RGW_OP_ADD, 31, "replacement", 2, replacement,
    replacement_outbox));

  rgw_bucket_dir_entry_meta rejected = replacement;
  rejected.size = 4'096;
  rejected.accounted_size = rejected.size;
  const auto rejected_source = source_for("rejected");
  const auto rejected_outbox = outbox_for(rejected_source);
  ASSERT_EQ(0, prepare(
    CLS_RGW_OP_ADD, 31, "rejected", rejected_source));

  ObjectWriteOperation fence;
  cls_rgw_bucket_salad_catalog_transition(
    fence, 31, std::nullopt, 41);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &fence));

  ObjectWriteOperation activate;
  cls_rgw_bucket_salad_catalog_transition(
    activate, std::nullopt, 32, 41);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &activate));

  EXPECT_EQ(-ESTALE, complete(
    CLS_RGW_OP_ADD, 31, "rejected", 3, rejected, rejected_outbox));

  rgw_bucket_entry_ver cancel_version;
  cancel_version.pool = ioctx.get_id();

  ObjectWriteOperation cancel;
  cls_rgw_bucket_salad_catalog_guard(cancel, 31);
  cls_rgw_bucket_complete_op(
    cancel, CLS_RGW_OP_CANCEL, "rejected", cancel_version, object,
    rejected, nullptr, false, 0, nullptr);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &cancel));

  rgw_cls_list_ret listing;
  ObjectReadOperation list;
  cls_rgw_bucket_salad_catalog_guard(list, 32);
  cls_rgw_bucket_list_op(list, {}, {}, {}, 10, true, &listing);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &list, nullptr));

  ASSERT_EQ(1, std::size(listing.dir.m));
  const auto& visible = std::begin(listing.dir.m)->second;
  EXPECT_TRUE(visible.exists);
  EXPECT_EQ(2, visible.ver.epoch);
  EXPECT_EQ(replacement.size, visible.meta.size);
  EXPECT_FALSE(std::empty(visible.pending_map));
  test_stats(ioctx, bucket_oid, RGWObjCategory::Main, 1, replacement.size);

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(2, std::size(events.records));
  const auto& committed = events.records.back().event;
  EXPECT_EQ(replacement_source, committed.source);
  ASSERT_EQ(1, std::size(committed.exact_changes));
  EXPECT_EQ(rgw_cls_salad_source_exact_action::upsert,
            committed.exact_changes.front().action);
  EXPECT_EQ(rgw_cls_salad_current_action::set,
            committed.current_action);

  rgw_cls_salad_source_work_get_ret rejected_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, rejected_source.token, rejected_work));
  ASSERT_TRUE(rejected_work.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::open, rejected_work.work->state);

  const auto removed_source = source_for(
    "removed", rgw_cls_salad_source_work_kind::remove);
  const auto removed_outbox = outbox_for(removed_source);
  ASSERT_EQ(0, prepare(
    CLS_RGW_OP_DEL, 32, "removed", removed_source));
  ASSERT_EQ(0, complete(
    CLS_RGW_OP_DEL, 32, "removed", 3, rejected, removed_outbox));

  rgw_cls_list_ret after_delete;
  ObjectReadOperation list_after_delete;
  cls_rgw_bucket_salad_catalog_guard(list_after_delete, 32);
  cls_rgw_bucket_list_op(
    list_after_delete, {}, {}, {}, 10, true, &after_delete);
  ASSERT_EQ(0, ioctx.operate(
    bucket_oid, &list_after_delete, nullptr));
  ASSERT_EQ(1, std::size(after_delete.dir.m));
  EXPECT_FALSE(std::begin(after_delete.dir.m)->second.exists);
  test_stats(ioctx, bucket_oid, RGWObjCategory::Main, 0, 0);

  rgw_cls_salad_outbox_list_ret after_delete_events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, after_delete_events));
  ASSERT_EQ(3, std::size(after_delete_events.records));
  const auto& removed = after_delete_events.records.back().event;
  EXPECT_EQ(removed_source, removed.source);
  ASSERT_EQ(1, std::size(removed.exact_changes));
  EXPECT_EQ(rgw_cls_salad_source_exact_action::remove,
            removed.exact_changes.front().action);
  EXPECT_EQ(rgw_cls_salad_current_action::clear,
            removed.current_action);
}

TEST_P(TestClsRgw, salad_catalog_generation_fences_version_links_and_unlinks)
{
  const std::string bucket_oid = "bucket-salad-catalog-versions";
  const cls_rgw_obj_key object {"object", "version-1"};
  const std::string tag = "version-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index_with_generation(initialize, 41);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  metadata.size = 1'024;
  metadata.accounted_size = metadata.size;
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, tag, object, {});

  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 1;
  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, tag, version, object, metadata,
    nullptr, false, 0, nullptr);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  const auto snapshot = [&] {
    buffer::list state;
    std::map<std::string, buffer::list> values;
    bool more = false;
    ObjectReadOperation snapshot_operation;
    snapshot_operation.omap_get_header(&state, nullptr);
    snapshot_operation.omap_get_vals2(
      {}, 1'000, &values, &more, nullptr);

    const auto result = ioctx.operate(
      bucket_oid, &snapshot_operation, nullptr);

    if (result < 0 || more) {
      return std::pair {more ? -E2BIG : result, buffer::list {}};
    }

    encode(values, state);
    return std::pair {0, std::move(state)};
  };

  buffer::list encoded_olh_tag;
  encoded_olh_tag.append(tag);
  const rgw_zone_set zones;
  const auto link = [&](const std::uint64_t generation) {
    ObjectWriteOperation operation;
    cls_rgw_bucket_salad_catalog_guard(operation, generation);
    cls_rgw_bucket_link_olh(
      operation, object, encoded_olh_tag, false, tag, &metadata,
      version.epoch, ceph::real_time {}, true, false, zones);

    return ioctx.operate(bucket_oid, &operation);
  };
  const auto unlink = [&](const std::uint64_t generation) {
    ObjectWriteOperation operation;
    cls_rgw_bucket_salad_catalog_guard(operation, generation);
    cls_rgw_bucket_unlink_instance(
      operation, object, "unlink-tag", tag, 2, false, 0, zones);

    return ioctx.operate(bucket_oid, &operation);
  };

  auto [before_link_result, before_link] = snapshot();
  ASSERT_EQ(0, before_link_result);
  EXPECT_EQ(-ESTALE, link(40));
  auto [after_link_result, after_link] = snapshot();
  ASSERT_EQ(0, after_link_result);
  EXPECT_EQ(before_link, after_link);

  ASSERT_EQ(0, link(41));
  auto [linked_result, linked] = snapshot();
  ASSERT_EQ(0, linked_result);
  EXPECT_NE(before_link, linked);

  ObjectWriteOperation fence;
  cls_rgw_bucket_salad_catalog_transition(
    fence, 41, std::nullopt, 51);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &fence));

  ObjectWriteOperation activate;
  cls_rgw_bucket_salad_catalog_transition(
    activate, std::nullopt, 42, 51);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &activate));

  auto [before_unlink_result, before_unlink] = snapshot();
  ASSERT_EQ(0, before_unlink_result);
  EXPECT_EQ(-ESTALE, unlink(41));
  auto [after_unlink_result, after_unlink] = snapshot();
  ASSERT_EQ(0, after_unlink_result);
  EXPECT_EQ(before_unlink, after_unlink);

  ASSERT_EQ(0, unlink(42));
  auto [unlinked_result, unlinked] = snapshot();
  ASSERT_EQ(0, unlinked_result);
  EXPECT_NE(before_unlink, unlinked);

  ObjectWriteOperation malformed_disable;
  cls_rgw_bucket_salad_catalog_transition(
    malformed_disable, 42, std::nullopt, 52, std::nullopt, true);
  EXPECT_EQ(-EINVAL, ioctx.operate(bucket_oid, &malformed_disable));

  ObjectWriteOperation disable;
  cls_rgw_bucket_salad_catalog_disable(disable, 52);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &disable));
  EXPECT_EQ(-ESTALE, link(42));

  ObjectWriteOperation replay_disable;
  cls_rgw_bucket_salad_catalog_disable(replay_disable, 52);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &replay_disable));

  ObjectWriteOperation stale_activate;
  cls_rgw_bucket_salad_catalog_transition(
    stale_activate, std::nullopt, 42, 51);
  EXPECT_EQ(-ESTALE, ioctx.operate(bucket_oid, &stale_activate));
}

TEST_P(TestClsRgw, salad_retention_bounds_acknowledgement_and_shard_retirement)
{
  const std::string bucket_oid = "bucket-salad-retention";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_cls_salad_source_partition source;

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(rgw_cls_salad_source_partition {}, source);

  auto publish = [&](const std::string& token,
                     const std::string& object_name,
                     const uint64_t epoch) {
    const cls_rgw_obj_key object {object_name};
    rgw_cls_salad_outbox_entry outbox {
      .source = {
        .token = token,
        .bucket_name = "bucket",
        .bucket_instance = "bucket-instance",
        .object_name = object_name
      }
    };
    outbox.mutations.append("canonical-mutations");
    index_prepare(
      ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object, {}, outbox.source);

    rgw_bucket_entry_ver version;
    version.pool = ioctx.get_id();
    version.epoch = epoch;
    rgw_bucket_dir_entry_meta metadata;
    metadata.category = RGWObjCategory::Main;
    metadata.size = 1'024;
    metadata.accounted_size = metadata.size;
    ObjectWriteOperation complete;
    cls_rgw_bucket_complete_op(
      complete, CLS_RGW_OP_ADD, token, version, object, metadata,
      nullptr, false, 0, nullptr, {}, &outbox);

    return ioctx.operate(bucket_oid, &complete);
  };

  ASSERT_EQ(0, publish("write-1", "object-1", 1));

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(1, source.event_high_water);

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(1, events.records.size());
  const auto initial_marker = events.records.front().marker;

  rgw_cls_salad_retention pinned;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "capture-1", pinned));
  EXPECT_EQ(rgw_cls_salad_retention_state::active, pinned.state);
  EXPECT_EQ(1, pinned.event_lower);

  rgw_cls_salad_retention replayed_pin;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "capture-1", replayed_pin));
  EXPECT_EQ(pinned, replayed_pin);

  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_release(
    ioctx, bucket_oid, "released-before-pin"));
  rgw_cls_salad_retention fenced_pin;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "released-before-pin", fenced_pin));
  EXPECT_EQ(rgw_cls_salad_retention_state::released, fenced_pin.state);

  const std::string scoped_capture {
    "cluster\0zone\0capture-2", sizeof("cluster\0zone\0capture-2") - 1
  };
  rgw_cls_salad_retention scoped_pin;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, scoped_capture, scoped_pin));
  EXPECT_EQ(scoped_capture, scoped_pin.capture);
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_release(
    ioctx, bucket_oid, scoped_capture));

  const std::string maximum_capture(
    rgw_cls_salad_retention::maximum_capture_bytes, 'x');
  rgw_cls_salad_retention maximum_pin;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, maximum_capture, maximum_pin));
  EXPECT_EQ(maximum_capture, maximum_pin.capture);
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_release(
    ioctx, bucket_oid, maximum_capture));

  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, initial_marker, 10));
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  EXPECT_TRUE(events.records.empty());

  ObjectWriteOperation blocked_retirement;
  cls_rgw_bucket_salad_source_retire(blocked_retirement);
  EXPECT_EQ(-EBUSY, ioctx.operate(bucket_oid, &blocked_retirement));

  ASSERT_EQ(0, publish("write-2", "object-2", 2));
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(1, events.records.size());
  const auto retained_marker = events.records.front().marker;

  rgw_cls_salad_outbox_ack_ret acknowledged;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, retained_marker, 10, acknowledged));
  EXPECT_FALSE(acknowledged.truncated);
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(1, events.records.size());
  EXPECT_EQ(retained_marker, events.records.front().marker);

  rgw_cls_salad_retention advanced;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture-1", 2, advanced));
  EXPECT_EQ(2, advanced.event_lower);

  rgw_cls_salad_retention observed_retention;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_get(
    ioctx, bucket_oid, "capture-1", observed_retention));
  EXPECT_EQ(advanced, observed_retention);

  rgw_cls_salad_retention replayed_advance;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture-1", 1, replayed_advance));
  EXPECT_EQ(advanced, replayed_advance);
  EXPECT_EQ(-ERANGE, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture-1", 3, replayed_advance));

  ASSERT_EQ(0, publish("write-3", "object-3", 3));
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture-1", 3, advanced));
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(2, events.records.size());
  const auto collection_marker = events.records.back().marker;

  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, collection_marker, 1, acknowledged));
  EXPECT_TRUE(acknowledged.truncated);
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, collection_marker, 1, acknowledged));
  EXPECT_FALSE(acknowledged.truncated);
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  EXPECT_TRUE(events.records.empty());

  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_release(
    ioctx, bucket_oid, "capture-1"));
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_get(
    ioctx, bucket_oid, "capture-1", observed_retention));
  EXPECT_EQ(rgw_cls_salad_retention_state::released,
            observed_retention.state);
  EXPECT_EQ(-ENOENT, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture-1", 2, replayed_advance));

  rgw_cls_salad_retention late_pin;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "capture-1", late_pin));
  EXPECT_EQ(rgw_cls_salad_retention_state::released, late_pin.state);

  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
    ioctx, bucket_oid, retained_marker, 10, acknowledged));
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  EXPECT_TRUE(events.records.empty());

  ObjectWriteOperation retire;
  cls_rgw_bucket_salad_source_retire(retire);
  EXPECT_EQ(0, ioctx.operate(bucket_oid, &retire));
  EXPECT_EQ(-ENOENT, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));

  ObjectWriteOperation repeated_retirement;
  cls_rgw_bucket_salad_source_retire(repeated_retirement);
  EXPECT_EQ(-ENOENT, ioctx.operate(bucket_oid, &repeated_retirement));

  EXPECT_EQ(0, cls_rgw_bucket_salad_retention_release(
    ioctx, bucket_oid, "capture-1"));
  EXPECT_EQ(-ENOENT, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));

  const std::string non_index_oid = "not-a-bucket-index";
  ASSERT_EQ(0, ioctx.create(non_index_oid, true));
  EXPECT_EQ(-EIO, cls_rgw_bucket_salad_source_get(
    ioctx, non_index_oid, source));
  EXPECT_EQ(-EIO, cls_rgw_bucket_salad_retention_release(
    ioctx, non_index_oid, "capture-1"));

  ObjectWriteOperation refuse_non_index_retirement;
  cls_rgw_bucket_salad_source_retire(refuse_non_index_retirement);
  EXPECT_EQ(-EIO, ioctx.operate(non_index_oid, &refuse_non_index_retirement));
  EXPECT_EQ(0, ioctx.stat(non_index_oid, nullptr, nullptr));
}

TEST_P(TestClsRgw, salad_retention_does_not_advance_after_source_invalidation)
{
  const std::string bucket_oid = "bucket-salad-invalid-retention";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_cls_salad_retention pinned;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "capture", pinned));

  ObjectWriteOperation invalidate;
  cls_rgw_bucket_salad_source_invalidate(invalidate, "source changed");
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &invalidate));

  rgw_cls_salad_retention advanced;
  EXPECT_EQ(-ESTALE, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "capture", pinned.event_lower, advanced));
}

TEST_P(TestClsRgw, salad_source_epoch_binding_rearms_only_a_new_transition)
{
  const std::string bucket_oid = "bucket-salad-source-epoch";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  // Seed the exact schema-1 wire format to model a rolling upgrade:
  buffer::list v1_source;
  ENCODE_START(1, 1, v1_source);
  ceph::encode(uint16_t {1}, v1_source);
  ceph::encode(uint64_t {0}, v1_source);
  ceph::encode(uint64_t {0}, v1_source);
  ceph::encode(uint64_t {0}, v1_source);
  ceph::encode(std::string {}, v1_source);
  ENCODE_FINISH(v1_source);

  std::map<std::string, buffer::list> v1_source_value {
    {std::string {"\x80" "3005_"}, std::move(v1_source)}
  };
  ASSERT_EQ(0, ioctx.omap_set(bucket_oid, v1_source_value));

  rgw_cls_salad_source_partition source;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(1, source.schema_version);
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-1"));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(rgw_cls_salad_source_partition::schema, source.schema_version);
  EXPECT_EQ("epoch-1", source.source_epoch);
  EXPECT_EQ(0, source.source_invalidation_generation);

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-1"));

  ObjectWriteOperation invalidate;
  cls_rgw_bucket_salad_source_invalidate(invalidate, "source changed");
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &invalidate));

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(1, source.invalidation_generation);
  EXPECT_EQ(0, source.source_invalidation_generation);
  EXPECT_EQ(-ECANCELED, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-1"));

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-2"));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ("epoch-2", source.source_epoch);
  EXPECT_EQ(1, source.source_invalidation_generation);
  EXPECT_TRUE(std::empty(source.invalidation_reason));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-2"));
  EXPECT_EQ(-ECANCELED, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-3"));

  ObjectWriteOperation invalidate_again;
  cls_rgw_bucket_salad_source_invalidate(
    invalidate_again, "source changed again");
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &invalidate_again));

  EXPECT_EQ(-ECANCELED, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-2"));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-2", "epoch-3"));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(2, source.source_invalidation_generation);
  EXPECT_EQ(source.invalidation_generation,
            source.source_invalidation_generation);
  EXPECT_TRUE(std::empty(source.invalidation_reason));
  EXPECT_EQ(-ECANCELED, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-1", "epoch-1"));

  const std::string maximum_epoch(
    rgw_cls_salad_source_partition::maximum_epoch_bytes, 'e');
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_bind(
    ioctx, bucket_oid, "epoch-3", maximum_epoch));
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_get(
    ioctx, bucket_oid, source));
  EXPECT_EQ(maximum_epoch, source.source_epoch);

  rgw_cls_salad_retention retention;
  ASSERT_EQ(0, cls_rgw_bucket_salad_retention_pin(
    ioctx, bucket_oid, "new-epoch", retention));
  EXPECT_EQ(0, cls_rgw_bucket_salad_retention_advance(
    ioctx, bucket_oid, "new-epoch", retention.event_lower, retention));
}

TEST_P(TestClsRgw, salad_source_publishes_a_noncurrent_link_without_a_join)
{
  const std::string bucket_oid = "bucket-salad-source-noncurrent-link";
  const cls_rgw_obj_key current {"object", "version-1"};
  const cls_rgw_obj_key noncurrent {"object", "version-2"};
  const std::string olh_tag = "olh-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, current, {});
  index_complete(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, 20, current, metadata);

  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "complete-tag", noncurrent,
    {});
  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 21;
  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, "complete-tag", version, noncurrent,
    metadata, nullptr, false, 0, nullptr);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  rgw_cls_salad_outbox_entry link {
    .source = {
      .token = "link-tag",
      .bucket_name = "bucket",
      .bucket_instance = "bucket-instance",
      .object_name = noncurrent.name,
      .object_instance = noncurrent.instance,
      .kind = rgw_cls_salad_source_work_kind::link
    }
  };
  buffer::list encoded_olh_tag;
  encoded_olh_tag.append(olh_tag);
  const rgw_zone_set zones;
  auto wrong_kind = link;
  wrong_kind.source.kind = rgw_cls_salad_source_work_kind::write;
  EXPECT_EQ(-EINVAL, cls_rgw_bucket_link_olh(
    ioctx, bucket_oid, noncurrent, encoded_olh_tag, false,
    link.source.token, &metadata, 10, ceph::real_time {}, true, false,
    zones, &wrong_kind));

  ASSERT_EQ(0, cls_rgw_bucket_link_olh(
    ioctx, bucket_oid, noncurrent, encoded_olh_tag, false,
    link.source.token, &metadata, 10, ceph::real_time {}, true, false,
    zones, &link));

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  ASSERT_EQ(1, events.records.size());
  const auto& event = events.records.front().event;
  ASSERT_EQ(2, event.exact_changes.size());
  EXPECT_EQ(rgw_cls_salad_source_exact_action::remove,
            event.exact_changes.front().action);
  EXPECT_EQ(rgw_cls_salad_source_exact_action::upsert,
            event.exact_changes.back().action);
  EXPECT_EQ(10, event.exact_changes.back().versioned_epoch);
  EXPECT_EQ(rgw_cls_salad_current_action::unchanged,
            event.current_action);

  rgw_cls_salad_source_work_get_ret work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, link.source.token, work, true));
  ASSERT_TRUE(work.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::published, work.work->state);
  EXPECT_FALSE(work.staged);
  ASSERT_TRUE(work.event);
  EXPECT_EQ(event.source, work.event->source);
  EXPECT_TRUE(event.mutations.contents_equal(work.event->mutations));
  EXPECT_EQ(event.exact_changes.size(), work.event->exact_changes.size());
}

TEST_P(TestClsRgw, salad_source_staged_work_requires_publication_or_invalidation)
{
  const std::string bucket_oid = "bucket-salad-source-no-op";
  const cls_rgw_obj_key object { "object", "version-1" };
  const std::string token = "complete-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  buffer::list canonical_mutations;
  canonical_mutations.append("canonical-mutations");
  rgw_cls_salad_outbox_entry staged {
    .source = {
      .token = token,
      .bucket_name = "bucket",
      .bucket_instance = "bucket-instance",
      .object_name = object.name,
      .object_instance = object.instance
    },
    .mutations = std::move(canonical_mutations),
    .defer_until_link = true
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object,
                {}, staged.source);

  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 7;
  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  metadata.size = 1'024;
  metadata.accounted_size = metadata.size;

  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, token, version, object, metadata,
    nullptr, false, 0, nullptr, {}, &staged);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  const rgw_cls_salad_source_resolve_op no_op {
    .token = token,
    .resolution = static_cast<rgw_cls_salad_source_resolution>(91)
  };
  rgw_cls_salad_source_resolve_ret result;
  EXPECT_EQ(-EINVAL, cls_rgw_bucket_salad_source_resolve(
    ioctx, bucket_oid, no_op, result));

  rgw_cls_salad_source_work_get_ret unresolved;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, unresolved));
  ASSERT_TRUE(unresolved.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::awaiting_join,
            unresolved.work->state);
  EXPECT_TRUE(unresolved.staged);

  const rgw_cls_salad_source_resolve_op invalidate {
    .token = token,
    .resolution = rgw_cls_salad_source_resolution::invalidate,
    .invalidation_reason = "staged event could not be joined"
  };
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_resolve(
    ioctx, bucket_oid, invalidate, result));
  EXPECT_EQ(rgw_cls_salad_source_work_state::invalidated, result.work.state);
  EXPECT_FALSE(result.replayed);
  EXPECT_EQ(result.partition.invalidation_generation,
            result.work.invalidation_generation);

  rgw_cls_salad_source_work_get_ret closed;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, closed));
  ASSERT_TRUE(closed.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::invalidated,
            closed.work->state);
  EXPECT_EQ(closed.partition.invalidation_generation,
            closed.work->invalidation_generation);
  EXPECT_FALSE(closed.staged);

  ObjectWriteOperation invalidate_partition;
  cls_rgw_bucket_salad_source_invalidate(
    invalidate_partition, "later invalidation");
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &invalidate_partition));

  rgw_cls_salad_source_work_get_ret later_invalidation;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, later_invalidation));
  EXPECT_EQ(1 + closed.work->invalidation_generation,
            later_invalidation.partition.invalidation_generation);

  ASSERT_EQ(0, cls_rgw_bucket_salad_source_resolve(
    ioctx, bucket_oid, invalidate, result));
  EXPECT_TRUE(result.replayed);
  EXPECT_EQ(closed.work->invalidation_generation,
            result.work.invalidation_generation);
  EXPECT_EQ(later_invalidation.partition.invalidation_generation,
            result.partition.invalidation_generation);

  rgw_cls_salad_source_work_list_ret open_work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_list(
    ioctx, bucket_oid, 0, 10, open_work));
  EXPECT_TRUE(open_work.work.empty());
}

TEST_P(TestClsRgw, salad_source_invalidates_an_unrepresentable_completion)
{
  const std::string bucket_oid = "bucket-salad-source-invalidate";
  const cls_rgw_obj_key object {"object", {}};
  const std::string token = "complete-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_cls_salad_source_identity source {
    .token = token,
    .bucket_name = "bucket",
    .bucket_instance = "bucket-instance",
    .object_name = object.name
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object,
                {}, source);

  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 7;
  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::None;
  rgw_cls_salad_outbox_entry outbox {
    .source = source
  };
  outbox.mutations.append("canonical-mutations");

  const auto complete = [&] {
    ObjectWriteOperation operation;
    cls_rgw_bucket_complete_op(
      operation, CLS_RGW_OP_ADD, token, version, object, metadata,
      nullptr, false, 0, nullptr, {}, &outbox);
    return ioctx.operate(bucket_oid, &operation);
  };
  ASSERT_EQ(0, complete());

  rgw_cls_salad_source_work_get_ret result;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  ASSERT_TRUE(result.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::invalidated,
            result.work->state);
  EXPECT_EQ(1, result.partition.invalidation_generation);
  EXPECT_EQ(result.partition.invalidation_generation,
            result.work->invalidation_generation);
  EXPECT_FALSE(result.partition.invalidation_reason.empty());
  EXPECT_FALSE(result.staged);

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  EXPECT_TRUE(events.records.empty());

  // Repeating after a lost reply must observe the terminal outcome:
  EXPECT_EQ(0, complete());
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  EXPECT_EQ(1, result.partition.invalidation_generation);
}

TEST_P(TestClsRgw, salad_source_versioned_metadata_refresh_preserves_logical_visibility)
{
  for (const std::string_view role : {"current", "noncurrent", "unlinked"}) {
    SCOPED_TRACE(role);
    const auto bucket_oid = fmt::format("bucket-salad-metadata-{}", role);
    const cls_rgw_obj_key previous {"object", "version-1"};
    const cls_rgw_obj_key current {"object", "version-2"};
    const auto& target = "noncurrent" == role ? previous : current;
    const bool unlinked = "unlinked" == role;
    ObjectWriteOperation initialize;
    cls_rgw_bucket_init_index(initialize);
    ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

    rgw_bucket_dir_entry_meta metadata;
    metadata.category = RGWObjCategory::Main;
    metadata.etag = "original";
    for (const auto& [key, epoch] : {std::pair {previous, 7}, std::pair {current, 8}}) {
      index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, "write-tag", key, {});
      index_complete(ioctx, bucket_oid, CLS_RGW_OP_ADD, "write-tag", epoch, key, metadata);
    }

    for (const auto iteration : {0, 1}) {
      const rgw_cls_salad_source_identity source {
        .token = fmt::format("metadata-{}", iteration), .bucket_name = "bucket",
        .bucket_instance = "bucket-instance", .object_name = target.name,
        .object_instance = target.instance, .kind = rgw_cls_salad_source_work_kind::write
      };
      index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, source.token, target, {}, source);
      if (unlinked && 0 == iteration) {
        // A delayed metadata completion must not recreate an OLH-unlinked listing:
        ASSERT_EQ(0, cls_rgw_bucket_unlink_instance(
          ioctx, bucket_oid, target, "unlink-tag", "write-tag", 11, false, 0, {}));
      }

      metadata.etag = fmt::format("updated-{}", iteration);
      rgw_cls_salad_outbox_entry outbox {.source = source, .resolve_exact_epoch = true};
      outbox.mutations.append("canonical-metadata");
      rgw_bucket_entry_ver version;
      version.pool = ioctx.get_id();
      version.epoch = 9 + iteration;
      const auto complete_metadata = [&] {
        ObjectWriteOperation completion;
        cls_rgw_bucket_complete_op(completion, CLS_RGW_OP_ADD, source.token, version, target,
          metadata, nullptr, false, RGW_BILOG_FLAG_VERSIONED_OP, nullptr, {}, &outbox);
        return ioctx.operate(bucket_oid, &completion);
      };
      ASSERT_EQ(0, complete_metadata());
      rgw_cls_salad_source_work_get_ret result;
      ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
        ioctx, bucket_oid, source.token, result, true));
      ASSERT_TRUE(result.work);
      EXPECT_EQ(0, result.partition.invalidation_generation);
      EXPECT_EQ(unlinked ? rgw_cls_salad_source_work_state::no_op
                         : rgw_cls_salad_source_work_state::published, result.work->state);
      if (!unlinked) {
        ASSERT_TRUE(result.event);
        EXPECT_EQ("current" == role ? rgw_cls_salad_current_action::set
                                    : rgw_cls_salad_current_action::unchanged,
                  result.event->current_action);
        ASSERT_EQ(1, result.event->exact_changes.size());
        EXPECT_EQ(metadata.etag, result.event->exact_changes.front().meta.etag);
        EXPECT_EQ("current" == role, 0 != (result.event->exact_changes.front().flags &
          rgw_bucket_dir_entry::FLAG_CURRENT));
      }
      if (unlinked) {
        EXPECT_FALSE(result.event);
      }

      rgw_cls_list_ret listing;
      ObjectReadOperation list_versions;
      cls_rgw_bucket_list_op(list_versions, {}, {}, {}, 10, true, &listing);
      ASSERT_EQ(0, ioctx.operate(bucket_oid, &list_versions, nullptr));
      const auto selected = std::ranges::find_if(listing.dir.m,
        [&](const auto& item) { return item.second.key == target; });
      EXPECT_EQ(unlinked, std::end(listing.dir.m) == selected);
      if (std::end(listing.dir.m) != selected) {
        EXPECT_EQ(version.epoch, selected->second.ver.epoch);
        EXPECT_EQ(metadata.etag, selected->second.meta.etag);
        EXPECT_EQ("current" == role, selected->second.is_current());
      }
      EXPECT_EQ(0, complete_metadata());
    }
  }
}

TEST_P(TestClsRgw, salad_source_accepts_only_versioned_instance_cleanup_as_no_op)
{
  for (const bool versioned : {false, true}) {
    for (const bool cleanup : {false, true}) {
      SCOPED_TRACE(fmt::format("versioned={}, cleanup={}", versioned, cleanup));
      const auto bucket_oid = fmt::format("bucket-salad-cleanup-{}-{}", versioned, cleanup);
      const cls_rgw_obj_key object {"object", versioned ? "version" : ""};
      ObjectWriteOperation initialize;
      cls_rgw_bucket_init_index(initialize);
      ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

      rgw_bucket_dir_entry_meta metadata;
      metadata.category = RGWObjCategory::Main;
      index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, "write-tag", object, {});
      index_complete(ioctx, bucket_oid, CLS_RGW_OP_ADD, "write-tag", 7, object, metadata);

      if (versioned) {
        rgw_cls_salad_outbox_entry unlink_event {
          .source = {.token = "unlink-tag", .bucket_name = "bucket",
                     .bucket_instance = "bucket-instance", .object_name = object.name,
                     .object_instance = object.instance,
                     .kind = rgw_cls_salad_source_work_kind::unlink}
        };
        unlink_event.mutations.append("canonical-removal");
        ASSERT_EQ(0, cls_rgw_bucket_unlink_instance(
          ioctx, bucket_oid, object, "unlink-tag", "write-tag", 8, false, 0, {}, &unlink_event));
      }

      const rgw_cls_salad_source_identity source {
        .token = "cleanup-tag", .bucket_name = "bucket", .bucket_instance = "bucket-instance",
        .object_name = object.name, .object_instance = object.instance,
        .kind = rgw_cls_salad_source_work_kind::remove
      };
      index_prepare(ioctx, bucket_oid, CLS_RGW_OP_DEL, source.token, object, {}, source);
      const rgw_cls_salad_outbox_entry no_op {.source = source, .apply_mutations = false};
      rgw_bucket_entry_ver version;
      version.pool = ioctx.get_id();
      version.epoch = 9;
      const auto complete_cleanup = [&] {
        ObjectWriteOperation completion;
        cls_rgw_bucket_complete_op(completion, CLS_RGW_OP_DEL, source.token, version, object,
          metadata, nullptr, false, cleanup ? RGW_BILOG_FLAG_VERSIONED_OP : 0, nullptr, {}, &no_op);
        return ioctx.operate(bucket_oid, &completion);
      };
      ASSERT_EQ(0, complete_cleanup());
      rgw_cls_salad_source_work_get_ret result;
      ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(ioctx, bucket_oid, source.token, result));
      ASSERT_TRUE(result.work);
      const bool harmless_cleanup = versioned && cleanup;
      EXPECT_EQ(harmless_cleanup ? rgw_cls_salad_source_work_state::no_op
                                 : rgw_cls_salad_source_work_state::invalidated, result.work->state);
      EXPECT_EQ(harmless_cleanup ? 0 : 1, result.partition.invalidation_generation);
      EXPECT_EQ(versioned ? 1 : 0, result.partition.event_high_water);
      EXPECT_EQ(harmless_cleanup ? "" : "no-op completion changed an admitted row",
                result.work->invalidation_reason);
      EXPECT_EQ(0, complete_cleanup());
    }
  }
}

TEST_P(TestClsRgw, salad_source_rejects_a_false_no_op)
{
  const std::string bucket_oid = "bucket-salad-source-false-no-op";
  const cls_rgw_obj_key object {"object", {}};

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_bucket_dir_entry_meta admitted_metadata;
  admitted_metadata.category = RGWObjCategory::Main;
  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "first-tag", object, "locator");
  index_complete(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "first-tag", 7, object,
    admitted_metadata);

  const std::string token = "replacement-tag";
  rgw_cls_salad_source_identity source {
    .token = token,
    .bucket_name = "bucket",
    .bucket_instance = "bucket-instance",
    .object_name = object.name
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object,
                {}, source);

  rgw_cls_salad_outbox_entry no_op {
    .source = source,
    .apply_mutations = false
  };
  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 8;
  rgw_bucket_dir_entry_meta excluded_metadata;
  excluded_metadata.category = RGWObjCategory::None;
  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, token, version, object, excluded_metadata,
    nullptr, false, 0, nullptr, {}, &no_op);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  rgw_cls_salad_source_work_get_ret result;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  ASSERT_TRUE(result.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::invalidated,
            result.work->state);
  EXPECT_EQ("no-op completion changed an admitted row",
            result.work->invalidation_reason);
  EXPECT_EQ(1, result.partition.invalidation_generation);
  EXPECT_EQ(result.partition.invalidation_generation,
            result.work->invalidation_generation);
}

TEST_P(TestClsRgw, salad_source_invalidates_completion_without_prepared_work)
{
  const std::string bucket_oid = "bucket-salad-source-unprepared";
  const cls_rgw_obj_key object {"object", {}};
  const std::string token = "complete-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object, "locator");

  const rgw_cls_salad_source_identity source {
    .token = token,
    .bucket_name = "bucket",
    .bucket_instance = "bucket-instance",
    .object_name = object.name,
    .locator = "locator"
  };
  rgw_cls_salad_outbox_entry outbox {
    .source = source
  };
  outbox.mutations.append("canonical-mutations");

  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 7;
  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, token, version, object, metadata,
    nullptr, false, 0, nullptr, "locator", &outbox);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  rgw_cls_salad_source_work_get_ret result;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  ASSERT_TRUE(result.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::invalidated,
            result.work->state);
  EXPECT_EQ("metadata source work was not assigned during prepare",
            result.work->invalidation_reason);
  EXPECT_EQ(result.partition.invalidation_generation,
            result.work->invalidation_generation);

  rgw_cls_salad_outbox_list_ret events;
  ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
    ioctx, bucket_oid, {}, 10, events));
  EXPECT_TRUE(events.records.empty());
}

TEST_P(TestClsRgw, salad_source_accepts_an_authoritative_no_op)
{
  const std::string bucket_oid = "bucket-salad-source-authoritative-no-op";
  const cls_rgw_obj_key object {"object", {}};

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_bucket_dir_entry_meta metadata;
  metadata.category = RGWObjCategory::Main;
  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "current-tag", object, {});
  index_complete(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "current-tag", 7, object,
    metadata);

  const std::string token = "stale-tag";
  const rgw_cls_salad_source_identity source {
    .token = token,
    .bucket_name = "bucket",
    .bucket_instance = "bucket-instance",
    .object_name = object.name
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object,
                {}, source);

  rgw_cls_salad_outbox_entry outbox {
    .source = source
  };
  outbox.mutations.append("canonical-mutations");
  rgw_bucket_entry_ver stale_version;
  stale_version.pool = ioctx.get_id();
  stale_version.epoch = 6;
  ObjectWriteOperation stale_complete;
  cls_rgw_bucket_complete_op(
    stale_complete, CLS_RGW_OP_ADD, token, stale_version, object,
    metadata, nullptr, false, 0, nullptr, {}, &outbox);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &stale_complete));

  rgw_cls_salad_source_work_get_ret result;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  ASSERT_TRUE(result.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::no_op, result.work->state);
  EXPECT_EQ(0, result.partition.invalidation_generation);
}

TEST_P(TestClsRgw, salad_source_replays_a_cancelled_operation)
{
  const std::string bucket_oid = "bucket-salad-source-cancel";
  const cls_rgw_obj_key object {"object", {}};
  const std::string token = "cancelled-tag";

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  const rgw_cls_salad_source_identity source {
    .token = token,
    .bucket_name = "bucket",
    .bucket_instance = "bucket-instance",
    .object_name = object.name
  };
  index_prepare(ioctx, bucket_oid, CLS_RGW_OP_ADD, token, object,
                {}, source);

  const auto cancel = [&] {
    ObjectWriteOperation operation;
    rgw_bucket_entry_ver version;
    rgw_bucket_dir_entry_meta metadata;
    cls_rgw_bucket_complete_op(
      operation, CLS_RGW_OP_CANCEL, token, version, object, metadata,
      nullptr, false, 0, nullptr);

    return ioctx.operate(bucket_oid, &operation);
  };
  ASSERT_EQ(0, cancel());
  EXPECT_EQ(0, cancel());

  rgw_cls_salad_source_work_get_ret result;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
    ioctx, bucket_oid, token, result));
  ASSERT_TRUE(result.work);
  EXPECT_EQ(rgw_cls_salad_source_work_state::no_op, result.work->state);
}

TEST_P(TestClsRgw, salad_source_invalidates_an_untracked_admitted_removal)
{
  const std::string bucket_oid = "bucket-salad-source-removed-row";
  const cls_rgw_obj_key removed {"removed-object", {}};
  const cls_rgw_obj_key replacement {"replacement-object", {}};

  ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

  rgw_bucket_dir_entry_meta removed_metadata;
  removed_metadata.category = RGWObjCategory::Main;
  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "removed-tag", removed, "locator");
  index_complete(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "removed-tag", 7, removed,
    removed_metadata);

  index_prepare(
    ioctx, bucket_oid, CLS_RGW_OP_ADD, "replacement-tag", replacement,
    "locator");
  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = 8;
  rgw_bucket_dir_entry_meta replacement_metadata;
  replacement_metadata.category = RGWObjCategory::None;
  std::list<cls_rgw_obj_key> remove_objs {removed};
  ObjectWriteOperation complete;
  cls_rgw_bucket_complete_op(
    complete, CLS_RGW_OP_ADD, "replacement-tag", version, replacement,
    replacement_metadata, &remove_objs, false, 0, nullptr);
  ASSERT_EQ(0, ioctx.operate(bucket_oid, &complete));

  rgw_cls_salad_source_work_list_ret work;
  ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_list(
    ioctx, bucket_oid, 0, 10, work));
  EXPECT_TRUE(work.work.empty());
  EXPECT_EQ(1, work.partition.invalidation_generation);
  EXPECT_EQ("completion removed another admitted row",
            work.partition.invalidation_reason);
}

TEST_P(TestClsRgw, salad_source_repair_publishes_only_an_asserted_index_state)
{
  for (const bool compact : {false, true}) {
    SCOPED_TRACE(compact ? "compact publication reply" : "legacy resolution");
    const std::string bucket_oid = compact ? "bucket-salad-source-repair-compact"
                                            : "bucket-salad-source-repair";
    const cls_rgw_obj_key previous {"object", "version-1"};
    const cls_rgw_obj_key current {"object", "version-2"};
    const std::string olh_tag = "olh-tag";

    ObjectWriteOperation initialize;
    cls_rgw_bucket_init_index(initialize);
    ASSERT_EQ(0, ioctx.operate(bucket_oid, &initialize));

    rgw_bucket_dir_entry_meta metadata;
    metadata.category = RGWObjCategory::Main;
    metadata.size = 1'024;
    index_prepare(
      ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, previous, {});
    index_complete(
      ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, 7, previous, metadata);
    index_prepare(
      ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, current, {});
    index_complete(
      ioctx, bucket_oid, CLS_RGW_OP_ADD, olh_tag, 8, current, metadata);

    const std::string token = "unlink-tag";
    rgw_cls_salad_outbox_entry outbox {
      .source = {
        .token = token,
        .bucket_name = "bucket",
        .bucket_instance = "bucket-instance",
        .object_name = current.name,
        .object_instance = current.instance,
        .kind = rgw_cls_salad_source_work_kind::unlink
      }
    };
    outbox.mutations.append("canonical-mutations");
    const rgw_zone_set zones;
    ASSERT_EQ(0, cls_rgw_bucket_unlink_instance(
      ioctx, bucket_oid, current, token, olh_tag, 9, false, 0, zones,
      &outbox));
    EXPECT_EQ(0, cls_rgw_bucket_unlink_instance(
      ioctx, bucket_oid, current, token, olh_tag, 9, false, 0, zones,
      &outbox));

    rgw_cls_salad_source_work_get_ret unresolved;
    ASSERT_EQ(0, cls_rgw_bucket_salad_source_work_get(
      ioctx, bucket_oid, token, unresolved));
    ASSERT_TRUE(unresolved.work);
    ASSERT_TRUE(unresolved.staged);
    EXPECT_EQ(rgw_cls_salad_source_work_state::awaiting_join,
              unresolved.work->state);

    rgw_cls_bi_entry encoded_current;
    ASSERT_EQ(0, cls_rgw_bi_get(
      ioctx, bucket_oid, BIIndexType::Instance, previous, &encoded_current));
    rgw_cls_salad_source_assertion assertion;
    auto encoded = std::cbegin(encoded_current.data);
    decode(assertion.entry, encoded);
    ASSERT_TRUE(assertion.entry.is_current());

    rgw_cls_salad_source_resolve_op resolution {
      .token = token,
      .resolution = rgw_cls_salad_source_resolution::publish,
      .event = *unresolved.staged,
      .assertion = assertion
    };
    ++resolution.assertion->entry.versioned_epoch;
    rgw_cls_salad_source_resolve_ret result;
    const auto publish_resolution = [&](librados::IoCtx& pool, const std::string& object,
                                        rgw_cls_salad_source_resolve_op& request,
                                        rgw_cls_salad_source_resolve_ret& outcome) {
      request.catalog_reply = compact;
      if (!compact) {
        return cls_rgw_bucket_salad_source_resolve(pool, object, request, outcome);
      }
      buffer::list input;
      buffer::list output;
      encode(request, input);
      auto method_status = 0;
      ObjectWriteOperation publication;
      publication.exec(cls::rgw::method::bucket_salad_source_resolve, input, &output, &method_status);
      const auto transport = pool.operate(object, &publication, librados::OPERATION_RETURNVEC);
      const auto status = transport < 0 ? transport : method_status;
      if (status < 0) {
        return status;
      }
      EXPECT_EQ(cls::rgw::salad::publication_reply_bytes, output.length());
      cls::rgw::salad::publication_reply reply;
      auto cursor = output.cbegin();
      decode(reply, cursor);
      EXPECT_TRUE(cursor.end());
      rgw_cls_salad_source_work_get_ret stored;
      const auto read_status = cls_rgw_bucket_salad_source_work_get(pool, object, request.token, stored);
      if (read_status < 0 || !stored.work) {
        return read_status < 0 ? read_status : -EIO;
      }
      EXPECT_EQ(stored.partition.work_high_water, reply.work_high_water);
      EXPECT_EQ(stored.partition.event_high_water, reply.event_high_water);
      EXPECT_EQ(stored.partition.invalidation_generation, reply.invalidation_generation);
      EXPECT_EQ(stored.work->position, reply.work_position);
      EXPECT_EQ(stored.work->attempts, reply.attempts);
      EXPECT_EQ(stored.work->event_position, reply.event_position);
      EXPECT_EQ(rgw_cls_salad_source_work_state::published, stored.work->state);
      outcome = {.partition = std::move(stored.partition), .work = std::move(*stored.work),
                 .replayed = reply.replayed};
      return 0;
    };
    EXPECT_EQ(-ECANCELED, publish_resolution(
      ioctx, bucket_oid, resolution, result));

    resolution.assertion = assertion;
    buffer::list encoded_olh_tag;
    encoded_olh_tag.append(olh_tag);
    ASSERT_EQ(0, cls_rgw_bucket_link_olh(
      ioctx, bucket_oid, current, encoded_olh_tag, false,
      "recreate-tag", &metadata, 8, ceph::real_time {}, true, false,
      zones));
    EXPECT_EQ(-ECANCELED, publish_resolution(
      ioctx, bucket_oid, resolution, result));
    ASSERT_EQ(0, cls_rgw_bucket_unlink_instance(
      ioctx, bucket_oid, current, "remove-recreated-tag", olh_tag,
      10, false, 0, zones));

    ASSERT_EQ(0, publish_resolution(
      ioctx, bucket_oid, resolution, result));
    EXPECT_EQ(rgw_cls_salad_source_work_state::published, result.work.state);
    EXPECT_FALSE(result.replayed);

    rgw_cls_salad_outbox_list_ret events;
    ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_list(
      ioctx, bucket_oid, {}, 10, events));
    ASSERT_EQ(1, events.records.size());
    EXPECT_EQ(2, events.records.front().event.exact_changes.size());
    EXPECT_EQ(rgw_cls_salad_current_action::set,
              events.records.front().event.current_action);

    ASSERT_EQ(0, publish_resolution(
      ioctx, bucket_oid, resolution, result));
    EXPECT_TRUE(result.replayed);

    rgw_cls_salad_outbox_ack_ret acknowledged;
    ASSERT_EQ(0, cls_rgw_bucket_salad_outbox_ack(
      ioctx, bucket_oid, events.records.front().marker, 10, acknowledged));
    ASSERT_EQ(0, publish_resolution(
      ioctx, bucket_oid, resolution, result));
    EXPECT_TRUE(result.replayed);
  }
}
