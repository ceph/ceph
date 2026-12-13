// Execute native OLH admission, head initialization, and index completion with storage interposed
#include "driver/rados/rgw_rados.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/attachment/rados/rgw_catalog_mutation.h"

#include <catch2/catch_test_macros.hpp>
#include <dlfcn.h>

#include <cerrno>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using mutation = RGWRados::Object::Delete::MutationState;
namespace operation = rgw::salad::operation;
using binding = operation::catalog_operation_binding;

enum class rpc { none, prepare, index, cancel };

struct effects final {
  RGWObjState state;
  std::optional<binding> catalog {
    binding {operation::catalog_store_id_for<operation::foundationdb_catalog_store>(), {31}}};
  std::vector<std::string> calls;
  std::vector<std::string> tokens;
  rpc pending_rpc = rpc::none;
  ceph::buffer::list *reply = nullptr;
  std::optional<uint64_t> epoch {43};
  std::string submitted_token;
  int prepare_status = 0;
  int state_status = 0;
  int head_status = 0;
  int index_status = 0;
  int publication_status = 0;
  int cancel_status = 0;
  unsigned head_conflicts = 0;
  unsigned head_writes = 0;
  unsigned shard_initializations = 0;
  unsigned head_refs = 0;
  unsigned publications = 0;
  bool malformed_epoch = false;
  bool malformed_frame = false;
  bool canonical = false;
};

effects observed;

template <typename Value>
Value decoded(const ceph::buffer::list& bytes)
{
  Value value;
  auto cursor = bytes.cbegin();
  decode(value, cursor);
  CHECK(cursor.end());
  return value;
}

void inspect(const std::string_view method, ceph::buffer::list& input,
             ceph::buffer::list *output)
{
  if ("bucket_salad_catalog_guard" == method) {
    const auto guard = decoded<rgw_cls_salad_catalog_guard_op>(input);
    CHECK(31 == guard.expected_generation);
  }
  if ("bucket_prepare_op" == method) {
    const auto request = decoded<rgw_cls_obj_prepare_op>(input);
    REQUIRE(request.salad_source.has_value());
    CHECK(17 == static_cast<unsigned char>(input.front()[0]));
    CHECK(request.require_catalog_reply);
    CHECK(request.tag == request.salad_source->token);
    CHECK("object" == request.key.name);
    CHECK("version" == request.key.instance);
    CHECK("tenant" == request.salad_source->tenant);
    CHECK("bucket" == request.salad_source->bucket_name);
    CHECK("instance" == request.salad_source->bucket_instance);
    const auto kind = CLS_RGW_OP_UNLINK_INSTANCE == request.op
      ? rgw_cls_salad_source_work_kind::unlink : rgw_cls_salad_source_work_kind::link;
    CHECK(kind == request.salad_source->kind);
    observed.tokens.push_back(request.tag);
    observed.pending_rpc = rpc::prepare;
  }
  if ("bucket_link_olh" == method) {
    const auto request = decoded<rgw_cls_link_olh_op>(input);
    observed.canonical = request.catalog_reply;
    observed.submitted_token = request.op_tag;
    REQUIRE(request.salad_outbox.has_value() == observed.catalog.has_value());
    if (request.salad_outbox) {
      CHECK(request.op_tag == request.salad_outbox->source.token);
    }
    observed.pending_rpc = rpc::index;
    observed.reply = output;
  }
  if ("bucket_unlink_instance" == method) {
    const auto request = decoded<rgw_cls_unlink_instance_op>(input);
    observed.canonical = request.catalog_reply;
    observed.submitted_token = request.op_tag;
    REQUIRE(request.salad_outbox.has_value() == observed.catalog.has_value());
    if (request.salad_outbox) {
      CHECK(request.op_tag == request.salad_outbox->source.token);
    }
    observed.pending_rpc = rpc::index;
    observed.reply = output;
  }
  if ("bucket_complete_op" == method) {
    const auto request = decoded<rgw_cls_obj_complete_op>(input);
    CHECK(CLS_RGW_OP_CANCEL == request.op);
    REQUIRE_FALSE(observed.tokens.empty());
    CHECK(observed.tokens.back() == request.op_tag);
    CHECK_FALSE(request.salad_outbox.has_value());
    CHECK_FALSE(request.log_op);
    observed.pending_rpc = rpc::cancel;
  }
}

} // namespace

void librados::ObjectOperation::exec_impl(
  const char *class_name, const char *method, ceph::buffer::list& input)
{
  if (std::string_view {class_name} == "rgw") {
    inspect(method, input, nullptr);
  }
  using function_type = void (*)(librados::ObjectOperation *, const char *, const char *,
                                ceph::buffer::list&);
  const auto native = reinterpret_cast<function_type>(dlsym(RTLD_NEXT, SALAD_OLH_EXEC_NAME));
  REQUIRE(native);
  native(this, class_name, method, input);
}

void librados::ObjectOperation::exec_impl(
  const char *class_name, const char *method, ceph::buffer::list& input,
  ceph::buffer::list *output, int *status)
{
  if (std::string_view {class_name} == "rgw") {
    inspect(method, input, output);
  }
  using function_type = void (*)(librados::ObjectOperation *, const char *, const char *,
                                ceph::buffer::list&, ceph::buffer::list *, int *);
  const auto native = reinterpret_cast<function_type>(dlsym(RTLD_NEXT, SALAD_OLH_OUTPUT_NAME));
  REQUIRE(native);
  native(this, class_name, method, input, output, status);
}

librados::Rados *RGWRados::get_rados_handle()
{
  static librados::Rados cluster;
  return &cluster;
}

namespace rgw::salad::attachment {

auto catalog_binding_for_object(
  const DoutPrefixProvider&, optional_yield, librados::Rados&, RGWSI_Zone&,
  const RGWBucketInfo&, const rgw_obj&, rgw_rados_ref *)
  -> std::expected<std::optional<binding>, int>
{
  observed.calls.emplace_back("admit");
  return observed.catalog;
}

int apply_catalog_mutation(catalog_mutation_request request) noexcept
{
  ++observed.publications;
  observed.calls.emplace_back("publish");
  CHECK(31 == request.binding.generation.value);
  CHECK("frozen-source" == request.source_object);
  CHECK(9 == request.source_partition);
  CHECK(observed.submitted_token == request.token);
  CHECK(request.completion);
  if (!request.completion) {
    return -EIO;
  }
  CHECK((observed.epoch ? 9u : 1u) == request.completion_prefix_bytes);
  auto cursor = request.completion->cbegin(request.completion_prefix_bytes);
  try {
    cls::rgw::salad::completion_reply completion;
    completion.decode(cursor);
    CHECK(cursor.end());
    CHECK(73 == completion.event_position);
  } catch (const ceph::buffer::error&) {
    CHECK(observed.malformed_frame);
    return -EIO;
  }
  return observed.publication_status;
}

} // namespace rgw::salad::attachment

int RGWRados::BucketShard::init(
  const DoutPrefixProvider *, const RGWBucketInfo& info, const rgw_obj&, optional_yield)
{
  ++observed.shard_initializations;
  bucket = info.bucket;
  shard_id = 9;
  bucket_obj.obj.oid = "frozen-source";
  return 0;
}

int RGWRados::BucketShard::init(
  const rgw_bucket& bucket, const rgw_obj& object, RGWBucketInfo *,
  const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWBucketInfo info;
  info.bucket = bucket;
  return init(dpp, info, object, y);
}

int RGWRados::get_obj_head_ref(
  const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj&, rgw_rados_ref *)
{
  ++observed.head_refs;
  return 0;
}

int RGWRados::get_obj_state(
  const DoutPrefixProvider *, RGWObjectCtx *, RGWBucketInfo&, const rgw_obj&,
  RGWObjState **state, RGWObjManifest **manifest, bool, optional_yield, bool)
{
  observed.calls.emplace_back("state");
  *state = &observed.state;
  *manifest = nullptr;
  return observed.state_status;
}

int RGWRados::obj_operate(
  const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj&,
  librados::ObjectWriteOperation&&, optional_yield)
{
  observed.calls.emplace_back("head");
  ++observed.head_writes;
  const auto result = observed.head_writes <= observed.head_conflicts
    ? -ECANCELED : observed.head_status;
  if (result < 0) {
    observed.state = {};
  }
  return result;
}

int rgw_rados_operate(
  const DoutPrefixProvider *, librados::IoCtx&, const std::string& oid,
  librados::ObjectWriteOperation&&, optional_yield, int flags, const jspan_context *, version_t *)
{
  CHECK("frozen-source" == oid);
  const auto current = std::exchange(observed.pending_rpc, rpc::none);
  if (rpc::prepare == current) {
    observed.calls.emplace_back("prepare");
    return observed.prepare_status;
  }
  if (rpc::cancel == current) {
    observed.calls.emplace_back("cancel");
    return observed.cancel_status;
  }
  REQUIRE(rpc::index == current);
  observed.calls.emplace_back("index");
  CHECK(librados::OPERATION_RETURNVEC == flags);
  REQUIRE(observed.reply);
  if (observed.index_status < 0) {
    return observed.index_status;
  }
  if (observed.canonical) {
    if (observed.malformed_epoch) {
      return 0;
    }
    cls::rgw::salad::encode_olh_epoch(observed.epoch, true, *observed.reply);
    if (observed.malformed_frame) {
      return 0;
    }
    REQUIRE(0 == cls::rgw::salad::encode_completion_reply(
      rgw_cls_salad_source_work_state::published, 73, {}, 64, *observed.reply));
    return 0;
  }
  encode(observed.epoch.value_or(43), *observed.reply);
  return 0;
}

void RGWRados::olh_cancel_modification(
  const DoutPrefixProvider *, const RGWBucketInfo&, RGWObjState&, const rgw_obj&,
  const std::string&, optional_yield)
{
  observed.calls.emplace_back("head-cancel");
}

int RGWRados::update_olh(
  const DoutPrefixProvider *, RGWObjectCtx&, RGWObjState *, RGWBucketInfo&,
  const rgw_obj&, optional_yield, rgw_zone_set *, bool, bool, bool)
{
  observed.calls.emplace_back("update");
  return 0;
}

namespace {

struct native_rados final : RGWRados {
  native_rados(CephContext& context, RGWSI_Zone& zone) {
    set_context(&context);
    svc.zone = &zone;
    salad_metadata_journal = true;
  }
  void journal(const bool enabled) { salad_metadata_journal = enabled; }
};

struct fixture final {
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWSI_Zone zone {&context, nullptr, nullptr};
  native_rados rados {context, zone};
  RGWBucketInfo bucket;
  RGWObjectCtx objects {nullptr};

  fixture() {
    observed = {};
    REQUIRE(0 == context._conf.set_val("debug_rgw", "0/0"));
    bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
  }

  int apply(const unsigned kind, mutation *outcome) {
    const rgw_obj object {bucket.bucket, rgw_obj_key {"object", "version"}};
    rgw_bucket_dir_entry_meta meta;
    meta.category = RGWObjCategory::Main;
    if (2 == kind) {
      return rados.unlink_obj_instance(&dpp, objects, bucket, object, 17,
        null_yield, 0, false, nullptr, false, false, true, outcome);
    }
    return rados.set_olh(&dpp, objects, bucket, object, 1 == kind, &meta, 17,
      {}, false, null_yield, nullptr, false, true, outcome);
  }
};

} // namespace

TEST_CASE("OLH strict module admission precedes every head read and write",
          "[rgw][salad][olh][submission][admission]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const auto error : {-EOPNOTSUPP, -EINVAL, -ESTALE, -ERR_BUSY_RESHARDING, -ETIMEDOUT}) {
      fixture scenario;
      observed.prepare_status = error;
      auto outcome = mutation::not_committed;
      CHECK(error == scenario.apply(kind, &outcome));
      CHECK(mutation::not_committed == outcome);
      CHECK(std::vector<std::string> {"admit", "prepare"} == observed.calls);
      CHECK(1 == observed.shard_initializations);
      CHECK(0 == observed.head_writes);
    }
  }
}

TEST_CASE("OLH canonical delivery borrows its result on the admitted source shard",
          "[rgw][salad][olh][submission][canonical]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const auto epoch : {std::optional<uint64_t> {0}, {43}, {}}) {
      fixture scenario;
      observed.epoch = epoch;
      auto outcome = mutation::not_committed;
      CHECK(0 == scenario.apply(kind, &outcome));
      CHECK(mutation::committed == outcome);
      CHECK(std::vector<std::string> {"admit", "prepare", "state", "head", "index", "publish"}
            == observed.calls);
      CHECK(observed.canonical);
      CHECK(1 == observed.shard_initializations);
      CHECK(0 == observed.head_refs);
      CHECK(observed.tokens.back() == observed.submitted_token);
      CHECK(observed.state.attrset.contains(
        std::string {RGW_ATTR_OLH_PENDING_PREFIX} + observed.submitted_token));
    }
  }
}

TEST_CASE("OLH closes only definitely uncommitted head attempts before readmission",
          "[rgw][salad][olh][submission][cancel]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    fixture scenario;
    observed.head_conflicts = 1;
    auto outcome = mutation::not_committed;
    // Return the same layout; a second initialization is allowed only for a fresh closed attempt:
    CHECK(0 == scenario.apply(kind, &outcome));
    CHECK(mutation::committed == outcome);
    CHECK(std::vector<std::string> {"admit", "prepare", "state", "head", "cancel",
          "prepare", "state", "head", "index", "publish"} == observed.calls);
    REQUIRE(2 == observed.tokens.size());
    CHECK(observed.tokens[0] != observed.tokens[1]);
  }
}

TEST_CASE("OLH timeout or post-head index failure retains the physical pending work",
          "[rgw][salad][olh][submission][unknown]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const bool head_timeout : {false, true}) {
      for (const bool receipt : {false, true}) {
        fixture scenario;
        observed.head_status = head_timeout ? -ETIMEDOUT : 0;
        observed.index_status = -ECANCELED;
        auto outcome = mutation::not_committed;
        CHECK((head_timeout ? -ETIMEDOUT : -ECANCELED) ==
              scenario.apply(kind, receipt ? &outcome : nullptr));
        CHECK(1 == observed.head_writes);
        CHECK(0 == observed.publications);
        CHECK((head_timeout
          ? std::vector<std::string> {"admit", "prepare", "state", "head"}
          : std::vector<std::string> {"admit", "prepare", "state", "head", "index"})
          == observed.calls);
        if (receipt) {
          CHECK(mutation::indeterminate == outcome);
        }
      }
    }
  }
}

TEST_CASE("OLH replay skips physical head work and publication errors never readmit it",
          "[rgw][salad][olh][submission][replay]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const bool replay : {false, true}) {
      for (const auto error : {0, -ECANCELED, -ETIMEDOUT}) {
        fixture scenario;
        observed.prepare_status = replay ? -EALREADY : 0;
        observed.publication_status = error;
        auto outcome = mutation::not_committed;
        CHECK(error == scenario.apply(kind, &outcome));
        CHECK((error ? mutation::publication_pending : mutation::committed) == outcome);
        CHECK((replay ? 0u : 1u) == observed.head_writes);
        CHECK((replay
          ? std::vector<std::string> {"admit", "prepare", "index", "publish"}
          : std::vector<std::string> {"admit", "prepare", "state", "head", "index", "publish"})
          == observed.calls);
      }
    }
  }
}

TEST_CASE("OLH acknowledged malformed results retain publication pending status",
          "[rgw][salad][olh][submission][malformed]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const bool bad_epoch : {false, true}) {
      fixture scenario;
      observed.malformed_epoch = bad_epoch;
      observed.malformed_frame = !bad_epoch;
      auto outcome = mutation::not_committed;
      CHECK(-EIO == scenario.apply(kind, &outcome));
      CHECK(mutation::publication_pending == outcome);
      CHECK(1 == observed.head_writes);
      CHECK((bad_epoch ? 0u : 1u) == observed.publications);
    }
  }
}

TEST_CASE("OLH failed replay transport cannot erase the previously completed outcome",
          "[rgw][salad][olh][submission][replay][unknown]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const auto error : {-ECANCELED, -EIO, -ETIMEDOUT, -ERR_BUSY_RESHARDING}) {
      fixture scenario;
      observed.prepare_status = -EALREADY;
      observed.index_status = error;
      auto outcome = mutation::not_committed;
      CHECK(error == scenario.apply(kind, &outcome));
      CHECK(mutation::indeterminate == outcome);
      CHECK(std::vector<std::string> {"admit", "prepare", "index"} == observed.calls);
      CHECK(0 == observed.head_writes);
      CHECK(1 == observed.shard_initializations);
    }
  }
}

TEST_CASE("OLH known pre-head failures cancel once and failed cancellation cannot readmit",
          "[rgw][salad][olh][submission][cancel][failure]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    for (const bool state_failure : {false, true}) {
      for (const auto cancel_status : {0, -ETIMEDOUT}) {
        fixture scenario;
        observed.state_status = state_failure ? -EIO : 0;
        observed.head_status = state_failure ? 0 : -ECANCELED;
        observed.cancel_status = cancel_status;
        // A successful cancellation permits retry only after a head conflict:
        observed.head_conflicts = state_failure ? 0 : 1;
        if (!state_failure && 0 == cancel_status) {
          continue;
        }
        auto outcome = mutation::not_committed;
        CHECK((cancel_status ? cancel_status : -EIO) == scenario.apply(kind, &outcome));
        CHECK(mutation::not_committed == outcome);
        CHECK((state_failure ? 0u : 1u) == observed.head_writes);
        CHECK(1 == observed.tokens.size());
        CHECK("cancel" == observed.calls.back());
        CHECK(0 == observed.publications);
      }
    }
  }
}

TEST_CASE("RADOS OLH keeps native submission without strict intent or canonical publication",
          "[rgw][salad][olh][submission][rados]")
{
  for (const auto kind : {0u, 1u, 2u}) {
    fixture scenario;
    observed.catalog.reset();
    scenario.rados.journal(false);
    auto outcome = mutation::not_committed;
    CHECK(0 == scenario.apply(kind, &outcome));
    CHECK(mutation::committed == outcome);
    CHECK(std::vector<std::string> {"admit", "state", "head", "index"} == observed.calls);
    CHECK_FALSE(observed.canonical);
    CHECK(0 == observed.head_refs);
  }
}

TEST_CASE("Direct native OLH index callers retain data-pool setup",
          "[rgw][salad][olh][submission][rados][admin]")
{
  for (const bool unlink : {false, true}) {
    fixture scenario;
    observed.catalog.reset();
    scenario.rados.journal(false);
    const rgw_obj object {scenario.bucket.bucket, rgw_obj_key {"object", "version"}};
    const std::string tag {"direct-index-operation"};
    auto outcome = mutation::not_committed;
    const auto status = unlink
      ? scenario.rados.bucket_index_unlink_instance(
          &scenario.dpp, scenario.bucket, object, tag, "olh-tag", 17, null_yield,
          0, nullptr, false, &outcome)
      : scenario.rados.bucket_index_link_olh(
          &scenario.dpp, scenario.bucket, observed.state, object, false, tag, nullptr,
          17, {}, false, null_yield, nullptr, false, &outcome);
    CHECK(0 == status);
    CHECK(mutation::committed == outcome);
    CHECK(1 == observed.head_refs);
    CHECK(0 == observed.head_writes);
  }
}
