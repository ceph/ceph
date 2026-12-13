// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/include/operation/object_access.h"

#include <array>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <limits>
#include <memory>
#include <meta>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include "common/dout.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "services/svc_zone.h"
#include "rgw_auth.h"
#include "rgw_aio_throttle.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest_s3.h"
#include "rgw_sal_filter.h"
#include "salad/attachment/rados/rgw_object_copy.h"
#include "salad/implementation/request_preparation.h"

namespace op = rgw::salad::operation;

namespace integration = rgw::salad::integration;

static_assert(std::is_same_v<rgw::DataProcessorFactory, rgw::sal::DataProcessorFactory>);
static_assert(!std::is_copy_constructible_v<integration::rados_object_copy_source>);
static_assert(std::is_nothrow_move_constructible_v<integration::rados_object_copy_source>);


namespace {

struct source_effect final {
  const rgw::sal::Attrs *destination_attrs = nullptr;
  unsigned destination_policy_decodes = 0;
  unsigned observations = 0;
  int error = 0;
  bool exists = true;
  bool throws = false;
  unsigned prepares = 0;
  unsigned iterations = 0;
  int prepare_error = 0;
  int iterate_error = 0;
  bool read_throws = false;
  bool cloud_tiered = false;
  unsigned bucket_reads = 0;
  int bucket_error = 0;
  rgw::mutation_state copy_mutation = rgw::mutation_state::committed;
  int copy_error = 0;
  bool copy_throws = false;
  std::optional<integration::rados_request_resources> bucket_resources;
  std::string requested_version;
  RGWObjectCtx *context = nullptr;
  RGWObjStateManifest *snapshot = nullptr;
};

source_effect effect;

struct fixture final {
  CephContext ceph_context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&ceph_context, ceph_subsys_rgw};
  RGWRados rados;
  CephContext *prior_global_context =
    std::exchange(::TOPNSPC::global::g_ceph_context, &ceph_context);

public:
  fixture()
  {
    rados.set_context(&ceph_context);
    effect = {};
  }

  ~fixture()
  {
    ::TOPNSPC::global::g_ceph_context = prior_global_context;
  }

  auto source(const std::string& version = {})
  {
    integration::rados_request_resources resources;
    resources.bucket.bucket = rgw_bucket {"tenant", "source", "instance"};
    resources.bucket_attrs["bucket-snapshot"].append("retained");
    effect.requested_version = version;

    return integration::rados_object_copy_source {
      rados, std::move(resources), rgw_obj_key {"source-key", version}
    };
  }
};

} // namespace

extern "C" auto SALAD_COPY_SOURCE_POLICY_REAL(
  CephContext*, const rgw::sal::Attrs&, const std::string&)
  -> boost::optional<rgw::IAM::Policy>;

extern "C" auto SALAD_COPY_SOURCE_POLICY_WRAPPER(
  CephContext *context, const rgw::sal::Attrs& attrs, const std::string& tenant)
  -> boost::optional<rgw::IAM::Policy>
{
  if (&attrs == effect.destination_attrs) {
    ++effect.destination_policy_decodes;
  }
  return SALAD_COPY_SOURCE_POLICY_REAL(context, attrs, tenant);
}

// Replace native bucket/observation effects at link time. The owning source,
// selection, error handling and move operations execute their production code.
extern "C" auto SALAD_COPY_SOURCE_BUCKET_WRAPPER(
  const DoutPrefixProvider&, RGWRados&, const rgw_bucket& requested,
  optional_yield) noexcept -> std::expected<integration::rados_request_resources, int>
{
  ++effect.bucket_reads;
  if (effect.bucket_error) { return std::unexpected {effect.bucket_error}; }
  CHECK(effect.bucket_resources.has_value());
  if (!effect.bucket_resources) { return std::unexpected {-EIO}; }
  CHECK(effect.bucket_resources->bucket.bucket.name == requested.name);
  CHECK(effect.bucket_resources->bucket.bucket.tenant == requested.tenant);
  return *effect.bucket_resources;
}

extern "C" int SALAD_COPY_SOURCE_READ_WRAPPER(
  RGWRados *, const DoutPrefixProvider *, RGWObjectCtx *context,
  RGWBucketInfo& bucket, const rgw_obj& requested,
  RGWObjStateManifest **snapshot, const bool follow_current,
  optional_yield, bool, const rgw_placement_rule *)
{
  ++effect.observations;
  CHECK(follow_current);
  CHECK("source" == bucket.bucket.name);
  CHECK("source-key" == requested.key.name);
  CHECK(effect.requested_version == requested.key.instance);
  CHECK(context->get_state(requested)->state.is_atomic);
  CHECK(context->get_state(requested)->state.prefetch_data);

  if (effect.throws) {
    throw std::runtime_error {"native source failure"};
  }
  if (0 > effect.error) {
    return effect.error;
  }

  const rgw_obj selected {bucket.bucket, rgw_obj_key {
    "source-key", requested.key.instance.empty() ? "selected" : requested.key.instance
  }};
  effect.context = context;
  effect.snapshot = context->get_state(selected);
  auto& state = effect.snapshot->state;
  state.obj = selected;
  state.exists = effect.exists;
  state.size = 37;
  state.accounted_size = 101;
  state.mtime = ceph::real_time {std::chrono::seconds {42}};
  state.attrset["source-attribute"].append("original");
  state.attrset[RGW_ATTR_ETAG].append("source-etag");
  effect.snapshot->manifest.emplace();
  if (effect.cloud_tiered) { effect.snapshot->manifest->set_tier_type("cloud-s3"); }
  *snapshot = effect.snapshot;

  return 0;
}

extern "C" int SALAD_COPY_SOURCE_PREPARE_WRAPPER(
  RGWRados::Object::Read *operation, optional_yield, const DoutPrefixProvider *)
{
  ++effect.prepares;
  CHECK(effect.context == &operation->source->get_ctx());
  CHECK(effect.snapshot->state.obj == operation->source->get_obj());
  CHECK(effect.snapshot->state.is_atomic);
  if (effect.read_throws) { throw std::runtime_error {"native read failure"}; }
  return effect.prepare_error;
}

extern "C" int SALAD_COPY_SOURCE_ITERATE_WRAPPER(
  RGWRados::Object::Read *operation, const DoutPrefixProvider *,
  const std::int64_t first, const std::int64_t last,
  RGWGetDataCB *callback, optional_yield)
{
  ++effect.iterations;
  CHECK(effect.context == &operation->source->get_ctx());
  CHECK(effect.snapshot->state.obj == operation->source->get_obj());
  if (effect.iterate_error) { return effect.iterate_error; }
  const auto data = std::string_view {"selected bytes"}.substr(first, last - first + 1);
  bufferlist chunk;
  chunk.append(data);
  const auto ret = callback->handle_data(chunk, 0, chunk.length());
  return ret < 0 ? ret : 0;
}

namespace {

struct source_callback final : RGWGetObj_Filter {
  std::string bytes;
  int error = 0;

  source_callback() = default;
  source_callback(const source_callback&) = delete;

  int handle_data(bufferlist& data, const off_t offset, const off_t length) override
  {
    if (error) { return error; }
    bytes += data.to_str().substr(offset, length);
    return length;
  }
};

} // namespace

TEST_CASE("Copy byte ranges borrow the callback and retain one selected source across moves",
          "[rgw][salad][copy][read]")
{
  fixture scenario;
  auto source = scenario.source();
  source_callback callback;
  REQUIRE(0 == source.read(scenario.dpp, 0, 7, callback, null_yield));
  const auto& selected = source.observation().object;
  auto retained = std::move(source);
  REQUIRE(0 == retained.read(scenario.dpp, 8, 13, callback, null_yield));
  CHECK(&selected == &retained.observation().object);
  CHECK(1 == effect.observations);
  CHECK(2 == effect.prepares);
  CHECK(2 == effect.iterations);
  CHECK("selected bytes" == callback.bytes);
}

TEST_CASE("Copy byte-read errors preserve the selected source without retrying another head",
          "[rgw][salad][copy][read][errors]")
{
  fixture scenario;
  auto source = scenario.source();
  source_callback callback;
  int expected = -EIO;
  unsigned prepares = 1;
  unsigned iterations = 0;
  SECTION("Source observation failed") { effect.error = expected = -ETIMEDOUT; prepares = 0; }
  SECTION("Cloud-tiered data cannot be streamed from native RADOS") {
    effect.cloud_tiered = true; expected = -ERR_INVALID_OBJECT_STATE; prepares = 0;
  }
  SECTION("Native preparation failed") { effect.prepare_error = expected = -ECANCELED; }
  SECTION("Native iteration failed") { effect.iterate_error = expected = -ETIMEDOUT; iterations = 1; }
  SECTION("The borrowed callback rejected data") { callback.error = expected = -ECANCELED; iterations = 1; }
  SECTION("A native read threw") { effect.read_throws = true; }
  CHECK(expected == source.read(scenario.dpp, 0, 7, callback, null_yield));
  CHECK(1 == effect.observations);
  CHECK(prepares == effect.prepares);
  CHECK(iterations == effect.iterations);
  CHECK(callback.bytes.empty());
}

TEST_CASE("Copy source owns one selected native observation across moves",
          "[rgw][salad][copy][ownership]")
{
  for (const auto& version : std::array<std::string, 3> {"", "null", "version"}) {
    fixture scenario;
    auto source = scenario.source(version);
    auto moved = std::move(source);
    REQUIRE(0 == moved.observe(scenario.dpp, null_yield));
    const auto snapshot = moved.observation();
    const auto& attrs = snapshot.attrs;
    auto retained = std::move(moved);

    REQUIRE(0 == retained.observe(scenario.dpp, null_yield));
    CHECK(1 == effect.observations);
    CHECK(effect.context == &retained.context());
    CHECK(&snapshot.object == &retained.observation().object);
    CHECK(&attrs == &retained.observation().attrs);
    CHECK((version.empty() ? "selected" : version) == snapshot.object.key.instance);
    CHECK(37 == snapshot.size);
    CHECK(101 == snapshot.accounted_size);
    CHECK(effect.snapshot->state.is_atomic);
    CHECK(effect.snapshot->manifest.has_value());
    CHECK("original" == attrs.at("source-attribute").to_str());
    CHECK("retained" == retained.resources().bucket_attrs.at("bucket-snapshot").to_str());
  }
}

TEST_CASE("Copy source reports missing heads, backend errors and exceptions",
          "[rgw][salad][copy][errors]")
{
  fixture scenario;
  auto source = scenario.source();
  int expected = -ENOENT;

  SECTION("missing head") {
    effect.exists = false;
  }
  SECTION("backend failure") {
    expected = effect.error = -ETIMEDOUT;
  }
  SECTION("exception") {
    effect.throws = true;
    expected = -EIO;
  }

  CHECK(expected == source.observe(scenario.dpp, null_yield));
  CHECK(1 == effect.observations);
}

namespace {

struct copy_transform final : rgw::DataProcessorFactory {
  auto set_writer(rgw::DataProcessor&, rgw::sal::Attrs&,
                  const DoutPrefixProvider *, optional_yield)
    -> std::expected<std::reference_wrapper<RGWGetObj_Filter>, int> override
  {
    FAIL("The replaced native copy effect must not bind stream filters");
    return std::unexpected {-EIO};
  }

  bool need_copy_data() override { return false; }
};

} // namespace

extern "C" int SALAD_COPY_SOURCE_EXECUTE_WRAPPER(
  RGWRados *, RGWObjectCtx& source_context, RGWObjectCtx& destination_context,
  const ACLOwner&, const rgw_user&, req_info *, const rgw_zone_id&,
  const rgw_obj& destination, const rgw_obj& source,
  RGWBucketInfo&, RGWBucketInfo& source_bucket,
  const rgw_placement_rule&, ceph::real_time *, ceph::real_time *mtime,
  const ceph::real_time *, const ceph::real_time *, bool,
  const char *if_match, const char *, const char *dest_if_match,
  const char *dest_if_nomatch, RGWRados::AttrsMod, bool,
  rgw::sal::Attrs& attrs, RGWObjCategory, uint64_t, ceph::real_time,
  std::string *, std::string *tag, std::string *etag,
  void (*)(off_t, void *), void *, rgw::DataProcessorFactory *,
  const DoutPrefixProvider *, optional_yield, jspan_context&,
  rgw::mutation_state *mutation)
{
  CHECK(nullptr == dest_if_match);
  CHECK(nullptr == dest_if_nomatch);
  CHECK(effect.context == &source_context);
  CHECK(&source_context != &destination_context);
  CHECK(&effect.snapshot->state.obj == &source);
  CHECK("source" == source_bucket.bucket.name);
  CHECK("destination" == destination.key.name);
  CHECK("destination-version" == destination.key.instance);
  CHECK("retained-condition" == std::string_view {if_match});
  CHECK("retained-operation" == *tag);
  CHECK("final-attrs" == attrs.at("destination-attribute").to_str());
  CHECK(effect.snapshot->state.is_atomic);
  *mutation = effect.copy_mutation;
  *mtime = ceph::real_time {std::chrono::seconds {42}};
  *etag = "retained-etag";

  if (effect.copy_throws) { throw std::runtime_error {"native copy failure"}; }
  return effect.copy_error;
}

TEST_CASE("Copy session retains one selected source across owner and session moves",
          "[rgw][salad][copy][ownership]")
{
  const auto mutation = GENERATE(rgw::mutation_state::not_committed,
    rgw::mutation_state::indeterminate, rgw::mutation_state::committed,
    rgw::mutation_state::publication_pending);
  const auto error = GENERATE(0, -EIO, -ETIMEDOUT);
  const auto throws = GENERATE(false, true);
  for (const auto& version : std::array<std::string, 3> {"", "null", "version"}) {
    fixture scenario;
    effect.copy_mutation = mutation;
    effect.copy_error = error;
    effect.copy_throws = throws;
    auto source = scenario.source(version);
    REQUIRE(0 == source.observe(scenario.dpp, null_yield));

    RGWBucketInfo destination_bucket;
    destination_bucket.bucket = rgw_bucket {"tenant", "destination", "instance"};
    rgw_obj_key destination {"destination", "destination-version"};
    const ACLOwner owner;
    const rgw_placement_rule placement;
    rgw::sal::Attrs attrs;
    std::string condition {"retained-condition"};
    std::string operation_tag {"retained-operation"};
    jspan_context trace {false, false};
    copy_transform transform;

    auto prepared = integration::prepare_rados_object_copy(scenario.dpp, {
      .source = source,
      .destination_bucket = destination_bucket,
      .destination_object = destination,
      .destination_owner = owner,
      .destination_placement = placement,
      .destination_attrs = attrs,
      .source_conditions = {.if_match = condition},
      .transform = transform,
      .operation_tag = operation_tag,
      .trace = trace
    });
    REQUIRE(prepared);
    auto retained_source = std::move(source);
    auto retained_session = std::move(*prepared);
    destination = rgw_obj_key {"changed", "changed-version"};
    condition = "changed-condition";
    operation_tag = "changed-operation";
    attrs["destination-attribute"].append("final-attrs");

    const auto outcome = std::move(retained_session).execute(scenario.dpp, null_yield);
    const auto expected_error = throws ? -EIO : error;
    if (rgw::mutation_state::committed == mutation) {
      REQUIRE(outcome);
      CHECK("destination" == outcome->object.name);
      CHECK("destination-version" == outcome->object.instance);
      CHECK("retained-etag" == outcome->etag);
      CHECK(101 == outcome->size); // The selected source owns its logical size.
      CHECK(outcome->post_commit_error ==
        (expected_error < 0 ? std::optional {expected_error} : std::nullopt));
    } else {
      REQUIRE_FALSE(outcome);
      CHECK((expected_error < 0 ? expected_error : -EIO) == outcome.error().code);
      const auto kind = throws || rgw::mutation_state::not_committed != mutation
        ? op::mutation_failure_kind::indeterminate
        : op::mutation_failure_kind::not_committed;
      CHECK(kind == outcome.error().kind);
    }
    REQUIRE(0 == retained_source.observe(scenario.dpp, null_yield));
    CHECK(1 == effect.observations);
  }
}

namespace {

consteval std::meta::info zone_field(const std::string_view name)
{
  for (const auto member : std::meta::nonstatic_data_members_of(
         ^^RGWSI_Zone, std::meta::access_context::unchecked())) {
    if (name == std::meta::identifier_of(member)) {
      return member;
    }
  }
  throw "Required native zone member is absent";
}

class source_handler final : public RGWHandler {
public:
  int read_permissions(RGWOp *, optional_yield) override { return 0; }
  int authorize(const DoutPrefixProvider *, optional_yield) override { return 0; }
  int postauth_init(optional_yield) override { return 0; }
  bool supports_quota() override { return false; }
};

class source_driver final : public rgw::sal::FilterDriver {
  unsigned loads = 0;
  unsigned bindings = 0;

public:
  source_driver() : FilterDriver(nullptr) {}

  int load_bucket(const DoutPrefixProvider *, const rgw_bucket&,
                  std::unique_ptr<rgw::sal::Bucket> *, optional_yield) override
  {
    ++loads;

    return -EIO;
  }

  std::unique_ptr<rgw::sal::Bucket> get_bucket(const RGWBucketInfo& info) override
  {
    ++bindings;

    return std::make_unique<rgw::sal::RadosBucket>(nullptr, info);
  }

  unsigned source_loads() const { return loads; }
  unsigned source_bindings() const { return bindings; }
};

class source_copy_op final : public RGWCopyObj {
  int parameter_error = 0;

public:
  explicit source_copy_op(const int parameter_error) : parameter_error(parameter_error) {}

  int get_params(optional_yield) override { return parameter_error; }
  void send_response() override {}
  bool owns_native_source() const { return native_source.has_value(); }
  const rgw::sal::Bucket *compatibility_source() const { return src_bucket.get(); }
};

} // namespace

TEST_CASE("Copy initialization freezes native ownership or restores compatibility before policy",
          "[rgw][salad][copy][admission]")
{
  for (const auto [parameter_error, native] : std::array {
         std::pair {0, false}, std::pair {0, true},
         std::pair {-EINVAL, false}, std::pair {-EINVAL, true}
       }) {
    fixture scenario;
    RGWEnv environment;
    environment.init(&scenario.ceph_context);
    RGWProcessEnv process;
    process.salad_rados = std::ref(scenario.rados);
    RGWSI_Zone zone {&scenario.ceph_context, nullptr, nullptr};
    if (native) {
      scenario.rados.svc.zone = &zone;
      zone.[:zone_field("zonegroup"):] = new RGWZoneGroup;
      zone.[:zone_field("zonegroup"):]->id = "local";
      zone.[:zone_field("zone_public_config"):] = new RGWZone;
      zone.[:zone_field("zone_public_config"):]->log_data = false;
    }
    req_state request {&scenario.ceph_context, process, &environment, 1};
    request.dialect = "s3";
    request.local_source = true;
    if (native) {
      request.salad_native_bucket = std::make_unique<RGWBucketInfo>();
      request.salad_native_bucket->zonegroup = "local";
    }
    request.src_object_key = rgw_obj_key {"source-key", "source-version"};
    source_driver driver;
    source_handler handler;
    source_copy_op operation {parameter_error};
    operation.init(&driver, &request, &handler);
    integration::rados_request_resources resources;
    resources.bucket.bucket = rgw_bucket {"tenant", "source", "retained-instance"};
    resources.bucket.zonegroup = "local";
    resources.bucket_attrs["source-policy"].append("retained");
    resources.bucket_mtime = ceph::real_time {std::chrono::seconds {42}};
    operation.retain_native_source(scenario.rados, std::move(resources));

    CHECK(parameter_error == operation.init_processing(null_yield));
    CHECK(0 == driver.source_loads());
    CHECK(0 == effect.observations);
    if (0 != parameter_error) {
      CHECK(operation.owns_native_source());
      CHECK_FALSE(request.src_object);
      CHECK(0 == driver.source_bindings());
      continue;
    }

    if (native) {
      CHECK(operation.owns_native_source());
      CHECK_FALSE(request.src_object);
      CHECK_FALSE(request.object);
      CHECK_FALSE(operation.compatibility_source());
      CHECK(0 == driver.source_bindings());
      continue;
    }

    REQUIRE(request.src_object);
    REQUIRE(operation.compatibility_source());
    CHECK_FALSE(operation.owns_native_source());
    CHECK(1 == driver.source_bindings());
    CHECK(operation.compatibility_source() == request.src_object->get_bucket());
    CHECK("retained-instance" == request.src_object->get_obj().bucket.bucket_id);
    CHECK("source-version" == request.src_object->get_instance());
    CHECK("retained" == request.src_object->get_bucket()->get_attrs().at("source-policy").to_str());
  }
}

TEST_CASE("Native copy consumes the prepared destination policy without decoding it again",
          "[rgw][salad][copy][permission][preparation]")
{
  fixture scenario;
  const bool deny = GENERATE(false, true);
  RGWEnv environment;
  environment.init(&scenario.ceph_context);
  RGWProcessEnv process;
  process.salad_rados = std::ref(scenario.rados);
  req_state request {&scenario.ceph_context, process, &environment, 1};
  request.dialect = "s3";
  request.local_source = true;
  request.object_key.name = "destination-key";
  request.src_object_key.name = "source-key";
  request.perm_mask = RGW_PERM_FULL_CONTROL;
  RGWUserInfo user;
  user.user_id = rgw_user {"caller"};
  const std::optional<RGWAccountInfo> account;
  request.auth.identity = rgw::auth::make_local_identity(user, account, "");
  request.owner = request.bucket_owner = request.auth.identity->get_aclowner();
  request.bucket_acl.create_default(user.user_id, "caller");
  RGWBucketInfo destination;
  destination.bucket = rgw_bucket {"", "destination", "destination-instance"};
  destination.owner = user.user_id;
  const std::string policy = deny
    ? R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})"
    : R"({"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"*"}]})";
  request.bucket_attrs[RGW_ATTR_IAM_POLICY].append(policy);
  request.iam_policy.emplace(&scenario.ceph_context, &request.bucket_tenant, policy, false);
  effect.destination_attrs = &request.bucket_attrs;
  request.salad_native_bucket = std::make_unique<RGWBucketInfo>(destination);
  integration::rados_request_resources source;
  source.bucket.bucket = rgw_bucket {"", "source", "source-instance"};
  source.bucket.owner = user.user_id;
  source_copy_op operation {0};
  operation.init(nullptr, &request, nullptr);
  operation.retain_native_source(scenario.rados, std::move(source));

  CHECK(operation.verify_permission(null_yield) == (deny ? -EACCES : 0));
  CHECK(effect.destination_policy_decodes == 0);
  CHECK(effect.observations == 1);
  CHECK_FALSE(request.object);
  CHECK_FALSE(request.src_object);
  CHECK_FALSE(request.user);
}

namespace {

struct source_acl_effect final {
  std::optional<bufferlist> acl;
  std::string etag = "source-etag";
  std::optional<std::string> current_version;
  std::vector<std::string> prepared_versions;
  bool allow_data = false;
  int error = 0;
  unsigned reads = 0;
  unsigned loads = 0;
};

class source_acl_object final : public rgw::sal::RadosObject {
  source_acl_effect& effect;

  class read_op final : public rgw::sal::Object::ReadOp {
    source_acl_effect& effect;
    rgw::sal::Object& source;

  public:
    read_op(source_acl_effect& effect, rgw::sal::Object& source)
      : effect(effect), source(source)
    {}

    int prepare(optional_yield, const DoutPrefixProvider *) override
    {
      effect.prepared_versions.push_back(source.get_instance());
      if (params.target_obj) {
        *params.target_obj = source.get_obj();
        if (params.target_obj->key.instance.empty() && effect.current_version) {
          params.target_obj->key.instance = *effect.current_version;
        }
      }
      if (effect.allow_data) { source.set_obj_size(14); }
      auto& etag = source.get_attrs()[RGW_ATTR_ETAG];
      etag.clear();
      etag.append(effect.etag);
      if (params.lastmod) {
        *params.lastmod = ceph::real_time {std::chrono::seconds {42}};
      }
      return 0;
    }

    int read(int64_t, int64_t, bufferlist&, optional_yield,
             const DoutPrefixProvider *) override
    {
      FAIL("Permission evaluation must not read object data");
      return -EIO;
    }

    int iterate(const DoutPrefixProvider *, int64_t first, int64_t last,
                RGWGetDataCB *callback, optional_yield) override
    {
      if (!effect.allow_data) {
        FAIL("Permission evaluation must not stream object data");
        return -EIO;
      }
      const std::string_view selected = source.get_instance() == "selected"
        ? "selected bytes" : "changed bytes!";
      bufferlist data;
      data.append(selected.substr(first, last - first + 1));
      const auto ret = callback->handle_data(data, 0, data.length());
      return ret < 0 ? ret : 0;
    }

    int get_attr(const DoutPrefixProvider *, const char *name,
                 bufferlist& value, optional_yield) override
    {
      ++effect.reads;
      CHECK(std::string_view {RGW_ATTR_ACL} == name);
      if (effect.error) { return effect.error; }
      if (!effect.acl) { return -ENODATA; }
      value = *effect.acl;
      return 0;
    }
  };

public:
  source_acl_object(const rgw_obj_key& key, rgw::sal::Bucket& bucket,
                    source_acl_effect& effect)
    : RadosObject(nullptr, key, &bucket), effect(effect)
  {}

  std::unique_ptr<ReadOp> get_read_op() override
  {
    return std::make_unique<read_op>(effect, *this);
  }
};

class source_acl_bucket final : public rgw::sal::RadosBucket {
  source_acl_effect& effect;

public:
  source_acl_bucket(const RGWBucketInfo& info, source_acl_effect& effect)
    : RadosBucket(nullptr, info), effect(effect)
  {}

  std::unique_ptr<rgw::sal::Object> get_object(const rgw_obj_key& key) override
  {
    return std::make_unique<source_acl_object>(key, *this, effect);
  }
};

class source_acl_driver final : public rgw::sal::FilterDriver {
  source_acl_effect& effect;
  const RGWBucketInfo& source;

public:
  source_acl_driver(source_acl_effect& effect, const RGWBucketInfo& source)
    : FilterDriver(nullptr), effect(effect), source(source)
  {}

  int load_bucket(const DoutPrefixProvider *, const rgw_bucket& requested,
                  std::unique_ptr<rgw::sal::Bucket> *bucket, optional_yield) override
  {
    ++effect.loads;
    CHECK(source.bucket.name == requested.name);
    CHECK(source.bucket.tenant == requested.tenant);
    *bucket = std::make_unique<source_acl_bucket>(source, effect);
    return 0;
  }

  std::unique_ptr<rgw::sal::Bucket> get_bucket(const RGWBucketInfo& info) override
  {
    return std::make_unique<source_acl_bucket>(info, effect);
  }
};

class source_put_op final : public RGWPutObj {
public:
  explicit source_put_op(const RGWBucketInfo& source)
  {
    copy_source = "/source/source-key";
    copy_source_bucket_info = source;
    copy_source_object_name = "source-key";
  }

  int get_params(optional_yield) override { multipart_upload_id = "upload"; return 0; }
  bool owns_native_source() const { return native_copy_source.has_value(); }
  bool uses_native_destination() const { return native_write; }
  const integration::rados_request_resources *retained_source_resources()
  {
    return native_copy_source ? &native_copy_source->resources() : nullptr;
  }
  rgw_obj_key parsed_source_key() const
  {
    return {copy_source_object_name, copy_source_version_id};
  }
  std::pair<off_t, off_t> parsed_source_range() const
  {
    return {copy_source_range_fst, copy_source_range_lst};
  }
  void processed_copy_bytes(off_t size) { ofs = size; }
  std::string buffered_copy_data() const { return bl_aux.to_str(); }
  using RGWPutObj::get_data;
  int get_data(bufferlist&) override { FAIL("Permission evaluation must not read request data"); return -EIO; }
  void send_response() override {}
};

} // namespace

TEST_CASE("Copy input limits count processed and buffered plaintext before accepting bytes",
          "[rgw][salad][copy][part][limit]")
{
  fixture scenario;
  REQUIRE(0 == scenario.ceph_context._conf.set_val("rgw_max_put_size", "7"));
  const off_t processed = GENERATE(0, 4, 7);
  RGWEnv environment;
  environment.init(&scenario.ceph_context);
  RGWProcessEnv process;
  req_state request {&scenario.ceph_context, process, &environment, 1};
  RGWBucketInfo source;
  source_acl_effect access;
  source_acl_driver driver {access, source};
  source_handler handler;
  source_put_op operation {source};
  operation.init(&driver, &request, &handler);
  operation.processed_copy_bytes(processed);
  bufferlist data;
  data.append("abcdefgh");
  const off_t available = 7 - processed;
  const off_t first = std::min<off_t>(available, 3);
  REQUIRE(first == operation.get_data_cb(data, 0, first));
  REQUIRE(available - first == operation.get_data_cb(data, first, available - first));
  data.clear();
  data.append("next");
  CHECK(-ERR_TOO_LARGE == operation.get_data_cb(data, 0, 1));
  CHECK(operation.buffered_copy_data() == std::string_view {"abcdefg"}.substr(0, available));
  CHECK(effect.observations == 0);
}

TEST_CASE("Part copy reuses Ceph source and tenant parsing without decoding a key twice",
          "[rgw][salad][copy][source][parse]")
{
  fixture scenario;
  std::string location = "/source/source-key";
  std::string caller_tenant;
  std::string source_tenant;
  rgw_obj_key expected {"source-key"};
  int expected_result = 0;
  SECTION("Optional leading slash") { location = "source/source-key"; }
  SECTION("Encoded question mark belongs to the key") {
    location = "/source/question%3FversionId%3Dnull";
    expected.name = "question?versionId=null";
  }
  SECTION("Percent escapes are decoded once") {
    location = "/source/literal%253FversionId%253Dnull";
    expected.name = "literal%3FversionId%3Dnull";
  }
  SECTION("Spaces and plus signs remain distinct path bytes") {
    location = "/source/space%20and%2Bplus+raw";
    expected.name = "space and+plus+raw";
  }
  SECTION("Encoded separators and fragments remain key bytes") {
    location = "/source/folder%2Fkey%23hash%26and%3Dequals";
    expected.name = "folder/key#hash&and=equals";
  }
  SECTION("Paths are not normalized") {
    location = "/source/folder//./../leaf";
    expected.name = "folder//./../leaf";
  }
  SECTION("UTF8 key bytes") { location = "/source/%E9%9B%AA"; expected.name = "雪"; }
  SECTION("Version query uses the existing Ceph argument decoder") {
    location = "/source/source-key?versionId=opaque%2B%25%26%3D%2F";
    expected.instance = "opaque+%&=/";
  }
  SECTION("Version is selected among other query fields") {
    location = "/source/source-key?ignored=first&versionId=selected&later=more";
    expected.instance = "selected";
  }
  SECTION("Literal question mark and a real version query stay distinct") {
    location = "/source/question%3FversionId%3Dnull?versionId=actual%2Bversion";
    expected = rgw_obj_key {"question?versionId=null", "actual+version"};
  }
  SECTION("Caller tenant is the implicit source tenant") { caller_tenant = source_tenant = "tenant"; }
  SECTION("Explicit source tenant") { location = "/tenant%3Asource/source-key"; source_tenant = "tenant"; }
  SECTION("Explicit empty source tenant") { location = "/%3Asource/source-key"; caller_tenant = "tenant"; }
  SECTION("Missing bucket separator") { location = "source"; expected_result = -EINVAL; }
  SECTION("Empty source key") { location = "/source/"; expected_result = -EINVAL; }
  SECTION("Invalid escape") { location = "/source/%GG"; expected_result = -EINVAL; }
  SECTION("Empty qualified bucket preserves InvalidArgument") { location = "/tenant:/key"; expected_result = -EINVAL; }

  source_acl_effect access;
  RGWBucketInfo source;
  source.bucket = rgw_bucket {source_tenant, "source", "source-instance"};
  RGWEnv environment;
  environment.init(&scenario.ceph_context);
  environment.set("HTTP_X_AMZ_COPY_SOURCE", location.c_str());
  RGWProcessEnv process;
  req_state request {&scenario.ceph_context, process, &environment, 1};
  request.dialect = "s3";
  RGWUserInfo user;
  user.user_id = rgw_user {caller_tenant, "caller"};
  request.auth.identity = std::make_unique<rgw::auth::LocalApplier>(
    &scenario.ceph_context, std::make_unique<rgw::sal::RadosUser>(nullptr, user),
    std::nullopt, std::vector<rgw::IAM::Policy> {}, "", RGW_PERM_FULL_CONTROL, "");
  RGWBucketInfo destination;
  destination.bucket = rgw_bucket {caller_tenant, "destination", "destination-instance"};
  request.bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, destination);
  request.object_key = rgw_obj_key {"destination-key"};
  source_acl_driver driver {access, source};
  source_handler handler;
  source_put_op operation {source};
  operation.init(&driver, &request, &handler);
  REQUIRE(expected_result == operation.init_processing(null_yield));
  CHECK(access.loads == (expected_result == 0 ? 1 : 0));
  CHECK(access.reads == 0);
  if (expected_result == 0) { CHECK(expected == operation.parsed_source_key()); }
}

TEST_CASE("Part-copy ACL fallback belongs to the source bucket",
          "[rgw][salad][copy][permission]")
{
  fixture scenario;
  source_acl_effect access;
  RGWBucketInfo source;
  source.bucket = rgw_bucket {"", "source", "source-instance"};
  source.owner = rgw_user {"source-owner"};
  rgw_user caller {"destination-owner"};
  int expected = -EACCES;

  SECTION("Missing source ACL cannot grant the destination owner access") {}
  SECTION("Missing source ACL still grants its own bucket owner access") {
    caller = rgw_user {"source-owner"};
    expected = 0;
  }
  SECTION("An explicit ACL may belong to an object owner distinct from the bucket owner") {
    RGWAccessControlPolicy acl;
    acl.create_default(caller, "object owner");
    access.acl.emplace();
    acl.encode(*access.acl);
    expected = 0;
  }
  SECTION("An explicit source-owner ACL remains private") {
    RGWAccessControlPolicy acl;
    acl.create_default(source.owner, "source owner");
    access.acl.emplace();
    acl.encode(*access.acl);
  }
  SECTION("An ACL read failure cannot become a default grant") { access.error = expected = -EIO; }

  RGWEnv environment;
  environment.init(&scenario.ceph_context);
  RGWProcessEnv process;
  req_state request {&scenario.ceph_context, process, &environment, 1};
  RGWUserInfo user;
  user.user_id = caller;
  user.display_name = "caller";
  request.auth.identity = std::make_unique<rgw::auth::LocalApplier>(
    &scenario.ceph_context, std::make_unique<rgw::sal::RadosUser>(nullptr, user),
    std::nullopt, std::vector<rgw::IAM::Policy> {}, "", RGW_PERM_FULL_CONTROL, "");
  request.user = std::make_unique<rgw::sal::RadosUser>(nullptr, user);
  request.owner = request.bucket_owner = request.auth.identity->get_aclowner();
  request.perm_mask = RGW_PERM_FULL_CONTROL;
  request.user_acl.create_default(caller, user.display_name);
  request.bucket_acl.create_default(caller, user.display_name);
  RGWBucketInfo destination;
  destination.bucket = rgw_bucket {"", "destination", "destination-instance"};
  destination.owner = caller;
  request.bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, destination);
  request.object_key = rgw_obj_key {"destination-key"};
  source_acl_driver driver {access, source};
  source_handler handler;
  source_put_op operation {source};
  operation.init(&driver, &request, &handler);

  CHECK(expected == operation.verify_permission(null_yield));
  CHECK(1 == access.reads);
  if (access.error) { CHECK_FALSE(request.resolved_source_object.has_value()); }
}

TEST_CASE("Part copy retains a selected native source through policy and chunk reads",
          "[rgw][salad][copy][source][part]")
{
  fixture scenario;
  const bool native = GENERATE(false, true);
  const char *match = nullptr;
  const char *nomatch = nullptr;
  const char *modified = nullptr;
  const char *unmodified = nullptr;
  const char *source_range = nullptr;
  std::pair<off_t, off_t> expected_range;
  int expected_init = 0;
  int expected_policy = 0;
  bool source_denied = false;
  bool local_source = true;
  bool changed_before_read = false;
  bool versioned_source = false;
  constexpr auto past = "Thu, 01 Jan 1970 00:00:41 GMT";
  constexpr auto same = "Thu, 01 Jan 1970 00:00:42 GMT";
  constexpr auto future = "Thu, 01 Jan 1970 00:00:43 GMT";
  SECTION("No source conditions") {}
  SECTION("Compatibility chunks keep the version selected for authorization") {
    versioned_source = true;
  }
  SECTION("Two bounded decimal offsets are preserved exactly") {
    const auto [text, first, last] = GENERATE(Catch::Generators::table<const char *, off_t, off_t>({
      {"bytes=0-0", 0, 0},
      {"bytes=000-009", 0, 9},
      {"bytes=13-12345", 13, 12345},
      {"bytes=0-9223372036854775807", 0, std::numeric_limits<off_t>::max()},
      {"bytes=9223372036854775807-9223372036854775807",
       std::numeric_limits<off_t>::max(), std::numeric_limits<off_t>::max()}
    }));
    source_range = text;
    expected_range = {first, last};
  }
  SECTION("Malformed or overflowing copy bounds fail before source observation") {
    source_range = GENERATE("", "bytes=", "bytes=-", "bytes=0-", "bytes=-1", "bytes=+0-1",
      "bytes=0-+1", "bytes=0--0", "bytes=1--2", "bytes=0-1,2-3", "bytes=0-1x", "bytes= 0-1",
      "bytes=0-1 ", " bytes=0-1", "BYTES=0-1", "0-1", "bytes=0-9223372036854775808",
      "bytes=9223372036854775808-9223372036854775809", "bytes=0-18446744073709551616",
      "bytes=18446744073709551615-18446744073709551615");
    expected_init = -EINVAL;
  }
  SECTION("Reversed bounds preserve the existing range error") {
    source_range = "bytes=9-1";
    expected_init = -ERANGE;
  }
  SECTION("Native bucket failures are terminal before policy or compatibility loading") {
    effect.bucket_error = GENERATE(-ENOENT, -EACCES, -EIO, -ETIMEDOUT, -EAGAIN);
    if (native) {
      expected_init = effect.bucket_error == -ENOENT
        ? -ERR_NO_SUCH_BUCKET : effect.bucket_error;
    }
  }
  SECTION("Unsupported sources freeze a compatibility destination") { local_source = false; }
  SECTION("Native cloud sources fail before preparing a destination") {
    effect.cloud_tiered = true;
    if (native) { expected_policy = -ERR_INVALID_OBJECT_STATE; }
  }
  SECTION("Source conditions precede cloud-tier rejection") {
    effect.cloud_tiered = true; match = "wrong";
    expected_policy = -ERR_PRECONDITION_FAILED;
  }
  SECTION("Source authorization precedes cloud-tier rejection") {
    effect.cloud_tiered = true; source_denied = true; expected_policy = -EACCES;
  }
  SECTION("Matching ETag") { match = "\"source-etag\""; }
  SECTION("Mismatched ETag") { match = "\"wrong\""; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("A matching prefix is not the complete tag") {
    match = "source-etag-extra"; expected_policy = -ERR_PRECONDITION_FAILED;
  }
  SECTION("A different complete tag is not excluded by its prefix") { nomatch = "source-etag-extra"; }
  SECTION("Matching exclusion") { nomatch = "\"source-etag\""; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("Different exclusion") { nomatch = "\"other\""; }
  SECTION("Source modified since earlier time") { modified = past; }
  SECTION("Source not modified since its own second") { modified = same; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("Source not modified since future time") { modified = future; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("Source modified after earlier limit") { unmodified = past; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("Source unmodified since its own second") { unmodified = same; }
  SECTION("Source unmodified since future time") { unmodified = future; }
  SECTION("Matching ETag takes precedence over unmodified time") { match = "source-etag"; unmodified = past; }
  SECTION("Failed ETag is not rescued by unmodified time") {
    match = "wrong"; unmodified = future; expected_policy = -ERR_PRECONDITION_FAILED;
  }
  SECTION("Matching exclusion takes precedence over modified time") {
    nomatch = "source-etag"; modified = past; expected_policy = -ERR_PRECONDITION_FAILED;
  }
  SECTION("Different exclusion takes precedence over modified time") { nomatch = "other"; modified = future; }
  SECTION("Any existing ETag") { match = "*"; }
  SECTION("Exclude any existing ETag") { nomatch = "*"; expected_policy = -ERR_PRECONDITION_FAILED; }
  SECTION("Malformed modified time") { modified = "invalid date"; expected_init = -EINVAL; }
  SECTION("Malformed unmodified time") { unmodified = "invalid date"; expected_init = -EINVAL; }
  SECTION("Source authorization precedes failed conditions") {
    source_denied = true; match = "wrong"; expected_policy = -EACCES;
  }
  SECTION("Compatibility reads recheck the actual source") { match = "source-etag"; changed_before_read = true; }
  REQUIRE(0 == scenario.ceph_context._conf.set_val("rgw_salad_profile", "none"));
  REQUIRE(0 == scenario.ceph_context._conf.set_val("rgw_salad_route_multipart", native ? "true" : "false"));
  RGWSI_Zone zone {&scenario.ceph_context, nullptr, nullptr};
  scenario.rados.svc.zone = &zone;
  zone.[:zone_field("zonegroup"):] = new RGWZoneGroup;
  zone.[:zone_field("zonegroup"):]->id = "local";
  zone.[:zone_field("zone_public_config"):] = new RGWZone;
  zone.[:zone_field("zone_public_config"):]->log_data = false;
  RGWBucketInfo source;
  source.bucket = rgw_bucket {"", "source", "source-instance"};
  source.owner = rgw_user {"source-owner"};
  source.zonegroup = local_source ? "local" : "remote";
  if (versioned_source) { source.flags |= BUCKET_VERSIONED; }
  effect.bucket_resources.emplace();
  effect.bucket_resources->bucket = source;
  effect.bucket_resources->bucket_attrs["source-bucket-value"].append("retained");
  effect.bucket_resources->bucket_mtime = ceph::real_time {std::chrono::seconds {17}};
  RGWEnv environment;
  environment.init(&scenario.ceph_context);
  environment.set("HTTP_X_AMZ_COPY_SOURCE", "/source/source-key");
  if (match) { environment.set("HTTP_X_AMZ_COPY_SOURCE_IF_MATCH", match); }
  if (nomatch) { environment.set("HTTP_X_AMZ_COPY_SOURCE_IF_NONE_MATCH", nomatch); }
  if (modified) { environment.set("HTTP_X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE", modified); }
  if (unmodified) { environment.set("HTTP_X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE", unmodified); }
  if (source_range) { environment.set("HTTP_X_AMZ_COPY_SOURCE_RANGE", source_range); }
  RGWProcessEnv process;
  process.salad_rados = std::ref(scenario.rados);
  req_state request {&scenario.ceph_context, process, &environment, 1};
  request.dialect = "s3";
  request.info.args.append("uploadId", "upload");
  RGWUserInfo user;
  user.user_id = rgw_user {source_denied ? "another-user" : "source-owner"};
  user.display_name = "source owner";
  request.auth.identity = std::make_unique<rgw::auth::LocalApplier>(
    &scenario.ceph_context, std::make_unique<rgw::sal::RadosUser>(nullptr, user),
    std::nullopt, std::vector<rgw::IAM::Policy> {}, "", RGW_PERM_FULL_CONTROL, "");
  request.user = std::make_unique<rgw::sal::RadosUser>(nullptr, user);
  request.owner = request.bucket_owner = request.auth.identity->get_aclowner();
  request.perm_mask = RGW_PERM_FULL_CONTROL;
  request.user_acl.create_default(user.user_id, user.display_name);
  request.bucket_acl.create_default(user.user_id, user.display_name);
  RGWBucketInfo destination;
  destination.bucket = rgw_bucket {"", "destination", "destination-instance"};
  destination.owner = user.user_id;
  destination.zonegroup = "local";
  if (native) {
    request.salad_native_bucket = std::make_unique<RGWBucketInfo>(destination);
  } else {
    request.bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, destination);
  }
  request.object_key = rgw_obj_key {"destination-key"};
  source_acl_effect access;
  if (versioned_source) {
    access.current_version = "selected";
    access.allow_data = true;
  }
  source_acl_driver driver {access, source};
  source_handler handler;
  source_put_op operation {source};
  operation.init(&driver, &request, &handler);
  REQUIRE(expected_init == operation.init_processing(null_yield));
  CHECK(effect.bucket_reads == (native ? 1 : 0));
  CHECK(access.loads == (native ? 0 : 1));
  if (expected_init < 0) {
    CHECK(0 == effect.observations);
    CHECK(0 == effect.prepares);
    return;
  }
  if (source_range) { CHECK(expected_range == operation.parsed_source_range()); }
  const bool native_copy = native && local_source;
  REQUIRE(native_copy == operation.owns_native_source());
  REQUIRE(native_copy == operation.uses_native_destination());
  CHECK(native_copy == bool(request.salad_native_bucket));
  CHECK(native_copy == !request.bucket);
  CHECK(native_copy == !request.object);
  if (native_copy) {
    const auto& resources = *operation.retained_source_resources();
    CHECK(resources.bucket.bucket == source.bucket);
    CHECK("retained" == resources.bucket_attrs.at("source-bucket-value").to_str());
    CHECK(ceph::real_time {std::chrono::seconds {17}} == resources.bucket_mtime);
  }
  CHECK(0 == effect.observations);
  REQUIRE(expected_policy == operation.verify_permission(null_yield));
  if (expected_policy < 0) {
    CHECK(0 == effect.prepares);
    CHECK(0 == effect.iterations);
    return;
  }
  REQUIRE(request.resolved_source_object.has_value());
  CHECK(request.resolved_source_object->mtime == ceph::real_time {std::chrono::seconds {42}});
  CHECK(operation.parsed_source_key().instance.empty());
  if (!native_copy) {
    CHECK(0 == effect.observations);
    CHECK(1 == access.reads);
    if (changed_before_read) {
      access.etag = "new-head-etag";
      bufferlist data;
      CHECK(-ERR_PRECONDITION_FAILED == operation.get_data(0, 7, data));
      CHECK(data.length() == 0);
    }
    if (versioned_source) {
      CHECK(request.resolved_source_object->key == rgw_obj_key {"source-key", "selected"});
      access.current_version = "new-head";
      bufferlist data;
      REQUIRE(0 == operation.get_data(0, 7, data));
      REQUIRE(0 == operation.get_data(8, 13, data));
      CHECK("selected bytes" == data.to_str());
      CHECK(access.prepared_versions == std::vector<std::string> {"", "selected", "selected"});
    }
    return;
  }
  CHECK(request.resolved_source_object->key == effect.snapshot->state.obj.key);
  CHECK(0 == access.reads);
  CHECK(1 == effect.observations);
  bufferlist data;
  REQUIRE(0 == operation.get_data(0, 7, data));
  REQUIRE(0 == operation.get_data(8, 13, data));
  CHECK("selected bytes" == data.to_str());
  CHECK(1 == effect.observations);
  CHECK(2 == effect.prepares);
  CHECK(2 == effect.iterations);
  CHECK("original" == effect.snapshot->state.attrset.at("source-attribute").to_str());
}

TEST_CASE("Native head reads and attribute writes reject a changed observed RADOS version",
          "[.integration][salad][read-fence]")
{
  const auto *configuration = std::getenv("SALAD_READ_FENCE_CONF");
  const auto *pool = std::getenv("SALAD_READ_FENCE_POOL");
  if (!configuration || !pool) {
    SKIP("Requires an explicitly selected disposable RADOS fixture");
  }

  fixture scenario;
  auto& rados = scenario.rados;
  const auto& dpp = scenario.dpp;
  auto& cluster = *rados.get_rados_handle();
  REQUIRE(0 == cluster.init2("client.admin", "ceph", 0));
  REQUIRE(0 == cluster.conf_read_file(configuration));
  REQUIRE(0 == cluster.conf_set("keyring", "/dev/null"));
  REQUIRE(0 == cluster.connect());
  librados::IoCtx io;
  REQUIRE(0 == cluster.ioctx_create(pool, io));

  const std::string object = "salad-read-fence-private";
  const rgw_raw_obj raw {rgw_pool {pool}, object, {}};
  REQUIRE(0 == io.create(object, true));
  const std::string original = "original bytes!!";
  const auto replace = [&](const std::string_view bytes) {
    bufferlist data;
    data.append(bytes.data(), bytes.size());
    return io.write_full(object, data);
  };

  struct consumer final : RGWGetDataCB {
    bufferlist data;

    int handle_data(bufferlist& input, const off_t first, const off_t length) override
    {
      auto position = input.cbegin();
      position += first;
      position.copy(length, data);
      return 0;
    }
  };

  for (const bool fake_tag : {false, true}) {
    for (const unsigned cached : {0u, 4u, 16u}) {
      for (const unsigned change : {0u, 1u, 2u}) {
        INFO("fake=" << fake_tag << " cached=" << cached << " change=" << change);
        REQUIRE(0 == replace(original));
        std::uint64_t size = 0;
        time_t mtime = 0;
        REQUIRE(0 == io.stat(object, &size, &mtime));
        REQUIRE(original.size() == size);
        RGWObjState observed;
        observed.is_atomic = true;
        observed.fake_tag = fake_tag;
        if (fake_tag) {
          observed.obj_tag.append("synthetic", 9);
        }
        observed.epoch = io.get_last_version();
        observed.data.append(original.data(), cached);
        if (1 == change) {
          REQUIRE(0 == replace("replacement data"));
        }
        if (2 == change) {
          REQUIRE(0 == io.remove(object));
        }

        consumer output;
        auto throttle = rgw::make_throttle(1 << 20, null_yield);
        get_obj_data pending {&rados, &output, &*throttle, 0, null_yield};
        auto ret = rados.get_obj_iterate_cb(
          &dpp, raw, 0, 0, original.size(), true, &observed, &pending);
        if (ret < 0) {
          pending.cancel();
        }
        if (ret >= 0) {
          ret = pending.drain();
        }
        if (0 != change && cached < original.size()) {
          CHECK((1 == change ? -ECANCELED : -ENOENT) == ret);
          CHECK(original.substr(0, cached) == output.data.to_str());
        }
        if (0 == change || cached == original.size()) {
          CHECK(0 == ret);
          CHECK(original == output.data.to_str());
        }
      }
    }
  }

  for (const bool fake_tag : {false, true}) {
    for (const unsigned change : {0u, 1u, 2u}) {
      INFO("metadata fake=" << fake_tag << " change=" << change);
      REQUIRE(0 == replace(original));
      bufferlist before;
      before.append("before");
      REQUIRE(0 == io.setxattr(object, "user.rgw.test-write-fence", before));
      RGWObjState observed;
      observed.is_atomic = true;
      observed.fake_tag = fake_tag;
      if (fake_tag) {
        observed.obj_tag.append("synthetic", 9);
      }
      observed.epoch = io.get_last_version();
      if (1 == change) {
        REQUIRE(0 == replace("replacement data"));
      }
      if (2 == change) {
        REQUIRE(0 == io.remove(object));
      }

      librados::ObjectWriteOperation mutation;
      REQUIRE(0 == rados.append_atomic_test(&dpp, &observed, mutation));
      bufferlist after;
      after.append("after");
      mutation.setxattr("user.rgw.test-write-fence", after);
      const auto ret = io.operate(object, &mutation);
      CHECK((0 == change ? 0 : 1 == change ? -ERANGE : -EOVERFLOW) == ret);

      bufferlist actual;
      if (2 == change) {
        CHECK(-ENOENT == io.getxattr(object, "user.rgw.test-write-fence", actual));
      }
      if (2 != change) {
        REQUIRE(0 <= io.getxattr(object, "user.rgw.test-write-fence", actual));
        CHECK((0 == change ? "after" : "before") == actual.to_str());
      }
    }
  }

  REQUIRE(0 == replace(original));
  bufferlist tag;
  tag.append("atomic");
  REQUIRE(0 == io.setxattr(object, RGW_ATTR_ID_TAG, tag));
  RGWObjState tagged;
  tagged.is_atomic = true;
  tagged.obj_tag.append("atomic", 6);
  tagged.epoch = io.get_last_version();
  REQUIRE(0 == io.setxattr(object, "user.rgw.test-read-fence", tag));
  consumer output;
  auto throttle = rgw::make_throttle(1 << 20, null_yield);
  get_obj_data pending {&rados, &output, &*throttle, 0, null_yield};
  REQUIRE(0 == rados.get_obj_iterate_cb(
    &dpp, raw, 0, 0, original.size(), true, &tagged, &pending));
  CHECK(0 == pending.drain());
  CHECK(original == output.data.to_str());
  librados::ObjectWriteOperation mutation;
  REQUIRE(0 == rados.append_atomic_test(&dpp, &tagged, mutation));
  mutation.setxattr("user.rgw.test-write-fence", tag);
  CHECK(0 == io.operate(object, &mutation));
  CHECK(0 == io.remove(object));
  io.close();
  cluster.shutdown();
}

TEST_CASE("Native request preparation retains one observation and propagates source errors",
          "[rgw][salad][request]")
{
  fixture f;
  REQUIRE(0 == f.ceph_context._conf.set_val("rgw_salad_profile", "ordinary-s3"));
  f.ceph_context._conf.apply_changes(nullptr);
  auto source = f.source();
  effect.bucket_resources = source.resources();
  RGWProcessEnv process {};
  process.salad_rados = std::ref(f.rados);
  RGWEnv environment;
  req_state state {&f.ceph_context, process, &environment, 0};
  state.dialect = "s3";
  state.bucket_name = "source";
  state.bucket_tenant = "tenant";
  state.object_key = rgw_obj_key {"source-key"};
  state.op = OP_GET;
  RGWGetObj_ObjStore_S3 operation;
  operation.init(nullptr, &state, nullptr);
  const rgw_bucket requested {"tenant", "source"};

  const auto observed = integration::prepare_rados_request_resources(
    operation, state, requested, null_yield);
  REQUIRE(observed.has_value());
  CHECK(integration::resource_preparation::observed == *observed);
  CHECK(1 == effect.bucket_reads);
  REQUIRE(state.salad_native_bucket);
  CHECK("retained" == state.bucket_attrs.at("bucket-snapshot").to_str());
  const auto *retained = state.salad_native_bucket.get();

  const auto reused = integration::prepare_rados_request_resources(
    operation, state, requested, null_yield);
  REQUIRE(reused.has_value());
  CHECK(integration::resource_preparation::retained == *reused);
  CHECK(1 == effect.bucket_reads);
  CHECK(retained == state.salad_native_bucket.get());

  effect.bucket_error = -ETIMEDOUT;
  const auto failed = integration::prepare_rados_request_resources(
    operation, state, rgw_bucket {"tenant", "source", "different"}, null_yield);
  REQUIRE_FALSE(failed.has_value());
  CHECK(-ETIMEDOUT == failed.error());
  CHECK(2 == effect.bucket_reads);
  CHECK(retained == state.salad_native_bucket.get());
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}
