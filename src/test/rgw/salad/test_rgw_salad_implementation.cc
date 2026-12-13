// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/implementation/policy.h"
#include "salad/implementation/bucket_configuration.h"
#include "salad/implementation/counters.h"
#include "salad/implementation/rate_limit.h"
#include "salad/implementation/bucket_logging.h"
#include "salad/implementation/request_preparation.h"

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_acl.h"
#include "rgw_bucket_logging.h"
#include "rgw_op.h"
#include "rgw_permissions.h"
#include "rgw_s3_metadata.h"
#include "rgw_auth.h"
#include "rgw_process_env.h"
#include "rgw_public_access.h"
#include "rgw_tag.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_rados.h"
#endif

#include <array>
#include <cerrno>
#include <map>
#include <string>
#include <tuple>
#include <type_traits>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace external_consumer {

TEST_CASE("Bucket attribute reapplication checks current public-access restrictions",
          "[rgw][salad][implementation][bucket-configuration]")
{
  namespace native = ceph::salad::domain::rgw;
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWBucketInfo bucket;
  bucket.owner = rgw_user {"owner"};
  rgw::salad::integration::rados_bucket_attrs attrs;
  native::bucket_attribute_change change;
  RGWAccessControlPolicy acl;
  acl.create_default(bucket.owner, "Owner");
  ACLGrant grant;
  grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
  acl.get_acl().add_grant(grant);
  acl.encode(change.assigned[RGW_ATTR_ACL]);
  CHECK(0 == native::check_bucket_public_access(dpp, bucket, attrs, change));

  PublicAccessBlockConfiguration restricted {.BlockPublicAcls = true, .BlockPublicPolicy = true};
  restricted.encode(attrs[RGW_ATTR_PUBLIC_ACCESS]);
  CHECK(-EACCES == native::check_bucket_public_access(dpp, bucket, attrs, change));
  change.assigned.clear();
  acl.create_default(bucket.owner, "Owner");
  acl.encode(change.assigned[RGW_ATTR_ACL]);
  CHECK(0 == native::check_bucket_public_access(dpp, bucket, attrs, change));
  change.assigned.clear();
  change.assigned[RGW_ATTR_IAM_POLICY].append(
    R"({"Version":"2012-10-17","Statement":[)"
            R"({"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"}]})");
  CHECK(-EACCES == native::check_bucket_public_access(dpp, bucket, attrs, change));

  attrs[RGW_ATTR_PUBLIC_ACCESS].append('x');
  CHECK(-EIO == native::check_bucket_public_access(dpp, bucket, attrs, change));
  change.assigned.clear();
  change.removed.emplace_back(RGW_ATTR_PUBLIC_ACCESS);
  CHECK(0 == native::check_bucket_public_access(dpp, bucket, attrs, change));
}

TEST_CASE("Bucket configuration preserves unrelated metadata and removes only selected attributes",
          "[rgw][salad][implementation][bucket-configuration]")
{
  namespace native = ceph::salad::domain::rgw;
  RGWBucketInfo bucket;
  bucket.flags = BUCKET_VERSIONED;
  rgw::salad::integration::rados_bucket_attrs attrs;
  attrs["unrelated"].append("keep");
  attrs[RGW_ATTR_IAM_POLICY].append("old");
  attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS];
  std::string error;

  const native::bucket_configuration_change change = native::bucket_attribute_change {
    .removed = {RGW_ATTR_IAM_POLICY, RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS}
  };
  REQUIRE(0 == native::apply_bucket_configuration(change, bucket, attrs, error));
  CHECK(attrs.size() == 1);
  CHECK(attrs.at("unrelated").to_str() == "keep");
  CHECK(bucket.flags == BUCKET_VERSIONED);
  CHECK_FALSE(native::changes_bucket_info(change));
}

TEST_CASE("Ownership enforcement checks the refreshed ACL but other ownership modes trust it",
          "[rgw][salad][implementation][bucket-configuration]")
{
  namespace native = ceph::salad::domain::rgw;
  RGWBucketInfo bucket;
  rgw::salad::integration::rados_bucket_attrs attrs;
  std::string error;
  native::bucket_ownership_change change;
  change.encoded.append("ownership");
  change.required_acl.emplace();
  change.required_acl->create_default(rgw_user {"owner"}, "Owner");
  change.required_acl->encode(attrs[RGW_ATTR_ACL]);
  REQUIRE(0 == native::apply_bucket_configuration(change, bucket, attrs, error));

  RGWAccessControlPolicy raced;
  raced.create_default(rgw_user {"other"}, "Other");
  attrs[RGW_ATTR_ACL].clear();
  raced.encode(attrs[RGW_ATTR_ACL]);
  CHECK(-ERR_INVALID_BUCKET_ACL == native::apply_bucket_configuration(change, bucket, attrs, error));

  attrs[RGW_ATTR_ACL].clear();
  attrs[RGW_ATTR_ACL].append("corrupt");
  CHECK(-EIO == native::apply_bucket_configuration(change, bucket, attrs, error));
  change.required_acl.reset();
  CHECK(0 == native::apply_bucket_configuration(change, bucket, attrs, error));
}

TEST_CASE("Object-lock and website changes use the current bucket snapshot",
          "[rgw][salad][implementation][bucket-configuration]")
{
  namespace native = ceph::salad::domain::rgw;
  RGWBucketInfo bucket;
  rgw::salad::integration::rados_bucket_attrs attrs;
  std::string error;
  const native::bucket_configuration_change lock = RGWObjectLock {};
  CHECK(-ERR_INVALID_BUCKET_STATE == native::apply_bucket_configuration(lock, bucket, attrs, error));
  CHECK_FALSE(bucket.obj_lock_enabled());
  bucket.flags |= BUCKET_VERSIONED;
  REQUIRE(0 == native::apply_bucket_configuration(lock, bucket, attrs, error));
  CHECK(bucket.obj_lock_enabled());

  RGWBucketWebsiteConf website;
  website.is_set_index_doc = true;
  website.index_doc_suffix = "index.html";
  const native::bucket_configuration_change configured = native::bucket_website_change {website};
  REQUIRE(0 == native::apply_bucket_configuration(configured, bucket, attrs, error));
  CHECK(bucket.has_website);
  CHECK(bucket.website_conf.index_doc_suffix == "index.html");
  const native::bucket_configuration_change removed = native::bucket_website_change {};
  REQUIRE(0 == native::apply_bucket_configuration(removed, bucket, attrs, error));
  CHECK_FALSE(bucket.has_website);
  CHECK(bucket.website_conf.index_doc_suffix.empty());
  CHECK(bucket.obj_lock_enabled());
  CHECK(native::changes_bucket_info(removed));
}

TEST_CASE("Conditional bucket retries use refreshed attributes and versioning",
          "[rgw][salad][implementation][bucket-configuration]")
{
  namespace native = ceph::salad::domain::rgw;
  namespace integration = rgw::salad::integration;
  const auto enabling_lock = GENERATE(false, true);
  struct Backend final {
    unsigned refreshes = 0;
    struct { int bucket = 0; } ctl;

    int try_refresh_bucket_info(RGWBucketInfo& bucket, ceph::real_time*,
      const DoutPrefixProvider*, optional_yield, integration::rados_bucket_attrs *attrs, int)
    {
      ++refreshes;
      bucket.flags = 0;
      attrs->clear();
      (*attrs)["unrelated"].append("concurrent update");
      return 0;
    }
  } backend;
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWBucketInfo bucket;
  bucket.flags = BUCKET_VERSIONED;
  integration::rados_bucket_attrs attrs;
  attrs["unrelated"].append("original");
  native::bucket_attribute_change attributes;
  attributes.assigned["selected"].append("new");
  const native::bucket_configuration_change change = enabling_lock
    ? native::bucket_configuration_change {RGWObjectLock {}}
    : native::bucket_configuration_change {std::move(attributes)};
  unsigned writes = 0;
  std::string error;
  const auto result = integration::detail::update_rados_bucket<std::monostate>(
    dpp, backend, bucket, attrs, null_yield,
    [&](RGWBucketInfo& current, integration::rados_bucket_attrs& current_attrs)
      -> std::expected<integration::detail::rados_bucket_update<std::monostate>, int> {
      const auto ret = native::apply_bucket_configuration(change, current, current_attrs, error);
      if (ret < 0) {
        return std::unexpected {ret};
      }
      return integration::detail::rados_bucket_update<std::monostate> {};
    },
    [&](RGWBucketInfo&, integration::rados_bucket_attrs& current_attrs) {
      if (++writes == 1) {
        return -ECANCELED;
      }
      CHECK(current_attrs.at("unrelated").to_str() == "concurrent update");
      CHECK(current_attrs.at("selected").to_str() == "new");
      return 0;
    });
  CHECK(backend.refreshes == 1);
  CHECK(writes == (enabling_lock ? 1 : 2));
  CHECK(bool(result) == !enabling_lock);
  if (enabling_lock) {
    CHECK(result.error() == -ERR_INVALID_BUCKET_STATE);
  }
}

namespace {

struct observed_read final : RGWOp {
  using RGWOp::init_quota;

  const char *name() const override { return "observed_read"; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ; }
  int verify_permission(optional_yield) override { return 0; }
  void execute(optional_yield) override {}
};

} // anonymous namespace

#ifdef WITH_RADOSGW_RADOS
TEST_CASE("SALad disabled Select keeps a deferred reader without prefetching data",
          "[rgw][salad][implementation][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  REQUIRE(0 == context._conf.set_val("rgw_disable_s3select", "true"));
  context._conf.apply_changes(nullptr);
  RGWEnv environment;
  RGWProcessEnv process {};
  req_state state {&context, process, &environment, 0};
  state.dialect = "s3";
  state.object_key = rgw_obj_key {"data.csv"};
  state.op = OP_POST;
  state.info.args.set("select&select-type=2");
  state.info.args.parse(&state);
  observed_read operation;
  operation.init(nullptr, &state, nullptr);

  const auto features = rgw::salad::integration::object_metadata_route_features_for(operation, state);
  REQUIRE(features.has_value());
  CHECK(features->read_data);
  CHECK_FALSE(features->prefetch_data);
}

TEST_CASE("SALad prepares native GET and HEAD resources without a provider",
          "[rgw][salad][implementation][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "ordinary-s3"));
  context._conf.apply_changes(nullptr);
  RGWRados rados;
  rados.set_context(&context);
  RGWEnv environment;
  RGWProcessEnv process {};
  process.salad_rados = std::ref(rados);
  req_state state {&context, process, &environment, 0};
  state.dialect = "s3";
  state.bucket_name = "photos";
  state.object_key = rgw_obj_key {"image"};
  state.op = GENERATE(OP_GET, OP_HEAD);
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.salad_native_bucket->bucket = rgw_bucket {"", "photos", "instance"};
  const auto *retained = state.salad_native_bucket.get();

  observed_read operation;
  operation.init(nullptr, &state, nullptr);

  const auto prepared = rgw::salad::integration::prepare_rados_request_resources(
    operation, state, rgw_bucket {"", "photos"}, null_yield);
  REQUIRE(prepared.has_value());
  CHECK(rgw::salad::integration::resource_preparation::retained == *prepared);
  CHECK(retained == state.salad_native_bucket.get());
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);

  state.system_request = true;
  const auto declined = rgw::salad::integration::prepare_rados_request_resources(
    operation, state, rgw_bucket {"", "photos"}, null_yield);
  REQUIRE(declined.has_value());
  CHECK(rgw::salad::integration::resource_preparation::declined == *declined);
}

TEST_CASE("SALad resource preparation follows the independently selected reader",
          "[rgw][salad][implementation][request]")
{
  namespace integration = rgw::salad::integration;
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const auto data_route = GENERATE(false, true);
  const auto metadata_route = GENERATE(false, true);
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "none"));
  REQUIRE(0 == context._conf.set_val("rgw_salad_route_get_object", data_route ? "true" : "false"));
  REQUIRE(0 == context._conf.set_val(
    "rgw_salad_route_object_metadata", metadata_route ? "true" : "false"));
  context._conf.apply_changes(nullptr);
  RGWRados rados;
  rados.set_context(&context);
  RGWEnv environment;
  RGWProcessEnv process {};
  process.salad_rados = std::ref(rados);
  req_state state {&context, process, &environment, 0};
  state.dialect = "s3";
  state.bucket_name = "photos";
  state.object_key = rgw_obj_key {"image"};
  state.op = GENERATE(OP_GET, OP_HEAD);
  if (GENERATE(false, true)) {
    state.info.args.set("partNumber=1");
    state.info.args.parse(&state);
  }
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.salad_native_bucket->bucket = rgw_bucket {"", "photos", "instance"};
  observed_read operation;
  operation.init(nullptr, &state, nullptr);

  const auto features = integration::object_metadata_route_features_for(operation, state);
  REQUIRE(features.has_value());
  const auto selection = rgw::salad::select_object_metadata_route(
    operation, *state.salad_native_bucket, *features);
  REQUIRE(selection.has_value());
  const auto prepared = integration::prepare_rados_request_resources(
    operation, state, rgw_bucket {"", "photos"}, null_yield);
  REQUIRE(prepared.has_value());
  CHECK((selection->has_value() ? integration::resource_preparation::retained
                              : integration::resource_preparation::declined) == *prepared);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}
#endif

TEST_CASE("SALad observed reads require no quota provider or SAL user",
          "[rgw][salad][implementation][quota]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWEnv environment;
  RGWProcessEnv process {};
  req_state state {&context, process, &environment, 0};
  REQUIRE_FALSE(state.system_request);
  REQUIRE_FALSE(state.user);

  observed_read operation;
  operation.init(nullptr, &state, nullptr);
  operation.accept_salad_metadata_status(
    rgw::salad::integration::rgw_object_metadata_status::found);

  CHECK(0 == operation.init_quota());
}

TEST_CASE("SALad Journal reads omit only unused logging preparation",
          "[rgw][salad][implementation]")
{
  std::map<std::string, ceph::buffer::list> attrs;
  CHECK_FALSE(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));
  CHECK_FALSE(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_WRITE));

  rgw::bucketlogging::configuration configuration;
  configuration.target_bucket = "target";
  configuration.target_prefix = "logs/";
  configuration.obj_roll_time = 300;
  configuration.logging_type = rgw::bucketlogging::LoggingType::Journal;
  configuration.encode(attrs[RGW_ATTR_BUCKET_LOGGING]);
  CHECK_FALSE(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_WRITE));
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_DELETE));
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, 0));
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_ALL));

  // A decodable Journal mode alone is insufficient when its remaining fields truncate.
  auto truncated = attrs[RGW_ATTR_BUCKET_LOGGING].to_str();
  REQUIRE_FALSE(truncated.empty());
  truncated.pop_back();
  attrs[RGW_ATTR_BUCKET_LOGGING].clear();
  attrs[RGW_ATTR_BUCKET_LOGGING].append(truncated);
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));

  attrs[RGW_ATTR_BUCKET_LOGGING].clear();
  configuration.logging_type = rgw::bucketlogging::LoggingType::Standard;
  configuration.encode(attrs[RGW_ATTR_BUCKET_LOGGING]);
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));

  attrs[RGW_ATTR_BUCKET_LOGGING].clear();
  configuration.logging_type = static_cast<rgw::bucketlogging::LoggingType>(99);
  configuration.encode(attrs[RGW_ATTR_BUCKET_LOGGING]);
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));

  attrs[RGW_ATTR_BUCKET_LOGGING].clear();
  CHECK(salad::rgw::needs_bucket_logging_context(attrs, RGW_OP_TYPE_READ));
}

TEST_CASE("SALad disabled counter caches produce no counter handles",
          "[rgw][salad][implementation]")
{
  const auto counters = salad::rgw::lookup_counters("owner", "tenant", "bucket", "tenant");
  CHECK_FALSE(counters.user_counters);
  CHECK_FALSE(counters.bucket_counters);
}

TEST_CASE("SALad ACL facts preserve owner defaults and reject corrupt stored policies",
          "[rgw][salad][implementation]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  DoutPrefix dpp {&context, ceph_subsys_rgw, "policy test: "};
  std::map<std::string, ceph::buffer::list> attrs;
  const ACLOwner owner {rgw_user {"tenant", "owner"}, "Owner Name"};
  RGWAccessControlPolicy policy;

  REQUIRE(0 == salad::rgw::read_acl(dpp, attrs, owner.id, policy, owner.display_name));
  CHECK(owner.id == policy.get_owner().id);
  CHECK(owner.display_name == policy.get_owner().display_name);

  RGWAccessControlPolicy stored;
  const rgw_user stored_owner {"other-owner"};
  stored.create_default(stored_owner, "Stored Name");
  stored.encode(attrs[RGW_ATTR_ACL]);
  REQUIRE(0 == salad::rgw::read_acl(dpp, attrs, owner.id, policy, owner.display_name));
  CHECK(stored == policy);

  attrs[RGW_ATTR_ACL].clear();
  CHECK(-EIO == salad::rgw::read_acl(dpp, attrs, owner.id, policy, owner.display_name));
  CHECK(stored == policy);

  attrs.clear();
  REQUIRE(0 == salad::rgw::read_acl(dpp, attrs, owner.id, policy));
  CHECK(owner.id == policy.get_owner().id);
  CHECK(policy.get_owner().display_name.empty());
}

TEST_CASE("SALad public-access facts retain RGW default and codec behavior",
          "[rgw][salad][implementation]")
{
  std::map<std::string, ceph::buffer::list> attrs;
  const auto absent = salad::rgw::read_public_access(attrs);
  CHECK_FALSE(absent.BlockPublicAcls);
  CHECK_FALSE(absent.IgnorePublicAcls);
  CHECK_FALSE(absent.BlockPublicPolicy);
  CHECK_FALSE(absent.RestrictPublicBuckets);

  PublicAccessBlockConfiguration configured;
  configured.BlockPublicAcls = true;
  configured.RestrictPublicBuckets = true;
  configured.encode(attrs[RGW_ATTR_PUBLIC_ACCESS]);
  const auto decoded = salad::rgw::read_public_access(attrs);
  CHECK(decoded.BlockPublicAcls);
  CHECK_FALSE(decoded.IgnorePublicAcls);
  CHECK_FALSE(decoded.BlockPublicPolicy);
  CHECK(decoded.RestrictPublicBuckets);

  attrs[RGW_ATTR_PUBLIC_ACCESS].clear();
  const auto corrupt = salad::rgw::read_public_access(attrs);
  CHECK_FALSE(corrupt.BlockPublicAcls);
  CHECK_FALSE(corrupt.IgnorePublicAcls);
  CHECK_FALSE(corrupt.BlockPublicPolicy);
  CHECK_FALSE(corrupt.RestrictPublicBuckets);
}

TEST_CASE("SALad IAM tag facts preserve namespaces, empty values, and repeated keys",
          "[rgw][salad][implementation]")
{
  const auto existing = GENERATE(false, true);
  const auto resource = GENERATE(false, true);
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  DoutPrefix dpp {&context, ceph_subsys_rgw, "tag test: "};
  RGWObjTags source;
  source.add_tag("colour", "blue");
  source.add_tag("empty", "");
  std::map<std::string, ceph::buffer::list> attrs;
  source.encode(attrs[RGW_ATTR_TAGS]);
  RGWObjTags tags;
  rgw::IAM::Environment env {{"s3:ResourceTag/colour", "earlier"}};

  REQUIRE(0 == salad::rgw::add_iam_tags(dpp, tags, env, attrs, existing, resource));
  CHECK(source.get_tags() == tags.get_tags());
  CHECK((existing ? 1 : 0) == env.count("s3:ExistingObjectTag/colour"));
  CHECK((resource ? 2 : 1) == env.count("s3:ResourceTag/colour"));
  CHECK((existing ? 1 : 0) == env.count("s3:ExistingObjectTag/empty"));
  CHECK((resource ? 1 : 0) == env.count("s3:ResourceTag/empty"));

  const auto before = env;
  attrs.clear();
  REQUIRE(0 == salad::rgw::add_iam_tags(dpp, tags, env, attrs, true, true));
  CHECK(before == env);
  CHECK(source.get_tags() == tags.get_tags());

  ceph::buffer::list corrupt;
  CHECK(-EIO == salad::rgw::add_iam_tags(dpp, tags, env, corrupt, true, true));
  CHECK(before == env);
}

TEST_CASE("SALad tag facts use RGW's existing URL-encoded tag compatibility",
          "[rgw][salad][implementation]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  DoutPrefix dpp {&context, ceph_subsys_rgw, "tag test: "};
  RGWObjTags tags;
  rgw::IAM::Environment env;
  ceph::buffer::list encoded;
  encoded.append("colour=blue&empty=");

  REQUIRE(0 == salad::rgw::add_iam_tags(dpp, tags, env, encoded, true, false));
  REQUIRE(1 == env.count("s3:ExistingObjectTag/colour"));
  CHECK("blue" == env.find("s3:ExistingObjectTag/colour")->second);
  REQUIRE(1 == env.count("s3:ExistingObjectTag/empty"));
  CHECK(env.find("s3:ExistingObjectTag/empty")->second.empty());
}

TEST_CASE("SALad rate policy selection preserves defaults and errors without partial overrides",
          "[rgw][salad][implementation]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  DoutPrefix dpp {&context, ceph_subsys_rgw, "rate test: "};
  std::map<std::string, ceph::buffer::list> attrs;
  RGWRateLimitInfo limits;
  limits.enabled = true;
  limits.max_read_ops = 17;
  limits.max_list_ops = 19;

  REQUIRE(0 == salad::rgw::override_rate_limit(dpp, attrs, limits));
  CHECK(17 == limits.max_read_ops);
  CHECK(19 == limits.max_list_ops);
  CHECK(limits.enabled);

  RGWRateLimitInfo configured;
  configured.max_read_ops = 1;
  configured.encode(attrs[RGW_ATTR_RATELIMIT]);
  REQUIRE(0 == salad::rgw::override_rate_limit(dpp, attrs, limits));
  CHECK(17 == limits.max_read_ops);
  CHECK(limits.enabled);

  configured.enabled = true;
  attrs[RGW_ATTR_RATELIMIT].clear();
  configured.encode(attrs[RGW_ATTR_RATELIMIT]);
  REQUIRE(0 == salad::rgw::override_rate_limit(dpp, attrs, limits));
  CHECK(1 == limits.max_read_ops);
  CHECK(0 == limits.max_list_ops);
  CHECK(limits.enabled);

  attrs[RGW_ATTR_RATELIMIT].clear();
  CHECK(-EIO == salad::rgw::override_rate_limit(dpp, attrs, limits));
  CHECK(1 == limits.max_read_ops);
  CHECK(limits.enabled);
}

} // namespace external_consumer

namespace {

class permission_identity final : public rgw::auth::ServiceIdentity
{
  rgw_owner owner;

  std::optional<RGWAccountInfo> account;

  bool root;

 public:
  permission_identity(const std::string& id, const bool is_root)
    : ServiceIdentity("permission-test"), owner(rgw_account_id {id}), account(std::in_place), root(is_root)
  {
    account->id = id;
  }

 public:
  bool is_owner_of(const rgw_owner& candidate) const override { return owner == candidate; }
  bool is_root() const override { return root; }
  uint32_t get_identity_type() const override { return root ? TYPE_ROOT : TYPE_RGW; }
  const std::optional<RGWAccountInfo>& get_account() const override { return account; }
  ACLOwner get_aclowner() const override { return {owner, "Principal"}; }
  bool is_identity(const rgw::auth::Principal& principal) const override
  {
    return principal.is_wildcard() ||
      (principal.is_account() && principal.get_account() == account->id);
  }
};

} // anonymous namespace

TEST_CASE("Independent resource permission contexts preserve account root and cross-account gates",
          "[rgw][salad][implementation][permissions]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  const auto root = GENERATE(false, true);
  permission_identity identity {"RGW12345678901234567", root};
  RGWBucketInfo bucket;
  bucket.bucket.name = "source";
  bucket.owner = rgw_account_id {"RGW12345678901234567"};
  rgw::IAM::Environment environment;
  permission_context state {.env = environment, .identity = identity,
    .bucket_owner = bucket.owner, .perm_mask = RGW_PERM_FULL_CONTROL,
    .enforce_swift_acls = context._conf->rgw_enforce_swift_acls};
  auto *selected = &state;
  RGWAccessControlPolicy bucket_acl;
  bucket_acl.create_default(bucket.owner, "Bucket owner");
  RGWAccessControlPolicy object_acl;
  object_acl.create_default(bucket.owner, "Object owner");
  const rgw_obj object {bucket.bucket, rgw_obj_key {"key"}};
  const rgw::IAM::Policy allow {&context, nullptr,
    R"({"Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]})", false};
  const rgw::IAM::Policy resource_allow {&context, nullptr,
    R"({"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"}]})",
    false};
  const rgw::IAM::Policy deny {&context, nullptr,
    R"({"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"*"}]})",
    false};
  const auto object_access = [&](const boost::optional<rgw::IAM::Policy>& policy,
      const std::vector<rgw::IAM::Policy>& policies = {}) {
    return verify_object_permission(&dpp, *selected, object, {}, bucket_acl, object_acl,
      policy, policies, {}, rgw::IAM::s3GetObject);
  };
  const auto bucket_access = [&](const boost::optional<rgw::IAM::Policy>& policy,
      const std::vector<rgw::IAM::Policy>& policies = {}) {
    return verify_bucket_permission(&dpp, *selected, rgw::ARN {bucket.bucket}, {}, bucket_acl,
      policy, policies, {}, rgw::IAM::s3ListBucket);
  };
  CHECK(root == object_access({}));
  CHECK(root == bucket_access({}));
  CHECK(object_access({}, {allow}));
  CHECK(bucket_access({}, {allow}));
  CHECK_FALSE(object_access(deny, {allow}));
  CHECK_FALSE(bucket_access(deny, {allow}));
  CHECK(root == verify_bucket_permission(&dpp, state, rgw::ARN {bucket.bucket}, {}, {},
    {}, {}, {}, rgw::IAM::s3ListBucket));
  CHECK(root == verify_object_permission(&dpp, state, object, {}, {}, {}, {}, {}, {},
    rgw::IAM::s3GetObject));

  const rgw_owner foreign = rgw_account_id {"RGW76543210987654321"};
  auto foreign_bucket = bucket;
  foreign_bucket.owner = foreign;
  permission_context foreign_state {.env = environment, .identity = identity,
    .bucket_owner = foreign_bucket.owner, .perm_mask = RGW_PERM_FULL_CONTROL,
    .enforce_swift_acls = context._conf->rgw_enforce_swift_acls};
  selected = &foreign_state;
  bucket_acl.create_default(foreign, "Foreign bucket owner");
  object_acl.create_default(foreign, "Foreign object owner");
  CHECK_FALSE(object_access({}, {allow}));
  CHECK_FALSE(bucket_access({}, {allow}));
  CHECK(object_access(resource_allow, {allow}));
  CHECK(bucket_access(resource_allow, {allow}));
  CHECK_FALSE(object_access(deny, {allow}));
  CHECK_FALSE(bucket_access(deny, {allow}));
}

TEST_CASE("Independent source IAM facts and public-access restrictions stay attached to that source",
          "[rgw][salad][implementation][permissions]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  permission_identity identity {"RGW12345678901234567", true};
  RGWBucketInfo bucket;
  bucket.bucket.name = "source";
  bucket.owner = rgw_account_id {"RGW76543210987654321"};
  rgw::IAM::Environment source {{"s3:ExistingObjectTag/colour", "blue"}};
  rgw::IAM::Environment destination {{"s3:ExistingObjectTag/colour", "red"}};
  permission_context state {.env = source, .identity = identity,
    .bucket_owner = bucket.owner, .perm_mask = RGW_PERM_FULL_CONTROL,
    .enforce_swift_acls = context._conf->rgw_enforce_swift_acls};
  RGWAccessControlPolicy acl;
  acl.create_default(bucket.owner, "Owner");
  const rgw_obj object {bucket.bucket, rgw_obj_key {"key"}};
  const rgw::IAM::Policy policy {&context, nullptr,
    R"({"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject",)"
    R"("Resource":"*","Condition":{"StringEquals":{"s3:ExistingObjectTag/colour":"blue"}}}]})",
    false};
  const auto access = [&] {
    return verify_object_permission(&dpp, state, object, {}, acl, acl, policy, {}, {},
      rgw::IAM::s3GetObject);
  };
  CHECK(access());
  destination.clear();
  CHECK(access());
  source.clear();
  CHECK_FALSE(access());
  source.emplace("s3:ExistingObjectTag/colour", "blue");
  state.public_access_block.RestrictPublicBuckets = true;
  CHECK(access());
  const rgw::IAM::Policy public_policy {&context, nullptr,
    R"({"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]})",
    false};
  CHECK_FALSE(verify_object_permission(&dpp, state, object, {}, acl, acl, public_policy,
    {}, {}, rgw::IAM::s3GetObject));

  const auto [existing, resource] = rgw_check_policy_condition(policy, {}, {});
  CHECK(existing);
  CHECK_FALSE(resource);
  const std::vector<rgw::IAM::Policy> policies {policy};
  CHECK(std::get<0>(rgw_check_policy_condition({}, policies, {})));
  CHECK(std::get<0>(rgw_check_policy_condition({}, {}, policies)));
  CHECK_FALSE(std::get<0>(rgw_check_policy_condition({}, policies, {}, false)));
}

TEST_CASE("Object permission contexts preserve all configured bucket ACL deferral modes",
          "[rgw][salad][implementation][permissions][acl-deferral]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  rgw::auth::ServiceIdentity identity {"reader"};
  RGWBucketInfo bucket;
  bucket.bucket.name = "source";
  bucket.owner = rgw_user {"owner"};
  rgw::IAM::Environment environment;
  permission_context state {.env = environment, .identity = identity,
    .bucket_owner = bucket.owner, .perm_mask = RGW_PERM_FULL_CONTROL,
    .enforce_swift_acls = context._conf->rgw_enforce_swift_acls};
  RGWAccessControlPolicy bucket_acl;
  bucket_acl.create_default(bucket.owner, "Owner");
  ACLGrant read;
  read.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
  bucket_acl.get_acl().add_grant(read);
  RGWAccessControlPolicy object_acl;
  object_acl.create_default(bucket.owner, "Owner");
  const rgw_obj object {bucket.bucket, rgw_obj_key {"key"}};
  const auto access = [&] {
    return verify_object_permission(&dpp, state, object, {}, bucket_acl, object_acl,
      {}, {}, {}, rgw::IAM::s3GetObject);
  };
  CHECK_FALSE(access());
  state.defer_to_bucket_acls = RGW_DEFER_TO_BUCKET_ACLS_RECURSE;
  CHECK(access());
  state.defer_to_bucket_acls = RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL;
  CHECK_FALSE(access());
  ACLGrant full;
  full.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_FULL_CONTROL);
  bucket_acl.get_acl().add_grant(full);
  CHECK(access());
}

TEST_CASE("Permission facts own retained resource data without owning a bucket record",
          "[rgw][salad][implementation][permissions][lifetime]")
{
  rgw::IAM::Environment environment;
  rgw::auth::ServiceIdentity identity {"replication"};
  const rgw_owner expected = rgw_user {"owner-retained-after-the-native-record-is-destroyed"};
  auto retained = [&] {
    RGWBucketInfo temporary;
    temporary.owner = expected;
    temporary.requester_pays = true;
    permission_context facts {.env = environment, .identity = identity,
      .bucket_owner = temporary.owner, .requester_pays = temporary.requester_pays};
    temporary.owner = rgw_user {"replacement"};
    temporary.requester_pays = false;

    return facts;
  }();
  CHECK(expected == retained.bucket_owner);
  CHECK(retained.requester_pays);
  CHECK(&environment == &retained.env);
  CHECK(&identity == &retained.identity);
  STATIC_REQUIRE(std::is_aggregate_v<permission_context>);
  STATIC_REQUIRE(std::is_final_v<permission_context>);
  STATIC_REQUIRE_FALSE(std::is_polymorphic_v<permission_context>);
  STATIC_REQUIRE_FALSE(std::is_default_constructible_v<permission_context>);
  STATIC_REQUIRE_FALSE(std::is_reference_v<decltype(permission_context::bucket_owner)>);
  STATIC_REQUIRE(std::same_as<decltype(permission_context::defer_to_bucket_acls), std::uint8_t>);
}

TEST_CASE("Requester-pays facts preserve owner and anonymous rules",
          "[rgw][salad][implementation][permissions][requester-pays]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  rgw::IAM::Environment environment;
  class identity final : public rgw::auth::ServiceIdentity
  {
   public:
    bool owner = false;
    bool anonymous = false;

   public:
    identity() : ServiceIdentity("payer") {}

   public:
    bool is_owner_of(const rgw_owner&) const override { return owner; }
    bool is_anonymous() const override { return anonymous; }

  } principal;
  RGWAccessControlPolicy bucket_acl;
  bucket_acl.create_default(rgw_user {"owner"}, "Owner");
  ACLGrant public_read;
  public_read.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
  bucket_acl.get_acl().add_grant(public_read);
  permission_context facts {.env = environment, .identity = principal,
    .bucket_owner = rgw_user {"owner"}, .perm_mask = RGW_PERM_FULL_CONTROL};
  rgw_bucket bucket;
  bucket.name = "payer";
  const auto allowed = [&] {
    return verify_bucket_permission(&dpp, facts, rgw::ARN {bucket}, {}, bucket_acl,
      {}, {}, {}, rgw::IAM::s3ListBucket);
  };
  CHECK(allowed());
  facts.requester_pays = true;
  CHECK_FALSE(allowed());
  facts.requester_payer = true;
  CHECK(allowed());
  principal.anonymous = true;
  CHECK_FALSE(allowed());
  principal.anonymous = false;
  principal.owner = true;
  facts.requester_payer = false;
  CHECK(allowed());
}

TEST_CASE("Request permission adaptation preserves payer header precedence and query parsing",
          "[rgw][salad][implementation][permissions][requester-pays]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  const std::array<std::tuple<const char *, const char *, bool>, 8> cases {{
    {nullptr, nullptr, false}, {"requester", nullptr, true},
    {"ReQuEsTeR", nullptr, true}, {nullptr, "requester", true},
    {nullptr, "REQUESTER", true}, {"invalid", "requester", false},
    {"", "requester", false}, {nullptr, "invalid", false}}};
  for (const auto& [header, query, expected] : cases) {
    RGWProcessEnv process;
    RGWEnv environment;
    if (header) { environment.set("HTTP_X_AMZ_REQUEST_PAYER", header); }
    req_state state {&context, process, &environment, 0};
    state.auth.identity = std::make_unique<rgw::auth::ServiceIdentity>("reader");
    state.perm_mask = RGW_PERM_FULL_CONTROL;
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
    state.salad_native_bucket->bucket.name = "payer";
    state.salad_native_bucket->owner = rgw_user {"owner"};
    state.salad_native_bucket->requester_pays = true;
    if (query) {
      state.info.args.set("x-amz-request-payer=" + std::string {query});
      state.info.args.parse(&state);
    }
    state.bucket_acl.create_default(state.salad_native_bucket->owner, "Owner");
    ACLGrant public_read;
    public_read.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
    state.bucket_acl.get_acl().add_grant(public_read);
    CHECK(expected == verify_bucket_permission(&dpp, &state, rgw::IAM::s3ListBucket));
  }

  RGWProcessEnv process;
  RGWEnv environment;
  req_state no_bucket {&context, process, &environment, 0};
  no_bucket.auth.identity = std::make_unique<rgw::auth::ServiceIdentity>("account");
  no_bucket.perm_mask = RGW_PERM_FULL_CONTROL;
  CHECK(verify_user_permission_no_policy(&dpp, &no_bucket, RGW_PERM_READ));
}

TEST_CASE("S3 metadata serialization retains user fields without persisting request authority",
          "[rgw][salad][implementation][metadata]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWEnv environment;
  environment.set("HTTP_X_AMZ_META_PROOF", "kept");
  environment.set("HTTP_X_AMZ_META_EMPTY", "");
  environment.set("HTTP_X_AMZ_COPY_SOURCE", "/source/key");
  environment.set("HTTP_X_AMZ_METADATA_DIRECTIVE", "REPLACE");
  environment.set("HTTP_X_AMZ_ACL", "private");
  environment.set("HTTP_X_AMZ_SECURITY_TOKEN", "not-a-real-token");
  req_info request {&context, &environment};
  bool bad = false;
  request.init_meta_info(&dpp, &bad, RGW_REST_S3);
  rgw::s3::retain_user_metadata(request.x_meta_map);
  std::map<std::string, ceph::buffer::list> attrs;
  REQUIRE(0 == rgw_get_request_metadata(&dpp, &context, request, attrs));
  REQUIRE(2 == attrs.size());
  CHECK(std::string {"kept\0", 5} == attrs.at(RGW_ATTR_META_PREFIX "proof").to_str());
  CHECK(std::string {"\0", 1} == attrs.at(RGW_ATTR_META_PREFIX "empty").to_str());
  CHECK(std::string_view {environment.get("HTTP_X_AMZ_SECURITY_TOKEN")} == "not-a-real-token");
}
