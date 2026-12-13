// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/implementation/multipart.h"

#include "common/ceph_context.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_auth.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_tracer.h"
#include "salad/attachment/rados/rgw_multipart.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cerrno>
#include <expected>
#include <optional>
#include <string>

namespace {

namespace implementation = ceph::salad::domain::rgw;
namespace integration = rgw::salad::integration;

struct completed_read final {
  unsigned calls = 0;
  unsigned preparations = 0;
  int status = 0;
  integration::rados_multipart_completed_object object;
};

completed_read observed;

unsigned initiation_calls = 0;
std::optional<rgw::multipart::initiator> observed_initiator;

struct initiation final : RGWInitMultipart {
  int get_params(optional_yield) override { return 0; }
  void send_response() override {}
};

class completion final : public RGWCompleteMultipart {
public:
  int get_params(optional_yield) override
  {
    upload_id = "2~original";
    data.append("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
      "<ETag>d41d8cd98f00b204e9800998ecf8427e</ETag></Part></CompleteMultipartUpload>");
    return 0;
  }
  void send_response() override {}
};

} // namespace

extern "C" auto SALAD_MULTIPART_INITIATE_WRAPPER(const DoutPrefixProvider&, RGWRados&,
  const integration::rados_multipart_init_request& request, optional_yield) noexcept
  -> rgw::salad::operation::multipart_upload_result
{
  ++initiation_calls;
  observed_initiator = request.actor;
  return std::unexpected {rgw::salad::operation::mutation_error {
    .code = -EIO, .kind = rgw::salad::operation::mutation_failure_kind::not_committed
  }};
}

extern "C" auto SALAD_MULTIPART_PREPARE_WRAPPER(
  const DoutPrefixProvider&, RGWRados&, const integration::rados_multipart_target& target,
  optional_yield) noexcept
  -> std::expected<integration::rados_multipart_complete_session, int>
{
  CHECK(target.object.name == "object");
  CHECK(target.upload_id == "2~original");
  ++observed.preparations;
  return std::unexpected {-ERR_NO_SUCH_UPLOAD};
}

extern "C" auto SALAD_MULTIPART_COMPLETED_WRAPPER(
  const DoutPrefixProvider&, RGWRados&, RGWBucketInfo&, const rgw_obj_key& key,
  optional_yield) noexcept
  -> std::expected<integration::rados_multipart_completed_object, int>
{
  CHECK(key.name == "object");
  ++observed.calls;
  if (observed.status < 0) {
    return std::unexpected {observed.status};
  }
  return observed.object;
}

TEST_CASE("Native multipart initiation needs no SAL user projection",
          "[rgw][multipart][request][actor]")
{
  RGWUserInfo info;
  info.user_id = rgw_user {"tenant", "actor"};
  info.display_name = "Actual actor";
  const std::optional<RGWAccountInfo> account;
  const auto identity = rgw::auth::make_local_identity(info, account, "subuser");
  const auto actor = implementation::multipart_initiator_for(*identity);
  REQUIRE(actor.has_value());
  CHECK(actor->id == "tenant$actor");
  CHECK(actor->display_name == "Actual actor");

  RGWUserInfo applied;
  applied.user_id = rgw_user {"other", "applied-user"};
  applied.display_name = "Provider-applied user";
  rgw::sal::RadosUser compatibility {nullptr, applied};
  const auto preserved = implementation::multipart_initiator_for(*identity, &compatibility);
  REQUIRE(preserved.has_value());
  CHECK(preserved->id == "other$applied-user");
  CHECK(preserved->display_name == "Provider-applied user");
}

TEST_CASE("Native initiation caller preserves an applied provider user",
          "[rgw][multipart][request][actor][actor-call-site]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  tracing::rgw::tracer.init(&context, "multipart-actor-test");
  RGWRados rados;
  RGWProcessEnv process;
  process.salad_rados = std::ref(rados);
  RGWEnv environment;
  RGWUserInfo info;
  info.user_id = rgw_user {"tenant", "actor"};
  info.display_name = "Authenticated actor";
  const std::optional<RGWAccountInfo> account;
  req_state state {&context, process, &environment, 0};
  state.dialect = "s3";
  state.object_key.name = "object";
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.auth.identity = rgw::auth::make_local_identity(info, account, "");
  state.owner = state.auth.identity->get_aclowner();
  const auto applied = GENERATE(false, true);
  if (applied) {
    RGWUserInfo provider;
    provider.user_id = rgw_user {"other", "applied-user"};
    provider.display_name = "Provider-applied actor";
    state.user = std::make_unique<rgw::sal::RadosUser>(nullptr, provider);
  }
  initiation_calls = 0;
  observed_initiator.reset();
  initiation operation;
  operation.init(nullptr, &state, nullptr);
  operation.execute(null_yield);

  REQUIRE(1 == initiation_calls);
  CHECK(-EIO == operation.get_ret());
  REQUIRE(observed_initiator.has_value());
  CHECK((applied ? "other$applied-user" : "tenant$actor") == observed_initiator->id);
  CHECK((applied ? "Provider-applied actor" : "Authenticated actor") == observed_initiator->display_name);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE("Account and role multipart initiators preserve caller identity and absence",
          "[rgw][multipart][request][actor]")
{
  const auto role = GENERATE(false, true);
  const auto has_caller = GENERATE(false, true);
  class identity final : public rgw::auth::ServiceIdentity {
  public:
    bool role;
    std::optional<RGWAccountInfo> account;
    std::optional<rgw::ARN> caller;

    identity(bool role, bool has_caller)
      : ServiceIdentity("test"), role(role)
    {
      if (!role) {
        account.emplace();
        account->id = "RGW12345678901234567";
      }
      if (has_caller) {
        caller.emplace("/session", "assumed-role", "account", true);
      }
    }

    uint32_t get_identity_type() const override { return role ? TYPE_ROLE : TYPE_RGW; }
    const std::optional<RGWAccountInfo>& get_account() const override { return account; }
    std::optional<rgw::ARN> get_caller_identity() const override { return caller; }
    ACLOwner get_aclowner() const override
    {
      FAIL("An account owner cannot substitute for its actual multipart actor");
      return {};
    }
  } principal {role, has_caller};
  const auto actor = implementation::multipart_initiator_for(principal);
  CHECK(actor.has_value() == has_caller);
  if (actor) {
    CHECK(actor->id == "arn:aws:iam::account:assumed-role/session");
    CHECK(actor->display_name.empty());
  }
}

TEST_CASE("Native completed-upload retries retain the observed size and identity without SAL",
          "[rgw][multipart][request][retry]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWRados rados;
  RGWProcessEnv process;
  process.salad_rados = std::ref(rados);
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.object_key.name = "object";
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.obj_size = 13;
  completion operation;
  operation.init(nullptr, &state, nullptr);
  observed = {};
  observed.object.object = rgw_obj_key {"object", "actual-version"};
  observed.object.size = 257;
  observed.object.mtime = ceph::real_time {std::chrono::seconds {9}};
  observed.object.attrs[RGW_ATTR_ETAG].append("59adb24ef3cdbe0297f05b395827453f-1");

  bool success = true;
  SECTION("The observed object matches the requested parts") {}
  SECTION("A different object cannot be claimed as a completed retry") {
    observed.object.attrs[RGW_ATTR_ETAG].clear();
    observed.object.attrs[RGW_ATTR_ETAG].append("different");
    success = false;
  }
  SECTION("An uncertain read cannot be claimed as a completed retry") {
    observed.status = -ETIMEDOUT;
    success = false;
  }
  operation.execute(null_yield);
  CHECK(operation.get_ret() == (success ? 0 : observed.status ? observed.status : -ERR_NO_SUCH_UPLOAD));
  CHECK(observed.preparations == 1);
  CHECK(observed.calls == 1);
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
  CHECK_FALSE(state.user);
  if (success) {
    CHECK(state.obj_size == 257);
    REQUIRE(state.resolved_object.has_value());
    CHECK(state.resolved_object->key.instance == "actual-version");
    CHECK(state.resolved_object->size == 257);
    CHECK(state.resolved_object->mtime == observed.object.mtime);
  }
  if (!success) {
    CHECK(state.obj_size == 13);
    CHECK_FALSE(state.resolved_object.has_value());
  }
}
