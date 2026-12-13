// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <sstream>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <lua.hpp>

#include "common/XMLFormatter.h"
#include "driver/rados/rgw_notify.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_auth.h"
#include "rgw_b64.h"
#include "rgw_common.h"
#include "rgw_lua_data_filter.h"
#include "rgw_lua_types.h"
#include "rgw_lua_request.h"
#include "rgw_process_env.h"
#include "rgw_rest_s3.h"
#include "salad/attachment/s3/list_multipart_uploads.h"
#include "rgw_tag.h"
#include "salad/attachment/rados/rgw_bucket_tags.h"
#include "salad/attachment/rados/rgw_bucket_source.h"
#include "salad/attachment/rados/rados_metadata_source_change.h"
#include "services/svc_zone.h"
#include "salad/attachment/rados/rgw_list_objects.h"
#include "salad/attachment/s3/rgw_list_buckets_response.h"
#include "salad/attachment/s3/rgw_list_objects_response.h"

std::string expand_key_name(req_state *s, const std::string_view& key_template);
int make_canonical_context(req_state*, std::string_view&, std::string&);

namespace attachment = rgw::salad::attachment;
namespace data = rgw::salad::data;
namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;

namespace salad_api = rgw::salad;

namespace {

TEST_CASE("Native notification and encryption context borrow authenticated user facts",
          "[rgw][salad][request][identity]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWRados rados;
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  RGWUserInfo user;
  user.user_id = rgw_user {GENERATE("", "tenant"), "actual-user"};
  std::optional<RGWAccountInfo> account;
  if (GENERATE(false, true)) {
    account.emplace();
    account->id = "RGW12345678901234567";
  }
  state.auth.identity = rgw::auth::make_local_identity(user, account, "");
  state.owner = state.auth.identity->get_aclowner();
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  state.salad_native_bucket->bucket.name = "bucket";
  state.object_key.name = "object";
  const auto compatibility = GENERATE(false, true);
  std::string expected_tenant = user.user_id.tenant;
  std::string expected_namespace = expected_tenant.empty() ? user.user_id.id : expected_tenant;
  if (compatibility) {
    RGWUserInfo applied;
    applied.user_id = rgw_user {"provider-tenant", "applied-user"};
    state.user = std::make_unique<rgw::sal::RadosUser>(nullptr, applied);
    expected_namespace = expected_tenant = "provider-tenant";
    CHECK(&state.user->get_id() == &rgw::auth::request_user_id(state));
    CHECK(&state.user->get_info() == &rgw::auth::request_user_info(state));
  }
  if (!compatibility) {
    CHECK(&user.user_id == &rgw::auth::request_user_id(state));
    CHECK(&user == &rgw::auth::request_user_info(state));
  }
  std::string_view encoded;
  std::string cooked;
  REQUIRE(0 == make_canonical_context(&state, encoded, cooked));
  CHECK(rgw::from_base64(cooked) == fmt::format(
    R"({{"aws:s3:arn":"arn:aws:s3::{}:bucket/object"}})", expected_namespace));
  rgw::notify::reservation_t reservation {
    dpp, rados, state, *state.get_bucket_info(), state.bucket_attrs,
    state.object_key, {}, null_yield
  };
  CHECK(expected_tenant == reservation.user_tenant);
  CHECK(to_string(state.owner.id) == reservation.user_id);
  CHECK(nullptr == reservation.object);
  CHECK(nullptr == reservation.sal_bucket);
}

TEST_CASE("Data Lua borrows native users and preserves provider and absent user context",
          "[rgw][salad][request][identity][native-data-lua]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  RGWUserInfo user;
  user.user_id = rgw_user {"native-tenant", "native-user"};
  std::optional<RGWAccountInfo> account;
  if (GENERATE(false, true)) {
    account.emplace().id = "RGW12345678901234567";
    user.account_id = account->id;
  }
  state.auth.identity = rgw::auth::make_local_identity(user, account, "");
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  const rgw_user *expected = &user.user_id;
  SECTION("Observed native user") {}
  SECTION("Applied provider user takes precedence") {
    RGWUserInfo applied;
    applied.user_id = rgw_user {"provider-tenant", "provider-user"};
    state.user = std::make_unique<rgw::sal::RadosUser>(nullptr, applied);
    expected = &state.user->get_id();
  }
  SECTION("No authenticated identity") { state.auth.identity.reset(); expected = nullptr; }
  SECTION("No native bucket") { state.salad_native_bucket.reset(); expected = nullptr; }
  SECTION("Anonymous native identity") {
    account.reset();
    user.user_id = rgw_user {RGW_USER_ANON_ID};
    expected = nullptr;
  }
  const auto script = expected
    ? fmt::format(R"(
        assert(Request.User.Id == "{}")
        assert(Request.User.Tenant == "{}")
      )", expected->id, expected->tenant)
    : "assert(Request.User == nil)";
  rgw::lua::RGWObjFilter filter {&state, script};
  buffer::list bytes;
  bytes.append("payload");

  CHECK(0 == filter.execute(bytes, 0, "put_obj"));
  CHECK("payload" == bytes.to_str());
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE("SALad S3 admission parses object identities without a provider",
          "[rgw][salad][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process {};
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.op = GENERATE(OP_PUT, OP_POST, OP_GET, OP_HEAD, OP_DELETE);
  const auto dns_bucket = GENERATE(false, true);
  state.relative_uri = dns_bucket ? "/object" : "/photos/object";
  if (dns_bucket) {
    state.init_state.url_bucket = "photos";
  }
  state.info.request_params = "partNumber=1&uploadId=upload&versionId=version";

  REQUIRE(0 == RGWHandler_REST_S3::init_from_header(
    nullptr, &state, RGWFormat::XML, true));
  CHECK("photos" == state.init_state.url_bucket);
  CHECK("object" == state.object_key.name);
  CHECK("version" == state.object_key.instance);
  CHECK("upload" == state.info.args.get("uploadId"));
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE("Native metadata setters perform no source lifecycle I/O",
          "[rgw][salad][source-lifecycle]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  REQUIRE(0 == context._conf.set_val("rgw_salad_metadata_journal", "true"));
  context._conf.apply_changes(nullptr);
  REQUIRE(context._conf.get_val<bool>("rgw_salad_metadata_journal"));
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  // Neither service has a usable native connection or zone snapshot:
  librados::Rados rados;
  RGWSI_Zone zone {&context, nullptr, nullptr};
  RGWBucketInfo previous;
  previous.bucket = rgw_bucket {"tenant", "photos", "instance"};
  previous.bucket.marker = "marker";
  previous.layout.current_index.layout.type = rgw::BucketIndexType::Normal;
  previous.layout.current_index.layout.normal.num_shards = 11;
  previous.objv_tracker.read_version = {1, "bucket-version"};
  auto intended = previous;

  SECTION("versioning") {
    intended.flags |= BUCKET_VERSIONED;
  }
  SECTION("object-lock enablement") {
    intended.flags |= BUCKET_VERSIONED | BUCKET_OBJ_LOCK_ENABLED;
  }
  SECTION("website configuration") {
    intended.has_website = true;
    intended.website_conf.index_doc_suffix = "index.html";
  }
  SECTION("repeated setter") {
    intended.objv_tracker.read_version.ver = 20;
  }
  SECTION("quota and request policy") {
    intended.requester_pays = true;
    intended.quota.max_objects = 100;
  }
  SECTION("attribute-only metadata update") {
    intended.objv_tracker.write_version = {2, "bucket-version"};
  }
  SECTION("zone group metadata") {
    intended.zonegroup = "zonegroup";
  }
  SECTION("default storage class") {
    intended.placement_rule.storage_class = "COLD";
  }
  SECTION("internal extra-data pool") {
    intended.bucket.explicit_placement.data_extra_pool.name = "extra";
  }
  SECTION("unused explicit index pool") {
    intended.bucket.explicit_placement.index_pool.name = "index";
  }

  REQUIRE_FALSE(attachment::changes_bucket_metadata_source(previous, intended));
  auto change = attachment::rados_metadata_source_change::prepare_write(
    context, dpp, rados, zone, std::cref(previous), intended);

  REQUIRE(change);
  CHECK(0 == change->complete(dpp, intended));
}

TEST_CASE("Native source transitions include layout and placement changes",
          "[rgw][salad][source-lifecycle]")
{
  RGWBucketInfo previous;
  previous.bucket = rgw_bucket {"tenant", "photos", "instance"};
  auto intended = previous;

  SECTION("bucket identity") { intended.bucket.bucket_id = "replacement"; }
  SECTION("bucket marker") { intended.bucket.marker = "replacement"; }
  SECTION("index generation") { ++intended.layout.current_index.gen; }
  SECTION("shard naming") {
    previous.layout.current_index.layout.normal.num_shards = 0;
    intended.layout.current_index.layout.normal.num_shards = 1;
  }
  SECTION("shard count") { intended.layout.current_index.layout.normal.num_shards = 11; }
  SECTION("placement rule") { intended.placement_rule.name = "placement"; }
  SECTION("index pool") {
    previous.bucket.explicit_placement.data_pool.name = "data";
    intended.bucket.explicit_placement.data_pool.name = "data";
    intended.bucket.explicit_placement.index_pool.name = "index";
  }
  SECTION("data pool") { intended.bucket.explicit_placement.data_pool.name = "data"; }
  SECTION("target layout") { intended.layout.target_index = intended.layout.current_index; }
  SECTION("previous target layout") { previous.layout.target_index = previous.layout.current_index; }
  SECTION("reshard progress") { intended.layout.resharding = rgw::BucketReshardState::InProgress; }
  SECTION("vector conversion") { previous.flags |= BUCKET_VECTOR; }
  SECTION("deleted instance") { intended.flags |= BUCKET_DELETED; }
  SECTION("catalog enrollment") { intended.flags |= BUCKET_SALAD_CATALOG_ENROLLED; }

  CHECK(attachment::changes_bucket_metadata_source(previous, intended));
}

TEST_CASE("SALad encryption templates use retained native bucket values",
          "[rgw][salad][multipart][encryption]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.salad_native_bucket = std::make_unique<RGWBucketInfo>();
  auto& bucket = *state.salad_native_bucket;
  bucket.bucket.marker = "native-marker";
  bucket.owner = rgw_user {"tenant", "owner"};

  CHECK("keys/native-marker/owner/%" ==
        expand_key_name(&state, "keys/%bucket_id/%owner_id/%%"));
  bucket.owner = rgw_account_id {"RGW12345678901234567"};
  CHECK("RGW12345678901234567-native-marker" ==
        expand_key_name(&state, "%owner_id-%bucket_id"));
  CHECK("literal" == expand_key_name(&state, "literal"));
  CHECK("\uFFFD" == expand_key_name(&state, "%unsupported"));
  CHECK_FALSE(state.bucket);
  CHECK_FALSE(state.object);
}

TEST_CASE("SALad exposes resolved object results to request hooks",
          "[rgw][salad][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.resolved_object = rgw_resolved_object {
    .key = rgw_obj_key {"native-object", "version-17"},
    .size = 4096,
    .mtime = ceph::real_time {std::chrono::seconds {42}}
  };

  const auto lua = std::unique_ptr<lua_State, decltype(&lua_close)> {
    luaL_newstate(), lua_close
  };

  REQUIRE(lua);
  luaL_openlibs(lua.get());
  rgw::lua::request::create_top_metatable(lua.get(), &state, "get_obj");

  const auto script = R"(
    local object = Request.Object
    assert(object)
    assert(object.Name == "native-object")
    assert(object.Instance == "version-17")
    assert(object.Id ~= "")
    assert(object.Size == 4096)
    assert(object.MTime)
  )";
  const auto result = luaL_dostring(lua.get(), script);

  if (LUA_OK != result) {
    INFO(lua_tostring(lua.get(), -1));
  }

  CHECK(LUA_OK == result);
}

TEST_CASE("SALad request hooks expose an object key without a SAL object",
          "[rgw][salad][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.object_key = rgw_obj_key {"requested-object", "version-3"};

  const auto lua = std::unique_ptr<lua_State, decltype(&lua_close)> {
    luaL_newstate(), lua_close
  };

  REQUIRE(lua);
  luaL_openlibs(lua.get());
  rgw::lua::request::create_top_metatable(lua.get(), &state, "get_obj");

  const auto script = R"(
    local object = Request.Object
    assert(object)
    assert(object.Name == "requested-object")
    assert(object.Instance == "version-3")
    assert(object.Id ~= "")
    assert(object.Size == 0)
    assert(object.MTime)
  )";
  const auto result = luaL_dostring(lua.get(), script);

  if (LUA_OK != result) {
    INFO(lua_tostring(lua.get(), -1));
  }

  CHECK(LUA_OK == result);
}

TEST_CASE("SALad request hooks preserve an absent request object",
          "[rgw][salad][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};

  const auto lua = std::unique_ptr<lua_State, decltype(&lua_close)> {
    luaL_newstate(), lua_close
  };

  REQUIRE(lua);
  luaL_openlibs(lua.get());
  rgw::lua::request::create_top_metatable(lua.get(), &state, "get_obj");

  const auto result = luaL_dostring(lua.get(), "assert(Request.Object == nil)");

  if (LUA_OK != result) {
    INFO(lua_tostring(lua.get(), -1));
  }

  CHECK(LUA_OK == result);
}

TEST_CASE("SALad CopyFrom hooks preserve native source resolution",
          "[rgw][salad][copy][request]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.op_type = RGW_OP_COPY_OBJ;
  state.object_key = rgw_obj_key {"destination", "destination-version"};
  state.src_object_key = rgw_obj_key {"source"};

  const auto lua = std::unique_ptr<lua_State,
    decltype([](lua_State *state) noexcept { lua_close(state); })> {
    luaL_newstate()
  };
  REQUIRE(lua);
  luaL_openlibs(lua.get());
  rgw::lua::request::create_top_metatable(lua.get(), &state, "copy_obj");

  CHECK(LUA_OK == luaL_dostring(lua.get(), R"(
    assert(Request.Object.Name == "destination")
    assert(Request.CopyFrom.Object.Name == "source")
    assert(Request.CopyFrom.Object.Instance == "")
    assert(Request.CopyFrom.Object.Size == 0)
  )"));

  state.resolved_source_object = rgw_resolved_object {
    .key = rgw_obj_key {"source", "selected-version"},
    .size = 713,
    .mtime = ceph::real_time {std::chrono::seconds {42}}
  };
  CHECK(LUA_OK == luaL_dostring(lua.get(), R"(
    assert(Request.CopyFrom.Object.Name == "source")
    assert(Request.CopyFrom.Object.Instance == "selected-version")
    assert(Request.CopyFrom.Object.Size == 713)
    assert(Request.CopyFrom.Object.MTime)
    assert(Request.Object.Instance == "destination-version")
  )"));

  state.resolved_source_object->size = 89;
  CHECK(LUA_OK == luaL_dostring(lua.get(),
    "assert(Request.CopyFrom.Object.Size == 89)"));
  CHECK(state.src_object_key.instance.empty());
  CHECK_FALSE(state.src_object);
}

TEST_CASE("SALad bucket tags retain their RADOS storage semantics",
          "[rgw][salad][bucket-tags]")
{
  const auto tags = operation::bucket_tags {
    {.key = "department", .value = "engineering"},
    {.key = "department", .value = "operations"},
    {.key = "project", .value = "salad"}
  };
  RGWObjTags parsed;

  for (const auto& tag : tags) {
    parsed.add_tag(tag.key, tag.value);
  }

  const auto converted = integration::bucket_tags_for(parsed);

  REQUIRE(converted);
  CHECK(std::ranges::equal(tags, *converted));

  const auto encoded = integration::encoded_rados_bucket_tags_for(tags);

  REQUIRE(encoded);

  const auto decoded = integration::rados_bucket_tags_for(*encoded);

  REQUIRE(decoded);
  CHECK(std::ranges::equal(tags, *decoded));

  const integration::rados_bucket_attrs absent_attrs;
  const auto absent = integration::rados_bucket_tags_for(absent_attrs);

  REQUIRE(absent);
  CHECK_FALSE((*absent).has_value());

  auto present_attrs = integration::rados_bucket_attrs {
    {RGW_ATTR_TAGS, *encoded}
  };
  const auto present = integration::rados_bucket_tags_for(present_attrs);

  REQUIRE(present);
  REQUIRE((*present).has_value());
  CHECK(std::ranges::equal(tags, **present));

  const auto empty_encoded = integration::encoded_rados_bucket_tags_for({});

  REQUIRE(empty_encoded);
  present_attrs.insert_or_assign(RGW_ATTR_TAGS, *empty_encoded);

  const auto empty = integration::rados_bucket_tags_for(present_attrs);

  REQUIRE(empty);
  REQUIRE((*empty).has_value());
  CHECK((*empty)->empty());
}

TEST_CASE("SALad rejects malformed durable bucket tags",
          "[rgw][salad][bucket-tags]")
{
  ceph::buffer::list malformed;
  malformed.append(std::string(1, '\0'));

  const auto decoded = integration::rados_bucket_tags_for(malformed);

  REQUIRE_FALSE(decoded);
  CHECK(-EIO == decoded.error());
}

TEST_CASE("SALad retains the text bucket-tag compatibility format",
          "[rgw][salad][bucket-tags]")
{
  ceph::buffer::list text_format;
  std::string encoded;
  operation::bucket_tags expected;

  for (auto i = 0; i < 11; ++i) {
    const auto key = std::string(1, static_cast<char>('a' + i));
    const auto number = std::to_string(i);

    if (!std::empty(encoded)) {
      encoded += '&';
    }

    encoded += key + "=value" + number;
    expected.emplace_back(key, "value" + number);
  }

  text_format.append(encoded);
  const auto decoded = integration::rados_bucket_tags_for(text_format);

  REQUIRE(decoded);
  CHECK(std::ranges::equal(expected, *decoded));
}

data::object_time at(const std::chrono::year_month_day day,
                     const std::chrono::nanoseconds time)
{
  return data::object_time {std::chrono::sys_days {day} + time};
}

std::string direct_xml(
  const std::span<const RGWBucketEnt> buckets,
  const std::string_view continuation_token = {},
  std::vector<std::size_t> *fragments = nullptr,
  const std::string_view owner_id = "owner<&\"",
  const std::string_view display_name = "Owner's name")
{
  std::string output;
  const auto collect = [&](const std::string_view fragment) {
    output.append(fragment);
    if (fragments) {
      fragments->push_back(std::size(fragment));
    }
  };
  salad::rgw::xml_output xml {&collect,
    [](const void *context, const std::string_view fragment) {
      (*static_cast<decltype(collect) *>(context))(fragment);
    }, 16 * 1024};

  attachment::s3::begin_list_buckets_xml(xml, owner_id, display_name);
  attachment::s3::append_list_buckets_xml(xml, buckets);
  attachment::s3::finish_list_buckets_xml(xml, continuation_token);

  return output;
}

std::string formatter_xml(
  const std::span<const RGWBucketEnt> buckets,
  const std::string_view continuation_token = {})
{
  ceph::XMLFormatter formatter;
  formatter.output_header();
  formatter.open_array_section_in_ns(
    "ListAllMyBucketsResult", "http://s3.amazonaws.com/doc/2006-03-01/");
  formatter.open_object_section("Owner");
  formatter.dump_string("ID", "owner<&\"");
  formatter.dump_string("DisplayName", "Owner's name");
  formatter.close_section();
  formatter.open_array_section("Buckets");

  for (const auto& bucket : buckets) {
    std::array<char, 32> encoded {};
    rgw_to_iso8601(bucket.creation_time, encoded.data(),
                   static_cast<int>(std::size(encoded)));
    formatter.open_object_section("Bucket");
    formatter.dump_string("Name", bucket.bucket.name);
    formatter.dump_string("CreationDate", encoded.data());
    formatter.close_section();
  }

  formatter.close_section();

  if (!std::empty(continuation_token)) {
    formatter.dump_string("ContinuationToken", continuation_token);
  }

  formatter.close_section();

  std::ostringstream output;
  formatter.flush(output);

  return std::move(output).str();
}

RGWBucketEnt bucket_entry(std::string name, const data::object_time time)
{
  RGWBucketEnt entry;
  entry.bucket.name = std::move(name);
  entry.creation_time = ceph::real_time {
    std::chrono::duration_cast<ceph::real_time::duration>(time.time_since_epoch())};
  return entry;
}

std::vector<RGWBucketEnt> make_buckets(
  const std::size_t count)
{
  using namespace std::chrono_literals;

  std::vector<RGWBucketEnt> buckets;
  buckets.reserve(count);

  for (std::size_t i = 0; i < count; ++i) {
    buckets.push_back(bucket_entry(
      "bucket-" + std::to_string(i), at(
        std::chrono::year {2026} / std::chrono::September / 10,
        12h + 34min + 56s + std::chrono::nanoseconds {i})));
  }

  return buckets;
}

operation::object_listing_page make_objects(const std::size_t count)
{
  using namespace std::chrono_literals;

  operation::object_listing_page page {
    .bucket = {.name = "bucket"}
  };
  page.rows.reserve(count);

  for (std::size_t i = 0; i < count; ++i) {
    page.rows.push_back({
      .name = "object-" + std::to_string(i),
      .etag = "etag-" + std::to_string(i),
      .owner = {.id = "owner", .display_name = "Owner"},
      .mtime = at(
        std::chrono::year {2026} / std::chrono::September / 10,
        12h + std::chrono::nanoseconds {i}),
      .size = i,
      .visibility = data::version_visibility::current
    });
  }

  return page;
}

std::string direct_object_xml(
  const operation::object_listing_page& page,
  const attachment::s3::object_listing_response_options& options,
  std::vector<std::size_t> *fragments = nullptr)
{
  std::string output;

  attachment::s3::write_object_listing_xml(
    page, options, [&](const std::string_view fragment) {
      output.append(fragment);

      if (nullptr != fragments) {
        fragments->emplace_back(std::size(fragment));
      }
    });

  return output;
}

std::string formatter_object_xml(
  const operation::object_listing_page& page,
  const int max)
{
  ceph::XMLFormatter formatter;
  formatter.output_header();
  formatter.open_object_section_in_ns(
    "ListBucketResult", "http://s3.amazonaws.com/doc/2006-03-01/");
  formatter.dump_string("Name", page.bucket.name);
  formatter.dump_string("Prefix", "");
  formatter.dump_int("MaxKeys", max);
  formatter.dump_string("IsTruncated", page.truncated ? "true" : "false");

  for (const auto& row : page.rows) {
    std::array<char, 32> encoded {};
    const auto mtime = ceph::real_time {
      std::chrono::duration_cast<ceph::real_time::duration>(
        std::chrono::time_point_cast<std::chrono::seconds>(row.mtime)
          .time_since_epoch())
    };

    rgw_to_iso8601(mtime, std::begin(encoded),
                   static_cast<int>(std::size(encoded)));
    formatter.open_array_section("Contents");
    formatter.dump_string("Key", row.name);
    formatter.dump_string("LastModified", std::begin(encoded));
    formatter.dump_format("ETag", "\"%s\"", row.etag.c_str());
    formatter.dump_int("Size", row.size);
    formatter.dump_string("StorageClass", "STANDARD");
    formatter.open_object_section("Owner");
    formatter.dump_string("ID", row.owner.id);
    formatter.dump_string("DisplayName", row.owner.display_name);
    formatter.close_section();
    formatter.dump_string("Type", "Normal");
    formatter.close_section();
  }

  formatter.dump_string("Marker", "");
  formatter.close_section();

  std::ostringstream output;
  formatter.flush(output);

  return std::move(output).str();
}

} // namespace

TEST_CASE("SALad object-listing admission is narrow and atomic",
          "[rgw][salad][s3][response]")
{
  using salad_api::object_listing_route_features;
  using salad_api::supports_object_listing_route;

  constexpr auto supported = object_listing_route_features {
    .s3_xml = true
  };
  static_assert(supports_object_listing_route(supported));

  CHECK_FALSE(supports_object_listing_route({}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .website = true}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .system_request = true}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .unordered = true}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .explicit_shard = true}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .cache_request = true}));
  CHECK_FALSE(supports_object_listing_route(
    {.s3_xml = true, .v2_versions = true}));
}

TEST_CASE("SALad publishes canonical S3 ListObjects V1 XML",
          "[rgw][salad][s3][response]")
{
  using namespace std::chrono_literals;

  const operation::object_listing_page page {
    .bucket = {
      .tenant = "tenant<&",
      .name = "bucket"
    },
    .rows = {{
      .name = "photos/a b<&.jpg",
      .etag = "tag<&",
      .owner = {.id = "owner<&"},
      .mtime = at(std::chrono::year {2026} / std::chrono::September / 10,
                  12h + 34min + 56s + 999ms),
      .size = 12,
      .visibility = data::version_visibility::current,
      .restore = data::restore_status::ongoing,
      .appendable = true
    }},
    .common_prefixes = {"photos/sub dir/"},
    .next_marker = {.name = "photos/z"},
    .truncated = true
  };
  const auto output = direct_object_xml(page, {
    .prefix = "photos/",
    .delimiter = "/",
    .marker = "photos/0",
    .max = 2,
    .kind = attachment::s3::object_listing_response_kind::v1,
    .url_encode = true,
    .fetch_owner = true,
    .fetch_restore_status = true
  });

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<EncodingType>url</EncodingType>"
    "<Tenant>tenant&lt;&amp;</Tenant><Name>bucket</Name>"
    "<Prefix>photos/</Prefix><MaxKeys>2</MaxKeys>"
    "<Delimiter>/</Delimiter><IsTruncated>true</IsTruncated>"
    "<CommonPrefixes><Prefix>photos/sub%20dir/</Prefix></CommonPrefixes>"
    "<Contents><Key>photos%2Fa%20b%3C%26.jpg</Key>"
    "<LastModified>2026-09-10T12:34:56.000Z</LastModified>"
    "<ETag>&quot;tag&lt;&amp;&quot;</ETag><Size>12</Size>"
    "<StorageClass>STANDARD</StorageClass>"
    "<RestoreStatus><IsRestoreInProgress>true</IsRestoreInProgress>"
    "</RestoreStatus><Owner><ID>owner&lt;&amp;</ID></Owner>"
    "<Type>Appendable</Type></Contents><Marker>photos/0</Marker>"
    "<NextMarker>photos%2Fz</NextMarker></ListBucketResult>");
}

TEST_CASE("SALad publishes canonical S3 ListObjects V2 XML",
          "[rgw][salad][s3][response]")
{
  const operation::object_listing_page page {
    .bucket = {.name = "bucket"},
    .common_prefixes = {"logs/"},
    .next_marker = {.name = "next<&"},
    .truncated = true
  };
  const auto output = direct_object_xml(page, {
    .prefix = "",
    .delimiter = "/",
    .continuation_token = "token<&",
    .start_after = "start<&",
    .max = 1,
    .kind = attachment::s3::object_listing_response_kind::v2,
    .continuation_token_present = true,
    .start_after_present = true
  });

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Name>bucket</Name><Prefix></Prefix><MaxKeys>1</MaxKeys>"
    "<Delimiter>/</Delimiter><IsTruncated>true</IsTruncated>"
    "<CommonPrefixes><Prefix>logs/</Prefix></CommonPrefixes>"
    "<ContinuationToken>token&lt;&amp;</ContinuationToken>"
    "<NextContinuationToken>next&lt;&amp;</NextContinuationToken>"
    "<KeyCount>1</KeyCount><StartAfter>start&lt;&amp;</StartAfter>"
    "</ListBucketResult>");
}

TEST_CASE("SALad preserves zero-length S3 object-listing page semantics",
          "[rgw][salad][s3][response]")
{
  const operation::object_listing_page page {
    .bucket = {.name = "bucket"},
    .next_marker = {.name = "next"},
    .truncated = true
  };
  const auto output = direct_object_xml(page, {
    .max = 0,
    .kind = attachment::s3::object_listing_response_kind::v1
  });

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Name>bucket</Name><Prefix></Prefix><MaxKeys>0</MaxKeys>"
    "<IsTruncated>false</IsTruncated><Marker></Marker>"
    "<NextMarker>next</NextMarker></ListBucketResult>");
}

TEST_CASE("SALad publishes completed object restore status",
          "[rgw][salad][s3][response]")
{
  using namespace std::chrono_literals;

  const operation::object_listing_page page {
    .bucket = {.name = "bucket"},
    .rows = {{
      .name = "restored",
      .owner = {.id = "owner"},
      .restore_expiry = at(
        std::chrono::year {2026} / std::chrono::September / 11, 1h),
      .restore = data::restore_status::complete
    }}
  };
  const auto output = direct_object_xml(page, {
    .max = 1,
    .kind = attachment::s3::object_listing_response_kind::v2,
    .fetch_restore_status = true
  });

  CHECK(output.contains(
    "<RestoreStatus><IsRestoreInProgress>false</IsRestoreInProgress>"
    "<RestoreExpiryDate>2026-09-11T01:00:00.000Z</RestoreExpiryDate>"
    "</RestoreStatus>"));
}

TEST_CASE("SALad publishes canonical S3 ListVersions XML",
          "[rgw][salad][s3][response]")
{
  using namespace std::chrono_literals;

  const operation::object_listing_page page {
    .bucket = {.name = "versions"},
    .rows = {
      {
        .name = "key",
        .instance = "v2",
        .etag = "etag",
        .storage_class = "COLD",
        .owner = {.id = "owner", .display_name = "Owner"},
        .mtime = at(std::chrono::year {2026} / std::chrono::September / 10,
                    1h),
        .size = 7,
        .visibility = data::version_visibility::current
      },
      {
        .name = "key",
        .owner = {.id = "owner"},
        .mtime = at(std::chrono::year {2026} / std::chrono::September / 9,
                    1h),
        .visibility = data::version_visibility::noncurrent,
        .kind = data::object_kind::delete_marker
      }
    },
    .next_marker = {.name = "key", .instance = "v1"},
    .truncated = true
  };
  const auto output = direct_object_xml(page, {
    .marker = "before",
    .version_marker = "v0",
    .max = 2,
    .kind = attachment::s3::object_listing_response_kind::versions
  });

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Name>versions</Name><Prefix></Prefix><MaxKeys>2</MaxKeys>"
    "<IsTruncated>true</IsTruncated><KeyMarker>before</KeyMarker>"
    "<VersionIdMarker>v0</VersionIdMarker><NextKeyMarker>key</NextKeyMarker>"
    "<NextVersionIdMarker>v1</NextVersionIdMarker>"
    "<Version><Key>key</Key><VersionId>v2</VersionId><IsLatest>true</IsLatest>"
    "<LastModified>2026-09-10T01:00:00.000Z</LastModified>"
    "<ETag>&quot;etag&quot;</ETag><Size>7</Size>"
    "<StorageClass>COLD</StorageClass><Owner><ID>owner</ID>"
    "<DisplayName>Owner</DisplayName></Owner><Type>Normal</Type></Version>"
    "<DeleteMarker><Key>key</Key><VersionId>null</VersionId>"
    "<IsLatest>false</IsLatest>"
    "<LastModified>2026-09-09T01:00:00.000Z</LastModified>"
    "<Owner><ID>owner</ID></Owner><Type>Normal</Type></DeleteMarker>"
    "</ListVersionsResult>");
}

TEST_CASE("SALad object-listing XML publication coalesces fragments",
          "[rgw][salad][s3][response]")
{
  operation::object_listing_page page {
    .bucket = {.name = "bucket"}
  };
  page.rows.resize(1'000);
  page.common_prefixes.resize(1'000);

  for (std::size_t i = 0; i < std::size(page.rows); ++i) {
    page.rows[i].name = "object-" + std::to_string(i);
    page.rows[i].etag = "etag";
    page.common_prefixes[i] = "prefix-" + std::to_string(i) + '/';
  }

  std::vector<std::size_t> fragments;
  const auto output = direct_object_xml(page, {
    .max = 1'000,
    .kind = attachment::s3::object_listing_response_kind::v1
  }, &fragments);

  CHECK(1 < std::size(fragments));
  CHECK(std::size(fragments) < 8);
  CHECK(std::ranges::all_of(fragments, [](const auto size) { return size <= 64 * 1024; }));
  CHECK(output.starts_with("<?xml version=\"1.0\""));
  CHECK(output.ends_with("</ListBucketResult>"));
}

TEST_CASE("SALad canonical S3 object XML matches the existing formatter",
          "[rgw][salad][s3][response]")
{
  const auto page = make_objects(7);

  CHECK(direct_object_xml(page, {
          .max = 7,
          .kind = attachment::s3::object_listing_response_kind::v1,
          .fetch_owner = true
        }) == formatter_object_xml(page, 7));
}



TEST_CASE("SALad publishes canonical S3 bucket records as XML",
          "[rgw][salad][s3][response]")
{
  using namespace std::chrono_literals;

  const std::vector buckets {
    bucket_entry("bucket-<one>&", at(
        std::chrono::year {2026} / std::chrono::September / 10,
        12h + 34min + 56s + 123456789ns)),
    bucket_entry("bucket-two", at(
        std::chrono::year {2026} / std::chrono::September / 11, 0ns))
  };
  const auto output = direct_xml(buckets, "bucket-<two>");

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListAllMyBucketsResult "
    "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Owner><ID>owner&lt;&amp;&quot;</ID>"
    "<DisplayName>Owner&apos;s name</DisplayName></Owner><Buckets>"
    "<Bucket><Name>bucket-&lt;one&gt;&amp;</Name>"
    "<CreationDate>2026-09-10T12:34:56.123Z</CreationDate></Bucket>"
    "<Bucket><Name>bucket-two</Name>"
    "<CreationDate>2026-09-11T00:00:00.000Z</CreationDate></Bucket>"
    "</Buckets><ContinuationToken>bucket-&lt;two&gt;</ContinuationToken>"
    "</ListAllMyBucketsResult>");
}

TEST_CASE("SALad canonical S3 bucket XML matches the existing formatter",
          "[rgw][salad][s3][response]")
{
  const auto buckets = make_buckets(7);

  CHECK(direct_xml(buckets, "bucket-6") ==
        formatter_xml(buckets, "bucket-6"));
}



TEST_CASE("SALad canonical S3 bucket XML omits absent optional values",
          "[rgw][salad][s3][response]")
{
  const auto output = direct_xml({}, {}, nullptr, "owner", {});

  CHECK(output ==
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
    "<ListAllMyBucketsResult "
    "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Owner><ID>owner</ID></Owner><Buckets></Buckets>"
    "</ListAllMyBucketsResult>");
}

TEST_CASE("SALad owner XML bounds fragments within a large backend chunk",
          "[rgw][salad][s3][response]")
{
  const auto buckets = make_buckets(1'000);
  std::vector<std::size_t> fragments;
  const auto output = direct_xml(buckets, "bucket-999", &fragments);

  CHECK(output == formatter_xml(buckets, "bucket-999"));
  CHECK(1 < std::size(fragments));
  CHECK(std::ranges::all_of(fragments, [](const auto size) { return size <= 16 * 1024; }));
}

TEST_CASE("SALad XML bounds escaping across every byte value",
          "[rgw][salad][s3][response]")
{
  const std::size_t target = GENERATE(6, 7, 16 * 1024);
  std::string value;
  for (unsigned i = 0; i < 256; ++i) {
    value.push_back(static_cast<char>(i));
  }
  for (unsigned i = 0; i < 8; ++i) {
    value.append(value);
  }

  std::string output;
  std::size_t largest = 0;
  const auto collect = [&](const std::string_view fragment) {
    largest = std::max(largest, std::size(fragment));
    output.append(fragment);
  };
  salad::rgw::xml_output xml {&collect,
    [](const void *context, const std::string_view fragment) {
      (*static_cast<decltype(collect) *>(context))(fragment);
    }, target};
  xml.append("prefix:");
  xml.escaped(value);
  xml.append(value);
  xml.append('!');
  xml.flush();

  std::string expected {"prefix:"};
  append_xml_escaped(expected, value);
  expected.append(value).push_back('!');
  CHECK(expected == output);
  CHECK(largest <= target);
}


TEST_CASE("Native multipart checksum negotiation preserves old bodies and rejects corruption",
          "[rgw][salad][multipart][checksum][codec]")
{
  const auto stored_metadata = [](const std::uint8_t version,
                                 const std::uint16_t algorithm,
                                 const std::uint16_t flags) {
    multipart_upload_info defaults;
    ceph::buffer::list encoded;
    ENCODE_START(version, 1, encoded);
    encode(defaults.dest_placement, encoded);
    if (version >= 2) {
      encode(defaults.obj_retention_exist, encoded);
      encode(defaults.obj_legal_hold_exist, encoded);
      encode(defaults.obj_retention, encoded);
      encode(defaults.obj_legal_hold, encoded);
    }
    if (version >= 3) {
      encode(algorithm, encoded);
    }
    if (version >= 4) {
      encode(flags, encoded);
    }
    ENCODE_FINISH(encoded);
    return encoded;
  };
  multipart_upload_info information;

  SECTION("Bodies before negotiation imply composite for every stored algorithm") {
    for (const auto type : {rgw::cksum::Type::crc32, rgw::cksum::Type::sha256}) {
      const auto encoded = stored_metadata(3, std::to_underlying(type), 0);
      auto position = std::cbegin(encoded);
      decode(information, position);
      CHECK(type == information.cksum_type);
      CHECK(rgw::cksum::Cksum::FLAG_COMPOSITE == information.cksum_flags);
      CHECK("COMPOSITE" == std::string_view {
        std::get<1>(rgw::cksum::get_part_checksum_type(information.cksum_flags))});
    }
  }
  SECTION("Bodies with negotiation retain full-object and composite selections") {
    for (const auto flags : {rgw::cksum::Cksum::FLAG_FULL_OBJECT,
                            rgw::cksum::Cksum::FLAG_COMPOSITE}) {
      const auto encoded = stored_metadata(4, std::to_underlying(rgw::cksum::Type::crc32), flags);
      auto position = std::cbegin(encoded);
      decode(information, position);
      CHECK(flags == information.cksum_flags);
    }
  }
  SECTION("Older bodies clear negotiation in a reused destination") {
    for (const auto version : {1, 2, 3}) {
      information.cksum_type = rgw::cksum::Type::sha256;
      information.cksum_flags = rgw::cksum::Cksum::FLAG_COMPOSITE;
      information.creation.emplace();
      const auto encoded = stored_metadata(version, 0, 0);
      auto position = std::cbegin(encoded);
      decode(information, position);
      CHECK(rgw::cksum::Type::none == information.cksum_type);
      CHECK(rgw::cksum::Cksum::FLAG_CKSUM_NONE == information.cksum_flags);
      CHECK_FALSE(information.creation.has_value());
    }
  }
  SECTION("Unknown stored numbers fail before descriptor lookup") {
    for (const auto version : {3, 4}) {
      for (const auto algorithm : {std::size(rgw::cksum::Cksum::checksums), std::size_t {0xFFFF}}) {
        const auto encoded = stored_metadata(version, algorithm, 0);
        auto position = std::cbegin(encoded);
        REQUIRE_THROWS_AS(decode(information, position), ceph::buffer::error);
      }
    }
  }
}


TEST_CASE("Native multipart creation facts retain full-width time and actor identity",
          "[rgw][salad][multipart][creation][codec]")
{
  using ::rgw::multipart::creation_origin;
  using ::rgw::multipart::creation_record;
  using ::rgw::multipart::initiator;
  using namespace std::chrono_literals;

  for (const auto count : {std::uint64_t {0}, std::uint64_t {1},
                          (std::uint64_t {1} << 32) * 1'000'000'000 + 123,
                          std::numeric_limits<std::uint64_t>::max()}) {
    for (const auto origin : {creation_origin::initiation,
                              creation_origin::index_observation,
                              creation_origin::metadata_observation}) {
      multipart_upload_info original;
      original.dest_placement.storage_class = "COLD";
      original.cksum_type = rgw::cksum::Type::crc32c;
      original.cksum_flags = rgw::cksum::Cksum::FLAG_FULL_OBJECT;
      original.creation = creation_record {
        .initiated = ceph::real_time {ceph::timespan {count}},
        .observed = ceph::real_time {77ns},
        .origin = origin,
        .actor = initiator {
          .id = "arn:aws:sts::123456789012:assumed-role/role/session",
          .display_name = "actor<&>"
        }
      };
      ceph::buffer::list encoded;
      encode(original, encoded);
      multipart_upload_info decoded;
      auto position = std::cbegin(encoded);
      decode(decoded, position);

      CHECK(position.end());
      REQUIRE(decoded.creation.has_value());
      CHECK((original.creation == decoded.creation));
      CHECK("COLD" == decoded.dest_placement.storage_class);
      CHECK(original.cksum_type == decoded.cksum_type);
      CHECK(original.cksum_flags == decoded.cksum_flags);
    }
  }

  SECTION("Missing historical actors stay absent through another body write") {
    multipart_upload_info original;
    original.creation = creation_record {
      .initiated = ceph::real_time {13ns},
      .observed = ceph::real_time {29ns},
      .origin = creation_origin::index_observation
    };
    for (int pass = 0; 2 > pass; ++pass) {
      ceph::buffer::list encoded;
      encode(original, encoded);
      auto position = std::cbegin(encoded);
      decode(original, position);
      REQUIRE(original.creation.has_value());
      CHECK_FALSE(original.creation->actor.has_value());
      CHECK(creation_origin::index_observation == original.creation->origin);
      CHECK(ceph::real_time {13ns} == original.creation->initiated);
      CHECK(ceph::real_time {29ns} == original.creation->observed);
    }
  }

  SECTION("A version-four body clears creation facts in a reused destination") {
    ceph::buffer::list encoded;
    multipart_upload_info original;
    ENCODE_START(4, 1, encoded);
    encode(original.dest_placement, encoded);
    encode(original.obj_retention_exist, encoded);
    encode(original.obj_legal_hold_exist, encoded);
    encode(original.obj_retention, encoded);
    encode(original.obj_legal_hold, encoded);
    encode(std::uint16_t {0}, encoded);
    encode(std::uint16_t {0}, encoded);
    ENCODE_FINISH(encoded);
    original.creation.emplace();
    auto position = std::cbegin(encoded);
    decode(original, position);
    CHECK_FALSE(original.creation.has_value());
  }

  SECTION("Unknown creation provenance fails instead of inventing an initiation") {
    ceph::buffer::list encoded;
    ENCODE_START(1, 1, encoded);
    encode(std::uint64_t {13}, encoded);
    encode(std::uint64_t {29}, encoded);
    encode(std::uint8_t {0xFF}, encoded);
    encode(std::uint8_t {0}, encoded);
    ENCODE_FINISH(encoded);
    auto position = std::cbegin(encoded);
    creation_record decoded;
    CHECK_THROWS_AS(decode(decoded, position), ceph::buffer::malformed_input);
  }
}

TEST_CASE("Multipart S3 upload fields preserve actual actors and immutable creation",
          "[rgw][multipart][listing][s3]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context, process, &environment, 0};
  state.formatter = new ceph::XMLFormatter;
  rgw::multipart::upload_listing_entry upload {
    .key = "folder/é<&",
    .upload_id = "2~real<&",
    .owner = {.id = rgw_account_id {"RGW12345678901234567"}, .display_name = "resource owner"},
    .descriptor = rgw::multipart::listing_descriptor {
      .creation = {
        .initiated = ceph::real_time {std::chrono::seconds {7}},
        .observed = ceph::real_time {std::chrono::seconds {8}},
        .actor = rgw::multipart::initiator {.id = "actual<&actor", .display_name = "actor name"}
      },
      .storage_class = "COLD",
      .checksum_type = rgw::cksum::Type::crc32c,
      .checksum_flags = rgw::cksum::Cksum::FLAG_FULL_OBJECT
    },
    .fallback_mtime = ceph::real_time {std::chrono::seconds {99}},
    .fallback_storage_class = "ARCHIVE"
  };
  bool encoded = false;
  SECTION("Actual actor and immutable initiation") {}
  SECTION("Unrecoverable actor stays absent") { upload.descriptor->creation.actor.reset(); }
  SECTION("Older row uses only available facts") { upload.descriptor.reset(); }
  SECTION("Composite negotiation") {
    upload.descriptor->checksum_flags = rgw::cksum::Cksum::FLAG_COMPOSITE;
  }
  SECTION("No checksum stays absent") { upload.descriptor->checksum_type = rgw::cksum::Type::none; }
  SECTION("URL encoding affects the logical key") { encoded = true; }
  rgw::salad::attachment::s3::write_multipart_upload(state, upload, encoded);
  std::ostringstream output;
  state.formatter->flush(output);
  const auto xml = output.str();
  CHECK(std::string::npos != xml.find("<UploadId>2~real&lt;&amp;</UploadId>"));
  CHECK(std::string::npos != xml.find("<Owner><ID>RGW12345678901234567</ID>"));
  if (encoded) {
    CHECK(std::string::npos != xml.find("<Key>folder/%C3%A9%3C%26</Key>"));
  } else {
    CHECK(std::string::npos != xml.find("<Key>folder/é&lt;&amp;</Key>"));
  }
  if (upload.descriptor) {
    CHECK(std::string::npos != xml.find("<StorageClass>COLD</StorageClass>"));
    CHECK(std::string::npos != xml.find("<Initiated>1970-01-01T00:00:07"));
    if (upload.descriptor->creation.actor) {
      CHECK(std::string::npos != xml.find("<Initiator><ID>actual&lt;&amp;actor</ID>"));
      CHECK(std::string::npos != xml.find("<DisplayName>actor name</DisplayName>"));
    } else {
      CHECK(std::string::npos == xml.find("<Initiator>"));
    }
    if (rgw::cksum::Type::none != upload.descriptor->checksum_type) {
      CHECK(std::string::npos != xml.find("<ChecksumAlgorithm>CRC32C</ChecksumAlgorithm>"));
      CHECK(std::string::npos != xml.find(
        rgw::cksum::Cksum::FLAG_COMPOSITE == upload.descriptor->checksum_flags
          ? "<ChecksumType>COMPOSITE</ChecksumType>" : "<ChecksumType>FULL_OBJECT</ChecksumType>"));
    } else {
      CHECK(std::string::npos == xml.find("<ChecksumAlgorithm>"));
      CHECK(std::string::npos == xml.find("<ChecksumType>"));
    }
  } else {
    CHECK(std::string::npos == xml.find("<Initiator>"));
    CHECK(std::string::npos != xml.find("<StorageClass>ARCHIVE</StorageClass>"));
    CHECK(std::string::npos != xml.find("<Initiated>1970-01-01T00:01:39"));
    CHECK(std::string::npos == xml.find("<ChecksumAlgorithm>"));
    CHECK(std::string::npos == xml.find("<ChecksumType>"));
  }
}


TEST_CASE("Native CRC combination honors composite and full-object negotiation",
          "[rgw][salad][multipart][checksum]")
{
  using rgw::cksum::Cksum;
  // Independent vectors for the ASCII parts "123456789" and "abcdef".
  for (const auto& [type, first, second, full, composite] : std::array {
         std::tuple {rgw::cksum::Type::crc32, "y/Q5Jg==", "S4457w==", "orT9Yg==", "JqSN5g=="},
         std::tuple {rgw::cksum::Type::crc32c, "4waSgw==", "U7zv8Q==", "accmpQ==", "IR/mew=="}
       }) {
    const auto first_part = Cksum {type, first, Cksum::CtorStyle::from_armored};
    const auto second_part = Cksum {type, second, Cksum::CtorStyle::from_armored};
    for (const auto flags : {Cksum::FLAG_FULL_OBJECT, Cksum::FLAG_COMPOSITE}) {
      auto combiner = rgw::cksum::CombinerFactory(type, flags);
      REQUIRE(combiner);
      combiner->append(first_part, 9);
      combiner->append(second_part, 6);
      const auto checksum = combiner->final();
      const auto is_composite = flags == Cksum::FLAG_COMPOSITE;
      CHECK((is_composite ? composite : full) == checksum.to_armor());
      CHECK(is_composite == checksum.composite());
    }
  }
}
