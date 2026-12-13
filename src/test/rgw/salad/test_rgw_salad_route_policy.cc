// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <initializer_list>
#include <iterator>
#include <ostream>
#include <ranges>
#include <string>
#include <string_view>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/attachment/route_options.h"

namespace salad_api = rgw::salad;

namespace {

using salad_api::request_route;

class route_dpp final : public DoutPrefixProvider {
  CephContext& context;

public:
  explicit route_dpp(CephContext& context) noexcept
    : context {context}
  {}

  CephContext *get_cct() const override
  {
    return &context;
  }

  unsigned get_subsys() const override
  {
    return 0;
  }

  std::ostream& gen_prefix(std::ostream& out) const override
  {
    return out;
  }
};

void set_option(CephContext& context, const std::string_view option,
                const std::string_view value)
{
  REQUIRE(0 == context._conf.set_val(option, std::string {value}));
}

TEST_CASE("SALad route profiles are coherent and fail closed",
          "[rgw][salad][route-policy]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  route_dpp dpp {context};

  set_option(context, "rgw_salad_profile", "none");

  CHECK(salad_api::route_enabled(dpp, request_route::bucket_policy_status));
  CHECK(salad_api::route_enabled(dpp, request_route::bucket_policy));
  CHECK(salad_api::detail::development_option_for(request_route::bucket_policy).empty());
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_policy", "false"));
  CHECK(salad_api::detail::development_option_for(request_route::bucket_policy_status).empty());
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_policy_status", "false"));

  for (const auto route : {request_route::bucket_encryption, request_route::bucket_ownership,
                          request_route::bucket_website, request_route::bucket_object_lock,
                          request_route::bucket_replication, request_route::bucket_acl,
                          request_route::get_bucket_tagging, request_route::get_public_access_block,
                          request_route::bucket_logging, request_route::object_metadata_views,
                          request_route::list_multipart_uploads, request_route::list_parts,
                          request_route::delete_bucket_tagging, request_route::delete_public_access_block,
                          request_route::delete_object_tagging, request_route::bucket_tags,
                          request_route::public_access_block, request_route::put_bucket_versioning,
                          request_route::put_object_tagging, request_route::put_object_retention,
                          request_route::put_object_legal_hold, request_route::put_object_acl}) {
    CHECK(salad_api::route_enabled(dpp, route));
    CHECK(salad_api::detail::development_option_for(route).empty());
  }
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_encryption", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_ownership", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_website", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_object_lock", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_replication", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_acl", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_get_bucket_tagging", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_get_public_access_block", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_logging", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_object_metadata_views", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_list_multipart_uploads", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_list_parts", "false"));
  set_option(context, "rgw_salad_route_multipart", "false");
  CHECK(salad_api::route_enabled(dpp, request_route::list_parts));
  set_option(context, "rgw_salad_route_object_metadata", "false");
  CHECK(salad_api::route_enabled(dpp, request_route::object_metadata_views));
  CHECK_FALSE(salad_api::route_enabled(dpp, request_route::object_metadata));
  for (const auto value : {"false", "true"}) {
    CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_tags", value));
    CHECK(0 != context._conf.set_val("rgw_salad_route_public_access_block", value));
    CHECK(salad_api::route_enabled(dpp, request_route::get_bucket_tagging));
    CHECK(salad_api::route_enabled(dpp, request_route::get_public_access_block));
    CHECK(salad_api::route_enabled(dpp, request_route::bucket_tags));
    CHECK(salad_api::route_enabled(dpp, request_route::public_access_block));
  }

  CHECK(salad_api::detail::development_option_for(request_route::get_bucket_versioning).empty());
  CHECK(0 != context._conf.set_val("rgw_salad_route_get_bucket_versioning", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_versioning", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_put_bucket_versioning", "false"));
  CHECK(salad_api::route_enabled(dpp, request_route::get_bucket_versioning));
  CHECK(salad_api::route_enabled(dpp, request_route::put_bucket_versioning));
  CHECK(0 != context._conf.set_val("rgw_salad_route_put_bucket_versioning", "true"));
  CHECK(salad_api::route_enabled(dpp, request_route::get_bucket_versioning));
  CHECK(salad_api::route_enabled(dpp, request_route::put_bucket_versioning));

  CHECK(salad_api::detail::development_option_for(request_route::get_bucket_location).empty());
  CHECK(0 != context._conf.set_val("rgw_salad_route_get_bucket_location", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_bucket_info", "false"));
  CHECK(0 != context._conf.set_val("rgw_salad_route_head_bucket", "false"));
  CHECK(salad_api::detail::development_option_for(request_route::head_bucket).empty());
  CHECK(salad_api::route_enabled(dpp, request_route::get_bucket_location));
  CHECK(salad_api::route_enabled(dpp, request_route::head_bucket));

  // Development mode retains the exact, independently selectable routes:
  for (const auto [index, option] : std::views::enumerate(
         salad_api::detail::development_route_options)) {
    const auto route = static_cast<request_route>(index);

    if (option.empty()) {
      CHECK(salad_api::route_enabled(dpp, route));
      continue;
    }

    set_option(context, option, "true");
    CHECK(salad_api::route_enabled(dpp, route));
    set_option(context, option, "false");
    CHECK_FALSE(salad_api::route_enabled(dpp, route));
  }

  // The coherent profile does not admit per-route subtraction:
  set_option(context, "rgw_salad_profile", "ordinary-s3");

  for (const auto [index, option] : std::views::enumerate(
         salad_api::detail::development_route_options)) {
    CAPTURE(option);
    CHECK(salad_api::route_enabled(dpp, static_cast<request_route>(index)));
  }

  CHECK(0 != context._conf.set_val("rgw_salad_profile", "unknown"));

  CHECK_FALSE(salad_api::route_enabled(
    dpp, static_cast<request_route>(-1)));
  CHECK_FALSE(salad_api::route_enabled(
    dpp, static_cast<request_route>(
      std::size(salad_api::detail::development_route_options))));

  set_option(context, "rgw_salad_profile", "none");
  CHECK(salad_api::route_enabled(dpp, request_route::head_bucket));

  set_option(context, "rgw_salad_metadata_journal", "true");
  set_option(context, "rgw_salad_fdb_metadata_projection", "true");
  const auto metadata = salad_api::attachment::fdb_metadata_switches_for(context._conf);
  CHECK(salad_api::attachment::fdb_metadata_projection_enabled(metadata));
}

TEST_CASE("SALad metadata gates observe current configuration",
          "[rgw][salad][route-policy][fdb]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  for (auto bits = 0u; bits != 16u; ++bits) {
    CAPTURE(bits);
    set_option(context, "rgw_salad_metadata_journal", bits & 1u ? "true" : "false");
    set_option(context, "rgw_salad_fdb_metadata_projection", bits & 2u ? "true" : "false");
    set_option(context, "rgw_salad_fdb_metadata_authoritative_head", bits & 4u ? "true" : "false");
    set_option(context, "rgw_salad_catalog_store", bits & 8u ? "foundationdb" : "rados");

    const auto switches = salad_api::attachment::fdb_metadata_switches_for(context._conf);
    CHECK(salad_api::attachment::fdb_metadata_projection_enabled(switches) ==
          salad_api::attachment::fdb_metadata_projection_enabled(context._conf));
    CHECK(salad_api::attachment::fdb_metadata_authoritative_head_enabled(switches) ==
          salad_api::attachment::fdb_metadata_authoritative_head_enabled(context._conf));
  }
}

} // namespace
