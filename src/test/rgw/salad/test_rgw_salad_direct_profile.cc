#include "salad/attachment/route_config.h"
#include "common/ceph_context.h"
#include "common/dout.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <string>
#include <string_view>

TEST_CASE("Direct S3 profile enables lifecycle routes without per-route subtraction", "[salad][config]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  constexpr std::array<std::string_view, 6> options {"rgw_salad_route_create_bucket",
    "rgw_salad_route_delete_bucket", "rgw_salad_route_get_object", "rgw_salad_route_put_object",
    "rgw_salad_route_delete_object", "rgw_salad_route_multi_delete"};
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "none"));
  for (const auto option : options) {
    REQUIRE(0 == context._conf.set_val(option, "false"));
    CHECK_FALSE(rgw::salad::configured_route_enabled(dpp, option));
  }
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "direct-s3"));
  for (const auto option : options) {
    CHECK(rgw::salad::configured_route_enabled(dpp, option));
  }
  CHECK_FALSE(rgw::salad::configured_route_enabled(dpp, {}));
}
