#include "salad/attachment/fdb_metadata_config.h"
#include "common/ceph_context.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <string_view>

namespace attachment = rgw::salad::attachment;

TEST_CASE("FDB availability is independent of projection and desired catalog",
  "[rgw][salad][fdb][config]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const auto set = [&](const std::string_view name, const std::string_view value) {
    REQUIRE(0 == context._conf.set_val(name, std::string {value}));
  };
  for (auto bits = 0u; bits != 32u; ++bits) {
    CAPTURE(bits);
    set("rgw_salad_metadata_journal", bits & 1u ? "true" : "false");
    set("rgw_salad_fdb_metadata_projection", bits & 2u ? "true" : "false");
    set("rgw_salad_fdb_metadata_authoritative_head", bits & 4u ? "true" : "false");
    set("rgw_salad_catalog_store", bits & 8u ? "foundationdb" : "rados");
    set("rgw_salad_fdb_runtime", bits & 16u ? "true" : "false");

    const auto switches = attachment::fdb_metadata_switches_for(context._conf);
    CHECK((0u != (bits & 30u)) == attachment::fdb_metadata_requested(switches));
    CHECK((3u == (bits & 3u)) == attachment::fdb_metadata_projection_enabled(switches));
    CHECK((7u == (bits & 7u)) ==
      attachment::fdb_metadata_authoritative_head_enabled(switches));
  }
}
