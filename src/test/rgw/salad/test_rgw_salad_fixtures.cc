#include <catch2/catch_test_macros.hpp>

#include "codec/zpp.h"
#include "test_rgw_salad_samples.h"

namespace datum = ceph::salad::datum;
namespace samples = rgw::salad::test;

TEST_CASE("SALAD sample records have binary representations", "[rgw][salad][fixtures]")
{
  const auto owner = samples::sample_owner();
  const auto storage = samples::sample_storage_state();

  CHECK(!datum::to_bytes(owner).empty());
  CHECK(!datum::to_bytes(storage).empty());
}
