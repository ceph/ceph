// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "operation/listing_plan.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <string>
#include <string_view>

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace op = rgw::salad::operation;
namespace datum = ceph::salad::datum;
namespace iv = datum::interval;

TEST_CASE("SALad cursor intervals exclude both markers and retain escaped keys",
          "[rgw][salad][listing][bounds]")
{
  const data::object_list_query request {
    .bucket = {"tenant", "bucket", "instance"},
    .prefix = "2026/",
    .marker = {.name = "2026/b"},
    .end_marker = {.name = "2026/d"},
    .ns = "objects"
  };
  const auto plan = op::plan_object_listing(request);

  struct candidate final {
    std::string name;
    bool selected;
  };
  const std::array candidates {
    candidate {"2025/z", false},
    candidate {"2026/a", false},
    candidate {"2026/b", false},
    candidate {std::string {"2026/b\0child", 12}, true},
    candidate {"2026/c", true},
    candidate {"2026/d", false},
    candidate {"2026/e", false},
    candidate {"2027/a", false}
  };

  for (const auto& candidate : candidates) {
    const auto encoded = key::current_index_key(request.bucket, request.ns, candidate.name);

    CHECK(iv::contains(op::scan(plan), datum::key::key_view(encoded)) == candidate.selected);
  }

  REQUIRE(op::residuals(plan).marker);
  CHECK(*op::residuals(plan).marker == request.marker);
  REQUIRE(op::residuals(plan).end_marker);
  CHECK(*op::residuals(plan).end_marker == request.end_marker);
}

TEST_CASE("SALad cursor intersections clamp to the prefix or become empty",
          "[rgw][salad][listing][bounds]")
{
  struct window final {
    std::string_view marker;
    std::string_view end_marker;
    bool empty;
    bool contains_middle;
  };
  const std::array windows {
    window {"", "", false, true},
    window {"2025/z", "2027/a", false, true},
    window {"2027/a", "", true, false},
    window {"", "2025/z", true, false},
    window {"2026/c", "2026/c", true, false},
    window {"2026/d", "2026/b", true, false}
  };

  for (const auto& window : windows) {
    const data::object_list_query request {
      .bucket = {"tenant", "bucket", "instance"},
      .prefix = "2026/",
      .marker = {.name = std::string {window.marker}},
      .end_marker = {.name = std::string {window.end_marker}}
    };
    const auto plan = op::plan_object_listing(request);
    const auto middle = key::current_index_key(request.bucket, request.ns, "2026/c");

    CHECK(iv::is_empty(op::scan(plan)) == window.empty);
    CHECK(iv::contains(op::scan(plan), datum::key::key_view(middle)) == window.contains_middle);
  }
}
