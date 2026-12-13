#include "common/ceph_context.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_rados.h"
#include "rgw_multi.h"
#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_core.h"

#include <catch2/catch_test_macros.hpp>
#include <fmt/format.h>

#include <cerrno>
#include <map>
#include <string>

namespace {

class part_store final : public RGWSI_SysObj_Core
{
public:
  std::map<std::string, bufferlist> rows;
  unsigned bounded_reads = 0;
  unsigned complete_reads = 0;
  int status = 0;

public:
  explicit part_store(CephContext& context) : RGWSI_SysObj_Core(&context) {}

  int omap_get_vals(const DoutPrefixProvider *, const rgw_raw_obj&,
    const std::string& marker, std::uint64_t count, std::map<std::string, bufferlist> *result,
    bool *, optional_yield) override
  {
    ++bounded_reads;
    if (status < 0) {
      return status;
    }

    for (auto row = rows.upper_bound(marker); row != rows.end() && count; ++row, --count) {
      result->insert(*row);
    }
    return 0;
  }

  int omap_get_all(const DoutPrefixProvider *, const rgw_raw_obj&,
    std::map<std::string, bufferlist> *result, optional_yield) override
  {
    ++complete_reads;
    *result = rows;
    return status;
  }

  void add(const std::uint32_t number, std::string key = {})
  {
    RGWUploadPartInfo part;
    part.num = number;
    part.size = number * 100;
    part.accounted_size = number * 97;
    part.etag = "part-etag";
    part.encode(rows[key.empty() ? fmt::format("part.{:08}", number) : key]);
  }
};

class system_objects final : public RGWSI_SysObj
{
public:
  system_objects(CephContext& context, part_store& store) : RGWSI_SysObj(&context)
  {
    init(nullptr, &store);
  }
};

struct fixture final
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  part_store store {context};
  system_objects objects {context, store};
  RGWRados rados;
  RGWBucketInfo bucket;
  RGWMPObj upload {std::string {"object"}, std::string {"2~parts"}};

public:
  fixture()
  {
    rados.set_context(&context);
    rados.svc.sysobj = &objects;
    bucket.bucket = rgw_bucket {"tenant", "parts", "instance"};
  }

  auto read(const std::uint32_t maximum, const std::uint32_t marker = 0)
  {
    return rgw::multipart::read_multipart_parts(
      dpp, rados, bucket, upload, maximum, marker, null_yield);
  }
};

} // anonymous namespace

// Only pool resolution is replaced; the production page reader and service API run:
extern "C" bool RGW_MULTIPART_RAW_WRAPPER(
  RGWRados *, const rgw_placement_rule&, const rgw_obj&, rgw_raw_obj *object)
{
  object->pool = rgw_pool {"parts"};
  object->oid = "metadata";
  return true;
}

TEST_CASE("Native multipart pages retain bounded lookahead and mixed-writer recovery",
          "[rgw][multipart][parts]")
{
  fixture state;

  SECTION("a gap only in lookahead does not fetch the complete map") {
    state.store.add(1);
    state.store.add(3);
    const auto page = state.read(1);
    REQUIRE(page);
    REQUIRE(1 == page->parts.size());
    CHECK(1 == page->next_marker);
    CHECK(97 == page->parts.at(1).accounted_size);
    CHECK(page->truncated);
    CHECK(1 == state.store.bounded_reads);
    CHECK(0 == state.store.complete_reads);
  }

  SECTION("zero results do not decode the lookahead") {
    state.store.rows["part.00000002"].append("malformed");
    const auto page = state.read(0);
    REQUIRE(page);
    CHECK(page->parts.empty());
    CHECK(0 == page->next_marker);
    CHECK(page->truncated);
    CHECK(0 == state.store.complete_reads);
  }

  SECTION("a malformed lookahead is rejected when it becomes a retained row") {
    state.store.add(1);
    state.store.rows["part.00000003"].append("malformed");
    const auto page = state.read(1);
    REQUIRE(page);
    CHECK(page->truncated);
    const auto next = state.read(1, page->next_marker);
    REQUIRE_FALSE(next);
    CHECK(-EIO == next.error());
    CHECK(0 == state.store.complete_reads);
  }

  SECTION("mixed unpadded keys are checked before filtering the marker") {
    state.store.add(1, "part.1");
    state.store.add(10, "part.10");
    state.store.add(2, "part.2");
    const auto page = state.read(1, 1);
    REQUIRE(page);
    REQUIRE(1 == page->parts.size());
    CHECK(2 == page->next_marker);
    CHECK(page->truncated);
    CHECK(1 == state.store.complete_reads);
  }

  SECTION("a gap within the retained page still uses compatibility recovery") {
    state.store.add(3);
    const auto page = state.read(1);
    REQUIRE(page);
    CHECK(3 == page->next_marker);
    CHECK_FALSE(page->truncated);
    CHECK(1 == state.store.complete_reads);
  }

  SECTION("older upload identifiers retain full-map numeric ordering") {
    state.upload = RGWMPObj {std::string {"object"}, std::string {"older"}};
    state.store.add(1, "part.1");
    state.store.add(10, "part.10");
    state.store.add(2, "part.2");
    const auto page = state.read(1, 1);
    REQUIRE(page);
    CHECK(2 == page->next_marker);
    CHECK(page->truncated);
    CHECK(0 == state.store.bounded_reads);
    CHECK(1 == state.store.complete_reads);
  }

  SECTION("backend failures remain terminal") {
    state.store.status = -EIO;
    const auto page = state.read(1);
    REQUIRE_FALSE(page);
    CHECK(-EIO == page.error());
    CHECK(0 == state.store.complete_reads);
  }
}
