// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "driver/rados/rgw_cloud_tier.h"
#include "common/ceph_context.h"

#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <concepts>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <string>

namespace cloud = rgw::cloud_tier;

TEST_CASE("Cloud source names preserve bucket targeting and selected version policy",
          "[salad][restore][cloud][identity]")
{
  struct example {
    const char *instance;
    bool current;
    bool per_bucket;
    bool retain_current;
    const char *expected;
  };
  constexpr example cases[] {
    {"", true, false, false, "bucket/object"},
    {"", false, true, true, "object"},
    {"null", false, false, false, "bucket/object"},
    {"null", true, true, true, "object"},
    {"version", true, false, false, "bucket/object"},
    {"version", true, false, true, "bucket/object-version"},
    {"version", false, false, false, "bucket/object-version"},
    {"version", false, false, true, "bucket/object-version"},
    {"version", true, true, false, "object"},
    {"version", true, true, true, "object-version"},
    {"version", false, true, false, "object-version"},
    {"version", false, true, true, "object-version"}
  };
  const rgw_bucket bucket {"tenant", "bucket", "instance"};
  for (const auto& example : cases) {
    const rgw_obj_key key {"object", example.instance};
    CHECK(example.expected == cloud::target_object_name(
      bucket, key, example.current, example.per_bucket, example.retain_current));
  }

  CHECK("bucket/a +/%_☃-v+%" == cloud::target_object_name(
    bucket, rgw_obj_key {"a +/%_☃", "v+%"}, false, false, false));
}

TEST_CASE("Cloud response decoding borrows headers and preserves unrelated attributes",
          "[salad][restore][cloud][headers]")
{
  const std::map<std::string, std::string> headers {
    {"CONTENT_LENGTH", "9437098"},
    {"CONTENT_TYPE", "application/octet-stream"},
    {"ETAG", "\"stored-etag\""},
    {"HTTP_CONTENT_ENCODING", "gzip"},
    {"X_AMZ_META_RGWX_VERSIONED_EPOCH", "71"},
    {"unrelated-response-header", "ignored"}
  };
  std::map<std::string, bufferlist> attrs;
  attrs["existing"].append("\0\xff", 2);
  std::string etag = "\"transport-etag\"";
  std::uint64_t size = 0;

  REQUIRE(0 == cloud::read_headers(headers, etag, size, attrs));
  CHECK(9437098 == size);
  CHECK("transport-etag" == etag);
  CHECK("stored-etag" == attrs.at(RGW_ATTR_ETAG).to_str());
  CHECK("application/octet-stream" == attrs.at(RGW_ATTR_CONTENT_TYPE).to_str());
  CHECK("gzip" == attrs.at(RGW_ATTR_CONTENT_ENC).to_str());
  CHECK("71" == attrs.at("x-amz-meta-rgwx-versioned-epoch").to_str());
  CHECK(std::string {"\0\xff", 2} == attrs.at("existing").to_str());
  CHECK(5 == attrs.size());
  CHECK("\"stored-etag\"" == headers.at("ETAG"));
}

TEST_CASE("Cloud Content-Length preserves uint64 width and rejects invalid responses",
          "[salad][restore][cloud][headers]")
{
  std::map<std::string, bufferlist> attrs;
  std::string etag = "etag";
  std::uint64_t size = 71;
  CHECK(0 == cloud::read_headers({}, etag, size, attrs));
  CHECK(71 == size);
  CHECK(0 == cloud::read_headers({{"CONTENT_LENGTH", "0"}}, etag, size, attrs));
  CHECK(0 == size);
  CHECK(0 == cloud::read_headers(
    {{"CONTENT_LENGTH", "18446744073709551615"}}, etag, size, attrs));
  CHECK(std::numeric_limits<std::uint64_t>::max() == size);

  for (const auto invalid : {"", "-1", "+1", "1x", " 1", "1 ", "18446744073709551616"}) {
    size = 71;
    etag = "\"unchanged\"";
    CHECK(-EIO == cloud::read_headers(
      {{"CONTENT_LENGTH", invalid}, {"CONTENT_TYPE", "ignored"}}, etag, size, attrs));
    CHECK(71 == size);
    CHECK("\"unchanged\"" == etag);
    CHECK(attrs.empty());
  }
}

TEST_CASE("Glacier progress reads existing header spellings without modifying them",
          "[salad][restore][cloud][progress]")
{
  CHECK_FALSE(cloud::restore_in_progress({}));
  CHECK(cloud::restore_in_progress({{"X_AMZ_RESTORE", "ongoing-request=\"true\""}}));
  CHECK(cloud::restore_in_progress({{"x_amz_restore", "ongoing-request=\"true\""}}));
  CHECK_FALSE(cloud::restore_in_progress({{"X_AMZ_RESTORE", "ongoing-request=\"false\""}}));

  const std::map<std::string, std::string> headers {
    {"X_AMZ_RESTORE", ""}, {"x_amz_restore", "ongoing-request=\"true\""}
  };
  CHECK(cloud::restore_in_progress(headers));
  CHECK(headers.at("X_AMZ_RESTORE").empty());
  CHECK_FALSE(cloud::restore_in_progress({
    {"X_AMZ_RESTORE", "ongoing-request=\"false\""},
    {"x_amz_restore", "ongoing-request=\"true\""}
  }));
}

TEST_CASE("Cloud retry borrows a move-only callback for its synchronous lifetime",
          "[salad][restore][cloud][retry]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  unsigned calls = 0;
  auto operation = [owned = std::make_unique<int>(71), &calls] {
    ++calls;
    return *owned == 71 ? 0 : -EIO;
  };
  static_assert(!std::copy_constructible<decltype(operation)>);

  CHECK(0 == retry_on_transient_error(null_yield, &dpp, &context, "unit", operation));
  CHECK(1 == calls);
}
