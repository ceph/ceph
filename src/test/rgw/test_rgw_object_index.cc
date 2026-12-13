// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/ceph_context.h"
#include "driver/rados/rgw_sal_rados.h"
#include "salad/implementation/rados_object_index.h"
#include "salad/implementation/rados_resources.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace {

int outcome = 0;
unsigned ordered_calls = 0;
unsigned unordered_calls = 0;

int read_index(RGWRados::Bucket::List& listing, const int64_t maximum,
               std::vector<rgw_bucket_dir_entry>& rows,
               std::map<std::string, bool>& prefixes, bool& truncated)
{
  CHECK(2 == maximum);
  CHECK("prefix" == listing.params.prefix);
  CHECK("/" == listing.params.delim);
  CHECK("before" == listing.params.marker.name);
  CHECK("version" == listing.params.marker.instance);
  CHECK("end" == listing.params.end_marker.name);
  CHECK("internal" == listing.params.ns);
  CHECK_FALSE(listing.params.enforce_ns);
  rows.emplace_back().key.name = "prefix/object";
  rows.back().meta.etag = "etag";
  rows.back().tag = "internal-tag";
  rows.back().versioned_epoch = 123;
  prefixes.emplace("prefix/directory/", true);
  truncated = true;
  listing.get_next_marker() = rgw_obj_key {"after", "next-version"};
  return outcome;
}

RGWRados::Bucket::List::Params request(const bool unordered)
{
  RGWRados::Bucket::List::Params params;
  params.prefix = "prefix";
  params.delim = "/";
  params.marker = rgw_obj_key {"before", "version"};
  params.end_marker.name = "end";
  params.ns = "internal";
  params.enforce_ns = false;
  params.allow_unordered = unordered;
  return params;
}

} // anonymous namespace

TEST_CASE("bucket resource transfers retain owned string storage", "[rgw][object-index]")
{
  rgw::salad::integration::rados_request_resources resources;
  resources.bucket.bucket.name.assign(256, 'b');
  resources.bucket.zonegroup.assign(256, 'z');
  const auto* name = resources.bucket.bucket.name.data();
  const auto* zonegroup = resources.bucket.zonegroup.data();
  std::expected<rgw::salad::integration::rados_request_resources, int> returned {
    std::move(resources)};
  auto installed = std::make_unique<RGWBucketInfo>(std::move(returned->bucket));
  CHECK(name == installed->bucket.name.data());
  CHECK(zonegroup == installed->zonegroup.data());
  RGWBucketInfo assigned;
  assigned = std::move(*installed);
  CHECK(name == assigned.bucket.name.data());
  CHECK(zonegroup == assigned.zonegroup.data());
  const auto copied = assigned;
  CHECK(copied.bucket.name == assigned.bucket.name);
  CHECK(copied.bucket.name.data() != assigned.bucket.name.data());
}

TEST_CASE("native listing borrows metadata including reshard refreshes", "[rgw][object-index]")
{
  struct Listing : RGWRados::Bucket::List {
    using List::List;
    RGWBucketInfo& info() { return bucket_info; }
  };
  RGWBucketInfo info;
  Listing native {nullptr, info, RGW_NO_SHARD};
  CHECK(&native.info() == &info);
  native.info().bucket.bucket_id = "refreshed";
  CHECK("refreshed" == info.bucket.bucket_id);
  RGWRados::Bucket target {nullptr, info};
  Listing compatibility {&target};
  CHECK(&compatibility.info() == &target.get_bucket_info());
}

extern "C" int RGW_INDEX_ORDERED_WRAPPER(RGWRados::Bucket::List* listing,
  const DoutPrefixProvider*, int64_t maximum, std::vector<rgw_bucket_dir_entry>* rows,
  std::map<std::string, bool>* prefixes, bool* truncated, optional_yield)
{
  ++ordered_calls;
  return read_index(*listing, maximum, *rows, *prefixes, *truncated);
}

extern "C" int RGW_INDEX_UNORDERED_WRAPPER(RGWRados::Bucket::List* listing,
  const DoutPrefixProvider*, int64_t maximum, std::vector<rgw_bucket_dir_entry>* rows,
  std::map<std::string, bool>* prefixes, bool* truncated, optional_yield)
{
  ++unordered_calls;
  return read_index(*listing, maximum, *rows, *prefixes, *truncated);
}

TEST_CASE("native index reader preserves complete records and errors", "[rgw][object-index]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const DoutPrefix dpp {&context, ceph_subsys_rgw, "object index test: "};
  const RGWBucketInfo info;
  RGWRados::Bucket target {nullptr, info};
  const auto unordered = GENERATE(false, true);
  outcome = GENERATE(0, 7, -EIO, -ESTALE);
  ordered_calls = unordered_calls = 0;
  std::vector<rgw_bucket_dir_entry> rows;
  rows.reserve(16);
  const auto* storage = rows.data();
  std::map<std::string, bool> prefixes;
  rgw_obj_key next_marker {"unchanged", "original"};
  bool truncated = false;
  CHECK(outcome == salad::rgw::read_object_index(dpp, target, request(unordered), 2,
    {rows, prefixes, next_marker, truncated}, null_yield, 7));
  CHECK(unordered == (1 == unordered_calls));
  CHECK(!unordered == (1 == ordered_calls));
  CHECK(storage == rows.data());
  REQUIRE(1 == rows.size());
  CHECK("internal-tag" == rows.front().tag);
  CHECK(123 == rows.front().versioned_epoch);
  CHECK("etag" == rows.front().meta.etag);
  CHECK(truncated);
  CHECK(prefixes.contains("prefix/directory/"));
  if (outcome < 0) {
    CHECK("unchanged" == next_marker.name);
    CHECK("original" == next_marker.instance);
    return;
  }
  CHECK("after" == next_marker.name);
  CHECK("next-version" == next_marker.instance);
}

TEST_CASE("RADOS compatibility listing forwards to the native index reader", "[rgw][object-index]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  const DoutPrefix dpp {&context, ceph_subsys_rgw, "compatibility index test: "};
  librados::Rados client;
  REQUIRE(0 == client.init("object-index-test"));
  rgw::sal::RadosStore store {neorados::RADOS::make_with_librados(client)};
  store.setRados(new RGWRados);
  const RGWBucketInfo info;
  rgw::sal::RadosBucket bucket {&store, info};
  rgw::sal::Bucket::ListParams params;
  const auto native = request(GENERATE(false, true));
  params.prefix = native.prefix;
  params.delim = native.delim;
  params.marker = native.marker;
  params.end_marker = native.end_marker;
  params.ns = native.ns;
  params.enforce_ns = native.enforce_ns;
  params.allow_unordered = native.allow_unordered;
  const auto original_marker = params.marker;
  rgw::sal::Bucket::ListResults results;
  results.objs.reserve(16);
  const auto* storage = results.objs.data();
  outcome = GENERATE(0, 7, -EIO);
  ordered_calls = unordered_calls = 0;
  CHECK(outcome == bucket.list(&dpp, params, 2, results, null_yield));
  CHECK(1 == ordered_calls + unordered_calls);
  CHECK(storage == results.objs.data());
  if (outcome < 0) {
    CHECK(original_marker == params.marker);
    CHECK(1 == results.objs.size());
    return;
  }
  CHECK("after" == params.marker.name);
  CHECK("next-version" == params.marker.instance);
  REQUIRE(1 == results.objs.size());
  CHECK("internal-tag" == results.objs.front().tag);
  CHECK(123 == results.objs.front().versioned_epoch);
  CHECK(results.is_truncated);
}
