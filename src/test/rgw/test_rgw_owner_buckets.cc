// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include "cls/user/cls_user_ops.h"
#include "driver/rados/bucket_listing.h"
#include "driver/rados/rgw_tools.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "common/ceph_context.h"
#include "rgw_common.h"
#include "salad/integration/owner_buckets.h"
#include "services/svc_user_rados.h"
#include "services/svc_bucket_sobj.h"
#include "services/svc_zone.h"

namespace {

enum struct owner_reply_fault { none, repeated_marker, backwards_marker, empty_marker,
                               oversized_page, empty_advancing_page };

enum struct owner_wire_format { current, explicit_v7, explicit_v8, placement_v9 };

struct owner_reader_state final
{
  std::vector<std::string> names {"aa", "bb", "cc", "dd", "ee"};

  std::vector<std::string> markers;

  cls_user_list_buckets_op request;

  std::unique_ptr<librados::ObjectOperationCompletion> completion;

  uint64_t page_size = 2;

  owner_reply_fault reply_fault = owner_reply_fault::none;
  owner_wire_format wire_format = owner_wire_format::current;

  size_t fault_page = 1;

  int open_error = 0;
  int read_error = 0;
  int completion_error = 0;

  bool malformed_reply = false;
  bool omit_completion = false;
  rgw_raw_obj expected_object {rgw_pool {}, "owner.buckets"};
  const RGWZoneParams *zone = nullptr;

};

owner_reader_state storage;

struct CompatibilityStatistics final : RGWSI_Bucket_SObj
{
  unsigned calls = 0;

  int result = 0;

public:
  explicit CompatibilityStatistics(CephContext& context) : RGWSI_Bucket_SObj(&context)
  {}

public:
  int read_buckets_stats(std::vector<RGWBucketEnt>& rows, optional_yield,
                         const DoutPrefixProvider *) override
  {
    ++calls;
    for (auto& row : rows) {
      row.count = 13;
    }

    return result;
  }

};

// Persisted v8 records carried explicit pools and an entry policy field removed in v9:
void encode_v8_bucket(const cls_user_bucket& bucket, bufferlist& output)
{
  ENCODE_START(8, 3, output);
  encode(bucket.name, output);
  encode(bucket.marker, output);
  encode(bucket.bucket_id, output);
  encode(std::string {}, output);
  encode(bucket.explicit_placement.data_pool, output);
  encode(bucket.explicit_placement.index_pool, output);
  encode(bucket.explicit_placement.data_extra_pool, output);
  ENCODE_FINISH(output);
}

void encode_v8_entry(const cls_user_bucket_entry& row, bufferlist& output)
{
  ENCODE_START(8, 5, output);
  encode(std::string {}, output);
  encode(uint64_t {row.size}, output);
  encode(static_cast<__u32>(ceph::real_clock::to_time_t(row.creation_time)), output);
  encode(row.count, output);
  encode_v8_bucket(row.bucket, output);
  encode(uint64_t {row.size_rounded}, output);
  encode(row.user_stats_sync, output);
  encode(row.creation_time, output);
  encode(std::string {"removed-policy"}, output);
  ENCODE_FINISH(output);
}

void encode_v8_page(const cls_user_list_buckets_ret& page, bufferlist& output)
{
  ENCODE_START(1, 1, output);
  encode(static_cast<__u32>(page.entries.size()), output);
  for (const auto& row : page.entries) {
    encode_v8_entry(row, output);
  }
  encode(page.marker, output);
  encode(page.truncated, output);
  ENCODE_FINISH(output);
}

class OwnerBuckets
{
protected:
  librados::Rados rados;

  const rgw_raw_obj object {rgw_pool {}, "owner.buckets"};

  std::vector<RGWBucketEnt> rows;

  std::string next_marker;

  int read_page(const std::string& marker, const std::string& end_marker, const uint64_t limit)
  {
    return rgwrados::buckets::list(nullptr, null_yield, rados, object, "tenant", marker, end_marker,
                                   limit, rows, next_marker);
  }

public:
  OwnerBuckets()
  {
    storage = {};
  }

  ~OwnerBuckets() { storage = {}; }

};

TEST_CASE_METHOD(OwnerBuckets, "owner buckets preserve aliased native markers",
                 "[rgw][owner-buckets]")
{
  next_marker = "bb";
  REQUIRE(0 == read_page(next_marker, "", 2));
  REQUIRE(2 == std::size(rows));
  CHECK("cc" == rows[0].bucket.name);
  CHECK("dd" == rows[1].bucket.name);
  CHECK("dd" == next_marker);
  CHECK(std::vector<std::string> {"bb"} == storage.markers);
  CHECK("tenant" == rows[0].bucket.tenant);
  CHECK("physical-cc" == rows[0].bucket.marker);
  CHECK("instance-cc" == rows[0].bucket.bucket_id);
  CHECK(17 == rows[0].size);
  CHECK(4096 == rows[0].size_rounded);
  CHECK(3 == rows[0].count);
  CHECK(rows[0].placement_rule.name.empty());
  CHECK(rows[0].creation_time == ceph::real_time {std::chrono::seconds {123}});
}

TEST_CASE_METHOD(OwnerBuckets, "bound owner pages select ordinary user and account objects",
                 "[rgw][owner-buckets][owner-binding]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  RGWZoneParams parameters;
  parameters.user_uid_pool = rgw_pool {"user-pool", "user-namespace"};
  parameters.account_pool = rgw_pool {"account-pool", "account-namespace"};
  storage.zone = &parameters;
  RGWSI_Zone zone {&context, nullptr, nullptr};
  RGWSI_User_RADOS users {&context};
  RGWRados backend;
  users.init(backend.get_rados_handle(), &zone, nullptr, nullptr, nullptr);
  backend.svc.user = &users;
  backend.svc.zone = &zone;

  const auto kind = GENERATE(0, 1, 2);
  rgw_owner owner {rgw_user {"owner-tenant", "owner", kind == 1 ? "namespace" : ""}};
  storage.expected_object = {
    parameters.user_uid_pool, std::get<rgw_user>(owner).to_str() + ".buckets"};
  if (kind == 2) {
    owner = rgw_account_id {"RGW12345678901234567"};
    storage.expected_object = {parameters.account_pool, "buckets." + std::get<rgw_account_id>(owner)};
  }

  const std::string tenant {"output-tenant"};
  const std::string start {"aa"};
  const std::string upper {"ee"};
  const rgw::salad::owner_bucket_request request {
    owner, tenant, start, upper, 3, rgw::salad::owner_bucket_details::cached};
  auto reader = rgw::salad::bind_owner_buckets(backend);
  REQUIRE(reader);
  CHECK(0 == reader(nullptr, null_yield, request, rows, next_marker));
  REQUIRE(3 == rows.size());
  CHECK(rows.front().bucket.name == "bb");
  CHECK(rows.back().bucket.name == "dd");
  for (const auto& row : rows) {
    CHECK(row.bucket.tenant == tenant);
  }
  CHECK(next_marker.empty());
  CHECK(storage.markers == std::vector<std::string> {"aa", "cc"});
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets preserve native continuation through a complete walk",
                 "[rgw][owner-buckets]")
{
  std::vector<std::string> names;
  for (unsigned page = 0; page < 4; ++page) {
    REQUIRE(0 == read_page(next_marker, "", 2));
    for (const auto& row : rows) {
      names.push_back(row.bucket.name);
    }
    if (next_marker.empty()) {
      break;
    }
  }

  CHECK(next_marker.empty());
  CHECK(storage.names == names);
  CHECK(std::vector<std::string> {"", "bb", "dd"} == storage.markers);
}

TEST_CASE_METHOD(OwnerBuckets, "RADOS SAL compatibility entry uses native owner records and statistics",
                 "[rgw][owner-buckets][compatibility]")
{
  const auto live = GENERATE(false, true);
  const auto statistics_error = GENERATE(0, -EIO, -ENOENT);
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  librados::Rados client;
  REQUIRE(0 == client.init_with_context(&context));
  RGWZoneParams parameters;
  parameters.user_uid_pool = rgw_pool {"user-pool", "user-namespace"};
  storage.zone = &parameters;
  RGWSI_Zone zone {&context, nullptr, nullptr};
  RGWSI_User_RADOS users {&context};
  CompatibilityStatistics statistics {context};
  statistics.result = statistics_error;
  rgw::sal::RadosStore compatibility {neorados::RADOS::make_with_librados(client)};
  auto *backend = new RGWRados;
  compatibility.setRados(backend);
  backend->set_context(&context);
  backend->svc.user = &users;
  backend->svc.zone = &zone;
  backend->svc.bucket = &statistics;
  users.init(backend->get_rados_handle(), &zone, nullptr, nullptr, nullptr);
  const rgw_owner owner {rgw_user {"owner-tenant", "owner"}};
  storage.expected_object = {parameters.user_uid_pool, "owner-tenant$owner.buckets"};
  rgw::sal::BucketList listing;
  listing.next_marker = "aa";
  const DoutPrefix prefix {&context, ceph_subsys_rgw, "owner compatibility: "};
  const auto result = compatibility.list_buckets(&prefix, owner, "output-tenant",
    listing.next_marker, "ee", 3, live, listing, null_yield);

  CHECK((live && -EIO == statistics_error ? -EIO : 0) == result);
  REQUIRE(3 == listing.buckets.size());
  CHECK("bb" == listing.buckets.front().bucket.name);
  CHECK("dd" == listing.buckets.back().bucket.name);
  CHECK("output-tenant" == listing.buckets.front().bucket.tenant);
  CHECK((live ? 13 : 3) == listing.buckets.front().count);
  CHECK((live ? 1 : 0) == statistics.calls);
  CHECK(listing.next_marker.empty());
  CHECK(storage.markers == std::vector<std::string> {"aa", "cc"});
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets preserve aliased native upper bounds",
                 "[rgw][owner-buckets]")
{
  SECTION("upper bound aliases continuation")
  {
    next_marker = "dd";
    REQUIRE(read_page("aa", next_marker, 10) == 0);
    REQUIRE(rows.size() == 2);
    CHECK(rows[0].bucket.name == "bb");
    CHECK(rows[1].bucket.name == "cc");
    CHECK(storage.request.end_marker == "dd");
    CHECK(storage.markers == std::vector<std::string> {"aa"});
    CHECK(next_marker.empty());
  }

  SECTION("both bounds alias continuation")
  {
    next_marker = "cc";
    REQUIRE(read_page(next_marker, next_marker, 2) == 0);
    CHECK(rows.empty());
    CHECK(storage.request.marker == "cc");
    CHECK(storage.request.end_marker == "cc");
    CHECK(storage.markers == std::vector<std::string> {"cc"});
    CHECK(next_marker.empty());
  }
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets retain explicit pools from persisted records",
                 "[rgw][owner-buckets]")
{
  storage.wire_format = GENERATE(owner_wire_format::explicit_v7, owner_wire_format::explicit_v8);
  REQUIRE(0 == read_page("", "", 1));
  REQUIRE(rows.size() == 1);
  const auto& row = rows.front();
  CHECK(row.bucket.tenant == "tenant");
  CHECK(row.bucket.name == "aa");
  CHECK(row.bucket.marker == "physical-aa");
  CHECK(row.bucket.bucket_id == "instance-aa");
  CHECK(row.bucket.explicit_placement.data_pool.name == "data:pool");
  CHECK(row.bucket.explicit_placement.data_pool.ns == "object:space");
  CHECK(row.bucket.explicit_placement.data_extra_pool.name == "extra-pool");
  CHECK(row.bucket.explicit_placement.data_extra_pool.ns == "archive");
  CHECK(row.bucket.explicit_placement.index_pool.name == "index-pool");
  CHECK(row.bucket.explicit_placement.index_pool.ns == "index-space");
  CHECK(row.placement_rule.empty());
  CHECK(row.size == 17);
  CHECK(row.size_rounded == 4096);
  CHECK(row.count == 3);
  CHECK(row.creation_time == ceph::real_time {std::chrono::seconds {123}});
  CHECK(next_marker == "aa");
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets keep policy-key records distinct from fresh metadata",
                 "[rgw][owner-buckets]")
{
  storage.wire_format = owner_wire_format::placement_v9;
  REQUIRE(0 == read_page("", "", 1));
  REQUIRE(rows.size() == 1);
  CHECK(rows.front().bucket.name == "aa");
  CHECK(rows.front().bucket.explicit_placement.data_pool.empty());
  CHECK(rows.front().bucket.explicit_placement.index_pool.empty());
  CHECK(rows.front().bucket.explicit_placement.data_extra_pool.empty());
  CHECK(rows.front().placement_rule.empty());
  CHECK(next_marker == "aa");
}

TEST_CASE("native owner row conversion preserves borrowed values and moves owned strings",
          "[rgw][owner-buckets]")
{
  cls_user_bucket_entry entry;
  entry.bucket.name = std::string(256, 'n');
  entry.bucket.marker = std::string(300, 'm');
  entry.bucket.bucket_id = std::string(257, 'i');
  entry.bucket.explicit_placement.data_pool = R"(data\:pool:object\:space)";
  entry.bucket.explicit_placement.data_extra_pool = "extra-pool:archive";
  entry.bucket.explicit_placement.index_pool = "index-pool:index-space";
  const auto original = entry;
  const auto *name_storage = entry.bucket.name.data();
  const auto *marker_storage = entry.bucket.marker.data();
  const auto *id_storage = entry.bucket.bucket_id.data();
  const rgw_bucket borrowed {rgw_user {"tenant", "owner"}, entry.bucket};
  CHECK(entry.bucket.name == original.bucket.name);
  CHECK(entry.bucket.marker == original.bucket.marker);
  CHECK(entry.bucket.bucket_id == original.bucket.bucket_id);
  const RGWBucketEnt owned {rgw_user {"tenant", "owner"}, std::move(entry)};
  CHECK(owned.bucket == borrowed);
  CHECK(owned.bucket.name.data() == name_storage);
  CHECK(owned.bucket.marker.data() == marker_storage);
  CHECK(owned.bucket.bucket_id.data() == id_storage);
  CHECK(owned.bucket.explicit_placement.data_pool == borrowed.explicit_placement.data_pool);
  CHECK(owned.bucket.explicit_placement.data_extra_pool ==
        borrowed.explicit_placement.data_extra_pool);
  CHECK(owned.bucket.explicit_placement.index_pool == borrowed.explicit_placement.index_pool);
  CHECK(borrowed.explicit_placement.data_pool.name == "data:pool");
  CHECK(borrowed.explicit_placement.data_pool.ns == "object:space");
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets retain long markers and fill short native pages",
                 "[rgw][owner-buckets]")
{
  const std::string prefix(80, 'x');
  for (auto& name : storage.names) {
    name.insert(0, prefix);
  }
  storage.page_size = 1;
  next_marker = prefix + "bb";

  REQUIRE(0 == read_page(next_marker, "", 2));
  REQUIRE(2 == std::size(rows));
  CHECK(rows[0].bucket.name == prefix + "cc");
  CHECK(rows[1].bucket.name == prefix + "dd");
  CHECK(next_marker == prefix + "dd");
  CHECK(storage.markers == std::vector<std::string> {prefix + "bb", prefix + "cc"});
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets preserve limits and native errors",
                 "[rgw][owner-buckets]")
{
  SECTION("end marker")
  {
    REQUIRE(0 == read_page("bb", "dd", 8));
    REQUIRE(1 == std::size(rows));
    CHECK("cc" == rows[0].bucket.name);
    CHECK(next_marker.empty());
  }
  SECTION("zero limit with aliased input")
  {
    next_marker = "bb";
    REQUIRE(0 == read_page(next_marker, "", 0));
    CHECK(rows.empty());
    CHECK(next_marker.empty());
    CHECK(storage.markers.empty());
  }
  SECTION("missing directory")
  {
    storage.read_error = -ENOENT;
    REQUIRE(0 == read_page("bb", "", 2));
    CHECK(rows.empty());
    CHECK(next_marker.empty());
  }
  SECTION("open error")
  {
    storage.open_error = -EACCES;
    CHECK(-EACCES == read_page("bb", "", 2));
  }
  SECTION("read error")
  {
    storage.read_error = -EIO;
    CHECK(-EIO == read_page("bb", "", 2));
  }
  SECTION("typed completion error")
  {
    storage.completion_error = -EPERM;
    CHECK(-EPERM == read_page("bb", "", 2));
  }
  SECTION("malformed native wire reply")
  {
    storage.malformed_reply = true;
    CHECK(-EIO == read_page("bb", "", 2));
  }
  SECTION("missing completion")
  {
    storage.omit_completion = true;
    CHECK(-EIO == read_page("bb", "", 2));
  }
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets reject invalid page progress and bounds",
                 "[rgw][owner-buckets]")
{
  SECTION("repeated continuation")
  {
    storage.reply_fault = owner_reply_fault::repeated_marker;
  }
  SECTION("backwards continuation")
  {
    storage.reply_fault = owner_reply_fault::backwards_marker;
  }
  SECTION("empty continuation on a truncated page")
  {
    storage.reply_fault = owner_reply_fault::empty_marker;
  }
  SECTION("more rows than requested")
  {
    storage.reply_fault = owner_reply_fault::oversized_page;
  }

  CHECK(-EIO == read_page("bb", "", 1));
  CHECK(rows.empty());
  CHECK(next_marker.empty());
  CHECK(storage.markers == std::vector<std::string> {"bb"});
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets retain valid rows before a later page fails",
                 "[rgw][owner-buckets]")
{
  storage.page_size = 1;
  storage.fault_page = 2;
  storage.reply_fault = owner_reply_fault::repeated_marker;

  CHECK(-EIO == read_page("bb", "", 3));
  REQUIRE(1 == std::size(rows));
  CHECK("cc" == rows.front().bucket.name);
  CHECK(next_marker.empty());
  CHECK(storage.markers == std::vector<std::string> {"bb", "cc"});
}

TEST_CASE_METHOD(OwnerBuckets, "owner buckets continue past empty advancing pages",
                 "[rgw][owner-buckets]")
{
  storage.reply_fault = owner_reply_fault::empty_advancing_page;

  REQUIRE(0 == read_page("", "", 2));
  REQUIRE(2 == std::size(rows));
  CHECK("cc" == rows[0].bucket.name);
  CHECK("dd" == rows[1].bucket.name);
  CHECK("dd" == next_marker);
  CHECK(storage.markers == std::vector<std::string> {"", "bb"});
}

} // anonymous namespace

// Intercept only storage effects; production code uses native records and codecs:
extern "C" const RGWZoneParams& RGW_OWNER_ZONE_WRAPPER(const RGWSI_Zone *)
{
  REQUIRE(nullptr != storage.zone);
  return *storage.zone;
}

extern "C" int RGW_OWNER_GET_REF_WRAPPER(const DoutPrefixProvider *, librados::Rados *,
                                         rgw_raw_obj object, rgw_rados_ref *ref)
{
  CHECK(object == storage.expected_object);
  ref->obj = std::move(object);
  return storage.open_error;
}

extern "C" void RGW_OWNER_EXEC_WRAPPER(librados::ObjectOperation *, const char *cls,
                                       const char *method, bufferlist& input,
                                       librados::ObjectOperationCompletion *completion)
{
  REQUIRE_FALSE(storage.completion);
  CHECK("user" == std::string_view {cls});
  CHECK("list_buckets" == std::string_view {method});
  auto cursor = input.cbegin();
  decode(storage.request, cursor);
  storage.completion.reset(completion);
}

extern "C" int RGW_OWNER_OPERATE_WRAPPER(const DoutPrefixProvider *, librados::IoCtx&,
                                         const std::string& oid, librados::ObjectReadOperation&&,
                                         bufferlist *, optional_yield, int, const jspan_context *,
                                         version_t *)
{
  CHECK(storage.expected_object.oid == oid);
  if (0 > storage.read_error) {
    return storage.read_error;
  }
  REQUIRE(storage.completion);
  if (storage.omit_completion) {
    storage.completion.reset();
    return 0;
  }

  const auto& request = storage.request;
  storage.markers.push_back(request.marker);
  cls_user_list_buckets_ret page;
  auto position = std::upper_bound(storage.names.begin(), storage.names.end(), request.marker);
  REQUIRE(0 < request.max_entries);
  const auto limit = std::min<uint64_t>(storage.page_size, request.max_entries);
  for (; position != storage.names.end() && page.entries.size() < limit; ++position) {
    if (!request.end_marker.empty() && *position >= request.end_marker) {
      break;
    }
    auto& row = page.entries.emplace_back();
    row.bucket.name = *position;
    row.bucket.marker = "physical-" + *position;
    row.bucket.bucket_id = "instance-" + *position;
    if (storage.wire_format == owner_wire_format::explicit_v7 ||
        storage.wire_format == owner_wire_format::explicit_v8) {
      row.bucket.explicit_placement.data_pool = R"(data\:pool:object\:space)";
      row.bucket.explicit_placement.data_extra_pool = "extra-pool:archive";
      row.bucket.explicit_placement.index_pool = "index-pool:index-space";
    }
    if (storage.wire_format == owner_wire_format::placement_v9) {
      row.bucket.placement_id = "stored-policy-key";
    }
    row.size = 17;
    row.size_rounded = 4096;
    row.count = 3;
    row.creation_time = ceph::real_time {std::chrono::seconds {123}};
  }
  page.truncated = position != storage.names.end() &&
                   (request.end_marker.empty() || *position < request.end_marker);
  if (page.truncated && !page.entries.empty()) {
    page.marker = page.entries.back().bucket.name;
  }

  if (storage.fault_page == std::size(storage.markers)) {
    switch (storage.reply_fault) {
    case owner_reply_fault::none:
      break;
    case owner_reply_fault::repeated_marker:
      page.entries.clear();
      page.truncated = true;
      page.marker = request.marker;
      break;
    case owner_reply_fault::backwards_marker:
      page.entries.clear();
      page.truncated = true;
      page.marker = "aa";
      break;
    case owner_reply_fault::empty_marker:
      page.entries.clear();
      page.truncated = true;
      page.marker.clear();
      break;
    case owner_reply_fault::oversized_page:
      page.entries.push_back(page.entries.front());
      break;
    case owner_reply_fault::empty_advancing_page:
      page.entries.clear();
      break;
    }
  }

  bufferlist output;
  if (storage.malformed_reply) {
    output.append("bad");
  }
  if (!storage.malformed_reply && storage.wire_format == owner_wire_format::explicit_v8) {
    encode_v8_page(page, output);
  }
  if (!storage.malformed_reply && storage.wire_format != owner_wire_format::explicit_v8) {
    encode(page, output);
  }
  storage.completion->handle_completion(storage.completion_error, output);
  storage.completion.reset();
  return 0;
}
