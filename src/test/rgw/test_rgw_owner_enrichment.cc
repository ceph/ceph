// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <chrono>
#include <iterator>
#include <map>
#include <string>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "salad/integration/owner_bucket_metadata.h"
#include "rgw_common.h"
#include "services/svc_bucket_sobj.h"

namespace {

namespace owner = rgw::salad;

struct OwnerMetadata final : RGWSI_Bucket_SObj
{
  std::vector<rgw_bucket> metadata_reads;

  std::vector<rgw_bucket> live_entries;

  unsigned live_reads = 0;

  unsigned fail_on_read = 0;

  int failure = -EIO;

public:
  explicit OwnerMetadata(CephContext& context) : RGWSI_Bucket_SObj(&context)
  {}

public:
  int read_bucket_info(const rgw_bucket& bucket, RGWBucketInfo *info,
                       ceph::real_time *mtime, std::map<std::string, bufferlist> *,
                       boost::optional<obj_version>, optional_yield,
                       const DoutPrefixProvider *) override
  {
    metadata_reads.push_back(bucket);
    info->bucket.name = "different-metadata-name";
    info->placement_rule.name = "policy-" + bucket.name;
    *mtime = ceph::real_time {std::chrono::seconds {123}};
    if (fail_on_read == std::size(metadata_reads)) {
      return failure;
    }

    return 0;
  }

  int read_bucket_stats(const rgw_bucket& bucket, RGWBucketEnt *row, optional_yield,
                        const DoutPrefixProvider *) override
  {
    live_entries.push_back(bucket);
    row->count = 100;
    row->size = 200;
    row->size_rounded = 4096;
    row->placement_rule.name = "live-policy";
    if (fail_on_read == std::size(live_entries)) {
      return failure;
    }

    return 0;
  }

  int read_buckets_stats(std::vector<RGWBucketEnt>& rows, optional_yield y,
                         const DoutPrefixProvider *dpp) override
  {
    ++live_reads;

    return RGWSI_Bucket_SObj::read_buckets_stats(rows, y, dpp);
  }

};

class OwnerEnrichment
{
protected:
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  DoutPrefix prefix {&context, ceph_subsys_rgw, "owner enrichment: "};

  OwnerMetadata metadata {context};

  std::vector<RGWBucketEnt> rows;

public:
  OwnerEnrichment()
  {
    for (const std::string name : {"aa", "bb", "cc"}) {
      auto& row = rows.emplace_back();
      row.bucket.tenant = "tenant";
      row.bucket.name = name;
      row.bucket.marker = "physical-" + name;
      row.bucket.bucket_id = "instance-" + name;
      row.count = 3;
      row.size = 17;
      row.size_rounded = 4096;
      row.creation_time = ceph::real_time {std::chrono::seconds {42}};
    }
  }

public:
  int enrich(const owner::owner_bucket_details details)
  {
    return owner::enrich_owner_buckets(&prefix, null_yield, metadata, details, rows);
  }

};

TEST_CASE_METHOD(OwnerEnrichment, "cached owner rows require no enrichment I/O",
                 "[rgw][owner-enrichment]")
{
  REQUIRE(0 == enrich(owner::owner_bucket_details::cached));

  CHECK(metadata.metadata_reads.empty());
  CHECK(0 == metadata.live_reads);
  for (const auto& row : rows) {
    CHECK(3 == row.count);
    CHECK(17 == row.size);
    CHECK(4096 == row.size_rounded);
    CHECK(row.placement_rule.name.empty());
    CHECK(row.modification_time == ceph::real_time {});
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "owner metadata preserves native identity and cached counters",
                 "[rgw][owner-enrichment]")
{
  const auto cached = rows;
  REQUIRE(0 == enrich(owner::owner_bucket_details::metadata));

  REQUIRE(std::size(rows) == std::size(metadata.metadata_reads));
  CHECK(0 == metadata.live_reads);
  for (std::size_t i = 0; i != std::size(rows); ++i) {
    CHECK(metadata.metadata_reads[i] == cached[i].bucket);
    CHECK(rows[i].bucket == cached[i].bucket);
    CHECK(rows[i].creation_time == cached[i].creation_time);
    CHECK(rows[i].count == cached[i].count);
    CHECK(rows[i].size == cached[i].size);
    CHECK(rows[i].size_rounded == cached[i].size_rounded);
    CHECK(rows[i].placement_rule.name == "policy-" + cached[i].bucket.name);
    CHECK(rows[i].modification_time == ceph::real_time {std::chrono::seconds {123}});
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "owner metadata surfaces errors without publishing the failed row",
                 "[rgw][owner-enrichment]")
{
  metadata.fail_on_read = GENERATE(1u, 2u, 3u);
  metadata.failure = GENERATE(-EIO, -EACCES);
  const auto cached = rows;
  REQUIRE(enrich(owner::owner_bucket_details::metadata) == metadata.failure);

  CHECK(std::size(metadata.metadata_reads) == metadata.fail_on_read);
  CHECK(0 == metadata.live_reads);
  for (std::size_t i = 0; i != std::size(rows); ++i) {
    CHECK(rows[i].bucket == cached[i].bucket);
    CHECK(rows[i].count == cached[i].count);
    CHECK(rows[i].size == cached[i].size);
    CHECK(rows[i].size_rounded == cached[i].size_rounded);
    if (i < metadata.fail_on_read - 1) {
      CHECK(rows[i].placement_rule.name == "policy-" + cached[i].bucket.name);
      continue;
    }

    CHECK(rows[i].placement_rule.name.empty());
    CHECK(rows[i].modification_time == ceph::real_time {});
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "live owner enrichment uses the native batch service",
                 "[rgw][owner-enrichment]")
{
  const auto cached = rows;
  REQUIRE(0 == enrich(owner::owner_bucket_details::live_stats));

  CHECK(metadata.metadata_reads.empty());
  CHECK(1 == metadata.live_reads);
  REQUIRE(std::size(rows) == std::size(metadata.live_entries));
  for (std::size_t i = 0; i != std::size(rows); ++i) {
    CHECK(metadata.live_entries[i] == cached[i].bucket);
    CHECK(100 == rows[i].count);
    CHECK(200 == rows[i].size);
    CHECK("live-policy" == rows[i].placement_rule.name);
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "missing owner metadata leaves cached rows and continues classification",
                 "[rgw][owner-enrichment]")
{
  metadata.fail_on_read = GENERATE(1u, 2u, 3u);
  metadata.failure = -ENOENT;
  const auto cached = rows;
  REQUIRE(0 == enrich(owner::owner_bucket_details::metadata));
  CHECK(0 == metadata.live_reads);
  CHECK(3 == metadata.metadata_reads.size());
  for (std::size_t i = 0; i != rows.size(); ++i) {
    CHECK(rows[i].bucket == cached[i].bucket);
    CHECK(rows[i].creation_time == cached[i].creation_time);
    CHECK(rows[i].count == cached[i].count);
    CHECK(rows[i].size == cached[i].size);
    CHECK(rows[i].size_rounded == cached[i].size_rounded);
    if (i + 1 == metadata.fail_on_read) {
      CHECK(rows[i].placement_rule.name.empty());
      CHECK(rows[i].modification_time == ceph::real_time {});
      continue;
    }
    CHECK(rows[i].placement_rule.name == "policy-" + cached[i].bucket.name);
    CHECK(rows[i].modification_time == ceph::real_time {std::chrono::seconds {123}});
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "live owner enrichment preserves native first-error behavior",
                 "[rgw][owner-enrichment]")
{
  metadata.fail_on_read = GENERATE(1u, 2u, 3u);
  metadata.failure = GENERATE(-ENOENT, -EIO, -EACCES);
  REQUIRE(enrich(owner::owner_bucket_details::live_stats) == metadata.failure);

  CHECK(1 == metadata.live_reads);
  CHECK(std::size(metadata.live_entries) == metadata.fail_on_read);
  for (std::size_t i = 0; i != std::size(rows); ++i) {
    if (i < metadata.fail_on_read) {
      CHECK(100 == rows[i].count);
      CHECK("live-policy" == rows[i].placement_rule.name);
      continue;
    }

    CHECK(3 == rows[i].count);
    CHECK(rows[i].placement_rule.name.empty());
  }
}

TEST_CASE_METHOD(OwnerEnrichment, "empty owner pages require no enrichment I/O",
                 "[rgw][owner-enrichment]")
{
  const auto details = GENERATE(owner::owner_bucket_details::cached,
    owner::owner_bucket_details::metadata, owner::owner_bucket_details::live_stats);
  rows.clear();
  REQUIRE(0 == enrich(details));

  CHECK(metadata.metadata_reads.empty());
  CHECK(0 == metadata.live_reads);
}

} // anonymous namespace
