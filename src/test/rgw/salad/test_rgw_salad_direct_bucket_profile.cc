#include "salad/integration/direct_bucket_profile.h"
#include "codec/direct_bucket.h"
#include "operation/direct_bucket.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace direct = rgw::salad::direct;
namespace integration = rgw::salad::integration;

namespace {

direct::bucket_binding binding()
{
  direct::bucket_binding value {
    .bucket = {.tenant = "tenant", .name = "bucket", .instance = "instance"},
    .cluster_fsid = "7e8384c0-ada7-46ca-972c-34b3defd64b0", .metadata_pool = 7,
    .storage = {17, 8, {}}};
  value.storage.ns = "salad-direct-v1/" + direct::scope_identity(value);

  return value;
}

RGWBucketInfo bucket()
{
  RGWBucketInfo result;
  result.bucket = rgw_bucket {"tenant", "bucket", "instance"};
  result.bucket.marker = "instance";
  result.owner = rgw_user {"tenant", "owner"};
  result.flags = BUCKET_DATASYNC_DISABLED;
  result.has_instance_obj = true;
  result.layout.current_index.layout.type = rgw::BucketIndexType::Indexless;

  return result;
}

} // anonymous namespace

TEST_CASE("Direct instance envelopes require explicit binding-aware native decoding",
  "[salad][direct-bucket]")
{
  auto profile = binding();
  if (GENERATE(false, true)) {
    profile.backend = direct::catalog_backend::foundationdb;
    profile.metadata_pool = -1;
    profile.storage.ns = "salad-direct-v1/" + direct::scope_identity(profile);
  }
  const auto source = bucket();
  ceph::buffer::list ordinary;
  encode(source, ordinary);
  auto ordinary_input = ordinary.cbegin();
  RGWBucketInfo decoded;
  REQUIRE_NOTHROW(decode(decoded, ordinary_input));
  CHECK(ordinary_input.end());

  auto encoded = integration::encode_direct_bucket(profile, source);
  REQUIRE(encoded);
  auto input = encoded->cbegin();
  CHECK_THROWS_AS(decode(decoded, input), ceph::buffer::error);
  auto observed = integration::decode_direct_bucket(profile, *encoded);
  REQUIRE(observed);
  ceph::buffer::list roundtrip;
  encode(*observed, roundtrip);
  CHECK(ordinary.contents_equal(roundtrip));
  CHECK(-EIO == integration::decode_direct_bucket(profile, ordinary).error());

  auto wrong = profile;
  wrong.cluster_fsid = "other-cluster";
  wrong.storage.ns = "salad-direct-v1/" + direct::scope_identity(wrong);
  CHECK(-ESTALE == integration::decode_direct_bucket(wrong, *encoded).error());
  wrong = profile;
  wrong.storage.ns = "invalid";
  CHECK(-EINVAL == integration::decode_direct_bucket(wrong, *encoded).error());

  auto envelope = direct::unpack<direct::bucket_envelope>(encoded->to_str());
  envelope.native_info.push_back(0);
  const auto trailing = direct::pack(envelope);
  ceph::buffer::list invalid;
  invalid.append(trailing);
  CHECK(-EIO == integration::decode_direct_bucket(profile, invalid).error());

  envelope.native_info.pop_back();
  envelope.native_info[0] += 1;
  invalid.clear();
  invalid.append(direct::pack(envelope));
  CHECK(-EIO == integration::decode_direct_bucket(profile, invalid).error());
}

TEST_CASE("Direct native profiles reject unsupported bucket state before encoding",
  "[salad][direct-bucket]")
{
  auto source = bucket();
  const auto change = GENERATE(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13);
  switch (change) {
  case 0: source.flags |= BUCKET_VERSIONED; break;
  case 1: source.quota.enabled = true; break;
  case 2: source.requester_pays = true; break;
  case 3: source.has_website = true; break;
  case 4: source.swift_versioning = true; break;
  case 5: source.bucket.marker = "other"; break;
  case 6: source.bucket.bucket_id = "other"; break;
  case 7: source.layout.current_index.layout.type = rgw::BucketIndexType::Normal; break;
  case 8: source.new_bucket_instance_id = "resharding"; break;
  case 9: source.has_instance_obj = false; break;
  case 10: source.flags = 0; break;
  case 11: source.owner = rgw_user {}; break;
  case 12: source.placement_rule.storage_class = "OTHER"; break;
  case 13: source.bucket.explicit_placement.data_pool = rgw_pool {"other"}; break;
  }
  const auto profile = binding();
  CHECK(-EINVAL == integration::encode_direct_bucket(profile, source).error());

  ceph::buffer::list native;
  encode(source, native);
  const auto corrupt = direct::pack(profile, native.to_str());
  ceph::buffer::list encoded;
  encoded.append(corrupt);
  CHECK(-EIO == integration::decode_direct_bucket(profile, encoded).error());
}

TEST_CASE("Wrapped entrypoints reject ordinary readers and instance reinterpretation",
  "[salad][direct-bucket]")
{
  const auto profile = binding();
  const auto source = bucket();
  RGWBucketEntryPoint entry;
  entry.bucket = source.bucket;
  entry.owner = source.owner;
  entry.creation_time = source.creation_time;
  entry.linked = true;
  auto encoded = integration::encode_direct_entrypoint(profile, entry);
  REQUIRE(encoded);
  auto input = encoded->cbegin();
  RGWBucketEntryPoint ordinary;
  CHECK_THROWS_AS(decode(ordinary, input), ceph::buffer::error);
  const auto observed = integration::decode_direct_entrypoint(*encoded);
  REQUIRE(observed);
  CHECK(profile == observed->binding);
  CHECK(entry.owner == observed->native.owner);
  CHECK(-EIO == integration::decode_direct_bucket(profile, *encoded).error());
  auto instance = integration::encode_direct_bucket(profile, source);
  REQUIRE(instance);
  CHECK(-EIO == integration::decode_direct_entrypoint(*instance).error());
  entry.linked = false;
  CHECK(-EINVAL == integration::encode_direct_entrypoint(profile, entry).error());
}
