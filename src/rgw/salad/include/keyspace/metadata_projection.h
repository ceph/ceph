// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "keyspace/object.h"

#include <cstdint>
#include <string_view>

namespace rgw::salad::key {

namespace datum = ceph::salad::datum;

enum struct metadata_projection_row_set : std::uint8_t {
  actual,
  expected
};

namespace metadata_projection_detail {

inline constexpr std::string_view keyspace_segment = "metadata-projection";
inline constexpr std::string_view source_segment = "source";
inline constexpr std::string_view bucket_segment = "bucket";
inline constexpr std::string_view generation_segment = "generation";
inline constexpr std::string_view active_segment = "active";
inline constexpr std::string_view state_segment = "state";
inline constexpr std::string_view proof_segment = "proof";
inline constexpr std::string_view header_segment = "header";
inline constexpr std::string_view partition_segment = "partition";
inline constexpr std::string_view data_segment = "data";
inline constexpr std::string_view expected_segment = "expected";
inline constexpr std::string_view exact_listing_segment = "exact-listing";
inline constexpr std::string_view current_listing_segment = "current-listing";
inline constexpr std::string_view current_head_segment = "current-head";

} // namespace metadata_projection_detail

constexpr datum::key::encoded_key metadata_projection_root()
{
  return datum::key::keyspace(metadata_projection_detail::keyspace_segment);
}

constexpr datum::key::encoded_key metadata_projection_bucket_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return metadata_projection_root() /
         metadata_projection_detail::source_segment /
         scope.cluster_fsid / scope.zone_id /
         metadata_projection_detail::bucket_segment /
         bucket.tenant / bucket.name / bucket.instance;
}

constexpr datum::key::encoded_key metadata_projection_active_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return metadata_projection_bucket_root(scope, bucket) /
         metadata_projection_detail::active_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_bucket_root(scope, bucket) /
         metadata_projection_detail::generation_segment / generation;
}

constexpr datum::key::encoded_key metadata_projection_generation_state_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_root(scope, bucket, generation) /
         metadata_projection_detail::state_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_proof_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_root(scope, bucket, generation) /
         metadata_projection_detail::proof_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_proof_header_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_proof_root(
           scope, bucket, generation) /
         metadata_projection_detail::header_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_partition_proof_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_proof_root(
           scope, bucket, generation) /
         metadata_projection_detail::partition_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_partition_proof_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const std::uint64_t partition)
{
  return metadata_projection_generation_partition_proof_root(
           scope, bucket, generation) /
         datum::key::fixed_width_hexadecimal_segment(partition);
}

constexpr datum::key::encoded_key metadata_projection_generation_data_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_root(scope, bucket, generation) /
         metadata_projection_detail::data_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_expected_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation)
{
  return metadata_projection_generation_root(scope, bucket, generation) /
         metadata_projection_detail::expected_segment;
}

constexpr datum::key::encoded_key metadata_projection_generation_row_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const metadata_projection_row_set rows)
{
  return metadata_projection_row_set::expected == rows
    ? metadata_projection_generation_expected_root(scope, bucket, generation)
    : metadata_projection_generation_data_root(scope, bucket, generation);
}

constexpr datum::key::encoded_key metadata_projection_exact_listing_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  return metadata_projection_generation_row_root(
           scope, bucket, generation, rows) /
         metadata_projection_detail::exact_listing_segment;
}

constexpr datum::key::encoded_key metadata_projection_current_listing_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  return metadata_projection_generation_row_root(
           scope, bucket, generation, rows) /
         metadata_projection_detail::current_listing_segment;
}

constexpr datum::key::encoded_key metadata_projection_current_head_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  return metadata_projection_generation_row_root(
           scope, bucket, generation, rows) /
         metadata_projection_detail::current_head_segment;
}

constexpr datum::key::encoded_key metadata_projection_exact_listing_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const data::object_identity& object,
  const data::version_epoch epoch,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  const auto canonical = version_index_key(object, epoch);

  return metadata_projection_exact_listing_root(
           scope, bucket, generation, rows) /
         datum::key::key_view(canonical);
}

constexpr datum::key::encoded_key metadata_projection_current_listing_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const data::object_name& object,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  const auto canonical = current_index_key(object);

  return metadata_projection_current_listing_root(
           scope, bucket, generation, rows) /
         datum::key::key_view(canonical);
}

constexpr datum::key::encoded_key metadata_projection_current_head_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::string_view generation,
  const data::object_name& object,
  const metadata_projection_row_set rows =
    metadata_projection_row_set::actual)
{
  const auto canonical = object_current_key(object);

  return metadata_projection_current_head_root(
           scope, bucket, generation, rows) /
         datum::key::key_view(canonical);
}

} // namespace rgw::salad::key
