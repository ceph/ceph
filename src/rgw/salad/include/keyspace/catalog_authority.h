// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_KEYSPACE_CATALOG_AUTHORITY_H
 #define RGW_SALAD_KEYSPACE_CATALOG_AUTHORITY_H

#include <datum/key.h>

#include "model/data.h"

#include <cstdint>
#include <string_view>

namespace rgw::salad::key {

namespace datum = ceph::salad::datum;

namespace catalog_authority_detail {

inline constexpr std::string_view root_segment = "catalog-authority";
inline constexpr std::string_view control_segment = "control";
inline constexpr std::string_view backend_segment = "backend";
inline constexpr std::string_view bucket_segment = "bucket";
inline constexpr std::string_view active_segment = "active";
inline constexpr std::string_view receipt_segment = "receipt";
inline constexpr std::string_view execution_segment = "execution";
inline constexpr std::string_view mutation_segment = "mutation";

} // namespace catalog_authority_detail

constexpr datum::key::encoded_key catalog_authority_control_object_key(
  const std::string_view zone,
  const data::bucket_identity& bucket)
{
  return datum::key::keyspace(catalog_authority_detail::root_segment) /
         catalog_authority_detail::control_segment / zone / bucket.tenant /
         bucket.name / bucket.instance;
}

constexpr datum::key::encoded_key catalog_authority_backend_root(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return datum::key::keyspace(catalog_authority_detail::root_segment) /
         catalog_authority_detail::backend_segment /
         scope.cluster_fsid / scope.zone_id /
         catalog_authority_detail::bucket_segment /
         bucket.tenant / bucket.name / bucket.instance;
}

constexpr datum::key::encoded_key catalog_authority_backend_active_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return catalog_authority_backend_root(scope, bucket) /
         catalog_authority_detail::active_segment;
}

constexpr datum::key::encoded_key catalog_authority_backend_active_receipt_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return catalog_authority_backend_active_key(scope, bucket) /
         catalog_authority_detail::receipt_segment;
}

constexpr datum::key::encoded_key catalog_authority_backend_execution_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return catalog_authority_backend_root(scope, bucket) /
         catalog_authority_detail::execution_segment;
}

constexpr datum::key::encoded_key catalog_authority_backend_prepared_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::uint64_t transition)
{
  return catalog_authority_backend_root(scope, bucket) /
         catalog_authority_detail::receipt_segment /
         datum::key::fixed_width_hexadecimal_segment(transition);
}

constexpr datum::key::encoded_key catalog_authority_backend_mutation_receipt_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::uint64_t generation,
  const std::uint32_t partition,
  const std::uint64_t position,
  const std::string_view token)
{
  return catalog_authority_backend_root(scope, bucket) /
         catalog_authority_detail::mutation_segment /
         datum::key::fixed_width_hexadecimal_segment(generation) /
         datum::key::fixed_width_hexadecimal_segment(partition) /
         datum::key::fixed_width_hexadecimal_segment(position) / token;
}

} // namespace rgw::salad::key

#endif // RGW_SALAD_KEYSPACE_CATALOG_AUTHORITY_H
