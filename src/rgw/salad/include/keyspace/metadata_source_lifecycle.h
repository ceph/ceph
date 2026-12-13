// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_KEYSPACE_METADATA_SOURCE_LIFECYCLE_H
 #define RGW_SALAD_KEYSPACE_METADATA_SOURCE_LIFECYCLE_H

#include <datum/key.h>

#include "model/data.h"

#include <optional>
#include <string>
#include <string_view>

namespace rgw::salad::key {

namespace datum = ceph::salad::datum;

struct metadata_source_lifecycle_identity final {
  data::metadata_source_scope scope;
  data::bucket_identity bucket;

  constexpr bool operator==(
    const metadata_source_lifecycle_identity&) const = default;
};

namespace metadata_source_lifecycle_detail {

inline constexpr std::string_view keyspace_segment =
  "metadata-source-lifecycle";
inline constexpr std::string_view state_segment = "state";
inline constexpr std::string_view projection_inventory_segment =
  "projection-inventory";
inline constexpr std::string_view source_segment = "source";
inline constexpr std::string_view object_segment = "bucket";

} // namespace metadata_source_lifecycle_detail

constexpr datum::key::encoded_key metadata_source_lifecycle_state_key()
{
  return datum::key::keyspace(metadata_source_lifecycle_detail::keyspace_segment) /
         metadata_source_lifecycle_detail::state_segment;
}

constexpr datum::key::encoded_key metadata_projection_inventory_state_key()
{
  return datum::key::keyspace(metadata_source_lifecycle_detail::keyspace_segment) /
         metadata_source_lifecycle_detail::projection_inventory_segment;
}

constexpr datum::key::encoded_key metadata_source_lifecycle_object_key(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  return datum::key::compose(
    metadata_source_lifecycle_detail::source_segment,
    scope.cluster_fsid,
    scope.zone_id,
    metadata_source_lifecycle_detail::object_segment,
    bucket.tenant,
    bucket.name,
    bucket.instance);
}

constexpr std::optional<metadata_source_lifecycle_identity>
decode_metadata_source_lifecycle_object_key(const std::string_view object)
{
  const auto segments = datum::key::decode<std::string, std::string, std::string,
                               std::string, std::string, std::string,
                               std::string>(object);

  if (!segments) {
    return std::nullopt;
  }

  const auto& [source_kind, cluster_fsid, zone_id,
               object_kind, tenant, name, instance] = *segments;

  if (metadata_source_lifecycle_detail::source_segment != source_kind ||
      metadata_source_lifecycle_detail::object_segment != object_kind) {
    return std::nullopt;
  }

  return metadata_source_lifecycle_identity {
    .scope = {
      .cluster_fsid = cluster_fsid,
      .zone_id = zone_id
    },
    .bucket = {
      .tenant = tenant,
      .name = name,
      .instance = instance
    }
  };
}

constexpr std::optional<metadata_source_lifecycle_identity>
decode_metadata_source_lifecycle_object_key(const datum::key::encoded_key& object)
{
  return decode_metadata_source_lifecycle_object_key(datum::key::key_view(object));
}

} // namespace rgw::salad::key

#endif // RGW_SALAD_KEYSPACE_METADATA_SOURCE_LIFECYCLE_H
