// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_KEYSPACE_OBJECT_H
 #define RGW_SALAD_KEYSPACE_OBJECT_H

#include <datum/key.h>

#include "model/data.h"

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

namespace rgw::salad::key {

namespace datum = ceph::salad::datum;

struct version_index_entry_key final {
  data::object_identity object;
  data::version_epoch epoch = 0;
};

namespace detail {

inline constexpr std::string_view bucket_keyspace = "bucket";
inline constexpr std::string_view object_record_segment = "object";
inline constexpr std::string_view object_current_segment = "current";
inline constexpr std::string_view bucket_index_segment = "index";
inline constexpr std::string_view current_index_segment = "current";
inline constexpr std::string_view version_index_segment = "version";

using object_name_tuple =
  std::tuple<std::string, std::string, std::string, std::string,
             std::string, std::string, std::string>;

using object_record_tuple =
  std::tuple<std::string, std::string, std::string, std::string,
             std::string, std::string, std::string, std::string>;

using current_index_tuple = object_record_tuple;

using version_index_tuple =
  std::tuple<std::string, std::string, std::string, std::string,
             std::string, std::string, std::string, std::string,
             std::string, std::string>;

constexpr auto descending_epoch_segment(const data::version_epoch epoch)
{
  return datum::key::fixed_width_hexadecimal_segment(
    std::numeric_limits<data::version_epoch>::max() - epoch);
}

constexpr bool matches_object_key_shape(
  const std::string_view bytes,
  const std::size_t expected_segments,
  const std::string_view kind) noexcept
{
  auto segment_begin = std::size_t {0};
  auto segment = std::size_t {0};

  for (auto i = std::size_t {0}; i < std::size(bytes); ++i) {
    if ('\0' != bytes[i]) {
      continue;
    }

    if (1 + i < std::size(bytes) &&
        datum::key::detail::segment_escape == bytes[1 + i]) {
      ++i;
      continue;
    }

    const auto value = bytes.substr(segment_begin, i - segment_begin);

    if ((0 == segment && bucket_keyspace != value) ||
        (4 == segment && kind != value)) {
      return false;
    }

    ++segment;
    segment_begin = 1 + i;
  }

  return std::size(bytes) == segment_begin &&
         expected_segments == segment;
}

constexpr std::optional<data::version_epoch>
decode_descending_epoch_segment(const std::string_view segment)
{
  const auto decoded =
    datum::key::decode_fixed_width_hexadecimal_segment<data::version_epoch>(segment);

  if (!decoded) {
    return std::nullopt;
  }
  return std::numeric_limits<data::version_epoch>::max() - *decoded;
}

constexpr data::bucket_identity bucket_from_segments(std::string tenant,
                                                     std::string name,
                                                     std::string instance)
{
  return {
    .tenant = std::move(tenant),
    .name = std::move(name),
    .instance = std::move(instance)
  };
}

constexpr data::object_name object_name_from_segments(std::string tenant,
                                                      std::string bucket,
                                                      std::string bucket_instance,
                                                      std::string ns,
                                                      std::string name)
{
  return {
    .bucket = bucket_from_segments(std::move(tenant),
                                   std::move(bucket),
                                   std::move(bucket_instance)),
    .name = std::move(name),
    .ns = std::move(ns)
  };
}

constexpr data::object_identity object_from_segments(std::string tenant,
                                                     std::string bucket,
                                                     std::string bucket_instance,
                                                     std::string ns,
                                                     std::string name,
                                                     std::string instance)
{
  return {
    .bucket = bucket_from_segments(std::move(tenant),
                                   std::move(bucket),
                                   std::move(bucket_instance)),
    .name = std::move(name),
    .ns = std::move(ns),
    .instance = std::move(instance)
  };
}

} // namespace detail

constexpr data::object_name name_of(const data::object_identity& object)
{
  return {
    .bucket = object.bucket,
    .name = object.name,
    .ns = object.ns
  };
}

constexpr bool same_object_name(const data::object_identity& object,
                                const data::object_name& name) noexcept
{
  return object.bucket == name.bucket &&
         object.name == name.name &&
         object.ns == name.ns;
}

constexpr bool same_object_name(const data::object_name& object,
                                const data::object_name& name) noexcept
{
  return object == name;
}

constexpr datum::key::encoded_key bucket_key_prefix(const data::bucket_identity& bucket)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance);
}

constexpr datum::key::encoded_key object_record_key_prefix(const data::bucket_identity& bucket)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::object_record_segment);
}

constexpr datum::key::encoded_key
object_record_namespace_key_prefix(const data::bucket_identity& bucket,
                                   const std::string_view ns)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::object_record_segment, ns);
}

constexpr datum::key::byte_query object_record_name_query(const data::bucket_identity& bucket,
                                              const std::string_view ns,
                                              const std::string_view name_prefix)
{
  return datum::key::prefix(object_record_namespace_key_prefix(bucket, ns), name_prefix);
}

constexpr datum::key::byte_query object_version_records_query(const data::object_name& object)
{
  return datum::key::prefix(datum::key::compose(
    detail::bucket_keyspace,
    object.bucket.tenant,
    object.bucket.name,
    object.bucket.instance,
    detail::object_record_segment,
    object.ns,
    object.name));
}

constexpr datum::key::encoded_key object_record_key(const data::object_identity& object)
{
  return datum::key::compose(detail::bucket_keyspace, object.bucket.tenant,
                 object.bucket.name, object.bucket.instance,
                 detail::object_record_segment, object.ns, object.name,
                 object.instance);
}

constexpr datum::key::encoded_key object_current_key(const data::object_name& object)
{
  return datum::key::compose(detail::bucket_keyspace, object.bucket.tenant,
                 object.bucket.name, object.bucket.instance,
                 detail::object_current_segment, object.ns, object.name);
}

constexpr datum::key::encoded_key object_current_key(const data::object_identity& object)
{
  return datum::key::compose(detail::bucket_keyspace, object.bucket.tenant,
                 object.bucket.name, object.bucket.instance,
                 detail::object_current_segment, object.ns, object.name);
}

constexpr datum::key::encoded_key bucket_index_key_prefix(const data::bucket_identity& bucket)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment);
}

constexpr datum::key::encoded_key current_index_key_prefix(const data::bucket_identity& bucket)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::current_index_segment);
}

constexpr datum::key::byte_query current_index_query(const data::bucket_identity& bucket)
{
  return datum::key::prefix(current_index_key_prefix(bucket));
}

constexpr datum::key::encoded_key current_index_key_prefix(const data::bucket_identity& bucket,
                                               const std::string_view ns)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::current_index_segment, ns);
}

constexpr datum::key::encoded_key current_index_key(const data::bucket_identity& bucket,
                                        const std::string_view ns,
                                        const std::string_view name)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::current_index_segment, ns, name);
}

constexpr datum::key::encoded_key current_index_key(const data::object_name& object)
{
  return current_index_key(object.bucket, object.ns, object.name);
}

constexpr datum::key::encoded_key current_index_key(const data::object_identity& object)
{
  return current_index_key(object.bucket, object.ns, object.name);
}

constexpr datum::key::byte_query current_index_name_query(const data::bucket_identity& bucket,
                                              const std::string_view ns,
                                              const std::string_view name_prefix)
{
  return datum::key::prefix(current_index_key_prefix(bucket, ns), name_prefix);
}

constexpr datum::key::encoded_key version_index_key_prefix(const data::bucket_identity& bucket)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::version_index_segment);
}

constexpr datum::key::byte_query version_index_query(const data::bucket_identity& bucket)
{
  return datum::key::prefix(version_index_key_prefix(bucket));
}

constexpr datum::key::encoded_key version_index_key_prefix(const data::bucket_identity& bucket,
                                               const std::string_view ns)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::version_index_segment, ns);
}

constexpr datum::key::encoded_key version_index_key(const data::bucket_identity& bucket,
                                        const std::string_view ns,
                                        const std::string_view name,
                                        const data::version_epoch epoch,
                                        const std::string_view instance)
{
  return datum::key::compose(detail::bucket_keyspace, bucket.tenant, bucket.name,
                 bucket.instance, detail::bucket_index_segment,
                 detail::version_index_segment, ns, name,
                 detail::descending_epoch_segment(epoch), instance);
}

constexpr datum::key::encoded_key version_index_key(const data::object_identity& object,
                                        const data::version_epoch epoch)
{
  return version_index_key(object.bucket, object.ns, object.name, epoch,
                           object.instance);
}

constexpr datum::key::encoded_key version_index_key(const data::bucket_index_entry& entry)
{
  return version_index_key(entry.object, entry.epoch);
}

constexpr datum::key::byte_query version_index_name_query(const data::bucket_identity& bucket,
                                              const std::string_view ns,
                                              const std::string_view name_prefix)
{
  return datum::key::prefix(version_index_key_prefix(bucket, ns), name_prefix);
}

constexpr datum::key::byte_query version_index_object_query(const data::object_name& object)
{
  return datum::key::prefix(datum::key::compose(
    detail::bucket_keyspace,
    object.bucket.tenant,
    object.bucket.name,
    object.bucket.instance,
    detail::bucket_index_segment,
    detail::version_index_segment,
    object.ns,
    object.name));
}

constexpr std::optional<data::object_identity>
decode_object_record_key(const std::string_view bytes)
{
  auto decoded = datum::key::decode<detail::object_record_tuple>(bytes);

  if (!decoded) {
    return std::nullopt;
  }

  auto& [keyspace, tenant, bucket, bucket_instance, record, ns, name, instance] =
    *decoded;

  if (detail::bucket_keyspace != keyspace ||
      detail::object_record_segment != record) {
    return std::nullopt;
  }

  return detail::object_from_segments(std::move(tenant),
                                      std::move(bucket),
                                      std::move(bucket_instance),
                                      std::move(ns),
                                      std::move(name),
                                      std::move(instance));
}

constexpr std::optional<data::object_identity>
decode_object_record_key(const datum::key::encoded_key& key)
{
  return decode_object_record_key(datum::key::key_view(key));
}

constexpr std::optional<data::object_name>
decode_object_current_key(const std::string_view bytes)
{
  auto decoded = datum::key::decode<detail::object_name_tuple>(bytes);

  if (!decoded) {
    return std::nullopt;
  }

  auto& [keyspace, tenant, bucket, bucket_instance, current, ns, name] = *decoded;

  if (detail::bucket_keyspace != keyspace ||
      detail::object_current_segment != current) {
    return std::nullopt;
  }

  return detail::object_name_from_segments(std::move(tenant),
                                           std::move(bucket),
                                           std::move(bucket_instance),
                                           std::move(ns),
                                           std::move(name));
}

constexpr std::optional<data::object_name>
decode_object_current_key(const datum::key::encoded_key& key)
{
  return decode_object_current_key(datum::key::key_view(key));
}

constexpr std::optional<data::object_name>
decode_current_index_key(const std::string_view bytes)
{
  auto decoded = datum::key::decode<detail::current_index_tuple>(bytes);

  if (!decoded) {
    return std::nullopt;
  }

  auto& [keyspace, tenant, bucket, bucket_instance, index, current, ns, name] =
    *decoded;

  if (detail::bucket_keyspace != keyspace ||
      detail::bucket_index_segment != index ||
      detail::current_index_segment != current) {
    return std::nullopt;
  }

  return detail::object_name_from_segments(std::move(tenant),
                                           std::move(bucket),
                                           std::move(bucket_instance),
                                           std::move(ns),
                                           std::move(name));
}

constexpr std::optional<data::object_name>
decode_current_index_key(const datum::key::encoded_key& key)
{
  return decode_current_index_key(datum::key::key_view(key));
}

constexpr std::optional<version_index_entry_key>
decode_version_index_entry_key(const std::string_view bytes)
{
  auto decoded = datum::key::decode<detail::version_index_tuple>(bytes);

  if (!decoded) {
    return std::nullopt;
  }

  auto& [keyspace, tenant, bucket, bucket_instance, index, version, ns, name,
         epoch, instance] = *decoded;
  const auto decoded_epoch = detail::decode_descending_epoch_segment(epoch);

  if (detail::bucket_keyspace != keyspace ||
      detail::bucket_index_segment != index ||
      detail::version_index_segment != version ||
      !decoded_epoch) {
    return std::nullopt;
  }

  return version_index_entry_key {
    .object = detail::object_from_segments(std::move(tenant),
                                           std::move(bucket),
                                           std::move(bucket_instance),
                                           std::move(ns),
                                           std::move(name),
                                           std::move(instance)),
    .epoch = *decoded_epoch
  };
}

constexpr std::optional<version_index_entry_key>
decode_version_index_entry_key(const datum::key::encoded_key& key)
{
  return decode_version_index_entry_key(datum::key::key_view(key));
}

constexpr std::optional<data::object_identity>
decode_version_index_key(const std::string_view bytes)
{
  auto decoded = decode_version_index_entry_key(bytes);

  if (!decoded) {
    return std::nullopt;
  }

  return std::move(decoded->object);
}

constexpr std::optional<data::object_identity>
decode_version_index_key(const datum::key::encoded_key& key)
{
  return decode_version_index_key(datum::key::key_view(key));
}

} // namespace rgw::salad::key

#endif // RGW_SALAD_KEYSPACE_OBJECT_H
