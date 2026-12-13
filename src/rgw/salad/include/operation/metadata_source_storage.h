// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_SOURCE_STORAGE_H
 #define RGW_SALAD_OPERATION_METADATA_SOURCE_STORAGE_H

#include "operation/metadata_journal_storage.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

struct metadata_source_rows final {
  std::optional<std::uint64_t> object_version;
  std::map<std::string, datum::binary_buffer, std::less<>> values;
};

struct metadata_source_scan final {
  std::optional<std::uint64_t> object_version;
  std::map<std::string, datum::binary_buffer, std::less<>> values;
  bool truncated = false;
};

template <typename StorageT>
concept metadata_source_storage =
  metadata_journal_storage<StorageT> &&
  requires(StorageT& storage,
           const std::set<std::string>& keys,
           const std::string_view prefix,
           const std::string_view after,
           const std::size_t maximum) {
    { storage.read_metadata_source_rows(keys) } ->
      std::same_as<metadata_source_rows>;
    { storage.scan_metadata_source_rows(prefix, after, maximum) } ->
      std::same_as<metadata_source_scan>;
  };

template <typename ValueT>
std::optional<ValueT> metadata_source_value(
  const auto& rows,
  const datum::key::encoded_key& storage_key)
{
  const auto i = rows.values.find(datum::key::key_view(storage_key));
  if (std::end(rows.values) == i) {
    return std::nullopt;
  }
  try {
    return datum::from_bytes<ValueT>(i->second);
  } catch (const std::system_error& error) {
    // These bytes are already in memory: a codec failure is malformed state,
    // distinct from a storage operation's system_error.
    throw std::runtime_error {error.what()};
  }
}

namespace metadata_source_storage_detail {

inline metadata_journal_commit metadata_source_commit_for(
  const std::optional<std::uint64_t> expected_object_version,
  const auto&... values)
{
  metadata_journal_commit commit {
    .expected_object_version = expected_object_version
  };
  (commit.writes.push_back(metadata_journal_write_for(
     values.first, values.second)), ...);
  static_cast<void>(metadata_journal_commit_bytes(commit.writes));
  return commit;
}

} // namespace metadata_source_storage_detail

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_SOURCE_STORAGE_H
