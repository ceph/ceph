// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_mutation.h"
#include "codec/zpp.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

struct metadata_journal_write final {
  std::string key;
  datum::binary_buffer value;

  constexpr bool operator==(const metadata_journal_write&) const = default;
};

struct metadata_journal_commit final {
  std::optional<std::uint64_t> expected_object_version;
  std::vector<metadata_journal_write> writes;
  std::vector<std::string> removals;
};

template <typename StorageT>
concept metadata_journal_storage =
  requires(StorageT& storage,
           const metadata_journal_commit& commit) {
    { storage.commit(commit) } -> std::same_as<bool>;
  };

constexpr std::size_t metadata_journal_commit_bytes(
  const std::span<const metadata_journal_write> writes,
  const std::span<const std::string> removals = {})
{
  auto bytes = std::size_t { 0 };

  for (const auto& row : writes) {
    account_metadata_transaction_bytes(bytes, row.key.size());
    account_metadata_transaction_bytes(bytes, row.value.size());
  }
  for (const auto& key : removals) {
    account_metadata_transaction_bytes(bytes, key.size());
  }

  return bytes;
}

inline metadata_journal_write metadata_journal_write_for(
  const datum::key::encoded_key& storage_key,
  const auto& value)
{
  return {
    .key = std::string { datum::key::key_view(storage_key) },
    .value = datum::to_bytes(value)
  };
}

} // namespace rgw::salad::operation
