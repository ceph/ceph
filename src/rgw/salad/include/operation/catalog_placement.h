// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"
#include "operation/metadata_source_cut.h"

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

struct catalog_placement_view final {
  std::string_view bucket_marker;
  std::uint64_t index_generation;
  data::bucket_index_layout index;
  metadata_source_pool_view index_pool;
  metadata_source_pool_view head_pool;
};

struct catalog_placement final {
  std::string bucket_marker;
  std::uint64_t index_generation;
  data::bucket_index_layout index;
  metadata_source_pool index_pool;
  std::vector<metadata_source_pool> data_pools;

  constexpr bool accepts(const catalog_placement_view loaded) const noexcept
  {
    return bucket_marker == loaded.bucket_marker &&
           index_generation == loaded.index_generation && index == loaded.index &&
           same_metadata_source_pool(index_pool, loaded.index_pool) &&
           std::ranges::any_of(data_pools, [loaded](const auto& pool) {
             return same_metadata_source_pool(pool, loaded.head_pool);
           });
  }
};

// Only immutable generation placement is cached; loaded configuration is compared on every admission
class catalog_placement_cache final {
  using key_type = std::tuple<std::string, std::string, std::string,
                              std::string, std::string, std::uint64_t>;

  mutable std::shared_mutex mutex;
  std::map<key_type, std::shared_ptr<const catalog_placement>, std::less<>> entries;
  const std::size_t capacity;

  static auto lookup_key(const data::metadata_source_scope& scope,
                         const data::bucket_identity& bucket,
                         const catalog_authority_generation generation) noexcept
  {
    return std::tuple {
      std::string_view {scope.cluster_fsid}, std::string_view {scope.zone_id},
      std::string_view {bucket.tenant}, std::string_view {bucket.name},
      std::string_view {bucket.instance}, generation.value
    };
  }

 public:
  explicit catalog_placement_cache(const std::size_t capacity = 4'096)
    : capacity(capacity)
  {
    if (0 == capacity) {
      throw std::invalid_argument {"SALAD placement cache requires nonzero capacity"};
    }
  }

  auto find(const data::metadata_source_scope& scope,
            const data::bucket_identity& bucket,
            const catalog_authority_generation generation) const
    -> std::shared_ptr<const catalog_placement>
  {
    const std::shared_lock lock {mutex};
    const auto found = entries.find(lookup_key(scope, bucket, generation));

    return std::end(entries) == found ? nullptr : found->second;
  }

  auto remember(const data::metadata_source_scope& scope,
                const data::bucket_identity& bucket,
                const catalog_authority_generation generation,
                catalog_placement placement)
    -> std::shared_ptr<const catalog_placement>
  {
    const std::unique_lock lock {mutex};
    const auto found = entries.find(lookup_key(scope, bucket, generation));
    if (std::end(entries) != found) {
      return found->second;
    }
    if (capacity <= std::size(entries)) {
      entries.erase(std::begin(entries));
    }

    auto value = std::make_shared<const catalog_placement>(std::move(placement));
    entries.emplace(key_type {
      scope.cluster_fsid, scope.zone_id, bucket.tenant, bucket.name,
      bucket.instance, generation.value
    }, value);

    return value;
  }
};

} // namespace rgw::salad::operation
