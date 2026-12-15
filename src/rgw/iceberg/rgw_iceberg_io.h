// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstddef>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "common/async/yield_context.h"
#include "common/dout.h"
#include "rgw_basic_types.h"
#include "rgw_sal_fwd.h"

namespace rgw::iceberg {

// Thread-safe byte-bounded LRU cache for immutable Iceberg metadata JSON files.
class MetadataJsonCache {
public:
  explicit MetadataJsonCache(size_t max_bytes = 64ULL * 1024 * 1024)
      : max_bytes_(max_bytes) {}

  std::optional<std::string> get(const std::string& key);
  void put(const std::string& key, std::string value);
  void erase(const std::string& key);
  void clear();
  size_t current_bytes() const;

private:
  struct Entry {
    std::string key;
    std::string value;
  };
  mutable std::mutex mu_;
  size_t max_bytes_ = 0;
  size_t current_bytes_ = 0;
  std::list<Entry> lru_;
  std::unordered_map<std::string, std::list<Entry>::iterator> index_;
};

// Internal SAL helper for managed S3 Tables backing buckets and metadata files.
class ManagedObjectStore {
public:
  ManagedObjectStore(rgw::sal::Driver* driver, size_t cache_max_bytes);

  int ensure_backing_bucket(const DoutPrefixProvider* dpp,
                            const std::string& tenant,
                            const std::string& backing_bucket_name,
                            const rgw_owner& owner,
                            const std::string& owner_display_name,
                            const std::string& table_bucket_arn,
                            optional_yield y);

  int delete_backing_bucket(const DoutPrefixProvider* dpp,
                            const std::string& tenant,
                            const std::string& backing_bucket_name,
                            optional_yield y);

  int read_metadata_json(const DoutPrefixProvider* dpp,
                         const std::string& tenant,
                         const std::string& bucket_name,
                         const std::string& key,
                         std::string& out_json,
                         optional_yield y);

  int write_metadata_json_exclusive(const DoutPrefixProvider* dpp,
                                    const std::string& tenant,
                                    const std::string& bucket_name,
                                    const std::string& key,
                                    const std::string& json_content,
                                    optional_yield y);

  int delete_metadata_file(const DoutPrefixProvider* dpp,
                           const std::string& tenant,
                           const std::string& bucket_name,
                           const std::string& key,
                           optional_yield y);

private:
  int load_bucket_with_acl(const DoutPrefixProvider* dpp,
                           const std::string& tenant,
                           const std::string& bucket_name,
                           std::unique_ptr<rgw::sal::Bucket>& bucket_out,
                           optional_yield y);

  static std::string cache_key(const std::string& tenant,
                               const std::string& bucket,
                               const std::string& key);

  rgw::sal::Driver* driver_;
  MetadataJsonCache cache_;
};

} // namespace rgw::iceberg
