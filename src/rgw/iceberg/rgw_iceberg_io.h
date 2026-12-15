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
#include "common/ceph_crypto.h"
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

  // Exclusive binary write (e.g. Iceberg Avro manifests & manifest lists).
  int write_bytes_exclusive(const DoutPrefixProvider* dpp,
                            const std::string& tenant,
                            const std::string& bucket_name,
                            const std::string& key,
                            const std::string& content_type,
                            const char* data,
                            size_t len,
                            optional_yield y);

  // Stat an object in a managed backing bucket (returns byte length in out_size).
  int stat_object(const DoutPrefixProvider* dpp,
                  const std::string& tenant,
                  const std::string& bucket_name,
                  const std::string& key,
                  uint64_t& out_size,
                  optional_yield y);

  // Ranged read `[offset, offset + length)` from an object in a managed backing bucket.
  int read_object_range(const DoutPrefixProvider* dpp,
                        const std::string& tenant,
                        const std::string& bucket_name,
                        const std::string& key,
                        uint64_t offset,
                        uint64_t length,
                        std::string& out_bytes,
                        optional_yield y);

  // Streaming writer backed by SAL's atomic writer for Parquet/Avro files written
  // into a managed backing bucket with exclusive creation (If-None-Match: *).
  class StreamingWriter {
  public:
    StreamingWriter() = default;
    ~StreamingWriter();
    StreamingWriter(const StreamingWriter&) = delete;
    StreamingWriter& operator=(const StreamingWriter&) = delete;

    int write(const char* data, size_t len);
    int complete(const DoutPrefixProvider* dpp, optional_yield y);
    void abort();
    uint64_t bytes_written() const { return total_written_; }

  private:
    friend class ManagedObjectStore;
    std::unique_ptr<rgw::sal::Bucket> bucket_;
    std::unique_ptr<rgw::sal::Object> obj_;
    std::unique_ptr<rgw::sal::Writer> writer_;
    std::string content_type_;
    std::string owner_id_;
    std::string owner_display_name_;
    ceph::crypto::MD5 md5_;
    uint64_t total_written_ = 0;
    bool completed_ = false;
    bool aborted_ = false;
  };

  int open_streaming_writer(const DoutPrefixProvider* dpp,
                            const std::string& tenant,
                            const std::string& bucket_name,
                            const std::string& key,
                            const std::string& content_type,
                            optional_yield y,
                            std::unique_ptr<StreamingWriter>& out_writer);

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
