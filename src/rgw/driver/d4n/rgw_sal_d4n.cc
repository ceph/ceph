// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_perf_counters.h"

#include <boost/asio/strand.hpp>
#include <boost/redis/config.hpp>
#include <boost/version.hpp>

#include <algorithm>
#include <charconv>
#include <filesystem>
#include <expected>
#include <iterator>
#include <memory>
#include <ranges>
#include <set>
#include <source_location>
#include <string>
#include <tuple>
#include <utility>
#include <variant>

#include "include/scope_guard.h"
#include "common/ceph_context.h"
#include "common/container_concepts.h"
#include "common/inline_variant.h"
#include "global/global_context.h"

#include "rgw_sal_d4n.h"
#include "d4n_log.h"
#include "d4n_policy.h"
#include "d4n_directory.h"
#include "d4n_directory_redis.h"
#include "d4n_directory_fdb.h"
#include "rgw_ssd_driver.h"
#include "common/strtol.h"

namespace rgw::sal {

using namespace rgw::d4n;

namespace {

auto make_redis_connection(boost::asio::io_context& io)
{
  return std::make_shared<boost::redis::connection>(boost::asio::make_strand(io));
}

// The process CephContext outlives its drivers and is torn down before static libraries.
// Keep the non-restartable FDB runtime there, including when driver initialization fails.
struct FDBRuntime final
{
 NoDoutPrefix dpp;
 std::filesystem::path cluster_file;
 lfdb::network_options network_options;

 public:
 explicit FDBRuntime(CephContext *cct)
  : dpp(cct, ceph_subsys_rgw),
    cluster_file(cct->_conf.get_val<std::string>("rgw_d4n_fdb_cluster_file"))
 {
   if(auto trace_directory = cct->_conf.get_val<std::string>("rgw_d4n_fdb_trace_directory"); !trace_directory.empty()) {
     network_options.emplace(FDB_NET_OPTION_TRACE_ENABLE, std::move(trace_directory));
   }
 }

 public:
 lfdb::database_handle create_database() const
 {
   // Use FDB_CLUSTER_FILE and built-in cluster-file discovery:
   if (cluster_file.empty()) {
     return lfdb::create_database(network_options);
   }

   // Use the configuration:
   return lfdb::create_database(lfdb::connection_source {cluster_file}, {}, network_options);
 }

 public:
 ~FDBRuntime()
 {
   try
    {
     ceph::libfdb::shutdown_libfdb();
    }
   catch (...)
    {
     rgw::d4n::detail::report_fdb_exception(&dpp, std::current_exception());
    }
 }

};

int populate_from_heads(RedisBlockDirectory& block_dir, const DoutPrefixProvider *dpp,
                        const std::string& bucket_id, std::vector<rgw_bucket_dir_entry>& entries,
                        optional_yield y)
{
  size_t batch_size = 100;  // Process blocks in batches

  for (size_t start = 0; start < entries.size(); start += batch_size) {
    size_t end = std::min(start + batch_size, entries.size());
    std::vector<rgw::d4n::CacheBlock> blocks(end - start);

    // Prepare cache block requests
    for (size_t i = start; i < end; i++) {
      const auto& entry = entries[i];
      size_t block_idx = i - start;

      std::string obj_name = entry.key.name;
      if (obj_name[0] == '_') {
        obj_name = "_" + entry.key.name;
      }

      if (entry.key.instance == "null") {
        blocks[block_idx].cacheObj.objName = get_versioned_head_block_name("null", entry.key.name);
      } else {
        rgw_obj_key key{entry.key.name, entry.key.instance};
        blocks[block_idx].cacheObj.objName = key.get_oid();
      }
      blocks[block_idx].cacheObj.bucketName = bucket_id;
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " bucketName: " << blocks[block_idx].cacheObj.bucketName << dendl;
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " objName: " << blocks[block_idx].cacheObj.objName << dendl;
    }

    // Fetch metadata from cache
    //Since there is no need for atomicity, we don't use explicit transactions
    if (auto ret = block_dir.get(dpp, y, blocks, std::nullopt); ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " blockDir->get() failed: " << ret << dendl;
      return ret;
    }

    // Convert to result entries
    for (size_t i = 0; i < blocks.size(); i++) {
      const auto& block = blocks[i];
      if (block.cacheObj.objName.empty()) {
        continue;
      }

      size_t entry_idx = start + i;
      auto& source_entry = entries[entry_idx];
      if (block.deleteMarker) {
        source_entry.flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
      }

      source_entry.meta.storage_class = "CACHE";
      source_entry.meta.size = block.cacheObj.size;
      source_entry.meta.accounted_size = block.cacheObj.size;

      try {
        auto ns = std::stoll(block.cacheObj.creationTime);
        source_entry.meta.mtime = ceph::real_time(std::chrono::nanoseconds(ns));
      } catch (const std::exception& e) {
        ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Invalid time value: "
                          << block.cacheObj.creationTime << dendl;
      }

      source_entry.meta.etag = block.cacheObj.etag;
      source_entry.meta.owner = block.cacheObj.user_id;
      source_entry.meta.owner_display_name = block.cacheObj.display_name;
    }
  }

  return 0;
}
} // anonymous namespace

static constexpr uint8_t OBJ_INSTANCE_LEN = 32;

static inline Bucket* nextBucket(Bucket* t)
{
  if (!t)
    return nullptr;

  return dynamic_cast<FilterBucket*>(t)->get_next();
}

static inline Object* nextObject(Object* t)
{
  if (!t)
    return nullptr;
  
  return dynamic_cast<FilterObject*>(t)->get_next();
}

/* PUT helpers (Writer, copy object, multipart complete). */

// The current version of the object a conditional PUT is checked against.
struct PutPreconditionState {
  bool exists = false;
  std::optional<std::string> etag;
};

// Same rules as RGWRados::Object::check_preconditions() for a PUT.
static int check_put_preconditions(const DoutPrefixProvider* dpp, const char* if_match, const char* if_nomatch,
                                   const PutPreconditionState& cur)
{
  if (if_match) {
    if (std::string_view(if_match) == "*") {
      if (!cur.exists) {
        return -ENOENT;
      }
    } else if (cur.etag) {
      const std::string if_match_str = rgw_string_unquote(if_match);
      ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): if_match: " << if_match_str << ", etag: " << *cur.etag << dendl;
      if (if_match_str.compare(0, cur.etag->length(), cur.etag->c_str(), cur.etag->length()) != 0) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      return cur.exists ? -ERR_PRECONDITION_FAILED : -ENOENT;
    }
  }

  if (if_nomatch) {
    if (std::string_view(if_nomatch) == "*") {
      if (cur.exists) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else if (cur.etag) {
      const std::string if_nomatch_str = rgw_string_unquote(if_nomatch);
      ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): if_nomatch: " << if_nomatch_str << ", etag: " << *cur.etag << dendl;
      if (if_nomatch_str.compare(0, cur.etag->length(), cur.etag->c_str(), cur.etag->length()) == 0) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  return 0;
}

/* Versioned buckets: whether a version with (our_mtime_ns, our_member) is newer than the version the
   plain name HEAD `cur` points to. Versions are ordered by (mtime, version list member), as in the
   version list; a null version is listed as "null". Only the newer one takes the plain name HEAD. */
static bool newer_than_head(const DoutPrefixProvider* dpp, const rgw::d4n::CacheBlock& cur,
                            uint64_t our_mtime_ns, const std::string& our_member)
{
  auto cur_ns = ceph::parse<uint64_t>(cur.cacheObj.creationTime);
  if (!cur_ns) {
    ldpp_dout(dpp, 0) << __func__ << "(): invalid creationTime '" << cur.cacheObj.creationTime
                      << "' on HEAD " << cur.cacheObj.objName << "; treating this version as the latest" << dendl;
    return true;
  }
  std::string cur_member = cur.version;
  if (auto it = cur.cacheObj.attrs.find(RGW_CACHE_ATTR_VERSION_ID);
      it != cur.cacheObj.attrs.end() && it->second.to_str() == "null") {
    cur_member = "null";
  }
  const bool newer = std::tie(our_mtime_ns, our_member) > std::tie(*cur_ns, cur_member);
  if (!newer) {
    ldpp_dout(dpp, 10) << __func__ << "(): " << our_member << " is older than the latest version "
                       << cur.version << "; not updating the plain name HEAD" << dendl;
  }
  return newer;
}

static std::optional<std::string> etag_from_attrs(const rgw::sal::Attrs& attrs)
{
  auto it = attrs.find(RGW_ATTR_ETAG);
  if (it == attrs.end()) {
    return std::nullopt;
  }
  return it->second.to_str();
}

D4NFilterDriver::D4NFilterDriver(Driver* _next, boost::asio::io_context& io_context, bool admin) : FilterDriver(_next),
												   io_context(io_context), 
												   y(null_yield)
{
  rgw::cache::Partition partition_info;
  partition_info.location = g_conf()->rgw_d4n_l1_datacache_persistent_path;
  partition_info.name = "d4n";
  partition_info.type = "read-cache";
  partition_info.reserve_size = g_conf()->rgw_d4n_l1_datacache_disk_reserve;
  cacheDriver = std::make_unique<rgw::cache::SSDDriver>(partition_info, io_context, admin);
}

D4NFilterDriver::~D4NFilterDriver() = default;

Directory *D4NFilterDriver::get_dir()
{
  return backend ? std::visit([](auto& resources) -> Directory * {
    return &resources.kv_dir();
  }, *backend) : nullptr;
}

ObjectDirectory *D4NFilterDriver::get_obj_dir()
{
  return backend ? std::visit([](auto& resources) -> ObjectDirectory * {
    return &resources.objects;
  }, *backend) : nullptr;
}

BlockDirectory *D4NFilterDriver::get_block_dir()
{
  return backend ? std::visit([](auto& resources) -> BlockDirectory * {
    return &resources.blocks;
  }, *backend) : nullptr;
}

BucketDirectory *D4NFilterDriver::get_bucket_dir()
{
  return backend ? std::visit([](auto& resources) -> BucketDirectory * {
    return &resources.buckets;
  }, *backend) : nullptr;
}

Lease *D4NFilterDriver::get_lease()
{
  return backend ? std::visit([](auto& resources) -> Lease * {
    return &resources.lease;
  }, *backend) : nullptr;
}

TransactionResult D4NFilterDriver::retry_transaction(const DoutPrefixProvider *dpp, optional_yield y,
    const boost::compat::function_ref<int(Transaction&)> fn, const unsigned max_attempts)
{
  // Retain every resource used by an operation, including while it yields.
  const auto resources = backend;
  if (!resources) {
    return TransactionResult(errno_result {std::unexpected(-EINVAL)});
  }
  return std::visit([&](auto& active) {
    return active.execute(dpp, y, fn, max_attempts);
  }, *resources);
}

int D4NFilterDriver::execute_transaction(const DoutPrefixProvider *dpp, optional_yield y,
    const boost::compat::function_ref<int(Transaction&)> body, const unsigned max_attempts,
    const std::source_location whence)
{
  // Handle FoundationDB unknown_commit through the central D4N uncertainty policy.
  // Use retry_transaction() for caller-specific reconciliation with native completion facts:
  return handle_transaction_result(dpp, retry_transaction(dpp, y, body, max_attempts), whence);
}

int D4NFilterDriver::populate_listing_metadata(const DoutPrefixProvider *dpp,
    const std::string& bucket_id, std::vector<rgw_bucket_dir_entry>& entries, optional_yield y)
{
  if (entries.empty()) {
    return 0;
  }

  const auto resources = backend;
  if (!resources) {
    return -EINVAL;
  }

  return std::visit(overloaded{
    [](FDBBackend&) { return 0; },
    [&](RedisBackend& db) {
      return populate_from_heads(db.blocks, dpp, bucket_id, entries, y);
    }
  }, *resources);
}

bool D4NFilterDriver::uses_fdb() const noexcept
{
  return backend && std::holds_alternative<FDBBackend>(*backend);
}

bool D4NFilterDriver::uses_redis() const noexcept
{
  return backend && std::holds_alternative<RedisBackend>(*backend);
}

Pipeline *D4NFilterDriver::make_pipeline(std::optional<Pipeline>& pipeline)
{
  auto *redis = std::get_if<RedisBackend>(backend.get());

  if (!redis) {
    return nullptr;
  }
  // Preserve the existing primary-connection route, separate from the directory pool.
  pipeline.emplace(redis->conn, std::shared_ptr<RedisPool>{});
  pipeline->start();
  return &*pipeline;
}

int D4NFilterDriver::initialize(CephContext *cct, const DoutPrefixProvider *dpp)
{
  namespace net = boost::asio;
  using boost::redis::config;

  const auto directory_type = cct->_conf->rgw_d4n_directory_type;
  if ("redis" == directory_type) {
    const auto address = cct->_conf->rgw_d4n_l1_datacache_address;
    const auto separator = address.find(':');
    if (std::string::npos == separator || 0 == separator || address.size() == separator + 1 ||
        std::string::npos != address.find(':', separator + 1)) {
      rgw::d4n::detail::log_message(dpp, std::source_location::current(),
        "D4N Redis endpoint requires a host:port address");
      return -EDESTADDRREQ;
    }

    config cfg;
    cfg.addr.host = address.substr(0, separator);
    cfg.addr.port = address.substr(separator + 1);
    cfg.clientname = "D4N.Filter";

    //setting the connection pool size and other parameters
    uint64_t rgw_redis_connection_pool_size = cct->_conf->rgw_redis_connection_pool_size;
    std::shared_ptr<rgw::d4n::RedisPool>redis_pool = nullptr;
    if(rgw_redis_connection_pool_size>0){
      redis_pool = std::make_shared<rgw::d4n::RedisPool>(&io_context, cfg, rgw_redis_connection_pool_size);
      ldpp_dout(dpp, 10) << "redis connection pool created with " << rgw_redis_connection_pool_size << " connections "  << dendl;
    }

    backend = std::make_shared<Backend>(std::in_place_type<RedisBackend>,
        make_redis_connection(io_context), std::move(redis_pool));
    auto& redis = std::get<RedisBackend>(*backend);
#if BOOST_VERSION >= 108900
    redis.conn->async_run(cfg, net::consign(net::detached, redis.conn));
#else
    redis.conn->async_run(cfg, {}, net::consign(net::detached, redis.conn));
#endif
  }
  if ("fdb" == directory_type) {
    try
     {
      auto& runtime = cct->lookup_or_create_singleton_object<FDBRuntime>("d4n_fdb_runtime", false, cct);
      backend = std::make_shared<Backend>(std::in_place_type<FDBBackend>, runtime.create_database());
     }
    catch (...)
     {
      return rgw::d4n::detail::report_fdb_exception(dpp, std::current_exception());
     }
  }

  if (!backend) {
    rgw::d4n::detail::log_message(dpp, std::source_location::current(),
      "Unsupported D4N directory backend: {}", directory_type);
    return -EINVAL;
  }
  // Policy borrows the directories only after their stable owner has been installed.
  policyDriver = std::make_unique<PolicyDriver>(*get_dir(), *get_block_dir(), *get_obj_dir(),
      *get_bucket_dir(), get_lease(), cacheDriver.get(), "lfuda", this->y);
  if (auto ret = FilterDriver::initialize(cct, dpp); ret < 0) {
    ldpp_dout(dpp, 0) << "Failed to initialize filter driver: " << ret << dendl;
    return ret;
  }

  if (auto ret = cacheDriver->initialize(dpp); ret < 0) {
    ldpp_dout(dpp, 0) << "Failed to initialize cache driver: " << ret << dendl;
    return ret;
  }
  if (auto ret = policyDriver->get_cache_policy()->init(cct, dpp, io_context, this); ret < 0) {
    ldpp_dout(dpp, 0) << "Failed to initialize policy driver: " << ret << dendl;
    return ret;
  }
 
  if (dpp->get_cct()->_conf->rgw_d4n_async_remote_put) {
    int thread_pool_size = dpp->get_cct()->_conf->rgw_d4n_thread_pool_size;
    d4n_thread_pool = std::make_unique<boost::asio::thread_pool>(thread_pool_size);
    auto executor = get_d4n_executor();
    initialize_pool(dpp, executor, thread_pool_size);
  }

  return 0;
}

std::unique_ptr<User> D4NFilterDriver::get_user(const rgw_user &u)
{
  std::unique_ptr<User> user = next->get_user(u);

  return std::make_unique<D4NFilterUser>(std::move(user), this);
}

std::unique_ptr<Object> D4NFilterBucket::get_object(const rgw_obj_key& k)
{
  std::unique_ptr<Object> o = next->get_object(k);

  return std::make_unique<D4NFilterObject>(std::move(o), this, filter);
}

std::unique_ptr<Bucket> D4NFilterDriver::get_bucket(const RGWBucketInfo& i)
{
  return std::make_unique<D4NFilterBucket>(next->get_bucket(i), this);
}

int D4NFilterDriver::load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
				 std::unique_ptr<Bucket>* bucket, optional_yield y)
{
  std::unique_ptr<Bucket> nb;
  const int ret = next->load_bucket(dpp, b, &nb, y);
  *bucket = std::make_unique<D4NFilterBucket>(std::move(nb), this);
  return ret;
}

int D4NFilterBucket::create(const DoutPrefixProvider* dpp,
                            const CreateParams& params,
                            optional_yield y)
{
  return next->create(dpp, params, y);
}

std::expected<D4NFilterBucket::FetchContext, int>
D4NFilterBucket::fetch_objects_batch(const DoutPrefixProvider* dpp, const ListParams& params, const int batch_size,
                            const std::string& cursor_or_start, const bool is_first_batch,
                            std::optional<rgw::d4n::Transaction> txn, optional_yield y)
{
  auto bucketDir = this->filter->get_bucket_dir();
  // Only relevant on the very first batch: are we resuming mid-way
  // through a specific object's version list? If so, that object's key
  // itself must still be included in this fetch.
  bool marker_needs_inclusion =
      is_first_batch && params.list_versions && !params.marker.instance.empty();
  FetchContext fetch_ctx;
  const auto& marker = is_first_batch ? params.marker.name : cursor_or_start;

  if (auto ret = bucketDir->list_objects(
        dpp,
        y,
        this->get_bucket_id(),
        cursor_or_start, //backend specific start token (needed for Redis)
        params.prefix,
        marker,
        params.end_marker.name,
        batch_size,
        marker_needs_inclusion,
        fetch_ctx.objects,
        fetch_ctx.continuation_token,
        txn); ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " scan_objects failed: " << ret << dendl;
    return std::unexpected(ret);
  }
  for (const auto& obj : fetch_ctx.objects) {
    ldpp_dout(dpp, 20) << "obj.objName: " << obj.objName << dendl;
    ldpp_dout(dpp, 20) << "obj.bucketId: " << obj.bucketId << dendl;
    ldpp_dout(dpp, 20) << "obj.etag: " << obj.etag << dendl;
    ldpp_dout(dpp, 20) << "obj.size: " << obj.size << dendl;
    ldpp_dout(dpp, 20) << "obj.creationTime: " << obj.creationTime << dendl;
    ldpp_dout(dpp, 20) << "obj.deleteMarker: " << obj.deleteMarker << dendl;
  }

  return fetch_ctx;
}

int D4NFilterBucket::build_versioned_entries(const DoutPrefixProvider* dpp, const rgw::d4n::CacheObject& obj,
                              const ListParams& params, std::vector<rgw_bucket_dir_entry>& entries,
                              std::string& last_version, int& num_objs, bool& object_exhausted, int max,
                              std::optional<rgw::d4n::Transaction> txn, optional_yield y) {
  std::vector<rgw::d4n::CacheObjectVersion> versions;
  const auto objName = get_latest_head_block_name(obj.objName);
  if (params.list_versions) {
    uint64_t count = (max > num_objs) ? static_cast<uint64_t>(max - num_objs) : 0;
    if (count == 0) {
        return 0;   // nothing to add, page already at capacity
    }
    auto objDir = this->filter->get_obj_dir();
    std::string bucket_id = this->get_bucket_id();
    std::string start_version;
    if (params.marker.instance.empty() || params.marker.name != obj.objName) {
      start_version = "";
    } else {
      start_version = params.marker.instance;
    }

    std::string continuation_token;
    auto ret = objDir->list_versions(dpp, y, bucket_id, obj.objName, start_version, count, versions, continuation_token, txn);
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " list_versions failed: " << ret << dendl;
      return ret;
    }
    // Empty continuation_token == this object's version history is
    // fully drained; non-empty == more versions remain beyond this page.
    object_exhausted = continuation_token.empty();
    for (const auto& version : versions) {
      ldpp_dout(dpp, 20) << "version.objName: " << version.objName << dendl;
      ldpp_dout(dpp, 20) << "version.bucketId: " << version.bucketId << dendl;
      ldpp_dout(dpp, 20) << "version.version: " << version.version << dendl;
      ldpp_dout(dpp, 20) << "version.user_id: " << version.user_id << dendl;
      ldpp_dout(dpp, 20) << "version.display_name: " << version.display_name << dendl;
      ldpp_dout(dpp, 20) << "version.deleteMarker: " << version.deleteMarker << dendl;
    }
  }

  if (!versions.empty()) {
    for (size_t i = 0; i < versions.size(); i++) {
      rgw_bucket_dir_entry entry;
      entry.key.name = objName;
      entry.meta.storage_class = "CACHE";
      entry.meta.size = versions[i].size;
      entry.meta.accounted_size = versions[i].size;
      entry.meta.etag = versions[i].etag;
       if (!versions[i].creationTime.empty()) {
        try {
          auto ns = std::stoll(versions[i].creationTime);
          entry.meta.mtime = ceph::real_time(std::chrono::nanoseconds(ns));
        } catch (const std::exception& e) {
          ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Invalid time value: "
                            << versions[i].creationTime << dendl;
        }
      }
      const auto& version = versions[i].version;
      last_version = version;
      entry.flags |= rgw_bucket_dir_entry::FLAG_VER;
      if (versions[i].deleteMarker) {
        entry.flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
      }
      // A version marker resumes older entries, so none of them is current.
      if (i == 0 && (params.marker.name != obj.objName || params.marker.instance.empty())) {
        entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
      }
      entry.key.instance = version;
      entry.meta.owner = versions[i].user_id;
      entry.meta.owner_display_name = versions[i].display_name;
      entries.emplace_back(entry);
      num_objs++;  // each version counts separately toward max
      if (num_objs == max) {
        break;  // caller checks num_objs to decide truncation
      }
    }
  } else if (!params.list_versions) {
    // Single version (current object)
    if (!obj.deleteMarker) {
      rgw_bucket_dir_entry entry;
      entry.key.name = objName;
      entry.meta.storage_class = "CACHE";
      entry.meta.size = obj.size;
      entry.meta.accounted_size = obj.size;
      entry.meta.etag = obj.etag;

      if (!obj.creationTime.empty()) {
        try {
          auto ns = std::stoll(obj.creationTime);
          entry.meta.mtime = ceph::real_time(std::chrono::nanoseconds(ns));
        } catch (const std::exception& e) {
          ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Invalid time value: "
                            << obj.creationTime << dendl;
        }
      }
      entries.emplace_back(entry);
      num_objs++;
    }
  }

  return 0;
}

std::expected<Bucket::ListResults, int>
D4NFilterBucket::process_objects_batch(const DoutPrefixProvider* dpp,
                              const std::vector<rgw::d4n::CacheObject>& input_objects,
                              const ListParams& params,
                              const std::map<std::string, bool>& known_prefixes, const int max,
                              const bool is_truncated,
                              std::optional<rgw::d4n::Transaction> txn,
                              optional_yield y)
{
  ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " is_truncated: " << is_truncated << dendl;
  ListResults cache_results;
  std::string last_version;
  int num_objs = 0;
  for (size_t idx = 0; idx < input_objects.size(); ++idx) {
    const std::string& obj = input_objects[idx].objName;
    const rgw::d4n::CacheObject& cache_obj = input_objects[idx];
    //if the current batch being processed has more objects
    bool more_objs_in_cur_batch = (idx + 1 < input_objects.size());
    // 1. Marker filtering
    // Skipping/filtering is natively performed by FDB
    // But is needed for Redis zscan method
    if (!params.marker.name.empty() && obj <= params.marker.name) {
      if (obj != params.marker.name || !params.list_versions || params.marker.instance.empty()) {
          continue;
      }
    }

    // 2. Delimiter grouping -- consumes exactly 1 unit of budget, checked immediately
    if (!params.delim.empty()) {
      size_t pos = obj.find(params.delim, params.prefix.length());
      if (pos != std::string::npos) {
        if (std::string delim_str = obj.substr(0, pos + params.delim.size());
            params.marker.name < delim_str && !known_prefixes.contains(delim_str) &&
            cache_results.common_prefixes.try_emplace(delim_str, true).second) {
          num_objs++;
          if (num_objs == max) {
            cache_results.is_truncated = more_objs_in_cur_batch || is_truncated;
            if (cache_results.is_truncated) {
              cache_results.next_marker.name = delim_str;
            }
            ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.is_truncated: " << cache_results.is_truncated << dendl;
            ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.next_marker.name: " << cache_results.next_marker.name << dendl;
            return cache_results;   // stop immediately -- lex order preserved
          }
        }
        continue;  // grouped objects aren't individually expanded
      }
    }

    // 3. Not grouped -- expand versions (or single entry) against remaining budget
    bool object_exhausted = true; // all versions listed
    int ret = build_versioned_entries(dpp, cache_obj, params, cache_results.objs, last_version, num_objs, object_exhausted, max, txn, y);
    if (ret < 0) {
      return std::unexpected(ret);
    }

    if (num_objs == max) {
      //more versions still remaining
      if (!object_exhausted || more_objs_in_cur_batch || is_truncated) {
        cache_results.is_truncated = true;
        cache_results.next_marker.name = cache_results.objs.empty() ? obj : cache_results.objs.back().key.name;
        if (params.list_versions && !last_version.empty()) {
          cache_results.next_marker.instance = last_version;
        }
      }
      return cache_results;   // stop immediately -- next object (if any) not touched
    }
  }
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.is_truncated: " << cache_results.is_truncated << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.next_marker.name: " << cache_results.next_marker.name << dendl;
  return cache_results;
}

void D4NFilterBucket::merge_results(const DoutPrefixProvider* dpp, const ListParams& params,
                                    ListResults& cache_results, ListResults& store_results,
                                    int max, ListResults& results)
{
  if (cache_results.objs.empty() && cache_results.common_prefixes.empty()) {
    results = std::move(store_results);
    return;
  }
  if (store_results.objs.empty() && store_results.common_prefixes.empty()) {
    results = std::move(cache_results);
    return;
  }

  // Union of common prefixes from both sources, computed explicitly here
  std::map<std::string, bool> all_prefixes = store_results.common_prefixes;
  for (auto& kv : cache_results.common_prefixes) {
      all_prefixes.emplace(kv.first, kv.second);
  }

  std::vector<rgw_bucket_dir_entry> merged;
  std::map<std::string, bool> out_prefixes;
  merged.reserve(max);

  size_t i = 0, j = 0;
  auto p_it = all_prefixes.begin();
  int count = 0;

  while (count < max &&
          (i < cache_results.objs.size() || j < store_results.objs.size() || p_it != all_prefixes.end())) {
    bool has_c = i < cache_results.objs.size();
    bool has_s = j < store_results.objs.size();
    bool has_p = p_it != all_prefixes.end();

    std::optional<std::string> smallest;
    if (has_c) smallest = cache_results.objs[i].key.name;
    if (has_s && (!smallest || store_results.objs[j].key.name < *smallest))
        smallest = store_results.objs[j].key.name;
    if (has_p && (!smallest || p_it->first < *smallest))
        smallest = p_it->first;

    bool take_p = has_p && p_it->first == *smallest;
    bool take_c = !take_p && has_c && cache_results.objs[i].key.name == *smallest;
    bool take_s = !take_p && has_s && store_results.objs[j].key.name == *smallest;

    if (take_p) {
      out_prefixes.emplace(p_it->first, p_it->second);
      ++p_it;
    } else if (take_c && take_s) {
      // Both streams currently point at the same object name. Rather than
      // resolving just this one pair, walk the FULL run of entries sharing
      // this name in both streams -- necessary when list_versions is set
      // and only some versions of this key are cached(e.g. cache has 1 cached
      // version, store has all 3).
      const std::string name = *smallest;
      while (count < max &&
        i < cache_results.objs.size() && j < store_results.objs.size() &&
        cache_results.objs[i].key.name == name &&
        store_results.objs[j].key.name == name) {
        const auto& c_inst = cache_results.objs[i].key.instance;
        const auto& s_inst = store_results.objs[j].key.instance;
        if (!params.list_versions || c_inst == s_inst) {
          // Same exact version (or non-versioned listing)
          merged.push_back(cache_results.objs[i]);
          i++; j++;
        } else {
          // Differing versions of the same key present in both streams.
          // Both streams are newest-first for a given key, so emit
          // cache's copy here and let store's remaining run for this name
          // (if any) be picked up by the plain "remaining" loop below,
          // once i moves past this name or the outer loop exits.
          merged.push_back(cache_results.objs[i]);
          i++;
        }
        count++;
      }
      // Any leftover same-name entries still in EXACTLY ONE of the two
      // streams (this can happen when list_versions is set and the two
      // sources have different numbers of versions for this key) are
      // picked up on the next outer-loop iteration
      continue;
    } else if (take_c) {
      merged.push_back(cache_results.objs[i]);
      i++;
    } else if (take_s) {
      merged.push_back(store_results.objs[j]);
      j++;
    }
    count++;
  }

  results.objs = std::move(merged);
  results.common_prefixes = std::move(out_prefixes);

  //Leftover: items were already fetched into cache_results.objs,
  //store_results.objs, all_prefixes but didn't fit within max.

  //Cache/store truncation: everything fetched was fully consumed, but
  //the cache backend fetch/ store backend fetch indicates more data exist

  bool leftover = (i < cache_results.objs.size()) ||
                    (j < store_results.objs.size()) ||
                    (p_it != all_prefixes.end());
  if (leftover) {
    results.is_truncated = true;
    if (!results.objs.empty() && !results.common_prefixes.empty()) {
      const std::string& last_obj = results.objs.back().key.name;
      const std::string& last_pfx = results.common_prefixes.rbegin()->first;
      results.next_marker = (last_pfx > last_obj)
          ? rgw_obj_key(last_pfx) : results.objs.back().key;
    } else if (!results.common_prefixes.empty()) {
      results.next_marker = rgw_obj_key(results.common_prefixes.rbegin()->first);
    } else if (!results.objs.empty()) {
      results.next_marker = results.objs.back().key;
    }
  } else if (cache_results.is_truncated || store_results.is_truncated) {
      results.is_truncated = true;
    if (cache_results.is_truncated && store_results.is_truncated) {
      results.next_marker = (cache_results.next_marker <= store_results.next_marker)
          ? std::move(cache_results.next_marker) : std::move(store_results.next_marker);
    } else if (store_results.is_truncated) {
      results.next_marker = std::move(store_results.next_marker);
    } else {
      results.next_marker = std::move(cache_results.next_marker);
    }
  }
 
}

std::expected<D4NFilterBucket::ListingBatch, int>
D4NFilterBucket::read_listing_batch(const DoutPrefixProvider *dpp, const ListParams& params,
    const int max, const std::string& cursor_or_start, const bool is_first_batch,
    const ListResults& committed, optional_yield y)
{
  // Directory pages retain their full scan budget; the S3 budget counts versions and prefixes.
  const int remaining = max - static_cast<int>(committed.objs.size() + committed.common_prefixes.size());
  ListingBatch batch;
  const int ret = filter->execute_transaction(dpp, y,
      [this, dpp, &params, max, &cursor_or_start, is_first_batch, &committed, remaining, y,
       &batch](rgw::d4n::Transaction& txn) -> int {
        auto fetched = fetch_objects_batch(dpp, params, max, cursor_or_start,
                                           is_first_batch, txn, y);
        if (!fetched) {
          return fetched.error();
        }

        auto processed = process_objects_batch(dpp, fetched->objects, params,
            committed.common_prefixes, remaining, !fetched->continuation_token.empty(), txn, y);
        if (!processed) {
          return processed.error();
        }
        if (const int ret = filter->populate_listing_metadata(dpp, get_bucket_id(), processed->objs, y);
            0 > ret) {
          return ret;
        }

        batch = ListingBatch {
          .results = std::move(*processed),
          .continuation_token = std::move(fetched->continuation_token)
        };
        return 0;
      });

  // Handle FoundationDB unknown_commit: publish only after confirmed completion.
  // A failed final attempt must not expose earlier working data:
  if (0 > ret) {
    return std::unexpected(ret);
  }
  return batch;
}

int D4NFilterBucket::list(const DoutPrefixProvider* dpp, ListParams& params, int max,
                          ListResults& results, optional_yield y)
{
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.marker.name: " << params.marker.name << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.marker.instance: " << params.marker.instance << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.end_marker.key: " << params.end_marker.name << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " max: " << max << dendl;

  if (max == 0) {
    results = {};
    return 0;
  }

  ListResults cache_results;
  ListResults store_results;
  if (g_conf()->d4n_writecache_enabled) {
    std::string cursor_or_start;
    bool is_first_batch = true;

    while (std::ssize(cache_results.objs) + std::ssize(cache_results.common_prefixes) < max) {
      auto result = read_listing_batch(dpp, params, max, cursor_or_start,
                                       is_first_batch, cache_results, y);
      if (!result) {
        return result.error();
      }

      auto& batch = *result;
      ceph::util::append_range(cache_results.objs, std::views::as_rvalue(batch.results.objs));
      cache_results.common_prefixes.merge(batch.results.common_prefixes);
      cache_results.is_truncated = batch.results.is_truncated;
      cache_results.next_marker = std::move(batch.results.next_marker);
      cursor_or_start = std::move(batch.continuation_token);
      is_first_batch = false;

      // Empty Redis scan pages can still carry a continuation token.
      if (cursor_or_start.empty()) {
        break;
      }
    }
  }

  if (cache_request) {
    params.marker = cache_results.next_marker;
    results = std::move(cache_results);
    return 0;
  }

  // 4. Call list method of backend store.
  auto request_marker = params.marker;
  int ret = next->list(dpp, params, max, store_results, y);
  params.marker = std::move(request_marker);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__
                      << " store list failed: " << ret << dendl;
    return ret;
  }

  // 5. Merge cache and store results.
  ListResults merged;
  merge_results(dpp, params, cache_results, store_results, max, merged);
  params.marker = merged.next_marker;
  results = std::move(merged);

  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.is_truncated: " << results.is_truncated << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.next_marker.name: " << results.next_marker.name << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " cache_results.next_marker.instance: " << results.next_marker.instance << dendl;

  return 0;
}


constexpr int OBJECT_LIST_VAL = 1000;
constexpr int PIPELINE_MAX = 10000;
int D4NFilterBucket::remove(const DoutPrefixProvider* dpp,
			    bool delete_children,
			    optional_yield y)
{
  ListParams params;
  params.list_versions = true;
  ListResults results;
  int ret;

  return_blocks = true; 
  auto blockDir = this->filter->get_block_dir();
  auto objDir = this->filter->get_obj_dir();
  std::vector<rgw::d4n::CacheBlock> blocks; 
  std::vector<rgw::d4n::CacheObj> objects; 

  do {
    results.objs.clear();

    ret = list(dpp, params, OBJECT_LIST_VAL, results, y);
    if (ret < 0) {
      return ret;
    }

    if (!results.objs.empty() && !delete_children) {
      ldpp_dout(dpp, 10) << "ERROR: could not remove non-empty bucket " << this->get_name() << dendl;
      return -ENOTEMPTY;
    }

    

    for (const auto& obj : results.objs) { 
      if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) {
	for (auto& block : blocks) {
          if ((ret = blockDir->del(dpp, y, &block, std::nullopt)) < 0) {
            ldpp_dout(dpp, 10)
              << "D4NFilterBucket::" << __func__
              << "(): Failed to delete cached object in block directory, ret="
              << ret << dendl;
            return ret;
          }
        }
        blocks.clear();
      }

      // Handle head objects
      std::unique_ptr<rgw::sal::Object> c_obj = this->get_object(obj.key);
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): handling object=" << obj.key << dendl;

      rgw::d4n::CacheObj object = rgw::d4n::CacheObj{
        .objName = c_obj->get_name(),
        .bucketName = this->get_bucket_id(),
      };

      rgw::d4n::CacheBlock block = rgw::d4n::CacheBlock{
        .cacheObj = object,
        .blockID = 0,
        .size = 0,
      };
      block.cacheObj.objName = get_latest_head_block_name(c_obj->get_name());
      
      blocks.push_back(block);
      objects.push_back(object);

      std::string oid_version;
      if (c_obj->have_instance()) {
        oid_version = c_obj->get_instance();
      } else {
        oid_version = "null";
      }
      off_t lst = obj.meta.size;
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Obj size=" << lst << dendl;
      block.cacheObj.objName = get_versioned_head_block_name(oid_version, c_obj->get_name());
      auto it = dir_blocks.find(block.cacheObj.objName);
      if (it != dir_blocks.end() && it->second.cacheObj.dirty) {
	    if (!this->filter->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, get_cache_block_prefix(c_obj.get(), it->second.version))) {
	      ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to invalidate obj=" << c_obj->get_name() << " in cache" << dendl;
	      return -EINVAL;
	    }
      /* For clean objects in the cache, inline deletes are avoided in favor of lazy deletes that occur through
       * later eviction calls. */
      } else {
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Listing retrieved from backend for object " << c_obj->get_name() << dendl;
      }

      // Handle versioned head objects
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): versioned oid: " << block.cacheObj.objName << dendl;
      blocks.push_back(block);

      // Handle data blocks
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Object size=" << lst << dendl;
      off_t fst = 0;
      do {
        /* The addition of data blocks to the blocks structure may push its size over PIPELINE_MAX, so
	     * pipelined calls must also made during this loop. */
	if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) { 
	  for (auto& block : blocks) {
            if ((ret = blockDir->del(dpp, y, &block, std::nullopt)) < 0) {
              ldpp_dout(dpp, 10)
                << "D4NFilterBucket::" << __func__
                << "(): Failed to delete cached object in block directory, ret="
                << ret << dendl;
              return ret;
            }
          }
          blocks.clear();
	}

        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): handling object=" << obj.key << dendl;
        rgw::d4n::CacheBlock data_block;
        if (fst >= lst) {
          break;
        }
        off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
        off_t cur_len = cur_size - fst;
        data_block.cacheObj.bucketName = this->get_bucket_id();
        data_block.cacheObj.objName = c_obj->get_name();
        data_block.version = (it != dir_blocks.end()) ? it->second.version : oid_version;
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): data_block=" << data_block.cacheObj.objName << dendl;
        data_block.size = cur_len;
        data_block.blockID = fst;

        fst += cur_len;
        blocks.push_back(data_block);

      } while (fst < lst); // end - do
    }

    /* Use pipelining for batches of ~10k commands since that is the max suggested
     * in redis docs */
    if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) { 
      for (auto& block : blocks) {
        if ((ret = blockDir->del(dpp, y, &block, std::nullopt)) < 0) {
          ldpp_dout(dpp, 10)
            << "D4NFilterBucket::" << __func__
            << "(): Failed to delete cached object in block directory, ret="
            << ret << dendl;
          return ret;
        }
      }
      blocks.clear();
    }
    if ((PIPELINE_MAX - objects.size()) <= OBJECT_LIST_VAL) {
      for (auto& object : objects) {
        if ((ret = objDir->del(dpp, y, &object, std::nullopt)) < 0) {
          ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
          return ret;
        }
      }
      objects.clear();
    }
  } while (results.is_truncated);

  // One more delete to clean up remaining blocks if present
  if (blocks.size()) {
    for (auto& block : blocks) {
      if ((ret = blockDir->del(dpp, y, &block, std::nullopt)) < 0) {
        ldpp_dout(dpp, 10)
          << "D4NFilterBucket::" << __func__
          << "(): Failed to delete cached object in block directory, ret="
          << ret << dendl;
        return ret;
      }
    }
  }
  if (objects.size()) {
    for (auto& object : objects) {
      if ((ret = objDir->del(dpp, y, &object, std::nullopt)) < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
        return ret;
      }
    }
  }
  if ((ret = this->filter->get_bucket_dir()->del(dpp, y, this->get_bucket_id(), std::nullopt)) < 0 && (ret != -ENOENT)) {
    ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): calling next->remove" << dendl;
  return next->remove(dpp, delete_children, y);
}

int D4NFilterBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y)
{
  // if the bucket exists in the bucket directory, then there are objects in the local cache
  int ret;
  if ((ret = this->filter->get_bucket_dir()->exist_key(dpp, y, this->get_bucket_id(), std::nullopt)) < 0) {
    ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to retrieve bucket in bucket directory, ret=" << ret << dendl;
    return ret;
  } if (ret == 0) {
    ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): calling next->check_empty" << dendl;
    return next->check_empty(dpp, y);
  } else {
    return -ENOTEMPTY;
  }
}

std::unique_ptr<MultipartUpload> D4NFilterBucket::get_multipart_upload(
				  const std::string& oid,
				  std::optional<std::string> upload_id,
				  ACLOwner owner, ceph::real_time mtime)
{
  std::unique_ptr<MultipartUpload> nmu =
    next->get_multipart_upload(oid, upload_id, owner, mtime);

  return std::make_unique<D4NFilterMultipartUpload>(std::move(nmu), this, this->filter);
}

int D4NFilterObject::copy_object(const ACLOwner& owner,
                              const rgw_user& remote_user,
                              req_info* info,
                              const rgw_zone_id& source_zone,
                              rgw::sal::Object* dest_object,
                              rgw::sal::Bucket* dest_bucket,
                              rgw::sal::Bucket* src_bucket,
                              const rgw_placement_rule& dest_placement,
                              ceph::real_time* src_mtime,
                              ceph::real_time* mtime,
                              const ceph::real_time* mod_ptr,
                              const ceph::real_time* unmod_ptr,
                              bool high_precision_time,
                              const char* if_match,
                              const char* if_nomatch,
                              const char* dest_if_match,
                              const char* dest_if_nomatch,
                              AttrsMod attrs_mod,
                              bool copy_if_newer,
                              Attrs& attrs,
                              RGWObjCategory category,
                              uint64_t olh_epoch,
                              boost::optional<ceph::real_time> delete_at,
                              std::string* version_id,
                              std::string* tag,
                              std::string* etag,
                              void (*progress_cb)(off_t, void *),
                              void* progress_data,
                              rgw::sal::DataProcessorFactory* dp_factory,
                              const DoutPrefixProvider* dpp,
                              optional_yield y)
{
  bool write_to_cache = g_conf()->d4n_writecache_enabled;
  // XXX: destination conditionals are not checked against the write cache yet
  if (write_to_cache && (dest_if_match || dest_if_nomatch)) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): destination If-Match/If-None-Match not supported with write cache enabled" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }
  bool dirty{false};
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(this->get_read_op());
  read_op->params.mod_ptr = mod_ptr;
  read_op->params.unmod_ptr = unmod_ptr;
  read_op->params.high_precision_time = high_precision_time;
  read_op->params.if_match = if_match;
  read_op->params.if_nomatch = if_nomatch;
  if (auto ret = read_op->prepare(y, dpp); ret < 0) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): prepare method failed with ret: " << ret << dendl;
    if (ret == -ERR_NOT_MODIFIED) {
      ret = -ERR_PRECONDITION_FAILED;
    }
    return ret;
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): is_multipart: " << is_multipart() << dendl;
  //for multipart objects or for read only cache, write to backend store
  if (is_multipart() || !write_to_cache) {
    write_to_cache = false;
    auto ret = next->copy_object(owner, remote_user, info, source_zone,
                           nextObject(dest_object),
                           nextBucket(dest_bucket),
                           nextBucket(src_bucket),
                           dest_placement, src_mtime, mtime,
                           mod_ptr, unmod_ptr, high_precision_time, if_match,
                           if_nomatch, dest_if_match, dest_if_nomatch,
                           attrs_mod, copy_if_newer, attrs,
                           category, olh_epoch, delete_at, version_id, tag,
                           etag, progress_cb, progress_data, dp_factory, dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): next->copy_object failed with ret: " << ret << dendl;
      return ret;
    }
  } else if (dp_factory && dp_factory->need_crypt()) {
    // the write cache copies the bytes as they are, so it cannot decrypt or encrypt them
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__
        << "(): the write cache cannot decrypt or encrypt object data" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }

  D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(dest_object);

  rgw::sal::Attrs baseAttrs;
  //ATTRSMOD_NONE - the attributes of the source object will be copied without modifications, attrs parameter is ignored
  if (attrs_mod == rgw::sal::ATTRSMOD_NONE) {
    baseAttrs = this->get_attrs();
    baseAttrs.erase(RGW_CACHE_ATTR_VERSION_ID); //delete source version id
    if (version_id) {
      bufferlist bl_val;
      bl_val.append(*version_id);
      baseAttrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(bl_val); //populate destination version id
    }
    auto titer = attrs.find(RGW_ATTR_TAGS);
    if (titer != attrs.end()) {
      baseAttrs[RGW_ATTR_TAGS] = titer->second;
    }
  }

  //ATTRSMOD_MERGE - any conflicting meta keys on the source object's attributes are overwritten by values contained in attrs parameter.
  if (attrs_mod == rgw::sal::ATTRSMOD_MERGE) { /* Merge */
    rgw::sal::Attrs::iterator iter;

    for (const auto& pair : attrs) {
      iter = baseAttrs.find(pair.first);

      if (iter != baseAttrs.end()) {
        iter->second = pair.second;
      } else {
        baseAttrs.insert({pair.first, pair.second});
      }
    }
  } else if (attrs_mod == rgw::sal::ATTRSMOD_REPLACE) { /* Replace */
    //ATTRSMOD_REPLACE - new object will have the attributes provided by attrs parameter, source object attributes are not copied;
    baseAttrs.insert(attrs.begin(), attrs.end());
  }


  ceph::real_time creationTime;
  std::string dest_version;
  std::string src_etag; // write-back copy: the copy's ETag is the source's

  /* As in ~D4NFilterWriter(): if a write-back copy fails after destination blocks may have been
     written, register the destination with cleaning. Without a committed "_:<dest_version>_<name>"
     HEAD, do_writeback() cancels and do_delete() removes its data blocks and data block entries; if
     an uncertain HEAD transaction did commit, the copy is written back. The backend copy writes no
     destination blocks, so it is never registered. */
  bool head_committed = true;
  auto register_uncommitted = make_scope_guard([&] {
    if (head_committed) {
      return;
    }
    const std::string dest_key = get_cache_block_prefix(dest_object, dest_version);
    ldpp_dout(dpp, 10) << "D4NFilterObject::copy_object(): copy not committed; registering " << dest_key
                       << " with cleaning to remove its data blocks" << dendl;
    driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, dest_key, dest_version, false,
        this->get_size(), creationTime, dest_object->get_bucket()->get_owner(), src_etag,
        dest_object->get_bucket()->get_name(), dest_object->get_bucket()->get_bucket_id(), dest_object->get_key(),
        rgw::d4n::RefCount::NOOP, y);
  });

  /* dest_object/dest_bucket mark the reads of this object as the source of a write-back copy (the read
     path writes and replicates the destination blocks). They are set only for that copy, and cleared
     on return so that no later read of this object writes destination blocks. */
  auto clear_copy_dest = make_scope_guard([this] {
    this->dest_object = nullptr;
    this->dest_bucket = nullptr;
  });

  if (write_to_cache) {
    dirty = true;
    /* As in D4NFilterWriter::prepare(): with versioning suspended the copy is the "null" instance,
       but, like a non-versioned copy, gets its own random D4N version, so that it never shares
       block keys or a cleaning entry with the null version it replaces. */
    if (!dest_object->have_instance()) {
      if (dest_object->get_bucket()->versioned() && !dest_object->get_bucket()->versioning_enabled()) { //if versioning is suspended
        dest_object->set_instance("null");
      }
      char buf[OBJ_INSTANCE_LEN + 1];
      gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf, OBJ_INSTANCE_LEN);
      dest_version = buf; //version for non-versioned objects, using gen_rand_alphanumeric_no_underscore for the time being
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): generating version: " << dest_version << dendl;
    } else {
      dest_version = dest_object->get_instance();
    }
    d4n_dest_object->set_object_version(dest_version);

    /* mtime is set before the destination blocks are written, so that a failed copy is registered
       with cleaning under it. */
    ceph::real_time dest_mtime;
    if (mtime) {
      if (real_clock::is_zero(*mtime)) {
        *mtime = real_clock::now();
      }
      dest_mtime = *mtime;
    } else {
      dest_mtime = real_clock::now();
    }
    creationTime = dest_mtime;

    /* Read before the destination blocks are written, so that a failed copy is registered with
       cleaning with its ETag. */
    if (auto it = this->get_attrs().find(RGW_ATTR_ETAG); it != this->get_attrs().end()) {
      src_etag = it->second.to_str();
      while (!src_etag.empty() && src_etag.back() == '\0') {
        src_etag.pop_back();
      }
    }

    this->dest_object = dest_object;
    this->dest_bucket = dest_bucket;
    head_committed = false;
    if (auto ret = read_op->iterate(dpp, 0, (this->get_size() - 1), nullptr, y); ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): iterate method failed with ret: " << ret << dendl;
      return ret;
    }

    dest_object->set_mtime(dest_mtime);
    dest_object->set_obj_size(this->get_size());
    dest_object->set_accounted_size(this->get_accounted_size());
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " size is: " << dest_object->get_size() << dendl;
    d4n_dest_object->set_attrs_from_obj_state(dpp, y, baseAttrs, dirty);

    /* Data block entries first, in their own transaction; the HEAD transaction below is the commit
       point. The order matters: a committed HEAD must never point to missing entries. */
    if (auto ret = d4n_dest_object->set_data_block_dir_entries(dpp, y, dest_version, dirty); ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): set_data_block_dir_entries failed with ret: " << ret << dendl;
      return ret;
    }
  } else {
    d4n_dest_object->set_load_obj_from_store(true);
    dest_object->load_obj_state(dpp, y);
    baseAttrs = dest_object->get_attrs();
    d4n_dest_object->set_attrs_from_obj_state(dpp, y, baseAttrs, dirty);
    d4n_dest_object->calculate_version(dpp, y, dest_version, baseAttrs);
    if (dest_version.empty()) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }
  }
  bufferlist multipart_val;
  multipart_val.append(std::to_string(this->is_multipart()));
  baseAttrs[RGW_CACHE_ATTR_MULTIPART] = std::move(multipart_val);
  if (write_to_cache) {
    /* The object exists only in the cache. As in RGWRados::copy_obj(), the copy has the source's
       ETag (the data is the same), and it is returned to the caller through etag. The ACL comes
       from the copy request. */
    const auto& src_attrs = this->get_attrs();
    if (auto it = src_attrs.find(RGW_ATTR_ETAG); it != src_attrs.end()) {
      baseAttrs[RGW_ATTR_ETAG] = it->second;
      if (etag) {
        *etag = src_etag;
      }
    } else {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): source " << this->get_name() << " has no ETag" << dendl;
    }
    baseAttrs[RGW_ATTR_ACL] = std::move(attrs[RGW_ATTR_ACL]);
  }

  bufferlist bl_data;
  dest_version = d4n_dest_object->get_object_version();

  std::string key = get_cache_block_prefix(dest_object, dest_version);
  d4n_dest_object->set_object_version(dest_version);

  /* The commit point of the copy, as of a PUT (commit_head_block_dir_entry()): the versioned latest
     version rule, and the "null" version the copy replaces, which is tombstoned if dirty so that its
     write-back cannot overwrite the copy in the backend. The current state is read with the backend
     copy too: with write-back enabled a multipart source is copied by the backend and may replace a
     dirty version. An uncertain commit that could not be confirmed returns -EIO; a write-back copy
     is then registered with cleaning on return, which writes it back if it landed and removes its
     blocks if not. */
  std::string old_version;
  if (const int ret = d4n_dest_object->commit_head_block_dir_entry(dpp, y, baseAttrs, dirty, true, nullptr, nullptr,
                                                                   "D4NFilterObject::copy_object", old_version); ret < 0) {
    return ret;
  }
  head_committed = true; // registered for write-back below

  baseAttrs.erase(RGW_CACHE_ATTR_MTIME);
  baseAttrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
  baseAttrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
  baseAttrs.erase(RGW_CACHE_ATTR_EPOCH);
  baseAttrs.erase(RGW_CACHE_ATTR_MULTIPART);
  baseAttrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
  baseAttrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
  baseAttrs.erase(RGW_CACHE_ATTR_BUCKET_TENANT);
  baseAttrs.erase(RGW_CACHE_ATTR_DIRTY);

  if (dirty) {
    driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, dest_version, false, this->get_size(), creationTime, dest_object->get_bucket()->get_owner(), src_etag, dest_object->get_bucket()->get_name(), dest_object->get_bucket()->get_bucket_id(), dest_object->get_key(), rgw::d4n::RefCount::NOOP, y);
  }

  /* As in D4NFilterWriter::complete(): drop this RGW's cleaning entry of the replaced version (its
     HEAD was tombstoned if it was dirty, so cleaning on any other RGW drops it too). */
  if (!old_version.empty()) {
    d4n_dest_object->set_old_version(old_version);
    const std::string prev_oid_in_cache = get_cache_block_prefix(dest_object, old_version);
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): replaced version " << old_version
                       << ", prev_oid_in_cache=" << prev_oid_in_cache << dendl;
    driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, prev_oid_in_cache);
  }

  /* Replicate a write-back copy, as D4NFilterWriter::complete() does for a PUT: the head put makes the
     remote RGW register the version with its own cleaning and drop the version it replaced. */
  if (dirty) {
    if (int r = replicate_copy_head(dpp, y, this->get_size(), old_version); r < 0) {
      return r;
    }
  }

  return 0;
}

int D4NFilterObject::load_obj_state(const DoutPrefixProvider *dpp, optional_yield y,
                             bool follow_olh)
{
  if (load_from_store) {
    if (cache_request) {
      return -ENOENT;
    }
    const int ret = next->load_obj_state(dpp, y, follow_olh);
    delete_marker = next->is_delete_marker();
    return ret;
  }
  if (attrs_read_from_cache) {
    return 0;
  }

  auto result = lookup_cached_head(dpp, y);
  if (!result) {
    return result.error();
  }
  if (auto& head = *result; head) {
    return load_cached_head(dpp, std::move(*head));
  }

  /* A remote request without a versionId cannot be answered by the backend: it would load the current
     object, not the version the request is about. */
  if (cache_request || (is_remote_cache_request() && !have_instance())) {
    return -ENOENT;
  }
  const int ret = next->load_obj_state(dpp, y, follow_olh);
  delete_marker = next->is_delete_marker();
  return ret;
}


rgw::d4n::TransactionResult D4NFilterObject::retry_attribute_transaction(
    const DoutPrefixProvider *dpp, optional_yield y,
    const boost::compat::function_ref<int(rgw::d4n::Transaction&)> fn)
{
  auto requested_version = version;
  const bool requested_exists = exists_in_cache;
  bool confirmed = false;
  auto restore = make_scope_guard([this, &requested_version, requested_exists, &confirmed]() noexcept {
    if (!confirmed) {
      // Restore without allocation, including after an allocation failure in an attempt.
      version.swap(requested_version);
      exists_in_cache = requested_exists;
    }
  });
  auto result = driver->retry_transaction(dpp, y,
      [this, &requested_version, requested_exists, fn](rgw::d4n::Transaction& txn) {
        version = requested_version;
        exists_in_cache = requested_exists;
        return fn(txn);
      });
  confirmed = static_cast<bool>(result);

  return result;
}

int D4NFilterObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                                   Attrs* delattrs, optional_yield y, uint32_t flags)
{
  /* The backend sets the attrs of the object as addressed: in a versioned bucket without a versionId,
     the plain name (olh) object, not the current version. */
  return update_obj_attrs(dpp, y, "set_obj_attrs", false /* resolve_current_version */,
      [setattrs, delattrs](rgw::sal::Attrs& cached) {
        bool changed = false;
        // Deleted first, so that an attr both set and deleted ends up set (setattrs wins, as before).
        if (delattrs) {
          for (const auto& attr : *delattrs) {
            changed |= cached.erase(attr.first) > 0;
          }
        }
        if (setattrs) {
          for (const auto& attr : *setattrs) {
            cached[attr.first] = attr.second;
            changed = true;
          }
        }
        return changed;
      },
      [this, dpp, setattrs, delattrs, y, flags]() {
        return next->set_obj_attrs(dpp, setattrs, delattrs, y, flags);
      });
}

int D4NFilterObject::load_cached_head(const DoutPrefixProvider *dpp, rgw::d4n::CacheBlock&& head)
{
  // A cached deletion is authoritative; it must not acquire a read lease or fall back.
  if (head.invalid && !is_remote_cache_request()) {
    exists_in_cache = false;
    return -ENOENT;
  }
  delete_marker = head.deleteMarker;
  if (head.deleteMarker) {
    int64_t nanoseconds = 0;
    const auto& timestamp = head.cacheObj.creationTime;
    if (const auto [end, error] = std::from_chars(timestamp.data(), timestamp.data() + timestamp.size(),
                                                    nanoseconds);
        std::errc{} != error || timestamp.data() + timestamp.size() != end) {
      rgw::d4n::detail::log_message(dpp, std::source_location::current(),
        "invalid cached delete-marker creation time: {}", timestamp);
      return -EIO;
    }
    auto mtime = ceph::real_time(ceph::timespan(nanoseconds));
    set_mtime(mtime);
    if (!is_remote_cache_request() || version.empty()) {
      set_object_version(head.version);
    }
    exists_in_cache = true;
    return -ENOENT;
  }

  // The HEAD is dirty: its version may not be in the backend yet (see D4NFilterReadOp::iterate()).
  head_dirty = head.cacheObj.dirty;

  // Acquire a GET lease for dirty cached data when none is held locally:
  if (head.cacheObj.dirty && !is_remote_cache_request() && !read_lease) {
    if (auto *lease = driver->get_lease()) {
      const auto uuid = gen_rand_alphanumeric_plain(dpp->get_cct(), 16);
      held_lease pending {
        get_lease_resource_key(get_bucket()->get_bucket_id(), get_name(), head.version, "GET", uuid),
        dpp->get_cct()->_conf->rgw_d4n_local_rgw_address,
        uuid
      };
      if (const int ret = lease->acquire(dpp, pending.resource, pending.holder, pending.token,
                                       D4N_LEASE_TTL_NANOSECONDS); 0 > ret) {
        rgw::d4n::detail::log_message(dpp, std::source_location::current(),
          "failed to acquire GET lease: ret={} resource={}", ret, pending.resource);
        return ret;
      }
      read_lease.emplace(std::move(pending));
    }
  }

  // A remote request's explicit D4N version also governs reads after latest-head fallback.
  if (!is_remote_cache_request() || version.empty()) {
    set_object_version(head.version);
  }
  exists_in_cache = true;

  auto attrs = std::move(head.cacheObj.attrs);
  for (const auto& [name, value] : attrs) {
    if (value.length() == 0) {
      continue;
    }
    if (name == RGW_CACHE_ATTR_MTIME) {
      auto mtime = ceph::real_time(ceph::timespan(std::stoll(value.to_str())));
      set_mtime(mtime);
      continue;
    }
    if (name == RGW_CACHE_ATTR_OBJECT_SIZE) {
      set_obj_size(std::stoull(value.to_str()));
      continue;
    }
    if (name == RGW_CACHE_ATTR_ACCOUNTED_SIZE) {
      set_accounted_size(std::stoull(value.to_str()));
      continue;
    }
    if (name == RGW_CACHE_ATTR_EPOCH) {
      set_epoch(std::stoull(value.to_str()));
      continue;
    }
    if (name == RGW_CACHE_ATTR_SOURC_ZONE) {
      set_short_zone_id(static_cast<uint32_t>(std::stoul(value.to_str())));
      continue;
    }
    if (name == RGW_CACHE_ATTR_MULTIPART) {
      multipart = value.to_str() == "1";
    }
  }

  attrs.erase(RGW_CACHE_ATTR_MTIME);
  attrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
  attrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
  attrs.erase(RGW_CACHE_ATTR_EPOCH);
  attrs.erase(RGW_CACHE_ATTR_MULTIPART);
  attrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
  attrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
  attrs.erase(RGW_CACHE_ATTR_BUCKET_TENANT);
  if (const int ret = set_attrs(std::move(attrs)); ret < 0) {
    rgw::d4n::detail::log_message(dpp, std::source_location::current(), "set_attrs failed: {}", ret);
    return ret;
  }
  attrs_read_from_cache = true;
  return 0;
}

void D4NFilterObject::resolve_cached_instance()
{
  // Keep load_obj_state identity-preserving; readers resolve even after a memoized state load.
  const auto& attrs = get_attrs();
  if (const auto it = attrs.find(RGW_CACHE_ATTR_VERSION_ID);
      it != attrs.end() && it->second.length() > 0) {
    set_instance(it->second.to_str());
  }
}

int D4NFilterObject::set_attr_crypt_parts(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs)
{
  if (attrs.count(RGW_ATTR_CRYPT_MODE)) {
    std::vector<uint64_t> parts_len;
    uint64_t obj_size = this->get_size();
    uint64_t obj_max_chunk_size = dpp->get_cct()->_conf->rgw_max_chunk_size;
    uint64_t num_parts = (obj_size%obj_max_chunk_size) == 0 ? obj_size/obj_max_chunk_size : (obj_size/obj_max_chunk_size) + 1;
    uint64_t remainder_size = obj_size;
    for (uint64_t part = 0; part < num_parts; part++) {
      uint64_t part_len;
      if (part == (num_parts - 1)) { //last part
        part_len = remainder_size;
      } else {
        part_len = obj_max_chunk_size;
      }
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): part_num: " << part << " part_len: " << part_len << dendl;
      parts_len.emplace_back(part_len);
      remainder_size -= part_len;
    }

    bufferlist parts_bl;
    ceph::encode(parts_len, parts_bl);
    attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
  }
  return 0;
}

void D4NFilterObject::set_attrs_from_obj_state(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs, bool dirty)
{
  bufferlist bl_val;
  bl_val.append(std::to_string(this->get_size()));
  attrs[RGW_CACHE_ATTR_OBJECT_SIZE] = std::move(bl_val);

  bl_val.append(std::to_string(this->get_epoch()));
  attrs[RGW_CACHE_ATTR_EPOCH] = std::move(bl_val);

  bl_val.append(std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(
      this->get_mtime().time_since_epoch()).count()));
  attrs[RGW_CACHE_ATTR_MTIME] = std::move(bl_val);

  if(this->have_instance()) {
    bl_val.append(this->get_instance());
    attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(bl_val);
  }

  bl_val.append(std::to_string(this->get_short_zone_id()));
  attrs[RGW_CACHE_ATTR_SOURC_ZONE] = std::move(bl_val);

  bl_val.append(std::to_string(this->get_accounted_size()));
  attrs[RGW_CACHE_ATTR_ACCOUNTED_SIZE] = std::move(bl_val); // will this get updated?

  bl_val.append(this->get_key().ns);
  attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(bl_val);

  bl_val.append(this->get_bucket()->get_name());
  attrs[RGW_CACHE_ATTR_BUCKET_NAME] = std::move(bl_val);

  // Restore loads the bucket for write-back by tenant, name and id.
  bl_val.append(this->get_bucket()->get_tenant());
  attrs[RGW_CACHE_ATTR_BUCKET_TENANT] = std::move(bl_val);
  
  if (dirty) {
    bl_val.append("1"); // only set xattr if dirty
    attrs[RGW_CACHE_ATTR_DIRTY] = std::move(bl_val);
  }

  return;
}

int D4NFilterObject::calculate_version(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, rgw::sal::Attrs& attrs)
{
  //versioned objects have instance set to versionId, and get_oid() returns oid containing instance, hence using id tag as version for non versioned objects only
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object name: " << this->get_name() << " instance: " << this->have_instance() << dendl;
  if (! this->have_instance() && version.empty()) {
    bufferlist bl = attrs[RGW_ATTR_ID_TAG];
    if (bl.length()) {
      version = bl.c_str();
      if (!version.empty()) {
	ldpp_dout(dpp, 20) << __func__ << " id tag version is: " << version << dendl;
      }
    }
  }
  if (this->have_instance()) {
    version = this->get_instance();
  }

  this->set_object_version(version);

  return 0;
}

int D4NFilterObject::write_if_space_available(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const Attrs& attrs, 
                                               uint64_t ofs, const std::string& version, const bool& dirty, const rgw_owner user, const std::string& bucketName, 
                                               uint8_t op, optional_yield y, rgw::d4n::CacheBlock* block, bool update_policy) {
  // Fast path: enough space exists, reserve and return
  auto cacheDriver = driver->get_cache_driver();
  uint64_t size = len;
  if (attrs.size()) {
    size += rgw::cache::XATTR_OVERHEAD_ESTIMATE;
  }

  auto rollback_reservation = [&]() {
    cacheDriver->release_reservation(dpp, size, y);
  };

  int ret = cacheDriver->check_and_reserve_space(dpp, size, y);
  if (ret == -ENOSPC) {
    // Not enough space — reserve upfront unconditionally and evict to free space.
    // Reserve size (len plus the xattr overhead): that is what put() and the rollback release.
    cacheDriver->reserve_space(dpp, size, y);
    ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, size, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << "(): ERROR: Eviction call failed, ret=" << ret << dendl;
      rollback_reservation();
      return ret;
    }
  } else if (ret < 0) {
    return ret;
  }

  ret = driver->get_cache_driver()->put(dpp, key, bl, len, attrs, y);
  if (ret == 0) {
    if (update_policy) {
      driver->get_policy_driver()->get_cache_policy()->update(dpp, key, ofs, len, version, dirty, user, bucketName, op, y, block);
    }
  } else {
    ldpp_dout(dpp, 0) << __func__ << "(): ERROR: Cache driver put call failed, ret=" << ret << dendl;
    rollback_reservation();
    return ret;
  }
  return 0;
}

/* Write HEAD block directory entries for an object.  The exact set of entries depend on bucket
 * type and instance:
 *
 *   Non-versioned bucket (is_latest_version=true, !versioned()):
 *     1. plain name          — "latest" pointer, overwritten by each PUT
 *     2. "_:null_<name>"     — null-instance alias, always mirrors plain name
 *     3. "_:<ver>_<name>"    — version-specific; survives subsequent PUTs; guards readers on
 *                              concurrent GET+PUT races via do_delete
 *
 *   Versioned bucket, actual instance (is_latest_version=true, versioned(), instance!="null"):
 *     1. plain name          — "latest" pointer, overwritten by each PUT of a newer version
 *     2. "<name>#<instance>" — instance-specific; never overwritten by other-version PUTs;
 *                              used as the stable readers guard in do_delete
 *
 *   Versioned bucket, null-instance or suspended versioning (versioned(), instance=="null"):
 *     1. plain name          — "latest" pointer
 *     2. "_:null_<name>"     — null-instance block; overwritten by each null-instance PUT
 *     3. "_:<ver>_<name>"    — version-specific; survives subsequent PUTs; stable readers guard
 *
 * The version-specific entry ("_:<ver>_<name>" or "<name>#<instance>") is the only entry that
 * survives a concurrent overwriting PUT.  It is the anchor that do_delete checks before
 * deleting dirty data blocks while a remote GET may still be reading them.
 *
 * In addition to the block directory entries above, this method also:
 *   - Adds the object to the bucket directory (BucketDirectory) for bucket listing.
 *   - Adds a version entry to the object directory (ObjectDirectory) for ListObjectVersions
 *     and version-order tracking.
 * Both of the above are only written for dirty objects. Clean objects do not
 * update these directories — the backend store is authoritative for listings in that case.
 *
 * Behaviour differs for clean objects (dirty=false):
 *   Non-versioned bucket:
 *     Writes the same 3 block dir entries as the dirty case (plain + null + version-specific),
 *     creating them if absent or overwriting if already present. No objDir/bucketDir update.
 *
 *   Versioned bucket, actual instance:
 *     Deletes the plain HEAD entry if found (the cache is not authoritative for "what is latest"
 *     in a versioned bucket — that answer must come from the backend); writes the instance-specific
 *     entry. No objDir/bucketDir update.
 *
 *   Versioned bucket, null-instance or suspended versioning:
 *     Same plain HEAD deletion as above; writes "_:null_<name>" and "_:<ver>_<name>".
 *     No objDir/bucketDir update.
 *
 * - "_:null_<name>" is a routing/lookup key — it lets the directory distinguish the null-instance from other versioned instances when
 *   handling GET and DELETE requests. Without it, you can't correctly route a null-instance request in a bucket that also has real versioned
 *   instances.
 * - "_:<ver>_<name>" is a safety anchor — it holds the readers refcount in a key that no subsequent PUT can overwrite. Without it, the
 *   readers guard is silently zeroed by a concurrent PUT before do_delete checks it, and dirty data can be deleted while a remote
 *   GET is still reading it.
 * The two don't substitute for each other. "_:null_<name>" can't serve as the guard because it gets overwritten by every new null-instance
 * PUT. And "_:<ver>_<name>" can't serve as the routing key because it encodes the specific D4N version, which the incoming GET request
 * doesn't know in advance — it first has to look up the plain or null entry to discover what the current version is.
 */
int D4NFilterObject::set_head_block_dir_entry(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs, bool is_latest_version, bool dirty, std::optional<rgw::d4n::Transaction> txn)
{
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object name: " << this->get_name() << " bucket name: " << this->get_bucket()->get_name() << dendl;
  rgw::d4n::CacheBlock block; 
  rgw::d4n::BlockDirectory* blockDir = this->driver->get_block_dir();
  const bool redis = this->driver->uses_redis();
  bufferlist bl_etag;
  auto etag_it = attrs.find(RGW_ATTR_ETAG);
  if (etag_it != attrs.end()) {
    bl_etag = etag_it->second;
  }
  auto etag = bl_etag.to_str();
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): etag: " << etag << dendl;

  RGWAccessControlPolicy policy = this->get_acl();
  std::string user_id, display_name;
  bufferlist bl_acl;
  auto acl_it = attrs.find(RGW_ATTR_ACL);
  if (acl_it != attrs.end()) {
    bl_acl = acl_it->second;
    auto iter = bl_acl.cbegin();
    try {
      policy.decode(iter);
      ACLOwner owner = policy.get_owner();
      const auto& user = owner.id;
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): INFO: user_id: " << to_string(user) << dendl;
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): INFO: display_name: " << owner.display_name << dendl;
      user_id = to_string(user);
      display_name = owner.display_name;
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    }
  }
  if (is_latest_version) {
    const auto objName = get_latest_head_block_name(this->get_name());
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): objName after special Handling: " << objName << dendl;
    rgw::d4n::CacheObj object = rgw::d4n::CacheObj{
      .objName = objName,
      .bucketName = this->get_bucket()->get_bucket_id(),
      .creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(this->get_mtime().time_since_epoch()).count()),
      .dirty = dirty,
      .hostsList = { dpp->get_cct()->_conf->rgw_d4n_local_rgw_address },
      .attrs = attrs,
      };
    if (redis) {
      object.etag = etag;
      object.size = this->get_accounted_size();
      object.user_id = user_id;
      object.display_name = display_name;
      object.acl = bl_acl.to_str();
    }
    block.cacheObj = object;
    block.blockID = 0;
    block.version = this->get_object_version();
    block.size = 0;
    block.deleteMarker = this->delete_marker;

    // Sets plain name + (for non-versioned) null and version-specific aliases.
    // p is nullptr for FDB; Redis batches all three HSET commands in one pipeline.
    // TODO - Need to fix for Redis Pipeline/Batching
    auto set_head_blocks = [&](rgw::d4n::Pipeline* p) -> int {
      block.cacheObj.objName = objName;
      if (int r = blockDir->set(dpp, y, &block, txn); r < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object with ret: " << r << dendl;
        return r;
      }
      if (!this->get_bucket()->versioned()) {
        block.cacheObj.objName = get_versioned_head_block_name("null", this->get_name());
        if (int r = blockDir->set(dpp, y, &block, txn); r < 0) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for null head object with ret: " << r << dendl;
          return r;
        }
        block.cacheObj.objName = get_versioned_head_block_name(this->get_object_version(), this->get_name());
        if (int r = blockDir->set(dpp, y, &block, txn); r < 0) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for version-specific head object with ret: " << r << dendl;
          return r;
        }
      }
      return 0;
    };

    /* adding an entry to maintain latest version, to serve simple get requests (without any version)
       but not for a clean object that belongs to a versioned bucket, as we will get the latest version from backend store
       to simplify delete object (maintaining correct order of versions) */

    if (dirty || this->is_cache_request()) {
      std::optional<rgw::d4n::Pipeline> pipeline_opt;
      rgw::d4n::Pipeline* p = driver->make_pipeline(pipeline_opt);

      if (int r = set_head_blocks(p); r < 0) return r;

      std::string object_version = (!this->get_bucket()->versioned() || !this->get_bucket()->versioning_enabled())
          ? "null" : this->get_object_version();
      auto mtime = this->get_mtime();

      // FDB stores per-version user metadata in the version directory; Redis uses nullopt.
      std::optional<rgw::d4n::CacheObjectVersion> ver_params;
      if (driver->uses_fdb()) {
        ver_params = rgw::d4n::CacheObjectVersion{
          .objName = this->get_name(),
          .bucketId = this->get_bucket()->get_bucket_id(),
          .version = object_version,
          .user_id = user_id,
          .display_name = display_name,
          .deleteMarker = this->delete_marker,
          .etag = etag,
          .size = this->get_accounted_size(),
          .creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(this->get_mtime().time_since_epoch()).count())
        };
      }
      rgw::d4n::ObjectDirectory* objDir = this->driver->get_obj_dir();
      if (int r = objDir->add_version(dpp, y, this->get_bucket()->get_bucket_id(), this->get_name(), object_version, mtime, ver_params, std::ref(*txn)); r < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to add version to ordered set with error: " << r << dendl;
        return r;
      }

      // FDB stores full object info in the bucket directory; Redis uses nullopt.
      std::optional<rgw::d4n::CacheObject> bucket_params;
      if (driver->uses_fdb()) {
        bucket_params = rgw::d4n::CacheObject{
          .objName = this->get_name(),
          .bucketId = this->get_bucket()->get_bucket_id(),
          .etag = etag,
          .size = this->get_accounted_size(),
          .creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(this->get_mtime().time_since_epoch()).count()),
          .deleteMarker = this->delete_marker
        };
      }
      rgw::d4n::BucketDirectory* bucketDir = this->driver->get_bucket_dir();
      if (int r = bucketDir->add_object(dpp, y, this->get_bucket()->get_bucket_id(), this->get_name(), bucket_params, std::ref(*txn)); r < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to add object to ordered set with error: " << r << dendl;
        return r;
      }
      if (p){
	p->execute(dpp, y);
      }
    } else { //for clean/non-dirty objects
      const auto latest = blockDir->find(dpp, y, block, std::ref(*txn));
      auto ret = latest ? 0 : latest.error();

      if (ret == -ENOENT || (latest && !*latest)) {
        if (!this->get_bucket()->versioned()) {
          std::optional<rgw::d4n::Pipeline> pipeline_opt;
        rgw::d4n::Pipeline* p = driver->make_pipeline(pipeline_opt);
          if (int r = set_head_blocks(p); r < 0){
	    return r;
	  }
          if (p){
	    p->execute(dpp, y);
	  }
        }
      } else if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory get method failed for head object with ret: " << ret << dendl;
      } else { //head block is found
        /* for clean objects belonging to versioned buckets we will fetch the latest entry from backend store, hence removing latest head entry
           once a bucket transitions to a versioned state */
        if (this->get_bucket()->versioned()) {
          ret = blockDir->del(dpp, y, &block, std::ref(*txn));
          //Ignore a racing delete that could have deleted the latest block
          if (ret < 0 && ret != -ENOENT) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory del method failed for head object with ret: " << ret << dendl;
          }
        }
        /* even if the head block is found, overwrite existing values with new version in case of non-versioned bucket */
        if (!this->get_bucket()->versioned()) {
          std::optional<rgw::d4n::Pipeline> pipeline_opt;
          rgw::d4n::Pipeline* p = driver->make_pipeline(pipeline_opt);
          if (int r = set_head_blocks(p); r < 0){
	    return r;
	  }
          if (p){
	    p->execute(dpp, y);
	  }
        }
      } //end-if ret = 0
    } //end-else
  }//end-if latest-version

  /* An entry corresponding to each instance will be needed to locate the head block
     this will also be needed for deleting an object from a version enabled bucket. */
  if (this->get_bucket()->versioned()) {
    std::string objName = this->get_oid();
    /* for null version, creating a "null" block specifically to differentiate between the latest entry and the null entry
       since oid does not take "null" into account */
    if (this->get_instance() == "null" || !this->get_bucket()->versioning_enabled()) {
      objName = get_versioned_head_block_name("null", this->get_name());
    }
    rgw::d4n::CacheObj version_object = rgw::d4n::CacheObj{
    .objName = objName,
    .bucketName = this->get_bucket()->get_bucket_id(),
    .creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(this->get_mtime().time_since_epoch()).count()),
    .dirty = dirty,
    .attrs = attrs,
    };

    if (redis) {
      version_object.etag = etag;
      version_object.size = this->get_accounted_size();
      version_object.user_id = user_id;
      version_object.display_name = display_name;
      version_object.acl = bl_acl.to_str();
    }

    version_object.hostsList.insert({ dpp->get_cct()->_conf->rgw_d4n_local_rgw_address });

    rgw::d4n::CacheBlock version_block = rgw::d4n::CacheBlock{
      .cacheObj = version_object,
      .blockID = 0,
      .version = this->get_object_version(),
      .deleteMarker = this->delete_marker,
      .size = 0,
    };

    auto ret = blockDir->set(dpp, y, &version_block, std::ref(*txn));
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for versioned head object with ret: " << ret << dendl;
      return ret;
    }
    // For null-instance and suspended-versioning objects, also write "_:<version>_<name>" so that
    // a concurrent GET's readers guard on that entry survives a subsequent PUT overwriting "_:null_<name>".
    if (this->get_instance() == "null" || !this->get_bucket()->versioning_enabled()) {
      version_block.cacheObj.objName = get_versioned_head_block_name(this->get_object_version(), this->get_name());
      ret = blockDir->set(dpp, y, &version_block, std::ref(*txn));
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for version-specific null-instance head block with ret: " << ret << dendl;
        return ret;
      }
    }

    /* A dirty version that is not the latest one (a newer version has a later mtime) still belongs
       in the version list, at its own mtime; the latest version is added there above. Clean
       versions are not kept in the version list. */
    if (!is_latest_version && dirty) {
      // The version list is keyed by the raw object name, like the latest version's entry above.
      const std::string object_version = this->get_bucket()->versioning_enabled() ? this->get_object_version() : "null";
      std::optional<rgw::d4n::CacheObjectVersion> ver_params;
      if (driver->uses_fdb()) {
        ver_params = rgw::d4n::CacheObjectVersion{
          .objName = this->get_name(),
          .bucketId = this->get_bucket()->get_bucket_id(),
          .version = object_version,
          .user_id = user_id,
          .display_name = display_name,
          .deleteMarker = this->delete_marker,
          .etag = etag,
          .size = this->get_accounted_size(),
          .creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(this->get_mtime().time_since_epoch()).count())
        };
      }
      auto mtime = this->get_mtime(); // add_version() takes a non-const reference
      ret = this->driver->get_obj_dir()->add_version(dpp, y, this->get_bucket()->get_bucket_id(), this->get_name(), object_version,
                                                     mtime, ver_params, std::ref(*txn));
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to add non-latest version to ordered set with error: " << ret << dendl;
        return ret;
      }
    }
  }//end-if get_bucket_versioned()

  return 0;
}

/*
 This method updates the hostslist, version and dirty flag for data block directory entries.

 All entries are written in one transaction, separate from the HEAD transaction. This is safe
 because the entries are keyed by this PUT's version (no concurrent PUT writes them) and nothing
 reads them before the HEAD that points to them is committed, which happens after this method
 returns. The transaction is idempotent (dirty flag, version and a set union on hostsList), so an
 uncertain commit is simply retried.
*/
int D4NFilterObject::set_data_block_dir_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty)
{
  /* lst is the end offset. A remote block put (len > 0, e.g. a relocated block) covers that block.
     A local PUT and a remote head put (len == 0) cover the whole object: the head put follows all of
     the blocks, so the remote RGW adds itself to every block's hostsList. */
  const bool remote_block = is_remote_cache_request() && this->get_remote_block_len() > 0;
  off_t fst = remote_block ? this->get_remote_block_offset() : 0;
  const off_t lst = fst + (remote_block ? this->get_remote_block_len() : this->get_size());
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): offset =" << fst << ", end offset =" << lst << dendl;

  std::vector<rgw::d4n::CacheBlock> all_blocks;
  while (fst < lst) {
    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
    off_t cur_len = cur_size - fst;
    rgw::d4n::CacheBlock block {};
    block.cacheObj.bucketName = this->get_bucket()->get_bucket_id();
    block.cacheObj.objName = this->get_name();
    block.size = cur_len;
    block.blockID = fst;
    block.version = version;
    fst += cur_len;
    all_blocks.push_back(std::move(block));
  }

  //in case of a remote request, the flag in the directory should updated only by the local cache and/or the cleaning cache.
  const bool update_dirty_flag = !remote_cache_request && !this->is_cache_request();
  return update_data_block_dir_entries(dpp, y, all_blocks, version,
                                       update_dirty_flag ? std::optional<bool>(dirty) : std::nullopt,
                                       "D4NFilterWriter");
}

int D4NFilterObject::update_data_block_dir_entries(const DoutPrefixProvider* dpp, optional_yield y,
                                                   const std::vector<rgw::d4n::CacheBlock>& all_blocks,
                                                   const std::string& version, std::optional<bool> dirty,
                                                   const char* component)
{
  constexpr int UNCERTAIN_RETRIES = 1;
  rgw::d4n::BlockDirectory* blockDir = driver->get_block_dir();

  if (all_blocks.empty()) {
    return 0;
  }

  auto set_blocks = [dpp, y, &version, dirty, blockDir, &all_blocks, component](rgw::d4n::Transaction& txn) -> int {
        // get() fills the entries in, so every attempt starts from a fresh copy.
        std::vector<rgw::d4n::CacheBlock> blocks = all_blocks;

        int ret = blockDir->get(dpp, y, blocks, txn);

        if (ret < 0) {
          ldpp_dout(dpp, 0) << component << "::update_data_block_dir_entries(): BlockDirectory get() method failed, ret=" << ret << dendl;
          return ret;
        }

        for (auto& block : blocks) {
          if (block.cacheObj.objName.empty()) {
            continue;
          }

          /* nullopt: existing entries keep their dirty flag, new entries are created clean. */
          if (dirty) {
            block.cacheObj.dirty = *dirty;
          }

          block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
          block.version = version;
        }

        ret = blockDir->set(dpp, y, blocks, txn);

        if (ret < 0) {
          ldpp_dout(dpp, 0) << component << "::update_data_block_dir_entries(): BlockDirectory pipelined set() method failed, ret=" << ret << dendl;
          return ret;
        }

        return 0;
      };

  // Handle FoundationDB unknown_commit: the update is idempotent (same entries, hostsList is a set),
  // so an uncertain commit is replayed once before it is reported.
  for (int uncertain = 0; ; ++uncertain) {
    auto result = this->driver->retry_transaction(dpp, y, set_blocks);

    if (rgw::d4n::TransactionStatus::uncertain == rgw::d4n::describe(result).status &&
        uncertain < UNCERTAIN_RETRIES) {
      ldpp_dout(dpp, 10) << component << "::update_data_block_dir_entries(): uncertain commit for " << all_blocks.size()
                         << " data block entries; the transaction is idempotent, retrying" << dendl;
      continue;
    }

    return handle_transaction_result(dpp, result); // still uncertain after UNCERTAIN_RETRIES replays: -EIO
  }
}

// A null write (PUT, copy, delete marker) replaces the version "_:null_<name>" names: tombstone its HEAD if dirty.
int D4NFilterObject::replace_null_version(const DoutPrefixProvider* dpp, optional_yield y, rgw::d4n::Transaction& txn,
                                          const std::string& version, const char* component, std::string& old_version,
                                          bool& old_dirty)
{
  old_version.clear();
  old_dirty = false;
  rgw::d4n::BlockDirectory* blockDir = driver->get_block_dir();
  const std::string bucket_id = this->get_bucket()->get_bucket_id();
  rgw::d4n::CacheBlock null_head{
    .cacheObj = { .objName = get_versioned_head_block_name("null", this->get_name()), .bucketName = bucket_id },
    .blockID = 0,
    .size = 0,
  };
  int r = blockDir->get(dpp, y, &null_head, std::ref(txn));
  if (r == -ENOENT) {
    return 0;
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << component << "::" << __func__ << "(): failed to read null HEAD, ret=" << r << dendl;
    return r;
  }
  if (null_head.invalid || null_head.deleteMarker || null_head.version == version) {
    return 0;
  }
  old_version = null_head.version;
  if (!null_head.cacheObj.dirty) {
    return 0;
  }
  old_dirty = true;
  rgw::d4n::CacheBlock old_head{
    .cacheObj = { .objName = get_versioned_head_block_name(old_version, this->get_name()), .bucketName = bucket_id },
    .blockID = 0,
    .size = 0,
  };
  r = blockDir->get(dpp, y, &old_head, std::ref(txn));
  if (r == 0 && !old_head.invalid) {
    old_head.invalid = true;
    if (r = blockDir->set(dpp, y, &old_head, std::ref(txn)); r < 0) {
      ldpp_dout(dpp, 0) << component << "::" << __func__ << "(): failed to tombstone replaced version "
                        << old_version << ", ret=" << r << dendl;
      return r;
    }
  } else if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << component << "::" << __func__ << "(): failed to read replaced version "
                      << old_version << ", ret=" << r << dendl;
    return r;
  }
  return 0;
}

int D4NFilterObject::commit_head_block_dir_entry(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs, bool dirty,
                                                 bool read_current, const char* if_match, const char* if_nomatch,
                                                 const char* component, std::string& old_version)
{
  /* Everything that depends on the current state of the object is read in the transaction, so that
     a concurrent write committing first makes this one conflict and run again with fresh reads:
       - the version this write replaces ("_:null_<name>", non-versioned and null writes), whose
         version-specific HEAD is tombstoned if dirty, so that cleaning on any RGW drops it;
       - whether this version is the latest one (versioned buckets): versions are ordered by
         (mtime, version), as in the version list, and only the latest one takes the plain name
         HEAD and the bucket listing entry, whatever order the writes commit in;
       - the precondition of a conditional PUT, checked against the plain name HEAD (the current
         version). In versioned buckets a clean latest version has no plain name HEAD (and a
         tombstoned one may hide an older current version); the attempt then stops with
         STAGE_BACKEND_LOOKUP, the current version is read from the backend outside the
         transaction, and the transaction runs once more. */
  constexpr int STAGE_BACKEND_LOOKUP = -ERESTART;
  const std::string version = this->get_object_version();
  const bool versioned = this->get_bucket()->versioned();
  /* A write replaces the "null" version in a non-versioned bucket, and in a versioned one when it is
     the null instance (set explicitly, or implied by suspended versioning for a backend write that
     did not set it). */
  const bool replaces_null = !versioned || this->get_instance() == "null" ||
                             (!this->have_instance() && !this->get_bucket()->versioning_enabled());
  const bool conditional = read_current && (if_match || if_nomatch);
  const std::string bucket_id = this->get_bucket()->get_bucket_id();
  const std::string plain_name = get_latest_head_block_name(this->get_name());
  // Version list member and score of this version (null writes are listed as "null").
  const uint64_t our_mtime_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
      this->get_mtime().time_since_epoch()).count();
  const std::string our_member = (versioned && !this->get_bucket()->versioning_enabled()) ? "null" : version;

  std::optional<PutPreconditionState> backend_state;
  bool need_backend = false;
  bool is_latest = true;
  int precondition_ret = 0;
  rgw::d4n::BlockDirectory* blockDir = driver->get_block_dir();

  auto attempt = [&](rgw::d4n::Transaction& txn) -> int {
    need_backend = false;
    is_latest = true;
    precondition_ret = 0;
    old_version.clear();

    if (read_current) {
      rgw::d4n::CacheBlock cur{
        .cacheObj = { .objName = plain_name, .bucketName = bucket_id },
        .blockID = 0,
        .size = 0,
      };
      int r = blockDir->get(dpp, y, &cur, std::ref(txn));
      if (r < 0 && r != -ENOENT) {
        ldpp_dout(dpp, 0) << component << "::commit_head_block_dir_entry(): failed to read HEAD " << plain_name << ", ret=" << r << dendl;
        return r;
      }
      const bool cur_found = (r == 0);

      if (conditional) {
        /* A delete marker means the object does not exist. So does a tombstone in a
           non-versioned bucket; in a versioned bucket a tombstone only means the latest
           (dirty) version was deleted, and an older version may be the current one. */
        PutPreconditionState st;
        if (cur_found && (!versioned || !cur.invalid)) {
          st.exists = !cur.invalid && !cur.deleteMarker;
          if (st.exists) {
            st.etag = etag_from_attrs(cur.cacheObj.attrs);
          }
        } else if (versioned) {
          if (!backend_state) {
            need_backend = true;
            return STAGE_BACKEND_LOOKUP;
          }
          st = *backend_state;
        } // non-versioned: every object has its HEAD in the directory, so it does not exist
        if (int pr = check_put_preconditions(dpp, if_match, if_nomatch, st); pr < 0) {
          precondition_ret = pr;
          return pr;
        }
      }

      if (versioned && cur_found && !cur.invalid && cur.version != version) {
        is_latest = newer_than_head(dpp, cur, our_mtime_ns, our_member);
      }

      if (replaces_null) {
        bool old_dirty = false;
        if (r = replace_null_version(dpp, y, txn, version, component, old_version, old_dirty); r < 0) {
          return r;
        }
        /* A clean write (multipart upload, copy made by the backend, PUT with the write cache off)
           replacing a dirty version in a non-versioned bucket: the object is now in the backend,
           so the bucket listing entry added for the dirty version must go. merge_results() prefers
           a cache entry over the backend's, so a stale one would list the replaced version, and,
           after the clean object is deleted, the deleted object. Not in versioned buckets: there
           the entry also lists the object's other (dirty) versions. */
        if (old_dirty && !dirty && !versioned) {
          if (r = driver->get_bucket_dir()->remove_object(dpp, y, bucket_id, this->get_name(), std::ref(txn));
              r < 0 && r != -ENOENT) {
            ldpp_dout(dpp, 0) << component << "::commit_head_block_dir_entry(): failed to remove the bucket listing entry of replaced version "
                              << old_version << ", ret=" << r << dendl;
            return r;
          }
        }
      }
    }

    return this->set_head_block_dir_entry(dpp, y, attrs, is_latest, dirty, std::ref(txn));
  };

  auto result = this->driver->retry_transaction(dpp, y, attempt);

  if (need_backend && rgw::d4n::rejected_with(result, STAGE_BACKEND_LOOKUP)) {
    // The current version of a versioned object, outside any transaction.
    rgw_obj_key cur_key(this->get_name());
    cur_key.ns = this->get_key().ns;
    std::unique_ptr<rgw::sal::Object> cur_obj =
        static_cast<FilterBucket*>(this->get_bucket())->get_next()->get_object(cur_key);
    PutPreconditionState st;
    int r = cur_obj->get_obj_attrs(y, dpp);
    if (r == 0) {
      st.exists = true;
      st.etag = etag_from_attrs(cur_obj->get_attrs());
    } else if (r != -ENOENT) {
      ldpp_dout(dpp, 0) << component << "::commit_head_block_dir_entry(): failed to read the current version from the backend, ret="
                        << r << dendl;
      return r;
    }
    backend_state = st;
    result = this->driver->retry_transaction(dpp, y, attempt);
  }

  if (precondition_ret < 0 && rgw::d4n::rejected_with(result, precondition_ret)) {
    ldpp_dout(dpp, 10) << component << "::commit_head_block_dir_entry(): precondition failed, ret=" << precondition_ret << dendl;
    return precondition_ret;
  }

  // Handle FoundationDB unknown_commit: reconcile through the version-specific HEAD, never replay.
  return handle_transaction_result(dpp, result, [this, dpp, y, &version](const auto&) -> int {
    /* The commit is not retried (replaying it is not safe after a commit that landed). Every
       committed write writes "_:<version>_<name>" and the version is unique, so it tells whether
       this one landed. */
    int absent = this->version_head_absent_in_directory(dpp, y, version);
    if (absent == 0) { // the version's head is live: the commit was applied
      ldpp_dout(dpp, 10) << "D4NFilterObject::commit_head_block_dir_entry(): uncertain commit was applied, version=" << version << dendl;
      return 0;
    }
    if (absent < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::commit_head_block_dir_entry(): could not verify uncertain commit, ret=" << absent << dendl;
    }
    return -EIO;
  });
}

/* Sync replication of a write-back copy: rgw_d4n_remote_put, and not rgw_d4n_async_remote_put
   (async replication of copies is not supported yet). */
static bool copy_sync_remote_put(const DoutPrefixProvider* dpp)
{
  const auto& conf = dpp->get_cct()->_conf;
  return conf->rgw_d4n_remote_put && !conf->rgw_d4n_async_remote_put;
}

static rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData copy_remote_put_op(const DoutPrefixProvider* dpp, rgw::sal::Object* dest_object,
                                                                            rgw::sal::Bucket* dest_bucket)
{
  D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(dest_object);
  rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData op;
  op.bucket_name = dest_bucket->get_name();
  op.object_name = dest_object->get_name();
  op.version = d4n_dest_object->get_object_version();
  op.dirty = true;
  op.bucket_tenant = dest_bucket->get_tenant();
  op.remote_addr = dpp->get_cct()->_conf->rgw_d4n_remote_cache_address;
  return op;
}

int D4NFilterObject::replicate_copy_block(const DoutPrefixProvider* dpp, optional_yield y, const bufferlist& data, uint64_t ofs)
{
  if (!this->dest_object || !this->dest_bucket || !copy_sync_remote_put(dpp)) {
    return 0;
  }
  auto op = copy_remote_put_op(dpp, this->dest_object, this->dest_bucket);
  op.offset = ofs;
  op.len = data.length();
  op.obj_size = 0; // a block put: the remote caches the block only
  bufferlist bl = data;
  auto remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
  if (int ret = remote_put->send_and_complete_request(dpp, y, &bl); ret < 0) {
    /* As in D4NFilterWriter::process(): fail the copy before the HEAD commit; otherwise the remote
       RGW would register a version missing this block. The local destination blocks are registered
       with cleaning by copy_object(). */
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): block put of " << op.object_name << " at offset " << ofs
                      << " to remote cache " << op.remote_addr << " failed, ret=" << ret << dendl;
    return -EIO;
  }
  return 0;
}

int D4NFilterObject::replicate_copy_head(const DoutPrefixProvider* dpp, optional_yield y, uint64_t obj_size, const std::string& old_version)
{
  if (!this->dest_object || !this->dest_bucket) {
    return 0;
  }
  if (!copy_sync_remote_put(dpp)) {
    if (dpp->get_cct()->_conf->rgw_d4n_remote_put) {
      ldpp_dout(dpp, 5) << "D4NFilterObject::" << __func__ << "(): FIXME: copy of " << this->dest_object->get_name()
                        << " is not replicated in async remote put mode" << dendl;
    }
    return 0;
  }
  auto op = copy_remote_put_op(dpp, this->dest_object, this->dest_bucket);
  op.offset = 0;
  op.len = 0;
  op.obj_size = obj_size; // the head put: the remote registers the version with its cleaning
  op.old_version = old_version;
  op.mtime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(
      this->dest_object->get_mtime().time_since_epoch()).count());
  bufferlist bl;
  auto remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
  if (int ret = remote_put->send_and_complete_request(dpp, y, &bl); ret < 0) {
    /* As in D4NFilterWriter::complete(): the copy is committed locally and is not rolled back; it is
       written back by this RGW. */
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): head put of " << op.object_name << " to remote cache "
                      << op.remote_addr << " failed, ret=" << ret << "; the copy is committed locally" << dendl;
    return -EIO;
  }
  return 0;
}

int D4NFilterObject::delete_cache_entry(const DoutPrefixProvider* dpp, const std::string key, optional_yield y) {
  int ret;
  if ((ret = driver->get_cache_driver()->delete_data(dpp, key, y)) == 0) { // Inline cache delete
    if (!(ret = driver->get_policy_driver()->get_cache_policy()->erase(dpp, key, y))) {
      ldpp_dout(dpp, 10) << "Failed to delete policy entry for: " << key << ", ret=" << ret << dendl;
      return ret;
    }
  } else {
    ldpp_dout(dpp, 10) << "Failed to delete object in cache for: " << key << ", ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

int D4NFilterObject::delete_data_block_cache_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty)
{
  //delete cache entries
  off_t lst = this->get_size();
  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Object size =" << lst << dendl;
  off_t fst = 0;
  do {
    if (fst >= lst){
      break;
    }
    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
    off_t cur_len = cur_size - fst;

    std::string key =  get_key_in_cache(get_cache_block_prefix(this, version), std::to_string(fst), std::to_string(cur_len));
    int ret;
    if ((ret = delete_cache_entry(dpp, key, y)) < 0) {
      return ret;
    }
    fst += cur_len;
  } while(fst < lst);

  return 0;
}

std::expected<std::optional<rgw::d4n::CacheBlock>, int>
D4NFilterObject::lookup_cached_head(const DoutPrefixProvider *dpp, optional_yield y,
                                    std::optional<rgw::d4n::Transaction> txn)
{
  auto *directory = driver->get_block_dir();
  rgw::d4n::CacheBlock key {
    .cacheObj = {.objName = get_oid(), .bucketName = get_bucket()->get_bucket_id()},
    .blockID = 0,
    .size = 0
  };

  // get_oid() omits the literal null instance used by the cached version head.
  if (have_instance() && get_instance() == "null") {
    key.cacheObj.objName = get_versioned_head_block_name("null", get_name());
  }

  // A remote no-instance request first asks for its exact D4N version. Only absence
  // permits the existing latest-head fallback; a failed lookup must stop here.
  if (is_remote_cache_request() && !have_instance() && !version.empty()) {
    auto preferred = key;
    preferred.cacheObj.objName = get_versioned_head_block_name(version, get_name());
    if (auto result = directory->find(dpp, y, preferred, txn); !result || result->has_value()) {
      return result;
    }
  }

  auto result = directory->find(dpp, y, key, txn);
  /* A remote request carrying a version is about that version only. The plain name HEAD stands in
     for it only when it names the same version; a HEAD of another version (a later one, or one
     tombstoned by a delete) would make the remote act on the wrong version, so the requested
     version is reported as not cached. */
  if (result && result->has_value() && is_remote_cache_request() && !have_instance() &&
      !version.empty() && (*result)->version != version) {
    return std::optional<rgw::d4n::CacheBlock>{};
  }
  /* A tombstoned plain name HEAD of a versioned bucket (a request without a versionId) means only that
     the latest dirty version was deleted: the plain name HEAD is tombstoned when no dirty version is
     left (deleting the latest one otherwise promotes the next). The current version, if any, is clean
     and in the backend, and only the backend knows which it is (a version, a delete marker, or none).
     Report it as not cached, so that every caller falls back to the backend. Any other tombstone (a
     non-versioned object, or a version addressed by its versionId) is a deletion and stays
     authoritative. A remote request keeps the tombstone (see load_cached_head()). */
  if (result && result->has_value() && (*result)->invalid && !is_remote_cache_request() &&
      !have_instance() && get_bucket()->versioned()) {
    return std::optional<rgw::d4n::CacheBlock>{};
  }
  return result;
}

int D4NFilterObject::check_head_exists_in_cache_get_oid(const DoutPrefixProvider* dpp, std::string& head_oid_in_cache, rgw::d4n::CacheBlock& blk, optional_yield y, std::optional<rgw::d4n::Transaction> txn)
{
  // Preserve the mutation callers' existing contract using the same owning lookup.
  auto result = lookup_cached_head(dpp, y, txn);
  if (!result) {
    return result.error();
  }
  auto& head = *result;
  if (!head) {
    return 0;
  }

  if (head->invalid && !is_remote_cache_request()) {
    exists_in_cache = false;
    /* Only the tombstone flag is returned, so that a caller can tell a tombstoned HEAD (a deleted
       object) from one that is not cached; the rest of blk is left as the caller passed it. A
       tombstoned plain name HEAD of a versioned bucket is already reported as not cached by
       lookup_cached_head(): the current version is in the backend. */
    blk.invalid = true;
    return 0;
  }
  blk = std::move(*head);
  if (!is_remote_cache_request() || version.empty()) {
    set_object_version(blk.version);
  }
  head_oid_in_cache = get_cache_block_prefix(this, version);
  exists_in_cache = true;
  return blk.deleteMarker ? 0 : 1;
}

int D4NFilterObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp)
{
  bool is_latest_version = true;
  if (this->have_instance()) {
    is_latest_version = false;
  }

  if (!attrs_read_from_cache) {
    auto result = lookup_cached_head(dpp, y);
    if (!result) {
      return result.error();
    }
    auto& head = *result;
    if (!head) {
      // A remote request without a versionId cannot be answered by the backend (see load_obj_state()).
      if (cache_request || (is_remote_cache_request() && !have_instance())) {
        return -ENOENT;
      }
      if(perfcounter) {
        perfcounter->inc(l_rgw_d4n_cache_misses);
      }
      std::string head_oid_in_cache;
      rgw::sal::Attrs attrs;
      std::string version;
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Fetching attrs from backend store." << dendl;
      auto ret = next->get_obj_attrs(y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to fetching attrs from backend store with ret: " << ret << dendl;
        return ret;
      }

      ret = this->load_obj_state(dpp, y);
      if (ret < 0) {
        return ret;
      }
      this->obj = next->get_obj();
      if (!this->obj.key.instance.empty()) {
        this->set_instance(this->obj.key.instance);
      }
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): this->obj oid is: " << this->obj.key.name << "instance is: " << this->obj.key.instance << dendl;
      attrs = this->get_attrs();
      this->set_attrs_from_obj_state(dpp, y, attrs);

      calculate_version(dpp, y, version, attrs);
      if (version.empty()) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
      }
      auto result = this->driver->retry_transaction(dpp, y,
          [this, dpp, y, &attrs, is_latest_version](rgw::d4n::Transaction& txn) -> int {
            return this->set_head_block_dir_entry(dpp, y, attrs, is_latest_version, false, txn);
          });

      /* Since reading from the backend is successful,
      in case of a failure of the populating cache, we just log the error and don't return. */
      ret = handle_transaction_result(dpp, result, [](const auto&) {
        // Handle FoundationDB unknown_commit: keep the successful backend read and skip cache failure:
        return 0;
      });

      return 0;
    }
    if (const int ret = load_cached_head(dpp, std::move(*head)); ret < 0) {
      return ret;
    }
  }
  resolve_cached_instance();
  if(perfcounter) {
    perfcounter->inc(l_rgw_d4n_cache_hits);
  }

  return 0;
}

int D4NFilterObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                                      optional_yield y, const DoutPrefixProvider* dpp, uint32_t flags)
{
  // The backend modifies the current version (it follows the olh).
  return update_obj_attrs(dpp, y, "modify_obj_attrs", true /* resolve_current_version */,
      [attr_name, &attr_val](rgw::sal::Attrs& cached) {
        cached[attr_name] = attr_val;
        return true;
      },
      [this, attr_name, &attr_val, y, dpp, flags]() {
        return next->modify_obj_attrs(attr_name, attr_val, y, dpp, flags);
      });
}

/* An attr change of set_obj_attrs(), modify_obj_attrs() or delete_obj_attrs(): apply_to_cache changes
   the attrs of a cached HEAD entry and returns whether it changed anything (an unchanged entry is not
   written), apply_to_backend makes the change in the backend.
     - dirty HEAD: only the cached HEAD entries change; write-back carries the attrs to the backend;
     - clean HEAD: the backend first, then the cached HEAD entries that still hold that version;
     - not cached: the backend, then, if resolve_current_version (the backend change applies to the
       current version: modify_obj_attrs()), in a versioned bucket without a versionId the cached
       instance entry of the current version, if any;
     - deleted (delete marker, or tombstoned HEAD unless it is the plain name HEAD of a versioned
       bucket): -ENOENT. */
int D4NFilterObject::update_obj_attrs(const DoutPrefixProvider* dpp, optional_yield y, const char* component,
                                      bool resolve_current_version,
                                      const std::function<bool(rgw::sal::Attrs&)>& apply_to_cache,
                                      const std::function<int()>& apply_to_backend)
{
  std::string head_oid_in_cache;
  rgw::d4n::CacheBlock block;
  bool use_backend = false;
  std::optional<rgw::d4n::CacheBlock> clean_head; // the HEAD found is clean: the backend is modified too

  /* A version has up to three HEAD entries, written by set_head_block_dir_entry(): the plain name HEAD
     (latest version), the instance entry "_:<instance>_<name>" ("_:null_<name>" for the null
     version, and in non-versioned buckets) and the version-specific alias "_:<version>_<name>".
     Write-back reads the attrs from one of them and a remote GET from another, so the change is
     applied to all of them. Each is read in the transaction and updated only if it is live and holds `head`'s
     version: the plain name HEAD, for instance, may hold a newer version, or `head` may have been
     replaced since an earlier transaction read it. head_is_current: `head` was read in this
     transaction, so its own entry is used as it is instead of being read again. */
  auto apply_to_version_heads = [this, dpp, y, component, &apply_to_cache](rgw::d4n::Transaction& txn,
                                                                            const rgw::d4n::CacheBlock& head,
                                                                            bool head_is_current) -> int {
    const std::string& name = this->get_name();
    const std::string plain_name = get_latest_head_block_name(name);
    std::set<std::string> names{head.cacheObj.objName, plain_name, get_versioned_head_block_name(head.version, name)};
    std::string instance = this->have_instance() ? this->get_instance() : std::string{};
    if (instance.empty()) { // no versionId in the request: the latest version's instance
      if (auto it = head.cacheObj.attrs.find(RGW_CACHE_ATTR_VERSION_ID); it != head.cacheObj.attrs.end()) {
        instance = it->second.to_str();
      }
    }
    if (!instance.empty()) {
      names.insert(get_versioned_head_block_name(instance, name));
    }
    if (!this->get_bucket()->versioned()) {
      names.insert(get_versioned_head_block_name("null", name));
    }

    for (const auto& n : names) {
      rgw::d4n::CacheBlock b;
      int r;
      if (head_is_current && n == head.cacheObj.objName) {
        b = head;
      } else {
        b = rgw::d4n::CacheBlock{
          .cacheObj = { .objName = n, .bucketName = this->get_bucket()->get_bucket_id() },
          .blockID = 0,
          .size = 0,
        };
        r = driver->get_block_dir()->get(dpp, y, &b, std::ref(txn));
        if (r == -ENOENT) {
          continue;
        }
        if (r < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): failed to read HEAD entry " << n << ", ret=" << r << dendl;
          return r;
        }
      }
      if (b.version != head.version || b.invalid || b.deleteMarker) {
        continue;
      }
      if (!apply_to_cache(b.cacheObj.attrs)) {
        continue;
      }
      if (r = driver->get_block_dir()->set(dpp, y, &b, std::ref(txn)); r < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): failed to set HEAD entry " << n << ", ret=" << r << dendl;
        return r;
      }
    }
    return 0;
  };

  auto result = retry_attribute_transaction(dpp, y,
      [this, dpp, y, component, &head_oid_in_cache, &block, &use_backend, &clean_head, &apply_to_version_heads](rgw::d4n::Transaction& txn) -> int {
        use_backend = false;
        clean_head.reset();
        head_oid_in_cache.clear();
        block = rgw::d4n::CacheBlock{};

        int head_ret = check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, block, y, txn);
        if (head_ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): check_head_exists_in_cache_get_oid failed with ret: " << head_ret << dendl;
          return head_ret;
        }

        if (head_ret > 0) {
          if (!block.cacheObj.dirty) {
            /* A clean object is in the backend, and nothing writes it back: the backend is modified
               first, outside the transaction, and then, in another transaction, the HEAD entries that
               still hold this version (apply_to_version_heads() checks each one). The other order
               could leave the cache with an attr the backend never got. */
            clean_head = block;
            return -ECANCELED;
          }
          // A dirty object: write-back takes its attrs from the directory HEAD entries.
          return apply_to_version_heads(txn, block, true);
        }

        if (cache_request || block.deleteMarker) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << component << "(): object " << this->get_name() << " does not exist." << dendl;
          return -ENOENT;
        }

        /* A tombstoned HEAD is a deleted (dirty) object, unless it is the plain name HEAD of a
           versioned bucket: then only the latest version was deleted. Deleting the latest dirty
           version promotes the next one in the version list, which holds only dirty versions, so
           the plain name HEAD is tombstoned only when no dirty version is left: the current version,
           if any, is clean and in the backend. */
        if (block.invalid && (!this->get_bucket()->versioned() || this->have_instance())) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << component << "(): object " << this->get_name()
                             << " is deleted (tombstoned HEAD)." << dendl;
          return -ENOENT;
        }

        // Not cached (or the latest version of a versioned object was deleted): the backend has it.
        use_backend = true;
        return -ECANCELED;
      });

  // Handle FoundationDB unknown_commit: attribute reconciliation remains a TODO (-EIO).
  // -ECANCELED (use_backend, clean_head) comes back as the body's application error.
  int ret = handle_transaction_result(dpp, result);

  /* Runs a directory transaction after the backend was modified. On failure, or an uncertain commit,
     the backend has the attr but the cache may not: reads served from the cache miss it until the
     HEAD is replaced or evicted. */
  auto run_txn_after_backend = [this, dpp, y](auto& attempt) -> int {
    // Handle FoundationDB unknown_commit: -EIO (the backend already has the change).
    return handle_transaction_result(dpp, retry_attribute_transaction(dpp, y, attempt));
  };

  if (ret == -ECANCELED && use_backend) {
    /* A clean version of a versioned bucket has no plain name HEAD, so without a versionId it is not
       found above, but its instance entry may be cached. get_obj_attrs() resolves the current version
       in the backend and sets its instance, so that the modify below applies to that version, whose
       cached HEAD entries are then updated. */
    const bool find_instance = resolve_current_version && this->get_bucket()->versioned() && !this->have_instance();
    if (find_instance) {
      ret = next->get_obj_attrs(y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): get_obj_attrs of backend store failed with ret: " << ret << dendl;
        return ret;
      }
    }

    ret = apply_to_backend();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): backend store failed with ret: " << ret << dendl;
      return ret;
    }
    if (!find_instance) {
      return 0;
    }

    // An object written before versioning was enabled has no instance: it is the null version.
    const std::string instance = next->get_instance().empty() ? "null" : next->get_instance();
    auto set_instance_heads = [this, dpp, y, component, &instance, &apply_to_version_heads](rgw::d4n::Transaction& txn) -> int {
      rgw::d4n::CacheBlock inst_head{
        .cacheObj = { .objName = get_versioned_head_block_name(instance, this->get_name()), .bucketName = this->get_bucket()->get_bucket_id() },
        .blockID = 0,
        .size = 0,
      };
      int r = driver->get_block_dir()->get(dpp, y, &inst_head, std::ref(txn));
      if (r == -ENOENT) {
        return 0; // not cached
      }
      if (r < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): failed to read HEAD entry "
                          << inst_head.cacheObj.objName << ", ret=" << r << dendl;
        return r;
      }
      if (inst_head.invalid || inst_head.deleteMarker) {
        return 0;
      }
      return apply_to_version_heads(txn, inst_head, true);
    };
    return run_txn_after_backend(set_instance_heads);
  }

  if (ret == -ECANCELED && clean_head) {
    ret = apply_to_backend();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << component << "(): backend store failed with ret: " << ret << dendl;
      return ret;
    }

    /* Now the clean HEAD entries, from the HEAD read before the backend modify. Each entry is read
       again and left as it is if it no longer holds that version (it was replaced or deleted
       meanwhile). */
    auto set_clean_head = [&clean_head, &apply_to_version_heads](rgw::d4n::Transaction& txn) -> int {
      return apply_to_version_heads(txn, *clean_head, false);
    };
    return run_txn_after_backend(set_clean_head);
  }

  return ret;
}

int D4NFilterObject::delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name, optional_yield y)
{
  /* As set_obj_attrs(): the backend removes the attr from the object as addressed (it does not
     follow the olh). */
  return update_obj_attrs(dpp, y, "delete_obj_attrs", false /* resolve_current_version */,
      [attr_name](rgw::sal::Attrs& cached) {
        return cached.erase(attr_name) > 0;
      },
      [this, dpp, attr_name, y]() {
        return next->delete_obj_attrs(dpp, attr_name, y);
      });
}

std::unique_ptr<Object> D4NFilterDriver::get_object(const rgw_obj_key& k)
{
  std::unique_ptr<Object> o = next->get_object(k);

  return std::make_unique<D4NFilterObject>(std::move(o), this);
}

std::unique_ptr<Writer> D4NFilterDriver::get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag)
{
  std::unique_ptr<Writer> writer = next->get_atomic_writer(dpp, y, nextObject(obj),
							   owner, ptail_placement_rule,
							   olh_epoch, unique_tag);

  return std::make_unique<D4NFilterWriter>(std::move(writer), this, obj, dpp, true, y);
}

void D4NFilterDriver::shutdown()
{
  if (d4n_thread_pool) {
    if(d4n_coroutine_pool) {
      d4n_coroutine_pool->stop();
    }
    if(d4n_coroutine_get_pool) {
      d4n_coroutine_get_pool->stop();
    }
    if(d4n_thread_pool) {
      d4n_thread_pool->stop();
    }
  }

  // call cancel() on the connection's executor
  if (auto *redis = std::get_if<RedisBackend>(backend.get())) {
    redis->stop();
  }

  policyDriver.reset();
  cacheDriver.reset();
  backend.reset();

  next->shutdown();
}

void D4NFilterDriver::finalize()
{
  FilterDriver::finalize();
  // close_storage() deletes this filter; release the wrapped driver and its context references too.
  delete std::exchange(next, nullptr);
}

std::unique_ptr<Object::ReadOp> D4NFilterObject::get_read_op()
{
  std::unique_ptr<ReadOp> r = next->get_read_op();
  return std::make_unique<D4NFilterReadOp>(std::move(r), this);
}

std::unique_ptr<Object::DeleteOp> D4NFilterObject::get_delete_op()
{
  std::unique_ptr<DeleteOp> d = next->get_delete_op();
  return std::make_unique<D4NFilterDeleteOp>(std::move(d), this);
}

D4NFilterObject::D4NFilterReadOp::~D4NFilterReadOp()
{
  // Release when GET completes; failed release retains the existing TTL-based cleanup.
  auto* lease = source->driver->get_lease();

  // A GET lease is held locally; release its token:
  if (const auto& held = source->read_lease; lease && held) {
    const DoutPrefix prefix(source->driver->ctx(), ceph_subsys_rgw, "D4N GET: ");
    std::ignore = lease->release(&prefix, held->resource, held->holder, held->token);
    source->read_lease.reset();
  }
}

int D4NFilterObject::D4NFilterReadOp::prepare(optional_yield y, const DoutPrefixProvider* dpp)
{
  //set a flag to show that incoming instance has no version specified
  bool is_latest_version = true;
  if (source->have_instance()) {
    is_latest_version = false; 
  }
  ldpp_dout(dpp, 10) << "D4NFilterObject::D4NFilterReadOp::" << __func__ << "(): object " << source->get_instance() << dendl;
  if (!source->attrs_read_from_cache) {
    auto result = source->lookup_cached_head(dpp, y);
    if (!result) {
      return result.error();
    }
    auto& head = *result;
    if (!head) {
      // A remote request without a versionId cannot be answered by the backend (see load_obj_state()).
      if (source->is_cache_request() || (source->is_remote_cache_request() && !source->have_instance())) {
        return -ENOENT;
      }
      if(perfcounter) {
        perfcounter->inc(l_rgw_d4n_cache_misses);
      }
      std::string head_oid_in_cache;
      rgw::sal::Attrs attrs;
      std::string version;
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): fetching head object from backend store" << dendl;
      next->params = params;
      auto ret = next->prepare(y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): next->prepare method failed, ret=" << ret << dendl;
        return ret;
      }

      params.parts_count = next->params.parts_count;
      ret = this->source->load_obj_state(dpp, y);
      if (ret < 0) {
        return ret;
      }
      attrs = source->get_attrs();
      source->set_attrs_from_obj_state(dpp, y, attrs);
      source->calculate_version(dpp, y, version, attrs);
      if (version.empty()) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
      }

      this->source->set_attr_crypt_parts(dpp, y, attrs);
      const auto result = this->source->driver->retry_transaction(dpp, y,
          [this, dpp, y, &attrs, is_latest_version](rgw::d4n::Transaction& txn) -> int {
            return this->source->set_head_block_dir_entry(
                dpp, y, attrs, is_latest_version, false, txn);
          });

      if (!result) {
        // Handle FoundationDB unknown_commit: cache-population reconciliation remains a TODO:
        if (int ret_txn = handle_transaction_result(dpp, result); ret_txn < 0)
          return ret_txn;
      }

      return 0;
    }
    if (const int ret = source->load_cached_head(dpp, std::move(*head)); ret < 0) {
      return ret;
    }
  }
  source->resolve_cached_instance();
  /*
    The following if statement handles the following:
    1. When part_num is given: if it is anything other than 1 and if source is not multipart, then return error
    2. When part_num is 0 and source is multipart
    In both the cases the head is fetched from the backend store.
  */
  if (params.part_num || (!params.part_num && source->is_multipart())) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): source->is_multipart()= " << source->is_multipart() << dendl;
    if (params.part_num) {
	ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): *(params.part_num)= " << *(params.part_num) << dendl;
    }
    if (!source->is_multipart()) {
      if (params.part_num && *(params.part_num) != 1) {
        return -ERR_INVALID_PART;
      }
    } else {
      next->params = params;
      auto ret = next->prepare(y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): next->prepare failed, ret=" << ret << dendl;
        return ret;
      }
      params.parts_count = next->params.parts_count;
      return 0;
    }
  }
  bufferlist etag_bl;
  if (get_attr(dpp, RGW_ATTR_ETAG, etag_bl, y) < 0) {
    return -EINVAL;
  }

  if (params.mod_ptr || params.unmod_ptr) {
    if (params.mod_ptr && !params.if_nomatch) {
	ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.mod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
	if (!(*params.mod_ptr < source->get_mtime())) {
	  return -ERR_NOT_MODIFIED;
	}
    }

    if (params.unmod_ptr && !params.if_match) {
	ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.unmod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
	if (*params.unmod_ptr < source->get_mtime()) {
	  return -ERR_PRECONDITION_FAILED;
	}
    }
  }

  if (params.if_match) {
    std::string if_match_str = rgw_string_unquote(params.if_match);
    ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << " ETAG: " << etag_bl.c_str() << dendl;

    if (if_match_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) != 0) {
	return -ERR_PRECONDITION_FAILED;
    }
  }
  if (params.if_nomatch) {
    std::string if_nomatch_str = rgw_string_unquote(params.if_nomatch);
    ldpp_dout(dpp, 10) << "If-No-Match: " << if_nomatch_str << " ETAG: " << etag_bl.c_str() << dendl;
    if (if_nomatch_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) == 0) {
	return -ERR_NOT_MODIFIED;
    }
  }

  if (params.lastmod) {
    *params.lastmod = source->get_mtime();
  }

  if(perfcounter) {
    perfcounter->inc(l_rgw_d4n_cache_hits);
  }

  return 0;
}

void D4NFilterObject::D4NFilterReadOp::cancel() {
  aio->drain();
}

int D4NFilterObject::D4NFilterReadOp::drain(const DoutPrefixProvider* dpp, optional_yield y) {
  auto c = aio->drain();
  int r = flush(dpp, std::move(c), y);
  std::string version = source->get_object_version();
  std::string prefix = source->get_prefix();
  for (auto it : blocks_info) {
    auto [id, ofs, len, read_ofs, read_len, is_remote] = it.second;
    if(!is_remote) {
      std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(ofs), std::to_string(len));
      source->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, oid_in_cache, rgw::d4n::RefCount::DECR, y);
    }
  }
  if (r < 0) {
    cancel();
    return r;
  }
  return 0;
}

int D4NFilterObject::D4NFilterReadOp::flush(const DoutPrefixProvider* dpp, rgw::AioResultList&& results, optional_yield y)
{
  int r = rgw::check_for_errors(results);

  if (r < 0) {
    return r;
  }

  while (!results.empty()) {
    rgw::AioResultEntry* entry_ptr = &results.front();
    results.pop_front();
    std::unique_ptr<rgw::AioResultEntry> entry(entry_ptr);
    uint64_t id = entry->id;
    completed_map.try_emplace(id, std::move(entry));
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::In flush:: " << dendl;

  while (true) {
    bufferlist bl;
    uint64_t cur_ofs;
    auto map_it = completed_map.find(offset);
    if (map_it == completed_map.end() || map_it->first != offset) {
      break;
    }
    ldpp_dout(dpp, 20) << "D4NFilterObject::In flush:: map_it->first:" << map_it->first << dendl;
    bl = std::move(map_it->second->data);
    completed_map.erase(map_it);
    cur_ofs = offset;
    std::optional<BlockMeta> block_meta;
    auto it = blocks_info.find(cur_ofs);
    if (it != blocks_info.end()) {
      block_meta = it->second;
      blocks_info.erase(it);
    }
    /* offset is the object offset of the next byte to send. A local block holds only the bytes
       sent (read_ofs, len_to_read); a remote block holds the whole block, of which only
       [read_offset, read_offset + read_len) is sent. */
    if (block_meta && block_meta->is_remote) {
      if (bl.length() < block_meta->read_offset + block_meta->read_len) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): short remote block at offset " << block_meta->offset
                          << ": got " << bl.length() << " bytes, need " << block_meta->read_offset + block_meta->read_len << dendl;
        return -EIO;
      }
      offset += block_meta->read_len;
    } else {
      offset += bl.length();
    }
    ldpp_dout(dpp, 20) << "D4NFilterObject::flush:: calling handle_data for offset: " << cur_ofs << " bufferlist length: " << bl.length() << dendl;
    if (client_cb) {
      int r;
      //We read an entire block from the remote and then send the data needed for a range request
      //and then cache the entire block locally (instead of just the range)
      if (block_meta && block_meta->is_remote) {
        r = client_cb->handle_data(bl, block_meta->read_offset, block_meta->read_len);
      } else {
        r = client_cb->handle_data(bl, 0, bl.length());
      }
      if (r < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): sending block at offset " << cur_ofs
                           << " to the client failed, ret=" << r << dendl;
        /* A local block was taken out of blocks_info above, so drain() will not release the
           reference iterate() took on it: release it here. */
        if (block_meta && !block_meta->is_remote) {
          std::string oid_in_cache = get_key_in_cache(source->get_prefix(), std::to_string(block_meta->offset), std::to_string(block_meta->len));
          source->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, oid_in_cache, rgw::d4n::RefCount::DECR, y);
        }
        return r;
      }
    }
    if (block_meta) {
      std::string version = source->get_object_version();
      std::string prefix = source->get_prefix();
      uint64_t ofs = block_meta->offset;
      uint64_t len = block_meta->len;
      bool is_remote = block_meta->is_remote;
      std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(ofs), std::to_string(len));

      if (!is_remote) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " calling update for offset: " << cur_ofs << " adjusted offset: " << ofs << " length: " << len << " oid_in_cache: " << oid_in_cache << dendl;
        ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " version stored in update method is: " << version << " " << source->get_object_version() << dendl;
        source->driver->get_policy_driver()->get_cache_policy()->update(dpp, oid_in_cache, ofs, len, version, std::nullopt, source->get_bucket()->get_owner(), source->get_bucket()->get_name(), rgw::d4n::RefCount::DECR, y, nullptr);
      }
      /* A remote block is cached locally, and for a copy (write-back) the block is also written as
         the destination's block. The two are independent: a copy whose source block came from a
         remote RGW must still write the destination block. */
      if (is_remote) {
        rgw::d4n::CacheBlock remote_block;
        remote_block.blockID = ofs;
        remote_block.size = len;
        remote_block.version = version;
        remote_block.cacheObj.objName = source->get_name();
        remote_block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();
        std::string key = get_key_in_cache(get_cache_block_prefix(source, version), std::to_string(ofs), std::to_string(len));

        rgw::sal::Attrs attrs;
        if (source->have_instance()) {
          bufferlist version_val;
          version_val.append(source->get_instance());
          attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(version_val);
        }
        bufferlist ns_val;
        ns_val.append(source->get_key().ns);
        attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(ns_val);

        /* A block read from another RGW is cached clean, whatever the directory's dirty flag. A dirty
           block is cleaned by the RGWs that wrote it (the local RGW of the PUT and, with replication,
           the remote RGW that received it dirty), each from its own cache. A copy cached by a read is
           never registered for cleaning, so a dirty local flag would never be cleared and would pin
           the block. The directory's dirty flag is left as it is (the transaction below only adds
           the local host). */
        ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " caching remote block " << key << ", version: " << version << dendl;
        int ret = source->write_if_space_available(dpp, key, bl, bl.length(), attrs, ofs, version, false /* clean */, source->get_bucket()->get_owner(), source->get_bucket()->get_name(), rgw::d4n::RefCount::NOOP, y, &remote_block);
        if (ret == 0) {
          bool version_changed = false;
          const auto result = source->driver->retry_transaction(dpp, y,
              [source = this->source, dpp, y, ofs, len, version, &version_changed](rgw::d4n::Transaction& txn) -> int {
                version_changed = false;
                rgw::d4n::CacheBlock current_block;
                current_block.blockID = ofs;
                current_block.size = len;
                current_block.version = version;
                current_block.cacheObj.objName = source->get_name();
                current_block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();

                int get_ret = source->driver->get_block_dir()->get(dpp, y, &current_block, std::ref(txn));
                if (get_ret < 0) {
                  ldpp_dout(dpp, 20) << "D4NFilterObject::flush BlockDirectory get failed with ret: " << get_ret << dendl;
                  return get_ret;
                }

                if (current_block.version != version) {
                  version_changed = true;
                  return -ECANCELED;
                }

                current_block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
                return source->driver->get_block_dir()->set(dpp, y, &current_block, std::ref(txn));
              });

          if (version_changed && rgw::d4n::rejected_with(result, -ECANCELED)) {
            ldpp_dout(dpp, 20) << "D4NFilterObject::flush object version changed; skipping local cache metadata update" << dendl;
          } else if (const int txn_ret = handle_transaction_result(dpp, result); txn_ret < 0) {
            // The block is cached; only the hostsList update failed. Do not fail the read.
            ldpp_dout(dpp, 20) << "D4NFilterObject::flush BlockDirectory transaction failed, ret: " << txn_ret << dendl;
          }
        } else {
          ldpp_dout(dpp, 0) << "D4NFilterObject::flush(): failed to cache remote block " << key << ", ret=" << ret << dendl;
        }
      }

      if (source->dest_object && source->dest_bucket) {
        /* copy object: the destination's data block directory entries are set by copy_object() */
        D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
        const std::string dest_version = d4n_dest_object->get_object_version();
        std::string key = get_key_in_cache(get_cache_block_prefix(source->dest_object, dest_version), std::to_string(ofs), std::to_string(len));

        rgw::sal::Attrs attrs;
        bufferlist dirty_val;
        dirty_val.append("1");
        attrs[RGW_CACHE_ATTR_DIRTY] = std::move(dirty_val);
        if (d4n_dest_object->have_instance()) {
          bufferlist version_val;
          version_val.append(d4n_dest_object->get_instance());
          attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(version_val);
        }
        bufferlist ns_val;
        ns_val.append(d4n_dest_object->get_key().ns);
        attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(ns_val);

        ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " writing destination block " << key << ", version: " << dest_version << dendl;
        int ret = source->write_if_space_available(dpp, key, bl, bl.length(), attrs, ofs, dest_version, true, source->dest_bucket->get_owner(), source->dest_bucket->get_name(), rgw::d4n::RefCount::NOOP, y, nullptr);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::flush(): failed to write destination block " << key << ", ret=" << ret << dendl;
          return ret; // the copy fails: copy_object() must not record a block that was not written
        }
        if (ret = source->replicate_copy_block(dpp, y, bl, ofs); ret < 0) {
          return ret;
        }
      }
    } else {
      ldpp_dout(dpp, 0) << "D4NFilterObject::flush offset not found: " << cur_ofs << dendl;
      /* A copy would commit a destination block that was never written (nor replicated). */
      if (source->dest_object && source->dest_bucket) {
        return -EIO;
      }
    }
    if (perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_hits);
    }
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::returning from flush:: " << dendl;
  return 0;
}


int D4NFilterObject::D4NFilterReadOp::process_remote_results(const DoutPrefixProvider* dpp, std::shared_ptr<TaskGroup> group, optional_yield y)
{
  if (remote_task_results.empty()) {
    return 0;
  }

  try {
    group->wait(dpp, y.get_yield_context());
    for (auto& task_result : remote_task_results) {
      if (int ret = rgw::check_for_errors(task_result->result_list); ret < 0) {
        remote_task_results.clear();
        return ret;
      }
      while (!task_result->result_list.empty()) {
        auto& entry = task_result->result_list.front();
        auto id = entry.id;
        task_result->result_list.pop_front();
        completed_map.emplace(id, std::unique_ptr<rgw::AioResultEntry>(&entry));
      }
      for (auto& meta : task_result->blocks) {
        blocks_info.emplace(
          meta.id,
          BlockMeta(meta.id, meta.offset, meta.len, meta.read_offset, meta.read_len, meta.is_remote)
        );
      }
    }
    remote_task_results.clear();
    return 0;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__
                      << "(): Error processing remote task results: "
                      << e.what() << dendl;
    remote_task_results.clear();
    return -EIO;
  }
}

int D4NFilterObject::D4NFilterReadOp::iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end,
                        RGWGetDataCB* cb, optional_yield y)
{
  //special handling in case object size is zero
  if (source->get_size() == 0) {
    return 0;
  }

  const uint64_t window_size = g_conf()->rgw_get_obj_window_size;
  std::string version = source->get_object_version();
  std::string prefix = get_cache_block_prefix(source, version);

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "prefix: " << prefix << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "oid: " << source->get_key().get_oid() << " ofs: " << ofs << " end: " << end << dendl;

  this->client_cb = cb;
  this->cb->set_client_cb(cb, dpp, &y);
  source->set_prefix(prefix);

  uint64_t max_chunk_size = std::min(g_conf()->rgw_max_chunk_size, source->get_size());
  uint64_t start_part_num = 0;
  uint64_t part_num = ofs/max_chunk_size; //part num of ofs wrt start of the object
  uint64_t adjusted_start_ofs = part_num*max_chunk_size; //in case of ranged request, adjust the start offset to the beginning of a chunk/ part
  uint64_t start_diff_ofs = ofs - adjusted_start_ofs; //difference between actual start offset and adjusted start offset
  off_t len = (end - adjusted_start_ofs) + 1;
  uint64_t num_parts = (len%max_chunk_size) == 0 ? len/max_chunk_size : (len/max_chunk_size) + 1; //calculate num parts based on adjusted offset
  uint64_t last_part_num = end/max_chunk_size;
  uint64_t adjusted_end_ofs = std::min(((last_part_num + 1)*max_chunk_size - 1), (source->get_size() - 1)); //align end offset to max_chunk_size boundary in case of ranged request
  uint64_t end_diff_ofs = adjusted_end_ofs - end; //difference between actual end offset and adjusted end offset
  uint64_t adjusted_len = (adjusted_end_ofs - adjusted_start_ofs) + 1;
  //len_to_read is the actual length read from a part/ chunk in cache, while part_len is the length of the chunk/ part in cache 
  uint64_t cost = 0, len_to_read = 0, part_len = 0;

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_start_offset: " << adjusted_start_ofs << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_end_ofs: " << adjusted_end_ofs << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_len: " << adjusted_len << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " len: " << len << dendl;

  auto group = std::make_shared<TaskGroup>(y.get_yield_context().get_executor());
  if ((params.part_num && !source->is_multipart()) || !params.part_num) {
    aio = rgw::make_throttle(window_size, y);

    ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "max_chunk_size " << max_chunk_size << " num_parts " << num_parts << dendl;

    this->offset = ofs;

    rgw::d4n::CacheBlock block;
    block.cacheObj.objName = source->get_name();
    block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();

    do {
      uint64_t id = adjusted_start_ofs, read_ofs = 0; //read_ofs is the actual offset to start reading from the current part/ chunk
      if (start_part_num == (num_parts - 1)) {
        len_to_read = adjusted_len - end_diff_ofs;
        part_len = adjusted_len;
        cost = adjusted_len;
      } else {
        len_to_read = max_chunk_size;
        cost = max_chunk_size;
        part_len = max_chunk_size;
      }
      if (start_part_num == 0) {
        len_to_read -= start_diff_ofs;
        id += start_diff_ofs;
        read_ofs = start_diff_ofs;
      }

      block.blockID = adjusted_start_ofs;
      block.size = part_len;
      block.version = version;

      ceph::bufferlist bl;
      std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(adjusted_start_ofs), std::to_string(part_len));

      ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ <<  " " << __LINE__ << "(): READ FROM CACHE: oid=" << oid_in_cache << " length to read is: " << len_to_read << " part num: " << start_part_num << 
      " read_ofs: " << read_ofs << " part len: " << part_len << dendl;

      int ret;
      auto policy = source->driver->get_policy_driver()->get_cache_policy();
      auto cache_driver = source->driver->get_cache_driver();
      auto block_dir = source->driver->get_block_dir();
      if (policy->update_refcount_if_key_exists(dpp, oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): " << __LINE__ << ": READ FROM CACHE: oid_in_cache=" << oid_in_cache << dendl;
        // Read From Cache
        auto completed = cache_driver->get_async(dpp, y, aio.get(), oid_in_cache, read_ofs, len_to_read, cost, id);
        this->blocks_info.insert(std::make_pair(id, BlockMeta{id, adjusted_start_ofs, part_len, read_ofs, len_to_read, false}));
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: flushing data for oid: " << oid_in_cache << dendl;
        auto r = flush(dpp, std::move(completed), y);
        if (r < 0) {
          process_remote_results(dpp, group, y);
          drain(dpp, y);
          ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to flush, ret=" << r << dendl;
          return r;
        }
      } else { // else - if update_refcount_if_key_exists
        int r = -1;
        size_t hostsListSize = 0;
        bool has_remote_copy = false;

        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__
                           << "(): Info: Fetching from remote cache! " << dendl;

        // Retry the complete metadata operation. The libfdb Transactor resets and reuses
        // its native transaction, with a fresh D4N transaction view for each attempt.
        const auto result = this->source->driver->retry_transaction(dpp, y,
            [dpp, y, block_dir, &block, &hostsListSize,
             &has_remote_copy, &oid_in_cache](rgw::d4n::Transaction& txn) -> int {
              // Reset state on every retry.
              hostsListSize = 0;
              has_remote_copy = false;

              int get_ret = block_dir->get(dpp, y, &block, txn);
              if (get_ret != 0) {
                // Preserve the original behavior: a failed get follows
                // the existing fallback path outside the retry helper.
                return get_ret < 0 ? get_ret : -ENOENT;
              }

              auto it = block.cacheObj.hostsList.find(
                  dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);

              if (it != block.cacheObj.hostsList.end()) {
                int remove_ret = block_dir->remove_host(
                    dpp, y, &block,
                    dpp->get_cct()->_conf->rgw_d4n_local_rgw_address,
                    txn);

                if (remove_ret < 0) {
                  ldpp_dout(dpp, 10)
                      << "D4NFilterObject::iterate:: " << __func__
                      << "(): Error: failed to remove incorrect host from "
                         "block with oid="
                      << oid_in_cache << ", ret=" << remove_ret << dendl;

                  return remove_ret;
                }
                // Some backends update only stored metadata; keep this attempt in sync.
                block.cacheObj.hostsList.erase(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
              }

              hostsListSize = block.cacheObj.hostsList.size();
              has_remote_copy = (hostsListSize > 0);
              return 0;
            });

        if (result) {
          ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__
                             << "(): hostsListSize=" << hostsListSize << dendl;

          if (has_remote_copy) { /* Remote copy */
            ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__
                               << "(): Block with oid=" << oid_in_cache
                               << " found in remote cache." << dendl;

            const auto& bucket_tenant = source->get_bucket()->get_tenant();
            std::string instance_id = "";
            if (source->have_instance()) {
              instance_id = source->get_instance();
              ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__
                                 << "(): Info: populating remote op instance ID with "
                                 << instance_id << dendl;
            }

            std::string remote_addr = *(block.cacheObj.hostsList.begin());

            // Renew lease before remote GET operation with max_ticks enforcement
            auto* lease = source->driver->get_lease();

            // A GET lease is held locally; attempt renewal before the remote read:
            if (const auto& held = source->read_lease; lease && held) {
              if (const int ret = lease->renew(dpp, held->resource, held->holder, held->token,
                                              D4N_LEASE_TTL_NANOSECONDS, num_parts); 0 > ret) {
                rgw::d4n::detail::log_message(dpp, std::source_location::current(),
                    "failed to renew lease before remote GET: rc={}{} resource={} - aborting to prevent race condition",
                    ret, -EINVAL == ret ? " (max renewals reached)" : "", held->resource);
                return -EINVAL == ret ? -ETIMEDOUT : ret;
              }
              rgw::d4n::detail::log_message<20>(dpp, std::source_location::current(),
                                         "renewed lease before remote GET: resource={}", held->resource);
            }

            if (!dpp->get_cct()->_conf->rgw_d4n_remote_async_get) {
              ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: remote_addr: " << remote_addr << dendl;
              rgw::d4n::RemoteCacheGetOp::RemoteCacheGetOpData op {
                  source->get_bucket()->get_name(),
                  source->get_name(),
                  adjusted_start_ofs,
                  part_len,
                  version,
                  block.cacheObj.dirty,
                  bucket_tenant,
                  remote_addr,
                  block.cacheObj.size,
                  instance_id
                };
              std::unique_ptr<rgw::d4n::RemoteCacheGetOp> remote_get = std::make_unique<rgw::d4n::RemoteCacheGetOp>(source->driver, op);
              auto completed = remote_get->send_and_complete_request(dpp, aio.get(), cost, id, y);
              this->blocks_info.insert(std::make_pair(id, BlockMeta{id, adjusted_start_ofs, part_len, read_ofs, len_to_read, true}));
              ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: flushing data for oid: " << oid_in_cache << dendl;
              auto r = flush(dpp, std::move(completed), y);
              if (r < 0) {
                process_remote_results(dpp, group, y);
                drain(dpp, y);
                ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to flush, ret=" << r << dendl;
                return r;
              }
            } else {
              CephContext* cct = dpp->get_cct();
              group->in_flight++;
              auto task_result = std::make_shared<RemoteTaskResult>();
              remote_task_results.push_back(task_result);
              auto executor = y.get_yield_context().get_executor();
              boost::asio::spawn(executor,
                [cct,
                task_result,
                group,
                bucket_name = source->get_bucket()->get_name(),
                obj_name = source->get_name(),
                offset = adjusted_start_ofs,
                len = part_len,
                read_offset = read_ofs,
                read_len = len_to_read,
                cost,
                id,
                start_part_num,
                num_parts,
                remote_addr,
                version,
                bucket_tenant,
                driver = source->driver,
                aio_shared = aio,
                dirty = block.cacheObj.dirty,
                objSize = block.cacheObj.size,
                instance_id = instance_id,
                this]
                (boost::asio::yield_context yield) mutable {
                optional_yield y(yield);
                std::string prefix = "async_read_from_remote_cache: ";
                auto dpp_local = std::make_shared<D4NFilterDPP>(cct, prefix);
                try {
                  auto guard = make_scope_guard([group, dpp_local]() {
                    int old_value = group->in_flight.fetch_sub(1, std::memory_order_release);
                    ldpp_dout(dpp_local.get(), 0) << "DEBUG: Task complete, in_flight was=" << old_value 
                                                    << ", now=" << (old_value - 1) << dendl;
                    if (old_value == 1 && group->timer_set.load(std::memory_order_acquire)) {
                      ldpp_dout(dpp_local.get(), 0) << "DEBUG: Last task, cancelling timer" << dendl;
                      group->signal_timer.cancel();
                    }
                  });
                  ldpp_dout(dpp_local.get(), 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: remote_addr: " << remote_addr << dendl;
                  rgw::d4n::RemoteCacheGetOp::RemoteCacheGetOpData op {
                      bucket_name,
                      obj_name,
                      offset,
                      len,
                      version,
                      dirty,
                      bucket_tenant,
                      remote_addr,
                      objSize,
                      instance_id
                    };
                  std::unique_ptr<rgw::d4n::RemoteCacheGetOp> remote_get = std::make_unique<rgw::d4n::RemoteCacheGetOp>(driver, op);
                  task_result->result_list = remote_get->send_and_complete_request(dpp_local.get(), aio_shared.get(), cost, id, y);
                  ldpp_dout(dpp_local.get(), 20) << "D4NFilterObject::iterate:: " << __func__ << "(): After send_and complete: " << dendl;
                  task_result->blocks.push_back({ id, offset, len, read_offset, read_len, true });
                  ldpp_dout(dpp_local.get(), 10)
                      << "Successfully completed remote cache get for "
                      << obj_name << dendl;
                  return 0;
                } catch (const std::exception& e) {
                  ldpp_dout(dpp_local.get(), 0)
                      << "Error in remote cache get: "
                      << e.what() << dendl;
                  return -EIO;
                }
              },
              boost::asio::detached);
            }
          } else {
            ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: draining data for oid: " << oid_in_cache << dendl;
            auto r = process_remote_results(dpp, group, y);
            if (r < 0) {
              return r;
            }
            r = drain(dpp, y);
            if (r < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to drain, ret=" << r << dendl;
              return r;
            }
            break;
          }
        } else {
          // Metadata get, host removal, or transaction commit failed.
          // Handle FoundationDB unknown_commit: report it and preserve the existing fallback.
          // Reconciliation must precede any retry of an uncertain mutation:
          const int transaction_error = handle_transaction_result(dpp, result);
          const auto result_info = describe(result);

          ldpp_dout(dpp, 5)
              << "Failed to fetch/update block for: "
              << block.cacheObj.objName
              << " blockID: " << block.blockID
              << " block size: " << block.size
              << ", status=" << std::to_underlying(result_info.status)
              << ", ret=" << transaction_error
              << ", source error=" << result_info.source_error << dendl;

          ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__
                             << "(): Info: draining data for oid: "
                             << oid_in_cache << dendl;

          auto r = process_remote_results(dpp, group, y);
          if (r < 0) {
            return r;
          }

          r = drain(dpp, y);
          if (r < 0) {
            ldpp_dout(dpp, 10)
                << "D4NFilterObject::iterate:: " << __func__
                << "(): Error: failed to drain, ret=" << r << dendl;
            return r;
          }
          break;
        }
      } //end - else
      if (start_part_num == (num_parts - 1)) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: draining data for oid: " << oid_in_cache << dendl;
        auto r = process_remote_results(dpp, group, y);
        if (r < 0) {
          return r;
        }
        return drain(dpp, y);
      } else {
        adjusted_start_ofs += max_chunk_size;
      }

      start_part_num += 1;
      adjusted_len -= max_chunk_size;
    } while (start_part_num < num_parts);
  }

  if (source->cache_request) {
    return -ENOENT;
  }

  /* A block that no cache holds (or whose directory lookup failed) is read from the backend. A dirty
     HEAD's version may not be in the backend yet: the backend would return the object that version
     replaced, which would be sent to the client and cached as this version's blocks. */
  if (source->head_dirty) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: block at offset " << adjusted_start_ofs
                      << " of dirty version " << version << " of " << source->get_name()
                      << " is not in any cache; it cannot be read from the backend" << dendl;
    return -EIO;
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Fetching object from backend store" << dendl;

  Attrs obj_attrs;
  if (source->has_attrs()) {
    obj_attrs = source->get_attrs();
  }

  this->cb->set_start_ofs(0 == start_part_num ? start_diff_ofs : 0);
  this->cb->set_len(end - std::max<std::uint64_t>(ofs, adjusted_start_ofs) + 1);
  this->cb->set_adjusted_start_ofs(adjusted_start_ofs);
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): adjusted_start_ofs: " << adjusted_start_ofs << " end: " << end << dendl;
  auto r = next->iterate(dpp, adjusted_start_ofs, adjusted_end_ofs, this->cb.get(), y);
  //calculate the number of blocks read from backend store, and increment the perfcounter using that
  if(perfcounter) {
    uint64_t len_to_read_from_store = ((adjusted_end_ofs - adjusted_start_ofs) + 1);
    uint64_t num_blocks = (len_to_read_from_store%max_chunk_size) == 0 ? len_to_read_from_store/max_chunk_size : (len_to_read_from_store/max_chunk_size) + 1;
    perfcounter->inc(l_rgw_d4n_cache_misses, num_blocks);
  }
  
  if (r < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to fetch object from backend store, ret=" << r << dendl;
    return r;
  }

  /* Copy params out of next */
  params = next->params;
  return this->cb->flush_last_part();

}

int D4NFilterObject::D4NFilterReadOp::get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y)
{
  rgw::sal::Attrs& attrs = source->get_attrs();
  if (attrs.empty()) {
    auto ret = source->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Error: failed to fetch attrs, ret=" << ret << dendl;
      return ret;
    }
    //get_obj_attrs() calls set_attrs() internally, hence get_attrs() can be invoked to get the latest attrs.
    attrs = source->get_attrs();
  }
  auto it = attrs.find(name);
  if (it == attrs.end()) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Attribute value NOT found for attr name= " << name << dendl;
    return next->get_attr(dpp, name, dest, y);
  }

  dest = it->second;
  return 0;
}

/* What the cache writes need, the same for every chunk of a read: set up on the first chunk. */
void D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::init_cache_write_state()
{
  CacheWriteState& st = cache_state.emplace();
  st.policy = filter->get_policy_driver()->get_cache_policy();
  st.version = source->get_object_version();
  st.prefix = source->get_prefix();
  st.owner = source->get_bucket()->get_owner();
  st.bucket_name = source->get_bucket()->get_name();

  st.block.cacheObj.objName = source->get_name();
  st.block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();
  st.block.cacheObj.creationTime = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(source->get_mtime().time_since_epoch()).count());
  st.block.version = st.version; //data block directory key includes the version

  /* Destination blocks of a write-back copy hold new data that is not in the backend yet. They are
     written dirty, so that eviction skips them and a restart restores them as dirty. Their directory
     entries are set by copy_object(), which also adds the object to the cleaning cycle. */
  st.copy_dest = source->dest_object && source->dest_bucket;
  if (st.copy_dest) {
    D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
    st.dest_version = d4n_dest_object->get_object_version();
    st.dest_prefix = get_cache_block_prefix(source->dest_object, st.dest_version);
    st.dest_owner = source->dest_bucket->get_owner();
    st.dest_bucket_name = source->dest_bucket->get_name();
    bufferlist dirty_val;
    dirty_val.append("1");
    st.dest_attrs[RGW_CACHE_ATTR_DIRTY] = std::move(dirty_val);
    if (d4n_dest_object->have_instance()) {
      bufferlist version_val;
      version_val.append(d4n_dest_object->get_instance());
      st.dest_attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(version_val);
    }
    bufferlist ns_val;
    ns_val.append(d4n_dest_object->get_key().ns);
    st.dest_attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(ns_val);
  }

  ldpp_dout(dpp, 20) << "D4NFilterGetCB::" << __func__ << "(): version: " << st.version
                     << (st.copy_dest ? ", copy destination version: " + st.dest_version : std::string()) << dendl;
}

/* Caches one chunk read from the backend, at adjusted_start_ofs. The source block is cached clean
   (a failure only costs a future cache hit). For a write-back copy the destination block is written
   dirty and replicated; a failure fails the copy, since copy_object() would otherwise record a block
   that was never written. */
int D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::cache_chunk(const bufferlist& data)
{
  if (!cache_state) {
    init_cache_write_state();
  }
  const CacheWriteState& st = *cache_state;
  const uint64_t ofs = adjusted_start_ofs;
  const std::string ofs_str = std::to_string(ofs);
  const std::string len_str = std::to_string(data.length());
  adjusted_start_ofs += data.length();

  std::string oid = get_key_in_cache(st.prefix, ofs_str, len_str);
  if (!st.policy->exist_key(oid)) {
    int ret = source->write_if_space_available(dpp, oid, data, data.length(), Attrs{}, ofs, st.version, false /* clean */,
                                               st.owner, st.bucket_name, rgw::d4n::RefCount::NOOP, *y, nullptr);
    if (ret == 0) {
      rgw::d4n::CacheBlock block = st.block;
      block.blockID = ofs;
      block.size = data.length();
      blocks.emplace_back(std::move(block));
    } else {
      ldpp_dout(dpp, 10) << "D4NFilterGetCB::" << __func__ << "(): failed to write block " << oid << ", ret=" << ret << dendl;
    }
  }

  if (st.copy_dest) {
    std::string dest_oid = get_key_in_cache(st.dest_prefix, ofs_str, len_str);
    int ret = source->write_if_space_available(dpp, dest_oid, data, data.length(), st.dest_attrs, ofs, st.dest_version, true /* dirty */,
                                               st.dest_owner, st.dest_bucket_name, rgw::d4n::RefCount::NOOP, *y, nullptr);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterGetCB::" << __func__ << "(): failed to write destination block " << dest_oid << ", ret=" << ret << dendl;
      return ret;
    }
    if (ret = source->replicate_copy_block(dpp, *y, data, ofs); ret < 0) {
      return ret;
    }
  }

  return 0;
}

int D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::flush_last_part()
{
  if (len != len_sent) {
    return -EIO;
  }
  if (!write_to_cache) {
    return 0;
  }
  if (0 < bl_rem.length()) {
    if (const int ret = cache_chunk(bl_rem); 0 > ret) {
      return ret;
    }
    bl_rem.clear();
  }
  if (!cache_state) {
    return 0; // nothing was cached
  }

  /* Clean read-cache entries: new entries are created clean, existing entries keep their dirty flag.
     The destination entries of a copy are set by copy_object(). The body has already been sent, so a
     failure is only logged; without the entries, peers cannot find this RGW's copy, but local reads
     still hit through the cache policy. */
  if (const int ret = source->update_data_block_dir_entries(dpp, *y, blocks, cache_state->version, std::nullopt,
                                                            "D4NFilterGetCB"); ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterGetCB::" << __func__ << "(): failed to update data block directory entries for "
                      << source->get_name() << ", ret=" << ret << dendl;
  }
  return 0;
}

int D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::handle_data(
    bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  if (0 > bl_ofs || 0 > bl_len || std::cmp_less(bl.length(), bl_ofs) ||
      std::cmp_less(bl.length() - bl_ofs, bl_len)) {
    return -EINVAL;
  }

  const auto skipped = std::min<std::uint64_t>(start_ofs, bl_len);
  const auto count = std::min<std::uint64_t>(bl_len - skipped, len - len_sent);
  if (0 < count && client_cb) {
    if (const int ret = client_cb->handle_data(bl, bl_ofs + skipped, count); 0 > ret) {
      return ret;
    }
  }
  start_ofs -= skipped;
  len_sent += count;

  if (!write_to_cache) {
    return 0;
  }
  const std::uint64_t chunk_size = dpp->get_cct()->_conf->rgw_max_chunk_size;
  if (0 == chunk_size) {
    return -EINVAL;
  }

  // A whole aligned chunk needs no additional buffer-list nodes.
  if (0 == bl_rem.length() && 0 == bl_ofs && std::cmp_equal(chunk_size, bl_len) &&
      std::cmp_equal(bl_len, bl.length())) {
    return cache_chunk(bl);
  }

  auto incoming = bl.cbegin(bl_ofs);
  auto remaining = static_cast<std::uint64_t>(bl_len);
  while (0 < remaining) {
    const auto amount = std::min(chunk_size - bl_rem.length(), remaining);
    // Bufferlist-to-bufferlist copies retain buffer references rather than copying payload bytes.
    incoming.copy(amount, bl_rem);
    remaining -= amount;
    if (chunk_size == bl_rem.length()) {
      if (const int ret = cache_chunk(bl_rem); 0 > ret) {
        return ret;
      }
      bl_rem.clear();
    }
  }

  return 0;
}

int D4NFilterObject::D4NFilterDeleteOp::send_remote_delete(const DoutPrefixProvider* dpp,
                                                           optional_yield y,
                                                           const std::string& version,
                                                           bool objDirty,
                                                           const std::string& dm_version,
                                                           ceph::real_time dm_mtime)
{
  const auto& bucket_tenant = source->get_bucket()->get_tenant();
  std::string remote_addr = dpp->get_cct()->_conf->rgw_d4n_remote_cache_address;

  if (remote_addr.empty()) {
    return 0;
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): sending remote delete to " << remote_addr << dendl;

  rgw::d4n::RemoteCacheDeleteOp::RemoteCacheDeleteOpData op {
    source->get_bucket()->get_name(),
    source->get_name(), // the S3 object name, not the HEAD's directory name ("_" + name for a name starting with "_")
    0,
    0,
    version,
    objDirty,
    bucket_tenant,
    remote_addr,
    source->get_size()
  };

  // Pass delete marker version if one was created
  op.delete_marker_version = dm_version;
  if (!dm_version.empty()) {
    op.delete_marker_mtime = std::to_string(
        std::chrono::duration_cast<std::chrono::nanoseconds>(dm_mtime.time_since_epoch()).count());
  }

  std::unique_ptr<rgw::d4n::RemoteCacheDeleteOp> remote_delete =
    std::make_unique<rgw::d4n::RemoteCacheDeleteOp>(source->driver, op);

  int ret = remote_delete->send_and_complete_request(dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__
                      << "(): send_and_complete_request failed for remote cache: "
                      << remote_addr << " ret= " << ret << dendl;
    return ret;
  }

  return 0;
}

int D4NFilterObject::D4NFilterDeleteOp::drop_clean_null_head(const DoutPrefixProvider* dpp,
                                                              optional_yield y,
                                                              rgw::d4n::Transaction& txn)
{
  /* set_head_block_dir_entry() writes "_:null_<name>" (and "_:<version>_<name>") for clean
     objects too. A simple delete in a suspended bucket replaces the null version on the backend
     with a null delete marker, so these entries would keep serving the old data to
     GET ?versionId=null. A dirty null version is left alone: its cleanup belongs to the cleaner. */
  auto blockDir = source->driver->get_block_dir();
  rgw::d4n::CacheBlock null_head {
    .cacheObj = {
      .objName = get_versioned_head_block_name("null", source->get_name()),
      .bucketName = source->get_bucket()->get_bucket_id(),
    },
    .blockID = 0,
    .size = 0,
  };
  int ret = blockDir->get(dpp, y, &null_head, std::ref(txn));
  if (ret == -ENOENT) {
    return 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get null head, ret=" << ret << dendl;
    return ret;
  }
  if (null_head.cacheObj.dirty) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): null version is dirty, leaving it, version="
                       << null_head.version << dendl;
    return 0;
  }
  const std::string null_version = null_head.version;
  if ((ret = blockDir->del(dpp, y, &null_head, std::ref(txn))) < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete null head, ret=" << ret << dendl;
    return ret;
  }
  if (!null_version.empty()) {
    null_head.cacheObj.objName = get_versioned_head_block_name(null_version, source->get_name());
    if ((ret = blockDir->del(dpp, y, &null_head, std::ref(txn))) < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete null version alias, ret=" << ret << dendl;
      return ret;
    }
  }
  return 0;
}

int D4NFilterObject::D4NFilterDeleteOp::update_directory_entries(const DoutPrefixProvider* dpp,
                                                                  optional_yield y,
                                                                  rgw::d4n::Transaction& txn,
                                                                  bool objDirty,
                                                                  const std::string& version,
                                                                  const std::string& objName,
                                                                  rgw::d4n::CacheBlock& block)
{
  auto blockDir = source->driver->get_block_dir();
  auto objDir = source->driver->get_obj_dir();
  auto bucketDir = source->driver->get_bucket_dir();
  int ret = 0;

  // Versioned buckets
  if (source->get_bucket()->versioned()) {
    /* set_head_block_dir_entry() also writes "_:<version>_<name>" for null-instance objects and
       when versioning is suspended. Remove it with the head it aliases, or it outlives the object:
       HEADs are never evicted, and do_writeback() reads this entry to decide whether a dirty
       version is still live. For a real instance it is the instance entry itself (deleted twice
       here, which is harmless). */
    const bool has_ver_alias = source->get_instance() == "null" || !source->get_bucket()->versioning_enabled();

    /* 1. clean objects - no latest head entry as latest entry to be retrieved from backend now
        hence delete only versioned head object */
    if (!objDirty && !source->is_cache_request()) {
      if (source->have_instance()) {
        if ((ret = blockDir->del(dpp, y, &block, txn)) < 0) {
          ldpp_dout(dpp, 0) << "Failed to delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
          return ret;
        }
      }
      /* if versioning is suspended, we might have a latest head entry created from when bucket was non-versioned
          don't return error as that could already be deleted by set_head_block_dir_entry */
      if (!source->get_bucket()->versioning_enabled()) {
        block.cacheObj.objName = objName;
        if ((ret = blockDir->del(dpp, y, &block, txn)) < 0) {
          ldpp_dout(dpp, 0) << "Failed to delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
        }
      }
      if (has_ver_alias) {
        rgw::d4n::CacheBlock version_block = block;
        version_block.cacheObj.objName = get_versioned_head_block_name(block.version, source->get_name());
        if ((ret = blockDir->del(dpp, y, &version_block, std::ref(txn))) < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 0) << "Failed to delete version-specific head object in block directory for: "
                            << version_block.cacheObj.objName << ", ret=" << ret << dendl;
          return ret;
        }
      }
      if (!source->have_instance() && !source->get_bucket()->versioning_enabled()) {
        if ((ret = drop_clean_null_head(dpp, y, txn)) < 0) {
          return ret;
        }
      }
    } else if (objDirty || source->is_cache_request()) { //2. dirty objects - delete version if given and correctly promote latest version if needed (delete markers for simple requests are created by delete_obj())
      // delete_obj() creates the delete marker for a simple delete and does not call this method.
      if (block.cacheObj.objName == objName) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): ERROR: simple delete of a dirty object reached "
                          << "update_directory_entries; delete marker must be created by delete_obj()" << dendl;
        return -EINVAL;
      }

      // Lambda: Delete or tombstone a block based on dirty status
      auto delete_or_tombstone = [&](rgw::d4n::CacheBlock* blk, const char* desc) -> int {
        if (objDirty) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): tombstoning " << desc << dendl;
          blk->invalid = true;
          return blockDir->set(dpp, y, blk, txn);
        } else {
          return blockDir->del(dpp, y, blk, txn);
        }
      };

      rgw::d4n::CacheBlock latest_block = block;
      latest_block.cacheObj.objName = objName;
      ret = blockDir->get(dpp, y, &latest_block, txn);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get latest entry, ret=" << ret << dendl;
        return ret;
      }

      // Version-specific delete
      rgw::d4n::CacheObj dir_obj = {
        .objName = source->get_name(),
        .bucketName = source->get_bucket()->get_bucket_id(),
      };

      // Check if deleting latest version
      if (latest_block.version == block.version) {
        std::vector<rgw::d4n::CacheObjectVersion> obj_versions;
        std::string continuation_token;
        ret = objDir->list_versions(dpp, y, source->get_bucket()->get_bucket_id(), source->get_name(), "", 2, obj_versions, continuation_token, txn);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to list versions, ret=" << ret << dendl;
          return ret;
        }

        // Promote second-latest if exists
        if (obj_versions.size() == 2) {
          rgw::d4n::CacheBlock version_block = latest_block;
          version_block.cacheObj.objName = get_versioned_head_block_name(obj_versions[1].version, source->get_name());
          ret = blockDir->get(dpp, y, &version_block, txn);
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get versioned entry, ret=" << ret << dendl;
            return ret; // returning 0 would commit a partial delete
          }

          version_block.cacheObj.objName = latest_block.cacheObj.objName;
          ret = blockDir->set(dpp, y, &version_block, txn);
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to promote version, ret=" << ret << dendl;
            return ret; // returning 0 would commit a partial delete
          }

          // Update bucket directory for promoted version (FDB only)
          if (source->driver->uses_fdb()) {
            std::optional<rgw::d4n::CacheObject> promoted_params = rgw::d4n::CacheObject{
              .objName = source->get_name(),
              .bucketId = source->get_bucket()->get_bucket_id(),
              .etag = obj_versions[1].etag,
              .size = obj_versions[1].size,
              .creationTime = obj_versions[1].creationTime,
              .deleteMarker = obj_versions[1].deleteMarker
            };
            ret = bucketDir->add_object(dpp, y, source->get_bucket()->get_bucket_id(), source->get_name(), promoted_params, txn);
            if (ret < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to update bucket directory, ret=" << ret << dendl;
              return ret;
            }
          }
        } else {
          // No more versions - delete latest block and remove from bucket
          ret = delete_or_tombstone(&latest_block, "latest entry");
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete/tombstone latest, ret=" << ret << dendl;
            return ret;
          }

          ret = bucketDir->remove_object(dpp, y, source->get_bucket()->get_bucket_id(), source->get_name(), txn);
          if (ret < 0 && ret != -ENOENT) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to remove object from bucket, ret=" << ret << dendl;
            return ret;
          }
        }
      }

      // Delete/tombstone the version-specific alias (null instance or versioning suspended)
      if (has_ver_alias) {
        rgw::d4n::CacheBlock version_block = block;
        version_block.cacheObj.objName = get_versioned_head_block_name(block.version, source->get_name());
        ret = delete_or_tombstone(&version_block, "versioned entry");
        if (ret < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete/tombstone versioned entry, ret=" << ret << dendl;
          return ret;
        }
      }
      // Delete/tombstone versioned entry
      ret = delete_or_tombstone(&block, "versioned entry");
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete/tombstone versioned entry, ret=" << ret << dendl;
        return ret;
      }

      // Remove from version list
      ret = objDir->remove_version(dpp, y, dir_obj.bucketName, dir_obj.objName, source->get_instance(), txn);
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to remove version, ret=" << ret << dendl;
        return ret;
      }
    }
  }

  // Non-versioned buckets
  if (!source->get_bucket()->versioned()) {
    // For dirty objects: tombstone, for clean objects: delete.
    // No GET lease check is needed here: tombstoning does not remove data, and do_delete()
    // defers the actual removal of a dirty object while a GET lease is active.
    if (objDirty) {
      block.invalid = true;
      ret = blockDir->set(dpp, y, &block, txn);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to tombstone HEAD, ret=" << ret << dendl;
        return ret;
      }

      // Tombstone null block
      if (block.cacheObj.objName == objName) {
        block.cacheObj.objName = get_versioned_head_block_name("null", source->get_name());
      } else {
        block.cacheObj.objName = objName; // latest HEAD name ("_" prefixed for names starting with '_')
      }
      block.invalid = true;
      ret = blockDir->set(dpp, y, &block, txn);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to tombstone null HEAD, ret=" << ret << dendl;
        return ret;
      }

      // Tombstone version-specific head block
      block.cacheObj.objName = get_versioned_head_block_name(version, source->get_name());
      block.invalid = true;
      if ((ret = blockDir->set(dpp, y, &block, txn)) < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to tombstone version-specific HEAD, ret=" << ret << dendl;
        return ret;
      }
    } else {
      // Clean object: delete immediately
      ret = blockDir->del(dpp, y, &block, txn);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete HEAD, ret=" << ret << dendl;
        return ret;
      }

      // Delete null block
      if (block.cacheObj.objName == objName) {
        block.cacheObj.objName = get_versioned_head_block_name("null", source->get_name());
      } else {
        block.cacheObj.objName = objName; // latest HEAD name ("_" prefixed for names starting with '_')
      }
      ret = blockDir->del(dpp, y, &block, txn);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete null HEAD, ret=" << ret << dendl;
        return ret;
      }

      // Delete version-specific head block
      rgw::d4n::CacheBlock ver_head {
        .cacheObj = {
          .objName = get_versioned_head_block_name(version, source->get_name()),
          .bucketName = source->get_bucket()->get_bucket_id(),
        },
        .blockID = 0,
        .size = 0,
      };
      if ((ret = blockDir->del(dpp, y, &ver_head, txn)) < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete version-specific HEAD, ret=" << ret << dendl;
      }
    }

    // For dirty objects: remove from version list and bucket directory
    if (objDirty || source->is_cache_request()) {
      rgw::d4n::CacheObj dir_obj = {
        .objName = source->get_name(),
        .bucketName = source->get_bucket()->get_bucket_id(),
      };

      ret = objDir->remove_version(dpp, y, dir_obj.bucketName, dir_obj.objName, "null", txn);
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to remove null version, ret=" << ret << dendl;
        return ret;
      }

      ret = bucketDir->remove_object(dpp, y, source->get_bucket()->get_bucket_id(), source->get_name(), txn);
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to remove object from bucket, ret=" << ret << dendl;
        return ret;
      }
    }
  }

  return 0;
}

/* Delete marker creation for dirty objects.
   The work is split so that only directory writes happen inside a retried transaction:
     1. make_delete_marker_spec()   - fix version, instance, mtime and attrs once
     2. put_delete_marker_head()    - write the head to the local cache before the commit, so that a
                                      crash after the commit still leaves a local copy to write back
        send_remote_delete()        - (delete_obj) replicate to the remote RGW, also before the commit
     3. stage_delete_marker_dir()   - set the head block directory entries (inside the transaction)
     4. track_delete_marker()       - register with the cache policy, once, after the commit
   remove_delete_marker_head() undoes step 2 if the transaction does not commit. */
D4NFilterObject::ObjectSnapshot D4NFilterObject::snapshot_object()
{
  return ObjectSnapshot{
    .instance = this->get_instance(),
    .version = this->version,
    .delete_marker_version = this->delete_marker_version,
    .delete_marker = this->delete_marker,
    .mtime = this->get_mtime(),
    .size = this->get_size(),
    .accounted_size = this->get_accounted_size(),
  };
}

void D4NFilterObject::restore_object(const ObjectSnapshot& s)
{
  if (s.instance.empty()) {
    this->clear_instance();
  } else {
    this->set_instance(s.instance);
  }
  this->version = s.version;
  this->delete_marker_version = s.delete_marker_version;
  this->delete_marker = s.delete_marker;
  ceph::real_time mtime = s.mtime;
  this->set_mtime(mtime);
  this->set_obj_size(s.size);
  this->set_accounted_size(s.accounted_size);
}

void D4NFilterObject::apply_delete_marker_state(const DeleteMarkerSpec& spec)
{
  this->delete_marker = true;
  this->version = spec.version;
  this->set_instance(spec.instance);
  ceph::real_time mtime = spec.mtime;
  this->set_mtime(mtime);
  this->set_accounted_size(0); //setting 0 as this is a delete marker
  this->set_obj_size(0); // setting 0 as this is a delete marker
}

void D4NFilterObject::set_delete_marker_mtime(const DoutPrefixProvider* dpp, const std::string& ns)
{
  auto parsed = ceph::parse<uint64_t>(ns);
  if (!parsed) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): ignoring invalid delete marker mtime '" << ns << "'" << dendl;
    delete_marker_mtime.reset();
    return;
  }
  delete_marker_mtime = ceph::real_time(std::chrono::nanoseconds(*parsed));
}

void D4NFilterObject::set_remote_mtime(const DoutPrefixProvider* dpp, const std::string& ns)
{
  auto parsed = ceph::parse<uint64_t>(ns);
  if (!parsed) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): ignoring invalid object mtime '" << ns << "'" << dendl;
    remote_mtime.reset();
    return;
  }
  remote_mtime = ceph::real_time(std::chrono::nanoseconds(*parsed));
}

D4NFilterObject::DeleteMarkerSpec
D4NFilterObject::make_delete_marker_spec(const DoutPrefixProvider* dpp, optional_yield y,
                                         const std::string& forced_version,
                                         std::optional<ceph::real_time> forced_mtime)
{
  DeleteMarkerSpec spec;
  if (!forced_version.empty()) {
    // On the remote RGW (or when the caller has already minted the version), reuse it so
    // the same delete marker version exists on both RGWs.
    spec.version = forced_version;
  } else {
    char buf[OBJ_INSTANCE_LEN + 1];
    gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf, OBJ_INSTANCE_LEN);
    spec.version = buf;
  }
  if (this->get_bucket()->versioned() && !this->get_bucket()->versioning_enabled()) { //if versioning is suspended
    spec.instance = "null";
  } else {
    spec.instance = spec.version;
  }
  // On the remote RGW, use the local RGW's mtime so that both copies (and whichever RGW writes
  // the delete marker back) agree on it.
  spec.mtime = forced_mtime ? *forced_mtime : real_clock::now();

  // The attrs are derived from object state, so build them with the delete marker state
  // applied, then restore the caller's state: this method must leave `this` unchanged.
  const auto saved = snapshot_object();
  apply_delete_marker_state(spec);
  this->set_attrs_from_obj_state(dpp, y, spec.attrs, true);
  bufferlist bl_val;
  bl_val.append(std::to_string(true));
  spec.attrs[RGW_CACHE_ATTR_DELETE_MARKER] = std::move(bl_val);
  spec.cache_key = get_cache_block_prefix(this, spec.version);
  restore_object(saved);

  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): delete marker version: " << spec.version
                     << " instance: " << spec.instance << " key: " << spec.cache_key << dendl;
  return spec;
}

int D4NFilterObject::put_delete_marker_head(const DoutPrefixProvider* dpp, optional_yield y,
                                            const DeleteMarkerSpec& spec)
{
  bufferlist bl; // a delete marker head has no data
  int ret = write_if_space_available(dpp, spec.cache_key, bl, bl.length(), spec.attrs, 0, spec.version, true,
                                     this->get_bucket()->get_owner(),
                                     this->get_bucket()->get_name(), rgw::d4n::RefCount::NOOP, y, nullptr,
                                     /*update_policy=*/false);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Write failed for key=" << spec.cache_key
                      << ", ret=" << ret << dendl;
  }
  return ret;
}

void D4NFilterObject::remove_delete_marker_head(const DoutPrefixProvider* dpp, optional_yield y,
                                                const DeleteMarkerSpec& spec)
{
  int ret = driver->get_cache_driver()->delete_data(dpp, spec.cache_key, y);
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to remove uncommitted delete marker head, key="
                      << spec.cache_key << ", ret=" << ret << dendl;
  }
}

int D4NFilterObject::stage_delete_marker_dir(const DoutPrefixProvider* dpp, optional_yield y,
                                             const DeleteMarkerSpec& spec, rgw::d4n::Transaction& txn,
                                             std::string& replaced_version)
{
  replaced_version.clear();
  // A null delete marker (versioning suspended) replaces the null version, as a null PUT does.
  if ("null" == spec.instance) {
    std::string old_version;
    bool old_dirty = false;
    if (int ret = replace_null_version(dpp, y, txn, spec.version, "D4NFilterObject", old_version, old_dirty); ret < 0) {
      return ret;
    }
    if (old_dirty) {
      replaced_version = std::move(old_version);
    }
  }
  // set_head_block_dir_entry() reads the object's instance, version and mtime. The caller restores the original
  // state at the start of every attempt, so this has no effect on a replay.
  apply_delete_marker_state(spec);
  rgw::sal::Attrs attrs = spec.attrs; // set_head_block_dir_entry() takes a non-const reference
  int ret = this->set_head_block_dir_entry(dpp, y, attrs, true, true, std::ref(txn));
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
  }
  return ret;
}

void D4NFilterObject::track_delete_marker(const DoutPrefixProvider* dpp, optional_yield y,
                                          const DeleteMarkerSpec& spec)
{
  auto policy = driver->get_policy_driver()->get_cache_policy();
  const rgw_owner owner = this->get_bucket()->get_owner();
  policy->update(dpp, spec.cache_key, 0, 0, spec.version, true, owner, this->get_bucket()->get_name(),
                 rgw::d4n::RefCount::NOOP, y, nullptr);
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): key=" << spec.cache_key << dendl;
  std::string objEtag;
  policy->update_dirty_object(dpp, spec.cache_key, spec.version, true, 0, spec.mtime, owner, objEtag,
                              this->get_bucket()->get_name(), this->get_bucket()->get_bucket_id(),
                              this->get_key(), rgw::d4n::RefCount::NOOP, y);
}

int D4NFilterObject::delete_marker_in_directory(const DoutPrefixProvider* dpp, optional_yield y,
                                                const DeleteMarkerSpec& spec)
{
  // set_head_block_dir_entry() writes "_:<version>_<name>" for every delete marker: it is the
  // instance entry when versioning is enabled, and the version-specific entry when suspended.
  rgw::d4n::CacheBlock blk {
    .cacheObj = {
      .objName = get_versioned_head_block_name(spec.version, this->get_name()),
      .bucketName = this->get_bucket()->get_bucket_id(),
    },
    .blockID = 0,
    .size = 0,
  };
  int ret = driver->get_block_dir()->get(dpp, y, &blk, std::nullopt);
  if (ret == -ENOENT) {
    return 0;
  }
  if (ret < 0) {
    return ret;
  }
  return (blk.deleteMarker && blk.version == spec.version) ? 1 : 0;
}

int D4NFilterObject::version_head_absent_in_directory(const DoutPrefixProvider* dpp, optional_yield y,
                                                      const std::string& version)
{
  /* "_:<version>_<name>" is the instance entry for a real instance, and the version-specific alias
     otherwise. The version is unique, so this entry tells whether an uncertain commit landed:
       - a delete tombstones (dirty) or removes (clean) it: absent means the delete was applied
         (a missing or tombstoned entry may also come from a concurrent delete of the same version;
         the object is deleted either way). A PUT writes a different version's key, so it cannot
         make this entry live again;
       - a PUT or copy (commit_head_block_dir_entry()) creates it: live means the commit was applied. */
  rgw::d4n::CacheBlock blk {
    .cacheObj = {
      .objName = get_versioned_head_block_name(version, this->get_name()),
      .bucketName = this->get_bucket()->get_bucket_id(),
    },
    .blockID = 0,
    .size = 0,
  };
  int ret = driver->get_block_dir()->get(dpp, y, &blk, std::nullopt);
  if (ret == -ENOENT) {
    return 1;
  }
  if (ret < 0) {
    return ret;
  }
  return blk.invalid ? 1 : 0;
}

int D4NFilterObject::D4NFilterDeleteOp::delete_obj(const DoutPrefixProvider* dpp,
                                                   optional_yield y, uint32_t flags)
{

  rgw::sal::Attrs attrs;
  std::string head_oid_in_cache;
  rgw::d4n::CacheBlock block;
  const bool cache_request = source->cache_request;
  std::string objName = source->get_name();
  bool remote_cache_request = source->is_remote_cache_request();
  bool objDirty = false;
  std::string version;
  bool delete_marker_created = false;

  // Retry the directory transaction through its owning backend.
  bool head_missing = false;
  bool remote_delete_marker_requested = false;
  // Version of the head found by the last attempt; update_directory_entries() modifies `block`.
  std::string head_version;
  bool head_is_delete_marker = false;
  // The dirty null version a null delete marker replaces (versioning suspended), set by the last attempt.
  std::string replaced_null_version;

  /* Delete marker creation must be safe to retry:
     - every attempt starts from the object state the request arrived with (orig_snapshot), because
       staging a delete marker changes the object's instance, version, mtime and size;
     - the delete marker's version, mtime and attrs are decided once (dm_spec), so every attempt
       writes the same directory entries;
     - the local head is written outside the transaction, before the commit that needs it, and is
       removed again unless the delete marker commits; the cache policy is told about it only once,
       after the commit.
     Whether a delete marker is needed depends on the object being dirty, which is only known
     reliably inside the transaction. So the transaction decides: if a delete marker is needed and
     its head has not been written yet, the attempt stops with STAGE_DELETE_MARKER before writing
     anything, the head is written, and the transaction runs once more. Clean deletes never write a
     local head; dirty simple deletes pay one extra, read-only, aborted transaction. */
  constexpr int STAGE_DELETE_MARKER = -ERESTART;
  const auto orig_snapshot = source->snapshot_object();
  std::optional<DeleteMarkerSpec> dm_spec;
  bool need_dm_stage = false;
  bool dm_keep_local = false;
  auto dm_rollback = make_scope_guard([&]() {
    if (dm_spec && !dm_keep_local) {
      source->remove_delete_marker_head(dpp, y, *dm_spec);
    }
  });

  auto attempt = [this, dpp, y, cache_request, remote_cache_request, &orig_snapshot, &dm_spec, &need_dm_stage, &attrs, &head_oid_in_cache, &block, &objDirty, &version, &objName, &delete_marker_created, &head_missing, &remote_delete_marker_requested, &head_version, &head_is_delete_marker, &replaced_null_version](rgw::d4n::Transaction& txn) -> int {
        source->restore_object(orig_snapshot);
        attrs.clear();
        head_oid_in_cache.clear();
        version.clear();
        block = {};
        objDirty = false;
        head_missing = false;
        remote_delete_marker_requested = false;
        delete_marker_created = false;
        need_dm_stage = false;
        head_version.clear();
        head_is_delete_marker = false;
        replaced_null_version.clear();

        const int head_ret = source->check_head_exists_in_cache_get_oid(
            dpp, head_oid_in_cache, block, y, txn);
        if (head_ret < 0) {
          return head_ret;
        }
        head_version = block.version;
        head_is_delete_marker = block.deleteMarker;

        // Clean versioned objects have no latest cache head. A suspended DELETE must
        // still invalidate their cached null instance before delegating to the backend.
        if (!block.cacheObj.dirty && !cache_request && !remote_cache_request && !source->have_instance() &&
            source->get_bucket()->versioned() && !source->get_bucket()->versioning_enabled()) {
          auto *directory = source->driver->get_block_dir();
          rgw::d4n::CacheBlock null_head {
            .cacheObj = {
              .objName = get_versioned_head_block_name("null", source->get_name()),
              .bucketName = source->get_bucket()->get_bucket_id()
            },
            .blockID = 0,
            .size = 0
          };
          auto found = directory->find(dpp, y, null_head, txn);
          if (!found) {
            return found.error();
          }
          if (const auto& cached = *found; cached && !cached->cacheObj.dirty) {
            if (const int ret = directory->del(dpp, y, &null_head, txn); 0 > ret) {
              return ret;
            }
          }
        }

        if (head_ret == 0 && !block.deleteMarker) {
          if (cache_request) {
            return -ENOENT;
          }
          head_missing = true;
          /* A clean object in a versioned bucket has no plain head, so a simple delete lands here.
             When versioning is suspended, the backend delete replaces the null version: drop
             its cached heads in this transaction. */
          if (!remote_cache_request && !source->have_instance() && source->get_bucket()->versioned()
              && !source->get_bucket()->versioning_enabled()) {
            if (int r = drop_clean_null_head(dpp, y, txn); r < 0) {
              return r;
            }
          }
          return 0;
        }

        // Preserve the original head metadata while directory updates modify block.
        attrs = block.cacheObj.attrs;
        objDirty = block.cacheObj.dirty;
        version = source->get_object_version();

        // ===== REMOTE RGW PATH =====
        if (dpp->get_cct()->_conf->rgw_d4n_remote_delete_enabled && remote_cache_request) {
          if (!orig_snapshot.delete_marker_version.empty()) {
            // The remote RGW does not modify directory entries (they are owned by the local
            // RGW), so the delete marker is replicated after the transaction, not inside it.
            remote_delete_marker_requested = true;
            return 0;
          }

          objDirty = source->get_remote_dirty_flag();
        }

        // ===== LOCAL RGW PATH =====
        if (!remote_cache_request) {
          objName = get_latest_head_block_name(source->get_name());

          /* A simple delete (head found under the plain name, i.e. no instance) of a dirty object
             in a versioned bucket creates a delete marker; nothing else in the directory changes.
             This is the only place that decides it; update_directory_entries() handles every
             other case. */
          const bool dm_needed = source->get_bucket()->versioned()
                              && (objDirty || source->is_cache_request())
                              && block.cacheObj.objName == objName;
          if (dm_needed) {
            if (!dm_spec) {
              // Stop before writing anything; the head is written outside the transaction.
              need_dm_stage = true;
              return STAGE_DELETE_MARKER;
            }
            int dm_ret = source->stage_delete_marker_dir(dpp, y, *dm_spec, txn, replaced_null_version);
            if (dm_ret < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to create delete marker, ret=" << dm_ret << dendl;
              return dm_ret;
            }
            delete_marker_created = true;
            return 0;
          }

          int update_ret = update_directory_entries(dpp, y, txn, objDirty, version, objName, block);
          if (update_ret < 0) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): update_directory_entries failed, ret=" << update_ret << dendl;
            return update_ret;
          }
        }
        return 0;
      };

  auto txn_result = source->driver->retry_transaction(dpp, y, attempt);
  if (need_dm_stage && rgw::d4n::rejected_with(txn_result, STAGE_DELETE_MARKER)) {
    // A delete marker is needed: write its head, then run the transaction again. The second run
    // re-reads everything, so if the object was cleaned in between it creates no delete marker
    // and dm_rollback removes the head.
    dm_spec = source->make_delete_marker_spec(dpp, y, "");
    if (int r = source->put_delete_marker_head(dpp, y, *dm_spec); r < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to write delete marker head, ret=" << r << dendl;
      dm_spec.reset(); // nothing to roll back
      source->restore_object(orig_snapshot);
      return r;
    }
    /* Replicate the delete marker to the remote RGW before the local commit, so that an
       acknowledged delete marker always has two copies. If the send fails, nothing has been
       committed: the request fails and dm_rollback removes the local head. If the local commit
       then fails (or the second run creates no delete marker), the remote copy has no directory
       entry; the remote's do_writeback() finds no version-specific HEAD and removes it.
       version and objDirty were set by the first, stopped, run. */
    if (!remote_cache_request && dpp->get_cct()->_conf->rgw_d4n_remote_delete_enabled) {
      if (int r = send_remote_delete(dpp, y, version, objDirty, dm_spec->version, dm_spec->mtime); r < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to replicate delete marker to remote RGW, ret=" << r << dendl;
        source->restore_object(orig_snapshot);
        return r;
      }
    }
    txn_result = source->driver->retry_transaction(dpp, y, attempt);
  }

  // Handle FoundationDB unknown_commit: reconcile before replay, which could create another marker:
  int ret_txn = handle_transaction_result(dpp, txn_result,
    [this, dpp, y, &dm_spec, &delete_marker_created, &dm_keep_local, &head_missing, &remote_cache_request, &head_version](const auto&) -> int {
      /* The commit may or may not have been applied, and replaying it is not safe (a
         replay could create another delete marker). For a delete marker, read the directory
         to find out whether it was applied. Any other delete returns an error to the client. */
      if (!dm_spec || !delete_marker_created) {
        /* The remote RGW never writes the directory. A missing head writes at most the
           null-head cleanup (drop_clean_null_head), which is safe to lose: continue with the
           backend delete. */
        if (head_missing || remote_cache_request) {
          return 0;
        }
        /* Find out whether the delete was applied. If so, continue with the post-commit steps
           (all of them are safe to repeat). If it was not, or this cannot be told, return an
           error: a commit that lands later is repaired by cleaning, as before. */
        int absent = source->version_head_absent_in_directory(dpp, y, head_version);
        if (absent == 1) { // the version's head is missing or tombstoned: the delete was applied
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): uncertain commit was applied, version="
                             << head_version << dendl;
          return 0;
        }
        if (absent < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): could not verify uncertain commit, ret="
                            << absent << dendl;
        }
        return -EIO;
      }
      int committed = source->delete_marker_in_directory(dpp, y, *dm_spec);
      if (committed == 1) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): uncertain commit was applied, delete marker version="
                           << dm_spec->version << dendl;
        return 0;
      }
      if (committed < 0) {
        /* Cannot tell. Keep the local head and track it: if the delete marker is in the
           directory it will be written back; if not, do_writeback() finds no directory entry
           and drops it. */
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): could not verify uncertain commit, ret=" << committed
                          << "; keeping delete marker version=" << dm_spec->version << " for cleaning" << dendl;
        dm_keep_local = true;
        source->apply_delete_marker_state(*dm_spec);
        source->track_delete_marker(dpp, y, *dm_spec);
      }
      return -EIO;
    });

  if (ret_txn < 0) {
    if (!dm_keep_local) {
      source->restore_object(orig_snapshot);
    }
    return ret_txn;
  }

  if (head_missing) {
    /* The remote RGW never deletes from the backend: the local RGW owns that. The remote
       request carries no versionId, so next->delete_obj() here would be a simple DELETE (an
       extra delete marker in a versioned bucket), and could remove an object PUT after the local
       delete. No head means nothing is cached here to clean up. */
    if (remote_cache_request) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): remote delete, head object not found; nothing to do" << dendl;
      return 0;
    }
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): head object not found; calling next->delete_obj" << dendl;
    next->params = params;
    const int ret = next->delete_obj(dpp, y, flags);
    result = next->result;
    return ret;
  }

  if (remote_delete_marker_requested) {
    // Replicate the delete marker forwarded by the local RGW, with the same version.
    auto remote_dm = source->make_delete_marker_spec(dpp, y, orig_snapshot.delete_marker_version,
                                                     source->get_delete_marker_mtime());
    if (int r = source->put_delete_marker_head(dpp, y, remote_dm); r < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to replicate delete marker, ret=" << r << dendl;
      return r;
    }
    source->apply_delete_marker_state(remote_dm);
    source->track_delete_marker(dpp, y, remote_dm);
    result.delete_marker = true;
    result.version_id = source->get_instance();
    return 0;
  }

  // Special case: delete marker created for simple delete in versioned bucket
  if (delete_marker_created) {
    dm_keep_local = true;
    source->apply_delete_marker_state(*dm_spec);
    source->set_delete_marker_version(dm_spec->version);
    source->track_delete_marker(dpp, y, *dm_spec);
    if (!replaced_null_version.empty()) {
      // The replaced null version is removed by cleaning (do_delete()), never written back.
      source->driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp,
          get_cache_block_prefix(source, replaced_null_version));
    }
    result.delete_marker = true;
    // Suspended versioning exposes the null instance, rather than D4N's internal version.
    result.version_id = source->get_instance();
    // Already replicated to the remote RGW before the commit.
    return 0;
  }

  /* A dirty delete never reaches the backend, so next->result is not available: report the
     deleted version, and whether it was a delete marker, as the backend would. */
  if (objDirty && !remote_cache_request) {
    result.version_id = source->get_instance();
    result.delete_marker = head_is_delete_marker;
  }

  // After directory transaction completes, invalidate dirty objects for cleanup by do_delete
  if (objDirty) {
    // For versioned buckets, skip invalidation if creating delete marker (simple delete)
    if (!source->get_bucket()->versioned() || (block.cacheObj.objName != source->get_name())) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__
                          << "(): calling invalidate_dirty_object for: " << head_oid_in_cache << dendl;
      source->driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, head_oid_in_cache);
      // Ignore return value - do_delete/do_writeback will handle cleanup
    }
  }

  // Cache entry deletion - executed by both local RGW and remote RGW (when low free space)
  uint64_t size;
  if (objDirty) {
    auto size_it = attrs.find(RGW_CACHE_ATTR_OBJECT_SIZE);
    if (size_it == attrs.end()) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to retrieve size for: " << block.cacheObj.objName << dendl;
      return -EINVAL;
    }
    auto parsed = ceph::parse<uint64_t>(size_it->second.to_str());
    if (!parsed) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Invalid size '" << size_it->second.to_str()
                        << "' for: " << block.cacheObj.objName << dendl;
      return -EINVAL;
    }
    size = *parsed;
  } else { //for clean objects
    size = this->source->get_size();
  }
  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): Size of object is: " << size << dendl;

  /* For cache request or low free space: inline delete data blocks.
      Clean object cache cleanup is handled by backend delete below. */
  if (cache_request || (source->driver->get_cache_driver()->get_free_space(dpp, y) <= dpp->get_cct()->_conf->rgw_d4n_l1_datacache_free_threshold)) {
    if (!objDirty || (objDirty && !block.deleteMarker)) {
      const off_t lst = size;
      off_t fst = 0;

      while (fst < lst) {
        block.cacheObj.objName = source->get_name();
        off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
        off_t cur_len = cur_size - fst;
        block.blockID = static_cast<uint64_t>(fst);
        block.size = static_cast<uint64_t>(cur_len);

        if (int ret = source->driver->get_block_dir()->del(dpp, y, &block, std::nullopt);
            ret < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete data block, ret=" << ret << dendl;
          return ret;
        }

        std::string key = get_key_in_cache(get_cache_block_prefix(source, version), std::to_string(fst), std::to_string(cur_len));
        /* The directory transaction has committed, so do not fail the request: that would skip the
           backend delete and the remote send, and a client retry could create a second delete
           marker. A block left behind is reclaimed later: do_delete() for dirty objects
           (invalidated above), eviction for clean ones (the policy entry remains). */
        if (auto ret = source->delete_cache_entry(dpp, key, y); ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete cache entry " << key
                            << ", ret=" << ret << "; leaving it for cleanup" << dendl;
        }
        fst += cur_len;
      }
    }
  }

  // Backend delete only for clean objects
  // Dirty objects: the dirty version is handled by do_writeback (if concurrent) or do_delete; an
  // older written-back copy of a non-versioned or null-version object is removed at the end
  if (!objDirty) {
    if (cache_request && remote_cache_request) {
      // Skip backend delete for cache_request, but send remote delete below
    } else if (!cache_request) {
      next->params = params;
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object is not dirty; calling next->delete_obj" << dendl;
      auto ret = next->delete_obj(dpp, y, flags);
      result = next->result;
      if (ret < 0) {
        return ret;
      }
    }
  }

  // Send delete to remote RGW at the end (after all local operations complete).
  // No delete marker was created on this path, so no delete marker version is sent.
  /* The delete is complete; the remote copy is only stale data, so a failure is logged, not
     returned (a client retry could create a second delete marker). The remote cleans up on its
     own: a dirty copy's do_writeback() finds the version-specific HEAD missing or tombstoned and
     hands it to do_delete(); a clean copy's blocks are keyed by version and are evicted. A clean
     delete is not sent at all: the backend delete is done here. */
  if (objDirty && !remote_cache_request && dpp->get_cct()->_conf->rgw_d4n_remote_delete_enabled) {
    if (auto ret = send_remote_delete(dpp, y, version, objDirty, std::string{}); ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): remote delete failed, ret=" << ret
                        << "; remote copy will be cleaned up by the remote RGW" << dendl;
    }
  }

  /* A dirty delete of a non-versioned object or of the null version leaves behind any older copy
     already written back to the backend under the same key: do_delete()/do_writeback() only clean
     up the dirty version, and a GET falls back to the backend on the tombstoned head and would
     return that older copy. Remove it here. This runs after the commit (a failed commit must not
     remove the backend copy); on failure the error is returned and a client retry finds the
     tombstoned head missing and calls next->delete_obj() again. The result is not taken from
     next->result: it describes the dirty version deleted above. */
  if (objDirty && !remote_cache_request && !cache_request &&
      (!source->get_bucket()->versioned() || source->get_instance() == "null")) {
    next->params = params;
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): dirty delete; calling next->delete_obj to remove any older backend copy" << dendl;
    if (auto ret = next->delete_obj(dpp, y, flags); ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): backend delete of older copy failed, ret=" << ret << dendl;
      return ret;
    }
  }

  return 0;
}

/* Dirty blocks are never evicted, so the blocks of a PUT that does not commit its HEAD must be
   removed by cleaning. This covers every way a PUT can end without committing: complete() failing
   (an error, a failed precondition, an uncertain commit that did not land), process() failing
   part way, and the request being abandoned before complete() (client disconnect, upload aborted).
   The version is registered with the bytes actually written, so that do_delete() finds every
   block it looks for; with no committed "_:<version>_<name>" HEAD, do_writeback() returns
   -ECANCELED and do_delete() removes the blocks and their directory entries. Registering any
   earlier is not safe: cleaning could run while the PUT is still in progress. */
D4NFilterWriter::~D4NFilterWriter()
{
  if (head_committed || dirty_bytes_written == 0) {
    return;
  }
  const std::string key = get_cache_block_prefix(obj, version);
  ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): PUT not committed; registering " << key
                     << " (" << dirty_bytes_written << " bytes) with cleaning to remove its data blocks" << dendl;
  driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, version, false, dirty_bytes_written,
      object->get_mtime(), obj->get_bucket()->get_owner(), std::string{}, obj->get_bucket()->get_name(),
      obj->get_bucket()->get_bucket_id(), obj->get_key(), rgw::d4n::RefCount::NOOP, y);
}

int D4NFilterWriter::prepare(optional_yield y)
{
  d4n_writecache = g_conf()->d4n_writecache_enabled;

  if (!d4n_writecache) {
    if (object->is_cache_request()) {
      return -EINVAL;
    }
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): calling next->prepare" << dendl;
    return next->prepare(y);
  }
  /* For non-versioned and version-suspended buckets the version this PUT replaces is found in
     complete(), in the same transaction that writes the new HEAD, so that a concurrent PUT
     committing in between cannot be missed. Remote requests get it from the header. */

  std::string version;
  bool remote_cache_request = object->is_remote_cache_request();
  if (remote_cache_request) {
    version = object->get_object_version();
    // For remote cache PUT requests that overwrite existing objects, the remote RGW sends
    // the old_version to invalidate. Calculate prev_oid_in_cache from it.
    const auto old_version = object->get_old_version();
    prev_oid_in_cache = old_version.empty() ? std::string{} : get_cache_block_prefix(object, old_version);
    if (!old_version.empty()) {
      rgw::d4n::detail::log_message<20>(dpp, std::source_location::current(),
        "remote PUT with old_version={}, prev_oid_in_cache={}", old_version, prev_oid_in_cache);
    }
  }
  if (!object->have_instance()) {
    if (object->get_bucket()->versioned() && !object->get_bucket()->versioning_enabled()) { //if versioning is suspended
      object->set_instance("null");
    }
    if (version.empty()) {
      std::array<char, OBJ_INSTANCE_LEN + 1> buf;
      gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf.data(), OBJ_INSTANCE_LEN);
      version = buf.data(); // using gen_rand_alphanumeric_no_underscore for the time being
      ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): generating version: " << version << dendl;
      object->set_object_version(version);
    }
  } else {
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): version is: " << object->get_instance() << dendl;
    /* If version is empty, that means it is not a remote request,
     * hence we use the instance sent by the upper layer (rgw_op.cc)
     */
    if (version.empty()) {
      version = object->get_instance();
    } else {
     /* If version is non-empty then it is a remote request
      * and we overwrite the version-id generated by the upper layer
      */
      object->set_instance(version);
    }
    object->set_object_version(version);
  }
  this->version = version;

  return 0;
}

int D4NFilterWriter::process(bufferlist&& data, uint64_t offset)
{
  bufferlist bl = data;
  off_t bl_len = bl.length();
  off_t ofs = offset;
  bool remote_cache_request = object->is_remote_cache_request();
  bool dirty = !(remote_cache_request || object->is_cache_request());
  if (remote_cache_request) {
    // For remote requests, use the dirty flag from HTTP header
    dirty = object->get_remote_dirty_flag();
    ofs = object->get_remote_block_offset();
    ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): ofs is: " << ofs << ", dirty=" << dirty << dendl;
  }
  std::string version = object->get_object_version();
  std::string prefix = get_cache_block_prefix(obj, version);

  if (!d4n_writecache) {
    if (object->is_cache_request() || remote_cache_request) {
      return -EINVAL;
    }
    ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): calling next process" << dendl;
    return next->process(std::move(data), offset);
  }

  if (bl.length() == 0) {
    return 0;
  }

  rgw::sal::Attrs attrs;
  std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(ofs), std::to_string(bl_len));
  ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): oid_in_cache is: " << oid_in_cache << dendl;

  if (dirty) {
    bufferlist bl_val;
    bl_val.append("1");
    attrs[RGW_CACHE_ATTR_DIRTY] = std::move(bl_val);
  }
  if (object->have_instance()) {
    bufferlist bl_val;
    bl_val.append(object->get_instance());
    attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(bl_val);
  }
  bufferlist bl_val;
  bl_val.append(object->get_key().ns);
  attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(bl_val);

  auto local_cache_ret = object->write_if_space_available(dpp, oid_in_cache, bl, bl_len, attrs, ofs, version, dirty, object->get_bucket()->get_owner(),
												   object->get_bucket()->get_name(), rgw::d4n::RefCount::NOOP, y, nullptr);
  if (local_cache_ret < 0) {
    // The PUT fails; do not send the block to the remote RGW, where it would be orphaned.
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): adding block to local cache failed with ret= " << local_cache_ret << dendl;
    return local_cache_ret;
  }
  /* Bytes of dirty data written so far (blocks arrive in order, from offset 0): if the PUT does
     not commit, the destructor registers exactly these blocks with cleaning. */
  if (dirty && !remote_cache_request) {
    dirty_bytes_written = std::max<uint64_t>(dirty_bytes_written, static_cast<uint64_t>(ofs + bl_len));
  }
  //send it to remote only if it is not a remote request from another rgw
  if (!remote_cache_request && dpp->get_cct()->_conf->rgw_d4n_remote_put && !dpp->get_cct()->_conf->rgw_d4n_async_remote_put) {
    const auto& bucket_tenant = obj->get_bucket()->get_tenant();
    std::string remote_addr = dpp->get_cct()->_conf->rgw_d4n_remote_cache_address;
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): remoteaddr =" << remote_addr << dendl;
    uint64_t offset = ofs;
    rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData op;
    op.bucket_name = obj->get_bucket()->get_name();
    op.object_name = obj->get_name();
    op.offset = offset;
    op.len = bl.length();
    op.version = version;
    op.dirty = dirty;
    op.bucket_tenant = bucket_tenant;
    op.remote_addr = remote_addr;
    op.obj_size = 0;
    op.old_version = object->get_old_version();
    std::unique_ptr<rgw::d4n::RemoteCachePutOp> remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
    auto ret = remote_put->send_and_complete_request(dpp, y, &bl);
    /* Fail the PUT: otherwise complete() sends the head put and the remote RGW registers a version
       that is missing this block, and its write-back fails on it. Nothing is committed yet, so the
       client can retry; the destructor registers the local blocks with cleaning. */
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): send_and_complete_request failed for remote cache: " << remote_addr << " ret= " << ret << dendl;
      // ret is the remote RGW's status (e.g. -ENOENT for its 404); the client gets a 500.
      return -EIO;
    }
  }
  return 0;
}

int D4NFilterWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  bool dirty = false;
  std::unordered_set<std::string> hostsList = {};
  std::string objEtag = etag;
  auto size = object->get_size();
  bool remote_cache_request = object->is_remote_cache_request();
  int ret;

  /* Every exit before the HEAD commit (errors, a failed precondition, an uncertain commit that did
     not land, exceptions) leaves head_committed false; the destructor then registers the dirty
     blocks written by process() with cleaning. */

  /* Return early if the put request was only for the data block. This occurs when a remote RGW evicts a block and
   * a different, qualifying RGW is available to keep the block instead. This logic is part of the LFUDA algorithm. */ 
  if (object->get_remote_block_only()) {
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << " Skipping head object write." << dendl;

    //update data block entries in directory
    ret = object->set_data_block_dir_entries(dpp, y, this->version, object->get_remote_dirty_flag());
    if (ret < 0) {
      return ret;
    }

    return 0;
  }

  /* for cache coherence, we are going to cache the head even in case when read-only cache is enabled, just that
     the head will not be marked dirty and the entire object will written to backend store also. In case write-back
     cache is enabled, the head will be cached as dirty. */
  if (d4n_writecache) {
    /* A per-block put from process() carries the block (len > 0) but no object size; the head put
       that follows carries the object size and no block (len == 0). A zero-byte object's head put
       has both zero and must not be skipped. */
    if (remote_cache_request && object->get_remote_block_len() > 0 && object->get_remote_obj_size() == 0) {
      return 0;
    }
    /* Conditional PUTs (if_match / if_nomatch) are checked in the HEAD transaction below, against
       the current version read in that transaction. */
    dirty = true;
    if (remote_cache_request) {
      // For remote requests, use the dirty flag from HTTP header
      dirty = object->get_remote_dirty_flag();
      size = accounted_size = object->get_remote_obj_size();
      obj->set_obj_size(size);
    } else if (object->is_cache_request()) {
      dirty = false;
    }
    object->set_obj_size(size);

    // Set before the data block entries: if the PUT does not commit, the destructor registers the
    // version with cleaning at this mtime.
    ceph::real_time m_time;
    if (remote_cache_request && object->get_remote_mtime()) {
      /* A remote RGW uses the mtime set by the local RGW, so that both register the version for
         cleaning at the same creationTime and write versions back in the same order. */
      m_time = *object->get_remote_mtime();
      if (mtime) {
        *mtime = m_time;
      }
    } else if (mtime) {
      if (real_clock::is_zero(*mtime)) {
        *mtime = real_clock::now();
      }
      m_time = *mtime;
    } else {
      m_time = real_clock::now();
    }
    object->set_mtime(m_time);
    object->set_accounted_size(accounted_size);

    /* Data block entries first, in their own transaction; the HEAD transaction below is the commit
       point. The order matters: a committed HEAD must never point to missing entries. */
    ret = object->set_data_block_dir_entries(dpp, y, this->version, true);
    if (ret < 0) {
      return ret;
    }

    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << " size is: " << object->get_size() << dendl;
    object->set_attr_crypt_parts(dpp, y, attrs);
    object->set_attrs(attrs);
    object->set_attrs_from_obj_state(dpp, y, attrs, dirty);
  } else {
    if (object->is_cache_request()) {
      return -EINVAL;
    }
    // we need to call next->complete here so that we are able to correctly get the object state needed for caching head
    ret = next->complete(accounted_size, etag, mtime, set_mtime, attrs, cksum,
                            delete_at, if_match, if_nomatch, user_data, zones_trace,
                            canceled, rctx, flags);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): writing to backend store failed, ret=" << ret << dendl;
      return ret;
    }
    /* we want to always load latest object state from store
       to avoid reading stale state in case of object overwrites. */
    object->set_load_obj_from_store(true);
    object->load_obj_state(dpp, y);
    attrs = object->get_attrs();
    object->set_attrs_from_obj_state(dpp, y, attrs, dirty);

    std::string version;
    object->calculate_version(dpp, y, version, attrs);
    if (version.empty()) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }
  }

  std::string version = object->get_object_version();
  std::string key = get_cache_block_prefix(obj, version);

  object->set_object_version(version);
  //don't update directory head block entry for a remote request
  if (!remote_cache_request) {
    /* The HEAD transaction is the commit point of the PUT. Nothing of it applies when the backend
       applied the PUT (write cache disabled). */
    std::string old_version;
    int ret_txn = object->commit_head_block_dir_entry(dpp, y, attrs, dirty, d4n_writecache, if_match, if_nomatch,
                                                      "D4NFilterWriter", old_version);
    /* An uncertain commit that could not be confirmed: the destructor registers the version with
       cleaning, which writes it back if it landed and removes it if not. */
    if (ret_txn < 0)
      return ret_txn;

    head_committed = true;
    if (!old_version.empty()) {
      object->set_old_version(old_version);
      prev_oid_in_cache = get_cache_block_prefix(object, old_version);
      ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): replaced version " << old_version
                         << ", prev_oid_in_cache=" << prev_oid_in_cache << dendl;
    }

    attrs.erase(RGW_CACHE_ATTR_MTIME);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
    attrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
    attrs.erase(RGW_CACHE_ATTR_EPOCH);
    attrs.erase(RGW_CACHE_ATTR_MULTIPART);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
    attrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
    attrs.erase(RGW_CACHE_ATTR_BUCKET_TENANT);
  }
  if (dirty) {
    auto creationTime = object->get_mtime();
    const std::string mtime_ns = std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(
        creationTime.time_since_epoch()).count());
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): key=" << key << dendl;
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): obj->get_key()=" << obj->get_key() << dendl;
    /* Zero-byte objects are registered too: do_writeback() writes an empty object (its block loop
       does not run) and do_delete() only removes the HEADs. */
    driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, version, false, accounted_size, creationTime, obj->get_bucket()->get_owner(), objEtag, obj->get_bucket()->get_name(), obj->get_bucket()->get_bucket_id(), obj->get_key(), rgw::d4n::RefCount::NOOP, y);
    if (!prev_oid_in_cache.empty()) {
      driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, prev_oid_in_cache);
    }
    if (dpp->get_cct()->_conf->rgw_d4n_remote_put && !remote_cache_request) {
      const auto& bucket_tenant = obj->get_bucket()->get_tenant();
      std::string remote_addr = dpp->get_cct()->_conf->rgw_d4n_remote_cache_address;
      rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData op;
      op.bucket_name = obj->get_bucket()->get_name();
      op.object_name = obj->get_name();
      op.offset = 0;
      op.len = 0;
      op.version = version;
      op.dirty = dirty;
      op.bucket_tenant = bucket_tenant;
      op.remote_addr = remote_addr;
      op.obj_size = accounted_size;
      op.old_version = object->get_old_version();
      op.mtime = mtime_ns;
      if (!dpp->get_cct()->_conf->rgw_d4n_async_remote_put) {
        std::unique_ptr<rgw::d4n::RemoteCachePutOp> remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
        bufferlist bl;
        auto ret = remote_put->send_and_complete_request(dpp, y, &bl);
        /* The remote RGW did not register this version, so its copy is incomplete; fail the PUT, as
           process() does for a failed block put. The PUT is already committed locally and is not
           rolled back: the version stays and is written back by this RGW. */
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): send_and_complete_request failed for remote cache: " << remote_addr << " ret= " << ret
                            << "; the PUT is committed locally" << dendl;
          // ret is the remote RGW's status (e.g. -ENOENT for its 404); the client gets a 500.
          return -EIO;
        }
      } else {
        CephContext* cct = dpp->get_cct();
        auto pool = driver->get_pool();
        if (pool) {
          pool->submit(
            [cct,
            prefix = key,
            size = obj->get_size(),
            bucket_tenant,
            remote_addr,
            bucket_name = obj->get_bucket()->get_name(),
            oid = obj->get_name(),
            version,
            old_version = object->get_old_version(),
            mtime_ns,
            dirty,
            driver = this->driver]
            (boost::asio::yield_context yield) {

            std::string dpp_prefix = "async_write_to_remote_cache: ";
            auto dpp_local = std::make_shared<D4NFilterDPP>(cct, dpp_prefix);
            try {
              auto ret = D4NFilterWriter::write_to_remote_cache(
                  dpp_local.get(),
                  prefix,
                  size,
                  bucket_tenant,
                  remote_addr,
                  bucket_name,
                  oid,
                  version,
                  old_version,
                  mtime_ns,
                  dirty,
                  driver,
                  yield
              );
              if (ret < 0) {
                ldpp_dout(dpp_local.get(), 0)
                    << "write_to_remote_cache failed for "
                    << oid << " ret=" << ret << dendl;
              } else {
                ldpp_dout(dpp_local.get(), 10)
                    << "Successfully completed remote cache write for "
                    << oid << dendl;
              }
            } catch (const std::exception& e) {
                ldpp_dout(dpp_local.get(), 0)
                    << "Error in remote cache write: "
                    << e.what() << dendl;
            }
          });
        }
      } //end-if rgw_d4n_async_remote_put
    }
  }
  return 0;
}

int D4NFilterWriter::write_to_remote_cache(const DoutPrefixProvider* dpp_o,
                                           const std::string& prefix,
                                           uint64_t size,
                                           const std::string& bucket_tenant,
                                           const std::string& remote_addr,
                                           const std::string& bucket_name,
                                           const std::string& obj_name,
                                           const std::string& version,
                                           const std::string& old_version,
                                           const std::string& mtime,
                                           bool dirty,
                                           D4NFilterDriver* driver,
                                           optional_yield y)
{
  //Read data blocks from cache, and send remote requests
  const uint64_t lst = size;
  uint64_t fst = 0;
  auto policy = driver->get_policy_driver()->get_cache_policy();
  auto cache_driver = driver->get_cache_driver();

  while (fst < lst) {
    uint64_t chunk_size = std::min<off_t>(fst + dpp_o->get_cct()->_conf->rgw_max_chunk_size, lst);
    uint64_t cur_len = chunk_size - fst;
    std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(fst), std::to_string(cur_len));

    ldpp_dout(dpp_o, 20) << "D4NFilterWriter:: " << __func__ << "(): READ FROM CACHE: oid=" << oid_in_cache << " length to read is: " << cur_len << " read_ofs: " << fst << dendl;

    if (policy->update_refcount_if_key_exists(dpp_o, oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
      // Read From Cache
      bufferlist bl;
      rgw::sal::Attrs attrs;
      auto ret = cache_driver->get(dpp_o, oid_in_cache, 0, cur_len, bl, attrs, y);
      if (ret < 0) {
        ldpp_dout(dpp_o, 20) << "D4NFilterWriter:: " << __func__ << " get failed with ret: " << ret << dendl;
        return ret;
      }

      rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData op;
      op.bucket_name = bucket_name;
      op.object_name = obj_name;
      op.offset = fst;
      op.len = cur_len;
      op.version = version;
      op.dirty = dirty;
      op.bucket_tenant = bucket_tenant;
      op.remote_addr = remote_addr;
      op.obj_size = 0;
      op.old_version = old_version;
      op.mtime = mtime;
      std::unique_ptr<rgw::d4n::RemoteCachePutOp> remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
      ret = remote_put->send_and_complete_request(dpp_o, y, &bl);
      if (ret < 0) {
        ldpp_dout(dpp_o, 0) << "D4NFilterWriter::" << __func__ << "(): send_and_complete_request failed for remote cache: " << remote_addr << " ret= " << ret << dendl;
        return ret;
      }
    }
    fst += cur_len;
  }
  rgw::d4n::RemoteCachePutOp::RemoteCachePutOpData op;
  op.bucket_name = bucket_name;
  op.object_name = obj_name;
  op.offset = 0;
  op.len = 0;
  op.version = version;
  op.dirty = dirty;
  op.bucket_tenant = bucket_tenant;
  op.remote_addr = remote_addr;
  op.obj_size = size;
  op.old_version = old_version;
  op.mtime = mtime;
  std::unique_ptr<rgw::d4n::RemoteCachePutOp> remote_put = std::make_unique<rgw::d4n::RemoteCachePutOp>(driver, op);
  bufferlist bl;
  auto ret = remote_put->send_and_complete_request(dpp_o, y, &bl);
  if (ret < 0) {
    ldpp_dout(dpp_o, 0) << "D4NFilterWriter::" << __func__ << "(): send_and_complete_request failed for remote cache: " << remote_addr << " ret= " << ret << dendl;
    return ret;
  }
  if (driver->get_pool()) {
    auto stats = driver->get_pool()->get_stats();
    ldpp_dout(dpp_o, 20) << "D4NFilterWriter::" << __func__
                          << " Pool stats:"
                          << " Queue: " << stats.queue_size
                          << " Active: " << stats.active_workers
                          << " Idle: " << stats.idle_workers
                          << " Total submitted: " << stats.queued_tasks
                          << dendl;
  }
  return 0;
}

int D4NFilterMultipartUpload::complete(const DoutPrefixProvider *dpp,
				    optional_yield y, CephContext* cct,
				    std::map<int, std::string>& part_etags,
				    std::list<rgw_obj_index_key>& remove_objs,
				    uint64_t& accounted_size, bool& compressed,
				    RGWCompressionInfo& cs_info, off_t& ofs,
				    std::string& tag, ACLOwner& owner,
				    uint64_t olh_epoch,
				    rgw::sal::Object* target_obj,
            prefix_map_t& processed_prefixes,
            const char *if_match,
            const char *if_nomatch)
{
  //call next->complete to complete writing the object to the backend store
  auto ret = next->complete(dpp, y, cct, part_etags, remove_objs, accounted_size,
			compressed, cs_info, ofs, tag, owner, olh_epoch,
			nextObject(target_obj), processed_prefixes);
  if (ret < 0) {
    return ret;
  }

  //Cache only the head block for multipart objects
  D4NFilterObject* d4n_target_obj = dynamic_cast<D4NFilterObject*>(target_obj);
  /* we want to always load latest object state from store
     to avoid reading stale state in case of object overwrites. */
  d4n_target_obj->set_load_obj_from_store(true);
  d4n_target_obj->load_obj_state(dpp, y);
  rgw::sal::Attrs attrs = d4n_target_obj->get_attrs();
  d4n_target_obj->set_attrs_from_obj_state(dpp, y, attrs);
  bufferlist bl_val;
  bool is_multipart = true;
  bl_val.append(std::to_string(is_multipart));
  attrs[RGW_CACHE_ATTR_MULTIPART] = std::move(bl_val);

  std::string version;
  d4n_target_obj->calculate_version(dpp, y, version, attrs);
  if (version.empty()) {
    ldpp_dout(dpp, 10) << "D4NFilterMultipartUpload::" << __func__ << "(): version could not be calculated." << dendl;
  }


  /* The HEAD commit, as of a PUT (commit_head_block_dir_entry()). The backend completed the upload,
     but with write-back enabled a dirty version may be cached: only the latest version, by (mtime,
     version), takes the plain name HEAD in versioned buckets, and the "null" version the upload
     replaces is tombstoned if dirty, so that its write-back cannot overwrite the upload in the
     backend. An uncertain commit that could not be confirmed returns -EIO; the upload is complete in
     the backend, but if the commit did not land the directory still points to the version it
     replaced (FIXME: no cleanup path for this case, as there is no cached data to register). */
  /* old_version is not used: the tombstone of a dirty replaced version makes cleaning on every RGW
     drop it, and a multipart upload is not replicated. */
  std::string old_version;
  if (int ret_txn = d4n_target_obj->commit_head_block_dir_entry(dpp, y, attrs, false, true, nullptr, nullptr,
                                                                "D4NFilterMultipartUpload", old_version); ret_txn < 0) {
    return ret_txn;
  }

  return 0;
}

} // namespace rgw::sal

extern "C" rgw::sal::Driver *newD4NFilter(rgw::sal::Driver *next,
    boost::asio::io_context& io_context, const bool admin)
{
  return new rgw::sal::D4NFilterDriver(next, io_context, admin);
}
