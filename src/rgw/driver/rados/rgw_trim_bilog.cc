// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * Author: Casey Bodley <cbodley@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <mutex>
#include <boost/circular_buffer.hpp>
#include <boost/container/flat_map.hpp>

#include "include/scope_guard.h"
#include "common/bounded_key_counter.h"
#include "common/errno.h"
#include "rgw_trim_bilog.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_cr_tools.h"
#include "rgw_data_sync.h"
#include "rgw_metadata.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_sync.h"
#include "rgw_bucket.h"
#include "rgw_datalog.h"
#include "rgw_perf_counters.h"

#include "services/svc_zone.h"
#include "services/svc_bilog_rados.h"
#include "cls/rgw/cls_rgw_client.h"

#include <boost/asio/yield.hpp>
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "trim: ")

using namespace std;

using rgw::BucketTrimConfig;
using BucketChangeCounter = BoundedKeyCounter<std::string, int>;

const std::string rgw::BucketTrimStatus::oid = "bilog.trim";
using rgw::BucketTrimStatus;


// watch/notify api for gateways to coordinate about which buckets to trim
enum TrimNotifyType {
  NotifyTrimCounters = 0,
  NotifyTrimComplete,
};
WRITE_RAW_ENCODER(TrimNotifyType);

struct TrimNotifyHandler {
  virtual ~TrimNotifyHandler() = default;

  virtual void handle(bufferlist::const_iterator& input, bufferlist& output) = 0;
};

/// api to share the bucket trim counters between gateways in the same zone.
/// each gateway will process different datalog shards, so the gateway that runs
/// the trim process needs to accumulate their counters
struct TrimCounters {
  /// counter for a single bucket
  struct BucketCounter {
    std::string bucket; //< bucket instance metadata key
    int count{0};

    BucketCounter() = default;
    BucketCounter(const std::string& bucket, int count)
      : bucket(bucket), count(count) {}

    void encode(bufferlist& bl) const;
    void decode(bufferlist::const_iterator& p);
  };
  using Vector = std::vector<BucketCounter>;

  /// request bucket trim counters from peer gateways
  struct Request {
    uint16_t max_buckets; //< maximum number of bucket counters to return

    void encode(bufferlist& bl) const;
    void decode(bufferlist::const_iterator& p);
  };

  /// return the current bucket trim counters
  struct Response {
    Vector bucket_counters;

    void encode(bufferlist& bl) const;
    void decode(bufferlist::const_iterator& p);
  };

  /// server interface to query the hottest buckets
  struct Server {
    virtual ~Server() = default;

    virtual void get_bucket_counters(int count, Vector& counters) = 0;
    virtual void reset_bucket_counters() = 0;
  };

  /// notify handler
  class Handler : public TrimNotifyHandler {
    Server *const server;
   public:
    explicit Handler(Server *server) : server(server) {}

    void handle(bufferlist::const_iterator& input, bufferlist& output) override;
  };
};
std::ostream& operator<<(std::ostream& out, const TrimCounters::BucketCounter& rhs)
{
  return out << rhs.bucket << ":" << rhs.count;
}

void TrimCounters::BucketCounter::encode(bufferlist& bl) const
{
  using ceph::encode;
  // no versioning to save space
  encode(bucket, bl);
  encode(count, bl);
}
void TrimCounters::BucketCounter::decode(bufferlist::const_iterator& p)
{
  using ceph::decode;
  decode(bucket, p);
  decode(count, p);
}
WRITE_CLASS_ENCODER(TrimCounters::BucketCounter);

void TrimCounters::Request::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(max_buckets, bl);
  ENCODE_FINISH(bl);
}
void TrimCounters::Request::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(max_buckets, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimCounters::Request);

void TrimCounters::Response::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(bucket_counters, bl);
  ENCODE_FINISH(bl);
}
void TrimCounters::Response::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(bucket_counters, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimCounters::Response);

void TrimCounters::Handler::handle(bufferlist::const_iterator& input,
                                   bufferlist& output)
{
  Request request;
  decode(request, input);
  auto count = std::min<uint16_t>(request.max_buckets, 128);

  Response response;
  server->get_bucket_counters(count, response.bucket_counters);
  encode(response, output);
}

/// api to notify peer gateways that trim has completed and their bucket change
/// counters can be reset
struct TrimComplete {
  struct Request {
    void encode(bufferlist& bl) const;
    void decode(bufferlist::const_iterator& p);
  };
  struct Response {
    void encode(bufferlist& bl) const;
    void decode(bufferlist::const_iterator& p);
  };

  /// server interface to reset bucket counters
  using Server = TrimCounters::Server;

  /// notify handler
  class Handler : public TrimNotifyHandler {
    Server *const server;
   public:
    explicit Handler(Server *server) : server(server) {}

    void handle(bufferlist::const_iterator& input, bufferlist& output) override;
  };
};

void TrimComplete::Request::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  ENCODE_FINISH(bl);
}
void TrimComplete::Request::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimComplete::Request);

void TrimComplete::Response::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  ENCODE_FINISH(bl);
}
void TrimComplete::Response::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimComplete::Response);

void TrimComplete::Handler::handle(bufferlist::const_iterator& input,
                                   bufferlist& output)
{
  Request request;
  decode(request, input);

  server->reset_bucket_counters();

  Response response;
  encode(response, output);
}


/// rados watcher for bucket trim notifications
class BucketTrimWatcher : public librados::WatchCtx2 {
  rgw::sal::RadosStore* const store;
  const rgw_raw_obj& obj;
  rgw_rados_ref ref;
  uint64_t handle{0};

  using HandlerPtr = std::unique_ptr<TrimNotifyHandler>;
  boost::container::flat_map<TrimNotifyType, HandlerPtr> handlers;

 public:
  BucketTrimWatcher(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                    TrimCounters::Server *counters)
    : store(store), obj(obj) {
    handlers.emplace(NotifyTrimCounters,
        std::make_unique<TrimCounters::Handler>(counters));
    handlers.emplace(NotifyTrimComplete,
        std::make_unique<TrimComplete::Handler>(counters));
  }

  ~BucketTrimWatcher() {
    stop();
  }

  int start(const DoutPrefixProvider *dpp) {
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    if (r < 0) {
      return r;
    }

    // register a watch on the realm's control object
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    if (r == -ENOENT) {
      constexpr bool exclusive = true;
      r = ref.ioctx.create(ref.obj.oid, exclusive);
      if (r == -EEXIST || r == 0) {
        r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
      }
    }
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Failed to watch " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
      return r;
    }

    ldpp_dout(dpp, 10) << "Watching " << ref.obj.oid << dendl;
    return 0;
  }

  int restart() {
    int r = ref.ioctx.unwatch2(handle);
    if (r < 0) {
      lderr(store->ctx()) << "Failed to unwatch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
    }
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    if (r < 0) {
      lderr(store->ctx()) << "Failed to restart watch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
    }
    return r;
  }

  void stop() {
    if (handle) {
      ref.ioctx.unwatch2(handle);
      ref.ioctx.close();
    }
  }

  /// respond to bucket trim notifications
  void handle_notify(uint64_t notify_id, uint64_t cookie,
                     uint64_t notifier_id, bufferlist& bl) override {
    if (cookie != handle) {
      return;
    }
    bufferlist reply;
    try {
      auto p = bl.cbegin();
      TrimNotifyType type;
      decode(type, p);

      auto handler = handlers.find(type);
      if (handler != handlers.end()) {
        handler->second->handle(p, reply);
      } else {
        lderr(store->ctx()) << "no handler for notify type " << type << dendl;
      }
    } catch (const buffer::error& e) {
      lderr(store->ctx()) << "Failed to decode notification: " << e.what() << dendl;
    }
    ref.ioctx.notify_ack(ref.obj.oid, notify_id, cookie, reply);
  }

  /// reestablish the watch if it gets disconnected
  void handle_error(uint64_t cookie, int err) override {
    if (cookie != handle) {
      return;
    }
    if (err == -ENOTCONN) {
      ldout(store->ctx(), 4) << "Disconnected watch on " << ref.obj << dendl;
      restart();
    }
  }
};


/// Interface to communicate with the trim manager about completed operations
struct BucketTrimObserver {
  virtual ~BucketTrimObserver() = default;

  virtual void on_bucket_trimmed(std::string&& bucket_instance) = 0;
  virtual bool trimmed_recently(const std::string_view& bucket_instance) = 0;
};

/// trim each bilog shard to the given marker, while limiting the number of
/// concurrent requests
class BucketTrimShardCollectCR : public RGWShardCollectCR {
  static constexpr int MAX_CONCURRENT_SHARDS = 16;
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore* const store;
  const RGWBucketInfo& bucket_info;
  rgw::bucket_index_layout_generation generation;
  const std::vector<std::string>& markers; //< shard markers to trim
  size_t i{0}; //< index of current shard marker

  int handle_result(int r) override {
    if (r == -ENODATA) { // ENODATA is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to trim bilog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  BucketTrimShardCollectCR(const DoutPrefixProvider *dpp,
                           rgw::sal::RadosStore* store, const RGWBucketInfo& bucket_info,
			   const rgw::bucket_index_layout_generation& generation,
                           const std::vector<std::string>& markers)
    : RGWShardCollectCR(store->ctx(), MAX_CONCURRENT_SHARDS),
      dpp(dpp), store(store), bucket_info(bucket_info),
      generation(generation), markers(markers)
  {}
  bool spawn_next() override;
};

bool BucketTrimShardCollectCR::spawn_next()
{
  while (i < markers.size()) {
    const auto& marker = markers[i];
    const auto shard_id = i++;

    // skip empty markers
    if (!marker.empty()) {
      ldpp_dout(dpp, 10) << "trimming bilog shard " << shard_id
          << " of " << bucket_info.bucket << " at marker " << marker << dendl;
      spawn(new RGWRadosBILogTrimCR(dpp, store, bucket_info, shard_id,
                                    generation, std::string{}, marker),
            false);
      return true;
    }
  }
  return false;
}

/// Delete a BI generation, limiting the number of requests in flight.
class BucketCleanIndexCollectCR : public RGWShardCollectCR {
  static constexpr int MAX_CONCURRENT_SHARDS = 16;
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore* const store;
  const RGWBucketInfo& bucket_info;
  rgw::bucket_index_layout_generation index;
  uint32_t shard = 0;
  const uint32_t num_shards = rgw::num_shards(index);

  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "clean index: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  BucketCleanIndexCollectCR(const DoutPrefixProvider *dpp,
			    rgw::sal::RadosStore* store,
			    const RGWBucketInfo& bucket_info,
			    rgw::bucket_index_layout_generation index)
    : RGWShardCollectCR(store->ctx(), MAX_CONCURRENT_SHARDS),
      dpp(dpp), store(store), bucket_info(bucket_info),
      index(index)
  {}
  bool spawn_next() override {
    if (shard < num_shards) {
      RGWRados::BucketShard bs(store->getRados());
      bs.init(dpp, bucket_info, index, shard, null_yield);
      spawn(new RGWRadosRemoveOidCR(store, std::move(bs.bucket_obj), nullptr),
	    false);
      ++shard;
      return true;
    } else {
      return false;
    }
  }
};

// per-shard FIFO bilog trim coroutine.
class RGWFIFOBILogTrimShardCR : public RGWSimpleCoroutine {
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore *store;
  const RGWBucketInfo& bucket_info;
  const rgw::bucket_log_layout_generation log_layout;
  const int shard_id;
  const std::string marker;
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  RGWFIFOBILogTrimShardCR(const DoutPrefixProvider *dpp,
                           rgw::sal::RadosStore* store,
                           const RGWBucketInfo& bucket_info,
                           const rgw::bucket_log_layout_generation& log_layout,
                           int shard_id,
                           std::string_view marker)
    : RGWSimpleCoroutine(store->ctx()),
      dpp(dpp), store(store), bucket_info(bucket_info),
      log_layout(log_layout), shard_id(shard_id), marker(marker) {}

  int send_request(const DoutPrefixProvider *dpp) override {
    cn = stack->create_completion_notifier();
    return store->svc()->bilog_rados->trim_shard(
        dpp, bucket_info, log_layout, shard_id, marker, cn->completion());
  }

  int request_complete() override {
    int r = cn->completion()->get_return_value();
    set_status() << "FIFO bilog trim shard complete; ret=" << r;
    return r;
  }
};

// remove all cls_fifo head + part objects for a retired FIFO bilog generation
class RGWFIFOBILogRemoveShardsCR : public RGWSimpleCoroutine {
  rgw::sal::RadosStore *store;
  const RGWBucketInfo bucket_info;
  const rgw::bucket_log_layout_generation log_layout;
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  RGWFIFOBILogRemoveShardsCR(rgw::sal::RadosStore* store,
                              const RGWBucketInfo& bucket_info,
                              const rgw::bucket_log_layout_generation& log_layout)
    : RGWSimpleCoroutine(store->ctx()), store(store),
      bucket_info(bucket_info), log_layout(log_layout) {}

  int send_request(const DoutPrefixProvider *dpp) override {
    cn = stack->create_completion_notifier();
    return store->svc()->bilog_rados->remove_log_shards(
        dpp, bucket_info, log_layout, cn->completion());
  }
  int request_complete() override {
    int r = cn->completion()->get_return_value();
    set_status() << "FIFO bilog remove shards complete. ret=" << r;
    return r;
  }
};

struct StatusShards {
  uint64_t generation = 0;
  BucketSyncState state = BucketSyncState::Init; //< not reported by old peers
  std::vector<rgw_bucket_shard_sync_info> shards;
};

class RGWReadRemoteStatusShardsCR : public RGWCoroutine {
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore* const store;
  CephContext *cct;
  RGWHTTPManager *http;
  std::string bucket_instance;
  const rgw_zone_id zid;
  const std::string& zone_id;
  StatusShards *p;

public:
  RGWReadRemoteStatusShardsCR(const DoutPrefixProvider *dpp,
				    rgw::sal::RadosStore* const store,
            CephContext *cct,
            RGWHTTPManager *http,
				    std::string bucket_instance,
            const rgw_zone_id zid,
            const std::string& zone_id,
            StatusShards *p)
    : RGWCoroutine(cct), dpp(dpp), store(store),
      cct(cct), http(http), bucket_instance(bucket_instance),
      zid(zid), zone_id(zone_id), p(p) {}

  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        auto& zone_conn_map = store->svc()->zone->get_zone_conn_map();
        auto ziter = zone_conn_map.find(zid);
        if (ziter == zone_conn_map.end()) {
          ldpp_dout(dpp, 0) << "WARNING: no connection to zone " << zid << ", can't trim bucket: " << bucket_instance << dendl;
          return set_cr_error(-ECANCELED);
        }

        // query data sync status from each sync peer
        rgw_http_param_pair params[] = {
          { "type", "bucket-index" },
          { "status", nullptr },
          { "options", "merge" },
          { "bucket", bucket_instance.c_str() }, /* equal to source-bucket when `options==merge` and source-bucket
                                                    param is not provided */
          { "source-zone", zone_id.c_str() },
          { "version", "2" },
          { nullptr, nullptr }
        };

        call(new RGWReadRESTResourceCR<StatusShards>(cct, ziter->second, http, "/admin/log/", params, p));
      }

      if (retcode < 0 && retcode != -ENOENT) {
        return set_cr_error(retcode);
      } else if (retcode == -ENOENT) {
        // the peer has no bucket-index sync status for this bucket which does
        // not by itself mean it is deleted there (an uninitialized sync status,
        // e.g. no data written yet, looks the same). UINT64_MAX just excludes
        // this peer from the minimum trim generation; we will confirm real
        // deletion via the bucket entrypoint before removing anything.
        p->generation = UINT64_MAX;
        ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << ": peer zone=" << zid.id << " has no sync status (-ENOENT); "
          << "excluding it from the trim generation" << dendl;
      }

      return set_cr_done();
    }
    return 0;
  }
};


/// result of a metadata GET for a bucket ENTRYPOINT, unwrapping the
/// {"key":..., "ver":..., "mtime":..., "data":{...}} envelope returned by
/// /admin/metadata/bucket/<key>
struct RGWBucketEntrypointMetadataResult {
  RGWBucketEntryPoint data;

  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("data", data, obj);
  }
};

/// Resolve a bucket's entrypoint to the instance id it currently points at.
///
/// The entrypoint is a reliable deletion signal: its removal is a real metadata
/// op (unlike the no-op instance removal), so its absence means a deletion has synced.
/// But a zone's *local* entrypoint copy is not authoritative during creation: the
/// instance syncs to peers before the entrypoint does (put_linked_bucket_info() in
/// rgw_rados.cc writes the instance, then the entrypoint), so a peer can hold the
/// instance without yet holding the entrypoint: i.e., indistinguishable locally from
/// a real deletion.
/// The metadata master is authoritative and has the entrypoint immediately on
/// creation, so consult it, unless this zone is the master, whose local copy
/// is itself authoritative.
///
/// On success sets *bucket_id to the resolved instance id, or empty if the
/// entrypoint no longer exists. Returns an error only if the authoritative copy
/// could not be read (the caller should then skip and retry on a later cycle).
class RGWReadMasterBucketEntrypointCR : public RGWCoroutine {
  rgw::sal::RadosStore* const store;
  RGWHTTPManager *http;
  const rgw_bucket bucket;
  std::string *bucket_id;
  std::shared_ptr<rgw_get_bucket_info_result> local_result;
  RGWBucketEntrypointMetadataResult master_result;

public:
  RGWReadMasterBucketEntrypointCR(rgw::sal::RadosStore* store,
                                  RGWHTTPManager *http,
                                  const rgw_bucket& bucket,
                                  std::string *bucket_id)
    : RGWCoroutine(store->ctx()), store(store), http(http),
      bucket(bucket), bucket_id(bucket_id),
      local_result(make_shared<rgw_get_bucket_info_result>()) {}

  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      if (store->svc()->zone->is_meta_master()) {
        yield call(new RGWGetBucketInfoCR(store->svc()->async_processor, store,
                                          {bucket.tenant, bucket.name},
                                          local_result, dpp));
        if (retcode == -ENOENT) {
          bucket_id->clear();
          return set_cr_done();
        }
        if (retcode < 0) {
          return set_cr_error(retcode);
        }
        *bucket_id = local_result->bucket ? local_result->bucket->get_bucket_id()
                                          : std::string();
        return set_cr_done();
      }

      yield {
        auto *master_conn = store->svc()->zone->get_master_conn();
        if (!master_conn) {
          ldpp_dout(dpp, 0) << "WARNING: no connection to metadata master zone, "
            "can't resolve entrypoint for bucket=" << bucket << dendl;
          return set_cr_error(-ECANCELED);
        }
        std::string key = rgw_bucket(bucket.tenant, bucket.name).get_key();
        rgw_http_param_pair params[] = { { "key", key.c_str() }, { nullptr, nullptr } };
        call(new RGWReadRESTResourceCR<RGWBucketEntrypointMetadataResult>(
          cct, master_conn, http, "/admin/metadata/bucket", params, &master_result));
      }
      if (retcode == -ENOENT) {
        bucket_id->clear();
        return set_cr_done();
      }
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      *bucket_id = master_result.data.bucket.bucket_id;
      return set_cr_done();
    }
    return 0;
  }
};


/// trim the bilog of all of the given bucket instance's shards
class BucketTrimInstanceCR : public RGWCoroutine {
  static constexpr auto MAX_RETRIES = 25u;
  rgw::sal::RadosStore* const store;
  RGWHTTPManager *const http;
  BucketTrimObserver *const observer;
  std::string bucket_instance;
  rgw_bucket_get_sync_policy_params get_policy_params;
  std::shared_ptr<rgw_bucket_get_sync_policy_result> source_policy;
  std::string cur_entrypoint_bucket_id;
  rgw_bucket bucket;
  const std::string& zone_id; //< my zone id
  RGWBucketInfo _bucket_info;
  const RGWBucketInfo *pbucket_info; //< pointer to bucket instance info to locate bucket indices
  int child_ret = 0;
  const DoutPrefixProvider *dpp;
  std::vector<StatusShards> peer_status; //< sync status for each peer
  std::shared_ptr<RGWGenericAsyncCR::Action> heal;

  /// The log generation to trim
  rgw::bucket_log_layout_generation totrim;

  /// Generation to be cleaned/New bucket info (if any)
  std::optional<std::pair<RGWBucketInfo,
			  rgw::bucket_log_layout_generation>> clean_info;
  /// Maximum number of times to attempt to put bucket info
  unsigned retries = 0;

  int take_min_generation() {
    // Initialize the min_generation to the bucket's current
    // generation, used in case we have no peers.
    auto min_generation = pbucket_info->layout.logs.back().gen;

    // Determine the minimum generation
    if (auto m = std::min_element(peer_status.begin(),
				  peer_status.end(),
				  [](const StatusShards& l,
				     const StatusShards& r) {
				    return l.generation < r.generation;
				  }); m != peer_status.end()) {
      min_generation = m->generation;
    }

    if (min_generation == UINT64_MAX) {
      // no peer is syncing this bucket (all returned -ENOENT); this alone does
      // not confirm deletion: we will check the entrypoint before cleanup.
      totrim.gen = UINT64_MAX;
      return 0;
    }

    ldpp_dout(dpp, 10) << "min_generation is " << min_generation << dendl;
    auto& logs = pbucket_info->layout.logs;
    auto log = std::find_if(logs.begin(), logs.end(),
			    rgw::matches_gen(min_generation));
    if (log == logs.end()) {
      ldpp_dout(dpp, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
			<< "ERROR: No log layout for min_generation="
			<< min_generation << dendl;
      return -ENOENT;
    }

    totrim = *log;
    return 0;
  }

  // every peer returned -ENOENT for this bucket's sync status (no peer is
  // syncing it). NOTE: this alone does not confirm deletion. A live bucket
  // whose sync status is not yet initialized looks the same; the entrypoint
  // check in operate() disambiguates.
  bool all_peers_report_bucket_gone() const {
    return totrim.gen == UINT64_MAX;
  }

  // the local layout already carries the Deleted flag, i.e. metadata sync has
  // delivered the deletion to this zone. That is authoritative on its own, so
  // the normal Deleted-driven cleanup applies and we can skip the entrypoint
  // round-trip to the metadata master.
  bool locally_confirmed_deleted() const {
    return pbucket_info->layout.logs.back().layout.type == rgw::BucketLogType::Deleted;
  }

  /// If there is a generation below the minimum, prepare to clean it up.
  int maybe_remove_generation() {
    if (clean_info)
      return 0;

    bool deleted_type = locally_confirmed_deleted();
    if (pbucket_info->layout.logs.front().gen < totrim.gen ||
      (pbucket_info->layout.logs.front().gen <= totrim.gen && deleted_type)) {
      clean_info = {*pbucket_info, {}};
      auto log = clean_info->first.layout.logs.cbegin();
      clean_info->second = *log;

      // the local zone still sees this bucket as a normal live bucket
      // with one generation and no Deleted flag.
      if (clean_info->first.layout.logs.size() == 1 && !deleted_type) {
	if (!all_peers_report_bucket_gone()) { // unexpected: a peer reported a real generation but local has only one
	  ldpp_dout(dpp, -1)
	    << "Critical error! Attempt to remove only log generation! "
	    << "log.gen=" << log->gen << ", totrim.gen=" << totrim.gen
	    << dendl;
	  return -EIO;
	}
	ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
	  << " all peers gone, deferring instance removal" << dendl;
	clean_info = std::nullopt;
	return 0;
      }
      clean_info->first.layout.logs.erase(log);
    }
    return 0;
  }


 public:
  BucketTrimInstanceCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                       BucketTrimObserver *observer,
                       const std::string& bucket_instance,
                       const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store),
      http(http), observer(observer),
      bucket_instance(bucket_instance),
      zone_id(store->svc()->zone->get_zone().id),
      dpp(dpp) {
    rgw_bucket_parse_bucket_key(cct, bucket_instance, &bucket, nullptr);
    source_policy = make_shared<rgw_bucket_get_sync_policy_result>();
  }

  int operate(const DoutPrefixProvider *dpp) override;
};

namespace {
/// populate the status with the minimum stable marker of each shard
int take_min_status(
  CephContext *cct,
  const uint64_t min_generation,
  std::vector<StatusShards>::const_iterator first,
  std::vector<StatusShards>::const_iterator last,
  std::vector<std::string> *status, const DoutPrefixProvider *dpp) {
  for (auto peer = first; peer != last; ++peer) {
    // Peers on later generations don't get a say in the matter
    if (peer->generation > min_generation) {
      continue;
    }
    if (peer->shards.size() != status->size()) {
    ldpp_dout(dpp, 5) << __PRETTY_FUNCTION__ << ":"
    << "ERROR: shards don't match. peer shard:" << peer->shards.size() << " my shards:" << status->size()
    << "for generation:" << peer->generation << dendl;
      // all peers must agree on the number of shards
      return -EINVAL;
    }

    auto m = status->begin();
    for (auto& shard : peer->shards) {
      auto& marker = *m++;
      // always take the first marker, or any later marker that's smaller
      if (peer == first || marker > shard.inc_marker.position) {
	marker = std::move(shard.inc_marker.position);
      }
    }
  }
  return 0;
}
}

template<>
inline int parse_decode_json<StatusShards>(
  StatusShards& s, bufferlist& bl)
{
  JSONParser p;
  if (!p.parse(bl.c_str(), bl.length())) {
    return -EINVAL;
  }

  try {
    bilog_status_v2 v;
    decode_json_obj(v, &p);
    s.generation = v.sync_status.incremental_gen;
    s.state = v.sync_status.state;
    s.shards = std::move(v.inc_status);
  } catch (JSONDecoder::err& e) {
    try {
      // Fall back if we're talking to an old node that can't give v2
      // output.
      s.generation = 0;
      decode_json_obj(s.shards, &p);
    } catch (JSONDecoder::err& e) {
      return -EINVAL;
    }
  }
  return 0;
}

/// coroutine that trims all shards of an InIndex bilog generation.
class TrimInIndexGenerationCR : public RGWCoroutine {
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore* const store;
  const RGWBucketInfo& bucket_info;
  const rgw::bucket_log_layout_generation& totrim;
  const std::vector<StatusShards>& peer_status;
  std::vector<std::string> min_markers;

 public:
  TrimInIndexGenerationCR(const DoutPrefixProvider *dpp,
                          rgw::sal::RadosStore* store,
                          const RGWBucketInfo& bucket_info,
                          const rgw::bucket_log_layout_generation& totrim,
                          const std::vector<StatusShards>& peer_status)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store),
      bucket_info(bucket_info), totrim(totrim), peer_status(peer_status) {}

  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      min_markers.assign(std::max(1u, rgw::num_shards(totrim.layout.in_index)),
                         RGWSyncLogTrimCR::max_marker);
      retcode = take_min_status(cct, totrim.gen, peer_status.cbegin(),
                                peer_status.cend(), &min_markers, dpp);
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to correlate InIndex bucket sync status from peers" << dendl;
        return set_cr_error(retcode);
      }
      ldpp_dout(dpp, 10) << "trimming InIndex bilogs for bucket=" << bucket_info.bucket
                         << " markers=" << min_markers
                         << ", shards=" << min_markers.size() << dendl;
      yield call(new BucketTrimShardCollectCR(dpp, store, bucket_info,
                                              totrim.layout.in_index, min_markers));
      if (retcode == -ENOENT) {
        retcode = 0; // not fatal: shard removed unexpectedly
      }
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to trim InIndex bilog shards: "
                          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

class TrimFIFOGenerationCR : public RGWCoroutine {
  const DoutPrefixProvider *dpp;
  rgw::sal::RadosStore* const store;
  const RGWBucketInfo& bucket_info;
  const rgw::bucket_log_layout_generation& totrim;
  const std::vector<StatusShards>& peer_status;
  std::vector<std::string> min_markers;

 public:
  TrimFIFOGenerationCR(const DoutPrefixProvider *dpp,
                       rgw::sal::RadosStore* store,
                       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_log_layout_generation& totrim,
                       const std::vector<StatusShards>& peer_status)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store),
      bucket_info(bucket_info), totrim(totrim), peer_status(peer_status) {}

  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      min_markers.assign(std::max(1u, rgw::num_shards(totrim.layout.fifo)),
                         RGWSyncLogTrimCR::max_marker);
      retcode = take_min_status(cct, totrim.gen, peer_status.cbegin(),
                                peer_status.cend(), &min_markers, dpp);
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to correlate FIFO bucket sync status from peers" << dendl;
        return set_cr_error(retcode);
      }
      ldpp_dout(dpp, 10) << "trimming FIFO bilogs for bucket=" << bucket_info.bucket
                         << " gen=" << totrim.gen
                         << " markers=" << min_markers << dendl;
      yield {
        for (size_t i = 0; i < min_markers.size(); ++i) {
          const auto& m = min_markers[i];
          if (m.empty() || m == RGWSyncLogTrimCR::max_marker) {
            continue;
          }
          ldpp_dout(dpp, 10) << "trimming FIFO bilog shard " << i
              << " of " << bucket_info.bucket << " at marker " << m << dendl;
          spawn(new RGWFIFOBILogTrimShardCR(dpp, store, bucket_info,
                                             totrim, static_cast<int>(i), m),
                false);
        }
      }
      // -ENOENT means the shard was already trimmed/removed.
      retcode = 0;
      while (retcode == 0 && num_spawned() > 0) {
        yield wait_for_child();
        int r = 0;
        collect_next(&r);
        if (r < 0 && r != -ENOENT) {
          retcode = r;
        }
      }
      drain_all();
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to trim FIFO bilog shards: "
                          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

/// per bilog shard, the oldest marker of the peers that may be stuck on it
using PeerMarkers = std::vector<std::optional<std::string>>;

namespace {
std::optional<ceph::real_time> heal_stuck_before(std::chrono::seconds heal_age)
{
  const auto now = ceph::real_clock::now();
  // don't wrap around the epoch
  if (heal_age.count() <= 0 ||
      heal_age >= std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch())) {
    return std::nullopt;
  }
  return now - heal_age;
}

/// for each shard, the oldest marker of the peers whose last synced entry on it is older than stuck_before
PeerMarkers take_idle_inc_markers(uint64_t gen, const std::vector<StatusShards>& peer_status, size_t num_shards,
                                  ceph::real_time stuck_before)
{
  PeerMarkers markers(num_shards);
  for (const auto& peer : peer_status) {
    if (peer.generation != gen || peer.state != BucketSyncState::Incremental || peer.shards.size() != num_shards) {
      continue;
    }
    for (size_t i = 0; i < num_shards; ++i) {
      const auto& inc_marker = peer.shards[i].inc_marker;
      if (inc_marker.timestamp > stuck_before) {
        continue;
      }
      // drop the "<shard>#" prefix so it compares with the bilog's own markers
      auto m = BucketIndexShardsManager::get_shard_marker(inc_marker.position);
      if (!markers[i] || m < *markers[i]) {
        markers[i] = std::move(m);
      }
    }
  }
  return markers;
}
}

/// adds a datalog entry for each shard where the oldest entry a peer hasn't synced is older than stuck_before
struct HealBILogShards : RGWGenericAsyncCR::Action {
  const DoutPrefixProvider* const dpp;
  rgw::sal::RadosStore* const store;
  const RGWBucketInfo bucket_info;
  const rgw::bucket_log_layout_generation log;
  const ceph::real_time stuck_before;
  const PeerMarkers peer_markers;

  HealBILogShards(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store, const RGWBucketInfo& bucket_info,
                  const rgw::bucket_log_layout_generation& log, ceph::real_time stuck_before,
                  PeerMarkers peer_markers)
    : dpp(dpp), store(store), bucket_info(bucket_info), log(log), stuck_before(stuck_before),
      peer_markers(std::move(peer_markers))
  {}

  int operate() override {
    std::map<int, std::string> markers; //< newest entry of each shard
    int r = store->svc()->bilog_rados->get_log_status(dpp, bucket_info, log, -1, &markers, null_yield);
    if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to get bilog status of bucket=" << bucket_info.bucket.get_key() << ": "
          << cpp_strerror(r) << dendl;
      return r;
    }
    // unsharded indexes log their datalog entries for shard -1
    const bool unsharded = log.layout.type == rgw::BucketLogType::InIndex && log.layout.in_index.layout.num_shards == 0;
    int ret = 0;
    for (const auto& [shard_id, marker] : markers) {
      if (shard_id < 0 || std::cmp_greater_equal(shard_id, peer_markers.size())) {
        continue;
      }
      const auto& peer_marker = peer_markers[shard_id];
      if (!peer_marker || *peer_marker >= marker) {
        continue;
      }
      // the oldest entry the peer hasn't synced
      std::string after = *peer_marker;
      std::list<rgw_bi_log_entry> entries;
      r = store->svc()->bilog_rados->log_list(dpp, null_yield, bucket_info, log, shard_id, after, 1, entries, nullptr);
      if (r < 0) {
        ldpp_dout(dpp, 4) << "failed to list bilog of bucket=" << bucket_info.bucket.get_key() << " shard=" << shard_id
            << ": " << cpp_strerror(r) << dendl;
        ret = r;
        continue;
      }
      if (entries.empty() || entries.front().timestamp > stuck_before) {
        continue;
      }
      r = store->svc()->datalog_rados->add_entry(dpp, bucket_info, log, unsharded ? -1 : shard_id, null_yield);
      if (r < 0) {
        ldpp_dout(dpp, 4) << "failed to add datalog entry for bucket=" << bucket_info.bucket.get_key()
            << " shard=" << shard_id << ": " << cpp_strerror(r) << dendl;
        ret = r;
        continue;
      }
      if (perfcounter) {
        perfcounter->inc(l_rgw_bilog_trim_heal);
      }
      const auto& stuck = entries.front();
      ldpp_dout(dpp, 1) << "auto-trim added a datalog entry for bucket=" << bucket_info.bucket.get_key()
          << " gen=" << log.gen << " shard=" << shard_id << ": a peer is stuck at marker=" << *peer_marker
          << " (newest=" << marker << "), oldest unsynced entry: id=" << stuck.id << " op=" << stuck.op
          << " object=" << stuck.object << " instance=" << stuck.instance << " timestamp=" << stuck.timestamp
          << " tag=" << stuck.tag << " flags=" << stuck.bilog_flags << dendl;
    }
    return ret;
  }
};

int BucketTrimInstanceCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    ldpp_dout(dpp, 1) << "starting trim on bucket=" << bucket_instance << dendl;

    get_policy_params.zone = zone_id;
    get_policy_params.bucket = bucket;
    yield call(new RGWBucketGetSyncPolicyHandlerCR(store->svc()->async_processor,
                                                   store,
                                                   get_policy_params,
                                                   source_policy,
                                                   dpp));
    if (retcode < 0) {
      if (retcode != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: failed to fetch policy handler for bucket=" << bucket << dendl;
      }

      return set_cr_error(retcode);
    }

    if (auto& opt_bucket_info = source_policy->policy_handler->get_bucket_info();
        opt_bucket_info) {
      pbucket_info = &(*opt_bucket_info);
    } else {
      /* this shouldn't really happen */
      return set_cr_error(-ENOENT);
    }

    // vector buckets are local to the zone and are never synced, so no peer
    // holds a sync status for them, and they have no S3 entrypoint. trimming
    // one would mistake it for a deleted bucket and remove its instance
    if (pbucket_info->is_vector()) {
      ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << " is a vector bucket, skipping trim" << dendl;
      return set_cr_done();
    }

    if (pbucket_info->layout.logs.empty()) {
      return set_cr_done(); // no bilogs to trim
    }

    // query peers for sync status
    set_status("fetching sync status from relevant peers");
    yield {
      const auto& all_dests = source_policy->policy_handler->get_all_dests();

      vector<rgw_zone_id> zids;
      rgw_zone_id last_zid;
      for (auto& diter : all_dests) {
        const auto& zid = diter.first;
        if (zid == last_zid) {
          continue;
        }
        last_zid = zid;
        zids.push_back(zid);
      }

      peer_status.resize(zids.size());

      auto p = peer_status.begin();
      for (auto& zid : zids) {
        spawn(new RGWReadRemoteStatusShardsCR(dpp, store, cct, http, bucket_instance, zid, zone_id, &*p), false);
        ++p;
      }
    }
    // wait for a response from each peer. all must respond to attempt trim
    while (num_spawned()) {
      yield wait_for_child();
      collect(&child_ret, nullptr);
      if (child_ret < 0) {
        drain_all();
        return set_cr_error(child_ret);
      }
    }

    // Determine the minimum generation
    retcode = take_min_generation();
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to find minimum generation" << dendl;
      return set_cr_error(retcode);
    }

    // When all peers report -ENOENT the bucket may be deleted, or it may be a
    // live bucket whose sync status is not yet initialized (both look the same).
    // But, if the local layout already carries the Deleted flag, metadata sync has
    // delivered the deletion and that is authoritative on its own; i.e., go through
    // to the normal Deleted-driven cleanup below. Otherwise, confirm real deletion
    // by resolving the authoritative entrypoint before touching the instance
    // metadata; only an absent (or repointed) entrypoint means this instance is
    // truly gone.
    if (all_peers_report_bucket_gone() && !locally_confirmed_deleted()) {
      yield call(new RGWReadMasterBucketEntrypointCR(store, http, bucket,
                                                     &cur_entrypoint_bucket_id));
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "bucket=" << bucket_instance
          << " could not confirm deletion via entrypoint: " << cpp_strerror(retcode)
          << ", skipping to avoid removing a live bucket" << dendl;
        return set_cr_done();
      }
      if (cur_entrypoint_bucket_id == pbucket_info->bucket.bucket_id) {
        // entrypoint still resolves to this instance: the bucket is live and its
        // sync status must be uninitialized, not deleted. Leave it alone.
        ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << " still has a live entrypoint, skipping (not deleted)" << dendl;
        return set_cr_done();
      }
      ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
        << " entrypoint absent or repointed, treating as deleted" << dendl;
    }

    retcode = maybe_remove_generation();
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "error removing old generation from log: "
			<< cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }

    // The no-Deleted-flag orphan path (#70858): all peers are gone, the
    // entrypoint check above confirmed the bucket is deleted, and there's no
    // generation cleanup pending. This is only reachable when the Deleted flag
    // never arrived. What remains is a single InIndex generation, so remove the
    // orphaned instance metadata directly.
    if (all_peers_report_bucket_gone() && !clean_info) {
      ldpp_dout(dpp, 1) << "all peers report bucket gone, removing "
			 << "orphaned bucket instance metadata" << dendl;
      _bucket_info = *pbucket_info;
      yield call(new RGWRemoveBucketInstanceInfoCR(
	store->svc()->async_processor,
	store, _bucket_info.bucket,
	_bucket_info, nullptr, dpp));
      if (retcode < 0 && retcode != -ENOENT) {
	ldpp_dout(dpp, 0) << "failed to remove instance bucket info: "
			  << cpp_strerror(retcode) << dendl;
	return set_cr_error(retcode);
      }
      observer->on_bucket_trimmed(std::move(bucket_instance));
      return set_cr_done();
    }

    if (clean_info) {
      if (clean_info->second.layout.type != rgw::BucketLogType::InIndex &&
	  clean_info->second.layout.type != rgw::BucketLogType::FIFO) {
	ldpp_dout(dpp, 0) << "Unable to clean log of unknown type "
			  << clean_info->second.layout.type << dendl;
	return set_cr_error(-EINVAL);
      }

      yield call(new BucketCleanIndexCollectCR(dpp, store, clean_info->first,
					       clean_info->second.layout.in_index));
      if (retcode < 0) {
	ldpp_dout(dpp, 0) << "failed to remove bucket-index shards for retired generation: "
			  << cpp_strerror(retcode) << dendl;
	return set_cr_error(retcode);
      }

      // -ENOENT is tolerated for idempotency on re-runs.
      if (clean_info->second.layout.type == rgw::BucketLogType::FIFO) {
	yield call(new RGWFIFOBILogRemoveShardsCR(store, clean_info->first,
						  clean_info->second));
	if (retcode < 0 && retcode != -ENOENT) {
	  ldpp_dout(dpp, 0) << "failed to remove FIFO log shards for retired generation: "
			    << cpp_strerror(retcode) << dendl;
	  return set_cr_error(retcode);
	}
      }

      while (clean_info && retries < MAX_RETRIES) {
	yield call(new RGWPutBucketInstanceInfoCR(
		     store->svc()->async_processor,
		     store, clean_info->first, false, {},
		     no_change_attrs(), dpp));

	// Raced, try again.
	if (retcode == -ECANCELED) {
	  yield call(new RGWGetBucketInstanceInfoCR(
		       store->svc()->async_processor,
		       store, clean_info->first.bucket,
		       &(clean_info->first), nullptr, dpp));
	  if (retcode < 0) {
	    ldpp_dout(dpp, 0) << "failed to get bucket info: "
			      << cpp_strerror(retcode) << dendl;
	    return set_cr_error(retcode);
	  }
	  if (clean_info->first.layout.logs.front().gen ==
	      clean_info->second.gen) {
	    clean_info->first.layout.logs.erase(
	      clean_info->first.layout.logs.begin());
	    ++retries;
	    continue;
	  }
	  // Raced, but someone else did what we needed to.
	  retcode = 0;
	}

	if (retcode < 0) {
	  ldpp_dout(dpp, 0) << "failed to put bucket info: "
			    << cpp_strerror(retcode) << dendl;
	  return set_cr_error(retcode);
	}

  //remove bucket instance metadata
  if (clean_info->first.layout.logs.front().layout.type == rgw::BucketLogType::Deleted) {
    yield call(new RGWRemoveBucketInstanceInfoCR(
      store->svc()->async_processor,
      store, clean_info->first.bucket,
      clean_info->first, nullptr, dpp));
    if (retcode < 0) {
      ldpp_dout(dpp, 0) << "failed to remove instance bucket info: "
                        << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
  }

	clean_info = std::nullopt;
      }
    } else {
      // no old generation to clean. trim the active generation instead.
      if (totrim.layout.type == rgw::BucketLogType::InIndex) {
	set_status("trimming InIndex bilog shards");
	yield call(new TrimInIndexGenerationCR(dpp, store, *pbucket_info,
					       totrim, peer_status));
      } else if (totrim.layout.type == rgw::BucketLogType::FIFO) {
	set_status("trimming FIFO bilog shards");
	yield call(new TrimFIFOGenerationCR(dpp, store, *pbucket_info,
					    totrim, peer_status));
      } else {
	ldpp_dout(dpp, 0) << "Unable to trim log of unknown type "
			  << totrim.layout.type << dendl;
	return set_cr_error(-EINVAL);
      }
      if (retcode < 0) {
	return set_cr_error(retcode);
      }

      if (auto stuck_before = heal_stuck_before(
              cct->_conf.get_val<std::chrono::seconds>("rgw_sync_log_trim_heal_age"));
          stuck_before) {
        if (auto markers = take_idle_inc_markers(totrim.gen, peer_status, rgw::num_shards(totrim), *stuck_before);
            std::ranges::any_of(markers, [] (const auto& m) { return m.has_value(); })) {
          heal = std::make_shared<HealBILogShards>(dpp, store, *pbucket_info, totrim, *stuck_before,
                                                   std::move(markers));
        }
      }
      if (heal) {
        set_status("adding datalog entries for shards that peers are stuck on");
        yield call(new RGWGenericAsyncCR(cct, store->svc()->async_processor, heal));
      }
    }

    observer->on_bucket_trimmed(std::move(bucket_instance));
    return set_cr_done();
  }
  return 0;
}

/// trim each bucket instance while limiting the number of concurrent operations

class BucketTrimInstanceCollectCR : public RGWShardCollectCR {
  rgw::sal::RadosStore* const store;
  RGWHTTPManager *const http;
  BucketTrimObserver *const observer;
  std::vector<std::string>::const_iterator bucket;
  std::vector<std::string>::const_iterator end;
  const DoutPrefixProvider *dpp;

  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to trim bucket instance: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  BucketTrimInstanceCollectCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                              BucketTrimObserver *observer,
                              const std::vector<std::string>& buckets,
                              int max_concurrent,
                              const DoutPrefixProvider *dpp)
    : RGWShardCollectCR(store->ctx(), max_concurrent),
      store(store), http(http), observer(observer),
      bucket(buckets.begin()), end(buckets.end()),
      dpp(dpp)
  {}
  bool spawn_next() override;
};

bool BucketTrimInstanceCollectCR::spawn_next()
{
  if (bucket == end) {
    return false;
  }
  spawn(new BucketTrimInstanceCR(store, http, observer, *bucket, dpp), false);
  ++bucket;
  return true;
}

/// correlate the replies from each peer gateway into the given counter
int accumulate_peer_counters(bufferlist& bl, BucketChangeCounter& counter)
{
  counter.clear();

  try {
    // decode notify responses
    auto p = bl.cbegin();
    std::map<std::pair<uint64_t, uint64_t>, bufferlist> replies;
    std::set<std::pair<uint64_t, uint64_t>> timeouts;
    decode(replies, p);
    decode(timeouts, p);

    for (auto& peer : replies) {
      auto q = peer.second.cbegin();
      TrimCounters::Response response;
      decode(response, q);
      for (const auto& b : response.bucket_counters) {
        counter.insert(b.bucket, b.count);
      }
    }
  } catch (const buffer::error& e) {
    return -EIO;
  }
  return 0;
}

/// metadata callback has the signature bool(string&& key, string&& marker)
using MetadataListCallback = std::function<bool(std::string&&, std::string&&)>;

/// lists metadata keys, passing each to a callback until it returns false.
/// on reaching the end, it will restart at the beginning and list up to the
/// initial marker
class AsyncMetadataList : public RGWAsyncRadosRequest {
  CephContext *const cct;
  RGWMetadataManager *const mgr;
  const std::string section;
  const std::string start_marker;
  MetadataListCallback callback;

  int _send_request(const DoutPrefixProvider *dpp) override;
 public:
  AsyncMetadataList(CephContext *cct, RGWCoroutine *caller,
                    RGWAioCompletionNotifier *cn, RGWMetadataManager *mgr,
                    const std::string& section, const std::string& start_marker,
                    const MetadataListCallback& callback)
    : RGWAsyncRadosRequest(caller, cn), cct(cct), mgr(mgr),
      section(section), start_marker(start_marker), callback(callback)
  {}
};

int AsyncMetadataList::_send_request(const DoutPrefixProvider *dpp)
{
  void* handle = nullptr;
  std::list<std::string> keys;
  bool truncated{false};
  std::string marker;

  // start a listing at the given marker
  int r = mgr->list_keys_init(dpp, section, start_marker, &handle);
  if (r == -EINVAL) {
    // restart with empty marker below
  } else if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to init metadata listing: "
        << cpp_strerror(r) << dendl;
    return r;
  } else {
    ldpp_dout(dpp, 20) << "starting metadata listing at " << start_marker << dendl;

    // release the handle when scope exits
    auto g = make_scope_guard([=, this] { mgr->list_keys_complete(handle); });

    do {
      // get the next key and marker
      r = mgr->list_keys_next(dpp, handle, 1, keys, &truncated);
      if (r < 0) {
        ldpp_dout(dpp, 10) << "failed to list metadata: "
            << cpp_strerror(r) << dendl;
        return r;
      }
      marker = mgr->get_marker(handle);

      if (!keys.empty()) {
        ceph_assert(keys.size() == 1);
        auto& key = keys.front();
        if (!callback(std::move(key), std::move(marker))) {
          return 0;
        }
      }
    } while (truncated);

    if (start_marker.empty()) {
      // already listed all keys
      return 0;
    }
  }

  // restart the listing from the beginning (empty marker)
  handle = nullptr;

  r = mgr->list_keys_init(dpp, section, "", &handle);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to restart metadata listing: "
        << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "restarting metadata listing" << dendl;

  // release the handle when scope exits
  auto g = make_scope_guard([=, this] { mgr->list_keys_complete(handle); });
  do {
    // get the next key and marker
    r = mgr->list_keys_next(dpp, handle, 1, keys, &truncated);
    if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list metadata: "
          << cpp_strerror(r) << dendl;
      return r;
    }
    marker = mgr->get_marker(handle);

    if (!keys.empty()) {
      ceph_assert(keys.size() == 1);
      auto& key = keys.front();
      // stop at original marker
      if (marker > start_marker) {
        return 0;
      }
      if (!callback(std::move(key), std::move(marker))) {
        return 0;
      }
    }
  } while (truncated);

  return 0;
}

/// coroutine wrapper for AsyncMetadataList
class MetadataListCR : public RGWSimpleCoroutine {
  RGWAsyncRadosProcessor *const async_rados;
  RGWMetadataManager *const mgr;
  const std::string& section;
  const std::string& start_marker;
  MetadataListCallback callback;
  RGWAsyncRadosRequest *req{nullptr};
 public:
  MetadataListCR(CephContext *cct, RGWAsyncRadosProcessor *async_rados,
                 RGWMetadataManager *mgr, const std::string& section,
                 const std::string& start_marker,
                 const MetadataListCallback& callback)
    : RGWSimpleCoroutine(cct), async_rados(async_rados), mgr(mgr),
      section(section), start_marker(start_marker), callback(callback)
  {}
  ~MetadataListCR() override {
    request_cleanup();
  }

  int send_request(const DoutPrefixProvider *dpp) override {
    req = new AsyncMetadataList(cct, this, stack->create_completion_notifier(),
                                mgr, section, start_marker, callback);
    async_rados->queue(req);
    return 0;
  }
  int request_complete() override {
    return req->get_ret_status();
  }
  void request_cleanup() override {
    if (req) {
      req->finish();
      req = nullptr;
    }
  }
};

class BucketTrimCR : public RGWCoroutine {
  rgw::sal::RadosStore* const store;
  RGWHTTPManager *const http;
  const BucketTrimConfig& config;
  BucketTrimObserver *const observer;
  const rgw_raw_obj& obj;
  ceph::mono_time start_time;
  bufferlist notify_replies;
  BucketChangeCounter counter;
  std::vector<std::string> buckets; //< buckets selected for trim
  BucketTrimStatus status;
  RGWObjVersionTracker objv; //< version tracker for trim status object
  std::string last_cold_marker; //< position for next trim marker
  const DoutPrefixProvider *dpp;

  static const std::string section; //< metadata section for bucket instances
 public:
  BucketTrimCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
               const BucketTrimConfig& config, BucketTrimObserver *observer,
               const rgw_raw_obj& obj, const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store), http(http), config(config),
      observer(observer), obj(obj), counter(config.counter_size), dpp(dpp)
  {}

  int operate(const DoutPrefixProvider *dpp) override;
};

const std::string BucketTrimCR::section{"bucket.instance"};

int BucketTrimCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    start_time = ceph::mono_clock::now();

    if (config.buckets_per_interval) {
      // query watch/notify for hot buckets
      ldpp_dout(dpp, 10) << "fetching active bucket counters" << dendl;
      set_status("fetching active bucket counters");
      yield {
        // request the top bucket counters from each peer gateway
        const TrimNotifyType type = NotifyTrimCounters;
        TrimCounters::Request request{32};
        bufferlist bl;
        encode(type, bl);
        encode(request, bl);
        call(new RGWRadosNotifyCR(store, obj, bl, config.notify_timeout_ms,
                                  &notify_replies));
      }
      if (retcode < 0) {
        ldpp_dout(dpp, 10) << "failed to fetch peer bucket counters" << dendl;
        return set_cr_error(retcode);
      }

      // select the hottest buckets for trim
      retcode = accumulate_peer_counters(notify_replies, counter);
      if (retcode < 0) {
        ldout(cct, 4) << "failed to correlate peer bucket counters" << dendl;
        return set_cr_error(retcode);
      }
      buckets.reserve(config.buckets_per_interval);

      const int max_count = config.buckets_per_interval -
                            config.min_cold_buckets_per_interval;
      counter.get_highest(max_count,
        [this] (const std::string& bucket, int count) {
          buckets.push_back(bucket);
        });
    }

    if (buckets.size() < config.buckets_per_interval) {
      // read BucketTrimStatus for marker position
      set_status("reading trim status");
      using ReadStatus = RGWSimpleRadosReadCR<BucketTrimStatus>;
      yield call(new ReadStatus(dpp, store, obj, &status, true, &objv));
      if (retcode < 0) {
        ldpp_dout(dpp, 10) << "failed to read bilog trim status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      if (status.marker == "MAX") {
        status.marker.clear(); // restart at the beginning
      }
      ldpp_dout(dpp, 10) << "listing cold buckets from marker="
          << status.marker << dendl;

      set_status("listing cold buckets for trim");
      yield {
        // capture a reference so 'this' remains valid in the callback
        auto ref = boost::intrusive_ptr<RGWCoroutine>{this};
        // list cold buckets to consider for trim
        auto cb = [this, ref] (std::string&& bucket, std::string&& marker) {
          // filter out keys that we trimmed recently
          if (observer->trimmed_recently(bucket)) {
            return true;
          }
          // filter out active buckets that we've already selected
          auto i = std::find(buckets.begin(), buckets.end(), bucket);
          if (i != buckets.end()) {
            return true;
          }
          buckets.emplace_back(std::move(bucket));
          // remember the last cold bucket spawned to update the status marker
          last_cold_marker = std::move(marker);
          // return true if there's room for more
          return buckets.size() < config.buckets_per_interval;
        };

        call(new MetadataListCR(cct, store->svc()->async_processor,
                                store->ctl()->meta.mgr,
                                section, status.marker, cb));
      }
      if (retcode < 0) {
        ldout(cct, 4) << "failed to list bucket instance metadata: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
    }

    // trim bucket instances with limited concurrency
    set_status("trimming buckets");
    ldpp_dout(dpp, 1) << "collected " << buckets.size() << " buckets for trim" << dendl;
    yield call(new BucketTrimInstanceCollectCR(store, http, observer, buckets,
                                               config.concurrent_buckets, dpp));
    // ignore errors from individual buckets

    // write updated trim status
    if (!last_cold_marker.empty() && status.marker != last_cold_marker) {
      set_status("writing updated trim status");
      status.marker = std::move(last_cold_marker);
      ldpp_dout(dpp, 20) << "writing bucket trim marker=" << status.marker << dendl;
      using WriteStatus = RGWSimpleRadosWriteCR<BucketTrimStatus>;
      yield call(new WriteStatus(dpp, store, obj, status, &objv));
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to write updated trim status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
    }

    // notify peers that trim completed
    set_status("trim completed");
    yield {
      const TrimNotifyType type = NotifyTrimComplete;
      TrimComplete::Request request;
      bufferlist bl;
      encode(type, bl);
      encode(request, bl);
      call(new RGWRadosNotifyCR(store, obj, bl, config.notify_timeout_ms,
                                nullptr));
    }
    if (retcode < 0) {
      ldout(cct, 10) << "failed to notify peers of trim completion" << dendl;
      return set_cr_error(retcode);
    }

    ldpp_dout(dpp, 1) << "bucket index log processing completed in "
        << ceph::mono_clock::now() - start_time << dendl;
    return set_cr_done();
  }
  return 0;
}

class BucketTrimPollCR : public RGWCoroutine {
  rgw::sal::RadosStore* const store;
  RGWHTTPManager *const http;
  const BucketTrimConfig& config;
  BucketTrimObserver *const observer;
  const rgw_raw_obj& obj;
  const std::string name{"trim"}; //< lock name
  const std::string cookie;
  const DoutPrefixProvider *dpp;

 public:
  BucketTrimPollCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                   const BucketTrimConfig& config,
                   BucketTrimObserver *observer, const rgw_raw_obj& obj,
                   const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store), http(http),
      config(config), observer(observer), obj(obj),
      cookie(RGWSimpleRadosLockCR::gen_random_cookie(cct)),
      dpp(dpp) {}

  int operate(const DoutPrefixProvider *dpp) override;
};

int BucketTrimPollCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    for (;;) {
      set_status("sleeping");
      wait(utime_t{static_cast<time_t>(config.trim_interval_sec), 0});

      // prevent others from trimming for our entire wait interval
      set_status("acquiring trim lock");
      yield call(new RGWSimpleRadosLockCR(store->svc()->async_processor, store,
                                          obj, name, cookie,
                                          config.trim_interval_sec));
      if (retcode < 0) {
        ldout(cct, 4) << "failed to lock: " << cpp_strerror(retcode) << dendl;
        continue;
      }

      set_status("trimming");
      yield call(new BucketTrimCR(store, http, config, observer, obj, dpp));
      if (retcode < 0) {
        // on errors, unlock so other gateways can try
        set_status("unlocking");
        yield call(new RGWSimpleRadosUnlockCR(store->svc()->async_processor, store,
                                              obj, name, cookie));
      }
    }
  }
  return 0;
}

/// tracks a bounded list of events with timestamps. old events can be expired,
/// and recent events can be searched by key. expiration depends on events being
/// inserted in temporal order
template <typename T, typename Clock = ceph::coarse_mono_clock>
class RecentEventList {
 public:
  using clock_type = Clock;
  using time_point = typename clock_type::time_point;

  RecentEventList(size_t max_size, const ceph::timespan& max_duration)
    : events(max_size), max_duration(max_duration)
  {}

  /// insert an event at the given point in time. this time must be at least as
  /// recent as the last inserted event
  void insert(T&& value, const time_point& now) {
    // ceph_assert(events.empty() || now >= events.back().time)
    events.push_back(Event{std::move(value), now});
  }

  /// performs a linear search for an event matching the given key, whose type
  /// U can be any that provides operator==(U, T)
  template <typename U>
  bool lookup(const U& key) const {
    for (const auto& event : events) {
      if (key == event.value) {
        return true;
      }
    }
    return false;
  }

  /// remove events that are no longer recent compared to the given point in time
  void expire_old(const time_point& now) {
    const auto expired_before = now - max_duration;
    while (!events.empty() && events.front().time < expired_before) {
      events.pop_front();
    }
  }

 private:
  struct Event {
    T value;
    time_point time;
  };
  boost::circular_buffer<Event> events;
  const ceph::timespan max_duration;
};

namespace rgw {

// read bucket trim configuration from ceph context
void configure_bucket_trim(CephContext *cct, BucketTrimConfig& config)
{
  const auto& conf = cct->_conf;

  config.trim_interval_sec =
      conf.get_val<int64_t>("rgw_sync_log_trim_interval");
  config.counter_size = 512;
  config.buckets_per_interval =
      conf.get_val<int64_t>("rgw_sync_log_trim_max_buckets");
  config.min_cold_buckets_per_interval =
      conf.get_val<int64_t>("rgw_sync_log_trim_min_cold_buckets");
  config.concurrent_buckets =
      conf.get_val<int64_t>("rgw_sync_log_trim_concurrent_buckets");
  config.notify_timeout_ms = 10000;
  config.recent_size = 128;
  config.recent_duration = std::chrono::hours(2);
}

class BucketTrimManager::Impl : public TrimCounters::Server,
                                public BucketTrimObserver {
 public:
   rgw::sal::RadosStore* const store;
  const BucketTrimConfig config;

  const rgw_raw_obj status_obj;

  /// count frequency of bucket instance entries in the data changes log
  BucketChangeCounter counter;

  using RecentlyTrimmedBucketList = RecentEventList<std::string>;
  using clock_type = RecentlyTrimmedBucketList::clock_type;
  /// track recently trimmed buckets to focus trim activity elsewhere
  RecentlyTrimmedBucketList trimmed;

  /// serve the bucket trim watch/notify api
  BucketTrimWatcher watcher;

  /// protect data shared between data sync, trim, and watch/notify threads
  std::mutex mutex;

  Impl(rgw::sal::RadosStore* store, const BucketTrimConfig& config)
    : store(store), config(config),
      status_obj(store->svc()->zone->get_zone_params().log_pool, BucketTrimStatus::oid),
      counter(config.counter_size),
      trimmed(config.recent_size, config.recent_duration),
      watcher(store, status_obj, this)
  {}

  /// TrimCounters::Server interface for watch/notify api
  void get_bucket_counters(int count, TrimCounters::Vector& buckets) {
    buckets.reserve(count);
    std::lock_guard<std::mutex> lock(mutex);
    counter.get_highest(count, [&buckets] (const std::string& key, int count) {
                          buckets.emplace_back(key, count);
                        });
    ldout(store->ctx(), 20) << "get_bucket_counters: " << buckets << dendl;
  }

  void reset_bucket_counters() override {
    ldout(store->ctx(), 20) << "bucket trim completed" << dendl;
    std::lock_guard<std::mutex> lock(mutex);
    counter.clear();
    trimmed.expire_old(clock_type::now());
  }

  /// BucketTrimObserver interface to remember successfully-trimmed buckets
  void on_bucket_trimmed(std::string&& bucket_instance) override {
    ldout(store->ctx(), 20) << "trimmed bucket instance " << bucket_instance << dendl;
    std::lock_guard<std::mutex> lock(mutex);
    trimmed.insert(std::move(bucket_instance), clock_type::now());
  }

  bool trimmed_recently(const std::string_view& bucket_instance) override {
    std::lock_guard<std::mutex> lock(mutex);
    return trimmed.lookup(bucket_instance);
  }
};

BucketTrimManager::BucketTrimManager(rgw::sal::RadosStore* store,
                                     const BucketTrimConfig& config)
  : impl(new Impl(store, config))
{
}
BucketTrimManager::~BucketTrimManager() = default;

int BucketTrimManager::init()
{
  return impl->watcher.start(this);
}

void BucketTrimManager::on_bucket_changed(const std::string_view& bucket)
{
  std::lock_guard<std::mutex> lock(impl->mutex);
  // filter recently trimmed bucket instances out of bucket change counter
  if (impl->trimmed.lookup(bucket)) {
    return;
  }
  impl->counter.insert(std::string(bucket));
}

RGWCoroutine* BucketTrimManager::create_bucket_trim_cr(RGWHTTPManager *http)
{
  return new BucketTrimPollCR(impl->store, http, impl->config,
                              impl.get(), impl->status_obj, this);
}

RGWCoroutine* BucketTrimManager::create_admin_bucket_trim_cr(RGWHTTPManager *http)
{
  // return the trim coroutine without any polling
  return new BucketTrimCR(impl->store, http, impl->config,
                          impl.get(), impl->status_obj, this);
}

CephContext* BucketTrimManager::get_cct() const
{
  return impl->store->ctx();
}

unsigned BucketTrimManager::get_subsys() const
{
  return dout_subsys;
}

std::ostream& BucketTrimManager::gen_prefix(std::ostream& out) const
{
  return out << "rgw bucket trim manager: ";
}

} // namespace rgw

int bilog_trim(const DoutPrefixProvider* p, optional_yield y,
	       rgw::sal::RadosStore* store,
	       RGWBucketInfo& bucket_info, uint64_t gen, int shard_id,
	       std::string_view start_marker, std::string_view end_marker)
{
  auto& logs = bucket_info.layout.logs;
  auto log = std::find_if(logs.begin(), logs.end(), rgw::matches_gen(gen));
  if (log == logs.end()) {
    ldpp_dout(p, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
		    << "ERROR: no log layout with gen=" << gen << dendl;
    return -ENOENT;
  }

  auto log_layout = *log;

  auto r = store->svc()->bilog_rados->log_trim(p, y, bucket_info, log_layout, shard_id, start_marker, end_marker);
  if (r < 0) {
    ldpp_dout(p, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
		    << "ERROR: bilog_rados->log_trim returned r=" << r << dendl;
  }
  return r;
}
