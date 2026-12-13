// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <expected>
#include <span>
#include <string>
#include <vector>
#include <string_view>
#include "common/ceph_time.h"
#include "include/utime.h"
#include "include/common_fwd.h"
#include "rgw_notify_event_type.h"
#include "common/async/yield_context.h"
#include "cls/2pc_queue/cls_2pc_queue_types.h"
#include "rgw_pubsub.h"

// forward declarations
namespace rgw { class SiteConfig; }
namespace rgw::sal {
    class RadosStore;
    class RGWObject;
}

class RGWRados;
struct RGWBucketInfo;
struct rgw_obj_key;

namespace rgw::notify {

// initialize the notification manager
// notification manager is dequeuing the 2-phase-commit queues
// and send the notifications to the endpoints
bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
          const rgw::SiteConfig& site);

// shutdown the notification manager
void shutdown();

// create persistent delivery queue for a topic (endpoint)
// this operation also add a topic queue to the common (to all RGWs) list of all topics
int add_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y);

// remove persistent delivery queue for a topic (endpoint)
// this operation also remove the topic queue from the common (to all RGWs) list of all topics
int remove_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y);

// struct holding reservation information
// populated in the publish_reserve call
// then used to commit or abort the reservation
struct reservation_t {
  struct topic_t {
    topic_t(const std::string& _configurationId, const rgw_pubsub_topic& _cfg,
            cls_2pc_reservation::id_t _res_id,
            rgw::notify::EventType _event_type, uint64_t shard_id)
        : configurationId(_configurationId),
          cfg(_cfg),
          res_id(_res_id),
          event_type(_event_type),
          shard_id(shard_id){}

    const std::string configurationId;
    const rgw_pubsub_topic cfg;
    // res_id is reset after topic is committed/aborted
    cls_2pc_reservation::id_t res_id;
    rgw::notify::EventType event_type;
    uint64_t shard_id; 
  };

  const DoutPrefixProvider *const dpp;
  std::vector<topic_t> topics;
  RGWRados& rados;
  const RGWBucketInfo& bucket_info;
  const rgw::sal::Attrs& bucket_attrs;
  const req_state *const s;
  size_t size;
  rgw::sal::Object *const object;
  rgw::sal::Object *const src_object; // may differ from object
  rgw::sal::Bucket *const sal_bucket;
  std::string object_name;
  boost::optional<const RGWObjTags&> tagset;
  meta_map_t x_meta_map; // metadata cached by value
  KeyMultiValueMap attribute_tags;
  bool metadata_fetched_from_attributes;
  bool tags_fetched_from_attributes;
  const std::string user_id;
  const std::string user_tenant;
  const std::string req_id;
  optional_yield yield;

  /* ctor for rgw_op callers */
  reservation_t(const DoutPrefixProvider* _dpp,
		rgw::sal::RadosStore* _store,
		const req_state* _s,
		rgw::sal::Object* _object,
		rgw::sal::Object* _src_object,
		const std::string* _object_name,
		optional_yield y);

  /* ctor for non-request caller (e.g., lifecycle) */
  reservation_t(const DoutPrefixProvider* _dpp,
		rgw::sal::RadosStore* _store,
		rgw::sal::Object* _object,
		rgw::sal::Object* _src_object,
		rgw::sal::Bucket* _bucket,
		const std::string& _user_id,
		const std::string& _user_tenant,
		const std::string& _req_id,
		optional_yield y);

  // Native non-request callers retain their service identity. Bucket facts are
  // borrowed; object metadata, tags, name and identity are captured by value.
  reservation_t(const DoutPrefixProvider& dpp,
                RGWRados& rados,
                const RGWBucketInfo& bucket_info,
                const sal::Attrs& bucket_attrs,
                const rgw_obj_key& object,
                const sal::Attrs& object_attrs,
                std::string_view user_id, std::string_view user_tenant,
                std::string_view req_id, optional_yield y);

  // Native RADOS request state:
  reservation_t(const DoutPrefixProvider& dpp,
                RGWRados& rados,
                const req_state& s,
                const RGWBucketInfo& bucket_info,
                const rgw::sal::Attrs& bucket_attrs,
                const rgw_obj_key& object,
                const rgw::sal::Attrs& object_attrs,
                optional_yield y);

  reservation_t(const DoutPrefixProvider& dpp,
                RGWRados& rados,
                const req_state& s,
                const RGWBucketInfo& bucket_info,
                const rgw::sal::Attrs& bucket_attrs,
                const rgw_obj_key& object,
                const rgw::sal::Attrs& object_attrs,
                const RGWObjTags& object_tags,
                optional_yield y);

  // dtor doing resource leak guarding
  // aborting the reservation if not already committed or aborted
  ~reservation_t();
};



// the gateway holding a queue shard's lock
struct rgw_topic_shard_lock {
  std::string owner;      // the daemon name kept in the lock. empty if the
                          // lock is held by a gateway old enough not to store
                          // it, which can happen while an upgrade is ongoing
  std::string owner_addr;
  utime_t expiration;
};

// ownership of a single queue shard, taken from the shard's lock
struct rgw_topic_shard_owner {
  std::string shard_name;
  std::optional<rgw_topic_shard_lock> lock; // unset if no gateway owns it
};

struct rgw_topic_stats {
  std::size_t queue_reservations; // number of reservations
  uint64_t queue_size;            // in bytes
  uint32_t queue_entries;         // number of entries
  std::vector<rgw_topic_shard_owner> shard_owners;

  void dump(Formatter *f) const;
};

// A delivery can be persisted and replayed without consulting mutable bucket/topic state.
struct prepared_event final {
  std::string queue;
  event_entry_t entry;

  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(queue, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(queue, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(prepared_event)

// Freeze matching native events before the storage publication they describe.
auto prepare_events(reservation_t& reservation, std::span<const EventType> event_types,
                     uint64_t size, const ceph::real_time& mtime,
                     const std::string& etag, const std::string& version)
  -> std::expected<std::vector<prepared_event>, int>;

// Success means persistent queue commit ACK, or synchronous endpoint ACK.
// An error may follow a committed delivery; replay retains the original event ID.
int publish_commit(RGWRados& rados, const prepared_event& event,
                    const DoutPrefixProvider& dpp, optional_yield y);

// create a reservation on the 2-phase-commit queue
int publish_reserve(const DoutPrefixProvider *dpp,
                    std::span<const EventType> event_types,
                    reservation_t& reservation,
                    const RGWObjTags *req_tags);

void capture_object_attributes(
  reservation_t& reservation,
  const rgw::sal::Attrs& object_attrs);

// commit the reservation to the queue
int publish_commit(rgw::sal::Object* obj,
        uint64_t size,
        const ceph::real_time& mtime, 
        const std::string& etag, 
        const std::string& version,
        reservation_t& reservation,
        const DoutPrefixProvider *dpp);

// cancel the reservation
int publish_abort(reservation_t& reservation);

int get_persistent_queue_stats(const DoutPrefixProvider *dpp, librados::IoCtx &rados_ioctx,
                               ShardNamesView shards, rgw_topic_stats &stats, optional_yield y);

}
