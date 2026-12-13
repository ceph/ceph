// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <list>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <boost/container/flat_map.hpp>
#include "common/ceph_time.h"
#include "common/Formatter.h"

#include <fmt/format.h>

#include "rgw/rgw_basic_types.h"
#include "rgw/rgw_multipart_types.h"

#include "include/rados/cls_traits.hpp"

#include "cls_rgw_const.h"

#define CEPH_RGW_REMOVE 'r' // value 114
#define CEPH_RGW_UPDATE 'u' // value 117
#define CEPH_RGW_DIR_SUGGEST_LOG_OP  0x80
#define CEPH_RGW_DIR_SUGGEST_OP_MASK 0x7f

#define CLS_RGW_ERR_BUSY_RESHARDING 2300 // also in rgw_common.h, don't change!

constexpr uint64_t CEPH_RGW_DEFAULT_TAG_TIMEOUT = 120; // in seconds

class JSONObj;

using ceph::operator <<;

struct rgw_zone_set_entry {
  std::string zone;
  std::optional<std::string> location_key;

  bool operator<(const rgw_zone_set_entry& e) const {
    if (zone < e.zone) {
      return true;
    }
    if (zone > e.zone) {
      return false;
    }
    return (location_key < e.location_key);
  }

  bool operator==(const rgw_zone_set_entry& e) const {
    return zone == e.zone && location_key == e.location_key;
  }

  rgw_zone_set_entry() {}
  rgw_zone_set_entry(const std::string& _zone,
                     std::optional<std::string> _location_key) : zone(_zone),
                                                                location_key(_location_key) {}
  rgw_zone_set_entry(const std::string& s) {
    from_str(s);
  }

  void from_str(const std::string& s);
  std::string to_str() const;

  void encode(ceph::buffer::list &bl) const;
  void decode(ceph::buffer::list::const_iterator &bl);

  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_zone_set_entry)

struct rgw_zone_set {
  std::set<rgw_zone_set_entry> entries;

  void encode(ceph::buffer::list &bl) const {
    /* no ENCODE_START, ENCODE_END for backward compatibility */
    ceph::encode(entries, bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    /* no DECODE_START, DECODE_END for backward compatibility */
    ceph::decode(entries, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_zone_set> generate_test_instances();
  void insert(const std::string& zone, std::optional<std::string> location_key);
  bool exists(const std::string& zone, std::optional<std::string> location_key) const;
};
WRITE_CLASS_ENCODER(rgw_zone_set)

/* backward compatibility, rgw_zone_set needs to encode/decode the same as std::set */
void encode_json(const char *name, const rgw_zone_set& zs, ceph::Formatter *f);
void decode_json_obj(rgw_zone_set& zs, JSONObj *obj);


enum RGWPendingState {
  CLS_RGW_STATE_PENDING_MODIFY = 0,
  CLS_RGW_STATE_COMPLETE       = 1,
  CLS_RGW_STATE_UNKNOWN        = 2,
};

enum RGWModifyOp {
  CLS_RGW_OP_ADD     = 0,
  CLS_RGW_OP_DEL     = 1,
  CLS_RGW_OP_CANCEL  = 2,
  CLS_RGW_OP_UNKNOWN = 3,
  CLS_RGW_OP_LINK_OLH        = 4,
  CLS_RGW_OP_LINK_OLH_DM     = 5, /* creation of delete marker */
  CLS_RGW_OP_UNLINK_INSTANCE = 6,
  CLS_RGW_OP_SYNCSTOP        = 7,
  CLS_RGW_OP_RESYNC          = 8,
  CLS_RGW_OP_OBSERVE         = 9,
  CLS_RGW_OP_CREATE          = 10,
  CLS_RGW_OP_CANCEL_CREATE   = 11,
  // RETIRE submits an existing nonzero, tagged native class-version predicate.
  CLS_RGW_OP_RETIRE          = 12,
  CLS_RGW_OP_CANCEL_RETIRE   = 13,
  // Internal issuer: the observer advanced the source class version after preparation.
  CLS_RGW_OP_PUBLISH_FENCED  = 14,
  // INITIALIZE never creates: it asserts an existing reservation's native version.
  CLS_RGW_OP_INITIALIZE      = 15,
  CLS_RGW_OP_CANCEL_INITIALIZE = 16
};

constexpr bool is_multipart_creation(const int operation)
{
  return CLS_RGW_OP_CREATE == operation || CLS_RGW_OP_INITIALIZE == operation;
}

// These source mutations require the captured native class version and cannot recreate metadata.
constexpr bool is_multipart_versioned_source(const int operation)
{
  return CLS_RGW_OP_INITIALIZE == operation || CLS_RGW_OP_RETIRE == operation;
}

constexpr RGWModifyOp complete_modify_op(const RGWModifyOp operation)
{
  switch (operation) {
    default: return operation;
    case CLS_RGW_OP_CREATE:
    case CLS_RGW_OP_INITIALIZE:
    case CLS_RGW_OP_PUBLISH_FENCED: return CLS_RGW_OP_ADD;
    case CLS_RGW_OP_RETIRE: return CLS_RGW_OP_DEL;
    case CLS_RGW_OP_OBSERVE:
    case CLS_RGW_OP_CANCEL_CREATE:
    case CLS_RGW_OP_CANCEL_INITIALIZE:
    case CLS_RGW_OP_CANCEL_RETIRE: return CLS_RGW_OP_CANCEL;
  }
}

std::string_view to_string(RGWModifyOp op);
RGWModifyOp parse_modify_op(std::string_view name);

inline std::ostream& operator<<(std::ostream& out, RGWModifyOp op) {
  return out << to_string(op);
}

enum RGWBILogFlags {
  RGW_BILOG_FLAG_VERSIONED_OP = 0x1,
  RGW_BILOG_NULL_VERSION = 0X2,
};

enum RGWCheckMTimeType {
  CLS_RGW_CHECK_TIME_MTIME_EQ = 0,
  CLS_RGW_CHECK_TIME_MTIME_LT = 1,
  CLS_RGW_CHECK_TIME_MTIME_LE = 2,
  CLS_RGW_CHECK_TIME_MTIME_GT = 3,
  CLS_RGW_CHECK_TIME_MTIME_GE = 4,
};

#define ROUND_BLOCK_SIZE 4096

inline uint64_t cls_rgw_get_rounded_size(uint64_t size) {
  return (size + ROUND_BLOCK_SIZE - 1) & ~(ROUND_BLOCK_SIZE - 1);
}

/*
 * This takes a std::string that either wholly contains a delimiter or is a
 * path that ends with a delimiter and appends a new character to the
 * end such that when a we request bucket-index entries *after* this,
 * we'll get the next object after the "subdirectory". This works
 * because we append a '\xFF' character, and no valid UTF-8 character
 * can contain that byte, so no valid entries can be skipped.
 */
inline std::string cls_rgw_after_delim(const std::string& path) {
  // assert: ! path.empty()
  return path + '\xFF';
}

struct rgw_bucket_pending_info {
  RGWPendingState state;
  ceph::real_time timestamp;
  uint8_t op;

  rgw_bucket_pending_info() : state(CLS_RGW_STATE_PENDING_MODIFY), op(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 2, bl);
    uint8_t s = (uint8_t)state;
    encode(s, bl);
    encode(timestamp, bl);
    encode(op, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    uint8_t s;
    decode(s, bl);
    state = (RGWPendingState)s;
    decode(timestamp, bl);
    decode(op, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_pending_info> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_pending_info)


// categories of objects stored in a bucket index (b-i) and used to
// differentiate their associated statistics (bucket stats, and in
// some cases user stats)
enum class RGWObjCategory : uint8_t {
  None      = 0,  // b-i entries for delete markers; also used in
                  // testing and for default values in default
                  // constructors

  Main      = 1,  // b-i entries for standard objs

  Shadow    = 2,  // unused, reserved for backward compatibility

  MultiMeta = 3,  // b-i entries for multipart upload metadata objs

  CloudTiered = 4, // b-i entries which are tiered to external cloud

  MultiPart = 5,   // b-i entries for multipart upload part head objs
};

std::string_view to_string(RGWObjCategory c);

inline std::ostream& operator<<(std::ostream& out, RGWObjCategory c) {
  return out << to_string(c);
}

struct rgw_bucket_dir_entry_meta {
  RGWObjCategory category = RGWObjCategory::None;
  uint64_t size = 0;
  ceph::real_time mtime;
  std::string etag;
  std::string owner;
  std::string owner_display_name;
  std::string content_type;
  uint64_t accounted_size = 0;
  std::string user_data;
  std::string storage_class;
  bool appendable = false;
  uint8_t restore_status = 0; // maps to RGWRestoreStatus enum
  ceph::real_time restore_expiry_date; // zero when N/A

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(8, 3, bl);
    encode(category, bl);
    encode(size, bl);
    encode(mtime, bl);
    encode(etag, bl);
    encode(owner, bl);
    encode(owner_display_name, bl);
    encode(content_type, bl);
    encode(accounted_size, bl);
    encode(user_data, bl);
    encode(storage_class, bl);
    encode(appendable, bl);
    encode(restore_status, bl);
    encode(restore_expiry_date, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(8, 3, 3, bl);
    decode(category, bl);
    decode(size, bl);
    decode(mtime, bl);
    decode(etag, bl);
    decode(owner, bl);
    decode(owner_display_name, bl);
    if (struct_v >= 2)
      decode(content_type, bl);
    if (struct_v >= 4)
      decode(accounted_size, bl);
    else
      accounted_size = size;
    if (struct_v >= 5)
      decode(user_data, bl);
    if (struct_v >= 6)
      decode(storage_class, bl);
    if (struct_v >= 7)
      decode(appendable, bl);
    if (struct_v >= 8) {
      decode(restore_status, bl);
      decode(restore_expiry_date, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_dir_entry_meta> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir_entry_meta)

template<class T>
void encode_packed_val(T val, ceph::buffer::list& bl)
{
  using ceph::encode;
  if ((uint64_t)val < 0x80) {
    encode((uint8_t)val, bl);
  } else {
    unsigned char c = 0x80;

    if ((uint64_t)val < 0x100) {
      c |= 1;
      encode(c, bl);
      encode((uint8_t)val, bl);
    } else if ((uint64_t)val <= 0x10000) {
      c |= 2;
      encode(c, bl);
      encode((uint16_t)val, bl);
    } else if ((uint64_t)val <= 0x1000000) {
      c |= 4;
      encode(c, bl);
      encode((uint32_t)val, bl);
    } else {
      c |= 8;
      encode(c, bl);
      encode((uint64_t)val, bl);
    }
  }
}

template<class T>
void decode_packed_val(T& val, ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  unsigned char c;
  decode(c, bl);
  if (c < 0x80) {
    val = c;
    return;
  }

  c &= ~0x80;

  switch (c) {
    case 1:
      {
        uint8_t v;
        decode(v, bl);
        val = v;
      }
      break;
    case 2:
      {
        uint16_t v;
        decode(v, bl);
        val = v;
      }
      break;
    case 4:
      {
        uint32_t v;
        decode(v, bl);
        val = v;
      }
      break;
    case 8:
      {
        uint64_t v;
        decode(v, bl);
        val = v;
      }
      break;
    default:
      throw ceph::buffer::malformed_input();
  }
}

struct rgw_bucket_entry_ver {
  int64_t pool;
  uint64_t epoch;

  rgw_bucket_entry_ver() : pool(-1), epoch(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode_packed_val(pool, bl);
    encode_packed_val(epoch, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode_packed_val(pool, bl);
    decode_packed_val(epoch, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_entry_ver> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_entry_ver)

typedef rgw_obj_index_key cls_rgw_obj_key;

inline std::ostream& operator<<(std::ostream& out, const cls_rgw_obj_key& o) {
  out << o.name;
  if (!o.instance.empty()) {
    out << '[' << o.instance << ']';
  }
  return out;
}

struct rgw_bucket_dir_entry {
  /* a versioned object instance */
  static constexpr uint16_t FLAG_VER =                0x1;
  /* the last object instance of a versioned object */
  static constexpr uint16_t FLAG_CURRENT =            0x2;
  /* delete marker */
  static constexpr uint16_t FLAG_DELETE_MARKER =      0x4;
  /* object is versioned, a placeholder for the plain entry */
  static constexpr uint16_t FLAG_VER_MARKER =         0x8;
  /* object is a proxy; it is not listed in the bucket index but is a
   * prefix ending with a delimiter, perhaps common to multiple
   * entries; it is only useful when a delimiter is used and
   * represents a "subdirectory" (again, ending in a delimiter) that
   * may contain one or more actual entries/objects */
  static constexpr uint16_t FLAG_COMMON_PREFIX =   0x8000;

  cls_rgw_obj_key key;
  rgw_bucket_entry_ver ver;
  std::string locator;
  bool exists;
  rgw_bucket_dir_entry_meta meta;
  std::multimap<std::string, rgw_bucket_pending_info> pending_map;
  uint64_t index_ver;
  std::string tag;
  uint16_t flags;
  uint64_t versioned_epoch;
  std::optional<::rgw::multipart::listing_descriptor> multipart;
  // Unknown differs from the known default RADOS namespace.
  std::optional<std::string> multipart_source_namespace;

  rgw_bucket_dir_entry() :
    exists(false), index_ver(0), flags(0), versioned_epoch(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(multipart_source_namespace ? 10 : multipart ? 9 : 8,
                 multipart_source_namespace ? 10 : 3, bl);
    encode(key.name, bl);
    encode(ver.epoch, bl);
    encode(exists, bl);
    encode(meta, bl);
    encode(pending_map, bl);
    encode(locator, bl);
    encode(ver, bl);
    encode_packed_val(index_ver, bl);
    encode(tag, bl);
    encode(key.instance, bl);
    encode(flags, bl);
    encode(versioned_epoch, bl);
    if (multipart || multipart_source_namespace) {
      encode(multipart, bl);
    }
    if (multipart_source_namespace) {
      encode(multipart_source_namespace, bl);
    }
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(10, 3, 3, bl);
    decode(key.name, bl);
    decode(ver.epoch, bl);
    decode(exists, bl);
    decode(meta, bl);
    decode(pending_map, bl);
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    if (struct_v >= 4) {
      decode(ver, bl);
    } else {
      ver.pool = -1;
    }
    if (struct_v >= 5) {
      decode_packed_val(index_ver, bl);
      decode(tag, bl);
    }
    if (struct_v >= 6) {
      decode(key.instance, bl);
    }
    if (struct_v >= 7) {
      decode(flags, bl);
    }
    if (struct_v >= 8) {
      decode(versioned_epoch, bl);
    }
    multipart.reset();
    if (struct_v >= 9) {
      decode(multipart, bl);
    }
    multipart_source_namespace.reset();
    if (struct_v >= 10) {
      decode(multipart_source_namespace, bl);
    }
    DECODE_FINISH(bl);
  }

  bool is_current() const {
    int test_flags =
      rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT;
    return (flags & rgw_bucket_dir_entry::FLAG_VER) == 0 ||
           (flags & test_flags) == test_flags;
  }
  bool is_delete_marker() const {
    return (flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) != 0;
  }
  bool is_visible() const {
    return is_current() && !is_delete_marker();
  }
  bool is_valid() const {
    // Only excludes version-marker placeholders from listings; this does not
    // validate the entry's key, metadata, or consistency with stored object state.
    return (flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) == 0;
  }
  bool is_common_prefix() const {
    return flags & rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
  }

  ceph::real_time multipart_initiated() const {
    return multipart ? multipart->creation.initiated : meta.mtime;
  }

  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_dir_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir_entry)

enum struct BIIndexType : uint8_t {
  Invalid            = 0,
  Plain              = 1,
  Instance           = 2,
  OLH                = 3,
  ReshardDeleted     = 4,
  SaladOutboxEvent   = 5,
  SaladOutboxReceipt = 6,
  SaladOutboxStage   = 7,
  SaladSourceWork    = 8,
  SaladSourceOpen    = 9,
  SaladSourceState   = 10,
  SaladRetention     = 11,
  SaladCatalogGeneration = 12,
  MultipartOrder     = 13
};

// The absence of an active generation fences this bucket-index shard:
struct rgw_cls_salad_catalog_generation final {
  static constexpr uint16_t schema = 1;

  uint16_t schema_version = schema;
  std::optional<uint64_t> active_generation;

  bool operator==(const rgw_cls_salad_catalog_generation&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(active_generation, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(active_generation, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_catalog_generation)

struct rgw_cls_salad_catalog_preparation final {
  static constexpr uint16_t schema = 2;
  static constexpr std::size_t maximum_source_revision_bytes = 1'024;

  uint16_t schema_version = schema;
  uint64_t transition = 0;
  uint64_t generation = 0;
  std::string source_revision;
  bool current_head = false;

  bool operator==(const rgw_cls_salad_catalog_preparation&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(transition, bl);
    ceph::encode(generation, bl);
    ceph::encode(source_revision, bl);
    ceph::encode(current_head, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(transition, bl);
    ceph::decode(generation, bl);
    ceph::decode(source_revision, bl);

    current_head = false;

    if (2 <= struct_v) {
      ceph::decode(current_head, bl);
    }

    if (1 == schema_version) {
      schema_version = schema;
      current_head = false;
    }

    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_catalog_preparation)

enum struct rgw_cls_salad_source_work_kind : uint8_t {
  write,
  remove,
  link,
  unlink,
  repair
};

enum struct rgw_cls_salad_source_work_state : uint8_t {
  open,
  awaiting_join,
  published,
  no_op,
  invalidated
};

struct rgw_cls_salad_source_identity final {
  static constexpr uint16_t schema = 1;
  static constexpr std::size_t maximum_token_bytes = 256;
  static constexpr std::size_t maximum_identity_bytes = 256;
  static constexpr std::size_t maximum_object_bytes = 1'024;
  static constexpr std::size_t maximum_locator_bytes = 1'024;

  uint16_t schema_version = schema;

  // This durable idempotency key must name only one logical operation:
  std::string token;
  std::string tenant;
  std::string bucket_name;
  std::string bucket_instance;
  std::string object_name;
  std::string object_namespace;
  std::string object_instance;
  std::string locator;
  rgw_cls_salad_source_work_kind kind =
    rgw_cls_salad_source_work_kind::write;

  bool operator==(const rgw_cls_salad_source_identity&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(token, bl);
    ceph::encode(tenant, bl);
    ceph::encode(bucket_name, bl);
    ceph::encode(bucket_instance, bl);
    ceph::encode(object_name, bl);
    ceph::encode(object_namespace, bl);
    ceph::encode(object_instance, bl);
    ceph::encode(locator, bl);
    ceph::encode(static_cast<uint8_t>(kind), bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(token, bl);
    ceph::decode(tenant, bl);
    ceph::decode(bucket_name, bl);
    ceph::decode(bucket_instance, bl);
    ceph::decode(object_name, bl);
    ceph::decode(object_namespace, bl);
    ceph::decode(object_instance, bl);
    ceph::decode(locator, bl);
    uint8_t value;
    ceph::decode(value, bl);
    kind = static_cast<rgw_cls_salad_source_work_kind>(value);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_identity)

struct rgw_cls_salad_source_partition final {
  static constexpr uint16_t schema = 2;
  static constexpr std::size_t maximum_epoch_bytes = 256;

  uint16_t schema_version = schema;
  uint64_t work_high_water = 0;
  uint64_t event_high_water = 0;

  // The generation never resets. A reason marks the current generation as
  // invalid; the bound source epoch records the generation it has absorbed:
  uint64_t invalidation_generation = 0;
  std::string invalidation_reason;
  uint64_t source_invalidation_generation = 0;
  std::string source_epoch;

  bool operator==(const rgw_cls_salad_source_partition&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(work_high_water, bl);
    ceph::encode(event_high_water, bl);
    ceph::encode(invalidation_generation, bl);
    ceph::encode(invalidation_reason, bl);
    ceph::encode(source_invalidation_generation, bl);
    ceph::encode(source_epoch, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(work_high_water, bl);
    ceph::decode(event_high_water, bl);
    ceph::decode(invalidation_generation, bl);
    ceph::decode(invalidation_reason, bl);
    if (2 <= struct_v) {
      ceph::decode(source_invalidation_generation, bl);
      ceph::decode(source_epoch, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_partition)

enum struct rgw_cls_salad_retention_state : uint8_t {
  active,
  released
};

struct rgw_cls_salad_retention final {
  static constexpr uint16_t schema = 1;
  static constexpr std::size_t maximum_capture_bytes = 800;

  uint16_t schema_version = schema;
  std::string capture;
  uint64_t event_lower = 0;
  rgw_cls_salad_retention_state state =
    rgw_cls_salad_retention_state::active;

  bool operator==(const rgw_cls_salad_retention&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(capture, bl);
    ceph::encode(event_lower, bl);
    ceph::encode(static_cast<uint8_t>(state), bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(capture, bl);
    ceph::decode(event_lower, bl);
    uint8_t value;
    ceph::decode(value, bl);
    state = static_cast<rgw_cls_salad_retention_state>(value);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_retention)

struct rgw_cls_salad_retention_advance_op final {
  static constexpr uint16_t schema = 1;

  uint16_t schema_version = schema;
  std::string capture;
  uint64_t event_lower = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(capture, bl);
    ceph::encode(event_lower, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(capture, bl);
    ceph::decode(event_lower, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_retention_advance_op)

struct rgw_cls_salad_source_work final {
  static constexpr uint16_t schema = 1;
  static constexpr uint32_t maximum_page_records = 128;
  static constexpr uint32_t maximum_repair_attempts = 64;
  static constexpr std::size_t maximum_page_bytes = 1'048'576;
  static constexpr std::size_t maximum_invalidation_bytes = 1'024;

  uint16_t schema_version = schema;
  uint64_t position = 0;
  rgw_cls_salad_source_identity identity;
  rgw_cls_salad_source_work_state state =
    rgw_cls_salad_source_work_state::open;

  // This counts retry deferrals already persisted, not the final attempt:
  uint32_t attempts = 0;

  // A zero value is ready now; other values are Unix-epoch nanoseconds:
  uint64_t retry_after = 0;
  uint64_t event_position = 0;
  uint64_t invalidation_generation = 0;
  std::string invalidation_reason;

  // Retain the native OLH result independently of event collection:
  std::optional<uint64_t> olh_epoch;

  bool operator==(const rgw_cls_salad_source_work&) const = default;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(olh_epoch ? 3 : 2, 1, bl);
    ceph::encode(schema_version, bl);
    ceph::encode(position, bl);
    identity.encode(bl);
    ceph::encode(static_cast<uint8_t>(state), bl);
    ceph::encode(attempts, bl);
    ceph::encode(retry_after, bl);
    ceph::encode(event_position, bl);
    ceph::encode(invalidation_generation, bl);
    ceph::encode(invalidation_reason, bl);
    if (olh_epoch) {
      ceph::encode(*olh_epoch, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    ceph::decode(schema_version, bl);
    ceph::decode(position, bl);
    identity.decode(bl);
    uint8_t value;
    ceph::decode(value, bl);
    state = static_cast<rgw_cls_salad_source_work_state>(value);
    ceph::decode(attempts, bl);
    ceph::decode(retry_after, bl);
    ceph::decode(event_position, bl);
    if (2 <= struct_v) {
      ceph::decode(invalidation_generation, bl);
    }
    ceph::decode(invalidation_reason, bl);
    olh_epoch.reset();
    if (3 <= struct_v) {
      ceph::decode(olh_epoch.emplace(), bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_work)

enum struct rgw_cls_salad_current_action : uint8_t {
  unchanged,
  set,
  clear
};

enum struct rgw_cls_salad_source_exact_action : uint8_t {
  upsert,
  remove
};

struct rgw_cls_salad_source_exact_change final {
  cls_rgw_obj_key key;
  rgw_bucket_entry_ver head_version;
  std::string locator;
  bool exists = false;
  rgw_bucket_dir_entry_meta meta;
  uint16_t flags = 0;
  uint64_t versioned_epoch = 0;
  rgw_cls_salad_source_exact_action action =
    rgw_cls_salad_source_exact_action::upsert;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    key.encode(bl);
    head_version.encode(bl);
    ceph::encode(locator, bl);
    ceph::encode(exists, bl);
    meta.encode(bl);
    ceph::encode(flags, bl);
    ceph::encode(versioned_epoch, bl);
    ceph::encode(static_cast<uint8_t>(action), bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    key.decode(bl);
    head_version.decode(bl);
    ceph::decode(locator, bl);
    ceph::decode(exists, bl);
    meta.decode(bl);
    ceph::decode(flags, bl);
    ceph::decode(versioned_epoch, bl);
    uint8_t value;
    ceph::decode(value, bl);
    action = static_cast<rgw_cls_salad_source_exact_action>(value);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_exact_change)

struct rgw_cls_salad_outbox_entry final {
  static constexpr uint16_t schema = 1;
  static constexpr std::size_t maximum_token_bytes =
    rgw_cls_salad_source_identity::maximum_token_bytes;
  static constexpr std::size_t maximum_mutation_bytes = 6'500'000;
  static constexpr std::size_t maximum_page_bytes = 7'000'000;
  static constexpr uint32_t maximum_page_records = 1'000;
  static constexpr std::size_t maximum_cursor_bytes = 4'096;
  static constexpr std::size_t maximum_exact_changes = 4;

  uint16_t schema_version = schema;
  rgw_cls_salad_source_identity source;
  ceph::buffer::list mutations;
  std::vector<rgw_cls_salad_source_exact_change> exact_changes;
  rgw_cls_salad_current_action current_action =
    rgw_cls_salad_current_action::unchanged;
  std::string current_instance;
  bool current_delete_marker = false;
  uint64_t current_epoch = 0;
  bool resolve_exact_epoch = false;
  uint64_t exact_epoch = 0;
  bool apply_mutations = true;
  bool defer_until_link = false;
  std::string invalidation_reason;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    ceph::encode(schema_version, bl);
    source.encode(bl);
    ceph::encode(mutations, bl);
    ceph::encode(static_cast<uint8_t>(current_action), bl);
    ceph::encode(current_instance, bl);
    ceph::encode(current_delete_marker, bl);
    ceph::encode(current_epoch, bl);
    ceph::encode(resolve_exact_epoch, bl);
    ceph::encode(exact_epoch, bl);
    ceph::encode(apply_mutations, bl);
    ceph::encode(defer_until_link, bl);
    ceph::encode(exact_changes, bl);
    ceph::encode(invalidation_reason, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    ceph::decode(schema_version, bl);
    if (3 <= struct_v) {
      source.decode(bl);
    }
    if (struct_v < 3) {
      ceph::decode(source.token, bl);
      ceph::decode(source.tenant, bl);
      ceph::decode(source.bucket_name, bl);
      ceph::decode(source.bucket_instance, bl);
      ceph::decode(source.object_name, bl);
      ceph::decode(source.object_namespace, bl);
    }
    ceph::decode(mutations, bl);
    uint8_t action;
    ceph::decode(action, bl);
    current_action = static_cast<rgw_cls_salad_current_action>(action);
    ceph::decode(current_instance, bl);
    ceph::decode(current_delete_marker, bl);
    ceph::decode(current_epoch, bl);
    ceph::decode(resolve_exact_epoch, bl);
    ceph::decode(exact_epoch, bl);
    ceph::decode(apply_mutations, bl);
    if (2 <= struct_v) {
      ceph::decode(defer_until_link, bl);
    } else {
      defer_until_link = false;
    }
    exact_changes.clear();
    invalidation_reason.clear();
    if (3 <= struct_v) {
      ceph::decode(exact_changes, bl);
      ceph::decode(invalidation_reason, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_outbox_entry)

struct rgw_cls_salad_outbox_record final {
  std::string marker;
  rgw_cls_salad_outbox_entry event;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(marker, bl);
    event.encode(bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(marker, bl);
    event.decode(bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_outbox_record)

struct rgw_bucket_category_stats;

struct rgw_cls_bi_entry {
  BIIndexType type = BIIndexType::Invalid;
  std::string idx;
  ceph::buffer::list data;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(type, bl);
    encode(idx, bl);
    encode(data, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    uint8_t c;
    decode(c, bl);
    type = (BIIndexType)c;
    decode(idx, bl);
    decode(data, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj, cls_rgw_obj_key *effective_key = NULL);
  static std::list<rgw_cls_bi_entry> generate_test_instances();
  bool get_info(cls_rgw_obj_key *key, RGWObjCategory *category,
		rgw_bucket_category_stats *accounted_stats) const;
};
WRITE_CLASS_ENCODER(rgw_cls_bi_entry)

enum OLHLogOp {
  CLS_RGW_OLH_OP_UNKNOWN         = 0,
  // link OLH entry to a specific object version
  CLS_RGW_OLH_OP_LINK_OLH        = 1,
  // deletes OLH object from the data pool and removes OLH entry from the bucket index
  CLS_RGW_OLH_OP_UNLINK_OLH      = 2, /* object does not exist */
  // remove a specific instance of an object, such as <obj_name>.<obj_version>
  CLS_RGW_OLH_OP_REMOVE_INSTANCE = 3,
  // a stale op to be used to cleanup olh.pending attribute of the olh object
  CLS_RGW_OLH_OP_STALE           = 4,
};

struct rgw_bucket_olh_log_entry {
  uint64_t epoch;
  OLHLogOp op;
  // Once the OLH Log Entries are processed for a given epoch (by apply_olh_log()) the corresponding olh.pending.*
  // xattrs are removed from the corresponding OLH object (in the data pool). The pending xattrs to be removed
  // are those that match op_tag.
  std::string op_tag;
  cls_rgw_obj_key key;
  bool delete_marker;

  rgw_bucket_olh_log_entry() : epoch(0), op(CLS_RGW_OLH_OP_UNKNOWN), delete_marker(false) {}


  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(epoch, bl);
    encode((__u8)op, bl);
    encode(op_tag, bl);
    encode(key, bl);
    encode(delete_marker, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(epoch, bl);
    uint8_t c;
    decode(c, bl);
    op = (OLHLogOp)c;
    decode(op_tag, bl);
    decode(key, bl);
    decode(delete_marker, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_bucket_olh_log_entry> generate_test_instances();
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_olh_log_entry)

struct rgw_bucket_olh_entry {
  cls_rgw_obj_key key;
  bool delete_marker;
  // the epoch represents the latest modification timestamp for the S3 object identified by the key;
  uint64_t epoch;
  // epoch -> op list mapping: stores pending modifications to the S3 object identified by the key;
  // this is basically a per-S3-object WAL whose main purpose is crash safety and idempotency; operations
  // PUT/DELETE that modify S3 object history write to this log first; it is being
  // replayed by the apply_olh_log() on the same zone;
  // usually there's only 1 op per epoch key but more than 1 op would be associated with an epoch in case
  // of versioned DELETE for the current instance: [remove instance, link]
  std::map<uint64_t, std::vector<struct rgw_bucket_olh_log_entry> > pending_log;
  // unique tag for this entry; it remains the same until the entry is deleted (like when versioning
  // is suspended) and then re-created (by re-enabling versioning);
  std::string tag;
  bool exists;
  bool pending_removal;

  rgw_bucket_olh_entry() : delete_marker(false), epoch(0), exists(false), pending_removal(false) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(delete_marker, bl);
    encode(epoch, bl);
    encode(pending_log, bl);
    encode(tag, bl);
    encode(exists, bl);
    encode(pending_removal, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(delete_marker, bl);
    decode(epoch, bl);
    decode(pending_log, bl);
    decode(tag, bl);
    decode(exists, bl);
    decode(pending_removal, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_olh_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_olh_entry)

struct rgw_bucket_deleted_entry {
  cls_rgw_obj_key key;
  rgw_bucket_deleted_entry() {}
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_deleted_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_deleted_entry)

struct rgw_bi_log_entry {
  std::string id;
  std::string object;
  std::string instance;
  ceph::real_time timestamp;
  rgw_bucket_entry_ver ver;
  RGWModifyOp op;
  RGWPendingState state;
  uint64_t index_ver;
  std::string tag;
  uint16_t bilog_flags;
  std::string owner; /* only being set if it's a delete marker */
  std::string owner_display_name; /* only being set if it's a delete marker */
  rgw_zone_set zones_trace;

  rgw_bi_log_entry() : op(CLS_RGW_OP_UNKNOWN), state(CLS_RGW_STATE_PENDING_MODIFY), index_ver(0), bilog_flags(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(4, 1, bl);
    encode(id, bl);
    encode(object, bl);
    encode(timestamp, bl);
    encode(ver, bl);
    encode(tag, bl);
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    c = (uint8_t)state;
    encode(c, bl);
    encode_packed_val(index_ver, bl);
    encode(instance, bl);
    encode(bilog_flags, bl);
    encode(owner, bl);
    encode(owner_display_name, bl);
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(4, bl);
    decode(id, bl);
    decode(object, bl);
    decode(timestamp, bl);
    decode(ver, bl);
    decode(tag, bl);
    uint8_t c;
    decode(c, bl);
    op = (RGWModifyOp)c;
    decode(c, bl);
    state = (RGWPendingState)c;
    decode_packed_val(index_ver, bl);
    if (struct_v >= 2) {
      decode(instance, bl);
      decode(bilog_flags, bl);
    }
    if (struct_v >= 3) {
      decode(owner, bl);
      decode(owner_display_name, bl);
    }
    if (struct_v >= 4) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<rgw_bi_log_entry> generate_test_instances();

  bool is_versioned() {
    return ((bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP) != 0);
  }

  bool is_null_verid() {
    return ((bilog_flags & RGW_BILOG_NULL_VERSION) != 0);
  }

};
WRITE_CLASS_ENCODER(rgw_bi_log_entry)

struct rgw_bucket_category_stats {
  uint64_t total_size;
  uint64_t total_size_rounded;
  uint64_t num_entries;
  uint64_t actual_size{0}; //< account for compression, encryption

  rgw_bucket_category_stats() : total_size(0), total_size_rounded(0), num_entries(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(3, 2, bl);
    encode(total_size, bl);
    encode(total_size_rounded, bl);
    encode(num_entries, bl);
    encode(actual_size, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
    decode(total_size, bl);
    decode(total_size_rounded, bl);
    decode(num_entries, bl);
    if (struct_v >= 3) {
      decode(actual_size, bl);
    } else {
      actual_size = total_size;
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_category_stats> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_category_stats)

inline bool operator==(const rgw_bucket_category_stats& lhs,
                       const rgw_bucket_category_stats& rhs) {
  return lhs.total_size == rhs.total_size
      && lhs.total_size_rounded == rhs.total_size_rounded
      && lhs.num_entries == rhs.num_entries
      && lhs.actual_size == rhs.actual_size;
}
inline bool operator!=(const rgw_bucket_category_stats& lhs,
                       const rgw_bucket_category_stats& rhs) {
  return !(lhs == rhs);
}

enum class cls_rgw_reshard_status : uint8_t {
  NOT_RESHARDING  = 0,
  IN_PROGRESS     = 1,
  DONE            = 2,
  IN_LOGRECORD    = 3
};
std::ostream& operator<<(std::ostream&, cls_rgw_reshard_status);

inline std::string to_string(const cls_rgw_reshard_status status)
{
  switch (status) {
  case cls_rgw_reshard_status::NOT_RESHARDING:
    return "not-resharding";
  case cls_rgw_reshard_status::IN_LOGRECORD:
    return "in-logrecord";
  case cls_rgw_reshard_status::IN_PROGRESS:
    return "in-progress";
  case cls_rgw_reshard_status::DONE:
    return "done";
  };
  return "Unknown reshard status";
}

struct cls_rgw_bucket_instance_entry {
  using RESHARD_STATUS = cls_rgw_reshard_status;
  
  cls_rgw_reshard_status reshard_status{RESHARD_STATUS::NOT_RESHARDING};

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode((uint8_t)reshard_status, bl);
    { // fields removed in v2 but added back as empty in v3
      std::string bucket_instance_id;
      encode(bucket_instance_id, bl);
      int32_t num_shards{-1};
      encode(num_shards, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    uint8_t s;
    decode(s, bl);
    reshard_status = (cls_rgw_reshard_status)s;
    if (struct_v != 2) { // fields removed from v2, added back in v3
      std::string bucket_instance_id;
      decode(bucket_instance_id, bl);
      int32_t num_shards{-1};
      decode(num_shards, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bucket_instance_entry> generate_test_instances();

  void clear() {
    reshard_status = RESHARD_STATUS::NOT_RESHARDING;
  }

  void set_status(cls_rgw_reshard_status s) {
    reshard_status = s;
  }

  bool resharding() const {
    return reshard_status != RESHARD_STATUS::NOT_RESHARDING;
  }

  bool resharding_in_logrecord() const {
    return reshard_status == RESHARD_STATUS::IN_LOGRECORD;
  }

  bool resharding_in_progress() const {
    return reshard_status == RESHARD_STATUS::IN_PROGRESS;
  }

  friend std::ostream& operator<<(std::ostream& out, const cls_rgw_bucket_instance_entry& v) {
    out << "instance entry reshard status: " << v.reshard_status;
    return out;
  }
};
WRITE_CLASS_ENCODER(cls_rgw_bucket_instance_entry)

using rgw_bucket_dir_stats = std::map<RGWObjCategory, rgw_bucket_category_stats>;

struct rgw_bucket_dir_header {
  rgw_bucket_dir_stats stats;
  uint64_t tag_timeout;
  uint64_t ver;
  uint64_t master_ver;
  std::string max_marker;
  cls_rgw_bucket_instance_entry new_instance;
  bool syncstopped;
  uint32_t reshardlog_entries;
  bool multipart_ordered = false;

  rgw_bucket_dir_header() : tag_timeout(0), ver(0), master_ver(0), syncstopped(false),
                            reshardlog_entries(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(multipart_ordered ? 9 : 8, multipart_ordered ? 9 : 2, bl);
    encode(stats, bl);
    encode(tag_timeout, bl);
    encode(ver, bl);
    encode(master_ver, bl);
    encode(max_marker, bl);
    encode(new_instance, bl);
    encode(syncstopped,bl);
    encode(reshardlog_entries, bl);
    if (multipart_ordered) {
      encode(multipart_ordered, bl);
    }
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(9, 2, 2, bl);
    decode(stats, bl);
    if (struct_v > 2) {
      decode(tag_timeout, bl);
    } else {
      tag_timeout = 0;
    }
    if (struct_v >= 4) {
      decode(ver, bl);
      decode(master_ver, bl);
    } else {
      ver = 0;
    }
    if (struct_v >= 5) {
      decode(max_marker, bl);
    }
    if (struct_v >= 6) {
      decode(new_instance, bl);
    } else {
      new_instance = cls_rgw_bucket_instance_entry();
    }
    if (struct_v >= 7) {
      decode(syncstopped,bl);
    }
    if (struct_v >= 8) {
      decode(reshardlog_entries, bl);
    } else {
      reshardlog_entries = 0;
    }
    multipart_ordered = false;
    if (struct_v >= 9) {
      uint8_t flag;
      decode(flag, bl);
      if (flag != 1) {
        throw ceph::buffer::malformed_input {"invalid ordered multipart header"};
      }
      multipart_ordered = true;
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_dir_header> generate_test_instances();

  bool resharding() const {
    return new_instance.resharding();
  }

  bool resharding_in_logrecord() const {
    return new_instance.resharding_in_logrecord();
  }

  bool resharding_in_progress() const {
    return new_instance.resharding_in_progress();
  }

};
WRITE_CLASS_ENCODER(rgw_bucket_dir_header)

struct rgw_bucket_dir {
  rgw_bucket_dir_header header;
  boost::container::flat_map<std::string, rgw_bucket_dir_entry> m;

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 2, bl);
    encode(header, bl);
    encode(m, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(header, bl);
    decode(m, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_dir> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir)

struct rgw_s3select_usage_data {
  uint64_t bytes_processed;
  uint64_t bytes_returned;

  rgw_s3select_usage_data() : bytes_processed(0), bytes_returned(0) {}
  rgw_s3select_usage_data(uint64_t processed, uint64_t returned)
    : bytes_processed(processed), bytes_returned(returned) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes_processed, bl);
    encode(bytes_returned, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bytes_processed, bl);
    decode(bytes_returned, bl);
    DECODE_FINISH(bl);
  }

  void aggregate(const rgw_s3select_usage_data& usage) {
    bytes_processed += usage.bytes_processed;
    bytes_returned += usage.bytes_returned;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<rgw_s3select_usage_data> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_s3select_usage_data)

struct rgw_usage_data {
  uint64_t bytes_sent;
  uint64_t bytes_received;
  uint64_t ops;
  uint64_t successful_ops;

  rgw_usage_data() : bytes_sent(0), bytes_received(0), ops(0), successful_ops(0) {}
  rgw_usage_data(uint64_t sent, uint64_t received) : bytes_sent(sent), bytes_received(received), ops(0), successful_ops(0) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes_sent, bl);
    encode(bytes_received, bl);
    encode(ops, bl);
    encode(successful_ops, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bytes_sent, bl);
    decode(bytes_received, bl);
    decode(ops, bl);
    decode(successful_ops, bl);
    DECODE_FINISH(bl);
  }

  void aggregate(const rgw_usage_data& usage) {
    bytes_sent += usage.bytes_sent;
    bytes_received += usage.bytes_received;
    ops += usage.ops;
    successful_ops += usage.successful_ops;
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_usage_data> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_usage_data)


struct rgw_usage_log_entry {
  rgw_user owner;
  rgw_user payer; /* if empty, same as owner */
  std::string bucket;
  uint64_t epoch;
  rgw_usage_data total_usage; /* this one is kept for backwards compatibility */
  std::map<std::string, rgw_usage_data> usage_map;
  rgw_s3select_usage_data s3select_usage;

  rgw_usage_log_entry() : epoch(0) {}
  rgw_usage_log_entry(std::string& o, std::string& b) : owner(o), bucket(b), epoch(0) {}
  rgw_usage_log_entry(std::string& o, std::string& p, std::string& b) : owner(o), payer(p), bucket(b), epoch(0) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(4, 1, bl);
    encode(owner.to_str(), bl);
    encode(bucket, bl);
    encode(epoch, bl);
    encode(total_usage.bytes_sent, bl);
    encode(total_usage.bytes_received, bl);
    encode(total_usage.ops, bl);
    encode(total_usage.successful_ops, bl);
    encode(usage_map, bl);
    encode(payer.to_str(), bl);
    encode(s3select_usage, bl);
    ENCODE_FINISH(bl);
  }


   void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(4, bl);
    std::string s;
    decode(s, bl);
    owner.from_str(s);
    decode(bucket, bl);
    decode(epoch, bl);
    decode(total_usage.bytes_sent, bl);
    decode(total_usage.bytes_received, bl);
    decode(total_usage.ops, bl);
    decode(total_usage.successful_ops, bl);
    if (struct_v < 2) {
      usage_map[""] = total_usage;
    } else {
      decode(usage_map, bl);
    }
    if (struct_v >= 3) {
      std::string p;
      decode(p, bl);
      payer.from_str(p);
    }
    if (struct_v >= 4) {
      decode(s3select_usage, bl);
    }
    DECODE_FINISH(bl);
  }

  void aggregate(const rgw_usage_log_entry& e,
		 std::map<std::string, bool> *categories = NULL) {
    if (owner.empty()) {
      owner = e.owner;
      bucket = e.bucket;
      epoch = e.epoch;
      payer = e.payer;
    }

    for (auto iter = e.usage_map.begin(); iter != e.usage_map.end(); ++iter) {
      if (!categories || !categories->size() || categories->count(iter->first)) {
        add_usage(iter->first, iter->second);
      }
    }

    if (!categories || !categories->size() || categories->count("s3select")) {
      s3select_usage.aggregate(e.s3select_usage);
    }
  }

  void sum(rgw_usage_data& usage,
	   std::map<std::string, bool>& categories) const {
    usage = rgw_usage_data();
    for (auto iter = usage_map.begin(); iter != usage_map.end(); ++iter) {
      if (!categories.size() || categories.count(iter->first)) {
        usage.aggregate(iter->second);
      }
    }
  }

  void add_usage(const std::string& category, const rgw_usage_data& data) {
    usage_map[category].aggregate(data);
    total_usage.aggregate(data);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<rgw_usage_log_entry> generate_test_instances();

};
WRITE_CLASS_ENCODER(rgw_usage_log_entry)

struct rgw_usage_log_info {
  std::vector<rgw_usage_log_entry> entries;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const;
  static std::list<rgw_usage_log_info> generate_test_instances();

  rgw_usage_log_info() {}
};
WRITE_CLASS_ENCODER(rgw_usage_log_info)

struct rgw_user_bucket {
  std::string user;
  std::string bucket;

  rgw_user_bucket() {}
  rgw_user_bucket(const std::string& u, const std::string& b) : user(u), bucket(b) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(user, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(user, bl);
    decode(bucket, bl);
    DECODE_FINISH(bl);
  }

  bool operator<(const rgw_user_bucket& ub2) const {
    int comp = user.compare(ub2.user);
    if (comp < 0)
      return true;
    else if (!comp)
      return bucket.compare(ub2.bucket) < 0;

    return false;
  }
  void dump(ceph::Formatter* f) const;
  static std::list<rgw_user_bucket> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_user_bucket)

enum cls_rgw_gc_op {
  CLS_RGW_GC_DEL_OBJ,
  CLS_RGW_GC_DEL_BUCKET,
};

struct cls_rgw_obj {
  std::string pool;
  cls_rgw_obj_key key;
  std::string loc;

  cls_rgw_obj() {}
  cls_rgw_obj(std::string& _p, cls_rgw_obj_key& _k) : pool(_p), key(_k) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(pool, bl);
    encode(key.name, bl);
    encode(loc, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(pool, bl);
    decode(key.name, bl);
    decode(loc, bl);
    if (struct_v >= 2) {
      decode(key, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("pool", pool);
    f->dump_string("oid", key.name);
    f->dump_string("key", loc);
    f->dump_string("instance", key.instance);
  }
  static std::list<cls_rgw_obj> generate_test_instances() {
    std::list<cls_rgw_obj> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().pool = "mypool";
    ls.back().key.name = "myoid";
    ls.back().loc = "mykey";
    return ls;
  }

  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    constexpr size_t string_overhead = sizeof(__u32); // strings are encoded with 32-bit length prefix
    return start_overhead +
        string_overhead + pool.size() +
        string_overhead + key.name.size() +
        string_overhead + loc.size() +
        key.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_obj)

struct cls_rgw_obj_chain {
  std::vector<cls_rgw_obj> objs;

  void push_obj(const std::string& pool, const cls_rgw_obj_key& key, const std::string& loc) {
    cls_rgw_obj obj;
    obj.pool = pool;
    obj.key = key;
    obj.loc = loc;
    objs.push_back(std::move(obj));
  }

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objs, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objs, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->open_array_section("objs");
    for (const auto& o : objs) {
      f->open_object_section("obj");
      o.dump(f);
      f->close_section();
    }
    f->close_section();
  }
  static std::list<cls_rgw_obj_chain> generate_test_instances() {
    std::list<cls_rgw_obj_chain> ls;
    ls.emplace_back();
    return ls;
  }

  bool empty() {
    return objs.empty();
  }

  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32);
    constexpr size_t size_overhead = sizeof(__u32); // size of the chain
    size_t chain_overhead = 0;
    for (auto& it : objs) {
      chain_overhead += it.estimate_encoded_size();
    }
    return (start_overhead + size_overhead + chain_overhead);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_obj_chain)

struct cls_rgw_gc_obj_info
{
  std::string tag;
  cls_rgw_obj_chain chain;
  ceph::real_time time;

  cls_rgw_gc_obj_info() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tag, bl);
    encode(chain, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tag, bl);
    decode(chain, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("tag", tag);
    f->open_object_section("chain");
    chain.dump(f);
    f->close_section();
    f->dump_stream("time") << time;
  }
  static std::list<cls_rgw_gc_obj_info> generate_test_instances() {
    std::list<cls_rgw_gc_obj_info> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().tag = "footag";
    ceph_timespec ts{ceph_le32(21), ceph_le32(32)};
    ls.back().time = ceph::real_clock::from_ceph_timespec(ts);
    return ls;
  }

  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    constexpr size_t string_overhead = sizeof(__u32); // strings are encoded with 32-bit length prefix
    constexpr size_t time_overhead = 2 * sizeof(ceph_le32); // time is stored as tv_sec and tv_nsec
    return start_overhead + string_overhead + tag.size() +
            time_overhead + chain.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_gc_obj_info)

struct cls_rgw_lc_obj_head
{
  time_t start_date = 0;
  std::string marker;
  time_t shard_rollover_date = 0;

  cls_rgw_lc_obj_head() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    uint64_t t = start_date;
    encode(t, bl);
    encode(marker, bl);
    t = shard_rollover_date;
    encode(t, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    uint64_t t;
    decode(t, bl);
    start_date = static_cast<time_t>(t);
    decode(marker, bl);
    if (struct_v < 2) {
      shard_rollover_date = 0;
    } else {
      decode(t, bl);
      shard_rollover_date = static_cast<time_t>(t);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_lc_obj_head> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_obj_head)

struct cls_rgw_lc_entry {
  std::string bucket;
  uint64_t start_time; // if in_progress
  uint32_t status;

  cls_rgw_lc_entry()
    : start_time(0), status(0) {}

  cls_rgw_lc_entry(const cls_rgw_lc_entry& rhs) = default;

  cls_rgw_lc_entry(const std::string& b, uint64_t t, uint32_t s)
    : bucket(b), start_time(t), status(s) {};

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    encode(start_time, bl);
    encode(status, bl);
    ENCODE_FINISH(bl);
  }

  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    decode(start_time, bl);
    decode(status, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<cls_rgw_lc_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_entry);


// used to track the initiator of a reshard entry on the reshard queue (log)
enum class cls_rgw_reshard_initiator : uint8_t {
  Unknown = 0,
  Admin = 1,
  Dynamic = 2,
};
std::string to_string(cls_rgw_reshard_initiator i);
inline std::ostream& operator<<(std::ostream& out, cls_rgw_reshard_initiator i) {
  return out << to_string(i);
}


struct cls_rgw_reshard_entry
{
  ceph::real_time time;
  std::string tenant;
  std::string bucket_name;
  std::string bucket_id;
  uint32_t old_num_shards {0};
  uint32_t new_num_shards {0};
  cls_rgw_reshard_initiator initiator {cls_rgw_reshard_initiator::Unknown};

  cls_rgw_reshard_entry() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode(time, bl);
    encode(tenant, bl);
    encode(bucket_name, bl);
    encode(bucket_id, bl);
    encode(old_num_shards, bl);
    encode(new_num_shards, bl);
    encode(initiator, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(time, bl);
    decode(tenant, bl);
    decode(bucket_name, bl);
    decode(bucket_id, bl);
    if (struct_v < 2) {
      std::string new_instance_id; // removed in v2
      decode(new_instance_id, bl);
    }
    decode(old_num_shards, bl);
    decode(new_num_shards, bl);
    if (struct_v >= 3) {
      decode(initiator, bl);
    } else {
      initiator = cls_rgw_reshard_initiator::Unknown;
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_reshard_entry> generate_test_instances();

  static void generate_key(const std::string& tenant, const std::string& bucket_name, std::string *key);
  void get_key(std::string *key) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_entry)
