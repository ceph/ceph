// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "cls/rgw/cls_rgw_types.h"
#include "include/rados/librados_fwd.hpp"

struct rgw_cls_tag_timeout_op
{
  uint64_t tag_timeout = 0;

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(tag_timeout, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(tag_timeout, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_tag_timeout_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_tag_timeout_op)

struct rgw_cls_obj_prepare_op
{
  RGWModifyOp op;
  cls_rgw_obj_key key;
  std::string tag;
  std::string locator;
  bool log_op{false}; // i'm useless, but i'm here for compatibility
  uint16_t bilog_flags{0}; // i'm useless, but i'm here for compatibility
  rgw_zone_set zones_trace; // i'm useless, but i'm here for compatibility
  std::optional<rgw_cls_salad_source_identity> salad_source;
  std::optional<::rgw::multipart::listing_descriptor> multipart;
  int64_t source_pool = -1;
  std::string source_namespace;
  bool require_catalog_reply = false;

  rgw_cls_obj_prepare_op() : op(CLS_RGW_OP_UNKNOWN) {}

  void encode(ceph::buffer::list &bl) const {
    // A server that ignores prepare-time discovery must reject this request:
    const bool observer = CLS_RGW_OP_OBSERVE == op;
    const bool creation = CLS_RGW_OP_CREATE == op;
    const bool retirement = CLS_RGW_OP_RETIRE == op;
    const bool initialization = CLS_RGW_OP_INITIALIZE == op;
    const bool scoped_retirement = retirement && 0 <= source_pool;
    const bool scoped_observer = observer && 0 <= source_pool;
    const bool olh_intent = require_catalog_reply &&
      (CLS_RGW_OP_LINK_OLH == op || CLS_RGW_OP_LINK_OLH_DM == op ||
       CLS_RGW_OP_UNLINK_INSTANCE == op);
    const auto version = olh_intent ? 17 : require_catalog_reply ? 16 : scoped_observer ? 15 :
        scoped_retirement ? 14 : initialization ? 13 :
      retirement ? 12 : creation ? 11 : observer ? 10 :
      multipart ? 9 : salad_source ? 8 : 7;
    const auto compatibility = olh_intent ? 17 : require_catalog_reply ? 16 : scoped_observer ? 15 :
        scoped_retirement ? 14 : initialization ? 13 :
      retirement ? 12 : creation ? 11 : observer ? 10 : multipart ? 9 : 5;
    ENCODE_START(version, compatibility, bl);
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    encode(tag, bl);
    encode(locator, bl);
    encode(log_op, bl);
    encode(key, bl);
    encode(bilog_flags, bl);
    encode(zones_trace, bl);
    if (version >= 8) {
      encode(salad_source, bl);
    }
    if (version >= 9) {
      encode(multipart, bl);
    }
    if (version >= 13) {
      encode(source_pool, bl);
      encode(source_namespace, bl);
    }
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(17, 3, 3, bl);
    uint8_t c;
    decode(c, bl);
    op = (RGWModifyOp)c;
    if (struct_v < 5) {
      decode(key.name, bl);
    }
    decode(tag, bl);
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    if (struct_v >= 4) {
      decode(log_op, bl);
    }
    if (struct_v >= 5) {
      decode(key, bl);
    }
    if (struct_v >= 6) {
      decode(bilog_flags, bl);
    }
    if (struct_v >= 7) {
      decode(zones_trace, bl);
    }
    salad_source.reset();
    if (struct_v >= 8) {
      decode(salad_source, bl);
    }
    multipart.reset();
    if (struct_v >= 9) {
      decode(multipart, bl);
    }
    source_pool = -1;
    source_namespace.clear();
    if (struct_v >= 13) {
      decode(source_pool, bl);
      decode(source_namespace, bl);
    }
    require_catalog_reply = struct_v >= 16;
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_obj_prepare_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_obj_prepare_op)

// common bilog-related fields shared across bucket index write operations.
// wire structs (rgw_cls_obj_complete_op, rgw_cls_link_olh_op,
// rgw_cls_unlink_instance_op) inherit from this to provide a uniform
// interface for both InIndex (cls_rgw CLS) and FIFO bilog writing.
struct cls_rgw_bi_log_related_op {
  bool log_op{false};
  cls_rgw_obj_key key;
  std::string op_tag;
  rgw_zone_set zones_trace;
  uint16_t bilog_flags{0};
  RGWModifyOp op{CLS_RGW_OP_UNKNOWN};
};

struct rgw_cls_obj_complete_op : cls_rgw_bi_log_related_op
{
  std::string locator;
  rgw_bucket_entry_ver ver;
  rgw_bucket_dir_entry_meta meta;
  std::list<cls_rgw_obj_key> remove_objs;
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;
  std::optional<::rgw::multipart::listing_descriptor> multipart;
  std::string creation_tag;
  bool source_fenced = false;
  std::optional<std::string> source_namespace;
  bool catalog_reply = false;

  rgw_cls_obj_complete_op() { op = CLS_RGW_OP_ADD; }

  void encode(ceph::buffer::list &bl) const {
    const auto version = catalog_reply ? 15 : source_namespace ? 14 :
        source_fenced ? 13 : !creation_tag.empty() ? 12 :
        multipart ? 11 : salad_outbox ? 10 : 9;
    const auto compatibility = catalog_reply ? 15 : source_namespace ? 14 :
        source_fenced ? 13 : !creation_tag.empty() ? 12 :
        multipart ? 11 : 7;
    ENCODE_START(version, compatibility, bl);
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    encode(ver.epoch, bl);
    encode(meta, bl);
    encode(op_tag, bl);
    encode(locator, bl);
    encode(remove_objs, bl);
    encode(ver, bl);
    encode(log_op, bl);
    encode(key, bl);
    encode(bilog_flags, bl);
    encode(zones_trace, bl);
    if (version >= 10) {
      encode(salad_outbox, bl);
    }
    if (version >= 11) {
      encode(multipart, bl);
    }
    if (version >= 12) {
      encode(creation_tag, bl);
    }
    if (version >= 13) {
      encode(source_fenced, bl);
    }
    if (version >= 14) {
      encode(source_namespace, bl);
    }
    if (version >= 15) {
      encode(catalog_reply, bl);
    }
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(15, 3, 3, bl);
    uint8_t c;
    decode(c, bl);
    op = (RGWModifyOp)c;
    if (struct_v < 7) {
      decode(key.name, bl);
    }
    decode(ver.epoch, bl);
    decode(meta, bl);
    decode(op_tag, bl);
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    if (struct_v >= 4 && struct_v < 7) {
      std::list<std::string> old_remove_objs;
      decode(old_remove_objs, bl);

      for (auto  iter = old_remove_objs.begin();
           iter != old_remove_objs.end(); ++iter) {
        cls_rgw_obj_key k;
        k.name = *iter;
        remove_objs.push_back(k);
      }
    } else {
      decode(remove_objs, bl);
    }
    if (struct_v >= 5) {
      decode(ver, bl);
    } else {
      ver.pool = -1;
    }
    if (struct_v >= 6) {
      decode(log_op, bl);
    }
    if (struct_v >= 7) {
      decode(key, bl);
    }
    if (struct_v >= 8) {
      decode(bilog_flags, bl);
    }
    if (struct_v >= 9) {
      decode(zones_trace, bl);
    }
    if (struct_v >= 10) {
      decode(salad_outbox, bl);
    } else {
      salad_outbox.reset();
    }
    multipart.reset();
    if (struct_v >= 11) {
      decode(multipart, bl);
    }
    creation_tag.clear();
    if (struct_v >= 12) {
      decode(creation_tag, bl);
    }
    source_fenced = false;
    if (struct_v >= 13) {
      decode(source_fenced, bl);
    }
    source_namespace.reset();
    if (struct_v >= 14) {
      decode(source_namespace, bl);
    }
    catalog_reply = false;
    if (struct_v >= 15) {
      decode(catalog_reply, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_obj_complete_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_obj_complete_op)

// Returned only for descriptor-bearing completion, after the index mutation.
struct rgw_cls_multipart_complete_ret
{
  rgw_bucket_entry_ver ver;
  bool published = false;
  bool exists = false;
  bool pending = false;

  void encode(ceph::buffer::list& bl) const
  {
    ENCODE_START(1, 1, bl);
    encode(ver, bl);
    encode(published, bl);
    encode(exists, bl);
    encode(pending, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl)
  {
    DECODE_START(1, bl);
    decode(ver, bl);
    decode(published, bl);
    decode(exists, bl);
    decode(pending, bl);
    if (0 > ver.pool || 0 == ver.epoch || (published && !exists)) {
      throw ceph::buffer::malformed_input("invalid multipart completion acknowledgement");
    }
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(rgw_cls_multipart_complete_ret)

struct rgw_cls_multipart_publication final
{
  const ::rgw::multipart::listing_descriptor& descriptor;
  ceph::buffer::list& reply;
  std::string_view creation_tag {};
  std::optional<std::string_view> source_namespace;
};

struct rgw_cls_link_olh_op : cls_rgw_bi_log_related_op {
  std::string olh_tag;
  bool delete_marker{false};
  rgw_bucket_dir_entry_meta meta;
  uint64_t olh_epoch{0};
  ceph::real_time unmod_since; /* only create delete marker if newer than this */
  bool high_precision_time{false};
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;

  bool catalog_reply = false;

  rgw_cls_link_olh_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(catalog_reply ? 7 : salad_outbox ? 6 : 5, catalog_reply ? 7 : 1, bl);
    encode(key, bl);
    encode(olh_tag, bl);
    encode(delete_marker, bl);
    encode(op_tag, bl);
    encode(meta, bl);
    encode(olh_epoch, bl);
    encode(log_op, bl);
    encode(bilog_flags, bl);
    uint64_t t = ceph::real_clock::to_time_t(unmod_since);
    encode(t, bl);
    encode(unmod_since, bl);
    encode(high_precision_time, bl);
    encode(zones_trace, bl);
    if (catalog_reply || salad_outbox) {
      encode(salad_outbox, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(7, bl);
    decode(key, bl);
    decode(olh_tag, bl);
    decode(delete_marker, bl);
    decode(op_tag, bl);
    decode(meta, bl);
    decode(olh_epoch, bl);
    decode(log_op, bl);
    decode(bilog_flags, bl);
    if (struct_v == 2) {
      uint64_t t;
      decode(t, bl);
      unmod_since = ceph::real_clock::from_time_t(static_cast<time_t>(t));
    }
    if (struct_v >= 3) {
      uint64_t t;
      decode(t, bl);
      decode(unmod_since, bl);
    }
    if (struct_v >= 4) {
      decode(high_precision_time, bl);
    }
    if (struct_v >= 5) {
      decode(zones_trace, bl);
    }
    if (struct_v >= 6) {
      decode(salad_outbox, bl);
    } else {
      salad_outbox.reset();
    }
    catalog_reply = 7 <= struct_v;
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_link_olh_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_link_olh_op)

struct rgw_cls_refresh_instance_op {
  cls_rgw_obj_key key;

  rgw_cls_refresh_instance_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_refresh_instance_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_refresh_instance_op)

struct rgw_cls_unlink_instance_op : cls_rgw_bi_log_related_op {
  // this represents a remote epoch during multisite sync
  uint64_t olh_epoch{0};
  // cls ops include olh_tag so the OLH class code can guard sensitive updates—only proceed if op.olh_tag equals
  // the OLH’s stored tag. If it doesn’t, the op fails and the caller refreshes state/retries.
  // for context: in real clusters, out‑of‑order replication or topology changes can recreate/move an OLH
  // (eg, resharding or certain multisite flows). The tag changes with that new OLH “generation,” so stale
  // writers carrying the old tag get refused instead of overwriting the new state. A concrete example of failures
  // tied to OLH attributes shows how wrong attributes/tags cause bad GET behavior, which is why the guard exists.
  std::string olh_tag;
  std::optional<rgw_cls_salad_outbox_entry> salad_outbox;

  bool catalog_reply = false;

  rgw_cls_unlink_instance_op() { op = CLS_RGW_OP_UNLINK_INSTANCE; }

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(catalog_reply ? 5 : salad_outbox ? 4 : 3, catalog_reply ? 5 : 1, bl);
    encode(key, bl);
    encode(op_tag, bl);
    encode(olh_epoch, bl);
    encode(log_op, bl);
    encode(bilog_flags, bl);
    encode(olh_tag, bl);
    encode(zones_trace, bl);
    if (catalog_reply || salad_outbox) {
      encode(salad_outbox, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(5, bl);
    decode(key, bl);
    decode(op_tag, bl);
    decode(olh_epoch, bl);
    decode(log_op, bl);
    decode(bilog_flags, bl);
    if (struct_v >= 2) {
      decode(olh_tag, bl);
    }
    if (struct_v >= 3) {
      decode(zones_trace, bl);
    }
    if (struct_v >= 4) {
      decode(salad_outbox, bl);
    } else {
      salad_outbox.reset();
    }
    catalog_reply = 5 <= struct_v;
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_unlink_instance_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_unlink_instance_op)

struct rgw_cls_salad_outbox_range_op final {
  std::string marker;
  uint32_t maximum = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(marker, bl);
    ceph::encode(maximum, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(marker, bl);
    ceph::decode(maximum, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_outbox_range_op)

struct rgw_cls_salad_outbox_list_ret final {
  std::vector<rgw_cls_salad_outbox_record> records;
  bool truncated = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(records, bl);
    ceph::encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(records, bl);
    ceph::decode(truncated, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_outbox_list_ret)

struct rgw_cls_salad_outbox_ack_ret final {
  bool truncated = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(truncated, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_outbox_ack_ret)

struct rgw_cls_salad_retention_op final {
  std::string capture;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(capture, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(capture, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_retention_op)

// CLS write replies are deliberately fixed-size because OSD caps them at
// osd_max_write_op_reply_len, which defaults to 64 bytes:
struct rgw_cls_salad_retention_update_ret final {
  uint64_t event_lower = 0;
  rgw_cls_salad_retention_state state =
    rgw_cls_salad_retention_state::active;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(event_lower, bl);
    ceph::encode(static_cast<uint8_t>(state), bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(event_lower, bl);
    uint8_t value;
    ceph::decode(value, bl);
    state = static_cast<rgw_cls_salad_retention_state>(value);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_retention_update_ret)

struct rgw_cls_salad_source_work_range_op final {
  uint64_t after = 0;
  uint32_t maximum = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(after, bl);
    ceph::encode(maximum, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(after, bl);
    ceph::decode(maximum, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_work_range_op)

struct rgw_cls_salad_source_work_list_ret final {
  rgw_cls_salad_source_partition partition;
  std::vector<rgw_cls_salad_source_work> work;
  bool truncated = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    partition.encode(bl);
    ceph::encode(work, bl);
    ceph::encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    partition.decode(bl);
    ceph::decode(work, bl);
    ceph::decode(truncated, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_work_list_ret)

struct rgw_cls_salad_source_work_get_op final {
  std::string token;
  bool include_staged = true;
  bool include_event = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    ceph::encode(token, bl);
    ceph::encode(include_staged, bl);
    ceph::encode(include_event, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    ceph::decode(token, bl);
    if (2 <= struct_v) {
      ceph::decode(include_staged, bl);
    }
    if (3 <= struct_v) {
      ceph::decode(include_event, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_work_get_op)

struct rgw_cls_salad_source_work_get_ret final {
  rgw_cls_salad_source_partition partition;
  std::optional<rgw_cls_salad_source_work> work;
  std::optional<rgw_cls_salad_outbox_entry> staged;
  std::optional<rgw_cls_salad_outbox_entry> event;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    partition.encode(bl);
    ceph::encode(work, bl);
    ceph::encode(staged, bl);
    ceph::encode(event, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    partition.decode(bl);
    ceph::decode(work, bl);
    ceph::decode(staged, bl);
    if (2 <= struct_v) {
      ceph::decode(event, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_work_get_ret)

enum struct rgw_cls_salad_source_resolution : uint8_t {
  publish,
  defer,
  invalidate
};

struct rgw_cls_salad_source_assertion final {
  rgw_bucket_dir_entry entry;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    entry.encode(bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    entry.decode(bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_assertion)

struct rgw_cls_salad_source_resolve_op final {
  std::string token;
  uint32_t expected_attempts = 0;
  rgw_cls_salad_source_resolution resolution =
    rgw_cls_salad_source_resolution::defer;
  uint64_t retry_after = 0;
  std::string invalidation_reason;
  std::optional<rgw_cls_salad_outbox_entry> event;
  std::optional<rgw_cls_salad_source_assertion> assertion;
  bool catalog_reply = false;

  void encode(ceph::buffer::list& bl) const {
    const uint8_t version = catalog_reply ? 2 : 1;
    ENCODE_START(version, version, bl);
    ceph::encode(token, bl);
    ceph::encode(expected_attempts, bl);
    ceph::encode(static_cast<uint8_t>(resolution), bl);
    ceph::encode(retry_after, bl);
    ceph::encode(invalidation_reason, bl);
    ceph::encode(event, bl);
    ceph::encode(assertion, bl);
    if (catalog_reply) {
      ceph::encode(catalog_reply, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    ceph::decode(token, bl);
    ceph::decode(expected_attempts, bl);
    uint8_t value;
    ceph::decode(value, bl);
    resolution = static_cast<rgw_cls_salad_source_resolution>(value);
    ceph::decode(retry_after, bl);
    ceph::decode(invalidation_reason, bl);
    ceph::decode(event, bl);
    ceph::decode(assertion, bl);
    catalog_reply = false;
    if (2 <= struct_v) {
      ceph::decode(catalog_reply, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_resolve_op)

struct rgw_cls_salad_source_invalidate_op final {
  std::string reason;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(reason, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(reason, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_invalidate_op)

struct rgw_cls_salad_source_bind_op final {
  std::string previous_epoch;
  std::string source_epoch;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(previous_epoch, bl);
    ceph::encode(source_epoch, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(previous_epoch, bl);
    ceph::decode(source_epoch, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_source_bind_op)

struct rgw_cls_salad_catalog_guard_op final {
  uint64_t expected_generation = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ceph::encode(expected_generation, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    ceph::decode(expected_generation, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_catalog_guard_op)

struct rgw_cls_salad_catalog_transition_op final {
  std::optional<uint64_t> expected_generation;
  std::optional<uint64_t> desired_generation;
  uint64_t execution_epoch = 0;
  std::optional<rgw_cls_salad_catalog_preparation> preparation;
  bool unconditional_disable = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(4, 1, bl);
    ceph::encode(expected_generation, bl);
    ceph::encode(desired_generation, bl);
    ceph::encode(execution_epoch, bl);
    ceph::encode(preparation, bl);
    ceph::encode(unconditional_disable, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(4, bl);
    ceph::decode(expected_generation, bl);
    ceph::decode(desired_generation, bl);
    if (2 <= struct_v) {
      ceph::decode(execution_epoch, bl);
    }
    if (3 <= struct_v) {
      ceph::decode(preparation, bl);
    }
    if (4 <= struct_v) {
      ceph::decode(unconditional_disable, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_salad_catalog_transition_op)

struct rgw_cls_read_olh_log_op
{
  cls_rgw_obj_key olh;
  uint64_t ver_marker;
  std::string olh_tag;
  bool get_stales;

  rgw_cls_read_olh_log_op() : ver_marker(0), get_stales(false) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 1, bl);
    encode(olh, bl);
    encode(ver_marker, bl);
    encode(olh_tag, bl);
    encode(get_stales, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    decode(olh, bl);
    decode(ver_marker, bl);
    decode(olh_tag, bl);
    if (struct_v >= 2) {
      decode(get_stales, bl);
    }
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_read_olh_log_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_read_olh_log_op)


struct rgw_cls_read_olh_log_ret
{
  std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> > log;
  bool is_truncated;

  rgw_cls_read_olh_log_ret() : is_truncated(false) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(log, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(log, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_read_olh_log_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_read_olh_log_ret)

struct rgw_cls_trim_olh_log_op
{
  cls_rgw_obj_key olh;
  uint64_t ver;
  std::string olh_tag;

  rgw_cls_trim_olh_log_op() : ver(0) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(olh, bl);
    encode(ver, bl);
    encode(olh_tag, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(olh, bl);
    decode(ver, bl);
    decode(olh_tag, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_trim_olh_log_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_trim_olh_log_op)

struct rgw_cls_bucket_clear_olh_op {
  cls_rgw_obj_key key;
  std::string olh_tag;

  rgw_cls_bucket_clear_olh_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(olh_tag, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(olh_tag, bl);
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_bucket_clear_olh_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_bucket_clear_olh_op)

struct rgw_cls_list_op
{
  cls_rgw_obj_key start_obj;
  uint32_t num_entries;
  std::string filter_prefix;
  bool list_versions;
  std::string delimiter;

  rgw_cls_list_op() : num_entries(0), list_versions(false) {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(6, 4, bl);
    encode(num_entries, bl);
    encode(filter_prefix, bl);
    encode(start_obj, bl);
    encode(list_versions, bl);
    encode(delimiter, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(6, 2, 2, bl);
    if (struct_v < 4) {
      decode(start_obj.name, bl);
    }
    decode(num_entries, bl);
    if (struct_v >= 3) {
      decode(filter_prefix, bl);
    }
    if (struct_v >= 4) {
      decode(start_obj, bl);
    }
    if (struct_v >= 5) {
      decode(list_versions, bl);
    }
    if (struct_v >= 6) {
      decode(delimiter, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_list_op)

struct rgw_cls_list_ret {
  rgw_bucket_dir dir;
  bool is_truncated;

  // if is_truncated is true, starting marker for next iteration; this
  // is necessary as it's possible after maximum number of tries we
  // still might have zero entries to return, in which case we have to
  // at least move the ball forward
  cls_rgw_obj_key marker;

  // cls_filtered is not transmitted; it is assumed true for versions
  // on/after 3 and false for prior versions; this allows the rgw
  // layer to know when an older osd (cls) does not do the filtering
  bool cls_filtered;

  rgw_cls_list_ret() :
    is_truncated(false),
    cls_filtered(true)
  {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(4, 2, bl);
    encode(dir, bl);
    encode(is_truncated, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
    decode(dir, bl);
    decode(is_truncated, bl);
    cls_filtered = struct_v >= 3;
    if (struct_v >= 4) {
      decode(marker, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_list_ret)

struct rgw_cls_check_index_ret
{
  rgw_bucket_dir_header existing_header;
  rgw_bucket_dir_header calculated_header;

  rgw_cls_check_index_ret() {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(existing_header, bl);
    encode(calculated_header, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(existing_header, bl);
    decode(calculated_header, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_check_index_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_check_index_ret)

struct rgw_cls_bucket_update_stats_op
{
  bool absolute{false};
  std::map<RGWObjCategory, rgw_bucket_category_stats> stats;
  std::map<RGWObjCategory, rgw_bucket_category_stats> dec_stats;

  rgw_cls_bucket_update_stats_op() {}

  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 1, bl);
    encode(absolute, bl);
    encode(stats, bl);
    encode(dec_stats, bl);
    ENCODE_FINISH(bl);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    decode(absolute, bl);
    decode(stats, bl);
    if (struct_v >= 2)
      decode(dec_stats, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_bucket_update_stats_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_bucket_update_stats_op)

struct rgw_cls_obj_remove_op {
  std::list<std::string> keep_attr_prefixes;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(keep_attr_prefixes, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keep_attr_prefixes, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    encode_json("keep_attr_prefixes", keep_attr_prefixes, f);
  }

  static std::list<rgw_cls_obj_remove_op> generate_test_instances() {
    std::list<rgw_cls_obj_remove_op> o;
    o.emplace_back();
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes1");
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes2");
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes3");
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_remove_op)

struct rgw_cls_obj_store_pg_ver_op {
  std::string attr;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(attr, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(attr, bl);
    DECODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl, bool& return_version) {
    DECODE_START(2, bl);
    return_version = struct_v >= 2;
    decode(attr, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("attr", attr);
  }

  static std::list<rgw_cls_obj_store_pg_ver_op> generate_test_instances() {
    std::list<rgw_cls_obj_store_pg_ver_op> o;
    o.emplace_back();
    o.back().attr = "attr";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_store_pg_ver_op)

struct rgw_cls_obj_check_attrs_prefix {
  std::string check_prefix;
  bool fail_if_exist;

  rgw_cls_obj_check_attrs_prefix() : fail_if_exist(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(check_prefix, bl);
    encode(fail_if_exist, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(check_prefix, bl);
    decode(fail_if_exist, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("check_prefix", check_prefix);
    f->dump_bool("fail_if_exist", fail_if_exist);
  }

  static std::list<rgw_cls_obj_check_attrs_prefix> generate_test_instances() {
    std::list<rgw_cls_obj_check_attrs_prefix> o;
    o.emplace_back();
    o.back().check_prefix = "prefix";
    o.back().fail_if_exist = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_check_attrs_prefix)

struct rgw_cls_obj_check_mtime {
  ceph::real_time mtime;
  RGWCheckMTimeType type;
  bool high_precision_time;

  rgw_cls_obj_check_mtime() : type(CLS_RGW_CHECK_TIME_MTIME_EQ), high_precision_time(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(mtime, bl);
    encode((uint8_t)type, bl);
    encode(high_precision_time, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(mtime, bl);
    uint8_t c;
    decode(c, bl);
    type = (RGWCheckMTimeType)c;
    if (struct_v >= 2) {
      decode(high_precision_time, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_check_mtime)

struct rgw_cls_usage_log_add_op {
  rgw_usage_log_info info;
  rgw_user user;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(info, bl);
    encode(user.to_str(), bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(info, bl);
    if (struct_v >= 2) {
      std::string s;
      decode(s, bl);
      user.from_str(s);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("info", info);
    f->dump_string("user", user.to_str());
  }

  static std::list<rgw_cls_usage_log_add_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_add_op> o;
    o.emplace_back();
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_add_op)

struct rgw_cls_bi_get_op {
  cls_rgw_obj_key key;
  BIIndexType type; /* namespace: plain, instance, olh */

  rgw_cls_bi_get_op() : type(BIIndexType::Plain) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode((uint8_t)type, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    uint8_t c;
    decode(c, bl);
    type = (BIIndexType)c;
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_stream("key") << key;
    f->dump_int("type", (int)type);
  }

  static std::list<rgw_cls_bi_get_op> generate_test_instances() {
    std::list<rgw_cls_bi_get_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().key.name = "key";
    o.back().key.instance = "instance";
    o.back().type = BIIndexType::Plain;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_get_op)

struct rgw_cls_bi_get_ret {
  rgw_cls_bi_entry entry;

  rgw_cls_bi_get_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("entry", entry.idx);
  }

  static std::list<rgw_cls_bi_get_ret> generate_test_instances() {
    std::list<rgw_cls_bi_get_ret> o;
    o.emplace_back();
    o.back().entry.idx = "entry";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_get_ret)

struct rgw_cls_bi_put_op {
  rgw_cls_bi_entry entry;

  rgw_cls_bi_put_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("entry", entry.idx);
  }

  static std::list<rgw_cls_bi_put_op> generate_test_instances() {
    std::list<rgw_cls_bi_put_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entry.idx = "entry";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_put_op)

struct rgw_cls_bi_put_entries_op {
  std::vector<rgw_cls_bi_entry> entries;
  bool check_existing = false;
  bool multipart_replay = false;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(multipart_replay ? 2 : 1, multipart_replay ? 2 : 1, bl);
    encode(entries, bl);
    encode(check_existing, bl);
    if (multipart_replay) {
      encode(multipart_replay, bl);
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(entries, bl);
    decode(check_existing, bl);
    multipart_replay = false;
    if (struct_v >= 2) {
      decode(multipart_replay, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;

  static std::list<rgw_cls_bi_put_entries_op> generate_test_instances() {
    std::list<rgw_cls_bi_put_entries_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entries.push_back({.idx = "entry"});
    o.back().check_existing = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_put_entries_op)

struct rgw_cls_bi_list_op {
  uint32_t max;
  std::string name_filter; // limit result to one object and its instances
  std::string marker;
  bool reshardlog;

  rgw_cls_bi_list_op() : max(0), reshardlog(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(max, bl);
    encode(name_filter, bl);
    encode(marker, bl);
    encode(reshardlog, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(max, bl);
    decode(name_filter, bl);
    decode(marker, bl);
    if (struct_v >= 2) {
      decode(reshardlog, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("max", max);
    f->dump_string("name_filter", name_filter);
    f->dump_string("marker", marker);
    f->dump_bool("reshardlog", reshardlog);
  }

  static std::list<rgw_cls_bi_list_op> generate_test_instances() {
    std::list<rgw_cls_bi_list_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max = 100;
    o.back().name_filter = "name_filter";
    o.back().marker = "marker";
    o.back().reshardlog = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_list_op)

struct rgw_cls_bi_list_ret {
  std::list<rgw_cls_bi_entry> entries;
  bool is_truncated;

  rgw_cls_bi_list_ret() : is_truncated(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("is_truncated", is_truncated);
    encode_json("entries", entries, f);
  }

  static std::list<rgw_cls_bi_list_ret> generate_test_instances() {
    std::list<rgw_cls_bi_list_ret> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entries.push_back(rgw_cls_bi_entry());
    o.back().entries.push_back(rgw_cls_bi_entry());
    o.back().entries.back().idx = "entry";
    o.back().is_truncated = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_list_ret)

struct rgw_cls_usage_log_read_op {
  uint64_t start_epoch;
  uint64_t end_epoch;
  std::string owner;
  std::string bucket;

  std::string iter;  // should be empty for the first call, non empty for subsequent calls
  uint32_t max_entries;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(start_epoch, bl);
    encode(end_epoch, bl);
    encode(owner, bl);
    encode(iter, bl);
    encode(max_entries, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(start_epoch, bl);
    decode(end_epoch, bl);
    decode(owner, bl);
    decode(iter, bl);
    decode(max_entries, bl);
    if (struct_v >= 2) {
      decode(bucket, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("start_epoch", start_epoch);
    f->dump_unsigned("end_epoch", end_epoch);
    f->dump_string("owner", owner);
    f->dump_string("bucket", bucket);
    f->dump_string("iter", iter);
    f->dump_unsigned("max_entries", max_entries);
  }

  static std::list<rgw_cls_usage_log_read_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_read_op> o;
    o.emplace_back();
    o.back().start_epoch = 1;
    o.back().end_epoch = 2;
    o.back().owner = "owner";
    o.back().bucket = "bucket";
    o.back().iter = "iter";
    o.back().max_entries = 100;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_read_op)

struct rgw_cls_usage_log_read_ret {
  std::map<rgw_user_bucket, rgw_usage_log_entry> usage;
  bool truncated;
  std::string next_iter;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(usage, bl);
    encode(truncated, bl);
    encode(next_iter, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(usage, bl);
    decode(truncated, bl);
    decode(next_iter, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("truncated", truncated);
    f->dump_string("next_iter", next_iter);
    encode_json("usage", usage, f);
  }

  static std::list<rgw_cls_usage_log_read_ret> generate_test_instances() {
    std::list<rgw_cls_usage_log_read_ret> o;
    o.emplace_back();
    o.back().next_iter = "123";
    o.back().truncated = true;
    o.back().usage.clear();
    o.emplace_back();
    o.back().usage[rgw_user_bucket("user1", "bucket1")] = rgw_usage_log_entry();
    o.back().usage[rgw_user_bucket("user2", "bucket2")] = rgw_usage_log_entry();
    o.back().truncated = true;
    o.back().next_iter = "next_iter";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_read_ret)

struct rgw_cls_usage_log_trim_op {
  uint64_t start_epoch;
  uint64_t end_epoch;
  std::string user;
  std::string bucket;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 2, bl);
    encode(start_epoch, bl);
    encode(end_epoch, bl);
    encode(user, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(start_epoch, bl);
    decode(end_epoch, bl);
    decode(user, bl);
    if (struct_v >= 3) {
      decode(bucket, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("start_epoch", start_epoch);
    f->dump_unsigned("end_epoch", end_epoch);
    f->dump_string("user", user);
    f->dump_string("bucket", bucket);
  }

  static std::list<rgw_cls_usage_log_trim_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_trim_op> ls;
    rgw_cls_usage_log_trim_op m;
    m.start_epoch = 1;
    m.end_epoch = 2;
    m.user = "user";
    m.bucket = "bucket";
    ls.push_back(std::move(m));
    return ls;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_trim_op)

struct cls_rgw_gc_set_entry_op {
  uint32_t expiration_secs;
  cls_rgw_gc_obj_info info;
  cls_rgw_gc_set_entry_op() : expiration_secs(0) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(expiration_secs, bl);
    encode(info, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(expiration_secs, bl);
    decode(info, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_set_entry_op> generate_test_instances();

  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    constexpr size_t expr_secs_overhead = sizeof(__u32); // expiration_seconds_overhead
    return start_overhead + expr_secs_overhead + info.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_gc_set_entry_op)

struct cls_rgw_gc_defer_entry_op {
  uint32_t expiration_secs;
  std::string tag;
  cls_rgw_gc_defer_entry_op() : expiration_secs(0) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(expiration_secs, bl);
    encode(tag, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(expiration_secs, bl);
    decode(tag, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_defer_entry_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_defer_entry_op)

struct cls_rgw_gc_list_op {
  std::string marker;
  uint32_t max;
  bool expired_only;

  cls_rgw_gc_list_op() : max(0), expired_only(true) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(marker, bl);
    encode(max, bl);
    encode(expired_only, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(marker, bl);
    decode(max, bl);
    if (struct_v >= 2) {
      decode(expired_only, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_list_op)

struct cls_rgw_gc_list_ret {
  std::list<cls_rgw_gc_obj_info> entries;
  std::string next_marker;
  bool truncated;

  cls_rgw_gc_list_ret() : truncated(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(entries, bl);
    encode(next_marker, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(entries, bl);
    if (struct_v >= 2)
      decode(next_marker, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_list_ret)

struct cls_rgw_gc_remove_op {
  std::vector<std::string> tags;

  cls_rgw_gc_remove_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tags, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tags, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_remove_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_remove_op)

struct cls_rgw_bi_log_list_op {
  std::string marker;
  uint32_t max;

  cls_rgw_bi_log_list_op() : max(0) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    encode(max, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    decode(max, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_list_op)

struct cls_rgw_bi_log_trim_op {
  std::string start_marker;
  std::string end_marker;

  cls_rgw_bi_log_trim_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(start_marker, bl);
    encode(end_marker, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(start_marker, bl);
    decode(end_marker, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_trim_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_trim_op)

struct cls_rgw_bi_log_list_ret {
  std::list<rgw_bi_log_entry> entries;
  bool truncated;

  cls_rgw_bi_log_list_ret() : truncated(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_list_ret)

struct cls_rgw_lc_get_next_entry_op {
  std::string marker;
  cls_rgw_lc_get_next_entry_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_next_entry_op)

struct cls_rgw_lc_get_next_entry_ret {
  cls_rgw_lc_entry entry;

  cls_rgw_lc_get_next_entry_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_next_entry_ret)

struct cls_rgw_lc_get_entry_op {
  std::string marker;
  cls_rgw_lc_get_entry_op() {}
  cls_rgw_lc_get_entry_op(const std::string& _marker) : marker(_marker) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_entry_op)

struct cls_rgw_lc_get_entry_ret {
  cls_rgw_lc_entry entry;

  cls_rgw_lc_get_entry_ret() {}
  cls_rgw_lc_get_entry_ret(cls_rgw_lc_entry&& _entry)
    : entry(std::move(_entry)) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    if (struct_v < 2) {
      /* there was an unmarked change in the encoding during v1, so
       * if the sender version is v1, try decoding both ways (sorry) */
      ceph::buffer::list::const_iterator save_bl = bl;
      try {
	decode(entry, bl);
      } catch (ceph::buffer::error& e) {
	std::pair<std::string, int> oe;
	bl = save_bl;
	decode(oe, bl);
	entry.bucket = oe.first;
	entry.start_time = 0;
	entry.status = oe.second;
      }
    } else {
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_lc_get_entry_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_entry_ret)

struct cls_rgw_lc_rm_entry_op {
  cls_rgw_lc_entry entry;
  cls_rgw_lc_rm_entry_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_rm_entry_op)

struct cls_rgw_lc_set_entry_op {
  cls_rgw_lc_entry entry;
  cls_rgw_lc_set_entry_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("bucket", entry.bucket);
    f->dump_int("start_time", entry.start_time);
    f->dump_int("status", entry.status);
  }

  static std::list<cls_rgw_lc_set_entry_op> generate_test_instances() {
    std::list<cls_rgw_lc_set_entry_op> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().entry.bucket = "foo";
    ls.back().entry.start_time = 123;
    ls.back().entry.status = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_set_entry_op)

struct cls_rgw_lc_put_head_op {
  cls_rgw_lc_obj_head head;


  cls_rgw_lc_put_head_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(head, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(head, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_put_head_op)

struct cls_rgw_lc_get_head_ret {
  cls_rgw_lc_obj_head head;

  cls_rgw_lc_get_head_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(head, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(head, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_head_ret)

struct cls_rgw_lc_list_entries_op {
  std::string marker;
  uint32_t max_entries = 0;
  uint8_t compat_v{0};

  cls_rgw_lc_list_entries_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode(marker, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    compat_v = struct_v;
    decode(marker, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_list_entries_op)

struct cls_rgw_lc_list_entries_ret {
  std::vector<cls_rgw_lc_entry> entries;
  bool is_truncated{false};
  uint8_t compat_v;

cls_rgw_lc_list_entries_ret(uint8_t compat_v = 3)
  : compat_v(compat_v) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(compat_v, 1, bl);
    if (compat_v <= 2) {
      std::map<std::string, int> oes;
      std::for_each(entries.begin(), entries.end(),
                   [&oes](const cls_rgw_lc_entry& elt)
                     {oes.insert({elt.bucket, elt.status});});
      encode(oes, bl);
    } else {
      encode(entries, bl);
    }
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    compat_v = struct_v;
    if (struct_v <= 2) {
      std::map<std::string, int> oes;
      decode(oes, bl);
      std::for_each(oes.begin(), oes.end(),
		    [this](const std::pair<std::string, int>& oe)
		      {entries.push_back({oe.first, 0 /* start */,
					  uint32_t(oe.second)});});
    } else {
      decode(entries, bl);
    }
    if (struct_v >= 2) {
      decode(is_truncated, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_list_entries_ret)

struct cls_rgw_mp_upload_part_info_update_op {
  std::string part_key;
  RGWUploadPartInfo info;

  cls_rgw_mp_upload_part_info_update_op() {}

  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(part_key, bl);
    encode(info, bl);
    ENCODE_FINISH(bl);
  }

  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(part_key, bl);
    decode(info, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_mp_upload_part_info_update_op> generate_test_instances();
  void dump(Formatter* f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_mp_upload_part_info_update_op)

struct cls_rgw_reshard_add_op {
  cls_rgw_reshard_entry entry;

  // true -> will not overwrite existing entry
  bool create_only {false};

  cls_rgw_reshard_add_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(entry, bl);
    encode(create_only, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(entry, bl);
    create_only = false;
    if (struct_v >= 2) {
      decode(create_only, bl);
    }
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_add_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_add_op)

struct cls_rgw_reshard_list_op {
  uint32_t max{0};
  std::string marker;

  cls_rgw_reshard_list_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_list_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_list_op)


struct cls_rgw_reshard_list_ret {
  std::list<cls_rgw_reshard_entry> entries;
  bool is_truncated{false};

  cls_rgw_reshard_list_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_list_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_list_ret)

struct cls_rgw_reshard_get_op {
  cls_rgw_reshard_entry entry;

  cls_rgw_reshard_get_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_get_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_get_op)

struct cls_rgw_reshard_get_ret {
  cls_rgw_reshard_entry entry;

  cls_rgw_reshard_get_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_get_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_get_ret)

struct cls_rgw_reshard_remove_op {
  std::string tenant;
  std::string bucket_name;
  std::string bucket_id;

  cls_rgw_reshard_remove_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tenant, bl);
    encode(bucket_name, bl);
    encode(bucket_id, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tenant, bl);
    decode(bucket_name, bl);
    decode(bucket_id, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_remove_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_remove_op)

struct cls_rgw_set_bucket_resharding_op  {
  cls_rgw_bucket_instance_entry entry;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_set_bucket_resharding_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_set_bucket_resharding_op)

struct cls_rgw_clear_bucket_resharding_op {
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_clear_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_clear_bucket_resharding_op)

struct cls_rgw_guard_bucket_resharding_op  {
  int ret_err{0};

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(ret_err, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(ret_err, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_guard_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_guard_bucket_resharding_op)

struct cls_rgw_get_bucket_resharding_op  {

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_get_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_get_bucket_resharding_op)

struct cls_rgw_get_bucket_resharding_ret  {
  cls_rgw_bucket_instance_entry new_instance;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(new_instance, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(new_instance, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_get_bucket_resharding_ret>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_get_bucket_resharding_ret)

// OpIssuer types: carry bilog metadata and issue the CLS bucket index op.
// used by with_bilog<CLSRGWOpType>() in rgw_rados.cc to dispatch both the
// in-index CLS operation and (for FIFO buckets) the bilog FIFO write.

// base for CLSRGWCompleteModifyOp — holds all bilog fields and issues the
// cls_rgw_bucket_complete_op() call.
struct CLSRGWCompleteModifyOpBase : cls_rgw_bi_log_related_op {
  CLSRGWCompleteModifyOpBase(bool log_data, cls_rgw_obj_key key_,
                             std::string tag_, const rgw_zone_set* zones_trace_,
                             uint16_t bilog_flags_,
                             RGWModifyOp op_ = CLS_RGW_OP_UNKNOWN) {
    log_op = log_data;
    key = std::move(key_);
    op_tag = std::move(tag_);
    if (zones_trace_) zones_trace = *zones_trace_;
    bilog_flags = bilog_flags_;
    op = op_;
  }
  void complete_op(librados::ObjectWriteOperation& o,
                   const rgw_bucket_entry_ver& ver,
                   const rgw_bucket_dir_entry_meta& dir_meta,
                   const std::list<cls_rgw_obj_key>* remove_objs,
                   const std::string& locator,
                   const rgw_cls_salad_outbox_entry* salad_outbox =
                     nullptr,
                   std::optional<rgw_cls_multipart_publication> multipart =
                     std::nullopt,
                   ceph::buffer::list *salad_reply = nullptr) const;
};

// typed complete-op issuer.
template <RGWModifyOp OpType>
struct CLSRGWCompleteModifyOp : CLSRGWCompleteModifyOpBase {
  template <class... Args>
  explicit CLSRGWCompleteModifyOp(Args&&... args)
    : CLSRGWCompleteModifyOpBase(std::forward<Args>(args)...) { op = OpType; }
};

// base for CLSRGWLinkOLH
struct CLSRGWLinkOLHBase : private cls_rgw_bi_log_related_op {
  CLSRGWLinkOLHBase(bool log_data, cls_rgw_obj_key key_,
                    std::string tag_, const rgw_zone_set* zones_trace_,
                    uint16_t bilog_flags_) {
    log_op = log_data;
    key = std::move(key_);
    op_tag = std::move(tag_);
    if (zones_trace_) zones_trace = *zones_trace_;
    bilog_flags = bilog_flags_;
  }
  static RGWModifyOp get_bilog_op_type(bool delete_marker) {
    return delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH;
  }
  std::string& get_op_tag_ref() { return op_tag; }
  const cls_rgw_bi_log_related_op& get_bilog_op() const { return *this; }

  void link_olh(librados::ObjectWriteOperation& o,
                const ceph::bufferlist& olh_tag,
                bool delete_marker,
                const rgw_bucket_dir_entry_meta* meta,
                uint64_t olh_epoch,
                ceph::real_time unmod_since,
                bool high_precision_time,
                ceph::bufferlist* epoch_out_bl = nullptr,
                const rgw_cls_salad_outbox_entry* salad_outbox =
                  nullptr,
                bool catalog_reply = false) const;
};

// typed OLH-link issuer. DeleteMarkerV selects LINK_OLH vs LINK_OLH_DM.
template <bool DeleteMarkerV>
struct CLSRGWLinkOLH : CLSRGWLinkOLHBase {
  using CLSRGWLinkOLHBase::CLSRGWLinkOLHBase;
  static constexpr RGWModifyOp get_bilog_op_type() {
    return DeleteMarkerV ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH;
  }
};

// issuer for unlink-instance ops. always carries CLS_RGW_OP_UNLINK_INSTANCE.
struct CLSRGWUnlinkInstance : cls_rgw_bi_log_related_op {
  CLSRGWUnlinkInstance(bool log_data, cls_rgw_obj_key key_,
                       std::string tag_, const rgw_zone_set* zones_trace_,
                       uint16_t bilog_flags_) {
    log_op = log_data;
    key = std::move(key_);
    op_tag = std::move(tag_);
    if (zones_trace_) zones_trace = *zones_trace_;
    bilog_flags = bilog_flags_;
    op = CLS_RGW_OP_UNLINK_INSTANCE;
  }
  static constexpr RGWModifyOp get_bilog_op_type() {
    return CLS_RGW_OP_UNLINK_INSTANCE;
  }
  void unlink_instance(librados::ObjectWriteOperation& o,
                       const std::string& olh_tag,
                       uint64_t olh_epoch,
                       ceph::bufferlist* epoch_out_bl = nullptr,
                       const rgw_cls_salad_outbox_entry* salad_outbox =
                         nullptr,
                       bool catalog_reply = false) const;
};

namespace cls::rgw {
struct ClassId {
  static constexpr auto name = "rgw";
};
namespace method {
// Bucket Index
constexpr auto bucket_init_index = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_INIT_INDEX);
constexpr auto bucket_init_index2 = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_INIT_INDEX2);
constexpr auto bucket_init_index_with_generation =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_INIT_INDEX_WITH_GENERATION);
constexpr auto bucket_set_tag_timeout = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SET_TAG_TIMEOUT);
constexpr auto bucket_list = ClsMethod<RdTag, ClassId>(RGW_BUCKET_LIST);
constexpr auto bucket_check_index = ClsMethod<RdTag, ClassId>(RGW_BUCKET_CHECK_INDEX);
constexpr auto bucket_rebuild_index = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_REBUILD_INDEX);
constexpr auto bucket_update_stats = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_UPDATE_STATS);
constexpr auto bucket_prepare_op = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_PREPARE_OP);
constexpr auto bucket_complete_op = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_COMPLETE_OP);
constexpr auto bucket_cancel_multipart_observer =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_CANCEL_MULTIPART_OBSERVER);
constexpr auto bucket_complete_multipart_initialize =
  ClsMethod<RdWrTag, ClassId>("bucket_complete_multipart_initialize");
constexpr auto bucket_complete_multipart_create =
  ClsMethod<RdWrTag, ClassId>("bucket_complete_multipart_create");
constexpr auto bucket_complete_multipart_retire =
  ClsMethod<RdWrTag, ClassId>("bucket_complete_multipart_retire");
constexpr auto bucket_link_olh = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_LINK_OLH);
constexpr auto bucket_unlink_instance = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_UNLINK_INSTANCE);
constexpr auto bucket_read_olh_log = ClsMethod<RdTag, ClassId>(RGW_BUCKET_READ_OLH_LOG);
constexpr auto bucket_trim_olh_log = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_TRIM_OLH_LOG);
constexpr auto bucket_clear_olh = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_CLEAR_OLH);
constexpr auto bucket_refresh_instance = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_REFRESH_INSTANCE);
constexpr auto bucket_salad_outbox_list =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_OUTBOX_LIST);
constexpr auto bucket_salad_outbox_ack =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_OUTBOX_ACK);
constexpr auto bucket_salad_retention_get =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_RETENTION_GET);
constexpr auto bucket_salad_retention_pin =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_RETENTION_PIN);
constexpr auto bucket_salad_retention_advance =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_RETENTION_ADVANCE);
constexpr auto bucket_salad_retention_release =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_RETENTION_RELEASE);
constexpr auto bucket_salad_source_get =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_GET);
constexpr auto bucket_salad_source_retire =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_RETIRE);
constexpr auto bucket_salad_source_work_list =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_WORK_LIST);
constexpr auto bucket_salad_source_work_get =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_WORK_GET);
constexpr auto bucket_salad_source_resolve =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_RESOLVE);
constexpr auto bucket_salad_source_invalidate =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_INVALIDATE);
constexpr auto bucket_salad_source_bind =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_SOURCE_BIND);
constexpr auto bucket_salad_catalog_guard =
  ClsMethod<RdTag, ClassId>(RGW_BUCKET_SALAD_CATALOG_GUARD);
constexpr auto bucket_salad_catalog_transition =
  ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SALAD_CATALOG_TRANSITION);

// Object
constexpr auto obj_remove = ClsMethod<RdWrTag, ClassId>(RGW_OBJ_REMOVE);
constexpr auto obj_store_pg_ver = ClsMethod<WrTag, ClassId>(RGW_OBJ_STORE_PG_VER);
constexpr auto obj_check_attrs_prefix = ClsMethod<RdTag, ClassId>(RGW_OBJ_CHECK_ATTRS_PREFIX);
constexpr auto obj_check_mtime = ClsMethod<RdTag, ClassId>(RGW_OBJ_CHECK_MTIME);

// Bucket Index (BI) / Resharding
constexpr auto bi_get = ClsMethod<RdTag, ClassId>(RGW_BI_GET);
constexpr auto bi_put = ClsMethod<RdWrTag, ClassId>(RGW_BI_PUT);
constexpr auto bi_put_entries = ClsMethod<RdWrTag, ClassId>(RGW_BI_PUT_ENTRIES);
constexpr auto bi_list = ClsMethod<RdTag, ClassId>(RGW_BI_LIST);
constexpr auto reshard_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_LOG_TRIM);
constexpr auto bi_log_list = ClsMethod<RdTag, ClassId>(RGW_BI_LOG_LIST);
constexpr auto bi_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_TRIM);
constexpr auto dir_suggest_changes = ClsMethod<RdWrTag, ClassId>(RGW_DIR_SUGGEST_CHANGES);
constexpr auto bi_log_resync = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_RESYNC);
constexpr auto bi_log_stop = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_STOP);

// Usage Logging
constexpr auto user_usage_log_add = ClsMethod<RdWrTag, ClassId>(RGW_USER_USAGE_LOG_ADD);
constexpr auto user_usage_log_read = ClsMethod<RdTag, ClassId>(RGW_USER_USAGE_LOG_READ);
constexpr auto user_usage_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_USER_USAGE_LOG_TRIM);
constexpr auto usage_log_clear = ClsMethod<WrTag, ClassId>(RGW_USAGE_LOG_CLEAR);

// Garbage Collection
constexpr auto gc_set_entry = ClsMethod<RdWrTag, ClassId>(RGW_GC_SET_ENTRY);
constexpr auto gc_defer_entry = ClsMethod<RdWrTag, ClassId>(RGW_GC_DEFER_ENTRY);
constexpr auto gc_list = ClsMethod<RdTag, ClassId>(RGW_GC_LIST);
constexpr auto gc_remove = ClsMethod<RdWrTag, ClassId>(RGW_GC_REMOVE);

// Lifecycle Bucket List
constexpr auto lc_get_entry = ClsMethod<RdTag, ClassId>(RGW_LC_GET_ENTRY);
constexpr auto lc_set_entry = ClsMethod<RdWrTag, ClassId>(RGW_LC_SET_ENTRY);
constexpr auto lc_rm_entry = ClsMethod<RdWrTag, ClassId>(RGW_LC_RM_ENTRY);
constexpr auto lc_get_next_entry = ClsMethod<RdTag, ClassId>(RGW_LC_GET_NEXT_ENTRY);
constexpr auto lc_put_head = ClsMethod<RdWrTag, ClassId>(RGW_LC_PUT_HEAD);
constexpr auto lc_get_head = ClsMethod<RdTag, ClassId>(RGW_LC_GET_HEAD);
constexpr auto lc_list_entries = ClsMethod<RdTag, ClassId>(RGW_LC_LIST_ENTRIES);

// Multipart
constexpr auto mp_upload_part_info_update = ClsMethod<RdWrTag, ClassId>(RGW_MP_UPLOAD_PART_INFO_UPDATE);

// Resharding
constexpr auto reshard_add = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_ADD);
constexpr auto reshard_list = ClsMethod<RdTag, ClassId>(RGW_RESHARD_LIST);
constexpr auto reshard_get = ClsMethod<RdTag, ClassId>(RGW_RESHARD_GET);
constexpr auto reshard_remove = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_REMOVE);

// Resharding Attribute
constexpr auto set_bucket_resharding = ClsMethod<RdWrTag, ClassId>(RGW_SET_BUCKET_RESHARDING);
constexpr auto clear_bucket_resharding = ClsMethod<RdWrTag, ClassId>(RGW_CLEAR_BUCKET_RESHARDING);
constexpr auto guard_bucket_resharding = ClsMethod<RdTag, ClassId>(RGW_GUARD_BUCKET_RESHARDING);
constexpr auto get_bucket_resharding = ClsMethod<RdTag, ClassId>(RGW_GET_BUCKET_RESHARDING);
}
}
