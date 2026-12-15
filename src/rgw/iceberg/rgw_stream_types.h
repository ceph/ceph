// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <list>
#include <string>
#include <string_view>
#include <vector>

#include "include/encoding.h"

namespace ceph { class Formatter; }

namespace rgw::iceberg {

enum class StreamType : uint8_t {
  DEFAULT = 0,
  COMMITTED = 1,
  PENDING = 2,
  BUFFERED = 3,
};

enum class StreamState : uint8_t {
  OPEN = 0,
  FINALIZED = 1,
  COMMITTED = 2,
  ABORTED = 3,
};

const char* stream_type_to_str(StreamType t);
bool stream_type_from_str(std::string_view s, StreamType& out);
const char* stream_state_to_str(StreamState s);

struct SegmentRef {
  uint32_t segno = 0;
  uint64_t first_row = 0;
  uint64_t row_count = 0;
  uint64_t bytes = 0;
  uint64_t last_append_ms = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(segno, bl);
    encode(first_row, bl);
    encode(row_count, bl);
    encode(bytes, bl);
    encode(last_append_ms, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(segno, bl);
    decode(first_row, bl);
    decode(row_count, bl);
    decode(bytes, bl);
    decode(last_append_ms, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<SegmentRef> generate_test_instances();
};
WRITE_CLASS_ENCODER(SegmentRef)

struct StreamRecord {
  std::string stream_id;
  StreamType type = StreamType::COMMITTED;
  StreamState state = StreamState::OPEN;
  std::string table_uuid;
  std::string table_bucket_uuid;
  int32_t schema_id = 0;
  std::string arrow_schema; // Arrow IPC schema message bytes
  std::string writer;       // Principal ARN / identifier
  uint64_t created_ms = 0;
  uint64_t last_activity_ms = 0;
  uint64_t expires_ms = 0;
  uint64_t final_rows = 0;
  std::vector<SegmentRef> segments;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(stream_id, bl);
    encode(static_cast<uint8_t>(type), bl);
    encode(static_cast<uint8_t>(state), bl);
    encode(table_uuid, bl);
    encode(table_bucket_uuid, bl);
    encode(schema_id, bl);
    encode(arrow_schema, bl);
    encode(writer, bl);
    encode(created_ms, bl);
    encode(last_activity_ms, bl);
    encode(expires_ms, bl);
    encode(final_rows, bl);
    encode(segments, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(stream_id, bl);
    uint8_t t = 0;
    uint8_t s = 0;
    decode(t, bl);
    decode(s, bl);
    type = static_cast<StreamType>(t);
    state = static_cast<StreamState>(s);
    decode(table_uuid, bl);
    decode(table_bucket_uuid, bl);
    decode(schema_id, bl);
    decode(arrow_schema, bl);
    decode(writer, bl);
    decode(created_ms, bl);
    decode(last_activity_ms, bl);
    decode(expires_ms, bl);
    decode(final_rows, bl);
    decode(segments, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<StreamRecord> generate_test_instances();
};
WRITE_CLASS_ENCODER(StreamRecord)

// Kept compact (< 64 bytes encoded) so Percolator stores v/<stream_id> inline
// as a short value (< 256 bytes) during every 1PC committed append.
struct VisibleRecord {
  uint64_t rows = 0;
  uint32_t segno = 0;
  uint64_t seg_bytes = 0;
  uint64_t last_append_ms = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rows, bl);
    encode(segno, bl);
    encode(seg_bytes, bl);
    encode(last_append_ms, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rows, bl);
    decode(segno, bl);
    decode(seg_bytes, bl);
    decode(last_append_ms, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<VisibleRecord> generate_test_instances();
};
WRITE_CLASS_ENCODER(VisibleRecord)

struct WatermarkRecord {
  uint64_t flushed_rows = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(flushed_rows, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(flushed_rows, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<WatermarkRecord> generate_test_instances();
};
WRITE_CLASS_ENCODER(WatermarkRecord)

struct FlushStateRecord {
  int64_t last_snapshot_id = -1;
  uint64_t cycles = 0;
  uint32_t num_shards = 8;
  std::string table_bucket_uuid;
  std::string tenant;
  std::string backing_bucket_name;
  std::string account_id;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(last_snapshot_id, bl);
    encode(cycles, bl);
    encode(num_shards, bl);
    encode(table_bucket_uuid, bl);
    encode(tenant, bl);
    encode(backing_bucket_name, bl);
    encode(account_id, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(last_snapshot_id, bl);
    decode(cycles, bl);
    decode(num_shards, bl);
    decode(table_bucket_uuid, bl);
    decode(tenant, bl);
    decode(backing_bucket_name, bl);
    decode(account_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<FlushStateRecord> generate_test_instances();
};
WRITE_CLASS_ENCODER(FlushStateRecord)

struct ReadSessionRecord {
  uint64_t read_ts = 0;
  uint64_t expires_ms = 0;
  std::string principal;
  std::vector<std::string> columns;
  std::string filter;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(read_ts, bl);
    encode(expires_ms, bl);
    encode(principal, bl);
    encode(columns, bl);
    encode(filter, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(read_ts, bl);
    decode(expires_ms, bl);
    decode(principal, bl);
    decode(columns, bl);
    decode(filter, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<ReadSessionRecord> generate_test_instances();
};
WRITE_CLASS_ENCODER(ReadSessionRecord)

// Key & RADOS object naming helpers
std::string stream_shard_oid(std::string_view table_uuid, uint32_t shard);
uint32_t stream_shard_for(std::string_view stream_id, uint32_t num_shards);
std::string stream_segment_oid(std::string_view table_uuid,
                               std::string_view stream_id,
                               uint32_t segno);
std::string read_session_oid(std::string_view table_uuid);

inline std::string stream_record_key(std::string_view stream_id) {
  return "s/" + std::string(stream_id);
}
inline std::string visible_key(std::string_view stream_id) {
  return "v/" + std::string(stream_id);
}
inline std::string watermark_key(std::string_view stream_id) {
  return "w/" + std::string(stream_id);
}
inline std::string flush_state_key() {
  return "f";
}
inline std::string read_session_key(std::string_view session_id) {
  return "r/" + std::string(session_id);
}
inline constexpr const char* STREAMS_ACTIVE_OID = "streams.active";
inline constexpr const char* SEG_XATTR_ROWS = "seg.rows";
inline constexpr const char* SEG_XATTR_BYTES = "seg.bytes";
inline constexpr const char* STREAM_FLUSH_LOCK_NAME = "flush";

} // namespace rgw::iceberg
