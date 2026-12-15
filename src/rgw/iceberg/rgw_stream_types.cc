// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_stream_types.h"

#include <algorithm>
#include <cstdio>
#include <fmt/format.h>

#include "common/Formatter.h"

namespace rgw::iceberg {

const char* stream_type_to_str(StreamType t) {
  switch (t) {
    case StreamType::DEFAULT:   return "DEFAULT";
    case StreamType::COMMITTED: return "COMMITTED";
    case StreamType::PENDING:   return "PENDING";
    case StreamType::BUFFERED:  return "BUFFERED";
  }
  return "UNKNOWN";
}

bool stream_type_from_str(std::string_view s, StreamType& out) {
  if (s == "DEFAULT" || s == "default") {
    out = StreamType::DEFAULT;
    return true;
  }
  if (s == "COMMITTED" || s == "committed") {
    out = StreamType::COMMITTED;
    return true;
  }
  if (s == "PENDING" || s == "pending") {
    out = StreamType::PENDING;
    return true;
  }
  if (s == "BUFFERED" || s == "buffered") {
    out = StreamType::BUFFERED;
    return true;
  }
  return false;
}

const char* stream_state_to_str(StreamState s) {
  switch (s) {
    case StreamState::OPEN:      return "OPEN";
    case StreamState::FINALIZED: return "FINALIZED";
    case StreamState::COMMITTED: return "COMMITTED";
    case StreamState::ABORTED:   return "ABORTED";
  }
  return "UNKNOWN";
}

void SegmentRef::dump(ceph::Formatter* f) const {
  f->dump_unsigned("segno", segno);
  f->dump_unsigned("first_row", first_row);
  f->dump_unsigned("row_count", row_count);
  f->dump_unsigned("bytes", bytes);
  f->dump_unsigned("last_append_ms", last_append_ms);
}

std::list<SegmentRef> SegmentRef::generate_test_instances() {
  std::list<SegmentRef> o;
  o.emplace_back();
  SegmentRef s;
  s.segno = 3;
  s.first_row = 10000;
  s.row_count = 5000;
  s.bytes = 1048576;
  s.last_append_ms = 1765800000000ULL;
  o.push_back(std::move(s));
  return o;
}

void StreamRecord::dump(ceph::Formatter* f) const {
  f->dump_string("stream_id", stream_id);
  f->dump_string("type", stream_type_to_str(type));
  f->dump_string("state", stream_state_to_str(state));
  f->dump_string("table_uuid", table_uuid);
  f->dump_string("table_bucket_uuid", table_bucket_uuid);
  f->dump_int("schema_id", schema_id);
  f->dump_unsigned("arrow_schema_bytes", arrow_schema.size());
  f->dump_string("writer", writer);
  f->dump_unsigned("created_ms", created_ms);
  f->dump_unsigned("last_activity_ms", last_activity_ms);
  f->dump_unsigned("expires_ms", expires_ms);
  f->dump_unsigned("final_rows", final_rows);
  f->open_array_section("segments");
  for (const auto& seg : segments) {
    f->open_object_section("segment");
    seg.dump(f);
    f->close_section();
  }
  f->close_section();
}

std::list<StreamRecord> StreamRecord::generate_test_instances() {
  std::list<StreamRecord> o;
  o.emplace_back();
  StreamRecord r;
  r.stream_id = "str-001";
  r.type = StreamType::COMMITTED;
  r.state = StreamState::OPEN;
  r.table_uuid = "11111111-2222-3333-4444-555555555555";
  r.table_bucket_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
  r.schema_id = 1;
  r.arrow_schema = "ipc-schema-bytes";
  r.writer = "arn:aws:iam::RGW00000123456789012:root";
  r.created_ms = 1765800000000ULL;
  r.last_activity_ms = 1765800005000ULL;
  r.expires_ms = 1765803600000ULL;
  r.final_rows = 0;
  SegmentRef seg;
  seg.segno = 0;
  seg.first_row = 0;
  seg.row_count = 250;
  seg.bytes = 65536;
  seg.last_append_ms = 1765800005000ULL;
  r.segments.push_back(seg);
  o.push_back(std::move(r));
  return o;
}

void VisibleRecord::dump(ceph::Formatter* f) const {
  f->dump_unsigned("rows", rows);
  f->dump_unsigned("segno", segno);
  f->dump_unsigned("seg_bytes", seg_bytes);
  f->dump_unsigned("last_append_ms", last_append_ms);
}

std::list<VisibleRecord> VisibleRecord::generate_test_instances() {
  std::list<VisibleRecord> o;
  o.emplace_back();
  VisibleRecord v;
  v.rows = 12345;
  v.segno = 2;
  v.seg_bytes = 524288;
  v.last_append_ms = 1765800005000ULL;
  o.push_back(std::move(v));
  return o;
}

void WatermarkRecord::dump(ceph::Formatter* f) const {
  f->dump_unsigned("flushed_rows", flushed_rows);
}

std::list<WatermarkRecord> WatermarkRecord::generate_test_instances() {
  std::list<WatermarkRecord> o;
  o.emplace_back();
  WatermarkRecord w;
  w.flushed_rows = 10000;
  o.push_back(std::move(w));
  return o;
}

void FlushStateRecord::dump(ceph::Formatter* f) const {
  f->dump_int("last_snapshot_id", last_snapshot_id);
  f->dump_unsigned("cycles", cycles);
  f->dump_unsigned("num_shards", num_shards);
  f->dump_string("table_bucket_uuid", table_bucket_uuid);
  f->dump_string("tenant", tenant);
  f->dump_string("backing_bucket_name", backing_bucket_name);
  f->dump_string("account_id", account_id);
}

std::list<FlushStateRecord> FlushStateRecord::generate_test_instances() {
  std::list<FlushStateRecord> o;
  o.emplace_back();
  FlushStateRecord s;
  s.last_snapshot_id = 42;
  s.cycles = 7;
  s.num_shards = 8;
  s.table_bucket_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
  s.tenant = "";
  s.backing_bucket_name = "s3t-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
  s.account_id = "RGW00000123456789012";
  o.push_back(std::move(s));
  return o;
}

void ReadSessionRecord::dump(ceph::Formatter* f) const {
  f->dump_unsigned("read_ts", read_ts);
  f->dump_unsigned("expires_ms", expires_ms);
  f->dump_string("principal", principal);
  f->open_array_section("columns");
  for (const auto& c : columns) {
    f->dump_string("column", c);
  }
  f->close_section();
  f->dump_string("filter", filter);
}

std::list<ReadSessionRecord> ReadSessionRecord::generate_test_instances() {
  std::list<ReadSessionRecord> o;
  o.emplace_back();
  ReadSessionRecord r;
  r.read_ts = 123456789012345ULL;
  r.expires_ms = 1765821600000ULL;
  r.principal = "arn:aws:iam::RGW00000123456789012:root";
  r.columns = {"order_id", "amount"};
  r.filter = "amount > 100.0";
  o.push_back(std::move(r));
  return o;
}

std::string stream_shard_oid(std::string_view table_uuid, uint32_t shard) {
  return fmt::format("st.{}.{}", table_uuid, shard);
}

uint32_t stream_shard_for(std::string_view stream_id, uint32_t num_shards) {
  if (num_shards <= 1) {
    return 0;
  }
  // Portable FNV-1a 64-bit hash so shard assignment is deterministic across platforms/builds.
  uint64_t h = 14695981039346656037ULL;
  for (unsigned char c : stream_id) {
    h ^= static_cast<uint64_t>(c);
    h *= 1099511628211ULL;
  }
  return static_cast<uint32_t>(h % num_shards);
}

std::string stream_segment_oid(std::string_view table_uuid,
                               std::string_view stream_id,
                               uint32_t segno) {
  char hex[16];
  std::snprintf(hex, sizeof(hex), "%08x", segno);
  return fmt::format("seg.{}.{}.{}", table_uuid, stream_id, hex);
}

std::string read_session_oid(std::string_view table_uuid) {
  return fmt::format("rs.{}", table_uuid);
}

} // namespace rgw::iceberg
