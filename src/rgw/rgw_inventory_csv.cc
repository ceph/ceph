// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_inventory_csv.h"

#include <errno.h>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <ctime>
#include <limits>
#include <string_view>

#include "rgw_common.h"

namespace rgw::inventory {

std::string format_iso8601_ms(int64_t epoch_ms)
{
  int64_t secs = epoch_ms / 1000;
  int64_t millis = epoch_ms % 1000;
  if (millis < 0) {
    millis += 1000;
    --secs;
  }
  const time_t t = static_cast<time_t>(secs);
  std::tm tm_buf{};
  gmtime_r(&t, &tm_buf);
  char buf[80];
  std::snprintf(buf, sizeof(buf),
                "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ",
                tm_buf.tm_year + 1900,
                tm_buf.tm_mon + 1,
                tm_buf.tm_mday,
                tm_buf.tm_hour,
                tm_buf.tm_min,
                tm_buf.tm_sec,
                static_cast<int>(millis));
  return std::string(buf);
}

namespace {

void append_csv_quoted(std::string& out, std::string_view val, bool first)
{
  if (!first) {
    out.push_back(',');
  }
  out.push_back('"');
  for (char c : val) {
    if (c == '"') {
      out.push_back('"');
    }
    out.push_back(c);
  }
  out.push_back('"');
}

void append_opt_str(std::string& out, const std::optional<std::string>& v)
{
  if (v) {
    append_csv_quoted(out, *v, false);
  } else {
    append_csv_quoted(out, "", false);
  }
}

void append_opt_bool(std::string& out, const std::optional<bool>& v)
{
  if (v) {
    append_csv_quoted(out, *v ? "true" : "false", false);
  } else {
    append_csv_quoted(out, "", false);
  }
}

void append_opt_i64(std::string& out, const std::optional<int64_t>& v)
{
  if (v) {
    append_csv_quoted(out, std::to_string(*v), false);
  } else {
    append_csv_quoted(out, "", false);
  }
}

void append_opt_ts(std::string& out, const std::optional<int64_t>& v)
{
  if (v) {
    append_csv_quoted(out, format_iso8601_ms(*v), false);
  } else {
    append_csv_quoted(out, "", false);
  }
}

} // anonymous namespace

std::string format_csv_row(const InventoryEntry& e, const FieldSelection& sel)
{
  std::string out;
  out.reserve(256);
  append_csv_quoted(out, e.bucket, true);
  // AWS S3 Inventory CSV URL-encodes the object key (preserving '/')
  append_csv_quoted(out, url_encode(e.key, /*encode_slash=*/false), false);

  if (sel.version_id) {
    append_opt_str(out, e.version_id);
  }
  if (sel.is_latest) {
    append_opt_bool(out, e.is_latest);
  }
  if (sel.is_delete_marker) {
    append_opt_bool(out, e.is_delete_marker);
  }
  if (sel.size) {
    append_opt_i64(out, e.size);
  }
  if (sel.last_modified) {
    append_opt_ts(out, e.last_modified_ms);
  }
  if (sel.etag) {
    append_opt_str(out, e.etag);
  }
  if (sel.storage_class) {
    append_opt_str(out, e.storage_class);
  }
  if (sel.is_multipart_uploaded) {
    append_opt_bool(out, e.is_multipart_uploaded);
  }
  if (sel.replication_status) {
    append_opt_str(out, e.replication_status);
  }
  if (sel.encryption_status) {
    append_opt_str(out, e.encryption_status);
  }
  if (sel.object_lock_retain_until_date) {
    append_opt_ts(out, e.object_lock_retain_until_date_ms);
  }
  if (sel.object_lock_mode) {
    append_opt_str(out, e.object_lock_mode);
  }
  if (sel.object_lock_legal_hold_status) {
    append_opt_str(out, e.object_lock_legal_hold_status);
  }
  if (sel.object_lock_event_hold_status) {
    append_opt_str(out, e.object_lock_event_hold_status);
  }
  if (sel.object_lock_event_hold_duration) {
    append_opt_i64(out, e.object_lock_event_hold_duration);
  }
  if (sel.intelligent_tiering_access_tier) {
    append_opt_str(out, e.intelligent_tiering_access_tier);
  }
  if (sel.bucket_key_status) {
    append_opt_str(out, e.bucket_key_status);
  }
  if (sel.checksum_algorithm) {
    append_opt_str(out, e.checksum_algorithm);
  }
  if (sel.object_access_control_list) {
    append_opt_str(out, e.object_access_control_list);
  }
  if (sel.object_owner) {
    append_opt_str(out, e.object_owner);
  }
  if (sel.lifecycle_expiration_date) {
    append_opt_ts(out, e.lifecycle_expiration_date_ms);
  }
  if (sel.intelligent_tiering_reference_date) {
    append_opt_ts(out, e.intelligent_tiering_reference_date_ms);
  }
  out.push_back('\n');
  return out;
}

struct CsvInventoryWriter::Impl {
  z_stream zs{};
  bool zs_init = false;
  std::array<unsigned char, 65536> out_buf{};

  ~Impl() {
    if (zs_init) {
      deflateEnd(&zs);
    }
  }
};

CsvInventoryWriter::CsvInventoryWriter(const FieldSelection& sel,
                                       WriteCallback write_cb)
  : impl_(std::make_unique<Impl>()), sel_(sel), write_cb_(std::move(write_cb))
{
}

CsvInventoryWriter::~CsvInventoryWriter() = default;

std::unique_ptr<CsvInventoryWriter> CsvInventoryWriter::create(
    const FieldSelection& sel, WriteCallback write_cb)
{
  if (!write_cb) {
    return nullptr;
  }
  std::unique_ptr<CsvInventoryWriter> w(
      new CsvInventoryWriter(sel, std::move(write_cb)));
  // windowBits = 15 + 16 selects gzip framing
  int r = deflateInit2(&w->impl_->zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED,
                       15 + 16, 8, Z_DEFAULT_STRATEGY);
  if (r != Z_OK) {
    return nullptr;
  }
  w->impl_->zs_init = true;
  return w;
}

int CsvInventoryWriter::compress_bytes(const void* data, size_t len,
                                       int flush_mode)
{
  auto& zs = impl_->zs;
  const auto* ptr = static_cast<const unsigned char*>(data);
  size_t remaining = len;
  constexpr size_t kMaxChunk = std::numeric_limits<uInt>::max();

  do {
    const size_t chunk = std::min(remaining, kMaxChunk);
    remaining -= chunk;
    const int step_flush = (remaining == 0) ? flush_mode : Z_NO_FLUSH;

    zs.next_in = const_cast<Bytef*>(ptr);
    zs.avail_in = static_cast<uInt>(chunk);
    ptr += chunk;

    int r = Z_OK;
    do {
      zs.next_out = impl_->out_buf.data();
      zs.avail_out = static_cast<uInt>(impl_->out_buf.size());
      r = deflate(&zs, step_flush);
      if (r != Z_OK && r != Z_STREAM_END) {
        failed_ = true;
        return -EIO;
      }
      const size_t have = impl_->out_buf.size() - zs.avail_out;
      if (have > 0) {
        int wr = write_cb_(impl_->out_buf.data(), have);
        if (wr < 0) {
          failed_ = true;
          return wr;
        }
      }
      if (step_flush == Z_FINISH && r == Z_STREAM_END) {
        break;
      }
    } while (zs.avail_out == 0 || (step_flush == Z_FINISH && zs.avail_in > 0));

    if (step_flush == Z_FINISH && r != Z_STREAM_END) {
      failed_ = true;
      return -EIO;
    }
  } while (remaining > 0);

  return 0;
}

int CsvInventoryWriter::append(const InventoryEntry& e)
{
  if (failed_) {
    return -EIO;
  }
  if (finished_) {
    return -EINVAL;
  }
  const std::string row = format_csv_row(e, sel_);
  int r = compress_bytes(row.data(), row.size(), Z_NO_FLUSH);
  if (r < 0) {
    return r;
  }
  ++total_rows_;
  return 0;
}

int CsvInventoryWriter::finish()
{
  if (failed_) {
    return -EIO;
  }
  if (finished_) {
    return 0;
  }
  int r = compress_bytes(nullptr, 0, Z_FINISH);
  if (r < 0) {
    return r;
  }
  finished_ = true;
  return 0;
}

} // namespace rgw::inventory
