// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "rgw_inventory_types.h"

namespace rgw::inventory {

// Format epoch milliseconds as ISO-8601 UTC ("YYYY-MM-DDTHH:MM:SS.MMMZ").
std::string format_iso8601_ms(int64_t epoch_ms);

// Format a single InventoryEntry as an RFC 4180 CSV line (including trailing
// '\n') matching AWS S3 Inventory CSV conventions (URL-encoded key, quoted
// fields, empty quoted strings for null optional fields).
std::string format_csv_row(const InventoryEntry& e, const FieldSelection& sel);

// Streaming gzip-compressed CSV writer for AWS S3 Inventory reports.
// Pushes compressed chunks to `write_cb` as rows are appended.
class CsvInventoryWriter {
public:
  // Callback receiving compressed bytes. Must return 0 on success or a
  // negative errno on failure.
  using WriteCallback = std::function<int(const void* data, size_t len)>;

  static std::unique_ptr<CsvInventoryWriter> create(
      const FieldSelection& sel, WriteCallback write_cb);

  ~CsvInventoryWriter();

  CsvInventoryWriter(const CsvInventoryWriter&) = delete;
  CsvInventoryWriter& operator=(const CsvInventoryWriter&) = delete;

  // Append one inventory row. Returns 0 on success or negative errno.
  int append(const InventoryEntry& e);

  // Flush and finalize the gzip stream. Returns 0 on success or negative errno.
  int finish();

  int64_t rows_written() const { return total_rows_; }

private:
  struct Impl;
  CsvInventoryWriter(const FieldSelection& sel, WriteCallback write_cb);

  int compress_bytes(const void* data, size_t len, int flush_mode);

  std::unique_ptr<Impl> impl_;
  FieldSelection sel_;
  WriteCallback write_cb_;
  int64_t total_rows_ = 0;
  bool finished_ = false;
  bool failed_ = false;
};

} // namespace rgw::inventory
