// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <memory>

#include <arrow/result.h>
#include <arrow/status.h>

#include "rgw_inventory_types.h"

namespace arrow {
class Schema;
namespace io { class OutputStream; }
}

namespace rgw::inventory {

// column names and types follow the AWS S3 Inventory parquet schema
std::shared_ptr<arrow::Schema> build_inventory_schema(const FieldSelection& sel);

// Writes inventory rows as parquet into the given sink. If the writer is
// destroyed without a successful close(), or close() fails, the sink is
// aborted.
//
// Arrow threads are disabled: this runs in the lc worker coroutine and
// RGWOutputStream must only be used with that coroutine's yield context.
class ParquetInventoryWriter {
public:
  static arrow::Result<std::unique_ptr<ParquetInventoryWriter>> Open(
      std::shared_ptr<arrow::io::OutputStream> sink,
      const FieldSelection& sel,
      int64_t row_group_size = 10000);
  ~ParquetInventoryWriter();

  ParquetInventoryWriter(const ParquetInventoryWriter&) = delete;
  ParquetInventoryWriter& operator=(const ParquetInventoryWriter&) = delete;

  arrow::Status append(const InventoryEntry& e);

  // writes the footer and closes the sink
  arrow::Status close();

  void abort() noexcept;

  int64_t rows_written() const { return total_rows_; }

private:
  ParquetInventoryWriter(const FieldSelection& sel, int64_t row_group_size);
  arrow::Status flush_row_group();

  enum class State { Open, Closed, Aborted };

  struct Impl;
  std::unique_ptr<Impl> impl_;
  FieldSelection sel_;
  int64_t row_group_size_;
  int64_t total_rows_ = 0;
  State state_ = State::Open;
};

} // namespace rgw::inventory
