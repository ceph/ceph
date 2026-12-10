// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_all.hpp>

#include "rgw/rgw_inventory_csv.h"

#include <zlib.h>

#include <string>
#include <vector>

using namespace rgw::inventory;

namespace {

std::string gunzip(const std::string& compressed)
{
  z_stream zs{};
  REQUIRE(inflateInit2(&zs, 15 + 16) == Z_OK);
  zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(compressed.data()));
  zs.avail_in = static_cast<uInt>(compressed.size());

  std::string out;
  char buf[4096];
  int r = Z_OK;
  while (r != Z_STREAM_END) {
    zs.next_out = reinterpret_cast<Bytef*>(buf);
    zs.avail_out = sizeof(buf);
    r = inflate(&zs, Z_NO_FLUSH);
    REQUIRE((r == Z_OK || r == Z_STREAM_END));
    out.append(buf, sizeof(buf) - zs.avail_out);
  }
  inflateEnd(&zs);
  return out;
}

} // anonymous namespace

TEST_CASE("format_iso8601_ms formats UTC timestamps including pre-epoch",
          "[inventory][csv]")
{
  CHECK(format_iso8601_ms(0) == "1970-01-01T00:00:00.000Z");
  // 2026-01-01T13:45:00.123Z
  CHECK(format_iso8601_ms(1767275100123LL) == "2026-01-01T13:45:00.123Z");
  // Pre-epoch negative ms
  CHECK(format_iso8601_ms(-500) == "1969-12-31T23:59:59.500Z");
  CHECK(format_iso8601_ms(-1000) == "1969-12-31T23:59:59.000Z");
}

TEST_CASE("format_csv_row doubles embedded quotes in non-URL-encoded fields",
          "[inventory][csv]")
{
  FieldSelection sel;
  sel.etag = true;
  sel.object_owner = true;

  InventoryEntry e;
  e.bucket = "b";
  e.key = "k";
  e.etag = "\"etag-with-quotes\"";
  e.object_owner = "owner,\"comma\"";

  CHECK(format_csv_row(e, sel) ==
        "\"b\",\"k\",\"\"\"etag-with-quotes\"\"\",\"owner,\"\"comma\"\"\"\n");
}

TEST_CASE("format_csv_row URL-encodes keys and quotes fields", "[inventory][csv]")
{
  FieldSelection sel;
  sel.size = true;
  sel.last_modified = true;
  sel.etag = true;
  sel.storage_class = true;
  sel.is_multipart_uploaded = true;
  sel.checksum_algorithm = true;
  sel.encryption_status = true;

  InventoryEntry e;
  e.bucket = "my-bucket";
  e.key = "dir/hello world \"quoted\"%.txt";
  e.size = 42;
  e.last_modified_ms = 1767275100500LL;
  e.etag = "abc123";
  e.storage_class = "STANDARD";
  e.is_multipart_uploaded = false;
  e.checksum_algorithm = "CRC64NVME";
  e.encryption_status = "SSE-KMS";

  const std::string row = format_csv_row(e, sel);
  CHECK(row ==
        "\"my-bucket\","
        "\"dir/hello%20world%20%22quoted%22%25.txt\","
        "\"42\","
        "\"2026-01-01T13:45:00.500Z\","
        "\"abc123\","
        "\"STANDARD\","
        "\"false\","
        "\"SSE-KMS\","
        "\"CRC64NVME\"\n");
}

TEST_CASE("format_csv_row writes empty quoted strings for null optionals",
          "[inventory][csv]")
{
  FieldSelection sel;
  sel.version_id = sel.is_latest = sel.is_delete_marker = true;
  sel.size = sel.etag = sel.checksum_algorithm = true;

  InventoryEntry e;
  e.bucket = "b";
  e.key = "k";
  e.version_id = "v1";
  e.is_latest = true;
  e.is_delete_marker = true;
  // size, etag, checksum_algorithm are std::nullopt

  CHECK(format_csv_row(e, sel) ==
        "\"b\",\"k\",\"v1\",\"true\",\"true\",\"\",\"\",\"\"\n");
}

TEST_CASE("CsvInventoryWriter compresses valid gzip stream and round-trips",
          "[inventory][csv]")
{
  FieldSelection sel;
  sel.size = true;
  sel.storage_class = true;
  sel.object_owner = true;

  std::string compressed;
  auto writer = CsvInventoryWriter::create(
      sel, [&compressed](const void* data, size_t len) {
        compressed.append(static_cast<const char*>(data), len);
        return 0;
      });
  REQUIRE(writer != nullptr);

  for (int i = 0; i < 50; ++i) {
    InventoryEntry e;
    e.bucket = "src";
    e.key = "prefix/obj " + std::to_string(i);
    e.size = i * 10;
    e.storage_class = "STANDARD";
    e.object_owner = "owner1";
    REQUIRE(writer->append(e) == 0);
  }
  REQUIRE(writer->finish() == 0);
  REQUIRE(writer->finish() == 0);  // idempotent
  CHECK(writer->rows_written() == 50);

  // Gzip magic bytes
  REQUIRE(compressed.size() >= 2);
  CHECK(static_cast<unsigned char>(compressed[0]) == 0x1f);
  CHECK(static_cast<unsigned char>(compressed[1]) == 0x8b);

  const std::string plain = gunzip(compressed);
  CHECK(plain.find("\"src\",\"prefix/obj%200\",\"0\",\"STANDARD\",\"owner1\"\n") == 0);
  CHECK(plain.find("\"src\",\"prefix/obj%2049\",\"490\",\"STANDARD\",\"owner1\"\n") !=
        std::string::npos);
}

TEST_CASE("CsvInventoryWriter produces valid empty gzip for 0 rows",
          "[inventory][csv]")
{
  std::string compressed;
  auto writer = CsvInventoryWriter::create(
      FieldSelection{}, [&compressed](const void* data, size_t len) {
        compressed.append(static_cast<const char*>(data), len);
        return 0;
      });
  REQUIRE(writer != nullptr);
  REQUIRE(writer->finish() == 0);
  CHECK(writer->rows_written() == 0);
  CHECK(gunzip(compressed).empty());
}

TEST_CASE("CsvInventoryWriter handles multi-chunk output exceeding 64 KiB compressed",
          "[inventory][csv]")
{
  FieldSelection sel;
  sel.etag = true;

  std::string compressed;
  int callbacks = 0;
  auto writer = CsvInventoryWriter::create(
      sel, [&](const void* data, size_t len) {
        compressed.append(static_cast<const char*>(data), len);
        ++callbacks;
        return 0;
      });
  REQUIRE(writer != nullptr);

  // Produce incompressible-ish rows so compressed output spans multiple 64 KiB chunks
  uint64_t x = 0x9e3779b97f4a7c15ULL;
  for (int i = 0; i < 4000; ++i) {
    InventoryEntry e;
    e.bucket = "bucket";
    e.key = "k/" + std::to_string(i);
    std::string pseudo;
    pseudo.reserve(48);
    for (int j = 0; j < 6; ++j) {
      x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
      char hex[17];
      std::snprintf(hex, sizeof(hex), "%016llx",
                    static_cast<unsigned long long>(x * 0x2545F4914F6CDD1DULL));
      pseudo.append(hex, 8);
    }
    e.etag = std::move(pseudo);
    REQUIRE(writer->append(e) == 0);
  }
  REQUIRE(writer->finish() == 0);
  CHECK(writer->rows_written() == 4000);
  CHECK(compressed.size() > 65536);
  CHECK(callbacks >= 2);
  const std::string plain = gunzip(compressed);
  CHECK(plain.find("\"bucket\",\"k/0\",") == 0);
  CHECK(plain.find("\"bucket\",\"k/3999\",") != std::string::npos);
}

TEST_CASE("CsvInventoryWriter propagates sink write errors and latches failure on retry",
          "[inventory][csv]")
{
  auto writer = CsvInventoryWriter::create(
      FieldSelection{}, [](const void*, size_t) { return -ENOSPC; });
  REQUIRE(writer != nullptr);
  InventoryEntry e;
  e.bucket = "b";
  e.key = "k";
  // May buffer inside zlib until finish(); finish() must observe -ENOSPC
  int r = writer->append(e);
  if (r == 0) {
    r = writer->finish();
  }
  CHECK(r == -ENOSPC);
  // Subsequent finish() and append() must stay failed, never returning 0
  CHECK(writer->finish() == -EIO);
  CHECK(writer->append(e) == -EIO);
}
