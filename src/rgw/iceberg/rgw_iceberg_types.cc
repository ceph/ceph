// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_types.h"

#include <chrono>
#include <cstdio>
#include <ctime>
#include <random>

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <fmt/format.h>

#include "rgw_b64.h"

namespace rgw::iceberg {

bool validate_table_bucket_name(std::string_view name, std::string* err) {
  if (name.size() < 3 || name.size() > 63) {
    if (err) *err = "Table bucket name must be between 3 and 63 characters";
    return false;
  }
  auto is_alnum = [](unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
  };
  if (!is_alnum(static_cast<unsigned char>(name.front())) ||
      !is_alnum(static_cast<unsigned char>(name.back()))) {
    if (err) *err = "Table bucket name must start and end with a lowercase letter or digit";
    return false;
  }
  for (unsigned char c : name) {
    if (!is_alnum(c) && c != '-') {
      if (err) *err = "Table bucket name may contain only lowercase letters, digits, and hyphens";
      return false;
    }
  }
  if (name.starts_with("xn--") || name.starts_with("sthree-") ||
      name.ends_with("-s3alias") || name.ends_with("--ol-s3")) {
    if (err) *err = "Table bucket name uses a reserved prefix or suffix";
    return false;
  }
  return true;
}

bool validate_identifier_segment(std::string_view seg, std::string* err) {
  if (seg.empty() || seg.size() > 255) {
    if (err) *err = "Identifier must be between 1 and 255 bytes";
    return false;
  }
  for (unsigned char c : seg) {
    if (c <= 0x1F || c == 0x7F) {
      if (err) *err = "Identifier must not contain control characters";
      return false;
    }
    if (c == '/') {
      if (err) *err = "Identifier must not contain '/'";
      return false;
    }
  }
  return true;
}

bool validate_namespace_levels(const std::vector<std::string>& levels,
                               std::string* err) {
  if (levels.empty()) {
    if (err) *err = "Namespace must have at least one level";
    return false;
  }
  if (levels.size() > 16) {
    if (err) *err = "Namespace nesting exceeds maximum depth (16)";
    return false;
  }
  for (const auto& lvl : levels) {
    if (!validate_identifier_segment(lvl, err)) {
      return false;
    }
  }
  return true;
}

bool validate_table_name(std::string_view name, std::string* err) {
  return validate_identifier_segment(name, err);
}

std::string table_bucket_dir_oid(std::string_view account_id) {
  return fmt::format("tbdir.{}", account_id);
}

std::string table_bucket_catalog_oid(std::string_view table_bucket_uuid) {
  return fmt::format("tb.{}", table_bucket_uuid);
}

std::string table_bucket_key(std::string_view bucket_name) {
  return fmt::format("tb/{}", bucket_name);
}

std::string encode_namespace_key_part(const std::vector<std::string>& levels) {
  std::string out;
  for (size_t i = 0; i < levels.size(); ++i) {
    if (i > 0) out.push_back(NS_SEP);
    out.append(levels[i]);
  }
  return out;
}

std::vector<std::string> decode_namespace_key_part(std::string_view encoded) {
  std::vector<std::string> levels;
  size_t pos = 0;
  while (pos <= encoded.size()) {
    size_t sep = encoded.find(NS_SEP, pos);
    if (sep == std::string_view::npos) {
      levels.emplace_back(encoded.substr(pos));
      break;
    }
    levels.emplace_back(encoded.substr(pos, sep - pos));
    pos = sep + 1;
  }
  return levels;
}

std::string namespace_key(const std::vector<std::string>& levels) {
  return fmt::format("n/{}", encode_namespace_key_part(levels));
}

std::string entity_prefix_for_namespace(const std::vector<std::string>& levels) {
  return fmt::format("e/{}/", encode_namespace_key_part(levels));
}

std::string entity_key(const std::vector<std::string>& levels, std::string_view name) {
  return fmt::format("e/{}/{}", encode_namespace_key_part(levels), name);
}

std::string uuid_index_key(std::string_view table_uuid) {
  return fmt::format("u/{}", table_uuid);
}

std::string masking_policy_key(const std::vector<std::string>& ns_levels,
                               std::string_view policy_name) {
  return fmt::format("mp/{}/{}", encode_namespace_key_part(ns_levels), policy_name);
}

std::string masking_policy_prefix_for_namespace(const std::vector<std::string>& ns_levels) {
  return fmt::format("mp/{}/", encode_namespace_key_part(ns_levels));
}

std::string make_table_bucket_arn(std::string_view partition,
                                  std::string_view region,
                                  std::string_view account_id,
                                  std::string_view bucket_name) {
  const std::string_view part = partition.empty() ? "aws" : partition;
  return fmt::format("arn:{}:s3tables:{}:{}:bucket/{}",
                     part, region, account_id, bucket_name);
}

std::string make_table_arn(std::string_view partition,
                           std::string_view region,
                           std::string_view account_id,
                           std::string_view bucket_name,
                           std::string_view table_uuid) {
  const std::string_view part = partition.empty() ? "aws" : partition;
  return fmt::format("arn:{}:s3tables:{}:{}:bucket/{}/table/{}",
                     part, region, account_id, bucket_name, table_uuid);
}

std::optional<ParsedS3TablesArn> parse_s3tables_arn(std::string_view arn_str) {
  // Format: arn:<partition>:s3tables:<region>:<account>:bucket/<name>[/table/<uuid>]
  if (!arn_str.starts_with("arn:")) {
    return std::nullopt;
  }
  std::string_view rest = arn_str.substr(4);
  auto next_colon = [&]() -> std::optional<std::string_view> {
    size_t pos = rest.find(':');
    if (pos == std::string_view::npos) return std::nullopt;
    auto part = rest.substr(0, pos);
    rest = rest.substr(pos + 1);
    return part;
  };
  auto partition = next_colon();
  auto service = next_colon();
  auto region = next_colon();
  auto account = next_colon();
  if (!partition || !service || !region || !account) {
    return std::nullopt;
  }
  if (*service != "s3tables") {
    return std::nullopt;
  }
  if (!rest.starts_with("bucket/")) {
    return std::nullopt;
  }
  std::string_view resource = rest.substr(7);
  ParsedS3TablesArn parsed;
  parsed.partition = std::string(*partition);
  parsed.region = std::string(*region);
  parsed.account_id = std::string(*account);

  size_t slash = resource.find('/');
  if (slash == std::string_view::npos) {
    if (resource.empty()) return std::nullopt;
    parsed.bucket_name = std::string(resource);
    return parsed;
  }
  parsed.bucket_name = std::string(resource.substr(0, slash));
  std::string_view tail = resource.substr(slash + 1);
  if (!tail.starts_with("table/")) {
    return std::nullopt;
  }
  std::string_view uuid = tail.substr(6);
  if (uuid.empty() || uuid.find('/') != std::string_view::npos) {
    return std::nullopt;
  }
  parsed.table_uuid = std::string(uuid);
  return parsed;
}

bool parse_s3_uri(std::string_view uri, std::string& bucket, std::string& key) {
  constexpr std::string_view schemes[] = {"s3://", "s3a://", "s3n://"};
  std::string_view rest;
  bool matched = false;
  for (auto s : schemes) {
    if (uri.starts_with(s)) {
      rest = uri.substr(s.size());
      matched = true;
      break;
    }
  }
  if (!matched || rest.empty()) {
    return false;
  }
  size_t slash = rest.find('/');
  if (slash == std::string_view::npos) {
    bucket = std::string(rest);
    key.clear();
    return !bucket.empty();
  }
  bucket = std::string(rest.substr(0, slash));
  key = std::string(rest.substr(slash + 1));
  return !bucket.empty();
}

std::string encode_page_token(const PageToken& token) {
  ceph::buffer::list bl;
  ENCODE_START(1, 1, bl);
  encode(token.read_ts, bl);
  encode(token.last_key, bl);
  ENCODE_FINISH(bl);
  std::string b64 = rgw::to_base64(bl.to_str());
  // Convert to URL-safe base64 without padding
  for (char& c : b64) {
    if (c == '+') c = '-';
    else if (c == '/') c = '_';
  }
  while (!b64.empty() && b64.back() == '=') {
    b64.pop_back();
  }
  return b64;
}

std::optional<PageToken> decode_page_token(std::string_view encoded) {
  if (encoded.empty()) {
    return std::nullopt;
  }
  std::string b64(encoded);
  for (char& c : b64) {
    if (c == '-') c = '+';
    else if (c == '_') c = '/';
    else if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
               (c >= '0' && c <= '9') || c == '=')) {
      return std::nullopt;
    }
  }
  while (b64.size() % 4 != 0) {
    b64.push_back('=');
  }
  try {
    std::string raw = rgw::from_base64(b64);
    ceph::buffer::list bl;
    bl.append(raw.data(), raw.size());
    auto it = bl.cbegin();
    PageToken tok;
    DECODE_START(1, it);
    decode(tok.read_ts, it);
    decode(tok.last_key, it);
    DECODE_FINISH(it);
    if (!it.end()) {
      return std::nullopt;
    }
    return tok;
  } catch (...) {
    return std::nullopt;
  }
}

std::string generate_uuid_v4() {
  thread_local boost::uuids::random_generator gen;
  return boost::uuids::to_string(gen());
}

std::string generate_version_token() {
  thread_local std::mt19937_64 rng{std::random_device{}()};
  uint64_t hi = rng();
  uint64_t lo = rng();
  return fmt::format("{:016x}{:016x}", hi, lo);
}

uint64_t now_epoch_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

std::string format_iso8601_ms(uint64_t epoch_ms) {
  time_t secs = static_cast<time_t>(epoch_ms / 1000);
  unsigned ms = static_cast<unsigned>(epoch_ms % 1000);
  struct tm tm_utc{};
  gmtime_r(&secs, &tm_utc);
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%04d-%02d-%02dT%02d:%02d:%02d.%03uZ",
                tm_utc.tm_year + 1900, tm_utc.tm_mon + 1, tm_utc.tm_mday,
                tm_utc.tm_hour, tm_utc.tm_min, tm_utc.tm_sec, ms);
  return std::string(buf);
}

} // namespace rgw::iceberg
