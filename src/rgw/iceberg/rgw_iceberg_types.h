// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "include/encoding.h"
#include "rgw_basic_types.h"

namespace rgw::iceberg {

static constexpr char NS_SEP = '\x1f';
static constexpr const char* BACKING_BUCKET_PREFIX = "s3t-";
static constexpr const char* RGW_ATTR_S3TABLES_MANAGED = "user.rgw.s3tables.managed";

enum class EntityKind : uint8_t {
  TABLE = 1,
  VIEW = 2,
};

struct TableBucketRecord {
  std::string table_bucket_uuid;
  std::string name;
  std::string account_id;
  std::string tenant;
  rgw_owner owner;
  std::string backing_bucket_name;
  std::string arn;
  std::string policy_json;
  uint64_t created_at_ms = 0;
  uint64_t updated_at_ms = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(table_bucket_uuid, bl);
    encode(name, bl);
    encode(account_id, bl);
    encode(tenant, bl);
    const uint8_t owner_is_account = std::holds_alternative<rgw_account_id>(owner) ? 1 : 0;
    encode(owner_is_account, bl);
    if (owner_is_account) {
      encode(std::get<rgw_account_id>(owner), bl);
    } else {
      encode(std::get<rgw_user>(owner), bl);
    }
    encode(backing_bucket_name, bl);
    encode(arn, bl);
    encode(policy_json, bl);
    encode(created_at_ms, bl);
    encode(updated_at_ms, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(table_bucket_uuid, bl);
    decode(name, bl);
    decode(account_id, bl);
    decode(tenant, bl);
    uint8_t owner_is_account = 0;
    decode(owner_is_account, bl);
    if (owner_is_account) {
      rgw_account_id acct;
      decode(acct, bl);
      owner = std::move(acct);
    } else {
      rgw_user u;
      decode(u, bl);
      owner = std::move(u);
    }
    decode(backing_bucket_name, bl);
    decode(arn, bl);
    decode(policy_json, bl);
    decode(created_at_ms, bl);
    decode(updated_at_ms, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(TableBucketRecord)

struct NamespaceRecord {
  std::vector<std::string> levels;
  std::string namespace_id;
  std::map<std::string, std::string> properties;
  std::string owner_account_id;
  uint64_t created_at_ms = 0;
  uint64_t updated_at_ms = 0;
  std::string table_bucket_uuid;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(levels, bl);
    encode(namespace_id, bl);
    encode(properties, bl);
    encode(owner_account_id, bl);
    encode(created_at_ms, bl);
    encode(updated_at_ms, bl);
    encode(table_bucket_uuid, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(levels, bl);
    decode(namespace_id, bl);
    decode(properties, bl);
    decode(owner_account_id, bl);
    decode(created_at_ms, bl);
    decode(updated_at_ms, bl);
    if (struct_v >= 2) {
      decode(table_bucket_uuid, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(NamespaceRecord)

struct EntityRecord {
  EntityKind kind = EntityKind::TABLE;
  std::string table_uuid;
  std::string table_arn;
  std::string warehouse_location;
  std::string metadata_location;
  std::string prev_metadata_location;
  std::string version_token;
  std::string format = "ICEBERG";
  int32_t format_version = 2;
  std::string policy_json;
  uint64_t created_at_ms = 0;
  uint64_t updated_at_ms = 0;
  uint64_t commit_seq = 0;
  std::string namespace_id;
  std::string table_bucket_uuid;
  std::string cls_policy_json;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    uint8_t k = static_cast<uint8_t>(kind);
    encode(k, bl);
    encode(table_uuid, bl);
    encode(table_arn, bl);
    encode(warehouse_location, bl);
    encode(metadata_location, bl);
    encode(prev_metadata_location, bl);
    encode(version_token, bl);
    encode(format, bl);
    encode(format_version, bl);
    encode(policy_json, bl);
    encode(created_at_ms, bl);
    encode(updated_at_ms, bl);
    encode(commit_seq, bl);
    encode(namespace_id, bl);
    encode(table_bucket_uuid, bl);
    encode(cls_policy_json, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    uint8_t k = 1;
    decode(k, bl);
    kind = static_cast<EntityKind>(k);
    decode(table_uuid, bl);
    decode(table_arn, bl);
    decode(warehouse_location, bl);
    decode(metadata_location, bl);
    decode(prev_metadata_location, bl);
    decode(version_token, bl);
    decode(format, bl);
    decode(format_version, bl);
    decode(policy_json, bl);
    decode(created_at_ms, bl);
    decode(updated_at_ms, bl);
    decode(commit_seq, bl);
    if (struct_v >= 2) {
      decode(namespace_id, bl);
      decode(table_bucket_uuid, bl);
    }
    if (struct_v >= 3) {
      decode(cls_policy_json, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(EntityRecord)

struct EntityUuidIndex {
  EntityKind kind = EntityKind::TABLE;
  std::vector<std::string> ns_levels;
  std::string name;
  std::string table_bucket_uuid;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    uint8_t k = static_cast<uint8_t>(kind);
    encode(k, bl);
    encode(ns_levels, bl);
    encode(name, bl);
    encode(table_bucket_uuid, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    uint8_t k = 1;
    decode(k, bl);
    kind = static_cast<EntityKind>(k);
    decode(ns_levels, bl);
    decode(name, bl);
    decode(table_bucket_uuid, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(EntityUuidIndex)

struct MaskingPolicyRecord {
  std::vector<std::string> ns_levels; // empty => table-bucket scope
  std::string name;
  std::string param_name;
  std::string param_type;
  std::string return_type;
  std::string body_expr;
  std::string created_by;
  uint64_t created_at_ms = 0;
  uint64_t updated_at_ms = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(ns_levels, bl);
    encode(name, bl);
    encode(param_name, bl);
    encode(param_type, bl);
    encode(return_type, bl);
    encode(body_expr, bl);
    encode(created_by, bl);
    encode(created_at_ms, bl);
    encode(updated_at_ms, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(ns_levels, bl);
    decode(name, bl);
    decode(param_name, bl);
    decode(param_type, bl);
    decode(return_type, bl);
    decode(body_expr, bl);
    decode(created_by, bl);
    decode(created_at_ms, bl);
    decode(updated_at_ms, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(MaskingPolicyRecord)

struct GcState {
  uint64_t safe_point_ts = 0;
  uint64_t last_run_epoch_ms = 0;
  uint64_t total_versions_removed = 0;
  uint64_t last_objects_scanned = 0;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(safe_point_ts, bl);
    encode(last_run_epoch_ms, bl);
    encode(total_versions_removed, bl);
    encode(last_objects_scanned, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(safe_point_ts, bl);
    decode(last_run_epoch_ms, bl);
    decode(total_versions_removed, bl);
    decode(last_objects_scanned, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(GcState)

struct ParsedS3TablesArn {
  std::string partition;
  std::string region;
  std::string account_id;
  std::string bucket_name;
  std::optional<std::string> table_uuid;
};

struct PageToken {
  uint64_t read_ts = 0;
  std::string last_key;
};

// Validation helpers
bool validate_table_bucket_name(std::string_view name, std::string* err = nullptr);
bool validate_identifier_segment(std::string_view seg, std::string* err = nullptr);
bool validate_namespace_levels(const std::vector<std::string>& levels,
                               std::string* err = nullptr);
bool validate_table_name(std::string_view name, std::string* err = nullptr);

// RADOS object and key formatting helpers
std::string table_bucket_dir_oid(std::string_view account_id);
std::string table_bucket_catalog_oid(std::string_view table_bucket_uuid);
std::string table_bucket_key(std::string_view bucket_name);
std::string encode_namespace_key_part(const std::vector<std::string>& levels);
std::vector<std::string> decode_namespace_key_part(std::string_view encoded);
std::string namespace_key(const std::vector<std::string>& levels);
std::string entity_prefix_for_namespace(const std::vector<std::string>& levels);
std::string entity_key(const std::vector<std::string>& levels, std::string_view name);
std::string uuid_index_key(std::string_view table_uuid);
std::string masking_policy_key(const std::vector<std::string>& ns_levels,
                               std::string_view policy_name);
std::string masking_policy_prefix_for_namespace(const std::vector<std::string>& ns_levels);

// S3 Tables ARN formatting & parsing
std::string make_table_bucket_arn(std::string_view partition,
                                  std::string_view region,
                                  std::string_view account_id,
                                  std::string_view bucket_name);
std::string make_table_arn(std::string_view partition,
                           std::string_view region,
                           std::string_view account_id,
                           std::string_view bucket_name,
                           std::string_view table_uuid);
std::optional<ParsedS3TablesArn> parse_s3tables_arn(std::string_view arn_str);

// Managed location parsing: s3://<bucket>/<key...>
bool parse_s3_uri(std::string_view uri, std::string& bucket, std::string& key);

// Page token codec (base64url)
std::string encode_page_token(const PageToken& token);
std::optional<PageToken> decode_page_token(std::string_view encoded);

// UUID v4 / random token / timestamp helpers
std::string generate_uuid_v4();
std::string generate_version_token();
uint64_t now_epoch_ms();
std::string format_iso8601_ms(uint64_t epoch_ms);

// Serialization wrappers to/from Percolator std::string values
template <typename T>
std::string serialize_record(const T& rec) {
  ceph::buffer::list bl;
  rec.encode(bl);
  return bl.to_str();
}

template <typename T>
bool deserialize_record(std::string_view data, T& out) {
  try {
    ceph::buffer::list bl;
    bl.append(data.data(), data.size());
    auto it = bl.cbegin();
    out.decode(it);
    return true;
  } catch (const ceph::buffer::error&) {
    return false;
  }
}

} // namespace rgw::iceberg
