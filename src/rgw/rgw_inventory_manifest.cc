// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_inventory_manifest.h"

#include <array>
#include <ctime>
#include <sstream>
#include <string_view>

#include <openssl/evp.h>

#include "common/JSONFormatter.h"
#include "common/ceph_crypto.h"
#include "include/uuid.h"
#include "rgw_hex.h"

using ceph::crypto::MD5;

namespace rgw::inventory {

namespace {

std::string build_parquet_file_schema(const FieldSelection& sel)
{
  std::string s = "message s3.inventory {";
  s += "  required binary bucket (STRING);";
  s += "  required binary key (STRING);";
  if (sel.version_id)
    s += "  optional binary version_id (STRING);";
  if (sel.is_latest)
    s += "  optional boolean is_latest;";
  if (sel.is_delete_marker)
    s += "  optional boolean is_delete_marker;";
  if (sel.size)
    s += "  optional int64 size;";
  if (sel.last_modified)
    s += "  optional int64 last_modified_date (TIMESTAMP(MILLIS,true));";
  if (sel.etag)
    s += "  optional binary e_tag (STRING);";
  if (sel.storage_class)
    s += "  optional binary storage_class (STRING);";
  if (sel.is_multipart_uploaded)
    s += "  optional boolean is_multipart_uploaded;";
  if (sel.replication_status)
    s += "  optional binary replication_status (STRING);";
  if (sel.encryption_status)
    s += "  optional binary encryption_status (STRING);";
  if (sel.object_lock_retain_until_date)
    s += "  optional int64 object_lock_retain_until_date (TIMESTAMP(MILLIS,true));";
  if (sel.object_lock_mode)
    s += "  optional binary object_lock_mode (STRING);";
  if (sel.object_lock_legal_hold_status)
    s += "  optional binary object_lock_legal_hold_status (STRING);";
  if (sel.object_lock_event_hold_status)
    s += "  optional binary object_lock_event_hold_status (STRING);";
  if (sel.object_lock_event_hold_duration)
    s += "  optional int64 object_lock_event_hold_duration;";
  if (sel.intelligent_tiering_access_tier)
    s += "  optional binary intelligent_tiering_access_tier (STRING);";
  if (sel.bucket_key_status)
    s += "  optional binary bucket_key_status (STRING);";
  if (sel.checksum_algorithm)
    s += "  optional binary checksum_algorithm (STRING);";
  if (sel.object_access_control_list)
    s += "  optional binary object_access_control_list (STRING);";
  if (sel.object_owner)
    s += "  optional binary object_owner (STRING);";
  if (sel.lifecycle_expiration_date)
    s += "  optional int64 lifecycle_expiration_date (TIMESTAMP(MILLIS,true));";
  if (sel.intelligent_tiering_reference_date)
    s += "  optional int64 intelligent_tiering_reference_date (TIMESTAMP(MILLIS,true));";
  s += "}";
  return s;
}

std::string build_csv_file_schema(const FieldSelection& sel)
{
  std::string s = "Bucket, Key";
  auto add = [&](bool enabled, const char* name) {
    if (enabled) {
      s += ", ";
      s += name;
    }
  };
  add(sel.version_id, "VersionId");
  add(sel.is_latest, "IsLatest");
  add(sel.is_delete_marker, "IsDeleteMarker");
  add(sel.size, "Size");
  add(sel.last_modified, "LastModifiedDate");
  add(sel.etag, "ETag");
  add(sel.storage_class, "StorageClass");
  add(sel.is_multipart_uploaded, "IsMultipartUploaded");
  add(sel.replication_status, "ReplicationStatus");
  add(sel.encryption_status, "EncryptionStatus");
  add(sel.object_lock_retain_until_date, "ObjectLockRetainUntilDate");
  add(sel.object_lock_mode, "ObjectLockMode");
  add(sel.object_lock_legal_hold_status, "ObjectLockLegalHoldStatus");
  add(sel.object_lock_event_hold_status, "ObjectLockEventHoldStatus");
  add(sel.object_lock_event_hold_duration, "ObjectLockEventHoldDuration");
  add(sel.intelligent_tiering_access_tier, "IntelligentTieringAccessTier");
  add(sel.bucket_key_status, "BucketKeyStatus");
  add(sel.checksum_algorithm, "ChecksumAlgorithm");
  add(sel.object_access_control_list, "ObjectAccessControlList");
  add(sel.object_owner, "ObjectOwner");
  add(sel.lifecycle_expiration_date, "LifecycleExpirationDate");
  add(sel.intelligent_tiering_reference_date, "IntelligentTieringReferenceDate");
  return s;
}

} // anonymous namespace

std::string build_file_schema(const FieldSelection& sel, Format format)
{
  if (format == Format::CSV) {
    return build_csv_file_schema(sel);
  }
  return build_parquet_file_schema(sel);
}

std::string md5_hex(std::string_view s)
{
  MD5 hash;
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  hash.Update(reinterpret_cast<const unsigned char*>(s.data()), s.size());
  std::array<unsigned char, CEPH_CRYPTO_MD5_DIGESTSIZE> digest;
  hash.Final(digest.data());
  return buf_to_hex(digest).data();
}

std::string inventory_config_prefix(const std::string& prefix,
                                    const std::string& source,
                                    const std::string& config_id)
{
  return (prefix.empty() ? "" : prefix + "/") + source + "/" + config_id + "/";
}

std::string inventory_data_key(const std::string& config_prefix, Format format)
{
  uuid_d uuid;
  uuid.generate_random();
  const char* ext = (format == Format::CSV) ? ".csv.gz" : ".parquet";
  return config_prefix + "data/" + uuid.to_string() + ext;
}

std::string inventory_run_prefix(const std::string& config_prefix, time_t now)
{
  std::tm tm_buf{};
  gmtime_r(&now, &tm_buf);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%dT00-00Z/", &tm_buf);
  return config_prefix + buf;
}

void Manifest::dump(ceph::Formatter* f) const
{
  f->dump_string("sourceBucket", source_bucket);
  f->dump_string("destinationBucket", destination_bucket_arn);
  f->dump_string("version", version);
  // AWS writes the timestamp as a string
  f->dump_string("creationTimestamp", std::to_string(creation_timestamp_ms));
  f->dump_string("fileFormat", to_string(file_format));
  f->dump_string("fileSchema", file_schema);
  f->open_array_section("files");
  for (const auto& file : files) {
    f->open_object_section("");
    f->dump_string("key", file.key);
    f->dump_unsigned("size", file.size);
    f->dump_string("MD5checksum", file.md5checksum);
    f->close_section();
  }
  f->close_section();
}

std::string Manifest::to_json() const
{
  ceph::JSONFormatter f(true);
  f.open_object_section("");
  dump(&f);
  f.close_section();
  std::ostringstream oss;
  f.flush(oss);
  return oss.str();
}

} // namespace rgw::inventory
