// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace rgw::inventory {

// One row per object (or object version when IncludedObjectVersions=All).
struct InventoryEntry {
  std::string bucket;
  std::string key;
  std::optional<std::string> version_id;
  std::optional<bool> is_latest;
  std::optional<bool> is_delete_marker;
  std::optional<int64_t> size;
  std::optional<int64_t> last_modified_ms;   // epoch millis
  std::optional<std::string> etag;
  std::optional<std::string> storage_class;
  std::optional<bool> is_multipart_uploaded;
  std::optional<std::string> replication_status;
  std::optional<std::string> encryption_status;
  std::optional<int64_t> object_lock_retain_until_date_ms;  // epoch millis
  std::optional<std::string> object_lock_mode;
  std::optional<std::string> object_lock_legal_hold_status;
  std::optional<std::string> object_lock_event_hold_status;
  std::optional<int64_t> object_lock_event_hold_duration;
  std::optional<std::string> intelligent_tiering_access_tier;
  std::optional<std::string> bucket_key_status;
  std::optional<std::string> checksum_algorithm;
  std::optional<std::string> object_access_control_list;
  std::optional<std::string> object_owner;
  std::optional<int64_t> lifecycle_expiration_date_ms;  // epoch millis
  std::optional<int64_t> intelligent_tiering_reference_date_ms;  // epoch millis
};

// Columns selected for an inventory report (version columns + 19 AWS
// InventoryOptionalField values).
struct FieldSelection {
  bool version_id = false;
  bool is_latest = false;
  bool is_delete_marker = false;
  bool size = false;
  bool last_modified = false;
  bool etag = false;
  bool storage_class = false;
  bool is_multipart_uploaded = false;
  bool replication_status = false;
  bool encryption_status = false;
  bool object_lock_retain_until_date = false;
  bool object_lock_mode = false;
  bool object_lock_legal_hold_status = false;
  bool object_lock_event_hold_status = false;
  bool object_lock_event_hold_duration = false;
  bool intelligent_tiering_access_tier = false;
  bool bucket_key_status = false;
  bool checksum_algorithm = false;
  bool object_access_control_list = false;
  bool object_owner = false;
  bool lifecycle_expiration_date = false;
  bool intelligent_tiering_reference_date = false;

  // True if any selected field requires reading per-object xattrs beyond
  // what is already present in rgw_bucket_dir_entry.
  bool needs_object_stat(bool lc_has_tag_rules = false) const {
    return replication_status ||
           encryption_status ||
           object_lock_retain_until_date ||
           object_lock_mode ||
           object_lock_legal_hold_status ||
           bucket_key_status ||
           checksum_algorithm ||
           object_access_control_list ||
           (lifecycle_expiration_date && lc_has_tag_rules);
  }
};

} // namespace rgw::inventory
