// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_MODEL_DATA_H
 #define RGW_SALAD_MODEL_DATA_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace rgw::salad::data {

using byte_count = std::uint64_t;
using object_count = std::int64_t;
using version_epoch = std::uint64_t;
using object_time = std::chrono::sys_time<std::chrono::nanoseconds>;

enum struct bucket_index_kind : std::uint8_t {
  normal,
  indexless
};

enum struct listing_order : std::uint8_t {
  ordered,
  unordered
};

enum struct version_visibility : std::uint8_t {
  hidden,
  current,
  noncurrent
};

enum struct object_kind : std::uint8_t {
  normal,
  delete_marker
};

enum struct object_category : std::uint8_t {
  none,
  main,
  shadow,
  multipart_upload_metadata,
  cloud_tiered,
  multipart_part
};

enum struct restore_status : std::uint8_t {
  none,
  ongoing,
  complete
};

struct owner_identity final {
  std::string id;
  std::string display_name;

  constexpr bool operator==(const owner_identity&) const = default;
};

struct bucket_identity final {
  std::string tenant;
  std::string name;
  std::string instance;

  constexpr bool operator==(const bucket_identity&) const = default;
};

struct metadata_source_scope final {
  std::string cluster_fsid;
  std::string zone_id;

  constexpr bool operator==(const metadata_source_scope&) const = default;
};

struct object_name final {
  bucket_identity bucket;
  std::string name;
  std::string ns;

  constexpr bool operator==(const object_name&) const = default;
};

struct object_identity final {
  bucket_identity bucket;
  std::string name;
  std::string ns;
  std::string instance;

  constexpr bool operator==(const object_identity&) const = default;
};

struct version_clock final {
  std::int64_t pool = -1;
  version_epoch epoch = 0;

  constexpr bool operator==(const version_clock&) const = default;
};

struct version_token final {
  std::string read_version;
  std::string write_version;

  constexpr bool operator==(const version_token&) const = default;
};

struct storage_write_tags final {
  std::vector<std::byte> object_tag;
  std::vector<std::byte> tail_tag;
  std::string write_tag;
  bool synthetic = false;

  constexpr bool operator==(const storage_write_tags&) const = default;
};

struct object_storage_hints final {
  bool atomic = false;
  bool compressed = false;
  bool has_head_data = false;
  bool prefetch_head_data = false;
  byte_count head_data_bytes = 0;

  constexpr bool operator==(const object_storage_hints&) const = default;
};

struct bucket_index_layout final {
  bucket_index_kind kind = bucket_index_kind::normal;
  // Native unsharded layouts are represented by one effective partition.
  std::uint32_t shards = 0;

  constexpr bool operator==(const bucket_index_layout&) const = default;
};

struct object_listing_fields final {
  object_category category = object_category::none;
  byte_count size = 0;
  byte_count accounted_size = 0;
  object_time mtime = {};

  owner_identity owner;
  std::string etag;
  std::string content_type;
  std::string storage_class;
  std::string user_data;

  bool appendable = false;
  restore_status restore = restore_status::none;
  std::optional<object_time> restore_expiry;

  constexpr bool operator==(const object_listing_fields&) const = default;
};

struct object_version_record final {
  object_identity object;
  version_visibility visibility = version_visibility::hidden;
  object_kind kind = object_kind::normal;
  bool exists = false;

  object_listing_fields listing;
  version_epoch epoch = 0;

  constexpr bool operator==(const object_version_record&) const = default;
};

struct object_storage_state final {
  object_identity object;
  version_clock storage_version;
  version_token version;
  storage_write_tags tags;
  object_storage_hints hints;
  std::uint32_t source_zone = 0;
  std::uint64_t placement_group_version = 0;

  constexpr bool operator==(const object_storage_state&) const = default;
};

struct object_attr final {
  std::string name;
  std::vector<std::byte> value;

  constexpr bool operator==(const object_attr&) const = default;
};

struct object_metadata_record final {
  object_version_record version;
  object_storage_state storage;
  std::vector<object_attr> attrs;
  std::optional<std::uint32_t> multipart_parts_count;

  constexpr bool operator==(const object_metadata_record&) const = default;
};

struct object_current_pointer final {
  object_name object;
  std::string current_instance;
  object_kind kind = object_kind::normal;
  version_epoch epoch = 0;

  constexpr bool operator==(const object_current_pointer&) const = default;
};

struct bucket_index_entry final {
  object_identity object;
  // Version listings order newer epochs before older epochs for the same name.
  version_epoch epoch = 0;
  bool exists = false;
  version_visibility visibility = version_visibility::hidden;
  object_kind kind = object_kind::normal;
  bool common_prefix = false;

  object_listing_fields listing;

  constexpr bool operator==(const bucket_index_entry&) const = default;
};

struct object_list_cursor final {
  std::string name = {};
  std::string instance = {};
  bool exact_instance = false;
  std::optional<version_epoch> epoch = std::nullopt;

  constexpr bool operator==(const object_list_cursor&) const = default;
};

struct object_list_request final {
  bucket_identity bucket;
  std::string prefix;
  std::string delimiter;
  object_list_cursor marker;
  object_list_cursor end_marker;
  object_list_cursor continuation;
  std::string start_after;
  std::string ns;
  bool enforce_ns = true;
  bool include_versions = false;
  listing_order order = listing_order::ordered;
  // No value means unbounded; a non-positive value requests an empty page.
  std::optional<object_count> limit;
};

struct object_list_query final {
  bucket_identity bucket;
  std::string prefix;
  std::string delimiter;
  object_list_cursor marker;
  object_list_cursor end_marker;
  std::string ns;
  bool enforce_ns = true;
  bool include_versions = false;
  listing_order order = listing_order::ordered;
  // No value means unbounded; a non-positive value requests an empty page.
  std::optional<object_count> limit;
};

struct common_prefix final {
  std::string prefix;

  constexpr bool operator==(const common_prefix&) const = default;
};

struct object_list_page final {
  std::vector<bucket_index_entry> objects;
  std::vector<common_prefix> common_prefixes;
  bool truncated = false;
  object_list_cursor next_marker;

  constexpr bool operator==(const object_list_page&) const = default;
};

} // namespace rgw::salad::data

#endif // RGW_SALAD_MODEL_DATA_H
