// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <list>
#include <memory>
#include <string>
#include <vector>
#include <cstdint>
#include <expected>
#include <optional>
#include <functional>
#include <string_view>

#include <boost/asio/any_io_executor.hpp>
#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "cls/version/cls_version_types.h"
#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "common/tracer.h"
#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "rgw_basic_types.h"
#include "rgw_cksum.h"
#include "rgw_common.h"
#include "rgw_compression_types.h"
#include "rgw_data_processor.h"
#include "rgw_mutation.h"
#include "rgw_multipart_listing.h"
#include "rgw_req_context.h"

class Aio;
class ACLOwner;
class DoutPrefixProvider;
class RGWRados;
class RGWMPObj;
class RGWObjectCtx;
struct RGWBucketInfo;
struct rgw_obj_key;
struct rgw_placement_rule;

namespace rgw::putobj {
class MultipartObjectProcessor;
}

namespace rgw::multipart {

inline constexpr char metadata_reservation_attribute[] = RGW_ATTR_PREFIX "multipart.reservation";
inline constexpr char metadata_reservation_value = '\1';

// Allocate an unusable, empty metadata object and return its committed native incarnation.
[[nodiscard]] auto reserve_multipart_metadata(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const RGWMPObj& upload, optional_yield y) noexcept -> std::expected<obj_version, int>;

namespace detail {
struct multipart_metadata_lock_state;
struct multipart_part_write_state;
}

// Own and renew the exclusive lock which serializes final multipart actions:
class multipart_metadata_lock final {
  std::unique_ptr<detail::multipart_metadata_lock_state> state;

public:
  multipart_metadata_lock(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    const RGWBucketInfo& bucket,
    const rgw_obj& metadata,
    std::string lock_name,
    boost::asio::any_io_executor executor,
    optional_yield y);
  multipart_metadata_lock(multipart_metadata_lock&&) noexcept;
  multipart_metadata_lock(const multipart_metadata_lock&) = delete;

  ~multipart_metadata_lock();

  multipart_metadata_lock& operator=(multipart_metadata_lock&&) = delete;
  multipart_metadata_lock& operator=(const multipart_metadata_lock&) = delete;

  [[nodiscard]] int lock(ceph::timespan duration);
  [[nodiscard]] int unlock();
  [[nodiscard]] bool owns_lock() const noexcept;

  // Fence the metadata mutation against expiration or another lock owner:
  void assert_locked(librados::ObjectWriteOperation& operation) const;

  // Stop renewal and suppress an unlock after deleting the locked object:
  void disarm() noexcept;
};

// Construct the durable RADOS identity shared by every upload operation:
[[nodiscard]] rgw_obj multipart_metadata_object(
  const RGWBucketInfo& bucket, const RGWMPObj& upload);

struct multipart_part_page final {
  std::map<std::uint32_t, RGWUploadPartInfo> parts;
  std::uint32_t next_marker = 0;
  bool truncated = false;
};

// Capture immutable logical facts before cloud retirement removes the part objects.
int capture_completed_layout(const DoutPrefixProvider& dpp, RGWRados& rados,
                               RGWBucketInfo& bucket, RGWObjectCtx& context,
                               std::map<std::string, buffer::list>& attrs, optional_yield y);

struct multipart_upload_page final {
  std::vector<rgw_bucket_dir_entry> uploads;
  std::map<std::string, bool> common_prefixes;
  rgw_obj_key next_marker;
  bool truncated = false;
};

// The metadata cursor is physical; key-only requests add an exclusive logical
// bound before delimiter grouping and counting. The returned cursor stays native.
[[nodiscard]] auto read_multipart_uploads(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, std::string_view prefix,
  std::string_view metadata_marker, std::string_view delimiter,
  int max_uploads, optional_yield y) noexcept
  -> std::expected<multipart_upload_page, int>;

// Public value page shared by the native RADOS and SALAD request paths.
[[nodiscard]] auto read_multipart_upload_listing(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const upload_listing_request& request, optional_yield y) noexcept
  -> std::expected<upload_listing_page, int>;

struct multipart_upload_init_result final {
  std::string upload_id;
  ceph::real_time mtime;
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  int code = 0;
};

struct multipart_upload_state final {
  multipart_upload_info information;
  std::map<std::string, ceph::buffer::list> attrs;
  RGWObjVersionTracker version;
  ceph::real_time mtime;
};

struct multipart_abort_result final {
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  int code = 0;
};

using multipart_part_prefixes = boost::container::flat_map<
  std::uint32_t, boost::container::flat_set<std::string>>;

struct multipart_complete_request final {
  const std::map<int, std::string>& part_etags;
  std::map<std::string, ceph::buffer::list>& attrs;
  RGWObjectCtx& context;
  const rgw_obj& object;
  const ACLOwner& owner;
  std::string& tag;
  std::string_view supplied_checksum;
  std::optional<std::reference_wrapper<const multipart_metadata_lock>>
    commit_lock;
  // These views point into request state and are consumed synchronously:
  const char *if_match = nullptr;
  const char *if_none_match = nullptr;
  std::uint64_t olh_epoch = 0;
};

struct multipart_complete_result final {
  std::list<rgw_obj_index_key> remove_objects;
  multipart_part_prefixes processed_prefixes;
  RGWCompressionInfo compression;
  RGWObjVersionTracker upload_version;
  std::optional<rgw::cksum::Cksum> checksum;
  std::optional<std::string> armored_checksum;
  std::string etag;
  ceph::real_time upload_time;
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  std::uint64_t accounted_size = 0;
  std::uint64_t size = 0;
  int code = 0;
  bool compressed = false;
};

[[nodiscard]] multipart_upload_init_result initiate_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const rgw_obj_key& object,
  const ACLOwner& owner,
  const std::optional<initiator>& actor,
  const multipart_upload_info& information,
  std::map<std::string, ceph::buffer::list>& attrs,
  jspan_context& trace,
  optional_yield y) noexcept;

[[nodiscard]] auto read_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  optional_yield y) noexcept
  -> std::expected<multipart_upload_state, int>;

// Remove an upload and every known part generation. The caller serializes
// this final action with multipart_metadata_lock:
[[nodiscard]] multipart_abort_result abort_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  std::optional<std::reference_wrapper<const multipart_metadata_lock>>
    commit_lock,
  optional_yield y) noexcept;

// Validate the selected parts, compose their manifest, and commit the object:
[[nodiscard]] multipart_complete_result complete_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const multipart_upload_state& upload_state,
  multipart_complete_request request,
  jspan_context& trace,
  optional_yield y) noexcept;

// Delete completion metadata and collect any parts which raced the commit:
[[nodiscard]] int finish_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  multipart_complete_result& completion,
  const multipart_metadata_lock& commit_lock,
  optional_yield y) noexcept;

// Read and decode one ordered page from a native multipart metadata object:
[[nodiscard]] auto read_multipart_parts(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  std::uint32_t max_parts,
  std::uint32_t marker,
  optional_yield y,
  bool assume_unsorted = false) noexcept
  -> std::expected<multipart_part_page, int>;

struct multipart_part_write_completion final {
  std::map<std::string, ceph::buffer::list>& attrs;
  const std::optional<rgw::cksum::Cksum>& checksum;
  const req_context& context;
  const std::string& etag;
  std::optional<std::reference_wrapper<const std::string>> user_data;
  // These views point into request state and are consumed synchronously:
  const char *if_match = nullptr;
  const char *if_none_match = nullptr;
  ceph::real_time set_mtime;
  ceph::real_time delete_at;
  std::uint64_t size = 0;
  std::uint32_t flags = 0;
};

struct multipart_part_write_result final {
  ceph::real_time mtime;
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  int code = 0;
  bool canceled = false;
};

// Own a native multipart part write and clean up unpublished stripes:
class multipart_part_write_session final : public rgw::DataProcessor {
  std::unique_ptr<detail::multipart_part_write_state> state;

public:
  multipart_part_write_session(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    RGWObjectCtx& context,
    const rgw_obj_key& object,
    const std::string& upload_id,
    const ACLOwner& owner,
    const rgw_placement_rule& tail_placement,
    std::uint64_t part_number,
    const std::string& part_number_text,
    jspan_context& trace,
    optional_yield y);
  multipart_part_write_session(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& object,
    const std::string& upload_id,
    const ACLOwner& owner,
    const rgw_placement_rule& tail_placement,
    std::uint64_t part_number,
    const std::string& part_number_text,
    jspan_context& trace,
    optional_yield y);
  multipart_part_write_session(multipart_part_write_session&&) noexcept;
  multipart_part_write_session(const multipart_part_write_session&) = delete;

  ~multipart_part_write_session() override;

  multipart_part_write_session& operator=(
    multipart_part_write_session&&) noexcept;
  multipart_part_write_session& operator=(
    const multipart_part_write_session&) = delete;

  [[nodiscard]] int prepare(optional_yield y);
  int process(buffer::list&& data, std::uint64_t offset) override;
  void set_compressed() noexcept;

  [[nodiscard]] multipart_part_write_result complete(
    const DoutPrefixProvider& dpp,
    const multipart_part_write_completion& completion) && noexcept;
};

} // namespace rgw::multipart
