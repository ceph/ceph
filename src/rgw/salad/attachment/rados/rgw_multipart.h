// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "operation/multipart.h"
#include "salad/attachment/rados/rgw_object_write.h"

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "common/tracer.h"
#include "include/buffer.h"
#include "rgw_acl.h"
#include "rgw_cksum.h"
#include "rgw_common.h"
#include "rgw_data_processor.h"
#include "rgw_req_context.h"

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::integration {

namespace detail {
struct rados_multipart_listing_state;
struct rados_multipart_listing_session_factory;
struct rados_multipart_complete_state;
struct rados_multipart_complete_session_factory;
struct rados_multipart_part_state;
struct rados_multipart_part_session_factory;
}

struct multipart_route_features final {
  bool s3 = false;
  bool system_request = false;
  bool cache_request = false;
  bool website = false;
};

[[nodiscard]] constexpr bool supports_multipart_route(
  const multipart_route_features features) noexcept
{
  return features.s3 &&
         !features.system_request &&
         !features.cache_request &&
         !features.website;
}

[[nodiscard]] bool supports_rados_multipart_route(
  const RGWRados& rados, multipart_route_features features) noexcept;

// IAM conditions observe the destination object, separately from MPU metadata.
// The returned buffer owns its data after the native read context is destroyed.
[[nodiscard]] auto read_rados_multipart_destination_tags(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  RGWBucketInfo& bucket, const rgw_obj_key& object, optional_yield y) noexcept
  -> std::expected<std::optional<ceph::buffer::list>, int>;

[[nodiscard]] constexpr bool supports_multipart_part_route(
  object_write_route_features features) noexcept
{
  if (!features.multipart || features.append || features.swift) {
    return false;
  }

  features.multipart = false;
  // The part writer consumes bytes from either a request or a retained source.
  // Copy-source admission is frozen separately before preparing the writer.
  features.copy = false;
  // Parts reuse the upload's encryption key; they do not create a bucket key.
  features.vault_managed_bucket_key = false;

  return supports_object_write_route(features);
}

[[nodiscard]] constexpr bool supports_multipart_initiation_route(
  const multipart_route_features features,
  const bool vault_managed_bucket_key = false) noexcept
{
  return supports_multipart_route(features) &&
         !vault_managed_bucket_key;
}

struct rados_multipart_init_request final {
  RGWBucketInfo& bucket;
  const rgw_obj_key& object;
  const ACLOwner& owner;
  const std::optional<rgw::multipart::initiator>& actor;
  const rgw_placement_rule& placement;
  std::map<std::string, ceph::buffer::list>& attrs;
  std::optional<RGWObjectRetention> retention;
  std::optional<RGWObjectLegalHold> legal_hold;
  jspan_context& trace;
  rgw::cksum::Type checksum = rgw::cksum::Type::none;
  std::uint16_t checksum_flags = rgw::cksum::Cksum::FLAG_CKSUM_NONE;
};

// Admission is frozen before encryption or the exclusive write; errors are final.
[[nodiscard]] auto initiate_rados_multipart(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_init_request& request,
  optional_yield y) noexcept
  -> operation::multipart_upload_result;

struct rados_multipart_target final {
  RGWBucketInfo& bucket;
  const rgw_obj_key& object;
  const std::string& upload_id;
};

[[nodiscard]] std::string multipart_upload_metadata_name(
  const rados_multipart_target& target);

[[nodiscard]] bool rados_multipart_target_is_delete_marker(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_multipart_target& target, optional_yield y);

struct rados_multipart_part_completion final {
  std::map<std::string, ceph::buffer::list>& attrs;
  const std::optional<rgw::cksum::Cksum>& checksum;
  const req_context& context;
  const std::string& etag;
  std::optional<std::reference_wrapper<const std::string>> user_data;
  const char *if_match = nullptr;
  const char *if_none_match = nullptr;
  ceph::real_time set_mtime;
  ceph::real_time delete_at;
  std::uint64_t size = 0;
  std::uint32_t flags = 0;
};

// Authorization and page observation share one owned upload read context:
class rados_multipart_listing_session final {
  std::unique_ptr<detail::rados_multipart_listing_state> state;

  explicit rados_multipart_listing_session(
    std::unique_ptr<detail::rados_multipart_listing_state> state) noexcept;

  friend struct detail::rados_multipart_listing_session_factory;

  [[nodiscard]] detail::rados_multipart_listing_state& bound_state() const noexcept;

public:
  rados_multipart_listing_session(rados_multipart_listing_session&&) noexcept;
  rados_multipart_listing_session(const rados_multipart_listing_session&) = delete;

  ~rados_multipart_listing_session();

  rados_multipart_listing_session& operator=(
    rados_multipart_listing_session&&) noexcept;
  rados_multipart_listing_session& operator=(
    const rados_multipart_listing_session&) = delete;

  [[nodiscard]] const std::map<std::string, ceph::buffer::list>& attrs() const& noexcept;
  const std::map<std::string, ceph::buffer::list>& attrs() const&& = delete;

  [[nodiscard]] auto list_parts(
    const DoutPrefixProvider& dpp,
    std::uint32_t max_parts, std::uint32_t marker, optional_yield y) noexcept
    -> std::expected<operation::multipart_part_page, int>;
};

[[nodiscard]] auto prepare_rados_multipart_listing(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  optional_yield y) noexcept
  -> std::expected<rados_multipart_listing_session, int>;

// Admission precedes lock acquisition and cleanup; errors never invite fallback.
[[nodiscard]] auto abort_rados_multipart(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  optional_yield y) noexcept
  -> operation::multipart_abort_result;

struct rados_multipart_complete_request final {
  const std::map<int, std::string>& part_etags;
  const rgw_obj_key& object;
  const ACLOwner& owner;
  std::string& tag;
  std::string_view supplied_checksum;
  const char *if_match = nullptr;
  const char *if_none_match = nullptr;
  std::uint64_t olh_epoch = 0;
};

struct rados_multipart_complete_receipt final {
  operation::multipart_complete_receipt receipt;
  std::map<std::string, ceph::buffer::list> attrs;
  std::optional<rgw::cksum::Cksum> checksum;
};

using rados_multipart_complete_result = std::expected<
  rados_multipart_complete_receipt, operation::multipart_complete_error>;

struct rados_multipart_completed_object final {
  rgw_obj_key object;
  std::map<std::string, ceph::buffer::list> attrs;
  std::uint64_t size = 0;
  ceph::real_time mtime;
};

// Replay observes RADOS publication authority once and owns the selected version.
[[nodiscard]] auto read_rados_multipart_completed_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const rgw_obj_key& object,
  optional_yield y) noexcept
  -> std::expected<rados_multipart_completed_object, int>;

class rados_multipart_complete_session final {
  std::unique_ptr<detail::rados_multipart_complete_state> state;

  explicit rados_multipart_complete_session(
    std::unique_ptr<detail::rados_multipart_complete_state> state) noexcept;

  friend struct detail::rados_multipart_complete_session_factory;

public:
  rados_multipart_complete_session(
    rados_multipart_complete_session&&) noexcept;
  rados_multipart_complete_session(
    const rados_multipart_complete_session&) = delete;

  ~rados_multipart_complete_session();

  rados_multipart_complete_session& operator=(
    rados_multipart_complete_session&&) noexcept;
  rados_multipart_complete_session& operator=(
    const rados_multipart_complete_session&) = delete;

  [[nodiscard]] std::map<std::string, ceph::buffer::list>& attrs() & noexcept;
  [[nodiscard]] rgw::cksum::Type checksum_type() const noexcept;

  [[nodiscard]] rados_multipart_complete_result complete(
    const DoutPrefixProvider& dpp,
    const rados_multipart_complete_request& request,
    jspan_context& trace,
    optional_yield y) && noexcept;
};

// Admission is frozen before the metadata lock; errors never invite fallback.
[[nodiscard]] auto prepare_rados_multipart_completion(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  optional_yield y) noexcept
  -> std::expected<rados_multipart_complete_session, int>;

class rados_multipart_part_session final : public rgw::DataProcessor {
  std::unique_ptr<detail::rados_multipart_part_state> state;

  explicit rados_multipart_part_session(
    std::unique_ptr<detail::rados_multipart_part_state> state) noexcept;

  friend struct detail::rados_multipart_part_session_factory;

public:
  rados_multipart_part_session(rados_multipart_part_session&&) noexcept;
  rados_multipart_part_session(const rados_multipart_part_session&) = delete;

  ~rados_multipart_part_session() override;

  rados_multipart_part_session& operator=(
    rados_multipart_part_session&&) noexcept;
  rados_multipart_part_session& operator=(
    const rados_multipart_part_session&) = delete;

  int process(buffer::list&& data, std::uint64_t offset) override;
  void set_compressed() noexcept;

  [[nodiscard]] std::map<std::string, ceph::buffer::list>& attrs() & noexcept;
  [[nodiscard]] const rgw_placement_rule& placement() const noexcept;
  [[nodiscard]] rgw::cksum::Type checksum() const noexcept;
  [[nodiscard]] std::uint16_t checksum_flags() const noexcept;
  [[nodiscard]] const jspan_context& upload_trace() const noexcept;

  [[nodiscard]] operation::multipart_part_result complete(
    const DoutPrefixProvider& dpp,
    const rados_multipart_part_completion& completion) && noexcept;
};

struct rados_multipart_part_request final {
  RGWBucketInfo& bucket;
  const rgw_obj_key& object;
  const std::string& upload_id;
  const ACLOwner& owner;
  std::uint32_t part_number;
  const std::string& part_number_text;
  jspan_context& trace;
};

[[nodiscard]] auto prepare_rados_multipart_part(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_part_request& request,
  optional_yield y) noexcept
  -> std::expected<rados_multipart_part_session, int>;

} // namespace rgw::salad::integration
