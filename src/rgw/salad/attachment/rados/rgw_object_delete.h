// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_DELETE_H
#define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_DELETE_H

#include "operation/object_delete.h"

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "include/buffer.h"
#include "rgw_acl.h"
#include "rgw_common.h"

#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::salad::integration {

namespace detail {
struct rados_object_delete_state;
struct rados_object_delete_session_factory;
}

struct object_delete_route_features final {
  bool s3 = false;
  bool swift = false;
  bool multipart = false;
  bool expiration = false;
  bool system_request = false;
  bool cache_request = false;
  bool website = false;
  bool swift_versioning = false;
};

[[nodiscard]] constexpr bool supports_object_delete_route(
  const object_delete_route_features features) noexcept
{
  return (features.s3 || features.swift) &&
         !features.multipart &&
         (!features.expiration || features.swift) &&
         !features.system_request &&
         !features.cache_request &&
         !features.website &&
         !features.swift_versioning;
}

[[nodiscard]] bool supports_rados_object_delete(
  const RGWRados& rados,
  object_delete_route_features features) noexcept;

struct rados_object_delete_request final {
  const rgw_owner& bucket_owner;
  const ACLOwner& object_owner;
  int versioning_status = 0;
  bool null_version = false;
  bool skip_olh_update = false;
  ceph::real_time unmodified_since;
  ceph::real_time last_modified_match;
  std::optional<std::uint64_t> size_match;
  // Non-owning and NUL-terminated for the duration of erase():
  const char *etag_match = nullptr;
};

struct rados_object_delete_target final {
  RGWBucketInfo& bucket;
  const rgw_obj_key& object;
  object_delete_route_features features;
};

// This owns the native state selected once and reused by the RADOS deletion:
class rados_object_delete_session final {
  std::unique_ptr<detail::rados_object_delete_state> state;

  explicit rados_object_delete_session(
    std::unique_ptr<detail::rados_object_delete_state> state) noexcept;

  friend struct detail::rados_object_delete_session_factory;

 public:
  rados_object_delete_session(rados_object_delete_session&&) noexcept;
  rados_object_delete_session(const rados_object_delete_session&) = delete;

  ~rados_object_delete_session();

  rados_object_delete_session& operator=(
    rados_object_delete_session&&) noexcept;
  rados_object_delete_session& operator=(
    const rados_object_delete_session&) = delete;

  [[nodiscard]] bool found() const noexcept;
  [[nodiscard]] std::uint64_t size() const noexcept;
  [[nodiscard]] ceph::real_time mtime() const noexcept;
  [[nodiscard]] std::string etag() const;
  [[nodiscard]] auto attrs() const noexcept
    -> const std::map<std::string, ceph::buffer::list>&;

  [[nodiscard]] operation::object_delete_result erase(
    const DoutPrefixProvider& dpp,
    const rados_object_delete_request& request,
    optional_yield y) && noexcept;
};

// Apply the one coalesced current-version update after a native delete group:
void complete_rados_object_delete(const DoutPrefixProvider& dpp, RGWRados& rados,
  RGWBucketInfo& bucket, const rgw_obj_key& key, optional_yield y) noexcept;

[[nodiscard]] auto prepare_rados_object_delete(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_object_delete_target& target,
  optional_yield y) noexcept
  -> std::expected<std::optional<rados_object_delete_session>, int>;

} // namespace rgw::salad::integration

#endif
