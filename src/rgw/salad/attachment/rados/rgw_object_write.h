// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_WRITE_H
 #define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_WRITE_H

#include "operation/object_write.h"

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "include/buffer.h"
#include "rgw_acl.h"
#include "rgw_cksum.h"
#include "rgw_common.h"
#include "rgw_data_processor.h"
#include "rgw_req_context.h"

#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWRados;
class RGWObjTags;
struct RGWBucketInfo;
struct RGWQuota;

namespace rgw::salad::integration {

namespace detail {
struct rados_object_write_state;
struct rados_object_write_session_factory;
}

struct object_write_route_features final {
  bool s3 = false;
  bool multipart = false;
  bool append = false;
  bool copy = false;
  bool dlo = false;
  bool slo = false;
  bool system_request = false;
  bool cache_request = false;
  bool website = false;
  bool swift_versioning = false;
  bool vault_managed_bucket_key = false;
  bool swift = false;
};

[[nodiscard]] constexpr bool supports_object_write_route(
  const object_write_route_features features) noexcept
{
  return (features.s3 || features.swift) &&
         !features.multipart &&
         !features.copy &&
         !features.dlo &&
         !features.slo &&
         !features.system_request &&
         !features.cache_request &&
         !features.website &&
         !features.swift_versioning &&
         !features.vault_managed_bucket_key;
}

[[nodiscard]] bool supports_rados_object_write(
  const RGWRados& rados,
  object_write_route_features features) noexcept;

void generate_rados_object_instance(
  RGWRados& rados,
  rgw_obj_key& object) noexcept;

[[nodiscard]] int check_rados_object_write_quota(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  RGWQuota& quota,
  std::uint64_t size,
  optional_yield y) noexcept;

[[nodiscard]] auto rados_bucket_exports_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const std::string& object,
  const RGWObjTags& tags,
  optional_yield y) noexcept -> std::expected<bool, int>;

struct rados_object_write_request final {
  RGWBucketInfo& bucket;
  const rgw_obj_key& object;
  const ACLOwner& owner;
  const rgw_placement_rule& tail_placement;
  const std::string& operation_tag;
  jspan_context& trace;
  std::uint64_t olh_epoch = 0;
  std::optional<std::uint64_t> expected_head_version;
};

struct rados_object_write_completion final {
  std::map<std::string, ceph::buffer::list>& attrs;
  const std::optional<rgw::cksum::Cksum>& checksum;
  const req_context& context;
  const std::string& etag;
  std::optional<std::reference_wrapper<const std::string>> user_data;
  // These point into request state and are consumed synchronously by complete():
  const char *if_match = nullptr;
  const char *if_none_match = nullptr;
  ceph::real_time set_mtime;
  ceph::real_time delete_at;
  std::uint64_t size = 0;
  bool log_operation = true;
};

// Own the native stripe writer and every partial-write cleanup obligation:
class rados_object_write_session final : public rgw::DataProcessor {
  std::unique_ptr<detail::rados_object_write_state> state;

  explicit rados_object_write_session(
    std::unique_ptr<detail::rados_object_write_state> state) noexcept;

  friend struct detail::rados_object_write_session_factory;

 public:
  rados_object_write_session(rados_object_write_session&&) noexcept;
  rados_object_write_session(const rados_object_write_session&) = delete;

  ~rados_object_write_session() override;

  rados_object_write_session& operator=(
    rados_object_write_session&&) noexcept;
  rados_object_write_session& operator=(
    const rados_object_write_session&) = delete;

  int process(buffer::list&& data, std::uint64_t offset) override;
  void set_compressed() noexcept;

  [[nodiscard]] operation::object_write_result complete(
    const DoutPrefixProvider& dpp,
    const rados_object_write_completion& completion) && noexcept;
};

// Admission is frozen before streaming; preparation errors are final.
[[nodiscard]] auto prepare_rados_object_write(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_object_write_request& request,
  optional_yield y) noexcept
  -> std::expected<rados_object_write_session, int>;

// Append preparation reports the observed length even on a position mismatch.
// The output is borrowed only for this call; the session owns its working size.
[[nodiscard]] auto prepare_rados_object_write(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_object_write_request& request,
  std::uint64_t position, std::uint64_t& observed_size,
  optional_yield y) noexcept
  -> std::expected<rados_object_write_session, int>;

} // namespace rgw::salad::integration

#endif
