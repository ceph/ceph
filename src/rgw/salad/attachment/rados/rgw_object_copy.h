// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/object_access.h"
#include "operation/object_write.h"
#include "salad/attachment/rados/rgw_object_copy_source.h"

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "common/tracer.h"
#include "include/buffer_fwd.h"

#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <string>

class DoutPrefixProvider;
class RGWRados;
struct ACLOwner;
struct RGWBucketInfo;
struct rgw_obj_key;
struct rgw_obj;
struct rgw_placement_rule;

namespace rgw {
class DataProcessorFactory;
}

namespace rgw::salad::integration {

namespace detail {
struct rados_object_copy_state;
struct rados_object_copy_session_factory;
}

enum struct object_copy_metadata : std::uint8_t {
  copy,
  replace,
  merge
};

struct object_copy_route_features final {
  bool s3 = false;
  bool local_source = false;
  bool system_request = false;
  bool cache_request = false;
  bool website = false;
  bool swift_versioning = false;
  bool copy_if_newer = false;
  bool vault_managed_bucket_key = false;
};

[[nodiscard]] constexpr bool supports_object_copy_route(
  const object_copy_route_features features) noexcept
{
  return features.s3 && features.local_source &&
         !features.system_request && !features.cache_request &&
         !features.website && !features.swift_versioning &&
         !features.copy_if_newer && !features.vault_managed_bucket_key;
}

[[nodiscard]] bool supports_rados_object_copy(
  const RGWRados& rados,
  object_copy_route_features features,
  const RGWBucketInfo& source_bucket,
  const RGWBucketInfo& destination_bucket) noexcept;

// The caller freezes route admission before effects; preparation cannot decline.
// The request borrows RGW-edge state only until prepare returns. The resulting
// session owns its destination identity and conditions, borrowing the selected
// source state through execute(), including across moves of the source owner.
// Native services, destination attrs, transform and trace must also outlive it.
struct rados_object_copy_request final {
  rados_object_copy_source& source;
  RGWBucketInfo& destination_bucket;
  const rgw_obj_key& destination_object;
  const ACLOwner& destination_owner;
  const rgw_placement_rule& destination_placement;
  std::map<std::string, ceph::buffer::list>& destination_attrs;
  operation::object_conditions_view source_conditions;
  rgw::DataProcessorFactory& transform;
  const std::string& operation_tag;
  jspan_context& trace;
  object_copy_metadata metadata = object_copy_metadata::copy;
  ceph::real_time delete_at;
  std::uint64_t olh_epoch = 0;
};

// A copy executes synchronously but remains a move-only session so route
// admission and every borrowed request dependency are frozen exactly once.
class rados_object_copy_session final {
  std::unique_ptr<detail::rados_object_copy_state> state;

  explicit rados_object_copy_session(
    std::unique_ptr<detail::rados_object_copy_state> state) noexcept;

  friend struct detail::rados_object_copy_session_factory;

public:
  rados_object_copy_session(rados_object_copy_session&&) noexcept;
  rados_object_copy_session(const rados_object_copy_session&) = delete;

  ~rados_object_copy_session();

  rados_object_copy_session& operator=(
    rados_object_copy_session&&) noexcept;
  rados_object_copy_session& operator=(
    const rados_object_copy_session&) = delete;

  void set_compressed() noexcept;

  [[nodiscard]] operation::object_write_result execute(
    const DoutPrefixProvider& dpp, optional_yield y) && noexcept;
};

[[nodiscard]] auto prepare_rados_object_copy(
  const DoutPrefixProvider& dpp,
  const rados_object_copy_request& request) noexcept
  -> std::expected<rados_object_copy_session, int>;

} // namespace rgw::salad::integration
