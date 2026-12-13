// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_source_lifecycle.h"

#include "include/rados/librados.hpp"
#include "common/async/yield_context.h"

#include <chrono>
#include <cstddef>
#include <expected>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

struct RGWBucketInfo;
struct RGWZoneParams;
struct rgw_pool;

namespace rgw::salad::rados {

struct placement_view final {
  const rgw_pool& index;
  const rgw_pool& head;
};

auto placement_for(const RGWBucketInfo& bucket, const RGWZoneParams& zone)
  -> std::expected<placement_view, int>;

} // namespace rgw::salad::rados

namespace rgw::salad::integration {

class rados_metadata_capture_backend;

inline constexpr std::size_t maximum_rados_metadata_source_recovery_page = 128;
inline constexpr std::size_t maximum_rados_metadata_source_parallel_operations = 128;

struct rados_metadata_source_transition final {
  data::bucket_identity bucket;
  std::string operation;
};

using rados_metadata_source_transition_result =
  std::expected<rados_metadata_source_transition,
                operation::metadata_source_lifecycle_failure>;

struct rados_metadata_source_recovery final {
  data::bucket_identity bucket;
  operation::metadata_source_lifecycle_result result;
};

struct rados_metadata_source_recovery_page final {
  std::string next_cursor;
  std::vector<rados_metadata_source_recovery> lifecycles;
  bool complete = false;
};

using rados_metadata_source_recovery_page_result =
  std::expected<rados_metadata_source_recovery_page,
                operation::metadata_source_lifecycle_failure>;

int metadata_source_lifecycle_errno(
  operation::metadata_source_lifecycle_failure_kind kind) noexcept;

// This is the narrow native attachment for bucket-instance mutation and
// recovery. The operation service itself remains storage-neutral:
class rados_metadata_source_lifecycle final {
  librados::Rados& cluster;
  librados::IoCtx domain_root;
  librados::IoCtx zone_root;
  data::metadata_source_scope scope;
  optional_yield yield;

  friend class rados_metadata_capture_backend;

  operation::metadata_source_authority_result observe_described_authority(
    const operation::metadata_source_epoch& epoch,
    std::stop_token cancellation,
    std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max());

  operation::metadata_source_lifecycle_confirmation_result
  confirm_read_source(
    const operation::metadata_source_lifecycle_source& source,
    std::stop_token cancellation,
    std::chrono::steady_clock::time_point deadline);

 public:
  rados_metadata_source_lifecycle(
    librados::Rados& cluster,
    const rgw_pool& domain_root,
    const rgw_pool& zone_root,
    std::string zone,
    optional_yield yield = null_yield);

  [[nodiscard]] const data::metadata_source_scope& source_scope()
    const noexcept
  {
    return scope;
  }

  rados_metadata_source_transition_result begin_write(
    std::optional<const RGWBucketInfo&> previous,
    const RGWBucketInfo& intended,
    std::stop_token cancellation = {});

  operation::metadata_source_lifecycle_result complete_write(
    const rados_metadata_source_transition& transition,
    const RGWBucketInfo& current,
    std::stop_token cancellation = {});

  operation::metadata_source_lifecycle_result complete_current_write(
    const RGWBucketInfo& current,
    std::stop_token cancellation = {});

  rados_metadata_source_transition_result begin_removal(
    const RGWBucketInfo& current,
    std::stop_token cancellation = {});

  operation::metadata_source_lifecycle_result confirm_removal(
    const rados_metadata_source_transition& transition,
    std::stop_token cancellation = {});

  operation::metadata_source_lifecycle_epoch_result open_epoch(
    const data::bucket_identity& bucket,
    std::stop_token cancellation = {},
    std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max());

  operation::metadata_source_lifecycle_source_result open_read_source(
    const data::bucket_identity& bucket,
    std::stop_token cancellation = {},
    std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max());

  operation::metadata_source_authority_result observe_authority(
    const operation::metadata_source_epoch& epoch,
    std::stop_token cancellation = {});

  operation::metadata_source_lifecycle_result recover(
    const data::bucket_identity& bucket,
    std::stop_token cancellation = {});

  auto recover_page(
    std::string_view cursor,
    std::size_t maximum,
    std::stop_token cancellation = {})
    -> rados_metadata_source_recovery_page_result;
};

operation::metadata_source_epoch_partition rados_metadata_source_partition_for(
  const operation::metadata_source_lifecycle_source& source,
  std::uint32_t ordinal);

} // namespace rgw::salad::integration
