// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/attachment/rados/rgw_object_read.h"
#include "salad/include/operation/metadata_source_cut.h"
#include "salad/implementation/object_metadata_value.h"

#include "driver/rados/rgw_rados.h"

#include <cerrno>
#include <chrono>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

namespace rgw::salad::integration::detail {

constexpr int asserted_operation_error(const int status) noexcept
{
  if (-ENOENT == status || -ERANGE == status || -EOVERFLOW == status) {
    return -ESTALE;
  }

  return status < 0 ? status : 0;
}

inline bool has_bound_generation(const RGWObjState& state) noexcept
{
  return state.is_atomic &&
    (0 != state.epoch || (0 != state.obj_tag.length() && !state.fake_tag));
}

inline int asserted_operation_error(const int status, const RGWObjState& head_state) noexcept
{
  if (-ECANCELED == status && head_state.obj_tag.length() && !head_state.fake_tag) {
    return -ESTALE;
  }
  return asserted_operation_error(status);
}

inline bool has_bound_head(const RGWObjStateManifest& selected) noexcept
{
  const auto& state = selected.state;
  const auto head_size = selected.manifest ? selected.manifest->get_head_size() : state.size;

  return head_size <= state.data.length() || has_bound_generation(state);
}

struct rados_object_read_state final {
  RGWRados& rados;
  RGWBucketInfo& bucket;
  rgw_obj requested;
  // Native get_obj_state() does not consult the context's SAL driver:
  RGWObjectCtx context {nullptr};
  std::optional<rgw_obj> selected;
  std::optional<RGWObjStateManifest&> selected_state;
  std::optional<ceph::salad::datum::byte_extent> logical_part;
  bool logical_parts_observed = false;
  bool attributes_observed = false;
  std::optional<operation::metadata_source_pool> asserted_pool;
  std::optional<rgw_rados_ref> observed_head;
  data::byte_count catalog_size = 0;
  data::byte_count accounted_size = 0;
  data::object_time catalog_mtime;
  std::uint32_t source_zone = 0;
  std::uint64_t placement_group_version = 0;
  bool head_only_attributes = false;
  data::version_epoch asserted_epoch = 0;
  buffer::list asserted_tag;
  bool prefetch_data = false;
  bool part_request = false;
  std::chrono::steady_clock::time_point deadline;

  rados_object_read_state(
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& object,
    const bool prefetch_data,
    const bool part_request,
    const std::chrono::steady_clock::time_point deadline)
    : rados(rados),
      bucket(bucket),
      requested(bucket.bucket, object),
      prefetch_data(prefetch_data),
      part_request(part_request),
      deadline(deadline)
  {
  }

  rados_object_read_state(
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const ceph::salad::domain::rgw::object_metadata& metadata,
    operation::metadata_source_pool pool,
    const bool prefetch_data,
    const bool part_request,
    const std::chrono::steady_clock::time_point deadline)
    : rados(rados),
      bucket(bucket),
      requested(bucket.bucket, rgw_obj_key {
        metadata.storage.object.name,
        metadata.storage.object.instance,
        metadata.storage.object.ns
      }),
      asserted_pool(std::move(pool)),
      catalog_size(metadata.version.listing.size),
      accounted_size(metadata.version.listing.accounted_size),
      catalog_mtime(metadata.version.listing.mtime),
      source_zone(metadata.storage.source_zone),
      placement_group_version(metadata.storage.placement_group_version),
      head_only_attributes(
        metadata.storage.hints.head_data_bytes == catalog_size &&
        !metadata.multipart_parts_count && !metadata.storage.hints.compressed &&
        "null" != requested.key.instance),
      asserted_epoch(metadata.storage.storage_version.epoch),
      prefetch_data(prefetch_data),
      part_request(part_request),
      deadline(deadline)
  {
    const auto& storage = metadata.storage;
    if (bucket.bucket.tenant != storage.object.bucket.tenant ||
        bucket.bucket.name != storage.object.bucket.name ||
        bucket.bucket.bucket_id != storage.object.bucket.instance ||
        storage.storage_version.pool != asserted_pool->id ||
        0 == asserted_epoch) {
      throw std::invalid_argument {
        "SALad RADOS object session has an invalid storage witness"
      };
    }
    if (const auto tag = metadata.attrs.find(RGW_ATTR_ID_TAG); tag != std::end(metadata.attrs)) {
      asserted_tag = tag->second;
    }
  }
};

struct rados_object_session_factory final {
  static rados_object_session bind(
    std::unique_ptr<rados_object_read_state> state);

  static rados_object_session bind(
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const ceph::salad::domain::rgw::object_metadata& metadata,
    operation::metadata_source_pool pool,
    bool prefetch_data,
    bool part_request,
    std::chrono::steady_clock::time_point deadline);
};

} // namespace rgw::salad::integration::detail
