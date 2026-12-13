// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"
#include "operation/catalog_mutation.h"
#include "operation/metadata_capture_materialization.h"

#include "include/rados/librados_fwd.hpp"

#include "common/async/yield_context.h"

#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <span>
#include <stop_token>

namespace ceph::libfdb {

class database;

} // namespace ceph::libfdb

namespace rgw::salad::operation {

struct metadata_capture_name;

} // namespace rgw::salad::operation

namespace rgw::salad::integration {

class rgw_metadata_source_partition;
class rados_metadata_source_lifecycle;

} // namespace rgw::salad::integration

namespace rgw::salad::attachment {

#ifdef WITH_RADOSGW_FDB

// Confirms publication in one active FDB catalog partition without source cleanup:
auto catch_up_fdb_catalog_partition(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& source_member,
  integration::rgw_metadata_source_partition& source,
  operation::metadata_source_event_position target,
  std::span<const operation::metadata_capture_event_record> initial,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield)
  -> std::expected<operation::catalog_mutation_progress, int>;

// Proves that every partition in the current native epoch has reached its
// durable high-water mark in the active FDB catalog:
auto catch_up_fdb_catalog_bucket(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  integration::rados_metadata_source_lifecycle& lifecycle,
  librados::Rados& cluster,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield) -> std::expected<void, int>;

#endif

} // namespace rgw::salad::attachment

namespace rgw::salad::rados {

#ifdef WITH_RADOSGW_FDB

struct catalog_source_collection final {
  std::uint32_t pages = 0;
  bool more = false;
};

// Bounds maintenance between native calls; failure cannot undo publication:
[[nodiscard]] auto collect_catalog_source(
  integration::rgw_metadata_source_partition& source,
  const operation::metadata_capture_name& capture,
  operation::metadata_source_event_position applied_through,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  std::uint32_t maximum_pages = 32) noexcept
  -> std::expected<catalog_source_collection, int>;

#endif

} // namespace rgw::salad::rados
