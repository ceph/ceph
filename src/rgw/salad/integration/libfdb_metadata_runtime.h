// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_METADATA_RUNTIME_H
#define RGW_SALAD_INTEGRATION_LIBFDB_METADATA_RUNTIME_H

#include "libfdb_database.h"

#include "operation/catalog_authority.h"
#include "operation/catalog_mutation.h"
#include "operation/catalog_placement.h"
#include "operation/metadata_capture_materialization.h"
#include "operation/object_listing.h"
#include "operation/metadata_source_producer.h"

#include "common/async/yield_context.h"

#include <chrono>
#include <expected>
#include <memory>
#include <span>
#include <stop_token>
#include <string_view>

namespace rgw::salad::fdb {

auto placement_for(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation_token,
  optional_yield y = null_yield)
  -> std::expected<std::shared_ptr<const operation::catalog_placement>, int>;

} // namespace rgw::salad::fdb

namespace rgw::salad::integration {

auto admit_fdb_catalog_placement(
  std::shared_ptr<ceph::libfdb::database> database,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  operation::catalog_placement_view loaded,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield) -> std::expected<void, int>;

auto read_fdb_catalog_object_listing(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  data::object_list_query request,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield)
  -> std::expected<operation::object_listing_page, int>;

auto apply_fdb_catalog_mutation(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& partition,
  std::span<const operation::metadata_capture_event_record> events,
  operation::metadata_source_event_position target,
  std::string_view token,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield)
  -> std::expected<operation::catalog_mutation_progress, int>;

auto observe_fdb_catalog_mutation(
  std::shared_ptr<ceph::libfdb::database> database,
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const operation::metadata_source_epoch_partition& partition,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation,
  optional_yield y = null_yield)
  -> std::expected<operation::catalog_mutation_progress, int>;

} // namespace rgw::salad::integration

#endif
