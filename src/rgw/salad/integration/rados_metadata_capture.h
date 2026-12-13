// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rados_metadata_journal.h"
#include "rados_metadata_source_lifecycle.h"
#include "operation/catalog_source_revision.h"
#include "operation/metadata_capture_service.h"
#include "operation/metadata_continuous_convergence.h"
#include "operation/metadata_source_repair.h"

#include "include/rados/librados.hpp"

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <stop_token>

namespace rgw::salad::integration {

struct rados_metadata_capture_options final {
  operation::metadata_source_repair_policy repair;
  std::uint32_t page_records =
    operation::maximum_metadata_capture_page_records;
  std::size_t maximum_attempts =
    operation::default_metadata_capture_attempts;
};

// This is the direct native backend for the bounded capture operation. It
// reads RGW's bucket-index and object-head formats without traversing SAL:
class rados_metadata_capture_backend final {
  librados::Rados& cluster;
  rados_metadata_source_lifecycle& lifecycle;
  rados_metadata_capture_options options;

 public:
  rados_metadata_capture_backend(
    librados::Rados& cluster,
    rados_metadata_source_lifecycle& lifecycle,
    rados_metadata_capture_options options = {});

  operation::metadata_capture_epoch_result open_epoch(
    const data::bucket_identity& bucket,
    std::stop_token cancellation);

  operation::metadata_capture_authority_result observe_authority(
    const operation::metadata_source_epoch& epoch,
    std::stop_token cancellation);

  operation::metadata_capture_partition_result advance_partition(
    const operation::metadata_capture_name& capture,
    const operation::metadata_source_epoch& epoch,
    const operation::metadata_source_partition_progress& current,
    std::stop_token cancellation);

  operation::metadata_capture_partition_release_result release_partition(
    const operation::metadata_capture_name& capture,
    const operation::metadata_source_epoch& epoch,
    const operation::metadata_source_partition_progress& current,
    std::stop_token cancellation);

  operation::metadata_continuous_source_result advance(
    const operation::validated::continuous_request& request,
    const operation::metadata_continuous_position& current,
    std::stop_token cancellation);

  operation::metadata_continuous_retention_result retain(
    const operation::validated::continuous_request& request,
    const operation::metadata_continuous_position& current,
    std::stop_token cancellation);
};

static_assert(operation::metadata_capture_backend<
  rados_metadata_capture_backend>);
static_assert(operation::metadata_continuous_source<
  rados_metadata_capture_backend>);

// Own the per-bucket ledger, native backend, and storage-neutral coordinator
// behind the same small caller-facing operation used by tests and schedulers:
class rados_metadata_capture final {
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  librados::IoCtx ledger_io;
  rados_metadata_journal storage;
  rados_metadata_capture_backend backend;
  operation::basic_metadata_capture_service<
    rados_metadata_journal,
    rados_metadata_capture_backend> captures;

  [[nodiscard]] bool owns(
    const operation::metadata_capture_name& capture) const noexcept;

 public:
  rados_metadata_capture(
    const librados::IoCtx& domain_root,
    librados::Rados& cluster,
    rados_metadata_source_lifecycle& lifecycle,
    const data::bucket_identity& bucket,
    rados_metadata_capture_options options = {});

  // External mutation and topology quiescence must remain held while this
  // bounded operation repairs admitted work and seals its durable frontier:
  [[nodiscard]] auto advance_catalog_source_after_quiescence(
    const operation::catalog_authority_transition& transition,
    std::stop_token cancellation = {})
    -> std::expected<std::optional<operation::catalog_revision>,
                     operation::metadata_capture_failure>;

  operation::metadata_capture_result advance(
    const operation::metadata_capture_name& capture,
    std::stop_token cancellation = {});

  operation::metadata_capture_result release(
    const operation::metadata_capture_name& capture,
    std::stop_token cancellation = {});

  operation::metadata_continuous_source_result advance(
    const operation::validated::continuous_request& request,
    const operation::metadata_continuous_position& current,
    std::stop_token cancellation);

  operation::metadata_continuous_retention_result retain(
    const operation::validated::continuous_request& request,
    const operation::metadata_continuous_position& current,
    std::stop_token cancellation);

  operation::metadata_capture_validation_result validate(
    const operation::metadata_capture_name& capture,
    std::stop_token cancellation = {});

  operation::metadata_capture_baseline_page_result read_baseline_page(
    const operation::metadata_capture_name& capture,
    std::uint32_t partition,
    std::uint64_t page);

  operation::metadata_capture_event_page_result read_event_page(
    const operation::metadata_capture_name& capture,
    std::uint32_t partition,
    std::uint64_t page);
};

static_assert(operation::metadata_capture_service<rados_metadata_capture>);
static_assert(operation::metadata_continuous_source<rados_metadata_capture>);

} // namespace rgw::salad::integration
