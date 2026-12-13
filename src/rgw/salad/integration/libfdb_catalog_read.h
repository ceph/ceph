// Shared native read preparation for catalog request paths.
#pragma once

#include "libfdb_async.h"
#include "libfdb_catalog_authority.h"

namespace rgw::salad::integration::libfdb_async_detail {

inline auto admit_receipt(ceph::libfdb::transaction_handle txn,
  std::optional<libfdb_catalog_authority_detail::catalog_activation> record,
  const data::metadata_source_scope& scope, const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  const ceph::libfdb::read_mode mode = ceph::libfdb::read_mode::serializable)
  -> stdexec::task<operation::prepared_catalog_generation>
{
  if (!record) {
    co_return libfdb_catalog_authority_detail::require_active_catalog_receipt(
      std::nullopt, std::nullopt, binding);
  }

  if (record->external_receipt) {
    auto [receipt] = co_await fdbx::get_all<libfdb_catalog_authority_detail::catalog_receipt>(
      txn, std::array {
        datum::key::take_key(key::catalog_authority_backend_active_receipt_key(scope, bucket))}, mode);
    record->receipt = std::move(receipt);
  }

  co_return libfdb_catalog_authority_detail::require_active_catalog_receipt(
    std::move(record->active), std::move(record->receipt), binding);
}

inline auto read_receipt(ceph::libfdb::transaction_handle txn,
  const data::metadata_source_scope& scope, const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
  const ceph::libfdb::read_mode mode = ceph::libfdb::read_mode::serializable)
  -> stdexec::task<operation::prepared_catalog_generation>
{
  auto [record] = co_await fdbx::get_all<libfdb_catalog_authority_detail::catalog_activation>(txn,
    std::array {datum::key::take_key(key::catalog_authority_backend_active_key(scope, bucket))}, mode);
  if (record && !record->external_receipt) {
    co_return libfdb_catalog_authority_detail::require_active_catalog_receipt(
      std::move(record->active), std::move(record->receipt), binding);
  }

  co_return co_await admit_receipt(txn, std::move(record), scope, bucket, binding, mode);
}

inline auto complete_projection_rows(ceph::libfdb::transaction_handle txn,
  std::optional<libfdb_metadata_projection_detail::projection_rows> stored,
  const operation::metadata_capture_name& capture,
  const ceph::libfdb::read_mode mode = ceph::libfdb::read_mode::serializable)
  -> stdexec::task<libfdb_metadata_projection_detail::projection_rows>
{
  auto rows = stored ? std::move(*stored) : libfdb_metadata_projection_detail::projection_rows {};

  if (rows.external_proof) {
    auto [proof] = co_await fdbx::get_all<libfdb_metadata_projection_proof_header>(txn,
      std::array {datum::key::take_key(key::metadata_projection_generation_proof_header_key(
        capture.scope, capture.bucket, capture.name))}, mode);
    rows.proof = std::move(proof);
  }

  co_return rows;
}

inline auto read_projection_rows(ceph::libfdb::transaction_handle txn,
  const operation::metadata_capture_name& capture,
  const ceph::libfdb::read_mode mode = ceph::libfdb::read_mode::serializable)
  -> stdexec::task<libfdb_metadata_projection_detail::projection_rows>
{
  auto [stored] = co_await fdbx::get_all<libfdb_metadata_projection_detail::projection_rows>(txn,
    std::array {datum::key::take_key(key::metadata_projection_generation_state_key(
      capture.scope, capture.bucket, capture.name))}, mode);
  if (stored && !stored->external_proof) {
    co_return std::move(*stored);
  }

  co_return co_await complete_projection_rows(txn, std::move(stored), capture, mode);
}

inline void require_readable_projection(
  const libfdb_metadata_projection_detail::projection_rows& rows,
  const operation::metadata_capture_name& capture)
{
  if (!rows.state || !rows.proof) {
    throw std::runtime_error {"SALad FoundationDB catalog projection is incomplete"};
  }

  const auto& state = *rows.state;
  const auto& proof = *rows.proof;

  libfdb_metadata_projection_detail::require_storage_schema(
    state.schema_version, "projection state");

  if (!libfdb_metadata_projection_supports({
        .storage = proof.schema_version,
        .source = proof.source_schema,
        .projection = proof.projection_schema,
        .frontier = proof.frontier_schema
      })) {
    throw libfdb_metadata_projection_detail::incompatible_schema {
      "SALad FDB metadata projection proof has an unsupported schema"
    };
  }

  // Publication establishes internal proof and progress invariants. Reads only
  // require the selected capture and its current readable capability.
  if (state.request.capture != capture || proof.request != state.request ||
      operation::metadata_activation_role::advisory != state.request.role ||
      libfdb_metadata_projection_phase::activation_pending != state.phase ||
      0 != state.fallback_exact_rows) {
    throw std::runtime_error {"SALad FoundationDB catalog projection is not readable"};
  }
}

} // namespace rgw::salad::integration::libfdb_async_detail
