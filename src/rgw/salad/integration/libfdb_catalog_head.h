// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "libfdb_catalog_read.h"
#include "libfdb_metadata_projection.h"
#include "keyspace/object.h"
#include "operation/metadata.h"
#include "operation/catalog_placement.h"
#include "operation/metadata_source_producer.h"
#include "salad/implementation/object_metadata_codec.h"

#include <array>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

enum struct data_pool_lookup {
  deferred,
  required
};

// The revision refines a process-local routing hint. The transaction still
// validates the matching active generation and receipt before using result:
struct libfdb_catalog_head_read final {
  std::optional<operation::metadata_result<domain::rgw::object_metadata>> result;
  std::optional<operation::metadata_source_pool> storage_pool;
  operation::catalog_revision projection_revision;
};

} // namespace rgw::salad::integration

namespace rgw::salad::integration::libfdb_catalog_head_detail {

namespace datum = ceph::salad::datum;

inline operation::metadata_result<domain::rgw::object_metadata> result_for(
  std::optional<domain::rgw::object_head> state)
{
  if (!state) {
    return {};
  }

  // Canonicalization and key/value audits belong at publication and in repair tools
  if (auto *projected =
        std::get_if<domain::rgw::object_metadata>(&*state)) {
    if (data::object_kind::delete_marker == projected->version.kind) {
      return {.status = operation::object_metadata_status::delete_marker};
    }
    if (!projected->version.exists) {
      return {.status = operation::object_metadata_status::invalid};
    }
    return {.status = operation::object_metadata_status::found,
            .metadata = std::move(*projected)};
  }

  if (const auto *fallback =
        std::get_if<operation::metadata_source_head_fallback>(&*state)) {
    throw std::runtime_error {
      "FDB metadata projection contains an unprojectable HEAD: rejection=" +
      std::to_string(std::to_underlying(fallback->reason))
    };
  }

  return {
    .status = operation::object_metadata_status::delete_marker
  };
}

inline libfdb_catalog_head_read read_result_for(
  const data_pool_lookup pools,
  operation::metadata_capture_name capture,
  std::optional<libfdb_metadata_projection_state> state,
  std::optional<libfdb_metadata_projection_proof_header> proof,
  std::optional<domain::rgw::object_head> head)
{
  libfdb_metadata_projection_detail::projection_rows rows {
    .state = std::move(state),
    .proof = std::move(proof)
  };
  libfdb_async_detail::require_readable_projection(rows, capture);

  if (0 != rows.state->fallback_head_rows) {
    throw std::runtime_error {
      "SALad FoundationDB catalog HEAD projection is not readable"
    };
  }

  auto result = result_for(std::move(head));
  std::optional<operation::metadata_source_pool> storage_pool;

  // Metadata-only views trust published placement; payload readers resolve it:
  if (data_pool_lookup::required == pools && result.found()) {
    const auto id = result.metadata->storage.storage_version.pool;
    const auto found = std::ranges::find(
      rows.proof->data_pools, id, &operation::metadata_source_pool::id);

    if (std::ranges::end(rows.proof->data_pools) == found) {
      throw std::runtime_error {
        "FDB metadata projection HEAD names an unauthorized data pool"
      };
    }

    storage_pool = std::move(*found);
  }

  return {
    .result = std::move(result),
    .storage_pool = std::move(storage_pool),
    .projection_revision = {
      .bytes = std::move(capture.name)
    }
  };
}

inline stdexec::task<libfdb_catalog_head_read> read_projection(
  const data_pool_lookup pools,
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const data::object_name& object,
  operation::catalog_revision revision)
{
  operation::validate_catalog_revision(revision);
  auto capture = operation::metadata_capture_name {
    .scope = scope,
    .bucket = bucket,
    .name = std::move(revision.bytes)
  };
  auto state_key = key::metadata_projection_generation_state_key(
    scope, bucket, capture.name);
  auto head_key = key::metadata_projection_current_head_key(
    scope, bucket, capture.name, object);
  std::array<std::string, 2> projection_keys {
    datum::key::take_key(std::move(state_key)),
    datum::key::take_key(std::move(head_key))
  };
  auto [stored, head] = co_await libfdb_async_detail::fdbx::get_all<
    libfdb_metadata_projection_detail::projection_rows,
    domain::rgw::object_head>(txn, std::move(projection_keys), ceph::libfdb::read_mode::snapshot);
  auto rows = stored && !stored->external_proof ? std::move(*stored)
    : co_await libfdb_async_detail::complete_projection_rows(
        txn, std::move(stored), capture, ceph::libfdb::read_mode::snapshot);

  co_return read_result_for(
    pools, std::move(capture),
    std::move(rows.state), std::move(rows.proof), std::move(head));
}

inline stdexec::task<libfdb_catalog_head_read> read_projection_with_hint(
  const data_pool_lookup pools,
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding,
  const data::object_name& object,
  const operation::catalog_revision& revision_hint)
{
  auto capture = operation::metadata_capture_name {
    .scope = scope,
    .bucket = object.bucket,
    .name = revision_hint.bytes
  };
  auto active_key = key::catalog_authority_backend_active_key(
    scope, object.bucket);
  auto state_key = key::metadata_projection_generation_state_key(
    scope, object.bucket, capture.name);
  auto head_key = key::metadata_projection_current_head_key(
    scope, object.bucket, capture.name, object);
  std::array<std::string, 3> keys {
    datum::key::take_key(std::move(active_key)),
    datum::key::take_key(std::move(state_key)),
    datum::key::take_key(std::move(head_key))
  };
  auto [active, stored, head] = co_await libfdb_async_detail::fdbx::get_all<
    libfdb_catalog_authority_detail::catalog_activation,
    libfdb_metadata_projection_detail::projection_rows,
    domain::rgw::object_head>(txn, std::move(keys), ceph::libfdb::read_mode::snapshot);
  auto receipt = active && !active->external_receipt
    ? libfdb_catalog_authority_detail::require_active_catalog_receipt(
        std::move(active->active), std::move(active->receipt), binding)
    : co_await libfdb_async_detail::admit_receipt(
        txn, std::move(active), scope, object.bucket, binding, ceph::libfdb::read_mode::snapshot);

  if (!receipt.current_head) {
    co_return libfdb_catalog_head_read {
      .projection_revision = std::move(receipt.source_revision)
    };
  }

  if (receipt.source_revision.bytes != capture.name) {
    co_return co_await read_projection(
      pools, txn, scope, object.bucket, object,
      std::move(receipt.source_revision));
  }

  auto rows = stored && !stored->external_proof ? std::move(*stored)
    : co_await libfdb_async_detail::complete_projection_rows(
        txn, std::move(stored), capture, ceph::libfdb::read_mode::snapshot);

  co_return read_result_for(
    pools, std::move(capture),
    std::move(rows.state), std::move(rows.proof), std::move(head));
}

} // namespace rgw::salad::integration::libfdb_catalog_head_detail

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

// An empty read result means that listing authority is active but this
// generation never claimed current-HEAD authority. A metadata result,
// including a missing-object result, is authoritative:
// Validate authority, its durable capability, projection evidence, and the
// selected HEAD row in one FoundationDB transaction:
class libfdb_catalog_head_source final {
  ceph::libfdb::database_handle database;
  data::metadata_source_scope scope;
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding;
  libfdb_transaction_detail::control control;
  optional_yield y;

 public:
  libfdb_catalog_head_source(
    ceph::libfdb::database_handle database,
    data::metadata_source_scope scope,
    const operation::catalog_authority_binding<
      operation::foundationdb_catalog_store> binding,
    libfdb_transaction_detail::control control,
    optional_yield y = null_yield)
    : database(std::move(database)),
      scope(std::move(scope)),
      binding(binding),
      control(std::move(control)),
      y(y)
  {
    if (!this->database ||
        !operation::valid_metadata_source_scope(this->scope) ||
        !this->control.deadline) {
      throw std::invalid_argument {
        "SALad FoundationDB catalog HEAD requires a database, source "
        "scope, and deadline"
      };
    }
  }

  operation::catalog_placement placement(const data::bucket_identity& bucket)
  {
    return libfdb_async_detail::transact<ceph::libfdb::commit_after_op::no_commit>(
      database, control, y,
      [this, &bucket](ceph::libfdb::transaction_handle& txn)
        -> stdexec::task<operation::catalog_placement> {
        auto receipt = co_await libfdb_async_detail::read_receipt(
          txn, scope, bucket, binding, ceph::libfdb::read_mode::snapshot);
        const operation::metadata_capture_name capture {
          .scope = scope, .bucket = bucket, .name = std::move(receipt.source_revision.bytes)
        };
        auto rows = co_await libfdb_async_detail::read_projection_rows(
          txn, capture, ceph::libfdb::read_mode::snapshot);
        libfdb_async_detail::require_readable_projection(rows, capture);
        auto& proof = *rows.proof;

        co_return operation::catalog_placement {
          .bucket_marker = std::move(proof.bucket_marker),
          .index_generation = proof.index_generation,
          .index = proof.index,
          .index_pool = std::move(proof.index_pool),
          .data_pools = std::move(proof.data_pools)
        };
      }).value;
  }

  libfdb_catalog_head_read read(
    const data_pool_lookup pools,
    const data::object_name& object,
    const std::optional<operation::catalog_revision>& revision_hint = {})
  {
    operation::validate_metadata_source_object_name(object);

    if (revision_hint) {
      operation::validate_catalog_revision(*revision_hint);
    }

    try {
      return libfdb_async_detail::transact<ceph::libfdb::commit_after_op::no_commit>(database,
        control, y,
        [this, pools, &object, &revision_hint](
          ceph::libfdb::transaction_handle& txn) -> stdexec::task<libfdb_catalog_head_read> {
          if (revision_hint) {
            co_return co_await libfdb_catalog_head_detail::read_projection_with_hint(
              pools, txn, scope, binding, object, *revision_hint);
          }

          auto receipt = co_await libfdb_async_detail::read_receipt(
              txn, scope, object.bucket, binding, ceph::libfdb::read_mode::snapshot);

          if (!receipt.current_head) {
            co_return libfdb_catalog_head_read {
              .projection_revision = std::move(receipt.source_revision)
            };
          }

          co_return co_await libfdb_catalog_head_detail::read_projection(
            pools, txn, scope, object.bucket, object,
            std::move(receipt.source_revision));
        }).value;
    } catch (const std::invalid_argument& error) {
      // Request validation is above; this failure describes stored state.
      throw std::runtime_error {error.what()};
    }
  }
};

} // namespace rgw::salad::integration
