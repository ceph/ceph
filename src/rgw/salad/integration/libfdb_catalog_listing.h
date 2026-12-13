// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_LISTING_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_LISTING_H

#include "libfdb_catalog_read.h"
#include "libfdb_listing.h"
#include "operation/object_listing.h"

#include <stdexcept>
#include <utility>

namespace rgw::salad::integration {

// Reads the generation selected by central authority only while the matching
// FDB-local activation receipt remains visible in the same transaction:
class libfdb_catalog_listing_source final {
  ceph::libfdb::database_handle database;
  data::metadata_source_scope scope;
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding;
  libfdb_transaction_detail::control control;
  optional_yield y;

 public:
  libfdb_catalog_listing_source(
    ceph::libfdb::database_handle database,
    data::metadata_source_scope scope,
    operation::catalog_authority_binding<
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
        "SALad FoundationDB catalog listing requires a database, source "
        "scope, and deadline"
      };
    }
  }

  auto read_page(data::object_list_query request)
    -> operation::object_listing_page
  {
    if (!operation::valid_metadata_source_bucket(request.bucket)) {
      throw std::invalid_argument {"SALad catalog listing bucket is invalid"};
    }

    operation::detail::validate_object_listing_query(request);

    try {
      auto source = libfdb_async_detail::transact<ceph::libfdb::commit_after_op::no_commit>(database,
        control, y,
        [this, &request](ceph::libfdb::transaction_handle& txn)
          -> stdexec::task<operation::object_listing_page> {
          auto receipt = co_await libfdb_async_detail::read_receipt(
              txn, scope, request.bucket, binding, ceph::libfdb::read_mode::snapshot);

          const operation::metadata_capture_name capture {
            .scope = scope,
            .bucket = request.bucket,
            .name = std::move(receipt.source_revision.bytes)
          };
          const auto rows = co_await libfdb_async_detail::read_projection_rows(
              txn, capture, ceph::libfdb::read_mode::snapshot);
          libfdb_async_detail::require_readable_projection(rows, capture);

          co_return co_await libfdb_listing_detail::read_projected_page(
            txn, capture, request);
        });

      source.value.bucket = std::move(request.bucket);
      return std::move(source.value);
    } catch (const std::invalid_argument& error) {
      // Request validation is above; this failure describes stored state.
      throw std::runtime_error {error.what()};
    }
  }
};

static_assert(operation::object_listing_page_source<
              libfdb_catalog_listing_source>);

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_LISTING_H
