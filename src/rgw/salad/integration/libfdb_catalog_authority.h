// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "keyspace/catalog_authority.h"
#include "operation/catalog_authority_io.h"
#include "operation/catalog_source_revision.h"
#include "salad/integration/libfdb_metadata_projection.h"
#include "salad/integration/libfdb_transaction.h"
#include "salad/integration/libfdb_value.h"

#include <array>
#include <cerrno>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <exception>
#include <expected>
#include <optional>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace libfdb_catalog_authority_detail {

using active_catalog_generation = operation::catalog_backend_generation<
  operation::foundationdb_catalog_store>;

// Decode while native bytes are available. Defer failures until receipt admission so
// an inactive generation keeps its existing ESTALE priority and hint invalidation.
struct catalog_receipt final
{
  std::expected<operation::prepared_catalog_generation, std::exception_ptr> decoded;

  void operator()(const char* data, const std::size_t size) noexcept
  {
    try {
      decoded = operation::decode_prepared_catalog_generation(std::span{
        reinterpret_cast<const std::uint8_t*>(data), size});
    } catch (...) {
      decoded = std::unexpected(std::current_exception());
    }
  }

  operation::prepared_catalog_generation take() &&
  {
    if (!decoded) {
      std::rethrow_exception(decoded.error());
    }
    return std::move(*decoded);
  }
};

struct catalog_activation final
{
  active_catalog_generation active;
  std::optional<catalog_receipt> receipt;
  bool external_receipt = false;
  bool split_storage = false;

  void operator()(const char* data, const std::size_t size)
  {
    receipt.reset();
    external_receipt = false;
    split_storage = false;

    const auto bytes = std::span {reinterpret_cast<const std::uint8_t*>(data), size};
    zpp::bits::in in(bytes);
    std::uint16_t schema = 0;
    in(schema).or_throw();

    if (operation::catalog_backend_schema_version == schema) {
      active = datum::from_bytes<active_catalog_generation>(bytes);
      external_receipt = true;
      split_storage = true;
      return;
    }

    if (libfdb_value_detail::paired_record_schema_version != schema) {
      throw std::invalid_argument {"SALAD FDB catalog activation has an unsupported schema"};
    }

    in(active).or_throw();

    // Receipt failures remain deferred until the active binding is admitted:
    try
     {
      std::optional<operation::prepared_catalog_generation> decoded;
      in(decoded).or_throw();
      external_receipt = !decoded;

      if (decoded) {
        operation::validate_prepared_catalog_generation(*decoded);
        receipt.emplace().decoded = std::move(*decoded);
      }
     }
    catch (const std::system_error& error)
     {
      receipt.emplace().decoded = std::unexpected(
        std::make_exception_ptr(std::runtime_error {error.what()}));
     }
    catch (...)
     {
      receipt.emplace().decoded = std::unexpected(std::current_exception());
     }
  }
};

inline void write_activation(ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope, const data::bucket_identity& bucket,
  const active_catalog_generation& active,
  const operation::prepared_catalog_generation* receipt)
{
  libfdb_value_detail::write_record_pair(txn,
    key::catalog_authority_backend_active_key(scope, bucket),
    key::catalog_authority_backend_active_receipt_key(scope, bucket), active, receipt);
}

inline catalog_activation read_activation(ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope, const data::bucket_identity& bucket)
{
  auto record = libfdb_value_detail::read_value<catalog_activation>(
    txn, key::catalog_authority_backend_active_key(scope, bucket));

  if (!record) {
    catalog_activation missing;
    missing.receipt = libfdb_value_detail::read_value<catalog_receipt>(
      txn, key::catalog_authority_backend_active_receipt_key(scope, bucket));
    return missing;
  }

  if (record->external_receipt) {
    record->receipt = libfdb_value_detail::read_value<catalog_receipt>(
      txn, key::catalog_authority_backend_active_receipt_key(scope, bucket));
  }

  if (record->split_storage && (!record->receipt || record->receipt->decoded)) {
    operation::validate_catalog_backend_generation(record->active);
    write_activation(txn, scope, bucket, record->active,
      record->receipt ? &*record->receipt->decoded : nullptr);
  }

  return std::move(*record);
}

inline auto read_active(
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
  -> active_catalog_generation
{
  auto record = read_activation(txn, scope, bucket);
  operation::validate_catalog_backend_generation(record.active);

  return std::move(record.active);
}

inline auto read_active_receipt(
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
  -> std::optional<operation::prepared_catalog_generation>
{
  auto record = read_activation(txn, scope, bucket);
  auto& receipt = record.receipt;

  if (!receipt) {
    return std::nullopt;
  }

  return std::move(*receipt).take();
}

inline operation::prepared_catalog_generation require_active_receipt(
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const operation::catalog_authority_generation generation)
{
  auto prepared = read_active_receipt(txn, scope, bucket);

  if (!prepared || generation != prepared->generation) {
    throw operation::catalog_authority_contradiction {
      "SALad FoundationDB active generation has no matching receipt"
    };
  }

  return std::move(*prepared);
}

// The active generation and its receipt form one backend-local capability:
inline operation::prepared_catalog_generation require_active_catalog_receipt(
  std::optional<active_catalog_generation> active,
  std::optional<catalog_receipt> receipt_value,
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding)
{
  if (!active) {
    throw std::system_error {
      std::error_code {ESTALE, std::generic_category()},
      "SALad FoundationDB catalog generation is not active"
    };
  }

  operation::validate_catalog_backend_generation(*active);

  if (!operation::accepts_catalog_generation(*active, binding)) {
    throw std::system_error {
      std::error_code {ESTALE, std::generic_category()},
      "SALad FoundationDB catalog generation is not active"
    };
  }

  if (!receipt_value) {
    throw std::system_error {
      std::error_code {ESTALE, std::generic_category()},
      "SALad FoundationDB catalog activation receipt is missing"
    };
  }

  auto receipt = std::move(*receipt_value).take();

  if (binding.generation != receipt.generation) {
    throw std::system_error {
      std::error_code {ESTALE, std::generic_category()},
      "SALad FoundationDB catalog activation receipt is stale"
    };
  }

  return receipt;
}

inline operation::prepared_catalog_generation require_active_catalog_receipt(
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding)
{
  auto record = read_activation(txn, scope, bucket);
  return require_active_catalog_receipt(
    std::move(record.active), std::move(record.receipt), binding);
}

} // namespace libfdb_catalog_authority_detail

// This is the backend-local authority boundary. Its active generation is
// distinct from the older projection selector, and every administrative
// mutation checks the distributed execution epoch in its FDB transaction:
class libfdb_catalog_authority final {
  ceph::libfdb::database_handle database;
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  libfdb_metadata_projection_target projection;
  std::chrono::milliseconds operation_timeout;

  static void require_not_cancelled(std::stop_token cancellation)
  {
    if (cancellation.stop_requested()) {
      throw std::system_error {
        std::make_error_code(std::errc::operation_canceled),
        "SALad FoundationDB catalog authority operation"
      };
    }
  }

  static void throw_failure(operation::metadata_convergence_failure failure)
  {
    std::visit([](auto&& error) {
      using error_type = std::remove_cvref_t<decltype(error)>;

      if constexpr (std::same_as<
                      error_type, operation::metadata_capture_failure>) {
        if (operation::metadata_capture_failure_kind::cancelled ==
              error.kind) {
          throw std::system_error {
            std::make_error_code(std::errc::operation_canceled),
            error.reason
          };
        }
      }

      if constexpr (std::same_as<
                      error_type, operation::metadata_generation_failure>) {
        if (operation::metadata_generation_failure_kind::cancelled ==
              error.kind) {
          throw std::system_error {
            std::make_error_code(std::errc::operation_canceled),
            error.reason
          };
        }
      }

      throw std::runtime_error {std::move(error.reason)};
    }, std::move(failure));

    std::unreachable();
  }

  operation::metadata_capture_name capture_for(
    const operation::catalog_authority_transition& transition) const
  {
    return operation::catalog_source_capture_for(scope, bucket, transition);
  }

  libfdb_transaction_detail::control control_for(
    std::stop_token cancellation) const
  {
    return {
      .stop = cancellation,
      .deadline = std::chrono::steady_clock::now() + operation_timeout
    };
  }

  void fence_execution(
    ceph::libfdb::transaction_handle& txn,
    operation::catalog_execution_epoch execution) const
  {
    operation::validate_catalog_execution_epoch(execution);

    const auto storage_key = key::catalog_authority_backend_execution_key(
      scope, bucket);
    const auto current = libfdb_value_detail::read_value<
      operation::catalog_execution_epoch>(txn, storage_key);

    if (current) {
      operation::validate_catalog_execution_epoch(*current);

      if (execution.value < current->value) {
        throw std::system_error {
          std::error_code {ESTALE, std::generic_category()},
          "stale SALad FoundationDB catalog executor"
        };
      }
    }

    if (!current || *current != execution) {
      libfdb_value_detail::write_value(txn, storage_key, execution);
    }
  }

  auto read_active(
    ceph::libfdb::transaction_handle& txn) const
    -> operation::catalog_backend_generation<
         operation::foundationdb_catalog_store>
  {
    return libfdb_catalog_authority_detail::read_active(
      txn, scope, bucket);
  }

  auto read_active_receipt(
    ceph::libfdb::transaction_handle& txn) const
    -> std::optional<operation::prepared_catalog_generation>
  {
    return libfdb_catalog_authority_detail::read_active_receipt(
      txn, scope, bucket);
  }

  void write_active(ceph::libfdb::transaction_handle& txn,
    const libfdb_catalog_authority_detail::active_catalog_generation& active) const
  {
    auto record = libfdb_catalog_authority_detail::read_activation(txn, scope, bucket);
    libfdb_catalog_authority_detail::write_activation(txn, scope, bucket, active,
      record.receipt && record.receipt->decoded ? &*record.receipt->decoded : nullptr);
  }

  auto read_prepared(
    ceph::libfdb::transaction_handle& txn,
    const operation::catalog_authority_transition& transition) const
    -> std::optional<operation::prepared_catalog_generation>
  {
    auto receipt = libfdb_value_detail::read_value<
        libfdb_catalog_authority_detail::catalog_receipt>(
        txn,
        key::catalog_authority_backend_prepared_key(
          scope, bucket, transition.identity.value));

    if (!receipt) {
      return std::nullopt;
    }

    return std::move(*receipt).take();
  }

  operation::prepared_catalog_generation require_active_receipt(
    ceph::libfdb::transaction_handle& txn,
    const operation::catalog_authority_generation generation) const
  {
    return libfdb_catalog_authority_detail::require_active_receipt(
      txn, scope, bucket, generation);
  }

  bool require_preparable_projection(
    ceph::libfdb::transaction_handle& txn,
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision) const
  {
    const auto capture = capture_for(transition);

    if (capture.name != revision.bytes) {
      throw std::invalid_argument {
        "SALad FoundationDB preparation names another source capture"
      };
    }

    const operation::metadata_convergence_request request {
      .capture = capture,
      .role = operation::metadata_activation_role::advisory
    };
    const auto rows =
      libfdb_metadata_projection_detail::read_projection_rows(txn, capture);
    libfdb_metadata_projection_detail::validate_projection_rows(
      rows, request);

    if (!rows.state ||
        libfdb_metadata_projection_phase::activation_pending !=
          rows.state->phase) {
      throw operation::catalog_authority_contradiction {
        "SALad FoundationDB catalog projection is not ready to prepare"
      };
    }

    if (0 != rows.state->fallback_exact_rows) {
      throw operation::catalog_authority_contradiction {
        "SALad FoundationDB catalog projection contains fallback rows"
      };
    }

    return 0 == rows.state->fallback_head_rows;
  }

  void verify_preparable_projection(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision,
    std::stop_token cancellation) const
  {
    const auto control = control_for(cancellation);
    libfdb_transaction_detail::transact(
      database,
      control,
      [this, &transition, &revision](auto& txn) {
        std::ignore = require_preparable_projection(
          txn, transition, revision);
      });
  }

 public:
  libfdb_catalog_authority(
    ceph::libfdb::database_handle database,
    data::metadata_source_scope scope,
    data::bucket_identity bucket,
    const std::chrono::milliseconds operation_timeout =
      libfdb_metadata_projection_operation_timeout)
    : database(std::move(database)),
      scope(std::move(scope)),
      bucket(std::move(bucket)),
      projection(this->database, operation_timeout),
      operation_timeout(operation_timeout)
  {
    if (!this->database ||
        !operation::valid_metadata_source_scope(this->scope) ||
        !operation::valid_metadata_source_bucket(this->bucket)) {
      throw std::invalid_argument {
        "SALad FoundationDB catalog authority requires a valid identity"
      };
    }
  }

  [[nodiscard]] const ceph::libfdb::database_handle& database_handle()
    const noexcept
  {
    return database;
  }

  [[nodiscard]] const data::metadata_source_scope& source_scope()
    const noexcept
  {
    return scope;
  }

  [[nodiscard]] const data::bucket_identity& bucket_identity() const noexcept
  {
    return bucket;
  }

  template <operation::metadata_capture_service CaptureT>
  auto copy_target(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_execution_epoch execution,
    CaptureT& captures,
    const std::stop_token cancellation = {})
    -> std::optional<operation::catalog_revision>
  {
    operation::validate_catalog_authority_transition(transition);
    operation::validate_catalog_execution_epoch(execution);
    require_not_cancelled(cancellation);

    const auto capture = capture_for(transition);
    auto captured = captures.advance(capture, cancellation);

    if (!captured) {
      throw_failure(operation::metadata_convergence_failure {
        std::in_place_type<operation::metadata_capture_failure>,
        std::move(captured.error())
      });
    }

    if (captured->working()) {
      return std::nullopt;
    }

    if (const auto reason = captured->invalidation_reason()) {
      throw std::runtime_error {std::string {*reason}};
    }

    const auto *ready = std::get_if<operation::metadata_capture_ready>(
      &captured->state);

    if (nullptr == ready) {
      throw std::runtime_error {
        "SALad FoundationDB catalog source capture is not ready"
      };
    }

    const operation::metadata_convergence_request request {
      .capture = capture,
      .role = operation::metadata_activation_role::advisory
    };
    auto generated = projection.advance(
      request, *ready, captures, cancellation);

    if (!generated) {
      throw_failure(std::move(generated.error()));
    }

    if (std::holds_alternative<operation::metadata_convergence_materializing>(
          *generated) ||
        std::holds_alternative<operation::metadata_convergence_verifying>(
          *generated)) {
      return std::nullopt;
    }

    if (!std::holds_alternative<
          operation::metadata_convergence_activation_pending>(*generated)) {
      throw std::runtime_error {
        "SALad FoundationDB catalog projection reached an invalid state"
      };
    }

    auto validation = captures.validate(capture, cancellation);

    if (!validation) {
      throw_failure(operation::metadata_convergence_failure {
        std::in_place_type<operation::metadata_capture_failure>,
        std::move(validation.error())
      });
    }

    const auto *validated = std::get_if<operation::metadata_capture_ready>(
      &*validation);

    if (nullptr == validated || *ready != *validated) {
      throw std::runtime_error {
        "SALad FoundationDB catalog source proof changed during copy"
      };
    }

    operation::catalog_revision revision {
      .bytes = capture.name
    };
    verify_preparable_projection(transition, revision, cancellation);

    return revision;
  }

  operation::prepared_catalog_generation prepare_target(
    const operation::catalog_authority_transition& transition,
    const operation::catalog_revision& revision,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    operation::validate_catalog_authority_transition(transition);
    operation::validate_catalog_revision(revision);
    require_not_cancelled(cancellation);

    const auto control = control_for(cancellation);

    return libfdb_transaction_detail::transact(
        database,
        control,
        [this, &transition, &revision, execution](auto& txn) {
          fence_execution(txn, execution);
          const operation::prepared_catalog_generation expected {
            .transition = transition.identity,
            .generation = transition.target_generation,
            .source_revision = revision,
            .current_head = require_preparable_projection(
              txn, transition, revision)
          };

          const auto active = read_active(txn);

          if (active.active_generation) {
            throw operation::catalog_authority_contradiction {
              "SALad FoundationDB target is already active"
            };
          }

          const auto prepared = read_prepared(txn, transition);

          if (prepared && *prepared != expected) {
            throw operation::catalog_authority_contradiction {
              "SALad FoundationDB target has another prepared receipt"
            };
          }

          if (!prepared) {
            libfdb_value_detail::write_value(
              txn,
              key::catalog_authority_backend_prepared_key(
                scope, bucket, transition.identity.value),
              expected);
          }

          return expected;
        }).value;
  }

  operation::catalog_revision source_revision(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    operation::validate_catalog_authority_transition(transition);
    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    return libfdb_transaction_detail::transact(
      database,
      control,
      [this, &transition, execution](auto& txn) {
        fence_execution(txn, execution);
        const auto active = read_active(txn);

        if (active.active_generation != transition.source_generation) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB source generation is not active"
          };
        }

        return require_active_receipt(
          txn, transition.source_generation).source_revision;
      }).value;
  }

  void disable_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    operation::validate_catalog_authority_transition(transition);
    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    libfdb_transaction_detail::transact(
      database,
      control,
      [this, &transition, execution](auto& txn) {
        fence_execution(txn, execution);
        std::ignore = require_active_receipt(
          txn, transition.source_generation);
        auto active = read_active(txn);

        if (active.active_generation &&
            active.active_generation != transition.source_generation) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB source names another active generation"
          };
        }

        if (active.active_generation) {
          active.active_generation.reset();
          write_active(txn, active);
        }

      });
  }

  void disable(
    const operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    libfdb_transaction_detail::transact(
      database,
      control,
      [this, execution](auto& txn) {
        fence_execution(txn, execution);
        auto active = read_active(txn);

        if (active.active_generation) {
          active.active_generation.reset();
          write_active(txn, active);
        }

      });
  }

  void restore_source(
    const operation::catalog_authority_transition& transition,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    operation::validate_catalog_authority_transition(transition);
    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    libfdb_transaction_detail::transact(
      database,
      control,
      [this, &transition, execution](auto& txn) {
        fence_execution(txn, execution);
        auto active = read_active(txn);

        if (active.active_generation &&
            active.active_generation != transition.source_generation) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB catalog has another active generation"
          };
        }

        std::ignore = require_active_receipt(
          txn, transition.source_generation);

        if (!active.active_generation) {
          active.active_generation = transition.source_generation;
          write_active(txn, active);
        }

      });
  }

  void activate_target(
    const operation::catalog_authority_transition& transition,
    const operation::prepared_catalog_generation& expected,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    operation::validate_catalog_authority_transition(transition);
    operation::validate_prepared_catalog_generation(expected);

    if (!operation::preparation_matches(expected, transition)) {
      throw std::invalid_argument {
        "SALad FoundationDB activation receipt names another transition"
      };
    }

    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    libfdb_transaction_detail::transact(
      database,
      control,
      [this, &transition, &expected, execution](auto& txn) {
        fence_execution(txn, execution);
        auto active = read_active(txn);

        if (active.active_generation &&
            active.active_generation != transition.target_generation) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB catalog has another active generation"
          };
        }

        const auto prepared = read_prepared(txn, transition);

        if (!prepared || *prepared != expected) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB activation has no matching receipt"
          };
        }

        if (active.active_generation) {
          const auto active_receipt = read_active_receipt(txn);

          if (!active_receipt ||
              !operation::active_receipt_descends_from(
                *active_receipt, *prepared)) {
            throw operation::catalog_authority_contradiction {
              "SALad FoundationDB active receipt is inconsistent"
            };
          }

          return;
        }

        active.active_generation = transition.target_generation;
        libfdb_catalog_authority_detail::write_activation(
          txn, scope, bucket, active, &*prepared);

      });
  }

  void confirm_active(
    operation::catalog_authority_generation generation,
    operation::catalog_execution_epoch execution,
    const std::stop_token cancellation = {})
  {
    require_not_cancelled(cancellation);
    const auto control = control_for(cancellation);

    libfdb_transaction_detail::transact(
      database,
      control,
      [this, generation, execution](auto& txn) {
        fence_execution(txn, execution);
        const auto active = read_active(txn);

        if (active.active_generation != generation) {
          throw operation::catalog_authority_contradiction {
            "SALad FoundationDB catalog generation is not active"
          };
        }

        std::ignore = require_active_receipt(txn, generation);

      });
  }
};

} // namespace rgw::salad::integration
