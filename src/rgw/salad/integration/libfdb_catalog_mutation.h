// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_MUTATION_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_MUTATION_H

#include <datum/codec/zpp.h>

#include "libfdb_catalog_read.h"
#include "salad/integration/libfdb_transaction.h"
#include "operation/catalog_mutation.h"
#include "operation/metadata_capture_materialization.h"
#include "operation/metadata_source_producer.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t libfdb_catalog_mutation_schema_version = 1;

struct libfdb_catalog_mutation_receipt final {
  std::uint16_t schema_version = libfdb_catalog_mutation_schema_version;
  operation::catalog_authority_generation generation;
  std::string capture;

  constexpr bool operator==(
    const libfdb_catalog_mutation_receipt&) const = default;
};

auto serialize(const libfdb_catalog_mutation_receipt& value)
  -> decltype(datum::checked_members<3>(value));

// Applies one canonical, replay-safe source outcome to the exact FDB catalog
// generation named by the already-frozen authority binding:
class libfdb_catalog_mutation_sink final {
 public:
  enum class replay_authority {
    committed_generation,
    active_generation
  };

 private:
  ceph::libfdb::database_handle database;
  data::metadata_source_scope scope;
  data::bucket_identity bucket;
  operation::catalog_authority_binding<
    operation::foundationdb_catalog_store> binding;
  libfdb_transaction_detail::control control;
  optional_yield y;

  struct writable_projection final {
    operation::metadata_capture_name capture;
    libfdb_metadata_projection_partition_proof proof;
    operation::prepared_catalog_generation receipt;
  };

  static void require_authoritative_listing(
    const operation::metadata_source_event& event)
  {
    for (const auto& change : event.changes) {
      if (std::ranges::any_of(change.exact, [](const auto& exact) {
            return std::holds_alternative<
              operation::metadata_source_listing_fallback>(exact);
          })) {
        throw std::invalid_argument {
          "SALad FoundationDB authority cannot publish a fallback row"
        };
      }
    }
  }

  static bool preserves_current_head(
    const operation::metadata_source_event& event)
  {
    return std::ranges::none_of(event.changes, [](const auto& change) {
      if (!change.current) {
        return false;
      }

      const auto *current = std::get_if<
        operation::metadata_source_current_projected>(&*change.current);

      return nullptr != current && std::holds_alternative<
        operation::metadata_source_head_fallback>(current->head);
    });
  }

  static void validate_receipt(
    const libfdb_catalog_mutation_receipt& receipt)
  {
    if (libfdb_catalog_mutation_schema_version != receipt.schema_version ||
        0 == receipt.generation.value || std::empty(receipt.capture)) {
      throw std::runtime_error {
        "SALad FoundationDB catalog mutation receipt is malformed"
      };
    }
  }

  static void validate_events(
    const operation::metadata_source_epoch_partition& partition,
    const std::span<const operation::metadata_capture_event_record> events,
    const operation::metadata_source_event_position target,
    const std::string_view token,
    const data::bucket_identity& bucket)
  {
    operation::validate_metadata_source_epoch_partition(partition);
    operation::require_metadata_source_token(token);

    if (0 == target.value ||
        (!std::empty(events) && target < events.back().position) ||
        (!std::empty(events) && 0 == events.front().position.value)) {
      throw std::invalid_argument {
        "SALad FoundationDB catalog mutation has an invalid source range"
      };
    }

    if (!std::empty(events)) {
      // The source converter admitted event contents; retain runtime sequence and wire bounds:
      operation::validate_metadata_capture_event_positions(
        events,
        operation::metadata_source_event_position {
          .value = events.front().position.value - 1
        },
        events.back().position);
    }

    for (const auto& record : events) {
      if (operation::metadata_source_producer_schema_version != record.event.schema_version) {
        throw std::runtime_error {"SALad catalog mutation event has an unsupported schema"};
      }

      operation::require_metadata_source_token(record.event.token);

      if (std::empty(record.event.changes) ||
          operation::maximum_metadata_source_event_changes < std::size(record.event.changes)) {
        throw std::invalid_argument {"SALad catalog mutation event has an invalid change count"};
      }

      for (const auto& change : record.event.changes) {
        if (change.object.bucket != bucket || std::empty(change.exact) ||
            operation::maximum_metadata_source_exact_changes < std::size(change.exact)) {
          throw std::invalid_argument {"SALad catalog mutation change has an invalid source or size"};
        }
      }

      require_authoritative_listing(record.event);

      if (record.position == target && record.event.token != token) {
        throw std::invalid_argument {
          "SALad FoundationDB catalog mutation target changed"
        };
      }
    }
  }

  stdexec::task<writable_projection> read_writable_projection(
    auto& txn,
    const operation::metadata_source_epoch_partition& partition,
    operation::prepared_catalog_generation prepared) const
  {
    namespace projection = libfdb_metadata_projection_detail;

    operation::metadata_capture_name capture {
      .scope = scope,
      .bucket = bucket,
      .name = prepared.source_revision.bytes
    };
    auto [stored, proof] = co_await libfdb_async_detail::fdbx::get_all<
      projection::projection_rows,
      libfdb_metadata_projection_partition_proof>(txn, std::array {
        datum::key::take_key(key::metadata_projection_generation_state_key(
          scope, bucket, capture.name)),
        datum::key::take_key(key::metadata_projection_generation_partition_proof_key(
          scope, bucket, capture.name, partition.ordinal))});
    const auto rows = stored && !stored->external_proof ? std::move(*stored)
      : co_await libfdb_async_detail::complete_projection_rows(txn, std::move(stored), capture);
    // Runtime admission trusts the published proof's historical observations:
    libfdb_async_detail::require_readable_projection(rows, capture);

    if (!proof) {
      throw std::runtime_error {
        "SALad FoundationDB catalog projection has no partition proof"
      };
    }

    if (proof->epoch != partition) {
      throw std::runtime_error {
        "SALad FoundationDB catalog mutation names another partition"
      };
    }

    co_return writable_projection {
      .capture = std::move(capture),
      .proof = std::move(*proof),
      .receipt = std::move(prepared)
    };
  }

  stdexec::task<writable_projection> read_writable_projection(
    auto& txn,
    const operation::metadata_source_epoch_partition& partition) const
  {
    auto prepared = co_await libfdb_async_detail::read_receipt(txn, scope, bucket, binding);

    co_return co_await read_writable_projection(txn, partition, std::move(prepared));
  }

  template <replay_authority Replay>
  auto read_mutation(auto& txn,
    const operation::metadata_source_epoch_partition& partition,
    std::string receipt_key) const
    -> stdexec::task<std::variant<libfdb_catalog_mutation_receipt, writable_projection>>
  {
    namespace fdbx = libfdb_async_detail::fdbx;

    if constexpr (replay_authority::active_generation == Replay) {
      // Foreground replay requires authority even when the mutation receipt already exists:
      auto [receipt, activation] = co_await fdbx::get_all<libfdb_catalog_mutation_receipt,
        libfdb_catalog_authority_detail::catalog_activation>(txn, std::array {
          std::move(receipt_key),
          datum::key::take_key(key::catalog_authority_backend_active_key(scope, bucket))});
      auto prepared = co_await libfdb_async_detail::admit_receipt(
        txn, std::move(activation), scope, bucket, binding);
      auto writable = co_await read_writable_projection(txn, partition, std::move(prepared));

      if (receipt) {
        co_return std::move(*receipt);
      }

      co_return std::move(writable);
    }

    if constexpr (replay_authority::committed_generation == Replay) {
      auto [receipt] = co_await fdbx::get_all<libfdb_catalog_mutation_receipt>(
        txn, std::array {std::move(receipt_key)});

      if (receipt) {
        co_return std::move(*receipt);
      }

      co_return co_await read_writable_projection(txn, partition);
    }
  }

 public:
  libfdb_catalog_mutation_sink(
    ceph::libfdb::database_handle database,
    data::metadata_source_scope scope,
    data::bucket_identity bucket,
    operation::catalog_authority_binding<
      operation::foundationdb_catalog_store> binding,
    libfdb_transaction_detail::control control,
    optional_yield y = null_yield)
    : database(std::move(database)),
      scope(std::move(scope)),
      bucket(std::move(bucket)),
      binding(binding),
      control(std::move(control)),
      y(y)
  {
    if (!this->database ||
        !operation::valid_metadata_source_scope(this->scope) ||
        !operation::valid_metadata_source_bucket(this->bucket) ||
        0 == this->binding.generation.value || !this->control.deadline) {
      throw std::invalid_argument {
        "SALad FoundationDB catalog mutation requires a database, valid "
        "identity, generation, and deadline"
      };
    }
  }

  operation::catalog_mutation_progress observe(
    const operation::metadata_source_epoch_partition& partition) const
  {
    operation::validate_metadata_source_epoch_partition(partition);

    auto result = libfdb_async_detail::transact<ceph::libfdb::commit_after_op::no_commit>(
      database,
      control, y,
      [this, &partition](auto& txn) -> stdexec::task<operation::catalog_mutation_progress> {
        auto projection = co_await read_writable_projection(txn, partition);

        co_return operation::catalog_mutation_progress {
          .capture = std::move(projection.capture.name),
          .applied_through =
            projection.proof.applied.events_applied_through
        };
      });

    return std::move(result.value);
  }

  template <replay_authority Replay = replay_authority::committed_generation>
  operation::catalog_mutation_progress apply(
    const operation::metadata_source_epoch_partition& partition,
    const std::span<const operation::metadata_capture_event_record> events,
    const operation::metadata_source_event_position target,
    const std::string_view token) const
  {
    namespace projection = libfdb_metadata_projection_detail;

    validate_events(partition, events, target, token, bucket);

    const auto receipt_key =
      key::catalog_authority_backend_mutation_receipt_key(
        scope, bucket, binding.generation.value, partition.ordinal,
        target.value, token);
    auto result = libfdb_async_detail::transact(
      database,
      control, y,
      [this, &partition, events, target, &receipt_key](auto& txn) -> stdexec::task<operation::catalog_mutation_progress> {
        auto state = co_await read_mutation<Replay>(
          txn, partition, std::string {datum::key::key_view(receipt_key)});

        if (const auto *receipt = std::get_if<libfdb_catalog_mutation_receipt>(&state)) {
          validate_receipt(*receipt);

          if (receipt->generation != binding.generation) {
            throw std::runtime_error {
              "SALad FoundationDB catalog mutation receipt has another "
              "generation"
            };
          }

          co_return operation::catalog_mutation_progress {
            .capture = receipt->capture,
            .applied_through = target
          };
        }

        auto& writable = std::get<writable_projection>(state);
        const auto& capture = writable.capture;
        const libfdb_catalog_mutation_receipt expected_receipt {
          .generation = binding.generation,
          .capture = capture.name
        };
        const auto proof_key =
          key::metadata_projection_generation_partition_proof_key(
            scope, bucket, capture.name, partition.ordinal);
        auto& proof = writable.proof;
        auto& active_receipt = writable.receipt;
        auto& applied_through = proof.applied.events_applied_through;
        auto preserves_head = true;

        if (target <= applied_through) {
          libfdb_value_detail::write_value(
            txn, receipt_key, expected_receipt);

          co_return operation::catalog_mutation_progress {
            .capture = capture.name,
            .applied_through = target
          };
        }

        const projection::projection_keys keys {.capture = capture};
        auto transaction_bytes = std::size_t {0};
        const auto observed = applied_through;

        for (const auto& record : events) {
          if (record.position <= applied_through) {
            continue;
          }

          if (record.position.value != 1 + applied_through.value) {
            break;
          }

          auto prepared = projection::prepare_event(keys, record);

          if (!prepared) {
            throw std::invalid_argument {
              "SALad FoundationDB catalog mutation exceeds its byte limit"
            };
          }

          if (!projection::account_bytes(
                transaction_bytes, prepared->bytes)) {
            break;
          }

          projection::apply_prepared_mutations(
            txn, prepared->mutations);
          preserves_head = preserves_head &&
            preserves_current_head(record.event);
          applied_through = record.position;
          libfdb_value_detail::write_value(
            txn,
            key::catalog_authority_backend_mutation_receipt_key(
              scope, bucket, binding.generation.value, partition.ordinal,
              record.position.value, record.event.token),
            expected_receipt);
        }

        if (observed != applied_through) {
          libfdb_value_detail::write_value(txn, proof_key, proof);
        }

        if (!preserves_head && active_receipt.current_head) {
          active_receipt.current_head = false;
          libfdb_catalog_authority_detail::write_activation(txn, scope, bucket,
            libfdb_catalog_authority_detail::active_catalog_generation {
              .active_generation = binding.generation}, &active_receipt);
        }

        const auto committed_bytes =
          co_await libfdb_async_detail::fdbx::approximate_commit_bytes(txn);

        if (committed_bytes < 0 ||
            libfdb_metadata_projection_transaction_bytes <
              static_cast<std::uint64_t>(committed_bytes)) {
          throw std::invalid_argument {
            "SALad FoundationDB catalog mutation exceeds its byte limit"
          };
        }

        co_return operation::catalog_mutation_progress {
          .capture = capture.name,
          .applied_through = applied_through
        };
      });

    return std::move(result.value);
  }
};

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_LIBFDB_CATALOG_MUTATION_H
