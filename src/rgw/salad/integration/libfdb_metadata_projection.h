// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_METADATA_PROJECTION_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_METADATA_PROJECTION_H

#include <datum/codec/zpp.h>

#include "keyspace/metadata_projection.h"
#include "salad/integration/libfdb_transaction.h"
#include "operation/metadata_continuous_convergence.h"
#include "operation/metadata_convergence_service.h"
#include "salad/integration/libfdb_value.h"

#include "fdb/scan.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t libfdb_metadata_projection_schema_version = 6;
inline constexpr std::size_t libfdb_metadata_projection_chunk_bytes =
  7'000'000;
inline constexpr std::size_t libfdb_metadata_projection_transaction_bytes =
  8'000'000;
// This deliberately loose bound covers every validated variable component,
// segment terminator, and escaped inner-key terminator in a projection key:
inline constexpr std::size_t maximum_libfdb_metadata_projection_key_bytes =
  4 * operation::maximum_metadata_source_object_bytes +
  16 * operation::maximum_metadata_source_identity_bytes;
inline constexpr std::uint64_t libfdb_metadata_verification_page_rows = 256;
inline constexpr int libfdb_metadata_verification_page_bytes = 1'000'000;
inline constexpr auto libfdb_metadata_projection_operation_timeout =
  std::chrono::seconds {5};

// The active pointer is a stable envelope which advertises the storage schema
// before a reader decodes the selected generation's state and proof:
struct libfdb_metadata_projection_schema final {
  std::uint16_t storage = 0;
  std::uint16_t source = 0;
  std::uint16_t projection = 0;
  std::uint16_t frontier = 0;

  constexpr bool operator==(
    const libfdb_metadata_projection_schema&) const = default;
};

inline constexpr libfdb_metadata_projection_schema
  current_libfdb_metadata_projection_schema {
    .storage = libfdb_metadata_projection_schema_version,
    .source = operation::metadata_source_cut_schema_version,
    .projection = operation::metadata_projection_schema_version,
    .frontier = operation::metadata_source_cut_schema_version
  };

[[nodiscard]] constexpr bool libfdb_metadata_projection_supports(
  const libfdb_metadata_projection_schema schema) noexcept
{
  return current_libfdb_metadata_projection_schema == schema;
}

static_assert(libfdb_metadata_projection_chunk_bytes <
              libfdb_metadata_projection_transaction_bytes);
static_assert(libfdb_metadata_projection_transaction_bytes <
              ceph::libfdb::limits::maximum_transaction_bytes);
static_assert(maximum_libfdb_metadata_projection_key_bytes <
              ceph::libfdb::limits::maximum_key_bytes);

enum struct libfdb_metadata_projection_phase : std::uint8_t {
  materializing,
  verifying,
  comparing,
  activation_pending,
  active,
  quarantined
};

enum struct libfdb_metadata_projection_page_kind : std::uint8_t {
  baseline,
  event
};

enum struct libfdb_metadata_projection_family : std::uint8_t {
  exact_listing,
  current_listing,
  current_head
};

// Partition members are stored separately so the proof remains valid for the
// largest native shard topology without exceeding FoundationDB's value limit:
struct libfdb_metadata_projection_proof_header final {
  std::uint16_t schema_version = libfdb_metadata_projection_schema_version;
  operation::metadata_convergence_request request;
  std::uint16_t source_schema = operation::metadata_source_cut_schema_version;
  std::uint16_t projection_schema =
    operation::metadata_projection_schema_version;
  std::string source_epoch;
  std::string bucket_marker;
  operation::metadata_source_revision bucket_instance_revision;
  operation::metadata_source_revision placement_configuration_revision;
  std::uint64_t index_generation = 0;
  data::bucket_index_layout index;
  operation::metadata_source_pool index_pool;
  std::vector<operation::metadata_source_pool> data_pools;
  std::uint16_t frontier_schema = operation::metadata_source_cut_schema_version;
  std::string frontier_token;
  std::string frontier_cut;
  std::uint32_t partition_count = 0;
  std::uint64_t source_pages = 0;

  constexpr bool operator==(
    const libfdb_metadata_projection_proof_header&) const = default;
};

struct libfdb_metadata_projection_partition_proof final {
  operation::metadata_source_epoch_partition epoch;
  operation::metadata_source_partition_frontier frontier;
  operation::metadata_continuous_position applied;

  constexpr bool operator==(
    const libfdb_metadata_projection_partition_proof&) const = default;
};

struct libfdb_metadata_projection_state final {
  std::uint16_t schema_version = libfdb_metadata_projection_schema_version;
  operation::metadata_convergence_request request;
  libfdb_metadata_projection_phase phase =
    libfdb_metadata_projection_phase::materializing;
  libfdb_metadata_projection_page_kind page_kind =
    libfdb_metadata_projection_page_kind::baseline;
  std::uint32_t partition = 0;
  std::uint64_t page = 0;
  std::uint64_t record = 0;
  std::uint64_t change = 0;
  std::uint64_t completed_units = 0;
  std::uint64_t total_units = 0;
  std::uint64_t fallback_exact_rows = 0;
  std::uint64_t fallback_head_rows = 0;
  libfdb_metadata_projection_family comparison_family =
    libfdb_metadata_projection_family::exact_listing;
  std::string comparison_cursor;
  std::string quarantine_reason;

  constexpr bool operator==(
    const libfdb_metadata_projection_state&) const = default;
};

struct libfdb_active_metadata_projection final {
  std::uint16_t schema_version = libfdb_metadata_projection_schema_version;
  std::string generation;
  operation::metadata_activation_role role =
    operation::metadata_activation_role::shadow;

  constexpr bool operator==(
    const libfdb_active_metadata_projection&) const = default;
};

auto serialize(const libfdb_metadata_projection_proof_header& value)
  -> decltype(datum::checked_members<17>(value));

auto serialize(const libfdb_metadata_projection_partition_proof& value)
  -> decltype(datum::checked_members<3>(value));

auto serialize(const libfdb_metadata_projection_state& value)
  -> decltype(datum::checked_members<15>(value));

auto serialize(const libfdb_active_metadata_projection& value)
  -> decltype(datum::checked_members<3>(value));

namespace libfdb_metadata_projection_detail {

using libfdb_transaction_detail::transact;
using libfdb_value_detail::read_value;
using libfdb_value_detail::write_value;

struct incompatible_schema final : std::runtime_error {
  using std::runtime_error::runtime_error;
};

inline void require_storage_schema(
  const std::uint16_t schema,
  const std::string_view record)
{
  if (current_libfdb_metadata_projection_schema.storage != schema) {
    throw incompatible_schema {
      "SALad FDB metadata " + std::string {record} +
      " has an unsupported schema"
    };
  }
}

struct projection_rows final
{
  std::optional<libfdb_metadata_projection_state> state;
  std::optional<libfdb_metadata_projection_proof_header> proof;
  bool external_proof = false;
  bool split_storage = false;

  void operator()(const char* data, const std::size_t size)
  {
    state.reset();
    proof.reset();
    external_proof = false;
    split_storage = false;

    const auto bytes = std::span {reinterpret_cast<const std::uint8_t*>(data), size};
    zpp::bits::in in(bytes);
    std::uint16_t schema = 0;
    in(schema).or_throw();

    if (libfdb_metadata_projection_schema_version == schema) {
      state = datum::from_bytes<libfdb_metadata_projection_state>(bytes);
      external_proof = true;
      split_storage = true;
      return;
    }

    if (libfdb_value_detail::paired_record_schema_version != schema) {
      throw incompatible_schema {"SALAD FDB projection record has an unsupported schema"};
    }

    in(state.emplace(), proof).or_throw();
    external_proof = !proof;
  }
};

inline void write_projection_rows(ceph::libfdb::transaction_handle& txn,
  const libfdb_metadata_projection_state& state,
  const libfdb_metadata_projection_proof_header* proof)
{
  const auto& capture = state.request.capture;
  libfdb_value_detail::write_record_pair(txn,
    key::metadata_projection_generation_state_key(capture.scope, capture.bucket, capture.name),
    key::metadata_projection_generation_proof_header_key(capture.scope, capture.bucket, capture.name),
    state, proof);
}

struct prepared_projection_mutation final {
  std::string storage_key;
  std::optional<std::vector<std::uint8_t>> value;
};

struct prepared_projection_change final {
  std::vector<prepared_projection_mutation> mutations;
  std::size_t bytes = 0;
};

struct prepared_projection_event final {
  operation::metadata_source_event_position position;
  std::vector<prepared_projection_mutation> mutations;
  std::size_t bytes = 0;
};

struct change_chunk final {
  std::vector<prepared_projection_mutation> mutations;
  std::uint64_t next_record = 0;
  std::uint64_t next_change = 0;
  bool page_complete = false;
  bool oversized = false;
};

inline projection_rows read_projection_rows(
  ceph::libfdb::transaction_handle& txn,
  const operation::metadata_capture_name& capture)
{
  const auto state_key =
    key::metadata_projection_generation_state_key(
      capture.scope, capture.bucket, capture.name);
  auto stored = read_value<projection_rows>(txn, state_key);
  auto rows = stored ? std::move(*stored) : projection_rows {};

  if (!stored || rows.external_proof) {
    rows.proof = read_value<libfdb_metadata_projection_proof_header>(txn,
      key::metadata_projection_generation_proof_header_key(
        capture.scope, capture.bucket, capture.name));
  }

  // Administrative transactions promote split records with their original conflicts:
  if (rows.state && rows.split_storage) {
    write_projection_rows(txn, *rows.state, rows.proof ? &*rows.proof : nullptr);
  }

  return rows;
}

inline std::uint64_t source_pages_for(
  const operation::metadata_source_frontier& frontier)
{
  auto pages = std::uint64_t {0};

  for (const auto& partition : frontier.partitions) {
    if (std::numeric_limits<std::uint64_t>::max() - pages <
          partition.baseline_pages ||
        std::numeric_limits<std::uint64_t>::max() -
          partition.baseline_pages - pages < partition.event_pages) {
      throw std::overflow_error {
        "SALad metadata projection page count overflow"
      };
    }

    pages += partition.baseline_pages + partition.event_pages;
  }

  if (std::numeric_limits<std::uint64_t>::max() / 2 < pages) {
    throw std::overflow_error {
      "SALad metadata projection work count overflow"
    };
  }

  return pages;
}

inline libfdb_metadata_projection_proof_header proof_header_for(
  const operation::metadata_convergence_request& request,
  const operation::metadata_capture_ready& capture)
{
  operation::validate_metadata_activation_witness({
    .capture = request.capture,
    .role = request.role,
    .frontier = capture.frontier
  });

  const auto& epoch = *capture.epoch();
  const auto& frontier = *capture.frontier;

  auto proof = libfdb_metadata_projection_proof_header {
    .request = request,
    .source_schema = epoch.schema_version,
    .projection_schema = epoch.projection_schema,
    .source_epoch = epoch.epoch,
    .bucket_marker = epoch.bucket_marker,
    .bucket_instance_revision = epoch.bucket_instance_revision,
    .placement_configuration_revision =
      epoch.placement_configuration_revision,
    .index_generation = epoch.index_generation,
    .index = epoch.index,
    .index_pool = epoch.index_pool,
    .data_pools = epoch.data_pools,
    .frontier_schema = frontier.schema_version,
    .frontier_token = frontier.token,
    .frontier_cut = frontier.cut,
    .partition_count = static_cast<std::uint32_t>(epoch.partitions.size()),
    .source_pages = source_pages_for(frontier)
  };

  return proof;
}

inline void validate_proof_header(
  const libfdb_metadata_projection_proof_header& proof)
{
  if (!libfdb_metadata_projection_supports({
        .storage = proof.schema_version,
        .source = proof.source_schema,
        .projection = proof.projection_schema,
        .frontier = proof.frontier_schema
      })) {
    throw incompatible_schema {
      "SALad FDB metadata projection proof has an unsupported schema"
    };
  }

  if (!operation::valid_metadata_convergence_request(proof.request) ||
      proof.source_epoch.empty() || proof.bucket_marker.empty() ||
      proof.frontier_token != proof.request.capture.name ||
      proof.frontier_cut != proof.request.capture.name ||
      0 == proof.partition_count ||
      proof.partition_count != proof.index.shards ||
      0 == proof.source_pages ||
      std::numeric_limits<std::uint64_t>::max() / 2 < proof.source_pages) {
    throw std::runtime_error {
      "SALad FDB metadata projection proof header is invalid"
    };
  }

  operation::validate_metadata_source_epoch_description(
    operation::metadata_source_epoch_description_view {
      .schema_version = proof.source_schema,
      .projection_schema = proof.projection_schema,
      .scope = proof.request.capture.scope,
      .epoch = proof.source_epoch,
      .bucket = proof.request.capture.bucket,
      .bucket_marker = proof.bucket_marker,
      .bucket_instance_revision = proof.bucket_instance_revision,
      .placement_configuration_revision =
        proof.placement_configuration_revision,
      .index_generation = proof.index_generation,
      .index = proof.index,
      .index_pool = proof.index_pool,
      .data_pools = proof.data_pools
    });
}

// Compare a proof and source epoch after their enclosing state and request
// validators have established both invariants:
inline bool proof_header_describes_epoch(
  const libfdb_metadata_projection_proof_header& proof,
  const operation::metadata_source_epoch& epoch)
{
  return proof.request.capture.scope == epoch.scope &&
         proof.request.capture.bucket == epoch.bucket &&
         proof.source_schema == epoch.schema_version &&
         proof.projection_schema == epoch.projection_schema &&
         proof.source_epoch == epoch.epoch &&
         proof.bucket_marker == epoch.bucket_marker &&
         proof.bucket_instance_revision == epoch.bucket_instance_revision &&
         proof.placement_configuration_revision ==
           epoch.placement_configuration_revision &&
         proof.index_generation == epoch.index_generation &&
         proof.index == epoch.index && proof.index_pool == epoch.index_pool &&
         proof.data_pools == epoch.data_pools &&
         proof.partition_count == epoch.index.shards;
}

inline void validate_active_projection(
  const libfdb_active_metadata_projection& active)
{
  require_storage_schema(active.schema_version, "active projection");
  operation::validate_metadata_activation_role(active.role);

  if (!operation::valid_metadata_source_component(
        active.generation,
        operation::maximum_metadata_source_identity_bytes)) {
    throw std::runtime_error {
      "SALad active metadata projection is invalid"
    };
  }
}

inline void validate_active_selection(
  ceph::libfdb::transaction_handle& txn,
  const libfdb_metadata_projection_state& state)
{
  if (libfdb_metadata_projection_phase::active != state.phase) {
    return;
  }

  const auto selected = read_value<libfdb_active_metadata_projection>(
    txn, key::metadata_projection_active_key(
      state.request.capture.scope, state.request.capture.bucket));

  if (!selected) {
    throw std::runtime_error {
      "SALad active metadata projection has no active pointer"
    };
  }

  validate_active_projection(*selected);

  if (state.request.capture.name != selected->generation ||
      state.request.role != selected->role) {
    throw std::runtime_error {
      "SALad metadata projection is not the active generation"
    };
  }
}

inline void validate_projection_state(
  const libfdb_metadata_projection_state& state,
  const std::optional<libfdb_metadata_projection_proof_header>& proof)
{
  require_storage_schema(state.schema_version, "projection state");

  const auto valid_phase =
    libfdb_metadata_projection_phase::materializing == state.phase ||
    libfdb_metadata_projection_phase::verifying == state.phase ||
    libfdb_metadata_projection_phase::comparing == state.phase ||
    libfdb_metadata_projection_phase::activation_pending == state.phase ||
    libfdb_metadata_projection_phase::active == state.phase ||
    libfdb_metadata_projection_phase::quarantined == state.phase;
  const auto valid_page_kind =
    libfdb_metadata_projection_page_kind::baseline == state.page_kind ||
    libfdb_metadata_projection_page_kind::event == state.page_kind;
  const auto valid_family =
    libfdb_metadata_projection_family::exact_listing ==
      state.comparison_family ||
    libfdb_metadata_projection_family::current_listing ==
      state.comparison_family ||
    libfdb_metadata_projection_family::current_head ==
      state.comparison_family;
  const auto quarantined =
    libfdb_metadata_projection_phase::quarantined == state.phase;
  const auto has_quarantine_reason = !state.quarantine_reason.empty();

  if (!operation::valid_metadata_convergence_request(state.request) ||
      !valid_phase || !valid_page_kind || !valid_family ||
      state.completed_units > state.total_units ||
      operation::maximum_metadata_source_cursor_bytes <
        state.comparison_cursor.size() ||
      (quarantined &&
       !operation::valid_metadata_quarantine_reason(
         state.quarantine_reason)) ||
      quarantined != has_quarantine_reason) {
    throw std::runtime_error {
      "SALad FDB metadata projection state is invalid"
    };
  }

  if (quarantined && !proof) {
    if (libfdb_metadata_projection_page_kind::baseline != state.page_kind ||
        0 != state.partition || 0 != state.page || 0 != state.record ||
        0 != state.change || 0 != state.completed_units ||
        0 != state.total_units ||
        libfdb_metadata_projection_family::exact_listing !=
          state.comparison_family ||
        !state.comparison_cursor.empty()) {
      throw std::runtime_error {
        "SALad uninitialized metadata quarantine has unexpected progress"
      };
    }

    return;
  }

  if (!proof) {
    throw std::runtime_error {
      "SALad FDB metadata projection state has no proof"
    };
  }

  validate_proof_header(*proof);

  const auto applying =
    libfdb_metadata_projection_phase::materializing == state.phase ||
    libfdb_metadata_projection_phase::verifying == state.phase;
  const auto complete =
    libfdb_metadata_projection_phase::comparing == state.phase ||
    libfdb_metadata_projection_phase::activation_pending == state.phase ||
    libfdb_metadata_projection_phase::active == state.phase;
  const auto comparison_complete =
    libfdb_metadata_projection_phase::activation_pending == state.phase ||
    libfdb_metadata_projection_phase::active == state.phase;

  if (state.request != proof->request ||
      state.total_units != proof->source_pages * 2 ||
      (applying && proof->partition_count <= state.partition) ||
      (complete &&
       (0 != state.partition || 0 != state.page || 0 != state.record ||
        0 != state.change ||
        libfdb_metadata_projection_page_kind::baseline != state.page_kind ||
        state.completed_units != state.total_units)) ||
      (libfdb_metadata_projection_phase::materializing == state.phase &&
       proof->source_pages <= state.completed_units) ||
      (libfdb_metadata_projection_phase::verifying == state.phase &&
       (state.completed_units < proof->source_pages ||
        state.total_units <= state.completed_units)) ||
      (applying &&
       (libfdb_metadata_projection_family::exact_listing !=
          state.comparison_family ||
        !state.comparison_cursor.empty())) ||
      (comparison_complete &&
       (libfdb_metadata_projection_family::current_head !=
          state.comparison_family ||
        !state.comparison_cursor.empty()))) {
    throw std::runtime_error {
      "SALad FDB metadata projection state contradicts its proof"
    };
  }
}

inline void validate_projection_rows(
  const projection_rows& rows,
  const operation::metadata_convergence_request& request)
{
  if (!rows.state) {
    if (rows.proof) {
      throw std::runtime_error {
        "SALad FDB metadata projection proof has no state"
      };
    }

    return;
  }

  validate_projection_state(*rows.state, rows.proof);

  if (rows.state->request != request) {
    throw std::invalid_argument {
      "SALad FDB metadata projection name is already bound"
    };
  }
}

inline void validate_projection_rows(
  const projection_rows& rows,
  const operation::metadata_convergence_request& request,
  const libfdb_metadata_projection_proof_header& expected)
{
  validate_projection_rows(rows, request);

  if (rows.proof && *rows.proof != expected) {
    throw std::invalid_argument {
      "SALad FDB metadata projection name is already bound"
    };
  }
}

inline libfdb_metadata_projection_partition_proof partition_proof_for(
  const operation::metadata_capture_ready& capture,
  const std::uint32_t partition)
{
  const auto& frontier = capture.frontier->partitions.at(partition);

  return {
    .epoch = capture.epoch()->partitions.at(partition),
    .frontier = frontier,
    .applied = {
      .work_closed_through = frontier.work_barrier,
      .events_applied_through = frontier.event_upper
    }
  };
}

inline void validate_partition_proof(
  const libfdb_metadata_projection_partition_proof& proof,
  const std::uint32_t partition)
{
  operation::validate_metadata_source_epoch_partition(proof.epoch);

  if (partition != proof.epoch.ordinal ||
      proof.epoch != proof.frontier.partition ||
      0 == proof.frontier.baseline_pages ||
      !operation::metadata_source_cut_detail::valid_event_capture_counts(
        proof.frontier) ||
      proof.applied.work_closed_through < proof.frontier.work_barrier ||
      proof.applied.events_applied_through < proof.frontier.event_upper) {
    throw std::runtime_error {
      "SALad FDB metadata projection partition proof is invalid"
    };
  }
}

inline operation::metadata_generation_result failure(
  const operation::metadata_generation_failure_kind kind,
  std::string reason)
{
  return std::unexpected(operation::metadata_convergence_failure {
    std::in_place_type<operation::metadata_generation_failure>,
    operation::metadata_generation_failure {
      .kind = kind,
      .reason = std::move(reason)
    }
  });
}

inline operation::metadata_generation_result source_failure(
  operation::metadata_capture_failure failure)
{
  return std::unexpected(operation::metadata_convergence_failure {
    std::in_place_type<operation::metadata_capture_failure>,
    std::move(failure)
  });
}

struct projection_keys final {
  const operation::metadata_capture_name& capture;
  key::metadata_projection_row_set rows =
    key::metadata_projection_row_set::actual;

  datum::key::encoded_key exact(
    const auto& version) const
  {
    return key::metadata_projection_exact_listing_key(
      capture.scope, capture.bucket, capture.name,
      version.object, version.epoch, rows);
  }

  datum::key::encoded_key current_listing(const data::object_name& object) const
  {
    return key::metadata_projection_current_listing_key(
      capture.scope, capture.bucket, capture.name, object, rows);
  }

  datum::key::encoded_key current_head(const data::object_name& object) const
  {
    return key::metadata_projection_current_head_key(
      capture.scope, capture.bucket, capture.name, object, rows);
  }
};

inline const operation::metadata_source_listing_state& current_listing_for(
  const operation::metadata_source_object_change& change,
  const operation::metadata_source_current_projected& current)
{
  const auto selected =
    operation::metadata_source_version_view_of(current.head);
  const auto found = std::ranges::find_if(
    change.exact, [&selected](const auto& listing) {
      return selected ==
               operation::metadata_source_version_view_of(listing) &&
             !std::holds_alternative<
               operation::metadata_source_listing_removed>(listing);
    });

  if (std::ranges::end(change.exact) == found) {
    throw std::runtime_error {
      "SALad metadata projection current listing is missing"
    };
  }

  return *found;
}

inline bool account_bytes(std::size_t& total, const std::size_t amount) noexcept
{
  if (libfdb_metadata_projection_chunk_bytes < total ||
      libfdb_metadata_projection_chunk_bytes - total < amount) {
    return false;
  }

  total += amount;

  return true;
}

inline bool prepare_set(
  prepared_projection_change& change,
  datum::key::encoded_key storage_key,
  const auto& value)
{
  auto key_bytes = datum::key::take_key(std::move(storage_key));
  auto value_bytes = ceph::libfdb::to::convert(value);

  if (ceph::libfdb::limits::maximum_value_bytes < std::size(value_bytes) ||
      !account_bytes(
        change.bytes, std::size(key_bytes) + std::size(value_bytes))) {
    return false;
  }

  change.mutations.push_back({
    .storage_key = std::move(key_bytes),
    .value = std::move(value_bytes)
  });

  return true;
}

inline bool prepare_erase(prepared_projection_change& change,
                          datum::key::encoded_key storage_key)
{
  auto key_bytes = datum::key::take_key(std::move(storage_key));

  if (!account_bytes(change.bytes, std::size(key_bytes))) {
    return false;
  }

  change.mutations.push_back({
    .storage_key = std::move(key_bytes)
  });

  return true;
}

inline std::optional<prepared_projection_change> prepare_change(
  const projection_keys& keys,
  const operation::metadata_source_object_change& change)
{
  prepared_projection_change prepared;
  prepared.mutations.reserve(std::size(change.exact) + 2);

  for (const auto& exact : change.exact) {
    const auto version = operation::metadata_source_version_view_of(exact);
    auto storage_key = keys.exact(version);
    const auto fits = std::holds_alternative<
      operation::metadata_source_listing_removed>(exact)
      ? prepare_erase(prepared, std::move(storage_key))
      : prepare_set(prepared, std::move(storage_key), exact);

    if (!fits) {
      return std::nullopt;
    }
  }

  if (!change.current) {
    return prepared;
  }

  auto listing_key = keys.current_listing(change.object);
  auto head_key = keys.current_head(change.object);

  if (std::holds_alternative<operation::metadata_source_current_removed>(
        *change.current)) {
    if (!prepare_erase(prepared, std::move(listing_key)) ||
        !prepare_erase(prepared, std::move(head_key))) {
      return std::nullopt;
    }

    return prepared;
  }

  const auto& current =
    std::get<operation::metadata_source_current_projected>(*change.current);

  if (!prepare_set(
        prepared, std::move(listing_key),
        current_listing_for(change, current)) ||
      !prepare_set(prepared, std::move(head_key), current.head)) {
    return std::nullopt;
  }

  return prepared;
}

inline void apply_prepared_mutations(
  ceph::libfdb::transaction_handle& txn,
  const auto& mutations)
{
  for (const auto& mutation : mutations) {
    if (!mutation.value) {
      ceph::libfdb::erase(txn, mutation.storage_key);
      continue;
    }

    ceph::libfdb::set(
      txn, mutation.storage_key, ceph::libfdb::preencoded(std::span {*mutation.value}));
  }
}

inline change_chunk change_chunk_for(
  const operation::metadata_capture_baseline_page& page,
  const libfdb_metadata_projection_state& state,
  const projection_keys& keys)
{
  change_chunk chunk {
    .next_record = state.record
  };
  auto bytes = std::size_t {0};

  if (0 != state.change || page.changes.size() < state.record) {
    throw std::runtime_error {
      "SALad metadata projection baseline cursor is invalid"
    };
  }

  for (auto i = static_cast<std::size_t>(state.record);
       i < page.changes.size(); ++i) {
    auto prepared = prepare_change(keys, page.changes[i]);

    if (!prepared) {
      if (std::empty(chunk.mutations)) {
        chunk.oversized = true;
      }

      break;
    }

    if (!account_bytes(bytes, prepared->bytes)) {
      break;
    }

    chunk.mutations.append_range(std::move(prepared->mutations));
    chunk.next_record = 1 + i;
  }

  chunk.page_complete = page.changes.size() == chunk.next_record;

  return chunk;
}

inline change_chunk change_chunk_for(
  const operation::metadata_capture_event_page& page,
  const libfdb_metadata_projection_state& state,
  const projection_keys& keys)
{
  change_chunk chunk {
    .next_record = state.record,
    .next_change = state.change
  };
  auto bytes = std::size_t {0};

  if (page.events.size() < state.record ||
      (state.record < page.events.size() &&
       page.events[state.record].event.changes.size() < state.change) ||
      (page.events.size() == state.record && 0 != state.change)) {
    throw std::runtime_error {
      "SALad metadata projection event cursor is invalid"
    };
  }

  for (auto record = static_cast<std::size_t>(state.record);
       record < page.events.size(); ++record) {
    const auto& changes = page.events[record].event.changes;
    const auto first = record == state.record
      ? static_cast<std::size_t>(state.change)
      : 0;

    for (auto change = first; change < changes.size(); ++change) {
      auto prepared = prepare_change(keys, changes[change]);

      if (!prepared) {
        if (std::empty(chunk.mutations)) {
          chunk.oversized = true;
        }

        return chunk;
      }

      if (!account_bytes(bytes, prepared->bytes)) {
        return chunk;
      }

      chunk.mutations.append_range(std::move(prepared->mutations));
      chunk.next_record = record;
      chunk.next_change = 1 + change;
    }

    chunk.next_record = 1 + record;
    chunk.next_change = 0;
  }

  chunk.page_complete = page.events.size() == chunk.next_record;

  return chunk;
}

inline void advance_page_cursor(
  libfdb_metadata_projection_state& state,
  const operation::metadata_source_frontier& frontier,
  const change_chunk& chunk)
{
  state.record = chunk.next_record;
  state.change = chunk.next_change;

  if (!chunk.page_complete) {
    return;
  }

  ++state.completed_units;
  ++state.page;
  state.record = 0;
  state.change = 0;

  const auto& partition = frontier.partitions.at(state.partition);

  if (libfdb_metadata_projection_page_kind::baseline == state.page_kind &&
      partition.baseline_pages == state.page) {
    state.page_kind = libfdb_metadata_projection_page_kind::event;
    state.page = 0;
  }

  if (libfdb_metadata_projection_page_kind::event == state.page_kind &&
      partition.event_pages == state.page) {
    state.page_kind = libfdb_metadata_projection_page_kind::baseline;
    state.page = 0;
    ++state.partition;
  }

  if (frontier.partitions.size() != state.partition) {
    return;
  }

  state.partition = 0;

  if (libfdb_metadata_projection_phase::materializing == state.phase) {
    state.phase = libfdb_metadata_projection_phase::verifying;

    return;
  }

  state.phase = libfdb_metadata_projection_phase::comparing;
}

inline datum::key::encoded_key family_root(
  const operation::metadata_capture_name& capture,
  const libfdb_metadata_projection_family family,
  const key::metadata_projection_row_set rows)
{
  switch (family) {
  default:
    throw std::runtime_error {
      "SALad FDB metadata projection has an invalid row family"
    };
  case libfdb_metadata_projection_family::exact_listing:
    return key::metadata_projection_exact_listing_root(
      capture.scope, capture.bucket, capture.name, rows);
  case libfdb_metadata_projection_family::current_listing:
    return key::metadata_projection_current_listing_root(
      capture.scope, capture.bucket, capture.name, rows);
  case libfdb_metadata_projection_family::current_head:
    return key::metadata_projection_current_head_root(
      capture.scope, capture.bucket, capture.name, rows);
  }
}

inline ceph::libfdb::select comparison_selection(
  const datum::key::encoded_key& root,
  const std::string_view cursor)
{
  auto after = std::string {datum::key::key_view(root)};
  after.append(cursor);
  auto selection = cursor.empty()
    ? ceph::libfdb::query::prefix(datum::key::key_view(root))
    : ceph::libfdb::query::prefix_starting_after(
        datum::key::key_view(root), after);
  selection.options.target_bytes =
    libfdb_metadata_verification_page_bytes;

  return selection;
}

inline std::string_view row_suffix(
  const std::string_view key_value,
  const datum::key::encoded_key& root)
{
  const auto prefix = datum::key::key_view(root);

  if (!key_value.starts_with(prefix)) {
    throw std::runtime_error {
      "SALad FDB metadata projection row escaped its family"
    };
  }

  return key_value.substr(prefix.size());
}

inline bool projection_rows_differ(
  const auto& actual,
  const datum::key::encoded_key& actual_root,
  const auto& expected,
  const datum::key::encoded_key& expected_root,
  const std::size_t count)
{
  for (auto i = std::size_t {0}; i < count; ++i) {
    if (row_suffix(actual.rows[i].first, actual_root) !=
          row_suffix(expected.rows[i].first, expected_root) ||
        actual.rows[i].second != expected.rows[i].second) {
      return true;
    }
  }

  return false;
}

inline void clear_active_if_matching(
  ceph::libfdb::transaction_handle& txn,
  const operation::metadata_capture_name& capture)
{
  const auto active_key = key::metadata_projection_active_key(
    capture.scope, capture.bucket);
  const auto active = read_value<libfdb_active_metadata_projection>(
    txn, active_key);

  if (!active) {
    return;
  }

  validate_active_projection(*active);

  if (capture.name != active->generation) {
    return;
  }

  ceph::libfdb::erase(txn, datum::key::key_view(active_key));
}

inline void demote_active_projection(
  ceph::libfdb::transaction_handle& txn,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const libfdb_active_metadata_projection& active)
{
  const operation::metadata_capture_name capture {
    .scope = scope,
    .bucket = bucket,
    .name = active.generation
  };

  auto rows = read_projection_rows(txn, capture);

  if (!rows.state) {
    throw std::runtime_error {
      "SALad active metadata projection has no generation state"
    };
  }

  validate_projection_state(*rows.state, rows.proof);

  if (libfdb_metadata_projection_phase::active != rows.state->phase ||
      capture != rows.state->request.capture ||
      active.role != rows.state->request.role) {
    throw std::runtime_error {
      "SALad active metadata projection contradicts its generation"
    };
  }

  rows.state->phase =
    libfdb_metadata_projection_phase::activation_pending;
  write_projection_rows(txn, *rows.state, rows.proof ? &*rows.proof : nullptr);
}

inline operation::metadata_generation_result progress_for(
  const libfdb_metadata_projection_state& state,
  const operation::metadata_capture_ready& capture,
  const std::size_t replay_count)
{
  const operation::metadata_convergence_work work {
    .completed_units = state.completed_units,
    .remaining_units = state.total_units - state.completed_units,
    .transaction_retries = replay_count
  };

  switch (state.phase) {
  default:
    return failure(
      operation::metadata_generation_failure_kind::malformed_state,
      "SALad FDB metadata projection has an invalid phase");
  case libfdb_metadata_projection_phase::materializing:
    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_materializing>,
      work
    };
  case libfdb_metadata_projection_phase::verifying:
  case libfdb_metadata_projection_phase::comparing:
    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_verifying>,
      work
    };
  case libfdb_metadata_projection_phase::activation_pending:
    return operation::metadata_generation_progress {
      std::in_place_type<
        operation::metadata_convergence_activation_pending>
    };
  case libfdb_metadata_projection_phase::active:
    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_active>,
      operation::metadata_activation_witness {
        .capture = state.request.capture,
        .role = state.request.role,
        .frontier = capture.frontier
      }
    };
  case libfdb_metadata_projection_phase::quarantined:
    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_quarantined>,
      state.quarantine_reason
    };
  }
}

inline bool starts_partition(
  const libfdb_metadata_projection_state& state) noexcept
{
  return libfdb_metadata_projection_page_kind::baseline == state.page_kind &&
         0 == state.page && 0 == state.record && 0 == state.change;
}

inline libfdb_metadata_projection_state apply_chunk(
  ceph::libfdb::transaction_handle& txn,
  const libfdb_metadata_projection_state& before,
  const libfdb_metadata_projection_proof_header& proof,
  const operation::metadata_capture_ready& capture,
  const change_chunk& chunk,
  const key::metadata_projection_row_set row_set)
{
  auto rows = read_projection_rows(txn, before.request.capture);
  validate_projection_rows(rows, before.request, proof);

  if (!rows.state || *rows.state != before) {
    if (!rows.state) {
      throw std::runtime_error {
        "SALad FDB metadata projection state disappeared"
      };
    }

    return std::move(*rows.state);
  }

  auto state = before;

  if (starts_partition(state)) {
    const auto partition = partition_proof_for(capture, state.partition);

    validate_partition_proof(partition, state.partition);
    const auto proof_key =
      key::metadata_projection_generation_partition_proof_key(
        state.request.capture.scope,
        state.request.capture.bucket,
        state.request.capture.name,
        state.partition);
    const auto stored =
      read_value<libfdb_metadata_projection_partition_proof>(txn, proof_key);

    if (key::metadata_projection_row_set::actual == row_set && !stored) {
      write_value(txn, proof_key, partition);
    }

    if ((key::metadata_projection_row_set::expected == row_set || stored) &&
        (!stored || partition != *stored)) {
      throw std::runtime_error {
        "SALad FDB metadata projection partition proof changed"
      };
    }
  }

  apply_prepared_mutations(txn, chunk.mutations);

  advance_page_cursor(state, *capture.frontier, chunk);
  write_projection_rows(txn, state, &proof);

  const auto transaction_bytes = ceph::libfdb::approximate_commit_bytes(txn);

  if (transaction_bytes < 0 ||
      libfdb_metadata_projection_transaction_bytes <
        static_cast<std::uint64_t>(transaction_bytes)) {
    throw std::runtime_error {
      "SALad FDB metadata projection exceeded its transaction byte limit"
    };
  }

  return state;
}

inline operation::metadata_generation_result apply_page(
  const ceph::libfdb::database_handle& database,
  const libfdb_transaction_detail::control& control,
  const operation::metadata_capture_ready& capture,
  const libfdb_metadata_projection_proof_header& proof,
  const libfdb_metadata_projection_state& state,
  const auto& page,
  const std::size_t previous_replays)
{
  const auto row_set =
    libfdb_metadata_projection_phase::verifying == state.phase
      ? key::metadata_projection_row_set::expected
      : key::metadata_projection_row_set::actual;
  const projection_keys keys {
    .capture = state.request.capture,
    .rows = row_set
  };
  const auto chunk = change_chunk_for(page, state, keys);

  if (chunk.oversized) {
    return failure(
      operation::metadata_generation_failure_kind::malformed_state,
      "one metadata source change exceeds an FDB write limit");
  }

  const auto committed = transact(
    database,
    control,
    [&state, &proof, &capture, &chunk, row_set](auto& txn) {
      return apply_chunk(txn, state, proof, capture, chunk, row_set);
    });

  return progress_for(
    committed.value, capture, previous_replays + committed.replay_count);
}

inline libfdb_metadata_projection_state compare_next_rows(
  ceph::libfdb::transaction_handle& txn,
  const libfdb_metadata_projection_state& before,
  const libfdb_metadata_projection_proof_header& proof)
{
  auto rows = read_projection_rows(txn, before.request.capture);
  validate_projection_rows(rows, before.request, proof);

  if (!rows.state || *rows.state != before) {
    if (!rows.state) {
      throw std::runtime_error {
        "SALad FDB metadata projection state disappeared"
      };
    }

    return std::move(*rows.state);
  }

  auto state = before;
  const auto actual_root = family_root(
    state.request.capture,
    state.comparison_family,
    key::metadata_projection_row_set::actual);
  const auto expected_root = family_root(
    state.request.capture,
    state.comparison_family,
    key::metadata_projection_row_set::expected);
  const auto actual = ceph::libfdb::scan<libfdb_raw_value>(
    txn,
    comparison_selection(actual_root, state.comparison_cursor),
    ceph::libfdb::page {libfdb_metadata_verification_page_rows});
  const auto expected = ceph::libfdb::scan<libfdb_raw_value>(
    txn,
    comparison_selection(expected_root, state.comparison_cursor),
    ceph::libfdb::page {libfdb_metadata_verification_page_rows});
  const auto compared = std::min(actual.size(), expected.size());
  const auto actual_complete = compared == actual.size() && !actual.has_more;
  const auto expected_complete =
    compared == expected.size() && !expected.has_more;
  const auto mismatch = projection_rows_differ(
                          actual, actual_root,
                          expected, expected_root,
                          compared) ||
                        actual_complete != expected_complete ||
                        (0 == compared && actual.empty() != expected.empty());

  const auto count_fallbacks =
    libfdb_metadata_projection_family::exact_listing ==
      state.comparison_family ||
    libfdb_metadata_projection_family::current_head ==
      state.comparison_family;

  if (!mismatch && count_fallbacks) {
    auto fallback_rows = std::uint64_t {0};

    for (const auto& row : std::span {actual.rows}.first(compared)) {
      const auto& raw = row.second;
      const auto bytes = std::span {
        std::data(raw.bytes), std::size(raw.bytes)
      };

      if (libfdb_metadata_projection_family::exact_listing ==
            state.comparison_family) {
        operation::metadata_source_listing_state listing;
        ceph::libfdb::from::convert(bytes, listing);
        operation::validate_metadata_source_listing_state(listing);
        fallback_rows += std::holds_alternative<
          operation::metadata_source_listing_fallback>(listing);
      }

      if (libfdb_metadata_projection_family::current_head ==
            state.comparison_family) {
        operation::metadata_source_head_state head;
        ceph::libfdb::from::convert(bytes, head);
        operation::validate_metadata_source_head_state(head);
        fallback_rows += std::holds_alternative<
          operation::metadata_source_head_fallback>(head);
      }
    }

    auto& total = libfdb_metadata_projection_family::exact_listing ==
        state.comparison_family
      ? state.fallback_exact_rows
      : state.fallback_head_rows;

    if (std::numeric_limits<std::uint64_t>::max() - fallback_rows < total) {
      throw std::overflow_error {
        "SALad metadata projection fallback count overflow"
      };
    }

    total += fallback_rows;
  }

  if (mismatch) {
    state.phase = libfdb_metadata_projection_phase::quarantined;
    state.quarantine_reason = "metadata verification mismatch";
    clear_active_if_matching(txn, state.request.capture);
    ceph::libfdb::erase(
      txn,
      ceph::libfdb::query::prefix(datum::key::key_view(
        key::metadata_projection_generation_expected_root(
          state.request.capture.scope,
          state.request.capture.bucket, state.request.capture.name))));
  }

  if (!mismatch && 0 != compared) {
    state.comparison_cursor = std::string {
      row_suffix(actual.rows[compared - 1].first, actual_root)
    };
  }

  if (!mismatch && actual_complete && expected_complete) {
    state.comparison_cursor.clear();

    switch (state.comparison_family) {
    default:
      throw std::runtime_error {
        "SALad FDB metadata projection has an invalid comparison family"
      };
    case libfdb_metadata_projection_family::exact_listing:
      state.comparison_family =
        libfdb_metadata_projection_family::current_listing;
      break;
    case libfdb_metadata_projection_family::current_listing:
      state.comparison_family =
        libfdb_metadata_projection_family::current_head;
      break;
    case libfdb_metadata_projection_family::current_head:
      state.phase =
        libfdb_metadata_projection_phase::activation_pending;
      ceph::libfdb::erase(
        txn,
        ceph::libfdb::query::prefix(datum::key::key_view(
          key::metadata_projection_generation_expected_root(
            state.request.capture.scope,
            state.request.capture.bucket, state.request.capture.name))));
      break;
    }
  }

  write_projection_rows(txn, state, &proof);

  return state;
}

inline operation::metadata_generation_result cancelled()
{
  return failure(
    operation::metadata_generation_failure_kind::cancelled,
    "SALad FDB metadata projection was cancelled");
}

template <typename FailureKindT>
constexpr FailureKindT failure_kind_for(const libfdb_failure::kind kind) noexcept
{
  switch (kind) {
  case libfdb_failure::kind::backend:
  case libfdb_failure::kind::timed_out: return FailureKindT::target_unavailable;
  case libfdb_failure::kind::malformed_state: return FailureKindT::malformed_state;
  case libfdb_failure::kind::cancelled: return FailureKindT::cancelled;
  case libfdb_failure::kind::outcome_unknown: return FailureKindT::outcome_unknown;
  case libfdb_failure::kind::may_complete_later: return FailureKindT::may_complete_later;
  }

  std::unreachable();
}

inline operation::metadata_generation_result fdb_failure(const libfdb_failure::error& error)
{
  return failure(
    failure_kind_for<operation::metadata_generation_failure_kind>(error.classification()),
    error.what());
}

inline operation::metadata_generation_result fdb_failure(
  const ceph::libfdb::libfdb_exception& error)
{
  return failure(
    error.code().category() == ceph::libfdb::fdb_error_category()
      ? operation::metadata_generation_failure_kind::target_unavailable
      : operation::metadata_generation_failure_kind::malformed_state,
    error.what());
}

inline operation::metadata_generation_result malformed_failure(
  const std::exception& error)
{
  return failure(
    operation::metadata_generation_failure_kind::malformed_state,
    error.what());
}

inline operation::metadata_generation_result schema_failure(
  const incompatible_schema& error)
{
  return failure(
    operation::metadata_generation_failure_kind::schema_incompatible,
    error.what());
}

inline operation::metadata_generation_result control_failure(
  const std::system_error& error)
{
  if (std::make_error_code(std::errc::operation_canceled) == error.code()) {
    return cancelled();
  }

  if (std::make_error_code(std::errc::timed_out) == error.code()) {
    return failure(
      operation::metadata_generation_failure_kind::target_unavailable,
      error.what());
  }

  return malformed_failure(error);
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_failure(
  const operation::metadata_continuous_failure_kind kind,
  std::string reason)
{
  return std::unexpected {operation::metadata_continuous_failure {
    .kind = kind,
    .reason = std::move(reason)
  }};
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_fdb_failure(const libfdb_failure::error& error)
{
  return continuous_failure(
    failure_kind_for<operation::metadata_continuous_failure_kind>(error.classification()),
    error.what());
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_fdb_failure(const ceph::libfdb::libfdb_exception& error)
{
  return continuous_failure(
    error.code().category() == ceph::libfdb::fdb_error_category()
      ? operation::metadata_continuous_failure_kind::target_unavailable
      : operation::metadata_continuous_failure_kind::malformed_state,
    error.what());
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_control_failure(const std::system_error& error)
{
  if (std::make_error_code(std::errc::operation_canceled) == error.code()) {
    return continuous_failure(
      operation::metadata_continuous_failure_kind::cancelled,
      error.what());
  }

  if (std::make_error_code(std::errc::timed_out) == error.code()) {
    return continuous_failure(
      operation::metadata_continuous_failure_kind::target_unavailable,
      error.what());
  }

  return continuous_failure(
    operation::metadata_continuous_failure_kind::malformed_state,
    error.what());
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_schema_failure(const incompatible_schema& error)
{
  return continuous_failure(
    operation::metadata_continuous_failure_kind::schema_incompatible,
    error.what());
}

inline std::unexpected<operation::metadata_continuous_failure>
continuous_failure(operation::metadata_convergence_failure failure)
{
  return std::visit(
    [](auto&& error) ->
      std::unexpected<operation::metadata_continuous_failure> {
      using error_type = std::remove_cvref_t<decltype(error)>;
      auto kind = operation::metadata_continuous_failure_kind::malformed_state;

      if constexpr (std::same_as<
                      error_type,
                      operation::metadata_convergence_request_failure>) {
        kind = operation::metadata_continuous_failure_kind::invalid_request;
      }

      if constexpr (std::same_as<
                      error_type,
                      operation::metadata_capture_failure>) {
        kind = operation::metadata_continuous_failure_kind::source_unavailable;
      }

      if constexpr (std::same_as<
                      error_type,
                      operation::metadata_generation_failure>) {
        switch (error.kind) {
        default:
        case operation::metadata_generation_failure_kind::target_unavailable:
        case operation::metadata_generation_failure_kind::
               transaction_retry_limit:
          kind = operation::metadata_continuous_failure_kind::
            target_unavailable;
          break;
        case operation::metadata_generation_failure_kind::malformed_state:
          break;
        case operation::metadata_generation_failure_kind::schema_incompatible:
          kind = operation::metadata_continuous_failure_kind::
            schema_incompatible;
          break;
        case operation::metadata_generation_failure_kind::cancelled:
          kind = operation::metadata_continuous_failure_kind::cancelled;
          break;
        case operation::metadata_generation_failure_kind::outcome_unknown:
          kind = operation::metadata_continuous_failure_kind::outcome_unknown;
          break;
        case operation::metadata_generation_failure_kind::may_complete_later:
          kind = operation::metadata_continuous_failure_kind::may_complete_later;
          break;
        }
      }

      return continuous_failure(kind, std::move(error.reason));
    },
    std::move(failure));
}

struct ineligible_projection final : std::runtime_error {
  using std::runtime_error::runtime_error;
};

inline libfdb_metadata_projection_partition_proof
observe_continuous_projection(
  ceph::libfdb::transaction_handle& txn,
  const operation::metadata_continuous_request& request)
{
  const auto& capture = request.generation.capture;
  const auto active_key = key::metadata_projection_active_key(
    capture.scope, capture.bucket);
  const auto state_key = key::metadata_projection_generation_state_key(
    capture.scope, capture.bucket, capture.name);
  const auto partition_key =
    key::metadata_projection_generation_partition_proof_key(
      capture.scope, capture.bucket, capture.name, request.partition);
  const auto keys = std::array<std::string_view, 3> {
    datum::key::key_view(active_key),
    datum::key::key_view(state_key),
    datum::key::key_view(partition_key)
  };
  auto [active, stored, partition] = ceph::libfdb::get_all<
    libfdb_active_metadata_projection,
    projection_rows,
    libfdb_metadata_projection_partition_proof>(txn, keys);
  auto rows = stored ? std::move(*stored) : projection_rows {};

  if (!stored || rows.external_proof) {
    rows.proof = read_value<libfdb_metadata_projection_proof_header>(txn,
      key::metadata_projection_generation_proof_header_key(
        capture.scope, capture.bucket, capture.name));
  }

  auto& state = rows.state;
  auto& header = rows.proof;

  if (!active) {
    throw std::runtime_error {
      "SALad continuous metadata projection is not active"
    };
  }

  validate_active_projection(*active);

  if (capture.name != active->generation ||
      request.generation.role != active->role) {
    throw std::runtime_error {
      "SALad continuous metadata projection has another active generation"
    };
  }

  if (!state || !header) {
    throw std::runtime_error {
      "SALad continuous metadata projection has incomplete evidence"
    };
  }

  validate_projection_state(*state, header);

  if (libfdb_metadata_projection_phase::active != state->phase ||
      state->request != request.generation ||
      !proof_header_describes_epoch(*header, *request.epoch)) {
    throw std::runtime_error {
      "SALad continuous metadata projection names another source epoch"
    };
  }

  if (!partition) {
    throw std::runtime_error {
      "SALad continuous metadata projection has no partition proof"
    };
  }

  validate_partition_proof(*partition, request.partition);

  if (partition->epoch != request.epoch->partitions[request.partition]) {
    throw std::runtime_error {
      "SALad continuous metadata partition names another source member"
    };
  }

  return std::move(*partition);
}

inline std::optional<prepared_projection_event> prepare_event(
  const projection_keys& keys,
  const operation::metadata_capture_event_record& event)
{
  prepared_projection_event prepared {
    .position = event.position
  };

  for (const auto& change : event.event.changes) {
    auto prepared_change = prepare_change(keys, change);

    if (!prepared_change ||
        !account_bytes(prepared.bytes, prepared_change->bytes)) {
      return std::nullopt;
    }

    prepared.mutations.append_range(
      std::move(prepared_change->mutations));
  }

  return prepared;
}

} // namespace libfdb_metadata_projection_detail

class libfdb_metadata_projection_target final {
  ceph::libfdb::database_handle database;
  std::chrono::milliseconds operation_timeout;

 public:
  explicit libfdb_metadata_projection_target(
    ceph::libfdb::database_handle database,
    const std::chrono::milliseconds operation_timeout =
      libfdb_metadata_projection_operation_timeout)
    : database(std::move(database)),
      operation_timeout(operation_timeout)
  {
    if (!this->database) {
      throw std::invalid_argument {
        "SALad FDB metadata projection requires a database handle"
      };
    }

    constexpr auto maximum_timeout =
      std::chrono::milliseconds {std::numeric_limits<int>::max()};

    if (operation_timeout <= std::chrono::milliseconds::zero() ||
        maximum_timeout < operation_timeout) {
      throw std::invalid_argument {
        "SALad FDB metadata projection requires a valid operation timeout"
      };
    }
  }

  operation::metadata_continuous_position_result observe(
    const operation::validated::continuous_request& checked_request,
    const std::stop_token cancellation)
  try
  {
    namespace detail = libfdb_metadata_projection_detail;

    const auto& request = checked_request.get();

    if (cancellation.stop_requested()) {
      return detail::continuous_failure(
        operation::metadata_continuous_failure_kind::cancelled,
        "continuous FDB metadata observation was cancelled");
    }

    const auto control = control_for(cancellation);

    return detail::transact(
      database,
      control,
      [&request](auto& txn) {
        return detail::observe_continuous_projection(txn, request);
      }).value.applied;
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::continuous_fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::continuous_fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::continuous_control_failure(
      error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::continuous_schema_failure(
      error);
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::malformed_state,
      error.what());
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::malformed_state,
      error.what());
  }

  operation::metadata_continuous_position_result apply(
    const operation::validated::continuous_update& update,
    const std::stop_token cancellation)
  try
  {
    namespace detail = libfdb_metadata_projection_detail;

    const auto& request = update.request();
    const auto& batch = update.batch();

    if (cancellation.stop_requested()) {
      return detail::continuous_failure(
        operation::metadata_continuous_failure_kind::cancelled,
        "continuous FDB metadata update was cancelled");
    }

    const auto control = control_for(cancellation);
    const detail::projection_keys keys {
      .capture = request.generation.capture
    };
    std::vector<detail::prepared_projection_event> prepared_events;
    prepared_events.reserve(std::size(batch.events));

    for (const auto& event : batch.events) {
      // The validated batch begins at the position already observed from FDB;
      // those events cannot be applied by this call and need no preparation:
      if (event.position <= batch.before.events_applied_through) {
        continue;
      }

      auto prepared = detail::prepare_event(keys, event);

      if (!prepared) {
        throw detail::ineligible_projection {
          "SALad continuous metadata event exceeds the FDB limit"
        };
      }

      prepared_events.push_back(std::move(*prepared));
    }

    const auto committed = detail::transact(
        database,
        control,
        [&request, &batch, &prepared_events](auto& txn) {
          auto proof = detail::observe_continuous_projection(txn, request);
          auto& current = proof.applied;
          const auto observed_position = current;

          if (current.work_closed_through <
                batch.before.work_closed_through ||
              current.events_applied_through <
                batch.before.events_applied_through) {
            throw std::runtime_error {
              "SALad continuous FDB progress regressed"
            };
          }

          auto transaction_bytes = std::size_t {0};

          for (const auto& event : prepared_events) {
            if (event.position <= current.events_applied_through) {
              continue;
            }

            if (event.position.value !=
                  1 + current.events_applied_through.value) {
              throw std::runtime_error {
                "SALad continuous FDB event sequence has a gap"
              };
            }

            if (!detail::account_bytes(transaction_bytes, event.bytes)) {
              break;
            }

            detail::apply_prepared_mutations(txn, event.mutations);

            current.events_applied_through = event.position;
          }

          current.work_closed_through = std::max(
            current.work_closed_through, batch.work_closed_through);

          if (observed_position == current) {
            return current;
          }

          detail::write_value(
            txn,
            key::metadata_projection_generation_partition_proof_key(
              request.generation.capture.scope,
              request.generation.capture.bucket,
              request.generation.capture.name,
              request.partition),
            proof);

          const auto committed_bytes =
            ceph::libfdb::approximate_commit_bytes(txn);

          if (committed_bytes < 0 ||
              libfdb_metadata_projection_transaction_bytes <
                static_cast<std::uint64_t>(committed_bytes)) {
            throw detail::ineligible_projection {
              "SALad continuous metadata transaction exceeds its byte limit"
            };
          }

          return current;
        });

    return committed.value;
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::continuous_fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::continuous_fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::continuous_control_failure(
      error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::continuous_schema_failure(
      error);
  } catch (const libfdb_metadata_projection_detail::ineligible_projection& error) {
    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::projection_ineligible,
      error.what());
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::malformed_state,
      error.what());
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::malformed_state,
      error.what());
  }

  operation::metadata_continuous_effect_result quarantine(
    const operation::validated::continuous_request& checked_request,
    const std::string& reason,
    const std::stop_token cancellation)
  {
    const auto& request = checked_request.get();
    auto result = quarantine(request.generation, reason, cancellation);

    if (result && std::holds_alternative<
          operation::metadata_convergence_quarantined>(*result)) {
      return {};
    }

    if (!result) {
      return libfdb_metadata_projection_detail::continuous_failure(
        std::move(result.error()));
    }

    return libfdb_metadata_projection_detail::continuous_failure(
      operation::metadata_continuous_failure_kind::malformed_state,
      "continuous FDB metadata projection did not enter quarantine");
  }

  template <operation::metadata_capture_service CaptureT>
  operation::metadata_generation_result advance(
    const operation::metadata_convergence_request& request,
    const operation::metadata_capture_ready& capture,
    CaptureT& captures,
    const std::stop_token cancellation) try
  {
    namespace detail = libfdb_metadata_projection_detail;

    if (cancellation.stop_requested()) {
      return detail::cancelled();
    }

    const auto control = control_for(cancellation);
    const auto observed = detail::transact(
      database,
      control,
      [&request](auto& txn) {
        auto rows = detail::read_projection_rows(txn, request.capture);

        detail::validate_projection_rows(rows, request);

        if (rows.state) {
          detail::validate_active_selection(txn, *rows.state);
        }

        return rows;
      });

    if (!observed.value.state) {
      const auto proof = detail::proof_header_for(request, capture);
      const auto created = initialize(request, capture, proof, control);

      if (!created) {
        return created;
      }

      return add_replays(*created, observed.replay_count);
    }

    const auto& state = *observed.value.state;
    const auto& stored_proof = observed.value.proof;

    switch (state.phase) {
    default:
      return detail::failure(
        operation::metadata_generation_failure_kind::malformed_state,
        "SALad FDB metadata projection has an invalid phase");
    case libfdb_metadata_projection_phase::materializing:
    case libfdb_metadata_projection_phase::verifying:
      return advance_page(
        capture,
        captures,
        *stored_proof,
        state,
        control,
        observed.replay_count);
    case libfdb_metadata_projection_phase::comparing: {
      const auto compared =
        detail::transact(
          database,
          control,
          [&state, &stored_proof](auto& txn) {
            return detail::compare_next_rows(txn, state, *stored_proof);
          });

      return detail::progress_for(
        compared.value,
        capture,
        observed.replay_count + compared.replay_count);
    }
    case libfdb_metadata_projection_phase::activation_pending:
    case libfdb_metadata_projection_phase::active:
    case libfdb_metadata_projection_phase::quarantined:
      return detail::progress_for(
        state, capture, observed.replay_count);
    }
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::control_failure(error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::schema_failure(error);
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  }

  operation::metadata_generation_result activate(
    const operation::metadata_activation_witness& witness,
    const std::stop_token cancellation) try
  {
    namespace detail = libfdb_metadata_projection_detail;

    if (cancellation.stop_requested()) {
      return detail::cancelled();
    }

    if (operation::metadata_activation_schema_version !=
        witness.schema_version) {
      throw std::invalid_argument {
        "SALad metadata activation witness has an unsupported schema"
      };
    }

    const operation::metadata_capture_ready capture {
      .frontier = witness.frontier
    };
    const operation::metadata_convergence_request request {
      .capture = witness.capture,
      .role = witness.role
    };
    const auto proof = detail::proof_header_for(request, capture);
    const auto control = control_for(cancellation);
    const auto committed =
      detail::transact(
        database,
        control,
        [&request, &proof](auto& txn) {
          auto rows = detail::read_projection_rows(txn, request.capture);
          detail::validate_projection_rows(rows, request, proof);

          if (!rows.state) {
            throw std::logic_error {
              "SALad FDB metadata projection does not exist"
            };
          }

          auto state = std::move(*rows.state);

          if (libfdb_metadata_projection_phase::activation_pending !=
                state.phase &&
              libfdb_metadata_projection_phase::active != state.phase) {
            throw std::logic_error {
              "SALad FDB metadata projection is not ready to activate"
            };
          }

          const auto active_key =
            key::metadata_projection_active_key(
              request.capture.scope, request.capture.bucket);
          const libfdb_active_metadata_projection selected {
            .generation = request.capture.name,
            .role = request.role
          };
          const auto active =
            detail::read_value<libfdb_active_metadata_projection>(
              txn, active_key);

          if (active) {
            detail::validate_active_projection(*active);
          }

          const auto already_selected = active && selected == *active;

          if ((libfdb_metadata_projection_phase::active == state.phase) !=
                already_selected) {
            throw std::runtime_error {
              "SALad active metadata projection pointer is inconsistent"
            };
          }

          if (active && selected != *active) {
            detail::demote_active_projection(
              txn, request.capture.scope, request.capture.bucket, *active);
          }

          state.phase = libfdb_metadata_projection_phase::active;
          detail::write_value(txn, active_key, selected);
          detail::write_projection_rows(txn, state, &proof);

          return state;
        });

    return detail::progress_for(
      committed.value, capture, committed.replay_count);
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::control_failure(error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::schema_failure(error);
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  }

  operation::metadata_generation_result quarantine(
    const operation::metadata_convergence_request& request,
    const std::string& reason,
    const std::stop_token cancellation) try
  {
    namespace detail = libfdb_metadata_projection_detail;

    if (cancellation.stop_requested()) {
      return detail::cancelled();
    }

    if (!operation::valid_metadata_convergence_request(request) ||
        !operation::valid_metadata_quarantine_reason(reason)) {
      return detail::failure(
        operation::metadata_generation_failure_kind::malformed_state,
        "SALad FDB metadata quarantine request is invalid");
    }

    const auto control = control_for(cancellation);
    const auto committed =
      detail::transact(
        database,
        control,
        [&request, &reason](auto& txn) {
          auto rows = detail::read_projection_rows(txn, request.capture);

          if (rows.state) {
            detail::validate_projection_state(*rows.state, rows.proof);

            if (request != rows.state->request) {
              throw std::invalid_argument {
                "SALad FDB metadata projection name is already bound"
              };
            }
          }

          auto state = rows.state.value_or(
            libfdb_metadata_projection_state {
              .request = request
            });
          state.phase = libfdb_metadata_projection_phase::quarantined;

          if (state.quarantine_reason.empty()) {
            state.quarantine_reason = reason;
          }

          detail::clear_active_if_matching(txn, request.capture);
          ceph::libfdb::erase(
            txn,
            ceph::libfdb::query::prefix(datum::key::key_view(
              key::metadata_projection_generation_expected_root(
                request.capture.scope,
                request.capture.bucket, request.capture.name))));
          detail::write_projection_rows(txn, state, rows.proof ? &*rows.proof : nullptr);

          return state;
        });

    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_quarantined>,
      committed.value.quarantine_reason
    };
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::control_failure(error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::schema_failure(error);
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  }

  operation::metadata_generation_result release(
    const operation::metadata_convergence_request& request,
    const std::stop_token cancellation) try
  {
    namespace detail = libfdb_metadata_projection_detail;

    if (cancellation.stop_requested()) {
      return detail::cancelled();
    }

    if (!operation::valid_metadata_convergence_request(request)) {
      return detail::failure(
        operation::metadata_generation_failure_kind::malformed_state,
        "SALad FDB metadata release request is invalid");
    }

    const auto control = control_for(cancellation);
    detail::transact(
      database,
      control,
      [&request](auto& txn) {
        const auto rows = detail::read_projection_rows(
          txn, request.capture);
        detail::validate_projection_rows(rows, request);

        detail::clear_active_if_matching(txn, request.capture);
        ceph::libfdb::erase(
          txn,
          ceph::libfdb::query::prefix(datum::key::key_view(
            key::metadata_projection_generation_root(
              request.capture.scope,
              request.capture.bucket, request.capture.name))));

      });

    return operation::metadata_generation_progress {
      std::in_place_type<operation::metadata_convergence_retired>
    };
  } catch (const libfdb_failure::error& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const ceph::libfdb::libfdb_exception& error) {
    return libfdb_metadata_projection_detail::fdb_failure(error);
  } catch (const std::system_error& error) {
    return libfdb_metadata_projection_detail::control_failure(error);
  } catch (const libfdb_metadata_projection_detail::incompatible_schema& error) {
    return libfdb_metadata_projection_detail::schema_failure(error);
  } catch (const std::logic_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  } catch (const std::runtime_error& error) {
    return libfdb_metadata_projection_detail::malformed_failure(error);
  }

 private:
  libfdb_transaction_detail::control control_for(
    const std::stop_token cancellation) const
  {
    return {
      .stop = cancellation,
      .deadline = std::chrono::steady_clock::now() + operation_timeout
    };
  }

  operation::metadata_generation_result initialize(
    const operation::metadata_convergence_request& request,
    const operation::metadata_capture_ready& capture,
    const libfdb_metadata_projection_proof_header& proof,
    const libfdb_transaction_detail::control& control)
  {
    namespace detail = libfdb_metadata_projection_detail;

    const auto committed =
      detail::transact(
        database,
        control,
        [&request, &proof](auto& txn) {
          auto rows = detail::read_projection_rows(txn, request.capture);
          detail::validate_projection_rows(rows, request, proof);

          if (rows.state) {
            detail::validate_active_selection(txn, *rows.state);

            return std::move(*rows.state);
          }

          libfdb_metadata_projection_state state {
            .request = request,
            .total_units = proof.source_pages * 2
          };

          detail::write_projection_rows(txn, state, &proof);

          return state;
        });

    return detail::progress_for(
      committed.value, capture, committed.replay_count);
  }

  template <operation::metadata_capture_service CaptureT>
  operation::metadata_generation_result advance_page(
    const operation::metadata_capture_ready& capture,
    CaptureT& captures,
    const libfdb_metadata_projection_proof_header& proof,
    const libfdb_metadata_projection_state& state,
    const libfdb_transaction_detail::control& control,
    const std::size_t previous_replays)
  {
    namespace detail = libfdb_metadata_projection_detail;

    if (proof.partition_count <= state.partition) {
      return detail::failure(
        operation::metadata_generation_failure_kind::malformed_state,
        "SALad FDB metadata projection partition cursor is invalid");
    }

    const auto& frontier = capture.frontier->partitions[state.partition];

    if (libfdb_metadata_projection_page_kind::baseline == state.page_kind) {
      if (frontier.baseline_pages <= state.page) {
        return detail::failure(
          operation::metadata_generation_failure_kind::malformed_state,
          "SALad FDB metadata projection baseline cursor is invalid");
      }

      auto page = captures.read_baseline_page(
        state.request.capture, state.partition, state.page);

      if (!page) {
        return detail::source_failure(std::move(page.error()));
      }

      if (control.stop.stop_requested()) {
        return detail::cancelled();
      }

      return detail::apply_page(
        database, control, capture, proof, state, *page, previous_replays);
    }

    if (frontier.event_pages <= state.page) {
      return detail::failure(
        operation::metadata_generation_failure_kind::malformed_state,
        "SALad FDB metadata projection event cursor is invalid");
    }

    auto page = captures.read_event_page(
      state.request.capture, state.partition, state.page);

    if (!page) {
      return detail::source_failure(std::move(page.error()));
    }

    if (control.stop.stop_requested()) {
      return detail::cancelled();
    }

    return detail::apply_page(
      database, control, capture, proof, state, *page, previous_replays);
  }

  static operation::metadata_generation_result add_replays(
    operation::metadata_generation_progress progress,
    const std::size_t replays)
  {
    if (auto *materializing =
          std::get_if<operation::metadata_convergence_materializing>(
            &progress)) {
      materializing->work.transaction_retries += replays;
    }

    if (auto *verifying =
          std::get_if<operation::metadata_convergence_verifying>(&progress)) {
      verifying->work.transaction_retries += replays;
    }

    return progress;
  }
};

static_assert(operation::metadata_continuous_target<
  libfdb_metadata_projection_target>);

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_LIBFDB_METADATA_PROJECTION_H
