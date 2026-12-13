// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_CAPTURE_SERVICE_H
 #define RGW_SALAD_OPERATION_METADATA_CAPTURE_SERVICE_H

#include <datum/codec/zpp.h>

#include "keyspace/metadata_capture.h"
#include "operation/metadata_capture.h"
#include "operation/metadata_source_storage.h"

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_capture_schema_version = 3;
inline constexpr std::size_t default_metadata_capture_attempts = 16;

// The manifest is the small, durable coordinator record. Partition progress
// remains in separate rows so advancing one partition does not rewrite it all:
struct metadata_capture_manifest final {
  std::uint16_t schema_version = metadata_capture_schema_version;
  metadata_capture_name name;
  std::string source_epoch;
  metadata_source_cut_phase phase = metadata_source_cut_phase::preparing;
  std::string invalidation_reason;
  std::uint64_t operation_revision = 0;
  std::uint32_t next_partition = 0;

  constexpr bool operator==(const metadata_capture_manifest&) const = default;
};

auto serialize(const metadata_capture_manifest& value)
  -> decltype(datum::checked_members<7>(value));

struct metadata_capture_authority_lost final {
  std::string reason;

  constexpr bool operator==(
    const metadata_capture_authority_lost&) const = default;
};

using metadata_capture_authority_observation =
  std::variant<metadata_source_authority, metadata_capture_authority_lost>;
using metadata_capture_epoch_result =
  std::expected<validated::source_epoch, metadata_capture_failure>;
using metadata_capture_authority_result =
  std::expected<metadata_capture_authority_observation,
                metadata_capture_failure>;

struct metadata_capture_partition_advance final {
  metadata_source_partition_progress progress;
  metadata_capture_materialization materialization;
};

using metadata_capture_partition_result =
  std::expected<metadata_capture_partition_advance,
                metadata_capture_failure>;
using metadata_capture_partition_release_result =
  std::expected<metadata_source_partition_progress,
                metadata_capture_failure>;

// commit() atomically compares object_version and applies the update. False
// means the caller cannot claim that exact update; rereading resolves either a
// conflict or an indeterminate response:
template <typename StorageT>
concept metadata_capture_storage = requires(
  StorageT& storage,
  const std::set<std::string>& keys,
  const std::string_view prefix,
  const std::string_view after,
  const std::size_t maximum,
  const metadata_journal_commit& commit)
{
  { storage.read_metadata_source_rows(keys) } ->
    std::same_as<metadata_source_rows>;
  { storage.scan_metadata_source_rows(prefix, after, maximum) } ->
    std::same_as<metadata_source_scan>;
  { storage.commit(commit) } -> std::same_as<bool>;
};

// Native work is bounded and named by the capture and partition. An operation
// may be repeated after its native effect when recording its returned evidence
// conflicts or has an indeterminate response, so both partition operations
// must be idempotent for the supplied durable progress. Release must also
// remove a matching native pin when progress says no pin exists: the pin may
// have committed immediately before its progress update was lost. Once an
// effect occurs, its evidence must be returned even if cancellation is then
// requested:
template <typename BackendT>
concept metadata_capture_backend = requires(
  BackendT& backend,
  const data::bucket_identity& bucket,
  const metadata_capture_name& capture,
  const metadata_source_epoch& epoch,
  const metadata_source_partition_progress& progress,
  std::stop_token cancellation)
{
  { backend.open_epoch(bucket, cancellation) } ->
    std::same_as<metadata_capture_epoch_result>;
  { backend.observe_authority(epoch, cancellation) } ->
    std::same_as<metadata_capture_authority_result>;
  { backend.advance_partition(capture, epoch, progress, cancellation) } ->
    std::same_as<metadata_capture_partition_result>;
  { backend.release_partition(capture, epoch, progress, cancellation) } ->
    std::same_as<metadata_capture_partition_release_result>;
};

namespace metadata_capture_detail {

constexpr void validate_manifest_shape_for_valid_epoch(
  const metadata_capture_manifest& manifest,
  const metadata_source_epoch& epoch,
  const bool has_frontier)
{
  if (metadata_capture_schema_version != manifest.schema_version ||
      !valid_metadata_capture_name(manifest.name) ||
      0 == manifest.operation_revision) {
    throw std::invalid_argument {
      "SALad metadata capture manifest is invalid"
    };
  }

  if (manifest.name.scope != epoch.scope ||
      manifest.name.bucket != epoch.bucket ||
      manifest.source_epoch != epoch.epoch ||
      epoch.partitions.size() < manifest.next_partition) {
    throw std::invalid_argument {
      "SALad metadata capture manifest has inconsistent identity or progress"
    };
  }

  metadata_source_cut_detail::validate_cut_shape(
    manifest.phase, has_frontier, manifest.invalidation_reason);

  if ((metadata_source_cut_phase::sealed == manifest.phase ||
       metadata_source_cut_phase::retired == manifest.phase) &&
      epoch.partitions.size() != manifest.next_partition) {
    throw std::invalid_argument {
      "SALad terminal metadata capture has incomplete partition progress"
    };
  }
}

inline void validate_frontier_for_manifest(
  const metadata_capture_manifest& manifest,
  const validated::source_frontier& frontier)
{
  if (manifest.name.name != frontier->token ||
      manifest.name.name != frontier->cut) {
    throw std::invalid_argument {
      "SALad metadata capture frontier has another identity"
    };
  }
}

} // namespace metadata_capture_detail

namespace metadata_capture_detail {

constexpr metadata_source_cut_state cut_state_for(
  const metadata_capture_manifest& manifest,
  std::optional<metadata_source_frontier> frontier = std::nullopt)
{
  return {
    .cut = manifest.name.name,
    .source_epoch = manifest.source_epoch,
    .phase = manifest.phase,
    .frontier = std::move(frontier),
    .invalidation_reason = manifest.invalidation_reason
  };
}

constexpr void apply_cut_state(metadata_capture_manifest& manifest,
                               const metadata_source_cut_state& cut)
{
  manifest.phase = cut.phase;
  manifest.invalidation_reason = cut.invalidation_reason;
}

inline metadata_capture_result failure(
  metadata_capture_failure cause)
{
  return std::unexpected(std::move(cause));
}

inline metadata_capture_result failure(
  const metadata_capture_failure_kind kind,
  std::string reason)
{
  return failure(metadata_capture_failure {
    .kind = kind,
    .reason = std::move(reason)
  });
}

inline metadata_capture_result progress_for(
  metadata_capture_manifest&& manifest,
  const std::optional<validated::source_frontier>& frontier)
{
  switch (manifest.phase) {
  default:
    throw std::logic_error { "SALad metadata capture has an invalid phase" };
  case metadata_source_cut_phase::preparing:
  case metadata_source_cut_phase::capturing:
    return metadata_capture_progress {
      .state = metadata_capture_working {}
    };
  case metadata_source_cut_phase::sealed:
    if (!frontier) {
      throw std::logic_error {
        "SALad sealed metadata capture has incomplete proof"
      };
    }

    return metadata_capture_progress {
      .state = metadata_capture_ready {
        .frontier = *frontier
      }
    };
  case metadata_source_cut_phase::invalidated:
    return metadata_capture_progress {
      .state = metadata_capture_invalidated {
        .reason = std::move(manifest.invalidation_reason)
      }
    };
  case metadata_source_cut_phase::releasing:
    return metadata_capture_progress {
      .state = metadata_capture_releasing {}
    };
  case metadata_source_cut_phase::retired:
    return metadata_capture_progress {
      .state = metadata_capture_retired {}
    };
  }
}

constexpr bool fixed_progress_changed(
  const auto& before,
  const auto& after) noexcept
{
  return before && before != after;
}

constexpr void validate_partition_advance(
  const metadata_source_partition_progress& before,
  const metadata_capture_partition_advance& advanced)
{
  const auto& after = advanced.progress;

  validate_metadata_source_partition_progress(after);

  if (before.partition != after.partition ||
      fixed_progress_changed(before.event_lower, after.event_lower) ||
      fixed_progress_changed(before.work_barrier, after.work_barrier) ||
      fixed_progress_changed(before.event_upper, after.event_upper) ||
      before.baseline_pages > after.baseline_pages ||
      before.baseline_records > after.baseline_records ||
      before.event_pages > after.event_pages ||
      before.event_records > after.event_records ||
      (before.retention_pinned && !after.retention_pinned) ||
      (before.baseline_complete && !after.baseline_complete) ||
      (before.work_closed_through &&
       (!after.work_closed_through ||
        *after.work_closed_through < *before.work_closed_through)) ||
      (before.events_captured_through &&
       (!after.events_captured_through ||
        *after.events_captured_through <
          *before.events_captured_through)) ||
      (!before.invalidation_reason.empty() &&
       before.invalidation_reason != after.invalidation_reason)) {
    throw std::runtime_error {
      "SALad metadata capture partition progress regressed"
    };
  }

  if (const auto *page =
        std::get_if<metadata_capture_baseline_page>(
          &advanced.materialization)) {
    validate_metadata_capture_baseline_page(*page);

    auto expected = before;
    expected.baseline_cursor = page->next_cursor;
    expected.baseline_pages = 1 + before.baseline_pages;
    expected.baseline_records += page->changes.size();
    expected.baseline_complete = page->complete;

    if (page->partition != before.partition ||
        page->number != before.baseline_pages ||
        page->cursor != before.baseline_cursor || expected != after) {
      throw std::runtime_error {
        "SALad metadata capture baseline page and progress disagree"
      };
    }

    return;
  }

  if (const auto *page =
        std::get_if<metadata_capture_event_page>(
          &advanced.materialization)) {
    validate_metadata_capture_event_page(*page);

    if (!before.event_lower || !before.event_upper) {
      throw std::runtime_error {
        "SALad metadata capture event page has no durable bounds"
      };
    }

    const auto captured = before.events_captured_through.value_or(
      *before.event_lower);
    auto expected = before;
    expected.events_captured_through = page->through;
    expected.event_pages = 1 + before.event_pages;
    expected.event_records += page->events.size();

    if (page->partition != before.partition ||
        page->number != before.event_pages || page->after != captured ||
        *before.event_upper < page->through ||
        page->complete != (page->through == *before.event_upper) ||
        expected != after) {
      throw std::runtime_error {
        "SALad metadata capture event page and progress disagree"
      };
    }

    return;
  }

  if (before.baseline_cursor != after.baseline_cursor ||
      before.baseline_pages != after.baseline_pages ||
      before.baseline_records != after.baseline_records ||
      before.event_pages != after.event_pages ||
      before.event_records != after.event_records) {
    throw std::runtime_error {
      "SALad metadata capture progress advanced without its page"
    };
  }
}

constexpr void validate_partition_release(
  const metadata_source_partition_progress& before,
  const metadata_source_partition_progress& after)
{
  auto expected = before;
  expected.retention_pinned = false;

  validate_metadata_source_partition_progress(after);
  if (expected != after) {
    throw std::runtime_error {
      "SALad metadata capture release changed partition evidence"
    };
  }
}

constexpr std::optional<std::string> invalidation_for(
  const metadata_source_epoch& epoch,
  const metadata_capture_authority_observation& observation)
{
  if (const auto *lost =
        std::get_if<metadata_capture_authority_lost>(&observation)) {
    if (!valid_metadata_source_component(
          lost->reason, maximum_metadata_source_invalidation_bytes)) {
      throw std::invalid_argument {
        "SALad metadata source loss has an invalid reason"
      };
    }

    return lost->reason;
  }

  const auto& authority = std::get<metadata_source_authority>(observation);
  validate_metadata_source_authority(authority);

  if (metadata_source_topology_phase::stable != authority.phase) {
    return "native metadata topology is changing";
  }

  if (!metadata_source_authority_matches(epoch, authority)) {
    return "native metadata authority changed";
  }

  return std::nullopt;
}

} // namespace metadata_capture_detail

template <metadata_capture_storage StorageT,
          metadata_capture_backend BackendT>
class basic_metadata_capture_service final {
  // The service is the only writer of these append-only rows. Keep one safely
  // published entry so bounded calls neither reload nor copy a large epoch:
  struct immutable_cache_entry final {
    metadata_capture_name capture;
    validated::source_epoch epoch;
    std::optional<validated::source_frontier> frontier;
  };

  struct capture_rows final {
    metadata_source_rows rows;
    std::optional<metadata_capture_manifest> manifest;
    std::optional<validated::source_epoch> epoch;
    std::optional<validated::source_frontier> frontier;
  };

  struct partition_rows final {
    std::optional<std::uint64_t> object_version;
    std::optional<metadata_source_partition_progress> progress;
  };

  StorageT& storage;
  BackendT& backend;
  std::size_t maximum_attempts;
  std::atomic<std::shared_ptr<const immutable_cache_entry>> immutable_cache;

 public:
  explicit basic_metadata_capture_service(
    StorageT& storage,
    BackendT& backend,
    const std::size_t maximum_attempts = default_metadata_capture_attempts)
    : storage(storage),
      backend(backend),
      maximum_attempts(maximum_attempts)
  {
    if (0 == maximum_attempts) {
      throw std::invalid_argument {
        "SALad metadata capture needs at least one conflict attempt"
      };
    }
  }

  [[nodiscard]] metadata_capture_result advance(
    const metadata_capture_name& capture,
    const std::stop_token cancellation = {}) try
  {
    return advance_capture(capture, cancellation);
  } catch (const std::system_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::source_unavailable, e.what());
  } catch (const std::logic_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::malformed_state, e.what());
  } catch (const std::runtime_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::malformed_state, e.what());
  }

  [[nodiscard]] metadata_capture_result release(
    const metadata_capture_name& capture,
    const std::stop_token cancellation = {}) try
  {
    return release_capture(capture, cancellation);
  } catch (const std::system_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::source_unavailable, e.what());
  } catch (const std::logic_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::malformed_state, e.what());
  } catch (const std::runtime_error& e) {
    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::malformed_state, e.what());
  }

  [[nodiscard]] metadata_capture_validation_result validate(
    const metadata_capture_name& capture,
    const std::stop_token cancellation = {}) try
  {
    return validate_capture(capture, cancellation);
  } catch (const std::system_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::source_unavailable,
      .reason = e.what()
    });
  } catch (const std::logic_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = e.what()
    });
  } catch (const std::runtime_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = e.what()
    });
  }

  [[nodiscard]] metadata_capture_baseline_page_result read_baseline_page(
    const metadata_capture_name& capture,
    const std::uint32_t partition,
    const std::uint64_t page)
  {
    return read_page<metadata_capture_baseline_page>(
      capture, partition, page);
  }

  [[nodiscard]] metadata_capture_event_page_result read_event_page(
    const metadata_capture_name& capture,
    const std::uint32_t partition,
    const std::uint64_t page)
  {
    return read_page<metadata_capture_event_page>(capture, partition, page);
  }

 private:
  template <typename PageT>
  requires std::same_as<PageT, metadata_capture_baseline_page> ||
           std::same_as<PageT, metadata_capture_event_page>
  std::expected<PageT, metadata_capture_failure> read_page(
    const metadata_capture_name& capture,
    const std::uint32_t partition,
    const std::uint64_t page) try
  {
    auto observed = readable_capture(capture);

    if (!observed) {
      return std::unexpected(std::move(observed.error()));
    }

    const auto& frontier = **observed->frontier;

    if (frontier.partitions.size() <= partition) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::invalid_request,
        .reason = "metadata capture partition is outside its frontier"
      });
    }

    const auto& partition_frontier = frontier.partitions[partition];
    const auto pages = [&] {
      if constexpr (std::same_as<PageT, metadata_capture_baseline_page>) {
        return partition_frontier.baseline_pages;
      }

      return partition_frontier.event_pages;
    }();

    if (pages <= page) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::invalid_request,
        .reason = "metadata capture page is outside its frontier"
      });
    }

    const auto storage_key = [&] {
      if constexpr (std::same_as<PageT, metadata_capture_baseline_page>) {
        return key::metadata_capture_baseline_page_key(
          capture.name, partition, page);
      }

      return key::metadata_capture_event_page_key(
        capture.name, partition, page);
    }();
    const auto rows = storage.read_metadata_source_rows({
      std::string {datum::key::key_view(storage_key)}
    });
    auto result = metadata_source_value<PageT>(rows, storage_key);

    if (!result) {
      throw std::runtime_error {
        "SALad metadata capture is missing a materialized page"
      };
    }

    if constexpr (std::same_as<PageT, metadata_capture_baseline_page>) {
      validate_metadata_capture_baseline_page(*result);
      validate_metadata_capture_change_source(
        result->changes, capture.bucket);

      if (0 == page && !result->cursor.empty()) {
        throw std::runtime_error {
          "SALad metadata capture baseline does not begin at its source"
        };
      }
    }

    if constexpr (std::same_as<PageT, metadata_capture_event_page>) {
      validate_metadata_capture_event_page(*result);
      validate_metadata_capture_event_source(result->events, capture.bucket);

      if (0 == page && result->after != partition_frontier.event_lower) {
        throw std::runtime_error {
          "SALad metadata capture events do not begin at their lower bound"
        };
      }
    }

    if (result->partition != partition_frontier.partition ||
        result->number != page ||
        result->complete != (1 + page == pages)) {
      throw std::runtime_error {
        "SALad metadata capture page contradicts its frontier"
      };
    }

    return std::move(*result);
  } catch (const std::system_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::source_unavailable,
      .reason = e.what()
    });
  } catch (const std::logic_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = e.what()
    });
  } catch (const std::runtime_error& e) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = e.what()
    });
  }

  std::expected<capture_rows, metadata_capture_failure> readable_capture(
    const metadata_capture_name& capture)
  {
    if (!valid_metadata_capture_name(capture)) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::invalid_request,
        .reason = "metadata capture name is invalid"
      });
    }

    auto observed = read_capture(capture);

    if (!observed.manifest) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::invalid_request,
        .reason = "metadata capture does not exist"
      });
    }

    if (observed.manifest->name != capture) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::conflicting_request,
        .reason = "metadata capture name is bound to another bucket"
      });
    }

    if (metadata_source_cut_phase::sealed != observed.manifest->phase ||
        !observed.frontier) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::not_ready,
        .reason = "metadata capture is not ready"
      });
    }

    return observed;
  }

  metadata_capture_validation_result validate_capture(
    const metadata_capture_name& capture,
    const std::stop_token cancellation)
  {
    if (!valid_metadata_capture_name(capture)) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::invalid_request,
        .reason = "metadata capture name is invalid"
      });
    }

    if (cancellation.stop_requested()) {
      return std::unexpected(metadata_capture_failure {
        .kind = metadata_capture_failure_kind::cancelled,
        .reason = "metadata capture validation was cancelled"
      });
    }

    auto observed = readable_capture(capture);

    if (!observed) {
      return std::unexpected(std::move(observed.error()));
    }

    auto authority = backend.observe_authority(
      **observed->epoch, cancellation);

    if (!authority) {
      return std::unexpected(std::move(authority.error()));
    }

    if (auto reason = metadata_capture_detail::invalidation_for(
          **observed->epoch, *authority)) {
      return metadata_capture_ineligible {
        .reason = std::move(*reason)
      };
    }

    return metadata_capture_ready {
      .frontier = *observed->frontier
    };
  }

  void remember_immutable(
    const metadata_capture_name& capture,
    const validated::source_epoch& epoch,
    const std::optional<validated::source_frontier>& frontier = std::nullopt)
  {
    immutable_cache.store(std::make_shared<const immutable_cache_entry>(
      immutable_cache_entry {
        .capture = capture,
        .epoch = epoch,
        .frontier = frontier
      }), std::memory_order_release);
  }

  capture_rows read_capture(const metadata_capture_name& capture)
  {
    const auto manifest_key =
      key::metadata_capture_manifest_key(capture.name);
    const auto epoch_key = key::metadata_capture_epoch_key(capture.name);
    const auto frontier_key =
      key::metadata_capture_frontier_key(capture.name);
    const auto cached = immutable_cache.load(std::memory_order_acquire);
    const auto use_cached_epoch = cached && cached->capture == capture;
    const auto use_cached_frontier = use_cached_epoch && cached->frontier;
    std::set<std::string> keys {
      std::string {datum::key::key_view(manifest_key)}
    };

    if (!use_cached_epoch) {
      keys.emplace(datum::key::key_view(epoch_key));
    }

    if (!use_cached_frontier) {
      keys.emplace(datum::key::key_view(frontier_key));
    }

    auto rows = storage.read_metadata_source_rows(keys);
    auto manifest = metadata_source_value<metadata_capture_manifest>(
      rows, manifest_key);
    auto epoch = use_cached_epoch
      ? std::optional {cached->epoch}
      : std::nullopt;
    auto frontier = use_cached_frontier
      ? cached->frontier
      : std::nullopt;

    if (!epoch) {
      auto stored_epoch = metadata_source_value<metadata_source_epoch>(
        rows, epoch_key);
      if (stored_epoch) {
        epoch = metadata_source_cut_detail::consume_source_epoch(
          std::move(*stored_epoch));
      }
    }

    if (!frontier) {
      auto stored_frontier = metadata_source_value<metadata_source_frontier>(
        rows, frontier_key);
      if (stored_frontier) {
        if (!epoch) {
          throw std::runtime_error {
            "SALad metadata capture frontier has no source epoch"
          };
        }

        frontier = metadata_source_cut_detail::consume_source_frontier(
          *epoch, std::move(*stored_frontier));
      }
    }

    if (manifest) {
      if (!epoch) {
        throw std::runtime_error {
          "SALad metadata capture manifest has no source epoch"
        };
      }

      if (frontier && !use_cached_frontier) {
        metadata_capture_detail::validate_frontier_for_manifest(
          *manifest, *frontier);
      }

      metadata_capture_detail::validate_manifest_shape_for_valid_epoch(
        *manifest, **epoch, static_cast<bool>(frontier));

      if (!use_cached_epoch || (frontier && !use_cached_frontier)) {
        remember_immutable(manifest->name, *epoch, frontier);
      }
    }

    if (!manifest && (epoch || frontier)) {
      throw std::runtime_error {
        "SALad metadata capture has durable state without a manifest"
      };
    }

    return {
      .rows = std::move(rows),
      .manifest = std::move(manifest),
      .epoch = epoch,
      .frontier = frontier
    };
  }

  partition_rows read_partition(
    const metadata_capture_manifest& manifest,
    const std::uint32_t ordinal)
  {
    const auto partition_key = key::metadata_capture_partition_key(
      manifest.name.name, ordinal);
    const auto rows = storage.read_metadata_source_rows({
      std::string { datum::key::key_view(partition_key) }
    });
    auto progress = metadata_source_value<
      metadata_source_partition_progress>(rows, partition_key);

    if (progress) {
      validate_metadata_source_partition_progress(*progress);
    }

    return {
      .object_version = rows.object_version,
      .progress = std::move(progress)
    };
  }

  std::optional<std::vector<metadata_source_partition_progress>>
  read_all_partitions(const metadata_capture_manifest& manifest,
                      const metadata_source_epoch& epoch,
                      const std::optional<std::uint64_t> object_version)
  {
    const auto root = key::metadata_capture_partition_root(
      manifest.name.name);
    const auto prefix = std::string { datum::key::key_view(root) };
    const auto scan = storage.scan_metadata_source_rows(
      prefix, prefix, epoch.partitions.size());

    if (object_version != scan.object_version) {
      return std::nullopt;
    }

    if (scan.truncated ||
        scan.values.size() != epoch.partitions.size()) {
      throw std::runtime_error {
        "SALad metadata capture has incomplete partition rows"
      };
    }

    std::vector<metadata_source_partition_progress> progress;
    progress.reserve(epoch.partitions.size());

    for (const auto& partition : epoch.partitions) {
      const auto partition_key = key::metadata_capture_partition_key(
        manifest.name.name, partition.ordinal);
      auto row = metadata_source_value<metadata_source_partition_progress>(
        scan, partition_key);

      if (!row) {
        throw std::runtime_error {
          "SALad metadata capture is missing a partition row"
        };
      }

      validate_metadata_source_partition_progress(*row);

      if (row->partition != partition) {
        throw std::runtime_error {
          "SALad metadata capture partition key and value differ"
        };
      }

      progress.push_back(std::move(*row));
    }

    return progress;
  }

  bool commit_capture(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest& manifest,
    const metadata_source_epoch& epoch,
    const bool has_frontier,
    const auto&... additional_writes)
  {
    if (std::numeric_limits<std::uint64_t>::max() ==
        manifest.operation_revision) {
      throw std::overflow_error {
        "SALad metadata capture operation revision overflow"
      };
    }

    ++manifest.operation_revision;
    metadata_capture_detail::validate_manifest_shape_for_valid_epoch(
      manifest, epoch, has_frontier);

    const auto commit =
      metadata_source_storage_detail::metadata_source_commit_for(
        object_version,
        std::pair {
          key::metadata_capture_manifest_key(manifest.name.name), manifest
        },
        additional_writes...);

    return storage.commit(commit);
  }

  bool commit_partition_advance(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest& manifest,
    const metadata_source_epoch& epoch,
    const metadata_capture_partition_advance& advanced)
  {
    const auto& progress = advanced.progress;
    const auto progress_row = std::pair {
      key::metadata_capture_partition_key(
        manifest.name.name, progress.partition.ordinal),
      progress
    };

    if (const auto *page =
          std::get_if<metadata_capture_baseline_page>(
            &advanced.materialization)) {
      return commit_capture(
        object_version,
        manifest,
        epoch,
        false,
        progress_row,
        std::pair {
          key::metadata_capture_baseline_page_key(
            manifest.name.name, page->partition.ordinal, page->number),
          *page
        });
    }

    if (const auto *page =
          std::get_if<metadata_capture_event_page>(
            &advanced.materialization)) {
      return commit_capture(
        object_version,
        manifest,
        epoch,
        false,
        progress_row,
        std::pair {
          key::metadata_capture_event_page_key(
            manifest.name.name, page->partition.ordinal, page->number),
          *page
        });
    }

    return commit_capture(
      object_version, manifest, epoch, false, progress_row);
  }

  metadata_capture_result advance_capture(
    const metadata_capture_name& capture,
    const std::stop_token cancellation)
  {
    if (!valid_metadata_capture_name(capture)) {
      return metadata_capture_detail::failure(
        metadata_capture_failure_kind::invalid_request,
        "metadata capture name is invalid");
    }

    if (cancellation.stop_requested()) {
      return metadata_capture_detail::failure(
        metadata_capture_failure_kind::cancelled,
        "metadata capture was cancelled");
    }

    auto first_observation = true;
    auto initial_revision = std::optional<std::uint64_t> {};

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      auto observed = read_capture(capture);

      if (observed.manifest) {
        if (observed.manifest->name != capture) {
          return metadata_capture_detail::failure(
            metadata_capture_failure_kind::conflicting_request,
            "metadata capture name is bound to another bucket");
        }

        if (!first_observation &&
            initial_revision != observed.manifest->operation_revision) {
          return metadata_capture_detail::progress_for(
            std::move(*observed.manifest), observed.frontier);
        }
      }

      if (!observed.manifest && !first_observation && initial_revision) {
        throw std::runtime_error {
          "SALad metadata capture manifest disappeared"
        };
      }

      if (first_observation) {
        first_observation = false;
        if (observed.manifest) {
          initial_revision = observed.manifest->operation_revision;
        }
      }

      if (!observed.manifest) {
        auto opened = backend.open_epoch(capture.bucket, cancellation);
        if (!opened) {
          return metadata_capture_detail::failure(
            std::move(opened.error()));
        }

        const auto& epoch = *opened;

        if (epoch->bucket != capture.bucket) {
          throw std::runtime_error {
            "SALad metadata capture backend opened another bucket"
          };
        }

        const auto source_epoch = epoch->epoch;

        metadata_capture_manifest manifest {
          .name = capture,
          .source_epoch = source_epoch
        };

        if (commit_capture(
              observed.rows.object_version,
              manifest,
              *epoch,
              false,
              std::pair {
                key::metadata_capture_epoch_key(capture.name), *epoch
              })) {
          remember_immutable(capture, epoch);

          return metadata_capture_detail::progress_for(
            std::move(manifest), {});
        }

        continue;
      }

      auto advanced = advance_existing(
        observed.rows.object_version,
        std::move(*observed.manifest),
        observed.epoch,
        observed.frontier,
        cancellation);
      if (advanced) {
        return std::move(*advanced);
      }
    }

    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::conflict_retry_limit,
      "metadata capture exceeded its conflict retry limit");
  }

  std::optional<metadata_capture_result> advance_existing(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest manifest,
    const std::optional<validated::source_epoch>& epoch,
    const std::optional<validated::source_frontier>& frontier,
    const std::stop_token cancellation)
  {
    switch (manifest.phase) {
    default:
      throw std::logic_error { "SALad metadata capture has an invalid phase" };
    case metadata_source_cut_phase::sealed:
    case metadata_source_cut_phase::invalidated:
    case metadata_source_cut_phase::releasing:
    case metadata_source_cut_phase::retired:
      return metadata_capture_detail::progress_for(
        std::move(manifest), frontier);
    case metadata_source_cut_phase::preparing:
      return advance_preparing(
        object_version, std::move(manifest), **epoch, cancellation);
    case metadata_source_cut_phase::capturing:
      return advance_capturing(
        object_version, std::move(manifest), *epoch, cancellation);
    }
  }

  std::optional<metadata_capture_result> advance_preparing(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest manifest,
    const metadata_source_epoch& epoch,
    const std::stop_token cancellation)
  {
    if (manifest.next_partition < epoch.partitions.size()) {
      const auto ordinal = manifest.next_partition;
      auto rows = read_partition(manifest, ordinal);

      if (object_version != rows.object_version) {
        return std::nullopt;
      }

      if (rows.progress) {
        throw std::runtime_error {
          "SALad metadata capture preparing cursor repeated a partition"
        };
      }

      const metadata_source_partition_progress initial {
        .partition = epoch.partitions[ordinal]
      };
      auto advanced = backend.advance_partition(
        manifest.name, epoch, initial, cancellation);

      if (!advanced) {
        return metadata_capture_detail::failure(
          std::move(advanced.error()));
      }

      metadata_capture_detail::validate_partition_advance(initial, *advanced);
      auto& progress = advanced->progress;

      if (progress.invalidation_reason.empty() &&
          (!progress.retention_pinned || !progress.event_lower)) {
        throw std::runtime_error {
          "SALad metadata capture backend did not pin its partition"
        };
      }

      if (!progress.invalidation_reason.empty()) {
        auto cut = invalidate_metadata_source_cut(
          metadata_capture_detail::cut_state_for(manifest),
          epoch,
          progress.invalidation_reason);
        metadata_capture_detail::apply_cut_state(manifest, cut);
      }

      if (progress.invalidation_reason.empty()) {
        ++manifest.next_partition;
      }

      if (!commit_partition_advance(
            object_version, manifest, epoch, *advanced)) {
        return std::nullopt;
      }

      return metadata_capture_detail::progress_for(
        std::move(manifest), {});
    }

    auto progress = read_all_partitions(manifest, epoch, object_version);
    if (!progress) {
      return std::nullopt;
    }

    auto observed = backend.observe_authority(epoch, cancellation);
    if (!observed) {
      return metadata_capture_detail::failure(
        std::move(observed.error()));
    }

    if (auto reason = metadata_capture_detail::invalidation_for(
          epoch, *observed)) {
      auto cut = invalidate_metadata_source_cut(
        metadata_capture_detail::cut_state_for(manifest),
        epoch,
        std::move(*reason));
      metadata_capture_detail::apply_cut_state(manifest, cut);
    }

    if (metadata_source_cut_phase::preparing == manifest.phase) {
      auto cut = begin_metadata_source_capture(
        metadata_capture_detail::cut_state_for(manifest),
        epoch,
        std::get<metadata_source_authority>(*observed),
        *progress);
      metadata_capture_detail::apply_cut_state(manifest, cut);
      manifest.next_partition = 0;
    }

    if (!commit_capture(
          object_version, manifest, epoch, false)) {
      return std::nullopt;
    }

    return metadata_capture_detail::progress_for(
      std::move(manifest), {});
  }

  std::optional<metadata_capture_result> advance_capturing(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest manifest,
    const validated::source_epoch& epoch,
    const std::stop_token cancellation)
  {
    if (manifest.next_partition < epoch->partitions.size()) {
      const auto ordinal = manifest.next_partition;
      auto rows = read_partition(manifest, ordinal);

      if (object_version != rows.object_version) {
        return std::nullopt;
      }

      if (!rows.progress) {
        throw std::runtime_error {
          "SALad metadata capture is missing its current partition"
        };
      }

      auto advanced = backend.advance_partition(
        manifest.name, *epoch, *rows.progress, cancellation);
      if (!advanced) {
        return metadata_capture_detail::failure(
          std::move(advanced.error()));
      }

      metadata_capture_detail::validate_partition_advance(
        *rows.progress, *advanced);
      auto& progress = advanced->progress;

      if (!progress.invalidation_reason.empty()) {
        auto cut = invalidate_metadata_source_cut(
          metadata_capture_detail::cut_state_for(manifest),
          *epoch,
          progress.invalidation_reason);
        metadata_capture_detail::apply_cut_state(manifest, cut);
      }

      if (progress.invalidation_reason.empty() &&
          metadata_source_cut_status::ready ==
            metadata_source_cut_detail::partition_status_for(progress)) {
        ++manifest.next_partition;
      }

      if (*rows.progress == progress &&
          ordinal == manifest.next_partition &&
          metadata_source_cut_phase::capturing == manifest.phase) {
        return metadata_capture_detail::progress_for(
          std::move(manifest), {});
      }

      if (!commit_partition_advance(
            object_version, manifest, *epoch, *advanced)) {
        return std::nullopt;
      }

      return metadata_capture_detail::progress_for(
        std::move(manifest), {});
    }

    auto progress = read_all_partitions(manifest, *epoch, object_version);
    if (!progress) {
      return std::nullopt;
    }

    auto observed = backend.observe_authority(*epoch, cancellation);
    if (!observed) {
      return metadata_capture_detail::failure(
        std::move(observed.error()));
    }

    if (auto reason = metadata_capture_detail::invalidation_for(
          *epoch, *observed)) {
      auto cut = invalidate_metadata_source_cut(
        metadata_capture_detail::cut_state_for(manifest),
        *epoch,
        std::move(*reason));
      metadata_capture_detail::apply_cut_state(manifest, cut);
    }

    auto frontier = std::optional<metadata_source_frontier> {};
    if (metadata_source_cut_phase::capturing == manifest.phase) {
      auto cut = seal_metadata_source_cut(
        metadata_capture_detail::cut_state_for(manifest),
        *epoch,
        std::get<metadata_source_authority>(*observed),
        *progress,
        manifest.name.name);
      frontier = std::move(cut.frontier);
      metadata_capture_detail::apply_cut_state(manifest, cut);
    }

    if (!frontier) {
      if (!commit_capture(
            object_version, manifest, *epoch, false)) {
        return std::nullopt;
      }

      return metadata_capture_detail::progress_for(
        std::move(manifest), {});
    }

    if (!commit_capture(
          object_version,
          manifest,
          *epoch,
          true,
          std::pair {
            key::metadata_capture_frontier_key(manifest.name.name),
            *frontier
          })) {
      return std::nullopt;
    }

    auto ready_frontier = metadata_source_cut_detail::consume_source_frontier(
      epoch, std::move(*frontier));

    return metadata_capture_progress {
      .state = metadata_capture_ready {
        .frontier = ready_frontier
      }
    };
  }

  metadata_capture_result release_capture(
    const metadata_capture_name& capture,
    const std::stop_token cancellation)
  {
    if (!valid_metadata_capture_name(capture)) {
      return metadata_capture_detail::failure(
        metadata_capture_failure_kind::invalid_request,
        "metadata capture name is invalid");
    }

    if (cancellation.stop_requested()) {
      return metadata_capture_detail::failure(
        metadata_capture_failure_kind::cancelled,
        "metadata capture release was cancelled");
    }

    auto first_observation = true;
    auto initial_revision = std::optional<std::uint64_t> {};

    for (auto attempt = std::size_t {0}; attempt < maximum_attempts;
         ++attempt) {
      auto observed = read_capture(capture);

      if (!observed.manifest) {
        // There is no durable capture left to advance, so release is complete:
        return metadata_capture_progress {
          .state = metadata_capture_retired {}
        };
      }

      if (observed.manifest->name != capture) {
        return metadata_capture_detail::failure(
          metadata_capture_failure_kind::conflicting_request,
          "metadata capture name is bound to another bucket");
      }

      if (!first_observation &&
          initial_revision != observed.manifest->operation_revision) {
        return metadata_capture_detail::progress_for(
          std::move(*observed.manifest), observed.frontier);
      }

      if (first_observation) {
        first_observation = false;
        initial_revision = observed.manifest->operation_revision;
      }

      auto released = release_existing(
        observed.rows.object_version,
        std::move(*observed.manifest),
        **observed.epoch,
        observed.frontier,
        cancellation);
      if (released) {
        return std::move(*released);
      }
    }

    return metadata_capture_detail::failure(
      metadata_capture_failure_kind::conflict_retry_limit,
      "metadata capture release exceeded its conflict retry limit");
  }

  std::optional<metadata_capture_result> release_existing(
    const std::optional<std::uint64_t> object_version,
    metadata_capture_manifest manifest,
    const metadata_source_epoch& epoch,
    const std::optional<validated::source_frontier>& frontier,
    const std::stop_token cancellation)
  {
    if (metadata_source_cut_phase::retired == manifest.phase) {
      return metadata_capture_detail::progress_for(
        std::move(manifest), frontier);
    }

    if (metadata_source_cut_phase::releasing != manifest.phase) {
      auto cut = metadata_capture_detail::cut_state_for(
        manifest,
        frontier
          ? std::optional<metadata_source_frontier> {**frontier}
          : std::nullopt);

      if (metadata_source_cut_phase::preparing == manifest.phase ||
          metadata_source_cut_phase::capturing == manifest.phase) {
        cut = invalidate_metadata_source_cut(
          std::move(cut),
          epoch,
          "metadata capture was released before completion");
      }

      cut = begin_metadata_source_release(std::move(cut), epoch);
      metadata_capture_detail::apply_cut_state(manifest, cut);
      manifest.next_partition = 0;

      if (!commit_capture(
            object_version, manifest, epoch, cut.frontier.has_value())) {
        return std::nullopt;
      }

      return metadata_capture_detail::progress_for(
        std::move(manifest), frontier);
    }

    if (manifest.next_partition < epoch.partitions.size()) {
      const auto ordinal = manifest.next_partition;
      auto rows = read_partition(manifest, ordinal);

      if (object_version != rows.object_version) {
        return std::nullopt;
      }

      auto progress = rows.progress.value_or(
        metadata_source_partition_progress {
          .partition = epoch.partitions[ordinal]
        });

      if (progress.partition != epoch.partitions[ordinal]) {
        throw std::runtime_error {
          "SALad metadata capture release found another partition"
        };
      }

      auto released = backend.release_partition(
        manifest.name, epoch, progress, cancellation);
      if (!released) {
        return metadata_capture_detail::failure(
          std::move(released.error()));
      }

      metadata_capture_detail::validate_partition_release(
        progress, *released);
      progress = std::move(*released);

      ++manifest.next_partition;
      if (!commit_capture(
            object_version,
            manifest,
            epoch,
            static_cast<bool>(frontier),
            std::pair {
              key::metadata_capture_partition_key(
                manifest.name.name, progress.partition.ordinal),
              progress
            })) {
        return std::nullopt;
      }

      return metadata_capture_detail::progress_for(
        std::move(manifest), frontier);
    }

    auto progress = read_all_partitions(manifest, epoch, object_version);
    if (!progress) {
      return std::nullopt;
    }

    auto cut = retire_metadata_source_cut(
      metadata_capture_detail::cut_state_for(
        manifest,
        frontier
          ? std::optional<metadata_source_frontier> {**frontier}
          : std::nullopt),
      epoch,
      *progress);
    metadata_capture_detail::apply_cut_state(manifest, cut);

    if (!commit_capture(
          object_version, manifest, epoch, static_cast<bool>(frontier))) {
      return std::nullopt;
    }

    return metadata_capture_detail::progress_for(
      std::move(manifest), frontier);
  }
};

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_CAPTURE_SERVICE_H
