// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_SOURCE_CUT_H
 #define RGW_SALAD_OPERATION_METADATA_SOURCE_CUT_H

#include <datum/codec/zpp.h>

#include "model/data.h"
#include "operation/metadata_projection.h"

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_source_cut_schema_version = 4;
inline constexpr std::size_t maximum_metadata_source_identity_bytes = 256;
inline constexpr std::size_t maximum_metadata_source_object_bytes = 1'024;
inline constexpr std::size_t maximum_metadata_source_pool_bytes = 1'024;
inline constexpr std::size_t maximum_metadata_source_cursor_bytes = 4'096;

// Native RGW's maximum normal bucket-index topology bounds source partitions:
inline constexpr std::uint32_t maximum_metadata_source_partitions = 65'521;
inline constexpr std::size_t maximum_metadata_source_invalidation_bytes =
  1'024;

// Work assignment and canonical publication have independent orders:
struct metadata_source_work_position final {
  std::uint64_t value = 0;

  constexpr auto operator<=>(
    const metadata_source_work_position&) const = default;
};

struct metadata_source_event_position final {
  std::uint64_t value = 0;

  constexpr auto operator<=>(
    const metadata_source_event_position&) const = default;
};

enum struct metadata_source_topology_phase : std::uint8_t {
  stable,
  creating,
  resharding,
  removing
};

enum struct metadata_source_cut_phase : std::uint8_t {
  preparing,
  capturing,
  sealed,
  invalidated,
  releasing,
  retired
};

enum struct metadata_source_cut_status : std::uint8_t {
  ready,
  not_capturing,
  topology_transition,
  authority_mismatch,
  incomplete_membership,
  retention_missing,
  baseline_incomplete,
  work_pending,
  events_pending,
  source_invalidated
};

struct metadata_source_revision final {
  std::uint64_t version = 0;
  // Native revisions are ordered only when their possibly empty tags match.
  std::string tag;

  constexpr bool operator==(const metadata_source_revision&) const = default;
};

struct metadata_source_pool final {
  std::int64_t id = -1;
  std::string name;
  std::string ns;

  constexpr auto operator<=>(const metadata_source_pool&) const = default;
};

struct metadata_source_pool_view final {
  std::int64_t id;
  std::string_view ns;
};

constexpr bool same_metadata_source_pool(
  const metadata_source_pool& declared, const metadata_source_pool_view observed) noexcept
{
  return declared.id == observed.id && declared.ns == observed.ns;
}

constexpr bool metadata_source_pools_cover(
  const std::span<const metadata_source_pool> declared,
  const std::span<const metadata_source_pool> observed) noexcept
{
  return !observed.empty() && std::ranges::all_of(observed, [declared](const auto& pool) {
    return std::ranges::any_of(declared, [&pool](const auto& source) {
      return same_metadata_source_pool(source, {pool.id, pool.ns});
    });
  });
}

struct metadata_source_epoch_partition final {
  std::uint32_t ordinal = 0;
  std::string object;

  constexpr bool operator==(
    const metadata_source_epoch_partition&) const = default;
};

struct metadata_source_epoch final {
  std::uint16_t schema_version = metadata_source_cut_schema_version;
  std::uint16_t projection_schema = metadata_projection_schema_version;
  data::metadata_source_scope scope;
  std::string epoch;
  data::bucket_identity bucket;
  std::string bucket_marker;
  // Revisions that declared this source, retained across metadata-only updates:
  metadata_source_revision bucket_instance_revision;
  metadata_source_revision placement_configuration_revision;
  std::uint64_t index_generation = 0;
  data::bucket_index_layout index;
  metadata_source_pool index_pool;
  std::vector<metadata_source_pool> data_pools;
  std::vector<metadata_source_epoch_partition> partitions;

  constexpr bool operator==(const metadata_source_epoch&) const = default;
};

// Presents the immutable portion of an epoch without manufacturing an owning
// epoch merely to validate another persisted representation:
struct metadata_source_epoch_description_view final {
  std::uint16_t schema_version = 0;
  std::uint16_t projection_schema = 0;
  const data::metadata_source_scope& scope;
  std::string_view epoch;
  const data::bucket_identity& bucket;
  std::string_view bucket_marker;
  const metadata_source_revision& bucket_instance_revision;
  const metadata_source_revision& placement_configuration_revision;
  std::uint64_t index_generation = 0;
  const data::bucket_index_layout& index;
  const metadata_source_pool& index_pool;
  std::span<const metadata_source_pool> data_pools;
};

struct metadata_source_authority final {
  data::metadata_source_scope scope;
  metadata_source_topology_phase phase = metadata_source_topology_phase::stable;
  metadata_source_revision bucket_instance_revision;
  metadata_source_revision placement_configuration_revision;

  constexpr bool operator==(const metadata_source_authority&) const = default;
};

// One row is retained for each epoch partition while a cut is being built:
struct metadata_source_partition_progress final {
  metadata_source_epoch_partition partition;
  std::string baseline_cursor;
  std::optional<metadata_source_event_position> event_lower;
  std::optional<metadata_source_work_position> work_barrier;
  std::optional<metadata_source_work_position> work_closed_through;
  std::optional<metadata_source_event_position> event_upper;
  std::optional<metadata_source_event_position> events_captured_through;
  std::uint64_t baseline_pages = 0;
  std::uint64_t baseline_records = 0;
  std::uint64_t event_pages = 0;
  std::uint64_t event_records = 0;
  std::string invalidation_reason;
  bool retention_pinned = false;
  bool baseline_complete = false;

  constexpr bool operator==(
    const metadata_source_partition_progress&) const = default;
};

struct metadata_source_partition_frontier final {
  metadata_source_epoch_partition partition;
  metadata_source_event_position event_lower;
  metadata_source_work_position work_barrier;
  metadata_source_event_position event_upper;
  std::uint64_t baseline_pages = 0;
  std::uint64_t baseline_records = 0;
  std::uint64_t event_pages = 0;
  std::uint64_t event_records = 0;

  constexpr bool operator==(
    const metadata_source_partition_frontier&) const = default;
};

struct metadata_source_frontier final {
  std::uint16_t schema_version = metadata_source_cut_schema_version;
  std::uint16_t projection_schema = metadata_projection_schema_version;
  std::string token;
  std::string cut;
  std::string source_epoch;
  std::vector<metadata_source_partition_frontier> partitions;

  constexpr bool operator==(const metadata_source_frontier&) const = default;
};

struct metadata_source_cut_state final {
  std::uint16_t schema_version = metadata_source_cut_schema_version;
  std::string cut;
  std::string source_epoch;
  metadata_source_cut_phase phase = metadata_source_cut_phase::preparing;
  std::optional<metadata_source_frontier> frontier;
  std::string invalidation_reason;

  constexpr bool operator==(const metadata_source_cut_state&) const = default;
};

auto serialize(const metadata_source_revision& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_work_position& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_event_position& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_pool& value)
  -> decltype(datum::checked_members<3>(value));

auto serialize(const metadata_source_epoch_partition& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_epoch& value)
  -> decltype(datum::checked_members<13>(value));

auto serialize(const metadata_source_partition_progress& value)
  -> decltype(datum::checked_members<14>(value));

auto serialize(const metadata_source_partition_frontier& value)
  -> decltype(datum::checked_members<8>(value));

auto serialize(const metadata_source_frontier& value)
  -> decltype(datum::checked_members<6>(value));

auto serialize(const metadata_source_cut_state& value)
  -> decltype(datum::checked_members<6>(value));

constexpr bool valid_metadata_source_component(
  const std::string_view value,
  const std::size_t maximum) noexcept
{
  return !value.empty() && value.size() <= maximum &&
         std::string_view::npos == value.find('\0');
}

constexpr bool valid_metadata_source_text(
  const std::string_view value,
  const std::size_t maximum) noexcept
{
  return value.size() <= maximum &&
         std::string_view::npos == value.find('\0');
}

constexpr bool valid_metadata_source_bucket(
  const data::bucket_identity& bucket) noexcept
{
  return valid_metadata_source_text(
           bucket.tenant, maximum_metadata_source_identity_bytes) &&
         valid_metadata_source_component(
           bucket.name, maximum_metadata_source_identity_bytes) &&
         valid_metadata_source_component(
           bucket.instance, maximum_metadata_source_identity_bytes);
}

constexpr bool valid_metadata_source_scope(
  const data::metadata_source_scope& scope) noexcept
{
  return valid_metadata_source_component(
           scope.cluster_fsid, maximum_metadata_source_identity_bytes) &&
         valid_metadata_source_component(
           scope.zone_id, maximum_metadata_source_identity_bytes);
}

constexpr bool valid_metadata_source_revision(
  const metadata_source_revision& revision) noexcept
{
  return 0 != revision.version &&
         valid_metadata_source_text(
           revision.tag, maximum_metadata_source_identity_bytes);
}

constexpr void validate_metadata_source_revision(
  const metadata_source_revision& revision)
{
  if (!valid_metadata_source_revision(revision)) {
    throw std::invalid_argument {
      "SALad metadata source revision is invalid"
    };
  }
}

constexpr void validate_metadata_source_pool(
  const metadata_source_pool& pool)
{
  if (pool.id < 0 ||
      !valid_metadata_source_component(
        pool.name, maximum_metadata_source_pool_bytes) ||
      !valid_metadata_source_text(
        pool.ns, maximum_metadata_source_pool_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source pool is invalid"
    };
  }
}

constexpr void validate_metadata_source_epoch_partition(
  const metadata_source_epoch_partition& partition)
{
  if (!valid_metadata_source_component(
        partition.object, maximum_metadata_source_object_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source partition object is invalid"
    };
  }
}

constexpr void validate_metadata_source_epoch_description(
  const metadata_source_epoch_description_view epoch)
{
  if (metadata_source_cut_schema_version != epoch.schema_version) {
    throw std::runtime_error {
      "SALad metadata source epoch has an unsupported source schema"
    };
  }

  if (metadata_projection_schema_version != epoch.projection_schema) {
    throw std::runtime_error {
      "SALad metadata source epoch has an unsupported projection schema"
    };
  }

  if (!valid_metadata_source_component(
        epoch.epoch, maximum_metadata_source_identity_bytes) ||
      !valid_metadata_source_scope(epoch.scope) ||
      !valid_metadata_source_bucket(epoch.bucket) ||
      !valid_metadata_source_component(
        epoch.bucket_marker, maximum_metadata_source_identity_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source epoch has an invalid identity"
    };
  }

  validate_metadata_source_revision(epoch.bucket_instance_revision);
  validate_metadata_source_revision(epoch.placement_configuration_revision);
  validate_metadata_source_pool(epoch.index_pool);

  if (data::bucket_index_kind::normal != epoch.index.kind ||
      0 == epoch.index.shards ||
      maximum_metadata_source_partitions < epoch.index.shards ||
      epoch.data_pools.empty()) {
    throw std::invalid_argument {
      "SALad metadata source epoch has incomplete bucket topology"
    };
  }

  for (const auto& [index, pool] : epoch.data_pools | std::views::enumerate) {
    validate_metadata_source_pool(pool);

    if (std::ranges::any_of(epoch.data_pools | std::views::take(index),
          [&pool](const auto& previous) {
            return pool.id == previous.id || pool.name == previous.name;
          })) {
      throw std::invalid_argument {"SALad metadata source data-pool identity is ambiguous"};
    }
  }

  if (std::ranges::adjacent_find(
        epoch.data_pools,
        [](const auto& left, const auto& right) {
          return !(left < right);
        }) != std::end(epoch.data_pools)) {
    throw std::invalid_argument {
      "SALad metadata source data pools are not strictly ordered"
    };
  }
}

constexpr void validate_metadata_source_epoch_description(
  const metadata_source_epoch& epoch)
{
  validate_metadata_source_epoch_description(
    metadata_source_epoch_description_view {
      .schema_version = epoch.schema_version,
      .projection_schema = epoch.projection_schema,
      .scope = epoch.scope,
      .epoch = epoch.epoch,
      .bucket = epoch.bucket,
      .bucket_marker = epoch.bucket_marker,
      .bucket_instance_revision = epoch.bucket_instance_revision,
      .placement_configuration_revision =
        epoch.placement_configuration_revision,
      .index_generation = epoch.index_generation,
      .index = epoch.index,
      .index_pool = epoch.index_pool,
      .data_pools = epoch.data_pools
    });
}

constexpr void validate_metadata_source_epoch(
  const metadata_source_epoch& epoch)
{
  validate_metadata_source_epoch_description(epoch);

  if (epoch.index.shards != epoch.partitions.size()) {
    throw std::invalid_argument {
      "SALad metadata source epoch has incomplete partition membership"
    };
  }

  std::vector<std::string_view> partition_objects;
  partition_objects.reserve(epoch.partitions.size());

  for (const auto& [ordinal, partition] : epoch.partitions | std::views::enumerate) {
    validate_metadata_source_epoch_partition(partition);

    if (!std::cmp_equal(partition.ordinal, ordinal)) {
      throw std::invalid_argument {
        "SALad metadata source epoch does not contain every partition ordinal"
      };
    }

    partition_objects.push_back(partition.object);
  }

  std::ranges::sort(partition_objects);
  if (std::ranges::adjacent_find(partition_objects) !=
      std::end(partition_objects)) {
    throw std::invalid_argument {
      "SALad metadata source epoch repeats a partition object"
    };
  }
}

namespace validated {

class source_epoch;

} // namespace validated

namespace metadata_source_cut_detail {

validated::source_epoch consume_source_epoch(metadata_source_epoch&& epoch);

} // namespace metadata_source_cut_detail

namespace validated {

// Owns an immutable validated epoch. Proof admission copies so that a caller
// cannot retain an alias into moved container storage and mutate the proof:
class source_epoch final {
  std::shared_ptr<const metadata_source_epoch> value;

  friend source_epoch metadata_source_cut_detail::consume_source_epoch(
    metadata_source_epoch&&);

  explicit source_epoch(const metadata_source_epoch& epoch)
    : value(std::make_shared<const metadata_source_epoch>(epoch))
  {}

  explicit source_epoch(metadata_source_epoch&& epoch)
    : value(std::make_shared<const metadata_source_epoch>(std::move(epoch)))
  {}

 public:
  // Copy-only handle semantics preserve a non-NULL proof after an apparent
  // move:
  source_epoch(const source_epoch&) noexcept = default;
  source_epoch& operator=(const source_epoch&) noexcept = default;

  [[nodiscard]] static source_epoch from(const metadata_source_epoch& epoch)
  {
    validate_metadata_source_epoch(epoch);

    return source_epoch {epoch};
  }

  [[nodiscard]] const metadata_source_epoch& operator*() const& noexcept
  {
    return *value;
  }

  const metadata_source_epoch& operator*() const&& = delete;

  [[nodiscard]] const metadata_source_epoch *operator->() const& noexcept
  {
    return value.get();
  }

  const metadata_source_epoch *operator->() const&& = delete;

  bool operator==(const source_epoch& other) const
  {
    return value == other.value || *value == *other.value;
  }
};

} // namespace validated

namespace metadata_source_cut_detail {

// Trusted source adapters exclusively own decoded epochs and can transfer
// their storage after admission without preserving aliases:
inline validated::source_epoch consume_source_epoch(
  metadata_source_epoch&& epoch)
{
  validate_metadata_source_epoch(epoch);

  return validated::source_epoch {std::move(epoch)};
}

} // namespace metadata_source_cut_detail

constexpr void validate_metadata_source_authority(
  const metadata_source_authority& authority)
{
  if (!valid_metadata_source_scope(authority.scope)) {
    throw std::invalid_argument {
      "SALad metadata source authority has an invalid scope"
    };
  }

  switch (authority.phase) {
  default:
    throw std::invalid_argument {
      "SALad metadata source authority has an invalid topology phase"
    };
  case metadata_source_topology_phase::stable:
  case metadata_source_topology_phase::creating:
  case metadata_source_topology_phase::resharding:
  case metadata_source_topology_phase::removing:
    break;
  }

  validate_metadata_source_revision(authority.bucket_instance_revision);
  validate_metadata_source_revision(
    authority.placement_configuration_revision);
}

constexpr bool metadata_source_authority_matches(
  const metadata_source_epoch& epoch,
  const metadata_source_authority& authority) noexcept
{
  return metadata_source_topology_phase::stable == authority.phase &&
         epoch.scope == authority.scope &&
         epoch.bucket_instance_revision ==
           authority.bucket_instance_revision &&
         epoch.placement_configuration_revision ==
           authority.placement_configuration_revision;
}

namespace metadata_source_cut_detail {

constexpr bool valid_event_capture_counts(
  const metadata_source_partition_progress& progress) noexcept
{
  if ((0 == progress.event_pages) != (0 == progress.event_records) ||
      progress.event_records < progress.event_pages) {
    return false;
  }

  if (!progress.events_captured_through) {
    return 0 == progress.event_records;
  }

  if (!progress.event_lower ||
      *progress.events_captured_through < *progress.event_lower) {
    return false;
  }

  const auto captured = progress.events_captured_through->value -
                        progress.event_lower->value;

  return progress.event_records == captured;
}

constexpr bool valid_event_capture_counts(
  const metadata_source_partition_frontier& frontier) noexcept
{
  if (frontier.event_upper < frontier.event_lower) {
    return false;
  }

  const auto captured = frontier.event_upper.value -
                        frontier.event_lower.value;

  return (0 == frontier.event_pages) == (0 == frontier.event_records) &&
         frontier.event_pages <= frontier.event_records &&
         frontier.event_records == captured;
}

} // namespace metadata_source_cut_detail

constexpr void validate_metadata_source_partition_progress(
  const metadata_source_partition_progress& progress)
{
  validate_metadata_source_epoch_partition(progress.partition);

  if (maximum_metadata_source_cursor_bytes <
        progress.baseline_cursor.size()) {
    throw std::invalid_argument {
      "SALad metadata source baseline cursor exceeds the byte limit"
    };
  }

  if (maximum_metadata_source_invalidation_bytes <
        progress.invalidation_reason.size() ||
      std::string_view::npos !=
        std::string_view {progress.invalidation_reason}.find('\0')) {
    throw std::invalid_argument {
      "SALad metadata source invalidation reason is invalid"
    };
  }

  if ((0 == progress.baseline_pages &&
       (0 != progress.baseline_records ||
        !progress.baseline_cursor.empty() || progress.baseline_complete)) ||
      (0 != progress.baseline_pages && !progress.baseline_complete &&
       progress.baseline_cursor.empty()) ||
      (progress.baseline_complete && !progress.baseline_cursor.empty()) ||
      !metadata_source_cut_detail::valid_event_capture_counts(progress) ||
      (0 != progress.event_pages && !progress.event_upper) ||
      (progress.baseline_complete && !progress.event_lower) ||
      (progress.work_barrier && !progress.baseline_complete) ||
      (progress.work_closed_through && !progress.work_barrier) ||
      (progress.event_upper &&
       (!progress.event_lower || !progress.work_barrier ||
        !progress.work_closed_through ||
        *progress.work_closed_through < *progress.work_barrier)) ||
      (progress.events_captured_through && !progress.event_upper) ||
      (progress.event_upper &&
       *progress.event_upper < *progress.event_lower) ||
      (progress.events_captured_through &&
       *progress.events_captured_through < *progress.event_lower) ||
      (progress.events_captured_through &&
       *progress.event_upper < *progress.events_captured_through)) {
    throw std::invalid_argument {
      "SALad metadata source partition progress is inconsistent"
    };
  }
}

constexpr void validate_metadata_source_progress(
  const std::span<const metadata_source_partition_progress> progress)
{
  for (const auto& partition : progress) {
    validate_metadata_source_partition_progress(partition);
  }
}

namespace metadata_source_cut_detail {

constexpr void validate_frontier_for_epoch(
  const metadata_source_frontier& frontier,
  const metadata_source_epoch& epoch)
{
  if (metadata_source_cut_schema_version != frontier.schema_version ||
      epoch.projection_schema != frontier.projection_schema ||
      !valid_metadata_source_component(
        frontier.token, maximum_metadata_source_identity_bytes) ||
      !valid_metadata_source_component(
        frontier.cut, maximum_metadata_source_identity_bytes) ||
      frontier.source_epoch != epoch.epoch ||
      frontier.partitions.size() != epoch.partitions.size()) {
    throw std::invalid_argument {
      "SALad metadata source frontier does not match its epoch"
    };
  }

  for (auto i = std::size_t {0}; i < frontier.partitions.size(); ++i) {
    const auto& partition = frontier.partitions[i];

    if (partition.partition != epoch.partitions[i] ||
        0 == partition.baseline_pages ||
        !valid_event_capture_counts(partition)) {
      throw std::invalid_argument {
        "SALad metadata source frontier has incomplete evidence"
      };
    }
  }
}

constexpr void validate_cut_shape(
  const metadata_source_cut_phase phase,
  const bool has_frontier,
  const std::string_view invalidation_reason)
{
  switch (phase) {
  default:
    throw std::invalid_argument {
      "SALad metadata source cut has an invalid phase"
    };
  case metadata_source_cut_phase::preparing:
  case metadata_source_cut_phase::capturing:
    if (has_frontier || !invalidation_reason.empty()) {
      throw std::invalid_argument {
        "SALad in-progress source cut retains a terminal result"
      };
    }
    break;
  case metadata_source_cut_phase::sealed:
    if (!has_frontier || !invalidation_reason.empty()) {
      throw std::invalid_argument {
        "SALad sealed source cut has no valid frontier"
      };
    }
    break;
  case metadata_source_cut_phase::invalidated:
    if (has_frontier || invalidation_reason.empty()) {
      throw std::invalid_argument {
        "SALad invalid source cut has no reason"
      };
    }
    break;
  case metadata_source_cut_phase::releasing:
  case metadata_source_cut_phase::retired:
    const auto has_invalid_history = !invalidation_reason.empty();

    if (has_frontier == has_invalid_history) {
      throw std::invalid_argument {
        "SALad releasing or retired source cut has inconsistent history"
      };
    }
    break;
  }
}

} // namespace metadata_source_cut_detail

namespace validated {

class source_frontier;

} // namespace validated

namespace metadata_source_cut_detail {

validated::source_frontier consume_source_frontier(
  const validated::source_epoch& epoch,
  metadata_source_frontier&& frontier);

} // namespace metadata_source_cut_detail

namespace validated {

// Keeps a frontier immutable and carries the validated epoch against which its
// complete partition evidence was checked:
class source_frontier final {
  struct proof final {
    source_epoch epoch;
    metadata_source_frontier frontier;
  };

  std::shared_ptr<const proof> value;

  friend validated::source_frontier
  metadata_source_cut_detail::consume_source_frontier(
    const validated::source_epoch&, metadata_source_frontier&&);

  source_frontier(
    const source_epoch& epoch,
    const metadata_source_frontier& frontier)
    : value(std::make_shared<const proof>(
        epoch, frontier))
  {}

  source_frontier(
    const source_epoch& epoch,
    metadata_source_frontier&& frontier)
    : value(std::make_shared<const proof>(
        epoch, std::move(frontier)))
  {}

 public:
  // Copy-only handle semantics preserve a non-NULL proof after an apparent
  // move:
  source_frontier(const source_frontier&) noexcept = default;
  source_frontier& operator=(const source_frontier&) noexcept = default;

  [[nodiscard]] static source_frontier from(
    const source_epoch& epoch,
    const metadata_source_frontier& frontier)
  {
    metadata_source_cut_detail::validate_frontier_for_epoch(
      frontier, *epoch);

    // As with source_epoch, the copy severs aliases into container storage.
    return source_frontier {epoch, frontier};
  }

  [[nodiscard]] const source_epoch& epoch() const& noexcept
  {
    return value->epoch;
  }

  const source_epoch& epoch() const&& = delete;

  [[nodiscard]] const metadata_source_frontier& operator*() const& noexcept
  {
    return value->frontier;
  }

  const metadata_source_frontier& operator*() const&& = delete;

  [[nodiscard]] const metadata_source_frontier *operator->() const& noexcept
  {
    return std::addressof(value->frontier);
  }

  const metadata_source_frontier *operator->() const&& = delete;

  bool operator==(const source_frontier& other) const
  {
    return value == other.value ||
           (value->epoch == other.value->epoch &&
            value->frontier == other.value->frontier);
  }
};

} // namespace validated

namespace metadata_source_cut_detail {

// Trusted capture code exclusively owns a completed frontier and can transfer
// its partition evidence after validating it against the immutable epoch:
inline validated::source_frontier consume_source_frontier(
  const validated::source_epoch& epoch,
  metadata_source_frontier&& frontier)
{
  validate_frontier_for_epoch(frontier, *epoch);

  return validated::source_frontier {epoch, std::move(frontier)};
}

} // namespace metadata_source_cut_detail

constexpr void validate_metadata_source_cut_state(
  const metadata_source_cut_state& state,
  const metadata_source_epoch& epoch)
{
  validate_metadata_source_epoch(epoch);

  if (metadata_source_cut_schema_version != state.schema_version ||
      !valid_metadata_source_component(
        state.cut, maximum_metadata_source_identity_bytes) ||
      state.source_epoch != epoch.epoch ||
      maximum_metadata_source_invalidation_bytes <
        state.invalidation_reason.size() ||
      std::string_view::npos !=
        std::string_view {state.invalidation_reason}.find('\0')) {
    throw std::invalid_argument {
      "SALad metadata source cut state is invalid"
    };
  }

  if (state.frontier) {
    metadata_source_cut_detail::validate_frontier_for_epoch(
      *state.frontier, epoch);

    if (state.frontier->cut != state.cut) {
      throw std::invalid_argument {
        "SALad metadata source cut and frontier identities differ"
      };
    }
  }

  metadata_source_cut_detail::validate_cut_shape(
    state.phase, state.frontier.has_value(), state.invalidation_reason);
}

constexpr bool metadata_source_membership_complete(
  const metadata_source_epoch& epoch,
  const std::span<const metadata_source_partition_progress> progress) noexcept
{
  if (progress.size() != epoch.partitions.size()) {
    return false;
  }

  for (auto i = std::size_t {0}; i < progress.size(); ++i) {
    if (progress[i].partition != epoch.partitions[i]) {
      return false;
    }
  }

  return true;
}

namespace metadata_source_cut_detail {

constexpr metadata_source_cut_status partition_status_for(
  const metadata_source_partition_progress& partition) noexcept
{
  if (!partition.retention_pinned || !partition.event_lower) {
    return metadata_source_cut_status::retention_missing;
  }

  if (!partition.baseline_complete) {
    return metadata_source_cut_status::baseline_incomplete;
  }

  if (!partition.work_barrier || !partition.work_closed_through ||
      *partition.work_closed_through < *partition.work_barrier) {
    return metadata_source_cut_status::work_pending;
  }

  if (!partition.event_upper || !partition.events_captured_through ||
      *partition.events_captured_through < *partition.event_upper) {
    return metadata_source_cut_status::events_pending;
  }

  return metadata_source_cut_status::ready;
}

} // namespace metadata_source_cut_detail

constexpr metadata_source_cut_status metadata_source_cut_status_for(
  const metadata_source_cut_state& state,
  const metadata_source_epoch& epoch,
  const metadata_source_authority& authority,
  const std::span<const metadata_source_partition_progress> progress)
{
  validate_metadata_source_cut_state(state, epoch);
  validate_metadata_source_authority(authority);
  validate_metadata_source_progress(progress);

  if (metadata_source_cut_phase::capturing != state.phase) {
    return metadata_source_cut_status::not_capturing;
  }

  if (metadata_source_topology_phase::stable != authority.phase) {
    return metadata_source_cut_status::topology_transition;
  }

  if (!metadata_source_authority_matches(epoch, authority)) {
    return metadata_source_cut_status::authority_mismatch;
  }

  if (!metadata_source_membership_complete(epoch, progress)) {
    return metadata_source_cut_status::incomplete_membership;
  }

  if (std::ranges::any_of(progress, [](const auto& partition) {
        return !partition.invalidation_reason.empty();
      })) {
    return metadata_source_cut_status::source_invalidated;
  }

  for (const auto& partition : progress) {
    const auto status = metadata_source_cut_detail::partition_status_for(partition);

    if (metadata_source_cut_status::ready != status) {
      return status;
    }
  }

  return metadata_source_cut_status::ready;
}

constexpr metadata_source_cut_state begin_metadata_source_capture(
  metadata_source_cut_state state,
  const metadata_source_epoch& epoch,
  const metadata_source_authority& authority,
  const std::span<const metadata_source_partition_progress> progress)
{
  validate_metadata_source_cut_state(state, epoch);
  validate_metadata_source_authority(authority);
  validate_metadata_source_progress(progress);

  if (!metadata_source_authority_matches(epoch, authority) ||
      !metadata_source_membership_complete(epoch, progress)) {
    throw std::logic_error {
      "SALad metadata source cut is not ready to capture"
    };
  }

  for (const auto& partition : progress) {
    if (!partition.retention_pinned || !partition.event_lower ||
        !partition.invalidation_reason.empty()) {
      throw std::logic_error {
        "SALad metadata source cut has not pinned every partition"
      };
    }
  }

  if (metadata_source_cut_phase::capturing == state.phase) {
    return state;
  }

  if (metadata_source_cut_phase::preparing != state.phase) {
    throw std::logic_error {
      "SALad metadata source cut cannot begin capture in this phase"
    };
  }

  state.phase = metadata_source_cut_phase::capturing;

  return state;
}

constexpr metadata_source_cut_state seal_metadata_source_cut(
  metadata_source_cut_state state,
  const metadata_source_epoch& epoch,
  const metadata_source_authority& authority,
  const std::span<const metadata_source_partition_progress> progress,
  std::string token)
{
  if (metadata_source_cut_phase::sealed == state.phase) {
    validate_metadata_source_cut_state(state, epoch);

    if (state.frontier->token != token) {
      throw std::invalid_argument {
        "SALad metadata source cut was sealed with another token"
      };
    }

    return state;
  }

  if (!valid_metadata_source_component(
        token, maximum_metadata_source_identity_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source frontier token is invalid"
    };
  }

  if (metadata_source_cut_status::ready !=
      metadata_source_cut_status_for(state, epoch, authority, progress)) {
    throw std::logic_error {
      "SALad metadata source cut is not ready to seal"
    };
  }

  metadata_source_frontier frontier {
    .projection_schema = epoch.projection_schema,
    .token = std::move(token),
    .cut = state.cut,
    .source_epoch = epoch.epoch,
    .partitions = {}
  };
  frontier.partitions.reserve(progress.size());

  for (const auto& partition : progress) {
    frontier.partitions.push_back({
      .partition = partition.partition,
      .event_lower = *partition.event_lower,
      .work_barrier = *partition.work_barrier,
      .event_upper = *partition.event_upper,
      .baseline_pages = partition.baseline_pages,
      .baseline_records = partition.baseline_records,
      .event_pages = partition.event_pages,
      .event_records = partition.event_records
    });
  }

  state.phase = metadata_source_cut_phase::sealed;
  state.frontier = std::move(frontier);

  return state;
}

constexpr metadata_source_cut_state invalidate_metadata_source_cut(
  metadata_source_cut_state state,
  const metadata_source_epoch& epoch,
  std::string reason)
{
  validate_metadata_source_cut_state(state, epoch);

  if (metadata_source_cut_phase::invalidated == state.phase ||
      metadata_source_cut_phase::retired == state.phase ||
      (metadata_source_cut_phase::releasing == state.phase &&
       !state.invalidation_reason.empty())) {
    return state;
  }

  if (!valid_metadata_source_component(
        reason, maximum_metadata_source_invalidation_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source cut invalidation reason is invalid"
    };
  }

  if (metadata_source_cut_phase::releasing != state.phase) {
    state.phase = metadata_source_cut_phase::invalidated;
  }

  state.frontier.reset();
  state.invalidation_reason = std::move(reason);

  return state;
}

constexpr metadata_source_cut_state begin_metadata_source_release(
  metadata_source_cut_state state,
  const metadata_source_epoch& epoch)
{
  validate_metadata_source_cut_state(state, epoch);

  if (metadata_source_cut_phase::releasing == state.phase ||
      metadata_source_cut_phase::retired == state.phase) {
    return state;
  }

  if (metadata_source_cut_phase::sealed != state.phase &&
      metadata_source_cut_phase::invalidated != state.phase) {
    throw std::logic_error {
      "SALad metadata source cut cannot release while in progress"
    };
  }

  state.phase = metadata_source_cut_phase::releasing;

  return state;
}

constexpr metadata_source_cut_state retire_metadata_source_cut(
  metadata_source_cut_state state,
  const metadata_source_epoch& epoch,
  const std::span<const metadata_source_partition_progress> progress)
{
  validate_metadata_source_cut_state(state, epoch);

  if (metadata_source_cut_phase::retired == state.phase) {
    return state;
  }

  validate_metadata_source_progress(progress);

  if (metadata_source_cut_phase::releasing != state.phase ||
      !metadata_source_membership_complete(epoch, progress) ||
      std::ranges::any_of(progress, [](const auto& partition) {
        return partition.retention_pinned;
      })) {
    throw std::logic_error {
      "SALad metadata source cut cannot retire before releasing every pin"
    };
  }

  state.phase = metadata_source_cut_phase::retired;

  return state;
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_SOURCE_CUT_H
