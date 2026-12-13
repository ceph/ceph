// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_source_cut.h"
#include "codec/zpp.h"
#include "render/metadata_source_cut.h"

#ifdef SALAD_HAVE_RAPIDCHECK
#include <rapidcheck.h>
#endif

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <format>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

static_assert(!std::default_initializable<operation::validated::source_epoch>);
static_assert(!std::constructible_from<
  operation::validated::source_epoch,
  std::shared_ptr<operation::metadata_source_epoch>>);
static_assert(!std::constructible_from<
  operation::validated::source_epoch,
  std::shared_ptr<const operation::metadata_source_epoch>>);
static_assert(!std::default_initializable<
  operation::validated::source_frontier>);
static_assert(!std::constructible_from<
  operation::validated::source_frontier,
  std::shared_ptr<operation::metadata_source_frontier>>);
static_assert(!std::constructible_from<
  operation::validated::source_frontier,
  std::shared_ptr<const operation::metadata_source_frontier>>);
static_assert(!std::same_as<operation::metadata_source_work_position,
                            operation::metadata_source_event_position>);
static_assert(std::totally_ordered<operation::metadata_source_work_position>);
static_assert(std::totally_ordered<operation::metadata_source_event_position>);
static_assert(datum::serializable<operation::metadata_source_revision> &&
              render::displayable<operation::metadata_source_revision>);
static_assert(datum::serializable<operation::metadata_source_work_position> &&
              render::displayable<operation::metadata_source_work_position>);
static_assert(datum::serializable<operation::metadata_source_event_position> &&
              render::displayable<operation::metadata_source_event_position>);
static_assert(datum::serializable<operation::metadata_source_pool> &&
              render::displayable<operation::metadata_source_pool>);
static_assert(datum::serializable<operation::metadata_source_epoch_partition> &&
              render::displayable<operation::metadata_source_epoch_partition>);
static_assert(datum::serializable<operation::metadata_source_epoch> &&
              render::displayable<operation::metadata_source_epoch>);
static_assert(render::displayable<
                operation::metadata_source_epoch_description_view>);
static_assert(!datum::serializable<
                operation::metadata_source_epoch_description_view>);
static_assert(render::displayable<operation::metadata_source_authority>);
static_assert(!datum::serializable<operation::metadata_source_authority>);
static_assert(datum::serializable<
                operation::metadata_source_partition_progress> &&
              render::displayable<
                operation::metadata_source_partition_progress>);
static_assert(datum::serializable<
                operation::metadata_source_partition_frontier> &&
              render::displayable<
                operation::metadata_source_partition_frontier>);
static_assert(datum::serializable<operation::metadata_source_frontier> &&
              render::displayable<operation::metadata_source_frontier>);
static_assert(datum::serializable<operation::metadata_source_cut_state> &&
              render::displayable<operation::metadata_source_cut_state>);
static_assert(render::displayable<operation::validated::source_epoch>);
static_assert(!datum::serializable<operation::validated::source_epoch>);
static_assert(render::displayable<operation::validated::source_frontier>);
static_assert(!datum::serializable<operation::validated::source_frontier>);

constexpr operation::metadata_source_work_position work_at(
  const std::uint64_t value) noexcept
{
  return {value};
}

constexpr operation::metadata_source_event_position event_at(
  const std::uint64_t value) noexcept
{
  return {value};
}

constexpr operation::metadata_source_revision source_revision(
  const std::uint64_t version,
  std::string tag)
{
  return {
    .version = version,
    .tag = std::move(tag)
  };
}

constexpr data::metadata_source_scope source_scope()
{
  return {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
}

constexpr operation::metadata_source_epoch source_epoch()
{
  return {
    .scope = source_scope(),
    .epoch = "bucket-epoch-7",
    .bucket = {
      .tenant = "tenant",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .bucket_marker = "bucket-marker",
    .bucket_instance_revision = source_revision(7, "bucket-version"),
    .placement_configuration_revision =
      source_revision(4, "zone-configuration-version"),
    .index_generation = 3,
    .index = {
      .kind = data::bucket_index_kind::normal,
      .shards = 2
    },
    .index_pool = {
      .id = 8,
      .name = "default.rgw.buckets.index"
    },
    .data_pools = {
      {
        .id = 11,
        .name = "default.rgw.buckets.data"
      },
      {
        .id = 12,
        .name = "default.rgw.glacier.data"
      }
    },
    .partitions = {
      {
        .ordinal = 0,
        .object = ".dir.bucket-instance.0"
      },
      {
        .ordinal = 1,
        .object = ".dir.bucket-instance.1"
      }
    }
  };
}

operation::validated::source_epoch validated_source_epoch()
{
  return operation::validated::source_epoch::from(source_epoch());
}

constexpr operation::metadata_source_authority source_authority(
  const operation::metadata_source_epoch& epoch)
{
  return {
    .scope = epoch.scope,
    .bucket_instance_revision = epoch.bucket_instance_revision,
    .placement_configuration_revision =
      epoch.placement_configuration_revision
  };
}

constexpr std::vector<operation::metadata_source_partition_progress>
source_progress(const operation::metadata_source_epoch& epoch)
{
  std::vector<operation::metadata_source_partition_progress> progress;
  progress.reserve(epoch.partitions.size());

  for (const auto& partition : epoch.partitions) {
    progress.push_back({
      .partition = partition,
      .event_lower = event_at(10),
      .work_barrier = work_at(20),
      .work_closed_through = work_at(20),
      .event_upper = event_at(30),
      .events_captured_through = event_at(30),
      .baseline_pages = 1,
      .event_pages = 1,
      .event_records = 20,
      .retention_pinned = true,
      .baseline_complete = true
    });
  }

  return progress;
}

constexpr operation::metadata_source_cut_state source_cut(
  const operation::metadata_source_cut_phase phase =
    operation::metadata_source_cut_phase::capturing)
{
  return {
    .cut = "cut-9",
    .source_epoch = "bucket-epoch-7",
    .phase = phase
  };
}

enum struct model_mutation : std::uint8_t {
  set_first,
  clear,
  set_second
};

constexpr void apply_model_mutation(
  std::optional<int>& value,
  const model_mutation mutation)
{
  switch (mutation) {
  case model_mutation::set_first:
    value = 1;
    break;
  case model_mutation::clear:
    value.reset();
    break;
  case model_mutation::set_second:
    value = 2;
    break;
  }
}

constexpr std::optional<int> model_state_after(
  const std::span<const model_mutation> mutations,
  const std::size_t count)
{
  auto state = std::optional<int> {};

  for (const auto mutation : mutations.first(count)) {
    apply_model_mutation(state, mutation);
  }

  return state;
}

constexpr bool journal_first_overlap_property(
  const std::span<const model_mutation> mutations)
{
  for (auto lower = std::size_t {0}; lower <= mutations.size(); ++lower) {
    for (auto scanned = lower; scanned <= mutations.size(); ++scanned) {
      for (auto upper = scanned; upper <= mutations.size(); ++upper) {
        auto projected = model_state_after(mutations, scanned);

        for (const auto mutation : mutations.subspan(
               lower, upper - lower)) {
          apply_model_mutation(projected, mutation);
        }

        if (projected != model_state_after(mutations, upper)) {
          return false;
        }
      }
    }
  }

  return true;
}

struct model_supersession final {
  std::uint64_t selected_version = 0;
};

constexpr bool asserted_join_closed(
  const std::uint64_t selected_version,
  const bool exact_head_readable,
  const std::span<const model_supersession> suffix) noexcept
{
  return exact_head_readable ||
         std::ranges::contains(
           suffix, selected_version, &model_supersession::selected_version);
}

static_assert(journal_first_overlap_property(
  std::array {
    model_mutation::set_first,
    model_mutation::clear,
    model_mutation::set_second
  }));

static_assert([] {
  const auto epoch = source_epoch();
  const auto authority = source_authority(epoch);
  auto progress = source_progress(epoch);
  const auto capturing = operation::begin_metadata_source_capture(
    source_cut(operation::metadata_source_cut_phase::preparing),
    epoch, authority, progress);
  const auto sealed = operation::seal_metadata_source_cut(
    capturing, epoch, authority, progress, "cut-9");
  const auto releasing = operation::begin_metadata_source_release(
    sealed, epoch);

  for (auto& partition : progress) {
    partition.retention_pinned = false;
  }

  const auto retired = operation::retire_metadata_source_cut(
    releasing, epoch, progress);
  const auto invalidated = operation::invalidate_metadata_source_cut(
    source_cut(), epoch, "source changed");

  return operation::metadata_source_cut_phase::retired == retired.phase &&
         operation::metadata_source_cut_phase::invalidated ==
           invalidated.phase;
}());

TEST_CASE("SALad source epoch names complete per-bucket topology",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();
  operation::validate_metadata_source_epoch(epoch);

  CHECK(epoch == datum::from_bytes<operation::metadata_source_epoch>(
                   datum::to_bytes(epoch)));

  auto unsharded = epoch;
  unsharded.index.shards = 1;
  unsharded.partitions.resize(1);
  unsharded.partitions[0].object = ".dir.bucket-instance";
  operation::validate_metadata_source_epoch(unsharded);

  CHECK_THROWS_AS(operation::validate_metadata_source_revision({}),
                  std::invalid_argument);
  CHECK_NOTHROW(operation::validate_metadata_source_revision({
    .version = 1
  }));
  CHECK_THROWS_AS(operation::validate_metadata_source_pool({}),
                  std::invalid_argument);
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch_partition({}),
                  std::invalid_argument);

  auto unsupported = epoch;
  ++unsupported.schema_version;
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(unsupported),
                  std::runtime_error);

  auto incomplete = epoch;
  incomplete.partitions.pop_back();
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(incomplete),
                  std::invalid_argument);

  auto duplicate_partition = epoch;
  duplicate_partition.partitions[1].object =
    duplicate_partition.partitions[0].object;
  CHECK_THROWS_AS(
    operation::validate_metadata_source_epoch(duplicate_partition),
    std::invalid_argument);

  auto skipped_partition = epoch;
  ++skipped_partition.partitions[1].ordinal;
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(skipped_partition),
                  std::invalid_argument);

  auto duplicate_pool = epoch;
  duplicate_pool.data_pools[1].id = duplicate_pool.data_pools[0].id;
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(duplicate_pool),
                  std::invalid_argument);

  auto namespaced_pool = epoch;
  namespaced_pool.data_pools[1] = namespaced_pool.data_pools[0];
  namespaced_pool.data_pools[1].ns = "archive";
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(namespaced_pool),
                  std::invalid_argument);

  auto repeated_pool = namespaced_pool;
  repeated_pool.data_pools[1].ns.clear();
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(repeated_pool),
                  std::invalid_argument);

  auto indexless = epoch;
  indexless.index.kind = data::bucket_index_kind::indexless;
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(indexless),
                  std::invalid_argument);

  auto invalid_identity = epoch;
  invalid_identity.bucket.name.push_back('\0');
  CHECK_THROWS_AS(operation::validate_metadata_source_epoch(invalid_identity),
                  std::invalid_argument);

  auto authority = source_authority(epoch);
  authority.phase = static_cast<operation::metadata_source_topology_phase>(99);
  CHECK_THROWS_AS(
    operation::validate_metadata_source_authority(authority),
    std::invalid_argument);

  authority = source_authority(epoch);
  authority.scope.zone_id = "another-zone";
  CHECK_FALSE(operation::metadata_source_authority_matches(epoch, authority));
}

TEST_CASE("SALad source cut values have canonical displays",
          "[rgw][salad][source-cut][display]")
{
  const auto epoch = source_epoch();
  const auto description = operation::metadata_source_epoch_description_view {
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
  };

  const auto standard = std::format("{}", epoch);
  const auto displayed_description = fmt::format("{}", description);

  CHECK(standard == fmt::format("{}", epoch));
  CHECK(std::string::npos != standard.find("metadata_source_epoch{"));
  CHECK(std::string::npos != standard.find("bucket-epoch-7"));
  CHECK(std::string::npos != displayed_description.find(
          "metadata_source_epoch_description_view{"));
  CHECK(standard == fmt::format("{}", validated_source_epoch()));
  CHECK("stable" == fmt::format(
          "{}", operation::metadata_source_topology_phase::stable));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_source_cut_phase>(255)));

  const auto sealed = operation::seal_metadata_source_cut(
    source_cut(), epoch, source_authority(epoch), source_progress(epoch),
    "capture-1");
  REQUIRE(sealed.frontier);

  const auto admitted_epoch = validated_source_epoch();
  const auto frontier = operation::validated::source_frontier::from(
    admitted_epoch, *sealed.frontier);

  CHECK(fmt::format("{}", *sealed.frontier) == fmt::format("{}", frontier));
}

TEST_CASE("SALad source proof handles remain valid after apparent moves",
          "[rgw][salad][source-cut]")
{
  auto epoch = validated_source_epoch();
  auto moved_epoch = std::move(epoch);

  CHECK(epoch == moved_epoch);
  CHECK(source_epoch() == *epoch);

  const auto raw_epoch = source_epoch();
  auto sealed = operation::seal_metadata_source_cut(
    source_cut(), raw_epoch, source_authority(raw_epoch),
    source_progress(raw_epoch), "capture-1");
  auto frontier = operation::validated::source_frontier::from(
    moved_epoch, *sealed.frontier);
  auto moved_frontier = std::move(frontier);

  CHECK(frontier == moved_frontier);
  CHECK(frontier.epoch() == moved_epoch);
  CHECK("capture-1" == frontier->token);
}

TEST_CASE("SALad source proofs sever mutable aliases at admission",
          "[rgw][salad][source-cut][validation]")
{
  auto raw_epoch = source_epoch();
  const auto epoch = operation::validated::source_epoch::from(raw_epoch);
  raw_epoch.partitions.front().object = "altered-partition";

  CHECK(".dir.bucket-instance.0" == epoch->partitions.front().object);

  auto sealed = operation::seal_metadata_source_cut(
    source_cut(), *epoch, source_authority(*epoch), source_progress(*epoch),
    "capture-1");
  auto raw_frontier = *sealed.frontier;
  const auto frontier = operation::validated::source_frontier::from(
    epoch, raw_frontier);
  raw_frontier.token = "altered-token";
  raw_frontier.partitions.front().partition.object = "altered-partition";

  CHECK("capture-1" == frontier->token);
  CHECK(".dir.bucket-instance.0" ==
        frontier->partitions.front().partition.object);
}

TEST_CASE("SALad source frontier requires every closure term",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();
  auto authority = source_authority(epoch);
  auto progress = source_progress(epoch);
  const auto cut = source_cut();

  const auto status = [&](const auto& current_progress) {
    return operation::metadata_source_cut_status_for(
      cut, epoch, authority, current_progress);
  };

  CHECK(operation::metadata_source_cut_status::ready == status(progress));
  CHECK(operation::metadata_source_cut_status::not_capturing ==
        operation::metadata_source_cut_status_for(
          source_cut(operation::metadata_source_cut_phase::preparing),
          epoch,
          authority,
          progress));

  authority.phase = operation::metadata_source_topology_phase::resharding;
  CHECK(operation::metadata_source_cut_status::topology_transition ==
        status(progress));
  authority = source_authority(epoch);

  ++authority.bucket_instance_revision.version;
  CHECK(operation::metadata_source_cut_status::authority_mismatch ==
        status(progress));
  authority = source_authority(epoch);

  auto incomplete = progress;
  incomplete.pop_back();
  CHECK(operation::metadata_source_cut_status::incomplete_membership ==
        status(incomplete));

  incomplete = progress;
  std::ranges::swap(incomplete[0], incomplete[1]);
  CHECK(operation::metadata_source_cut_status::incomplete_membership ==
        status(incomplete));

  auto scanning = progress;
  scanning[0].baseline_cursor = "next-index-row";
  scanning[0].baseline_complete = false;
  scanning[0].work_barrier.reset();
  scanning[0].work_closed_through.reset();
  scanning[0].event_upper.reset();
  scanning[0].events_captured_through.reset();
  scanning[0].event_pages = 0;
  scanning[0].event_records = 0;

  auto blocked = scanning;
  blocked[0].event_lower.reset();
  CHECK(operation::metadata_source_cut_status::retention_missing ==
        status(blocked));

  blocked = scanning;
  CHECK(operation::metadata_source_cut_status::baseline_incomplete ==
        status(blocked));

  blocked = progress;
  blocked[0].work_closed_through = work_at(19);
  blocked[0].event_upper.reset();
  blocked[0].events_captured_through.reset();
  blocked[0].event_pages = 0;
  blocked[0].event_records = 0;
  CHECK(operation::metadata_source_cut_status::work_pending ==
        status(blocked));

  blocked = progress;
  blocked[0].events_captured_through = event_at(29);
  blocked[0].event_records = 19;
  CHECK(operation::metadata_source_cut_status::events_pending ==
        status(blocked));

  blocked = scanning;
  blocked[1].invalidation_reason = "uncanonical administrative write";
  CHECK(operation::metadata_source_cut_status::source_invalidated ==
        status(blocked));

  blocked = progress;
  blocked[0].invalidation_reason = "uncanonical administrative write";
  CHECK(operation::metadata_source_cut_status::source_invalidated ==
        status(blocked));
}

TEST_CASE("SALad source cut transitions are replay safe and fail closed",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();
  const auto authority = source_authority(epoch);
  const auto progress = source_progress(epoch);
  const auto prepared = source_cut(
    operation::metadata_source_cut_phase::preparing);

  const auto capturing = operation::begin_metadata_source_capture(
    prepared, epoch, authority, progress);
  CHECK(operation::metadata_source_cut_phase::capturing == capturing.phase);
  CHECK(capturing == operation::begin_metadata_source_capture(
                       capturing, epoch, authority, progress));

  auto unpinned = progress;
  unpinned[0].retention_pinned = false;
  CHECK_THROWS_AS(operation::begin_metadata_source_capture(
                    prepared, epoch, authority, unpinned),
                  std::logic_error);

  const auto sealed = operation::seal_metadata_source_cut(
    capturing, epoch, authority, progress, "frontier-1");
  REQUIRE(sealed.frontier);
  CHECK(operation::metadata_source_cut_phase::sealed == sealed.phase);
  CHECK(epoch.partitions.size() == sealed.frontier->partitions.size());
  CHECK(progress.front().event_lower ==
        sealed.frontier->partitions.front().event_lower);
  CHECK(sealed == datum::from_bytes<operation::metadata_source_cut_state>(
                    datum::to_bytes(sealed)));

  auto inconsistent_frontier = sealed;
  --inconsistent_frontier.frontier->partitions.front().event_records;
  CHECK_THROWS_AS(operation::validate_metadata_source_cut_state(
                    inconsistent_frontier, epoch),
                  std::invalid_argument);

  CHECK(sealed == operation::seal_metadata_source_cut(
                    sealed, epoch, authority, progress, "frontier-1"));
  CHECK_THROWS_AS(operation::seal_metadata_source_cut(
                    sealed, epoch, authority, progress, "frontier-2"),
                  std::invalid_argument);
  CHECK_THROWS_AS(operation::seal_metadata_source_cut(
                    capturing, epoch, authority, progress, {}),
                  std::invalid_argument);

  auto pending = progress;
  pending[0].events_captured_through = event_at(29);
  CHECK_THROWS_AS(operation::seal_metadata_source_cut(
                    capturing, epoch, authority, pending, "frontier-2"),
                  std::logic_error);
  CHECK_THROWS_AS(operation::begin_metadata_source_capture(
                    sealed, epoch, authority, progress),
                  std::logic_error);

  const auto releasing = operation::begin_metadata_source_release(
    sealed, epoch);
  CHECK(operation::metadata_source_cut_phase::releasing == releasing.phase);
  CHECK(releasing == operation::begin_metadata_source_release(
                       releasing, epoch));
  CHECK_THROWS_AS(operation::retire_metadata_source_cut(
                    releasing, epoch, progress),
                  std::logic_error);

  const auto invalid_releasing = operation::invalidate_metadata_source_cut(
    releasing, epoch, "late authority mismatch");
  CHECK(operation::metadata_source_cut_phase::releasing ==
        invalid_releasing.phase);
  CHECK_FALSE(invalid_releasing.frontier);
  CHECK("late authority mismatch" == invalid_releasing.invalidation_reason);

  auto released = progress;
  for (auto& partition : released) {
    partition.retention_pinned = false;
  }

  const auto retired = operation::retire_metadata_source_cut(
    releasing, epoch, released);
  CHECK(operation::metadata_source_cut_phase::retired == retired.phase);
  CHECK(retired == operation::retire_metadata_source_cut(
                     retired, epoch, released));
  CHECK_THROWS_AS(operation::begin_metadata_source_release(prepared, epoch),
                  std::logic_error);

  const auto invalid = operation::invalidate_metadata_source_cut(
    capturing, epoch, "asserted head was reclaimed");
  CHECK(operation::metadata_source_cut_phase::invalidated == invalid.phase);
  CHECK_FALSE(invalid.frontier);
  CHECK(invalid == operation::invalidate_metadata_source_cut(
                     invalid, epoch, "later reason"));
  CHECK_THROWS_AS(operation::invalidate_metadata_source_cut(
                    capturing, epoch, {}),
                  std::invalid_argument);
  const auto releasing_invalid = operation::begin_metadata_source_release(
    invalid, epoch);
  CHECK(operation::metadata_source_cut_phase::retired ==
        operation::retire_metadata_source_cut(
          releasing_invalid, epoch, released).phase);
}

TEST_CASE("SALad source capture cannot begin during topology change",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();
  auto authority = source_authority(epoch);
  const auto progress = source_progress(epoch);
  const auto prepared = source_cut(
    operation::metadata_source_cut_phase::preparing);

  authority.phase = operation::metadata_source_topology_phase::resharding;
  CHECK_THROWS_AS(operation::begin_metadata_source_capture(
                    prepared, epoch, authority, progress),
                  std::logic_error);

  const auto capturing = source_cut();
  CHECK_THROWS_AS(operation::begin_metadata_source_capture(
                    capturing, epoch, authority, progress),
                  std::logic_error);

  authority = source_authority(epoch);
  ++authority.placement_configuration_revision.version;
  CHECK_THROWS_AS(operation::begin_metadata_source_capture(
                    prepared, epoch, authority, progress),
                  std::logic_error);
}

TEST_CASE("SALad source cut rejects contradictory durable state",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();

  auto state = source_cut(operation::metadata_source_cut_phase::sealed);
  CHECK_THROWS_AS(operation::validate_metadata_source_cut_state(state, epoch),
                  std::invalid_argument);

  state = source_cut(operation::metadata_source_cut_phase::releasing);
  CHECK_THROWS_AS(operation::validate_metadata_source_cut_state(state, epoch),
                  std::invalid_argument);

  state = source_cut();
  state.phase = static_cast<operation::metadata_source_cut_phase>(99);
  CHECK_THROWS_AS(operation::validate_metadata_source_cut_state(state, epoch),
                  std::invalid_argument);

  state = source_cut();
  state.source_epoch = "another-epoch";
  CHECK_THROWS_AS(operation::validate_metadata_source_cut_state(state, epoch),
                  std::invalid_argument);
}

TEST_CASE("SALad source progress rejects impossible ordering",
          "[rgw][salad][source-cut]")
{
  const auto epoch = source_epoch();
  auto progress = source_progress(epoch).front();

  progress.event_upper = event_at(9);
  progress.events_captured_through = event_at(9);
  CHECK_THROWS_AS(
    operation::validate_metadata_source_partition_progress(progress),
    std::invalid_argument);

  progress = source_progress(epoch).front();
  progress.work_closed_through = work_at(19);
  CHECK_THROWS_AS(
    operation::validate_metadata_source_partition_progress(progress),
    std::invalid_argument);

  progress = source_progress(epoch).front();
  progress.events_captured_through = event_at(9);
  CHECK_THROWS_AS(
    operation::validate_metadata_source_partition_progress(progress),
    std::invalid_argument);

  progress = source_progress(epoch).front();
  --progress.event_records;
  CHECK_THROWS_AS(
    operation::validate_metadata_source_partition_progress(progress),
    std::invalid_argument);

  progress = source_progress(epoch).front();
  progress.event_pages = 21;
  CHECK_THROWS_AS(
    operation::validate_metadata_source_partition_progress(progress),
    std::invalid_argument);
}

TEST_CASE("SALad journal-first overlap converges to its frontier",
          "[rgw][salad][source-cut]")
{
  constexpr std::array mutations {
    model_mutation::set_first,
    model_mutation::clear,
    model_mutation::set_second,
    model_mutation::set_first
  };

  CHECK(journal_first_overlap_property(mutations));
}

TEST_CASE("SALad asserted joins close only on exact evidence",
          "[rgw][salad][source-cut]")
{
  constexpr std::array suffix {
    model_supersession {.selected_version = 8},
    model_supersession {.selected_version = 12}
  };

  CHECK(asserted_join_closed(7, true, {}));
  CHECK(asserted_join_closed(8, false, suffix));
  CHECK_FALSE(asserted_join_closed(7, false, suffix));
}

#ifdef SALAD_HAVE_RAPIDCHECK
TEST_CASE("SALad journal-first overlap holds for generated histories",
          "[rgw][salad][source-cut][property]")
{
  CHECK(rc::check("journal-first live scans converge through their suffix",
                  [](const std::vector<std::uint8_t>& generated) {
    std::vector<model_mutation> mutations;
    const auto count = std::min(generated.size(), std::size_t {32});
    mutations.reserve(count);

    std::ranges::transform(
      generated | std::views::take(count),
      std::back_inserter(mutations),
      [](const auto value) {
        return static_cast<model_mutation>(value % 3);
      });

    RC_ASSERT(journal_first_overlap_property(mutations));
  }));
}
#endif
