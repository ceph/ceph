// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/catalog_source_revision.h"
#include "operation/metadata_capture_service.h"
#include "render/metadata_capture.h"
#include "render/metadata_source_storage.h"

#include <cstddef>
#include <cstdint>
#include <format>
#include <iterator>
#include <map>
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

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

static_assert(std::same_as<
  decltype(std::declval<const operation::metadata_capture_progress&>().frontier()),
  std::optional<const operation::metadata_source_frontier&>>);
static_assert(std::same_as<
  decltype(std::declval<const operation::metadata_capture_progress&>().epoch()),
  std::optional<const operation::metadata_source_epoch&>>);

static_assert(datum::serializable<operation::metadata_capture_name> &&
              render::displayable<operation::metadata_capture_name>);
static_assert(datum::serializable<operation::metadata_capture_manifest> &&
              render::displayable<operation::metadata_capture_manifest>);
static_assert(datum::serializable<
                operation::metadata_capture_baseline_page> &&
              render::displayable<operation::metadata_capture_baseline_page>);
static_assert(datum::serializable<
                operation::metadata_capture_event_record> &&
              render::displayable<operation::metadata_capture_event_record>);
static_assert(datum::serializable<operation::metadata_capture_event_page> &&
              render::displayable<operation::metadata_capture_event_page>);
static_assert(render::displayable<operation::metadata_capture_working>);
static_assert(!datum::serializable<operation::metadata_capture_working>);
static_assert(render::displayable<operation::metadata_capture_ready>);
static_assert(!datum::serializable<operation::metadata_capture_ready>);
static_assert(render::displayable<operation::metadata_capture_ineligible>);
static_assert(!datum::serializable<operation::metadata_capture_ineligible>);
static_assert(render::displayable<operation::metadata_capture_invalidated>);
static_assert(!datum::serializable<operation::metadata_capture_invalidated>);
static_assert(render::displayable<operation::metadata_capture_releasing>);
static_assert(!datum::serializable<operation::metadata_capture_releasing>);
static_assert(render::displayable<operation::metadata_capture_retired>);
static_assert(!datum::serializable<operation::metadata_capture_retired>);
static_assert(render::displayable<operation::metadata_capture_progress>);
static_assert(!datum::serializable<operation::metadata_capture_progress>);
static_assert(render::displayable<operation::metadata_capture_failure>);
static_assert(!datum::serializable<operation::metadata_capture_failure>);
static_assert(render::displayable<operation::metadata_capture_authority_lost>);
static_assert(!datum::serializable<
                operation::metadata_capture_authority_lost>);
static_assert(render::displayable<
                operation::metadata_capture_partition_advance>);
static_assert(!datum::serializable<
                operation::metadata_capture_partition_advance>);
static_assert(render::displayable<operation::metadata_source_rows>);
static_assert(!datum::serializable<operation::metadata_source_rows>);
static_assert(render::displayable<operation::metadata_source_scan>);
static_assert(!datum::serializable<operation::metadata_source_scan>);

constexpr operation::metadata_source_revision capture_revision(
  const std::uint64_t version,
  std::string tag)
{
  return {
    .version = version,
    .tag = std::move(tag)
  };
}

constexpr data::bucket_identity capture_bucket()
{
  return {
    .tenant = "tenant",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

constexpr data::metadata_source_scope capture_scope()
{
  return {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
}

constexpr operation::metadata_source_epoch capture_epoch()
{
  return {
    .scope = capture_scope(),
    .epoch = "bucket-epoch-7",
    .bucket = capture_bucket(),
    .bucket_marker = "bucket-marker",
    .bucket_instance_revision = capture_revision(7, "bucket-version"),
    .placement_configuration_revision =
      capture_revision(4, "zone-configuration-version"),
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

constexpr operation::metadata_capture_name capture_name()
{
  return {
    .scope = capture_scope(),
    .bucket = capture_bucket(),
    .name = "convergence-17"
  };
}

operation::metadata_source_object_change removed_change(
  const std::uint32_t partition,
  const std::uint64_t page)
{
  const auto name = "object-" + std::to_string(partition) + "-" +
                    std::to_string(page);

  return {
    .object = {
      .bucket = capture_bucket(),
      .name = name
    },
    .exact = {
      operation::metadata_source_listing_removed {
        .version = {
          .object = {
            .bucket = capture_bucket(),
            .name = name,
            .instance = "version-" + std::to_string(page)
          },
          .epoch = 1 + page
        }
      }
    }
  };
}

operation::metadata_source_event capture_event(
  const std::uint32_t partition,
  const std::uint64_t position)
{
  return {
    .token = "event-" + std::to_string(partition) + "-" +
             std::to_string(position),
    .changes = {removed_change(partition, position)}
  };
}

TEST_CASE("SALad capture values have canonical displays",
          "[rgw][salad][capture][display]")
{
  const auto capture = capture_name();
  const auto standard = std::format("{}", capture);

  CHECK(standard == fmt::format("{}", capture));
  CHECK(std::string::npos != standard.find("metadata_capture_name{"));
  CHECK(std::string::npos != standard.find("convergence-17"));

  const auto page = operation::metadata_capture_baseline_page {
    .partition = {
      .object = ".dir.bucket-instance"
    },
    .changes = {removed_change(0, 0)},
    .complete = true
  };
  const auto displayed_page = fmt::format("{}", page);

  CHECK(std::string::npos != displayed_page.find(
          "metadata_capture_baseline_page{"));
  CHECK(std::string::npos != displayed_page.find(
          "metadata_source_listing_removed{"));

  const auto progress = operation::metadata_capture_progress {
    .state = operation::metadata_capture_working {}
  };

  CHECK(std::string::npos != fmt::format("{}", progress).find(
          "metadata_capture_working{}"));
  CHECK("source_unavailable" == fmt::format(
          "{}", operation::metadata_capture_failure_kind::source_unavailable));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_capture_failure_kind>(255)));

  const auto manifest = operation::metadata_capture_manifest {
    .name = capture,
    .source_epoch = "epoch-17",
    .phase = operation::metadata_source_cut_phase::capturing,
    .operation_revision = 4,
    .next_partition = 2
  };
  const auto displayed_manifest = fmt::format("{}", manifest);

  CHECK(std::string::npos != displayed_manifest.find(
          "metadata_capture_manifest{"));
  CHECK(std::string::npos != displayed_manifest.find("phase=capturing"));

  const auto advance = operation::metadata_capture_partition_advance {
    .progress = {.partition = {.object = ".dir.bucket-instance"}}
  };
  const auto displayed_advance = fmt::format("{}", advance);

  CHECK(std::string::npos != displayed_advance.find(
          "metadata_capture_partition_advance{"));
  CHECK(std::string::npos != displayed_advance.find("materialization=none"));
}

TEST_CASE("SALad source storage views display counts without payloads",
          "[rgw][salad][capture][display]")
{
  const auto rows = operation::metadata_source_rows {
    .object_version = 17,
    .values = {
      {"epoch", {1, 2}},
      {"frontier", {3}}
    }
  };
  const auto displayed_rows = std::format("{}", rows);

  CHECK(displayed_rows == fmt::format("{}", rows));
  CHECK(std::string::npos != displayed_rows.find(
          "metadata_source_rows{object_version=17, value_count=2}"));
  CHECK(std::string::npos == displayed_rows.find("epoch"));

  const auto scan = operation::metadata_source_scan {
    .object_version = 18,
    .values = {{"partition", {4, 5, 6}}},
    .truncated = true
  };
  const auto displayed_scan = fmt::format("{}", scan);

  CHECK(std::string::npos != displayed_scan.find(
          "metadata_source_scan{object_version=18, value_count=1"));
  CHECK(std::string::npos != displayed_scan.find("truncated=true"));
  CHECK(std::string::npos == displayed_scan.find("partition"));
}

struct memory_capture_storage final {
  std::optional<std::uint64_t> object_version;
  std::map<std::string, datum::binary_buffer> rows;
  std::size_t conflicts = 0;
  std::size_t lost_commit_responses = 0;
  std::size_t commit_attempts = 0;
  mutable std::size_t epoch_row_reads = 0;
  mutable std::size_t frontier_row_reads = 0;
  bool unavailable_on_read = false;

  operation::metadata_source_rows read_metadata_source_rows(
    const std::set<std::string>& keys) const
  {
    const auto epoch_key = key::metadata_capture_epoch_key(
      capture_name().name);

    if (keys.contains(std::string {datum::key::key_view(epoch_key)})) {
      ++epoch_row_reads;
    }

    const auto frontier_key = key::metadata_capture_frontier_key(
      capture_name().name);
    if (keys.contains(std::string {datum::key::key_view(frontier_key)})) {
      ++frontier_row_reads;
    }

    if (unavailable_on_read) {
      throw std::system_error {
        std::make_error_code(std::errc::io_error),
        "stored capture state is unavailable"
      };
    }

    operation::metadata_source_rows result {
      .object_version = object_version
    };

    for (const auto& storage_key : keys) {
      if (const auto i = rows.find(storage_key); std::end(rows) != i) {
        result.values.emplace(*i);
      }
    }

    return result;
  }

  operation::metadata_source_scan scan_metadata_source_rows(
    const std::string_view prefix,
    const std::string_view after,
    const std::size_t maximum) const
  {
    operation::metadata_source_scan result {
      .object_version = object_version
    };
    auto i = rows.upper_bound(std::string {after});

    for (; std::end(rows) != i && i->first.starts_with(prefix) &&
           result.values.size() < maximum; ++i) {
      result.values.emplace(*i);
    }

    result.truncated = std::end(rows) != i && i->first.starts_with(prefix);

    return result;
  }

  bool commit(const operation::metadata_journal_commit& commit)
  {
    ++commit_attempts;

    if (0 != conflicts) {
      --conflicts;

      return false;
    }

    if (commit.expected_object_version != object_version) {
      return false;
    }

    for (const auto& row : commit.writes) {
      rows.insert_or_assign(row.key, row.value);
    }

    for (const auto& removal : commit.removals) {
      rows.erase(removal);
    }

    object_version = 1 + object_version.value_or(0);
    if (0 != lost_commit_responses) {
      --lost_commit_responses;

      return false;
    }

    return true;
  }
};

struct memory_capture_backend final {
  operation::metadata_source_epoch epoch = capture_epoch();
  operation::metadata_source_authority authority {
    .scope = epoch.scope,
    .bucket_instance_revision = epoch.bucket_instance_revision,
    .placement_configuration_revision =
      epoch.placement_configuration_revision
  };
  std::optional<operation::metadata_capture_failure> failure;
  std::optional<std::string> authority_lost;
  std::vector<bool> pins = std::vector<bool>(epoch.partitions.size(), false);
  std::size_t open_calls = 0;
  std::size_t authority_calls = 0;
  std::size_t advance_calls = 0;
  std::size_t release_calls = 0;
  std::size_t baseline_page_calls = 0;
  std::size_t event_page_calls = 0;
  bool materialize_pages = false;

  operation::metadata_capture_epoch_result open_epoch(
    const data::bucket_identity& bucket,
    const std::stop_token cancellation)
  {
    ++open_calls;

    if (const auto cancelled = cancelled_result(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    if (bucket != epoch.bucket) {
      return std::unexpected(operation::metadata_capture_failure {
        .kind = operation::metadata_capture_failure_kind::unsupported_source,
        .reason = "the in-memory backend does not own this bucket"
      });
    }

    auto opened = epoch;

    return operation::validated::source_epoch::from(opened);
  }

  operation::metadata_capture_authority_result observe_authority(
    const operation::metadata_source_epoch&,
    const std::stop_token cancellation)
  {
    ++authority_calls;

    if (const auto cancelled = cancelled_result(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    if (authority_lost) {
      return operation::metadata_capture_authority_lost {
        .reason = *authority_lost
      };
    }

    return authority;
  }

  operation::metadata_capture_partition_result advance_partition(
    const operation::metadata_capture_name&,
    const operation::metadata_source_epoch&,
    const operation::metadata_source_partition_progress& current,
    const std::stop_token cancellation)
  {
    ++advance_calls;

    if (const auto cancelled = cancelled_result(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    auto progress = current;
    const auto ordinal = progress.partition.ordinal;

    if (!progress.retention_pinned) {
      pins.at(ordinal) = true;
      progress.retention_pinned = true;
      progress.event_lower = operation::metadata_source_event_position {
        .value = 10 + ordinal
      };

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress)
      };
    }

    if (!progress.baseline_complete) {
      ++baseline_page_calls;

      operation::metadata_capture_baseline_page page {
        .partition = progress.partition,
        .number = progress.baseline_pages,
        .cursor = progress.baseline_cursor,
        .complete = !materialize_pages || 1 == progress.baseline_pages
      };

      if (materialize_pages) {
        page.changes.push_back(removed_change(ordinal, page.number));
      }

      if (!page.complete) {
        page.next_cursor = "next-page";
      }

      progress.baseline_cursor = page.next_cursor;
      progress.baseline_records += page.changes.size();
      progress.baseline_pages = 1 + progress.baseline_pages;
      progress.baseline_complete = page.complete;

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress),
        .materialization = std::move(page)
      };
    }

    if (!progress.work_barrier) {
      progress.work_barrier = operation::metadata_source_work_position {
        .value = 20 + ordinal
      };

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress)
      };
    }

    if (!progress.work_closed_through) {
      progress.work_closed_through = progress.work_barrier;

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress)
      };
    }

    if (!progress.event_upper) {
      progress.event_upper = operation::metadata_source_event_position {
        .value = progress.event_lower->value +
                 (materialize_pages ? 2 : 0)
      };

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress)
      };
    }

    if (!materialize_pages) {
      progress.events_captured_through = progress.event_upper;

      return operation::metadata_capture_partition_advance {
        .progress = std::move(progress)
      };
    }

    ++event_page_calls;
    const auto after = progress.events_captured_through.value_or(
      *progress.event_lower);
    const auto position = operation::metadata_source_event_position {
      .value = 1 + after.value
    };
    operation::metadata_capture_event_page page {
      .partition = progress.partition,
      .number = progress.event_pages,
      .after = after,
      .through = position,
      .events = {
        {
          .position = position,
          .event = capture_event(ordinal, position.value)
        }
      },
      .complete = position == *progress.event_upper
    };
    progress.events_captured_through = position;
    progress.event_pages = 1 + progress.event_pages;
    progress.event_records = 1 + progress.event_records;

    return operation::metadata_capture_partition_advance {
      .progress = std::move(progress),
      .materialization = std::move(page)
    };
  }

  operation::metadata_capture_partition_release_result release_partition(
    const operation::metadata_capture_name&,
    const operation::metadata_source_epoch&,
    const operation::metadata_source_partition_progress& current,
    const std::stop_token cancellation)
  {
    ++release_calls;

    if (const auto cancelled = cancelled_result(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    auto progress = current;
    pins.at(progress.partition.ordinal) = false;
    progress.retention_pinned = false;

    return progress;
  }

 private:
  static std::optional<operation::metadata_capture_failure> cancelled_result(
    const std::stop_token cancellation)
  {
    if (!cancellation.stop_requested()) {
      return std::nullopt;
    }

    return operation::metadata_capture_failure {
      .kind = operation::metadata_capture_failure_kind::cancelled,
      .reason = "native metadata work was cancelled"
    };
  }
};

static_assert(operation::metadata_capture_storage<memory_capture_storage>);
static_assert(operation::metadata_capture_backend<memory_capture_backend>);
static_assert(operation::metadata_capture_service<
  operation::basic_metadata_capture_service<memory_capture_storage,
                                            memory_capture_backend>>);

operation::metadata_capture_result finish_capture(
  auto& captures,
  const operation::metadata_capture_name& capture)
{
  for (auto attempts = std::size_t {0}; attempts < 64; ++attempts) {
    auto result = captures.advance(capture);

    if (!result || !result->working()) {
      return result;
    }
  }

  throw std::runtime_error {"test capture did not terminate"};
}

operation::metadata_capture_result finish_release(
  auto& captures,
  const operation::metadata_capture_name& capture)
{
  for (auto attempts = std::size_t {0}; attempts < 64; ++attempts) {
    auto result = captures.release(capture);

    if (!result || result->retired()) {
      return result;
    }
  }

  throw std::runtime_error {"test capture release did not terminate"};
}

TEST_CASE("SALad admitted event positions retain sequence bounds without canonicalizing contents",
          "[rgw][salad][capture]")
{
  std::vector<operation::metadata_capture_event_record> events {
    {.position = {.value = 1}}, {.position = {.value = 2}}
  };
  CHECK_NOTHROW(operation::validate_metadata_capture_event_positions(events, {}, {.value = 2}));
  CHECK_THROWS(operation::validate_metadata_capture_event_sequence(events, {}, {.value = 2}));
  events.back().position.value = 3;
  CHECK_THROWS(operation::validate_metadata_capture_event_positions(events, {}, {.value = 3}));
  events.back().position.value = 1;
  CHECK_THROWS(operation::validate_metadata_capture_event_positions(events, {}, {.value = 1}));
  events.clear();
  CHECK_NOTHROW(operation::validate_metadata_capture_event_positions(events, {}, {}));
  CHECK_THROWS(operation::validate_metadata_capture_event_positions(events, {}, {.value = 1}));
}

TEST_CASE("SALad metadata capture advances bounded native work and reopens",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  storage.lost_commit_responses = 1;
  const auto created = captures.advance(capture);

  REQUIRE(created);
  CHECK(created->working());
  CHECK(0 == backend.advance_calls);
  CHECK(1 == backend.open_calls);

  const auto first_partition = captures.advance(capture);

  REQUIRE(first_partition);
  CHECK(first_partition->working());
  CHECK(1 == backend.advance_calls);
  CHECK(backend.pins[0]);
  CHECK_FALSE(backend.pins[1]);

  operation::basic_metadata_capture_service reopened {storage, backend};
  const auto completed = finish_capture(reopened, capture);

  REQUIRE(completed);
  REQUIRE(completed->ready());
  const auto epoch = completed->epoch();
  const auto frontier = completed->frontier();

  REQUIRE(epoch);
  REQUIRE(frontier);
  const auto& owned = std::get<operation::metadata_capture_ready>(completed->state);
  CHECK(&*epoch == &*owned.epoch());
  CHECK(&*frontier == &*owned.frontier);
  CHECK(backend.epoch == *epoch);
  CHECK(capture.name == frontier->token);
  CHECK(capture.name == frontier->cut);
  CHECK(backend.epoch.epoch == frontier->source_epoch);
  CHECK(backend.epoch.partitions.size() == frontier->partitions.size());

  const auto commits = storage.commit_attempts;
  const auto native_calls = backend.advance_calls;
  const auto frontier_reads = storage.frontier_row_reads;
  const auto repeated = reopened.advance(capture);

  REQUIRE(repeated);
  CHECK(repeated->ready());
  CHECK(commits == storage.commit_attempts);
  CHECK(native_calls == backend.advance_calls);
  CHECK(1 + frontier_reads == storage.frontier_row_reads);

  REQUIRE(reopened.advance(capture));
  CHECK(1 + frontier_reads == storage.frontier_row_reads);
}

TEST_CASE("SALad catalog source revision names one sealed durable capture",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();
  auto revision = operation::advance_catalog_source_revision(
    captures, capture);

  for (auto attempts = std::size_t {1};
       attempts < 64 && revision && !*revision; ++attempts) {
    revision = operation::advance_catalog_source_revision(captures, capture);
  }

  REQUIRE(revision);
  REQUIRE(*revision);
  CHECK(capture.name == (*revision)->bytes);

  operation::basic_metadata_capture_service reopened {storage, backend};
  const auto repeated = operation::advance_catalog_source_revision(
    reopened, capture);

  REQUIRE(repeated);
  REQUIRE(*repeated);
  CHECK(**revision == **repeated);

  backend.authority.bucket_instance_revision.version = 8;
  const auto changed = operation::advance_catalog_source_revision(
    reopened, capture);

  REQUIRE_FALSE(changed);
  CHECK(operation::metadata_capture_failure_kind::unsupported_source ==
        changed.error().kind);
  CHECK("native metadata authority changed" == changed.error().reason);
}

TEST_CASE("SALad catalog source capture identity is replay stable",
          "[rgw][salad][capture]")
{
  const operation::catalog_authority_transition transition {
    .identity = {7},
    .source_store = operation::catalog_store_id_for<
      operation::rados_catalog_store>(),
    .target_store = operation::catalog_store_id_for<
      operation::foundationdb_catalog_store>(),
    .source_generation = {2},
    .target_generation = {3}
  };
  const auto capture = operation::catalog_source_capture_for(
    capture_scope(), capture_bucket(), transition);

  CHECK(capture_scope() == capture.scope);
  CHECK(capture_bucket() == capture.bucket);
  CHECK("catalog-source-7-2-3" == capture.name);
  CHECK(capture == operation::catalog_source_capture_for(
    capture_scope(), capture_bucket(), transition));
}

TEST_CASE("SALad metadata capture durably invalidates changed authority",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));

  backend.authority.bucket_instance_revision.version = 8;
  const auto invalidated = captures.advance(capture);

  REQUIRE(invalidated);
  CHECK(invalidated->invalidated());
  REQUIRE(invalidated->invalidation_reason());
  CHECK("native metadata authority changed" ==
        *invalidated->invalidation_reason());

  backend.authority = {
    .scope = backend.epoch.scope,
    .bucket_instance_revision = backend.epoch.bucket_instance_revision,
    .placement_configuration_revision =
      backend.epoch.placement_configuration_revision
  };

  const auto reopened = captures.advance(capture);

  REQUIRE(reopened);
  CHECK(reopened->invalidated());

  const auto revision = operation::advance_catalog_source_revision(
    captures, capture);

  REQUIRE_FALSE(revision);
  CHECK(operation::metadata_capture_failure_kind::unsupported_source ==
        revision.error().kind);
  CHECK("native metadata authority changed" == revision.error().reason);
}

TEST_CASE("SALad metadata capture validates activation eligibility afresh",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  const auto completed = finish_capture(captures, capture);

  REQUIRE(completed);
  REQUIRE(completed->ready());
  const auto authority_calls = backend.authority_calls;
  const auto eligible = captures.validate(capture);

  REQUIRE(eligible);
  const auto *ready = std::get_if<operation::metadata_capture_ready>(
    &*eligible);
  REQUIRE(ready);
  CHECK(backend.epoch == *ready->epoch());
  CHECK(capture.name == ready->frontier->token);
  CHECK(1 + authority_calls == backend.authority_calls);

  backend.authority.bucket_instance_revision.version = 8;
  const auto ineligible = captures.validate(capture);

  REQUIRE(ineligible);
  const auto *reason = std::get_if<operation::metadata_capture_ineligible>(
    &*ineligible);
  REQUIRE(reason);
  CHECK("native metadata authority changed" == reason->reason);

  // Validation does not rewrite a valid historical capture:
  const auto still_sealed = captures.advance(capture);

  REQUIRE(still_sealed);
  CHECK(still_sealed->ready());

  backend.authority = {
    .scope = backend.epoch.scope,
    .bucket_instance_revision = backend.epoch.bucket_instance_revision,
    .placement_configuration_revision =
      backend.epoch.placement_configuration_revision
  };

  const auto eligible_again = captures.validate(capture);

  REQUIRE(eligible_again);
  CHECK(std::holds_alternative<operation::metadata_capture_ready>(
    *eligible_again));
}

TEST_CASE("SALad metadata capture validation reports lost authority",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(finish_capture(captures, capture));
  backend.authority_lost = "bucket instance was removed";

  const auto result = captures.validate(capture);

  REQUIRE(result);
  const auto *ineligible =
    std::get_if<operation::metadata_capture_ineligible>(&*result);
  REQUIRE(ineligible);
  CHECK("bucket instance was removed" == ineligible->reason);
}

TEST_CASE("SALad metadata capture durably records lost authority",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));

  backend.authority_lost = "bucket instance was removed";

  const auto invalidated = captures.advance(capture);

  REQUIRE(invalidated);
  CHECK(invalidated->invalidated());
  REQUIRE(invalidated->invalidation_reason());
  CHECK("bucket instance was removed" ==
        *invalidated->invalidation_reason());
}

TEST_CASE("SALad metadata capture persists empty baseline pages",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};

  const auto completed = finish_capture(captures, capture_name());

  REQUIRE(completed);
  CHECK(completed->ready());
  CHECK(storage.rows.contains(std::string {datum::key::key_view(
    key::metadata_capture_baseline_page_key(
      capture_name().name, 0, 0))}));
  CHECK(storage.rows.contains(std::string {datum::key::key_view(
    key::metadata_capture_baseline_page_key(
      capture_name().name, 1, 0))}));
  CHECK(1 == storage.epoch_row_reads);
}

TEST_CASE("SALad metadata capture publishes bounded replay-safe pages",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  backend.materialize_pages = true;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));

  storage.lost_commit_responses = 1;
  const auto interrupted = captures.advance(capture);

  REQUIRE(interrupted);
  CHECK(interrupted->working());
  CHECK(1 == backend.baseline_page_calls);
  CHECK(storage.rows.contains(std::string {datum::key::key_view(
    key::metadata_capture_baseline_page_key(capture.name, 0, 0))}));

  const auto premature = captures.read_baseline_page(capture, 0, 0);

  REQUIRE_FALSE(premature);
  CHECK(operation::metadata_capture_failure_kind::not_ready ==
        premature.error().kind);

  operation::basic_metadata_capture_service reopened {storage, backend};
  const auto completed = finish_capture(reopened, capture);

  REQUIRE(completed);
  REQUIRE(completed->ready());
  const auto frontier_result = completed->frontier();

  REQUIRE(frontier_result);
  const auto& frontier = *frontier_result;
  REQUIRE(2 == frontier.partitions.size());
  CHECK(4 == backend.baseline_page_calls);
  CHECK(4 == backend.event_page_calls);

  for (const auto& partition : frontier.partitions) {
    CAPTURE(partition.partition.ordinal);
    CHECK(2 == partition.baseline_pages);
    CHECK(2 == partition.baseline_records);
    CHECK(2 == partition.event_pages);
    CHECK(2 == partition.event_records);
    CHECK(partition.event_lower.value + 2 == partition.event_upper.value);

    const auto baseline_0 = reopened.read_baseline_page(
      capture, partition.partition.ordinal, 0);
    const auto baseline_1 = reopened.read_baseline_page(
      capture, partition.partition.ordinal, 1);
    const auto event_0 = reopened.read_event_page(
      capture, partition.partition.ordinal, 0);
    const auto event_1 = reopened.read_event_page(
      capture, partition.partition.ordinal, 1);

    REQUIRE(baseline_0);
    REQUIRE(baseline_1);
    REQUIRE(event_0);
    REQUIRE(event_1);
    CHECK_FALSE(baseline_0->complete);
    CHECK("next-page" == baseline_0->next_cursor);
    CHECK("next-page" == baseline_1->cursor);
    CHECK(baseline_1->complete);
    CHECK(partition.event_lower == event_0->after);
    CHECK(event_0->through == event_1->after);
    CHECK(event_1->complete);
    CHECK(partition.event_upper == event_1->through);
  }

  const auto outside = reopened.read_event_page(capture, 0, 2);

  REQUIRE_FALSE(outside);
  CHECK(operation::metadata_capture_failure_kind::invalid_request ==
        outside.error().kind);

  const auto baseline_key = std::string {datum::key::key_view(
    key::metadata_capture_baseline_page_key(capture.name, 0, 0))};
  auto foreign_page = datum::from_bytes<
    operation::metadata_capture_baseline_page>(storage.rows.at(baseline_key));
  auto foreign_bucket = capture.bucket;
  foreign_bucket.instance = "another-instance";
  auto& foreign_change = foreign_page.changes.front();
  foreign_change.object.bucket = foreign_bucket;
  std::get<operation::metadata_source_listing_removed>(
    foreign_change.exact.front()).version.object.bucket = foreign_bucket;
  storage.rows.insert_or_assign(
    baseline_key, datum::to_bytes(foreign_page));

  const auto foreign = reopened.read_baseline_page(capture, 0, 0);

  REQUIRE_FALSE(foreign);
  CHECK(operation::metadata_capture_failure_kind::malformed_state ==
        foreign.error().kind);

  storage.rows.erase(baseline_key);
  const auto missing = reopened.read_baseline_page(capture, 0, 0);

  REQUIRE_FALSE(missing);
  CHECK(operation::metadata_capture_failure_kind::malformed_state ==
        missing.error().kind);
}

TEST_CASE("SALad metadata capture releases partial work after a lost response",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));
  REQUIRE(captures.advance(capture));
  REQUIRE(backend.pins[0]);

  const auto begun = captures.release(capture);

  REQUIRE(begun);
  CHECK(begun->releasing());
  CHECK(backend.pins[0]);

  storage.lost_commit_responses = 1;

  const auto released_one = captures.release(capture);

  REQUIRE(released_one);
  CHECK(released_one->releasing());
  CHECK_FALSE(backend.pins[0]);
  CHECK(1 == backend.release_calls);

  operation::basic_metadata_capture_service reopened {storage, backend};
  const auto retired = finish_release(reopened, capture);

  REQUIRE(retired);
  CHECK(retired->retired());
  CHECK_FALSE(backend.pins[0]);
  CHECK_FALSE(backend.pins[1]);

  const auto repeated = reopened.release(capture);

  REQUIRE(repeated);
  CHECK(repeated->retired());
  CHECK(2 == backend.release_calls);
}

TEST_CASE("SALad metadata capture releases an unrecorded native pin",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend, 1};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));

  storage.conflicts = 1;
  const auto interrupted = captures.advance(capture);

  REQUIRE_FALSE(interrupted);
  CHECK(operation::metadata_capture_failure_kind::conflict_retry_limit ==
        interrupted.error().kind);
  CHECK(backend.pins[0]);

  REQUIRE(captures.release(capture));
  const auto retired = finish_release(captures, capture);

  REQUIRE(retired);
  CHECK(retired->retired());
  CHECK_FALSE(backend.pins[0]);
  CHECK_FALSE(backend.pins[1]);
  CHECK(2 == backend.release_calls);
}

TEST_CASE("SALad metadata capture rejects a reused name for another bucket",
          "[rgw][salad][capture]")
{
  memory_capture_storage storage;
  memory_capture_backend backend;
  operation::basic_metadata_capture_service captures {storage, backend};
  const auto capture = capture_name();

  REQUIRE(captures.advance(capture));

  auto conflicting = capture;
  conflicting.bucket.instance = "another-bucket-instance";

  const auto result = captures.advance(conflicting);

  REQUIRE_FALSE(result);
  CHECK(operation::metadata_capture_failure_kind::conflicting_request ==
        result.error().kind);
  CHECK(1 == backend.open_calls);
}

TEST_CASE("SALad metadata capture reports failures without inventing progress",
          "[rgw][salad][capture]")
{
  SECTION("invalid capture name") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};
    auto capture = capture_name();

    capture.name.clear();

    const auto result = captures.advance(capture);

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::invalid_request ==
          result.error().kind);
    CHECK_FALSE(storage.object_version);
    CHECK(0 == backend.open_calls);
  }

  SECTION("native source unavailable") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};

    backend.failure = operation::metadata_capture_failure {
      .kind = operation::metadata_capture_failure_kind::source_unavailable,
      .reason = "bucket instance read failed"
    };

    const auto result = captures.advance(capture_name());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::source_unavailable ==
          result.error().kind);
    CHECK_FALSE(storage.object_version);
  }

  SECTION("durable state unavailable") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};

    storage.unavailable_on_read = true;

    const auto result = captures.advance(capture_name());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::source_unavailable ==
          result.error().kind);
    CHECK(0 == backend.open_calls);
  }

  SECTION("cancelled before durable work") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};
    std::stop_source cancellation;

    cancellation.request_stop();

    const auto result = captures.advance(
      capture_name(), cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::cancelled ==
          result.error().kind);
    CHECK_FALSE(storage.object_version);
    CHECK(0 == backend.open_calls);
  }

  SECTION("conflict retry limit") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend, 2};

    storage.conflicts = 2;

    const auto result = captures.advance(capture_name());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::conflict_retry_limit ==
          result.error().kind);
    CHECK_FALSE(storage.object_version);
  }

  SECTION("malformed durable state") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};
    const auto capture = capture_name();

    REQUIRE(captures.advance(capture));

    const auto epoch_key = key::metadata_capture_epoch_key(capture.name);
    auto& bytes = storage.rows.at(std::string {datum::key::key_view(epoch_key)});
    SECTION("truncated representation") { bytes = {0xFF}; }
    SECTION("trailing representation") { bytes.push_back(0); }
    operation::basic_metadata_capture_service reopened {storage, backend};

    const auto result = reopened.advance(capture);

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_capture_failure_kind::malformed_state ==
          result.error().kind);
  }

  SECTION("release of an unknown capture is already complete") {
    memory_capture_storage storage;
    memory_capture_backend backend;
    operation::basic_metadata_capture_service captures {storage, backend};

    const auto result = captures.release(capture_name());

    REQUIRE(result);
    CHECK(result->retired());
  }
}
