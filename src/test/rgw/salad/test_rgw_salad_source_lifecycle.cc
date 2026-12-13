// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_source_lifecycle_service.h"
#include "render/metadata_source_lifecycle.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <format>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace operation = rgw::salad::operation;
namespace render = datum::render;
namespace lifecycle_detail = operation::metadata_source_lifecycle_detail;

static_assert(datum::serializable<
                operation::metadata_source_lifecycle_source> &&
              render::displayable<
                operation::metadata_source_lifecycle_source>);
static_assert(datum::serializable<
                operation::metadata_source_lifecycle_state> &&
              render::displayable<operation::metadata_source_lifecycle_state>);
static_assert(render::displayable<
                operation::metadata_source_lifecycle_observation>);
static_assert(!datum::serializable<
                operation::metadata_source_lifecycle_observation>);
static_assert(render::displayable<
                operation::metadata_source_lifecycle_progress>);
static_assert(!datum::serializable<
                operation::metadata_source_lifecycle_progress>);
static_assert(render::displayable<
                operation::metadata_source_lifecycle_status>);
static_assert(!datum::serializable<
                operation::metadata_source_lifecycle_status>);
static_assert(render::displayable<
                operation::metadata_source_lifecycle_failure>);
static_assert(!datum::serializable<
                operation::metadata_source_lifecycle_failure>);
static_assert(render::displayable<
                operation::metadata_source_removal_observation>);
static_assert(render::displayable<
                operation::metadata_source_retirement_outcome>);
static_assert(!datum::serializable<
                operation::metadata_source_removal_observation>);
static_assert(!datum::serializable<
                operation::metadata_source_retirement_outcome>);

constexpr data::bucket_identity lifecycle_bucket()
{
  return {
    .tenant = "tenant",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

constexpr data::metadata_source_scope lifecycle_scope()
{
  return {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
}

constexpr operation::metadata_source_revision lifecycle_revision(
  const std::uint64_t version,
  std::string tag)
{
  return {
    .version = version,
    .tag = std::move(tag)
  };
}

constexpr operation::metadata_source_epoch lifecycle_epoch(
  std::string epoch,
  const std::uint64_t revision,
  const std::uint64_t generation,
  const std::uint32_t shards = 2)
{
  operation::metadata_source_epoch source {
    .scope = lifecycle_scope(),
    .epoch = std::move(epoch),
    .bucket = lifecycle_bucket(),
    .bucket_marker = "bucket-marker",
    .bucket_instance_revision =
      lifecycle_revision(revision, "bucket-version"),
    .placement_configuration_revision =
      lifecycle_revision(4, "zone-version"),
    .index_generation = generation,
    .index = {
      .kind = data::bucket_index_kind::normal,
      .shards = shards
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
    }
  };

  source.partitions.reserve(shards);

  for (auto ordinal = std::uint32_t {0}; ordinal < shards; ++ordinal) {
    auto object = std::string {".dir.bucket-instance"};

    if (0 != generation) {
      object += '.' + datum::key::decimal_segment(generation);
    }

    object += '.' + datum::key::decimal_segment(ordinal);
    source.partitions.push_back({
      .ordinal = ordinal,
      .object = std::move(object)
    });
  }

  return source;
}

constexpr auto lifecycle_observation(
  operation::metadata_source_epoch source,
  const operation::metadata_source_partition_naming naming =
    operation::metadata_source_partition_naming::numbered)
  -> operation::metadata_source_lifecycle_observation
{
  return {
    .source = std::move(source),
    .partition_naming = naming
  };
}

constexpr operation::metadata_source_lifecycle_source lifecycle_source(
  operation::metadata_source_epoch source,
  const operation::metadata_source_partition_naming naming =
    operation::metadata_source_partition_naming::numbered)
{
  return operation::metadata_source_lifecycle_source_for(
    lifecycle_observation(std::move(source), naming));
}

TEST_CASE("SALad source lifecycle values have canonical displays",
          "[rgw][salad][source-lifecycle][display]")
{
  const auto source = lifecycle_source(lifecycle_epoch("epoch-1", 3, 7));
  const auto state = operation::metadata_source_lifecycle_state {
    .scope = lifecycle_scope(),
    .bucket = lifecycle_bucket(),
    .phase = operation::metadata_source_lifecycle_phase::stable,
    .operation_kind = operation::metadata_source_lifecycle_operation::change,
    .operation = "change-7",
    .authority_revision = lifecycle_revision(3, "bucket-version"),
    .operation_revision = 7,
    .current = source
  };
  const auto standard = std::format("{}", state);

  CHECK(standard == fmt::format("{}", state));
  CHECK(std::string::npos != standard.find(
          "metadata_source_lifecycle_state{"));
  CHECK(std::string::npos != standard.find("partition_naming=numbered"));
  CHECK(std::string::npos != standard.find("phase=stable"));
  CHECK("advanced" == fmt::format(
          "{}", operation::metadata_source_retirement_progress::advanced));
  CHECK("removed" == fmt::format(
          "{}", operation::metadata_source_removal_observation::removed));
  CHECK("blocked" == fmt::format(
          "{}", operation::metadata_source_retirement_outcome::blocked));
  CHECK("unknown(255)" == fmt::format(
          "{}",
          static_cast<operation::metadata_source_lifecycle_failure_kind>(255)));
}

struct memory_lifecycle_storage final {
  std::optional<std::uint64_t> object_version;
  std::map<std::string, datum::binary_buffer> rows;
  std::function<void()> after_conflict;
  std::size_t conflicts = 0;
  std::size_t lost_commit_responses = 0;
  std::size_t commit_attempts = 0;
  mutable std::size_t read_attempts = 0;
  bool unavailable = false;

  operation::metadata_source_rows read_metadata_source_rows(
    const std::set<std::string>& keys) const
  {
    ++read_attempts;

    if (unavailable) {
      throw std::system_error {
        std::make_error_code(std::errc::io_error),
        "metadata source lifecycle storage is unavailable"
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

  bool commit(const operation::metadata_journal_commit& commit)
  {
    ++commit_attempts;

    if (0 != conflicts) {
      --conflicts;

      if (after_conflict) {
        std::exchange(after_conflict, {})();
      }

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

struct memory_lifecycle_backend final {
  operation::metadata_source_epoch stable =
    lifecycle_epoch("unused", 1, 0);
  operation::metadata_source_removal_observation removal =
    operation::metadata_source_removal_observation::present;
  operation::metadata_source_retirement_outcome retirement =
    operation::metadata_source_retirement_outcome::retired;
  std::optional<operation::metadata_source_lifecycle_failure> failure;
  std::function<void()> after_stable_observation;
  operation::metadata_source_partition_naming partition_naming =
    operation::metadata_source_partition_naming::numbered;
  std::vector<operation::metadata_source_lifecycle_source> retired_sources;
  std::vector<std::optional<std::string>> previous_epochs;
  std::size_t stable_observations = 0;
  std::size_t removal_observations = 0;

  operation::metadata_source_lifecycle_observation_result observe_stable(
    const data::bucket_identity& bucket,
    const std::optional<std::string_view> previous_epoch,
    const std::string_view source_epoch,
    const std::stop_token cancellation)
  {
    ++stable_observations;
    previous_epochs.emplace_back(previous_epoch);

    if (const auto cancelled = cancellation_failure(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    if (bucket != stable.bucket) {
      return std::unexpected(operation::metadata_source_lifecycle_failure {
        .kind = operation::metadata_source_lifecycle_failure_kind::
          authority_mismatch,
        .reason = "the native source belongs to another bucket"
      });
    }

    auto observed = stable;
    observed.epoch = source_epoch;

    if (after_stable_observation) {
      std::exchange(after_stable_observation, {})();
    }

    return lifecycle_observation(std::move(observed), partition_naming);
  }

  operation::metadata_source_removal_result observe_removal(
    const data::bucket_identity&,
    const std::stop_token cancellation)
  {
    ++removal_observations;

    if (const auto cancelled = cancellation_failure(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    return removal;
  }

  operation::metadata_source_retirement_result retire_source(
    const data::bucket_identity& bucket,
    const operation::metadata_source_lifecycle_source& source,
    const std::stop_token cancellation)
  {
    if (const auto cancelled = cancellation_failure(cancellation)) {
      return std::unexpected(*cancelled);
    }

    if (failure) {
      return std::unexpected(*std::exchange(failure, std::nullopt));
    }

    if (bucket != lifecycle_bucket()) {
      return std::unexpected(operation::metadata_source_lifecycle_failure {
        .kind = operation::metadata_source_lifecycle_failure_kind::
          authority_mismatch,
        .reason = "retirement belongs to another bucket"
      });
    }

    retired_sources.push_back(source);

    return retirement;
  }

 private:
  static std::optional<operation::metadata_source_lifecycle_failure>
  cancellation_failure(const std::stop_token cancellation)
  {
    if (!cancellation.stop_requested()) {
      return std::nullopt;
    }

    return operation::metadata_source_lifecycle_failure {
      .kind = operation::metadata_source_lifecycle_failure_kind::cancelled,
      .reason = "native lifecycle work was cancelled"
    };
  }
};

static_assert(operation::metadata_source_lifecycle_storage<
  memory_lifecycle_storage>);
static_assert(operation::metadata_source_lifecycle_backend<
  memory_lifecycle_backend>);
static_assert(operation::metadata_source_lifecycle_service<
  operation::basic_metadata_source_lifecycle<memory_lifecycle_storage,
                                             memory_lifecycle_backend>>);

static_assert([] {
  const auto revision = lifecycle_revision(1, "bucket-version");
  auto creating = lifecycle_detail::begin_creation(
    {}, lifecycle_scope(), lifecycle_bucket(), "create-1", revision);

  if (!creating) {
    return false;
  }

  creating->operation_revision = 1;
  const auto stable = lifecycle_detail::publish_stable(
    *creating, "create-1",
    lifecycle_observation(lifecycle_epoch("create-1", 1, 0)));

  if (!stable) {
    return false;
  }

  const auto removing = lifecycle_detail::begin_removal(
    *stable, "remove-2", revision);

  if (!removing) {
    return false;
  }

  auto removed = lifecycle_detail::record_removal(
    *removing, "remove-2");

  if (!removed || std::empty(removed->retirements)) {
    return false;
  }

  const auto retired = lifecycle_detail::record_retired_source(
    *removed, removed->retirements.front());

  return operation::metadata_source_lifecycle_phase::retired == retired.phase;
}());

TEST_CASE("SALad metadata source lifecycle object names preserve identity",
          "[rgw][salad][source-lifecycle]")
{
  const data::bucket_identity bucket {
    .tenant = "tenant/with:separators",
    .name = "photos/archive",
    .instance = "instance:7"
  };
  const auto identity = key::metadata_source_lifecycle_identity {
    .scope = lifecycle_scope(),
    .bucket = bucket
  };
  const auto object = key::metadata_source_lifecycle_object_key(
    identity.scope, identity.bucket);

  CHECK(identity == key::decode_metadata_source_lifecycle_object_key(object));
  CHECK_FALSE(key::decode_metadata_source_lifecycle_object_key("bucket"));

  auto another_scope = identity.scope;
  another_scope.cluster_fsid = "cluster-b";

  CHECK(object != key::metadata_source_lifecycle_object_key(
                    another_scope, bucket));
}

void create_stable_lifecycle(auto& lifecycle,
                             memory_lifecycle_backend& backend,
                             const std::string_view operation = "create-1")
{
  backend.stable = lifecycle_epoch("unused", 1, 0);
  REQUIRE(lifecycle.begin_creation(
    operation, backend.stable.bucket_instance_revision));
  REQUIRE(lifecycle.publish_stable(operation));
}

TEST_CASE("SALad metadata source lifecycle publishes only verified stability",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };

  storage.lost_commit_responses = 1;
  const auto revision = lifecycle_revision(1, "bucket-version");
  const auto begun = lifecycle.begin_creation("create-1", revision);

  REQUIRE(begun);
  CHECK(operation::metadata_source_lifecycle_phase::changing == begun->phase);
  CHECK(1 == begun->operation_revision);
  CHECK(1 == storage.commit_attempts);

  const auto status = lifecycle.status();

  REQUIRE(status);
  CHECK(operation::metadata_source_lifecycle_phase::changing == status->phase);
  CHECK(operation::metadata_source_lifecycle_operation::creation ==
        status->operation_kind);
  CHECK("create-1" == status->operation);

  const auto premature = lifecycle.open_epoch();

  REQUIRE_FALSE(premature);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == premature.error().kind);
  CHECK(0 == backend.stable_observations);

  backend.stable = lifecycle_epoch("unused", 1, 0);
  storage.lost_commit_responses = 1;
  const auto completed = lifecycle.publish_stable("create-1");

  REQUIRE(completed);
  CHECK(operation::metadata_source_lifecycle_phase::stable == completed->phase);
  CHECK(2 == completed->operation_revision);
  CHECK(1 == backend.stable_observations);
  REQUIRE(1 == std::size(backend.previous_epochs));
  CHECK_FALSE(backend.previous_epochs.back());

  operation::basic_metadata_source_lifecycle restarted {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };

  const auto reopened = restarted.open_epoch();

  REQUIRE(reopened);
  CHECK("create-1" == (*reopened)->epoch);
  CHECK(2 == backend.stable_observations);
  REQUIRE(2 == std::size(backend.previous_epochs));
  CHECK("create-1" == backend.previous_epochs.back());

  const auto observations = backend.stable_observations;
  const auto reads = storage.read_attempts;
  const auto compact = restarted.open_stable_source();

  REQUIRE(compact);
  CHECK("create-1" == compact->description.epoch);
  CHECK(std::empty(compact->description.partitions));
  CHECK(observations == backend.stable_observations);
  CHECK(1 + reads == storage.read_attempts);
  CHECK(restarted.confirm_stable_source(*compact));

  const auto commits = storage.commit_attempts;

  REQUIRE(restarted.begin_creation("create-1", revision));
  REQUIRE(restarted.publish_stable("create-1"));
  CHECK(commits == storage.commit_attempts);
  CHECK(2 == backend.stable_observations);
}

TEST_CASE("SALad metadata source lifecycle retains changed native members",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);

  const auto previous = lifecycle.open_epoch();
  const auto previous_source = lifecycle.open_stable_source();

  REQUIRE(previous);
  REQUIRE(previous_source);
  const auto begun = lifecycle.begin_change(
    "reshard-2",
    lifecycle_revision(2, "bucket-version"));

  REQUIRE(begun);
  CHECK(operation::metadata_source_lifecycle_phase::changing == begun->phase);
  CHECK_FALSE(lifecycle.open_epoch());
  const auto stale_confirmation =
    lifecycle.confirm_stable_source(*previous_source);

  REQUIRE_FALSE(stale_confirmation);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == stale_confirmation.error().kind);

  backend.stable = lifecycle_epoch("unused", 2, 1);
  const auto completed = lifecycle.publish_stable("reshard-2");

  REQUIRE(completed);
  CHECK(operation::metadata_source_lifecycle_phase::stable == completed->phase);
  CHECK(1 == completed->retained_sources);
  REQUIRE(3 == std::size(backend.previous_epochs));
  CHECK("create-1" == backend.previous_epochs.back());

  const auto current = lifecycle.open_epoch();

  REQUIRE(current);
  CHECK(1 == (*current)->index_generation);

  backend.retirement = operation::metadata_source_retirement_outcome::blocked;
  const auto blocked = lifecycle.advance_retirement();

  REQUIRE(blocked);
  CHECK(operation::metadata_source_retirement_progress::blocked ==
        blocked->retirement);
  REQUIRE(1 == backend.retired_sources.size());
  CHECK(lifecycle_source(**previous) == backend.retired_sources[0]);

  backend.retirement = operation::metadata_source_retirement_outcome::retired;
  backend.retired_sources.clear();
  storage.conflicts = 1;
  storage.lost_commit_responses = 1;

  const auto advanced = lifecycle.advance_retirement();

  REQUIRE(advanced);
  CHECK(operation::metadata_source_retirement_progress::advanced ==
        advanced->retirement);
  CHECK(0 == advanced->retained_sources);
  REQUIRE(2 == backend.retired_sources.size());
  const auto expected_retirement = lifecycle_source(**previous);

  CHECK(expected_retirement == backend.retired_sources[0]);
  CHECK(expected_retirement == backend.retired_sources[1]);
  REQUIRE(lifecycle.open_epoch());
}

TEST_CASE("SALad metadata source lifecycle does not retire unchanged members",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);

  const auto previous = backend.stable;
  const auto revision = lifecycle_revision(2, "bucket-version");
  REQUIRE(lifecycle.begin_change(
    "metadata-2", revision));

  backend.stable.bucket_instance_revision = revision;
  const auto completed = lifecycle.publish_stable("metadata-2");

  REQUIRE(completed);
  CHECK(0 == completed->retained_sources);
  CHECK(operation::metadata_source_lifecycle_phase::stable == completed->phase);

  const auto renamed_revision = lifecycle_revision(3, "bucket-version");
  REQUIRE(lifecycle.begin_change(
    "metadata-3", renamed_revision));

  backend.stable.bucket_instance_revision = renamed_revision;
  backend.stable.index_pool.name = "renamed.rgw.buckets.index";
  const auto renamed = lifecycle.publish_stable("metadata-3");

  REQUIRE(renamed);
  CHECK(0 == renamed->retained_sources);
}

TEST_CASE("SALad metadata source lifecycle distinguishes native shard naming",
          "[rgw][salad][source-lifecycle]")
{
  auto single = lifecycle_epoch("single-1", 1, 0, 1);
  single.partitions.front().object = ".dir.bucket-instance";

  const auto compact_single = lifecycle_source(
    std::move(single), operation::metadata_source_partition_naming::single);
  const auto compact_numbered = lifecycle_source(
    lifecycle_epoch("numbered-1", 2, 0, 1));

  CHECK_FALSE(operation::same_metadata_source_membership(
    compact_single, compact_numbered));

  auto another_marker = compact_numbered;
  another_marker.description.bucket_marker = "another-marker";
  CHECK_FALSE(operation::same_metadata_source_membership(
    compact_numbered, another_marker));
}

TEST_CASE("SALad metadata source lifecycle ledger is compact at maximum shards",
          "[rgw][salad][source-lifecycle]")
{
  auto compact = lifecycle_source(lifecycle_epoch("create-1", 1, 0));
  compact.description.index.shards =
    operation::maximum_metadata_source_partitions;

  const operation::metadata_source_lifecycle_state state {
    .scope = lifecycle_scope(),
    .bucket = lifecycle_bucket(),
    .phase = operation::metadata_source_lifecycle_phase::stable,
    .operation_kind = operation::metadata_source_lifecycle_operation::creation,
    .operation = "create-1",
    .authority_revision = compact.description.bucket_instance_revision,
    .operation_revision = 1,
    .current = std::move(compact)
  };

  REQUIRE_NOTHROW(operation::validate_metadata_source_lifecycle_state(state));
  CHECK(4'096 > datum::to_bytes(state).size());
}

TEST_CASE("SALad metadata source lifecycle tracks a multi-write change",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);

  const auto revision_2 = lifecycle_revision(2, "bucket-version");
  const auto revision_3 = lifecycle_revision(3, "bucket-version");
  REQUIRE(lifecycle.begin_change(
    "reshard-2", revision_2));

  backend.stable.bucket_instance_revision = revision_2;
  storage.lost_commit_responses = 1;
  REQUIRE(lifecycle.continue_change(
    "reshard-2", revision_2, revision_3));

  const auto commits = storage.commit_attempts;

  REQUIRE(lifecycle.continue_change(
    "reshard-2", revision_2, revision_3));
  CHECK(commits == storage.commit_attempts);

  const auto premature = lifecycle.publish_stable("reshard-2");

  REQUIRE_FALSE(premature);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == premature.error().kind);

  backend.stable.bucket_instance_revision = revision_3;
  const auto completed = lifecycle.publish_stable("reshard-2");

  REQUIRE(completed);
  CHECK(operation::metadata_source_lifecycle_phase::stable == completed->phase);

  const auto current = lifecycle.open_epoch();

  REQUIRE(current);
  CHECK(revision_3 == (*current)->bucket_instance_revision);
}

TEST_CASE("SALad metadata source observation is bracketed by its lifecycle",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);
  backend.stable_observations = 0;

  backend.after_stable_observation = [&] {
    REQUIRE(lifecycle.begin_change(
      "reshard-2",
      lifecycle_revision(2, "bucket-version")));
  };
  const auto opened = lifecycle.open_epoch();

  REQUIRE_FALSE(opened);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == opened.error().kind);
  CHECK(1 == backend.stable_observations);
}

TEST_CASE("SALad metadata source lifecycle retains members before retirement",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);

  const auto previous = backend.stable;
  const auto begun = lifecycle.begin_removal(
    "remove-1", previous.bucket_instance_revision);

  REQUIRE(begun);
  CHECK(operation::metadata_source_lifecycle_phase::removing == begun->phase);

  const auto premature = lifecycle.confirm_removal("remove-1");

  REQUIRE_FALSE(premature);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == premature.error().kind);

  backend.removal = operation::metadata_source_removal_observation::removed;
  storage.lost_commit_responses = 1;
  const auto removed = lifecycle.confirm_removal("remove-1");

  REQUIRE(removed);
  CHECK(operation::metadata_source_lifecycle_phase::removing == removed->phase);
  CHECK(1 == removed->retained_sources);
  CHECK_FALSE(lifecycle.open_epoch());

  operation::basic_metadata_source_lifecycle restarted {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };

  REQUIRE(restarted.advance_retirement());
  const auto retired = restarted.advance_retirement();

  REQUIRE(retired);
  CHECK(operation::metadata_source_lifecycle_phase::retired == retired->phase);
  CHECK(0 == retired->retained_sources);

  const auto replayed = restarted.confirm_removal("remove-1");

  REQUIRE(replayed);
  CHECK(operation::metadata_source_lifecycle_phase::retired == replayed->phase);
  CHECK(2 == backend.removal_observations);
}

TEST_CASE("SALad metadata source lifecycle recovery follows durable phase",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };

  backend.stable = lifecycle_epoch("unused", 1, 0);
  REQUIRE(lifecycle.begin_creation(
    "create-1", backend.stable.bucket_instance_revision));

  const auto created = lifecycle.recover();

  REQUIRE(created);
  CHECK(operation::metadata_source_lifecycle_phase::stable == created->phase);

  const auto created_source = lifecycle.open_epoch();

  REQUIRE(created_source);

  REQUIRE(lifecycle.begin_change(
    "reshard-2",
    lifecycle_revision(2, "bucket-version")));

  const auto premature = lifecycle.recover();

  REQUIRE_FALSE(premature);
  CHECK(operation::metadata_source_lifecycle_failure_kind::
          transition_incomplete == premature.error().kind);
  CHECK_FALSE(lifecycle.open_epoch());

  backend.stable = lifecycle_epoch("unused", 2, 1);

  const auto changed = lifecycle.recover();

  REQUIRE(changed);
  CHECK(operation::metadata_source_lifecycle_phase::stable == changed->phase);
  CHECK(1 == changed->retained_sources);

  const auto changed_source = lifecycle.open_epoch();

  REQUIRE(changed_source);

  const auto advanced = lifecycle.recover();

  REQUIRE(advanced);
  CHECK(operation::metadata_source_retirement_progress::advanced ==
        advanced->retirement);
  CHECK(0 == advanced->retained_sources);

  REQUIRE(lifecycle.begin_removal(
    "remove-1", (*changed_source)->bucket_instance_revision));
  backend.removal = operation::metadata_source_removal_observation::removed;

  const auto removed = lifecycle.recover();

  REQUIRE(removed);
  CHECK(operation::metadata_source_lifecycle_phase::removing == removed->phase);
  CHECK(1 == removed->retained_sources);

  const auto retired = lifecycle.recover();

  REQUIRE(retired);
  CHECK(operation::metadata_source_lifecycle_phase::retired == retired->phase);
  CHECK(0 == retired->retained_sources);
}

TEST_CASE("SALad metadata source lifecycle rejects stale or conflicting work",
          "[rgw][salad][source-lifecycle]")
{
  memory_lifecycle_storage storage;
  memory_lifecycle_backend backend;
  operation::basic_metadata_source_lifecycle lifecycle {
    storage, backend, lifecycle_scope(), lifecycle_bucket()
  };
  create_stable_lifecycle(lifecycle, backend);

  SECTION("native writes can replace the metadata version line") {
    REQUIRE(lifecycle.begin_change(
      "reshard-2",
      lifecycle_revision(100, "intended")));
    backend.stable = lifecycle_epoch("unused", 100, 1);
    backend.stable.bucket_instance_revision.tag = "intended";

    REQUIRE(lifecycle.publish_stable("reshard-2"));
    REQUIRE(lifecycle.open_epoch());
  }

  SECTION("competing transition") {
    REQUIRE(lifecycle.begin_change(
      "reshard-2",
      lifecycle_revision(2, "bucket-version")));

    const auto result = lifecycle.begin_removal(
      "remove-1", backend.stable.bucket_instance_revision);

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            conflicting_transition == result.error().kind);
  }

  SECTION("stale completion cannot observe or change the native source") {
    REQUIRE(lifecycle.begin_change(
      "reshard-2",
      lifecycle_revision(2, "bucket-version")));
    const auto observations = backend.stable_observations;

    const auto result = lifecycle.publish_stable("stale-reshard");

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            conflicting_transition == result.error().kind);
    CHECK(observations == backend.stable_observations);
  }

  SECTION("unordered bucket-instance revision") {
    const auto intended = lifecycle_revision(5, "another-version-line");
    REQUIRE(lifecycle.begin_change(
      "metadata-5", intended));

    const auto result = lifecycle.publish_stable("metadata-5");

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            authority_mismatch == result.error().kind);
  }

  SECTION("metadata revisions preserve the declared source") {
    const auto original = lifecycle.open_epoch();
    REQUIRE(original);
    const auto commits = storage.commit_attempts;
    backend.stable.bucket_instance_revision =
      lifecycle_revision(20, "bucket-version");
    backend.stable.placement_configuration_revision =
      lifecycle_revision(5, "zone-version");

    const auto result = lifecycle.open_epoch();

    REQUIRE(result);
    CHECK(**original == **result);
    CHECK(commits == storage.commit_attempts);
  }

  SECTION("pool renames preserve physical source identity") {
    const auto original = lifecycle.open_epoch();
    REQUIRE(original);
    backend.stable.index_pool.name = "renamed-index";
    backend.stable.data_pools.front().name = "renamed-data";
    const auto reopened = lifecycle.open_epoch();
    REQUIRE(reopened);
    CHECK(**original == **reopened);
  }

  SECTION("head-only observation retains already registered physical sources") {
    REQUIRE(lifecycle.begin_change("head-sources", lifecycle_revision(2, "bucket-version")));
    backend.stable = lifecycle_epoch("unused", 2, 1);
    backend.stable.data_pools.push_back({.id = 12, .name = "other-data", .ns = "other"});
    REQUIRE(lifecycle.publish_stable("head-sources"));
    const auto registered = lifecycle.open_epoch();
    REQUIRE(registered);
    REQUIRE(2 == (*registered)->data_pools.size());
    backend.stable.data_pools.pop_back();
    const auto reopened = lifecycle.open_epoch();
    REQUIRE(reopened);
    CHECK(**registered == **reopened);
  }

  SECTION("a changed head namespace is not the declared source") {
    backend.stable.data_pools.front().ns = "other";
    const auto reopened = lifecycle.open_epoch();
    REQUIRE_FALSE(reopened);
    CHECK(operation::metadata_source_lifecycle_failure_kind::authority_mismatch ==
          reopened.error().kind);
  }

  SECTION("an empty head source cannot inherit the old declaration") {
    backend.stable.data_pools.clear();
    CHECK_FALSE(lifecycle.open_epoch());
  }

  SECTION("pool normalization does not hide malformed observed names") {
    backend.stable.data_pools.front().name.clear();
    CHECK_FALSE(lifecycle.open_epoch());
  }

  SECTION("a source transition follows metadata-only revisions") {
    REQUIRE(lifecycle.begin_change(
      "reshard-21",
      lifecycle_revision(21, "bucket-version")));
    backend.stable = lifecycle_epoch("unused", 22, 1);

    const auto completed = lifecycle.publish_stable("reshard-21");

    REQUIRE(completed);
    const auto epoch = lifecycle.open_epoch();
    REQUIRE(epoch);
    CHECK(21 == (*epoch)->bucket_instance_revision.version);
    CHECK(1 == (*epoch)->index_generation);
  }

  SECTION("removal follows metadata-only revisions") {
    REQUIRE(lifecycle.begin_removal(
      "remove-20", lifecycle_revision(20, "bucket-version")));
    backend.removal = operation::metadata_source_removal_observation::removed;
    REQUIRE(lifecycle.confirm_removal("remove-20"));
  }

  SECTION("placement membership drift") {
    backend.stable.data_pools.front().id = 42;
    const auto result = lifecycle.open_epoch();

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            authority_mismatch == result.error().kind);
  }

  SECTION("reusing retiring members") {
    const auto first = backend.stable;
    REQUIRE(lifecycle.begin_change(
      "reshard-2",
      lifecycle_revision(2, "bucket-version")));

    backend.stable = lifecycle_epoch("unused", 2, 1);
    REQUIRE(lifecycle.publish_stable("reshard-2"));
    REQUIRE(lifecycle.begin_change(
      "reshard-3",
      lifecycle_revision(3, "bucket-version")));

    backend.stable = first;
    backend.stable.bucket_instance_revision =
      lifecycle_revision(3, "bucket-version");
    const auto result = lifecycle.publish_stable("reshard-3");

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            authority_mismatch == result.error().kind);
  }
}

TEST_CASE("SALad metadata source lifecycle reports stable failure classes",
          "[rgw][salad][source-lifecycle]")
{
  SECTION("lifecycle absent") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };

    const auto opened = lifecycle.open_epoch();
    const auto recovered = lifecycle.recover();
    const auto status = lifecycle.status();

    REQUIRE_FALSE(opened);
    CHECK(operation::metadata_source_lifecycle_failure_kind::not_found ==
          opened.error().kind);
    REQUIRE_FALSE(recovered);
    CHECK(operation::metadata_source_lifecycle_failure_kind::not_found ==
          recovered.error().kind);
    REQUIRE_FALSE(status);
    CHECK(operation::metadata_source_lifecycle_failure_kind::not_found ==
          status.error().kind);
  }

  SECTION("invalid identity") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    auto bucket = lifecycle_bucket();
    bucket.name.clear();

    CHECK_THROWS_AS(
      operation::basic_metadata_source_lifecycle(storage, backend, lifecycle_scope(), bucket),
      std::invalid_argument);
  }

  SECTION("invalid native revision") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };

    const auto result = lifecycle.begin_creation("create-1", {});

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::invalid_request ==
          result.error().kind);
    CHECK(0 == storage.commit_attempts);
  }

  SECTION("cancelled before durable work") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    std::stop_source cancellation;
    cancellation.request_stop();

    const auto result = lifecycle.begin_creation(
      "create-1",
      lifecycle_revision(1, "bucket-version"),
      cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind);
    CHECK(0 == storage.commit_attempts);
  }

  SECTION("cancelled before native observation") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    backend.stable_observations = 0;
    std::stop_source cancellation;
    cancellation.request_stop();

    const auto result = lifecycle.open_epoch(cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind);
    CHECK(0 == backend.stable_observations);
  }

  SECTION("expired before durable observation") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    storage.read_attempts = 0;
    backend.stable_observations = 0;

    const auto result = lifecycle.open_epoch(
      {}, std::chrono::steady_clock::now());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            source_unavailable == result.error().kind);
    CHECK(0 == storage.read_attempts);
    CHECK(0 == backend.stable_observations);
  }

  SECTION("expiration during native observation prevents confirmation") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    storage.read_attempts = 0;
    backend.stable_observations = 0;
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds {1};
    backend.after_stable_observation = [deadline] {
      while (std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
    };

    const auto result = lifecycle.open_epoch({}, deadline);

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            source_unavailable == result.error().kind);
    CHECK(1 == storage.read_attempts);
    CHECK(1 == backend.stable_observations);
  }

  SECTION("cancellation during native observation prevents confirmation") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    storage.read_attempts = 0;
    backend.stable_observations = 0;
    std::stop_source cancellation;
    backend.after_stable_observation = [&cancellation] {
      cancellation.request_stop();
    };

    const auto result = lifecycle.open_epoch(cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind);
    CHECK(1 == storage.read_attempts);
    CHECK(1 == backend.stable_observations);
  }

  SECTION("cancelled between conflict attempts") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    std::stop_source cancellation;
    storage.conflicts = 1;
    storage.after_conflict = [&] {
      cancellation.request_stop();
    };

    const auto result = lifecycle.begin_creation(
      "create-1",
      lifecycle_revision(1, "bucket-version"),
      cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind);
    CHECK(1 == storage.commit_attempts);
    CHECK(storage.rows.empty());
  }

  SECTION("cancelled after native observation") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    const auto revision = lifecycle_revision(1, "bucket-version");

    REQUIRE(lifecycle.begin_creation("create-1", revision));

    std::stop_source cancellation;
    backend.stable = lifecycle_epoch("unused", 1, 0);
    backend.after_stable_observation = [&] {
      cancellation.request_stop();
    };

    const auto result = lifecycle.publish_stable(
      "create-1", cancellation.get_token());

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind);

    const auto status = lifecycle.status();

    REQUIRE(status);
    CHECK(operation::metadata_source_lifecycle_phase::changing ==
          status->phase);
  }

  SECTION("durable storage unavailable") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    storage.unavailable = true;

    const auto result = lifecycle.begin_creation(
      "create-1", lifecycle_revision(1, "bucket-version"));

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            source_unavailable == result.error().kind);
  }

  SECTION("native observation unavailable") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    REQUIRE(lifecycle.begin_creation(
      "create-1", lifecycle_revision(1, "bucket-version")));

    backend.failure = operation::metadata_source_lifecycle_failure {
      .kind = operation::metadata_source_lifecycle_failure_kind::
        source_unavailable,
      .reason = "native bucket metadata is unavailable"
    };
    const auto result = lifecycle.publish_stable("create-1");

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            source_unavailable == result.error().kind);
  }

  SECTION("malformed durable state") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    const auto state_key = key::metadata_source_lifecycle_state_key();
    storage.object_version = 1;
    storage.rows.emplace(
      std::string {datum::key::key_view(state_key)}, datum::binary_buffer {0xFF});

    const auto result = lifecycle.open_epoch();

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::malformed_state ==
          result.error().kind);
  }

  SECTION("malformed native epoch") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    backend.stable.partitions.back().ordinal = 0;

    const auto result = lifecycle.open_epoch();

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::malformed_state ==
          result.error().kind);
  }

  SECTION("malformed native partition naming") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket()
    };
    create_stable_lifecycle(lifecycle, backend);
    backend.partition_naming =
      static_cast<operation::metadata_source_partition_naming>(255);

    const auto result = lifecycle.open_epoch();

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::malformed_state ==
          result.error().kind);
  }

  SECTION("conflict retry limit") {
    memory_lifecycle_storage storage;
    memory_lifecycle_backend backend;
    operation::basic_metadata_source_lifecycle lifecycle {
      storage, backend, lifecycle_scope(), lifecycle_bucket(), 2
    };
    storage.conflicts = 2;

    const auto result = lifecycle.begin_creation(
      "create-1", lifecycle_revision(1, "bucket-version"));

    REQUIRE_FALSE(result);
    CHECK(operation::metadata_source_lifecycle_failure_kind::
            conflict_retry_limit == result.error().kind);
  }
}
