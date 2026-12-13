// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_continuous_convergence.h"
#include "codec/zpp.h"
#include "render/metadata_continuous_convergence.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <format>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

static_assert(render::displayable<operation::metadata_continuous_request>);
static_assert(!datum::serializable<operation::metadata_continuous_request>);
static_assert(render::displayable<operation::metadata_continuous_position>);
static_assert(!datum::serializable<operation::metadata_continuous_position>);
static_assert(render::displayable<operation::metadata_continuous_batch>);
static_assert(!datum::serializable<operation::metadata_continuous_batch>);
static_assert(render::displayable<
                operation::metadata_continuous_source_pending>);
static_assert(!datum::serializable<
                operation::metadata_continuous_source_pending>);
static_assert(render::displayable<operation::metadata_continuous_failure>);
static_assert(!datum::serializable<operation::metadata_continuous_failure>);
static_assert(render::displayable<operation::metadata_continuous_retention>);
static_assert(!datum::serializable<operation::metadata_continuous_retention>);
static_assert(render::displayable<operation::metadata_continuous_progress>);
static_assert(!datum::serializable<operation::metadata_continuous_progress>);
static_assert(render::displayable<
                operation::validated::continuous_request>);
static_assert(!datum::serializable<
                operation::validated::continuous_request>);
static_assert(render::displayable<
                operation::validated::continuous_update>);
static_assert(!datum::serializable<
                operation::validated::continuous_update>);

static_assert(sizeof(operation::validated::continuous_request) ==
              sizeof(operation::metadata_continuous_request));
static_assert(!std::convertible_to<
  operation::validated::continuous_request,
  const operation::metadata_continuous_request&>);
static_assert(std::is_copy_constructible_v<
              operation::validated::continuous_request>);
static_assert(!std::is_move_constructible_v<
              operation::validated::continuous_request>);
static_assert(!std::is_assignable_v<
              operation::validated::continuous_request&,
              const operation::validated::continuous_request&>);
static_assert(!std::is_move_constructible_v<
              operation::validated::continuous_update>);

namespace {

operation::metadata_continuous_failure failure(
  const operation::metadata_continuous_failure_kind kind,
  std::string reason = "scripted failure")
{
  return {.kind = kind, .reason = std::move(reason)};
}

operation::validated::source_epoch source_epoch()
{
  return operation::validated::source_epoch::from(
    operation::metadata_source_epoch {
      .scope = {
        .cluster_fsid = "cluster-a",
        .zone_id = "zone-a"
      },
      .epoch = "epoch-1",
      .bucket = {
        .tenant = "tenant",
        .name = "photos",
        .instance = "instance-a"
      },
      .bucket_marker = "marker-a",
      .bucket_instance_revision = {
        .version = 1,
        .tag = "bucket-revision"
      },
      .placement_configuration_revision = {
        .version = 2,
        .tag = "placement-revision"
      },
      .index = {
        .kind = data::bucket_index_kind::normal,
        .shards = 1
      },
      .index_pool = {
        .id = 7,
        .name = "index"
      },
      .data_pools = {
        {
          .id = 8,
          .name = "data"
        }
      },
      .partitions = {
        {
          .object = ".dir.instance-a"
        }
      }
    });
}

operation::metadata_continuous_request continuous_request()
{
  auto epoch = source_epoch();

  return {
    .generation = {
      .capture = {
        .scope = epoch->scope,
        .bucket = epoch->bucket,
        .name = "generation-a"
      },
      .role = operation::metadata_activation_role::authoritative
    },
    .epoch = epoch
  };
}



operation::metadata_capture_event_record removed_event(
  const operation::metadata_continuous_request& request,
  const std::uint64_t position)
{
  return {
    .position = {.value = position},
    .event = {
      .token = "event-" + std::to_string(position),
      .changes = {
        {
          .object = {
            .bucket = request.epoch->bucket,
            .name = "object-" + std::to_string(position)
          },
          .exact = {
            operation::metadata_source_listing_removed {
              .version = {
                .object = {
                  .bucket = request.epoch->bucket,
                  .name = "object-" + std::to_string(position),
                  .instance = "version-a"
                },
                .epoch = position
              }
            }
          }
        }
      }
    }
  };
}

operation::metadata_continuous_batch event_batch(
  const operation::metadata_continuous_request& request,
  const operation::metadata_continuous_position before,
  const std::uint64_t through)
{
  operation::metadata_continuous_batch batch {
    .partition = request.epoch->partitions[request.partition],
    .before = before,
    .work_closed_through = {.value = through},
    .source_event_high_water = {.value = through},
    .through = {.value = through}
  };

  for (auto position = 1 + before.events_applied_through.value;
       position <= through; ++position) {
    batch.events.push_back(removed_event(request, position));
  }

  return batch;
}

struct scripted_continuous_source final {
  operation::metadata_continuous_source_result next =
    operation::metadata_continuous_source_pending {};
  std::optional<operation::metadata_continuous_failure> retain_failure;
  std::optional<std::size_t> fail_retain_call;
  std::vector<operation::metadata_continuous_position> retained;
  bool collection_pending = false;
  std::size_t advance_calls = 0;
  std::size_t retain_calls = 0;

  operation::metadata_continuous_source_result advance(
    const operation::validated::continuous_request&,
    const operation::metadata_continuous_position&,
    const std::stop_token)
  {
    ++advance_calls;

    return next;
  }

  operation::metadata_continuous_retention_result retain(
    const operation::validated::continuous_request&,
    const operation::metadata_continuous_position& position,
    const std::stop_token)
  {
    ++retain_calls;
    retained.push_back(position);

    if (retain_failure &&
        (!fail_retain_call || retain_calls == *fail_retain_call)) {
      return std::unexpected(*retain_failure);
    }

    return operation::metadata_continuous_retention {
      .collection_pending = collection_pending
    };
  }
};

struct scripted_continuous_target final {
  operation::metadata_continuous_position position;
  std::optional<operation::metadata_continuous_failure> observe_failure;
  std::optional<operation::metadata_continuous_failure> apply_failure;
  std::optional<operation::metadata_continuous_failure> quarantine_failure;
  std::optional<operation::metadata_continuous_position> applied_position;
  std::string quarantine_reason;
  std::size_t observe_calls = 0;
  std::size_t apply_calls = 0;
  std::size_t quarantine_calls = 0;

  operation::metadata_continuous_position_result observe(
    const operation::validated::continuous_request&,
    const std::stop_token)
  {
    ++observe_calls;

    if (observe_failure) {
      return std::unexpected(*observe_failure);
    }

    return position;
  }

  operation::metadata_continuous_position_result apply(
    const operation::validated::continuous_update& update,
    const std::stop_token)
  {
    const auto& batch = update.batch();

    ++apply_calls;

    if (apply_failure) {
      return std::unexpected(*apply_failure);
    }

    position = applied_position.value_or(operation::metadata_continuous_position {
      .work_closed_through = batch.work_closed_through,
      .events_applied_through = batch.through
    });

    return position;
  }

  operation::metadata_continuous_effect_result quarantine(
    const operation::validated::continuous_request&,
    const std::string& reason,
    const std::stop_token)
  {
    ++quarantine_calls;
    quarantine_reason = reason;

    if (quarantine_failure) {
      return std::unexpected(*quarantine_failure);
    }

    return {};
  }
};

static_assert(operation::metadata_continuous_source<
  scripted_continuous_source>);
static_assert(operation::metadata_continuous_target<
  scripted_continuous_target>);

TEST_CASE("SALad continuous convergence values have canonical displays",
          "[rgw][salad][continuous][display]")
{
  const auto request = continuous_request();
  const auto standard = std::format("{}", request);

  CHECK(standard == fmt::format("{}", request));
  CHECK(std::string::npos != standard.find("metadata_continuous_request{"));
  CHECK(std::string::npos != standard.find("role=authoritative"));

  const auto checked = operation::validated::continuous_request::from(
    request);
  const auto update = operation::validated::continuous_update::from(
    checked, event_batch(request, {}, 1));
  const auto displayed_update = fmt::format("{}", update);

  CHECK(std::string::npos != displayed_update.find(
          "metadata_continuous_update{"));
  CHECK(std::string::npos != displayed_update.find(
          "metadata_capture_event_record{"));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_continuous_status>(255)));
}

TEST_CASE("SALad continuous convergence advances bounded committed progress",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  const operation::metadata_continuous_position initial {
    .work_closed_through = {.value = 2},
    .events_applied_through = {.value = 2}
  };
  scripted_continuous_source source {
    .next = event_batch(request, initial, 4)
  };
  scripted_continuous_target target {
    .position = initial,
    .applied_position = operation::metadata_continuous_position {
      .work_closed_through = {.value = 4},
      .events_applied_through = {.value = 3}
    }
  };
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::advanced == result->status);
  CHECK(target.position == result->position);
  CHECK(1 == result->events_covered);
  REQUIRE(2 == source.retained.size());
  CHECK(initial == source.retained.front());
  CHECK(target.position == source.retained.back());
}

TEST_CASE("SALad continuous batches belong to their source bucket",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  auto batch = event_batch(request, {}, 1);
  auto foreign_bucket = request.epoch->bucket;
  foreign_bucket.instance = "another-instance";
  auto& change = batch.events.front().event.changes.front();
  change.object.bucket = foreign_bucket;
  std::get<operation::metadata_source_listing_removed>(
    change.exact.front()).version.object.bucket = foreign_bucket;

  CHECK_THROWS_AS(
    operation::validate_metadata_continuous_batch(request, batch),
    std::invalid_argument);
}

TEST_CASE("SALad validated continuous values sever mutable aliases",
          "[rgw][salad][continuous][validation]")
{
  auto request = continuous_request();
  auto batch = event_batch(request, {}, 1);
  const auto checked = operation::validated::continuous_request::from(
    request);
  const auto update = operation::validated::continuous_update::from(
    checked, batch);
  request.generation.capture.name = "altered-generation";
  batch.events.clear();

  CHECK("generation-a" == checked.get().generation.capture.name);
  CHECK(checked.get() == update.request());
  CHECK_FALSE(std::empty(update.batch().events));
}

TEST_CASE("SALad continuous convergence first recovers durable retention",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  const operation::metadata_continuous_position committed {
    .work_closed_through = {.value = 7},
    .events_applied_through = {.value = 6}
  };
  scripted_continuous_source source;
  scripted_continuous_target target {.position = committed};
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::source_pending ==
        result->status);
  REQUIRE(1 == source.retained.size());
  CHECK(committed == source.retained.front());
  CHECK(1 == source.advance_calls);
  CHECK(0 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence avoids synchronized target writes",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  const operation::metadata_continuous_position synchronized {
    .work_closed_through = {.value = 7},
    .events_applied_through = {.value = 6}
  };
  scripted_continuous_source source {
    .next = operation::metadata_continuous_batch {
      .partition = request.epoch->partitions[request.partition],
      .before = synchronized,
      .work_closed_through = synchronized.work_closed_through,
      .source_event_high_water = synchronized.events_applied_through,
      .through = synchronized.events_applied_through
    }
  };
  scripted_continuous_target target {.position = synchronized};
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::synchronized == result->status);
  CHECK(synchronized == result->position);
  CHECK(0 == target.apply_calls);
  REQUIRE(1 == source.retained.size());
  CHECK(synchronized == source.retained.front());
}

TEST_CASE("SALad continuous convergence exposes bounded collection backlog",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  const operation::metadata_continuous_position synchronized {
    .work_closed_through = {.value = 7},
    .events_applied_through = {.value = 6}
  };
  scripted_continuous_source source {
    .next = operation::metadata_continuous_batch {
      .partition = request.epoch->partitions[request.partition],
      .before = synchronized,
      .work_closed_through = synchronized.work_closed_through,
      .source_event_high_water = synchronized.events_applied_through,
      .through = synchronized.events_applied_through
    },
    .collection_pending = true
  };
  scripted_continuous_target target {.position = synchronized};
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::source_pending ==
        result->status);
  CHECK(0 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence reports cleanup after applying",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = event_batch(request, {}, 1),
    .collection_pending = true
  };
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::source_pending ==
        result->status);
  CHECK(1 == target.apply_calls);
  CHECK(operation::metadata_source_event_position {.value = 1} ==
        result->position.events_applied_through);
}

TEST_CASE("SALad continuous convergence quarantines invalidated source",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = std::unexpected(failure(
      operation::metadata_continuous_failure_kind::source_invalidated,
      "native source was invalidated"))
  };
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::quarantined == result->status);
  CHECK(1 == target.quarantine_calls);
  CHECK("native source was invalidated" == target.quarantine_reason);
  CHECK(0 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence quarantines invalid initial retention",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .retain_failure = failure(
      operation::metadata_continuous_failure_kind::source_invalidated,
      "native retention was invalidated")
  };
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::quarantined == result->status);
  CHECK(1 == target.quarantine_calls);
  CHECK("native retention was invalidated" == target.quarantine_reason);
  CHECK(0 == source.advance_calls);
  CHECK(0 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence quarantines invalid final retention",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = event_batch(request, {}, 1),
    .retain_failure = failure(
      operation::metadata_continuous_failure_kind::source_invalidated,
      "native retention was invalidated"),
    .fail_retain_call = 2
  };
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::quarantined == result->status);
  CHECK(target.position == result->position);
  CHECK(1 == target.quarantine_calls);
  CHECK("native retention was invalidated" == target.quarantine_reason);
  CHECK(1 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence quarantines ineligible projection",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = event_batch(request, {}, 1)
  };
  scripted_continuous_target target {
    .apply_failure = failure(
      operation::metadata_continuous_failure_kind::projection_ineligible,
      "event is too large")
  };
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(operation::metadata_continuous_status::quarantined == result->status);
  CHECK("event is too large" == target.quarantine_reason);
  CHECK(1 == target.apply_calls);
  CHECK(1 == source.retained.size());
}

TEST_CASE("SALad continuous convergence retains only known FDB commits",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = event_batch(request, {}, 1)
  };
  scripted_continuous_target target {
    .apply_failure = failure(
      operation::metadata_continuous_failure_kind::target_unavailable)
  };
  operation::basic_metadata_continuous_service service {source, target};

  const auto result = service.advance(request);

  REQUIRE_FALSE(result);
  CHECK(operation::metadata_continuous_failure_kind::target_unavailable ==
        result.error().kind);
  REQUIRE(1 == source.retained.size());
  CHECK(operation::metadata_continuous_position {} == source.retained.front());
}

TEST_CASE("SALad continuous convergence preserves uncertain target progress",
          "[rgw][salad][continuous]")
{
  for (const auto kind : {operation::metadata_continuous_failure_kind::outcome_unknown,
                          operation::metadata_continuous_failure_kind::may_complete_later}) {
    const auto request = continuous_request();
    scripted_continuous_source source {.next = event_batch(request, {}, 1)};
    scripted_continuous_target target {.apply_failure = failure(kind)};
    operation::basic_metadata_continuous_service service {source, target};

    const auto uncertain = service.advance(request);
    REQUIRE_FALSE(uncertain);
    CHECK(uncertain.error().kind == kind);
    CHECK(target.quarantine_calls == 0);
    REQUIRE(source.retained.size() == 1);
    CHECK(source.retained.front() == operation::metadata_continuous_position {});

    // The next call must observe durable target progress before asking the source
    // to retain or apply more work. Model an operation whose reply was lost.
    target.position = {.work_closed_through = {.value = 1}, .events_applied_through = {.value = 1}};
    target.apply_failure.reset();
    source.next = operation::metadata_continuous_source_pending {};
    REQUIRE(service.advance(request));
    CHECK(target.observe_calls == 2);
    CHECK(target.apply_calls == 1);
    CHECK(source.retained.back() == target.position);
  }
}

TEST_CASE("SALad continuous convergence recovers a committed retention gap",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  scripted_continuous_source source {
    .next = event_batch(request, {}, 1),
    .retain_failure = failure(
      operation::metadata_continuous_failure_kind::source_unavailable),
    .fail_retain_call = 2
  };
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto interrupted = service.advance(request);

  REQUIRE_FALSE(interrupted);
  CHECK(operation::metadata_continuous_failure_kind::source_unavailable ==
        interrupted.error().kind);
  CHECK(operation::metadata_source_event_position {.value = 1} ==
        target.position.events_applied_through);
  REQUIRE(2 == source.retained.size());

  source.retain_failure.reset();
  source.next = event_batch(request, target.position, 1);
  const auto recovered = service.advance(request);

  REQUIRE(recovered);
  CHECK(operation::metadata_continuous_status::synchronized ==
        recovered->status);
  REQUIRE(3 == source.retained.size());
  CHECK(target.position == source.retained.back());
  CHECK(1 == target.apply_calls);
}

TEST_CASE("SALad continuous convergence rejects malformed backend progress",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  auto batch = event_batch(request, {}, 1);
  batch.events.front().position.value = 2;
  scripted_continuous_source source {.next = std::move(batch)};
  scripted_continuous_target target;
  operation::basic_metadata_continuous_service service {source, target};

  const auto malformed_batch = service.advance(request);

  REQUIRE_FALSE(malformed_batch);
  CHECK(operation::metadata_continuous_failure_kind::malformed_state ==
        malformed_batch.error().kind);
  CHECK(0 == target.apply_calls);

  target.position = {
    .work_closed_through = {.value = 1},
    .events_applied_through = {.value = 1}
  };
  source.next = event_batch(request, {}, 1);

  const auto wrong_origin = service.advance(request);

  REQUIRE_FALSE(wrong_origin);
  CHECK(operation::metadata_continuous_failure_kind::malformed_state ==
        wrong_origin.error().kind);
  CHECK(0 == target.apply_calls);

  source.next = event_batch(request, target.position, 2);
  target.applied_position = operation::metadata_continuous_position {};

  const auto regressed = service.advance(request);

  REQUIRE_FALSE(regressed);
  CHECK(operation::metadata_continuous_failure_kind::malformed_state ==
        regressed.error().kind);
}

TEST_CASE("SALad validated source epochs reject unsupported durable state",
          "[rgw][salad][continuous]")
{
  const auto request = continuous_request();
  auto unsupported_epoch = *request.epoch;
  unsupported_epoch.schema_version = 0;

  CHECK_THROWS_AS(
    operation::validated::source_epoch::from(unsupported_epoch),
    std::runtime_error);
}



} // namespace
