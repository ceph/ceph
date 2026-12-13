// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_convergence_service.h"
#include "codec/zpp.h"
#include "render/metadata_convergence_service.h"

#include <cstddef>
#include <cstdint>
#include <format>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

static_assert(datum::serializable<operation::metadata_convergence_request> &&
              render::displayable<operation::metadata_convergence_request>);
static_assert(render::displayable<operation::metadata_activation_witness>);
static_assert(!datum::serializable<operation::metadata_activation_witness>);
static_assert(render::displayable<operation::metadata_convergence_work>);
static_assert(!datum::serializable<operation::metadata_convergence_work>);
static_assert(render::displayable<operation::metadata_convergence_capturing>);
static_assert(!datum::serializable<
                operation::metadata_convergence_capturing>);
static_assert(render::displayable<
                operation::metadata_convergence_materializing>);
static_assert(!datum::serializable<
                operation::metadata_convergence_materializing>);
static_assert(render::displayable<operation::metadata_convergence_verifying>);
static_assert(!datum::serializable<
                operation::metadata_convergence_verifying>);
static_assert(render::displayable<
                operation::metadata_convergence_activation_pending>);
static_assert(!datum::serializable<
                operation::metadata_convergence_activation_pending>);
static_assert(render::displayable<operation::metadata_convergence_active>);
static_assert(!datum::serializable<operation::metadata_convergence_active>);
static_assert(render::displayable<
                operation::metadata_convergence_quarantined>);
static_assert(!datum::serializable<
                operation::metadata_convergence_quarantined>);
static_assert(render::displayable<operation::metadata_convergence_releasing>);
static_assert(!datum::serializable<
                operation::metadata_convergence_releasing>);
static_assert(render::displayable<operation::metadata_convergence_retired>);
static_assert(!datum::serializable<operation::metadata_convergence_retired>);
static_assert(render::displayable<operation::metadata_convergence_progress>);
static_assert(!datum::serializable<operation::metadata_convergence_progress>);
static_assert(render::displayable<operation::metadata_generation_failure>);
static_assert(!datum::serializable<operation::metadata_generation_failure>);
static_assert(render::displayable<
                operation::metadata_convergence_request_failure>);
static_assert(!datum::serializable<
                operation::metadata_convergence_request_failure>);

namespace {

constexpr data::bucket_identity convergence_bucket()
{
  return {
    .tenant = "tenant",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

constexpr data::metadata_source_scope convergence_scope()
{
  return {
    .cluster_fsid = "cluster-a",
    .zone_id = "zone-a"
  };
}

constexpr operation::metadata_capture_name convergence_capture()
{
  return {
    .scope = convergence_scope(),
    .bucket = convergence_bucket(),
    .name = "generation-17"
  };
}

operation::metadata_capture_ready convergence_capture_ready()
{
  const auto partition = operation::metadata_source_epoch_partition {
    .object = ".dir.bucket-instance"
  };
  auto epoch = operation::validated::source_epoch::from(
    operation::metadata_source_epoch {
      .scope = convergence_scope(),
      .epoch = "epoch-7",
      .bucket = convergence_bucket(),
      .bucket_marker = "bucket-marker",
      .bucket_instance_revision = {
        .version = 7,
        .tag = "bucket-version"
      },
      .placement_configuration_revision = {
        .version = 4,
        .tag = "placement-version"
      },
      .index_generation = 3,
      .index = {
        .kind = data::bucket_index_kind::normal,
        .shards = 1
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
      .partitions = {partition}
    });
  auto frontier = operation::metadata_source_frontier {
    .token = convergence_capture().name,
    .cut = convergence_capture().name,
    .source_epoch = epoch->epoch,
    .partitions = {
      {
        .partition = partition,
        .baseline_pages = 1
      }
    }
  };

  return {
    .frontier = operation::validated::source_frontier::from(
      epoch, frontier)
  };
}

TEST_CASE("SALad convergence values have canonical displays",
          "[rgw][salad][convergence-service][display]")
{
  const auto request = operation::metadata_convergence_request {
    .capture = convergence_capture(),
    .role = operation::metadata_activation_role::authoritative
  };
  const auto standard = std::format("{}", request);

  CHECK(standard == fmt::format("{}", request));
  CHECK(std::string::npos != standard.find("metadata_convergence_request{"));
  CHECK(std::string::npos != standard.find("role=authoritative"));

  const auto ready = convergence_capture_ready();
  const auto witness = operation::metadata_activation_witness {
    .capture = convergence_capture(),
    .role = operation::metadata_activation_role::authoritative,
    .frontier = ready.frontier
  };
  const auto active = operation::metadata_convergence_progress {
    .state = operation::metadata_convergence_active {
      .witness = witness
    }
  };
  const auto displayed_active = fmt::format("{}", active);

  CHECK(std::string::npos != displayed_active.find(
          "metadata_convergence_active{"));
  CHECK(std::string::npos != displayed_active.find(
          "metadata_source_frontier{"));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_activation_role>(255)));
}

operation::metadata_capture_progress capture_progress(
  operation::metadata_capture_state state)
{
  return {.state = std::move(state)};
}

struct scripted_capture_service final {
  operation::metadata_capture_result advance_result = capture_progress(
    operation::metadata_capture_working {});
  operation::metadata_capture_validation_result validation_result =
    operation::metadata_capture_ineligible {
      .reason = "validation was not scripted"
    };
  operation::metadata_capture_result release_result = capture_progress(
    operation::metadata_capture_retired {});
  std::size_t advance_calls = 0;
  std::size_t validation_calls = 0;
  std::size_t release_calls = 0;

  operation::metadata_capture_result advance(
    const operation::metadata_capture_name&,
    const std::stop_token = {})
  {
    ++advance_calls;

    return advance_result;
  }

  operation::metadata_capture_validation_result validate(
    const operation::metadata_capture_name&,
    const std::stop_token = {})
  {
    ++validation_calls;

    return validation_result;
  }

  operation::metadata_capture_result release(
    const operation::metadata_capture_name&,
    const std::stop_token = {})
  {
    ++release_calls;

    return release_result;
  }

  operation::metadata_capture_baseline_page_result read_baseline_page(
    const operation::metadata_capture_name&,
    const std::uint32_t,
    const std::uint64_t)
  {
    return std::unexpected(operation::metadata_capture_failure {});
  }

  operation::metadata_capture_event_page_result read_event_page(
    const operation::metadata_capture_name&,
    const std::uint32_t,
    const std::uint64_t)
  {
    return std::unexpected(operation::metadata_capture_failure {});
  }
};

struct scripted_generation_target final {
  operation::metadata_generation_result advance_result =
    operation::metadata_convergence_materializing {};
  operation::metadata_generation_result release_result =
    operation::metadata_convergence_retired {};
  std::optional<operation::metadata_activation_witness> witness;
  std::string quarantine_reason;
  std::size_t advance_calls = 0;
  std::size_t activation_calls = 0;
  std::size_t quarantine_calls = 0;
  std::size_t release_calls = 0;
  bool return_malformed_activation = false;
  bool return_malformed_quarantine = false;

  operation::metadata_generation_result advance(
    const operation::metadata_convergence_request&,
    const operation::metadata_capture_ready&,
    scripted_capture_service&,
    const std::stop_token)
  {
    ++advance_calls;

    return advance_result;
  }

  operation::metadata_generation_result activate(
    const operation::metadata_activation_witness& activated,
    const std::stop_token)
  {
    ++activation_calls;
    witness = activated;

    if (return_malformed_activation) {
      return operation::metadata_convergence_activation_pending {};
    }

    return operation::metadata_convergence_active {
      .witness = activated
    };
  }

  operation::metadata_generation_result quarantine(
    const operation::metadata_convergence_request&,
    const std::string& reason,
    const std::stop_token)
  {
    ++quarantine_calls;
    quarantine_reason = reason;

    if (return_malformed_quarantine) {
      return operation::metadata_convergence_materializing {};
    }

    return operation::metadata_convergence_quarantined {
      .reason = reason
    };
  }

  operation::metadata_generation_result release(
    const operation::metadata_convergence_request&,
    const std::stop_token)
  {
    ++release_calls;

    return release_result;
  }
};

static_assert(operation::metadata_capture_service<scripted_capture_service>);
static_assert(operation::metadata_generation_target_for<
  scripted_generation_target, scripted_capture_service>);

TEST_CASE("SALad convergence owns capture and target progression",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  const auto capturing = service.advance(request);

  REQUIRE(capturing);
  CHECK(std::holds_alternative<operation::metadata_convergence_capturing>(
    capturing->state));
  CHECK(1 == captures.advance_calls);
  CHECK(0 == target.advance_calls);

  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  target.advance_result = operation::metadata_convergence_materializing {
    .work = {
      .completed_units = 3,
      .remaining_units = 5,
      .transaction_retries = 1
    }
  };

  const auto materializing = service.advance(request);

  REQUIRE(materializing);
  const auto *work =
    std::get_if<operation::metadata_convergence_materializing>(
      &materializing->state);
  REQUIRE(work);
  CHECK(3 == work->work.completed_units);
  CHECK(5 == work->work.remaining_units);
  CHECK(1 == work->work.transaction_retries);
  CHECK(1 == target.advance_calls);
  CHECK(0 == captures.validation_calls);
}

TEST_CASE("SALad convergence validates and binds activation evidence",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  captures.validation_result = ready;
  target.advance_result = operation::metadata_convergence_activation_pending {};
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  const auto result = service.advance(request);

  REQUIRE(result);
  REQUIRE(result->active());
  REQUIRE(target.witness);
  CHECK(request.capture == target.witness->capture);
  CHECK(operation::metadata_activation_role::shadow == target.witness->role);
  CHECK(ready.epoch() == target.witness->epoch());
  CHECK(ready.frontier == target.witness->frontier);
  CHECK(1 == captures.validation_calls);
  CHECK(1 == target.activation_calls);

  operation::validate_metadata_activation_witness(*target.witness);

  target.advance_result = operation::metadata_convergence_active {
    .witness = *target.witness
  };
  const auto reopened = service.advance(request);

  REQUIRE(reopened);
  CHECK(reopened->active());
  CHECK(2 == captures.validation_calls);
  CHECK(1 == target.activation_calls);
}

TEST_CASE("SALad convergence quarantines an ineligible source",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  captures.validation_result = operation::metadata_capture_ineligible {
    .reason = "native metadata authority changed"
  };
  target.advance_result = operation::metadata_convergence_activation_pending {};
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  const auto result = service.advance(request);

  REQUIRE(result);
  REQUIRE(result->quarantined());
  CHECK("native metadata authority changed" == target.quarantine_reason);
  CHECK(1 == target.quarantine_calls);
  CHECK(0 == target.activation_calls);
}

TEST_CASE("SALad convergence preserves component failures",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  captures.advance_result = std::unexpected(
    operation::metadata_capture_failure {
      .kind = operation::metadata_capture_failure_kind::source_unavailable,
      .reason = "RADOS unavailable"
    });

  const auto source_failure = service.advance(request);

  REQUIRE_FALSE(source_failure);
  const auto *source = std::get_if<operation::metadata_capture_failure>(
    &source_failure.error());
  REQUIRE(source);
  CHECK("RADOS unavailable" == source->reason);

  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  target.advance_result = std::unexpected(
    operation::metadata_generation_failure {
      .kind = operation::metadata_generation_failure_kind::target_unavailable,
      .reason = "FDB unavailable"
    });

  const auto target_failure = service.advance(request);

  REQUIRE_FALSE(target_failure);
  const auto *generation = std::get_if<operation::metadata_generation_failure>(
    &target_failure.error());
  REQUIRE(generation);
  CHECK(operation::metadata_generation_failure_kind::target_unavailable ==
        generation->kind);
  CHECK("FDB unavailable" == generation->reason);

  target.advance_result = std::unexpected(
    operation::metadata_generation_failure {
      .kind =
        operation::metadata_generation_failure_kind::transaction_retry_limit,
      .reason = "FDB retry limit"
    });

  const auto retry_limit = service.advance(request);

  REQUIRE_FALSE(retry_limit);
  const auto *retry = std::get_if<operation::metadata_generation_failure>(
    &retry_limit.error());
  REQUIRE(retry);
  CHECK(operation::metadata_generation_failure_kind::transaction_retry_limit ==
        retry->kind);

  for (const auto kind : {operation::metadata_generation_failure_kind::outcome_unknown,
                          operation::metadata_generation_failure_kind::may_complete_later}) {
    target.advance_result = std::unexpected(operation::metadata_generation_failure {
      .kind = kind, .reason = "target completion is uncertain"
    });
    const auto uncertain = service.advance(request);
    REQUIRE_FALSE(uncertain);
    CHECK(std::get<operation::metadata_generation_failure>(uncertain.error()).kind == kind);
    CHECK(target.quarantine_calls == 0);
  }
}

TEST_CASE("SALad convergence releases the target before source retention",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  target.release_result = operation::metadata_convergence_releasing {
    .work = {.remaining_units = 1}
  };

  const auto releasing_target = service.release(request);

  REQUIRE(releasing_target);
  CHECK(std::holds_alternative<operation::metadata_convergence_releasing>(
    releasing_target->state));
  CHECK(1 == target.release_calls);
  CHECK(0 == captures.release_calls);

  target.release_result = operation::metadata_convergence_retired {};
  captures.release_result = capture_progress(
    operation::metadata_capture_releasing {});

  const auto releasing_source = service.release(request);

  REQUIRE(releasing_source);
  CHECK(2 == target.release_calls);
  CHECK(1 == captures.release_calls);
  CHECK_FALSE(releasing_source->retired());

  captures.release_result = capture_progress(
    operation::metadata_capture_retired {});

  const auto retired = service.release(request);

  REQUIRE(retired);
  CHECK(retired->retired());
  CHECK(3 == target.release_calls);
  CHECK(2 == captures.release_calls);
}

TEST_CASE("SALad convergence accepts an explicit authoritative activation",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  captures.validation_result = ready;
  target.advance_result =
    operation::metadata_convergence_activation_pending {};
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture(),
    .role = operation::metadata_activation_role::authoritative
  };

  const auto result = service.advance(request);

  REQUIRE(result);
  CHECK(result->active());
  CHECK(1 == captures.advance_calls);
  CHECK(1 == target.advance_calls);
  CHECK(1 == target.activation_calls);
}

TEST_CASE("SALad convergence validates quarantine reasons",
          "[rgw][salad][convergence-service]")
{
  CHECK(operation::valid_metadata_quarantine_reason("source changed"));
  CHECK_FALSE(operation::valid_metadata_quarantine_reason(""));
  CHECK_FALSE(operation::valid_metadata_quarantine_reason(
    std::string {"invalid\0reason", 14}));
}

TEST_CASE("SALad convergence rejects contradictory target progress",
          "[rgw][salad][convergence-service]")
{
  scripted_capture_service captures;
  scripted_generation_target target;
  const auto ready = convergence_capture_ready();
  captures.advance_result = capture_progress(ready);
  captures.validation_result = ready;
  operation::basic_metadata_convergence_service service {captures, target};
  const operation::metadata_convergence_request request {
    .capture = convergence_capture()
  };

  SECTION("advance cannot report cleanup") {
    target.advance_result = operation::metadata_convergence_retired {};

    const auto result = service.advance(request);

    REQUIRE_FALSE(result);
    CHECK(std::holds_alternative<operation::metadata_generation_failure>(
      result.error()));
  }

  SECTION("activation must become active") {
    target.advance_result =
      operation::metadata_convergence_activation_pending {};
    target.return_malformed_activation = true;

    const auto result = service.advance(request);

    REQUIRE_FALSE(result);
    CHECK(std::holds_alternative<operation::metadata_generation_failure>(
      result.error()));
  }

  SECTION("quarantine must become quarantined") {
    captures.validation_result = operation::metadata_capture_ineligible {
      .reason = "source authority changed"
    };
    target.advance_result =
      operation::metadata_convergence_activation_pending {};
    target.return_malformed_quarantine = true;

    const auto result = service.advance(request);

    REQUIRE_FALSE(result);
    CHECK(std::holds_alternative<operation::metadata_generation_failure>(
      result.error()));
  }

  SECTION("release cannot report ordinary work") {
    target.release_result = operation::metadata_convergence_verifying {};

    const auto result = service.release(request);

    REQUIRE_FALSE(result);
    CHECK(std::holds_alternative<operation::metadata_generation_failure>(
      result.error()));
    CHECK(0 == captures.release_calls);
  }

  SECTION("capture release must report cleanup") {
    target.release_result = operation::metadata_convergence_retired {};
    captures.release_result = capture_progress(convergence_capture_ready());

    const auto result = service.release(request);

    REQUIRE_FALSE(result);
    const auto *failure = std::get_if<operation::metadata_capture_failure>(
      &result.error());
    REQUIRE(failure);
    CHECK(operation::metadata_capture_failure_kind::malformed_state ==
          failure->kind);
  }
}

} // namespace
