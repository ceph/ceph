// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "codec/zpp.h"
#include "render/metadata_projection_worker.h"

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
namespace worker = rgw::salad::worker;

static_assert(render::displayable<worker::metadata_projection_status>);
static_assert(!datum::serializable<worker::metadata_projection_status>);

namespace {

operation::metadata_capture_name capture_name()
{
  return {
    .scope = {
      .cluster_fsid = "cluster-a",
      .zone_id = "zone-a"
    },
    .bucket = {
      .tenant = "tenant",
      .name = "photos",
      .instance = "instance-a"
    },
    .name = "generation-a"
  };
}

operation::metadata_capture_ready capture_ready()
{
  const auto capture = capture_name();
  auto epoch = operation::validated::source_epoch::from(
    operation::metadata_source_epoch {
      .scope = capture.scope,
      .epoch = "epoch-a",
      .bucket = capture.bucket,
      .bucket_marker = "marker-a",
      .bucket_instance_revision = {
        .version = 3,
        .tag = "bucket-revision"
      },
      .placement_configuration_revision = {
        .version = 5,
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
  auto frontier = operation::metadata_source_frontier {
    .token = capture.name,
    .cut = capture.name,
    .source_epoch = epoch->epoch,
    .partitions = {
      {
        .partition = epoch->partitions.front(),
        .baseline_pages = 1
      }
    }
  };

  return {
    .frontier = operation::validated::source_frontier::from(
      epoch, frontier)
  };
}

operation::metadata_capture_progress capture_progress(
  operation::metadata_capture_state state)
{
  return {.state = std::move(state)};
}

struct worker_source final {
  operation::metadata_capture_ready ready = capture_ready();
  operation::metadata_capture_result capture_result =
    capture_progress(ready);
  operation::metadata_capture_result release_result = capture_progress(
    operation::metadata_capture_retired {});
  std::optional<operation::metadata_continuous_request> continuous_request;
  std::size_t capture_calls = 0;
  std::size_t continuous_calls = 0;
  std::size_t release_calls = 0;

  operation::metadata_capture_result advance(
    const operation::metadata_capture_name&,
    const std::stop_token = {})
  {
    ++capture_calls;

    return capture_result;
  }

  operation::metadata_continuous_source_result advance(
    const operation::validated::continuous_request& request,
    const operation::metadata_continuous_position&,
    const std::stop_token)
  {
    ++continuous_calls;
    continuous_request = request.get();

    return operation::metadata_continuous_source_pending {};
  }

  operation::metadata_continuous_retention_result retain(
    const operation::validated::continuous_request&,
    const operation::metadata_continuous_position&,
    const std::stop_token)
  {
    return operation::metadata_continuous_retention {};
  }

  operation::metadata_capture_validation_result validate(
    const operation::metadata_capture_name&,
    const std::stop_token = {})
  {
    return ready;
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

struct worker_target final {
  operation::metadata_continuous_position position;
  std::optional<operation::metadata_activation_witness> witness;
  std::size_t generation_calls = 0;
  std::size_t observation_calls = 0;
  std::size_t release_calls = 0;

  operation::metadata_generation_result advance(
    const operation::metadata_convergence_request&,
    const operation::metadata_capture_ready&,
    worker_source&,
    const std::stop_token)
  {
    ++generation_calls;

    return operation::metadata_convergence_activation_pending {};
  }

  operation::metadata_generation_result activate(
    const operation::metadata_activation_witness& activated,
    const std::stop_token)
  {
    witness = activated;

    return operation::metadata_convergence_active {
      .witness = activated
    };
  }

  operation::metadata_generation_result quarantine(
    const operation::metadata_convergence_request&,
    const std::string& reason,
    const std::stop_token)
  {
    return operation::metadata_convergence_quarantined {
      .reason = reason
    };
  }

  operation::metadata_continuous_effect_result quarantine(
    const operation::validated::continuous_request&,
    const std::string&,
    const std::stop_token)
  {
    return {};
  }

  operation::metadata_generation_result release(
    const operation::metadata_convergence_request&,
    const std::stop_token)
  {
    ++release_calls;

    return operation::metadata_convergence_retired {};
  }

  operation::metadata_continuous_position_result observe(
    const operation::validated::continuous_request&,
    const std::stop_token)
  {
    ++observation_calls;

    return position;
  }

  operation::metadata_continuous_position_result apply(
    const operation::validated::continuous_update&,
    const std::stop_token)
  {
    return position;
  }
};

static_assert(operation::metadata_capture_service<worker_source>);
static_assert(operation::metadata_continuous_source<worker_source>);
static_assert(operation::metadata_generation_target_for<
  worker_target, worker_source>);
static_assert(operation::metadata_continuous_target<worker_target>);

} // namespace

TEST_CASE("SALad projection worker status has a canonical display",
          "[rgw][salad][worker][display]")
{
  const auto status = worker::metadata_projection_status {
    .condition = worker::metadata_projection_condition::cleanup,
    .cleanup_pending = 3
  };
  const auto standard = std::format("{}", status);

  CHECK(standard == fmt::format("{}", status));
  CHECK("metadata_projection_status{condition=cleanup, cleanup_pending=3}" ==
        standard);
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<worker::metadata_projection_condition>(255)));
}

TEST_CASE("SALad worker advances generations and their active partitions",
          "[rgw][salad][worker]")
{
  worker_source source;
  worker_target target;
  worker::basic_metadata_projection_worker projection {source, target};
  const operation::metadata_convergence_request request {
    .capture = capture_name(),
    .role = operation::metadata_activation_role::authoritative
  };

  const auto generation = projection.advance_generation(request);

  REQUIRE(generation);
  REQUIRE(generation->active());
  REQUIRE(target.witness);
  CHECK(1 == source.capture_calls);
  CHECK(1 == target.generation_calls);

  const auto partition = projection.advance_partition(*target.witness, 0);

  REQUIRE(partition);
  CHECK(operation::metadata_continuous_status::source_pending ==
        partition->status);
  REQUIRE(source.continuous_request);
  CHECK(request == source.continuous_request->generation);
  CHECK(target.witness->epoch() == source.continuous_request->epoch);
  CHECK(0 == source.continuous_request->partition);
  CHECK(1 == target.observation_calls);
  CHECK(1 == source.continuous_calls);
}

TEST_CASE("SALad worker rejects work outside its activation witness",
          "[rgw][salad][worker]")
{
  worker_source source;
  worker_target target;
  worker::basic_metadata_projection_worker projection {source, target};
  const operation::metadata_convergence_request request {
    .capture = capture_name()
  };
  const auto generation = projection.advance_generation(request);

  REQUIRE(generation);
  REQUIRE(target.witness);

  const auto invalid = projection.advance_partition(*target.witness, 1);

  REQUIRE_FALSE(invalid);
  CHECK(operation::metadata_continuous_failure_kind::invalid_request ==
        invalid.error().kind);
  CHECK(0 == target.observation_calls);
  CHECK(0 == source.continuous_calls);
}

TEST_CASE("SALad worker delegates bounded generation release",
          "[rgw][salad][worker]")
{
  worker_source source;
  worker_target target;
  worker::basic_metadata_projection_worker projection {source, target};
  const operation::metadata_convergence_request request {
    .capture = capture_name()
  };

  const auto released = projection.release_generation(request);

  REQUIRE(released);
  CHECK(released->retired());
  CHECK(1 == target.release_calls);
  CHECK(1 == source.release_calls);
}
