// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#define CATCH_CONFIG_ENABLE_OPTIONAL_STRINGMAKER
#include <catch2/catch_session.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_predicate.hpp>

#include "salad/attachment/rados/catalog_authority_migration.h"
#include "salad/integration/libfdb_catalog_authority.h"
#include "salad/integration/libfdb_catalog_head.h"
#include "salad/integration/libfdb_catalog_listing.h"
#include "salad/integration/libfdb_catalog_mutation.h"
#include "salad/integration/libfdb_display.h"
#include "test_rgw_salad_fdb_listing_source.h"
#include "salad/integration/libfdb_metadata_projection.h"
#include "test_rgw_salad_kv_source.h"

#include "test_rgw_salad_live_data.h"
#include "test_rgw_salad_samples.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/detached.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <functional>
#include <iterator>
#include <latch>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace integration = rgw::salad::integration;
namespace salad_key = rgw::salad::key;
namespace live_demo = rgw::salad::test::live_demo;
namespace op = rgw::salad::operation;
namespace render = datum::render;
namespace samples = rgw::salad::test;
namespace lfdb = ceph::libfdb;

namespace {

lfdb::database_handle database_for_test()
{
  if (const auto cluster = std::getenv("SALAD_TEST_FDB_CLUSTER")) {
    return lfdb::create_database(lfdb::connection_source {std::filesystem::path {cluster}});
  }
  return lfdb::create_database();
}

auto system_error_is(const int code)
{
  return Catch::Matchers::Predicate<std::system_error>(
    [code](const auto& error) {
      return std::error_code {code, std::generic_category()} == error.code();
    }, "matching errno and generic category");
}

static_assert(integration::libfdb_metadata_projection_supports(
  integration::current_libfdb_metadata_projection_schema));
static_assert(
  std::move_constructible<integration::libfdb_object_listing_source>);

constexpr bool libfdb_reader_rejects_each_schema_mismatch()
{
  auto schema = integration::current_libfdb_metadata_projection_schema;

  ++schema.storage;
  if (integration::libfdb_metadata_projection_supports(schema)) {
    return false;
  }

  schema = integration::current_libfdb_metadata_projection_schema;
  ++schema.source;
  if (integration::libfdb_metadata_projection_supports(schema)) {
    return false;
  }

  schema = integration::current_libfdb_metadata_projection_schema;
  ++schema.projection;
  if (integration::libfdb_metadata_projection_supports(schema)) {
    return false;
  }

  schema = integration::current_libfdb_metadata_projection_schema;
  ++schema.frontier;

  return !integration::libfdb_metadata_projection_supports(schema);
}

static_assert(libfdb_reader_rejects_each_schema_mismatch());

static_assert(render::displayable<
                integration::libfdb_metadata_projection_schema>);
static_assert(!datum::serializable<
                integration::libfdb_metadata_projection_schema>);
static_assert(datum::serializable<
                integration::libfdb_metadata_projection_proof_header> &&
              render::displayable<
                integration::libfdb_metadata_projection_proof_header>);
static_assert(datum::serializable<
                integration::libfdb_metadata_projection_partition_proof> &&
              render::displayable<
                integration::libfdb_metadata_projection_partition_proof>);
static_assert(datum::serializable<
                integration::libfdb_metadata_projection_state> &&
              render::displayable<
                integration::libfdb_metadata_projection_state>);
static_assert(datum::serializable<
                integration::libfdb_active_metadata_projection> &&
              render::displayable<
                integration::libfdb_active_metadata_projection>);
static_assert(datum::serializable<
                integration::libfdb_catalog_mutation_receipt> &&
              render::displayable<
                integration::libfdb_catalog_mutation_receipt>);

TEST_CASE("SALad durable FDB records have canonical displays",
          "[rgw][salad][fdb][display]")
{
  const auto state = integration::libfdb_metadata_projection_state {
    .phase = integration::libfdb_metadata_projection_phase::comparing,
    .page_kind = integration::libfdb_metadata_projection_page_kind::event,
    .comparison_family =
      integration::libfdb_metadata_projection_family::current_head,
    .comparison_cursor = "cursor-a"
  };
  const auto standard = std::format("{}", state);

  CHECK(standard == fmt::format("{}", state));
  CHECK(std::string::npos != standard.find(
          "libfdb_metadata_projection_state{"));
  CHECK(std::string::npos != standard.find("phase=comparing"));
  CHECK(std::string::npos != standard.find("page_kind=event"));
  CHECK(std::string::npos != standard.find("comparison_family=current_head"));

  const auto proof = integration::libfdb_metadata_projection_proof_header {
    .source_epoch = "epoch-a",
    .partition_count = 2,
    .source_pages = 7
  };
  const auto displayed_proof = fmt::format("{}", proof);

  CHECK(std::string::npos != displayed_proof.find(
          "libfdb_metadata_projection_proof_header{"));
  CHECK(std::string::npos != displayed_proof.find("partition_count=2"));
  CHECK(std::string::npos != displayed_proof.find("source_pages=7"));

  const auto receipt = integration::libfdb_catalog_mutation_receipt {
    .generation = {11},
    .capture = "capture-a"
  };

  CHECK(std::string::npos != fmt::format("{}", receipt).find(
          "generation=catalog_authority_generation{value=11}"));
  CHECK("unknown(255)" == fmt::format(
          "{}",
          static_cast<integration::libfdb_metadata_projection_phase>(255)));
}

data::object_version_record listing_record_for(
  const data::bucket_identity& bucket,
  std::string name,
  const data::version_epoch epoch)
{
  return {
    .object = {
      .bucket = bucket,
      .name = std::move(name),
      .instance = "version-1"
    },
    .visibility = data::version_visibility::current,
    .kind = data::object_kind::normal,
    .exists = true,
    .listing = {
      .category = data::object_category::main,
      .size = 41,
      .accounted_size = 41,
      .owner = {
        .id = "owner-a",
        .display_name = "Owner A"
      },
      .etag = "etag-a",
      .content_type = "text/plain",
      .storage_class = "STANDARD"
    },
    .epoch = epoch
  };
}

class fdb_listing_fixture final {
  static constexpr auto write_batch_size = 500uz;

  lfdb::database_handle database = database_for_test();
  data::bucket_identity bucket_identity {
    .tenant = "salad-test",
    .name = "listing-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count()),
    .instance = "instance-a"
  };
  std::vector<data::object_version_record> listing_records;
  op::object_listing_kv_source memory_source;

 public:
  explicit fdb_listing_fixture(const data::object_count count)
  {
    const auto names = live_demo::generated_listing_objects(count);
    listing_records.reserve(std::size(names));
    memory_source.rows.reserve(2 * std::size(names));

    std::vector<std::pair<std::string, data::object_version_record>> writes;
    writes.reserve(2 * std::size(names));

    for (auto i = 0uz; i < std::size(names); ++i) {
      auto record = listing_record_for(bucket_identity, names[i], 1 + i);
      const auto current_key = op::object_listing_storage_key_for(
        op::object_listing_index::current, record);
      const auto version_key = op::object_listing_storage_key_for(
        op::object_listing_index::version, record);

      writes.emplace_back(std::string { datum::key::key_view(current_key) },
                          record);
      writes.emplace_back(std::string { datum::key::key_view(version_key) },
                          record);
      memory_source.rows.push_back(op::object_listing_kv_row_for(
        op::object_listing_index::current, record));
      memory_source.rows.push_back(op::object_listing_kv_row_for(
        op::object_listing_index::version, record));
      listing_records.push_back(std::move(record));
    }

    for (auto first = std::ranges::begin(writes);
         first != std::ranges::end(writes);) {
      const auto remaining = std::ranges::distance(first,
                                                   std::ranges::end(writes));
      const auto count = std::min(
        write_batch_size, static_cast<std::size_t>(remaining));
      const auto last = std::ranges::next(first, count);
      lfdb::set(database, first, last);
      first = last;
    }

    op::sort_object_listing_kv_rows(memory_source.rows);
  }

  ~fdb_listing_fixture()
  try
  {
    const auto prefix = salad_key::bucket_index_key_prefix(bucket_identity);
    lfdb::erase(database, lfdb::select(datum::key::key_view(prefix)));
  }
  catch (...) {
  }

  const data::bucket_identity& bucket() const noexcept
  {
    return bucket_identity;
  }

  const std::vector<data::object_version_record>& records() const noexcept
  {
    return listing_records;
  }

  op::object_listing_kv_source& memory() noexcept
  {
    return memory_source;
  }

  integration::libfdb_object_listing_source source() const
  {
    return integration::libfdb_object_listing_source {database};
  }
};

op::metadata_capture_failure projection_capture_failure(std::string reason)
{
  return {
    .kind = op::metadata_capture_failure_kind::not_ready,
    .reason = std::move(reason)
  };
}

op::metadata_source_object_change projection_change_for(
  const data::bucket_identity& bucket,
  std::string name)
{
  const auto version = listing_record_for(bucket, std::move(name), 17);
  auto listing = op::project_bucket_index_entry({
    .object = version.object,
    .epoch = version.epoch,
    .exists = version.exists,
    .visibility = version.visibility,
    .kind = version.kind,
    .listing = version.listing
  });

  if (!listing) {
    throw std::logic_error {"test listing did not project"};
  }

  auto metadata = data::object_metadata_record {
    .version = op::object_version_record_for(*listing),
    .storage = {
      .object = listing->object,
      .storage_version = {
        .pool = 11,
        .epoch = 19
      }
    }
  };
  auto head = op::project_object_metadata(std::move(metadata));

  if (!head) {
    throw std::logic_error {"test metadata did not project"};
  }

  const data::object_current_pointer current {
    .object = salad_key::name_of(listing->object),
    .current_instance = listing->object.instance,
    .kind = listing->kind,
    .epoch = listing->epoch
  };

  return {
    .object = current.object,
    .exact = {
      op::metadata_source_listing_projected {
        .listing = std::move(*listing)
      }
    },
    .current = op::metadata_source_current_projected {
      .current = current,
      .head = op::metadata_source_head_projected {
        .metadata = std::move(*head)
      }
    }
  };
}

struct sealed_projection_capture final {
  op::metadata_capture_name name;
  op::metadata_capture_ready ready;
  std::vector<op::metadata_capture_baseline_page> baseline_pages;
  std::vector<std::optional<op::metadata_capture_event_page>> event_pages;
  std::chrono::milliseconds baseline_read_delay;
  std::size_t baseline_reads = 0;
  std::size_t event_reads = 0;
  bool eligible = true;
  bool released = false;

  op::metadata_capture_result advance(
    const op::metadata_capture_name& requested,
    const std::stop_token cancellation = {})
  {
    if (cancellation.stop_requested()) {
      return std::unexpected(op::metadata_capture_failure {
        .kind = op::metadata_capture_failure_kind::cancelled,
        .reason = "test capture was cancelled"
      });
    }

    if (requested != name) {
      return std::unexpected(projection_capture_failure(
        "test capture name is unknown"));
    }

    if (released) {
      return op::metadata_capture_progress {
        .state = op::metadata_capture_retired {}
      };
    }

    return op::metadata_capture_progress {.state = ready};
  }

  op::metadata_capture_validation_result validate(
    const op::metadata_capture_name& requested,
    const std::stop_token cancellation = {})
  {
    if (cancellation.stop_requested()) {
      return std::unexpected(op::metadata_capture_failure {
        .kind = op::metadata_capture_failure_kind::cancelled,
        .reason = "test capture validation was cancelled"
      });
    }

    if (requested != name || released) {
      return std::unexpected(projection_capture_failure(
        "test capture is not available"));
    }

    if (!eligible) {
      return op::metadata_capture_ineligible {
        .reason = "source authority changed"
      };
    }

    return ready;
  }

  op::metadata_capture_result release(
    const op::metadata_capture_name& requested,
    const std::stop_token cancellation = {})
  {
    if (cancellation.stop_requested()) {
      return std::unexpected(op::metadata_capture_failure {
        .kind = op::metadata_capture_failure_kind::cancelled,
        .reason = "test capture release was cancelled"
      });
    }

    if (requested != name) {
      return std::unexpected(projection_capture_failure(
        "test capture name is unknown"));
    }

    released = true;

    return op::metadata_capture_progress {
      .state = op::metadata_capture_retired {}
    };
  }

  op::metadata_capture_baseline_page_result read_baseline_page(
    const op::metadata_capture_name& requested,
    const std::uint32_t partition,
    const std::uint64_t page)
  {
    ++baseline_reads;

    if (std::chrono::milliseconds::zero() < baseline_read_delay) {
      std::this_thread::sleep_for(baseline_read_delay);
    }

    if (requested != name || baseline_pages.size() <= partition ||
        0 != page || released) {
      return std::unexpected(projection_capture_failure(
        "test baseline page is not available"));
    }

    return baseline_pages[partition];
  }

  op::metadata_capture_event_page_result read_event_page(
    const op::metadata_capture_name& requested,
    const std::uint32_t partition,
    const std::uint64_t page)
  {
    ++event_reads;

    if (requested != name || event_pages.size() <= partition ||
        0 != page || !event_pages[partition] || released) {
      return std::unexpected(projection_capture_failure(
        "test event page is not available"));
    }

    return *event_pages[partition];
  }
};

sealed_projection_capture projection_capture_for(
  const data::bucket_identity& bucket,
  std::string generation,
  const bool include_removal = false,
  const std::uint32_t partition_count = 1)
{
  if (0 == partition_count) {
    throw std::logic_error {"test capture needs a partition"};
  }

  std::vector<op::metadata_source_epoch_partition> partitions;
  std::vector<op::metadata_source_partition_frontier> frontier_partitions;
  std::vector<op::metadata_capture_baseline_page> baseline_pages;
  std::vector<std::optional<op::metadata_capture_event_page>> event_pages;
  partitions.reserve(partition_count);
  frontier_partitions.reserve(partition_count);
  baseline_pages.reserve(partition_count);
  event_pages.reserve(partition_count);

  for (auto ordinal = std::uint32_t {0}; ordinal < partition_count;
       ++ordinal) {
    const op::metadata_source_epoch_partition partition {
      .ordinal = ordinal,
      .object = ".dir." + bucket.instance + "." + std::to_string(ordinal)
    };
    auto change = projection_change_for(
      bucket, "photos/" + std::to_string(ordinal) + ".jpg");
    auto frontier = op::metadata_source_partition_frontier {
      .partition = partition,
      .work_barrier = {.value = 1},
      .baseline_pages = 1,
      .baseline_records = 1
    };
    auto event = std::optional<op::metadata_capture_event_page> {};

    if (include_removal && 0 == ordinal) {
      const auto version = op::metadata_source_version_value_of(
        change.exact.front());
      frontier.event_upper = {.value = 1};
      frontier.event_pages = 1;
      frontier.event_records = 1;
      event = op::metadata_capture_event_page {
        .partition = partition,
        .through = {.value = 1},
        .events = {
          {
            .position = {.value = 1},
            .event = {
              .token = "remove-object",
              .changes = {
                {
                  .object = change.object,
                  .exact = {
                    op::metadata_source_listing_removed {
                      .version = version
                    }
                  },
                  .current = op::metadata_source_current_removed {}
                }
              }
            }
          }
        },
        .complete = true
      };
    }

    partitions.push_back(partition);
    frontier_partitions.push_back(frontier);
    baseline_pages.push_back({
      .partition = partition,
      .changes = {std::move(change)},
      .complete = true
    });
    event_pages.push_back(std::move(event));
  }

  auto epoch = op::validated::source_epoch::from(
    op::metadata_source_epoch {
      .scope = {
        .cluster_fsid = "cluster-a",
        .zone_id = "zone-a"
      },
      .epoch = "source-epoch",
      .bucket = bucket,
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
        .shards = partition_count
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
      .partitions = std::move(partitions)
    });
  auto frontier = op::metadata_source_frontier {
    .token = generation,
    .cut = generation,
    .source_epoch = epoch->epoch,
    .partitions = std::move(frontier_partitions)
  };

  auto checked_frontier = op::validated::source_frontier::from(
    epoch, frontier);

  for (const auto& page : baseline_pages) {
    op::validate_metadata_capture_baseline_page(page);
  }

  for (const auto& page : event_pages) {
    if (page) {
      op::validate_metadata_capture_event_page(*page);
    }
  }

  return {
    .name = {
      .scope = epoch->scope,
      .bucket = bucket,
      .name = std::move(generation)
    },
    .ready = {
      .frontier = checked_frontier
    },
    .baseline_pages = std::move(baseline_pages),
    .event_pages = std::move(event_pages)
  };
}

struct fdb_metadata_projection_fixture final {
  lfdb::database_handle database = database_for_test();
  std::string generation = "projection-" + std::to_string(
    std::chrono::steady_clock::now().time_since_epoch().count());
  data::bucket_identity bucket {
    .tenant = "salad-test",
    .name = "projection-" + generation,
    .instance = "instance-a"
  };
  sealed_projection_capture capture;

  explicit fdb_metadata_projection_fixture(
    const bool include_removal = false,
    const std::uint32_t partition_count = 1)
    : capture(projection_capture_for(
        bucket, generation, include_removal, partition_count))
  {}

  ~fdb_metadata_projection_fixture()
  try
  {
    const auto root = salad_key::metadata_projection_bucket_root(
      capture.name.scope, bucket);
    lfdb::erase(database, lfdb::select(datum::key::key_view(root)));
    const auto authority_root = salad_key::catalog_authority_backend_root(
      capture.name.scope, bucket);
    lfdb::erase(
      database, lfdb::select(datum::key::key_view(authority_root)));
  }
  catch (...) {
  }
};

static_assert(op::metadata_capture_service<sealed_projection_capture>);

bool read_projection_state(const lfdb::database_handle& database,
  const std::string_view key, integration::libfdb_metadata_projection_state& state)
{
  auto decode = [&state](const char* bytes, const std::size_t size) {
    integration::libfdb_metadata_projection_detail::projection_rows rows;
    rows(bytes, size);
    REQUIRE(rows.state);
    state = std::move(*rows.state);
  };
  return lfdb::get(database, key, decode);
}

auto read_catalog_receipt(fdb_metadata_projection_fixture& fixture)
{
  auto txn = lfdb::make_transaction(fixture.database);
  return integration::libfdb_catalog_authority_detail::read_active_receipt(
    txn, fixture.capture.name.scope, fixture.bucket);
}

void write_catalog_receipt(fdb_metadata_projection_fixture& fixture,
  const std::optional<op::prepared_catalog_generation>& receipt)
{
  integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
    auto record = integration::libfdb_catalog_authority_detail::read_activation(
      txn, fixture.capture.name.scope, fixture.bucket);
    integration::libfdb_catalog_authority_detail::write_activation(
      txn, fixture.capture.name.scope, fixture.bucket, record.active, receipt ? &*receipt : nullptr);

    if (!receipt) {
      lfdb::erase(txn, datum::key::key_view(salad_key::catalog_authority_backend_active_receipt_key(
        fixture.capture.name.scope, fixture.bucket)));
    }
  });
}

static_assert(op::metadata_generation_target_for<
  integration::libfdb_metadata_projection_target,
  sealed_projection_capture>);

op::catalog_authority_transition projection_authority_transition(
  const std::uint64_t identity = 41,
  const std::uint64_t source_generation = 0)
{
  return {
    .identity = {identity},
    .source_store = op::catalog_store_id_for<op::rados_catalog_store>(),
    .target_store = op::catalog_store_id_for<
      op::foundationdb_catalog_store>(),
    .source_generation = {source_generation},
    .target_generation = {1 + source_generation}
  };
}

void bind_projection_to_transition(
  fdb_metadata_projection_fixture& fixture,
  const op::catalog_authority_transition& transition)
{
  const auto capture = op::catalog_source_capture_for(
    fixture.capture.name.scope, fixture.bucket, transition);
  auto frontier = *fixture.capture.ready.frontier;
  frontier.token = capture.name;
  frontier.cut = capture.name;

  fixture.generation = capture.name;
  fixture.capture.name.name = capture.name;
  fixture.capture.ready.frontier =
    op::validated::source_frontier::from(
      fixture.capture.ready.epoch(), frontier);
}

void check_read_metrics(const op::read_source_metrics actual,
                        const op::read_source_metrics expected)
{
  CHECK(expected.scanned == actual.scanned);
  CHECK(expected.matched == actual.matched);
  CHECK(expected.backend_round_trips == actual.backend_round_trips);
  CHECK(expected.current_lookups == actual.current_lookups);
  CHECK(expected.version_lookups == actual.version_lookups);
  CHECK(expected.current_misses == actual.current_misses);
  CHECK(expected.version_misses == actual.version_misses);
}

op::read_source_metrics
require_matching_listing(fdb_listing_fixture& fixture,
                         const data::object_list_request& request)
{
  auto fdb = fixture.source();
  const auto expected = op::read_object_listing(fixture.memory(), request);
  const auto actual = op::read_object_listing(fdb, request);

  REQUIRE(std::ranges::equal(actual.objects, expected.objects));
  REQUIRE(std::ranges::equal(actual.common_prefixes, expected.common_prefixes));
  REQUIRE(actual.truncated == expected.truncated);
  REQUIRE(actual.next_marker == expected.next_marker);

  return fdb.object_listing_metrics();
}

void activate_projection(
  fdb_metadata_projection_fixture& fixture,
  const op::metadata_activation_role role =
    op::metadata_activation_role::shadow)
{
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name,
    .role = role
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};
  const auto maximum_steps =
    8uz + 4uz * std::size(
      fixture.capture.ready.epoch()->partitions);

  for (auto step = 0uz; step < maximum_steps; ++step) {
    const auto progress = service.advance(request);

    REQUIRE(progress);
    if (progress->active()) {
      return;
    }
  }

  FAIL("SALad test projection did not become active");
}

op::validated::continuous_update remove_first_projected_object(
  fdb_metadata_projection_fixture& fixture)
{
  const op::metadata_continuous_request request {
    .generation = {
      .capture = fixture.capture.name,
      .role = op::metadata_activation_role::authoritative
    },
    .epoch = fixture.capture.ready.epoch()
  };
  const auto checked_request =
    op::validated::continuous_request::from(request);
  integration::libfdb_metadata_projection_target target {fixture.database};
  const auto before = target.observe(checked_request, {});

  REQUIRE(before);

  const auto& original =
    fixture.capture.baseline_pages.front().changes.front();
  const auto version = op::metadata_source_version_value_of(
    original.exact.front());
  const op::metadata_continuous_batch batch {
    .partition = request.epoch->partitions.front(),
    .before = *before,
    .work_closed_through = {.value = 1},
    .source_event_high_water = {.value = 1},
    .through = {.value = 1},
    .events = {
      {
        .position = {.value = 1},
        .event = {
          .token = "remove-object",
          .changes = {
            {
              .object = original.object,
              .exact = {
                op::metadata_source_listing_removed {.version = version}
              },
              .current = op::metadata_source_current_removed {}
            }
          }
        }
      }
    }
  };

  return op::validated::continuous_update::from(checked_request, batch);
}

} // namespace

TEST_CASE("SALad raw FDB values survive point grouped and paged reads",
          "[rgw][salad][fdb]")
{
  auto txn = lfdb::make_transaction(database_for_test());
  constexpr std::array<std::uint8_t, 4> expected {0, 1, 255, 0};
  constexpr std::array<std::string_view, 2> keys {
    "salad-raw-value/0", "salad-raw-value/1"
  };
  lfdb::set(txn, keys[0], lfdb::preencoded(expected));
  lfdb::set(txn, keys[1], lfdb::preencoded(std::span<const std::uint8_t> {}));

  integration::libfdb_raw_value value;
  REQUIRE(lfdb::get(txn, keys[0], value));
  CHECK(std::ranges::equal(value.bytes, expected));
  REQUIRE(lfdb::get(txn, keys[1], value));
  CHECK(value.bytes.empty());

  auto [binary, empty] = lfdb::get_all<
    integration::libfdb_raw_value, integration::libfdb_raw_value>(txn, keys);
  REQUIRE(binary);
  REQUIRE(empty);
  CHECK(std::ranges::equal(binary->bytes, expected));
  CHECK(empty->bytes.empty());

  const auto rows = lfdb::scan<integration::libfdb_raw_value>(
    txn, lfdb::select {"salad-raw-value/"}, lfdb::page {2});
  REQUIRE(rows.size() == 2);
  CHECK_FALSE(rows.has_more);
  CHECK(std::ranges::equal(rows.rows[0].second.bytes, expected));
  CHECK(rows.rows[1].second.bytes.empty());
}

TEST_CASE("SALAD reconciles a committed write after an uncertain reply",
          "[rgw][salad][fdb][fdb-semantics]")
{
  for (const auto state : {lfdb::commit_status::unknown_result, lfdb::commit_status::unconfirmed}) {
    fdb_metadata_projection_fixture fixture;
    const auto key = salad_key::metadata_projection_generation_state_key(
      fixture.capture.name.scope, fixture.bucket, fixture.capture.name.name);
    auto txn = lfdb::make_transaction(fixture.database);
    auto bodies = 0;
    auto submissions = 0;
    auto decisions = 0;
    auto body = [&](auto& current) {
      ++bodies;
      lfdb::set(current, datum::key::key_view(key), bodies);
      return std::make_unique<int>(bodies);
    };
    auto lost_reply = [&](const auto& current) -> lfdb::transaction_result<void> {
      ++submissions;
      auto committed = lfdb::commit(current);
      REQUIRE(committed);
      auto status = committed->status;
      status.commit = state;
      const auto code = lfdb::make_error_code(lfdb::fdb_error_code::commit_unknown_result);
      status.first_unknown_commit_error = code;
      return std::unexpected(lfdb::transaction_failure<> {
        .cause = lfdb::fdb_error {code, {}},
        .phase = lfdb::transaction_phase::commit,
        .status = status
      });
    };
    auto policy = lfdb::retry_if {[&](const auto&) { ++decisions; return true; }};
    auto result = lfdb::detail::invoke_with_retry(txn, body, lost_reply, policy);
    REQUIRE_FALSE(result);
    CHECK(bodies == 1);
    CHECK(submissions == 1);
    CHECK(decisions == 0);
    CHECK_THROWS_AS(integration::libfdb_failure::take_result(std::move(result)),
                    integration::libfdb_failure::error);

    const auto reconciled = integration::libfdb_transaction_detail::transact(
      fixture.database, {}, [&](auto& current) {
        auto observed = 0;
        REQUIRE(lfdb::get(current, datum::key::key_view(key), observed));
        return observed;
      });
    CHECK(reconciled.value == 1);
    CHECK(reconciled.replay_count == 0);
  }
}

TEST_CASE("SALAD confirmed commit wins over a subsequent cancellation",
          "[rgw][salad][fdb][fdb-semantics]")
{
  fdb_metadata_projection_fixture fixture;
  std::stop_source cancellation;
  const integration::libfdb_transaction_detail::control budget {.stop = cancellation.get_token()};
  const auto key = salad_key::metadata_projection_generation_state_key(
    fixture.capture.name.scope, fixture.bucket, fixture.capture.name.name);
  auto txn = lfdb::make_transaction(fixture.database);
  auto body = [&](auto& current) {
    integration::libfdb_transaction_detail::check_control(budget);
    lfdb::set(current, datum::key::key_view(key), 42);
    integration::libfdb_transaction_detail::check_control(budget);
    return std::make_unique<int>(42);
  };
  auto commit_then_cancel = [&](const auto& current) {
    auto result = lfdb::commit(current);
    cancellation.request_stop();
    return result;
  };
  auto policy = lfdb::retry_if {[&](const auto&) {
    integration::libfdb_transaction_detail::check_control(budget);
    return true;
  }};
  auto result = integration::libfdb_failure::take_result(
    lfdb::detail::invoke_with_retry(txn, body, commit_then_cancel, policy));
  REQUIRE(result.value);
  CHECK(*result.value == 42);
  CHECK(result.status.commit == lfdb::commit_status::committed);
  CHECK(cancellation.stop_requested());
  auto stored = 0;
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(key), stored));
  CHECK(stored == 42);
}

TEST_CASE("SALAD keeps native failure evidence when request cancellation stops recovery",
          "[rgw][salad][fdb][fdb-semantics]")
{
  fdb_metadata_projection_fixture fixture;
  std::stop_source cancellation;
  const auto key = salad_key::metadata_projection_generation_state_key(
    fixture.capture.name.scope, fixture.bucket, fixture.capture.name.name);
  try {
    integration::libfdb_transaction_detail::transact(
      fixture.database, {.stop = cancellation.get_token()}, [&](auto& txn) {
        lfdb::set(txn, datum::key::key_view(key), 42);
        cancellation.request_stop();
        throw lfdb::libfdb_exception {lfdb::fdb_error_code::not_committed};
      });
    FAIL("cancelled recovery succeeded");
  } catch (const integration::libfdb_failure::error& error) {
    CHECK(error.code() == std::errc::operation_canceled);
    CHECK(error.details().status.commit == lfdb::commit_status::not_submitted);
    CHECK(error.details().phase == lfdb::transaction_phase::body);
    const auto& native = std::get<lfdb::fdb_error>(error.details().cause);
    CHECK(native.code == lfdb::fdb_error_code::not_committed);
    CHECK(std::holds_alternative<std::exception_ptr>(native.retry_error));
    CHECK(std::get<op::metadata_generation_failure>(
      integration::libfdb_metadata_projection_detail::fdb_failure(error).error()).kind ==
      op::metadata_generation_failure_kind::cancelled);
  }
  CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(key)));
}

TEST_CASE("SALad public metadata convergence reaches and retires FDB",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};
  std::optional<op::metadata_convergence_progress> active;

  for (auto step = 0uz; step < 10 && !active; ++step) {
    auto progress = service.advance(request);
    auto failure_reason = std::string {};

    if (!progress) {
      failure_reason = std::visit(
        [](const auto& failure) { return failure.reason; },
        progress.error());
    }

    CAPTURE(step, failure_reason);
    REQUIRE(progress);
    if (progress->active()) {
      active = std::move(*progress);
    }
  }

  REQUIRE(active);
  const auto& witness = std::get<op::metadata_convergence_active>(
    active->state).witness;
  CHECK(request.capture == witness.capture);
  CHECK(fixture.capture.ready.epoch() == witness.epoch());
  CHECK(fixture.capture.ready.frontier == witness.frontier);

  const auto& change = fixture.capture.baseline_pages.front().changes.front();
  const auto& current = std::get<op::metadata_source_current_projected>(
    *change.current);
  const auto version = op::metadata_source_version_value_of(
    change.exact.front());
  integration::libfdb_raw_value stored_exact;
  integration::libfdb_raw_value stored_current;
  integration::libfdb_raw_value stored_head;

  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_exact_listing_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation,
      version.object, version.epoch)),
    stored_exact));
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_current_listing_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation, change.object)),
    stored_current));
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_current_head_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation, change.object)),
    stored_head));
  CHECK(lfdb::to::convert(change.exact.front()) == stored_exact.bytes);
  CHECK(lfdb::to::convert(change.exact.front()) == stored_current.bytes);
  CHECK(lfdb::to::convert(current.head) == stored_head.bytes);

  const auto active_key =
    salad_key::metadata_projection_active_key(fixture.capture.name.scope, fixture.bucket);
  integration::libfdb_active_metadata_projection selected;
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(active_key),
    selected));
  CHECK(fixture.generation == selected.generation);

  integration::libfdb_metadata_projection_target reopened_target {
    fixture.database
  };
  op::basic_metadata_convergence_service reopened {
    fixture.capture, reopened_target
  };
  const auto resumed = reopened.advance(request);

  REQUIRE(resumed);
  CHECK(resumed->active());

  auto wrong_role = request;
  wrong_role.role = op::metadata_activation_role::authoritative;
  const auto rejected_release = reopened_target.release(wrong_role, {});

  REQUIRE_FALSE(rejected_release);
  REQUIRE(lfdb::key_exists(
    fixture.database, datum::key::key_view(active_key)));
  REQUIRE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket, fixture.generation))));

  lfdb::erase(fixture.database, datum::key::key_view(active_key));
  const auto inconsistent = reopened.advance(request);

  REQUIRE_FALSE(inconsistent);
  const auto *inconsistent_target =
    std::get_if<op::metadata_generation_failure>(&inconsistent.error());
  REQUIRE(inconsistent_target);
  CHECK(op::metadata_generation_failure_kind::malformed_state ==
        inconsistent_target->kind);

  lfdb::set(fixture.database, datum::key::key_view(active_key), selected);

  fixture.capture.eligible = false;
  const auto quarantined = reopened.advance(request);

  REQUIRE(quarantined);
  CHECK(quarantined->quarantined());
  CHECK_FALSE(lfdb::key_exists(
    fixture.database, datum::key::key_view(active_key)));

  const auto retired = reopened.release(request);

  REQUIRE(retired);
  CHECK(retired->retired());
  CHECK(fixture.capture.released);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket, fixture.generation))));
}

TEST_CASE("SALad continuous FDB projection applies and recognizes replay",
          "[rgw][salad][fdb][continuous]")
{
  fdb_metadata_projection_fixture fixture;
  activate_projection(
    fixture, op::metadata_activation_role::authoritative);

  integration::libfdb_metadata_projection_target target {fixture.database};
  const auto update = remove_first_projected_object(fixture);
  const auto& original =
    fixture.capture.baseline_pages.front().changes.front();
  const auto version = op::metadata_source_version_value_of(
    original.exact.front());

  const auto applied = target.apply(update, {});

  REQUIRE(applied);
  CHECK(op::metadata_source_work_position {.value = 1} ==
        applied->work_closed_through);
  CHECK(op::metadata_source_event_position {.value = 1} ==
        applied->events_applied_through);

  const auto replayed = target.apply(update, {});

  REQUIRE(replayed);
  CHECK(*applied == *replayed);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_exact_listing_key(
      fixture.capture.name.scope,
      fixture.bucket,
      fixture.generation,
      version.object,
      version.epoch))));
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_current_head_key(
      fixture.capture.name.scope,
      fixture.bucket,
      fixture.generation,
      original.object))));

  const auto request = op::validated::continuous_request::from(
    update.request());
  integration::libfdb_metadata_projection_target reopened {fixture.database};
  const auto recovered = reopened.observe(request, {});

  REQUIRE(recovered);
  CHECK(*applied == *recovered);
}

TEST_CASE("SALad continuous FDB projection serializes competing writers",
          "[rgw][salad][fdb][concurrency][continuous]")
{
  constexpr auto writer_count = 8uz;
  fdb_metadata_projection_fixture fixture;
  activate_projection(
    fixture, op::metadata_activation_role::authoritative);

  const auto update = remove_first_projected_object(fixture);
  std::array<op::metadata_continuous_position_result, writer_count> results;
  std::latch ready {writer_count};
  std::latch start {1};
  std::vector<std::jthread> writers;
  writers.reserve(writer_count);

  for (auto index = 0uz; index < writer_count; ++index) {
    writers.emplace_back(
      [&fixture, &update, &results, &ready, &start, index] {
        integration::libfdb_metadata_projection_target target {
          fixture.database
        };

        ready.count_down();
        start.wait();
        results[index] = target.apply(update, {});
      });
  }

  ready.wait();
  start.count_down();
  writers.clear();

  const op::metadata_continuous_position expected {
    .work_closed_through = {.value = 1},
    .events_applied_through = {.value = 1}
  };

  for (const auto& result : results) {
    REQUIRE(result);
    CHECK(expected == *result);
  }

  const auto request = op::validated::continuous_request::from(
    update.request());
  integration::libfdb_metadata_projection_target reopened {fixture.database};
  const auto recovered = reopened.observe(request, {});

  REQUIRE(recovered);
  CHECK(expected == *recovered);
}

TEST_CASE("SALad FDB convergence resumes through captured events",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture {true};
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  std::optional<op::metadata_convergence_progress> active;

  // Reconstructing the stateless front end between every bounded operation
  // exercises durable restart and lost-response recovery:
  for (auto step = 0uz; step < 12 && !active; ++step) {
    integration::libfdb_metadata_projection_target target {fixture.database};
    op::basic_metadata_convergence_service service {fixture.capture, target};
    auto progress = service.advance(request);

    REQUIRE(progress);
    if (progress->active()) {
      active = std::move(*progress);
    }
  }

  REQUIRE(active);
  CHECK(2 == fixture.capture.baseline_reads);
  CHECK(2 == fixture.capture.event_reads);

  const auto& change = fixture.capture.baseline_pages.front().changes.front();
  const auto version = op::metadata_source_version_value_of(
    change.exact.front());
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_exact_listing_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation,
      version.object, version.epoch))));
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_current_listing_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation, change.object))));
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_current_head_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation, change.object))));
}

TEST_CASE("SALad FDB convergence covers every capture partition",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture {false, 2};
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  std::optional<op::metadata_convergence_progress> active;

  for (auto step = 0uz; step < 12 && !active; ++step) {
    integration::libfdb_metadata_projection_target target {fixture.database};
    op::basic_metadata_convergence_service service {fixture.capture, target};
    auto progress = service.advance(request);

    REQUIRE(progress);
    if (progress->active()) {
      active = std::move(*progress);
    }
  }

  REQUIRE(active);
  CHECK(4 == fixture.capture.baseline_reads);
  CHECK(0 == fixture.capture.event_reads);

  for (auto partition = 0uz;
       partition < fixture.capture.baseline_pages.size(); ++partition) {
    const auto& change =
      fixture.capture.baseline_pages[partition].changes.front();
    const auto version = op::metadata_source_version_value_of(
      change.exact.front());

    CHECK(lfdb::key_exists(
      fixture.database,
      datum::key::key_view(
        salad_key::metadata_projection_exact_listing_key(
          fixture.capture.name.scope, fixture.bucket, fixture.generation,
          version.object, version.epoch))));
    CHECK(lfdb::key_exists(
      fixture.database,
      datum::key::key_view(
        salad_key::metadata_projection_generation_partition_proof_key(
          fixture.capture.name.scope, fixture.bucket, fixture.generation, partition))));
  }
}

TEST_CASE("SALad FDB authority prepares and fences one exact projection",
          "[rgw][salad][fdb][catalog-authority]")
{
  fdb_metadata_projection_fixture fixture;
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 16 && !revision; ++step) {
    revision = authority.copy_target(
      transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  CHECK(fixture.capture.name.name == revision->bytes);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(salad_key::metadata_projection_active_key(
      fixture.capture.name.scope, fixture.bucket))));

  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  CHECK(transition.target_generation == prepared.generation);
  CHECK(*revision == prepared.source_revision);
  CHECK(prepared.current_head);

  CHECK(prepared == authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7}));

  op::prepared_catalog_generation stored;
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(salad_key::catalog_authority_backend_prepared_key(
      fixture.capture.name.scope, fixture.bucket, transition.identity.value)),
    stored));
  CHECK(prepared == stored);

  auto wrong = prepared;
  wrong.source_revision.bytes += "-wrong";
  CHECK_THROWS_AS(
    authority.activate_target(
      transition, wrong, op::catalog_execution_epoch {7}),
    op::catalog_authority_contradiction);

  authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7});
  authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7});
  authority.confirm_active(
    transition.target_generation, op::catalog_execution_epoch {8});

  const auto reverse = projection_authority_transition(
    1 + transition.identity.value, transition.target_generation.value);
  CHECK(*revision == authority.source_revision(
    reverse, op::catalog_execution_epoch {8}));
  CHECK_THROWS_AS(
    authority.confirm_active(
      transition.target_generation, op::catalog_execution_epoch {7}),
    std::system_error);

  authority.disable_source(reverse, op::catalog_execution_epoch {9});
  authority.disable_source(reverse, op::catalog_execution_epoch {9});
  CHECK_THROWS_AS(
    authority.source_revision(reverse, op::catalog_execution_epoch {9}),
    op::catalog_authority_contradiction);
  authority.restore_source(reverse, op::catalog_execution_epoch {10});
  authority.restore_source(reverse, op::catalog_execution_epoch {10});
  authority.confirm_active(
    transition.target_generation, op::catalog_execution_epoch {10});
}

TEST_CASE("SALad FDB catalog listing follows one active generation",
          "[rgw][salad][fdb][catalog-authority][listing]")
{
  fdb_metadata_projection_fixture fixture {false, 2};
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  const integration::libfdb_transaction_detail::control control {
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}
  };
  integration::libfdb_catalog_listing_source source {
    fixture.database,
    fixture.capture.name.scope,
    op::catalog_authority_binding<op::foundationdb_catalog_store> {
      transition.target_generation
    },
    control
  };
  const auto fetch_page = [&source, &fixture] {
    return op::read_object_listing_page(source, {
      .bucket = fixture.bucket,
      .prefix = "photos/",
      .limit = 10
    });
  };

  CHECK_THROWS_AS(source.read_page({}), std::invalid_argument);
  CHECK_THROWS_AS(source.read_page({
    .bucket = fixture.bucket,
    .delimiter = "/",
    .order = data::listing_order::unordered
  }), std::invalid_argument);

  std::stop_source cancellation;
  cancellation.request_stop();
  auto cancelled_control = control;
  cancelled_control.stop = cancellation.get_token();
  integration::libfdb_catalog_listing_source cancelled {
    fixture.database, fixture.capture.name.scope,
    {transition.target_generation}, cancelled_control
  };
  CHECK_THROWS_MATCHES(
    cancelled.read_page({.bucket = fixture.bucket}),
    std::system_error, system_error_is(ECANCELED));

  auto expired_control = control;
  expired_control.deadline = std::chrono::steady_clock::now();
  integration::libfdb_catalog_listing_source expired {
    fixture.database, fixture.capture.name.scope,
    {transition.target_generation}, expired_control
  };
  CHECK_THROWS_MATCHES(
    expired.read_page({.bucket = fixture.bucket}),
    std::system_error, system_error_is(ETIMEDOUT));

  CHECK_THROWS_MATCHES(
    fetch_page(), std::system_error, system_error_is(ESTALE));

  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 20 && !revision; ++step) {
    revision = authority.copy_target(
      transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  REQUIRE(prepared.current_head);
  authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7});

  const auto page = fetch_page();
  CHECK(fixture.bucket == page.bucket);
  REQUIRE(2 == std::size(page.rows));
  CHECK("photos/0.jpg" == page.rows[0].name);
  CHECK("etag-a" == page.rows[0].etag);
  CHECK("STANDARD" == page.rows[0].storage_class);
  CHECK("owner-a" == page.rows[0].owner.id);
  CHECK(41 == page.rows[0].size);
  CHECK("photos/1.jpg" == page.rows[1].name);
  CHECK_FALSE(page.truncated);

  const auto& original = fixture.capture.baseline_pages.front().changes.front().exact.front();
  auto extra_metadata = std::get<op::metadata_source_listing_projected>(original);
  const auto listing_key = salad_key::metadata_projection_current_listing_key(
    fixture.capture.name.scope, fixture.bucket, fixture.capture.name.name,
    salad_key::name_of(extra_metadata.listing.object));
  extra_metadata.listing.listing.content_type = "image/jpeg";
  extra_metadata.listing.listing.user_data.assign(16'384, 'u');
  REQUIRE_FALSE(op::canonical_bucket_index_projection(extra_metadata.listing));
  lfdb::set(fixture.database, datum::key::key_view(listing_key),
    op::metadata_source_listing_state {std::move(extra_metadata)});
  const auto trusted_page = fetch_page();
  REQUIRE(2 == std::size(trusted_page.rows));
  CHECK("photos/0.jpg" == trusted_page.rows[0].name);
  CHECK("etag-a" == trusted_page.rows[0].etag);

  // Trusting decoded metadata does not bypass the durable value decoder.
  lfdb::set(fixture.database, datum::key::key_view(listing_key), std::uint8_t {7});
  CHECK_THROWS(fetch_page());
  lfdb::set(fixture.database, datum::key::key_view(listing_key), original);
  CHECK(2 == std::size(fetch_page().rows));

  auto first = source.read_page({.bucket = fixture.bucket, .limit = 1});
  REQUIRE(first.truncated);
  REQUIRE(1 == std::size(first.rows));
  const auto resumed = source.read_page({
    .bucket = fixture.bucket, .marker = first.next_marker, .limit = 1
  });
  REQUIRE(1 == std::size(resumed.rows));
  CHECK("photos/1.jpg" == resumed.rows.front().name);
  CHECK_FALSE(resumed.truncated);

  first = source.read_page({.bucket = fixture.bucket, .include_versions = true, .limit = 1});
  REQUIRE(first.truncated);
  first.next_marker.epoch.reset();
  const auto versions = source.read_page({
    .bucket = fixture.bucket, .marker = first.next_marker, .include_versions = true, .limit = 1
  });
  REQUIRE(1 == std::size(versions.rows));
  CHECK("photos/1.jpg" == versions.rows.front().name);

  CHECK_THROWS_MATCHES(
    source.read_page({
      .bucket = fixture.bucket,
      .marker = {
        .name = "photos/0.jpg",
        .instance = "missing-version",
        .exact_instance = true
      },
      .include_versions = true,
      .limit = 10
    }), std::system_error, system_error_is(EAGAIN));

  write_catalog_receipt(fixture, std::nullopt);

  CHECK_THROWS_MATCHES(
    fetch_page(), std::system_error, system_error_is(ESTALE));

  write_catalog_receipt(fixture, prepared);


  const auto reverse = projection_authority_transition(
    1 + transition.identity.value, transition.target_generation.value);
  authority.disable_source(reverse, op::catalog_execution_epoch {8});

  CHECK_THROWS_MATCHES(
    fetch_page(), std::system_error, system_error_is(ESTALE));
}

TEST_CASE("SALad FDB catalog HEAD follows its durable capability",
          "[rgw][salad][fdb][catalog-authority][head]")
{
  const auto data_pool = integration::data_pool_lookup::required;
  const auto metadata_only = integration::data_pool_lookup::deferred;
  fdb_metadata_projection_fixture fixture;
  auto& change = fixture.capture.baseline_pages.front().changes.front();
  auto& current = std::get<op::metadata_source_current_projected>(
    *change.current);
  auto& head = std::get<op::metadata_source_head_projected>(current.head);

  head.metadata.attrs.push_back({
    .name = "user.rgw.cksum",
    .value = { std::byte {0xC5} }
  });
  head.metadata.multipart_parts_count = 2;
  op::validate_metadata_capture_baseline_page(
    fixture.capture.baseline_pages.front());

  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  const integration::libfdb_transaction_detail::control control {
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}
  };
  integration::libfdb_catalog_head_source source {
    fixture.database,
    fixture.capture.name.scope,
    op::catalog_authority_binding<op::foundationdb_catalog_store> {
      transition.target_generation
    },
    control
  };
  const auto& object =
    fixture.capture.baseline_pages.front().changes.front().object;

  CHECK_THROWS_MATCHES(
    source.read(data_pool, object), std::system_error, system_error_is(ESTALE));
  CHECK_THROWS_MATCHES(
    source.placement(fixture.bucket), std::system_error, system_error_is(ESTALE));

  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 16 && !revision; ++step) {
    revision = authority.copy_target(
      transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  REQUIRE(prepared.current_head);
  authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7});

  const auto placement = source.placement(fixture.bucket);
  CHECK("bucket-marker" == placement.bucket_marker);
  REQUIRE(1 == placement.data_pools.size());
  CHECK(11 == placement.data_pools.front().id);
  CHECK(placement.accepts({
    .bucket_marker = placement.bucket_marker,
    .index_generation = placement.index_generation,
    .index = placement.index,
    .index_pool = {placement.index_pool.id, placement.index_pool.ns},
    .head_pool = {11, placement.data_pools.front().ns}
  }));

  const auto found = source.read(data_pool, object);
  REQUIRE(found.result);
  CHECK(found.result->found());
  REQUIRE(found.storage_pool);
  CHECK(11 == found.storage_pool->id);
  CHECK("default.rgw.buckets.data" == found.storage_pool->name);
  CHECK(object.name == found.result->metadata->version.object.name);
  REQUIRE(found.result->metadata->multipart_parts_count);
  CHECK(2 == *found.result->metadata->multipart_parts_count);
  CHECK(prepared.source_revision == found.projection_revision);

  const auto checksum = found.result->metadata->attrs.find("user.rgw.cksum");

  REQUIRE(std::end(found.result->metadata->attrs) != checksum);
  REQUIRE(1 == checksum->second.length());
  CHECK(0xC5 == static_cast<unsigned char>(checksum->second[0]));

  const auto attributes = source.read(metadata_only, object, found.projection_revision);
  REQUIRE(attributes.result);
  CHECK(attributes.result->found());
  CHECK_FALSE(attributes.storage_pool);

  const auto warm = source.read(data_pool, object, found.projection_revision);
  REQUIRE(warm.result);
  CHECK(warm.result->found());
  CHECK(prepared.source_revision == warm.projection_revision);

  const auto stale_hint = source.read(data_pool,
    object, op::catalog_revision {.bytes = "stale-projection"});
  REQUIRE(stale_hint.result);
  CHECK(stale_hint.result->found());
  CHECK(prepared.source_revision == stale_hint.projection_revision);

  CHECK_THROWS_AS(source.read(data_pool, object, op::catalog_revision {}), std::invalid_argument);

  auto absent_object = object;
  absent_object.name = "photos/missing.jpg";
  const auto absent = source.read(data_pool, absent_object);
  REQUIRE(absent.result);
  CHECK(op::object_metadata_status::current_missing == absent.result->status);
  CHECK_FALSE(absent.storage_pool);

  auto listing_only = prepared;
  listing_only.current_head = false;
  write_catalog_receipt(fixture, listing_only);

  const auto not_authoritative = source.read(data_pool,
    object, found.projection_revision);
  CHECK_FALSE(not_authoritative.result);
  CHECK(prepared.source_revision == not_authoritative.projection_revision);


  write_catalog_receipt(fixture, std::nullopt);
  CHECK_THROWS_MATCHES(
    source.read(data_pool, object, found.projection_revision), std::system_error, system_error_is(ESTALE));

  write_catalog_receipt(fixture, prepared);
  const auto head_key = salad_key::metadata_projection_current_head_key(
    fixture.capture.name.scope, fixture.bucket,
    fixture.capture.name.name, object);
  auto extra_metadata = head;
  extra_metadata.metadata.version.listing.content_type = "image/jpeg";
  REQUIRE_FALSE(op::canonical_object_metadata_projection(extra_metadata.metadata));
  lfdb::set(fixture.database, datum::key::key_view(head_key),
    op::metadata_source_head_state {std::move(extra_metadata)});
  const auto trusted = source.read(data_pool, object);
  REQUIRE(trusted.result);
  REQUIRE(trusted.result->found());
  CHECK("image/jpeg" == trusted.result->metadata->version.listing.content_type);

  lfdb::set(fixture.database, datum::key::key_view(head_key), std::uint8_t {7});
  CHECK_THROWS(source.read(data_pool, object));
  lfdb::set(fixture.database, datum::key::key_view(head_key), op::metadata_source_head_state {head});

  const auto version = op::metadata_source_version_value_of(
    fixture.capture.baseline_pages.front().changes.front().exact.front());
  const op::metadata_source_head_state fallback =
    op::metadata_source_head_fallback {
      .version = version,
      .reason = op::metadata_projection_rejection::manifest_object
    };
  lfdb::set(fixture.database, datum::key::key_view(head_key), fallback);

  CHECK_THROWS_AS(source.read(data_pool, object), std::runtime_error);

  auto unauthorized = head;
  unauthorized.metadata.storage.storage_version.pool = 99;
  lfdb::set(
    fixture.database, datum::key::key_view(head_key),
    op::metadata_source_head_state {std::move(unauthorized)});

  CHECK_THROWS_AS(source.read(data_pool, object), std::runtime_error);
  const auto attributes_without_pool = source.read(metadata_only, object);
  REQUIRE(attributes_without_pool.result);
  CHECK(attributes_without_pool.result->found());
  CHECK_FALSE(attributes_without_pool.storage_pool);

  integration::libfdb_catalog_head_source stale {
    fixture.database,
    fixture.capture.name.scope,
    op::catalog_authority_binding<op::foundationdb_catalog_store> {
      .generation = {
        .value = 1 + transition.target_generation.value
      }
    },
    control
  };
  CHECK_THROWS_MATCHES(
    stale.read(data_pool, object, found.projection_revision), std::system_error, system_error_is(ESTALE));
  CHECK_THROWS_MATCHES(
    stale.read(metadata_only, object, found.projection_revision), std::system_error, system_error_is(ESTALE));
}

TEST_CASE("SALAD combined catalog records preserve upgrades and revocation",
          "[rgw][salad][fdb][catalog-authority][combined]")
{
  namespace authority_detail = integration::libfdb_catalog_authority_detail;
  namespace projection_detail = integration::libfdb_metadata_projection_detail;
  fdb_metadata_projection_fixture fixture;
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket};
  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 16 && !revision; ++step) {
    revision = authority.copy_target(transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  const auto prepared = authority.prepare_target(transition, *revision, op::catalog_execution_epoch {7});
  authority.activate_target(transition, prepared, op::catalog_execution_epoch {7});
  const auto& capture = fixture.capture.name;
  const auto& object = fixture.capture.baseline_pages.front().changes.front().object;
  const auto active_key = salad_key::catalog_authority_backend_active_key(capture.scope, fixture.bucket);
  const auto receipt_key = salad_key::catalog_authority_backend_active_receipt_key(capture.scope, fixture.bucket);
  const auto state_key = salad_key::metadata_projection_generation_state_key(capture.scope, fixture.bucket, capture.name);
  const auto proof_key = salad_key::metadata_projection_generation_proof_header_key(capture.scope, fixture.bucket, capture.name);
  authority_detail::catalog_activation active;
  projection_detail::projection_rows rows;
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(active_key), active));
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(state_key), rows));
  REQUIRE(rows.state);
  REQUIRE(rows.proof);
  CHECK_FALSE(active.external_receipt);
  CHECK_FALSE(rows.external_proof);
  CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(receipt_key)));
  CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(proof_key)));
  integration::libfdb_catalog_head_source source {fixture.database, capture.scope,
    {.generation = transition.target_generation},
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}}};
  REQUIRE(source.read(integration::data_pool_lookup::deferred, object, *revision).result->found());

  SECTION("split records remain readable and promotion is atomic") {
    integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
      lfdb::set(txn, datum::key::key_view(active_key), active.active);
      lfdb::set(txn, datum::key::key_view(receipt_key), prepared);
      lfdb::set(txn, datum::key::key_view(state_key), *rows.state);
      lfdb::set(txn, datum::key::key_view(proof_key), *rows.proof);
    });
    REQUIRE(source.read(integration::data_pool_lookup::deferred, object, *revision).result->found());
    REQUIRE(lfdb::get(fixture.database, datum::key::key_view(active_key), active));
    CHECK(active.split_storage);
    auto old_writer = lfdb::make_transaction(fixture.database);
    authority_detail::active_catalog_generation old_active;
    REQUIRE(lfdb::get(old_writer, datum::key::key_view(active_key), old_active));
    const auto promote = [&](auto& txn) {
      std::ignore = authority_detail::read_activation(txn, capture.scope, fixture.bucket);
      std::ignore = projection_detail::read_projection_rows(txn, capture);
    };
    CHECK_THROWS_AS(integration::libfdb_transaction_detail::transact(
      fixture.database, {}, [&](auto& txn) {
        promote(txn);
        throw std::invalid_argument {"abort promotion"};
      }), std::invalid_argument);
    REQUIRE(lfdb::get(fixture.database, datum::key::key_view(active_key), active));
    CHECK(active.split_storage);
    CHECK(lfdb::key_exists(fixture.database, datum::key::key_view(proof_key)));
    integration::libfdb_transaction_detail::transact(fixture.database, {}, promote);
    REQUIRE(lfdb::get(fixture.database, datum::key::key_view(active_key), active));
    REQUIRE(lfdb::get(fixture.database, datum::key::key_view(state_key), rows));
    CHECK_FALSE(active.split_storage);
    CHECK_FALSE(rows.split_storage);
    CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(receipt_key)));
    CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(proof_key)));
    REQUIRE(source.read(integration::data_pool_lookup::deferred, object, *revision).result->found());
    lfdb::set(old_writer, datum::key::key_view(active_key), old_active);
    CHECK_FALSE(lfdb::commit(old_writer));
    CHECK_THROWS([&] {
      authority_detail::active_catalog_generation old_reader;
      REQUIRE(lfdb::get(fixture.database, datum::key::key_view(active_key), old_reader));
      op::validate_catalog_backend_generation(old_reader);
    }());
    REQUIRE(source.read(integration::data_pool_lookup::deferred, object, *revision).result->found());
  }

  SECTION("disable and restore retain the receipt") {
    authority.disable(op::catalog_execution_epoch {7});
    CHECK_THROWS_MATCHES(source.read(integration::data_pool_lookup::deferred, object, *revision), std::system_error, system_error_is(ESTALE));
    authority.restore_source(projection_authority_transition(42, transition.target_generation.value),
      op::catalog_execution_epoch {7});
    REQUIRE(source.read(integration::data_pool_lookup::deferred, object, *revision).result->found());
  }

  SECTION("quarantine and release invalidate a warm HEAD") {
    integration::libfdb_metadata_projection_target target {fixture.database};
    const op::metadata_convergence_request request {.capture = capture,
      .role = op::metadata_activation_role::advisory};
    REQUIRE(target.quarantine(request, "test quarantine", {}));
    CHECK_THROWS_AS(source.read(integration::data_pool_lookup::deferred, object, *revision), std::runtime_error);
    REQUIRE(target.release(request, {}));
    CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(state_key)));
    CHECK_THROWS_AS(source.read(integration::data_pool_lookup::deferred, object, *revision), std::runtime_error);
  }
}

TEST_CASE("SALAD paired values spill and coalesce at the FDB value limit",
          "[rgw][salad][fdb][combined][limits]")
{
  fdb_metadata_projection_fixture fixture;
  const auto root = salad_key::metadata_projection_bucket_root(fixture.capture.name.scope, fixture.bucket);
  const auto first_key = root / "paired-first";
  const auto second_key = root / "paired-second";
  const std::string first(60'000, 'a');
  const std::string second(60'000, 'b');
  integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
    integration::libfdb_value_detail::write_record_pair(txn, first_key, second_key, first, &second);
  });
  std::tuple<std::uint16_t, std::string, std::optional<std::string>> stored;
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(first_key), stored));
  CHECK(integration::libfdb_value_detail::paired_record_schema_version == std::get<0>(stored));
  CHECK(first == std::get<1>(stored));
  CHECK_FALSE(std::get<2>(stored));
  std::string external;
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(second_key), external));
  CHECK(second == external);
  const std::string smaller(1'000, 'c');
  integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
    integration::libfdb_value_detail::write_record_pair(txn, first_key, second_key, first, &smaller);
  });
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(first_key), stored));
  CHECK(smaller == std::get<2>(stored));
  CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(second_key)));
}

TEST_CASE("SALad FDB catalog mutation follows one active generation",
          "[rgw][salad][fdb][catalog-authority][mutation]")
{
  using replay = integration::libfdb_catalog_mutation_sink::replay_authority;

  fdb_metadata_projection_fixture fixture {false, 2};
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 20 && !revision; ++step) {
    revision = authority.copy_target(
      transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  REQUIRE(prepared.current_head);
  authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7});

  if (GENERATE(false, true)) {
    // Keep publication and replay admission valid for the earlier split records:
    integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
      const auto& capture = fixture.capture.name;
      auto active = integration::libfdb_catalog_authority_detail::read_activation(
        txn, capture.scope, fixture.bucket);
      auto rows = integration::libfdb_metadata_projection_detail::read_projection_rows(txn, capture);
      REQUIRE(rows.state);
      REQUIRE(rows.proof);
      lfdb::set(txn, datum::key::key_view(salad_key::catalog_authority_backend_active_key(
        capture.scope, fixture.bucket)), active.active);
      lfdb::set(txn, datum::key::key_view(salad_key::catalog_authority_backend_active_receipt_key(
        capture.scope, fixture.bucket)), prepared);
      lfdb::set(txn, datum::key::key_view(salad_key::metadata_projection_generation_state_key(
        capture.scope, fixture.bucket, capture.name)), *rows.state);
      lfdb::set(txn, datum::key::key_view(salad_key::metadata_projection_generation_proof_header_key(
        capture.scope, fixture.bucket, capture.name)), *rows.proof);
    });
  }

  const integration::libfdb_transaction_detail::control control {
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}
  };
  integration::libfdb_catalog_mutation_sink sink {
    fixture.database,
    fixture.capture.name.scope,
    fixture.bucket,
    op::catalog_authority_binding<op::foundationdb_catalog_store> {
      transition.target_generation
    },
    control
  };
  const auto initial_progress = sink.observe(
    fixture.capture.ready.epoch()->partitions.front());
  CHECK(fixture.capture.name.name == initial_progress.capture);
  CHECK(0 == initial_progress.applied_through.value);
  const auto& original =
    fixture.capture.baseline_pages.front().changes.front();
  const auto version = op::metadata_source_version_value_of(
    original.exact.front());
  const op::metadata_source_event removal {
    .token = "remove-first-object",
    .changes = {{
      .object = original.object,
      .exact = {
        op::metadata_source_listing_removed {.version = version}
      },
      .current = op::metadata_source_current_removed {}
    }}
  };
  const auto& partition =
    fixture.capture.ready.epoch()->partitions.front();
  const std::array removal_batch {
    op::metadata_capture_event_record {
      .position = {.value = 2},
      .event = removal
    }
  };

  auto misplaced = removal;
  misplaced.token = "remove-from-another-bucket";
  misplaced.changes.front().object.bucket.name = "another-bucket";
  auto& misplaced_version = std::get<op::metadata_source_listing_removed>(
    misplaced.changes.front().exact.front()).version;
  misplaced_version.object.bucket.name = "another-bucket";

  const std::array misplaced_batch {
    op::metadata_capture_event_record {
      .position = {.value = 1},
      .event = std::move(misplaced)
    }
  };

  CHECK_THROWS_AS(
    sink.apply(
      partition, misplaced_batch, misplaced_batch.front().position,
      misplaced_batch.front().event.token),
    std::invalid_argument);
  CHECK_THROWS_AS(
    sink.apply(
      partition, removal_batch, removal_batch.front().position,
      "another-token"),
    std::invalid_argument);

  const auto gap = sink.apply(
    partition, removal_batch, removal_batch.front().position, removal.token);
  CHECK(0 == gap.applied_through.value);
  const auto current_gap = sink.apply<replay::active_generation>(
    partition, removal_batch, removal_batch.front().position, removal.token);
  CHECK(gap.applied_through == current_gap.applied_through);

  auto prior = removal;
  prior.token = "prior-remove-first-object";
  const std::array catchup {
    op::metadata_capture_event_record {
      .position = {.value = 1},
      .event = std::move(prior)
    },
    removal_batch.front()
  };
  const auto applied = sink.apply<replay::active_generation>(
    partition, catchup, removal_batch.front().position, removal.token);
  CHECK(2 == applied.applied_through.value);
  const auto observed = sink.observe(partition);
  CHECK(applied.capture == observed.capture);
  CHECK(applied.applied_through == observed.applied_through);

  // Model a lost reply after application: reconciliation observes durable
  // progress, and the same event/token remains safe to submit again.
  for (const auto state : {lfdb::commit_status::unknown_result, lfdb::commit_status::unconfirmed}) {
    const lfdb::transaction_failure<> details {
      .cause = lfdb::fdb_error {lfdb::make_error_code(lfdb::fdb_error_code::commit_unknown_result), {}},
      .phase = lfdb::transaction_phase::commit,
      .status = {.attempts = 1, .commit = state}
    };
    CHECK(integration::libfdb_failure::errno_for(std::make_exception_ptr(
      integration::libfdb_failure::error {details})) == -EIO);
    const auto reconciled = sink.observe(partition);
    CHECK(reconciled.applied_through == applied.applied_through);
    const auto repeated = sink.apply(
      partition, catchup, removal_batch.front().position, removal.token);
    CHECK(repeated.applied_through == applied.applied_through);
    CHECK(repeated.capture == applied.capture);
  }

  const auto replayed = sink.apply(
    partition, removal_batch, removal_batch.front().position, removal.token);
  CHECK(applied.applied_through == replayed.applied_through);
  const auto current_replay = sink.apply<replay::active_generation>(
    partition, removal_batch, removal_batch.front().position, removal.token);
  CHECK(applied.applied_through == current_replay.applied_through);

  const auto partition_proof_key = salad_key::metadata_projection_generation_partition_proof_key(
    fixture.capture.name.scope, fixture.bucket, fixture.capture.name.name, partition.ordinal);
  integration::libfdb_metadata_projection_partition_proof partition_proof;
  REQUIRE(lfdb::get(fixture.database, datum::key::key_view(partition_proof_key), partition_proof));
  lfdb::erase(fixture.database, datum::key::key_view(partition_proof_key));
  CHECK_THROWS_AS(sink.apply<replay::active_generation>(
      partition, removal_batch, removal_batch.front().position, removal.token),
    std::runtime_error);
  CHECK(applied.applied_through == sink.apply(
    partition, removal_batch, removal_batch.front().position, removal.token).applied_through);

  auto other_partition_proof = partition_proof;
  ++other_partition_proof.epoch.ordinal;
  lfdb::set(fixture.database, datum::key::key_view(partition_proof_key), other_partition_proof);
  CHECK_THROWS_AS(sink.apply<replay::active_generation>(
      partition, removal_batch, removal_batch.front().position, removal.token),
    std::runtime_error);
  lfdb::set(fixture.database, datum::key::key_view(partition_proof_key), partition_proof);

  auto active_receipt = read_catalog_receipt(fixture);
  REQUIRE(active_receipt);
  CHECK(active_receipt->current_head);

  auto fallback_current =
    std::get<op::metadata_source_current_projected>(*original.current);
  fallback_current.head = op::metadata_source_head_fallback {
    .version = version,
    .reason = op::metadata_projection_rejection::manifest_object
  };
  const op::metadata_source_event fallback {
    .token = "restore-with-head-fallback",
    .changes = {{
      .object = original.object,
      .exact = {original.exact.front()},
      .current = std::move(fallback_current)
    }}
  };
  const std::array fallback_batch {
    op::metadata_capture_event_record {
      .position = {.value = 3},
      .event = fallback
    }
  };
  const auto fallback_applied = sink.apply(
    partition, fallback_batch, fallback_batch.front().position,
    fallback.token);
  CHECK(3 == fallback_applied.applied_through.value);

  active_receipt = read_catalog_receipt(fixture);
  REQUIRE(active_receipt);
  CHECK_FALSE(active_receipt->current_head);
  CHECK_NOTHROW(authority.activate_target(
    transition, prepared, op::catalog_execution_epoch {7}));
  CHECK(fallback_applied.applied_through == sink.apply(
    partition, fallback_batch, fallback_batch.front().position,
    fallback.token).applied_through);

  integration::libfdb_catalog_listing_source source {
    fixture.database,
    fixture.capture.name.scope,
    op::catalog_authority_binding<op::foundationdb_catalog_store> {
      transition.target_generation
    },
    control
  };
  const auto page = source.read_page({
    .bucket = fixture.bucket,
    .prefix = "photos/",
    .limit = 10
  });

  REQUIRE(2 == std::size(page.rows));
  CHECK("photos/0.jpg" == page.rows.front().name);
  CHECK("photos/1.jpg" == page.rows.back().name);

  integration::libfdb_catalog_mutation_receipt receipt;
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(
      salad_key::catalog_authority_backend_mutation_receipt_key(
        fixture.capture.name.scope, fixture.bucket,
        transition.target_generation.value, partition.ordinal,
        removal_batch.front().position.value, removal.token)),
    receipt));
  CHECK(transition.target_generation == receipt.generation);

  lfdb::erase(
    fixture.database,
    datum::key::key_view(
      salad_key::catalog_authority_backend_mutation_receipt_key(
        fixture.capture.name.scope, fixture.bucket,
        transition.target_generation.value, partition.ordinal,
        removal_batch.front().position.value, removal.token)));
  const auto collected_replay = sink.apply(
    partition, {}, removal_batch.front().position, removal.token);
  CHECK(removal_batch.front().position == collected_replay.applied_through);

  const auto reverse = projection_authority_transition(
    1 + transition.identity.value, transition.target_generation.value);
  authority.disable_source(reverse, op::catalog_execution_epoch {8});

  const auto committed_replay = sink.apply(
    partition, removal_batch, removal_batch.front().position, removal.token);
  CHECK(applied.applied_through == committed_replay.applied_through);
  CHECK_THROWS_AS(sink.apply<replay::active_generation>(
      partition, removal_batch, removal_batch.front().position, removal.token),
    std::system_error);

  auto another = removal;
  another.token = "remove-after-fence";
  const std::array another_batch {
    op::metadata_capture_event_record {
      .position = {.value = 4},
      .event = std::move(another)
    }
  };
  CHECK_THROWS_AS(
    sink.apply(
      partition, another_batch, another_batch.front().position,
      another_batch.front().event.token),
    std::system_error);
  CHECK_THROWS_AS(sink.observe(partition), std::system_error);

  // Committed recovery must not decode a retired generation's current activation:
  const std::array<std::uint8_t, 1> corrupt_activation {0xff};
  lfdb::set(fixture.database,
    datum::key::key_view(salad_key::catalog_authority_backend_active_key(
      fixture.capture.name.scope, fixture.bucket)), lfdb::preencoded(corrupt_activation));
  CHECK(applied.applied_through == sink.apply(
    partition, removal_batch, removal_batch.front().position, removal.token).applied_through);
  CHECK_THROWS(sink.apply<replay::active_generation>(
    partition, removal_batch, removal_batch.front().position, removal.token));
}

TEST_CASE("SALad FDB mutation trusts published proof history and admitted event contents",
          "[rgw][salad][fdb][catalog-authority][mutation]")
{
  namespace projection = integration::libfdb_metadata_projection_detail;
  fdb_metadata_projection_fixture fixture;
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  std::optional<op::catalog_revision> revision;
  for (auto step = 0uz; step < 20 && !revision; ++step) {
    revision = authority.copy_target(transition, op::catalog_execution_epoch {7}, fixture.capture);
  }
  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  authority.activate_target(transition, prepared, op::catalog_execution_epoch {7});
  const auto& capture = fixture.capture.name;
  const auto& partition = fixture.capture.ready.epoch()->partitions.front();
  const auto proof_key = salad_key::metadata_projection_generation_partition_proof_key(
    capture.scope, capture.bucket, capture.name, partition.ordinal);
  integration::libfdb_transaction_detail::transact(fixture.database, {}, [&](auto& txn) {
    auto rows = projection::read_projection_rows(txn, capture);
    REQUIRE(rows.state);
    REQUIRE(rows.proof);
    rows.proof->source_pages = 0;
    CHECK_THROWS(projection::validate_projection_rows(rows, rows.state->request));
    projection::write_projection_rows(txn, *rows.state, &*rows.proof);
    integration::libfdb_metadata_projection_partition_proof proof;
    REQUIRE(lfdb::get(txn, datum::key::key_view(proof_key), proof));
    proof.frontier.baseline_pages = 0;
    CHECK_THROWS(projection::validate_partition_proof(proof, partition.ordinal));
    lfdb::set(txn, datum::key::key_view(proof_key), proof);
  });
  integration::libfdb_catalog_mutation_sink sink {
    fixture.database, capture.scope, fixture.bucket,
    {.generation = transition.target_generation},
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}}
  };
  CHECK(0 == sink.observe(partition).applied_through.value);
  const auto& original = fixture.capture.baseline_pages.front().changes.front();
  std::array events {op::metadata_capture_event_record {
    .position = {.value = 1},
    .event = {.token = "trusted-admitted-upsert", .changes = {original}}
  }};
  auto& metadata = std::get<op::metadata_source_head_projected>(
    std::get<op::metadata_source_current_projected>(
      *events.front().event.changes.front().current).head).metadata;
  metadata.attrs = {{.name = "user.rgw.x-amz-meta-z", .value = {std::byte {1}}},
                    {.name = "user.rgw.x-amz-meta-a", .value = {std::byte {2}}}};
  CHECK_THROWS(op::validate_metadata_source_event(events.front().event));

  for (const auto kind : {0, 1, 2, 3, 4}) {
    auto invalid = events;
    auto& event = invalid.front().event;
    if (0 == kind) { ++event.schema_version; }
    if (1 == kind) { event.token.clear(); }
    if (2 == kind) { event.changes.clear(); }
    if (3 == kind) { event.changes.resize(op::maximum_metadata_source_event_changes + 1); }
    if (4 == kind) { event.changes.front().exact.resize(op::maximum_metadata_source_exact_changes + 1); }
    CHECK_THROWS(sink.apply(partition, invalid, {.value = 1}, events.front().event.token));
  }
  CHECK(1 == sink.apply(partition, events, events.front().position,
                         events.front().event.token).applied_through.value);
  CHECK(1 == sink.observe(partition).applied_through.value);
  integration::libfdb_catalog_head_source head {
    fixture.database, capture.scope, {.generation = transition.target_generation},
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}}
  };
  const auto stored = head.read(integration::data_pool_lookup::deferred, original.object, *revision);
  REQUIRE(stored.result);
  REQUIRE(stored.result->found());
  CHECK(1 == stored.result->metadata->attrs.at("user.rgw.x-amz-meta-z")[0]);
  CHECK(2 == stored.result->metadata->attrs.at("user.rgw.x-amz-meta-a")[0]);
  auto another = partition;
  another.object += "-other";
  CHECK_THROWS(sink.observe(another));
  lfdb::erase(fixture.database, datum::key::key_view(proof_key));
  CHECK_THROWS(sink.observe(partition));
}

TEST_CASE("SALad FDB authority rejects a projection with fallback rows",
          "[rgw][salad][fdb][catalog-authority]")
{
  fdb_metadata_projection_fixture fixture;
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  auto& change = fixture.capture.baseline_pages.front().changes.front();
  auto& exact = change.exact.front();
  const auto version = op::metadata_source_version_value_of(exact);
  exact = op::metadata_source_listing_fallback {
    .version = version,
    .reason = op::metadata_projection_rejection::manifest_object
  };
  auto& current =
    std::get<op::metadata_source_current_projected>(*change.current);
  current.head = op::metadata_source_head_fallback {
    .version = version,
    .reason = op::metadata_projection_rejection::manifest_object
  };

  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  auto rejected = false;

  for (auto step = 0uz; step < 16 && !rejected; ++step) {
    try {
      const auto copied = authority.copy_target(
        transition, op::catalog_execution_epoch {7}, fixture.capture);

      CHECK_FALSE(copied);
    } catch (const op::catalog_authority_contradiction&) {
      rejected = true;
    }
  }

  REQUIRE(rejected);

  integration::libfdb_metadata_projection_state state;
  REQUIRE(read_projection_state(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket,
        fixture.capture.name.name)),
    state));
  CHECK(1 == state.fallback_exact_rows);
  CHECK(1 == state.fallback_head_rows);
}

TEST_CASE("SALad FDB authority retains listing without current HEAD",
          "[rgw][salad][fdb][catalog-authority]")
{
  fdb_metadata_projection_fixture fixture;
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  auto& change = fixture.capture.baseline_pages.front().changes.front();
  const auto version = op::metadata_source_version_value_of(
    change.exact.front());
  auto& current =
    std::get<op::metadata_source_current_projected>(*change.current);
  current.head = op::metadata_source_head_fallback {
    .version = version,
    .reason = op::metadata_projection_rejection::manifest_object
  };

  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket
  };
  std::optional<op::catalog_revision> revision;

  for (auto step = 0uz; step < 16 && !revision; ++step) {
    revision = authority.copy_target(
      transition, op::catalog_execution_epoch {7}, fixture.capture);
  }

  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  CHECK_FALSE(prepared.current_head);

  integration::libfdb_metadata_projection_state state;
  REQUIRE(read_projection_state(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket,
        fixture.capture.name.name)),
    state));
  CHECK(0 == state.fallback_exact_rows);
  CHECK(1 == state.fallback_head_rows);
}

TEST_CASE("SALad FDB activation atomically supersedes its old generation",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request first_request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target first_target {
    fixture.database
  };
  op::basic_metadata_convergence_service first_service {
    fixture.capture, first_target
  };
  auto first_active = false;

  for (auto step = 0uz; step < 10 && !first_active; ++step) {
    const auto progress = first_service.advance(first_request);

    REQUIRE(progress);
    first_active = progress->active();
  }

  REQUIRE(first_active);

  const auto next_generation = fixture.generation + "-next";
  auto next_capture = projection_capture_for(
    fixture.bucket, next_generation);
  const op::metadata_convergence_request next_request {
    .capture = next_capture.name
  };
  integration::libfdb_metadata_projection_target next_target {
    fixture.database
  };
  op::basic_metadata_convergence_service next_service {
    next_capture, next_target
  };
  auto next_active = false;

  for (auto step = 0uz; step < 10 && !next_active; ++step) {
    const auto progress = next_service.advance(next_request);

    REQUIRE(progress);
    next_active = progress->active();
  }

  REQUIRE(next_active);

  integration::libfdb_active_metadata_projection selected;
  REQUIRE(lfdb::get(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_active_key(fixture.capture.name.scope, fixture.bucket)),
    selected));
  CHECK(next_generation == selected.generation);

  integration::libfdb_metadata_projection_state old_state;
  REQUIRE(read_projection_state(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket, fixture.generation)),
    old_state));
  CHECK(integration::libfdb_metadata_projection_phase::activation_pending ==
        old_state.phase);
}

TEST_CASE("SALad FDB convergence quarantines a verification mismatch",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};

  const auto initialized = service.advance(request);
  REQUIRE(initialized);
  REQUIRE(std::holds_alternative<op::metadata_convergence_materializing>(
    initialized->state));

  const auto materialized = service.advance(request);
  REQUIRE(materialized);
  REQUIRE(std::holds_alternative<op::metadata_convergence_verifying>(
    materialized->state));

  const auto& exact =
    fixture.capture.baseline_pages.front().changes.front().exact.front();
  const auto version = op::metadata_source_version_value_of(exact);
  const auto exact_key = salad_key::metadata_projection_exact_listing_key(
    fixture.capture.name.scope, fixture.bucket, fixture.generation,
    version.object, version.epoch);
  lfdb::set(
    fixture.database, datum::key::key_view(exact_key), std::uint8_t {7});

  const auto verified = service.advance(request);
  REQUIRE(verified);
  REQUIRE(std::holds_alternative<op::metadata_convergence_verifying>(
    verified->state));

  const auto quarantined = service.advance(request);
  REQUIRE(quarantined);
  REQUIRE(quarantined->quarantined());
  CHECK("metadata verification mismatch" ==
        std::get<op::metadata_convergence_quarantined>(
          quarantined->state).reason);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_active_key(fixture.capture.name.scope, fixture.bucket))));
}

TEST_CASE("SALad FDB convergence rejects an oversized projected value",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  auto& change = fixture.capture.baseline_pages.front().changes.front();
  auto& current = std::get<op::metadata_source_current_projected>(
    *change.current);
  auto& head = std::get<op::metadata_source_head_projected>(current.head);
  head.metadata.attrs.push_back({
    .name = "oversized",
    .value = std::vector<std::byte>(lfdb::limits::maximum_value_bytes)
  });
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};

  REQUIRE(service.advance(request));
  const auto rejected = service.advance(request);

  REQUIRE_FALSE(rejected);
  const auto *failure = std::get_if<op::metadata_generation_failure>(
    &rejected.error());
  REQUIRE(failure);
  CHECK(op::metadata_generation_failure_kind::malformed_state ==
        failure->kind);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_current_head_key(
        fixture.capture.name.scope, fixture.bucket, fixture.generation, change.object))));
}

TEST_CASE("SALad FDB projection reports an incompatible durable schema",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};

  REQUIRE(service.advance(request));

  const auto state_key =
    salad_key::metadata_projection_generation_state_key(
      fixture.capture.name.scope, fixture.bucket, fixture.generation);
  integration::libfdb_metadata_projection_state state;

  REQUIRE(read_projection_state(
    fixture.database, datum::key::key_view(state_key), state));
  state.schema_version = 0;
  lfdb::set(fixture.database, datum::key::key_view(state_key), state);

  const auto incompatible = service.advance(request);

  REQUIRE_FALSE(incompatible);
  const auto *failure = std::get_if<op::metadata_generation_failure>(
    &incompatible.error());

  REQUIRE(failure);
  CHECK(op::metadata_generation_failure_kind::schema_incompatible ==
        failure->kind);

  integration::libfdb_metadata_projection_state preserved;

  REQUIRE(lfdb::get(
    fixture.database, datum::key::key_view(state_key), preserved));
  CHECK(state == preserved);
}

TEST_CASE("SALad cancelled convergence does not create FDB state",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target target {fixture.database};
  op::basic_metadata_convergence_service service {fixture.capture, target};
  std::stop_source stop;
  stop.request_stop();

  const auto cancelled = service.advance(request, stop.get_token());

  REQUIRE_FALSE(cancelled);
  const auto *failure = std::get_if<op::metadata_capture_failure>(
    &cancelled.error());
  REQUIRE(failure);
  CHECK(op::metadata_capture_failure_kind::cancelled == failure->kind);
  CHECK_FALSE(lfdb::key_exists(
    fixture.database,
    datum::key::key_view(
      salad_key::metadata_projection_generation_state_key(
        fixture.capture.name.scope, fixture.bucket, fixture.generation))));
}

TEST_CASE("SALad FDB projection target has bounded transaction control",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  std::stop_source stop;
  stop.request_stop();
  integration::libfdb_metadata_projection_target target {fixture.database};
  const auto cancelled = target.release(request, stop.get_token());

  REQUIRE_FALSE(cancelled);
  const auto *failure = std::get_if<op::metadata_generation_failure>(
    &cancelled.error());

  REQUIRE(failure);
  CHECK(op::metadata_generation_failure_kind::cancelled == failure->kind);
  CHECK_THROWS_AS(
    integration::libfdb_metadata_projection_target(
      fixture.database, std::chrono::milliseconds::zero()),
    std::invalid_argument);

  constexpr auto excessive_timeout = std::chrono::milliseconds {
    1LL + std::numeric_limits<int>::max()
  };

  CHECK_THROWS_AS(
    integration::libfdb_metadata_projection_target(
      fixture.database, excessive_timeout),
    std::invalid_argument);
}

TEST_CASE("SALAD controlled transactions stop before commit and retain owning output",
          "[rgw][salad][fdb][transaction-control]")
{
  fdb_metadata_projection_fixture fixture;
  const auto key = salad_key::metadata_projection_bucket_root(
    fixture.capture.name.scope, fixture.bucket) / "controlled-write";
  std::stop_source stop;
  const integration::libfdb_transaction_detail::control budget {
    .stop = stop.get_token(),
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5}
  };

  SECTION("cancellation after writing does not submit the transaction") {
    CHECK_THROWS_MATCHES(
      integration::libfdb_transaction_detail::transact(fixture.database, budget, [&](auto& txn) {
        lfdb::set(txn, datum::key::key_view(key), "uncommitted");
        stop.request_stop();
      }),
      std::system_error, system_error_is(ECANCELED));
    CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(key)));
  }

  SECTION("committed values retain move-only ownership") {
    auto completed = integration::libfdb_transaction_detail::transact(
      fixture.database, budget, [&](auto& txn) {
        lfdb::set(txn, datum::key::key_view(key), "committed");
        return std::make_unique<int>(42);
      });

    REQUIRE(completed.value);
    CHECK(*completed.value == 42);
    CHECK(completed.replay_count == 0);
    CHECK(lfdb::key_exists(fixture.database, datum::key::key_view(key)));
  }
}

TEST_CASE("SALad FDB projection keeps one deadline across an operation",
          "[rgw][salad][fdb][convergence-service]")
{
  fdb_metadata_projection_fixture fixture;
  const op::metadata_convergence_request request {
    .capture = fixture.capture.name
  };
  integration::libfdb_metadata_projection_target setup {fixture.database};
  op::basic_metadata_convergence_service setup_service {
    fixture.capture, setup
  };

  REQUIRE(setup_service.advance(request));
  fixture.capture.baseline_read_delay = std::chrono::milliseconds {25};
  integration::libfdb_metadata_projection_target target {
    fixture.database, std::chrono::milliseconds {10}
  };
  op::basic_metadata_convergence_service service {fixture.capture, target};
  const auto timed_out = service.advance(request);

  REQUIRE_FALSE(timed_out);
  const auto *failure = std::get_if<op::metadata_generation_failure>(
    &timed_out.error());

  REQUIRE(failure);
  CHECK(op::metadata_generation_failure_kind::target_unavailable ==
        failure->kind);
}

TEST_CASE("SALAD FDB scan accounting counts native windows rather than logical selections",
          "[rgw][salad][fdb]")
{
  const auto database = database_for_test();
  const auto root = "salad-window-accounting/" + std::to_string(
    std::chrono::steady_clock::now().time_since_epoch().count()) + "/";
  constexpr auto count = 16;

  for (auto i = 0; i < count; ++i) {
    lfdb::set(database, root + std::to_string(i), std::string(4096, 'x'));
  }

  const auto completed = integration::libfdb_async_detail::transact<lfdb::commit_after_op::no_commit>(
    database, {}, null_yield, [&](lfdb::transaction_handle txn)
      -> stdexec::task<std::tuple<std::size_t, data::object_count, std::size_t, std::size_t>> {
      auto selection = lfdb::query::prefix(root);
      selection.options.target_bytes = 1024;
      selection.options.streaming_mode = FDB_STREAMING_MODE_EXACT;
      auto callbacks = 0uz;
      auto counter = std::make_unique<std::size_t>(0);
      const auto& decoded_rows = *counter;
      auto decode = [counter = std::move(counter)](const std::span<const std::uint8_t> bytes) mutable {
        ++*counter;
        std::string value;
        lfdb::from::convert(bytes, value);

        return value;
      };
      const auto [progress, reads] = co_await integration::libfdb_listing_detail::visit_windows(
        txn, std::move(selection), decode, [&](auto&& rows) {
          ++callbacks;
          return datum::visit_range(rows, [](const auto&) { return datum::acceptance::accept; });
        });

      co_return std::tuple {progress.accepted, reads, callbacks, decoded_rows};
    });
  const auto& [accepted, reads, callbacks, decoded] = completed.value;
  CHECK(count == accepted);
  CHECK(count == decoded);
  CHECK(1 < reads);
  CHECK(static_cast<std::size_t>(reads) == callbacks);
  lfdb::erase(database, lfdb::query::prefix(root));
}

TEST_CASE("SALad real FDB listing source preserves listing semantics",
          "[rgw][salad][fdb]")
{
  fdb_listing_fixture fixture { 1000 };
  const auto request = [&fixture] {
    return data::object_list_request {
      .bucket = fixture.bucket(),
      .prefix = "photos/",
      .limit = 100
    };
  };

  SECTION("bounded current listing") {
    const auto metrics = require_matching_listing(fixture, request());

    CHECK(101 == metrics.scanned);
    CHECK(101 == metrics.matched);
    // Native iterator streaming can use several windows for one logical selection:
    CHECK(0 < metrics.backend_round_trips);
  }

  SECTION("delimiter grouping") {
    auto grouped = request();
    grouped.delimiter = "/";
    const auto metrics = require_matching_listing(fixture, grouped);

    CHECK(5 == metrics.scanned);
    CHECK(5 == metrics.matched);
    CHECK(6 == metrics.backend_round_trips);
  }

  SECTION("mixed direct objects and delimiter groups") {
    auto grouped = request();
    grouped.prefix = "photos/2026/";
    grouped.delimiter = "/";
    require_matching_listing(fixture, grouped);
  }

  SECTION("marker resume") {
    auto first_request = request();
    first_request.limit = 7;
    const auto first = op::read_object_listing(fixture.memory(), first_request);
    REQUIRE(first.truncated);

    auto resumed = first_request;
    resumed.marker = first.next_marker;
    require_matching_listing(fixture, resumed);
  }

  SECTION("exact version cursor") {
    const auto& record = fixture.records()[500];
    auto versions = request();
    versions.prefix.clear();
    versions.include_versions = true;
    versions.marker = {
      .name = record.object.name,
      .instance = record.object.instance,
      .exact_instance = true
    };
    require_matching_listing(fixture, versions);
  }
}

TEST_CASE("SALad FDB listing source records concurrent scans safely",
          "[rgw][salad][fdb][concurrency]")
{
  constexpr auto reader_count = 8uz;
  fdb_listing_fixture fixture {100};
  auto source = fixture.source();
  const data::object_list_request request {
    .bucket = fixture.bucket(),
    .prefix = "photos/",
    .limit = 10
  };
  const auto expected = op::read_object_listing(source, request);
  const auto one_read = source.object_listing_metrics();
  source.reset_read_metrics();

  std::array<bool, reader_count> matched {};
  std::latch ready {reader_count};
  std::latch start {1};
  std::vector<std::jthread> readers;
  readers.reserve(reader_count);

  for (auto index = 0uz; index < reader_count; ++index) {
    readers.emplace_back(
      [&source, &request, &expected, &matched, &ready, &start, index] {
        ready.count_down();
        start.wait();
        matched[index] =
          expected == op::read_object_listing(source, request);
      });
  }

  ready.wait();
  start.count_down();
  readers.clear();

  CHECK(std::ranges::all_of(matched, std::identity {}));
  const auto read_count = static_cast<data::object_count>(reader_count);

  check_read_metrics(source.object_listing_metrics(), {
    .scanned = read_count * one_read.scanned,
    .matched = read_count * one_read.matched,
    .backend_round_trips = read_count * one_read.backend_round_trips
  });
}





TEST_CASE("SALAD native transactions yield the RGW caller and keep owning results",
          "[rgw][salad][fdb][concurrency]")
{
  fdb_metadata_projection_fixture fixture;
  boost::asio::io_context context;
  std::latch released {1};
  bool serviced = false;
  std::optional<integration::libfdb_transaction_detail::transaction_value<std::unique_ptr<int>>> result;
  const integration::libfdb_transaction_detail::control budget {
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {15}
  };
  const auto caller = std::this_thread::get_id();
  auto body = [&](auto& txn) -> stdexec::task<std::unique_ptr<int>> {
    CHECK(caller != std::this_thread::get_id());
    // This can only be released if the request thread services its event loop.
    released.wait();
    auto [missing] = co_await integration::libfdb_async_detail::fdbx::get_all<std::string>(
      txn, std::array {std::string {"salad-concurrency-absent"}});
    CHECK_FALSE(missing);
    co_return std::make_unique<int>(42);
  };
  boost::asio::spawn(context, [&](boost::asio::yield_context yield) {
    result.emplace(integration::libfdb_async_detail::transact(
      fixture.database, budget, optional_yield {yield}, body));
  }, boost::asio::detached);
  boost::asio::post(context, [&] {
    serviced = true;
    released.count_down();
  });
  REQUIRE(context.run());
  CHECK(serviced);
  REQUIRE(result);
  CHECK(42 == *result->value);
  CHECK(0 == result->replay_count);
}

TEST_CASE("SALAD native transactions preserve cancellation before commit",
          "[rgw][salad][fdb][concurrency]")
{
  fdb_metadata_projection_fixture fixture;
  const auto key = salad_key::metadata_projection_bucket_root(
    fixture.capture.name.scope, fixture.bucket) / "native-controlled-write";
  std::stop_source stop;
  const integration::libfdb_transaction_detail::control budget {
    .stop = stop.get_token(),
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5}
  };
  auto body = [&](auto& txn) -> stdexec::task<int> {
    lfdb::set(txn, datum::key::key_view(key), "uncommitted");
    stop.request_stop();
    co_return 42;
  };
  CHECK_THROWS_MATCHES(
    integration::libfdb_async_detail::transact(fixture.database, budget, null_yield, body),
    std::system_error, system_error_is(ECANCELED));
  CHECK_FALSE(lfdb::key_exists(fixture.database, datum::key::key_view(key)));
}

TEST_CASE("SALAD native catalog requests share one RGW event loop under concurrency",
          "[rgw][salad][fdb][concurrency]")
{
  fdb_metadata_projection_fixture fixture {false, 2};
  const auto transition = projection_authority_transition();
  bind_projection_to_transition(fixture, transition);
  integration::libfdb_catalog_authority authority {
    fixture.database, fixture.capture.name.scope, fixture.bucket};
  std::optional<op::catalog_revision> revision;
  for (auto step = 0uz; step < 20 && !revision; ++step) {
    revision = authority.copy_target(transition, op::catalog_execution_epoch {7}, fixture.capture);
  }
  REQUIRE(revision);
  const auto prepared = authority.prepare_target(
    transition, *revision, op::catalog_execution_epoch {7});
  REQUIRE(prepared.current_head);
  authority.activate_target(transition, prepared, op::catalog_execution_epoch {7});
  const integration::libfdb_transaction_detail::control control {
    .deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}};
  const op::catalog_authority_binding<op::foundationdb_catalog_store> binding {
    transition.target_generation};
  const auto& object = fixture.capture.baseline_pages.front().changes.front().object;
  const auto& partition = fixture.capture.ready.epoch()->partitions.front();
  boost::asio::io_context context;
  std::array<bool, 8> completed {};
  for (auto index = 0uz; index < completed.size(); ++index) {
    boost::asio::spawn(context, [&, index](boost::asio::yield_context yield) {
      const optional_yield y {yield};
      integration::libfdb_catalog_listing_source listing {
        fixture.database, fixture.capture.name.scope, binding, control, y};
      auto page = listing.read_page({.bucket = fixture.bucket, .limit = 10});
      CHECK_FALSE(page.rows.empty());
      integration::libfdb_catalog_head_source head {
        fixture.database, fixture.capture.name.scope, binding, control, y};
      auto metadata = head.read(integration::data_pool_lookup::deferred, object, revision);
      REQUIRE(metadata.result);
      CHECK(metadata.result->found());
      integration::libfdb_catalog_mutation_sink mutation {
        fixture.database, fixture.capture.name.scope, fixture.bucket, binding, control, y};
      const auto progress = mutation.observe(partition);
      CHECK(fixture.capture.name.name == progress.capture);
      completed[index] = true;
    }, boost::asio::detached);
  }
  REQUIRE(context.run());
  CHECK(std::ranges::all_of(completed, std::identity {}));
}

int main(int argc, char **argv)
{
  const auto result = Catch::Session().run(argc, argv);

  lfdb::shutdown_libfdb();

  return result;
}
