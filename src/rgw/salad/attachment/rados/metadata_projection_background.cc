// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/metadata_projection_background.h"
#include "salad/attachment/fdb_metadata_config.h"

#ifdef WITH_RADOSGW_FDB
#include <datum/traversal.h>

#include "salad/integration/libfdb_metadata_projection.h"
#include "salad/integration/libfdb_metadata_runtime.h"
#include "salad/integration/rados_catalog_authority.h"
#include "salad/integration/rados_metadata_capture.h"
#include "salad/integration/rados_metadata_journal.h"
#include "salad/integration/rados_metadata_source_ledger.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"
#include "salad/integration/rgw_metadata_source_work.h"

#include "salad/attachment/rados/fdb_catalog_catch_up.h"

#include "operation/metadata_projection_inventory.h"
#include "worker/metadata_projection.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"

#include <array>
#endif

#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"

#include "common/Thread.h"
#include "common/ceph_context.h"
#include "common/dout_fmt.h"
#include "include/scope_guard.h"
#include "rgw_common.h"
#include "rgw_zone.h"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>

#define dout_subsys ceph_subsys_rgw

namespace rgw::salad::attachment {

#ifdef WITH_RADOSGW_FDB

namespace datum = ceph::salad::datum;

namespace {

namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;
namespace worker = rgw::salad::worker;

inline constexpr std::size_t metadata_projection_discovery_page = 8;
inline constexpr auto catalog_catchup_budget = std::chrono::seconds {5};
inline constexpr auto catalog_collection_budget = std::chrono::milliseconds {25};
// Cancellation aborts the current scan, so it has no published condition:
inline constexpr std::size_t metadata_projection_reported_condition_count =
  std::to_underlying(worker::metadata_projection_condition::cancelled);

static_assert(
  1uz + std::to_underlying(
    worker::metadata_projection_condition::schema_incompatible) ==
  metadata_projection_reported_condition_count);

enum struct metadata_projection_counter {
  first = 807000,
  scans,
  buckets,
  first_condition,
  cleanup_pending = first_condition +
    metadata_projection_reported_condition_count,
  collection_pages,
  collection_yields,
  collection_failures,
  last
};

constexpr int counter_id(const metadata_projection_counter counter) noexcept
{
  return std::to_underlying(counter);
}

constexpr int condition_counter_id(
  const worker::metadata_projection_condition condition) noexcept
{
  return counter_id(metadata_projection_counter::first_condition) +
    std::to_underlying(condition);
}

PerfCountersRef build_metadata_projection_counters(CephContext& context)
{
  using enum metadata_projection_counter;

  PerfCountersBuilder builder {
    &context,
    "rgw_salad_metadata_projection",
    counter_id(first),
    counter_id(last)
  };
  builder.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  builder.add_u64_counter(counter_id(scans), "scans", "Completed discovery scans");
  builder.add_u64(counter_id(buckets), "buckets", "Buckets in the last scan");
  builder.add_u64(
    condition_counter_id(worker::metadata_projection_condition::inactive),
    "inactive",
    "Inactive buckets");
  builder.add_u64(
    condition_counter_id(
      worker::metadata_projection_condition::synchronized),
    "synchronized",
    "Bucket operations synchronized through their sampled source bound");
  builder.add_u64(
    condition_counter_id(worker::metadata_projection_condition::lagging),
    "lagging",
    "Bucket operations requiring more work");
  builder.add_u64(
    condition_counter_id(worker::metadata_projection_condition::cleanup),
    "cleanup",
    "Bucket operations advancing cleanup");
  builder.add_u64(
    condition_counter_id(
      worker::metadata_projection_condition::quarantined),
    "quarantined",
    "Bucket operations that quarantined a generation");
  builder.add_u64(
    condition_counter_id(worker::metadata_projection_condition::failed),
    "failures",
    "Failed bucket operations");
  builder.add_u64(
    condition_counter_id(
      worker::metadata_projection_condition::schema_incompatible),
    "schema_incompatible",
    "Bucket operations blocked by an unsupported projection schema");
  builder.add_u64(
    counter_id(cleanup_pending),
    "cleanup_pending",
    "Minimum generations known to await bounded release");
  builder.add_u64_counter(counter_id(collection_pages), "collection_pages",
                         "Successful native event collection pages");
  builder.add_u64_counter(counter_id(collection_yields), "collection_yields",
                         "Collection turns yielding with eligible events remaining");
  builder.add_u64_counter(counter_id(collection_failures), "collection_failures",
                         "Native source retention or collection failures");

  auto counters = PerfCountersRef {builder.create_perf_counters(), &context};
  context.get_perfcounters_collection()->add(counters.get());

  return counters;
}

struct metadata_projection_scan_status final {
  std::uint64_t buckets = 0;
  std::array<std::uint64_t, metadata_projection_reported_condition_count> conditions {};
  std::uint64_t cleanup_pending = 0;

  void observe(const worker::metadata_projection_status status)
  {
    if (worker::metadata_projection_condition::cancelled == status.condition) {
      return;
    }

    ++buckets;
    cleanup_pending += status.cleanup_pending;
    auto index = std::to_underlying(status.condition);

    if (std::size(conditions) <= index) {
      index = std::to_underlying(
        worker::metadata_projection_condition::failed);
    }

    ++conditions[index];
  }
};

librados::IoCtx open_domain_root(librados::Rados& cluster,
                                 const rgw_pool& pool)
{
  if (pool.empty()) {
    throw std::invalid_argument {
      "SALad metadata projection requires a domain-root pool"
    };
  }

  librados::IoCtx io;
  const auto status = cluster.ioctx_create(pool.name.c_str(), io);

  if (status < 0) {
    throw integration::rados_metadata_journal_error(
      status, "open SALad metadata projection domain-root pool");
  }

  io.set_namespace(pool.ns);

  return io;
}

struct failure_reason_visitor final {
  std::string_view operator()(
    const operation::metadata_convergence_failure& failure) const
  {
    return std::visit(*this, failure);
  }

  std::string_view operator()(const auto& failure) const
  {
    return failure.reason;
  }
};

std::string_view failure_reason(
  const worker::metadata_projection_work_failure& failure)
{
  return std::visit(failure_reason_visitor {}, failure);
}

void log_projection_failure(
  const DoutPrefixProvider& dpp,
  const data::bucket_identity& bucket,
  const std::string_view reason)
{
  ldpp_dout_fmt(&dpp, 0,
                "metadata projection failed: bucket={}/{}:{} error={}",
                bucket.tenant, bucket.name, bucket.instance, reason);
}

struct metadata_projection_state final {
  CephContext& context;
  librados::Rados& cluster;
  librados::IoCtx domain_root;
  integration::rados_metadata_source_lifecycle lifecycle;
  ceph::libfdb::database_handle database;
  integration::libfdb_metadata_projection_target target;
  PerfCountersRef counters;

  operation::metadata_activation_role role;
  std::chrono::milliseconds interval;
  std::string cursor;
  std::uint64_t partition_round = 0;
  metadata_projection_scan_status scan;

  metadata_projection_state(
    RGWRados& rados,
    ceph::libfdb::database_handle database,
    const std::chrono::milliseconds projection_interval,
    const operation::metadata_activation_role role)
    : context(*rados.ctx()),
      cluster(*rados.get_rados_handle()),
      domain_root(open_domain_root(
        cluster, rados.svc.zone->get_zone_params().domain_root)),
      lifecycle(
        cluster,
        rados.svc.zone->get_zone_params().domain_root,
        rados.svc.zone->get_zone_params().get_pool(&context),
        rados.svc.zone->get_zone_params().get_id()),
      database(std::move(database)),
      target(this->database),
      counters(build_metadata_projection_counters(context)),
      role(role),
      interval(projection_interval)
  {
    operation::validate_metadata_activation_role(role);
  }

  auto open_source_pool(const operation::metadata_source_pool& pool)
    -> librados::IoCtx
  {
    librados::IoCtx io;
    const auto status = cluster.ioctx_create2(pool.id, io);

    if (status < 0) {
      throw integration::rados_metadata_journal_error(
        status, "open SALad catalog source pool");
    }

    io.set_namespace(pool.ns);

    return io;
  }

  std::expected<bool, int> advance_catalog_partition(
    const DoutPrefixProvider& dpp,
    const data::bucket_identity& bucket,
    const std::stop_token cancellation)
  {
    auto storage = integration::rados_catalog_authority_storage {
      dpp, null_yield, domain_root, lifecycle.source_scope().zone_id, bucket
    };
    const auto authority = operation::observe_catalog_authority(storage);
    const auto *active = std::get_if<operation::stable_catalog_authority>(
      &authority.authority.get().state);

    if (nullptr == active || !operation::names_catalog_store<
          operation::foundationdb_catalog_store>(active->store)) {
      return false;
    }

    auto opened = lifecycle.open_epoch(bucket, cancellation);

    if (!opened) {
      return std::unexpected(integration::metadata_source_lifecycle_errno(opened.error().kind));
    }

    const auto& epoch = **opened;

    if (std::empty(epoch.partitions)) {
      return std::unexpected(-EIO);
    }

    const auto& source_member =
      epoch.partitions[partition_round % std::size(epoch.partitions)];
    auto source_io = open_source_pool(epoch.index_pool);
    auto source = integration::rgw_metadata_source_partition {
      source_io, source_member.object
    };
    const auto source_state = source.observe();

    if (!std::empty(source_state.invalidation_reason)) {
      return std::unexpected(-ESTALE);
    }

    const auto deadline =
      std::chrono::steady_clock::now() + catalog_catchup_budget;
    auto caught_up = catch_up_fdb_catalog_partition(
      database, lifecycle.source_scope(), bucket,
      {.generation = active->generation}, source_member, source,
      source_state.event_high_water, {}, deadline, cancellation);

    if (!caught_up) {
      return std::unexpected(caught_up.error());
    }

    const auto collected = rados::collect_catalog_source(
      source, {.scope = lifecycle.source_scope(), .bucket = bucket,
               .name = caught_up->capture}, caught_up->applied_through,
      std::chrono::steady_clock::now() + catalog_collection_budget, cancellation);

    if (!collected) {
      counters->inc(counter_id(metadata_projection_counter::collection_failures));
      return std::unexpected(collected.error());
    }

    counters->inc(counter_id(metadata_projection_counter::collection_pages), collected->pages);
    if (collected->more) {
      counters->inc(counter_id(metadata_projection_counter::collection_yields));
    }

    return true;
  }

  void publish_scan()
  {
    counters->inc(counter_id(metadata_projection_counter::scans));
    counters->set(counter_id(metadata_projection_counter::buckets), scan.buckets);

    for (auto index = std::size_t {0};
         index < std::size(scan.conditions);
         ++index) {
      const auto condition =
        static_cast<worker::metadata_projection_condition>(index);

      counters->set(
        condition_counter_id(condition),
        scan.conditions[index]);
    }

    counters->set(counter_id(metadata_projection_counter::cleanup_pending), scan.cleanup_pending);

    scan = {};
  }

  void restart_scan() noexcept
  {
    cursor.clear();
    scan = {};
  }

  void run(const std::stop_token cancellation) noexcept
  try
  {
    ceph_pthread_setname("salad-project");
    DoutPrefix dpp {&context, dout_subsys, "SALad metadata projection: "};
    std::mutex wait_mutex;
    std::condition_variable_any wake;

    while (!cancellation.stop_requested()) {
      if (!advance_page(dpp, cancellation)) {
        continue;
      }

      std::unique_lock lock {wait_mutex};
      wake.wait_for(lock, cancellation, interval, [] { return false; });
    }
  } catch (const std::exception& error) {
    ldout_fmt(&context, 0,
              "SALad metadata projection stopped: {}", error.what());
  } catch (...) {
    ldout_fmt(&context, 0, "SALad metadata projection stopped");
  }

  bool advance_page(
    const DoutPrefixProvider& dpp,
    const std::stop_token cancellation) noexcept
  try
  {
    auto page = datum::traversal::for_each_page(
      cursor,
      [&](const std::string& page_cursor) {
        return lifecycle.recover_page(
          page_cursor, metadata_projection_discovery_page, cancellation);
      },
      [](const std::string&,
         integration::rados_metadata_source_recovery_page& current) {
        return current.complete
          ? std::nullopt
          : std::optional {std::move(current.next_cursor)};
      },
      [&](const integration::rados_metadata_source_recovery_page& current) {
        for (const auto& recovered : current.lifecycles) {
          if (cancellation.stop_requested()) {
            return datum::traversal::page_action::stop;
          }

          if (!recovered.result) {
            ldpp_dout_fmt(&dpp, 0,
                          "metadata lifecycle recovery failed: bucket={}/{}:{} "
                          "error={}",
                          recovered.bucket.tenant,
                          recovered.bucket.name,
                          recovered.bucket.instance,
                          recovered.result.error().reason);
            scan.observe({
              .condition = worker::metadata_projection_condition::failed
            });
            continue;
          }

          const auto status = advance_bucket(
            dpp, recovered.bucket, *recovered.result, cancellation);

          if (cancellation.stop_requested()) {
            return datum::traversal::page_action::stop;
          }

          scan.observe(status);
        }

        return datum::traversal::page_action::next;
      }, {
        .cancellation = cancellation,
        .page_limit = 1
      });

    if (!page) {
      if (!cancellation.stop_requested()) {
        ldpp_dout_fmt(&dpp, 0,
                      "metadata lifecycle discovery failed: {}",
                      page.error().error.reason);
      }

      return true;
    }

    if (cancellation.stop_requested()) {
      return true;
    }

    if (page->complete()) {
      cursor.clear();
      ++partition_round;
      publish_scan();

      return true;
    }

    cursor = std::move(*page->resume);
    return false;
  } catch (const std::exception& error) {
    if (!cancellation.stop_requested()) {
      ldpp_dout_fmt(&dpp, 0, "metadata discovery failed: {}", error.what());
      restart_scan();
    }

    return true;
  } catch (...) {
    if (!cancellation.stop_requested()) {
      ldpp_dout_fmt(&dpp, 0, "metadata discovery failed");
      restart_scan();
    }

    return true;
  }

  worker::metadata_projection_status advance_bucket(
    const DoutPrefixProvider& dpp,
    const data::bucket_identity& bucket,
    const operation::metadata_source_lifecycle_progress& lifecycle_progress,
    const std::stop_token cancellation) noexcept
  try
  {
    const auto catalog_owned =
      operation::metadata_source_lifecycle_phase::stable == lifecycle_progress.phase
        ? advance_catalog_partition(dpp, bucket, cancellation)
        : std::expected<bool, int> {false};

    if (!catalog_owned) {
      if (!cancellation.stop_requested()) {
        log_projection_failure(dpp, bucket, cpp_strerror(-catalog_owned.error()));
      }

      return {
        .condition = cancellation.stop_requested()
          ? worker::metadata_projection_condition::cancelled
          : worker::metadata_projection_condition::failed
      };
    }

    auto ledger_io = integration::rados_metadata_source_ledger_io(domain_root);
    integration::rados_metadata_journal storage {
      ledger_io,
      integration::rados_metadata_source_ledger_object(
        lifecycle.source_scope(), bucket)
    };
    operation::basic_metadata_projection_inventory inventory {
      storage, lifecycle.source_scope(), bucket
    };
    integration::rados_metadata_capture source {
      domain_root, cluster, lifecycle, bucket
    };
    worker::basic_metadata_projection_worker projection {source, target};
    worker::basic_metadata_projection_driver driver {
      inventory, projection, role
    };
    auto result = driver.advance(
      lifecycle_progress, partition_round, *catalog_owned, cancellation);

    if (!result && !cancellation.stop_requested()) {
      log_projection_failure(dpp, bucket, failure_reason(result.error()));
    }

    auto status = worker::metadata_projection_status_for(result);

    if (*catalog_owned && worker::metadata_projection_condition::inactive == status.condition) {
      status.condition = worker::metadata_projection_condition::synchronized;
    }

    return status;
  } catch (const std::exception& error) {
    if (!cancellation.stop_requested()) {
      log_projection_failure(dpp, bucket, error.what());
    }

    return {
      .condition = cancellation.stop_requested()
        ? worker::metadata_projection_condition::cancelled
        : worker::metadata_projection_condition::failed
    };
  } catch (...) {
    if (!cancellation.stop_requested()) {
      log_projection_failure(dpp, bucket, "unknown failure");
    }

    return {
      .condition = cancellation.stop_requested()
        ? worker::metadata_projection_condition::cancelled
        : worker::metadata_projection_condition::failed
    };
  }
};

} // namespace

#endif

std::jthread start_metadata_projection_background(
  RGWRados& rados,
  const DoutPrefixProvider& dpp,
  const bool background_tasks,
  std::atomic<bool>& running) noexcept
try
{
  running.store(false, std::memory_order_relaxed);
  if (!background_tasks || nullptr == rados.ctx()) {
    return {};
  }

  const auto& conf = rados.ctx()->_conf;
  const auto switches = fdb_metadata_switches_for(conf);

  if (!fdb_metadata_projection_requested(switches) &&
      !switches.foundationdb_catalog) {
    return {};
  }

#ifdef WITH_RADOSGW_FDB
  if (!fdb_metadata_projection_enabled(switches)) {
    ldpp_dout_fmt(&dpp, 0,
                  "SALad FDB metadata projection requires the native "
                  "metadata journal");
    return {};
  }

  auto database = integration::fdb_metadata_database();

  if (!database) {
    return {};
  }

  const auto interval_count = conf.get_val<std::uint64_t>(
    "rgw_salad_metadata_projection_interval_msec");

  if (static_cast<std::uint64_t>(
        std::numeric_limits<std::chrono::milliseconds::rep>::max()) <
      interval_count) {
    throw std::invalid_argument {
      "SALad metadata projection interval is too large"
    };
  }

  const auto interval = std::chrono::milliseconds {
    static_cast<std::chrono::milliseconds::rep>(interval_count)
  };
  const auto authoritative = fdb_metadata_authoritative_head_enabled(switches);
  const auto role = authoritative
    ? operation::metadata_activation_role::authoritative
    : operation::metadata_activation_role::shadow;
  auto state = metadata_projection_state {
    rados, std::move(database), interval, role
  };
  std::jthread background {
    [state = std::move(state), &running](const std::stop_token cancellation) mutable {
      running.store(true, std::memory_order_relaxed);
      const auto stopped = make_scope_guard([&running] {
        running.store(false, std::memory_order_relaxed);
      });
      state.run(cancellation);
    }
  };

  ldpp_dout_fmt(&dpp, 1,
                "SALad FDB metadata projection started: interval={}ms role={}",
                interval.count(), authoritative ? "authoritative" : "shadow");

  return background;
#else
  return {};
#endif
} catch (const std::exception& error) {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata projection failed to start: {}",
                error.what());
  return {};
} catch (...) {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata projection failed to start");
  return {};
}

} // namespace rgw::salad::attachment
