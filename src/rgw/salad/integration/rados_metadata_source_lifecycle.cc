// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_metadata_source_lifecycle.h"

#include "salad/integration/rados_metadata_journal.h"
#include "salad/integration/rados_metadata_source_ledger.h"

#include "keyspace/metadata_source_lifecycle.h"
#include "operation/metadata_source_lifecycle_service.h"

#include "cls/rgw/cls_rgw_client.h"

#include "include/buffer.h"
#include <ceph-datum.h>
#include "rgw_common.h"
#include "rgw_zone.h"
#include "driver/rados/rgw_tools.h"
#include "driver/rados/shard_io.h"
#include "common/async/blocked_completion.h"

#include <boost/asio/bind_cancellation_slot.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <expected>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace rgw::salad::rados {

auto placement_for(const RGWBucketInfo& bucket, const RGWZoneParams& zone)
  -> std::expected<placement_view, int>
{
  const auto& explicit_placement = bucket.bucket.explicit_placement;
  if (!explicit_placement.data_pool.empty()) {
    return placement_view {explicit_placement.index_pool, explicit_placement.data_pool};
  }

  const auto found = zone.placement_pools.find(bucket.placement_rule.name);
  if (std::end(zone.placement_pools) == found) {
    return std::unexpected(-EINVAL);
  }

  return placement_view {
    found->second.index_pool, found->second.get_data_pool(bucket.placement_rule.storage_class)
  };
}

} // namespace rgw::salad::rados

namespace rgw::salad::integration {

namespace {

namespace op = operation;

bool deadline_expired(
  const std::chrono::steady_clock::time_point deadline) noexcept
{
  return std::chrono::steady_clock::time_point::max() != deadline &&
         deadline <= std::chrono::steady_clock::now();
}

data::metadata_source_scope native_source_scope(
  librados::Rados& cluster,
  std::string zone)
{
  std::string cluster_fsid;
  const auto status = cluster.cluster_fsid(&cluster_fsid);

  if (status < 0) {
    throw std::system_error {
      std::error_code {-status, std::generic_category()},
      "read the native Ceph cluster FSID"
    };
  }

  data::metadata_source_scope scope {
    .cluster_fsid = std::move(cluster_fsid),
    .zone_id = std::move(zone)
  };

  if (!op::valid_metadata_source_scope(scope)) {
    throw std::invalid_argument {
      "SALad native lifecycle requires a valid source scope"
    };
  }

  return scope;
}

struct lifecycle_ledger final {
  librados::IoCtx io;
  rados_metadata_journal storage;

  lifecycle_ledger(
    const librados::IoCtx& domain_root,
    const data::metadata_source_scope& scope,
    const data::bucket_identity& bucket,
    optional_yield yield)
    : io(rados_metadata_source_ledger_io(domain_root)),
      storage(io, rados_metadata_source_ledger_object(scope, bucket), yield)
  {}
};

// Native mutation sites supply their completed bucket snapshot; recovery loads
// native state when it has no such snapshot:
struct native_lifecycle_backend final {
  librados::Rados& cluster;
  const librados::IoCtx& domain_root;
  const librados::IoCtx& zone_root;
  const data::metadata_source_scope& scope;
  std::chrono::steady_clock::time_point deadline;
  optional_yield yield;
  std::optional<const RGWBucketInfo&> bucket_info;
  std::optional<op::metadata_source_removal_observation> removal;

  native_lifecycle_backend(
    librados::Rados& cluster,
    const librados::IoCtx& domain_root,
    const librados::IoCtx& zone_root,
    const data::metadata_source_scope& scope,
    std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max(),
    optional_yield yield = null_yield);

  op::metadata_source_lifecycle_observation_result observe_stable(
    const data::bucket_identity& bucket,
    std::optional<std::string_view> previous_epoch,
    std::string_view source_epoch,
    std::stop_token cancellation);

  op::metadata_source_authority_result observe_authority(
    const op::metadata_source_epoch& epoch,
    std::stop_token cancellation);

  op::metadata_source_authority_result observe_described_authority(
    const op::metadata_source_epoch& epoch,
    std::string_view first_partition,
    std::stop_token cancellation);

  op::metadata_source_removal_result observe_removal(
    const data::bucket_identity& bucket,
    std::stop_token cancellation);

  op::metadata_source_retirement_result retire_source(
    const data::bucket_identity& bucket,
    const op::metadata_source_lifecycle_source& source,
    std::stop_token cancellation);
};

static_assert(op::metadata_source_lifecycle_backend<native_lifecycle_backend>);

using native_lifecycle_service = op::basic_metadata_source_lifecycle<
  rados_metadata_journal, native_lifecycle_backend>;

struct native_lifecycle_context final {
  lifecycle_ledger ledger;
  native_lifecycle_backend backend;
  native_lifecycle_service lifecycle;

  native_lifecycle_context(
    librados::Rados& cluster,
    const librados::IoCtx& domain_root,
    const librados::IoCtx& zone_root,
    const data::metadata_source_scope& scope,
    const data::bucket_identity& bucket,
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::time_point::max(),
    optional_yield yield = null_yield)
    : ledger(domain_root, scope, bucket, yield),
      backend(cluster, domain_root, zone_root, scope, deadline, yield),
      lifecycle(ledger.storage, backend, scope, bucket)
  {}
};

struct discovered_lifecycle_page final {
  std::string next_cursor;
  std::vector<data::bucket_identity> buckets;
  bool complete = false;
};

discovered_lifecycle_page list_lifecycles(
  librados::IoCtx& io,
  const data::metadata_source_scope& scope,
  const std::string_view cursor,
  const std::size_t maximum)
{
  if (!io.is_valid() ||
      rados_metadata_source_namespace != io.get_namespace() ||
      0 == maximum) {
    throw std::invalid_argument {
      "SALad metadata source lifecycle scan is invalid"
    };
  }

  auto begin = io.object_list_begin();

  if (!cursor.empty() && !begin.from_str(std::string {cursor})) {
    throw std::invalid_argument {
      "SALad metadata source lifecycle cursor is invalid"
    };
  }

  const auto end = io.object_list_end();
  std::vector<librados::ObjectItem> objects;
  librados::ObjectCursor next;
  const auto result = io.object_list(
    begin, end, maximum, buffer::list {}, &objects, &next);

  if (result < 0) {
    throw rados_metadata_journal_error(
      result, "list SALad metadata source lifecycles");
  }

  discovered_lifecycle_page page {
    .next_cursor = next.to_str(),
    .complete = io.object_list_is_end(next)
  };
  page.buckets.reserve(objects.size());

  for (const auto& object : objects) {
    const auto identity = key::decode_metadata_source_lifecycle_object_key(
      object.oid);

    if (!identity || !op::valid_metadata_source_scope(identity->scope) ||
        !op::valid_metadata_source_bucket(identity->bucket)) {
      throw std::runtime_error {
        "SALad metadata source lifecycle namespace has an invalid object"
      };
    }

    if (identity->scope == scope) {
      page.buckets.push_back(identity->bucket);
    }
  }

  return page;
}

template <typename ValueT>
struct versioned_native_value final {
  ValueT value;
  op::metadata_source_revision revision;
};

struct native_authority_observation final {
  versioned_native_value<RGWBucketInfo> bucket;
  versioned_native_value<RGWZoneParams> zone;
};

using native_authority_result =
  std::expected<native_authority_observation,
                op::metadata_source_lifecycle_failure>;

std::unexpected<op::metadata_source_lifecycle_failure> native_failure(
  const op::metadata_source_lifecycle_failure_kind kind,
  std::string reason)
{
  return std::unexpected {op::metadata_source_lifecycle_failure {
    .kind = kind,
    .reason = std::move(reason)
  }};
}

std::optional<op::metadata_source_lifecycle_failure>
native_observation_interruption_for(
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  if (cancellation.stop_requested()) {
    return op::metadata_source_lifecycle_failure {
      .kind = op::metadata_source_lifecycle_failure_kind::cancelled,
      .reason = "native metadata source observation was cancelled"
    };
  }

  if (deadline_expired(deadline)) {
    return op::metadata_source_lifecycle_failure {
      .kind = op::metadata_source_lifecycle_failure_kind::source_unavailable,
      .reason = "native metadata source observation exceeded its time budget"
    };
  }

  return std::nullopt;
}

template <typename ValueT>
using native_read_result =
  std::expected<std::optional<versioned_native_value<ValueT>>,
                op::metadata_source_lifecycle_failure>;

template <typename ValueT>
native_read_result<ValueT> read_versioned_native_value(
  const librados::IoCtx& source,
  const std::string& object,
  const std::string_view description,
  optional_yield yield)
{
  librados::IoCtx io;
  io.dup(source);

  buffer::list encoded;
  RGWObjVersionTracker version;
  librados::ObjectReadOperation read_operation;
  version.prepare_op_for_read(&read_operation);
  read_operation.read(0, 0, &encoded, nullptr);

  const auto status = rgw_rados_operate(
    nullptr, io, object, std::move(read_operation), nullptr, yield);

  if (-ENOENT == status) {
    return std::nullopt;
  }

  if (status < 0) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::source_unavailable,
      "cannot read " + std::string {description});
  }

  op::metadata_source_revision revision {
    .version = version.read_version.ver,
    .tag = std::move(version.read_version.tag)
  };

  ValueT value;
  auto input = std::cbegin(encoded);
  if (!ceph::salad::datum::try_decode(value, input)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::malformed_state,
      "cannot decode " + std::string {description});
  }

  return versioned_native_value<ValueT> {
    .value = std::move(value),
    .revision = std::move(revision)
  };
}

std::string bucket_instance_object(const data::bucket_identity& bucket)
{
  constexpr auto prefix = std::string_view {".bucket.meta."};
  const rgw_bucket native_bucket {bucket.tenant, bucket.name, bucket.instance};
  auto key = native_bucket.get_key();

  if (const auto tenant_separator = key.find('/');
      std::string::npos != tenant_separator) {
    key[tenant_separator] = ':';
  }

  return std::string {prefix} + key;
}

std::string zone_object(const std::string_view zone)
{
  return "zone_info." + std::string {zone};
}

constexpr op::metadata_source_partition_naming native_partition_naming(
  const rgw::bucket_index_layout_generation& index) noexcept
{
  return 0 == index.layout.normal.num_shards
    ? op::metadata_source_partition_naming::single
    : op::metadata_source_partition_naming::numbered;
}

std::string bucket_index_object(
  const data::bucket_identity& bucket,
  const std::uint64_t generation,
  const op::metadata_source_partition_naming naming,
  const std::uint32_t ordinal)
{
  auto object = std::string {".dir."} + bucket.instance;

  if (op::metadata_source_partition_naming::single == naming) {
    return object;
  }

  if (0 != generation) {
    object += '.' + std::to_string(generation);
  }

  object += '.' + std::to_string(ordinal);

  return object;
}

struct native_observation_probe final {
  std::uint32_t ordinal;
  std::string object;
  buffer::list input;
  buffer::list output;
  std::optional<librados::ObjectWriteOperation> operation;
  int status = 0;
  int method_status = 0;
  bool binding_required = false;
};

class native_partition_writer final : public rgwrados::shard_io::Writer {
  librados::IoCtx& io;
  std::vector<native_observation_probe>& probes;

 public:
  native_partition_writer(
    const DoutPrefixProvider& dpp,
    executor_type executor,
    librados::IoCtx& io,
    std::vector<native_observation_probe>& probes)
    : Writer(dpp, std::move(executor)), io(io), probes(probes)
  {}

  void write(int shard, const std::string& object,
             rgwrados::shard_io::detail::WriteHandler&& handler) override
  {
    auto& probe = probes[shard];
    if (probe.operation) {
      librados::async_operate(
        get_executor(), io, object, std::move(*probe.operation),
        librados::OPERATION_RETURNVEC, nullptr, std::move(handler));
      return;
    }

    librados::ObjectReadOperation operation;
    operation.exec(cls::rgw::method::bucket_salad_source_get,
                   probe.input, &probe.output, &probe.method_status);
    const auto cancellation = handler.get_cancellation_slot();
    librados::async_operate(
      get_executor(), io, object, std::move(operation),
      librados::OPERATION_RETURNVEC, nullptr,
      boost::asio::bind_cancellation_slot(cancellation,
        [handler = std::move(handler)](boost::system::error_code error,
                                      version_t version, buffer::list) mutable {
          handler(error, version);
        }));
  }

  rgwrados::shard_io::Result on_complete(
    int shard, boost::system::error_code error) override
  {
    probes[shard].status = -error.value();
    // Drain the whole batch before inspecting individual source results:
    return rgwrados::shard_io::Result::Success;
  }
};

void run_native_partition_operations(
  librados::IoCtx& io,
  std::vector<native_observation_probe>& operations,
  optional_yield yield,
  bool bindings_only = false)
{
  const NoDoutPrefix dpp {static_cast<CephContext*>(io.cct()), ceph_subsys_rgw};
  boost::asio::any_io_executor executor = yield
    ? boost::asio::any_io_executor {yield.get_yield_context().get_executor()}
    : boost::asio::any_io_executor {boost::asio::make_strand(boost::asio::system_executor {})};
  native_partition_writer writer {dpp, std::move(executor), io, operations};
  std::map<int, std::string> objects;
  for (auto i = std::size_t {0}; i < operations.size(); ++i) {
    if (bindings_only && !operations[i].binding_required) {
      continue;
    }

    operations[i].status = -ECANCELED;
    objects.emplace(static_cast<int>(i), operations[i].object);
  }

  boost::system::error_code error;
  if (yield) {
    rgwrados::shard_io::async_writes(
      writer, objects, maximum_rados_metadata_source_parallel_operations,
      yield.get_yield_context()[error]);
  }
  if (!yield) {
    rgwrados::shard_io::async_writes(
      writer, objects, maximum_rados_metadata_source_parallel_operations,
      ceph::async::use_blocked[error]);
  }
}

using native_partition_result =
  std::expected<std::vector<op::metadata_source_epoch_partition>,
                op::metadata_source_lifecycle_failure>;

using native_source_partition_result =
  std::expected<rgw_cls_salad_source_partition,
                op::metadata_source_lifecycle_failure>;

using native_partition_probe_result =
  std::expected<void, op::metadata_source_lifecycle_failure>;

native_partition_probe_result check_native_partition_probe(
  native_observation_probe& probe)
{
  if (0 == probe.status) {
    probe.status = probe.method_status;
  }

  if (-ENOENT == probe.status) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      "bucket-index shard is absent");
  }

  if (-ECANCELED == probe.status) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::authority_mismatch,
      "bucket-index shard belongs to another or invalidated source epoch");
  }

  if (probe.status < 0) {
    const auto kind = -EIO == probe.status || -EINVAL == probe.status
      ? op::metadata_source_lifecycle_failure_kind::malformed_state
      : op::metadata_source_lifecycle_failure_kind::source_unavailable;

    return native_failure(kind, "cannot inspect a bucket-index shard");
  }

  return {};
}

native_source_partition_result decode_native_partition_probe(
  native_observation_probe& probe)
{
  auto status = check_native_partition_probe(probe);

  if (!status) {
    return std::unexpected(std::move(status.error()));
  }

  rgw_cls_salad_source_partition source;
  auto encoded = std::cbegin(probe.output);
  if (!ceph::salad::datum::try_decode(source, encoded)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::malformed_state,
      "cannot decode bucket-index source state");
  }

  return source;
}

native_partition_result observe_native_partitions(
  librados::IoCtx& io,
  const data::bucket_identity& bucket,
  const rgw::bucket_index_layout_generation& index,
  const std::optional<std::string_view> previous_epoch,
  const std::string_view source_epoch,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline,
  optional_yield yield)
{
  const auto shards = rgw::num_shards(index);
  const auto naming = native_partition_naming(index);
  const auto transitioning =
    !previous_epoch || *previous_epoch != source_epoch;

  if (op::maximum_metadata_source_partitions < shards) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::malformed_state,
      "bucket-index topology exceeds the supported shard limit");
  }

  std::vector<op::metadata_source_epoch_partition> partitions;
  partitions.reserve(shards);

  for (auto first = std::uint32_t {0}; first < shards;) {
    if (auto interruption = native_observation_interruption_for(
          cancellation, deadline)) {
      return std::unexpected(std::move(*interruption));
    }

    const auto count = std::min(
      maximum_rados_metadata_source_parallel_operations,
      static_cast<std::size_t>(shards - first));
    std::vector<native_observation_probe> probes;
    probes.reserve(count);

    for (auto offset = std::size_t {0}; offset < count; ++offset) {
      const auto ordinal = first + static_cast<std::uint32_t>(offset);
      probes.push_back({
        .ordinal = ordinal,
        .object = bucket_index_object(bucket, index.gen, naming, ordinal)
      });
    }

    auto binding_required = false;
    for (auto& probe : probes) {
      if (transitioning) {
        auto& operation = probe.operation.emplace();
        cls_rgw_bucket_salad_source_bind(
          operation,
          previous_epoch.value_or({}),
          source_epoch,
          probe.output,
          probe.method_status);
        continue;
      }

    }

    run_native_partition_operations(io, probes, yield);

    if (auto interruption = native_observation_interruption_for(
          cancellation, deadline)) {
      return std::unexpected(std::move(*interruption));
    }

    for (auto& probe : probes) {
      if (transitioning) {
        auto status = check_native_partition_probe(probe);

        if (!status) {
          return std::unexpected(std::move(status.error()));
        }

        continue;
      }

      auto source = decode_native_partition_probe(probe);

      if (!source) {
        return std::unexpected(std::move(source.error()));
      }

      if (std::empty(source->source_epoch)) {
        if (0 != source->invalidation_generation ||
            !std::empty(source->invalidation_reason)) {
          return native_failure(
            op::metadata_source_lifecycle_failure_kind::transition_incomplete,
            "unbound bucket-index shard is invalidated");
        }

        probe.binding_required = true;
        binding_required = true;
        continue;
      }

      if (source->source_invalidation_generation !=
            source->invalidation_generation ||
          !std::empty(source->invalidation_reason)) {
        return native_failure(
          op::metadata_source_lifecycle_failure_kind::transition_incomplete,
          "bucket-index shard is invalidated");
      }

      if (source->source_epoch != source_epoch) {
        return native_failure(
          op::metadata_source_lifecycle_failure_kind::authority_mismatch,
          "bucket-index shard has another source epoch");
      }
    }

    if (binding_required) {
      for (auto& probe : probes) {
        if (!probe.binding_required) {
          continue;
        }

        probe.output.clear();
        auto& operation = probe.operation.emplace();
        cls_rgw_bucket_salad_source_bind(
          operation,
          source_epoch,
          source_epoch,
          probe.output,
          probe.method_status);
      }

      run_native_partition_operations(io, probes, yield, true);

      if (auto interruption = native_observation_interruption_for(
            cancellation, deadline)) {
        return std::unexpected(std::move(*interruption));
      }
    }

    for (auto& probe : probes) {
      if (probe.binding_required) {
        auto status = check_native_partition_probe(probe);

        if (!status) {
          return std::unexpected(std::move(status.error()));
        }
      }

      partitions.push_back({
        .ordinal = probe.ordinal,
        .object = std::move(probe.object)
      });
    }

    first += static_cast<std::uint32_t>(count);
  }

  return partitions;
}

data::bucket_identity native_bucket_identity(const RGWBucketInfo& info)
{
  return {
    .tenant = info.bucket.tenant,
    .name = info.bucket.name,
    .instance = info.bucket.bucket_id
  };
}

auto native_revision(const obj_version& version)
  -> std::expected<op::metadata_source_revision,
                   op::metadata_source_lifecycle_failure>
try
{
  op::metadata_source_revision result {
    .version = version.ver,
    .tag = version.tag
  };

  op::validate_metadata_source_revision(result);

  return result;
} catch (const std::invalid_argument& e) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::malformed_state, e.what());
}

std::expected<std::string, op::metadata_source_lifecycle_failure>
native_operation(const std::string_view kind,
                 const op::metadata_source_revision& revision)
{
  auto operation = std::string {kind} + ':' + revision.tag + ':' +
                   std::to_string(revision.version);

  if (!op::valid_metadata_source_lifecycle_operation(operation)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::malformed_state,
      "native bucket-instance revision cannot identify a lifecycle operation");
  }

  return operation;
}

std::expected<op::metadata_source_revision,
              op::metadata_source_lifecycle_failure>
next_native_revision(const RGWBucketInfo& info)
{
  if (0 != info.objv_tracker.write_version.ver) {
    return native_revision(info.objv_tracker.write_version);
  }

  auto revision = info.objv_tracker.read_version;

  if (std::numeric_limits<decltype(revision.ver)>::max() == revision.ver) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::malformed_state,
      "native bucket-instance revision overflow");
  }

  ++revision.ver;

  return native_revision(revision);
}

librados::IoCtx open_native_pool(librados::Rados& cluster,
                                 const rgw_pool& pool)
{
  if (pool.empty()) {
    throw std::invalid_argument {
      "SALad native lifecycle requires a configured RADOS pool"
    };
  }

  librados::IoCtx io;
  const auto status = cluster.ioctx_create(pool.name.c_str(), io);

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "open SALad native lifecycle pool");
  }

  io.set_namespace(pool.ns);

  return io;
}

op::metadata_source_lifecycle_result adopt_native_source(
  auto& lifecycle,
  const op::metadata_source_revision& revision,
  const std::stop_token cancellation)
{
  auto operation = native_operation("adopt", revision);

  if (!operation) {
    return std::unexpected(std::move(operation.error()));
  }

  auto begun = lifecycle.begin_creation(*operation, revision, cancellation);

  if (!begun) {
    return begun;
  }

  return lifecycle.publish_stable(*operation, cancellation);
}

bool continues_native_reshard(
  const std::optional<const RGWBucketInfo&> previous,
  const RGWBucketInfo& intended) noexcept
{
  return intended.layout.target_index ||
         (previous && previous->layout.target_index);
}

rados_metadata_source_transition_result join_changing_source(
  auto& lifecycle,
  const data::bucket_identity& bucket,
  const op::metadata_source_revision& current_revision,
  const op::metadata_source_revision& authority_revision,
  op::metadata_source_lifecycle_failure failure,
  const std::stop_token cancellation)
{
  auto status = lifecycle.status();

  if (!status) {
    return std::unexpected(std::move(status.error()));
  }

  if (op::metadata_source_lifecycle_phase::changing != status->phase ||
      op::metadata_source_lifecycle_operation::change !=
        status->operation_kind) {
    return std::unexpected(std::move(failure));
  }

  auto continued = lifecycle.continue_change(
    status->operation, current_revision, authority_revision, cancellation);

  if (!continued) {
    return std::unexpected(std::move(continued.error()));
  }

  return rados_metadata_source_transition {
    .bucket = bucket,
    .operation = std::move(status->operation)
  };
}

std::expected<op::metadata_source_pool,
              op::metadata_source_lifecycle_failure>
native_pool(librados::Rados& cluster,
            const rgw_pool& pool,
            const std::string_view purpose)
{
  if (pool.empty()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      std::string {purpose} + " is not configured");
  }

  const auto id = cluster.pool_lookup(pool.name.c_str());

  if (-ENOENT == id) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      std::string {purpose} + " '" + pool.name + "' does not exist yet");
  }

  if (id < 0) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::source_unavailable,
      "cannot resolve " + std::string {purpose});
  }

  return op::metadata_source_pool {
    .id = id,
    .name = pool.name,
    .ns = pool.ns
  };
}

using native_pool_result =
  std::expected<std::pair<op::metadata_source_pool,
                         std::vector<op::metadata_source_pool>>,
                op::metadata_source_lifecycle_failure>;

native_pool_result native_pools(
  librados::Rados& cluster,
  const RGWBucketInfo& bucket,
  const RGWZoneParams& zone)
{
  const auto placement = rgw::salad::rados::placement_for(bucket, zone);
  if (!placement) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      "bucket head placement is absent from the observed zone configuration");
  }

  auto index = native_pool(cluster, placement->index, "bucket index pool");
  if (!index) {
    return std::unexpected(std::move(index.error()));
  }

  auto head = native_pool(cluster, placement->head, "bucket head pool");
  if (!head) {
    return std::unexpected(std::move(head.error()));
  }

  // User-visible heads use bucket placement; tail storage classes remain manifest-owned:
  std::vector<op::metadata_source_pool> data;
  data.push_back(std::move(*head));

  return std::pair {std::move(*index), std::move(data)};
}

native_authority_result observe_native_authority(
  const librados::IoCtx& domain_root,
  const librados::IoCtx& zone_root,
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline,
  const std::optional<const RGWBucketInfo&> bucket_info,
  optional_yield yield)
{
  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  native_read_result<RGWBucketInfo> native_bucket;

  if (bucket_info) {
    native_bucket = versioned_native_value<RGWBucketInfo> {
      .value = *bucket_info,
      .revision = {
        .version = bucket_info->objv_tracker.read_version.ver,
        .tag = bucket_info->objv_tracker.read_version.tag
      }
    };
  }

  if (!bucket_info) {
    native_bucket = read_versioned_native_value<RGWBucketInfo>(
      domain_root, bucket_instance_object(bucket), "bucket-instance authority", yield);
  }

  if (!native_bucket) {
    return std::unexpected(std::move(native_bucket.error()));
  }

  if (!*native_bucket) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      "bucket-instance authority is absent");
  }

  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  const auto& info = (*native_bucket)->value;

  if (rgw::BucketReshardState::None != info.layout.resharding ||
      info.layout.target_index ||
      rgw::BucketIndexType::Normal != info.layout.current_index.layout.type ||
      rgw::BucketHashType::Mod !=
        info.layout.current_index.layout.normal.hash_type) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::transition_incomplete,
      "bucket-index topology is not stable and enumerable");
  }

  auto native_zone = read_versioned_native_value<RGWZoneParams>(
    zone_root, zone_object(scope.zone_id), "zone placement authority", yield);

  if (!native_zone) {
    return std::unexpected(std::move(native_zone.error()));
  }

  if (!*native_zone) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::authority_mismatch,
      "zone placement authority is absent");
  }

  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  return native_authority_observation {
    .bucket = std::move(**native_bucket),
    .zone = std::move(**native_zone)
  };
}

} // namespace

op::metadata_source_epoch_partition rados_metadata_source_partition_for(
  const op::metadata_source_lifecycle_source& source,
  const std::uint32_t ordinal)
{
  op::validate_metadata_source_lifecycle_source(source);

  if (source.description.index.shards <= ordinal) {
    throw std::out_of_range {
      "SALad metadata source partition ordinal is out of range"
    };
  }

  return {
    .ordinal = ordinal,
    .object = bucket_index_object(
      source.description.bucket,
      source.description.index_generation,
      source.partition_naming,
      ordinal)
  };
}

int metadata_source_lifecycle_errno(
  const op::metadata_source_lifecycle_failure_kind kind) noexcept
{
  switch (kind) {
  default:
  case op::metadata_source_lifecycle_failure_kind::source_unavailable:
  case op::metadata_source_lifecycle_failure_kind::malformed_state:
    return -EIO;
  case op::metadata_source_lifecycle_failure_kind::invalid_request:
    return -EINVAL;
  case op::metadata_source_lifecycle_failure_kind::not_found:
    return -ENOENT;
  case op::metadata_source_lifecycle_failure_kind::transition_incomplete:
  case op::metadata_source_lifecycle_failure_kind::retirement_backlog:
    return -EBUSY;
  case op::metadata_source_lifecycle_failure_kind::conflicting_transition:
  case op::metadata_source_lifecycle_failure_kind::authority_mismatch:
  case op::metadata_source_lifecycle_failure_kind::conflict_retry_limit:
  case op::metadata_source_lifecycle_failure_kind::cancelled:
    return -ECANCELED;
  }
}

rados_metadata_source_lifecycle::rados_metadata_source_lifecycle(
  librados::Rados& cluster,
  const rgw_pool& domain_root,
  const rgw_pool& zone_root,
  std::string zone,
  optional_yield yield)
  : cluster(cluster),
    domain_root(open_native_pool(cluster, domain_root)),
    zone_root(open_native_pool(cluster, zone_root)),
    scope(native_source_scope(cluster, std::move(zone))),
    yield(yield)
{}

rados_metadata_source_transition_result
rados_metadata_source_lifecycle::begin_write(
  const std::optional<const RGWBucketInfo&> previous,
  const RGWBucketInfo& intended,
  const std::stop_token cancellation)
{
  const auto bucket = native_bucket_identity(intended);

  if (!op::valid_metadata_source_bucket(bucket)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native bucket-instance write has an invalid identity");
  }

  auto next_revision = next_native_revision(intended);

  if (!next_revision) {
    return std::unexpected(std::move(next_revision.error()));
  }

  auto operation = native_operation("write", *next_revision);

  if (!operation) {
    return std::unexpected(std::move(operation.error()));
  }

  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };
  auto& lifecycle = context.lifecycle;

  if (!previous) {
    auto begun = lifecycle.begin_creation(
      *operation, *next_revision, cancellation);

    if (!begun) {
      return std::unexpected(std::move(begun.error()));
    }

    return rados_metadata_source_transition {
      .bucket = bucket,
      .operation = std::move(*operation)
    };
  }

  if (native_bucket_identity(*previous) != bucket) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native bucket-instance update changes bucket identity");
  }

  auto current_revision = native_revision(
    previous->objv_tracker.read_version);

  if (!current_revision) {
    return std::unexpected(std::move(current_revision.error()));
  }

  auto begun = lifecycle.begin_change(
    *operation, *next_revision, cancellation);

  if (!begun && op::metadata_source_lifecycle_failure_kind::not_found ==
                  begun.error().kind) {
    auto adopted = adopt_native_source(
      lifecycle, *current_revision, cancellation);

    if (!adopted) {
      return std::unexpected(std::move(adopted.error()));
    }

    begun = lifecycle.begin_change(
      *operation, *next_revision, cancellation);
  }

  if (!begun && op::metadata_source_lifecycle_failure_kind::
                  conflicting_transition == begun.error().kind) {
    if (continues_native_reshard(previous, intended)) {
      return join_changing_source(
        lifecycle,
        bucket,
        *current_revision,
        *next_revision,
        std::move(begun.error()),
        cancellation);
    }

    auto recovered = lifecycle.recover(cancellation);

    if (!recovered) {
      return std::unexpected(std::move(recovered.error()));
    }

    begun = lifecycle.begin_change(
      *operation, *next_revision, cancellation);
  }

  if (!begun) {
    return std::unexpected(std::move(begun.error()));
  }

  return rados_metadata_source_transition {
    .bucket = bucket,
    .operation = std::move(*operation)
  };
}

op::metadata_source_lifecycle_result
rados_metadata_source_lifecycle::complete_write(
  const rados_metadata_source_transition& transition,
  const RGWBucketInfo& current,
  const std::stop_token cancellation)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, transition.bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };
  context.backend.bucket_info = current;

  return context.lifecycle.publish_stable(
    transition.operation, cancellation);
}

op::metadata_source_lifecycle_result
rados_metadata_source_lifecycle::complete_current_write(
  const RGWBucketInfo& current,
  const std::stop_token cancellation)
{
  if (cancellation.stop_requested()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::cancelled,
      "native metadata source completion was cancelled");
  }

  const auto bucket = native_bucket_identity(current);

  if (!op::valid_metadata_source_bucket(bucket)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native bucket-instance completion has an invalid identity");
  }

  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };
  context.backend.bucket_info = current;
  auto status = context.lifecycle.status();

  if (!status) {
    return std::unexpected(std::move(status.error()));
  }

  if (op::metadata_source_lifecycle_operation::removal ==
      status->operation_kind) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::conflicting_transition,
      "native metadata source is being removed");
  }

  return context.lifecycle.publish_stable(
    status->operation, cancellation);
}

rados_metadata_source_transition_result
rados_metadata_source_lifecycle::begin_removal(
  const RGWBucketInfo& current,
  const std::stop_token cancellation)
{
  const auto bucket = native_bucket_identity(current);

  if (!op::valid_metadata_source_bucket(bucket)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native bucket-instance removal has an invalid identity");
  }

  auto revision = native_revision(current.objv_tracker.read_version);

  if (!revision) {
    return std::unexpected(std::move(revision.error()));
  }

  auto operation = native_operation("remove", *revision);

  if (!operation) {
    return std::unexpected(std::move(operation.error()));
  }

  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };
  auto& lifecycle = context.lifecycle;

  auto begun = lifecycle.begin_removal(
    *operation, *revision, cancellation);

  if (!begun && op::metadata_source_lifecycle_failure_kind::not_found ==
                  begun.error().kind) {
    auto adopted = adopt_native_source(lifecycle, *revision, cancellation);

    if (!adopted) {
      return std::unexpected(std::move(adopted.error()));
    }

    begun = lifecycle.begin_removal(*operation, *revision, cancellation);
  }

  if (!begun) {
    return std::unexpected(std::move(begun.error()));
  }

  return rados_metadata_source_transition {
    .bucket = bucket,
    .operation = std::move(*operation)
  };
}

op::metadata_source_lifecycle_result
rados_metadata_source_lifecycle::confirm_removal(
  const rados_metadata_source_transition& transition,
  const std::stop_token cancellation)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, transition.bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };
  context.backend.removal = op::metadata_source_removal_observation::removed;

  return context.lifecycle.confirm_removal(
    transition.operation, cancellation);
}

op::metadata_source_lifecycle_epoch_result
rados_metadata_source_lifecycle::open_epoch(
  const data::bucket_identity& bucket,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket, deadline, yield
  };

  return context.lifecycle.open_epoch(cancellation, deadline);
}

op::metadata_source_lifecycle_source_result
rados_metadata_source_lifecycle::open_read_source(
  const data::bucket_identity& bucket,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket, deadline, yield
  };
  auto source = context.lifecycle.open_stable_source(cancellation, deadline);

  if (!source) {
    return std::unexpected(std::move(source.error()));
  }

  const auto first_partition = rados_metadata_source_partition_for(*source, 0);
  auto authority = context.backend.observe_described_authority(
    source->description, first_partition.object, cancellation);

  if (!authority) {
    return std::unexpected(std::move(authority.error()));
  }

  return source;
}

op::metadata_source_authority_result
rados_metadata_source_lifecycle::observe_authority(
  const op::metadata_source_epoch& epoch,
  const std::stop_token cancellation)
{
  native_lifecycle_backend backend {
    cluster, domain_root, zone_root, scope,
    std::chrono::steady_clock::time_point::max(), yield
  };

  return backend.observe_authority(epoch, cancellation);
}

op::metadata_source_authority_result
rados_metadata_source_lifecycle::observe_described_authority(
  const op::metadata_source_epoch& epoch,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  native_lifecycle_backend backend {
    cluster, domain_root, zone_root, scope, deadline, yield
  };

  return backend.observe_described_authority(
    epoch, epoch.partitions.front().object, cancellation);
}

op::metadata_source_lifecycle_confirmation_result
rados_metadata_source_lifecycle::confirm_read_source(
  const op::metadata_source_lifecycle_source& source,
  const std::stop_token cancellation,
  const std::chrono::steady_clock::time_point deadline)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, source.description.bucket, deadline, yield
  };

  return context.lifecycle.confirm_stable_source(
    source, cancellation, deadline);
}

op::metadata_source_lifecycle_result
rados_metadata_source_lifecycle::recover(
  const data::bucket_identity& bucket,
  const std::stop_token cancellation)
{
  native_lifecycle_context context {
    cluster, domain_root, zone_root, scope, bucket,
    std::chrono::steady_clock::time_point::max(), yield
  };

  return context.lifecycle.recover(cancellation);
}

auto rados_metadata_source_lifecycle::recover_page(
  const std::string_view cursor,
  const std::size_t maximum,
  const std::stop_token cancellation)
  -> rados_metadata_source_recovery_page_result
try
{
  if (cancellation.stop_requested()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::cancelled,
      "metadata source recovery page was cancelled");
  }

  if (0 == maximum) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "metadata source recovery page requires a positive limit");
  }

  if (maximum_rados_metadata_source_recovery_page < maximum) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "metadata source recovery page exceeds its bounded limit");
  }

  auto io = rados_metadata_source_ledger_io(domain_root);
  auto discovered = list_lifecycles(io, scope, cursor, maximum);
  rados_metadata_source_recovery_page page {
    .next_cursor = std::move(discovered.next_cursor),
    .complete = discovered.complete
  };
  page.lifecycles.reserve(discovered.buckets.size());

  for (auto& bucket : discovered.buckets) {
    if (cancellation.stop_requested()) {
      return native_failure(
        op::metadata_source_lifecycle_failure_kind::cancelled,
        "metadata source recovery page was cancelled");
    }

    auto result = recover(bucket, cancellation);

    if (!result &&
        op::metadata_source_lifecycle_failure_kind::cancelled ==
          result.error().kind) {
      return std::unexpected(std::move(result.error()));
    }

    page.lifecycles.push_back({
      .bucket = std::move(bucket),
      .result = std::move(result)
    });
  }

  return page;
} catch (const std::invalid_argument& e) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::invalid_request, e.what());
} catch (const std::system_error& e) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::source_unavailable, e.what());
} catch (const std::runtime_error& e) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::malformed_state, e.what());
}

native_lifecycle_backend::native_lifecycle_backend(
  librados::Rados& cluster,
  const librados::IoCtx& domain_root,
  const librados::IoCtx& zone_root,
  const data::metadata_source_scope& scope,
  const std::chrono::steady_clock::time_point deadline,
  optional_yield yield)
  : cluster(cluster),
    domain_root(domain_root),
    zone_root(zone_root),
    scope(scope),
    deadline(deadline),
    yield(yield)
{
  if (!domain_root.is_valid() || !zone_root.is_valid() ||
      !op::valid_metadata_source_scope(this->scope)) {
    throw std::invalid_argument {
      "SALad native lifecycle backend requires native RGW authority"
    };
  }
}

op::metadata_source_lifecycle_observation_result
native_lifecycle_backend::observe_stable(
  const data::bucket_identity& bucket,
  const std::optional<std::string_view> previous_epoch,
  const std::string_view source_epoch,
  const std::stop_token cancellation)
{
  if (!op::valid_metadata_source_bucket(bucket) ||
      !op::valid_metadata_source_lifecycle_operation(source_epoch)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native metadata source observation has an invalid identity");
  }

  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  auto authority = observe_native_authority(
    domain_root, zone_root, scope, bucket, cancellation, deadline, bucket_info, yield);

  if (!authority) {
    return std::unexpected(std::move(authority.error()));
  }

  const auto& info = authority->bucket.value;
  const auto native_bucket = native_bucket_identity(info);
  auto pools = native_pools(cluster, info, authority->zone.value);

  if (!pools) {
    return std::unexpected(std::move(pools.error()));
  }

  auto& [index_pool, data_pools] = *pools;
  librados::IoCtx index_io;
  const auto index_status = cluster.ioctx_create(
    index_pool.name.c_str(), index_io);

  if (index_status < 0) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::source_unavailable,
      "cannot open the observed bucket-index pool");
  }

  index_io.set_namespace(index_pool.ns);

  const auto shards = rgw::num_shards(info.layout.current_index);
  auto partitions = observe_native_partitions(
    index_io, native_bucket, info.layout.current_index,
    previous_epoch, source_epoch, cancellation, deadline, yield);

  if (!partitions) {
    return std::unexpected(std::move(partitions.error()));
  }

  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  op::metadata_source_epoch result {
    .scope = scope,
    .epoch = std::string {source_epoch},
    .bucket = native_bucket,
    .bucket_marker = info.bucket.marker,
    .bucket_instance_revision = authority->bucket.revision,
    .placement_configuration_revision = authority->zone.revision,
    .index_generation = info.layout.current_index.gen,
    .index = {
      .kind = data::bucket_index_kind::normal,
      .shards = shards
    },
    .index_pool = std::move(index_pool),
    .data_pools = std::move(data_pools),
    .partitions = std::move(*partitions)
  };

  return op::metadata_source_lifecycle_observation {
    .source = std::move(result),
    .partition_naming = native_partition_naming(info.layout.current_index)
  };
}

op::metadata_source_authority_result
native_lifecycle_backend::observe_authority(
  const op::metadata_source_epoch& epoch,
  const std::stop_token cancellation)
try
{
  op::validate_metadata_source_epoch(epoch);

  return observe_described_authority(
    epoch, epoch.partitions.front().object, cancellation);
} catch (const std::invalid_argument& error) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::invalid_request,
    error.what());
} catch (const std::logic_error& error) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::malformed_state,
    error.what());
} catch (const std::runtime_error& error) {
  return native_failure(
    op::metadata_source_lifecycle_failure_kind::malformed_state,
    error.what());
}

op::metadata_source_authority_result
native_lifecycle_backend::observe_described_authority(
  const op::metadata_source_epoch& epoch,
  const std::string_view first_partition,
  const std::stop_token cancellation)
{
  if (scope != epoch.scope) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::authority_mismatch,
      "native metadata source belongs to another scope");
  }

  auto observed = observe_native_authority(
    domain_root, zone_root, scope, epoch.bucket, cancellation, deadline, std::nullopt, yield);

  if (!observed) {
    return std::unexpected(std::move(observed.error()));
  }

  if (auto interruption = native_observation_interruption_for(
        cancellation, deadline)) {
    return std::unexpected(std::move(*interruption));
  }

  auto pools = native_pools(
    cluster, observed->bucket.value, observed->zone.value);

  if (!pools) {
    return std::unexpected(std::move(pools.error()));
  }

  const auto& info = observed->bucket.value;
  const auto& [index_pool, data_pools] = *pools;

  if (info.bucket.marker != epoch.bucket_marker ||
      first_partition != bucket_index_object(
        native_bucket_identity(info), info.layout.current_index.gen,
        native_partition_naming(info.layout.current_index), 0) ||
      info.layout.current_index.gen != epoch.index_generation ||
      rgw::num_shards(info.layout.current_index) != epoch.index.shards ||
      !op::same_metadata_source_pool(epoch.index_pool, {index_pool.id, index_pool.ns}) ||
      !op::metadata_source_pools_cover(epoch.data_pools, data_pools)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::authority_mismatch,
      "native metadata authority changed from the source epoch");
  }

  return op::metadata_source_authority {
    .scope = scope,
    .bucket_instance_revision = epoch.bucket_instance_revision,
    .placement_configuration_revision = epoch.placement_configuration_revision
  };
}

op::metadata_source_removal_result
native_lifecycle_backend::observe_removal(
  const data::bucket_identity& bucket,
  const std::stop_token cancellation)
{
  if (removal) {
    return *removal;
  }

  if (!op::valid_metadata_source_bucket(bucket)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native metadata source removal has an invalid identity");
  }

  if (cancellation.stop_requested()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::cancelled,
      "native metadata source removal observation was cancelled");
  }

  librados::IoCtx io;
  io.dup(domain_root);
  librados::ObjectReadOperation operation;
  operation.assert_exists();
  const auto status = rgw_rados_operate(
    nullptr, io, bucket_instance_object(bucket), std::move(operation), nullptr, yield);

  if (status < 0 && -ENOENT != status) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::source_unavailable,
      "cannot observe bucket-instance removal");
  }

  if (cancellation.stop_requested()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::cancelled,
      "native metadata source removal observation was cancelled");
  }

  return -ENOENT == status
    ? op::metadata_source_removal_observation::removed
    : op::metadata_source_removal_observation::present;
}

op::metadata_source_retirement_result
native_lifecycle_backend::retire_source(
  const data::bucket_identity& bucket,
  const op::metadata_source_lifecycle_source& source,
  const std::stop_token cancellation)
{
  if (!op::valid_metadata_source_bucket(bucket)) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request,
      "native metadata source retirement has an invalid bucket");
  }

  try {
    op::validate_metadata_source_lifecycle_source(source);
  } catch (const std::logic_error& e) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::invalid_request, e.what());
  }

  if (source.description.scope != scope ||
      source.description.bucket != bucket) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::authority_mismatch,
      "native metadata source retirement belongs to another source");
  }

  if (cancellation.stop_requested()) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::cancelled,
      "native metadata source retirement was cancelled");
  }

  const auto& description = source.description;
  librados::IoCtx io;
  const auto open_status = cluster.ioctx_create2(description.index_pool.id, io);

  if (-ENOENT == open_status) {
    return op::metadata_source_retirement_outcome::retired;
  }

  if (open_status < 0) {
    return native_failure(
      op::metadata_source_lifecycle_failure_kind::source_unavailable,
      "cannot reopen the retained bucket-index pool");
  }

  io.set_namespace(description.index_pool.ns);
  auto blocked = false;

  for (auto first = std::uint32_t {0};
       first < description.index.shards;) {
    const auto count = std::min(
      maximum_rados_metadata_source_parallel_operations,
      static_cast<std::size_t>(description.index.shards - first));
    std::vector<native_observation_probe> probes;
    probes.reserve(count);

    for (auto offset = std::size_t {0}; offset < count; ++offset) {
      const auto ordinal = first + static_cast<std::uint32_t>(offset);
      probes.push_back({
        .object = bucket_index_object(
          bucket,
          description.index_generation,
          source.partition_naming,
          ordinal)
      });
      cls_rgw_bucket_salad_source_retire(probes.back().operation.emplace());
    }

    run_native_partition_operations(io, probes, yield);

    if (cancellation.stop_requested()) {
      return native_failure(
        op::metadata_source_lifecycle_failure_kind::cancelled,
        "native metadata source retirement was cancelled");
    }

    for (const auto& probe : probes) {
      if (0 == probe.status || -ENOENT == probe.status) {
        continue;
      }

      if (-EBUSY == probe.status) {
        blocked = true;

        continue;
      }

      return native_failure(
        op::metadata_source_lifecycle_failure_kind::source_unavailable,
        "cannot retire a retained bucket-index shard");
    }

    first += static_cast<std::uint32_t>(count);
  }

  return blocked
    ? op::metadata_source_retirement_outcome::blocked
    : op::metadata_source_retirement_outcome::retired;
}

} // namespace rgw::salad::integration
