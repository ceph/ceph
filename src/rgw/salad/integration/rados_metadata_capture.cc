// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_metadata_capture.h"

#include "salad/integration/rados_metadata_source_ledger.h"
#include "salad/integration/rados_object_metadata.h"
#include "salad/integration/rgw_metadata_source_work.h"
#include "operation/metadata_source_baseline.h"
#include "plumbing/rgw_bridge.h"
#include "codec/zpp.h"

#include "cls/rgw/cls_rgw_client.h"

#include "include/buffer.h"
#include <ceph-datum.h>
#include "rgw_common.h"

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <expected>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace {

namespace op = operation;
namespace bridge = plumbing::rgw_bridge;

static_assert(op::maximum_metadata_capture_page_bytes <
              op::maximum_metadata_transaction_bytes);
static_assert(rgw_cls_salad_outbox_entry::maximum_mutation_bytes <
              op::maximum_metadata_capture_page_bytes);
static_assert(3 + 3 * op::maximum_metadata_source_identity_bytes <=
              rgw_cls_salad_retention::maximum_capture_bytes);

struct capture_invalidation final {
  std::string reason;
};

template <typename ValueT>
using native_capture_result =
  std::expected<ValueT, capture_invalidation>;

std::unexpected<op::metadata_capture_failure> capture_failure(
  const op::metadata_capture_failure_kind kind,
  std::string reason)
{
  return std::unexpected {op::metadata_capture_failure {
    .kind = kind,
    .reason = std::move(reason)
  }};
}

op::metadata_capture_failure_kind capture_failure_kind_for(
  const op::metadata_source_lifecycle_failure_kind kind) noexcept
{
  switch (kind) {
  default:
  case op::metadata_source_lifecycle_failure_kind::source_unavailable:
    return op::metadata_capture_failure_kind::source_unavailable;
  case op::metadata_source_lifecycle_failure_kind::invalid_request:
    return op::metadata_capture_failure_kind::invalid_request;
  case op::metadata_source_lifecycle_failure_kind::not_found:
  case op::metadata_source_lifecycle_failure_kind::conflicting_transition:
  case op::metadata_source_lifecycle_failure_kind::authority_mismatch:
  case op::metadata_source_lifecycle_failure_kind::transition_incomplete:
  case op::metadata_source_lifecycle_failure_kind::retirement_backlog:
    return op::metadata_capture_failure_kind::unsupported_source;
  case op::metadata_source_lifecycle_failure_kind::malformed_state:
    return op::metadata_capture_failure_kind::malformed_state;
  case op::metadata_source_lifecycle_failure_kind::conflict_retry_limit:
    return op::metadata_capture_failure_kind::conflict_retry_limit;
  case op::metadata_source_lifecycle_failure_kind::cancelled:
    return op::metadata_capture_failure_kind::cancelled;
  }
}

std::unexpected<op::metadata_capture_failure> capture_failure(
  op::metadata_source_lifecycle_failure failure)
{
  return capture_failure(
    capture_failure_kind_for(failure.kind), std::move(failure.reason));
}

std::unexpected<op::metadata_continuous_failure> continuous_failure(
  const op::metadata_continuous_failure_kind kind,
  std::string reason)
{
  return std::unexpected {op::metadata_continuous_failure {
    .kind = kind,
    .reason = std::move(reason)
  }};
}

std::unexpected<op::metadata_continuous_failure> continuous_failure(
  op::metadata_source_lifecycle_failure failure)
{
  auto kind = op::metadata_continuous_failure_kind::source_unavailable;

  switch (failure.kind) {
  default:
  case op::metadata_source_lifecycle_failure_kind::source_unavailable:
  case op::metadata_source_lifecycle_failure_kind::not_found:
  case op::metadata_source_lifecycle_failure_kind::conflict_retry_limit:
    break;
  case op::metadata_source_lifecycle_failure_kind::invalid_request:
    kind = op::metadata_continuous_failure_kind::invalid_request;
    break;
  case op::metadata_source_lifecycle_failure_kind::authority_mismatch:
  case op::metadata_source_lifecycle_failure_kind::conflicting_transition:
  case op::metadata_source_lifecycle_failure_kind::transition_incomplete:
  case op::metadata_source_lifecycle_failure_kind::retirement_backlog:
    kind = op::metadata_continuous_failure_kind::authority_mismatch;
    break;
  case op::metadata_source_lifecycle_failure_kind::malformed_state:
    kind = op::metadata_continuous_failure_kind::malformed_state;
    break;
  case op::metadata_source_lifecycle_failure_kind::cancelled:
    kind = op::metadata_continuous_failure_kind::cancelled;
    break;
  }

  return continuous_failure(kind, std::move(failure.reason));
}

librados::IoCtx open_epoch_pool(librados::Rados& cluster,
                                const op::metadata_source_pool& pool)
{
  librados::IoCtx io;
  const auto status = cluster.ioctx_create2(pool.id, io);

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "open a captured metadata source pool");
  }

  io.set_namespace(pool.ns);

  return io;
}

// A baseline may join many HEADs from one pool; reuse its I/O context for the
// bounded page rather than opening another context for every record:
struct data_pool_cache final {
  librados::Rados& cluster;
  std::span<const op::metadata_source_pool> admitted;
  std::map<std::int64_t, librados::IoCtx> opened;

  native_capture_result<std::reference_wrapper<librados::IoCtx>> get(
    const std::int64_t id)
  {
    if (const auto found = opened.find(id); std::ranges::end(opened) != found) {
      return std::ref(found->second);
    }

    const auto pool = std::ranges::find(
      admitted, id, &op::metadata_source_pool::id);

    if (std::ranges::end(admitted) == pool) {
      return std::unexpected {capture_invalidation {
        .reason = "bucket-index row names an unauthorized object HEAD pool"
      }};
    }

    const auto stored = opened.emplace(
      id, open_epoch_pool(cluster, *pool)).first;

    return std::ref(stored->second);
  }
};

bool account_materialized_record(
  std::size_t& bytes,
  datum::binary_buffer& scratch,
  const auto& record)
{
  datum::to_bytes(record, scratch);

  if (op::maximum_metadata_capture_page_bytes < bytes ||
      op::maximum_metadata_capture_page_bytes - bytes < scratch.size()) {
    return false;
  }

  bytes += scratch.size();

  return true;
}

bool valid_materialized_page_size(const auto& page)
{
  return datum::to_bytes(page).size() <=
         op::maximum_metadata_capture_page_bytes;
}

std::string baseline_cursor_for(const cls_rgw_obj_key& marker)
{
  ceph::buffer::list encoded;
  encode(marker, encoded);

  return encoded.to_str();
}

cls_rgw_obj_key baseline_marker_from(const std::string_view cursor)
{
  if (cursor.empty()) {
    return {};
  }

  ceph::buffer::list encoded;
  encoded.append(cursor.data(), cursor.size());
  auto input = std::cbegin(encoded);
  cls_rgw_obj_key marker;

  if (!datum::try_decode(marker, input)) {
    throw std::invalid_argument {
      "SALad metadata capture has an invalid native index cursor"
    };
  }

  if (0 != input.get_remaining()) {
    throw std::invalid_argument {
      "SALad metadata capture index cursor has trailing data"
    };
  }

  return marker;
}

native_capture_result<data::object_metadata_record> read_asserted_head(
  data_pool_cache& pools,
  const data::bucket_identity& identity,
  const std::string& bucket_marker,
  const rgw_bucket_dir_entry& entry,
  const optional_yield y = null_yield)
{
  if (0 == entry.ver.epoch) {
    return std::unexpected {capture_invalidation {
      .reason = "bucket-index row has no authorized object HEAD version"
    }};
  }

  auto selected_pool = pools.get(entry.ver.pool);

  if (!selected_pool) {
    return std::unexpected(std::move(selected_pool.error()));
  }

  auto& io = selected_pool->get();
  rgw_bucket bucket {
    identity.tenant, identity.name, identity.instance
  };
  bucket.marker = bucket_marker;
  const auto object_key = rgw_obj_key {entry.key};

  if (object_key.get_loc() != entry.locator) {
    return std::unexpected {capture_invalidation {
      .reason = "bucket-index row and object HEAD locator disagree"
    }};
  }

  const rgw_obj object {bucket, object_key};
  std::string object_name;
  std::string locator;
  get_obj_bucket_and_oid_loc(object, object_name, locator);

  io.locator_set_key(locator);
  std::uint64_t head_data_bytes = 0;
  struct timespec ignored_mtime;
  std::map<std::string, ceph::buffer::list> attrs;
  auto stat_status = 0;
  auto attrs_status = 0;
  librados::ObjectReadOperation read_operation;
  read_operation.assert_version(entry.ver.epoch);
  read_operation.stat2(&head_data_bytes, &ignored_mtime, &stat_status);
  read_operation.getxattrs(&attrs, &attrs_status);
  ceph::buffer::list ignored;
  version_t observed_version = 0;
  const auto status = rgw_rados_operate(
    nullptr, io, object_name, std::move(read_operation), &ignored, y, 0, nullptr, &observed_version);

  if (-ENOENT == status || -ERANGE == status || -ECANCELED == status) {
    return std::unexpected {capture_invalidation {
      .reason = "asserted object HEAD is absent or changed"
    }};
  }

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "read an asserted metadata source object HEAD");
  }

  if (stat_status < 0 || attrs_status < 0 ||
      entry.ver.epoch != observed_version) {
    return std::unexpected {capture_invalidation {
      .reason = "object HEAD read did not prove its asserted version"
    }};
  }

  auto listing = bridge::bucket_index_entry_for(identity, entry);

  return data::object_metadata_record {
    .version = op::object_version_record_for(listing),
    .storage = {
      .object = listing.object,
      .storage_version = {
        .pool = entry.ver.pool,
        .epoch = entry.ver.epoch
      },
      .hints = {
        .compressed = attrs.contains(RGW_ATTR_COMPRESSION),
        .has_head_data = 0 != head_data_bytes,
        .head_data_bytes = head_data_bytes
      }
    },
    .attrs = metadata_source_attrs_for(attrs),
    .multipart_parts_count = multipart_parts_count_for(attrs)
  };
}

native_capture_result<op::metadata_capture_baseline_page>
read_baseline_page(
  librados::Rados& cluster,
  const op::metadata_source_epoch& epoch,
  const op::metadata_source_partition_progress& progress,
  const std::uint32_t maximum)
{
  auto io = open_epoch_pool(cluster, epoch.index_pool);
  auto marker = baseline_marker_from(progress.baseline_cursor);
  rgw_cls_list_ret listed;
  librados::ObjectReadOperation read_operation;
  cls_rgw_bucket_list_op(
    read_operation, marker, {}, {}, maximum, true, &listed);
  ceph::buffer::list ignored;
  const auto status = io.operate(
    progress.partition.object, &read_operation, &ignored);

  if (RGWBIAdvanceAndRetryError != status && status < 0) {
    throw rados_metadata_journal_error(
      status, "read a metadata source bucket-index page");
  }

  op::metadata_capture_baseline_page page {
    .partition = progress.partition,
    .number = progress.baseline_pages,
    .cursor = progress.baseline_cursor,
    .complete = !listed.is_truncated
  };

  if (RGWBIAdvanceAndRetryError == status) {
    page.complete = false;
    page.next_cursor = baseline_cursor_for(listed.marker);
    op::validate_metadata_capture_baseline_page(page);

    return page;
  }

  page.changes.reserve(listed.dir.m.size());
  data_pool_cache pools {cluster, epoch.data_pools};
  std::optional<cls_rgw_obj_key> last_marker;
  datum::binary_buffer encoded_record;
  auto materialized_bytes = std::size_t {0};
  auto page_full = false;

  for (const auto& entry : listed.dir.m | std::views::values) {
    if (!entry.pending_map.empty()) {
      return std::unexpected {capture_invalidation {
        .reason = "bucket-index baseline contains an unresolved update"
      }};
    }

    auto listing = bridge::bucket_index_entry_for(epoch.bucket, entry);
    op::metadata_source_baseline_record record {
      .listing = listing,
      .asserted_head_version = {
        .pool = entry.ver.pool,
        .epoch = entry.ver.epoch
      }
    };
    auto head = std::optional<data::object_metadata_record> {};

    if (op::metadata_source_baseline_needs_head(listing)) {
      auto joined = read_asserted_head(pools, epoch.bucket, epoch.bucket_marker, entry);

      if (!joined) {
        return std::unexpected(std::move(joined.error()));
      }

      head = std::move(*joined);
    }

    auto projected = op::project_metadata_source_baseline(
      epoch, std::move(record), std::move(head));

    if (!projected) {
      return std::unexpected {capture_invalidation {
        .reason = "native baseline row has invalid canonical evidence"
      }};
    }

    if (*projected &&
        !account_materialized_record(
          materialized_bytes, encoded_record, **projected)) {
      if (!last_marker) {
        return std::unexpected {capture_invalidation {
          .reason = "canonical baseline record exceeds the page byte limit"
        }};
      }

      page_full = true;
      break;
    }

    if (*projected) {
      page.changes.push_back(std::move(**projected));
    }

    last_marker = entry.key;
  }

  if (page_full) {
    page.complete = false;
    page.next_cursor = baseline_cursor_for(*last_marker);
  }

  if (!page.complete && !page_full) {
    page.next_cursor = baseline_cursor_for(listed.marker);
  }

  op::validate_metadata_capture_baseline_page(page);

  if (!valid_materialized_page_size(page)) {
    return std::unexpected {capture_invalidation {
      .reason = "canonical baseline page exceeds its durable byte limit"
    }};
  }

  return page;
}

native_capture_result<op::metadata_capture_event_page> read_event_page(
  librados::IoCtx& io,
  const std::string& object,
  const op::metadata_source_epoch& epoch,
  const op::metadata_source_partition_progress& progress,
  const std::uint32_t maximum)
{
  const auto after = progress.events_captured_through.value_or(
    *progress.event_lower);
  rgw_cls_salad_outbox_list_ret listed;
  const auto status = cls_rgw_bucket_salad_outbox_list(
    io, object, rgw_metadata_event_marker_for(after), maximum, listed);

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "read captured metadata source events");
  }

  op::metadata_capture_event_page page {
    .partition = progress.partition,
    .number = progress.event_pages,
    .after = after,
    .through = after
  };
  page.events.reserve(listed.records.size());
  datum::binary_buffer encoded_record;
  auto materialized_bytes = std::size_t {0};
  auto expected = op::metadata_source_event_position {
    .value = 1 + after.value
  };

  for (const auto& record : listed.records) {
    const auto position = rgw_metadata_event_position_from(record.marker);

    if (!position || *position != expected) {
      return std::unexpected {capture_invalidation {
        .reason = "captured metadata source event sequence has a gap"
      }};
    }

    if (*progress.event_upper < *position) {
      break;
    }

    if (!record.event.invalidation_reason.empty()) {
      return std::unexpected {capture_invalidation {
        .reason = record.event.invalidation_reason
      }};
    }

    if (record.event.source.tenant != epoch.bucket.tenant ||
        record.event.source.bucket_name != epoch.bucket.name ||
        record.event.source.bucket_instance != epoch.bucket.instance) {
      return std::unexpected {capture_invalidation {
        .reason = "captured metadata source event names another bucket"
      }};
    }

    try {
      op::metadata_capture_event_record captured {
        .position = *position,
        .event = rgw_metadata_source_event_for(record.event)
      };

      if (!account_materialized_record(
            materialized_bytes, encoded_record, captured)) {
        if (page.events.empty()) {
          return std::unexpected {capture_invalidation {
            .reason = "canonical source event exceeds the page byte limit"
          }};
        }

        break;
      }

      page.events.push_back(std::move(captured));
    } catch (const std::logic_error&) {
      return std::unexpected {capture_invalidation {
        .reason = "captured metadata source event is not canonical"
      }};
    } catch (const std::runtime_error&) {
      return std::unexpected {capture_invalidation {
        .reason = "captured metadata source event is not canonical"
      }};
    }

    page.through = *position;
    ++expected.value;
  }

  if (page.events.empty()) {
    return std::unexpected {capture_invalidation {
      .reason = "captured metadata source event sequence is incomplete"
    }};
  }

  page.complete = page.through == *progress.event_upper;
  op::validate_metadata_capture_event_page(page);

  if (!valid_materialized_page_size(page)) {
    return std::unexpected {capture_invalidation {
      .reason = "canonical source event page exceeds its durable byte limit"
    }};
  }

  return page;
}

std::uint64_t current_time_nanoseconds() noexcept
{
  const auto value = std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::system_clock::now().time_since_epoch()).count();

  return value < 0 ? 0 : static_cast<std::uint64_t>(value);
}

native_capture_result<rgw_bucket_dir_entry> read_work_index_entry(
  librados::IoCtx& io,
  const std::string& object,
  const op::metadata_source_work& work,
  const rgw_cls_salad_outbox_entry& staged,
  const optional_yield y)
{
  std::string instance;

  switch (staged.current_action) {
  default:
    return std::unexpected {capture_invalidation {
      .reason = "staged metadata source work has an invalid current action"
    }};
  case rgw_cls_salad_current_action::clear:
    return std::unexpected {capture_invalidation {
      .reason = "staged metadata source removal cannot join an object HEAD"
    }};
  case rgw_cls_salad_current_action::unchanged:
    instance = work.object.instance;
    break;
  case rgw_cls_salad_current_action::set:
    instance = staged.current_instance;
    break;
  }

  const rgw_obj_key native_object {
    work.object.name, instance, work.object.ns
  };
  const cls_rgw_obj_key index_key {
    native_object.get_index_key_name(), instance
  };
  const auto index_type = instance.empty()
    ? BIIndexType::Plain
    : BIIndexType::Instance;
  rgw_cls_bi_get_op query;
  query.key = index_key;
  query.type = index_type;
  buffer::list request;
  buffer::list response;
  encode(query, request);
  auto method_status = 0;
  librados::ObjectReadOperation index_read;
  index_read.exec(cls::rgw::method::bi_get, request, &response, &method_status);
  const auto transport = rgw_rados_operate(
    nullptr, io, object, std::move(index_read), nullptr, y);
  const auto status = transport < 0 ? transport : method_status;

  if (-ENOENT == status) {
    return std::unexpected {capture_invalidation {
      .reason = "metadata source repair cannot find its index row"
    }};
  }

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "read a metadata source repair index row");
  }

  rgw_cls_bi_get_ret stored;
  auto cursor = std::cbegin(response);
  decode(stored, cursor);
  rgw_bucket_dir_entry entry;
  auto encoded = std::cbegin(stored.entry.data);

  if (!datum::try_decode(entry, encoded)) {
    return std::unexpected {capture_invalidation {
      .reason = "metadata source repair index row cannot be decoded"
    }};
  }

  if (0 != encoded.get_remaining() || entry.key != index_key ||
      entry.locator != work.locator ||
      !entry.pending_map.empty()) {
    return std::unexpected {capture_invalidation {
      .reason = "metadata source repair index row is not stable"
    }};
  }

  return entry;
}

rgw_metadata_source_join_result join_work_head(
  data_pool_cache& pools,
  const data::bucket_identity& bucket,
  const std::string& bucket_marker,
  rgw_metadata_source_partition& partition,
  const op::metadata_source_work& work,
  const rgw_cls_salad_outbox_entry& staged,
  auto&& check_control)
{
  check_control();
  if (work.object.bucket != bucket) {
    return std::unexpected {op::metadata_source_repair_failure {
      .kind = op::metadata_source_repair_failure_kind::invalidate,
      .reason = "metadata source repair work names another bucket"
    }};
  }

  auto entry = read_work_index_entry(
    partition.io, partition.object, work, staged, partition.yield);
  if (!entry) {
    return std::unexpected {op::metadata_source_repair_failure {
      .kind = op::metadata_source_repair_failure_kind::invalidate,
      .reason = std::move(entry.error().reason)
    }};
  }

  check_control();
  auto head = read_asserted_head(pools, bucket, bucket_marker, *entry, partition.yield);
  if (!head) {
    return std::unexpected {op::metadata_source_repair_failure {
      .kind = op::metadata_source_repair_failure_kind::invalidate,
      .reason = std::move(head.error().reason)
    }};
  }

  check_control();
  return rgw_metadata_source_join {
    .metadata = std::move(*head),
    .assertion = {.entry = std::move(*entry)}
  };
}

op::metadata_source_repair_result resolve_work(
  librados::Rados& cluster,
  const op::metadata_source_epoch& epoch,
  rgw_metadata_source_partition& partition,
  const op::metadata_source_work& work)
{
  if (work.object.bucket != epoch.bucket) {
    return std::unexpected {op::metadata_source_repair_failure {
      .kind = op::metadata_source_repair_failure_kind::invalidate,
      .reason = "metadata source repair work names another bucket"
    }};
  }
  data_pool_cache pools {cluster, epoch.data_pools};
  return resolve_rgw_metadata_source_work(
    partition,
    [&](const auto& current, const auto& staged) {
      return join_work_head(pools, epoch.bucket, epoch.bucket_marker,
                            partition, current, staged, [] {});
    }, work);
}

op::metadata_capture_partition_advance partition_advance(
  op::metadata_source_partition_progress progress,
  op::metadata_capture_materialization materialization = {})
{
  return {
    .progress = std::move(progress),
    .materialization = std::move(materialization)
  };
}

void invalidate_from_partition(
  op::metadata_source_partition_progress& progress,
  const op::metadata_source_partition_state& partition)
{
  if (!partition.invalidation_reason.empty()) {
    progress.invalidation_reason = partition.invalidation_reason;
  }
}

} // namespace

rados_metadata_capture_backend::rados_metadata_capture_backend(
  librados::Rados& cluster,
  rados_metadata_source_lifecycle& lifecycle,
  rados_metadata_capture_options options)
  : cluster(cluster), lifecycle(lifecycle), options(std::move(options))
{
  op::validate_metadata_source_repair_policy(this->options.repair);

  if (0 == this->options.page_records ||
      op::maximum_metadata_capture_page_records <
        this->options.page_records ||
      0 == this->options.maximum_attempts) {
    throw std::invalid_argument {
      "SALad native metadata capture options are invalid"
    };
  }
}

op::metadata_capture_epoch_result rados_metadata_capture_backend::open_epoch(
  const data::bucket_identity& bucket,
  const std::stop_token cancellation)
{
  auto opened = lifecycle.open_epoch(bucket, cancellation);

  if (!opened) {
    return capture_failure(std::move(opened.error()));
  }

  return std::move(*opened);
}

op::metadata_capture_authority_result
rados_metadata_capture_backend::observe_authority(
  const op::metadata_source_epoch& epoch,
  const std::stop_token cancellation)
{
  auto observed = lifecycle.open_epoch(epoch.bucket, cancellation);

  if (!observed) {
    const auto kind = observed.error().kind;

    if (op::metadata_source_lifecycle_failure_kind::not_found == kind ||
        op::metadata_source_lifecycle_failure_kind::conflicting_transition ==
          kind ||
        op::metadata_source_lifecycle_failure_kind::authority_mismatch ==
          kind ||
        op::metadata_source_lifecycle_failure_kind::transition_incomplete ==
          kind ||
        op::metadata_source_lifecycle_failure_kind::retirement_backlog ==
          kind) {
      return op::metadata_capture_authority_lost {
        .reason = std::move(observed.error().reason)
      };
    }

    return capture_failure(std::move(observed.error()));
  }

  if (**observed != epoch) {
    return op::metadata_capture_authority_lost {
      .reason = "native metadata source epoch changed"
    };
  }

  return op::metadata_source_authority {
    .scope = (*observed)->scope,
    .bucket_instance_revision = (*observed)->bucket_instance_revision,
    .placement_configuration_revision =
      (*observed)->placement_configuration_revision
  };
}

op::metadata_capture_partition_result
rados_metadata_capture_backend::advance_partition(
  const op::metadata_capture_name& capture,
  const op::metadata_source_epoch& epoch,
  const op::metadata_source_partition_progress& current,
  const std::stop_token cancellation)
{
  if (cancellation.stop_requested()) {
    return capture_failure(
      op::metadata_capture_failure_kind::cancelled,
      "native metadata capture was cancelled");
  }

  if (capture.scope != epoch.scope || capture.bucket != epoch.bucket ||
      current.partition.ordinal >= epoch.partitions.size() ||
      current.partition != epoch.partitions[current.partition.ordinal]) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "native metadata capture partition does not belong to its epoch");
  }

  auto progress = current;
  auto index_io = open_epoch_pool(cluster, epoch.index_pool);
  rgw_metadata_source_partition partition {
    index_io, progress.partition.object
  };

  if (!progress.retention_pinned) {
    const auto lower = partition.pin(rgw_metadata_retention_consumer(capture));

    if (!lower) {
      progress.invalidation_reason =
        "metadata source retention was already released";

      return partition_advance(std::move(progress));
    }

    progress.event_lower = *lower;
    progress.retention_pinned = true;
    const auto observed = partition.observe();
    invalidate_from_partition(progress, observed);

    return partition_advance(std::move(progress));
  }

  const auto observed = partition.observe();
  invalidate_from_partition(progress, observed);

  if (!progress.invalidation_reason.empty()) {
    return partition_advance(std::move(progress));
  }

  if (observed.event_high_water < *progress.event_lower) {
    progress.invalidation_reason =
      "metadata source event history regressed below its retention pin";

    return partition_advance(std::move(progress));
  }

  if (!progress.baseline_complete) {
    auto page = read_baseline_page(
      cluster, epoch, progress, options.page_records);

    if (!page) {
      progress.invalidation_reason = std::move(page.error().reason);

      return partition_advance(std::move(progress));
    }

    progress.baseline_cursor = page->next_cursor;
    progress.baseline_records += page->changes.size();
    progress.baseline_pages = 1 + progress.baseline_pages;
    progress.baseline_complete = page->complete;

    return partition_advance(std::move(progress), std::move(*page));
  }

  if (!progress.work_barrier) {
    progress.work_barrier = observed.work_high_water;

    return partition_advance(std::move(progress));
  }

  if (!progress.work_closed_through) {
    auto page = partition.read_open({}, 1);
    invalidate_from_partition(progress, page.partition);

    if (!progress.invalidation_reason.empty()) {
      return partition_advance(std::move(progress));
    }

    if (!page.work.empty() &&
        page.work.front().position <= *progress.work_barrier) {
      static_cast<void>(op::repair_metadata_source_partition(
        partition,
        [&](const op::metadata_source_work& work) {
          return resolve_work(cluster, epoch, partition, work);
        },
        current_time_nanoseconds(), options.repair, {}, 1));

      return partition_advance(std::move(progress));
    }

    progress.work_closed_through = progress.work_barrier;
    progress.event_upper = page.partition.event_high_water;

    return partition_advance(std::move(progress));
  }

  if (!progress.event_upper) {
    throw std::logic_error {
      "SALad closed native metadata work has no event upper bound"
    };
  }

  const auto captured = progress.events_captured_through.value_or(
    *progress.event_lower);

  if (*progress.event_upper == captured) {
    progress.events_captured_through = progress.event_upper;

    return partition_advance(std::move(progress));
  }

  auto page = read_event_page(
    partition.io, partition.object, epoch, progress, options.page_records);

  if (!page) {
    progress.invalidation_reason = std::move(page.error().reason);

    return partition_advance(std::move(progress));
  }

  progress.events_captured_through = page->through;
  progress.event_records += page->events.size();
  progress.event_pages = 1 + progress.event_pages;

  return partition_advance(std::move(progress), std::move(*page));
}

op::metadata_capture_partition_release_result
rados_metadata_capture_backend::release_partition(
  const op::metadata_capture_name& capture,
  const op::metadata_source_epoch& epoch,
  const op::metadata_source_partition_progress& current,
  const std::stop_token cancellation)
{
  if (cancellation.stop_requested()) {
    return capture_failure(
      op::metadata_capture_failure_kind::cancelled,
      "native metadata capture release was cancelled");
  }

  if (capture.scope != epoch.scope || capture.bucket != epoch.bucket ||
      current.partition.ordinal >= epoch.partitions.size() ||
      current.partition != epoch.partitions[current.partition.ordinal]) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "native metadata capture partition does not belong to its epoch");
  }

  auto index_io = open_epoch_pool(cluster, epoch.index_pool);
  rgw_metadata_source_partition partition {
    index_io, current.partition.object
  };
  partition.release(rgw_metadata_retention_consumer(capture));

  auto progress = current;
  progress.retention_pinned = false;

  return progress;
}

op::metadata_continuous_source_result
rados_metadata_capture_backend::advance(
  const op::validated::continuous_request& checked_request,
  const op::metadata_continuous_position& current,
  const std::stop_token cancellation)
try
{
  const auto& request = checked_request.get();

  if (request.epoch->scope != lifecycle.source_scope()) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::invalid_request,
      "continuous metadata request belongs to another native scope");
  }

  if (cancellation.stop_requested()) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::cancelled,
      "continuous native metadata read was cancelled");
  }

  auto before = lifecycle.observe_described_authority(
    *request.epoch, cancellation);

  if (!before) {
    return continuous_failure(std::move(before.error()));
  }

  auto index_io = open_epoch_pool(cluster, request.epoch->index_pool);
  const auto& member = request.epoch->partitions[request.partition];
  rgw_metadata_source_partition partition {index_io, member.object};
  auto observed = partition.observe();

  if (!std::empty(observed.invalidation_reason)) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::source_invalidated,
      std::move(observed.invalidation_reason));
  }

  if (observed.work_high_water < current.work_closed_through ||
      observed.event_high_water < current.events_applied_through) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::malformed_state,
      "native metadata source regressed behind applied progress");
  }

  const auto work_barrier = observed.work_high_water;
  auto open_page = partition.read_open({}, 1);

  if (!std::empty(open_page.partition.invalidation_reason)) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::source_invalidated,
      std::move(open_page.partition.invalidation_reason));
  }

  if (open_page.partition.work_high_water < observed.work_high_water ||
      open_page.partition.event_high_water < observed.event_high_water) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::malformed_state,
      "native metadata source regressed during continuous read");
  }

  if (!open_page.work.empty() &&
      open_page.work.front().position <= work_barrier) {
    const auto repaired = op::repair_metadata_source_partition(
      partition,
      [&](const op::metadata_source_work& work) {
        return resolve_work(cluster, *request.epoch, partition, work);
      },
      current_time_nanoseconds(), options.repair, {}, 1);

    if (!std::empty(repaired.partition.invalidation_reason)) {
      return continuous_failure(
        op::metadata_continuous_failure_kind::source_invalidated,
        std::move(repaired.partition.invalidation_reason));
    }

    return op::metadata_continuous_source_pending {};
  }

  const auto event_high_water = open_page.partition.event_high_water;
  op::metadata_continuous_batch batch {
    .partition = member,
    .before = current,
    .work_closed_through = work_barrier,
    .source_event_high_water = event_high_water,
    .through = current.events_applied_through
  };

  if (current.events_applied_through < event_high_water) {
    const op::metadata_source_partition_progress progress {
      .partition = member,
      .event_lower = current.events_applied_through,
      .work_barrier = work_barrier,
      .work_closed_through = work_barrier,
      .event_upper = event_high_water,
      .events_captured_through = current.events_applied_through,
      .retention_pinned = true,
      .baseline_complete = true
    };
    auto page = read_event_page(
      partition.io,
      partition.object,
      *request.epoch,
      progress,
      options.page_records);

    if (!page) {
      const auto retained = partition.retention_position(
        rgw_metadata_retention_consumer(request.generation.capture));

      // Another worker may have committed and retained beyond our stale FDB
      // observation before this read. Yield so the next invocation observes
      // that durable progress rather than quarantining a healthy generation:
      if (retained && current.events_applied_through < *retained) {
        return op::metadata_continuous_source_pending {};
      }

      return continuous_failure(
        op::metadata_continuous_failure_kind::source_invalidated,
        std::move(page.error().reason));
    }

    batch.through = page->through;
    batch.events = std::move(page->events);
  }

  auto after = lifecycle.observe_described_authority(
    *request.epoch, cancellation);

  if (!after) {
    return continuous_failure(std::move(after.error()));
  }

  if (*before != *after) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::authority_mismatch,
      "native metadata authority changed during continuous read");
  }

  return batch;
} catch (const std::system_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::source_unavailable, error.what());
} catch (const std::logic_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::malformed_state, error.what());
} catch (const std::runtime_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::malformed_state, error.what());
}

op::metadata_continuous_retention_result
rados_metadata_capture_backend::retain(
  const op::validated::continuous_request& checked_request,
  const op::metadata_continuous_position& current,
  const std::stop_token cancellation)
try
{
  const auto& request = checked_request.get();

  if (request.epoch->scope != lifecycle.source_scope()) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::invalid_request,
      "continuous metadata request belongs to another native scope");
  }

  if (cancellation.stop_requested()) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::cancelled,
      "continuous metadata retention was cancelled");
  }

  auto index_io = open_epoch_pool(cluster, request.epoch->index_pool);
  const auto& member = request.epoch->partitions[request.partition];
  rgw_metadata_source_partition partition {index_io, member.object};

  const auto retained = partition.advance_retention(
    rgw_metadata_retention_consumer(request.generation.capture),
    current.events_applied_through);

  if (!retained) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::source_invalidated,
      "continuous metadata retention no longer covers FDB progress");
  }

  // Collection is deliberately bounded; later worker calls continue any
  // backlog while CLS preserves the slowest active generation's retention:
  rgw_cls_salad_outbox_ack_ret collected;
  const auto status = cls_rgw_bucket_salad_outbox_ack(
    partition.io,
    partition.object,
    rgw_metadata_event_marker_for(*retained),
    options.page_records,
    collected);

  if (status < 0) {
    throw rados_metadata_journal_error(
      status, "collect retained SALad metadata source events");
  }

  return op::metadata_continuous_retention {
    .collection_pending = collected.truncated
  };
} catch (const std::system_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::source_unavailable, error.what());
} catch (const std::logic_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::malformed_state, error.what());
} catch (const std::runtime_error& error) {
  return continuous_failure(
    op::metadata_continuous_failure_kind::malformed_state, error.what());
}

rados_metadata_capture::rados_metadata_capture(
  const librados::IoCtx& domain_root,
  librados::Rados& cluster,
  rados_metadata_source_lifecycle& lifecycle,
  const data::bucket_identity& bucket,
  rados_metadata_capture_options options)
  : scope(lifecycle.source_scope()),
    bucket(bucket),
    ledger_io(rados_metadata_source_ledger_io(domain_root)),
    storage(ledger_io, rados_metadata_source_ledger_object(scope, bucket)),
    backend(cluster, lifecycle, options),
    captures(storage, backend, options.maximum_attempts)
{}

auto rados_metadata_capture::advance_catalog_source_after_quiescence(
  const op::catalog_authority_transition& transition,
  const std::stop_token cancellation)
  -> std::expected<std::optional<op::catalog_revision>,
                   op::metadata_capture_failure>
{
  auto capture = op::catalog_source_capture_for(
    scope, bucket, transition);

  return op::advance_catalog_source_revision(
    *this, capture, cancellation);
}

bool rados_metadata_capture::owns(
  const op::metadata_capture_name& capture) const noexcept
{
  return scope == capture.scope && bucket == capture.bucket;
}

op::metadata_capture_result rados_metadata_capture::advance(
  const op::metadata_capture_name& capture,
  const std::stop_token cancellation)
{
  if (!owns(capture)) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "metadata capture does not belong to this bucket ledger");
  }

  return captures.advance(capture, cancellation);
}

op::metadata_capture_result rados_metadata_capture::release(
  const op::metadata_capture_name& capture,
  const std::stop_token cancellation)
{
  if (!owns(capture)) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "metadata capture does not belong to this bucket ledger");
  }

  return captures.release(capture, cancellation);
}

op::metadata_continuous_source_result rados_metadata_capture::advance(
  const op::validated::continuous_request& checked_request,
  const op::metadata_continuous_position& current,
  const std::stop_token cancellation)
{
  const auto& request = checked_request.get();

  if (!owns(request.generation.capture)) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::invalid_request,
      "continuous metadata request belongs to another native source");
  }

  return backend.advance(checked_request, current, cancellation);
}

op::metadata_continuous_retention_result rados_metadata_capture::retain(
  const op::validated::continuous_request& checked_request,
  const op::metadata_continuous_position& current,
  const std::stop_token cancellation)
{
  const auto& request = checked_request.get();

  if (!owns(request.generation.capture)) {
    return continuous_failure(
      op::metadata_continuous_failure_kind::invalid_request,
      "continuous metadata request belongs to another native source");
  }

  return backend.retain(checked_request, current, cancellation);
}

op::metadata_capture_validation_result rados_metadata_capture::validate(
  const op::metadata_capture_name& capture,
  const std::stop_token cancellation)
{
  if (!owns(capture)) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "metadata capture does not belong to this bucket ledger");
  }

  return captures.validate(capture, cancellation);
}

op::metadata_capture_baseline_page_result
rados_metadata_capture::read_baseline_page(
  const op::metadata_capture_name& capture,
  const std::uint32_t partition,
  const std::uint64_t page)
{
  if (!owns(capture)) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "metadata capture does not belong to this bucket ledger");
  }

  return captures.read_baseline_page(capture, partition, page);
}

op::metadata_capture_event_page_result
rados_metadata_capture::read_event_page(
  const op::metadata_capture_name& capture,
  const std::uint32_t partition,
  const std::uint64_t page)
{
  if (!owns(capture)) {
    return capture_failure(
      op::metadata_capture_failure_kind::invalid_request,
      "metadata capture does not belong to this bucket ledger");
  }

  return captures.read_event_page(capture, partition, page);
}

} // namespace rgw::salad::integration

namespace rgw::salad::rados {

operation::metadata_source_repair_result join_metadata_work(
  librados::Rados& cluster,
  integration::rgw_metadata_source_partition& partition,
  const data::bucket_identity& bucket,
  const operation::catalog_placement& placement,
  integration::rgw_metadata_source_work_detail detail,
  const std::chrono::steady_clock::time_point deadline,
  const std::stop_token cancellation_token)
{
  const auto check_control = [&] {
    if (cancellation_token.stop_requested()) {
      throw std::system_error {std::make_error_code(std::errc::operation_canceled)};
    }
    if (deadline <= std::chrono::steady_clock::now()) {
      throw std::system_error {std::make_error_code(std::errc::timed_out)};
    }
  };
  check_control();
  integration::data_pool_cache pools {cluster, placement.data_pools};
  auto joined = integration::resolve_rgw_metadata_source_work(
    partition,
    [&](const auto& current, const auto& staged) {
      return integration::join_work_head(pools, bucket, placement.bucket_marker,
                                         partition, current, staged, check_control);
    }, std::move(detail));
  check_control();
  return joined;
}

} // namespace rgw::salad::rados
