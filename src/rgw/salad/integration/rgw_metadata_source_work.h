// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rados_metadata_journal.h"
#include "rgw_metadata_outbox.h"
#include "operation/metadata_capture.h"
#include "operation/catalog_placement.h"
#include "operation/metadata_source_repair.h"

#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_protocol.h"
#include "cls/rgw/cls_rgw_salad_source.h"
#include "cls/typed_client.h"
#include "include/rados/librados.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

inline std::string rgw_metadata_retention_consumer(
  const operation::metadata_capture_name& capture)
{
  const auto encoded = datum::key::compose(
    capture.scope.cluster_fsid, capture.scope.zone_id, capture.name);

  return std::string {datum::key::key_view(encoded)};
}

inline operation::metadata_source_partition_state
metadata_source_partition_state_for(
  const rgw_cls_salad_source_partition& partition)
try
{
  operation::metadata_source_partition_state result {
    .schema_version = operation::metadata_source_producer_schema_version,
    .work_high_water = { partition.work_high_water },
    .event_high_water = { partition.event_high_water },
    .invalidation_generation = partition.invalidation_generation,
    .invalidation_reason = partition.invalidation_reason
  };
  operation::validate_metadata_source_partition_state(result);

  return result;
} catch (const std::invalid_argument& error) {
  throw std::runtime_error {error.what()};
}

inline operation::metadata_source_work_kind metadata_source_work_kind_for(
  const rgw_cls_salad_source_work_kind kind)
{
  switch (kind) {
  default:
    throw std::runtime_error {
      "SALad native source work has an invalid kind"
    };
  case rgw_cls_salad_source_work_kind::write:
    return operation::metadata_source_work_kind::write;
  case rgw_cls_salad_source_work_kind::remove:
    return operation::metadata_source_work_kind::remove;
  case rgw_cls_salad_source_work_kind::link:
    return operation::metadata_source_work_kind::link;
  case rgw_cls_salad_source_work_kind::unlink:
    return operation::metadata_source_work_kind::unlink;
  case rgw_cls_salad_source_work_kind::repair:
    return operation::metadata_source_work_kind::repair;
  }
}

template <typename WorkT>
  requires std::same_as<std::remove_cvref_t<WorkT>, rgw_cls_salad_source_work>
inline operation::metadata_source_work metadata_source_work_for(WorkT&& work)
try
{
  operation::metadata_source_work result {
    .schema_version = work.schema_version,
    .position = { work.position },
    .token = std::forward_like<WorkT>(work.identity.token),
    .object = {
      .bucket = {
        .tenant = std::forward_like<WorkT>(work.identity.tenant),
        .name = std::forward_like<WorkT>(work.identity.bucket_name),
        .instance = std::forward_like<WorkT>(work.identity.bucket_instance)
      },
      .name = std::forward_like<WorkT>(work.identity.object_name),
      .ns = std::forward_like<WorkT>(work.identity.object_namespace),
      .instance = std::forward_like<WorkT>(work.identity.object_instance)
    },
    .locator = std::forward_like<WorkT>(work.identity.locator),
    .kind = metadata_source_work_kind_for(work.identity.kind),
    .attempts = work.attempts,
    .retry_after = work.retry_after
  };

  switch (work.state) {
  default:
    throw std::runtime_error {
      "SALad native source work has an invalid state"
    };
  case rgw_cls_salad_source_work_state::open:
    result.state = operation::metadata_source_work_open {};
    break;
  case rgw_cls_salad_source_work_state::awaiting_join:
    result.state = operation::metadata_source_work_awaiting_join {};
    break;
  case rgw_cls_salad_source_work_state::published:
    result.state = operation::metadata_source_work_published {
      .event = { work.event_position }
    };
    break;
  case rgw_cls_salad_source_work_state::no_op:
    result.state = operation::metadata_source_work_no_op {};
    break;
  case rgw_cls_salad_source_work_state::invalidated:
    result.state = operation::metadata_source_work_invalidated {
      .generation = work.invalidation_generation,
      .reason = std::forward_like<WorkT>(work.invalidation_reason)
    };
    break;
  }

  operation::validate_metadata_source_work(result);

  return result;
} catch (const std::invalid_argument& error) {
  throw std::runtime_error {error.what()};
}

template <typename PageT>
  requires std::same_as<std::remove_cvref_t<PageT>, rgw_cls_salad_source_work_list_ret>
inline operation::metadata_source_work_page metadata_source_work_page_for(
  const operation::metadata_source_work_position after, PageT&& page)
try
{
  operation::metadata_source_work_page result {
    .partition = metadata_source_partition_state_for(page.partition),
    .after = after,
    .next = after,
    .truncated = page.truncated
  };

  result.work.reserve(page.work.size());

  for (auto& work : page.work) {
    result.work.push_back(metadata_source_work_for(std::forward_like<PageT>(work)));
  }

  if (!result.work.empty()) {
    result.next = result.work.back().position;
  }

  operation::validate_metadata_source_work_page(result);

  return result;
} catch (const std::invalid_argument& error) {
  throw std::runtime_error {error.what()};
}

struct rgw_metadata_source_work_detail final {
  operation::metadata_source_partition_state partition;
  std::optional<operation::metadata_source_work> work;
  std::optional<rgw_cls_salad_outbox_entry> staged;
  std::optional<operation::metadata_source_event> event;
};

struct rgw_metadata_source_join final {
  data::object_metadata_record metadata;
  rgw_cls_salad_source_assertion assertion;
};

using rgw_metadata_source_join_result =
  std::expected<rgw_metadata_source_join,
                operation::metadata_source_repair_failure>;

template <typename PartitionT>
concept rgw_metadata_source_repair_partition = requires(
  PartitionT& partition,
  const std::string& token,
  const operation::metadata_source_work& work,
  rgw_cls_salad_outbox_entry event,
  rgw_cls_salad_source_assertion assertion)
{
  { partition.read_work(token) } ->
    std::same_as<rgw_metadata_source_work_detail>;
  { partition.publish(
      work, std::move(event), std::move(assertion)) } ->
    std::same_as<operation::metadata_source_repair_result>;
};

template <typename JoinT>
concept rgw_metadata_source_join_reader = requires(
  JoinT& reader,
  const operation::metadata_source_work& work,
  const rgw_cls_salad_outbox_entry& staged)
{
  { std::invoke(reader, work, staged) } ->
    std::same_as<rgw_metadata_source_join_result>;
};

inline operation::metadata_source_repair_result
resolve_rgw_metadata_source_work(
  auto& partition,
  rgw_metadata_source_join_reader auto&& read_join,
  rgw_metadata_source_work_detail detail)
{
  if (!detail.work) {
    throw std::runtime_error {
      "SALad RGW source repair is missing its work"
    };
  }

  if (operation::metadata_source_work_terminal(*detail.work)) {
    return operation::metadata_source_work_transition {
      .partition = std::move(detail.partition),
      .work = std::move(*detail.work),
      .replayed = true
    };
  }

  const auto& observed = *detail.work;
  if (std::holds_alternative<operation::metadata_source_work_open>(
        observed.state)) {
    return std::unexpected { operation::metadata_source_repair_failure {
      .kind = operation::metadata_source_repair_failure_kind::retry,
      .reason = "metadata source operation remains incomplete"
    } };
  }

  if (!detail.staged) {
    throw std::runtime_error {
      "SALad RGW source repair is missing its staged event"
    };
  }

  if (detail.staged->defer_until_link) {
    return std::unexpected { operation::metadata_source_repair_failure {
      .kind = operation::metadata_source_repair_failure_kind::retry,
      .reason = "metadata source version link remains incomplete"
    } };
  }

  auto joined = std::invoke(read_join, observed, *detail.staged);
  if (!joined) {
    return std::unexpected { std::move(joined.error()) };
  }

  auto event = rgw_metadata_source_repair_event_for(
    std::move(*detail.staged), std::move(joined->metadata));
  const auto recorded = cls::rgw::salad::record_exact_change(
    event.exact_changes, joined->assertion.entry, rgw_cls_salad_source_exact_action::upsert);
  if (recorded < 0) {
    return std::unexpected {operation::metadata_source_repair_failure {
      .kind = operation::metadata_source_repair_failure_kind::invalidate,
      .reason = "metadata source join exceeds its exact-state limit"
    }};
  }

  return partition.publish(
    std::move(*detail.work), std::move(event), std::move(joined->assertion));
}

inline operation::metadata_source_repair_result
resolve_rgw_metadata_source_work(
  rgw_metadata_source_repair_partition auto& partition,
  rgw_metadata_source_join_reader auto&& read_join,
  const operation::metadata_source_work& observed)
{
  operation::validate_metadata_source_work(observed);
  auto detail = partition.read_work(observed.token);
  if (!detail.work ||
      !operation::same_metadata_source_work_identity(observed, *detail.work)) {
    throw std::runtime_error {"SALad RGW source repair read different work"};
  }
  if (!operation::metadata_source_work_terminal(*detail.work) && *detail.work != observed) {
    throw std::runtime_error {"SALad RGW source repair work changed concurrently"};
  }

  return resolve_rgw_metadata_source_work(partition, read_join, std::move(detail));
}

struct rgw_metadata_source_partition final {
  librados::IoCtx io;
  std::string object;
  optional_yield yield;

 private:
  template <typename Operation, cls::reply_protocol Protocol>
    requires (std::same_as<Operation, librados::ObjectReadOperation> or
              std::same_as<Operation, librados::ObjectWriteOperation>)
  auto execute(Operation&& operation, const Protocol protocol,
               const cls::protocol_input_t<Protocol>& request)
    -> typename Protocol::completion_type
  {
    bufferlist output;
    auto method_status = 0;
    cls::append_raw(operation, protocol, request, &output, &method_status);

    const auto status = [&] {
      if constexpr (std::same_as<Operation, librados::ObjectReadOperation>) {
        return rgw_rados_operate(
          nullptr, io, object, std::move(operation), nullptr, yield);
      }

      if constexpr (std::same_as<Operation, librados::ObjectWriteOperation>) {
        return rgw_rados_operate(
          nullptr, io, object, std::move(operation), yield, librados::OPERATION_RETURNVEC);
      }
    }();

    return cls::decode_reply<Protocol>(status < 0 ? status : method_status, output);
  }

  static void validate_capture(const std::string& capture)
  {
    if (capture.empty() ||
        rgw_cls_salad_retention::maximum_capture_bytes < capture.size()) {
      throw std::invalid_argument {
        "SALad metadata capture name is invalid"
      };
    }
  }

  static auto position_for(
    const std::string& capture,
    const rgw_cls_salad_retention& retention)
    -> std::optional<operation::metadata_source_event_position>
  {
    if (capture != retention.capture) {
      throw std::runtime_error {
        "SALad metadata source returned another retention position"
      };
    }

    switch (retention.state) {
    default:
      throw std::runtime_error {
        "SALad metadata source returned an invalid retention state"
      };
    case rgw_cls_salad_retention_state::active:
      return operation::metadata_source_event_position {
        retention.event_lower
      };
    case rgw_cls_salad_retention_state::released:
      return std::nullopt;
    }
  }

  rgw_metadata_source_work_detail lookup_work(
    const std::string& token,
    const bool include_event)
  {
    operation::require_metadata_source_token(token);

    librados::ObjectReadOperation read;
    auto detail = execute(std::move(read), cls::rgw::salad::source_work_get, {
      .token = token,
      .include_staged = !include_event,
      .include_event = include_event
    });

    if (!detail) {
      throw rados_metadata_journal_error(
        detail.error(), "read one SALad metadata source work item");
    }

    auto event = detail->event
      ? std::optional {rgw_metadata_source_event_for(*detail->event)}
      : std::nullopt;

    return {
      .partition = metadata_source_partition_state_for(detail->partition),
      .work = detail->work
        ? std::optional { metadata_source_work_for(std::move(*detail->work)) }
        : std::nullopt,
      .staged = std::move(detail->staged),
      .event = std::move(event)
    };
  }

 public:
  rgw_metadata_source_partition(const librados::IoCtx& source,
                                std::string object,
                                optional_yield y = null_yield)
    : object(std::move(object)),
      yield(y)
  {
    if (!source.is_valid() || this->object.empty()) {
      throw std::invalid_argument {
        "SALad metadata source work requires an I/O context and object"
      };
    }

    io.dup(source);
  }

  std::optional<operation::metadata_source_event_position> pin(
    const std::string& capture)
  {
    validate_capture(capture);

    rgw_cls_salad_retention retention;
    const auto status = cls_rgw_bucket_salad_retention_pin(
      io, object, capture, retention);
    if (status < 0) {
      throw rados_metadata_journal_error(
        status, "pin SALad metadata source events");
    }

    return position_for(capture, retention);
  }

  std::optional<operation::metadata_source_event_position> retention_position(
    const std::string& capture)
  {
    validate_capture(capture);

    rgw_cls_salad_retention retention;
    const auto status = cls_rgw_bucket_salad_retention_get(
      io, object, capture, retention);

    if (-ENOENT == status) {
      return std::nullopt;
    }

    if (status < 0) {
      throw rados_metadata_journal_error(
        status, "read SALad metadata source retention");
    }

    return position_for(capture, retention);
  }

  void release(const std::string& capture)
  {
    validate_capture(capture);

    const auto status = cls_rgw_bucket_salad_retention_release(
      io, object, capture);
    if (status < 0) {
      throw rados_metadata_journal_error(
        status, "release SALad metadata source events");
    }
  }

  std::optional<operation::metadata_source_event_position> advance_retention(
    const std::string& capture,
    const operation::metadata_source_event_position through)
  {
    validate_capture(capture);

    librados::ObjectWriteOperation write;
    write.assert_exists();
    const auto retained = execute(std::move(write), cls::rgw::salad::retention_advance, {
      .capture = capture,
      .event_lower = through.value
    });

    if (!retained && (-ENOENT == retained.error() || -ERANGE == retained.error() ||
                      -ESTALE == retained.error())) {
      return std::nullopt;
    }

    if (!retained) {
      throw rados_metadata_journal_error(
        retained.error(), "advance SALad metadata source retention");
    }

    auto position = position_for(capture, {
      .capture = capture,
      .event_lower = retained->event_lower,
      .state = retained->state
    });

    if (!position || *position < through) {
      throw std::runtime_error {
        "SALad metadata source returned another retention position"
      };
    }

    return position;
  }

  // Reports whether another page is eligible under all active retention bounds:
  bool collect(
    const operation::metadata_source_event_position through,
    const std::uint32_t maximum =
      operation::maximum_metadata_capture_page_records)
  {
    if (0 == through.value) {
      return false;
    }

    if (0 == maximum ||
        rgw_cls_salad_outbox_entry::maximum_page_records < maximum) {
      throw std::invalid_argument {
        "SALad metadata source collection range is invalid"
      };
    }

    librados::ObjectWriteOperation write;
    const auto collected = execute(std::move(write), cls::rgw::salad::outbox_ack, {
      .marker = rgw_metadata_event_marker_for(through),
      .maximum = maximum
    });

    if (!collected) {
      throw rados_metadata_journal_error(
        collected.error(), "collect SALad metadata source events");
    }

    return collected->truncated;
  }

  operation::metadata_source_partition_state observe()
  {
    librados::ObjectReadOperation read;
    const auto state = execute(std::move(read), cls::rgw::salad::source_get, {});

    if (!state) {
      throw rados_metadata_journal_error(
        state.error(), "observe SALad metadata source partition");
    }

    return metadata_source_partition_state_for(*state);
  }

  operation::metadata_source_work_page read_open(
    const operation::metadata_source_work_position after = {},
    const std::uint32_t maximum =
      rgw_cls_salad_source_work::maximum_page_records)
  {
    rgw_cls_salad_source_work_list_ret page;
    const auto status = cls_rgw_bucket_salad_source_work_list(
      io, object, after.value, maximum, page);
    if (status < 0) {
      throw rados_metadata_journal_error(
        status, "read SALad metadata source work");
    }

    return metadata_source_work_page_for(after, std::move(page));
  }

  std::vector<operation::metadata_capture_event_record> read_events(
    const operation::metadata_source_event_position after,
    const operation::metadata_source_event_position through,
    const data::bucket_identity& bucket,
    const std::uint32_t maximum =
      operation::maximum_metadata_capture_page_records)
  {
    if (through <= after ||
        0 == maximum ||
        rgw_cls_salad_outbox_entry::maximum_page_records < maximum) {
      throw std::invalid_argument {
        "SALad metadata source event range is invalid"
      };
    }

    const auto limit = static_cast<std::uint32_t>(
      std::min<std::uint64_t>(maximum, through.value - after.value));
    librados::ObjectReadOperation read;
    const auto listed = execute(std::move(read), cls::rgw::salad::outbox_list, {
      .marker = rgw_metadata_event_marker_for(after),
      .maximum = limit
    });

    if (!listed) {
      throw rados_metadata_journal_error(
        listed.error(), "read SALad metadata source events");
    }

    std::vector<operation::metadata_capture_event_record> events;
    events.reserve(std::min<std::size_t>(limit, std::size(listed->records)));
    auto expected = operation::metadata_source_event_position {
      .value = 1 + after.value
    };

    for (const auto& record : listed->records) {
      const auto position = rgw_metadata_event_position_from(record.marker);

      if (!position || *position != expected) {
        throw std::runtime_error {
          "SALad metadata source event sequence has a gap"
        };
      }

      if (through < *position) {
        break;
      }

      if (!std::empty(record.event.invalidation_reason)) {
        throw std::runtime_error {record.event.invalidation_reason};
      }

      events.push_back({
        .position = *position,
        .event = rgw_metadata_source_event_for(record.event)
      });
      ++expected.value;
    }

    if (std::empty(events)) {
      throw std::runtime_error {
        "SALad metadata source event sequence is incomplete"
      };
    }

    // Positions were checked while reading; each converted event is already admitted:
    operation::validate_metadata_capture_event_source(events, bucket);

    return events;
  }

  rgw_metadata_source_work_detail read_work(const std::string& token)
  {
    return lookup_work(token, false);
  }

  rgw_metadata_source_work_detail read_published_work(
    const std::string& token)
  {
    return lookup_work(token, true);
  }

  operation::metadata_source_work_transition resolve(
    const rgw_cls_salad_source_resolve_op& resolution)
  {
    rgw_cls_salad_source_resolve_ret result;
    const auto status = cls_rgw_bucket_salad_source_resolve(
      io, object, resolution, result);
    if (status < 0) {
      throw rados_metadata_journal_error(
        status, "resolve SALad metadata source work");
    }

    return {
      .partition = metadata_source_partition_state_for(result.partition),
      .work = metadata_source_work_for(std::move(result.work)),
      .replayed = result.replayed
    };
  }

  operation::metadata_source_work_transition defer(
    const operation::metadata_source_work& work,
    const std::uint64_t retry_after)
  {
    operation::validate_metadata_source_work(work);

    return resolve({
      .token = work.token,
      .expected_attempts = work.attempts,
      .resolution = rgw_cls_salad_source_resolution::defer,
      .retry_after = retry_after
    });
  }

  operation::metadata_source_work_transition invalidate(
    const operation::metadata_source_work& work,
    std::string reason)
  {
    operation::validate_metadata_source_work(work);

    return resolve({
      .token = work.token,
      .expected_attempts = work.attempts,
      .resolution = rgw_cls_salad_source_resolution::invalidate,
      .invalidation_reason = std::move(reason)
    });
  }

  operation::metadata_source_repair_result publish(
    operation::metadata_source_work work,
    rgw_cls_salad_outbox_entry event,
    rgw_cls_salad_source_assertion assertion)
  try
  {
    rgw_cls_salad_source_resolve_op resolution {
      .token = std::move(work.token),
      .expected_attempts = work.attempts,
      .resolution = rgw_cls_salad_source_resolution::publish,
      .event = std::move(event),
      .assertion = std::move(assertion),
      .catalog_reply = true
    };
    const auto published = execute(librados::ObjectWriteOperation {},
                                   cls::rgw::salad::source_publication, resolution);
    if (!published) {
      // Older codecs and smaller reply budgets reject before the atomic mutation:
      if (-EINVAL == published.error() || -EOPNOTSUPP == published.error()) {
        resolution.catalog_reply = false;
        return resolve(resolution);
      }
      throw rados_metadata_journal_error(published.error(), "publish SALad metadata source work");
    }

    work.token = std::move(resolution.token);
    work.position = {published->work_position};
    work.state = operation::metadata_source_work_published {{published->event_position}};
    work.attempts = published->attempts;
    work.retry_after = 0;
    return operation::metadata_source_work_transition {
      .partition = {
        .work_high_water = {published->work_high_water},
        .event_high_water = {published->event_high_water},
        .invalidation_generation = published->invalidation_generation
      },
      .work = std::move(work),
      .replayed = published->replayed
    };
  } catch (const std::system_error&) {
    return std::unexpected { operation::metadata_source_repair_failure {
      .kind = operation::metadata_source_repair_failure_kind::retry,
      .reason = "metadata source publication raced or failed"
    } };
  }
};

} // namespace rgw::salad::integration

namespace rgw::salad::rados {

// Complete already-read source work using the generation's immutable admitted placement:
operation::metadata_source_repair_result join_metadata_work(
  librados::Rados& cluster,
  integration::rgw_metadata_source_partition& partition,
  const data::bucket_identity& bucket,
  const operation::catalog_placement& placement,
  integration::rgw_metadata_source_work_detail detail,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation_token);

} // namespace rgw::salad::rados
