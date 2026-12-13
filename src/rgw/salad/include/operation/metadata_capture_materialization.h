// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_CAPTURE_MATERIALIZATION_H
 #define RGW_SALAD_OPERATION_METADATA_CAPTURE_MATERIALIZATION_H

#include <datum/codec/zpp.h>

#include "operation/metadata_source_producer.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::size_t maximum_metadata_capture_page_records = 128;
inline constexpr std::size_t maximum_metadata_capture_page_bytes = 7'000'000;

// These are the owned, canonical rows committed beside partition progress.
// Native cursors remain opaque to the coordinator and its consumers:
struct metadata_capture_baseline_page final {
  metadata_source_epoch_partition partition;
  std::uint64_t number = 0;
  std::string cursor;
  std::string next_cursor;
  std::vector<metadata_source_object_change> changes;
  bool complete = false;

  constexpr bool operator==(
    const metadata_capture_baseline_page&) const = default;
};

struct metadata_capture_event_record final {
  metadata_source_event_position position;
  metadata_source_event event;

  constexpr bool operator==(
    const metadata_capture_event_record&) const = default;
};

struct metadata_capture_event_page final {
  metadata_source_epoch_partition partition;
  std::uint64_t number = 0;
  metadata_source_event_position after;
  metadata_source_event_position through;
  std::vector<metadata_capture_event_record> events;
  bool complete = false;

  constexpr bool operator==(
    const metadata_capture_event_page&) const = default;
};

using metadata_capture_materialization =
  std::variant<std::monostate,
               metadata_capture_baseline_page,
               metadata_capture_event_page>;

auto serialize(const metadata_capture_baseline_page& value)
  -> decltype(datum::checked_members<6>(value));

auto serialize(const metadata_capture_event_record& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_capture_event_page& value)
  -> decltype(datum::checked_members<6>(value));

constexpr void validate_metadata_capture_cursor(
  const std::string_view cursor)
{
  if (maximum_metadata_source_cursor_bytes < cursor.size()) {
    throw std::invalid_argument {
      "SALad metadata capture cursor exceeds the byte limit"
    };
  }
}

constexpr void validate_metadata_capture_baseline_page(
  const metadata_capture_baseline_page& page)
{
  validate_metadata_source_epoch_partition(page.partition);
  validate_metadata_capture_cursor(page.cursor);
  validate_metadata_capture_cursor(page.next_cursor);

  if (maximum_metadata_capture_page_records < page.changes.size() ||
      (!page.complete && page.next_cursor.empty()) ||
      (page.complete && !page.next_cursor.empty()) ||
      (!page.complete && page.cursor == page.next_cursor)) {
    throw std::invalid_argument {
      "SALad metadata capture baseline page is inconsistent"
    };
  }

  for (const auto& change : page.changes) {
    validate_metadata_source_object_change(change);
  }
}

constexpr void validate_metadata_capture_event_positions(
  const std::span<const metadata_capture_event_record> events,
  const metadata_source_event_position after,
  const metadata_source_event_position through)
{
  if (events.empty()) {
    if (through != after) {
      throw std::invalid_argument {
        "SALad empty metadata event sequence advances its position"
      };
    }

    return;
  }

  if (through <= after) {
    throw std::invalid_argument {
      "SALad metadata event sequence does not advance"
    };
  }

  auto expected = metadata_source_event_position {
    .value = 1 + after.value
  };

  for (const auto& record : events) {
    if (expected != record.position) {
      throw std::invalid_argument {
        "SALad metadata event sequence is not contiguous"
      };
    }

    ++expected.value;
  }

  if (through != events.back().position) {
    throw std::invalid_argument {
      "SALad metadata event sequence has another terminal position"
    };
  }
}

constexpr void validate_metadata_capture_event_sequence(
  const std::span<const metadata_capture_event_record> events,
  const metadata_source_event_position after,
  const metadata_source_event_position through)
{
  validate_metadata_capture_event_positions(events, after, through);

  for (const auto& record : events) {
    validate_metadata_source_event(record.event);
  }
}

constexpr void validate_metadata_capture_change_source(
  const std::span<const metadata_source_object_change> changes,
  const data::bucket_identity& bucket)
{
  for (const auto& change : changes) {
    if (change.object.bucket != bucket) {
      throw std::invalid_argument {
        "SALad metadata capture change names another bucket"
      };
    }
  }
}

constexpr void validate_metadata_capture_event_source(
  const std::span<const metadata_capture_event_record> events,
  const data::bucket_identity& bucket)
{
  for (const auto& event : events) {
    if (event.event.changes.empty() ||
        event.event.changes.front().object.bucket != bucket) {
      throw std::invalid_argument {
        "SALad metadata capture event names another bucket"
      };
    }
  }
}

constexpr void validate_metadata_capture_event_page(
  const metadata_capture_event_page& page)
{
  validate_metadata_source_epoch_partition(page.partition);

  if (page.events.empty() ||
      maximum_metadata_capture_page_records < page.events.size()) {
    throw std::invalid_argument {
      "SALad metadata capture event page is inconsistent"
    };
  }

  validate_metadata_capture_event_sequence(
    page.events, page.after, page.through);
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_CAPTURE_MATERIALIZATION_H
