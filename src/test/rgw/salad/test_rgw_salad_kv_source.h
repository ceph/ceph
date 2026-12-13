// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_TEST_KV_SOURCE_H
 #define RGW_SALAD_TEST_KV_SOURCE_H

#include <datum/key.h>

#include "operation/listing.h"
#include "operation/metadata_projection.h"
#include "operation/read_source.h"
#include "codec/zpp.h"
#include "render/key.h"

#include <algorithm>
#include <iterator>
#include <optional>
#include <ranges>
#include <string_view>
#include <utility>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

// Serialized canonical object-listing row:
struct object_listing_kv_row final
{
  datum::key::encoded_key storage_key;
  datum::binary_buffer value;
};

inline constexpr auto object_listing_kv_key = [](const object_listing_kv_row& row) noexcept {
  return datum::key::key_view(row.storage_key);
};

// Store canonical version records under the selected listing index:
inline object_listing_kv_row
object_listing_kv_row_for(const object_listing_index listing_index,
                          const data::object_version_record& record)
{
  return {
    .storage_key = object_listing_storage_key_for(listing_index, record),
    .value = datum::to_bytes(record)
  };
}

inline object_listing_kv_row
object_listing_kv_row_for(const object_listing_index listing_index,
                          data::bucket_index_entry entry)
{
  return object_listing_kv_row_for(
    listing_index,
    object_version_record_for(std::move(entry)));
}

constexpr bool
object_listing_key_matches_record(const std::string_view storage_key,
  const data::object_version_record& record)
{
  if (const auto current = key::decode_current_index_key(storage_key)) {
    return key::same_object_name(record.object, *current);
  }

  const auto version = key::decode_version_index_entry_key(storage_key);
  return version &&
         version->object == record.object &&
         version->epoch == record.epoch;
}

constexpr bool
object_listing_key_matches_record(const datum::key::encoded_key& storage_key,
                                  const data::object_version_record& record)
{
  return object_listing_key_matches_record(datum::key::key_view(storage_key), record);
}

// Decode only rows whose storage key agrees with the serialized record.
inline std::optional<object_listing_scan_entry<data::object_version_record>>
object_listing_scan_entry_from_kv(const object_listing_kv_row& row)
{
  auto record = datum::from_bytes<data::object_version_record>(row.value);

  if (!object_listing_key_matches_record(row.storage_key, record)) {
    return std::nullopt;
  }

  return object_listing_scan_entry<data::object_version_record> {
    .storage_key = row.storage_key,
    .entry = std::move(record)
  };
}

// In-memory canonical KV source for listing tests and benchmarks:
struct object_listing_kv_source final
{
  std::vector<object_listing_kv_row> rows;
  mutable read_source_metrics metrics;

  constexpr void reset_read_metrics() const noexcept
  {
    metrics = {};
  }

  std::vector<object_listing_scan_entry<data::object_version_record>>
  scan(const object_listing_plan& plan) const
  {
    const auto budget = object_listing_scan_budget_for(plan);

    if (budget.empty()) {
      return {};
    }

    const auto& selection = operation::scan(plan);

    if (datum::interval::is_empty(selection)) {
      return {};
    }

    auto row = datum::interval::is_below_all(selection.lower())
      ? std::ranges::begin(rows)
      : std::ranges::lower_bound(
          rows, selection.lower().key(), {}, object_listing_kv_key);

    if (std::ranges::end(rows) != row &&
        datum::interval::is_finite(selection.lower()) &&
        !selection.lower().inclusive() &&
        datum::key::key_view(row->storage_key) == selection.lower().key()) {
      ++row;
    }

    const auto stop = [&] {
      if (datum::interval::is_above_all(selection.upper())) {
        return std::ranges::end(rows);
      }

      if (selection.upper().inclusive()) {
        return std::ranges::upper_bound(
          rows, selection.upper().key(), {}, object_listing_kv_key);
      }

      return std::ranges::lower_bound(
        rows, selection.upper().key(), {}, object_listing_kv_key);
    }();
    const auto max_entries = budget.kv_row_limit();
    const auto candidates = static_cast<std::size_t>(
      std::ranges::distance(row, stop));
    std::vector<object_listing_scan_entry<data::object_version_record>> out;
    out.reserve(0 == max_entries ? candidates
                                 : std::min(max_entries, candidates));

    for (; stop != row; ++row) {
      ++metrics.scanned;
      auto decoded = object_listing_scan_entry_from_kv(*row);

      if (!decoded ||
          !detail::should_emit(
            *decoded, plan, detail::default_listing_scan_accessor)) {
        continue;
      }

      out.push_back(std::move(*decoded));

      if (0 != max_entries && std::size(out) == max_entries) {
        break;
      }
    }

    metrics.matched += static_cast<data::object_count>(std::size(out));
    ++metrics.backend_round_trips;

    return out;
  }

  std::optional<data::version_epoch>
  resolve_object_listing_cursor(const object_listing_preplan& preplan,
                                const data::object_list_cursor& cursor) const
  {
    const auto object_prefix =
      key::version_index_key_prefix(preplan.query.bucket, preplan.query.ns) /
      cursor.name;
    const auto prefix_view = datum::key::key_view(object_prefix);
    auto row = std::ranges::lower_bound(
      rows, prefix_view, {}, object_listing_kv_key);

    const auto matches_cursor = [&preplan, &cursor](const auto& decoded) {
      const auto& object = decoded.entry.object;
      return object.bucket == preplan.query.bucket &&
             object.name == cursor.name &&
             object.ns == preplan.query.ns &&
             object.instance == cursor.instance;
    };

    ++metrics.backend_round_trips;

    for (; std::ranges::end(rows) != row &&
           datum::key::key_view(row->storage_key).starts_with(prefix_view); ++row) {
      ++metrics.scanned;

      if (const auto decoded = object_listing_scan_entry_from_kv(*row);
          decoded && matches_cursor(*decoded)) {
        return decoded->entry.epoch;
      }
    }

    return std::nullopt;
  }

  constexpr read_source_metrics object_listing_metrics() const noexcept
  {
    return metrics;
  }
};

constexpr void sort_object_listing_kv_rows(
  std::vector<object_listing_kv_row>& rows)
{
  std::ranges::sort(rows, {}, object_listing_kv_key);
}

static_assert(object_listing_read_source<object_listing_kv_source>);

} // namespace rgw::salad::operation

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::object_listing_kv_row> final
 : reflected_display_schema<^^op::object_listing_kv_row, 2,
     ^^op::object_listing_kv_row::value>
{};

} // namespace ceph::salad::datum::render

#endif
