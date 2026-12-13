// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/listing.h"
#include "operation/metadata.h"
#include "operation/read_source.h"

#include <algorithm>
#include <iterator>
#include <optional>
#include <ranges>
#include <vector>

namespace datum = ceph::salad::datum;

namespace rgw::salad::operation {

// In-memory read source for unit tests:
struct memory_read_source final {
  std::vector<object_listing_scan_entry<>> object_rows;
  std::vector<data::object_current_pointer> current_pointers;
  std::vector<data::object_metadata_record> metadata;

  mutable read_source_metrics object_listing_read_metrics;
  mutable read_source_metrics object_metadata_read_metrics;

  constexpr void reset_read_metrics() const noexcept
  {
    object_listing_read_metrics = {};
    object_metadata_read_metrics = {};
  }

  auto scan(const object_listing_plan& plan) const
  {
    object_listing_read_metrics = {
      .scanned = static_cast<data::object_count>(std::size(object_rows)),
      .backend_round_trips = std::empty(object_rows) ? 0 : 1
    };

    return object_rows | std::views::filter([&plan](const auto& row) {
      return object_listing_scan_contains(plan, datum::key::key_view(row.storage_key));
    });
  }

  // Test/demo resolver; production sources can satisfy this with point lookups.
  std::optional<data::version_epoch>
  resolve_object_listing_cursor(const object_listing_preplan& preplan,
                                const data::object_list_cursor& cursor) const
  {
    const auto matches = [&preplan, &cursor](const auto& row) {
      const auto& object = row.entry.object;
      return object.bucket == preplan.query.bucket &&
             object.name == cursor.name &&
             object.ns == preplan.query.ns &&
             object.instance == cursor.instance;
    };
    const auto found = std::ranges::find_if(object_rows, matches);

    return std::ranges::end(object_rows) == found
      ? std::nullopt
      : std::optional { found->entry.epoch };
  }

  object_metadata_result
  read_current(const data::object_name& object) const
  {
    ++object_metadata_read_metrics.current_lookups;
    ++object_metadata_read_metrics.backend_round_trips;

    const auto found = std::ranges::find(current_pointers, object,
                                         &data::object_current_pointer::object);

    if (std::ranges::end(current_pointers) == found) {
      ++object_metadata_read_metrics.current_misses;
      return {
        .status = object_metadata_status::current_missing
      };
    }

    if (data::object_kind::delete_marker == found->kind) {
      return {
        .status = object_metadata_status::delete_marker
      };
    }

    auto result = read_exact(current_object_version(*found));

    if (object_metadata_status::delete_marker == result.status) {
      return {
        .status = object_metadata_status::invalid
      };
    }

    if (!result.found()) {
      return result;
    }

    return metadata_result_for(std::move(*result.metadata), *found);
  }

  object_metadata_result
  read_exact(const data::object_identity& object) const
  {
    ++object_metadata_read_metrics.version_lookups;
    ++object_metadata_read_metrics.backend_round_trips;

    const auto found = std::ranges::find(
      metadata, object, [](const data::object_metadata_record& record)
                         -> const auto& {
        return record.version.object;
      });

    if (std::ranges::end(metadata) == found) {
      ++object_metadata_read_metrics.version_misses;
      return {
        .status = object_metadata_status::version_missing
      };
    }

    auto result = metadata_result_for(*found, object);

    if (object_metadata_status::version_missing == result.status) {
      ++object_metadata_read_metrics.version_misses;
    }

    return result;
  }

  constexpr read_source_metrics object_listing_metrics() const noexcept
  {
    return object_listing_read_metrics;
  }

  constexpr read_source_metrics object_metadata_metrics() const noexcept
  {
    return object_metadata_read_metrics;
  }
};

static_assert(object_listing_read_source<memory_read_source>);
static_assert(object_metadata_read_source<memory_read_source>);

} // namespace rgw::salad::operation
