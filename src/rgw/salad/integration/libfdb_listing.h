// Shared bounded FDB listing scans; authority remains with the catalog reader.
#ifndef RGW_SALAD_INTEGRATION_LIBFDB_LISTING_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_LISTING_H

#include "keyspace/metadata_projection.h"
#include "operation/listing.h"
#include "operation/metadata_capture.h"
#include "operation/metadata_projection.h"
#include "operation/metadata_source_producer.h"
#include "operation/object_listing.h"
#include "salad/implementation/listing_codec.h"

#include "libfdb_async.h"
#include <fdb-datum.h>
#include <datum/interval/range.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace rgw::salad::integration::libfdb_listing_detail {

namespace datum = ceph::salad::datum;

using listing_row = listing_codec_detail::listing_row;

inline constexpr auto decode_listing_row = [](const std::span<const std::uint8_t> bytes) {
  return listing_codec_detail::decode<ceph::libfdb::limits::maximum_value_bytes>(bytes);
};

inline constexpr auto delimiter_scan_batch_size = 128uz;
inline constexpr auto listing_accessor =
  operation::detail::object_listing_accessor<> {};

struct scan_progress final
{
  data::object_count scanned = 0;
  data::object_count backend_round_trips = 0;
};

inline ceph::libfdb::select select_for(
  const datum::key::byte_query& interval,
  const std::optional<std::size_t> row_limit)
{
  ceph::libfdb::query::query_options options;
  if (row_limit) {
    options.result_limit = static_cast<int>(
      std::min(*row_limit,
               static_cast<std::size_t>(std::numeric_limits<int>::max())));
    options.streaming_mode =
      FDB_STREAMING_MODE_WANT_ALL;
  }

  return datum::fdb::select(interval, options);
}

constexpr bool can_push_row_limit(const data::object_list_query& query) noexcept
{
  // Name-only current-index bounds are already enforced by the physical range.
  // Other cursor forms may skip an arbitrary number of rows before a match.
  return operation::detail::can_push_object_name_bounds(query) ||
         (operation::detail::empty_cursor(query.marker) &&
          operation::detail::empty_cursor(query.end_marker));
}

inline datum::key::encoded_key listing_root(
  const operation::metadata_capture_name& capture,
  const operation::object_listing_index index)
{
  return operation::object_listing_index::version == index
    ? key::metadata_projection_exact_listing_root(
        capture.scope, capture.bucket, capture.name)
    : key::metadata_projection_current_listing_root(
        capture.scope, capture.bucket, capture.name);
}

inline datum::key::encoded_key capture_listing_key(
  const datum::key::encoded_key& root,
  const std::string_view logical_key)
{
  return root / logical_key;
}

inline ceph::libfdb::select capture_listing_selection(
  const datum::key::encoded_key& root,
  ceph::libfdb::select selection)
{
  auto lower = capture_listing_key(root, selection.begin_key);
  auto upper = capture_listing_key(root, selection.end_key);

  selection.begin_key = datum::key::take_key(std::move(lower));
  selection.end_key = datum::key::take_key(std::move(upper));

  return selection;
}

// Each owning FDB window stays alive while Datum consumes its borrowed rows.
// Stop before fetching the next window, including max+1 and delimiter boundaries.
template <typename DecodeT, typename VisitorT>
inline auto visit_windows(ceph::libfdb::transaction_handle txn,
                         ceph::libfdb::select selection, DecodeT& decode, VisitorT visitor)
  -> stdexec::task<std::pair<datum::visit_result, data::object_count>>
{
  namespace fdbx = libfdb_async_detail::fdbx;
  auto cursor = fdbx::scan_cursor {std::move(selection)};
  datum::visit_result total;
  data::object_count reads = 0;
  while (cursor) {
    ++reads;
    auto window = co_await fdbx::read_window(
      ceph::libfdb::raw, txn, std::move(cursor), ceph::libfdb::read_mode::snapshot);
    auto decoded = window.rows() | std::views::transform([&decode](const auto row) {
      return std::invoke(decode, row.value);
    });
    const auto progress = std::invoke(visitor, decoded);
    total.offered += progress.offered;
    total.accepted += progress.accepted;
    total.stop = progress.stop;
    if (total.stopped()) {
      co_return std::pair {total, reads};
    }
    cursor = std::move(window).next();
  }
  co_return std::pair {total, reads};
}

// The consumer owns pagination policy; the source only bounds and steers native reads:
template <typename MapSelectionT, typename DecodeT, typename VisitorT>
inline auto visit_listing_rows(ceph::libfdb::transaction_handle txn,
  const operation::object_listing_plan& plan, MapSelectionT& map_selection,
  DecodeT& decode, VisitorT& visitor, const bool push_row_limit = false)
  -> stdexec::task<scan_progress>
{
  namespace fdbx = libfdb_async_detail::fdbx;
  const auto& listing_policy = operation::policy(plan);
  scan_progress result;

  if (operation::detail::no_results_requested(listing_policy)) {
    co_return result;
  }

  const auto max_candidates = listing_policy.limit
    ? std::optional {1 + static_cast<std::size_t>(*listing_policy.limit)} : std::nullopt;
  auto accepted = std::size_t {0};
  auto offer = [&visitor, &accepted, &max_candidates](auto&& row) {
    const auto decision = std::invoke(visitor, std::move(row));

    if (datum::acceptance::accept == decision || datum::acceptance::accept_and_stop == decision) {
      ++accepted;
    }

    if (datum::acceptance::accept == decision && max_candidates && *max_candidates <= accepted) {
      return datum::acceptance::accept_and_stop;
    }

    return decision;
  };
  const auto intervals = datum::interval::observe_intervals(operation::scan(plan));

  for (const auto& interval : intervals) {
    if (listing_policy.delimiter.empty()) {
      const auto remaining = push_row_limit && max_candidates
        ? std::optional {*max_candidates - accepted} : std::nullopt;
      const auto [progress, reads] = co_await visit_windows(txn,
        std::invoke(map_selection, select_for(interval, remaining)), decode, [&](auto&& decoded) {
          return datum::visit_range(decoded, [&](auto&& value) {
            return offer(std::forward<decltype(value)>(value));
          });
        });
      result.scanned += static_cast<data::object_count>(progress.consumed());
      result.backend_round_trips += reads;

      if (progress.stopped()) {
        co_return result;
      }

      continue;
    }

    auto selection = std::invoke(map_selection, select_for(interval, 1));

    while (!ceph::libfdb::query::is_empty(selection)) {
      ++result.backend_round_trips;
      auto window = co_await fdbx::read_window(ceph::libfdb::raw, txn,
        fdbx::scan_cursor {selection}, ceph::libfdb::read_mode::snapshot);
      const auto rows = window.rows();

      if (rows.empty()) {
        break;
      }

      const auto last_key = rows.back().key;
      selection.begin_key.assign(reinterpret_cast<const char*>(last_key.data()), last_key.size());
      selection.begin_inclusive = false;
      auto ended_in_common_prefix = false;
      const auto progress = datum::visit_range(rows | std::views::enumerate, [&](const auto item) {
        const auto& [i, raw] = item;
        auto row = std::invoke(decode, raw.value);

        // Only the final row steers the next native window, before the sink can move it:
        if (static_cast<std::size_t>(i) + 1 == rows.size() &&
            operation::detail::should_emit(row, plan, listing_accessor)) {
          if (const auto prefix = operation::detail::common_prefix_for(row, plan, listing_accessor)) {
            const auto group = operation::object_listing_index::current == operation::index(plan)
              ? key::current_index_name_query(row.object.bucket, row.object.ns, *prefix)
              : key::version_index_name_query(row.object.bucket, row.object.ns, *prefix);
            selection.begin_key = std::invoke(map_selection, select_for(group, std::nullopt)).end_key;
            selection.begin_inclusive = true;
            ended_in_common_prefix = true;
          }
        }

        return offer(std::move(row));
      });
      result.scanned += static_cast<data::object_count>(progress.consumed());

      if (progress.stopped()) {
        co_return result;
      }

      const auto remaining = max_candidates ? *max_candidates - accepted : delimiter_scan_batch_size;
      selection.options.result_limit = static_cast<int>(ended_in_common_prefix
        ? 1uz : std::min(delimiter_scan_batch_size, remaining));
    }
  }

  co_return result;
}

inline auto resolve_projected_cursor(
  ceph::libfdb::transaction_handle txn, const datum::key::encoded_key& root,
  const operation::object_listing_preplan& preplan,
  const std::optional<data::object_list_cursor>& requirement)
  -> stdexec::task<std::optional<data::version_epoch>>
{
  if (!requirement) {
    co_return std::nullopt;
  }
  const data::object_name object {
    .bucket = preplan.query.bucket, .name = requirement->name, .ns = preplan.query.ns};
  const auto intervals = datum::interval::observe_intervals(key::version_index_object_query(object));
  for (const auto& interval : intervals) {
    std::optional<data::version_epoch> found;
    co_await visit_windows(txn,
      capture_listing_selection(root, select_for(interval, std::nullopt)), decode_listing_row,
      [&](auto&& decoded) {
        return datum::visit_range(decoded, [&](const auto& row) {
          if (row.object.instance == requirement->instance) {
            found = row.epoch;
            return datum::acceptance::accept_and_stop;
          }
          return datum::acceptance::skip;
        });
      });
    if (found) {
      co_return found;
    }
  }
  co_return std::nullopt;
}

inline auto resolve_projected_cursors(
  ceph::libfdb::transaction_handle txn, const datum::key::encoded_key& root,
  operation::object_listing_preplan preplan) -> stdexec::task<operation::object_listing_preplan>
{
  // Serialize cursor advancement on this transaction's mutable state. Grouped
  // point reads overlap futures, but range branches must not submit on workers concurrently.
  const auto marker = co_await resolve_projected_cursor(
    txn, root, preplan, preplan.requirements.marker);
  const auto end_marker = co_await resolve_projected_cursor(
    txn, root, preplan, preplan.requirements.end_marker);
  if (marker) {
    preplan = operation::resolve_marker_cursor(std::move(preplan), *marker);
  }
  if (end_marker) {
    preplan = operation::resolve_end_marker_cursor(std::move(preplan), *end_marker);
  }
  if (!operation::ready_to_plan(preplan)) {
    throw std::system_error {
      std::make_error_code(std::errc::resource_unavailable_try_again),
      "FDB metadata projection cannot resolve a listing cursor"};
  }
  co_return preplan;
}

struct listing_page_sink final
{
  operation::object_listing_page& page;

  void operator()(listing_row&& row) const
  {
    auto& listing = row.listing;
    page.rows.push_back({
      .name = std::move(row.object.name),
      .instance = std::move(row.object.instance),
      .etag = std::move(listing.etag),
      .storage_class = std::move(listing.storage_class),
      .owner = std::move(listing.owner),
      .restore_expiry = listing.restore_expiry,
      .mtime = listing.mtime,
      .size = listing.accounted_size,
      .visibility = row.visibility,
      .kind = row.kind,
      .restore = listing.restore,
      .appendable = listing.appendable
    });
  }

  void operator()(data::common_prefix prefix) const
  {
    page.common_prefixes.push_back(std::move(prefix.prefix));
  }

};

inline stdexec::task<operation::object_listing_page> read_projected_page(
  ceph::libfdb::transaction_handle& txn,
  const operation::metadata_capture_name& capture,
  const data::object_list_query& query)
{
  if (capture.bucket != query.bucket) {
    throw std::invalid_argument {
      "FDB metadata projection listing names another bucket"
    };
  }

  if (query.limit && *query.limit <= 0) {
    co_return operation::object_listing_page {};
  }

  const auto index = operation::object_listing_index_for(query);
  const auto root = listing_root(capture, index);
  auto preplan = co_await resolve_projected_cursors(
    txn, root, operation::prepare_object_listing(query));
  const auto plan = operation::plan_object_listing(preplan);
  const auto map_selection = [&root](ceph::libfdb::select selection) {
    return capture_listing_selection(root, std::move(selection));
  };
  operation::object_listing_page page;
  const listing_page_sink sink {page};
  operation::object_listing_consumer consumer {plan, listing_accessor, sink, sink};
  static_cast<void>(co_await visit_listing_rows(
    txn, plan, map_selection, decode_listing_row, consumer, can_push_row_limit(preplan.query)));
  auto summary = std::move(consumer).finish();
  page.next_marker = std::move(summary.next_marker);
  page.truncated = summary.truncated;

  co_return page;
}

} // namespace rgw::salad::integration::libfdb_listing_detail

#endif
