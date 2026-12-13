// Non-authoritative listing source used only by backend differential tests.
#ifndef RGW_SALAD_TEST_FDB_LISTING_SOURCE_H
 #define RGW_SALAD_TEST_FDB_LISTING_SOURCE_H

#include "salad/integration/libfdb_listing.h"
#include "operation/read_source.h"

#include <cstdint>
#include <functional>
#include <iterator>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

class libfdb_object_listing_source final
{
  struct scan_result final
  {
    std::vector<data::object_version_record> rows;

    libfdb_listing_detail::scan_progress progress;
  };

  ceph::libfdb::database_handle dbh;

  mutable std::mutex metrics_mutex;
  mutable operation::read_source_metrics metrics;

public:
  explicit libfdb_object_listing_source(
    ceph::libfdb::database_handle database)
    : dbh(std::move(database))
  {
    if (!dbh) {
      throw std::invalid_argument {
        "SALad libfdb listing source requires database handle"
      };
    }
  }

  libfdb_object_listing_source(const libfdb_object_listing_source&) = delete;
  libfdb_object_listing_source(libfdb_object_listing_source&& other)
  {
    const std::scoped_lock lock {other.metrics_mutex};

    dbh = std::move(other.dbh);
    metrics = other.metrics;
  }

  libfdb_object_listing_source& operator=(
    const libfdb_object_listing_source&) = delete;
  libfdb_object_listing_source& operator=(
    libfdb_object_listing_source&&) = delete;

public:
  void reset_read_metrics() const
  {
    const std::scoped_lock lock {metrics_mutex};

    metrics = {};
  }

  std::vector<operation::object_listing_scan_entry<data::object_version_record>>
  scan(const operation::object_listing_plan& plan) const
  {
    auto completed = libfdb_async_detail::transact(dbh, {}, null_yield,
      [&plan](ceph::libfdb::transaction_handle& txn) -> stdexec::task<scan_result> {
        scan_result result;
        const auto observe_object = [](const data::object_version_record&) {};
        const auto observe_prefix = [](const data::common_prefix&) {};
        operation::object_listing_consumer consumer {
          plan, libfdb_listing_detail::listing_accessor, observe_object, observe_prefix};
        auto collect_candidate = [&](data::object_version_record row) {
          const auto decision = consumer(std::move(row));

          if (datum::acceptance::skip == decision) {
            return decision;
          }

          // The differential source retains the lookahead row for its independent page reader:
          result.rows.push_back(std::move(row));
          return datum::acceptance::reject_and_stop == decision
            ? datum::acceptance::accept_and_stop : decision;
        };
        const std::identity identity;
        const auto decode = [](const std::span<const std::uint8_t> bytes) {
          data::object_version_record row;
          ceph::libfdb::from::convert(bytes, row);
          return row;
        };
        result.progress = co_await libfdb_listing_detail::visit_listing_rows(
          txn, plan, identity, decode, collect_candidate);

        co_return result;
      });

    auto result = std::move(completed.value);

    {
      const std::scoped_lock lock {metrics_mutex};

      metrics.scanned += result.progress.scanned;
      metrics.matched += static_cast<data::object_count>(
        std::size(result.rows));
      metrics.backend_round_trips += result.progress.backend_round_trips;
    }

    return result.rows | std::views::as_rvalue | std::views::transform([&plan](auto row) {
      return operation::object_listing_scan_entry_for(operation::index(plan), std::move(row));
    }) | std::ranges::to<std::vector>();
  }

  std::optional<data::version_epoch>
  resolve_object_listing_cursor(
    const operation::object_listing_preplan& preplan,
    const data::object_list_cursor& cursor) const
  {
    const auto object_prefix = key::version_index_key_prefix(
      preplan.query.bucket, preplan.query.ns) / cursor.name;
    auto completed = ceph::libfdb::make_transactor(dbh)(
      [&preplan, &cursor, &object_prefix](
        ceph::libfdb::transaction_handle& txn)
          -> std::pair<std::optional<data::version_epoch>, data::object_count> {
        data::object_count scanned = 0;

        for (auto&& row : ceph::libfdb::scan<data::object_version_record>(
               txn, ceph::libfdb::select(datum::key::key_view(object_prefix)))) {
          ++scanned;
          auto validated = operation::object_listing_scan_entry_for(
            operation::object_listing_index::version, std::move(row.second));
          const auto& object = validated.entry.object;

          if (object.bucket == preplan.query.bucket &&
              object.name == cursor.name &&
              object.ns == preplan.query.ns &&
              object.instance == cursor.instance) {
            return { validated.entry.epoch, scanned };
          }
        }

        return { std::nullopt, scanned };
      });

    const auto result = ceph::libfdb::detail::take_operation_result(std::move(completed));

    {
      const std::scoped_lock lock {metrics_mutex};

      metrics.scanned += result.second;
      ++metrics.backend_round_trips;
    }

    return result.first;
  }

  operation::read_source_metrics object_listing_metrics() const
  {
    const std::scoped_lock lock {metrics_mutex};

    return metrics;
  }
};

static_assert(operation::object_listing_read_source<libfdb_object_listing_source>);

} // namespace rgw::salad::integration

#endif
