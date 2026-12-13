#ifndef CEPH_RGW_SALAD_OPERATION_PUBLICATION_READ_H
 #define CEPH_RGW_SALAD_OPERATION_PUBLICATION_READ_H

#include "codec/index_mutation.h"
#include "codec/publication.h"
#include "operation/listing_page.h"
#include "operation/object_listing.h"
#include "operation/publication.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace rgw::salad::publication {

namespace datum = ceph::salad::datum;

inline void verify_descriptor(const std::optional<std::string_view> stored,
  const descriptor& expected)
{
  index::require_success(stored ? 0 : -ENOENT);
  const auto observed = read_catalog(*stored);
  index::require_success(observed == expected ? 0 : -ESTALE);
}

inline std::array<std::uint64_t, 4> decode_statistics(const std::optional<std::string_view> framed)
try
 {
  return framed ? index::unpack<std::array<std::uint64_t, 4>>(*framed) :
    std::array<std::uint64_t, 4> {};
 }
catch (...)
 {
  throw std::system_error {EIO, std::generic_category()};
 }

inline std::uint64_t decode_counter(const std::optional<std::string_view> bytes)
{
  if (!bytes) { return 0; }
  index::require_success(8 == bytes->size() ? 0 : -EIO);
  auto total = std::uint64_t {0};
  for (auto byte = 0uz; byte < 8; ++byte) {
    total |= static_cast<std::uint64_t>(static_cast<unsigned char>((*bytes)[byte])) << (8 * byte);
  }

  return total;
}

inline std::array<std::uint64_t, 4> decode_statistics(
  const std::span<const std::optional<std::string_view>, 4> counters)
{
  std::array<std::uint64_t, 4> totals {};
  std::ranges::transform(counters, totals.begin(), decode_counter);

  return totals;
}

// L rows describe visible current objects; they have neither version ids nor epochs:
class listing final
{
  struct accessor final
  {
    std::string_view name(const operation::object_listing_row& row) const { return row.name; }
    bool exists(const operation::object_listing_row&) const { return true; }
    data::version_visibility visibility(const operation::object_listing_row& row) const
    { return row.visibility; }
    data::object_kind kind(const operation::object_listing_row& row) const { return row.kind; }
  };

  struct object_sink final
  {
    operation::object_listing_page& page;

    void operator()(operation::object_listing_row row) const
    { page.rows.push_back(std::move(row)); }
  };

  struct prefix_sink final
  {
    operation::object_listing_page& page;

    void operator()(data::common_prefix prefix) const
    { page.common_prefixes.push_back(std::move(prefix.prefix)); }
  };

  operation::object_listing_policy options;
  operation::object_listing_residuals filters;

  operation::object_listing_page page;

  accessor access;

  object_sink objects;
  prefix_sink prefixes;

  operation::object_listing_consumer<accessor, object_sink, prefix_sink> consumer;

  std::string lower;
  std::string upper;

  bool inclusive = true;
  bool stopped = false;

  static operation::object_listing_policy checked_policy(const data::object_list_query& query)
  {
    index::require_success(query.include_versions || !query.ns.empty() || !query.enforce_ns ||
      data::listing_order::ordered != query.order ? -ENOTSUP : 0);
    index::require_success(!query.limit ||
      !operation::detail::name_only_cursor(query.marker) ||
      !operation::detail::name_only_cursor(query.end_marker) ? -EINVAL : 0);
    index::require_success(maximum_listing_results < *query.limit ? -E2BIG : 0);

    return operation::detail::policy_for(query);
  }

 public:
  explicit listing(const data::object_list_query& query)
    : options(checked_policy(query)),
      filters(operation::detail::residuals_for(query)),
      page {.bucket = query.bucket},
      objects {page},
      prefixes {page},
      consumer(options, filters, access, objects, prefixes),
      lower(index::listing_key(query.prefix)),
      upper(*datum::key::byte_string_domain::prefix_upper_bound(lower))
  {
    if (!query.marker.name.empty()) {
      auto marker = index::listing_key(query.marker.name);
      if (operation::detail::common_prefix_cursor(query, query.marker)) {
        marker = *datum::key::byte_string_domain::prefix_upper_bound(marker);
        lower = std::max(lower, marker);
      }
      if (!operation::detail::common_prefix_cursor(query, query.marker) && lower <= marker) {
        lower = std::move(marker);
        inclusive = false;
      }
    }
    if (!query.end_marker.name.empty()) {
      upper = std::min(upper, index::listing_key(query.end_marker.name));
    }
  }

  listing(const listing&) = delete;
  listing(listing&&) = delete;

  listing& operator=(const listing&) = delete;
  listing& operator=(listing&&) = delete;

 public:
  std::string_view lower_bound() const noexcept { return lower; }
  std::string_view upper_bound() const noexcept { return upper; }
  bool lower_inclusive() const noexcept { return inclusive; }
  bool done() const noexcept
  { return stopped || lower >= upper || operation::detail::no_results_requested(options); }

  void offer(const std::string_view key, const std::string_view bytes)
  {
    if (done() || key < lower || (!inclusive && key == lower)) { return; }
    if (key >= upper) {
      stopped = true;
      return;
    }
    index::require_success(key.starts_with('L') && 1 < key.size() &&
      key.size() <= 1 + operation::maximum_index_mutation_name ? 0 : -EIO);
    auto fields = [&] {
      try
       {
        return index::unpack<data::object_listing_fields>(bytes);
       }
      catch (...)
       {
        throw std::system_error {EIO, std::generic_category()};
       }
    }();
    operation::object_listing_row row {
      .name = std::string {key.substr(1)},
      .etag = std::move(fields.etag),
      .storage_class = std::move(fields.storage_class),
      .owner = std::move(fields.owner),
      .restore_expiry = fields.restore_expiry,
      .mtime = fields.mtime,
      .size = fields.accounted_size,
      .visibility = data::version_visibility::current,
      .kind = data::object_kind::normal,
      .restore = fields.restore,
      .appendable = fields.appendable
    };
    const auto group = operation::detail::common_prefix_for(row, options, access);
    lower = group ? *datum::key::byte_string_domain::prefix_upper_bound(index::listing_key(*group))
      : std::string {key};
    inclusive = group.has_value();
    stopped = datum::acceptance::reject_and_stop == consumer(std::move(row));
  }

  operation::object_listing_page finish() &&
  {
    auto summary = std::move(consumer).finish();
    page.truncated = summary.truncated;
    page.next_marker = std::move(summary.next_marker);

    return std::move(page);
  }

};

inline constexpr std::uint32_t listing_window_size = 128;

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_OPERATION_PUBLICATION_READ_H
