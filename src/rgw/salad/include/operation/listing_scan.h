// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_LISTING_SCAN_H
 #define RGW_SALAD_OPERATION_LISTING_SCAN_H

#include <datum/interval/query.h>

#include "keyspace/object.h"
#include "operation/listing_page.h"

#include <concepts>
#include <cstddef>
#include <optional>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <utility>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

template <typename EntryT = data::bucket_index_entry>
struct object_listing_scan_entry final {
  datum::key::encoded_key storage_key;
  EntryT entry;
};

namespace detail {

inline constexpr object_listing_accessor default_listing_scan_accessor {
  [](auto&& entry) -> decltype((std::forward<decltype(entry)>(entry).entry)) {
    return (std::forward<decltype(entry)>(entry).entry);
  }};

template <typename AccessorT, typename RecordT>
concept object_listing_scan_key_accessor =
  requires(const AccessorT& accessor, const RecordT& record) {
    { accessor.storage_key(record) } -> std::convertible_to<std::string_view>;
  };

template <typename RangeT, typename AccessorT>
concept object_listing_scan_entry_range =
  object_listing_entry_range<RangeT, AccessorT> &&
  object_listing_scan_key_accessor<
    AccessorT,
    std::remove_cvref_t<std::ranges::range_reference_t<RangeT>>>;

} // namespace detail

constexpr datum::key::encoded_key
object_listing_storage_key_for(const object_listing_index listing_index,
                               const data::bucket_identity& bucket,
                               const std::string_view ns,
                               const std::string_view name,
                               const std::string_view instance,
                               const data::version_epoch epoch)
{
  switch (listing_index) {
  case object_listing_index::current:
    return key::current_index_key(bucket, ns, name);
  case object_listing_index::version:
    return key::version_index_key(bucket, ns, name, epoch, instance);
  }

  std::unreachable();
}

namespace detail {

template <typename EntryT>
concept object_listing_key_record =
  requires(const EntryT& entry, const object_listing_index listing_index) {
    object_listing_storage_key_for(listing_index, entry.object.bucket, entry.object.ns,
                                    entry.object.name, entry.object.instance, entry.epoch);
  };

} // namespace detail

constexpr datum::key::encoded_key
object_listing_storage_key_for(const object_listing_index listing_index,
                               const detail::object_listing_key_record auto& entry)
{
  return object_listing_storage_key_for(
    listing_index, entry.object.bucket, entry.object.ns, entry.object.name,
    entry.object.instance, entry.epoch);
}

constexpr datum::key::encoded_key
object_listing_storage_key_for(const object_listing_plan& plan,
                               const detail::object_listing_key_record auto& entry)
{
  return object_listing_storage_key_for(index(plan), entry);
}

template <detail::object_listing_key_record EntryT>
constexpr auto object_listing_scan_entry_for(const object_listing_index listing_index,
                                             EntryT entry)
{
  return object_listing_scan_entry<EntryT> {
    .storage_key = object_listing_storage_key_for(listing_index, entry),
    .entry = std::move(entry)
  };
}

template <detail::object_listing_key_record EntryT>
constexpr auto object_listing_scan_entry_for(const object_listing_plan& plan, EntryT entry)
{
  return object_listing_scan_entry_for(index(plan), std::move(entry));
}

constexpr bool object_listing_scan_contains(const object_listing_plan& plan,
                                            const std::string_view storage_key)
{
  return datum::interval::contains(scan(plan), storage_key);
}

struct object_listing_scan_budget final {
  std::optional<std::size_t> max_emit_candidates;

  constexpr bool empty() const noexcept
  {
    return max_emit_candidates && 0 == *max_emit_candidates;
  }

  constexpr std::size_t kv_row_limit() const noexcept
  {
    return max_emit_candidates.value_or(0);
  }
};

// Bound decoded scan candidates when page truncation cannot hide behind grouping:
constexpr object_listing_scan_budget
object_listing_scan_budget_for(const object_listing_plan& plan) noexcept
{
  const auto& listing_policy = policy(plan);

  if (detail::no_results_requested(listing_policy)) {
    return {
      .max_emit_candidates = 0
    };
  }

  if (!listing_policy.limit ||
      !listing_policy.delimiter.empty()) {
    return {};
  }

  return {
    .max_emit_candidates = 1 + static_cast<std::size_t>(*listing_policy.limit)
  };
}

template <typename SourceT>
concept object_listing_scan_source =
  requires(SourceT& source, const object_listing_plan& plan) {
    list_objects(plan, source.scan(plan), detail::default_listing_scan_accessor);
  };

template <typename RangeT, typename AccessorT>
requires detail::object_listing_scan_entry_range<RangeT, AccessorT> &&
         requires(const object_listing_plan& plan, RangeT&& entries, const AccessorT& accessor) {
           list_objects(plan, std::forward<RangeT>(entries), accessor);
         }
constexpr data::object_list_page
list_objects_from_scan(const object_listing_plan& plan,
                       RangeT&& scanned_entries,
                       const AccessorT& accessor)
{
  const auto in_scan = [&plan, &accessor](const auto& entry) {
    return object_listing_scan_contains(plan, accessor.storage_key(entry));
  };
  auto entries = std::ranges::ref_view {scanned_entries} |
                 std::views::filter(in_scan);

  if constexpr (std::ranges::borrowed_range<RangeT>) {
    return list_objects(plan, entries, accessor);
  } else {
    return list_objects(plan, std::move(entries), accessor);
  }
}

template <typename RangeT>
requires requires(const object_listing_plan& plan, RangeT&& entries) {
  list_objects_from_scan(plan, std::forward<RangeT>(entries),
                          detail::default_listing_scan_accessor);
}
constexpr data::object_list_page
list_objects_from_scan(const object_listing_plan& plan,
                       RangeT&& scanned_entries)
{
  return list_objects_from_scan(
    plan,
    std::forward<RangeT>(scanned_entries),
    detail::default_listing_scan_accessor);
}

template <object_listing_scan_source SourceT>
constexpr data::object_list_page
list_objects_from_scan_source(const object_listing_plan& plan,
                              SourceT& source)
{
  return list_objects(plan,
                      source.scan(plan),
                      detail::default_listing_scan_accessor);
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_LISTING_SCAN_H
