// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_LISTING_PAGE_H
 #define RGW_SALAD_OPERATION_LISTING_PAGE_H

#include <datum/key.h>
#include <datum/range.h>

#include "operation/listing_plan.h"
#include "operation/visibility.h"

#include <compare>
#include <concepts>
#include <functional>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace rgw::salad::operation {

template <typename RecordT>
requires std::same_as<std::remove_cvref_t<RecordT>, data::object_version_record>
constexpr data::bucket_index_entry object_listing_entry_for(RecordT&& record)
{
  return {
    .object = std::forward<RecordT>(record).object,
    .epoch = record.epoch,
    .exists = record.exists,
    .visibility = record.visibility,
    .kind = record.kind,
    .listing = std::forward<RecordT>(record).listing
  };
}

struct object_listing_summary final {
  bool truncated = false;
  data::object_list_cursor next_marker;
  data::object_count emitted = 0;
};

namespace detail {

namespace op = rgw::salad::operation;

// Non-positive listing limits request an empty page; std::nullopt is unbounded.
inline constexpr data::object_count empty_listing_limit = 0;

// Policy observations borrow a record; owned emission preserves its value category.
template <typename ProjectionT, typename EntryT>
concept object_listing_projection =
  std::invocable<const ProjectionT&, const EntryT&> &&
  std::is_lvalue_reference_v<std::invoke_result_t<const ProjectionT&, const EntryT&>> &&
  requires(const ProjectionT& project, const EntryT& entry) {
    { std::invoke(project, entry).object.name } -> std::convertible_to<std::string_view>;
    { std::invoke(project, entry).object.instance } -> std::convertible_to<std::string_view>;
    { std::invoke(project, entry).epoch } -> std::convertible_to<data::version_epoch>;
    { std::invoke(project, entry).exists } -> std::convertible_to<bool>;
    { std::invoke(project, entry).visibility } -> std::convertible_to<data::version_visibility>;
    { std::invoke(project, entry).kind } -> std::convertible_to<data::object_kind>;
  };

template <typename ProjectionT = std::identity>
struct object_listing_accessor final {
  [[no_unique_address]] ProjectionT project;

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr std::string_view name(const EntryT& entry) const
  {
    return std::invoke(project, entry).object.name;
  }

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr std::string_view instance(const EntryT& entry) const
  {
    return std::invoke(project, entry).object.instance;
  }

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr data::version_epoch epoch(const EntryT& entry) const
  {
    return std::invoke(project, entry).epoch;
  }

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr bool exists(const EntryT& entry) const
  {
    return std::invoke(project, entry).exists;
  }

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr data::version_visibility visibility(const EntryT& entry) const
  {
    return std::invoke(project, entry).visibility;
  }

  template <typename EntryT>
  requires object_listing_projection<ProjectionT, EntryT>
  constexpr data::object_kind kind(const EntryT& entry) const
  {
    return std::invoke(project, entry).kind;
  }

  template <typename EntryT>
  requires requires(const EntryT& entry) { entry.storage_key; } &&
    (std::same_as<std::remove_cvref_t<decltype(std::declval<EntryT>().storage_key)>,
                  datum::key::encoded_key> ||
     std::convertible_to<decltype((std::declval<const EntryT&>().storage_key)), std::string_view>)
  constexpr std::string_view storage_key(const EntryT& entry) const
  {
    if constexpr (std::same_as<std::remove_cvref_t<decltype(entry.storage_key)>,
                               datum::key::encoded_key>) {
      return datum::key::key_view(entry.storage_key);
    } else {
      return entry.storage_key;
    }
  }

  template <typename EntryT>
  requires std::invocable<const ProjectionT&, EntryT&&> &&
    (std::same_as<std::remove_cvref_t<std::invoke_result_t<const ProjectionT&, EntryT&&>>,
                  data::bucket_index_entry> ||
     std::same_as<std::remove_cvref_t<std::invoke_result_t<const ProjectionT&, EntryT&&>>,
                  data::object_version_record>)
  constexpr decltype(auto) emit(EntryT&& entry) const
  {
    using record_type = std::remove_cvref_t<std::invoke_result_t<const ProjectionT&, EntryT&&>>;

    if constexpr (std::same_as<record_type, data::bucket_index_entry>) {
      return std::invoke(project, std::forward<EntryT>(entry));
    }

    if constexpr (std::same_as<record_type, data::object_version_record>) {
      return object_listing_entry_for(std::invoke(project, std::forward<EntryT>(entry)));
    }
  }
};

template <typename AccessorT, typename EntryT>
concept object_listing_entry_accessor =
  requires(const AccessorT& accessor, const EntryT& entry) {
    { accessor.name(entry) } -> std::convertible_to<std::string_view>;
    { accessor.exists(entry) } -> std::same_as<bool>;
    { accessor.visibility(entry) } -> std::same_as<data::version_visibility>;
    { accessor.kind(entry) } -> std::same_as<data::object_kind>;
  };

template <typename RangeT, typename AccessorT>
concept object_listing_entry_range =
  std::ranges::input_range<RangeT> &&
  object_listing_entry_accessor<
    AccessorT,
    std::remove_cvref_t<std::ranges::range_reference_t<RangeT>>>;

template <typename EntryT, typename AccessorT>
constexpr bool current_listing_visible(const EntryT& entry,
                                       const AccessorT& accessor)
{
  return op::current_listing_visible(
    accessor.exists(entry), accessor.visibility(entry), accessor.kind(entry));
}

template <typename EntryT, typename AccessorT>
constexpr bool version_listing_visible(const EntryT& entry,
                                       const AccessorT& accessor)
{
  return op::version_listing_visible(
    accessor.exists(entry), accessor.visibility(entry), accessor.kind(entry));
}

template <typename EntryT, typename AccessorT>
constexpr bool visible(const EntryT& entry,
                       const object_listing_policy& policy,
                       const AccessorT& accessor)
{
  return policy.include_versions ? version_listing_visible(entry, accessor)
                                 : current_listing_visible(entry, accessor);
}

template <typename EntryT, typename AccessorT>
constexpr std::strong_ordering
compare_version_epoch(const EntryT& entry,
                      const data::object_list_cursor& cursor,
                      const AccessorT& accessor)
{
  // CLS ordered-list keys sort versions by decreasing versioned_epoch before
  // using the public version id/instance as the collision tie-breaker.
  if constexpr (requires { accessor.epoch(entry); }) {
    return cursor.epoch ? *cursor.epoch <=> accessor.epoch(entry) : std::strong_ordering::equal;
  }

  if (cursor.epoch) {
    throw std::invalid_argument {"a current-only listing cannot compare a version epoch"};
  }

  return std::strong_ordering::equal;
}

template <typename EntryT, typename AccessorT>
constexpr std::strong_ordering compare_cursor(const EntryT& entry,
                                              const data::object_list_cursor& cursor,
                                              const AccessorT& accessor)
{
  if (auto order = accessor.name(entry) <=> cursor.name; 0 != order) {
    return order;
  }

  if (auto order = compare_version_epoch(entry, cursor, accessor); 0 != order) {
    return order;
  }

  if (!cursor.exact_instance) {
    return std::strong_ordering::equal;
  }

  if constexpr (requires { accessor.instance(entry); }) {
    return accessor.instance(entry) <=> cursor.instance;
  }

  throw std::invalid_argument {"a current-only listing cannot compare a version cursor"};
}

template <typename EntryT, typename AccessorT>
constexpr bool version_key_marker_includes_entry(
  const EntryT& entry,
  const data::object_list_cursor& marker,
  const object_listing_policy& policy,
  const AccessorT& accessor)
{
  // RGW ListVersions key markers resume at the named key's newest version.
  return policy.include_versions &&
         !marker.name.empty() &&
         marker.instance.empty() &&
         !marker.exact_instance &&
         !marker.epoch &&
         accessor.name(entry) == marker.name;
}

template <typename EntryT, typename AccessorT>
constexpr bool passes_residuals(const EntryT& entry,
                                const object_listing_residuals& residuals,
                                const object_listing_policy& policy,
                                const AccessorT& accessor)
{
  const std::string_view name = accessor.name(entry);

  if (residuals.prefix && !name.starts_with(*residuals.prefix)) {
    return false;
  }

  if (residuals.marker &&
      common_prefix_cursor(policy, *residuals.marker) &&
      name.starts_with(residuals.marker->name)) {
    return false;
  }

  if (residuals.marker &&
      !version_key_marker_includes_entry(entry, *residuals.marker, policy,
                                         accessor) &&
      std::strong_ordering::greater !=
        compare_cursor(entry, *residuals.marker, accessor)) {
    return false;
  }

  if (residuals.end_marker &&
      std::strong_ordering::less !=
        compare_cursor(entry, *residuals.end_marker, accessor)) {
    return false;
  }

  return true;
}

template <typename EntryT, typename AccessorT>
constexpr bool should_emit(const EntryT& entry,
                           const object_listing_policy& listing_policy,
                           const object_listing_residuals& residuals,
                           const AccessorT& accessor)
{

  if (!visible(entry, listing_policy, accessor)) {
    return false;
  }

  return passes_residuals(entry, residuals, listing_policy, accessor);
}

template <typename EntryT, typename AccessorT>
constexpr bool should_emit(const EntryT& entry, const object_listing_plan& plan,
  const AccessorT& accessor)
{
  return should_emit(entry, policy(plan), residuals(plan), accessor);
}

template <typename EntryT, typename AccessorT>
constexpr std::optional<std::string_view>
common_prefix_for(const EntryT& entry,
                  const object_listing_policy& listing_policy,
                  const AccessorT& accessor)
{

  if (listing_policy.delimiter.empty()) {
    return std::nullopt;
  }

  const std::string_view name = accessor.name(entry);
  const auto offset = listing_policy.prefix.size();
  const auto delimiter_position = name.find(listing_policy.delimiter, offset);

  if (std::string_view::npos == delimiter_position) {
    return std::nullopt;
  }

  return name.substr(0, delimiter_position + listing_policy.delimiter.size());
}

template <typename EntryT, typename AccessorT>
constexpr std::optional<std::string_view> common_prefix_for(const EntryT& entry,
  const object_listing_plan& plan, const AccessorT& accessor)
{
  return common_prefix_for(entry, policy(plan), accessor);
}

constexpr bool result_limit_reached(const object_listing_summary& summary,
                                    const object_listing_policy& policy) noexcept
{
  return policy.limit &&
         empty_listing_limit < *policy.limit &&
         *policy.limit <= summary.emitted;
}

constexpr bool no_results_requested(const object_listing_policy& policy) noexcept
{
  return policy.limit &&
         *policy.limit <= empty_listing_limit;
}

constexpr bool repeated_common_prefix(const std::optional<std::string>& previous,
                                      const std::string_view prefix)
{
  return previous && *previous == prefix;
}

template <typename EntryT, typename AccessorT>
constexpr void update_listing_cursor(data::object_list_cursor& cursor, const EntryT& entry,
                                      const object_listing_policy& policy,
                                      const AccessorT& accessor)
{
  cursor.name.assign(accessor.name(entry));

  if (!policy.include_versions) {
    cursor.instance.clear();
    cursor.exact_instance = false;
    cursor.epoch.reset();
    return;
  }

  if constexpr (requires { accessor.instance(entry); accessor.epoch(entry); }) {
    cursor.instance.assign(accessor.instance(entry));
    cursor.exact_instance = true;
    cursor.epoch = accessor.epoch(entry);
    return;
  }

  throw std::invalid_argument {"a current-only listing cannot produce a version cursor"};
}

template <typename AccessorT, typename EntryT>
concept object_listing_emitter = requires(const AccessorT& accessor, EntryT&& entry) {
  { accessor.emit(std::forward<EntryT>(entry)) } -> std::convertible_to<data::bucket_index_entry>;
};

template <typename SinkT, typename AccessorT, typename EntryT>
requires std::invocable<SinkT&, EntryT> ||
         requires(SinkT& sink, const AccessorT& accessor, EntryT&& entry) {
           std::invoke(sink, accessor.emit(entry), std::forward<EntryT>(entry));
         } ||
         requires(SinkT& sink, const AccessorT& accessor, EntryT&& entry) {
           std::invoke(sink, accessor.emit(std::forward<EntryT>(entry)));
         }
constexpr void emit_object(SinkT& sink, const AccessorT& accessor, EntryT&& entry)
{
  if constexpr (std::invocable<SinkT&, EntryT>) {
    std::invoke(sink, std::forward<EntryT>(entry));
  } else if constexpr (requires {
    std::invoke(sink, accessor.emit(entry), std::forward<EntryT>(entry));
  }) {
    // The source also reaches the sink, so observe it before transferring ownership.
    std::invoke(sink, accessor.emit(entry), std::forward<EntryT>(entry));
  } else {
    std::invoke(sink, accessor.emit(std::forward<EntryT>(entry)));
  }
}

template <typename SinkT, typename AccessorT, typename EntryT>
concept object_listing_sink = requires(SinkT& sink, const AccessorT& accessor, EntryT&& entry) {
  emit_object(sink, accessor, std::forward<EntryT>(entry));
};

template <typename RangeT>
using object_page_reference = std::conditional_t<std::ranges::borrowed_range<RangeT>,
  std::ranges::range_reference_t<RangeT>, std::ranges::range_rvalue_reference_t<RangeT>>;

} // namespace detail

// A page can span backend windows; borrow its policy and sinks through completion:
template <typename AccessorT, typename ObjectSinkT, typename PrefixSinkT>
class object_listing_consumer final
{
  const object_listing_policy& options;
  const object_listing_residuals& filters;

  const AccessorT& accessor;

  ObjectSinkT& object_sink;

  PrefixSinkT& prefix_sink;

  object_listing_summary summary;

  std::optional<std::string> previous_common_prefix;

 public:
  constexpr object_listing_consumer(const object_listing_plan& plan, const AccessorT& accessor,
    ObjectSinkT& objects, PrefixSinkT& prefixes)
    : object_listing_consumer(policy(plan), residuals(plan), accessor, objects, prefixes)
  {}

  constexpr object_listing_consumer(const object_listing_policy& options,
    const object_listing_residuals& filters, const AccessorT& accessor,
    ObjectSinkT& objects, PrefixSinkT& prefixes)
    : options(options),
      filters(filters),
      accessor(accessor),
      object_sink(objects),
      prefix_sink(prefixes)
  {}

  template <typename ...Args>
  requires (4 == sizeof...(Args) or 5 == sizeof...(Args)) and (!(std::is_lvalue_reference_v<Args> and ...))
  object_listing_consumer(Args&& ...args) = delete;

 public:
  template <typename EntryT>
  requires detail::object_listing_sink<ObjectSinkT, AccessorT, EntryT>
  constexpr datum::acceptance operator()(EntryT&& entry)
  {
    if (summary.truncated || detail::no_results_requested(options)) {
      return datum::acceptance::reject_and_stop;
    }

    if (!detail::should_emit(entry, options, filters, accessor)) {
      return datum::acceptance::skip;
    }

    const auto prefix = detail::common_prefix_for(entry, options, accessor);

    if (prefix && detail::repeated_common_prefix(previous_common_prefix, *prefix)) {
      return datum::acceptance::skip;
    }

    if (detail::result_limit_reached(summary, options)) {
      summary.truncated = true;
      return datum::acceptance::reject_and_stop;
    }

    if (prefix) {
      auto value = data::common_prefix {.prefix = std::string {*prefix}};
      summary.next_marker = {.name = value.prefix};
      previous_common_prefix = value.prefix;
      std::invoke(prefix_sink, std::move(value));
      ++summary.emitted;
      return datum::acceptance::accept;
    }

    detail::update_listing_cursor(summary.next_marker, entry, options, accessor);
    detail::emit_object(object_sink, accessor, std::forward<EntryT>(entry));
    ++summary.emitted;

    return datum::acceptance::accept;
  }

  constexpr object_listing_summary finish() &&
  {
    if (!summary.truncated) {
      summary.next_marker = {};
    }

    return std::move(summary);
  }

};

template <typename RangeT, typename AccessorT,
          typename ObjectSinkT, typename PrefixSinkT>
requires detail::object_listing_entry_range<RangeT, AccessorT> &&
         detail::object_listing_sink<ObjectSinkT, AccessorT,
                                     std::ranges::range_reference_t<RangeT>> &&
         std::invocable<PrefixSinkT&, data::common_prefix>
constexpr object_listing_summary
list_objects_into(const object_listing_plan& plan,
                  RangeT&& scanned_entries,
                  const AccessorT& accessor,
                  ObjectSinkT&& object_sink,
                  PrefixSinkT&& prefix_sink)
{
  object_listing_consumer consumer {plan, accessor, object_sink, prefix_sink};

  if (!detail::no_results_requested(policy(plan))) {
    static_cast<void>(datum::visit_range(scanned_entries, std::ref(consumer)));
  }

  return std::move(consumer).finish();
}

template <typename RangeT, typename AccessorT>
requires detail::object_listing_entry_range<RangeT, AccessorT> &&
         (std::convertible_to<detail::object_page_reference<RangeT>, data::bucket_index_entry> ||
          detail::object_listing_emitter<AccessorT, detail::object_page_reference<RangeT>>)
constexpr data::object_list_page list_objects(const object_listing_plan& plan,
                                              RangeT&& scanned_entries,
                                              const AccessorT& accessor)
{
  data::object_list_page page;

  const auto append_object = [&page](data::bucket_index_entry object) {
    page.objects.push_back(std::move(object));
  };

  const auto append_prefix = [&page](data::common_prefix prefix) {
    page.common_prefixes.push_back(std::move(prefix));
  };

  const auto summarize = [&plan, &accessor, &append_object, &append_prefix](auto&& entries) {
    return list_objects_into(
      plan, std::forward<decltype(entries)>(entries), accessor,
      append_object, append_prefix);
  };

  auto summary = [&summarize, &scanned_entries] {
    if constexpr (std::ranges::borrowed_range<RangeT>) {
      return summarize(scanned_entries);
    } else {
      return summarize(
        std::ranges::ref_view {scanned_entries} | std::views::as_rvalue);
    }
  }();

  page.truncated = summary.truncated;
  page.next_marker = std::move(summary.next_marker);

  return page;
}

template <typename RangeT>
requires requires(const object_listing_plan& plan, RangeT&& entries) {
  list_objects(plan, std::forward<RangeT>(entries), detail::object_listing_accessor<> {});
}
constexpr data::object_list_page list_objects(const object_listing_plan& plan,
                                              RangeT&& scanned_entries)
{
  return list_objects(plan, std::forward<RangeT>(scanned_entries),
                      detail::object_listing_accessor<> {});
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_LISTING_PAGE_H
