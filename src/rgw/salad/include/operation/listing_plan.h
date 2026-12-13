// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_LISTING_PLAN_H
 #define RGW_SALAD_OPERATION_LISTING_PLAN_H

#include <datum/interval/query.h>
#include <datum/plan/query.h>

#include "model/data.h"
#include "keyspace/object.h"

#include <concepts>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

enum struct object_listing_index : std::uint8_t {
  current,
  version
};

struct object_listing_residuals final {
  std::optional<std::string> prefix;
  std::optional<data::object_list_cursor> marker;
  std::optional<data::object_list_cursor> end_marker;
};

struct object_listing_policy final {
  std::string prefix;
  std::string delimiter;
  data::listing_order order = data::listing_order::ordered;
  std::optional<data::object_count> limit;
  bool include_versions = false;
};

struct object_listing_control final {
  object_listing_index index = object_listing_index::current;
  object_listing_policy policy;
};

struct object_listing_resolution_requirements final {
  std::optional<data::object_list_cursor> marker;
  std::optional<data::object_list_cursor> end_marker;
};

struct object_listing_preplan final {
  data::object_list_query query;
  object_listing_resolution_requirements requirements;
};

using object_listing_plan =
  datum::plan::query_expression<datum::key::byte_query, std::tuple<>,
    std::tuple<object_listing_residuals>, std::tuple<object_listing_control>>;

constexpr const datum::key::byte_query& scan(const object_listing_plan& plan) noexcept
{
  return plan.intervals;
}

constexpr const object_listing_residuals&
residuals(const object_listing_plan& plan) noexcept
{
  return datum::plan::residual<object_listing_residuals>(plan);
}

constexpr const object_listing_control&
control(const object_listing_plan& plan) noexcept
{
  return datum::plan::control<object_listing_control>(plan);
}

constexpr object_listing_index index(const object_listing_plan& plan) noexcept
{
  return control(plan).index;
}

// Select the physical listing index before cursor resolution:
constexpr object_listing_index
object_listing_index_for(const data::object_list_query& query) noexcept
{
  return query.include_versions ? object_listing_index::version
                                : object_listing_index::current;
}

constexpr object_listing_index
object_listing_index_for(const data::object_list_request& request) noexcept
{
  return request.include_versions ? object_listing_index::version
                                  : object_listing_index::current;
}

constexpr const object_listing_policy&
policy(const object_listing_plan& plan) noexcept
{
  return control(plan).policy;
}

namespace detail {

constexpr bool empty_cursor(const data::object_list_cursor& cursor) noexcept
{
  return cursor.name.empty() &&
         cursor.instance.empty() &&
         !cursor.exact_instance &&
         !cursor.epoch;
}

constexpr bool name_only_cursor(const data::object_list_cursor& cursor) noexcept
{
  return cursor.instance.empty() &&
         !cursor.exact_instance &&
         !cursor.epoch;
}

constexpr bool needs_version_cursor_resolution(const data::object_list_query& query,
                                               const data::object_list_cursor& cursor) noexcept
{
  // Version-index keys sort by descending epoch before public version id, so
  // an exact version-id cursor must be resolved before it can be planned.
  return query.include_versions &&
         !cursor.name.empty() &&
         cursor.exact_instance &&
         !cursor.epoch;
}

constexpr std::optional<data::object_list_cursor>
cursor_resolution_requirement_for(const data::object_list_query& query,
                                  const data::object_list_cursor& cursor)
{
  if (needs_version_cursor_resolution(query, cursor)) {
    return cursor;
  }

  return {};
}

constexpr object_listing_resolution_requirements
cursor_resolution_requirements_for(const data::object_list_query& query)
{
  return {
    .marker = cursor_resolution_requirement_for(query, query.marker),
    .end_marker = cursor_resolution_requirement_for(query, query.end_marker)
  };
}

constexpr data::object_list_cursor normalized_marker(const data::object_list_request& request)
{
  if (!empty_cursor(request.continuation)) {
    return request.continuation;
  }

  if (!empty_cursor(request.marker)) {
    return request.marker;
  }

  if (!request.start_after.empty()) {
    return {
      .name = request.start_after
    };
  }

  return {};
}

constexpr bool common_prefix_cursor(const std::string_view listing_prefix,
                                    const std::string_view delimiter,
                                    const data::object_list_cursor& cursor) noexcept
{
  const std::string_view name = cursor.name;

  // RGW resumes after delimiter-generated CommonPrefix markers by skipping the
  // whole grouped prefix, not by treating the marker as an ordinary object key.
  if (delimiter.empty() ||
      !name.starts_with(listing_prefix)) {
    return false;
  }

  if (const auto delimiter_position = name.find(delimiter, listing_prefix.size());
      std::string_view::npos != delimiter_position) {
    return name.size() == delimiter_position + delimiter.size();
  }

  return false;
}

constexpr bool common_prefix_cursor(const data::object_list_query& query,
                                    const data::object_list_cursor& cursor) noexcept
{
  return common_prefix_cursor(query.prefix, query.delimiter, cursor);
}

constexpr bool common_prefix_cursor(const object_listing_policy& policy,
                                    const data::object_list_cursor& cursor) noexcept
{
  return common_prefix_cursor(policy.prefix, policy.delimiter, cursor);
}

constexpr bool can_push_object_name_bounds(const data::object_list_query& query) noexcept
{
  return query.enforce_ns &&
         !query.include_versions &&
         name_only_cursor(query.marker) &&
         name_only_cursor(query.end_marker) &&
         !common_prefix_cursor(query, query.marker);
}

constexpr datum::key::byte_query prefix_scan(const data::object_list_query& query)
{
  if (!query.enforce_ns) {
    return query.include_versions ? key::version_index_query(query.bucket)
                                  : key::current_index_query(query.bucket);
  }

  if (query.include_versions) {
    return key::version_index_name_query(query.bucket, query.ns, query.prefix);
  }

  return key::current_index_name_query(query.bucket, query.ns, query.prefix);
}

constexpr datum::key::byte_query apply_current_cursor_bounds(datum::key::byte_query scan,
                                                      const data::object_list_query& query)
{
  if (!can_push_object_name_bounds(query)) {
    return scan;
  }

  using key_domain = datum::key::byte_string_domain;

  if (!query.marker.name.empty()) {
    scan = scan & datum::key::after<key_domain>(datum::key::take_key(
      key::current_index_key(query.bucket, query.ns, query.marker.name)));
  }

  if (!query.end_marker.name.empty()) {
    scan = scan & datum::key::before<key_domain>(datum::key::take_key(
      key::current_index_key(query.bucket, query.ns, query.end_marker.name)));
  }

  return scan;
}

constexpr std::optional<std::string>
residual_prefix_for(const data::object_list_query& query)
{
  if (!query.prefix.empty()) {
    return query.prefix;
  }

  return std::nullopt;
}

constexpr std::optional<data::object_list_cursor>
residual_cursor_for(const data::object_list_cursor& cursor)
{
  if (!empty_cursor(cursor)) {
    return cursor;
  }

  return std::nullopt;
}

constexpr object_listing_residuals
residuals_for(const data::object_list_query& query)
{
  return {
    .prefix = residual_prefix_for(query),
    .marker = residual_cursor_for(query.marker),
    .end_marker = residual_cursor_for(query.end_marker)
  };
}

constexpr object_listing_policy policy_for(const data::object_list_query& query)
{
  return {
    .prefix = query.prefix,
    .delimiter = query.delimiter,
    .order = query.order,
    .limit = query.limit,
    .include_versions = query.include_versions
  };
}

constexpr object_listing_control control_for(const data::object_list_query& query)
{
  return {
    .index = object_listing_index_for(query),
    .policy = policy_for(query)
  };
}

constexpr void validate_object_listing_query(const data::object_list_query& query)
{
  if (data::listing_order::unordered == query.order &&
      !query.delimiter.empty()) {
    throw std::invalid_argument {
      "unordered object listing cannot use delimiter grouping"
    };
  }
}

constexpr object_listing_plan plan_object_listing(const data::object_list_query& query)
{
  validate_object_listing_query(query);

  return {
    .intervals = detail::apply_current_cursor_bounds(detail::prefix_scan(query), query),
    .residuals = std::tuple {detail::residuals_for(query)},
    .controls = std::tuple {detail::control_for(query)}
  };
}

} // namespace detail

constexpr bool ready_to_plan(const object_listing_preplan& preplan) noexcept
{
  return !preplan.requirements.marker &&
         !preplan.requirements.end_marker;
}

constexpr object_listing_preplan
prepare_object_listing(const data::object_list_query& query)
{
  return {
    .query = query,
    .requirements = detail::cursor_resolution_requirements_for(query)
  };
}

constexpr data::object_list_query
normalize_object_listing_request(const data::object_list_request& request)
{
  return {
    .bucket = request.bucket,
    .prefix = request.prefix,
    .delimiter = request.delimiter,
    .marker = detail::normalized_marker(request),
    .end_marker = request.end_marker,
    .ns = request.ns,
    .enforce_ns = request.enforce_ns,
    .include_versions = request.include_versions,
    .order = request.order,
    .limit = request.limit
  };
}

constexpr object_listing_preplan
prepare_object_listing(const data::object_list_request& request)
{
  return prepare_object_listing(normalize_object_listing_request(request));
}

namespace detail {

constexpr void resolve_cursor(data::object_list_cursor& cursor,
                              std::optional<data::object_list_cursor>& requirement,
                              const data::version_epoch epoch,
                              const char *error_message)
{
  if (!requirement) {
    throw std::invalid_argument { error_message };
  }

  cursor.epoch = epoch;
  requirement.reset();
}

} // namespace detail

constexpr object_listing_preplan
resolve_marker_cursor(object_listing_preplan preplan,
                      const data::version_epoch epoch)
{
  detail::resolve_cursor(preplan.query.marker,
                         preplan.requirements.marker,
                         epoch,
                         "object listing marker cursor does not require resolution");

  return preplan;
}

constexpr object_listing_preplan
resolve_end_marker_cursor(object_listing_preplan preplan,
                          const data::version_epoch epoch)
{
  detail::resolve_cursor(preplan.query.end_marker,
                         preplan.requirements.end_marker,
                         epoch,
                         "object listing end-marker cursor does not require resolution");

  return preplan;
}

template <typename ResolverT>
concept object_listing_cursor_resolver =
  requires(ResolverT& resolver,
           const object_listing_preplan& preplan,
           const data::object_list_cursor& cursor) {
    {
      resolver.resolve_object_listing_cursor(preplan, cursor)
    } -> std::same_as<std::optional<data::version_epoch>>;
  };

namespace detail {

template <object_listing_cursor_resolver ResolverT>
constexpr std::optional<data::version_epoch>
resolve_required_cursor_epoch(
  const object_listing_preplan& preplan,
  const std::optional<data::object_list_cursor>& requirement,
  ResolverT& resolver)
{
  if (!requirement) {
    return std::nullopt;
  }

  return resolver.resolve_object_listing_cursor(preplan, *requirement);
}

} // namespace detail

template <object_listing_cursor_resolver ResolverT>
constexpr object_listing_preplan
resolve_object_listing_cursors(object_listing_preplan preplan,
                               ResolverT&& resolver)
{
  // A missing resolution is still an unresolved exact cursor, not a name-only
  // fallback. The adapter decides how to report that protocol/backend miss.
  if (const auto epoch =
        detail::resolve_required_cursor_epoch(preplan,
                                              preplan.requirements.marker,
                                              resolver)) {
    preplan = resolve_marker_cursor(std::move(preplan), *epoch);
  }

  if (const auto epoch =
        detail::resolve_required_cursor_epoch(preplan,
                                              preplan.requirements.end_marker,
                                              resolver)) {
    preplan = resolve_end_marker_cursor(std::move(preplan), *epoch);
  }

  return preplan;
}

constexpr object_listing_plan plan_object_listing(const object_listing_preplan& preplan)
{
  if (!ready_to_plan(preplan)) {
    throw std::invalid_argument {
      "object listing cursors must be resolved before planning"
    };
  }

  return detail::plan_object_listing(preplan.query);
}

constexpr object_listing_plan plan_object_listing(const data::object_list_query& query)
{
  return plan_object_listing(prepare_object_listing(query));
}

constexpr object_listing_plan plan_object_listing(const data::object_list_request& request)
{
  return plan_object_listing(prepare_object_listing(request));
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_LISTING_PLAN_H
