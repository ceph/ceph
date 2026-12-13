// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <chrono>
#include <cstdint>
#include <iterator>
#include <optional>
#include <string_view>

namespace rgw::salad::operation {

enum struct object_condition_outcome : std::uint8_t {
  satisfied,
  not_modified,
  precondition_failed
};

// This non-owning request view is consumed synchronously during condition
// evaluation; the caller retains every referenced HTTP field:
struct object_conditions_view final {
  std::optional<std::string_view> if_match;
  std::optional<std::string_view> if_none_match;
  std::optional<std::chrono::sys_time<std::chrono::nanoseconds>> if_modified_since;
  std::optional<std::chrono::sys_time<std::chrono::nanoseconds>> if_unmodified_since;
};

struct object_representation_view final {
  std::chrono::sys_time<std::chrono::nanoseconds> last_modified;
  std::optional<std::string_view> etag;
};

namespace object_access_detail {

constexpr std::string_view unquote_entity_tag(std::string_view tag) noexcept
{
  while (tag.ends_with(' ')) {
    tag.remove_suffix(1);
  }

  if (2 <= std::size(tag) && tag.starts_with('"') && tag.ends_with('"')) {
    tag.remove_prefix(1);
    tag.remove_suffix(1);
  }

  return tag;
}

constexpr bool matches_entity_tag(
  const std::string_view condition,
  const std::optional<std::string_view> etag) noexcept
{
  return "*" == condition ||
         (etag && unquote_entity_tag(condition) == *etag);
}

constexpr auto comparable_object_time(
  const std::chrono::sys_time<std::chrono::nanoseconds> time) noexcept
{
  // Ordinary HTTP dates carry only whole seconds:
  return std::chrono::floor<std::chrono::seconds>(time);
}

} // namespace object_access_detail

// HTTP entity-tag conditions take precedence over their corresponding time
// conditions, matching RGW's native read contract:
[[nodiscard]] constexpr object_condition_outcome evaluate_object_conditions(
  const object_conditions_view& conditions,
  const object_representation_view representation) noexcept
{
  const auto last_modified = object_access_detail::comparable_object_time(
    representation.last_modified);

  if (!conditions.if_none_match && conditions.if_modified_since &&
      last_modified <= object_access_detail::comparable_object_time(
        *conditions.if_modified_since)) {
    return object_condition_outcome::not_modified;
  }

  if (!conditions.if_match && conditions.if_unmodified_since &&
      object_access_detail::comparable_object_time(
        *conditions.if_unmodified_since) <
        last_modified) {
    return object_condition_outcome::precondition_failed;
  }

  if (conditions.if_match &&
      !object_access_detail::matches_entity_tag(
        *conditions.if_match, representation.etag)) {
    return object_condition_outcome::precondition_failed;
  }

  if (conditions.if_none_match &&
      object_access_detail::matches_entity_tag(
        *conditions.if_none_match, representation.etag)) {
    return object_condition_outcome::not_modified;
  }

  return object_condition_outcome::satisfied;
}

} // namespace rgw::salad::operation
