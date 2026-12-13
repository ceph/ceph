// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_SOURCE_PRODUCER_H
 #define RGW_SALAD_OPERATION_METADATA_SOURCE_PRODUCER_H

#include <datum/codec/zpp.h>

#include "operation/metadata_source_cut.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::uint16_t metadata_source_producer_schema_version = 1;
inline constexpr std::size_t maximum_metadata_source_event_changes = 1'000;
inline constexpr std::size_t maximum_metadata_source_exact_changes = 4;
inline constexpr std::size_t maximum_metadata_source_work_page_records = 128;
inline constexpr std::uint32_t maximum_metadata_source_repair_attempts = 64;

enum struct metadata_source_work_kind : std::uint8_t {
  write,
  remove,
  link,
  unlink,
  repair
};

struct metadata_source_version final {
  data::object_identity object;
  data::version_epoch epoch = 0;
  data::version_visibility visibility =
    data::version_visibility::noncurrent;
  data::object_kind kind = data::object_kind::normal;

  constexpr bool operator==(const metadata_source_version&) const = default;
};

// Comparisons and keys borrow the identity; durable version records remain owning values
struct metadata_source_version_view final
{
  const data::object_identity& object;

  data::version_epoch epoch;

  data::version_visibility visibility;

  data::object_kind kind;

public:
  constexpr explicit metadata_source_version_view(const auto& version) noexcept
    : object(version.object),
      epoch(version.epoch),
      visibility(version.visibility),
      kind(version.kind)
  {}

  metadata_source_version_view(const auto&&) = delete;

public:
  constexpr bool operator==(const metadata_source_version_view& other) const noexcept
  {
    return object == other.object && epoch == other.epoch &&
           visibility == other.visibility && kind == other.kind;
  }
};

struct metadata_source_listing_projected final {
  data::bucket_index_entry listing;

  constexpr bool operator==(
    const metadata_source_listing_projected&) const = default;
};

struct metadata_source_listing_fallback final {
  metadata_source_version version;
  metadata_projection_rejection reason =
    metadata_projection_rejection::invalid_object_state;

  constexpr bool operator==(
    const metadata_source_listing_fallback&) const = default;
};

struct metadata_source_listing_removed final {
  metadata_source_version version;

  constexpr bool operator==(
    const metadata_source_listing_removed&) const = default;
};

using metadata_source_listing_state =
  std::variant<metadata_source_listing_projected,
               metadata_source_listing_fallback,
               metadata_source_listing_removed>;

struct metadata_source_head_projected final {
  data::object_metadata_record metadata;

  constexpr bool operator==(
    const metadata_source_head_projected&) const = default;
};

struct metadata_source_head_fallback final {
  metadata_source_version version;
  metadata_projection_rejection reason =
    metadata_projection_rejection::invalid_object_state;

  constexpr bool operator==(
    const metadata_source_head_fallback&) const = default;
};

struct metadata_source_head_delete_marker final {
  metadata_source_version version;

  constexpr bool operator==(
    const metadata_source_head_delete_marker&) const = default;
};

using metadata_source_head_state =
  std::variant<metadata_source_head_projected,
               metadata_source_head_fallback,
               metadata_source_head_delete_marker>;

struct metadata_source_current_projected final {
  data::object_current_pointer current;
  metadata_source_head_state head;

  constexpr bool operator==(
    const metadata_source_current_projected&) const = default;
};

struct metadata_source_current_removed final {
  constexpr bool operator==(
    const metadata_source_current_removed&) const = default;
};

using metadata_source_current_state =
  std::variant<metadata_source_current_projected,
               metadata_source_current_removed>;

// One change contains every affected materialized view for one object name:
struct metadata_source_object_change final {
  data::object_name object;
  std::vector<metadata_source_listing_state> exact;
  std::optional<metadata_source_current_state> current;

  constexpr bool operator==(
    const metadata_source_object_change&) const = default;
};

struct metadata_source_event final {
  std::uint16_t schema_version = metadata_source_producer_schema_version;

  // This durable idempotency key must name only one logical operation:
  std::string token;
  std::vector<metadata_source_object_change> changes;

  constexpr bool operator==(const metadata_source_event&) const = default;
};

struct metadata_source_partition_state final {
  std::uint16_t schema_version = metadata_source_producer_schema_version;
  metadata_source_work_position work_high_water;
  metadata_source_event_position event_high_water;

  // The monotonic generation is also a replay fence. A nonempty reason means
  // that the current generation has not been absorbed by a new source epoch:
  std::uint64_t invalidation_generation = 0;
  std::string invalidation_reason;

  constexpr bool operator==(
    const metadata_source_partition_state&) const = default;
};

struct metadata_source_work_open final {
  constexpr bool operator==(const metadata_source_work_open&) const = default;
};

struct metadata_source_work_awaiting_join final {
  constexpr bool operator==(
    const metadata_source_work_awaiting_join&) const = default;
};

struct metadata_source_work_published final {
  metadata_source_event_position event;

  constexpr bool operator==(
    const metadata_source_work_published&) const = default;
};

struct metadata_source_work_no_op final {
  constexpr bool operator==(const metadata_source_work_no_op&) const = default;
};

struct metadata_source_work_invalidated final {
  std::uint64_t generation = 0;
  std::string reason;

  constexpr bool operator==(
    const metadata_source_work_invalidated&) const = default;
};

using metadata_source_work_state =
  std::variant<metadata_source_work_open,
               metadata_source_work_awaiting_join,
               metadata_source_work_published,
               metadata_source_work_no_op,
               metadata_source_work_invalidated>;

// This record is both frontier-blocking work and its replay receipt:
struct metadata_source_work final {
  std::uint16_t schema_version = metadata_source_producer_schema_version;
  metadata_source_work_position position;
  std::string token;
  data::object_identity object;
  std::string locator;
  metadata_source_work_kind kind = metadata_source_work_kind::write;
  metadata_source_work_state state;

  // This counts retry deferrals already persisted, not the final attempt:
  std::uint32_t attempts = 0;

  // A zero value is ready now; other values are Unix-epoch nanoseconds:
  std::uint64_t retry_after = 0;

  constexpr bool operator==(const metadata_source_work&) const = default;
};

struct metadata_source_work_transition final {
  metadata_source_partition_state partition;
  metadata_source_work work;
  bool replayed = false;
};

struct metadata_source_work_page final {
  metadata_source_partition_state partition;
  metadata_source_work_position after;
  metadata_source_work_position next;
  std::vector<metadata_source_work> work;
  bool truncated = false;
};

struct metadata_source_publication final {
  metadata_source_partition_state partition;
  metadata_source_work work;
  metadata_source_event event;
  bool replayed = false;
};

auto serialize(const metadata_source_version& value)
  -> decltype(datum::checked_members<4>(value));

auto serialize(const metadata_source_listing_projected& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_listing_fallback& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_listing_removed& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_head_projected& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_head_fallback& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_head_delete_marker& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_current_projected& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_current_removed& value)
  -> decltype(datum::checked_members<0>(value));

auto serialize(const metadata_source_object_change& value)
  -> decltype(datum::checked_members<3>(value));

auto serialize(const metadata_source_event& value)
  -> decltype(datum::checked_members<3>(value));

auto serialize(const metadata_source_partition_state& value)
  -> decltype(datum::checked_members<5>(value));

auto serialize(const metadata_source_work_open& value)
  -> decltype(datum::checked_members<0>(value));

auto serialize(const metadata_source_work_awaiting_join& value)
  -> decltype(datum::checked_members<0>(value));

auto serialize(const metadata_source_work_published& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_source_work_no_op& value)
  -> decltype(datum::checked_members<0>(value));

auto serialize(const metadata_source_work_invalidated& value)
  -> decltype(datum::checked_members<2>(value));

auto serialize(const metadata_source_work& value)
  -> decltype(datum::checked_members<9>(value));

auto serialize(const metadata_source_work_page& value)
  -> decltype(datum::checked_members<5>(value));

template <typename VersionT>
constexpr metadata_source_version metadata_source_version_for(VersionT&& version)
{
  return {
    .object = std::forward<VersionT>(version).object,
    .epoch = version.epoch,
    .visibility = version.visibility,
    .kind = version.kind
  };
}

constexpr data::object_name metadata_source_name_of(
  const data::object_identity& object)
{
  return {
    .bucket = object.bucket,
    .name = object.name,
    .ns = object.ns
  };
}

constexpr data::object_name metadata_source_name_of(
  const metadata_source_version& version)
{
  return metadata_source_name_of(version.object);
}

constexpr bool same_metadata_source_name(
  const data::object_name& name,
  const data::object_identity& object) noexcept
{
  return name.bucket == object.bucket && name.name == object.name &&
         name.ns == object.ns;
}

constexpr bool metadata_source_work_terminal(
  const metadata_source_work& work) noexcept
{
  return std::holds_alternative<metadata_source_work_published>(work.state) ||
         std::holds_alternative<metadata_source_work_no_op>(work.state) ||
         std::holds_alternative<metadata_source_work_invalidated>(work.state);
}

constexpr void validate_metadata_source_work_kind(
  const metadata_source_work_kind kind)
{
  switch (kind) {
  default:
    throw std::invalid_argument {
      "SALad metadata source work kind is invalid"
    };
  case metadata_source_work_kind::write:
  case metadata_source_work_kind::remove:
  case metadata_source_work_kind::link:
  case metadata_source_work_kind::unlink:
  case metadata_source_work_kind::repair:
    return;
  }
}

constexpr void validate_metadata_source_partition_state(
  const metadata_source_partition_state& state)
{
  if (metadata_source_producer_schema_version != state.schema_version) {
    throw std::runtime_error {
      "SALad metadata source partition has an unsupported schema"
    };
  }

  if ((0 == state.invalidation_generation &&
       !std::empty(state.invalidation_reason)) ||
      !valid_metadata_source_text(
        state.invalidation_reason,
        maximum_metadata_source_invalidation_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source partition invalidation is invalid"
    };
  }
}

constexpr void validate_metadata_source_object_name(
  const data::object_name& object)
{
  if (!valid_metadata_source_bucket(object.bucket) ||
      !valid_metadata_source_component(
        object.name, maximum_metadata_source_object_bytes) ||
      !object.ns.empty()) {
    throw std::invalid_argument {
      "SALad metadata source object name is invalid"
    };
  }
}

constexpr void validate_metadata_source_object_identity(
  const data::object_identity& object)
{
  if (!valid_metadata_source_bucket(object.bucket) ||
      !valid_metadata_source_component(object.name, maximum_metadata_source_object_bytes) ||
      !std::empty(object.ns) || !valid_metadata_source_text(
        object.instance, maximum_metadata_source_identity_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source object identity is invalid"
    };
  }
}

constexpr void validate_metadata_source_version(
  const auto& version)
{
  validate_metadata_source_object_identity(version.object);
  if ((data::version_visibility::current != version.visibility &&
       data::version_visibility::noncurrent != version.visibility) ||
      (data::object_kind::normal != version.kind &&
       data::object_kind::delete_marker != version.kind)) {
    throw std::invalid_argument {
      "SALad metadata source version is invalid"
    };
  }
}

constexpr metadata_source_version_view metadata_source_version_view_of(
  const metadata_source_listing_state& state)
{
  if (const auto *projected = std::get_if<metadata_source_listing_projected>(&state)) {
    return metadata_source_version_view {projected->listing};
  }
  if (const auto *fallback = std::get_if<metadata_source_listing_fallback>(&state)) {
    return metadata_source_version_view {fallback->version};
  }
  return metadata_source_version_view {std::get<metadata_source_listing_removed>(state).version};
}

constexpr metadata_source_version_view metadata_source_version_view_of(
  const metadata_source_head_state& state)
{
  if (const auto *projected = std::get_if<metadata_source_head_projected>(&state)) {
    return metadata_source_version_view {projected->metadata.version};
  }
  if (const auto *fallback = std::get_if<metadata_source_head_fallback>(&state)) {
    return metadata_source_version_view {fallback->version};
  }
  return metadata_source_version_view {std::get<metadata_source_head_delete_marker>(state).version};
}

metadata_source_version_view metadata_source_version_view_of(metadata_source_listing_state&&) = delete;
metadata_source_version_view metadata_source_version_view_of(const metadata_source_listing_state&&) = delete;
metadata_source_version_view metadata_source_version_view_of(metadata_source_head_state&&) = delete;
metadata_source_version_view metadata_source_version_view_of(const metadata_source_head_state&&) = delete;

constexpr metadata_source_version metadata_source_version_value_of(
  const metadata_source_listing_state& state)
{
  if (const auto *projected =
        std::get_if<metadata_source_listing_projected>(&state)) {
    return metadata_source_version_for(projected->listing);
  }

  if (const auto *fallback =
        std::get_if<metadata_source_listing_fallback>(&state)) {
    return fallback->version;
  }

  return std::get<metadata_source_listing_removed>(state).version;
}

constexpr metadata_source_version metadata_source_version_value_of(
  const metadata_source_head_state& state)
{
  if (const auto *projected =
        std::get_if<metadata_source_head_projected>(&state)) {
    return metadata_source_version_for(projected->metadata.version);
  }

  if (const auto *fallback =
        std::get_if<metadata_source_head_fallback>(&state)) {
    return fallback->version;
  }

  return std::get<metadata_source_head_delete_marker>(state).version;
}

constexpr void validate_metadata_source_listing_state(
  const metadata_source_listing_state& state)
{
  validate_metadata_source_version(metadata_source_version_view_of(state));

  if (const auto *projected =
        std::get_if<metadata_source_listing_projected>(&state)) {
    if (!canonical_bucket_index_projection(projected->listing)) {
      throw std::invalid_argument {
        "SALad metadata source listing is not canonical"
      };
    }

    return;
  }

  if (const auto *fallback =
        std::get_if<metadata_source_listing_fallback>(&state)) {
    if (metadata_projection_disposition::fallback !=
        metadata_projection_disposition_for(fallback->reason)) {
      throw std::invalid_argument {
        "SALad metadata source listing has an invalid fallback"
      };
    }

    return;
  }
}

constexpr void validate_metadata_source_head_state(
  const metadata_source_head_state& state)
{
  if (const auto *projected =
        std::get_if<metadata_source_head_projected>(&state)) {
    if (!canonical_object_metadata_projection(projected->metadata) ||
        data::version_visibility::current !=
          projected->metadata.version.visibility) {
      throw std::invalid_argument {
        "SALad metadata source HEAD is not canonical and current"
      };
    }

    return;
  }

  if (const auto *fallback =
        std::get_if<metadata_source_head_fallback>(&state)) {
    validate_metadata_source_version(fallback->version);
    if (data::version_visibility::current != fallback->version.visibility) {
      throw std::invalid_argument {
        "SALad metadata source HEAD does not name the current version"
      };
    }

    if (metadata_projection_disposition::fallback !=
        metadata_projection_disposition_for(fallback->reason)) {
      throw std::invalid_argument {
        "SALad metadata source HEAD has an invalid fallback"
      };
    }

    return;
  }

  const auto& marker =
    std::get<metadata_source_head_delete_marker>(state);
  validate_metadata_source_version(marker.version);
  if (data::version_visibility::current != marker.version.visibility ||
      data::object_kind::delete_marker != marker.version.kind) {
    throw std::invalid_argument {
      "SALad metadata source delete-marker HEAD is invalid"
    };
  }
}

constexpr bool metadata_source_current_version(
  const auto& version,
  const metadata_source_current_projected& current) noexcept
{
  return same_metadata_source_name(current.current.object, version.object) &&
         version.object.instance == current.current.current_instance &&
         version.epoch == current.current.epoch &&
         data::version_visibility::current == version.visibility &&
         version.kind == current.current.kind;
}

constexpr bool metadata_source_same_listing(
  const data::bucket_index_entry& listing,
  const data::object_version_record& version) noexcept
{
  return listing.object == version.object &&
         listing.epoch == version.epoch &&
         listing.exists == version.exists &&
         listing.visibility == version.visibility &&
         listing.kind == version.kind &&
         listing.listing == version.listing;
}

constexpr void validate_metadata_source_current_state(
  const metadata_source_current_state& state,
  const data::object_name& object,
  const std::span<const metadata_source_listing_state> exact)
{
  if (std::holds_alternative<metadata_source_current_removed>(state)) {
    if (std::ranges::any_of(exact, [](const auto& listing) {
          const auto version = metadata_source_version_view_of(listing);

          return data::version_visibility::current == version.visibility &&
                 !std::holds_alternative<metadata_source_listing_removed>(
                   listing);
        })) {
      throw std::invalid_argument {
        "SALad metadata source removal retains a current exact state"
      };
    }

    return;
  }

  const auto& current =
    std::get<metadata_source_current_projected>(state);
  validate_metadata_source_head_state(current.head);
  const auto selected = metadata_source_version_view_of(current.head);

  if (object != current.current.object ||
      !metadata_source_current_version(selected, current)) {
    throw std::invalid_argument {
      "SALad metadata source current views select different versions"
    };
  }

  const auto matches_selected = [&selected](const auto& listing) {
    return selected == metadata_source_version_view_of(listing) &&
           !std::holds_alternative<metadata_source_listing_removed>(listing);
  };

  const auto matching_exact = std::ranges::find_if(exact, matches_selected);
  if (std::ranges::end(exact) == matching_exact ||
      std::ranges::end(exact) !=
        std::ranges::find_if(std::next(matching_exact), std::ranges::end(exact),
                             matches_selected)) {
    throw std::invalid_argument {
      "SALad metadata source current version has no unique exact state"
    };
  }

  if (const auto *projected =
        std::get_if<metadata_source_head_projected>(&current.head)) {
    const auto *listing =
      std::get_if<metadata_source_listing_projected>(&*matching_exact);
    if (!listing || !metadata_source_same_listing(
          listing->listing, projected->metadata.version)) {
      throw std::invalid_argument {
        "SALad metadata source current HEAD disagrees with its exact state"
      };
    }

    return;
  }

  if (const auto *fallback =
        std::get_if<metadata_source_listing_fallback>(&*matching_exact)) {
    const auto *head =
      std::get_if<metadata_source_head_fallback>(&current.head);
    if (!head || fallback->reason != head->reason) {
      throw std::invalid_argument {
        "SALad metadata source current fallbacks disagree"
      };
    }
  }

  const auto fallback =
    std::holds_alternative<metadata_source_head_fallback>(current.head);
  const auto normal = data::object_kind::normal == selected.kind;
  const auto projected =
    std::holds_alternative<metadata_source_head_projected>(current.head);
  if (!fallback && normal != projected) {
    throw std::invalid_argument {
      "SALad metadata source current HEAD has the wrong representation"
    };
  }
}

constexpr void validate_metadata_source_object_change(
  const metadata_source_object_change& change)
{
  validate_metadata_source_object_name(change.object);

  if (change.exact.empty() ||
      maximum_metadata_source_exact_changes < change.exact.size()) {
    throw std::invalid_argument {
      "SALad metadata source has an invalid object change"
    };
  }

  for (const auto& [index, exact] : change.exact | std::views::enumerate) {
    validate_metadata_source_listing_state(exact);
    const auto version = metadata_source_version_view_of(exact);

    if (!same_metadata_source_name(change.object, version.object)) {
      throw std::invalid_argument {
        "SALad metadata source change names another object"
      };
    }

    for (const auto& previous : change.exact | std::views::take(index)) {
      const auto previous_version =
        metadata_source_version_view_of(previous);

      if (version.object != previous_version.object) {
        continue;
      }

      if (version.epoch == previous_version.epoch) {
        throw std::invalid_argument {
          "SALad metadata source change repeats an exact version"
        };
      }

      if (!std::holds_alternative<metadata_source_listing_removed>(exact) &&
          !std::holds_alternative<metadata_source_listing_removed>(
            previous)) {
        throw std::invalid_argument {
          "SALad metadata source change repeats a version identity"
        };
      }
    }
  }

  const auto changes_current = std::ranges::any_of(
    change.exact, [](const auto& exact) {
      return data::version_visibility::current ==
        metadata_source_version_view_of(exact).visibility;
    });
  const auto retained_current = std::ranges::count_if(
    change.exact, [](const auto& exact) {
      return data::version_visibility::current ==
               metadata_source_version_view_of(exact).visibility &&
             !std::holds_alternative<metadata_source_listing_removed>(exact);
    });

  if (1 < retained_current ||
      changes_current != change.current.has_value()) {
    throw std::invalid_argument {
      "SALad metadata source has an incomplete current change"
    };
  }

  if (change.current) {
    validate_metadata_source_current_state(
      *change.current, change.object, change.exact);
  }
}

constexpr void require_metadata_source_token(const std::string_view token)
{
  if (!valid_metadata_source_component(
        token, maximum_metadata_source_identity_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source token must contain 1-256 bytes"
    };
  }
}

constexpr void validate_metadata_source_event(
  const metadata_source_event& event)
{
  if (metadata_source_producer_schema_version != event.schema_version) {
    throw std::runtime_error {
      "SALad metadata source event has an unsupported schema"
    };
  }

  require_metadata_source_token(event.token);

  if (event.changes.empty() ||
      maximum_metadata_source_event_changes < event.changes.size()) {
    throw std::invalid_argument {
      "SALad metadata source event has an invalid change count"
    };
  }

  const auto check_repeated_objects = 1 < event.changes.size();
  const auto& source_bucket = event.changes.front().object.bucket;
  std::vector<std::reference_wrapper<const data::object_name>> changed_objects;
  if (check_repeated_objects) {
    changed_objects.reserve(event.changes.size());
  }

  for (const auto& change : event.changes) {
    validate_metadata_source_object_change(change);

    if (change.object.bucket != source_bucket) {
      throw std::invalid_argument {
        "SALad metadata source event spans multiple buckets"
      };
    }

    if (check_repeated_objects) {
      changed_objects.emplace_back(change.object);
    }
  }

  const auto object_key = [](const auto value) {
    const auto& object = value.get();
    return std::tie(object.bucket.tenant, object.bucket.name, object.bucket.instance,
                    object.name, object.ns);
  };

  std::ranges::sort(changed_objects, {}, object_key);
  if (std::ranges::adjacent_find(changed_objects, {}, object_key) !=
      std::ranges::end(changed_objects)) {
    throw std::invalid_argument {
      "SALad metadata source event repeats an object change"
    };
  }
}

constexpr void validate_metadata_source_work(
  const metadata_source_work& work)
{
  if (metadata_source_producer_schema_version != work.schema_version) {
    throw std::runtime_error {
      "SALad metadata source work has an unsupported schema"
    };
  }

  require_metadata_source_token(work.token);
  validate_metadata_source_object_identity(work.object);
  validate_metadata_source_work_kind(work.kind);

  if (0 == work.position.value ||
      !valid_metadata_source_text(
        work.locator, maximum_metadata_source_object_bytes) ||
      maximum_metadata_source_repair_attempts < work.attempts ||
      work.state.valueless_by_exception()) {
    throw std::invalid_argument {
      "SALad metadata source work is invalid"
    };
  }

  if (const auto *published =
        std::get_if<metadata_source_work_published>(&work.state)) {
    if (0 == published->event.value || 0 != work.retry_after) {
      throw std::invalid_argument {
        "SALad published work has an invalid terminal state"
      };
    }

    return;
  }

  if (const auto *invalidated =
        std::get_if<metadata_source_work_invalidated>(&work.state);
      invalidated &&
      (0 == invalidated->generation ||
       !valid_metadata_source_component(
         invalidated->reason, maximum_metadata_source_invalidation_bytes) ||
       0 != work.retry_after)) {
    throw std::invalid_argument {
      "SALad invalidated work has an invalid terminal state"
    };
  }

  if (std::holds_alternative<metadata_source_work_no_op>(work.state) &&
      0 != work.retry_after) {
    throw std::invalid_argument {
      "SALad completed work retains a retry time"
    };
  }
}

constexpr void validate_metadata_source_work_page(
  const metadata_source_work_page& page)
{
  validate_metadata_source_partition_state(page.partition);
  if (page.next < page.after ||
      page.partition.work_high_water < page.next ||
      maximum_metadata_source_work_page_records < page.work.size() ||
      (page.work.empty() && page.after != page.next) ||
      (page.work.empty() && page.truncated) ||
      (!page.work.empty() && page.next != page.work.back().position)) {
    throw std::invalid_argument {
      "SALad metadata source work page is invalid"
    };
  }

  auto previous = page.after;
  for (const auto& work : page.work) {
    validate_metadata_source_work(work);
    if (metadata_source_work_terminal(work) ||
        work.position <= previous ||
        page.partition.work_high_water < work.position) {
      throw std::invalid_argument {
        "SALad metadata source work page is not strictly ordered and open"
      };
    }

    previous = work.position;
  }
}

constexpr metadata_source_work_transition assign_metadata_source_work(
  metadata_source_partition_state partition,
  const std::optional<metadata_source_work>& existing,
  std::string token,
  data::object_identity object,
  std::string locator,
  const metadata_source_work_kind kind)
{
  validate_metadata_source_partition_state(partition);
  require_metadata_source_token(token);

  if (existing) {
    validate_metadata_source_work(*existing);
    if (existing->token != token || existing->object != object ||
        existing->locator != locator || existing->kind != kind ||
        partition.work_high_water < existing->position) {
      throw std::invalid_argument {
        "SALad metadata source work token identifies another operation"
      };
    }

    return {
      .partition = partition,
      .work = *existing,
      .replayed = true
    };
  }

  if (std::numeric_limits<std::uint64_t>::max() ==
      partition.work_high_water.value) {
    throw std::overflow_error {
      "SALad metadata source work position overflow"
    };
  }

  ++partition.work_high_water.value;
  metadata_source_work work {
    .position = partition.work_high_water,
    .token = std::move(token),
    .object = std::move(object),
    .locator = std::move(locator),
    .kind = kind
  };

  validate_metadata_source_work(work);

  return {
    .partition = partition,
    .work = std::move(work)
  };
}

constexpr metadata_source_work await_metadata_source_join(
  metadata_source_work work)
{
  validate_metadata_source_work(work);
  if (std::holds_alternative<metadata_source_work_awaiting_join>(
        work.state)) {
    return work;
  }

  if (!std::holds_alternative<metadata_source_work_open>(work.state)) {
    throw std::logic_error {
      "SALad terminal metadata source work cannot await a join"
    };
  }

  work.state = metadata_source_work_awaiting_join {};

  return work;
}

constexpr metadata_source_publication publish_metadata_source_event(
  metadata_source_partition_state partition,
  metadata_source_work work,
  metadata_source_event event,
  const std::optional<metadata_source_event>& committed = std::nullopt)
{
  validate_metadata_source_partition_state(partition);
  validate_metadata_source_work(work);
  validate_metadata_source_event(event);
  if (partition.work_high_water < work.position ||
      work.token != event.token ||
      std::ranges::none_of(event.changes, [&work](const auto& change) {
        return same_metadata_source_name(change.object, work.object);
      })) {
    throw std::invalid_argument {
      "SALad metadata source event does not match its work"
    };
  }

  if (const auto *published =
        std::get_if<metadata_source_work_published>(&work.state)) {
    if (!committed || *committed != event ||
        partition.event_high_water < published->event) {
      throw std::invalid_argument {
        "SALad metadata source replay does not match its committed event"
      };
    }

    return {
      .partition = partition,
      .work = std::move(work),
      .event = std::move(event),
      .replayed = true
    };
  }

  if (metadata_source_work_terminal(work) || committed) {
    throw std::logic_error {
      "SALad metadata source work cannot publish this event"
    };
  }

  if (std::numeric_limits<std::uint64_t>::max() ==
      partition.event_high_water.value) {
    throw std::overflow_error {
      "SALad metadata source event position overflow"
    };
  }

  ++partition.event_high_water.value;
  work.state = metadata_source_work_published {
    .event = partition.event_high_water
  };
  work.retry_after = 0;

  return {
    .partition = partition,
    .work = std::move(work),
    .event = std::move(event)
  };
}

constexpr metadata_source_work complete_metadata_source_work(
  metadata_source_work work)
{
  validate_metadata_source_work(work);
  if (std::holds_alternative<metadata_source_work_no_op>(work.state)) {
    return work;
  }

  if (!std::holds_alternative<metadata_source_work_open>(work.state)) {
    throw std::logic_error {
      "SALad metadata source work cannot complete without an event"
    };
  }

  work.state = metadata_source_work_no_op {};
  work.retry_after = 0;

  return work;
}

constexpr metadata_source_work_transition invalidate_metadata_source_work(
  metadata_source_partition_state partition,
  metadata_source_work work,
  std::string reason)
{
  validate_metadata_source_partition_state(partition);
  validate_metadata_source_work(work);
  if (partition.work_high_water < work.position) {
    throw std::invalid_argument {
      "SALad metadata source work is ahead of its partition"
    };
  }

  if (const auto *invalidated =
        std::get_if<metadata_source_work_invalidated>(&work.state)) {
    if (invalidated->reason != reason ||
        partition.invalidation_generation < invalidated->generation ||
        (partition.invalidation_generation == invalidated->generation &&
         partition.invalidation_reason != invalidated->reason)) {
      throw std::invalid_argument {
        "SALad metadata source invalidation receipt does not match"
      };
    }

    return {
      .partition = partition,
      .work = std::move(work),
      .replayed = true
    };
  }

  if (!valid_metadata_source_component(
        reason, maximum_metadata_source_invalidation_bytes)) {
    throw std::invalid_argument {
      "SALad metadata source invalidation reason is invalid"
    };
  }

  if (metadata_source_work_terminal(work)) {
    throw std::logic_error {
      "SALad metadata source work cannot be invalidated"
    };
  }

  if (std::numeric_limits<std::uint64_t>::max() ==
      partition.invalidation_generation) {
    throw std::overflow_error {
      "SALad metadata source invalidation generation overflow"
    };
  }

  ++partition.invalidation_generation;
  partition.invalidation_reason = reason;
  work.state = metadata_source_work_invalidated {
    .generation = partition.invalidation_generation,
    .reason = std::move(reason)
  };
  work.retry_after = 0;

  return {
    .partition = partition,
    .work = std::move(work)
  };
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_SOURCE_PRODUCER_H
