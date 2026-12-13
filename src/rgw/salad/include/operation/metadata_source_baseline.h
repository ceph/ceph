// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_source_producer.h"

#include <expected>
#include <optional>
#include <ranges>
#include <utility>

namespace rgw::salad::operation {

// This is the stable input obtained from one authoritative index row. The
// native reader uses asserted_head_version only when the selected current view
// needs a HEAD join:
struct metadata_source_baseline_record final {
  data::bucket_index_entry listing;
  data::version_clock asserted_head_version;
};

// A disengaged value is an intentionally omitted row; an error is evidence
// which must invalidate the capture:
using metadata_source_baseline_result =
  std::expected<std::optional<metadata_source_object_change>,
                metadata_projection_rejection>;

constexpr bool metadata_source_baseline_needs_head(
  const data::bucket_index_entry& listing) noexcept
{
  return data::version_visibility::current == listing.visibility &&
         data::object_kind::normal == listing.kind &&
         metadata_projection_disposition::projected ==
           metadata_projection_disposition_for(listing);
}

namespace metadata_source_baseline_detail {

constexpr auto listing_state_for(data::bucket_index_entry listing)
  -> std::expected<std::optional<metadata_source_listing_state>,
                   metadata_projection_rejection>
{
  const auto version = metadata_source_version_for(listing);
  auto projected = project_bucket_index_entry(std::move(listing));

  if (projected) {
    return metadata_source_listing_projected {
      .listing = std::move(*projected)
    };
  }

  const auto rejected = projected.error();

  switch (metadata_projection_disposition_for(rejected)) {
  default:
  case metadata_projection_disposition::projected:
    std::unreachable();
  case metadata_projection_disposition::omitted:
    return std::nullopt;
  case metadata_projection_disposition::fallback:
    return metadata_source_listing_fallback {
      .version = version,
      .reason = rejected
    };
  case metadata_projection_disposition::invalid:
    return std::unexpected {rejected};
  }
}

constexpr bool asserted_pool_is_in(
  const metadata_source_epoch& source,
  const data::version_clock asserted) noexcept
{
  return 0 != asserted.epoch &&
         std::ranges::contains(
           source.data_pools, asserted.pool, &metadata_source_pool::id);
}

constexpr auto projected_head_for(
  const metadata_source_epoch& source,
  const data::bucket_index_entry& listing,
  const data::version_clock asserted_head_version,
  std::optional<data::object_metadata_record> head)
  -> std::expected<metadata_source_head_state,
                   metadata_projection_rejection>
{
  if (!head ||
      !asserted_pool_is_in(source, asserted_head_version) ||
      asserted_head_version != head->storage.storage_version ||
      listing.object != head->version.object ||
      listing.object != head->storage.object ||
      data::object_kind::normal != head->version.kind ||
      !head->version.exists) {
    return std::unexpected {
      metadata_projection_rejection::invalid_storage_witness
    };
  }

  head->version = object_version_record_for(listing);
  auto projected = project_object_metadata(std::move(*head));

  if (projected) {
    return metadata_source_head_projected {
      .metadata = std::move(*projected)
    };
  }

  const auto rejected = projected.error();

  if (metadata_projection_disposition::fallback ==
      metadata_projection_disposition_for(rejected)) {
    return metadata_source_head_fallback {
      .version = metadata_source_version_for(listing),
      .reason = rejected
    };
  }

  return std::unexpected {rejected};
}

} // namespace metadata_source_baseline_detail

[[nodiscard]] constexpr auto project_metadata_source_baseline(
  const metadata_source_epoch& source,
  metadata_source_baseline_record record,
  std::optional<data::object_metadata_record> head = std::nullopt)
  -> metadata_source_baseline_result
{
  if (source.bucket != record.listing.object.bucket) {
    return std::unexpected {
      metadata_projection_rejection::invalid_storage_witness
    };
  }

  const auto version = metadata_source_version_for(record.listing);
  auto exact = metadata_source_baseline_detail::listing_state_for(
    std::move(record.listing));

  if (!exact) {
    return std::unexpected {exact.error()};
  }

  if (!*exact) {
    return std::nullopt;
  }

  auto change = metadata_source_object_change {
    .object = metadata_source_name_of(version),
    .exact = {std::move(**exact)}
  };

  if (data::version_visibility::current != version.visibility) {
    validate_metadata_source_object_change(change);

    return change;
  }

  metadata_source_current_projected current {
    .current = {
      .object = change.object,
      .current_instance = version.object.instance,
      .kind = version.kind,
      .epoch = version.epoch
    }
  };

  switch (version.kind) {
  default:
    std::unreachable();
  case data::object_kind::delete_marker:
    current.head = metadata_source_head_delete_marker {
      .version = version
    };
    break;
  case data::object_kind::normal:
    if (const auto *fallback =
          std::get_if<metadata_source_listing_fallback>(
            &change.exact.front())) {
      current.head = metadata_source_head_fallback {
        .version = version,
        .reason = fallback->reason
      };
      break;
    }

    const auto& listing =
      std::get<metadata_source_listing_projected>(
        change.exact.front()).listing;
    auto projected = metadata_source_baseline_detail::projected_head_for(
      source, listing, record.asserted_head_version, std::move(head));

    if (!projected) {
      return std::unexpected {projected.error()};
    }

    current.head = std::move(*projected);
    break;
  }

  change.current = std::move(current);
  validate_metadata_source_object_change(change);

  return change;
}

} // namespace rgw::salad::operation
