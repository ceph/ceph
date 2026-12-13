// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_RGW_METADATA_OUTBOX_H
 #define RGW_SALAD_INTEGRATION_RGW_METADATA_OUTBOX_H

#include "operation/metadata_mutation.h"
#include "operation/metadata_source_producer.h"
#include "plumbing/rgw_bridge.h"
#include "codec/zpp.h"

#include "cls/rgw/cls_rgw_client.h"
#include "include/buffer.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace rgw_metadata_outbox_detail {

// zpp_bits writes directly into this malloc-backed buffer, whose allocation
// can then become a buffer::list segment without copying the payload:
class claimable_binary_buffer final {
  char *bytes = nullptr;
  std::size_t byte_count = 0;
  std::size_t allocation_capacity = 0;

 public:
  using value_type = char;

  claimable_binary_buffer() = default;
  claimable_binary_buffer(const claimable_binary_buffer&) = delete;
  claimable_binary_buffer& operator=(const claimable_binary_buffer&) = delete;

  ~claimable_binary_buffer()
  {
    std::free(bytes);
  }

  [[nodiscard]] char *data() noexcept
  {
    return bytes;
  }

  [[nodiscard]] const char *data() const noexcept
  {
    return bytes;
  }

  [[nodiscard]] std::size_t size() const noexcept
  {
    return byte_count;
  }

  [[nodiscard]] bool empty() const noexcept
  {
    return 0 == byte_count;
  }

  [[nodiscard]] char *begin() noexcept
  {
    return bytes;
  }

  [[nodiscard]] const char *begin() const noexcept
  {
    return bytes;
  }

  [[nodiscard]] char *end() noexcept
  {
    return byte_count ? bytes + byte_count : bytes;
  }

  [[nodiscard]] const char *end() const noexcept
  {
    return byte_count ? bytes + byte_count : bytes;
  }

  [[nodiscard]] char& operator[](const std::size_t offset) noexcept
  {
    return bytes[offset];
  }

  void clear() noexcept
  {
    byte_count = 0;
  }

  void resize(const std::size_t size)
  {
    if (size <= allocation_capacity) {
      byte_count = size;

      return;
    }

    constexpr auto minimum_capacity = std::size_t {256};
    const auto maximum = std::numeric_limits<std::size_t>::max();
    const auto grown = allocation_capacity <= maximum / 2
      ? 2 * allocation_capacity
      : maximum;
    const auto capacity = std::max({size, minimum_capacity, grown});

    auto *resized = static_cast<char *>(std::realloc(bytes, capacity));

    if (nullptr == resized) {
      throw std::bad_alloc {};
    }

    bytes = resized;
    allocation_capacity = capacity;
    byte_count = size;
  }

  char *release() noexcept
  {
    byte_count = 0;
    allocation_capacity = 0;

    return std::exchange(bytes, nullptr);
  }
};

} // namespace rgw_metadata_outbox_detail

static_assert(rgw_cls_salad_source_identity::schema ==
              operation::metadata_source_producer_schema_version);
static_assert(rgw_cls_salad_source_identity::maximum_token_bytes ==
              operation::maximum_metadata_source_identity_bytes);
static_assert(rgw_cls_salad_source_identity::maximum_identity_bytes ==
              operation::maximum_metadata_source_identity_bytes);
static_assert(rgw_cls_salad_source_identity::maximum_object_bytes ==
              operation::maximum_metadata_source_object_bytes);
static_assert(rgw_cls_salad_source_identity::maximum_locator_bytes ==
              operation::maximum_metadata_source_object_bytes);
static_assert(rgw_cls_salad_outbox_entry::maximum_exact_changes ==
              operation::maximum_metadata_source_exact_changes);
static_assert(rgw_cls_salad_outbox_entry::maximum_mutation_bytes <=
              std::numeric_limits<unsigned>::max());
static_assert(rgw_cls_salad_source_work::maximum_page_records ==
              operation::maximum_metadata_source_work_page_records);
static_assert(rgw_cls_salad_source_work::maximum_repair_attempts ==
              operation::maximum_metadata_source_repair_attempts);
static_assert(rgw_cls_salad_source_work::maximum_invalidation_bytes ==
              operation::maximum_metadata_source_invalidation_bytes);

inline std::string rgw_metadata_event_marker_for(
  const operation::metadata_source_event_position position)
{
  std::array<char, 16> digits;
  const auto [end, error] = std::to_chars(
    digits.data(), digits.data() + std::size(digits), position.value, 16);

  if (std::errc {} != error) {
    throw std::logic_error {
      "SALad metadata source event position cannot be encoded"
    };
  }

  const auto written = static_cast<std::size_t>(end - digits.data());
  std::string marker(std::size(digits) - written, '0');
  marker.append(digits.data(), written);

  return marker;
}

inline std::optional<operation::metadata_source_event_position>
rgw_metadata_event_position_from(const std::string_view marker) noexcept
{
  if (16 != std::size(marker) ||
      !std::ranges::all_of(marker, [](const char digit) {
        return ('0' <= digit && digit <= '9') ||
               ('a' <= digit && digit <= 'f');
      })) {
    return std::nullopt;
  }

  std::uint64_t value = 0;
  const auto [end, error] = std::from_chars(
    marker.data(), marker.data() + std::size(marker), value, 16);

  if (std::errc {} != error || marker.data() + std::size(marker) != end) {
    return std::nullopt;
  }

  return operation::metadata_source_event_position {.value = value};
}

inline buffer::list rgw_metadata_mutations_buffer(
  const std::span<const operation::metadata_mutation> mutations)
{
  rgw_metadata_outbox_detail::claimable_binary_buffer bytes;
  datum::to_bytes(mutations, bytes);

  if (rgw_cls_salad_outbox_entry::maximum_mutation_bytes < std::size(bytes)) {
    throw std::invalid_argument {
      "SALad RGW metadata outbox payload exceeds the byte limit"
    };
  }

  buffer::list buffer;

  if (!std::empty(bytes)) {
    const auto size = static_cast<unsigned>(std::size(bytes));
    auto claimed = buffer::claim_malloc(size, std::data(bytes));

    std::ignore = bytes.release();

    buffer.push_back(std::move(claimed));
  }

  return buffer;
}

inline std::vector<operation::metadata_mutation>
rgw_metadata_mutations_from(const buffer::list& buffer)
try
{
  if (rgw_cls_salad_outbox_entry::maximum_mutation_bytes < buffer.length()) {
    throw std::length_error {"SALad RGW metadata outbox payload exceeds the byte limit"};
  }

  // A shallow buffer::list copy preserves the caller's segmentation. c_str()
  // only copies payload when the encoded input really must be consolidated:
  auto contiguous = buffer;
  const auto *data = reinterpret_cast<const std::uint8_t *>(
    contiguous.c_str());
  const auto bytes = datum::binary_view {data, contiguous.length()};
  // Container allocations include decoded record overhead. Every attribute
  // encodes length prefixes, while the mutation count has a separate domain limit.
  constexpr auto allocation_limit = std::max(
    operation::maximum_metadata_page_records * sizeof(operation::metadata_mutation),
    rgw_cls_salad_outbox_entry::maximum_mutation_bytes /
      sizeof(std::uint32_t) * sizeof(data::object_attr));
  auto mutations = datum::decode_bounded<
    std::vector<operation::metadata_mutation>, allocation_limit>(
      bytes, rgw_cls_salad_outbox_entry::maximum_mutation_bytes);

  operation::validate_metadata_mutations(mutations);

  return mutations;
} catch (const std::system_error& error) {
  // A malformed in-memory payload must not become a retryable backend failure.
  throw std::runtime_error {error.what()};
}

inline rgw_cls_salad_outbox_entry rgw_metadata_outbox_entry_for(
  rgw_cls_salad_source_identity source,
  const std::span<const operation::metadata_mutation> mutations)
{
  operation::require_metadata_token(source.token);

  return {
    .source = std::move(source),
    .mutations = rgw_metadata_mutations_buffer(mutations)
  };
}

inline data::object_name rgw_metadata_outbox_object_name(
  const rgw_cls_salad_outbox_entry& event)
{
  return {
    .bucket = {
      .tenant = event.source.tenant,
      .name = event.source.bucket_name,
      .instance = event.source.bucket_instance
    },
    .name = event.source.object_name,
    .ns = event.source.object_namespace
  };
}

inline std::vector<operation::metadata_mutation>
rgw_metadata_payload_mutations_for(
  const rgw_cls_salad_outbox_entry& event)
{
  auto mutations = event.apply_mutations
    ? rgw_metadata_mutations_from(event.mutations)
    : std::vector<operation::metadata_mutation> {};

  const auto object = rgw_metadata_outbox_object_name(event);

  if (event.apply_mutations && event.resolve_exact_epoch) {
    auto resolved = false;
    for (auto& mutation : mutations) {
      auto *upsert = std::get_if<operation::metadata_exact_upsert>(&mutation);

      if (!upsert ||
          !key::same_object_name(upsert->metadata.version.object, object)) {
        continue;
      }

      if (resolved) {
        throw std::runtime_error {
          "SALad RGW metadata outbox has ambiguous exact epoch resolution"
        };
      }

      upsert->metadata.version.epoch = event.exact_epoch;
      resolved = true;
    }

    if (!resolved || 0 == event.exact_epoch) {
      throw std::runtime_error {
        "SALad RGW metadata outbox cannot resolve its exact epoch"
      };
    }
  }

  return mutations;
}

inline operation::metadata_source_listing_state
rgw_metadata_source_listing_for(
  const data::bucket_identity& bucket,
  const rgw_cls_salad_source_exact_change& exact)
{
  auto listing = data::bucket_index_entry {
    .object = plumbing::rgw_bridge::object_identity_for(
      bucket, rgw_obj_key {exact.key}),
    .epoch = exact.versioned_epoch,
    .exists = exact.exists,
    .visibility = plumbing::rgw_bridge::visibility_for(exact.flags),
    .kind = plumbing::rgw_bridge::object_kind_for(exact.flags),
    .listing = plumbing::rgw_bridge::listing_fields_for(exact.meta)
  };

  if (rgw_cls_salad_source_exact_action::remove == exact.action) {
    return operation::metadata_source_listing_removed {
      .version = operation::metadata_source_version_for(std::move(listing))
    };
  }

  auto projected = operation::project_bucket_index_entry(std::move(listing));

  if (projected) {
    return operation::metadata_source_listing_projected {
      .listing = std::move(*projected)
    };
  }

  if (operation::metadata_projection_disposition::fallback ==
      operation::metadata_projection_disposition_for(projected.error())) {
    return operation::metadata_source_listing_fallback {
      .version = {
        .object = plumbing::rgw_bridge::object_identity_for(bucket, rgw_obj_key {exact.key}),
        .epoch = exact.versioned_epoch,
        .visibility = plumbing::rgw_bridge::visibility_for(exact.flags),
        .kind = plumbing::rgw_bridge::object_kind_for(exact.flags)
      },
      .reason = projected.error()
    };
  }

  throw std::runtime_error {
    "SALad RGW source event contains an inadmissible exact state"
  };
}

inline operation::metadata_source_event rgw_metadata_source_event_for(
  const rgw_cls_salad_outbox_entry& event)
{
  const auto object = rgw_metadata_outbox_object_name(event);
  const data::bucket_identity bucket {
    .tenant = event.source.tenant,
    .name = event.source.bucket_name,
    .instance = event.source.bucket_instance
  };
  operation::metadata_source_event result {
    .token = event.source.token,
    .changes = {
      {
        .object = object
      }
    }
  };

  auto& change = result.changes.front();
  change.exact.reserve(std::size(event.exact_changes));

  for (const auto& exact : event.exact_changes) {
    change.exact.push_back(rgw_metadata_source_listing_for(bucket, exact));
  }

  switch (event.current_action) {
  default:
    throw std::runtime_error {
      "SALad RGW metadata outbox has an invalid current action"
    };
  case rgw_cls_salad_current_action::unchanged:
    operation::validate_metadata_source_event(result);
    return result;
  case rgw_cls_salad_current_action::clear:
    change.current = operation::metadata_source_current_removed {};
    operation::validate_metadata_source_event(result);
    return result;
  case rgw_cls_salad_current_action::set:
    break;
  }

  const data::object_current_pointer current_pointer {
    .object = object,
    .current_instance = event.current_instance,
    .kind = event.current_delete_marker
      ? data::object_kind::delete_marker
      : data::object_kind::normal,
    .epoch = event.current_epoch
  };
  const auto selected = std::ranges::find_if(
    change.exact, [&current_pointer](const auto& exact) {
      const auto version =
        operation::metadata_source_version_view_of(exact);

      return current_pointer.current_instance == version.object.instance &&
             current_pointer.epoch == version.epoch &&
             current_pointer.kind == version.kind &&
             data::version_visibility::current == version.visibility &&
             !std::holds_alternative<
               operation::metadata_source_listing_removed>(exact);
    });

  if (std::ranges::end(change.exact) == selected) {
    throw std::runtime_error {
      "SALad RGW source event does not contain its current exact state"
    };
  }

  const auto version = operation::metadata_source_version_view_of(*selected);
  operation::metadata_source_current_projected current {
    .current = current_pointer
  };

  if (data::object_kind::delete_marker == version.kind) {
    current.head = operation::metadata_source_head_delete_marker {
      .version = operation::metadata_source_version_value_of(*selected)
    };
    change.current = std::move(current);
    operation::validate_metadata_source_event(result);
    return result;
  }

  if (const auto *fallback =
        std::get_if<operation::metadata_source_listing_fallback>(
          &*selected)) {
    current.head = operation::metadata_source_head_fallback {
      .version = operation::metadata_source_version_value_of(*selected),
      .reason = fallback->reason
    };
    change.current = std::move(current);
    operation::validate_metadata_source_event(result);
    return result;
  }

  auto mutations = rgw_metadata_payload_mutations_for(event);
  const auto metadata = std::ranges::find_if(
    mutations, [&version](const auto& mutation) {
      const auto *upsert =
        std::get_if<operation::metadata_exact_upsert>(&mutation);

      return upsert && upsert->metadata.version.object == version.object;
    });

  if (std::ranges::end(mutations) == metadata) {
    throw std::runtime_error {
      "SALad RGW source event has no joined current HEAD"
    };
  }

  auto joined = std::move(
    std::get<operation::metadata_exact_upsert>(*metadata).metadata);
  const auto authoritative = std::ranges::find_if(
    event.exact_changes, [&version](const auto& exact) {
      return exact.key.instance == version.object.instance &&
             exact.versioned_epoch == version.epoch;
    });

  if (std::ranges::end(event.exact_changes) == authoritative ||
      authoritative->head_version.pool !=
        joined.storage.storage_version.pool ||
      authoritative->head_version.epoch !=
        joined.storage.storage_version.epoch) {
    throw std::runtime_error {
      "SALad RGW source event has an invalid HEAD witness"
    };
  }

  const auto& listing =
    std::get<operation::metadata_source_listing_projected>(*selected).listing;
  joined.version = operation::object_version_record_for(listing);

  joined.storage.object = listing.object;
  auto projected = operation::project_object_metadata(std::move(joined));

  if (!projected) {
    if (operation::metadata_projection_disposition::fallback !=
        operation::metadata_projection_disposition_for(projected.error())) {
      throw std::runtime_error {
        "SALad RGW source event has an invalid current HEAD"
      };
    }

    current.head = operation::metadata_source_head_fallback {
      .version = operation::metadata_source_version_value_of(*selected),
      .reason = projected.error()
    };
  }

  if (projected) {
    current.head = operation::metadata_source_head_projected {
      .metadata = std::move(*projected)
    };
  }

  change.current = std::move(current);
  operation::validate_metadata_source_event(result);

  return result;
}

inline rgw_cls_salad_outbox_entry rgw_metadata_source_repair_event_for(
  rgw_cls_salad_outbox_entry staged,
  std::optional<data::object_metadata_record> current_head = std::nullopt)
{
  if (staged.defer_until_link) {
    throw std::logic_error {
      "SALad RGW source work is still awaiting its version link"
    };
  }

  staged.resolve_exact_epoch = false;
  staged.exact_epoch = 0;

  if (current_head) {
    auto mutations = rgw_metadata_mutations_from(staged.mutations);
    std::erase_if(mutations, [&current_head](const auto& mutation) {
      const auto *upsert =
        std::get_if<operation::metadata_exact_upsert>(&mutation);

      return upsert &&
             upsert->metadata.version.object == current_head->version.object;
    });
    mutations.push_back(operation::metadata_exact_upsert {
      .metadata = std::move(*current_head)
    });
    staged.mutations = rgw_metadata_mutations_buffer(mutations);
  }

  return staged;
}

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_RGW_METADATA_OUTBOX_H
