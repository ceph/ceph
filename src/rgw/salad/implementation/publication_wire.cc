#include "codec/publication.h"
#include "operation/publication.h"
#include "operation/erase_batch.h"
#include "publication_schema.h"
#include "typed_frame.h"

#include <algorithm>

namespace rgw::salad::publication {

namespace {

template <typename T>
inline constexpr std::size_t maximum_frame_bytes = std::same_as<T, operation::object_listing_page>
  ? maximum_listing_reply_bytes : 100'000;
inline constexpr auto header_bytes = wire_detail::header_bytes;

template <typename T>
constexpr std::uint8_t tag()
{
  if constexpr (std::same_as<T, descriptor>) { return 1; }
  if constexpr (std::same_as<T, receipt>) { return 2; }
  if constexpr (std::same_as<T, reply>) { return 3; }
  if constexpr (std::same_as<T, claim_reply>) { return 4; }
  if constexpr (std::same_as<T, wire_request>) { return 5; }
  if constexpr (std::same_as<T, listing_request>) { return 6; }
  if constexpr (std::same_as<T, operation::object_listing_page>) { return 7; }
  if constexpr (std::same_as<T, retired_catalog>) { return 8; }
  if constexpr (std::same_as<T, metadata_update>) { return 9; }
  if constexpr (std::same_as<T, erase_batch>) { return 10; }
  if constexpr (std::same_as<T, erase_reply>) { return 11; }
  if constexpr (std::same_as<T, erase_receipt>) { return 12; }
}

template <typename T>
void check_fields(const T& value)
{
  if constexpr (std::same_as<T, descriptor> || std::same_as<T, receipt> ||
      std::same_as<T, metadata_update> || std::same_as<T, erase_batch> ||
      std::same_as<T, erase_reply> || std::same_as<T, erase_receipt>) {
    index::require_success(has_valid_fields(value) ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, claim_reply>) {
    index::require_success(value.status <= 0 && payload::has_valid_fields(value.observed) &&
      (0 != value.status || payload::state::claimed == value.observed.phase) ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, reply>) {
    index::require_success(value.status <= 0 && (!value.fresh ||
      (0 == value.status && 0 == value.revision && !value.replayed)) ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, wire_request>) {
    index::require_success(1 == value.mutation.commands.size() ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, listing_request>) {
    index::require_success(has_valid_fields(value.catalog) ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, retired_catalog>) {
    index::require_success(has_valid_fields(value.catalog) ? 0 : -EINVAL);
  }
  if constexpr (std::same_as<T, operation::object_listing_page>) {
    index::require_success(value.rows.size() + value.common_prefixes.size() <= maximum_listing_results
      ? 0 : -EINVAL);
    index::require_success(value.next_marker.instance.empty() && !value.next_marker.epoch &&
      !value.next_marker.exact_instance &&
      (value.truncated == !value.next_marker.name.empty()) ? 0 : -EINVAL);
    index::require_success(std::ranges::all_of(value.rows, [](const auto& row) {
      return !row.name.empty() && row.instance.empty() &&
        data::version_visibility::current == row.visibility && data::object_kind::normal == row.kind;
    }) ? 0 : -EINVAL);
  }
}

} // anonymous namespace

bool is_retired_catalog(const std::string_view bytes) noexcept
{
  return wire_detail::body(bytes, {'S', 'C'}, tag<retired_catalog>(),
    maximum_frame_bytes<retired_catalog>).has_value();
}

template <wire_value T, typename Emit>
std::string frame(Emit&& emit)
{
  std::string bytes(header_bytes, '\0');
  zpp::bits::out output(bytes, zpp::bits::endian::little {});
  output.position() = header_bytes;
  emit(output).or_throw();
  index::require_success(wire_detail::seal(bytes, {'S', 'C'}, tag<T>(), maximum_frame_bytes<T>)
    ? 0 : -E2BIG);

  return bytes;
}

template <wire_value T>
std::string pack(const T& value)
{
  check_fields(value);
  return frame<T>([&](auto& output) { return output(value); });
}

std::string pack_request(const prepared& request, const std::uint64_t creation_version)
{
  return frame<wire_request>([&](auto& output) {
    return output(request.request(), creation_version);
  });
}

template <wire_value T>
T unpack(const std::string_view bytes)
{
  const auto body = wire_detail::body(bytes, {'S', 'C'}, tag<T>(), maximum_frame_bytes<T>);
  index::require_success(body ? 0 : -EIO);
  constexpr auto allocation_limit = std::same_as<T, operation::object_listing_page>
    ? maximum_listing_reply_bytes : index::maximum_value_bytes;
  zpp::bits::in archive(std::span {*body}, zpp::bits::alloc_limit<allocation_limit> {},
    zpp::bits::endian::little {});
  datum::checked_record_input input {archive};
  T result {};
  input(result).or_throw();
  index::require_success(input.position() == body->size() ? 0 : -EIO);
  check_fields(result);

  return result;
}

#define SALAD_PUBLICATION_WIRE(Type) \
  template std::string pack<Type>(const Type&); \
  template Type unpack<Type>(std::string_view);

SALAD_PUBLICATION_WIRE(descriptor)
SALAD_PUBLICATION_WIRE(receipt)
SALAD_PUBLICATION_WIRE(reply)
SALAD_PUBLICATION_WIRE(claim_reply)
SALAD_PUBLICATION_WIRE(wire_request)
SALAD_PUBLICATION_WIRE(listing_request)
SALAD_PUBLICATION_WIRE(operation::object_listing_page)
SALAD_PUBLICATION_WIRE(retired_catalog)
SALAD_PUBLICATION_WIRE(metadata_update)
SALAD_PUBLICATION_WIRE(erase_batch)
SALAD_PUBLICATION_WIRE(erase_reply)
SALAD_PUBLICATION_WIRE(erase_receipt)

#undef SALAD_PUBLICATION_WIRE

} // namespace rgw::salad::publication
