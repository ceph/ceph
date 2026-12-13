// Read the existing projected listing representation without owning unused strings
#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_LISTING_CODEC_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_LISTING_CODEC_H

#include "codec/zpp.h"
#include <datum/codec/checked_input.h>
#include "operation/metadata_source_producer.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

namespace rgw::salad::integration::listing_codec_detail {

namespace datum = ceph::salad::datum;
namespace op = operation;

struct listing_fields final
{
  data::byte_count accounted_size = 0;

  data::object_time mtime {};

  data::owner_identity owner;

  std::string etag;
  std::string storage_class;

  bool appendable = false;

  data::restore_status restore = data::restore_status::none;

  std::optional<data::object_time> restore_expiry;
};

// This is a listing observation, never a complete metadata record for publication:
struct listing_row final
{
  data::object_identity object;

  data::version_epoch epoch = 0;

  bool exists = false;

  data::version_visibility visibility = data::version_visibility::hidden;

  data::object_kind kind = data::object_kind::normal;

  listing_fields listing;
};

// Decode approved fields in place; discarded string spans stay inside the input call:
template <typename Archive>
class listing_input final
{
  datum::checked_record_input<Archive> input;

  template <auto Member>
  zpp::bits::errc field(datum::member_lens<Member>, auto& value)
  {
    using lens = datum::member_lens<Member>;
    using field_type = std::remove_cv_t<typename lens::value_type>;

    if constexpr (std::same_as<typename lens::source_type, data::object_listing_fields> and
                  std::same_as<field_type, std::string>) {
      if constexpr (Member == &data::object_listing_fields::content_type ||
                    Member == &data::object_listing_fields::user_data) {
        std::span<const std::uint8_t> discarded;
        return input(discarded);
      }
    }

    return datum::binary_field_codec<field_type>::apply(*this, value);
  }

  template <typename T>
  zpp::bits::errc decode_field(T& value)
  {
    if constexpr (datum::binary_record<T>) {
      return record_into(value);
    }

    return input(value);
  }

  template <datum::binary_record T>
  zpp::bits::errc record_into(T& value)
  {
    return [this, &value]<auto ...Member>(datum::binary_fields<Member...>) {
      zpp::bits::errc result {};

      (void)((!zpp::bits::failure(result = field(datum::member_lens<Member> {}, value.*Member))) and ...);

      return result;
    }(typename datum::binary_schema<T>::fields {});
  }

 public:
  explicit listing_input(Archive& input)
    : input(input)
  {}

 public:
  static constexpr auto kind() { return zpp::bits::kind::in; }

  template <datum::binary_record T>
  T record()
  {
    T value {};
    record_into(value).or_throw();

    return value;
  }

  zpp::bits::errc operator()(auto& ...values)
  {
    zpp::bits::errc result {};

    (void)((!zpp::bits::failure(result = decode_field(values))) and ...);

    return result;
  }

};

struct projected_wire final
{
  listing_row result;

  static auto serialize(auto& archive, projected_wire& value) -> zpp::bits::errc
  {
    // The original alternative contributes one flat listing, with no extra envelope:
    static_assert(std::same_as<decltype(datum::checked_members<1>(
      std::declval<const op::metadata_source_listing_projected&>())), zpp::bits::members<1>>);
    listing_input input {archive};
    auto row = input.template record<data::bucket_index_entry>();
    auto& listing = row.listing;
    value.result = {
      .object = std::move(row.object),
      .epoch = row.epoch,
      .exists = row.exists,
      .visibility = row.visibility,
      .kind = row.kind,
      .listing = {
        .accounted_size = listing.accounted_size,
        .mtime = listing.mtime,
        .owner = std::move(listing.owner),
        .etag = std::move(listing.etag),
        .storage_class = std::move(listing.storage_class),
        .appendable = listing.appendable,
        .restore = listing.restore,
        .restore_expiry = listing.restore_expiry
      }
    };

    return {};
  }

};

template <std::size_t MaximumBytes>
inline listing_row decode(const std::span<const std::uint8_t> bytes)
{
  if (MaximumBytes < bytes.size()) {
    throw std::length_error {"projected listing value exceeds its byte limit"};
  }

  static_assert(3 == std::variant_size_v<op::metadata_source_listing_state>);
  static_assert(std::same_as<std::variant_alternative_t<0, op::metadata_source_listing_state>,
    op::metadata_source_listing_projected>);
  static_assert(std::same_as<std::variant_alternative_t<1, op::metadata_source_listing_state>,
    op::metadata_source_listing_fallback>);
  static_assert(std::same_as<std::variant_alternative_t<2, op::metadata_source_listing_state>,
    op::metadata_source_listing_removed>);
  std::variant<projected_wire, op::metadata_source_listing_fallback,
    op::metadata_source_listing_removed> value;
  zpp::bits::in input(bytes, zpp::bits::alloc_limit<MaximumBytes> {});
  input(value).or_throw();

  if (input.position() != bytes.size()) {
    throw std::invalid_argument {"trailing listing bytes"};
  }
  if (auto *projected = std::get_if<projected_wire>(&value)) {
    return std::move(projected->result);
  }
  if (std::holds_alternative<op::metadata_source_listing_fallback>(value)) {
    throw std::system_error {std::make_error_code(std::errc::resource_unavailable_try_again),
      "FDB metadata projection contains an unprojectable listing row"};
  }

  throw std::runtime_error {"FDB metadata projection contains a removed listing row"};
}

static_assert(!std::convertible_to<listing_row, data::object_version_record>);
static_assert(!std::convertible_to<listing_row, data::bucket_index_entry>);
static_assert(!datum::serializable<listing_row>);

} // namespace rgw::salad::integration::listing_codec_detail

#endif // CEPH_RGW_SALAD_IMPLEMENTATION_LISTING_CODEC_H
