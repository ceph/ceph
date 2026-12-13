// Native RGW fields using the existing FDB metadata wire schema and library codec.
#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_CODEC_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_CODEC_H

#include "object_metadata_value.h"
#include "codec/zpp.h"
#include "operation/metadata_source_producer.h"

#include <concepts>
#include <cstdint>
#include <span>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

namespace ceph::salad::domain::rgw {

namespace metadata_codec_detail {

// This reference exists only during coding; the containing metadata owns the map.
template <typename AttributesT>
struct attribute_fields final
{
  AttributesT& value;

  static auto serialize(auto& archive, auto& self) -> zpp::bits::errc
  {
    constexpr bool output =
      std::remove_cvref_t<decltype(archive)>::kind() == zpp::bits::kind::out;
    static_assert(std::same_as<zpp::bits::default_size_type, std::uint32_t>);
    std::uint32_t count = 0;
    if constexpr (output) {
      if (!std::in_range<std::uint32_t>(self.value.size())) {
        return std::errc::message_size;
      }
      count = static_cast<std::uint32_t>(self.value.size());
    }
    if (const auto error = archive(count); zpp::bits::failure(error)) {
      return error;
    }

    if constexpr (output) {
      for (const auto& [name, value] : self.value) {
        const std::uint32_t size = value.length();
        if (const auto error = archive(name, size); zpp::bits::failure(error)) {
          return error;
        }
        for (const auto& fragment : value.buffers()) {
          const auto bytes = std::span{
            reinterpret_cast<const std::uint8_t*>(fragment.c_str()), fragment.length()};
          if (const auto error = archive(zpp::bits::unsized(bytes)); zpp::bits::failure(error)) {
            return error;
          }
        }
      }
    } else {
      self.value.clear();
      for (std::uint32_t index = 0; index < count; ++index) {
        std::string name;
        std::span<const std::uint8_t> bytes;
        if (const auto error = archive(name, bytes); zpp::bits::failure(error)) {
          return error;
        }
        ceph::buffer::list owned;
        if (!bytes.empty()) {
          // The codec checks the stored span's bounds. Copy once into final owning storage.
          owned.append(ceph::buffer::ptr{
            reinterpret_cast<const char*>(bytes.data()), static_cast<unsigned>(bytes.size())});
        }
        self.value.insert_or_assign(std::move(name), std::move(owned));
      }
    }

    return {};
  }
};

} // namespace metadata_codec_detail

auto serialize(const object_metadata& value)
  -> decltype(datum::checked_members<4>(value));

template <typename ArchiveT, typename ValueT>
requires std::same_as<std::remove_cvref_t<ValueT>, object_metadata>
auto serialize(ArchiveT& archive, ValueT& value)
{
  return archive(value.version, value.storage,
    metadata_codec_detail::attribute_fields{value.attrs}, value.multipart_parts_count);
}

// A projected HEAD's one-member envelope adds no wire bytes; retain the stored variant order.
using object_head = std::variant<object_metadata,
  native::salad::operation::metadata_source_head_fallback,
  native::salad::operation::metadata_source_head_delete_marker>;

} // namespace ceph::salad::domain::rgw

#endif
