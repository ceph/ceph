#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_TYPED_FRAME_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_TYPED_FRAME_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

namespace rgw::salad::wire_detail {

inline constexpr std::size_t header_bytes = 8;

inline bool seal(std::string& bytes, const std::array<char, 2> magic,
  const std::uint8_t type, const std::size_t maximum_bytes) noexcept
{
  if (bytes.size() < header_bytes || maximum_bytes < bytes.size() ||
      std::numeric_limits<std::uint32_t>::max() < bytes.size() - header_bytes) {
    return false;
  }
  bytes[0] = magic[0];
  bytes[1] = magic[1];
  bytes[2] = 1;
  bytes[3] = static_cast<char>(type);

  const auto size = static_cast<std::uint32_t>(bytes.size() - header_bytes);
  for (auto i = 0u; i < 4; ++i) {
    bytes[4 + i] = static_cast<char>(size >> (8 * i));
  }

  return true;
}

inline std::optional<std::string_view> body(const std::string_view bytes,
  const std::array<char, 2> magic, const std::uint8_t type,
  const std::size_t maximum_bytes) noexcept
{
  if (bytes.size() < header_bytes || maximum_bytes < bytes.size() ||
      magic[0] != bytes[0] || magic[1] != bytes[1] || 1 != bytes[2] ||
      type != static_cast<std::uint8_t>(bytes[3])) {
    return std::nullopt;
  }
  std::uint32_t size = 0;
  for (auto i = 0u; i < 4; ++i) {
    size |= static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[4 + i])) << (8 * i);
  }
  if (size != bytes.size() - header_bytes) {
    return std::nullopt;
  }

  return bytes.substr(header_bytes);
}

} // namespace rgw::salad::wire_detail

#endif // CEPH_RGW_SALAD_IMPLEMENTATION_TYPED_FRAME_H
