// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_multipart_layout.h"

#include "rgw_common.h"
#include "rgw_read_range.h"

#include <cerrno>
#include <limits>
#include <utility>

namespace rgw::multipart {

namespace geometry = ceph::salad::datum;

const char layout_attribute[] = RGW_ATTR_PREFIX "multipart.layout";

void completed_part::encode(buffer::list& encoded) const
{
  ENCODE_START(1, 1, encoded);
  encode(number, encoded);
  encode(size, encoded);
  encode(checksum, encoded);
  ENCODE_FINISH(encoded);
}

void completed_part::decode(buffer::list::const_iterator& position)
{
  DECODE_START(1, position);
  decode(number, position);
  decode(size, position);
  decode(checksum, position);
  DECODE_FINISH(position);
}

std::uint64_t completed_layout::byte_size() const
{
  if (parts.empty() || 10000 < parts.size()) {
    throw buffer::malformed_input {"invalid completed multipart part count"};
  }
  std::uint32_t previous = 0;
  std::uint64_t size = 0;
  for (const auto& part : parts) {
    if (part.number <= previous || 10000 < part.number ||
        std::numeric_limits<std::uint64_t>::max() - size < part.size ||
        (part.checksum && (rgw::cksum::Type::none == part.checksum->type ||
          rgw::cksum::Type::COUNT <= part.checksum->type))) {
      throw buffer::malformed_input {"invalid completed multipart layout"};
    }
    previous = part.number;
    size += part.size;
  }
  return size;
}

auto completed_layout::extent(const std::uint32_t number) const
  -> std::optional<geometry::byte_extent>
{
  (void)byte_size();
  std::uint64_t offset = 0;
  for (const auto& part : parts) {
    if (number == part.number) {
      return geometry::byte_extent {offset, part.size};
    }
    offset += part.size;
  }
  return std::nullopt;
}

void completed_layout::encode(buffer::list& encoded) const
{
  (void)byte_size();
  ENCODE_START(1, 1, encoded);
  encode(parts, encoded);
  ENCODE_FINISH(encoded);
}

void completed_layout::decode(buffer::list::const_iterator& position)
{
  DECODE_START(1, position);
  std::uint32_t count;
  decode(count, position);
  if (0 == count || 10000 < count) {
    throw buffer::malformed_input {"invalid completed multipart part count"};
  }
  parts.clear();
  parts.reserve(count);
  for (std::uint32_t i = 0; i < count; ++i) {
    decode(parts.emplace_back(), position);
  }
  DECODE_FINISH(position);
  (void)byte_size();
}

auto read_layout(const std::map<std::string, buffer::list>& attrs)
  -> std::expected<std::optional<completed_layout>, int>
{
  const auto found = attrs.find(layout_attribute);
  if (std::end(attrs) == found) {
    return std::optional<completed_layout> {};
  }
  try
   {
    completed_layout layout;
    auto input = found->second.cbegin();
    decode(layout, input);
    if (!input.end()) {
      return std::unexpected(-EIO);
    }
    return layout;
   }
  catch (const buffer::error&)
   {
    return std::unexpected(-EIO);
   }
}

int check_layout(const completed_layout& layout,
                 const std::map<std::string, buffer::list>& attrs,
                 const std::optional<std::uint64_t> available_size)
{
  if (attrs.contains(RGW_ATTR_CRYPT_MODE) || attrs.contains(RGW_ATTR_COMPRESSION)) {
    return -ENOTSUP;
  }
  const auto size = layout.byte_size();
  return !available_size || size == *available_size ? 0 : -EIO;
}

int map_part_range(const geometry::byte_extent part, std::int64_t& first, std::int64_t& last)
{
  if (0 == part.length) {
    first = 0;
    last = -1;
    return 0;
  }
  constexpr auto maximum = std::numeric_limits<std::int64_t>::max();
  if (part.offset > maximum || part.length > maximum - part.offset) {
    return -ERANGE;
  }
  if (const int ret = rgw::range_to_ofs(part.length, first, last); ret < 0) {
    return ret;
  }
  if (last < first) {
    return -ERANGE;
  }
  const auto selected = geometry::subextent(part,
    geometry::byte_extent {static_cast<std::uint64_t>(first),
                          static_cast<std::uint64_t>(last - first) + 1});
  first = static_cast<std::int64_t>(selected.offset);
  last = static_cast<std::int64_t>(geometry::end_offset(selected) - 1);
  return 0;
}

} // namespace rgw::multipart
