#include "direct_object.h"
#include "codec/payload.h"
#include "operation/index_batch.h"
#include "salad/implementation/typed_frame.h"
#include "include/encoding.h"

#include <cerrno>
#include <string_view>
#include <utility>

namespace rgw::salad::integration {
namespace {

constexpr std::array magic {'S', 'M'};
constexpr std::uint8_t attribute_map = 1;

bool valid_key(const std::string& key)
{
  return !key.empty() && std::string::npos == key.find('\0');
}

auto decode_attrs(const std::string_view bytes)
  -> std::expected<std::map<std::string, ceph::buffer::list>, int>
{
  const auto body = wire_detail::body(bytes, magic, attribute_map, index::maximum_value_bytes);
  if (!body || body->size() < sizeof(std::uint32_t)) {
    return std::unexpected(-EIO);
  }

  // Decoded bufferlists share this owned allocation after the encoded M is released
  ceph::buffer::list native;
  native.append(body->data(), body->size());
  auto input = native.cbegin();
  std::uint32_t count = 0;
  decode(count, input);
  if ((body->size() - sizeof(count)) / 8 < count) {
    return std::unexpected(-EIO);
  }
  input = native.cbegin();
  std::map<std::string, ceph::buffer::list> attrs;
  decode(attrs, input);
  if (!input.end() || count != attrs.size()) {
    return std::unexpected(-EIO);
  }
  for (const auto& [key, value] : attrs) {
    if (!valid_key(key)) {
      return std::unexpected(-EIO);
    }
  }

  return attrs;
}

} // anonymous namespace

auto encode_direct_object_attrs(const std::map<std::string, ceph::buffer::list>& attrs)
  -> std::expected<std::string, int>
try
 {
  auto remaining = index::maximum_value_bytes - wire_detail::header_bytes - sizeof(std::uint32_t);
  for (const auto& [key, value] : attrs) {
    if (!valid_key(key)) {
      return std::unexpected(-EINVAL);
    }
    if (remaining < 8 || remaining - 8 < key.size() ||
        remaining - 8 - key.size() < value.length()) {
      return std::unexpected(-E2BIG);
    }
    remaining -= 8 + key.size() + value.length();
  }

  ceph::buffer::list native;
  encode(attrs, native);
  std::string result(wire_detail::header_bytes, '\0');
  result.reserve(wire_detail::header_bytes + native.length());
  for (const auto& part : native.buffers()) {
    result.append(part.c_str(), part.length());
  }
  if (!wire_detail::seal(result, magic, attribute_map, index::maximum_value_bytes)) {
    return std::unexpected(-E2BIG);
  }

  return result;
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto decode_direct_object(index::cell head) -> std::expected<direct_object_head, int>
try
 {
  direct_object_head result {.revision = head.revision};
  if (!head.current) {
    return result;
  }
  auto attrs = decode_attrs(head.current->metadata);
  if (!attrs) {
    return std::unexpected(attrs.error());
  }
  auto body = payload::unpack<payload::reference>(head.current->payload);
  result.current.emplace(direct_object_value {.listing = std::move(head.current->listing),
    .body = std::move(body), .attrs = std::move(*attrs)});

  return result;
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

} // namespace rgw::salad::integration
