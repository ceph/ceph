// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_INDEX_MUTATION_WIRE_H
 #define RGW_SALAD_IMPLEMENTATION_INDEX_MUTATION_WIRE_H

#include "codec/zpp.h"
#include <datum/codec/checked_input.h>
#include "codec/index_mutation.h"
#include "operation/index_batch.h"

#include <limits>
#include <ranges>
#include <span>
#include <stdexcept>
#include <type_traits>

namespace rgw::salad::index::codec_detail {

inline constexpr std::uint8_t schema_version = 6;

inline void seal_frame(std::string& bytes)
{
  require_success(bytes.size() < 6 || maximum_transaction_bytes < bytes.size() ? -E2BIG : 0);
  bytes[0] = schema_version;
  bytes[1] = schema_version;
  const auto length = static_cast<std::uint32_t>(bytes.size() - 6);
  for (auto i = 0u; i < 4; ++i) {
    bytes[2 + i] = static_cast<char>(length >> (8 * i));
  }
}

inline std::string_view frame_body(const std::string_view bytes)
{
  if (bytes.size() < 6 || schema_version != bytes[0] || schema_version != bytes[1]) {
    throw std::invalid_argument {"unsupported SALAD index schema"};
  }
  std::uint32_t length = 0;
  for (auto i = 0u; i < 4; ++i) {
    length |= static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[2 + i])) << (8 * i);
  }
  if (length != bytes.size() - 6 || maximum_transaction_bytes < bytes.size()) {
    throw std::invalid_argument {"invalid SALAD index frame"};
  }
  return bytes.substr(6);
}

template <bool Projection = false>
inline auto encode_command(auto& archive, const command& request, auto& emit_metadata,
  const std::size_t ordinal)
{
  const auto before = archive.position();
  auto error = archive(request.expected_revision, request.name, request.replacement.has_value());
  if (zpp::bits::failure(error)) {
    return error;
  }
  if (request.replacement) {
    error = archive(request.replacement->listing, request.replacement->payload);
    if (zpp::bits::failure(error)) {
      return error;
    }
    error = emit_metadata(archive, request.replacement->metadata, ordinal);
  }
  auto wire_bytes = archive.position() - before;
  if constexpr (Projection) {
    if (request.replacement) {
      wire_bytes += request.replacement->metadata.size();
      wire_bytes -= 32;
    }
  }
  require_success(maximum_value_bytes < wire_bytes ? -E2BIG : 0);
  return error;
}

template <bool Projection = false>
inline auto encode_batch(auto& archive, const batch& requests, auto& emit_metadata)
{
  const auto count = static_cast<std::uint32_t>(requests.commands.size());
  auto error = archive(requests.generation, requests.token, count);
  if (zpp::bits::failure(error)) {
    return error;
  }
  for (const auto& [i, request] : requests.commands | std::views::enumerate) {
    error = encode_command<Projection>(archive, request, emit_metadata, i);
    if (zpp::bits::failure(error)) {
      return error;
    }
  }
  return error;
}

} // namespace rgw::salad::index::codec_detail

namespace ceph::salad::datum {

namespace idx = rgw::salad::index;

static_assert(valid_binary_fields<idx::value>(binary_fields<&idx::value::listing,
  &idx::value::payload, &idx::value::metadata> {}));
static_assert(valid_binary_fields<idx::command>(binary_fields<&idx::command::expected_revision,
  &idx::command::name, &idx::command::replacement> {}));
static_assert(valid_binary_fields<idx::batch>(binary_fields<&idx::batch::generation,
  &idx::batch::token, &idx::batch::commands> {}));

template <>
struct binary_schema<idx::mutation_state> final
 : checked_binary_schema<idx::mutation_state, &idx::mutation_state::revision,
    &idx::mutation_state::generation, &idx::mutation_state::token,
    &idx::mutation_state::present, &idx::mutation_state::size,
    &idx::mutation_state::accounted_size, &idx::mutation_state::payload,
    &idx::mutation_state::metadata_size, &idx::mutation_state::metadata_fingerprint>
{};

template <>
struct binary_schema<idx::generation_record> final
 : checked_binary_schema<idx::generation_record, &idx::generation_record::generation>
{};

template <>
struct binary_schema<idx::receipt> final
 : checked_binary_schema<idx::receipt, &idx::receipt::fingerprint>
{};

template <>
struct binary_schema<idx::reply> final
 : checked_binary_schema<idx::reply, &idx::reply::replayed>
{};

} // namespace ceph::salad::datum

namespace rgw::salad::index {

template <typename T>
requires ceph::salad::datum::binary_record<T>
auto serialize(const T&) -> zpp::bits::members<ceph::salad::datum::binary_member_count<T>>;

template <typename Archive, typename T>
requires ceph::salad::datum::binary_record<std::remove_cvref_t<T>>
auto serialize(Archive& archive, T& value)
{
  using schema = ceph::salad::datum::binary_schema<std::remove_cvref_t<T>>;
  return ceph::salad::datum::serialize_schema(archive, value, typename schema::fields {});
}

auto serialize(const value&) -> zpp::bits::members<3>;
auto serialize(const command&) -> zpp::bits::members<3>;
auto serialize(const batch&) -> zpp::bits::members<3>;

template <typename Archive, typename T>
requires std::same_as<std::remove_cvref_t<T>, value>
auto serialize(Archive& archive, T& source)
{
  return archive(source.listing, source.payload, source.metadata);
}

template <typename Archive, typename T>
requires std::same_as<std::remove_cvref_t<T>, command>
auto serialize(Archive& archive, T& source)
{
  constexpr auto inspecting = std::same_as<std::remove_cvref_t<Archive>,
    zpp::bits::traits::visitor<std::remove_cvref_t<T>>>;
  if constexpr (inspecting) {
    return archive(source.expected_revision, source.name, source.replacement);
  }
  if constexpr (!inspecting && Archive::kind() == zpp::bits::kind::out) {
    auto emit = [](auto& output, const auto& metadata, const auto) { return output(metadata); };
    return codec_detail::encode_command(archive, source, emit, 0);
  }
  if constexpr (!inspecting && Archive::kind() == zpp::bits::kind::in) {
    const auto before = archive.position();
    auto error = archive(source.expected_revision, source.name, source.replacement);
    require_success(maximum_value_bytes < archive.position() - before ? -E2BIG : 0);
    return error;
  }
}

template <typename Archive, typename T>
requires std::same_as<std::remove_cvref_t<T>, batch>
auto serialize(Archive& archive, T& source)
{
  constexpr auto inspecting = std::same_as<std::remove_cvref_t<Archive>,
    zpp::bits::traits::visitor<std::remove_cvref_t<T>>>;
  if constexpr (inspecting) {
    return archive(source.generation, source.token, source.commands);
  }
  if constexpr (!inspecting && Archive::kind() == zpp::bits::kind::out) {
    auto emit = [](auto& output, const auto& metadata, const auto) { return output(metadata); };
    return codec_detail::encode_batch(archive, source, emit);
  }
  if constexpr (!inspecting && Archive::kind() == zpp::bits::kind::in) {
    std::uint32_t count = 0;
    auto error = archive(source.generation, source.token, count);
    if (zpp::bits::failure(error)) {
      return error;
    }
    if (0 == count || operation::maximum_index_mutation_batch < count) {
      throw std::invalid_argument {"invalid SALAD index batch size"};
    }
    source.commands.resize(count);
    for (auto& request : source.commands) {
      error = archive(request);
      if (zpp::bits::failure(error)) {
        return error;
      }
    }
    return error;
  }
}

template <wire_value T>
std::string pack(const T& source)
{
  std::string bytes(6, '\0');
  zpp::bits::out archive(bytes, zpp::bits::endian::little {});
  archive.position() = 6;
  archive(source).or_throw();
  codec_detail::seal_frame(bytes);
  return bytes;
}

template <wire_value T>
T unpack(const std::string_view bytes)
{
  const auto body = codec_detail::frame_body(bytes);
  T value {};
  zpp::bits::in archive(std::span {body}, zpp::bits::alloc_limit<maximum_value_bytes> {},
    zpp::bits::endian::little {});
  ceph::salad::datum::checked_record_input input {archive};
  input(value).or_throw();
  if (archive.position() != body.size()) {
    throw std::invalid_argument {"trailing SALAD index bytes"};
  }
  return value;
}

} // namespace rgw::salad::index

#endif // RGW_SALAD_IMPLEMENTATION_INDEX_MUTATION_WIRE_H
