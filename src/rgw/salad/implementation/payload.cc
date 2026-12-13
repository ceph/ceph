#include "codec/payload.h"
#include "operation/payload.h"
#include "codec/zpp.h"
#include "typed_frame.h"
#include "operation/index_batch.h"

#include <datum/codec/checked_input.h>

#include <span>
#include <stdexcept>
#include <type_traits>

namespace ceph::salad::datum {

namespace p = rgw::salad::payload;

template <>
struct binary_schema<p::reference> final
 : checked_binary_schema<p::reference, &p::reference::pool, &p::reference::ns,
    &p::reference::object, &p::reference::size, &p::reference::digest>
{};

template <>
struct binary_schema<p::intent> final
 : checked_binary_schema<p::intent, &p::intent::generation, &p::intent::token,
    &p::intent::name, &p::intent::fingerprint, &p::intent::body>
{};

template <>
struct binary_schema<p::ownership> final
 : checked_binary_schema<p::ownership, &p::ownership::phase,
    &p::ownership::creator_quiescent, &p::ownership::revision>
{};

template <>
struct binary_schema<p::creation_receipt> final
 : checked_binary_schema<p::creation_receipt, &p::creation_receipt::body,
    &p::creation_receipt::version>
{};

template <>
struct binary_schema<p::collection_claim> final
 : checked_binary_schema<p::collection_claim, &p::collection_claim::request,
    &p::collection_claim::observed>
{};

} // ceph::salad::datum

namespace rgw::salad::payload {

namespace datum = ceph::salad::datum;

template <wire_value T>
auto serialize(const T&) -> zpp::bits::members<datum::binary_member_count<T>>;

template <typename Archive, typename T>
requires wire_value<std::remove_cvref_t<T>>
auto serialize(Archive& archive, T& value)
{
  return datum::serialize_schema(archive, value,
    typename datum::binary_schema<std::remove_cvref_t<T>>::fields {});
}

prepared_body::prepared_body(const std::int64_t pool, std::string ns,
  std::string object, std::string bytes)
  : storage {.pool = pool, .ns = std::move(ns), .object = std::move(object), .size = bytes.size()}
  , data(std::move(bytes))
{
  if (!has_valid_fields(storage)) {
    throw std::invalid_argument {"invalid bounded SALAD payload"};
  }
  storage.digest = index::fingerprint_bytes(data);
}

prepared_body::prepared_body(prepared_body&& other) noexcept
  : storage(std::move(other.storage))
  , data(std::move(other.data))
{
  other.storage.pool = -1;
}

prepared_body& prepared_body::operator=(prepared_body&& other) noexcept
{
  if (this == &other) {
    return *this;
  }
  storage = std::move(other.storage);
  data = std::move(other.data);
  other.storage.pool = -1;

  return *this;
}

namespace {

inline constexpr std::size_t maximum_frame_bytes = 100'000;
inline constexpr auto header_bytes = wire_detail::header_bytes;

template <typename T>
constexpr std::uint8_t tag()
{
  if constexpr (std::same_as<T, reference>) { return 1; }
  if constexpr (std::same_as<T, intent>) { return 2; }
  if constexpr (std::same_as<T, ownership>) { return 3; }
  if constexpr (std::same_as<T, creation_receipt>) { return 4; }
  if constexpr (std::same_as<T, collection_claim>) { return 5; }
}

bool has_valid_fields(const creation_receipt& completed)
{
  return payload::has_valid_fields(completed.body) && 0 != completed.version;
}

bool has_valid_fields(const collection_claim& claimed)
{
  return payload::has_valid_fields(claimed.request) &&
    payload::has_valid_fields(claimed.observed) && state::claimed == claimed.observed.phase;
}

template <typename T>
void require_fields(const T& value)
{
  if (!has_valid_fields(value)) {
    throw std::invalid_argument {"invalid SALAD payload fields"};
  }
}

} // anonymous namespace

template <wire_value T>
std::string pack(const T& value)
{
  require_fields(value);
  std::string result(header_bytes, '\0');
  zpp::bits::out output(result, zpp::bits::endian::little {});
  output.position() = header_bytes;
  output(value).or_throw();
  if (!wire_detail::seal(result, {'S', 'P'}, tag<T>(), maximum_frame_bytes)) {
    throw std::length_error {"SALAD payload frame exceeds its byte limit"};
  }

  return result;
}

template <wire_value T>
T unpack(const std::string_view bytes)
{
  const auto body = wire_detail::body(bytes, {'S', 'P'}, tag<T>(), maximum_frame_bytes);
  if (!body) {
    throw std::invalid_argument {"invalid SALAD payload frame"};
  }
  zpp::bits::in archive(std::span {*body}, zpp::bits::alloc_limit<maximum_frame_bytes> {},
    zpp::bits::endian::little {});
  datum::checked_record_input input {archive};
  T value {};
  input(value).or_throw();
  if (input.position() != body->size()) {
    throw std::invalid_argument {"trailing SALAD payload bytes"};
  }
  require_fields(value);

  return value;
}

#define SALAD_PAYLOAD_WIRE(Type) \
  template std::string pack<Type>(const Type&); \
  template Type unpack<Type>(std::string_view);

SALAD_PAYLOAD_WIRE(reference)
SALAD_PAYLOAD_WIRE(intent)
SALAD_PAYLOAD_WIRE(ownership)
SALAD_PAYLOAD_WIRE(creation_receipt)
SALAD_PAYLOAD_WIRE(collection_claim)

#undef SALAD_PAYLOAD_WIRE

} // namespace rgw::salad::payload
