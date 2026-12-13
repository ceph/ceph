#include "codec/direct_bucket.h"
#include "operation/direct_bucket.h"
#include "publication_schema.h"
#include "typed_frame.h"

#include <datum/codec/checked_input.h>

#include <span>
#include <stdexcept>
#include <type_traits>

namespace ceph::salad::datum {

namespace direct = rgw::salad::direct;

template <>
struct binary_schema<direct::bucket_binding> final
 : checked_binary_schema<direct::bucket_binding, &direct::bucket_binding::bucket,
    &direct::bucket_binding::cluster_fsid, &direct::bucket_binding::backend,
    &direct::bucket_binding::metadata_pool, &direct::bucket_binding::storage>
{};

template <>
struct binary_schema<direct::bucket_envelope> final
 : checked_binary_schema<direct::bucket_envelope, &direct::bucket_envelope::binding,
    &direct::bucket_envelope::native_info, &direct::bucket_envelope::kind>
{};

} // namespace ceph::salad::datum

namespace rgw::salad::direct {

namespace datum = ceph::salad::datum;

std::string scope_identity(const bucket_binding& binding)
{
  std::string bytes;
  zpp::bits::out output(bytes, zpp::bits::endian::little {});
  constexpr std::string_view domain = "salad-direct-bucket-v1";
  output(domain, binding.bucket, binding.cluster_fsid, binding.backend, binding.metadata_pool,
    binding.storage.pool).or_throw();
  const auto digest = index::fingerprint_bytes(bytes);
  constexpr std::string_view hex = "0123456789abcdef";
  std::string result;
  result.reserve(2 * digest.size());
  for (const auto byte : digest) {
    result.push_back(hex[byte >> 4]);
    result.push_back(hex[byte & 15]);
  }

  return result;
}

template <wire_value T>
auto serialize(const T&) -> zpp::bits::members<datum::binary_member_count<T>>;

template <typename Archive, typename T>
requires wire_value<std::remove_cvref_t<T>>
auto serialize(Archive& archive, T& value)
{
  return datum::serialize_schema(archive, value,
    typename datum::binary_schema<std::remove_cvref_t<T>>::fields {});
}

namespace {

template <typename T>
constexpr std::uint8_t tag()
{
  if constexpr (std::same_as<T, bucket_binding>) { return 1; }
  if constexpr (std::same_as<T, bucket_envelope>) { return 2; }
}

template <typename T, typename Emit>
std::string frame(Emit&& emit)
{
  std::string bytes(wire_detail::header_bytes, '\0');
  zpp::bits::out output(bytes, zpp::bits::endian::little {});
  output.position() = wire_detail::header_bytes;
  emit(output).or_throw();
  if (!wire_detail::seal(bytes, {'S', 'B'}, tag<T>(), maximum_envelope_bytes)) {
    throw std::length_error {"SALAD bucket profile exceeds its byte limit"};
  }

  return bytes;
}

} // anonymous namespace

template <wire_value T>
std::string pack(const T& value)
{
  if (!has_valid_fields(value)) {
    throw std::invalid_argument {"invalid SALAD bucket profile"};
  }

  return frame<T>([&value](auto& output) { return output(value); });
}

std::string pack(const bucket_binding& binding, const std::string_view native_info,
  const bucket_record_kind kind)
{
  if (!has_valid_fields(binding) || native_info.empty() ||
      maximum_native_info_bytes < native_info.size() ||
      (bucket_record_kind::instance != kind && bucket_record_kind::entrypoint != kind)) {
    throw std::invalid_argument {"invalid SALAD bucket profile"};
  }

  return frame<bucket_envelope>([&binding, native_info, kind](auto& output) {
    return output(binding, native_info, kind);
  });
}

template <wire_value T>
T unpack(const std::string_view bytes)
{
  const auto body = wire_detail::body(bytes, {'S', 'B'}, tag<T>(), maximum_envelope_bytes);
  if (!body) {
    throw std::invalid_argument {"invalid SALAD bucket profile frame"};
  }
  zpp::bits::in archive(std::span {*body}, zpp::bits::alloc_limit<maximum_envelope_bytes> {},
    zpp::bits::endian::little {});
  datum::checked_record_input input {archive};
  T value {};
  input(value).or_throw();
  if (input.position() != body->size() || !has_valid_fields(value)) {
    throw std::invalid_argument {"invalid SALAD bucket profile fields"};
  }

  return value;
}

template std::string pack<bucket_binding>(const bucket_binding&);
template std::string pack<bucket_envelope>(const bucket_envelope&);
template bucket_binding unpack<bucket_binding>(std::string_view);
template bucket_envelope unpack<bucket_envelope>(std::string_view);

} // namespace rgw::salad::direct
