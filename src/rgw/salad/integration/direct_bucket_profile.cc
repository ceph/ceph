#include "direct_bucket_profile.h"
#include "codec/direct_bucket.h"
#include "operation/direct_bucket.h"

#include <cerrno>
#include <concepts>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <variant>

namespace rgw::salad::integration {
namespace {

bool same_bucket(const direct::bucket_binding& binding, const rgw_bucket& bucket)
{
  return bucket.tenant == binding.bucket.tenant && bucket.name == binding.bucket.name &&
    bucket.bucket_id == binding.bucket.instance && bucket.marker == binding.bucket.instance &&
    bucket.explicit_placement.data_pool == rgw_pool {} &&
    bucket.explicit_placement.data_extra_pool == rgw_pool {} &&
    bucket.explicit_placement.index_pool == rgw_pool {};
}

bool has_owner(const rgw_owner& owner)
{
  return std::visit([](const auto& value) { return !value.empty(); }, owner);
}

bool accepts(const direct::bucket_binding& binding, const RGWBucketInfo& bucket)
{
  return direct::has_valid_fields(binding) && same_bucket(binding, bucket.bucket) &&
    has_owner(bucket.owner) &&
    BUCKET_DATASYNC_DISABLED == bucket.flags &&
    bucket.has_instance_obj && bucket.is_indexless() && !bucket.requester_pays &&
    !bucket.has_website && !bucket.swift_versioning && !bucket.quota.enabled &&
    bucket.empty_sync_policy() && bucket.mdsearch_config.empty() &&
    cls_rgw_reshard_status::NOT_RESHARDING == bucket.reshard_status &&
    bucket.new_bucket_instance_id.empty() && !bucket.layout.target_index &&
    bucket.layout.logs.empty() &&
    bucket.placement_rule.get_storage_class() == RGW_STORAGE_CLASS_STANDARD &&
    rgw::cksum::Type::none == bucket.cksum_type;
}

bool accepts(const direct::bucket_binding& binding, const RGWBucketEntryPoint& entry)
{
  return direct::has_valid_fields(binding) && same_bucket(binding, entry.bucket) &&
    has_owner(entry.owner) && entry.linked && !entry.has_bucket_info;
}

template <typename T>
void check_native_header(const std::string_view bytes)
{
  // New native fields require explicit qualification of this bounded profile:
  constexpr auto version = std::same_as<T, RGWBucketInfo> ? 24 : 10;
  constexpr auto compatibility = std::same_as<T, RGWBucketInfo> ? 4 : 8;
  if (bytes.size() < 2 || version != static_cast<unsigned char>(bytes[0]) ||
      compatibility != static_cast<unsigned char>(bytes[1])) {
    throw std::invalid_argument {"unsupported native bucket record version"};
  }
}

template <typename T>
ceph::buffer::list encode_record(const direct::bucket_binding& binding, const T& value,
  const direct::bucket_record_kind kind)
{
  ceph::buffer::list native;
  encode(value, native);
  const std::string_view bytes {native.c_str(), native.length()};
  check_native_header<T>(bytes);
  const auto encoded = direct::pack(binding, bytes, kind);
  ceph::buffer::list result;
  result.append(encoded.data(), encoded.size());

  return result;
}

template <typename T>
T decode_record(std::string& bytes)
{
  check_native_header<T>(bytes);
  ceph::buffer::list native;
  native.append(ceph::buffer::create_static(bytes.size(), bytes.data()));
  auto input = native.cbegin();
  T result;
  decode(result, input);
  if (!input.end()) {
    throw std::invalid_argument {"trailing native bucket information"};
  }

  return result;
}

} // anonymous namespace

auto encode_direct_bucket(const direct::bucket_binding& binding, const RGWBucketInfo& bucket)
  -> std::expected<ceph::buffer::list, int>
try
 {
  if (!accepts(binding, bucket)) {
    return std::unexpected(-EINVAL);
  }
  return encode_record(binding, bucket, direct::bucket_record_kind::instance);
 }
catch (...)
 {
  return std::unexpected(-EINVAL);
 }

auto decode_direct_bucket(const direct::bucket_binding& binding, ceph::buffer::list& bytes)
  -> std::expected<RGWBucketInfo, int>
try
 {
  if (!direct::has_valid_fields(binding)) {
    return std::unexpected(-EINVAL);
  }
  if (direct::maximum_envelope_bytes < bytes.length()) {
    return std::unexpected(-EIO);
  }
  auto profile = direct::unpack<direct::bucket_envelope>(
    std::string_view {bytes.c_str(), bytes.length()});
  if (profile.binding != binding) {
    return std::unexpected(-ESTALE);
  }
  if (direct::bucket_record_kind::instance != profile.kind) {
    return std::unexpected(-EIO);
  }
  auto result = decode_record<RGWBucketInfo>(profile.native_info);
  if (!accepts(binding, result)) {
    return std::unexpected(-EIO);
  }

  return result;
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto encode_direct_entrypoint(const direct::bucket_binding& binding,
  const RGWBucketEntryPoint& entry)
  -> std::expected<ceph::buffer::list, int>
try
 {
  if (!accepts(binding, entry)) {
    return std::unexpected(-EINVAL);
  }

  return encode_record(binding, entry, direct::bucket_record_kind::entrypoint);
 }
catch (...)
 {
  return std::unexpected(-EINVAL);
 }

auto decode_direct_entrypoint(ceph::buffer::list& bytes)
  -> std::expected<direct_bucket_entrypoint, int>
try
 {
  if (direct::maximum_envelope_bytes < bytes.length()) {
    return std::unexpected(-EIO);
  }
  auto profile = direct::unpack<direct::bucket_envelope>(
    std::string_view {bytes.c_str(), bytes.length()});
  if (direct::bucket_record_kind::entrypoint != profile.kind) {
    return std::unexpected(-EIO);
  }
  auto entry = decode_record<RGWBucketEntryPoint>(profile.native_info);
  if (!accepts(profile.binding, entry)) {
    return std::unexpected(-EIO);
  }

  return direct_bucket_entrypoint {std::move(profile.binding), std::move(entry)};
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

} // namespace rgw::salad::integration
