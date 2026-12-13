#ifndef CEPH_RGW_SALAD_OPERATION_DIRECT_BUCKET_H
 #define CEPH_RGW_SALAD_OPERATION_DIRECT_BUCKET_H

#include "model/direct_bucket.h"
#include "operation/publication.h"

#include <string_view>

namespace rgw::salad::direct {

inline constexpr std::size_t maximum_native_info_bytes = 1'000'000;
inline constexpr std::size_t maximum_envelope_bytes = 1'048'576;

// Bind catalog and physical scope to the complete immutable storage identity:
std::string scope_identity(const bucket_binding& binding);

inline bool has_valid_fields(const bucket_binding& binding)
{
  const auto text = [](const std::string_view value, const std::size_t maximum) {
    return value.size() <= maximum && std::string_view::npos == value.find('\0');
  };
  const auto& bucket = binding.bucket;
  if (bucket.name.empty() || bucket.instance.empty() || binding.cluster_fsid.empty() ||
      !text(bucket.tenant, 255) || !text(bucket.name, 255) || !text(bucket.instance, 128) ||
      !text(binding.cluster_fsid, 64) ||
      std::string::npos != bucket.tenant.find_first_of("/:") ||
      std::string::npos != bucket.name.find_first_of("/:") ||
      std::string::npos != bucket.instance.find_first_of("/:") ||
      !publication::has_valid_fields(binding.storage)) {
    return false;
  }
  const std::string_view ns = binding.storage.ns;
  if (!ns.starts_with(payload::namespace_prefix) ||
      ns.substr(payload::namespace_prefix.size()) != scope_identity(binding)) {
    return false;
  }
  if (catalog_backend::rados == binding.backend) {
    return 0 <= binding.metadata_pool;
  }
  if (catalog_backend::foundationdb == binding.backend) {
    return -1 == binding.metadata_pool;
  }

  return false;
}

inline bool has_valid_fields(const bucket_envelope& envelope)
{
  return has_valid_fields(envelope.binding) && !envelope.native_info.empty() &&
    envelope.native_info.size() <= maximum_native_info_bytes &&
    (bucket_record_kind::instance == envelope.kind ||
     bucket_record_kind::entrypoint == envelope.kind);
}

// This recognizes ownership only; malformed owned frames must still fail decoding:
inline bool is_bucket_envelope(const std::string_view bytes) noexcept
{
  return bytes.starts_with("SB");
}

} // namespace rgw::salad::direct

#endif // CEPH_RGW_SALAD_OPERATION_DIRECT_BUCKET_H
