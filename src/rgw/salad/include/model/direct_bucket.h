#ifndef CEPH_RGW_SALAD_MODEL_DIRECT_BUCKET_H
 #define CEPH_RGW_SALAD_MODEL_DIRECT_BUCKET_H

#include "model/catalog_descriptor.h"
#include "model/data.h"

#include <cstdint>
#include <string>

namespace rgw::salad::direct {

enum struct catalog_backend : std::uint8_t { rados, foundationdb };

enum struct bucket_record_kind : std::uint8_t { instance, entrypoint };

struct bucket_binding final
{
  data::bucket_identity bucket;

  std::string cluster_fsid;

  catalog_backend backend = catalog_backend::rados;

  std::int64_t metadata_pool = -1;

  publication::descriptor storage;

  bool operator==(const bucket_binding&) const = default;

};

// Native bucket information stays opaque to the pure profile:
struct bucket_envelope final
{
  bucket_binding binding;

  std::string native_info;

  bucket_record_kind kind = bucket_record_kind::instance;

  bool operator==(const bucket_envelope&) const = default;

};

} // namespace rgw::salad::direct

#endif // CEPH_RGW_SALAD_MODEL_DIRECT_BUCKET_H
