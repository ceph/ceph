#ifndef CEPH_RGW_SALAD_RENDER_DIRECT_OBJECT_H
 #define CEPH_RGW_SALAD_RENDER_DIRECT_OBJECT_H

#include "model/direct_object.h"
#include "render/publication.h"

namespace ceph::salad::datum::render {

namespace direct = rgw::salad::direct;

template <>
struct display_schema<direct::bucket_binding> final
{
  static constexpr std::string_view name = "bucket_binding";

  static constexpr auto fields = std::tuple {
    field<[](const direct::bucket_binding& value) -> const std::string& {
      return value.bucket.tenant;
    }>("tenant"),
    field<[](const direct::bucket_binding& value) -> const std::string& {
      return value.bucket.name;
    }>("bucket"),
    field<[](const direct::bucket_binding& value) -> const std::string& {
      return value.bucket.instance;
    }>("instance"),
    field<&direct::bucket_binding::cluster_fsid>("cluster_fsid"),
    field<[](const direct::bucket_binding& value) -> std::string_view {
      if (direct::catalog_backend::rados == value.backend) { return "rados"; }
      if (direct::catalog_backend::foundationdb == value.backend) { return "foundationdb"; }
      return "unknown";
    }>("backend"),
    field<&direct::bucket_binding::metadata_pool>("metadata_pool"),
    field<&direct::bucket_binding::storage>("storage")};
};

template <>
struct display_schema<direct::object_snapshot> final
{
  static constexpr std::string_view name = "object_snapshot";

  static constexpr auto fields = std::tuple {
    field<&direct::object_snapshot::binding>("binding"),
    field<&direct::object_snapshot::name>("name"),
    field<&direct::object_snapshot::revision>("revision")};
};

} // namespace ceph::salad::datum::render

#endif // CEPH_RGW_SALAD_RENDER_DIRECT_OBJECT_H
