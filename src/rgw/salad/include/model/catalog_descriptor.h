#ifndef CEPH_RGW_SALAD_MODEL_CATALOG_DESCRIPTOR_H
 #define CEPH_RGW_SALAD_MODEL_CATALOG_DESCRIPTOR_H

#include <cstdint>
#include <string>

namespace rgw::salad::publication {

struct descriptor final
{
  std::uint64_t generation = 0;

  std::int64_t pool = -1;

  std::string ns;

  bool operator==(const descriptor&) const = default;

};

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_MODEL_CATALOG_DESCRIPTOR_H
