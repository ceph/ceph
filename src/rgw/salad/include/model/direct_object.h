#ifndef CEPH_RGW_SALAD_MODEL_DIRECT_OBJECT_H
 #define CEPH_RGW_SALAD_MODEL_DIRECT_OBJECT_H

#include "model/direct_bucket.h"

#include <cstdint>
#include <string>

namespace rgw::salad::direct {

// Own the exact logical target and revision that supplied authorization attributes:
struct object_snapshot final
{
  bucket_binding binding;

  std::string name;

  std::uint64_t revision = 0;

};

} // namespace rgw::salad::direct

#endif // CEPH_RGW_SALAD_MODEL_DIRECT_OBJECT_H
