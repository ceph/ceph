// Native owning metadata at the RGW boundary; producer records remain independent of Ceph buffers.
#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_VALUE_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_METADATA_VALUE_H

#include "domain.h"
#include "model/data.h"
#include "include/buffer.h"
#include <datum/ownership.h>

#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace ceph::salad::domain::rgw {

struct object_metadata final
{
  native::salad::data::object_version_record version;
  native::salad::data::object_storage_state storage;
  std::map<std::string, ceph::buffer::list> attrs;
  std::optional<std::uint32_t> multipart_parts_count;
};

} // namespace ceph::salad::domain::rgw

namespace ceph::salad::datum {

template <>
struct ownership_traits<domain::rgw::object_metadata> : std::true_type
{};

} // namespace ceph::salad::datum

#endif
