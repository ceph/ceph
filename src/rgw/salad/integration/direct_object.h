#ifndef CEPH_RGW_SALAD_INTEGRATION_DIRECT_OBJECT_H
 #define CEPH_RGW_SALAD_INTEGRATION_DIRECT_OBJECT_H

#include "model/index_mutation.h"
#include "model/payload.h"
#include "include/buffer.h"

#include <expected>
#include <map>
#include <optional>
#include <string>

namespace rgw::salad::integration {

struct direct_object_value final
{
  data::object_listing_fields listing;

  payload::reference body;

  std::map<std::string, ceph::buffer::list> attrs;

};

struct direct_object_head final
{
  std::uint64_t revision = 0;

  std::optional<direct_object_value> current;

};

auto encode_direct_object_attrs(const std::map<std::string, ceph::buffer::list>& attrs)
  -> std::expected<std::string, int>;

// Consume the coherent publication read, retaining neither encoded M nor encoded SP
auto decode_direct_object(index::cell head) -> std::expected<direct_object_head, int>;

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_DIRECT_OBJECT_H
