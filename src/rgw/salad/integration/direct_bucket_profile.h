#ifndef CEPH_RGW_SALAD_INTEGRATION_DIRECT_BUCKET_PROFILE_H
 #define CEPH_RGW_SALAD_INTEGRATION_DIRECT_BUCKET_PROFILE_H

#include "model/direct_bucket.h"
#include "rgw_common.h"

#include <expected>

namespace rgw::salad::integration {

struct direct_bucket_entrypoint final
{
  direct::bucket_binding binding;

  RGWBucketEntryPoint native;

};

auto encode_direct_bucket(const direct::bucket_binding& binding, const RGWBucketInfo& bucket)
  -> std::expected<ceph::buffer::list, int>;
auto decode_direct_bucket(const direct::bucket_binding& binding, ceph::buffer::list& bytes)
  -> std::expected<RGWBucketInfo, int>;
auto encode_direct_entrypoint(const direct::bucket_binding& binding,
  const RGWBucketEntryPoint& entry)
  -> std::expected<ceph::buffer::list, int>;
auto decode_direct_entrypoint(ceph::buffer::list& bytes)
  -> std::expected<direct_bucket_entrypoint, int>;

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_DIRECT_BUCKET_PROFILE_H
