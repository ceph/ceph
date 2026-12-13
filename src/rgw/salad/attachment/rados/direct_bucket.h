#ifndef CEPH_RGW_SALAD_ATTACHMENT_DIRECT_BUCKET_H
 #define CEPH_RGW_SALAD_ATTACHMENT_DIRECT_BUCKET_H

#include "model/direct_bucket.h"
#include "operation/mutation.h"
#include "salad/implementation/bucket_configuration.h"
#include "salad/implementation/rados_resources.h"

#include <optional>

namespace rgw::salad::attachment {

struct direct_bucket_resources final
{
  direct::bucket_binding binding;

  integration::rados_request_resources native;

};

// Fixed identities permit replay after uncertain completion; existing ordinary
// instances are never converted and unsuccessful creations retain their resources:
auto enroll_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, const RGWBucketInfo& bucket,
  const std::map<std::string, ceph::buffer::list>& attrs, optional_yield y)
  -> operation::mutation_result<void>;

// Ordinary records are declined; malformed direct records are errors
// Direct observations never enter the ordinary decoded bucket-info cache:
auto find_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rgw_bucket& requested, optional_yield y)
  -> std::expected<std::optional<direct_bucket_resources>, int>;

// The initial snapshot comes from find_direct_bucket; retries retain its binding
// Assigned values use nonempty native encodings; removals are explicit:
auto update_direct_bucket_attributes(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, RGWBucketInfo& bucket,
  integration::rados_bucket_attrs& attrs, const domain::rgw::bucket_attribute_change& change,
  optional_yield y) -> std::expected<void, int>;

auto delete_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, const RGWBucketInfo& bucket, optional_yield y)
  -> operation::mutation_result<void>;

} // namespace rgw::salad::attachment

#endif // CEPH_RGW_SALAD_ATTACHMENT_DIRECT_BUCKET_H
