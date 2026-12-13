#ifndef CEPH_RGW_MULTIPART_CANDIDATES_H
 #define CEPH_RGW_MULTIPART_CANDIDATES_H

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <vector>

#include "cls/rgw/cls_rgw_types.h"
#include "common/async/yield_context.h"
#include "rgw_bucket_layout.h"

class DoutPrefixProvider;
class RGWSI_BucketIndex_RADOS;
struct RGWBucketInfo;

namespace rgw::multipart {

struct candidate_request final
{
  std::string_view prefix;
  std::string_view key_marker;
  std::string_view after;
  bool inclusive = false;
  // Interpret key_marker as the already admitted group's prefix.
  bool skip_key_prefix = false;
  std::uint32_t maximum = 1024;
  // Sum of encoded candidate rows, independent of their in-memory layout.
  std::uint32_t byte_limit = 1 << 20;
};

struct candidate_page final
{
  std::vector<rgw_bucket_dir_entry> candidates;
  std::string next;
  // Reuse the merge's existing wire accounting across composed bounded reads.
  std::uint32_t encoded_bytes = 0;
  bool truncated = false;
};

// Merge every shard of the supplied native layout. Refill an exhausted frontier
// before emitting a larger tuple. Refills bind each shard's actual object epoch;
// this is neither a cross-shard snapshot nor metadata coverage/visibility proof.
// Pending entries survive unchanged. Continuations are native Q tuples, not MPU
// tokens. Callers must bind/validate the bucket topology before public selection.
[[nodiscard]] auto read_candidates(
  const DoutPrefixProvider& dpp, RGWSI_BucketIndex_RADOS& index,
  const RGWBucketInfo& bucket, const rgw::bucket_index_layout_generation& layout,
  const candidate_request& request, optional_yield y)
  -> std::expected<candidate_page, int>;

} // namespace rgw::multipart

#endif
