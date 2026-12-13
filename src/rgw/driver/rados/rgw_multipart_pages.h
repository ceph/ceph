#ifndef CEPH_RGW_MULTIPART_PAGES_H
 #define CEPH_RGW_MULTIPART_PAGES_H

#include <cstdint>
#include <expected>

#include "common/async/yield_context.h"
#include "rgw_bucket_layout.h"
#include "rgw_multipart_listing.h"

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;
struct rgw_bucket_dir_entry;

namespace rgw::multipart {

[[nodiscard]] auto make_upload_listing_entry(rgw_bucket_dir_entry row) noexcept
  -> std::expected<upload_listing_entry, int>;

struct ordered_listing_limits final
{
  std::uint32_t maximum_candidates = 4096;
  std::uint32_t maximum_bytes = 4 << 20;
  std::uint32_t maximum_attempts = 4;
};

// Compose ordered pages from the supplied layout and request continuation budget.
// Public dispatch checks the native format; composition does not establish coverage.
// Exhausted work or an unresolved candidate returns an error without a page.
[[nodiscard]] auto read_multipart_upload_listing(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const rgw::bucket_index_layout_generation& layout, const upload_listing_request& request,
  const ordered_listing_limits& limits, optional_yield y) noexcept
  -> std::expected<upload_listing_page, int>;

} // namespace rgw::multipart

#endif
