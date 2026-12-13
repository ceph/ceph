#ifndef CEPH_RGW_MULTIPART_OBSERVATION_H
 #define CEPH_RGW_MULTIPART_OBSERVATION_H

#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <stop_token>
#include <string>
#include <variant>

#include "rgw_multipart.h"
#include "cls/rgw/cls_rgw_ops.h"

namespace rgw::multipart {

struct metadata_inventory_scope;

struct multipart_upload_observation final
{
  struct present final {
    multipart_upload_state upload;
    std::int64_t pool = -1;
    std::string source_namespace;
    std::uint64_t epoch = 0;
    std::uint64_t size = 0;
    bool version_fenced = false;

    [[nodiscard]] auto index_entry(const rgw_obj_key& metadata) const noexcept
      -> std::expected<rgw_bucket_dir_entry, int>;
  };
  struct absent final {
    std::int64_t pool = -1;
    std::string source_namespace;
  };
  std::variant<present, absent> source;
};

struct multipart_publication final
{
  struct present final {
    rgw_cls_multipart_complete_ret completion;
    rgw_bucket_dir_entry entry;
  };
  struct absent final {
    bool pending = false;
  };
  std::variant<present, absent> outcome;
};

// Prepare a durable observer before reading metadata, then await settled publication.
// An empty result acknowledges confirmed absence; pending or superseded outcomes fail.
// Neither outcome establishes generation coverage.
// Cancellation may retain frozen facts; cleanup still attempts its own observer.
[[nodiscard]] auto publish_multipart_observation(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  std::uint32_t maximum_attempts, optional_yield y,
  std::stop_token cancellation_token = {}) noexcept
  -> std::expected<std::optional<rgw_bucket_dir_entry>, int>;

// Inventory publication uses the enumerated pool/namespace, not current placement.
// Validate its identity and actual pool before reading, fencing, or freezing metadata.
[[nodiscard]] auto publish_multipart_observation(
  const metadata_inventory_scope& source,
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  std::uint32_t maximum_attempts, optional_yield y,
  std::stop_token cancellation_token = {}) noexcept
  -> std::expected<std::optional<rgw_bucket_dir_entry>, int>;

// Consume a coherent Q/primary candidate. Settled cached rows need no I/O;
// Pending rows require settled publication of the same frozen facts, or a distinct
// acknowledgement of confirmed absence from their bound source. Topology/coverage
// remain the caller's obligation; this neither issues markers nor grants readiness.
[[nodiscard]] auto resolve_multipart_candidate(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, rgw_bucket_dir_entry candidate,
  std::uint32_t maximum_attempts, optional_yield y) noexcept
  -> std::expected<rgw_bucket_dir_entry, int>;

} // namespace rgw::multipart

#endif
