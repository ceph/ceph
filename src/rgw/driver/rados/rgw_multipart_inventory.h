#ifndef CEPH_RGW_MULTIPART_INVENTORY_H
 #define CEPH_RGW_MULTIPART_INVENTORY_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include "rgw_pool_types.h"
#include "rgw_bucket_layout.h"
#include "services/svc_tier_rados.h"
#include "common/async/yield_context.h"

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;
struct rgw_rados_ref;
enum class cls_rgw_reshard_status : std::uint8_t;

namespace rgw::multipart {

// Physical maintenance scope, independent of public MPU markers and upload authority.
struct metadata_inventory_scope final
{
  std::string cluster;
  rgw_pool pool;
  std::int64_t pool_id = -1;
  std::string bucket_key;
  std::string prefix;

  bool operator==(const metadata_inventory_scope&) const = default;
};

struct metadata_inventory_position final
{
  metadata_inventory_scope source;
  std::string cursor;
};

struct metadata_inventory_page final
{
  metadata_inventory_scope source;
  std::vector<RGWMPObj> candidates;
  std::optional<std::string> next;
};

inline constexpr std::size_t maximum_metadata_inventory_sources = 128;
inline constexpr std::size_t maximum_metadata_inventory_control_bytes = 1 << 20;

enum class metadata_projection_pass : std::uint8_t {
  primary, reverse, epochs, complete, inventory, release, protect, protected_protocol, activate, active
};

enum struct metadata_index_mode : std::uint8_t { physical, source_protocol, ordered_v1 };

struct metadata_projection_shard final
{
  std::string object;
  std::uint64_t epoch = 0;
  bool admission_confirmed = false;
  std::optional<std::uint64_t> admission_precondition;
};

// Historical observations, not a simultaneous snapshot or a readiness certificate.
// Both directions of each shard use one actual native epoch; a final bounded pass
// checks the recorded epochs again. Any mutation requires a new inventory run.
struct metadata_projection_progress final
{
  std::int64_t pool_id = -1;
  std::string pool_namespace;
  std::vector<metadata_projection_shard> shards;
  std::uint32_t shard = 0;
  metadata_projection_pass pass = metadata_projection_pass::primary;
  std::string after;
  bool admission_required = false;

  [[nodiscard]] bool finished() const noexcept {
    return pass == metadata_projection_pass::complete || pass == metadata_projection_pass::protected_protocol ||
      pass == metadata_projection_pass::active;
  }
  [[nodiscard]] bool quiesced() const noexcept {
    return admission_required && pass != metadata_projection_pass::release &&
      !shards.empty() && std::ranges::all_of(shards, [](const auto& shard) {
        return shard.admission_confirmed;
      });
  }
};

// One immutable source manifest and its durable progress. The current source is
// first; historical sources follow in physical order. Finished means only that
// these declared sources were walked, not that writers drained or listing is ready.
struct metadata_inventory_run final
{
  rgw::bucket_index_layout_generation layout;
  std::vector<metadata_inventory_scope> sources;

  std::uint32_t source = 0;
  std::optional<std::string> cursor;
  std::optional<metadata_projection_progress> projection;

  [[nodiscard]] bool finished() const noexcept { return source == sources.size(); }

  void encode(ceph::buffer::list& output) const;
  void decode(ceph::buffer::list::const_iterator& input);
};
WRITE_CLASS_ENCODER(metadata_inventory_run)

// Read current shard barriers before publishing a reshard target. The caller
// holds the native reshard lease; shard-side guards still arbitrate later races.
// Native OMAP reads also recognize barriers without requiring a new CLS method.
// Success returns the strongest observed source-protocol floor across these shards.
[[nodiscard]] auto check_multipart_admission(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  optional_yield y) noexcept -> std::expected<metadata_index_mode, int>;

[[nodiscard]] auto multipart_upload_listing_mode(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  optional_yield y) noexcept -> std::expected<metadata_index_mode, int>;

// Native-only generation operations. Initialize the inherited monotonic floor
// before target publication and use the floor-aware source reshard entry point.
[[nodiscard]] int require_multipart_protocol(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const rgw::bucket_index_layout_generation& layout, metadata_index_mode mode, optional_yield y) noexcept;

[[nodiscard]] int set_multipart_resharding(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  cls_rgw_reshard_status status, optional_yield y) noexcept;

// Seal one audited shard at its actual index epoch. The resulting source-protocol
// floor survives release; it certifies no complete raw history, drain, or public readiness.
[[nodiscard]] auto protect_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Activate one audited shard at its actual native epoch. Install its source-protocol
// floor and ordered format together; both remain installed after admission release.
[[nodiscard]] auto activate_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Opt in before walking sources. Persist physical bindings before closing one
// shard's new source-intent/import/reshard admission per call. This is not RPC drain.
[[nodiscard]] auto quiesce_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Abandon this run before releasing one bound shard per call. Recovery opens the
// recorded physical pool/OIDs even if current layout/placement changed. A released
// run cannot advance or reacquire; a fresh run identity is required.
[[nodiscard]] auto release_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Administrative controls use an injective zone/bucket/run name in a dedicated
// namespace of the native domain-root pool. A new run never overwrites an old one.
[[nodiscard]] auto metadata_inventory_control_object(
  std::string_view zone, const RGWBucketInfo& bucket, std::uint64_t run) noexcept
  -> std::expected<std::string, int>;

[[nodiscard]] int open_metadata_inventory_control(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  std::uint64_t run, rgw_rados_ref& control) noexcept;

// Resolve the current source without enumerating it. Historical declarations use
// the same complete scope shape, including their expected physical pool identity.
[[nodiscard]] auto describe_metadata_inventory_source(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket) noexcept
  -> std::expected<metadata_inventory_scope, int>;

// Bound raw visits before filtering. An empty page may still have a continuation.
// Cooperative cancellation is checked around synchronous native I/O pages.
// Candidates require metadata verification; this is no coverage or liveness proof.
// An explicit source may name historical placement; otherwise use current placement.
[[nodiscard]] auto read_metadata_inventory(
  std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  std::optional<std::reference_wrapper<const metadata_inventory_position>> position,
  std::uint32_t maximum_visits, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_page, int>;

// The control reference names a dedicated caller-owned object for this run.
// Begin is idempotent for the same manifest and never resets existing progress.
// Callers supply a refreshed, stable bucket-layout observation on every operation.
[[nodiscard]] auto begin_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, std::span<const metadata_inventory_scope> historical,
  optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// After the source walk, compose the existing primary-to-Q and Q-to-primary CLS
// checks, one bounded scan page or group of final version checks per call, then
// CAS the same control record. maximum_visits bounds either kind of work.
// This covers the stable current index generation only. Retained/target generation
// admission and actual old-writer/RPC drain remain separate activation obligations.
[[nodiscard]] auto advance_metadata_projection(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, std::uint32_t maximum_visits, std::uint32_t maximum_bytes,
  optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

[[nodiscard]] auto inspect_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Backfill one bounded page, then compare-and-swap its progress using the control
// object's actual read version. Unknown commit outcomes require rereading this run.
[[nodiscard]] auto advance_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, std::uint32_t maximum_visits, std::uint32_t maximum_attempts,
  optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_run, int>;

// Settle every candidate against the enumerated source before returning its continuation.
// Preserve usable primary index times; missing primaries use metadata observations.
// Errors/cancellation return no next position, even after earlier durable effects.
// A completed page proves neither old-writer drain nor generation readiness.
[[nodiscard]] auto backfill_metadata_inventory(
  std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  std::optional<std::reference_wrapper<const metadata_inventory_position>> position,
  std::uint32_t maximum_visits, std::uint32_t maximum_attempts,
  optional_yield y, std::stop_token cancellation_token = {}) noexcept
  -> std::expected<metadata_inventory_page, int>;

} // namespace rgw::multipart

#endif
