// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RGW_RESTORE_RADOS_H
#define CEPH_RGW_RESTORE_RADOS_H

#include "rgw_restore_types.h"

#include <cstdint>
#include <functional>
#include <optional>

class RGWRados;
class RGWObjectCtx;
struct RGWZoneGroupPlacementTier;
class RGWZoneGroup;

namespace rgw::restore {

struct completion_delivery;

// Borrow the configured tier; no SAL placement handle or copied configuration is required.
auto cloud_tier_for(const RGWZoneGroup& zonegroup, rgw_placement_rule placement,
                    const std::map<std::string, bufferlist>& attrs)
  -> std::expected<std::reference_wrapper<const RGWZoneGroupPlacementTier>, int>;

// The selected local target is borrowed; its context supplies the native observation.
struct object_target final {
  RGWBucketInfo& bucket;
  RGWObjectCtx& context;
  const rgw_obj_key& key;
  const restore_intent *intent = nullptr;
  const completion_delivery *completion = nullptr;
};

auto make_restore_intent(CephContext& cct, const RGWZoneGroup& zonegroup,
                         const RGWBucketInfo& bucket, const rgw_obj_key& key,
                         const std::map<std::string, bufferlist>& attrs,
                         const RGWZoneGroupPlacementTier& tier)
  -> std::expected<restore_intent, int>;

auto make_restore_intent(const DoutPrefixProvider& dpp, RGWRados& store,
                         const RGWZoneGroup& zonegroup,
                         const RGWBucketInfo& bucket, const rgw_obj_key& key,
                         const std::map<std::string, bufferlist>& attrs,
                         const RGWZoneGroupPlacementTier& tier, optional_yield y)
  -> std::expected<restore_intent, int>;

// Bind native tier configuration to a remote source, then publish through the
// existing atomic backend. An error does not establish whether publication committed.
int restore_object(const DoutPrefixProvider *dpp, RGWRados& store,
                    const RGWZoneGroupPlacementTier& tier, object_target target,
                    std::optional<std::uint64_t> days, bool& in_progress,
                    std::uint64_t& size, optional_yield y);

int process_restore_entry(const DoutPrefixProvider *dpp, RGWRados& store,
                          RGWObjectCtx& context, RestoreEntry& entry, optional_yield y);

// The durable queue append must be acknowledged before a frontend calls admission.
int admit_restore_entry(const DoutPrefixProvider *dpp, RGWRados& store,
                        RGWBucketInfo& bucket, RestoreEntry& entry, optional_yield y);

} // namespace rgw::restore

#endif
