// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "rgw_common.h"
#include "rgw_zone_types.h"

#include <cstdint>
#include <expected>
#include <list>
#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace rgw::restore {

// These one-byte values and RestoreEntry's version-1 codec are persisted on disk.
enum class RGWRestoreStatus : std::uint8_t {
  None = 0,
  RestoreAlreadyInProgress = 1,
  CloudRestored = 2,
  RestoreFailed = 3
};

enum class RGWRestoreType : std::uint8_t {
  None = 0,
  Temporary = 1,
  Permanent = 2
};

constexpr std::string_view rgw_restore_status_dump(const RGWRestoreStatus value) noexcept
{
  switch (value) {
  case RGWRestoreStatus::None: return "None";
  case RGWRestoreStatus::RestoreAlreadyInProgress: return "RestoreAlreadyInProgress";
  case RGWRestoreStatus::CloudRestored: return "CloudRestored";
  case RGWRestoreStatus::RestoreFailed: return "RestoreFailed";
  }
  return {};
}

constexpr std::string_view rgw_restore_type_dump(const RGWRestoreType value) noexcept
{
  switch (value) {
  case RGWRestoreType::None: return "None";
  case RGWRestoreType::Temporary: return "Temporary";
  case RGWRestoreType::Permanent: return "Permanent";
  }
  return {};
}

// Private queue policy, including credentials. Never include it in public dumps.
struct restore_intent final {
  std::string attempt;
  bufferlist source_tag;
  RGWZoneGroupPlacementTier tier;
  rgw_obj source;
  rgw_placement_rule source_placement;
  std::string zonegroup_id;
  // V3 can reconcile publication without a live bucket instance or current policy.
  std::optional<rgw_raw_obj> completion_head;
  // V4 binds original admission and retains atomic publication evidence on the head.
  std::optional<std::uint64_t> source_epoch;
};

inline constexpr std::string_view restore_attempt_prefix = "restore.v2.";
inline constexpr char publication_prefix[] = RGW_ATTR_PREFIX "restore.publication.";

// Native facts survive head replacement until their prepared delivery is acknowledged.
struct publication_proof final
{
  rgw_raw_obj head;
  std::string publication;

public:
  void encode(buffer::list& encoded) const;
  void decode(buffer::list::const_iterator& input);

};
WRITE_CLASS_ENCODER(publication_proof)

bool publication_tombstone(std::uint64_t size,
                           const std::map<std::string, buffer::list>& attrs) noexcept;

auto publication_name(std::string_view attempt) -> std::string;
auto decode_publication_proof(const buffer::list& encoded)
  -> std::expected<publication_proof, int>;
auto retained_publication(const rgw_raw_obj& head, std::string_view attempt,
                          const std::map<std::string, buffer::list>& attrs)
  -> std::expected<std::optional<std::string>, int>;

// Native operation tags bind a phase and a unique index transaction to an attempt.
bool restore_attempt_tag_matches(std::string_view attempt, RGWRestoreStatus status,
                                  const bufferlist& tag);

/** Single Restore entry state */
struct RestoreEntry {
  rgw_bucket bucket;
  rgw_obj_key obj_key;
  std::optional<uint64_t> days;
  std::string zone_id; // or should it be zone name?
  RGWRestoreStatus status = RGWRestoreStatus::None;
  std::optional<restore_intent> intent;

  void encode(ceph::buffer::list& bl) const {
    // Each new intent protocol requires a capable worker, including on downgrade.
    const auto version = intent ? (intent->source_epoch ? 4 : intent->completion_head ? 3 : 2) : 1;
    ENCODE_START(version, version, bl);
    encode(bucket, bl);
    encode(obj_key, bl);
    encode(days, bl);
    encode(zone_id, bl);
    encode(status, bl);
    if (intent) {
      encode(intent->attempt, bl);
      encode(intent->source_tag, bl);
      encode(intent->tier, bl);
      encode(intent->source, bl);
      encode(intent->source_placement, bl);
      encode(intent->zonegroup_id, bl);
      if (intent->completion_head) {
        encode(*intent->completion_head, bl);
      }
      if (intent->source_epoch) {
        encode(*intent->source_epoch, bl);
      }
    }
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(bucket, bl);
    decode(obj_key, bl);
    decode(days, bl);
    decode(zone_id, bl);
    decode(status, bl);
    intent.reset();
    if (struct_v >= 2) {
      intent.emplace();
      decode(intent->attempt, bl);
      decode(intent->source_tag, bl);
      decode(intent->tier, bl);
      decode(intent->source, bl);
      decode(intent->source_placement, bl);
      decode(intent->zonegroup_id, bl);
      if (struct_v >= 3) {
        intent->completion_head.emplace();
        decode(*intent->completion_head, bl);
      }
      if (struct_v >= 4) {
        intent->source_epoch.emplace();
        decode(*intent->source_epoch, bl);
      }
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
  static void generate_test_instances(std::list<rgw::restore::RestoreEntry*>& l);
};
WRITE_CLASS_ENCODER(RestoreEntry)

// None means the original source can be admitted; an empty optional means stale.
auto restore_admission_status(const RestoreEntry& entry,
                              const std::map<std::string, bufferlist>& attrs)
  -> std::expected<std::optional<RGWRestoreStatus>, int>;

auto decode_restore_entry(const bufferlist& encoded) -> std::expected<RestoreEntry, int>;


// Missing status is None; malformed or unknown values remain a retained error.
std::expected<RGWRestoreStatus, int> read_restore_status(
  const std::map<std::string, bufferlist>& attrs);

bool is_temporary_restore(const std::map<std::string, bufferlist>& attrs);

std::optional<ceph::real_time> restore_expiration(
  ceph::real_time now, uint64_t days, int64_t debug_interval) noexcept;

void encode_restore_expiration(
  std::map<std::string, bufferlist>& attrs, ceph::real_time expiration, ceph::real_time now);


} // namespace rgw::restore
