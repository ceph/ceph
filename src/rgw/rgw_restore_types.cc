// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_restore_types.h"

#include "common/Formatter.h"
#include "common/ceph_json.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <utility>

namespace rgw::restore {

namespace {

bool valid_intent(const restore_intent& intent)
{
  return intent.attempt.starts_with(restore_attempt_prefix) &&
         intent.attempt.size() == restore_attempt_prefix.size() + 32 &&
         intent.attempt.find('\0') == std::string::npos &&
         intent.source_tag.length() > 0 &&
         !intent.source_tag.to_str().starts_with(intent.attempt + ".") &&
         intent.tier.is_tier_type_s3() && !intent.source.bucket.name.empty() &&
         !intent.source.key.name.empty() && !intent.zonegroup_id.empty() &&
         (!intent.completion_head || (!intent.completion_head->empty() &&
           !intent.completion_head->pool.empty())) &&
         (!intent.source_epoch || (intent.completion_head && 0 < *intent.source_epoch));
}

} // anonymous namespace

void publication_proof::encode(buffer::list& encoded) const
{
  ENCODE_START(1, 1, encoded);
  encode(head, encoded);
  encode(publication, encoded);
  ENCODE_FINISH(encoded);
}

void publication_proof::decode(buffer::list::const_iterator& input)
{
  DECODE_START(1, input);
  decode(head, input);
  decode(publication, input);
  DECODE_FINISH(input);
}

bool publication_tombstone(const std::uint64_t size,
                           const std::map<std::string, buffer::list>& attrs) noexcept
{
  return 0 == size && !attrs.empty() && std::ranges::all_of(attrs, [](const auto& attr) {
    return attr.first.starts_with(publication_prefix);
  });
}

auto publication_name(const std::string_view attempt) -> std::string
{
  return std::string {publication_prefix} + std::string {attempt};
}

auto decode_publication_proof(const buffer::list& encoded)
  -> std::expected<publication_proof, int>
try
 {
  publication_proof proof;
  auto input = encoded.cbegin();
  decode(proof, input);
  if (!input.end() || proof.head.empty() || proof.head.pool.empty() ||
      proof.publication.empty() || proof.publication.contains('\0')) {
    return std::unexpected(-EIO);
  }
  return proof;
 }
catch (const buffer::error&)
 {
  return std::unexpected(-EIO);
 }

auto retained_publication(const rgw_raw_obj& head, const std::string_view attempt,
                          const std::map<std::string, buffer::list>& attrs)
  -> std::expected<std::optional<std::string>, int>
{
  const auto found = attrs.find(publication_name(attempt));
  if (std::end(attrs) == found) {
    return std::optional<std::string> {};
  }
  const auto proof = decode_publication_proof(found->second);
  if (!proof || proof->head != head) {
    return std::unexpected(-EIO);
  }
  buffer::list tag;
  tag.append(proof->publication);
  tag.append('\0');
  if (!restore_attempt_tag_matches(attempt, RGWRestoreStatus::CloudRestored, tag)) {
    return std::unexpected(-EIO);
  }
  return proof->publication;
}

bool restore_attempt_tag_matches(const std::string_view attempt, const RGWRestoreStatus status,
                                  const bufferlist& tag)
{
  std::string_view phase;
  if (status == RGWRestoreStatus::RestoreAlreadyInProgress) {
    phase = ".pending.";
  }
  if (status == RGWRestoreStatus::CloudRestored) {
    phase = ".restored.";
  }
  if (phase.empty()) {
    return false;
  }
  const auto value = tag.to_str();
  return value.size() == attempt.size() + phase.size() + 33 && value.ends_with('\0') &&
         value.find('\0') == value.size() - 1 && value.starts_with(attempt) &&
         std::string_view {value}.substr(attempt.size()).starts_with(phase);
}

auto restore_admission_status(const RestoreEntry& entry,
                              const std::map<std::string, bufferlist>& attrs)
  -> std::expected<std::optional<RGWRestoreStatus>, int>
{
  if (!entry.intent || !valid_intent(*entry.intent) || entry.bucket.bucket_id.empty() ||
      entry.obj_key.name.empty() || (entry.days && *entry.days == 0)) {
    return std::unexpected(-EINVAL);
  }
  const auto tag = attrs.find(RGW_ATTR_ID_TAG);
  if (tag == attrs.end()) {
    return std::optional<RGWRestoreStatus> {};
  }
  const bool original = tag->second == entry.intent->source_tag;
  const bool pending = restore_attempt_tag_matches(
    entry.intent->attempt, RGWRestoreStatus::RestoreAlreadyInProgress, tag->second);
  const bool published = restore_attempt_tag_matches(
    entry.intent->attempt, RGWRestoreStatus::CloudRestored, tag->second);
  const bool admitted = pending || published;
  if (!original && !admitted) {
    return std::optional<RGWRestoreStatus> {};
  }
  const auto status = read_restore_status(attrs);
  if (!status) {
    return std::unexpected(status.error());
  }
  if (original) {
    if (*status == RGWRestoreStatus::None || *status == RGWRestoreStatus::RestoreFailed) {
      return RGWRestoreStatus::None;
    }
    return std::unexpected(-EAGAIN);
  }
  if ((pending && *status != RGWRestoreStatus::RestoreAlreadyInProgress) ||
      (published && *status != RGWRestoreStatus::CloudRestored)) {
    return std::unexpected(-EIO);
  }
  return *status;
}

auto decode_restore_entry(const bufferlist& encoded) -> std::expected<RestoreEntry, int>
{
  try
   {
    RestoreEntry entry;
    auto input = encoded.cbegin();
    decode(entry, input);
    if (!input.end() || rgw_restore_status_dump(entry.status).empty() ||
        (entry.intent && (!valid_intent(*entry.intent) || entry.bucket.bucket_id.empty() ||
          entry.obj_key.name.empty() || (entry.days && *entry.days == 0)))) {
      return std::unexpected(-EIO);
    }
    return entry;
   }
  catch (const buffer::error&)
   {
    return std::unexpected(-EIO);
   }
}

void RestoreEntry::dump(Formatter *f) const
{
  encode_json("Bucket", bucket, f);
  encode_json("Object", obj_key, f);
  encode_json("Days", days.value_or(0), f);
  encode_json("Zone_id", zone_id, f);
  encode_json("Status", static_cast<int>(status), f);
}

void RestoreEntry::decode_json(JSONObj *obj)
{
  // JSON is the public status projection, not a recoverable private queue record.
  intent.reset();
  JSONDecoder::decode_json("Bucket", bucket, obj);
  JSONDecoder::decode_json("Object", obj_key, obj);
  JSONDecoder::decode_json("Days", days, obj);
  JSONDecoder::decode_json("Zone_id", zone_id, obj);
  int st;
  JSONDecoder::decode_json("Status", st, obj);
  status = static_cast<RGWRestoreStatus>(st);
}

void RestoreEntry::generate_test_instances(std::list<RestoreEntry*>& l)
{
  auto p = new RestoreEntry;
  rgw_bucket bk("tenant1", "bucket1");
  rgw_obj_key obj("object1");
  rgw_obj_key obj2("object2");
  uint64_t days1 = 3;
  std::optional<uint64_t> days;
  std::string zone_id = "zone1";
  RGWRestoreStatus status = RGWRestoreStatus::RestoreAlreadyInProgress;

  p->bucket = bk;
  p->obj_key = obj;
  p->zone_id = zone_id;
  p->days = days;
  p->status = status;
  l.push_back(p);

  p = new RestoreEntry;
  days = days1;
  status = RGWRestoreStatus::CloudRestored;
  p->bucket = bk;
  p->obj_key = obj2;
  p->zone_id = zone_id;
  p->days = days;
  p->status = status;
  l.push_back(p);

  l.push_back(new RestoreEntry);
}

std::expected<RGWRestoreStatus, int> read_restore_status(
  const std::map<std::string, bufferlist>& attrs)
{
  const auto found = attrs.find(RGW_ATTR_RESTORE_STATUS);
  if (found == attrs.end()) {
    return RGWRestoreStatus::None;
  }
  try
   {
    auto input = found->second.cbegin();
    RGWRestoreStatus value;
    ceph::decode(value, input);
    if (!input.end() || rgw_restore_status_dump(value).empty()) {
      return std::unexpected(-EIO);
    }
    return value;
   }
  catch (const buffer::error&)
   {
    return std::unexpected(-EIO);
   }
}

bool is_temporary_restore(const std::map<std::string, bufferlist>& attrs)
{
  const auto found = attrs.find(RGW_ATTR_RESTORE_TYPE);
  if (found == attrs.end()) {
    return false;
  }
  RGWRestoreType type;
  auto input = found->second.cbegin();
  ceph::decode(type, input);
  return type == RGWRestoreType::Temporary;
}

std::optional<ceph::real_time> restore_expiration(
  const ceph::real_time now, const uint64_t days, const int64_t debug_interval) noexcept
{
  const auto interval = debug_interval > 0 ? static_cast<uint64_t>(debug_interval) : 86400;
  // Attribute timestamps use Ceph's uint32_t-seconds wire representation.
  const auto limit = ceph::real_time {std::chrono::seconds {UINT32_MAX}};
  if (now > limit) {
    return std::nullopt;
  }
  const auto remaining = std::chrono::duration_cast<std::chrono::seconds>(
    limit - now).count();
  if (0 == days || days > static_cast<uint64_t>(remaining) / interval) {
    return std::nullopt;
  }

  return now + std::chrono::seconds {days * interval};
}

void encode_restore_expiration(std::map<std::string, bufferlist>& attrs, const ceph::real_time expiration,
                               const ceph::real_time now)
{
  bufferlist expiry;
  encode(expiration, expiry);
  attrs[RGW_ATTR_RESTORE_EXPIRY_DATE] = attrs[RGW_ATTR_DELETE_AT] = std::move(expiry);
  bufferlist modified;
  encode(now, modified);
  attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(modified);
}


} // namespace rgw::restore
