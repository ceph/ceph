// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_restore_events.h"

#include "common/dout_fmt.h"
#include "rgw_bucket.h"
#include "rgw_rados.h"
#include "rgw_tools.h"

#include <array>
#include <cerrno>
#include <map>
#include <string>
#include <utility>

namespace rgw::restore {
namespace {

constexpr auto state_attribute = "restore.event.state";
constexpr auto publication_attribute = "restore.event.publication";
constexpr auto head_attribute = "restore.event.head";
constexpr auto object_attribute = "restore.event.object";
constexpr auto pending = "pending";
constexpr auto published = "published";
constexpr auto acknowledged = "acknowledged";
constexpr auto cancelled = "cancelled";

auto journal_name(const RestoreEntry& entry) -> std::string
{
  return "restore.event." + entry.intent->attempt;
}

auto bytes(const std::string_view value) -> buffer::list
{
  buffer::list result;
  result.append(value);
  return result;
}

struct journal_snapshot final {
  std::string state;
  std::string publication;
  std::map<std::string, buffer::list> candidates;
  std::optional<rgw_raw_obj> head;
  std::optional<rgw_obj> object;
};

auto read_journal(const DoutPrefixProvider& dpp, RGWRados& store,
                   const std::string& oid, const std::string& candidate, optional_yield y)
  -> std::expected<journal_snapshot, int>
{
  std::map<std::string, buffer::list> attrs;
  journal_snapshot snapshot;
  librados::ObjectReadOperation op;
  op.getxattrs(&attrs, nullptr);
  if (!candidate.empty()) {
    op.omap_get_vals_by_keys({candidate}, &snapshot.candidates, nullptr);
  }
  const int ret = rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return std::unexpected(ret);
  }
  if (const auto state = attrs.find(state_attribute); state != attrs.end()) {
    snapshot.state = state->second.to_str();
  }
  if (const auto tag = attrs.find(publication_attribute); tag != attrs.end()) {
    snapshot.publication = tag->second.to_str();
  }
  if (const auto head = attrs.find(head_attribute); head != attrs.end()) {
    try
     {
      auto input = head->second.cbegin();
      snapshot.head.emplace();
      decode(*snapshot.head, input);
      if (!input.end() || snapshot.head->empty() || snapshot.head->pool.empty()) {
        return std::unexpected(-EIO);
      }
      const auto object = attrs.find(object_attribute);
      if (object == attrs.end()) {
        return std::unexpected(-EIO);
      }
      input = object->second.cbegin();
      snapshot.object.emplace();
      decode(*snapshot.object, input);
      if (!input.end() || snapshot.object->empty() || snapshot.object->bucket.bucket_id.empty()) {
        return std::unexpected(-EIO);
      }
     }
    catch (const buffer::error&)
     {
      return std::unexpected(-EIO);
     }
  }
  if ((snapshot.state != pending && snapshot.state != published &&
       snapshot.state != acknowledged && snapshot.state != cancelled) ||
      (snapshot.state == published && snapshot.publication.empty())) {
    return std::unexpected(-EIO);
  }
  return snapshot;
}

// A receipt is removed only after delivery acknowledgement and head-proof removal.
// The version assertion also protects an empty proof-only head from a racing PUT.
int retire_proof(const DoutPrefixProvider& dpp, RGWRados& store, rgw_raw_obj head,
                  rgw_obj object,
                  const std::string_view attempt, const std::string& publication,
                  optional_yield y)
{
  uint64_t size = 0;
  uint64_t epoch = 0;
  ceph::real_time mtime;
  std::map<std::string, buffer::list> attrs;
  const int ret = store.raw_obj_stat(
    &dpp, head, &size, &mtime, &epoch, &attrs, nullptr, nullptr, y);
  if (ret == -ENOENT) {
    return 0;
  }
  if (ret < 0) {
    return ret;
  }
  const auto retained = retained_publication(head, attempt, attrs);
  if (!retained) {
    return retained.error();
  }
  if (!retained->has_value()) {
    return 0;
  }
  if (**retained != publication) {
    return -EIO;
  }
  const auto name = publication_name(attempt);
  if (attrs.contains(RGW_ATTR_ETAG)) {
    // A live head must advance its native index/outbox witness together with
    // the xattr mutation. Raw removal would strand an asserted HEAD projection.
    RGWBucketInfo bucket;
    const int loaded = store.ctl.bucket->read_bucket_instance_info(
      object.bucket, &bucket, y, &dpp);
    if (loaded < 0 && loaded != -ENOENT) {
      return loaded;
    }
    if (loaded >= 0) {
      if (object.key.have_null_instance()) {
        object.key.instance.clear();
      }
      rgw_raw_obj current;
      if (!store.obj_to_raw(bucket.placement_rule, object, &current) || current != head) {
        return -ESTALE;
      }
      RGWObjectCtx context {nullptr};
      context.set_atomic(object, true);
      RGWObjState* state = nullptr;
      if (const int observed = store.get_obj_state(
            &dpp, &context, bucket, object, &state, nullptr, false, y); observed < 0) {
        return observed;
      }
      if (!state->exists || !state->attrset.contains(RGW_ATTR_ETAG)) {
        return -EAGAIN; // Reobserve a concurrent deletion as a logical tombstone.
      }
      const auto status = read_restore_status(state->attrset);
      if (!status) {
        return status.error();
      }
      if (*status == RGWRestoreStatus::RestoreAlreadyInProgress) {
        return -EAGAIN; // Keep a newer accepted attempt's Pending ownership intact.
      }
      const auto proof = retained_publication(head, attempt, state->attrset);
      if (!proof) {
        return proof.error();
      }
      if (!proof->has_value()) {
        return 0;
      }
      if (**proof != publication) {
        return -EIO;
      }
      std::map<std::string, buffer::list> changed;
      std::map<std::string, buffer::list> removed {{name, state->attrset.at(name)}};
      const auto tag = gen_rand_alphanumeric(store.ctx(), 32);
      return store.set_attrs(&dpp, &context, bucket, object, changed, &removed,
                             y, false, ceph::real_clock::zero(), tag);
    }
    // A deleted bucket has no live index or catalog authority to update.
  }
  rgw_rados_ref ref;
  if (const int opened = store.get_raw_obj_ref(&dpp, head, &ref); opened < 0) {
    return opened;
  }
  librados::ObjectWriteOperation op;
  op.cmpxattr(name.c_str(), LIBRADOS_CMPXATTR_OP_EQ, attrs.at(name));
  op.assert_version(epoch);
  auto native_mtime = ceph::real_clock::to_timespec(mtime);
  op.mtime2(&native_mtime);
  if (publication_tombstone(size, attrs) && 1 == attrs.size()) {
    op.remove();
  }
  if (!publication_tombstone(size, attrs) || 1 != attrs.size()) {
    op.rmxattr(name.c_str());
  }
  const int removed = rgw_rados_operate(&dpp, ref.ioctx, head.oid, std::move(op), y);
  return removed == -ENOENT ? 0 : removed;
}

int retire_journal(const DoutPrefixProvider& dpp, RGWRados& store,
                    const std::string& oid, const journal_snapshot& snapshot,
                    const std::string_view attempt, optional_yield y)
{
  if (!snapshot.head) {
    return 0; // Older protocols require their compact receipt indefinitely.
  }
  if (snapshot.state == acknowledged) {
    if (snapshot.publication.empty() || !snapshot.object) {
      return -EIO;
    }
    if (const int ret = retire_proof(dpp, store, *snapshot.head, *snapshot.object, attempt,
                                      snapshot.publication, y); ret < 0) {
      return ret;
    }
  }
  if (snapshot.state != acknowledged && snapshot.state != cancelled) {
    return -EINVAL;
  }
  librados::ObjectWriteOperation op;
  op.cmpxattr(state_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(snapshot.state));
  if (!snapshot.publication.empty()) {
    op.cmpxattr(publication_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(snapshot.publication));
  }
  op.remove();
  const int ret = rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), oid, std::move(op), y);
  return ret == -ENOENT ? 0 : ret;
}

int cancel_journal(const DoutPrefixProvider& dpp, RGWRados& store,
                    const std::string& oid, const journal_snapshot* snapshot,
                    const std::optional<rgw_raw_obj>& head,
                    const std::optional<rgw_obj>& object, optional_yield y)
{
  if (head.has_value() != object.has_value()) {
    return -EINVAL;
  }
  librados::ObjectWriteOperation op;
  if (snapshot) {
    op.cmpxattr(state_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(pending));
  }
  if (!snapshot) {
    op.create(true);
  }
  op.setxattr(state_attribute, bytes(cancelled));
  if (head) {
    buffer::list encoded;
    encode(*head, encoded);
    op.setxattr(head_attribute, encoded);
    encoded.clear();
    encode(*object, encoded);
    op.setxattr(object_attribute, encoded);
  }
  op.omap_clear();
  return rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), oid, std::move(op), y);
}

// Native event codecs retain the payload and route, including credentials, privately.
auto decode_candidate(const RestoreEntry& entry, const buffer::list& value)
  -> std::expected<std::vector<notify::prepared_event>, int>
{
  try
   {
    auto input = value.cbegin();
    rgw_bucket bucket;
    rgw_obj_key key;
    std::string attempt;
    std::vector<notify::prepared_event> events;
    DECODE_START(1, input);
    decode(bucket, input);
    decode(key, input);
    decode(attempt, input);
    decode(events, input);
    DECODE_FINISH(input);
    if (!input.end() || bucket != entry.bucket || key != entry.obj_key ||
        attempt != entry.intent->attempt) {
      return std::unexpected(-EIO);
    }
    return events;
   }
  catch (const buffer::error&)
   {
    return std::unexpected(-EIO);
   }
}

int replay_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                       RestoreEntry& entry, const std::string& publication, optional_yield y)
{
  auto snapshot = read_journal(dpp, store, journal_name(entry), publication, y);
  if (!snapshot) {
    return snapshot.error();
  }
  if (snapshot->state == acknowledged) {
    entry.status = RGWRestoreStatus::CloudRestored;
    return retire_journal(dpp, store, journal_name(entry), *snapshot,
                           entry.intent->attempt, y);
  }
  if (snapshot->state != published || snapshot->publication != publication) {
    return -EIO;
  }
  const auto candidate = snapshot->candidates.find(publication);
  if (candidate == snapshot->candidates.end()) {
    return -EIO;
  }
  const auto events = decode_candidate(entry, candidate->second);
  if (!events) {
    return events.error();
  }
  // Data publication is complete even when an event destination remains unavailable.
  entry.status = RGWRestoreStatus::CloudRestored;
  for (const auto& event : *events) {
    if (const int ret = notify::publish_commit(store, event, dpp, y); ret < 0) {
      return ret;
    }
  }
  librados::ObjectWriteOperation op;
  op.cmpxattr(state_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(published));
  op.cmpxattr(publication_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(publication));
  op.setxattr(state_attribute, bytes(acknowledged));
  op.omap_clear();
  const int ret = rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), journal_name(entry), std::move(op), y);
  if (ret < 0) {
    return ret;
  }
  snapshot->state = acknowledged;
  return retire_journal(dpp, store, journal_name(entry), *snapshot, entry.intent->attempt, y);
}

} // anonymous namespace

int prepare_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        const completion_delivery& delivery, const std::string& publication,
                        const uint64_t size, const ceph::real_time& mtime,
                        const std::string& etag, const std::string& version, optional_yield y)
{
  const auto& entry = delivery.entry;
  const std::array types {notify::ObjectRestoreCompleted};
  const auto events = notify::prepare_events(delivery.notification, types, size, mtime, etag, version);
  if (!events) {
    return events.error();
  }
  buffer::list value;
  ENCODE_START(1, 1, value);
  encode(entry.bucket, value);
  encode(entry.obj_key, value);
  encode(entry.intent->attempt, value);
  encode(*events, value);
  ENCODE_FINISH(value);
  const std::map<std::string, buffer::list> candidate {{publication, std::move(value)}};
  librados::ObjectWriteOperation create;
  create.create(true);
  create.setxattr(state_attribute, bytes(pending));
  if (entry.intent->source_epoch) {
    buffer::list head;
    encode(*entry.intent->completion_head, head);
    create.setxattr(head_attribute, head);
    head.clear();
    encode(rgw_obj {entry.bucket, entry.obj_key}, head);
    create.setxattr(object_attribute, head);
  }
  create.omap_set(candidate);
  const int ret = rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), journal_name(entry), std::move(create), y);
  if (ret != -EEXIST) {
    return ret;
  }
  librados::ObjectWriteOperation append;
  append.cmpxattr(state_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(pending));
  append.omap_set(candidate);
  return rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), journal_name(entry), std::move(append), y);
}

int confirm_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        const RestoreEntry& entry, const std::string& publication,
                        optional_yield y)
{
  const auto snapshot = read_journal(dpp, store, journal_name(entry), publication, y);
  if (!snapshot) {
    return snapshot.error();
  }
  if (snapshot->state == acknowledged) {
    return 0;
  }
  if (snapshot->state == published) {
    return snapshot->publication == publication ? 0 : -EIO;
  }
  if (snapshot->state != pending || !snapshot->candidates.contains(publication)) {
    return -EIO;
  }
  librados::ObjectWriteOperation op;
  op.cmpxattr(state_attribute, LIBRADOS_CMPXATTR_OP_EQ, bytes(pending));
  op.setxattr(state_attribute, bytes(published));
  op.setxattr(publication_attribute, bytes(publication));
  return rgw_rados_operate(
    &dpp, *store.get_restore_pool_ctx(), journal_name(entry), std::move(op), y);
}

int process_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        RestoreEntry& entry, bool& needs_fetch, optional_yield y)
{
  needs_fetch = false;
  const auto oid = journal_name(entry);
  const auto snapshot = read_journal(dpp, store, oid, {}, y);
  const bool journal_failed = !snapshot && snapshot.error() != -ENOENT;
  if (journal_failed && !entry.intent->source_epoch) {
    return snapshot.error();
  }
  if (snapshot && entry.intent->source_epoch &&
      (snapshot->head != entry.intent->completion_head || !snapshot->object ||
       snapshot->object->bucket != entry.bucket || snapshot->object->key != entry.obj_key)) {
    return -EIO;
  }
  if (snapshot && snapshot->state == acknowledged) {
    entry.status = RGWRestoreStatus::CloudRestored;
    return retire_journal(dpp, store, oid, *snapshot, entry.intent->attempt, y);
  }
  if (snapshot && snapshot->state == cancelled) {
    entry.status = RGWRestoreStatus::None;
    return retire_journal(dpp, store, oid, *snapshot, entry.intent->attempt, y);
  }
  if (snapshot && snapshot->state == published) {
    return replay_completion(dpp, store, entry, snapshot->publication, y);
  }

  auto head = *entry.intent->completion_head;
  uint64_t epoch = 0;
  std::map<std::string, buffer::list> attrs;
  const int observed = store.raw_obj_stat(
    &dpp, head, nullptr, nullptr, &epoch, &attrs, nullptr, nullptr, y);
  if (observed < 0 && observed != -ENOENT) {
    return observed;
  }
  if (entry.intent->source_epoch) {
    const auto retained = retained_publication(head, entry.intent->attempt, attrs);
    if (!retained) {
      return retained.error();
    }
    if (retained->has_value()) {
      // The atomic head proof establishes completed data independently of the
      // notification journal's availability or its next confirmation ACK.
      entry.status = RGWRestoreStatus::CloudRestored;
      if (journal_failed) {
        return snapshot.error();
      }
      if (const int ret = confirm_completion(dpp, store, entry, **retained, y); ret < 0) {
        return ret;
      }
      return replay_completion(dpp, store, entry, **retained, y);
    }
  }
  if (journal_failed) {
    return snapshot.error();
  }
  const auto status = restore_admission_status(entry, attrs);
  if (!status) {
    return status.error();
  }
  if (*status && **status == RGWRestoreStatus::CloudRestored) {
    if (entry.intent->source_epoch) {
      // V4 publishes a proof atomically. Its absence after publication is possible
      // only after acknowledged cleanup; a late worker must not deliver again.
      if (snapshot) {
        return -EIO;
      }
      entry.status = RGWRestoreStatus::CloudRestored;
      return 0;
    }
    const auto& tag = attrs.at(RGW_ATTR_ID_TAG);
    auto publication = tag.to_str();
    publication.pop_back(); // Native ID_TAG attributes have one trailing NUL.
    entry.status = RGWRestoreStatus::CloudRestored;
    if (const int ret = confirm_completion(dpp, store, entry, publication, y); ret < 0) {
      return ret;
    }
    return replay_completion(dpp, store, entry, publication, y);
  }
  if (*status && (!entry.intent->source_epoch ||
       **status != RGWRestoreStatus::None || epoch == *entry.intent->source_epoch)) {
    needs_fetch = true;
    return 0;
  }
  if (snapshot && !entry.intent->source_epoch) {
    // A candidate may have published before the head was replaced. Keep the evidence.
    ldpp_dout_fmt(&dpp, 5, "Restore publication remains unresolved for {}/{} (attempt {})",
                  entry.bucket.name, entry.obj_key.name, entry.intent->attempt);
    entry.status = RGWRestoreStatus::RestoreAlreadyInProgress;
    return 0;
  }
  const int ret = cancel_journal(dpp, store, oid, snapshot ? &*snapshot : nullptr,
    entry.intent->source_epoch ? entry.intent->completion_head : std::nullopt,
    entry.intent->source_epoch ? std::optional {rgw_obj {entry.bucket, entry.obj_key}} : std::nullopt, y);
  if (ret < 0) {
    // EEXIST means a concurrent worker prepared a candidate; a fresh pass reconciles it.
    return ret;
  }
  entry.status = RGWRestoreStatus::None;
  return 0;
}

int reap_completions(const DoutPrefixProvider& dpp, RGWRados& store,
                      std::string& cursor, optional_yield y)
{
  // This bounded scan runs only on the dedicated native Restore worker. Late
  // workers may recreate a pending journal after its FIFO record was retired.
  auto& pool = *store.get_restore_pool_ctx();
  auto position = pool.object_list_begin();
  if (!cursor.empty() && !position.from_str(cursor)) {
    return -EIO;
  }
  std::vector<librados::ObjectItem> objects;
  librados::ObjectCursor next;
  if (const int ret = pool.object_list(position, pool.object_list_end(), 128, {},
                                       &objects, &next); ret < 0) {
    return ret;
  }
  cursor = pool.object_list_is_end(next) ? std::string {} : next.to_str();
  int result = 0;
  for (const auto& object : objects) {
    constexpr std::string_view prefix = "restore.event.";
    if (!object.oid.starts_with(prefix)) {
      continue;
    }
    const auto snapshot = read_journal(dpp, store, object.oid, {}, y);
    if (!snapshot) {
      if (snapshot.error() != -ENOENT) {
        result = snapshot.error();
      }
      continue;
    }
    if (!snapshot->head || snapshot->state == published) {
      continue;
    }
    const auto attempt = std::string_view {object.oid}.substr(prefix.size());
    if (snapshot->state == acknowledged || snapshot->state == cancelled) {
      const int ret = retire_journal(dpp, store, object.oid, *snapshot, attempt, y);
      if (ret < 0) {
        result = ret;
      }
      continue;
    }
    auto head = *snapshot->head;
    std::map<std::string, buffer::list> attrs;
    const int observed = store.raw_obj_stat(
      &dpp, head, nullptr, nullptr, nullptr, &attrs, nullptr, nullptr, y);
    if (observed < 0 && observed != -ENOENT) {
      result = observed;
      continue;
    }
    const auto proof = retained_publication(head, attempt, attrs);
    if (!proof) {
      result = proof.error();
      continue;
    }
    const auto tag = attrs.find(RGW_ATTR_ID_TAG);
    if (proof->has_value() || (tag != attrs.end() && restore_attempt_tag_matches(
          attempt, RGWRestoreStatus::RestoreAlreadyInProgress, tag->second))) {
      continue;
    }
    // No retained publication and no pending owner: every stale data publication
    // is fenced by its physical head version, including a replaced source tag.
    const int ret = cancel_journal(
      dpp, store, object.oid, &*snapshot, snapshot->head, snapshot->object, y);
    if (ret < 0 && ret != -ENOENT && ret != -ECANCELED) {
      result = ret;
    }
  }
  return result;
}

} // namespace rgw::restore
