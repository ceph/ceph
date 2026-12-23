// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/ec_read_reply.h"

#include "common/dout.h"
#include "crimson/common/log.h"
#include "osd/osd_types_fmt.h"

SET_SUBSYS(osd);

namespace crimson::osd {

void merge_ec_sub_read_reply(
  const ECUtil::stripe_info_t &sinfo,
  ECSubReadReply &mop,
  std::map<hobject_t, ECCommon::read_request_t> &to_read,
  std::map<hobject_t, ECCommon::read_result_t> &complete_map,
  const DoutPrefixProvider &dpp)
{
  LOG_PREFIX(merge_ec_sub_read_reply);
  const auto& from = mop.from;
  // In a pool over several zones, absolute shard s is relative shard
  // s % (k + m) of zone s / (k + m). The read pipeline plans and gathers
  // reads by relative shard (shard_reads, buffers_read,
  // processed_read_requests and zeros_for_decode are sized k + m); only
  // errors keep the absolute pg_shard_t. As the classic
  // ECBackend::handle_sub_read_reply().
  const shard_id_t from_rel_shard = sinfo.get_rel_shard(from.shard);
  // 1. data
  for (auto& [obj, offset_buffer_map] : mop.buffers_read) {
    // if attribute error we better not have sent a buffer
    assert(!mop.errors.contains(obj));
    if (!to_read.contains(obj)) {
      // We canceled this read! @see filter_read_op
      DEBUGDPP("tid={} hoid={} to_read skipping", dpp, mop.tid, obj);
      continue;
    }
    if (!complete_map.contains(obj)) {
      complete_map.emplace(obj, &sinfo);
    }
    auto &buffers_read = complete_map.at(obj).buffers_read;
    for (auto &&[offset, buffer_list]: offset_buffer_map) {
      buffers_read.insert_in_shard(from_rel_shard, offset, buffer_list);
    }
    // zero length reads may need to be zero padded during recovery
    // (RecoveryBackend::update_object_size_after_read())
    if (!buffers_read.contains_shard(from_rel_shard)) {
      complete_map.at(obj).zero_length_reads.insert(from_rel_shard);
    }
  }
  // Only the replying shard's reads are done: the other shards' replies
  // may still be on their way. A fast read checks after each reply whether
  // the shards it has are enough to decode.
  for (auto &&[hoid, req]: to_read) {
    if (!complete_map.contains(hoid)) {
      complete_map.emplace(hoid, &sinfo);
    }
    auto &complete = complete_map.at(hoid);
    if (!req.shard_reads.contains(from_rel_shard)) {
      continue;
    }
    const auto &read = req.shard_reads.at(from_rel_shard);
    if (!complete.errors.contains(from)) {
      complete.processed_read_requests[from_rel_shard].union_of(read.extents);
    }
  }
  // 2. attrs
  for (auto &&[hoid, attr]: mop.attrs_read) {
    assert(!mop.errors.count(hoid));
    // if read error better not have sent an attribute
    if (!to_read.count(hoid)) {
      // we canceled this read! @see filter_read_op
      DEBUGDPP("tid={} hoid={} to_read skipping", dpp, mop.tid, hoid);
      continue;
    }
    if (!complete_map.contains(hoid)) {
      complete_map.emplace(hoid, &sinfo);
    }
    complete_map.at(hoid).attrs.emplace();
    (*(complete_map.at(hoid).attrs)).swap(attr);
  }
  // 3. errors
  for (auto &&[hoid, err]: mop.errors) {
    if (!to_read.contains(hoid)) {
      // we canceled this read! @see filter_read_op
      DEBUGDPP("tid={} hoid={} to_read skipping", dpp, mop.tid, hoid);
      continue;
    }
    if (!complete_map.contains(hoid)) {
      complete_map.emplace(hoid, &sinfo);
    }
    auto &complete = complete_map.at(hoid);
    complete.errors.emplace(from, err);
    complete.buffers_read.erase_shard(from_rel_shard);
    complete.processed_read_requests.erase(from_rel_shard);
    // If there was an error for non-zero data on this shard, then we must also
    // ignore all zeros, or minimum_to_decode may conclude that it has enough
    // shards available.
    to_read.at(hoid).zeros_for_decode.erase(from_rel_shard);
    DEBUGDPP("tid={} hoid={} shard={} error={}", dpp, mop.tid, hoid, from, err);
  }
}

} // namespace crimson::osd
