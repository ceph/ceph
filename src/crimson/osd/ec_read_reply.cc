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
  bool supports_omap,
  ECSubReadReply &mop,
  std::map<hobject_t, ECCommon::read_request_t> &to_read,
  std::map<hobject_t, ECCommon::read_result_t> &complete_map,
  const DoutPrefixProvider &dpp)
{
  LOG_PREFIX(merge_ec_sub_read_reply);
  const auto& from = mop.from;
  // Read structures are indexed by relative shard; errors keep pg_shard_t.
  // See: https://tracker.ceph.com/issues/84448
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
  // Only the replying shard's reads are done: a fast read may decode after
  // any reply. See: https://tracker.ceph.com/issues/84450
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
  // 3. omaps, as classic handle_sub_read_reply()
  if (supports_omap) {
    auto get_complete = [&to_read, &complete_map, &mop, &sinfo, &dpp, FNAME](
      const hobject_t& hoid) -> ECCommon::read_result_t* {
      assert(!mop.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // we canceled this read! @see filter_read_op
        DEBUGDPP("tid={} hoid={} to_read skipping", dpp, mop.tid, hoid);
        return nullptr;
      }
      if (!complete_map.contains(hoid)) {
        complete_map.emplace(hoid, &sinfo);
      }
      return &complete_map.at(hoid);
    };
    for (auto &&[hoid, header]: mop.omap_headers_read) {
      if (auto complete = get_complete(hoid)) {
        complete->omap_header = std::move(header);
      }
    }
    for (auto &&[hoid, entries]: mop.omap_entries_read) {
      if (auto complete = get_complete(hoid)) {
        complete->omap_entries = std::move(entries);
      }
    }
    for (auto &&[hoid, omap_complete]: mop.omaps_complete) {
      if (auto complete = get_complete(hoid)) {
        complete->omap_complete = omap_complete;
      }
    }
  }
  // 4. errors
  for (auto &&[hoid, err]: mop.errors) {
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
