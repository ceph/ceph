// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd/ECCommon.h"

#include "common/dout.h"
#include "include/ceph_assert.h"
#include "osd/ECMsgTypes.h"

#define dout_subsys ceph_subsys_osd

void ECCommon::merge_sub_read_reply(
  const ECUtil::stripe_info_t &sinfo,
  const bool supports_omap,
  ECSubReadReply &reply,
  std::map<hobject_t, read_request_t> &to_read,
  std::map<hobject_t, read_result_t> &complete_map,
  std::list<ECUtil::log_entry_t> &debug_log,
  const DoutPrefixProvider *dpp)
{
  const pg_shard_t from = reply.from;
  // In a pool over several zones, absolute shard s is relative shard
  // s % (k + m) of zone s / (k + m). The read pipeline plans and gathers
  // reads by relative shard (shard_reads, buffers_read,
  // processed_read_requests and zeros_for_decode are sized k + m); only
  // errors keep the absolute pg_shard_t.
  const shard_id_t from_rel_shard = sinfo.get_rel_shard(from.shard);
  const auto result_of = [&complete_map, &sinfo](const hobject_t &hoid)
    -> read_result_t & {
    return complete_map.try_emplace(hoid, &sinfo).first->second;
  };
  // Only recovery reads attributes. It makes the object context from them.
  for (const auto &hoid : reply.reject_bad_attrs()) {
    ldpp_dout(dpp, -1) << __func__ << " tid=" << reply.tid
                       << " bad object info or snapset of " << hoid
                       << " on shard " << from << dendl;
  }
  // 1. data
  for (auto &&[hoid, offset_buffer_map]: reply.buffers_read) {
    // if attribute error we better not have sent a buffer
    ceph_assert(!reply.errors.contains(hoid));
    if (!to_read.contains(hoid)) {
      debug_log.emplace_back(ECUtil::CANCELLED, from);
      // We canceled this read! @see filter_read_op
      ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                         << " to_read skipping" << dendl;
      continue;
    }
    auto &complete = result_of(hoid);
    auto &buffers_read = complete.buffers_read;
    for (auto &&[offset, buffer_list]: offset_buffer_map) {
      buffers_read.insert_in_shard(from_rel_shard, offset, buffer_list);
    }
    debug_log.emplace_back(ECUtil::READ_DONE, from, buffers_read);
    // zero length reads may need to be zero padded during recovery
    // (RecoveryBackend::update_object_size_after_read())
    if (!buffers_read.contains_shard(from_rel_shard)) {
      complete.zero_length_reads.insert(from_rel_shard);
    }
  }
  // Only the replying shard's reads are done: the other shards' replies
  // may still be on their way. A fast read checks after each reply whether
  // the shards it has are enough to decode.
  for (auto &&[hoid, req]: to_read) {
    auto &complete = result_of(hoid);
    if (!req.shard_reads.contains(from_rel_shard)) {
      continue;
    }
    const shard_read_t &read = req.shard_reads.at(from_rel_shard);
    if (!complete.errors.contains(from)) {
      ldpp_dout(dpp, 20) << __func__ << " read:" << read << dendl;
      complete.processed_read_requests[from_rel_shard].union_of(read.extents);
    }
  }
  // 2. attrs
  for (auto &&[hoid, attr]: reply.attrs_read) {
    // if read error better not have sent an attribute
    ceph_assert(!reply.errors.contains(hoid));
    if (!to_read.contains(hoid)) {
      // We canceled this read! @see filter_read_op
      ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                         << " to_read skipping" << dendl;
      continue;
    }
    auto &complete = result_of(hoid);
    complete.attrs.emplace();
    complete.attrs->swap(attr);
  }
  // 3. omap
  if (supports_omap) {
    for (auto &&[hoid, header]: reply.omap_headers_read) {
      // if read error better not have sent an omap header
      ceph_assert(!reply.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      auto &complete = result_of(hoid);
      complete.omap_header.emplace();
      complete.omap_header->swap(header);
    }
    for (auto &&[hoid, entries]: reply.omap_entries_read) {
      // if read error better not have sent any entries
      ceph_assert(!reply.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      auto &complete = result_of(hoid);
      complete.omap_entries.emplace();
      complete.omap_entries->swap(entries);
    }
    for (auto &&[hoid, omap_complete]: reply.omaps_complete) {
      // if read error better not have sent any entries
      ceph_assert(!reply.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      result_of(hoid).omap_complete = omap_complete;
    }
  }
  // 4. errors
  for (auto &&[hoid, err]: reply.errors) {
    if (!to_read.contains(hoid)) {
      // We canceled this read! @see filter_read_op
      ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                         << " to_read skipping" << dendl;
      continue;
    }
    auto &complete = result_of(hoid);
    complete.errors.emplace(from, err);
    debug_log.emplace_back(ECUtil::ERROR, from, complete.buffers_read);
    complete.buffers_read.erase_shard(from_rel_shard);
    complete.processed_read_requests.erase(from_rel_shard);
    // If there was an error for non-zero data on this shard, then we must also
    // ignore all zeros, or minimum_to_decode may conclude that it has enough
    // shards available.
    to_read.at(hoid).zeros_for_decode.erase(from_rel_shard);
    ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                       << " shard=" << from << " error=" << err << dendl;
  }
}
