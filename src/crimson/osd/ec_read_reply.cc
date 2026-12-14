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
  bool do_redundant_reads,
  const DoutPrefixProvider &dpp)
{
  LOG_PREFIX(merge_ec_sub_read_reply);
  const auto& from = mop.from;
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
      buffers_read.insert_in_shard(from.shard, offset, buffer_list);
    }
  }
  for (auto &&[hoid, req]: to_read) {
    if (!complete_map.contains(hoid)) {
      complete_map.emplace(hoid, &sinfo);
    }
    auto &complete = complete_map.at(hoid);
    for (auto &&[shard, read]: std::as_const(req.shard_reads)) {
      if (complete.errors.contains(read.pg_shard)) continue;

      complete.processed_read_requests[shard].union_of(read.extents);

      if (!complete_map.contains(hoid) ||
        !complete.buffers_read.contains(shard)) {
        if (!read.extents.empty()) continue; // Complete the actual read first.

        // If we are first here, populate the completion.
        if (!complete_map.contains(hoid)) {
          complete_map.emplace(hoid, ECCommon::read_result_t(&sinfo));
        }
      }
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
    complete.buffers_read.erase_shard(from.shard);
    // If we are doing redundant reads, then we must take care that any failed
    // reads are not replaced with a zero buffer. When fast_reads are disabled,
    // the send_all_remaining_reads() call will replace the zeros_for_decode
    // based on the recovery read.
    if (do_redundant_reads) {
      to_read.at(hoid).zeros_for_decode.erase(from.shard);
    }
    complete.processed_read_requests.erase(from.shard);
    DEBUGDPP("tid={} hoid={} shard={} error={}", dpp, mop.tid, hoid, from, err);
  }
}

} // namespace crimson::osd
