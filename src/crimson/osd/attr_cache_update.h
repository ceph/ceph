// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <optional>
#include <span>
#include <string>

#include "common/hobject.h"
#include "include/buffer.h"
#include "os/Transaction.h"

namespace crimson::osd {

/// the xattrs of one object, as in ObjectContext::attr_cache
using attr_map_t = std::map<std::string, ceph::buffer::list, std::less<>>;

/// the omap header of one object, as in ObjectContext::omap_header:
/// std::nullopt if it is not known
using omap_header_t = std::optional<ceph::buffer::list>;

/// one object whose xattrs (and omap header, if omap_header is not
/// nullptr) update_attr_cache() keeps up to date
struct tracked_attrs_t {
  const hobject_t* oid = nullptr;
  attr_map_t* attrs = nullptr;
  omap_header_t* omap_header = nullptr;
};

/**
 * update_attr_cache
 *
 * Apply the xattr and omap header changes of txn to the xattr maps and
 * omap headers in objs.
 *
 * The ops of a request write only to txn. As on the classic OSD, the
 * attr_cache of an obc changes when the request is submitted, so all the
 * xattr reads of a request see the xattrs as they were before the
 * request. On EC pools, ECTransaction does this. On replicated pools,
 * ReplicatedBackend::submit_transaction() calls this function: it replays
 * the ops of txn in order, as the store will apply them, so each map
 * holds the same xattrs as the store after the transaction.
 *
 * An op on an object that is not in objs does not change any map.
 *
 * The omap header follows the same rules. An op whose effect on the
 * omap header depends on the store (RMATTRS) makes it unknown
 * (std::nullopt), so that the next read goes to the store.
 *
 * Aborts on an op that it does not know, and on a CLONE to an object in
 * objs from an object that is not in objs: in both cases the map could no
 * longer match the store, and a wrong attr_cache fails silently later.
 */
void update_attr_cache(
  ceph::os::Transaction& txn,
  std::span<const tracked_attrs_t> objs);

/// Pre-encoded metadata attrs for the pure-data-write fast path, avoiding a
/// full Transaction decode in update_attr_cache().
struct pending_meta_attrs_t {
  ceph::buffer::list oi;
  std::optional<ceph::buffer::list> ss;
};

void update_attr_cache_meta(
  attr_map_t& attrs,
  pending_meta_attrs_t&& pending);

/// Detach a small cached xattr or omap-header bufferlist from an oversized
/// backing buffer::raw (e.g. a multi-MiB MOSDOp DATA segment carrying both
/// WRITEFULL payload and SETXATTR values) so obc->attr_cache does not pin
/// large receive buffers in the OBC LRU.
inline void detach_oversized_attr_buffer(ceph::buffer::list& bl)
{
  const unsigned len = bl.length();
  if (len == 0) {
    if (bl.get_num_buffers() > 0) {
      bl.clear();
    }
    return;
  }
  uint64_t raw_bytes = 0;
  for (const auto& bp : bl.buffers()) {
    raw_bytes += bp.raw_length();
  }
  if (raw_bytes > static_cast<uint64_t>(len) + 4096ull) {
    bl.rebuild();
  }
}

} // namespace crimson::osd
