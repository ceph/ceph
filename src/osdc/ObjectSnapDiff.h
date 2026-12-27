// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OSDC_OBJECTSNAPDIFF_H
#define CEPH_OSDC_OBJECTSNAPDIFF_H

#include <algorithm>
#include <iterator>
#include <ostream>

#include "include/ceph_assert.h"
#include "include/fs_types.h"
#include "include/interval_set.h"
#include "include/object.h"
#include "include/rados/rados_types.hpp"
#include "include/types.h"
#include "osdc/Striper.h"

/*
 * The part of a file that changed in one of its objects between two
 * snapshots, worked out from the snap set of the object (LIST_SNAPS).
 *
 * The MDS uses this for a blockdiff request and the client uses it when it
 * scans the objects itself, so that both report the same ranges.
 *
 * The changed ranges are added to @extents as file offsets. Nothing is
 * added when the object is the same in both snapshots. The ranges are not
 * trimmed to the size of the file. @snapid1 is the older snapshot. If @dbg
 * is set it gets a line saying what was found.
 */
inline void object_snap_diff(CephContext *cct,
                             const librados::snap_set_t &snaps,
                             uint64_t objectid, const file_layout_t &layout,
                             snapid_t snapid1, snapid_t snapid2,
                             interval_set<uint64_t> *extents,
                             std::ostream *dbg = nullptr)
{
  auto &clones = snaps.clones;
  if (clones.empty()) {
    if (dbg) {
      *dbg << "no clones";
    }
    return;
  }

  // Select the version for @snapid using the OSD's object lookup rules.
  // snapset.seq is the latest SnapContext sequence processed by the object.
  // Use head when @snapid > snapset.seq; otherwise use the first historical
  // clone with cloneid >= @snapid and require @snapid in its snaps vector.
  // A clone's snaps vector lists the snapshot IDs covered by that version.
  // Return clones.end() when no version exists, including an absent head.
  // This does not apply read-time truncate_seq/truncate_size trimming.
  // Use the requested snapids: in->last can be a global COW boundary,
  // including another realm's snapshot or a snapshot-removal sequence.
  auto head = clones.back().cloneid == CEPH_NOSNAP ? std::prev(clones.end()) : clones.end();
  auto find_clone = [&](snapid_t snapid) {
    if (snapid > snaps.seq) {
      return head;
    }
    auto it = std::find_if(clones.begin(), head,
                           [snapid](const librados::clone_info_t &clone) {
                             return clone.cloneid >= snapid;
                           });
    if (it == head ||
        std::find(it->snaps.begin(), it->snaps.end(), snapid) == it->snaps.end()) {
      return clones.end();
    }
    return it;
  };

  auto it1 = find_clone(snapid1);
  auto it2 = find_clone(snapid2);

  uint64_t offset = Striper::get_file_offset(cct, &layout, objectid, 0);

  if (it1 == it2) {
    if (dbg) {
      *dbg << (it1 == clones.end() ? "exists in neither snap" : "is the same version in both snaps")
           << " (seq=" << snaps.seq << ")";
    }
    return;
  }

  // If the object exists in only one snapshot, report that version's full
  // data extent. CephFS reads a removed object as a hole in the newer
  // snapshot.
  if (it1 == clones.end() || it2 == clones.end()) {
    bool created = it1 == clones.end();
    auto sz = created ? it2->size : it1->size;
    if (dbg) {
      *dbg << "exists only in snap " << (created ? snapid2 : snapid1)
           << " (seq=" << snaps.seq << "): [" << offset << "~" << sz << "]";
    }
    extents->union_insert(offset, sz);
    return;
  }

  ceph_assert(snapid1 < snapid2);
  ceph_assert(it1 < it2);
  interval_set<uint64_t> extent;

  for (auto hops = std::distance(it1, it2); hops > 0; --hops) {
    auto next_it = it1 + 1;
    if (dbg) {
      *dbg << "[cloneid: " << it1->cloneid << " snaps: " << it1->snaps
           << " overlap: " << it1->overlap << "] [next cloneid: "
           << next_it->cloneid << " snaps: " << next_it->snaps
           << " overlap: " << next_it->overlap << "] ";
    }
    if (it1->size == 0 && next_it->size == 0) {
      // truncating an already empty object under a newer snap context
      // still clones it. the object is empty on both sides of this clone,
      // so there is no extent to report.
      if (dbg) {
        *dbg << "empty on both sides, nothing changed ";
      }
      ++it1;
      continue;
    }

    // Include the discarded tail (or full object when next_it->size == 0):
    // sparse regrowth can restore the file size without extending the
    // newer object clone.
    // TODO: report holes in BlockDiff structure so callers can optimize
    // and punch holes rather than writing zeros.
    auto sz = std::max(it1->size, next_it->size);

    extent.clear();
    extent.union_insert(offset, sz);
    for (auto &overlap_region : it1->overlap) {
      uint64_t overlap_offset = Striper::get_file_offset(cct, &layout, objectid,
                                                         overlap_region.first);
      extent.erase(overlap_offset, overlap_region.second);
    }

    if (dbg) {
      *dbg << "(non overlapping) extent=" << extent << " ";
    }
    extents->union_of(extent);
    ++it1;
  }
}

#endif
