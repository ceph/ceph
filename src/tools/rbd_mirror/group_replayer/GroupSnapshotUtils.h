// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_GROUP_REPLAYER_GROUP_SNAPSHOT_UTILS_H
#define RBD_MIRROR_GROUP_REPLAYER_GROUP_SNAPSHOT_UTILS_H

#include "cls/rbd/cls_rbd_types.h"

namespace rbd::mirror::group_replayer {

// The caller must retain the newest complete local snapshot as a sync point.
inline bool can_prune_complete_group_snapshot(
    const cls::rbd::GroupSnapshotNamespaceMirror& ns,
    const std::string& local_mirror_peer_uuid) {
  return ns.is_non_primary() ||
         (ns.is_primary() &&
          (ns.mirror_peer_uuids.empty() ||
           (ns.state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED &&
            ns.mirror_peer_uuids.size() == 1 &&
            ns.mirror_peer_uuids.contains(local_mirror_peer_uuid))));
}

} // namespace rbd::mirror::group_replayer

#endif
