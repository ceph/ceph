// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Utils.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::util::" \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {
namespace util {

uint64_t compute_remote_snap_id(
    const ceph::shared_mutex& local_image_lock,
    const std::map<librados::snap_t, librbd::SnapInfo>& local_snap_infos,
    uint64_t local_snap_id, const std::string& remote_mirror_uuid) {
  ceph_assert(ceph_mutex_is_locked(local_image_lock));

  // Search our local non-primary snapshots for a mapping to the remote
  // snapshot. The non-primary mirror snapshot with the mappings will always
  // come at or after the snapshot we are searching against
  for (auto snap_it = local_snap_infos.lower_bound(local_snap_id);
       snap_it != local_snap_infos.end(); ++snap_it) {
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &snap_it->second.snap_namespace);
    if (mirror_ns == nullptr || !mirror_ns->is_non_primary()) {
      continue;
    }

    if (mirror_ns->primary_mirror_uuid != remote_mirror_uuid) {
      dout(20) << "local snapshot " << snap_it->first << " not tied to remote"
               << dendl;
      continue;
    } else if (local_snap_id == snap_it->first) {
      dout(15) << "local snapshot " << local_snap_id << " maps to "
               << "remote snapshot " << mirror_ns->primary_snap_id << dendl;
      return mirror_ns->primary_snap_id;
    }

    const auto& snap_seqs = mirror_ns->snap_seqs;
    for (auto [remote_snap_id_seq, local_snap_id_seq] : snap_seqs) {
      if (local_snap_id_seq == local_snap_id) {
        dout(15) << "local snapshot " << local_snap_id << " maps to "
                 << "remote snapshot " << remote_snap_id_seq << dendl;
        return remote_snap_id_seq;
      }
    }
  }

  return CEPH_NOSNAP;
}

int check_local_detach_snap(
    librados::IoCtx& local_io_ctx, const std::string& local_image_id,
    const std::string& remote_mirror_uuid, uint64_t standalone_snap_id,
    bool* complete) {
  *complete = false;
  ::SnapContext snapc;
  const auto local_header = librbd::util::header_name(local_image_id);
  int r = librbd::cls_client::get_snapcontext(&local_io_ctx, local_header,
                                             &snapc);
  if (r < 0) {
    return r;
  }
  for (auto snap_id : snapc.snaps) {
    cls::rbd::SnapshotInfo info;
    r = librbd::cls_client::snapshot_get(&local_io_ctx, local_header,
                                        snap_id, &info);
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      return r;
    }
    const auto* ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &info.snapshot_namespace);
    if (ns != nullptr && ns->is_non_primary() && ns->complete &&
        !ns->group_spec.is_valid() &&
        ns->primary_mirror_uuid == remote_mirror_uuid &&
        ns->primary_snap_id == standalone_snap_id) {
      *complete = true;
      break;
    }
  }
  return 0;
}

int find_remote_detach_snap(
    librados::IoCtx& remote_io_ctx, const std::string& remote_image_id,
    const std::string& remote_group_id, const std::string& remote_group_snap_id,
    const std::string& remote_peer_uuid,
    uint64_t* standalone_snap_id) {
  *standalone_snap_id = CEPH_NOSNAP;
  if (remote_image_id.empty()) {
    return -ENOENT;
  }

  const auto remote_header = librbd::util::header_name(remote_image_id);
  ::SnapContext snapc;
  int r = librbd::cls_client::get_snapcontext(&remote_io_ctx, remote_header,
                                             &snapc);
  if (r < 0) {
    return r;
  }
  bool have_group_snap = false;
  for (auto it = snapc.snaps.rbegin(); it != snapc.snaps.rend(); ++it) {
    cls::rbd::SnapshotInfo info;
    r = librbd::cls_client::snapshot_get(&remote_io_ctx, remote_header,
                                        *it, &info);
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      return r;
    }
    const auto* ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &info.snapshot_namespace);
    if (ns == nullptr) {
      continue;
    }
    // A queued reattach can leave newer group snapshots on the primary.
    // Find the standalone snapshot after this replay cycle's group snapshot.
    if (ns->group_spec.is_valid()) {
      have_group_snap = ns->is_primary() &&
                        ns->group_spec.group_id == remote_group_id &&
                        ns->group_snap_id == remote_group_snap_id;
      *standalone_snap_id = CEPH_NOSNAP;
    } else if (have_group_snap && *standalone_snap_id == CEPH_NOSNAP &&
               ns->is_primary() && ns->complete &&
               !ns->group_spec.is_valid() &&
               ns->mirror_peer_uuids.contains(remote_peer_uuid)) {
      *standalone_snap_id = *it;
      break;
    }
  }
  return *standalone_snap_id == CEPH_NOSNAP ? -ENOENT : 0;
}

} // namespace util
} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd
