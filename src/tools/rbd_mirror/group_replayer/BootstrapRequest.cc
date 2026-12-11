// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/compat.h"
#include "BootstrapRequest.h"
#include "CreateLocalGroupRequest.h"
#include "DetachImage.h"
#include "GroupSnapshotUtils.h"
#include "GroupStateBuilder.h"
#include "PrepareLocalGroupRequest.h"
#include "PrepareRemoteGroupRequest.h"
#include "RemoveLocalGroupRequest.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/internal.h"
#include "librbd/group/ListSnapshotsRequest.h"
#include "librbd/group/AddImageRequest.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/Utils.h"
#include "tools/rbd_mirror/ImageReplayer.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include "tools/rbd_mirror/Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::group_replayer::" \
                           << "BootstrapRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace group_replayer {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

template <typename I>
BootstrapRequest<I>::BootstrapRequest(
    Threads<I> *threads,
    librados::IoCtx &local_io_ctx,
    librados::IoCtx &remote_io_ctx,
    const std::string &global_group_id,
    const std::string &local_mirror_uuid,
    const std::string &local_mirror_peer_uuid,
    const std::string &remote_mirror_peer_uuid,
    InstanceWatcher<I> *instance_watcher,
    MirrorStatusUpdater<I> *local_status_updater,
    MirrorStatusUpdater<I> *remote_status_updater,
    journal::CacheManagerHandler *cache_manager_handler,
    PoolMetaCache *pool_meta_cache,
    bool *resync_requested,
    GroupCtx *local_group_ctx,
    std::list<std::pair<librados::IoCtx, ImageReplayer<I> *>> *image_replayers,
    GroupStateBuilder<I> **state_builder,
    Context* on_finish)
  : CancelableRequest("rbd::mirror::group_replayer::BootstrapRequest",
		      reinterpret_cast<CephContext*>(local_io_ctx.cct()),
                      on_finish),
    m_threads(threads),
    m_local_io_ctx(local_io_ctx),
    m_remote_io_ctx(remote_io_ctx),
    m_global_group_id(global_group_id),
    m_local_mirror_uuid(local_mirror_uuid),
    m_local_mirror_peer_uuid(local_mirror_peer_uuid),
    m_remote_mirror_peer_uuid(remote_mirror_peer_uuid),
    m_instance_watcher(instance_watcher),
    m_local_status_updater(local_status_updater),
    m_remote_status_updater(remote_status_updater),
    m_cache_manager_handler(cache_manager_handler),
    m_pool_meta_cache(pool_meta_cache),
    m_resync_requested(resync_requested),
    m_local_group_ctx(local_group_ctx),
    m_image_replayers(image_replayers),
    m_state_builder(state_builder),
    m_on_finish(on_finish),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
        "BootstrapRequest::m_lock", this))){
  dout(10)  << "global_group_id=" << m_global_group_id << dendl;
}

template <typename I>
int BootstrapRequest<I>::get_local_image_id(const std::string &global_image_id,
  std::string *image_id) {
  return librbd::cls_client::mirror_image_get_image_id(&m_local_io_ctx,
    global_image_id, image_id);
}

template <typename I>
void BootstrapRequest<I>::send() {
  ceph_assert(*m_state_builder == nullptr);
// TODO : Create this in PrepareLocalGroupRequest/PrepareRemoteGroupRequest ?
  *m_state_builder = GroupStateBuilder<I>::create(m_global_group_id);

  prepare_local_group();
}

template <typename I>
void BootstrapRequest<I>::cancel() {
  dout(10) << dendl;

  m_canceled = true;
}

template <typename I>
void BootstrapRequest<I>::prepare_local_group() {
  dout(10) << dendl;

  m_local_group_removed = false;
  auto ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_prepare_local_group>(this);
  auto req = PrepareLocalGroupRequest<I>::create(
    m_local_io_ctx, m_global_group_id, &m_prepare_local_group_name,
    m_state_builder, m_threads->work_queue, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_prepare_local_group(int r) {
  dout(10) << "r=" << r << dendl;

  if (r == -ENOENT) {
    dout(10) << "local group does not exist" << dendl;
  } else if (r < 0) {
    derr << "error preparing local group: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  if (!m_prepare_local_group_name.empty()) {
    std::lock_guard locker{m_lock};
    m_local_group_name = m_prepare_local_group_name;
  }

  prepare_remote_group();
}

template <typename I>
void BootstrapRequest<I>::prepare_remote_group() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_prepare_remote_group>(this);
  auto req = PrepareRemoteGroupRequest<I>::create(
    m_remote_io_ctx, m_global_group_id, &m_prepare_remote_group_name,
    m_state_builder, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_prepare_remote_group(int r) {
  dout(10) << "r=" << r << dendl;

  auto state_builder = *m_state_builder;

  if (state_builder->is_local_primary()) {
    dout(5) << "local group is primary" << dendl;
    finish(0);
    return;
  }

  if (!state_builder->local_group_id.empty() &&
      state_builder->local_mirror_group.state ==
        cls::rbd::MIRROR_GROUP_STATE_DISABLING) {
    // A new replayer can resume cleanup after DISABLING was saved. Reload
    // the resync flag before removing its header so the caller knows to
    // recreate the secondary instead of treating this as final deletion.
    dout(10) << "resuming interrupted local group removal" << dendl;
    get_local_group_meta();
    return;
  }

  if (r == -ENOENT) {
    if (state_builder->remote_group_id.empty()) {
      if (state_builder->local_group_id.empty()) {
        // Neither group exists
        // Tell the caller to discard the replayer for this missing group.
        m_local_group_removed = true;
        finish(0);
        return;
      } else if (state_builder->local_mirror_group.state ==
                   cls::rbd::MIRROR_GROUP_STATE_CREATING ||
                 state_builder->local_promotion_state ==
                   librbd::mirror::PROMOTION_STATE_NON_PRIMARY) {
        // CREATING is used only while constructing a local secondary. An
        // empty group has no mirror snapshot from which GroupGetInfoRequest
        // can infer NON_PRIMARY, so a rapid remote disable can otherwise
        // strand the local group with an UNKNOWN promotion state.
        remove_local_group();
        return;
      } else {
	// Do not remove the group if the promotion state is orphan or unknown
	finish(-ENOLINK);
	return;
      }
    }
  } else if (r < 0) {
    derr << "error preparing remote group: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  if (!state_builder->is_remote_primary()) {
    if (state_builder->local_group_id.empty()) {
      // local group does not exist and remote is not primary
      dout(10) << "local group does not exist and remote group is not primary"
               << dendl;
      finish(-EREMOTEIO);
      return;
    } else if (!state_builder->is_linked()) {
      dout(10) << "local group is not non-primary and remote group is not primary"
               << dendl;
      finish(-EREMOTEIO);
      return;
    }
  }

  if (state_builder->local_group_id.empty()) {
    // create the local group
    create_local_group();
    return;
  } else {
    // Local group is secondary.
    if (m_local_group_name != (*m_state_builder)->group_name) {
      finish(-EREMCHG);
      return;
    }
    // See if resync is set.
    get_local_group_meta();
  }
}

template <typename I>
void BootstrapRequest<I>::create_local_group() {
  dout(10) << dendl;
  auto ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_create_local_group>(this);
  auto req = CreateLocalGroupRequest<I>::create(
    m_local_io_ctx, m_global_group_id, *m_state_builder, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_create_local_group(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "error creating local group: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }
  finish(0);
}

template <typename I>
void BootstrapRequest<I>::remove_local_group() {
  dout(10) << dendl;

  if (*m_resync_requested && !m_resync_snapshots_checked &&
      !(*m_state_builder)->remote_group_id.empty()) {
    // Validate saved remote membership before removing any local snapshots.
    load_remote_group_snapshots(true);
    return;
  }

  if (*m_resync_requested) {
    for (const auto &[global_image_id, remote_image] :
         (*m_state_builder)->remote_images) {
      if ((*m_state_builder)->local_images.count(global_image_id) != 0) {
        continue;
      }

      std::string local_image_id;
      int r = get_local_image_id(global_image_id, &local_image_id);
      if (r == -ENOENT) {
        continue;
      } else if (r < 0) {
        finish(r);
        return;
      }

      std::string image_name;
      r = librbd::cls_client::dir_get_name(&m_local_io_ctx, RBD_DIRECTORY,
                                          local_image_id, &image_name);
      if (r < 0) {
        image_name = local_image_id;
      }
      derr << "cannot resync group " << (*m_state_builder)->group_name
           << ": image '" << image_name << "' exists outside this group; "
           << "disable mirroring and remove it before retrying" << dendl;

      // Clear this group's old references so image disable is not blocked.
      // Keep the image, its standalone snapshots and the live group intact.
      auto ctx = new LambdaContext([this](int r) {
        finish(r < 0 ? r : -EEXIST);
      });
      auto req = RemoveLocalGroupRequest<I>::create(
        m_local_io_ctx, m_global_group_id, true, m_threads->work_queue, ctx,
        true /* snapshots_only */);
      req->send();
      return;
    }
  }

  auto ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_remove_local_group>(this);
  auto req = RemoveLocalGroupRequest<I>::create(
    m_local_io_ctx, m_global_group_id, *m_resync_requested,
    m_threads->work_queue, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_remove_local_group(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0 && r != -ENOENT) {
    derr << "error removing local group: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  m_local_group_removed = true;
  finish(0);
}

template <typename I>
void BootstrapRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  if (m_canceled) {
    r = -ECANCELED;
    m_on_finish->complete(r);
    return;
  }

  if (r == 0) {
    if (m_local_group_removed) {
      r = -ENOENT;
    } else {
      *m_local_group_ctx = {(*m_state_builder)->group_name,
                            (*m_state_builder)->local_group_id,
                            m_global_group_id,
                            (*m_state_builder)->is_local_primary(),
                             m_local_io_ctx};

      if ((*m_state_builder)->is_local_primary()) {
        r = create_replayers();
        m_on_finish->complete(r);
        return;
      }
      load_local_group_snapshots();
      return;
    }
  }

  m_on_finish->complete(r);
}

template <typename I>
void BootstrapRequest<I>::load_local_group_snapshots() {
  m_local_group_snaps.clear();
  auto ctx = create_context_callback<BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_load_local_group_snapshots>(this);
  auto req = librbd::group::ListSnapshotsRequest<I>::create(m_local_io_ctx,
    (*m_state_builder)->local_group_id, true, true, &m_local_group_snaps, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_load_local_group_snapshots(int r) {
  if (r < 0) {
    derr << "failed to load local group snapshots: " << cpp_strerror(r)
         << dendl;
    m_on_finish->complete(r);
    return;
  }
  load_remote_group_snapshots();
}

template <typename I>
void BootstrapRequest<I>::load_remote_group_snapshots(bool validate_for_resync) {
  m_remote_group_snaps.clear();
  auto ctx = new LambdaContext([this, validate_for_resync](int r) {
    handle_load_remote_group_snapshots(r, validate_for_resync);
  });
  // Resync only needs membership validation. Missing snapshot order metadata
  // must not prevent cleanup; normal bootstrap still requires sorted history.
  bool sort_snapshots = !validate_for_resync;
  auto req = librbd::group::ListSnapshotsRequest<I>::create(m_remote_io_ctx,
    (*m_state_builder)->remote_group_id, sort_snapshots, sort_snapshots,
    &m_remote_group_snaps, ctx);
  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_load_remote_group_snapshots(
    int r, bool validate_for_resync) {
  dout(10) << "r=" << r << dendl;
  if (r < 0) {
    derr << "failed to load remote group snapshots: " << cpp_strerror(r)
         << dendl;
    m_on_finish->complete(r);
    return;
  }

  r = validate_user_snapshot_dependencies();
  if (r < 0) {
    m_on_finish->complete(r);
    return;
  }

  if (validate_for_resync) {
    m_resync_snapshots_checked = true;
    remove_local_group();
    return;
  }

  r = select_target_group_membership();
  if (r < 0) {
    if (r == -EEXIST) {
      // The latest complete local group snapshot is missing from the remote
      // history, so membership cannot be reconciled safely.
      // Keep an ImageReplayer for each remote member so status remains complete.
      int create_r = create_replayers();
      if (create_r < 0) {
        r = create_r;
      }
    }
    m_on_finish->complete(r);
    return;
  }
  r = retain_pending_detaches();
  if (r < 0) {
    finish(r);
    return;
  }
  reconcile_local_group_members();
}

template <typename I>
int BootstrapRequest<I>::validate_user_snapshot_dependencies() {
  std::set<std::pair<int64_t, std::string>> members;
  for (const auto& [global_image_id, spec] : (*m_state_builder)->remote_images) {
    members.insert(spec);
  }
  for (const auto& snap : m_remote_group_snaps) {
    if (!std::holds_alternative<cls::rbd::GroupSnapshotNamespaceUser>(
          snap.snapshot_namespace)) {
      continue;
    }
    for (const auto& spec : snap.snaps) {
      if (!members.contains({spec.pool, spec.image_id})) {
        derr << "cannot mirror group " << (*m_state_builder)->group_name
             << ": user group snapshot '" << snap.name << "' references image "
             << spec.image_id << " outside the current group; remove this "
             << "snapshot on the primary before retrying" << dendl;
        return -EBUSY;
      }
    }
  }
  return 0;
}

template <typename I>
int BootstrapRequest<I>::select_target_group_membership() {
  dout(10) << dendl;
  auto state_builder = *m_state_builder;
  m_target_remote_images = state_builder->remote_images;
  m_target_remote_snap = nullptr;

  m_last_complete_local_snap = nullptr;
  // Use the newest complete mirror snapshot. User snapshots can be removed
  // remotely before the next mirror snapshot has finished syncing.
  for (auto it = m_local_group_snaps.rbegin(); it != m_local_group_snaps.rend();
    ++it) {
    if (it->state != cls::rbd::GROUP_SNAPSHOT_STATE_CREATED) {
      continue;
    }

    auto mirror_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
      &it->snapshot_namespace);
    if (mirror_ns == nullptr ||
        !is_mirror_group_snapshot_complete(it->state, mirror_ns->complete)) {
      continue;
    }

    m_last_complete_local_snap = &*it;
    break;
  }

  // Without a complete local snapshot, start at the first eligible remote
  // snapshot. Otherwise, find the local snapshot before selecting the next.
  const auto last_local_snap_id = m_last_complete_local_snap == nullptr ?
    std::string{} : m_last_complete_local_snap->id;
  bool finish_previous_sync = false;
  if (m_last_complete_local_snap != nullptr && !state_builder->is_local_primary()) {
    // An older complete snapshot still records unfinished cleanup. Bootstrap
    // this cycle's membership so the replayer can finish it before applying
    // a later snapshot's membership.
    for (const auto& snap : m_local_group_snaps) {
      if (&snap == m_last_complete_local_snap) {
        break;
      }
      const auto* ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
        &snap.snapshot_namespace);
      if (ns != nullptr &&
          is_mirror_group_snapshot_complete(snap.state, ns->complete) &&
          can_prune_complete_group_snapshot(*ns, m_local_mirror_peer_uuid)) {
        finish_previous_sync = true;
        break;
      }
    }
  }
  bool can_select_next_snapshot = last_local_snap_id.empty();
  for (const auto &snap : m_remote_group_snaps) {
    auto mirror_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
      &snap.snapshot_namespace);
    if (mirror_ns == nullptr ||
        !mirror_ns->mirror_peer_uuids.contains(m_remote_mirror_peer_uuid)) {
      continue;
    }
    if (!can_select_next_snapshot) {
      if (snap.id == last_local_snap_id) {
        can_select_next_snapshot = true;
        if (finish_previous_sync) {
          m_target_remote_snap = &snap;
          break;
        }
      }
      continue;
    }

    if (!mirror_ns->is_primary() ||
        !is_mirror_group_snapshot_complete(snap.state, mirror_ns->complete)) {
      continue;
    }
    m_target_remote_snap = &snap;
    break;
  }

  if (!last_local_snap_id.empty() && !can_select_next_snapshot) {
    // A missing snapshot is a history conflict, not a removed group.
    // Returning -ENOENT would make the caller treat the group as removed.
    derr << "latest local group snapshot is absent from remote: "
         << last_local_snap_id << dendl;
    return -EEXIST;
  }

  if (m_target_remote_snap == nullptr) {
    return 0;
  }

  m_target_remote_images.clear();
  for (const auto &spec : m_target_remote_snap->snaps) {
    if (spec.snap_id == CEPH_NOSNAP) {
      derr << "complete remote group snapshot " << m_target_remote_snap->id
           << " has no snapshot ID for image " << spec.image_id << dendl;
      return -EINVAL;
    }

    cls::rbd::MirrorImage mirror_image;
    int r = librbd::cls_client::mirror_image_get(&m_remote_io_ctx,
      spec.image_id, &mirror_image);
    if (r == -ENOENT) {
      // A complete group snapshot must keep mirror metadata for every saved
      // member. Reload bootstrap state instead of silently dropping an image
      // from the selected membership.
      dout(10) << "remote mirror metadata is not available for saved member "
               << spec.image_id << ", retrying bootstrap" << dendl;
      return -EAGAIN;
    }
    if (r < 0) {
      derr << "failed to load remote mirror image " << spec.image_id << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
    m_target_remote_images.emplace(mirror_image.global_image_id,
      std::make_pair(spec.pool, spec.image_id));
  }

  dout(10) << "target snapshot=" << m_target_remote_snap->id
           << ", target images=" << m_target_remote_images << dendl;
  return 0;
}

template <typename I>
int BootstrapRequest<I>::retain_pending_detaches() {
  m_owned_remote_images = m_target_remote_images;
  m_local_group_ctx->pending_detach_images.clear();
  auto state_builder = *m_state_builder;
  if (state_builder->is_local_primary()) {
    return 0;
  }
  for (const auto& [global_image_id, local] : state_builder->local_images) {
    if (m_target_remote_images.contains(global_image_id)) {
      continue;
    }
    bool referenced = false;
    for (const auto& snap : m_local_group_snaps) {
      if (!std::holds_alternative<cls::rbd::GroupSnapshotNamespaceMirror>(
            snap.snapshot_namespace)) {
        continue;
      }
      for (const auto& image : snap.snaps) {
        if (image.image_id == local.second && image.pool == local.first) {
          referenced = true;
          break;
        }
      }
      if (referenced) {
        break;
      }
    }
    if (!referenced) {
      continue;
    }
    std::string remote_image_id;
    int r = librbd::cls_client::mirror_image_get_image_id(
      &m_remote_io_ctx, global_image_id, &remote_image_id);
    if (r < 0 && r != -ENOENT) {
      derr << "failed to find remote image for pending detach "
           << global_image_id << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    if (r == 0) {
      m_owned_remote_images.emplace(global_image_id,
        std::make_pair(m_remote_io_ctx.get_id(), remote_image_id));
    }
    // The primary may already have disabled the detached image. Retain its
    // local membership for cleanup even when no remote image can be replayed.
    m_local_group_ctx->pending_detach_images.emplace(global_image_id,
      std::make_pair(local.second, remote_image_id));
  }
  return 0;
}

template <typename I>
void BootstrapRequest<I>::reconcile_local_group_members() {
  auto state_builder = *m_state_builder;
  dout(10) << "local images=" << state_builder->local_images
           << ", local images without mirror metadata="
           << state_builder->local_images_without_mirror_metadata.size()
           << ", target remote images=" << m_target_remote_images << dendl;

  // A local primary owns its membership and must not follow the remote group.
  if (state_builder->is_local_primary()) {
    int r = create_replayers();
    m_on_finish->complete(r);
    return;
  }

  m_remove_group_images.clear();
  m_add_group_images.clear();

  // Failed image creation can remove the image and mirror metadata while its
  // group entry remains incomplete. Keep the local ID so bootstrap can remove
  // that entry before creating the image again.
  m_remove_group_images.insert(m_remove_group_images.end(),
    state_builder->local_images_without_mirror_metadata.begin(),
    state_builder->local_images_without_mirror_metadata.end());

  // Keep excluded local members until their saved group snapshot references are gone.
  for (const auto &[global_image_id, local] : state_builder->local_images) {

    if (!m_owned_remote_images.contains(global_image_id) &&
        !m_local_group_ctx->pending_detach_images.contains(global_image_id)) {

      cls::rbd::GroupImageSpec spec;
      spec.pool_id = local.first;
      spec.image_id = local.second;

      m_remove_group_images.push_back(spec);
    }
  }

  // Add remote members missing locally.
  for (const auto &[global_image_id, remote] : m_target_remote_images) {
    // Already a member locally.
    if (state_builder->local_images.count(global_image_id) != 0) {
      continue;
    }

    cls::rbd::GroupImageSpec spec;
    spec.pool_id = m_local_io_ctx.get_id();

    int r = get_local_image_id(global_image_id, &spec.image_id);
    if (r == -ENOENT) {
      // No local image ID is available yet, so we cannot queue a group add.
      // Keep this member in m_target_remote_images so replay can create it.
      // A group ImageReplayer creates it with group options, and the image
      // creation path adds it to the local group.
      dout(10) << "local image for global_image_id=" << global_image_id
               << " not found yet" << dendl;
      continue;
    } else if (r < 0) {
      derr << "failed to resolve local image for global_image_id="
           << global_image_id << ": " << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }

    cls::rbd::MirrorImage mirror_image;
    r = librbd::cls_client::mirror_image_get(
      &m_local_io_ctx, spec.image_id, &mirror_image);
    if (r < 0) {
      // Failed image creation can remove metadata after the image-id lookup.
      // Retry -ENOENT so bootstrap does not treat it as a missing group.
      finish(r == -ENOENT ? -EAGAIN : r);
      return;
    }
    if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_CREATING) {
      // CreateLocalImageRequest adds the image to the group before setting
      // its mirror state to ENABLED. Leave those steps to the image replayer.
      // Skip only this image so bootstrap can still remove incomplete group
      // entries left by failed image creation, even on the first sync.
      dout(10) << "leaving image_id=" << spec.image_id
               << " to its image creation request" << dendl;
      continue;
    }

    if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      // Ownership recovery below handles images whose creation or removal
      // is still running. Do not add them to live membership yet.
      continue;
    }

    m_add_group_images.push_back(spec);
  }

  if (!m_remove_group_images.empty()) {
    remove_next_group_member();
    return;
  }

  if (!m_add_group_images.empty()) {
    add_next_group_member();
    return;
  }

  complete_reconcile();
}

template <typename I>
void BootstrapRequest<I>::remove_next_group_member() {

  auto spec = m_remove_group_images.front();
  m_remove_group_images.pop_front();

  dout(10) << "removing image_id=" << spec.image_id << " from local group "
           << (*m_state_builder)->local_group_id << dendl;

  auto ctx = create_context_callback<BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_remove_group_member>(this);

  m_threads->work_queue->queue(new LambdaContext([this, spec, ctx](int) {
    detach_image<I>(m_local_io_ctx, (*m_state_builder)->local_group_id,
                    spec.image_id, ctx);
  }), 0);
}

template <typename I>
void BootstrapRequest<I>::handle_remove_group_member(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed removing stale group member: " << cpp_strerror(r) << dendl;
    // An image operation failure must not be reported as group removal.
    finish(r == -ENOENT ? -EAGAIN : r);
    return;
  }

  if (!m_remove_group_images.empty()) {
    remove_next_group_member();
    return;
  }

  if (!m_add_group_images.empty()) {
    add_next_group_member();
    return;
  }

  complete_reconcile();
}

template <typename I>
void BootstrapRequest<I>::add_next_group_member() {

  auto spec = m_add_group_images.front();
  m_add_group_images.pop_front();

  dout(10) << "adding image_id=" << spec.image_id << " to local group "
           << (*m_state_builder)->local_group_id << dendl;

  auto ctx = create_context_callback<BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_add_group_member>(this);

  // Use the mirroring-aware request here.
  auto req = librbd::group::AddImageRequest<I>::create(m_local_io_ctx,
    (*m_state_builder)->local_group_id, m_local_io_ctx, spec.image_id, ctx);

  req->send();
}

template <typename I>
void BootstrapRequest<I>::handle_add_group_member(int r) {
  dout(10) << "r=" << r << dendl;

  if (r == -EEXIST) {
    // EEXIST means the image still belongs to another group. This is expected
    // on the secondary while the old group prunes snapshots before releasing
    // the image. It does not mean the groups have conflicting snapshot histories,
    // so reporting split-brain would be misleading. A user's group image-add
    // request still returns EEXIST when the image belongs to another group.
    // During secondary group bootstrap, convert it to EINPROGRESS to report
    // the membership wait and retry after the old group releases the image.
    finish(-EINPROGRESS);
    return;
  } else if (r < 0) {
    derr << "failed adding missing group member: " << cpp_strerror(r) << dendl;
    // An image operation failure must not be reported as group removal.
    finish(r == -ENOENT ? -EAGAIN : r);
    return;
  }

  if (!m_add_group_images.empty()) {
    add_next_group_member();
    return;
  }

  complete_reconcile();
}

template <typename I>
void BootstrapRequest<I>::complete_reconcile() {
  dout(10) << dendl;
  // Live membership can already match after a failed attempt. Use the last
  // complete snapshot to retry notifications for unfinished membership changes.
  std::set<std::string> group_images;
  for (const auto& [global_image_id, remote] : m_target_remote_images) {
    group_images.insert(global_image_id);
  }

  // Local ownership follows the selected snapshot. The primary can already
  // have detached an image that this secondary still needs for that snapshot.
  // Ownership updates use synchronous reads. Run them on the work queue,
  // outside the RADOS completion that finished membership reconciliation.
  auto ctx = new LambdaContext([this, group_images](int r) {
    auto on_finish = new LambdaContext([this](int r) {
      if (r == 0) {
        r = create_replayers();
      }
      m_on_finish->complete(r);
    });
    std::vector<std::pair<std::string, std::string>> attached_images;
    std::vector<std::pair<std::string, std::string>> detached_images;
    if (r == 0) {
      r = update_local_mirror_images(group_images, &attached_images,
                                    &detached_images);
      if (r == -ENOENT) {
        // Missing image metadata needs a retry, not group removal.
        r = -EAGAIN;
      }
    }
    if (r < 0) {
      derr << "failed to update local mirror ownership: "
           << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }

    auto gather = new C_Gather(g_ceph_context, on_finish);
    for (const auto& [image_id, global_image_id] : detached_images) {
      librbd::MirroringWatcher<I>::notify_group_membership_updated(
        m_local_io_ctx, image_id, global_image_id,
        (*m_state_builder)->local_group_id, m_global_group_id,
        group_images.size(), librbd::mirroring_watcher::GROUP_MEMBERSHIP_DETACH,
        gather->new_sub());
    }
    for (const auto& [image_id, global_image_id] : attached_images) {
      librbd::MirroringWatcher<I>::notify_group_membership_updated(
        m_local_io_ctx, image_id, global_image_id,
        (*m_state_builder)->local_group_id, m_global_group_id,
        group_images.size(), librbd::mirroring_watcher::GROUP_MEMBERSHIP_ATTACH,
        gather->new_sub());
    }
    gather->activate();
  });
  m_threads->work_queue->queue(ctx, 0);
}

template <typename I>
int BootstrapRequest<I>::update_local_mirror_images(
    const std::set<std::string>& group_images,
    std::vector<std::pair<std::string, std::string>>* attached_images,
    std::vector<std::pair<std::string, std::string>>* detached_images) {
  dout(10) << "target members=" << group_images << dendl;
  // A complete snapshot means its membership notifications succeeded. Keep
  // this saved membership separate from live links changed by a failed attempt.
  std::set<cls::rbd::GroupImageSpec> previous_images;
  if (m_last_complete_local_snap != nullptr) {
    for (const auto& snap : m_last_complete_local_snap->snaps) {
      previous_images.insert({snap.image_id, snap.pool});
    }
  }

  for (const auto& [global_image_id, local] : (*m_state_builder)->local_images) {
    if (!group_images.contains(global_image_id) &&
        !m_local_group_ctx->pending_detach_images.contains(global_image_id)) {
      previous_images.insert({local.second, local.first});
    }
  }

  for (const auto& spec : previous_images) {
    cls::rbd::MirrorImage mirror_image;
    int r = librbd::cls_client::mirror_image_get(
      &m_local_io_ctx, spec.image_id, &mirror_image);
    // Report missing mirror metadata so bootstrap retries ownership recovery.
    if (r < 0) {
      return r;
    }
    if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      return -EAGAIN;
    }
    if (group_images.contains(mirror_image.global_image_id) ||
        m_local_group_ctx->pending_detach_images.contains(
          mirror_image.global_image_id)) {
      continue;
    }
    cls::rbd::GroupSpec group_spec;
    r = librbd::cls_client::image_group_get(
      &m_local_io_ctx, librbd::util::header_name(spec.image_id), &group_spec);
    if (r < 0) {
      return r;
    }
    if (group_spec.is_valid()) {
      if (group_spec != cls::rbd::GroupSpec{
            (*m_state_builder)->local_group_id, m_local_io_ctx.get_id()}) {
        continue;
      }
      return -EAGAIN;
    }
    // All old references and local membership have been removed.
    if (mirror_image.type != cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE) {
      mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE;
      r = librbd::cls_client::mirror_image_set(
        &m_local_io_ctx, spec.image_id, mirror_image);
      if (r < 0) {
        return r;
      }
    }
    detached_images->emplace_back(spec.image_id, mirror_image.global_image_id);
  }

  for (const auto& global_image_id : group_images) {
    std::string local_image_id;
    int r = get_local_image_id(global_image_id, &local_image_id);
    if (r == -ENOENT) {
      continue; // The group ImageReplayer will create this member.
    } else if (r < 0) {
      return r;
    }

    const bool previous_image = previous_images.contains(
      {local_image_id, m_local_io_ctx.get_id()});
    cls::rbd::MirrorImage mirror_image;
    r = librbd::cls_client::mirror_image_get(
      &m_local_io_ctx, local_image_id, &mirror_image);
    if (r < 0) {
      return r;
    }
    // Previous members completed creation. Retry an unexpected state without
    // applying recovery intended for new or recreated local images.
    if (previous_image &&
        mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      return -EAGAIN;
    }
    // Saved members already completed group-link and type setup. A new
    // local image-id still needs those steps, even with the same global id.
    if (!previous_image) {
      if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLING) {
        // A competing standalone creator can leave this image half removed.
        // Mark it for group recovery and request release of the standalone
        // owner. The group image replayer can retry removal after release.
        if (mirror_image.type != cls::rbd::MIRROR_IMAGE_TYPE_GROUP) {
          mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_GROUP;
          r = librbd::cls_client::mirror_image_set(
            &m_local_io_ctx, local_image_id, mirror_image);
          if (r < 0) {
            return r;
          }
        }
        attached_images->emplace_back(local_image_id, global_image_id);
        continue;
      }
      if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_CREATING) {
        // Request standalone release even before image creation has finished.
        // ATTACH queues the handover. Image preparation must still retry any
        // failed cleanup while the old owner is stopping.
        attached_images->emplace_back(local_image_id, global_image_id);
        continue;
      }

      if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
        return -EAGAIN;
      }

      cls::rbd::GroupSpec group_spec;
      r = librbd::cls_client::image_group_get(
        &m_local_io_ctx, librbd::util::header_name(local_image_id), &group_spec);
      if (r < 0) {
        return r;
      }
      if (group_spec != cls::rbd::GroupSpec{
            (*m_state_builder)->local_group_id, m_local_io_ctx.get_id()}) {
        return -EAGAIN;
      }

      if (mirror_image.type != cls::rbd::MIRROR_IMAGE_TYPE_GROUP) {
        mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_GROUP;
        r = librbd::cls_client::mirror_image_set(
          &m_local_io_ctx, local_image_id, mirror_image);
        if (r < 0) {
          return r;
        }
      }
    }

    // Retry unfinished additions. Existing local GROUP ownership is preserved
    // by ImageMap even when the remote image has already become standalone.
    if (!previous_image) {
      attached_images->emplace_back(local_image_id, global_image_id);
    }
  }
  return 0;
}

template <typename I>
int BootstrapRequest<I>::create_replayers() {
  dout(10) << dendl;

  std::string remote_fsid;
  librados::Rados remote_rados(m_remote_io_ctx);
  int r = remote_rados.cluster_fsid(&remote_fsid);
  if (r < 0) {
    derr << "failed to retrieve remote cluster fsid: " << cpp_strerror(r)
	 << dendl;
    return r;
  }

  auto state_builder = *m_state_builder;

  const auto& owned_remote_images = m_owned_remote_images.empty() ?
    m_target_remote_images : m_owned_remote_images;

  std::set<std::string> desired_global_image_ids;
  if (state_builder->is_local_primary()) {
    for (const auto &[global_image_id, _] : state_builder->local_images) {
      desired_global_image_ids.insert(global_image_id);
    }
  } else if (!state_builder->remote_group_id.empty()) {
    for (const auto &[global_image_id, _] : owned_remote_images) {
      desired_global_image_ids.insert(global_image_id);
    }
  }

  // Remove replayers outside both the selected membership and pending cleanup.
  for (auto it = m_image_replayers->begin(); it != m_image_replayers->end();) {

    auto image_replayer = it->second;
    ceph_assert(image_replayer != nullptr);

    const auto &global_image_id = image_replayer->get_global_image_id();

    if (!desired_global_image_ids.contains(global_image_id)) {
      dout(10) << "removing stale image replayer for global image id: "
               << global_image_id << dendl;

      ceph_assert(image_replayer->is_stopped());
      image_replayer->destroy();
      it = m_image_replayers->erase(it);
      continue;
    }

    ++it;
  }

  if (state_builder->is_local_primary()) {
    // The ImageReplayers are required to run even when the group
    // is primary in order to update the image status for the
    // mirror pool status to be healthy.
    for (auto &[global_image_id, p] : state_builder->local_images) {
      auto &local_pool_id = p.first;
      bool is_image_replayer_exists = std::any_of(
        m_image_replayers->begin(), m_image_replayers->end(),
        [&global_image_id](const auto& entry) {
          return entry.second->get_global_image_id() == global_image_id;
        });
      if (is_image_replayer_exists) {
        dout(10) << "image replayer for global image id: " << global_image_id
                 << " already exists" << dendl;
        continue;
      }

      m_image_replayers->emplace_back(librados::IoCtx(), nullptr);
      auto &local_io_ctx = m_image_replayers->back().first;
      auto &image_replayer = m_image_replayers->back().second;

      LocalPoolMeta local_pool_meta;
      r = m_pool_meta_cache->get_local_pool_meta(local_pool_id,
                                                 &local_pool_meta);
      if (r < 0 || local_pool_meta.mirror_uuid.empty()) {
        if (r == 0 || r == -ENOENT) {
          r = -EINVAL;
        }
        derr << "failed to retrieve mirror uuid from local image pool" << dendl;
        break;
      }

      r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
                                     local_pool_id, {}, &local_io_ctx);
      if (r < 0) {
        derr << "failed to open local image pool " << local_pool_id << ": "
             << cpp_strerror(r) << dendl;
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        break;
      }

      int64_t remote_pool_id = remote_rados.pool_lookup(
          local_io_ctx.get_pool_name().c_str());

      RemotePoolMeta remote_pool_meta;
      r = m_pool_meta_cache->get_remote_pool_meta(remote_fsid, remote_pool_id,
                                                  &remote_pool_meta);
      if (r < 0 || remote_pool_meta.mirror_peer_uuid.empty()) {
        derr << "failed to retrieve mirror peer uuid from remote image pool"
             << dendl;
        r = -ENOENT;
        break;
      }

      librados::IoCtx remote_io_ctx;
      r = librbd::util::create_ioctx(m_remote_io_ctx, "remote image pool",
                                     remote_pool_id, {}, &remote_io_ctx);
      if (r < 0) {
        derr << "failed to open remote image pool " << remote_pool_id << ": "
             << cpp_strerror(r) << dendl;
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        break;
      }

      image_replayer = ImageReplayer<I>::create(
        local_io_ctx, m_local_group_ctx, local_pool_meta.mirror_uuid,
        global_image_id, m_threads, m_instance_watcher, m_local_status_updater,
        m_cache_manager_handler, m_pool_meta_cache);

      // TODO only a single peer is currently supported
      image_replayer->add_peer({local_pool_meta.mirror_uuid, remote_io_ctx,
                                remote_pool_meta, m_remote_status_updater});
    }
  } else if (!state_builder->remote_group_id.empty()) {
    // Keep owners for both selected members and detached images whose older
    // local group snapshots still require cleanup.
    for (auto &[global_image_id, p] : owned_remote_images) {
      auto &remote_pool_id = p.first;
      bool is_image_replayer_exists = std::any_of(
        m_image_replayers->begin(), m_image_replayers->end(),
        [&global_image_id](const auto& entry) {
          return entry.second->get_global_image_id() == global_image_id;
        });
      if (is_image_replayer_exists) {
        dout(10) << "image replayer for global image id: " << global_image_id
                 << " already exists" << dendl;
        continue;
      }

      m_image_replayers->emplace_back(librados::IoCtx(), nullptr);
      auto &local_io_ctx = m_image_replayers->back().first;
      auto &image_replayer = m_image_replayers->back().second;

      RemotePoolMeta remote_pool_meta;
      r = m_pool_meta_cache->get_remote_pool_meta(remote_fsid, remote_pool_id,
                                                  &remote_pool_meta);
      if (r < 0 || remote_pool_meta.mirror_peer_uuid.empty()) {
        derr << "failed to retrieve mirror peer uuid from remote image pool"
             << dendl;
        r = -ENOENT;
        break;
      }

      librados::IoCtx remote_io_ctx;
      r = librbd::util::create_ioctx(m_remote_io_ctx, "remote image pool",
                                     remote_pool_id, {}, &remote_io_ctx);
      if (r < 0) {
        derr << "failed to open remote image pool " << remote_pool_id << ": "
             << cpp_strerror(r) << dendl;
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        break;
      }

      int64_t local_pool_id = librados::Rados(m_local_io_ctx).pool_lookup(
          remote_io_ctx.get_pool_name().c_str());

      LocalPoolMeta local_pool_meta;
      r = m_pool_meta_cache->get_local_pool_meta(local_pool_id,
                                                 &local_pool_meta);
      if (r < 0 || local_pool_meta.mirror_uuid.empty()) {
        if (r == 0 || r == -ENOENT) {
          r = -EINVAL;
        }
        derr << "failed to retrieve mirror uuid from local image pool" << dendl;
        break;
      }

      r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
                                     local_pool_id, {}, &local_io_ctx);
      if (r < 0) {
        derr << "failed to open local image pool " << local_pool_id << ": "
             << cpp_strerror(r) << dendl;
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        break;
      }

      image_replayer = ImageReplayer<I>::create(
        local_io_ctx, m_local_group_ctx, local_pool_meta.mirror_uuid,
        global_image_id, m_threads, m_instance_watcher, m_local_status_updater,
        m_cache_manager_handler, m_pool_meta_cache);

      // TODO only a single peer is currently supported
      image_replayer->add_peer({local_pool_meta.mirror_uuid, remote_io_ctx,
                                remote_pool_meta, m_remote_status_updater});
    }
  }

  if (r < 0) {
    for (auto &[_, image_replayer] : *m_image_replayers) {
      delete image_replayer;
    }
    m_image_replayers->clear();
    return r;
  }

  return 0;
}

template <typename I>
void BootstrapRequest<I>::get_local_group_meta() {
  dout(10) << dendl;

  *m_resync_requested = false;
  librados::ObjectReadOperation op;
  librbd::cls_client::metadata_get_start(&op, RBD_GROUP_RESYNC);

  m_out_bl.clear();

  std::string group_header_oid = librbd::util::group_header_name(
        (*m_state_builder)->local_group_id);
  auto aio_comp = create_rados_callback<
    BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_get_local_group_meta>(this);

  int r = m_local_io_ctx.aio_operate(group_header_oid, aio_comp,
                                     &op, &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void BootstrapRequest<I>::handle_get_local_group_meta(int r) {
  dout(10) << "r=" << r << dendl;

  std::string data;
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::metadata_get_finish(&it, &data);
    if (r == 0) {
      *m_resync_requested = true;
    }
  }
  if (r < 0 && r != -ENOENT) {
    derr << "failed to get group meta: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  if (*m_resync_requested || (*m_state_builder)->local_mirror_group.state ==
                              cls::rbd::MIRROR_GROUP_STATE_DISABLING) {
    // Resume ordinary removal too, without turning it into a resync.
    remove_local_group();
    return;
  }
  finish(0);
}

} // namespace group_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::group_replayer::BootstrapRequest<librbd::ImageCtx>;
