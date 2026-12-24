// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Replayer.h"
#include "DetachImageRequest.h"
#include "GroupMirrorStateUpdateRequest.h"
#include "GroupSnapshotUtils.h"
#include "RemoveImageSnapshotRequest.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_key.h"
#include "librbd/api/Group.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/group/ListSnapshotsRequest.h"
#include "include/stringify.h"
#include "common/Timer.h"
#include "cls/rbd/cls_rbd_client.h"
#include "json_spirit/json_spirit.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Utils.h"
#include "tools/rbd_mirror/ImageReplayer.h"
#include "tools/rbd_mirror/InstanceWatcher.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/snapshot/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::group_replayer::Replayer: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {
namespace group_replayer {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace {

const uint32_t MAX_RETURN = 1024;

const cls::rbd::GroupSnapshot* get_latest_complete_mirror_group_snapshot(
    const std::vector<cls::rbd::GroupSnapshot>& gp_snaps) {
  for (auto it = gp_snaps.rbegin(); it != gp_snaps.rend(); ++it) {
    auto gp_snap_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
      &it->snapshot_namespace);
    if (gp_snap_ns != nullptr) {
      if (is_mirror_group_snapshot_complete(it->state, gp_snap_ns->complete)) {
        return &*it;
      }
    }
  }
  return nullptr;
}

bool is_group_primary(const std::vector<cls::rbd::GroupSnapshot>& gp_snaps) {
  if (gp_snaps.empty()) {
    return false;
  }

  auto gp_snap = gp_snaps.rbegin();
  auto gp_snap_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
      &gp_snap->snapshot_namespace);
  if (gp_snap_ns &&
      gp_snap_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY) {
    return true;
  }

  return false;
}

int get_group_snapshot_timestamp(librados::IoCtx& group_ioctx,
                                 const cls::rbd::GroupSnapshot& group_snap,
                                 utime_t* timestamp) {
  // Set timestamp for an empty group snapshot as zero
  if (group_snap.snaps.empty()) {
    *timestamp = utime_t(0, 0);
    return 0;
  }

  cls::rbd::SnapshotInfo image_snap_info;
  std::vector<utime_t> timestamps;
  for (const auto& image_snap : group_snap.snaps) {
    // TODO: Fetch the member image's snapshot info using the member image's
    // IoCtx. Below assumes that the member images are in the group's pool.
    int r = librbd::cls_client::snapshot_get(
      &group_ioctx, librbd::util::header_name(image_snap.image_id),
      image_snap.snap_id, &image_snap_info);
    if (r < 0) {
      return r;
    }
    timestamps.push_back(image_snap_info.timestamp);
  }
  *timestamp = *std::min_element(timestamps.begin(), timestamps.end());
  return 0;
}

std::string prepare_non_primary_mirror_snap_name(
    const std::string &global_group_id,
    const std::string &snap_id) {
  std::stringstream ind_snap_name_stream;
  ind_snap_name_stream << ".mirror.non-primary."
                       << global_group_id << "." << snap_id;
  return ind_snap_name_stream.str();
}

} // anonymous namespace

template <typename I>
Replayer<I>::Replayer(
    Threads<I>* threads,
    librados::IoCtx &local_io_ctx,
    librados::IoCtx &remote_io_ctx,
    const std::string &global_group_id,
    const std::string& local_mirror_uuid,
    const std::string& local_mirror_peer_uuid,
    PoolMetaCache* pool_meta_cache,
    std::string local_group_id,
    std::string remote_group_id,
    GroupCtx *local_group_ctx,
    InstanceWatcher<I> *instance_watcher,
    std::list<std::pair<librados::IoCtx, ImageReplayer<I> *>> *image_replayers)
  : m_threads(threads),
    m_local_io_ctx(local_io_ctx),
    m_remote_io_ctx(remote_io_ctx),
    m_global_group_id(global_group_id),
    m_local_mirror_uuid(local_mirror_uuid),
    m_local_mirror_peer_uuid(local_mirror_peer_uuid),
    m_pool_meta_cache(pool_meta_cache),
    m_local_group_id(local_group_id),
    m_remote_group_id(remote_group_id),
    m_local_group_ctx(local_group_ctx),
    m_instance_watcher(instance_watcher),
    m_image_replayers(image_replayers),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "rbd::mirror::group_replayer::Replayer", this))) {
  dout(10) << m_global_group_id << ", local_mirror_peer_uuid="
           << m_local_mirror_peer_uuid << dendl;
}

template <typename I>
Replayer<I>::~Replayer() {
  dout(10) << m_global_group_id << dendl;

  ceph_assert(m_state == STATE_COMPLETE);
}

template <typename I>
bool Replayer<I>::is_replay_interrupted(std::unique_lock<ceph::mutex>* locker) {

  if (m_state == STATE_COMPLETE) {
    locker->unlock();
    return true;
  }

  return false;
}

template <typename I>
void Replayer<I>::schedule_load_group_snapshots() {

  std::lock_guard timer_locker{m_threads->timer_lock};
  std::lock_guard locker{m_lock};

  if (m_state != STATE_REPLAYING && m_state != STATE_IDLE) {
    return;
  }

  if (m_load_snapshots_task != nullptr) {
    return;
  }

  dout(10) << dendl;

  m_load_snapshots_task = create_context_callback<
    Replayer<I>,
    &Replayer<I>::handle_schedule_load_group_snapshots>(this);

  m_threads->timer->add_event_after(5, m_load_snapshots_task);
}

template <typename I>
void Replayer<I>::handle_schedule_load_group_snapshots(int r) {
  dout(10) << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_threads->timer_lock));

  ceph_assert(m_load_snapshots_task != nullptr);
  m_load_snapshots_task = nullptr;

  // Validation can set snapshot limits under the image replayer lock.
  // Image replayer startup takes that lock before timer_lock, so queue
  // validation outside the timer callback to keep the same lock order.
  m_in_flight_op_tracker.start_op();
  auto ctx = new LambdaContext([this](int) {
    {
      std::unique_lock locker{m_lock};
      if (m_state == STATE_REPLAYING || m_state == STATE_IDLE) {
        m_state = STATE_REPLAYING;

        bool retry_validate = m_retry_validate_snap;
        m_retry_validate_snap = false;
        if (retry_validate && !m_local_group_snaps.empty() &&
            !m_check_creating_snaps) {
          validate_local_group_snapshots(&locker);
        } else {
          load_replayer(&locker);
        }
      }
    }
    m_in_flight_op_tracker.finish_op();
  });
  m_threads->work_queue->queue(ctx, 0);
}

template <typename I>
void Replayer<I>::cancel_load_group_snapshots() {
  dout(10) << dendl;

  std::unique_lock timer_locker{m_threads->timer_lock};
  if (m_load_snapshots_task != nullptr) {
    dout(10) << dendl;

    if (m_threads->timer->cancel_event(m_load_snapshots_task)) {
      m_load_snapshots_task = nullptr;
    }
  }
}

template <typename I>
void Replayer<I>::handle_replay_complete(std::unique_lock<ceph::mutex>* locker,
                                         int r, const std::string &desc) {
  dout(10) << "r=" << r << ", desc=" << desc << dendl;

  if (m_error_code == 0) {
    m_error_code = r;
    m_error_description = desc;
  }

  if (m_state != STATE_REPLAYING && m_state != STATE_IDLE) {
    return;
  }

  m_state = STATE_COMPLETE;
  notify_group_listener();
}

template <typename I>
void Replayer<I>::notify_group_listener() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  dout(10) << dendl;

  Context *ctx = new LambdaContext([this](int) {
      m_local_group_ctx->listener->handle_notification();
      m_in_flight_op_tracker.finish_op();
      });
  m_in_flight_op_tracker.start_op();
  m_threads->work_queue->queue(ctx, 0);
}

template <typename I>
void Replayer<I>::local_group_image_list_by_id(bufferlist* out_bl_ptr,
    std::vector<cls::rbd::GroupImageStatus>* local_images_ptr,
    Context* on_finish) {

  // input validation
  ceph_assert(out_bl_ptr != nullptr);
  ceph_assert(local_images_ptr != nullptr);
  ceph_assert(on_finish != nullptr);

  librados::ObjectReadOperation op;
  cls::rbd::GroupImageSpec start_after;

  if (!local_images_ptr->empty()) {
    start_after = local_images_ptr->rbegin()->spec;
  }

  librbd::cls_client::group_image_list_start(&op, start_after, MAX_RETURN);
  out_bl_ptr->clear();

  auto aio_comp = create_rados_callback(
    new LambdaContext([this, out_bl_ptr, local_images_ptr, on_finish](int r) {
      handle_local_group_image_list_by_id(r, out_bl_ptr, local_images_ptr,
                                          on_finish);
    }));

  int r = m_local_io_ctx.aio_operate(
      librbd::util::group_header_name(m_local_group_id), aio_comp, &op,
                                      out_bl_ptr);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void Replayer<I>::handle_local_group_image_list_by_id(
    int r, bufferlist* out_bl_ptr,
    std::vector<cls::rbd::GroupImageStatus>* local_images_ptr,
    Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  std::vector<cls::rbd::GroupImageStatus> image_id_pages;
  if (r == 0) {
    auto iter = out_bl_ptr->cbegin();
    r = librbd::cls_client::group_image_list_finish(&iter, &image_id_pages);
  }

  if (r < 0) {
    derr << "error listing local group images: " << cpp_strerror(r)
         << dendl;
    on_finish->complete(r);
    return;
  }

  // reserve space and append new images
  local_images_ptr->reserve(local_images_ptr->size() + image_id_pages.size());
  local_images_ptr->insert(local_images_ptr->end(),
      std::make_move_iterator(image_id_pages.begin()),
      std::make_move_iterator(image_id_pages.end()));

  if (image_id_pages.size() == MAX_RETURN) {
    local_group_image_list_by_id(out_bl_ptr, local_images_ptr, on_finish);
    return;
  }

  dout(10) << "completed listing local images: count="
           << local_images_ptr->size() << dendl;
  on_finish->complete(0);
}

template <typename I>
void Replayer<I>::validate_image_snaps_sync_complete(
    const cls::rbd::GroupSnapshot &local_snap, Context *on_finish) {
  dout(10) << "group snap_id: " << local_snap.id << dendl;

  if (m_snapshot_start.is_zero()) {
    // The mirror group snapshot's start time being zero and the group snapshot
    // being incomplete indicate that the mirror daemon was restarted. So reset
    // the mirror group snap's start time that is used to calculate the total
    // time taken to complete the syncing of the mirror group snap as best as
    // we can.
    m_snapshot_start = ceph_clock_now();
  }

  auto snap_type = cls::rbd::get_group_snap_namespace_type(
      local_snap.snapshot_namespace);

  if (snap_type != cls::rbd::GROUP_SNAPSHOT_NAMESPACE_TYPE_MIRROR) {
    user_snapshot_complete(local_snap.id, on_finish);
  } else {
    mirror_snapshot_complete(local_snap.id, on_finish);
  }
}

template <typename I>
void Replayer<I>::init(Context* on_finish) {
  dout(10) << "m_global_group_id=" << m_global_group_id << dendl;

  ceph_assert(m_state == STATE_INIT);

  std::string remote_fsid;
  librados::Rados remote_rados(m_remote_io_ctx);
  int r = remote_rados.cluster_fsid(&remote_fsid);
  if (r < 0) {
    derr << "failed to retrieve remote cluster fsid: " << cpp_strerror(r)
	 << dendl;
    return;
  }

  RemotePoolMeta remote_pool_meta;
  r = m_pool_meta_cache->get_remote_pool_meta(
    remote_fsid, m_remote_io_ctx.get_id(), &remote_pool_meta);
  if (r < 0 || remote_pool_meta.mirror_peer_uuid.empty()) {
    derr << "failed to retrieve mirror peer uuid from remote pool" << dendl;
    m_state = STATE_COMPLETE;
    m_threads->work_queue->queue(on_finish, r);
    return;
  }

  m_remote_mirror_uuid = remote_pool_meta.mirror_uuid;
  m_remote_mirror_peer_uuid = remote_pool_meta.mirror_peer_uuid;
  dout(10) << "remote_mirror_uuid=" << m_remote_mirror_uuid
           << ", remote_mirror_peer_uuid=" << m_remote_mirror_peer_uuid << dendl;

  m_state = STATE_REPLAYING;

  on_finish->complete(0);

  m_update_group_state = true;
  {
    std::unique_lock locker{m_lock};
    load_replayer(&locker);
  }
}

template <typename I>
void Replayer<I>::validate_local_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << "m_local_group_id=" << m_local_group_id << dendl;

  m_in_flight_op_tracker.start_op();
  locker->unlock();

  // prepare gather context for async operations
  auto ctx = new LambdaContext([this](int) {
    std::unique_lock locker{m_lock};
    m_in_flight_op_tracker.finish_op();
    load_replayer(&locker);
  });

  C_Gather *gather_ctx = new C_Gather(g_ceph_context, ctx);

  // process snapshots requiring validation
  for (auto &local_snap : m_local_group_snaps) {
    // skip validation for already complete snapshots
    auto ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
        &local_snap.snapshot_namespace);
    if (local_snap.state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATED) {
      if (ns == nullptr) {
        // user group snapshot
        continue;
      }
      if (is_mirror_group_snapshot_complete(local_snap.state, ns->complete)) {
        continue;
      }
    }

    // skip validation for primary snapshots
    if (ns != nullptr && ns->is_primary()) {
      continue;
    }

    // Validate incomplete non-primary mirror or regular snapshots.
    validate_image_snaps_sync_complete(local_snap, gather_ctx->new_sub());
  }
  gather_ctx->activate();
}

template <typename I>
void Replayer<I>::load_replayer(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << "m_global_group_id=" << m_global_group_id << dendl;
  if (is_replay_interrupted(locker)) {
    return;
  }
  if (m_finishing_detach) {
    locker->unlock();
    return;
  }

  is_resync_requested(locker);
}

template <typename I>
void Replayer<I>::is_resync_requested(
    std::unique_lock<ceph::mutex>* locker) {

  librados::ObjectReadOperation op;
  librbd::cls_client::metadata_get_start(&op, RBD_GROUP_RESYNC);

  m_out_bl.clear();
  m_resync_requested = false;

  std::string group_header_oid = librbd::util::group_header_name(
      m_local_group_id);
  m_in_flight_op_tracker.start_op();
  auto aio_comp = create_rados_callback(
    new LambdaContext([this](int r) {
      handle_is_resync_requested(r);
      m_in_flight_op_tracker.finish_op();
    }));

  int r = m_local_io_ctx.aio_operate(group_header_oid, aio_comp,
                                     &op, &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void Replayer<I>::handle_is_resync_requested(int r) {
  std::unique_lock locker{m_lock};
  dout(10) << "r=" << r << dendl;

  if (is_replay_interrupted(&locker)) {
    return;
  }
  std::string value;
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::metadata_get_finish(&it, &value);
  }
  if (r < 0 && r != -ENOENT) {
    derr << "failed reading metadata: " << cpp_strerror(r) << dendl;
  } else if (r == 0) {
    dout(10) << "local group resync requested" << dendl;
    m_resync_requested = true;
  }

  if (m_resync_requested) {
    load_remote_group_snapshots(&locker);
    return;
  }
  load_local_group_snapshots(&locker);
}

template <typename I>
void Replayer<I>::load_remote_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {

  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  m_in_flight_op_tracker.start_op();
  m_remote_group_snaps.clear();

  auto ctx = new LambdaContext(
    [this] (int r) {
      handle_load_remote_group_snapshots(r);
      m_in_flight_op_tracker.finish_op();
  });

  auto req = librbd::group::ListSnapshotsRequest<I>::create(m_remote_io_ctx,
      m_remote_group_id, true, true, &m_remote_group_snaps, ctx);
  req->send();
}

template <typename I>
void Replayer<I>::handle_load_remote_group_snapshots(int r) {
  dout(10) << "r=" << r << dendl;

  std::unique_lock locker{m_lock};
  if (is_replay_interrupted(&locker)) {
    return;
  }

  if (r < 0) {  // may be remote group is deleted?
    derr << "error listing remote mirror group snapshots: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(&locker, r, "failed to list remote group snapshots");
    return;
  }

  for (auto remote_snap = m_remote_group_snaps.begin();
       remote_snap != m_remote_group_snaps.end(); ) {
    auto remote_snap_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
        &remote_snap->snapshot_namespace);
    if (remote_snap_ns == nullptr) {
      ++remote_snap;
      continue;
    }
    if (remote_snap_ns->mirror_peer_uuids.count(m_remote_mirror_peer_uuid) == 0) {
      dout(10) << "filtering out snapshot " << remote_snap->id
               << " with no matching mirror_peer_uuid in: "
               << remote_snap_ns->mirror_peer_uuids << " (expected: "
               << m_remote_mirror_peer_uuid << ")" << dendl;
      remote_snap = m_remote_group_snaps.erase(remote_snap);
    } else {
      ++remote_snap;
    }
  }

  if (m_resync_requested) {
    if (is_group_primary(m_remote_group_snaps)) { // remote group primary
      handle_replay_complete(&locker, 0, "resync requested");
      return;
    }
    load_local_group_snapshots(&locker);
    return;
  }
  scan_remote_group_snapshots(&locker);
}

template <typename I>
void Replayer<I>::load_local_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {

  m_in_flight_op_tracker.start_op();
  m_local_group_snaps.clear();

  auto ctx = new LambdaContext(
    [this] (int r) {
      handle_load_local_group_snapshots(r);
      m_in_flight_op_tracker.finish_op();
  });

  auto req = librbd::group::ListSnapshotsRequest<I>::create(m_local_io_ctx,
      m_local_group_id, true, true, &m_local_group_snaps, ctx);
  req->send();
}

template <typename I>
void Replayer<I>::handle_load_local_group_snapshots(int r) {
  dout(10) << "r=" << r << dendl;

  std::unique_lock locker{m_lock};
  if (is_replay_interrupted(&locker)) {
    return;
  }

  if (r < 0) {
    derr << "error listing local mirror group snapshots: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(&locker, r, "failed to list local group snapshots");
    return;
  }

  scan_local_group_snapshots(&locker);
}

template <typename I>
void Replayer<I>::scan_local_group_snapshots(
  std::unique_lock<ceph::mutex>* locker) {
  dout(10) << dendl;

  const cls::rbd::GroupSnapshot* prune_mirror_group_snap = nullptr;
  auto prune_creating_group_snaps =
    std::make_shared<std::vector<cls::rbd::GroupSnapshot>>();
  m_last_complete_local_snap = nullptr;
  m_last_local_snap = nullptr;
  for (const auto& local_snap : m_local_group_snaps) {
    auto mirror_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
      &local_snap.snapshot_namespace);
    // user snaps
    if (!mirror_ns) {
      if (m_check_creating_snaps &&
         local_snap.state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATING) {
        prune_creating_group_snaps->push_back(local_snap);
      }
      continue;
    }
    bool snap_complete = false;
    if ((mirror_ns->is_non_primary() || mirror_ns->is_primary()) &&
        is_mirror_group_snapshot_complete(local_snap.state,
                                          mirror_ns->complete)) {
      // last complete mirror snap
      m_last_complete_local_snap = &local_snap;
      snap_complete = true;
    }
    // last mirror snap
    m_last_local_snap = &local_snap;

    if ((mirror_ns->is_non_primary() || mirror_ns->is_primary()) &&
        snap_complete) {
      // Also consider older primary snapshots left after relocation.
      if (!prune_mirror_group_snap &&
          can_prune_complete_group_snapshot(*mirror_ns, m_local_mirror_peer_uuid)) {
        prune_mirror_group_snap = &local_snap;
      }
    } else if (mirror_ns->is_non_primary() && m_check_creating_snaps &&
               local_snap.state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATING) {
      prune_creating_group_snaps->push_back(local_snap);
    }
  }

  // Retain the newest complete mirror snapshot as the local sync point.
  if (prune_mirror_group_snap == m_last_complete_local_snap) {
    prune_mirror_group_snap = nullptr;
  }

  // We must determine whether the local group is already primary here.
  // Otherwise, if the remote group snapshots are unavailable for any reason,
  // replayer will incorrectly report an error status for the local group.
  m_retry_validate_snap = false;
  if (m_last_local_snap) {
    const auto& ns = std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
        m_last_local_snap->snapshot_namespace);
    if (ns.state != cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY) {
      // On restart, remove CREATING group snapshots and their image snapshots
      // before starting another copy attempt.
      if (!prune_creating_group_snaps->empty()) {
        m_in_flight_op_tracker.start_op();
        locker->unlock();
        prune_creating_group_snapshots(prune_creating_group_snaps);
        return;
      }
      if (ns.is_orphan()) {
        dout(5) << "local group being force promoted" << dendl;
        handle_replay_complete(locker, 0, "orphan (force promoting)");
        return;
      }
      if (m_last_local_snap != m_last_complete_local_snap) {
        // last local mirror snapshot is incomplete
        m_retry_validate_snap = true;
      }
    } else { // local is primary
      handle_replay_complete(locker, 0, "local group is primary");
      return;
    }
  }

  m_check_creating_snaps = false;
  if (prune_mirror_group_snap) {
    const auto& last_local_mirror_ns =
      std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
        m_last_local_snap->snapshot_namespace);
    const auto& prune_mirror_ns =
      std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
        prune_mirror_group_snap->snapshot_namespace);

    if (last_local_mirror_ns.state ==
          cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED &&
        prune_mirror_ns.state ==
          cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED &&
        !prune_mirror_ns.mirror_peer_uuids.empty()) {
      // The local group's last snapshot is a primary demoted snapshot, and
      // the non-primary demoted snapshot we want to prune still has peer
      // uuids set. This means the peer site has not yet synced the
      // corresponding non-primary demoted snapshot for local group's last
      // snapshot, so the two sites will not have common history and cannot be
      // reconciled. This snapshot must not be pruned, as the peer may still
      // need it to establish common history. Report split-brain.
      handle_replay_complete(locker, -EEXIST, "split-brain");
      return;
    }

    prune_mirror_group_snapshot(locker, prune_mirror_group_snap);
    return;
  }

  if (m_resync_requested) {
    m_resync_requested = false;
    scan_remote_group_snapshots(locker);
    return;
  }
  load_remote_group_snapshots(locker);
}

template <typename I>
void Replayer<I>::scan_remote_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << dendl;

  m_last_synced_remote_snap_id.clear();
  if (m_last_complete_local_snap != nullptr) {
    m_last_synced_remote_snap_id = m_last_complete_local_snap->id;
    m_update_group_state = false;
  }

  const cls::rbd::GroupSnapshotNamespaceMirror* last_local_mirror_ns = nullptr;
  if (m_last_local_snap != nullptr) {
    last_local_mirror_ns = &std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
      m_last_local_snap->snapshot_namespace);
  }

  m_remote_snap_ids.clear();
  m_pending_remote_mirror_snap = nullptr;
  if (!m_retry_validate_snap) {
    // pending user snapshots must survive validation retries
    // because completion processing still needs the user snapshots
    // associated with the mirror snapshot currently being synchronized
    m_pending_remote_user_snaps.clear();
  }

  bool local_snap_match_found = false;
  bool is_remote_demoted = false;
  std::vector<std::string> remote_snap_ids_to_unlink;

  for (auto remote_snap = m_remote_group_snaps.begin();
      remote_snap != m_remote_group_snaps.end(); ++remote_snap) {
    m_remote_snap_ids.insert(remote_snap->id);

    auto remote_mirror_ns =
      std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
          &remote_snap->snapshot_namespace);
    if (remote_mirror_ns) {
      is_remote_demoted = remote_mirror_ns->is_demoted();
    }
    if (m_last_local_snap && !local_snap_match_found) {
      // we have a local mirror snapshot
      if (last_local_mirror_ns->is_non_primary()) {
        if (m_last_local_snap->id == remote_snap->id) {
          local_snap_match_found = true;
          if (m_retry_validate_snap) {
            break;
          }
        } else {
          if (remote_mirror_ns &&
              remote_snap->id != m_last_synced_remote_snap_id) {
            remote_snap_ids_to_unlink.emplace_back(remote_snap->id);
          }
        }
      } else if (last_local_mirror_ns->state ==
                 cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED) {
        if (m_last_local_snap->id == remote_snap->id) {
          local_snap_match_found = true;
        }
      }
    } else if (!m_last_local_snap || local_snap_match_found) {
      if (remote_mirror_ns == nullptr) {
        if (remote_snap->state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATED) {
          dout(10) << "found remote user group snapshot to sync: "
                   << remote_snap->id << dendl;
          m_pending_remote_user_snaps.push_back(*remote_snap);
        }
      } else if (remote_mirror_ns->is_primary()) {
        if (is_mirror_group_snapshot_complete(remote_snap->state,
                                              remote_mirror_ns->complete)) {
          dout(10) << "found primary remote mirror group snapshot to sync: "
                   << remote_snap->id << dendl;
          m_pending_remote_mirror_snap = &(*remote_snap);
          break;
        }
      } else {
        dout(10) << "skipping non-primary remote group snapshot: "
                 << remote_snap->id << dendl;
      }
    }
  }

  if (m_last_local_snap && !local_snap_match_found) {
    derr << "split-brain detected: failed to find matching "
         << "snapshot in remote group: "
         << "local_snap_id=" << m_last_local_snap->id << dendl;
    handle_replay_complete(locker, -EEXIST, "split-brain");
    return;
  }

  if (!remote_snap_ids_to_unlink.empty()) {
    // This case occurs when the previous sync cycle was interrupted
    // (due to a crash or daemon failure) before performing unlink at
    // the end. Unlinking the peer completes the outstanding cleanup
    // and the previous interrupted cycle, after which we reload the
    // replayer to start a new sync cycle.
    auto remote_snap_id = *remote_snap_ids_to_unlink.begin();
    m_in_flight_op_tracker.start_op();
    auto on_unlink = new LambdaContext([this](int r) {
      std::unique_lock locker{m_lock};
      m_in_flight_op_tracker.finish_op();
      if (r < 0) {
        handle_replay_complete(
          &locker, r, "failed to unlink peer from mirror group snapshot");
        return;
      }
      load_replayer(&locker);
      return;
    });
    mirror_group_snapshot_unlink_peer(locker, remote_snap_id, on_unlink);
    return;
  }

  if (m_retry_validate_snap) {
    dout(10) << "continue syncing incomplete mirror group snapshot "
             << "group_snap_id=" << m_last_local_snap->id << dendl;
    locker->unlock();
    schedule_load_group_snapshots();
    return;
  }

  if (m_pending_remote_mirror_snap) {
    is_rename_requested();
    return;
  }

  if (is_remote_demoted && last_local_mirror_ns->state ==
      cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED) {
    dout(10) << "remote group demoted and synced" << dendl;
    handle_replay_complete(locker, -EREMOTEIO, "remote group demoted");
    return;
  }

  dout(10) << "all remote mirror snapshots synced: idling waiting for new "
           << "mirror snapshot" << dendl;
  ceph_assert(m_state == STATE_REPLAYING);
  m_state = STATE_IDLE;
  locker->unlock();
  schedule_load_group_snapshots();
}

template <typename I>
void Replayer<I>::is_rename_requested() {
  dout(10) << "m_local_group_id=" << m_local_group_id << dendl;

  librados::ObjectReadOperation op;
  librbd::cls_client::dir_get_name_start(&op, m_remote_group_id);
  m_out_bl.clear();
  m_in_flight_op_tracker.start_op();
  auto comp = create_rados_callback(new LambdaContext([this](int r) {
      handle_is_rename_requested(r);
      m_in_flight_op_tracker.finish_op();
    }));

  int r = m_remote_io_ctx.aio_operate(RBD_GROUP_DIRECTORY, comp, &op,
                                      &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void Replayer<I>::handle_is_rename_requested(int r) {
  std::unique_lock locker{m_lock};
  dout(10) << "r=" << r << dendl;

  if (is_replay_interrupted(&locker)) {
    return;
  }
  std::string remote_group_name;
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = librbd::cls_client::dir_get_name_finish(&iter, &remote_group_name);
  }
  if (r < 0) {
    derr << "failed to retrieve remote group name: " << cpp_strerror(r)
         << dendl;
  } else if (r == 0 && m_local_group_ctx &&
             m_local_group_ctx->name != remote_group_name) {
    dout(10) << "remote group renamed" << dendl;
    handle_replay_complete(&locker, 0, "remote group renamed");
    return;
  }

  prune_user_group_snapshots(&locker);
}

template <typename I>
void Replayer<I>::prune_user_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  dout(20) << dendl;
  m_refresh_snaps = false;

  // prune all eligible user snapshots in a single replayer cycle
  int r = 0;
  for (auto& local_snap : m_local_group_snaps) {
    auto snap_type = cls::rbd::get_group_snap_namespace_type(
        local_snap.snapshot_namespace);
    if (snap_type != cls::rbd::GROUP_SNAPSHOT_NAMESPACE_TYPE_USER) {
      continue;
    }

    if (m_remote_snap_ids.contains(local_snap.id)) {
      continue;
    }

    dout(10) << "pruning user group snap in-progress: " << local_snap.name
             << ", with id: " << local_snap.id << dendl;
    m_in_flight_op_tracker.start_op();
    r = prune_group_snapshot(&local_snap, locker);
    m_in_flight_op_tracker.finish_op();
    if (r != 0) {
      break;
    }
  }
  // Retry later if image snapshot removal is pending.
  // Reload snapshots if any group snapshots were removed.
  // Otherwise, prepare the next mirror snapshot for synchronization.
  if (r == -EAGAIN) { // retry later
    locker->unlock();
    // Allow some time for the ImageReplayer to complete pending prune operations before retrying.
    schedule_load_group_snapshots();
    return;
  }

  if (r < 0) {
    derr << "failed to prune user group snapshots" << cpp_strerror(r)
         << dendl;
    locker->unlock();
    schedule_load_group_snapshots();
    return;
  }

  if (m_refresh_snaps) {
    m_refresh_snaps = false;
    load_replayer(locker); // immediately reload
    return;
  }

  prepare_group_snapshot(locker);
}

template <typename I>
void Replayer<I>::prepare_group_snapshot(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << "mirror_snap_id=" << m_pending_remote_mirror_snap->id << dendl;

  m_pending_local_image_snaps.clear();
  m_local_group_images.clear();
  m_out_bl.clear();

  m_in_flight_op_tracker.start_op();
  locker->unlock();
  local_group_image_list_by_id(&m_out_bl, &m_local_group_images,
    new LambdaContext([this](int r) {
      handle_prepare_group_snapshot(r);
      m_in_flight_op_tracker.finish_op();
    }));
}

template <typename I>
void Replayer<I>::handle_prepare_group_snapshot(int r) {
  std::unique_lock locker{m_lock};

  if (is_replay_interrupted(&locker)) {
    return;
  }

  if (r < 0) {
    derr << "failed to load local group images: " << cpp_strerror(r) << dendl;
    handle_replay_complete(&locker, r, "failed to load group membership");
    return;
  }

  if (!mirror_snapshot_membership_matches(m_pending_remote_mirror_snap,
        m_local_group_images, &m_pending_local_image_snaps, &locker)) {

    if (is_replay_interrupted(&locker)) {
      return;
    }
    dout(5) << "group membership changed, reloading snapshots" << dendl;

    handle_replay_complete(&locker, -EAGAIN, "membership changed");
    return;
  }

  m_local_group_images.clear();
  m_out_bl.clear();

  create_user_group_snapshots(&locker);
}

template <typename I>
void Replayer<I>::create_user_group_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  if (m_pending_remote_user_snaps.empty()) {
     create_mirror_group_snapshot(locker);
     return;
  }
  dout(10) << dendl;

  auto ctx = new LambdaContext([this](int r) {
    handle_create_user_group_snapshots(r);
    m_in_flight_op_tracker.finish_op();
  });
  auto gather_ctx = new C_Gather(g_ceph_context, ctx);

  m_in_flight_op_tracker.start_op();
  for (auto& user_snap : m_pending_remote_user_snaps) {
    create_user_group_snapshot(&user_snap, gather_ctx->new_sub());
  }
  locker->unlock();
  gather_ctx->activate();
}

template <typename I>
void Replayer<I>::handle_create_user_group_snapshots(int r) {
  dout(10) << "r=" << r << dendl;
  std::unique_lock locker{m_lock};

  if (is_replay_interrupted(&locker)) {
    return;
  }

  if (r < 0) {
    handle_replay_complete(&locker, r, "failed to create user group snapshots");
    return;
  }

  create_mirror_group_snapshot(&locker);
}

template <typename I>
void Replayer<I>::create_mirror_group_snapshot(
    std::unique_lock<ceph::mutex>* locker) {
  auto group_snap_id = m_pending_remote_mirror_snap->id;
  dout(10) << group_snap_id << dendl;

  if (m_snapshot_start.is_zero()) {
    m_snapshot_start = ceph_clock_now();
  }

  m_mirror_peer_uuids.clear();
  const auto& snap_ns = std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
      m_pending_remote_mirror_snap->snapshot_namespace);

  if (snap_ns.state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED) {
    get_mirror_peer_list(locker);
    return;
  }
  set_mirror_snapshot_metadata(locker,
    cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY);
}

template <typename I>
void Replayer<I>::get_mirror_peer_list(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << dendl;

  m_default_ns_ioctx.dup(m_local_io_ctx);
  m_default_ns_ioctx.set_namespace("");

  m_in_flight_op_tracker.start_op();
  librados::ObjectReadOperation op;
  librbd::cls_client::mirror_peer_list_start(&op);

  auto comp = create_rados_callback<
      Replayer<I>,
      &Replayer<I>::handle_get_mirror_peer_list>(this);

  m_out_bl.clear();
  int r = m_default_ns_ioctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void Replayer<I>::handle_get_mirror_peer_list(int r) {
  dout(10) << "r=" << r << dendl;

  std::unique_lock locker{m_lock};
  m_in_flight_op_tracker.finish_op();
  if (is_replay_interrupted(&locker)) {
    return;
  }

  std::vector<cls::rbd::MirrorPeer> peers;
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_peer_list_finish(&it, &peers);
  }

  if (r < 0) {
    derr << "error listing mirror peers" << cpp_strerror(r) << dendl;
    handle_replay_complete(&locker, r, "error listing mirror peers");
    return;
  }

  for (auto &peer : peers) {
    if (peer.mirror_peer_direction == cls::rbd::MIRROR_PEER_DIRECTION_RX) {
      continue;
    }
    m_mirror_peer_uuids.insert(peer.uuid);
  }

  set_mirror_snapshot_metadata(&locker,
    cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED);
}

template <typename I>
void Replayer<I>::set_mirror_snapshot_metadata(
    std::unique_lock<ceph::mutex>* locker,
    cls::rbd::MirrorSnapshotState snap_state) {
  auto group_snap_id = m_pending_remote_mirror_snap->id;
  dout(10) << group_snap_id << dendl;

  librados::Rados rados(m_local_io_ctx);
  int8_t require_osd_release;
  int r = rados.get_min_compatible_osd(&require_osd_release);
  if (r < 0) {
    derr << "failed to retrieve min OSD release: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(locker, r, "failed to retrieve min OSD release");
    return;
  }

  auto complete = cls::rbd::get_mirror_group_snapshot_complete_initial(require_osd_release);
  auto mirror_namespace = cls::rbd::GroupSnapshotNamespaceMirror(snap_state,
        m_mirror_peer_uuids, m_remote_mirror_uuid, group_snap_id, complete);

  cls::rbd::GroupSnapshot local_snap =
  {group_snap_id, mirror_namespace,
    {}, cls::rbd::GROUP_SNAPSHOT_STATE_CREATING};
  local_snap.snaps = m_pending_local_image_snaps;
  local_snap.name = prepare_non_primary_mirror_snap_name(m_global_group_id,
                                                         group_snap_id);

  auto on_finish = new LambdaContext([this](int r) {
    handle_set_mirror_snapshot_metadata(r);
    m_in_flight_op_tracker.finish_op();
  });
  m_in_flight_op_tracker.start_op();
  write_replay_group_snapshot(local_snap, on_finish);
}

template <typename I>
void Replayer<I>::handle_set_mirror_snapshot_metadata(int r) {
  dout(10) << "r=" << r << dendl;

  std::unique_lock locker{m_lock};
  if (is_replay_interrupted(&locker)) {
    return;
  }

  if (r < 0) {
    derr << "failed to create mirror snapshot: " << m_pending_remote_mirror_snap->id
         << ", error: " << cpp_strerror(r) << dendl;
    handle_replay_complete(&locker, r, "failed to create mirror snapshot");
    return;
  }

  m_retry_validate_snap = true;
  update_local_group_state(&locker);
}

template <typename I>
void Replayer<I>::update_local_group_state(
    std::unique_lock<ceph::mutex>* locker) {
  if (!m_update_group_state) {
    set_image_replayer_limits(m_pending_remote_mirror_snap, locker);
    locker->unlock();
    schedule_load_group_snapshots();
    return;
  }

  dout(10) << dendl;
  m_in_flight_op_tracker.start_op();
  auto ctx = new LambdaContext([this](int r) {
    handle_update_local_group_state(r);
    m_in_flight_op_tracker.finish_op();
  });

  // Set the mirror group state to enabled after the first non-primary
  // mirror snapshot is created
  auto req = GroupMirrorStateUpdateRequest<I>::create(m_local_io_ctx,
                                                      m_local_group_id,
                                                      m_image_replayers->size(),
                                                      ctx);
  req->send();
}

template <typename I>
void Replayer<I>::handle_update_local_group_state(int r) {
  std::unique_lock locker{m_lock};
  dout(10) << dendl;
  if (is_replay_interrupted(&locker)) {
    return;
  }
  if (r < 0) {
    derr << "failed to set group state: " << cpp_strerror(r) << dendl;
    handle_replay_complete(&locker, r, "failed to set group state to enabled");
    return;
  }

  m_update_group_state = false;

  set_image_replayer_limits(m_pending_remote_mirror_snap, &locker);
  locker.unlock();
  schedule_load_group_snapshots();
}

template <typename I>
void Replayer<I>::mirror_snapshot_complete(
    const std::string &group_snap_id, Context *on_finish) {
  std::unique_lock locker{m_lock};
  dout(10) << group_snap_id << dendl;

  // find local snapshot
  auto itl = std::find_if(
      m_local_group_snaps.begin(), m_local_group_snaps.end(),
      [&group_snap_id](const cls::rbd::GroupSnapshot &s) {
      return s.id == group_snap_id;
      });

  ceph_assert(itl != m_local_group_snaps.end());

  // find remote snapshot
  auto itr = std::find_if(
      m_remote_group_snaps.begin(), m_remote_group_snaps.end(),
      [&group_snap_id](const cls::rbd::GroupSnapshot &s) {
      return s.id == group_snap_id;
      });
  // a new mirror snapshot will be created only after a pending pruning
  // snapshot is completely pruned and `mirror_snapshot_complete` is called
  // only after checking split-brain in scan_remote_group_snapshots.
  ceph_assert(itr != m_remote_group_snaps.end());

  // copy snapshots before releasing lock
  cls::rbd::GroupSnapshot local_snap = *itl;
  cls::rbd::GroupSnapshot remote_snap = *itr;
  locker.unlock();

  if (local_snap.state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATED) {
    check_mirror_snapshot_sync_complete(group_snap_id, local_snap, on_finish);
    return;
  }

  // Continue image replayer lookups and pruning on the work queue.
  auto ctx = new LambdaContext(
    [this, group_snap_id, local_snap, remote_snap, on_finish](int) {
      post_mirror_snapshot_created(group_snap_id, local_snap, remote_snap,
                                   on_finish);
    });
  m_threads->work_queue->queue(ctx, 0);
}

template <typename I>
void Replayer<I>::post_mirror_snapshot_created(
    const std::string &group_snap_id,
    const cls::rbd::GroupSnapshot &local_snap,
    const cls::rbd::GroupSnapshot &remote_snap,
    Context *on_finish) {
  std::unique_lock locker{m_lock};
  dout(10) << group_snap_id << dendl;
  std::vector<cls::rbd::ImageSnapshotSpec> local_image_snap_specs;
  local_image_snap_specs.reserve(remote_snap.snaps.size());

  // Reconcile against the local snapshot's saved membership instead of the
  // live group membership. An earlier group snapshot can contain an image
  // that has since been removed from the live group.
  for (const auto& image_snap_spec : local_snap.snaps) {
    dout(10) << "image_id: " << image_snap_spec.image_id << dendl;
    bool image_snap_created = false;
    librados::IoCtx image_io_ctx;
    int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
      image_snap_spec.pool, {}, &image_io_ctx);
    if (r < 0) {
      derr << "failed to open local image pool " << image_snap_spec.pool << ": "
           << cpp_strerror(r) << dendl;
      locker.unlock();
      on_finish->complete(r);
      return;
    }

    std::string image_header_oid = librbd::util::header_name(image_snap_spec.image_id);
    ::SnapContext snapc;
    r = librbd::cls_client::get_snapcontext(&image_io_ctx, image_header_oid,
                                             &snapc);
    if (r < 0) {
      derr << "get snap context failed for image " << image_snap_spec.image_id << ": "
           << cpp_strerror(r) << dendl;
      locker.unlock();
      on_finish->complete(r);
      return;
    }

    // process snapshots in reverse order
    for (auto snap_id : snapc.snaps) {
      cls::rbd::SnapshotInfo snap_info;
      r = librbd::cls_client::snapshot_get(&image_io_ctx, image_header_oid,
          snap_id, &snap_info);
      if (r == -ENOENT) {
        continue;
      }
      if (r < 0) {
        derr << "failed getting snap info for snap id: " << snap_id << ": "
             << cpp_strerror(r) << dendl;
        locker.unlock();
        on_finish->complete(r);
        return;
      }

      auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
          &snap_info.snapshot_namespace);
      if (!mirror_ns) {
        continue;
      }

      if (mirror_ns->group_snap_id == group_snap_id) {
        image_snap_created = true;
        cls::rbd::ImageSnapshotSpec snap_spec;
        snap_spec.pool = image_snap_spec.pool;
        snap_spec.image_id = image_snap_spec.image_id;
        snap_spec.snap_id = snap_info.id;
        local_image_snap_specs.push_back(snap_spec);
        break;
      }
      dout(20) << "expecting remote group snap id: " << group_snap_id
               << ", but group snap id: " << mirror_ns->group_snap_id
               << " is reflected in local image: " << image_snap_spec.image_id
               << " with image snap id: " << snap_info.id << dendl;
    }

    if (!image_snap_created) {
      dout(10) << "advancing replayer for image: " << image_snap_spec.image_id
               << " for group snap: " << group_snap_id << dendl;
      set_image_replayer_limits(&remote_snap, &locker,
                                image_snap_spec.image_id);
      if (is_replay_interrupted(&locker)) {
        on_finish->complete(-EAGAIN);
        return;
      }
    }
  }

  bool prune_user_snap = false ;
  std::unordered_set<std::string> current_user_snap_ids;
  current_user_snap_ids.reserve(m_pending_remote_user_snaps.size());
  for (const auto& user_snap : m_pending_remote_user_snaps) {
    current_user_snap_ids.insert(user_snap.id);
  }

  for (auto& local_snap : m_local_group_snaps) {
    auto snap_type = cls::rbd::get_group_snap_namespace_type(
        local_snap.snapshot_namespace);
    if (snap_type != cls::rbd::GROUP_SNAPSHOT_NAMESPACE_TYPE_USER) {
      continue;
    }

    if (m_remote_snap_ids.contains(local_snap.id)) {
      continue;
    }
    if (!current_user_snap_ids.contains(local_snap.id)) {
      // Only prune user snapshots from the current synchronization batch.
      // Older batches are handled before starting the next mirror snapshot.
      continue;
    }

    // user group snap associated with the in-sync mirror group snapshot
    // removed on remote, so prune it locally
    prune_user_snap = true;
    int r = prune_group_snapshot(&local_snap, &locker);
    if (r != 0) {
      derr << "failed to remove user group snapshot: " << local_snap.id
           << ", error: " << cpp_strerror(r) << dendl;
      // ignore
    }
  }

  if (prune_user_snap) {
    locker.unlock();
    on_finish->complete(-EAGAIN);
    return;
  }

  // User snap is added and not yet turned created, wait for it.
  for (auto local_snap = m_local_group_snaps.begin();
      local_snap != m_local_group_snaps.end(); ++local_snap) {
    if (local_snap->id == group_snap_id) {
      break;
    }
    if (local_snap->state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATING) {
      locker.unlock();
      // there is a user group snap waiting sync, so lets wait for it to moved to created
      on_finish->complete(-EAGAIN);
      return;
    }
  }

  if (remote_snap.snaps.size() == local_image_snap_specs.size()) {
    cls::rbd::GroupSnapshot local_snap_copy = local_snap;
    local_snap_copy.snaps = local_image_snap_specs;
    const auto &mirror_namespace = std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
            local_snap_copy.snapshot_namespace);
    if (mirror_namespace.complete ==
        cls::rbd::MIRROR_GROUP_SNAPSHOT_COMPLETE_IF_CREATED) {
      dout(10) << "local group snap info: "
               << "id: " << local_snap_copy.id
               << ", name: " << local_snap_copy.name
               << ", state: " << local_snap_copy.state
               << ", snaps.size: " << local_snap_copy.snaps.size()
               << dendl;
      locker.unlock();
      check_mirror_snapshot_sync_complete(group_snap_id, local_snap_copy, on_finish);
      return;
    }
    local_snap_copy.state = cls::rbd::GROUP_SNAPSHOT_STATE_CREATED;

    auto ctx = new LambdaContext(
      [this, group_snap_id, local_snap_copy, on_finish](int r) {
        handle_post_mirror_snapshot_created(r, group_snap_id, local_snap_copy,
                                            on_finish);
      });
    write_replay_group_snapshot(local_snap_copy, ctx);

    dout(10) << "local group snap info: "
             << "id: " << local_snap_copy.id
             << ", name: " << local_snap_copy.name
             << ", state: " << local_snap_copy.state
             << ", snaps.size: " << local_snap_copy.snaps.size()
             << dendl;
  } else {
    locker.unlock();
    dout(10) << "waiting for image snapshot sync completion: "
             << "expected=" << remote_snap.snaps.size()
             << ", actual=" << local_image_snap_specs.size() << dendl;
    on_finish->complete(-EAGAIN); // try again
  }
}

template <typename I>
void Replayer<I>::handle_post_mirror_snapshot_created(
    int r, const std::string &group_snap_id,
    const cls::rbd::GroupSnapshot &local_snap,
    Context *on_finish) {
  dout(10) << group_snap_id << ", r=" << r << dendl;

  if (r < 0) {
    derr << "failed to set snap state to created for group snap id: "
         << group_snap_id << ", : " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  check_mirror_snapshot_sync_complete(group_snap_id, local_snap, on_finish);
}

template <typename I>
void Replayer<I>::check_mirror_snapshot_sync_complete(
    const std::string &group_snap_id,
    const cls::rbd::GroupSnapshot &local_snap,
    Context *on_finish) {
  std::unique_lock locker{m_lock};
  dout(10) << group_snap_id << dendl;

  size_t num_images_sync_pending = 0;
  for (const auto& snap_spec : local_snap.snaps) {
    std::string image_header_oid = librbd::util::header_name(snap_spec.image_id);
    cls::rbd::SnapshotInfo snap_info;
    int r = librbd::cls_client::snapshot_get(&m_local_io_ctx, image_header_oid,
                                             snap_spec.snap_id, &snap_info);
    if (r < 0) {
        derr << "failed getting snap info for snap id: " << snap_spec.snap_id
             << ", : " << cpp_strerror(r) << dendl;
        locker.unlock();
        on_finish->complete(r);
        return;
      }
    const auto& mirror_ns = std::get<cls::rbd::MirrorSnapshotNamespace>(
          snap_info.snapshot_namespace);
    if (!mirror_ns.complete) {
      ++num_images_sync_pending;
    }
  }

  if (num_images_sync_pending == 0) {
    int r = prepare_pending_detach_sync_points(&locker);
    if (r < 0) {
      locker.unlock();
      on_finish->complete(r == -EAGAIN ? 0 : r);
      return;
    }
    // snapshot has been fully synced
    set_mirror_snapshot_complete(group_snap_id, local_snap, on_finish);
  } else {
    locker.unlock();
    on_finish->complete(0);
    return;
  }
}

template <typename I>
void Replayer<I>::set_mirror_snapshot_complete(
    const std::string &group_snap_id,
    const cls::rbd::GroupSnapshot &local_snap,
    Context *on_finish) {
  dout(10) << group_snap_id << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  cls::rbd::GroupSnapshot local_snap_copy = local_snap;
  auto &mirror_namespace = std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
          local_snap_copy.snapshot_namespace);
  if (mirror_namespace.complete == cls::rbd::MIRROR_GROUP_SNAPSHOT_COMPLETE_IF_CREATED) {
    local_snap_copy.state = cls::rbd::GROUP_SNAPSHOT_STATE_CREATED;
  } else {
    ceph_assert(local_snap_copy.state == cls::rbd::GROUP_SNAPSHOT_STATE_CREATED);
    mirror_namespace.complete = cls::rbd::MIRROR_GROUP_SNAPSHOT_COMPLETE;
  }
  auto ctx = new LambdaContext([this, group_snap_id, on_finish](int r) {
    handle_set_mirror_snapshot_complete(r, group_snap_id, on_finish);
  });
  write_replay_group_snapshot(local_snap_copy, ctx);
}

template <typename I>
void Replayer<I>::handle_set_mirror_snapshot_complete(
    int r, const std::string &group_snap_id, Context *on_finish) {
  dout(10) << group_snap_id << ", r=" << r << dendl;

  if (r < 0) {
    derr << "failed to set mirror snapshot complete field for group snap id: "
         << group_snap_id << ", : " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  {
    std::unique_lock locker{m_lock};
    utime_t duration = ceph_clock_now() - m_snapshot_start;
    m_last_snapshot_complete_seconds = duration.sec();
    m_snapshot_start = utime_t(0, 0);
  }

  uint64_t last_snapshot_bytes = 0;
  for (const auto& ir : *m_image_replayers) {
    if (ir.second != nullptr) {
      last_snapshot_bytes += ir.second->get_last_snapshot_bytes();
    }
  }

  std::unique_lock locker{m_lock};
  m_last_snapshot_bytes = last_snapshot_bytes;
  if (!m_last_synced_remote_snap_id.empty()) {
    mirror_group_snapshot_unlink_peer(
      &locker, m_last_synced_remote_snap_id, on_finish);
  } else {
    locker.unlock();
    on_finish->complete(0);
  }
}

template <typename I>
void Replayer<I>::create_user_group_snapshot(
    cls::rbd::GroupSnapshot *snap, Context *on_finish) {
  auto group_snap_id = snap->id;
  dout(10) << group_snap_id << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  if (m_snapshot_start.is_zero()) {
    m_snapshot_start = ceph_clock_now();
  }

  // check if snapshot already exists
  auto itl = std::find_if(
      m_local_group_snaps.begin(), m_local_group_snaps.end(),
      [group_snap_id](const cls::rbd::GroupSnapshot &s) {
        return s.id == group_snap_id;
      });

  if (itl != m_local_group_snaps.end()) {
    dout(20) << "group snapshot: " << group_snap_id << " already exists"
             << dendl;
    on_finish->complete(0);
    return;
  }

  cls::rbd::GroupSnapshot group_snap{
    group_snap_id, // keeping it same as remote group snap id
    cls::rbd::GroupSnapshotNamespaceUser{},
    snap->name,
    cls::rbd::GROUP_SNAPSHOT_STATE_CREATING};

  // Save local members before their user image snapshots exist, so cleanup
  // can find them after interruption.
  for (const auto& image : snap->snaps) {
    cls::rbd::MirrorImage mirror_image;
    int r = librbd::cls_client::mirror_image_get(
      &m_remote_io_ctx, image.image_id, &mirror_image);
    if (r < 0) {
      derr << "failed to load remote mirror image " << image.image_id
           << " for user group snapshot " << group_snap_id << ": "
           << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }
    std::string local_image_id;
    r = librbd::cls_client::mirror_image_get_image_id(
      &m_local_io_ctx, mirror_image.global_image_id, &local_image_id);
    if (r < 0) {
      derr << "failed to resolve local image " << mirror_image.global_image_id
           << " for user group snapshot " << group_snap_id << ": "
           << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }
    group_snap.snaps.push_back(
      {m_local_io_ctx.get_id(), local_image_id, CEPH_NOSNAP});
  }

  auto ctx = new LambdaContext([this, group_snap_id, on_finish](int r) {
    handle_create_user_group_snapshot(r, group_snap_id, on_finish);
  });
  write_replay_group_snapshot(group_snap, ctx);
}

template <typename I>
void Replayer<I>::write_replay_group_snapshot(
    const cls::rbd::GroupSnapshot& snap, Context* on_finish) {
  librados::ObjectWriteOperation op;
  librbd::cls_client::group_snap_set(&op, snap);
  auto comp = create_rados_callback(on_finish);
  int r = m_local_io_ctx.aio_operate(
    librbd::util::group_header_name(m_local_group_id), comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void Replayer<I>::handle_create_user_group_snapshot(
    int r, const std::string &group_snap_id, Context *on_finish) {
  dout(10) << "group_snap_id=" << group_snap_id << ", r=" << r << dendl;

  if (r < 0) {
    derr << "failed to create user snapshot: " << group_snap_id
         << ", error: " << cpp_strerror(r) << dendl;
  }

  on_finish->complete(r);
}

template <typename I>
void Replayer<I>::user_snapshot_complete(
    const std::string &group_snap_id,
    Context *on_finish) {
  std::unique_lock locker{m_lock};
  dout(10) << group_snap_id << dendl;

  // find local snapshot
  auto itl = std::find_if(
      m_local_group_snaps.begin(), m_local_group_snaps.end(),
      [&group_snap_id](const cls::rbd::GroupSnapshot &s) {
      return s.id == group_snap_id;
      });

  if (itl == m_local_group_snaps.end()) {
    locker.unlock();
    on_finish->complete(-EAGAIN);
    return;
  }

  // find remote snapshot
  auto itr = std::find_if(
      m_remote_group_snaps.begin(), m_remote_group_snaps.end(),
      [&group_snap_id](const cls::rbd::GroupSnapshot &s) {
      return s.id == group_snap_id;
      });

  if (itr == m_remote_group_snaps.end()) {
    derr << "remote group snapshot doesn't exist: " << group_snap_id << dendl;
    locker.unlock();
    on_finish->complete(-ENOENT);
    return;
  }

  // copy snapshots before releasing lock
  cls::rbd::GroupSnapshot local_snap = *itl;
  cls::rbd::GroupSnapshot remote_snap = *itr;
  locker.unlock();

  post_user_snapshot_created(group_snap_id, local_snap, remote_snap,
                             on_finish);
}

template <typename I>
void Replayer<I>::post_user_snapshot_created(
    const std::string &group_snap_id,
    const cls::rbd::GroupSnapshot &local_snap,
    const cls::rbd::GroupSnapshot &remote_snap,
    Context *on_finish) {
  std::unique_lock locker{m_lock};
  dout(10) << group_snap_id << dendl;

  std::vector<cls::rbd::ImageSnapshotSpec> local_image_snap_specs;
  local_image_snap_specs.reserve(remote_snap.snaps.size());

  // Use the local members saved when this user group snapshot was created,
  // rather than resolving them again through remote mirror metadata.
  for (const auto& image_snap_spec : local_snap.snaps) {
    librados::IoCtx image_io_ctx;
    int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
      image_snap_spec.pool, {}, &image_io_ctx);
    if (r < 0) {
      derr << "failed to open local image pool " << image_snap_spec.pool << ": "
           << cpp_strerror(r) << dendl;
      locker.unlock();
      on_finish->complete(r);
      return;
    }
    auto image_header_oid = librbd::util::header_name(image_snap_spec.image_id);
    ::SnapContext snapc;
    r = librbd::cls_client::get_snapcontext(&image_io_ctx, image_header_oid,
                                            &snapc);
    if (r < 0) {
      derr << "get snap context failed: " << cpp_strerror(r) << dendl;
      locker.unlock();
      on_finish->complete(r);
      return;
    }

    for (auto snap_id : snapc.snaps) {
      cls::rbd::SnapshotInfo snap_info;
      r = librbd::cls_client::snapshot_get(&image_io_ctx, image_header_oid,
          snap_id, &snap_info);
      if (r == -ENOENT) {
        continue;
      }
      if (r < 0) {
        derr << "failed getting snap info for snap id: " << snap_id
             << ", : " << cpp_strerror(r) << dendl;
        locker.unlock();
        on_finish->complete(r);
        return;
      }

      // extract { pool_id, snap_id, image_id }
      auto ns = std::get_if<cls::rbd::ImageSnapshotNamespaceGroup>(
          &snap_info.snapshot_namespace);
      if (ns != nullptr && ns->group_pool == m_local_io_ctx.get_id() &&
          ns->group_id == m_local_group_id &&
          ns->group_snapshot_id == group_snap_id) {
        cls::rbd::ImageSnapshotSpec snap_spec;
        snap_spec.pool = image_snap_spec.pool;
        snap_spec.image_id = image_snap_spec.image_id;
        snap_spec.snap_id = snap_info.id;

        local_image_snap_specs.push_back(snap_spec);
        break;
      }
    }
  }

  if (remote_snap.snaps.size() == local_image_snap_specs.size()) {
    cls::rbd::GroupSnapshot local_snap_copy = local_snap;
    local_snap_copy.snaps = local_image_snap_specs;
    local_snap_copy.state = cls::rbd::GROUP_SNAPSHOT_STATE_CREATED;

    auto ctx = new LambdaContext([this, group_snap_id, on_finish](int r) {
      handle_post_user_snapshot_created(r, group_snap_id, on_finish);
    });
    write_replay_group_snapshot(local_snap_copy, ctx);

    dout(10) << "local group snap info: "
             << "id: " << local_snap_copy.id
             << ", name: " << local_snap_copy.name
             << ", state: " << local_snap_copy.state
             << ", snaps.size: " << local_snap_copy.snaps.size()
             << dendl;
  } else {
    dout(10) << "waiting for user image snapshots: group_snap_id="
             << group_snap_id << ", expected=" << remote_snap.snaps.size()
             << ", actual=" << local_image_snap_specs.size() << dendl;
    locker.unlock();
    on_finish->complete(-EAGAIN); // try again
  }
}

template <typename I>
void Replayer<I>::handle_post_user_snapshot_created(
    int r, const std::string &group_snap_id, Context *on_finish) {
  dout(10) << group_snap_id << ", r=" << r << dendl;

  on_finish->complete(r);
}

template <typename I>
void Replayer<I>::mirror_group_snapshot_unlink_peer(
  std::unique_lock<ceph::mutex>* locker,
  const std::string &snap_id, Context* on_unlink) {
  dout(10) << dendl;

  auto remote_snap = std::find_if(
      m_remote_group_snaps.begin(), m_remote_group_snaps.end(),
      [snap_id](const cls::rbd::GroupSnapshot &s) {
      return s.id == snap_id;
      });

  if (remote_snap == m_remote_group_snaps.end()) {
    locker->unlock();
    on_unlink->complete(0);
    return;
  }
  ceph_assert(*remote_snap != m_remote_group_snaps.back());

  if (remote_snap->snaps.empty()) {
    unlink_peer_uuid_from_group_snap(&(*remote_snap), on_unlink);
    return;
  }

  unlink_peer_uuid_from_image_snaps(&(*remote_snap), on_unlink);
}

template <typename I>
void Replayer<I>::unlink_peer_uuid_from_image_snaps(
    cls::rbd::GroupSnapshot* remote_snap, Context* on_unlink) {
  auto snap_id = remote_snap->id;
  dout(10) << snap_id << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  std::vector<cls::rbd::ImageSnapshotSpec> image_snaps = remote_snap->snaps;
  auto ctx = new LambdaContext([this, remote_snap, on_unlink](int r) {
    handle_unlink_peer_uuid_from_image_snaps(r, remote_snap, on_unlink);
  });

  C_Gather *unlink_gather_ctx = new C_Gather(g_ceph_context, ctx);
  for (const auto &spec : image_snaps) {
    if (spec.snap_id == CEPH_NOSNAP) {
      continue;
    }
    std::string image_header_oid = librbd::util::header_name(spec.image_id);
    librados::ObjectWriteOperation op;
    librbd::cls_client::mirror_image_snapshot_unlink_peer(
      &op, spec.snap_id, m_remote_mirror_peer_uuid);
    auto img_snapshot_unlink = new LambdaContext(
      [this, spec, image_header_oid,
       new_sub_ctx=unlink_gather_ctx->new_sub()](int r) {
        if (r == -ENOENT) {
          r = 0;
        }
        if (r < 0) {
          derr << "failed to unlink mirror peer from image snapshot "
               << spec.snap_id << " of image " << spec.image_id
               << ": " << cpp_strerror(r) << dendl;
        }
        if (r < 0) {
          new_sub_ctx->complete(r);
          return;
        }
        // Wake image replayers with cached peer UUIDs after unlink. The
        // notification waits for remote I/O, so run it on the work queue.
        m_threads->work_queue->queue(new LambdaContext(
          [this, image_header_oid, new_sub_ctx](int) {
            librbd::ImageWatcher<>::notify_header_update(
              m_remote_io_ctx, image_header_oid);
            new_sub_ctx->complete(0);
          }), 0);
      });
    auto aio_comp = create_rados_callback(img_snapshot_unlink);
    int r = m_remote_io_ctx.aio_operate(image_header_oid, aio_comp, &op);
    ceph_assert(r == 0);
    aio_comp->release();
  }

  unlink_gather_ctx->activate();
}

template <typename I>
void Replayer<I>::handle_unlink_peer_uuid_from_image_snaps(
    int r, cls::rbd::GroupSnapshot* remote_snap, Context* on_unlink) {
  std::unique_lock locker{m_lock};
  auto snap_id = remote_snap->id;
  dout(10) << snap_id << ", r=" << r << dendl;

  if (r < 0) {
    derr << "failed to remove mirror_peer_uuid for image snapshots"
         << " of group snapshot snap_id: " << snap_id << dendl;
    locker.unlock();
    on_unlink->complete(r);
    return;
  }

  unlink_peer_uuid_from_group_snap(remote_snap, on_unlink);
}

template <typename I>
void Replayer<I>::unlink_peer_uuid_from_group_snap(
  cls::rbd::GroupSnapshot* remote_snap, Context* on_unlink) {
  auto snap_id = remote_snap->id;
  dout(10) << "unlinking peer uuid for remote group snapshot: "
           << snap_id << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  auto &rns = std::get<cls::rbd::GroupSnapshotNamespaceMirror>(
      remote_snap->snapshot_namespace);
  rns.mirror_peer_uuids.erase(m_remote_mirror_peer_uuid);

  auto comp = create_rados_callback(
    new LambdaContext([this, snap_id, on_unlink](int r) {
      handle_unlink_peer_uuid_from_group_snap(r, snap_id, on_unlink);
    }));

  librados::ObjectWriteOperation op;
  librbd::cls_client::group_snap_set(&op, *remote_snap);
  int r = m_remote_io_ctx.aio_operate(
    librbd::util::group_header_name(m_remote_group_id), comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void Replayer<I>::handle_unlink_peer_uuid_from_group_snap(
    int r, const std::string &group_snap_id, Context* on_unlink) {
  dout(10) << group_snap_id << ", r=" << r << dendl;

  if (r < 0) {
    derr << "failed to remove mirror_peer_uuid for snap_id: "
         << group_snap_id  << " : " << cpp_strerror(r) << dendl;
  }

  on_unlink->complete(r);
}

template <typename I>
bool Replayer<I>::detach_pending_images(
    std::unique_lock<ceph::mutex>* locker) {
  if (m_local_group_ctx->pending_detach_images.empty()) {
    return true;
  }
  auto image = m_local_group_ctx->pending_detach_images.begin();
  auto global_image_id = image->first;
  auto local_image_id = image->second.first;
  m_finishing_detach = true;
  m_in_flight_op_tracker.start_op();
  auto finish = create_async_context_callback(m_threads->work_queue,
    new LambdaContext([this, global_image_id](int r) {
      std::unique_lock locker{m_lock};
      m_finishing_detach = false;
      m_in_flight_op_tracker.finish_op();
      if (r < 0) {
        handle_replay_complete(&locker, r, "failed to finish detach");
        return;
      } else {
        m_local_group_ctx->pending_detach_images.erase(global_image_id);
        if (is_replay_interrupted(&locker)) {
          return;
        }
        if (detach_pending_images(&locker)) {
          load_replayer(&locker);
          return;
        }
      }
    }));
  auto remove = create_async_context_callback(m_threads->work_queue,
    new LambdaContext([this, local_image_id, global_image_id, finish](int r) {
      if (r < 0) {
        finish->complete(r);
        return;
      }
      auto req = new DetachImageRequest<I>(m_local_io_ctx, m_local_group_id,
        local_image_id, finish, typename DetachImageRequest<I>::DetachNotification{
          m_global_group_id, global_image_id});
      req->send();
    }));

  // Keep the old snapshot entry until the child is stopped, membership is
  // removed and the watcher has been notified. Retry from the saved entry.
  locker->unlock();
  m_local_group_ctx->retire_image_replayer(global_image_id, remove);
  return false;
}

// Keep a complete standalone image checkpoint before removing the old group's
// image sync point. DETACH creates this checkpoint on the primary. The retained
// group image replayer copies it without giving up local cleanup ownership.
template <typename I>
int Replayer<I>::prepare_pending_detach_sync_points(
    std::unique_lock<ceph::mutex>* locker) {
  if (m_local_group_ctx->pending_detach_images.empty()) {
    return 0;
  }
  bool pending = false;
  for (const auto& [global_image_id, image_ids] :
       m_local_group_ctx->pending_detach_images) {
    const auto& [local_image_id, remote_image_id] = image_ids;
    bool complete;
    uint64_t standalone_snap_id = CEPH_NOSNAP;
    locker->unlock();
    namespace snapshot_util = image_replayer::snapshot::util;
    int r = snapshot_util::find_remote_detach_snap(
      m_remote_io_ctx, remote_image_id, m_remote_group_id,
      m_last_synced_remote_snap_id, m_remote_mirror_peer_uuid,
      &standalone_snap_id);
    if (r == 0) {
      r = snapshot_util::check_local_detach_snap(
        m_local_io_ctx, local_image_id, m_remote_mirror_uuid,
        standalone_snap_id, &complete);
    }
    locker->lock();
    if (r < 0) {
      derr << "failed to check standalone snapshot for detached image "
           << local_image_id << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    if (complete) {
      continue;
    }
    pending = true;
    auto it = std::find_if(m_image_replayers->begin(), m_image_replayers->end(),
      [&global_image_id](const auto& image) {
        return image.second->get_global_image_id() == global_image_id;
      });
    if (it == m_image_replayers->end()) {
      continue;
    }
    auto image_replayer = it->second;
    locker->unlock();
    image_replayer->set_remote_snap_id_end_limit(standalone_snap_id, {});
    locker->lock();
  }
  return pending ? -EAGAIN : 0;
}

template <typename I>
void Replayer<I>::get_replayers_by_image_id(
    std::unique_lock<ceph::mutex>* locker) {

  dout(15) << dendl;

  // Image replayers can change while the group replayer stays active, so
  // always rebuild this cache.
  m_replayers_by_image_id.clear();
  m_replayers_by_image_id.reserve(m_image_replayers->size());

  for (auto& [_, image_replayer] : *m_image_replayers) {
    if (image_replayer == nullptr) {
      continue;
    }

    locker->unlock();
    auto image_id = image_replayer->get_local_image_id();
    locker->lock();

    if (!image_id.empty()) {
      m_replayers_by_image_id.emplace_back(image_id, image_replayer);
    }
  }

  dout(20) << "cached replayers=" << m_replayers_by_image_id << dendl;
}

template <typename I>
bool Replayer<I>::mirror_snapshot_membership_matches(
  const cls::rbd::GroupSnapshot* remote_snap,
  const std::vector<cls::rbd::GroupImageStatus>& local_group_images,
  std::vector<cls::rbd::ImageSnapshotSpec>* local_image_snaps,
  std::unique_lock<ceph::mutex>* locker) {
  std::map<std::string, cls::rbd::GroupImageSpec> local_images;
  std::set<std::string> local_global_ids;
  std::set<std::string> remote_global_ids;

  local_image_snaps->clear();
  local_image_snaps->reserve(remote_snap->snaps.size());

  for (const auto& image : local_group_images) {
    cls::rbd::MirrorImage mirror_image;

    locker->unlock();
    int r = librbd::cls_client::mirror_image_get(&m_local_io_ctx,
      image.spec.image_id, &mirror_image);
    locker->lock();

    if (r < 0) {
      derr << "failed to load local mirror image " << image.spec.image_id
           << ": " << cpp_strerror(r) << dendl;
      return false;
    }

    local_images.emplace(mirror_image.global_image_id, image.spec);
    if (!m_local_group_ctx->pending_detach_images.contains(
          mirror_image.global_image_id)) {
      local_global_ids.emplace(mirror_image.global_image_id);
    }
  }

  for (const auto& spec : remote_snap->snaps) {
    cls::rbd::MirrorImage mirror_image;

    locker->unlock();
    int r = librbd::cls_client::mirror_image_get(&m_remote_io_ctx,
      spec.image_id, &mirror_image);
    locker->lock();

    if (r == -ENOENT) {
      // A complete group snapshot must keep mirror metadata for every saved
      // member. Retry so a concurrent metadata change can settle. If the
      // condition persists, keep reporting an unresolved membership instead
      // of completing the group snapshot without this image.
      dout(10) << "remote mirror metadata is not available for saved member "
               << spec.image_id << dendl;
      return false;
    }
    if (r < 0) {
      derr << "failed to load remote mirror image " << spec.image_id << ": "
           << cpp_strerror(r) << dendl;
      return false;
    }

    remote_global_ids.emplace(mirror_image.global_image_id);

    auto it = local_images.find(mirror_image.global_image_id);
    if (it != local_images.end()) {
      local_image_snaps->emplace_back(it->second.pool_id, it->second.image_id,
        CEPH_NOSNAP);
    }
  }

  dout(10) << "local=" << local_global_ids << " remote=" << remote_global_ids
           << dendl;

  // Bootstrap must reconcile membership and create the group ImageReplayers
  // before this saved snapshot starts syncing.
  return local_global_ids == remote_global_ids &&
         local_image_snaps->size() == remote_snap->snaps.size();
}

template <typename I>
void Replayer<I>::prune_image_snapshot(
    const cls::rbd::ImageSnapshotSpec& spec,
    const std::string& local_group_snap_id,
    std::unique_lock<ceph::mutex>* locker) {
  const auto paused_image_id = g_ceph_context->_conf.get_val<std::string>(
    "rbd_mirror_test_pause_group_snapshot_prune_image_id");
  if (!paused_image_id.empty() && paused_image_id == spec.image_id) {
    dout(10) << "test option retaining snapshot " << spec.snap_id
             << " for image " << spec.image_id << dendl;
    return;
  }

  auto ir = std::find_if(
      m_replayers_by_image_id.begin(),
      m_replayers_by_image_id.end(),
      [&spec](const std::pair<std::string, ImageReplayer<I>*>& entry) {
      return entry.first == spec.image_id;
      });
  if (ir != m_replayers_by_image_id.end()) {
    ImageReplayer<I>* image_replayer = ir->second;
    dout(10) << "pruning snapshot " << spec.snap_id
             << " for image " << spec.image_id << dendl;
    // Its snapshot replayer may not be running yet. Keep the group snapshot
    // until a later scan confirms that the requested image snapshot is gone.
    locker->unlock();
    image_replayer->prune_snapshot(spec.snap_id);
    locker->lock();
    return;
  }

  // InstanceReplayer's lock is ordered before this Replayer's lock (its
  // group start/stop paths can enter this replayer through timer_lock).
  // Drop our lock before looking up the standalone owner to avoid reversing
  // that order. Copy the snapshot identity before releasing m_lock.
  const auto image_pool_id = spec.pool;
  const auto image_id = spec.image_id;
  const auto image_snap_id = spec.snap_id;
  locker->unlock();
  bool standalone_prune = m_instance_watcher->prune_image_snapshot(
    image_pool_id, image_id, image_snap_id);
  locker->lock();
  if (standalone_prune) {
    dout(10) << "pruning snapshot " << image_snap_id
             << " through standalone replayer for image " << image_id
             << dendl;
    return;
  }

  auto key = std::make_pair(image_id, image_snap_id);
  if (!m_prune_image_snapshots_in_progress.insert(key).second) {
    return;
  }

  // The primary's attach check does not cover old snapshots on this site.
  // After we acknowledge a snapshot, the primary can clear its dependencies
  // and allow a move to another group before we prune our local snapshot.
  // Bootstrap uses an internal add request, so the image can already belong
  // to the new group here. Open it and send removal to its current lock owner.
  // This also covers a standalone owner that is not available yet.
  dout(10) << "pruning snapshot " << image_snap_id << " for image "
           << image_id << " not owned by this group replayer" << dendl;
  m_in_flight_op_tracker.start_op();
  auto ctx = new LambdaContext([this, key](int r) {
    {
      std::lock_guard locker{m_lock};
      m_prune_image_snapshots_in_progress.erase(key);
    }
    if (r < 0) {
      derr << "failed to prune snapshot " << key.second
           << " for image " << key.first
           << " not owned by this group replayer: " << cpp_strerror(r)
           << dendl;
    }
    schedule_load_group_snapshots();
    m_in_flight_op_tracker.finish_op();
  });
  auto req = RemoveImageSnapshotRequest<I>::create(m_local_io_ctx,
    image_pool_id, image_id, image_snap_id, local_group_snap_id, ctx);
  locker->unlock();
  req->send();
  locker->lock();
}

/*
 * prune_all_image_snapshots() semantics:
 *
 * true:
 *   all image snapshots already removed
 *
 * false:
 *   async pruning initiated, retry required later
 */
template <typename I>
bool Replayer<I>::prune_all_image_snapshots(
    const cls::rbd::GroupSnapshot *local_snap,
    std::unique_lock<ceph::mutex>* locker) {
  bool prune_done = true;
  if (!local_snap) {
    return prune_done;
  }
  const auto local_group_snap_id = local_snap->id;
  dout(10) << "attempting to prune image snapshots for group snapshot "
           << local_group_snap_id << dendl;
  get_replayers_by_image_id(locker);
  std::vector<cls::rbd::GroupImageStatus> unresolved_images;
  for (auto &spec : local_snap->snaps) {
    if (spec.snap_id == CEPH_NOSNAP) {
      // CREATING snapshots save membership before image snap IDs are known.
      // Find those image snapshots by namespace instead of looking up HEAD.
      unresolved_images.push_back({spec.image_id, spec.pool,
        cls::rbd::GROUP_IMAGE_LINK_STATE_ATTACHED});
      continue;
    }
    librados::IoCtx image_io_ctx;
    int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
      spec.pool, {}, &image_io_ctx);
    if (r < 0) {
      derr << "failed to open local image pool " << spec.pool << ": "
           << cpp_strerror(r) << dendl;
      prune_done = false;
      continue;
    }

    std::string image_header_oid = librbd::util::header_name(spec.image_id);
    cls::rbd::SnapshotInfo snap_info;
    r = librbd::cls_client::snapshot_get(&image_io_ctx, image_header_oid,
      spec.snap_id, &snap_info);
    if (r == -ENOENT) {
      continue;
    } else if (r < 0) {
      derr << "failed getting snap info for snap id: " << spec.snap_id
           << ", : " << cpp_strerror(r) << dendl;
      prune_done = false;
      continue;
    }

    prune_done = false;
    prune_image_snapshot(spec, local_group_snap_id, locker);
  }

  if (!unresolved_images.empty() &&
      !prune_all_image_snapshots_by_gsid(local_group_snap_id,
                                         unresolved_images, locker)) {
    prune_done = false;
  }

  return prune_done;
}

// prune all image snapshots by matching group snapshot id
template <typename I>
bool Replayer<I>::prune_all_image_snapshots_by_gsid(
    const std::string &group_snap_id,
    const std::vector<cls::rbd::GroupImageStatus>& local_images,
    std::unique_lock<ceph::mutex>* locker) {
  bool prune_done = true;
  if (local_images.empty()) {
    return prune_done;
  }
  dout(10) << "attempting to prune image snapshots for group snapshot "
           << group_snap_id << dendl;
  get_replayers_by_image_id(locker);
  for (const auto& image : local_images) {
    librados::IoCtx image_io_ctx;
    int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
      image.spec.pool_id, {}, &image_io_ctx);
    if (r == -ENOENT) {
      continue;
    } else if (r < 0) {
      prune_done = false;
      continue;
    }
    const auto image_header_oid = librbd::util::header_name(image.spec.image_id);
    ::SnapContext snapc;
    r = librbd::cls_client::get_snapcontext(&image_io_ctx, image_header_oid,
                                            &snapc);
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      derr << "failed to get snap context for image "
           << image.spec.image_id << ": "
           << cpp_strerror(r) << dendl;
      prune_done = false;
      continue;
    }
    for (auto it = snapc.snaps.rbegin(); it != snapc.snaps.rend(); ++it) {
      snapid_t snap_id = *it;
      cls::rbd::SnapshotInfo snap_info;
      r = librbd::cls_client::snapshot_get(&image_io_ctx, image_header_oid,
          snap_id, &snap_info);
      if (r == -ENOENT) {
        continue;
      } else if (r < 0) {
        derr << "failed to get snapshot info for snap "
             << snap_id << ": "
             << cpp_strerror(r) << dendl;
        prune_done = false;
        continue;
      }
      const auto* mirror_ns =
        std::get_if<cls::rbd::MirrorSnapshotNamespace>(
            &snap_info.snapshot_namespace);
      if (mirror_ns != nullptr) {
        if (mirror_ns->group_snap_id != group_snap_id) {
          continue;
        }
      } else {
        const auto* user_ns =
          std::get_if<cls::rbd::ImageSnapshotNamespaceGroup>(
              &snap_info.snapshot_namespace);
        if (user_ns == nullptr || user_ns->group_pool != m_local_io_ctx.get_id() ||
            user_ns->group_id != m_local_group_id ||
            user_ns->group_snapshot_id != group_snap_id) {
          continue;
        }
      }
      prune_done = false;
      prune_image_snapshot({image.spec.pool_id, image.spec.image_id, snap_id},
                           group_snap_id, locker);
    }
  }

  return prune_done;
}

// Remove group snapshots left in CREATING state on group replayer restart.
template <typename I>
void Replayer<I>::prune_creating_group_snapshots(
    std::shared_ptr<std::vector<cls::rbd::GroupSnapshot>> prune_creating_group_snaps) {
  dout(10) << dendl;

  m_out_bl.clear();
  auto local_images =
    std::make_shared<std::vector<cls::rbd::GroupImageStatus>>();
  auto* ctx = new LambdaContext(
    [this, local_images, prune_creating_group_snaps](int r) {
      if (r < 0) {
        derr << "failed to list group images: "
             << cpp_strerror(r) << dendl;
        // reload will retry if needed
        std::unique_lock locker{m_lock};
        load_replayer(&locker);
        m_in_flight_op_tracker.finish_op();
        return;
      }

      handle_prune_creating_group_snapshots(
        *local_images, *prune_creating_group_snaps);
    });

  // initiate image listing
  local_group_image_list_by_id(&m_out_bl, local_images.get(), ctx);
}

template <typename I>
void Replayer<I>::handle_prune_creating_group_snapshots(
    const std::vector<cls::rbd::GroupImageStatus>& local_images,
    const std::vector<cls::rbd::GroupSnapshot>& prune_creating_group_snaps) {
  std::unique_lock locker{m_lock};
  bool all_pruned = true;
  for (const auto& local_snap : prune_creating_group_snaps) {
    // A CREATING user snapshot can have no saved image snap-ids yet. Scan
    // live members as well as saved members to find unfinished snapshots.
    auto snapshot_images = local_images;
    for (const auto& snap : local_snap.snaps) {
      cls::rbd::GroupImageSpec spec{snap.image_id, snap.pool};
      if (std::none_of(snapshot_images.begin(), snapshot_images.end(),
            [&spec](const auto& image) { return image.spec == spec; })) {
        // Include every saved member when finding snapshots by group snap-id.
        snapshot_images.emplace_back(snap.image_id, snap.pool,
          cls::rbd::GROUP_IMAGE_LINK_STATE_ATTACHED);
      }
    }
    if (!prune_all_image_snapshots_by_gsid(
          local_snap.id, snapshot_images, &locker)) {
      // still pending image snapshots; retry later
      dout(20) << "image snapshots still pending for: "
               << local_snap.id << dendl;
      all_pruned = false;
      continue;
    }

    dout(10) << "all image snapshots pruned; removing creating group snapshot: "
             << local_snap.id << dendl;

    int r = librbd::cls_client::group_snap_remove(
      &m_local_io_ctx,
      librbd::util::group_header_name(m_local_group_id),
      local_snap.id);

    if (r < 0) {
      all_pruned = false;
      derr << "failed to remove group snapshot "
           << local_snap.id << ": "
           << cpp_strerror(r) << dendl;
    }
  }

  if (all_pruned) {
    m_check_creating_snaps = false;
  }

  if (!all_pruned) {
    // Snapshot removal and ownership handoff are asynchronous. Avoid polling
    // the same image headers continuously while waiting for them to finish.
    locker.unlock();
    schedule_load_group_snapshots();
    m_in_flight_op_tracker.finish_op();
    return;
  }
  load_replayer(&locker);
  m_in_flight_op_tracker.finish_op();
}

template <typename I>
void Replayer<I>::prune_mirror_group_snapshot(
    std::unique_lock<ceph::mutex>* locker,
    const cls::rbd::GroupSnapshot* snap) {
  // prune only a single mirror snapshot per replayer cycle
  dout(10) << "pruning mirror group snap in-progress: "
           << snap->name << ", with id: " << snap->id << dendl;
  m_in_flight_op_tracker.start_op();
  int r = prune_group_snapshot(snap, locker);
  m_in_flight_op_tracker.finish_op();
  if (r == -EINPROGRESS) {
    return;
  }
  if (r == -EAGAIN) { // retry later
    locker->unlock();
    // Allow some time for the ImageReplayer to complete
    // pending prune operations before retrying.
    schedule_load_group_snapshots();
    return;
  }

  if (r < 0) {
    derr << "failed to prune mirror group snapshot" << dendl;
    handle_replay_complete(locker, r, "failed to prune mirror group snapshot");
    return;
  }

  load_replayer(locker);
}

/* prune_group_snapshot() semantics:
 *
 * r == 0
 *   The group snapshot was removed or was already absent.
 *   m_refresh_snaps is set to true.
 *
 * r == -EAGAIN
 *   Image snapshot removal is still pending.
 *   Retry after allowing the pending operations to complete.
 *
 * r < 0 && r != -EAGAIN
 *   Group snapshot removal failed.
 *   The error is returned to the caller.
 */
template <typename I>
int Replayer<I>::prune_group_snapshot(
    const cls::rbd::GroupSnapshot* snap,
    std::unique_lock<ceph::mutex>* locker) {
  dout(20) << "snap=" << snap->id << dendl;

  // prune image snapshots first
  if (!prune_all_image_snapshots(snap, locker)) {
    dout(20) << "image snapshot pruning still in progress for "
             << snap->id << dendl;
    return -EAGAIN;
  }
  const auto* mirror_ns = std::get_if<cls::rbd::GroupSnapshotNamespaceMirror>(
    &snap->snapshot_namespace);
  if (mirror_ns != nullptr &&
      is_mirror_group_snapshot_complete(snap->state, mirror_ns->complete) &&
      !m_local_group_ctx->pending_detach_images.empty()) {
    if (!detach_pending_images(locker)) {
      return -EINPROGRESS;
    }
  }

  dout(10) << "all image snapshots pruned, removing group snapshot: "
           << snap->id << dendl;
  int r = librbd::cls_client::group_snap_remove(&m_local_io_ctx,
      librbd::util::group_header_name(m_local_group_id), snap->id);
  if (r < 0 && r != -ENOENT) {
    derr << "failed to remove group snapshot " << snap->id << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  // local snapshot state changed
  m_refresh_snaps = true;

  return 0;
}

template <typename I>
std::string Replayer<I>::get_global_image_id(ImageReplayer<I>* image_replayer,
    std::unique_lock<ceph::mutex>& locker) {
  dout(20) << "image_replayer=" << image_replayer << dendl;

  if (!image_replayer) {
    return {};
  }

  locker.unlock();
  auto global_image_id = image_replayer->get_global_image_id();
  locker.lock();

  return global_image_id;
}

template <typename I>
void Replayer<I>::set_image_replayer_end_limits(
    ImageReplayer<I>* image_replayer,
    uint64_t snap_id,
    std::unique_lock<ceph::mutex>& locker) {
  dout(20) << "image_replayer=" << image_replayer << dendl;

  if (!image_replayer) {
    return;
  }

  locker.unlock();
  auto remote_snap_id_end =
    image_replayer->get_remote_snap_id_end_limit();

  if (remote_snap_id_end == CEPH_NOSNAP ||
      remote_snap_id_end < snap_id) {
    image_replayer->set_remote_snap_id_end_limit(snap_id,
      {m_local_group_id, m_local_io_ctx.get_id()});
  }
  locker.lock();
}

// Set limits for all saved members, or only the specified local image.
// Match through global IDs because local and remote image IDs differ.
template <typename I>
void Replayer<I>::set_image_replayer_limits(
  const cls::rbd::GroupSnapshot* group_snap,
  std::unique_lock<ceph::mutex>* locker,
  const std::string& local_image_id) {
  dout(5) << dendl;

  if (group_snap == nullptr) {
    return;
  }

  // Keep saved membership stable while releasing m_lock for remote lookups.
  const auto image_snaps = group_snap->snaps;
  std::string target_global_image_id;
  if (!local_image_id.empty()) {
    cls::rbd::MirrorImage local_mirror_image;
    locker->unlock();
    int r = librbd::cls_client::mirror_image_get(&m_local_io_ctx,
      local_image_id, &local_mirror_image);
    locker->lock();
    if (r < 0) {
      derr << "failed to retrieve local mirror image " << local_image_id
           << ": " << cpp_strerror(r) << dendl;
      return;
    }
    target_global_image_id = local_mirror_image.global_image_id;
  }

  std::map<std::string, ImageReplayer<I>*> replayers_by_global_id;
  for (const auto& [_, replayer] : *m_image_replayers) {
    if (replayer != nullptr) {
      replayers_by_global_id.emplace(replayer->get_global_image_id(), replayer);
    }
  }

  for (const auto& image_snap : image_snaps) {

    // Translate the remote image id into a global image id.
    cls::rbd::MirrorImage remote_mirror_image;
    locker->unlock();
    int r = librbd::cls_client::mirror_image_get(&m_remote_io_ctx,
      image_snap.image_id, &remote_mirror_image);
    locker->lock();

    if (m_state == STATE_COMPLETE) {
      return;
    }

    if (r < 0) {
      derr << "failed to retrieve remote mirror image " << image_snap.image_id
           << ": " << cpp_strerror(r) << dendl;
      continue;
    }

    const auto& global_image_id = remote_mirror_image.global_image_id;
    if (!target_global_image_id.empty() &&
        global_image_id != target_global_image_id) {
      continue;
    }

    auto replayer_it = replayers_by_global_id.find(global_image_id);
    auto image_replayer = replayer_it == replayers_by_global_id.end() ?
      nullptr : replayer_it->second;

    if (image_replayer == nullptr) {
      derr << "no group ImageReplayer for saved member " << global_image_id
           << dendl;
      // Bootstrap must rebuild ownership before this snapshot can progress.
      handle_replay_complete(locker, -EAGAIN, "missing group image replayer");
      return;
    }

    dout(10) << "setting snapshot limits:"
             << " global_image_id=" << global_image_id
             << ", remote_image_id=" << image_snap.image_id
             << ", remote_snap_id=" << image_snap.snap_id << dendl;

    locker->unlock();

    image_replayer->set_remote_snap_id_end_limit(image_snap.snap_id,
      {m_local_group_id, m_local_io_ctx.get_id()});

    locker->lock();
    if (!target_global_image_id.empty()) {
      return;
    }
  }

  if (m_local_group_ctx->pending_detach_images.empty()) {
    return;
  }

  // Start detached image replay alongside the group members. DETACH completion
  // checks the local checkpoint separately.
  for (const auto& [global_image_id, image_ids] :
       m_local_group_ctx->pending_detach_images) {
    const auto& remote_image_id = image_ids.second;
    auto replayer = replayers_by_global_id.find(global_image_id);
    if (replayer == replayers_by_global_id.end()) {
      continue;
    }

    uint64_t standalone_snap_id;
    locker->unlock();
    int r = image_replayer::snapshot::util::find_remote_detach_snap(
      m_remote_io_ctx, remote_image_id, m_remote_group_id,
      m_last_synced_remote_snap_id, m_remote_mirror_peer_uuid,
      &standalone_snap_id);
    locker->lock();
    if (m_state == STATE_COMPLETE) {
      return;
    }
    if (r < 0) {
      derr << "failed to find standalone mirror snapshot for image "
           << remote_image_id << ": " << cpp_strerror(r) << dendl;
      handle_replay_complete(locker, r,
                             "failed to find detached image standalone snapshot");
      return;
    }
    if (r == 0 && standalone_snap_id != CEPH_NOSNAP) {
      locker->unlock();
      replayer->second->set_remote_snap_id_end_limit(standalone_snap_id, {});
      locker->lock();
    }
  }
}

template <typename I>
void Replayer<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  {
    std::unique_lock locker{m_lock};
    ceph_assert(m_on_shutdown == nullptr);
    std::swap(m_on_shutdown, on_finish);
    m_error_code = 0;
    m_error_description = "";

    ceph_assert(m_state != STATE_INIT);
    auto state = STATE_COMPLETE;
    std::swap(m_state, state);
  }

  cancel_load_group_snapshots();

  wait_for_in_flight_ops();
}

template <typename I>
void Replayer<I>::wait_for_in_flight_ops() {
  dout(10) << dendl;

  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_wait_for_in_flight_ops>(this));
  m_in_flight_op_tracker.wait_for_ops(ctx);
}

template <typename I>
void Replayer<I>::handle_wait_for_in_flight_ops(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    std::unique_lock locker{m_lock};
    ceph_assert(m_on_shutdown != nullptr);
    std::swap(m_on_shutdown, on_finish);
  }
  on_finish->complete(m_error_code);
}

template <typename I>
bool Replayer<I>::get_replay_status(std::string* description) {
  dout(10) << dendl;

  std::unique_lock locker{m_lock};
  if (m_state != STATE_REPLAYING && m_state != STATE_IDLE) {
    derr << "replay not running" << dendl;
    return false;
  }

  json_spirit::mObject root_obj;
  root_obj["last_snapshot_complete_seconds"] =
    m_last_snapshot_complete_seconds;
  root_obj["last_snapshot_bytes"] = m_last_snapshot_bytes;

  auto remote_gp_snap_ptr = get_latest_complete_mirror_group_snapshot(
    m_remote_group_snaps);
  if (remote_gp_snap_ptr != nullptr) {
    utime_t timestamp;
    int r = get_group_snapshot_timestamp(m_remote_io_ctx, *remote_gp_snap_ptr,
                                         &timestamp);
    if (r < 0) {
      derr << "error getting timestamp of remote group snapshot ID: "
           << remote_gp_snap_ptr->id << ", r=" << cpp_strerror(r) << dendl;
      return false;
    }
    root_obj["remote_snapshot_timestamp"] = timestamp.sec();
  } else {
    return false;
  }

  auto latest_local_gp_snap_ptr = get_latest_complete_mirror_group_snapshot(
    m_local_group_snaps);
  if (latest_local_gp_snap_ptr != nullptr) {
    // find remote group snap with ID matching that of the latest local
    // group snap
    remote_gp_snap_ptr = nullptr;
    for (const auto& remote_group_snap: m_remote_group_snaps) {
      if (remote_group_snap.id == latest_local_gp_snap_ptr->id) {
	remote_gp_snap_ptr = &remote_group_snap;
	break;
      }
    }
    if (remote_gp_snap_ptr != nullptr) {
      utime_t timestamp;
      int r = get_group_snapshot_timestamp(m_remote_io_ctx,
                                           *remote_gp_snap_ptr,
                                           &timestamp);
      if (r < 0) {
	derr << "error getting timestamp of matching remote group snapshot ID: "
             << remote_gp_snap_ptr->id << ", r=" << cpp_strerror(r) << dendl;
      } else {
	root_obj["local_snapshot_timestamp"] = timestamp.sec();
      }
    }
  }

  *description = json_spirit::write(root_obj,
                                    json_spirit::remove_trailing_zeros);
  return true;
}

} // namespace group_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::group_replayer::Replayer<librbd::ImageCtx>;
