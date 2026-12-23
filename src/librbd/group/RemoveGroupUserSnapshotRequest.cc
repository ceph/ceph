// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/group/RemoveGroupUserSnapshotRequest.h"
#include "include/ceph_assert.h"
#include "common/Cond.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/ceph_context.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"

#include <shared_mutex>
#include <utility>
#include <variant>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::group::RemoveGroupUserSnapshotRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace group {

using util::create_context_callback;
using util::create_rados_callback;

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::send() {
  ldout(m_cct, 10) << "group snap id: " << m_group_snap.id << dendl;

  if (!std::holds_alternative<cls::rbd::GroupSnapshotNamespaceUser>(
        m_group_snap.snapshot_namespace)) {
    lderr(m_cct) << "not a user group snapshot: " << m_group_snap.id << dendl;
    finish(-EINVAL);
    return;
  }

  open_images();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::open_images() {
  ldout(m_cct, 10) << dendl;

  auto ctx = create_context_callback<
    RemoveGroupUserSnapshotRequest<I>,
    &RemoveGroupUserSnapshotRequest<I>::handle_open_images>(this);
  auto gather_ctx = new C_Gather(m_cct, ctx);
  m_image_ctxs.resize(m_group_snap.snaps.size(), nullptr);
  for (size_t i = 0; i < m_group_snap.snaps.size(); ++i) {
    auto& snap = m_group_snap.snaps[i];
    librados::IoCtx image_io_ctx;
    int r = util::create_ioctx(m_group_io_ctx, "image", snap.pool, {},
                               &image_io_ctx);
    if (r == -ENOENT) {
      ldout(m_cct, 10) << "image pool no longer exists: pool_id="
                       << snap.pool << dendl;
      continue;
    } else if (r < 0) {
      lderr(m_cct) << "failed to open image pool " << snap.pool << ": "
                   << cpp_strerror(r) << dendl;
      gather_ctx->new_sub()->complete(r);
      continue;
    }

    auto image_ctx = I::create("", snap.image_id, nullptr, image_io_ctx,
                               false);
    m_image_ctxs[i] = image_ctx;
    // each callback only writes its own slot of the pre-sized vector
    auto on_open = new LambdaContext(
      [this, i, image_id=snap.image_id,
       on_finish=gather_ctx->new_sub()](int r) {
        if (r < 0) {
          m_image_ctxs[i] = nullptr;
          if (r == -ENOENT) {
            ldout(m_cct, 10) << "image no longer exists: image_id="
                             << image_id << dendl;
            r = 0;
          }
        }
        on_finish->complete(r);
      });
    image_ctx->state->open(0, on_open);
  }
  gather_ctx->activate();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::handle_open_images(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "failed to open group snapshot images: "
                 << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_images();
    return;
  }

  remove_image_snapshots();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::remove_image_snapshots() {
  ldout(m_cct, 10) << dendl;

  cls::rbd::ImageSnapshotNamespaceGroup group_ns{
    m_group_io_ctx.get_id(), m_group_id, m_group_snap.id};

  auto ctx = create_context_callback<
    RemoveGroupUserSnapshotRequest<I>,
    &RemoveGroupUserSnapshotRequest<I>::handle_remove_image_snapshots>(this);
  auto gather_ctx = new C_Gather(m_cct, ctx);
  for (auto image_ctx : m_image_ctxs) {
    if (image_ctx == nullptr) {
      continue;
    }

    std::vector<std::pair<cls::rbd::SnapshotNamespace, std::string>> snaps;
    {
      std::shared_lock image_locker{image_ctx->image_lock};
      for (auto &[snap_id, snap_info] : image_ctx->snap_info) {
        auto ns = std::get_if<cls::rbd::ImageSnapshotNamespaceGroup>(
          &snap_info.snap_namespace);
        if (ns != nullptr && *ns == group_ns) {
          snaps.emplace_back(snap_info.snap_namespace, snap_info.name);
        }
      }
    }

    for (auto &[snap_namespace, snap_name] : snaps) {
      ldout(m_cct, 10) << "removing individual snapshot: " << snap_name
                       << ", from image id:" << image_ctx->id << dendl;
      // A snapshot that is already gone is fine. Complete -ENOENT as success
      // per snapshot, since the gather keeps only the first error and would
      // let it mask a real one.
      auto on_remove = new LambdaContext(
        [on_finish=gather_ctx->new_sub()](int r) {
          on_finish->complete(r == -ENOENT ? 0 : r);
        });
      image_ctx->operations->snap_remove(snap_namespace, snap_name.c_str(),
                                         on_remove);
    }
  }
  gather_ctx->activate();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::handle_remove_image_snapshots(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "failed to remove individual group image snapshots: "
                 << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_images();
    return;
  }

  remove_group_snapshot();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::remove_group_snapshot() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  cls_client::group_snap_remove(&op, m_group_snap.id);

  auto aio_comp = create_rados_callback<
    RemoveGroupUserSnapshotRequest<I>,
    &RemoveGroupUserSnapshotRequest<I>::handle_remove_group_snapshot>(this);
  int r = m_group_io_ctx.aio_operate(util::group_header_name(m_group_id),
                                     aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::handle_remove_group_snapshot(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "failed to remove group snapshot metadata: "
                 << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  close_images();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::close_images() {
  ldout(m_cct, 10) << dendl;

  auto ctx = create_context_callback<
    RemoveGroupUserSnapshotRequest<I>,
    &RemoveGroupUserSnapshotRequest<I>::handle_close_images>(this);
  auto gather_ctx = new C_Gather(m_cct, ctx);
  for (auto image_ctx : m_image_ctxs) {
    if (image_ctx != nullptr) {
      image_ctx->state->close(gather_ctx->new_sub());
    }
  }
  gather_ctx->activate();
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::handle_close_images(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // a failed close does not change the outcome of the removal
  m_image_ctxs.clear();
  finish(m_ret_val);
}

template <typename I>
void RemoveGroupUserSnapshotRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace group
} // namespace librbd

template class librbd::group::RemoveGroupUserSnapshotRequest<librbd::ImageCtx>;
