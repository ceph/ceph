// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "DetachImageRequest.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"
#include "librbd/group/RemoveImageRequest.h"

namespace rbd::mirror::group_replayer {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace {
constexpr uint32_t MAX_MEMBERS_PER_READ = 1024;
}

template <typename I>
DetachImageRequest<I>::DetachImageRequest(
    librados::IoCtx& io_ctx, const std::string& group_id,
    const std::string& image_id, Context* on_finish,
    std::optional<DetachNotification> notification)
  : m_io_ctx(io_ctx), m_group_id(group_id), m_image_id(image_id),
    m_on_finish(on_finish), m_notification(std::move(notification)) {
}

template <typename I>
void DetachImageRequest<I>::send() {
  librados::ObjectReadOperation op;
  librbd::cls_client::mirror_image_get_start(&op, m_image_id);
  auto comp = create_rados_callback<
    DetachImageRequest, &DetachImageRequest::handle_get_mirror_image>(this);
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void DetachImageRequest<I>::handle_get_mirror_image(int r) {
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_image_get_finish(&it, &m_mirror_image);
  }
  if (r == -ENOENT) {
    remove_image();
    return;
  }
  if (r < 0) {
    finish(r);
    return;
  }
  if (m_mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    remove_image();
    return;
  }

  switch (m_mirror_image.type) {
  case cls::rbd::MIRROR_IMAGE_TYPE_GROUP:
    set_standalone();
    return;
  case cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE:
    notify_image_updated();
    return;
  default:
    remove_image();
    return;
  }
}

template <typename I>
void DetachImageRequest<I>::set_standalone() {
  // Persist the type before removing group membership so a retry can still
  // find the image in the group if the replayer stops between these steps.
  m_mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE;
  librados::ObjectWriteOperation op;
  librbd::cls_client::mirror_image_set(&op, m_image_id, m_mirror_image);
  auto comp = create_rados_callback<
    DetachImageRequest, &DetachImageRequest::handle_set_standalone>(this);
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void DetachImageRequest<I>::handle_set_standalone(int r) {
  if (r < 0) {
    finish(r);
    return;
  }
  notify_image_updated();
}

template <typename I>
void DetachImageRequest<I>::notify_image_updated() {
  // Publish the new type before removing group membership. Standalone
  // bootstrap waits for the image to leave the group before starting.
  auto ctx = create_context_callback<
    DetachImageRequest, &DetachImageRequest::handle_notify_image_updated>(this);
  librbd::MirroringWatcher<I>::notify_image_updated(
    m_io_ctx, m_mirror_image.state, m_image_id,
    m_mirror_image.global_image_id, ctx);
}

template <typename I>
void DetachImageRequest<I>::handle_notify_image_updated(int r) {
  if (r < 0) {
    finish(r);
    return;
  }
  remove_image();
}

template <typename I>
void DetachImageRequest<I>::remove_image() {
  auto ctx = create_context_callback<
    DetachImageRequest, &DetachImageRequest::handle_remove_image>(this);
  auto req = librbd::group::RemoveImageRequest<I>::create(
    m_io_ctx, m_group_id, m_io_ctx, m_image_id, ctx);
  req->send();
}

template <typename I>
void DetachImageRequest<I>::handle_remove_image(int r) {
  if (r < 0 || !m_notification) {
    finish(r);
    return;
  }
  list_group_members();
}

template <typename I>
void DetachImageRequest<I>::list_group_members() {
  librados::ObjectReadOperation op;
  librbd::cls_client::group_image_list_start(&op, m_last_member,
                                            MAX_MEMBERS_PER_READ);
  m_out_bl.clear();
  auto comp = create_rados_callback<
    DetachImageRequest, &DetachImageRequest::handle_list_group_members>(this);
  int r = m_io_ctx.aio_operate(librbd::util::group_header_name(m_group_id),
                               comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

template <typename I>
void DetachImageRequest<I>::handle_list_group_members(int r) {
  std::vector<cls::rbd::GroupImageStatus> members;
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::group_image_list_finish(&it, &members);
  }
  if (r < 0) {
    finish(r);
    return;
  }
  m_member_count += members.size();
  if (members.size() == MAX_MEMBERS_PER_READ) {
    m_last_member = members.back().spec;
    list_group_members();
    return;
  }
  notify_detach();
}

template <typename I>
void DetachImageRequest<I>::notify_detach() {
  auto ctx = create_context_callback<
    DetachImageRequest, &DetachImageRequest::finish>(this);
  librbd::MirroringWatcher<I>::notify_group_membership_updated(
    m_io_ctx, m_image_id, m_notification->global_image_id, m_group_id,
    m_notification->global_group_id, m_member_count,
    librbd::mirroring_watcher::GROUP_MEMBERSHIP_DETACH, ctx);
}

template <typename I>
void DetachImageRequest<I>::finish(int r) {
  auto ctx = m_on_finish;
  delete this;
  ctx->complete(r);
}

} // namespace rbd::mirror::group_replayer

template class rbd::mirror::group_replayer::DetachImageRequest<librbd::ImageCtx>;
