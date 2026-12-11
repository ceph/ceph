// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGE_H
#define RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGE_H

#include "cls/rbd/cls_rbd_client.h"
#include "include/Context.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/group/RemoveImageRequest.h"

namespace rbd::mirror::group_replayer {

// The caller stops group image replay and removes snapshot dependencies first.
template <typename I>
void detach_image(librados::IoCtx& io_ctx, const std::string& group_id,
                  const std::string& image_id, Context* ctx) {
  cls::rbd::MirrorImage mirror_image;
  int r = librbd::cls_client::mirror_image_get(
    &io_ctx, image_id, &mirror_image);
  if (r < 0 && r != -ENOENT) {
    ctx->complete(r);
    return;
  }
  if (r == 0 && mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED &&
      mirror_image.type == cls::rbd::MIRROR_IMAGE_TYPE_GROUP) {
    // Save the type before unlinking, so a restart can finish this release
    // using the still-saved live membership.
    mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE;
    r = librbd::cls_client::mirror_image_set(
      &io_ctx, image_id, mirror_image);
    if (r < 0) {
      ctx->complete(r);
      return;
    }
  }
  auto remove = [&io_ctx, group_id, image_id, ctx](int r) {
    if (r < 0) {
      ctx->complete(r);
      return;
    }
    auto req = librbd::group::RemoveImageRequest<I>::create(io_ctx,
      group_id, io_ctx, image_id, ctx);
    req->send();
  };
  if (r == 0 && mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED &&
      mirror_image.type == cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE) {
    // Publish the new image weight while live membership still identifies
    // the image for retries. A later add can fail before complete_reconcile.
    // Standalone bootstrap waits for the local group link to be removed.
    librbd::MirroringWatcher<I>::notify_image_updated(
      io_ctx, mirror_image.state, image_id,
      mirror_image.global_image_id, new LambdaContext(std::move(remove)));
    return;
  }
  remove(0);
}

} // namespace rbd::mirror::group_replayer

#endif
