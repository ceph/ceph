// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGE_REQUEST_H
#define RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/rados/librados.hpp"
#include <optional>
#include <string>

struct Context;

namespace librbd {
struct ImageCtx;
}

namespace rbd::mirror::group_replayer {

template <typename ImageCtxT = librbd::ImageCtx>
class DetachImageRequest {
public:
  struct DetachNotification {
    std::string global_group_id;
    std::string global_image_id;
  };

  DetachImageRequest(librados::IoCtx& io_ctx, const std::string& group_id,
                     const std::string& image_id, Context* on_finish,
                     std::optional<DetachNotification> notification = {});

  void send();

private:
  librados::IoCtx m_io_ctx;
  std::string m_group_id;
  std::string m_image_id;
  Context* m_on_finish;
  std::optional<DetachNotification> m_notification;
  cls::rbd::MirrorImage m_mirror_image;
  bufferlist m_out_bl;
  cls::rbd::GroupImageSpec m_last_member;
  size_t m_member_count = 0;

  void handle_get_mirror_image(int r);
  void set_standalone();
  void handle_set_standalone(int r);
  void notify_image_updated();
  void handle_notify_image_updated(int r);
  void remove_image();
  void handle_remove_image(int r);
  void list_group_members();
  void handle_list_group_members(int r);
  void notify_detach();
  void finish(int r);
};

} // namespace rbd::mirror::group_replayer

extern template class rbd::mirror::group_replayer::DetachImageRequest<librbd::ImageCtx>;

#endif
