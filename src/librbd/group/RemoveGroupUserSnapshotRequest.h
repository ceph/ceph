// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_GROUP_REMOVE_GROUP_USER_SNAPSHOT_REQUEST_H
#define CEPH_LIBRBD_GROUP_REMOVE_GROUP_USER_SNAPSHOT_REQUEST_H

#include "include/int_types.h"
#include "include/types.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"

#include <string>
#include <vector>

class Context;

namespace librbd {

struct ImageCtx;

namespace group {

template <typename ImageCtxT = librbd::ImageCtx>
class RemoveGroupUserSnapshotRequest {
public:
  static RemoveGroupUserSnapshotRequest *create(
      librados::IoCtx &group_io_ctx, const std::string &group_id,
      const cls::rbd::GroupSnapshot &group_snap, Context *on_finish) {
    return new RemoveGroupUserSnapshotRequest(group_io_ctx, group_id,
                                              group_snap, on_finish);
  }

  RemoveGroupUserSnapshotRequest(librados::IoCtx &group_io_ctx,
                                 const std::string &group_id,
                                 const cls::rbd::GroupSnapshot &group_snap,
                                 Context *on_finish)
    : m_group_io_ctx(group_io_ctx), m_group_id(group_id),
      m_group_snap(group_snap), m_on_finish(on_finish) {
    m_cct = (CephContext *)group_io_ctx.cct();
  }

  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN_IMAGES
   *    | error other than -ENOENT
   *    +----------------------------------------------\
   *    v                                              |
   * REMOVE_IMAGE_SNAPSHOTS                            |
   *    | error other than -ENOENT                     |
   *    +----------------------------------------------+
   *    v                                              |
   * REMOVE_GROUP_SNAPSHOT (record)                    |
   *    |                                              |
   *    v                                              |
   * CLOSE_IMAGES <------------------------------------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  librados::IoCtx &m_group_io_ctx;
  const std::string m_group_id;
  const cls::rbd::GroupSnapshot m_group_snap;
  Context *m_on_finish;
  CephContext *m_cct;

  int m_ret_val = 0;

  std::vector<ImageCtxT *> m_image_ctxs;

  void open_images();
  void handle_open_images(int r);

  void remove_image_snapshots();
  void handle_remove_image_snapshots(int r);

  void remove_group_snapshot();
  void handle_remove_group_snapshot(int r);

  void close_images();
  void handle_close_images(int r);

  void finish(int r);
};

} // namespace group
} // namespace librbd

extern template class librbd::group::RemoveGroupUserSnapshotRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_GROUP_REMOVE_GROUP_USER_SNAPSHOT_REQUEST_H
