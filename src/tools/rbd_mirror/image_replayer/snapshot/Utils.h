// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_UTILS_H
#define RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_UTILS_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "librbd/Types.h"
#include <map>

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {
namespace util {

uint64_t compute_remote_snap_id(
    const ceph::shared_mutex& local_image_lock,
    const std::map<librados::snap_t, librbd::SnapInfo>& local_snap_infos,
    uint64_t local_snap_id, const std::string& remote_mirror_uuid);

int check_local_detach_snap(
    librados::IoCtx& local_io_ctx, const std::string& local_image_id,
    const std::string& remote_mirror_uuid, uint64_t standalone_snap_id,
    bool* complete);

int find_remote_detach_snap(
    librados::IoCtx& remote_io_ctx, const std::string& remote_image_id,
    const std::string& remote_group_id, const std::string& remote_group_snap_id,
    const std::string& remote_peer_uuid,
    uint64_t* standalone_snap_id);

} // namespace util
} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_UTILS_H
