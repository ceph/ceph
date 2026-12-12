// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
#define CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H

#include "include/common_fwd.h"

#include <string>

namespace librbd {
namespace migration {

// The file path in an import-only migration spec is stored in the image
// header and is writable by a pool client.
//
// allow_local_file_source(true) lets this process open any such path. The
// rbd CLI does that. Daemons leave it false.
//
// Otherwise a process may open a file only when
// rbd_migration_file_source_prefix is set in its process config to an
// absolute directory and the resolved path stays inside it. The option is
// read from CephContext::_conf. Image and pool metadata cannot set it.
//
// prohibit_file_source() refuses every file source in this process.
// A mgr entity is refused the same way, so a cluster-wide prefix does not
// apply to ceph-mgr. rbd-mirror prohibits itself.
void allow_local_file_source(bool allowed);
bool local_file_source_allowed();

void prohibit_file_source();

bool file_source_permitted(CephContext* cct);

// On success, *canonical_path is the symlink-resolved path to open.
// Returns -EPERM when this process may not open the path, or -errno when
// an allowed path cannot be resolved.
int authorize_file_source(CephContext* cct, const std::string& file_path,
                          std::string* canonical_path);

// Rewrite each file stream's file_path to an absolute path. Symlinks are
// left in place so another host can open the path the operator named.
// Specs with no file stream are unchanged.
int absolutize_file_source_spec(std::string* source_spec);

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
