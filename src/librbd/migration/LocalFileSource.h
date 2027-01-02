// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
#define CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H

#include "include/common_fwd.h"

#include <json_spirit/json_spirit.h>
#include <string>

namespace librbd {
namespace migration {

// Record each file stream in the import-only source spec.
//
// file_path becomes an absolute path. Symlink components are left in place
// so another host can open the path the operator named. The inode, the
// filesystem id, and the device id of the file that path refers to are
// stored beside it. Specs with no file stream are unchanged. A file stream
// whose path does not exist returns -ENOENT.
int stamp_file_source_spec(std::string* source_spec);

// Resolve a file stream that prepare stamped.
//
// On success, *canonical_path is the symlink-resolved path to open. The
// inode must match the recorded inode, and either the device or the
// filesystem id must match. Device ids differ when the same NFS or SMB
// export is mounted on another host; the filesystem id matches in that
// case. Returns -EINVAL when the spec has no recorded identity, -EPERM
// when the file now at the path is a different file, or -errno when the
// path cannot be resolved.
int resolve_file_source(CephContext* cct,
                        const json_spirit::mObject& stream,
                        std::string* canonical_path);

// fstat the opened descriptor and apply the same identity check.
int confirm_file_source(CephContext* cct,
                        const json_spirit::mObject& stream,
                        int fd);

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
