// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
#define CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H

namespace librbd {
namespace migration {

// Process-local opt-in for import-only migration stream type "file".
// The path is stored in the image header and is writable by a pool client,
// so librbd refuses to open it unless this process has opted in. The flag
// is not a config option and is not applied from image or pool metadata.
void allow_local_file_source(bool allowed);
bool local_file_source_allowed();

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_LOCAL_FILE_SOURCE_H
