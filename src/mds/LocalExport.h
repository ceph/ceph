// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_LOCALEXPORT_H
#define CEPH_MDS_LOCALEXPORT_H

#include <vector>

#include "CInode.h"

// The immutable parts of the inodes of an export to a rank in the same
// process, handed over by reference instead of encoded in the MExportDir.
struct LocalExportBundle {
  std::vector<InodeStoreBase::inode_const_ptr> inodes;
  std::vector<InodeStoreBase::xattr_map_const_ptr> xattrs;
  std::vector<InodeStoreBase::old_inode_map_const_ptr> old_inodes;
};

#endif
