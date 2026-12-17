// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_LOCALEXPORT_H
#define CEPH_MDS_LOCALEXPORT_H

#include <map>
#include <vector>

#include "CInode.h"

class CDentry;

// a dentry, with its file inode, taken out of the exporter's cache for the
// importer to link into its own
struct LocalMovedDentry {
  CDentry *dn = nullptr;
  bool dn_dirty = false, dn_new = false;
  bool in_dirty = false, in_dirty_parent = false, in_dirty_pool = false;
  bool open_file = false;
  std::map<client_t,Capability::Export> caps;
};

// The immutable parts of the inodes of an export to a rank in the same
// process, handed over by reference instead of encoded in the MExportDir.
struct LocalExportBundle {
  std::vector<InodeStoreBase::inode_const_ptr> inodes;
  std::vector<InodeStoreBase::xattr_map_const_ptr> xattrs;
  std::vector<InodeStoreBase::old_inode_map_const_ptr> old_inodes;
  std::vector<LocalMovedDentry> moved;
  // the importer tells the clients of moved inodes about their caps after
  // the import, and the exporter sends them nothing
  bool lazy_caps = false;
};

#endif
