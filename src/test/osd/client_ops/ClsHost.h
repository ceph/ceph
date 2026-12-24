// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: runs the methods of the real class libraries
 * (libcls_*.so) on the model.
 *
 * osd/ClassHandler.cc and objclass/class_api.cc are the OSD's own. ClsHost.cc
 * takes the place of osd/objclass.cc, whose functions call do_osd_ops(). It also
 * has a cls_cxx_subop_version() around the one of class_api.cc.
 */

#pragma once

#include <string>
#include <utility>
#include <vector>

#include "include/buffer.h"
#include "osd/ClassHandler.h"

namespace client_ops {

class Exec;

/// Configuration of the OSDs that changes what an op returns
struct OsdLimits {
  uint64_t max_object_size = 128ull << 20;
  uint64_t max_attr_size = 0;
  uint64_t max_attr_name_len = 100;
  uint64_t max_omap_entries_per_request = 1024;
  uint64_t max_omap_bytes_per_request = 1ull << 30;
  uint64_t max_write_op_reply_len = 64;
  ceph_release_t require_osd_release = ceph_release_t::max;
  ceph_release_t min_compat_client = ceph_release_t::luminous;
  /// What BlueStore allocates at least; 0 if it is not the same in all OSDs
  uint64_t min_alloc_size = 4096;

  /// Those that are options of the OSD
  static const std::vector<std::pair<const char*, uint64_t OsdLimits::*>> options;
};
void set_osd_limits(const OsdLimits& limits);
const OsdLimits& get_osd_limits();

/// Call once, between global_init() and common_init_finish(): finds the class
/// libraries and the limits of the OSDs, also when ceph.conf sets them in its
/// [osd] section. An empty class_dir means osd_class_dir.
int init_classes(const std::string& class_dir);

/// Call a method as do_osd_ops() does, with the clock set to that of the op.
int call_method(Exec& exec, ClassHandler::ClassMethod& method,
                ceph::bufferlist& in, ceph::bufferlist& out);

} // namespace client_ops
