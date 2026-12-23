// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Sends several ops to one object in one request, which `rados` cannot do:
 *
 *   ceph_test_crimson_copy_from <pool> <object> <op>...
 *
 * with these ops:
 *
 *   copy:<source object>[:<its pool>]
 *   write:<offset>:<length>, writefull:<length>, append:<length>
 *   writesame:<offset>:<length>, zero:<offset>:<length>, truncate:<size>
 *   journal:<length>: append with a method of the class journal, which then
 *     rounds the size up
 *   delete, rollback:<snapshot of the pool>
 *   failok: the op before this may fail
 *
 * The data written is all 'w'. qa/standalone/crimson/copy-from.sh uses it.
 */

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "cls/journal/cls_journal_ops.h"
#include "common/errno.h"
#include "include/encoding.h"
#include "include/rados/librados.hpp"

namespace {

std::vector<std::string> split(const std::string& s)
{
  std::vector<std::string> parts;
  size_t from = 0;
  while (true) {
    const size_t to = s.find(':', from);
    parts.push_back(s.substr(from, to - from));
    if (to == std::string::npos) {
      return parts;
    }
    from = to + 1;
  }
}

uint64_t to_number(const std::string& s)
{
  return std::strtoull(s.c_str(), nullptr, 10);
}

librados::bufferlist data_of(uint64_t len)
{
  librados::bufferlist bl;
  bl.append(std::string(len, 'w'));
  return bl;
}

bool add_op(
  const std::string& arg,
  librados::Rados& cluster,
  librados::IoCtx& ioctx,
  librados::ObjectWriteOperation& op)
{
  const auto parts = split(arg);
  const std::string& name = parts[0];
  if (name == "copy" && parts.size() == 2) {
    op.copy_from(parts[1], ioctx, 0, 0);
  } else if (name == "copy" && parts.size() == 3) {
    librados::IoCtx source_ioctx;
    if (cluster.ioctx_create(parts[2].c_str(), source_ioctx) < 0) {
      return false;
    }
    op.copy_from(parts[1], source_ioctx, 0, 0);
  } else if (name == "write" && parts.size() == 3) {
    op.write(to_number(parts[1]), data_of(to_number(parts[2])));
  } else if (name == "writefull" && parts.size() == 2) {
    op.write_full(data_of(to_number(parts[1])));
  } else if (name == "append" && parts.size() == 2) {
    op.append(data_of(to_number(parts[1])));
  } else if (name == "writesame" && parts.size() == 3) {
    op.writesame(to_number(parts[1]), to_number(parts[2]), data_of(1));
  } else if (name == "zero" && parts.size() == 3) {
    op.zero(to_number(parts[1]), to_number(parts[2]));
  } else if (name == "truncate" && parts.size() == 2) {
    op.truncate(to_number(parts[1]));
  } else if (name == "journal" && parts.size() == 2) {
    using ceph::encode;
    const uint64_t soft_max_size = 1ULL << 30;
    librados::bufferlist in;
    encode(soft_max_size, in);
    encode(data_of(to_number(parts[1])), in);
    op.exec(cls::journal::method::append, in);
  } else if (name == "delete" && parts.size() == 1) {
    op.remove();
  } else if (name == "rollback" && parts.size() == 2) {
    uint64_t snap = 0;
    if (ioctx.snap_lookup(parts[1].c_str(), &snap) < 0) {
      return false;
    }
    op.snap_rollback(snap);
  } else if (name == "failok" && parts.size() == 1 && op.size() > 0) {
    op.set_op_flags2(librados::OP_FAILOK);
  } else {
    return false;
  }
  return true;
}

}

int main(int argc, char** argv)
{
  if (argc < 4) {
    std::cerr << "usage: " << argv[0] << " <pool> <object> <op>..."
	      << std::endl;
    return 2;
  }

  librados::Rados cluster;
  librados::IoCtx ioctx;
  int r = cluster.init("admin");
  if (r == 0) {
    r = cluster.conf_read_file(nullptr);
  }
  if (r == 0) {
    r = cluster.conf_parse_env(nullptr);
  }
  if (r == 0) {
    r = cluster.connect();
  }
  if (r == 0) {
    r = cluster.ioctx_create(argv[1], ioctx);
  }
  if (r < 0) {
    std::cerr << "cannot open pool " << argv[1] << ": " << cpp_strerror(r)
	      << std::endl;
    return 2;
  }

  librados::ObjectWriteOperation op;
  for (int i = 3; i < argc; ++i) {
    if (!add_op(argv[i], cluster, ioctx, op)) {
      std::cerr << "cannot send op " << argv[i] << std::endl;
      return 2;
    }
  }
  r = ioctx.operate(argv[2], &op);
  if (r < 0) {
    std::cerr << "error: " << cpp_strerror(r) << std::endl;
    return 1;
  }
  return 0;
}
