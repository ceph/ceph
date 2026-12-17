// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cerrno>
#include <memory>
#include <linux/limits.h>
#include <sys/types.h>
#include <sys/xattr.h>

namespace rgw::posix {

/* The names of an open file's extended attributes, as flistxattr(2) lists
 * them.  The kernel allocates a buffer the size the caller offers on every
 * call, and the 64 KiB maximum is 16 contiguous pages taken under the page
 * allocator's zone lock, which request threads then queue on;  the more
 * fragmented free memory is, the longer they wait.  An object's names fit
 * the inline buffer with room to spare.  Retry a longer list once with
 * the largest buffer Linux accepts. */
class XattrNames {
  char inline_buf[4096];
  std::unique_ptr<char[]> spill;

public:
  /* the list's length, or -1 with errno set, as flistxattr() returns */
  ssize_t list(int fd) {
    spill.reset();
    const ssize_t len = ::flistxattr(fd, inline_buf, sizeof(inline_buf));
    if (len < 0 && errno == ERANGE) {
      spill = std::make_unique_for_overwrite<char[]>(XATTR_LIST_MAX);
      return ::flistxattr(fd, spill.get(), XATTR_LIST_MAX);
    }
    return len;
  }

  const char* data() const { return spill ? spill.get() : inline_buf; }
};

} // namespace rgw::posix
