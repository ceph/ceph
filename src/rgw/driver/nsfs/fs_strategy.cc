// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <linux/capability.h>

#include "fs_strategy.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fmt/format.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <linux/fs.h>
#include <linux/stat.h>
#include <cctype>
#include <climits>
#include <mutex>
#include <random>
#include <sys/ioctl.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <sys/xattr.h>
#include <unistd.h>

#include "gpfs/gpfs.h"
#include "gpfs/gpfs_fcntl.h"

#include "common/dout_fmt.h"
#include "include/scope_guard.h"
#include "common/errno.h"
#include "driver/posix/xattr_names.h"

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context

namespace rgw { namespace sal { namespace nsfs {

static uint64_t statx_mtime_ns(const struct statx& stx)
{
  return (uint64_t)stx.stx_mtime.tv_sec * 1000000000ULL
       + stx.stx_mtime.tv_nsec;
}

static bool stat_matches(int fd, const std::string& name,
                         uint64_t expected_mtime_ns, uint64_t expected_ino)
{
  struct statx stx;
  int ret = nsfs::statx(fd, name.c_str(), 0, STATX_INO | STATX_MTIME, &stx);
  if (ret < 0) {
    return false;
  }
  return statx_mtime_ns(stx) == expected_mtime_ns &&
         stx.stx_ino == expected_ino;
}

namespace {

struct TempNameSource {
  std::mutex m;
  std::string host;
  pid_t pid{0};
  uint64_t nonce{0};
  std::atomic<uint64_t> seq{0};

  TempNameSource() {
    char h[HOST_NAME_MAX + 1] = {};
    if (::gethostname(h, sizeof(h) - 1) == 0) {
      host = h;
    }
    for (auto& c : host) {
      if (!(std::isalnum(static_cast<unsigned char>(c)) || (c == '.') ||
	    (c == '-'))) {
	c = '-';
      }
    }
  }
};

TempNameSource& temp_name_source()
{
  static TempNameSource s;
  return s;
}

uint64_t draw_nonce()
{
  uint64_t n = 0;
  if (::getrandom(&n, sizeof(n), 0) != static_cast<ssize_t>(sizeof(n))) {
    std::random_device rd;
    n = (static_cast<uint64_t>(rd()) << 32) ^ rd();
  }
  return n;
}

} // anonymous namespace

std::string temp_name(std::string_view prefix)
{
  auto& s = temp_name_source();
  const pid_t pid = ::getpid();
  uint64_t nonce;
  {
    std::lock_guard lock(s.m);
    if (s.pid != pid) {
      s.pid = pid;
      s.nonce = draw_nonce();
    }
    nonce = s.nonce;
  }
  return fmt::format("{}{}@{}_{:016x}_{}", prefix, pid, s.host, nonce,
		     s.seq.fetch_add(1, std::memory_order_relaxed));
}

/* --- the ring, for an identity (N-D3) -----------------------------------
 *
 * An impersonated link, rename or attribute operation goes through the
 * ring under the identity's personality rather than to a pool thread
 * switched to it.  Who runs it and what it returns are unchanged;  the
 * pool remains the path when the ring cannot run it (nsfs::ring_as()).
 * A failed linkat, renameat or fsetxattr does not cancel the op chained
 * after it (probes/linkchainprobe.c), so a chain is used only where the
 * op after a failure is a harmless read, and a step that depends on a
 * result is submitted after it. */

namespace {

UringOp ring_op(UringOp::Kind kind, int fd, const char* path,
		int fd2 = AT_FDCWD, const char* path2 = nullptr, int flags = 0)
{
  UringOp op{kind};
  op.fd = fd;
  op.path = path;
  op.fd2 = fd2;
  op.path2 = path2;
  op.flags = flags;
  return op;
}

UringOp statx_op(int fd, const char* path, struct statx* stx)
{
  UringOp op = ring_op(UringOp::Kind::statx, fd, path);
  op.len = STATX_INO | STATX_MTIME;
  op.buf = stx;
  return op;
}

bool statx_is(const struct statx& stx, uint64_t mtime_ns, uint64_t ino)
{
  return (statx_mtime_ns(stx) == mtime_ns) && (stx.stx_ino == ino);
}

} // anonymous namespace

int read_xattrs_as(const DoutPrefixProvider* dpp, int fd,
		   const FSIdentity& id, optional_yield y,
		   const std::function<bool(const std::string&)>& want,
		   std::vector<XattrValue>& out)
{
  /* every attribute an object carries in practice fits;  the largest is
   * the encoded ACL, a couple of hundred bytes */
  enum { INLINE_VALUE_MAX = 1024 };
  if (!id.active()) {
    return -ENXIO;
  }
  rgw::posix::XattrNames listed;
  const ssize_t list_len = listed.list(fd);
  if (list_len < 0) {
    return -errno;
  }
  const char* const namebuf = listed.data();
  std::vector<XattrValue> vals;
  std::vector<size_t> wanted;
  for (const char* p = namebuf; p < namebuf + list_len; p += strlen(p) + 1) {
    XattrValue v;
    v.name = p;
    v.read = want(v.name);
    if (v.read) {
      wanted.push_back(vals.size());
    }
    vals.push_back(std::move(v));
  }

  /* a value read on the pool, as `id`:  a batch the ring could not take,
   * and the sized retry of one that did not fit */
  const auto read_on_pool = [&](XattrValue& v, size_t len) -> int {
    return with_identity(dpp, id, nsfs::HopKind::attr_read, [&]() -> int {
      const ssize_t n = nsfs::fgetxattr(fd, v.name.c_str(),
					len ? v.value.data() : nullptr, len);
      return (n < 0) ? -errno : static_cast<int>(n);
    }, y);
  };

  std::array<UringOp, URING_CHAIN_MAX> ops;
  for (size_t at = 0, n = 0; at < wanted.size(); at += n) {
    n = std::min(posix_uring_chain_room(dpp), wanted.size() - at);
    for (size_t i = 0; i < n; ++i) {
      XattrValue& v = vals[wanted[at + i]];
      v.value.resize(INLINE_VALUE_MAX);
      ops[i] = ring_op(UringOp::Kind::fgetxattr, fd, v.name.c_str());
      ops[i].buf = v.value.data();
      ops[i].len = v.value.size();
    }
    if (ring_as(dpp, id, ops.data(), n, y) < 0) {
      if (at == 0) {
	return -ENXIO;		/* nothing read:  the caller reads on the pool */
      }
      for (size_t i = 0; i < n; ++i) {
	ops[i].result = read_on_pool(vals[wanted[at + i]], INLINE_VALUE_MAX);
      }
    }
    for (size_t i = 0; i < n; ++i) {
      XattrValue& v = vals[wanted[at + i]];
      int r = ops[i].result;
      if (r == -ERANGE) {
	/* larger than the inline buffer:  sized, then read */
	UringOp size = ring_op(UringOp::Kind::fgetxattr, fd, v.name.c_str());
	r = op_as(dpp, id, nsfs::HopKind::attr_read, size, [&]() -> int {
	  const ssize_t k = nsfs::fgetxattr(fd, v.name.c_str(), nullptr, 0);
	  return (k < 0) ? -errno : static_cast<int>(k);
	}, y);
	if (r > 0) {
	  v.value.resize(r);
	  UringOp read = ring_op(UringOp::Kind::fgetxattr, fd, v.name.c_str());
	  read.buf = v.value.data();
	  read.len = v.value.size();
	  r = op_as(dpp, id, nsfs::HopKind::attr_read, read, [&]() -> int {
	    return read_on_pool(v, v.value.size());
	  }, y);
	}
      }
      if (r < 0) {
	v.err = -r;
	v.value.clear();
      } else {
	v.value.resize(r);
      }
    }
  }
  out = std::move(vals);
  return 0;
}

/* The names on a file and the bytes of their values, as far as they can
 * be read;  false if they cannot be listed. */
static bool xattr_usage(int fd, size_t& count, size_t& bytes)
{
  count = bytes = 0;
  ssize_t n = ::flistxattr(fd, nullptr, 0);
  if (n <= 0) {
    return (n == 0);
  }
  std::string list(n, '\0');
  n = ::flistxattr(fd, list.data(), list.size());
  if (n < 0) {
    return false;
  }
  for (size_t at = 0; at < static_cast<size_t>(n);) {
    const char* nm = list.data() + at;
    const ssize_t v = nsfs::fgetxattr(fd, nm, nullptr, 0);
    if (v >= 0) {
      ++count;
      bytes += v;
    }
    at += strlen(nm) + 1;
  }
  return true;
}

/* A failed fsetxattr(2), logged with what an operator needs to see why.
 * The error alone misleads:  a file's extended-attribute space can fill
 * while the filesystem has terabytes free -- GPFS holds about 50 KB of
 * them per file -- and the write then fails with "No space left on
 * device".  So the line names the file, the value's size and, for
 * ENOSPC, what the file's attributes already take and what the
 * filesystem has free.  Run only on a failure:  a write that succeeds
 * costs nothing more. */
static void log_fsetxattr_failure(const DoutPrefixProvider* dpp, int fd,
				  const std::string& name, size_t len, int err)
{
  /* off the stack:  this may run on a coroutine's */
  std::string path(PATH_MAX, '\0');
  const ssize_t tl = ::readlink(fmt::format("/proc/self/fd/{}", fd).c_str(),
				path.data(), path.size());
  if ((tl > 0) && (static_cast<size_t>(tl) < path.size())) {
    path.resize(tl);
  } else {
    path = fmt::format("fd {}", fd);
  }

  struct statfs sfs;
  const bool have_fs = (::fstatfs(fd, &sfs) == 0);
  const bool gpfs = have_fs && (sfs.f_type == GPFS_SUPER_MAGIC);

  std::string why;
  if (err == ENOSPC) {
    size_t count = 0;
    size_t bytes = 0;
    why = ":  the file's extended attributes have no room for it";
    if (xattr_usage(fd, count, bytes)) {
      why += fmt::format(" ({} attributes already take {} bytes)", count,
			 bytes);
    }
    if (gpfs) {
      why += ", GPFS holds about 50 KB of them per file";
    }
    if (have_fs) {
      why += fmt::format(";  the filesystem has {:.1f} GiB free",
			 (double)sfs.f_bavail * sfs.f_bsize / (1ull << 30));
    }
  } else if (err == E2BIG) {
    why = ":  over the kernel's 64 KiB limit for one extended attribute";
  } else if ((err == EINVAL) && gpfs &&
	     (len > GPFS_FCNTL_XATTR_MAX_VALUELEN)) {
    why = ":  GPFS takes at most 16 KiB in one extended attribute";
  }
  ldpp_dout_fmt(dpp, 0, "ERROR: fsetxattr {} ({} bytes) on {} failed: {}{}",
		name, len, path, cpp_strerror(err), why);
}

int set_xattrs_as(const DoutPrefixProvider* dpp, int fd,
		  const xattr_map_t& attrs, optional_yield y,
		  const FSIdentity& id)
{
  if (attrs.empty()) {
    return 0;			/* and no hop to write nothing */
  }
  if (id.active() && nsfs::ring_metadata_changes()) {
    /* Batched, a ring's chain room to a submission (posix_uring_chain_room()),
     * so never more than URING_CHAIN_MAX.  A failed set does not
     * cancel the rest, so every entry is written that can be, and the
     * first error is returned (DECISIONS 2026-11-10). */
    std::array<UringOp, URING_CHAIN_MAX> ops;
    std::array<const std::string*, URING_CHAIN_MAX> names;
    int first = 0;
    bool ran = false;
    auto it = attrs.begin();
    while (it != attrs.end()) {
      size_t n = 0;
      const size_t room = posix_uring_chain_room(dpp);
      for (; (n < room) && (it != attrs.end()); ++n, ++it) {
	ops[n] = ring_op(UringOp::Kind::fsetxattr, fd, it->first.c_str());
	ops[n].buf = const_cast<char*>(it->second.data());
	ops[n].len = it->second.size();
	names[n] = &it->first;
      }
      if (nsfs::ring_as(dpp, id, ops.data(), n, y) < 0) {
	if (!ran) {
	  break;		/* nothing written:  the pool, below, does it all */
	}
	/* the rest of this batch on the pool, as the identity */
	for (size_t i = 0; i < n; ++i) {
	  const std::string& nm = *names[i];
	  const UringOp& op = ops[i];
	  ops[i].result = nsfs::with_identity(dpp, id, nsfs::HopKind::attr_write, [&]() -> int {
	    return (::fsetxattr(fd, nm.c_str(), op.buf, op.len, 0) < 0)
	      ? -errno : 0;
	  }, y);
	}
      }
      ran = true;
      for (size_t i = 0; i < n; ++i) {
	const int r = ops[i].result;
	if (r >= 0) {
	  continue;
	}
	if ((r == -EACCES) || (r == -EPERM)) {
	  ldpp_dout_fmt(dpp, 10, "fsetxattr {} denied: {}", *names[i],
			cpp_strerror(-r));
	} else {
	  log_fsetxattr_failure(dpp, fd, *names[i], ops[i].len, -r);
	}
	if (first == 0) {
	  first = r;
	}
      }
    }
    if (ran) {
      return first;
    }
  }

  return nsfs::with_identity(dpp, id, nsfs::HopKind::attr_write, [&]() -> int {
  for (auto& [name, value] : attrs) {
    int ret = ::fsetxattr(fd, name.c_str(), value.data(), value.size(), 0);
    if (ret < 0) {
      int err = errno;
      /* a denial is the caller's to handle -- raise site 1 retries it
       * raised, the access model performs it, or the caller fails and
       * says so -- so it is not an error here */
      if ((err == EACCES) || (err == EPERM)) {
        ldpp_dout_fmt(dpp, 10, "fsetxattr {} denied: {}", name,
                               cpp_strerror(err));
      } else {
        log_fsetxattr_failure(dpp, fd, name, value.size(), err);
      }
      return -err;
    }
  }
  return 0;
  }, y);
}

/* --- POSIXStrategy ---------------------------------------------------- */

int POSIXStrategy::link_temp_file(int temp_fd, int dir_fd,
                                  const std::string& name,
                                  const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  const nsfs::FSIdentity& id, bool expect_absent)
{
  if (expect_absent) {
    const int ret = link_temp_file_excl(temp_fd, dir_fd, name, dpp, y, id);
    if (ret != -EEXIST) {
      return ret;
    }
  }

  if (id.active() && nsfs::ring_metadata_changes()) {
    /* On the ring, a step at a time:  chained, the rename would run
     * after a failed link, and an entry already at the temp name would
     * be renamed over the object. */
    const std::string proc = fmt::format("/proc/self/fd/{}", temp_fd);
    const std::string tmp = temp_name(TMP_LINK_PREFIX);
    UringOp link = ring_op(UringOp::Kind::linkat, AT_FDCWD, proc.c_str(), dir_fd,
			   tmp.c_str(), AT_SYMLINK_FOLLOW);
    if (nsfs::ring_as(dpp, id, &link, 1, y) == 0) {
      if (link.result < 0) {
	ldpp_dout_fmt(dpp, 0, "ERROR: linkat for temp file: {}",
		      cpp_strerror(-link.result));
	return link.result;
      }
      const int r = op_as(dpp, id, nsfs::HopKind::link,
	ring_op(UringOp::Kind::renameat, dir_fd, tmp.c_str(), dir_fd,
		name.c_str()),
	[&]() -> int {
	  return (::renameat(dir_fd, tmp.c_str(), dir_fd, name.c_str()) < 0)
	    ? -errno : 0;
	}, y);
      if (r < 0) {
	(void) op_as(dpp, id, nsfs::HopKind::link,
	  ring_op(UringOp::Kind::unlinkat, dir_fd, tmp.c_str()),
	  [&]() -> int {
	    return (::unlinkat(dir_fd, tmp.c_str(), 0) < 0) ? -errno : 0;
	  }, y);
	ldpp_dout_fmt(dpp, 0, "ERROR: renameat for temp file: {}",
		      cpp_strerror(-r));
	return r;
      }
      return 0;
    }
  }

  return nsfs::with_identity(dpp, id, nsfs::HopKind::link, [&]() -> int {
  const std::string temp_file_path = fmt::format("/proc/self/fd/{}", temp_fd);

  /* link the O_TMPFILE into the directory under a temp name, then
   * rename to the final name — two-step because linkat(2) cannot
   * atomically replace an existing entry */
  std::string tmp_name = temp_name(TMP_LINK_PREFIX);

  int ret = ::linkat(AT_FDCWD, temp_file_path.c_str(),
                     dir_fd, tmp_name.c_str(), AT_SYMLINK_FOLLOW);
  if (ret < 0) {
    ret = errno;
    ldpp_dout_fmt(dpp, 0, "ERROR: linkat for temp file: {}", cpp_strerror(ret));
    return -ret;
  }

  ret = ::renameat(dir_fd, tmp_name.c_str(), dir_fd, name.c_str());
  if (ret < 0) {
    ret = errno;
    ::unlinkat(dir_fd, tmp_name.c_str(), 0);
    ldpp_dout_fmt(dpp, 0, "ERROR: renameat for temp file: {}",
                          cpp_strerror(ret));
    return -ret;
  }

  return 0;
  }, y);
}

SafeResult POSIXStrategy::safe_link(const DoutPrefixProvider* dpp,
                                    int src_dir_fd,
                                    const std::string& src_name,
                                    int dst_dir_fd,
                                    const std::string& dst_name,
                                    uint64_t expected_mtime_ns,
                                    uint64_t expected_ino,
                                     optional_yield y,
                                     const nsfs::FSIdentity& id)
{
  if (id.active() && nsfs::ring_metadata_changes()) {
    /* one chain:  the statx after a failed link reads, harmlessly, and
     * its result is not used */
    struct statx stx = {};
    UringOp ops[2] = {
      ring_op(UringOp::Kind::linkat, src_dir_fd, src_name.c_str(),
	      dst_dir_fd, dst_name.c_str()),
      statx_op(dst_dir_fd, dst_name.c_str(), &stx),
    };
    if (nsfs::ring_as(dpp, id, ops, 2, y) == 0) {
      const int lr = ops[0].result;
      if (lr == -EEXIST) {
	return SafeResult::MISMATCH;
      }
      if ((lr == -EACCES) || (lr == -EPERM)) {
	return SafeResult::DENIED;
      }
      if (lr < 0) {
	return SafeResult::ERROR;
      }
      if ((ops[1].result >= 0) &&
	  statx_is(stx, expected_mtime_ns, expected_ino)) {
	return SafeResult::OK;
      }
      (void) op_as(dpp, id, nsfs::HopKind::link,
	ring_op(UringOp::Kind::unlinkat, dst_dir_fd, dst_name.c_str()),
	[&]() -> int {
	  return (::unlinkat(dst_dir_fd, dst_name.c_str(), 0) < 0) ? -errno : 0;
	}, y);
      return SafeResult::MISMATCH;
    }
  }

  return nsfs::with_identity_r(dpp, id, nsfs::HopKind::link, [&]() -> SafeResult {
  int ret = ::linkat(src_dir_fd, src_name.c_str(),
                     dst_dir_fd, dst_name.c_str(), 0);
  if (ret < 0) {
    if (errno == EEXIST) {
      return SafeResult::MISMATCH;
    }
    if ((errno == EACCES) || (errno == EPERM)) {
      return SafeResult::DENIED;
    }
    return SafeResult::ERROR;
  }
  if (stat_matches(dst_dir_fd, dst_name, expected_mtime_ns, expected_ino)) {
    return SafeResult::OK;
  }
  ::unlinkat(dst_dir_fd, dst_name.c_str(), 0);
  return SafeResult::MISMATCH;
  }, y);
}

SafeResult POSIXStrategy::safe_unlink(const DoutPrefixProvider* dpp,
                                      int dir_fd, const std::string& name,
                                      int tmp_dir_fd,
                                      uint64_t expected_mtime_ns,
                                      uint64_t expected_ino,
                                       optional_yield y,
                                       const nsfs::FSIdentity& id)
{
  if (id.active() && nsfs::ring_metadata_changes()) {
    /* the rename and its check as one chain;  then the unlink, or the
     * rename back, which depend on the check */
    const std::string tmp = temp_name(UNLINK_TMP_PREFIX);
    struct statx stx = {};
    UringOp ops[2] = {
      ring_op(UringOp::Kind::renameat, dir_fd, name.c_str(), tmp_dir_fd,
	      tmp.c_str()),
      statx_op(tmp_dir_fd, tmp.c_str(), &stx),
    };
    if (nsfs::ring_as(dpp, id, ops, 2, y) == 0) {
      const int rr = ops[0].result;
      if (rr == -ENOENT) {
	return SafeResult::OK;
      }
      if ((rr == -EACCES) || (rr == -EPERM)) {
	return SafeResult::DENIED;
      }
      if (rr < 0) {
	return SafeResult::ERROR;
      }
      if ((ops[1].result >= 0) &&
	  statx_is(stx, expected_mtime_ns, expected_ino)) {
	(void) op_as(dpp, id, nsfs::HopKind::link,
	  ring_op(UringOp::Kind::unlinkat, tmp_dir_fd, tmp.c_str()),
	  [&]() -> int {
	    return (::unlinkat(tmp_dir_fd, tmp.c_str(), 0) < 0) ? -errno : 0;
	  }, y);
	return SafeResult::OK;
      }
      (void) op_as(dpp, id, nsfs::HopKind::link,
	ring_op(UringOp::Kind::renameat, tmp_dir_fd, tmp.c_str(), dir_fd,
		name.c_str()),
	[&]() -> int {
	  return (::renameat(tmp_dir_fd, tmp.c_str(), dir_fd, name.c_str()) < 0)
	    ? -errno : 0;
	}, y);
      return SafeResult::MISMATCH;
    }
  }

  return nsfs::with_identity_r(dpp, id, nsfs::HopKind::link, [&]() -> SafeResult {
  std::string tmp_name = temp_name(UNLINK_TMP_PREFIX);

  int ret = ::renameat(dir_fd, name.c_str(),
                       tmp_dir_fd, tmp_name.c_str());
  if (ret < 0) {
    if (errno == ENOENT) {
      return SafeResult::OK;
    }
    if ((errno == EACCES) || (errno == EPERM)) {
      return SafeResult::DENIED;
    }
    return SafeResult::ERROR;
  }
  if (stat_matches(tmp_dir_fd, tmp_name, expected_mtime_ns, expected_ino)) {
    ::unlinkat(tmp_dir_fd, tmp_name.c_str(), 0);
    return SafeResult::OK;
  }
  ::renameat(tmp_dir_fd, tmp_name.c_str(), dir_fd, name.c_str());
  return SafeResult::MISMATCH;
  }, y);
}

/* --- FSStrategy ------------------------------------------------------- */

bool probe_shares_extents(const DoutPrefixProvider* dpp,
                          const std::string& dir)
{
  /* ASK FICLONE, and measure nothing.
   *
   * Three signals were tried here and two of them lie (measured
   * 2026-09-26, probes/cfrprobe.c, XFS reflink=1 against tmpfs):
   *
   *   copy_file_range's return value -- positive on both, because it
   *   copies where it cannot share.  This reported "shares extents" for
   *   every filesystem but GPFS.
   *
   *   the destination's st_blocks -- 2048 on both, because a reflinked
   *   file's extents still count toward its own block total.  This
   *   reported "does not share" for XFS with reflink on.
   *
   *   statfs free space -- 0 on XFS, a full megabyte on tmpfs, so it
   *   does discriminate.  Not used:  the data root may have other
   *   gateways writing to it, and a concurrent write moves free space
   *   under the probe.
   *
   * FICLONE is the same kernel path (remap_file_range) that lets
   * copy_file_range share, it returns locally and deterministically,
   * and GPFS returns EOPNOTSUPP to it exactly as it does to
   * copy_file_range at every granularity. */
  const std::string src = fmt::format("{}/.cfr-probe.src", dir);
  const std::string dst = fmt::format("{}/.cfr-probe.dst", dir);

  int sfd = ::open(src.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0600);
  if (sfd < 0) {
    ldpp_dout_fmt(dpp, 5, "probe_shares_extents: cannot write in {}: {}", dir,
                          cpp_strerror(errno));
    return false;
  }
  auto close_src = make_scope_guard([sfd, &src] {
    ::close(sfd);
    ::unlink(src.c_str());
  });

  char buf[4096];
  memset(buf, 0, sizeof(buf));
  if (::write(sfd, buf, sizeof(buf)) != (ssize_t) sizeof(buf)) {
    return false;
  }

  int dfd = ::open(dst.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
  if (dfd < 0) {
    return false;
  }
  auto close_dst = make_scope_guard([dfd, &dst] {
    ::close(dfd);
    ::unlink(dst.c_str());
  });

  const bool shares = (::ioctl(dfd, FICLONE, sfd) == 0);
  const int err = errno;

  ldpp_dout_fmt(dpp, 1, "nsfs: filesystem at {}{}{}", dir,
                        (shares
                         ? " shares extents (FICLONE)"
                         : " does not share extents;  copies fall back to "
                           "a buffer"),
                        (shares
                         ? ""
                         : std::string(" (") + cpp_strerror(err) + ")"));
  return shares;
}



int FSStrategy::link_temp_file_excl(int temp_fd, int dir_fd,
				    const std::string& name,
				    const DoutPrefixProvider* dpp,
				    optional_yield y,
				    const nsfs::FSIdentity& id)
{
  if (id.active() && nsfs::ring_metadata_changes()) {
    const std::string proc = fmt::format("/proc/self/fd/{}", temp_fd);
    UringOp link = ring_op(UringOp::Kind::linkat, AT_FDCWD, proc.c_str(), dir_fd,
			   name.c_str(), AT_SYMLINK_FOLLOW);
    if (nsfs::ring_as(dpp, id, &link, 1, y) == 0) {
      if ((link.result < 0) && (link.result != -EEXIST)) {
	ldpp_dout_fmt(dpp, 0, "ERROR: exclusive linkat for temp file: {}",
		      cpp_strerror(-link.result));
      }
      return (link.result < 0) ? link.result : 0;
    }
  }

  return nsfs::with_identity(dpp, id, nsfs::HopKind::link, [&]() -> int {
  const std::string temp_file_path = fmt::format("/proc/self/fd/{}", temp_fd);

  int ret = ::linkat(AT_FDCWD, temp_file_path.c_str(), dir_fd, name.c_str(),
		     AT_SYMLINK_FOLLOW);
  if (ret < 0) {
    ret = errno;
    if (ret != EEXIST) {
      ldpp_dout_fmt(dpp, 0, "ERROR: exclusive linkat for temp file: {}",
                            cpp_strerror(ret));
    }
    return -ret;
  }
  return 0;
  }, y);
}

size_t FSStrategy::preferred_io_size(int fd) const
{
  struct stat st;

  if (::fstat(fd, &st) < 0 || st.st_blksize <= 0) {
    return MIN_COPY_IO_SIZE;
  }
  size_t blksize = (size_t)st.st_blksize;
  if (blksize < MIN_COPY_IO_SIZE) {
    return MIN_COPY_IO_SIZE;
  }
  if (blksize > MAX_COPY_IO_SIZE) {
    return MAX_COPY_IO_SIZE;
  }
  return blksize;
}

int FSStrategy::copy_buffered(const DoutPrefixProvider* dpp, size_t bufsz,
                              int src_fd, off_t src_off,
                              int dst_fd, off_t dst_off, off_t len,
                              const CopyHints& hints)
{
  auto buf = std::make_unique<char[]>(bufsz);

  while (len > 0) {
    size_t want = (len < (off_t)bufsz) ? (size_t)len : bufsz;
    ssize_t nr = ::pread(src_fd, buf.get(), want, src_off);
    if (nr < 0) {
      int err = errno;
      ldpp_dout_fmt(dpp, 0, "ERROR: copy_range: pread at {} failed: {}",
                            src_off, cpp_strerror(err));
      return -err;
    }
    if (nr == 0) {
      /* source is shorter than the caller believed;  the caller sized the
       * copy from its own statx, so this is a truncation under us */
      ldpp_dout_fmt(dpp, 5, "copy_range: short source at {}, {} bytes unread",
                            src_off, len);
      break;
    }

    ssize_t done = 0;
    while (done < nr) {
      ssize_t nw = ::pwrite(dst_fd, buf.get() + done, nr - done,
                            dst_off + done);
      if (nw <= 0) {
        int err = (nw < 0) ? errno : EIO;
        ldpp_dout_fmt(dpp, 0, "ERROR: copy_range: pwrite at {} failed: {}",
                              (dst_off + done), cpp_strerror(err));
        return -err;
      }
      done += nw;
    }

    src_off += nr;
    dst_off += nr;
    len -= nr;
    if (hints.buffered_bytes) {
      *hints.buffered_bytes += nr;
    }
  }
  return 0;
}

int FSStrategy::copy_range(const DoutPrefixProvider* dpp,
                           int src_fd, off_t src_off,
                           int dst_fd, off_t dst_off, off_t len,
                           const CopyHints& hints)
{
  off_t soff = src_off, doff = dst_off;

  if (hints.force_buffered) {
    return copy_buffered(dpp, preferred_io_size(src_fd),
                         src_fd, soff, dst_fd, doff, len, hints);
  }

  while (len > 0) {
    ssize_t copied = ::copy_file_range(src_fd, &soff, dst_fd, &doff,
                                       len, 0);
    if (copied == 0) {
      ldpp_dout_fmt(dpp, 5, "copy_range: short source at {}, {} bytes unread",
                            soff, len);
      break;
    }
    if (copied < 0) {
      if (errno == EXDEV || errno == ENOSYS || errno == EOPNOTSUPP) {
        return copy_buffered(dpp, preferred_io_size(src_fd),
                             src_fd, soff, dst_fd, doff, len, hints);
      }
      int err = errno;
      ldpp_dout_fmt(dpp, 0, "ERROR: copy_range: copy_file_range failed: {}",
                            cpp_strerror(err));
      return -err;
    }
    len -= copied;
  }
  return 0;
}

/* OFD (open file description) lock handle — per-fd, works across
 * threads and processes, and on GPFS across its nodes:  two that each
 * read, wait and write under it lose none of the writes (measured
 * 2026-12-29;  with flock(2) they lose half). */
class OFDLockHandle : public VersionLockHandle {
  int fd;
public:
  OFDLockHandle(const DoutPrefixProvider* dpp, int fd) : fd(fd) {
    if (fd < 0) {
      ldpp_dout_fmt(dpp, 0, "ERROR: version lock: no lock file: {}",
		    cpp_strerror(-fd));
      return;
    }
    /* The wait for the lock can end without it:  GPFS does that, under
     * load, with EINTR and no signal of ours.  Taken for held, the change
     * it guards runs beside another writer's. */
    static constexpr std::chrono::seconds PATIENCE{30};
    const auto until = std::chrono::steady_clock::now() + PATIENCE;
    for (;;) {
      struct flock fl{};
      fl.l_type = F_WRLCK;
      fl.l_whence = SEEK_SET;
      if (::fcntl(fd, F_OFD_SETLKW, &fl) == 0) {
	return;
      }
      const int err = errno;
      if ((err == EINTR) || (err == EAGAIN) || (err == EDEADLK) ||
	  (err == ENOLCK)) {
	if (std::chrono::steady_clock::now() < until) {
	  if (err != EINTR) {
	    std::this_thread::sleep_for(std::chrono::milliseconds(1));
	  }
	  continue;
	}
      }
      ldpp_dout_fmt(dpp, 0, "ERROR: version lock: {};  going on without it",
		    cpp_strerror(err));
      return;
    }
  }
  ~OFDLockHandle() override {
    if (fd >= 0) {
      struct flock fl{};
      fl.l_type = F_UNLCK;
      fl.l_whence = SEEK_SET;
      ::fcntl(fd, F_OFD_SETLK, &fl);
      ::close(fd);
    }
  }
};

std::unique_ptr<VersionLockHandle> POSIXStrategy::version_lock(
  const DoutPrefixProvider* dpp, int lock_fd)
{
  return std::make_unique<OFDLockHandle>(dpp, lock_fd);
}

int POSIXStrategy::get_xattrs(const DoutPrefixProvider* dpp, int fd,
                              xattr_map_t& attrs,
                              optional_yield y,
                              const nsfs::FSIdentity& id)
{
  if (id.active()) {
    /* The gateway lists the names, which needs no permission (measured
     * 2026-10-20), and the identity reads the values on the ring, each
     * of which does (DECISIONS 2026-11-10). */
    std::vector<XattrValue> vals;
    const int r = read_xattrs_as(dpp, fd, id, y,
				 [](const std::string&) { return true; }, vals);
    if (r < 0 && r != -ENXIO) {
      ldpp_dout_fmt(dpp, 0, "ERROR: flistxattr failed: {}", cpp_strerror(-r));
      return r;
    }
    if (r == 0) {
      for (auto& v : vals) {
	if (v.err == 0) {
	  attrs.emplace(std::move(v.name), std::move(v.value));
	  continue;
	}
	/* gone, unreadable, or it grew again between the sizing and the
	 * read, as below */
	if ((v.err == ENODATA) || (v.err == EACCES) || (v.err == ERANGE)) {
	  continue;
	}
	ldpp_dout_fmt(dpp, 0, "ERROR: fgetxattr {} failed: {}", v.name,
		      cpp_strerror(v.err));
	return -v.err;
      }
      return 0;
    }
  }

  /* The whole read, not each call:  this is a listing plus one
   * fetch per name, and flistxattr has no io_uring opcode.  Each
   * value needs read permission on the object, which the identity
   * has and the gateway may not. */
  return nsfs::with_identity(dpp, id, nsfs::HopKind::attr_read, [&]() -> int {
  /* large enough for every attribute an object carries in practice;  the
   * biggest is the encoded ACL at a couple of hundred bytes */
  enum { INLINE_VALUE_MAX = 1024 };
  rgw::posix::XattrNames listed;
  ssize_t list_len = listed.list(fd);
  if (list_len < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 0, "ERROR: flistxattr failed: {}", cpp_strerror(err));
    return -err;
  }
  if (list_len == 0) {
    return 0;
  }

  const char* p = listed.data();
  ssize_t remaining = list_len;
  while (remaining > 0) {
    std::string name(p);
    ssize_t keylen = name.size() + 1;

    /* Read straight into a stack buffer.  Sizing the value with a nullptr
     * call first doubles the syscalls on this path and nothing needs the
     * size:  every attribute an object actually carries fits well inside
     * INLINE_VALUE_MAX.  A value that does not fit falls back to the
     * size-then-read pair.  Mirrors get_x_attrs() in rgw_sal_nsfs.cc. */
    char valbuf[INLINE_VALUE_MAX];
    std::string spill;
    const char* vp = valbuf;
    ssize_t vallen = nsfs::fgetxattr(fd, p, valbuf, sizeof(valbuf));

    if (vallen < 0 && errno == ERANGE) {
      vallen = nsfs::fgetxattr(fd, p, nullptr, 0);
      if (vallen > 0) {
        spill.resize(vallen);
        vp = spill.data();
        vallen = nsfs::fgetxattr(fd, p, spill.data(), vallen);
      }
    }

    if (vallen < 0) {
      /* gone, unreadable, or it grew again between the sizing and the read */
      if (errno == ENODATA || errno == EACCES || errno == ERANGE) {
        remaining -= keylen;
        p += keylen;
        continue;
      }
      int err = errno;
      ldpp_dout_fmt(dpp, 0, "ERROR: fgetxattr {} failed: {}", p,
                            cpp_strerror(err));
      return -err;
    }

    attrs.emplace(std::move(name), std::string(vp, vallen));
    remaining -= keylen;
    p += keylen;
  }
  return 0;
  }, y);
}

int POSIXStrategy::set_xattrs(const DoutPrefixProvider* dpp, int fd,
                              const xattr_map_t& attrs,
                              optional_yield y,
                              const nsfs::FSIdentity& id)
{
  return set_xattrs_as(dpp, fd, attrs, y, id);
}

int POSIXStrategy::remove_xattrs(const DoutPrefixProvider* dpp, int fd,
                                 const std::vector<std::string>& names,
                                 optional_yield y,
                                 const nsfs::FSIdentity& id)
{
  return nsfs::with_identity(dpp, id, [&]() -> int {
  for (auto& name : names) {
    int ret = ::fremovexattr(fd, name.c_str());
    if (ret < 0 && errno != ENODATA) {
      int err = errno;
      /* a denial is the caller's to handle, as set_xattrs()'s is */
      if ((err == EACCES) || (err == EPERM)) {
        ldpp_dout_fmt(dpp, 10, "fremovexattr {} denied: {}", name,
                               cpp_strerror(err));
      } else {
        ldpp_dout_fmt(dpp, 0, "ERROR: fremovexattr {} failed: {}", name,
                              cpp_strerror(err));
      }
      return -err;
    }
  }
  return 0;
  }, y);
}

int FSStrategy::clone_file_by_copy(const DoutPrefixProvider* dpp,
                                   int src_dir_fd,
                                   const std::string& src_name,
                                   int dst_dir_fd,
                                   const std::string& dst_name,
                                   optional_yield y,
                                   const CopyHints& hints,
                                   bool excl,
                                   const nsfs::FSIdentity& id,
                                   bool src_as_gateway)
{
  /* A copy is a read of the source and a write of the destination,
   * and both are on the access-model axis.  The read can be an
   * operation S3 authorised against an object `id` does not
   * own;  the write can be a create S3 authorised in a directory
   * `id` cannot write, a bucket another identity created.  Either
   * is performed raised where the model permits it (`src_as_gateway`,
   * the model's answer for data), and the destination is then given to
   * `id`, as every raised create is (DECISIONS.md 2026-10-20),
   * so a copy they are entitled to never lands owned by the gateway.
   *
   * A retry rather than a decision, unlike the publish
   * (NSFSObject::link_temp_file):  opening the source is idempotent,
   * so only a copy whose source open fails with EACCES moves to the
   * gateway.  The publish had to
   * be decided in advance because its first step spends the
   * O_TMPFILE's one link.
   *
   * Hoisted out of the identity block below, because
   * nsfs::with_capabilities() rejects a raise on a thread that is
   * impersonating.
   *
   * CAP_DAC_OVERRIDE alone:  the open is read-only, so only the
   * permission check needs bypassing.  with_cross_account_retry()
   * raises CAP_FOWNER as well because it also serves attribute
   * writes. */
  static constexpr uint64_t COPY_SOURCE_CAPS =
    nsfs::cap_bit(CAP_DAC_OVERRIDE);
  /* the destination's create, and then what gives it its owner */
  static constexpr uint64_t COPY_DEST_CAPS =
    nsfs::cap_bit(CAP_DAC_OVERRIDE);
  static constexpr uint64_t COPY_CHOWN_CAPS = nsfs::cap_bit(CAP_CHOWN);

  int src_fd = -1;
  auto open_src = [&]() -> int {
    src_fd = ::openat(src_dir_fd, src_name.c_str(), O_RDONLY | O_NOFOLLOW);
    return (src_fd < 0) ? -errno : 0;
  };
  int oret = nsfs::with_identity(dpp, id, open_src, y);
  if ((oret == -EACCES) && src_as_gateway) {
    oret = nsfs::with_capabilities(dpp, COPY_SOURCE_CAPS, open_src);
    if (oret == 0) {
      cross_account_sources.fetch_add(1, std::memory_order_relaxed);
      ldpp_dout_fmt(dpp, 10, "nsfs: clone_file: the filesystem denied the "
                             "identity the source {} and the gateway read it, "
                             "which the access model permits", src_name);
    }
  }
  if (oret < 0) {
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_file: openat src={} failed: {}",
                          src_name, cpp_strerror(-oret));
    return oret;
  }
  auto close_src = make_scope_guard([&src_fd] {
    if (src_fd >= 0) {
      ::close(src_fd);
    }
  });

  /* The destination as `id`, and raised where the filesystem denies it
   * and the model permits;  hoisted out of the identity block below
   * for the same reason as the source.  A raised create is the
   * gateway's until the chown, so its mode is set first, while the
   * gateway may still set it. */
  const int dst_flags =
    O_WRONLY | O_NOFOLLOW | O_CREAT | (excl ? O_EXCL : O_TRUNC);
  int dst_fd = -1;
  auto open_dst = [&]() -> int {
    dst_fd = ::openat(dst_dir_fd, dst_name.c_str(), dst_flags,
		      file_create_mode());
    return (dst_fd < 0) ? -errno : 0;
  };
  bool dst_raised = false;
  int dret = nsfs::with_identity(dpp, id, open_dst, y);
  if (((dret == -EACCES) || (dret == -EPERM)) && src_as_gateway &&
      id.active()) {
    dret = nsfs::with_capabilities(dpp, COPY_DEST_CAPS, open_dst);
    if (dret == 0) {
      dst_raised = true;
      dret = apply_create_mode(dpp, dst_fd, file_create_mode(), null_yield);
    }
    if (dret == 0) {
      dret = nsfs::with_capabilities(dpp, COPY_CHOWN_CAPS, [&]() -> int {
	return (::fchown(dst_fd, id.cred.uid, id.cred.gid) < 0) ? -errno : 0;
      });
    }
    if (dret == 0) {
      ldpp_dout_fmt(dpp, 10, "nsfs: clone_file: the filesystem denied the "
                             "identity the destination {} and the gateway "
                             "made it as theirs, which the access model "
                             "permits", dst_name);
    } else if (dst_fd >= 0) {
      ::close(dst_fd);
      dst_fd = -1;
      (void) nsfs::with_capabilities(dpp, COPY_DEST_CAPS, [&]() -> int {
	return ::unlinkat(dst_dir_fd, dst_name.c_str(), 0);
      });
    }
  }
  if (dret < 0) {
    if (excl && (dret == -EEXIST)) {
      /* lost the race;  the caller joins the winner's file */
      return -EEXIST;
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_file: openat dst={} failed: {}",
                          dst_name, cpp_strerror(-dret));
    return dret;
  }

  /* the rest as `id`, who now owns the destination either way */
  int ret = nsfs::with_identity(dpp, id, [&]() -> int {
  struct statx stx;
  int ret = nsfs::statx(src_fd, "", AT_EMPTY_PATH, STATX_SIZE, &stx);
  if (ret < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_file: statx src={} failed: {}",
                          src_name, cpp_strerror(err));
    ::close(dst_fd);
    return -err;
  }

  ret = apply_create_mode(dpp, dst_fd, file_create_mode(), null_yield);
  if (ret == 0) {
    ret = copy_range(dpp, src_fd, 0, dst_fd, 0, stx.stx_size, hints);
  }
  ::close(dst_fd);

  if (ret < 0) {
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_file: copy {} → {} failed: {}",
                          src_name, dst_name, cpp_strerror(-ret));
    if (!dst_raised) {
      ::unlinkat(dst_dir_fd, dst_name.c_str(), 0);
    }
  }
  return ret;
  }, y);
  /* a raised destination is in a directory `id` cannot write,
   * so its removal is the gateway's too */
  if ((ret < 0) && dst_raised) {
    (void) nsfs::with_capabilities(dpp, COPY_DEST_CAPS, [&]() -> int {
      return ::unlinkat(dst_dir_fd, dst_name.c_str(), 0);
    });
  }
  return ret;
}

int FSStrategy::clone_fd_by_copy(const DoutPrefixProvider* dpp,
                                 int gw_src_fd,
                                 int dst_dir_fd, const std::string& dst_name,
                                 optional_yield y,
                                 const CopyHints& hints,
                                 const nsfs::FSIdentity& id,
                                 bool src_as_gateway)
{
  /* As `id`, the source reopened through the descriptor:  an open of
   * the magic link checks the file's permissions against the caller,
   * so the read is `id`'s and not the gateway's, which holds
   * `gw_src_fd`.
   *
   * Where the filesystem denies `id` and the access model
   * permits it, there is nothing to reopen:  `gw_src_fd` is already
   * the gateway's descriptor, so using it as it stands *is* the
   * gateway performing the read.  Hoisted out of the identity block
   * because the reopen is `id`'s and the fallback is not. */
  int own_fd = -1;
  if (id.active()) {
    const std::string via = fmt::format("/proc/self/fd/{}", gw_src_fd);
    int oret = nsfs::with_identity(dpp, id, [&]() -> int {
      own_fd = ::open(via.c_str(), O_RDONLY | O_CLOEXEC);
      return (own_fd < 0) ? -errno : 0;
    }, y);
    if ((oret == -EACCES) && src_as_gateway) {
      cross_account_sources.fetch_add(1, std::memory_order_relaxed);
      ldpp_dout_fmt(dpp, 10, "nsfs: clone_fd: the filesystem denied the "
                             "identity the source and the gateway read it, "
                             "which the access model permits");
    } else if (oret < 0) {
      ldpp_dout_fmt(dpp, 0, "ERROR: clone_fd: reopening the source failed: {}",
                            cpp_strerror(-oret));
      return oret;
    }
  }
  auto close_own = make_scope_guard([own_fd] {
    if (own_fd >= 0) {
      ::close(own_fd);
    }
  });
  const int src_fd = (own_fd >= 0) ? own_fd : gw_src_fd;

  struct statx stx;
  if (nsfs::statx(src_fd, "", AT_EMPTY_PATH, STATX_SIZE, &stx) < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_fd: statx src failed: {}",
                          cpp_strerror(err));
    return -err;
  }

  /* The destination is on the access-model axis as the source is, and
   * as clone_file_by_copy()'s is:  the O_TMPFILE as `id`, and raised
   * where the filesystem denies it and the model permits, then given
   * to `id`.  An O_TMPFILE open spends nothing, so a retry is safe;
   * its mode is set while the gateway may still set it. */
  static constexpr uint64_t COPY_DEST_CAPS =
    nsfs::cap_bit(CAP_DAC_OVERRIDE);
  static constexpr uint64_t COPY_CHOWN_CAPS = nsfs::cap_bit(CAP_CHOWN);
  int tmp_fd = -1;
  auto open_tmp = [&]() -> int {
    tmp_fd = ::openat(dst_dir_fd, ".", O_TMPFILE | O_WRONLY,
		      file_create_mode());
    return (tmp_fd < 0) ? -errno : 0;
  };
  int ret = nsfs::with_identity(dpp, id, open_tmp, y);
  if (((ret == -EACCES) || (ret == -EPERM)) && src_as_gateway &&
      id.active()) {
    ret = nsfs::with_capabilities(dpp, COPY_DEST_CAPS, open_tmp);
    if (ret == 0) {
      ret = apply_create_mode(dpp, tmp_fd, file_create_mode(), null_yield);
    }
    if (ret == 0) {
      ret = nsfs::with_capabilities(dpp, COPY_CHOWN_CAPS, [&]() -> int {
	return (::fchown(tmp_fd, id.cred.uid, id.cred.gid) < 0) ? -errno : 0;
      });
    }
    if (ret == 0) {
      ldpp_dout_fmt(dpp, 10, "nsfs: clone_fd: the filesystem denied the "
                             "identity the destination {} and the gateway "
                             "made it as theirs, which the access model "
                             "permits", dst_name);
    }
  }
  if (ret < 0) {
    if (tmp_fd >= 0) {
      ::close(tmp_fd);
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_fd: O_TMPFILE failed: {}",
                          cpp_strerror(-ret));
    return ret;
  }
  auto close_tmp = make_scope_guard([tmp_fd] { ::close(tmp_fd); });

  ret = nsfs::with_identity(dpp, id, [&]() -> int {
    int r = apply_create_mode(dpp, tmp_fd, file_create_mode(), null_yield);
    if (r == 0) {
      r = copy_range(dpp, src_fd, 0, tmp_fd, 0, stx.stx_size, hints);
    }
    return r;
  }, y);
  if (ret < 0) {
    ldpp_dout_fmt(dpp, 0, "ERROR: clone_fd: copy -> {} failed: {}", dst_name,
                          cpp_strerror(-ret));
    return ret;
  }

  /* The publish is decided in advance, as NSFSObject::link_temp_file()
   * decides it:  its first linkat spends the O_TMPFILE's one link, so it
   * cannot be retried after a denial.  Under a model that permits it
   * the gateway publishes, with CAP_FOWNER for fs.protected_hardlinks
   * on `id`'s inode and CAP_DAC_OVERRIDE for a directory that
   * is not the gateway's;  the inode stays `id`'s. */
  static constexpr uint64_t PUBLISH_AS_GATEWAY_CAPS =
    nsfs::cap_bit(CAP_FOWNER) | nsfs::cap_bit(CAP_DAC_OVERRIDE);
  if (src_as_gateway && id.active()) {
    return nsfs::with_capabilities(dpp, PUBLISH_AS_GATEWAY_CAPS,
				   [&]() -> int {
      return link_temp_file(tmp_fd, dst_dir_fd, dst_name, dpp, null_yield);
    });
  }
  return link_temp_file(tmp_fd, dst_dir_fd, dst_name, dpp, null_yield, id);
}

int POSIXStrategy::clone_file(const DoutPrefixProvider* dpp,
                              int src_dir_fd, const std::string& src_name,
                              int dst_dir_fd, const std::string& dst_name,
                              optional_yield y, const CopyHints& hints,
                              bool excl, const nsfs::FSIdentity& id,
                              bool src_as_gateway)
{
  return clone_file_by_copy(dpp, src_dir_fd, src_name,
                            dst_dir_fd, dst_name, y, hints, excl, id,
                            src_as_gateway);
}

int POSIXStrategy::clone_fd(const DoutPrefixProvider* dpp,
                            int src_fd,
                            int dst_dir_fd, const std::string& dst_name,
                            optional_yield y, const CopyHints& hints,
                            const nsfs::FSIdentity& id,
                            bool src_as_gateway)
{
  return clone_fd_by_copy(dpp, src_fd, dst_dir_fd, dst_name, y, hints, id,
                          src_as_gateway);
}

/* --- GPFSStrategy ----------------------------------------------------- */

GPFSStrategy::~GPFSStrategy()
{
  if (lwe_session != GPFS_LWE_NO_SESSION && fn_lwe_destroy_session) {
    fn_lwe_destroy_session(lwe_session);
  }
  if (dmapi_handle) {
    dlclose(dmapi_handle);
  }
  if (dl_handle) {
    dlclose(dl_handle);
  }
}

bool on_gpfs(int fd)
{
  struct statfs sfs;
  return (::fstatfs(fd, &sfs) == 0) && (sfs.f_type == GPFS_SUPER_MAGIC);
}

unsigned GPFSStrategy::put_max_open_files() const
{
  return g_conf().get_val<uint64_t>("rgw_nsfs_gpfs_put_max_open_files");
}

std::unique_ptr<GPFSStrategy> GPFSStrategy::try_create(
  const DoutPrefixProvider* dpp, const std::string& dl_path,
  const std::string& base_path,
  bool clone_enabled, bool lwe_enabled, bool batch_xattrs)
{
  /*
   * Verify the data root is actually a GPFS filesystem.  The GPFS
   * shared library may be installed (e.g. for client tools) even
   * when the data directory lives on XFS or ext4.
   *
   * TODO: when multi-account lands with per-account filesets on
   * potentially different filesystems, this check will need to be
   * per-fileset rather than a single check at init time.
   */
  struct statfs sfs;
  if (::statfs(base_path.c_str(), &sfs) == 0) {
    if (sfs.f_type != GPFS_SUPER_MAGIC) {
      ldpp_dout_fmt(dpp, 1, "gpfs: base_path {} is not a GPFS filesystem "
                            "(f_type=0x{:x}), falling back to POSIX strategy",
                            base_path, sfs.f_type);
      return nullptr;
    }
  } else {
    ldpp_dout_fmt(dpp, 0, "gpfs: statfs({}) failed: {}", base_path,
                          cpp_strerror(errno));
    return nullptr;
  }

  void* dl = dlopen(dl_path.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (!dl) {
    ldpp_dout_fmt(dpp, 5, "gpfs: dlopen {} failed: {}", dl_path, dlerror());
    return nullptr;
  }

  auto la = reinterpret_cast<decltype(&gpfs_linkat)>(
    dlsym(dl, "gpfs_linkat"));
  auto lai = reinterpret_cast<decltype(&gpfs_linkatif)>(
    dlsym(dl, "gpfs_linkatif"));
  auto ua = reinterpret_cast<decltype(&gpfs_unlinkat)>(
    dlsym(dl, "gpfs_unlinkat"));
  auto cs = reinterpret_cast<decltype(&gpfs_clone_snap)>(
    dlsym(dl, "gpfs_clone_snap"));
  auto cc = reinterpret_cast<decltype(&gpfs_clone_copy)>(
    dlsym(dl, "gpfs_clone_copy"));
  auto cu = reinterpret_cast<decltype(&gpfs_clone_unsnap)>(
    dlsym(dl, "gpfs_clone_unsnap"));

  auto fc = reinterpret_cast<GPFSStrategy::gpfs_fcntl_t>(
    dlsym(dl, "gpfs_fcntl"));

  if (!la || !lai || !ua) {
    ldpp_dout_fmt(dpp, 0, "gpfs: dlsym failed — missing symbols in {}",
                          dl_path);
    dlclose(dl);
    return nullptr;
  }

  if (!cs || !cc || !cu) {
    ldpp_dout_fmt(dpp, 5, "gpfs: clone symbols not available, clone_file will "
                          "fall back to copy");
  }

  /* LWE cluster-wide locking.
   *
   * GPFS Lightweight Events (LWE) provide cluster-wide exclusive
   * access rights coordinated by the GPFS token manager.  Unlike
   * OFD/POSIX locks which only serialize within a single kernel,
   * LWE rights are enforced across all nodes mounting the same
   * GPFS filesystem — required for multi-gateway deployments.
   *
   * We dlopen libdmapi.so for dm_fd_to_handle/dm_handle_free
   * (converts an fd to the opaque DMAPI handle that LWE APIs
   * require), then dlsym the LWE session and right management
   * functions from libgpfs.so itself. */
  dm_fd_to_handle_t dm_fd = nullptr;
  dm_handle_free_t dm_free = nullptr;
  lwe_create_session_t lcs = nullptr;
  lwe_destroy_session_t lds = nullptr;
  lwe_request_right_t lrr = nullptr;
  lwe_release_right_t lrl = nullptr;
  gpfs_lwe_sessid_t session = GPFS_LWE_NO_SESSION;
  void* dmapi_dl = nullptr;
  bool lwe_ok = false;

  if (lwe_enabled) {
    dmapi_dl = dlopen("libdmapi.so", RTLD_NOW | RTLD_LOCAL);
    if (!dmapi_dl) {
      ldpp_dout_fmt(dpp, 5, "gpfs: dlopen libdmapi.so failed: {}, LWE locking "
                            "will fall back to OFD", dlerror());
    } else {
      dm_fd = reinterpret_cast<dm_fd_to_handle_t>(
        dlsym(dmapi_dl, "dm_fd_to_handle"));
      dm_free = reinterpret_cast<dm_handle_free_t>(
        dlsym(dmapi_dl, "dm_handle_free"));
    }

    lcs = reinterpret_cast<lwe_create_session_t>(
      dlsym(dl, "gpfs_lwe_create_session"));
    lds = reinterpret_cast<lwe_destroy_session_t>(
      dlsym(dl, "gpfs_lwe_destroy_session"));
    lrr = reinterpret_cast<lwe_request_right_t>(
      dlsym(dl, "gpfs_lwe_request_right"));
    lrl = reinterpret_cast<lwe_release_right_t>(
      dlsym(dl, "gpfs_lwe_release_right"));

    if (dm_fd && dm_free && lcs && lds && lrr && lrl) {
      char sess_info[] = "ceph-rgw-nsfs";
      int ret = lcs(GPFS_LWE_NO_SESSION, sess_info, &session);
      if (ret < 0) {
        ldpp_dout_fmt(dpp, 0, "gpfs: lwe_create_session failed: {}, LWE "
                              "locking will fall back to OFD",
                              cpp_strerror(errno));
        session = GPFS_LWE_NO_SESSION;
      } else {
        lwe_ok = true;
      }
    } else {
      ldpp_dout_fmt(dpp, 5, "gpfs: LWE/DMAPI symbols not available, version "
                            "locking will fall back to OFD");
    }
  }

  bool batch_ok = batch_xattrs && fc;
  if (batch_xattrs && !fc) {
    ldpp_dout_fmt(dpp, 5, "gpfs: gpfs_fcntl symbol not available, batch xattr "
                          "ops will fall back to POSIX");
  }

  std::string features;
  if (clone_enabled) features += " clone";
  if (lwe_ok) features += " lwe";
  if (batch_ok) features += " batch-xattrs";
  ldpp_dout_fmt(dpp, 1, "gpfs: loaded {}{}", dl_path,
                        (features.empty()
                         ? ""
                         : " (" + features.substr(1) + ")"));

  return std::unique_ptr<GPFSStrategy>(
    new GPFSStrategy(dl, dmapi_dl, la, lai, ua, cs, cc, cu, fc,
                     clone_enabled, batch_ok,
                     dm_fd, dm_free, lcs, lds, lrr, lrl, session, lwe_ok));
}

int GPFSStrategy::link_temp_file(int temp_fd, int dir_fd,
                                 const std::string& name,
                                 const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 const nsfs::FSIdentity& id, bool /*expect_absent*/)
{
  return nsfs::with_identity(dpp, id, [&]() -> int {
  /* gpfs_linkat with AT_EMPTY_PATH links an open fd directly into
   * the namespace, atomically replacing any existing entry */
  int ret = fn_linkat(temp_fd, "", dir_fd, name.c_str(), AT_EMPTY_PATH);
  if (ret < 0) {
    ret = errno;
    ldpp_dout_fmt(dpp, 0, "ERROR: gpfs_linkat for temp file: {}",
                          cpp_strerror(ret));
    return -ret;
  }
  return 0;
  }, y);
}

SafeResult GPFSStrategy::safe_link(const DoutPrefixProvider* dpp,
                                   int src_dir_fd,
                                   const std::string& src_name,
                                   int dst_dir_fd,
                                   const std::string& dst_name,
                                   uint64_t expected_mtime_ns,
                                   uint64_t expected_ino,
                                    optional_yield y,
                                    const nsfs::FSIdentity& id)
{
  if (id.active() && nsfs::ring_metadata_changes()) {
    /* One chain, as POSIXStrategy::safe_link().  The source check below
     * is not repeated:  the destination check reads the inode that was
     * linked, which settles what the source check would.  A source
     * gone is a mismatch, as the source check makes it. */
    struct statx stx = {};
    UringOp ops[2] = {
      ring_op(UringOp::Kind::linkat, src_dir_fd, src_name.c_str(),
	      dst_dir_fd, dst_name.c_str()),
      statx_op(dst_dir_fd, dst_name.c_str(), &stx),
    };
    if (nsfs::ring_as(dpp, id, ops, 2, y) == 0) {
      const int lr = ops[0].result;
      if ((lr == -EEXIST) || (lr == -ENOENT)) {
	ldpp_dout_fmt(dpp, 5, "gpfs safe_link: src={} dst={}: {}", src_name,
		      dst_name, cpp_strerror(-lr));
	return SafeResult::MISMATCH;
      }
      if (lr < 0) {
	ldpp_dout_fmt(dpp, 0, "ERROR: linkat failed: {} src={} dst={}",
		      cpp_strerror(-lr), src_name, dst_name);
	return ((lr == -EACCES) || (lr == -EPERM)) ? SafeResult::DENIED
						   : SafeResult::ERROR;
      }
      if ((ops[1].result >= 0) &&
	  statx_is(stx, expected_mtime_ns, expected_ino)) {
	return SafeResult::OK;
      }
      (void) op_as(dpp, id, nsfs::HopKind::link,
	ring_op(UringOp::Kind::unlinkat, dst_dir_fd, dst_name.c_str()),
	[&]() -> int {
	  return (::unlinkat(dst_dir_fd, dst_name.c_str(), 0) < 0) ? -errno : 0;
	}, y);
      return SafeResult::MISMATCH;
    }
  }

  return nsfs::with_identity_r(dpp, id, nsfs::HopKind::link, [&]() -> SafeResult {
  /* verify the source still matches expectations before linking;  a
   * stat the identity is refused is a denial, as linkat()'s is, so the
   * caller may perform it as the gateway */
  struct statx stx;
  if (nsfs::statx(src_dir_fd, src_name.c_str(), 0, STATX_INO | STATX_MTIME,
                  &stx) < 0) {
    const int err = errno;
    if ((err == EACCES) || (err == EPERM)) {
      return SafeResult::DENIED;
    }
    ldpp_dout_fmt(dpp, 5, "gpfs safe_link: source gone src={}: {}", src_name,
                          cpp_strerror(err));
    return SafeResult::MISMATCH;
  }
  if ((statx_mtime_ns(stx) != expected_mtime_ns) ||
      (stx.stx_ino != expected_ino)) {
    ldpp_dout_fmt(dpp, 5, "gpfs safe_link: source mismatch src={}", src_name);
    return SafeResult::MISMATCH;
  }

  /* linkat(2), not gpfs_linkatif():  every caller needs the link to
   * fail when the destination exists, and gpfs_linkatif() replaces it
   * instead.  Its replacement is conditional on the destination's
   * inode matching replacefd, and "if the inode passed in is zero skip
   * the check" (gpfs.h) -- zero is what this passed, so the
   * destination was replaced unconditionally, discarding a version
   * entry or a current version another writer had just put there.
   * linkat() is "fail if the destination exists" by definition, and a
   * GPFS file is an ordinary file to it. */
  int ret = ::linkat(src_dir_fd, src_name.c_str(),
                     dst_dir_fd, dst_name.c_str(), 0);
  if (ret < 0) {
    int err = errno;
    if (err == EEXIST) {
      return SafeResult::MISMATCH;
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: linkat failed: {} src={} dst={}",
                          cpp_strerror(err), src_name, dst_name);
    if ((err == EACCES) || (err == EPERM)) {
      return SafeResult::DENIED;
    }
    return SafeResult::ERROR;
  }

  /* the source was checked above, but between that check and the link
   * it could have been replaced;  a hard link shares the inode, so
   * checking the destination checks what was actually linked */
  if (stat_matches(dst_dir_fd, dst_name, expected_mtime_ns, expected_ino)) {
    return SafeResult::OK;
  }
  ::unlinkat(dst_dir_fd, dst_name.c_str(), 0);
  return SafeResult::MISMATCH;
  }, y);
}

SafeResult GPFSStrategy::safe_unlink(const DoutPrefixProvider* dpp,
                                     int dir_fd, const std::string& name,
                                     int tmp_dir_fd,
                                     uint64_t expected_mtime_ns,
                                     uint64_t expected_ino,
                                      optional_yield y,
                                      const nsfs::FSIdentity& id)
{
  return nsfs::with_identity_r(dpp, id, [&]() -> SafeResult {
  /* open the target to get an fd; gpfs_unlinkat removes the entry
   * only if its inode matches this fd */
  int fd = ::openat(dir_fd, name.c_str(), O_RDONLY | O_NOFOLLOW);
  if (fd < 0) {
    int err = errno;
    if (err == ENOENT) {
      return SafeResult::OK;
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: gpfs safe_unlink: openat {} failed: {}", name,
                          cpp_strerror(err));
    if ((err == EACCES) || (err == EPERM)) {
      return SafeResult::DENIED;
    }
    return SafeResult::ERROR;
  }

  /* verify inode+mtime before attempting the unlink */
  struct statx stx;
  int ret = nsfs::statx(fd, "", AT_EMPTY_PATH, STATX_INO | STATX_MTIME, &stx);
  if (ret < 0 ||
      statx_mtime_ns(stx) != expected_mtime_ns ||
      stx.stx_ino != expected_ino) {
    ::close(fd);
    return SafeResult::MISMATCH;
  }

  ret = fn_unlinkat(dir_fd, name.c_str(), fd);
  int err = errno;
  ::close(fd);

  if (ret < 0) {
    ldpp_dout_fmt(dpp, 0, "ERROR: gpfs_unlinkat failed: {} name={}",
                          cpp_strerror(err), name);
    if (err == EEXIST) {
      return SafeResult::MISMATCH;
    }
    if ((err == EACCES) || (err == EPERM)) {
      return SafeResult::DENIED;
    }
    return SafeResult::ERROR;
  }
  return SafeResult::OK;
  }, y);
}

static std::string fd_path(int dir_fd, const std::string& name)
{
  char resolved[PATH_MAX];
  const std::string proc = fmt::format("/proc/self/fd/{}", dir_fd);
  ssize_t len = ::readlink(proc.c_str(), resolved, sizeof(resolved) - 1);
  if (len < 0) {
    return {};
  }
  resolved[len] = '\0';
  return fmt::format("{}/{}", resolved, name);
}

/* hidden name for clone parent files — dot-prefix keeps them
 * out of bucket listings */
static std::string clone_parent_name(const std::string& name)
{
  return fmt::format("{}{}", CLONE_PARENT_PREFIX, name);
}

int GPFSStrategy::clone_file(const DoutPrefixProvider* dpp,
                             int src_dir_fd, const std::string& src_name,
                             int dst_dir_fd, const std::string& dst_name,
                             optional_yield y, const CopyHints& hints,
                             bool excl, const nsfs::FSIdentity& id,
                             bool src_as_gateway)
{
  if (!has_clone()) {
    ldpp_dout_fmt(dpp, 10, "gpfs clone_file: clone symbols not available, "
                           "falling back to copy");
    return clone_file_by_copy(dpp, src_dir_fd, src_name,
                              dst_dir_fd, dst_name, y, hints, excl, id,
                              src_as_gateway);
  }
  /* The clone path makes its parent and child as the gateway.  As an
   * identity, copy instead, so the clone is its own and the read of
   * the source is checked against it. */
  if (id.active()) {
    return clone_file_by_copy(dpp, src_dir_fd, src_name,
                              dst_dir_fd, dst_name, y, hints, excl, id,
                              src_as_gateway);
  }

  /* gpfs_clone_copy() has no exclusive-create mode, so the best we
   * can do here is check first.  This narrows the race, it does not
   * close it:  two forks of the same shadow can both pass this check,
   * and both then believe they won, so neither joins.
   *
   * What bounds it is the caller, not the filesystem.  Both callers
   * passing excl are the shadow fork -- NSFSObject::get_fsio_handle()
   * and NSFSFSIOObject::reclone() -- and both are reached only from
   * rgw_file.cc, so no S3 request takes this path.  It also needs
   * has_clone(), and an active identity falls back to the copy
   * above. */
  if (excl &&
      (::faccessat(dst_dir_fd, dst_name.c_str(), F_OK, AT_EACCESS) == 0)) {
    return -EEXIST;
  }

  std::string src_path = fd_path(src_dir_fd, src_name);
  std::string dst_path = fd_path(dst_dir_fd, dst_name);
  if (src_path.empty() || dst_path.empty()) {
    ldpp_dout_fmt(dpp, 0, "ERROR: gpfs clone_file: could not resolve paths");
    return -EINVAL;
  }

  /* Experimental GPFS clone path (see fs_strategy.h for caveats).
   *
   * snap the source into a hidden immutable clone parent in the
   * destination directory, then clone_copy to produce a mutable
   * child.  The clone child gets its own inode with independent
   * xattrs, sharing only data blocks with the parent.
   *
   * The snap parent must persist as long as the child exists.
   * cleanup_clone() handles removal when the child is deleted or
   * overwritten.  Without a GPFS auto-gc extension for orphaned
   * clone parents, cleanup depends on callers invoking
   * cleanup_clone() on every path that destroys the child. */
  std::string snap_name = clone_parent_name(dst_name);
  std::string snap_path = fd_path(dst_dir_fd, snap_name);
  if (snap_path.empty()) {
    ldpp_dout_fmt(dpp, 0, "ERROR: gpfs clone_file: could not resolve snap "
                          "path");
    return -EINVAL;
  }

  /* clean up any stale parent from a previous clone of the same name */
  cleanup_clone(dpp, dst_dir_fd, dst_name);

  int ret = fn_clone_snap(src_path.c_str(), snap_path.c_str());
  if (ret < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 5, "gpfs clone_file: clone_snap {} failed: {}, falling "
                          "back to copy", src_name, cpp_strerror(err));
    return clone_file_by_copy(dpp, src_dir_fd, src_name,
                              dst_dir_fd, dst_name, y, hints, excl);
  }

  ret = fn_clone_copy(snap_path.c_str(), dst_path.c_str());
  if (ret < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 5, "gpfs clone_file: clone_copy {} → {} failed: {}, "
                          "falling back to copy", src_name, dst_name,
                          cpp_strerror(err));
    cleanup_clone(dpp, dst_dir_fd, dst_name);
    return clone_file_by_copy(dpp, src_dir_fd, src_name,
                              dst_dir_fd, dst_name, y, hints, excl);
  }

  ldpp_dout_fmt(dpp, 10, "gpfs clone_file: cloned {} → {}", src_name, dst_name);
  return 0;
}

int GPFSStrategy::clone_fd(const DoutPrefixProvider* dpp,
                           int src_fd,
                           int dst_dir_fd, const std::string& dst_name,
                           optional_yield y, const CopyHints& hints,
                           const nsfs::FSIdentity& id,
                           bool src_as_gateway)
{
  return clone_fd_by_copy(dpp, src_fd, dst_dir_fd, dst_name, y, hints, id,
                          src_as_gateway);
}

void GPFSStrategy::cleanup_clone(const DoutPrefixProvider* dpp,
                                 int dir_fd, const std::string& name)
{
  if (!fn_clone_unsnap) {
    return;
  }

  std::string snap_name = clone_parent_name(name);
  int fd = ::openat(dir_fd, snap_name.c_str(), O_RDONLY | O_NOFOLLOW);
  if (fd < 0) {
    return;
  }

  int ret = fn_clone_unsnap(fd);
  int err = errno;
  ::close(fd);

  if (ret < 0) {
    /* unsnap fails if the parent still has children — this is
     * expected if the child hasn't been unlinked yet, or if
     * multiple clones share the same parent.  Log at debug
     * level; a future sweep can retry. */
    ldpp_dout_fmt(dpp, 10, "gpfs cleanup_clone: unsnap {} failed: {} (may "
                           "still have children)", snap_name,
                           cpp_strerror(err));
    return;
  }

  ret = ::unlinkat(dir_fd, snap_name.c_str(), 0);
  if (ret < 0) {
    ldpp_dout_fmt(dpp, 5, "gpfs cleanup_clone: unlink {} failed: {}", snap_name,
                          cpp_strerror(errno));
  } else {
    ldpp_dout_fmt(dpp, 10, "gpfs cleanup_clone: removed {}", snap_name);
  }
}

/* --- GPFS batch xattr operations ----------------------------------------
 *
 * gpfs_fcntl accepts a buffer starting with gpfsFcntlHeader_t followed
 * by one or more typed structs.  For xattrs, each gpfsGetSetXAttr_t
 * carries one name+value pair.  We pack as many as fit into a single
 * GPFS_MAX_FCNTL_LENGTH (64KB) buffer, reducing N syscalls to 1.
 *
 * Buffer layout for GET_XATTR:
 *   [header][getset1 + name\0 + padding][getset2 + name\0 + padding]...
 *
 * For SET_XATTR:
 *   [header][getset1 + name\0 + padding + value + padding]...
 *
 * Name and value are each rounded up to 8-byte alignment.
 *
 * gpfs_fcntl carries a value of at most GPFS_FCNTL_XATTR_MAX_VALUELEN
 * (16 KiB) and a name of at most GPFS_FCNTL_XATTR_MAX_NAMELEN, in one
 * GPFS_MAX_FCNTL_LENGTH argument.  An entry outside those limits, an entry
 * gpfs_fcntl reports a reason code for, and every entry of a call that
 * fails go through the POSIX calls instead, one by one, so each gets the
 * filesystem's own answer:  GPFS refuses a value over 16 KiB with EINVAL,
 * and the kernel one over 64 KiB with E2BIG, on any filesystem. */

static size_t align8(size_t n) { return (n + 7) & ~7; }

/* whether one gpfs_fcntl argument can carry this attribute */
static bool fits_gpfs_fcntl(const std::string& name, size_t value_len)
{
  const size_t namelen = name.size() + 1;
  return (namelen <= GPFS_FCNTL_XATTR_MAX_NAMELEN) &&
         (value_len <= GPFS_FCNTL_XATTR_MAX_VALUELEN) &&
         (sizeof(gpfsFcntlHeader_t) + sizeof(gpfsGetSetXAttr_t) +
          align8(namelen) + align8(value_len) <= GPFS_MAX_FCNTL_LENGTH);
}

/* one attribute through fgetxattr(2):  0 with its value, or -errno */
static int posix_get_xattr(int fd, const std::string& name, std::string& out)
{
  for (int tries = 0; tries < 2; ++tries) {
    ssize_t len = nsfs::fgetxattr(fd, name.c_str(), nullptr, 0);
    if (len < 0) {
      return -errno;
    }
    out.resize(len);
    len = nsfs::fgetxattr(fd, name.c_str(), out.data(), out.size());
    if (len >= 0) {
      out.resize(len);
      return 0;
    }
    if (errno != ERANGE) {
      return -errno;
    }
    /* it grew between the sizing and the read:  size it again */
  }
  return -ERANGE;
}

int GPFSStrategy::get_xattrs(const DoutPrefixProvider* dpp, int fd,
                             xattr_map_t& attrs,
                             optional_yield y,
                             const nsfs::FSIdentity& id)
{
  /* The whole batch under one identity.
   *
   * gpfs_fcntl is a vendor ioctl, so no io_uring opcode will ever
   * carry it -- the mechanism that would is f_op->uring_cmd on
   * GPFS files, which is IBM's to implement.  Until then every
   * attribute operation here costs a thread hop, which is why it
   * is taken once around the whole batch rather than per
   * attribute. */
  return nsfs::with_identity(dpp, id, [&]() -> int {
  if (!has_batch_xattrs()) {
    return POSIXStrategy().get_xattrs(dpp, fd, attrs, null_yield);
  }

  /* first, list xattr names via gpfs_fcntl LIST_XATTR */
  struct {
    gpfsFcntlHeader_t hdr;
    gpfsListXAttr_t list;
    char buf[GPFS_MAX_FCNTL_LENGTH - sizeof(gpfsFcntlHeader_t)
             - sizeof(gpfsListXAttr_t)];
  } list_arg;
  memset(&list_arg, 0, sizeof(list_arg));
  list_arg.hdr.totalLength = sizeof(list_arg);
  list_arg.hdr.fcntlVersion = GPFS_FCNTL_CURRENT_VERSION;
  list_arg.list.structLen = sizeof(list_arg.list) + sizeof(list_arg.buf);
  list_arg.list.structType = GPFS_FCNTL_LIST_XATTR;
  list_arg.list.bufferLen = sizeof(list_arg.buf);

  int ret = fn_fcntl(fd, &list_arg);
  if ((ret < 0) || (list_arg.list.errReasonCode != GPFS_FCNTL_ERR_NONE)) {
    int err = (ret < 0) ? errno : 0;
    ldpp_dout_fmt(dpp, 5, "gpfs get_xattrs: LIST_XATTR failed: {} (reason "
                          "{}), falling back to POSIX", cpp_strerror(err),
                          list_arg.list.errReasonCode);
    return POSIXStrategy().get_xattrs(dpp, fd, attrs, null_yield);
  }

  /* parse the length-prefixed name list */
  std::vector<std::string> names;
  char* p = list_arg.list.buffer;
  int remaining = list_arg.list.bufferLen;
  while (remaining > 0 && *p != '\0') {
    uint8_t namelen = static_cast<uint8_t>(*p);
    p++; remaining--;
    if (namelen > remaining) break;
    names.emplace_back(p, namelen);
    p += namelen; remaining -= namelen;
  }

  if (names.empty()) {
    return 0;
  }

  /*
   * Batch GET_XATTR with multi-round overflow.
   *
   * We start with a modest per-value buffer (4KB).  If a value is
   * larger (ERR_BUFFER_TOO_SMALL), we retry that name alone with
   * the full XATTR_MAX_VALUELEN.  When entries don't fit in the
   * 64KB gpfs_fcntl buffer, we flush the current batch and start
   * a new round with the remaining names.
   */
  static constexpr size_t DEFAULT_VAL_SPACE = 4096;

  char get_buf[GPFS_MAX_FCNTL_LENGTH];
  struct xattr_slot {
    size_t struct_off;
    size_t name_idx;
  };

  size_t ni = 0;
  while (ni < names.size()) {
    auto* hdr = reinterpret_cast<gpfsFcntlHeader_t*>(get_buf);
    memset(hdr, 0, sizeof(*hdr));
    hdr->fcntlVersion = GPFS_FCNTL_CURRENT_VERSION;

    size_t off = sizeof(gpfsFcntlHeader_t);
    std::vector<xattr_slot> slots;

    while (ni < names.size()) {
      size_t namelen = names[ni].size() + 1;
      size_t padded_name = align8(namelen);
      size_t val_space = align8(DEFAULT_VAL_SPACE);
      size_t entry_size = sizeof(gpfsGetSetXAttr_t) + padded_name + val_space;

      if (off + entry_size > sizeof(get_buf)) {
        break;
      }

      auto* ea = reinterpret_cast<gpfsGetSetXAttr_t*>(get_buf + off);
      memset(ea, 0, entry_size);
      ea->structLen = entry_size;
      ea->structType = GPFS_FCNTL_GET_XATTR;
      ea->nameLen = namelen;
      ea->bufferLen = padded_name + val_space;
      ea->flags = GPFS_FCNTL_XATTRFLAG_NONE;
      memcpy(ea->buffer, names[ni].c_str(), namelen);

      slots.push_back({off, ni});
      off += entry_size;
      ni++;
    }

    if (slots.empty()) {
      break;
    }

    hdr->totalLength = off;
    ret = fn_fcntl(fd, get_buf);
    if (ret < 0) {
      int err = errno;
      ldpp_dout_fmt(dpp, 5, "gpfs get_xattrs: batch GET_XATTR failed: {}, "
                            "falling back to POSIX", cpp_strerror(err));
      return POSIXStrategy().get_xattrs(dpp, fd, attrs, null_yield);
    }

    for (auto& slot : slots) {
      auto* ea = reinterpret_cast<gpfsGetSetXAttr_t*>(get_buf + slot.struct_off);
      auto& name = names[slot.name_idx];
      /* GPFS can report a value longer than the space it was given, with
       * no reason code, having copied only what fit (measured on GPFS
       * 2026-12-17:  a 4097-byte value read back with its last byte from
       * past the entry).  Such a length is taken as too small, never read. */
      int code = ea->errReasonCode;
      if ((code == GPFS_FCNTL_ERR_NONE) &&
          ((ea->bufferLen < 0) ||
           (static_cast<size_t>(ea->bufferLen) > align8(DEFAULT_VAL_SPACE)))) {
        code = GPFS_FCNTL_ERR_BUFFER_TOO_SMALL;
      }
      if (code == GPFS_FCNTL_ERR_NONE) {
        if (ea->bufferLen > 0) {
          size_t padded_name = align8(ea->nameLen);
          char* valp = ea->buffer + padded_name;
          attrs.try_emplace(name, std::string(valp, ea->bufferLen));
        }
        continue;
      }
      if (code == GPFS_FCNTL_ERR_NO_ATTR) {
        continue;		/* removed since the listing */
      }
      if (code == GPFS_FCNTL_ERR_BUFFER_TOO_SMALL) {
        /* retry this name alone with full buffer */
        char retry_buf[GPFS_MAX_FCNTL_LENGTH];
        auto* rh = reinterpret_cast<gpfsFcntlHeader_t*>(retry_buf);
        memset(rh, 0, sizeof(*rh));
        rh->fcntlVersion = GPFS_FCNTL_CURRENT_VERSION;

        auto& rname = names[slot.name_idx];
        size_t rnamelen = rname.size() + 1;
        size_t rpadded_name = align8(rnamelen);
        size_t rval_space = align8(GPFS_FCNTL_XATTR_MAX_VALUELEN);
        size_t rentry_size = sizeof(gpfsGetSetXAttr_t) + rpadded_name + rval_space;

        auto* rea = reinterpret_cast<gpfsGetSetXAttr_t*>(retry_buf + sizeof(gpfsFcntlHeader_t));
        memset(rea, 0, rentry_size);
        rea->structLen = rentry_size;
        rea->structType = GPFS_FCNTL_GET_XATTR;
        rea->nameLen = rnamelen;
        rea->bufferLen = rpadded_name + rval_space;
        rea->flags = GPFS_FCNTL_XATTRFLAG_NONE;
        memcpy(rea->buffer, rname.c_str(), rnamelen);

        rh->totalLength = sizeof(gpfsFcntlHeader_t) + rentry_size;
        int rret = fn_fcntl(fd, retry_buf);
        if (rret == 0 && rea->errReasonCode == GPFS_FCNTL_ERR_NONE &&
            rea->bufferLen >= 0 &&
            static_cast<size_t>(rea->bufferLen) <= rval_space) {
          if (rea->bufferLen > 0) {
            char* valp = rea->buffer + rpadded_name;
            attrs.try_emplace(rname, std::string(valp, rea->bufferLen));
          }
          continue;
        }
        if (rret == 0 && rea->errReasonCode == GPFS_FCNTL_ERR_NO_ATTR) {
          continue;
        }
      }
      /* gpfs_fcntl did not read it (a value over its 16 KiB, or another
       * reason):  fgetxattr(2) reads it, or says why it cannot, as
       * POSIXStrategy::get_xattrs() would.  A name of GPFS's own that
       * fgetxattr(2) cannot address (EOPNOTSUPP) is one flistxattr(2) would
       * not have listed, so it is skipped as well. */
      std::string value;
      const int r = posix_get_xattr(fd, name, value);
      if (r == 0) {
        attrs.try_emplace(name, std::move(value));
      } else if ((r != -ENODATA) && (r != -EACCES) && (r != -ERANGE) &&
                 (r != -EOPNOTSUPP)) {
        ldpp_dout_fmt(dpp, 0, "ERROR: fgetxattr {} failed: {}", name,
                              cpp_strerror(-r));
        return r;
      }
    }
  }

  ldpp_dout_fmt(dpp, 20, "gpfs get_xattrs: batch read {} xattrs", attrs.size());
  return 0;
  }, y);
}

int GPFSStrategy::set_xattrs(const DoutPrefixProvider* dpp, int fd,
                             const xattr_map_t& attrs,
                             optional_yield y,
                             const nsfs::FSIdentity& id)
{
  /* see get_xattrs on why the whole batch */
  return nsfs::with_identity(dpp, id, [&]() -> int {
  if (!has_batch_xattrs() || attrs.empty()) {
    return POSIXStrategy().set_xattrs(dpp, fd, attrs, null_yield);
  }

  char buf[GPFS_MAX_FCNTL_LENGTH];
  auto* hdr = reinterpret_cast<gpfsFcntlHeader_t*>(buf);
  size_t off = 0;
  /* the entries in `buf`, by their offset, and those for fsetxattr(2) */
  std::vector<std::pair<size_t, xattr_map_t::const_iterator>> packed;
  std::vector<xattr_map_t::const_iterator> direct;
  packed.reserve(attrs.size());

  auto reset = [&]() {
    memset(hdr, 0, sizeof(*hdr));
    hdr->fcntlVersion = GPFS_FCNTL_CURRENT_VERSION;
    off = sizeof(gpfsFcntlHeader_t);
    packed.clear();
  };
  auto flush = [&]() {
    if (packed.empty()) {
      return;
    }
    hdr->totalLength = off;
    if (fn_fcntl(fd, buf) < 0) {
      int err = errno;
      ldpp_dout_fmt(dpp, 5, "gpfs set_xattrs: batch SET_XATTR failed: {}, "
                            "writing its {} xattrs through POSIX",
                            cpp_strerror(err), packed.size());
      for (auto& [o, it] : packed) {
        direct.push_back(it);
      }
    } else {
      for (auto& [o, it] : packed) {
        auto* ea = reinterpret_cast<const gpfsGetSetXAttr_t*>(buf + o);
        if (ea->errReasonCode != GPFS_FCNTL_ERR_NONE) {
          ldpp_dout_fmt(dpp, 5, "gpfs set_xattrs: SET_XATTR {} reason {}, "
                                "writing it through POSIX", it->first,
                                ea->errReasonCode);
          direct.push_back(it);
        }
      }
    }
    reset();
  };

  reset();
  for (auto it = attrs.begin(); it != attrs.end(); ++it) {
    const auto& [name, value] = *it;
    if (!fits_gpfs_fcntl(name, value.size())) {
      direct.push_back(it);
      continue;
    }
    size_t namelen = name.size() + 1;
    size_t padded_name = align8(namelen);
    size_t padded_value = align8(value.size());
    size_t entry_size = sizeof(gpfsGetSetXAttr_t) + padded_name + padded_value;

    if (off + entry_size > sizeof(buf)) {
      flush();		/* it fits an empty argument (fits_gpfs_fcntl()) */
    }

    auto* ea = reinterpret_cast<gpfsGetSetXAttr_t*>(buf + off);
    memset(ea, 0, entry_size);
    ea->structLen = entry_size;
    ea->structType = GPFS_FCNTL_SET_XATTR;
    ea->nameLen = namelen;
    ea->bufferLen = value.size();
    ea->flags = GPFS_FCNTL_XATTRFLAG_NONE;
    memcpy(ea->buffer, name.c_str(), namelen);
    memcpy(ea->buffer + padded_name, value.data(), value.size());

    packed.emplace_back(off, it);
    off += entry_size;
  }
  flush();

  /* Each through POSIX alone:  every entry is written that can be, and
   * the first error is returned, as set_xattrs_as() does on the ring. */
  int first = 0;
  for (auto it : direct) {
    xattr_map_t one;
    one.emplace(it->first, it->second);
    const int r = POSIXStrategy().set_xattrs(dpp, fd, one, null_yield);
    if ((r < 0) && (first == 0)) {
      first = r;
    }
  }

  ldpp_dout_fmt(dpp, 20, "gpfs set_xattrs: wrote {} xattrs, {} through POSIX",
                         attrs.size(), direct.size());
  return first;
  }, y);
}

int GPFSStrategy::remove_xattrs(const DoutPrefixProvider* dpp, int fd,
                                const std::vector<std::string>& names,
                                optional_yield y,
                                const nsfs::FSIdentity& id)
{
  /* see get_xattrs on why the whole batch */
  return nsfs::with_identity(dpp, id, [&]() -> int {
  if (!has_batch_xattrs() || names.empty()) {
    return POSIXStrategy().remove_xattrs(dpp, fd, names, null_yield);
  }

  char buf[GPFS_MAX_FCNTL_LENGTH];
  auto* hdr = reinterpret_cast<gpfsFcntlHeader_t*>(buf);
  size_t off = 0;
  /* as in set_xattrs */
  std::vector<std::pair<size_t, const std::string*>> packed;
  std::vector<const std::string*> direct;

  auto reset = [&]() {
    memset(hdr, 0, sizeof(*hdr));
    hdr->fcntlVersion = GPFS_FCNTL_CURRENT_VERSION;
    off = sizeof(gpfsFcntlHeader_t);
    packed.clear();
  };
  auto flush = [&]() {
    if (packed.empty()) {
      return;
    }
    hdr->totalLength = off;
    if (fn_fcntl(fd, buf) < 0) {
      int err = errno;
      ldpp_dout_fmt(dpp, 5, "gpfs remove_xattrs: batch delete failed: {}, "
                            "removing its {} xattrs through POSIX",
                            cpp_strerror(err), packed.size());
      for (auto& [o, n] : packed) {
        direct.push_back(n);
      }
    } else {
      for (auto& [o, n] : packed) {
        auto* ea = reinterpret_cast<const gpfsGetSetXAttr_t*>(buf + o);
        /* one that is not there is removed, as fremovexattr's ENODATA is */
        if ((ea->errReasonCode != GPFS_FCNTL_ERR_NONE) &&
            (ea->errReasonCode != GPFS_FCNTL_ERR_NO_ATTR)) {
          direct.push_back(n);
        }
      }
    }
    reset();
  };

  reset();
  for (auto& name : names) {
    size_t namelen = name.size() + 1;
    if (!fits_gpfs_fcntl(name, 0)) {
      direct.push_back(&name);
      continue;
    }
    size_t padded_name = align8(namelen);
    size_t entry_size = sizeof(gpfsGetSetXAttr_t) + padded_name;

    if (off + entry_size > sizeof(buf)) {
      flush();		/* and go on with the rest */
    }

    auto* ea = reinterpret_cast<gpfsGetSetXAttr_t*>(buf + off);
    memset(ea, 0, entry_size);
    ea->structLen = entry_size;
    ea->structType = GPFS_FCNTL_SET_XATTR;
    ea->nameLen = namelen;
    ea->bufferLen = -1;
    ea->flags = GPFS_FCNTL_XATTRFLAG_NONE;
    memcpy(ea->buffer, name.c_str(), namelen);

    packed.emplace_back(off, &name);
    off += entry_size;
  }
  flush();

  /* each alone, as in set_xattrs */
  int first = 0;
  for (auto* n : direct) {
    const int r = POSIXStrategy().remove_xattrs(dpp, fd, {*n}, null_yield);
    if ((r < 0) && (first == 0)) {
      first = r;
    }
  }

  ldpp_dout_fmt(dpp, 20, "gpfs remove_xattrs: removed {} xattrs, {} through "
                         "POSIX", names.size(), direct.size());
  return first;
  }, y);
}

/* LWE lock handle — holds a cluster-wide exclusive right via the
 * GPFS token manager.  The right is released when the handle is
 * destroyed, then the DMAPI handle is freed. */
class LWELockHandle : public VersionLockHandle {
  int(*fn_release)(gpfs_lwe_sessid_t, void*, size_t, gpfs_lwe_token_t);
  void(*fn_handle_free)(void*, size_t);
  gpfs_lwe_sessid_t session;
  void* hanp;
  size_t hlen;
  gpfs_lwe_token_t token;
  int fd;
public:
  LWELockHandle(decltype(fn_release) rel,
                decltype(fn_handle_free) hfree,
                gpfs_lwe_sessid_t sid,
                void* h, size_t hl, gpfs_lwe_token_t tok, int fd)
    : fn_release(rel), fn_handle_free(hfree),
      session(sid), hanp(h), hlen(hl), token(tok), fd(fd) {}

  ~LWELockHandle() override {
    fn_release(session, hanp, hlen, token);
    fn_handle_free(hanp, hlen);
    ::close(fd);
  }
};

std::unique_ptr<VersionLockHandle> GPFSStrategy::version_lock(
  const DoutPrefixProvider* dpp, int lock_fd)
{
  if (!has_lwe()) {
    ldpp_dout_fmt(dpp, 10, "gpfs version_lock: LWE not available, falling "
                           "back to OFD");
    return std::make_unique<OFDLockHandle>(dpp, lock_fd);
  }

  void* hanp = nullptr;
  size_t hlen = 0;
  int ret = fn_dm_fd_to_handle(lock_fd, &hanp, &hlen);
  if (ret < 0) {
    ldpp_dout_fmt(dpp, 5, "gpfs version_lock: dm_fd_to_handle failed: {}, "
                          "falling back to OFD", cpp_strerror(errno));
    return std::make_unique<OFDLockHandle>(dpp, lock_fd);
  }

  gpfs_lwe_token_t token;
  ret = fn_lwe_request_right(lwe_session, hanp, hlen,
                             GPFS_LWE_RIGHT_EXCL,
                             GPFS_LWE_FLAG_WAIT, &token);
  if (ret < 0) {
    int err = errno;
    ldpp_dout_fmt(dpp, 5, "gpfs version_lock: lwe_request_right failed: {}, "
                          "falling back to OFD", cpp_strerror(err));
    fn_dm_handle_free(hanp, hlen);
    return std::make_unique<OFDLockHandle>(dpp, lock_fd);
  }

  ldpp_dout_fmt(dpp, 20, "gpfs version_lock: acquired LWE exclusive right");

  /* LWE handle takes ownership of hanp and lock_fd */
  return std::make_unique<LWELockHandle>(
    fn_lwe_release_right, fn_dm_handle_free,
    lwe_session, hanp, hlen, token, lock_fd);
}

namespace {
std::atomic<mode_t> g_file_mode{0660};
std::atomic<mode_t> g_dir_mode{0770};
/* what the process umask takes;  measured at init, or on first use
 * by a driver that was not initialized through initialize() */
constexpr mode_t UNMEASURED = 01000;
std::atomic<mode_t> g_process_umask{UNMEASURED};

/* Read without changing it:  umask(2) can only be read by setting it,
 * and setting it, even briefly, races every thread creating a file. */
mode_t read_process_umask()
{
  FILE* f = ::fopen("/proc/self/status", "r");
  if (!f) {
    return 0777;
  }
  auto close_f = make_scope_guard([f] { ::fclose(f); });
  char line[256];
  while (::fgets(line, sizeof(line), f)) {
    unsigned int m;
    if (::sscanf(line, "Umask: %o", &m) == 1) {
      return m & 0777;
    }
  }
  return 0777;
}

mode_t process_umask()
{
  mode_t m = g_process_umask;
  if (m == UNMEASURED) {
    m = read_process_umask();
    g_process_umask = m;
  }
  return m;
}
} // namespace

void init_create_modes(const DoutPrefixProvider* dpp, CephContext* cct)
{
  const std::string s = cct->_conf.get_val<std::string>("rgw_nsfs_umask");
  char* end = nullptr;
  errno = 0;
  unsigned long u = ::strtoul(s.c_str(), &end, 8);
  if (errno || (end == s.c_str()) || (*end != '\0') || (u & ~0777ul)) {
    ldpp_dout_fmt(dpp, 0, "ERROR: rgw_nsfs_umask \"{}\" is not an octal mode; "
                          " using 0007", s);
    u = 0007;
  }
  g_file_mode = 0666 & ~mode_t(u);
  g_dir_mode = 0777 & ~mode_t(u);
  g_process_umask = read_process_umask();
  ldpp_dout_fmt(dpp, 1, "nsfs: creating files {:o} and directories {:o} "
                        "(rgw_nsfs_umask {:o}, process umask {:o})",
                        g_file_mode.load(), g_dir_mode.load(), u,
                        g_process_umask.load());
}

mode_t file_create_mode()
{
  return g_file_mode;
}

mode_t dir_create_mode()
{
  return g_dir_mode;
}

/* Only a file that carries exactly what the umask made of `mode` is
 * changed.  That is how a file just created looks;  a file an open
 * with O_CREAT found already there -- a shared part file, a sideloaded
 * object being overwritten -- has its own mode and is left alone, and
 * under impersonation its owner may not be `id`. */
int apply_create_mode(const DoutPrefixProvider* dpp, int fd, mode_t mode,
		      optional_yield y,
		      const FSIdentity& id)
{
  const mode_t masked = mode & ~process_umask();
  if (masked == mode) {
    return 0;
  }
  struct stat st;
  if ((::fstat(fd, &st) < 0) || ((st.st_mode & 07777) != masked)) {
    return 0;
  }
  return with_identity(dpp, id, [fd, mode]() -> int {
    return (::fchmod(fd, mode) < 0) ? -errno : 0;
  }, y);
}

int apply_create_mode_at(const DoutPrefixProvider* dpp, int dirfd,
			 const char* name, mode_t mode)
{
  const mode_t masked = mode & ~process_umask();
  if (masked == mode) {
    return 0;
  }
  struct stat st;
  if ((nsfs::fstatat(dirfd, name, &st, AT_SYMLINK_NOFOLLOW) < 0) ||
      ((st.st_mode & 07777) != masked)) {
    return 0;
  }
  return (::fchmodat(dirfd, name, mode, 0) < 0) ? -errno : 0;
}

} } } // namespace rgw::sal::nsfs
