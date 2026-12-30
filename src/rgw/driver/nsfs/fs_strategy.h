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

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <functional>
#include <vector>

#include <sys/types.h>

#include <boost/container/flat_map.hpp>

#include "gpfs/gpfs.h"

#include "impersonate.h"
#include "versions_index.h"

class DoutPrefixProvider;

namespace rgw { namespace sal { namespace nsfs {

using xattr_map_t = boost::container::flat_map<std::string, std::string>;

/* Names the strategy layer creates on disk which are not objects.  They
 * are declared here rather than inline at their use sites so that the
 * listing paths can suppress them without duplicating the knowledge --
 * a name added here and nowhere else would otherwise start appearing in
 * NFS readdir and S3 LIST. */
inline constexpr std::string_view TMP_LINK_PREFIX = ".tmp_link_";
inline constexpr std::string_view UNLINK_TMP_PREFIX = ".unlink_tmp_";
inline constexpr std::string_view CLONE_PARENT_PREFIX = ".clone_parent.";
/* A delete marker before it is named, inside .versions/ only.  Not
 * among the reserved names, so not refused as a key:  .versions/ is
 * reserved, and split_version_entry() cannot read a temp_name() as a
 * version entry, so no listing shows one. */
inline constexpr std::string_view DM_TMP_PREFIX = ".dm_tmp_";

/* A name for a temporary entry:  `<prefix><pid>@<host>_<nonce>_<seq>`.
 * Unique across every gateway sharing the tree and across restarts,
 * which a pid is not:  two nodes run the same pid at once, and a
 * restart reuses one.  The nonce, 64 random bits drawn per process (and
 * again in a forked child), is what makes it unique;  pid and host say
 * which gateway left an entry behind;  seq separates names within the
 * process.
 *
 * Every '_' after the prefix is this function's:  the host is joined to
 * the pid by '@' and has any character outside [A-Za-z0-9.-] replaced,
 * so no part after a '_' begins with the host.  Each such part begins
 * with a hex digit, and neither "null" nor "mtime-" does, which is what
 * keeps a version-entry parse, which looks for one of them after a '_',
 * from reading a temp name. */
std::string temp_name(std::string_view prefix);

/* One attribute of a read_xattrs_as():  its name;  whether its value was
 * read;  and, if it was, the value or the errno its read failed with
 * (ERANGE only after the sized retry). */
struct XattrValue {
  std::string name;
  bool read = false;
  int err = 0;
  std::string value;
};

/* An identity's attribute read on the ring (N-D3;  DECISIONS
 * 2026-11-10).  The gateway lists `fd`'s names, which needs no
 * permission;  `want` picks the names whose values are read, and each is
 * read under `id`'s personality, a ring's chain room to a submission
 * (posix_uring_chain_room()).  Every
 * listed name is in `out`, in the listing's order.
 *
 *   0       `out` filled
 *   -ENXIO  nothing read and `out` untouched:  no identity, or the ring
 *           cannot run it as `id`.  The caller reads on the pool.
 *   -errno  the listing failed
 */
int read_xattrs_as(const DoutPrefixProvider* dpp, int fd,
		   const FSIdentity& id, optional_yield y,
		   const std::function<bool(const std::string&)>& want,
		   std::vector<XattrValue>& out);

/* `attrs` written to `fd` with fsetxattr(2):  as `id` on the ring, up to
 * a ring's chain room to a submission, or on the pool when the ring cannot
 * take them;  as the gateway when `id` is inactive.  Every entry is
 * written that can be, and the first error is returned (DECISIONS
 * 2026-11-10).  POSIXStrategy::set_xattrs(), and the raw attribute
 * writes of the SAL. */
int set_xattrs_as(const DoutPrefixProvider* dpp, int fd,
		  const xattr_map_t& attrs, optional_yield y,
		  const FSIdentity& id);

/* Bounds on the I/O size FSStrategy::copy_range() uses when it has to fall
 * back to a buffered copy.  See preferred_io_size(). */
inline constexpr size_t MIN_COPY_IO_SIZE = 1u << 20;
inline constexpr size_t MAX_COPY_IO_SIZE = 4u << 20;

/* Can this filesystem make a copy free?  The one property a strategy
 * cannot determine about itself.  Returns false on
 * any error, so an unwritable or odd directory reads as "does not share",
 * which is the conservative result -- it only costs a fallback that would
 * have worked.
 *
 * Asks FICLONE rather than measuring a copy.  copy_file_range returns a
 * positive count whether it shared or copied, and a reflinked file's
 * st_blocks still covers its own extents, so neither says anything;
 * only free space or FICLONE do.  See the comment on the definition. */
bool probe_shares_extents(const DoutPrefixProvider* dpp,
                          const std::string& dir);

/* The names a layout creates which are not objects.
 *
 * Handed over as data rather than returned one name at a time, because
 * the listing paths ask per directory entry:  a virtual call there would
 * sit in the readdir loop, where this is a few string_view compares the
 * compiler can inline.  The caller fetches this once and matches against
 * it, so the format still owns what its scaffolding is called.
 *
 * Being able to enumerate them is worth something on its own -- anything
 * that has to recognise another gateway's names needs the list, not a
 * predicate bound to one implementation. */
struct ReservedNames {
  /* matched exactly */
  std::vector<std::string> exact;
  /* any name with this prefix */
  std::vector<std::string> prefixes;
  /* prefixes naming an upload in flight.  Separated because they are
   * scaffolding to a listing and *content* to S3, which reports
   * incomplete uploads and must not call such a bucket empty. */
  std::vector<std::string> staging_prefixes;
  /* names which are scaffolding to a listing but mean the object exists
   * -- the sentinel inside a directory which is itself an object.  Same
   * split as staging_prefixes, matched exactly. */
  std::vector<std::string> content_exact;
};

enum class SafeResult {
  OK = 0,
  MISMATCH = 1,
  ERROR = 2,
  /* The filesystem denied this identity:  EACCES or EPERM, as
   * distinct from an I/O failure.
   *
   * Separate because the two mean opposite things to a client.  A
   * denial is the intersection rule working -- S3 allowed the
   * request and POSIX did not -- and it is a 403;  an I/O failure is
   * a 500.  With one ERROR for both, a cross-identity overwrite
   * reached the client as `-ERR_INTERNAL_ERROR`, which reads as a
   * gateway bug rather than as a permission the tree does not
   * grant. */
  DENIED = 3,
};

/* RAII handle returned by FSStrategy::version_lock().
 * Destructor releases the lock. */
class VersionLockHandle {
public:
  virtual ~VersionLockHandle() = default;
  VersionLockHandle(const VersionLockHandle&) = delete;
  VersionLockHandle& operator=(const VersionLockHandle&) = delete;
protected:
  VersionLockHandle() = default;
};

/* What one copy is asked to do by the hints set for the user it runs
 * for:  the `inject-buffered-copy` driver hint, which the driver keeps
 * by user and resolves into this, so the strategy never sees who the
 * user is.  `buffered_bytes` is where the buffered fallback counts
 * what it moves, and null counts nowhere. */
struct CopyHints {
  bool force_buffered = false;
  std::atomic<uint64_t>* buffered_bytes = nullptr;
};

/* whether the file open on `fd` is on GPFS */
bool on_gpfs(int fd);

class FSStrategy {
public:
  virtual ~FSStrategy() = default;

  /* what the large .versions/ of this filesystem hold */
  VersionsIndex versions_index;

  /* atomically publish a temp file (O_TMPFILE fd) to a directory entry,
   * replacing any existing entry with that name */
  /* `id` is the identity the operation runs as.  Publishing a
   * temp file hardlinks it, and with fs.protected_hardlinks set a
   * caller may only link a file it owns or can read and write --
   * so a file created under an identity must be published under
   * the same one, whatever the directory permits. */
  virtual int link_temp_file(int temp_fd, int dir_fd,
                             const std::string& name,
                             const DoutPrefixProvider* dpp,
                             optional_yield y,
                             const nsfs::FSIdentity& id = {}, bool expect_absent = false) = 0;

  /* publish only if the name is free, returning -EEXIST if it is not.
   *
   * This is the primitive S3's If-None-Match: * needs.  The ordinary
   * publish above replaces, so deciding from an earlier stat and then
   * calling it leaves a window in which two writers both see the name
   * free and both succeed -- measured, and it happens readily.  Clients
   * build commit protocols on put-if-absent, so two winners is a
   * correctness failure in their data, not only a conformance one.
   *
   * linkat(2) is the primitive:  it cannot replace, which is exactly why
   * the ordinary path links to a temp name and renames, and exactly why
   * this one does not.  Shared by both strategies -- GPFS needs
   * gpfs_linkat only for the atomic *replace* the ordinary path wants. */
  virtual int link_temp_file_excl(int temp_fd, int dir_fd,
                                  const std::string& name,
                                  const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  const nsfs::FSIdentity& id = {});

  /* CAS link: link src to dst, verify inode+mtime match expected;
   * undo on mismatch */
  virtual SafeResult safe_link(const DoutPrefixProvider* dpp,
                               int src_dir_fd, const std::string& src_name,
                               int dst_dir_fd, const std::string& dst_name,
                               uint64_t expected_mtime_ns,
                               uint64_t expected_ino,
                               optional_yield y,
                               const nsfs::FSIdentity& id = {}) = 0;

  /* CAS unlink: remove entry only if it matches expected inode+mtime */
  virtual SafeResult safe_unlink(const DoutPrefixProvider* dpp,
                                 int dir_fd, const std::string& name,
                                 int tmp_dir_fd,
                                 uint64_t expected_mtime_ns,
                                 uint64_t expected_ino,
                                 optional_yield y,
                                 const nsfs::FSIdentity& id = {}) = 0;

  /* copy a byte range between two files, by the cheapest means the
   * filesystem offers:  copy_file_range(2), which shares extents where
   * that is supported (XFS with reflink), and a buffered loop where it is
   * not.  GPFS returns EOPNOTSUPP for copy_file_range at every
   * granularity, so there the fallback is the only path -- see
   * probes/results-cowprobe-2026-09-22.txt.
   *
   * Offsets are explicit;  neither file's position is read or disturbed.
   * Implemented once here rather than once per strategy, because the only
   * thing a strategy varies is preferred_io_size(). */
  virtual int copy_range(const DoutPrefixProvider* dpp,
                         int src_fd, off_t src_off,
                         int dst_fd, off_t dst_off,
                         off_t len, const CopyHints& hints);

  /* I/O size for copy_range()'s buffered fallback:  the file's
   * st_blksize, clamped to [MIN_COPY_IO_SIZE, MAX_COPY_IO_SIZE].
   *
   * The clamp is the measurement, not caution.  GPFS reports st_blksize
   * 4 MiB, its block size and the right value;  XFS and tmpfs report
   * 4096, and honouring that would be sixteen times worse than the 64 KiB
   * this replaced.  Above 4 MiB the cost rises again everywhere.  See
   * probes/results-copyprobe-2026-09-23.txt. */
  virtual size_t preferred_io_size(int fd) const;

  /* How many copy sources the gateway read because the access model
   * permits it, the filesystem having denied `id`.  Read,
   * not drained:  a test compares it across an operation, since the
   * gateway is shared.  Reported by the `access-model` driver hint. */
  uint64_t cross_account_source_reads() const {
    return cross_account_sources.load(std::memory_order_relaxed);
  }

  /* Does the namespace's filesystem share extents, i.e. does
   * copy_file_range(2) actually clone rather than copy?  Established once
   * at driver startup by probe_shares_extents() and recorded here, because
   * it is not a property of the strategy:  POSIXStrategy serves XFS with
   * reflink (yes) alongside ext4 and tmpfs (no), and GPFS returns no today
   * (probes/results-cowprobe-2026-09-22.txt) but is not promised to forever.
   * Measuring costs one small file at mount and needs no strategy to make a
   * claim it cannot check.
   *
   * Reported, not acted on:  copy_range() still tries copy_file_range and
   * falls back, so a strategy constructed outside the driver -- the xattr
   * fallbacks build POSIXStrategy() temporaries -- is not misled by the
   * default. */
  bool shares_extents() const { return fs_shares_extents; }
  void set_shares_extents(bool on) { fs_shares_extents = on; }

protected:
  /* clone by copying, which is what every strategy falls back to when its
   * cheap path is unavailable.  Here rather than on POSIXStrategy because
   * GPFSStrategy used to reach it by constructing a POSIXStrategy()
   * temporary, and a temporary is a different object:  it does not carry
   * the injected fallback flag, and the bytes it copies are accounted to
   * something that is destroyed on the next line.  Called on `this`, the
   * fallback belongs to the strategy the driver actually holds. */
  int clone_file_by_copy(const DoutPrefixProvider* dpp,
                         int src_dir_fd, const std::string& src_name,
                         int dst_dir_fd, const std::string& dst_name,
                         optional_yield y, const CopyHints& hints,
                         bool excl, const nsfs::FSIdentity& id = {},
                         bool src_as_gateway = false);

  int clone_fd_by_copy(const DoutPrefixProvider* dpp, int src_fd,
                       int dst_dir_fd, const std::string& dst_name,
                       optional_yield y, const CopyHints& hints,
                       const nsfs::FSIdentity& id = {},
                       bool src_as_gateway = false);

  int copy_buffered(const DoutPrefixProvider* dpp, size_t bufsz,
                    int src_fd, off_t src_off,
                    int dst_fd, off_t dst_off, off_t len,
                    const CopyHints& hints);

  bool fs_shares_extents{false};
  std::atomic<uint64_t> cross_account_sources{0};

public:

  /* clone a file's data — GPFS can use clone_snap+clone_copy (CoW,
   * experimental) or fall back to copy_file_range / read+write.
   *
   * The GPFS clone path (clone_snap + clone_copy) keeps data at rest
   * and produces a mutable destination with independent xattrs.
   * However, clone parents are immutable and must be explicitly
   * cleaned up via cleanup_clone() when the child is removed or
   * overwritten.  A GPFS extension for automatic clone-parent
   * garbage collection would eliminate this lifecycle burden; until
   * then, the clone path is experimental. */
  /* excl: fail with -EEXIST rather than overwrite an existing
   * destination.  shadow forks pass it so that two instances racing to
   * fork the same object cannot clobber each other;  the loser joins
   * the winner's shadow instead.
   *
   * id:  who reads the source and owns the clone.  A copy is a read of
   * the source and a write of the destination, so both are
   * `id`'s:  the source's permissions are checked against it,
   * and the destination is created as it. */
  virtual int clone_file(const DoutPrefixProvider* dpp,
                         int src_dir_fd, const std::string& src_name,
                         int dst_dir_fd, const std::string& dst_name,
                         optional_yield y, const CopyHints& hints,
                         bool excl = false,
                         const nsfs::FSIdentity& id = {},
                         bool src_as_gateway = false) = 0;

  /* clone from an open source fd — used when the source pathname is
   * no longer valid (e.g. versioned self-copy after demote).  `id` as
   * for clone_file();  the source is reopened as it, through the
   * descriptor, so its permissions are checked. */
  virtual int clone_fd(const DoutPrefixProvider* dpp,
                       int src_fd,
                       int dst_dir_fd, const std::string& dst_name,
                       optional_yield y, const CopyHints& hints,
                       const nsfs::FSIdentity& id = {},
                       bool src_as_gateway = false) = 0;

  /* remove the hidden clone parent associated with name, if any.
   * Call when an object created by clone_file is deleted or
   * overwritten.  No-op when no clone parent exists or when the
   * strategy does not use GPFS clones. */
  virtual void cleanup_clone(const DoutPrefixProvider* dpp,
                             int dir_fd, const std::string& name) = 0;

  /* acquire an exclusive lock for versioned object operations.
   * lock_fd is an open fd on the .versions/.lock file.
   *
   * POSIX: OFD write lock (per-fd).  On GPFS it excludes other
   *   nodes too.
   * GPFS/LWE: cluster-wide exclusive right via the GPFS token
   *   manager, falling back to OFD on failure.
   *
   * Returns an RAII handle — the lock is released when the
   * handle is destroyed. */
  virtual std::unique_ptr<VersionLockHandle> version_lock(
    const DoutPrefixProvider* dpp, int lock_fd) = 0;

  /* batch xattr operations.
   *
   * POSIX: loops over flistxattr/fgetxattr/fsetxattr/fremovexattr.
   * GPFS: packs multiple gpfsGetSetXAttr_t structs into a single
   *   gpfs_fcntl call, reducing N+1 syscalls to 1.
   *
   * names in xattr_map_t are the full on-disk names (e.g.
   * "user.rgw.etag"); the caller handles any prefix mapping. */
  /* `id` is the identity the operation is performed as.  A
   * strategy does not decide how that is arranged -- it wraps its
   * body in nsfs::with_identity() and says what it wants done.
   * Default-constructed means the gateway's own credentials, which
   * is every caller that has not been told otherwise. */
  virtual int get_xattrs(const DoutPrefixProvider* dpp, int fd,
                         xattr_map_t& attrs,
                         optional_yield y,
                         const nsfs::FSIdentity& id = {}) = 0;

  virtual int set_xattrs(const DoutPrefixProvider* dpp, int fd,
                         const xattr_map_t& attrs,
                         optional_yield y,
                         const nsfs::FSIdentity& id = {}) = 0;

  virtual int remove_xattrs(const DoutPrefixProvider* dpp, int fd,
                            const std::vector<std::string>& names,
                            optional_yield y,
                            const nsfs::FSIdentity& id = {}) = 0;

  virtual const char* name() const = 0;

  /* Whether an identity's metadata changes -- links, renames, unlinks,
   * attribute writes -- take the ring (N-D3), rather than the helper
   * pool.  Reads take it regardless. */
  virtual bool ring_metadata_changes() const { return true; }

  /* Can this strategy move a name cheaply, i.e. is renameat() the right
   * way to relocate an object?  Default no, so a strategy opts in rather
   * than inherits the behaviour.  GPFS deliberately does not:  rgw-nfs on
   * Spectrum Scale is not a productization target and this is provisional
   * code, so it should not reach those deployments.  See
   * RENAME_DESIGN.md. */
  virtual bool can_rename() const { return false; }
  /* how many PUTs may have a new file open at a time;  0 is no limit
   * (put_gate.h) */
  virtual unsigned put_max_open_files() const { return 0; }
};

class POSIXStrategy : public FSStrategy {
public:
  int link_temp_file(int temp_fd, int dir_fd,
                     const std::string& name,
                     const DoutPrefixProvider* dpp,
                     optional_yield y,
                     const nsfs::FSIdentity& id = {}, bool expect_absent = false) override;

  SafeResult safe_link(const DoutPrefixProvider* dpp,
                       int src_dir_fd, const std::string& src_name,
                       int dst_dir_fd, const std::string& dst_name,
                       uint64_t expected_mtime_ns,
                       uint64_t expected_ino,
                       optional_yield y,
                       const nsfs::FSIdentity& id = {}) override;

  SafeResult safe_unlink(const DoutPrefixProvider* dpp,
                         int dir_fd, const std::string& name,
                         int tmp_dir_fd,
                         uint64_t expected_mtime_ns,
                         uint64_t expected_ino,
                         optional_yield y,
                         const nsfs::FSIdentity& id = {}) override;

  int clone_file(const DoutPrefixProvider* dpp,
                 int src_dir_fd, const std::string& src_name,
                 int dst_dir_fd, const std::string& dst_name,
                 optional_yield y, const CopyHints& hints,
                 bool excl = false,
                 const nsfs::FSIdentity& id = {},
                 bool src_as_gateway = false) override;

  int clone_fd(const DoutPrefixProvider* dpp,
               int src_fd,
               int dst_dir_fd, const std::string& dst_name,
               optional_yield y, const CopyHints& hints,
               const nsfs::FSIdentity& id = {},
               bool src_as_gateway = false) override;

  void cleanup_clone(const DoutPrefixProvider* dpp,
                     int dir_fd, const std::string& name) override {}

  std::unique_ptr<VersionLockHandle> version_lock(
    const DoutPrefixProvider* dpp, int lock_fd) override;

  int get_xattrs(const DoutPrefixProvider* dpp, int fd,
                 xattr_map_t& attrs,
                 optional_yield y,
                 const nsfs::FSIdentity& id = {}) override;
  int set_xattrs(const DoutPrefixProvider* dpp, int fd,
                 const xattr_map_t& attrs,
                 optional_yield y,
                 const nsfs::FSIdentity& id = {}) override;
  int remove_xattrs(const DoutPrefixProvider* dpp, int fd,
                    const std::vector<std::string>& names,
                    optional_yield y,
                    const nsfs::FSIdentity& id = {}) override;

  const char* name() const override { return "posix"; }
  bool can_rename() const override { return true; }
};

class GPFSStrategy : public FSStrategy {
  void* dl_handle;
  void* dmapi_handle;
  decltype(&gpfs_linkat) fn_linkat;
  decltype(&gpfs_linkatif) fn_linkatif;
  decltype(&gpfs_unlinkat) fn_unlinkat;
  decltype(&gpfs_clone_snap) fn_clone_snap;
  decltype(&gpfs_clone_copy) fn_clone_copy;
  decltype(&gpfs_clone_unsnap) fn_clone_unsnap;
  using gpfs_fcntl_t = int(*)(gpfs_file_t, void*);
  gpfs_fcntl_t fn_fcntl;
  bool clone_enabled;
  bool batch_xattrs_enabled;

  /* LWE cluster-wide locking via GPFS token manager.
   * dm_fd_to_handle/dm_handle_free come from libdmapi.so;
   * gpfs_lwe_* come from libgpfs.so. */
  using dm_fd_to_handle_t = int(*)(int, void**, size_t*);
  using dm_handle_free_t = void(*)(void*, size_t);
  using lwe_create_session_t = int(*)(gpfs_lwe_sessid_t, char*,
                                      gpfs_lwe_sessid_t*);
  using lwe_destroy_session_t = int(*)(gpfs_lwe_sessid_t);
  using lwe_request_right_t = int(*)(gpfs_lwe_sessid_t, void*, size_t,
                                     unsigned int, unsigned int,
                                     gpfs_lwe_token_t*);
  using lwe_release_right_t = int(*)(gpfs_lwe_sessid_t, void*, size_t,
                                     gpfs_lwe_token_t);

  dm_fd_to_handle_t fn_dm_fd_to_handle;
  dm_handle_free_t fn_dm_handle_free;
  lwe_create_session_t fn_lwe_create_session;
  lwe_destroy_session_t fn_lwe_destroy_session;
  lwe_request_right_t fn_lwe_request_right;
  lwe_release_right_t fn_lwe_release_right;

  gpfs_lwe_sessid_t lwe_session;
  bool lwe_enabled;

  GPFSStrategy(void* dl, void* dmapi_dl,
               decltype(&gpfs_linkat) la,
               decltype(&gpfs_linkatif) lai,
               decltype(&gpfs_unlinkat) ua,
               decltype(&gpfs_clone_snap) cs,
               decltype(&gpfs_clone_copy) cc,
               decltype(&gpfs_clone_unsnap) cu,
               gpfs_fcntl_t fc,
               bool clone_en, bool batch_en,
               dm_fd_to_handle_t dm_fd, dm_handle_free_t dm_free,
               lwe_create_session_t lcs, lwe_destroy_session_t lds,
               lwe_request_right_t lrr, lwe_release_right_t lrl,
               gpfs_lwe_sessid_t session, bool lwe_en)
    : dl_handle(dl), dmapi_handle(dmapi_dl),
      fn_linkat(la), fn_linkatif(lai), fn_unlinkat(ua),
      fn_clone_snap(cs), fn_clone_copy(cc), fn_clone_unsnap(cu),
      fn_fcntl(fc), clone_enabled(clone_en),
      batch_xattrs_enabled(batch_en),
      fn_dm_fd_to_handle(dm_fd), fn_dm_handle_free(dm_free),
      fn_lwe_create_session(lcs), fn_lwe_destroy_session(lds),
      fn_lwe_request_right(lrr), fn_lwe_release_right(lrl),
      lwe_session(session), lwe_enabled(lwe_en) {}

public:
  ~GPFSStrategy() override;

  static std::unique_ptr<GPFSStrategy> try_create(
    const DoutPrefixProvider* dpp, const std::string& dl_path,
    const std::string& base_path,
    bool clone_enabled, bool lwe_enabled, bool batch_xattrs);

  int link_temp_file(int temp_fd, int dir_fd,
                     const std::string& name,
                     const DoutPrefixProvider* dpp,
                     optional_yield y,
                     const nsfs::FSIdentity& id = {}, bool expect_absent = false) override;

  SafeResult safe_link(const DoutPrefixProvider* dpp,
                       int src_dir_fd, const std::string& src_name,
                       int dst_dir_fd, const std::string& dst_name,
                       uint64_t expected_mtime_ns,
                       uint64_t expected_ino,
                       optional_yield y,
                       const nsfs::FSIdentity& id = {}) override;

  SafeResult safe_unlink(const DoutPrefixProvider* dpp,
                         int dir_fd, const std::string& name,
                         int tmp_dir_fd,
                         uint64_t expected_mtime_ns,
                         uint64_t expected_ino,
                         optional_yield y,
                         const nsfs::FSIdentity& id = {}) override;

  int clone_file(const DoutPrefixProvider* dpp,
                 int src_dir_fd, const std::string& src_name,
                 int dst_dir_fd, const std::string& dst_name,
                 optional_yield y, const CopyHints& hints,
                 bool excl = false,
                 const nsfs::FSIdentity& id = {},
                 bool src_as_gateway = false) override;

  int clone_fd(const DoutPrefixProvider* dpp,
               int src_fd,
               int dst_dir_fd, const std::string& dst_name,
               optional_yield y, const CopyHints& hints,
               const nsfs::FSIdentity& id = {},
               bool src_as_gateway = false) override;

  void cleanup_clone(const DoutPrefixProvider* dpp,
                     int dir_fd, const std::string& name) override;

  std::unique_ptr<VersionLockHandle> version_lock(
    const DoutPrefixProvider* dpp, int lock_fd) override;

  int get_xattrs(const DoutPrefixProvider* dpp, int fd,
                 xattr_map_t& attrs,
                 optional_yield y,
                 const nsfs::FSIdentity& id = {}) override;
  int set_xattrs(const DoutPrefixProvider* dpp, int fd,
                 const xattr_map_t& attrs,
                 optional_yield y,
                 const nsfs::FSIdentity& id = {}) override;
  int remove_xattrs(const DoutPrefixProvider* dpp, int fd,
                    const std::vector<std::string>& names,
                    optional_yield y,
                    const nsfs::FSIdentity& id = {}) override;

  const char* name() const override { return "gpfs"; }
  /* rgw_nsfs_gpfs_put_max_open_files */
  unsigned put_max_open_files() const override;
  /* No:  concurrent metadata changes on GPFS collapse past about eight
   * -- a broadcast wake-up in its kernel around the recovery log -- and
   * the pool's eight helpers keep them under it, where the ring, like a
   * direct call, lets every request's change in at once.  Measured on
   * rhel97-gpfs, 2026-11-10 (probes/xattrbench.c;  work plan, N-D3). */
  bool ring_metadata_changes() const override { return false; }

  bool has_clone() const {
    return clone_enabled && fn_clone_snap && fn_clone_copy && fn_clone_unsnap;
  }

  bool has_lwe() const {
    return lwe_enabled && fn_dm_fd_to_handle && fn_dm_handle_free &&
           fn_lwe_request_right && fn_lwe_release_right;
  }

  bool has_batch_xattrs() const {
    return batch_xattrs_enabled && fn_fcntl;
  }
};

/* The modes nsfs creates files and directories with (DECISIONS.md
 * 2026-10-11):  NooBaa's, 0666 and 0777 masked by `rgw_nsfs_umask`,
 * NooBaa's `NSFS_UMASK`, which defaults to 0o007 -- so 0660 and 0770.
 *
 * The process umask is left alone, because it reaches every file
 * radosgw creates.  It still masks what an open or a mkdir asks for,
 * so where it takes bits nsfs asked for, apply_create_mode() puts
 * them back on the new file;  a deployment whose umask takes none of
 * them pays nothing.  Every file nsfs creates in a bucket takes these
 * modes;  only the filesystem probe at startup, created and removed
 * outside any bucket, does not. */
void init_create_modes(const DoutPrefixProvider* dpp, CephContext* cct);
mode_t file_create_mode();
mode_t dir_create_mode();

/* Give a file just created the mode it asked for, where the process
 * umask took some of it.  As `id`, because a file created under a
 * personality is that identity's and only its owner may chmod it. */
int apply_create_mode(const DoutPrefixProvider* dpp, int fd, mode_t mode,
		      optional_yield y,
		      const FSIdentity& id = {});
/* The same, for a directory created by name. */
int apply_create_mode_at(const DoutPrefixProvider* dpp, int dirfd,
			 const char* name, mode_t mode);

} } } // namespace rgw::sal::nsfs
