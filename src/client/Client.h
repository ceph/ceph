// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef CEPH_CLIENT_H
#define CEPH_CLIENT_H

#include <dirent.h>

#include "common/admin_socket.h"
#include "common/CommandTable.h"
#include "common/Finisher.h"
#include "common/Readahead.h"
#include "common/Timer.h"
#include "common/ceph_mutex.h"
#include "common/cmdparse.h"
#include "common/compiler_extensions.h"
#include "include/common_fwd.h"
#include "include/cephfs/ceph_ll_client.h"
#include "common/filepath.h"
#include "include/interval_set.h"
#include "include/lru.h"
#include "include/types.h"
#include "include/cephfs/metrics/Types.h"
#include "mds/mdstypes.h"
#include "mds/MDSAuthCaps.h"
#include "include/cephfs/types.h"
#include "msg/Dispatcher.h"
#include "msg/MessageRef.h"
#include "msg/Messenger.h"
#include "osdc/ObjectCacher.h"

#include "RWRef.h"
#include "DentryRef.h"
#include "Inode.h"
#include "InodeRef.h"
#include "MetaSession.h"
#include "UserPerm.h"

#if defined(__linux__)
#include "FSCrypt.h"
#endif

#include <fstream>
#include <atomic>
#include <locale>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#ifdef __linux__
#include <sched.h>
#endif
#include <shared_mutex>

#include "include/current_cpu.h"

using std::set;
using std::map;
using std::fstream;

namespace boost::asio { class io_context; }

class FSMap;
class FSMapUser;
class MonClient;


struct DirStat;
struct LeaseStat;
struct InodeStat;

class Filer;
class Objecter;
class WritebackHandler;

class MDSMap;
class Message;
class MQuarantineDisable;
class destructive_lock_ref_t;

enum {
  l_c_first = 20000,
  l_c_reply,
  l_c_lat,
  l_c_wrlat,
  l_c_read,
  l_c_fsync,
  l_c_md_avg,
  l_c_md_sqsum,
  l_c_md_ops,
  l_c_rd_avg,
  l_c_rd_sqsum,
  l_c_rd_ops,
  l_c_wr_avg,
  l_c_wr_sqsum,
  l_c_wr_ops,
  l_c_rd_sz_avg,
  l_c_rd_sz_sqsum,
  l_c_wr_sz_avg,
  l_c_wr_sz_sqsum,
  l_c_aio_ops,
  l_c_aio_completions,
  l_c_aio_in_flight,
  l_c_aio_in_flight_peak,
  l_c_sync_in_flight,
  l_c_sync_in_flight_peak,
  l_c_osdc_hit,
  l_c_osdc_miss,
  l_c_osdc_dirty,
  l_c_mds_req,
  l_c_mds_req_lookup,
  l_c_mds_req_getattr,
  l_c_mds_req_lookuphash,
  l_c_mds_req_lookupparent,
  l_c_mds_req_lookupino,
  l_c_mds_req_lookupname,
  l_c_mds_req_getvxattr,
  l_c_mds_req_dummy,
  l_c_mds_req_setxattr,
  l_c_mds_req_rmxattr,
  l_c_mds_req_setlayout,
  l_c_mds_req_setattr,
  l_c_mds_req_setfilelock,
  l_c_mds_req_getfilelock,
  l_c_mds_req_setdirlayout,
  l_c_mds_req_mknod,
  l_c_mds_req_link,
  l_c_mds_req_unlink,
  l_c_mds_req_rename,
  l_c_mds_req_mkdir,
  l_c_mds_req_rmdir,
  l_c_mds_req_symlink,
  l_c_mds_req_create,
  l_c_mds_req_open,
  l_c_mds_req_readdir,
  l_c_mds_req_lookupsnap,
  l_c_mds_req_mksnap,
  l_c_mds_req_rmsnap,
  l_c_mds_req_lssnap,
  l_c_mds_req_renamesnap,
  l_c_mds_req_readdir_snapdiff,
  l_c_mds_req_file_blockdiff,
  l_c_mds_req_fragmentdir,
  l_c_mds_req_exportdir,
  l_c_mds_req_flush,
  l_c_mds_req_enqueue_scrub,
  l_c_mds_req_repair_fragstats,
  l_c_mds_req_repair_inodestats,
  l_c_mds_req_rdlock_fragsstats,
  l_c_mds_req_quiesce_path,
  l_c_mds_req_quiesce_inode,
  l_c_mds_req_lock_path,
  l_c_mds_req_uninline_data,
  l_c_caps,
  l_c_caps_dirty,
  l_c_caps_grant,
  l_c_caps_revoke,
  l_c_caps_release,
  l_c_fscrypt_wr_amp,
  l_c_fscrypt_rd_amp,
  l_c_fscrypt_enc_lat,
  l_c_fscrypt_dec_lat,
  l_c_fscrypt_rd_lat,
  l_c_fscrypt_wr_lat,
  l_c_last,
};


class MDSCommandOp : public CommandOp
{
  public:
  mds_gid_t     mds_gid;
  bool          one_shot = false;

  explicit MDSCommandOp(ceph_tid_t t) : CommandOp(t) {}
  explicit MDSCommandOp(ceph_tid_t t, ceph_tid_t multi_id) : CommandOp(t, multi_id) {}
};

/* error code for ceph_fuse */
#define CEPH_FUSE_NO_MDS_UP    -((1<<16)+0) /* no mds up deteced in ceph_fuse */
#define CEPH_FUSE_LAST         -((1<<16)+1) /* (unused) */

// ============================================
// types for my local metadata cache
/* basic structure:
   
 - Dentries live in an LRU loop.  they get expired based on last access.
      see include/lru.h.  items can be bumped to "mid" or "top" of list, etc.
 - Inode has ref count for each Fh, Dir, or Dentry that points to it.
 - when Inode ref goes to 0, it's expired.
 - when Dir is empty, it's removed (and it's Inode ref--)
 
*/

/* getdir result */
struct DirEntry {
  explicit DirEntry(const std::string &s) : d_name(s), stmask(0) {}
  DirEntry(const std::string &n, struct stat& s, int stm)
    : d_name(n), st(s), stmask(stm) {}

  std::string d_name;
  struct stat st;
  int stmask;
};

struct Cap;
class Dir;
class Dentry;
struct SnapRealm;
struct Fh;
struct CapSnap;

struct MetaRequest;
class ceph_lock_state_t;

// ========================================================
// client interface

struct scan_state_t {
  int fd1;
  int fd2;
  uint64_t index;
};

struct dir_result_t {
  static const int SHIFT = 28;
  static const int64_t MASK = (1 << SHIFT) - 1;
  static const int64_t HASH = 0xFFULL << (SHIFT + 24); // impossible frag bits
  static const loff_t END = 1ULL << (SHIFT + 32);

  struct dentry {
    int64_t offset;
    std::string name;
    std::string alternate_name;
    InodeRef inode;
    explicit dentry(int64_t o) : offset(o) {}
    dentry(int64_t o, std::string n, std::string an, InodeRef in) :
      offset(o), name(std::move(n)), alternate_name(std::move(an)), inode(std::move(in)) {}
    void print(std::ostream& os) const;
  };
  struct dentry_off_lt {
    bool operator()(const dentry& d, int64_t off) const {
      return dir_result_t::fpos_cmp(d.offset, off) < 0;
    }
  };


  explicit dir_result_t(InodeRef in, const UserPerm& perms, int fd);


  static uint64_t make_fpos(unsigned h, unsigned l, bool hash) {
    uint64_t v =  ((uint64_t)h<< SHIFT) | (uint64_t)l;
    if (hash)
      v |= HASH;
    else
      ceph_assert((v & HASH) != HASH);
    return v;
  }
  static unsigned fpos_high(uint64_t p) {
    unsigned v = (p & (END-1)) >> SHIFT;
    if ((p & HASH) == HASH)
      return ceph_frag_value(v);
    return v;
  }
  static unsigned fpos_low(uint64_t p) {
    return p & MASK;
  }
  static int fpos_cmp(uint64_t l, uint64_t r) {
    int c = ceph_frag_compare(fpos_high(l), fpos_high(r));
    if (c)
      return c;
    if (fpos_low(l) == fpos_low(r))
      return 0;
    return fpos_low(l) < fpos_low(r) ? -1 : 1;
  }

  unsigned offset_high() { return fpos_high(offset); }
  unsigned offset_low() { return fpos_low(offset); }

  void set_end() { offset |= END; }
  bool at_end() { return (offset & END); }

  void set_hash_order() { offset |= HASH; }
  bool hash_order() { return (offset & HASH) == HASH; }

  bool is_cached() {
    if (buffer.empty())
      return false;
    if (hash_order()) {
      return buffer_frag.contains(offset_high());
    } else {
      return buffer_frag == frag_t(offset_high());
    }
  }

  void reset() {
    last_name.clear();
    next_offset = 2;
    offset = 0;
    ordered_count = 0;
    cache_index = 0;
    buffer.clear();
    fd = -1;
  }

  InodeRef inode;
  int64_t offset;        // hash order:
			 //   (0xff << 52) | ((24 bits hash) << 28) |
			 //   (the nth entry has hash collision);
			 // frag+name order;
			 //   ((frag value) << 28) | (the nth entry in frag);

  unsigned next_offset;  // offset of next chunk (last_name's + 1)
  std::string last_name;      // last entry in previous chunk

  uint64_t release_count;
  uint64_t ordered_count;
  unsigned cache_index;
  int start_shared_gen;  // dir shared_gen at start of readdir
  UserPerm perms;

  frag_t buffer_frag;

  std::vector<dentry> buffer;
  struct dirent de;

  int fd;                // fd attached using fdopendir (-1 if none)
};

/**
 * @brief The subvolume metric tracker.
 *
 * Maps subvolume_id(which is in fact inode id) to the vector of SimpleIOMetric instances.
 * Each simple metric records the single IO operation on the client.
 * On clients metric message to the MDS, client will aggregate all simple metrics for each subvolume
 * into the AggregatedIOMetric struct and clear the current metrics list.
 * TODO: limit the cap for each subvolume? in the case client sends metrics to the MDS not so often?
 */
class SubvolumeMetricTracker {
public:
    struct SubvolumeEntry {
        AggregatedIOMetrics metrics;

        void dump(Formatter *f) const {
          f->dump_object("", metrics);
        }
    };

    SubvolumeMetricTracker(CephContext *ct, client_t id);
    void dump(Formatter *f);
    void add_inode(inodeno_t inode, inodeno_t subvol);
    void remove_inode(inodeno_t inode);
    void add_metric(inodeno_t inode, SimpleIOMetric&& metric);
    std::vector<AggregatedIOMetrics> aggregate(bool clean);
protected:
    std::vector<AggregatedIOMetrics> last_subvolume_metrics;
    std::unordered_map<inodeno_t, SubvolumeEntry> subvolume_metrics;
    std::unordered_map<inodeno_t, inodeno_t> inode_subvolume;
    // inode_subvolume.size(), for add_metric() to skip the lock when no
    // inode is tracked at all
    std::atomic<size_t> n_tracked = 0;
    CephContext *cct = nullptr;
    client_t whoami;
    std::shared_mutex metrics_lock;
};

class Client : public Dispatcher, public md_config_obs_t {
public:
  friend class C_Block_Sync; // Calls block map and protected helpers
  friend class C_Client_CacheInvalidate;  // calls ino_invalidate_cb
  friend class C_Client_DentryInvalidate;  // calls dentry_invalidate_cb
  friend class C_Client_FlushComplete; // calls put_inode()
  friend class C_Client_Remount;
  friend class C_Client_RequestInterrupt;
  friend class C_Deleg_Timeout; // Asserts on client_lock, called when a delegation is unreturned
  friend class C_Client_CacheRelease; // Asserts on client_lock
  friend class Dentry; // for client_lock assert check
  friend class SyntheticClient;
  friend void intrusive_ptr_release(Inode *in);
  template <typename T> friend struct RWRefState;
  template <typename T> friend class RWRef;

  using Dispatcher::cct;
  using clock = ceph::coarse_mono_clock;

  typedef int (*add_dirent_cb_t)(void *p, struct dirent *de, struct ceph_statx *stx, off_t off, Inode *in);

  class CommandHook : public AdminSocketHook {
  public:
    explicit CommandHook(Client *client);
    int call(std::string_view command, const cmdmap_t& cmdmap,
	     const bufferlist&,
	     Formatter *f,
	     std::ostream& errss,
	     bufferlist& out) override;
  private:
    Client *m_client;
  };

  // snapshot info returned via get_snap_info(). nothing to do
  // with SnapInfo on the MDS.
  struct SnapInfo {
    snapid_t id;
    std::map<std::string, std::string> metadata;
  };

  Client(Messenger *m, MonClient *mc, Objecter *objecter_);
  Client(const Client&) = delete;
  Client(const Client&&) = delete;
  virtual ~Client() override;

  static UserPerm pick_my_perms(CephContext *c) {
    uid_t uid = c->_conf->client_mount_uid >= 0 ? c->_conf->client_mount_uid : -1;
    gid_t gid = c->_conf->client_mount_gid >= 0 ? c->_conf->client_mount_gid : -1;
    return UserPerm(uid, gid);
  }
  UserPerm pick_my_perms() {
    uid_t uid = user_id >= 0 ? user_id : -1;
    gid_t gid = group_id >= 0 ? group_id : -1;
    return UserPerm(uid, gid);
  }

  int mount(const std::string &mount_root, const UserPerm& perms,
	    bool require_mds=false, const std::string &fs_name="");
  void unmount();
  bool is_unmounting() const {
    return mount_state.check_current_state(CLIENT_UNMOUNTING);
  }
  bool is_mounted() const {
    return mount_state.check_current_state(CLIENT_MOUNTED);
  }
  bool is_mounting() const {
    return mount_state.check_current_state(CLIENT_MOUNTING);
  }
  bool is_initialized() const {
    return initialize_state.check_current_state(CLIENT_INITIALIZED);
  }
  void abort_conn();

  int fscrypt_dummy_encryption();

  void set_uuid(const std::string& uuid);
  void set_session_timeout(unsigned timeout);
  int start_reclaim(const std::string& uuid, unsigned flags,
		    const std::string& fs_name);
  void finish_reclaim();

  fs_cluster_id_t get_fs_cid() {
    return fscid;
  }

  /* fscrypt */
#if defined(__linux__)
  int add_fscrypt_key(const char *key_data, int key_len, char* keyid, int user = 0);
  int remove_fscrypt_key(fscrypt_remove_key_arg* kid, int user = 0);
  int get_fscrypt_key_status(fscrypt_get_key_status_arg* arg);

  int set_fscrypt_policy_v2(int fd, const struct fscrypt_policy_v2& policy);
  int get_fscrypt_policy_v2(int fd, struct fscrypt_policy_v2* policy);
  int is_encrypted(int fd, UserPerm& perms, char* enctag);
#endif
  int fcopyfile(const char *sname, const char *dname, UserPerm& perms, mode_t mode);

  int mds_command(
    const std::string &mds_spec,
    const std::vector<std::string>& cmd,
    const bufferlist& inbl,
    bufferlist *poutbl, std::string *prs, Context *onfinish, bool one_shot = false);

  // these should (more or less) mirror the actual system calls.
  int statfs(const char *path, struct statvfs *stbuf, const UserPerm& perms);

  int chdir(const char *path, const UserPerm& perms);
  int _getcwd(std::string& cwd, const UserPerm& perms);
  int getcwd(std::string& cwd, const UserPerm& perms);

  // namespace ops
  int opendir(const char *name, dir_result_t **dirpp, const UserPerm& perms);
  int fdopendir(int dirfd, dir_result_t **dirpp, const UserPerm& perms);
  int closedir(dir_result_t *dirp);

  /**
   * Fill a directory listing from dirp, invoking cb for each entry
   * with the given pointer, the dirent, the struct stat, the stmask,
   * and the offset.
   *
   * Returns 0 if it reached the end of the directory.
   * If @a cb returns a negative error code, stop and return that.
   */
  int readdir_r_cb(dir_result_t *dirp, add_dirent_cb_t cb, void *p,
		   unsigned want=0, unsigned flags=AT_STATX_DONT_SYNC,
		   bool getref=false);

  struct dirent * readdir(dir_result_t *d);
  int readdir_r(dir_result_t *dirp, struct dirent *de);
  int readdirplus_r(dir_result_t *dirp, struct dirent *de, struct ceph_statx *stx, unsigned want, unsigned flags, Inode **out);

  int file_blockdiff_init_state(const char *path1, const char *path2,
				const UserPerm &perms, struct scan_state_t **state);
  int file_blockdiff(struct scan_state_t *state, const UserPerm &perms,
		     std::vector<std::pair<uint64_t,uint64_t>> *blocks);
  int file_blockdiff_finish(struct scan_state_t *state);

  int get_perf_counters(bufferlist *outbl);

  /*
   * Get the next snapshot delta entry.
   *
   */
  int readdir_snapdiff(dir_result_t* dir1, snapid_t snap2,
    unsigned diff_mask,
    struct dirent* out_de, snapid_t* out_snap);

  int getdir(const char *relpath, std::list<std::string>& names,
	     const UserPerm& perms);  // get the whole dir at once.

  /**
   * Returns the length of the buffer that got filled in, or -errno.
   * If it returns -ERANGE you just need to increase the size of the
   * buffer and try again.
   */
  int _getdents(dir_result_t *dirp, char *buf, int buflen, bool ful);  // get a bunch of dentries at once
  int getdents(dir_result_t *dirp, char *buf, int buflen) {
    return _getdents(dirp, buf, buflen, true);
  }
  int getdnames(dir_result_t *dirp, char *buf, int buflen) {
    return _getdents(dirp, buf, buflen, false);
  }

  void rewinddir(dir_result_t *dirp);
  loff_t telldir(dir_result_t *dirp);
  void seekdir(dir_result_t *dirp, loff_t offset);

  int may_delete(const char *relpath, const UserPerm& perms);
  int link(const char *oldpath, const char *newpath, const UserPerm& perm) {
    return do_link(oldpath, newpath, perm);
  }
  int unlink(const char *path, const UserPerm& perm);
  int unlinkat(int dirfd, const char *relpath, int flags, const UserPerm& perm);
  int rename(const char *from, const char *to, const UserPerm& perm) {
    return do_rename(from, to, perm);
  }

  // dirs
  int mkdir(const char *path, mode_t mode, const UserPerm& perm) {
    return mkdirat(CEPHFS_AT_FDCWD, path, mode, perm);
  }
  int mkdirat(int dirfd, const char *path, mode_t mode, const UserPerm& perm) {
    return do_mkdirat(dirfd, path, mode, perm);
  }
  int mkdirs(const char *path, mode_t mode, const UserPerm& perms);
  int rmdir(const char *path, const UserPerm& perms);

  // symlinks
  int readlink(const char *path, char *buf, loff_t size, const UserPerm& perms);
  int readlinkat(int dirfd, const char *relpath, char *buf, loff_t size, const UserPerm& perms);

  int symlink(const char *target, const char *linkpath, const UserPerm& perms) {
    return symlinkat(target, CEPHFS_AT_FDCWD, linkpath, perms);
  }
  int symlinkat(const char *target, int dirfd, const char *linkpath, const UserPerm& perms) {
    return do_symlinkat(target, dirfd, linkpath, perms);
  }

  // inode stuff
  unsigned statx_to_mask(unsigned int flags, unsigned int want);
  int stat(const char *path, struct stat *stbuf, const UserPerm& perms,
	   frag_info_t *dirstat=0, int mask=CEPH_STAT_CAP_INODE_ALL);
  int statx(const char *path, struct ceph_statx *stx,
	    const UserPerm& perms,
	    unsigned int want, unsigned int flags);
  int lstat(const char *path, struct stat *stbuf, const UserPerm& perms,
	    frag_info_t *dirstat=0, int mask=CEPH_STAT_CAP_INODE_ALL);

  int setattr(const char *relpath, struct stat *attr, int mask,
	      const UserPerm& perms);
  int setattrx(const char *relpath, struct ceph_statx *stx, int mask,
	       const UserPerm& perms, int flags=0);
  int fsetattr(int fd, struct stat *attr, int mask, const UserPerm& perms);
  int fsetattrx(int fd, struct ceph_statx *stx, int mask, const UserPerm& perms);
  int chmod(const char *path, mode_t mode, const UserPerm& perms);
  int fchmod(int fd, mode_t mode, const UserPerm& perms);
  int chmodat(int dirfd, const char *relpath, mode_t mode, int flags, const UserPerm& perms);
  int lchmod(const char *path, mode_t mode, const UserPerm& perms);
  int chown(const char *path, uid_t new_uid, gid_t new_gid,
	    const UserPerm& perms);
  int fchown(int fd, uid_t new_uid, gid_t new_gid, const UserPerm& perms);
  int lchown(const char *path, uid_t new_uid, gid_t new_gid,
	     const UserPerm& perms);
  int chownat(int dirfd, const char *relpath, uid_t new_uid, gid_t new_gid,
              int flags, const UserPerm& perms);
  int utime(const char *path, struct utimbuf *buf, const UserPerm& perms);
  int lutime(const char *path, struct utimbuf *buf, const UserPerm& perms);
  int futime(int fd, struct utimbuf *buf, const UserPerm& perms);
  int utimes(const char *relpath, struct timeval times[2], const UserPerm& perms);
  int lutimes(const char *relpath, struct timeval times[2], const UserPerm& perms);
  int futimes(int fd, struct timeval times[2], const UserPerm& perms);
  int futimens(int fd, struct timespec times[2], const UserPerm& perms);
  int utimensat(int dirfd, const char *relpath, struct timespec times[2], int flags,
                const UserPerm& perms);
  int flock(int fd, int operation, uint64_t owner);
  int truncate(const char *path, loff_t size, const UserPerm& perms);
  int getlk(int fd, struct flock *fl, uint64_t owner);
  int setlk(int fd, struct flock *fl, uint64_t owner, int sleep);
  
  // file ops
  int mknod(const char *path, mode_t mode, const UserPerm& perms, dev_t rdev=0);

  int open(const char *path, int flags, const UserPerm& perms, mode_t mode=0) {
    return open(path, flags, perms, mode, 0, 0, 0, NULL);
  }
  int open(const char *path, int flags, const UserPerm& perms,
	   mode_t mode, int stripe_unit, int stripe_count, int object_size,
	   const char *data_pool) {
    return openat(CEPHFS_AT_FDCWD, path, flags, perms, mode, stripe_unit, stripe_count, object_size, data_pool);
  }
  int openat(int dirfd, const char *path, int flags, const UserPerm& perms, mode_t mode=0) {
    return openat(dirfd, path, flags, perms, mode, 0, 0, 0, NULL);
  }
  int openat(int dirfd, const char *path, int flags, const UserPerm& perms,
             mode_t mode, int stripe_unit, int stripe_count,
             int object_size, const char *data_pool) {
    return do_openat(dirfd, path, flags, perms, mode, stripe_unit, stripe_count, object_size, data_pool);
  }

  int lookup_hash(inodeno_t ino, inodeno_t dirino, const char *name,
		  const UserPerm& perms);
  int lookup_ino(inodeno_t ino, const UserPerm& perms, Inode **inode=NULL);
  int lookup_name(Inode *in, Inode *parent, const UserPerm& perms);
  int _close(int fd);
  int close(int fd);
  loff_t lseek(int fd, loff_t offset, int whence);
  int read(int fd, char *buf, loff_t size, loff_t offset=-1);
  int preadv(int fd, const struct iovec *iov, int iovcnt, loff_t offset=-1);
  int write(int fd, const char *buf, loff_t size, loff_t offset=-1);
  int pwritev(int fd, const struct iovec *iov, int iovcnt, loff_t offset=-1);
  int ftruncate(int fd, loff_t size, const UserPerm& perms);
  int fsync(int fd, bool syncdataonly);
  int fstat(int fd, struct stat *stbuf, const UserPerm& perms,
	    int mask=CEPH_STAT_CAP_INODE_ALL);
  int fstatx(int fd, struct ceph_statx *stx, const UserPerm& perms,
	     unsigned int want, unsigned int flags);
  int statxat(int dirfd, const char *relpath,
              struct ceph_statx *stx, const UserPerm& perms,
              unsigned int want, unsigned int flags);
  int fallocate(int fd, int mode, loff_t offset, loff_t length);

  // full path xattr ops
  int getxattr(const char *path, const char *name, void *value, size_t size,
	       const UserPerm& perms);
  int lgetxattr(const char *path, const char *name, void *value, size_t size,
		const UserPerm& perms);
  int fgetxattr(int fd, const char *name, void *value, size_t size,
		const UserPerm& perms);
  int listxattr(const char *path, char *list, size_t size, const UserPerm& perms);
  int llistxattr(const char *path, char *list, size_t size, const UserPerm& perms);
  int flistxattr(int fd, char *list, size_t size, const UserPerm& perms);
  int removexattr(const char *path, const char *name, const UserPerm& perms);
  int lremovexattr(const char *path, const char *name, const UserPerm& perms);
  int fremovexattr(int fd, const char *name, const UserPerm& perms);
  int setxattr(const char *path, const char *name, const void *value,
	       size_t size, int flags, const UserPerm& perms);
  int lsetxattr(const char *path, const char *name, const void *value,
		size_t size, int flags, const UserPerm& perms);
  int fsetxattr(int fd, const char *name, const void *value, size_t size,
		int flags, const UserPerm& perms);

  int sync_fs();
  int64_t drop_caches();

  int get_snap_info(const char *path, const UserPerm &perms, SnapInfo *snap_info);

  // hpc lazyio
  int lazyio(int fd, int enable);
  int lazyio_propagate(int fd, loff_t offset, size_t count);
  int lazyio_synchronize(int fd, loff_t offset, size_t count);

  // expose file layout
  int describe_layout(const char *path, file_layout_t* layout,
		      const UserPerm& perms);
  int fdescribe_layout(int fd, file_layout_t* layout);
  int get_file_stripe_address(int fd, loff_t offset, std::vector<entity_addr_t>& address);
  int get_file_extent_osds(int fd, loff_t off, loff_t *len, std::vector<int>& osds);
  int get_osd_addr(int osd, entity_addr_t& addr);

  // expose mdsmap
  int64_t get_default_pool_id();

  // expose osdmap
  int get_local_osd();
  int get_pool_replication(int64_t pool);
  int64_t get_pool_id(const char *pool_name);
  std::string get_pool_name(int64_t pool);
  int get_osd_crush_location(int id, std::vector<std::pair<std::string, std::string> >& path);

  int enumerate_layout(int fd, std::vector<ObjectExtent>& result,
		       loff_t length, loff_t offset);

  int mksnap(const char *path, const char *name, const UserPerm& perm,
             mode_t mode=0, const std::map<std::string, std::string> &metadata={});
  int rmsnap(const char *path, const char *name, const UserPerm& perm, bool check_perms=false);
  int do_snap_md_op(const char* path, const std::string& md_key,
                    const std::string& md_val, const unsigned int op_flag,
                    const UserPerm &perms);

  // cephx mds auth caps checking
  int mds_check_access(std::string& path, const UserPerm& perms, int mask);

  // Inode permission checking
  int inode_permission(const InodeRef& in, const UserPerm& perms, unsigned want);

  // expose caps
  int get_caps_issued(int fd);
  int get_caps_issued(const char *path, const UserPerm& perms);

  snapid_t ll_get_snapid(Inode *in);
  vinodeno_t ll_get_vino(Inode *in) {
    std::lock_guard lock(client_lock);
    return _get_vino(in);
  }
  // get inode from faked ino
  Inode *ll_get_inode(ino_t ino);
  Inode *ll_get_inode(vinodeno_t vino);
  int ll_lookup(Inode *parent, const char *name, struct stat *attr,
		Inode **out, const UserPerm& perms);
  int ll_lookup_inode(struct inodeno_t ino, const UserPerm& perms, Inode **inode);
  int ll_lookup_vino(vinodeno_t vino, const UserPerm& perms, Inode **inode);
  int ll_lookupx(Inode *parent, const char *name, Inode **out,
			struct ceph_statx *stx, unsigned want, unsigned flags,
			const UserPerm& perms);
  void ll_get(Inode *in);
  bool ll_forget(Inode *in, uint64_t count);
  bool ll_put(Inode *in);
  int ll_get_snap_ref(snapid_t snap);

  int ll_getattr(Inode *in, struct stat *st, const UserPerm& perms);
  int ll_getattrx(Inode *in, struct ceph_statx *stx, unsigned int want,
		  unsigned int flags, const UserPerm& perms);
  int ll_setattrx(Inode *in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms);
  int ll_setattr(Inode *in, struct stat *st, int mask,
		 const UserPerm& perms);
  int ll_getxattr(Inode *in, const char *name, void *value, size_t size,
		  const UserPerm& perms);
  int ll_setxattr(Inode *in, const char *name, const void *value, size_t size,
		  int flags, const UserPerm& perms);
  int ll_removexattr(Inode *in, const char *name, const UserPerm& perms);
  int ll_listxattr(Inode *in, char *list, size_t size, const UserPerm& perms);
  int ll_opendir(Inode *in, int flags, dir_result_t **dirpp,
		 const UserPerm& perms);
  int ll_releasedir(dir_result_t* dirp);
  int ll_fsyncdir(dir_result_t* dirp);
  int ll_readlink(Inode *in, char *buf, size_t bufsize, const UserPerm& perms);
  int ll_mknod(Inode *in, const char *name, mode_t mode, dev_t rdev,
	       struct stat *attr, Inode **out, const UserPerm& perms);
  int ll_mknodx(Inode *parent, const char *name, mode_t mode, dev_t rdev,
	        Inode **out, struct ceph_statx *stx, unsigned want,
		unsigned flags, const UserPerm& perms);
  int ll_mkdir(Inode *in, const char *name, mode_t mode, struct stat *attr,
	       Inode **out, const UserPerm& perm);
  int ll_mkdirx(Inode *parent, const char *name, mode_t mode, Inode **out,
		struct ceph_statx *stx, unsigned want, unsigned flags,
		const UserPerm& perms);
  int ll_symlink(Inode *in, const char *name, const char *value,
		 struct stat *attr, Inode **out, const UserPerm& perms);
  int ll_symlinkx(Inode *parent, const char *name, const char *value,
		  Inode **out, struct ceph_statx *stx, unsigned want,
		  unsigned flags, const UserPerm& perms);
  int ll_unlink(Inode *in, const char *name, const UserPerm& perm);
  int ll_rmdir(Inode *in, const char *name, const UserPerm& perms);
  int ll_rename(Inode *parent, const char *name, Inode *newparent,
		const char *newname, const UserPerm& perm);
  int ll_link(Inode *in, Inode *newparent, const char *newname,
	      const UserPerm& perm);
  int ll_open(Inode *in, int flags, Fh **fh, const UserPerm& perms);
  int _ll_create(Inode *parent, const char *name, mode_t mode,
	      int flags, InodeRef *in, int caps, Fh **fhp,
	      const UserPerm& perms);
  int ll_create(Inode *parent, const char *name, mode_t mode, int flags,
		struct stat *attr, Inode **out, Fh **fhp,
		const UserPerm& perms);
  int ll_createx(Inode *parent, const char *name, mode_t mode,
		int oflags, Inode **outp, Fh **fhp,
		struct ceph_statx *stx, unsigned want, unsigned lflags,
		const UserPerm& perms);
  int ll_read_block(Inode *in, uint64_t blockid, char *buf,  uint64_t offset,
		    uint64_t length, file_layout_t* layout);

  int ll_write_block(Inode *in, uint64_t blockid,
		     char* buf, uint64_t offset,
		     uint64_t length, file_layout_t* layout,
		     uint64_t snapseq, uint32_t sync);
  int ll_commit_blocks(Inode *in, uint64_t offset, uint64_t length);

  int ll_statfs(Inode *in, struct statvfs *stbuf, const UserPerm& perms);
  int ll_walk(const char* name, Inode **i, struct ceph_statx *stx,
	       unsigned int want, unsigned int flags, const UserPerm& perms);
  uint32_t ll_stripe_unit(Inode *in);
  int ll_file_layout(Inode *in, file_layout_t *layout);
  uint64_t ll_snap_seq(Inode *in);

  int ll_read(Fh *fh, loff_t off, loff_t len, bufferlist *bl);
  int ll_write(Fh *fh, loff_t off, loff_t len, const char *data);
  int64_t ll_readv(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off);
  int64_t ll_writev(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off);
  int64_t ll_preadv_pwritev(struct Fh *fh, const struct iovec *iov, int iovcnt,
                            int64_t offset, bool write,
                            Context *onfinish = nullptr,
                            bufferlist *blp = nullptr,
                            bool do_fsync = false, bool syncdataonly = false);
  int64_t nonblocking_fsync(Inode *in, bool syncdataonly, Context *onfinish);
  loff_t ll_lseek(Fh *fh, loff_t offset, int whence);
  int ll_flush(Fh *fh);
  int ll_fsync(Fh *fh, bool syncdataonly);
  int ll_sync_inode(Inode *in, bool syncdataonly);
  int ll_fallocate(Fh *fh, int mode, int64_t offset, int64_t length);
  int ll_release(Fh *fh);
  int ll_getlk(Fh *fh, struct flock *fl, uint64_t owner);
  int ll_setlk(Fh *fh, struct flock *fl, uint64_t owner, int sleep);
  int ll_flock(Fh *fh, int cmd, uint64_t owner);
  int ll_lazyio(Fh *fh, int enable);
  int ll_file_layout(Fh *fh, file_layout_t *layout);
  void ll_interrupt(void *d);
  bool ll_handle_umask() {
    return acl_type != NO_ACL;
  }
#if defined(__linux__)
  int ll_set_fscrypt_policy_v2(Inode *in, const struct fscrypt_policy_v2& policy);
  int ll_get_fscrypt_policy_v2(Inode *in, struct fscrypt_policy_v2* policy);
  int ll_is_encrypted(Inode *in, UserPerm& perms, char* enctag);
#endif

  int ll_get_stripe_osd(struct Inode *in, uint64_t blockno,
			file_layout_t* layout);
  uint64_t ll_get_internal_offset(struct Inode *in, uint64_t blockno);

  int ll_num_osds(void);
  int ll_osdaddr(int osd, uint32_t *addr);
  int ll_osdaddr(int osd, char* buf, size_t size);

  void _ll_register_callbacks(struct ceph_client_callback_args *args);
  void ll_register_callbacks(struct ceph_client_callback_args *args); // deprecated
  int ll_register_callbacks2(struct ceph_client_callback_args *args);
  std::pair<int, bool> test_dentry_handling(bool can_invalidate);

  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
	                          const std::set <std::string> &changed) override;
  uint32_t get_deleg_timeout() { return deleg_timeout; }
  int set_deleg_timeout(uint32_t timeout);
  int ll_delegation(Fh *fh, unsigned cmd, ceph_deleg_cb_t cb, void *priv);

  entity_name_t get_myname() { return messenger->get_myname(); }
  void wait_on_list(std::list<ceph::condition_variable*>& ls);
  void signal_cond_list(std::list<ceph::condition_variable*>& ls);

  void set_filer_flags(int flags);
  void clear_filer_flags(int flags);

  void tear_down_cache();

  void update_metadata(std::string const &k, std::string const &v);

  client_t get_nodeid() { return whoami; }

  inodeno_t _get_root_ino(bool fake=true);
  inodeno_t get_root_ino();
  Inode *get_root();

  virtual int init();
  virtual void shutdown();

  // messaging
  int cancel_commands_if(std::regular_invocable<MDSCommandOp const&> auto && error_for_op)
  {
    std::vector<ceph_tid_t> cancel_ops;

    std::scoped_lock cmd_lock(command_lock);
    auto& commands = command_table.get_commands();
    for (const auto &[tid, op]: commands) {
      int rc = static_cast<int>(error_for_op(op));
      if (rc) {
        cancel_ops.push_back(tid);
        if (op.on_finish)
          op.on_finish->complete(rc);
      }
    }

    for (const auto& tid : cancel_ops)
      command_table.erase(tid);

    return cancel_ops.size();
  }

  void cancel_commands(const MDSMap& newmap);
  void handle_mds_map(const MConstRef<MMDSMap>& m);
  void handle_fs_map(const MConstRef<MFSMap>& m);
  void handle_fs_map_user(const MConstRef<MFSMapUser>& m);
  void handle_osd_map(const MConstRef<MOSDMap>& m);

  void handle_lease(const MConstRef<MClientLease>& m);

  // inline data
  int uninline_data(Inode *in, Context *onfinish);

  // file caps
  void check_cap_issue(Inode *in, unsigned issued);
  void add_update_cap(Inode *in, MetaSession *session, uint64_t cap_id,
		      unsigned issued, unsigned wanted, unsigned seq, unsigned mseq,
		      inodeno_t realm, int flags, const UserPerm& perms);
  void remove_cap(Cap *cap, bool queue_release);
  void remove_all_caps(Inode *in);
  void remove_session_caps(MetaSession *session, int err);
  int mark_caps_flushing(Inode *in, ceph_tid_t *ptid);
  void adjust_session_flushing_caps(Inode *in, MetaSession *old_s, MetaSession *new_s);
  void flush_caps_sync();
  void kick_flushing_caps(Inode *in, MetaSession *session);
  void kick_flushing_caps(MetaSession *session);
  void early_kick_flushing_caps(MetaSession *session);
  int get_caps(Fh *fh, int need, int want, int *have, loff_t endoff);
  int get_caps_used(Inode *in);

  void maybe_update_snaprealm(SnapRealm *realm, snapid_t snap_created, snapid_t snap_highwater,
			      std::vector<snapid_t>& snaps);

  void handle_quarantine_disable(const MConstRef<MQuarantineDisable>& m);
  void handle_quota(const MConstRef<MClientQuota>& m);
  void handle_snap(const MConstRef<MClientSnap>& m);
  void _handle_snap(MetaSession *session, const MConstRef<MClientSnap>& m);
  void handle_caps(const MConstRef<MClientCaps>& m);
  void _handle_caps(MetaSession *session, const MConstRef<MClientCaps>& m);
  void handle_cap_import(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  void handle_cap_export(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  void handle_cap_trunc(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  void handle_cap_flush_ack(MetaSession *session, Inode *in, Cap *cap, const MConstRef<MClientCaps>& m);
  void handle_cap_flushsnap_ack(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  void handle_cap_grant(MetaSession *session, Inode *in, Cap *cap, const MConstRef<MClientCaps>& m);
  void cap_delay_requeue(Inode *in);

  void send_cap(Inode *in, MetaSession *session, Cap *cap, int flags,
		int used, int want, int retain, int flush,
		ceph_tid_t flush_tid);

  void send_flush_snap(Inode *in, MetaSession *session, snapid_t follows, CapSnap& capsnap);

  void flush_snaps(Inode *in);
  void get_cap_ref(Inode *in, int cap);
  void put_cap_ref(Inode *in, int cap);
  void submit_sync_caps(Inode *in, ceph_tid_t want, Context *onfinish);
  void wait_sync_caps(Inode *in, ceph_tid_t want);
  void wait_sync_caps(ceph_tid_t want);
  void queue_cap_snap(Inode *in, const SnapContext &old_snapc);
  void finish_cap_snap(Inode *in, CapSnap &capsnap, int used);

  void _schedule_invalidate_dentry_callback(Dentry *dn, bool del);
  void _async_dentry_invalidate(vinodeno_t dirino, vinodeno_t ino, std::string& name);
  void _try_to_trim_inode(Inode *in, bool sched_inval);

  void _schedule_invalidate_callback(Inode *in, int64_t off, int64_t len);
  void _invalidate_inode_cache(Inode *in);
  void _invalidate_inode_cache(Inode *in, int64_t off, int64_t len);
  void _async_invalidate(vinodeno_t ino, int64_t off, int64_t len);

  void _schedule_ino_release_callback(Inode *in);
  void _async_inode_release(vinodeno_t ino);

  bool _release(Inode *in);

  /**
   * Initiate a flush of the data associated with the given inode.
   * If you specify a Context, you are responsible for holding an inode
   * reference for the duration of the flush. If not, _flush() will
   * take the reference for you.
   * @param in The Inode whose data you wish to flush.
   * @param c The Context you wish us to complete once the data is
   * flushed. If already flushed, this will be called in-line.
   *
   * @returns true if the data was already flushed, false otherwise.
   */
  bool _flush(Inode *in, Context *c);
  void _flush_range(Inode *in, int64_t off, uint64_t size);
  void _flushed(Inode *in);
  void flush_set_callback(ObjectCacher::ObjectSet *oset);

  void close_release(Inode *in);
  void close_safe(Inode *in);

  void lock_fh_pos(Fh *f);
  void unlock_fh_pos(Fh *f);

  // metadata cache
  void update_dir_dist(Inode *in, DirStat *st, mds_rank_t from);

  void clear_dir_complete_and_ordered(Inode *diri, bool complete);
  void insert_readdir_results(MetaRequest *request,
                              const ceph::cref_t<MClientReply>& reply,
                              MetaSession *session,
                              Inode *diri, Inode *diri_other);
  Inode* insert_trace(MetaRequest *request, const ceph::cref_t<MClientReply>& reply,
                      MetaSession *session);
  void update_inode_file_size(Inode *in, int issued, uint64_t size,
			      uint64_t truncate_seq, uint64_t truncate_size);
  void update_inode_file_time(Inode *in, int issued, uint64_t time_warp_seq,
			      utime_t ctime, utime_t mtime, utime_t atime);

  Inode *add_update_inode(InodeStat *st, utime_t ttl, MetaSession *session,
			  const UserPerm& request_perms);
  Dentry *request_dentry_now(Dentry *dn, Inode *diri);
  Dentry *insert_dentry_inode(Dir *dir, const std::string& dname, LeaseStat *dlease,
			      Inode *in, utime_t from, MetaSession *session,
			      Dentry *old_dentry = NULL);
  void update_dentry_lease(Dentry *dn, LeaseStat *dlease, utime_t from, MetaSession *session);

  bool use_faked_inos() { return _use_faked_inos; }
  vinodeno_t map_faked_ino(ino_t ino);

  //notify the mds to flush the mdlog
  void flush_mdlog_sync(Inode *in);
  void flush_mdlog_sync();
  void flush_mdlog(MetaSession *session);

  void renew_caps();
  void renew_caps(MetaSession *session);
  void flush_cap_releases();
  void renew_and_flush_cap_releases();
  void tick();
  void start_tick_thread();

  void update_read_io_size(size_t size);
  void update_write_io_size(size_t size);

  void inc_dentry_nr() {
    ++dentry_nr;
  }
  void dec_dentry_nr() {
    --dentry_nr;
  }
  void dlease_hit() {
    ++dlease_hits;
  }
  void dlease_miss() {
    ++dlease_misses;
  }
  std::tuple<uint64_t, uint64_t, uint64_t> get_dlease_hit_rates() {
    return std::make_tuple(dlease_hits, dlease_misses, dentry_nr);
  }

  void cap_hit() {
    cap_hits.inc();
  }
  void cap_miss() {
    cap_misses.inc();
  }
  std::pair<uint64_t, uint64_t> get_cap_hit_rates() {
    return std::make_pair(cap_hits.get(), cap_misses.get());
  }

  void inc_caps() {
    if (logger)
      logger->inc(l_c_caps);
  }
  void dec_caps() {
    if (logger)
      logger->dec(l_c_caps);
  }
  void inc_caps_grant() {
    if (logger)
      logger->inc(l_c_caps_grant);
  }
  void inc_caps_revoke() {
    if (logger)
      logger->inc(l_c_caps_revoke);
  }
  void inc_caps_release() {
    if (logger)
      logger->inc(l_c_caps_release);
  }
  void inc_aio_in_flight() {
    if (!logger) {
      return;
    }
    auto cur = aio_in_flight.fetch_add(1, std::memory_order_relaxed) + 1;
    logger->inc(l_c_aio_in_flight);
    // set_max is lock-free so the peak never goes backwards under races.
    logger->set_max(l_c_aio_in_flight_peak, cur);
  }
  void dec_aio_in_flight() {
    if (!logger) {
      return;
    }
    auto prev = aio_in_flight.fetch_sub(1, std::memory_order_relaxed);
    ceph_assert(prev > 0);
    logger->dec(l_c_aio_in_flight);
  }
  void inc_sync_in_flight() {
    if (!logger) {
      return;
    }
    // counted per CPU, and the perf counters set on tick() (see
    // update_io_stat_logger()): every buffered read or write counts
    sync_in_flight.inc();
  }
  void dec_sync_in_flight() {
    if (!logger) {
      return;
    }
    sync_in_flight.dec();
  }

  void inc_opened_files() {
    opened_files.inc();
  }
  void dec_opened_files() {
    opened_files.dec();
  }
  std::pair<uint64_t, uint64_t> get_opened_files_rates() {
    return std::make_pair(opened_files.get_gauge(),
			  inode_map.size());
  }

  void inc_pinned_icaps() {
    ++pinned_icaps;
  }
  void dec_pinned_icaps(uint64_t nr=1) {
    pinned_icaps -= nr;
  }
  std::pair<uint64_t, uint64_t> get_pinned_icaps_rates() {
    return std::make_pair(pinned_icaps, inode_map.size());
  }

  void inc_opened_inodes() {
    opened_inodes.inc();
  }
  void dec_opened_inodes() {
    opened_inodes.dec();
  }
  std::pair<uint64_t, uint64_t> get_opened_inodes_rates() {
    return std::make_pair(opened_inodes.get_gauge(),
			  inode_map.size());
  }

  void set_is_fuse() {
    is_fuse = true;
  }
  bool get_fuse_default_permissions() const {
    return fuse_default_permissions;
  }

  bool get_fscrypt_as() const {
    return fscrypt_as;
  }

  /* timer_lock for 'timer' */
  ceph::mutex timer_lock = ceph::make_mutex("Client::timer_lock");
  SafeTimer timer;

  /* tick thread */
  std::thread upkeeper;
  ceph::condition_variable upkeep_cond;
  bool tick_thread_stopped = false;

  std::unique_ptr<PerfCounters> logger;
  std::unique_ptr<PerfCounters> readahead_logger;
  std::atomic<uint64_t> aio_in_flight{0};
  std::unique_ptr<MDSMap> mdsmap;
#if defined(__linux__)
  std::unique_ptr<FSCrypt> fscrypt;
#endif
  bool _collect_and_send_global_metrics;


protected:
  struct FSCrypt_Options {
    std::vector<uint8_t> fscrypt_auth;
    std::vector<uint8_t> fscrypt_file;
  };

  struct walk_dentry_result {
    DentryRef dn;
    InodeRef target;
    InodeRef diri;
    std::string dname;
    std::string alternate_name;

    filepath getpath() const;
    void print(std::ostream& os) const;
  };

  std::list<ceph::condition_variable*> waiting_for_reclaim;
  /* Flags for check_caps() */
  static const unsigned CHECK_CAPS_NODELAY = 0x1;
  static const unsigned CHECK_CAPS_SYNCHRONOUS = 0x2;

  void check_caps(const InodeRef& in, unsigned flags);

  bool _wrap_name(Inode& diri, std::string& dname, std::string& alternate_name);
  std::string _unwrap_name(Inode& diri, const std::string& dname, const std::string& alternate_name);

  void set_cap_epoch_barrier(epoch_t e);

  bool handle_command_reply(const MConstRef<MCommandReply>& m);
  int fetch_fsmap(bool user);
  int resolve_mds(
      const std::string &mds_spec,
      std::vector<mds_gid_t> *targets);

  void get_session_metadata(std::map<std::string, std::string> *meta) const;
  bool have_open_session(mds_rank_t mds);
  void got_mds_push(MetaSession *s);
  MetaSessionRef _get_mds_session(mds_rank_t mds, Connection *con);  ///< return session for mds *and* con; null otherwise
  MetaSessionRef _get_or_open_mds_session(mds_rank_t mds);
  MetaSessionRef _open_mds_session(mds_rank_t mds);
  void _close_mds_session(MetaSession *s);
  void _closed_mds_session(MetaSession *s, int err=0, bool rejected=false);
  bool _any_stale_sessions() const;
  void _kick_stale_sessions();
  void handle_client_session(const MConstRef<MClientSession>& m);
  bool maybe_defer_mds_msg(MetaSession *session, const MessageConstRef& m);
  void replay_deferred_mds_msgs(MetaSession *session);
  void send_reconnect(MetaSession *s);
  void resend_unsafe_requests(MetaSession *s);
  void wait_unsafe_requests();

  void dump_mds_requests(Formatter *f);
  void dump_mds_sessions(Formatter *f, bool cap_dump=false);

  // path traversal for testing, looking at walk_dentry_result (dn is not
  // returned)
  int walk(std::string_view path, struct walk_dentry_result* result, const UserPerm& perms, bool followsym=true);

  int make_request(MetaRequest *req, const UserPerm& perms,
                   InodeRef *ptarget = 0, bool *pcreated = 0,
                   mds_rank_t use_mds=-1, bufferlist *pdirbl=0,
                   size_t feature_needed=ULONG_MAX);
  void put_request(MetaRequest *request);
  void unregister_request(MetaRequest *request);

  int verify_reply_trace(int r, MetaSession *session, MetaRequest *request,
			 const MConstRef<MClientReply>& reply,
			 InodeRef *ptarget, bool *pcreated,
			 const UserPerm& perms);
  void encode_cap_releases(MetaRequest *request, mds_rank_t mds);
  int encode_inode_release(Inode *in, MetaRequest *req,
			   mds_rank_t mds, int drop,
			   int unless,int force=0);
  void encode_dentry_release(Dentry *dn, MetaRequest *req,
			     mds_rank_t mds, int drop, int unless);
  mds_rank_t choose_target_mds(MetaRequest *req, Inode** phash_diri=NULL);
  void connect_mds_targets(mds_rank_t mds);
  void send_request(MetaRequest *request, MetaSession *session,
		    bool drop_cap_releases=false);
  MRef<MClientRequest> build_client_request(MetaRequest *request, mds_rank_t mds);
  void kick_requests(MetaSession *session);
  void kick_requests_closed(MetaSession *session);
  void handle_client_request_forward(const MConstRef<MClientRequestForward>& reply);
  void handle_client_reply(const MConstRef<MClientReply>& reply);
  bool is_dir_operation(MetaRequest *request);

  int create_and_open(int dirfd, const char *relpath, int flags, const UserPerm& perms,
                      mode_t mode, int stripe_unit, int stripe_count, int object_size,
                      const char *data_pool, std::string alternate_name,
                      FSCrypt_Options fscrypt_options={});

  int do_mkdirat(int dirfd, const char *relpath, mode_t mode, const UserPerm& perm, std::string alternate_name="", FSCrypt_Options fscrypt_options={});
  int do_rename(const char *from, const char *to, const UserPerm& perm, std::string alternate_name="");
  int do_link(const char *existing, const char *newname, const UserPerm& perm, std::string alternate_name="");
  int do_symlinkat(const char *target, int dirfd, const char *linkpath, const UserPerm& perms, std::string alternate_name="", FSCrypt_Options fscrypt_options={});
  int do_openat(int dirfd, const char *path, int flags, const UserPerm& perms, mode_t mode, int stripe_unit, int stripe_count, int object_size, const char *data_pool, std::string alternate_name="", FSCrypt_Options fscrypt_options={});

  struct PathWalk_ExtraOptions {
    bool followsym = true;
    unsigned int mask = 0;
    bool is_rename = false;
    bool require_target = true;
  };
  int path_walk(InodeRef dirinode, const filepath& fp, struct walk_dentry_result* result, const UserPerm& perms, const PathWalk_ExtraOptions& extra_options, std::string trimmed_path=std::string());
  int path_walk(InodeRef dirinode, const filepath& fp, InodeRef *end, const UserPerm& perms, const PathWalk_ExtraOptions& extra_options);

  // fake inode number for 32-bits ino_t
  void _assign_faked_ino(Inode *in);
  void _assign_faked_root(Inode *in);
  void _release_faked_ino(Inode *in);
  void _reset_faked_inos();
  vinodeno_t _map_faked_ino(ino_t ino);

  // Optional extra metadata about me to send to the MDS
  void populate_metadata(const std::string &mount_root);

  SnapRealm *get_snap_realm(inodeno_t r);
  SnapRealm *get_snap_realm_maybe(inodeno_t r);
  void put_snap_realm(SnapRealm *realm);
  bool adjust_realm_parent(SnapRealm *realm, inodeno_t parent);
  void update_snap_trace(MetaSession *session, const bufferlist& bl, SnapRealm **realm_ret, bool must_flush=true);
  void invalidate_snaprealm_and_children(SnapRealm *realm);

  void refresh_snapdir_attrs(Inode *in, Inode *diri);
  InodeRef open_snapdir(const InodeRef& diri);

  int get_fd() {
    int fd = free_fd_set.range_start();
    free_fd_set.erase(fd, 1);
    return fd;
  }
  void put_fd(int fd) {
    free_fd_set.insert(fd, 1);
  }

  /*
   * Resolve file descriptor, or return NULL.
   */
  Fh *get_filehandle(int fd) {
    auto it = fd_map.find(fd);
    if (it == fd_map.end())
      return NULL;
    return it->second;
  }
  int get_fd_inode(int fd, InodeRef *in);
  bool _ll_fh_exists(Fh *f) {
    auto& st = fh_stripe(f);
    std::shared_lock l(st.lock);
    return st.fhs.count(f);
  }
  // check an Fh handed in by the user without client_lock and take a ref on
  // it for the duration of the call; drop it with _put_fh()
  bool _ll_get_fh(Fh *f);

  // helpers
  void wake_up_session_caps(MetaSession *s, bool reconnect);

  void wait_on_context_list(std::vector<Context*>& ls);
  void signal_context_list(std::vector<Context*>& ls) {
    finish_contexts(cct, ls, 0);
  }
  void signal_caps_inode(Inode *in);
  void wait_on_caps(Inode *in);
  int put_cap_ref_fast(Inode *in, int cap);
  int _put_cap_ref_fast(Inode *in, int last);
  void put_fast_rd_ref(Inode *in);
  template <typename F>
  bool _getattr_fast(Inode *in, unsigned mask, F&& fill);
  template <typename F>
  bool _getattr_seq(Inode *in, unsigned mask, F&& fill);
  void _keep_fast_caps(Inode *in);
  /*
   * Each mds rank's session's cap_gen and cap_ttl, for a getattr without
   * any lock (_getattr_seq()) to check a cap's validity by: never freed,
   * unlike a session, and changed with the session's (publish_session()).
   */
  struct alignas(64) SessionLive {
    std::atomic<uint64_t> gen{0};
    std::atomic<int64_t> ttl_ns{0};
  };
  static constexpr unsigned SESSION_LIVE_SLOTS = 256;
  std::array<SessionLive, SESSION_LIVE_SLOTS> session_live;
  void publish_session(const MetaSession *s, bool closed = false);
  template <typename F>
  int _ll_lookup_fast(Inode *dir, const char *name, unsigned mask,
		       const UserPerm& perms, Inode **out, F&& fill);
  bool _ll_put_fast(Inode *in, bool *last);
  bool _ll_open_fast(Inode *in, int flags, Fh **fhp, const UserPerm& perms);
  bool _ll_release_fast(Fh *fh, int *r);
  void _put_cap_ref_last(Inode *in, int last);
  bool _read_fast(Fh *f, int64_t offset, uint64_t size, bufferlist *bl,
                  int *pr, bool nowait = false);
  bool _write_fast(Fh *f, int64_t off, bufferlist& bl, int64_t *pr);
  void _write_fast_batch(Inode *in, std::unique_lock<Inode::Lock>& il);
  bool _ll_preadv_fast(Fh *fh, const struct iovec *iov, int iovcnt,
                       int64_t off, Context *onfinish, bufferlist *bl,
                       int64_t *pr);

  // -- metadata cache stuff

  // decrease inode ref.  delete if dangling.
  void _put_inode(Inode *in, int n);
  void delay_put_inodes(bool wakeup=false);
  void put_inode(Inode *in, int n=1);
  void close_dir(Dir *dir);

  int subscribe_mdsmap(const std::string &fs_name="");

  void _abort_mds_sessions(int err);

  // same as unmount() but for when the client_lock is already held
  void _unmount(bool abort);

  //int get_cache_size() { return lru.lru_get_size(); }

  /**
   * Don't call this with in==NULL, use get_or_create for that
   * leave dn set to default NULL unless you're trying to add
   * a new inode to a pre-created Dentry
   */
  Dentry* link(Dir *dir, const std::string& name, Inode *in, Dentry *dn);
  void unlink(Dentry *dn, bool keepdir, bool keepdentry);

  int fill_stat(Inode *in, struct stat *st, frag_info_t *dirstat=0, nest_info_t *rstat=0);
  int fill_stat(const InodeRef& in, struct stat *st, frag_info_t *dirstat=0, nest_info_t *rstat=0) {
    return fill_stat(in.get(), st, dirstat, rstat);
  }

  void fill_statx(Inode *in, unsigned int mask, struct ceph_statx *stx);
  // with Inode::lock held, exclusive or shared; or, with @seq, under
  // its sequence count alone (_getattr_seq())
  void _fill_stat(Inode *in, struct stat *st, frag_info_t *dirstat=0,
		  nest_info_t *rstat=0, bool seq=false);
  void _fill_statx(Inode *in, unsigned int mask, struct ceph_statx *stx,
		   bool seq=false);
  void fill_statx(const InodeRef& in, unsigned int mask, struct ceph_statx *stx) {
    return fill_statx(in.get(), mask, stx);
  }

  void touch_dn(Dentry *dn);

  // trim cache.
  void trim_cache(bool trim_kernel_dcache=false);
  void trim_cache_for_reconnect(MetaSession *s);
  void trim_dentry(Dentry *dn);
  void trim_caps(MetaSession *s, uint64_t max);
  void _invalidate_kernel_dcache();
  void _trim_negative_child_dentries(const InodeRef& in);

  void dump_inode(Formatter *f, Inode *in, set<Inode*>& did, bool disconnected);
  void dump_cache(Formatter *f);  // debug

  // force read-only
  void force_session_readonly(MetaSession *s);

  void dump_status(Formatter *f);  // debug
  void dump_subvolume_metrics(Formatter* f);

  Dispatcher::dispatch_result_t ms_dispatch2(const MessageRef& m) override;

  void ms_handle_connect(Connection *con) override;
  bool ms_handle_reset(Connection *con) override;
  void ms_handle_remote_reset(Connection *con) override;
  bool ms_handle_refused(Connection *con) override;

  int authenticate();

  Inode* get_quota_root(Inode *in, const UserPerm& perms, quota_max_t type=QUOTA_ANY);
  bool check_quota_condition(Inode *in, const UserPerm& perms,
			     std::function<bool (const Inode &)> test);
  bool is_quota_files_exceeded(Inode *in, const UserPerm& perms);
  bool is_quota_bytes_exceeded(Inode *in, int64_t new_bytes,
			       const UserPerm& perms);
  bool is_quota_bytes_approaching(Inode *in, const UserPerm& perms);

  int check_pool_perm(Inode *in, int need);

  void handle_client_reclaim_reply(const MConstRef<MClientReclaimReply>& reply);

  /**
   * Call this when an OSDMap is seen with a full flag (global or per pool)
   * set.
   *
   * @param pool the pool ID affected, or -1 if all.
   */
  void _handle_full_flag(int64_t pool);

  void _close_sessions();

  void _pre_init();

  /**
   * The basic housekeeping parts of init (perf counters, admin socket)
   * that is independent of how objecters/monclient/messengers are
   * being set up.
   */
  void _finish_init();


  // global client lock
  //  - protects Client state
  ceph::mutex client_lock = ceph::make_mutex("Client::client_lock");

  /*
   * The buffer cache is sharded by inode (client_oc_shards): each shard is
   * an ObjectCacher with its own lock, oc_lock below, which protects it and
   * the osets of its inodes; the shards share the cache's limits (see
   * ObjectCacher::set_budget_group()).  One thread holds one shard's lock
   * at a time.  Lock order: client_lock -> oc_lock.
   *
   * Client code calls into the ObjectCacher only through oc_call() (an
   * OCScope).  Every Client Context handed to the ObjectCacher is wrapped by
   * oc_ctx(), and flush_set_callback() runs the same way, so no Client code
   * ever runs under oc_lock:
   *  - a callback the ObjectCacher completes during an oc_call() is run when
   *    that call returns, after oc_lock is dropped, in the calling thread
   *    and under the caller's locks;
   *  - a callback completed from an OSD reply or writeback is run by
   *    C_OCAsync after the cache's part, under client_lock, in the same
   *    objecter_finisher thread;
   *  - one completed from the cache's own finisher (oc_lock held, no
   *    OCScope) is queued on oc_finisher and run there under client_lock.
   */
  struct OCShard {
    ceph::mutex oc_lock = ceph::make_mutex("Client::oc_lock");
    std::atomic<int> oc_lock_spinners{0};
    std::unique_ptr<WritebackHandler> writeback_handler;
    std::unique_ptr<ObjectCacher> oc;
  };
  std::vector<std::unique_ptr<OCShard>> oc_shards;
  unsigned oc_shard_mask = 0;   // oc_shards.size() - 1, a power of two
  // the shards' ObjectCachers, which share the limits
  std::vector<ObjectCacher*> oc_group;
  OCShard& oc_shard(const Inode *in);
  // how many times a cached read retries the read gate before oc_lock
  // (client_oc_read_gate_retries)
  std::atomic<unsigned> read_gate_retries{4};
  void _apply_tuning();
  unsigned percpu_slots = 0;   // client_percpu_slots (0: each default)

  class OCScope {
  public:
    OCScope(Client *c, OCShard& sh);
    ~OCScope();
    OCScope(const OCScope&) = delete;
    OCScope& operator=(const OCScope&) = delete;
    // queue a callback to run when this scope ends
    void defer(Context *c, int r) {
      pending.emplace_back(c, r);
    }
    // take the queued callbacks, to run them elsewhere
    std::vector<std::pair<Context*, int>> detach();
    OCShard& shard;
  private:
    Client *client;
    std::vector<std::pair<Context*, int>> pending;
  };
  // the OCScope this thread is in, if any
  static thread_local OCScope *oc_scope;
public:
  /*
   * Take a lock that many threads take often, for a short while each, and
   * that they do much of their work without: try for it a while before
   * sleeping on it, as an adaptive mutex does.  A thread that sleeps for
   * such a lock waits to be woken and run again long after its holder has
   * left, and the lock stays idle for that hand-off on every acquisition.
   */
  static void lock_spinning(ceph::mutex& m, std::atomic<int>& spinners) {
    if (m.try_lock())
      return;
    // Few spinners at a time, as the kernel's mutexes allow one: one is
    // enough to take the lock the moment it is free, and with thousands
    // of threads on fewer CPUs more of them only take the CPU from the
    // holder they wait for
    if (spinners.fetch_add(1, std::memory_order_relaxed) <
        lock_max_spinners.load(std::memory_order_relaxed)) {
      int tries = lock_spin_tries.load(std::memory_order_relaxed);
      for (int i = 0; i < tries; i++) {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__)
        asm volatile("yield");
#endif
        if (m.try_lock()) {
          spinners.fetch_sub(1, std::memory_order_relaxed);
          return;
        }
      }
    }
    spinners.fetch_sub(1, std::memory_order_relaxed);
    m.lock();
  }
  // tuning, for the whole process (client_lock_max_spinners,
  // client_lock_spin_tries): how many threads may spin for one lock at a
  // time, and how many times each tries it before sleeping
  static inline std::atomic<int> lock_max_spinners{2};
  static inline std::atomic<int> lock_spin_tries{100};
  // most buffered writes of one file done as one (client_write_combine_max,
  // see _write_fast())
  static inline std::atomic<uint64_t> write_combine_max{32};
  // whether this thread holds an oc_lock (is in an OCScope)
  static bool oc_lock_held() {
    return oc_scope != nullptr;
  }
  // whether it holds the one of @in's shard
  bool oc_lock_held(const Inode *in) {
    return oc_scope && &oc_scope->shard == &oc_shard(in);
  }
  ceph::mutex& get_oc_lock(const Inode *in) {
    return oc_shard(in).oc_lock;
  }
  // for assertions (debug builds)
  bool client_lock_held() const {
    return ceph_mutex_is_locked_by_me(client_lock);
  }
protected:
  // set while this thread runs a data path call without client_lock: the
  // callbacks of its OCScopes go to oc_finisher under client_lock
  static thread_local bool oc_fast_path;
  struct OCFastPath {
    OCFastPath() {
      ceph_assert(!oc_fast_path);
      oc_fast_path = true;
    }
    ~OCFastPath() {
      oc_fast_path = false;
    }
  };

  // run @f(ObjectCacher *) under the lock of @in's shard
  template <typename F>
  auto oc_call(const Inode *in, F&& f) {
    OCShard& sh = oc_shard(in);
    OCScope s(this, sh);
    return f(sh.oc.get());
  }
  // run @f(ObjectCacher *) on each shard in turn, under its lock
  template <typename F>
  void oc_call_all(F&& f) {
    for (auto& sh : oc_shards) {
      OCScope s(this, *sh);
      f(sh->oc.get());
    }
  }
  // oc_call() for an @f that only looks at the cache (no Contexts, no
  // changes): through the ObjectCacher read gate when it is open, so the
  // close() and check_caps() of a clean file do not take oc_lock
  template <typename F>
  auto oc_peek(const Inode *in, F&& f) {
    OCShard& sh = oc_shard(in);
    decltype(f(sh.oc.get())) r{};
    if (sh.oc->gate_peek([&] { r = f(sh.oc.get()); }))
      return r;
    return oc_call(in, std::forward<F>(f));
  }

  class C_OCDefer : public Context {
  public:
    // does not own fin: the ObjectCacher completes every Context it keeps,
    // and callers may pass Contexts they own (e.g. a C_SaferCond)
    C_OCDefer(Client *c, Context *fin) : client(c), fin(fin) {}
    void finish(int r) override;
  private:
    Client *client;
    Context *fin;
  };
  // wrap a Context before handing it to the ObjectCacher
  Context *oc_ctx(Context *c) {
    return c ? new C_OCDefer(this, c) : nullptr;
  }
  // the ObjectCacher left the wrapper untouched (e.g. readx() hit): free it;
  // the wrapped Context still belongs to the caller
  static void oc_ctx_drop(Context *w) {
    delete w;
  }
  // run a callback the ObjectCacher completed, see oc_lock above
  void oc_defer(Context *c, int r);
  // wraps the ObjectCacher's OSD read/write completions (ObjecterWriteback)
  class C_OCAsync : public Context {
  public:
    C_OCAsync(Client *c, OCShard *sh, Context *fin)
      : client(c), shard(sh), fin(fin) {}
    void finish(int r) override;
  private:
    Client *client;
    OCShard *shard;
    Context *fin;
  };

  std::map<snapid_t, int> ll_snap_ref;

  InodeRef               root = nullptr;
  map<Inode*, InodeRef>  root_parents;
  Inode*                 root_ancestor = nullptr;
  LRU                    lru;    // lru list of Dentry's in our local metadata cache.

  InodeRef cwd;

  std::unique_ptr<Filer>             filer;

  Messenger *messenger;
  MonClient *monclient;
  Objecter  *objecter;

  client_t whoami;


  /* The state migration mechanism */
  enum _state {
    /* For the initialize_state */
    CLIENT_NEW, // The initial state for the initialize_state or after Client::shutdown()
    CLIENT_INITIALIZING, // At the beginning of the Client::init()
    CLIENT_INITIALIZED, // At the end of CLient::init()

    /* For the mount_state */
    CLIENT_UNMOUNTED, // The initial state for the mount_state or after unmounted
    CLIENT_MOUNTING, // At the beginning of Client::mount()
    CLIENT_MOUNTED, // At the end of Client::mount()
    CLIENT_UNMOUNTING, // At the beginning of the Client::_unmout()
  };

  typedef enum _state state_t;
  using RWRef_t = RWRef<state_t>;

  struct mount_state_t : public RWRefState<state_t> {
    public:
      bool is_valid_state(state_t state) const override {
        switch (state) {
	  case Client::CLIENT_MOUNTING:
	  case Client::CLIENT_MOUNTED:
	  case Client::CLIENT_UNMOUNTING:
	  case Client::CLIENT_UNMOUNTED:
            return true;
          default:
            return false;
        }
      }

      int check_reader_state(state_t require) const override {
        if (require == Client::CLIENT_MOUNTING &&
            (state == Client::CLIENT_MOUNTING || state == Client::CLIENT_MOUNTED))
          return true;
        else
          return false;
      }

      /* The state migration check */
      int check_writer_state(state_t require) const override {
        if (require == Client::CLIENT_MOUNTING &&
            state == Client::CLIENT_UNMOUNTED)
          return true;
	else if (require == Client::CLIENT_MOUNTED &&
            state == Client::CLIENT_MOUNTING)
          return true;
	else if (require == Client::CLIENT_UNMOUNTING &&
            state == Client::CLIENT_MOUNTED)
          return true;
	else if (require == Client::CLIENT_UNMOUNTED &&
            state == Client::CLIENT_UNMOUNTING)
          return true;
        else
          return false;
      }

      mount_state_t(state_t state, const char *lockname, uint64_t reader_cnt=0)
        : RWRefState (state, lockname, reader_cnt) {}
      ~mount_state_t() {}
  };

  struct initialize_state_t : public RWRefState<state_t> {
    public:
      bool is_valid_state(state_t state) const override {
        switch (state) {
	  case Client::CLIENT_NEW:
          case Client::CLIENT_INITIALIZING:
	  case Client::CLIENT_INITIALIZED:
            return true;
          default:
            return false;
        }
      }

      int check_reader_state(state_t require) const override {
        if (require == Client::CLIENT_INITIALIZED &&
            state >= Client::CLIENT_INITIALIZED)
          return true;
        else
          return false;
      }

      /* The state migration check */
      int check_writer_state(state_t require) const override {
        if (require == Client::CLIENT_INITIALIZING &&
            (state == Client::CLIENT_NEW))
          return true;
	else if (require == Client::CLIENT_INITIALIZED &&
            (state == Client::CLIENT_INITIALIZING))
          return true;
	else if (require == Client::CLIENT_NEW &&
            (state == Client::CLIENT_INITIALIZED))
          return true;
        else
          return false;
      }

      initialize_state_t(state_t state, const char *lockname, uint64_t reader_cnt=0)
        : RWRefState (state, lockname, reader_cnt) {}
      ~initialize_state_t() {}
  };

  // client_trace is written: the calls take the slow paths, which do it.
  // Next to mount_state, which every call looks at too.
  std::atomic<bool> trace_calls = false;
  struct mount_state_t mount_state;
  struct initialize_state_t initialize_state;

  int get_injected_write_delay_secs() const {
    return injected_write_delay_secs;
  }

private:
  class C_Read_Finisher : public Context {
  public:
    bool iofinished;
    void finish_io(int r);

    C_Read_Finisher(Client *clnt, Context *onfinish, Context *iofinish,
                    bool is_read_async, int have_caps, bool movepos,
                    Fh *f, Inode *in, uint64_t fpos,
                    int64_t offset, uint64_t size)
      : clnt(clnt), onfinish(onfinish), iofinish(iofinish),
        is_read_async(is_read_async), have_caps(have_caps), f(f), in(in),
        start(mono_clock_now()), fpos(fpos), offset(offset), size(size), movepos(movepos) {
      iofinished = false;
    }

    void finish(int r) override {
      // We need to override finish, but have nothing to do.
    }

  private:
    Client *clnt;
    Context *onfinish;
    Context *iofinish;
    bool is_read_async;
    int have_caps;
    Fh *f;
    Inode *in;
    utime_t start;
    uint64_t fpos;
    int64_t offset;
    uint64_t size;
    bool movepos;
  };

  struct CRF_iofinish : public Context {
    Client::C_Read_Finisher *CRF;

    CRF_iofinish()
      : CRF(nullptr) {}

    void finish(int r) override {
      CRF->finish_io(r);
    }
  };

  class C_Read_Sync_NonBlocking : public Context {
  // When operating in non-blocking mode, what used to be done by _read_sync
  // still needs to be handled, but it needs to be handled without blocking
  // while still following the semantics. Note that _read_sync is actually
  // asynchronous. it just uses condition variables to wait. Now instead, we use
  // this Context class to synchronize the steps.
  //
  // The steps will be accomplished by complete/finish being called to complete
  // each step, with complete only releasing this object once all is finally
  // complete.
  public:
    client_t const whoami;
    C_Read_Sync_NonBlocking(Client *clnt, Context *onfinish, Fh *f, Inode *in,
                            uint64_t fpos, uint64_t off, uint64_t len,
                            bufferlist *bl, Filer *filer, int have_caps)
      : clnt(clnt), onfinish(onfinish), f(f), in(in), off(off), len(len), bl(bl),
        filer(filer), have_caps(have_caps), start_time(mono_clock_now())
    {
      left = len;
      wanted = len;
      read = 0;
      pos = off;
      fini = false;
    }

    void start();
#if defined(__linux__)
    FSCryptFDataDencRef fscrypt_denc;
#endif
  private:
    Client *clnt;
    Context *onfinish;
    Fh *f;
    Inode *in;
    uint64_t off;
    uint64_t len;
    uint64_t read_start;
    uint64_t read_len;
    int left;
    int wanted;
    bufferlist *bl;
    bufferlist tbl;
    Filer *filer;
    int have_caps;
    utime_t start_time;
    int read;
    uint64_t pos;
    bool fini;

    void retry();
    void finish(int r) override;

    void complete(int r) override
    {
      finish(r);
      if (fini)
        delete this;
    }
  };

  class C_Read_Async_Finisher : public Context {
  public:
    C_Read_Async_Finisher(Client *clnt, Context *onfinish, Fh *f, Inode *in,
                          bufferlist *bl,
                          uint64_t fpos, uint64_t off, uint64_t len,
#if defined(__linux__)
                          FSCryptFDataDencRef denc,
#endif
     			  uint64_t read_start,
                          uint64_t read_len)
      : clnt(clnt), onfinish(onfinish), f(f), in(in), bl(bl), off(off), len(len),
        start_time(mono_clock_now()), 
#if defined(__linux__)
	denc(denc), 
#endif
	read_start(read_start), read_len(read_len) {}

  private:
    Client *clnt;
    Context *onfinish;
    Fh *f;
    Inode *in;
    bufferlist *bl;
    uint64_t off;
    uint64_t len;
    utime_t start_time;

#if defined(__linux__)
    FSCryptFDataDencRef denc;
#endif
    uint64_t read_start;
    uint64_t read_len;

    void finish(int r) override;
  };

  // A wrapper callback which takes the 'client_lock' and finishes the context.
  // One of the usecase is the filer->write_trunc which doesn't hold client_lock
  // in the call back passed. So, use this wrapper in such cases.
  class C_Lock_Client_Finisher : public Context {
  public:
    C_Lock_Client_Finisher(Client *clnt, Context *onfinish)
      : clnt(clnt), onfinish(onfinish) {}

  private:
    Client *clnt;
    Context *onfinish;

    void finish(int r) override;
  };

  struct aio_collection {
    ceph::mutex lock = ceph::make_mutex("Client::aio_collection");

    aio_collection() {}

    struct aio_status {
      int r = 0;
      bool complete{false};
    };

    int num_complete = 0;
    int total = 0;

    int retcode = 0;

    std::vector<aio_status> status;

    int add_io() {
      std::unique_lock l{lock};
      int old_total = total++;
      status.resize(total);

      return old_total;
    }

    bool is_complete() {
      std::unique_lock l{lock};
      return num_complete == total;
    }

    int finish_io(int id, int r) {
      std::unique_lock l{lock};
      status[id].r = r;
      status[id].complete = true;

      ++num_complete;

      if (r < 0 && retcode == 0) {
        retcode = r;
      }

      return r;
    }

    int get_retcode() {
      std::unique_lock l{lock};
      return retcode;
    }
  };

  template<typename T>
  struct iofinish_method_ctx {
    struct _Ctx : Context {
      iofinish_method_ctx *ioc;

      _Ctx(iofinish_method_ctx *_ioc) : ioc(_ioc) {}

      void finish(int r) override {
        ioc->finish(r);
      }
    };

    std::unique_ptr<_Ctx> _ctx;

    T& t;
    void (T::*call)(int);
    ceph::mutex lock = ceph::make_mutex("Client::iofinish_method_ctx");
    ceph::condition_variable cond;
    bool done{false};
    bool canceled{false};

    aio_collection *aioc;
    int io_id;

    iofinish_method_ctx(T& _t, void (T::*_call)(int), aio_collection *_aioc)
      : t(_t),
        call(_call),
        aioc(_aioc) {
      _ctx.reset(new _Ctx(this));

      if (aioc) {
        io_id = aioc->add_io();
      }
    }

    Context *ctx() { return _ctx.get(); }

    void wait() {
      std::unique_lock l{lock};
      while (!done) {
        cond.wait(l);
      }
    }

    Context *release() {
      auto ctx = _ctx.release();
      _ctx.reset();
      return ctx;
    }

    void cancel(int r) {
      std::unique_lock l{lock};
      canceled = true;
      done = true;
      if (aioc) {
        aioc->finish_io(io_id, r);
      }
    }

    void finish(int r) {
      std::unique_lock l{lock};
      if (!canceled) {
        /* avoid any callback when canceled, calling object might have been destroyed */
        if (aioc) {
          aioc->finish_io(io_id, r);
        }
        (t.*(call))(r);
      }
      done = true;
      cond.notify_all();
    }
  };

  struct CWF_iofinish;

  class WriteEncMgr : public RefCountedObject {
  protected:
    Client *clnt;
    client_t const whoami;

    CephContext *cct;
#if defined(__linux__)
    FSCrypt *fscrypt;
#endif
    ceph::mutex lock = ceph::make_mutex("Client::WriteEncMgr");

    Fh *f;
    Inode *in;

    Context *iofinish{nullptr};

    int64_t offset;
    uint64_t size;

    bufferlist bl;
    bufferlist encbl;
    bufferlist *pbl;

    bool async;

#if defined(__linux__)
    FSCryptFDataDencRef denc;
#endif
    uint64_t start_block;
    uint64_t start_block_ofs;
    uint64_t ofs_in_start_block;
    uint64_t end_block;
    uint64_t end_block_ofs;
    uint64_t ofs_in_end_block;

    uint64_t endoff;

    bool need_read_start{false};
    bool need_read_end{false};

    int read_start_size;

    bufferlist startbl;
    bufferlist endbl;

    aio_collection aioc;

    bool is_ready_to_finish{false};
    bool is_finished{false};

    std::unique_ptr<iofinish_method_ctx<WriteEncMgr> > finish_read_start_ctx;
    std::unique_ptr<iofinish_method_ctx<WriteEncMgr> > finish_read_end_ctx;

    bool try_finish(int r) {
      if (is_finished) {
        return true;
      }

      if (!is_ready_to_finish) {
        return false;
      }

      is_finished = do_try_finish(r);

      return is_finished;
    }

    int read(uint64_t off, uint64_t len, bufferlist *bl, iofinish_method_ctx<WriteEncMgr> *ioctx);

  protected:
    virtual int do_write() = 0;
    virtual void update_write_params() = 0;

  public:
    WriteEncMgr(Client *clnt,
                Fh *f, int64_t offset, uint64_t size,
                bufferlist& bl,
                bool async);
    virtual ~WriteEncMgr();

    int init();

    void get_write_params(int64_t *poffset, uint64_t *psize, bufferlist **ppbl) const {
      *poffset = offset;
      *psize = size;
      *ppbl = pbl;
    }

    bool encrypted() const {
#if defined(__linux__)
      return !!denc;
#else
      return 0;
#endif
    }

    int read_modify_write(Context *iofinish);

    void finish_read_start_cb(int r) {
      finish_read_start(r);
      put();
    }
    void finish_read_end_cb(int r) {
      finish_read_end(r);
      put();
    }
    void finish_read_start(int r);
    void finish_read_end(int r);
    bool do_try_finish(int r);

    int64_t get_ofs() { return offset; }
    uint64_t get_size() { return size; }
    utime_t start;
  };

  class WriteEncMgr_Buffered : public WriteEncMgr {
  public:
    WriteEncMgr_Buffered(Client *clnt,
                         Fh *f, int64_t offset, uint64_t size,
                         bufferlist& bl,
                         bool async) : WriteEncMgr(clnt, f, offset, size, bl, async) {}

    void update_write_params() override;
    int do_write() override;
  };

  class WriteEncMgr_NotBuffered : public WriteEncMgr {
  public:
    WriteEncMgr_NotBuffered(Client *clnt,
                         Fh *f, int64_t offset, uint64_t size,
                         bufferlist& bl,
                         bool async) : WriteEncMgr(clnt, f, offset, size, bl, async) {}

    void update_write_params() override {}
    int do_write() override;
  };

  class C_Write_Finisher : public Context {
  public:
    void finish_io(int r);
    void finish_onuninline(int r);
    void finish_fsync(int r);

    C_Write_Finisher(Client *clnt, Context *onfinish, bool dont_need_uninline,
                     bool is_file_write, Fh *f, Inode *in,
                     uint64_t fpos, int64_t req_ofs, uint64_t req_size,
                     int64_t offset, uint64_t size,
                     bool do_fsync, bool syncdataonly,
                     bool encrypted)
      : clnt(clnt), onfinish(onfinish),
        is_file_write(is_file_write), start(mono_clock_now()), f(f), in(in), fpos(fpos),
        req_ofs(req_ofs), req_size(req_size),
        offset(offset), size(size), syncdataonly(syncdataonly),
        encrypted(encrypted) {
      iofinished_r = 0;
      onuninlinefinished_r = 0;
      fsync_r = 0;
      iofinished = false;
      onuninlinefinished = dont_need_uninline;
      fsync_finished = !do_fsync;
    }

    void finish(int r) override {
      // We need to override finish, but have nothing to do.
    }

    void update_write_params(int64_t _ofs, uint64_t _size) {
      offset = _ofs;
      size = _size;
    }

  private:
    Client *clnt;
    Context *onfinish;
    bool is_file_write;
    utime_t start;
    Fh *f;
    Inode *in;
    uint64_t fpos;
    int64_t req_ofs;
    uint64_t req_size;
    int64_t offset;
    uint64_t size;
    bool syncdataonly;
    bool encrypted;
    int64_t iofinished_r;
    int64_t onuninlinefinished_r;
    int64_t fsync_r;
    bool iofinished;
    bool onuninlinefinished;
    bool fsync_finished;
    bool try_complete();
  };

  struct CWF_iofinish : public Context {
    C_Write_Finisher *CWF;

    CWF_iofinish()
      : CWF(nullptr) {}

    void finish(int r) override {
      CWF->finish_io(r);
    }
  };

  struct CWF_fsync_finish : public Context {
    C_Write_Finisher *CWF;

    CWF_fsync_finish(C_Write_Finisher *CWF)
      : CWF(CWF) {}

    void finish(int r) override {
      CWF->finish_fsync(r);
    }
  };

  struct C_nonblocking_fsync_state {
    Client *clnt;

    // nonblocking_fsync parms
    Inode *in;
    bool syncdataonly;
    Context *onfinish;

    // were local variables
    ceph_tid_t flush_tid;
    InodeRef tmp_ref;
    utime_t start;
    MetaRequest *req;

    // we need to keep track of where we are
    int progress;
    bool flush_wait;
    bool flush_completed;
    int result;
    bool waitfor_safe;

    C_nonblocking_fsync_state(Client *clnt, Inode *in, bool syncdataonly, Context *onfinish)
      : clnt(clnt), in(in), syncdataonly(syncdataonly), onfinish(onfinish) {
      flush_tid = 0;
      start = mono_clock_now();
      progress = 0;
      flush_wait = false;
      flush_completed = false;
      result = 0;
      waitfor_safe = false;
    }

    void advance();

    void complete_flush(int r);
  };

  struct C_nonblocking_fsync_state_advancer : Context {
    Client *clnt;
    Client::C_nonblocking_fsync_state *state;

    C_nonblocking_fsync_state_advancer(Client *clnt, Client::C_nonblocking_fsync_state *state)
      : clnt(clnt), state(state) {
    }

    void finish(int r) override;
  };

  struct C_nonblocking_fsync_flush_finisher : Context {
    Client *clnt;
    Client::C_nonblocking_fsync_state *state;

    C_nonblocking_fsync_flush_finisher(Client *clnt, Client::C_nonblocking_fsync_state *state)
      : clnt(clnt), state(state) {
    }

    void finish(int r) override {
      ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
      state->complete_flush(r);
    }
  };

  struct C_Readahead : public Context {
    C_Readahead(Client *c, Fh *f);
    ~C_Readahead() override;
    void finish(int r) override;

    Client *client;
    Fh *f;
    utime_t start_time = 0;
  };

  /*
   * These define virtual xattrs exposing the recursive directory
   * statistics and layout metadata.
   */
  struct VXattr {
    const std::string name;
    size_t (Client::*getxattr_cb)(Inode *in, char *val, size_t size);
    int (Client::*setxattr_cb)(Inode *in, const void *val, size_t size,
			       const UserPerm& perms);
    bool readonly;
    bool (Client::*exists_cb)(Inode *in);
    unsigned int flags;
  };

  enum {
    NO_ACL = 0,
    POSIX_ACL,
  };

  enum {
    CLIENT_MAY_EXEC = 1,
    CLIENT_MAY_WRITE = 2,
    CLIENT_MAY_READ = 4,
  };

  typedef std::function<void(dir_result_t*, MetaRequest*, InodeRef&, frag_t)> fill_readdir_args_cb_t;

  std::unique_ptr<CephContext, std::function<void(CephContext*)>> cct_deleter;

  /* Flags for VXattr */
  static const unsigned VXATTR_RSTAT = 0x1;
  static const unsigned VXATTR_DIRSTAT = 0x2;
  static const unsigned VXATTR_ALTNAME = 0x4;

  static const VXattr _dir_vxattrs[];
  static const VXattr _file_vxattrs[];
  static const VXattr _common_vxattrs[];


  bool is_reserved_vino(vinodeno_t &vino);

  void fill_dirent(struct dirent *de, const char *name, int type, uint64_t ino, loff_t next_off);

  int _opendir(Inode *in, dir_result_t **dirpp, const UserPerm& perms, int fd = -1);
  void _readdir_drop_dirp_buffer(dir_result_t *dirp);
  bool _readdir_have_frag(dir_result_t *dirp);
  void _readdir_next_frag(dir_result_t *dirp);
  void _readdir_rechoose_frag(dir_result_t *dirp);
  int _readdir_get_frag(int op, dir_result_t *dirp,
    fill_readdir_args_cb_t fill_req_cb);
  int _readdir_cache_cb(dir_result_t *dirp, add_dirent_cb_t cb, void *p, int caps, bool getref);
  int _readdir_r_cb(int op,
    dir_result_t* d,
    add_dirent_cb_t cb,
    fill_readdir_args_cb_t fill_cb,
    void* p,
    unsigned want,
    unsigned flags,
    bool getref,
    bool bypass_cache);

  void _closedir(dir_result_t *dirp);

  // other helpers
  void _fragmap_remove_non_leaves(Inode *in);
  void _fragmap_remove_stopped_mds(Inode *in, mds_rank_t mds);

  void _ll_get(Inode *in);
  int _ll_put(Inode *in, uint64_t num);
  void _ll_drop_pins();

  Fh *_create_fh(Inode *in, int flags, int cmode, const UserPerm& perms);
  int _release_fh(Fh *fh);
  void _put_fh(Fh *fh);

  std::pair<int, bool> _do_remount(bool retry_on_error);

  int _read_sync(Fh *f, uint64_t off, uint64_t len, bufferlist *bl, bool *checkeof);
  int _read_async(Fh *f, uint64_t off, uint64_t len, bufferlist *bl,
                  Context *onfinish);

  bool _dentry_valid(const Dentry *dn);

  // internal interface
  //   call these with client_lock held!
  int _do_lookup(const InodeRef& dir, const std::string& name, int mask, InodeRef *target,
		 const UserPerm& perms);

  int _lookup(const InodeRef& dir, const std::string& name, std::string& alternate_name,
              int mask, InodeRef *target, const UserPerm& perm, bool is_rename=false);

  int _link(Inode *diri_from, const char* path_from, Inode* diri_to, const char* path_to, const UserPerm& perm, std::string alternate_name);
  int _unlink(Inode *dir, const char *name, const UserPerm& perm);
#if defined(__linux__)
  int get_keyhandler(FSCryptContextRef fscrypt_ctx, FSCryptKeyHandlerRef& kh);
  bool is_inode_locked(const InodeRef& to_check);
#endif
  int _rename(Inode *olddir, const char *oname, Inode *ndir, const char *nname, const UserPerm& perm, std::string alternate_name);
  int _mkdir(const walk_dentry_result& wdr, mode_t mode, const UserPerm& perm,
	     InodeRef *inp = 0, const std::map<std::string, std::string> &metadata={},
             std::string alternate_name="", FSCrypt_Options={});
  int _rmdir(Inode *dir, const char *name, const UserPerm& perms, bool check_perms=true);
  int _symlink(Inode *dir, const char *name, const char *target,
	       const UserPerm& perms, std::string alternate_name, InodeRef *inp = 0, FSCrypt_Options fscrypt_options = {});
  int _mknod(Inode *dir, const char *name, mode_t mode, dev_t rdev,
	     const UserPerm& perms, InodeRef *inp = 0);
  bool has_absolute_path(const InodeRef& in);
  bool make_absolute_path_string(const InodeRef& in, std::string& path);
  int _do_setattr(Inode *in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms, InodeRef *inp,
		  std::vector<uint8_t>* aux=nullptr);
  void stat_to_statx(struct stat *st, struct ceph_statx *stx);
  int __setattrx(Inode *in, struct ceph_statx *stx, int mask,
		 const UserPerm& perms, InodeRef *inp = 0);
  int _setattrx(const InodeRef &in, struct ceph_statx *stx, int mask,
		const UserPerm& perms);
  int _setattr(const InodeRef &in, struct stat *attr, int mask,
	       const UserPerm& perms);
  int _ll_setattrx(Inode *in, struct ceph_statx *stx, int mask,
		   const UserPerm& perms, InodeRef *inp = 0);
  int _getattr(const InodeRef& in, int mask, const UserPerm& perms, bool force=false);
  int _readlink(const InodeRef& diri, const char* relpath, char *buf, size_t size, const UserPerm& perms);
  int _getxattr(Inode *in, const char *name, void *value, size_t len,
		const UserPerm& perms, Dentry *dn=nullptr);
  int _getxattr(const InodeRef &in, const char *name, void *value, size_t len,
		const UserPerm& perms);
  int _getvxattr(Inode *in, const UserPerm& perms, const char *attr_name,
                 ssize_t size, void *value, mds_rank_t rank);
  int _listxattr(Inode *in, char *names, size_t len, const UserPerm& perms);
  int _do_setxattr(Inode *in, const char *name, const void *value, size_t len,
		   int flags, const UserPerm& perms, Dentry *dn=nullptr);
  int _setxattr(const InodeRef &in, const char *name, const void *value, size_t len,
		int flags, const UserPerm& perms, Dentry *dn=nullptr);
  int _setxattr_check_data_pool(std::string& name, std::string& value, const OSDMap *osdmap);
  void _setxattr_maybe_wait_for_osdmap(const char *name, const void *value, size_t len);
  int _removexattr(Inode *in, const char *nm, const UserPerm& perms);
  int _open(const InodeRef& in, int flags, mode_t mode, Fh **fhp,
	    const UserPerm& perms);
  int _renew_caps(Inode *in);
  int _create(const walk_dentry_result& wdr, int flags, mode_t mode, InodeRef *inp,
	      Fh **fhp, int stripe_unit, int stripe_count, int object_size,
	      const char *data_pool, bool *created, const UserPerm &perms,
              std::string alternate_name, FSCrypt_Options fscrypt_options={});

  loff_t _lseek(Fh *fh, loff_t offset, int whence);
  int64_t _read(Fh *fh, int64_t offset, uint64_t size, bufferlist *bl,
  		Context *onfinish = nullptr, bool read_for_write = false);
  void do_readahead(Fh *f, Inode *in, uint64_t off, uint64_t len);
  void start_readahead(Fh *f, Inode *in,
                       const std::pair<uint64_t, uint64_t>& readahead_extent);
  int64_t _write_success(Fh *fh, utime_t start, uint64_t fpos,
                         int64_t request_offset, uint64_t request_size,
                         int64_t offset, uint64_t size, Inode *in,
                         bool encrypted);
  int64_t _write(Fh *fh, int64_t offset, uint64_t size, bufferlist bl,
          Context *onfinish = nullptr, bool do_fsync = false,
          bool syncdataonly = false);
  int64_t _preadv_pwritev_locked(Fh *fh, const struct iovec *iov,
                                 int iovcnt, int64_t offset,
                                 bool write, bool clamp_to_int,
                                 Context *onfinish = nullptr,
                                 bufferlist *blp = nullptr,
                                 bool do_fsync = false, bool syncdataonly = false,
                                 bufferlist *wdata = nullptr);
  static size_t iov_to_bufferlist(const struct iovec *iov, int iovcnt,
                                  size_t limit, bufferlist *data);
  void clamp_write_bufferlist(Inode *in, bufferlist *data);
  int _preadv_pwritev(int fd, const struct iovec *iov, int iovcnt,
                      int64_t offset, bool write, Context *onfinish = nullptr,
                      bufferlist *blp = nullptr);
  int _flush(Fh *fh);

  int _fsync(Fh *fh, bool syncdataonly);
  int _fsync(Inode *in, bool syncdataonly);
  int _sync_fs();
  int clear_suid_sgid(Inode *in, const UserPerm& perms, bool defer=false);
  int _fallocate(Fh *fh, int mode, int64_t offset, int64_t length);
  int _getlk(Fh *fh, struct flock *fl, uint64_t owner);
  int _setlk(Fh *fh, struct flock *fl, uint64_t owner, int sleep);
  int _flock(Fh *fh, int cmd, uint64_t owner);
  int _lazyio(Fh *fh, int enable);

  Dentry *get_or_create(Inode *dir, const std::string& name);

  int _is_empty_directory(Inode *in, const UserPerm& perms);

  int xattr_permission(Inode *in, const char *name, unsigned want,
		       const UserPerm& perms);
  int may_setattr(const InodeRef& in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms);
  int may_open(const InodeRef& in, int flags, const UserPerm& perms);
  int may_lookup(const InodeRef& dir, const UserPerm& perms);
  int may_create(const InodeRef& dir, const UserPerm& perms);
  int may_delete(const walk_dentry_result& wdr, const UserPerm& perms, bool check_perms=true);
  int may_hardlink(const InodeRef& in, const UserPerm& perms);

  int _getattr_for_perm(const InodeRef& in, const UserPerm& perms);

  vinodeno_t _get_vino(Inode *in);

  bool _vxattrcb_fscrypt_auth_exists(Inode *in);
  size_t _vxattrcb_fscrypt_auth(Inode *in, char *val, size_t size);
  int _vxattrcb_fscrypt_auth_set(Inode *in, const void *val, size_t size, const UserPerm& perms);
  bool _vxattrcb_fscrypt_file_exists(Inode *in);
  size_t _vxattrcb_fscrypt_file(Inode *in, char *val, size_t size);
  int _vxattrcb_fscrypt_file_set(Inode *in, const void *val, size_t size, const UserPerm& perms);
  bool _vxattrcb_quota_exists(Inode *in);
  size_t _vxattrcb_quota(Inode *in, char *val, size_t size);
  size_t _vxattrcb_quota_max_bytes(Inode *in, char *val, size_t size);
  size_t _vxattrcb_quota_max_files(Inode *in, char *val, size_t size);

  bool _vxattrcb_layout_exists(Inode *in);
  size_t _vxattrcb_layout(Inode *in, char *val, size_t size);
  size_t _vxattrcb_layout_stripe_unit(Inode *in, char *val, size_t size);
  size_t _vxattrcb_layout_stripe_count(Inode *in, char *val, size_t size);
  size_t _vxattrcb_layout_object_size(Inode *in, char *val, size_t size);
  size_t _vxattrcb_layout_pool(Inode *in, char *val, size_t size);
  size_t _vxattrcb_layout_pool_namespace(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_entries(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_files(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_subdirs(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rentries(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rfiles(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rsubdirs(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rsnaps(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rbytes(Inode *in, char *val, size_t size);
  size_t _vxattrcb_dir_rctime(Inode *in, char *val, size_t size);

  bool _vxattrcb_dir_pin_exists(Inode *in);
  size_t _vxattrcb_dir_pin(Inode *in, char *val, size_t size);

  bool _vxattrcb_snap_btime_exists(Inode *in);
  size_t _vxattrcb_snap_btime(Inode *in, char *val, size_t size);

  size_t _vxattrcb_caps(Inode *in, char *val, size_t size);

  bool _vxattrcb_mirror_info_exists(Inode *in);
  size_t _vxattrcb_mirror_info(Inode *in, char *val, size_t size);

  int _set_alternate_name(Inode *in, const void *val, size_t size,
			  const UserPerm& perms, Dentry *dn);
  int _get_alternate_name(Inode *in, Dentry *dn, char *buf, int buflen);

  size_t _vxattrcb_cluster_fsid(Inode *in, char *val, size_t size);
  size_t _vxattrcb_client_id(Inode *in, char *val, size_t size);

  static const VXattr *_get_vxattrs(Inode *in);
  static const VXattr *_match_vxattr(Inode *in, const char *name);

  int _do_filelock(Inode *in, Fh *fh, int lock_type, int op, int sleep,
		   struct flock *fl, uint64_t owner, bool removing=false);
  int _interrupt_filelock(MetaRequest *req);
  void _encode_filelocks(Inode *in, bufferlist& bl);
  void _release_filelocks(Fh *fh);
  void _update_lock_state(struct flock *fl, uint64_t owner, ceph_lock_state_t *lock_state);

  int _posix_acl_create(const InodeRef& dir, mode_t *mode, bufferlist& xattrs_bl,
			const UserPerm& perms);
  int _posix_acl_chmod(const InodeRef& in, mode_t mode, const UserPerm& perms);
  int _posix_acl_permission(const InodeRef& in, const UserPerm& perms, unsigned want);

  mds_rank_t _get_random_up_mds() const;

  int _ll_getattr(Inode *in, int caps, const UserPerm& perms);
  int _lookup_parent(Inode *in, const UserPerm& perms, Inode **parent=NULL);
  int _lookup_name(Inode *in, Inode *parent, const UserPerm& perms);
  int _lookup_vino(vinodeno_t ino, const UserPerm& perms, Inode **inode=NULL);
  bool _ll_forget(Inode *in, uint64_t count);

  int _statfs(Inode *in, struct statvfs *stbuf, const UserPerm& perms);

  void collect_and_send_metrics();
  void collect_and_send_global_metrics();

  void update_io_stat_metadata(utime_t latency);
  void update_io_stat_read(utime_t latency);
  void update_io_stat_write(utime_t latency);

  bool should_check_perms() const {
    return (is_fuse && !fuse_default_permissions) || (!is_fuse && client_permissions);
  }

  uint32_t deleg_timeout = 0;
  // set (for good) once a delegation was asked for: the open and close
  // fast paths, which do not break or return delegations, stop then
  std::atomic<bool> deleg_used = false;

  client_switch_interrupt_callback_t switch_interrupt_cb = nullptr;
  client_remount_callback_t remount_cb = nullptr;
  client_ino_callback_t ino_invalidate_cb = nullptr;
  client_dentry_callback_t dentry_invalidate_cb = nullptr;
  client_umask_callback_t umask_cb = nullptr;
  client_ino_release_t ino_release_cb = nullptr;
  void *callback_handle = nullptr;
  bool can_invalidate_dentries = false;

  Finisher async_ino_invalidator;
  Finisher async_dentry_invalidator;
  Finisher interrupt_finisher;
  Finisher remount_finisher;
  Finisher async_ino_releasor;
  Finisher objecter_finisher;
  // Completes the OSD reads of non-blocking sync reads
  // (C_Read_Sync_NonBlocking), which may wait for an MDS reply.
  Finisher nonblocking_read_finisher;
  // runs the Client callbacks the ObjectCacher completes outside of an
  // OCScope (see oc_lock), under client_lock; not objecter_finisher, as
  // such a callback may wait for an OSD completion (e.g. an fsync write)
  Finisher oc_finisher;

  ceph::coarse_mono_time last_cap_renew;

  CommandHook m_command_hook;

  int user_id, group_id;
  int acl_type = NO_ACL;

  epoch_t cap_epoch_barrier = 0;

  // mds sessions
  map<mds_rank_t, MetaSessionRef> mds_sessions;  // mds -> push seq
  std::set<mds_rank_t> mds_ranks_closing;  // mds ranks currently tearing down sessions
  std::list<ceph::condition_variable*> waiting_for_mdsmap;

  // FSMap, for when using mds_command
  std::list<ceph::condition_variable*> waiting_for_fsmap;
  std::unique_ptr<FSMap> fsmap;
  std::unique_ptr<FSMapUser> fsmap_user;

protected:
  // This mutex only protects command_table
  ceph::mutex command_lock = ceph::make_mutex("Client::command_lock");
  // MDS command state
  CommandTable<MDSCommandOp> command_table;

private:
  bool _use_faked_inos;

  // Cluster fsid
  fs_cluster_id_t fscid;

  // subvolume metrics tracker
  std::unique_ptr<SubvolumeMetricTracker> subvolume_tracker = nullptr;

  // file handles, etc.
  interval_set<int> free_fd_set;  // unused fds
  std::unordered_map<int, Fh*> fd_map;
  // The Fhs handed out by the ll_ API and not closed yet, in stripes by
  // address, each under its own lock, a leaf lock, so the data path can
  // check an Fh without client_lock, and threads checking different Fhs
  // do not share one lock's cache line.  A stripe changes on open/close
  // only; the checks take it shared.  A stripe's lock is held for a set
  // lookup or change only, and taken on every open and close and every
  // data-path call: a reader-writer lock of one word, which costs readers
  // one atomic add and writers one compare-and-swap, where a pthread
  // rwlock cost a library call and several atomics each way.  It spins a
  // little and then sleeps on the word.
  class FhStripeLock {
  public:
    void lock() {
      for (unsigned n = 0; ; n++) {
        uint32_t e = 0;
        if (s.compare_exchange_weak(e, WRITER, std::memory_order_acquire,
                                    std::memory_order_relaxed))
          return;
        if (n < SPINS)
          pause();
        else
          sleep([](uint32_t v) { return v != 0; });
      }
    }
    void unlock() {
      s.fetch_sub(WRITER, std::memory_order_seq_cst);
      wake();
    }
    void lock_shared() {
      for (unsigned n = 0; ; n++) {
        if (!(s.fetch_add(READER, std::memory_order_acquire) & WRITER))
          return;
        s.fetch_sub(READER, std::memory_order_relaxed);
        if (n < SPINS)
          pause();
        else
          sleep([](uint32_t v) { return v & WRITER; });
      }
    }
    void unlock_shared() {
      s.fetch_sub(READER, std::memory_order_seq_cst);
      wake();
    }
  private:
    static constexpr uint32_t WRITER = 1, READER = 2;
    // Spin a little, then sleep on the word: with more threads than CPUs
    // the holder may be preempted, and spinning (or yielding) on would
    // burn the CPU it needs (s35: 6.6 ms of CPU per open+close at 1024
    // threads).
    static constexpr unsigned SPINS = 64;
    static void pause() {
#if defined(__x86_64__) || defined(__i386__)
      __builtin_ia32_pause();
#elif defined(__aarch64__)
      asm volatile("yield");
#endif
    }
    // A sleeper counts itself in @waiters before it reads the word, and
    // an unlock changes the word before it reads @waiters (all seq_cst):
    // either the unlock sees the sleeper and wakes it, or the sleeper
    // sees the word changed and does not sleep (wait() compares).
    template <typename Busy>
    void sleep(Busy busy) {
      waiters.fetch_add(1, std::memory_order_seq_cst);
      uint32_t v = s.load(std::memory_order_seq_cst);
      if (busy(v))
        s.wait(v, std::memory_order_relaxed);
      waiters.fetch_sub(1, std::memory_order_relaxed);
    }
    void wake() {
      if (waiters.load(std::memory_order_seq_cst))
        s.notify_all();
    }
    std::atomic<uint32_t> s{0};
    std::atomic<uint32_t> waiters{0};
  };
  struct alignas(64) FhStripe {
    FhStripeLock lock;   // a leaf lock
    std::set<Fh*> fhs;
  };
  ceph::PerCpuSlots<FhStripe> fh_stripes{64};   // not by CPU: by Fh
  // by a hash of the address: the low bits of heap addresses of one size
  // are mostly the same (an allocator's size class), and a thread tends to
  // get back the Fh it just freed, so bits of the address alone would put
  // most Fhs, and each thread's, in a few stripes
  FhStripe& fh_stripe(Fh *f) {
    uint64_t a = reinterpret_cast<uintptr_t>(f);
    return fh_stripes[(a * 0x9e3779b97f4a7c15ull) >> 40];
  }
  void ll_fh_add(Fh *f) {
    auto& st = fh_stripe(f);
    std::scoped_lock l(st.lock);
    st.fhs.insert(f);
  }
  void ll_fh_remove(Fh *f) {
    auto& st = fh_stripe(f);
    std::scoped_lock l(st.lock);
    st.fhs.erase(f);
  }
  std::unordered_set<dir_result_t*> opened_dirs;
  /*
   * Snap contexts are changing: from before a realm publishes its new one
   * until every inode in it has its cap_snap queued.  A buffered write
   * without client_lock that took the new context in between would put
   * its bytes, and those it overwrites in the cache, after the snapshot,
   * which would lose writes done before it.  Set under client_lock.
   * snap_updates is next to fd_gen, with what those writes read.
   */
  struct SnapUpdate {
    Client *client;
    explicit SnapUpdate(Client *c) : client(c) { client->snap_updates++; }
    ~SnapUpdate() { client->snap_updates--; }
  };

  /*
   * The inodes with fw_marking set: writes to them are done (their callers
   * may have returned) and Fw is not dirty yet, as the thread that is to
   * mark it waits for client_lock.  Whoever flushes caps for a sync marks
   * it first.  An inode here stays while client_lock is held.
   */
  ceph::mutex fw_markers_lock = ceph::make_mutex("Client::fw_markers_lock");
  std::set<Inode*> fw_markers;
  void mark_fast_writes_dirty(Inode *in);
  void mark_fast_writes_dirty();

  bool   mount_aborted = false;
  bool   blocklisted = false;

  std::unordered_map<vinodeno_t, Inode*> inode_map;
  std::unordered_map<ino_t, vinodeno_t> faked_ino_map;
  interval_set<ino_t> free_faked_inos;
  ino_t last_used_faked_ino;
  ino_t last_used_faked_root;

  int local_osd = -ENXIO;
  epoch_t local_osd_epoch = 0;

  // mds requests
  ceph_tid_t last_tid = 0;
  ceph_tid_t oldest_tid = 0; // oldest incomplete mds request, excluding setfilelock requests
  map<ceph_tid_t, MetaRequest*> mds_requests;

  // cap flushing
  ceph_tid_t last_flush_tid = 1;

  xlist<Inode*> delayed_list;
  int num_flushing_caps = 0;
  std::unordered_map<inodeno_t, SnapRealm*> snap_realms;
  std::map<std::string, std::string> metadata;

  ceph::coarse_mono_time last_auto_reconnect;
  std::chrono::seconds caps_release_delay, mount_timeout;
  int injected_write_delay_secs;
  // trace generation
  std::ofstream traceout;

  bool fscrypt_as;

  ceph::condition_variable mount_cond, sync_cond;

  std::map<std::pair<int64_t,std::string>, int> pool_perms;
  std::list<ceph::condition_variable*> waiting_for_pool_perm;

  std::list<ceph::condition_variable*> waiting_for_rename;

  uint64_t retries_on_invalidate = 0;

  // state reclaim
  int reclaim_errno = 0;
  epoch_t reclaim_osd_epoch = 0;
  entity_addrvec_t reclaim_target_addrs;

  // dentry lease metrics
  uint64_t dentry_nr = 0;
  uint64_t dlease_hits = 0;
  uint64_t dlease_misses = 0;

  // A counter that threads bump without client_lock, many times a second
  // (every cached getattr and read counts a cap hit): one cache line per
  // slot, picked by CPU, so they do not bounce one line; summed on read.
  class ShardedCounter {
  public:
    void inc() {
      slots.here().v.fetch_add(1, std::memory_order_relaxed);
    }
    // for a count that also goes down (a gauge): one slot alone may wrap
    // below zero, as a thread may go down on another CPU than it went up
    // on; the sum does not
    void dec() {
      slots.here().v.fetch_sub(1, std::memory_order_relaxed);
    }
    uint64_t get() const {
      uint64_t n = 0;
      for (const auto& s : slots)
        n += s.v.load(std::memory_order_relaxed);
      return n;
    }
    // of a gauge: the slots are not read at one instant, so the sum may
    // miss an inc() and see its dec(), and come out below zero
    uint64_t get_gauge() const {
      return std::max<int64_t>(0, (int64_t)get());
    }
    // client_percpu_slots, before anyone counts
    void resize(unsigned want) {
      slots.resize(want);
    }
  private:
    struct alignas(64) Slot {
      std::atomic<uint64_t> v{0};
    };
    // a slot per CPU, so concurrent threads rarely share one
    ceph::PerCpuSlots<Slot> slots{64};
  };

  // The read/write I/O statistics (latency, size): every I/O adds to
  // them, with or without client_lock.  Each adds to the slot of its CPU
  // (a running count, mean and sum of squared deviations, under the
  // slot's spinlock, a leaf lock), so I/O threads do not share one cache
  // line; they are summed for the metrics and, on tick(), for the perf
  // counters.
  struct RunStat {
    uint64_t n = 0;
    double mean = 0, m2 = 0;
    void add(double x) {   // Welford, as calc_average()/calc_sq_sum()
      ++n;
      double d = x - mean;
      mean += d / n;
      m2 += d * (x - mean);
    }
    void merge(const RunStat& o) {   // Chan et al.
      if (!o.n)
        return;
      if (!n) {
        *this = o;
        return;
      }
      uint64_t t = n + o.n;
      double d = o.mean - mean;
      mean += d * o.n / t;
      m2 += o.m2 + d * d * ((double)n * o.n / t);
      n = t;
    }
  };
  struct IoStats {
    RunStat rd_lat, wr_lat;   // ns
    RunStat rd_sz, wr_sz;     // bytes
    uint64_t rd_bytes = 0, wr_bytes = 0;
    // for the perf counters, added to them on tick()
    uint64_t rd_lat_ns = 0, wr_lat_ns = 0;
    uint64_t osdc_hit = 0, osdc_miss = 0;
  };
  struct alignas(64) IoStatSlot {
    ceph::spinlock lock;
    IoStats s;
  };

  /*
   * What the paths without client_lock read on every call, on two cache
   * lines of their own: hardly anything writes them, and a member that
   * some call does write would take its line from all the CPUs that read
   * the others.  The counts are slots elsewhere, here are the pointers.
   */
  alignas(64) std::atomic<uint64_t> fd_gen = 1;
  std::atomic<int> snap_updates{0};   // see SnapUpdate
  // looked up by name on every open and every quota check, which costs a
  // key normalization and a map lookup: kept here, set by the observer
  std::atomic<bool> force_lazyio{false};
  std::atomic<bool> quota_enabled{true};
  // whether no auth cap can deny an access (mds_check_access() would
  // return 0 for every path and mask), which spares open() the path
  std::atomic<bool> cap_auths_allow_all = true;
  ShardedCounter cap_hits;
  ShardedCounter cap_misses;
  ceph::PerCpuSlots<IoStatSlot> io_stat_slots{64};
  ShardedCounter sync_in_flight;
  // every open and close changes them
  ShardedCounter opened_files;
  ShardedCounter opened_inodes;
  // what the Readahead of each Fh saw, see update_io_stat_logger()
  Readahead::Counts readahead_counts;

  IoStatSlot& io_stat_slot() {
    return io_stat_slots.here();
  }
  IoStats get_io_stats();
  void update_io_stat_logger();
  // what update_io_stat_logger() added to the perf counters so far
  alignas(64) IoStats io_stats_logged;
  // a cached read's hit or miss (l_c_osdc_hit/miss), per CPU
  void count_osdc_read(int r) {
    auto& slot = io_stat_slot();
    std::scoped_lock l(slot.lock);
    if (r > 0)
      ++slot.s.osdc_hit;
    else if (r == 0)
      ++slot.s.osdc_miss;
  }

  ceph::spinlock delay_i_lock;
  std::map<Inode*,int> delay_i_release;

  uint64_t nr_metadata_request = 0;
  uint64_t pinned_icaps = 0;

  std::vector<MDSCapAuth> cap_auths;

  feature_bitset_t myfeatures;

  bool is_fuse = false;
  bool client_permissions;
  bool alternate_name_visible;
  bool fuse_default_permissions;
  bool respect_subvolume_snapshot_visibility;

  std::locale m_locale;

};

/**
 * Specialization of Client that manages its own Objecter instance
 * and handles init/shutdown of messenger/monclient
 */
class StandaloneClient : public Client
{
public:
  StandaloneClient(Messenger *m, MonClient *mc, boost::asio::io_context& ictx);

  ~StandaloneClient() override;

  int init() override;
  void shutdown() override;
};

#endif
