// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_INODE_H
#define CEPH_CLIENT_INODE_H

#include <array>
#include <memory>
#include <numeric>

#include "include/compat.h"
#include "include/ceph_assert.h"
#include "include/types.h"
#include "include/xlist.h"

#include "mds/flock.h"
#include "mds/mdstypes.h" // hrm
#include "include/cephfs/types.h"

#include "messages/MClientReply.h"

#include "osdc/ObjectCacher.h"

#include "InodeRef.h"
#include "MetaSession.h"
#include "UserPerm.h"
#include "Delegation.h"

#include "FSCrypt.h"

#ifndef S_ENCRYPTED
#define S_ENCRYPTED (1 << 14)
#endif

class Client;
class Dentry;
class Dir;
struct SnapRealm;
struct Inode;
class MetaRequest;
class filepath;
class Fh;
class FSCrypt;

class Cap {
public:
  Cap() = delete;
  Cap(Inode &i, MetaSession *s) : inode(i),
                                  session(s),
                                  gen(s->cap_gen),
                                  cap_item(this)
  {
    s->caps.push_back(&cap_item);
  }
  ~Cap() {
    cap_item.remove_myself();
  }

  void touch(void) {
    // move to back of LRU
    session->caps.push_back(&cap_item);
  }
  // the data path, which may not reorder session->caps (client_lock), marks
  // the cap instead; trim_caps() gives a marked cap a second chance
  void mark_referenced() {
    // look first: readers of one inode share its cap, do not bounce the
    // cache line when it is marked already
    if (!referenced.load(std::memory_order_relaxed))
      referenced.store(true, std::memory_order_relaxed);
  }

  void dump(Formatter *f) const;

  Inode &inode;
  MetaSession *session;
  uint64_t cap_id = 0;
  unsigned issued = 0;
  unsigned implemented = 0;
  unsigned wanted = 0;   // as known to mds.
  // see mark_referenced(); here, it fills a hole
  std::atomic<bool> referenced = false;
  uint64_t seq = 0;
  uint64_t issue_seq = 0;
  __u32 mseq = 0;  // migration seq
  __u32 gen;
  UserPerm latest_perms;

private:
  /* Note that this Cap will not move (see Inode::caps):
   *
   * Section 23.1.2#8
   * The insert members shall not affect the validity of iterators and
   * references to the container, and the erase members shall invalidate only
   * iterators and references to the erased elements.
   */
  xlist<Cap *>::item cap_item;
};

struct CapSnap {
  //snapid_t follows;  // map key
  InodeRef in;
  SnapContext context;
  int issued = 0, dirty = 0;

  uint64_t size = 0;
  utime_t ctime, btime, mtime, atime;
  version_t time_warp_seq = 0;
  uint64_t change_attr = 0;
  uint32_t   mode = 0;
  uid_t      uid = 0;
  gid_t      gid = 0;
  std::map<std::string,bufferptr> xattrs;
  version_t xattr_version = 0;
  std::vector<uint8_t> fscrypt_auth;
  std::vector<uint8_t> fscrypt_file;

  bufferlist inline_data;
  version_t inline_version = 0;

  bool writing = false, dirty_data = false;
  uint64_t flush_tid = 0;

  explicit CapSnap(Inode *i)
    : in(i)
  {}

  void dump(Formatter *f) const;
};

// inode flags
#define I_COMPLETE		(1 << 0)
#define I_DIR_ORDERED		(1 << 1)
#define I_SNAPDIR_OPEN		(1 << 2)
#define I_KICK_FLUSH		(1 << 3)
#define I_CAP_DROPPED		(1 << 4)
#define I_ERROR_FILELOCK	(1 << 5)

struct Inode : RefCountedObject {
  /*
   * Inode::lock protects the state the file data path (ll_read and
   * friends) uses without Client::client_lock:
   *
   *   caps (and each Cap's issued/implemented), flags,
   *   size, max_size, truncate_seq/truncate_size, layout, pool_perm_ok,
   *   the attributes getattr returns (mode, uid, gid, nlink, rdev, atime,
   *   btime, time_warp_seq, dirstat, rstat), dirty_caps,
   *   inline_version/inline_data, fscrypt_auth/fscrypt_file, and the
   *   waitfor_caps lists
   *     change them under client_lock and lock, read them under either;
   *
   *   mtime, ctime, change_attr
   *     as above, but a buffered write (Client::_write_fast()) stamps
   *     them under lock alone: read them under lock;
   *
   *   cap_refs, fhs
   *     the data path changes them under lock alone: read and change
   *     them under lock only.
   *
   *   open_by_mode
   *     a count crosses zero under client_lock and lock; one that stays
   *     above zero may change under lock alone (Client::_ll_open_fast()):
   *     read whether a count is zero under either, its value under lock.
   *
   * Lock order: Client::client_lock -> Inode::lock -> Client::oc_lock.
   * Never hold two Inode::locks.  The lock is recursive, so the helpers
   * below may take it whether or not the caller holds it: Lock counts the
   * recursion itself, over a plain mutex (which lockdep tracks).  Debug
   * builds (CEPH_DEBUG_MUTEX) also track the Inode::lock each thread holds
   * and check both rules on the first acquisition; release builds keep no
   * per-thread state, which the data path would pay for on every call.
   *
   * Readers that only look (getattr from the caps) may share it
   * (std::shared_lock): they count themselves in, and leave and wait for
   * the writer flag to drop when a writer is in or waiting, so a stream
   * of readers never starves a writer, which may hold client_lock.  A shared holder
   * must not take the lock exclusively, nor call the helpers that do,
   * nor take it shared again.
   *
   * The readers of one inode from many threads (getattr or cached reads
   * of one file, lookups in one directory) would all write one count:
   * once they meet each other in it often enough, the lock spreads them
   * over a few counts on cache lines of their own, picked by CPU, which
   * a writer then checks too.  A file that only one thread at a time
   * reads keeps one count, and its writers check that alone.
   */
  class Lock {
  public:
    void lock();
    void unlock();
    void lock_shared();
    void unlock_shared();
    /*
     * A sequence count over the exclusive holds: odd while a writer holds
     * the lock, bumped when it leaves.  A reader that only copies a few
     * fields (getattr, Client::_getattr_seq()) reads it, copies, and reads
     * it again: the copy is good if neither was odd and both are the same.
     * Such a reader writes nothing, so many of them on one inode do not
     * take a cache line from each other.  It must not follow pointers into
     * what writers change (maps, vectors): a writer may free them under it.
     */
    uint32_t read_begin() const {
      return seq.load(std::memory_order_acquire);
    }
    bool read_retry(uint32_t s) const {
      std::atomic_thread_fence(std::memory_order_acquire);
      return seq.load(std::memory_order_relaxed) != s;
    }
    // the count while the lock is held, shared or not: even, and stable
    uint32_t held_seq() const {
      return seq.load(std::memory_order_relaxed);
    }
    // whether this thread holds any Inode::lock (debug builds; release
    // builds do not know, and say no)
    static bool held_by_me() {
#ifdef CEPH_DEBUG_MUTEX
      return held != nullptr;
#else
      return false;
#endif
    }
  private:
    /*
     * The order matters: what the holders write comes first (m to met: one
     * cache line with a plain mutex), then seq and slots, which the readers
     * that write nothing here read (see read_begin(), count_in()) and only
     * an exclusive holder changes.
     */
    ceph::mutex m = ceph::make_mutex("Client::Inode::lock");
    // the owner, for the recursion: only the owner can find itself here.
    // A thread is known by its thread pointer, which is a register read,
    // where pthread_self() is a library call; elsewhere, by the address of
    // a thread-local
    static const void *me() {
#ifdef __linux__
      return __builtin_thread_pointer();
#else
      static thread_local char tag;
      return &tag;
#endif
    }
    std::atomic<const void*> owner{nullptr};
    int depth = 0;   // changed by the owner only
    // shared holders, and whether a writer is in or about to be
    std::atomic<uint32_t> readers{0};
    // not a bool: libstdc++ waits for a type that is no futex word through
    // a proxy that the whole process shares, and each notify_all() writes
    // that, so that every unlock of any inode would write one cache line
    std::atomic<uint32_t> writer{0};
    std::atomic<uint32_t> met{0};  // readers that found another in readers
    std::atomic<uint32_t> seq{0};  // see read_begin()
    std::atomic<int> spinners{0};
    // the spread counts (see above), once readers met often enough
    struct alignas(64) Slot {
      std::atomic<uint32_t> n{0};
    };
    struct Slots {
      explicit Slots(unsigned count)
        : n(count), slot(std::make_unique<Slot[]>(count)) {}
      const unsigned n;
      std::unique_ptr<Slot[]> slot;
    };
    std::atomic<Slots*> slots{nullptr};
    // the count this thread's shared hold went into: it leaves from the
    // same one (it holds one Inode::lock at most)
    static thread_local std::atomic<uint32_t> *my_count;
    std::atomic<uint32_t> *count_in();
    bool no_readers() const;
#ifdef CEPH_DEBUG_MUTEX
    static thread_local Lock *held;
#endif
  public:
    Lock() = default;
    ~Lock() { delete slots.load(std::memory_order_relaxed); }
    // tuning, for every Inode::lock of the process (Client sets them from
    // client_inode_lock_reader_slots and client_inode_lock_spread_after):
    // how many counts a hot inode's readers are spread over, and after how
    // many meetings (0: never); a change applies to inodes spread later
    static inline std::atomic<unsigned> spread_slots{16};
    static inline std::atomic<uint32_t> spread_after{64};
  };
  /*
   * The head of an inode is laid out by who writes it, in cache lines
   * (each "alignas(64)" starts one; with a plain mutex on x86-64 they
   * are full, so moving a member in or out of one costs a line):
   *
   *   0  the ref counts (nref in RefCountedObject, ll_ref): lookups, opens
   *      and closes write them;
   *   1  what the holders of lock write;
   *   2  what only an exclusive holder of lock changes: lock's seq and
   *      slots, fast_caps, and with them what hardly ever changes;
   *   3  the attributes that hardly ever change;
   *   4  those that a write changes, and layout's stripe_unit;
   *   5- the rest of the inode, which the readers and writers read;
   *   last: fast_rd_refs, which cached reads write.
   *
   * So the callers that write nothing (getattr) take no line that another
   * caller writes, and those that write (cached reads, lookups) take
   * none of the lines the others read (ino, snapid, the object set).
   *
   * A line of its own is not enough for fast_rd_refs: a CPU that streams
   * through an inode and then writes it has its hardware prefetcher fetch
   * the lines after it for writing too, up to the end of the 4K page,
   * which takes them from every CPU that reads them.  So fast_rd_refs
   * comes after all that a getattr without any lock reads, and that is
   * three lines (2 to 4) only.
   *
   * The rest of line 0 and of the last one holds members that none of the
   * paths without client_lock looks at: keep it that way.
   */

  // separate ref count for ll client.  Atomic: a file's (not a
  // directory's, nor a snapshot's) may be taken and dropped without
  // client_lock
  std::atomic<uint64_t> ll_ref{0};
  xlist<Dentry *> dentries; // if i'm linked to a dentry.
  InodeRef snapdir_parent;  // only if we are a snapdir inode

  alignas(64) mutable Lock lock;

  /*
   * The caps as a getattr under Inode::lock last found them, for a getattr
   * without any lock (Client::_getattr_seq()), which may not walk caps:
   * the one cap's mds, gen and issued|implemented bits, good while the
   * lock's sequence count is still `seq` (odd: none).  Written by readers
   * that hold the lock shared, all with the same values for one count.
   * `used`: such a getattr used the cap since trim_caps() last looked.
   */
  struct FastCaps {
    std::atomic<uint64_t> gen{0};
    std::atomic<uint32_t> seq{1};
    std::atomic<int32_t> mds{-1};
    std::atomic<uint32_t> bits{0};
    std::atomic<bool> used{false};
  } fast_caps;
  Client *client;
  quota_info_t quota;

  // -- the actual inode --
  // what hardly ever changes: one full cache line
  alignas(64) inodeno_t ino; // ORDER DEPENDENCY: oset
  snapid_t  snapid;
  ino_t faked_ino = 0;
  utime_t    btime;   // birth time
  uint32_t   rdev = 0;    // if special file

  // perm (namespace permissions)
  uint32_t   mode = 0;
  uid_t      uid = 0;
  gid_t      gid = 0;

  // nlink
  int32_t    nlink = 0;

  uint32_t   i_flags = 0;
  ceph_dir_layout dir_layout{};

  // what a write changes; with layout's stripe_unit, the last that a
  // getattr without any lock reads
  alignas(64) utime_t ctime;   // inode change time
  utime_t    mtime;   // file data modify time.
  utime_t    atime;   // file data access time.
  uint64_t   size = 0;        // on directory, # dentries
  uint64_t   change_attr = 0;

  // file (data access)
  file_layout_t layout;
  uint32_t   truncate_seq = 1;
  // the Fr/Fw that check_pool_perm() allowed for the current layout
  int pool_perm_ok = 0;
  uint64_t   truncate_size = -1;
  uint32_t   time_warp_seq = 0;  // count of (potential) mtime/atime timewarps (i.e., utimes())

  uint64_t max_size = 0;  // max size we can write to

  // dirfrag, recursive accountin
  frag_info_t dirstat;
  nest_info_t rstat;

  // special stuff
  version_t version = 0;           // auth only
  version_t xattr_version = 0;

  // inline data
  version_t  inline_version = 0;
  bufferlist inline_data;

  std::vector<uint8_t> fscrypt_auth;
  std::vector<uint8_t> fscrypt_file;

  decltype(InodeStat::optmetadata) optmetadata;
  using optkind_t = decltype(InodeStat::optmetadata)::optkind_t;
#if defined(__linux__)
  FSCryptContextRef fscrypt_ctx;
  FSCryptKeyValidatorRef fscrypt_key_validator;
#endif
  uint64_t effective_size() const;
  void set_effective_size(uint64_t size);

  // this method returns true if inode is de facto ecrypted.
  // semantics of "enabled" is a bit confusing since it may mean
  // "enabled but not encrypted de facto".

  int qtine_errno = 0;

  bool is_fscrypt_enabled() {
    return !!fscrypt_auth.size();
  }
#if defined(__linux__)

  FSCryptContextRef init_fscrypt_ctx(FSCrypt *fscrypt);

  void gen_inherited_fscrypt_auth(std::vector<uint8_t> *ctx);
#endif
  bool is_root()    const { return ino == CEPH_INO_ROOT; }
  bool is_symlink() const { return (mode & S_IFMT) == S_IFLNK; }
  bool is_dir()     const { return (mode & S_IFMT) == S_IFDIR; }
  bool is_file()    const { return (mode & S_IFMT) == S_IFREG; }

  // use i_flags as 1 << 14 will overlap with other mode bits.
  bool is_encrypted() const { return (i_flags & S_ENCRYPTED) == S_ENCRYPTED; }

  bool has_dir_layout() const {
    return layout != file_layout_t();
  }

  __u32 hash_dentry_name(std::string_view dn) {
    int which = dir_layout.dl_dir_hash;
    if (!which)
      which = CEPH_STR_HASH_LINUX;
    ceph_assert(ceph_str_hash_valid(which));
    return ceph_str_hash(which, dn.data(), dn.length());
  }

  // atomic: the data path tests flags without client_lock
  std::atomic<unsigned> flags = 0;

  bool is_complete_and_ordered() {
    static const unsigned wants = I_COMPLETE | I_DIR_ORDERED;
    return (flags & wants) == wants;
  }

  // about the dir (if this is one!)
  // if i'm a dir.  It, its dentries map, each of their inode and
  // cap_shared_gen, and shared_gen and optmetadata below change under
  // client_lock and lock: a lookup without client_lock reads them
  // under lock alone
  Dir       *dir = 0;
  fragtree_t dirfragtree;
  uint64_t dir_release_count = 1;
  uint64_t dir_ordered_count = 1;
  bool dir_hashed = false;
  bool dir_replicated = false;

  // per-mds caps
  std::map<mds_rank_t, Cap> caps;            // mds -> Cap
  Cap *auth_cap = 0;
  // From here to flushing_cap_tids: only for the holders of client_lock
  // or of lock (exclusively), and more than a cache line on each side
  // of fast_writes, which every buffered writer changes with neither,
  // so that it shares no line with what the readers read (caps and
  // auth_cap above, shared_gen and snap_caps below).
  xlist<Inode*>::item delay_cap_item, dirty_cap_item;
  ceph::coarse_mono_time hold_caps_until;
  int64_t cap_dirtier_uid = -1;
  int64_t cap_dirtier_gid = -1;
  unsigned dirty_caps = 0;
  // a buffered write is marking Fw dirty (Client::_write_fast()); under
  // lock alone
  bool fw_marking = false;
  /*
   * A buffered write of this file waiting for whoever holds lock to do it
   * (Client::_write_fast()): its writer queues it, then takes lock and
   * finds it done, or does it and the others queued with it.  Lives on
   * the writer's stack until state is set.
   */
  struct FastWrite {
    Fh *fh;
    int64_t off;
    ceph::bufferlist *bl;
    FastWrite *next = nullptr;
    bool wait_writeback = false;  // the writer waits for writeback room
    enum { QUEUED, WRITTEN, SLOW };  // SLOW: the writer takes the slow path
    std::atomic<int> state{QUEUED};
    FastWrite(Fh *f, int64_t o, ceph::bufferlist *b) : fh(f), off(o), bl(b) {}
  };
  // the queued writes, newest first; pushed without a lock, taken under it
  std::atomic<FastWrite*> fast_writes{nullptr};
  void queue_fast_write(FastWrite *w) {
    FastWrite *h = fast_writes.load(std::memory_order_relaxed);
    do {
      w->next = h;
    } while (!fast_writes.compare_exchange_weak(h, w, std::memory_order_release,
                                                std::memory_order_relaxed));
  }
  unsigned flushing_caps = 0;
  std::map<ceph_tid_t, int> flushing_cap_tids;
  int shared_gen = 0;
  int cache_gen = 0;
  int snap_caps = 0;
  int snap_cap_refs = 0;
  xlist<Inode*>::item flushing_cap_item;

  SnapRealm *snaprealm = 0;
  xlist<Inode*>::item snaprealm_item;
  std::map<snapid_t,CapSnap> cap_snaps;   // pending flush to mds

  // opens by mode: a count crosses zero under client_lock and lock, as
  // it changes what we want from the MDS; one that stays above zero may
  // change under lock alone (Client::_ll_open_fast()), so a reader under
  // client_lock alone may only ask whether a count is zero
  std::array<std::atomic<int>, CEPH_FILE_MODE_NUM> open_by_mode{};
  std::map<int,int> cap_refs;

  ObjectCacher::ObjectSet oset; // ORDER DEPENDENCY: ino

  uint64_t reported_size = 0;
  uint64_t wanted_max_size = 0;
  uint64_t requested_max_size = 0;

  std::map<std::string,bufferptr> xattrs;

  /*
   * What few inodes ever have (directories with fragments on several
   * mds, snapshots with metadata, files with delegations): allocated when
   * first needed and kept until the inode goes, so a pointer or reference
   * into it stays good.  Changed under client_lock; the pointer and the
   * delegations under lock too, as put_cap_ref() looks at them under lock
   * alone.
   */
  struct Rare {
    std::map<frag_t,int> fragmap;  // known frag -> mds mappings
    std::map<frag_t, std::vector<mds_rank_t>> frag_repmap; // non-auth mds mappings
    std::map<std::string, std::string> snap_metadata;
    std::list<Delegation> delegations;
    std::list<ceph::condition_variable*> waitfor_deleg;
  };
  std::unique_ptr<Rare> rare;
  Rare& get_rare() {
    if (!rare) {
      auto r = std::make_unique<Rare>();
      std::scoped_lock l(lock);
      rare = std::move(r);
    }
    return *rare;
  }
  bool has_delegations() const { return rare && !rare->delegations.empty(); }

  std::vector<Context*> waitfor_caps;
  std::vector<Context*> waitfor_caps_pending;
  std::vector<Context*> waitfor_commit;

  Dentry *get_first_parent() {
    ceph_assert(!dentries.empty());
    return *dentries.begin();
  }

  const Dentry *get_first_parent() const {
    ceph_assert(!dentries.empty());
    return *dentries.begin();
  }

  void make_long_path(filepath& p);
  void make_short_path(filepath& p);
  bool has_path() const;
  bool make_path_string(std::string& s);
  void make_nosnap_relative_path(filepath& p);

  // The ref count. 1 for each dentry, fh, inode_map,
  // cwd that links to me.
  void iget() { get(); }
  void iput(int n=1) { ceph_assert(n >= 0); while (n--) put(); }
  // drop @n refs that are not the last: returns how many are left
  uint64_t iput_some(uint64_t n) { return put_not_last(n); }
  // drop one ref unless that would leave only inode_map's (or fewer):
  // the caller then puts it through Client::put_inode(), which cleans up
  bool iput_unless_last() { return put_unless_down_to(1); }

  // returns the count before
  uint64_t ll_get() {
    return ll_ref.fetch_add(1);
  }
  // returns the count after
  uint64_t ll_put(uint64_t n=1) {
    uint64_t was = ll_ref.fetch_sub(n);
    ceph_assert(was >= n);
    return was - n;
  }

  bool has_any_filelocks() {
    return
      (fcntl_locks && !fcntl_locks->empty()) ||
      (flock_locks && !flock_locks->empty());
  }

  xlist<MetaRequest*> unsafe_ops;

  std::set<Fh*> fhs;

  // Fr + Fc refs that cached reads (Client::_read_fast()) hold, one each
  // per reader, counted apart from cap_refs so that the readers of a file
  // can share Inode::lock: they change it under the lock shared, everyone
  // else reads it under the lock (exclusive or shared).  Every use of the
  // Fr/Fc refs counts them (caps_used(), cap_ref_count(), _release()).
  // Unlike the first Fc ref in cap_refs they take no inode ref: the
  // reader's Fh keeps the inode.
  alignas(64) std::atomic<uint32_t> fast_rd_refs{0};
  mds_rank_t dir_pin = MDS_RANK_NONE;
  // file locks
  std::unique_ptr<ceph_lock_state_t> fcntl_locks;
  std::unique_ptr<ceph_lock_state_t> flock_locks;
  std::string    symlink;  // symlink content, if it's a symlink
  utime_t   snap_btime;        // snapshot creation (birth) time

  Inode() = delete;
  Inode(Client *c, vinodeno_t vino, file_layout_t *newlayout)
    : client(c), ino(vino.ino), snapid(vino.snapid), delay_cap_item(this),
      dirty_cap_item(this), flushing_cap_item(this), snaprealm_item(this),
      oset((void *)this, newlayout->pool_id, this->ino) {}
  ~Inode();

  vinodeno_t vino() const { return vinodeno_t(ino, snapid); }

  struct Compare {
    bool operator() (Inode* const & left, Inode* const & right) {
      if (left->ino.val < right->ino.val) {
	return (left->snapid.val < right->snapid.val);
      }
      return false;
    }
  };

  bool check_mode(const UserPerm& perms, unsigned want);

  // CAPS --------
  void get_open_ref(int mode);
  bool put_open_ref(int mode);
  // another open or close in a mode the file is open in already, which
  // changes nothing the MDS sees: false, with nothing done, if the count
  // would cross zero.  Under lock.
  bool get_open_ref_fast(int mode);
  bool put_open_ref_fast(int mode);

  void get_cap_ref(int cap);
  int cap_ref_count(int c) {
    std::scoped_lock l(lock);
    return _cap_ref_count(c);
  }
  // with lock held, exclusive or shared
  int _cap_ref_count(int c) const {
    auto p = cap_refs.find(c);
    int n = p == cap_refs.end() ? 0 : p->second;
    if (c == CEPH_CAP_FILE_RD || c == CEPH_CAP_FILE_CACHE)
      n += fast_rd_refs.load(std::memory_order_relaxed);
    return n;
  }
  int put_cap_ref(int cap);
  bool is_last_cap_ref(int c);
  bool is_any_caps();
  bool cap_is_valid(const Cap &cap) const;
  int caps_issued(int *implemented = 0) const;
  void try_touch_cap(mds_rank_t mds);
  // touch: move the cap used to the back of the session's cap LRU, which
  // needs client_lock; without it the cap is only marked referenced
  bool caps_issued_mask(unsigned mask, bool allow_impl=false, bool touch=true);
  int caps_used();
  int caps_file_wanted();
  int _caps_file_wanted() const;   // with lock held, exclusive or shared
  int caps_wanted();
  int caps_mds_wanted();
  int caps_dirty();
  const UserPerm *get_best_perms();

  bool have_valid_size();
  Dir *open_dir();

  void add_fh(Fh *f) {
    std::scoped_lock l(lock);
    fhs.insert(f);
  }
  void rm_fh(Fh *f) {
    std::scoped_lock l(lock);
    fhs.erase(f);
  }
  void set_async_err(int r);
  void dump(Formatter *f) const;
  void print(std::ostream&) const;

  bool has_charmap() const {
    return optmetadata.has_opt(optkind_t::CHARMAP);
  }
  auto& get_charmap() const {
    auto& opt = optmetadata.get_opt(optkind_t::CHARMAP);
    return opt.template get_meta< charmap_md_t >();
  }
  void set_quarantine() {
    std::scoped_lock l(lock);  // a lookup of a cached name reads it
    optmetadata.get_or_create_opt(optkind_t::QUARANTINE);
  }
  void del_quarantine() {
    std::scoped_lock l(lock);
    optmetadata.del_opt(optkind_t::QUARANTINE);
  }
  bool is_under_quarantine() const;
  void break_all_delegs() { break_deleg(false); };

  void recall_deleg(bool skip_read);
  bool has_recalled_deleg();
  bool is_write_delegated();
  int set_deleg(Fh *fh, unsigned type, ceph_deleg_cb_t cb, void *priv);
  void unset_deleg(Fh *fh);

  void mark_caps_dirty(int caps);
  void mark_caps_clean();
private:
  // how many opens for write on this Inode?
  long open_count_for_write() const
  {
    return (long)(open_by_mode[CEPH_FILE_MODE_RDWR].load(std::memory_order_relaxed) +
		  open_by_mode[CEPH_FILE_MODE_WR].load(std::memory_order_relaxed));
  };

  // as the map this was printed: {mode=refs,...}, the counts that are not 0
  std::string open_by_mode_str() const {
    std::string s = "{";
    for (int mode = 0; mode < CEPH_FILE_MODE_NUM; ++mode) {
      int refs = open_by_mode[mode].load(std::memory_order_relaxed);
      if (!refs)
	continue;
      if (s.size() > 1)
	s += ",";
      s += std::to_string(mode) + "=" + std::to_string(refs);
    }
    return s + "}";
  }
  // how many opens of any sort on this inode?
  long open_count() const
  {
    long n = 0;
    for (const auto& c : open_by_mode)
      n += c.load(std::memory_order_relaxed);
    return n;
  };

  void break_deleg(bool skip_read);
  bool delegations_broken(bool skip_read);

};

#endif
