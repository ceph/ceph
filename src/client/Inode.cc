// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <thread>
#include "Client.h"
#include "include/current_cpu.h"
#include "Inode.h"
#include "Dentry.h"
#include "Dir.h"
#include "Fh.h"
#include "MetaSession.h"
#include "ClientSnapRealm.h"
#include "Delegation.h"

#include "mds/flock.h"

using std::dec;
using std::list;
using std::oct;
using std::ostream;
using std::string;

Inode::~Inode()
{
  delay_cap_item.remove_myself();
  dirty_cap_item.remove_myself(); 
  snaprealm_item.remove_myself();

  if (snapdir_parent) {
    snapdir_parent->flags &= ~I_SNAPDIR_OPEN;
    snapdir_parent.reset();
  }

  if (!oset.objects.empty()) {
    lsubdout(client->cct, client, 0) << __func__ << ": leftover objects on inode 0x"
      << std::hex << ino << std::dec << dendl;
    ceph_assert(oset.objects.empty());
  }

  if (has_delegations()) {
    lsubdout(client->cct, client, 0) << __func__ << ": leftover delegations on inode 0x"
      << std::hex << ino << std::dec << dendl;
    ceph_assert(!has_delegations());
  }
}

#ifdef CEPH_DEBUG_MUTEX
thread_local Inode::Lock *Inode::Lock::held = nullptr;
#endif
thread_local std::atomic<uint32_t> *Inode::Lock::my_count = nullptr;

// Count a reader in: in the CPU's spread count once there are any, else
// in readers, spreading them when readers keep meeting there.  seq_cst
// throughout, so that a writer that sets writer and then looks at slots
// and the counts sees every reader that did not see writer set.
std::atomic<uint32_t> *Inode::Lock::count_in()
{
  Slots *sl = slots.load(std::memory_order_seq_cst);
  if (sl) {
    auto c = &sl->slot[unsigned(ceph::current_cpu()) % sl->n].n;
    c->fetch_add(1, std::memory_order_seq_cst);
    return c;
  }
  if (readers.fetch_add(1, std::memory_order_seq_cst) != 0) {
    uint32_t after = spread_after.load(std::memory_order_relaxed);
    if (after == 0 || met.fetch_add(1, std::memory_order_relaxed) + 1 != after)
      return &readers;
    auto n = new Slots(std::max(1u, spread_slots.load(std::memory_order_relaxed)));
    Slots *none = nullptr;
    if (!slots.compare_exchange_strong(none, n, std::memory_order_seq_cst))
      delete n;
  }
  return &readers;
}

bool Inode::Lock::no_readers() const
{
  if (readers.load(std::memory_order_seq_cst) != 0)
    return false;
  if (Slots *sl = slots.load(std::memory_order_seq_cst)) {
    for (unsigned i = 0; i < sl->n; i++) {
      if (sl->slot[i].n.load(std::memory_order_seq_cst) != 0)
        return false;
    }
  }
  return true;
}

void Inode::Lock::lock()
{
  const void *self = me();
  if (owner.load(std::memory_order_relaxed) == self) {
    ++depth;   // recursion: we own m already
    return;
  }
#ifdef CEPH_DEBUG_MUTEX
  ceph_assert(held == nullptr);             // never two Inode::locks
  ceph_assert(!Client::oc_lock_held());     // Inode::lock before oc_lock
#endif
  // writers of one file take it for each write, as they take oc_lock
  Client::lock_spinning(m, spinners);
  // keep new readers out and wait for those inside: they only look, and
  // leave soon
  writer.store(true, std::memory_order_seq_cst);
  for (int spins = 0; !no_readers(); ++spins) {
    if (spins > Client::lock_spin_tries.load(std::memory_order_relaxed))
      std::this_thread::yield();
  }
  owner.store(self, std::memory_order_relaxed);
  depth = 1;
  // odd: readers without the lock retry (see read_begin())
  seq.store(seq.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
  std::atomic_thread_fence(std::memory_order_release);
#ifdef CEPH_DEBUG_MUTEX
  held = this;
#endif
}

void Inode::Lock::unlock()
{
  ceph_assert(depth > 0);
#ifdef CEPH_DEBUG_MUTEX
  ceph_assert(held == this);
#endif
  if (--depth > 0)
    return;
#ifdef CEPH_DEBUG_MUTEX
  held = nullptr;
#endif
  owner.store(nullptr, std::memory_order_relaxed);
  // even again, after all this hold changed
  seq.store(seq.load(std::memory_order_relaxed) + 1, std::memory_order_release);
  writer.store(false, std::memory_order_release);
  writer.notify_all();   // the readers waiting for us (lock_shared())
  m.unlock();
}

void Inode::Lock::lock_shared()
{
  if (owner.load(std::memory_order_relaxed) == me()) {
    ++depth;   // we hold it exclusively: that will do
    return;
  }
#ifdef CEPH_DEBUG_MUTEX
  ceph_assert(held == nullptr);             // never two Inode::locks
  ceph_assert(!Client::oc_lock_held());     // Inode::lock before oc_lock
#endif
  auto c = count_in();
  while (writer.load(std::memory_order_seq_cst)) {
    // a writer is in or waiting for us: let it go first, and wait for it
    // to leave on the writer flag, not on the mutex: thousands of readers
    // queued on the mutex went through it one by one after each writer,
    // and an unlucky one waited for seconds
    c->fetch_sub(1, std::memory_order_release);
    writer.wait(true, std::memory_order_acquire);
    c = count_in();
  }
  my_count = c;
#ifdef CEPH_DEBUG_MUTEX
  held = this;
#endif
}

void Inode::Lock::unlock_shared()
{
  if (owner.load(std::memory_order_relaxed) == me()) {
    unlock();
    return;
  }
#ifdef CEPH_DEBUG_MUTEX
  ceph_assert(held == this);
  held = nullptr;
#endif
  my_count->fetch_sub(1, std::memory_order_release);
  my_count = nullptr;
}

void Inode::print(std::ostream& out) const
{
  std::scoped_lock l(lock);
  out << vino() << "("
      << "faked_ino=" << faked_ino
      << " nref=" << get_nref()
      << " ll_ref=" << ll_ref.load()
      << " cap_refs=" << cap_refs
      << " fast_rd_refs=" << fast_rd_refs.load(std::memory_order_relaxed)
      << " open=" << open_by_mode_str()
      << " mode=" << oct << mode << dec
      << " size=" << size << "/" << max_size
      << " nlink=" << nlink
      << " btime=" << btime
      << " mtime=" << mtime
      << " ctime=" << ctime
      << " change_attr=" << change_attr
      << " caps=" << ccap_string(caps_issued());
  if (!caps.empty()) {
    out << "(";
    bool first = true;
    for (const auto &pair : caps) {
      if (!first)
        out << ',';
      out << pair.first << '=' << ccap_string(pair.second.issued);
      first = false;
    }
    out << ")";
  }
  if (dirty_caps)
    out << " dirty_caps=" << ccap_string(dirty_caps);
  if (flushing_caps)
    out << " flushing_caps=" << ccap_string(flushing_caps);

  if (flags & I_COMPLETE)
    out << " COMPLETE";

  if (is_file()) {
    // oset changes under the cache's lock; we hold Inode::lock, which goes
    // first, unless we are inside an ObjectCacher call already
    if (client->oc_lock_held(this)) {
      out << " " << oset;
    } else if (!Client::oc_lock_held()) {
      std::scoped_lock ol(client->get_oc_lock(this));
      out << " " << oset;
    }   // else inside another shard's call: one oc_lock at a time
  }

  if (!dentries.empty())
    out << " parents=" << dentries;

  if (is_dir() && has_dir_layout())
    out << " has_dir_layout";

  if (quota.is_enabled())
    out << " " << quota;

  if (optmetadata.size() > 0) {
    out << " " << optmetadata;
  }

  out << ' ' << this << ")";
}


void Inode::make_long_path(filepath& p)
{
  if (!dentries.empty()) {
    Dentry *dn = get_first_parent();
    ceph_assert(dn->dir && dn->dir->parent_inode);
    dn->dir->parent_inode->make_long_path(p);
    p.push_dentry(dn->name);
  } else if (snapdir_parent) {
    make_nosnap_relative_path(p);
  } else
    p = filepath(ino);
}

void Inode::make_short_path(filepath& p)
{
  if (!dentries.empty()) {
    Dentry *dn = get_first_parent();
    ceph_assert(dn->dir && dn->dir->parent_inode);
    p = filepath(dn->name, dn->dir->parent_inode->ino);
  } else if (snapdir_parent) {
    make_nosnap_relative_path(p);
  } else
    p = filepath(ino);
}

/*
 * make a filepath suitable for mds auth access check:
 */
bool Inode::make_path_string(std::string& s)
{
  if (client->_get_root_ino(false) == ino) {
    return true;
  } else if (!dentries.empty()) {
    Dentry *dn = get_first_parent();
    ceph_assert(dn->dir && dn->dir->parent_inode);
    return dn->make_path_string(s);
  }

  return false;
}

// whether make_path_string() would succeed, without making the string
bool Inode::has_path() const
{
  for (const Inode *in = this; ; ) {
    if (in->client->_get_root_ino(false) == in->ino)
      return true;
    if (in->dentries.empty())
      return false;
    const Dentry *dn = in->get_first_parent();
    if (!dn->dir)
      return false;
    in = dn->dir->parent_inode;
  }
}

/*
 * make a filepath suitable for an mds request:
 *  - if we are non-snapped/live, the ino is sufficient, e.g. #1234
 *  - if we are snapped, make filepath relative to first non-snapped parent.
 */
void Inode::make_nosnap_relative_path(filepath& p)
{
  if (snapid == CEPH_NOSNAP) {
    p = filepath(ino);
  } else if (snapdir_parent) {
    snapdir_parent->make_nosnap_relative_path(p);
    string empty;
    p.push_dentry(empty);
  } else if (!dentries.empty()) {
    Dentry *dn = get_first_parent();
    ceph_assert(dn->dir && dn->dir->parent_inode);
    dn->dir->parent_inode->make_nosnap_relative_path(p);
    p.push_dentry(dn->name);
  } else {
    p = filepath(ino);
  }
}

void Inode::get_open_ref(int mode)
{
  {
    std::scoped_lock l(lock);
    ceph_assert(mode >= 0 && mode < CEPH_FILE_MODE_NUM);
    client->inc_opened_files();
    if (open_by_mode[mode].fetch_add(1, std::memory_order_relaxed) == 0) {
      client->inc_opened_inodes();
    }
  }
  // may wait for delegations to come back: never with Inode::lock held
  break_deleg(!(mode & CEPH_FILE_MODE_WR));
}

bool Inode::put_open_ref(int mode)
{
  std::scoped_lock l(lock);
  ceph_assert(mode >= 0 && mode < CEPH_FILE_MODE_NUM);
  int was = open_by_mode[mode].fetch_sub(1, std::memory_order_relaxed);
  ceph_assert(was > 0);
  client->dec_opened_files();
  if (was == 1) {
    client->dec_opened_inodes();
    return true;
  }
  return false;
}

bool Inode::get_open_ref_fast(int mode)
{
  ceph_assert(mode >= 0 && mode < CEPH_FILE_MODE_NUM);
  // the count crosses zero under lock only, which we hold
  auto& c = open_by_mode[mode];
  int n = c.load(std::memory_order_relaxed);
  if (n == 0)
    return false;
  c.store(n + 1, std::memory_order_relaxed);
  client->inc_opened_files();
  return true;
}

bool Inode::put_open_ref_fast(int mode)
{
  ceph_assert(mode >= 0 && mode < CEPH_FILE_MODE_NUM);
  auto& c = open_by_mode[mode];
  int n = c.load(std::memory_order_relaxed);
  if (n <= 1)
    return false;
  c.store(n - 1, std::memory_order_relaxed);
  client->dec_opened_files();
  return true;
}

void Inode::get_cap_ref(int cap)
{
  std::scoped_lock l(lock);
  int n = 0;
  while (cap) {
    if (cap & 1) {
      int c = 1 << n;
      cap_refs[c]++;
      //cout << "inode " << *this << " get " << cap_string(c) << " " << (cap_refs[c]-1) << " -> " << cap_refs[c] << std::endl;
    }
    cap >>= 1;
    n++;
  }
}

bool Inode::is_last_cap_ref(int c)
{
  std::scoped_lock l(lock);
  if (c != CEPH_CAP_FILE_BUFFER) {
    return cap_refs[c] == 0;
  }

  int nref = 0;
  if (is_write_delegated()) {
    ++nref;
  }

  return cap_refs[c] == nref;
}

int Inode::put_cap_ref(int cap)
{
  std::scoped_lock l(lock);
  int last = 0;
  int n = 0;
  while (cap) {
    if (cap & 1) {
      int c = 1 << n;
      if (cap_refs[c] <= 0) {
	lderr(client->cct) << "put_cap_ref " << ccap_string(c) << " went negative on " << *this << dendl;
	ceph_assert(cap_refs[c] > 0);
      }
      --cap_refs[c];
      if (is_last_cap_ref(c))
        last |= c;
      //cout << "inode " << *this << " put " << cap_string(c) << " " << (cap_refs[c]+1) << " -> " << cap_refs[c] << std::endl;
    }
    cap >>= 1;
    n++;
  }
  return last;
}

bool Inode::is_any_caps()
{
  return !caps.empty() || snap_caps;
}

bool Inode::cap_is_valid(const Cap &cap) const
{
  /*cout << "cap_gen     " << cap->session-> cap_gen << std::endl
    << "session gen " << cap->gen << std::endl
    << "cap expire  " << cap->session->cap_ttl << std::endl
    << "cur time    " << ceph_clock_now(cct) << std::endl;*/
  if ((cap.session->cap_gen <= cap.gen)
      && (ceph_clock_now() < cap.session->cap_ttl)) {
    return true;
  }
  return false;
}

int Inode::caps_issued(int *implemented) const
{
  int c = snap_caps;
  int i = 0;
  for (const auto &[mds, cap] : caps) {
    if (cap_is_valid(cap)) {
      c |= cap.issued;
      i |= cap.implemented;
    }
  }
  // exclude caps issued by non-auth MDS, but are been revoking by
  // the auth MDS. The non-auth MDS should be revoking/exporting
  // these caps, but the message is delayed.
  if (auth_cap)
    c &= ~auth_cap->implemented | auth_cap->issued;

  if (implemented)
    *implemented = i;
  return c;
}

void Inode::try_touch_cap(mds_rank_t mds)
{
  auto it = caps.find(mds);
  if (it != caps.end()) {
    it->second.touch();
  }
}

/**
 * caps_issued_mask - check whether we have all of the caps in the mask
 * @mask: mask to check against
 * @allow_impl: whether the caller can also use caps that are implemented but not issued
 *
 * This is the bog standard "check whether we have the required caps" operation.
 * Typically, we only check against the capset that is currently "issued".
 * In other words, we ignore caps that have been revoked but not yet released.
 * Also account capability hit/miss stats.
 *
 * Some callers (particularly those doing attribute retrieval) can also make
 * use of the full set of "implemented" caps to satisfy requests from the
 * cache.
 *
 * Those callers should refrain from taking new references to implemented
 * caps!
 */
bool Inode::caps_issued_mask(unsigned mask, bool allow_impl, bool touch)
{
  int c = snap_caps;
  int i = 0;

  if ((c & mask) == mask)
    return true;
  // prefer auth cap
  if (auth_cap &&
      cap_is_valid(*auth_cap) &&
      (auth_cap->issued & mask) == mask) {
    if (touch)
      auth_cap->touch();
    else
      auth_cap->mark_referenced();
    client->cap_hit();
    return true;
  }
  // try any cap
  for (auto &pair : caps) {
    Cap &cap = pair.second;
    if (cap_is_valid(cap)) {
      if ((cap.issued & mask) == mask) {
        if (touch)
          cap.touch();
        else
          cap.mark_referenced();
	client->cap_hit();
	return true;
      }
      c |= cap.issued;
      i |= cap.implemented;
    }
  }

  if (allow_impl)
    c |= i;

  if ((c & mask) == mask) {
    // bah.. touch them all
    for (auto &pair : caps) {
      if (touch)
        pair.second.touch();
      else
        pair.second.mark_referenced();
    }
    client->cap_hit();
    return true;
  }

  // (without @touch: the caller goes on to ask again under client_lock)
  if (touch)
    client->cap_miss();
  return false;
}

int Inode::caps_used()
{
  std::scoped_lock l(lock);
  int w = 0;
  for (const auto &[cap, cnt] : cap_refs)
    if (cnt)
      w |= cap;
  if (fast_rd_refs.load(std::memory_order_relaxed))
    w |= CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE;
  return w;
}

int Inode::caps_file_wanted()
{
  // open_by_mode changes under client_lock and lock: either will do, and
  // the callers that hold client_lock (check_caps(), the cap messages, on
  // every close()) need not take lock for it
  ceph_assert(client->client_lock_held() || Lock::held_by_me());
  return _caps_file_wanted();
}

int Inode::_caps_file_wanted() const
{
  int want = 0;
  for (int mode = 0; mode < CEPH_FILE_MODE_NUM; ++mode)
    if (open_by_mode[mode].load(std::memory_order_relaxed)) {
      want |= ceph_caps_for_mode(mode);

#if defined(__linux__)
      //want Fr cap during fscrypt rmw
      if ((mode == CEPH_FILE_MODE_WR) && fscrypt_ctx) {
        want |= CEPH_CAP_FILE_RD;
      }
#endif
    }
  return want;
}

int Inode::caps_wanted()
{
  int want = caps_file_wanted() | caps_used();
  if (want & CEPH_CAP_FILE_BUFFER)
    want |= CEPH_CAP_FILE_EXCL;
  return want;
}

int Inode::caps_mds_wanted()
{
  int want = 0;
  for (const auto &pair : caps) {
    want |= pair.second.wanted;
  }
  return want;
}

int Inode::caps_dirty()
{
  return dirty_caps | flushing_caps;
}

const UserPerm* Inode::get_best_perms()
{
  const UserPerm *perms = NULL;
  for (const auto &pair : caps) {
    const UserPerm& iperm = pair.second.latest_perms;
    if (!perms) { // we don't have any, take what's present
      perms = &iperm;
    } else if (iperm.uid() == uid) {
      if (iperm.gid() == gid) { // we have the best possible, return
	return &iperm;
      }
      if (perms->uid() != uid) { // take uid > gid every time
	perms = &iperm;
      }
    } else if (perms->uid() != uid && iperm.gid() == gid) {
      perms = &iperm; // a matching gid is better than nothing
    }
  }
  return perms;
}

bool Inode::have_valid_size()
{
  // RD+RDCACHE or WR+WRBUFFER => valid size
  if (caps_issued() & (CEPH_CAP_FILE_SHARED | CEPH_CAP_FILE_EXCL))
    return true;
  return false;
}

// open Dir for an inode.  if it's not open, allocated it (and pin dentry in memory).
Dir *Inode::open_dir()
{
  if (!dir) {
    {
      std::scoped_lock l(lock);  // the lookup fast path reads dir
      dir = new Dir(this);
    }
    lsubdout(client->cct, client, 15) << "open_dir " << dir << " on " << this << dendl;
    ceph_assert(dentries.size() < 2); // dirs can't be hard-linked
    if (!dentries.empty())
      get_first_parent()->get();      // pin dentry
    iget();                  // pin inode
  }
  return dir;
}

bool Inode::check_mode(const UserPerm& perms, unsigned want)
{
  if (uid == perms.uid()) {
    // if uid is owner, owner entry determines access
    want = want << 6;
  } else if (perms.gid_in_groups(gid)) {
    // if a gid or sgid matches the owning group, group entry determines access
    want = want << 3;
  }

  return (mode & want) == want;
}

void Inode::dump(Formatter *f) const
{
  std::scoped_lock l(lock);
  f->dump_stream("ino") << ino;
  f->dump_stream("snapid") << snapid;
  if (rdev)
    f->dump_unsigned("rdev", rdev);
  f->dump_stream("ctime") << ctime;
  f->dump_stream("btime") << btime;
  f->dump_stream("mode") << '0' << std::oct << mode << std::dec;
  f->dump_unsigned("uid", uid);
  f->dump_unsigned("gid", gid);
  f->dump_int("nlink", nlink);

  f->dump_unsigned("size", size);
  f->dump_unsigned("max_size", max_size);
  f->dump_unsigned("truncate_seq", truncate_seq);
  f->dump_unsigned("truncate_size", truncate_size);
  f->dump_stream("mtime") << mtime;
  f->dump_stream("atime") << atime;
  f->dump_unsigned("time_warp_seq", time_warp_seq);
  f->dump_unsigned("change_attr", change_attr);

  f->dump_object("layout", layout);
  if (is_dir()) {
    f->open_object_section("dir_layout");
    ::dump(dir_layout, f);
    f->close_section();

    f->dump_bool("complete", flags & I_COMPLETE);
    f->dump_bool("ordered", flags & I_DIR_ORDERED);

    /* FIXME when wip-mds-encoding is merged ***
    f->open_object_section("dir_stat");
    dirstat.dump(f);
    f->close_section();

    f->open_object_section("rstat");
    rstat.dump(f);
    f->close_section();
    */
  }

  f->dump_unsigned("version", version);
  f->dump_unsigned("xattr_version", xattr_version);
  f->dump_unsigned("flags", flags);

  if (is_dir()) {
    f->dump_int("dir_hashed", (int)dir_hashed);
    f->dump_int("dir_replicated", (int)dir_replicated);
    if (dir_replicated && rare) {
      f->open_array_section("dirfrags");
      for (const auto &frag : rare->frag_repmap) {
        f->open_object_section("frags");
        CachedStackStringStream css;
        *css << std::hex << frag.first.value() << "/" << std::dec << frag.first.bits();
        f->dump_string("frag", css->strv());

        f->open_array_section("repmap");
        for (const auto &mds : frag.second) {
          f->dump_int("mds", mds);
        }
        f->close_section();

        f->close_section();
      }
      f->close_section();
    }
  }

  f->open_array_section("caps");
  for (const auto &pair : caps) {
    f->open_object_section("cap");
    if (&pair.second == auth_cap)
      f->dump_int("auth", 1);
    pair.second.dump(f);
    f->close_section();
  }
  f->close_section();
  if (auth_cap)
    f->dump_int("auth_cap", auth_cap->session->mds_num);

  f->dump_stream("dirty_caps") << ccap_string(dirty_caps);
  if (flushing_caps) {
    f->dump_stream("flushings_caps") << ccap_string(flushing_caps);
    f->open_object_section("flushing_cap_tid");
    for (map<ceph_tid_t, int>::const_iterator p = flushing_cap_tids.begin();
	 p != flushing_cap_tids.end();
	 ++p) {
      string n(ccap_string(p->second));
      f->dump_unsigned(n.c_str(), p->first);
    }
    f->close_section();
  }
  f->dump_int("shared_gen", shared_gen);
  f->dump_int("cache_gen", cache_gen);
  if (snap_caps) {
    f->dump_int("snap_caps", snap_caps);
    f->dump_int("snap_cap_refs", snap_cap_refs);
  }

  f->dump_stream("hold_caps_until") << hold_caps_until;

  if (snaprealm) {
    f->open_object_section("snaprealm");
    snaprealm->dump(f);
    f->close_section();
  }
  if (!cap_snaps.empty()) {
    for (const auto &p : cap_snaps) {
      f->open_object_section("cap_snap");
      f->dump_stream("follows") << p.first;
      p.second.dump(f);
      f->close_section();
    }
  }

  // open
  if (open_count()) {
    f->open_array_section("open_by_mode");
    for (int mode = 0; mode < CEPH_FILE_MODE_NUM; ++mode) {
      int refs = open_by_mode[mode].load(std::memory_order_relaxed);
      if (!refs)
	continue;
      f->open_object_section("ref");
      f->dump_int("mode", mode);
      f->dump_int("refs", refs);
      f->close_section();
    }
    f->close_section();
  }
  if (!cap_refs.empty()) {
    f->open_array_section("cap_refs");
    for (map<int,int>::const_iterator p = cap_refs.begin(); p != cap_refs.end(); ++p) {
      f->open_object_section("cap_ref");
      f->dump_stream("cap") << ccap_string(p->first);
      f->dump_int("refs", p->second);
      f->close_section();
    }
    f->close_section();
  }

  f->dump_unsigned("reported_size", reported_size);
  if (wanted_max_size != max_size)
    f->dump_unsigned("wanted_max_size", wanted_max_size);
  if (requested_max_size != max_size)
    f->dump_unsigned("requested_max_size", requested_max_size);

  f->dump_int("nref", get_nref());
  f->dump_int("ll_ref", ll_ref.load());

  if (!dentries.empty()) {
    f->open_array_section("parents");
    for (const auto &&dn : dentries) {
      f->open_object_section("dentry");
      f->dump_stream("dir_ino") << dn->dir->parent_inode->ino;
      f->dump_string("name", dn->name);
      f->close_section();
    }
    f->close_section();
  }
}

void Cap::dump(Formatter *f) const
{
  f->dump_int("mds", session->mds_num);
  f->dump_stream("ino") << inode.ino;
  f->dump_unsigned("cap_id", cap_id);
  f->dump_stream("issued") << ccap_string(issued);
  if (implemented != issued)
    f->dump_stream("implemented") << ccap_string(implemented);
  f->dump_stream("wanted") << ccap_string(wanted);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("issue_seq", issue_seq);
  f->dump_unsigned("mseq", mseq);
  f->dump_unsigned("gen", gen);
}

void CapSnap::dump(Formatter *f) const
{
  f->dump_stream("ino") << in->ino;
  f->dump_stream("issued") << ccap_string(issued);
  f->dump_stream("dirty") << ccap_string(dirty);
  f->dump_unsigned("size", size);
  f->dump_stream("ctime") << ctime;
  f->dump_stream("mtime") << mtime;
  f->dump_stream("atime") << atime;
  f->dump_int("time_warp_seq", time_warp_seq);
  f->dump_stream("mode") << '0' << std::oct << mode << std::dec;
  f->dump_unsigned("uid", uid);
  f->dump_unsigned("gid", gid);
  if (!xattrs.empty()) {
    f->open_object_section("xattr_lens");
    for (map<string,bufferptr>::const_iterator p = xattrs.begin(); p != xattrs.end(); ++p)
      f->dump_int(p->first.c_str(), p->second.length());
    f->close_section();
  }
  f->dump_unsigned("xattr_version", xattr_version);
  f->dump_int("writing", (int)writing);
  f->dump_int("dirty_data", (int)dirty_data);
  f->dump_unsigned("flush_tid", flush_tid);
}

void Inode::set_async_err(int r)
{
  std::scoped_lock l(lock);
  for (const auto &fh : fhs) {
    fh->async_err = r;
  }
}

bool Inode::has_recalled_deleg()
{
  if (!has_delegations())
    return false;

  // Either all delegations are recalled or none are. Just check the first.
  Delegation& deleg = rare->delegations.front();
  return deleg.is_recalled();
}

bool Inode::is_write_delegated()
{
  if (!has_delegations()) {
    return false;
  }

  for (auto& deleg : rare->delegations) {
    if (deleg.is_write_delegated() && !deleg.is_recalled()) {
      return true;
    }
  }

  return false;
}

void Inode::recall_deleg(bool skip_read)
{
  if (!has_delegations())
    return;

  // Issue any recalls
  for (list<Delegation>::iterator d = rare->delegations.begin();
       d != rare->delegations.end(); ++d) {

    Delegation& deleg = *d;
    deleg.recall(skip_read);
  }
}

bool Inode::delegations_broken(bool skip_read)
{
  if (!has_delegations()) {
    lsubdout(client->cct, client, 10) <<
	  __func__ << ": delegations empty on " << *this << dendl;
    return true;
  }

  if (skip_read) {
    Delegation& deleg = rare->delegations.front();
    lsubdout(client->cct, client, 10) <<
	__func__ << ": read delegs only on " << *this << dendl;
    if (deleg.get_type() == CEPH_FILE_MODE_RD) {
	return true;
    }
  }
  lsubdout(client->cct, client, 10) <<
	__func__ << ": not broken" << *this << dendl;
  return false;
}

void Inode::break_deleg(bool skip_read)
{
  lsubdout(client->cct, client, 10) <<
	  __func__ << ": breaking delegs on " << *this << dendl;

  recall_deleg(skip_read);

  while (!delegations_broken(skip_read))
    client->wait_on_list(rare->waitfor_deleg);
}

/**
 * set_deleg: request a delegation on an open Fh
 * @fh: filehandle on which to acquire it
 * @type: delegation request type
 * @cb: delegation recall callback function
 * @priv: private pointer to be passed to callback
 *
 * Attempt to acquire a delegation on an open file handle. If there are no
 * conflicts and we have the right caps, allocate a new delegation, fill it
 * out and return 0. Return an error if we can't get one for any reason.
 */
int Inode::set_deleg(Fh *fh, unsigned type, ceph_deleg_cb_t cb, void *priv)
{
  lsubdout(client->cct, client, 10) <<
	  __func__ << ": inode " << *this << dendl;

  /*
   * 0 deleg timeout means that they haven't been explicitly enabled. Don't
   * allow it, with an unusual error to make it clear.
   */
  if (!client->get_deleg_timeout())
    return -ETIME;

  // Just say no if we have any recalled delegs still outstanding
  if (has_recalled_deleg()) {
    lsubdout(client->cct, client, 10) << __func__ <<
	  ": has_recalled_deleg" << dendl;
    return -EAGAIN;
  }

  // From the check of the opens until the delegation is there: an open
  // under lock alone (Client::_ll_open_fast()) either counts here or finds
  // deleg_used set.  put_cap_ref() looks for a write delegation under lock
  // alone as well: it sees the new one together with its cap refs.
  std::unique_lock l(lock);

  // check vs. currently open files on this inode
  switch (type) {
  case CEPH_DELEGATION_RD:
    if (open_count_for_write()) {
      lsubdout(client->cct, client, 10) << __func__ <<
	    ": open for write" << dendl;
      return -EAGAIN;
    }
    break;
  case CEPH_DELEGATION_WR:
    if (open_count() > 1) {
      lsubdout(client->cct, client, 10) << __func__ << ": open" << dendl;
      return -EAGAIN;
    }
    break;
  default:
    return -EINVAL;
  }

  /*
   * A delegation is essentially a long-held container for cap references that
   * we delegate to the client until recalled. The caps required depend on the
   * type of delegation (read vs. rw). This is entirely an opportunistic thing.
   * If we don't have the necessary caps for the delegation, then we just don't
   * grant one.
   *
   * In principle we could request the caps from the MDS, but a delegation is
   * usually requested just after an open. If we don't have the necessary caps
   * already, then it's likely that there is some sort of conflicting access.
   *
   * In the future, we may need to add a way to have this request caps more
   * aggressively -- for instance, to handle WANT_DELEGATION for NFSv4.1+.
   */
  int need = ceph_deleg_caps_for_type(type);
  if (!caps_issued_mask(need)) {
    lsubdout(client->cct, client, 10) << __func__ << ": cap mismatch, have="
      << ccap_string(caps_issued()) << " need=" << ccap_string(need) << dendl;
    return -EAGAIN;
  }

  auto& delegations = get_rare().delegations;
  for (list<Delegation>::iterator d = delegations.begin();
       d != delegations.end(); ++d) {
    Delegation& deleg = *d;
    if (deleg.get_fh() == fh) {
      l.unlock();  // it drops cap refs, as ~Delegation() does
      deleg.reinit(type, cb, priv);
      return 0;
    }
  }

  delegations.emplace_back(fh, type, cb, priv);
  return 0;
}

/**
 * unset_deleg - remove a delegation that was previously set
 * @fh: file handle to clear delegation of
 *
 * Unlink delegation from the Inode (if there is one), put caps and free it.
 */
void Inode::unset_deleg(Fh *fh)
{
  if (!rare)
    return;
  for (list<Delegation>::iterator d = rare->delegations.begin();
       d != rare->delegations.end(); ++d) {
    Delegation& deleg = *d;
    if (deleg.get_fh() == fh) {
      // off the list under lock (see set_deleg()), but destroyed without
      // it: that drops cap refs, which may flush or wake waiters
      list<Delegation> gone;
      {
        std::scoped_lock l(lock);
        gone.splice(gone.end(), rare->delegations, d);
      }
      gone.clear();
      client->signal_cond_list(rare->waitfor_deleg);
      break;
    }
  }
}

/**
* mark_caps_dirty - mark some caps dirty
* @caps: the dirty caps
*
* note that if there is no dirty and flushing caps before, we need to pin this inode.
* it will be unpined by handle_cap_flush_ack when there are no dirty and flushing caps.
*/
void Inode::mark_caps_dirty(int caps)
{
  /*
   * If auth_cap is nullptr means the reonnecting is not finished or
   * already rejected.
   */
  if (!auth_cap) {
    ceph_assert(!dirty_caps);

    lsubdout(client->cct, client, 1) << __func__ << " " << *this << " dirty caps '" << ccap_string(caps)
	     << "', but no auth cap." << dendl;
    return;
  }

  lsubdout(client->cct, client, 10) << __func__ << " " << *this << " " << ccap_string(dirty_caps) << " -> "
           << ccap_string(dirty_caps | caps) << dendl;

  if (caps && !caps_dirty())
    iget();

  {
    std::scoped_lock l(lock);   // the write fast path reads it
    dirty_caps |= caps;
  }
  auth_cap->session->get_dirty_list().push_back(&dirty_cap_item);
  client->cap_delay_requeue(this);
}

/**
* mark_caps_clean - only clean the dirty_caps and caller should start flushing the dirty caps.
*/
void Inode::mark_caps_clean()
{
  lsubdout(client->cct, client, 10) << __func__ << " " << *this << dendl;
  {
    std::scoped_lock l(lock);   // the write fast path reads it
    dirty_caps = 0;
  }
  dirty_cap_item.remove_myself();
}

#if defined(__linux__)
FSCryptContextRef Inode::init_fscrypt_ctx(FSCrypt *fscrypt)
{
  return fscrypt->init_ctx(fscrypt_auth);
}

void Inode::gen_inherited_fscrypt_auth(std::vector<uint8_t> *fsa)
{
  if (!fscrypt_ctx) {
    //TODO:Revisit to make sure that we do not skip entire subtree somehow
    return;
  }

  FSCryptContext new_ctx = *fscrypt_ctx;

  new_ctx.generate_new_nonce();

  bufferlist bl;
  new_ctx.encode(bl);

  fsa->resize(bl.length());
  memcpy(fsa->data(), bl.c_str(), bl.length());
}
#endif
uint64_t Inode::effective_size() const
{
  if (fscrypt_file.size() < sizeof(uint64_t) || !client->get_fscrypt_as()) {
    return size;
  }

  return *(ceph_le64 *)fscrypt_file.data();
}

void Inode::set_effective_size(uint64_t size)
{
  if (fscrypt_file.size() < sizeof(uint64_t)) {
    fscrypt_file.resize(sizeof(uint64_t));
  }

  *(ceph_le64 *)fscrypt_file.data() = size;
}

bool Inode::is_under_quarantine() const
{
  const Inode *in = this;
  while (in) {
    if (in->qtine_errno == -EQUARANTINED ||
        in->optmetadata.has_opt(optkind_t::QUARANTINE)) {
      return true;
    }
    in = (!in->dentries.empty() ? in->get_first_parent()->dir->parent_inode : nullptr);
  }
  return false;
}

