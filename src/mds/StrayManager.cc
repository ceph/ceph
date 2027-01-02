// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "StrayManager.h"
#include "BatchOp.h"
#include "MDSContext.h"
#include "MDSRank.h"
#include "Mutation.h"

#include "common/debug.h"
#include "common/perf_counters.h"

#include "mds/MDSRank.h"
#include "mds/MDCache.h"
#include "mds/MDLog.h"
#include "mds/CDir.h"
#include "mds/CDentry.h"
#include "mds/PurgeQueue.h"
#include "mds/ScrubStack.h"
#include "mds/SnapRealm.h"
#include "events/EUpdate.h"
#include "messages/MClientRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mds)

using namespace std;

static ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".cache.strays ";
}

class StrayManagerIOContext : public virtual MDSIOContextBase {
protected:
  StrayManager *sm;
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  explicit StrayManagerIOContext(StrayManager *sm_) : sm(sm_) {}
};

class StrayManagerLogContext : public virtual MDSLogContextBase {
protected:
  StrayManager *sm;
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  explicit StrayManagerLogContext(StrayManager *sm_) : sm(sm_) {}
};

class StrayManagerContext : public virtual MDSContext {
protected:
  StrayManager *sm;
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  explicit StrayManagerContext(StrayManager *sm_) : sm(sm_) {}
};


/**
 * Context wrapper for _purge_stray_purged completion
 */
class C_IO_PurgeStrayPurged : public StrayManagerIOContext {
  CDentry *dn;
  bool only_head;
public:
  C_IO_PurgeStrayPurged(StrayManager *sm_, CDentry *d, bool oh) : 
    StrayManagerIOContext(sm_), dn(d), only_head(oh) { }
  void finish(int r) override {
    ceph_assert(r == 0 || r == -ENOENT);
    sm->_purge_stray_purged(dn, only_head);
  }
  void print(ostream& out) const override {
    CInode *in = dn->get_projected_linkage()->get_inode();
    out << "purge_stray(" << in->ino() << ")";
  }
};


void StrayManager::purge(CDentry *dn)
{
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  CInode *in = dnl->get_inode();
  dout(10) << __func__ << " " << *dn << " " << *in << dendl;
  ceph_assert(!dn->is_replicated());

  // CHEAT.  there's no real need to journal our intent to purge, since
  // that is implicit in the dentry's presence and non-use in the stray
  // dir.  on recovery, we'll need to re-eval all strays anyway.
  
  SnapContext nullsnapc;

  PurgeItem item;
  item.ino = in->ino();
  item.stamp = ceph_clock_now();
  if (in->is_dir()) {
    item.action = PurgeItem::PURGE_DIR;
    item.fragtree = in->dirfragtree;
  } else {
    item.action = PurgeItem::PURGE_FILE;

    const SnapContext *snapc;
    SnapRealm *realm = in->find_snaprealm();
    if (realm) {
      dout(10) << " realm " << *realm << dendl;
      snapc = &realm->get_snap_context();
    } else {
      dout(10) << " NO realm, using null context" << dendl;
      snapc = &nullsnapc;
      ceph_assert(in->last == CEPH_NOSNAP);
    }

    const auto& pi = in->get_projected_inode();

    uint64_t to = 0;
    if (in->is_file()) {
      to = std::max(pi->size, pi->get_max_size());
      // when truncating a file, the filer does not delete stripe objects that are
      // truncated to zero. so we need to purge stripe objects up to the max size
      // the file has ever been.
      to = std::max(pi->max_size_ever, to);
    }

    item.size = to;
    item.layout = pi->layout;
    item.old_pools.reserve(pi->old_pools.size());
    for (const auto &p : pi->old_pools) {
      if (p != pi->layout.pool_id)
	item.old_pools.push_back(p);
    }
    item.snapc = *snapc;
  }

  purge_queue.push(item, new C_IO_PurgeStrayPurged(
        this, dn, false));
}

class C_PurgeStraysLogged : public StrayManagerLogContext {
  CDir *dir;
  std::vector<StrayManager::PurgedStray> strays;
  MutationRef mut;
public:
  C_PurgeStraysLogged(StrayManager *sm_, CDir *d,
		      std::vector<StrayManager::PurgedStray>&& s, MutationRef& m) :
    StrayManagerLogContext(sm_), dir(d), strays(std::move(s)), mut(m) { }
  void finish(int r) override {
    sm->_purge_strays_logged(dir, strays, mut);
  }
};

class C_TruncateStrayLogged : public StrayManagerLogContext {
  CDentry *dn;
  MutationRef mut;
public:
  C_TruncateStrayLogged(StrayManager *sm, CDentry *d, MutationRef& m) :
    StrayManagerLogContext(sm), dn(d), mut(m) {}
  void finish(int r) override {
    sm->_truncate_stray_logged(dn, mut);
  }
};

void StrayManager::_purge_stray_purged(
    CDentry *dn, bool only_head)
{
  CInode *in = dn->get_projected_linkage()->get_inode();
  dout(10) << "_purge_stray_purged " << *dn << " " << *in << dendl;

  logger->inc(l_mdc_strays_enqueued);
  num_strays_enqueuing--;
  logger->set(l_mdc_num_strays_enqueuing, num_strays_enqueuing);

  if (only_head) {
    /* This was a ::truncate */
    MutationRef mut(new MutationImpl());
    mut->ls = mds->mdlog->get_current_segment();
    
    auto pi = in->project_inode(mut);
    pi.inode->size = 0;
    pi.inode->max_size_ever = 0;
    pi.inode->client_ranges.clear();
    pi.inode->truncate_size = 0;
    pi.inode->truncate_from = 0;
    pi.inode->version = in->pre_dirty();
    pi.inode->client_ranges.clear();
    in->clear_clientwriteable();

    CDir *dir = dn->get_dir();
    auto pf = dir->project_fnode(mut);
    pf->version = dir->pre_dirty();

    EUpdate *le = new EUpdate(mds->mdlog, "purge_stray truncate");

    le->metablob.add_dir_context(dir);
    auto& dl = le->metablob.add_dir(dn->dir, true);
    le->metablob.add_primary_dentry(dl, dn, in, EMetaBlob::fullbit::STATE_DIRTY);

    mds->mdlog->submit_entry(le, new C_TruncateStrayLogged(this, dn, mut));
  } else {
    if (in->get_num_ref() != (int)in->is_dirty() ||
        dn->get_num_ref() !=
	  (int)dn->is_dirty() +
	  !!dn->state_test(CDentry::STATE_FRAGMENTING) +
	  !!in->get_num_ref() + 1 /* PIN_PURGING */) {
      // Nobody should be taking new references to an inode when it
      // is being purged (aside from it were 

      derr << "Rogue reference after purge to " << *dn << " " << *in << dendl;
      ceph_abort_msg("rogue reference to purging inode");
    }

    /*
     * Journal the removal together with the other strays of this dirfrag
     * purged meanwhile.  Nothing waits for it but the cache, so a short
     * delay costs nothing, while journaling each purge on its own costs
     * the MDS an event per unlinked file.
     */
    static constexpr size_t max_batch = 64;
    static constexpr double max_delay = 0.01;
    CDir *dir = dn->get_dir();
    auto& dns = purged_strays[dir];
    dns.push_back(dn);
    // A stopping rank caps its log once its strays are journaled; do not
    // hold any back for a timer that may fire after that.
    if (dns.size() >= max_batch || mds->is_stopping()) {
      auto batch = std::move(dns);
      purged_strays.erase(dir);
      _journal_purged_strays(dir, batch);
    } else if (!purged_strays_timer) {
      purged_strays_timer = mds->timer.add_event_after(
	max_delay, new LambdaContext([this](int) {
	  purged_strays_timer = nullptr;
	  _journal_purged_strays();
	}));
    }
  }
}

bool StrayManager::flush_purged_strays()
{
  if (purged_strays_timer) {
    mds->timer.cancel_event(purged_strays_timer);
    purged_strays_timer = nullptr;
  }
  // A stray that trim_lru() queued for delayed eval after this pass's
  // advance_delayed() would be purged, and journaled, after the cap.
  const bool idle = purged_strays.empty() && num_strays_enqueuing == 0 &&
                    num_strays_delayed == 0;
  _journal_purged_strays();
  return idle;
}

void StrayManager::_journal_purged_strays()
{
  auto all = std::move(purged_strays);
  purged_strays.clear();
  for (auto& [dir, dns] : all)
    _journal_purged_strays(dir, dns);
}

void StrayManager::_journal_purged_strays(CDir *dir,
					  const std::vector<CDentry*>& dns)
{
  dout(10) << __func__ << " " << dns.size() << " in " << *dir << dendl;

  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();

  // kill dentries.
  std::vector<PurgedStray> strays;
  strays.reserve(dns.size());
  for (auto dn : dns) {
    CInode *in = dn->get_projected_linkage()->get_inode();
    version_t pdv = dn->pre_dirty();
    dn->push_projected_linkage(); // NULL
    strays.push_back({dn, in, pdv});
  }

  EUpdate *le = new EUpdate(mds->mdlog, "purge_stray");

  // update dirfrag fragstat, rstat
  auto pf = dir->project_fnode(mut);
  pf->version = dir->pre_dirty();
  le->metablob.add_dir_context(dir);
  auto& dl = le->metablob.add_dir(dir, true);
  for (const auto& s : strays) {
    if (s.in->is_dir())
      pf->fragstat.nsubdirs--;
    else
      pf->fragstat.nfiles--;
    pf->rstat.sub(s.in->get_inode()->accounted_rstat);
    le->metablob.add_null_dentry(dl, s.dn, true);
    le->metablob.add_destroyed_inode(s.in->ino());
  }

  mds->mdlog->submit_entry(le, new C_PurgeStraysLogged(this, dir, std::move(strays), mut));
}

void StrayManager::_purge_strays_logged(CDir *dir, std::vector<PurgedStray>& strays,
					MutationRef& mut)
{
  dout(10) << "_purge_strays_logged " << strays.size() << " in " << *dir << dendl;
  ceph_assert(!dir->is_frozen_dir());

  // unlink
  std::vector<bool> new_dns;
  new_dns.reserve(strays.size());
  for (const auto& s : strays) {
    dout(20) << " " << *s.dn << " " << *s.in << dendl;
    ceph_assert(!s.in->state_test(CInode::STATE_RECOVERING));
    ceph_assert(s.dn->get_dir() == dir);
    bool new_dn = s.dn->is_new();
    new_dns.push_back(new_dn);
    ceph_assert(s.dn->get_projected_linkage()->is_null());
    dir->unlink_inode(s.dn, !new_dn);
    s.dn->pop_projected_linkage();
    s.dn->mark_dirty(s.pdv, mut->ls);
  }

  mut->apply();

  for (size_t i = 0; i < strays.size(); i++) {
    CDentry *dn = strays[i].dn;
    CInode *in = strays[i].in;

    in->state_clear(CInode::STATE_ORPHAN);
    dn->state_clear(CDentry::STATE_PURGING | CDentry::STATE_PURGINGPINNED);
    dn->put(CDentry::PIN_PURGING);

    // drop dentry?
    if (new_dns[i]) {
      dout(20) << " dn is new, removing" << dendl;
      dn->mark_clean();
      dir->remove_dentry(dn);
    }

    // drop inode
    inodeno_t ino = in->ino();
    if (in->is_dirty())
      in->mark_clean();
    mds->mdcache->remove_inode(in);

    dir->auth_unpin(this);

    if (mds->is_stopping())
      mds->mdcache->shutdown_export_stray_finish(ino);
  }
}

void StrayManager::enqueue(CDentry *dn, bool trunc)
{
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  ceph_assert(dnl);
  CInode *in = dnl->get_inode();
  ceph_assert(in);

  //remove inode from scrub stack if it is being purged
  if(mds->scrubstack->remove_inode_if_stacked(in)) {
    dout(20) << "removed " << *in << " from the scrub stack" << dendl;
  }

  /* We consider a stray to be purging as soon as it is enqueued, to avoid
   * enqueing it twice */
  dn->state_set(CDentry::STATE_PURGING);
  in->state_set(CInode::STATE_PURGING);

  /* We must clear this as soon as enqueuing it, to prevent the journal
   * expiry code from seeing a dirty parent and trying to write a backtrace */
  if (!trunc) {
    if (in->is_dirty_parent()) {
      in->clear_dirty_parent();
    }
  }

  dout(20) << __func__ << ": purging dn: " << *dn << dendl;

  if (!dn->state_test(CDentry::STATE_PURGINGPINNED)) {
    dn->get(CDentry::PIN_PURGING);
    dn->state_set(CDentry::STATE_PURGINGPINNED);
  }

  ++num_strays_enqueuing;
  logger->set(l_mdc_num_strays_enqueuing, num_strays_enqueuing);

  // Resources are available, acquire them and execute the purge
  _enqueue(dn, trunc);

  dout(10) << __func__ << ": purging this dentry immediately: "
    << *dn << dendl;
}

class C_RetryEnqueue : public StrayManagerContext {
  CDentry *dn;
  bool trunc;
  public:
    C_RetryEnqueue(StrayManager *sm_, CDentry *dn_, bool t) :
      StrayManagerContext(sm_), dn(dn_), trunc(t) { }
    void finish(int r) override {
      sm->_enqueue(dn, trunc);
    }
};

void StrayManager::_enqueue(CDentry *dn, bool trunc)
{
  ceph_assert(started);

  CDir *dir = dn->get_dir();
  if (!dir->can_auth_pin()) {
    dout(10) << " can't auth_pin (freezing?) " << *dir << ", waiting" << dendl;
    dir->add_waiter(CDir::WAIT_UNFREEZE, new C_RetryEnqueue(this, dn, trunc));
    return;
  }

  dn->get_dir()->auth_pin(this);
  if (trunc) {
    truncate(dn);
  } else {
    purge(dn);
  }
}

void StrayManager::queue_delayed(CDentry *dn)
{
  if (!started)
    return;

  if (dn->state_test(CDentry::STATE_EVALUATINGSTRAY))
    return;

  if (!dn->item_stray.is_on_list()) {
    delayed_eval_stray.push_back(&dn->item_stray);
    num_strays_delayed++;
    logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
  }
}

void StrayManager::advance_delayed()
{
  if (!started)
    return;

  while (!delayed_eval_stray.empty()) {
    CDentry *dn = delayed_eval_stray.front();
    dn->item_stray.remove_myself();
    num_strays_delayed--;

    if (dn->get_projected_linkage()->is_null()) {
      /* A special case: a stray dentry can go null if its inode is being
       * re-linked into another MDS's stray dir during a shutdown migration. */
      dout(4) << __func__ << ": delayed dentry is now null: " << *dn << dendl;
      continue;
    }

    eval_stray(dn);
  }
  logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
}

void StrayManager::set_num_strays(uint64_t num)
{
  ceph_assert(!started);
  num_strays = num;
  logger->set(l_mdc_num_strays, num_strays);
}

void StrayManager::notify_stray_created()
{
  num_strays++;
  logger->set(l_mdc_num_strays, num_strays);
  logger->inc(l_mdc_strays_created);
}

void StrayManager::notify_stray_removed()
{
  num_strays--;
  logger->set(l_mdc_num_strays, num_strays);
}

struct C_EvalStray : public StrayManagerContext {
  CDentry *dn;
  C_EvalStray(StrayManager *sm_, CDentry *d) : StrayManagerContext(sm_), dn(d) {}
  void finish(int r) override {
    sm->eval_stray(dn);
  }
};

struct C_MDC_EvalStray : public StrayManagerContext {
  CDentry *dn;
  C_MDC_EvalStray(StrayManager *sm_, CDentry *d) : StrayManagerContext(sm_), dn(d) {}
  void finish(int r) override {
    sm->eval_stray(dn);
  }
};

bool StrayManager::_eval_stray(CDentry *dn, const MutationImpl *mut)
{
  dout(10) << "eval_stray " << *dn << dendl;
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  ceph_assert(dnl->is_primary());
  dout(10) << " inode is " << *dnl->get_inode() << dendl;
  CInode *in = dnl->get_inode();
  ceph_assert(in);
  ceph_assert(!in->state_test(CInode::STATE_REJOINUNDEF));

  // The only dentries elegible for purging are those
  // in the stray directories
  ceph_assert(dn->get_dir()->get_inode()->is_stray());

  // Inode may not pass through this function if it
  // was already identified for purging (i.e. cannot
  // call eval_stray() after purge()
  ceph_assert(!dn->state_test(CDentry::STATE_PURGING));

  if (!dn->is_auth())
    return false;

  if (!started)
    return false;

  if (dn->item_stray.is_on_list()) {
    dn->item_stray.remove_myself();
    num_strays_delayed--;
    logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
  }

  // purge?
  if (in->get_inode()->nlink <= 0) {
    // past snaprealm parents imply snapped dentry remote links.
    // only important for directories.  normal file data snaps are handled
    // by the object store.
    if (in->snaprealm) {
      in->snaprealm->prune_past_parent_snaps();
      in->purge_stale_snap_data(in->snaprealm->get_snaps());
    }
    if (in->is_dir()) {
      if (in->snaprealm && in->snaprealm->has_past_parent_snaps()) {
	dout(20) << "  directory has past parents "
		 << in->snaprealm << dendl;
	if (in->state_test(CInode::STATE_MISSINGOBJS)) {
	  mds->clog->error() << "previous attempt at committing dirfrag of ino "
			     << in->ino() << " has failed, missing object";
	  mds->handle_write_error(-ENOENT);
	}
	return false;  // not until some snaps are deleted.
      }

      mds->mdcache->clear_dirty_bits_for_stray(in);

      if (!in->remote_parents.empty()) {
	// unlink any stale remote dentries (both snap and non-snap).
	// When nlink <= 0, the inode has been fully deleted and all
	// remote parents are stale.  Snap dentries are created during
	// snapshot operations; non-snap dentries may remain from
	// incomplete hardlink cleanup (e.g. after MDS failover).
	for (auto it = in->remote_parents.begin(); it != in->remote_parents.end(); ) {
	  CDentry *remote_dn = *it;
	  ++it;
	  dout(10) << __func__ << ": unlinking stale remote "
	           << (remote_dn->last != CEPH_NOSNAP ? "snap " : "")
	           << "dentry " << *remote_dn << dendl;
	  remote_dn->unlink_remote(remote_dn->get_linkage());
	}
      }
    }
    if (dn->is_replicated()) {
      dout(20) << " replicated" << dendl;
      return false;
    }
    if (dn->is_any_leases() || in->is_any_caps()) {
      dout(20) << " caps | leases" << dendl;
      return false;  // wait
    }
    if (in->state_test(CInode::STATE_NEEDSRECOVER) ||
	in->state_test(CInode::STATE_RECOVERING)) {
      dout(20) << " pending recovery" << dendl;
      return false;  // don't mess with file size probing
    }
    if (in->get_num_ref() > (int)in->is_dirty() + (int)in->is_dirty_parent()) {
      dout(20) << " too many inode refs" << dendl;
      return false;
    }
    if (dn->get_num_ref() > (int)dn->is_dirty() + !!in->get_num_ref()) {
      dout(20) << " too many dn refs" << dendl;
      return false;
    }
    // don't purge multiversion inode with snap data
    if (in->snaprealm && in->snaprealm->has_past_parent_snaps() &&
	in->is_any_old_inodes()) {
      // A file with snapshots: we will truncate the HEAD revision
      // but leave the metadata intact.
      ceph_assert(!in->is_dir());
      dout(20) << " file has past parents "
        << in->snaprealm << dendl;
      if (in->is_file() && in->get_projected_inode()->size > 0) {
	enqueue(dn, true); // truncate head objects    
      }
    } else {
      // A straightforward file, ready to be purged.  Enqueue it.
      if (in->is_dir()) {
	in->close_dirfrags();
      }

      enqueue(dn, false);
    }

    return true;
  } else {
    /*
     * Where a stray has some links, they should be remotes, check
     * if we can do anything with them if we happen to have them in
     * cache.
     */
    _eval_stray_remote(dn, NULL, mut);
    return false;
  }
}

void StrayManager::activate()
{
  dout(10) << __func__ << dendl;
  started = true;
  purge_queue.activate();
}

bool StrayManager::eval_stray(CDentry *dn, const MutationImpl *mut)
{
  // avoid nested eval_stray
  if (dn->state_test(CDentry::STATE_EVALUATINGSTRAY))
      return false;

  dn->state_set(CDentry::STATE_EVALUATINGSTRAY);
  bool ret = _eval_stray(dn, mut);
  dn->state_clear(CDentry::STATE_EVALUATINGSTRAY);
  return ret;
}

void StrayManager::eval_remote(CDentry *remote_dn)
{
  dout(10) << __func__ << " " << *remote_dn << dendl;

  CDentry::linkage_t *dnl = remote_dn->get_projected_linkage();
  ceph_assert(dnl->is_remote());
  CInode *in = dnl->get_inode();

  if (!in) {
    dout(20) << __func__ << ": no inode, cannot evaluate" << dendl;
    return;
  }

  if (remote_dn->last != CEPH_NOSNAP) {
    dout(20) << __func__ << ": snap dentry, cannot evaluate" << dendl;
    return;
  }

  // refers to stray?
  CDentry *primary_dn = in->get_projected_parent_dn();
  ceph_assert(primary_dn != NULL);
  if (primary_dn->get_dir()->get_inode()->is_stray()) {
    _eval_stray_remote(primary_dn, remote_dn);
  } else {
    dout(20) << __func__ << ": inode's primary dn not stray" << dendl;
  }
}

class C_RetryEvalRemote : public StrayManagerContext {
  CDentry *dn;
  public:
    C_RetryEvalRemote(StrayManager *sm_, CDentry *dn_) :
      StrayManagerContext(sm_), dn(dn_) {
      dn->get(CDentry::PIN_PTRWAITER);
    }
    void finish(int r) override {
      if (dn->get_projected_linkage()->is_remote())
	sm->eval_remote(dn);
      dn->put(CDentry::PIN_PTRWAITER);
    }
};

void StrayManager::_eval_stray_remote(CDentry *stray_dn, CDentry *remote_dn,
				      const MutationImpl *mut)
{
  dout(20) << __func__ << " " << *stray_dn << dendl;
  ceph_assert(stray_dn != NULL);
  ceph_assert(stray_dn->get_dir()->get_inode()->is_stray());
  CDentry::linkage_t *stray_dnl = stray_dn->get_projected_linkage();
  ceph_assert(stray_dnl->is_primary());
  CInode *stray_in = stray_dnl->get_inode();
  ceph_assert(stray_in->last == CEPH_NOSNAP);

  if (stray_in->get_inode()->nlink <= 0) {
    /*
     * When nlink reaches 0, the inode has been fully deleted and is
     * pending purge from the stray directory.  Any remote parents that
     * still point here are stale dentries that haven't been cleaned
     * up yet (e.g. after an MDS failover, stale remote dentries may
     * still reside on disk and get loaded during dirfrag fetch).
     *
     * We must NOT attempt to reintegrate a stray with nlink <= 0,
     * because reintegration assumes at least one valid hard link
     * remains.  Instead, just return; the normal _eval_stray path
     * will handle cleanup when it processes this inode via the
     * nlink <= 0 purge path.
     */
    dout(10) << __func__ << ": stray inode " << *stray_in
             << " nlink <= 0, skipping reintegration" << dendl;
    return;
  }

  /* If no remote_dn hinted, pick one arbitrarily */
  if (remote_dn == NULL) {
    if (!stray_in->remote_parents.empty()) {
      for (const auto &dn : stray_in->remote_parents) {
	if (dn->last == CEPH_NOSNAP && !dn->is_projected()) {
	  if (dn->is_auth()) {
	    remote_dn = dn;
	    if (remote_dn->dir->can_auth_pin())
	      break;
	  } else if (!remote_dn) {
	    remote_dn = dn;
	  }
	}
      }
    }
    if (!remote_dn) {
      dout(20) << __func__ << ": not reintegrating (no remote parents in cache)" << dendl;
      return;
    }
  }
  ceph_assert(remote_dn->last == CEPH_NOSNAP);
  // NOTE: we repeat this check in _rename(), since our submission path is racey.
  if (!remote_dn->is_projected()) {
    if (remote_dn->is_auth()) {
      if (remote_dn->dir->can_auth_pin()) {
	reintegrate_stray(stray_dn, remote_dn, mut);
      } else {
	remote_dn->dir->add_waiter(CDir::WAIT_UNFREEZE, new C_RetryEvalRemote(this, remote_dn));
	dout(20) << __func__ << ": not reintegrating (can't authpin remote parent)" << dendl;
      }

    } else if (stray_dn->is_auth()) {
      migrate_stray(stray_dn, remote_dn->authority().first);
    } else {
      dout(20) << __func__ << ": not reintegrating" << dendl;
    }
  } else {
    // don't do anything if the remote parent is projected, or we may
    // break user-visible semantics!
    dout(20) << __func__ << ": not reintegrating (projected)" << dendl;
  }
}

void StrayManager::reintegrate_stray(CDentry *straydn, CDentry *rdn,
				     const MutationImpl *mut)
{
  dout(10) << __func__ << " " << *straydn << " to " << *rdn << dendl;

  if (straydn->reintegration_reqid) {
    dout(20) << __func__ << ": stray dentry " << *straydn
             << " is already under reintegrating" << dendl;
    return;
  }

  mds_rank_t to = rdn->authority().first;
  if (!mds->mdsmap->is_up(to)) {
    // send_message_mds() would drop the request and nothing would reply
    dout(10) << __func__ << ": mds." << to << " is not up" << dendl;
    return;
  }

  /*
   * Check for lock contention on both the source stray dentry and the
   * destination dentry before sending the internal rename.  The rename
   * will try to xlock both source and dest dentries, and wrlock both
   * parent directories' filelock/nestlock.  If a client operation
   * (lookup, unlink) already holds or is waiting for a conflicting lock
   * on either dentry, the rename will block and become a slow request.
   * Defer the reintegration — it will be retried the next time a
   * dentry link operation on the remote parent triggers eval_remote().
   *
   * Check both the current lock state (held) and the waiter queue
   * (waiting).  A lock that is currently held but has no waiters yet
   * would pass a waiter-only check, but the rename would still block
   * trying to acquire it.  Likewise the source stray dentry may be
   * under contention from a client holding caps on the stray inode.
   *
   * An unlink or rename evaluates the stray it created before it drops
   * its locks.  Its own xlock on the stray dentry is not contention: it
   * is dropped before the rename is handled.
   */
  auto has_lock_contention = [mut](CDentry *dn) -> bool {
    if (!dn->is_auth())
      return false;
    // lock is currently held in a conflicting mode
    if (dn->lock.is_rdlocked() ||
        dn->lock.is_wrlocked() ||
        dn->lock.get_num_xlocks() > (mut && mut->is_xlocked(&dn->lock) ? 1 : 0))
      return true;
    // lock has waiters queued for conflicting modes
    if (dn->lock.is_waiter_for(SimpleLock::WAIT_WR) ||
        dn->lock.is_waiter_for(SimpleLock::WAIT_XLOCK))
      return true;
    return false;
  };

  if (has_lock_contention(rdn)) {
    dout(10) << __func__ << ": dest dentry " << *rdn
             << " has lock contention, deferring" << dendl;
    return;
  }
  if (has_lock_contention(straydn)) {
    dout(10) << __func__ << ": stray dentry " << *straydn
             << " has lock contention, deferring" << dendl;
    return;
  }

  logger->inc(l_mdc_strays_reintegrated);

  // rename it to remote linkage .
  filepath src(straydn->get_name(), straydn->get_dir()->ino());
  filepath dst(rdn->get_name(), rdn->get_dir()->ino());

  ceph_tid_t tid = mds->issue_tid();

  auto req = make_message<MClientRequest>(CEPH_MDS_OP_RENAME);
  req->set_filepath(dst);
  req->set_filepath2(src);
  req->set_tid(tid);

  auto ptr = std::make_unique<StrayEvalRequest>(CEPH_MDS_OP_RENAME, tid, straydn, to);
  mds->internal_client_requests.emplace(tid, std::move(ptr));

  mds->send_message_mds(req, to);
}

void StrayManager::migrate_stray(CDentry *dn, mds_rank_t to)
{
  dout(10) << __func__ << " " << *dn << " to mds." << to << dendl;

  if (dn->reintegration_reqid) {
    dout(20) << __func__ << ": stray dentry " << *dn
             << " is already under migrating" << dendl;
    return;
  }

  if (!mds->mdsmap->is_up(to)) {
    // send_message_mds() would drop the request and nothing would reply
    dout(10) << __func__ << ": mds." << to << " is not up" << dendl;
    return;
  }

  logger->inc(l_mdc_strays_migrated);

  // rename it to another mds.
  inodeno_t dirino = dn->get_dir()->ino();
  ceph_assert(MDS_INO_IS_STRAY(dirino));

  filepath src(dn->get_name(), dirino);
  filepath dst(dn->get_name(), MDS_INO_STRAY(to, MDS_INO_STRAY_INDEX(dirino)));

  ceph_tid_t tid = mds->issue_tid();

  auto req = make_message<MClientRequest>(CEPH_MDS_OP_RENAME);
  req->set_filepath(dst);
  req->set_filepath2(src);
  req->set_tid(tid);

  auto ptr = std::make_unique<StrayEvalRequest>(CEPH_MDS_OP_RENAME, tid, dn, to);
  mds->internal_client_requests.emplace(tid, std::move(ptr));

  mds->send_message_mds(req, to);
}

void StrayManager::drop_requests_to(mds_rank_t who)
{
  std::vector<inodeno_t> migrating;
  auto& reqs = mds->internal_client_requests;
  for (auto it = reqs.begin(); it != reqs.end(); ) {
    auto req = dynamic_cast<StrayEvalRequest*>(it->second.get());
    if (!req || req->get_target() != who) {
      ++it;
      continue;
    }
    CDentry *dn = req->dentry;
    dout(5) << __func__ << ": mds." << who << " will not reply to tid "
            << it->first << ", dropping it for " << *dn << dendl;
    auto dnl = dn->get_projected_linkage();
    if (dnl->is_primary())
      migrating.push_back(dnl->get_inode()->ino());
    // releases the dentry
    it = reqs.erase(it);
  }

  // a stopping mds waits for each stray it migrates, see
  // MDCache::shutdown_export_strays(). A rename that send_message_mds()
  // deferred until the target was active may still go out later. If it
  // moves the stray first, the next migration gets -ENOENT, and its
  // reply releases that request.
  if (mds->is_stopping()) {
    for (auto ino : migrating)
      mds->mdcache->shutdown_export_stray_finish(ino);
  }
}

StrayManager::StrayManager(MDSRank *mds, PurgeQueue &purge_queue_)
  : delayed_eval_stray(member_offset(CDentry, item_stray)),
    mds(mds), purge_queue(purge_queue_)
{
  ceph_assert(mds != NULL);
}

void StrayManager::truncate(CDentry *dn)
{
  const CDentry::linkage_t *dnl = dn->get_projected_linkage();
  const CInode *in = dnl->get_inode();
  ceph_assert(in);
  dout(10) << __func__ << ": " << *dn << " " << *in << dendl;
  ceph_assert(!dn->is_replicated());

  const SnapRealm *realm = in->find_snaprealm();
  ceph_assert(realm);
  dout(10) << " realm " << *realm << dendl;
  const SnapContext *snapc = &realm->get_snap_context();

  uint64_t to = std::max(in->get_inode()->size, in->get_inode()->get_max_size());
  // when truncating a file, the filer does not delete stripe objects that are
  // truncated to zero. so we need to purge stripe objects up to the max size
  // the file has ever been.
  to = std::max(in->get_inode()->max_size_ever, to);

  ceph_assert(to > 0);

  PurgeItem item;
  item.action = PurgeItem::TRUNCATE_FILE;
  item.ino = in->ino();
  item.layout = in->get_inode()->layout;
  item.snapc = *snapc;
  item.size = to;
  item.stamp = ceph_clock_now();

  purge_queue.push(item, new C_IO_PurgeStrayPurged(
        this, dn, true));
}

void StrayManager::_truncate_stray_logged(CDentry *dn, MutationRef& mut)
{
  CInode *in = dn->get_projected_linkage()->get_inode();

  dout(10) << __func__ << ": " << *dn << " " << *in << dendl;

  mut->apply();

  in->state_clear(CInode::STATE_PURGING);
  dn->state_clear(CDentry::STATE_PURGING | CDentry::STATE_PURGINGPINNED);
  dn->put(CDentry::PIN_PURGING);

  dn->get_dir()->auth_unpin(this);

  eval_stray(dn);

  if (!dn->state_test(CDentry::STATE_PURGING) &&  mds->is_stopping())
    mds->mdcache->shutdown_export_stray_finish(in->ino());
}

