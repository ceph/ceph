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

#include "MDLog.h"
#include "MDSRank.h"
#include "MDCache.h"
#include "LogEvent.h"
#include "MDSContext.h"

#include "osdc/Journaler.h"
#include "mds/JournalPointer.h"

#include "common/debug.h"
#include "common/entity_name.h"
#include "common/perf_counters.h"
#include "common/Cond.h"
#include "common/ceph_time.h"

#include "events/ESubtreeMap.h"
#include "osdc/Objecter.h"
#include "events/ESegment.h"
#include "events/ELid.h"

#include "common/config.h"
#include "common/errno.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".log "

using namespace std;

MDLog::MDLog(MDSRank* m)
  :
    mds(m),
    replay_thread(this),
    recovery_thread(this),
    submit_thread(this),
    log_trim_counter(DecayCounter(g_conf().get_val<double>("mds_log_trim_decay_rate")))
{
  debug_subtrees = g_conf().get_val<bool>("mds_debug_subtrees");
  event_large_threshold = g_conf().get_val<uint64_t>("mds_log_event_large_threshold");
  events_per_segment = g_conf().get_val<uint64_t>("mds_log_events_per_segment");
  pause = g_conf().get_val<bool>("mds_log_pause");
  max_segments = g_conf().get_val<uint64_t>("mds_log_max_segments");
  max_events = g_conf().get_val<int64_t>("mds_log_max_events");
  skip_corrupt_events = g_conf().get_val<bool>("mds_log_skip_corrupt_events");
  skip_unbounded_events = g_conf().get_val<bool>("mds_log_skip_unbounded_events");
  log_warn_factor = g_conf().get_val<double>("mds_log_warn_factor");
  minor_segments_per_major_segment = g_conf().get_val<uint64_t>("mds_log_minor_segments_per_major_segment");
  safe_batch = g_conf().get_val<bool>("mds_log_safe_batch");
  safe_batch_max = g_conf().get_val<uint64_t>("mds_log_safe_batch_max");
  safe_batch_max_us = g_conf().get_val<uint64_t>("mds_log_safe_batch_max_us");
  upkeep_thread = std::thread(&MDLog::log_trim_upkeep, this);
}

MDLog::~MDLog()
{
  if (journaler) { delete journaler; journaler = 0; }
  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = 0;
  }
}

void MDLog::create_logger()
{
  PerfCountersBuilder plb(g_ceph_context, "mds_log", l_mdl_first, l_mdl_last);

  plb.add_u64_counter(l_mdl_evadd, "evadd", "Events submitted", "subm",
                      PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64(l_mdl_ev, "ev", "Events", "evts",
              PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64(l_mdl_seg, "seg", "Segments", "segs",
              PerfCountersBuilder::PRIO_INTERESTING);

  plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  plb.add_u64(l_mdl_evlrg, "evlrg", "Large events");
  plb.add_u64(l_mdl_evexg, "evexg", "Expiring events");
  plb.add_u64(l_mdl_evexd, "evexd", "Current expired events");
  plb.add_u64(l_mdl_segexg, "segexg", "Expiring segments");
  plb.add_u64(l_mdl_segexd, "segexd", "Current expired segments");
  plb.add_u64(l_mdl_segmjr, "segmjr", "Major Segments");
  plb.add_u64_counter(l_mdl_replayed, "replayed", "Events replayed",
		      "repl", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_time_avg(l_mdl_jlat, "jlat", "Journaler flush latency");
  plb.add_time_avg(l_mdl_smap_build, "smap_build",
                   "Time to build a subtree map (holding mds_lock)");
  plb.add_time_avg(l_mdl_smap_encode, "smap_encode",
                   "Time to encode a subtree map (submit thread)");
  plb.add_u64(l_mdl_smap_bytes, "smap_bytes",
              "Size of the last subtree map", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64(l_mdl_smap_seg_bytes, "smap_seg_bytes",
              "Journal bytes from the previous subtree map to the last one",
              NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64(l_mdl_smap_subtrees, "smap_subtrees", "Subtrees in the last subtree map");
  plb.add_u64(l_mdl_smap_bounds, "smap_bounds", "Subtree bounds in the last subtree map");
  plb.add_u64(l_mdl_smap_dirs, "smap_dirs", "Dirfrags in the last subtree map");
  plb.add_u64(l_mdl_smap_inodes, "smap_inodes", "Inodes in the last subtree map");
  plb.add_u64(l_mdl_smap_ckpt_set, "smap_ckpt_set",
              "Checkpoint keys set by the last subtree map");
  plb.add_u64(l_mdl_smap_ckpt_rm, "smap_ckpt_rm",
              "Checkpoint keys removed by the last subtree map");
  plb.add_time_avg(l_mdl_smap_ckpt_commit, "smap_ckpt_commit",
                   "Time to move the subtree map checkpoint forward");
  plb.add_time_avg(l_mdl_smap_ckpt_load, "smap_ckpt_load",
                   "Time to load the subtree map checkpoint");
  plb.add_u64_counter(l_mdl_evex, "evex", "Total expired events");
  plb.add_u64_counter(l_mdl_evtrm, "evtrm", "Trimmed events");
  plb.add_u64_counter(l_mdl_segadd, "segadd", "Segments added");
  plb.add_u64_counter(l_mdl_segex, "segex", "Total expired segments");
  plb.add_u64_counter(l_mdl_segtrm, "segtrm", "Trimmed segments");

  plb.set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);
  plb.add_u64(l_mdl_expos, "expos", "Journaler xpire position");
  plb.add_u64(l_mdl_wrpos, "wrpos", "Journaler  write position");
  plb.add_u64(l_mdl_rdpos, "rdpos", "Journaler  read position");

  // logger
  logger = plb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(logger);
}

void MDLog::set_write_iohint(unsigned iohint_flags)
{
  journaler->set_write_iohint(iohint_flags);
}

class C_MDL_WriteError : public MDSIOContextBase {
  protected:
  MDLog *mdlog;
  MDSRank *get_mds() override {return mdlog->mds;}

  void finish(int r) override {
    MDSRank *mds = get_mds();
    // assume journal is reliable, so don't choose action based on
    // g_conf()->mds_action_on_write_error.
    if (r == -EBLOCKLISTED) {
      derr << "we have been blocklisted (fenced), respawning..." << dendl;
      mds->respawn();
    } else {
      derr << "unhandled error " << cpp_strerror(r) << ", shutting down..." << dendl;
      // Although it's possible that this could be something transient,
      // it's severe and scary, so disable this rank until an administrator
      // intervenes.
      mds->clog->error() << "Unhandled journal write error on MDS rank " <<
        mds->get_nodeid() << ": " << cpp_strerror(r) << ", shutting down.";
      mds->damaged();
      ceph_abort();  // damaged should never return
    }
  }

  public:
  explicit C_MDL_WriteError(MDLog *m) :
    MDSIOContextBase(false), mdlog(m) {}
  void print(ostream& out) const override {
    out << "mdlog_write_error";
  }
};


class C_MDL_WriteHead : public MDSIOContextBase {
public:
  explicit C_MDL_WriteHead(MDLog* m)
    : MDSIOContextBase(true)
    , mdlog(m)
    {}
  void print(ostream& out) const override {
    out << "mdlog_write_head";
  }
protected:
  void finish(int r) override {
    mdlog->finish_head_waiters();
  }
  MDSRank *get_mds() override {return mdlog->mds;}

  MDLog *mdlog;
};

void MDLog::finish_head_waiters()
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  auto&& last_committed = journaler->get_last_committed();
  auto& expire_pos = last_committed.expire_pos;

  dout(20) << __func__ << " expire_pos=" << std::hex << expire_pos << dendl;

  {
    auto last = waiting_for_expire.upper_bound(expire_pos);
    for (auto it = waiting_for_expire.begin(); it != last; it++) {
      finish_contexts(g_ceph_context, it->second);
    }
    waiting_for_expire.erase(waiting_for_expire.begin(), last);
  }

  if (smap_ckpt_head_wait) {
    smap_ckpt_head_wait = false;
    mds->queue_waiter(new MDSInternalContextWrapper(mds,
      new LambdaContext([this](int) {
        maybe_advance_subtree_ckpt();
      })));
  }
}

void MDLog::write_head(MDSContext *c) 
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  auto&& last_written = journaler->get_last_written();
  auto expire_pos = journaler->get_expire_pos();
  dout(10) << __func__ << " last_written=" << last_written << " current expire_pos=" << std::hex << expire_pos << dendl;

  if (last_written.expire_pos < expire_pos) {
    if (c != NULL) {
      dout(25) << __func__ << " queueing waiter " << c << dendl;
      waiting_for_expire[expire_pos].push_back(c);
    }

    auto* fin = new C_MDL_WriteHead(this);
    journaler->write_head(fin);
  } else {
    if (c) {
      c->complete(0);
    }
  }
}

uint64_t MDLog::get_read_pos() const
{
  return journaler->get_read_pos(); 
}

uint64_t MDLog::get_write_pos() const
{
  return journaler->get_write_pos(); 
}

uint64_t MDLog::get_safe_pos() const
{
  return journaler->get_write_safe_pos(); 
}

// estimate the replay completion time based on mdlog journal pointers
EstimatedReplayTime MDLog::get_estimated_replay_finish_time() {
  ceph_assert(mds->is_replay());

  EstimatedReplayTime estimated_time{0, std::chrono::seconds::zero(), std::chrono::seconds::zero()};
  if (!journaler) {
    return estimated_time;
  }

  auto read_pos = journaler->get_read_pos();
  auto write_pos = journaler->get_write_pos();
  auto trimmed_pos = journaler->get_trimmed_pos();

  dout(20) << __func__ << ": read_pos=" << read_pos << ", write_pos="
	   << write_pos << ", trimmed_pos=" << trimmed_pos << dendl;

  if (read_pos == trimmed_pos || write_pos == trimmed_pos) {
    return estimated_time;
  }

  auto total_bytes = write_pos - trimmed_pos;
  double percent_complete = ((double)(read_pos - trimmed_pos)) / (double)total_bytes;
  auto elapsed_time = std::chrono::duration_cast<std::chrono::seconds>
    (ceph::coarse_mono_clock::now() - replay_start_time);
  auto time = ((1 - percent_complete) / percent_complete) * elapsed_time;

  dout(20) << __func__ << "percent_complete=" << percent_complete
	   << ", elapsed_time=" << elapsed_time
	   << ", estimated_time=" << std::chrono::round<std::chrono::seconds>(time)
	   << dendl;

  estimated_time.percent_complete = percent_complete * 100;
  estimated_time.elapsed_time = elapsed_time;
  estimated_time.estimated_time = std::chrono::round<std::chrono::seconds>(time);
  dout(20) << __func__ << "estimated_time.percent_complete=" << estimated_time.percent_complete
	   << ", estimated_time.elapsed_time=" << estimated_time.elapsed_time
	   << ", estimated_time.estimated_time=" << estimated_time.estimated_time
	   << dendl;
  return estimated_time;
}

void MDLog::create(MDSContext *c)
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  dout(5) << "create empty log" << dendl;

  C_GatherBuilder gather(g_ceph_context);
  // This requires an OnFinisher wrapper because Journaler will call back the completion for write_head inside its own lock
  // XXX but should maybe that be handled inside Journaler?
  gather.set_finisher(new C_IO_Wrapper(mds, c));

  // The inode of the default Journaler we will create
  ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();

  // Instantiate Journaler and start async write to RADOS
  ceph_assert(journaler == NULL);
  journaler = new Journaler("mdlog", ino, mds->get_metadata_pool(),
                            CEPH_FS_ONDISK_MAGIC, mds->objecter, logger,
                            l_mdl_jlat, mds->finisher);
  ceph_assert(journaler->is_readonly());
  journaler->set_write_error_handler(new C_MDL_WriteError(this));
  journaler->set_writeable();
  journaler->create(&mds->mdcache->default_log_layout, g_conf()->mds_journal_format);
  journaler->write_head(gather.new_sub());

  // Async write JournalPointer to RADOS
  JournalPointer jp(mds->get_nodeid(), mds->get_metadata_pool());
  jp.front = ino;
  jp.back = 0;
  jp.save(mds->objecter, gather.new_sub());

  gather.activate();

  logger->set(l_mdl_expos, journaler->get_expire_pos());
  logger->set(l_mdl_wrpos, journaler->get_write_pos());

  submit_thread.create("mds-log-submit");
}

void MDLog::open(MDSContext *c)
{
  dout(5) << "open discovering log bounds" << dendl;

  ceph_assert(!recovery_thread.is_started());
  recovery_thread.set_completion(c);
  recovery_thread.create("mds-log-recvr");

  submit_thread.create("mds-log-submit");
  // either append() or replay() will follow.
}

/**
 * Final part of reopen() procedure, after recovery_thread
 * has done its thing we call append()
 */
class C_ReopenComplete : public MDSInternalContext {
  MDLog *mdlog;
  MDSContext *on_complete;
public:
  C_ReopenComplete(MDLog *mdlog_, MDSContext *on_complete_) : MDSInternalContext(mdlog_->mds), mdlog(mdlog_), on_complete(on_complete_) {}
  void finish(int r) override {
    mdlog->append();
    on_complete->complete(r);
  }
};

/**
 * Given that open() has been called in the past, go through the journal
 * recovery procedure again, potentially reformatting the journal if it
 * was in an old format.
 */
void MDLog::reopen(MDSContext *c)
{
  dout(5) << "reopen" << dendl;

  // Because we will call append() at the completion of this, check that we have already
  // read the whole journal.
  ceph_assert(journaler != NULL);
  ceph_assert(journaler->get_read_pos() == journaler->get_write_pos());

  delete journaler;
  journaler = NULL;

  // recovery_thread was started at some point in the past.  Although
  // it has called it's completion if we made it back here, it might
  // still not have been cleaned up: join it.
  recovery_thread.join();

  recovery_thread.set_completion(new C_ReopenComplete(this, c));
  recovery_thread.create("mds-log-reopen");
}

void MDLog::append()
{
  dout(5) << "append positioning at end and marking writeable" << dendl;
  journaler->set_read_pos(journaler->get_write_pos());
  journaler->set_expire_pos(journaler->get_write_pos());
  
  journaler->set_writeable();

  logger->set(l_mdl_expos, journaler->get_write_pos());
}



// -------------------------------------------------

LogSegmentRef const& MDLog::_start_new_segment(SegmentBoundary* sb)
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  auto ls = std::make_shared<LogSegment>(event_seq);
  segments[event_seq] = ls;
  logger->inc(l_mdl_segadd);
  logger->set(l_mdl_seg, segments.size());
  sb->set_seq(event_seq);

  dout(20) << __func__ << ": starting new segment " << *ls << dendl;

  // Adjust to next stray dir
  if (!mds->is_stopping()) {
    mds->mdcache->advance_stray();
  }
  return segments[event_seq];
}

LogSegment::seq_t MDLog::_submit_entry(LogEvent *le, MDSLogContextBase* c)
{
  dout(20) << __func__ << " " << *le << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  ceph_assert(!mds->is_any_replay());
  ceph_assert(!mds_is_shutting_down);

  event_seq++;

  if (auto sb = dynamic_cast<SegmentBoundary*>(le); sb) {
    auto ls = _start_new_segment(sb);
    if (sb->is_major_segment_boundary()) {
      major_segments.insert(ls->seq);
      logger->set(l_mdl_segmjr, major_segments.size());
      minor_segments_since_last_major_segment = 0;
    } else {
      ++minor_segments_since_last_major_segment;
    }
  }

  EMetaBlob *metablob = le->get_metablob();
  if (metablob) {
    for (auto& in : metablob->get_touched_inodes()) {
      in->last_journaled = event_seq;
    }
  }

  // let the event register itself in the segment
  ceph_assert(!segments.empty());
  auto&& ls = segments.rbegin()->second;
  ls->num_events++;

  le->_segment = ls;
  le->update_segment();

  if (le->get_type() == EVENT_SUBTREEMAP) {
    auto sle = static_cast<ESubtreeMap*>(le);
    if (sle->ckpt) {
      ls->smap_ckpt = sle->ckpt;
      mds->mdcache->note_smap_ckpt_journaled(ls->seq);
      logger->set(l_mdl_smap_ckpt_set, sle->ckpt->set.size());
      logger->set(l_mdl_smap_ckpt_rm, sle->ckpt->rm.size());
    }
  }
  le->set_stamp(ceph_clock_now());

  mdsmap_up_features = mds->mdsmap->get_up_features();
  pending_events[ls->seq].push_back(PendingEvent(le, c));
  num_events++;

  if (logger) {
    logger->inc(l_mdl_evadd);
    logger->set(l_mdl_ev, num_events);
  }

  unflushed++;
  return event_seq;
}

void MDLog::_segment_upkeep()
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  uint64_t period = journaler->get_layout_period();
  auto ls = get_current_segment();
  // start a new segment?
  if (minor_segments_since_last_major_segment > minor_segments_per_major_segment) {
    dout(10) << __func__ << ": starting new major segment, current " << *ls << dendl;
    auto sle = mds->mdcache->create_subtree_map();
    _submit_entry(sle, NULL);
  } else if (ls->end/period != ls->offset/period || ls->num_events >= events_per_segment) {
    dout(10) << __func__ << ": starting new segment, current " << *ls << dendl;
    auto sb = new ESegment();
    _submit_entry(sb, nullptr);
  } else if (debug_subtrees && ls->num_events > 1) {
    // debug: journal this every time to catch subtree replay bugs.
    // use a different event id so it doesn't get interpreted as a
    // LogSegment boundary on replay.
    dout(10) << __func__ << ": creating test subtree map" << dendl;
    auto sle = mds->mdcache->create_subtree_map(true);
    sle->set_type(EVENT_SUBTREEMAP_TEST);
    _submit_entry(sle, NULL);
  }
}

/*
 * Count what a subtree map holds.  With mds_debug_subtree_map_stats, also
 * break its encoded size down by part; this encodes the parts once more,
 * holding mds_lock, so it is for debugging only.
 */
void MDLog::note_subtree_map(ESubtreeMap *sle, utime_t build)
{
  const EMetaBlob& mb = sle->metablob;
  uint64_t nbounds = 0, ninodes = mb.roots.size();
  for (const auto& [df, bounds] : sle->subtrees)
    nbounds += bounds.size();
  for (const auto& [df, lump] : mb.lump_map)
    ninodes += lump.get_dfull().size();

  logger->tinc(l_mdl_smap_build, build);
  logger->set(l_mdl_smap_subtrees, sle->subtrees.size());
  logger->set(l_mdl_smap_bounds, nbounds);
  logger->set(l_mdl_smap_dirs, mb.lump_map.size());
  logger->set(l_mdl_smap_inodes, ninodes);

  if (!g_conf().get_val<bool>("mds_debug_subtree_map_stats"))
    return;

  const uint64_t features = mds->mdsmap->get_up_features();
  uint64_t fnode = 0, inode = 0, xattrs = 0, old_inodes = 0, srnode = 0;
  uint64_t fullbit_other = 0, remote = 0, null = 0;
  uint64_t nxattrs = 0, nold = 0, nsrnode = 0, nremote = 0, nnull = 0;
  auto count_fullbit = [&](const EMetaBlob::fullbit& fb) {
    bufferlist all, in, xa, oi;
    fb.encode(all, features);
    fb.inode->encode(in, features);
    if (fb.xattrs && !fb.xattrs->empty()) {
      encode(*fb.xattrs, xa);
      nxattrs++;
    }
    if (fb.old_inodes && !fb.old_inodes->empty()) {
      for (const auto& [last, old] : *fb.old_inodes) {
        encode(last, oi);
        old.encode(oi, features);
      }
      nold++;
    }
    if (fb.snapbl.length())
      nsrnode++;
    uint64_t parts = in.length() + xa.length() + oi.length() + fb.snapbl.length();
    inode += in.length();
    xattrs += xa.length();
    old_inodes += oi.length();
    srnode += fb.snapbl.length();
    fullbit_other += all.length() > parts ? all.length() - parts : 0;
  };
  for (const auto& fb : mb.roots)
    count_fullbit(fb);
  for (const auto& [df, lump] : mb.lump_map) {
    bufferlist bl;
    lump.fnode->encode(bl);
    fnode += bl.length();
    for (const auto& fb : lump.get_dfull())
      count_fullbit(fb);
    for (const auto& rb : lump.get_dremote()) {
      bufferlist b;
      rb.encode(b);
      remote += b.length();
      nremote++;
    }
    for (const auto& nb : lump.get_dnull()) {
      bufferlist b;
      nb.encode(b);
      null += b.length();
      nnull++;
    }
  }
  bufferlist total, map;
  sle->encode(total, features);
  encode(sle->subtrees, map);
  encode(sle->ambiguous_subtrees, map);

  dout(1) << "subtree map: " << total.length() << " bytes"
          << " build " << build
          << " subtrees " << sle->subtrees.size()
          << " bounds " << nbounds
          << " ambiguous " << sle->ambiguous_subtrees.size()
          << " dirs " << mb.lump_map.size()
          << " inodes " << ninodes
          << " | map " << map.length()
          << " fnode " << fnode
          << " inode " << inode
          << " xattrs " << xattrs << "/" << nxattrs
          << " old_inodes " << old_inodes << "/" << nold
          << " srnode " << srnode << "/" << nsrnode
          << " fullbit_other " << fullbit_other
          << " remote " << remote << "/" << nremote
          << " null " << null << "/" << nnull
          << dendl;
}

/**
 * Invoked on the flush after each entry submitted
 */
class C_MDL_Flushed : public MDSLogContextBase {
protected:
  MDLog *mdlog;
  MDSRank *get_mds() override {return mdlog->mds;}
  Context *wrapped;

  void finish(int r) override {
    if (wrapped)
      wrapped->complete(r);
  }

public:
  C_MDL_Flushed(MDLog *m, Context *w)
    : mdlog(m), wrapped(w) {}
  C_MDL_Flushed(MDLog *m, uint64_t wp) : mdlog(m), wrapped(NULL) {
    set_write_pos(wp);
  }
};

/*
 * Registered with the journaler for each submitted event.  Its event's
 * completion sits in safe_waiters; by the time this runs the journal has
 * made that event safe, and usually a whole flush worth of events after it
 * as well, so they all complete here under one mds_lock acquisition rather
 * than one each.  The kicks for events already completed find nothing to do.
 */
class C_MDL_SafeKick : public Context {
  MDLog *mdlog;
  void finish(int r) override {
    if (r < 0) {  // journaler shutting down
      mdlog->_drop_safe_events(r);
      return;
    }
    mdlog->_complete_safe_events();
  }
public:
  explicit C_MDL_SafeKick(MDLog *m) : mdlog(m) {}
};

void MDLog::_complete_safe_events()
{
  /*
   * Bound how long one batch keeps dispatch off mds_lock, by count and
   * by time: completions differ a lot in cost (an unlink's does much more
   * than a create's), and a request that arrives meanwhile waits for the
   * whole batch.
   */
  const size_t max_batch = std::max<uint64_t>(1, safe_batch_max);
  const auto max_time = std::chrono::microseconds(safe_batch_max_us);

  const uint64_t safe = journaler->get_write_safe_pos();
  while (true) {
    {
      std::lock_guard l(safe_waiters_lock);
      if (safe_ready.empty() &&
          (safe_waiters.empty() ||
           safe_waiters.front()->get_write_pos() > safe))
        return;
      while (safe_ready.size() < max_batch && !safe_waiters.empty() &&
             safe_waiters.front()->get_write_pos() <= safe) {
        safe_ready.push_back(safe_waiters.front());
        safe_waiters.pop_front();
      }
    }
    // pre_finish() needs no mds_lock; run it before taking the lock, as
    // MDSLogContextBase::complete() does, so that its op event marks when
    // the journal made the event safe rather than when the lock came free.
    for (; safe_prepared < safe_ready.size(); safe_prepared++)
      safe_ready[safe_prepared]->pre_finish(0);

    size_t done = 0;
    {
      std::lock_guard l(mds->mds_lock);
      const auto start = ceph::mono_clock::now();
      do {
        auto fin = safe_ready[done++];
        const uint64_t pos = fin->get_write_pos();
        fin->complete_safe_locked();  // frees fin
        // As MDSLogContextBase::complete() does, advance safe_pos after
        // each completion rather than once per batch: a later completion
        // in the batch, such as a wait_for_safe() waiter that goes on to
        // trim the log, must see the events before it as safe.
        set_safe_pos(pos);
      } while (done < safe_ready.size() &&
               (max_time.count() == 0 ||
                ceph::mono_clock::now() - start < max_time));
    }
    safe_ready.erase(safe_ready.begin(), safe_ready.begin() + done);
    safe_prepared -= done;
  }
}

void MDLog::_drop_safe_events(int r)
{
  std::deque<MDSLogContextBase*> ls;
  {
    std::lock_guard l(safe_waiters_lock);
    ls.swap(safe_waiters);
  }
  for (auto fin : ls)
    fin->complete(r);  // frees fin
}

void MDLog::_wait_for_flush(MDSLogContextBase *fin)
{
  if (!safe_batch) {
    // mds_log_safe_batch=false: each completion takes mds_lock on its own
    journaler->wait_for_flush(fin);
    return;
  }
  // queue fin before the kick, which may run as soon as it is registered
  {
    std::lock_guard l(safe_waiters_lock);
    safe_waiters.push_back(fin);
  }
  journaler->wait_for_flush(new C_MDL_SafeKick(this));
}

void MDLog::_submit_thread()
{
  dout(10) << "_submit_thread start" << dendl;

  std::unique_lock locker{submit_mutex};

  while (!mds->is_daemon_stopping()) {
    if (pause) {
      submit_cond.wait(locker);
      continue;
    }

    map<uint64_t,list<PendingEvent> >::iterator it = pending_events.begin();
    if (it == pending_events.end()) {
      submit_cond.wait(locker);
      continue;
    }

    if (it->second.empty()) {
      pending_events.erase(it);
      continue;
    }

    int64_t features = mdsmap_up_features;
    PendingEvent data = it->second.front();
    it->second.pop_front();

    locker.unlock();

    if (data.le) {
      LogEvent *le = data.le;
      auto&& ls = le->_segment;
      // encode it, with event type
      bufferlist bl;
      utime_t encode_start = ceph_clock_now();
      if (le->get_type() == EVENT_SUBTREEMAP) {
        // A subtree map can hold hundreds of thousands of dentries and
        // take a second or more to encode, and every event submitted
        // after it waits for that.  Encode its lumps on one thread per
        // mds_subtree_map_encode_lumps_per_thread dirfrags, this one
        // included, up to mds_subtree_map_encode_threads.
        auto& mb = static_cast<ESubtreeMap*>(le)->metablob;
        auto per_thread = std::max<uint64_t>(1,
          g_conf().get_val<uint64_t>("mds_subtree_map_encode_lumps_per_thread"));
        uint64_t nthreads = std::min<uint64_t>(
          1 + mb.num_lumps() / per_thread,
          g_conf().get_val<uint64_t>("mds_subtree_map_encode_threads"));
        if (nthreads > 1)
          mb.encode_lumps_parallel(features, nthreads);
      }
      le->encode_with_header(bl, features);

      uint64_t write_pos = journaler->get_write_pos();
      if (le->get_type() == EVENT_SUBTREEMAP) {
        logger->tinc(l_mdl_smap_encode, ceph_clock_now() - encode_start);
        logger->set(l_mdl_smap_bytes, bl.length());
        if (last_subtree_map_pos && write_pos > last_subtree_map_pos)
          logger->set(l_mdl_smap_seg_bytes, write_pos - last_subtree_map_pos);
        last_subtree_map_pos = write_pos;
      }

      le->set_start_off(write_pos);
      if (dynamic_cast<SegmentBoundary*>(le)) {
	ls->offset = write_pos;
      }

      if (bl.length() >= event_large_threshold.load()) {
        dout(5) << "large event detected!" << dendl;
        logger->inc(l_mdl_evlrg);
      }

      dout(5) << "_submit_thread " << write_pos << "~" << bl.length()
	      << " : " << *le << dendl;

      // journal it.
      const uint64_t new_write_pos = journaler->append_entry(bl);  // bl is destroyed.
      ls->end = new_write_pos;

      MDSLogContextBase *fin;
      if (data.fin) {
	fin = dynamic_cast<MDSLogContextBase*>(data.fin);
	ceph_assert(fin);
	fin->set_write_pos(new_write_pos);
      } else {
	fin = new C_MDL_Flushed(this, new_write_pos);
      }

      _wait_for_flush(fin);

      if (data.flush)
	journaler->flush();

      if (logger)
	logger->set(l_mdl_wrpos, ls->end);

      delete le;
    } else {
      if (data.fin) {
	Context* fin = dynamic_cast<Context*>(data.fin);
	ceph_assert(fin);
	C_MDL_Flushed *fin2 = new C_MDL_Flushed(this, fin);
	fin2->set_write_pos(journaler->get_write_pos());
	_wait_for_flush(fin2);
      }
      if (data.flush)
	journaler->flush();
    }

    locker.lock();
    if (data.flush)
      unflushed = 0;
    else if (data.le)
      unflushed++;
  }
}

void MDLog::wait_for_safe(Context* c)
{
  submit_mutex.lock();

  bool no_pending = true;
  if (!pending_events.empty()) {
    pending_events.rbegin()->second.push_back(PendingEvent(NULL, c));
    no_pending = false;
    submit_cond.notify_all();
  }

  submit_mutex.unlock();

  if (no_pending && c)
    journaler->wait_for_flush(new C_IO_Wrapper(mds, c));
}

void MDLog::flush()
{
  submit_mutex.lock();

  bool do_flush = unflushed > 0;
  unflushed = 0;
  if (!pending_events.empty()) {
    pending_events.rbegin()->second.push_back(PendingEvent(NULL, NULL, true));
    do_flush = false;
    submit_cond.notify_all();
  }

  submit_mutex.unlock();

  if (do_flush)
    journaler->flush();
}

void MDLog::kick_submitter()
{
  std::lock_guard l(submit_mutex);
  submit_cond.notify_all();
}

void MDLog::cap()
{
  dout(5) << "mark mds is shutting down" << dendl;
  mds_is_shutting_down = true;
}

void MDLog::shutdown()
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  dout(5) << "shutdown" << dendl;
  if (submit_thread.is_started()) {
    ceph_assert(mds->is_daemon_stopping());

    if (submit_thread.am_self()) {
      // Called suicide from the thread: trust it to do no work after
      // returning from suicide, and subsequently respect mds->is_daemon_stopping()
      // and fall out of its loop.
    } else {
      mds->mds_lock.unlock();
      // Because MDS::stopping is true, it's safe to drop mds_lock: nobody else
      // picking it up will do anything with it.

      submit_mutex.lock();
      submit_cond.notify_all();
      submit_mutex.unlock();

      mds->mds_lock.lock();

      submit_thread.join();
    }
  }

  upkeep_log_trim_shutdown = true;
  cond.notify_one();

  mds->mds_lock.unlock();
  upkeep_thread.join();
  mds->mds_lock.lock();

  // Replay thread can be stuck inside e.g. Journaler::wait_for_readable,
  // so we need to shutdown the journaler first.
  if (journaler) {
    journaler->shutdown();
  }

  if (replay_thread.is_started() && !replay_thread.am_self()) {
    mds->mds_lock.unlock();
    replay_thread.join();
    mds->mds_lock.lock();
  }

  if (recovery_thread.is_started() && !recovery_thread.am_self()) {
    mds->mds_lock.unlock();
    recovery_thread.join();
    mds->mds_lock.lock();
  }
}

void MDLog::try_to_commit_open_file_table(uint64_t last_seq)
{
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));

  if (mds_is_shutting_down) // shutting down the MDS
    return;

  if (mds->mdcache->open_file_table.is_any_committing())
    return;

  // when there have dirty items, maybe there has no any new log event
  if (mds->mdcache->open_file_table.is_any_dirty() ||
      last_seq > mds->mdcache->open_file_table.get_committed_log_seq()) {
    submit_mutex.unlock();
    mds->mdcache->open_file_table.commit(nullptr, last_seq, CEPH_MSG_PRIO_HIGH);
    submit_mutex.lock();
  }
}

bool MDLog::is_trim_slow() const {
  return (segments.size() > (size_t)(max_segments * log_warn_factor));
}

void MDLog::log_trim_upkeep(void) {
  ceph_pthread_setname("mds-log-trim");

  dout(10) << dendl;

  std::unique_lock mds_lock(mds->mds_lock);
  while (!upkeep_log_trim_shutdown.load()) {
    if (mds->is_active() || mds->is_stopping()) {
      MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_log_trim);
      trim();
    }

    cond.wait_for(mds_lock, g_conf().get_val<std::chrono::milliseconds>("mds_log_trim_upkeep_interval"));
  }
  dout(10) << __func__ << ": finished" << dendl;
}

void MDLog::trim()
{
  int max_ev = max_events;

  if (mds->mdcache->is_readonly()) {
    dout(10) << "trim, ignoring read-only FS" <<  dendl;
    return;
  }

  // Clamp max_ev to not be smaller than events per segment
  if (max_ev > 0 && (uint64_t)max_ev <= events_per_segment) {
    max_ev = events_per_segment + 1;
  }

  std::unique_lock locker{submit_mutex};

  // trim!
  dout(10) << "trim " 
	   << segments.size() << " / " << max_segments << " segments, " 
	   << num_events << " / " << max_ev << " events"
	   << ", " << expiring_segments.size() << " (" << expiring_events << ") expiring"
	   << ", " << expired_segments.size() << " (" << expired_events << ") expired"
	   << dendl;

  if (segments.empty()) {
    return;
  }

  int op_prio = CEPH_MSG_PRIO_LOW +
		(CEPH_MSG_PRIO_HIGH - CEPH_MSG_PRIO_LOW) *
		expiring_segments.size() / max_segments;
  if (op_prio > CEPH_MSG_PRIO_HIGH)
    op_prio = CEPH_MSG_PRIO_HIGH;

  unsigned new_expiring_segments = 0;

  if (pre_segments_size > 0) {
    ceph_assert(segments.size() >= pre_segments_size);
  }

  map<uint64_t,LogSegmentRef>::iterator p = segments.begin();

  auto trim_start = ceph::coarse_mono_clock::now();
  std::optional<ceph::coarse_mono_time> trim_end;

  auto log_trim_counter_start = log_trim_counter.get();
  auto log_trim_threshold = g_conf().get_val<Option::size_t>("mds_log_trim_threshold");

  while (p != segments.end()) {
    // throttle - break out of trimmming if we've hit the threshold
    if (log_trim_counter_start + new_expiring_segments >= log_trim_threshold) {
      auto time_spent = std::chrono::duration<double>::zero();
      if (trim_end) {
	time_spent = std::chrono::duration<double>(*trim_end - trim_start);
      }
      dout(10) << __func__ << ": breaking out of trim loop - trimmed "
	       << new_expiring_segments << " segment(s) in " << time_spent.count()
	       << "s" << dendl;
      break;
    }

    unsigned num_remaining_segments = (segments.size() - expired_segments.size() - expiring_segments.size());
    dout(10) << __func__ << ": new_expiring_segments=" << new_expiring_segments
	     << ", num_remaining_segments=" << num_remaining_segments
	     << ", max_segments=" << max_segments << dendl;

    if ((num_remaining_segments <= max_segments) &&
	(max_ev < 0 || (num_events - expiring_events - expired_events) <= (uint64_t)max_ev)) {
      dout(10) << __func__ << ": breaking out of trim loop - segments/events fell below ceiling"
	       << " max_segments/max_ev" << dendl;
      break;
    }

    // look at first segment
    auto&& ls = p->second;
    ceph_assert(ls);
    ++p;
    
    if (pending_events.count(ls->seq) ||
	ls->end > safe_pos) {
      dout(5) << "trim " << *ls << " is not fully flushed yet: safe "
	      << journaler->get_write_safe_pos() << " < end " << ls->end << dendl;
      break;
    }

    if (expiring_segments.count(ls)) {
      dout(5) << "trim already expiring " << *ls << dendl;
    } else if (expired_segments.count(ls)) {
      dout(5) << "trim already expired " << *ls << dendl;
    } else {
      ceph_assert(expiring_segments.count(ls) == 0);
      new_expiring_segments++;
      expiring_segments.insert(ls);
      expiring_events += ls->num_events;
      locker.unlock();

      uint64_t last_seq = ls->seq;
      try_expire(ls, op_prio);
      log_trim_counter.hit();
      trim_end = ceph::coarse_mono_clock::now();

      locker.lock();
      p = segments.lower_bound(last_seq + 1);
    }
  }

  ceph_assert(locker.owns_lock());

  try_to_commit_open_file_table(get_last_segment_seq());

  _trim_expired_segments(locker);

  maybe_advance_subtree_ckpt();
}

class C_MaybeExpiredSegment : public MDSInternalContext {
  MDLog *mdlog;
  LogSegmentRef ls;
  int op_prio;
  public:
  C_MaybeExpiredSegment(MDLog *mdl, LogSegmentRef const& s, int p) :
    MDSInternalContext(mdl->mds), mdlog(mdl), ls(s), op_prio(p) {}
  void finish(int res) override {
    dout(10) << __func__ << ": ls=" << *ls << ", r=" << res << dendl;
    if (res < 0)
      mdlog->mds->handle_write_error(res);
    mdlog->_maybe_expired(ls, op_prio);
  }
};

/**
 * Like MDLog::trim, but instead of trimming to max_segments, trim all but the latest
 * segment.
 */
int MDLog::trim_to(SegmentBoundary::seq_t seq)
{
  std::unique_lock locker(submit_mutex);

  dout(10) << __func__ << ": "
           << seq
	   << " " << segments.size()
           << "/" << expiring_segments.size()
           << "/" << expired_segments.size() << dendl;

  uint64_t last_seq = seq;
  if (last_seq == 0 || !segments.empty()) {
    last_seq = get_last_segment_seq();
    try_to_commit_open_file_table(last_seq);
  }

  map<uint64_t,LogSegmentRef>::iterator p = segments.begin();
  while (p != segments.end() &&
	 p->first < last_seq &&
	 p->second->end < safe_pos) { // next segment should have been started
    auto&& ls = p->second;
    ++p;

    // Caller should have flushed journaler before calling this
    if (pending_events.count(ls->seq)) {
      dout(5) << __func__ << ": " << *ls << " has pending events" << dendl;
      locker.unlock();
      return -EAGAIN;
    }

    if (expiring_segments.count(ls)) {
      dout(5) << "trim already expiring " << *ls << dendl;
    } else if (expired_segments.count(ls)) {
      dout(5) << "trim already expired " << *ls << dendl;
    } else {
      ceph_assert(expiring_segments.count(ls) == 0);
      expiring_segments.insert(ls);
      expiring_events += ls->num_events;
      locker.unlock();

      uint64_t next_seq = ls->seq + 1;
      try_expire(ls, CEPH_MSG_PRIO_DEFAULT);

      locker.lock();
      p = segments.lower_bound(next_seq);
    }
  }

  _trim_expired_segments(locker);

  maybe_advance_subtree_ckpt();

  return 0;
}


void MDLog::try_expire(LogSegmentRef const& ls, int op_prio)
{
  ceph_assert(ceph_mutex_is_locked(mds->mds_lock));
  MDSGatherBuilder gather_bld(g_ceph_context);
  ls->try_to_expire(mds, gather_bld, op_prio);

  if (gather_bld.has_subs()) {
    dout(5) << "try_expire expiring " << *ls << dendl;
    gather_bld.set_finisher(new C_MaybeExpiredSegment(this, ls, op_prio));
    gather_bld.activate();
  } else {
    dout(10) << "try_expire expired " << *ls << dendl;
    submit_mutex.lock();
    ceph_assert(expiring_segments.count(ls));
    expiring_segments.erase(ls);
    expiring_events -= ls->num_events;
    _expired(ls);
    submit_mutex.unlock();
  }
  
  logger->set(l_mdl_segexg, expiring_segments.size());
  logger->set(l_mdl_evexg, expiring_events);
}

void MDLog::_maybe_expired(LogSegmentRef const& ls, int op_prio)
{
  if (mds->mdcache->is_readonly()) {
    dout(10) << "_maybe_expired, ignoring read-only FS" <<  dendl;
    return;
  }

  dout(10) << "_maybe_expired " << *ls << dendl;
  try_expire(ls, op_prio);
}

void MDLog::_trim_expired_segments(auto& locker, MDSContext* ctx)
{
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  ceph_assert(locker.owns_lock());

  // the oldest segment with a checkpoint delta the checkpoint has not taken
  uint64_t ckpt_behind = 0;
  for (auto& [seq, ls] : segments) {
    if (ls->smap_ckpt && !subtree_ckpt_reached(seq)) {
      ckpt_behind = seq;
      break;
    }
  }

  // trim expired segments?
  uint64_t end = 0;
  for (auto it = segments.begin(); it != segments.end(); ++it) {
    auto& [seq, ls] = *it;
    dout(20) << __func__ << ": examining " << *ls << dendl;

    // a checkpoint delta is dropped with its segment: the checkpoint must
    // have taken it, unless replay from here needs no checkpoint (a reset
    // map, or a map with its whole context).  A later major segment of that
    // kind may still be expired up to: after the chain of deltas broke, the
    // checkpoint reaches no delta before it.
    bool wait = false;
    if (major_segments.count(seq) && end > 0 &&
        ls->smap_ckpt && !ls->smap_ckpt->reset &&
        ckpt_behind > 0 && ckpt_behind < seq) {
      dout(10) << __func__ << ": waiting for the subtree map checkpoint to reach "
               << ckpt_behind << " before expiring up to seq=" << seq << dendl;
      wait = true;
    }
    if (auto msit = major_segments.find(seq);
        msit != major_segments.end() && end > 0 && !wait) {
      dout(10) << __func__ << ": expiring up to this major segment seq=" << seq << dendl;
      uint64_t expire_pos = 0;
      for (auto& [seq2, ls2] : segments) {
        if (seq <= seq2) {
          break;
        }
        dout(20) << __func__ << ": expiring " << *ls2 << dendl;
        expired_events -= ls2->num_events;
        expired_segments.erase(ls2);
        if (pre_segments_size > 0)
          pre_segments_size--;
        num_events -= ls2->num_events;
        logger->inc(l_mdl_evtrm, ls2->num_events);
        logger->inc(l_mdl_segtrm);
        expire_pos = ls2->end;
      }
      segments.erase(segments.begin(), it);
      logger->set(l_mdl_seg, segments.size());
      major_segments.erase(major_segments.begin(), msit);
      logger->set(l_mdl_segmjr, major_segments.size());

      auto jexpire_pos = journaler->get_expire_pos();
      if (jexpire_pos < expire_pos) {
        journaler->set_expire_pos(expire_pos);
        logger->set(l_mdl_expos, expire_pos);
      } else {
        logger->set(l_mdl_expos, jexpire_pos);
      }
    }

    if (!expired_segments.count(ls)) {
      dout(10) << __func__ << " waiting for expiry " << *ls << dendl;
      break;
    }

    end = seq;
    dout(10) << __func__ << ": maybe expiring " << *ls << dendl;
  }

  locker.unlock();

  write_head(ctx);
}

void MDLog::_expired(LogSegmentRef const& ls)
{
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));

  dout(5) << "_expired " << *ls << dendl;

  if (!mds_is_shutting_down && ls == peek_current_segment()) {
    dout(5) << "_expired not expiring current segment, and !mds_is_shutting_down" << dendl;
  } else {
    // expired.
    expired_segments.insert(ls);
    expired_events += ls->num_events;

    // Trigger all waiters
    finish_contexts(g_ceph_context, ls->expiry_waiters);
    
    logger->inc(l_mdl_evex, ls->num_events);
    logger->inc(l_mdl_segex);
  }

  logger->set(l_mdl_ev, num_events);
  logger->set(l_mdl_evexd, expired_events);
  logger->set(l_mdl_segexd, expired_segments.size());
}



void MDLog::replay(MDSContext *c)
{
  ceph_assert(journaler->is_active());
  ceph_assert(journaler->is_readonly());

  // empty?
  if (journaler->get_read_pos() == journaler->get_write_pos()) {
    dout(10) << "replay - journal empty, done." << dendl;
    mds->mdcache->trim();
    if (mds->is_standby_replay())
      mds->update_mlogger();
    if (c) {
      c->complete(0);
    }
    return;
  }

  // add waiter
  if (c)
    waitfor_replay.push_back(c);

  // go!
  dout(10) << "replay start, from " << journaler->get_read_pos()
	   << " to " << journaler->get_write_pos() << dendl;

  ceph_assert(num_events == 0 || already_replayed);
  if (already_replayed) {
    // Ensure previous instance of ReplayThread is joined before
    // we create another one
    replay_thread.join();
  }
  already_replayed = true;

  replay_thread.create("mds-log-replay");
}


/**
 * Resolve the JournalPointer object to a journal file, and
 * instantiate a Journaler object.  This may re-write the journal
 * if the journal in RADOS appears to be in an old format.
 *
 * This is a separate thread because of the way it is initialized from inside
 * the mds lock, which is also the global objecter lock -- rather than split
 * it up into hard-to-read async operations linked up by contexts, 
 *
 * When this function completes, the `journaler` attribute will be set to
 * a Journaler instance using the latest available serialization format.
 */
void MDLog::_recovery_thread(MDSContext *completion)
{
  ceph_assert(journaler == NULL);
  if (g_conf()->mds_journal_format > JOURNAL_FORMAT_MAX) {
      dout(0) << "Configuration value for mds_journal_format is out of bounds, max is "
              << JOURNAL_FORMAT_MAX << dendl;

      // Oh dear, something unreadable in the store for this rank: require
      // operator intervention.
      mds->damaged_unlocked();
      ceph_abort();  // damaged should not return
  }

  // First, read the pointer object.
  // If the pointer object is not present, then create it with
  // front = default ino and back = null
  JournalPointer jp(mds->get_nodeid(), mds->get_metadata_pool());
  const int read_result = jp.load(mds->objecter);
  if (read_result == -ENOENT) {
    inodeno_t const default_log_ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();
    jp.front = default_log_ino;
    int write_result = jp.save(mds->objecter);
    if (write_result < 0) {
      std::lock_guard l(mds->mds_lock);
      if (mds->is_daemon_stopping()) {
        return;
      }
      mds->damaged();
      ceph_abort();  // damaged should never return
    }
  } else if (read_result == -EBLOCKLISTED) {
    derr << "Blocklisted during JournalPointer read!  Respawning..." << dendl;
    mds->respawn();
    ceph_abort(); // Should be unreachable because respawn calls execv
  } else if (read_result != 0) {
    mds->clog->error() << "failed to read JournalPointer: " << read_result
                       << " (" << cpp_strerror(read_result) << ")";
    mds->damaged_unlocked();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }

  // If the back pointer is non-null, that means that a journal
  // rewrite failed part way through.  Erase the back journal
  // to clean up.
  if (jp.back) {
    if (mds->is_standby_replay()) {
      dout(1) << "Journal " << jp.front << " is being rewritten, "
        << "cannot replay in standby until an active MDS completes rewrite" << dendl;
      std::lock_guard l(mds->mds_lock);
      if (mds->is_daemon_stopping()) {
        return;
      }
      completion->complete(-EAGAIN);
      return;
    }
    dout(1) << "Erasing journal " << jp.back << dendl;
    C_SaferCond erase_waiter;
    Journaler back("mdlog", jp.back, mds->get_metadata_pool(),
        CEPH_FS_ONDISK_MAGIC, mds->objecter, logger, l_mdl_jlat,
        mds->finisher);

    // Read all about this journal (header + extents)
    C_SaferCond recover_wait;
    back.recover(&recover_wait);
    int recovery_result = recover_wait.wait();
    if (recovery_result == -EBLOCKLISTED) {
      derr << "Blocklisted during journal recovery!  Respawning..." << dendl;
      mds->respawn();
      ceph_abort(); // Should be unreachable because respawn calls execv
    } else if (recovery_result != 0) {
      // Journaler.recover succeeds if no journal objects are present: an error
      // means something worse like a corrupt header, which we can't handle here.
      mds->clog->error() << "Error recovering journal " << jp.front << ": "
        << cpp_strerror(recovery_result);
      mds->damaged_unlocked();
      ceph_assert(recovery_result == 0); // Unreachable because damaged() calls respawn()
    }

    // We could read journal, so we can erase it.
    back.erase(&erase_waiter);
    int erase_result = erase_waiter.wait();

    // If we are successful, or find no data, we can update the JournalPointer to
    // reflect that the back journal is gone.
    if (erase_result != 0 && erase_result != -ENOENT) {
      derr << "Failed to erase journal " << jp.back << ": " << cpp_strerror(erase_result) << dendl;
    } else {
      dout(1) << "Successfully erased journal, updating journal pointer" << dendl;
      jp.back = 0;
      int write_result = jp.save(mds->objecter);
      // Nothing graceful we can do for this
      ceph_assert(write_result >= 0);
    }
  }

  /* Read the header from the front journal */
  Journaler *front_journal = new Journaler("mdlog", jp.front,
      mds->get_metadata_pool(), CEPH_FS_ONDISK_MAGIC, mds->objecter,
      logger, l_mdl_jlat, mds->finisher);

  // Assign to ::journaler so that we can be aborted by ::shutdown while
  // waiting for journaler recovery
  {
    std::lock_guard l(mds->mds_lock);
    journaler = front_journal;
    replay_start_time = ceph::coarse_mono_clock::now();
  }

  C_SaferCond recover_wait;
  front_journal->recover(&recover_wait);
  dout(4) << "Waiting for journal " << jp.front << " to recover..." << dendl;
  int recovery_result = recover_wait.wait();
  if (recovery_result == -EBLOCKLISTED) {
    derr << "Blocklisted during journal recovery!  Respawning..." << dendl;
    mds->respawn();
    ceph_abort(); // Should be unreachable because respawn calls execv
  } else if (recovery_result != 0) {
    mds->clog->error() << "Error recovering journal " << jp.front << ": "
      << cpp_strerror(recovery_result);
    mds->damaged_unlocked();
    ceph_assert(recovery_result == 0); // Unreachable because damaged() calls respawn()
  }
  dout(4) << "Journal " << jp.front << " recovered." << dendl;

  /* Check whether the front journal format is acceptable or needs re-write */
  if (front_journal->get_stream_format() > JOURNAL_FORMAT_MAX) {
    dout(0) << "Journal " << jp.front << " is in unknown format " << front_journal->get_stream_format()
            << ", does this MDS daemon require upgrade?" << dendl;
    {
      std::lock_guard l(mds->mds_lock);
      if (mds->is_daemon_stopping()) {
        journaler = NULL;
        delete front_journal;
        return;
      }
      completion->complete(-EINVAL);
    }
  } else if (mds->is_standby_replay() || front_journal->get_stream_format() >= g_conf()->mds_journal_format) {
    /* The journal is of configured format, or we are in standbyreplay and will
     * tolerate replaying old journals until we have to go active. Use front_journal as
     * our journaler attribute and complete */
    dout(4) << "Recovered journal " << jp.front << " in format " << front_journal->get_stream_format() << dendl;
    {
      std::lock_guard l(mds->mds_lock);
      journaler->set_write_error_handler(new C_MDL_WriteError(this));
      if (mds->is_daemon_stopping()) {
        return;
      }
      completion->complete(0);
    }
  } else {
    /* Hand off to reformat routine, which will ultimately set the
     * completion when it has done its thing */
    dout(1) << "Journal " << jp.front << " has old format "
      << front_journal->get_stream_format() << ", it will now be updated" << dendl;
    _reformat_journal(jp, front_journal, completion);
  }
}

/**
 * Blocking rewrite of the journal to a new file, followed by
 * swap of journal pointer to point to the new one.
 *
 * We write the new journal to the 'back' journal from the JournalPointer,
 * swapping pointers to make that one the front journal only when we have
 * safely completed.
 */
void MDLog::_reformat_journal(JournalPointer const &jp_in, Journaler *old_journal, MDSContext *completion)
{
  ceph_assert(!jp_in.is_null());
  ceph_assert(completion != NULL);
  ceph_assert(old_journal != NULL);

  JournalPointer jp = jp_in;

  /* Set JournalPointer.back to the location we will write the new journal */
  inodeno_t primary_ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();
  inodeno_t secondary_ino = MDS_INO_LOG_BACKUP_OFFSET + mds->get_nodeid();
  jp.back = (jp.front == primary_ino ? secondary_ino : primary_ino);
  int write_result = jp.save(mds->objecter);
  ceph_assert(write_result == 0);

  /* Create the new Journaler file */
  Journaler *new_journal = new Journaler("mdlog", jp.back,
      mds->get_metadata_pool(), CEPH_FS_ONDISK_MAGIC, mds->objecter, logger, l_mdl_jlat, mds->finisher);
  dout(4) << "Writing new journal header " << jp.back << dendl;
  file_layout_t new_layout = old_journal->get_layout();
  new_journal->set_writeable();
  new_journal->create(&new_layout, g_conf()->mds_journal_format);

  /* Write the new journal header to RADOS */
  C_SaferCond write_head_wait;
  new_journal->write_head(&write_head_wait);
  write_head_wait.wait();

  // Read in the old journal, and whenever we have readable events,
  // write them to the new journal.
  int r = 0;

  // In old format journals before event_seq was introduced, the serialized
  // offset of a SubtreeMap message in the log is used as the unique ID for
  // a log segment.  Because we change serialization, this will end up changing
  // for us, so we have to explicitly update the fields that point back to that
  // log segment.
  std::map<LogSegment::seq_t, LogSegment::seq_t> segment_pos_rewrite;

  // The logic in here borrowed from replay_thread expects mds_lock to be held,
  // e.g. between checking readable and doing wait_for_readable so that journaler
  // state doesn't change in between.
  uint32_t events_transcribed = 0;
  while (1) {
    old_journal->check_isreadable();
    if (old_journal->get_error()) {
      r = old_journal->get_error();
      dout(0) << "_replay journaler got error " << r << ", aborting" << dendl;
      break;
    }

    if (!old_journal->is_readable() &&
	old_journal->get_read_pos() == old_journal->get_write_pos())
      break;

    // Read one serialized LogEvent
    ceph_assert(old_journal->is_readable());
    bufferlist bl;
    uint64_t le_pos = old_journal->get_read_pos();
    bool r = old_journal->try_read_entry(bl);
    if (!r && old_journal->get_error())
      continue;
    ceph_assert(r);

    // Update segment_pos_rewrite
    auto le = LogEvent::decode_event(bl.cbegin());
    if (le) {
      bool modified = false;

      if (auto sb = dynamic_cast<SegmentBoundary*>(le.get()); sb) {
        if (sb->get_seq() == 0) {
          // A non-explicit event seq: the effective sequence number 
          // of this segment is it's position in the old journal and
          // the new effective sequence number will be its position
          // in the new journal.
          segment_pos_rewrite[le_pos] = new_journal->get_write_pos();
          dout(20) << __func__ << " discovered segment seq mapping "
            << le_pos << " -> " << new_journal->get_write_pos() << dendl;
        }
      } else {
        event_seq++;
      }

      // Rewrite segment references if necessary
      EMetaBlob *blob = le->get_metablob();
      if (blob) {
        modified = blob->rewrite_truncate_finish(mds, segment_pos_rewrite);
      }

      // Zero-out expire_pos in subtreemap because offsets have changed
      // (expire_pos is just an optimization so it's safe to eliminate it)
      if (le->get_type() == EVENT_SUBTREEMAP
          || le->get_type() == EVENT_SUBTREEMAP_TEST) {
        auto& sle = dynamic_cast<ESubtreeMap&>(*le);
        dout(20) << __func__ << " zeroing expire_pos in subtreemap event at "
          << le_pos << " seq=" << sle.get_seq() << dendl;
        sle.expire_pos = 0;
        modified = true;
      }

      if (modified) {
        bl.clear();
        le->encode_with_header(bl, mds->mdsmap->get_up_features());
      }
    } else {
      // Failure from LogEvent::decode, our job is to change the journal wrapper,
      // not validate the contents, so pass it through.
      dout(1) << __func__ << " transcribing un-decodable LogEvent at old position "
        << old_journal->get_read_pos() << ", new position " << new_journal->get_write_pos()
        << dendl;
    }

    // Write (buffered, synchronous) one serialized LogEvent
    events_transcribed += 1;
    new_journal->append_entry(bl);
  }

  dout(1) << "Transcribed " << events_transcribed << " events, flushing new journal" << dendl;
  C_SaferCond flush_waiter;
  new_journal->flush(&flush_waiter);
  flush_waiter.wait();

  // If failed to rewrite journal, leave the part written journal
  // as garbage to be cleaned up next startup.
  ceph_assert(r == 0);

  /* Now that the new journal is safe, we can flip the pointers */
  inodeno_t const tmp = jp.front;
  jp.front = jp.back;
  jp.back = tmp;
  write_result = jp.save(mds->objecter);
  ceph_assert(write_result == 0);

  /* Delete the old journal to free space */
  dout(1) << "New journal flushed, erasing old journal" << dendl;
  C_SaferCond erase_waiter;
  old_journal->erase(&erase_waiter);
  int erase_result = erase_waiter.wait();
  ceph_assert(erase_result == 0);
  {
    std::lock_guard l(mds->mds_lock);
    if (mds->is_daemon_stopping()) {
      delete new_journal;
      return;
    }
    ceph_assert(journaler == old_journal);
    journaler = NULL;
    delete old_journal;

    /* Update the pointer to reflect we're back in clean single journal state. */
    jp.back = 0;
    write_result = jp.save(mds->objecter);
    ceph_assert(write_result == 0);

    /* Reset the Journaler object to its default state */
    dout(1) << "Journal rewrite complete, continuing with normal startup" << dendl;
    if (mds->is_daemon_stopping()) {
      delete new_journal;
      return;
    }
    journaler = new_journal;
    journaler->set_readonly();
    journaler->set_write_error_handler(new C_MDL_WriteError(this));

    /* Trigger completion */
    if (mds->is_daemon_stopping()) {
      return;
    }
    completion->complete(0);
  }
}


// i am a separate thread
void MDLog::_replay_thread()
{
  dout(10) << __func__ << ": start time: " << replay_start_time << ", now: "
           << ceph::coarse_mono_clock::now() << dendl;

  // loop
  int r = 0;
  int ckpt_err = 0;
  while (1) {
    auto sleep_time = g_conf().get_val<std::chrono::milliseconds>("mds_delay_journal_replay_for_testing");
    if (unlikely(sleep_time > 0ms)) {
      dout(10) << __func__ << ": sleeping for " << sleep_time << "ms" << dendl;
      std::this_thread::sleep_for(sleep_time);
    }
    // wait for read?
    journaler->check_isreadable(); 
    if (journaler->get_error()) {
      r = journaler->get_error();
      dout(0) << "_replay journaler got error " << r << ", aborting" << dendl;
      if (r == -ENOENT) {
        if (mds->is_standby_replay()) {
          // journal has been trimmed by somebody else
          r = -EAGAIN;
        } else {
          mds->clog->error() << "missing journal object";
          mds->damaged_unlocked();
          ceph_abort();  // Should be unreachable because damaged() calls respawn()
        }
      } else if (r == -EINVAL) {
        if (journaler->get_read_pos() < journaler->get_expire_pos()) {
          // this should only happen if you're following somebody else
          if(journaler->is_readonly()) {
            dout(0) << "expire_pos is higher than read_pos, returning EAGAIN" << dendl;
            r = -EAGAIN;
          } else {
            mds->clog->error() << "invalid journaler offsets";
            mds->damaged_unlocked();
            ceph_abort();  // Should be unreachable because damaged() calls respawn()
          }
        } else {
          /* re-read head and check it
           * Given that replay happens in a separate thread and
           * the MDS is going to either shut down or restart when
           * we return this error, doing it synchronously is fine
           * -- as long as we drop the main mds lock--. */
          C_SaferCond reread_fin;
          journaler->reread_head(&reread_fin);
          int err = reread_fin.wait();
          if (err) {
            if (err == -ENOENT && mds->is_standby_replay()) {
              r = -EAGAIN;
              dout(1) << "Journal header went away while in standby replay, journal rewritten?"
                      << dendl;
              break;
            } else {
                dout(0) << "got error while reading head: " << cpp_strerror(err)
                        << dendl;

                mds->clog->error() << "error reading journal header";
                mds->damaged_unlocked();
                ceph_abort();  // Should be unreachable because damaged() calls
                            // respawn()
            }
          }
	  standby_trim_segments();
          if (journaler->get_read_pos() < journaler->get_expire_pos()) {
            dout(0) << "expire_pos is higher than read_pos, returning EAGAIN" << dendl;
            r = -EAGAIN;
          }
        }
      }
      break;
    }

    if (journaler->get_read_pos() == journaler->get_write_pos()) {
      dout(10) << "_replay: read_pos == write_pos" << dendl;
      break;
    }
    
    // read it
    uint64_t pos = journaler->get_read_pos();
    bufferlist bl;
    bool r = journaler->try_read_entry(bl);
    if (!r && journaler->get_error())
      continue;
    ceph_assert(r);
    
    // unpack event
    auto le = LogEvent::decode_event(bl.cbegin());
    if (!le) {
      dout(0) << "_replay " << pos << "~" << bl.length() << " / " << journaler->get_write_pos() 
	      << " -- unable to decode event" << dendl;
      dout(0) << "dump of unknown or corrupt event:\n";
      bl.hexdump(*_dout);
      *_dout << dendl;

      mds->clog->error() << "corrupt journal event at " << pos << "~"
                         << bl.length() << " / "
                         << journaler->get_write_pos();
      if (skip_corrupt_events) {
        continue;
      } else {
        mds->damaged_unlocked();
        ceph_abort();  // Should be unreachable because damaged() calls
                    // respawn()
      }
    } else if (!segments.empty() && dynamic_cast<ELid*>(le.get())) {
      /* This can reasonably happen when a up:stopping MDS restarts after
       * writing ELid. We will merge with the previous segment.
       * We are enforcing the constraint that ESubtreeMap should begin
       * the journal.
       */
      dout(20) << "found ELid not at the start of the journal" << dendl;
      continue;
    }
    le->set_start_off(pos);

    if (auto sb = dynamic_cast<SegmentBoundary*>(le.get()); sb) {
      auto seq = sb->get_seq();
      if (seq > 0) {
        event_seq = seq;
      } else {
        event_seq = pos;
      }
      segments[event_seq] = std::make_shared<LogSegment>(event_seq, pos);
      logger->set(l_mdl_seg, segments.size());
      if (sb->is_major_segment_boundary()) {
        major_segments.insert(event_seq);
        logger->set(l_mdl_segmjr, major_segments.size());
	minor_segments_since_last_major_segment = 0;
      } else {
	++minor_segments_since_last_major_segment;
      }
    } else {
      event_seq++;
    }

    if (major_segments.empty()) {
      dout(0) << __func__ << " " << pos << "~" << bl.length() << " / "
              << journaler->get_write_pos() << " " << le->get_stamp()
              << " -- waiting for major segment."
              << dendl;
      dout(0) << " Log event is " << *le << dendl;
      if (skip_unbounded_events) {
        dout(5) << __func__ << " skipping!" << dendl;
        continue;
      } else {
        mds->damaged_unlocked();
        ceph_abort();  // Should be unreachable because damaged() calls
                       // respawn()
      }
    }

    dout(10) << "_replay " << pos << "~" << bl.length() << " / " << journaler->get_write_pos()
             << " " << le->get_stamp() << ": " << *le << dendl;
    le->_segment = get_current_segment();    // replay may need this
    le->_segment->num_events++;
    le->_segment->end = journaler->get_read_pos();
    num_events++;
    logger->set(l_mdl_ev, num_events);

    if (le->get_type() == EVENT_SUBTREEMAP) {
      // the first subtree map rebuilds the cache from the checkpoint; read it
      // without holding mds_lock
      auto sle = static_cast<ESubtreeMap*>(le.get());
      if (sle->ckpt && !sle->ckpt->reset) {
        bool need;
        {
          std::lock_guard l(mds->mds_lock);
          need = !mds->mdcache->is_subtrees();
        }
        if (need) {
          int err = load_subtree_ckpt(sle->ckpt_base, sle->ckpt_base_versions,
                                      sle->ckpt_base_targets);
          if (err == 0 && !sle->ckpt_base_usable())
            err = -ESTALE;
          if (err < 0 && mds->is_standby_replay()) {
            // the active moved the checkpoint on after trimming the
            // journal past this map: start again from the new head
            dout(1) << "_replay subtree map checkpoint at " << sle->ckpt_base_versions
                    << " does not fit the subtree map at " << pos << " seq "
                    << sle->get_seq() << ": " << cpp_strerror(err)
                    << ", restarting standby replay" << dendl;
            ckpt_err = -EAGAIN;
            break;
          }
          if (err < 0 && err != -ESTALE) {
            mds->clog->error() << "failed to load the subtree map checkpoint: "
                               << cpp_strerror(err);
            mds->damaged_unlocked();
            ceph_abort();  // Should be unreachable because damaged() calls respawn()
          }
          // a stale checkpoint is reported by ESubtreeMap::replay
        }
      }
    }

    {
      std::lock_guard l(mds->mds_lock);
      if (mds->is_daemon_stopping()) {
        return;
      }
      logger->inc(l_mdl_replayed);
      le->replay(mds);
    }

    logger->set(l_mdl_rdpos, pos);
    logger->set(l_mdl_expos, journaler->get_expire_pos());
    logger->set(l_mdl_wrpos, journaler->get_write_pos());
  }
  if (ckpt_err)
    r = ckpt_err;

  // done!
  if (r == 0) {
    ceph_assert(journaler->get_read_pos() == journaler->get_write_pos());
    dout(10) << "_replay - complete, " << num_events
	     << " events" << dendl;

    logger->set(l_mdl_expos, journaler->get_expire_pos());
  }

  safe_pos = journaler->get_write_safe_pos();

  dout(10) << "_replay_thread kicking waiters" << dendl;
  {
    std::lock_guard l(mds->mds_lock);
    if (mds->is_daemon_stopping()) {
      return;
    }
    pre_segments_size = segments.size();  // get num of logs when replay is finished
    finish_contexts(g_ceph_context, waitfor_replay, r);  
  }

  dout(10) << "_replay_thread finish" << dendl;
}

/*
 * Subtree map checkpoint
 *
 * With mds_subtree_map_checkpoint, a subtree map journals only the part of
 * its context that changed since the previous one (SubtreeMapCkpt).  The
 * whole context lives in SubtreeMapCkpt::SHARDS omap objects, each holding
 * in its header the seq of the subtree map it is at.  Replay starts at the
 * oldest major segment, and reads the objects there: each must be at that
 * subtree map, or at the previous one and then takes its delta.  So the
 * objects move forward to the oldest major segment once the journal head no
 * longer points before it, and the journal is not trimmed to the next major
 * segment until they did.
 */
int MDLog::load_subtree_ckpt(std::map<std::string, bufferlist>& ctx,
                             std::vector<uint64_t>& versions,
                             std::vector<uint64_t>& targets)
{
  const unsigned n = SubtreeMapCkpt::SHARDS;
  auto start = ceph_clock_now();
  object_locator_t oloc(mds->get_metadata_pool());
  int rank = mds->get_nodeid();

  struct Req {
    C_SaferCond cond;
    bufferlist hbl;
    int hr = 0, vr = 0;
    bool more = false;
    std::map<std::string, bufferlist> vals;
  };
  versions.assign(n, 0);
  targets.assign(n, 0);
  std::vector<std::string> after(n);
  std::vector<bool> done(n, false), first(n, true);
  unsigned left = n;
  while (left > 0) {
    std::vector<std::unique_ptr<Req>> reqs(n);
    for (unsigned i = 0; i < n; i++) {
      if (done[i])
        continue;
      reqs[i] = std::make_unique<Req>();
      auto& q = *reqs[i];
      ObjectOperation op;
      // the header of every page, to see a shard moving on in between
      op.omap_get_header(&q.hbl, &q.hr);
      op.omap_get_vals(after[i], "", 100000, &q.vals, &q.more, &q.vr);
      mds->objecter->read(object_t(SubtreeMapCkpt::object_name(rank, i)), oloc,
                          op, CEPH_NOSNAP, nullptr, 0, &q.cond);
    }
    int err = 0;
    for (unsigned i = 0; i < n; i++) {
      if (!reqs[i])
        continue;
      auto& q = *reqs[i];
      int r = q.cond.wait();
      if (err)
        continue;
      if (r == -ENOENT) {
        if (!first[i]) {
          // removed between two pages
          err = -ESTALE;
          continue;
        }
        done[i] = true;
        left--;
        continue;
      }
      if (r < 0 || q.hr < 0 || q.vr < 0) {
        err = r < 0 ? r : (q.hr < 0 ? q.hr : q.vr);
        continue;
      }
      uint64_t v, to;
      if (SubtreeMapCkpt::decode_header(q.hbl, &v, &to) < 0) {
        err = -EINVAL;
        continue;
      }
      if (first[i]) {
        first[i] = false;
        versions[i] = v;
        targets[i] = to;
      } else if (v != versions[i] || to != targets[i]) {
        err = -ESTALE;
        continue;
      }
      if (!q.vals.empty())
        after[i] = q.vals.rbegin()->first;
      bool last = !q.more || q.vals.empty();
      ctx.merge(q.vals);
      if (last) {
        done[i] = true;
        left--;
      }
    }
    if (err)
      return err;
  }
  logger->tinc(l_mdl_smap_ckpt_load, ceph_clock_now() - start);
  dout(1) << __func__ << " " << ctx.size() << " keys, versions " << versions
          << " targets " << targets << " in " << (ceph_clock_now() - start)
          << dendl;
  return 0;
}

class C_IO_MDL_SmapCkptVersions : public MDSIOContextBase {
public:
  explicit C_IO_MDL_SmapCkptVersions(MDLog *m)
    : MDSIOContextBase(true), mdlog(m),
      hbl(SubtreeMapCkpt::SHARDS), hr(SubtreeMapCkpt::SHARDS, 0),
      rs(SubtreeMapCkpt::SHARDS, 0) {}
  void print(std::ostream& out) const override {
    out << "mdlog_smap_ckpt_versions";
  }
  MDLog *mdlog;
  std::vector<bufferlist> hbl;
  std::vector<int> hr, rs;
protected:
  void finish(int r) override {
    std::vector<uint64_t> versions(SubtreeMapCkpt::SHARDS, 0);
    std::vector<uint64_t> targets(SubtreeMapCkpt::SHARDS, 0);
    for (unsigned i = 0; r == 0 && i < SubtreeMapCkpt::SHARDS; i++) {
      if (rs[i] == -ENOENT)
        continue;
      if (rs[i] < 0) {
        r = rs[i];
      } else if (hr[i] < 0) {
        r = hr[i];
      } else {
        r = SubtreeMapCkpt::decode_header(hbl[i], &versions[i], &targets[i]);
      }
    }
    mdlog->_subtree_ckpt_versions_read(r, std::move(versions),
                                       std::move(targets));
  }
  MDSRank *get_mds() override { return mdlog->mds; }
};

class C_IO_MDL_SmapCkptCommit : public MDSIOContextBase {
public:
  C_IO_MDL_SmapCkptCommit(MDLog *m, uint64_t s, utime_t t)
    : MDSIOContextBase(true), mdlog(m), seq(s), start(t) {}
  void print(std::ostream& out) const override {
    out << "mdlog_smap_ckpt_commit(" << seq << ")";
  }
protected:
  void finish(int r) override {
    mdlog->_subtree_ckpt_committed(r, seq, start);
  }
  MDSRank *get_mds() override { return mdlog->mds; }
  MDLog *mdlog;
  uint64_t seq;
  utime_t start;
};

class C_IO_MDL_SmapCkptReset : public MDSIOContextBase {
public:
  C_IO_MDL_SmapCkptReset(MDLog *m, MDSContext *c)
    : MDSIOContextBase(true), mdlog(m), fin(c) {}
  void print(std::ostream& out) const override {
    out << "mdlog_smap_ckpt_reset";
  }
protected:
  void finish(int r) override {
    mdlog->_subtree_ckpt_reset(r, fin);
  }
  MDSRank *get_mds() override { return mdlog->mds; }
  MDLog *mdlog;
  MDSContext *fin;
};

/*
 * A rank that starts with a new journal (creating, or starting after it
 * was stopped) counts its seqs from the start again.  Remove the
 * checkpoint objects an earlier journal of the rank left behind, so their
 * versions are never taken as ahead of the new journal.
 */
void MDLog::reset_subtree_ckpt(MDSContext *c)
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  dout(10) << __func__ << dendl;
  smap_ckpt_versions.clear();
  smap_ckpt_targets.clear();
  smap_ckpt_busy = true;
  object_locator_t oloc(mds->get_metadata_pool());
  int rank = mds->get_nodeid();
  SnapContext snapc;
  C_GatherBuilder gather(g_ceph_context,
                         new C_OnFinisher(new C_IO_MDL_SmapCkptReset(this, c),
                                          mds->finisher));
  for (unsigned i = 0; i < SubtreeMapCkpt::SHARDS; i++) {
    auto sub = gather.new_sub();
    mds->objecter->remove(object_t(SubtreeMapCkpt::object_name(rank, i)), oloc,
                          snapc, ceph::real_clock::now(), 0,
                          new LambdaContext([sub](int r) {
                            sub->complete(r == -ENOENT ? 0 : r);
                          }));
  }
  gather.activate();
}

void MDLog::_subtree_ckpt_reset(int r, MDSContext *c)
{
  smap_ckpt_busy = false;
  if (r < 0) {
    derr << __func__ << " failed to remove the subtree map checkpoint: "
         << cpp_strerror(r) << dendl;
    mds->handle_write_error(r);
  } else {
    smap_ckpt_versions.assign(SubtreeMapCkpt::SHARDS, 0);
    smap_ckpt_targets.assign(SubtreeMapCkpt::SHARDS, 0);
  }
  c->complete(r);
}

void MDLog::_subtree_ckpt_versions_read(int r, std::vector<uint64_t>&& versions,
                                        std::vector<uint64_t>&& targets)
{
  smap_ckpt_busy = false;
  if (r < 0) {
    dout(0) << __func__ << " failed to read the subtree map checkpoint: "
            << cpp_strerror(r) << dendl;
    return;
  }
  dout(10) << __func__ << " " << versions << " targets " << targets << dendl;
  // No map of this journal is past its last event.  A shard that is comes
  // from an earlier journal of the rank, e.g. before a forced journal
  // reset: take it as empty, so the next map rewrites it.
  for (unsigned i = 0; i < versions.size(); i++) {
    auto to = i < targets.size() ? targets[i] : 0;
    if (versions[i] <= event_seq && to <= event_seq)
      continue;
    mds->clog->warn() << "subtree map checkpoint shard " << i << " is at "
                      << versions[i]
                      << (to ? " on its way to " + std::to_string(to) : "")
                      << ", past the journal at " << event_seq
                      << "; rewriting it";
    versions[i] = 0;
    if (i < targets.size())
      targets[i] = 0;
  }
  smap_ckpt_versions = std::move(versions);
  smap_ckpt_targets = std::move(targets);
  maybe_advance_subtree_ckpt();
}

void MDLog::_subtree_ckpt_committed(int r, uint64_t seq, utime_t start)
{
  smap_ckpt_busy = false;
  if (r < 0) {
    derr << __func__ << " failed to write the subtree map checkpoint: "
         << cpp_strerror(r) << dendl;
    mds->handle_write_error(r);
    return;
  }
  for (auto& v : smap_ckpt_versions)
    v = std::max(v, seq);
  smap_ckpt_targets.assign(smap_ckpt_versions.size(), 0);
  logger->tinc(l_mdl_smap_ckpt_commit, ceph_clock_now() - start);
  dout(10) << __func__ << " at " << seq << " in " << (ceph_clock_now() - start)
           << dendl;
  // trim what waited for the checkpoint, and go on with the next segment
  if (!mds->is_daemon_stopping()) {
    trim_expired_segments();
    maybe_advance_subtree_ckpt();
  }
}

void MDLog::maybe_advance_subtree_ckpt()
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  if (smap_ckpt_busy || mds->is_any_replay() || mds->mdcache->is_readonly())
    return;

  LogSegmentRef ls;
  uint64_t offset;
  {
    std::lock_guard l(submit_mutex);
    if (segments.empty())
      return;
    ls = segments.begin()->second;
    offset = ls->offset;
  }
  auto ck = ls->smap_ckpt;
  if (!ck || subtree_ckpt_reached(ls->seq))
    return;

  // replay must not start before this segment any more
  if (journaler->get_last_committed().expire_pos < offset) {
    dout(10) << __func__ << " waiting for the journal head to reach " << *ls << dendl;
    smap_ckpt_head_wait = true;
    write_head(nullptr);
    return;
  }

  const unsigned n = SubtreeMapCkpt::SHARDS;
  object_locator_t oloc(mds->get_metadata_pool());
  int rank = mds->get_nodeid();

  if (smap_ckpt_versions.empty()) {
    smap_ckpt_busy = true;
    auto c = new C_IO_MDL_SmapCkptVersions(this);
    C_GatherBuilder gather(g_ceph_context, new C_OnFinisher(c, mds->finisher));
    for (unsigned i = 0; i < n; i++) {
      ObjectOperation op;
      op.omap_get_header(&c->hbl[i], &c->hr[i]);
      auto sub = gather.new_sub();
      mds->objecter->read(object_t(SubtreeMapCkpt::object_name(rank, i)), oloc,
                          op, CEPH_NOSNAP, nullptr, 0,
                          new LambdaContext([c, i, sub](int r) {
                            c->rs[i] = r;
                            sub->complete(0);
                          }));
    }
    gather.activate();
    return;
  }

  // shards at this map already are done; the others must be at the previous
  // map, unless the delta is a reset.  A shard on its way to this map when
  // an MDS stopped takes the whole delta again.
  std::vector<bool> todo(n, false);
  for (unsigned i = 0; i < n; i++) {
    auto v = smap_ckpt_versions[i];
    auto to = smap_ckpt_targets.empty() ? 0 : smap_ckpt_targets[i];
    if (v >= ls->seq && to == 0)
      continue;
    if (!ck->reset && (v != ck->prev || (to != 0 && to != ls->seq))) {
      if (smap_ckpt_broken_at != ls->seq) {
        smap_ckpt_broken_at = ls->seq;
        mds->clog->warn() << "subtree map checkpoint shard " << i << " is at " << v
                          << (to ? " on its way to " + std::to_string(to) : "")
                          << ", segment " << ls->seq << " needs " << ck->prev
                          << "; journaling the whole subtree map context again";
        mds->mdcache->smap_ckpt_invalidate();
      }
      return;
    }
    todo[i] = true;
  }

  std::vector<std::set<std::string>> rms(n);
  std::vector<std::map<std::string, bufferlist>> sets(n);
  for (const auto& k : ck->rm) {
    auto i = SubtreeMapCkpt::shard_of(k);
    if (todo[i])
      rms[i].insert(k);
  }
  for (const auto& [k, v] : ck->set) {
    auto i = SubtreeMapCkpt::shard_of(k);
    if (todo[i])
      sets[i].emplace_hint(sets[i].end(), k, v);
  }

  auto start = ceph_clock_now();
  smap_ckpt_busy = true;
  SnapContext snapc;
  C_GatherBuilder gather(g_ceph_context,
                         new C_OnFinisher(new C_IO_MDL_SmapCkptCommit(this, ls->seq, start),
                                          mds->finisher));
  const size_t max_keys = std::max<uint64_t>(1,
      g_conf().get_val<uint64_t>("mds_subtree_map_checkpoint_op_max_keys"));
  const size_t max_bytes =
      g_conf().get_val<Option::size_t>("mds_subtree_map_checkpoint_op_max_bytes");
  size_t nops = 0;
  const uint64_t kill_at =
      g_conf().get_val<uint64_t>("mds_kill_subtree_map_checkpoint_at");
  uint64_t multi_sent = 0;
  bool killing = false;
  for (unsigned i = 0; i < n; i++) {
    if (!todo[i])
      continue;
    // ops to one object apply in order; the version goes last
    std::vector<ObjectOperation> ops(1);
    ops.back().create(false);
    if (ck->reset)
      ops.back().omap_clear();
    size_t keys = 0, bytes = 0;
    std::set<std::string> rm_part;
    for (auto& k : rms[i]) {
      if (keys >= max_keys) {
        ops.back().omap_rm_keys(rm_part);
        rm_part.clear();
        ops.emplace_back();
        keys = bytes = 0;
      }
      rm_part.insert(k);
      keys++;
    }
    if (!rm_part.empty())
      ops.back().omap_rm_keys(rm_part);
    std::map<std::string, bufferlist> set_part;
    for (auto& [k, v] : sets[i]) {
      size_t b = k.size() + v.length();
      if (keys >= max_keys || (keys > 0 && bytes + b > max_bytes)) {
        if (!set_part.empty())
          ops.back().omap_set(set_part);
        set_part.clear();
        ops.emplace_back();
        keys = bytes = 0;
      }
      set_part.emplace_hint(set_part.end(), k, v);
      keys++;
      bytes += b;
    }
    if (!set_part.empty())
      ops.back().omap_set(set_part);
    if (ops.size() > 1) {
      // a shard written in several ops says until the last one is done
      // that it is on its way from its map to this one: replay applies
      // the whole delta to it again, see SubtreeMapCkpt::encode_header()
      bufferlist mbl;
      SubtreeMapCkpt::encode_header(smap_ckpt_versions[i], ls->seq, mbl);
      ObjectOperation first;
      first.omap_set_header(mbl);
      ops.insert(ops.begin(), std::move(first));
    }
    bufferlist hbl;
    SubtreeMapCkpt::encode_header(ls->seq, 0, hbl);
    ops.back().omap_set_header(hbl);

    object_t oid(SubtreeMapCkpt::object_name(rank, i));
    const bool multi = ops.size() > 1;
    for (auto& op : ops) {
      Context *fin = gather.new_sub();
      if (multi && kill_at && ++multi_sent == kill_at) {
        // for tests: the MDS dies with the rest of the ops not sent yet
        killing = true;
        fin = new LambdaContext([](int) {
          ceph_abort_msg("mds_kill_subtree_map_checkpoint_at");
        });
      }
      mds->objecter->mutate(oid, oloc, op, snapc, ceph::real_clock::now(), 0,
                            fin);
      nops++;
      if (killing)
        break;
    }
    if (killing)
      break;
  }
  dout(10) << __func__ << " to " << *ls << (ck->reset ? " reset" : "")
           << " set " << ck->set.size() << " rm " << ck->rm.size()
           << " in " << nops << " ops" << dendl;
  gather.activate();
}

void MDLog::standby_trim_segments()
{
  dout(10) << "standby_trim_segments" << dendl;
  uint64_t expire_pos = journaler->get_expire_pos();
  dout(10) << " expire_pos=" << expire_pos << dendl;

  mds->mdcache->open_file_table.trim_destroyed_inos(expire_pos);

  bool removed_segment = false;
  while (have_any_segments()) {
    auto&& ls = get_oldest_segment();
    dout(10) << " maybe trim " << *ls << dendl;

    if (ls->end > expire_pos) {
      dout(10) << " won't remove, not expired!" << dendl;
      break;
    }

    if (segments.size() == 1) {
      dout(10) << " won't remove, last segment!" << dendl;
      break;
    }

    dout(10) << " removing segment" << dendl;
    mds->mdcache->standby_trim_segment(ls);
    remove_oldest_segment();
    if (pre_segments_size > 0) {
      --pre_segments_size;
    }
    removed_segment = true;
  }

  if (removed_segment) {
    dout(20) << " calling mdcache->trim!" << dendl;
    mds->mdcache->trim();
  } else {
    dout(20) << " removed no segments!" << dendl;
  }
}

void MDLog::dump_replay_status(Formatter *f) const
{
  f->open_object_section("replay_status");
  f->dump_unsigned("journal_read_pos", journaler ? journaler->get_read_pos() : 0);
  f->dump_unsigned("journal_write_pos", journaler ? journaler->get_write_pos() : 0);
  f->dump_unsigned("journal_expire_pos", journaler ? journaler->get_expire_pos() : 0);
  f->dump_unsigned("num_events", get_num_events());
  f->dump_unsigned("num_segments", get_num_segments());
  f->close_section();
}


void MDLog::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mdsmap)
{
  if (changed.count("mds_debug_subtrees")) {
    debug_subtrees = g_conf().get_val<bool>("mds_debug_subtrees");
  }
  if (changed.count("mds_log_event_large_threshold")) {
    event_large_threshold = g_conf().get_val<uint64_t>("mds_log_event_large_threshold");
  }
  if (changed.count("mds_log_events_per_segment")) {
    events_per_segment = g_conf().get_val<uint64_t>("mds_log_events_per_segment");
  }
  if (changed.count("mds_log_safe_batch_max")) {
    safe_batch_max = g_conf().get_val<uint64_t>("mds_log_safe_batch_max");
  }
  if (changed.count("mds_log_safe_batch_max_us")) {
    safe_batch_max_us = g_conf().get_val<uint64_t>("mds_log_safe_batch_max_us");
  }
  if (changed.count("mds_log_max_events")) {
    max_events = g_conf().get_val<int64_t>("mds_log_max_events");
  }
  if (changed.count("mds_log_max_segments")) {
    max_segments = g_conf().get_val<uint64_t>("mds_log_max_segments");
  }
  if (changed.count("mds_log_pause")) {
    pause = g_conf().get_val<bool>("mds_log_pause");
    if (!pause) {
      kick_submitter();
    }
  }
  if (changed.count("mds_log_skip_corrupt_events")) {
    skip_corrupt_events = g_conf().get_val<bool>("mds_log_skip_corrupt_events");
  }
  if (changed.count("mds_log_skip_unbounded_events")) {
    skip_unbounded_events = g_conf().get_val<bool>("mds_log_skip_unbounded_events");
  }
  if (changed.count("mds_log_trim_decay_rate")){
    log_trim_counter = DecayCounter(g_conf().get_val<double>("mds_log_trim_decay_rate"));
  }
  if (changed.count("mds_log_warn_factor")) {
    log_warn_factor = g_conf().get_val<double>("mds_log_warn_factor");
  }
  if (changed.count("mds_log_minor_segments_per_major_segment")) {
    minor_segments_per_major_segment = g_conf().get_val<uint64_t>("mds_log_minor_segments_per_major_segment");
  }
}
