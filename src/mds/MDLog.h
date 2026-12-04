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
#ifndef CEPH_MDLOG_H
#define CEPH_MDLOG_H

#include "common/fair_mutex.h"
#include "include/common_fwd.h"
#include "include/utime.h"

enum {
  l_mdl_first = 5000,
  l_mdl_evlrg,
  l_mdl_evadd,
  l_mdl_evex,
  l_mdl_evtrm,
  l_mdl_ev,
  l_mdl_evexg,
  l_mdl_evexd,
  l_mdl_segadd,
  l_mdl_segex,
  l_mdl_segtrm,
  l_mdl_seg,
  l_mdl_segmjr,
  l_mdl_segexg,
  l_mdl_segexd,
  l_mdl_expos,
  l_mdl_wrpos,
  l_mdl_rdpos,
  l_mdl_jlat,
  l_mdl_replayed,
  l_mdl_smap_build,
  l_mdl_smap_encode,
  l_mdl_smap_bytes,
  l_mdl_smap_seg_bytes,
  l_mdl_smap_subtrees,
  l_mdl_smap_bounds,
  l_mdl_smap_dirs,
  l_mdl_smap_inodes,
  l_mdl_smap_ckpt_set,
  l_mdl_smap_ckpt_rm,
  l_mdl_smap_ckpt_commit,
  l_mdl_smap_ckpt_load,
  l_mdl_last,
};

#include "include/fs_types.h" // for inodeno_t
#include "include/types.h"
#include "include/Context.h"

#include "common/DecayCounter.h"
#include "common/Thread.h"

#include "LogSegment.h"
#include "SegmentBoundary.h"
#include "LogSegmentRef.h"

#include <atomic>
#include <deque>
#include <list>
#include <map>
#include <set>
#include <string>
#include <vector>

struct EstimatedReplayTime;
class Journaler;
class JournalPointer;
class LogEvent;
class MDSContext;
class MDSLogContextBase;
class MDSMap;
class MDSRank;
class LogSegment;
class ESubtreeMap;

struct BacktraceBatch;

class MDLog {
public:

  MDLog(MDSRank *m);
  ~MDLog();

  const std::set<LogSegmentRef> &get_expiring_segments() const
  {
    return expiring_segments;
  }

  void create_logger();
  // every subtree map but the debug ones (see MDCache::create_subtree_map)
  void note_subtree_map(ESubtreeMap *sle, utime_t build);
  void set_write_iohint(unsigned iohint_flags);

  LogSegmentRef const& peek_current_segment() {
    static LogSegmentRef const nullsegment = nullptr;
    return segments.empty() ? nullsegment : segments.rbegin()->second;
  }

  LogSegmentRef const& get_current_segment() { 
    ceph_assert(!segments.empty());
    return segments.rbegin()->second;
  }

  LogSegmentRef const& get_segment(LogSegment::seq_t seq) {
    static LogSegmentRef const nullsegment = nullptr;
    auto it = segments.find(seq);
    if (it != segments.end()) {
      return it->second;
    } else {
      return nullsegment;
    }
  }

  bool have_any_segments() const {
    return !segments.empty();
  }

  void flush_logger();

  uint64_t get_num_events() const { return num_events; }
  uint64_t get_num_segments() const { return segments.size(); }

  auto get_debug_subtrees() const {
    return events_per_segment;
  }
  auto get_max_segments() const {
    return max_segments;
  }

  uint64_t get_read_pos() const;
  uint64_t get_write_pos() const;
  uint64_t get_safe_pos() const;
  Journaler *get_journaler() { return journaler; }
  bool empty() const { return segments.empty(); }

  uint64_t get_last_major_segment_seq() const {
    ceph_assert(!major_segments.empty());
    return *major_segments.rbegin();
  }
  uint64_t get_last_segment_seq() const {
    ceph_assert(!segments.empty());
    return segments.rbegin()->first;
  }

  bool is_capped() const { return mds_is_shutting_down; }
  void cap();

  void kick_submitter();
  void shutdown();

  void finish_head_waiters();

  uint64_t get_next_event_seq() const { return event_seq + 1; }

  // subtree map checkpoint
  int load_subtree_ckpt(std::map<std::string, bufferlist>& ctx,
                        std::vector<uint64_t>& versions,
                        std::vector<uint64_t>& targets);
  void maybe_advance_subtree_ckpt();
  void _subtree_ckpt_versions_read(int r, std::vector<uint64_t>&& versions,
                                   std::vector<uint64_t>&& targets);
  void _subtree_ckpt_committed(int r, uint64_t seq, utime_t start);
  void reset_subtree_ckpt(MDSContext *c);
  void _subtree_ckpt_reset(int r, MDSContext *c);

  LogSegment::seq_t submit_entry(LogEvent *e, MDSLogContextBase* c = 0) {
    std::lock_guard l(submit_mutex);
    auto seq = _submit_entry(e, c);
    _segment_upkeep();
    submit_cond.notify_all();
    return seq;
  }

  void wait_for_safe(Context* c);
  void flush();
  bool is_flushed() const {
    return unflushed == 0;
  }

  void trim_expired_segments(MDSContext* ctx=nullptr) {
    std::unique_lock locker(submit_mutex);
    _trim_expired_segments(locker, ctx);
  }
  int trim_all() {
    return trim_to(0);
  }
  int trim_to(SegmentBoundary::seq_t);

  void create(MDSContext *onfinish);  // fresh, empty log! 
  void open(MDSContext *onopen);      // append() or replay() to follow!
  void reopen(MDSContext *onopen);
  void append();
  void replay(MDSContext *onfinish);
  EstimatedReplayTime get_estimated_replay_finish_time();

  void standby_trim_segments();

  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);

  void dump_replay_status(Formatter *f) const;

  MDSRank *mds;
  // replay state
  std::map<inodeno_t, std::set<inodeno_t>> pending_exports;

  // beacon needs me too
  bool is_trim_slow() const;

  // Called from the finisher thread.
  void queue_backtrace_batch(std::shared_ptr<BacktraceBatch> batch);
  void backtrace_op_done(std::shared_ptr<BacktraceBatch> batch, size_t idx,
			 int r);

protected:
  struct PendingEvent {
    PendingEvent(LogEvent *e, Context* c, bool f=false) : le(e), fin(c), flush(f) {}
    LogEvent *le;
    Context* fin;
    bool flush;
  };

  // -- replay --
  class ReplayThread : public Thread {
  public:
    explicit ReplayThread(MDLog *l) : log(l) {}
    void* entry() override {
      log->_replay_thread();
      return 0;
    }
  private:
    MDLog *log;
  } replay_thread;

  // Journal recovery/rewrite logic
  class RecoveryThread : public Thread {
  public:
    explicit RecoveryThread(MDLog *l) : log(l) {}
    void set_completion(MDSContext *c) {completion = c;}
    void* entry() override {
      log->_recovery_thread(completion);
      return 0;
    }
  private:
    MDLog *log;
    MDSContext *completion = nullptr;
  } recovery_thread;

  class SubmitThread : public Thread {
  public:
    explicit SubmitThread(MDLog *l) : log(l) {}
    void* entry() override {
      log->_submit_thread();
      return 0;
    }
  private:
    MDLog *log;
  } submit_thread;

  friend class ReplayThread;
  friend class C_MDL_Replay;
  friend class MDSLogContextBase;
  friend class SubmitThread;
  // -- subtreemaps --
  friend class ESubtreeMap;
  friend class MDCache;

  void _replay();         // old way
  void _replay_thread();  // new way

  void _recovery_thread(MDSContext *completion);
  void _reformat_journal(JournalPointer const &jp, Journaler *old_journal, MDSContext *completion);

  void set_safe_pos(uint64_t pos)
  {
    std::lock_guard l(submit_mutex);
    ceph_assert(pos >= safe_pos);
    safe_pos = pos;
  }

  void _submit_thread();
  void _wait_for_flush(MDSLogContextBase *fin);
  void _complete_safe_events();
  void _drop_safe_events(int r);

  LogSegmentRef const& get_oldest_segment() {
    return segments.begin()->second;
  }
  void remove_oldest_segment() {
    ceph_assert(!segments.empty());
    segments.erase(segments.begin());
  }

  uint64_t num_events = 0; // in events
  uint64_t unflushed = 0;
  bool mds_is_shutting_down = false;

  // Log position which is persistent *and* for which
  // submit_entry wait_for_safe callbacks have already
  // been called.
  uint64_t safe_pos = 0;

  inodeno_t ino;
  Journaler *journaler = nullptr;

  PerfCounters *logger = nullptr;

  bool already_replayed = false;

  std::vector<MDSContext*> waitfor_replay;

  // -- segments --
  std::map<uint64_t,LogSegmentRef> segments;
  std::size_t pre_segments_size = 0;            // the num of segments when the mds finished replay-journal, to calc the num of segments growing
  LogSegment::seq_t event_seq = 0;
  uint64_t expiring_events = 0;
  uint64_t expired_events = 0;

  int64_t mdsmap_up_features = 0;
  std::map<uint64_t,std::list<PendingEvent> > pending_events; // log segment -> event list
  ceph::fair_mutex submit_mutex{"MDLog::submit_mutex"};
  std::condition_variable_any submit_cond;

  // Completions of submitted events, in journal order, waiting for the
  // journal to make them safe.  The submit thread appends; the finisher
  // runs every safe one under a single mds_lock acquisition.
  ceph::mutex safe_waiters_lock = ceph::make_mutex("MDLog::safe_waiters_lock");
  std::deque<MDSLogContextBase*> safe_waiters;
  // Safe completions taken off safe_waiters and not yet run, the first
  // safe_prepared of them past pre_finish().  Finisher thread only: every
  // C_MDL_SafeKick runs on the Journaler's finisher.  The one exception is
  // Journaler::wait_for_flush() completing a kick inline, with -EAGAIN,
  // when the Journaler is already STATE_STOPPING; that only happens after
  // shutdown() has joined the submit thread, and such a kick only goes to
  // _drop_safe_events(), which does not touch these.
  std::vector<MDSLogContextBase*> safe_ready;
  size_t safe_prepared = 0;
  // mds_log_safe_batch, read once at startup and never changed, so that
  // every completion of the process takes the same path
  bool safe_batch = true;
  // mds_log_safe_batch_max{,_us}, read by the finisher thread
  std::atomic_uint64_t safe_batch_max;
  std::atomic_uint64_t safe_batch_max_us;
  // Backtrace writes of expiring segments, issued at most
  // mds_log_expire_backtrace_max_inflight at a time, so that a segment
  // full of new files does not flood the OSDs and hold up the journal.
  // Finisher thread only.
  std::deque<std::shared_ptr<BacktraceBatch>> backtrace_batches;
  uint64_t backtrace_inflight = 0;

private:
  // the version of each subtree map checkpoint shard, once known
  std::vector<uint64_t> smap_ckpt_versions;
  // the map a shard was on its way to when it was read, or 0
  std::vector<uint64_t> smap_ckpt_targets;
  bool smap_ckpt_busy = false;
  bool smap_ckpt_head_wait = false;
  uint64_t smap_ckpt_broken_at = 0;
  bool subtree_ckpt_reached(uint64_t v) const {
    if (smap_ckpt_versions.empty())
      return false;
    for (auto x : smap_ckpt_versions) {
      if (x < v)
        return false;
    }
    return true;
  }

  friend class C_MaybeExpiredSegment;
  friend class C_MDL_Flushed;
  friend class C_MDL_SafeKick;
  friend class C_OFT_Committed;

  void try_to_commit_open_file_table(uint64_t last_seq);
  void issue_backtraces();
  LogSegmentRef const& _start_new_segment(SegmentBoundary* sb);
  void _segment_upkeep();
  LogSegment::seq_t _submit_entry(LogEvent* e, MDSLogContextBase* c);

  void try_expire(LogSegmentRef const& ls, int op_prio);
  void _maybe_expired(LogSegmentRef const& ls, int op_prio);
  void _expired(LogSegmentRef const& ls);
  void _trim_expired_segments(auto& locker, MDSContext* ctx=nullptr);
  void write_head(MDSContext *onfinish);

  void trim();
  void log_trim_upkeep(void);

  bool debug_subtrees;
  std::atomic_uint64_t event_large_threshold; // accessed by submit thread
  uint64_t events_per_segment;
  int64_t max_events;
  uint64_t max_segments;
  uint64_t minor_segments_per_major_segment;
  bool pause;
  bool skip_corrupt_events;
  bool skip_unbounded_events;

  std::set<uint64_t> major_segments;
  std::set<LogSegmentRef> expired_segments;
  std::set<LogSegmentRef> expiring_segments;
  uint64_t minor_segments_since_last_major_segment = 0;
  uint64_t last_subtree_map_pos = 0;  // accessed by submit thread
  double log_warn_factor;

  // log trimming decay counter
  DecayCounter log_trim_counter;

  // log trimming upkeeper thread
  std::thread upkeep_thread;
  // guarded by mds_lock
  std::condition_variable_any cond;
  std::atomic<bool> upkeep_log_trim_shutdown{false};

  std::map<uint64_t, std::vector<Context*>> waiting_for_expire; // protected by mds_lock

  ceph::coarse_mono_time replay_start_time = ceph::coarse_mono_clock::zero();
};
#endif
