// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "BlockDiffScanner.h"

#include <algorithm>
#include <sstream>

#include "common/Finisher.h"
#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/perf_counters.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "osd/OSDMap.h"
#include "osdc/ObjectSnapDiff.h"
#include "osdc/Objecter.h"
#include "osdc/Striper.h"

#define dout_subsys ceph_subsys_client
#undef dout_prefix
#define dout_prefix *_dout << "client.blockdiff " << __func__ << ": "

struct BlockDiffScanner::C_ListSnaps : public Context {
  BlockDiffScanner *scanner;
  BlockDiffScanRef scan;
  uint64_t objno;
  ceph_tid_t tid = 0;   // set under the scanner's lock
  librados::snap_set_t snaps;
  int rval = 0;

  C_ListSnaps(BlockDiffScanner *scanner, const BlockDiffScanRef &scan,
              uint64_t objno)
    : scanner(scanner), scan(scan), objno(objno) {}

  void finish(int r) override {
    // LIST_SNAPS on an absent object fails the request with -ENOENT and the
    // empty reply then leaves the decoder with -EIO in rval. Keep the error
    // of the request.
    scanner->handle_listsnaps(this, r < 0 ? r : rval);
  }
};

BlockDiffScanner::BlockDiffScanner(CephContext *cct, Objecter *objecter,
                                   Finisher *finisher, PerfCounters *logger,
                                   const PerfIdx &idx)
  : cct(cct), objecter(objecter), finisher(finisher), logger(logger),
    idx(idx)
{
}

BlockDiffScanner::~BlockDiffScanner()
{
  ceph_assert(inflight == 0);
}

void BlockDiffScanner::set_limits(uint64_t _per_file, uint64_t _max_inflight,
                                  uint64_t _max_backlog)
{
  std::unique_lock l(lock);
  per_file = std::max<uint64_t>(_per_file, 1);
  max_inflight = std::max<uint64_t>(_max_inflight, 1);
  max_backlog = std::max<uint64_t>(_max_backlog, 1);
  ldout(cct, 10) << "per_file=" << per_file << " max_inflight=" << max_inflight
                 << " max_backlog=" << max_backlog << dendl;
  // a limit that went up is room for more listings
  kick();
}

// What a scan adds to the backlog of its group: itself and the ranges it
// holds, for as long as it runs ahead of the callers.
void BlockDiffScanner::recharge(BlockDiffScan &s)
{
  uint64_t c = (s.started && !s.taken && !s.cancelled) ? 1 + s.unread() : 0;
  if (c == s.charge) {
    return;
  }
  auto it = groups.find(s.group);
  ceph_assert(it != groups.end());
  it->second.backlog += c - s.charge;
  s.charge = c;
}

// Every object of the scan was listed.
void BlockDiffScanner::finish(BlockDiffScan &s)
{
  if (s.has_tail && s.size2 > s.tail_off) {
    // the file has more objects in the newer snapshot, all of that changed
    s.ready.union_insert(s.tail_off, s.size2 - s.tail_off);
  }
  s.finished = true;
}

BlockDiffScanRef BlockDiffScanner::add(std::string_view group, inodeno_t ino,
                                       snapid_t snapid1, snapid_t snapid2,
                                       const file_layout_t &layout1,
                                       const file_layout_t &layout2,
                                       uint64_t size1, uint64_t size2)
{
  auto s = std::make_shared<BlockDiffScan>();
  s->group = group;
  s->ino = ino;
  s->snapid1 = snapid1;
  s->snapid2 = snapid2;
  s->layout = layout2;
  s->size2 = size2;

  // The cases with nothing to list are the ones MDCache::file_blockdiff()
  // answers without listing.
  if (snapid1 == snapid2) {
    s->started = s->finished = true;
  } else if (layout1 != layout2) {
    // nothing can be said object by object, report the whole file
    if (size2 > 0) {
      s->ready.insert(0, size2);
    }
    s->started = s->finished = true;
  } else {
    uint64_t n1 = Striper::get_num_objects(layout1, size1);
    uint64_t n2 = Striper::get_num_objects(layout2, size2);
    s->num_objects = std::min(n1, n2);
    if (n1 < n2) {
      s->has_tail = true;
      s->tail_off = Striper::get_file_offset(cct, &s->layout, n1, 0);
    }
    if (s->num_objects == 0) {
      finish(*s);
      s->started = true;
    }
  }

  std::unique_lock l(lock);
  ldout(cct, 10) << "ino=" << ino << " snaps=" << snapid1 << "," << snapid2
                 << " size2=" << size2 << " objects=" << s->num_objects
                 << " group=" << s->group << (s->finished ? " nothing to list" : "")
                 << dendl;
  if (stopping) {
    s->cancelled = true;
    return s;
  }
  scans.insert(s);
  auto it = groups.try_emplace(s->group).first;
  ++it->second.scans;
  if (s->started) {
    recharge(*s);
  } else {
    it->second.registered.push_back(s);
    s->pos = std::prev(it->second.registered.end());
    kick();
  }
  return s;
}

bool BlockDiffScanner::can_send(const BlockDiffScan &s) const
{
  return !s.cancelled && s.err == 0 && s.next_obj < s.num_objects &&
         s.inflight < per_file && s.unread() <= PAUSE_RANGES;
}

void BlockDiffScanner::send_one(const BlockDiffScanRef &s)
{
  uint64_t objno = s->next_obj++;
  auto *c = new C_ListSnaps(this, s, objno);
  ObjectOperation op;
  op.list_snaps(&c->snaps, &c->rval);
  ++s->inflight;
  ++inflight;
  // The reply is handled on the finisher, never in here, so the lock can be
  // held across the call and the tid is set before anybody looks at it.
  c->tid = objecter->read(file_object_t(s->ino, objno),
                          OSDMap::file_to_object_locator(s->layout),
                          op, CEPH_SNAPDIR, nullptr, 0,
                          new C_OnFinisher(c, finisher));
  ops.emplace(c->tid, s);
  if (logger) {
    logger->inc(idx.listsnaps);
  }
  if (s->next_obj == s->num_objects) {
    running.erase(s->pos);
    s->in_running = false;
  }
}

void BlockDiffScanner::start(const BlockDiffScanRef &s)
{
  ceph_assert(!s->started && s->num_objects > 0);
  s->started = true;
  running.push_back(s);
  s->pos = std::prev(running.end());
  s->in_running = true;
  recharge(*s);
  if (logger) {
    logger->inc(idx.scans);
    if (!s->taken) {
      logger->inc(idx.scans_ahead);
    }
  }
  ldout(cct, 10) << "ino=" << s->ino << " objects=" << s->num_objects
                 << (s->taken ? "" : " ahead") << dendl;
}

// The next scan to start ahead of the callers. The groups take turns, and
// one that already holds its share of results is passed over.
BlockDiffScanRef BlockDiffScanner::next_registered()
{
  auto it = groups.upper_bound(last_group);
  for (size_t n = groups.size(); n > 0; --n) {
    if (it == groups.end()) {
      it = groups.begin();
    }
    Group &g = it->second;
    if (!g.registered.empty() && g.backlog < max_backlog) {
      BlockDiffScanRef s = g.registered.front();
      g.registered.pop_front();
      last_group = it->first;
      return s;
    }
    ++it;
  }
  return nullptr;
}

/*
 * Use the free slots. This has to run after anything that can make room or
 * work: a reply (also one for a scan that was cancelled or failed), a new
 * scan, a caller that starts or stops waiting, ranges that were read from a
 * paused scan, a limit that changed. Only replies drive the scanner, so an
 * event that is missed here leaves slots unused until the next reply, and
 * for good if nothing is in flight.
 */
void BlockDiffScanner::kick()
{
  if (stopping) {
    return;
  }
  for (;;) {
    // The scans somebody waits on come first. Who got a slot goes to the
    // back, so that the callers take turns and a small file is not stuck
    // behind a large one.
    while (inflight < max_inflight) {
      auto it = std::find_if(running.begin(), running.end(),
                             [this](const BlockDiffScanRef &s) {
                               return s->waiters > 0 && can_send(*s);
                             });
      if (it == running.end()) {
        break;
      }
      BlockDiffScanRef s = *it;
      running.splice(running.end(), running, it);
      send_one(s);
    }
    // then the ones running ahead, the oldest first
    while (inflight < max_inflight) {
      auto it = std::find_if(running.begin(), running.end(),
                             [this](const BlockDiffScanRef &s) {
                               return can_send(*s);
                             });
      if (it == running.end()) {
        break;
      }
      BlockDiffScanRef s = *it;
      send_one(s);
    }
    if (inflight >= max_inflight) {
      break;
    }
    // slots are left over: start the next scan that was registered
    BlockDiffScanRef s = next_registered();
    if (!s) {
      break;
    }
    start(s);
  }
}

static void trim_to_size(interval_set<uint64_t> &ext, uint64_t size)
{
  // A discarded object tail can extend past the newer snapshot's EOF.
  // Nothing there is readable.
  if (ext.empty()) {
    return;
  }
  if (size == 0) {
    ext.clear();
    return;
  }
  interval_set<uint64_t> in_eof;
  in_eof.insert(0, size);
  ext.intersection_of(in_eof);
}

void BlockDiffScanner::handle_listsnaps(C_ListSnaps *c, int r)
{
  BlockDiffScanRef s = c->scan;
  std::unique_lock l(lock);
  ops.erase(c->tid);
  ceph_assert(s->inflight > 0 && inflight > 0);
  --s->inflight;
  --inflight;

  if (!s->cancelled && s->err == 0) {
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "failed to list snaps of object " << c->objno << " of ino "
                 << s->ino << ": r=" << r << dendl;
      s->err = r;
      if (s->in_running) {
        running.erase(s->pos);
        s->in_running = false;
      }
      s->cond.notify_all();
    } else {
      interval_set<uint64_t> ext;
      if (r == 0) {
        bool gather = cct->_conf->subsys.should_gather(ceph_subsys_client, 20);
        std::ostringstream dbg;
        object_snap_diff(cct, c->snaps, c->objno, s->layout, s->snapid1,
                         s->snapid2, &ext, gather ? &dbg : nullptr);
        if (gather) {
          ldout(cct, 20) << "ino=" << s->ino << " object=" << c->objno << " "
                         << dbg.str() << " extents=" << ext << dendl;
        }
        trim_to_size(ext, s->size2);
      }
      bool news = false;
      if (c->objno == s->done_upto) {
        if (!ext.empty()) {
          s->ready.union_of(ext);
          news = true;
        }
        ++s->done_upto;
        // and the objects after it that were listed already
        for (auto p = s->pending.begin();
             p != s->pending.end() && p->first == s->done_upto;
             p = s->pending.erase(p)) {
          s->pending_ranges -= p->second.num_intervals();
          if (!p->second.empty()) {
            s->ready.union_of(p->second);
            news = true;
          }
          ++s->done_upto;
        }
      } else {
        s->pending_ranges += ext.num_intervals();
        s->pending.emplace(c->objno, std::move(ext));
      }
      if (s->done_upto == s->num_objects) {
        finish(*s);
        news = true;
        ldout(cct, 10) << "ino=" << s->ino << " listed, ranges="
                       << s->ready.num_intervals() << dendl;
      }
      recharge(*s);
      if (news && s->waiters > 0) {
        s->cond.notify_all();
      }
    }
  }

  if (stopping) {
    if (inflight == 0) {
      idle_cond.notify_all();
    }
    return;
  }
  // the slot of this reply is free, whatever became of the scan
  kick();
}

int BlockDiffScanner::next(const BlockDiffScanRef &s,
                           std::vector<std::pair<uint64_t, uint64_t>> *blocks)
{
  std::unique_lock l(lock);
  if (s->cancelled) {
    return -ENOTCONN;
  }
  if (!s->taken) {
    s->taken = true;
    if (!s->started) {
      // the caller is here before the turn of the scan came
      auto it = groups.find(s->group);
      ceph_assert(it != groups.end());
      it->second.registered.erase(s->pos);
      start(s);
    }
    // it is not running ahead any more, which can be room for another
    recharge(*s);
  }
  ++s->waiters;
  kick();
  s->cond.wait(l, [&s] {
    return !s->ready.empty() || s->finished || s->err != 0 || s->cancelled;
  });
  --s->waiters;
  if (s->cancelled) {
    return -ENOTCONN;
  }
  if (s->err != 0) {
    return s->err;
  }
  for (auto p = s->ready.begin(); p != s->ready.end(); ++p) {
    blocks->emplace_back(p.get_start(), p.get_len());
  }
  s->ready.clear();
  int r = s->finished ? 0 : 1;
  // the scan may have been paused, and it does not come first any more
  kick();
  return r;
}

// Take a scan out of everything. The listings it has in flight are left to
// the caller to cancel, without the lock.
void BlockDiffScanner::drop(const BlockDiffScanRef &s,
                            std::vector<ceph_tid_t> *tids)
{
  auto it = groups.find(s->group);
  ceph_assert(it != groups.end());
  if (!s->started) {
    it->second.registered.erase(s->pos);
  } else if (s->in_running) {
    running.erase(s->pos);
    s->in_running = false;
  }
  s->cancelled = true;
  s->ready.clear();
  s->pending.clear();
  s->pending_ranges = 0;
  recharge(*s);
  if (--it->second.scans == 0) {
    groups.erase(it);
  }
  scans.erase(s);
  for (auto &[tid, scan] : ops) {
    if (scan == s) {
      tids->push_back(tid);
    }
  }
  s->cond.notify_all();
}

void BlockDiffScanner::cancel(const BlockDiffScanRef &s)
{
  std::vector<ceph_tid_t> tids;
  {
    std::unique_lock l(lock);
    if (s->cancelled) {
      return;
    }
    ldout(cct, 10) << "ino=" << s->ino << " listed " << s->done_upto << "/"
                   << s->num_objects << dendl;
    drop(s, &tids);
    kick();
  }
  // their replies give the slots back
  for (auto tid : tids) {
    objecter->op_cancel(tid, -ECANCELED);
  }
}

void BlockDiffScanner::shutdown()
{
  std::vector<ceph_tid_t> tids;
  std::unique_lock l(lock);
  stopping = true;
  while (!scans.empty()) {
    BlockDiffScanRef s = *scans.begin();
    drop(s, &tids);
  }
  l.unlock();
  for (auto tid : tids) {
    objecter->op_cancel(tid, -ECANCELED);
  }
  l.lock();
  idle_cond.wait(l, [this] { return inflight == 0; });
  // a client can be mounted again
  stopping = false;
}
