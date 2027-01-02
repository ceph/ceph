// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_BLOCKDIFFSCANNER_H
#define CEPH_CLIENT_BLOCKDIFFSCANNER_H

#include <list>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/ceph_mutex.h"
#include "include/fs_types.h"
#include "include/interval_set.h"
#include "include/object.h"
#include "include/rados/rados_types.hpp"
#include "include/types.h"

class Finisher;
class Objecter;
namespace ceph::common {
  class CephContext;
  class PerfCounters;
}

/*
 * One file whose objects are listed (LIST_SNAPS) to find what changed in it
 * between two snapshots. It only holds values, no inode and no open file,
 * so it can wait for a long time before anybody asks for its ranges.
 */
struct BlockDiffScan {
  // these do not change
  std::string group;
  inodeno_t ino;
  snapid_t snapid1, snapid2;
  file_layout_t layout;
  uint64_t size2 = 0;        // size of the file in the newer snapshot
  uint64_t num_objects = 0;  // objects to list
  bool has_tail = false;     // the older snapshot has fewer objects, what
  uint64_t tail_off = 0;     // is past them changed

  uint64_t next_obj = 0;     // next object to list
  uint64_t done_upto = 0;    // every object below this was listed
  // objects that were listed before one below them was
  std::map<uint64_t, interval_set<uint64_t>> pending;
  uint64_t pending_ranges = 0;
  // changed ranges of the objects below done_upto, not handed out yet
  interval_set<uint64_t> ready;
  unsigned inflight = 0;
  int err = 0;

  bool started = false;    // objects are being listed
  bool finished = false;   // all listed, `ready` holds the last ranges
  bool cancelled = false;
  bool taken = false;      // a caller asked for ranges
  bool in_running = false;
  unsigned waiters = 0;
  uint64_t charge = 0;     // what this scan adds to the backlog of its group
  std::list<std::shared_ptr<BlockDiffScan>>::iterator pos;
  ceph::condition_variable cond;

  uint64_t unread() const {
    return ready.num_intervals() + pending_ranges;
  }
};
using BlockDiffScanRef = std::shared_ptr<BlockDiffScan>;

/*
 * Lists the objects of files from the client to find the ranges that
 * changed between two snapshots, in place of asking the MDS for them.
 *
 * A scan is added once the caller knows that the data of both snapshots is
 * on the OSDs. From then on it runs by itself: every reply to a listing
 * sends the next one, so listings stay in flight for as long as a scan has
 * objects left and there is room. Scans are started in the order they were
 * added, also before anybody asks for their ranges. Room is bounded by
 *
 *  - the listings in flight for one file and for all files together, and
 *  - per group (the callers pass the root of the tree they work on), the
 *    scans that were started ahead and the ranges they hold. Only memory is
 *    at stake here, a scan a caller waits on is never held back by it.
 *
 * A scan somebody waits on gets free slots before the ones running ahead.
 */
class BlockDiffScanner {
public:
  // ids of the counters in @logger
  struct PerfIdx {
    int scans;        // scans started
    int scans_ahead;  // of those, started before a caller asked
    int listsnaps;    // objects listed
  };

  BlockDiffScanner(ceph::common::CephContext *cct, Objecter *objecter,
                   Finisher *finisher, ceph::common::PerfCounters *logger,
                   const PerfIdx &idx);
  ~BlockDiffScanner();

  void set_limits(uint64_t per_file, uint64_t max_inflight,
                  uint64_t max_backlog);

  // Register a file. The sizes and layouts are those of the file in the two
  // snapshots, @snapid1 being the older one.
  BlockDiffScanRef add(std::string_view group, inodeno_t ino,
                       snapid_t snapid1, snapid_t snapid2,
                       const file_layout_t &layout1,
                       const file_layout_t &layout2,
                       uint64_t size1, uint64_t size2);

  // Wait for changed ranges of @scan and hand them out in file order.
  // Returns 1 if more can follow, 0 if these were the last ones.
  int next(const BlockDiffScanRef &scan,
           std::vector<std::pair<uint64_t, uint64_t>> *blocks);

  // Stop @scan and forget what it found.
  void cancel(const BlockDiffScanRef &scan);

  // Stop every scan and wait for the listings in flight. Scans can be added
  // again afterwards.
  void shutdown();

private:
  struct Group {
    std::list<BlockDiffScanRef> registered;  // not started, oldest first
    uint64_t backlog = 0;
    uint64_t scans = 0;
  };
  struct C_ListSnaps;

  // a scan stops listing while it holds this many ranges nobody read
  static constexpr uint64_t PAUSE_RANGES = 65536;

  bool can_send(const BlockDiffScan &s) const;
  void send_one(const BlockDiffScanRef &s);
  void start(const BlockDiffScanRef &s);
  void finish(BlockDiffScan &s);
  void recharge(BlockDiffScan &s);
  void drop(const BlockDiffScanRef &s, std::vector<ceph_tid_t> *tids);
  BlockDiffScanRef next_registered();
  void kick();
  void handle_listsnaps(C_ListSnaps *c, int r);

  ceph::common::CephContext *cct;
  Objecter *objecter;
  Finisher *finisher;
  ceph::common::PerfCounters *logger;
  PerfIdx idx;

  ceph::mutex lock = ceph::make_mutex("BlockDiffScanner::lock");
  ceph::condition_variable idle_cond;
  uint64_t per_file = 64;
  uint64_t max_inflight = 128;
  uint64_t max_backlog = 1048576;
  uint64_t inflight = 0;
  bool stopping = false;
  std::map<std::string, Group, std::less<>> groups;
  std::string last_group;                     // started a scan last
  std::list<BlockDiffScanRef> running;        // started, objects left to list
  std::unordered_set<BlockDiffScanRef> scans; // every scan not cancelled
  std::unordered_map<ceph_tid_t, BlockDiffScanRef> ops;
};

#endif
