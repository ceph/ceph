// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OBJECTCACHER_H
#define CEPH_OBJECTCACHER_H

#include <sched.h>

#include "include/types.h"
#include "include/lru.h"
#include "include/Context.h"
#include "include/object.h"
#include "include/xlist.h"
#include "include/common_fwd.h"

#include "common/Cond.h"
#include "common/Finisher.h"
#include "common/snap_types.h" // for class SnapContext
#include "common/Thread.h"
#include "common/zipkin_trace.h"

#include "Striper.h"

#include <atomic>
#include <thread>
#include <unordered_map>

#include "include/current_cpu.h"

class WritebackHandler;

enum {
  l_objectcacher_first = 25000,

  l_objectcacher_cache_ops_hit, // ops we satisfy completely from cache
  l_objectcacher_cache_ops_miss, // ops we don't satisfy completely from cache

  l_objectcacher_cache_bytes_hit, // bytes read directly from cache

  l_objectcacher_cache_bytes_miss, // bytes we couldn't read directly

				   // from cache

  l_objectcacher_data_read, // total bytes read out
  l_objectcacher_data_written, // bytes written to cache
  l_objectcacher_data_flushed, // bytes flushed to WritebackHandler
  l_objectcacher_overwritten_in_flush, // bytes overwritten while
				       // flushing is in progress

  l_objectcacher_write_ops_blocked, // total write ops we delayed due
				    // to dirty limits
  l_objectcacher_write_bytes_blocked, // total number of write bytes
				      // we delayed due to dirty
				      // limits
  l_objectcacher_write_time_blocked, // total time in seconds spent
				     // blocking a write due to dirty
				     // limits

  l_objectcacher_last,
};

class ObjectCacher {
  PerfCounters *perfcounter;
 public:
  CephContext *cct;
  class Object;
  struct ObjectSet;
  class C_ReadFinish;

  //pair is <offset, len>
  using ObjHole = std::pair<uint64_t, uint64_t>;

  typedef void (*flush_set_callback_t) (void *p, ObjectSet *oset);

  // read scatter/gather
  struct OSDRead {
    std::vector<ObjectExtent> extents;
    snapid_t snap;
    ceph::buffer::list *bl;
    int fadvise_flags;
    OSDRead(snapid_t s, ceph::buffer::list *b, int f)
      : snap(s), bl(b), fadvise_flags(f) {}
  };

  OSDRead *prepare_read(snapid_t snap, ceph::buffer::list *b, int f) const {
    return new OSDRead(snap, b, f);
  }

  // write scatter/gather
  struct OSDWrite {
    std::vector<ObjectExtent> extents;
    SnapContext snapc;
    ceph::buffer::list bl;
    ceph::real_time mtime;
    int fadvise_flags;
    ceph_tid_t journal_tid;
    OSDWrite(const SnapContext& sc, const ceph::buffer::list& b, ceph::real_time mt,
	     int f, ceph_tid_t _journal_tid)
      : snapc(sc), bl(b), mtime(mt), fadvise_flags(f),
	journal_tid(_journal_tid) {}
  };

  OSDWrite *prepare_write(const SnapContext& sc,
			  const ceph::buffer::list &b,
			  ceph::real_time mt,
			  int f,
			  ceph_tid_t journal_tid) const {
    return new OSDWrite(sc, b, mt, f, journal_tid);
  }



  // ******* BufferHead *********
  class BufferHead : public LRUObject {
  public:
    // states
    static const int STATE_MISSING = 0;
    static const int STATE_CLEAN = 1;
    static const int STATE_ZERO = 2;   // NOTE: these are *clean* zeros
    static const int STATE_DIRTY = 3;
    static const int STATE_RX = 4;
    static const int STATE_TX = 5;
    static const int STATE_ERROR = 6; // a read error occurred

  private:
    // my fields
    int state;
    int ref;
    struct {
      loff_t start, length;   // bh extent in object
    } ex;
    bool dontneed; //indicate bh don't need by anyone
    bool nocache; //indicate bh don't need by this caller

  public:
    Object *ob;
    ceph::buffer::list  bl;
    ceph_tid_t last_write_tid;  // version of bh (if non-zero)
    ceph_tid_t last_read_tid;   // tid of last read op (if any)
    ceph::real_time last_write;
    SnapContext snapc;
    // read by read_hit() since trim() last looked: a second chance
    std::atomic<bool> referenced{false};
    ceph_tid_t journal_tid;
    int error; // holds return value for failed reads

    std::map<loff_t, std::list<Context*> > waitfor_read;

    // cons
    explicit BufferHead(Object *o) :
      state(STATE_MISSING),
      ref(0),
      dontneed(false),
      nocache(false),
      ob(o),
      last_write_tid(0),
      last_read_tid(0),
      journal_tid(0),
      error(0) {
      ex.start = ex.length = 0;
    }

    // extent
    loff_t start() const { return ex.start; }
    void set_start(loff_t s) { ex.start = s; }
    loff_t length() const { return ex.length; }
    void set_length(loff_t l) { ex.length = l; }
    loff_t end() const { return ex.start + ex.length; }
    loff_t last() const { return end() - 1; }

    // states
    void set_state(int s) {
      if (s == STATE_RX || s == STATE_TX) get();
      if (state == STATE_RX || state == STATE_TX) put();
      state = s;
    }
    int get_state() const { return state; }

    inline int get_error() const {
      return error;
    }
    inline void set_error(int _error) {
      error = _error;
    }

    inline ceph_tid_t get_journal_tid() const {
      return journal_tid;
    }
    inline void set_journal_tid(ceph_tid_t _journal_tid) {
      journal_tid = _journal_tid;
    }

    bool is_missing() const { return state == STATE_MISSING; }
    bool is_dirty() const { return state == STATE_DIRTY; }
    bool is_clean() const { return state == STATE_CLEAN; }
    bool is_zero() const { return state == STATE_ZERO; }
    bool is_tx() const { return state == STATE_TX; }
    bool is_rx() const { return state == STATE_RX; }
    bool is_error() const { return state == STATE_ERROR; }

    // reference counting
    int get() {
      ceph_assert(ref >= 0);
      if (ref == 0) lru_pin();
      return ++ref;
    }
    int put() {
      ceph_assert(ref > 0);
      if (ref == 1) lru_unpin();
      --ref;
      return ref;
    }

    void set_dontneed(bool v) {
      dontneed = v;
    }
    bool get_dontneed() const {
      return dontneed;
    }

    void set_nocache(bool v) {
      nocache = v;
    }
    bool get_nocache() const {
      return nocache;
    }

    inline bool can_merge_journal(BufferHead *bh) const {
      return (get_journal_tid() == bh->get_journal_tid());
    }

    struct ptr_lt {
      bool operator()(const BufferHead* l, const BufferHead* r) const {
	const Object *lob = l->ob;
	const Object *rob = r->ob;
	const ObjectSet *loset = lob->oset;
	const ObjectSet *roset = rob->oset;
	if (loset != roset)
	  return loset < roset;
	if (lob != rob)
	  return lob < rob;
	if (l->start() != r->start())
	  return l->start() < r->start();
	return l < r;
      }
    };
  };

  // ******* Object *********
  class Object : public LRUObject {
  private:
    // ObjectCacher::Object fields
    int ref;
    ObjectCacher *oc;
    sobject_t oid;
    friend struct ObjectSet;

  public:
    uint64_t object_no;
    ObjectSet *oset;
    xlist<Object*>::item set_item;
    object_locator_t oloc;
    uint64_t truncate_size, truncate_seq;

    bool complete;
    bool exists;
    // read by read_hit() since trim() last looked: a second chance
    std::atomic<bool> referenced{false};

    std::map<loff_t, BufferHead*>     data;

    ceph_tid_t last_write_tid;  // version of bh (if non-zero)
    ceph_tid_t last_commit_tid; // last update committed.

    int dirty_or_tx;

    std::map< ceph_tid_t, std::list<Context*> > waitfor_commit;
    xlist<C_ReadFinish*> reads;

    Object(const Object&) = delete;
    Object& operator=(const Object&) = delete;

    Object(ObjectCacher *_oc, sobject_t o, uint64_t ono, ObjectSet *os,
	   object_locator_t& l, uint64_t ts, uint64_t tq) :
      ref(0),
      oc(_oc),
      oid(o), object_no(ono), oset(os), set_item(this), oloc(l),
      truncate_size(ts), truncate_seq(tq),
      complete(false), exists(true),
      last_write_tid(0), last_commit_tid(0),
      dirty_or_tx(0) {
      // add to set
      os->objects.push_back(&set_item);
    }
    ~Object() {
      reads.clear();
      ceph_assert(ref == 0);
      ceph_assert(data.empty());
      ceph_assert(dirty_or_tx == 0);
      set_item.remove_myself();
    }

    sobject_t get_soid() const { return oid; }
    object_t get_oid() { return oid.oid; }
    snapid_t get_snap() { return oid.snap; }
    ObjectSet *get_object_set() const { return oset; }
    std::string get_namespace() { return oloc.nspace; }
    uint64_t get_object_number() const { return object_no; }

    const object_locator_t& get_oloc() const { return oloc; }
    void set_object_locator(object_locator_t& l) { oloc = l; }

    bool can_close() const {
      if (lru_is_expireable()) {
	ceph_assert(data.empty());
	ceph_assert(waitfor_commit.empty());
	return true;
      }
      return false;
    }

    /**
     * Check buffers and waiters for consistency
     * - no overlapping buffers
     * - index in map matches BH
     * - waiters fall within BH
     */
    void audit_buffers();

    /**
     * find first buffer that includes or follows an offset
     *
     * @param offset object byte offset
     * @return iterator pointing to buffer, or data.end()
     */
    std::map<loff_t,BufferHead*>::const_iterator data_lower_bound(loff_t offset) const {
      auto p = data.lower_bound(offset);
      if (p != data.begin() &&
	  (p == data.end() || p->first > offset)) {
	--p;     // might overlap!
	if (p->first + p->second->length() <= offset)
	  ++p;   // doesn't overlap.
      }
      return p;
    }

    // bh
    // add to my map
    void add_bh(BufferHead *bh) {
      if (data.empty())
	get();
      ceph_assert(data.count(bh->start()) == 0);
      data[bh->start()] = bh;
    }
    void remove_bh(BufferHead *bh) {
      ceph_assert(data.count(bh->start()));
      data.erase(bh->start());
      if (data.empty())
	put();
    }

    bool is_empty() const { return data.empty(); }

    // mid-level
    BufferHead *split(BufferHead *bh, loff_t off);
    void merge_left(BufferHead *left, BufferHead *right);
    bool can_merge_bh(BufferHead *left, BufferHead *right);
    void try_merge_bh(BufferHead *bh);
    void maybe_rebuild_buffer(BufferHead *bh);

    bool is_cached(loff_t off, loff_t len) const;
    bool include_all_cached_data(loff_t off, loff_t len);
    int map_read(ObjectExtent &ex,
                 std::map<loff_t, BufferHead*>& hits,
                 std::map<loff_t, BufferHead*>& missing,
                 std::map<loff_t, BufferHead*>& rx,
		 std::map<loff_t, BufferHead*>& errors);
    BufferHead *map_write(ObjectExtent &ex, ceph_tid_t tid);

    void replace_journal_tid(BufferHead *bh, ceph_tid_t tid);
    void truncate(loff_t s);
    void discard(loff_t off, loff_t len, C_GatherBuilder* commit_gather);

    // reference counting
    int get() {
      ceph_assert(ref >= 0);
      if (ref == 0) lru_pin();
      return ++ref;
    }
    int put() {
      ceph_assert(ref > 0);
      if (ref == 1) lru_unpin();
      --ref;
      return ref;
    }
  };


  struct ObjectSet {
    void *parent;

    inodeno_t ino;
    uint64_t truncate_seq, truncate_size;

    int64_t poolid;
    xlist<Object*> objects;

    int dirty_or_tx;
    bool return_enoent;

    ObjectSet(void *p, int64_t _poolid, inodeno_t i)
      : parent(p), ino(i), truncate_seq(0),
	truncate_size(0), poolid(_poolid), dirty_or_tx(0),
	return_enoent(false) {}

  };


  // ******* ObjectCacher *********
  // ObjectCacher fields
 private:
  WritebackHandler& writeback_handler;
  bool scattered_write;

  std::string name;
  ceph::mutex& lock;

  uint64_t max_dirty, target_dirty, max_size, max_objects;
  // the ObjectCachers that share this one's limits, see set_budget_group()
  const std::vector<ObjectCacher*> *group = nullptr;
  // the writers wait for room on group_cond under sleep_lock, a leaf lock
  // taken under a member's lock, so that room any member of a group frees
  // can wake them (see _maybe_wait_for_writeback()); a waker holds one at
  // a time
  ceph::mutex sleep_lock = ceph::make_mutex("ObjectCacher::sleep_lock");
  ceph::condition_variable group_cond;
  // what a member of a group uses, for the others to add up: changed
  // under its lock only, read without it
  struct alignas(64) Published {
    std::atomic<uint64_t> clean{0}, clean_bh{0}, dirty{0}, dirty_tx{0},
                          dirty_tx_bh{0}, waiting{0}, waiters{0};
    std::atomic<uint64_t> rx{0};            // stat_rx
    std::atomic<uint64_t> wb_inflight{0};   // stat_wb_inflight
    // clean bytes this member ever trimmed for want of room, see trim()
    std::atomic<uint64_t> trimmed{0};
  };
  Published pub;
  struct Totals {
    uint64_t clean = 0, clean_bh = 0, dirty = 0, dirty_tx = 0,
             dirty_tx_bh = 0, waiting = 0, waiters = 0, rx = 0;
  };
  void publish();
  Totals group_totals() const;
  // a member's share of a limit of the group
  uint64_t share(uint64_t v) const {
    return group ? v / group->size() : v;
  }

  bool read_gate = false;
  alignas(64) std::atomic<bool> gate_closed{false};
  // the readers inside the read gate, counted per CPU so that readers on
  // different CPUs do not pass one cache line around; whoever shuts the
  // gate waits for all of them
  struct alignas(64) GateSlot {
    std::atomic<uint32_t> n{0};
  };
  ceph::PerCpuSlots<GateSlot> gate_readers{32};
  bool gate_has_readers() const {
    for (auto& g : gate_readers) {
      if (g.n.load(std::memory_order_seq_cst) != 0)
        return true;
    }
    return false;
  }
  // read_hit()'s perf counters, per CPU so that readers do not share a
  // cache line; the flusher adds them to perfcounter every second
  struct alignas(64) HitSlot {
    std::atomic<uint64_t> bytes_read{0}, bytes_hit{0}, ops_hit{0};
  };
  ceph::PerCpuSlots<HitSlot> hit_slots{64};
  void fold_hit_slots();
  ceph::timespan max_dirty_age;
  bool cfg_block_writes_upfront;

  ZTracer::Endpoint trace_endpoint;

  flush_set_callback_t flush_set_callback;
  void *flush_set_callback_arg;

  // indexed by pool_id
  std::vector<std::unordered_map<sobject_t, Object*>> objects;

  std::list<Context*> waitfor_read;

  ceph_tid_t last_read_tid;

  std::set<BufferHead*, BufferHead::ptr_lt> dirty_or_tx_bh;
  LRU   bh_lru_dirty, bh_lru_rest;
  LRU   ob_lru;

  ceph::condition_variable flusher_cond;
  // set by another member of the group whose writeback ended, so this
  // flusher looks again before it sleeps: that member holds its own lock
  // and may not wait for ours (see kick_flusher())
  std::atomic<bool> flusher_kicked{false};
  // the flusher knows that we are beyond target_dirty (_wait_for_write()
  // woke it for that, or it saw it when it last looked)
  bool flusher_over = false;
  void kick_flusher();
  bool flusher_stop;
  void flusher_entry();
  class FlusherThread : public Thread {
    ObjectCacher *oc;
  public:
    explicit FlusherThread(ObjectCacher *o) : oc(o) {}
    void *entry() override {
      oc->flusher_entry();
      return 0;
    }
  } flusher_thread;

  Finisher finisher;

  // objects
  Object *get_object_maybe(sobject_t oid, object_locator_t &l) {
    // have it?
    if (((uint32_t)l.pool < objects.size()) &&
	(objects[l.pool].count(oid)))
      return objects[l.pool][oid];
    return NULL;
  }

  Object *get_object(sobject_t oid, uint64_t object_no, ObjectSet *oset,
		     object_locator_t &l, uint64_t truncate_size,
		     uint64_t truncate_seq);
  void close_object(Object *ob);

  // bh stats
  loff_t stat_clean;
  loff_t stat_zero;
  loff_t stat_dirty;
  loff_t stat_rx;
  loff_t stat_tx;
  loff_t stat_missing;
  loff_t stat_error;
  loff_t stat_dirty_waiting;   // bytes that writers are waiting on to write
  // bytes of the writes sent to the OSDs and not committed yet: unlike
  // stat_tx, which counts BufferHeads in tx, it keeps counting a write
  // whose BufferHeads a later write made dirty again (see writeback_full())
  uint64_t stat_wb_inflight = 0;
  // the most of those the flusher keeps (its share of it), 0 for no limit
  std::atomic<uint64_t> max_writeback{0};
  std::atomic<int64_t> flush_min_age_ns{0};  // see set_flush_min_age()
  std::atomic<int> flush_batch{0};           // see set_flush_batch()
  bool flush_whole_objects = false;          // see set_flush_whole_objects()
  // Over its share of the limit, a member of a group may still send what
  // the others leave unused, as the dirty limits let it: one busy file
  // lives in one member, and its writeback would otherwise get only that
  // share of the in-flight budget however idle the rest is.
  bool writeback_full() const {
    uint64_t m = max_writeback.load(std::memory_order_relaxed);
    if (!m || stat_wb_inflight < share(m))
      return false;
    return writeback_inflight() >= m;
  }
  // the writes in flight of this cache, or of its group
  uint64_t writeback_inflight() const {
    uint64_t t = stat_wb_inflight;
    if (group)
      for (auto o : *group)
        if (o != this)
          t += o->pub.wb_inflight.load(std::memory_order_relaxed);
    return t;
  }
  void publish_wb_inflight() {
    if (group)
      pub.wb_inflight.store(stat_wb_inflight, std::memory_order_relaxed);
  }

  size_t stat_nr_dirty_waiters;
  // the waiters asleep: those not asleep were woken for room and have not
  // taken the lock again yet (changed under the lock the waiters sleep
  // with, sleep_lock)
  std::atomic<size_t> stat_nr_dirty_sleeping{0};
  // no more writers waiting for writeback are woken at once than this
  // (set_max_woken_writers())
  std::atomic<uint64_t> max_woken_writers{32};
  // how long gate_shut() spins for the readers to leave before yielding
  std::atomic<int> gate_spin_tries{100};

  void verify_stats() const;

  void bh_stat_add(BufferHead *bh);
  void bh_stat_sub(BufferHead *bh);

  void touch_bh(BufferHead *bh) {
    if (bh->is_dirty())
      bh_lru_dirty.lru_touch(bh);
    else
      bh_lru_rest.lru_touch(bh);

    bh->set_dontneed(false);
    bh->set_nocache(false);
    touch_ob(bh->ob);
  }
  void touch_ob(Object *ob) {
    ob_lru.lru_touch(ob);
  }
  void bottouch_ob(Object *ob) {
    ob_lru.lru_bottouch(ob);
  }

  // bh states
  void bh_set_state(BufferHead *bh, int s);
  void copy_bh_state(BufferHead *bh1, BufferHead *bh2) {
    bh_set_state(bh2, bh1->get_state());
  }

  void mark_missing(BufferHead *bh) {
    bh_set_state(bh,BufferHead::STATE_MISSING);
  }
  void mark_clean(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_CLEAN);
  }
  void mark_zero(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_ZERO);
  }
  void mark_rx(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_RX);
  }
  void mark_tx(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_TX); }
  void mark_error(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_ERROR);
  }
  void mark_dirty(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_DIRTY);
    bh_lru_dirty.lru_touch(bh);
    //bh->set_dirty_stamp(ceph_clock_now());
  }

  void bh_add(Object *ob, BufferHead *bh);
  void bh_remove(Object *ob, BufferHead *bh);

  // io
  void bh_read(BufferHead *bh, int op_flags,
               const ZTracer::Trace &parent_trace);
  void bh_write(BufferHead *bh, const ZTracer::Trace &parent_trace);
  void bh_write_scattered(std::list<BufferHead*>& blist);
  // write @bh and the dirty BufferHeads of its object around it, up to
  // *amount bytes and *max_count of them when not null (both lowered by
  // what it sends); *sent_amount and *sent_count get what it sent
  void bh_write_adjacencies(BufferHead *bh, ceph::real_time cutoff,
			    int64_t *amount, int *max_count,
			    int64_t *sent_amount = nullptr,
			    int *sent_count = nullptr);

  void trim(bool from_flusher = false);
  uint64_t clean_to_give();
  uint64_t last_group_trimmed = 0, last_own_trimmed = 0;  // clean_to_give()
  bool flush(ZTracer::Trace *trace, loff_t amount=0, int max_bhs=0,
             ceph::timespan min_age=ceph::timespan::zero(), int batch=0);

  /**
   * flush a range of buffers
   *
   * Flush any buffers that intersect the specified extent.  If len==0,
   * flush *all* buffers for the object.
   *
   * @param o object
   * @param off start offset
   * @param len extent length, or 0 for entire object
   * @return true if object was already clean/flushed.
   */
  bool flush(Object *o, loff_t off, loff_t len,
             ZTracer::Trace *trace);
  loff_t release(Object *o);
  void purge(Object *o);

  int64_t reads_outstanding;
  ceph::condition_variable read_cond;

  int _readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
	     bool external_call, ZTracer::Trace *trace,
             std::vector<ObjHole> *holes);
  void retry_waiting_reads();

 public:
  bool CFG_block_writes_upfront(void) { return cfg_block_writes_upfront; }
  void bh_read_finish(int64_t poolid, sobject_t oid, ceph_tid_t tid,
		      loff_t offset, uint64_t length,
		      ceph::buffer::list &bl, int r,
		      bool trust_enoent);
  void bh_write_commit(int64_t poolid, sobject_t oid,
		       std::vector<std::pair<loff_t, uint64_t> >& ranges,
		       ceph_tid_t t, int r);

  class C_WriteCommit;
  class C_WaitForWrite;

  void perf_start();
  void perf_stop();

  loff_t get_stat_tx() const { return stat_tx; }
  loff_t get_stat_rx() const { return stat_rx; }
  loff_t get_stat_dirty() const { return stat_dirty; }
  loff_t get_stat_clean() const { return stat_clean; }
  loff_t get_stat_zero() const { return stat_zero; }
  loff_t get_stat_dirty_waiting() const { return stat_dirty_waiting; }
  size_t get_stat_nr_dirty_waiters() const { return stat_nr_dirty_waiters; }



  ObjectCacher(CephContext *cct_, std::string name, WritebackHandler& wb, ceph::mutex& l,
	       flush_set_callback_t flush_callback,
	       void *flush_callback_arg,
	       uint64_t max_bytes, uint64_t max_objects,
	       uint64_t max_dirty, uint64_t target_dirty, double max_age,
	       bool block_writes_upfront);
  ~ObjectCacher();

  void start() {
    flusher_thread.create("flusher");
  }
  void stop() {
    ceph_assert(flusher_thread.is_started());
    lock.lock();  // hmm.. watch out for deadlock!
    flusher_stop = true;
    flusher_cond.notify_all();
    lock.unlock();
    flusher_thread.join();
  }


  class C_RetryRead;


  // non-blocking.  async.

  /**
   * @note total read size must be <= INT_MAX, since
   * the return value is total bytes read
   */
  int readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
	    ZTracer::Trace *parent_trace = nullptr,
            std::vector<ObjHole> *holes = nullptr);
  /**
   * With block_writes_upfront and a non-null @defer_wait, writex() does
   * not sleep for writeback itself: it sets *defer_wait when a blocking
   * writer would, and the caller then calls wait_for_writeback_space()
   * after dropping locks of its own that writeback completions take.
   * @onfreespace must be null then.
   */
  int writex(OSDWrite *wr, ObjectSet *oset, Context *onfreespace,
	     ZTracer::Trace *parent_trace,
	     bool block_writes_upfront, bool *defer_wait = nullptr);
  int writex(OSDWrite *wr, ObjectSet *oset, Context *onfreespace,
	     ZTracer::Trace *parent_trace = nullptr) {
    return writex(wr, oset, onfreespace, parent_trace, cfg_block_writes_upfront);
  }
  bool is_cached(ObjectSet *oset, std::vector<ObjectExtent>& extents,
		 snapid_t snapid);
  /**
   * Whether readx() of @extents would complete right away: every byte is in
   * a clean, dirty, writeback or zero BufferHead (is_cached() also counts
   * buffers still being read or in error, which readx() waits for).
   */
  bool is_readable(ObjectSet *oset, std::vector<ObjectExtent>& extents,
                   snapid_t snapid);
  /**
   * The read gate, off unless enable_read_gate() is called: it lets
   * read_hit() serve a cache hit without the cache's lock, so readers of
   * cached data do not queue on it.  Whoever changes the cache holds the
   * lock and shuts the gate (gate_shut(), which waits for the readers
   * inside to leave), and opens it (gate_open()) before dropping the lock
   * or sleeping on it.  The cache does both around its own lock
   * acquisitions and waits; a user of the gate does it around its own.
   * Readers never wait: read_hit() gives up when the gate is shut, and
   * the caller takes the lock instead.  So writers are not starved, and
   * the gate adds no wait to the lock order.
   */
  void enable_read_gate() {
    read_gate = true;
  }
  // how many per-CPU slots its counts use (see ceph::percpu_slots()):
  // before start()
  void set_percpu_slots(unsigned want) {
    gate_readers.resize(want);
    hit_slots.resize(want);
  }
  // tuning, may be changed at any time
  /**
   * Have the flusher send no more writeback while @bytes (this member's
   * share of them, for a budget group) of the writes it sent are not
   * committed; 0 for no limit, the default.  Without it, data rewritten
   * while its writeback is in flight is sent again and again, as fast as
   * the writers dirty it: a write that makes a BufferHead in tx dirty
   * again takes it out of stat_tx, so the dirty limits no longer see the
   * write in flight, and the OSDs fall behind by as many writes as the
   * flusher can send.  With it, rewrites while the OSDs catch up land in
   * the cache.  fsync() and the other flushes the cache's users ask for
   * are not held back.
   */
  void set_max_writeback(uint64_t bytes) {
    max_writeback.store(bytes, std::memory_order_relaxed);
  }
  /**
   * Leave dirty data younger than @age to be rewritten in the cache when
   * the flusher only brings the cache down to its dirty target; 0, the
   * default, flushes the oldest data whatever its age.  Data rewritten
   * faster than the OSDs take it is otherwise sent again on every pass,
   * and the writeback in flight keeps the writers at the dirty limit.
   * Once a writer waits for room, the flusher sends any age.
   */
  void set_flush_min_age(ceph::signedspan age) {
    flush_min_age_ns.store(std::max<int64_t>(age.count(), 0),
                           std::memory_order_relaxed);
  }
  /**
   * Have the flusher, when it brings the cache down to its dirty target,
   * start at most @n writebacks before it lets go of the lock once, as it
   * does for aged data; 0, the default, sends all it has to at once.
   * Writers of the same cache wait for the lock meanwhile, and a pass that
   * sends hundreds of small BufferHeads held them for milliseconds.
   */
  void set_flush_batch(int n) {
    flush_batch.store(std::max(n, 0), std::memory_order_relaxed);
  }
  /**
   * When the flusher brings the cache down to its dirty target, send all
   * the dirty data of each object it picks in one write (scattered
   * writeback), not just as much as it is over the target.  A flusher
   * that runs as soon as the cache is a little over its target was
   * otherwise left a few KiB to send at a time, and sent a few small
   * BufferHeads per write: 2.4 times as many writes as a flusher that
   * runs late, and writes that waited for room.  Off by default.  Call
   * before start().
   */
  void set_flush_whole_objects(bool on) {
    flush_whole_objects = on;
  }
  void set_max_woken_writers(uint64_t n) {
    max_woken_writers.store(std::max<uint64_t>(n, 1), std::memory_order_relaxed);
  }
  void set_gate_spin_tries(int n) {
    gate_spin_tries.store(std::max(n, 0), std::memory_order_relaxed);
  }
  /**
   * Share the limits (max_size, max_dirty, target_dirty) with the other
   * members of @g, which all have the same limits and are all in @g: for
   * a user that shards its cache by object set, each shard with its own
   * lock.  A member within its share of a limit (the limit divided by the
   * number of members) is never held back for the others; one beyond it
   * is held to the limit for what all members use, and room another
   * member frees wakes its writers.  max_objects is divided between them.
   * Call before start().
   */
  void set_budget_group(const std::vector<ObjectCacher*> *g) {
    group = g;
  }
  void gate_shut() {
    if (!read_gate)
      return;
    gate_closed.store(true, std::memory_order_seq_cst);
    for (int spins = 0; gate_has_readers(); ++spins) {
      if (spins > gate_spin_tries.load(std::memory_order_relaxed))
        std::this_thread::yield();
    }
  }
  void gate_open() {
    if (read_gate)
      gate_closed.store(false, std::memory_order_release);
  }
  /**
   * Serve a read through the read gate, without the lock: a single extent
   * that one clean, dirty or under-writeback BufferHead covers.  Returns
   * the bytes read and consumes @rd; or leaves @rd alone and returns
   * -EBUSY when the gate is shut (wait for the lock's holder, without
   * shutting the gate again, and retry) or -EAGAIN when it is not such a
   * hit (readx() it under the lock).  It does not move the BufferHead in the LRU; it marks it
   * referenced, and trim() gives it a second chance.
   */
  int read_hit(OSDRead *rd, ObjectSet *oset);
  /**
   * Run @f, which only looks at the cache, through the read gate without
   * the lock.  Returns false, without running it, when the gate is off or
   * shut: then run it under the lock.
   */
  template <typename F>
  bool gate_peek(F&& f) {
    int slot;
    if (!read_gate || (slot = gate_enter()) < 0)
      return false;
    f();
    gate_exit(slot);
    return true;
  }
  /**
   * Wait, like a writex() with block_writes_upfront, until there is room
   * for @len more dirty bytes: the wait a writex() with @defer_wait left to
   * its caller.
   */
  void wait_for_writeback_space(uint64_t len);

private:
  // write blocking
  int _wait_for_write(OSDWrite *wr, uint64_t len, ObjectSet *oset,
                      ZTracer::Trace *trace, Context *onfreespace,
                      bool block_writes_upfront, bool *defer_wait);
  // @own_len, @own_waiters: what of the waiting is the caller's own
  bool _writeback_wait_needed(uint64_t own_len = 0, uint64_t own_waiters = 0);
  void _wake_writeback_waiters();
  void _wake_local_waiters();
  void _wake_group_waiters();
  void _notify_writeback_waiters(uint64_t n);
  size_t next_wake = 0;   // the member _wake_group_waiters() starts at
  uint64_t last_dirty_tx = 0;   // dirty + tx when _wake_group_waiters() last looked
  // enter the read gate: the slot to leave it by (gate_exit()), which is
  // the one entered by even if the thread moves to another CPU, or -1
  // when the gate is shut
  int gate_enter() {
    int slot = int(ceph::cpu_index() & gate_readers.mask());
    gate_readers[slot].n.fetch_add(1, std::memory_order_seq_cst);
    if (gate_closed.load(std::memory_order_seq_cst)) {
      gate_readers[slot].n.fetch_sub(1, std::memory_order_release);
      return -1;
    }
    return slot;
  }
  void gate_exit(int slot) {
    gate_readers[slot].n.fetch_sub(1, std::memory_order_release);
  }
  // shut the gate for a scope that holds the lock (see gate_shut())
  struct GateShut {
    ObjectCacher *oc;
    explicit GateShut(ObjectCacher *o) : oc(o) { oc->gate_shut(); }
    ~GateShut() { oc->gate_open(); }
  };
  void _maybe_wait_for_writeback(uint64_t len, ZTracer::Trace *trace);
  bool _flush_set_finish(C_GatherBuilder *gather, Context *onfinish);

  void _discard(ObjectSet *oset, const std::vector<ObjectExtent>& exls,
                C_GatherBuilder* gather);
  void _discard_finish(ObjectSet *oset, bool was_dirty, Context* on_finish);

public:
  bool set_is_empty(ObjectSet *oset);
  bool set_is_cached(ObjectSet *oset);
  bool set_is_dirty_or_committing(ObjectSet *oset);

  bool flush_set(ObjectSet *oset, Context *onfinish=0);
  bool flush_set(ObjectSet *oset, std::vector<ObjectExtent>& ex,
                 ZTracer::Trace *trace, Context *onfinish = 0);
  bool flush_all(Context *onfinish = 0);

  void purge_set(ObjectSet *oset);

  // returns # of bytes not released (ie non-clean)
  loff_t release_set(ObjectSet *oset);
  uint64_t release_all();

  void discard_set(ObjectSet *oset, const std::vector<ObjectExtent>& ex);
  void discard_writeback(ObjectSet *oset, const std::vector<ObjectExtent>& ex,
                         Context* on_finish);

  /**
   * Retry any in-flight reads that get -ENOENT instead of marking
   * them zero, and get rid of any cached -ENOENTs.
   * After this is called and the cache's lock is unlocked,
   * any new requests will treat -ENOENT normally.
   */
  void clear_nonexistence(ObjectSet *oset);


  // cache sizes
  void set_max_dirty(uint64_t v) {
    max_dirty = v;
  }
  uint64_t get_max_dirty() const {
    return max_dirty;
  }
  void set_target_dirty(int64_t v) {
    target_dirty = v;
  }
  void set_max_size(int64_t v) {
    max_size = v;
  }
  void set_max_dirty_age(double a) {
    max_dirty_age = ceph::make_timespan(a);
  }
  void set_max_objects(int64_t v) {
    max_objects = v;
  }


  // file functions

  /*** async+caching (non-blocking) file interface ***/
  int file_is_cached(ObjectSet *oset, file_layout_t *layout,
		     snapid_t snapid, loff_t offset, uint64_t len) {
    std::vector<ObjectExtent> extents;
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, extents);
    return is_cached(oset, extents, snapid);
  }

  int file_read(ObjectSet *oset, file_layout_t *layout, snapid_t snapid,
		loff_t offset, uint64_t len, ceph::buffer::list *bl, int flags,
		Context *onfinish) {
    OSDRead *rd = prepare_read(snapid, bl, flags);
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, rd->extents);
    return readx(rd, oset, onfinish);
  }

  int file_read_ex(ObjectSet *oset, file_layout_t *layout, snapid_t snapid,
                   loff_t offset, uint64_t len, ceph::buffer::list *bl, int flags,
                   std::vector<ObjHole> *holes,
                   Context *onfinish) {
    OSDRead *rd = prepare_read(snapid, bl, flags);
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, rd->extents);
    return readx(rd, oset, onfinish, nullptr, holes);
  }

  int file_write(ObjectSet *oset, file_layout_t *layout,
		 const SnapContext& snapc, loff_t offset, uint64_t len,
		 ceph::buffer::list& bl, ceph::real_time mtime, int flags,
		 Context *onfreespace, bool block_writes_upfront,
		 bool *defer_wait = nullptr) {
    OSDWrite *wr = prepare_write(snapc, bl, mtime, flags, 0);
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, wr->extents);
    return writex(wr, oset, onfreespace, nullptr, block_writes_upfront,
                  defer_wait);
  }

  bool file_flush(ObjectSet *oset, file_layout_t *layout,
		  const SnapContext& snapc, loff_t offset, uint64_t len,
		  Context *onfinish) {
    std::vector<ObjectExtent> extents;
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, extents);
    ZTracer::Trace trace;
    return flush_set(oset, extents, &trace, onfinish);
  }
};


inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::BufferHead &bh)
{
  out << "bh[ " << &bh << " "
      << bh.start() << "~" << bh.length()
      << " " << bh.ob
      << " (" << bh.bl.length() << ")"
      << " v " << bh.last_write_tid;
  if (bh.get_journal_tid() != 0) {
    out << " j " << bh.get_journal_tid();
  }
  if (bh.is_tx()) out << " tx";
  if (bh.is_rx()) out << " rx";
  if (bh.is_dirty()) out << " dirty";
  if (bh.is_clean()) out << " clean";
  if (bh.is_zero()) out << " zero";
  if (bh.is_missing()) out << " missing";
  if (bh.bl.length() > 0) out << " firstbyte=" << (int)bh.bl[0];
  if (bh.error) out << " error=" << bh.error;
  out << "]";
  out << " waiters = {";
  for (auto it = bh.waitfor_read.begin(); it != bh.waitfor_read.end(); ++it) {
    out << " " << it->first << "->[";
    for (auto lit = it->second.begin();
	 lit != it->second.end(); ++lit) {
	 out << *lit << ", ";
    }
    out << "]";
  }
  out << "}";
  return out;
}

inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::ObjectSet &os)
{
  return out << "objectset[" << os.ino
	     << " ts " << os.truncate_seq << "/" << os.truncate_size
	     << " objects " << os.objects.size()
	     << " dirty_or_tx " << os.dirty_or_tx
	     << "]";
}

inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::Object &ob)
{
  out << "object["
      << ob.get_soid() << " oset " << ob.oset << std::dec
      << " wr " << ob.last_write_tid << "/" << ob.last_commit_tid;

  if (ob.complete)
    out << " COMPLETE";
  if (!ob.exists)
    out << " !EXISTS";

  out << "]";
  return out;
}

#endif
