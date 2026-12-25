// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/int_types.h"

#include "common/ceph_mutex.h"
#include "common/ceph_json.h"
#include "include/rados/librados.hpp"

#include <iostream>
#include <iterator>
#include <sstream>
#include <map>
#include <set>
#include <list>
#include <string>
#include <thread>
#include <atomic>
#include "Object.h"
#include "TestOpStat.h"
#include "test/librados/test.h"
#include "common/sharedptr_registry.hpp"
#include "common/errno.h"
#include "osd/HitSet.h"
#include "common/ceph_crypto.h"
#include "common/json/OSDStructures.h"

#include "cls/cas/cls_cas_client.h"
#include "cls/cas/cls_cas_internal.h"

#ifndef RADOSMODEL_H
#define RADOSMODEL_H

class RadosTestContext;
class TestOpStat;

template <typename T>
typename T::iterator rand_choose(T &cont) {
  if (std::empty(cont)) {
    return std::end(cont);
  }
  return std::next(std::begin(cont), rand() % cont.size());
}

enum TestOpType {
  TEST_OP_READ,
  TEST_OP_WRITE,
  TEST_OP_WRITE_EXCL,
  TEST_OP_WRITESAME,
  TEST_OP_ZERO,
  TEST_OP_DELETE,
  TEST_OP_SNAP_CREATE,
  TEST_OP_SNAP_REMOVE,
  TEST_OP_ROLLBACK,
  TEST_OP_SETATTR,
  TEST_OP_RMATTR,
  TEST_OP_WATCH,
  TEST_OP_COPY_FROM,
  TEST_OP_HIT_SET_LIST,
  TEST_OP_UNDIRTY,
  TEST_OP_IS_DIRTY,
  TEST_OP_CACHE_FLUSH,
  TEST_OP_CACHE_TRY_FLUSH,
  TEST_OP_CACHE_EVICT,
  TEST_OP_APPEND,
  TEST_OP_APPEND_EXCL,
  TEST_OP_SET_REDIRECT,
  TEST_OP_UNSET_REDIRECT,
  TEST_OP_CHUNK_READ,
  TEST_OP_TIER_PROMOTE,
  TEST_OP_TIER_FLUSH,
  TEST_OP_SET_CHUNK,
  TEST_OP_TIER_EVICT,
  TEST_OP_MAPEXT,
  TEST_OP_WRITE_ZEROS,
  NUM_TEST_OP_TYPES // not an op: number of enumerators above; must remain last
};

class LogHelper {
public:
  bool timestamp;
  ceph::mutex cout_lock = ceph::make_mutex("Cout Lock");

  std::string timestamp_string() {
    if (timestamp) {
      ceph::logging::log_clock clock;
      clock.coarsen();
      auto t = clock.now();
      constexpr int buflen = 128;
      char buf[buflen];
      ceph::logging::append_time(t, buf, buflen);
      return std::string(buf) + " ";
    }
    return std::string();
  }

  std::ostream &cout_prefix() {
    std::lock_guard l(cout_lock);
    return std::cout << timestamp_string();
  }
};

class TestWatchContext : public librados::WatchCtx2 {
  TestWatchContext(const TestWatchContext&);
public:
  ceph::condition_variable cond;
  uint64_t handle = 0;
  bool waiting = false;
  ceph::mutex lock = ceph::make_mutex("watch lock");
  librados::IoCtx& io_ctx;
  const std::string oid;
  LogHelper& context;
  TestWatchContext(librados::IoCtx& io_ctx, const std::string oid, LogHelper& context) : io_ctx(io_ctx), oid(oid), context(context) {}
  void handle_notify(uint64_t notify_id, uint64_t cookie,
		     uint64_t notifier_id,
		     bufferlist &bl) override {
    context.cout_prefix() << "watch handle_notify oid=" << oid << " notify_id=" << notify_id
              << " cookie=" << cookie << " notifier_id=" << notifier_id << std::endl;
    std::lock_guard l{lock};
    waiting = false;
    cond.notify_all();
    bufferlist empty;
    io_ctx.notify_ack(oid, notify_id, cookie, empty);
  }
  void handle_error(uint64_t cookie, int err) override {
    std::lock_guard l{lock};
    context.cout_prefix() << "watch handle_error oid=" << oid << " err=" << err << std::endl;
  }
  void start() {
    std::lock_guard l{lock};
    waiting = true;
  }
  void wait() {
    std::unique_lock l{lock};
    cond.wait(l, [this] { return !waiting; });
  }
  uint64_t &get_handle() {
    return handle;
  }
};

class TestOp {
public:
  const int num;
  RadosTestContext *context;
  TestOpStat *stat;
  bool done = false;
  TestOp(int n, RadosTestContext *context,
	 TestOpStat *stat = 0)
    : num(n),
      context(context),
      stat(stat)
  {}

  virtual ~TestOp() {};

  /**
   * This struct holds data to be passed by a callback
   * to a TestOp::finish method.
   */
  struct CallbackInfo {
    uint64_t id;
    explicit CallbackInfo(uint64_t id) : id(id) {}
    virtual ~CallbackInfo() {};
  };

  virtual void _begin() = 0;

  /**
   * Called when the operation completes.
   * This should be overridden by asynchronous operations.
   *
   * @param info information stored by a callback, or NULL -
   *             useful for multi-operation TestOps
   */
  virtual void _finish(CallbackInfo *info)
  {
    return;
  }
  virtual std::string getType() = 0;
  virtual bool finished()
  {
    return true;
  }

  void begin();
  void finish(CallbackInfo *info);
  virtual bool must_quiesce_other_ops() { return false; }
};

class TestOpGenerator {
public:
  virtual ~TestOpGenerator() {};
  virtual TestOp *next(RadosTestContext &context) = 0;
};

class RadosTestContext : public LogHelper {
public:
  ceph::mutex state_lock = ceph::make_mutex("Context Lock");
  ceph::condition_variable wait_cond;
  // snap => {oid => desc}
  std::map<int, std::map<std::string,ObjectDesc> > pool_obj_cont;
  std::set<std::string> oid_in_use;
  std::set<std::string> oid_not_in_use;
  std::set<std::string> oid_flushing;
  std::set<std::string> oid_not_flushing;
  std::set<std::string> oid_redirect_not_in_use;
  std::set<std::string> oid_redirect_in_use;
  std::set<std::string> oid_set_chunk_tgt_pool;
  SharedPtrRegistry<int, int> snaps_in_use;
  int current_snap;
  std::string pool_name;
  librados::IoCtx io_ctx;
  librados::Rados rados;
  int next_oid;
  std::string prefix;
  int errors;
  int max_in_flight;
  int seq_num;
  std::map<int,uint64_t> snaps;
  uint64_t seq;
  const char *rados_id;
  bool initialized;
  std::atomic<bool> finished;
  std::map<std::string, TestWatchContext*> watches;
  const uint64_t max_size;
  const uint64_t min_stride_size;
  const uint64_t max_stride_size;
  AttrGenerator attr_gen;
  bool no_omap;
  bool no_sparse;
  bool pool_snaps;
  bool write_fadvise_dontneed;
  std::string low_tier_pool_name;
  librados::IoCtx low_tier_io_ctx;
  int snapname_num;
  std::map<std::string, std::string> redirect_objs;
  bool enable_dedup;
  std::string chunk_algo;
  std::string chunk_size;
  uint64_t min_split_size;
  const bool migrate_pool;
  const bool migration_ec_opts;
  const int migration_interval;
  std::optional<int> migration_pg_num;
  int initial_migration_delay;
  std::thread pool_migration_thread;
  std::string crush_location;
  uint64_t mapext_alignment = 1;

  RadosTestContext(const std::string &pool_name,
     int max_in_flight,
     uint64_t max_size,
     uint64_t min_stride_size,
     uint64_t max_stride_size,
     bool no_omap,
     bool no_sparse,
     bool pool_snaps,
     bool write_fadvise_dontneed,
     const std::string &low_tier_pool_name,
     bool enable_dedup,
     bool _timestamp,
     std::string chunk_algo,
     std::string chunk_size,
     size_t max_attr_len,
     const bool migrate_pool,
     const bool migration_ec_opts,
     const int migration_interval,
     std::optional<int> migration_pg_num,
     int initial_migration_delay,
     uint64_t min_split_size = UINT64_MAX,
     std::string crush_location = "",
     const char *id = 0) :
    pool_obj_cont(),
    current_snap(0),
    pool_name(pool_name),
    next_oid(0),
    errors(0),
    max_in_flight(max_in_flight),
    seq_num(0), seq(0),
    rados_id(id), initialized(false),
    finished(false),
    max_size(max_size),
    min_stride_size(min_stride_size), max_stride_size(max_stride_size),
    attr_gen(2000, max_attr_len),
    no_omap(no_omap),
    no_sparse(no_sparse),
    pool_snaps(pool_snaps),
    write_fadvise_dontneed(write_fadvise_dontneed),
    low_tier_pool_name(low_tier_pool_name),
    snapname_num(0),
    enable_dedup(enable_dedup),
    chunk_algo(chunk_algo),
    chunk_size(chunk_size),
    min_split_size(min_split_size),
    migrate_pool(migrate_pool),
    migration_ec_opts(migration_ec_opts),
    migration_interval(migration_interval),
    migration_pg_num(migration_pg_num),
    initial_migration_delay(initial_migration_delay),
    crush_location(std::move(crush_location))
    {
      timestamp = _timestamp;
    }

  int init()
  {
    int r = rados.init(rados_id);
    if (r < 0)
      return r;
    r = rados.conf_read_file(NULL);
    if (r < 0)
      return r;
    r = rados.conf_parse_env(NULL);
    if (r < 0)
      return r;
    if (min_split_size != UINT64_MAX) {
      r = rados.conf_set("osd_min_split_replica_read_size",
                         std::to_string(min_split_size).c_str());
      if (r < 0)
        return r;
    }
    if (!crush_location.empty()) {
      r = rados.conf_set("crush_location", crush_location.c_str());
      if (r < 0) {
        std::cerr << "Warning: failed to set crush_location '"
                  << crush_location << "': " << cpp_strerror(r) << std::endl;
        // Non-fatal: zone filtering will be disabled (index stays -1).
      }
    }
    r = rados.connect();
    if (r < 0)
      return r;
    r = rados.ioctx_create(pool_name.c_str(), io_ctx);
    if (r < 0) {
      rados.shutdown();
      return r;
    }
    if (!low_tier_pool_name.empty()) {
      r = rados.ioctx_create(low_tier_pool_name.c_str(), low_tier_io_ctx);
      if (r < 0) {
	rados.shutdown();
	return r;
      }
    }
    r = rados.mon_command(
      "{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
      "\", \"var\": \"write_fadvise_dontneed\", \"val\": \"" + (write_fadvise_dontneed ? "true" : "false") + "\"}",
      {}, NULL, NULL);
    if (r < 0) {
      rados.shutdown();
      return r;
    }
    if (enable_dedup) {
      r = rados.mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
	"\", \"var\": \"fingerprint_algorithm\", \"val\": \"" + "sha256" + "\"}",
	{}, NULL, NULL);
      if (r < 0) {
	rados.shutdown();
	return r;
      }
      r = rados.mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
	"\", \"var\": \"dedup_tier\", \"val\": \"" + low_tier_pool_name + "\"}",
	{}, NULL, NULL);
      if (r < 0) {
	rados.shutdown();
	return r;
      }
      r = rados.mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
	"\", \"var\": \"dedup_chunk_algorithm\", \"val\": \"" + chunk_algo  + "\"}",
	{}, NULL, NULL);
      if (r < 0) {
	rados.shutdown();
	return r;
      }
      r = rados.mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
	"\", \"var\": \"dedup_cdc_chunk_size\", \"val\": \"" + chunk_size + "\"}",
	{}, NULL, NULL);
      if (r < 0) {
	rados.shutdown();
	return r;
      }
    }

    {
      uint64_t alignment = 0;
      r = io_ctx.pool_required_alignment2(&alignment);
      if (r == 0 && alignment != 0)
        mapext_alignment = alignment;
    }

    char hostname_cstr[100];
    gethostname(hostname_cstr, 100);
    std::stringstream hostpid;
    hostpid << hostname_cstr << getpid() << "-";
    prefix = hostpid.str();
    ceph_assert(!initialized);
    initialized = true;
    return 0;
  }

  // Validate that a sparse-read or mapext extent map returned by the OSD is
  // within the acceptable range [min_expected, max_expected] for the given
  // object model and query range [q_offset, q_offset+q_length).
  //
  // Returns true if valid.  On failure prints a diagnostic and returns false;
  // the caller is responsible for incrementing errors and aborting.
  //
  // Rules (see allocated_extents_model_plan.md):
  //   max_expected = get_written_extents() rounded outward to alignment.
  //                  The OSD must not return extents outside this.
  //   min_expected = get_min_written_extents() clipped to query range (no
  //                  rounding).  The OSD must return at least these extents.
  //
  // All-zero byte ranges are excluded from min because after shard recovery
  // the OSD may drop them — this applies to full alignment-sized blocks and
  // to sub-aligned head/tail fragments alike: a fragment written into a
  // pre-existing hole is all-zero and the OSD may leave it as a hole.
  // Outward rounding of max allows for partial writes being rounded to full
  // alignment blocks after recovery.
  bool check_sparse_extent_map(
      int op_num,
      const std::string& oid_str,
      uint64_t q_offset,
      uint64_t q_length,
      const std::map<uint64_t, uint64_t>& actual_map,
      ObjectDesc& obj) const
  {
    const uint64_t align   = mapext_alignment;
    const uint64_t q_end   = q_offset + q_length;
    const uint64_t obj_size =
      obj.most_recent_gen()->get_length(obj.most_recent());

    auto clamp_to_obj = [&](interval_set<uint64_t>& iset) {
      if (obj_size > 0) {
        interval_set<uint64_t> obj_range;
        obj_range.insert(0, obj_size);
        iset.intersection_of(obj_range);
      } else {
        iset.clear();
      }
    };

    // max_expected: outward-rounded full written set, clipped to query range.
    interval_set<uint64_t> written_max = obj.get_written_extents(align);
    clamp_to_obj(written_max);
    interval_set<uint64_t> max_expected_set;
    for (auto it = written_max.begin(); it != written_max.end(); ++it) {
      uint64_t ext_off = it.get_start();
      uint64_t ext_end = ext_off + it.get_len();
      if (align > 1) {
        ext_off = (ext_off / align) * align;
        ext_end = ((ext_end + align - 1) / align) * align;
      }
      if (ext_off >= q_end || ext_end <= q_offset)
        continue;
      uint64_t clamp_off = std::max(ext_off, q_offset);
      uint64_t clamp_end = std::min(ext_end, q_end);
      if (clamp_off < clamp_end)
        max_expected_set.union_insert(clamp_off, clamp_end - clamp_off);
    }

    // min_expected: non-zero-only written set, no rounding, clipped to query range.
    interval_set<uint64_t> written_min = obj.get_min_written_extents(align);
    clamp_to_obj(written_min);
    interval_set<uint64_t> min_expected_set;
    for (auto it = written_min.begin(); it != written_min.end(); ++it) {
      uint64_t ext_off = it.get_start();
      uint64_t ext_end = ext_off + it.get_len();
      if (ext_off >= q_end || ext_end <= q_offset)
        continue;
      uint64_t clamp_off = std::max(ext_off, q_offset);
      uint64_t clamp_end = std::min(ext_end, q_end);
      if (clamp_off < clamp_end)
        min_expected_set.union_insert(clamp_off, clamp_end - clamp_off);
    }

    // Build actual as an interval_set for subset tests.
    interval_set<uint64_t> actual_set;
    for (auto& [o, l] : actual_map)
      actual_set.union_insert(o, l);

    bool actual_exceeds_max = !actual_set.subset_of(max_expected_set);
    bool actual_missing_min = !min_expected_set.subset_of(actual_set);

    if (actual_exceeds_max || actual_missing_min) {
      auto fmt_iset = [](const interval_set<uint64_t>& s) {
        if (s.empty()) return std::string("{}");
        std::string out = "{";
        for (auto it = s.begin(); it != s.end(); ++it)
          out += std::to_string(it.get_start()) + "+" +
                 std::to_string(it.get_len()) + " ";
        out.back() = '}';
        return out;
      };
      std::cerr << op_num << ": Error: oid " << oid_str
                << " extent map [" << q_offset << "," << q_end << ")"
                << " actual=" << fmt_iset(actual_set)
                << " min_expected=" << fmt_iset(min_expected_set)
                << " max_expected=" << fmt_iset(max_expected_set);
      if (actual_exceeds_max)
        std::cerr << " [actual has extents outside max]";
      if (actual_missing_min)
        std::cerr << " [actual is missing required extents from min]";
      std::cerr << std::endl;
      return false;
    }
    return true;
  }

  void shutdown()
  {
    if (migrate_pool) {
      finished = true;
      cout_prefix() << __func__ <<  " pool_migration_thread joining" << std::endl;
      pool_migration_thread.join();
    }
    if (initialized) {
      rados.shutdown();
    }
  }

  void set_no_omap(bool value)
  {
    no_omap = value;
  }

  void set_no_sparse(bool value)
  {
    no_sparse = value;
  }

  void loop(TestOpGenerator *gen)
  {
    ceph_assert(initialized);
    std::list<TestOp*> inflight;
    std::unique_lock state_locker{state_lock};

    TestOp *next = gen->next(*this);
    TestOp *waiting = NULL;

    if (migrate_pool) {
      pool_migration_thread = std::thread(&RadosTestContext::manage_pool_migrations, this);
    }

    while (next || !inflight.empty()) {
      if (next && next->must_quiesce_other_ops() && !inflight.empty()) {
	waiting = next;
	next = NULL;   // Force to wait for inflight to drain
      }
      if (next) {
	inflight.push_back(next);
      }
      state_lock.unlock();
      if (next) {
	(*inflight.rbegin())->begin();
      }
      state_lock.lock();
      while (1) {
	for (auto i = inflight.begin();
	     i != inflight.end();) {
	  if ((*i)->finished()) {
	    cout_prefix() << (*i)->num << ": done (" << (inflight.size()-1) << " left)" << std::endl;
	    delete *i;
	    inflight.erase(i++);
	  } else {
	    ++i;
	  }
	}

	if (inflight.size() >= (unsigned) max_in_flight || (!next && !inflight.empty())) {
          std::string active;
          for (auto i : inflight) {
            if (active.length()) {
              active += ",";
            }
            active += std::to_string(i->num);
          }
	  cout_prefix() << " waiting on " << inflight.size() << " ops, inflight ops=(" << active << ")" << std::endl;
	  wait_cond.wait(state_locker);
	} else {
	  break;
	}
      }
      if (waiting) {
	next = waiting;
	waiting = NULL;
      } else {
	next = gen->next(*this);
      }
    }
  }

  void kick()
  {
    wait_cond.notify_all();
  }

  TestWatchContext *get_watch_context(const std::string &oid) {
    return watches.count(oid) ? watches[oid] : 0;
  }

  TestWatchContext *watch(const std::string &oid) {
    ceph_assert(!watches.count(oid));
    return (watches[oid] = new TestWatchContext(io_ctx, prefix+oid, *this));
  }

  void unwatch(const std::string &oid) {
    ceph_assert(watches.count(oid));
    delete watches[oid];
    watches.erase(oid);
  }

  ObjectDesc get_most_recent(const std::string &oid) {
    ObjectDesc new_obj;
    for (auto i = pool_obj_cont.rbegin();
	 i != pool_obj_cont.rend();
	 ++i) {
      std::map<std::string,ObjectDesc>::iterator j = i->second.find(oid);
      if (j != i->second.end()) {
	new_obj = j->second;
	break;
      }
    }
    return new_obj;
  }

  void rm_object_attrs(const std::string &oid, const std::set<std::string> &attrs)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    for (std::set<std::string>::const_iterator i = attrs.begin();
	 i != attrs.end();
	 ++i) {
      new_obj.attrs.erase(*i);
    }
    new_obj.dirty = true;
    new_obj.flushed = false;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  void remove_object_header(const std::string &oid)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    new_obj.header = bufferlist();
    new_obj.dirty = true;
    new_obj.flushed = false;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }


  void update_object_header(const std::string &oid, const bufferlist &bl)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    new_obj.header = bl;
    new_obj.exists = true;
    new_obj.dirty = true;
    new_obj.flushed = false;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  void update_object_attrs(const std::string &oid, const std::map<std::string, ContDesc> &attrs)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    for (auto i = attrs.cbegin();
	 i != attrs.cend();
	 ++i) {
      new_obj.attrs[i->first] = i->second;
    }
    new_obj.exists = true;
    new_obj.dirty = true;
    new_obj.flushed = false;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  void update_object(ContentsGenerator *cont_gen,
		     const std::string &oid, const ContDesc &contents)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    new_obj.exists = true;
    new_obj.dirty = true;
    new_obj.flushed = false;
    new_obj.update(cont_gen,
		   contents);
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  void update_object_full(const std::string &oid, const ObjectDesc &contents)
  {
    pool_obj_cont[current_snap].insert_or_assign(oid, contents);
    pool_obj_cont[current_snap][oid].dirty = true;
  }

  void update_object_undirty(const std::string &oid)
  {
    ObjectDesc new_obj = get_most_recent(oid);
    new_obj.dirty = false;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  void update_object_version(const std::string &oid, uint64_t version,
			     int snap = -1)
  {
    for (auto i = pool_obj_cont.rbegin();
	 i != pool_obj_cont.rend();
	 ++i) {
      if (snap != -1 && snap < i->first)
	continue;
      std::map<std::string,ObjectDesc>::iterator j = i->second.find(oid);
      if (j != i->second.end()) {
	if (version)
	  j->second.version = version;
	cout_prefix() << __func__ << " oid " << oid
		  << " v " << version << " " << j->second.most_recent()
		  << " " << (j->second.dirty ? "dirty" : "clean")
		  << " " << (j->second.exists ? "exists" : "dne")
		  << std::endl;
	break;
      }
    }
  }

  void remove_object(const std::string &oid)
  {
    ceph_assert(!get_watch_context(oid));
    ObjectDesc new_obj;
    pool_obj_cont[current_snap].insert_or_assign(oid, new_obj);
  }

  bool find_object(const std::string &oid, ObjectDesc *contents, int snap = -1) const
  {
    for (auto i = pool_obj_cont.crbegin();
	 i != pool_obj_cont.crend();
	 ++i) {
      if (snap != -1 && snap < i->first) continue;
      if (i->second.count(oid) != 0) {
	*contents = i->second.find(oid)->second;
	return true;
      }
    }
    return false;
  }

  void update_object_redirect_target(const std::string &oid, const std::string &target)
  {
    redirect_objs[oid] = target;
  }

  void update_object_chunk_target(const std::string &oid, uint64_t offset, const ChunkDesc &info)
  {
    for (auto i = pool_obj_cont.crbegin();
	 i != pool_obj_cont.crend();
	 ++i) {
      if (i->second.count(oid) != 0) {
	ObjectDesc obj_desc = i->second.find(oid)->second;
	obj_desc.chunk_info[offset] = info;
	update_object_full(oid, obj_desc);
	return ;
      }
    }
    return;
  }

  bool object_existed_at(const std::string &oid, int snap = -1) const
  {
    ObjectDesc contents;
    bool found = find_object(oid, &contents, snap);
    return found && contents.exists;
  }

  void remove_snap(int snap)
  {
    std::map<int, std::map<std::string,ObjectDesc> >::iterator next_iter = pool_obj_cont.find(snap);
    ceph_assert(next_iter != pool_obj_cont.end());
    std::map<int, std::map<std::string,ObjectDesc> >::iterator current_iter = next_iter++;
    ceph_assert(current_iter != pool_obj_cont.end());
    std::map<std::string,ObjectDesc> &current = current_iter->second;
    std::map<std::string,ObjectDesc> &next = next_iter->second;
    for (auto i = current.begin(); i != current.end(); ++i) {
      if (next.count(i->first) == 0) {
	next.insert(std::pair<std::string,ObjectDesc>(i->first, i->second));
      }
    }
    pool_obj_cont.erase(current_iter);
    snaps.erase(snap);
  }

  void add_snap(uint64_t snap)
  {
    snaps[current_snap] = snap;
    current_snap++;
    pool_obj_cont[current_snap];
    seq = snap;
  }

  void roll_back(const std::string &oid, int snap)
  {
    ceph_assert(!get_watch_context(oid));
    ObjectDesc contents;
    find_object(oid, &contents, snap);
    contents.dirty = true;
    contents.flushed = false;
    pool_obj_cont.rbegin()->second.insert_or_assign(oid, contents);
  }

  void update_object_tier_flushed(const std::string &oid, int snap)
  {
    for (auto i = pool_obj_cont.rbegin();
	 i != pool_obj_cont.rend();
	 ++i) {
      if (snap != -1 && snap < i->first)
	continue;
      std::map<std::string,ObjectDesc>::iterator j = i->second.find(oid);
      if (j != i->second.end()) {
	j->second.flushed = true;
	break;
      }
    }
  }

  bool check_oldest_snap_flushed(const std::string &oid, int snap)
  {
    for (auto i = pool_obj_cont.rbegin();
	 i != pool_obj_cont.rend();
	 ++i) {
      if (snap != -1 && snap < i->first)
	continue;
      std::map<std::string,ObjectDesc>::iterator j = i->second.find(oid);
      if (j != i->second.end() && !j->second.flushed) {
	cout_prefix() << __func__ << " oid " << oid
		  << " v " << j->second.version << " " << j->second.most_recent()
		  << " " << (j->second.flushed ? "flushed" : "unflushed")
		  << " " << i->first << std::endl;
	return false;
      }
    }
    return true;
  }

  bool check_chunks_refcount(librados::IoCtx &chunk_pool_ctx, librados::IoCtx &manifest_pool_ctx)
  {
    librados::ObjectCursor shard_start;
    librados::ObjectCursor shard_end;
    librados::ObjectCursor begin;
    librados::ObjectCursor end;
    begin = chunk_pool_ctx.object_list_begin();
    end = chunk_pool_ctx.object_list_end();

    chunk_pool_ctx.object_list_slice(
      begin,
      end,
      1,
      1,
      &shard_start,
      &shard_end);

    librados::ObjectCursor c(shard_start);
    while(c < shard_end)
    {
      std::vector<librados::ObjectItem> result;
      int r = chunk_pool_ctx.object_list(c, shard_end, 12, {}, &result, &c);
      if (r < 0) {
	std::cerr << "error object_list : " << cpp_strerror(r) << std::endl;
	return false;
      }

      for (const auto & i : result) {
	auto oid = i.oid;
	chunk_refs_t refs;
	{
	  bufferlist t;
	  r = chunk_pool_ctx.getxattr(oid, CHUNK_REFCOUNT_ATTR, t);
	  if (r < 0) {
	    continue;
	  }
	  auto p = t.cbegin();
	  decode(refs, p);
	}
	ceph_assert(refs.get_type() == chunk_refs_t::TYPE_BY_OBJECT);

	chunk_refs_by_object_t *byo =
	  static_cast<chunk_refs_by_object_t*>(refs.r.get());

	for (auto& pp : byo->by_object) {
	  int src_refcount = 0;
	  int dst_refcount = byo->by_object.count(pp);
	  for (int tries = 0; tries < 10; tries++) {
	    r = cls_cas_references_chunk(manifest_pool_ctx, pp.oid.name, oid);
	    if (r == -ENOENT || r == -ENOLINK) {
	      src_refcount = 0;
	    } else if (r == -EBUSY) {
	      sleep(10);
	      continue;
	    } else {
	      src_refcount = r;
	    }
	    break;
	  }
	  if (src_refcount > dst_refcount) {
	    std::cerr << " src_object " << pp
		 << ": src_refcount " << src_refcount 
		 << ", dst_object " << oid 
		 << ": dst_refcount " << dst_refcount 
		 << std::endl;
	    return false;
	  }
	}
      }
    }
    return true;
  }
  bool has_snapshot(std::string oid) {
    io_ctx.snap_set_read(librados::SNAP_DIR);
    librados::snap_set_t snap_set;
    int snap_ret;
    librados::ObjectReadOperation op;
    op.list_snaps(&snap_set, &snap_ret);
    io_ctx.operate(prefix+oid, &op, NULL);
    bool has_snap = false;
    if (snap_set.clones.size()) {
      has_snap = true;
      cout_prefix() << __func__ << " has snap true " << std::endl;
    }
    io_ctx.snap_set_read(0);
    return has_snap;
  }

  messaging::osd::OSDPoolGetReply get_pool_all(const std::string& poolname) {
    auto const formatter = std::make_shared<JSONFormatter>(false);
    messaging::osd::OSDPoolGetRequest osd_pool_get_request{poolname, "all"};
    encode_json("OSDPoolGetRequest", osd_pool_get_request, formatter.get());

    std::ostringstream oss;
    formatter.get()->flush(oss);

    bufferlist outbl;
    std::string outstr;
    if (rados.mon_command(oss.str(), {}, &outbl, &outstr) != 0) {
      std::cerr << "Error: could not get pool " << poolname << ": " << outstr << std::endl;
      ceph_abort();
    }

    JSONParser p;
    if (!p.parse(outbl.c_str(), static_cast<int>(outbl.length()))) {
      std::cerr << "Error: could not parse get pool output" << std::endl;
      ceph_abort();
    }

    messaging::osd::OSDPoolGetReply osd_pool_get_reply;
    osd_pool_get_reply.decode_json(&p);
    return osd_pool_get_reply;
  }

  /**
 * Send a mon command to fetch the pg_num value for the specified pool and return it.
 *
 * @param poolname string Name of the pool to get the pg_num value of
 * @returns int pg_num
 */
  int get_pool_pg_num(const std::string& poolname) {
    return get_pool_all(poolname).pg_num.value_or(-1);
  }

  bool is_pool_erasure(const std::string& poolname) {
    // "osd pool get <pool> all" only reports erasure_code_profile for EC
    // pools, so its presence identifies the pool type.
    return get_pool_all(poolname).erasure_code_profile.has_value();
  }

  bool is_pool_migration_in_progress() {
    std::string outstr;
    bufferlist outbl;

    if (rados.mon_command( R"({"prefix": "status"})", {}, &outbl, &outstr) != 0) {
      std::cerr << "Error: could not get ceph status: " << outstr << std::endl;
      ceph_abort();
    }

    return (outbl.to_str().contains("Pool migration"));
  }

  int start_pool_migration(const std::string &source_name,
                           std::optional<int> pg_num,
                           std::optional<bool> enable_ec_optimizations) {
    auto const formatter = std::make_shared<JSONFormatter>(false);
    std::ostringstream oss;
    messaging::osd::OSDPoolMigrateRequest pool_mig_request{source_name, pg_num,
      enable_ec_optimizations, true};
    if (!pg_num && !enable_ec_optimizations) {
      // no change asked for: the migration copies the pool
      pool_mig_request.inherit_params = true;
    } else {
      // a migrate takes every setting it is not given from the defaults:
      // give the pool's own, so that only the change asked for is made
      auto pool = get_pool_all(source_name);
      if (pool.erasure_code_profile) {
        pool_mig_request.pool_type = "erasure";
        pool_mig_request.erasure_code_profile = pool.erasure_code_profile;
        if (pool.allow_ec_optimizations.value_or(false)) {
          pool_mig_request.enable_ec_optimizations = true;
        }
      } else {
        pool_mig_request.pool_type = "replicated";
        pool_mig_request.size = pool.size;
      }
    }
    encode_json("OSDPoolMigrateRequest", pool_mig_request, formatter.get());
    formatter.get()->flush(oss);

    std::string outstr;
    int r = rados.mon_command(oss.str(), {}, nullptr, &outstr);
    if (r == -EBUSY) {
      cout_prefix() << __func__ << " migration not started yet (pg_num unstable), "
                    << "will retry: " << outstr << std::endl;
      return r;
    }
    if (r != 0) {
      std::cerr << "Error: could not start pool migration: " << outstr << std::endl;
      ceph_abort();
    }
    return 0;
  }

  void manage_pool_migrations() {
    int migration_counter = 0;
    int initial_pg_num = get_pool_pg_num(pool_name);
    bool needs_wait = false;
    const bool source_is_erasure = is_pool_erasure(pool_name);

    if (initial_migration_delay > 0) {
      cout_prefix() << __func__ << " delaying for " << std::to_string(initial_migration_delay)
                    << " before starting initial pool migration" << std::endl;
      std::this_thread::sleep_for(std::chrono::seconds(initial_migration_delay));
    }

    while (!finished) {
      int sleep_duration = 60;
      if (is_pool_migration_in_progress()) {
        cout_prefix() << __func__ << " migration in progress" << std::endl;
      } else if (!needs_wait) {
        // Only set pg_num when the test explicitly requests a specific count;
        // otherwise leave it unset: with no change asked for, the migration
        // copies the pool.
        std::optional<int> req_pg_num;
        if (migration_pg_num.has_value()) {
          // Alternate between the requested pg_num and the pool's initial
          // pg_num across successive migration cycles.
          int last_pg_num = get_pool_pg_num(pool_name);
          req_pg_num = (last_pg_num != migration_pg_num.value())
                         ? migration_pg_num.value()
                         : initial_pg_num;
        }
        // Only set enable_ec_optimizations when the test explicitly requests
        // it.
        std::optional<bool> req_ec_opts =
          migration_ec_opts ? std::optional<bool>{true} : std::nullopt;
        cout_prefix() << __func__ << " starting new pool migration on "
                      << pool_name << std::endl;
        if (start_pool_migration(pool_name, req_pg_num, req_ec_opts) == -EBUSY) {
          // not started yet; leave needs_wait unset to retry next iteration
        } else {
          needs_wait = true;
        }
      } else {
        // A migration that silently changes the pool type (e.g. EC ->
        // replicated) invalidates what this workload is meant to exercise.
        if (is_pool_erasure(pool_name) != source_is_erasure) {
          std::cerr << "Error: pool " << pool_name << " type changed by migration: "
                    << (source_is_erasure ? "erasure" : "replicated") << " -> "
                    << (source_is_erasure ? "replicated" : "erasure") << std::endl;
          ceph_abort();
        }
        sleep_duration = migration_interval;
        migration_counter++;
        needs_wait = false;
        cout_prefix() << __func__ << ": migration completed, sleeping for "
              << std::to_string(sleep_duration) << " seconds" << std::endl;
      }
      std::this_thread::sleep_for(std::chrono::seconds(sleep_duration));
    }
  }
};

void read_callback(librados::completion_t comp, void *arg);
void write_callback(librados::completion_t comp, void *arg);

/// remove random xattrs from given object, and optionally remove omap
/// entries if @c no_omap is not specified in context
class RemoveAttrsOp : public TestOp {
public:
  std::string oid;
  librados::ObjectWriteOperation op;
  librados::AioCompletion *comp;
  RemoveAttrsOp(int n, RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat)
    : TestOp(n, context, stat), oid(oid), comp(NULL)
  {}

  void _begin() override
  {
    ContDesc cont;
    std::set<std::string> to_remove;
    {
      std::lock_guard l{context->state_lock};
      ObjectDesc obj;
      if (!context->find_object(oid, &obj)) {
	context->kick();
	done = true;
	return;
      }
      cont = ContDesc(context->seq_num, context->current_snap,
		      context->seq_num, "");
      context->oid_in_use.insert(oid);
      context->oid_not_in_use.erase(oid);

      if (rand() % 30) {
	ContentsGenerator::iterator iter = context->attr_gen.get_iterator(cont);
	for (auto i = obj.attrs.begin();
	     i != obj.attrs.end();
	     ++i, ++iter) {
	  if (!(*iter % 3)) {
	    to_remove.insert(i->first);
	    op.rmxattr(i->first.c_str());
	  }
	}
	if (to_remove.empty()) {
	  context->kick();
	  context->oid_in_use.erase(oid);
	  context->oid_not_in_use.insert(oid);
	  done = true;
	  return;
	}
	if (!context->no_omap) {
	  op.omap_rm_keys(to_remove);
	}
      } else {
	if (!context->no_omap) {
	  op.omap_clear();
	}
	for (auto i = obj.attrs.begin();
	     i != obj.attrs.end();
	     ++i) {
	  op.rmxattr(i->first.c_str());
	  to_remove.insert(i->first);
	}
	context->remove_object_header(oid);
      }
      context->rm_object_attrs(oid, to_remove);
    }

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg,
						&write_callback);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};
    done = true;
    context->update_object_version(oid, comp->get_version64());
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "RemoveAttrsOp";
  }
};

/// add random xattrs to given object, and optionally add omap
/// entries if @c no_omap is not specified in context
class SetAttrsOp : public TestOp {
public:
  std::string oid;
  librados::ObjectWriteOperation op;
  librados::AioCompletion *comp;
  SetAttrsOp(int n,
	     RadosTestContext *context,
	     const std::string &oid,
	     TestOpStat *stat)
    : TestOp(n, context, stat),
      oid(oid), comp(NULL)
  {}

  void _begin() override
  {
    ContDesc cont;
    {
      std::lock_guard l{context->state_lock};
      cont = ContDesc(context->seq_num, context->current_snap,
		      context->seq_num, "");
      context->oid_in_use.insert(oid);
      context->oid_not_in_use.erase(oid);
    }

    std::map<std::string, bufferlist> omap_contents;
    std::map<std::string, ContDesc> omap;
    bufferlist header;
    ContentsGenerator::iterator keygen = context->attr_gen.get_iterator(cont);
    op.create(false);
    while (!*keygen) ++keygen;
    while (*keygen) {
      if (*keygen != '_')
	header.append(*keygen);
      ++keygen;
    }
    for (int i = 0; i < 20; ++i) {
      std::string key;
      while (!*keygen) ++keygen;
      while (*keygen && key.size() < 40) {
	key.push_back((*keygen % 20) + 'a');
	++keygen;
      }
      ContDesc val(cont);
      val.seqnum += (unsigned)(*keygen);
      val.prefix = ("oid: " + oid);
      omap[key] = val;
      bufferlist val_buffer = context->attr_gen.gen_bl(val);
      omap_contents[key] = val_buffer;
      op.setxattr(key.c_str(), val_buffer);
    }
    if (!context->no_omap) {
      op.omap_set_header(header);
      op.omap_set(omap_contents);
    }

    {
      std::lock_guard l{context->state_lock};
      context->update_object_header(oid, header);
      context->update_object_attrs(oid, omap);
    }

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg, &write_callback);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};
    int r;
    if ((r = comp->get_return_value())) {
      std::cerr << "err " << r << std::endl;
      ceph_abort();
    }
    done = true;
    context->update_object_version(oid, comp->get_version64());
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "SetAttrsOp";
  }
};

class WriteOp : public TestOp {
public:
  const std::string oid;
  ContDesc cont;
  std::set<librados::AioCompletion *> waiting;
  librados::AioCompletion *rcompletion = nullptr;
  // numbers of async ops submitted
  uint64_t waiting_on = 0;
  uint64_t last_acked_tid = 0;

  librados::ObjectReadOperation read_op;
  librados::ObjectWriteOperation write_op;
  bufferlist rbuffer;

  const bool do_append;
  const bool do_excl;

  WriteOp(int n,
	  RadosTestContext *context,
	  const std::string &oid,
	  bool do_append,
	  bool do_excl,
	  TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(oid),
      do_append(do_append),
      do_excl(do_excl)
  {}
		
  void _begin() override
  {
    assert(!done);
    std::stringstream acc;
    std::lock_guard state_locker{context->state_lock};
    acc << context->prefix << "OID: " << oid << " snap " << context->current_snap << std::endl;
    std::string prefix = acc.str();

    cont = ContDesc(context->seq_num, context->current_snap, context->seq_num, prefix);

    ContentsGenerator *cont_gen;
    if (do_append) {
      ObjectDesc old_value;
      bool found = context->find_object(oid, &old_value);
      uint64_t prev_length = found && old_value.has_contents() ?
	old_value.most_recent_gen()->get_length(old_value.most_recent()) :
	0;
      bool requires_alignment;
      int r = context->io_ctx.pool_requires_alignment2(&requires_alignment);
      ceph_assert(r == 0);
      uint64_t alignment = 0;
      if (requires_alignment) {
        r = context->io_ctx.pool_required_alignment2(&alignment);
        ceph_assert(r == 0);
        ceph_assert(alignment != 0);
      }
      cont_gen = new AppendGenerator(
	prev_length,
	alignment,
	context->min_stride_size,
	context->max_stride_size,
	3);
    } else {
      cont_gen = new VarLenGenerator(
	context->max_size, context->min_stride_size, context->max_stride_size);
    }
    context->update_object(cont_gen, oid, cont);

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    std::map<uint64_t, uint64_t> ranges;

    cont_gen->get_ranges_map(cont, ranges);
    context->cout_prefix() << num << ":  seq_num " << context->seq_num << " ranges " << ranges << std::endl;
    context->seq_num++;

    waiting_on = ranges.size();
    ContentsGenerator::iterator gen_pos = cont_gen->get_iterator(cont);
    // assure that tid is greater than last_acked_tid
    uint64_t tid = last_acked_tid + 1;
    for (auto [offset, len] : ranges) {
      gen_pos.seek(offset);
      bufferlist to_write = gen_pos.gen_bl_advance(len);
      ceph_assert(to_write.length() == len);
      ceph_assert(to_write.length() > 0);
      context->cout_prefix() << num << ":  writing " << context->prefix+oid
		<< " from " << offset
		<< " to " << len + offset << " tid " << tid << std::endl;
      auto cb_arg =
	new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
						 new TestOp::CallbackInfo(tid++));
      librados::AioCompletion *completion =
	context->rados.aio_create_completion((void*) cb_arg, &write_callback);
      waiting.insert(completion);
      librados::ObjectWriteOperation op;
      if (do_append) {
	op.append(to_write);
      } else {
	op.write(offset, to_write);
      }
      if (do_excl && cb_arg->second->id == last_acked_tid + 1)
	op.assert_exists();
      context->io_ctx.aio_operate(
	context->prefix+oid, completion,
	&op);
    }

    bufferlist contbl;
    encode(cont, contbl);
    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(
	this,
	new TestOp::CallbackInfo(tid++));
    librados::AioCompletion *completion = context->rados.aio_create_completion(
      (void*) cb_arg, &write_callback);
    waiting.insert(completion);
    waiting_on++;
    write_op.setxattr("_header", contbl);
    if (!do_append) {
      write_op.truncate(cont_gen->get_length(cont));
    }
    context->io_ctx.aio_operate(
      context->prefix+oid, completion, &write_op);

    cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(
	this,
	new TestOp::CallbackInfo(tid++));
    rcompletion = context->rados.aio_create_completion(
         (void*) cb_arg, &write_callback);
    waiting_on++;
    read_op.read(0, 1, &rbuffer, 0);
    context->io_ctx.aio_operate(
      context->prefix+oid, rcompletion,
      &read_op,
      librados::OPERATION_ORDER_READS_WRITES,  // order wrt previous write/update
      0);
  }

  void _finish(CallbackInfo *info) override
  {
    ceph_assert(info);
    std::lock_guard state_locker{context->state_lock};
    uint64_t tid = info->id;

    context->cout_prefix() << num << ":  finishing write tid " << tid << " to " << context->prefix + oid << std::endl;

    if (tid <= last_acked_tid) {
      std::cerr << "Error: finished tid " << tid
	   << " when last_acked_tid was " << last_acked_tid << std::endl;
      ceph_abort();
    }
    last_acked_tid = tid;

    ceph_assert(!done);
    waiting_on--;
    if (waiting_on == 0) {
      uint64_t version = 0;
      for (auto i = waiting.begin(); i != waiting.end();) {
	ceph_assert((*i)->is_complete());
	if (int err = (*i)->get_return_value()) {
	  std::cerr << "Error: oid " << oid << " write returned error code "
		    << err << std::endl;
          ceph_abort();
	}
	if ((*i)->get_version64() > version) {
          context->cout_prefix() << num << ":  oid " << oid << " updating version " << version
                    << " to " << (*i)->get_version64() << std::endl;
	  version = (*i)->get_version64();
        } else {
          context->cout_prefix() << num << ":  oid " << oid << " version " << version
                    << " is already newer than " << (*i)->get_version64() << std::endl;
        }
	(*i)->release();
	waiting.erase(i++);
      }

      context->update_object_version(oid, version);
      ceph_assert(rcompletion->is_complete());
      int r = rcompletion->get_return_value();
      assertf(r >= 0, "r = %d", r);
      if (rcompletion->get_version64() != version) {
	std::cerr << "Error: racing read on " << oid << " returned version "
		  << rcompletion->get_version64() << " rather than version "
		  << version << std::endl;
	ceph_abort_msg("racing read got wrong version");
      }
      rcompletion->release();

      {
	ObjectDesc old_value;
	ceph_assert(context->find_object(oid, &old_value, -1));
	if (old_value.deleted())
	  context->cout_prefix() << num << ":  left oid " << oid << " deleted" << std::endl;
	else
	  context->cout_prefix() << num << ":  left oid " << oid << " "
		    << old_value.most_recent() << std::endl;
      }

      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      context->kick();
      done = true;
    }
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "WriteOp";
  }
};

class WriteSameOp : public TestOp {
public:
  std::string oid;
  ContDesc cont;
  std::set<librados::AioCompletion *> waiting;
  librados::AioCompletion *rcompletion;
  uint64_t waiting_on;
  uint64_t last_acked_tid;

  librados::ObjectReadOperation read_op;
  librados::ObjectWriteOperation write_op;
  bufferlist rbuffer;

  WriteSameOp(int n,
	  RadosTestContext *context,
	  const std::string &oid,
	  TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(oid), rcompletion(NULL), waiting_on(0),
      last_acked_tid(0)
  {}

  void _begin() override
  {
    std::lock_guard state_locker{context->state_lock};
    done = 0;
    std::stringstream acc;
    acc << context->prefix << "OID: " << oid << " snap " << context->current_snap << std::endl;
    std::string prefix = acc.str();

    cont = ContDesc(context->seq_num, context->current_snap, context->seq_num, prefix);

    ContentsGenerator *cont_gen;
    cont_gen = new VarLenGenerator(
	context->max_size, context->min_stride_size, context->max_stride_size);
    context->update_object(cont_gen, oid, cont);

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    std::map<uint64_t, uint64_t> ranges;

    cont_gen->get_ranges_map(cont, ranges);
    context->cout_prefix() << num << ":  seq_num " << context->seq_num << " ranges " << ranges << std::endl;
    context->seq_num++;

    waiting_on = ranges.size();
    ContentsGenerator::iterator gen_pos = cont_gen->get_iterator(cont);
    // assure that tid is greater than last_acked_tid
    uint64_t tid = last_acked_tid + 1;
    for (auto [offset, len] : ranges) {
      gen_pos.seek(offset);
      bufferlist to_write = gen_pos.gen_bl_advance(len);
      ceph_assert(to_write.length() == len);
      ceph_assert(to_write.length() > 0);
      context->cout_prefix() << num << ":  writing " << context->prefix+oid
		<< " from " << offset
		<< " to " << offset + len << " tid " << tid << std::endl;
      auto cb_arg =
	new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
						 new TestOp::CallbackInfo(tid++));
      librados::AioCompletion *completion =
	context->rados.aio_create_completion((void*) cb_arg,
					     &write_callback);
      waiting.insert(completion);
      librados::ObjectWriteOperation op;
      /* no writesame multiplication factor for now */
      op.writesame(offset, to_write.length(), to_write);

      context->io_ctx.aio_operate(
	context->prefix+oid, completion,
	&op);
    }

    bufferlist contbl;
    encode(cont, contbl);
    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(
	this,
	new TestOp::CallbackInfo(tid++));
    librados::AioCompletion *completion = context->rados.aio_create_completion(
      (void*) cb_arg, &write_callback);
    waiting.insert(completion);
    waiting_on++;
    write_op.setxattr("_header", contbl);
    write_op.truncate(cont_gen->get_length(cont));
    context->io_ctx.aio_operate(
      context->prefix+oid, completion, &write_op);

    cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(
	this,
	new TestOp::CallbackInfo(tid++));
    rcompletion = context->rados.aio_create_completion(
         (void*) cb_arg, &write_callback);
    waiting_on++;
    read_op.read(0, 1, &rbuffer, 0);
    context->io_ctx.aio_operate(
      context->prefix+oid, rcompletion,
      &read_op,
      librados::OPERATION_ORDER_READS_WRITES,  // order wrt previous write/update
      0);
  }

  void _finish(CallbackInfo *info) override
  {
    ceph_assert(info);
    std::lock_guard state_locker{context->state_lock};
    uint64_t tid = info->id;

    context->cout_prefix() << num << ":  finishing writesame tid " << tid << " to " << context->prefix + oid << std::endl;

    if (tid <= last_acked_tid) {
      std::cerr << "Error: finished tid " << tid
	   << " when last_acked_tid was " << last_acked_tid << std::endl;
      ceph_abort();
    }
    last_acked_tid = tid;

    ceph_assert(!done);
    waiting_on--;
    if (waiting_on == 0) {
      uint64_t version = 0;
      for (auto i = waiting.begin(); i != waiting.end();) {
	ceph_assert((*i)->is_complete());
	if (int err = (*i)->get_return_value()) {
	  std::cerr << "Error: oid " << oid << " writesame returned error code "
	       << err << std::endl;
          ceph_abort();
	}
	if ((*i)->get_version64() > version) {
          context->cout_prefix() << "oid " << oid << "updating version " << version
                    << "to " << (*i)->get_version64() << std::endl;
	  version = (*i)->get_version64();
        } else {
          context->cout_prefix() << "oid " << oid << "version " << version
                    << "is already newer than " << (*i)->get_version64() << std::endl;
        }
	(*i)->release();
	waiting.erase(i++);
      }

      context->update_object_version(oid, version);
      ceph_assert(rcompletion->is_complete());
      int r = rcompletion->get_return_value();
      assertf(r >= 0, "r = %d", r);
      if (rcompletion->get_version64() != version) {
	std::cerr << "Error: racing read on " << oid << " returned version "
		  << rcompletion->get_version64() << " rather than version "
		  << version << std::endl;
	ceph_abort_msg("racing read got wrong version");
      }
      rcompletion->release();

      {
	ObjectDesc old_value;
	ceph_assert(context->find_object(oid, &old_value, -1));
	if (old_value.deleted())
	  context->cout_prefix() << num << ":  left oid " << oid << " deleted" << std::endl;
	else
	  context->cout_prefix() << num << ":  left oid " << oid << " "
		    << old_value.most_recent() << std::endl;
      }

      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      context->kick();
      done = true;
    }
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "WriteSameOp";
  }
};

class ZeroOp : public TestOp {
public:
  std::string oid;
  librados::AioCompletion *comp = nullptr;
  uint64_t offset = 0;
  uint64_t length = 0;

  ZeroOp(int n,
         RadosTestContext *context,
         const std::string &oid,
         TestOpStat *stat = 0)
    : TestOp(n, context, stat), oid(oid)
  {}

  void _begin() override
  {
    std::lock_guard state_locker{context->state_lock};

    ObjectDesc obj;
    context->find_object(oid, &obj);
    if (obj.deleted() || !obj.has_contents()) {
      // nothing to zero on a non-existent object; skip silently
      done = true;
      context->kick();
      return;
    }

    uint64_t obj_size = obj.most_recent_gen()->get_length(obj.most_recent());
    if (obj_size == 0) {
      done = true;
      context->kick();
      return;
    }

    offset = rand() % obj_size;
    length = (rand() % (obj_size - offset)) + 1;

    std::stringstream acc;
    acc << context->prefix << "OID: " << oid << " snap " << context->current_snap << std::endl;
    ContDesc cont(context->seq_num, context->current_snap, context->seq_num, acc.str());
    context->update_object(new ZeroGenerator(offset, length, obj_size), oid, cont);
    context->seq_num++;

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    // The OSD munges a zero reaching the end of the object into a truncate
    // to offset; ZeroGenerator models this by shrinking the object.
    std::stringstream trunc_note;
    if (offset + length >= obj_size) {
      trunc_note << " (reaches end of object, size "
                 << obj_size << " -> " << offset << ")";
    }
    context->cout_prefix() << num << ":  zero oid " << oid
      << " [" << offset << ", " << offset + length << ")"
      << trunc_note.str() << std::endl;

    auto *cb_arg = new std::pair<TestOp*, TestOp::CallbackInfo*>(
      this, new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion(
      (void*) cb_arg, &write_callback);

    librados::ObjectWriteOperation op;
    op.zero(offset, length);
    bufferlist contbl;
    encode(cont, contbl);
    op.setxattr("_header", contbl);
    context->io_ctx.aio_operate(context->prefix + oid, comp, &op);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    int r = comp->get_return_value();
    if (r) {
      std::cerr << "Error: oid " << oid << " zero returned error code "
                << r << std::endl;
      ceph_abort();
    }
    context->update_object_version(oid, comp->get_version64());
    comp->release();
    comp = nullptr;
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "ZeroOp";
  }
};

class WriteZeroDataOp : public TestOp {
public:
  std::string oid;
  librados::AioCompletion *comp = nullptr;
  uint64_t offset = 0;
  uint64_t length = 0;
  uint64_t obj_size = 0;

  WriteZeroDataOp(int n,
                  RadosTestContext *context,
                  const std::string &oid,
                  TestOpStat *stat = 0)
    : TestOp(n, context, stat), oid(oid)
  {}

  void _begin() override
  {
    std::lock_guard state_locker{context->state_lock};

    ObjectDesc obj;
    context->find_object(oid, &obj);

    if (obj.deleted() || !obj.has_contents()) {
      // Object does not exist yet — write at offset 0 with a random length.
      offset = 0;
      length = (rand() % context->max_size) + 1;
      obj_size = length;
    } else {
      obj_size = obj.most_recent_gen()->get_length(obj.most_recent());
      if (obj_size == 0) {
        offset = 0;
        length = (rand() % context->max_size) + 1;
        obj_size = length;
      } else {
        offset = rand() % obj_size;
        length = (rand() % (obj_size - offset)) + 1;
      }
    }

    std::stringstream acc;
    acc << context->prefix << "OID: " << oid << " snap "
        << context->current_snap << std::endl;
    ContDesc cont(context->seq_num, context->current_snap,
                  context->seq_num, acc.str());
    context->update_object(
      new WriteZeroDataGenerator(offset, length, obj_size), oid, cont);
    context->seq_num++;

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    context->cout_prefix() << num << ":  write_zeros oid " << oid
      << " [" << offset << ", " << offset + length << ")"
      << " obj_size " << obj_size << std::endl;

    bufferlist bl;
    bl.append_zero(length);

    bufferlist contbl;
    encode(cont, contbl);

    auto *cb_arg = new std::pair<TestOp*, TestOp::CallbackInfo*>(
      this, new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion(
      (void*) cb_arg, &write_callback);

    librados::ObjectWriteOperation op;
    op.write(offset, bl);
    op.setxattr("_header", contbl);
    op.truncate(obj_size);
    context->io_ctx.aio_operate(context->prefix + oid, comp, &op);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    int r = comp->get_return_value();
    if (r) {
      std::cerr << "Error: oid " << oid << " write_zeros returned error code "
                << r << std::endl;
      ceph_abort();
    }
    context->update_object_version(oid, comp->get_version64());
    comp->release();
    comp = nullptr;
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "WriteZeroDataOp";
  }
};

class DeleteOp : public TestOp {
public:
  std::string oid;

  DeleteOp(int n,
	   RadosTestContext *context,
	   const std::string &oid,
	   TestOpStat *stat = 0)
    : TestOp(n, context, stat), oid(oid)
  {}

  void _begin() override
  {
    std::unique_lock state_locker{context->state_lock};
    if (context->get_watch_context(oid)) {
      // Don't delete objects that are being watched
      context->kick();
      return;
    }

    ObjectDesc contents;
    context->find_object(oid, &contents);
    bool present = !contents.deleted();

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    context->seq_num++;

    context->remove_object(oid);

    interval_set<uint64_t> ranges;
    state_locker.unlock();

    int r = 0;
    if (rand() % 2) {
      librados::ObjectWriteOperation op;
      op.assert_exists();
      op.remove();
      r = context->io_ctx.operate(context->prefix+oid, &op);
    } else {
      r = context->io_ctx.remove(context->prefix+oid);
    }
    if (r && !(r == -ENOENT && !present)) {
      std::cerr << "r is " << r << " while deleting " << oid << " and present is " << present << std::endl;
      ceph_abort();
    }

    state_locker.lock();
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
  }

  std::string getType() override
  {
    return "DeleteOp";
  }
};

class ReadOp : public TestOp {
public:
  std::vector<librados::AioCompletion *> completions;
  librados::ObjectReadOperation op;
  std::string oid;
  ObjectDesc old_value;
  int snap;
  bool balance_reads;
  bool localize_reads;
  uint8_t offlen_randomization_ratio;

  std::shared_ptr<int> in_use;

  std::vector<bufferlist> results;
  std::vector<std::pair<uint64_t, uint64_t>> offlens;
  std::vector<int> retvals;
  std::vector<std::map<uint64_t, uint64_t>> extent_results;
  std::vector<bool> is_sparse_read;
  uint64_t waiting_on;

  std::vector<bufferlist> checksums;
  std::vector<int> checksum_retvals;

  std::map<std::string, bufferlist> attrs;
  int attrretval;

  std::set<std::string> omap_requested_keys;
  std::map<std::string, bufferlist> omap_returned_values;
  std::set<std::string> omap_keys;
  std::map<std::string, bufferlist> omap;
  bufferlist header;

  std::map<std::string, bufferlist> xattrs;
  ReadOp(int n,
	 RadosTestContext *context,
	 const std::string &oid,
	 bool balance_reads,
	 bool localize_reads,
	 uint8_t offlen_randomization_ratio,
	 TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      completions(3),
      oid(oid),
      snap(0),
      balance_reads(balance_reads),
      localize_reads(localize_reads),
      offlen_randomization_ratio(offlen_randomization_ratio),
      results(3),
      offlens(3),
      retvals(3),
      extent_results(3),
      is_sparse_read(3, false),
      waiting_on(0),
      checksums(3),
      checksum_retvals(3),
      attrretval(0)
  {}

  static std::pair<uint64_t, uint64_t> maybe_randomize_offlen(
    uint8_t offlen_randomization_ratio,
    uint64_t max_len)
  {
    if ((rand() % 100) < offlen_randomization_ratio && max_len > 0) {
      // the random offset here is de dacto "first n bytes to skip in
      // a chhunk" -- it doesn't care about good distrubution across
      // entire object. imperfect but should be good enough for parital
      // read testing.
      const auto off = rand() % max_len;
      return {off, max_len - off};
    } else {
      return {0, max_len};
    }
  }

  void _do_read(librados::ObjectReadOperation& read_op, int index) {
    uint64_t max_len = 0;
    if (old_value.has_contents()) {
      max_len =
        old_value.most_recent_gen()->get_length(old_value.most_recent());
    }
    offlens[index] =
      maybe_randomize_offlen(offlen_randomization_ratio, max_len);
    const auto [offset, length] = offlens[index];
    if (context->no_sparse || rand() % 2) {
      is_sparse_read[index] = false;
      read_op.read(offset,
		   length,
		   &results[index],
		   &retvals[index]);
      bufferlist init_value_bl;
      encode(static_cast<uint32_t>(-1), init_value_bl);
      read_op.checksum(LIBRADOS_CHECKSUM_TYPE_CRC32C, init_value_bl, offset, length,
		       0, &checksums[index], &checksum_retvals[index]);
    } else {
      is_sparse_read[index] = true;
      read_op.sparse_read(offset,
			  length,
			  &extent_results[index],
			  &results[index],
			  &retvals[index]);
    }
  }

  void _begin() override
  {
    std::unique_lock state_locker{context->state_lock};
    if (!(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }
    context->cout_prefix() << num << ": read oid " << oid << " snap " << snap << std::endl;
    done = 0;
    for (uint32_t i = 0; i < 3; i++) {
      completions[i] = context->rados.aio_create_completion((void *) this, &read_callback);
    }

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    ceph_assert(context->find_object(oid, &old_value, snap));
    if (old_value.deleted())
      context->cout_prefix() << num << ":  expect deleted" << std::endl;
    else
      context->cout_prefix() << num << ":  expect " << old_value.most_recent() << std::endl;

    TestWatchContext *ctx = context->get_watch_context(oid);
    if (ctx) {
      ObjectDesc head;
      ceph_assert(context->find_object(oid, &head, -1));
      ceph_assert(head.exists);
    }
    state_locker.unlock();
    if (ctx) {
      TestAlarm alarm;
      context->cout_prefix() << num << ":  about to start" << std::endl;
      ctx->start();
      context->cout_prefix() << num << ":  started" << std::endl;
      bufferlist bl;
      context->io_ctx.set_notify_timeout(600);
      int r = context->io_ctx.notify2(context->prefix+oid, bl, 0, NULL);
      if (r < 0) {
	std::cerr << "r is " << r << std::endl;
	ceph_abort();
      }
      context->cout_prefix() << num << ":  notified, waiting" << std::endl;
      ctx->wait();
    }
    state_locker.lock();
    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }
    _do_read(op, 0);
    for (auto i = old_value.attrs.begin(); i != old_value.attrs.end(); ++i) {
      if (rand() % 2) {
	std::string key = i->first;
	if (rand() % 2)
	  key.push_back((rand() % 26) + 'a');
	omap_requested_keys.insert(key);
      }
    }
    if (!context->no_omap) {
      op.omap_get_vals_by_keys(omap_requested_keys, &omap_returned_values, 0);
      // NOTE: we're ignore pmore here, which assumes the OSD limit is high
      // enough for us.
      op.omap_get_keys2("", -1, &omap_keys, nullptr, nullptr);
      op.omap_get_vals2("", -1, &omap, nullptr, nullptr);
      op.omap_get_header(&header, 0);
    }
    op.getxattrs(&xattrs, 0);

    unsigned flags = 0;
    if (balance_reads)
      flags |= librados::OPERATION_BALANCE_READS;
    if (localize_reads)
      flags |= librados::OPERATION_LOCALIZE_READS;

    ceph_assert(!context->io_ctx.aio_operate(context->prefix+oid, completions[0], &op,
					flags, NULL));
    waiting_on++;
 
    // send 2 pipelined reads on the same object/snap. This can help testing
    // OSD's read behavior in some scenarios
    for (uint32_t i = 1; i < 3; ++i) {
      librados::ObjectReadOperation pipeline_op;
      _do_read(pipeline_op, i);
      ceph_assert(!context->io_ctx.aio_operate(context->prefix+oid, completions[i], &pipeline_op, 0));
      waiting_on++;
    }

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::unique_lock state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(waiting_on > 0);
    if (--waiting_on) {
      return;
    }

    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);

    int local_errors = 0;
    state_locker.unlock();

    int retval = completions[0]->get_return_value();
    for (auto it = completions.begin();
         it != completions.end(); ++it) {
      ceph_assert((*it)->is_complete());
      uint64_t version = (*it)->get_version64();
      int err = (*it)->get_return_value();
      if (err != retval) {
        std::cerr << num << ": Error: oid " << oid << " read returned different error codes: "
             << retval << " and " << err << std::endl;
	ceph_abort();
      }
      if (err) {
        if (!(err == -ENOENT && old_value.deleted())) {
          std::cerr << num << ": Error: oid " << oid << " read returned error code "
               << err << std::endl;
          ceph_abort();
        }
      } else if (version != old_value.version) {
	std::cerr << num << ": oid " << oid << " version is " << version
		  << " and expected " << old_value.version << std::endl;
	ceph_assert(version == old_value.version);
      }
    }
    if (!retval) {
      std::map<std::string, bufferlist>::iterator iter = xattrs.find("_header");
      bufferlist headerbl;
      if (iter == xattrs.end()) {
	if (old_value.has_contents()) {
	  std::cerr << num << ": Error: did not find header attr, has_contents: "
	       << old_value.has_contents()
	       << std::endl;
	  ceph_assert(!old_value.has_contents());
	}
      } else {
	headerbl = iter->second;
	xattrs.erase(iter);
      }
      if (old_value.deleted()) {
	context->cout_prefix() << num << ":  expect deleted" << std::endl;
	ceph_abort_msg("expected deleted");
      } else {
	context->cout_prefix() << num << ":  expect " << old_value.most_recent() << std::endl;
      }
      if (old_value.has_contents()) {
	ContDesc to_check;
	auto p = headerbl.cbegin();
	decode(to_check, p);
	if (to_check != old_value.most_recent()) {
	  std::cerr << num << ": oid " << oid << " found incorrect object contents " << to_check
	       << ", expected " << old_value.most_recent() << std::endl;
	  local_errors++;
	}
	       for (unsigned i = 0; i < results.size(); i++) {
	         if (is_sparse_read[i]) {
	           bool ok = old_value.check_sparse(extent_results[i], results[i], offlens[i]);
	           if (!ok) {
	             std::cerr << num << ": CORRUPTION: oid " << oid
	                       << " header claims " << to_check
	                       << " but byte content does not match" << std::endl;
	             local_errors++;
	           }
	           // Check allocation: the returned extent map must satisfy
	           // min_expected ⊆ actual ⊆ max_expected
	           const auto [sr_offset, sr_length] = offlens[i];
	           if (!context->check_sparse_extent_map(num, oid, sr_offset, sr_length,
	                                                 extent_results[i], old_value)) {
	             local_errors++;
	           }
	         } else {
	           bool ok = old_value.check(results[i], offlens[i]);
	           if (!ok) {
	             std::cerr << num << ": CORRUPTION: oid " << oid
	                       << " header claims " << to_check
	                       << " but byte content does not match" << std::endl;
	             local_errors++;
	           }

	    uint32_t checksum = 0;
	    if (checksum_retvals[i] == 0) {
	      try {
	        auto bl_it = checksums[i].cbegin();
	        uint32_t csum_count;
	        decode(csum_count, bl_it);
	        decode(checksum, bl_it);
	      } catch (const buffer::error &err) {
	        checksum_retvals[i] = -EBADMSG;
	      }
	    }
	    if (checksum_retvals[i] != 0 || checksum != results[i].crc32c(-1)) {
	      std::cerr << num << ": oid " << oid << " checksum " << checksums[i]
	           << " incorrect, expecting " << results[i].crc32c(-1)
	                  << std::endl;
	      local_errors++;
	    }
	  }
	}
	if (local_errors) ceph_abort();
      }

      // Attributes
      if (!context->no_omap) {
	if (!(old_value.header == header)) {
	  std::cerr << num << ": oid " << oid << " header does not match, old size: "
	       << old_value.header.length() << " new size " << header.length()
	       << std::endl;
	  ceph_assert(old_value.header == header);
	}
	if (omap.size() != old_value.attrs.size()) {
	  std::cerr << num << ": oid " << oid << " omap.size() is " << omap.size()
	       << " and old is " << old_value.attrs.size() << std::endl;
	  ceph_assert(omap.size() == old_value.attrs.size());
	}
	if (omap_keys.size() != old_value.attrs.size()) {
	  std::cerr << num << ": oid " << oid << " omap.size() is " << omap_keys.size()
	       << " and old is " << old_value.attrs.size() << std::endl;
	  ceph_assert(omap_keys.size() == old_value.attrs.size());
	}
      }
      if (xattrs.size() != old_value.attrs.size()) {
	std::cerr << num << ": oid " << oid << " xattrs.size() is " << xattrs.size()
		  << " and old is " << old_value.attrs.size() << std::endl;
	ceph_assert(xattrs.size() == old_value.attrs.size());
      }
      for (auto iter = old_value.attrs.begin();
	   iter != old_value.attrs.end();
	   ++iter) {
	bufferlist bl = context->attr_gen.gen_bl(
	  iter->second);
	if (!context->no_omap) {
	  std::map<std::string, bufferlist>::iterator omap_iter = omap.find(iter->first);
	  ceph_assert(omap_iter != omap.end());
	  ceph_assert(bl.length() == omap_iter->second.length());
	  bufferlist::iterator k = bl.begin();
	  for(bufferlist::iterator l = omap_iter->second.begin();
	      !k.end() && !l.end();
	      ++k, ++l) {
	    ceph_assert(*l == *k);
	  }
	}
	auto xattr_iter = xattrs.find(iter->first);
	ceph_assert(xattr_iter != xattrs.end());
	ceph_assert(bl.length() == xattr_iter->second.length());
	bufferlist::iterator k = bl.begin();
	for (bufferlist::iterator j = xattr_iter->second.begin();
	     !k.end() && !j.end();
	     ++j, ++k) {
	  ceph_assert(*j == *k);
	}
      }
      if (!context->no_omap) {
	for (std::set<std::string>::iterator i = omap_requested_keys.begin();
	     i != omap_requested_keys.end();
	     ++i) {
	  if (!omap_returned_values.count(*i))
	    ceph_assert(!old_value.attrs.count(*i));
	  if (!old_value.attrs.count(*i))
	    ceph_assert(!omap_returned_values.count(*i));
	}
	for (auto i = omap_returned_values.begin();
	     i != omap_returned_values.end();
	     ++i) {
	  ceph_assert(omap_requested_keys.count(i->first));
	  ceph_assert(omap.count(i->first));
	  ceph_assert(old_value.attrs.count(i->first));
	  ceph_assert(i->second == omap[i->first]);
	}
      }
    }

    state_locker.lock();
    context->errors += local_errors;
    for (auto it = completions.begin(); it != completions.end(); ++it) {
      (*it)->release();
    }
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "ReadOp";
  }
};

class SnapCreateOp : public TestOp {
public:
  SnapCreateOp(int n,
	       RadosTestContext *context,
	       TestOpStat *stat = 0)
    : TestOp(n, context, stat)
  {}

  void _begin() override
  {
    uint64_t snap;
    std::string snapname;

    if (context->pool_snaps) {
      std::stringstream ss;

      ss << context->prefix << "snap" << ++context->snapname_num;
      snapname = ss.str();

      int ret = context->io_ctx.snap_create(snapname.c_str());
      if (ret) {
	std::cerr << "snap_create returned " << ret << std::endl;
	ceph_abort();
      }
      ceph_assert(!context->io_ctx.snap_lookup(snapname.c_str(), &snap));

    } else {
      ceph_assert(!context->io_ctx.selfmanaged_snap_create(&snap));
    }

    std::unique_lock state_locker{context->state_lock};
    context->add_snap(snap);

    if (!context->pool_snaps) {
      std::vector<uint64_t> snapset(context->snaps.size());

      int j = 0;
      for (auto i = context->snaps.rbegin();
	   i != context->snaps.rend();
	   ++i, ++j) {
	snapset[j] = i->second;
      }

      state_locker.unlock();

      int r = context->io_ctx.selfmanaged_snap_set_write_ctx(context->seq, snapset);
      if (r) {
	std::cerr << "r is " << r << " snapset is " << snapset << " seq is " << context->seq << std::endl;
	ceph_abort();
      }
    }
  }

  std::string getType() override
  {
    return "SnapCreateOp";
  }
  bool must_quiesce_other_ops() override { return context->pool_snaps; }
};

class SnapRemoveOp : public TestOp {
public:
  int to_remove;
  SnapRemoveOp(int n, RadosTestContext *context,
	       int snap,
	       TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      to_remove(snap)
  {}

  void _begin() override
  {
    std::unique_lock state_locker{context->state_lock};
    uint64_t snap = context->snaps[to_remove];
    context->remove_snap(to_remove);

    if (context->pool_snaps) {
      std::string snapname;

      ceph_assert(!context->io_ctx.snap_get_name(snap, &snapname));
      ceph_assert(!context->io_ctx.snap_remove(snapname.c_str()));
     } else {
      ceph_assert(!context->io_ctx.selfmanaged_snap_remove(snap));

      std::vector<uint64_t> snapset(context->snaps.size());
      int j = 0;
      for (auto i = context->snaps.rbegin();
	   i != context->snaps.rend();
	   ++i, ++j) {
	snapset[j] = i->second;
      }

      int r = context->io_ctx.selfmanaged_snap_set_write_ctx(context->seq, snapset);
      if (r) {
	std::cerr << "r is " << r << " snapset is " << snapset << " seq is " << context->seq << std::endl;
	ceph_abort();
      }
    }
  }

  std::string getType() override
  {
    return "SnapRemoveOp";
  }
};

class WatchOp : public TestOp {
  std::string oid;
public:
  WatchOp(int n,
	  RadosTestContext *context,
	  const std::string &_oid,
	  TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(_oid)
  {}

  void _begin() override
  {
    std::unique_lock state_locker{context->state_lock};
    ObjectDesc contents;
    context->find_object(oid, &contents);
    if (contents.deleted()) {
      context->kick();
      return;
    }
    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    TestWatchContext *ctx = context->get_watch_context(oid);
    state_locker.unlock();
    int r;
    if (!ctx) {
      {
	std::lock_guard l{context->state_lock};
	ctx = context->watch(oid);
      }

      r = context->io_ctx.watch2(context->prefix+oid,
				 &ctx->get_handle(),
				 ctx);
    } else {
      r = context->io_ctx.unwatch2(ctx->get_handle());
      {
	std::lock_guard l{context->state_lock};
	context->unwatch(oid);
      }
    }

    if (r) {
      std::cerr << "r is " << r << std::endl;
      ceph_abort();
    }

    {
      std::lock_guard l{context->state_lock};
      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
    }
  }

  std::string getType() override
  {
    return "WatchOp";
  }
};

class RollbackOp : public TestOp {
public:
  std::string oid;
  int roll_back_to;
  librados::ObjectWriteOperation zero_write_op1;
  librados::ObjectWriteOperation zero_write_op2;
  librados::ObjectWriteOperation op;
  std::vector<librados::AioCompletion *> comps;
  std::shared_ptr<int> in_use;
  int last_finished;
  int outstanding;

  RollbackOp(int n,
	     RadosTestContext *context,
	     const std::string &_oid,
	     TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(_oid), roll_back_to(-1), 
      comps(3, NULL),
      last_finished(-1), outstanding(3)
  {}

  void _begin() override
  {
    context->state_lock.lock();
    if (context->get_watch_context(oid)) {
      // Don't rollback objects that are being watched
      context->kick();
      context->state_lock.unlock();
      done = true;
      return;
    }

    if (context->snaps.empty()) {
      context->kick();
      context->state_lock.unlock();
      done = true;
      return;
    }

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    roll_back_to = rand_choose(context->snaps)->first;
    in_use = context->snaps_in_use.lookup_or_create(
      roll_back_to,
      roll_back_to);


    context->cout_prefix() << "rollback oid " << oid << " to " << roll_back_to << std::endl;

    bool existed_before = context->object_existed_at(oid);
    bool existed_after = context->object_existed_at(oid, roll_back_to);

    context->roll_back(oid, roll_back_to);
    uint64_t snap = context->snaps[roll_back_to];

    outstanding -= (!existed_before) + (!existed_after);

    context->state_lock.unlock();

    bufferlist bl, bl2;
    zero_write_op1.append(bl);
    zero_write_op2.append(bl2);

    if (context->pool_snaps) {
      op.snap_rollback(snap);
    } else {
      op.selfmanaged_snap_rollback(snap);
    }

    if (existed_before) {
      std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
	new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
						 new TestOp::CallbackInfo(0));
      comps[0] = 
	context->rados.aio_create_completion((void*) cb_arg,
					     &write_callback);
      context->io_ctx.aio_operate(
	context->prefix+oid, comps[0], &zero_write_op1);
    }
    {
      std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
	new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
						 new TestOp::CallbackInfo(1));
      comps[1] =
	context->rados.aio_create_completion((void*) cb_arg,
					     &write_callback);
      context->io_ctx.aio_operate(
	context->prefix+oid, comps[1], &op);
    }
    if (existed_after) {
      std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
	new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
						 new TestOp::CallbackInfo(2));
      comps[2] =
	context->rados.aio_create_completion((void*) cb_arg,
					     &write_callback);
      context->io_ctx.aio_operate(
	context->prefix+oid, comps[2], &zero_write_op2);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};
    uint64_t tid = info->id;
    context->cout_prefix() << num << ":  finishing rollback tid " << tid
	 << " to " << context->prefix + oid << std::endl;
    ceph_assert((int)(info->id) > last_finished);
    last_finished = info->id;

    int r;
    if ((r = comps[last_finished]->get_return_value()) != 0) {
      std::cerr << "err " << r << std::endl;
      ceph_abort();
    }
    if (--outstanding == 0) {
      done = true;
      context->update_object_version(oid, comps[tid]->get_version64());
      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      in_use = std::shared_ptr<int>();
      context->kick();
    }
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "RollBackOp";
  }
};

class CopyFromOp : public TestOp {
public:
  std::string oid, oid_src;
  ObjectDesc src_value;
  librados::ObjectWriteOperation op;
  librados::ObjectReadOperation rd_op;
  librados::AioCompletion *comp;
  librados::AioCompletion *comp_racing_read = nullptr;
  std::shared_ptr<int> in_use;
  int snap;
  int done;
  uint64_t version;
  int r;
  CopyFromOp(int n,
	     RadosTestContext *context,
	     const std::string &oid,
	     const std::string &oid_src,
	     TestOpStat *stat)
    : TestOp(n, context, stat),
      oid(oid), oid_src(oid_src),
      comp(NULL), snap(-1), done(0), 
      version(0), r(0)
  {}

  void _begin() override
  {
    ContDesc cont;
    {
      std::lock_guard l{context->state_lock};
      cont = ContDesc(context->seq_num, context->current_snap,
		      context->seq_num, "");
      context->oid_in_use.insert(oid);
      context->oid_not_in_use.erase(oid);
      context->oid_in_use.insert(oid_src);
      context->oid_not_in_use.erase(oid_src);

      // choose source snap
      if (0 && !(rand() % 4) && !context->snaps.empty()) {
	snap = rand_choose(context->snaps)->first;
	in_use = context->snaps_in_use.lookup_or_create(snap, snap);
      } else {
	snap = -1;
      }
      context->find_object(oid_src, &src_value, snap);
      if (!src_value.deleted())
	context->update_object_full(oid, src_value);
    }

    std::string src = context->prefix+oid_src;
    op.copy_from(src.c_str(), context->io_ctx, src_value.version, 0);

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg,
						&write_callback);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op);

    // queue up a racing read, too.
    std::pair<TestOp*, TestOp::CallbackInfo*> *read_cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(1));
    comp_racing_read = context->rados.aio_create_completion((void*) read_cb_arg, &write_callback);
    rd_op.stat(NULL, NULL, NULL);
    context->io_ctx.aio_operate(context->prefix+oid, comp_racing_read, &rd_op,
				librados::OPERATION_ORDER_READS_WRITES,  // order wrt previous write/update
				NULL);

  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};

    // note that the read can (and atm will) come back before the
    // write reply, but will reflect the update and the versions will
    // match.

    if (info->id == 0) {
      // copy_from
      ceph_assert(comp->is_complete());
      context->cout_prefix() << num << ":  finishing copy_from to " << context->prefix + oid << std::endl;
      if ((r = comp->get_return_value())) {
	if (r == -ENOENT && src_value.deleted()) {
	  context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
	} else {
	  std::cerr << "Error: oid " << oid << " copy_from " << oid_src << " returned error code "
	       << r << std::endl;
	  ceph_abort();
	}
      } else {
	ceph_assert(!version || comp->get_version64() == version);
	version = comp->get_version64();
	context->update_object_version(oid, comp->get_version64());
      }
    } else if (info->id == 1) {
      // racing read
      ceph_assert(comp_racing_read->is_complete());
      context->cout_prefix() << num << ":  finishing copy_from racing read to " << context->prefix + oid << std::endl;
      if ((r = comp_racing_read->get_return_value())) {
	if (!(r == -ENOENT && src_value.deleted())) {
	  std::cerr << "Error: oid " << oid << " copy_from " << oid_src << " returned error code "
	       << r << std::endl;
	}
      } else {
	ceph_assert(comp_racing_read->get_return_value() == 0);
	ceph_assert(!version || comp_racing_read->get_version64() == version);
	version = comp_racing_read->get_version64();
      }
    }
    if (++done == 2) {
      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      context->oid_in_use.erase(oid_src);
      context->oid_not_in_use.insert(oid_src);
      context->kick();
    }
  }

  bool finished() override
  {
    return done == 2;
  }

  std::string getType() override
  {
    return "CopyFromOp";
  }
};

class ChunkReadOp : public TestOp {
public:
  std::vector<librados::AioCompletion *> completions;
  librados::ObjectReadOperation op;
  std::string oid;
  ObjectDesc old_value;
  ObjectDesc tgt_value;
  int snap;
  bool balance_reads;
  bool localize_reads;

  std::shared_ptr<int> in_use;

  std::vector<bufferlist> results;
  std::vector<int> retvals;
  std::vector<bool> is_sparse_read;
  uint64_t waiting_on;

  std::vector<bufferlist> checksums;
  std::vector<int> checksum_retvals;
  uint32_t offset = 0;
  uint32_t length = 0;
  std::string tgt_oid;
  std::string tgt_pool_name;
  uint32_t tgt_offset = 0;

  ChunkReadOp(int n,
	 RadosTestContext *context,
	 const std::string &oid,
	 const std::string &tgt_pool_name,
	 bool balance_reads,
	 bool localize_reads,
	 TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      completions(2),
      oid(oid),
      snap(0),
      balance_reads(balance_reads),
      localize_reads(localize_reads),
      results(2),
      retvals(2),
      waiting_on(0),
      checksums(2),
      checksum_retvals(2),
      tgt_pool_name(tgt_pool_name)
  {}

  void _do_read(librados::ObjectReadOperation& read_op, uint32_t offset, uint32_t length, int index) {
    context->cout_prefix() << __func__ << ":" << __LINE__ << std::endl;
    read_op.read(offset,
		 length,
		 &results[index],
		 &retvals[index]);
    if (index != 0) {
      bufferlist init_value_bl;
      encode(static_cast<uint32_t>(-1), init_value_bl);
      read_op.checksum(LIBRADOS_CHECKSUM_TYPE_CRC32C, init_value_bl, offset, length,
		       0, &checksums[index], &checksum_retvals[index]);
    }

  }

  void _begin() override
  {
    context->state_lock.lock();
    context->cout_prefix() << num << ": chunk read oid " << oid << " snap " << snap << std::endl;
    done = 0;
    for (uint32_t i = 0; i < 2; i++) {
      completions[i] = context->rados.aio_create_completion((void *) this, &read_callback);
    }

    context->find_object(oid, &old_value);

    if (old_value.chunk_info.size() == 0) {
      context->cout_prefix() << ":  no chunks" << std::endl;
      context->kick();
      context->state_lock.unlock();
      done = true;
      return;
    }

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    if (old_value.deleted()) {
      context->cout_prefix() << num << ":  expect deleted" << std::endl;
    } else {
      context->cout_prefix() << num << ":  expect " << old_value.most_recent() << std::endl;
    }

    int rand_index = rand() % old_value.chunk_info.size();
    auto iter = old_value.chunk_info.begin();
    for (int i = 0; i < rand_index; i++) {
      iter++;
    }
    offset = iter->first;
    offset += (rand() % iter->second.length)/2;
    uint32_t t_length = rand() % iter->second.length;
    while (t_length + offset > iter->first + iter->second.length) {
      t_length = rand() % iter->second.length;
    }
    length = t_length;
    tgt_offset = iter->second.offset + offset - iter->first;
    tgt_oid = iter->second.oid;

    context->cout_prefix() << num << ": ori offset " << iter->first << " req offset " << offset
	      << " ori length " << iter->second.length << " req length " << length
	      << " ori tgt_offset " << iter->second.offset << " req tgt_offset " << tgt_offset 
	      << " tgt_oid " << tgt_oid << std::endl;

    TestWatchContext *ctx = context->get_watch_context(oid);
    context->state_lock.unlock();
    if (ctx) {
      ceph_assert(old_value.exists);
      TestAlarm alarm;
      std::cerr << num << ":  about to start" << std::endl;
      ctx->start();
      std::cerr << num << ":  started" << std::endl;
      bufferlist bl;
      context->io_ctx.set_notify_timeout(600);
      int r = context->io_ctx.notify2(context->prefix+oid, bl, 0, NULL);
      if (r < 0) {
	std::cerr << "r is " << r << std::endl;
	ceph_abort();
      }
      std::cerr << num << ":  notified, waiting" << std::endl;
      ctx->wait();
    }
    std::lock_guard state_locker{context->state_lock};

    _do_read(op, offset, length, 0);

    unsigned flags = 0;
    if (balance_reads)
      flags |= librados::OPERATION_BALANCE_READS;
    if (localize_reads)
      flags |= librados::OPERATION_LOCALIZE_READS;

    ceph_assert(!context->io_ctx.aio_operate(context->prefix+oid, completions[0], &op,
					flags, NULL));
    waiting_on++;

    _do_read(op, tgt_offset, length, 1);
    ceph_assert(!context->io_ctx.aio_operate(context->prefix+tgt_oid, completions[1], &op,
					flags, NULL));

    waiting_on++;
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};
    ceph_assert(!done);
    ceph_assert(waiting_on > 0);
    if (--waiting_on) {
      return;
    }

    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    int retval = completions[0]->get_return_value();
    context->cout_prefix() << ":  finish!! ret: " << retval << std::endl;
    context->find_object(tgt_oid, &tgt_value);

    for (int i = 0; i < 2; i++) {
      ceph_assert(completions[i]->is_complete()); 
      int err = completions[i]->get_return_value();
      if (err != retval) {
        std::cerr << num << ": Error: oid " << oid << " read returned different error codes: "
             << retval << " and " << err << std::endl;
	ceph_abort();
      }
      if (err) {
        if (!(err == -ENOENT && old_value.deleted())) {
          std::cerr << num << ": Error: oid " << oid << " read returned error code "
               << err << std::endl;
          ceph_abort();
        }
      }
    }

    if (!retval) {
      if (old_value.deleted()) {
	context->cout_prefix() << num << ":  expect deleted" << std::endl;
	ceph_abort_msg("expected deleted");
      } else {
	context->cout_prefix() << num << ":  expect " << old_value.most_recent() << std::endl;
      }
      if (tgt_value.has_contents()) {
	uint32_t checksum[2] = {0};
	if (checksum_retvals[1] == 0) {
	  try {
	    auto bl_it = checksums[1].cbegin();
	    uint32_t csum_count;
	    decode(csum_count, bl_it);
	    decode(checksum[1], bl_it);
	  } catch (const buffer::error &err) {
	    checksum_retvals[1] = -EBADMSG;
	  }
	}
    
	if (checksum_retvals[1] != 0) {
	  std::cerr << num << ": oid " << oid << " checksum retvals " << checksums[0]
	       << " error " << std::endl;
	  context->errors++;
	}

	checksum[0] = results[0].crc32c(-1);
      
	if (checksum[0] != checksum[1]) {
	  std::cerr << num << ": oid " << oid << " checksum src " << checksum[0]
	       << " chunksum tgt " << checksum[1] << " incorrect, expecting " 
	       << results[0].crc32c(-1)
	       << std::endl;
	  context->errors++;
	}
	if (context->errors) ceph_abort();
      }
    }
    for (auto it = completions.begin(); it != completions.end(); ++it) {
      (*it)->release();
    }
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "ChunkReadOp";
  }
};

class CopyOp : public TestOp {
public:
  std::string oid, oid_src, tgt_pool_name;
  librados::ObjectWriteOperation op;
  librados::ObjectReadOperation rd_op;
  librados::AioCompletion *comp;
  ObjectDesc src_value, tgt_value;
  int done;
  int r;
  CopyOp(int n,
	   RadosTestContext *context,
	   const std::string &oid_src,
	   const std::string &oid,
	   const std::string &tgt_pool_name,
	   TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(oid), oid_src(oid_src), tgt_pool_name(tgt_pool_name),
      comp(NULL), done(0), r(0) 
  {}

  void _begin() override
  {
    std::lock_guard l{context->state_lock};
    context->oid_in_use.insert(oid_src);
    context->oid_not_in_use.erase(oid_src);

    std::string src = context->prefix+oid_src;
    context->find_object(oid_src, &src_value); 
    op.copy_from(src.c_str(), context->io_ctx, src_value.version, 0);

    context->cout_prefix() << "copy op oid " << oid_src << " to " << oid << " tgt_pool_name " << tgt_pool_name <<  std::endl;

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg, &write_callback);
    if (tgt_pool_name == context->low_tier_pool_name) {
      context->low_tier_io_ctx.aio_operate(context->prefix+oid, comp, &op);
    } else {
      context->io_ctx.aio_operate(context->prefix+oid, comp, &op);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};

    if (info->id == 0) {
      ceph_assert(comp->is_complete());
      context->cout_prefix() << num << ":  finishing copy op to oid " << oid << std::endl;
      if ((r = comp->get_return_value())) {
	std::cerr << "Error: oid " << oid << " write returned error code "
		  << r << std::endl;
	ceph_abort();
      }
    }

    if (++done == 1) {
      context->oid_in_use.erase(oid_src);
      context->oid_not_in_use.insert(oid_src);
      context->kick();
    }
  }

  bool finished() override
  {
    return done == 1;
  }

  std::string getType() override
  {
    return "CopyOp";
  }
};

class SetChunkOp : public TestOp {
public:
  std::string oid, oid_tgt;
  ObjectDesc src_value, tgt_value;
  librados::ObjectReadOperation op;
  librados::AioCompletion *comp;
  int done;
  int r;
  uint64_t offset;
  uint32_t length;
  uint32_t tgt_offset;
  int snap;
  std::shared_ptr<int> in_use;
  SetChunkOp(int n,
	     RadosTestContext *context,
	     const std::string &oid,
	     const std::string &oid_tgt,
	     TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(oid), oid_tgt(oid_tgt),
      comp(NULL), done(0), 
      r(0), offset(0), length(0), 
      tgt_offset(0),
      snap(0)
  {}

  std::pair<uint64_t, uint64_t> get_rand_off_len(uint32_t max_len) {
    std::pair<uint64_t, uint64_t> r (0, 0);
    r.first = rand() % max_len;
    r.second = rand() % max_len;
    r.first = r.first - (r.first % 512);
    r.second = r.second - (r.second % 512);

    while (r.first + r.second > max_len || r.second == 0) {
      r.first = rand() % max_len;
      r.second = rand() % max_len;
      r.first = r.first - (r.first % 512);
      r.second = r.second - (r.second % 512);
    }
    return r;
  }

  void _begin() override
  {
    std::lock_guard l{context->state_lock};
    if (!(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }
    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    context->find_object(oid, &src_value, snap); 
    context->find_object(oid_tgt, &tgt_value);

    uint32_t max_len = 0;
    if (src_value.deleted()) {
      /* just random length to check ENOENT */
      max_len = context->max_size;
    } else {
      max_len = src_value.most_recent_gen()->get_length(src_value.most_recent());
    }
    std::pair<uint64_t, uint64_t> off_len; // first: offset, second: length
    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
      off_len = get_rand_off_len(max_len);
    } else if (src_value.version != 0 && !src_value.deleted()) {
      op.assert_version(src_value.version);
      off_len = get_rand_off_len(max_len);
    } else if (src_value.deleted()) {
      off_len.first = 0;
      off_len.second = max_len;
    }
    offset = off_len.first;
    length = off_len.second;
    tgt_offset = offset;

    std::string target_oid;
    if (!src_value.deleted() && oid_tgt.empty()) {
      bufferlist bl;
      int r = context->io_ctx.read(context->prefix+oid, bl, length, offset);
      ceph_assert(r > 0);
      std::string fp_oid = ceph::crypto::digest<ceph::crypto::SHA256>(bl).to_str();
      r = context->low_tier_io_ctx.write(fp_oid, bl, bl.length(), 0);
      ceph_assert(r == 0);
      target_oid = fp_oid;
      tgt_offset = 0;
    } else {
      target_oid = context->prefix+oid_tgt;
    }

    context->cout_prefix() << num << ": " << "set_chunk oid " << oid << " offset: " << offset
	  << " length: " << length <<  " target oid " << target_oid
	  << " offset: " << tgt_offset << " snap " << snap << std::endl;

    op.set_chunk(offset, length, context->low_tier_io_ctx, 
		 target_oid, tgt_offset, CEPH_OSD_OP_FLAG_WITH_REFERENCE);

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg,
						&write_callback);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op,
				librados::OPERATION_ORDER_READS_WRITES, NULL);
    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};

    if (info->id == 0) {
      ceph_assert(comp->is_complete());
      context->cout_prefix() << num << ":  finishing set_chunk to oid " << oid << std::endl;
      if ((r = comp->get_return_value())) {
	if (r == -ENOENT && src_value.deleted()) {
	  context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
	} else if (r == -ENOENT && context->oid_set_chunk_tgt_pool.find(oid_tgt) != 
		  context->oid_set_chunk_tgt_pool.end()) {
	  context->cout_prefix() << num << ": get expected ENOENT tgt oid " << oid_tgt << std::endl;
	} else if (r == -ERANGE && src_value.deleted()) {
	  context->cout_prefix() << num << ":  got expected ERANGE (src dne)" << std::endl;
	} else if (r == -EOPNOTSUPP) {
	  context->cout_prefix() << "Range is overlapped: oid " << oid << " set_chunk " << oid_tgt << " returned error code "
		<< r << " offset: " << offset << " length: " << length <<  std::endl;
	  context->update_object_version(oid, comp->get_version64());
	} else {
	  std::cerr << "Error: oid " << oid << " set_chunk " << oid_tgt << " returned error code "
	       << r << std::endl;
	  ceph_abort();
	}
      } else {
	if (snap == -1) {
	  ChunkDesc info {tgt_offset, length, oid_tgt};
	  context->update_object_chunk_target(oid, offset, info);
	  context->update_object_version(oid, comp->get_version64());
	}
      }
    }

    if (++done == 1) {
      context->oid_set_chunk_tgt_pool.insert(oid_tgt);
      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      context->kick();
    }
  }

  bool finished() override
  {
    return done == 1;
  }

  std::string getType() override
  {
    return "SetChunkOp";
  }
};

class SetRedirectOp : public TestOp {
public:
  std::string oid, oid_tgt, tgt_pool_name;
  ObjectDesc src_value, tgt_value;
  librados::ObjectWriteOperation op;
  librados::ObjectReadOperation rd_op;
  librados::AioCompletion *comp;
  std::shared_ptr<int> in_use;
  int done;
  int r;
  SetRedirectOp(int n,
	     RadosTestContext *context,
	     const std::string &oid,
	     const std::string &oid_tgt,
	     const std::string &tgt_pool_name,
	     TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      oid(oid), oid_tgt(oid_tgt), tgt_pool_name(tgt_pool_name),
      comp(NULL), done(0), 
      r(0)
  {}

  void _begin() override
  {
    std::lock_guard l{context->state_lock};
    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    context->oid_redirect_in_use.insert(oid_tgt);
    context->oid_redirect_not_in_use.erase(oid_tgt);

    if (tgt_pool_name.empty()) ceph_abort();

    context->find_object(oid, &src_value); 
    if(!context->redirect_objs[oid].empty()) {
      /* copy_from oid --> oid_tgt */
      comp = context->rados.aio_create_completion();
      std::string src = context->prefix+oid;
      op.copy_from(src.c_str(), context->io_ctx, src_value.version, 0);
      context->low_tier_io_ctx.aio_operate(context->prefix+oid_tgt, comp, &op,
					   librados::OPERATION_ORDER_READS_WRITES);
      comp->wait_for_complete();
      if ((r = comp->get_return_value())) {
	std::cerr << "Error: oid " << oid << " copy_from " << oid_tgt << " returned error code "
		  << r << std::endl;
	ceph_abort();
      }
      comp->release();

      /* unset redirect target */
      comp = context->rados.aio_create_completion();
      bool present = !src_value.deleted();
      op.unset_manifest();
      context->io_ctx.aio_operate(context->prefix+oid, comp, &op,
				  librados::OPERATION_ORDER_READS_WRITES |
				  librados::OPERATION_IGNORE_REDIRECT);
      comp->wait_for_complete();
      if ((r = comp->get_return_value())) {
	if (!(r == -ENOENT && !present) && r != -EOPNOTSUPP) {
	  std::cerr << "r is " << r << " while deleting " << oid << " and present is " << present << std::endl;
	  ceph_abort();
	}
      }
      comp->release();

      context->oid_redirect_not_in_use.insert(context->redirect_objs[oid]);
      context->oid_redirect_in_use.erase(context->redirect_objs[oid]);
    }

    comp = context->rados.aio_create_completion();
    rd_op.stat(NULL, NULL, NULL);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &rd_op,
     			  librados::OPERATION_ORDER_READS_WRITES |
     			  librados::OPERATION_IGNORE_REDIRECT,
     			  NULL);
    comp->wait_for_complete();
    if ((r = comp->get_return_value()) && !src_value.deleted()) {
      std::cerr << "Error: oid " << oid << " stat returned error code "
	   << r << std::endl;
      ceph_abort();
    }
    context->update_object_version(oid, comp->get_version64());
    comp->release();

    comp = context->rados.aio_create_completion();
    rd_op.stat(NULL, NULL, NULL);
    context->low_tier_io_ctx.aio_operate(context->prefix+oid_tgt, comp, &rd_op,
     			  librados::OPERATION_ORDER_READS_WRITES |
     			  librados::OPERATION_IGNORE_REDIRECT,
     			  NULL);
    comp->wait_for_complete();
    if ((r = comp->get_return_value())) {
      std::cerr << "Error: oid " << oid_tgt << " stat returned error code "
	   << r << std::endl;
      ceph_abort();
    }
    uint64_t tgt_version = comp->get_version64();
    comp->release();
    
    
    context->find_object(oid, &src_value); 

    if (src_value.version != 0 && !src_value.deleted())
      op.assert_version(src_value.version);
    op.set_redirect(context->prefix+oid_tgt, context->low_tier_io_ctx, tgt_version);

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp = context->rados.aio_create_completion((void*) cb_arg, &write_callback);
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op,
				librados::OPERATION_ORDER_READS_WRITES);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};

    if (info->id == 0) {
      ceph_assert(comp->is_complete());
      context->cout_prefix() << num << ":  finishing set_redirect to oid " << oid << std::endl;
      if ((r = comp->get_return_value())) {
	if (r == -ENOENT && src_value.deleted()) {
	  context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
	} else {
	  std::cerr << "Error: oid " << oid << " set_redirect " << oid_tgt << " returned error code "
	       << r << std::endl;
	  ceph_abort();
	}
      } else {
	context->update_object_redirect_target(oid, oid_tgt);
	context->update_object_version(oid, comp->get_version64());
      }
    }

    if (++done == 1) {
      context->oid_in_use.erase(oid);
      context->oid_not_in_use.insert(oid);
      context->kick();
    }
  }

  bool finished() override
  {
    return done == 1;
  }

  std::string getType() override
  {
    return "SetRedirectOp";
  }
};

class UnsetRedirectOp : public TestOp {
public:
  std::string oid;
  librados::ObjectWriteOperation op;
  librados::AioCompletion *comp = nullptr;

  UnsetRedirectOp(int n,
	   RadosTestContext *context,
	   const std::string &oid,
	   TestOpStat *stat = 0)
    : TestOp(n, context, stat), oid(oid)
  {}

  void _begin() override
  {
    std::unique_lock state_locker{context->state_lock};
    if (context->get_watch_context(oid)) {
      // Don't unset redirect on watched objects
      context->kick();
      return;
    }

    ObjectDesc contents;
    context->find_object(oid, &contents);
    bool present = !contents.deleted();

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    context->seq_num++;

    context->remove_object(oid);

    state_locker.unlock();

    comp = context->rados.aio_create_completion();
    op.remove();
    context->io_ctx.aio_operate(context->prefix+oid, comp, &op,
				librados::OPERATION_ORDER_READS_WRITES |
				librados::OPERATION_IGNORE_REDIRECT);
    comp->wait_for_complete();
    int r = comp->get_return_value();
    if (r && !(r == -ENOENT && !present)) {
      std::cerr << "r is " << r << " while deleting " << oid << " and present is " << present << std::endl;
      ceph_abort();
    }
    state_locker.lock();
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    if(!context->redirect_objs[oid].empty()) {
      context->oid_redirect_not_in_use.insert(context->redirect_objs[oid]);
      context->oid_redirect_in_use.erase(context->redirect_objs[oid]);
      context->update_object_redirect_target(oid, {});
    }
    context->kick();
  }

  std::string getType() override
  {
    return "UnsetRedirectOp";
  }
};

class TierPromoteOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectWriteOperation op;
  std::string oid;
  std::shared_ptr<int> in_use;
  ObjectDesc src_value;

  TierPromoteOp(int n,
	       RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    context->find_object(oid, &src_value); 

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);
    context->state_lock.unlock();

    op.tier_promote();
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op);
    ceph_assert(!r);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard l{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());

    ObjectDesc oid_value;
    context->find_object(oid, &oid_value);
    int r = completion->get_return_value();
    context->cout_prefix() << num << ":  got " << cpp_strerror(r) << std::endl;
    if (r == 0) {
      // sucess
    } else if (r == -ENOENT && src_value.deleted()) {
      context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
    } else {
      ceph_abort_msg("shouldn't happen");
    }
    context->update_object_version(oid, completion->get_version64());
    context->find_object(oid, &oid_value);
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "TierPromoteOp";
  }
};

class TierFlushOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  std::shared_ptr<int> in_use;
  int snap;
  ObjectDesc src_value;


  TierFlushOp(int n,
	       RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid),
      snap(-1)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    if (0 && !(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }

    context->cout_prefix() << num << ": tier_flush oid " << oid << " snap " << snap << std::endl;

    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }

    context->find_object(oid, &src_value, snap); 

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg, 
						      &write_callback);
    context->state_lock.unlock();

    op.tier_flush();
    unsigned flags = librados::OPERATION_IGNORE_CACHE;
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, flags, NULL);
    ceph_assert(!r);

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    context->state_lock.lock();
    ceph_assert(!done);
    ceph_assert(completion->is_complete());

    int r = completion->get_return_value();
    context->cout_prefix() << num << ":  got " << cpp_strerror(r) << std::endl;

    if (r == 0) {
      // sucess
      context->update_object_tier_flushed(oid, snap);
      context->update_object_version(oid, completion->get_version64(), snap);
    } else if (r == -EBUSY) {
      // could fail if snap is not oldest
      ceph_assert(!context->check_oldest_snap_flushed(oid, snap)); 
    } else if (r == -ENOENT) {
      // could fail if object is removed
      if (src_value.deleted()) {
	context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
      } else {
	if (context->has_snapshot(oid)) {
	  context->cout_prefix() << num << ":  got expected ENOENT \
	    -- adjacent snapshot might not be recovered yet" << std::endl;
	} else {
	  std::cerr << num << ": got unexpected ENOENT" << std::endl;
	  ceph_abort();
	}
      }
    } else {
      if (r != -ENOENT && src_value.deleted()) {
	std::cerr << num << ": src dne, but r is not ENOENT" << std::endl;
      }
      ceph_abort_msg("shouldn't happen");
    }
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
    context->state_lock.unlock();
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "TierFlushOp";
  }
};

class TierEvictOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  std::shared_ptr<int> in_use;
  int snap;
  ObjectDesc src_value;

  TierEvictOp(int n,
	       RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid),
      snap(-1)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    if (0 && !(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }

    context->cout_prefix() << num << ": tier_evict oid " << oid << " snap " << snap << std::endl;

    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }

    context->find_object(oid, &src_value, snap); 

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);
    context->state_lock.unlock();

    op.cache_evict();
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, librados::OPERATION_IGNORE_CACHE,
					NULL);
    ceph_assert(!r);

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());

    int r = completion->get_return_value();
    context->cout_prefix() << num << ":  got " << cpp_strerror(r) << std::endl;
    if (r == 0) {
      // ok
    } else if (r == -EINVAL) {
      // modifying manifest object makes existing chunk_map clear
      // as a result, the modified object is no longer manifest object 
      // this casues to return -EINVAL
    } else if (r == -ENOENT) {
      // could fail if object is removed
      if (src_value.deleted()) {
	context->cout_prefix() << num << ":  got expected ENOENT (src dne)" << std::endl;
      } else {
	std::cerr << num << ": got unexpected ENOENT" << std::endl;
	ceph_abort();
      }
    } else {
      if (r != -ENOENT && src_value.deleted()) {
	std::cerr << num << ": src dne, but r is not ENOENT" << std::endl;
      }
      ceph_abort_msg("shouldn't happen");
    }
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "TierEvictOp";
  }
};

class HitSetListOp : public TestOp {
  librados::AioCompletion *comp1, *comp2;
  uint32_t hash;
  std::list< std::pair<time_t, time_t> > ls;
  bufferlist bl;

public:
  HitSetListOp(int n,
	       RadosTestContext *context,
	       uint32_t hash,
	       TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      comp1(NULL), comp2(NULL),
      hash(hash)
  {}

  void _begin() override
  {
    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    comp1 = context->rados.aio_create_completion((void*) cb_arg,
						 &write_callback);
    int r = context->io_ctx.hit_set_list(hash, comp1, &ls);
    ceph_assert(r == 0);
  }

  void _finish(CallbackInfo *info) override {
    std::lock_guard l{context->state_lock};
    if (!comp2) {
      if (ls.empty()) {
	std::cerr << num << ": no hitsets" << std::endl;
	done = true;
      } else {
	std::cerr << num << ": hitsets are " << ls << std::endl;
	int r = rand() % ls.size();
	auto p = ls.begin();
	while (r--)
	  ++p;
	auto cb_arg = new std::pair<TestOp*, TestOp::CallbackInfo*>(
	  this, new TestOp::CallbackInfo(0));
	comp2 = context->rados.aio_create_completion((void*) cb_arg, &write_callback);
	r = context->io_ctx.hit_set_get(hash, comp2, p->second, &bl);
	ceph_assert(r == 0);
      }
    } else {
      int r = comp2->get_return_value();
      if (r == 0) {
	HitSet hitset;
	auto p = bl.cbegin();
	decode(hitset, p);
	context->cout_prefix() << num << ": got hitset of type " << hitset.get_type_name()
		  << " size " << bl.length()
		  << std::endl;
      } else {
	// FIXME: we could verify that we did in fact race with a trim...
	ceph_assert(r == -ENOENT);
      }
      done = true;
    }

    context->kick();
  }

  bool finished() override {
    return done;
  }

  std::string getType() override {
    return "HitSetListOp";
  }
};

class UndirtyOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectWriteOperation op;
  std::string oid;

  UndirtyOp(int n,
	    RadosTestContext *context,
	    const std::string &oid,
	    TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid)
  {}

  void _begin() override
  {
    context->state_lock.lock();
    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    context->update_object_undirty(oid);
    context->state_lock.unlock();

    op.undirty();
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, 0);
    ceph_assert(!r);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->update_object_version(oid, completion->get_version64());
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "UndirtyOp";
  }
};

class IsDirtyOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  bool dirty;
  ObjectDesc old_value;
  int snap = 0;
  std::shared_ptr<int> in_use;

  IsDirtyOp(int n,
	    RadosTestContext *context,
	    const std::string &oid,
	    TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid),
      dirty(false)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    if (!(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }
    context->cout_prefix() << num << ": is_dirty oid " << oid << " snap " << snap
	      << std::endl;

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);
    context->state_lock.unlock();

    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }

    op.is_dirty(&dirty, NULL);
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, 0);
    ceph_assert(!r);

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);

    ceph_assert(context->find_object(oid, &old_value, snap));

    int r = completion->get_return_value();
    if (r == 0) {
      context->cout_prefix() << num << ":  " << (dirty ? "dirty" : "clean") << std::endl;
      ceph_assert(!old_value.deleted());
      ceph_assert(dirty == old_value.dirty);
    } else {
      context->cout_prefix() << num << ":  got " << r << std::endl;
      ceph_assert(r == -ENOENT);
      ceph_assert(old_value.deleted());
    }
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "IsDirtyOp";
  }
};



class CacheFlushOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  bool blocking;
  int snap;
  bool can_fail;
  std::shared_ptr<int> in_use;

  CacheFlushOp(int n,
	       RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat,
	       bool b)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid),
      blocking(b),
      snap(0),
      can_fail(false)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    if (!(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }
    // not being particularly specific here about knowing which
    // flushes are on the oldest clean snap and which ones are not.
    can_fail = !blocking || !context->snaps.empty();
    // FIXME: we could fail if we've ever removed a snap due to
    // the async snap trimming.
    can_fail = true;
    context->cout_prefix() << num << ": " << (blocking ? "cache_flush" : "cache_try_flush")
	 << " oid " << oid << " snap " << snap << std::endl;

    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);
    context->oid_flushing.insert(oid);
    context->oid_not_flushing.erase(oid);
    context->state_lock.unlock();

    unsigned flags = librados::OPERATION_IGNORE_CACHE;
    if (blocking) {
      op.cache_flush();
    } else {
      op.cache_try_flush();
      flags = librados::OPERATION_SKIPRWLOCKS;
    }
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, flags, NULL);
    ceph_assert(!r);

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());
    context->oid_flushing.erase(oid);
    context->oid_not_flushing.insert(oid);
    int r = completion->get_return_value();
    context->cout_prefix() << num << ":  got " << cpp_strerror(r) << std::endl;
    if (r == 0) {
      context->update_object_version(oid, 0, snap);
    } else if (r == -EBUSY) {
      ceph_assert(can_fail);
    } else if (r == -EINVAL) {
      // caching not enabled?
    } else if (r == -ENOENT) {
      // may have raced with a remove?
    } else {
      ceph_abort_msg("shouldn't happen");
    }
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "CacheFlushOp";
  }
};

class CacheEvictOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  std::shared_ptr<int> in_use;

  CacheEvictOp(int n,
	       RadosTestContext *context,
	       const std::string &oid,
	       TestOpStat *stat)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid)
  {}

  void _begin() override
  {
    context->state_lock.lock();

    int snap;
    if (!(rand() % 4) && !context->snaps.empty()) {
      snap = rand_choose(context->snaps)->first;
      in_use = context->snaps_in_use.lookup_or_create(snap, snap);
    } else {
      snap = -1;
    }
    context->cout_prefix() << num << ": cache_evict oid " << oid << " snap " << snap << std::endl;

    if (snap >= 0) {
      context->io_ctx.snap_set_read(context->snaps[snap]);
    }

    std::pair<TestOp*, TestOp::CallbackInfo*> *cb_arg =
      new std::pair<TestOp*, TestOp::CallbackInfo*>(this,
					       new TestOp::CallbackInfo(0));
    completion = context->rados.aio_create_completion((void *) cb_arg,
						      &write_callback);
    context->state_lock.unlock();

    op.cache_evict();
    int r = context->io_ctx.aio_operate(context->prefix+oid, completion,
					&op, librados::OPERATION_IGNORE_CACHE,
					NULL);
    ceph_assert(!r);

    if (snap >= 0) {
      context->io_ctx.snap_set_read(0);
    }
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());

    int r = completion->get_return_value();
    context->cout_prefix() << num << ":  got " << cpp_strerror(r) << std::endl;
    if (r == 0) {
      // yay!
    } else if (r == -EBUSY) {
      // raced with something that dirtied the object
    } else if (r == -EINVAL) {
      // caching not enabled?
    } else if (r == -ENOENT) {
      // may have raced with a remove?
    } else {
      ceph_abort_msg("shouldn't happen");
    }
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "CacheEvictOp";
  }
};


class MapextOp : public TestOp {
public:
  librados::AioCompletion *completion;
  librados::ObjectReadOperation op;
  std::string oid;
  ObjectDesc old_value;
  uint64_t offset;
  uint64_t length;
  std::map<uint64_t, uint64_t> result;
  bufferlist result_bl;
  int retval;

  MapextOp(int n,
           RadosTestContext *context,
           const std::string &oid,
           TestOpStat *stat = 0)
    : TestOp(n, context, stat),
      completion(NULL),
      oid(oid),
      offset(0),
      length(0),
      retval(0)
  {}

  void _begin() override
  {
    std::lock_guard state_locker{context->state_lock};

    context->find_object(oid, &old_value);
    if (old_value.deleted() || !old_value.has_contents()) {
      done = true;
      context->kick();
      return;
    }

    uint64_t obj_size =
      old_value.most_recent_gen()->get_length(old_value.most_recent());
    if (obj_size == 0) {
      done = true;
      context->kick();
      return;
    }

    offset = rand() % obj_size;
    length = (rand() % (obj_size - offset)) + 1;

    context->cout_prefix() << num << ": mapext oid " << oid
      << " [" << offset << ", " << offset + length << ")" << std::endl;

    context->oid_in_use.insert(oid);
    context->oid_not_in_use.erase(oid);

    completion = context->rados.aio_create_completion(
      (void*) this, &read_callback);

    op.mapext(offset, length, &result, &retval);
    context->io_ctx.aio_operate(context->prefix + oid, completion, &op, &result_bl);
  }

  void _finish(CallbackInfo *info) override
  {
    std::lock_guard state_locker{context->state_lock};
    ceph_assert(!done);
    ceph_assert(completion->is_complete());

    int r = completion->get_return_value();
    if (r < 0) {
      if (!(r == -ENOENT && old_value.deleted())) {
        std::cerr << num << ": Error: oid " << oid
                  << " mapext returned error code " << r << std::endl;
        ceph_abort();
      }
    } else {
      if (!context->check_sparse_extent_map(num, oid, offset, length,
                                            result, old_value)) {
        context->errors++;
        ceph_abort();
      }
    }

    completion->release();
    completion = nullptr;
    context->oid_in_use.erase(oid);
    context->oid_not_in_use.insert(oid);
    context->kick();
    done = true;
  }

  bool finished() override
  {
    return done;
  }

  std::string getType() override
  {
    return "MapextOp";
  }
};


#endif
