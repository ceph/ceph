// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <iostream>
#include <lmdb.h>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <tuple>
#include <unordered_map>
#include <vector>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <mutex>
#include <shared_mutex>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <exception>
#include <functional>
#include <iterator>
#include <list>
#include <thread>
#include <filesystem>
#include <boost/container/flat_map.hpp>
#include <boost/intrusive/avl_set.hpp>
#include "include/function2.hpp"
#include "common/ceph_time.h"
#include "common/errno.h"
#include "common/dout.h"
#include "common/Thread.h"
#include "common/cohort_lru.h"
#include "include/scope_guard.h"
#include "lmdb-safe.hh"
#include "zpp_bits.h"
#include "notify.h"
#include <stdint.h>
#include <time.h> // struct timespec
#include <xxhash.h>

#include "rgw_common.h"
#include "rgw_sal.h"

#include "fmt/format.h"

/* BucketCache — LMDB-backed listing cache for POSIX/NSFS buckets
 *
 * Three resource lifecycles must stay in sync:
 *
 *   1. LRU entries (BucketCacheEntry, managed by cohort::lru::LRU)
 *      Bounded by lane_hiwat per lane.  Entries cycle between the
 *      active list (in-flight request holds a ref) and the q list
 *      (idle, eligible for eviction).
 *
 *   2. AVL tree nodes (TreeX, the lookup index)
 *      One per live LRU entry.  Removed when the entry is reclaimed
 *      or deleted via the hiwat discard path.
 *
 *   3. LMDB DBI handles (per-partition, bounded by max_dbs_per_partition)
 *      Each bucket's listing is stored in a named LMDB database,
 *      accessed through a DBI handle.  Handles are permanent —
 *      mdb_dbi_close() is unsafe with concurrent readers, so we
 *      never call it.  The only way to reuse a slot is:
 *        a. mdb_drop(dbi, 0) — clears data, keeps handle valid
 *        b. recycle_dbi()    — moves handle to the free pool
 *        c. get_dbi()        — reuses from the free pool on the
 *                              next bucket needing a handle
 *      A recycled handle still points to its original named database
 *      in LMDB, but data is accessed through the handle (not the
 *      name), so the name mismatch is harmless as long as all
 *      lookups go through dbi_map.
 *
 * Eviction paths (both must recycle DBIs):
 *
 *   - evict_block() → reclaim(): triggered by lru.insert() when a
 *     lane exceeds hiwat.  Runs with the lane lock DROPPED (safe for
 *     LMDB I/O).  Recycles via mdb_drop + recycle_dbi in reclaim().
 *
 *   - unref() hiwat discard: triggered when an entry returns to the
 *     q list and q.size() > lane_hiwat.  The LRU tail entry is
 *     deleted directly.  Recycles via lru_cleanup() (called before
 *     delete, outside the lane lock).
 *
 * NOTE: cohort_lru.h is also used by rgw_file.h (RGWFileHandle).
 * Changes to eviction semantics should be reviewed for impact there.
 */

#define NDEBUG 1
#if defined(BOOST_ASIO_HAS_CO_AWAIT)
#include <boost/redis/config.hpp>
using boost::redis::config;
#endif

#define dout_subsys ceph_subsys_rgw
namespace file::listing {

namespace bi = boost::intrusive;
namespace sf = std::filesystem;

typedef bi::link_mode<bi::safe_link> link_mode; /* XXX normal */
typedef bi::avl_set_member_hook<link_mode> member_hook_t;

/* Revalidation:  a listing checks the tree as it walks, so that what a
 * filesystem client changed after the fill is listed (nsfs's
 * rgw_nsfs_listing_revalidate).  The cache does the walk and keeps the
 * records;  the driver supplies what touches the filesystem
 * (Revalidation, below).  A cache given none trusts its fill, as posix's
 * does.
 *
 * Every name here is an index key's name -- what the cache's keys hold
 * before the '\0' -- and a directory is named by its prefix, "" for the
 * bucket's own and otherwise ending in '/'. */

inline int64_t statx_ns(const struct statx_timestamp& t) {
  return int64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

inline int64_t revalidation_now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    ceph::coarse_mono_clock::now().time_since_epoch()).count();
}

/* The order of listings' beginnings and directories' reads.  A counter:
 * the clock above gives what is milliseconds apart one time. */
inline uint64_t revalidation_seq() {
  static std::atomic<uint64_t> seq{0};
  return ++seq;
}

/* An entry's recorded stat:  the file holding a current object, as it
 * was when the entry was built, and when a listing last compared it.  A
 * value carries one whether or not anything reads it;  an unknown one
 * (ino 0) never matches, so its entry is rebuilt at its first check. */
struct EntryStat {
  uint64_t ino{0};
  uint64_t size{0};
  int64_t mtime_ns{0};
  int64_t ctime_ns{0};
  int64_t checked_ns{0};	/* revalidation_now_ns() */

  bool known() const { return ino != 0; }
  bool same_file(const EntryStat& o) const {
    return known() && (ino == o.ino) && (size == o.size) &&
      (mtime_ns == o.mtime_ns) && (ctime_ns == o.ctime_ns);
  }
  static EntryStat of(const struct statx& stx) {
    EntryStat s;
    s.ino = stx.stx_ino;
    s.size = stx.stx_size;
    s.mtime_ns = statx_ns(stx.stx_mtime);
    s.ctime_ns = statx_ns(stx.stx_ctime);
    s.checked_ns = revalidation_now_ns();
    return s;
  }
};

/* A directory's recorded inode and mtime, and its .versions/'s where it
 * has one (0 where not). */
struct DirStat {
  uint64_t ino{0};
  int64_t mtime_ns{0};
  uint64_t vino{0};
  int64_t vmtime_ns{0};
  bool operator==(const DirStat&) const = default;
};

/* How near the clock a directory's mtime may be when its stat is
 * recorded, and the record still be trusted.  A filesystem stamping times
 * from the coarse clock -- tmpfs, and xfs and ext4 before Linux 6.13's
 * fine-grained timestamps -- gives every change within one tick (1 ms at
 * HZ=1000) the same mtime, so a change landing in the tick the stat was
 * recorded in moves nothing.  Generous, to cover coarser clocks. */
inline constexpr int64_t RACY_RECORD_NS = 10'000'000;

inline int64_t realtime_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    ceph::real_clock::now().time_since_epoch()).count();
}

struct DirRecord {
  DirStat st;
  /* recorded by a listing within RACY_RECORD_NS of its mtime (or its
   * .versions/'s):  a change since may not have moved it, so the next check
   * reads the directory, as git rereads a racily clean index entry.  A
   * record of RGW's own change is never racy:  a change in its tick is one
   * landing beside RGW's, which the provisional mark covers. */
  bool racy{false};
  /* false after RGW's own change:  the next check takes the directory's
   * stat as its record without reading it */
  bool baseline{true};
  /* set by RGW's first change since the directory was last read, and
   * cleared by the read;  once older than the provisional interval, the
   * next check reads the directory, for what landed beside RGW's change */
  std::optional<int64_t> provisional_ns;
  /* when a listing or a fill last began to read the directory, by
   * revalidation_seq() */
  uint64_t read_seq{0};
  /* of a large directory, where the next read may start its parts, and
   * the same of its .versions/ */
  std::shared_ptr<const std::vector<int64_t>> positions;
  std::shared_ptr<const std::vector<int64_t>> vpositions;

  /* Whether RGW's own change, whose record this is, left the directory as
   * `s` or later than it. */
  bool covers(const DirStat& s) const {
    return (s.ino == st.ino) && (s.vino == st.vino) &&
      (s.mtime_ns <= st.mtime_ns) && (s.vmtime_ns <= st.vmtime_ns);
  }

  /* the record's stat, taken by a listing:  racy as of now, or not */
  void set(const DirStat& s) {
    st = s;
    const int64_t now = realtime_ns();
    racy = ((now - s.mtime_ns) < RACY_RECORD_NS) ||
      (s.vmtime_ns && ((now - s.vmtime_ns) < RACY_RECORD_NS));
  }
  /* the record's stat, taken for RGW's own change */
  void set_own(const DirStat& s) {
    st = s;
    racy = false;
  }
};

/* RGW's changes to buckets' trees that are under way:  made, or about to
 * be, and not yet in the directories' records.  A listing that finds a
 * directory changed waits for those begun before it looked, and then
 * compares again, so that it does not read the directory for a change of
 * RGW's.  A change not announced here costs that read, and no more.
 *
 * By a hash of the bucket's name:  two buckets that share a shard wait for
 * each other's, which is harmless. */
class OwnChanges {
  struct Shard {
    std::mutex m;
    std::condition_variable cv;
    uint64_t next{0};
    std::set<uint64_t> active;
    size_t waiting{0};
  };
  std::array<Shard, 64> shards;

  Shard& shard(std::string_view bucket) {
    return shards[std::hash<std::string_view>{}(bucket) % shards.size()];
  }

public:
  class Guard {
    Shard* s;
    uint64_t seq;
  public:
    explicit Guard(Shard& sh) : s(&sh) {
      std::lock_guard l{s->m};
      seq = s->next++;
      s->active.insert(seq);
    }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    ~Guard() { done(); }
    /* the change is recorded, or was not made */
    void done() {
      if (auto* sh = std::exchange(s, nullptr)) {
	std::lock_guard l{sh->m};
	sh->active.erase(seq);
	if (sh->waiting) {
	  sh->cv.notify_all();
	}
      }
    }
  };

  /* held from before the change until the cache has its rows */
  [[nodiscard]] Guard begin(std::string_view bucket) {
    return Guard{shard(bucket)};
  }

  /* wait for the changes under way now, not for later ones */
  void settle(std::string_view bucket, ceph::coarse_mono_time until) {
    auto& s = shard(bucket);
    std::unique_lock l{s.m};
    const uint64_t upto = s.next;
    ++s.waiting;
    s.cv.wait_until(l, until, [&] {
      return s.active.empty() || (*s.active.begin() >= upto);
    });
    --s.waiting;
  }
};

/* How long a page waits, in all, for changes of RGW's under way.  They
 * take milliseconds;  one that hangs is not to hold up the listings. */
inline constexpr std::chrono::seconds OWN_CHANGE_WAIT{1};

template <typename D, typename B,
	  typename YP = cohort::lru::NullYieldPolicy>
struct BucketCache;
struct Filling;

/* Which listing a page belongs to.
 *
 * A client's listing is many requests, each going on from where the page
 * before it ended, and nothing in a request says when the first was made:
 * not all clients send back a token of ours.  So where a page ends is kept
 * here with when its listing began, by revalidation_seq(), and the page
 * that goes on from there is one of that listing.
 *
 * Two listings may have a page end in the same place, and their next pages
 * are not told apart.  Both are then taken for the one that began later, so
 * that neither trusts a read of a directory from before it began.  A place
 * is good for as many pages as ended there:  a client that asks for one
 * page again and again gets one from its listing, and then new ones.  A page
 * not known, such as another gateway's client's, begins a listing. */
class Traversals {
  struct Place {
    uint64_t began;
    unsigned pages;	/* that ended here, and were not gone on from */
    ceph::coarse_mono_time at;
    std::list<const std::string*>::iterator order;
  };
  std::mutex m;
  std::unordered_map<std::string, Place> places;
  std::list<const std::string*> order;	/* the places' keys, oldest first */

  void drop(std::unordered_map<std::string, Place>::iterator it) {
    order.erase(it->second.order);
    places.erase(it);
  }

public:
  static constexpr size_t MAX_PLACES = 10000;
  static constexpr auto KEEP = std::chrono::minutes(5);

  /* a page of the listing that began at `began` ended at `place` */
  void ended(const std::string& place, uint64_t began,
	     ceph::coarse_mono_time now = ceph::coarse_mono_clock::now()) {
    std::lock_guard l{m};
    while (!order.empty()) {
      const auto oldest = places.find(*order.front());
      if ((places.size() < MAX_PLACES) && ((now - oldest->second.at) < KEEP)) {
	break;
      }
      drop(oldest);
    }
    auto [it, fresh] = places.try_emplace(place);
    Place& p = it->second;
    if (fresh) {
      p.began = began;
      p.pages = 1;
      p.order = order.insert(order.end(), &it->first);
    } else {
      p.began = std::max(p.began, began);
      ++p.pages;
      order.splice(order.end(), order, p.order);
    }
    p.at = now;
  }

  /* when the listing began that goes on from `place`:  now, where none is
   * known to */
  uint64_t goes_on(const std::string& place,
		   ceph::coarse_mono_time now = ceph::coarse_mono_clock::now()) {
    {
      std::lock_guard l{m};
      const auto it = places.find(place);
      if (it != places.end()) {
	const uint64_t began = it->second.began;
	const bool good = (now - it->second.at) < KEEP;
	if (!good || (--it->second.pages == 0)) {
	  drop(it);
	}
	if (good) {
	  return began;
	}
      }
    }
    return revalidation_seq();
  }

  size_t size() {
    std::lock_guard l{m};
    return places.size();
  }
};

/* A directory being read by a listing, with the bucket's lock not held.
 * What RGW changes under it meanwhile is noted here, and the read leaves
 * it alone:  RGW's rows are the newer.  Under the entry's mtx. */
struct Reading {
  const uint64_t seq{revalidation_seq()};
  const int64_t began_ns{revalidation_now_ns()};
  const int64_t began_real_ns{realtime_ns()};
  bool done{false};
  std::condition_variable cv;
  /* the children of the directory RGW changed something of */
  std::set<std::string, std::less<>> changed;
  /* those of them that had no record:  RGW's rows and record say nothing of
   * what else is in such a directory */
  std::set<std::string> unread;

  /* the child of `prefix` that `name`, under it, is or is in */
  static std::string_view child_of(std::string_view prefix,
				   std::string_view name) {
    const auto slash = name.find('/', prefix.size());
    return (slash == std::string_view::npos) ? name : name.substr(0, slash + 1);
  }
};

/* Runs f(0) to f(n - 1), on several threads where there are any, and
 * returns when all have. */
using parallel_t = std::function<void(size_t n,
				      const std::function<void(size_t)>& f)>;

/* The names in a directory, as Revalidation::read_dir() gives them:  from
 * each part of the directory that was read apart a chunk of text, and where
 * the names are in it, apart by their hash. */
struct ChildNames {
  static constexpr unsigned PART_BITS = 6;
  static constexpr size_t PARTS = 1 << PART_BITS;

  struct Name {
    uint64_t hash;
    uint64_t at;
    uint32_t len;
  };
  struct Chunk {
    std::string text;
    std::array<std::vector<Name>, PARTS> names;

    /* the name is `prefix`, `leaf` and, of a directory, '/' */
    void add(std::string_view prefix, std::string_view leaf, bool is_dir) {
      const size_t at = text.size();
      text.append(prefix).append(leaf);
      if (is_dir) {
	text += '/';
      }
      const uint32_t len = text.size() - at;
      const uint64_t h = hash_of({text.data() + at, len});
      names[part_of(h)].push_back({h, at, len});
    }
  };

  static uint64_t hash_of(std::string_view n) {
    return XXH64(n.data(), n.size(), 0);
  }
  static size_t part_of(uint64_t hash) { return hash >> (64 - PART_BITS); }

  std::vector<Chunk> chunks;
  /* where in the directory a later read may start its parts */
  std::vector<int64_t> positions;
};

/* The names in a directory, and which of them were asked for.  Tables of
 * indices, and not a set:  a directory may have millions.  A table to each
 * part of the names, so that threads build them apart. */
class NameTable {
  struct Name {
    const char* data;
    uint32_t len;
    uint8_t found;
    std::string_view view() const { return {data, len}; }
  };
  struct Slot {
    uint32_t index;	/* into names, plus one */
    uint32_t tag;	/* of the hash, which most names differ in */
  };
  struct Part {
    std::vector<Name> names;
    std::vector<Slot> slots;

    Slot& slot(uint64_t hash, std::string_view n) {
      const uint32_t tag = hash >> 24;
      size_t i = hash & (slots.size() - 1);
      while (slots[i].index && ((slots[i].tag != tag) ||
				(names[slots[i].index - 1].view() != n))) {
	i = (i + 1) & (slots.size() - 1);
      }
      return slots[i];
    }
  };

  std::vector<ChildNames::Chunk> chunks;
  std::array<Part, ChildNames::PARTS> parts;

  void build(size_t p) {
    Part& part = parts[p];
    size_t n = 0;
    for (const auto& c : chunks) {
      n += c.names[p].size();
    }
    part.names.reserve(n);
    part.slots.resize(std::bit_ceil((n * 2) + 1));
    for (auto& c : chunks) {
      for (const auto& nm : c.names[p]) {
	const std::string_view v{c.text.data() + nm.at, nm.len};
	Slot& s = part.slot(nm.hash, v);
	if (!s.index) {	/* else read twice */
	  part.names.push_back({v.data(), nm.len, 0});
	  s = {uint32_t(part.names.size()), uint32_t(nm.hash >> 24)};
	}
      }
      std::vector<ChildNames::Name>{}.swap(c.names[p]);
    }
  }

public:
  NameTable(std::vector<ChildNames::Chunk>&& c, size_t split_from,
	    const parallel_t& parallel) : chunks(std::move(c)) {
    size_t n = 0;
    for (const auto& chunk : chunks) {
      for (const auto& names : chunk.names) {
	n += names.size();
      }
    }
    if (n < split_from) {
      for (size_t p = 0; p < parts.size(); ++p) {
	build(p);
      }
    } else {
      parallel(parts.size(), [this](size_t p) { build(p); });
    }
  }
  NameTable(const NameTable&) = delete;
  NameTable& operator=(const NameTable&) = delete;

  size_t size() const {
    size_t n = 0;
    for (const auto& p : parts) {
      n += p.names.size();
    }
    return n;
  }
  /* from any number of threads */
  bool find(std::string_view n) {
    const uint64_t hash = ChildNames::hash_of(n);
    Part& part = parts[ChildNames::part_of(hash)];
    const Slot& s = part.slot(hash, n);
    if (s.index) {
      std::atomic_ref<uint8_t>{part.names[s.index - 1].found}.store(
	1, std::memory_order_relaxed);
    }
    return s.index;
  }
  /* up to `n` - 1 of the names, sorted, that divide them about evenly */
  std::vector<std::string> dividers(size_t n) const {
    static constexpr size_t SAMPLES = 16;	/* to a divider */
    std::vector<std::string> some, out;
    const size_t step = std::max<size_t>(size() / (n * SAMPLES), 1);
    size_t i = 0;
    for (const auto& p : parts) {
      for (; i < p.names.size(); i += step) {
	some.emplace_back(p.names[i].view());
      }
      i -= p.names.size();
    }
    std::ranges::sort(some);
    for (size_t d = 1; d < n; ++d) {
      const size_t at = some.size() * d / n;
      if ((at < some.size()) && (out.empty() || (out.back() != some[at]))) {
	out.push_back(some[at]);
      }
    }
    return out;
  }
  /* those never asked for, sorted */
  std::vector<std::string> unfound() const {
    std::vector<std::string> out;
    for (const auto& p : parts) {
      for (const auto& n : p.names) {
	if (!n.found) {
	  out.emplace_back(n.view());
	}
      }
    }
    std::ranges::sort(out);
    return out;
  }
};

template <typename D, typename B,
	  typename YP = cohort::lru::NullYieldPolicy>
struct BucketCacheEntry : public cohort::lru::Object
{
  using lock_guard = std::lock_guard<std::mutex>;
  using unique_lock = std::unique_lock<std::mutex>;

  static constexpr uint32_t FLAG_NONE     = 0x0000;
  static constexpr uint32_t FLAG_FILLED   = 0x0001;
  static constexpr uint32_t FLAG_DELETED  = 0x0002;

  static constexpr uint64_t seed = 8675309;

  BucketCache<D, B, YP>* bc;
  std::string name;
  std::shared_ptr<LMDBSafe::MDBEnv> env;
  LMDBSafe::MDBDbi dbi;
  uint64_t hk;
  member_hook_t name_hook;

  // XXX clean this up
  std::mutex mtx; // XXX Adam's preferred shared mtx?
  std::condition_variable cv;
  uint32_t flags;

  /* Revalidation's record of each directory the fill walked, by prefix.
   * A map, not one value, because the cache flattens the tree into one
   * keyspace and a directory's mtime moves only with its own children.
   * Meaningful only while FLAG_FILLED is set:  cleared wherever that is,
   * and rebuilt by the fill that sets it.  Under mtx. */
  std::map<std::string, DirRecord> dirs;
  /* where the fill found the bucket's tree, and whether it read
   * .versions/, so that RGW's own change can stat a directory with no
   * bucket in hand.  With dirs. */
  std::string fs_root;
  bool fs_versions{false};

  /* the fill in the background, while there is one, and the last where it
   * failed.  Under mtx. */
  std::shared_ptr<Filling> filling;

  /* the directories being read, by prefix, and whether one of them, or
   * one about to be, is read in the background.  Under mtx. */
  std::map<std::string, std::shared_ptr<Reading>> reading;
  bool rechecking{false};

public:
  BucketCacheEntry(BucketCache<D, B, YP>* bc, const std::string& name, uint64_t hk)
    : bc(bc), name(name), env{nullptr}, hk(hk), flags(FLAG_NONE) {}

  void set_env(std::shared_ptr<LMDBSafe::MDBEnv>& _env, LMDBSafe::MDBDbi& _dbi) {
    env = _env;
    dbi = _dbi;
  }

  void lru_cleanup() override {
    bc->cleanup_count++;
    /* follow the same protocol as reclaim(): mark deleted and recycle
     * DBI under mtx, then remove the AVL node with FLAG_LOCK after
     * releasing mtx — never mtx → partition lock (deadlock) */
    {
      auto lock = lock_guard{mtx};
      if (deleted()) {
	return;
      }
      flags |= FLAG_DELETED;
      dirs.clear();
      if (bc->un) {
	bc->un->remove_watch(name);
      }
      if (env) {
	try {
	  auto txn = env->getRWTransaction();
	  mdb_drop(*txn, dbi, 0);
	  txn->commit();
	  bc->lmdbs.recycle_dbi(this);
	} catch (const std::exception& e) {
	  lsubdout(bc->driver->ctx(), rgw, 0)
	    << "BucketCache: hiwat dbi recycle failed for "
	    << name << ": " << e.what() << dendl;
	}
	env.reset();
      }
    } /* mtx released */

    /* whether the entry is in the tree, asked under the tree's lock:  a
     * neighbour's insert or erase rebalances the tree and rewrites this
     * node's hook, so an unlocked read races it */
    bc->cache.lock_for(hk);
    if (name_hook.is_linked()) {
      bc->cache.remove(hk, this, bucket_avl_cache::FLAG_NONE);
    }
    bc->cache.unlock_for(hk);
  }

  virtual ~BucketCacheEntry()
  {
    if (name_hook.is_linked()) {
      bc->cache.remove(hk, this, bucket_avl_cache::FLAG_LOCK);
    }
  }

  inline bool deleted() const {
    return flags & FLAG_DELETED;
  }

  class Factory : public cohort::lru::ObjectFactory
  {
  public:
    BucketCache<D, B, YP>* bc;
    const std::string& name;
    uint64_t hk;
    uint32_t flags;

    Factory() = delete;
    Factory(BucketCache<D, B, YP> *bc, const std::string& name)
      : bc(bc), name(name), flags(FLAG_NONE) {
      hk = XXH64(name.c_str(), name.length(), BucketCacheEntry::seed);
    }

    void recycle (cohort::lru::Object* o) override {
      /* re-use an existing object */
      o->~Object(); // call lru::Object virtual dtor
      // placement new!
      new (o) BucketCacheEntry(bc, name, hk);
    }

    cohort::lru::Object* alloc() override {
      return new BucketCacheEntry(bc, name, hk);
    }
  }; /* Factory */

  struct BucketCacheEntryLT
  {
    // for internal ordering
    bool operator()(const BucketCacheEntry& lhs, const BucketCacheEntry& rhs) const
      { return (lhs.name < rhs.name); }

    // for external search by name
    bool operator()(const std::string& k, const BucketCacheEntry& rhs) const
      { return k < rhs.name; }

    bool operator()(const BucketCacheEntry& lhs, const std::string& k) const
      { return lhs.name < k; }
  };

  struct BucketCacheEntryEQ
  {
    bool operator()(const BucketCacheEntry& lhs, const BucketCacheEntry& rhs) const
      { return (lhs.name == rhs.name); }

    bool operator()(const std::string& k, const BucketCacheEntry& rhs) const
      { return k == rhs.name; }

    bool operator()(const BucketCacheEntry& lhs, const std::string& k) const
      { return lhs.name == k; }
  };

  typedef cohort::lru::LRU<std::mutex, YP> bucket_lru;

  typedef bi::member_hook<BucketCacheEntry, member_hook_t, &BucketCacheEntry::name_hook> name_hook_t;
  typedef bi::avltree<BucketCacheEntry, bi::compare<BucketCacheEntryLT>, name_hook_t> bucket_avl_t;
  typedef cohort::lru::TreeX<BucketCacheEntry, bucket_avl_t, BucketCacheEntryLT, BucketCacheEntryEQ, std::string,
			     std::mutex> bucket_avl_cache;

  bool reclaim(const cohort::lru::ObjectFactory* newobj_fac) override {
    auto factory = dynamic_cast<const BucketCacheEntry<D, B, YP>::Factory*>(newobj_fac);
    if (factory == nullptr) {
        return false;
    }

    /* Two locks are involved: this entry's mtx and the TreeX partition
     * lock.  get_bucket() acquires them partition→mtx; reclaim must not
     * do mtx→partition or we deadlock.  So we mark the entry deleted
     * under mtx (short critical section), release mtx, then do the
     * cross-partition tree remove outside. */
    bool need_cross_remove = false;
    {
      auto lock = lock_guard{mtx};
      if (! deleted()) {
	if (! name_hook.is_linked()) {
	  abort();
	}

	flags |= FLAG_DELETED;
	dirs.clear();
	bc->recycle_count++;
	lsubdout(bc->driver->ctx(), rgw, 2) << "BucketCache: reclaim evicting bucket=" << name << dendl;
	bc->un->remove_watch(name);

	/* recycle the DBI handle before dropping env — mdb_drop clears
	 * the data, then recycle_dbi moves the handle to the free pool
	 * for reuse by a future bucket */
	if (env) {
	  try {
	    auto txn = env->getRWTransaction();
	    mdb_drop(*txn, dbi, 0);
	    txn->commit();
	    bc->lmdbs.recycle_dbi(this);
	  } catch (const std::exception& e) {
	    lsubdout(bc->driver->ctx(), rgw, 0)
	      << "BucketCache: reclaim dbi recycle failed for "
	      << name << ": " << e.what() << dendl;
	  }
	}
	env.reset();

	if (bc->cache.is_same_partition(hk, factory->hk)) {
	  bc->cache.remove(hk, this, bucket_avl_cache::FLAG_NONE);
	} else {
	  need_cross_remove = true;
	}
      }
    } /* mtx released */

    if (need_cross_remove) {
      bc->cache.unlock_for(factory->hk);
      bc->cache.remove(hk, this, bucket_avl_cache::FLAG_LOCK);
      bc->cache.lock_for(factory->hk);
    }
    return true;
} /* reclaim */

}; /* BucketCacheEntry */

using fill_cache_cb_t =
  const fu2::unique_function<int(const DoutPrefixProvider* dpp,
    rgw_bucket_dir_entry&) const>;

/* fill_cache return flags (non-negative rc) */
static constexpr int FILL_CACHE_FLAG_FIXUP_CURRENT = 0x0001;

/* What a fill reports beside its entries, for revalidation. */
struct FillRecorder {
  virtual ~FillRecorder() = default;
  /* a directory the fill reads, stat'd before it is read */
  virtual void directory(const std::string& prefix, const DirStat& st) = 0;
  /* the recorded stat of the entry the next callback carries */
  virtual void entry(const std::string& name, const EntryStat& st) = 0;
  /* names in a directory from which positions() is of use;  0, never */
  virtual size_t split_from() const { return 0; }
  /* once the fill has read the directory, where a later read of it, and of
   * its .versions/, may start its parts */
  virtual void positions(const std::string& prefix,
			 std::vector<int64_t>&& names,
			 std::vector<int64_t>&& versions) {}
};

/* The names in one directory, sorted as the cache's keys are:  a
 * subdirectory's with its '/'.  One buffer, because there may be
 * millions. */
class DirNames {
  std::string buf;
  std::vector<uint64_t> at;	/* offset << 16 | length */
  /* its .versions/' entries, "<leaf>_<version id>":  offset << 16 |
   * leaf's length << 8 | length, a file's name being 255 bytes at most */
  std::vector<uint64_t> vat;

  std::string_view leaf(uint64_t v) const {
    return std::string_view{buf}.substr(v >> 16, (v >> 8) & 0xff);
  }
  std::string_view id(uint64_t v) const {
    const size_t skip = ((v >> 8) & 0xff) + 1;
    return std::string_view{buf}.substr((v >> 16) + skip, (v & 0xff) - skip);
  }
public:
  void add(std::string_view name, bool dir) {
    at.push_back((uint64_t(buf.size()) << 16) | (name.size() + (dir ? 1 : 0)));
    buf.append(name);
    if (dir) {
      buf.push_back('/');
    }
  }
  void sort() {
    std::sort(at.begin(), at.end(), [this](uint64_t a, uint64_t b) {
      return view(a) < view(b);
    });
  }
  void add_version(std::string_view entry, size_t leaf_len) {
    vat.push_back((uint64_t(buf.size()) << 16) | (leaf_len << 8) |
		  entry.size());
    buf.append(entry);
  }
  /* For sort(), where versions were added.  `order` is of two version ids;
   * a leaf that `listed` takes is a name here, with a file or without. */
  template <typename Order, typename Listed>
  void sort_versions(const Order& order, const Listed& listed) {
    std::sort(vat.begin(), vat.end(), [&](uint64_t a, uint64_t b) {
      const int c = leaf(a).compare(leaf(b));
      return (c != 0) ? (c < 0) : (order(id(a), id(b)) < 0);
    });
    std::string_view last;
    for (const uint64_t v : vat) {
      const auto l = leaf(v);
      if (l != last) {
	last = l;
	if (listed(l)) {
	  at.push_back((v >> 16 << 16) | l.size());
	}
      }
    }
    sort();
    at.erase(std::unique(at.begin(), at.end(), [this](uint64_t a, uint64_t b) {
      return view(a) == view(b);
    }), at.end());
  }
  /* the version ids of `name`, in order */
  std::vector<std::string> versions_of(std::string_view name) const {
    std::vector<std::string> ids;
    for (auto it = std::lower_bound(vat.begin(), vat.end(), name,
				    [this](uint64_t v, std::string_view n) {
				      return leaf(v) < n;
				    });
	 (it != vat.end()) && (leaf(*it) == name); ++it) {
      ids.emplace_back(id(*it));
    }
    return ids;
  }
  std::string_view view(uint64_t a) const {
    return std::string_view{buf}.substr(a >> 16, a & 0xffff);
  }
  std::string_view operator[](size_t i) const { return view(at[i]); }
  size_t size() const { return at.size(); }
  /* what reading it again would read */
  size_t entries() const { return at.size() + vat.size(); }
};

/* A fill in the background, and what the listings made meanwhile need. */
struct Filling {
  const ceph::coarse_mono_time started{ceph::coarse_mono_clock::now()};
  std::atomic<bool> cancelled{false};
  std::atomic<uint64_t> rows{0};

  std::mutex m;			/* what follows;  taken last */
  std::condition_variable cv;
  bool done{false};
  int ret{0};
  ceph::coarse_mono_time ended;
  /* whether a name has a row for each version */
  bool versions{false};
  /* index names RGW wrote or removed since the fill began, with the
   * versions it did that to where names have them */
  std::map<std::string, std::set<std::string>> changed;
  /* those of them whose rows are read again when it ends */
  std::set<std::string> reread;
  /* Where the bucket's listings revalidate:  the fill keeps the records
   * they compare with.  Its tree is at `root`, and `own` has the
   * directories RGW changed since the fill began, as RGW left them. */
  bool records{false};
  std::string root;
  std::map<std::string, DirRecord> own;

  /* directories read by a listing and too large to read for each page, by
   * path prefix.  RGW's changes since are in `changed`. */
  struct KeptNames {
    std::shared_ptr<const DirNames> names;
    DirRecord rec;		/* stat'd before they were read */
    int64_t read_ns{0};		/* revalidation_now_ns() */
    uint64_t read_seq{0};	/* revalidation_seq() */
  };
  std::map<std::string, KeptNames> dirs;
  uint64_t dirs_gen{0};		/* moves where `dirs` is emptied */

  /* the null version's instance is empty in some rows' keys */
  static std::string version_id(std::string_view instance) {
    return std::string{instance.empty() ? "null" : instance};
  }
  void note(std::string_view name, std::string_view instance, bool again) {
    std::lock_guard l{m};
    auto& ids = changed[std::string{name}];
    if (again) {
      reread.emplace(name);
      if (versions) {
	/* which versions moved is not said:  read them */
	dirs.clear();
	++dirs_gen;
      }
    } else if (versions) {
      ids.insert(version_id(instance));
    }
  }
  /* whether the row with this key may be older than RGW's.  LOCKED. */
  bool stale(std::string_view key) const {
    const auto nul = key.find('\0');
    const auto it = changed.find(std::string{key.substr(0, nul)});
    if (it == changed.end()) {
      return false;
    }
    return !versions || reread.contains(it->first) ||
      it->second.contains(version_id(
	(nul == std::string_view::npos) ? std::string_view{}
	: key.substr(nul + 1)));
  }
  /* Whether kept names are still the directory's, which is now `st`:  it
   * is as it was when they were read, or as RGW's own change left it or
   * earlier.  The second may hide a change beside RGW's, and so not for
   * longer than the provisional interval, as in the filled cache.  LOCKED. */
  bool names_current(const KeptNames& k, const std::string& prefix,
		     const DirStat& st, int64_t prov_ns) const {
    if (!records) {
      return true;
    }
    if (st.ino == 0) {
      return false;
    }
    if (st == k.rec.st) {
      return !k.rec.racy;
    }
    const auto it = own.find(prefix);
    return (it != own.end()) && it->second.baseline && it->second.covers(st) &&
      ((revalidation_now_ns() - k.read_ns) < prov_ns);
  }
  std::set<std::string> changed_versions(const std::string& name) {
    std::lock_guard l{m};
    const auto it = changed.find(name);
    return (it == changed.end()) ? std::set<std::string>{} : it->second;
  }
  void cancel() {
    std::lock_guard l{m};
    cancelled = true;
    cv.notify_all();
  }
  void finish(int r) {
    std::lock_guard l{m};
    done = true;
    ret = r;
    ended = ceph::coarse_mono_clock::now();
    dirs.clear();
    cv.notify_all();
  }
  /* whether the cache is filled, once it is or at `t` */
  bool wait_until(ceph::coarse_mono_time t) {
    std::unique_lock l{m};
    cv.wait_until(l, t, [this] { return done || cancelled; });
    return done && (ret >= 0) && !cancelled;
  }
  void wait() {
    std::unique_lock l{m};
    cv.wait(l, [this] { return done || cancelled; });
  }
  /* whether it failed, and long enough ago to try again */
  bool retry() {
    std::lock_guard l{m};
    return done && (ret < 0) &&
      (ceph::coarse_mono_clock::now() - ended) > std::chrono::seconds(60);
  }
  /* the first changed name from `from` on, or after it */
  std::optional<std::string> next_changed(const std::string& from, bool after) {
    std::lock_guard l{m};
    const auto it = after ? changed.upper_bound(from) : changed.lower_bound(from);
    return (it == changed.end()) ? std::nullopt : std::make_optional(it->first);
  }
};

/* One name's rows, to be read from the tree:  its file's, and those of the
 * versions `ids`. */
struct NameRows {
  struct Row {
    rgw_bucket_dir_entry bde;
    EntryStat st;
  };
  std::string name;
  std::set<std::string> ids;
  int ret{0};		/* where a read failed:  its rows are not known */
  std::optional<Row> file;
  std::vector<Row> versions;
};

/* What revalidation needs of a driver:  the filesystem half.  Names in
 * and out are index keys' names (above);  the driver maps them to
 * paths. */
template <typename B>
struct Revalidation {
  virtual ~Revalidation() = default;

  /* whether this bucket's listings check its tree */
  virtual bool applies(B* b) const = 0;
  /* how often a listed entry is compared with its file;  nullopt never */
  virtual std::optional<ceph::timespan> entry_interval() const = 0;
  virtual ceph::timespan provisional_interval() const = 0;

  /* where a bucket's tree is, and whether its directories' .versions/
   * are recorded, for stat_dir_at() */
  virtual void locate(B* b, std::string& root, bool& versions) = 0;
  /* stat_dir(), given what locate() returned */
  virtual int stat_dir_at(const DoutPrefixProvider* dpp,
			  const std::string& root, bool versions,
			  const std::string& prefix, DirStat& st) = 0;

  /* the fill, reporting through `rec` */
  virtual int fill(const DoutPrefixProvider* dpp, optional_yield y, B* b,
		   fill_cache_cb_t& cb, FillRecorder& rec) = 0;
  /* 0, -ENOENT where the directory is gone, or -errno */
  virtual int stat_dir(const DoutPrefixProvider* dpp, optional_yield y,
		       B* b, const std::string& prefix, DirStat& st) = 0;
  /* the listable children of a directory:  a file's name, a
   * subdirectory's prefix.  In parts, more than one chunk, where `from` has
   * the positions of an earlier read and the filesystem allows it.  Of
   * `split_from` names or more, with positions for the next one. */
  virtual int read_dir(const DoutPrefixProvider* dpp, optional_yield y,
		       B* b, const std::string& prefix,
		       const std::vector<int64_t>* from, size_t split_from,
		       ChildNames& children) = 0;
  /* The versions in a directory's .versions/, each named by its row's key.
   * In parts as read_dir() has it.  None where it has no .versions/. */
  virtual int read_versions(const DoutPrefixProvider* dpp, optional_yield y,
			    B* b, const std::string& prefix,
			    const std::vector<int64_t>* from,
			    size_t split_from, ChildNames& versions) {
    return -ENOTSUP;
  }
  /* whether the tree has any of these, as read_dir() names them */
  virtual bool any_there(const DoutPrefixProvider* dpp, B* b,
			 const std::vector<std::string>& names) = 0;
  /* parallel_t */
  virtual void parallel(size_t n, const std::function<void(size_t)>& f) = 0;
  /* entries for these children of `prefix`, a subdirectory whole, as the
   * fill builds them;  a child gone since is skipped */
  virtual int build(const DoutPrefixProvider* dpp, optional_yield y, B* b,
		    const std::string& prefix,
		    const std::vector<std::string>& children,
		    fill_cache_cb_t& cb, FillRecorder& rec) = 0;
  /* Read the rows of names directly under `prefix`, or of the directory's
   * own object.  A name's file is read before its versions:  a version that
   * stops being current meanwhile is found as one of them.  What is gone
   * has no row. */
  virtual int build_names(const DoutPrefixProvider* dpp, optional_yield y,
			  B* b, const std::string& prefix,
			  std::vector<NameRows>& names) {
    return -ENOTSUP;
  }
  /* the stat of the file holding `name`'s current object:  0, or -ENOENT
   * where no file does */
  virtual int stat_entry(const DoutPrefixProvider* dpp, optional_yield y,
			 B* b, const std::string& name, EntryStat& st) = 0;

  /* What stat_entries() returns of one name:  stat_entry()'s result. */
  struct EntryResult {
    int ret{0};
    EntryStat st;
  };
  /* how many stats the driver makes at once;  1, and the walk asks for
   * each entry as it reaches it */
  virtual size_t stat_width() const { return 1; }
  /* stat_entry() for each of `names`, in any order;  `out` is as long */
  virtual void stat_entries(const DoutPrefixProvider* dpp, optional_yield y,
			    B* b, const std::vector<std::string>& names,
			    std::vector<EntryResult>& out) {
    for (size_t i = 0; i < names.size(); ++i) {
      out[i].ret = stat_entry(dpp, y, b, names[i], out[i].st);
    }
  }

  /* How long a listing waits for a fill in the background before it is
   * answered by list_direct();  nullopt where this bucket's listings wait
   * for the whole fill, and make it themselves. */
  virtual std::optional<std::chrono::milliseconds> fill_wait(B* b) const {
    return std::nullopt;
  }
  /* a handle on the bucket for the background fill, which outlives the
   * request's */
  virtual std::unique_ptr<B> detach(B* b) { return nullptr; }
  /* fill() on a thread of the cache's;  `rec` is null where the bucket's
   * listings do not revalidate */
  virtual int fill_detached(const DoutPrefixProvider* dpp, B* b,
			    fill_cache_cb_t& cb, FillRecorder* rec) {
    return -ENOTSUP;
  }
  /* BucketCache::list_bucket()'s walk, from the tree.  Without
   * `versions`, only the rows of current objects are wanted. */
  virtual int list_direct(const DoutPrefixProvider* dpp, optional_yield y,
			  B* b, Filling& f, const std::string& marker,
			  const fu2::unique_function<
			    bool(const rgw_bucket_dir_entry&) const>& each_func,
			  size_t expect, std::string* skip_to,
			  bool versions, uint64_t began) {
    return -ENOTSUP;
  }

  /* For the watcher, which names paths under the bucket's directory.
   * The name read_dir() gives the file, or the directory (`is_dir`), at
   * `path`;  nullopt where the path is not listed. */
  virtual std::optional<std::string> listed_name(const std::string& path,
						 bool is_dir) const = 0;
  /* the path under the bucket's directory of a directory's prefix:  "."
   * for the bucket's own, and no trailing '/' */
  virtual std::string dir_path(const std::string& prefix) const = 0;
  /* the bucket named `bname`, for the hooks above */
  virtual int load(const DoutPrefixProvider* dpp, const std::string& bname,
		   std::unique_ptr<B>& b) = 0;
};

/* The directory holding `name`:  its prefix. */
inline std::string parent_prefix(std::string_view name) {
  const auto slash = name.rfind('/');
  return (slash == std::string_view::npos)
    ? std::string{} : std::string{name.substr(0, slash + 1)};
}

/* The cache's name for `name`, or for a prefix of names, in namespace
 * `ns`:  what the keys of those names begin with. */
inline std::string index_name(const std::string& name, const std::string& ns) {
  rgw_obj_key k{name};
  k.ns = ns;
  return k.get_index_key_name();
}

/* The least string sorting after every one that begins with `prefix`;
 * empty where there is none. */
inline std::string past_prefix(std::string prefix) {
  while (!prefix.empty() &&
	 (static_cast<unsigned char>(prefix.back()) == 0xff)) {
    prefix.pop_back();
  }
  if (!prefix.empty()) {
    prefix.back() = static_cast<char>(
      static_cast<unsigned char>(prefix.back()) + 1);
  }
  return prefix;
}

using list_bucket_each_t =
  const fu2::unique_function<bool(const rgw_bucket_dir_entry&) const>;

/* Predicate for remove_entries() and rename_entries():  true selects. */
using remove_entries_pred_t =
  const fu2::unique_function<bool(const rgw_bucket_dir_entry&) const>;

/* Applied by rename_entries() to each entry after its name is changed, for a
 * move that is not a pure rekey -- dropping the instance and FLAG_VER when
 * the destination bucket does not hold versions, say. */
using rekey_entry_cb_t =
  const fu2::unique_function<void(rgw_bucket_dir_entry&) const>;

template <typename D, typename B, typename YP>
struct BucketCache : public Notifiable
{
  using lock_guard = std::lock_guard<std::mutex>;
  using unique_lock = std::unique_lock<std::mutex>;

  D* driver;
  std::string bucket_root;
  uint32_t max_buckets;
  std::atomic<uint64_t> recycle_count;
  std::atomic<uint64_t> cleanup_count;
  std::mutex mtx;
  std::string notification_option;

  /* the bucket lru cache keeps track of the buckets whose listings are
   * being cached in lmdb databases and updated from notify */
  typename BucketCacheEntry<D, B, YP>::bucket_lru lru;
  typename BucketCacheEntry<D, B, YP>::bucket_avl_cache cache;
  sf::path rp;

  /* the lmdb handle cache maintains a vector of lmdb environments,
   * each supports 1 rw and unlimited ro transactions;  the materialized
   * listing for each bucket is stored as a database in one of these
   * environments, selected by a hash of the bucket name; a bucket's database
   * is dropped/cleared whenever its entry is reclaimed from cache; the entire
   * complex is cleared on restart to preserve consistency */
  class Lmdbs
  {
    CephContext* cct;
    std::string database_root;
    uint8_t lmdb_count;
    /* mdb_env_get_maxkeysize(), captured from the first partition env;
     * see the comment where it is set */
    int max_key_sz{0};
    MDB_dbi max_dbs_per_partition;

    struct PidPathDeleter {
      void operator()(sf::path* p) const {
	std::error_code ec;
	sf::remove_all(*p, ec);
	delete p;
      }
    };
    using pid_dir_ptr = std::unique_ptr<sf::path, PidPathDeleter>;

    struct Partition {
      std::shared_ptr<LMDBSafe::MDBEnv> env;
      boost::container::flat_map<std::string, LMDBSafe::MDBDbi> dbi_map;
      std::vector<LMDBSafe::MDBDbi> free_dbis;
      std::mutex mtx;
    };

    /* pid_path before parts: reverse destruction closes LMDB
     * environments before the directory is removed */
    sf::path dbp;
    pid_dir_ptr pid_path;
    std::vector<Partition> parts;

  public:
    Lmdbs(CephContext* cct, std::string& database_root, uint8_t lmdb_count,
	  uint32_t max_buckets)
      : cct(cct), database_root(database_root), lmdb_count(lmdb_count),
        max_dbs_per_partition((max_buckets / lmdb_count) * 5 / 4 + 16),
        dbp(database_root), parts(lmdb_count) {

      sf::path safe_root_path{dbp / fmt::format("rgw_posix_lmdbs.{}",
						 getpid())};
      sf::create_directory(safe_root_path);
      pid_path.reset(new sf::path(safe_root_path));

      /* purge cache completely (handles PID reuse after crash) */
      for (const auto& dir_entry : sf::directory_iterator{safe_root_path}) {
	sf::remove_all(dir_entry);
      }

      /* repopulate cache basis */
      for (int ix = 0; ix < lmdb_count; ++ix) {
	sf::path env_path{safe_root_path / fmt::format("part_{}", ix)};
	sf::create_directory(env_path);
	/* No sync at commit:  the cache is purged and rebuilt at every
	 * start (above), so a commit's durability is never used, and what a
	 * crash loses or corrupts is discarded anyway.  A synced commit holds
	 * the partition's one writer while it syncs, so every write to a
	 * listed bucket queued behind every other's sync -- about 340 small
	 * PUTs/s on a QLC disk whatever the concurrency, against 1,300-2,400
	 * without (elbencho, 32 threads). */
	parts[ix].env = LMDBSafe::getMDBEnv(
	  env_path.string().c_str(), MDB_NOSYNC | MDB_NOMETASYNC, 0600,
	  max_dbs_per_partition);
	/* The longest key this build of LMDB will accept.  It is a
	 * compile-time constant of the library -- MDB_MAXKEYSIZE, 511 by
	 * default -- and LMDB is a system package rather than vendored,
	 * so the value is the distribution's and has to be asked for
	 * rather than assumed.  Every env answers the same, so the first
	 * one is enough.
	 *
	 * A listing is served from this cache, so this is also the real
	 * ceiling on an object name:  an entry that will not fit cannot
	 * be listed.  Callers compare against max_key_size() and reject
	 * the write, because the alternative is an object on disk that
	 * no listing shows. */
	if (max_key_sz == 0) {
	  max_key_sz = mdb_env_get_maxkeysize(*parts[ix].env);
	}
      }
    }

    int max_key_size() const { return max_key_sz; }

    uint8_t partition_ix(BucketCacheEntry<D, B, YP>* bucket) {
      return bucket->hk % lmdb_count;
    }

    inline std::shared_ptr<LMDBSafe::MDBEnv>& get_sp_env(BucketCacheEntry<D, B, YP>* bucket)  {
      return parts[partition_ix(bucket)].env;
    }

    inline LMDBSafe::MDBEnv& get_env(BucketCacheEntry<D, B, YP>* bucket) {
      return *(get_sp_env(bucket));
    }

    /* look up or create a dbi for the given bucket name in its
     * partition; reuses a recycled handle if available, otherwise
     * opens a new one; returns nullopt on failure (e.g. MDB_DBS_FULL) */
    std::optional<LMDBSafe::MDBDbi> get_dbi(
      BucketCacheEntry<D, B, YP>* bucket,
      fu2::unique_function<LMDBSafe::MDBDbi()> open_fn)
    {
      auto& part = parts[partition_ix(bucket)];
      std::lock_guard lk(part.mtx);

      auto it = part.dbi_map.find(bucket->name);
      if (it != part.dbi_map.end()) {
        return it->second;
      }

      if (!part.free_dbis.empty()) {
	auto dbi = part.free_dbis.back();
	part.free_dbis.pop_back();
	part.dbi_map.emplace(bucket->name, dbi);
	return dbi;
      }

      try {
        auto dbi = open_fn();
        part.dbi_map.emplace(bucket->name, dbi);
        return dbi;
      } catch (const LMDBSafe::LMDBError& e) {
	lsubdout(cct, rgw, 0) << "BucketCache: openDB failed for "
	  << bucket->name << ": " << e.what()
	  << " (dbi_map size=" << part.dbi_map.size()
	  << " free_dbis=" << part.free_dbis.size() << ")"
	  << dendl;
        return std::nullopt;
      }
    }

    /* move a dbi from the active map to the free pool for reuse;
     * the caller must have already cleared the database with
     * mdb_drop(dbi, 0) */
    void recycle_dbi(BucketCacheEntry<D, B, YP>* bucket) {
      auto& part = parts[partition_ix(bucket)];
      std::lock_guard lk(part.mtx);
      auto it = part.dbi_map.find(bucket->name);
      if (it != part.dbi_map.end()) {
	part.free_dbis.push_back(it->second);
	part.dbi_map.erase(it);
      }
    }

    const std::string& get_root() const { return database_root; }

    size_t total_dbi_map_size() const {
      size_t total = 0;
      for (auto& p : parts) {
	std::lock_guard lk(const_cast<std::mutex&>(p.mtx));
	total += p.dbi_map.size();
      }
      return total;
    }

    size_t total_free_dbis() const {
      size_t total = 0;
      for (auto& p : parts) {
	std::lock_guard lk(const_cast<std::mutex&>(p.mtx));
	total += p.free_dbis.size();
      }
      return total;
    }
  } lmdbs;

  std::unique_ptr<Notify> un;

  /* the driver's half of revalidation;  none, the fill is trusted */
  Revalidation<B>* rv{nullptr};

  /* The fills in the background, on threads of their own:  a fill waits
   * on the driver's fill threads, so it cannot be one of their tasks. */
  struct FillJob {
    BucketCacheEntry<D, B, YP>* b;	/* a ref is held */
    std::shared_ptr<Filling> f;		/* none, and it reads `prefix` */
    std::unique_ptr<B> bucket;
    std::string prefix{};
  };
  static constexpr size_t FILL_WORKERS = 4;
  std::mutex fill_mtx;
  std::condition_variable fill_cv;
  std::deque<FillJob> fill_jobs;
  std::vector<std::shared_ptr<Filling>> fill_running;
  std::vector<std::thread> fill_workers;
  bool fill_stopping{true};

public:
  OwnChanges own_changes;
  Traversals traversals;

  /* what revalidation did, for tests and the curious */
  std::atomic<uint64_t> dir_check_count{0};
  std::atomic<uint64_t> reconcile_count{0};
  std::atomic<uint64_t> entry_check_count{0};
  std::atomic<uint64_t> rebuild_count{0};
  std::atomic<uint64_t> split_read_count{0};

  /* names in a directory from which it is read, and compared, by several
   * threads;  and, for tests, what such a read found */
  size_t split_from{100000};
  std::function<void(ChildNames&)> split_read_hook;

  /* `r` outlives the cache;  set once, before the first listing.  The
   * threads of the background fills are made here, as the driver's fill
   * threads are, by a thread that holds no raised capability. */
  void set_revalidation(Revalidation<B>* r) {
    rv = r;
    std::lock_guard l{fill_mtx};
    if (rv && fill_workers.empty()) {
      fill_stopping = false;
      for (size_t i = 0; i < FILL_WORKERS; ++i) {
	fill_workers.push_back(
	  make_named_thread("list_fill", [this] { fill_worker(); }));
      }
    }
  }

  /* for tests:  whether the bucket is cached, and its fill done */
  bool filled(const DoutPrefixProvider* dpp, const std::string& name) {
    auto [b, flags] = get_bucket(dpp, name, FLAG_LOCK);
    if (!b) {
      return false;
    }
    const bool ret = b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED;
    b->mtx.unlock();
    lru.unref(b, cohort::lru::FLAG_NONE);
    return ret;
  }

  /* for tests:  called by a background fill before it reads (0), and
   * before each batch of rows is stored (1);  and by a listing that has
   * found a directory or an entry changed, before it takes the lock (2);  and
   * by one that has read a directory's names, before it compares them (3) */
  std::function<void(int)> fill_hook;

  /* End the background fills and their threads.  Before anything they use
   * goes;  a listing after this makes its own fill. */
  void stop_fills() {
    std::vector<std::thread> joining;
    std::deque<FillJob> dropped;
    {
      std::lock_guard l{fill_mtx};
      fill_stopping = true;
      joining.swap(fill_workers);
      dropped.swap(fill_jobs);
      for (auto& f : fill_running) {
	f->cancel();
      }
    }
    fill_cv.notify_all();
    for (auto& t : joining) {
      t.join();
    }
    for (auto& j : dropped) {
      if (j.f) {
	j.f->cancel();
      }
      lru.unref(j.b, cohort::lru::FLAG_NONE);
    }
  }

public:
  BucketCache(D* driver, std::string bucket_root, std::string database_root,
              std::string notification_option,
	      uint32_t max_buckets=100, uint8_t max_lanes=3,
	      uint8_t max_partitions=3, uint8_t lmdb_count=3,
	      bool use_inotify=false)
    : driver(driver), bucket_root(bucket_root), max_buckets(max_buckets),
      notification_option(notification_option),
      lru(max_lanes, max_buckets/max_lanes),
      cache(max_lanes, max_buckets/max_partitions),
      rp(bucket_root),
      lmdbs(driver->ctx(), database_root, lmdb_count, max_buckets),
      un(Notify::factory(this, bucket_root, notification_option, use_inotify))
    {
      if (! (sf::exists(rp) && sf::is_directory(rp))) {
	std::cerr << fmt::format("{} bucket root {} invalid", __func__,
				 bucket_root) << std::endl;
	exit(1);
      }

      sf::path dp{database_root};
      if (! (sf::exists(dp) && sf::is_directory(dp))) {
	std::cerr << fmt::format("{} database root {} invalid", __func__,
				 database_root) << std::endl;
	exit(1);
      }
    }

  ~BucketCache() {
    /* the background fills hold refs, and use everything below */
    stop_fills();

    /* Stop the inotify thread first to prevent it from accessing
     * cache entries while we're draining them. This prevents
     * heap-use-after-free errors. */
    un.reset();

    /* Clean up all cached bucket entries to prevent memory leaks.
     * Drain the AVL cache and unref each entry to trigger deletion.
     *
     * Entries should have refcount=1 (sentinel state) after normal use
     * because every public method that calls get_bucket() uses a scope_guard
     * to pair lru.unref() with the get_bucket() ref on all paths (including
     * exceptions). When we call unref here, the refcount goes to 0 and the
     * entry is deleted.
     *
     * The drain() method safely removes all entries
     * from the AVL cache partitions and calls the supplied lambda on each,
     * allowing proper cleanup without accessing private members. */
    cache.drain([this](BucketCacheEntry<D, B, YP>* entry) {
      lru.unref(entry, cohort::lru::FLAG_NONE);
    }, cache.FLAG_LOCK);
  }

  static constexpr uint32_t FLAG_NONE     = 0x0000;
  static constexpr uint32_t FLAG_CREATE   = 0x0001;
  static constexpr uint32_t FLAG_LOCK     = 0x0002;

  typedef std::tuple<BucketCacheEntry<D, B, YP>*, uint32_t> GetBucketResult;

  GetBucketResult get_bucket(const DoutPrefixProvider* dpp, const std::string& name, uint32_t flags)
    {
      /* this fn returns a bucket locked appropriately, having atomically
       * found or inserted the required BucketCacheEntry in_avl*/
      BucketCacheEntry<D, B, YP>* b{nullptr};
      typename BucketCacheEntry<D, B, YP>::Factory fac(this, name);
      typename BucketCacheEntry<D, B, YP>::bucket_avl_cache::Latch lat;
      uint32_t iflags{cohort::lru::FLAG_INITIAL};
      GetBucketResult result{nullptr, 0};

    retry:
      b = cache.find_latch(fac.hk /* partition selector */,
			   name /* key */, lat /* serializer */, BucketCacheEntry<D, B, YP>::bucket_avl_cache::FLAG_LOCK);
      /* LATCHED */
      if (b) {
	b->mtx.lock();
	if (b->deleted() ||
	    ! lru.ref(b, cohort::lru::FLAG_INITIAL)) {
	  /* lru ref failed:  b is being evicted.  Its mutex is released
	   * before the latch, because the latch is what keeps the eviction
	   * from completing -- it removes b from this partition, under this
	   * lock, before recycling it, and a recycle constructs a new mutex
	   * in place.  Released after the latch, the unlock could land on
	   * that new mutex, which nobody holds, and leave it unusable. */
	  b->mtx.unlock();
	  lat.lock->unlock();
	  goto retry;
	}
	lat.lock->unlock();
	/* LOCKED */
      } else {
	/* BucketCacheEntry not in cache */
	if (! (flags & BucketCache<D, B, YP>::FLAG_CREATE)) {
          /* the caller does not want to instantiate a new cache
	   * entry (i.e., only wants to notify on an existing one) */
        lat.lock->unlock();
        return result;
        }
	/* we need to create it */
	b = static_cast<BucketCacheEntry<D, B, YP>*>(
	  lru.insert(&fac, cohort::lru::Edge::MRU, iflags));
	if (b) [[likely]] {
	  ldpp_dout(dpp, 2) << "BucketCache: "
	    << (iflags & cohort::lru::FLAG_RECYCLE ? "recycled" : "allocated new")
	    << " entry, LRU total=" << lru.get_size()
	    << " (q=" << lru.get_q_size()
	    << " active=" << lru.get_active_size() << ")"
	    << ", bucket=" << name << dendl;
	  b->mtx.lock();

	  /* attach bucket to an lmdb partition and prepare it for i/o */
	  auto& env = lmdbs.get_sp_env(b);
	  auto cmp = B::lmdb_cmp();
	  auto dbi_opt = lmdbs.get_dbi(b, [&]() {
	    return cmp
	      ? env->openDB(b->name, MDB_CREATE, cmp)
	      : env->openDB(b->name, MDB_CREATE);
	  });
	  if (!dbi_opt) {
	    b->mtx.unlock();
	    lat.lock->unlock();
	    return result;
	  }
	  b->set_env(env, *dbi_opt);

	  if (! (iflags & cohort::lru::FLAG_RECYCLE)) [[likely]] {
	    /* inserts at cached insert iterator, releasing latch */
	    cache.insert_latched(b, lat, BucketCacheEntry<D, B, YP>::bucket_avl_cache::FLAG_UNLOCK);
	  } else {
	    /* recycle invalidated the cached insert position, but the latch's
	     * partition lock still guards this partition; hold it across the
	     * insert so we don't race concurrent tree ops, then release it */
	    cache.insert(fac.hk, b, BucketCacheEntry<D, B, YP>::bucket_avl_cache::FLAG_NONE);
	    lat.lock->unlock(); /* !LATCHED */
	  }
	  get<1>(result) |= BucketCache<D, B, YP>::FLAG_CREATE;
	} else {
	  /* XXX lru allocate failed? seems impossible--that would mean that
	   * fallback to the allocator also failed, and maybe we should abend */
	  lat.lock->unlock();
	  goto retry; /* !LATCHED */
	}
      } /* have BucketCacheEntry */

      if (! (flags & BucketCache<D, B, YP>::FLAG_LOCK)) {
	b->mtx.unlock();
      }
      get<0>(result) = b;
      return result;
    } /* get_bucket */

  static inline std::string concat_key(const rgw_obj_index_key& k) {
    std::string k_str;
    k_str.reserve(k.name.size() + 1 + k.instance.size());
    k_str += k.name;
    k_str += '\0';
    k_str += k.instance;
    return k_str;
  }

  /* The fill's recorder:  directories into the entry's records, and the
   * stat of the entry the next callback carries. */
  struct Recorder final : FillRecorder {
    std::map<std::string, DirRecord>& dirs;
    const size_t split;
    std::string pending_name;
    EntryStat pending;

    /* told of each directory before it is read */
    std::function<void(const std::string&)> on_dir;

    explicit Recorder(BucketCacheEntry<D, B, YP>* b)
      : dirs(b->dirs), split(b->bc->split_from) {}
    /* for a fill in the background, which does not hold the entry's lock */
    Recorder(std::map<std::string, DirRecord>& dirs, size_t split)
      : dirs(dirs), split(split) {}
    void directory(const std::string& prefix, const DirStat& st) override {
      if (on_dir) {
	on_dir(prefix);
      }
      auto& r = dirs[prefix];
      r.set(st);
      r.read_seq = revalidation_seq();
      r.baseline = true;
      r.provisional_ns.reset();
    }
    void entry(const std::string& name, const EntryStat& st) override {
      pending_name = name;
      pending = st;
    }
    size_t split_from() const override { return split; }
    void positions(const std::string& prefix, std::vector<int64_t>&& names,
		   std::vector<int64_t>&& versions) override {
      using Positions = const std::vector<int64_t>;
      auto& r = dirs[prefix];
      r.positions = names.empty() ? nullptr
	: std::make_shared<Positions>(std::move(names));
      r.vpositions = versions.empty() ? nullptr
	: std::make_shared<Positions>(std::move(versions));
    }
    /* the recorded stat for the entry `name`, unknown if none was
     * reported for it */
    EntryStat take(const std::string& name) {
      EntryStat st;
      if (name == pending_name) {
	st = pending;
	pending_name.clear();
      }
      return st;
    }
  };

  bool revalidating(B* sal_bucket) const {
    return rv && rv->applies(sal_bucket);
  }

  void fill_worker() {
    for (;;) {
      FillJob j;
      {
	std::unique_lock l{fill_mtx};
	fill_cv.wait(l, [this] { return fill_stopping || !fill_jobs.empty(); });
	if (fill_stopping) {
	  return;
	}
	j = std::move(fill_jobs.front());
	fill_jobs.pop_front();
	if (j.f) {
	  fill_running.push_back(j.f);
	}
      }
      if (j.f) {
	background_fill(j);
	std::lock_guard l{fill_mtx};
	std::erase(fill_running, j.f);
      } else {
	background_recheck(j);
      }
      j.bucket.reset();
      lru.unref(j.b, cohort::lru::FLAG_NONE);
    }
  }

  /* Read a directory again before its provisional interval is over, so that
   * no listing waits for it.  One of a bucket at a time;  one that no
   * thread takes in time is read by the listing that finds it overdue. */
  void start_recheck(BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		     const std::string& prefix) {
    {
      lock_guard lk{b->mtx};
      if (b->rechecking || b->reading.contains(prefix)) {
	return;
      }
      b->rechecking = true;
    }
    auto bucket = rv->detach(sal_bucket);
    if (bucket) {
      std::lock_guard l{fill_mtx};
      if (!fill_stopping && lru.ref(b, cohort::lru::FLAG_INITIAL)) {
	fill_jobs.push_back({b, nullptr, std::move(bucket), prefix});
	fill_cv.notify_one();
	return;
      }
    }
    lock_guard lk{b->mtx};
    b->rechecking = false;
  }

  void background_recheck(FillJob& j) {
    NoDoutPrefix ndp(driver->ctx(), dout_subsys);
    try {
      /* one that only a refill can bring up to date is left to a listing */
      (void) refresh_dir(&ndp, null_yield, j.b, j.bucket.get(),
			 {j.prefix, std::nullopt}, revalidation_seq(), 0);
    } catch (const std::exception& e) {
      ldpp_dout(&ndp, 0) << "BucketCache: reading " << j.b->name << "/"
	<< j.prefix << ": " << e.what() << dendl;
    }
    lock_guard lk{j.b->mtx};
    j.b->rechecking = false;
  }

  /* Hand the fill of `b` to a thread;  false where none will take it, and
   * the fill is the caller's.  LOCKED. */
  bool start_fill(const DoutPrefixProvider* dpp, BucketCacheEntry<D, B, YP>* b,
		  B* sal_bucket) {
    auto bucket = rv->detach(sal_bucket);
    if (!bucket) {
      return false;
    }
    std::lock_guard l{fill_mtx};
    if (fill_stopping || !lru.ref(b, cohort::lru::FLAG_INITIAL)) {
      return false;
    }
    auto f = std::make_shared<Filling>();
    rv->locate(sal_bucket, f->root, f->versions);
    f->records = revalidating(sal_bucket);
    try {
      auto txn = b->env->getRWTransaction();
      mdb_drop(*txn, b->dbi, 0);
      txn->commit();
      b->dirs.clear();
      b->fs_root.clear();
      fill_jobs.push_back({b, f, std::move(bucket)});
    } catch (...) {
      lru.unref(b, cohort::lru::FLAG_NONE);
      throw;
    }
    b->filling = std::move(f);
    fill_cv.notify_one();
    return true;
  }

  /* The records of a fill in the background become the entry's.  A
   * directory RGW changed meanwhile is recorded as RGW left it, and is
   * provisional since, as note_own_change() has it.  One the fill did not
   * reach RGW made, and perhaps those above it.  LOCKED. */
  void take_records(BucketCacheEntry<D, B, YP>* b, Filling& f,
		    std::map<std::string, DirRecord>&& dirs) {
    b->dirs = std::move(dirs);
    b->fs_root = f.root;
    b->fs_versions = f.versions;
    std::map<std::string, DirRecord> own;
    {
      std::lock_guard l{f.m};
      own.swap(f.own);
    }
    for (const auto& [prefix, r] : own) {
      bool added = b->dirs.insert_or_assign(prefix, r).second;
      for (std::string p{prefix}; added && !p.empty();) {
	p = parent_prefix(std::string_view{p}.substr(0, p.size() - 1));
	auto [it, inserted] = b->dirs.try_emplace(p);
	added = inserted;
	if (added) {
	  it->second = own_record(f.root, f.versions, p, *r.provisional_ns);
	}
      }
    }
  }

  /* the record of a directory RGW changed:  see note_own_change() */
  DirRecord own_record(const std::string& root, bool versions,
		       const std::string& prefix, int64_t since) {
    DirRecord r;
    DirStat st;
    r.baseline = !root.empty() &&
      (rv->stat_dir_at(nullptr, root, versions, prefix, st) == 0);
    if (r.baseline) {
      r.set_own(st);
      r.baseline = true;
    }
    r.provisional_ns = since;
    return r;
  }

  /* What fill() does for FILL_CACHE_FLAG_FIXUP_CURRENT, for these names:
   * one with no current row is currently its newest delete marker. */
  int fixup_current(BucketCacheEntry<D, B, YP>* b, Filling& f,
		    const std::vector<std::string>& names) {
    using namespace LMDBSafe;
    static constexpr size_t BATCH = 1024;
    for (size_t i = 0; i < names.size(); i += BATCH) {
      std::vector<std::pair<std::string, std::string>> rows;
      auto txn = b->env->getRWTransaction();
      {
	std::lock_guard l{f.m};
	if (f.cancelled) {
	  return -ECANCELED;
	}
      }
      {
	auto cursor = txn->getCursor(b->dbi);
	for (size_t n = i; n < std::min(i + BATCH, names.size()); ++n) {
	  const std::string start = names[n] + '\0';
	  MDBOutVal key, data;
	  bool current = false;
	  std::optional<std::pair<rgw_bucket_dir_entry, EntryStat>> newest;
	  for (int rc = cursor.lower_bound(MDBInVal(start), key, data);
	       (rc == 0) && key.get<std::string_view>().starts_with(start);
	       rc = cursor.get(key, data, MDB_NEXT)) {
	    rgw_bucket_dir_entry bde{};
	    EntryStat st;
	    if (deser_entry(data.get<std::string_view>(), bde, &st).code !=
		std::errc{0}) {
	      continue;
	    }
	    if (bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT) {
	      current = true;
	      break;
	    }
	    if ((bde.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) &&
		(!newest || (bde.key.instance > newest->first.key.instance))) {
	      newest.emplace(std::move(bde), st);
	    }
	  }
	  if (!current && newest) {
	    auto& [bde, st] = *newest;
	    bde.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
	    std::string v;
	    if (ser_entry(bde, st, v).code == std::errc{0}) {
	      rows.emplace_back(concat_key(bde.key), std::move(v));
	    }
	  }
	}
      }
      for (const auto& [k, v] : rows) {
	txn->put(b->dbi, k, v);
      }
      txn->commit();
    }
    return 0;
  }

  /* A fill's row.  A version is linked into .versions/ before its file is
   * replaced or removed, so a fill may find it in both places.  It is the
   * current one, as the file, which was read first, has it:  without that
   * row the name would have none. */
  template <typename TxnT>
  static void put_filled(TxnT& txn, LMDBSafe::MDBDbi& dbi, uint16_t flags,
			 const std::string& k, const std::string& v) {
    LMDBSafe::MDBOutVal there;
    if ((flags & rgw_bucket_dir_entry::FLAG_VER) &&
	!(flags & rgw_bucket_dir_entry::FLAG_CURRENT) &&
	(txn->get(dbi, LMDBSafe::MDBInVal(k), there) == 0)) {
      return;
    }
    txn->put(dbi, k, v);
  }

  /* Read every row of `name` from the tree again.  LOCKED. */
  int reread_versions(const DoutPrefixProvider* dpp,
		      BucketCacheEntry<D, B, YP>* b, B* sal_bucket, Filling& f,
		      const std::string& name) {
    std::vector<rgw_bucket_dir_entry> rows;
    const list_bucket_each_t each = [&](const rgw_bucket_dir_entry& bde) {
      if (bde.key.name != name) {
	return false;
      }
      rows.push_back(bde);
      return true;
    };
    const int ret = rv->list_direct(dpp, null_yield, sal_bucket, f, name, each,
				    1, nullptr, true,
				    revalidation_seq());
    if (ret < 0) {
      return ret;
    }
    auto txn = b->env->getRWTransaction();
    remove_entries_pred_t all = [](const rgw_bucket_dir_entry&) {
      return true;
    };
    (void) take_entries(dpp, txn, b->dbi, name, all, 0, nullptr);
    for (const auto& bde : rows) {
      std::string v;
      if (ser_entry(bde, v).code != std::errc{0}) {
	return -EIO;
      }
      txn->put(b->dbi, concat_key(bde.key), v);
    }
    txn->commit();
    return 0;
  }

  /* The fill, a batch of rows to a transaction:  the writers of this and
   * of every other bucket in the same environment wait for a batch, and
   * not for the fill.
   *
   * What RGW changes meanwhile is in f->changed before it is in the
   * database, and the fill stores no row of a name that is there, or of
   * a version where names have them:  the one it read may be the older.  Asked inside the transaction, so that a
   * change noted after the question is stored after the batch. */
  void background_fill(FillJob& j) {
    static constexpr size_t BATCH = 4096;
    NoDoutPrefix ndp(driver->ctx(), dout_subsys);
    const DoutPrefixProvider* dpp = &ndp;
    auto* b = j.b;
    Filling& f = *j.f;
    int rc = 0;
    try {
      struct Row {
	std::string key, value;
	uint16_t flags;
      };
      std::vector<Row> rows;
      rows.reserve(BATCH);
      std::vector<std::string> marked;	/* names with a delete marker */
      std::map<std::string, DirRecord> dirs;
      Recorder rec{dirs, split_from};
      const auto flush = [&]() -> int {
	if (fill_hook) {
	  fill_hook(1);
	}
	auto txn = b->env->getRWTransaction();
	{
	  std::lock_guard l{f.m};
	  if (f.cancelled) {
	    return -ECANCELED;
	  }
	  if (!f.changed.empty()) {
	    std::erase_if(rows, [&f](const auto& r) {
	      if (f.stale(r.key)) {
		return true;
	      }
	      /* The current version of a name that RGW wrote since, and not
	       * the one it replaced:  another gateway did, between this read
	       * and that write.  RGW's is current now. */
	      if (!f.versions ||
		  !(r.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
		return false;
	      }
	      const std::string name = r.key.substr(0, r.key.find('\0'));
	      if (!f.changed.contains(name)) {
		return false;
	      }
	      f.reread.insert(name);
	      return true;
	    });
	  }
	}
	for (const auto& r : rows) {
	  put_filled(txn, b->dbi, r.flags, r.key, r.value);
	}
	txn->commit();
	f.rows += rows.size();
	rows.clear();
	return 0;
      };
      fill_cache_cb_t put =
	[&](const DoutPrefixProvider*, rgw_bucket_dir_entry& bde) -> int {
	  if (f.cancelled) {
	    return -ECANCELED;
	  }
	  std::string v;
	  if (ser_entry(bde, rec.take(bde.key.name), v).code != std::errc{0}) {
	    return -EIO;
	  }
	  if ((bde.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) &&
	      !(bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT) &&
	      (marked.empty() || (marked.back() != bde.key.name))) {
	    marked.push_back(bde.key.name);
	  }
	  rows.push_back({concat_key(bde.key), std::move(v), bde.flags});
	  return (rows.size() < BATCH) ? 0 : flush();
	};
      if (fill_hook) {
	fill_hook(0);
      }
      rc = rv->fill_detached(dpp, j.bucket.get(), put,
			     f.records ? &rec : nullptr);
      if (rc >= 0) {
	const bool fixup = rc & FILL_CACHE_FLAG_FIXUP_CURRENT;
	rc = flush();
	if ((rc == 0) && fixup) {
	  rc = fixup_current(b, f, marked);
	}
      }

      unique_lock ulk{b->mtx};
      if ((rc >= 0) && !f.cancelled && (b->filling == j.f)) {
	if (f.records) {
	  take_records(b, f, std::move(dirs));
	}
	/* names whose rows a change moved or took away, and may have
	 * looked for before the fill had stored them */
	std::set<std::string> reread;
	{
	  std::lock_guard l{f.m};
	  reread.swap(f.reread);
	}
	for (const auto& name : reread) {
	  if (f.versions) {
	    rc = reread_versions(dpp, b, j.bucket.get(), f, name);
	    if (rc < 0) {
	      break;
	    }
	  } else {
	    (void) rebuild_entry(dpp, null_yield, b, j.bucket.get(), name);
	  }
	}
	if (rc >= 0) {
	  b->flags |= BucketCacheEntry<D, B, YP>::FLAG_FILLED;
	  b->filling.reset();
	  un->add_watch(b->name, b);
	} else {
	  b->dirs.clear();
	  b->fs_root.clear();
	}
      }
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: fill failed for " << b->name << ": "
	<< e.what() << dendl;
      rc = -EIO;
    }
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      ceph::coarse_mono_clock::now() - f.started).count();
    ldpp_dout(dpp, ((rc < 0) && !f.cancelled) ? 0 : 2)
      << "BucketCache: background fill of bucket=" << b->name << " rc=" << rc
      << " rows=" << f.rows << " in " << ms << " ms" << dendl;
    f.finish(rc);
  }

  /* A fill that fails leaves the bucket unfilled:  what it had read by then
   * is not the bucket's listing, and is not to be taken for it. */
  int fill(const DoutPrefixProvider* dpp, BucketCacheEntry<D, B, YP>* bucket,
	    B* sal_bucket, uint32_t flags, optional_yield y) /* assert: LOCKED */
  {
    if (bucket->filling) {
      bucket->filling->cancel();
      bucket->filling.reset();
    }
    bucket->flags &= ~BucketCacheEntry<D, B, YP>::FLAG_FILLED;
    try {
      auto txn = bucket->env->getRWTransaction();

      /* clear stale data from a prior hiwat eviction before repopulating */
      mdb_drop(*txn, bucket->dbi, 0);
      bucket->dirs.clear();
      bucket->fs_root.clear();
      if (revalidating(sal_bucket)) {
	rv->locate(sal_bucket, bucket->fs_root, bucket->fs_versions);
      }

      Recorder rec{bucket};
      /* with the driver's hooks the watcher follows the tree:  each
       * directory is watched as the fill reaches it */
      const bool tree = watching_tree();
      if (tree) {
	rec.on_dir = watch_dir(bucket);
      }
      auto put =
	[&](const DoutPrefixProvider* dpp, rgw_bucket_dir_entry& bde) -> int {
	  std::string ser_data;
	  if (ser_entry(bde, rec.take(bde.key.name), ser_data).code !=
	      std::errc{0}) {
	    return -EIO;
	  }
	  put_filled(txn, bucket->dbi, bde.flags, concat_key(bde.key),
		     ser_data);
	  return 0;
	};

      /* instruct the bucket provider to enumerate all entries,
       * in any order */
      auto rc = (revalidating(sal_bucket) || tree)
	? rv->fill(dpp, y, sal_bucket, fill_cache_cb_t{put}, rec)
	: sal_bucket->fill_cache(dpp, y, put);
      if (rc < 0) {
	ldpp_dout(dpp, 0) << "BucketCache: fill failed for " << bucket->name
	  << ": " << cpp_strerror(-rc) << dendl;
	txn->abort();
	bucket->dirs.clear();
	bucket->fs_root.clear();
	return rc;
      }

      /* fixup FLAG_CURRENT for orphaned delete markers: iterate LMDB
       * entries in key order (contiguous by object name).  For each
       * key group, if no entry has FLAG_CURRENT, find the newest
       * delete marker and add FLAG_CURRENT to it.
       *
       * Only needed for backends that don't track current version
       * via symlink (e.g. NSFS with .versions/ directory). */
      if (rc & FILL_CACHE_FLAG_FIXUP_CURRENT) {
        auto cursor = txn->getCursor(bucket->dbi);
        LMDBSafe::MDBOutVal ckey, cdata;
        if (cursor.get(ckey, cdata, MDB_FIRST) == 0) {
          std::string prev_name;
          bool group_has_current = false;
          std::string best_dm_concat_k;
          std::string best_dm_data;
          std::string best_dm_instance;

          auto flush_group = [&]() {
            if (!group_has_current && !best_dm_concat_k.empty()) {
              /* rewrite the newest DM entry with FLAG_CURRENT added */
              rgw_bucket_dir_entry bde{};
	      EntryStat st;
              if (deser_entry(best_dm_data, bde, &st).code == std::errc{0}) {
                bde.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
                std::string new_data;
                (void) ser_entry(bde, st, new_data);
                txn->put(bucket->dbi, best_dm_concat_k, new_data);
              }
            }
          };

          do {
            std::string_view svk = ckey.get<std::string_view>();
            std::string_view svv = cdata.get<std::string_view>();
            /* extract object name (before first '\0') */
            auto nul = svk.find('\0');
            std::string name(svk.substr(0, nul));
            std::string instance(nul != std::string_view::npos
                                 ? svk.substr(nul + 1) : "");

            if (name != prev_name) {
              flush_group();
              prev_name = name;
              group_has_current = false;
              best_dm_concat_k.clear();
              best_dm_data.clear();
              best_dm_instance.clear();
            }

            /* deserialize just the flags (last field) — quick check */
            rgw_bucket_dir_entry bde{};
            if (deser_entry(svv, bde).code != std::errc{0}) {
              continue;
            }

            if (bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT) {
              group_has_current = true;
            } else if ((bde.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) &&
                       (bde.flags & rgw_bucket_dir_entry::FLAG_VER)) {
              /* candidate orphaned DM — keep if newest */
              if (best_dm_instance.empty() || instance > best_dm_instance) {
                best_dm_concat_k = std::string(svk);
                best_dm_data = std::string(svv);
                best_dm_instance = instance;
              }
            }
          } while (cursor.get(ckey, cdata, MDB_NEXT) == 0);
          flush_group();
        }
      } /* FILL_CACHE_FLAG_FIXUP_CURRENT */

      txn->commit();
      bucket->flags |= BucketCacheEntry<D, B, YP>::FLAG_FILLED;
      if (!tree) {
	un->add_watch(bucket->name, bucket);
      }
      return rc;
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: fill failed for "
	<< bucket->name << ": " << e.what() << dendl;
      bucket->dirs.clear();
      bucket->fs_root.clear();
      return -EIO;
    }
    } /* fill */

  int list_bucket(const DoutPrefixProvider* dpp, optional_yield y, B* sal_bucket,
		  std::string marker, list_bucket_each_t each_func,
		  size_t expect = 0, std::string* skip_to = nullptr,
		  bool versions = true, uint64_t began = 0) {
    /* `versions`:  false where each_func passes over every row but a
     * current object's, which a walk of the tree then need not read.
     *
     * `expect`:  how many entries the caller is likely to take, 0 where
     * it cannot say;  it bounds what a revalidating walk reads ahead.
     *
     * `skip_to`:  where each_func leaves a key here, one after the entry
     * it was given, the walk goes on from the first entry at or after it,
     * and clears it.  What lies between is neither read nor checked.
     *
     * `began`:  by revalidation_seq(), when the listing began that this is
     * a page of, 0 where that is this page.  A directory read since then
     * is not checked again:  the listing has what was there when it began,
     * and of what others change after that, what a read happened to find.
     * So a listing reads a directory for others' changes once, however
     * often they come.  RGW's own changes are in the cache at once. */
    if (began == 0) {
      began = revalidation_seq();
    }

    using namespace LMDBSafe;

    GetBucketResult gbr;
    try {
      gbr = get_bucket(dpp, sal_bucket->get_name(),
		   BucketCache<D, B, YP>::FLAG_LOCK | BucketCache<D, B, YP>::FLAG_CREATE);
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: get_bucket failed for "
	<< sal_bucket->get_name() << ": " << e.what() << dendl;
      return -EIO;
    }
    auto [b /* BucketCacheEntry */, flags] = gbr;
    if (!b) {
      ldpp_dout(dpp, 0) << "BucketCache: get_bucket returned null for "
	<< sal_bucket->get_name() << dendl;
      return -EIO;
    }
    auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
    unique_lock ulk{b->mtx, std::adopt_lock};
    const auto unfilled = [b] {
      return !(b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED);
    };
    if (unfilled() && rv && !watching_tree()) {
      if (const auto wait = rv->fill_wait(sal_bucket)) {
	try {
	  if (!b->filling || b->filling->retry()) {
	    ldpp_dout(dpp, 2) << "BucketCache: filling bucket="
	      << sal_bucket->get_name() << " in the background" << dendl;
	    if (!start_fill(dpp, b, sal_bucket)) {
	      b->filling.reset();
	    }
	  }
	} catch (const std::exception& e) {
	  ldpp_dout(dpp, 0) << "BucketCache: fill failed for "
	    << sal_bucket->get_name() << ": " << e.what() << dendl;
	  return -EIO;
	}
	if (auto f = b->filling) {
	  ulk.unlock();
	  if (!f->wait_until(f->started + *wait)) {
	    return rv->list_direct(dpp, y, sal_bucket, *f, marker, each_func,
				   expect, skip_to, versions, began);
	  }
	  ulk.lock();
	}
      } else {
	/* one begun before this bucket's listings came to wait for it */
	while (auto f = b->filling) {
	  ulk.unlock();
	  f->wait();
	  ulk.lock();
	  if (b->filling == f) {
	    break;
	  }
	}
      }
    }
    if (unfilled()) {
      /* bulk load into lmdb cache */
      ldpp_dout(dpp, 2) << "BucketCache: filling bucket=" << sal_bucket->get_name()
	<< (flags & BucketCache<D, B, YP>::FLAG_CREATE ? " (new entry)" : " (refill)") << dendl;
      const int rc = fill(dpp, b, sal_bucket, FLAG_NONE, y);
      if (rc < 0) {
	return rc;
      }
    }
    /* display them */
    ulk.unlock();
    /*! LOCKED */

    if (revalidating(sal_bucket)) {
      return walk_revalidating(dpp, y, b, sal_bucket, marker, each_func,
			       expect, skip_to, began);
    }

    try {
      auto txn = b->env->getROTransaction();
      auto cursor=txn->getCursor(b->dbi);
      MDBOutVal key, data;
      bool again{true};

      const auto proc_result = [&]() {
        zpp::bits::errc errc{};
        rgw_bucket_dir_entry bde{};
        /* XXX we may not need to recover the cache key */
        std::string_view svk __attribute__((unused)) =
          key.get<string_view>(); // {name, instance, [ns]}
        std::string_view svv = data.get<string_view>();
        errc = deser_entry(svv, bde);
        if (errc.code != std::errc{0}) {
	  ldpp_dout(dpp, 0) << "BucketCache: deserialization error listing "
	    << sal_bucket->get_name()
	    << " errc=" << static_cast<int>(errc.code) << dendl;
          return;
        }
        again = each_func(bde);
      };

      if (! marker.empty()) {
	MDBInVal k(marker);
	auto rc = cursor.lower_bound(k, key, data);
	if (rc == MDB_NOTFOUND) {
	  /* no key sorts after k/marker, so there is nothing to do */
	  return 0;
	}
	proc_result();
      } else {
	/* position at start of index */
	auto rc = cursor.get(key, data, MDB_FIRST);
	if (rc == MDB_NOTFOUND) {
	  /* no initial key */
	  return 0;
	}
	if (rc == MDB_SUCCESS) {
	  proc_result();
	}
      }
      const auto next = [&]() {
	if (skip_to && !skip_to->empty()) {
	  const std::string to = std::exchange(*skip_to, {});
	  return cursor.lower_bound(MDBInVal(to), key, data);
	}
	return cursor.get(key, data, MDB_NEXT);
      };
      while (again && (next() == MDB_SUCCESS)) {
	proc_result();
      }
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: LMDB error listing "
	<< sal_bucket->get_name() << ": " << e.what() << dendl;
      return -EIO;
    }

    return 0;
  } /* list_bucket */

  /* ---- revalidation:  the walk ---- */

  static bool namespaced(std::string_view name) {
    if (name.empty() || name.front() != '_') {
      return false;
    }
    std::string n, ns;
    rgw_obj_key::parse_index_key(std::string{name}, &n, &ns);
    return !ns.empty();
  }

  /* Whether an entry is backed by a file in its directory:  an
   * unversioned entry, or a current one that is not a delete marker.  A
   * noncurrent version and a delete marker live in .versions/, so reading
   * the directory says nothing about them. */
  static bool file_backed(uint16_t flags) {
    if (!(flags & rgw_bucket_dir_entry::FLAG_VER)) {
      return true;
    }
    return (flags & rgw_bucket_dir_entry::FLAG_CURRENT) &&
      !(flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER);
  }
  static bool file_backed(const rgw_bucket_dir_entry& e) {
    return file_backed(e.flags);
  }

  /* Whether a listing compares this entry with its file:  a current
   * object held by a file of its own.  Not a directory's object, whose
   * data is its sentinel's;  not a delete marker or a noncurrent version,
   * which no filesystem client writes;  not a namespaced entry. */
  static bool compares(const rgw_bucket_dir_entry& bde, std::string_view name) {
    if (name.empty() || (name.back() == '/') || namespaced(name)) {
      return false;
    }
    if (bde.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) {
      return false;
    }
    if ((bde.flags & rgw_bucket_dir_entry::FLAG_VER) &&
	!(bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
      return false;
    }
    return true;
  }

  /* a directory to be read, and its stat where it has one */
  struct ChangedDir {
    std::string prefix;
    std::optional<DirStat> st;
  };

  /* Whether the directory's record, as it is now, has it as `st`, or as
   * RGW's own change left it since. */
  bool recorded(BucketCacheEntry<D, B, YP>* b, const std::string& prefix,
		const DirStat& st, int64_t prov_ns) {
    lock_guard lk{b->mtx};
    return recorded_locked(b, prefix, st, prov_ns);
  }

  bool recorded_locked(BucketCacheEntry<D, B, YP>* b, const std::string& prefix,
		       const DirStat& st, int64_t prov_ns) {
    const auto it = b->dirs.find(prefix);
    if (it == b->dirs.end()) {
      return false;
    }
    const auto& r = it->second;
    if (!r.provisional_ns) {
      return r.baseline && !r.racy && (st == r.st);
    }
    return ((revalidation_now_ns() - *r.provisional_ns) < prov_ns) &&
      r.baseline && !r.racy && r.covers(st);
  }

  /* The recorded directories the walk enters from the name `after`
   * through `upto` -- every one after `after` where `upto` is none -- and
   * those on the path to `upto` (to `after`, where none).  Each is checked
   * once a page (`checked`):  one stat, compared with its record.  Those
   * changed, gone, or provisional for longer than `prov_ns` are added to
   * `changed`, to be read.
   *
   * One read since the listing began (`began`) has what was there when it
   * was asked for, and is not checked.  Where one has changed, the
   * change may be RGW's, not recorded yet:  see OwnChanges.  One that will
   * be provisional for `prov_ns` before long is read in the background. */
  void check_dirs(const DoutPrefixProvider* dpp, optional_yield y,
		  BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		  std::string_view after, std::optional<std::string_view> upto,
		  std::set<std::string>& checked, int64_t prov_ns,
		  uint64_t began, ceph::coarse_mono_time settle_by,
		  std::vector<ChangedDir>& changed) {
    std::vector<std::pair<std::string, DirRecord>> due;
    {
      lock_guard lk{b->mtx};
      auto consider = [&](const std::string& prefix, const DirRecord& r) {
	if (checked.insert(prefix).second && (r.read_seq < began)) {
	  due.emplace_back(prefix, r);
	}
      };
      const std::string_view path = upto ? *upto : after;
      for (size_t pos = 0;;) {
	std::string prefix{path.substr(0, pos)};
	if (auto it = b->dirs.find(prefix); it != b->dirs.end()) {
	  consider(it->first, it->second);
	}
	const auto slash = path.find('/', pos);
	if (slash == std::string_view::npos) {
	  break;
	}
	pos = slash + 1;
      }
      for (auto it = b->dirs.lower_bound(std::string{after});
	   (it != b->dirs.end()) &&
	     (!upto || (std::string_view{it->first} <= *upto));
	   ++it) {
	consider(it->first, it->second);
      }
    }

    const int64_t now = revalidation_now_ns();
    for (auto& [prefix, r] : due) {
      ++dir_check_count;
      DirStat st;
      const int ret = rv->stat_dir(dpp, y, sal_bucket, prefix, st);
      if (ret == -ENOENT) {
	changed.push_back({prefix, std::nullopt});
	continue;
      }
      if (ret < 0) {
	ldpp_dout(dpp, 1) << "BucketCache: cannot check " << b->name << "/"
	  << prefix << ": " << cpp_strerror(-ret) << ";  its listing is "
	  << "trusted" << dendl;
	continue;
      }
      const bool moved = r.baseline && (r.racy || !(st == r.st));
      const bool expired = r.provisional_ns &&
	((now - *r.provisional_ns) >= prov_ns);
      if (expired) {
	changed.push_back({prefix, st});
	continue;
      }
      if (moved) {
	if (!recorded(b, prefix, st, prov_ns)) {
	  own_changes.settle(b->name, settle_by);
	  if (!recorded(b, prefix, st, prov_ns)) {
	    changed.push_back({prefix, st});
	  }
	}
	continue;
      }
      if (r.provisional_ns &&
	  ((now - *r.provisional_ns) >= (prov_ns - (prov_ns / 4)))) {
	start_recheck(b, sal_bucket, prefix);
      }
      if (!r.baseline) {
	/* RGW's own change:  this stat is the record */
	lock_guard lk{b->mtx};
	if (auto it = b->dirs.find(prefix);
	    (it != b->dirs.end()) && !it->second.baseline) {
	  it->second.set_own(st);
	  it->second.baseline = true;
	}
      }
    }
  }

  /* Remove every entry under `prefix`, and the records of the
   * directories there. */
  template <typename TxnT>
  void remove_subtree(TxnT& txn, BucketCacheEntry<D, B, YP>* b,
		      const std::string& prefix) {
    using namespace LMDBSafe;
    auto cursor = txn->getCursor(b->dbi);
    MDBOutVal key, data;
    MDBInVal k(prefix);
    int rc = cursor.lower_bound(k, key, data);
    while (rc == 0) {
      if (!key.get<std::string_view>().starts_with(prefix)) {
	break;
      }
      cursor.del();
      rc = cursor.get(key, data, MDB_NEXT);
    }
    for (auto it = b->dirs.lower_bound(prefix);
	 (it != b->dirs.end()) && it->first.starts_with(prefix);) {
      it = b->dirs.erase(it);
    }
  }

  static constexpr int RECONCILE_REFILL = 1;

  /* Bring one directory's entries up to date with the directory:  read
   * it, build entries for the children the cache lacks, remove those of
   * children gone, and record its stat.  Its subdirectories' contents are
   * theirs to check, except that a new one is built whole.  Where names
   * have versions, the names in its .versions/ are read too, and of the
   * versions only those that came or went.  Returns 0,
   * RECONCILE_REFILL where only a refill can bring it up to date, or
   * -errno.
   *
   * Not where it was read since the listing began, or where another listing's
   * read, waited for here, leaves its record as the page found it.
   *
   * The lock is not held for the read, nor for more than BATCH rows at a
   * time after it:  see Reading. */
  int refresh_dir(const DoutPrefixProvider* dpp, optional_yield y,
		  BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		  const ChangedDir& c, uint64_t began, int64_t prov_ns) {
    const std::string& prefix = c.prefix;
    unique_lock ulk{b->mtx};
    DirRecord was;
    for (;;) {
      if (!(b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED)) {
	return RECONCILE_REFILL;
      }
      const auto it = b->dirs.find(prefix);
      if (it == b->dirs.end()) {
	return 0;	/* gone, with its entries */
      }
      if ((it->second.read_seq > began) ||
	  (c.st && recorded_locked(b, prefix, *c.st, prov_ns))) {
	return 0;
      }
      const auto rit = b->reading.find(prefix);
      if (rit == b->reading.end()) {
	was = it->second;
	break;
      }
      const auto other = rit->second;
      other->cv.wait(ulk, [&] { return other->done; });
    }
    const auto rd = std::make_shared<Reading>();
    b->reading.emplace(prefix, rd);
    ulk.unlock();
    auto finish = make_scope_guard([&] {
      if (!ulk.owns_lock()) {
	ulk.lock();
      }
      b->reading.erase(prefix);
      rd->done = true;
      rd->cv.notify_all();
    });
    return read_changes(dpp, y, b, sal_bucket, prefix, was, *rd, ulk);
  }

  /* The children of `prefix` with rows in the cache that are not in
   * `disk`.  Marks the others found.
   *
   * With `vers`, the versions in the directory's .versions/, also the keys
   * of rows that disagree with it:  of versions that are not there, and of
   * a file's row whose version is.  Marks those of all rows found.
   *
   * Of a large directory by several threads, each in its own transaction:
   * what is different between those is RGW's change, and in rd.changed. */
  void not_there(BucketCacheEntry<D, B, YP>* b, const std::string& prefix,
		 NameTable& disk, NameTable* vers,
		 std::vector<std::string>& gone,
		 std::vector<std::string>& other) {
    using namespace LMDBSafe;
    static constexpr size_t RANGES = 64;
    struct Found {
      std::vector<std::string> gone, other;
    };

    /* the names from `lo` and before `hi`, or to the end where empty;  each
     * subdirectory's range is skipped with one seek */
    const auto scan = [&](const std::string& lo, const std::string& hi,
			  Found& out) {
      auto txn = b->env->getROTransaction();
      auto cursor = txn->getCursor(b->dbi);
      MDBOutVal key, data;
      std::string seek{lo};
      int rc = seek.empty() ? cursor.get(key, data, MDB_FIRST)
	: cursor.lower_bound(MDBInVal(seek), key, data);
      const auto held = [&](std::string_view child) {
	if (!disk.find(child) &&
	    (out.gone.empty() || (out.gone.back() != child))) {
	  out.gone.emplace_back(child);
	}
      };
      while (rc == 0) {
	const std::string_view kv = key.get<std::string_view>();
	const std::string_view name = kv.substr(0, kv.find('\0'));
	if (!name.starts_with(prefix) || (!hi.empty() && (name >= hi))) {
	  break;
	}
	const std::string_view child = Reading::child_of(prefix, name);
	/* the directory's own object, which only its versions say more of */
	const bool own = (name.size() == prefix.size());
	const bool is_dir = !own && !child.empty() && (child.back() == '/');
	if (is_dir) {
	  held(child);
	  seek.assign(child.substr(0, child.size() - 1));
	  seek += char('/' + 1);
	  rc = cursor.lower_bound(MDBInVal(seek), key, data);
	  continue;
	}
	const auto flags = row_flags(data.get<std::string_view>());
	if ((!own || vers) && !namespaced(name) && flags) {
	  const bool file = file_backed(*flags);
	  if (file && !own) {
	    held(child);
	  }
	  if (vers && (vers->find(kv) == file)) {
	    out.other.emplace_back(kv);
	  }
	}
	rc = cursor.get(key, data, MDB_NEXT);
      }
    };

    /* children's names, so that none's entries are in two ranges */
    std::vector<std::string> bounds{prefix};
    if (disk.size() >= split_from) {
      std::ranges::move(disk.dividers(RANGES), std::back_inserter(bounds));
    }
    bounds.emplace_back();
    std::vector<Found> found(bounds.size() - 1);
    if (found.size() == 1) {
      scan(bounds[0], bounds[1], found[0]);
    } else {
      rv->parallel(found.size(), [&](size_t i) {
	scan(bounds[i], bounds[i + 1], found[i]);
      });
    }
    for (auto& f : found) {
      std::ranges::move(f.gone, std::back_inserter(gone));
      std::ranges::move(f.other, std::back_inserter(other));
    }
  }

  /* the versions of `name` that the cache takes for current */
  template <typename TxnT>
  static void current_ids(TxnT& txn, LMDBSafe::MDBDbi& dbi,
			  const std::string& name,
			  std::set<std::string>& ids) {
    using namespace LMDBSafe;
    auto cursor = txn->getCursor(dbi);
    const std::string start = name + '\0';
    MDBOutVal key, data;
    for (int rc = cursor.lower_bound(MDBInVal(start), key, data);
	 (rc == 0) && key.get<std::string_view>().starts_with(start);
	 rc = cursor.get(key, data, MDB_NEXT)) {
      rgw_bucket_dir_entry bde{};
      if ((deser_entry(data.get<std::string_view>(), bde).code ==
	   std::errc{0}) &&
	  (bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
	ids.insert(Filling::version_id(bde.key.instance));
      }
    }
  }

  /* Those, added to what is to be read of each name:  one may have been
   * replaced, and is in .versions/ now. */
  void add_current(BucketCacheEntry<D, B, YP>* b,
		   std::vector<NameRows>& names) {
    auto txn = b->env->getROTransaction();
    for (auto& n : names) {
      current_ids(txn, b->dbi, n.name, n.ids);
    }
  }

  /* Replace the rows of the versions that were read of `n`, and its
   * file's, with what was found;  the others stay.  One row is current
   * then:  the file's, or with no file the newest delete marker's, as the
   * fill has it. */
  template <typename TxnT>
  int put_name(const DoutPrefixProvider* dpp, TxnT& txn,
	       BucketCacheEntry<D, B, YP>* b, NameRows& n) {
    std::optional<NameRows::Row> marker;
    const auto newest = [&](rgw_bucket_dir_entry&& bde, const EntryStat& st) {
      if ((bde.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) &&
	  (!marker || (bde.key.instance > marker->bde.key.instance))) {
	marker = NameRows::Row{std::move(bde), st};
      }
    };
    (void) take_entries(dpp, txn, b->dbi, n.name,
      [&](const rgw_bucket_dir_entry& e) {
	if (!(e.flags & rgw_bucket_dir_entry::FLAG_VER) ||
	    (e.flags & rgw_bucket_dir_entry::FLAG_CURRENT) ||
	    n.ids.contains(Filling::version_id(e.key.instance))) {
	  return true;
	}
	newest(rgw_bucket_dir_entry{e}, {});
	return false;
      }, 0, nullptr);
    const auto put = [&](const rgw_bucket_dir_entry& bde,
			 const EntryStat& st) {
      std::string v;
      if (ser_entry(bde, st, v).code != std::errc{0}) {
	return -EIO;
      }
      txn->put(b->dbi, concat_key(bde.key), v);
      return 0;
    };
    int ret = 0;
    for (auto& row : n.versions) {
      if (!n.file || (row.bde.key.instance != n.file->bde.key.instance)) {
	ret = std::min(ret, put(row.bde, row.st));
	newest(std::move(row.bde), row.st);
      }
    }
    if (n.file) {
      return std::min(ret, put(n.file->bde, n.file->st));
    }
    if (marker) {
      marker->bde.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
      ret = std::min(ret, put(marker->bde, marker->st));
    }
    return ret;
  }

  /* Bring names that have versions up to date, each with the rows of the
   * versions it is given and of its file:  the rest of its versions, of
   * which there may be many, are not read.
   *
   * Without the lock but to store what was read, a batch at a time.  What
   * RGW changed meanwhile, or another listing brought up to date, is read
   * again with the lock held.  0, or 1 where
   * the read is no use any more, or the first error, of names left as they
   * were. */
  template <typename Superseded>
  int refresh_names(const DoutPrefixProvider* dpp, optional_yield y,
		    BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		    const std::string& prefix, std::vector<NameRows>&& names,
		    const Reading& rd, unique_lock& ulk,
		    const Superseded& superseded) {
    static constexpr size_t BATCH = 1024;
    std::vector<NameRows> again;
    int failed = 0;
    const auto store = [&](std::vector<NameRows>& batch, bool locked) {
      auto txn = b->env->getRWTransaction();
      const auto outdated = [&](const NameRows& n) {
	if (rd.changed.contains(Reading::child_of(prefix, n.name))) {
	  return true;
	}
	std::set<std::string> now;
	current_ids(txn, b->dbi, n.name, now);
	return !std::ranges::includes(n.ids, now);
      };
      for (auto& n : batch) {
	if (!locked && outdated(n)) {
	  NameRows& a = again.emplace_back();
	  a.name = std::move(n.name);
	  a.ids = std::move(n.ids);
	  continue;
	}
	const int r = (n.ret < 0) ? n.ret : put_name(dpp, txn, b, n);
	if ((r < 0) && (failed == 0)) {
	  failed = r;
	}
      }
      txn->commit();
    };
    const auto read = [&](std::vector<NameRows>& batch) {
      add_current(b, batch);
      return rv->build_names(dpp, y, sal_bucket, prefix, batch);
    };
    for (size_t i = 0; i < names.size(); i += BATCH) {
      std::vector<NameRows> batch(
	std::make_move_iterator(names.begin() + i),
	std::make_move_iterator(names.begin() +
				std::min(i + BATCH, names.size())));
      const int r = read(batch);
      if (r < 0) {
	return r;
      }
      ulk.lock();
      if (superseded()) {
	ulk.unlock();
	return 1;
      }
      store(batch, false);
      ulk.unlock();
    }
    if (!again.empty()) {
      ulk.lock();
      auto unlock = make_scope_guard([&] { ulk.unlock(); });
      if (superseded()) {
	return 1;
      }
      const int r = read(again);
      if (r < 0) {
	return r;
      }
      store(again, true);
    }
    return failed;
  }

  /* refresh_dir()'s read.  Entered with `ulk` not held;  left either way. */
  int read_changes(const DoutPrefixProvider* dpp, optional_yield y,
		   BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		   const std::string& prefix, const DirRecord& was,
		   Reading& rd, unique_lock& ulk) {
    using namespace LMDBSafe;
    static constexpr size_t BATCH = 4096;
    ++reconcile_count;
    /* a name has a row for each version;  asked of the bucket, since the
     * cache may have been filled before it had versions */
    bool versions;
    {
      std::string root;
      rv->locate(sal_bucket, root, versions);
      lock_guard lk{b->mtx};
      versions = (b->fs_versions |= versions);
    }

    DirStat st;
    int ret = rv->stat_dir(dpp, y, sal_bucket, prefix, st);
    /* Its .versions/ is read where it changed, and where a change of RGW's
     * may hide another gateway's. */
    const bool read_versions = versions && (ret == 0) &&
      (!was.baseline || was.racy || was.provisional_ns ||
       (st.vino != was.st.vino) || (st.vmtime_ns != was.st.vmtime_ns));

    /* The cache was emptied, or filled again, since:  the read is no use.
     * LOCKED. */
    const auto superseded = [&] {
      const auto it = b->dirs.find(prefix);
      return !(b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED) ||
	(it == b->dirs.end()) || (it->second.read_seq > rd.seq);
    };
    const auto superseded_ret = [&] {
      return (b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED)
	? 0 : RECONCILE_REFILL;
    };

    const auto pool = [this](size_t n, const std::function<void(size_t)>& f) {
      rv->parallel(n, f);
    };
    std::shared_ptr<const std::vector<int64_t>> positions;
    std::shared_ptr<const std::vector<int64_t>> vpositions = was.vpositions;
    std::optional<NameTable> table;
    std::optional<NameTable> vtable;
    if (read_versions) {
      ChildNames vers;
      const int r = rv->read_versions(dpp, y, sal_bucket, prefix,
				      was.vpositions.get(), split_from, vers);
      if (r < 0) {
	return r;
      }
      vpositions.reset();
      if (!vers.positions.empty()) {
	vpositions = std::make_shared<const std::vector<int64_t>>(
	  std::move(vers.positions));
      }
      vtable.emplace(std::move(vers.chunks), split_from, pool);
    }
    size_t nparts = 0;
    /* what the cache holds directly under `prefix` and the directory does
     * not:  names with an entry a file backs, and the prefixes of
     * subdirectories */
    std::vector<std::string> gone;
    /* the keys of rows that .versions/ says otherwise of */
    std::vector<std::string> other;
    for (bool split = true;; split = false) {
      ChildNames names;
      if (ret == 0) {
	ret = rv->read_dir(dpp, y, sal_bucket, prefix,
			   split ? was.positions.get() : nullptr, split_from,
			   names);
      }
      if ((ret == -ENOENT) && prefix.empty()) {
	return RECONCILE_REFILL;
      }
      if ((ret < 0) && (ret != -ENOENT)) {
	return ret;
      }
      nparts = names.chunks.size();
      split = nparts > 1;
      if (split) {
	++split_read_count;
	if (split_read_hook) {
	  split_read_hook(names);
	}
      }
      if (fill_hook) {
	fill_hook(3);
      }

      if (ret == -ENOENT) {
	ulk.lock();
	if (superseded()) {
	  return superseded_ret();
	}
	/* made again by RGW:  its record is RGW's, and the next page's */
	if (rd.changed.empty()) {
	  auto txn = b->env->getRWTransaction();
	  remove_subtree(txn, b, prefix);
	  txn->commit();
	}
	return 0;
      }

      positions.reset();
      if (!names.positions.empty()) {
	positions = std::make_shared<const std::vector<int64_t>>(
	  std::move(names.positions));
      }
      table.emplace(std::move(names.chunks), split_from, pool);
      gone.clear();
      other.clear();
      not_there(b, prefix, *table, vtable ? &*vtable : nullptr, gone, other);

      /* a subdirectory with a record and no entries is known, not new;  not
       * by what RGW did since the read began, which `unread` has */
      ulk.lock();
      if (superseded()) {
	return superseded_ret();
      }
      for (auto it = b->dirs.upper_bound(prefix);
	   (it != b->dirs.end()) && it->first.starts_with(prefix);) {
	std::string child{Reading::child_of(prefix, it->first)};
	if (!rd.changed.contains(child) && !table->find(child)) {
	  gone.push_back(child);
	}
	child.back() = '/' + 1;
	it = b->dirs.lower_bound(child);
      }
      std::ranges::sort(gone);
      gone.erase(std::ranges::unique(gone).begin(), gone.end());
      std::vector<std::string> check;
      if (split) {
	std::ranges::copy_if(gone, std::back_inserter(check),
			     [&](const auto& g) {
			       return !rd.changed.contains(g);
			     });
      }
      ulk.unlock();

      /* Reading in parts relies on positions that the filesystem gave
       * earlier.  Before a row goes for a name such a read did not find,
       * ask for the name;  one that is there, which may be new, has the
       * directory read from its start to its end. */
      if (check.empty() || !rv->any_there(dpp, sal_bucket, check)) {
	break;
      }
      ldpp_dout(dpp, 5) << "BucketCache: reading " << b->name << "/" << prefix
	<< " again, whole:  a name not found is there" << dendl;
    }
    NameTable& disk = *table;
    const size_t on_disk = disk.size();
    std::vector<std::string> added = disk.unfound();
    int failed = 0;		/* of what was to be read */

    /* Where names have versions, what a file's coming or going, or a
     * version's, makes of the name's other rows is refresh_names()'s;
     * subdirectories are left to what follows. */
    size_t refreshed = 0;
    if (versions) {
      std::map<std::string, std::set<std::string>, std::less<>> ids;
      const auto files = [&](std::vector<std::string>& v) {
	std::erase_if(v, [&](const std::string& child) {
	  if (child.ends_with('/')) {
	    return false;
	  }
	  ids.try_emplace(child);
	  return true;
	});
      };
      files(added);
      files(gone);
      const auto version = [&](const std::string& key) {
	const auto nul = key.find('\0');
	ids[key.substr(0, nul)].insert(
	  Filling::version_id(std::string_view{key}.substr(nul + 1)));
      };
      std::ranges::for_each(other, version);
      if (vtable) {
	std::ranges::for_each(vtable->unfound(), version);
	vtable.reset();
      }
      std::vector<NameRows> names;
      names.reserve(ids.size());
      for (auto& [name, i] : ids) {
	NameRows& n = names.emplace_back();
	n.name = name;
	n.ids = std::move(i);
      }
      ids.clear();
      refreshed = names.size();
      if (refreshed > 0) {
	failed = refresh_names(dpp, y, b, sal_bucket, prefix,
			       std::move(names), rd, ulk, superseded);
	if (failed > 0) {
	  lock_guard lk{b->mtx};
	  return superseded_ret();
	}
      }
    }

    for (size_t i = 0; i < gone.size();) {
      ulk.lock();
      if (superseded()) {
	return superseded_ret();
      }
      auto txn = b->env->getRWTransaction();
      for (size_t n = 0; (n < BATCH) && (i < gone.size()); ++n, ++i) {
	const auto& g = gone[i];
	if (rd.changed.contains(g)) {
	  continue;
	}
	if (g.back() == '/') {
	  remove_subtree(txn, b, g);
	} else {
	  /* the file's entry, not a namespaced one of the same name */
	  remove_entries_pred_t backed = [](const rgw_bucket_dir_entry& e) {
	    return file_backed(e);
	  };
	  (void) take_entries(dpp, txn, b->dbi, g, backed, 0, nullptr);
	}
      }
      txn->commit();
      ulk.unlock();
    }

    std::map<std::string, DirRecord> new_dirs;
    const auto build = [&](const std::vector<std::string>& children,
			   Recorder& rec, auto&& store) {
      fill_cache_cb_t put =
	[&](const DoutPrefixProvider*, rgw_bucket_dir_entry& bde) -> int {
	  std::string v;
	  if (ser_entry(bde, rec.take(bde.key.name), v).code != std::errc{0}) {
	    return -EIO;
	  }
	  return store(bde, std::move(v));
	};
      const int r = rv->build(dpp, y, sal_bucket, prefix, children, put, rec);
      if (r < 0) {
	failed = r;
	ldpp_dout(dpp, 1) << "BucketCache: building entries in " << b->name
	  << "/" << prefix << ": " << cpp_strerror(-r) << dendl;
      }
    };
    if (!added.empty()) {
      struct Row {
	std::string child, key, value;
      };
      std::vector<Row> rows;
      bool stop = false;
      const auto flush = [&]() -> int {
	lock_guard lk{b->mtx};
	if (superseded()) {
	  stop = true;
	  return -ECANCELED;
	}
	auto txn = b->env->getRWTransaction();
	for (const auto& row : rows) {
	  if (!rd.changed.contains(row.child)) {
	    txn->put(b->dbi, row.key, row.value);
	  }
	}
	txn->commit();
	rows.clear();
	return 0;
      };
      Recorder rec{new_dirs, split_from};
      build(added, rec, [&](const rgw_bucket_dir_entry& bde, std::string&& v) {
	if (stop) {
	  return -ECANCELED;
	}
	rows.push_back({std::string{Reading::child_of(prefix, bde.key.name)},
			concat_key(bde.key), std::move(v)});
	return (rows.size() < BATCH) ? 0 : flush();
      });
      if (!stop) {
	(void) flush();
      }
    }

    ulk.lock();
    if (superseded()) {
      return superseded_ret();
    }
    for (auto& [p, r] : new_dirs) {
      if (!rd.changed.contains(Reading::child_of(prefix, p))) {
	b->dirs.insert_or_assign(p, r);
      }
    }
    /* a directory made outside, in which RGW has written since */
    std::vector<std::string> again;
    for (const auto& u : rd.unread) {
      if (disk.find(u)) {
	again.push_back(u);
      }
    }
    if (!again.empty()) {
      auto txn = b->env->getRWTransaction();
      Recorder rec{b};
      build(again, rec, [&](const rgw_bucket_dir_entry& bde, std::string&& v) {
	txn->put(b->dbi, concat_key(bde.key), v);
	return 0;
      });
      txn->commit();
    }

    auto& r = b->dirs[prefix];
    if (failed < 0) {
      /* what could not be read is read when the interval is over */
      ldpp_dout(dpp, 1) << "BucketCache: reading " << b->name << "/" << prefix
	<< ": " << cpp_strerror(-failed) << dendl;
      r.set(st);
      r.baseline = true;
      r.provisional_ns = rd.began_ns;
    } else if (!rd.changed.empty() && (!r.baseline || r.covers(st))) {
      /* as RGW left it, and what landed beside that may not be in the read */
      r.provisional_ns = rd.began_ns;
    } else {
      r.set(st);
      r.baseline = true;
      r.provisional_ns.reset();
    }
    r.read_seq = rd.seq;
    r.positions = std::move(positions);
    r.vpositions = std::move(vpositions);
    ldpp_dout(dpp, 10) << "BucketCache: read " << b->name << "/" << prefix
      << ":  " << on_disk << " there, " << added.size() << " added, "
      << gone.size() << " gone, " << refreshed << " with versions;  read in "
      << nparts << " parts" << dendl;
    return 0;
  }

  /* Rebuild the current entry of `name` from its file, which changed or
   * is gone.  Left as it is where the file cannot be read.  LOCKED. */
  int rebuild_entry(const DoutPrefixProvider* dpp, optional_yield y,
		    BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		    const std::string& name) {
    using namespace LMDBSafe;
    ++rebuild_count;
    int ret;
    bool gone;
    if (b->fs_versions) {
      std::vector<NameRows> names(1);
      names[0].name = name;
      add_current(b, names);
      ret = rv->build_names(dpp, y, sal_bucket, parent_prefix(name), names);
      ret = (ret < 0) ? ret : names[0].ret;
      gone = !names[0].file;
      if (ret == 0) {
	auto txn = b->env->getRWTransaction();
	ret = put_name(dpp, txn, b, names[0]);
	txn->commit();
      }
    } else {
      std::vector<std::pair<std::string, std::string>> rows;
      Recorder rec{b};
      fill_cache_cb_t put =
	[&](const DoutPrefixProvider* dpp, rgw_bucket_dir_entry& bde) -> int {
	  std::string ser_data;
	  if (ser_entry(bde, rec.take(bde.key.name), ser_data).code !=
	      std::errc{0}) {
	    return -EIO;
	  }
	  rows.emplace_back(concat_key(bde.key), std::move(ser_data));
	  return 0;
	};
      ret = rv->build(dpp, y, sal_bucket, parent_prefix(name), {name}, put,
		      rec);
      if (ret == -ENOENT) {	/* its directory is */
	ret = 0;
      }
      gone = rows.empty();
      if (ret == 0) {
	auto txn = b->env->getRWTransaction();
	(void) take_entries(dpp, txn, b->dbi, name,
			    [](const rgw_bucket_dir_entry& e) {
			      return !(e.flags &
				       rgw_bucket_dir_entry::FLAG_VER) ||
				(e.flags & rgw_bucket_dir_entry::FLAG_CURRENT);
			    }, 0, nullptr);
	for (const auto& [k, v] : rows) {
	  txn->put(b->dbi, k, v);
	}
	txn->commit();
      }
    }
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "BucketCache: rebuilding " << b->name << "/" << name
	<< ": " << cpp_strerror(-ret) << dendl;
    } else {
      ldpp_dout(dpp, 10) << "BucketCache: rebuilt " << b->name << "/" << name
	<< (gone ? ":  gone" : "") << dendl;
    }
    return ret;
  }

  struct Touched {
    std::string key;
    std::string before;
    std::string after;
  };

  /* The checked times a page recorded, each written only where the value
   * is still the one the walk read:  an RGW write since wins. */
  void write_touched(const DoutPrefixProvider* dpp,
		     BucketCacheEntry<D, B, YP>* b,
		     std::vector<Touched>& touched) {
    using namespace LMDBSafe;
    if (touched.empty()) {
      return;
    }
    try {
      auto txn = b->env->getRWTransaction();
      for (const auto& t : touched) {
	MDBOutVal cur;
	if ((txn->get(b->dbi, MDBInVal(t.key), cur) == 0) &&
	    (cur.get<std::string_view>() == t.before)) {
	  txn->put(b->dbi, t.key, t.after);
	}
      }
      txn->commit();
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 1) << "BucketCache: recording checks in " << b->name
	<< ": " << e.what() << dendl;
    }
    touched.clear();
  }

  using EntryResult = typename Revalidation<B>::EntryResult;

  /* An entry's stat, made ahead of the walk, and when it was asked for. */
  struct Ahead {
    EntryResult res;
    int64_t at{0};
  };

  static constexpr size_t AHEAD_MIN = 32;
  static constexpr size_t AHEAD_MAX = 1024;

  /* Stat the file of `first`, whose entry the walk is at (`at_key`), and
   * those of the entries after it the walk will compare, `want` keys at
   * most, together. */
  template <typename TxnT>
  void stat_ahead(const DoutPrefixProvider* dpp, optional_yield y,
		  BucketCacheEntry<D, B, YP>* b, B* sal_bucket, TxnT& txn,
		  std::string_view at_key, const std::string& first,
		  size_t want, int64_t now, int64_t ival_ns,
		  const std::set<std::string>& entries_checked,
		  std::unordered_map<std::string, Ahead>& ahead) {
    using namespace LMDBSafe;
    std::vector<std::string> names{first};
    if (want > 1) {
      auto cursor = txn->getCursor(b->dbi);
      MDBOutVal key, data;
      const std::string from{at_key};
      int rc = cursor.lower_bound(MDBInVal(from), key, data);
      for (size_t n = 1; (rc == MDB_SUCCESS) && (n < want); ++n) {
	rc = cursor.get(key, data, MDB_NEXT);
	if (rc != MDB_SUCCESS) {
	  break;
	}
	const std::string_view kv = key.get<std::string_view>();
	std::string name{kv.substr(0, kv.find('\0'))};
	rgw_bucket_dir_entry bde{};
	EntryStat st;
	if ((deser_entry(data.get<std::string_view>(), bde, &st).code ==
	     std::errc{0}) &&
	    compares(bde, name) && ((now - st.checked_ns) >= ival_ns) &&
	    (name != names.back()) && !entries_checked.contains(name) &&
	    !ahead.contains(name)) {
	  names.push_back(std::move(name));
	}
      }
    }
    const int64_t at = revalidation_now_ns();
    std::vector<EntryResult> out(names.size());
    rv->stat_entries(dpp, y, sal_bucket, names, out);
    for (size_t i = 0; i < names.size(); ++i) {
      ahead.insert_or_assign(std::move(names[i]), Ahead{out[i], at});
    }
  }

  /* The current row of `name`, looked for from the row `from` of it on */
  template <typename TxnT>
  static bool find_current(TxnT& txn, LMDBSafe::MDBDbi& dbi,
			   std::string_view name, std::string_view from,
			   std::string_view& kv, std::string_view& sv,
			   rgw_bucket_dir_entry& bde, EntryStat& st) {
    using namespace LMDBSafe;
    auto cursor = txn->getCursor(dbi);
    MDBOutVal key, data;
    for (int rc = cursor.lower_bound(MDBInVal(from), key, data); rc == 0;
	 rc = cursor.get(key, data, MDB_NEXT)) {
      const auto k = key.get<std::string_view>();
      if (k.substr(0, k.find('\0')) != name) {
	break;
      }
      rgw_bucket_dir_entry e{};
      EntryStat est;
      if ((deser_entry(data.get<std::string_view>(), e, &est).code ==
	   std::errc{0}) && (e.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
	kv = k;
	sv = data.get<std::string_view>();
	bde = std::move(e);
	st = est;
	return true;
      }
    }
    return false;
  }

  /* The listing walk, checking the tree as it goes:  a directory as the
   * walk enters it, a current entry at most once per entry interval.  A
   * change is applied between read transactions:  the walk stops before
   * the key that found it, brings the cache up to date, and resumes after
   * the last key it returned.  Each directory and entry is checked once a
   * page, so a page ends however busy the tree.
   *
   * Where the driver makes several stats at once, the walk asks for those
   * of the entries ahead of it, a few at first and twice as many each
   * time, so that what a page asks for and does not use is no more than
   * what it used.  An entry found changed by such a stat is stat'd again:
   * it may have been rebuilt since.
   *
   * Where the caller skips (`skip_to`, see list_bucket()), the directories
   * and entries skipped are not checked:  nothing in them changes what it
   * lists.  The stats start again from one, since the next entry may be
   * skipped from too. */
  int walk_revalidating(const DoutPrefixProvider* dpp, optional_yield y,
			BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
			const std::string& marker,
			list_bucket_each_t& each_func, size_t expect,
			std::string* skip_to, uint64_t began) {
    using namespace LMDBSafe;
    const auto ival = rv->entry_interval();
    const int64_t ival_ns = ival
      ? std::chrono::duration_cast<std::chrono::nanoseconds>(*ival).count()
      : 0;
    const int64_t prov_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
	rv->provisional_interval()).count();

    const auto settle_by = ceph::coarse_mono_clock::now() + OWN_CHANGE_WAIT;

    std::set<std::string> checked;		/* directories, this page */
    std::set<std::string> entries_checked;	/* names, this page */
    std::vector<Touched> touched;
    std::unordered_map<std::string, Ahead> ahead;	/* stats not yet used */
    const bool look_ahead = rv->stat_width() > 1;
    size_t ahead_n = AHEAD_MIN;
    size_t seen = 0;				/* entries given to each_func */
    std::string pos{marker};	/* resume here:  inclusive until a key is returned */
    bool inclusive = true;
    std::string after{marker.substr(0, marker.find('\0'))};
    std::string returned;	/* the name of the last row returned */
    rgw_bucket_dir_entry current;

    for (;;) {
      std::vector<ChangedDir> changed;
      std::optional<std::string> rebuild;
      bool done = false;
      const int64_t now = revalidation_now_ns();
      try {
	auto txn = b->env->getROTransaction();
	auto cursor = txn->getCursor(b->dbi);
	MDBOutVal key, data;
	int rc;
	if (pos.empty()) {
	  rc = cursor.get(key, data, MDB_FIRST);
	} else {
	  rc = cursor.lower_bound(MDBInVal(pos), key, data);
	  if (!inclusive && (rc == 0) &&
	      (key.get<std::string_view>() == pos)) {
	    rc = cursor.get(key, data, MDB_NEXT);
	  }
	}
	for (;;) {
	  if (rc != MDB_SUCCESS) {
	    check_dirs(dpp, y, b, sal_bucket, after, std::nullopt, checked,
		       prov_ns, began, settle_by, changed);
	    done = changed.empty();
	    break;
	  }
	  const std::string_view kv = key.get<std::string_view>();
	  const std::string_view name = kv.substr(0, kv.find('\0'));
	  check_dirs(dpp, y, b, sal_bucket, after, name, checked, prov_ns,
		     began, settle_by, changed);
	  if (!changed.empty()) {
	    break;
	  }
	  const std::string_view sv = data.get<std::string_view>();
	  rgw_bucket_dir_entry bde{};
	  EntryStat st;
	  if (deser_entry(sv, bde, &st).code != std::errc{0}) {
	    ldpp_dout(dpp, 0) << "BucketCache: deserialization error listing "
	      << sal_bucket->get_name() << dendl;
	    rc = cursor.get(key, data, MDB_NEXT);
	    continue;
	  }
	  /* The entry to compare, of a name that no row was returned of yet:
	   * once one was, a change could put the name's current row before
	   * it, where this listing does not come again.  Its first row, or
	   * where that is a version written later than the current one was --
	   * two writers' order is that of their last steps -- the current. */
	  std::string_view ckv = kv, csv = sv;
	  bool compare = ival && (name != returned) && compares(bde, name);
	  if (ival && (name != returned) &&
	      (bde.flags & rgw_bucket_dir_entry::FLAG_VER) &&
	      !(bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
	    rgw_bucket_dir_entry e{};
	    if (find_current(txn, b->dbi, name, kv, ckv, csv, e, st)) {
	      compare = compares(e, name);
	      current = std::move(e);
	    }
	  } else if (compare) {
	    current = bde;
	  }
	  if (compare && ((now - st.checked_ns) >= ival_ns) &&
	      entries_checked.emplace(name).second) {
	    ++entry_check_count;
	    const std::string n{name};
	    auto it = ahead.find(n);
	    if (it == ahead.end()) {
	      size_t want = 1;
	      if (look_ahead) {
		want = (expect > seen) ? std::min(ahead_n, expect - seen)
		  : ahead_n;
		ahead_n = std::min(ahead_n * 2, AHEAD_MAX);
	      }
	      stat_ahead(dpp, y, b, sal_bucket, txn, kv, n, want, now, ival_ns,
			 entries_checked, ahead);
	      it = ahead.find(n);
	    }
	    int r = it->second.res.ret;
	    EntryStat cur = it->second.res.st;
	    int64_t at = it->second.at;
	    ahead.erase(it);
	    if (look_ahead &&
		((r == -ENOENT) || ((r == 0) && !st.same_file(cur)))) {
	      at = revalidation_now_ns();
	      r = rv->stat_entry(dpp, y, sal_bucket, n, cur);
	    }
	    if ((r == -ENOENT) || ((r == 0) && !st.same_file(cur))) {
	      rebuild.emplace(name);
	      break;
	    }
	    if (r == 0) {
	      EntryStat nst = st;
	      nst.checked_ns = at;
	      std::string v;
	      if (ser_entry(current, nst, v).code == std::errc{0}) {
		touched.push_back({std::string{ckv}, std::string{csv},
				   std::move(v)});
	      }
	    }
	  }
	  pos.assign(kv);
	  inclusive = false;
	  after.assign(name);
	  returned.assign(name);
	  ++seen;
	  if (!each_func(bde)) {
	    done = true;
	    break;
	  }
	  if (skip_to && !skip_to->empty()) {
	    pos = std::exchange(*skip_to, {});
	    inclusive = true;
	    after = pos;
	    ahead.clear();
	    ahead_n = 1;
	    rc = cursor.lower_bound(MDBInVal(pos), key, data);
	    continue;
	  }
	  rc = cursor.get(key, data, MDB_NEXT);
	}
      } catch (const std::exception& e) {
	ldpp_dout(dpp, 0) << "BucketCache: LMDB error listing "
	  << sal_bucket->get_name() << ": " << e.what() << dendl;
	return -EIO;
      }
      write_touched(dpp, b, touched);
      if (done) {
	return 0;
      }

      if (fill_hook) {
	fill_hook(2);
      }
      try {
	const uint64_t found = revalidation_seq();
	bool refill = false;
	for (const auto& c : changed) {
	  const int r = refresh_dir(dpp, y, b, sal_bucket, c, began, prov_ns);
	  if (r == RECONCILE_REFILL) {
	    refill = true;
	    break;
	  } else if (r < 0) {
	    ldpp_dout(dpp, 1) << "BucketCache: reading " << b->name << "/"
	      << c.prefix << ": " << cpp_strerror(-r) << dendl;
	  }
	}
	unique_lock ulk{b->mtx};
	if (!(b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED)) {
	  refill = true;
	} else if (refill) {
	  /* unless another listing's refill came first */
	  const auto it = b->dirs.find("");
	  refill = (it == b->dirs.end()) || (it->second.read_seq < found);
	}
	if (rebuild && !refill) {
	  (void) rebuild_entry(dpp, y, b, sal_bucket, *rebuild);
	}
	if (refill) {
	  ldpp_dout(dpp, 2) << "BucketCache: refilling bucket=" << b->name
	    << " to bring it up to date" << dendl;
	  const int r = fill(dpp, b, sal_bucket, FLAG_NONE, y);
	  if (r < 0) {
	    return r;
	  }
	}
      } catch (const std::exception& e) {
	ldpp_dout(dpp, 0) << "BucketCache: bringing " << b->name
	  << " up to date: " << e.what() << dendl;
	return -EIO;
      }
    }
  } /* walk_revalidating */

  /* Whether the watcher follows the bucket's tree:  the driver supplies
   * the hooks that say what a path in it is (Revalidation).  Without
   * them, as for posix, it watches the bucket's directory for names. */
  bool watching_tree() const {
    return rv && un->watching();
  }

  /* A FillRecorder callback watching each directory, for names and
   * writes, as it is reported:  before it is read, so nothing created in
   * it in between is missed. */
  std::function<void(const std::string&)> watch_dir(
    BucketCacheEntry<D, B, YP>* b) {
    return [this, b](const std::string& prefix) {
      const std::string path = rv->dir_path(prefix);
      un->add_watch(b->name, (path == ".") ? std::string{} : path + "/", b,
		    true);
    };
  }

  /* The entries for `children` of `prefix`, built as the fill builds
   * them, each with its recorded stat, and their directories watched.
   * LOCKED. */
  template <typename TxnT>
  void build_children(const DoutPrefixProvider* dpp, TxnT& txn,
		      BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		      const std::string& prefix,
		      const std::vector<std::string>& children) {
    Recorder rec{b};
    rec.on_dir = watch_dir(b);
    fill_cache_cb_t put =
      [&](const DoutPrefixProvider* dpp, rgw_bucket_dir_entry& bde) -> int {
	std::string ser_data;
	if (ser_entry(bde, rec.take(bde.key.name), ser_data).code !=
	    std::errc{0}) {
	  return -EIO;
	}
	lsubdout(driver->ctx(), rgw, 10) << "BucketCache: notify lmdb put "
	  << "bucket=" << b->name << " key=" << bde.key.name << dendl;
	txn->put(b->dbi, concat_key(bde.key), ser_data);
	return 0;
      };
    (void) rv->build(dpp, null_yield, sal_bucket, prefix, children, put, rec);
  }

  /* What the watcher saw change in a bucket's tree, applied to the cache
   * through the driver's hooks.  A file added, moved in or written has its
   * entry built again;  one removed or moved out loses the entries a file
   * backed, not its versions or delete markers, which .versions/ holds;  a
   * directory added is built whole, and watched;  one removed takes its
   * subtree, and its watches.  A path the driver does not list, such as a
   * reserved name, is passed over.  The gateway's own changes come here
   * too -- inotify does not say whose a change is.  LOCKED. */
  void notify_tree(const DoutPrefixProvider* dpp,
		   BucketCacheEntry<D, B, YP>* b, B* sal_bucket,
		   const Notifiable::Event& ev) {
    using EventType = Notifiable::EventType;
    const std::string path = fmt::format("{}{}", ev.dir, *ev.name);
    const auto name = rv->listed_name(path, ev.is_dir);
    if (!name) {
      return;
    }
    lsubdout(driver->ctx(), rgw, 10) << "BucketCache: notify "
      << ((ev.type == EventType::ADD) ? "add" : "remove") << " bucket="
      << b->name << " name=" << *name << dendl;
    auto txn = b->env->getRWTransaction();
    if (ev.type == EventType::ADD) {
      if (!ev.is_dir) {
	(void) take_entries(dpp, txn, b->dbi, *name,
			    [](const rgw_bucket_dir_entry& e) {
			      return file_backed(e);
			    }, 0, nullptr);
      }
      /* a directory's name ends in '/', and its parent precedes that */
      const std::string_view n{*name};
      build_children(dpp, txn, b, sal_bucket,
		     parent_prefix(ev.is_dir ? n.substr(0, n.size() - 1) : n),
		     {*name});
    } else if (ev.is_dir) {
      remove_subtree(txn, b, *name);
      un->remove_watch(b->name, path + "/");
    } else {
      (void) take_entries(dpp, txn, b->dbi, *name,
			  [](const rgw_bucket_dir_entry& e) {
			    return file_backed(e);
			  }, 0, nullptr);
    }
    txn->commit();
  }

  int notify(const std::string& bname, void* opaque,
	     const std::vector<Notifiable::Event>& evec) override {

    using namespace LMDBSafe;

    if (!rv) {
      return notify_names(bname, opaque, evec);
    }
    GetBucketResult gbr = get_bucket(nullptr, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    if (b) {
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      unique_lock ulk{b->mtx, std::adopt_lock};
      if ((b->name != bname) ||
	  (opaque && (b != opaque)) ||
	  (! (b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED))) {
	/* do nothing */
	return 0;
      }
      NoDoutPrefix ndp(driver->ctx(), dout_subsys);
      /* NB: b->mtx is held across the LMDB writes below so that fill()
       * and notify() remain mutually exclusive on this bucket -- see
       * b54e38b0d41 (fix notify() race with invalidation) */
      try {
	std::unique_ptr<B> sb;
	for (const auto& ev : evec) {
	  using EventType = Notifiable::EventType;
	  if (ev.type == EventType::INVALIDATE) [[unlikely]] {
	    lsubdout(driver->ctx(), rgw, 2) << "BucketCache: notify INVALIDATE "
	      << "(inotify overflow) bucket=" << b->name << dendl;
	    auto txn = b->env->getRWTransaction();
	    mdb_drop(*txn, b->dbi, 0);
	    txn->commit();
	    b->flags &= ~BucketCacheEntry<D, B, YP>::FLAG_FILLED;
	    b->dirs.clear();
	    b->fs_root.clear();
	    return 0; /* don't process any more events in this batch */
	  }
	  if (!ev.name) {
	    continue;
	  }
	  if (!sb && (rv->load(&ndp, bname, sb) < 0)) {
	    return 0;
	  }
	  notify_tree(&ndp, b, sb.get(), ev);
	} /* all events */
      } catch (const std::exception& e) {
	lsubdout(driver->ctx(), rgw, 0) << "BucketCache: notify failed for "
	  << b->name << ": " << e.what() << dendl;
      }
    } /* b */
    return 0;
  } /* notify */

  int notify_names(const std::string& bname, void* opaque,
		   const std::vector<Notifiable::Event>& evec) {

    using namespace LMDBSafe;

    int rc{0};
    GetBucketResult gbr = get_bucket(nullptr, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    if (b) {
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      unique_lock ulk{b->mtx, std::adopt_lock};
      if ((b->name != bname) ||
	  (opaque && (b != opaque)) ||
	  (! (b->flags & BucketCacheEntry<D, B, YP>::FLAG_FILLED))) {
	/* do nothing */
	return 0;
      }
      /* NB: b->mtx is held (not unlocked here) across the LMDB writes below
       * so that fill() and notify() remain mutually exclusive on this
       * bucket -- see b54e38b0d41 (fix notify() race with invalidation) */
      try {
        auto txn = b->env->getRWTransaction();
        for (const auto& ev : evec) {
          using EventType = Notifiable::EventType;
#ifndef NDEBUG
          std::string_view nil{""};
          std::cout << fmt::format("notify {} {}!",
                                  ev.name ? *ev.name : nil,
                                  uint32_t(ev.type))
                                  << std::endl;
#endif
          switch (ev.type)
          {
            case EventType::ADD:
            {
              rgw_bucket_dir_entry bde{};
              bde.key.name = *ev.name;
              /* XXX will need work (if not straight up magic) to have
              * side loading support instance and ns */
              auto concat_k = concat_key(bde.key);
              rc = driver->mint_listing_entry(b->name, bde);
              /* no recorded stat:  under revalidation the entry is
               * rebuilt once, at its first check */
              std::string ser_data;
              if (ser_entry(bde, ser_data).code != std::errc{0}) {
                break;
              }
	      lsubdout(driver->ctx(), rgw, 10)
		<< "BucketCache: notify lmdb put bucket=" << b->name
		<< " key=" << bde.key.name << dendl;
              txn->put(b->dbi, concat_k, ser_data);
            }
              break;
            case EventType::REMOVE:
            {
              auto& ev_name = *ev.name;
	      lsubdout(driver->ctx(), rgw, 10)
		<< "BucketCache: notify lmdb del bucket=" << b->name
		<< " key=" << ev_name << dendl;
              txn->del(b->dbi, ev_name);
            }
              break;
            [[unlikely]] case EventType::INVALIDATE:
            {
              /* yikes, cache blown */
              lsubdout(driver->ctx(), rgw, 2) << "BucketCache: notify INVALIDATE (inotify overflow)"
                << " bucket=" << b->name << dendl;
              mdb_drop(*txn, b->dbi, 0);
              txn->commit();
              b->flags &= ~BucketCacheEntry<D, B, YP>::FLAG_FILLED;
              b->dirs.clear();
              b->fs_root.clear();
              ulk.unlock();
              return 0; /* don't process any more events in this batch */
            }
              break;
            default:
              /* unknown event */
              break;
          }
        } /* all events */
        txn->commit();
      } catch (const std::exception& e) {
	lsubdout(driver->ctx(), rgw, 0) << "BucketCache: notify failed for "
	  << b->name << ": " << e.what() << dendl;
      }
      ulk.unlock();
    } /* b */
    return rc;
  } /* notify_names */

  /* RGW changed `name`'s directory:  record its stat again now, so that
   * only a change landing between RGW's and this stat is absorbed, and
   * mark it provisional from now if it is not already, so that it is read
   * within the provisional interval for such a change.  A directory with
   * no record is new -- RGW made it -- so its parent changed too.  Where
   * the stat fails, the next check takes its stat as the record.  Nothing
   * to do for a bucket not filled with records.  LOCKED. */
  void note_own_change(BucketCacheEntry<D, B, YP>* b, std::string_view name,
		       bool reread = false, std::string_view instance = {}) {
    if (b->filling) {
      auto& f = *b->filling;
      f.note(name, instance, reread);
      if (rv && f.records) {
	const std::string prefix = parent_prefix(name);
	DirRecord r = own_record(f.root, f.versions, prefix,
				 revalidation_now_ns());
	std::lock_guard l{f.m};
	auto [it, inserted] = f.own.try_emplace(prefix, r);
	if (!inserted) {
	  r.provisional_ns = it->second.provisional_ns;
	  it->second = r;
	}
      }
    }
    if (b->dirs.empty() || !rv) {
      return;
    }
    for (auto& [p, rd] : b->reading) {
      if (name.starts_with(p)) {
	rd->changed.emplace(Reading::child_of(p, name));
      }
    }
    const int64_t now = revalidation_now_ns();
    std::string prefix = parent_prefix(name);
    for (;;) {
      auto [it, inserted] = b->dirs.try_emplace(prefix);
      auto& r = it->second;
      DirStat st;
      if (!b->fs_root.empty() &&
	  (rv->stat_dir_at(nullptr, b->fs_root, b->fs_versions, prefix, st) == 0)) {
	r.set_own(st);
	r.baseline = true;
      } else {
	r.baseline = false;
      }
      if (!r.provisional_ns) {
	r.provisional_ns = now;
      }
      if (!inserted || prefix.empty()) {
	break;
      }
      for (auto& [p, rd] : b->reading) {
	if (prefix.starts_with(p) && (Reading::child_of(p, prefix) == prefix)) {
	  rd->unread.insert(prefix);
	}
      }
      prefix = parent_prefix(std::string_view{prefix}.substr(0, prefix.size() - 1));
    }
  }

  /* `key` is about to be the current version of its name, and what was is
   * not:  its row says so in the same transaction, so that no listing finds
   * the name twice, or two versions the latest.  Not only the version this
   * change replaced, which the caller knows of:  the cache may have one
   * that another gateway replaced since. */
  template <typename TxnT>
  void replace_current(TxnT& txn, LMDBSafe::MDBDbi& dbi,
		       const cls_rgw_obj_key& key) {
    using namespace LMDBSafe;
    const std::string start = key.name + '\0';
    std::vector<std::pair<std::string, std::string>> rows;
    {
      auto cursor = txn->getCursor(dbi);
      MDBOutVal k, data;
      /* the newest are first, and one is current:  the walk is short */
      for (int rc = cursor.lower_bound(MDBInVal(start), k, data);
	   (rc == 0) && k.get<std::string_view>().starts_with(start);
	   rc = cursor.get(k, data, MDB_NEXT)) {
	rgw_bucket_dir_entry bde{};
	EntryStat st;
	if ((deser_entry(data.get<std::string_view>(), bde, &st).code !=
	     std::errc{0}) || (bde.key.instance == key.instance)) {
	  continue;
	}
	const bool plain = !(bde.flags & rgw_bucket_dir_entry::FLAG_VER);
	if (!plain && !(bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
	  continue;
	}
	if (plain) {
	  /* from before the bucket had versions:  the null version */
	  cursor.del();
	  if (key.instance == "null") {
	    continue;
	  }
	  bde.key.instance = "null";
	  bde.flags |= rgw_bucket_dir_entry::FLAG_VER;
	}
	bde.flags &= ~rgw_bucket_dir_entry::FLAG_CURRENT;
	std::string v;
	if (ser_entry(bde, st, v).code == std::errc{0}) {
	  rows.emplace_back(concat_key(bde.key), std::move(v));
	}
	if (!plain) {
	  break;
	}
      }
    }
    for (const auto& [k, v] : rows) {
      txn->put(dbi, k, v);
    }
  }

  /* The row of a version that a change of RGW's replaced, `bde`.  Where the
   * version's row is there as add_entry() left it when its successor became
   * current, it stays:  it was read from the file.  Unless the file has
   * changed since, outside of RGW:  `bde` is as it was when replaced. */
  int add_replaced(const DoutPrefixProvider* dpp, std::string bname,
		   const rgw_bucket_dir_entry& bde) {
    using namespace LMDBSafe;
    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    un->send_event(bname, bde.key.name + "_ADD");
    if (!b) {
      return 0;
    }
    auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
    {
      unique_lock ulk{b->mtx, std::adopt_lock};
      note_own_change(b, bde.key.name, false, bde.key.instance);
    }
    try {
      const std::string key = concat_key(bde.key);
      {
	auto txn = b->env->getROTransaction();
	MDBOutVal there;
	rgw_bucket_dir_entry e{};
	if ((txn->get(b->dbi, MDBInVal(key), there) == 0) &&
	    (deser_entry(there.get<std::string_view>(), e).code ==
	     std::errc{0}) &&
	    !(e.flags & rgw_bucket_dir_entry::FLAG_CURRENT) &&
	    (e.meta.size == bde.meta.size) &&
	    (e.meta.mtime == bde.meta.mtime)) {
	  return 0;
	}
      }
      std::string v;
      if (ser_entry(bde, v).code != std::errc{0}) {
	return -EIO;
      }
      auto txn = b->env->getRWTransaction();
      if (bde.key.instance == "null") {
	/* as remove_entry() has it:  the null version may have a row
	 * without an instance */
	txn->del(b->dbi, bde.key.name + '\0');
      }
      txn->put(b->dbi, key, v);
      txn->commit();
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: add_replaced failed for "
	<< bname << " key=" << bde.key.name << ": " << e.what() << dendl;
      return -EIO;
    }
    return 0;
  }

  /* `st`, where the caller has it, is the object's recorded stat:  the
   * file as RGW left it, so that a listing's check finds it unchanged. */
  int add_entry(const DoutPrefixProvider* dpp, std::string bname,
		rgw_bucket_dir_entry bde, const EntryStat* st = nullptr) {
    using namespace LMDBSafe;

    ldpp_dout(dpp, 10) << "BucketCache: add_entry bucket=" << bname
      << " key=" << bde.key.name << dendl;

    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    std::string publish_message = bde.key.name + "_ADD";
    un->send_event(bname, publish_message);
    if (b) {
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      unique_lock ulk{b->mtx, std::adopt_lock};
      note_own_change(b, bde.key.name, false, bde.key.instance);
      ulk.unlock();

      try {
        auto txn = b->env->getRWTransaction();
        auto concat_k = concat_key(bde.key);
        std::string ser_data;
	EntryStat rst;
	if (st) {
	  rst = *st;
	  rst.checked_ns = revalidation_now_ns();
	}
        if (ser_entry(bde, rst, ser_data).code != std::errc{0}) {
          return -EIO;
        }
	ldpp_dout(dpp, 10) << "BucketCache: lmdb put bucket=" << bname
	  << " key=" << bde.key.name << dendl;
	if ((bde.flags & rgw_bucket_dir_entry::FLAG_VER) &&
	    (bde.flags & rgw_bucket_dir_entry::FLAG_CURRENT)) {
	  replace_current(txn, b->dbi, bde.key);
	}
        txn->put(b->dbi, concat_k, ser_data);

        txn->commit();
      } catch (const std::exception& e) {
	/* Reported, not swallowed.  A rejected entry means the object is
	 * on disk and absent from every listing, so a caller that
	 * ignores this leaves the cache disagreeing with the tree and
	 * tells the client the write succeeded. */
	ldpp_dout(dpp, 0) << "BucketCache: add_entry failed for "
	  << bname << " key=" << bde.key.name << ": " << e.what()
	  << dendl;
	return -EIO;
      }
    } /* b */

    return 0;
  } /* add_entry */

  /* The longest key LMDB will accept, hence the longest object name
   * this cache can hold.  Zero until the first partition env exists. */
  int max_key_size() const { return lmdbs.max_key_size(); }

  /* (de)serialisation of a cache entry, in one place:  the entry, then
   * its recorded stat.  Every writer goes through ser_entry(), so every
   * value carries a recorded stat, unknown where the writer had none. */
  static zpp::bits::errc ser_entry(const rgw_bucket_dir_entry& bde,
				   const EntryStat& st,
				   std::string& out_data) {
    zpp::bits::out out(out_data);
    struct timespec ts{ceph::real_clock::to_timespec(bde.meta.mtime)};
    return out(bde.key.name, bde.key.instance,
	       bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
	       bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
	       bde.meta.owner_display_name, bde.meta.accounted_size,
	       bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
	       bde.flags,
	       st.ino, st.size, st.mtime_ns, st.ctime_ns, st.checked_ns);
  }

  static zpp::bits::errc ser_entry(const rgw_bucket_dir_entry& bde,
				   std::string& out_data) {
    return ser_entry(bde, EntryStat{}, out_data);
  }

  static zpp::bits::errc deser_entry(std::string_view sv,
				     rgw_bucket_dir_entry& bde,
				     EntryStat* st = nullptr) {
    std::string ser_v{sv};
    zpp::bits::in in_v(ser_v);
    struct timespec ts{};
    auto errc = in_v(bde.key.name, bde.key.instance,
		     bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
		     bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
		     bde.meta.owner_display_name, bde.meta.accounted_size,
		     bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
		     bde.flags);
    if (errc.code == std::errc{0}) {
      bde.meta.mtime = ceph::real_clock::from_timespec(ts);
      if (st) {
	errc = in_v(st->ino, st->size, st->mtime_ns, st->ctime_ns,
		    st->checked_ns);
      }
    }
    return errc;
  }

  /* The flags of an entry as ser_entry() wrote it, for a scan of millions:
   * they come right before the recorded stat, and both have a fixed size,
   * so nothing else has to be read. */
  static std::optional<uint16_t> row_flags(std::string_view row) {
    static_assert(std::is_same_v<decltype(rgw_bucket_dir_entry::flags),
				 uint16_t>);
    static constexpr size_t TAIL = sizeof(uint16_t) + sizeof(EntryStat);
    if (row.size() < TAIL) {
      return std::nullopt;
    }
    uint16_t flags;
    memcpy(&flags, row.data() + row.size() - TAIL, sizeof(flags));
    return flags;
  }

  /* Walk the entries for one object name, deleting those pred selects.
   *
   * Keys sort as name '\0' instance (concat_key), so a name and all of its
   * versions are contiguous:  a bounded walk, not a bucket scan.
   *
   * `limit` caps how many are removed in this pass, 0 meaning no cap.  A
   * caller which must hold the removed entries in memory needs the cap:  the
   * version count of a single key is client-controlled and unbounded, so
   * buffering all of them is not safe.  `taken` may be nullptr when the
   * caller only wants them gone.
   *
   * Deletion happens at the cursor, which is safe mid-walk.  Insertion is
   * deliberately *not* done here -- putting a key mid-walk risks feeding the
   * walk its own output, or invalidating the cursor.  Callers that insert do
   * so after this returns.
   *
   * Returns the number removed.
   */
  template <typename TxnT>
  int take_entries(const DoutPrefixProvider* dpp, TxnT& txn,
		   LMDBSafe::MDBDbi& dbi, const std::string& name,
		   remove_entries_pred_t& pred, size_t limit,
		   std::vector<rgw_bucket_dir_entry>* taken) {
    using namespace LMDBSafe;

    auto cursor = txn->getCursor(dbi);
    MDBOutVal key, data;
    int removed = 0;

    std::string start{name};
    start += '\0';
    MDBInVal k(start);

    int rc = cursor.lower_bound(k, key, data);
    while (rc == 0) {
      if (limit && (size_t) removed >= limit) {
	break;
      }
      std::string_view kv = key.get<std::string_view>();
      /* out of this name's range:  what bounds the walk */
      if (kv.size() < name.size() + 1 ||
	  kv.compare(0, name.size(), name) != 0 ||
	  kv[name.size()] != '\0') {
	break;
      }

      rgw_bucket_dir_entry bde{};
      auto errc = deser_entry(data.get<std::string_view>(), bde);
      if (errc.code != std::errc{0}) {
	/* unreadable:  drop it rather than leave behind something no caller
	 * can reason about */
	ldpp_dout(dpp, 0) << "BucketCache: take_entries deserialization error"
	  << " name=" << name << " errc=" << static_cast<int>(errc.code)
	  << dendl;
	cursor.del();
	++removed;
      } else if (pred(bde)) {
	cursor.del();
	++removed;
	if (taken) {
	  taken->push_back(std::move(bde));
	}
      }
      rc = cursor.get(key, data, MDB_NEXT);
    }
    return removed;
  } /* take_entries */

  /* Remove the entries for one object name which pred selects -- its current
   * entry, its versions, or any subset -- in a single transaction and one
   * bounded walk, rather than a point delete and a transaction per version.
   *
   * Returns the number removed, or a negative errno. */
  int remove_entries(const DoutPrefixProvider* dpp, std::string bname,
		     const std::string& name, remove_entries_pred_t&& pred) {
    using namespace LMDBSafe;

    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    if (! b) {
      return 0;
    }
    auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
    unique_lock ulk{b->mtx, std::adopt_lock};
    note_own_change(b, name, true);
    ulk.unlock();

    int removed = 0;
    try {
      auto txn = b->env->getRWTransaction();
      /* nullptr:  removal needs no copy of what it removed, so there is
       * nothing here to grow with the version count */
      removed = take_entries(dpp, txn, b->dbi, name, pred,
			     0 /* no limit */, nullptr);
      txn->commit();
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 0) << "BucketCache: remove_entries failed for "
	<< bname << "/" << name << ": " << e.what() << dendl;
      return -EIO;
    }

    ldpp_dout(dpp, 10) << "BucketCache: remove_entries bucket=" << bname
      << " name=" << name << " removed=" << removed << dendl;
    return removed;
  } /* remove_entries */

  /* Move the entries for one object name to another name, and optionally
   * another bucket.
   *
   * A rename changes an object's key and nothing else, so entries are
   * *rekeyed*:  taken as they are and reinserted under the new name.  Nothing
   * is re-read from the store and nothing re-described, so etag, size, mtime,
   * owner, flags and version ids survive because they are never recomputed.
   *
   * Done in chunks.  A key's version count is client-controlled and
   * unbounded, so the entries cannot all be held in memory;  and they cannot
   * be reinserted during the walk that removes them.  Each pass therefore
   * takes at most CHUNK, inserts them, and resumes -- correct without a
   * carried cursor, because a taken entry is deleted and so the next
   * lower_bound() lands on the first one left.
   *
   * A multi-chunk move is consequently not atomic in the cache.  That is
   * acceptable here and asymmetric in the safe direction:  each chunk deletes
   * before it inserts, so an interruption can leave an entry *missing*, which
   * the next fill restores, but never duplicated, which it would not.
   *
   * Returns the number moved, or a negative errno. */
  int rename_entries(const DoutPrefixProvider* dpp,
		     std::string src_bname, const std::string& src_name,
		     std::string dst_bname, const std::string& dst_name,
		     remove_entries_pred_t&& pred, rekey_entry_cb_t&& xform) {
    using namespace LMDBSafe;

    constexpr size_t CHUNK = 1024;
    const bool same_bucket = (src_bname == dst_bname);

    if (same_bucket && src_name == dst_name) {
      return 0; /* nothing to do, and walking into our own output */
    }

    GetBucketResult sgbr = get_bucket(dpp, src_bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [sb /* BucketCacheEntry */, sflags] = sgbr;
    if (! sb) {
      return 0;
    }
    auto sunref = make_scope_guard([this, sb]{ lru.unref(sb, cohort::lru::FLAG_NONE); });
    {
      unique_lock ulk{sb->mtx, std::adopt_lock};
      note_own_change(sb, src_name, true);
      if (same_bucket) {
	note_own_change(sb, dst_name, true);
      }
      ulk.unlock();
    }

    /* the name changes, then the caller's transform has its say */
    const auto put_rekeyed =
      [&dst_name, &xform](auto& txn, LMDBSafe::MDBDbi& dbi,
			  std::vector<rgw_bucket_dir_entry>& chunk) {
	for (auto& bde : chunk) {
	  bde.key.name = dst_name;
	  xform(bde);
	  std::string ser_data;
	  if (ser_entry(bde, ser_data).code != std::errc{0}) {
	    continue;
	  }
	  txn->put(dbi, concat_key(bde.key), ser_data);
	}
      };

    int moved = 0;
    for (;;) {
      std::vector<rgw_bucket_dir_entry> chunk;
      try {
	auto txn = sb->env->getRWTransaction();
	(void) take_entries(dpp, txn, sb->dbi, src_name, pred, CHUNK, &chunk);
	if (same_bucket) {
	  put_rekeyed(txn, sb->dbi, chunk);
	}
	txn->commit();
      } catch (const std::exception& e) {
	ldpp_dout(dpp, 0) << "BucketCache: rename_entries failed for "
	  << src_bname << "/" << src_name << ": " << e.what() << dendl;
	return -EIO;
      }

      if (! same_bucket && ! chunk.empty()) {
	GetBucketResult dgbr = get_bucket(dpp, dst_bname,
					  BucketCache<D, B, YP>::FLAG_LOCK);
	auto [db /* BucketCacheEntry */, dflags] = dgbr;
	if (db) {
	  auto dunref = make_scope_guard([this, db]{ lru.unref(db, cohort::lru::FLAG_NONE); });
	  {
	    unique_lock ulk{db->mtx, std::adopt_lock};
	    note_own_change(db, dst_name, true);
	    ulk.unlock();
	  }
	  try {
	    auto txn = db->env->getRWTransaction();
	    put_rekeyed(txn, db->dbi, chunk);
	    txn->commit();
	  } catch (const std::exception& e) {
	    ldpp_dout(dpp, 0) << "BucketCache: rename_entries destination "
	      << dst_bname << "/" << dst_name << " failed: " << e.what()
	      << ";  those entries are gone from the source and the next fill "
	      << "restores them" << dendl;
	    return -EIO;
	  }
	}
      }

      moved += (int) chunk.size();
      if (chunk.size() < CHUNK) {
	break;
      }
    }

    ldpp_dout(dpp, 10) << "BucketCache: rename_entries "
      << src_bname << "/" << src_name << " -> " << dst_bname << "/" << dst_name
      << " moved=" << moved << dendl;
    return moved;
  } /* rename_entries */

  int remove_entry(const DoutPrefixProvider* dpp, std::string bname, cls_rgw_obj_key key) {
    using namespace LMDBSafe;

    /* normalize null-version instance: the cache may store entries with
     * instance="" or instance="null" depending on the code path (fill_cache
     * uses "null", delete_object uses "").  Try both so removal always
     * matches regardless of which convention the caller uses. */
    if (key.instance == "null") {
      key.instance.clear();
    }
    bool try_null_instance = key.instance.empty();

    ldpp_dout(dpp, 10) << "BucketCache: remove_entry bucket=" << bname
      << " key=" << key.name << " instance=" << key.instance << dendl;

    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    std::string publish_message = key.name + "_REMOVE";  // Is this key.name correct?
    un->send_event(bname, publish_message);
    if (b) {
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      unique_lock ulk{b->mtx, std::adopt_lock};
      note_own_change(b, key.name, false, key.instance);
      ulk.unlock();

      try {
        auto txn = b->env->getRWTransaction();
        auto concat_k = concat_key(key);
	ldpp_dout(dpp, 10) << "BucketCache: lmdb del bucket=" << bname
	  << " key=" << key.name << dendl;
        txn->del(b->dbi, concat_k);
        if (try_null_instance) {
          cls_rgw_obj_key null_key = key;
          null_key.instance = "null";
          auto null_concat_k = concat_key(null_key);
          txn->del(b->dbi, null_concat_k);
        }
        txn->commit();
      } catch (const std::exception& e) {
	ldpp_dout(dpp, 0) << "BucketCache: remove_entry del failed for "
	  << bname << " key=" << key.name << ": " << e.what() << dendl;
      }
    } else {
      ldpp_dout(dpp, 2) << "BucketCache: remove_entry bucket not cached: "
	<< bname << dendl;
    }

    return 0;
  } /* remove_entry */

  /* invalidate a bucket's listing cache.
   *
   * recycle=false (default): clear the LMDB data but keep the DBI
   *   handle mapped to this bucket name for future reuse.
   *
   * recycle=true: clear the LMDB data and return the DBI handle to
   *   a free pool so it can be assigned to a different name.  Use
   *   for multipart upload shadows whose unique names are never
   *   reused — without recycling, each upload permanently consumes
   *   a DBI slot. */
  int invalidate_bucket(const DoutPrefixProvider* dpp, std::string bname,
			bool recycle = false) {
    using namespace LMDBSafe;

    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B, YP>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    std::string publish_message = "_INVALID";
    un->send_event(bname, publish_message);
    if (b) {
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      unique_lock ulk{b->mtx, std::adopt_lock};

      ldpp_dout(dpp, 2) << "BucketCache: invalidate bucket=" << bname
	<< (recycle ? " (recycle)" : "") << dendl;

      /* before the drop:  a batch stored before this is dropped, and none
       * is stored after */
      if (b->filling) {
	b->filling->cancel();
	b->filling.reset();
      }
      try {
        auto txn = b->env->getRWTransaction();
        mdb_drop(*txn, b->dbi, 0);
        txn->commit();
      } catch (const LMDBSafe::LMDBError& e) {
	ldpp_dout(dpp, 0) << "BucketCache: invalidate mdb_drop failed for "
	  << bname << ": " << e.what() << dendl;
      }
      if (recycle) {
	lmdbs.recycle_dbi(b);
      }
      b->flags &= ~BucketCacheEntry<D, B, YP>::FLAG_FILLED;
      b->dirs.clear();
      b->fs_root.clear();

      ulk.unlock();
    } /* b */

    return 0;
  } /* invalidate_bucket */
}; /* BucketCache */

} // namespace file::listing
