// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/*
 * Multi-RADOS Percolator OSD Object Class (cls_percolator)
 *
 * Implements Percolator 2PC, TiKV Async Commit (with peering-interval-tagged,
 * bounded-LRU Concurrency Manager max_ts and max_commit_ts TSO bounding), 1PC,
 * Overlapped Rollback protection, crash recovery (CheckTxnStatus /
 * CheckSecondaryLocks / ResolveLock / GetLock / ScanLocks), descending MVCC
 * reads (a point lookup at or above a key's newest data version), and
 * resurrection-proof MVCC GC. Timestamps are supplied exclusively by the
 * external MON-coordinated librados-tso service (no OSD-object TSO).
 */

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <errno.h>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "objclass/objclass.h"
#include "osd/osd_types.h"
#ifdef WITH_CRIMSON
#include "crimson/common/config_proxy.h"
#else
#include "common/config_proxy.h"
#endif
#include "cls/percolator/cls_percolator_types.h"

CLS_VER(1, 0)
CLS_NAME(percolator)

using ceph::bufferlist;
using namespace cls::percolator;

namespace {

constexpr size_t kShortValueLimit = 256;
constexpr size_t kGcBatchLimit = 1024;
constexpr size_t kCmNumStripes = 64;
constexpr size_t kCmMaxPerStripe = 1024; // 65,536 total bounded LRU entries per OSD
// Per-object high-water mark of the safe points MVCC GC has collected at.
const std::string& kGcSafePointKey = kGcMarkOmapKey;

// Per-OSD sharded bounded-LRU Concurrency Manager tracking (pg_seed, synced_interval, max_ts)
// per (pool, oid).
//
// Safety invariant (verified in src/percolator/model/):
//   - Async Commit and 1PC are permitted ONLY when:
//       entry.pg_seed == cur_pg_seed && entry.synced_interval == cur_interval && cur_interval > 0.
//   - Reads (get/scan) and commits update max_ts = max(max_ts, ts), NEVER flipping
//     synced_interval. Thus stale readers, in-flight 2PC commits, A->B->A primary transfers
//     with stale RAM, PG splits/merges, and newly created objects after -ENOENT reads all
//     safely fall back to 2PC until an explicit post-interval sync_max_ts succeeds.
//   - LRU eviction forgets an entry's synced bit, so the next prewrite on that object
//     falls back to 2PC and re-syncs. It must not forget the entry's max_ts as well:
//     sync_max_ts only raises max_ts to the timestamp the client allocated before
//     sending it, and a snapshot read with a later read_ts may have been served (and
//     its entry evicted) in between. The evicted max_ts is therefore folded into a
//     per-stripe high-water mark that every entry of the stripe starts from.
struct CmEntry {
  uint32_t pg_seed = 0;
  uint32_t synced_interval = 0;
  uint64_t max_ts = 0;
};

struct CmStripe {
  std::mutex mu;
  std::list<std::pair<std::string, CmEntry>> lru;
  std::unordered_map<std::string, std::list<std::pair<std::string, CmEntry>>::iterator> idx;
  // Highest max_ts of any entry evicted from this stripe: a lower bound for the
  // max_ts of every object that has no entry (any more).
  uint64_t evicted_max_ts = 0;

  CmEntry* find_touch(const std::string& key) {
    auto it = idx.find(key);
    if (it == idx.end()) {
      return nullptr;
    }
    lru.splice(lru.begin(), lru, it->second);
    return &it->second->second;
  }

  CmEntry& get_or_insert(const std::string& key) {
    if (CmEntry* existing = find_touch(key)) {
      return *existing;
    }
    while (idx.size() >= kCmMaxPerStripe && !lru.empty()) {
      evicted_max_ts = std::max(evicted_max_ts, lru.back().second.max_ts);
      idx.erase(lru.back().first);
      lru.pop_back();
    }
    CmEntry fresh;
    fresh.max_ts = evicted_max_ts;
    lru.emplace_front(key, fresh);
    idx.emplace(lru.front().first, lru.begin());
    return lru.front().second;
  }
};

std::array<CmStripe, kCmNumStripes> g_cm_stripes;

CmStripe& stripe_for(const std::string& key) {
  return g_cm_stripes[std::hash<std::string>{}(key) % kCmNumStripes];
}

inline bool is_valid_ts(uint64_t ts) {
  return ts > 0 && ts < kMaxSafeTs;
}

inline bool is_valid_start_ts(uint64_t ts) {
  // Reserve headroom so start_ts + 1 is strictly < kMaxSafeTs (always committable).
  return ts > 0 && ts < (kMaxSafeTs - 1);
}

inline bool is_valid_opt_ts(uint64_t ts) {
  return ts < kMaxSafeTs;
}

inline bool is_valid_keyref(const KeyRef& kr) {
  return !kr.pool.empty() && kr.pool.size() <= kMaxKeyLen &&
         !kr.oid.empty() && kr.oid.size() <= kMaxKeyLen &&
         !kr.key.empty() && kr.key.size() <= kMaxKeyLen;
}

inline uint64_t sat_inc(uint64_t ts) {
  return (ts < UINT64_MAX) ? (ts + 1) : UINT64_MAX;
}

uint64_t now_epoch_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

// Key Concurrency Manager per (pool, nspace, oid, snap) so distinct namespaces
// or snapshots in the same pool can never alias each other's synced state.
std::string obj_cm_key(cls_method_context_t hctx) {
  const object_info_t& oi = cls_get_object_info(hctx);
  std::string k;
  k.reserve(32 + oi.soid.nspace.size() + oi.soid.oid.name.size());
  k.append(std::to_string(oi.soid.pool));
  k.push_back('\0');
  k.append(oi.soid.nspace);
  k.push_back('\0');
  k.append(oi.soid.oid.name);
  k.push_back('\0');
  k.append(std::to_string(static_cast<uint64_t>(oi.soid.snap)));
  return k;
}

void cm_invalidate(cls_method_context_t hctx) {
  const std::string key = obj_cm_key(hctx);
  CmStripe& st = stripe_for(key);
  std::lock_guard<std::mutex> lk(st.mu);
  CmEntry* e = st.find_touch(key);
  if (e) {
    e->synced_interval = 0;
    e->max_ts = st.evicted_max_ts;
  }
}

// The object is being removed (remove_if_empty). Whatever recreates it next --
// a prewrite, but also a rollback record written by lock resolution or a plain
// RADOS write -- must find it unsynced, like a brand-new object: reads of the
// absent object never reach this class (the client turns -ENOENT into "not
// found"), so the entry's max_ts no longer covers every read served on it.
// max_ts itself is kept; it is still a valid lower bound.
void cm_unsync_removed(cls_method_context_t hctx) {
  const std::string key = obj_cm_key(hctx);
  CmStripe& st = stripe_for(key);
  std::lock_guard<std::mutex> lk(st.mu);
  CmEntry* e = st.find_touch(key);
  if (e) {
    e->synced_interval = 0;
  }
}

void current_pg_interval(cls_method_context_t hctx, uint32_t& pg_seed, uint32_t& interval) {
  int64_t pool = 0;
  pg_seed = 0;
  interval = 0;
  cls_get_pg_interval(hctx, &pool, &pg_seed, &interval);
}

// Inspect current Concurrency Manager state for this object in the active PG interval.
bool cm_check_synced(cls_method_context_t hctx, uint32_t& cur_seed,
                     uint32_t& cur_interval, uint64_t& out_max_ts) {
  current_pg_interval(hctx, cur_seed, cur_interval);
  const std::string key = obj_cm_key(hctx);
  CmStripe& st = stripe_for(key);
  std::lock_guard<std::mutex> lk(st.mu);
  CmEntry* e = st.find_touch(key);
  if (!e) {
    out_max_ts = st.evicted_max_ts;
    return false;
  }
  if (e->pg_seed == cur_seed && e->synced_interval == cur_interval && cur_interval > 0) {
    out_max_ts = e->max_ts;
    return true;
  }
  // Unsynced in the current PG interval (restart, A->B->A failover, PG split, or fresh obj)
  out_max_ts = (e->pg_seed == cur_seed && e->synced_interval == 0) ? e->max_ts
                                                                    : st.evicted_max_ts;
  return false;
}

// Update max_ts on read/commit/1PC WITHOUT flipping synced_interval.
uint64_t cm_update_max_ts(cls_method_context_t hctx, uint64_t ts) {
  uint32_t cur_seed = 0, cur_interval = 0;
  current_pg_interval(hctx, cur_seed, cur_interval);
  const std::string key = obj_cm_key(hctx);
  CmStripe& st = stripe_for(key);
  std::lock_guard<std::mutex> lk(st.mu);
  CmEntry& e = st.get_or_insert(key);
  if (e.synced_interval != 0 &&
      (e.pg_seed != cur_seed || e.synced_interval != cur_interval)) {
    e.pg_seed = cur_seed;
    e.synced_interval = 0;
    e.max_ts = st.evicted_max_ts;
  } else if (e.synced_interval == 0) {
    e.pg_seed = cur_seed;
  }
  if (ts > e.max_ts) {
    e.max_ts = ts;
  }
  return e.max_ts;
}

std::string hex_inv_ts(uint64_t ts) {
  char buf[17];
  std::snprintf(buf, sizeof(buf), "%016llx",
                static_cast<unsigned long long>(~ts));
  return std::string(buf, 16);
}

bool parse_inv_ts(const std::string& suffix, uint64_t& out_ts) {
  if (suffix.size() != 16) return false;
  uint64_t inv = 0;
  for (char c : suffix) {
    uint64_t digit = 0;
    if (c >= '0' && c <= '9') {
      digit = static_cast<uint64_t>(c - '0');
    } else if (c >= 'a' && c <= 'f') {
      digit = static_cast<uint64_t>(10 + (c - 'a'));
    } else if (c >= 'A' && c <= 'F') {
      digit = static_cast<uint64_t>(10 + (c - 'A'));
    } else {
      return false;
    }
    inv = (inv << 4) | digit;
  }
  out_ts = ~inv;
  return true;
}

std::string len_key(const std::string& key) {
  char buf[12];
  std::snprintf(buf, sizeof(buf), "%08zx:", key.size());
  return std::string(buf) + key;
}

std::string lock_omap_key(const std::string& key) {
  return "L:" + len_key(key);
}

std::string write_prefix(const std::string& key) {
  return "W:" + len_key(key) + ":";
}

std::string write_omap_key(const std::string& key, uint64_t commit_ts) {
  return write_prefix(key) + hex_inv_ts(commit_ts);
}

std::string data_prefix(const std::string& key) {
  return "D:" + len_key(key) + ":";
}

std::string data_omap_key(const std::string& key, uint64_t start_ts) {
  return data_prefix(key) + hex_inv_ts(start_ts);
}

std::string dir_omap_key(const std::string& key) {
  return "K:" + key;
}

int read_lock(cls_method_context_t hctx, const std::string& key,
              LockRecord& out_lock, bool& exists) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, lock_omap_key(key), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    exists = false;
    return 0;
  }
  if (r < 0) return r;
  if (!wire::decode_full(bl, out_lock)) {
    return -EIO;
  }
  exists = true;
  return 0;
}

int write_lock(cls_method_context_t hctx, const std::string& key,
               const LockRecord& lock) {
  bufferlist bl;
  lock.encode(bl);
  return cls_cxx_map_set_val(hctx, lock_omap_key(key), &bl);
}

int read_write_at(cls_method_context_t hctx, const std::string& key,
                  uint64_t ts, WriteRecord& out_w, bool& exists) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, write_omap_key(key, ts), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    exists = false;
    return 0;
  }
  if (r < 0) return r;
  if (!wire::decode_full(bl, out_w)) {
    return -EIO;
  }
  exists = true;
  return 0;
}

inline bool is_data_write(uint8_t write_type) {
  return write_type == WRITE_PUT || write_type == WRITE_DELETE;
}

// Value of the K:<key> directory entry. Besides listing the key for prefix
// scans and GC, it names the newest committed data version (PUT or DELETE) of
// the key, so that a read at or above that version is a point lookup however
// many ROLLBACK / LOCK records have accumulated above it.
//
// Entries written before this field existed hold the single byte "1". Those,
// and anything else that does not decode, mean "unknown": readers then walk
// the write records.
struct DirMarker {
  bool known = false;            // not stored
  uint64_t latest_data_cts = 0;  // 0: the key has no PUT/DELETE version

  void encode(bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](bufferlist& b) {
      wire::put_u64(b, latest_data_cts);
    });
  }
};

DirMarker decode_dir_marker(const bufferlist& bl) {
  DirMarker dm;
  auto it = bl.cbegin();
  dm.known = wire::decode_envelope(it, 1, [&](uint8_t, bufferlist::const_iterator& b) {
    return wire::get_u64(b, dm.latest_data_cts);
  });
  if (!dm.known) {
    dm.latest_data_cts = 0;
  }
  return dm;
}

int read_dir_marker(cls_method_context_t hctx, const std::string& key,
                    DirMarker& out, bool& listed) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, dir_omap_key(key), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    listed = false;
    out = DirMarker{};
    return 0;
  }
  if (r < 0) return r;
  listed = true;
  out = decode_dir_marker(bl);
  return 0;
}

int write_dir_marker(cls_method_context_t hctx, const std::string& key,
                     uint64_t latest_data_cts) {
  DirMarker dm;
  dm.latest_data_cts = latest_data_cts;
  bufferlist bl;
  dm.encode(bl);
  return cls_cxx_map_set_val(hctx, dir_omap_key(key), &bl);
}

// Stores the write record of `key` at `ts` and keeps the key's directory entry
// current. `in_place` rewrites a record that already exists, which leaves the
// directory entry as it is.
//
// OMAP reads in a class method do not see writes staged earlier by the same
// op, so this relies on an op storing at most one new record per key (every
// method rejects duplicate keys).
int put_write_at(cls_method_context_t hctx, const std::string& key,
                 uint64_t ts, const WriteRecord& w, bool in_place = false) {
  bufferlist bl;
  w.encode(bl);
  int r = cls_cxx_map_set_val(hctx, write_omap_key(key, ts), &bl);
  if (r < 0 || in_place) return r;
  if (is_data_write(w.write_type)) {
    // The data versions of a key are committed in increasing commit_ts order:
    // each one held the key's lock or, for 1PC, passed the write-conflict
    // check against all earlier ones. So this one is now the newest.
    return write_dir_marker(hctx, key, ts);
  }
  // ROLLBACK and LOCK records do not change which data version is the newest;
  // only make sure the key is listed.
  bufferlist cur;
  r = cls_cxx_map_get_val(hctx, dir_omap_key(key), &cur);
  if (r == -ENOENT || r == -ENODATA) {
    return write_dir_marker(hctx, key, 0);
  }
  return (r < 0) ? r : 0;
}

// Stream writes in descending commit_ts order starting strictly after `start_after`.
// Calls `visitor(commit_ts, WriteRecord)` and stops immediately when visitor returns false.
template <typename Visitor>
int visit_writes_desc(cls_method_context_t hctx, const std::string& key,
                      std::string start_after, Visitor&& visitor,
                      uint64_t batch_size = 64,
                      uint32_t max_steps = kMaxWriteChainScan) {
  const std::string pfx = write_prefix(key);
  bool more = true;
  uint32_t steps = 0;
  while (more) {
    std::map<std::string, bufferlist> vals;
    int r = cls_cxx_map_get_vals(hctx, start_after, pfx, batch_size, &vals, &more);
    if (r == -ENOENT || r == -ENODATA) return 0;
    if (r < 0) return r;
    if (vals.empty()) break;
    for (const auto& [ok, bl] : vals) {
      start_after = ok;
      if (++steps > max_steps) {
        return -E2BIG;
      }
      if (ok.size() != pfx.size() + 16) continue;
      uint64_t cts = 0;
      if (!parse_inv_ts(ok.substr(pfx.size()), cts)) continue;
      WriteRecord w;
      if (!wire::decode_full(bl, w)) {
        return -EIO;
      }
      if (!visitor(cts, w)) {
        return 0;
      }
    }
  }
  return 0;
}

enum class TxnRecordKind { NONE, COMMITTED, ROLLED_BACK };

// Determine whether transaction `start_ts` already committed or rolled back.
// Stops immediately once cts < start_ts (commit_ts > start_ts always; rollback sits at start_ts).
int find_txn_write_record(cls_method_context_t hctx, const std::string& key,
                          uint64_t start_ts, TxnRecordKind& out_kind,
                          uint64_t& out_commit_ts) {
  out_kind = TxnRecordKind::NONE;
  out_commit_ts = 0;
  return visit_writes_desc(hctx, key, "", [&](uint64_t cts, const WriteRecord& w) -> bool {
    if (cts < start_ts) {
      return false;
    }
    if (w.start_ts == start_ts) {
      if (w.write_type == WRITE_ROLLBACK) {
        out_kind = TxnRecordKind::ROLLED_BACK;
      } else {
        out_kind = TxnRecordKind::COMMITTED;
        out_commit_ts = cts;
      }
      return false;
    }
    if (cts == start_ts && w.overlapped_rollback) {
      out_kind = TxnRecordKind::ROLLED_BACK;
      return false;
    }
    return true;
  });
}

// Loads data version `w` of `key`, committed at `cts`.
int load_data_version(cls_method_context_t hctx, const std::string& key, uint64_t cts,
                      const WriteRecord& w, bool& found, uint64_t& out_commit_ts,
                      bufferlist& out_val) {
  out_commit_ts = cts;
  if (w.write_type == WRITE_DELETE) {
    found = false;
    return 0;
  }
  found = true;
  if (w.has_short_value) {
    out_val = w.short_value;
    return 0;
  }
  int r = cls_cxx_map_get_val(hctx, data_omap_key(key, w.start_ts), &out_val);
  if (r == -ENOENT || r == -ENODATA) {
    return -EIO;
  }
  return r;
}

// Snapshot Isolation read of `key` at `read_ts`: its newest PUT / DELETE
// version with commit_ts <= read_ts.
//
// The key's directory entry names its newest data version, so a read at or
// above that version -- every reader that started after the last committed
// change of the key -- is a point lookup of that record, however many
// ROLLBACK / LOCK records sit above it. Only a read below the newest data
// version walks the write records downwards from read_ts; that walk is linear
// in the ROLLBACK / LOCK records it has to skip and gives up with -E2BIG after
// kMaxWriteChainScan of them.
//
// `dir_marker` is the value of K:<key> when the caller already has it (scan).
int resolve_visible_value(cls_method_context_t hctx, const std::string& key,
                          uint64_t read_ts, bool& found, uint64_t& out_commit_ts,
                          bufferlist& out_val, const bufferlist* dir_marker = nullptr) {
  found = false;
  out_commit_ts = 0;
  out_val.clear();

  DirMarker dm;
  if (dir_marker) {
    dm = decode_dir_marker(*dir_marker);
  } else {
    bool listed = false;
    int mr = read_dir_marker(hctx, key, dm, listed);
    if (mr < 0) return mr;
    if (!listed) {
      return 0; // the key has no write record at all
    }
  }
  if (dm.known) {
    if (dm.latest_data_cts == 0) {
      return 0; // only ROLLBACK / LOCK records
    }
    if (dm.latest_data_cts <= read_ts) {
      WriteRecord latest;
      bool has_latest = false;
      int lr = read_write_at(hctx, key, dm.latest_data_cts, latest, has_latest);
      if (lr < 0) return lr;
      if (has_latest && is_data_write(latest.write_type)) {
        return load_data_version(hctx, key, dm.latest_data_cts, latest,
                                 found, out_commit_ts, out_val);
      }
      // The directory entry and the write records disagree; the walk below is
      // authoritative.
    }
  }

  // Exact check at cts == read_ts (map_get_vals start_after is strictly greater)
  WriteRecord exact;
  bool has_exact = false;
  int r = read_write_at(hctx, key, read_ts, exact, has_exact);
  if (r < 0) return r;
  if (has_exact && is_data_write(exact.write_type)) {
    return load_data_version(hctx, key, read_ts, exact, found, out_commit_ts, out_val);
  }

  int data_err = 0;
  r = visit_writes_desc(
      hctx, key, write_omap_key(key, read_ts),
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts > read_ts) return true;
        if (!is_data_write(w.write_type)) return true;
        data_err = load_data_version(hctx, key, cts, w, found, out_commit_ts, out_val);
        return false;
      },
      16);
  if (r < 0) return r;
  return data_err;
}

// MVCC GC removes commit and rollback records, and from then on "no lock and
// no record" for a transaction no longer proves that it never committed here.
// Each object therefore remembers the highest safe point GC has collected at,
// and lock resolution refuses to conclude anything from a missing record at or
// below it (STATUS_TXN_PRUNED) instead of fabricating a rollback. This can only
// happen when gc ran while a lock at or below its safe point was still
// unresolved on some object -- which callers of gc have to rule out first
// (scan_locks) -- and it turns that mistake from a silently half-applied
// transaction into an error.
int read_gc_safe_point(cls_method_context_t hctx, uint64_t& out_safe_point) {
  out_safe_point = 0;
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, kGcSafePointKey, &bl);
  if (r == -ENOENT || r == -ENODATA) return 0;
  if (r < 0) return r;
  auto it = bl.cbegin();
  GcSafePointRecord rec;
  if (!rec.decode(it)) return -EIO;
  out_safe_point = rec.safe_point;
  return 0;
}

int write_gc_safe_point(cls_method_context_t hctx, uint64_t safe_point) {
  bufferlist bl;
  GcSafePointRecord{safe_point}.encode(bl);
  return cls_cxx_map_set_val(hctx, kGcSafePointKey, &bl);
}

// ---- Transaction age limit ----
//
// After MVCC GC has collected at safe point sp, no transaction with a
// timestamp <= sp may read or prewrite again, on any object: it could miss a
// collected version or re-lock a key whose rollback record is gone. Objects
// without state (new ones, or ones GC removed) cannot remember sp, so the
// rule is enforced by time instead:
//  - a read or prewrite is refused once its timestamp is older than
//    L = osd_percolator_max_txn_age by this OSD's clock;
//  - gc is refused at a safe point younger than L + M (M =
//    osd_percolator_gc_safety_margin) by this OSD's clock.
// So once some OSD has accepted sp, every timestamp <= sp is older than L on
// every OSD whose clock is less than M behind it. Only the numeric physical
// part of the timestamps is compared with OSD clocks on both sides, so it
// does not matter how far the TSO timeline leads the wall clock.
struct AgeLimits {
  uint64_t max_age_ms = 0;
  uint64_t margin_ms = 0;
};

AgeLimits age_limits(cls_method_context_t hctx) {
  const auto& conf = cls_get_config(hctx);
  AgeLimits l;
  l.max_age_ms = conf.get_val<uint64_t>("osd_percolator_max_txn_age") * 1000ULL;
  l.margin_ms = conf.get_val<uint64_t>("osd_percolator_gc_safety_margin") * 1000ULL;
  return l;
}

uint64_t ts_age_ms(uint64_t ts) {
  const uint64_t now = now_epoch_ms();
  const uint64_t phys = ts >> 18;
  return (now > phys) ? (now - phys) : 0;
}

bool ts_too_old(cls_method_context_t hctx, uint64_t ts) {
  return ts_age_ms(ts) > age_limits(hctx).max_age_ms;
}

bool safe_point_too_recent(cls_method_context_t hctx, uint64_t safe_point) {
  const AgeLimits l = age_limits(hctx);
  return ts_age_ms(safe_point) < l.max_age_ms + l.margin_ms;
}

// Why a read at `read_ts` is refused (0: it is not). The object's own GC safe
// point is the exact second line behind the age limit: it still protects the
// object if the age limit was raised after a GC or an OSD clock is wrong.
// A read exactly at the safe point is fine: GC keeps the newest version at or
// below it.
int read_refusal(cls_method_context_t hctx, uint64_t read_ts, uint8_t& out_status) {
  out_status = 0;
  if (ts_too_old(hctx, read_ts)) {
    out_status = STATUS_TXN_TOO_OLD;
    return 0;
  }
  uint64_t gc_safe_point = 0;
  int r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0) return r;
  if (read_ts < gc_safe_point) {
    out_status = STATUS_BELOW_GC_SAFE_POINT;
  }
  return 0;
}

void removal_horizon(cls_method_context_t hctx, uint64_t& horizon_ms, uint64_t& allowance_ms);

// Why a prewrite of transaction `start_ts` would be refused (0: it is not).
// The caller refuses only if the transaction has left no trace of its own on
// the keys of the op (see prewrite_own_trace); with a trace the prewrite is a
// retry and gets its earlier answer. Without a trace:
//  - STATUS_BELOW_GC_SAFE_POINT: start_ts is at or below this object's GC
//    safe point (a transaction at the safe point itself too: its rollback
//    record there may have been collected); or it is older than the age
//    limit and also older than the removal horizon H: GC removes an object
//    only once its safe point is H + A old, so the object may have been
//    removed (and recreated since, without a safe point) together with a
//    commit or rollback record of the transaction. GC may have collected the
//    transaction's own records, so whether it committed cannot be told here:
//    the outcome is unknown.
//  - STATUS_TXN_TOO_OLD: older than the age limit, younger than H and above
//    the safe point. Nothing of the transaction can have been collected here,
//    and it left no trace, so it never prewrote this object and now never
//    will: a definite abort.
// The safe point takes precedence over the age limit. (H >= L in production:
// L is at most 86400 s; only osd_percolator_debug_removal_horizon can make H
// smaller, and then every too-old transaction is BELOW_GC_SAFE_POINT.)
int prewrite_refusal(cls_method_context_t hctx, uint64_t start_ts, uint8_t& out_status) {
  out_status = 0;
  uint64_t gc_safe_point = 0;
  int r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0) return r;
  if (start_ts <= gc_safe_point) {
    out_status = STATUS_BELOW_GC_SAFE_POINT;
    return 0;
  }
  if (!ts_too_old(hctx, start_ts)) {
    return 0;
  }
  uint64_t horizon_ms = 0, allowance_ms = 0;
  removal_horizon(hctx, horizon_ms, allowance_ms);
  out_status = (ts_age_ms(start_ts) >= horizon_ms) ? STATUS_BELOW_GC_SAFE_POINT
                                                   : STATUS_TXN_TOO_OLD;
  return 0;
}

// Whether the object carries Percolator state: a GC safe point, a key
// directory entry or a lock that decode as ours. GC must neither stamp nor
// remove an object of some other application that happens to live in the
// same pool.
int is_percolator_object(cls_method_context_t hctx, bool& out) {
  out = false;
  uint64_t sp = 0;
  int r = read_gc_safe_point(hctx, sp);
  if (r == 0 && sp > 0) {
    out = true;
    return 0;
  }
  if (r < 0 && r != -EIO) return r;
  {
    std::map<std::string, bufferlist> vals;
    bool more = false;
    r = cls_cxx_map_get_vals(hctx, "", "K:", 1, &vals, &more);
    if (r < 0 && r != -ENOENT && r != -ENODATA) return r;
    if (r >= 0 && !vals.empty()) {
      const bufferlist& bl = vals.begin()->second;
      // Directory entries hold a DirMarker or, written before it existed, "1".
      if (decode_dir_marker(bl).known || (bl.length() == 1 && bl[0] == '1')) {
        out = true;
        return 0;
      }
    }
  }
  {
    std::map<std::string, bufferlist> vals;
    bool more = false;
    r = cls_cxx_map_get_vals(hctx, "", "L:", 1, &vals, &more);
    if (r < 0 && r != -ENOENT && r != -ENODATA) return r;
    if (r >= 0 && !vals.empty()) {
      LockRecord lk;
      if (wire::decode_full(vals.begin()->second, lk)) {
        out = true;
      }
    }
  }
  return 0;
}

// Records that GC removed records of this object at `safe_point`
// (`collected`): raises its GC safe point. A call that
// removed nothing writes nothing: every record a later read, prewrite or lock
// resolution below the safe point could need is then still in the object,
// and an idle object costs a GC run no write. Called once per class call,
// after the removals (the call's own reads would not see a record staged
// earlier). Tells whether the safe point was raised.
int stamp_gc_safe_point(cls_method_context_t hctx, uint64_t safe_point, bool collected,
                        bool& out_stamped) {
  out_stamped = false;
  if (!collected) return 0;
  uint64_t prev = 0;
  int r = read_gc_safe_point(hctx, prev);
  if (r < 0) return r;
  if (safe_point > prev) {
    r = write_gc_safe_point(hctx, safe_point);
    if (r < 0) return r;
    out_stamped = true;
  }
  return 0;
}

// The removal horizon and clock allowance in force on this OSD (see
// kRemovalHorizonMs).
void removal_horizon(cls_method_context_t hctx, uint64_t& horizon_ms, uint64_t& allowance_ms) {
  const uint64_t debug_s =
      cls_get_config(hctx).get_val<uint64_t>("osd_percolator_debug_removal_horizon");
  if (debug_s > 0) {
    horizon_ms = allowance_ms = debug_s * 1000ULL;
  } else {
    horizon_ms = kRemovalHorizonMs;
    allowance_ms = kRemovalClockAllowanceMs;
  }
}

bool lock_blocks_read(const LockRecord& lk, uint64_t read_ts) {
  if (lk.lock_type == LOCK_NONE || lk.lock_type == LOCK_ONLY) return false;
  // commit / resolve_lock enforce commit_ts >= lk.min_commit_ts, so any lock
  // whose min_commit_ts > read_ts can never commit at <= read_ts.
  if (lk.min_commit_ts > 0 && read_ts < lk.min_commit_ts) {
    return false;
  }
  return lk.start_ts <= read_ts;
}

// The stored lock types this code resolves. Anything else (a type added by a
// later release) is an error wherever a lock is resolved, never a guess.
bool lock_type_known(const LockRecord& lk) {
  return lk.lock_type == LOCK_PUT || lk.lock_type == LOCK_DELETE ||
         lk.lock_type == LOCK_ONLY;
}

// Single-key rollback with unconditional Overlapped Rollback protection and rollback tombstone.
int do_rollback_key(cls_method_context_t hctx, const std::string& key,
                    uint64_t start_ts, uint8_t& out_status,
                    uint64_t& out_existing_commit_ts,
                    bool skip_txn_lookup = false) {
  out_status = STATUS_OK;
  out_existing_commit_ts = 0;

  int r = 0;
  if (!skip_txn_lookup) {
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t existing_cts = 0;
    r = find_txn_write_record(hctx, key, start_ts, kind, existing_cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::COMMITTED) {
      out_status = STATUS_ALREADY_COMMITTED;
      out_existing_commit_ts = existing_cts;
      return 0;
    }
  }

  LockRecord lk;
  bool has_lock = false;
  r = read_lock(hctx, key, lk, has_lock);
  if (r < 0) return r;
  if (has_lock && lk.start_ts == start_ts) {
    if (!lock_type_known(lk)) return -EIO; // not ours to interpret
    r = cls_cxx_map_remove_key(hctx, lock_omap_key(key));
    if (r < 0 && r != -ENOENT) return r;
    int dr = cls_cxx_map_remove_key(hctx, data_omap_key(key, start_ts));
    if (dr < 0 && dr != -ENOENT) return dr;
  }

  // Overlapped Rollback protection: preserve any committed WriteRecord sitting at start_ts.
  WriteRecord at_ts;
  bool has_at_ts = false;
  r = read_write_at(hctx, key, start_ts, at_ts, has_at_ts);
  if (r < 0) return r;
  if (has_at_ts) {
    if (at_ts.write_type == WRITE_ROLLBACK && at_ts.start_ts == start_ts) {
      return 0; // already rolled back; avoid redundant OMAP write
    }
    if (at_ts.write_type != WRITE_ROLLBACK) {
      if (!at_ts.overlapped_rollback) {
        at_ts.overlapped_rollback = true;
        return put_write_at(hctx, key, start_ts, at_ts, /*in_place=*/true);
      }
      return 0;
    }
  }

  WriteRecord rb;
  rb.write_type = WRITE_ROLLBACK;
  rb.start_ts = start_ts;
  return put_write_at(hctx, key, start_ts, rb);
}

// Single-key commit applying an already-validated LockRecord.
int apply_commit_locked_key(cls_method_context_t hctx, const std::string& key,
                            const LockRecord& lk, uint64_t start_ts, uint64_t commit_ts) {
  if (!lock_type_known(lk)) return -EIO;
  bool overlap = false;
  WriteRecord existing;
  bool has_existing = false;
  int r = read_write_at(hctx, key, commit_ts, existing, has_existing);
  if (r < 0) return r;
  if (has_existing && existing.write_type == WRITE_ROLLBACK) {
    overlap = true;
  }

  r = cls_cxx_map_remove_key(hctx, lock_omap_key(key));
  if (r < 0 && r != -ENOENT) return r;

  WriteRecord w;
  if (lk.lock_type == LOCK_ONLY) {
    w.write_type = WRITE_LOCK;
  } else if (lk.lock_type == LOCK_DELETE) {
    w.write_type = WRITE_DELETE;
  } else {
    w.write_type = WRITE_PUT;
    w.has_short_value = lk.has_short_value;
    w.short_value = lk.short_value;
  }
  w.start_ts = start_ts;
  w.overlapped_rollback = overlap;
  return put_write_at(hctx, key, commit_ts, w);
}

int do_commit_key(cls_method_context_t hctx, const std::string& key,
                  uint64_t start_ts, uint64_t commit_ts,
                  uint8_t& out_status, uint64_t& out_commit_ts) {
  out_status = STATUS_OK;
  out_commit_ts = commit_ts;

  LockRecord lk;
  bool has_lock = false;
  int r = read_lock(hctx, key, lk, has_lock);
  if (r < 0) return r;

  if (!has_lock || lk.start_ts != start_ts) {
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t existing_cts = 0;
    r = find_txn_write_record(hctx, key, start_ts, kind, existing_cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::ROLLED_BACK) {
      out_status = STATUS_ROLLED_BACK;
      return 0;
    }
    if (kind == TxnRecordKind::COMMITTED) {
      out_status = STATUS_ALREADY_COMMITTED;
      out_commit_ts = existing_cts;
      return 0;
    }
    out_status = STATUS_LOCK_NOT_FOUND;
    return 0;
  }

  if (lk.min_commit_ts > 0 && commit_ts < lk.min_commit_ts) {
    out_status = STATUS_COMMIT_TS_EXPIRED;
    out_commit_ts = lk.min_commit_ts;
    return 0;
  }

  r = apply_commit_locked_key(hctx, key, lk, start_ts, commit_ts);
  if (r < 0) return r;
  cm_update_max_ts(hctx, commit_ts);
  return 0;
}

// ---- Sequence-log groups (see SeqRole) ----

std::string registry_omap_key(const std::string& seq_key) {
  return "R:" + seq_key;
}

// The keys of one log on an object: sequence key, entry prefix, trim key
// (empty: none).
struct SeqLayout {
  const std::string& seq;
  const std::string& prefix;
  const std::string& trim;
};

// Whether two distinct logs on one object would share keys: their prefixes
// are equal or nest; one log's sequence key or trim key falls under the
// other's prefix; or one of {seq, trim} of one log equals one of {seq, trim}
// of the other (empty trim keys ignored). Used for the appends of one op and
// for a new log against the object's registry records, so both agree.
bool seq_layouts_conflict(const SeqLayout& x, const SeqLayout& y) {
  auto under = [](const std::string& k, const std::string& p) {
    return !k.empty() && k.rfind(p, 0) == 0;
  };
  if (under(x.prefix, y.prefix) || under(y.prefix, x.prefix)) return true;
  if (under(x.seq, y.prefix) || under(x.trim, y.prefix) ||
      under(y.seq, x.prefix) || under(y.trim, x.prefix)) {
    return true;
  }
  auto same = [](const std::string& a, const std::string& b) {
    return !a.empty() && a == b;
  };
  return same(x.seq, y.seq) || same(x.seq, y.trim) || same(x.trim, y.seq) ||
         same(x.trim, y.trim);
}

int read_registry(cls_method_context_t hctx, const std::string& seq_key,
                  SeqRegistry& out, bool& exists) {
  bufferlist bl;
  int r = cls_cxx_map_get_val(hctx, registry_omap_key(seq_key), &bl);
  if (r == -ENOENT || r == -ENODATA) {
    exists = false;
    return 0;
  }
  if (r < 0) return r;
  if (!wire::decode_full(bl, out)) return -EIO;
  exists = true;
  return 0;
}

// An 8-byte counter value visible at read_ts (0 if none); -EIO if the key
// holds something else.
int read_counter_at(cls_method_context_t hctx, const std::string& key, uint64_t read_ts,
                    uint64_t& out) {
  out = 0;
  bool found = false;
  uint64_t cts = 0;
  bufferlist v;
  int r = resolve_visible_value(hctx, key, read_ts, found, cts, v);
  if (r < 0) return r;
  if (!found) return 0;
  if (v.length() != kAddValueLen || decode_add_value(v) < 0) return -EIO;
  out = static_cast<uint64_t>(decode_add_value(v));
  return 0;
}

// Appends to `out` (once each) `key` and, when `key` holds a group lock of
// transaction start_ts, every other key of that group: an entry lock leads to
// its sequence key, the sequence key's lock to all of its entries. Commit,
// rollback and lock resolution use it so that a group is always resolved in
// one class call, whichever of its keys the caller names.
int add_seq_group(cls_method_context_t hctx, const std::string& key, uint64_t start_ts,
                  std::vector<std::string>& out, std::unordered_set<std::string>& seen) {
  if (seen.insert(key).second) out.push_back(key);
  LockRecord lk;
  bool has = false;
  int r = read_lock(hctx, key, lk, has);
  if (r < 0) return r;
  if (!has || lk.start_ts != start_ts || lk.seq_role == SEQ_NONE) return 0;
  std::string head = key;
  if (lk.seq_role == SEQ_ENTRY) {
    head = lk.seq_ref;
    if (head.empty() || head.size() > kMaxKeyLen) return -EIO;
    if (seen.insert(head).second) out.push_back(head);
    has = false;
    r = read_lock(hctx, head, lk, has);
    if (r < 0) return r;
    // The sequence key's lock goes with its entries' locks; an entry lock
    // without it is not something this code wrote.
    if (!has || lk.start_ts != start_ts || lk.seq_role != SEQ_HEAD) return -EIO;
  }
  for (uint32_t i = 0; i < lk.seq_count; ++i) {
    std::string ek = seq_entry_key(lk.seq_prefix, lk.seq_first + i);
    if (seen.insert(ek).second) out.push_back(std::move(ek));
  }
  return 0;
}

int expand_seq_groups(cls_method_context_t hctx, const std::vector<std::string>& keys,
                      uint64_t start_ts, std::vector<std::string>& out) {
  out.clear();
  std::unordered_set<std::string> seen;
  for (const auto& k : keys) {
    int r = add_seq_group(hctx, k, start_ts, out, seen);
    if (r < 0) return r;
  }
  return 0;
}

// do_rollback_key() on `key` and the rest of its group, if it has one. The
// status and commit_ts are those of `key`.
int rollback_group(cls_method_context_t hctx, const std::string& key, uint64_t start_ts,
                   uint8_t& out_status, uint64_t& out_existing_commit_ts) {
  std::vector<std::string> keys;
  int r = expand_seq_groups(hctx, {key}, start_ts, keys);
  if (r < 0) return r;
  // All or nothing: no key of the group may have committed.
  for (const auto& k : keys) {
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t cts = 0;
    r = find_txn_write_record(hctx, k, start_ts, kind, cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::COMMITTED) {
      out_status = STATUS_ALREADY_COMMITTED;
      out_existing_commit_ts = cts;
      return 0;
    }
  }
  out_status = STATUS_OK;
  out_existing_commit_ts = 0;
  for (const auto& k : keys) {
    uint8_t st = STATUS_OK;
    uint64_t cts = 0;
    r = do_rollback_key(hctx, k, start_ts, st, cts, /*skip_txn_lookup=*/true);
    if (r < 0) return r;
  }
  return 0;
}

// do_commit_key() on `key` and the rest of its group: every lock's
// min_commit_ts is checked before anything is written.
int commit_group(cls_method_context_t hctx, const std::string& key, uint64_t start_ts,
                 uint64_t commit_ts, uint8_t& out_status, uint64_t& out_commit_ts) {
  std::vector<std::string> keys;
  int r = expand_seq_groups(hctx, {key}, start_ts, keys);
  if (r < 0) return r;
  if (keys.size() > 1) {
    for (const auto& k : keys) {
      LockRecord lk;
      bool has = false;
      r = read_lock(hctx, k, lk, has);
      if (r < 0) return r;
      if (has && lk.start_ts == start_ts && lk.min_commit_ts > 0 &&
          commit_ts < lk.min_commit_ts) {
        out_status = STATUS_COMMIT_TS_EXPIRED;
        out_commit_ts = lk.min_commit_ts;
        return 0;
      }
    }
  }
  r = do_commit_key(hctx, key, start_ts, commit_ts, out_status, out_commit_ts);
  if (r < 0) return r;
  if (out_status != STATUS_OK) return 0;
  for (size_t i = 1; i < keys.size(); ++i) {
    uint8_t st = STATUS_OK;
    uint64_t cts = commit_ts;
    r = do_commit_key(hctx, keys[i], start_ts, commit_ts, st, cts);
    if (r < 0) return r;
  }
  return 0;
}

// ---- Class Method Implementations ----

int cls_percolator_sync_max_ts(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  SyncMaxTsOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_opt_ts(op.new_max_ts)) {
    return -EINVAL;
  }

  uint32_t cur_seed = 0, cur_interval = 0;
  current_pg_interval(hctx, cur_seed, cur_interval);

  SyncMaxTsReply reply;
  reply.pg_seed = cur_seed;
  reply.interval = cur_interval;
  reply.status = STATUS_OK;

  if (op.expected_interval > 0 &&
      (op.expected_pg_seed != cur_seed || op.expected_interval != cur_interval)) {
    reply.status = STATUS_EPOCH_MISMATCH;
    uint32_t tmp_s = 0, tmp_i = 0;
    reply.synced = cm_check_synced(hctx, tmp_s, tmp_i, reply.current_max_ts);
    reply.encode(*out);
    return 0;
  }

  if (op.new_max_ts > 0) {
    if (cur_interval == 0) {
      return -EIO;
    }
    const std::string key = obj_cm_key(hctx);
    CmStripe& st = stripe_for(key);
    std::lock_guard<std::mutex> lk(st.mu);
    CmEntry& e = st.get_or_insert(key);
    if (e.synced_interval != 0 &&
        (e.pg_seed != cur_seed || e.synced_interval != cur_interval)) {
      e.max_ts = st.evicted_max_ts;
    }
    e.pg_seed = cur_seed;
    e.synced_interval = cur_interval;
    if (op.new_max_ts > e.max_ts) {
      e.max_ts = op.new_max_ts;
    }
    reply.current_max_ts = e.max_ts;
    reply.synced = true;
  } else {
    uint32_t tmp_s = 0, tmp_i = 0;
    reply.synced = cm_check_synced(hctx, tmp_s, tmp_i, reply.current_max_ts);
  }

  reply.encode(*out);
  return 0;
}

// What transaction op.start_ts left of its own on the keys of the op: its
// locks, and its commit or rollback records. Every key is looked at: below a
// GC safe point some keys' records may be collected and others kept, so the
// first key proves nothing. walk_failed: the walk of some key's write
// records gave up (-E2BIG) before it could tell.
// The values an idempotent prewrite answer reports for the op's ADD keys: from
// the transaction's own lock, else its own commit record, never recomputed.
// Left empty when there are more than kMaxInlineAddResults of them or one of
// them is not found.
int own_add_results(cls_method_context_t hctx, const PrewriteOp& op, std::vector<int64_t>& out) {
  out.clear();
  for (const auto& mut : op.mutations) {
    if (mut.lock_type != LOCK_ADD && mut.lock_type != LOCK_SEQ_APPEND) continue;
    const bool seq = (mut.lock_type == LOCK_SEQ_APPEND);
    const size_t nvals = seq ? 1 : mut.value.length() / kAddValueLen;
    if (out.size() + nvals > kMaxInlineAddResults) {
      out.clear();
      return 0;
    }
    LockRecord lk;
    bool has_lk = false;
    int r = read_lock(hctx, mut.key, lk, has_lk);
    if (r < 0) return r;
    bufferlist val;
    if (seq && has_lk && lk.start_ts == op.start_ts) {
      if (lk.seq_role != SEQ_HEAD) return -EIO;
      out.push_back(static_cast<int64_t>(lk.seq_first));
      continue;
    }
    if (has_lk && lk.start_ts == op.start_ts && lk.has_short_value) {
      val = lk.short_value;
    } else {
      TxnRecordKind kind = TxnRecordKind::NONE;
      uint64_t cts = 0;
      r = find_txn_write_record(hctx, mut.key, op.start_ts, kind, cts);
      if (r == -E2BIG) {
        out.clear(); // the result stays readable with txn_values only if found
        return 0;
      }
      if (r < 0) return r;
      WriteRecord w;
      bool has_w = false;
      if (kind == TxnRecordKind::COMMITTED) {
        r = read_write_at(hctx, mut.key, cts, w, has_w);
        if (r < 0) return r;
      }
      if (!has_w || !w.has_short_value) {
        out.clear();
        return 0;
      }
      val = w.short_value;
    }
    if (seq) {
      // The sequence key's committed value is the group's last number.
      if (val.length() != kAddValueLen) {
        out.clear();
        return 0;
      }
      out.push_back(decode_add_value(val) - static_cast<int64_t>(mut.seq_entries.size()) + 1);
      continue;
    }
    if (val.length() != mut.value.length()) {
      out.clear();
      return 0;
    }
    for (int64_t v : decode_add_vec(val)) out.push_back(v);
  }
  return 0;
}

struct OwnTrace {
  size_t locked = 0;           // keys holding the transaction's own lock
  uint64_t commit_ts = 0;      // of its commit record(s), 0: none
  bool commit_ts_differs = false;
  bool rolled_back = false;
  std::string rollback_key;
  bool walk_failed = false;
  bool any() const { return locked > 0 || commit_ts != 0 || rolled_back; }
};

int prewrite_own_trace(cls_method_context_t hctx, const PrewriteOp& op, OwnTrace& out) {
  out = OwnTrace{};
  for (const auto& mut : op.mutations) {
    LockRecord lk;
    bool has_lk = false;
    int r = read_lock(hctx, mut.key, lk, has_lk);
    if (r < 0) return r;
    if (has_lk && lk.start_ts == op.start_ts) {
      out.locked++;
      continue;
    }
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t cts = 0;
    r = find_txn_write_record(hctx, mut.key, op.start_ts, kind, cts);
    if (r == -E2BIG) {
      out.walk_failed = true;
      continue;
    }
    if (r < 0) return r;
    if (kind == TxnRecordKind::COMMITTED) {
      if (out.commit_ts != 0 && out.commit_ts != cts) out.commit_ts_differs = true;
      out.commit_ts = std::max(out.commit_ts, cts);
    } else if (kind == TxnRecordKind::ROLLED_BACK && !out.rolled_back) {
      out.rolled_back = true;
      out.rollback_key = mut.key;
    }
  }
  return 0;
}

int cls_percolator_prewrite(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  PrewriteOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_start_ts(op.start_ts) ||
      !is_valid_opt_ts(op.prewrite_ts) ||
      !is_valid_opt_ts(op.min_commit_ts) ||
      !is_valid_opt_ts(op.max_commit_ts) ||
      op.mutations.empty() ||
      op.mutations.size() > kMaxMutationsPerOp ||
      op.secondaries.size() > kMaxSecondariesPerTxn ||
      !is_valid_keyref(op.primary)) {
    return -EINVAL;
  }
  for (const auto& sec : op.secondaries) {
    if (!is_valid_keyref(sec)) {
      return -EINVAL;
    }
  }

  // Reject duplicate keys or invalid enum values before touching any state.
  {
    std::unordered_set<std::string> seen;
    seen.reserve(op.mutations.size());
    for (const auto& mut : op.mutations) {
      if (mut.key.empty() || mut.key.size() > kMaxKeyLen) {
        return -EINVAL;
      }
      if (mut.lock_type != LOCK_PUT && mut.lock_type != LOCK_DELETE &&
          mut.lock_type != LOCK_ONLY && mut.lock_type != LOCK_ADD &&
          mut.lock_type != LOCK_SEQ_APPEND) {
        return -EINVAL;
      }
      // SEQ_APPEND: 1 .. kMaxSeqAppend entries under a non-empty prefix that
      // neither the sequence key nor the trim key falls under; no value of its
      // own, no assertion.
      if (mut.lock_type == LOCK_SEQ_APPEND) {
        if (mut.seq_prefix.empty() ||
            mut.seq_prefix.size() + 16 > kMaxKeyLen ||
            mut.seq_entries.empty() || mut.seq_entries.size() > kMaxSeqAppend ||
            mut.value.length() != 0 || mut.assert_mode != ASSERT_NONE ||
            mut.key.rfind(mut.seq_prefix, 0) == 0 ||
            mut.seq_trim_key.size() > kMaxKeyLen || mut.seq_trim_key == mut.key ||
            (!mut.seq_trim_key.empty() && mut.seq_trim_key.rfind(mut.seq_prefix, 0) == 0)) {
          return -EINVAL;
        }
        for (const auto& e : mut.seq_entries) {
          if (e.length() > kMaxValueLen) return -EINVAL;
        }
      } else if (!mut.seq_prefix.empty() || !mut.seq_trim_key.empty() ||
                 !mut.seq_entries.empty()) {
        return -EINVAL;
      }
      // ADD: an n x 8-byte delta (1 <= n <= kMaxAddElems), and no existence
      // assertion. An assertion is
      // decided by the newest version below start_ts, while an ADD's base is
      // the newest version whatever its commit_ts; the two would disagree, so
      // the combination is refused rather than given a meaning.
      if (mut.lock_type == LOCK_ADD &&
          (!add_value_len_ok(mut.value.length()) || mut.assert_mode != ASSERT_NONE)) {
        return -EINVAL;
      }
      if (mut.assert_mode != ASSERT_NONE && mut.assert_mode != ASSERT_NOT_EXISTS &&
          mut.assert_mode != ASSERT_EXISTS) {
        return -EINVAL;
      }
      if (!seen.insert(mut.key).second) {
        return -EINVAL;
      }
    }
    // No other key of the op may fall under an appended log's prefix (its
    // entry keys belong to the log), and two logs appended to in one op must
    // not share keys (seq_layouts_conflict). A PUT of a log's own trim key
    // next to an append to it is allowed (a trim in the same transaction).
    for (const auto& sm : op.mutations) {
      if (sm.lock_type != LOCK_SEQ_APPEND) continue;
      for (const auto& mut : op.mutations) {
        if (&mut == &sm) continue;
        if (mut.lock_type == LOCK_SEQ_APPEND) {
          if (seq_layouts_conflict({sm.key, sm.seq_prefix, sm.seq_trim_key},
                                   {mut.key, mut.seq_prefix, mut.seq_trim_key})) {
            return -EINVAL;
          }
        } else if (mut.key.rfind(sm.seq_prefix, 0) == 0) {
          return -EINVAL;
        }
      }
    }
  }

  // A sequence key's layout is fixed by its registry record (see
  // SeqRegistry): an append naming another prefix or trim key is refused.
  std::set<std::string> new_registries;
  for (const auto& mut : op.mutations) {
    if (mut.lock_type != LOCK_SEQ_APPEND) continue;
    SeqRegistry reg;
    bool has_reg = false;
    int r = read_registry(hctx, mut.key, reg, has_reg);
    if (r < 0) return r;
    if (!has_reg) {
      new_registries.insert(mut.key);
    } else if (reg.prefix != mut.seq_prefix || reg.trim_key != mut.seq_trim_key) {
      return -EINVAL;
    }
  }
  // A new log may not share keys with a log the object already has
  // (seq_layouts_conflict against every registry record). Otherwise the new
  // log would number from 1 and write over the other log's committed
  // entries, or one log's counter or trim point would move the other's,
  // which no lock check notices. A retry of the prewrite that
  // created the record finds it and never gets here; one that does (the
  // record collected since) and left a trace of its own is answered from
  // that trace below, never written.
  bool layout_overlap = false;
  if (!new_registries.empty()) {
    std::string start_after;
    bool more = true;
    while (more && !layout_overlap) {
      std::map<std::string, bufferlist> vals;
      int r = cls_cxx_map_get_vals(hctx, start_after, "R:", 256, &vals, &more);
      if (r == -ENOENT || r == -ENODATA) break;
      if (r < 0) return r;
      if (vals.empty()) break;
      for (const auto& [rk, bl] : vals) {
        start_after = rk;
        const std::string other_key = rk.substr(2);
        SeqRegistry other;
        if (!wire::decode_full(bl, other)) return -EIO;
        for (const auto& mut : op.mutations) {
          if (mut.lock_type != LOCK_SEQ_APPEND || !new_registries.count(mut.key)) continue;
          if (seq_layouts_conflict({mut.key, mut.seq_prefix, mut.seq_trim_key},
                                   {other_key, other.prefix, other.trim_key})) {
            layout_overlap = true;
            break;
          }
        }
        if (layout_overlap) break;
      }
    }
  }
  if (layout_overlap) {
    OwnTrace trace;
    int r = prewrite_own_trace(hctx, op, trace);
    if (r < 0) return r;
    if (!trace.any()) return -EINVAL;
    // A trace: the idempotent handling below answers without writing.
    new_registries.clear();
  }

  // A transaction older than the age limit, or at or below this object's GC
  // safe point, may not write any more (see AgeLimits and prewrite_refusal).
  // A retry of a prewrite that already took effect is not a write: if the
  // transaction left a trace of its own on any key of the op it continues
  // below to its idempotent answer, and never reaches the write phase (see
  // the fence before Phase B).
  uint8_t age_refusal = 0;
  {
    int r = prewrite_refusal(hctx, op.start_ts, age_refusal);
    if (r < 0) return r;
    if (age_refusal != 0) {
      OwnTrace trace;
      r = prewrite_own_trace(hctx, op, trace);
      if (r < 0) return r;
      PrewriteReply refused;
      if (!trace.any()) {
        // A walk that gave up proves nothing: the outcome stays unknown.
        refused.status = trace.walk_failed ? STATUS_BELOW_GC_SAFE_POINT : age_refusal;
        refused.encode(*out);
        return 0;
      }
      // The answer comes from the trace over all keys, not from Phase A,
      // which stops at the first key that shows a newer version or lock: with
      // the records of some keys collected that would turn a committed
      // transaction into a conflict. All keys of an object are prewritten and
      // committed by one op each, and a transaction either commits or rolls
      // back, so a commit and a rollback record of it on one object, or two
      // commit timestamps, cannot both be real.
      if (trace.commit_ts != 0) {
        if (trace.rolled_back || trace.commit_ts_differs) return -EIO;
        refused.status = op.try_one_pc ? STATUS_ONE_PC_COMMITTED : STATUS_ALREADY_COMMITTED;
        refused.one_pc_commit_ts = trace.commit_ts;
        refused.min_commit_ts = trace.commit_ts;
        r = own_add_results(hctx, op, refused.add_results);
        if (r < 0) return r;
        refused.encode(*out);
        return 0;
      }
      if (trace.rolled_back) {
        refused.status = STATUS_ROLLBACK_EXISTS;
        refused.conflict_key = trace.rollback_key;
        refused.encode(*out);
        return 0;
      }
      // Only own locks. On some keys only: a different mutation set.
      if (trace.locked != op.mutations.size()) return -EINVAL;
      // On every key: Phase A takes each key's own lock before looking at
      // anything else on it, so it answers STATUS_OK from the locks.
    }
  }

  const uint64_t clamped_ttl_ms = std::min<uint64_t>(op.ttl_ms, kMaxLockTtlMs);
  const std::string local_oid = cls_get_object_info(hctx).soid.oid.name;

  uint32_t cur_seed = 0, cur_interval = 0;
  uint64_t cur_max = 0;
  bool cm_synced = cm_check_synced(hctx, cur_seed, cur_interval, cur_max);

  // M4 fresh-object guard: if the object does not yet exist on disk, prior
  // -ENOENT reads bypassed cls_percolator_get, so force 2PC fallback and
  // invalidate any stale CM entry.
  {
    uint64_t sz = 0;
    if (cls_cxx_stat(hctx, &sz, nullptr) == -ENOENT) {
      if (cm_synced) {
        cm_invalidate(hctx);
      }
      cm_synced = false;
      cur_max = 0;
    }
  }

  PrewriteReply reply;
  reply.status = STATUS_OK;
  // Report the live PG interval whenever this object's Concurrency Manager is
  // unsynced (even on 2PC secondary prewrites) so the client can auto-sync all
  // cold/peered participants in one pass, and report 0 when already synced to
  // avoid unnecessary sync_max_ts RPCs on max_commit_ts contention fallbacks.
  if (!cm_synced) {
    reply.cur_pg_seed = cur_seed;
    reply.cur_interval = cur_interval;
  }

  // Phase A: Validate ALL mutations atomically before writing anything.
  size_t own_locked_count = 0;
  size_t own_committed_count = 0;
  uint64_t own_commit_ts = 0;
  uint64_t own_lock_max_min_ts = 0;
  bool own_lock_any_non_async = false;

  for (const auto& mut : op.mutations) {
    LockRecord cur_lk;
    bool has_lk = false;
    int r = read_lock(hctx, mut.key, cur_lk, has_lk);
    if (r < 0) return r;
    if (has_lk) {
      if (cur_lk.start_ts == op.start_ts) {
        own_locked_count++;
        own_lock_max_min_ts = std::max(own_lock_max_min_ts, cur_lk.min_commit_ts);
        if ((op.use_async_commit && !cur_lk.use_async_commit) || op.try_one_pc) {
          own_lock_any_non_async = true;
        }
        continue; // idempotent retry of our own prewrite
      }
      // Check whether our own start_ts already committed or rolled back in W:
      // before reporting STATUS_LOCKED on an unrelated newer lock (P1-9).
      TxnRecordKind own_kind = TxnRecordKind::NONE;
      uint64_t own_ex_cts = 0;
      r = find_txn_write_record(hctx, mut.key, op.start_ts, own_kind, own_ex_cts);
      if (r < 0) return r;
      if (own_kind == TxnRecordKind::ROLLED_BACK) {
        reply.status = STATUS_ROLLBACK_EXISTS;
        reply.conflict_key = mut.key;
        reply.encode(*out);
        return 0;
      }
      if (own_kind == TxnRecordKind::COMMITTED) {
        own_committed_count++;
        own_commit_ts = own_ex_cts;
        continue;
      }
      reply.status = STATUS_LOCKED;
      reply.conflict_key = mut.key;
      reply.has_blocking_lock = true;
      reply.blocking_lock = cur_lk.for_conflict_reply();
      reply.encode(*out);
      return 0;
    }

    bool found_rollback = false;
    bool found_own_commit = false;
    uint64_t own_cts = 0;
    bool found_ww_conflict = false;
    bool latest_exists = false;
    bool latest_resolved = false;

    // An existence assertion is decided by the newest data version below
    // start_ts. The key's directory entry names it, which avoids walking down
    // through whatever ROLLBACK / LOCK records lie above it.
    DirMarker dm;
    bool listed = false;
    if (mut.assert_mode != ASSERT_NONE) {
      r = read_dir_marker(hctx, mut.key, dm, listed);
      if (r < 0) return r;
    }
    const bool assert_by_marker =
        (mut.assert_mode != ASSERT_NONE) && (!listed || dm.known);

    r = visit_writes_desc(
        hctx, mut.key, "",
        [&](uint64_t cts, const WriteRecord& w) -> bool {
          if (cts >= op.start_ts) {
            if (w.write_type == WRITE_ROLLBACK && w.start_ts == op.start_ts) {
              found_rollback = true;
              return false;
            }
            if (cts == op.start_ts && w.overlapped_rollback) {
              found_rollback = true;
              return false;
            }
            if (w.write_type != WRITE_ROLLBACK) {
              if (w.start_ts == op.start_ts) {
                found_own_commit = true;
                own_cts = cts;
                return false;
              }
              // Record WW conflict but keep scanning down to op.start_ts so
              // an earlier idempotent own commit or rollback is still found.
              // An ADD does not conflict with versions committed after its
              // start_ts (its base is the newest one), but the walk still goes
              // down to start_ts for its own commit / rollback record.
              if (mut.lock_type != LOCK_ADD && mut.lock_type != LOCK_SEQ_APPEND) {
                found_ww_conflict = true;
              }
            }
            return true;
          }
          if (found_ww_conflict || mut.assert_mode == ASSERT_NONE || assert_by_marker) {
            return false;
          }
          if (w.write_type != WRITE_ROLLBACK && w.write_type != WRITE_LOCK) {
            latest_exists = (w.write_type == WRITE_PUT);
            latest_resolved = true;
            return false;
          }
          return true;
        },
        32);
    if (r < 0) return r;

    if (assert_by_marker && listed && dm.latest_data_cts != 0 &&
        !found_rollback && !found_own_commit && !found_ww_conflict) {
      // No conflict was found, so every data version is below start_ts and the
      // newest of them decides.
      WriteRecord latest;
      bool has_latest = false;
      r = read_write_at(hctx, mut.key, dm.latest_data_cts, latest, has_latest);
      if (r < 0) return r;
      if (has_latest && is_data_write(latest.write_type)) {
        latest_exists = (latest.write_type == WRITE_PUT);
        latest_resolved = true;
      } else {
        // The directory entry and the write records disagree; the records are
        // authoritative.
        r = visit_writes_desc(
            hctx, mut.key, write_omap_key(mut.key, op.start_ts),
            [&](uint64_t, const WriteRecord& w) -> bool {
              if (!is_data_write(w.write_type)) return true;
              latest_exists = (w.write_type == WRITE_PUT);
              latest_resolved = true;
              return false;
            },
            32);
        if (r < 0) return r;
      }
    }

    if (found_rollback) {
      reply.status = STATUS_ROLLBACK_EXISTS;
      reply.conflict_key = mut.key;
      reply.encode(*out);
      return 0;
    }
    if (found_own_commit) {
      own_committed_count++;
      own_commit_ts = own_cts;
      continue;
    }
    if (found_ww_conflict) {
      reply.status = STATUS_WRITE_CONFLICT;
      reply.conflict_key = mut.key;
      reply.encode(*out);
      return 0;
    }

    if (mut.assert_mode == ASSERT_NOT_EXISTS && latest_exists) {
      reply.status = STATUS_ALREADY_EXISTS;
      reply.conflict_key = mut.key;
      reply.encode(*out);
      return 0;
    }
    if (mut.assert_mode == ASSERT_EXISTS && (!latest_resolved || !latest_exists)) {
      reply.status = STATUS_NOT_EXISTS;
      reply.conflict_key = mut.key;
      reply.encode(*out);
      return 0;
    }
  }

  // Idempotent retry handling (NEVER overwrites live locks or re-locks committed keys).
  // An ADD's result is never recomputed here: the answer carries what the
  // transaction's own lock or commit record holds.
  if (own_committed_count == op.mutations.size() && own_commit_ts > 0) {
    reply.status = op.try_one_pc ? STATUS_ONE_PC_COMMITTED : STATUS_ALREADY_COMMITTED;
    reply.one_pc_commit_ts = own_commit_ts;
    reply.min_commit_ts = own_commit_ts;
    int ar = own_add_results(hctx, op, reply.add_results);
    if (ar < 0) return ar;
    reply.encode(*out);
    return 0;
  }
  if (own_committed_count > 0) {
    // Partial committed state (e.g., resolve_lock committed one key on this object):
    // refuse to write new locks or a second 1PC commit.
    reply.status = STATUS_ALREADY_COMMITTED;
    reply.one_pc_commit_ts = own_commit_ts;
    reply.min_commit_ts = own_commit_ts;
    int ar = own_add_results(hctx, op, reply.add_results);
    if (ar < 0) return ar;
    reply.encode(*out);
    return 0;
  }
  if (own_locked_count == op.mutations.size()) {
    // All keys already hold our own lock: return existing lock metadata without
    // mutating OMAP (preserves fallback_2pc, min_commit_ts, created_ms, and
    // prevents 1PC orphan locks).
    reply.status = STATUS_OK;
    reply.min_commit_ts = own_lock_max_min_ts;
    reply.fell_back_2pc = own_lock_any_non_async;
    int ar = own_add_results(hctx, op, reply.add_results);
    if (ar < 0) return ar;
    reply.encode(*out);
    return 0;
  }
  if (own_locked_count > 0) {
    // Caller retried with a different mutation set on an already-locked txn.
    return -EINVAL;
  }

  // Fence: a refused transaction with a trace has been answered above (own
  // commit, own rollback, own locks on some keys) or by Phase A (own locks on
  // every key). Should anything else get here, it must still not write; its
  // outcome is not known here.
  if (age_refusal != 0) {
    PrewriteReply refused;
    refused.status = STATUS_BELOW_GC_SAFE_POINT;
    refused.encode(*out);
    return 0;
  }
  // A log layout that overlaps another log was let through only for its
  // idempotent answer; it is never written.
  if (layout_overlap) return -EINVAL;

  // ADD: base = the key's newest data version, whatever its commit_ts (none or
  // a DELETE: 0); the key is written as an ordinary PUT of base + delta. Only
  // computed here, after every idempotent return, so a retry never recomputes.
  // The transaction's commit_ts is raised above the base version's (with a
  // synced Concurrency Manager max_ts already covers it; this also holds
  // without one).
  //
  // SEQ_APPEND the same way on the sequence key: n0 = its newest value (an
  // 8-byte counter, 0 if missing or deleted), the entries take n0+1 .. n0+k,
  // the key is written as n0+k. Then every entry key must be free of other
  // transactions' locks (STATUS_LOCKED names it; nothing written).
  std::map<std::string, bufferlist> add_values;
  std::map<std::string, uint64_t> seq_first;
  uint64_t add_raise = 0;
  std::vector<int64_t> add_results;
  for (const auto& mut : op.mutations) {
    if (mut.lock_type != LOCK_ADD && mut.lock_type != LOCK_SEQ_APPEND) continue;
    bool found = false;
    uint64_t base_cts = 0;
    bufferlist base_val;
    int r = resolve_visible_value(hctx, mut.key, kMaxSafeTs, found, base_cts, base_val);
    if (r < 0) return r;
    if (mut.lock_type == LOCK_SEQ_APPEND) {
      int64_t n0 = 0;
      if (found) {
        if (base_val.length() != kAddValueLen || decode_add_value(base_val) < 0) {
          reply.status = STATUS_ADD_BAD_BASE;
          reply.conflict_key = mut.key;
          reply.encode(*out);
          return 0;
        }
        n0 = decode_add_value(base_val);
      }
      int64_t last = 0;
      if (__builtin_add_overflow(n0, static_cast<int64_t>(mut.seq_entries.size()), &last)) {
        reply.status = STATUS_ADD_OVERFLOW;
        reply.conflict_key = mut.key;
        reply.encode(*out);
        return 0;
      }
      for (uint64_t n = n0 + 1; n <= static_cast<uint64_t>(last); ++n) {
        const std::string ek = seq_entry_key(mut.seq_prefix, n);
        LockRecord elk;
        bool has_elk = false;
        r = read_lock(hctx, ek, elk, has_elk);
        if (r < 0) return r;
        if (!has_elk) continue;
        // An own lock here without the sequence key's (Phase A found none)
        // is not something this code writes.
        if (elk.start_ts == op.start_ts) return -EIO;
        reply.status = STATUS_LOCKED;
        reply.conflict_key = ek;
        reply.has_blocking_lock = true;
        reply.blocking_lock = elk.for_conflict_reply();
        reply.encode(*out);
        return 0;
      }
      if (base_cts > 0) add_raise = std::max(add_raise, sat_inc(base_cts));
      add_values[mut.key] = encode_add_value(last);
      seq_first[mut.key] = static_cast<uint64_t>(n0) + 1;
      add_results.push_back(n0 + 1);
      continue;
    }
    // n elements; a missing or deleted base counts as n zeros, a base of
    // another length is refused. Overflow in any element refuses the op.
    const std::vector<int64_t> delta = decode_add_vec(mut.value);
    std::vector<int64_t> base(delta.size(), 0);
    if (found) {
      if (base_val.length() != mut.value.length()) {
        reply.status = STATUS_ADD_BAD_BASE;
        reply.conflict_key = mut.key;
        reply.encode(*out);
        return 0;
      }
      base = decode_add_vec(base_val);
    }
    std::vector<int64_t> result(delta.size(), 0);
    for (size_t e = 0; e < delta.size(); ++e) {
      if (__builtin_add_overflow(base[e], delta[e], &result[e])) {
        reply.status = STATUS_ADD_OVERFLOW;
        reply.conflict_key = mut.key;
        reply.encode(*out);
        return 0;
      }
    }
    if (base_cts > 0) add_raise = std::max(add_raise, sat_inc(base_cts));
    add_values[mut.key] = encode_add_vec(result);
    add_results.insert(add_results.end(), result.begin(), result.end());
  }
  if (add_results.size() <= kMaxInlineAddResults) {
    reply.add_results = add_results;
  }
  auto value_of = [&](const PrewriteMutation& mut) -> const bufferlist& {
    return (mut.lock_type == LOCK_ADD || mut.lock_type == LOCK_SEQ_APPEND)
               ? add_values.at(mut.key) : mut.value;
  };
  auto stored_lock_type = [](const PrewriteMutation& mut) -> uint8_t {
    return (mut.lock_type == LOCK_ADD || mut.lock_type == LOCK_SEQ_APPEND)
               ? static_cast<uint8_t>(LOCK_PUT) : mut.lock_type;
  };

  // Phase B: Compute min_commit_ts from Concurrency Manager max_ts for Async Commit / 1PC.
  const uint64_t calc_min_ts =
      std::max({op.min_commit_ts, sat_inc(op.start_ts), sat_inc(cur_max), add_raise});
  bool do_async = op.use_async_commit;
  bool do_1pc = op.try_one_pc;

  // Unconditional PG peering-interval max_ts guard: if Concurrency Manager has not been
  // explicitly synced from TSO in the current PG interval, fall back safely to 2PC.
  if ((do_async || do_1pc) && !cm_synced) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // A single-object 1PC prewrite over the bound may ask to be refused rather
  // than leave a 2PC lock behind on what is likely a hot key: nothing written,
  // no ADD results; the client retries with a fresh max_commit_ts window.
  if (do_1pc && op.refuse_one_pc_bound && op.max_commit_ts != 0 &&
      calc_min_ts > op.max_commit_ts) {
    PrewriteReply refused;
    refused.status = STATUS_ONE_PC_BOUND;
    refused.encode(*out);
    return 0;
  }

  // Enforce max_commit_ts TSO clock bound (External Consistency invariant).
  if ((do_async || do_1pc) &&
      (op.max_commit_ts == 0 || calc_min_ts >= kMaxSafeTs || calc_min_ts > op.max_commit_ts)) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // Phase C: Apply 1PC direct commit OR write locks + data.
  // A first append writes its log's registry record (in both branches).
  for (const auto& key : new_registries) {
    const auto it = std::find_if(op.mutations.begin(), op.mutations.end(),
                                 [&](const PrewriteMutation& m) { return m.key == key; });
    SeqRegistry reg;
    reg.prefix = it->seq_prefix;
    reg.trim_key = it->seq_trim_key;
    bufferlist rbl;
    reg.encode(rbl);
    int r = cls_cxx_map_set_val(hctx, registry_omap_key(key), &rbl);
    if (r < 0) return r;
  }
  if (do_1pc) {
    const uint64_t commit_ts = calc_min_ts;
    auto write_1pc = [&](const std::string& key, uint8_t lt, const bufferlist& val) -> int {
      bool overlap = false;
      WriteRecord existing;
      bool has_existing = false;
      int r = read_write_at(hctx, key, commit_ts, existing, has_existing);
      if (r < 0) return r;
      if (has_existing && existing.write_type == WRITE_ROLLBACK) {
        overlap = true;
      }

      WriteRecord w;
      if (lt == LOCK_ONLY) {
        w.write_type = WRITE_LOCK;
      } else if (lt == LOCK_DELETE) {
        w.write_type = WRITE_DELETE;
      } else {
        w.write_type = WRITE_PUT;
        if (val.length() <= kShortValueLimit) {
          w.has_short_value = true;
          w.short_value = val;
        } else {
          w.has_short_value = false;
          bufferlist vcopy = val;
          r = cls_cxx_map_set_val(hctx, data_omap_key(key, op.start_ts), &vcopy);
          if (r < 0) return r;
        }
      }
      w.start_ts = op.start_ts;
      w.overlapped_rollback = overlap;
      return put_write_at(hctx, key, commit_ts, w);
    };
    for (const auto& mut : op.mutations) {
      int r = write_1pc(mut.key, stored_lock_type(mut), value_of(mut));
      if (r < 0) return r;
      if (mut.lock_type == LOCK_SEQ_APPEND) {
        const uint64_t first = seq_first.at(mut.key);
        for (size_t i = 0; i < mut.seq_entries.size(); ++i) {
          r = write_1pc(seq_entry_key(mut.seq_prefix, first + i), LOCK_PUT, mut.seq_entries[i]);
          if (r < 0) return r;
        }
      }
    }
    cm_update_max_ts(hctx, commit_ts);
    reply.status = STATUS_ONE_PC_COMMITTED;
    reply.one_pc_commit_ts = commit_ts;
    reply.min_commit_ts = commit_ts;
    reply.encode(*out);
    return 0;
  }

  const uint64_t now_ms = now_epoch_ms();
  const uint64_t prewrite_origin_tso_ms =
      (op.prewrite_ts > 0) ? (op.prewrite_ts >> 18) : (op.start_ts >> 18);
  const uint64_t effective_min_ts =
      do_async ? calc_min_ts : std::max({op.min_commit_ts, sat_inc(op.start_ts), add_raise});
  // The locks of a SEQ_APPEND are one group (see SeqRole): the sequence
  // key's names its entries, each entry's names the sequence key. All are
  // ordinary exclusive PUT locks with the transaction's primary.
  auto write_one_lock = [&](const std::string& key, uint8_t lt, const bufferlist& val,
                            LockRecord lk) -> int {
    lk.primary = op.primary;
    lk.start_ts = op.start_ts;
    lk.ttl_ms = clamped_ttl_ms;
    lk.created_ms = now_ms;
    lk.created_tso_ms = prewrite_origin_tso_ms;
    lk.lock_type = lt;
    lk.min_commit_ts = effective_min_ts;
    lk.use_async_commit = do_async;
    if (do_async && !op.secondaries.empty() &&
        key == op.primary.key && local_oid == op.primary.oid) {
      lk.secondaries = op.secondaries;
    }
    if (lk.lock_type == LOCK_PUT) {
      if (val.length() <= kShortValueLimit) {
        lk.has_short_value = true;
        lk.short_value = val;
      } else {
        lk.has_short_value = false;
        bufferlist vcopy = val;
        int dr = cls_cxx_map_set_val(hctx, data_omap_key(key, op.start_ts), &vcopy);
        if (dr < 0) return dr;
      }
    }
    return write_lock(hctx, key, lk);
  };
  for (const auto& mut : op.mutations) {
    LockRecord lk;
    if (mut.lock_type == LOCK_SEQ_APPEND) {
      lk.seq_role = SEQ_HEAD;
      lk.seq_first = seq_first.at(mut.key);
      lk.seq_count = static_cast<uint32_t>(mut.seq_entries.size());
      lk.seq_prefix = mut.seq_prefix;
    }
    int lr = write_one_lock(mut.key, stored_lock_type(mut), value_of(mut), lk);
    if (lr < 0) return lr;
    if (mut.lock_type == LOCK_SEQ_APPEND) {
      const uint64_t first = seq_first.at(mut.key);
      for (size_t i = 0; i < mut.seq_entries.size(); ++i) {
        LockRecord elk;
        elk.seq_role = SEQ_ENTRY;
        elk.seq_ref = mut.key;
        lr = write_one_lock(seq_entry_key(mut.seq_prefix, first + i), LOCK_PUT,
                            mut.seq_entries[i], elk);
        if (lr < 0) return lr;
      }
    }
  }

  if (do_async) {
    cm_update_max_ts(hctx, calc_min_ts);
  }
  reply.min_commit_ts = effective_min_ts;
  reply.encode(*out);
  return 0;
}

int cls_percolator_commit(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CommitOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || !is_valid_ts(op.commit_ts) ||
      op.commit_ts <= op.start_ts ||
      op.keys.empty() || op.keys.size() > kMaxMutationsPerOp) {
    return -EINVAL;
  }

  // Phase A: Validate ALL keys atomically before committing any key in this object.
  std::unordered_set<std::string> seen;
  seen.reserve(op.keys.size());
  std::vector<std::pair<std::string, LockRecord>> locked_keys;
  locked_keys.reserve(op.keys.size());

  CommitReply reply;
  reply.status = STATUS_OK;
  uint64_t effective_commit_ts = op.commit_ts;
  uint64_t observed_committed_ts = 0;

  for (const auto& k : op.keys) {
    if (k.empty() || k.size() > kMaxKeyLen || !seen.insert(k).second) {
      return -EINVAL;
    }
  }
  // A key of a sequence-log group commits with the whole group.
  std::vector<std::string> all_keys;
  {
    int r = expand_seq_groups(hctx, op.keys, op.start_ts, all_keys);
    if (r < 0) return r;
  }
  for (const auto& k : all_keys) {
    LockRecord lk;
    bool has_lk = false;
    int r = read_lock(hctx, k, lk, has_lk);
    if (r < 0) return r;
    if (has_lk && lk.start_ts == op.start_ts) {
      locked_keys.emplace_back(k, std::move(lk));
      continue;
    }
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t existing_cts = 0;
    r = find_txn_write_record(hctx, k, op.start_ts, kind, existing_cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::COMMITTED) {
      if (observed_committed_ts != 0 && observed_committed_ts != existing_cts) {
        return -EIO;
      }
      observed_committed_ts = existing_cts;
      effective_commit_ts = existing_cts;
      continue;
    }
    reply.status = (kind == TxnRecordKind::ROLLED_BACK) ? STATUS_ROLLED_BACK : STATUS_LOCK_NOT_FOUND;
    reply.failed_key = k;
    reply.encode(*out);
    return 0;
  }

  // Enforce lk.min_commit_ts lower bound across ALL locked keys before mutating OMAP.
  uint64_t max_required_min_ts = 0;
  for (const auto& [k, lk] : locked_keys) {
    if (lk.min_commit_ts > effective_commit_ts) {
      max_required_min_ts = std::max(max_required_min_ts, lk.min_commit_ts);
    }
  }
  if (max_required_min_ts > 0) {
    reply.status = STATUS_COMMIT_TS_EXPIRED;
    reply.commit_ts = max_required_min_ts;
    reply.encode(*out);
    return 0;
  }

  reply.commit_ts = effective_commit_ts;

  // Phase B: Commit all locked keys atomically using unified effective_commit_ts.
  for (const auto& [k, lk] : locked_keys) {
    int r = apply_commit_locked_key(hctx, k, lk, op.start_ts, effective_commit_ts);
    if (r < 0) return r;
  }
  if (!locked_keys.empty()) {
    cm_update_max_ts(hctx, effective_commit_ts);
  } else {
    reply.status = STATUS_ALREADY_COMMITTED;
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_rollback(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  RollbackOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || op.keys.empty() || op.keys.size() > kMaxMutationsPerOp) {
    return -EINVAL;
  }

  // Phase A: Reject rollback before mutating anything if ANY key already committed.
  std::unordered_set<std::string> seen;
  seen.reserve(op.keys.size());
  RollbackReply reply;
  reply.status = STATUS_OK;

  for (const auto& k : op.keys) {
    if (k.empty() || k.size() > kMaxKeyLen || !seen.insert(k).second) {
      return -EINVAL;
    }
  }
  // A key of a sequence-log group rolls back with the whole group.
  std::vector<std::string> all_keys;
  {
    int r = expand_seq_groups(hctx, op.keys, op.start_ts, all_keys);
    if (r < 0) return r;
  }
  for (const auto& k : all_keys) {
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t existing_cts = 0;
    int r = find_txn_write_record(hctx, k, op.start_ts, kind, existing_cts);
    if (r < 0) return r;
    if (kind == TxnRecordKind::COMMITTED) {
      reply.status = STATUS_ALREADY_COMMITTED;
      reply.existing_commit_ts = existing_cts;
      reply.encode(*out);
      return 0;
    }
  }

  // Phase B: Roll back all keys atomically (skip redundant second txn scan).
  for (const auto& k : all_keys) {
    uint8_t st = STATUS_OK;
    uint64_t existing_cts = 0;
    int r = do_rollback_key(hctx, k, op.start_ts, st, existing_cts, /*skip_txn_lookup=*/true);
    if (r < 0) return r;
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_get(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GetOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.read_ts) || op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }

  GetReply reply;
  {
    // Below the age limit or this object's GC safe point the answer may
    // already be wrong (versions collected): refuse instead of answering.
    int r = read_refusal(hctx, op.read_ts, reply.status);
    if (r < 0) return r;
    if (reply.status != 0) {
      reply.encode(*out);
      return 0;
    }
  }

  // Unconditionally update Concurrency Manager max_ts BEFORE checking locks/versions
  // (never flips synced_interval).
  cm_update_max_ts(hctx, op.read_ts);

  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lock_blocks_read(lk, op.read_ts)) {
    reply.status = STATUS_LOCKED;
    reply.blocking_lock = lk.for_conflict_reply();
    reply.encode(*out);
    return 0;
  }

  bool found = false;
  uint64_t cts = 0;
  bufferlist val;
  r = resolve_visible_value(hctx, op.key, op.read_ts, found, cts, val);
  if (r < 0) return r;
  reply.status = found ? STATUS_FOUND : STATUS_NOT_FOUND;
  reply.commit_ts = cts;
  reply.value = std::move(val);
  reply.encode(*out);
  return 0;
}

int cls_percolator_scan(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ScanOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.read_ts) || op.prefix.size() > kMaxKeyLen ||
      op.start_after.size() > kMaxKeyLen ||
      (!op.lock_cursor.empty() && op.lock_cursor.rfind("L:", 0) != 0)) {
    return -EINVAL;
  }
  const uint32_t max_items = std::max<uint32_t>(1, std::min<uint32_t>(op.max_items, kMaxScanItems));

  ScanReply reply;
  {
    // As in get: refuse a snapshot GC may already have collected under.
    uint8_t refused = 0;
    int r = read_refusal(hctx, op.read_ts, refused);
    if (r < 0) return r;
    if (refused != 0) {
      reply.status = refused;
      reply.encode(*out);
      return 0;
    }
  }

  cm_update_max_ts(hctx, op.read_ts);

  reply.status = STATUS_OK;

  // Pass 1: no lock that can still commit at or below read_ts may exist on a
  // key with this prefix. Lock entries are ordered by key length before key,
  // so this has to look at all of them; the work is bounded per call and
  // resumed through reply.lock_cursor.
  if (!op.locks_checked) {
    std::string start_after = op.lock_cursor;
    bool more = true;
    uint32_t steps = 0;
    while (more) {
      std::map<std::string, bufferlist> lvals;
      int r = cls_cxx_map_get_vals(hctx, start_after, "L:", 256, &lvals, &more);
      if (r == -ENOENT || r == -ENODATA) break;
      if (r < 0) return r;
      if (lvals.empty()) break;
      for (const auto& [lk_key, bl] : lvals) {
        if (steps >= kMaxScanOmapSteps) {
          reply.lock_cursor = start_after;
          reply.truncated = true;
          reply.resume_after = op.start_after;
          reply.encode(*out);
          return 0;
        }
        ++steps;
        start_after = lk_key;
        if (lk_key.size() < 11 || lk_key[10] != ':') continue;
        std::string raw_k = lk_key.substr(11);
        if (raw_k.rfind(op.prefix, 0) != 0) continue;
        if (!op.start_after.empty() && raw_k <= op.start_after) continue;
        LockRecord lk;
        if (!wire::decode_full(bl, lk)) {
          return -EIO;
        }
        if (lock_blocks_read(lk, op.read_ts)) {
          reply.status = STATUS_LOCKED;
          reply.locked_key = raw_k;
          reply.blocking_lock = lk.for_conflict_reply();
          reply.encode(*out);
          return 0;
        }
      }
    }
  }

  // Pass 2: the keys of the directory after op.start_after, until the item,
  // byte or step budget of this call is used up. `last_done` is the key up to
  // which the result is complete; the caller resumes after it.
  const std::string dpfx = dir_omap_key(op.prefix);
  std::string start_after = op.start_after.empty() ? std::string() : dir_omap_key(op.start_after);
  std::string last_done = op.start_after;
  bool more = true;
  bool stopped = false;
  uint32_t dir_steps = 0;
  uint64_t total_bytes = 0;
  while (more && !stopped) {
    std::map<std::string, bufferlist> dvals;
    int r = cls_cxx_map_get_vals(hctx, start_after, dpfx, 256, &dvals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (dvals.empty()) break;
    for (const auto& [dk, marker] : dvals) {
      if (dk.size() < 2) continue;
      if (dir_steps >= kMaxScanOmapSteps || reply.items.size() >= max_items) {
        stopped = true;
        break;
      }
      ++dir_steps;
      std::string raw_k = dk.substr(2);
      bool found = false;
      uint64_t cts = 0;
      bufferlist val;
      r = resolve_visible_value(hctx, raw_k, op.read_ts, found, cts, val, &marker);
      if (r < 0) return r;
      if (found) {
        const uint64_t item_bytes = raw_k.size() + val.length();
        if (!reply.items.empty() && total_bytes + item_bytes > kMaxScanBytes) {
          stopped = true; // does not fit any more: the next call starts with this key
          break;
        }
        total_bytes += item_bytes;
        reply.items[raw_k] = std::move(val);
      }
      start_after = dk;
      last_done = std::move(raw_k);
    }
  }
  if (stopped) {
    reply.truncated = true;
    reply.resume_after = last_done;
  }

  reply.encode(*out);
  return 0;
}

int cls_percolator_check_txn_status(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CheckTxnStatusOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || !is_valid_opt_ts(op.caller_start_ts) ||
      !is_valid_opt_ts(op.current_ts) ||
      op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }

  CheckTxnStatusReply reply;

  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;

  if (has_lk && lk.start_ts == op.start_ts) {
    // The age of a lock is measured from prewrite time (not from start_ts, so
    // a long read phase does not pre-expire it), preferably in TSO time: the
    // physical part of `current_ts` against the one sampled at prewrite. TSO
    // time is no wall clock, though. It jumps ahead by up to a window when the
    // TSO leader changes and then stands still until real time has caught up,
    // and the same happens around allocation bursts; `current_ts` is also
    // whatever the caller sends. Taken alone it would expire live locks early
    // (jump) and keep the locks of dead clients alive for as long as the TSO
    // timeline leads the wall clock (stall).
    //
    // So the TSO age is only trusted where the OSD wall clock finds it
    // plausible: it is clamped into [wall_age - kLockTtlClockSkewMs, wall_age].
    //  - Never more than the wall-clock age: neither a TSO failover jump nor a
    //    caller-supplied future `current_ts` can expire a live lock early.
    //  - Never less than the wall-clock age minus the allowance: a dead lock is
    //    rolled back at most kLockTtlClockSkewMs late, however far ahead of the
    //    wall clock the TSO timeline is.
    // The allowance is what remains of the protection against the OSD that
    // wrote the lock and the one evaluating it (after a PG failover)
    // disagreeing about the time. Expiring a lock early is always safe -- its
    // owner then fails to commit and retries -- so this trades a bounded number
    // of spurious aborts under clock skew for a bounded lock lifetime.
    const uint64_t now_ms = now_epoch_ms();
    const uint64_t wall_elapsed_ms = (now_ms >= lk.created_ms) ? (now_ms - lk.created_ms) : 0;
    uint64_t elapsed_ms = wall_elapsed_ms;
    const uint64_t origin_tso_ms =
        (lk.created_tso_ms > 0) ? lk.created_tso_ms : (lk.start_ts >> 18);
    const uint64_t cur_phys_ms = op.current_ts >> 18;
    if (origin_tso_ms > 0 && cur_phys_ms > 0) {
      const uint64_t tso_elapsed_ms =
          (cur_phys_ms >= origin_tso_ms) ? (cur_phys_ms - origin_tso_ms) : 0;
      const uint64_t wall_floor_ms =
          (wall_elapsed_ms > kLockTtlClockSkewMs) ? (wall_elapsed_ms - kLockTtlClockSkewMs) : 0;
      elapsed_ms = std::clamp(tso_elapsed_ms, wall_floor_ms, wall_elapsed_ms);
    }
    const bool expired = (lk.ttl_ms == 0) || (elapsed_ms >= lk.ttl_ms);
    const bool treat_as_2pc = (!lk.use_async_commit) || op.fallback_2pc;
    if (expired && op.force_rollback_if_expired && treat_as_2pc) {
      if (!lock_type_known(lk)) return -EIO;
      uint8_t rb_st = STATUS_OK;
      uint64_t ex_cts = 0;
      r = rollback_group(hctx, op.key, op.start_ts, rb_st, ex_cts);
      if (r < 0) return r;
      if (rb_st == STATUS_ALREADY_COMMITTED) {
        reply.status = STATUS_COMMITTED;
        reply.commit_ts = ex_cts;
      } else {
        reply.status = STATUS_ROLLED_BACK;
      }
      reply.encode(*out);
      return 0;
    }
    bool need_write = false;
    const uint64_t pushed_min = sat_inc(op.caller_start_ts);
    if (treat_as_2pc && op.caller_start_ts > 0 &&
        pushed_min < kMaxSafeTs && lk.min_commit_ts < pushed_min) {
      lk.min_commit_ts = pushed_min;
      need_write = true;
    }
    if (op.fallback_2pc && lk.use_async_commit) {
      lk.use_async_commit = false;
      need_write = true;
    }
    if (need_write) {
      r = write_lock(hctx, op.key, lk);
      if (r < 0) return r;
    }
    reply.status = STATUS_LOCKED;
    reply.lock_ttl_ms = expired ? 0 : (lk.ttl_ms - elapsed_ms);
    reply.min_commit_ts = lk.min_commit_ts;
    // An Async Commit lock is recovered from its secondaries. The caller reads
    // them with get_lock: this reply ends up in the PG log and stays small.
    reply.async_lock = !treat_as_2pc;
    reply.encode(*out);
    return 0;
  }

  TxnRecordKind kind = TxnRecordKind::NONE;
  uint64_t existing_cts = 0;
  r = find_txn_write_record(hctx, op.key, op.start_ts, kind, existing_cts);
  if (r < 0) return r;
  if (kind == TxnRecordKind::COMMITTED) {
    reply.status = STATUS_COMMITTED;
    reply.commit_ts = existing_cts;
    reply.encode(*out);
    return 0;
  }
  if (kind == TxnRecordKind::ROLLED_BACK) {
    reply.status = STATUS_ROLLED_BACK;
    reply.encode(*out);
    return 0;
  }

  // No lock and no record. That means "not committed" only while GC has not
  // collected this far (see read_gc_safe_point).
  uint64_t gc_safe_point = 0;
  r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0) return r;
  if (op.start_ts <= gc_safe_point) {
    reply.status = STATUS_TXN_PRUNED;
    reply.encode(*out);
    return 0;
  }

  if (op.rollback_if_not_exist) {
    uint8_t rb_st = STATUS_OK;
    uint64_t ex_cts = 0;
    r = do_rollback_key(hctx, op.key, op.start_ts, rb_st, ex_cts);
    if (r < 0) return r;
    reply.status = STATUS_ROLLED_BACK;
  } else {
    reply.status = STATUS_NOT_FOUND;
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_check_secondary_locks(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  CheckSecondaryLocksOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }

  CheckSecondaryLocksReply reply;
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;

  if (has_lk && lk.start_ts == op.start_ts) {
    if (!lk.use_async_commit) {
      // Secondary fell back to 2PC: do NOT roll back here (primary may have already
      // committed via 2PC). Return STATUS_NON_ASYNC_LOCK so resolver re-checks primary
      // with fallback_2pc=true.
      reply.status = STATUS_NON_ASYNC_LOCK;
      reply.encode(*out);
      return 0;
    }
    reply.status = STATUS_LOCKED;
    reply.min_commit_ts = lk.min_commit_ts;
    reply.encode(*out);
    return 0;
  }

  TxnRecordKind kind = TxnRecordKind::NONE;
  uint64_t existing_cts = 0;
  r = find_txn_write_record(hctx, op.key, op.start_ts, kind, existing_cts);
  if (r < 0) return r;
  if (kind == TxnRecordKind::COMMITTED) {
    reply.status = STATUS_COMMITTED;
    reply.commit_ts = existing_cts;
    reply.encode(*out);
    return 0;
  }
  if (kind == TxnRecordKind::ROLLED_BACK) {
    reply.status = STATUS_ROLLED_BACK;
    reply.encode(*out);
    return 0;
  }

  // No lock and no record: the secondary was never prewritten, unless GC has
  // collected this far and may have removed its commit record (see
  // read_gc_safe_point).
  uint64_t gc_safe_point = 0;
  r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0) return r;
  if (op.start_ts <= gc_safe_point) {
    reply.status = STATUS_TXN_PRUNED;
    reply.encode(*out);
    return 0;
  }

  uint8_t rb_st = STATUS_OK;
  uint64_t ex_cts = 0;
  r = do_rollback_key(hctx, op.key, op.start_ts, rb_st, ex_cts);
  if (r < 0) return r;
  reply.status = STATUS_MISSING;
  reply.encode(*out);
  return 0;
}

int cls_percolator_resolve_lock(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ResolveLockOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || !is_valid_opt_ts(op.commit_ts) ||
      op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }
  if (op.commit_ts > 0 && op.commit_ts <= op.start_ts) {
    return -EINVAL;
  }

  ResolveLockReply reply;
  if (op.commit_ts > 0) {
    uint64_t cts = op.commit_ts;
    int r = commit_group(hctx, op.key, op.start_ts, op.commit_ts, reply.status, cts);
    if (r < 0) return r;
    reply.existing_commit_ts = cts;
  } else {
    uint64_t ex_cts = 0;
    int r = rollback_group(hctx, op.key, op.start_ts, reply.status, ex_cts);
    if (r < 0) return r;
    reply.existing_commit_ts = ex_cts;
  }
  reply.encode(*out);
  return 0;
}

// MVCC GC of one key at `safe_point`: removes at most kGcBatchLimit of its
// records (`reply.has_more` when there are more). Leaves the object's GC safe
// point alone; the callers stamp it. A key holding a lock at or below the safe
// point is not touched (`out_locked`, with the lock's start_ts). `dry_run`
// counts what would be removed and changes nothing.
int gc_key(cls_method_context_t hctx, const std::string& key, uint64_t safe_point,
           bool dry_run, GcReply& reply, bool& out_locked, uint64_t& out_lock_start_ts) {
  out_locked = false;
  out_lock_start_ts = 0;

  // Never GC versions while an active lock with start_ts <= safe_point exists on this key.
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lk.start_ts <= safe_point) {
    out_locked = true;
    out_lock_start_ts = lk.start_ts;
    return 0;
  }

  // Check if any write record exists strictly above safe_point (so we know whether K:<key>
  // can be pruned when all versions at/below safe_point are deleted).
  bool has_write_above_safe = false;
  r = visit_writes_desc(
      hctx, key, "",
      [&](uint64_t cts, const WriteRecord&) -> bool {
        if (cts > safe_point) {
          has_write_above_safe = true;
        }
        return false; // inspect only the newest entry
      },
      1);
  if (r < 0) return r;

  std::vector<std::pair<uint64_t, WriteRecord>> to_remove;
  bool saw_first_non_rb = false;
  bool kept_live_put = false;
  bool has_terminal_delete = false;
  std::pair<uint64_t, WriteRecord> terminal_delete;
  bool hit_limit = false;

  auto handle_entry = [&](uint64_t cts, const WriteRecord& w) -> bool {
    if (!saw_first_non_rb) {
      if (w.write_type == WRITE_ROLLBACK || w.write_type == WRITE_LOCK) {
        if (to_remove.size() >= kGcBatchLimit) {
          hit_limit = true;
          return false;
        }
        to_remove.emplace_back(cts, w);
        return true;
      }
      saw_first_non_rb = true;
      if (w.write_type == WRITE_PUT) {
        kept_live_put = true;
        return true; // keep newest live version at/below safe_point
      }
      if (w.write_type == WRITE_DELETE) {
        // Hold terminal DELETE aside until we verify NO older versions remain (prevents resurrection!).
        has_terminal_delete = true;
        terminal_delete = {cts, w};
        return true;
      }
    }
    if (to_remove.size() >= kGcBatchLimit) {
      hit_limit = true;
      return false;
    }
    to_remove.emplace_back(cts, w);
    return true;
  };

  // Inspect exact safe_point first, then stream strictly older entries.
  WriteRecord exact;
  bool has_exact = false;
  r = read_write_at(hctx, key, safe_point, exact, has_exact);
  if (r < 0) return r;
  if (has_exact) {
    handle_entry(safe_point, exact);
  }

  r = visit_writes_desc(
      hctx, key, write_omap_key(key, safe_point),
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts >= safe_point) return true;
        return handle_entry(cts, w);
      },
      256);
  if (r < 0) return r;

  // Only remove the terminal DELETE once every older record below it is in this batch!
  uint64_t removed_delete_cts = 0;
  if (has_terminal_delete && !hit_limit) {
    removed_delete_cts = terminal_delete.first;
    to_remove.push_back(std::move(terminal_delete));
    has_terminal_delete = false;
  }

  if (dry_run) {
    for (const auto& [cts, w] : to_remove) {
      reply.removed_writes++;
      if (w.write_type == WRITE_PUT && !w.has_short_value) reply.removed_data++;
    }
    reply.has_more = hit_limit;
    return 0;
  }

  for (const auto& [cts, w] : to_remove) {
    int dr = cls_cxx_map_remove_key(hctx, write_omap_key(key, cts));
    if (dr == 0) reply.removed_writes++;
    if (w.write_type == WRITE_PUT && !w.has_short_value) {
      int ddr = cls_cxx_map_remove_key(hctx, data_omap_key(key, w.start_ts));
      if (ddr == 0) reply.removed_data++;
    }
  }

  // Prune K:<key> directory marker when this batch removed the last remaining
  // version(s) and no newer writes or locks remain (avoids no-op OMAP mutation
  // on already-empty keys).
  if (reply.removed_writes > 0 && !hit_limit && !has_write_above_safe &&
      !kept_live_put && !has_terminal_delete && !has_lk) {
    (void)cls_cxx_map_remove_key(hctx, dir_omap_key(key));
  } else if (removed_delete_cts != 0) {
    // The key stays listed (newer records or a lock remain). If the DELETE that
    // was just collected was its newest data version, it has none left.
    DirMarker dm;
    bool listed = false;
    r = read_dir_marker(hctx, key, dm, listed);
    if (r < 0) return r;
    if (listed && dm.known && dm.latest_data_cts == removed_delete_cts) {
      r = write_dir_marker(hctx, key, 0);
      if (r < 0) return r;
    }
  }

  reply.has_more = hit_limit;
  return 0;
}

int cls_percolator_gc(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GcOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.safe_point) || op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }
  // GcReply has no status (and old clients would not look at one): a safe
  // point that is too recent is an error.
  if (safe_point_too_recent(hctx, op.safe_point)) {
    return -ERANGE;
  }

  GcReply reply;
  bool locked = false;
  uint64_t lock_start_ts = 0;
  int r = gc_key(hctx, op.key, op.safe_point, /*dry_run=*/false, reply, locked, lock_start_ts);
  if (r < 0) return r;
  // Once this call has removed records, a transaction with start_ts <=
  // safe_point may have lost its commit or rollback record on this object,
  // and a read below the safe point a version: the object remembers the
  // safe point (see prewrite_refusal / read_refusal).
  bool stamped = false;
  r = stamp_gc_safe_point(hctx, op.safe_point, reply.removed_writes > 0, stamped);
  if (r < 0) return r;
  reply.encode(*out);
  return 0;
}

// Sequence logs of the object (from their registry records) and the trim
// point each had at the safe point. GC removes a log's entries at or below
// that trim point outright (see purge_trimmed_entry); readers below the safe
// point are refused once GC has stamped it. Also drops the registry record of
// a sequence key that has neither a directory entry nor a lock (never
// committed, or collected): the next append starts afresh.
struct TrimmedLog {
  std::string prefix;
  uint64_t trimmed_through = 0;
};

int load_trimmed_logs(cls_method_context_t hctx, uint64_t safe_point, bool dry_run,
                      std::vector<TrimmedLog>& out) {
  out.clear();
  std::string start_after;
  bool more = true;
  while (more) {
    std::map<std::string, bufferlist> vals;
    int r = cls_cxx_map_get_vals(hctx, start_after, "R:", 256, &vals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (vals.empty()) break;
    for (const auto& [rk, bl] : vals) {
      start_after = rk;
      const std::string seq_key = rk.substr(2);
      SeqRegistry reg;
      if (!wire::decode_full(bl, reg)) return -EIO;
      DirMarker dm;
      bool listed = false;
      r = read_dir_marker(hctx, seq_key, dm, listed);
      if (r < 0) return r;
      LockRecord lk;
      bool has_lk = false;
      r = read_lock(hctx, seq_key, lk, has_lk);
      if (r < 0) return r;
      if (!listed && !has_lk) {
        if (!dry_run) {
          r = cls_cxx_map_remove_key(hctx, rk);
          if (r < 0 && r != -ENOENT) return r;
        }
        continue;
      }
      TrimmedLog tl;
      tl.prefix = reg.prefix;
      if (!reg.trim_key.empty()) {
        r = read_counter_at(hctx, reg.trim_key, safe_point, tl.trimmed_through);
        if (r == -EIO) tl.trimmed_through = 0; // not a counter: trims nothing
        else if (r < 0) return r;
      }
      if (tl.trimmed_through > 0) out.push_back(std::move(tl));
    }
  }
  return 0;
}

// Removes every record of a trimmed entry key: only when it holds no lock and
// all its records are at or below the safe point (so no reader at or above
// the safe point can need any of them, and nothing is in flight). Sets
// `handled` when the key is such an entry and was (or, dry run, would be)
// removed; otherwise the caller collects it like any other key.
int purge_trimmed_entry(cls_method_context_t hctx, const std::string& key,
                        const std::vector<TrimmedLog>& logs, uint64_t safe_point,
                        bool dry_run, GcReply& reply, bool& handled) {
  handled = false;
  const TrimmedLog* log = nullptr;
  for (const auto& tl : logs) {
    uint64_t n = 0;
    if (parse_seq_entry_key(tl.prefix, key, n) && n >= 1 && n <= tl.trimmed_through) {
      log = &tl;
      break;
    }
  }
  if (!log) return 0;
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk) return 0;
  std::vector<std::pair<uint64_t, WriteRecord>> recs;
  bool above = false;
  r = visit_writes_desc(
      hctx, key, "",
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts > safe_point) {
          above = true;
          return false;
        }
        recs.emplace_back(cts, w);
        return recs.size() <= kGcBatchLimit;
      });
  if (r < 0) return r;
  if (above || recs.size() > kGcBatchLimit) return 0;
  handled = true;
  for (const auto& [cts, w] : recs) {
    reply.removed_writes++;
    if (w.write_type == WRITE_PUT && !w.has_short_value) reply.removed_data++;
    if (dry_run) continue;
    r = cls_cxx_map_remove_key(hctx, write_omap_key(key, cts));
    if (r < 0 && r != -ENOENT) return r;
    if (w.write_type == WRITE_PUT && !w.has_short_value) {
      r = cls_cxx_map_remove_key(hctx, data_omap_key(key, w.start_ts));
      if (r < 0 && r != -ENOENT) return r;
    }
  }
  if (!dry_run) {
    r = cls_cxx_map_remove_key(hctx, dir_omap_key(key));
    if (r < 0 && r != -ENOENT) return r;
  }
  return 0;
}

// MVCC GC of a range of an object's keys (see GcObjectOp). The OMAP reads of a
// class method do not see the writes staged earlier in the same call, so each
// key is visited once per call (the walk only moves forward) and the safe
// point is stamped once, at the end, if anything was removed.
int gc_object_impl(cls_method_context_t hctx, const GcObjectOp& op, GcObjectReply& reply,
                   std::string& out_last_key, bool& out_more) {
  out_last_key.clear();
  out_more = false;
  if (!is_valid_ts(op.safe_point) || op.start_after.size() > kMaxKeyLen ||
      op.last.size() > kMaxKeyLen) {
    return -EINVAL;
  }
  uint64_t size = 0;
  int r = cls_cxx_stat(hctx, &size, nullptr);
  if (r < 0) return r; // -ENOENT: nothing to collect, and nothing to stamp

  if (safe_point_too_recent(hctx, op.safe_point)) {
    reply.status = STATUS_SAFE_POINT_TOO_RECENT;
    return 0;
  }
  bool percolator = false;
  r = is_percolator_object(hctx, percolator);
  if (r < 0) return r;
  if (!percolator) {
    reply.status = STATUS_NOT_PERCOLATOR;
    return 0;
  }

  std::vector<TrimmedLog> logs;
  r = load_trimmed_logs(hctx, op.safe_point, op.dry_run, logs);
  if (r < 0) return r;

  const uint32_t max_keys = std::clamp<uint32_t>(op.max_keys, 1, kGcObjectMaxKeys);
  const std::string last_dk = op.last.empty() ? std::string() : dir_omap_key(op.last);
  std::string start_after = op.start_after.empty() ? std::string() : dir_omap_key(op.start_after);
  bool more = true;
  bool done = false;
  while (more && !done) {
    std::map<std::string, bufferlist> dvals;
    r = cls_cxx_map_get_vals(hctx, start_after, "K:", 64, &dvals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (dvals.empty()) break;
    for (const auto& [dk, marker] : dvals) {
      if (!last_dk.empty() && dk > last_dk) {
        done = true;
        break;
      }
      if (reply.keys_examined >= max_keys) {
        out_more = true; // dk follows
        done = true;
        break;
      }
      if (!op.dry_run && reply.removed_writes >= kGcObjectMaxRemovals) {
        reply.again = true;
        done = true;
        break;
      }
      start_after = dk;
      if (dk.size() <= 2) continue;
      const std::string key = dk.substr(2);
      out_last_key = key;
      GcReply kr;
      bool locked = false;
      uint64_t lock_start_ts = 0;
      bool purged = false;
      if (!logs.empty()) {
        r = purge_trimmed_entry(hctx, key, logs, op.safe_point, op.dry_run, kr, purged);
        if (r < 0) return r;
      }
      if (!purged) {
        r = gc_key(hctx, key, op.safe_point, op.dry_run, kr, locked, lock_start_ts);
        if (r < 0) return r;
      }
      reply.keys_examined++;
      reply.removed_writes += kr.removed_writes;
      reply.removed_data += kr.removed_data;
      if (locked) {
        reply.locked_keys++;
        if (reply.min_locked_start_ts == 0 || lock_start_ts < reply.min_locked_start_ts) {
          reply.min_locked_start_ts = lock_start_ts;
        }
      }
      if (kr.has_more && !op.dry_run) {
        // More garbage than one batch: the next call of the same range
        // continues with this key.
        reply.again = true;
      }
    }
  }
  if (!op.dry_run) {
    r = stamp_gc_safe_point(hctx, op.safe_point, reply.removed_writes > 0, reply.stamped);
    if (r < 0) return r;
  }
  return 0;
}

int cls_percolator_gc_object(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GcObjectOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  GcObjectReply reply;
  std::string last_key;
  bool more = false;
  int r = gc_object_impl(hctx, op, reply, last_key, more);
  if (r < 0) return r;
  reply.encode(*out);
  return 0;
}

// gc_object as a read: a dry run (see GcObjectOp).
int cls_percolator_gc_object_check(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GcObjectOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  op.dry_run = true;
  GcObjectCheckReply reply;
  int r = gc_object_impl(hctx, op, reply.result, reply.last_key, reply.more);
  if (r < 0) return r;
  reply.encode(*out);
  return 0;
}

bool removal_too_recent(cls_method_context_t hctx, uint64_t gc_safe_point) {
  uint64_t horizon_ms = 0, allowance_ms = 0;
  removal_horizon(hctx, horizon_ms, allowance_ms);
  return ts_age_ms(gc_safe_point) < horizon_ms + allowance_ms;
}

// Removes the object if it holds nothing but what GC leaves behind. A pool may
// hold objects of other applications, and an application may keep its own
// data (bytes, xattrs, OMAP header or keys) in an object it also uses for
// transactions: neither may ever be removed here.
int cls_percolator_remove_if_empty(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  RemoveIfEmptyOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  uint64_t size = 0;
  int r = cls_cxx_stat(hctx, &size, nullptr);
  if (r < 0) return r;

  RemoveIfEmptyReply reply;
  // Only an object GC has stamped is a candidate.
  uint64_t gc_safe_point = 0;
  r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0 && r != -EIO) return r;
  if (r == -EIO || gc_safe_point == 0) {
    bool percolator = false;
    r = is_percolator_object(hctx, percolator);
    if (r < 0) return r;
    reply.status = percolator ? STATUS_NOT_EMPTY : STATUS_NOT_PERCOLATOR;
    reply.encode(*out);
    return 0;
  }

  bool foreign = (size != 0);
  bool records = false;
  std::string start_after;
  bool more = true;
  while (more && !foreign) {
    std::set<std::string> keys;
    r = cls_cxx_map_get_keys(hctx, start_after, 256, &keys, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (keys.empty()) break;
    for (const auto& k : keys) {
      start_after = k;
      const std::string pfx = k.substr(0, 2);
      if (pfx == "G:") continue;
      if (pfx == "K:" || pfx == "L:" || pfx == "W:" || pfx == "D:" || pfx == "R:") {
        records = true;
        // Live records are the common case: no need to look further.
        more = false;
        break;
      }
      foreign = true;
      break;
    }
  }
  if (!foreign) {
    bufferlist header;
    r = cls_cxx_map_read_header(hctx, &header);
    if (r < 0 && r != -ENOENT && r != -ENODATA) return r;
    foreign = (r >= 0 && header.length() > 0);
  }
  if (!foreign) {
    std::map<std::string, bufferlist> attrs;
    r = cls_cxx_getxattrs(hctx, &attrs);
    if (r < 0 && r != -ENOENT && r != -ENODATA) return r;
    foreign = (r >= 0 && !attrs.empty());
  }
  if (foreign) {
    reply.status = STATUS_FOREIGN_CONTENT;
  } else if (records) {
    reply.status = STATUS_NOT_EMPTY;
  } else if (removal_too_recent(hctx, gc_safe_point)) {
    // A snapshot older than the GC safe point may have seen a version GC
    // removed. Once the object is gone such a reader is answered "not
    // found" by its client unless it is older than the client's horizon;
    // keep the object until every such snapshot is (see kRemovalHorizonMs).
    reply.status = STATUS_EMPTY_TOO_RECENT;
  } else if (!op.dry_run) {
    r = cls_cxx_remove(hctx);
    if (r < 0) return r;
    // Whatever recreates the object must find it unsynced (see cm_unsync_removed).
    cm_unsync_removed(hctx);
  }
  reply.encode(*out);
  return 0;
}

// See LogReadOp.
int cls_percolator_log_read(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  LogReadOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.read_ts) || op.seq_key.empty() || op.seq_key.size() > kMaxKeyLen) {
    return -EINVAL;
  }
  LogReadReply reply;
  {
    int r = read_refusal(hctx, op.read_ts, reply.status);
    if (r < 0) return r;
    if (reply.status != 0) {
      reply.encode(*out);
      return 0;
    }
  }
  // As a get of the sequence and trim keys: no transaction may commit on
  // this object at or below read_ts from now on.
  cm_update_max_ts(hctx, op.read_ts);

  SeqRegistry reg;
  bool has_reg = false;
  int r = read_registry(hctx, op.seq_key, reg, has_reg);
  if (r < 0) return r;
  if (!has_reg) {
    reply.encode(*out); // never appended to: an empty log
    return 0;
  }
  reply.prefix = reg.prefix;
  reply.trim_key = reg.trim_key;
  for (const std::string* k : {&op.seq_key, &reg.trim_key}) {
    if (k->empty()) continue;
    LockRecord lk;
    bool has_lk = false;
    r = read_lock(hctx, *k, lk, has_lk);
    if (r < 0) return r;
    if (has_lk && lock_blocks_read(lk, op.read_ts)) {
      reply.status = STATUS_LOCKED;
      reply.locked_key = *k;
      reply.blocking_lock = lk.for_conflict_reply();
      reply.encode(*out);
      return 0;
    }
  }
  uint64_t n = 0, trim = 0;
  r = read_counter_at(hctx, op.seq_key, op.read_ts, n);
  if (r < 0) return r;
  if (!reg.trim_key.empty()) {
    r = read_counter_at(hctx, reg.trim_key, op.read_ts, trim);
    if (r < 0) return r;
  }
  reply.last = n;
  reply.trimmed_through = trim;
  // Entries at or below n committed no later than the sequence key's version
  // that says n, so they are visible at read_ts and no lock can hold them
  // (a group's numbers are above the newest n when it is prewritten).
  const uint64_t from = std::max(op.after, trim) + 1;
  reply.first = from;
  const uint32_t max_items = std::min<uint32_t>(op.max_items, kMaxScanItems);
  uint64_t bytes = 0;
  for (uint64_t num = from; num <= n && reply.entries.size() < max_items &&
                            bytes < kMaxScanBytes; ++num) {
    bool found = false;
    uint64_t cts = 0;
    bufferlist v;
    r = resolve_visible_value(hctx, seq_entry_key(reg.prefix, num), op.read_ts, found, cts, v);
    if (r < 0) return r;
    if (!found) {
      CLS_ERR("log_read: entry %llu of log %s missing (last %llu, trim %llu)",
              (unsigned long long)num, op.seq_key.c_str(), (unsigned long long)n,
              (unsigned long long)trim);
      return -EIO; // the log is dense up to n
    }
    bytes += v.length();
    reply.entries.push_back(std::move(v));
  }
  reply.more = (from <= n) && (from + reply.entries.size() <= n);
  reply.encode(*out);
  return 0;
}

int cls_percolator_txn_values(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  TxnValuesOp op;
  if (!wire::decode_full(*in, op) || !is_valid_start_ts(op.start_ts) || op.keys.empty()) {
    return -EINVAL;
  }
  TxnValuesReply reply;
  for (const auto& key : op.keys) {
    if (key.empty() || key.size() > kMaxKeyLen) return -EINVAL;
    TxnRecordKind kind = TxnRecordKind::NONE;
    uint64_t cts = 0;
    int r = find_txn_write_record(hctx, key, op.start_ts, kind, cts);
    if (r < 0) return r;
    uint8_t st = STATUS_NOT_FOUND;
    bufferlist val;
    if (kind == TxnRecordKind::COMMITTED) {
      WriteRecord w;
      bool has_w = false;
      r = read_write_at(hctx, key, cts, w, has_w);
      if (r < 0) return r;
      if (has_w) {
        bool found = false;
        uint64_t vcts = 0;
        if (is_data_write(w.write_type)) {
          r = load_data_version(hctx, key, cts, w, found, vcts, val);
          if (r < 0) return r;
        }
        st = STATUS_COMMITTED;
      }
    }
    reply.status.push_back(st);
    reply.commit_ts.push_back(st == STATUS_COMMITTED ? cts : 0);
    reply.values.push_back(std::move(val));
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_get_lock(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GetLockOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.start_ts) || op.key.empty() || op.key.size() > kMaxKeyLen) {
    return -EINVAL;
  }

  GetLockReply reply;
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lk.start_ts == op.start_ts) {
    reply.status = STATUS_FOUND;
    reply.lock = lk.without_value();
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_scan_locks(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ScanLocksOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (!is_valid_ts(op.max_start_ts) ||
      op.prefix.size() > kMaxKeyLen ||
      (!op.cursor.empty() && op.cursor.rfind("L:", 0) != 0)) {
    return -EINVAL;
  }
  const uint32_t max_items = std::max<uint32_t>(1, std::min<uint32_t>(op.max_items, kMaxScanItems));
  if (op.check_safe_point && safe_point_too_recent(hctx, op.max_start_ts)) {
    return -ERANGE;
  }

  // CRITICAL (GC safe point & change-feed resolved timestamp invariant):
  // Raise the Concurrency Manager's max_ts to max_start_ts in the SAME OSD op
  // BEFORE inspecting L: keys, so no racing 1PC or Async Commit transaction
  // can commit on this object at or below max_start_ts afterwards.
  cm_update_max_ts(hctx, op.max_start_ts);

  ScanLocksReply reply;
  std::string start_after = op.cursor;
  bool more = true;
  bool stopped = false;
  uint32_t steps = 0;
  uint64_t total_bytes = 0;
  while (more && !stopped) {
    std::map<std::string, bufferlist> lvals;
    int r = cls_cxx_map_get_vals(hctx, start_after, "L:", 256, &lvals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (lvals.empty()) break;
    for (const auto& [lk_key, bl] : lvals) {
      if (steps >= kMaxScanOmapSteps || reply.locks.size() >= max_items ||
          total_bytes >= kMaxScanBytes) {
        stopped = true;
        break;
      }
      ++steps;
      start_after = lk_key;
      if (lk_key.size() < 11 || lk_key[10] != ':') continue;
      std::string raw_k = lk_key.substr(11);
      if (!op.prefix.empty() && raw_k.rfind(op.prefix, 0) != 0) continue;
      LockRecord lk;
      if (!wire::decode_full(bl, lk)) {
        return -EIO;
      }
      if (lk.start_ts > op.max_start_ts) continue;
      total_bytes += raw_k.size() + bl.length();
      reply.locks.emplace_back(std::move(raw_k), lk.for_conflict_reply());
    }
  }
  if (stopped) {
    reply.truncated = true;
    reply.cursor = start_after;
  }
  reply.encode(*out);
  return 0;
}

int cls_percolator_list_keys(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  ListKeysOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (op.prefix.size() > kMaxKeyLen || op.start_after.size() > kMaxKeyLen) {
    return -EINVAL;
  }
  const uint32_t max_keys = std::max<uint32_t>(1, std::min<uint32_t>(op.max_keys, kMaxScanItems));

  const std::string dpfx = dir_omap_key(op.prefix);
  std::string start_after;
  if (!op.start_after.empty() && op.start_after > op.prefix) {
    start_after = dir_omap_key(op.start_after);
  }

  ListKeysReply reply;
  std::map<std::string, bufferlist> dvals;
  bool more = false;
  int r = cls_cxx_map_get_vals(hctx, start_after, dpfx, max_keys, &dvals, &more);
  if (r == -ENOENT || r == -ENODATA) {
    reply.encode(*out);
    return 0;
  }
  if (r < 0) return r;

  reply.keys.reserve(dvals.size());
  for (const auto& [dk, _] : dvals) {
    if (dk.size() < 2) continue;
    std::string raw_k = dk.substr(2);
    if (!op.start_after.empty() && raw_k <= op.start_after) continue;
    reply.keys.push_back(raw_k);
    reply.next_start_after = std::move(raw_k);
  }
  reply.truncated = more;
  reply.encode(*out);
  return 0;
}

int cls_percolator_get_versions(cls_method_context_t hctx, bufferlist* in, bufferlist* out) {
  GetVersionsOp op;
  if (!wire::decode_full(*in, op)) {
    return -EINVAL;
  }
  if (op.key.empty() || op.key.size() > kMaxKeyLen ||
      !is_valid_ts(op.until_ts) || op.after_ts >= kMaxSafeTs) {
    return -EINVAL;
  }

  GetVersionsReply reply;

  // Check if MVCC GC has already pruned history overlapping (after_ts, until_ts].
  uint64_t gc_safe_point = 0;
  int r = read_gc_safe_point(hctx, gc_safe_point);
  if (r < 0) return r;
  if (gc_safe_point > 0 && op.after_ts < gc_safe_point) {
    reply.status = STATUS_BELOW_GC_SAFE_POINT;
    reply.encode(*out);
    return 0;
  }

  // Raise Concurrency Manager max_ts to until_ts before inspecting locks/writes,
  // ensuring no subsequent 1PC/Async Commit transaction can commit at <= until_ts.
  cm_update_max_ts(hctx, op.until_ts);

  if (op.after_ts >= op.until_ts) {
    reply.status = STATUS_OK;
    reply.encode(*out);
    return 0;
  }

  LockRecord lk;
  bool has_lk = false;
  r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lock_blocks_read(lk, op.until_ts)) {
    reply.status = STATUS_LOCKED;
    reply.blocking_lock = lk.for_conflict_reply();
    reply.encode(*out);
    return 0;
  }

  const uint32_t max_items =
      std::max<uint32_t>(1, std::min<uint32_t>(op.max_versions, kMaxScanItems));
  const std::string wpfx = write_prefix(op.key);
  // write_omap_key uses inverted timestamps (~ts); sat_inc(until_ts) has ~ts
  // strictly less than ~until_ts, so start_after begins at until_ts inclusive.
  std::string start_after = write_omap_key(op.key, sat_inc(op.until_ts));
  bool more = true;
  bool stopped = false;
  uint32_t steps = 0;
  uint64_t total_bytes = 0;
  uint64_t last_seen_cts = op.until_ts;

  while (more && !stopped) {
    std::map<std::string, bufferlist> wvals;
    r = cls_cxx_map_get_vals(hctx, start_after, wpfx, 256, &wvals, &more);
    if (r == -ENOENT || r == -ENODATA) break;
    if (r < 0) return r;
    if (wvals.empty()) break;
    for (const auto& [wk, bl] : wvals) {
      if (wk.size() != wpfx.size() + 16) continue;
      uint64_t cts = 0;
      if (!parse_inv_ts(wk.substr(wpfx.size()), cts)) continue;
      if (cts > op.until_ts) {
        start_after = wk;
        continue;
      }
      if (cts <= op.after_ts) {
        more = false;
        break;
      }
      if (steps >= kMaxScanOmapSteps || reply.versions.size() >= max_items) {
        stopped = true;
        break;
      }
      ++steps;
      WriteRecord w;
      if (!wire::decode_full(bl, w)) {
        return -EIO;
      }
      if (!is_data_write(w.write_type)) {
        start_after = wk;
        last_seen_cts = cts;
        continue;
      }
      bool dummy_found = false;
      uint64_t dummy_cts = 0;
      bufferlist val;
      r = load_data_version(hctx, op.key, cts, w, dummy_found, dummy_cts, val);
      if (r < 0) return r;
      const uint64_t item_bytes = 16 + val.length();
      if (!reply.versions.empty() && total_bytes + item_bytes > kMaxScanBytes) {
        stopped = true;
        break;
      }
      total_bytes += item_bytes;
      VersionEntry ve;
      ve.commit_ts = cts;
      ve.write_type = w.write_type;
      ve.value = std::move(val);
      reply.versions.push_back(std::move(ve));
      start_after = wk;
      last_seen_cts = cts;
    }
  }
  if (stopped) {
    reply.truncated = true;
    reply.next_until_ts = (last_seen_cts > 0) ? (last_seen_cts - 1) : 0;
  }
  reply.status = STATUS_OK;
  reply.encode(*out);
  return 0;
}

} // anonymous namespace

CLS_INIT(percolator)
{
  CLS_LOG(10, "Loaded percolator OSD class (Multi-RADOS Percolator ACID transactions)");

  cls_handle_t h_class;
  cls_method_handle_t h_sync_max_ts;
  cls_method_handle_t h_prewrite;
  cls_method_handle_t h_commit;
  cls_method_handle_t h_rollback;
  cls_method_handle_t h_get;
  cls_method_handle_t h_scan;
  cls_method_handle_t h_check_txn_status;
  cls_method_handle_t h_check_secondary_locks;
  cls_method_handle_t h_resolve_lock;
  cls_method_handle_t h_gc;
  cls_method_handle_t h_get_lock;
  cls_method_handle_t h_txn_values;
  cls_method_handle_t h_log_read;
  cls_method_handle_t h_scan_locks;
  cls_method_handle_t h_gc_object;
  cls_method_handle_t h_gc_object_check;
  cls_method_handle_t h_remove_if_empty;
  cls_method_handle_t h_list_keys;
  cls_method_handle_t h_get_versions;

  cls_register(ClassId::name, &h_class);
  ClassRegistrar<ClassId> cls(h_class);

  cls.register_cxx_method(method::sync_max_ts, cls_percolator_sync_max_ts, &h_sync_max_ts);
  cls.register_cxx_method(method::prewrite, cls_percolator_prewrite, &h_prewrite);
  cls.register_cxx_method(method::commit, cls_percolator_commit, &h_commit);
  cls.register_cxx_method(method::rollback, cls_percolator_rollback, &h_rollback);
  cls.register_cxx_method(method::get, cls_percolator_get, &h_get);
  cls.register_cxx_method(method::scan, cls_percolator_scan, &h_scan);
  cls.register_cxx_method(method::check_txn_status, cls_percolator_check_txn_status, &h_check_txn_status);
  cls.register_cxx_method(method::check_secondary_locks, cls_percolator_check_secondary_locks, &h_check_secondary_locks);
  cls.register_cxx_method(method::resolve_lock, cls_percolator_resolve_lock, &h_resolve_lock);
  cls.register_cxx_method(method::gc, cls_percolator_gc, &h_gc);
  cls.register_cxx_method(method::get_lock, cls_percolator_get_lock, &h_get_lock);
  cls.register_cxx_method(method::txn_values, cls_percolator_txn_values, &h_txn_values);
  cls.register_cxx_method(method::log_read, cls_percolator_log_read, &h_log_read);
  cls.register_cxx_method(method::scan_locks, cls_percolator_scan_locks, &h_scan_locks);
  cls.register_cxx_method(method::gc_object, cls_percolator_gc_object, &h_gc_object);
  cls.register_cxx_method(method::gc_object_check, cls_percolator_gc_object_check,
                          &h_gc_object_check);
  cls.register_cxx_method(method::remove_if_empty, cls_percolator_remove_if_empty, &h_remove_if_empty);
  cls.register_cxx_method(method::list_keys, cls_percolator_list_keys, &h_list_keys);
  cls.register_cxx_method(method::get_versions, cls_percolator_get_versions, &h_get_versions);
}
