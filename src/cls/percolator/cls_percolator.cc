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
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "objclass/objclass.h"
#include "osd/osd_types.h"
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
const std::string kGcSafePointKey = "G:safe_point";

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
  const bool ok = wire::decode_envelope(it, 1, [&](uint8_t, bufferlist::const_iterator& b) {
    return wire::get_u64(b, out_safe_point);
  });
  return ok ? 0 : -EIO;
}

int write_gc_safe_point(cls_method_context_t hctx, uint64_t safe_point) {
  bufferlist bl;
  wire::encode_envelope(bl, 1, 1, [&](bufferlist& b) {
    wire::put_u64(b, safe_point);
  });
  return cls_cxx_map_set_val(hctx, kGcSafePointKey, &bl);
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
          mut.lock_type != LOCK_ONLY) {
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
              found_ww_conflict = true;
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

  // Idempotent retry handling (NEVER overwrites live locks or re-locks committed keys):
  if (own_committed_count == op.mutations.size() && own_commit_ts > 0) {
    reply.status = op.try_one_pc ? STATUS_ONE_PC_COMMITTED : STATUS_ALREADY_COMMITTED;
    reply.one_pc_commit_ts = own_commit_ts;
    reply.min_commit_ts = own_commit_ts;
    reply.encode(*out);
    return 0;
  }
  if (own_committed_count > 0) {
    // Partial committed state (e.g., resolve_lock committed one key on this object):
    // refuse to write new locks or a second 1PC commit.
    reply.status = STATUS_ALREADY_COMMITTED;
    reply.one_pc_commit_ts = own_commit_ts;
    reply.min_commit_ts = own_commit_ts;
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
    reply.encode(*out);
    return 0;
  }
  if (own_locked_count > 0) {
    // Caller retried with a different mutation set on an already-locked txn.
    return -EINVAL;
  }

  // Phase B: Compute min_commit_ts from Concurrency Manager max_ts for Async Commit / 1PC.
  const uint64_t calc_min_ts =
      std::max({op.min_commit_ts, sat_inc(op.start_ts), sat_inc(cur_max)});
  bool do_async = op.use_async_commit;
  bool do_1pc = op.try_one_pc;

  // Unconditional PG peering-interval max_ts guard: if Concurrency Manager has not been
  // explicitly synced from TSO in the current PG interval, fall back safely to 2PC.
  if ((do_async || do_1pc) && !cm_synced) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // Enforce max_commit_ts TSO clock bound (External Consistency invariant).
  if ((do_async || do_1pc) &&
      (op.max_commit_ts == 0 || calc_min_ts >= kMaxSafeTs || calc_min_ts > op.max_commit_ts)) {
    do_async = false;
    do_1pc = false;
    reply.fell_back_2pc = true;
  }

  // Phase C: Apply 1PC direct commit OR write locks + data.
  if (do_1pc) {
    const uint64_t commit_ts = calc_min_ts;
    for (const auto& mut : op.mutations) {
      bool overlap = false;
      WriteRecord existing;
      bool has_existing = false;
      int r = read_write_at(hctx, mut.key, commit_ts, existing, has_existing);
      if (r < 0) return r;
      if (has_existing && existing.write_type == WRITE_ROLLBACK) {
        overlap = true;
      }

      WriteRecord w;
      if (mut.lock_type == LOCK_ONLY) {
        w.write_type = WRITE_LOCK;
      } else if (mut.lock_type == LOCK_DELETE) {
        w.write_type = WRITE_DELETE;
      } else {
        w.write_type = WRITE_PUT;
        if (mut.value.length() <= kShortValueLimit) {
          w.has_short_value = true;
          w.short_value = mut.value;
        } else {
          w.has_short_value = false;
          bufferlist vcopy = mut.value;
          r = cls_cxx_map_set_val(hctx, data_omap_key(mut.key, op.start_ts), &vcopy);
          if (r < 0) return r;
        }
      }
      w.start_ts = op.start_ts;
      w.overlapped_rollback = overlap;
      r = put_write_at(hctx, mut.key, commit_ts, w);
      if (r < 0) return r;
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
      do_async ? calc_min_ts : std::max(op.min_commit_ts, sat_inc(op.start_ts));
  for (const auto& mut : op.mutations) {
    LockRecord lk;
    lk.primary = op.primary;
    lk.start_ts = op.start_ts;
    lk.ttl_ms = clamped_ttl_ms;
    lk.created_ms = now_ms;
    lk.created_tso_ms = prewrite_origin_tso_ms;
    lk.lock_type = mut.lock_type;
    lk.min_commit_ts = effective_min_ts;
    lk.use_async_commit = do_async;
    if (do_async && !op.secondaries.empty() &&
        mut.key == op.primary.key && local_oid == op.primary.oid) {
      lk.secondaries = op.secondaries;
    }
    if (mut.lock_type == LOCK_PUT) {
      if (mut.value.length() <= kShortValueLimit) {
        lk.has_short_value = true;
        lk.short_value = mut.value;
      } else {
        lk.has_short_value = false;
        bufferlist vcopy = mut.value;
        int dr = cls_cxx_map_set_val(hctx, data_omap_key(mut.key, op.start_ts), &vcopy);
        if (dr < 0) return dr;
      }
    }
    int lr = write_lock(hctx, mut.key, lk);
    if (lr < 0) return lr;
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
  for (const auto& k : op.keys) {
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

  // Unconditionally update Concurrency Manager max_ts BEFORE checking locks/versions
  // (never flips synced_interval).
  cm_update_max_ts(hctx, op.read_ts);

  GetReply reply;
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

  cm_update_max_ts(hctx, op.read_ts);

  ScanReply reply;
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
      uint8_t rb_st = STATUS_OK;
      uint64_t ex_cts = 0;
      r = do_rollback_key(hctx, op.key, op.start_ts, rb_st, ex_cts);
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
    int r = do_commit_key(hctx, op.key, op.start_ts, op.commit_ts, reply.status, cts);
    if (r < 0) return r;
    reply.existing_commit_ts = cts;
  } else {
    uint64_t ex_cts = 0;
    int r = do_rollback_key(hctx, op.key, op.start_ts, reply.status, ex_cts);
    if (r < 0) return r;
    reply.existing_commit_ts = ex_cts;
  }
  reply.encode(*out);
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

  GcReply reply;

  // Never GC versions while an active lock with start_ts <= safe_point exists on this key.
  LockRecord lk;
  bool has_lk = false;
  int r = read_lock(hctx, op.key, lk, has_lk);
  if (r < 0) return r;
  if (has_lk && lk.start_ts <= op.safe_point) {
    reply.encode(*out);
    return 0;
  }

  // Check if any write record exists strictly above safe_point (so we know whether K:<key>
  // can be pruned when all versions at/below safe_point are deleted).
  bool has_write_above_safe = false;
  r = visit_writes_desc(
      hctx, op.key, "",
      [&](uint64_t cts, const WriteRecord&) -> bool {
        if (cts > op.safe_point) {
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
  r = read_write_at(hctx, op.key, op.safe_point, exact, has_exact);
  if (r < 0) return r;
  if (has_exact) {
    handle_entry(op.safe_point, exact);
  }

  r = visit_writes_desc(
      hctx, op.key, write_omap_key(op.key, op.safe_point),
      [&](uint64_t cts, const WriteRecord& w) -> bool {
        if (cts >= op.safe_point) return true;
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

  if (!to_remove.empty()) {
    // From here on a transaction with start_ts <= safe_point may have lost its
    // commit or rollback record on this object.
    uint64_t prev_safe_point = 0;
    r = read_gc_safe_point(hctx, prev_safe_point);
    if (r < 0) return r;
    if (op.safe_point > prev_safe_point) {
      r = write_gc_safe_point(hctx, op.safe_point);
      if (r < 0) return r;
    }
  }

  for (const auto& [cts, w] : to_remove) {
    int dr = cls_cxx_map_remove_key(hctx, write_omap_key(op.key, cts));
    if (dr == 0) reply.removed_writes++;
    if (w.write_type == WRITE_PUT && !w.has_short_value) {
      int ddr = cls_cxx_map_remove_key(hctx, data_omap_key(op.key, w.start_ts));
      if (ddr == 0) reply.removed_data++;
    }
  }

  // Prune K:<key> directory marker when this batch removed the last remaining
  // version(s) and no newer writes or locks remain (avoids no-op OMAP mutation
  // on already-empty keys).
  if (reply.removed_writes > 0 && !hit_limit && !has_write_above_safe &&
      !kept_live_put && !has_terminal_delete && !has_lk) {
    (void)cls_cxx_map_remove_key(hctx, dir_omap_key(op.key));
  } else if (removed_delete_cts != 0) {
    // The key stays listed (newer records or a lock remain). If the DELETE that
    // was just collected was its newest data version, it has none left.
    DirMarker dm;
    bool listed = false;
    r = read_dir_marker(hctx, op.key, dm, listed);
    if (r < 0) return r;
    if (listed && dm.known && dm.latest_data_cts == removed_delete_cts) {
      r = write_dir_marker(hctx, op.key, 0);
      if (r < 0) return r;
    }
  }

  reply.has_more = hit_limit;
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
      (!op.cursor.empty() && op.cursor.rfind("L:", 0) != 0)) {
    return -EINVAL;
  }
  const uint32_t max_items = std::max<uint32_t>(1, std::min<uint32_t>(op.max_items, kMaxScanItems));

  // Like a snapshot read at max_start_ts: once this has run, no Async Commit or
  // 1PC transaction can commit on this object at or below it, so a lock that
  // shows up later cannot belong to a transaction committed below the safe
  // point the caller is about to collect at.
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
      LockRecord lk;
      if (!wire::decode_full(bl, lk)) {
        return -EIO;
      }
      if (lk.start_ts > op.max_start_ts) continue;
      std::string raw_k = lk_key.substr(11);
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
  cls_method_handle_t h_scan_locks;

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
  cls.register_cxx_method(method::scan_locks, cls_percolator_scan_locks, &h_scan_locks);
}
