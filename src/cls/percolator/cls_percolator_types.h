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

#ifndef CEPH_CLS_PERCOLATOR_TYPES_H
#define CEPH_CLS_PERCOLATOR_TYPES_H

#include <cstdint>
#include <cstring>
#include <map>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/rados/cls_traits.hpp"

namespace cls::percolator {

// Hard protocol bounds preventing unbounded OSD/client allocations on untrusted input.
inline constexpr uint32_t kMaxMutationsPerOp = 4096;
inline constexpr uint32_t kMaxSecondariesPerTxn = 4096;
inline constexpr uint32_t kMaxScanItems = 4096;
inline constexpr uint64_t kMaxScanBytes = 16ULL * 1024ULL * 1024ULL; // 16 MiB
inline constexpr uint32_t kMaxScanOmapSteps = 4096;
inline constexpr uint32_t kMaxWriteChainScan = 65536;
inline constexpr uint32_t kMaxKeyLen = 65536;
// A lock cursor is the OMAP key of a lock entry: "L:" + 8 hex digits + ":" + key.
inline constexpr uint32_t kMaxLockCursorLen = kMaxKeyLen + 16;
inline constexpr uint32_t kMaxValueLen = 16U * 1024U * 1024U; // 16 MiB
inline constexpr uint64_t kMaxLockTtlMs = 3600000ULL;         // 1 hour
// How far the OSD wall clock may disagree with TSO time about the age of a lock:
// a lock whose owner died is rolled back at most this long after its TTL.
inline constexpr uint64_t kLockTtlClockSkewMs = 1000;
// Upper bound for valid timestamps (leaves headroom for +1 arithmetic and matches
// librados-tso's signed-64-bit-safe hybrid timestamp range).
inline constexpr uint64_t kMaxSafeTs = (1ULL << 62);

enum LockType : uint8_t {
  LOCK_NONE = 0,
  LOCK_PUT = 1,
  LOCK_DELETE = 2,
  LOCK_ONLY = 3,
  // Prewrite mutation only, never stored: atomic add of a signed 64-bit delta
  // (PrewriteMutation::value is exactly 8 bytes, little-endian two's
  // complement). The OSD turns it into an ordinary LOCK_PUT (or 1PC PUT) of
  // base + delta, where base is the key's newest data version (0 if missing or
  // deleted), and skips the write-write conflict check for the key. See
  // doc/dev/percolator.rst, "Atomic add". OSDs without it reject it (-EINVAL).
  LOCK_ADD = 4,
  // Prewrite mutation only, never stored: append k entries to a sequence log
  // (PrewriteMutation::key is the sequence key; seq_prefix, seq_trim_key and
  // seq_entries say the rest). The OSD numbers the entries n0+1 .. n0+k, where
  // n0 is the sequence key's newest value (an 8-byte counter, 0 if missing),
  // and writes the sequence key as a PUT of n0+k plus one PUT per entry key
  // seq_entry_key(seq_prefix, n), all locked as one group (see SeqRole). Like
  // LOCK_ADD it skips the write-write conflict check of the sequence key.
  // Sent only in a struct_v 2 PrewriteMutation, which OSDs without it fail
  // to decode (-EINVAL). See doc/dev/percolator.rst, "Sequence log".
  LOCK_SEQ_APPEND = 5,
};

// The part a stored lock plays in a sequence-log group (LockRecord::seq_role).
// A group is the sequence key's lock (SEQ_HEAD, naming its entries by
// seq_prefix, seq_first and seq_count) and one lock per entry key (SEQ_ENTRY,
// naming the sequence key in seq_ref), all of one transaction. Commit,
// rollback and lock resolution act on the whole group in one class call.
enum SeqRole : uint8_t {
  SEQ_NONE = 0,
  SEQ_HEAD = 1,
  SEQ_ENTRY = 2,
};

// Entries one SEQ_APPEND mutation may carry.
inline constexpr uint32_t kMaxSeqAppend = 256;

// Entry key of sequence number n: the prefix and n as 16 lowercase hex
// digits, so entry keys sort by number.
inline std::string seq_entry_key(const std::string& prefix, uint64_t n) {
  static const char* hex = "0123456789abcdef";
  std::string out = prefix;
  out.resize(prefix.size() + 16);
  for (int i = 15; i >= 0; --i) {
    out[prefix.size() + i] = hex[n & 0xf];
    n >>= 4;
  }
  return out;
}

// The number of entry key `key` under `prefix`; false if it is not one.
inline bool parse_seq_entry_key(const std::string& prefix, const std::string& key,
                                uint64_t& out_n) {
  if (key.size() != prefix.size() + 16 || key.compare(0, prefix.size(), prefix) != 0) {
    return false;
  }
  uint64_t n = 0;
  for (size_t i = prefix.size(); i < key.size(); ++i) {
    const char c = key[i];
    uint64_t d = 0;
    if (c >= '0' && c <= '9') d = c - '0';
    else if (c >= 'a' && c <= 'f') d = 10 + (c - 'a');
    else return false;
    n = (n << 4) | d;
  }
  out_n = n;
  return true;
}

inline constexpr size_t kAddValueLen = 8;
// At most this many ADD results ride in a prewrite reply (see PrewriteReply).
inline constexpr size_t kMaxInlineAddResults = 3;

inline int64_t decode_add_value(const ceph::bufferlist& bl) {
  uint8_t b[kAddValueLen];
  bl.begin().copy(kAddValueLen, reinterpret_cast<char*>(b));
  uint64_t u = 0;
  for (size_t i = 0; i < kAddValueLen; ++i) u |= static_cast<uint64_t>(b[i]) << (8 * i);
  return static_cast<int64_t>(u);
}

inline ceph::bufferlist encode_add_value(int64_t v) {
  const uint64_t u = static_cast<uint64_t>(v);
  char b[kAddValueLen];
  for (size_t i = 0; i < kAddValueLen; ++i) b[i] = static_cast<char>((u >> (8 * i)) & 0xff);
  ceph::bufferlist bl;
  bl.append(b, kAddValueLen);
  return bl;
}

// Vector ADD: the value is n consecutive 8-byte elements, 1 <= n <=
// kMaxAddElems; element i of the delta is added to element i of the base.
inline constexpr size_t kMaxAddElems = 32;

inline bool add_value_len_ok(size_t len) {
  return len >= kAddValueLen && len <= kAddValueLen * kMaxAddElems &&
         len % kAddValueLen == 0;
}

// Caller checks add_value_len_ok(bl.length()) (or a multiple of 8) first.
inline std::vector<int64_t> decode_add_vec(const ceph::bufferlist& bl) {
  std::vector<int64_t> out;
  const size_t n = bl.length() / kAddValueLen;
  out.reserve(n);
  auto it = bl.begin();
  for (size_t e = 0; e < n; ++e) {
    uint8_t b[kAddValueLen];
    it.copy(kAddValueLen, reinterpret_cast<char*>(b));
    uint64_t u = 0;
    for (size_t i = 0; i < kAddValueLen; ++i) u |= static_cast<uint64_t>(b[i]) << (8 * i);
    out.push_back(static_cast<int64_t>(u));
  }
  return out;
}

inline ceph::bufferlist encode_add_vec(const std::vector<int64_t>& v) {
  ceph::bufferlist bl;
  for (int64_t x : v) bl.append(encode_add_value(x));
  return bl;
}

enum WriteType : uint8_t {
  WRITE_NONE = 0,
  WRITE_PUT = 1,
  WRITE_DELETE = 2,
  WRITE_ROLLBACK = 3,
  WRITE_LOCK = 4,
};

enum AssertMode : uint8_t {
  ASSERT_NONE = 0,
  ASSERT_NOT_EXISTS = 1,
  ASSERT_EXISTS = 2,
};

enum Status : uint8_t {
  STATUS_OK = 0,
  STATUS_LOCKED = 1,
  STATUS_WRITE_CONFLICT = 2,
  STATUS_ALREADY_EXISTS = 3,
  STATUS_NOT_EXISTS = 4,
  STATUS_ROLLBACK_EXISTS = 5,
  STATUS_ONE_PC_COMMITTED = 6,
  STATUS_ALREADY_COMMITTED = 7,
  STATUS_ROLLED_BACK = 8,
  STATUS_LOCK_NOT_FOUND = 9,
  STATUS_FOUND = 10,
  STATUS_NOT_FOUND = 11,
  STATUS_COMMITTED = 12,
  STATUS_MISSING = 13,
  STATUS_NON_ASYNC_LOCK = 14,
  STATUS_EPOCH_MISMATCH = 15,
  STATUS_COMMIT_TS_EXPIRED = 16,
  // Neither a lock nor a commit/rollback record exists for the transaction,
  // and MVCC GC has already collected records at or above its start_ts on
  // this object, so whether it committed can no longer be told from here.
  // The caller must not treat this as "rolled back".
  STATUS_TXN_PRUNED = 17,
  // The timestamp of a read (get / scan) or of a prewriting transaction is
  // older than osd_percolator_max_txn_age by the OSD's clock. MVCC GC may
  // already have collected what it would need to see, so it is refused; the
  // transaction has to start over with a fresh timestamp. Nothing was changed.
  // For a prewrite it is returned only when the transaction left no trace of
  // its own (lock, commit or rollback record) on the op's keys and start_ts
  // is above the object's GC safe point: a definite abort. (A prewrite with
  // a trace gets its idempotent answer instead.)
  STATUS_TXN_TOO_OLD = 18,
  // Decided by this object's own GC safe point (G:safe_point): a read below
  // it, or a prewrite (without a trace of its own) at or below it, or older
  // than the removal horizon, or whose own-record walk gave up. For a
  // prewrite GC may have collected the transaction's own records, so its
  // outcome is unknown, not aborted. Nothing was changed.
  STATUS_BELOW_GC_SAFE_POINT = 19,
  // gc_object: the safe point is too recent to be collected at (see
  // osd_percolator_gc_safety_margin). Nothing was changed.
  STATUS_SAFE_POINT_TOO_RECENT = 20,
  // gc_object / remove_if_empty: the object carries no Percolator state
  // (no directory entry, lock or GC safe point). It is left alone.
  STATUS_NOT_PERCOLATOR = 21,
  // remove_if_empty: the object still holds Percolator records.
  STATUS_NOT_EMPTY = 22,
  // remove_if_empty: the object holds something besides Percolator records
  // (data, an OMAP header, xattrs or other OMAP keys).
  STATUS_FOREIGN_CONTENT = 23,
  // remove_if_empty: the object is empty, but GC removed records from it too
  // recently (see kRemovalHorizonMs); it is kept for now.
  STATUS_EMPTY_TOO_RECENT = 24,
  // prewrite: an ADD key's newest data version is not exactly 8 bytes, so it
  // is not a counter. conflict_key names it. Nothing was changed.
  STATUS_ADD_BAD_BASE = 25,
  // prewrite: base + delta of an ADD key overflows int64. conflict_key names
  // it. Nothing was changed.
  STATUS_ADD_OVERFLOW = 26,
  // prewrite with try_one_pc and refuse_one_pc_bound: the commit_ts this
  // object would give the transaction is above its max_commit_ts (and that is
  // the only reason not to commit in 1PC). Nothing was changed; the client
  // reserves a new max_commit_ts window and sends the prewrite again.
  STATUS_ONE_PC_BOUND = 27,
};

// Removal horizon (H). A client answers "not found" for an object that does
// not exist only at a snapshot younger than H (and younger than its own
// osd_percolator_max_txn_age); older snapshots get -ESTALE. remove_if_empty
// removes an object only once its GC safe point (the newest safe point at
// which GC removed anything from it) is older than H + A on the OSD's clock,
// A = kRemovalClockAllowanceMs. Every snapshot that could still see something in the object is older
// than that safe point, so the client refuses it, whatever either side's
// configuration says, as long as client and OSD clocks disagree by less than
// the allowance. osd_percolator_debug_removal_horizon (tests only) overrides
// both on the OSD and H on the client.
inline constexpr uint64_t kRemovalHorizonMs = 24ULL * 3600 * 1000;
inline constexpr uint64_t kRemovalClockAllowanceMs = 3600ULL * 1000;

// Self-contained, versioned, explicit little-endian wire codec using only public
// ceph::bufferlist APIs (zero dependency on internal include/encoding.h or libceph-common).
namespace wire {

inline void put_u8(ceph::bufferlist& bl, uint8_t v) {
  bl.append(reinterpret_cast<const char*>(&v), 1);
}

inline void put_bool(ceph::bufferlist& bl, bool v) {
  put_u8(bl, v ? 1U : 0U);
}

inline void put_u32(ceph::bufferlist& bl, uint32_t v) {
  uint8_t b[4] = {
      static_cast<uint8_t>(v & 0xFFU),
      static_cast<uint8_t>((v >> 8) & 0xFFU),
      static_cast<uint8_t>((v >> 16) & 0xFFU),
      static_cast<uint8_t>((v >> 24) & 0xFFU),
  };
  bl.append(reinterpret_cast<const char*>(b), 4);
}

inline void put_u64(ceph::bufferlist& bl, uint64_t v) {
  uint8_t b[8] = {
      static_cast<uint8_t>(v & 0xFFULL),
      static_cast<uint8_t>((v >> 8) & 0xFFULL),
      static_cast<uint8_t>((v >> 16) & 0xFFULL),
      static_cast<uint8_t>((v >> 24) & 0xFFULL),
      static_cast<uint8_t>((v >> 32) & 0xFFULL),
      static_cast<uint8_t>((v >> 40) & 0xFFULL),
      static_cast<uint8_t>((v >> 48) & 0xFFULL),
      static_cast<uint8_t>((v >> 56) & 0xFFULL),
  };
  bl.append(reinterpret_cast<const char*>(b), 8);
}

inline void put_str(ceph::bufferlist& bl, const std::string& s) {
  put_u32(bl, static_cast<uint32_t>(s.size()));
  if (!s.empty()) {
    bl.append(s.data(), static_cast<unsigned>(s.size()));
  }
}

inline void put_bl(ceph::bufferlist& bl, const ceph::bufferlist& payload) {
  put_u32(bl, static_cast<uint32_t>(payload.length()));
  if (payload.length() > 0) {
    bl.append(payload);
  }
}

inline bool get_u8(ceph::bufferlist::const_iterator& it, uint8_t& out) {
  if (it.get_remaining() < 1) return false;
  it.copy(1, reinterpret_cast<char*>(&out));
  return true;
}

inline bool get_bool(ceph::bufferlist::const_iterator& it, bool& out) {
  uint8_t b = 0;
  if (!get_u8(it, b)) return false;
  out = (b != 0);
  return true;
}

inline bool get_u32(ceph::bufferlist::const_iterator& it, uint32_t& out) {
  if (it.get_remaining() < 4) return false;
  uint8_t b[4];
  it.copy(4, reinterpret_cast<char*>(b));
  out = static_cast<uint32_t>(b[0]) |
        (static_cast<uint32_t>(b[1]) << 8) |
        (static_cast<uint32_t>(b[2]) << 16) |
        (static_cast<uint32_t>(b[3]) << 24);
  return true;
}

inline bool get_u64(ceph::bufferlist::const_iterator& it, uint64_t& out) {
  if (it.get_remaining() < 8) return false;
  uint8_t b[8];
  it.copy(8, reinterpret_cast<char*>(b));
  out = static_cast<uint64_t>(b[0]) |
        (static_cast<uint64_t>(b[1]) << 8) |
        (static_cast<uint64_t>(b[2]) << 16) |
        (static_cast<uint64_t>(b[3]) << 24) |
        (static_cast<uint64_t>(b[4]) << 32) |
        (static_cast<uint64_t>(b[5]) << 40) |
        (static_cast<uint64_t>(b[6]) << 48) |
        (static_cast<uint64_t>(b[7]) << 56);
  return true;
}

inline bool get_str(ceph::bufferlist::const_iterator& it, std::string& out,
                    uint32_t max_len = kMaxKeyLen) {
  uint32_t len = 0;
  if (!get_u32(it, len) || len > max_len || it.get_remaining() < len) {
    return false;
  }
  out.clear();
  if (len > 0) {
    it.copy(len, out);
  }
  return true;
}

inline bool get_bl(ceph::bufferlist::const_iterator& it, ceph::bufferlist& out,
                   uint32_t max_len = kMaxValueLen) {
  uint32_t len = 0;
  if (!get_u32(it, len) || len > max_len || it.get_remaining() < len) {
    return false;
  }
  out.clear();
  if (len > 0) {
    it.copy(len, out);
  }
  return true;
}

// Versioned envelope: [struct_v:1][struct_compat:1][body_len:4][body...]
template <typename Fn>
inline void encode_envelope(ceph::bufferlist& out, uint8_t v, uint8_t compat, Fn&& fn) {
  ceph::bufferlist body;
  fn(body);
  put_u8(out, v);
  put_u8(out, compat);
  put_u32(out, static_cast<uint32_t>(body.length()));
  out.append(body);
}

template <typename Fn>
inline bool decode_envelope(ceph::bufferlist::const_iterator& it, uint8_t max_supported_v,
                            Fn&& fn) {
  uint8_t struct_v = 0;
  uint8_t struct_compat = 0;
  uint32_t body_len = 0;
  if (!get_u8(it, struct_v) || !get_u8(it, struct_compat) || !get_u32(it, body_len)) {
    return false;
  }
  if (struct_v == 0 || struct_compat == 0 || struct_compat > max_supported_v ||
      it.get_remaining() < body_len) {
    return false;
  }
  ceph::bufferlist body;
  if (body_len > 0) {
    it.copy(body_len, body);
  }
  auto bit = body.cbegin();
  return fn(struct_v, bit);
}

template <typename T>
inline bool decode_full(const ceph::bufferlist& bl, T& out) {
  auto it = bl.cbegin();
  return out.decode(it) && it.end();
}

} // namespace wire

struct KeyRef {
  std::string pool;
  std::string oid;
  std::string key;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, pool);
      wire::put_str(b, oid);
      wire::put_str(b, key);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, pool) && wire::get_str(b, oid) && wire::get_str(b, key);
    });
  }
};

struct LockRecord {
  KeyRef primary;
  uint64_t start_ts = 0;
  uint64_t ttl_ms = 3000;
  uint64_t created_ms = 0;
  uint64_t created_tso_ms = 0; // TSO physical ms sampled at prewrite time
  uint8_t lock_type = LOCK_NONE;
  uint64_t min_commit_ts = 0;
  bool use_async_commit = false;
  std::vector<KeyRef> secondaries;
  bool has_short_value = false;
  ceph::bufferlist short_value;
  // struct_v 2 (compat 2), stored only for sequence-log group locks, so code
  // that does not know groups fails to decode them (-EIO) instead of
  // resolving one lock of a group alone. Never sent to clients: the reply
  // forms below drop them.
  uint8_t seq_role = SEQ_NONE;
  uint64_t seq_first = 0;      // SEQ_HEAD: first entry number of the group
  uint32_t seq_count = 0;      // SEQ_HEAD: number of entries
  std::string seq_prefix;      // SEQ_HEAD: entry key prefix
  std::string seq_ref;         // SEQ_ENTRY: the sequence key

  // For get_lock: keeps the secondaries (needed for Async Commit recovery)
  // but never leaks the uncommitted short_value payload.
  LockRecord without_value() const {
    LockRecord out;
    out.primary = primary;
    out.start_ts = start_ts;
    out.ttl_ms = ttl_ms;
    out.created_ms = created_ms;
    out.created_tso_ms = created_tso_ms;
    out.lock_type = lock_type;
    out.min_commit_ts = min_commit_ts;
    out.use_async_commit = use_async_commit;
    out.secondaries = secondaries;
    out.has_short_value = false;
    return out;
  }

  // Minimal conflict metadata for Get/Scan/Prewrite STATUS_LOCKED replies:
  // strips BOTH short_value and secondaries to avoid network amplification.
  LockRecord for_conflict_reply() const {
    LockRecord out;
    out.primary = primary;
    out.start_ts = start_ts;
    out.ttl_ms = ttl_ms;
    out.created_ms = created_ms;
    out.created_tso_ms = created_tso_ms;
    out.lock_type = lock_type;
    out.min_commit_ts = min_commit_ts;
    out.use_async_commit = use_async_commit;
    out.has_short_value = false;
    return out;
  }

  void encode(ceph::bufferlist& bl) const {
    const uint8_t v = (seq_role != SEQ_NONE) ? 2 : 1;
    wire::encode_envelope(bl, v, v, [&](ceph::bufferlist& b) {
      primary.encode(b);
      wire::put_u64(b, start_ts);
      wire::put_u64(b, ttl_ms);
      wire::put_u64(b, created_ms);
      wire::put_u64(b, created_tso_ms);
      wire::put_u8(b, lock_type);
      wire::put_u64(b, min_commit_ts);
      wire::put_bool(b, use_async_commit);
      wire::put_u32(b, static_cast<uint32_t>(secondaries.size()));
      for (const auto& s : secondaries) s.encode(b);
      wire::put_bool(b, has_short_value);
      wire::put_bl(b, short_value);
      if (v >= 2) {
        wire::put_u8(b, seq_role);
        wire::put_u64(b, seq_first);
        wire::put_u32(b, seq_count);
        wire::put_str(b, seq_prefix);
        wire::put_str(b, seq_ref);
      }
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      seq_role = SEQ_NONE;
      seq_first = 0;
      seq_count = 0;
      seq_prefix.clear();
      seq_ref.clear();
      uint32_t nsec = 0;
      if (!primary.decode(b) ||
          !wire::get_u64(b, start_ts) ||
          !wire::get_u64(b, ttl_ms) ||
          !wire::get_u64(b, created_ms) ||
          !wire::get_u64(b, created_tso_ms) ||
          !wire::get_u8(b, lock_type) ||
          !wire::get_u64(b, min_commit_ts) ||
          !wire::get_bool(b, use_async_commit) ||
          !wire::get_u32(b, nsec) ||
          nsec > kMaxSecondariesPerTxn) {
        return false;
      }
      secondaries.resize(nsec);
      for (uint32_t i = 0; i < nsec; ++i) {
        if (!secondaries[i].decode(b)) return false;
      }
      if (!wire::get_bool(b, has_short_value) || !wire::get_bl(b, short_value)) return false;
      if (v >= 2) {
        if (!wire::get_u8(b, seq_role) || seq_role > SEQ_ENTRY ||
            !wire::get_u64(b, seq_first) || !wire::get_u32(b, seq_count) ||
            seq_count > kMaxSeqAppend ||
            !wire::get_str(b, seq_prefix) || !wire::get_str(b, seq_ref)) {
          return false;
        }
      }
      return true;
    });
  }
};

// Sequence-log registry record, OMAP key "R:" + sequence key: the layout the
// first appending prewrite named. Not versioned (MVCC): it survives the
// rollback of that append, is removed by GC once the sequence key has no
// directory entry and no lock left, and goes with the object.
struct SeqRegistry {
  std::string prefix;
  std::string trim_key; // empty: the log has no trim key

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, prefix);
      wire::put_str(b, trim_key);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, prefix) && wire::get_str(b, trim_key);
    });
  }
};

struct WriteRecord {
  uint8_t write_type = WRITE_NONE;
  uint64_t start_ts = 0;
  bool overlapped_rollback = false;
  bool has_short_value = false;
  ceph::bufferlist short_value;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, write_type);
      wire::put_u64(b, start_ts);
      wire::put_bool(b, overlapped_rollback);
      wire::put_bool(b, has_short_value);
      wire::put_bl(b, short_value);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, write_type) &&
             wire::get_u64(b, start_ts) &&
             wire::get_bool(b, overlapped_rollback) &&
             wire::get_bool(b, has_short_value) &&
             wire::get_bl(b, short_value);
    });
  }
};

// ---- RPC 1: sync_max_ts (Concurrency Manager & PG peering-interval sync) ----
struct SyncMaxTsOp {
  uint64_t new_max_ts = 0;
  uint32_t expected_pg_seed = 0;
  uint32_t expected_interval = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, new_max_ts);
      wire::put_u32(b, expected_pg_seed);
      wire::put_u32(b, expected_interval);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u64(b, new_max_ts) &&
             wire::get_u32(b, expected_pg_seed) &&
             wire::get_u32(b, expected_interval);
    });
  }
};

struct SyncMaxTsReply {
  uint64_t current_max_ts = 0;
  uint8_t status = STATUS_OK;
  uint32_t pg_seed = 0;
  uint32_t interval = 0;
  bool synced = false;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, current_max_ts);
      wire::put_u8(b, status);
      wire::put_u32(b, pg_seed);
      wire::put_u32(b, interval);
      wire::put_bool(b, synced);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u64(b, current_max_ts) &&
             wire::get_u8(b, status) &&
             wire::get_u32(b, pg_seed) &&
             wire::get_u32(b, interval) &&
             wire::get_bool(b, synced);
    });
  }
};

// ---- RPC 2: prewrite (2PC, TiKV Async Commit, and 1PC) ----
struct PrewriteMutation {
  std::string key;
  uint8_t lock_type = LOCK_PUT;
  uint8_t assert_mode = ASSERT_NONE;
  ceph::bufferlist value;
  // struct_v 2 (compat 2), LOCK_SEQ_APPEND only: the log layout and the
  // entries to append, in order.
  std::string seq_prefix;
  std::string seq_trim_key;
  std::vector<ceph::bufferlist> seq_entries;

  void encode(ceph::bufferlist& bl) const {
    const uint8_t v = (lock_type == LOCK_SEQ_APPEND) ? 2 : 1;
    wire::encode_envelope(bl, v, v, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u8(b, lock_type);
      wire::put_u8(b, assert_mode);
      wire::put_bl(b, value);
      if (v >= 2) {
        wire::put_str(b, seq_prefix);
        wire::put_str(b, seq_trim_key);
        wire::put_u32(b, static_cast<uint32_t>(seq_entries.size()));
        for (const auto& e : seq_entries) wire::put_bl(b, e);
      }
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      seq_prefix.clear();
      seq_trim_key.clear();
      seq_entries.clear();
      if (!wire::get_str(b, key) ||
          !wire::get_u8(b, lock_type) ||
          !wire::get_u8(b, assert_mode) ||
          !wire::get_bl(b, value)) {
        return false;
      }
      if (v >= 2) {
        uint32_t n = 0;
        if (!wire::get_str(b, seq_prefix) || !wire::get_str(b, seq_trim_key) ||
            !wire::get_u32(b, n) || n > kMaxSeqAppend) {
          return false;
        }
        seq_entries.resize(n);
        for (uint32_t i = 0; i < n; ++i) {
          if (!wire::get_bl(b, seq_entries[i])) return false;
        }
      }
      return true;
    });
  }
};

struct PrewriteOp {
  std::vector<PrewriteMutation> mutations;
  KeyRef primary;
  uint64_t start_ts = 0;
  uint64_t ttl_ms = 3000;
  uint64_t prewrite_ts = 0; // Optional TSO timestamp sampled at prewrite time for TTL origin
  bool use_async_commit = false;
  bool try_one_pc = false;
  uint64_t min_commit_ts = 0;
  uint64_t max_commit_ts = 0;
  std::vector<KeyRef> secondaries;
  // struct_v 2, meaningful only with try_one_pc: when the only reason not to
  // commit in 1PC is max_commit_ts (the computed commit_ts is above it, the
  // Concurrency Manager synced), answer STATUS_ONE_PC_BOUND and write nothing
  // instead of falling back to a 2PC lock; the client retries with a fresh
  // max_commit_ts window. Sent as struct_v 1 when false.
  bool refuse_one_pc_bound = false;

  void encode(ceph::bufferlist& bl) const {
    const uint8_t v = refuse_one_pc_bound ? 2 : 1;
    wire::encode_envelope(bl, v, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(mutations.size()));
      for (const auto& m : mutations) m.encode(b);
      primary.encode(b);
      wire::put_u64(b, start_ts);
      wire::put_u64(b, ttl_ms);
      wire::put_u64(b, prewrite_ts);
      wire::put_bool(b, use_async_commit);
      wire::put_bool(b, try_one_pc);
      wire::put_u64(b, min_commit_ts);
      wire::put_u64(b, max_commit_ts);
      wire::put_u32(b, static_cast<uint32_t>(secondaries.size()));
      for (const auto& s : secondaries) s.encode(b);
      if (v >= 2) wire::put_bool(b, refuse_one_pc_bound);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      refuse_one_pc_bound = false;
      uint32_t nmut = 0;
      if (!wire::get_u32(b, nmut) || nmut > kMaxMutationsPerOp) return false;
      mutations.resize(nmut);
      for (uint32_t i = 0; i < nmut; ++i) {
        if (!mutations[i].decode(b)) return false;
      }
      uint32_t nsec = 0;
      if (!primary.decode(b) ||
          !wire::get_u64(b, start_ts) ||
          !wire::get_u64(b, ttl_ms) ||
          !wire::get_u64(b, prewrite_ts) ||
          !wire::get_bool(b, use_async_commit) ||
          !wire::get_bool(b, try_one_pc) ||
          !wire::get_u64(b, min_commit_ts) ||
          !wire::get_u64(b, max_commit_ts) ||
          !wire::get_u32(b, nsec) ||
          nsec > kMaxSecondariesPerTxn) {
        return false;
      }
      secondaries.resize(nsec);
      for (uint32_t i = 0; i < nsec; ++i) {
        if (!secondaries[i].decode(b)) return false;
      }
      if (v >= 2 && !wire::get_bool(b, refuse_one_pc_bound)) return false;
      return true;
    });
  }
};

struct PrewriteReply {
  uint8_t status = STATUS_OK;
  uint64_t min_commit_ts = 0;
  uint64_t one_pc_commit_ts = 0;
  bool fell_back_2pc = false;
  std::string conflict_key;
  bool has_blocking_lock = false;
  LockRecord blocking_lock;
  uint32_t cur_pg_seed = 0;
  uint32_t cur_interval = 0;
  // struct_v 2: the result values of the op's ADD and SEQ_APPEND mutations,
  // flattened in mutation order: every element an ADD wrote (base + delta;
  // n of them for an n-element ADD) and, for a SEQ_APPEND, the first sequence
  // number it took. Sent when the reply is STATUS_OK, STATUS_ONE_PC_COMMITTED
  // or STATUS_ALREADY_COMMITTED and there are at most kMaxInlineAddResults
  // values in all; otherwise empty (read them after commit with txn_values).
  std::vector<int64_t> add_results;

  // Keep mutating (STATUS_OK) reply <= 37 bytes (+1 +8 per ADD result, at most
  // 62) so it fits inside Ceph's default osd_max_write_op_reply_len (64 bytes)
  // with zero OSD tuning.
  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 2, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, min_commit_ts);
      wire::put_u64(b, one_pc_commit_ts);
      wire::put_bool(b, fell_back_2pc);
      wire::put_str(b, conflict_key);
      wire::put_bool(b, has_blocking_lock);
      if (has_blocking_lock) {
        blocking_lock.encode(b);
      }
      wire::put_u32(b, cur_pg_seed);
      wire::put_u32(b, cur_interval);
      wire::put_u8(b, static_cast<uint8_t>(add_results.size()));
      for (int64_t v : add_results) wire::put_u64(b, static_cast<uint64_t>(v));
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      add_results.clear();
      if (!wire::get_u8(b, status) ||
          !wire::get_u64(b, min_commit_ts) ||
          !wire::get_u64(b, one_pc_commit_ts) ||
          !wire::get_bool(b, fell_back_2pc) ||
          !wire::get_str(b, conflict_key) ||
          !wire::get_bool(b, has_blocking_lock)) {
        return false;
      }
      if (has_blocking_lock) {
        if (!blocking_lock.decode(b)) return false;
      } else {
        blocking_lock = LockRecord{};
      }
      if (!wire::get_u32(b, cur_pg_seed) || !wire::get_u32(b, cur_interval)) return false;
      if (v >= 2) {
        uint8_t n = 0;
        if (!wire::get_u8(b, n) || n > kMaxInlineAddResults) return false;
        for (uint8_t i = 0; i < n; ++i) {
          uint64_t u = 0;
          if (!wire::get_u64(b, u)) return false;
          add_results.push_back(static_cast<int64_t>(u));
        }
      }
      return true;
    });
  }
};

// ---- RPC 3: commit ----
struct CommitOp {
  std::vector<std::string> keys;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(keys.size()));
      for (const auto& k : keys) wire::put_str(b, k);
      wire::put_u64(b, start_ts);
      wire::put_u64(b, commit_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t nk = 0;
      if (!wire::get_u32(b, nk) || nk > kMaxMutationsPerOp) return false;
      keys.resize(nk);
      for (uint32_t i = 0; i < nk; ++i) {
        if (!wire::get_str(b, keys[i])) return false;
      }
      return wire::get_u64(b, start_ts) && wire::get_u64(b, commit_ts);
    });
  }
};

struct CommitReply {
  uint8_t status = STATUS_OK;
  uint64_t commit_ts = 0;
  std::string failed_key;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, commit_ts);
      wire::put_str(b, failed_key);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) &&
             wire::get_u64(b, commit_ts) &&
             wire::get_str(b, failed_key);
    });
  }
};

// ---- RPC 4: rollback ----
struct RollbackOp {
  std::vector<std::string> keys;
  uint64_t start_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(keys.size()));
      for (const auto& k : keys) wire::put_str(b, k);
      wire::put_u64(b, start_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t nk = 0;
      if (!wire::get_u32(b, nk) || nk > kMaxMutationsPerOp) return false;
      keys.resize(nk);
      for (uint32_t i = 0; i < nk; ++i) {
        if (!wire::get_str(b, keys[i])) return false;
      }
      return wire::get_u64(b, start_ts);
    });
  }
};

struct RollbackReply {
  uint8_t status = STATUS_OK;
  uint64_t existing_commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, existing_commit_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) && wire::get_u64(b, existing_commit_ts);
    });
  }
};

// ---- RPC 5: get (Snapshot Isolation point read) ----
struct GetOp {
  std::string key;
  uint64_t read_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, read_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) && wire::get_u64(b, read_ts);
    });
  }
};

struct GetReply {
  uint8_t status = STATUS_NOT_FOUND;
  uint64_t commit_ts = 0;
  ceph::bufferlist value;
  LockRecord blocking_lock;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, commit_ts);
      wire::put_bl(b, value);
      blocking_lock.encode(b);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) &&
             wire::get_u64(b, commit_ts) &&
             wire::get_bl(b, value) &&
             blocking_lock.decode(b);
    });
  }
};

// ---- RPC 6: scan (Snapshot Isolation prefix scan) ----
//
// One call returns at most kMaxScanItems keys / kMaxScanBytes and examines at
// most kMaxScanOmapSteps OMAP entries in each of its two passes, so a scan is
// a sequence of calls at the same read_ts:
//  - while ScanReply::lock_cursor is non-empty the lock pre-pass has not
//    finished (no items are returned); call again with that lock_cursor;
//  - once a reply carries no lock_cursor, set locks_checked on later calls:
//    locks that appear after the first call cannot commit at or below read_ts,
//    so the pre-pass need not be repeated for every page;
//  - while ScanReply::truncated is set, call again with
//    start_after = ScanReply::resume_after.
struct ScanOp {
  std::string prefix;
  uint64_t read_ts = 0;
  uint32_t max_items = 1000;
  std::string start_after;     // v2: only return keys greater than this one
  std::string lock_cursor;     // v2: opaque, from ScanReply::lock_cursor
  bool locks_checked = false;  // v2: skip the lock pre-pass

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 2, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, prefix);
      wire::put_u64(b, read_ts);
      wire::put_u32(b, max_items);
      wire::put_str(b, start_after);
      wire::put_str(b, lock_cursor);
      wire::put_bool(b, locks_checked);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      if (!wire::get_str(b, prefix) ||
          !wire::get_u64(b, read_ts) ||
          !wire::get_u32(b, max_items)) {
        return false;
      }
      if (v < 2) {
        start_after.clear();
        lock_cursor.clear();
        locks_checked = false;
        return true;
      }
      return wire::get_str(b, start_after) &&
             wire::get_str(b, lock_cursor, kMaxLockCursorLen) &&
             wire::get_bool(b, locks_checked);
    });
  }
};

struct ScanReply {
  uint8_t status = STATUS_OK;
  std::map<std::string, ceph::bufferlist> items;
  std::string locked_key;
  LockRecord blocking_lock;
  // The scan stopped before the end of the prefix (item, byte or step limit):
  // keys greater than resume_after have not been examined yet.
  bool truncated = false;
  std::string resume_after;  // v2: valid when truncated
  std::string lock_cursor;   // v2: non-empty => lock pre-pass unfinished, no items

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 2, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u32(b, static_cast<uint32_t>(items.size()));
      for (const auto& [k, v] : items) {
        wire::put_str(b, k);
        wire::put_bl(b, v);
      }
      wire::put_str(b, locked_key);
      blocking_lock.encode(b);
      wire::put_bool(b, truncated);
      wire::put_str(b, resume_after);
      wire::put_str(b, lock_cursor);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 2, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u8(b, status) || !wire::get_u32(b, n) || n > kMaxScanItems) {
        return false;
      }
      items.clear();
      for (uint32_t i = 0; i < n; ++i) {
        std::string k;
        ceph::bufferlist val;
        if (!wire::get_str(b, k) || !wire::get_bl(b, val)) return false;
        items.emplace(std::move(k), std::move(val));
      }
      if (!wire::get_str(b, locked_key) ||
          !blocking_lock.decode(b) ||
          !wire::get_bool(b, truncated)) {
        return false;
      }
      if (v < 2) {
        resume_after.clear();
        lock_cursor.clear();
        return true;
      }
      return wire::get_str(b, resume_after) &&
             wire::get_str(b, lock_cursor, kMaxLockCursorLen);
    });
  }
};

// ---- RPC 7: check_txn_status ----
struct CheckTxnStatusOp {
  std::string key;
  uint64_t start_ts = 0;
  uint64_t caller_start_ts = 0;
  uint64_t current_ts = 0; // Fresh TSO timestamp for drift-free lock TTL expiry
  bool force_rollback_if_expired = true;
  bool rollback_if_not_exist = true;
  bool fallback_2pc = false;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, start_ts);
      wire::put_u64(b, caller_start_ts);
      wire::put_u64(b, current_ts);
      wire::put_bool(b, force_rollback_if_expired);
      wire::put_bool(b, rollback_if_not_exist);
      wire::put_bool(b, fallback_2pc);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) &&
             wire::get_u64(b, start_ts) &&
             wire::get_u64(b, caller_start_ts) &&
             wire::get_u64(b, current_ts) &&
             wire::get_bool(b, force_rollback_if_expired) &&
             wire::get_bool(b, rollback_if_not_exist) &&
             wire::get_bool(b, fallback_2pc);
    });
  }
};

struct CheckTxnStatusReply {
  uint8_t status = STATUS_NOT_FOUND;
  uint64_t commit_ts = 0;
  uint64_t lock_ttl_ms = 0;
  uint64_t min_commit_ts = 0;
  // STATUS_LOCKED on a live Async Commit lock: the caller recovers the
  // transaction from its secondaries, which it reads with get_lock.
  bool async_lock = false;

  // Always 32 bytes. check_txn_status is a write-class method, and the OSD
  // keeps the reply of a write-class op in the PG log entry it records for the
  // request -- also when the op changed nothing, where
  // osd_max_write_op_reply_len is not enforced. The reply must therefore never
  // carry the lock itself: an Async Commit primary lists up to
  // kMaxSecondariesPerTxn secondaries.
  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, commit_ts);
      wire::put_u64(b, lock_ttl_ms);
      wire::put_u64(b, min_commit_ts);
      wire::put_bool(b, async_lock);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) &&
             wire::get_u64(b, commit_ts) &&
             wire::get_u64(b, lock_ttl_ms) &&
             wire::get_u64(b, min_commit_ts) &&
             wire::get_bool(b, async_lock);
    });
  }
};

// ---- RPC 8: check_secondary_locks ----
struct CheckSecondaryLocksOp {
  std::string key;
  uint64_t start_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, start_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) && wire::get_u64(b, start_ts);
    });
  }
};

struct CheckSecondaryLocksReply {
  uint8_t status = STATUS_MISSING;
  uint64_t commit_ts = 0;
  uint64_t min_commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, commit_ts);
      wire::put_u64(b, min_commit_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) &&
             wire::get_u64(b, commit_ts) &&
             wire::get_u64(b, min_commit_ts);
    });
  }
};

// ---- RPC 9: resolve_lock ----
struct ResolveLockOp {
  std::string key;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0; // 0 => rollback, >0 => commit

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, start_ts);
      wire::put_u64(b, commit_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) &&
             wire::get_u64(b, start_ts) &&
             wire::get_u64(b, commit_ts);
    });
  }
};

struct ResolveLockReply {
  uint8_t status = STATUS_OK;
  uint64_t existing_commit_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u64(b, existing_commit_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) && wire::get_u64(b, existing_commit_ts);
    });
  }
};

// ---- RPC 10: gc ----
struct GcOp {
  std::string key;
  uint64_t safe_point = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, safe_point);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) && wire::get_u64(b, safe_point);
    });
  }
};

struct GcReply {
  uint32_t removed_writes = 0;
  uint32_t removed_data = 0;
  bool has_more = false;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, removed_writes);
      wire::put_u32(b, removed_data);
      wire::put_bool(b, has_more);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u32(b, removed_writes) &&
             wire::get_u32(b, removed_data) &&
             wire::get_bool(b, has_more);
    });
  }
};

// ---- RPC 11: get_lock (read-only) ----
// Returns the lock transaction `start_ts` holds on `key`, including the
// secondaries of an Async Commit primary but never the uncommitted value.
struct GetLockOp {
  std::string key;
  uint64_t start_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, start_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) && wire::get_u64(b, start_ts);
    });
  }
};

struct GetLockReply {
  uint8_t status = STATUS_NOT_FOUND; // STATUS_FOUND or STATUS_NOT_FOUND
  LockRecord lock;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      lock.encode(b);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) && lock.decode(b);
    });
  }
};

// ---- RPC 15: txn_values (read-only) ----
// The values transaction `start_ts` committed on `keys` (one entry per key, in
// order): STATUS_COMMITTED with the value (empty for a DELETE), or
// STATUS_NOT_FOUND when the key has no commit record of the transaction (not
// committed here, rolled back, or collected by GC). Used to read ADD results
// that did not fit in the prewrite reply. Never returns uncommitted values.
struct TxnValuesOp {
  uint64_t start_ts = 0;
  std::vector<std::string> keys;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, start_ts);
      wire::put_u32(b, static_cast<uint32_t>(keys.size()));
      for (const auto& k : keys) wire::put_str(b, k);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u64(b, start_ts) || !wire::get_u32(b, n) || n > kMaxMutationsPerOp) return false;
      keys.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        if (!wire::get_str(b, keys[i])) return false;
      }
      return true;
    });
  }
};

struct TxnValuesReply {
  std::vector<uint8_t> status;
  std::vector<uint64_t> commit_ts;
  std::vector<ceph::bufferlist> values;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(status.size()));
      for (size_t i = 0; i < status.size(); ++i) {
        wire::put_u8(b, status[i]);
        wire::put_u64(b, commit_ts[i]);
        wire::put_bl(b, values[i]);
      }
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u32(b, n) || n > kMaxMutationsPerOp) return false;
      status.resize(n);
      commit_ts.resize(n);
      values.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        if (!wire::get_u8(b, status[i]) || !wire::get_u64(b, commit_ts[i]) ||
            !wire::get_bl(b, values[i])) {
          return false;
        }
      }
      return true;
    });
  }
};

// ---- RPC 12: scan_locks (read-only) ----
// Lists the locks of this object whose start_ts <= max_start_ts, of every lock
// type, so that they can be resolved before MVCC GC runs at that safe point.
// Like a snapshot read at max_start_ts it raises the Concurrency Manager's
// max_ts, so no Async Commit or 1PC transaction can commit at or below it
// afterwards.
struct ScanLocksOp {
  uint64_t max_start_ts = 0;
  std::string cursor;       // opaque, from ScanLocksReply::cursor
  uint32_t max_items = 256;
  // v2: refuse (-ERANGE) unless max_start_ts is old enough to be a GC safe
  // point by this OSD's clock, as gc / gc_object would. A GC run sets it so
  // that every lock scan happens when no transaction at or below the safe
  // point can prewrite any more (see doc/dev/percolator.rst).
  bool check_safe_point = false;
  // v3: optional key prefix filter (empty => all keys). Note that max_ts is
  // always raised to max_start_ts in the same OSD op regardless of prefix.
  std::string prefix;

  void encode(ceph::bufferlist& bl) const {
    const uint8_t v = prefix.empty() ? 2 : 3;
    wire::encode_envelope(bl, v, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, max_start_ts);
      wire::put_str(b, cursor);
      wire::put_u32(b, max_items);
      wire::put_bool(b, check_safe_point);
      if (v >= 3) {
        wire::put_str(b, prefix);
      }
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 3, [&](uint8_t v, ceph::bufferlist::const_iterator& b) {
      prefix.clear();
      if (!wire::get_u64(b, max_start_ts) ||
          !wire::get_str(b, cursor, kMaxLockCursorLen) ||
          !wire::get_u32(b, max_items)) {
        return false;
      }
      if (v < 2) {
        check_safe_point = false;
        return true;
      }
      if (!wire::get_bool(b, check_safe_point)) return false;
      if (v < 3) return true;
      return wire::get_str(b, prefix);
    });
  }
};

struct ScanLocksReply {
  // (key, lock without its value and secondaries)
  std::vector<std::pair<std::string, LockRecord>> locks;
  bool truncated = false;   // more lock entries follow `cursor`
  std::string cursor;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(locks.size()));
      for (const auto& [k, lk] : locks) {
        wire::put_str(b, k);
        lk.encode(b);
      }
      wire::put_bool(b, truncated);
      wire::put_str(b, cursor);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u32(b, n) || n > kMaxScanItems) return false;
      locks.clear();
      locks.reserve(n);
      for (uint32_t i = 0; i < n; ++i) {
        std::string k;
        LockRecord lk;
        if (!wire::get_str(b, k) || !lk.decode(b)) return false;
        locks.emplace_back(std::move(k), std::move(lk));
      }
      return wire::get_bool(b, truncated) &&
             wire::get_str(b, cursor, kMaxLockCursorLen);
    });
  }
};

// The object's GC record, OMAP key "G:safe_point" (format unchanged since
// struct_v 1): the highest safe point at which GC removed a record of this
// object. Only a GC call that removes something writes it. Reads below it and
// prewrites at or below it are refused, lock resolution answers
// STATUS_TXN_PRUNED at or below it, and it starts the removal horizon (see
// kRemovalHorizonMs). Records written by GC code that stamped every object it
// visited hold a higher value than this definition: merely conservative.
inline const std::string kGcMarkOmapKey = "G:safe_point";
struct GcSafePointRecord {
  uint64_t safe_point = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, safe_point);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u64(b, safe_point);
    });
  }
};

// ---- RPC 13: gc_object ----
// MVCC GC of a range of an object's keys at `safe_point`: applies the per-key
// gc to every key of the directory after `start_after` up to and including
// `last` (empty: to the end), at most `max_keys` of them. Stamps the object's
// GC safe point if it removed anything (see stamp_gc_safe_point). An object
// that carries no Percolator state is left alone (STATUS_NOT_PERCOLATOR).
// gc_object_check is the same call as a read-only method, with dry_run
// forced: it tells whether a gc_object call would remove anything, without
// the replicated PG log entry every write-class call costs. Being a read, its
// reply (GcObjectCheckReply) also carries the last key it examined and
// whether more keys follow, so the caller needs no listing of its own; it
// passes that key as `last` to gc_object, whose reply (a write op's, which
// must fit osd_max_write_op_reply_len, 64 bytes by default) carries no key.
// Once about kGcObjectMaxRemovals records are gone gc_object stops and sets
// `again`: repeat it with the same range (the keys already collected cost no
// further removals).
// `dry_run` changes nothing and reports what would be removed (a key with
// more than one batch of garbage is counted once, as a lower bound).
inline constexpr uint32_t kGcObjectMaxKeys = 1024;
inline constexpr uint32_t kGcObjectMaxRemovals = 1024;
struct GcObjectOp {
  uint64_t safe_point = 0;
  std::string start_after;  // a key; empty: from the first one
  std::string last;         // a key; empty: no upper bound
  uint32_t max_keys = 256;
  bool dry_run = false;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, safe_point);
      wire::put_str(b, start_after);
      wire::put_str(b, last);
      wire::put_u32(b, max_keys);
      wire::put_bool(b, dry_run);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u64(b, safe_point) &&
             wire::get_str(b, start_after) &&
             wire::get_str(b, last) &&
             wire::get_u32(b, max_keys) &&
             wire::get_bool(b, dry_run);
    });
  }
};

// Fixed size (33 bytes): it is the reply of a write-class op.
struct GcObjectReply {
  // OK, SAFE_POINT_TOO_RECENT or NOT_PERCOLATOR (nothing done in the latter two)
  uint8_t status = STATUS_OK;
  uint32_t keys_examined = 0;
  uint32_t removed_writes = 0;
  uint32_t removed_data = 0;
  // Keys skipped because they hold a lock with start_ts <= safe_point, and
  // the smallest such start_ts.
  uint32_t locked_keys = 0;
  uint64_t min_locked_start_ts = 0;
  bool again = false;   // the range is not done: call again with the same range
  bool stamped = false; // G:safe_point was raised to safe_point by this call
                        // (only a call that removed something stamps)

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_u32(b, keys_examined);
      wire::put_u32(b, removed_writes);
      wire::put_u32(b, removed_data);
      wire::put_u32(b, locked_keys);
      wire::put_u64(b, min_locked_start_ts);
      wire::put_bool(b, again);
      wire::put_bool(b, stamped);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status) &&
             wire::get_u32(b, keys_examined) &&
             wire::get_u32(b, removed_writes) &&
             wire::get_u32(b, removed_data) &&
             wire::get_u32(b, locked_keys) &&
             wire::get_u64(b, min_locked_start_ts) &&
             wire::get_bool(b, again) &&
             wire::get_bool(b, stamped);
    });
  }
};

// Reply of gc_object_check (a read: its size is not limited to the 64 bytes
// of a write op's reply). The write op's reply stays GcObjectReply.
struct GcObjectCheckReply {
  GcObjectReply result;
  std::string last_key; // the last key examined (empty: none)
  bool more = false;    // keys follow after last_key (within `last`, if set)

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      result.encode(b);
      wire::put_str(b, last_key);
      wire::put_bool(b, more);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return result.decode(b) && wire::get_str(b, last_key) && wire::get_bool(b, more);
    });
  }
};

// ---- RPC 14: remove_if_empty ----
// Removes the object if, and only if, it holds nothing but what GC leaves
// behind: a GC safe point and no other OMAP key, no OMAP header, no data, no
// xattrs. `dry_run` only reports whether it would.
struct RemoveIfEmptyOp {
  bool dry_run = false;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_bool(b, dry_run);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_bool(b, dry_run);
    });
  }
};

struct RemoveIfEmptyReply {
  // OK (removed, or removable in a dry run), NOT_PERCOLATOR, NOT_EMPTY,
  // FOREIGN_CONTENT or EMPTY_TOO_RECENT
  uint8_t status = STATUS_OK;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u8(b, status);
    });
  }
};

// ---- log_read: consumer read of a sequence log at read_ts ----
// One call reads the log's last number n and its trim point t (the trim
// key's 8-byte value, 0 if none) at read_ts, like a get of each (lock check,
// Concurrency Manager max_ts raised to read_ts), then the committed entries
// max(after, t) + 1 .. n in order, at most max_items of them and about
// kMaxScanBytes. Every number in that range must be present (the log is
// dense): a missing one is -EIO. The registry gives the prefix and trim key;
// a sequence key that was never appended to reads as an empty log.
struct LogReadOp {
  std::string seq_key;
  uint64_t read_ts = 0;
  uint64_t after = 0;
  uint32_t max_items = 0; // 0: none, only last / trimmed_through

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, seq_key);
      wire::put_u64(b, read_ts);
      wire::put_u64(b, after);
      wire::put_u32(b, max_items);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, seq_key) && wire::get_u64(b, read_ts) &&
             wire::get_u64(b, after) && wire::get_u32(b, max_items);
    });
  }
};

struct LogReadReply {
  uint8_t status = STATUS_OK; // OK, LOCKED, TXN_TOO_OLD, BELOW_GC_SAFE_POINT
  std::string locked_key;     // LOCKED: the sequence or trim key
  LockRecord blocking_lock;   // LOCKED
  uint64_t last = 0;          // n
  uint64_t trimmed_through = 0;
  uint64_t first = 0;         // number of entries[0]
  std::vector<ceph::bufferlist> entries;
  bool more = false;          // entries stop before n
  std::string prefix;
  std::string trim_key;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      wire::put_str(b, locked_key);
      if (status == STATUS_LOCKED) blocking_lock.encode(b);
      wire::put_u64(b, last);
      wire::put_u64(b, trimmed_through);
      wire::put_u64(b, first);
      wire::put_u32(b, static_cast<uint32_t>(entries.size()));
      for (const auto& e : entries) wire::put_bl(b, e);
      wire::put_bool(b, more);
      wire::put_str(b, prefix);
      wire::put_str(b, trim_key);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u8(b, status) || !wire::get_str(b, locked_key)) return false;
      if (status == STATUS_LOCKED && !blocking_lock.decode(b)) return false;
      if (!wire::get_u64(b, last) || !wire::get_u64(b, trimmed_through) ||
          !wire::get_u64(b, first) || !wire::get_u32(b, n) || n > kMaxScanItems) {
        return false;
      }
      entries.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        if (!wire::get_bl(b, entries[i])) return false;
      }
      return wire::get_bool(b, more) && wire::get_str(b, prefix) && wire::get_str(b, trim_key);
    });
  }
};

// ---- list_keys (directory key enumeration including tombstones for GC) ----
struct ListKeysOp {
  std::string prefix;
  std::string start_after;
  uint32_t max_keys = 1000;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, prefix);
      wire::put_str(b, start_after);
      wire::put_u32(b, max_keys);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, prefix) &&
             wire::get_str(b, start_after) &&
             wire::get_u32(b, max_keys);
    });
  }
};

struct ListKeysReply {
  std::vector<std::string> keys;
  bool truncated = false;
  std::string next_start_after;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u32(b, static_cast<uint32_t>(keys.size()));
      for (const auto& k : keys) wire::put_str(b, k);
      wire::put_bool(b, truncated);
      wire::put_str(b, next_start_after);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u32(b, n) || n > kMaxScanItems) return false;
      keys.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        if (!wire::get_str(b, keys[i])) return false;
      }
      return wire::get_bool(b, truncated) && wire::get_str(b, next_start_after);
    });
  }
};

// ---- get_versions (read-only committed MVCC history in (after_ts, until_ts]) ----
// Raises the Concurrency Manager's max_ts to until_ts and checks for any
// blocking lock on `key` at until_ts before enumerating committed PUT/DELETE
// versions in descending commit_ts order (OMAP native order).
struct VersionEntry {
  uint64_t commit_ts = 0;
  uint8_t write_type = WRITE_NONE; // WRITE_PUT or WRITE_DELETE
  ceph::bufferlist value;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u64(b, commit_ts);
      wire::put_u8(b, write_type);
      wire::put_bl(b, value);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_u64(b, commit_ts) &&
             wire::get_u8(b, write_type) &&
             wire::get_bl(b, value);
    });
  }
};

struct GetVersionsOp {
  std::string key;
  uint64_t after_ts = 0;       // exclusive lower bound (commit_ts > after_ts)
  uint64_t until_ts = 0;       // inclusive upper bound (commit_ts <= until_ts)
  uint32_t max_versions = 256;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_str(b, key);
      wire::put_u64(b, after_ts);
      wire::put_u64(b, until_ts);
      wire::put_u32(b, max_versions);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      return wire::get_str(b, key) &&
             wire::get_u64(b, after_ts) &&
             wire::get_u64(b, until_ts) &&
             wire::get_u32(b, max_versions);
    });
  }
};

struct GetVersionsReply {
  uint8_t status = STATUS_OK; // OK, LOCKED, BELOW_GC_SAFE_POINT
  LockRecord blocking_lock;
  std::vector<VersionEntry> versions; // descending commit_ts order
  bool truncated = false;
  uint64_t next_until_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    wire::encode_envelope(bl, 1, 1, [&](ceph::bufferlist& b) {
      wire::put_u8(b, status);
      if (status == STATUS_LOCKED) {
        blocking_lock.encode(b);
      }
      wire::put_u32(b, static_cast<uint32_t>(versions.size()));
      for (const auto& v : versions) v.encode(b);
      wire::put_bool(b, truncated);
      wire::put_u64(b, next_until_ts);
    });
  }
  bool decode(ceph::bufferlist::const_iterator& it) {
    return wire::decode_envelope(it, 1, [&](uint8_t, ceph::bufferlist::const_iterator& b) {
      uint32_t n = 0;
      if (!wire::get_u8(b, status)) return false;
      if (status == STATUS_LOCKED) {
        if (!blocking_lock.decode(b)) return false;
      } else {
        blocking_lock = LockRecord{};
      }
      if (!wire::get_u32(b, n) || n > kMaxScanItems) return false;
      versions.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        if (!versions[i].decode(b)) return false;
      }
      return wire::get_bool(b, truncated) && wire::get_u64(b, next_until_ts);
    });
  }
};

struct ClassId {
  static constexpr auto name = "percolator";
};

namespace method {
constexpr auto sync_max_ts           = ClsMethod<RdWrTag, ClassId>("sync_max_ts");
constexpr auto prewrite              = ClsMethod<RdWrTag, ClassId>("prewrite");
constexpr auto commit                = ClsMethod<RdWrTag, ClassId>("commit");
constexpr auto rollback              = ClsMethod<RdWrTag, ClassId>("rollback");
constexpr auto get                   = ClsMethod<RdTag,   ClassId>("get");
constexpr auto scan                  = ClsMethod<RdTag,   ClassId>("scan");
constexpr auto check_txn_status      = ClsMethod<RdWrTag, ClassId>("check_txn_status");
constexpr auto check_secondary_locks = ClsMethod<RdWrTag, ClassId>("check_secondary_locks");
constexpr auto resolve_lock          = ClsMethod<RdWrTag, ClassId>("resolve_lock");
constexpr auto gc                    = ClsMethod<RdWrTag, ClassId>("gc");
constexpr auto get_lock              = ClsMethod<RdTag,   ClassId>("get_lock");
constexpr auto scan_locks            = ClsMethod<RdTag,   ClassId>("scan_locks");
constexpr auto gc_object             = ClsMethod<RdWrTag, ClassId>("gc_object");
constexpr auto gc_object_check       = ClsMethod<RdTag,   ClassId>("gc_object_check");
constexpr auto remove_if_empty       = ClsMethod<RdWrTag, ClassId>("remove_if_empty");
constexpr auto txn_values            = ClsMethod<RdTag,   ClassId>("txn_values");
constexpr auto log_read              = ClsMethod<RdTag,   ClassId>("log_read");
constexpr auto list_keys             = ClsMethod<RdTag,   ClassId>("list_keys");
constexpr auto get_versions          = ClsMethod<RdTag,   ClassId>("get_versions");
} // namespace method

} // namespace cls::percolator

#endif // CEPH_CLS_PERCOLATOR_TYPES_H
