// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <ctime>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <linux/stat.h>

#include "rgw_common.h"

namespace rgw { namespace sal { namespace nsfs {

class XattrStrategy;

/* An object's attributes as read_attrs() last returned them, under
 * rgw_nsfs_exclusive_access.
 *
 * A GET or a HEAD reads the object's attributes as the identity:  a chain
 * of fgetxattr() on the ring, which io_uring always hands to an io-wq
 * worker, for values that change only when the object is written.  Under
 * the switch nothing but this gateway changes the tree, and the request
 * has just opened the file as the identity (File::open()), which the
 * kernel allows only to someone who may read it -- the permission an
 * attribute read under user.* asks for.  So what an earlier read
 * returned is what this one would, while the file is the one read.
 *
 * An entry is good while the file's device, inode and ctime are what
 * they were:  writing or removing an attribute changes the ctime, and so
 * does a chmod, a chown or an ACL change.  Two changes inside one tick of
 * the ctime's clock leave the same one, so, as BucketDirCache does, a
 * file whose ctime is not older than the stat by `settle` is read and not
 * kept;  any change after the stat takes a later ctime than a settled
 * entry's.  An inode number reused by another file comes with a later
 * ctime too.
 *
 * Kept by value and rebuilt into fresh bufferlists for each reader, so
 * readers share no buffer.  Each shard limits both entry count and estimated
 * storage (excluding allocator and hash table overhead). */
class ObjectAttrCache {
  struct Key {
    uint32_t dev_major{0};
    uint32_t dev_minor{0};
    uint64_t ino{0};
    bool operator==(const Key&) const = default;
  };
  struct KeyHash {
    size_t operator()(const Key& k) const {
      uint64_t h = k.ino * 0x9e3779b97f4a7c15ull;
      h ^= (uint64_t(k.dev_major) << 32 | k.dev_minor) + (h << 6) + (h >> 2);
      return size_t(h);
    }
  };
  struct Entry {
    struct statx_timestamp ctime{};
    const XattrStrategy* xs{nullptr};
    const XattrStrategy* alt{nullptr};
    std::vector<std::pair<std::string, std::string>> attrs;
    /* the names no format knows, as get_x_attrs() reported them */
    std::vector<std::string> unknown;
    size_t bytes = 0;
  };
  struct Shard {
    mutable std::mutex m;
    size_t bytes = 0;
    std::unordered_map<Key, Entry, KeyHash> entries;
  };
  static constexpr size_t SHARDS = 64;
  static constexpr size_t CAP = 2048;
  static constexpr size_t SHARD_BYTES = (64u << 20) / SHARDS;
  std::array<Shard, SHARDS> shards;

  static Key key_of(const struct statx& stx) {
    return Key{stx.stx_dev_major, stx.stx_dev_minor, stx.stx_ino};
  }
  Shard& shard(const Key& k) { return shards[KeyHash{}(k) % SHARDS]; }

public:
  std::atomic<int64_t> settle_ms{2000};
  std::atomic<uint64_t> hits{0};
  std::atomic<uint64_t> stores{0};

  /* the time to compare a stat with:  taken before that stat */
  static struct timespec now() {
    struct timespec ts{};
    ::clock_gettime(CLOCK_REALTIME_COARSE, &ts);
    return ts;
  }

  /* `stx` was taken after `before`:  can what was read after it be kept? */
  bool settled(const struct statx& stx, const struct timespec& before) const {
    if ((stx.stx_mask & (STATX_INO | STATX_CTIME)) != (STATX_INO | STATX_CTIME)) {
      return false;
    }
    const int64_t ms = settle_ms.load(std::memory_order_relaxed);
    const __int128 ctime_ns =
      __int128(stx.stx_ctime.tv_sec) * 1000000000 + stx.stx_ctime.tv_nsec;
    const __int128 before_ns =
      __int128(before.tv_sec) * 1000000000 + before.tv_nsec;
    return ctime_ns + __int128(ms) * 1000000 < before_ns;
  }

  /* The attributes kept for the file `stx` describes, read through the
   * same formats, added to `attrs` as read_attrs() adds them (an entry
   * already there stays), and the names no format knows to `unknown`. */
  bool find(const struct statx& stx, const XattrStrategy* xs,
	    const XattrStrategy* alt, Attrs& attrs,
	    std::vector<std::string>* unknown) {
    if ((stx.stx_mask & (STATX_INO | STATX_CTIME)) != (STATX_INO | STATX_CTIME)) {
      return false;
    }
    const Key k = key_of(stx);
    std::vector<std::pair<std::string, std::string>> found;
    std::vector<std::string> found_unknown;
    {
      Shard& s = shard(k);
      std::lock_guard l{s.m};
      const auto it = s.entries.find(k);
      if (it == s.entries.end()) {
	return false;
      }
      const Entry& e = it->second;
      if ((e.ctime.tv_sec != stx.stx_ctime.tv_sec) ||
	  (e.ctime.tv_nsec != stx.stx_ctime.tv_nsec) ||
	  (e.xs != xs) || (e.alt != alt)) {
	s.bytes -= e.bytes;
	s.entries.erase(it);
	return false;
      }
      found = e.attrs;
      found_unknown = e.unknown;
    }
    if (unknown) {
      unknown->insert(unknown->end(), found_unknown.begin(),
		      found_unknown.end());
    }
    for (auto& [name, bytes] : found) {
      bufferlist bl;
      bl.append(bytes);
      attrs.emplace(std::move(name), std::move(bl));
    }
    hits.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  void put(const struct statx& stx, const XattrStrategy* xs,
	   const XattrStrategy* alt, const Attrs& attrs,
	   const std::vector<std::string>& unknown) {
    const Key k = key_of(stx);
    Entry e;
    e.ctime = stx.stx_ctime;
    e.xs = xs;
    e.alt = alt;
    e.unknown = unknown;
    e.attrs.reserve(attrs.size());
    e.bytes = sizeof(Key) + sizeof(Entry) +
              e.attrs.capacity() * sizeof(e.attrs.front()) +
              e.unknown.capacity() * sizeof(std::string);
    for (const auto& name : e.unknown) {
      e.bytes += name.capacity() + 1;
    }
    for (const auto& [name, bl] : attrs) {
      const auto& attr = e.attrs.emplace_back(name, bl.to_str());
      e.bytes += attr.first.capacity() + attr.second.capacity() + 2;
    }
    Shard& s = shard(k);
    std::lock_guard l{s.m};
    if (auto it = s.entries.find(k); it != s.entries.end()) {
      s.bytes -= it->second.bytes;
      s.entries.erase(it);
    }
    if (e.bytes > SHARD_BYTES) {
      return;
    }
    while (s.entries.size() >= CAP || s.bytes + e.bytes > SHARD_BYTES) {
      auto it = s.entries.begin();
      s.bytes -= it->second.bytes;
      s.entries.erase(it);
    }
    s.bytes += e.bytes;
    s.entries[k] = std::move(e);
    stores.fetch_add(1, std::memory_order_relaxed);
  }

  void clear() {
    for (auto& s : shards) {
      std::lock_guard l{s.m};
      s.entries.clear();
      s.bytes = 0;
    }
  }
};

/* the gateway's one cache */
ObjectAttrCache& object_attr_cache();

} } } // namespace rgw::sal::nsfs
