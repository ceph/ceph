// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <ctime>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <linux/stat.h>

#include "include/buffer.h"
#include "rgw_sal_fwd.h"

namespace rgw::sal::nsfs {

struct BucketProfile;

/* What a bucket directory's own attributes said the last time a load
 * read them:  the profile its markers resolved to, and the attributes
 * read_attrs() returned.  Every request loads its bucket, and the
 * reads are five syscalls -- two markers, the list, the ACL and the
 * stored bucket info -- for a directory that rarely changes.
 *
 * An entry is good while the directory's device, inode and ctime are
 * what they were when it was read:  setting or removing an attribute
 * changes the ctime, whoever does it, and so does anything else that
 * changes the inode.  load_bucket() has stat()ed the directory before
 * it gets here, so checking costs no syscall.
 *
 * The ctime is a timestamp, though, and two changes inside one tick
 * of its clock leave the same one behind;  a read between them would
 * be kept, and the second change missed.  So a directory whose ctime
 * is not older than the stat by `settle` is read and not kept.  Any
 * change after the stat takes a ctime no earlier than the clock read
 * just before it, which is later than a settled entry's.  `settle`
 * covers filesystems that keep whole seconds (ext4 with small inodes)
 * and another node's clock on a shared filesystem.
 *
 * The stat and xattr reads use the same open directory descriptor.
 *
 * Bounded:  past `CAP` buckets a shard drops one of its entries for
 * each it adds, and a bucket dropped is only read again. */
class BucketDirCache {
public:
  struct Entry {
    uint32_t dev_major{0};
    uint32_t dev_minor{0};
    uint64_t ino{0};
    struct statx_timestamp ctime{};
    const BucketProfile* profile{nullptr};
    std::vector<std::pair<std::string, std::string>> attrs;
  };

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

  /* the entry for `key`, if `stx` is still the directory it was read from */
  bool find(const std::string& key, const struct statx& stx,
	    const BucketProfile** profile, Attrs* attrs) const {
    const Shard& s = shard(key);
    std::lock_guard l{s.m};
    const auto it = s.entries.find(key);
    if (it == s.entries.end()) {
      return false;
    }
    const Entry& e = it->second;
    if ((e.profile == nullptr) ||
	(e.ino != stx.stx_ino) || (e.dev_major != stx.stx_dev_major) ||
	(e.dev_minor != stx.stx_dev_minor) ||
	(e.ctime.tv_sec != stx.stx_ctime.tv_sec) ||
	(e.ctime.tv_nsec != stx.stx_ctime.tv_nsec)) {
      return false;
    }
    *profile = e.profile;
    attrs->clear();
    for (const auto& [name, bytes] : e.attrs) {
      auto it = attrs->emplace_hint(attrs->end(), name, ceph::buffer::list{});
      if (!bytes.empty()) {
        it->second.append(ceph::buffer::ptr(bytes.data(), bytes.size()));
      }
    }
    hits.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  void put(const std::string& key, const struct statx& stx,
	   const BucketProfile* profile, const Attrs& attrs) {
    Entry e;
    e.dev_major = stx.stx_dev_major;
    e.dev_minor = stx.stx_dev_minor;
    e.ino = stx.stx_ino;
    e.ctime = stx.stx_ctime;
    e.profile = profile;
    /* Keep the bytes compact. Each hit builds its own writable buffers. */
    e.attrs.reserve(attrs.size());
    for (const auto& [name, bl] : attrs) {
      e.attrs.emplace_back(name, bl.to_str());
    }
    Shard& s = shard(key);
    std::lock_guard l{s.m};
    if ((s.entries.size() >= CAP / SHARDS) && !s.entries.contains(key)) {
      s.entries.erase(s.entries.begin());
    }
    s.entries.insert_or_assign(key, std::move(e));
    stores.fetch_add(1, std::memory_order_relaxed);
  }

  void clear() {
    for (auto& s : shards) {
      std::lock_guard l{s.m};
      s.entries.clear();
    }
  }

  /* how much newer than its stat a ctime can be and still not be kept;
   * a test sets 0 to keep one at once */
  std::atomic<int64_t> settle_ms{2000};
  mutable std::atomic<uint64_t> hits{0};
  std::atomic<uint64_t> stores{0};

private:
  static constexpr size_t SHARDS = 64;
  static constexpr size_t CAP = 8192;
  struct Shard {
    mutable std::mutex m;
    std::unordered_map<std::string, Entry> entries;
  };
  std::array<Shard, SHARDS> shards;

  Shard& shard(const std::string& key) {
    return shards[std::hash<std::string>{}(key) % SHARDS];
  }
  const Shard& shard(const std::string& key) const {
    return shards[std::hash<std::string>{}(key) % SHARDS];
  }
};

} // namespace rgw::sal::nsfs
