// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <compare>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace rgw { namespace sal { namespace nsfs {

/* An entry of a .versions/, "<leaf>_<version-id>", as numbers. */
struct VersionRec {
  static constexpr uint64_t NULL_VERSION = UINT64_MAX;
  uint64_t leaf{0};	/* a hash of the name */
  uint64_t mtime_ns{0};	/* of the id, as its ino is;  NULL_VERSION both */
  uint64_t ino{0};

  static uint64_t hash(std::string_view name) {
    return std::hash<std::string_view>{}(name);
  }
  bool is_null() const { return ino == NULL_VERSION; }
  auto operator<=>(const VersionRec&) const = default;
};

/* Which versions the large .versions/ directories hold, in memory.
 *
 * One .versions/ has the versions of every key of its folder, and which of
 * a key's is the newest is only to be found by reading all of it.  That
 * read is kept here, and serves while the directory's mtime is the one that
 * this gateway last left there.  So a change by anyone else -- another
 * gateway, NooBaa, a program -- is a reason to read it again, and this
 * gateway's own, announced by an OwnChange, are not.  One that nothing
 * announces costs a read, and no more.  Nothing is written to the tree.
 *
 * A change by others in the moment of an own one is hidden by it, so the
 * read serves for `max_age` at most after the first own change.
 *
 * What is found is a hint:  the entry it names may be gone, or, where two
 * names share a hash, another key's.  Who finds it missing calls forget(),
 * and reads the directory. */
class VersionsIndex {
  using Clock = std::chrono::steady_clock;

  struct DirKey {
    uint32_t major{0}, minor{0};
    uint64_t ino{0};
    bool operator==(const DirKey&) const = default;
  };
  struct DirKeyHash {
    size_t operator()(const DirKey& k) const {
      return std::hash<uint64_t>{}(k.ino ^ (uint64_t(k.minor) << 40) ^
				   (uint64_t(k.major) << 52));
    }
  };
  struct Stamp {
    DirKey key;
    int64_t mtime_ns{0};
  };

  struct Folder {
    std::mutex m;
    std::condition_variable cv;
    bool building{false};
    bool valid{false};
    bool broken{false};		/* changed by another during the read, or an
				 * own change */
    bool racy{false};		/* read so soon after a change that another in
				 * the same tick of the clock would not show */
    int64_t mtime_ns{0};
    int own{0};			/* changes of this gateway under way */
    std::optional<Clock::time_point> own_since;
    std::vector<VersionRec> base;		/* sorted */
    std::map<VersionRec, bool> changed;	/* since:  there, or not */
    uint64_t hits{0};
    uint32_t backoff{0}, skip{0};
    std::atomic<uint64_t> used{0};
  };
  using FolderRef = std::shared_ptr<Folder>;

  /* a read of fewer costs less than what keeping it does */
  static constexpr size_t MIN_ENTRIES = 1000;
  static constexpr int64_t RACY_NS = 10'000'000;
  static constexpr uint32_t MAX_BACKOFF = 63;
  static constexpr size_t MAX_FOLDERS = 1024;

  std::mutex m;
  std::unordered_map<DirKey, FolderRef, DirKeyHash> folders;
  std::atomic<size_t> n_folders{0};
  std::atomic<size_t> n_entries{0};
  std::atomic<uint64_t> clock{0};
  std::atomic<size_t> max_entries{0};
  std::atomic<uint64_t> n_reads{0}, n_hits{0};

  static std::optional<Stamp> stamp(int fd) {
    struct statx stx;
    if (::statx(fd, "", AT_EMPTY_PATH, STATX_INO | STATX_MTIME, &stx) < 0) {
      return std::nullopt;
    }
    return Stamp{{stx.stx_dev_major, stx.stx_dev_minor, stx.stx_ino},
		 int64_t(stx.stx_mtime.tv_sec) * 1'000'000'000 +
		 stx.stx_mtime.tv_nsec};
  }

  FolderRef get(const DirKey& k, bool create) {
    std::lock_guard l{m};
    if (auto i = folders.find(k); i != folders.end()) {
      return i->second;
    }
    if (!create) {
      return nullptr;
    }
    auto f = std::make_shared<Folder>();
    folders.emplace(k, f);
    n_folders = folders.size();
    return f;
  }

  /* with f.m held */
  void clear(Folder& f) {
    n_entries -= f.base.size();
    std::vector<VersionRec>{}.swap(f.base);
    f.changed.clear();
    f.valid = f.broken = f.racy = false;
    f.own_since.reset();
  }
  /* Others change this directory.  Where they did before a read was of any
   * use, reads are kept less and less often. */
  void clear_changed(Folder& f) {
    f.backoff = f.hits ? 0 : std::min(f.backoff * 2 + 1, MAX_BACKOFF);
    f.skip = f.backoff;
    clear(f);
  }

  void apply(Folder& f, const VersionRec& r, bool there) {
    f.changed[r] = there;
    if (f.building || (f.changed.size() < 1024 + f.base.size() / 8)) {
      return;
    }
    std::vector<VersionRec> to;
    to.reserve(f.base.size() + f.changed.size());
    auto c = f.changed.begin();
    for (const auto& b : f.base) {
      for (; (c != f.changed.end()) && (c->first < b); ++c) {
	if (c->second) {
	  to.push_back(c->first);
	}
      }
      if ((c != f.changed.end()) && (c->first == b)) {
	if (c->second) {
	  to.push_back(b);
	}
	++c;
      } else {
	to.push_back(b);
      }
    }
    for (; c != f.changed.end(); ++c) {
      if (c->second) {
	to.push_back(c->first);
      }
    }
    n_entries += to.size();
    n_entries -= f.base.size();
    f.base = std::move(to);
    f.changed.clear();
  }

  void evict(const Folder* keep) {
    std::lock_guard l{m};
    while ((n_entries > max_entries) || (folders.size() > MAX_FOLDERS)) {
      auto oldest = folders.end();
      for (auto i = folders.begin(); i != folders.end(); ++i) {
	/* a reference elsewhere is somebody at work on it */
	if ((i->second.get() != keep) && (i->second.use_count() == 1) &&
	    ((oldest == folders.end()) ||
	     (i->second->used < oldest->second->used))) {
	  oldest = i;
	}
      }
      if (oldest == folders.end()) {
	break;
      }
      n_entries -= oldest->second->base.size();
      folders.erase(oldest);
    }
    n_folders = folders.size();
  }

public:
  struct Found {
    std::optional<VersionRec> newest;	/* of those with an id of their own */
    bool has_null{false};
  };

private:
  /* with f.m held */
  static Found search(const Folder& f, uint64_t leaf) {
    Found r;
    auto see = [&r](const VersionRec& v) {
      if (v.is_null()) {
	r.has_null = true;
      } else if (!r.newest || (*r.newest < v)) {
	r.newest = v;
      }
    };
    const VersionRec first{leaf, 0, 0};
    const VersionRec last{leaf, UINT64_MAX, UINT64_MAX};
    const auto lo = std::lower_bound(f.base.begin(), f.base.end(), first);
    /* from the newest down:  the first that is still there will do */
    for (auto i = std::upper_bound(lo, f.base.end(), last); i != lo; ) {
      --i;
      if (auto c = f.changed.find(*i);
	  (c != f.changed.end()) && !c->second) {
	continue;
      }
      see(*i);
      if (!i->is_null()) {
	break;
      }
    }
    for (auto c = f.changed.lower_bound(first);
	 (c != f.changed.end()) && (c->first.leaf == leaf); ++c) {
      if (c->second) {
	see(c->first);
      }
    }
    return r;
  }

public:
  /* how many entries to keep in all, 24 bytes each;  0 keeps none */
  void set_max_entries(size_t n) { max_entries = n; }
  uint64_t reads() const { return n_reads; }
  uint64_t hits() const { return n_hits; }
  void count_read() { ++n_reads; }

  /* The newest versions of `leaf` in the .versions/ open on `fd`, nullopt
   * where the directory has to be read for it.  `max_age`:  see above, none
   * where nobody else writes the tree. */
  std::optional<Found> find(int fd, std::string_view leaf,
			    std::optional<std::chrono::seconds> max_age) {
    if (n_folders == 0) {
      return std::nullopt;
    }
    const auto st = stamp(fd);
    auto f = st ? get(st->key, false) : nullptr;
    if (!f) {
      return std::nullopt;
    }
    std::unique_lock l{f->m};
    f->cv.wait(l, [&] { return !f->building; });
    if (!f->valid || f->broken) {
      return std::nullopt;
    }
    /* With an own change under way, the answer is as of before it. */
    if (f->own == 0) {
      const auto now = stamp(fd);	/* none of ours can move it here */
      if (!now || (now->mtime_ns != f->mtime_ns)) {
	clear_changed(*f);
	return std::nullopt;
      }
      if (f->racy || (max_age && f->own_since &&
		      (Clock::now() - *f->own_since >= *max_age))) {
	clear(*f);
	return std::nullopt;
      }
    }
    f->used = ++clock;
    ++f->hits;
    ++n_hits;
    return search(*f, VersionRec::hash(leaf));
  }

  /* what find() gave was not there */
  void forget(int fd) {
    const auto st = stamp(fd);
    if (auto f = st ? get(st->key, false) : nullptr) {
      std::lock_guard l{f->m};
      if (f->building || f->own) {
	f->broken = true;
      } else {
	clear(*f);
      }
    }
  }

  /* A read of a directory, to be kept.  Begun before the first entry is
   * read, so that own changes meanwhile are noted beside it. */
  class Read {
    VersionsIndex* ix{nullptr};
    FolderRef f;
    int fd;
    std::vector<VersionRec> recs;
    bool whole{false};
  public:
    Read(VersionsIndex& index, int fd) : fd(fd) {
      if (index.max_entries == 0) {
	return;
      }
      const auto st = stamp(fd);
      auto to = st ? index.get(st->key, true) : nullptr;
      if (!to) {
	return;
      }
      std::lock_guard l{to->m};
      if (to->building || to->own) {
	return;
      }
      if (to->skip) {
	--to->skip;
	return;
      }
      const auto now = stamp(fd);
      if (!now) {
	return;
      }
      index.clear(*to);
      to->building = true;
      to->hits = 0;
      to->mtime_ns = now->mtime_ns;
      to->racy = (std::chrono::duration_cast<std::chrono::nanoseconds>(
	std::chrono::system_clock::now().time_since_epoch()).count() -
		  now->mtime_ns) < RACY_NS;
      to->used = ++index.clock;
      ix = &index;
      f = std::move(to);
    }
    Read(const Read&) = delete;
    Read& operator=(const Read&) = delete;

    explicit operator bool() const { return ix; }
    void add(const VersionRec& r) {
      if (ix) {
	recs.push_back(r);
      }
    }
    /* all of it was read, and every entry is as a VersionRec has it */
    void done() { whole = true; }

    ~Read() {
      if (!ix) {
	return;
      }
      const bool keep = whole && (recs.size() >= MIN_ENTRIES) &&
	(recs.size() <= ix->max_entries);
      if (keep) {
	std::sort(recs.begin(), recs.end());
	recs.shrink_to_fit();
      }
      {
	std::lock_guard l{f->m};
	const auto now = stamp(fd);
	if (!keep) {
	  ix->clear(*f);
	} else if (f->broken ||
		   (!f->own && (!now || (now->mtime_ns != f->mtime_ns)))) {
	  if (f->own) {
	    f->broken = true;
	  } else {
	    ix->clear_changed(*f);
	  }
	} else {
	  ix->n_entries += recs.size();
	  f->base = std::move(recs);
	  f->valid = true;
	}
	f->building = false;
      }
      f->cv.notify_all();
      ix->evict(f.get());
      if (!keep) {
	ix->drop_empty(f);
      }
    }
  };

  /* A change that this gateway makes to a .versions/, under its version
   * lock:  from before the change until it is made. */
  class OwnChange {
    VersionsIndex* ix{nullptr};
    FolderRef f;
    int fd{-1};			/* of its own:  a caller may close the one it
				 * gave before this ends */
    bool failed{false};
    std::vector<std::pair<VersionRec, bool>> changes;
  public:
    OwnChange(VersionsIndex& index, int dir_fd) {
      if (index.n_folders == 0) {
	return;
      }
      const auto st = stamp(dir_fd);
      auto to = st ? index.get(st->key, false) : nullptr;
      if (!to) {
	return;
      }
      std::lock_guard l{to->m};
      if (!to->valid && !to->building) {
	return;
      }
      fd = ::fcntl(dir_fd, F_DUPFD_CLOEXEC, 0);
      const auto now = stamp(fd);
      if (to->own || !now || (now->mtime_ns != to->mtime_ns)) {
	to->broken = true;
      }
      ++to->own;
      ix = &index;
      f = std::move(to);
    }
    OwnChange(const OwnChange&) = delete;
    OwnChange& operator=(const OwnChange&) = delete;

    void added(const VersionRec& r) { note(r, true); }
    void removed(const VersionRec& r) { note(r, false); }
    /* what it left there is not known */
    void unknown() { failed = true; }

    ~OwnChange() {
      if (!ix) {
	return;
      }
      std::lock_guard l{f->m};
      const auto now = stamp(fd);
      if (fd >= 0) {
	::close(fd);
      }
      if (failed || !now) {
	f->broken = true;
      }
      if (!f->broken) {
	for (const auto& [r, there] : changes) {
	  ix->apply(*f, r, there);
	}
	if (now->mtime_ns != f->mtime_ns) {
	  f->mtime_ns = now->mtime_ns;
	  f->racy = false;
	  if (!f->own_since) {
	    f->own_since = Clock::now();
	  }
	}
      }
      --f->own;
      if (f->broken && !f->own && !f->building) {
	ix->clear_changed(*f);
      }
    }

  private:
    void note(const VersionRec& r, bool there) {
      if (ix) {
	changes.emplace_back(r, there);
      }
    }
  };

private:
  void drop_empty(const FolderRef& f) {
    std::lock_guard l{m};
    for (auto i = folders.begin(); i != folders.end(); ++i) {
      if (i->second == f) {
	/* ours, and the table's */
	if (f.use_count() == 2) {
	  folders.erase(i);
	}
	break;
      }
    }
    n_folders = folders.size();
  }
};

} } } // namespace rgw::sal::nsfs
